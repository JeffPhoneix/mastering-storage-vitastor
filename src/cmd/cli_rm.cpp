// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include <fcntl.h>
#include "cli.h"
#include "cluster_client.h"
#include "str_util.h"

// Remove layer(s): similar to merge, but alters metadata and processes multiple merge targets
//
// Exactly one child of the requested layers may be merged using the "inverted" workflow,
// where we merge it "down" into one of the "to-be-removed" layers and then rename the
// "to-be-removed" layer to the child. It may be done either if all writers are stopped
// before trying to delete layers (which is signaled by --writers-stopped) or if that child
// is a read-only layer (snapshot) itself.
//
// This "inverted" workflow trades copying data of one of the deleted layers for copying
// data of one child of the chain which is also a child of the "traded" layer. So we
// choose the (parent,child) pair which has the largest difference between "parent" and
// "child" inode sizes.
//
// All other children of the chain are processed by iterating though them, merging removed
// parents into them and rebasing them to the last layer which isn't a member of the removed
// chain.
//
// Example:
//
// <parent> - <from> - <layer 2> - <to> - <child 1> - <child 5>
//                 \           \       \- <child 2>
//                  \           \- <child 3>
//                   \-<child 4>
//
// 1) Find optimal pair for the "reverse" scenario
//    Imagine that it's (<layer 2>, <child 1>) in this example
// 2) Process all children except <child 1>:
//    - Merge <from>..<to> to <child 2>
//    - Set <child 2> parent to <parent>
//    - Repeat for others
// 3) Process <child 1>:
//    - Merge <from>..<child 1> to <layer 2>
//    - Set <layer 2> parent to <parent>
//    - Swap <layer 2> and <child 1> names and change <child 5> parent to <layer 2>
//    - Remove the data of new <layer 2> (old <child 1>)
// 4) Delete other layers of the chain (<from>, <to>)
// 一次删除任务跨多轮事件循环保存快照链、合并方案和清理进度。
struct snap_remover_t
{
    // 借用命令上下文访问集群配置、事务计数和事件循环。
    cli_tool_t *parent;

    // remove from..to
    // 两个名称界定含首尾的删除区间，末层留空时只删起层。
    std::string from_name, to_name;
    // writers are stopped, we can safely change writable layers
    // 调用者声明写入已停止后，可写子层也能参与反向合并。
    bool writers_stopped = false;
    // use CAS writes (0 = never, 1 = auto, 2 = always)
    // 本层用零、一、二区分禁用、默认和强制，传给合并入口后非零值都会启用 CAS。
    int use_cas = 1;
    // interval between fsyncs
    // 传给合并任务的同步间隔按操作次数计，零值在入口补为 128。
    int fsync_interval = 128;
    // ignore deletion errors
    // 允许离线节点可能残留数据，不能忽略对象删除或同步失败。
    bool down_ok = false;

    // 按完整 inode 编号记录源层在链上的层次，起层为零。
    std::map<inode_t,int> sources;
    // 按 inode 保存扣除冗余后的估算占用字节数。
    std::map<inode_t,uint64_t> inode_used;
    // 保存链外直接子层及发现时的配置修订号，供合并前后复核。
    std::map<inode_t,uint64_t> merge_children; // inode => mod_revision
    // 按末层到起层的顺序保存待删编号，后续沿此顺序清理。
    std::vector<inode_t> chain_list;
    // 将可反向合并的子层映射到其直接父层的层次。
    std::map<inode_t,int> inverse_candidates;
    // 分别记录保留数据的源层和将被清理的原子层，零表示未选中。
    inode_t inverse_parent = 0, inverse_child = 0;
    // 删除区间起层原来的父编号，零表示保留的子层应脱离父链。
    inode_t new_parent = 0;
    // 记录异步步骤的恢复位置，零为首次进入，100 为终态。
    int state = 0;
    // 跨对象清理和配置删除两次等待保存当前源层下标。
    int current_child = 0;
    // 普通子层合并或改挂期间保留遍历位置。
    std::map<inode_t,uint64_t>::iterator child_it;
    // 轮询当前合并或对象清理任务，返回真后不得再次调用。
    std::function<bool(cli_result_t &)> cb;

    // 累计进入改挂和清理流程的名称，部分名称在操作完成前就会登记。
    std::vector<std::string> rebased_images, deleted_images;
    // 记录普通源层清理时使用的完整 inode 编号。
    std::vector<uint64_t> deleted_ids;
    // 保留换名前的子层名和源层名，用于解释名称变化。
    std::string inverse_child_name, inverse_parent_name;
    // 保存换名事务要写入的两份配置，成功后据此更新本地缓存。
    inode_config_t inverse_child_new_cfg, inverse_parent_new_cfg;
    // 跨合并保存普通子层的原名称、父编号及其他配置。
    inode_config_t merge_child_cfg;
    // 保存合并前直接父层的修改修订号，改挂前再次比对。
    uint64_t merge_parent_rev = 0;
    // 记录标记删除事务的修订号，作为配置监听必须追到的位置。
    uint64_t mark_del_rev = 0;
    // 承接子任务结果，并在终态交还整次删除的结果。
    cli_result_t result;

    // 让外层轮询器判断能否取走结果并释放任务。
    bool is_done()
    {
        // 成功和失败都以同一个终态结束，具体原因由结果携带。
        return state == 100;
    }

    // 按保存的阶段续办标记、合并、改挂及逐层清理。
    void loop()
    {
        // 统计读取已发出，恢复后等待占用数据。
        if (state == 1)
            goto resume_1;
        // 继续轮询当前普通子层的合并任务。
        else if (state == 2)
            goto resume_2;
        // 等普通子层改父事务返回后再推进迭代器。
        else if (state == 3)
            goto resume_3;
        // 继续等待反向合并写入选中的源层。
        else if (state == 4)
            goto resume_4;
        // 恢复到换名事务之后，避免重复交换名称。
        else if (state == 5)
            goto resume_5;
        // 继续清理换名后原子层编号下的对象。
        else if (state == 6)
            goto resume_6;
        // 等待原子层配置和名称索引删除完毕。
        else if (state == 7)
            goto resume_7;
        // 等待整条源链的删除标记事务返回。
        else if (state == 8)
            goto resume_8;
        // 继续轮询当前普通源层的对象清理。
        else if (state == 9)
            goto resume_9;
        // 等待当前源层配置删除后再换到下一层。
        else if (state == 10)
            goto resume_10;
        // 事务已有应答，继续等待配置监听追到对应修订号。
        else if (state == 11)
            goto resume_11;
        // 终态重入时直接退出，保留已经生成的结果。
        else if (state == 100)
            goto resume_100;
        // 只有首次进入才应从参数检查开始。
        assert(!state);
        // 缺少起层名称就无法界定删除范围。
        if (from_name == "")
        {
            // 向调用者区分参数缺失和指定镜像不存在。
            result = (cli_result_t){ .err = EINVAL, .text = "Layer to remove argument is missing" };
            // 结束任务，避免发出任何配置写入。
            state = 100;
            return;
        }
        // 未给末层时把删除区间收窄为一个镜像。
        if (to_name == "")
        {
            // 让单层删除复用含两个端点的链遍历。
            to_name = from_name;
        }
        // Find all images to delete
        // 沿父指针核对两个端点的祖先关系并建立源层顺序。
        get_rm_ranks();
        // 找不到层、权限不足或链不相连时不写删除标记。
        if (state == 100)
            return;
        // Mark images as deleted to prevent rebasing newer images on them
        // 先将整段配置标为删除中，阻止后续改挂把它选为新父层。
        mark_deleted();
        // 保存事务等待位置，重入时不重复提交。
        state = 8;
resume_8:
        // 尚有事务未回调时让出事件循环。
        if (parent->waiting > 0)
            return;
        // Wait until we get all changes up to mark_del_rev from the watcher
        // 下一轮只需核对监听进度，无需重新标记。
        state = 11;
resume_11:
        // 本地监听尚未覆盖标记事务时，子层集合可能缺少此前的改挂。
        if (parent->cli->st_cli->etcd_watch_revision_config < mark_del_rev)
            return;
        // Get children to merge - from this point, images shouldn't be rebased to deleted layers
        // 从追平后的配置中收集仍依赖待删链的外部子层。
        get_merge_children();
        // Try to select an inode for the "inverse" optimized scenario
        // Read statistics from etcd to do it
        // 有反向候选时读取源层与候选子层的实际占用。
        read_stats();
        // 此处才检查收集子层或启动统计读取时设置的终态。
        if (state == 100)
            return;
        // 保存统计等待阶段，后续直接进入候选选择。
        state = 1;
resume_1:
        // 统计事务尚未返回时不能比较各层的占用。
        if (parent->waiting > 0)
            return;
        // 只保留一组预计能减少最多复制字节的反向方案。
        choose_inverse_candidate();
        // Merge children one by one, except our "inverse" child
        // 逐个完成普通子层的合并和改挂，再处理下一层。
        for (child_it = merge_children.begin(); child_it != merge_children.end(); child_it++)
        {
            // 反向子层需要复用源层编号，留到普通子层全部处理以后。
            if (child_it->first == inverse_child)
                continue;
            // 按发现时的修订号复核子层，允许尚未开工的子层已经消失。
            if (!recheck_cfg(child_it->first, child_it->second, &merge_child_cfg, true))
                return;
            // 子层消失或已经没有父层时无需再补齐父链数据。
            if (!merge_child_cfg.num || !merge_child_cfg.parent_id)
                continue;
            // 记住直接父层当前版本，检测合并期间的配置变化。
            merge_parent_rev = parent->cli->st_cli->inode_config.at(merge_child_cfg.parent_id).mod_revision;
            // 在启动合并前登记名称，因此错误结果也可能包含尚未改挂的层。
            rebased_images.push_back(merge_child_cfg.name);
            // 普通合并把所需数据补到子层自身，保留其 inode 编号。
            start_merge_child(child_it->first, child_it->first);
resume_2:
            // 合并未完成或已返回错误时停止本轮推进。
            while (!wait_result(2))
                return;
            // 合并后子层必须仍存在且保持原修订号。
            if (!recheck_cfg(child_it->first, child_it->second, NULL, false))
                return;
            // 直接父层也必须保持合并前的配置，才能沿原计划改挂。
            if (!recheck_cfg(merge_child_cfg.parent_id, merge_parent_rev, NULL, false))
                return;
            // 目标父编号为零时直接脱离父链，无需查找新父层。
            if (new_parent)
            {
                // 用最新缓存检查删除区间之外的目标父层。
                auto np_it = parent->cli->st_cli->inode_config.find(new_parent);
                // 目标已消失或标为删除时不能再接收子层。
                if (np_it == parent->cli->st_cli->inode_config.end() || np_it->second.deleted)
                {
                    // New parent is marked as deleted => failure
                    // 构造错误文本仍按编号取名，缓存缺项时此处可能抛出异常。
                    result = (cli_result_t){ .err = ENOENT, .text = "Layer "+parent->cli->st_cli->inode_config
                        .at(new_parent).name+" is deleted and doesn't accept new children" };
                    // 新父层不可用时不提交改挂事务。
                    state = 100;
                    return;
                }
            }
            // 把子层从原直接父层改挂到起层的父层，由事务核对子层和旧父版本。
            parent->change_parent(child_it->first, merge_child_cfg.parent_id, new_parent, &result);
            // 保存改挂等待点，防止重入时重复合并。
            state = 3;
resume_3:
            // 等改挂结果写入共享结果对象后再判断成败。
            if (parent->waiting > 0)
                return;
            // 改挂失败时停止整个删除，保留已合并的数据。
            if (result.err)
            {
                // 把已登记的名称和编号附到错误结果。
                result.data = my_result(result.data);
                // 终止后续源层清理，避免继续拆除当前依赖。
                state = 100;
                return;
            }
            else if (parent->progress)
                printf("%s\n", result.text.c_str());
        }
        // Merge our "inverse" child into our "inverse" parent
        // 只有找到占用差为正的候选对才执行反向流程。
        if (inverse_child != 0)
        {
            // 以原子层为合并末端，将数据写到选中的祖先编号。
            start_merge_child(inverse_child, inverse_parent);
resume_4:
            // 反向合并尚未完成时不能切换名称索引。
            while (!wait_result(4))
                return;
            // Delete "inverse" child metadata, swap it with the parent,
            // and also change parent links to the previous "inverse" child
            // 交换父子两层的名称和索引，并把原子层的下一级改挂到保留编号。
            rename_inverse_parent();
            // 准备换名时若配置已经消失，保留错误并退出。
            if (state == 100)
                return;
            // 换名事务只提交一次，后续从应答检查处恢复。
            state = 5;
resume_5:
            // 事务尚未完成时不能删除原子层对象。
            if (parent->waiting > 0)
                return;
            // Delete "inverse" child data
            // 名称已切换，按原子层编号清理不再承载该名称的数据。
            start_delete_source(inverse_child);
resume_6:
            // 对象清理报错时保留换名后的配置以便后续处理。
            while (!wait_result(6))
                return;
            // Finally remove the unneeded "inverse" child, renamed to parent
            // 对象清理结束后删除原子层编号及其现在使用的源层名称索引。
            delete_inode_config(inverse_child);
            // 缺少待删除配置时不覆盖已经设置的错误终态。
            if (state == 100)
                return;
            // 保存反向子层元数据删除的等待位置。
            state = 7;
resume_7:
            // 等该配置事务结束后再遍历其余源层。
            if (parent->waiting > 0)
                return;
        }
        // Delete parents, except the "inverse" one
        // 从末层向起层清理，每层先删对象再删配置。
        for (current_child = 0; current_child < chain_list.size(); current_child++)
        {
            // 被反向合并复用的 inode 现在承载保留镜像，必须跳过。
            if (chain_list[current_child] == inverse_parent)
                continue;
            {
                // 读取当前源层名称，避免沿用换名前的旧映射。
                auto parent_it = parent->cli->st_cli->inode_config.find(chain_list[current_child]);
                // 缓存仍有配置时才有名称可登记。
                if (parent_it != parent->cli->st_cli->inode_config.end())
                    deleted_images.push_back(parent_it->second.name);
                // 即使名称缺失也记录本次准备清理的完整编号。
                deleted_ids.push_back(chain_list[current_child]);
            }
            // 为当前源层创建独立的对象清理任务。
            start_delete_source(chain_list[current_child]);
resume_9:
            // 等待对象清理收尾，失败时不再主动删除这一层的配置。
            while (!wait_result(9))
                return;
            // 按当前编号和名称在同一事务中清除配置与索引。
            delete_inode_config(chain_list[current_child]);
            // 配置查找失败时直接保留终态。
            if (state == 100)
                return;
            // 记录当前层已发出元数据删除请求。
            state = 10;
resume_10:
            // 当前层回调未结束时保持下标不变。
            if (parent->waiting > 0)
                return;
        }
        // 全部源层遍历结束，允许外层回收任务。
        state = 100;
        // 用成功结果收尾，并保留最后一项子任务的数据字段。
        result = (cli_result_t){
            .err = 0,
            .text = "",
            // 把整段删除累计的编号、名称和换名信息并入返回值。
            .data = my_result(result.data),
        };
resume_100:
        // Done
        return;
    }

    // 对照预期修订号检查缓存，可按调用阶段容忍缺失并返回配置副本。
    bool recheck_cfg(inode_t ino, uint64_t mod_rev, inode_config_t *copy, bool allow_enoent)
    {
        // 按含池号的 inode 查找当前配置，避免名称变化影响定位。
        auto cfg_it = parent->cli->st_cli->inode_config.find(ino);
        // 层已从本地配置中消失时按调用者指定的阶段处理。
        if (cfg_it == parent->cli->st_cli->inode_config.end())
        {
            // 合并后的复核不允许依赖层消失。
            if (!allow_enoent)
            {
                // 分别返回池号和池内编号，标明消失的是哪一层。
                result = (cli_result_t){ .err = ENOENT, .text = "Inode "+std::to_string(INODE_NO_POOL(ino))+
                    " from pool "+std::to_string(INODE_POOL(ino))+" disappeared during deletion" };
                // 将缺失设为终止错误，阻止按旧依赖继续改挂。
                state = 100;
                return false;
            }
            // 允许缺失且调用者需要副本时清除上一轮留下的配置。
            if (copy)
                *copy = {};
            // 允许缺失时由调用者根据空副本跳过这一层。
            return true;
        }
        // 修订号只要不同就拒绝继续使用原合并计划。
        if (cfg_it->second.mod_revision != mod_rev)
        {
            // 通知上层重新获取配置后再尝试删除。
            result = (cli_result_t){ .err = EAGAIN, .text = "Layer "+cfg_it->second.name+" modified during deletion" };
            // 本任务不自动重放已完成的合并。
            state = 100;
            return false;
        }
        // 仅在需要跨异步步骤保存配置时复制。
        if (copy)
            *copy = cfg_it->second;
        // 配置存在且版本一致，可以继续使用。
        return true;
    }

    // 推动当前子任务，并在未完成时记住调用方的恢复阶段。
    bool wait_result(int base_state)
    {
        // 已处于终态或没有子回调时直接放行，此返回值本身不证明子任务成功。
        if (state == 100 || !cb)
            return true;
        // 每次轮询把结果写入同一对象，未完成就让出本轮。
        while (!cb(result))
        {
            // 保存该子任务对应的恢复编号，避免再次创建任务。
            state = base_state;
            // 通知外层本轮不能进入下一步骤。
            return false;
        }
        // 完成回调可能已经释放子任务，立即清除入口。
        cb = NULL;
        // 子任务已经结束时还要检查其业务错误。
        if (result.err)
        {
            // 在子任务错误详情上补充本次删除的累计信息。
            result.data = my_result(result.data);
            // 错误不在这里重试，转入整段删除的终态。
            state = 100;
            // 让当前调用点立即返回，避免继续执行依赖成功的动作。
            return false;
        }
        else if (parent->progress)
            printf("%s\n", result.text.c_str());
        // 子任务正常结束后允许外层推进。
        return true;
    }

    // 保留子任务已有数据，并叠加镜像级删除信息。
    json11::Json my_result(json11::Json src)
    {
        // 复制对象字段，避免改动原子任务结果。
        auto obj = src.object_items();
        // 返回普通源层清理时登记的完整编号。
        obj["deleted_ids"] = deleted_ids;
        // 返回清理前能从缓存取得的源层名称。
        obj["deleted_images"] = deleted_images;
        // 返回进入普通改挂流程的子层名称。
        obj["rebased_images"] = rebased_images;
        // 记录反向合并中让出原名称的源层。
        obj["renamed_from"] = inverse_parent_name;
        // 记录保留编号换用的子层名称，供批量结果还原。
        obj["renamed_to"] = inverse_child_name;
        return obj;
    }

    // 核实删除端点在同一父链上，并建立按祖先距离排列的层次表。
    void get_rm_ranks()
    {
        // 按用户给出的起层名查找配置。
        inode_config_t *from_cfg = parent->get_inode_cfg(from_name);
        // 起层不存在时无法确定删除后应接回的父层。
        if (!from_cfg)
        {
            // 以找不到起层结束，尚未修改集群配置。
            result = (cli_result_t){ .err = ENOENT, .text = "Layer "+from_name+" not found" };
            state = 100;
            return;
        }
        // 单独解析末层，它是向上追溯的起点。
        inode_config_t *to_cfg = parent->get_inode_cfg(to_name);
        // 末层缺失时不能用起层替代已明确指定的范围。
        if (!to_cfg)
        {
            // 报告无法定位的末层名称。
            result = (cli_result_t){ .err = ENOENT, .text = "Layer "+to_name+" not found" };
            state = 100;
            return;
        }
        // Check that to_cfg is actually a child of from_cfg
        // FIXME de-copypaste the following piece of code with snap_merger_t
        // 从后代端开始沿唯一父指针向祖先移动。
        inode_config_t *cur = to_cfg;
        // 先纳入末层，保证单层删除也有一个源编号。
        chain_list.push_back(cur->num);
        // 尚未到达起层且仍有父编号时继续向上查找。
        while (cur->num != from_cfg->num && cur->parent_id != 0)
        {
            // 用当前层记录的父编号定位下一层配置。
            auto it = parent->cli->st_cli->inode_config.find(cur->parent_id);
            // 父编号存在但配置缺失表示链在中途断开。
            if (it == parent->cli->st_cli->inode_config.end())
            {
                char buf[1024];
                snprintf(buf, 1024, "Parent inode of layer %s (id 0x%jx) not found", cur->name.c_str(), cur->parent_id);
                // 报告缺失的父层，放弃这条不完整的删除链。
                result = (cli_result_t){ .err = ENOENT, .text = buf };
                state = 100;
                return;
            }
            // 将刚找到的父层作为下一轮检查对象。
            cur = &it->second;
            // 逐层检查向上访问到的父层是否允许写操作。
            if (!parent->check_image_perm(*cur, true))
            {
                // 无权修改该祖先时拒绝整段删除。
                result = (cli_result_t){ .err = EACCES, .text = "Image permission denied" };
                state = 100;
                return;
            }
            // 按向上访问的顺序把已检查的祖先加入清理表。
            chain_list.push_back(cur->num);
        }
        // 到达根仍未遇到起层，说明两个端点不构成指定区间。
        if (cur->num != from_cfg->num)
        {
            // 把祖先关系不成立作为参数错误返回。
            result = (cli_result_t){ .err = EINVAL, .text = "Layer "+to_name+" is not a child of "+from_name };
            state = 100;
            return;
        }
        // 保存起层之外的父编号，所有普通子层最终都接到这里。
        new_parent = from_cfg->parent_id;
        // Calculate ranks
        // 遍历顺序从末层开始，初始层次取链长减一。
        int i = chain_list.size()-1;
        // 为每个源编号建立可直接按父编号查询的层次。
        for (inode_t item: chain_list)
        {
            // 逐层递减，使起层为零、越靠近末层数值越大。
            sources[item] = i--;
        }
    }

    // 找出直接挂在待删区间上、但本身不在区间内的镜像。
    void get_merge_children()
    {
        // Get all children of from..to
        // 扫描全部已知配置，覆盖从任一中间层分出的支链。
        for (auto & ic: parent->cli->st_cli->inode_config)
        {
            // 没有父层的镜像不依赖本次删除区间。
            if (!ic.second.parent_id)
            {
                continue;
            }
            // 按直接父编号查询它是否属于源链。
            auto it = sources.find(ic.second.parent_id);
            // 只保留链外子层，链内节点由源层清理流程负责。
            if (it != sources.end() && sources.find(ic.second.num) == sources.end())
            {
                // 合并和改挂都会修改子层，因此要求写权限。
                if (!parent->check_image_perm(ic.second, true))
                {
                    // 发现不可修改的子层即报告权限错误。
                    result = (cli_result_t){ .err = EACCES, .text = "Image permission denied" };
                    // 停止继续收集，已经提交的删除标记不会在此撤销。
                    state = 100;
                    return;
                }
                // 记录子层当前修订号，以便真正合并时识别并发变化。
                merge_children[ic.second.num] = ic.second.mod_revision;
                // 只读子层或调用者已声明停写时才考虑把子层合入祖先。
                if (ic.second.readonly || writers_stopped)
                {
                    // 保存直接父层的层次，限制候选祖先的搜索范围。
                    inverse_candidates[ic.second.num] = it->second;
                }
            }
        }
    }

    // 批量读取反向合并候选及源层的占用统计。
    void read_stats()
    {
        // 没有可反向合并的子层时省去整次统计事务。
        if (inverse_candidates.size() == 0)
        {
            return;
        }
        // 把各层的单键查询拼成一次 etcd 事务。
        json11::Json::array reads;
        // 逐个读取候选子层，估算反向合并需要复制的数据量。
        for (auto cp: inverse_candidates)
        {
            // 取候选的完整编号以拆分池号和池内编号。
            inode_t inode = cp.first;
            // 按候选层的统计键追加范围读取请求。
            reads.push_back(json11::Json::object {
                { "request_range", json11::Json::object {
                    { "key", base64_encode(
                        parent->cli->st_cli->etcd_prefix+
                        "/inode/stats/"+std::to_string(INODE_POOL(inode))+
                        "/"+std::to_string(INODE_NO_POOL(inode))
                    ) },
                } }
            });
        }
        // 源链每层都可能成为保留数据的目标。
        for (auto cp: sources)
        {
            // 用源层编号构造与候选子层相同格式的统计键。
            inode_t inode = cp.first;
            // 把源层占用查询追加到同一批读取中。
            reads.push_back(json11::Json::object {
                { "request_range", json11::Json::object {
                    { "key", base64_encode(
                        parent->cli->st_cli->etcd_prefix+
                        "/inode/stats/"+std::to_string(INODE_POOL(inode))+
                        "/"+std::to_string(INODE_NO_POOL(inode))
                    ) },
                } }
            });
        }
        // 发出请求前增加等待计数，阻止提前选定反向目标。
        parent->waiting++;
        // 一次提交所有统计读取，由应答回调填充占用表。
        parent->cli->st_cli->etcd_txn_slow(json11::Json::object {
            { "success", reads },
        }, [this](std::string err, json11::Json data)
        {
            // 收到应答先归还本次事务占用的等待计数。
            parent->waiting--;
            // 统计请求出错时不再据此选择合并方向。
            if (err != "")
            {
                // 将 etcd 通信错误转为命令层的输入输出错误。
                result = (cli_result_t){ .err = EIO, .text = "Error reading layer statistics from etcd: "+err };
                // 本次删除到此结束，不自动退回普通合并。
                state = 100;
                return;
            }
            // 逐条解析各统计键的读取结果。
            for (auto inode_result: data["responses"].array_items())
            {
                // 没有统计记录的层跳过，后续按映射默认值零参与比较。
                if (inode_result["response_range"]["kvs"].array_items().size() == 0)
                {
                    continue;
                }
                // 解码首个键值对，提取完整键名和统计对象。
                auto kv = parent->cli->st_cli->parse_etcd_kv(inode_result["response_range"]["kvs"][0]);
                // 接收统计键中的池号，用于查询冗余布局。
                pool_id_t pool_id = 0;
                // 先接收池内编号，稍后再补上池号高位。
                inode_t inode = 0;
                // 额外尝试读取一个字符，用来识别编号后多余的内容。
                char null_byte = 0;
                // 跳过集群前缀和统计路径，解析池号与池内编号。
                int scanned = sscanf(kv.key.c_str() + parent->cli->st_cli->etcd_prefix.length()+13, "%u/%ju%c", &pool_id, &inode, &null_byte);
                // 字段数不为二或池内编号为零都视作异常统计键。
                if (scanned != 2 || !inode)
                {
                    // 返回错误键名，停止使用这批统计。
                    result = (cli_result_t){ .err = EIO, .text = "Bad key returned from etcd: "+kv.key };
                    state = 100;
                    return;
                }
                // 查出这条记录所属池的副本数或纠删码布局。
                auto pool_cfg_it = parent->cli->st_cli->pool_config.find(pool_id);
                // 池配置已消失时无法从原始占用换算有效字节。
                if (pool_cfg_it == parent->cli->st_cli->pool_config.end())
                {
                    // 向上层报告缺少的池号并终止。
                    result = (cli_result_t){ .err = ENOENT, .text = "Pool "+std::to_string(pool_id)+" does not exist" };
                    state = 100;
                    return;
                }
                // 恢复完整 inode 编号，避免不同池的同号镜像共用统计。
                inode = INODE_WITH_POOL(pool_id, inode);
                // 取当前池布局作为占用折算依据。
                auto & pool_cfg = pool_cfg_it->second;
                // 原始字节数先整除每组分片数，副本池由此得到单份估值。
                uint64_t used_bytes = kv.value["raw_used"].uint64_value() / pool_cfg.pg_size;
                // 非副本池还要计入一组中的全部数据分片。
                if (pool_cfg.scheme != POOL_SCHEME_REPLICATED)
                {
                    // 乘以总分片数减校验分片数，估算有效数据字节。
                    used_bytes *= (pool_cfg.pg_size - pool_cfg.parity_chunks);
                }
                // 按完整编号保存结果，供候选对比较。
                inode_used[inode] = used_bytes;
            }
            // 统计表填完后唤醒外层选择反向目标。
            parent->ringloop->wakeup();
        });
    }

    // 在可用祖先与子层组合中选出占用差最大的正收益方案。
    void choose_inverse_candidate()
    {
        // 初始没有节省量，所有差值都非正时沿用普通合并。
        uint64_t max_diff = 0;
        // 对每个允许反向合并的链外子层分别估算。
        for (auto cp: inverse_candidates)
        {
            // 取当前候选子层的完整编号。
            inode_t child = cp.first;
            // 查子层占用，缺少统计时映射会补零。
            uint64_t child_used = inode_used[child];
            // 直接父层的层次决定哪些源层在该子层的祖先路径上。
            int rank = cp.second;
            // 将层次换算为逆序链下标，从直接父层一直比较到起层。
            for (int i = chain_list.size()-1-rank; i < chain_list.size(); i++)
            {
                // 当前源层是可以复用其编号的祖先。
                inode_t parent = chain_list[i];
                // 读取祖先的有效占用字节估值。
                uint64_t parent_used = inode_used[parent];
                // 祖先更大且差值严格优于已选方案才替换，平局保留先选者。
                if (parent_used > child_used && (!max_diff || max_diff < (parent_used-child_used)))
                {
                    // 记录预计省去的复制字节数。
                    max_diff = (parent_used-child_used);
                    // 将这个祖先指定为反向合并写入目标。
                    inverse_parent = parent;
                    // 配对保存合并后要让出原编号的子层。
                    inverse_child = child;
                }
            }
        }
    }

    // 在一次条件事务中交换名称、重建索引并改挂原子层的直接后代。
    void rename_inverse_parent()
    {
        // 反向合并结束后重新定位原子层配置。
        auto child_it = parent->cli->st_cli->inode_config.find(inverse_child);
        // 原子层已消失时无法安全构造换名配置。
        if (child_it == parent->cli->st_cli->inode_config.end())
        {
            char buf[1024];
            snprintf(buf, 1024, "Inode 0x%jx disappeared", inverse_child);
            // 报告缺失的原子层编号，停止元数据切换。
            result = (cli_result_t){ .err = EIO, .text = std::string(buf) };
            state = 100;
            return;
        }
        // 重新查找已接收合并数据的目标祖先。
        auto target_it = parent->cli->st_cli->inode_config.find(inverse_parent);
        // 祖先配置缺失时不能让其接管子层名称。
        if (target_it == parent->cli->st_cli->inode_config.end())
        {
            char buf[1024];
            snprintf(buf, 1024, "Inode 0x%jx disappeared", inverse_parent);
            // 用输入输出错误结束，不提交不完整的换名事务。
            result = (cli_result_t){ .err = EIO, .text = std::string(buf) };
            state = 100;
            return;
        }
        // 取原子层配置作为保留镜像属性的来源。
        inode_config_t *child_cfg = &child_it->second;
        // 取目标祖先配置以保留其编号和加密信息。
        inode_config_t *target_cfg = &target_it->second;
        // 记下合并后仍要对外提供的子层名称。
        inverse_child_name = child_cfg->name;
        // 记下将转交给待清理编号的祖先原名。
        inverse_parent_name = target_cfg->name;
        // 为原子层编号生成配置键，换名后该编号将被删除。
        std::string child_cfg_key = base64_encode(
            parent->cli->st_cli->etcd_prefix+
            "/config/inode/"+std::to_string(INODE_POOL(inverse_child))+
            "/"+std::to_string(INODE_NO_POOL(inverse_child))
        );
        // 为保留的目标祖先编号生成配置键。
        std::string target_cfg_key = base64_encode(
            parent->cli->st_cli->etcd_prefix+
            "/config/inode/"+std::to_string(INODE_POOL(inverse_parent))+
            "/"+std::to_string(INODE_NO_POOL(inverse_parent))
        );
        // 定位祖先原名的索引，稍后改指原子层编号。
        std::string target_idx_key = base64_encode(
            parent->cli->st_cli->etcd_prefix+"/index/image/"+inverse_parent_name
        );
        // Fill new configuration
        // 保留编号继承原子层的名称、大小和访问属性。
        inverse_parent_new_cfg = *child_cfg;
        // 清除删除标记，使保留编号继续承载镜像。
        inverse_parent_new_cfg.deleted = false;
        // 合并数据实际位于目标祖先，配置必须沿用其编号。
        inverse_parent_new_cfg.num = target_cfg->num;
        // 沿用目标数据对应的加密密钥配置。
        inverse_parent_new_cfg.enc_key = target_cfg->enc_key;
        // 让保留编号越过待删区间，直接接到起层原来的父层。
        inverse_parent_new_cfg.parent_id = new_parent;
        // 原子层编号另存一份配置，供后续清理定位。
        inverse_child_new_cfg = *child_cfg;
        // 把祖先旧名交给即将清理的原子层编号。
        inverse_child_new_cfg.name = inverse_parent_name;
        // 把两份配置的版本约束放入同一组事务前提。
        json11::Json::array cmp = json11::Json::array {
            // 原子层的修改修订号不得高于生成换名方案时的值。
            json11::Json::object {
                { "target", "MOD" },
                { "key", child_cfg_key },
                { "result", "LESS" },
                { "mod_revision", child_cfg->mod_revision+1 },
            },
            // 目标祖先也不能出现更新的配置版本。
            json11::Json::object {
                { "target", "MOD" },
                { "key", target_cfg_key },
                { "result", "LESS" },
                { "mod_revision", target_cfg->mod_revision+1 },
            },
        };
        // 所有版本比较通过后才执行整组配置及索引写入。
        json11::Json::array txn = json11::Json::array {
            // child -> rename to parent
            // 将改用祖先名称的配置写回原子层编号。
            json11::Json::object {
                { "request_put", json11::Json::object {
                    { "key", child_cfg_key },
                    { "value", base64_encode(json11::Json(parent->cli->st_cli->serialize_inode_cfg(&inverse_child_new_cfg)).dump()) },
                } },
            },
            // 将祖先旧名的索引改指原子层所在池和池内编号。
            json11::Json::object {
                { "request_put", json11::Json::object {
                    { "key", target_idx_key },
                    { "value", base64_encode(json11::Json({
                        { "id", INODE_NO_POOL(inverse_child) },
                        { "pool_id", (uint64_t)INODE_POOL(inverse_child) },
                    }).dump()) },
                } },
            },
            // parent -> rename to child
            // 把继承子层属性的新配置写到保留的祖先编号。
            json11::Json::object {
                { "request_put", json11::Json::object {
                    { "key", target_cfg_key },
                    { "value", base64_encode(json11::Json(parent->cli->st_cli->serialize_inode_cfg(&inverse_parent_new_cfg)).dump()) },
                } },
            },
            // 让原子层名称解析到已经接收合并数据的祖先编号。
            json11::Json::object {
                { "request_put", json11::Json::object {
                    { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/index/image/"+child_cfg->name) },
                    { "value", base64_encode(json11::Json({
                        { "id", INODE_NO_POOL(inverse_parent) },
                        { "pool_id", (uint64_t)INODE_POOL(inverse_parent) },
                    }).dump()) },
                } },
            },
        };
        // Reparent children of inverse_child
        // 扫描本地配置，找出仍引用原子层编号的直接后代。
        for (auto & cp: parent->cli->st_cli->inode_config)
        {
            // 仅改挂直接子层，更深后代的父编号保持不变。
            if (cp.second.parent_id == child_cfg->num)
            {
                // 复制后代配置，事务成功前不直接改写缓存。
                auto cp_cfg = cp.second;
                // 把后代的父编号改为接管原名称的目标祖先。
                cp_cfg.parent_id = inverse_parent;
                // 按后代自身的池号和编号定位配置键。
                auto cp_key = base64_encode(
                    parent->cli->st_cli->etcd_prefix+
                    "/config/inode/"+std::to_string(INODE_POOL(cp.second.num))+
                    "/"+std::to_string(INODE_NO_POOL(cp.second.num))
                );
                // 将这个后代的修订号也纳入换名事务的前置比较。
                cmp.push_back(json11::Json::object {
                    { "target", "MOD" },
                    { "key", cp_key },
                    { "result", "LESS" },
                    { "mod_revision", cp.second.mod_revision+1 },
                });
                // 把后代改父与两层换名安排在同一次提交中。
                txn.push_back(json11::Json::object {
                    { "request_put", json11::Json::object {
                        { "key", cp_key },
                        { "value", base64_encode(json11::Json(parent->cli->st_cli->serialize_inode_cfg(&cp_cfg)).dump()) },
                    } },
                });
            }
        }
        // 先登记待完成事务，防止提前进入旧对象清理。
        parent->waiting++;
        // 提交全部版本约束和写入，只有比较通过才切换整组映射。
        parent->cli->st_cli->etcd_txn_slow(json11::Json::object {
            { "compare", cmp },
            { "success", txn },
        }, [this](std::string err, json11::Json res)
        {
            // 事务应答到达后解除换名等待。
            parent->waiting--;
            // 通信失败时无法从本次应答确认换名结果。
            if (err != "")
            {
                // 返回涉及的两个名称及底层事务错误。
                result = (cli_result_t){ .err = EIO, .text = "Error renaming "+inverse_parent_name+" to "+inverse_child_name+": "+err };
                // 停止本轮删除，不在此自动重发换名。
                state = 100;
                return;
            }
            // 请求成功送达但版本比较未通过时不执行换名写入。
            if (!res["succeeded"].bool_value())
            {
                // 将参与换名的配置冲突报告为可重试错误。
                result = (cli_result_t){
                    .err = EAGAIN,
                    .text = "Parent ("+inverse_parent_name+"), child ("+inverse_child_name+"), or one of its children"
                        " configuration was modified during rename",
                };
                // 结束当前方案，避免清理仍在承载原名称的编号。
                state = 100;
                return;
            }
            // 原子层新配置使用这次换名事务的提交修订号。
            inverse_child_new_cfg.mod_revision = res["header"]["revision"].uint64_value();
            // 保留编号的新配置与原子层共享同一事务修订号。
            inverse_parent_new_cfg.mod_revision = res["header"]["revision"].uint64_value();
            // 先移除原子层旧名称映射，避免本地查到过期编号。
            parent->cli->st_cli->inode_by_name.erase(inverse_child_name);
            // 同步移除祖先旧名称映射，为交换后的索引腾出位置。
            parent->cli->st_cli->inode_by_name.erase(inverse_parent_name);
            // 将换成祖先旧名的原子层写回本地配置缓存。
            parent->cli->st_cli->insert_inode_config(inverse_child_new_cfg);
            // 让本地按子层名称查询立即得到保留编号。
            parent->cli->st_cli->insert_inode_config(inverse_parent_new_cfg);
            if (parent->progress)
                printf("Layers %s and %s swapped\n", inverse_parent_name.c_str(), inverse_child_name.c_str());
            // 唤醒删除状态机，开始清理原子层编号。
            parent->ringloop->wakeup();
        });
    }

    // 对象清理后按当前配置版本删除 inode 配置及其名称索引。
    void delete_inode_config(inode_t cur)
    {
        // 用待清理编号重新读取配置，换名后名称可能已经改变。
        auto cur_cfg_it = parent->cli->st_cli->inode_config.find(cur);
        // 配置已消失时无法确定应删除哪个名称索引。
        if (cur_cfg_it == parent->cli->st_cli->inode_config.end())
        {
            char buf[1024];
            snprintf(buf, 1024, "Inode 0x%jx disappeared", cur);
            // 报告编号缺失，不尝试按旧名称清索引。
            result = (cli_result_t){ .err = EIO, .text = std::string(buf) };
            state = 100;
            return;
        }
        // 取本次条件删除所依据的配置版本。
        inode_config_t *cur_cfg = &cur_cfg_it->second;
        // 复制当前名称供事务请求及异步回调继续使用。
        std::string cur_name = cur_cfg->name;
        // 由池号和池内编号生成待删除的配置键。
        std::string cur_cfg_key = base64_encode(
            parent->cli->st_cli->etcd_prefix+
            "/config/inode/"+std::to_string(INODE_POOL(cur))+
            "/"+std::to_string(INODE_NO_POOL(cur))
        );
        // 记录在途删除事务，外层据此保留当前源层位置。
        parent->waiting++;
        // 把配置和名称索引的删除放入同一个条件事务。
        parent->cli->st_cli->etcd_txn_slow(json11::Json::object {
            // 只比较 inode 配置的修改修订号，索引没有单独的版本比较。
            { "compare", json11::Json::array {
                json11::Json::object {
                    { "target", "MOD" },
                    { "key", cur_cfg_key },
                    { "result", "LESS" },
                    // 以原修订号加一为严格上界，拒绝更新的配置。
                    { "mod_revision", cur_cfg->mod_revision+1 },
                },
            } },
            // 条件通过时一起移除按编号和按名称访问的入口。
            { "success", json11::Json::array {
                // 删除当前 inode 的配置键。
                json11::Json::object {
                    { "request_delete_range", json11::Json::object {
                        { "key", cur_cfg_key },
                    } },
                },
                // 删除配置当前名称对应的镜像索引键。
                json11::Json::object {
                    { "request_delete_range", json11::Json::object {
                        { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/index/image/"+cur_name) },
                    } },
                },
            } },
        // 按值保留编号和名称，以便应答后同步本地缓存。
        }, [this, cur, cur_name](std::string err, json11::Json res)
        {
            // 收到事务结果后结束这一层的等待。
            parent->waiting--;
            // 通信失败时不根据猜测改动本地映射。
            if (err != "")
            {
                // 把删除元数据时的 etcd 错误交还调用者。
                result = (cli_result_t){ .err = EIO, .text = "Error deleting "+cur_name+": "+err };
                // 此前对象清理不会随配置删除错误自动回滚。
                state = 100;
                return;
            }
            // 比较失败表示事务没有执行预定的删除操作。
            if (!res["succeeded"].bool_value())
            {
                // 返回版本冲突，要求重新核对该层配置。
                result = (cli_result_t){ .err = EAGAIN, .text = "Layer "+cur_name+" was modified during deletion" };
                // 终止遍历，阻止后续层继续清理。
                state = 100;
                return;
            }
            // Modify inode_config for library users to be able to take it from there immediately
            // 提交成功后立即取消按名称查询的本地入口。
            parent->cli->st_cli->inode_by_name.erase(cur_name);
            // 同时移除按编号查询的配置，使库调用者立即看到删除结果。
            parent->cli->st_cli->inode_config.erase(cur);
            if (parent->progress)
                printf("Layer %s deleted\n", cur_name.c_str());
            // 通知外层可以推进到下一个源层。
            parent->ringloop->wakeup();
        });
    }

    // 把子层和写入目标解析为名称，创建可轮询的合并任务。
    void start_merge_child(inode_t child_inode, inode_t target_inode)
    {
        // 根据子层编号取得本次合并的末端名称。
        auto child_it = parent->cli->st_cli->inode_config.find(child_inode);
        // 子层已消失时无法构造合并范围。
        if (child_it == parent->cli->st_cli->inode_config.end())
        {
            char buf[1024];
            snprintf(buf, 1024, "Inode 0x%jx disappeared", child_inode);
            // 报告缺失的子层编号，不创建合并回调。
            result = (cli_result_t){ .err = EIO, .text = std::string(buf) };
            state = 100;
            return;
        }
        // 单独定位写入目标，反向合并时它与子层不同。
        auto target_it = parent->cli->st_cli->inode_config.find(target_inode);
        // 目标配置缺失时不能确定数据应写入哪一层。
        if (target_it == parent->cli->st_cli->inode_config.end())
        {
            char buf[1024];
            snprintf(buf, 1024, "Inode 0x%jx disappeared", target_inode);
            // 保存目标消失的错误并结束本次启动。
            result = (cli_result_t){ .err = EIO, .text = std::string(buf) };
            state = 100;
            return;
        }
        // 把数据复制交给合并状态机，后续通过回调获取结果。
        cb = parent->start_merge(json11::Json::object {
            // 合并从整个删除区间的起层开始。
            { "from", from_name },
            // 以当前支链的子层为末端，只沿其实际祖先路径合并。
            { "to", child_it->second.name },
            // 普通流程写子层自身，反向流程写选中的祖先。
            { "target", target_it->second.name },
            // 保留源对象供其他支链读取，统一清理由外层负责。
            { "delete_source", false },
            // 传递数值型 CAS 选项，合并入口会把非零值归为启用。
            { "cas", use_cas },
            // 沿用调用者提供的同步间隔。
            { "fsync_interval", fsync_interval },
        });
    }

    // 为整条源链生成带版本条件的删除标记事务。
    void mark_deleted()
    {
        // 分别积累配置版本比较和全部通过后执行的写入。
        json11::Json::array cmp, ok;
        // 逐层组装事务，使区间内的标记一并提交。
        for (current_child = 0; current_child < chain_list.size(); current_child++)
        {
            // 从逆序链取出本轮要标记的完整编号。
            inode_t ino = chain_list[current_child];
            // 以当前缓存配置为副本来源和修订号依据。
            auto & inode_cfg = parent->cli->st_cli->inode_config.at(ino);
            // 按池号及池内编号构造该层的配置键。
            std::string inode_cfg_key = base64_encode(
                parent->cli->st_cli->etcd_prefix+
                "/config/inode/"+std::to_string(INODE_POOL(ino))+
                "/"+std::to_string(INODE_NO_POOL(ino))
            );
            // 先复制配置，避免事务尚未成功就改变本地可见状态。
            inode_config_t new_cfg = inode_cfg;
            // 只设置逻辑删除标记，此时数据对象仍供子层合并使用。
            new_cfg.deleted = true;
            // 要求这一层的修改修订号没有超过已读取的版本。
            cmp.push_back(json11::Json::object {
                { "target", "MOD" },
                { "key", inode_cfg_key },
                { "result", "LESS" },
                { "mod_revision", inode_cfg.mod_revision+1 },
            });
            // 把带删除标记的完整配置序列化后加入成功写入列表。
            ok.push_back(json11::Json::object {
                { "request_put", json11::Json::object {
                    { "key", inode_cfg_key },
                    { "value", base64_encode(json11::Json(parent->cli->st_cli->serialize_inode_cfg(&new_cfg)).dump()) },
                } },
            });
        }
        // 登记整条源链共用的一次在途事务。
        parent->waiting++;
        // 同时提交所有比较与写入，任一比较失败都不执行本批写入。
        parent->cli->st_cli->etcd_txn_slow(json11::Json::object {
            { "compare", cmp },
            { "success", ok },
        }, [this](std::string err, json11::Json res)
        {
            // 回调先归还等待计数，再按事务结果推进。
            parent->waiting--;
            // 通信异常时不能确认删除标记事务的提交结果。
            if (err != "")
            {
                // 将标记阶段的底层错误报告为输入输出错误。
                result = (cli_result_t){ .err = EIO, .text = "Error marking layers as deleted: "+err };
                // 停止当前任务，不进入子层合并。
                state = 100;
                return;
            }
            // 版本比较未通过时整批标记没有按计划写入。
            if (!res["succeeded"].bool_value())
            {
                // 告知上层删除区间内发生配置变化，需要重新规划。
                result = (cli_result_t){ .err = EAGAIN, .text = "Some layers between "+from_name+" and "+to_name+" were modified during deletion" };
                // 终止本次方案，不自动覆盖并发配置。
                state = 100;
                return;
            }
            // 事务成功后逐层补齐本地缓存中的删除标记。
            for (inode_t ino: chain_list)
            {
                // 重新查找缓存，允许等待期间某个编号已经消失。
                auto it = parent->cli->st_cli->inode_config.find(ino);
                // 只更新仍存在的条目，避免重建已移除的配置。
                if (it != parent->cli->st_cli->inode_config.end())
                    // 让本地调用者立即看到该层不再接受新的改挂。
                    it->second.deleted = true;
            }
            // 保存提交修订号，后续还要等配置监听覆盖此前的全部变化。
            mark_del_rev = res["header"]["revision"].uint64_value();
            if (parent->progress)
                printf("Layers between %s and %s marked as deleted\n", from_name.c_str(), to_name.c_str());
            // 唤醒外层从事务等待转到监听进度检查。
            parent->ringloop->wakeup();
        });
    }

    // 为指定源层启动整层对象清理，配置删除另行执行。
    void start_delete_source(inode_t inode)
    {
        // 先按完整编号确认本地仍能定位源层。
        auto source = parent->cli->st_cli->inode_config.find(inode);
        // 源层已消失时不创建对象删除任务。
        if (source == parent->cli->st_cli->inode_config.end())
        {
            char buf[1024];
            snprintf(buf, 1024, "Inode 0x%jx disappeared", inode);
            // 将消失的编号写入错误结果，供上层定位中断位置。
            result = (cli_result_t){ .err = EIO, .text = std::string(buf) };
            state = 100;
            return;
        }
        // 保存对象清理回调，后续由当前阶段的等待逻辑轮询。
        cb = parent->start_rm_data(json11::Json::object {
            // 传递待清理的完整 inode 编号，不按换名前的名称定位。
            { "inode", inode },
            // 显式传入编号高位中的池号，供清理入口重组编号。
            { "pool", (uint64_t)INODE_POOL(inode) },
            // 沿用同步间隔参数，当前对象清理入口没有读取该字段。
            { "fsync_interval", fsync_interval },
            // 将离线 OSD 的容忍策略交给对象清理结果判定。
            { "down_ok", down_ok },
        });
    }
};

// 把单段镜像删除请求包装成由事件循环反复调用的任务。
std::function<bool(cli_result_t &)> cli_tool_t::start_rm(json11::Json cfg)
{
    // 为本次删除分配跨回调保存的独立状态。
    auto snap_remover = new snap_remover_t();
    // 关联发起命令的客户端和事件循环。
    snap_remover->parent = this;
    // 读取删除区间的祖先端名称。
    snap_remover->from_name = cfg["from"].string_value();
    // 读取后代端名称，空值由首次推进补成起层名。
    snap_remover->to_name = cfg["to"].string_value();
    // 读取传给合并任务的同步操作间隔。
    snap_remover->fsync_interval = cfg["fsync_interval"].uint64_value();
    // 读取是否允许离线节点留有未确认清除的数据。
    snap_remover->down_ok = cfg["down_ok"].bool_value();
    // 未提供间隔或指定为零时使用默认值。
    if (!snap_remover->fsync_interval)
        // 默认间隔为 128 次操作。
        snap_remover->fsync_interval = 128;
    // 未指定 CAS 时保留结构体内的默认值一。
    if (!cfg["cas"].is_null())
        // 显式非零值映射为强制启用，零映射为禁用。
        snap_remover->use_cas = cfg["cas"].uint64_value() ? 2 : 0;
    // 这里检查参数是否非空，即使显式传入布尔假也会进入。
    if (!cfg["writers_stopped"].is_null())
        // 允许把可写子层列入反向合并候选。
        snap_remover->writers_stopped = true;
    // 闭包持有删除任务指针，完成后由本闭包释放。
    return [snap_remover](cli_result_t & result)
    {
        // 从上次停下的阶段推进一次删除流程。
        snap_remover->loop();
        // 只有进入终态后才向调用者移交结果。
        if (snap_remover->is_done())
        {
            // 先复制结果，确保释放任务后仍能读取错误和累计数据。
            result = snap_remover->result;
            // 回收这一段删除的全部状态，调用者不可再次轮询。
            delete snap_remover;
            // 通知上层本次任务已结束，成败由结果错误码区分。
            return true;
        }
        // 仍有异步工作时保留任务，等待下轮事件驱动。
        return false;
    };
}
