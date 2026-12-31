// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include <fcntl.h>
#include <algorithm>
#include "cli.h"
#include "cluster_client.h"
#include "str_util.h"

// 把一个待删层的身份和规划时的配置版本绑定在一起。
struct inode_rev_t
{
    // 保存含池号的完整 inode 编号，避免只按名称复核。
    inode_t inode_num;
    // 记录规划时的配置修改修订号，供发起删除前比较。
    uint64_t meta_rev;
};

// Remove multiple images in correct order
// 管理一批名称匹配结果的分链、排序、串行删除和结果汇总。
struct wildcard_remover_t
{
    // 借用命令上下文读取配置，并创建单段删除任务。
    cli_tool_t *parent;

    // 保留原始请求，给每条子链继承相同的删除选项。
    json11::Json cfg;
    // 保存精确名称或通配模式，任意一项命中即可选中镜像。
    std::vector<std::string> globs;
    // 为真时按完整名称相等判断，否则使用通配匹配。
    bool exact = false;

    // 累计各段返回的删除编号、删除名称及改挂名称，重新规划时保留。
    json11::Json::array deleted_ids, deleted_images, rebased_images;
    // 以每段的后代端编号为键、祖先端编号为值，初始两端相同。
    std::map<inode_t, inode_t> chains; // child => parent pairs
    // 保存按执行顺序排列的链，每条链从后代到祖先逐层记录版本。
    std::vector<std::vector<inode_rev_t>> versioned_chains;
    // 为当前单段删除构造去掉批量匹配字段的独立参数。
    json11::Json::object sub_cfg;
    // 当前待执行链的下标，跨异步等待保持不变。
    size_t i = 0;
    // 零表示重新选链，一表示子任务运行中，100 表示整批结束。
    int state = 0;
    // 持有当前单段删除的轮询入口，同一时刻只推进一段。
    std::function<bool(cli_result_t &)> sub_cb;

    // 先承接单段结果，最后保留错误并换成整批累计数据。
    cli_result_t result;

    // 判断批量调用方是否可以接收最终结果。
    bool is_done()
    {
        // 全部处理完或遇到子任务错误都会进入同一终态。
        return state == 100;
    }

    // 把相邻命中层拼成连续区间，记录修订号并安排后代优先的顺序。
    void join_chains()
    {
        // 先执行一轮相邻区间查找。
        bool changed = true;
        // 上一轮只要合并过区间，就继续查找新露出的相邻端点。
        while (changed)
        {
            // 本轮没有发生合并时结束外层遍历。
            changed = false;
            // 每轮从当前剩余区间的最小后代编号开始。
            auto ino_it = chains.begin();
            // 逐段检查祖先端能否继续向上连接。
            while (ino_it != chains.end())
            {
                // 保留当前段的后代端，合并后仍用它定位下一项。
                auto child_id = ino_it->first;
                // 取得当前段已经覆盖到的最上层编号。
                auto parent_id = ino_it->second;
                // 读取祖先端配置，沿真实父指针寻找相邻区间。
                auto & parent_cfg = parent->cli->st_cli->inode_config.at(parent_id);
                // 祖先端已到根时没有更上层可以连接。
                if (parent_cfg.parent_id)
                {
                    // 查找以该直接父层为后代端的另一条已选区间。
                    auto chain_it = chains.find(parent_cfg.parent_id);
                    // 只有直接相邻的父层也被选中，才可以跨两段一起删除。
                    if (chain_it != chains.end())
                    {
                        // 本轮改变了区间边界，需要再检查一次连接关系。
                        changed = true;
                        // 保留下段的后代端，把祖先端扩展到上段的最高层。
                        ino_it->second = chain_it->second;
                        // 上段已经并入当前段，移除它以免重复发起删除。
                        chains.erase(chain_it);
                    }
                }
                // 按原后代编号找下一项，适应遍历过程中发生的映射删除。
                ino_it = chains.upper_bound(child_id);
            }
        }
        // Remember metadata modification revisions to check for parallel changes
        // 重新规划时丢弃旧链的版本快照，累计结果另行保存。
        versioned_chains.clear();
        // 为每个合并后的区间重新展开完整父链。
        for (auto cp: chains)
        {
            // 从该段后代端开始记录各层版本。
            auto child_id = cp.first;
            // 祖先端也属于本段，需要在记录后才停止。
            auto parent_id = cp.second;
            // 单独保存这一段的编号和修订号序列。
            std::vector<inode_rev_t> ver_chain;
            // 即便只有一层，也至少记录一次配置版本。
            do
            {
                // 按当前编号读取父指针及配置修改修订号。
                auto & inode_cfg = parent->cli->st_cli->inode_config.at(child_id);
                // 将编号和规划时的修订号同时保存，供执行前逐层核对。
                ver_chain.push_back((inode_rev_t){ .inode_num = child_id, .meta_rev = inode_cfg.mod_revision });
                // 抵达祖先端时区间已完整，不再纳入其上方未选中的层。
                if (child_id == parent_id)
                    break;
                else
                    // 尚未抵达祖先端时沿父编号继续上移。
                    child_id = inode_cfg.parent_id;
            // 遇到零父编号时结束向上追溯。
            } while (child_id);
            // 将完整版本序列移入待执行链列表。
            versioned_chains.push_back(std::move(ver_chain));
        }
        // Sort chains based on parent inode rank to first delete child-most layers
        // 按每段祖先端编号缓存其到根的层数。
        std::map<inode_t, uint64_t> ranks;
        // 逐段计算深度，供后续决定删除先后。
        for (auto cp: chains)
        {
            // 从该段最靠近根的端点开始向上计数。
            auto parent_id = cp.second, cur_id = parent_id;
            // 每个祖先端独立累计深度。
            uint64_t rank = 0;
            // 把祖先端自身也计入深度，所以根层深度为一。
            do
            {
                // 每访问一层就把该段的深度增加一。
                rank++;
                // 沿配置中的父编号继续向根移动。
                cur_id = parent->cli->st_cli->inode_config.at(cur_id).parent_id;
            // 到达根上方或回到起始编号时停止计数。
            } while (cur_id && cur_id != parent_id);
            // 按祖先端编号保存排序所需的深度。
            ranks[parent_id] = rank;
        }
        // 按各段祖先端的深度降序排列，先处理更靠近后代的区间。
        std::sort(versioned_chains.begin(), versioned_chains.end(), [&](const std::vector<inode_rev_t> & a, const std::vector<inode_rev_t> & b)
        {
            // 版本序列末项是祖先端，深度相等时这里不另定先后。
            return ranks[a.back().inode_num] > ranks[b.back().inode_num];
        });
    }

    // 从匹配规划或已启动的单段任务恢复，串行推进整批删除。
    void loop()
    {
        // 首次进入或需要重选时从当前配置重新匹配。
        if (state == 0)
            goto resume_0;
        // 子任务仍在执行时直接恢复轮询，避免重复启动同一段。
        if (state == 1)
            goto resume_1;
        // 批量结果已确定时不再重扫配置。
        else if (state == 100)
            goto resume_100;
    resume_0:
        // 重选时回到规划阶段，已完成子任务的累计结果不清空。
        state = 0;
        // 丢弃旧区间端点，避免把已经删除的编号带入新方案。
        chains.clear();
        // Select images to delete
        // 扫描当前缓存中的所有镜像，只按本轮名称匹配决定是否入选。
        for (auto & ic: parent->cli->st_cli->inode_config)
        {
            // 逐个尝试用户提供的名称或通配模式。
            for (auto & glob: globs)
            {
                // 精确模式要求名称完全相同，否则交给通配匹配函数。
                if (exact ? (ic.second.name == glob) : stupid_glob(ic.second.name, glob))
                {
                    // 先将命中镜像登记成首尾相同的单层区间。
                    chains[ic.first] = ic.first;
                    // 一个模式命中即可停止检查该镜像，避免重复登记。
                    break;
                }
            }
        }
        // Arrange them into chains
        // 合并相邻区间、记录各层修订号并按深度安排顺序。
        join_chains();
        // Delete each chain
        // 无论初次规划还是重选，都从新列表第一段开始。
        i = 0;
        // 逐段执行，空匹配会直接进入整批收尾。
        while (i < versioned_chains.size())
        {
            // Check for parallel changes
            // 发起每段删除前复核其所有层，覆盖等待前一段期间的变化。
            for (auto & irev: versioned_chains[i])
            {
                // 按原编号在最新配置中查找，避免把同名新镜像当作旧层。
                auto inode_it = parent->cli->st_cli->inode_config.find(irev.inode_num);
                // 层已消失或当前修订号比规划时更新，就放弃剩余旧方案。
                if (inode_it == parent->cli->st_cli->inode_config.end() ||
                    inode_it->second.mod_revision > irev.meta_rev)
                {
                    if (inode_it != parent->cli->st_cli->inode_config.end())
                        fprintf(stderr, "Warning: image %s modified by someone else during deletion, restarting wildcard deletion\n", inode_it->second.name.c_str());
                    else
                        fprintf(stderr, "Warning: inode %jx modified by someone else during deletion, retrying wildcard deletion\n", irev.inode_num);
                    // 重新匹配全部名称并分链，已经累计的删除结果继续保留。
                    goto resume_0;
                }
            }
            // Delete
            {
                // 取版本序列末尾的祖先端作为单段删除的起层。
                auto from_cfg = parent->cli->st_cli->inode_config.at(versioned_chains[i].back().inode_num);
                // 取序列首项的后代端作为单段删除的末层。
                auto to_cfg = parent->cli->st_cli->inode_config.at(versioned_chains[i].front().inode_num);
                // 从原请求复制同步、停写和离线容忍等选项。
                sub_cfg = cfg.object_items();
                // 移除已经展开成具体端点的匹配列表。
                sub_cfg.erase("globs");
                // 单段删除不再需要精确匹配开关。
                sub_cfg.erase("exact");
                // 去掉批量模式标志，让子任务只处理指定区间。
                sub_cfg.erase("matching");
                // 以祖先端的当前名称指定删除起点。
                sub_cfg["from"] = from_cfg.name;
                // 以后代端的当前名称指定包含在内的删除终点。
                sub_cfg["to"] = to_cfg.name;
                // 创建单段删除状态机，由它负责合并、改挂和对象清理。
                sub_cb = parent->start_rm(sub_cfg);
            }
resume_1:
            // 轮询当前段，返回假时保留同一个回调供下一轮恢复。
            while (!sub_cb(result))
            {
                // 记录正在等待子任务，下次跳过匹配及版本快照重建。
                state = 1;
                // 将控制权交还事件循环，等待单段任务继续推进。
                return;
            }
            // 子任务完成时已经释放内部状态，清除不可复用的回调。
            sub_cb = NULL;
            // 本段已有结果，将游标移向下一段。
            i++;
            // 先合并当前段返回的信息，错误结果也可能带有部分进度。
            merge_result();
            // 单段任务报错时停止整批，不走规划前版本变化的自动重选路径。
            if (result.err)
            {
                // 保留本段错误并跳到统一汇总，不再启动剩余区间。
                break;
            }
        }
        // 所有区间已处理或遇到首个子任务错误，进入批量终态。
        state = 100;
        // 只替换数据部分，保留最后一次子任务的错误码和文本。
        result.data = json11::Json::object{
            // 返回各段累计登记的完整删除编号。
            { "deleted_ids", deleted_ids },
            // 返回已按换名信息修正的镜像名称。
            { "deleted_images", deleted_images },
            // 返回各段普通改挂流程收集的子层名称。
            { "rebased_images", rebased_images },
        };
resume_100:
        // Done
        return;
    }

    // 将单段结果追加到批量数组，并按反向换名信息修正删除名称。
    void merge_result()
    {
        // 依次取出本段返回的每个删除编号。
        for (auto & item: result.data["deleted_ids"].array_items())
            // 保持子任务给出的编号和顺序，不按名称反查替换。
            deleted_ids.push_back(item);
        // 逐项处理本段删除名称，考虑反向合并引起的换名。
        for (auto & item: result.data["deleted_images"].array_items())
            // 遇到换名后的保留名称时改记它原先对应的源层名称。
            deleted_images.push_back(item == result.data["renamed_to"] ? result.data["renamed_from"] : item);
        // 遍历该段登记的普通改挂镜像。
        for (auto & item: result.data["rebased_images"].array_items())
            // 直接追加改挂名称，不套用删除名称的换名规则。
            rebased_images.push_back(item);
    }
};

// 把精确名称或通配模式请求包装为批量删除轮询任务。
std::function<bool(cli_result_t &)> cli_tool_t::start_rm_wildcard(json11::Json cfg)
{
    // 为整批匹配、分链和累计结果分配独立状态。
    auto wildcard_remover = new wildcard_remover_t();
    // 关联提供集群配置及单段删除入口的命令上下文。
    wildcard_remover->parent = this;
    // 保存原始选项，重选和构造每段请求时都要复用。
    wildcard_remover->cfg = cfg;
    // 单个字符串也可作为只有一个元素的匹配列表。
    if (cfg["globs"].is_string())
        // 保留完整模式字符串，交给后续匹配阶段解释。
        wildcard_remover->globs.push_back(cfg["globs"].string_value());
    // 数组输入按用户给出的顺序收集各个匹配项。
    for (auto & glob: cfg["globs"].array_items())
        // 把每一项转成名称或模式字符串保存。
        wildcard_remover->globs.push_back(glob.string_value());
    // 读取是否精确匹配，未启用时按通配模式选择镜像。
    wildcard_remover->exact = cfg["exact"].bool_value();
    // 闭包跨事件循环持有整批任务，直到最后一次结果移交。
    return [wildcard_remover](cli_result_t & result)
    {
        // 推进匹配、重选或当前单段任务。
        wildcard_remover->loop();
        // 批量终态到达后才允许向外层交付结果。
        if (wildcard_remover->is_done())
        {
            // 先复制最终错误及累计数组，再释放任务。
            result = wildcard_remover->result;
            // 释放整批状态及其持有的配置和版本序列。
            delete wildcard_remover;
            // 通知调用者终止轮询，是否成功由结果错误码决定。
            return true;
        }
        // 仍在等待单段删除时保留状态，下一轮继续推进。
        return false;
    };
}
