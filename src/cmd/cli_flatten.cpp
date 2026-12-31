// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "cli.h"
#include "cluster_client.h"
#include <sys/stat.h>

// Flatten a layer: merge all parents into a layer and break the connection completely
// 扁平化先把祖先数据合入目标，再复核配置并提交解除父关系的事务。
struct snap_flattener_t
{
    // 借用命令对象查询 inode、创建合并动作并跟踪元数据事务。
    cli_tool_t *parent;

    // target to flatten
    // 用户指定的镜像名同时作为合并读取端和写入目标。
    std::string target_name;
    // writers are stopped, we can safely change writable layers
    // 当前扁平化流程没有读取这个标志，也未据此验证写入者已停止。
    bool writers_stopped = false;
    // use CAS writes (0 = never, 1 = auto, 2 = always)
    // 初值一会显式传给合并入口，后者把非零参数转换为模式二。
    int use_cas = 1;
    // interval between fsyncs
    // 按块数传给合并器，扁平化关闭删源，因而不触发该路径的周期同步。
    int fsync_interval = 128;

    // 沿父链找到的根层名称，用作合并范围的祖先端。
    std::string top_parent_name;
    // 保存操作开始时的目标 inode，提交脱链时按此编号定位配置键。
    inode_t target_id = 0;
    // 拷贝目标及其直接父层的原配置，跨异步合并保留修订号和旧父编号。
    inode_config_t old_cfg, old_parent_cfg;
    // 零表示尚未查链，一等待合并，二等待事务，三收尾，100 表示结果就绪。
    int state = 0;
    // 保存嵌套合并动作，返回 true 后其内部合并器已经释放。
    std::function<bool(cli_result_t &)> merger_cb;
    // 合并错误直接交付，合并成功后由修改父关系的结果覆盖。
    cli_result_t result;

    // 校验目标写权限，保存直接依赖的配置，并回溯到无父层的根。
    void get_merge_parents()
    {
        // Get all parents of target
        // 按镜像名从当前集群配置缓存定位目标。
        inode_config_t *target_cfg = parent->get_inode_cfg(target_name);
        // 找不到目标时返回 ENOENT，不能建立合并范围。
        if (!target_cfg)
        {
            result = (cli_result_t){ .err = ENOENT, .text = "Layer "+target_name+" not found" };
            // 标记终态，让外层跳过数据合并和元数据修改。
            state = 100;
            return;
        }
        // 扁平化会写回目标，按写权限检查，仅有读取权限不能通过。
        if (!parent->check_image_perm(*target_cfg, true))
        {
            // 权限不足在任何数据写入之前返回 EACCES。
            result = (cli_result_t){ .err = EACCES, .text = "Image permission denied" };
            state = 100;
            return;
        }
        // 配置缓存可能在合并期间更新，先复制目标的旧修订号和父指针。
        old_cfg = *target_cfg;
        // 另存目标编号，后续提交事务时不依赖原配置指针的寿命。
        target_id = target_cfg->num;
        // 临时记录沿途 inode，当前遍历没有用这个列表做通用判环。
        std::vector<inode_t> chain_list;
        // 从目标自身开始，第一次向上移动时可取得直接父层。
        inode_config_t *cur = target_cfg;
        // 将目标作为回溯路径的首个节点。
        chain_list.push_back(cur->num);
        // 父编号为零表示到根，回指目标则停下并交给后面的环路检查。
        while (cur->parent_id != 0 && cur->parent_id != target_cfg->num)
        {
            // 按当前层的父 inode 编号查找下一层配置。
            auto it = parent->cli->st_cli->inode_config.find(cur->parent_id);
            // 中间父层缺失时无法确认完整继承关系，禁止继续扁平化。
            if (it == parent->cli->st_cli->inode_config.end())
            {
                // 返回 ENOENT，并附上断链处的子层名称、编号和缺失的父编号。
                result = (cli_result_t){
                    .err = ENOENT,
                    .text = "Parent inode of layer "+cur->name+" (id "+std::to_string(cur->parent_id)+") does not exist",
                    .data = json11::Json::object {
                        { "error", "parent-not-found" },
                        { "inode_id", cur->num },
                        { "inode_name", cur->name },
                        { "parent_id", cur->parent_id },
                    },
                };
                // 断链结果已确定，不再尝试把当前层当作根。
                state = 100;
                return;
            }
            // 仅从目标迈出的第一跳需要保存直接父配置。
            if (cur->num == target_cfg->num)
            {
                // 合并完成后用这份副本检查直接父层是否被并发修改。
                old_parent_cfg = it->second;
            }
            // 上移到刚找到的父层，下一轮检查它是否还有父层。
            cur = &it->second;
            // 依次记录已成功解析的祖先编号。
            chain_list.push_back(cur->num);
        }
        // 循环因非零父编号退出时，该指针指回目标，按 EBADF 报环。
        if (cur->parent_id != 0)
        {
            result = (cli_result_t){ .err = EBADF, .text = "Layer "+target_name+" has a loop in parents" };
            state = 100;
            return;
        }
        // 以根名作为合并起点，目标本就无父层时两端相同，合并器会拒绝。
        top_parent_name = cur->name;
    }

    // 查询最终结果能否交付，错误退出也属于已完成。
    bool is_done()
    {
        return state == 100;
    }

    // 依次驱动数据合并和父关系变更，任一阶段失败都保留对应结果。
    void loop()
    {
        // 已经创建合并动作时继续轮询原闭包，避免重复启动合并。
        if (state == 1)
            goto resume_1;
        // 父关系变更已经发起，恢复时只检查事务是否返回。
        else if (state == 2)
            goto resume_2;
        // 收尾阶段不再读取配置或提交请求。
        else if (state == 3)
            goto resume_3;
        // 缺少目标名时直接返回 EINVAL，避免按空名查询配置。
        if (target_name == "")
        {
            result = (cli_result_t){ .err = EINVAL, .text = "Layer to flatten not specified" };
            state = 100;
            return;
        }
        // Get parent layers
        // 找出要合入的祖先范围，并保留脱链前需要复核的配置。
        get_merge_parents();
        // 查链或权限校验失败时不创建合并器。
        if (state == 100)
            return;
        // Start merger
        // 复用数据合并动作，先把继承得到的可见内容写入目标层。
        merger_cb = parent->start_merge(json11::Json::object {
            // 从根开始覆盖完整祖先链，避免脱链后仍依赖更早的层。
            { "from", top_parent_name },
            // 读取端和写入端均为目标，让目标已有数据优先于父层内容。
            { "to", target_name },
            { "target", target_name },
            // 只解除目标的继承关系，保留祖先对象供其他镜像使用。
            { "delete_source", false },
            // 显式传入数值，合并入口会把包括默认值一在内的非零值转成二。
            { "cas", use_cas },
            // 沿用按目标块数表示的同步阈值，当前请求未开启删源。
            { "fsync_interval", fsync_interval },
        });
        // Wait for it
resume_1:
        // 返回 false 表示合并仍在进行，只有返回 true 后才能检查最终错误码。
        while (!merger_cb(result))
        {
            // 记住嵌套动作的等待点，让出事件循环接收集群回调。
            state = 1;
            return;
        }
        // 合并闭包已经交付结果并释放内部对象，清空它以免再次调用。
        merger_cb = NULL;
        // 合并失败时保留旧父关系，已经成功写入目标的区间不回滚。
        if (result.err)
        {
            state = 100;
            return;
        }
        // Change parent
        {
            // 异步合并可能持续多轮，重新按名称取得当前目标配置。
            inode_config_t *target_cfg = parent->get_inode_cfg(target_name);
            // 目标消失或修订号变化时返回 EAGAIN，不能按旧配置解除父关系。
            if (!target_cfg || target_cfg->mod_revision != old_cfg.mod_revision)
            {
                result = (cli_result_t){ .err = EAGAIN, .text = "Layer "+target_name+" modified during deletion" };
                state = 100;
                return;
            }
            // 用复核后的目标父编号查找当前直接父层。
            auto parent_cfg_it = parent->cli->st_cli->inode_config.find(target_cfg->parent_id);
            // 父层缺失或修订号变化也要求调用者重试，此处不会自动重做合并。
            if (parent_cfg_it == parent->cli->st_cli->inode_config.end() ||
                parent_cfg_it->second.mod_revision != old_parent_cfg.mod_revision)
            {
                result = (cli_result_t){ .err = EAGAIN, .text = "Layer "+old_parent_cfg.name+" modified during deletion" };
                state = 100;
                return;
            }
        }
        // 以旧父编号参与事务比较，把目标的新父编号设为零，结果写回当前对象。
        parent->change_parent(target_id, old_cfg.parent_id, 0, &result);
        // Wait for it to complete
        // 标记变更已经发起，后续轮询不会重复提交脱链事务。
        state = 2;
resume_2:
        // 事务回调先写入结果再扣减等待数，仍有请求时必须保留结果对象。
        if (parent->waiting > 0)
            return;
        // 等待数已归零，保留 change_parent 给出的成功或失败结果。
        state = 3;
resume_3:
        // Done
        // 通知动作闭包可以交付结果，无需再等待配置监听刷新。
        state = 100;
    }
};

// 把扁平化参数封装成由命令事件循环反复调用的动作。
std::function<bool(cli_result_t &)> cli_tool_t::start_flatten(json11::Json cfg)
{
    // 状态对象跨越合并和脱链两个异步阶段，终态时统一释放。
    auto flattener = new snap_flattener_t();
    // 复用当前命令对象的配置缓存、集群连接和等待计数。
    flattener->parent = this;
    // 命令分派器已把位置参数中的目标层名放入 image。
    flattener->target_name = cfg["image"].string_value();
    // 读取转交给合并器的块数阈值。
    flattener->fsync_interval = cfg["fsync_interval"].uint64_value();
    // 未指定或取零时恢复为默认的 128 块。
    if (!flattener->fsync_interval)
        flattener->fsync_interval = 128;
    // 缺省时保留初值一，显式配置则按非零和零分别选择二或零。
    if (!cfg["cas"].is_null())
        flattener->use_cas = cfg["cas"].uint64_value() ? 2 : 0;
    // 闭包保存跨轮询的状态指针，返回完成后调用者不得再次执行它。
    return [flattener](cli_result_t & result)
    {
        // 进入首次校验或从合并、事务等待点恢复。
        flattener->loop();
        // 只有终态才把结果交给外层，动作结束并不意味着错误码为零。
        if (flattener->is_done())
        {
            // 先复制最终结果，再释放保存配置副本和嵌套动作的对象。
            result = flattener->result;
            delete flattener;
            return true;
        }
        // 异步工作尚未结束，保留状态等待下一次事件循环。
        return false;
    };
}
