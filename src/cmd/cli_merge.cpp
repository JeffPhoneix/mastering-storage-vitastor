// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "cli.h"
#include "cluster_client.h"
#include "cpp-btree/safe_btree_set.h"

// 一个目标块从读取可见数据到各段写回完成，共用这份上下文。
struct snap_rw_op_t
{
    // 保存目标块的起始字节偏移，版本冲突后仍从这里重读。
    uint64_t offset = 0;
    // 整块读缓冲由各段写请求借用，等这些请求结束后释放。
    void *buf = NULL;
    // 内嵌读请求保留返回的位图和版本，供后续分段写使用。
    cluster_op_t op;
    // 统计本块尚未回调的读写请求，归零后才允许回收缓冲。
    int todo = 0;
    // 以位图位为单位记录连续有效区间 [start,end)，跨写回调继续扫描。
    uint32_t start = 0, end = 0;
    // 非零错误会阻止继续派发本块的新写段。
    int error_code = 0;
    // 记录失败请求的绝对字节偏移，子写失败可定位到块内具体区间。
    uint64_t error_offset = 0;
    // 区分读取可见数据失败和写回目标失败。
    bool error_read = false;
};

// Layer merge is the base for multiple operations:
// 1) Delete snapshot "up" = merge child layer into the parent layer, remove the child
//    and rename the parent to the child
// 2) Delete snapshot "down" = merge parent layer into the child layer and remove the parent
// 3) Flatten image = merge parent layers into the child layer and break the connection
// 合并器把指定链段的可见数据写进目标层，父关系由上层命令另行修改。
struct snap_merger_t
{
    // 借用命令对象访问配置缓存、集群客户端和事件循环。
    cli_tool_t *parent;

    // -- CONFIGURATION --
    // merge from..to into target (target may be one of from..to)
    // from 指定祖先端，to 指定读取视图，target 指定接收数据的层。
    std::string from_name, to_name, target_name;
    // inode=>rank (bigger rank means child layers)
    // 按 inode 查链中次序，校验结束后移除目标，只留下待列举的源层。
    std::map<inode_t,int> sources;
    // delete merged source inode data during merge
    // 开启后额外保存各源层对象列表，并在块完成时检查同步阈值。
    bool delete_source = false;
    // use CAS writes (0 = never, 1 = auto, 2 = always)
    // 取零时允许并发写段，取一时按链关系决定，取二时保留串行写策略。
    int use_cas = 1;
    // don't necessarily delete source data, but perform checks as if we were to do it
    // 为真时连目标祖先的链外子层也要检查，以免删除源数据影响旁支。
    bool check_delete_source = false;
    // interval between fsyncs
    // 删除模式按成功结束的目标块数触发同步，默认阈值为 128 块。
    int fsync_interval = 128;

    // -- STATE --
    // target 是写入 inode，to_num 是读取可见数据的 inode，两者可以不同。
    inode_t target, to_num;
    // 目标在链中的次序将源层分成祖先和后代两组。
    int target_rank;
    // 外层正在推进时，内联完成的回调不能递归进入同一状态机。
    bool inside_continue = false;
    // 零表示尚未校验，1 至 5 记录恢复位置，100 表示结果已就绪。
    int state = 0;
    // 按层统计尚未收到最后一次 PG 回调的列举任务。
    int lists_todo = 0;
    // 目标池一条完整数据条带的字节数，也是每次读取的长度。
    uint64_t target_block_size = 0;
    // 目标位图的一位覆盖多少字节，用于换算分段写的边界。
    uint32_t target_bitmap_granularity = 0;
    // 按目标块起始字节偏移排序去重，先过滤祖先候选，再补入后代候选。
    btree::safe_btree_set<uint64_t> merge_offsets;
    // 保存当前阶段下一块的位置，达到并发上限后从这里续发。
    btree::safe_btree_set<uint64_t>::iterator oit;
    // 删除模式按源 inode 保存原始对象偏移，不能用对齐后的目标偏移代替。
    std::map<inode_t, std::vector<uint64_t>> layer_lists;
    // 按源 inode 留下 PG 列举错误，等本批层都结束后统一判定。
    std::map<inode_t, int> list_errcode;
    // 每个 inode 按所属池独立计算条带字节数，供偏移展开和删除边界检查使用。
    std::map<inode_t, uint64_t> layer_block_size;
    // 键为源 inode，值为下一个待删对象的下标，当前实现未填入初始条目。
    std::map<inode_t, uint64_t> layer_list_pos;
    // 回调向第一队列追加待续块，主循环交换到第二队列后逐个推进。
    std::vector<snap_rw_op_t*> continue_rwo, continue_rwo2;
    // 位图请求、整块读写上下文、同步和删除各占一个在途名额。
    int in_flight = 0;
    // 预留的同步偏移在当前流程中没有更新，也未参与删除判断。
    uint64_t last_fsync_offset = 0;
    // 保存成功结束块的最大末端字节偏移，乱序完成时此前仍可能有未完成块。
    uint64_t last_written_offset = 0;
    // 删除模式累计成功结束的块数，当前同步提交后没有清零。
    int deleted_unsynced = 0;
    // 分别记录本阶段已派发的块数和阶段开始时的候选总数。
    uint64_t processed = 0, to_process = 0;
    // 块回收时汇入失败详情，主循环据此停止发新读并等待在途请求结束。
    std::string rwo_error;

    // 终态由动作闭包把这份结果复制给命令或嵌套调用者。
    cli_result_t result;

    // 查清链段、目标及依赖旁支，校验通过后才允许列举对象。
    void start_merge()
    {
        // 两个端点必须同时给出，缺任一个都无法界定合并范围。
        if (from_name == "" || to_name == "")
        {
            // 参数错误直接进入终态，不提交任何集群请求。
            result = (cli_result_t){ .err = EINVAL, .text = "Beginning or end of the merge sequence is missing" };
            state = 100;
            return;
        }
        // 实际要求删源时必须启用更严格的祖先旁支检查。
        check_delete_source = delete_source || check_delete_source;
        // 从当前 inode 配置缓存解析祖先端，后续按编号核对父关系。
        inode_config_t *from_cfg = parent->get_inode_cfg(from_name);
        // 起始层不存在时返回 ENOENT，不能用链根替代指定起点。
        if (!from_cfg)
        {
            result = (cli_result_t){ .err = ENOENT, .text = "Layer "+from_name+" not found" };
            state = 100;
            return;
        }
        // 单独解析读取端，合并时从它取得覆盖父层后的数据。
        inode_config_t *to_cfg = parent->get_inode_cfg(to_name);
        // 读取端缺失时无法构造待写回的视图。
        if (!to_cfg)
        {
            result = (cli_result_t){ .err = ENOENT, .text = "Layer "+to_name+" not found" };
            state = 100;
            return;
        }
        // 未指定目标时直接使用起始层配置，保留原始目标名参数。
        inode_config_t *target_cfg = target_name == "" ? from_cfg : parent->get_inode_cfg(target_name);
        // 显式指定的目标必须已经存在，合并不会创建新层。
        if (!target_cfg)
        {
            result = (cli_result_t){ .err = ENOENT, .text = "Layer "+target_name+" not found" };
            state = 100;
            return;
        }
        // 两端解析到同一 inode 时没有可合并的第二层，返回 EINVAL。
        if (to_cfg->num == from_cfg->num)
        {
            result = (cli_result_t){ .err = EINVAL, .text = "Only one layer specified, nothing to merge" };
            state = 100;
            return;
        }
        // 固定读取端编号，后续即使从源表移除目标也能按它发读。
        to_num = to_cfg->num;
        // Check that to_cfg is actually a child of from_cfg and target_cfg is somewhere between them
        // 临时按后代到祖先的顺序收集链段，待长度确定后再赋次序。
        std::vector<inode_t> chain_list;
        // 从读取端沿父指针回溯，避免把其他分支上的层纳入合并。
        inode_config_t *cur = to_cfg;
        // 读取端本身也属于允许选择目标的闭区间。
        chain_list.push_back(cur->num);
        // 先记读取端的条带宽度，此处无需取回位图粒度。
        layer_block_size[cur->num] = get_block_size(cur->num, NULL);
        // 遇到起始层、回指读取端或到达无父层节点时停止向上查找。
        while (cur->parent_id != from_cfg->num &&
            cur->parent_id != to_cfg->num &&
            cur->parent_id != 0)
        {
            // 通过当前层记录的父 inode 编号定位下一层配置。
            auto it = parent->cli->st_cli->inode_config.find(cur->parent_id);
            // 父指针悬空时不能跳过缺失层，否则可能遗漏它覆盖的数据。
            if (it == parent->cli->st_cli->inode_config.end())
            {
                // 同时返回断链处的子层身份和缺失的父编号，便于调用者定位。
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
                // 断链即结束校验，尚未开始读取或覆盖数据。
                state = 100;
                return;
            }
            // 将已找到的父层作为下一轮检查父指针的起点。
            cur = &it->second;
            // 保留中间层编号，后续要检查它是否还被旁支依赖。
            chain_list.push_back(cur->num);
            // 跨池链上各层条带宽度可能不同，逐层记录实际字节数。
            layer_block_size[cur->num] = get_block_size(cur->num, NULL);
        }
        // 只有下一跳确实是 from 才证明祖先关系，提前到根或回到 to 都失败。
        if (cur->parent_id != from_cfg->num)
        {
            result = (cli_result_t){ .err = EINVAL, .text = "Layer "+to_name+" is not a child of "+from_name };
            state = 100;
            return;
        }
        // 循环在进入起始层前停止，这里把起始层补入链段。
        chain_list.push_back(from_cfg->num);
        // 起始层也可能作为源层参与列举，需保存其对象宽度。
        layer_block_size[from_cfg->num] = get_block_size(from_cfg->num, NULL);
        // 将最大次序分给读取端，使祖先端最终获得零。
        int i = chain_list.size()-1;
        // 按刚才的回溯顺序建立 inode 到链中次序的索引。
        for (inode_t item: chain_list)
        {
            // 每向祖先移动一层就减一，后面可直接比较父层与目标的位置。
            sources[item] = i--;
        }
        // 目标必须位于两个端点之间或等于端点，拒绝写入链外 inode。
        if (sources.find(target_cfg->num) == sources.end())
        {
            result = (cli_result_t){ .err = EINVAL, .text = "Layer "+target_name+" is not between "+to_name+" and "+from_name };
            state = 100;
            return;
        }
        // 固定写入编号，后续位图查询和分段写都使用它。
        target = target_cfg->num;
        // 在移除目标之前保存分界次序，用于两轮源层列举。
        target_rank = sources.at(target);
        // 读取端的次序是检查受影响旁支时的排他上界。
        int to_rank = sources.at(to_cfg->num);
        // 先按读取端无子层处理，遍历全部 inode 后再决定自动 CAS 策略。
        bool to_has_children = false;
        // Check that there are no other inodes dependent on altered layers
        //
        // 1) everything between <target> and <to> except <to> is not allowed
        //    to have children other than <to> if <to> is a child of <target>:
        //
        //    <target> - <layer 3> - <to>
        //            \- <layer 4> <--------X--------- NOT ALLOWED
        //
        // 2) everything between <from> and <target>, except <target>, is not allowed
        //    to have children other than <target> if sources are to be deleted after merging:
        //
        //    <from> - <layer 1> - <target> - <to>
        //          \- <layer 2> <---------X-------- NOT ALLOWED
        // 链段本身看不到旁支，需遍历缓存中的所有 inode 查找额外依赖。
        for (auto & ic: parent->cli->st_cli->inode_config)
        {
            // 先判断当前 inode 是否已经属于这条合并链。
            auto it = sources.find(ic.second.num);
            // 只有带父指针的链外 inode 才可能构成额外子层。
            if (it == sources.end() && ic.second.parent_id != 0)
            {
                // 用旁支的父编号反查它挂在合并链的哪个位置。
                it = sources.find(ic.second.parent_id);
                // 父层也在链外时，本次合并不直接改变它的这条依赖。
                if (it != sources.end())
                {
                    // 判断受影响范围要看被依赖的父层次序。
                    int parent_rank = it->second;
                    // 通常禁止 [target,to) 上的旁支，检查删源时扩大到 [from,to)。
                    if (parent_rank < to_rank && (parent_rank >= target_rank || check_delete_source))
                    {
                        // 返回阻止合并的子层及其父层，避免覆盖旁支仍需继承的数据。
                        result = (cli_result_t){
                            .err = EINVAL,
                            .text = "Layers at or above "+(check_delete_source ? from_name : target_name)+
                                ", but below "+to_name+" are not allowed to have other children, but "+
                                ic.second.name+" is a child of "+
                                parent->cli->st_cli->inode_config.at(ic.second.parent_id).name,
                        };
                        state = 100;
                        return;
                    }
                    // 挂在读取端自身的子层不触发上述拒绝，但会改变自动 CAS 的选择。
                    if (parent_rank >= to_rank)
                    {
                        // 记住读取端仍有后代，完成全表检查后统一决策。
                        to_has_children = true;
                    }
                }
            }
        }
        // 仅自动模式在目标早于读取端或读取端仍有子层时关闭 CAS。
        if ((target_rank < to_rank || to_has_children) && use_cas == 1)
        {
            // <to> has children itself, no need for CAS
            // 后续允许同一块的多个有效区间并发写入。
            use_cas = 0;
        }
        // 目标已有的数据通过位图检查和链读取得，无需把目标当源层列举。
        sources.erase(target);
        if (parent->progress)
        {
            printf(
                "Merging %zd layer(s) into target %s%s (inode %ju in pool %u)\n",
                sources.size(), target_cfg->name.c_str(),
                use_cas ? " online (with CAS)" : "", INODE_NO_POOL(target), INODE_POOL(target)
            );
        }
        // 同时取得目标条带宽度和每个位图位覆盖的字节数。
        target_block_size = get_block_size(target, &target_bitmap_granularity);
    }

    // 按 inode 所属池计算整条带的数据字节数，可选返回位图粒度。
    uint64_t get_block_size(inode_t inode, uint32_t *bitmap_granularity)
    {
        // 从 inode 高位取得池号，要求该池配置已在缓存中。
        auto & pool_cfg = parent->cli->st_cli->pool_config.at(INODE_POOL(inode));
        // 副本只计一份逻辑数据，纠删码条带扣除校验分片。
        uint64_t pg_data_size = (pool_cfg.scheme == POOL_SCHEME_REPLICATED ? 1 : pool_cfg.pg_size-pool_cfg.parity_chunks);
        // 只有调用者提供输出地址时才回填每位对应的字节数。
        if (bitmap_granularity)
            *bitmap_granularity = pool_cfg.bitmap_granularity;
        // 每个数据分片的块长乘数据分片数得到逻辑条带宽度。
        return pool_cfg.data_block_size * pg_data_size;
    }

    // 让命令轮询和异步回调共用入口，避免内联回调递归推进。
    void continue_merge_reent()
    {
        // 已在推进时保留回调更新的计数，由外层继续检查。
        if (!inside_continue)
        {
            // 发出任何可能立即完成的请求前先标记当前调用栈。
            inside_continue = true;
            // 从上次等待的位置继续，直到需要更多回调或已有最终结果。
            continue_merge();
            // 退出本轮后允许后续事件再次驱动合并。
            inside_continue = false;
        }
    }

    // 只报告结果是否就绪，成功与失败由调用者检查 result.err。
    bool is_done()
    {
        return state == 100;
    }

    // 依次列举祖先、过滤满块、补入后代覆盖范围，再派发整块读写。
    void continue_merge()
    {
        // 第一轮列举已发出，恢复时只等各祖先层收齐结果。
        if (state == 1)
            goto resume_1;
        // 位图过滤中途恢复时保留迭代位置和已有在途请求。
        else if (state == 2)
            goto resume_2;
        // 祖先候选过滤结束后进入后代列举阶段。
        else if (state == 3)
            goto resume_3;
        // 后代列举已经提交，避免重复发起相同的 PG 查询。
        else if (state == 4)
            goto resume_4;
        // 读写阶段先消费回调留下的块，再按并发余量发新读。
        else if (state == 5)
            goto resume_5;
        // 回调已把合并推进到终态时，轮询只需取走结果。
        else if (state == 100)
            goto resume_100;
        // Get parents and so on
        // 首次进入时解析层次关系、检查旁支并确定条带宽度。
        start_merge();
        // 校验失败已填好错误结果，无需再访问对象列表。
        if (state == 100)
            return;
        // First list lower layers
        // 第一批错误只统计目标祖先的 PG 列举结果。
        list_errcode.clear();
        // 先取得可能被目标自身数据完全遮住的祖先对象。
        list_layers(true);
        // 保存列举等待点，回调恢复时不会重新执行链校验。
        state = 1;
    resume_1:
        // 任一祖先层还未收到最后一个 PG 的结果就让出事件循环。
        while (lists_todo > 0)
        {
            // Wait for lists
            return;
        }
        // 任一 PG 列举失败都会使候选集不完整，整批按 EIO 结束。
        if (list_errcode.size())
        {
            result = (cli_result_t){
                .err = EIO,
                .text = "Failed to list lower layer(s) in some PGs, merging would be incorrect",
            };
            state = 100;
            return;
        }
        // 没有祖先候选时跳过位图查询，仍需列举后代。
        if (merge_offsets.size() > 0)
        {
            // 进入可分多轮完成的目标位图过滤阶段。
            state = 2;
            // 从最小目标块偏移开始检查，回调可移除已填满的块。
            oit = merge_offsets.begin();
            // 清空本阶段派发数，并在候选集缩小前保存原始总数。
            processed = 0;
            to_process = merge_offsets.size();
    resume_2:
            // Then remove blocks already filled in target by issuing zero-length reads and checking bitmaps
            // 在队列深度乘并行度的上限内，持续给未检查的候选发位图请求。
            while (in_flight < parent->iodepth*parent->parallel_osds && oit != merge_offsets.end())
            {
                // 先占用名额，保证请求立即回调时也能正确扣减。
                in_flight++;
                // 只检查目标层自身的覆盖情况，避免把祖先数据算成目标已有数据。
                check_if_full(*oit);
                // 派发后移向下一块，计数反映已提交量。
                oit++;
                processed++;
                if (parent->progress && !(processed % 128))
                {
                    fprintf(stderr, parent->color
                        ? "\rFiltering target blocks: %ju/%ju"
                        : "Filtering target blocks: %ju/%ju\n", processed, to_process);
                }
            }
            // 未发完或仍有回调可能删除候选时，暂不向集合添加后代偏移。
            if (in_flight > 0 || oit != merge_offsets.end())
            {
                // Wait until reads finish
                return;
            }
            if (parent->progress)
            {
                fprintf(stderr, parent->color
                    ? "\r%ju full blocks of target filtered out\n"
                    : "%ju full blocks of target filtered out\n", to_process-merge_offsets.size());
            }
        }
        // 祖先过滤已结束，此后新加入的后代覆盖不能再按目标满块剔除。
        state = 3;
    resume_3:
        // Then list upper layers
        // 第二轮单独记录目标后代的列举错误。
        list_errcode.clear();
        // 后代可能改写目标已经填满的块，因此在过滤完成后再并入。
        list_layers(false);
        // 保存第二轮等待位置，后续回调只检查本批是否收齐。
        state = 4;
    resume_4:
        // 等所有后代层的最后一次 PG 回调结束，才能固定读写集合。
        while (lists_todo > 0)
        {
            // Wait for lists
            return;
        }
        // 后代列表漏项会丢失较新的覆盖数据，出现错误时禁止开始写回。
        if (list_errcode.size() > 0)
        {
            result = (cli_result_t){
                .err = EIO,
                .text = "Failed to list upper layer(s) in some PGs, merging would be incorrect",
            };
            state = 100;
            return;
        }
        // 两批列表均完整，切换到按目标块读写的阶段。
        state = 5;
        // 按过滤并去重后的集合重新计算本轮待派发块数。
        processed = 0;
        to_process = merge_offsets.size();
        // 从最终集合首项开始，包含后代重新加入的偏移。
        oit = merge_offsets.begin();
    resume_5:
        // Now read, overwrite and optionally delete offsets one by one
        // 交换出本轮待续块，执行期间新到的回调仍可追加到原队列。
        continue_rwo2.swap(continue_rwo);
        // 逐项推进已收到读写回调的上下文，优先释放现有在途名额。
        for (auto rwo: continue_rwo2)
        {
            // 继续扫描有效区间，或在块内请求都完成后收尾。
            next_write(rwo);
        }
        // 清掉本轮已消费的指针，下一次交换只接收新回调。
        continue_rwo2.clear();
        // 有并发余量、有剩余偏移且尚未汇总读写错误时才派发新块。
        while (in_flight < parent->iodepth*parent->parallel_osds &&
            oit != merge_offsets.end() && !rwo_error.size())
        {
            // 整块从首次读取到全部子写结束共占一个名额。
            in_flight++;
            // 为当前目标偏移建立上下文，先读取 to 的可见内容。
            read_and_write(*oit);
            // 记录已发出的偏移，下一轮从尚未派发的块继续。
            oit++;
            processed++;
            if (parent->progress && !(processed % 128))
            {
                fprintf(stderr, parent->color
                    ? "\rOverwriting blocks: %ju/%ju"
                    : "Overwriting blocks: %ju/%ju\n", processed, to_process);
            }
        }
        // 有错误也要等在途请求归零，避免释放仍被回调引用的合并器。
        if (in_flight == 0 && rwo_error.size())
        {
            // 对外统一返回 EIO，保留具体失败位置，已完成的写入不会回滚。
            result = (cli_result_t){
                .err = EIO,
                .text = rwo_error,
            };
            state = 100;
            return;
        }
        // 仍有在途任务或未派发块时不能向上层报告完成。
        if (in_flight > 0 || oit != merge_offsets.end())
        {
            // Wait until overwrites finish
            return;
        }
        if (parent->progress)
        {
            fprintf(stderr, parent->color
                ? "\rOverwriting blocks: %ju/%ju\n"
                : "Overwriting blocks: %ju/%ju\n", to_process, to_process);
        }
        // Done
        // 返回调用者提供的三个层名，缺省目标时 target_name 仍为空串。
        result = (cli_result_t){ .text = "Done, layers from "+from_name+" to "+to_name+" merged into "+target_name, .data = json11::Json::object {
            { "from", from_name },
            { "to", to_name },
            { "target", target_name },
        }};
        // 数据合并结果已就绪，修改父关系或清理元数据由上层继续。
        state = 100;
    resume_100:
        return;
    }

    // lower 为真时列举目标祖先，为假时列举目标后代，按 PG 汇集对象。
    void list_layers(bool lower)
    {
        // 遍历已剔除目标的源层表，按链中次序选择本轮成员。
        for (auto & sp: sources)
        {
            // 保存源 inode 编号供异步回调按层归集结果。
            inode_t src = sp.first;
            // 小于目标次序的层可能被遮住，大于目标次序的层可能覆盖目标。
            if (lower ? (sp.second < target_rank) : (sp.second > target_rank))
            {
                // 每个源层只记一次等待，多个 PG 共用这个名额。
                lists_todo++;
                // 两个零偏移不限定列举区间，parallel_osds 限制本层并行查询的 PG 数。
                parent->cli->list_inode(src, 0, 0, parent->parallel_osds, [this, src](
                    int errcode, int pgs_left, pg_num_t pg_num, std::set<object_id>&& objects)
                {
                    // 任一 PG 失败都为该层留错，后续成功回调不会清除此记录。
                    if (errcode)
                    {
                        list_errcode[src] = errcode;
                    }
                    // 取源池的逻辑条带宽度，决定每个源对象需展开多少目标偏移。
                    uint64_t layer_block = layer_block_size.at(src);
                    // 逐个把本次 PG 返回的源对象映射到待处理目标块。
                    for (object_id obj: objects)
                    {
                        // 将 stripe 字节偏移向下对齐到目标块边界，重复偏移由集合合并。
                        merge_offsets.insert(obj.stripe - obj.stripe % target_block_size);
                        // 源条带更宽时，以目标块长为步长补入后续起点。
                        for (uint64_t i = target_block_size; i < layer_block; i += target_block_size)
                        {
                            merge_offsets.insert(obj.stripe - obj.stripe % target_block_size + i);
                        }
                    }
                    // 只有删源路径还需要保留未按目标块对齐的原始对象列表。
                    if (delete_source)
                    {
                        // Also store individual lists
                        // 将各 PG 的对象追加到同一源 inode 的列表。
                        auto & layer_list = layer_lists[src];
                        // 从旧列表末尾起为本批对象预留连续位置。
                        int pos = layer_list.size();
                        layer_list.resize(pos + objects.size());
                        // 逐项保存源对象自身的 stripe，删除时仍按源池寻址。
                        for (object_id obj: objects)
                        {
                            layer_list[pos++] = obj.stripe;
                        }
                    }
                    // pgs_left 为零才表示该层列举结束，包括最后一次回调报错的情况。
                    if (!pgs_left)
                    {
                        auto & name = parent->cli->st_cli->inode_config.at(src).name;
                        if (list_errcode.find(src) != list_errcode.end())
                        {
                            fprintf(stderr, "Failed to get listing of layer %s (inode %ju in pool %u): %s (code %d)\n",
                                name.c_str(), INODE_NO_POOL(src), INODE_POOL(src), strerror(-list_errcode[src]), list_errcode[src]);
                        }
                        else if (parent->progress)
                        {
                            fprintf(stderr, "Got listing of layer %s (inode %ju in pool %u)\n",
                                name.c_str(), INODE_NO_POOL(src), INODE_POOL(src));
                        }
                        // 收齐各 PG 后才可为这个源层建立全局偏移顺序。
                        if (delete_source)
                        {
                            // Sort the inode listing
                            // 按源对象起点递增排列，便于后续按同步边界向前扫描。
                            std::sort(layer_lists[src].begin(), layer_lists[src].end());
                        }
                        // 本层只在最终回调扣减一次，其他层可能仍在列举。
                        lists_todo--;
                        // 重新检查整批是否完成，最后一个结束的源层可以推进下一阶段。
                        continue_merge_reent();
                    }
                });
            }
        }
    }

    // Check if <offset> is fully written in <target> and remove it from merge_offsets if so
    // 查询目标自身的分配位图，仅在检查范围全部置位时剔除祖先候选。
    void check_if_full(uint64_t offset)
    {
        // 每个候选单独分配查询请求，由完成回调释放。
        cluster_op_t *op = new cluster_op_t;
        // 选用单层位图操作，避免沿父链补齐目标的空洞。
        op->opcode = OSD_OP_READ_BITMAP;
        // 查询写入目标，范围从候选字节偏移开始覆盖一个完整目标块。
        op->inode = target;
        op->offset = offset;
        op->len = target_block_size;
        // 收到位图后才能决定该祖先偏移是否还需要实际读取。
        op->callback = [this](cluster_op_t *op)
        {
            // 查询失败只放弃这次过滤，保留候选交给后续普通读写。
            if (op->retval < 0)
            {
                fprintf(stderr, "Warning: failed to read target bitmap at offset %jx: %s\n", op->offset, strerror(-op->retval));
            }
            else
            {
                // 先换算块内位数，再取其中完整的位图字节数。
                uint64_t bitmap_bytes = target_block_size/target_bitmap_granularity/8;
                int i;
                // 逐字节检查目标是否覆盖所有被检查的粒度单元。
                for (i = 0; i < bitmap_bytes; i++)
                {
                    // 任一位为零都可能需要继承祖先数据，立即停止满块判断。
                    if (((uint8_t*)op->bitmap_buf)[i] != 0xff)
                    {
                        break;
                    }
                }
                // 只有扫描到末尾且未发现空位才移除本轮候选。
                if (i == bitmap_bytes)
                {
                    // full
                    // 后代列举尚未开始，同一偏移稍后仍可因后代写入而重新加入。
                    merge_offsets.erase(op->offset);
                }
            }
            // 位图已消费完，释放请求并归还并发名额。
            delete op;
            in_flight--;
            // 有空位后可继续派发查询，全部结束时转向后代列举。
            continue_merge_reent();
        };
        // 提交位图查询，候选去留由回调决定。
        parent->cli->execute(op);
    }

    // Read <offset> from <to>, write it to <target> and optionally delete it
    // from all layers except <target> after fsync'ing
    // 为一个目标块建立可跨多次读写回调复用的上下文。
    void read_and_write(uint64_t offset)
    {
        // 每个候选独立跟踪扫描位置和子请求数。
        snap_rw_op_t *rwo = new snap_rw_op_t;
        // 首读尚未提交，块内没有需要等待的请求。
        rwo->todo = 0;
        // 按目标条带字节数分配整块缓冲，供各个有效写段共享。
        rwo->buf = malloc(target_block_size);
        // 固定块起点，后续各写段在此基础上加块内偏移。
        rwo->offset = offset;
        // 首次读取与版本冲突后的重读使用同一条路径。
        rwo_read(rwo);
    }

    // 从读取端重新取得整块可见数据、分配位图及后续版本写的依据。
    void rwo_read(snap_rw_op_t *rwo)
    {
        // 复用上下文内的读请求，使扫描阶段能访问其位图和版本。
        cluster_op_t *op = &rwo->op;
        // 普通读允许客户端沿父链补齐当前层未覆盖的区间。
        op->opcode = OSD_OP_READ;
        // 从 to 读出较新层覆盖后的视图，即使实际写入目标是祖先层。
        op->inode = to_num;
        // 使用目标块的绝对起点和字节长度限定本次读取。
        op->offset = rwo->offset;
        op->len = target_block_size;
        // 将整块缓冲交给客户端填充，子写随后直接引用其中的片段。
        op->iov.push_back(rwo->buf, target_block_size);
        // 提交前先登记读请求，重读期间也不能回收本块。
        rwo->todo++;
        // 读完成后只记录结果并排队，由事件循环继续扫描或收尾。
        op->callback = [this, rwo](cluster_op_t *op)
        {
            // 本次读取已返回，解除它对块缓冲的占用。
            rwo->todo--;
            // 返回值必须等于请求字节数，否则记录读失败位置。
            if (op->retval != op->len)
            {
                // 保留客户端返回值和整块起点，供收尾阶段生成错误信息。
                rwo->error_code = op->retval;
                rwo->error_offset = op->offset;
                // 标明错误发生在读取视图时，区别于后续目标写失败。
                rwo->error_read = true;
            }
            else
            {
                // 成功重读后清除之前的冲突标记，允许重新扫描位图。
                rwo->error_code = 0;
            }
            // 成功和失败都交给续作队列，失败块也需要释放资源。
            continue_rwo.push_back(rwo);
            // 唤醒命令消费者，使其在下一轮处理刚返回的块。
            parent->ringloop->wakeup();
        };
        // 发起链读，数据和版本要等回调返回后才可使用。
        parent->cli->execute(op);
    }

    // 沿位图找出连续有效区间，跳过空洞，并按版本策略安排写段。
    void next_write(snap_rw_op_t *rwo)
    {
        // Write each non-empty range using an individual operation
        // FIXME: Allow to use single write with "holes" (OSDs don't allow it yet)
        // 以目标池每位覆盖的字节数把扫描下标换算为块内偏移。
        uint32_t gran = target_bitmap_granularity;
        // 扫描上界按位计数，不能直接使用块的字节长度。
        uint64_t bitmap_size = target_block_size / gran;
        // 从上次停下的位继续，遇到块尾或已有读写错误就停止生成新写段。
        while (rwo->end < bitmap_size && !rwo->error_code)
        {
            // 高位确定所在字节，低三位选出当前粒度单元的分配位。
            auto bit = ((*((uint8_t*)rwo->op.bitmap_buf + (rwo->end >> 3))) & (1 << (rwo->end & 0x7)));
            // 零位结束前面的有效区间，空洞本身不发写请求。
            if (!bit)
            {
                // 只有积累了至少一个有效单元才提交空洞前的区间。
                if (rwo->end > rwo->start)
                {
                    // write start->end
                    // 仅当读写同一 inode 且启用 CAS 时才使用已知版本加一。
                    write_subop(rwo, rwo->start*gran, rwo->end*gran, use_cas && to_num == target ? 1+rwo->op.version : 0);
                    // 已发出的区间不再重复提交，恢复时从这个空位继续。
                    rwo->start = rwo->end;
                    // 串行模式要等本段回调更新版本才能提交下一段。
                    if (use_cas)
                    {
                        // Submit one by one if using CAS writes
                        return;
                    }
                }
                // 跳过当前空洞，让下一个有效区间从下一位开始。
                rwo->start = rwo->end = rwo->end+1;
            }
            else
            {
                // 当前单元有数据，将待写区间的排他末端向后扩一位。
                rwo->end++;
            }
        }
        // 连续有效数据一直延伸到块尾时，没有后续零位触发提交。
        if (rwo->end > rwo->start && !rwo->error_code)
        {
            // write start->end
            // 将尾段换算成字节区间，跨 inode 写仍传零版本。
            write_subop(rwo, rwo->start*gran, rwo->end*gran, use_cas && to_num == target ? 1+rwo->op.version : 0);
            // 标记尾段已经派发，下次进入只需检查能否收尾。
            rwo->start = rwo->end;
            // 串行尾段也必须等写回调，不能提前回收读缓冲。
            if (use_cas)
            {
                return;
            }
        }
        // Just in case, if everything is done
        // 全空洞、已有错误或写段派发完毕时，按剩余请求数决定是否回收。
        autofree_op(rwo);
    }

    // 将块内字节区间 [start,end) 写入目标，非零版本要求按版本提交。
    void write_subop(snap_rw_op_t *rwo, uint32_t start, uint32_t end, uint64_t version)
    {
        // 每个连续区间单独持有写请求，数据仍由整块上下文提供。
        cluster_op_t *subop = new cluster_op_t;
        // 对目标 inode 发写，读取端只负责提供本次合并视图。
        subop->opcode = OSD_OP_WRITE;
        subop->inode = target;
        // 将块内起点转换为目标 inode 的绝对字节偏移。
        subop->offset = rwo->offset+start;
        // 排他末端减去起点得到实际写入字节数。
        subop->len = end-start;
        // 零版本走普通写，非零版本由客户端送入 CAS 路径。
        subop->version = version;
        // 管理合并允许写入标为只读的快照层。
        subop->flags = OSD_OP_IGNORE_READONLY;
        // 直接引用读缓冲中的有效区间，避免把相邻空洞一起覆盖。
        subop->iov.push_back((uint8_t*)rwo->buf+start, end-start);
        // 写请求持有块缓冲，回调返回前不能释放它。
        rwo->todo++;
        // 写完成后区分可重读的中断和需要结束合并的写错误。
        subop->callback = [this, rwo](cluster_op_t *subop)
        {
            // 先扣除当前写段，再判断是否能独占缓冲重新读取。
            rwo->todo--;
            // 仅完整写入请求长度才按成功继续。
            if (subop->retval != subop->len)
            {
                // 启用 CAS 时将 -EINTR 作为重读信号，连接中断也可能返回此码。
                if (use_cas && subop->retval == -EINTR)
                {
                    // CAS failure - reread and repeat optimistically
                    // 串行写应没有其他在途段，否则重读会覆盖仍被引用的数据。
                    assert(!rwo->todo);
                    // 在新读取成功前禁止继续使用旧位图派发写段。
                    rwo->error_code = -EINTR;
                    // 并发写可能改变任意区间，重读后必须从块首重新扫描。
                    rwo->start = rwo->end = 0;
                    // 丢弃旧版本依据，等待本次读取返回新的版本。
                    rwo->op.version = 0;
                    // 复用原块上下文发起整块重读，无需另占整块并发名额。
                    rwo_read(rwo);
                    // 只释放这次失败的写请求，续作由重读回调安排。
                    delete subop;
                    return;
                }
                // 其他写失败保留返回码，停止为本块生成新的写段。
                rwo->error_code = subop->retval;
                // 定位到失败子段的绝对偏移，并标识为目标写错误。
                rwo->error_offset = subop->offset;
                rwo->error_read = false;
            }
            // Increment CAS version
            // 保存本次子写的版本，下一段同层 CAS 写在它的基础上加一。
            rwo->op.version = subop->version;
            // 子请求已不再需要，整块缓冲仍由上下文持有。
            delete subop;
            // 将本块交回主循环继续扫描或检查其余写段是否已经结束。
            continue_rwo.push_back(rwo);
            // 唤醒消费者以处理此次写完成留下的续作。
            parent->ringloop->wakeup();
        };
        // 提交当前区间，最终写入结果通过子请求回调返回。
        parent->cli->execute(subop);
    }

    // 按源 inode 和原始条带字节偏移提交单对象删除。
    void delete_offset(inode_t inode_num, uint64_t offset)
    {
        // 删除独立于已经结束的块读写上下文，由自身回调释放。
        cluster_op_t *subop = new cluster_op_t;
        // 使用对象删除操作，寻址到源层而非合并目标。
        subop->opcode = OSD_OP_DELETE;
        subop->inode = inode_num;
        // 保留源对象的起始偏移，删除请求长度置零。
        subop->offset = offset;
        subop->len = 0;
        // 允许清理只读层，并为等待服务恢复启用超时标志。
        subop->flags = OSD_OP_IGNORE_READONLY | OSD_OP_WAIT_UP_TIMEOUT;
        // 删除也计入整体在途数，合并器需等回调归还名额。
        in_flight++;
        subop->callback = [this](cluster_op_t *subop)
        {
            // 无论删除是否成功，都结束这个请求的在途记账。
            in_flight--;
            // 删除以零表示成功，失败仅输出诊断，不写入合并读写错误。
            if (subop->retval != 0)
            {
                fprintf(stderr, "error deleting from layer 0x%jx at offset %jx: %s", subop->inode, subop->offset, strerror(-subop->retval));
            }
            // 删除回调不再引用该请求，可立即释放。
            delete subop;
        };
        // 将源对象删除交给集群客户端执行。
        parent->cli->execute(subop);
    }

    // 块内请求结束后更新完成范围、按需发同步，并把错误交给合并主循环。
    void autofree_op(snap_rw_op_t *rwo)
    {
        // 只要还有子请求引用缓冲，就保留整个块上下文。
        if (!rwo->todo)
        {
            // 仅成功块能扩大完成范围，较早偏移晚返回时不能让上界回退。
            if (!rwo->error_code &&
                last_written_offset < rwo->op.offset+target_block_size)
            {
                // 记录最大块末端，不能据此认定此前所有块都已完成。
                last_written_offset = rwo->op.offset+target_block_size;
            }
            // 只有启用删源且本块无错时才进入同步计数路径。
            if (!rwo->error_code && delete_source)
            {
                // 按结束的目标块计数，一个块的多个写段只在这里计一次。
                deleted_unsynced++;
                // 达到阈值后计数未重置，后续成功块也会触发同步。
                if (deleted_unsynced >= fsync_interval)
                {
                    // 捕获发起同步时的最大末端，回调不使用后来扩大的边界。
                    uint64_t to = last_written_offset;
                    // 单独创建同步请求，使其寿命独立于即将释放的块。
                    cluster_op_t *subop = new cluster_op_t;
                    subop->opcode = OSD_OP_SYNC;
                    // 同步占用独立名额，块释放后仍需等待它返回。
                    in_flight++;
                    // 按值保存本次边界，回调中没有根据同步返回码区分成败。
                    subop->callback = [this, to](cluster_op_t *subop)
                    {
                        // 先归还同步名额并释放请求，再检查已登记的源层游标。
                        in_flight--;
                        delete subop;
                        // We can now delete source data between <from> and <to>
                        // But to do this we have to keep all object lists in memory :-(
                        // 只遍历已有游标，当前实现未向此表插入源层，空表不会发出删除。
                        for (auto & lp: layer_list_pos)
                        {
                            // 按游标所属 inode 取得已排序的源对象起点列表。
                            auto & layer_list = layer_lists.at(lp.first);
                            // 用源池的条带字节数计算待删对象末端。
                            uint64_t layer_block = layer_block_size.at(lp.first);
                            // 从这个源层上次停止的对象下标继续扫描。
                            int cur_pos = lp.second;
                            // 只选择末端严格小于捕获边界的对象，恰好相等时也停下。
                            while (cur_pos < layer_list.size() && layer_list[cur_pos]+layer_block < to)
                            {
                                // 使用原始源偏移提交删除，随后前移游标，不在此等待应答。
                                delete_offset(lp.first, layer_list[cur_pos]);
                                cur_pos++;
                            }
                            // 保存首个尚未派发删除的下标，供下一次同步回调使用。
                            lp.second = cur_pos;
                        }
                    };
                    // 提交同步后可继续回收本块，整体完成仍受在途计数限制。
                    parent->cli->execute(subop);
                }
            }
            // 块内读写已全部返回，释放子写共同引用的整块缓冲。
            free(rwo->buf);
            // 失败块需要在销毁上下文前把错误位置交给主循环。
            if (rwo->error_code)
            {
                char buf[1024];
                snprintf(buf, 1024, "Error %s target at offset %jx: %s",
                    rwo->error_read ? "reading" : "writing", rwo->error_offset, strerror(-rwo->error_code));
                // 保存失败详情，使主循环停止派发新块并等待现有请求结束。
                rwo_error = std::string(buf);
            }
            // 释放块及其内嵌读请求，之后不再访问该上下文。
            delete rwo;
            // 归还整块名额，同步和删除请求仍由各自回调扣减。
            in_flight--;
            // 让合并器重新判断能否发新块或交付最终结果。
            continue_merge_reent();
        }
    }
};

// 为独立合并、删除快照和扁平化创建可反复轮询的合并动作。
std::function<bool(cli_result_t &)> cli_tool_t::start_merge(json11::Json cfg)
{
    // 合并状态跨越多轮事件循环，直到动作返回完成才释放。
    auto merger = new snap_merger_t();
    // 绑定当前命令对象，复用其集群连接和并发参数。
    merger->parent = this;
    // 读取祖先端和读取端名称，首次推进时再解析为 inode。
    merger->from_name = cfg["from"].string_value();
    merger->to_name = cfg["to"].string_value();
    // 目标名可为空，链校验阶段会选用 from 的配置。
    merger->target_name = cfg["target"].string_value();
    // 此处按字符串是否非空开启删源，非空字符串即使写成 0 也会开启。
    merger->delete_source = cfg["delete_source"].string_value() != "";
    // 读取按目标块数计算的同步阈值，只有删源路径使用它。
    merger->fsync_interval = cfg["fsync_interval"].uint64_value();
    // 未给出有效非零阈值时采用 128 块。
    if (!merger->fsync_interval)
        merger->fsync_interval = 128;
    // 仅缺省参数保留自动模式，显式传入非零值都转成模式二。
    if (!cfg["cas"].is_null())
        merger->use_cas = cfg["cas"].uint64_value() ? 2 : 0;
    // 闭包持有合并器指针，调用者在返回 true 后应停止轮询。
    return [merger](cli_result_t & result)
    {
        // 首次调用进行链校验，后续调用从异步等待点恢复。
        merger->continue_merge_reent();
        // 成功和错误都通过终态交付，布尔值只表示动作已经结束。
        if (merger->is_done())
        {
            // 先复制结果再销毁合并器，嵌套命令仍需检查错误码。
            result = merger->result;
            delete merger;
            return true;
        }
        // 尚未完成时保留上下文，等待下一轮事件驱动。
        return false;
    };
}
