// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#include <stdexcept>
#undef NDEBUG
#include <assert.h>
#include "pg_states.h"
#include "cluster_client_impl.h"
#include "json_util.h"

// 本轮没有可发送的目标，等待状态变化或超时检查。
#define TRY_SEND_OFFLINE 0
// 本轮刚发起连接，分片仍需等连接建立后再投递。
#define TRY_SEND_CONNECTING 1
// 分片已交给消息层，执行结果由回调提供。
#define TRY_SEND_OK 2

// 建立客户端的缓存、网络和集群状态回调，再启动异步配置加载。
cluster_client_t::cluster_client_t(ring_loop_t *ringloop, timerfd_manager_t *tfd, json11::Json passed_config, std::unique_ptr<etcd_state_client_t> st_cli_ptr)
{
    // 缓存同时保存尚未发出的写和断线后可能需要重放的写。
    wb = new writeback_cache_t();
    // 刷新完成时通过所属客户端检查终止状态。
    wb->parent = this;

    // 单独保留调用方参数，收到集群配置后还要重新合并。
    cli_config = passed_config.object_items();
    // 先读取本地配置，取得访问集群状态服务所需的初始参数。
    file_config = osd_messenger_t::read_config(passed_config);
    // 此时全局配置尚未加载，先用已有来源初始化通信组件。
    config = osd_messenger_t::merge_configs(cli_config, file_config, etcd_global_config, {});

    // 未显式关闭时，致命错误会直接结束客户端所在进程。
    this->exit_on_error = config.find("client_exit_on_error") == config.end()
        ? true : config["client_exit_on_error"].bool_value();
    // 事件循环可以为空，重试定时器由单独传入的管理器维护。
    this->ringloop = ringloop;
    this->tfd = tfd;

    // 每个客户端通过自己的消息层管理到各个 OSD 的连接。
    msgr = new osd_messenger_t();
    // 编号零表示当前端作为客户端发起请求。
    msgr->osd_num = 0;
    // 连接和业务重试共用调用方提供的事件设施。
    msgr->tfd = tfd;
    msgr->ringloop = ringloop;
    // 连接建立和断开共用此入口，以当前连接表区分两种事件。
    msgr->repeer_pgs = [this](osd_num_t peer_osd)
    {
        // 连接已登记时，等待该节点的请求可以重新尝试发送。
        if (msgr->osd_peers.find(peer_osd) != msgr->osd_peers.end())
        {
            // peer_osd just connected
            // 重新检查主队列中未被前序依赖或退避时间挡住的请求。
            continue_ops();
            // 枚举请求有独立的推进队列。
            continue_lists();
            // 定向请求只唤醒发往这台 OSD 的等待项。
            continue_raw_ops(peer_osd);
        }
        else
        {
            // peer_osd just dropped connection
            // determine WHICH dirty_buffers are now obsolete and repeat them
            // 从缓存的写入目标中找出受断线影响的区间并安排重放。
            if (wb->repeat_ops_for(this, peer_osd) > 0)
            {
                // 头部插入重放请求后，重新检查队列中的同步依赖。
                continue_ops();
            }
        }
    };
    // 客户端只消费自己发出请求的应答，不承接对端发来的新操作。
    msgr->exec_op = [this](osd_op_t *op)
    {
        // Garbage in
        fprintf(stderr, "Can't handle incoming operation from client %ju\n", op->client_id);
        // 断开送来非预期请求的连接，并释放该入站操作。
        msgr->stop_client(op->client_id);
        delete op;
    };
    // 网络层的致命错误统一交给客户端的退出或通知策略。
    msgr->on_fatal_error_hook = [this](int errcode, const std::string & error) { fatal_error(errcode, error); };
    // 首次解析网络参数，实际通信初始化可推迟到发送时。
    msgr->parse_config(config, true);

    // 接管状态客户端的所有权，后续路由从它维护的配置表读取。
    st_cli = std::move(st_cli_ptr);
    // 全局配置到达后再确定缓存限额和重试策略。
    st_cli->on_load_config_hook = [this](json11::Json::object & cfg) { on_load_config_hook(cfg); };
    // OSD 状态变化会影响连接地址和本地读候选。
    st_cli->on_change_osd_state_hook = [this](osd_num_t peer_osd) { on_change_osd_state_hook(peer_osd); };
    // 池属性和 PG 配置变化都可能改变分片到 PG 的映射。
    st_cli->on_change_pool_config_hook = [this]() { on_change_pool_config_hook(); };
    st_cli->on_change_pg_config_hook = [this]() { on_change_pool_config_hook(); };
    // 主节点或 PG 活跃状态变化时重新驱动等待中的操作。
    st_cli->on_change_pg_state_hook = [this](pool_id_t pool_id, pg_num_t pg_num, osd_num_t prev_primary) { on_change_pg_state_hook(pool_id, pg_num, prev_primary); };
    // 节点层级变化后需重新计算就近读取的距离。
    st_cli->on_change_node_placement_hook = [this]() { on_change_node_placement_hook(); };
    // PG 加载回调负责放行启动阶段积压的请求。
    st_cli->on_load_pgs_hook = [this](bool success) { on_load_pgs_hook(success); };
    // 已运行的客户端重载状态时允许持续重试配置服务。
    st_cli->on_reload_hook = [this]()
    {
        // Reloads only happen after start: retry etcd errors, don't fail the running client
        this->st_cli->infinite_start = true;
        // 从全局配置重新开始加载，再由配置回调接续获取 PG。
        this->st_cli->load_global_config();
    };
    // 镜像元数据变化时通知缓存更新快照链及其依赖。
    st_cli->on_inode_change_hook = [this](uint64_t inode, bool removed) { on_change_inode_hook(inode, removed); };
    // 状态服务和消息层共用同一个致命错误入口。
    st_cli->on_fatal_error_hook = msgr->on_fatal_error_hook;

    // 用初始配置设置状态服务连接参数。
    st_cli->parse_config(config);
    // 初次启动默认不无限等待，与运行中的重载策略分开。
    st_cli->infinite_start = false;
    // 只有调用方提供此配置时才覆盖初次启动策略。
    if (!config["client_infinite_start"].is_null())
    {
        st_cli->infinite_start = config["client_infinite_start"].bool_value();
    }
    // 所有回调安装完毕后开始请求集群全局配置。
    st_cli->load_global_config();

    // 有事件循环时先推进一轮，构造返回并不保证 PG 已加载。
    if (ringloop)
    {
        ringloop->loop();
    }
}

// 注册非退出模式下接收致命错误码和错误文本的通知函数。
void cluster_client_t::set_on_fatal_error_hook(std::function<void(int, const std::string&)> cb)
{
    on_fatal_error_hook = cb;
}

// 停止事件来源，取消主队列中的操作，再释放缓存和密钥服务资源。
cluster_client_t::~cluster_client_t()
{
    // 先置终止状态，避免清理期间的回调继续发送普通请求。
    aborted = ECANCELED;
    // 非负编号表示仍有捕获当前对象的读写重试定时器。
    if (retry_timeout_id >= 0)
    {
        // 撤销定时器后清空已登记的等待时长和编号。
        tfd->clear_timer(retry_timeout_id);
        retry_timeout_duration = 0;
        retry_timeout_id = -1;
    }
    // 枚举重试有自己的定时器，也必须在客户端销毁前撤销。
    if (list_retry_timeout_id >= 0)
    {
        // 清除枚举唤醒事件及其绝对重试时间。
        tfd->clear_timer(list_retry_timeout_id);
        list_retry_timeout_id = -1;
        list_retry_time = {};
    }
    // 关闭消息层时不再因连接断开而安排缓存重放。
    msgr->repeer_pgs = [](osd_num_t){};
    // 仅在使用事件循环时解除网络收发入口。
    if (ringloop)
    {
        ringloop->unregister_consumer(&consumer);
    }
    // 先销毁仍可能持有分片操作指针的消息层。
    delete msgr;
    msgr = NULL;
    // 每次摘除当前队头，回调可以释放刚完成的操作。
    while (op_queue_head)
    {
        // 用取消错误结束仍挂在主队列中的请求。
        op_queue_head->retval = -ECANCELED;
        // 复用正常出队流程，执行内部刷新或调用方的完成回调。
        erase_op(op_queue_head);
    }
    // 主队列回调不再访问写回状态后才能释放缓存。
    delete wb;
    wb = NULL;
    // 收尾客户端持有的 Vault 通信资源。
    vault_destroy();
}

// 根据退出策略终止进程，或通知等待者并保存客户端失败状态。
void cluster_client_t::fatal_error(int errcode, const std::string & error)
{
    fprintf(stderr, "Error: %s%s\n", error.c_str(), exit_on_error ? ", exiting" : "");
    // 默认模式直接退出，后面的就绪和错误通知只在非退出模式执行。
    if (exit_on_error)
    {
        // Simple old behaviour by default - stop the whole process
        exit(1);
    }
    // 初次加载尚未结束时也要唤醒等待初始化的调用者。
    if (!pgs_loaded)
    {
        // Client becomes "ready" (but aborted) on error
        // 此处先执行已登记的通知，当前错误的 aborted 标记在下方才写入。
        for (auto fn: on_ready_hooks)
            fn();
        // 避免后续加载事件重复通知同一批等待者。
        on_ready_hooks.clear();
    }
    // 仅在尚未记录终止且调用方注册了错误处理函数时通知。
    if (!aborted && on_fatal_error_hook)
    {
        // 复制函数对象后调用，向上层传递原始错误码和说明。
        (std::function<void(int, const std::string&)>(on_fatal_error_hook))(errcode, error);
    }
    // 后续状态查询据此返回失败，并从保存的文本中取得原因。
    aborted = true;
    abort_error = error;
}

// 释放仍归请求所有的汇总位图及同一分配区中的分片位图。
cluster_op_t::~cluster_op_t()
{
    // 位图已由上层移走时，原请求不再释放这块内存。
    if (bitmap_buf)
    {
        // 分片位图只是整块内存中的偏移地址，只释放起始指针。
        free(bitmap_buf);
        part_bitmaps = NULL;
        bitmap_buf = NULL;
    }
}

// 只有每个删除分片都成功声明支持时，才能依赖离线残留报告。
bool cluster_op_t::support_left_on_dead()
{
    // 没有任何分片应答时无法确认对端能力。
    if (!parts.size())
    {
        return false;
    }
    // 跨条带删除必须逐片核对，任一片缺少能力都会否定整笔结果。
    for (auto & part: parts)
    {
        // 未完成、非删除、删除失败或缺少支持标志都不能通过检查。
        if (!(part.flags & PART_DONE) ||
            part.op.reply.hdr.opcode != OSD_OP_DELETE ||
            part.op.reply.hdr.retval != 0 ||
            !(part.op.reply.del.flags & OSD_DEL_SUPPORT_LEFT_ON_DEAD))
        {
            return false;
        }
    }
    return true;
}

// 从分片应答附带的编号列表汇总可能仍保留数据的离线 OSD。
std::vector<osd_num_t> cluster_op_t::get_left_on_dead()
{
    // 多个条带可能报告同一节点，按编号去重并排序。
    std::set<osd_num_t> osds;
    // 每片的附加列表都位于各自的固定大小应答包中。
    for (auto & part: parts)
    {
        // 已完成标志单独满足此条件，否则还需成功删除且带残留标志。
        if ((part.flags & PART_DONE) ||
            part.op.reply.hdr.opcode == OSD_OP_DELETE &&
            part.op.reply.hdr.retval == 0 &&
            (part.op.reply.del.flags & OSD_DEL_LEFT_ON_DEAD) != 0)
        {
            // 先按删除应答头之后的剩余字节计算最多容纳的节点数。
            int del_count = (OSD_PACKET_SIZE-sizeof(part.op.reply.del)) / sizeof(uint32_t);
            // 报文容量和对端声明数量取较小值，避免越过应答边界。
            if (del_count > part.op.reply.del.left_on_dead_count)
                del_count = part.op.reply.del.left_on_dead_count;
            // 编号数组紧接删除应答结构，每个编号占四字节。
            uint32_t *left_on_dead = (uint32_t*)((&part.op.reply.del) + 1);
            // 逐个合并有效范围内的节点编号。
            for (int i = 0; i < del_count; i++)
                osds.insert(left_on_dead[i]);
        }
    }
    // 返回独立列表，调用方无需继续持有分片应答。
    return std::vector<osd_num_t>(osds.begin(), osds.end());
}

// 连接建立后只投递先前指定这台 OSD 的原始请求。
void cluster_client_t::continue_raw_ops(osd_num_t peer_osd)
{
    // 客户端终止后不再从等待表向网络层转交请求。
    if (aborted)
        return;
    // 按 OSD 编号定位等待项，其他节点保留到各自连接建立。
    auto it = raw_ops.find(peer_osd);
    // 连续取出同一编号的请求，遇到下一个节点即停止。
    while (it != raw_ops.end() && it->first == peer_osd)
    {
        auto op = it->second;
        // 使用刚建立的连接编号重新绑定出站请求。
        op->op_type = OSD_OP_OUT;
        op->client_id = msgr->osd_peers.at(peer_osd)->client_id;
        // 消息层接管发送，最终结果仍交给原始操作的回调。
        msgr->outbox_push(op);
        // 从待连接表移除已投递项，同时保留下一个迭代位置。
        raw_ops.erase(it++);
    }
}

// 按需启动消息层，并在存在事件循环时注册每轮收发任务。
void cluster_client_t::init_msgr()
{
    // 多个分片共用同一消息层，后续发送无需重复注册。
    if (msgr_initialized)
        return;
    // 初始化通信资源后记录已启动状态。
    msgr->init();
    msgr_initialized = true;
    // 无事件循环的调用方式不在此注册消费者。
    if (ringloop)
    {
        // 每轮先处理接收事件，再发送由本轮处理产生的待发数据。
        consumer.loop = [this]()
        {
            // 读取对端应答，分片回调可能继续提交后续操作。
            msgr->read_requests();
            // 将消息层积累的出站数据交给发送路径。
            msgr->send_replies();
            // 提交本轮准备好的异步 I/O，完成事件将在之后消费。
            this->ringloop->submit();
        };
        // 将上述收发顺序挂入调用方提供的事件循环。
        ringloop->register_consumer(&consumer);
    }
}

// 把断线重放插到队头，让后续同步和普通写重新计入这项依赖。
void cluster_client_t::unshift_op(cluster_op_t *op)
{
    // 先保留旧队头，后面从它开始调整等待计数。
    op->next = op_queue_head;
    // 非空队列需要同时修复旧队头的反向链接。
    if (op_queue_head)
    {
        op_queue_head->prev = op;
        op_queue_head = op;
    }
    else
        // 空队列首次插入时首尾都指向这笔重放。
        op_queue_tail = op_queue_head = op;
    // 已排队的依赖者此前未见这笔重放，补记一个未完成前驱。
    inc_wait(op->opcode, op->flags, op->next, 1);
}

// 新请求入队后向前统计必须等完的操作，没有依赖就立即推进。
void cluster_client_t::calc_wait(cluster_op_t *op)
{
    // 等待值统计阻塞当前请求的前驱数量。
    op->prev_wait = 0;
    // 写和删除遵守相同的同步边界与缓存重放顺序。
    if (op->opcode == OSD_OP_WRITE || op->opcode == OSD_OP_DELETE)
    {
        // 遍历全部前驱，因为多个尚未结束的屏障可以同时存在。
        for (auto prev = op->prev; prev; prev = prev->prev)
        {
            // 所有写删都等前面的同步，普通写删还要等前面的内部刷新。
            if (prev->opcode == OSD_OP_SYNC ||
                (prev->opcode == OSD_OP_WRITE || prev->opcode == OSD_OP_DELETE) && !(op->flags & OP_FLUSH_BUFFER) && (prev->flags & OP_FLUSH_BUFFER))
            {
                // 每个匹配前驱出队时都会对应消除一项等待。
                op->prev_wait++;
            }
        }
        // 没有顺序约束时直接开始分片，不必等下一轮事件。
        if (!op->prev_wait)
            continue_rw(op);
    }
    // 同步必须覆盖此前尚未完成且需要它确认的写删。
    else if (op->opcode == OSD_OP_SYNC)
    {
        // 向队头回溯，逐笔检查前序同步和写入模式。
        for (auto prev = op->prev; prev; prev = prev->prev)
        {
            // 启用写回时，即使池立即提交也要等本地刷新完成。
            if (prev->opcode == OSD_OP_SYNC || (prev->opcode == OSD_OP_WRITE || prev->opcode == OSD_OP_DELETE) &&
                (!(prev->flags & OP_IMMEDIATE_COMMIT) || enable_writeback))
            {
                // 阻止同步过早截取尚未收齐的脏节点集合。
                op->prev_wait++;
            }
        }
        // 所有前置写均已完成时才开始按节点同步。
        if (!op->prev_wait)
            continue_sync(op);
    }
    else /* if (op->opcode == OSD_OP_READ || op->opcode == OSD_OP_READ_BITMAP || op->opcode == OSD_OP_READ_CHAIN_BITMAP) */
    {
        // 读不等待这些写屏障，切分时会先查询可见的缓存数据。
        continue_rw(op);
    }
}

// 前驱插入或移除时，给受影响的后继增减等待数并恢复已就绪请求。
void cluster_client_t::inc_wait(uint64_t opcode, uint64_t flags, cluster_op_t *next, int inc)
{
    // 读不会成为其他请求的同步前驱，无需遍历后继。
    if (opcode != OSD_OP_WRITE && opcode != OSD_OP_DELETE && opcode != OSD_OP_SYNC)
    {
        return;
    }
    // 先收集解除阻塞的操作，避免遍历链表时回调又改动链表。
    cluster_op_t *bh_ops_local[32], **bh_ops = bh_ops_local;
    // 前三十二个待恢复指针使用栈内空间。
    int bh_op_count = 0, bh_op_max = 32;
    // 从变化位置之后逐项检查，直到队尾。
    while (next)
    {
        // 保留下一项，当前轮只调整这一笔后继的计数。
        auto n2 = next->next;
        // 写删约束相应同步和普通写删，前序同步则约束所有后续同步与写删。
        if ((opcode == OSD_OP_WRITE || opcode == OSD_OP_DELETE)
            ? (next->opcode == OSD_OP_SYNC && (!(flags & OP_IMMEDIATE_COMMIT) || enable_writeback) ||
                (next->opcode == OSD_OP_WRITE || next->opcode == OSD_OP_DELETE) && (flags & OP_FLUSH_BUFFER) && !(next->flags & OP_FLUSH_BUFFER))
            : (next->opcode == OSD_OP_SYNC || next->opcode == OSD_OP_WRITE || next->opcode == OSD_OP_DELETE))
        {
            // 头插重放传入正一，前驱出队传入负一。
            next->prev_wait += inc;
            // 负数意味着释放的依赖多于先前登记的依赖。
            assert(next->prev_wait >= 0);
            // 主队列正在扫描时由外层继续推进，避免在这里重复进入。
            if (!next->prev_wait && !continuing_ops)
            {
                // Kind of std::vector with local "small vector optimisation"
                // 同时放行的请求超过当前容量时扩充暂存数组。
                if (bh_op_count >= bh_op_max)
                {
                    // 容量翻倍并保留此前收集的待恢复指针。
                    bh_op_max *= 2;
                    cluster_op_t **n = (cluster_op_t**)malloc_or_die(sizeof(cluster_op_t*) * bh_op_max);
                    memcpy(n, bh_ops, sizeof(cluster_op_t*) * bh_op_count);
                    // 只有上一次扩容分配的空间需要手工释放。
                    if (bh_ops != bh_ops_local)
                    {
                        free(bh_ops);
                    }
                    bh_ops = n;
                }
                // 保持后继的队列顺序，待计数全部更新后再执行。
                bh_ops[bh_op_count++] = next;
            }
        }
        next = n2;
    }
    // 链表扫描结束后逐笔恢复，本轮回调可以安全改变队列链接。
    for (int i = 0; i < bh_op_count; i++)
    {
        cluster_op_t *next = bh_ops[i];
        // 同步收集脏节点，写删则继续其分片状态机。
        if (next->opcode == OSD_OP_SYNC)
            continue_sync(next);
        else
            continue_rw(next);
    }
    // 归还为大批量唤醒额外分配的指针数组。
    if (bh_ops != bh_ops_local)
    {
        free(bh_ops);
    }
}

// 摘除已结束的操作，按缓存回调与后继依赖所需的次序通知完成。
void cluster_client_t::erase_op(cluster_op_t *op)
{
    // 回调可能删除请求，提前保存后续仍要使用的类型和标志。
    uint64_t opcode = op->opcode, flags = op->flags;
    // 记下原后继，解除依赖时从这里向后扫描。
    cluster_op_t *next = op->next;
    // 将前驱的正向链接跨过当前请求。
    if (op->prev)
        op->prev->next = op->next;
    // 将后继的反向链接接回原前驱。
    if (op->next)
        op->next->prev = op->prev;
    // 删除队头时让下一笔请求成为扫描起点。
    if (op_queue_head == op)
        op_queue_head = op->next;
    // 删除队尾时更新后续入队使用的尾指针。
    if (op_queue_tail == op)
        op_queue_tail = op->prev;
    // 回调收到的操作已脱离双向队列。
    op->next = op->prev = NULL;
    // 内部刷新要先更新缓存，随后放行的同步才能看到正确状态。
    if (flags & OP_FLUSH_BUFFER)
    {
        // Completed flushes change writeback buffer states,
        // so the callback should be run before inc_wait()
        // which may continue following SYNCs, but these SYNCs
        // should know about the changed buffer state
        // This is ugly but this is the way we do it
        // 把回调移到局部变量，允许刷新回调销毁所属操作。
        auto cb = std::move(op->callback);
        cb(op);
    }
    // 与入队时的依赖计算保持一致，立即提交且未开写回时跳过。
    if (!(flags & OP_IMMEDIATE_COMMIT) || enable_writeback)
    {
        // 当前前驱已经完成，逐个释放等待它的后继。
        inc_wait(opcode, flags, next, -1);
    }
    // 普通请求等依赖账目更新完再通知，回调可立即提交新请求。
    if (!(flags & OP_FLUSH_BUFFER))
    {
        // Call callback at the end to avoid inconsistencies in prev_wait
        // if the callback adds more operations itself
        // 交出最终结果，调用方可在回调内释放请求及用户缓冲。
        auto cb = std::move(op->callback);
        cb(op);
    }
    // 内部刷新释放并发名额后，尝试接纳先前因深度上限推迟的请求。
    if (flags & OP_FLUSH_BUFFER)
    {
        // 暂时移出溢出队列，防止重交时把旧等待项再次视为前驱。
        auto overflow = std::move(wb->writeback_overflow);
        int i = 0;
        // 依次重交等待项，直到全部处理或在途写回再次达到上限。
        while (i < overflow.size() && wb->writebacks_active < client_max_writeback_iodepth)
        {
            // 重新执行校验和缓存决策，保留原始请求的完成回调。
            execute_internal(overflow[i]);
            i++;
        }
        // 已重交的前缀不应再次进入溢出队列。
        if (i > 0)
            overflow.erase(overflow.begin(), overflow.begin()+i);
        // 换回剩余项前确认本轮没有另外积压的新请求。
        assert(!wb->writeback_overflow.size());
        // 未获名额的尾部继续等下一次内部刷新完成。
        wb->writeback_overflow.swap(overflow);
    }
}

// 在状态变化或定时器触发时扫描主队列，推进已解除等待的操作。
void cluster_client_t::continue_ops(int time_passed)
{
    // 首次加载 PG 之前还没有可用的分片路由。
    if (!pgs_loaded)
    {
        // We're offline
        return;
    }
    // 分片回调可能同步触发另一轮扫描，已有扫描在进行时直接返回。
    if (continuing_ops)
    {
        // Attempt to reenter the function
        return;
    }
    // 零表示暂未发现需要另设定时器的剩余等待。
    int reset_duration = 0;
restart:
    // 扫描期间由本循环负责推进新解除依赖的后继。
    continuing_ops = 1;
    // 按队列顺序检查每笔操作的时间和前驱条件。
    for (auto op = op_queue_head; op; )
    {
        // 当前请求可能在推进中完成并被删除，先保存下一项。
        cluster_op_t *next_op = op->next;
        // 只有传入了经过的毫秒数才扣减退避，连接事件本身不缩短等待。
        if (op->retry_after && time_passed)
        {
            // 本轮经过的时长达到剩余值时将倒计时截到零。
            op->retry_after = op->retry_after > time_passed ? op->retry_after-time_passed : 0;
            // 收集仍未到期请求中的最短等待，供队列共用一次唤醒。
            if (op->retry_after && (!reset_duration || op->retry_after < reset_duration))
            {
                reset_duration = op->retry_after;
            }
        }
        // 退避到期且前驱全部完成，才允许重新进入操作状态机。
        if (!op->retry_after && !op->prev_wait)
        {
            // 同步按节点汇总，其余请求按条带汇总。
            if (op->opcode == OSD_OP_SYNC)
                continue_sync(op);
            else
                continue_rw(op);
        }
        // 使用推进前保存的后继，避免访问已被回调释放的当前项。
        op = next_op;
        // 若扫描状态被改为二，放弃当前游标并从队头重新检查。
        if (continuing_ops == 2)
        {
            goto restart;
        }
    }
    // 离开扫描状态后，出队路径又可直接唤醒后继。
    continuing_ops = 0;
    // 按尚未到期的最短毫秒数安排下次唤醒。
    reset_retry_timer(reset_duration);
}

// 为全部普通请求共用一个单次定时器，只接受更短的非零等待。
void cluster_client_t::reset_retry_timer(int new_duration)
{
    // 零时长不新增定时器，已有更短或相等的等待也无需替换。
    if (retry_timeout_duration && retry_timeout_duration <= new_duration || !new_duration)
    {
        return;
    }
    // 新等待更短时先撤销原事件，避免两次回调重复扣减倒计时。
    if (retry_timeout_id >= 0)
    {
        tfd->clear_timer(retry_timeout_id);
    }
    // 保存本次设定的毫秒数，触发时作为队列倒计时的扣减量。
    retry_timeout_duration = new_duration;
    // 单次触发后由队列根据剩余等待重新设定下一次事件。
    retry_timeout_id = tfd->set_timer(retry_timeout_duration, false, [this](int)
    {
        // 使用登记时长推进队列，这里没有重新测量实际经过时间。
        int time_passed = retry_timeout_duration;
        // 先释放定时器槽位，允许恢复中的请求立即登记新等待。
        retry_timeout_id = -1;
        retry_timeout_duration = 0;
        // 将本轮等待统一扣到仍在退避的请求上。
        continue_ops(time_passed);
    });
}

// 合并集群配置，确定缓存与重试边界，再启动 PG 路由加载。
void cluster_client_t::on_load_config_hook(json11::Json::object & etcd_global_config)
{
    // 保存新收到的全局配置，供后续组件读取同一份配置来源。
    this->etcd_global_config = etcd_global_config;
    // 重新合并调用参数、本地文件和集群配置。
    config = osd_messenger_t::merge_configs(cli_config, file_config, etcd_global_config, {});
    // client_max_dirty_bytes/client_dirty_limit
    // 优先使用当前名称设置未同步写入的字节上限。
    if (config.find("client_max_dirty_bytes") != config.end())
    {
        client_max_dirty_bytes = config["client_max_dirty_bytes"].uint64_value();
    }
    // 仅在新名称缺失时兼容旧的脏数据限额。
    else if (config.find("client_dirty_limit") != config.end())
    {
        // Old name
        client_max_dirty_bytes = config["client_dirty_limit"].uint64_value();
    }
    else
        client_max_dirty_bytes = 0;
    // 字节限额缺失或为零时采用默认的未同步批次大小。
    if (!client_max_dirty_bytes)
    {
        client_max_dirty_bytes = DEFAULT_CLIENT_MAX_DIRTY_BYTES;
    }
    // client_max_dirty_ops
    // 即使每笔写很小，也可按未同步操作数触发额外同步。
    client_max_dirty_ops = config["client_max_dirty_ops"].uint64_value();
    // 零值恢复默认操作数上限。
    if (!client_max_dirty_ops)
    {
        client_max_dirty_ops = DEFAULT_CLIENT_MAX_DIRTY_OPS;
    }
    // client_enable_writeback
    // 客户端请求启用且配置允许时，才可复制到本地缓存后提前确认。
    enable_writeback = json_is_true(config["client_enable_writeback"]) &&
        json_is_true(config["client_writeback_allowed"]);
    // client_max_buffered_bytes
    // 该字节限额控制尚未发出的写回数据。
    client_max_buffered_bytes = config["client_max_buffered_bytes"].uint64_value();
    // 未指定有效容量时使用默认缓存字节数。
    if (!client_max_buffered_bytes)
    {
        client_max_buffered_bytes = DEFAULT_CLIENT_MAX_BUFFERED_BYTES;
    }
    // client_max_buffered_ops
    // 除字节数外，还限制缓存中等待刷出的操作数量。
    client_max_buffered_ops = config["client_max_buffered_ops"].uint64_value();
    // 零值保留默认的缓存操作数限制。
    if (!client_max_buffered_ops)
    {
        client_max_buffered_ops = DEFAULT_CLIENT_MAX_BUFFERED_OPS;
    }
    // client_max_writeback_iodepth
    // 在途写回达到此深度时，后来的普通写删进入溢出队列。
    client_max_writeback_iodepth = config["client_max_writeback_iodepth"].uint64_value();
    // 深度为零时回退到默认并发上限。
    if (!client_max_writeback_iodepth)
    {
        client_max_writeback_iodepth = DEFAULT_CLIENT_MAX_WRITEBACK_IODEPTH;
    }
    // client_retry_interval
    // 断链和暂不可用错误共用普通重试间隔，单位为毫秒。
    client_retry_interval = config["client_retry_interval"].uint64_value();
    // 普通间隔为零时使用五十毫秒。
    if (!client_retry_interval)
    {
        client_retry_interval = 50;
    }
    // 显式指定的较短间隔也至少等待十毫秒。
    else if (client_retry_interval < 10)
    {
        client_retry_interval = 10;
    }
    // client_eio_retry_interval
    // I/O 错误默认等待一秒，空间不足重试也使用这个间隔。
    client_eio_retry_interval = 1000;
    // 明确设置零可以关闭普通读写的 EIO 延时重试。
    if (!config["client_eio_retry_interval"].is_null())
    {
        client_eio_retry_interval = config["client_eio_retry_interval"].uint64_value();
        // 只对非零间隔施加十毫秒下限，保留零的特殊含义。
        if (client_eio_retry_interval && client_eio_retry_interval < 10)
        {
            client_eio_retry_interval = 10;
        }
    }
    // client_retry_enospc
    // 空间不足默认允许重试，是否重试由单独的开关决定。
    client_retry_enospc = config["client_retry_enospc"].is_null() ? true : config["client_retry_enospc"].bool_value();
    // client_wait_up_timeout
    // 显式配置按秒计算，零表示启用等待超时标志后遇到离线即失败。
    if (!config["client_wait_up_timeout"].is_null())
        client_wait_up_timeout = config["client_wait_up_timeout"].uint64_value();
    else
    {
        // 未配置等待期限时，先取得集群状态上报周期。
        auto etcd_report_interval = config["etcd_report_interval"].uint64_value();
        // 缺省上报周期按五秒估算。
        if (!etcd_report_interval)
            etcd_report_interval = 5;
        // 将多次快速请求的毫秒预算向上取整到秒，再加上报周期和一秒余量。
        client_wait_up_timeout = 1+etcd_report_interval+(st_cli->max_etcd_attempts*(2*st_cli->etcd_quick_timeout)+999)/1000;
    }
    // log_level
    log_level = config["log_level"].uint64_value();
    // hostname
    // 显式主机名优先，否则使用系统主机名作为就近读的起点。
    conf_hostname = config["hostname"].string_value();
    auto new_hostname = conf_hostname != "" ? conf_hostname : gethostname_str();
    // 客户端所在节点改变后，旧的本机祖先距离不能继续使用。
    if (new_hostname != client_hostname)
    {
        self_tree_metrics.clear();
        client_hostname = new_hostname;
    }
    // vault
    // 按合并后的参数配置镜像密钥加载。
    vault_parse_config();
    // 将全局配置中的通信参数更新到已创建的消息层。
    msgr->parse_config(config, false);
    // 同步更新状态客户端的访问参数。
    st_cli->parse_config(config);
    // 配置就绪后加载实际 PG 分布，由加载回调放行积压请求。
    st_cli->load_pgs();
}

// 从具有非空状态记录的目标副本中随机选取一个读取节点。
osd_num_t cluster_client_t::select_random_osd(const std::vector<osd_num_t> & osds)
{
    // 临时数组最多容纳目标集合中的全部节点。
    osd_num_t alive_set[osds.size()];
    int alive_count = 0;
    // 逐个筛选当前状态表中可见的副本。
    for (auto & osd_num: osds)
    {
        // 仅凭状态记录入选，实际连接是否建立留给发送路径检查。
        if (!st_cli->peer_states[osd_num].is_null())
            alive_set[alive_count++] = osd_num;
    }
    // 没有候选时返回零，调用方保留原主节点。
    if (!alive_count)
        return 0;
    // 只在已填充的候选区间内选择下标。
    return alive_set[lrand48() % alive_count];
}

// 按副本与客户端共同祖先在本机路径上的层级选择读取节点。
osd_num_t cluster_client_t::select_nearest_osd(const std::vector<osd_num_t> & osds)
{
    // 本机祖先表为空时才重新沿放置树向上计算。
    if (!self_tree_metrics.size())
    {
        // 从客户端主机开始，主机自身的距离为零。
        std::string cur_id = client_hostname;
        int metric = 0;
        // 遇到已记录节点即停止，防止异常父链接形成无限循环。
        while (self_tree_metrics.find(cur_id) == self_tree_metrics.end())
        {
            // 每向上一层增加一级，越早与副本路径相交越近。
            self_tree_metrics[cur_id] = metric++;
            // 在放置表中取当前节点的父标识作为下一轮起点。
            json11::Json cur_placement = st_cli->node_placement[cur_id];
            cur_id = cur_placement["parent"].string_value();
        }
        // 若在非空节点遇到环，仍补上无共同具体祖先时的兜底距离。
        if (cur_id != "")
        {
            self_tree_metrics[""] = metric++;
        }
    }
    // 零节点和负距离表示尚未选中可读副本。
    osd_num_t best_osd = 0;
    int best_metric = -1;
    // 按目标集合顺序比较距离，同距离保留先遇到的节点。
    for (auto & osd_num: osds)
    {
        int metric = -1;
        // 同一 OSD 的放置路径可以在多次读之间复用。
        auto met_it = osd_tree_metrics.find(osd_num);
        // 命中缓存时直接使用上次计算的距离，包括不可选的负值。
        if (met_it != osd_tree_metrics.end())
        {
            metric = met_it->second;
        }
        else
        {
            // 未命中时先检查是否有该 OSD 的状态记录。
            auto & peer_state = st_cli->peer_states[osd_num];
            // 缺少状态的节点保持负距离，不参与最终选择。
            if (!peer_state.is_null())
            {
                // 在找到共同祖先前先按最远的兜底位置计算。
                metric = self_tree_metrics[""];
                bool first = true;
                // 放置树中 OSD 节点以十进制编号字符串索引。
                std::string cur_id = std::to_string(osd_num);
                std::set<std::string> seen;
                // 沿副本的父链接上溯，重复节点说明已绕回旧路径。
                while (seen.find(cur_id) == seen.end())
                {
                    // 记录本轮访问过的节点，避免放置配置中的环。
                    seen.insert(cur_id);
                    json11::Json cur_placement = st_cli->node_placement[cur_id];
                    std::string cur_parent = cur_placement["parent"].string_value();
                    // 只有 OSD 自身缺少父配置时才使用状态记录中的主机名。
                    cur_id = (!first || cur_parent != "" ? cur_parent : peer_state["host"].string_value());
                    first = false;
                    // 查询当前祖先是否也在客户端的上行路径中。
                    auto self_it = self_tree_metrics.find(cur_id);
                    // 首次相交时取客户端到共同祖先的层级并停止上溯。
                    if (self_it != self_tree_metrics.end())
                    {
                        metric = self_it->second;
                        break;
                    }
                }
            }
            // 缓存本次结果，节点状态或放置关系变化时再失效。
            osd_tree_metrics[osd_num] = metric;
        }
        // 仅接受有效且比当前选择更近的副本。
        if (metric >= 0 && (best_metric < 0 || metric < best_metric))
        {
            best_metric = metric;
            best_osd = osd_num;
        }
    }
    // 全部不可选时仍返回零，让发送路径回退到主节点。
    return best_osd;
}

// 收到 PG 加载通知后记录映射规模、重交离线请求并通知就绪等待者。
void cluster_client_t::on_load_pgs_hook(bool success)
{
    // 保存各池实际生效的 PG 数，后续配置变化据此判断是否重切。
    for (auto & pool_item: st_cli->pool_config)
    {
        pg_counts[pool_item.first] = pool_item.second.real_pg_count;
    }
    // 此处不按 success 分支，先打开入口以免重交的操作再次离线排队。
    pgs_loaded = true;
    // 逐笔通过公共入口重交启动阶段收到的请求。
    for (auto op: offline_ops)
    {
        // 现在可以按实际池配置校验和拆分请求。
        execute(op);
    }
    // 已转交的请求不再归离线队列管理。
    offline_ops.clear();
    // 积压请求重新提交后才通知此前登记的就绪等待者。
    for (auto fn: on_ready_hooks)
    {
        fn();
    }
    // 就绪通知只执行一轮，后续注册者可直接调用。
    on_ready_hooks.clear();
    // 用已加载的路由再次检查主队列。
    continue_ops();
}

// 池或 PG 配置更新时标记映射已变的操作，并使镜像链缓存失效。
void cluster_client_t::on_change_pool_config_hook()
{
    // 按池比较实际 PG 数，其他池的分片无需随之重建。
    for (auto & pool_item: st_cli->pool_config)
    {
        // 取余的分母变化后，同一条带可能映射到不同 PG。
        if (pg_counts[pool_item.first] != pool_item.second.real_pg_count)
        {
            if (log_level > 2 && pg_counts[pool_item.first])
            {
                fprintf(stderr, "Pool %u (%s) PG count changed from %ju to %ju\n", pool_item.first, pool_item.second.name.c_str(),
                    pg_counts[pool_item.first], pool_item.second.real_pg_count);
            }
            // At this point, all pool operations should have been suspended
            // And now they have to be resliced!
            // 只给队列中的请求打标记，仍在使用的分片不能在这里释放。
            for (auto op = op_queue_head; op; op = op->next)
            {
                // 按当前访问的镜像层匹配池，跨池父层读也需使用自己的映射。
                if ((op->opcode == OSD_OP_WRITE || op->opcode == OSD_OP_DELETE || op->opcode == OSD_OP_READ ||
                    op->opcode == OSD_OP_READ_BITMAP || op->opcode == OSD_OP_READ_CHAIN_BITMAP) &&
                    INODE_POOL(op->cur_inode) == pool_item.first)
                {
                    // 等在途应答收齐后，由读写状态机决定是否丢弃旧切分。
                    op->needs_reslice = true;
                }
            }
            // 将新数值作为下次配置通知的比较基准。
            pg_counts[pool_item.first] = pool_item.second.real_pg_count;
        }
    }
    // 同时清除镜像缓存和反向子层索引，后续读取重新解析依赖。
    inode_cache.clear();
    inode_cache_children.clear();
    // 让等待中的操作检查新路由和重切标志。
    continue_ops();
}

// PG 状态通知触发全队列检查，让等待主节点的请求有机会恢复。
void cluster_client_t::on_change_pg_state_hook(pool_id_t pool_id, pg_num_t pg_num, osd_num_t prev_primary)
{
    // Always continue to resume operations hung because of lack of the primary OSD
    // 读写状态机重新检查当前主节点、暂停位和活跃状态。
    continue_ops();
    // 枚举路径也可能因旧主节点不可用而停住。
    continue_lists();
}

// 查询调用方能否按立即提交方式使用该镜像，纳入客户端写回策略。
bool cluster_client_t::get_immediate_commit(uint64_t inode)
{
    // 本地缓存可以提前确认写入，即使池立即提交也不能向上层承诺同样语义。
    if (enable_writeback)
        return false;
    // 从镜像编号提取负责该对象的存储池。
    pool_id_t pool_id = INODE_POOL(inode);
    // 无池编号时查询接口默认返回真，实际提交仍需通过读写校验。
    if (!pool_id)
        return true;
    auto pool_it = st_cli->pool_config.find(pool_id);
    // 尚未找到池配置时沿用查询接口的默认值。
    if (pool_it == st_cli->pool_config.end())
        return true;
    // 已知池只有全部立即提交模式才满足条件。
    return pool_it->second.immediate_commit == IMMEDIATE_ALL;
}

// OSD 状态变化后丢弃其距离缓存，并刷新正在等待的连接。
void cluster_client_t::on_change_osd_state_hook(osd_num_t peer_osd)
{
    // 节点可能重新上线或换了主机，下一次就近读重新计算位置。
    osd_tree_metrics.erase(peer_osd);
    // 只主动更新消息层已登记为需要连接的节点。
    if (msgr->wanted_peers.find(peer_osd) != msgr->wanted_peers.end())
    {
        // 使用最新状态中的地址信息驱动连接。
        msgr->connect_peer(peer_osd, st_cli->peer_states[peer_osd]);
        // 让依赖节点状态的枚举任务重新检查目标。
        continue_lists();
    }
}

// 放置树变化可能同时改变本机祖先和所有副本的相对位置。
void cluster_client_t::on_change_node_placement_hook()
{
    // 两侧距离表一起清空，避免混用不同拓扑下的计算结果。
    osd_tree_metrics.clear();
    self_tree_metrics.clear();
}

// 初始化成功和客户端终止都会结束就绪等待，失败原因需另行查询。
bool cluster_client_t::is_ready()
{
    return pgs_loaded || aborted;
}

// 返回终止状态，仅在失败时改写调用方接收错误说明的字符串。
int cluster_client_t::is_failed(std::string & error)
{
    // 正常运行期间保留调用方原有的错误文本。
    if (aborted)
    {
        error = abort_error;
    }
    return aborted;
}

// 登记初始化结束通知，已经就绪的客户端会在当前调用栈执行它。
void cluster_client_t::on_ready(std::function<void(void)> fn)
{
    // 已加载或已终止时不再等待下一次 PG 通知。
    if (is_ready())
    {
        fn();
    }
    else
    {
        // 启动仍在进行，保存回调等待加载完成或致命错误。
        on_ready_hooks.push_back(fn);
    }
}

// 发起同步并按事件循环模式报告等待是否结束，返回值不转交同步错误码。
bool cluster_client_t::flush()
{
    // 没有内部事件循环时只发起可推进的操作并检查当前队列。
    if (!ringloop)
    {
        // 密钥请求还在进行，当前无法确认等待中的写已提交。
        if (vault_loading)
        {
            return false;
        }
        // 缓存仍有未发出的数据时先启动整队写回。
        if (wb->writeback_queue.size())
        {
            // 数量零表示本次不限制启动的写回批数。
            wb->start_writebacks(this, 0);
        }
        // 创建独立同步操作，使它排在先前写回之后。
        cluster_op_t *sync = new cluster_op_t;
        sync->opcode = OSD_OP_SYNC;
        // 无循环模式可能在本函数返回后完成，由回调自行释放请求。
        sync->callback = [](cluster_op_t *sync)
        {
            delete sync;
        };
        // 经公共入口提交，沿用离线等待和写入顺序约束。
        execute(sync);
        // 此路径仅检查主队列与密钥等待队列是否均已清空。
        return op_queue_head == NULL && key_wait_ops.empty();
    }
    // 有循环时用栈上的标志等待本次同步回调。
    bool sync_done = false;
    cluster_op_t *sync = new cluster_op_t;
    sync->opcode = OSD_OP_SYNC;
    // 回调释放内部请求并通知等待循环，不区分同步成功或失败。
    sync->callback = [&sync_done](cluster_op_t *sync)
    {
        delete sync;
        sync_done = true;
    };
    // 提交后同步可能立即完成，也可能等待写回及网络应答。
    execute(sync);
    // 同步回调与 Vault 加载都结束后才能离开等待循环。
    while (!sync_done || vault_loading)
    {
        // 驱动收发和完成回调，使同步状态继续前进。
        ringloop->loop();
        // 同步仍未完成时才阻塞等待下一批事件。
        if (!sync_done)
            ringloop->wait();
    }
    return true;
}

/**
 * How writes are synced when immediate_commit is false
 *
 * "Continue" WRITE:
 * 1) if the operation is not sliced yet - slice it
 * 2) if the operation doesn't require reslice - try to connect & send all remaining parts
 * 3) if any of them fail due to disconnected peers or PGs not up, repeat after reconnecting or small timeout
 * 4) if any of them fail due to other errors, fail the operation and forget it from the current "unsynced batch"
 * 5) if PG count changes before all parts are done, wait for all in-progress parts to finish,
 *    throw all results away, reslice and resubmit op
 * 6) when all parts are done, try to "continue" the current SYNC
 * 7) if the operation succeeds, but then some OSDs drop their connections, repeat
 *    parts from the current "unsynced batch" previously sent to those OSDs in any order
 *
 * "Continue" current SYNC:
 * 1) take all unsynced operations from the current batch
 * 2) check if all affected OSDs are still alive
 * 3) if yes, send all SYNCs. otherwise, leave current SYNC as is.
 * 4) if any of them fail due to disconnected peers, repeat SYNC after repeating all writes
 * 5) if any of them fail due to other errors, fail the SYNC operation
 *
 * If writeback caching is turned on and writeback limit is not exhausted:
 * data is just copied and the write is confirmed to the client.
 */
// 接收上层操作，过滤指令与调用方标志，并在路由就绪后交给内部队列。
void cluster_client_t::execute(cluster_op_t *op)
{
    // 公共入口仅支持同步、数据读写、两种位图查询和删除。
    if (op->opcode != OSD_OP_SYNC && op->opcode != OSD_OP_READ &&
        op->opcode != OSD_OP_READ_BITMAP && op->opcode != OSD_OP_READ_CHAIN_BITMAP &&
        op->opcode != OSD_OP_WRITE && op->opcode != OSD_OP_DELETE)
    {
        // 未支持的指令直接回调参数错误，不进入离线队列。
        op->retval = -EINVAL;
        // 先移出回调，调用方可以在通知期间销毁操作。
        auto cb = std::move(op->callback);
        cb(op);
        return;
    }
    // 首次 PG 加载前暂存原始请求，待加载钩子重新调用此入口。
    if (!pgs_loaded)
    {
        // 保留请求指针和用户缓冲引用，此时还没有完成通知。
        offline_ops.push_back(op);
        return;
    }
    // 只允许上层控制只读检查、离线等待期限和读缓存绕过。
    op->flags = op->flags & (OSD_OP_IGNORE_READONLY | OSD_OP_WAIT_UP_TIMEOUT | OSD_OP_IGNORE_WRITEBACK); // allowed client flags
    // 内部刷新和重放使用的状态标志由客户端自行设置。
    execute_internal(op);
}

// 初始化整笔操作，按密钥等待、版本条件、写回和同步依赖选择执行路径。
void cluster_client_t::execute_internal(cluster_op_t *op)
{
    // 从原始镜像开始，快照读补洞时才会切换当前层。
    op->cur_inode = op->inode;
    // 清除上一次尝试的返回值，从尚未分片的状态开始。
    op->retval = 0;
    op->state = 0;
    // 新一轮执行不继承之前的退避和分片完成计数。
    op->retry_after = 0;
    op->inflight_count = 0;
    op->done_count = 0;
    // 重新建立本次读取的位图布局，已有分配可由切分函数调整。
    op->part_bitmaps = NULL;
    op->bitmap_buf_size = 0;
    // 请求尚未加入主队列，前驱依赖需按实际插入位置重新计算。
    op->prev_wait = 0;
    // 已挂链的请求不能再次从内部入口入队。
    assert(!op->prev && !op->next);
    // check alignment, readonly flag and so on
    // 校验失败可能已回调错误，也可能正在等待密钥，两种情况都停止本轮。
    if (!check_rw(op))
    {
        return;
    }
    // 先前操作还在等待密钥时，同步也必须排入同一等待序列。
    if (op->opcode == OSD_OP_SYNC && key_wait_ops.size())
    {
        // Operations waiting for Vault keys are not in op_queue yet. Park SYNC
        // with them so it can't overtake an earlier WRITE/DELETE and gets queued
        // after them once their keys are loaded.
        // 以这次同步划分未同步写批次，后来的写重新累计。
        dirty_bytes = 0;
        dirty_ops = 0;
        // 密钥加载结束后按保存顺序重新进入内部执行入口。
        key_wait_ops.push_back(op);
        return;
    }
    // CAS writes are simplified: they're not cached, not resliced, not retried, and not part of the regular write queue at all
    // 非零版本表示条件写删，直接走单条带的版本检查路径。
    if ((op->opcode == OSD_OP_WRITE || op->opcode == OSD_OP_DELETE) && op->version)
    {
        // 条件操作不进入普通写回队列，也不自动重发版本判断。
        execute_cas(op);
        return;
    }
    // 仅普通写删可以先进入写回缓存，内部刷新必须继续向下发送。
    if ((op->opcode == OSD_OP_WRITE || op->opcode == OSD_OP_DELETE) && enable_writeback && !(op->flags & OP_FLUSH_BUFFER))
    {
        // 在途刷新已达到深度限制时暂不复制和确认新写。
        if (wb->writebacks_active >= client_max_writeback_iodepth)
        {
            // Writeback queue is full, postpone the operation
            // 保留原操作，等待内部刷新出队释放名额后再重交。
            wb->writeback_overflow.push_back(op);
            return;
        }
        // Just copy and acknowledge the operation
        // 复制数据或删除范围到本地脏缓存，后续发送不再依赖用户缓冲。
        wb->copy_write(op, CACHE_DIRTY);
        // 字节数或缓存操作数任一超限，就持续启动写回以降低积压。
        while (wb->writeback_bytes > client_max_buffered_bytes || wb->writeback_queue_size > client_max_buffered_ops)
        {
            // Initiate some writeback (asynchronously)
            // 每轮尝试启动一批异步刷新，再按更新后的用量判断。
            wb->start_writebacks(this, 1);
        }
        // 本地已经持有副本，按请求长度提前确认，无需等待 OSD 应答。
        op->retval = op->len;
        auto cb = std::move(op->callback);
        // 上层可在此释放原请求，缓存中的数据仍可能尚未发送。
        cb(op);
        return;
    }
    // 未立即提交的直发写删需要保留重放数据并限制未同步批次。
    if ((op->opcode == OSD_OP_WRITE || op->opcode == OSD_OP_DELETE) && !(op->flags & OP_IMMEDIATE_COMMIT))
    {
        // 内部刷新已有缓存区间和代次，不能再次复制成新写。
        if (!(op->flags & OP_FLUSH_BUFFER))
        {
            // 为本次发送分配独立代次，避免旧应答推进已被覆盖的新数据。
            uint64_t flush_id = ++wb->last_flush_id;
            // 保留正在发送的副本，断线时可按记录的目标重新写入。
            wb->copy_write(op, CACHE_REPEATING, flush_id);
            // 分片成功和整笔完成时都用该代次匹配缓存区间。
            op->flush_id = flush_id;
        }
        // 在计入当前请求之前检查旧批次，达到任一阈值就先插入同步。
        if (dirty_bytes >= client_max_dirty_bytes || dirty_ops >= client_max_dirty_ops)
        {
            // Push an extra SYNC operation to flush previous writes
            // 创建内部同步，将此前积累的写与当前写划分到不同批次。
            cluster_op_t *sync_op = new cluster_op_t;
            sync_op->opcode = OSD_OP_SYNC;
            // 内部同步可绕过普通同步对溢出队列的等待。
            sync_op->flags = OP_FLUSH_BUFFER;
            // 自动插入的同步没有外部等待者，完成后自行释放。
            sync_op->callback = [](cluster_op_t* sync_op)
            {
                delete sync_op;
            };
            // 先递交同步，使当前写稍后入队时可以看到这个前驱。
            execute_internal(sync_op);
        }
        // 删除不携带写入数据，只占操作数额度。
        if (op->opcode != OSD_OP_DELETE)
        {
            // 按原始请求的字节长度累计本批写入量。
            dirty_bytes += op->len;
        }
        // 写和删除都计入未同步操作数。
        dirty_ops++;
    }
    // 同步入队前先安排已有缓存数据向 OSD 发出。
    else if (op->opcode == OSD_OP_SYNC)
    {
        // Flush the whole write-back queue first
        // 普通同步不能越过仍因写回深度受限而等待的写删。
        if (!(op->flags & OP_FLUSH_BUFFER) && wb->writeback_overflow.size() > 0)
        {
            // Writeback queue is full, postpone the operation
            // 排在已有溢出项之后，待前面的操作获准重交。
            wb->writeback_overflow.push_back(op);
            return;
        }
        // 仍有本地脏区间时，先将它们转换为队列中的刷新请求。
        if (wb->writeback_queue.size())
        {
            // 数量零要求启动整队写回，随后同步会等待这些前驱。
            wb->start_writebacks(this, 0);
        }
        // 本次同步形成批次边界，之后的写入从零计数。
        dirty_bytes = 0;
        dirty_ops = 0;
    }
    // 保存原队尾作为前驱，后续依赖检查沿此链接回溯。
    op->prev = op_queue_tail;
    // 非空队列将新请求挂到原队尾并更新尾指针。
    if (op_queue_tail)
    {
        op_queue_tail->next = op;
        op_queue_tail = op;
    }
    else
        // 首笔操作同时成为队头和队尾。
        op_queue_tail = op_queue_head = op;
    // 非立即提交或启用写回时，要核算前面的同步和刷新依赖。
    if (!(op->flags & OP_IMMEDIATE_COMMIT) || enable_writeback)
        // 没有阻塞前驱的操作会在计算结束时直接推进。
        calc_wait(op);
    else
    {
        // 无需排队等待时按操作种类直接进入对应状态机。
        if (op->opcode == OSD_OP_SYNC)
            continue_sync(op);
        else
            continue_rw(op);
    }
}

// 在单个条带上执行带版本条件的写删，必要时在操作前后分别同步。
void cluster_client_t::execute_cas(cluster_op_t *op, bool nosync)
{
    // 客户端可能在前置同步期间终止，重新进入时仍须检查。
    if (aborted)
    {
        // 条件请求未挂入普通队列，直接以取消状态通知调用方。
        op->retval = -ECANCELED;
        auto cb = std::move(op->callback);
        cb(op);
        return;
    }
    // 可能有未同步写且目标区间重叠时，首次尝试先同步旧数据。
    if ((!(op->flags & OP_IMMEDIATE_COMMIT) || enable_writeback) && !nosync &&
        wb->has_dirty(op->inode, op->offset, op->len))
    {
        // 通过普通同步队列等待本地写回和此前未提交的写。
        cluster_op_t *sync_op = new cluster_op_t;
        sync_op->opcode = OSD_OP_SYNC;
        sync_op->flags = 0;
        // 保存原条件操作，等前置同步给出结果后再决定是否发送。
        sync_op->callback = [this, op](cluster_op_t* sync_op)
        {
            // 前置同步失败时直接向条件操作的调用方转交错误。
            if (sync_op->retval != 0)
            {
                // 保留同步的实际返回值，不再尝试版本写。
                op->retval = sync_op->retval;
                auto cb = std::move(op->callback);
                cb(op);
            }
            else
                // 同步成功后跳过重复的脏区检查，继续同一笔条件操作。
                execute_cas(op, true);
            // 原请求已转交或结束，释放仅为前置同步创建的操作。
            delete sync_op;
        };
        // 进入内部队列以遵守密钥等待和前序写入约束。
        execute_internal(sync_op);
        return;
    }
    // 按当前池布局切分，先确定版本条件覆盖几个条带。
    if (!slice_rw(op))
    {
        // 池已消失或缺少有效 PG 时直接报告参数错误。
        op->retval = -EINVAL;
        auto cb = std::move(op->callback);
        cb(op);
        return;
    }
    // 一个版本条件无法覆盖多个独立条带，任何分片发出前就拒绝。
    if ((op->opcode == OSD_OP_WRITE || op->opcode == OSD_OP_DELETE) && op->version && op->parts.size() > 1)
    {
        // Atomic writes to multiple stripes are unsupported
        // 多条带条件写删以参数错误结束，不允许部分执行。
        op->retval = -EINVAL;
        auto cb = std::move(op->callback);
        cb(op);
        return;
    }
    // 条件操作只使用本次切分，不加入普通重切流程。
    op->needs_reslice = false;
    // 为唯一分片指定专用回调，绕过普通分片的自动重试逻辑。
    int res = try_send(op, 0, [this, op](osd_op_t *part)
    {
        // 应答到达时客户端若已终止，优先向上层报告取消。
        if (aborted)
        {
            op->retval = -ECANCELED;
            auto cb = std::move(op->callback);
            cb(op);
            return;
        }
        // 删除应答应为零，写应答必须返回本片完整字节数。
        int expected = part->req.hdr.opcode == OSD_OP_DELETE ? 0 : part->req.rw.len;
        // 先保留对端结果，再区分短写、断链和正常完成。
        op->retval = part->reply.hdr.retval;
        // 非负但与预期不符的结果按 I/O 错误上报。
        if (op->retval != expected && op->retval >= 0)
            op->retval = -EIO;
        // 断链时条件操作可能已在对端执行，以中断通知上层判断。
        op->retval = op->retval == -EPIPE ? -EINTR : op->retval;
        // 后置同步需要找到刚才执行条件写的节点连接。
        auto peer_it = msgr->osd_peers.find(op->parts[0].osd_num);
        // 条件操作失败直接交回错误，立即提交成功也无需再发同步。
        if (op->retval != expected || (op->flags & OP_IMMEDIATE_COMMIT))
        {
            auto cb = std::move(op->callback);
            cb(op);
        }
        // 非立即提交写已经应答，但原节点连接消失时无法继续确认同步。
        else if (peer_it == msgr->osd_peers.end())
        {
            // Care must be taken to make sure that the client doesn't reconnect to the OSD
            // before executing the previously completed operation callback (!)
            // 将无法确认的结果作为中断返回，避免客户端盲目重写。
            op->retval = -EINTR;
            auto cb = std::move(op->callback);
            cb(op);
        }
        else
        {
            // CAS writes have a built-in sync
            // 沿原目标节点的连接发送条件操作专属的同步请求。
            osd_client_t *cl = peer_it->second;
            // 复用已完成分片的网络操作，原写入结果留在父请求中。
            *part = (osd_op_t){
                .op_type = OSD_OP_OUT,
                .client_id = cl->client_id,
                .req = {
                    .hdr = {
                        .magic = SECONDARY_OSD_OP_MAGIC,
                        .opcode = OSD_OP_SYNC,
                    },
                },
                // 后置同步回调负责最后一次向上层通知条件操作结果。
                .callback = [op](osd_op_t *part)
                {
                    // 同步成功保留原写删结果，失败则用同步错误覆盖它。
                    if (part->reply.hdr.retval != 0)
                    {
                        op->retval = part->reply.hdr.retval;
                        // 后置同步断链同样按结果未能确认的中断处理。
                        op->retval = op->retval == -EPIPE ? -EINTR : op->retval;
                    }
                    // 此后调用方可释放父请求和其中复用的分片。
                    auto cb = std::move(op->callback);
                    cb(op);
                },
            };
            // 交给消息层发送，条件操作仍需等待同步回调。
            msgr->outbox_push(part);
        }
    });
    // 新建连接和目标离线都表示本轮没有交出条件操作。
    if (res == TRY_SEND_CONNECTING || res == TRY_SEND_OFFLINE)
    {
        // In theory, CAS writes could wait for the PG to come up, but it's easier to just fail it
        // 立即以中断结束，由调用方决定是否重新发起条件写删。
        op->retval = -EINTR;
        auto cb = std::move(op->callback);
        cb(op);
        return;
    }
}

// 校验请求并准备快照与密钥上下文，返回假时本轮不能继续入队。
bool cluster_client_t::check_rw(cluster_op_t *op)
{
    // 同步按已写入的节点执行，无需镜像范围或对齐检查。
    if (op->opcode == OSD_OP_SYNC)
    {
        return true;
    }
    // 使用当前访问层的池编号查找分片布局。
    pool_id_t pool_id = INODE_POOL(op->cur_inode);
    // 零池编号无法定位数据，直接回调参数错误。
    if (!pool_id)
    {
        op->retval = -EINVAL;
        auto cb = std::move(op->callback);
        cb(op);
        return false;
    }
    // 入口已通过初始加载检查，此处要求具体目标池也能映射到 PG。
    auto pool_it = st_cli->pool_config.find(pool_id);
    // 未知池或实际 PG 数为零都无法计算分片目标。
    if (pool_it == st_cli->pool_config.end() || pool_it->second.real_pg_count == 0)
    {
        // Pools are loaded, but this one is unknown
        // 以参数错误结束当前操作，不进入等待主节点的重试流程。
        op->retval = -EINVAL;
        auto cb = std::move(op->callback);
        cb(op);
        return false;
    }
    // Check alignment
    // 写和两种位图查询不允许零长度，所有非同步操作都须按位图粒度对齐。
    if (!op->len && (op->opcode == OSD_OP_READ_BITMAP || op->opcode == OSD_OP_READ_CHAIN_BITMAP || op->opcode == OSD_OP_WRITE) ||
        op->offset % pool_it->second.bitmap_granularity || op->len % pool_it->second.bitmap_granularity)
    {
        // 不合法的字节范围在分片和访问用户缓冲前拒绝。
        op->retval = -EINVAL;
        auto cb = std::move(op->callback);
        cb(op);
        return false;
    }
    // 只有池配置要求全部立即提交时才设置操作级标志。
    if (pool_it->second.immediate_commit == IMMEDIATE_ALL)
    {
        // 后续发送、缓存记账和同步依赖都据此区别提交模式。
        op->flags |= OP_IMMEDIATE_COMMIT;
    }
    // 多种检查共用同一次镜像缓存查询，空结果也记录为已查。
    bool searched = false;
    std::shared_ptr<inode_cache_t> icache;
    // 数据读写需要镜像的加密上下文，删除与位图请求不附带它。
    if (op->opcode == OSD_OP_READ || op->opcode == OSD_OP_WRITE)
    {
        if (!searched)
        {
            // 取原镜像的快照链、只读属性及密钥加载状态。
            icache = inode_cache_get(op->inode);
            searched = true;
        }
        // 普通读需要沿父层补洞，发现父链成环时拒绝继续。
        if (icache && icache->has_parent_loop && op->opcode == OSD_OP_READ)
        {
            // 将快照链配置异常直接反馈给读请求的调用方。
            op->retval = -EINVAL;
            auto cb = std::move(op->callback);
            cb(op);
            return false;
        }
        // 缓存里已有加密描述时，让请求持有其所属缓存项的生命周期。
        if (icache && icache->op_enc)
        {
            // Use shared_ptr aliasing to attach op_enc to the inode cache entry
            // 指针访问加密描述，引用计数则由整个镜像缓存项共享。
            op->enc = std::shared_ptr<osd_op_enc_t>(icache, icache->op_enc);
        }
        else
            // 当前镜像没有加密描述，清除先前尝试可能留下的引用。
            op->enc.reset();
    }
    else
        // 非数据读写操作不向消息层传递加密上下文。
        op->enc.reset();
    // 写删默认遵守镜像只读属性，显式忽略标志可以跳过这项检查。
    if ((op->opcode == OSD_OP_WRITE || op->opcode == OSD_OP_DELETE) && !(op->flags & OSD_OP_IGNORE_READONLY))
    {
        // 删除此前未走数据读写分支，在这里补查镜像属性。
        if (!searched)
        {
            icache = inode_cache_get(op->inode);
            searched = true;
        }
        // 只读镜像不能接受本次修改，回调只读文件系统错误。
        if (icache && icache->readonly)
        {
            op->retval = -EROFS;
            auto cb = std::move(op->callback);
            cb(op);
            return false;
        }
    }
    // 默认允许同池父层由服务端合并读取。
    op->deoptimise_snapshot = false;
    // 启用写回后，数据和位图读取都要考虑本地尚未发出的快照数据。
    if (enable_writeback && (op->opcode == OSD_OP_READ || op->opcode == OSD_OP_READ_BITMAP || op->opcode == OSD_OP_READ_CHAIN_BITMAP))
    {
        // 位图请求若尚未查询镜像信息，在此取得同池链。
        if (!searched)
        {
            icache = inode_cache_get(op->inode);
            searched = true;
        }
        // 只有已知镜像链时才逐层检查重叠的脏区间。
        if (icache)
        {
            // 链从当前镜像开始，逐层检查本次请求覆盖的字节范围。
            for (auto & parent: icache->chain)
            {
                // 同池任一层存在重叠脏数据时，服务端合并结果可能缺少本地修改。
                if (INODE_POOL(parent) == INODE_POOL(op->inode) && wb->has_dirty(parent, op->offset, op->len))
                {
                    // Deoptimise reads - we have dirty data for one of the parent layer(s).
                    // 改由客户端逐层处理，找到一处重叠即可停止检查。
                    op->deoptimise_snapshot = true;
                    break;
                }
            }
        }
    }
    // 镜像缓存还携带密钥获取状态，需区分拒绝访问和暂时等待。
    if (icache && icache->err_code)
    {
        // 权限错误直接结束请求，不继续等待加载。
        if (icache->err_code == EPERM)
        {
            op->retval = -EPERM;
            auto cb = std::move(op->callback);
            cb(op);
            return false;
        }
        // 密钥暂不可用时保留原请求，等待加载路径重新提交。
        else if (icache->err_code == EAGAIN)
        {
            // 此时未入主队列也未回调，后续同步要防止越过它。
            key_wait_ops.push_back(op);
            return false;
        }
    }
    return true;
}

// 将已构造的原始操作直接发往指定节点，绕过镜像分片和 PG 选路。
void cluster_client_t::execute_raw(osd_num_t osd_num, osd_op_t *op)
{
    // 检查指定 OSD 是否已有可以绑定请求的连接。
    auto peer_it = msgr->osd_peers.find(osd_num);
    // 已连接时直接填写出站方向和当前连接编号。
    if (peer_it != msgr->osd_peers.end())
    {
        op->op_type = OSD_OP_OUT;
        op->client_id = peer_it->second->client_id;
        // 发送结果由原始操作自带的回调接收。
        msgr->outbox_push(op);
    }
    else
    {
        // 尚未登记连接需求时才发起连接，避免同一节点重复拨号。
        if (msgr->wanted_peers.find(osd_num) == msgr->wanted_peers.end())
            msgr->connect_peer(osd_num, st_cli->peer_states[osd_num]);
        // 按节点编号暂存，连接建立后由 continue_raw_ops 取出。
        raw_ops.emplace(osd_num, op);
    }
}

// 推进普通读写、位图查询和删除，返回一表示已出队，零表示本轮未结束。
int cluster_client_t::continue_rw(cluster_op_t *op)
{
    // 终止期间不再发新分片，主队列由清理路径取消。
    if (aborted)
        return 0;
    // 状态零尚未切分，需要按当前镜像层和池布局建立分片。
    if (op->state == 0)
        goto resume_0;
    // 状态一保留已有分片，只尝试发送尚未交出的部分。
    else if (op->state == 1)
        goto resume_1;
    // 状态二等待在途回调收齐，再决定完成、重切或重发。
    else if (op->state == 2)
        goto resume_2;
resume_0:
    // Slice the operation into parts
    // 首次提交、切换父层和布局变化后的重切都从这里建立分片。
    if (!slice_rw(op))
    {
        // 切分时已找不到有效池布局，结束整笔请求。
        op->retval = -EINVAL;
        // 出队会通知上层，之后不可再访问该请求。
        erase_op(op);
        return 1;
    }
    // 新分片已按当前 PG 数计算，清除旧映射失效标记。
    op->needs_reslice = false;
resume_1:
    // Send unsent parts, if they're not subject to change
    // 先按等待应答处理，遇到暂时发不出的分片再退回发送状态。
    op->state = 2;
    // 等待发送期间映射已变化，停止向旧 PG 提交剩余分片。
    if (op->needs_reslice)
    {
        // 扫描旧分片，检查是否同时存在未发送部分和已有错误。
        for (int i = 0; i < op->parts.size(); i++)
        {
            // 只有整笔返回值已经非零时，未发送片才触发错误改写。
            if (!(op->parts[i].flags & PART_SENT) && op->retval)
            {
                // 将已有错误改为可恢复的断链错误，交给汇总路径重新切分。
                op->retval = -EPIPE;
            }
        }
        // 先等旧分片的在途引用释放，再判断是否需要重建。
        goto resume_2;
    }
    // Protect from try_send completing the operation immediately
    // 临时占用一个在途名额，防止发送中同步取消触发父请求提前销毁。
    op->inflight_count++;
    // 遍历本次切分的所有条带，一片暂不可发仍可尝试其余片。
    for (int i = 0; i < op->parts.size(); i++)
    {
        // 已投递或已由本地数据满足的分片都带有已发送标志。
        if (!(op->parts[i].flags & PART_SENT))
        {
            // 每次尝试都重新查当前 PG 主节点及其连接。
            int is_ok = try_send(op, i);
            // 未投递的分片没有网络完成回调，需要另外安排恢复。
            if (is_ok != TRY_SEND_OK)
            {
                // We'll need to retry again
                // 仅调用方指定等待期限时，离线才可能转成超时错误。
                if (op->flags & OSD_OP_WAIT_UP_TIMEOUT)
                {
                    // 本轮刚发起连接时清除原离线期限。
                    if (is_ok != TRY_SEND_OFFLINE)
                    {
                        // Reset "wait_up" timer
                        op->wait_up_until = {};
                    }
                    // 首次遇到离线且允许等待的秒数为零，立即结束本轮发送。
                    else if (!op->wait_up_until.tv_sec && !client_wait_up_timeout)
                    {
                        // Don't wait for the PG to come up at all and fail
                        // 标记当前片失败，先前已记录的整笔错误保持不变。
                        op->parts[i].flags |= PART_ERROR;
                        // 没有其他错误时才把整笔结果设为等待超时。
                        if (!op->retval)
                            op->retval = -ETIMEDOUT;
                        break;
                    }
                    // 整笔操作共用一个离线截止时间，首次等待时建立。
                    else if (!op->wait_up_until.tv_sec)
                    {
                        // Set "wait_up" timer
                        // 以实时时钟的当前值为起点，加上配置的等待秒数。
                        clock_gettime(CLOCK_REALTIME, &op->wait_up_until);
                        op->wait_up_until.tv_sec += client_wait_up_timeout;
                        // 将秒换算成毫秒，安排即使没有状态通知也能检查期限。
                        reset_retry_timer(client_wait_up_timeout*1000);
                    }
                    else
                    {
                        // Check if the timeout expired
                        timespec tv;
                        // 再次遇到离线时用同一时钟读取当前时间。
                        clock_gettime(CLOCK_REALTIME, &tv);
                        // 先比较秒再比较纳秒，严格晚于截止时间才判超时。
                        if (tv.tv_sec > op->wait_up_until.tv_sec ||
                            tv.tv_sec == op->wait_up_until.tv_sec &&
                            tv.tv_nsec > op->wait_up_until.tv_nsec)
                        {
                            // Fail
                            // 超时片不再继续投递，本轮还须等待其他在途分片。
                            op->parts[i].flags |= PART_ERROR;
                            // 保留已记录的其他错误，否则报告超时。
                            if (!op->retval)
                                op->retval = -ETIMEDOUT;
                            break;
                        }
                        // reset_retry_timer() keeps a shorter timer, which may have fired for another operation
                        // 按剩余时间重新登记检查，至少等待一毫秒。
                        reset_retry_timer(std::max(1l, (op->wait_up_until.tv_sec - tv.tv_sec)*1000 +
                            (op->wait_up_until.tv_nsec - tv.tv_nsec + 999999)/1000000));
                    }
                }
                // 已进入重发阶段的分片仍无法投递时，安排普通间隔后再试。
                if (op->parts[i].flags & PART_RETRY)
                {
                    // 退避记在父请求上，同一笔的剩余片共用该等待。
                    op->retry_after = client_retry_interval;
                    // 确保即使没有新的连接事件也能再次推进重发。
                    reset_retry_timer(client_retry_interval);
                }
                // 保存发送阶段，下次恢复时只检查尚未交出的分片。
                op->state = 1;
            }
        }
    }
    // 发送循环结束后释放临时名额，剩余计数才是真正在途的分片数。
    op->inflight_count--;
    // 仍有待发送片时保留当前布局，等待事件或定时器再次推进。
    if (op->state == 1)
    {
        // Some suboperations have to be resent
        return 0;
    }
resume_2:
    // 部分回调仍引用分片数组，不能提前清空或重建。
    if (op->inflight_count > 0)
    {
        // 最后一个分片回调或后续扫描将从汇总阶段恢复。
        op->state = 2;
        return 0;
    }
    // 全部片已成功时优先接受结果，即使期间收到过重切标记。
    if (op->done_count >= op->parts.size())
    {
        // Finished successfully
        // Even if the PG count has changed in meanwhile we treat it as success
        // because if some operations were invalid for the new PG count we'd get errors
        // 数据读与两种位图读都要合并本层实际返回的覆盖信息。
        if (op->opcode == OSD_OP_READ || op->opcode == OSD_OP_READ_BITMAP || op->opcode == OSD_OP_READ_CHAIN_BITMAP)
        {
            // Copy part bitmaps only after finishing all part reads
            // 等全部分片完成后再逐片合并，避免读取仍由消息层填充的位图。
            for (auto & part: op->parts)
                // 本地已满足的片没有有效网络位图，仅合并实际发送且成功的片。
                if ((part.flags & (PART_SENT|PART_DONE|PART_VALID)) == (PART_SENT|PART_DONE|PART_VALID))
                    // 将条带内的覆盖位折算到整笔请求的相对位置。
                    copy_part_bitmap(op, &part);
        }
        // 普通读和链位图读可继续访问父层，单层位图到此结束。
        if (op->opcode == OSD_OP_READ || op->opcode == OSD_OP_READ_CHAIN_BITMAP)
        {
            // 父编号为零表示当前层之后没有要访问的镜像。
            uint64_t next_inode = 0;
            // 重新查询当前层的链信息，以确定下一层和跨池边界。
            auto icache = inode_cache_get(op->cur_inode);
            if (icache)
            {
                // 父链成环会导致反复读取同一镜像，立即终止请求。
                if (icache->has_parent_loop)
                {
                    op->retval = -EINVAL;
                    // 已完成的部分数据不能作为整笔成功结果交付。
                    erase_op(op);
                    return 1;
                }
                // 需要考虑本地脏数据时，按同池链逐层补读。
                if (op->deoptimise_snapshot)
                {
                    // 第零项是当前镜像，存在第二项才有同池直接父层。
                    if (icache->chain.size() > 1)
                        next_inode = icache->chain[1];
                }
                else
                {
                    // 正常合并读由服务端处理同池链，客户端只接续跨池父层。
                    if (icache->other_pool_parent_id)
                        next_inode = icache->other_pool_parent_id;
                }
            }
            // 找到下一层时保留已读数据和汇总位图，重新建立分片。
            if (next_inode)
            {
                // Continue reading from the parent inode
                // 父镜像可能有独立的加密上下文。
                icache = inode_cache_get(next_inode);
                // 切换本轮路由所用的镜像编号，原请求编号保持不变。
                op->cur_inode = next_inode;
                // 共享父层缓存项的生命周期，缺少描述时清除上一层引用。
                op->enc = (icache && icache->op_enc ? std::shared_ptr<osd_op_enc_t>(icache, icache->op_enc) : nullptr);
                // 丢弃上一层分片及其完成数，汇总位图继续保留。
                op->parts.clear();
                op->done_count = 0;
                // 按父层所在池重新切分，请求范围仍使用原始字节坐标。
                goto resume_0;
            }
        }
        // 普通路径按原请求长度返回，不累加各分片的线上返回值。
        op->retval = op->len;
        // 位图接口交付的是有效位数，需要从字节长度换算。
        if (op->opcode == OSD_OP_READ_BITMAP || op->opcode == OSD_OP_READ_CHAIN_BITMAP)
        {
            // 即使最后读取了父层，也用最初请求的池粒度解释结果。
            auto pool_it = st_cli->pool_config.find(INODE_POOL(op->inode));
            // 原池已消失时无法确定返回位数，改报参数错误。
            if (pool_it == st_cli->pool_config.end())
            {
                op->retval = -EINVAL;
            }
            else
            {
                auto & pool_cfg = pool_it->second;
                // 每个位覆盖一个位图粒度，返回值不包含字节填充位。
                op->retval = op->len / pool_cfg.bitmap_granularity;
            }
        }
        // 带刷新代次的非立即提交写已全部应答，可以转入等待同步状态。
        if (op->flush_id && !(op->flags & OP_IMMEDIATE_COMMIT))
        {
            // 只推进仍属于本代次的缓存区间，避免覆盖后来的写。
            wb->mark_flush_written(op->inode, op->offset, op->len, op->flush_id);
        }
        // 整笔请求出队并回调，非立即提交数据仍可能需要后续同步。
        erase_op(op);
        return 1;
    }
    // 普通请求遇到不可恢复错误才结束，内部刷新跳过此判断，EIO 与空间不足分别受配置控制。
    else if (op->retval != 0 && op->opcode != OSD_OP_SYNC && !(op->flags & OP_FLUSH_BUFFER) &&
        op->retval != -EPIPE && op->retval != -EAGAIN &&
        (op->retval != -EIO || !client_eio_retry_interval) &&
        (op->retval != -ENOSPC || !client_retry_enospc))
    {
        // Fatal error (neither -EPIPE, -EAGAIN, -EIO nor -ENOSPC)
        // 保留已汇总的错误回调上层，成功分片不会在此撤销。
        erase_op(op);
        return 1;
    }
    else
    {
        // Non-fatal error - clear the error and retry
        // 开始下一轮尝试前清除旧错误，重新汇总本轮应答。
        op->retval = 0;
        // 映射已失效时旧分片的成功计数不能直接复用。
        if (op->needs_reslice)
        {
            // 在途引用已清空，释放整组旧片并从零统计新布局。
            op->parts.clear();
            op->done_count = 0;
            // 按最新实际 PG 数重新分配整笔请求。
            goto resume_0;
        }
        else
        {
            // 布局未变时逐片筛出尚未成功的部分。
            for (int i = 0; i < op->parts.size(); i++)
            {
                // 已成功或本地满足的分片保留原标志和完成数。
                if (!(op->parts[i].flags & PART_DONE))
                {
                    // 用重试标志替换旧发送和错误标志，使本片可再次投递。
                    op->parts[i].flags = PART_RETRY;
                }
            }
            // 复用原来的分片范围和用户缓冲视图重新选路。
            goto resume_1;
        }
    }
    return 0;
}

// 沿用户缓冲游标消费指定字节，按跳过模式引用数据、丢弃回包或仅移动游标。
static void add_iov(int size, int skip, cluster_op_t *op, int &iov_idx, size_t &iov_pos, osd_op_buf_list_t &iov)
{
    // 剩余量以字节计，一个分片可能跨越多个用户缓冲。
    int left = size;
    // 逐段消费，直到本次范围用完或用户提供的向量耗尽。
    while (left > 0 && iov_idx < op->iov.count)
    {
        // 从当前向量长度扣除前面分片已占用的字节。
        int cur_left = op->iov.buf[iov_idx].iov_len - iov_pos;
        // 当前向量不足以覆盖剩余请求时先消费它的整个尾部。
        if (cur_left < left)
        {
            // 模式零直接引用用户数据，其余模式仅推进输入游标。
            if (skip == 0)
            {
                // 分片向量指向原缓冲的未消费部分，无需复制字节内容。
                iov.push_back((uint8_t*)op->iov.buf[iov_idx].iov_base + iov_pos, cur_left);
            }
            // 扣除本段后从下一向量的首字节继续。
            left -= cur_left;
            iov_pos = 0;
            iov_idx++;
        }
        else
        {
            // 当前向量足够时，只把本次需要的前缀交给正常传输。
            if (skip == 0)
            {
                iov.push_back((uint8_t*)op->iov.buf[iov_idx].iov_base + iov_pos, left);
            }
            // 将游标停在本段结束处，供下一片从同一向量继续。
            iov_pos += left;
            left = 0;
        }
    }
    // 用户缓冲总长度必须覆盖所有消费和跳过的字节。
    assert(left == 0);
    // 模式一保留网络范围中的空洞，模式二已裁掉范围，无需占位。
    if (skip == 1)
    {
        // data read into a NULL buffer will be discarded by messenger
        // 空地址占位让消息层丢弃对应数据，保护已经从上层读取的内容。
        iov.push_back(NULL, size);
    }
}

// 按当前池的逻辑条带切开请求，为每片建立 PG 映射、字节范围和缓冲视图。
bool cluster_client_t::slice_rw(cluster_op_t *op)
{
    // Slice the request into individual object stripe requests
    // Primary OSDs still operate individual stripes, but their size is multiplied by PG minsize in case of EC
    // 父层可能位于另一个池，每次切分都重新查当前镜像的布局。
    auto pool_it = st_cli->pool_config.find(INODE_POOL(op->cur_inode));
    // 池不存在或没有生效的 PG 时无法计算目标编号。
    if (pool_it == st_cli->pool_config.end() ||
        !pool_it->second.real_pg_count)
    {
        // 交给普通或条件请求入口分别执行错误回调。
        return false;
    }
    auto & pool_cfg = pool_it->second;
    // 复制池每条带只有一份逻辑数据，纠删码池只计算非校验块。
    uint32_t pg_data_size = (pool_cfg.scheme == POOL_SCHEME_REPLICATED ? 1 : pool_cfg.pg_size-pool_cfg.parity_chunks);
    // 单块字节数乘数据块数得到客户端一次可交给主节点的条带宽度。
    uint64_t pg_block_size = pool_cfg.data_block_size * pg_data_size;
    // 起始偏移向下取整到覆盖首字节的条带起点。
    uint64_t first_stripe = (op->offset / pg_block_size) * pg_block_size;
    // 用最后一个包含的字节定位末条带，零长度请求仍保留首条带。
    uint64_t last_stripe = op->len > 0 ? ((op->offset + op->len - 1) / pg_block_size) * pg_block_size : first_stripe;
    // 本轮重新汇总结果，先清除之前的返回值。
    op->retval = 0;
    // 首末条带都要计入，每个逻辑条带对应一个分片。
    op->parts.resize((last_stripe - first_stripe) / pg_block_size + 1);
    // 只有读路径需要汇总位图和各条带独立的应答空间。
    if (op->opcode == OSD_OP_READ || op->opcode == OSD_OP_READ_BITMAP || op->opcode == OSD_OP_READ_CHAIN_BITMAP)
    {
        // Allocate memory for the bitmap
        // 每个位覆盖一个粒度，汇总区按完整字节向上取整。
        unsigned object_bitmap_size = ((op->len / pool_cfg.bitmap_granularity + 7) / 8);
        // 短请求也给汇总位图至少预留八字节。
        object_bitmap_size = (object_bitmap_size < 8 ? 8 : object_bitmap_size);
        // 汇总区之后为各分片的数据块位图及可选加密链信息预留空间。
        unsigned bitmap_mem = object_bitmap_size +
            op->parts.size() * pg_data_size *
            (pool_cfg.data_block_size / pool_cfg.bitmap_granularity / 8
            // read chain_info - max 4 bytes per block
            + (op->enc ? osd_op_rw_t::chain_info_bytes(op->enc->chain_size)*op->len/pool_cfg.bitmap_granularity : 0));
        // 首次读取或新布局需要更多空间时再扩充分配。
        if (!op->bitmap_buf || op->bitmap_buf_size < bitmap_mem)
        {
            // 扩容保留旧的汇总位，父层补读仍能识别已覆盖区间。
            op->bitmap_buf = realloc_or_die(op->bitmap_buf, bitmap_mem);
            // 分片应答区紧跟汇总位图，后续按分片下标寻址。
            op->part_bitmaps = (uint8_t*)op->bitmap_buf + object_bitmap_size;
            // 仅清零新增空间，防止未写入的位被误判为已有数据。
            memset((uint8_t*)op->bitmap_buf+op->bitmap_buf_size, 0, bitmap_mem-op->bitmap_buf_size);
            // 记录分配容量，下一次切分可判断是否能复用。
            op->bitmap_buf_size = bitmap_mem;
        }
    }
    // 用户向量下标和段内字节偏移跨条带连续推进。
    int iov_idx = 0;
    size_t iov_pos = 0;
    // 分片下标从覆盖请求起点的条带开始计数。
    int i = 0;
    // We also have to return reads from CACHE_REPEATING buffers - they are not
    // guaranteed to be present on target OSDs at the moment of repeating
    // And we're also free to return data from other cached buffers just
    // because it's faster
    // 先从当前层缓存补数据和覆盖位，重放中的内容可能尚未到达目标。
    bool dirty_copied = wb->read_from_cache(op, pool_cfg.bitmap_granularity);
    // 每次前进一个逻辑条带，直到处理完包含末字节的条带。
    for (uint64_t stripe = first_stripe; stripe <= last_stripe; stripe += pg_block_size)
    {
        // 条带起点按映射步长分组，再对实际 PG 数取余并转换为从一开始的编号。
        pg_num_t pg_num = (stripe/pool_cfg.pg_stripe_size) % pool_cfg.real_pg_count + 1; // like map_to_pg()
        // 分片起点取请求起点与条带起点中较晚的字节位置。
        uint64_t begin = (op->offset < stripe ? stripe : op->offset);
        // 分片右端取两个结束位置的较小值，右端字节本身不包含在内。
        uint64_t end = (op->offset + op->len) > (stripe + pg_block_size)
            ? (stripe + pg_block_size) : (op->offset + op->len);
        // 清除复用分片上旧的缓冲视图和发送状态。
        op->parts[i].iov.reset();
        op->parts[i].flags = 0;
        // 补读非链位图的父层或普通读已命中缓存时，需要保护已有数据。
        if (op->opcode != OSD_OP_READ_CHAIN_BITMAP && op->cur_inode != op->inode || op->opcode == OSD_OP_READ && dirty_copied)
        {
            // Read remaining parts from upper layers
            // prev 记录连续区间起点，cur 按位图粒度向右扫描。
            uint64_t prev = begin, cur = begin;
            // 初始按可跳过处理，便于裁掉开头已经覆盖的区间。
            bool skip_prev = true;
            // 逐个粒度判断当前字节段是否还需要向本层读取。
            while (cur < end)
            {
                // 汇总位图从原请求起点计位，不能使用条带内偏移。
                unsigned bmp_loc = (cur - op->offset)/pool_cfg.bitmap_granularity;
                // 已置位表示缓存或前一层已提供这段数据。
                bool skip = (((*((uint8_t*)op->bitmap_buf + bmp_loc/8)) >> (bmp_loc%8)) & 0x1);
                // 覆盖状态发生变化时，提交前一段连续的相同状态区间。
                if (skip_prev != skip)
                {
                    // 起点就发生状态切换时没有实际字节需要消费。
                    if (cur > prev)
                    {
                        // 已覆盖的首段可以直接从网络读取范围中裁掉。
                        if (prev == begin && skip_prev)
                        {
                            // 将线上起点推到首个仍缺数据的字节。
                            begin = cur;
                            // Just advance iov_idx & iov_pos
                            // 仅移动用户缓冲游标，裁掉的前缀不会收到网络数据。
                            add_iov(cur-prev, 2, op, iov_idx, iov_pos, op->parts[i].iov);
                        }
                        else
                            // 中间已覆盖段留丢弃占位，缺失段直接指向用户缓冲。
                            add_iov(cur-prev, skip_prev ? 1 : 0, op, iov_idx, iov_pos, op->parts[i].iov);
                    }
                    // 记下新区间的覆盖状态与起点，供下一次切换时使用。
                    skip_prev = skip;
                    prev = cur;
                }
                // 每个位对应一段固定粒度的字节。
                cur += pool_cfg.bitmap_granularity;
            }
            // 扫描结束后还应有最后一段等待处理。
            assert(cur > prev);
            // 已覆盖的尾段也能从线上范围中直接裁掉。
            if (skip_prev)
            {
                // Just advance iov_idx & iov_pos
                // 消费用户缓冲中的尾段位置，不为它添加网络占位。
                add_iov(end-prev, 2, op, iov_idx, iov_pos, op->parts[i].iov);
                // 将网络读取终点缩回最后一段的起点。
                end = prev;
            }
            else
                // 末段尚未覆盖，将剩余范围接入分片的接收向量。
                add_iov(cur-prev, skip_prev ? 1 : 0, op, iov_idx, iov_pos, op->parts[i].iov);
            // 首尾裁剪后为空，整片已经由已有数据满足。
            if (end == begin)
            {
                // 本地完成也计入整笔完成数，避免等待不存在的网络回调。
                op->done_count++;
                // 标成已发送且完成，但不设有效应答位，汇总时不会引用网络位图。
                op->parts[i].flags = PART_SENT|PART_DONE;
            }
        }
        // 常规数据读写需要用户向量，位图查询和删除无需数据载荷。
        else if (op->opcode != OSD_OP_READ_BITMAP && op->opcode != OSD_OP_READ_CHAIN_BITMAP && op->opcode != OSD_OP_DELETE)
        {
            // 将本条带与请求相交的全部字节映射到原始向量。
            add_iov(end-begin, 0, op, iov_idx, iov_pos, op->parts[i].iov);
        }
        // 回调通过父指针找到整笔请求的计数和最终结果。
        op->parts[i].parent = op;
        // 线上使用镜像内的绝对字节偏移，保留本次裁剪后的起点。
        op->parts[i].offset = begin;
        // 位图查询和删除发送零数据长度，普通读写发送交集字节数。
        op->parts[i].len = op->opcode == OSD_OP_READ_BITMAP || op->opcode == OSD_OP_READ_CHAIN_BITMAP ||
            op->opcode == OSD_OP_DELETE ? 0 : (uint32_t)(end - begin);
        // 固定本轮分片的 PG 编号，具体目标节点到发送时再查。
        op->parts[i].pg_num = pg_num;
        // 零表示本片尚未选定 OSD，重切时不能沿用旧目标。
        op->parts[i].osd_num = 0;
        i++;
    }
    return true;
}

// 为指定分片重新选路并尝试投递，返回值只描述本轮发送状态。
int cluster_client_t::try_send(cluster_op_t *op, int i, std::function<void(osd_op_t *op_part)> cb)
{
    // 首个实际发送尝试按需启动消息层。
    if (!msgr_initialized)
    {
        init_msgr();
    }
    // 分片对象内嵌网络操作，回调结束前父请求必须保留该数组。
    auto part = &op->parts[i];
    // 切分到发送之间池配置可能变化，按当前镜像层重新查询。
    auto pool_it = st_cli->pool_config.find(INODE_POOL(op->cur_inode));
    // 目标池已不可见时本轮无路由，交给调用方决定等待或返回中断。
    if (pool_it == st_cli->pool_config.end())
    {
        return TRY_SEND_OFFLINE;
    }
    auto & pool_cfg = pool_it->second;
    // 从当前池的 PG 表取得分片对应的实时状态。
    auto pg_it = pool_cfg.pg_config.find(part->pg_num);
    // 仅当 PG 存在、未暂停、有当前主节点且处于活跃状态时允许发送。
    if (pg_it != pool_cfg.pg_config.end() &&
        !pg_it->second.pause && pg_it->second.cur_primary &&
        (pg_it->second.cur_state & PG_ACTIVE))
    {
        // 默认把请求交给当前主节点，写删始终沿用此目标。
        osd_num_t primary_osd = pg_it->second.cur_primary;
        // 仅复制池的读可改选副本，状态还须恰为活跃或活跃且有离线残留。
        if (pool_cfg.local_reads != POOL_LOCAL_READ_PRIMARY &&
            pool_cfg.scheme == POOL_SCHEME_REPLICATED &&
            (op->opcode == OSD_OP_READ || op->opcode == OSD_OP_READ_BITMAP || op->opcode == OSD_OP_READ_CHAIN_BITMAP) &&
            (pg_it->second.cur_state == PG_ACTIVE || pg_it->second.cur_state == (PG_ACTIVE|PG_LEFT_ON_DEAD)))
        {
            // 在目标集合中按池策略选择最近副本或随机可见副本。
            osd_num_t nearest_osd = pool_cfg.local_reads == POOL_LOCAL_READ_NEAREST
                ? select_nearest_osd(pg_it->second.target_set)
                : select_random_osd(pg_it->second.target_set);
            // 没有可选副本时保留原主节点。
            if (nearest_osd)
                primary_osd = nearest_osd;
        }
        // 保存实际目标，成功写入后用它登记同步和断线重放范围。
        part->osd_num = primary_osd;
        // 目标状态可见仍可能没有连接，需要再次查消息层的连接表。
        auto peer_it = msgr->osd_peers.find(primary_osd);
        // 已有连接时才能构造绑定到当前连接编号的出站操作。
        if (peer_it != msgr->osd_peers.end())
        {
            osd_client_t *cl = peer_it->second;
            // 标明已向网络投递并具备应答存储，成功标志由回调追加。
            part->flags |= PART_SENT|PART_VALID;
            // 在进入可能同步取消请求的消息层前先登记在途引用。
            op->inflight_count++;
            // 按逻辑数据块数计算整条带的位图跨度，校验块不占用户位图。
            uint32_t pg_data_size = (pool_cfg.scheme == POOL_SCHEME_REPLICATED ? 1 : pool_cfg.pg_size-pool_cfg.parity_chunks);
            // 每片位图区包含完整条带的覆盖位，加密读还需容纳各粒度的链信息。
            uint64_t pg_bitmap_size = pg_data_size * (pool_cfg.data_block_size / pool_cfg.bitmap_granularity / 8
                // read chain_info - max 4 bytes per block
                + (op->opcode == OSD_OP_READ && op->enc
                    ? osd_op_rw_t::chain_info_bytes(op->enc->chain_size)*pool_cfg.data_block_size/pool_cfg.bitmap_granularity
                    : 0));
            // 默认不携带镜像元数据修订号。
            uint64_t meta_rev = 0;
            // 单层位图、删除和客户端逐层读取不使用此处的元数据修订号。
            if (op->opcode != OSD_OP_READ_BITMAP && op->opcode != OSD_OP_DELETE && !op->deoptimise_snapshot)
            {
                // 从当前镜像层取得状态服务记录的修订号。
                auto ino_it = st_cli->inode_config.find(op->cur_inode);
                // 找不到镜像配置时保留零值。
                if (ino_it != st_cli->inode_config.end())
                    meta_rev = ino_it->second.mod_revision;
            }
            // 每次重发都重建内嵌网络操作，使用最新连接和当前层参数。
            part->op = (osd_op_t){
                .op_type = OSD_OP_OUT,
                // 消息层按连接编号登记请求并匹配之后的应答。
                .client_id = cl->client_id,
                .req = { .rw = {
                    .header = {
                        .magic = SECONDARY_OSD_OP_MAGIC,
                        // 两种客户端位图查询在线上都编码成零长度读取。
                        .opcode = op->opcode == OSD_OP_READ_BITMAP || op->opcode == OSD_OP_READ_CHAIN_BITMAP ? OSD_OP_READ : op->opcode,
                    },
                    // 路由和报文都使用当前镜像层，补读时可能已切到父镜像。
                    .inode = op->cur_inode,
                    // 发送裁剪后的绝对字节偏移和本片数据长度。
                    .offset = part->offset,
                    .len = part->len,
                    // 加密合并读要求返回来源层信息，逐层读取时无需该标志。
                    .flags = op->opcode == OSD_OP_READ && op->enc && !op->deoptimise_snapshot ? OSD_OP_RETURN_CHAIN : 0,
                    // 元数据修订号与下方对象写入版本分别传递。
                    .meta_revision = meta_rev,
                    // 只有写和删除携带调用方的版本条件，读取固定传零。
                    .version = op->opcode == OSD_OP_WRITE || op->opcode == OSD_OP_DELETE ? op->version : 0,
                } },
                // 读分片按下标取得独立位图区，允许各片乱序返回。
                .bitmap = (op->opcode == OSD_OP_READ || op->opcode == OSD_OP_READ_BITMAP || op->opcode == OSD_OP_READ_CHAIN_BITMAP
                    ? (uint8_t*)op->part_bitmaps + pg_bitmap_size*i : NULL),
                // 告知消息层本片可接收的位图字节数，非读请求为零。
                .bitmap_len = (unsigned)(op->opcode == OSD_OP_READ || op->opcode == OSD_OP_READ_BITMAP || op->opcode == OSD_OP_READ_CHAIN_BITMAP
                    ? pg_bitmap_size : 0),
                // 与父请求共享当前层的加密上下文。
                .enc = op->enc,
                // 条件操作使用传入的回调，普通操作走统一分片汇总。
                .callback = cb ? cb : [this, part](osd_op_t *op_part)
                {
                    // 应答或取消均通过分片指针回到父请求。
                    handle_op_part(part);
                },
            };
            // 将切分时建立的用户缓冲视图附到本次网络操作。
            part->op.iov = part->iov;
            // 交给消息层排队，连接已失效时这里也可能当场触发取消回调。
            msgr->outbox_push(&part->op);
            // 此状态只表示已交给消息层，分片成败仍由应答决定。
            return TRY_SEND_OK;
        }
        // 尚未连接且不在待连接表时，才主动发起一次连接。
        else if (msgr->wanted_peers.find(primary_osd) == msgr->wanted_peers.end())
        {
            // 使用状态表中的地址请求建连，当前分片仍未发送。
            msgr->connect_peer(primary_osd, st_cli->peer_states[primary_osd]);
            // 只有本轮新发起连接才返回连接中。
            return TRY_SEND_CONNECTING;
        }
    }
    // PG 不可用或目标已在等待连接但尚未接通时都返回离线。
    return TRY_SEND_OFFLINE;
}

// 对本批仍连接的脏节点分别同步，收齐应答后提交或恢复缓存状态。
int cluster_client_t::continue_sync(cluster_op_t *op)
{
    // 客户端已终止时不再发起新的同步操作。
    if (aborted)
        return 0;
    // 已发出同步的请求直接检查本批应答，不重复截取脏节点。
    if (op->state == 1)
        goto resume_1;
    // 开始本批时没有需同步的节点，可以立即完成。
    if (!dirty_osds.size())
    {
        // Sync is not required in the immediate_commit mode or if there are no dirty_osds
        // 空同步返回零，并通过出队路径释放等待它的后续写。
        op->retval = 0;
        erase_op(op);
        return 1;
    }
    // Check that all OSD connections are still alive
    // 发同步前逐个核对现有连接，后面的发送函数会直接按编号取连接。
    for (auto do_it = dirty_osds.begin(); do_it != dirty_osds.end(); )
    {
        osd_num_t sync_osd = *do_it;
        // 脏节点记录可能早于最近一次连接断开。
        auto peer_it = msgr->osd_peers.find(sync_osd);
        // 已断开的节点从本轮目标中移除，受影响数据由断线重放路径处理。
        if (peer_it == msgr->osd_peers.end())
            // 删除当前位置前推进游标，以便继续检查剩余节点。
            dirty_osds.erase(do_it++);
        else
            do_it++;
    }
    // Post sync to affected OSDs
    // 将已写入的缓存区间从待同步状态转为本批正在同步。
    wb->fsync_start();
    // 每个仍连接的脏节点分配一个同步分片，多个写可共用一次同步。
    op->parts.resize(dirty_osds.size());
    // 清空本轮汇总错误，后续按各节点应答重新计算。
    op->retval = 0;
    {
        int i = 0;
        // 遍历本批节点集合，每台 OSD 只发送一次同步。
        for (auto sync_osd: dirty_osds)
        {
            // 保存父请求和目标编号，失败时依靠这些记录恢复脏节点集合。
            op->parts[i] = {
                .parent = op,
                .osd_num = sync_osd,
                .flags = 0,
            };
            // 递交该节点的同步并增加父请求在途计数。
            send_sync(op, &op->parts[i]);
            i++;
        }
    }
    // 本批目标已转存到分片数组，清空集合以接收之后的新写入记录。
    dirty_osds.clear();
resume_1:
    // 只要仍有节点未回调，就不能释放或回退整批缓存。
    if (op->inflight_count > 0)
    {
        // 标记为等待应答，恢复时跳过重新发送阶段。
        op->state = 1;
        return 0;
    }
    // 任一节点失败都需要恢复本批同步前的脏数据记录。
    if (op->retval != 0)
    {
        // 将本批全部目标放回集合，包括已经成功应答的节点。
        for (int i = 0; i < op->parts.size(); i++)
            dirty_osds.insert(op->parts[i].osd_num);
        // 将仍处于同步中的缓存区间退回已写入、待同步状态。
        wb->fsync_error();
        // 同步对这四种错误统一复位，是否已有退避定时器由分片回调决定。
        if (op->retval == -EPIPE || op->retval == -EAGAIN || op->retval == -EIO || op->retval == -ENOSPC)
        {
            // Retry later
            // 清空本轮节点快照，下轮从恢复后的脏节点集合重新取目标。
            op->parts.clear();
            // 重置汇总错误和完成计数，不把本轮部分成功带到下一轮。
            op->retval = 0;
            op->inflight_count = 0;
            op->done_count = 0;
            // 回到首次发送阶段，保留队列位置等待后续推进。
            op->state = 0;
            return 0;
        }
    }
    else
    {
        // 本批同步成功，释放仍属于本批同步状态的缓存数据。
        wb->fsync_ok();
    }
    // 成功或不可重试的同步错误都在这里出队并通知调用者。
    erase_op(op);
    return 1;
}

// 向已检查过连接的单个脏节点发送同步，并接入统一分片回调。
void cluster_client_t::send_sync(cluster_op_t *op, cluster_op_part_t *part)
{
    // 目标由同步准备阶段筛选，此处直接按节点编号取得连接。
    osd_client_t *cl = msgr->osd_peers.at(part->osd_num);
    // 记录本片已投递，在提交到网络层前先增加整笔在途数。
    part->flags |= PART_SENT;
    op->inflight_count++;
    // 同步只需连接和操作头，不携带镜像区间及用户数据。
    part->op = (osd_op_t){
        .op_type = OSD_OP_OUT,
        .client_id = cl->client_id,
        .req = {
            .hdr = {
                .magic = SECONDARY_OSD_OP_MAGIC,
                .opcode = OSD_OP_SYNC,
            },
        },
        // 节点应答和连接取消都通过同一分片入口汇总。
        .callback = [this, part](osd_op_t *op_part)
        {
            // 由父请求的在途计数决定何时可以结束本批同步。
            handle_op_part(part);
        },
    };
    // 将同步交给消息层，缓存释放要等整批应答成功。
    msgr->outbox_push(&part->op);
}

// 将按字节对齐的覆盖位并入结果，保留此前各层已经置起的位。
static inline void mem_or(void *res, const void *r2, unsigned int len)
{
    unsigned int i;
    // 长度以字节计，逐字节合并两段位图。
    for (i = 0; i < len; ++i)
    {
        // Hope the compiler vectorizes this
        ((uint8_t*)res)[i] = ((uint8_t*)res)[i] | ((uint8_t*)r2)[i];
    }
}

// 汇总单片应答，记录可重放的写入目标，并在整笔具备条件时恢复状态机。
void cluster_client_t::handle_op_part(cluster_op_part_t *part)
{
    // 多个网络操作通过父指针共享返回值、退避时间和完成计数。
    cluster_op_t *op = part->parent;
    // 同步期望零，其他请求按线上数据长度判断，删除和位图读的长度也为零。
    int expected = part->op.req.hdr.opcode == OSD_OP_SYNC ? 0 : part->op.req.rw.len;
    // 返回值不等于预期就进入失败路径，包括未达到请求长度的应答。
    if (part->op.reply.hdr.retval != expected)
    {
        // Operation failed, retry
        // 失败片保留错误标志，不增加成功计数。
        part->flags |= PART_ERROR;
        // 仅用优先级更高的结果覆盖父请求错误，避免后到的低优先级错误掩盖它。
        if (ERR_PRIO(part->op.reply.hdr.retval) > ERR_PRIO(op->retval))
            op->retval = part->op.reply.hdr.retval;
        // 先记下待关闭的连接，等退避状态设置完毕再执行断开。
        uint64_t stop_client_id = 0;
        // 依据整笔汇总错误决定是否断开，中断、I/O、空间、权限和暂不可用错误保留连接。
        if (op->retval != -EINTR && op->retval != -EIO && op->retval != -ENOSPC && op->retval != -EPERM && op->retval != -EAGAIN)
        {
            // 保存本片实际使用的连接编号，避免按节点误关其他连接。
            stop_client_id = part->op.client_id;
            if (op->retval != -EPIPE || log_level > 0)
            {
                fprintf(
                    stderr, "%s operation failed on OSD %ju: retval=%jd (expected %d), dropping connection\n",
                    osd_op_names[part->op.req.hdr.opcode], part->osd_num, part->op.reply.hdr.retval, expected
                );
            }
        }
        else if (log_level > 0)
        {
            fprintf(
                stderr, "%s operation failed on OSD %ju: retval=%jd (expected %d)\n",
                osd_op_names[part->op.req.hdr.opcode], part->osd_num, part->op.reply.hdr.retval, expected
            );
        }
        // All next things like timer, continue_sync/rw and stop_client may affect the operation again
        // So do all these things after modifying operation state, otherwise we may hit reenterability bugs
        // FIXME postpone such things to set_immediate here to avoid bugs
        // Set op->retry_after to retry operation after a short pause (not immediately)
        // 本笔尚未退避时才设置等待，断链和暂不可用总可重试，另两类受配置控制。
        if (!op->retry_after && (op->retval == -EPIPE || op->retval == -EAGAIN ||
            op->retval == -EIO && client_eio_retry_interval ||
            op->retval == -ENOSPC && client_retry_enospc))
        {
            // 断链和暂不可用采用普通毫秒间隔，I/O 与空间不足采用较慢的配置。
            op->retry_after = op->retval != -EPIPE && op->retval != -EAGAIN ? client_eio_retry_interval : client_retry_interval;
        }
        // 交给共享定时器安排唤醒，零间隔不会新建事件。
        reset_retry_timer(op->retry_after);
        // 仅对前面判定需要丢弃的连接执行关闭。
        if (stop_client_id)
        {
            // 断开可能同步取消同一连接上的其他分片并触发缓存重放。
            msgr->stop_client(stop_client_id);
        }
        // 关闭连接引发的嵌套回调返回后，再释放当前失败片的在途名额。
        op->inflight_count--;
        // 所有在途引用已释放且没有退避时才能立即汇总失败结果。
        if (op->inflight_count == 0 && !op->retry_after)
        {
            // 同步失败恢复整批脏节点，普通读写则判断终止、重切或重发。
            if (op->opcode == OSD_OP_SYNC)
                continue_sync(op);
            else
                continue_rw(op);
        }
    }
    else
    {
        // OK
        // 成功应答先释放本片的在途名额。
        op->inflight_count--;
        // 非立即提交的写删即使只有一片成功，也要记录这片的目标。
        if ((op->opcode == OSD_OP_WRITE || op->opcode == OSD_OP_DELETE) && !(op->flags & OP_IMMEDIATE_COMMIT))
        {
            // 按线上字节范围和刷新代次登记已写入节点，供断线时定位重放数据。
            wb->mark_flush_written_to(op->inode, part->op.req.rw.offset, part->op.req.rw.len, op->flush_id, part->osd_num);
            // 将目标加入待同步集合，同一节点的多个成功片只需一个集合项。
            dirty_osds.insert(part->osd_num);
        }
        // 成功片保留完成标志，布局未变时重试会跳过它。
        part->flags |= PART_DONE;
        // 整笔是否成功取决于完成数覆盖全部分片。
        op->done_count++;
        // 只有原始镜像层的读取结果可以更新返回版本，父层补读不能覆盖它。
        if ((op->opcode == OSD_OP_READ || op->opcode == OSD_OP_READ_BITMAP || op->opcode == OSD_OP_READ_CHAIN_BITMAP)
            && op->inode == op->cur_inode)
        {
            // Read only returns the version of the uppermost layer
            // 单条带返回对象版本，多个条带没有可代表整笔的统一版本。
            op->version = op->parts.size() == 1 ? part->op.reply.rw.version : 0;
        }
        // 普通写删也只在单片操作中向上层提供对象版本。
        else if (op->opcode == OSD_OP_WRITE || op->opcode == OSD_OP_DELETE)
        {
            op->version = op->parts.size() == 1 ? part->op.reply.rw.version : 0;
        }
        // 最后一片成功时仍要尊重其他失败片已经设置的退避。
        if (op->inflight_count == 0 && !op->retry_after)
        {
            // 同步检查本批节点结果，其他请求检查分片覆盖和快照后续层。
            if (op->opcode == OSD_OP_SYNC)
                continue_sync(op);
            else
                continue_rw(op);
        }
    }
}

// 将条带位图中落入本次请求的部分并入汇总位图，保留已有覆盖位。
void cluster_client_t::copy_part_bitmap(cluster_op_t *op, cluster_op_part_t *part)
{
    // Copy (OR) bitmap
    // 使用返回该分片的当前层布局解释条带内位偏移。
    auto pool_it = st_cli->pool_config.find(INODE_POOL(op->cur_inode));
    // 池已不可见时缺少位图粒度，跳过本片合并。
    if (pool_it == st_cli->pool_config.end())
    {
        return;
    }
    auto & pool_cfg = pool_it->second;
    // 按复制或纠删码数据块数还原逻辑条带的字节宽度。
    uint32_t pg_block_size = pool_cfg.data_block_size * (
        pool_cfg.scheme == POOL_SCHEME_REPLICATED ? 1 : pool_cfg.pg_size-pool_cfg.parity_chunks
    );
    // 目标位从原请求起点算起，使用实际发出的分片偏移。
    uint32_t object_offset = (part->op.req.rw.offset - op->offset) / pool_cfg.bitmap_granularity;
    // 源位从条带起点算起，对条带字节宽度取余后换算为位。
    uint32_t part_offset = (part->op.req.rw.offset % pg_block_size) / pool_cfg.bitmap_granularity;
    // 整笔请求可容纳的有效位数由字节长度和位图粒度决定。
    uint32_t op_len = op->len / pool_cfg.bitmap_granularity;
    // 初始合并范围从源起点延伸到本条带末尾。
    uint32_t part_len = pg_block_size/pool_cfg.bitmap_granularity - part_offset;
    // 末条带可能只有前半段落在请求内，不能越过汇总位图的有效范围。
    if (part_len > op_len-object_offset)
    {
        // 将合并位数裁到请求末尾。
        part_len = op_len-object_offset;
    }
    // 源和目标都在字节边界且至少有八位时，先批量合并完整字节。
    if (!(object_offset & 0x7) && !(part_offset & 0x7) && (part_len >= 8))
    {
        // Copy bytes
        // 两侧位偏移换算成字节地址，按位或保留先前读取的覆盖信息。
        mem_or((uint8_t*)op->bitmap_buf + object_offset/8, (uint8_t*)part->op.bitmap + part_offset/8, part_len/8);
        // 两个游标同步越过已处理的整字节位数。
        object_offset += (part_len & ~0x7);
        part_offset += (part_len & ~0x7);
        // 仅留下不足一个字节的尾部交给逐位路径。
        part_len = (part_len & 0x7);
    }
    // 起点未对齐时处理全部位，否则只处理批量合并后的余位。
    while (part_len > 0)
    {
        // Copy bits
        // 从源字节抽取一位，移到目标字节对应位置后并入已有结果。
        (*((uint8_t*)op->bitmap_buf + (object_offset >> 3))) |= (
            (((*((uint8_t*)part->op.bitmap + (part_offset >> 3))) >> (part_offset & 0x7)) & 0x1) << (object_offset & 0x7)
        );
        // 源位与目标位同时前进，直到本片有效范围耗尽。
        part_offset++;
        object_offset++;
        part_len--;
    }
}
