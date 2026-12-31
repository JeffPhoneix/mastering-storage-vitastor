// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include <stdexcept>

#include "blockstore_impl.h"
#include "blockstore_internal.h"
#include "crc32c.h"

// 工厂选中堆格式后，在这里接入事件循环并准备恢复元数据所需的设备与内存。
blockstore_impl_t::blockstore_impl_t(blockstore_config_t & config, ring_loop_i *ringloop, timerfd_manager_t *tfd, bool mock_mode)
{
    // 每个请求都在自带的固定空间内构造私有状态，先检查空间能否容纳它。
    assert(sizeof(blockstore_op_private_t) <= BS_OP_PRIVATE_DATA_SIZE);
    // 小写需要延迟应答时使用调用方提供的定时器。
    this->tfd = tfd;
    // 保存共享事件环，后续从这里取得提交项并接收完成通知。
    this->ringloop = ringloop;
    // 让设备层在打开各区域之前就知道是否使用模拟设备。
    dsk.mock_mode = mock_mode;
    // 每次事件环调度该消费者时，从当前恢复阶段或请求状态继续。
    ring_consumer.loop = [this]() { loop(); };
    // 将成员中的消费者注册到外部事件环，析构时用同一地址注销。
    ringloop->register_consumer(&ring_consumer);
    // 首轮调度才创建元数据读取器，此时尚不能执行普通请求。
    initialized = 0;
    // 首次解析同时确定在线选项、设备布局和立即提交约束。
    parse_config(config, true);
    try
    {
        // 先打开承载对象大块数据的区域。
        dsk.open_data();
        // 再确定超级块和堆元数据所在的设备。
        dsk.open_meta();
        // 打开存放小写数据的日志区域，供恢复复查和后续读写使用。
        dsk.open_journal();
        // 根据实际设备容量和各区域偏移推算可用长度。
        dsk.calc_lengths();
        // 在按长度分配缓冲之前检查各区域能否容纳配置的布局。
        dsk.check_lengths();
    }
    // 任一设备打开或长度检查抛出标准异常时，构造尚未完成。
    catch (std::exception & e)
    {
        // 统一关闭此前已打开的设备，避免部分初始化留下文件描述符。
        dsk.close_all();
        // 保留原异常交给创建块存储的上层决定如何停止启动。
        throw;
    }
    // 超级块独占一个元数据块，按直接 I/O 所需的内存边界分配。
    meta_superblock = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, dsk.meta_block_size);
    // 先清空整个块，包括盘头结构以外的填充区。
    memset(meta_superblock, 0, dsk.meta_block_size);
    // 刷写器从已解析的配置取得协程数量，后续负责压实和推进同步。
    flusher = new journal_flusher_t(this);
    // 只有启用内存日志时才为整个小写区域保留内存副本。
    if (dsk.inmemory_journal)
    {
        // 按日志区域的字节长度分配，恢复时可分批读入这片内存。
        buffer_area = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, dsk.journal_len);
    }
    // 堆索引使用设备布局和可空的日志副本，内容随后由恢复流程装入。
    heap = new blockstore_heap_t(&dsk, buffer_area, log_level);
    // 主动唤醒事件环，即使还没有前台请求也要开始恢复。
    ringloop->wakeup();
}

// 实例退出时回收仍由引擎持有的私有资源，遗留请求不会在这里收到完成回调。
blockstore_impl_t::~blockstore_impl_t()
{
    // Operations which were queued or in flight when we were destroyed still have their
    // private state constructed, and a read also owns its read vector. Nobody is going to
    // complete them now, so release it here
    // 扫描仍在排队或需要再次推进的请求，外层请求对象归调用方所有。
    for (auto op: submit_queue)
        // 队列压缩前可能留下已经移出的空槽。
        if (op)
            // 与 init_op 的原位构造配对，释放私有成员持有的资源。
            PRIV(op)->~blockstore_op_private_t();
    // 丢弃队列中的借用指针，避免后续再访问这些请求。
    submit_queue.clear();
    // 已交给磁盘回调的读请求脱离了提交队列，须单独逐笔回收。
    for (auto op: reads_in_flight)
    {
        // 先按读片段的共享关系释放临时缓冲，再销毁描述这些片段的向量。
        free_read_buffers(PRIV(op)->read_vec);
        // 此时不会再由最后一个读完成事件调用私有状态析构。
        PRIV(op)->~blockstore_op_private_t();
    }
    // 清空跟踪集合，结束引擎对这些在途读的记录。
    reads_in_flight.clear();
    // Metadata block buffers are normally freed by the write completion callback,
    // so anything still here was queued or in flight when we were destroyed
    // 元数据缓冲按块号共享，按映射逐块释放可避免按请求重复释放。
    for (auto & mb: modified_blocks)
        free(mb.second.buf);
    // 移除已经失去缓冲的块号记录。
    modified_blocks.clear();
    // 先销毁使用堆和设备的后台刷写器。
    if (flusher)
        delete flusher;
    // 堆仍可引用日志副本，因此先释放堆索引。
    if (heap)
        delete heap;
    // 未启用内存日志时没有整区副本需要回收。
    if (buffer_area)
        free(buffer_area);
    // 释放恢复和后续更新盘头共用的对齐缓冲。
    if (meta_superblock)
        free(meta_superblock);
    // 撤销捕获 this 的消费者，避免事件环再次调度已销毁的实例。
    ringloop->unregister_consumer(&ring_consumer);
    // 将各区域的设备描述符交回设备层统一关闭。
    dsk.close_all();
}

// OSD 轮询此接口，直到元数据恢复和可选的启动丢弃都已结束。
bool blockstore_impl_t::is_started()
{
    // 只有阶段 10 会在下一次调度进入普通请求分支。
    return initialized == 10;
}

// 返回最近一次普通队列调度记录的停滞判断。
bool blockstore_impl_t::is_stalled()
{
    // 读取上轮快照，不在查询时重新检查设备或推进队列。
    return queue_stall;
}

// main event loop - produce requests
// 每轮先区分启动恢复和正常服务，正常服务时合并前后台产生的磁盘请求。
void blockstore_impl_t::loop()
{
    // 恢复期间允许请求入队，但本轮不会取出执行。
    if (initialized != 10)
    {
        // read metadata
        // 首次进入时只创建一个读取器，后续轮次复用其异步进度。
        if (initialized == 0)
        {
            // 读取器通过当前实例访问超级块、设备、堆和事件环。
            metadata_init_reader = new blockstore_init_meta(this);
            // 立即进入可推进读取器的阶段，无须再等一次唤醒。
            initialized = 1;
        }
        // 新建和等待磁盘完成后重入的读取器都从这里继续。
        if (initialized == 1)
        {
            // 推进盘头检查、堆加载、未完成写复查及必要的元数据写回。
            int res = metadata_init_reader->loop();
            // 返回零才表示恢复结束，非零时保留读取器等待下轮。
            if (!res)
            {
                // 读取器已完成所需的异步阶段，可以释放启动专用状态。
                delete metadata_init_reader;
                // 清除已释放的指针，后续阶段只使用恢复好的堆。
                metadata_init_reader = NULL;
                // 堆已能判断数据块占用情况，转入启动清理阶段。
                initialized = 3;
            }
        }
        // 恢复刚完成时可在同一轮继续处理空闲数据区。
        if (initialized == 3)
        {
            // 只有可写且显式要求启动丢弃时才向设备发出 discard。
            if (!readonly && dsk.discard_on_start)
            {
                // 将设备层的块号换成堆使用的字节位置，让丢弃范围避开已用块。
                dsk.trim_data([this](uint64_t block_num){ return heap->is_data_used(block_num * dsk.data_block_size); });
            }
            // 此处不检查 trim_data 的返回值，置为就绪后由下一轮处理队列。
            initialized = 10;
        }
    }
    // 只有进入本轮时已就绪，才会走前台调度和后台刷写。
    else
    {
        // try to submit ops
        // 留下本轮开始时的可用提交项数，轮末据此判断是否消耗了环空间。
        unsigned initial_ring_space = ringloop->space_left();
        // op_idx 扫描原队列，new_idx 指向保留请求压紧后的写入位置。
        int op_idx = 0, new_idx = 0;
        // 记录本轮扫描到的前序修改是否仍需推进，供后面的 LIST 判断。
        bool has_unfinished_writes = false;
        // 本轮有同步尚未结束时，后面的同步请求留到下一轮。
        bool has_unfinished_sync = false;
        // 按入队顺序逐笔尝试，只有保留的请求才最终占用压紧后的槽位。
        for (; op_idx < submit_queue.size(); op_idx++, new_idx++)
        {
            // 先取出原位置的请求，完成回调可能在本轮释放请求对象。
            auto op = submit_queue[op_idx];
            // 暂按仍需保留处理，确定可以出队后再撤销这个槽位。
            submit_queue[new_idx] = op;
            // 上轮因资源或持久化条件暂停的请求必须先复查原条件。
            if (PRIV(op)->wait_for)
            {
                // 达到门槛时清除等待标记，并归还对应的强制刷写请求。
                check_wait(op);
                // 提交项仍不足时停止整轮扫描，保留当前项和未扫描的队尾。
                if (PRIV(op)->wait_for == WAIT_SQE)
                {
                    // ring is full, stop submission
                    break;
                }
                // 等待压实或元数据同步只暂停当前请求，仍可尝试后续请求。
                else if (PRIV(op)->wait_for)
                {
                    // 这里仅把列出的写、删除、稳定和回滚计入 LIST 的前序障碍。
                    has_unfinished_writes = has_unfinished_writes || op->opcode == BS_OP_WRITE ||
                        op->opcode == BS_OP_WRITE_STABLE || op->opcode == BS_OP_DELETE ||
                        op->opcode == BS_OP_STABLE || op->opcode == BS_OP_ROLLBACK;
                    // 跳过本次分派，保留原等待详情以便下轮复查。
                    continue;
                }
            }
            // 记住本次尝试前的 SQ 尾部，失败时只撤销本次新取的提交项。
            unsigned prev_sqe_pos = ringloop->save();
            // 0 = can't submit
            // 1 = in progress
            // 2 = can be removed from queue
            // 默认按本轮无法提交处理，各操作返回值决定是否保留和回退。
            int wr_st = 0;
            // 读请求自行按对象版本和未完成写判断是否能取得数据。
            if (op->opcode == BS_OP_READ)
            {
                // 磁盘读安排好后也可返回 2，后续由在途读集合和完成回调接管。
                wr_st = dequeue_read(op);
            }
            // 普通写、稳定写、删除和带版本墓碑共用写状态机。
            else if (op->opcode == BS_OP_WRITE || op->opcode == BS_OP_WRITE_STABLE ||
                op->opcode == BS_OP_DELETE || op->opcode == BS_OP_TOMBSTONE)
            {
                // 新请求选择写入方式，已有进度的请求从上次暂停处继续。
                wr_st = dequeue_write(op);
                // 任何尚未出队的写都会让后面的 LIST 暂缓。
                has_unfinished_writes = has_unfinished_writes || (wr_st != 2);
            }
            // 同步覆盖已完成的写，不要求前面所有写请求都先出队。
            else if (op->opcode == BS_OP_SYNC)
            {
                // syncs only completed writes, so doesn't have to be blocked by anything
                // 本轮前面没有未完成的同步时，才推进当前同步。
                if (!has_unfinished_sync)
                {
                    // 根据未同步计数及在途 fsync 决定立即完成、提交或继续等待。
                    wr_st = continue_sync(op);
                    // 返回 0 和 1 都表示后续同步本轮还不能越过它。
                    has_unfinished_sync = (wr_st != 2);
                }
                else
                    // 保留后续同步，下轮重新检查前序同步的进度。
                    wr_st = 0;
            }
            // 提交版本和回滚版本都要更新对象链，并在末尾推进同步。
            else if (op->opcode == BS_OP_STABLE || op->opcode == BS_OP_ROLLBACK)
            {
                // 按请求中的对象版本数组继续处理尚未完成的条目。
                wr_st = dequeue_stable(op);
                // 版本集合还在变化时，后续 LIST 不能据此生成结果。
                has_unfinished_writes = has_unfinished_writes || (wr_st != 2);
            }
            // 列举直接读取堆索引，需要先判断前序修改是否仍在进行。
            else if (op->opcode == BS_OP_LIST)
            {
                // LIST has to be blocked by previous writes and commits/rollbacks
                // 本轮未记录到未完成的前序修改时才生成对象列表。
                if (!has_unfinished_writes)
                {
                    // 参数错误和成功结果都由 process_list 当场回调。
                    process_list(op);
                    // 回调后只处理队列槽位，不再访问可能已释放的请求。
                    wr_st = 2;
                }
                else
                    // 前序修改仍在推进，保留列举请求等待下一轮。
                    wr_st = 0;
            }
            // 返回 2 表示提交队列已无后续工作，异步读仍可能在途。
            if (wr_st == 2)
            {
                // 清空原槽位，避免把已经交还或转交的请求再次取出。
                submit_queue[op_idx] = NULL;
                // 抵消循环末尾的递增，让下一笔保留请求复用当前位置。
                new_idx--;
            }
            // 返回 0 时本次尝试不能保留新准备的磁盘请求。
            if (wr_st == 0)
            {
                // 撤销本次尝试的待完成计数，避免等待不会到来的完成事件。
                PRIV(op)->pending_ops = 0;
                // 恢复 SQ 尾部并回收本次预留的回调槽，已提交的 I/O 不受影响。
                ringloop->restore(prev_sqe_pos);
                // 本次新遇到提交项不足时也要停止扫描，其他等待原因可继续向后。
                if (PRIV(op)->wait_for == WAIT_SQE)
                {
                    // ring is full, stop submission
                    break;
                }
            }
        }
        // 只有移出过请求，原队列与压紧后的队列才存在位置差。
        if (op_idx != new_idx)
        {
            // 因提交项不足提前退出时，从当前请求开始原序保留整个尾部。
            while (op_idx < submit_queue.size())
            {
                // 将未扫描的指针前移到空槽，避免下轮丢失或重复处理。
                submit_queue[new_idx++] = submit_queue[op_idx++];
            }
            // 截去尾部多余槽位，只留下仍需调度的请求。
            submit_queue.resize(new_idx);
        }
        // 只读实例不能让后台压实或同步产生新的设备写入。
        if (!readonly)
        {
            // 前台让出剩余提交空间后，推进压实和被请求的同步。
            flusher->loop();
        }
        // 遍历本轮已预留写请求的元数据块，同一块只生成一次最终镜像。
        for (auto & block_num: pending_modified_blocks)
        {
            // 按块号取回准备写入时分配的共享缓冲。
            auto & mb = modified_blocks[block_num];
            // 等本轮修改汇合后再从堆导出整块内容，填入 SQE 引用的内存。
            heap->get_meta_block(block_num, mb.buf);
            // 在堆中标记块正在写入，直至写回调调用 complete_block_write。
            heap->start_block_write(block_num);
            // 标记镜像已经准备送出，缓冲仍由 modified_blocks 持有。
            mb.sent = true;
        }
        // 仅清空待填充块号，实际缓冲要等对应磁盘写完成才释放。
        pending_modified_blocks.clear();
        // 一并提交本轮准备的前台和后台 I/O，结果稍后由各自回调处理。
        int ret = ringloop->submit();
        // 环提交返回负错误码时无法按正常完成路径继续。
        if (ret < 0)
        {
            // 将负返回值转成系统错误说明并向事件循环外抛出异常。
            throw std::runtime_error(std::string("io_uring_submit: ") + strerror(-ret));
        }
        // 以轮初和当前可用槽位的无符号差值判断本轮是否出现提交活动。
        if ((initial_ring_space - ringloop->space_left()) > 0)
        {
            // 将本轮提交活动与完成回调已经记录的活动合并。
            live = true;
        }
        // 既未观察到进展且事件环也没有待办工作时才报告停滞。
        queue_stall = !live && !ringloop->has_work();
        // 清除本轮活动标记，让下一轮独立判断是否有进展。
        live = false;
    }
}

// OSD 停机时反复查询，必要时由这次查询发起最后一次同步。
bool blockstore_impl_t::is_safe_to_stop()
{
    // It's safe to stop blockstore when there are no in-flight operations,
    // no in-progress syncs and flusher isn't doing anything
    // 提交队列非空或可写实例仍有活动刷写器时继续等待，这里未直接检查在途读集合。
    if (submit_queue.size() > 0 || !readonly && flusher->is_active())
    {
        // 先让已有工作继续推进，暂不追加停机同步。
        return false;
    }
    // 按各设备是否启用 fsync 检查仍需同步的已完成写。
    if (has_unsynced())
    {
        // 可写实例只创建一次停机同步，重复轮询不会重复入队。
        if (!readonly && !stop_sync_submitted)
        {
            // We should sync the blockstore before unmounting
            // 这笔内部请求没有外部调用方，由自己的完成回调释放。
            blockstore_op_t *op = new blockstore_op_t;
            // 复用正常同步状态机，等待需要的设备同步完成。
            op->opcode = BS_OP_SYNC;
            // 同步操作无需携带对象数据。
            op->buf = NULL;
            // 完成后只回收请求，是否可退出由后续轮询重新判断。
            op->callback = [](blockstore_op_t *op)
            {
                delete op;
            };
            // 交给主循环排队处理，不能在停机检查中同步阻塞事件环。
            enqueue_op(op);
            // 记住已发起停机同步，防止下次检查再次分配请求。
            stop_sync_submitted = true;
        }
        // 本轮仍观察到未同步写，即使刚入队同步也不能立即退出。
        return false;
    }
    // 队列、活动刷写器和需要同步的写计数均通过上述检查。
    return true;
}

// 按暂停原因解释 wait_detail，条件满足后让同一请求重新参与分派。
void blockstore_impl_t::check_wait(blockstore_op_t *op)
{
    // 提交空间等待使用所需的 SQE 个数作为门槛。
    if (PRIV(op)->wait_for == WAIT_SQE)
    {
        // 可用槽位未达到上次记录的数量时维持等待，调用方会停止本轮扫描。
        if (ringloop->space_left() < PRIV(op)->wait_detail)
        {
            // stop submission if there's still no free space
#ifdef BLOCKSTORE_DEBUG
            printf("Still waiting for %ju SQE(s)\n", PRIV(op)->wait_detail);
#endif
            return;
        }
        // 空间已达到重试门槛，实际申请仍由具体操作完成。
        PRIV(op)->wait_for = 0;
    }
    // 空间分配受阻时等待堆的累计压实次数超过暂停时的快照。
    else if (PRIV(op)->wait_for == WAIT_COMPACTION)
    {
        // 计数相等意味着尚无新的压实完成，继续保留强制刷写请求。
        if (heap->get_compacted_count() <= PRIV(op)->wait_detail)
        {
            // do not submit
#ifdef BLOCKSTORE_DEBUG
            printf("Still waiting for more flushes\n");
#endif
            return;
        }
        // 已有压实进展，归还此前 request_trim 增加的强制启动计数。
        flusher->release_trim();
        // 允许重新尝试分配，实际可用空间仍由写路径判断。
        PRIV(op)->wait_for = 0;
    }
    // 新条目放置受前序记录约束时，等待其 LSN 进入已同步范围。
    else if (PRIV(op)->wait_for == WAIT_META_FSYNC)
    {
        // 已同步边界小于目标时，即使写 I/O 已完成也不能解除等待。
        if (heap->get_fsynced_lsn() < PRIV(op)->wait_detail)
        {
            // do not submit
#ifdef BLOCKSTORE_DEBUG
            printf("Still waiting for LSN %ju to become durable\n", PRIV(op)->wait_detail);
#endif
            return;
        }
        // 达到目标后归还 request_fsync 增加的强制同步和启动计数。
        flusher->release_fsync();
        // 让堆按新的持久化边界重新判断条目能否放置。
        PRIV(op)->wait_for = 0;
    }
    else
    {
        // 未知等待类型没有可验证的唤醒条件，直接报告内部状态错误。
        throw std::runtime_error("BUG: op->wait_for value is unexpected");
    }
}

// 接收调用方持有的请求，先校验参数，再交给事件循环推进并回调。
void blockstore_impl_t::enqueue_op(blockstore_op_t *op)
{
    // 拒绝越界操作码、跨块或未按位图粒度对齐的读写，以及只读模式下除读和列举外的操作。
    if (op->opcode < BS_OP_MIN || op->opcode > BS_OP_MAX ||
        ((op->opcode == BS_OP_READ || op->opcode == BS_OP_WRITE || op->opcode == BS_OP_WRITE_STABLE) && (
            op->offset >= dsk.data_block_size ||
            op->len > dsk.data_block_size-op->offset ||
            (op->offset % dsk.bitmap_granularity) ||
            (op->len % dsk.bitmap_granularity)
        )) ||
        readonly && op->opcode != BS_OP_READ && op->opcode != BS_OP_LIST)
    {
        // Basic verification not passed
        // 参数或访问模式不满足要求时统一返回负 EINVAL。
        op->retval = -EINVAL;
        // 私有状态尚未构造，直接安排回调副本，避免在入队调用栈内交还请求。
        ringloop->set_immediate([op]() { std::function<void (blockstore_op_t*)>(op->callback)(op); });
        // 被拒绝的请求不会进入提交队列。
        return;
    }
    // 四类写先经过入队准备，当前实现记录起始时间并始终接受。
    if ((op->opcode == BS_OP_WRITE || op->opcode == BS_OP_WRITE_STABLE ||
        op->opcode == BS_OP_DELETE || op->opcode == BS_OP_TOMBSTONE) && !enqueue_write(op))
    {
        // 若写准备拒绝请求，沿用它留下的结果延后通知调用方。
        ringloop->set_immediate([op]() { std::function<void (blockstore_op_t*)>(op->callback)(op); });
        return;
    }
    // 显式同步划分排队计数的批次，此时还没有执行设备同步。
    if (op->opcode == BS_OP_SYNC)
    {
        // 只清排队计数，已完成写的各设备未同步计数仍由同步路径管理。
        unsynced_queued_ops = 0;
    }
    // 通过校验的请求才需要构造跨轮次保存的私有状态。
    init_op(op);
    // 追加到队尾，保留与前序写、同步和列举的调度关系。
    submit_queue.push_back(op);
    // 通知事件环有新请求，即使当前仍在恢复也可先排队。
    ringloop->wakeup();
}

// 在请求自带空间中建立跨轮次状态，各操作专属字段由对应状态机填写。
void blockstore_impl_t::init_op(blockstore_op_t *op)
{
    // Call constructor without allocating memory. We'll call destructor before returning op back
    // 原位构造读向量等成员，完成时只析构私有对象，不单独释放这片内存。
    new ((void*)op->private_data) blockstore_op_private_t;
    // 新入队请求没有资源等待条件，首次扫描可直接分派。
    PRIV(op)->wait_for = 0;
    // 从操作状态机入口开始，后续暂停时再记录恢复位置。
    PRIV(op)->op_state = 0;
    // 尚无要等待的磁盘完成事件或限流定时器。
    PRIV(op)->pending_ops = 0;
}

// 从指定池和 PG 的堆索引生成对象版本列表，并在本次调用内交还结果。
void blockstore_impl_t::process_list(blockstore_op_t *op)
{
    // 块存储请求的 PG 编号从零开始，堆分片编号从一开始。
    uint32_t list_pg = op->pg_number+1;
    // 使用本次请求声明的 PG 总数核对现有分片设置。
    uint32_t pg_count = op->pg_count;
    // pg_alignment 表示计算对象所属 PG 时使用的条带字节数。
    uint64_t pg_stripe_size = op->pg_alignment;
    // 从范围下界提取池号，后续按这个池查找分片。
    uint64_t min_inode = op->min_oid.inode;
    // 上界必须与下界属于同一池，不能跨池枚举。
    uint64_t max_inode = op->max_oid.inode;
    // Check PG
    // 拒绝空 PG 集合、过小条带、超过总数的 PG、零池号及跨池范围。
    if (!pg_count || (pg_stripe_size < MIN_DATA_BLOCK_SIZE || list_pg > pg_count) ||
        !INODE_POOL(min_inode) || INODE_POOL(min_inode) != INODE_POOL(max_inode))
    {
        // 参数本身无效，等待分片调整也无法修复这次请求。
        op->retval = -EINVAL;
        // 析构私有状态后立即回调，后续不能再读取请求。
        FINISH_OP(op);
        return;
    }
    // Check if the DB is sharded correctly
    // 堆中当前登记的 PG 数和条带大小必须同时匹配请求。
    if (!heap->reshard_check(INODE_POOL(min_inode), pg_count, pg_stripe_size))
    {
        // 分片尚未就绪或配置不同，通知上层稍后重新列举。
        op->retval = -EAGAIN;
        // 结束本次请求，不把它留在提交队列自动重试。
        FINISH_OP(op);
        return;
    }
    // 堆负责分配结果数组，空结果允许返回空指针。
    obj_ver_id *result = NULL;
    // 分别记录稳定版本、未稳定版本和墓碑的条目数，作为三段边界。
    size_t stable_count = 0, unstable_count = 0, tombstone_count = 0;
    // 在对象 ID 闭区间内枚举指定分片，堆按三段布局返回版本数组。
    int res = heap->list_objects(list_pg, op->min_oid, op->max_oid, &result, &stable_count, &unstable_count, &tombstone_count);
    // 指定稳定条目上限时需要按对象顺序确定本页的结束位置。
    if (op->list_stable_limit)
    {
        // Ordered result is expected - used by scrub
        // We use an unordered map
        // 仅排序稳定段，另外两段仍按原始偏移读取。
        std::sort(result, result + stable_count);
        // 稳定数恰好等于上限时也要裁掉越过本页边界的其他版本。
        if (stable_count >= op->list_stable_limit)
        {
            // Layout is [stable][unstable][tombstones]
            // Return unstable and tombstone versions only up to the last stable object
            // 取本页最后一个稳定对象的 ID，作为另外两段共同的包含式上界。
            object_id last_oid = result[op->list_stable_limit-1].oid;
            // Compact kept unstable and tombstone entries in place right after
            // the last stable entry. Read from the original section offsets:
            // compacting unstable entries must not shift the tombstone source.
            // 保存裁剪前的未稳定段起点，不能用已缩短的稳定段长度寻址。
            size_t unstable_start = stable_count;
            // 在移动未稳定条目前固定墓碑源位置，防止压紧后读错段。
            size_t tombstone_start = stable_count + unstable_count;
            // 从保留的稳定段尾部开始原地追加其他版本。
            size_t out = op->list_stable_limit;
            // 扫描全部未稳定版本，源段没有按对象 ID 排序。
            for (size_t i = 0; i < unstable_count; i++)
            {
                // 与页尾对象同 ID 的未稳定版本也要保留。
                if (!(last_oid < result[unstable_start+i].oid))
                    // 只为保留条目推进输出位置，使未稳定段紧接稳定段。
                    result[out++] = result[unstable_start+i];
            }
            // 在追加墓碑前记录压紧后的未稳定条目数。
            size_t kept_unstable = out - op->list_stable_limit;
            // 从原始墓碑段逐条筛选，不能沿用压紧后的未稳定段尾部。
            for (size_t i = 0; i < tombstone_count; i++)
            {
                // 墓碑也必须落在同一页的对象上界以内。
                if (!(last_oid < result[tombstone_start+i].oid))
                    // 将保留的墓碑追加到未稳定段之后。
                    result[out++] = result[tombstone_start+i];
            }
            // 后续返回总数时只计入本页实际保留的未稳定版本。
            unstable_count = kept_unstable;
            // 从输出总长度扣除前两段，得到本页墓碑数。
            tombstone_count = out - op->list_stable_limit - kept_unstable;
            // 用分页上限替换原始稳定数，向调用方报告新的段边界。
            stable_count = op->list_stable_limit;
        }
    }
    // LIST 复用 version 字段传递稳定条目数。
    op->version = stable_count;
    // 单独给出末段墓碑数，调用方据此区分中间的未稳定版本。
    op->tombstone_count = tombstone_count;
    // 成功返回三段条目总数，失败将堆的正错误码转为负值。
    op->retval = res == 0 ? stable_count+unstable_count+tombstone_count : -res;
    // 将结果数组交给调用方，OSD 按条目数乘以 obj_ver_id 大小发送。
    op->buf = (uint8_t*)result;
    // 所有结果字段就绪后再回调，调用方可以当场删除请求对象。
    FINISH_OP(op);
}

// 接收关闭逐 inode 空间统计的池列表，统计口径由堆统一维护。
void blockstore_impl_t::set_no_inode_stats(const std::vector<uint64_t> & pool_ids)
{
    // 让持有对象分片和空间计数的堆按新池设置调整统计。
    heap->set_no_inode_stats(pool_ids);
}

void blockstore_impl_t::dump_diagnostics()
{
    flusher->dump_diagnostics();
}

// 为待写入的元数据盘头计算与其格式版本对应的 CRC32C。
void blockstore_meta_header_v3_t::set_crc32c()
{
    // 先归零校验字段，使生成校验值与恢复时的复算采用相同输入。
    header_csum = 0;
    // 堆格式覆盖完整 v3 头，其他格式只覆盖 v2 头大小的前缀。
    uint32_t calc = crc32c(0, this, version == BLOCKSTORE_META_FORMAT_HEAP
        ? sizeof(blockstore_meta_header_v3_t) : sizeof(blockstore_meta_header_v2_t));
    // 将计算结果写回盘头，随超级块一起送往设备。
    header_csum = calc;
}

// 写入或同步完成值偏离预期时终止进程，避免继续使用无法确认一致性的状态。
void blockstore_impl_t::disk_error_abort(const char *op, int retval, int expected)
{
    // 磁盘完成返回的负 EAGAIN 走致命错误路径，不能按堆放置冲突重试。
    if (retval == -EAGAIN)
    {
        fprintf(stderr, "EAGAIN error received from a disk %s during flush."
            " It must never happen with io_uring and indicates a kernel bug."
            " Please upgrade your kernel. Aborting.\n", op);
        // 此处不会重新提交失败的磁盘请求。
        exit(1);
    }
    fprintf(stderr, "Disk %s failed: result is %d, expected %d. Can't continue, sorry :-(\n", op, retval, expected);
    // 其他错误或短写同样终止进程，不向上层报告成功。
    exit(1);
}

// 按数据区的分配情况估算剩余完整数据块数。
uint64_t blockstore_impl_t::get_free_block_count()
{
    // 把堆记录的已用字节折算为数据块，从设备总块数中扣除。
    return dsk.block_count - heap->get_data_used_space()/dsk.data_block_size;
}

std::string blockstore_impl_t::get_op_diag(blockstore_op_t *op)
{
    char buf[256];
    auto priv = PRIV(op);
    if (priv->wait_for)
        snprintf(buf, sizeof(buf), "state=%d wait=%d (detail=%ju)", priv->op_state, priv->wait_for, priv->wait_detail);
    else
        snprintf(buf, sizeof(buf), "state=%d", priv->op_state);
    return std::string(buf);
}

// 按池的新 PG 总数和条带字节数启动索引重分片。
void* blockstore_impl_t::reshard_start(pool_id_t pool, uint32_t pg_count, uint32_t pg_stripe_size, uint64_t chunk_limit)
{
    // 零预算表示不限处理条目数，配置未变或本次已完成时堆返回空指针。
    return heap->reshard_start(pool, pg_count, pg_stripe_size, chunk_limit);
}

// 用上次返回的非空状态继续迁移对象索引。
bool blockstore_impl_t::reshard_continue(void *reshard_state, uint64_t chunk_limit)
{
    // 返回 false 时保留状态供下次继续，返回 true 时堆已发布新分片并释放状态。
    return heap->reshard_continue(reshard_state, chunk_limit);
}
