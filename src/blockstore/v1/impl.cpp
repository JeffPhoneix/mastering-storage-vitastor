// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "impl.h"
#include "internal.h"

namespace v1 {

// 旧格式实例先建立设备和内存布局，再由事件循环分阶段恢复索引。
blockstore_impl_t::blockstore_impl_t(blockstore_config_t & config, ring_loop_i *ringloop, timerfd_manager_t *tfd, bool mock_mode)
{
    // 请求自带的私有存储必须容得下读向量和同步批次等跨轮状态。
    assert(sizeof(blockstore_op_private_t) <= BS_OP_PRIVATE_DATA_SIZE);
    // 借用上层定时器管理器，供小写限速时延后应答。
    this->tfd = tfd;
    // 保存与上层共用的提交环，后续设备请求和完成通知都经此推进。
    this->ringloop = ringloop;
    // 把构造时选定的模拟模式交给磁盘布局对象。
    dsk.mock_mode = mock_mode;
    // 将当前实例的恢复和请求调度绑定到事件循环消费者。
    ring_consumer.loop = [this]() { loop(); };
    // 注册消费者，使后续轮询能够进入本实例的主循环。
    ringloop->register_consumer(&ring_consumer);
    // 从尚未创建元数据读取器的阶段开始。
    initialized = 0;
    // 首次解析同时确定设备布局、缓存方式和同步约束。
    parse_config(config, true);
    try
    {
        // 先打开数据区，以便随后确定数据块容量。
        dsk.open_data();
        // 打开元数据区，供恢复清洁对象索引使用。
        dsk.open_meta();
        // 打开日志区，回放时从这里恢复尚未刷回的版本。
        dsk.open_journal();
        // 按实际设备长度划定各区并分配所选缓存。
        calc_lengths();
        // 位图放不进指针字段或需要校验数组时，脏项单独分配动态数据。
        alloc_dyn_data = dsk.clean_dyn_size > sizeof(void*) || dsk.csum_block_size > 0;
        // 按整块大小准备对齐缓冲，供重定向写补齐未覆盖区间。
        zero_object = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, dsk.data_block_size);
        // 整块预置为零，使多个写请求可以复用同一份补零数据。
        memset(zero_object, 0, dsk.data_block_size);
        // 以数据块总数建立分配器，已占用块由后续恢复过程标出。
        data_alloc = new allocator_t(dsk.block_count);
    }
    // 打开设备或计算布局途中抛出异常时，统一收回已经打开的设备。
    catch (std::exception & e)
    {
        // 关闭本次构造已取得的设备描述符。
        dsk.close_all();
        // 保留原异常交给创建块存储的上层处理。
        throw;
    }
    // 设备和缓存就绪后创建刷写器，回放发现的稳定版本可交给它。
    flusher = new journal_flusher_t(this);
}

// Submit an operation the blockstore created for itself, and remember it so that it can
// be cleaned up if we're destroyed before it completes
// 跟踪块存储自己创建的请求，正常完成与提前销毁分别负责回收。
void blockstore_impl_t::enqueue_own_op(blockstore_op_t *op)
{
    // 在请求可能触发完成通知之前登记内部所有权。
    own_ops.insert(op);
    // 保留原回调，包装层只负责解除内部跟踪。
    auto cb = op->callback;
    // 为内部请求安装先解除登记再交回结果的完成入口。
    op->callback = [this, cb](blockstore_op_t *op)
    {
        // 先移出所有权集合，避免原回调删除请求后仍留下悬空指针。
        own_ops.erase(op);
        // 原回调可以在这里释放请求，之后不再访问它。
        cb(op);
    };
    // 内部同步也经过普通入口，沿用相同的排队和唤醒规则。
    enqueue_op(op);
}

// 销毁实例时按请求归属清理私有状态，再释放索引附属数据和设备。
blockstore_impl_t::~blockstore_impl_t()
{
    // Destroy private state of operations still in the queue
    // 遍历仍由提交队列持有的请求，清理尚未正常完成的私有对象。
    for (auto op: submit_queue)
    {
        // 跳过已移除的槽和稍后由内部集合统一销毁的请求。
        if (op && !own_ops.count(op))
            // 外部请求只析构原位私有状态，请求本身仍归调用者。
            PRIV(op)->~blockstore_op_private_t();
    }
    // 清空队列指针，避免后续清理再次访问这些请求。
    submit_queue.clear();
    // Reads which were waiting for the disk own their read vector, and nobody is going to
    // complete them now
    // 磁盘读已经出队，须单独遍历仍等待完成事件的读请求。
    for (auto op: reads_in_flight)
    {
        // 归还读向量持有的临时缓冲和动态数据引用。
        release_read_vec(op);
        // 读向量资源处理完后再析构请求内的私有对象。
        PRIV(op)->~blockstore_op_private_t();
    }
    // 移除所有已失去完成处理机会的在途读记录。
    reads_in_flight.clear();
    // Destroy our own operations
    // 内部请求由实例分配，销毁时连同请求本体一起回收。
    for (auto op: own_ops)
    {
        // 先析构原位构造的向量等成员。
        PRIV(op)->~blockstore_op_private_t();
        // 释放未能走到原完成回调的内部请求。
        delete op;
    }
    // 清除内部请求的所有权记录。
    own_ops.clear();
    // Clear dyn_data in dirty_db
    // 逐版本检查脏索引中仍保留的位图和校验数据。
    for (auto& obj: dirty_db)
        // 按脏项的存储方式归还动态数据引用。
        free_dirty_dyn_data(obj.second);
    // 释放记录物理数据块占用情况的分配器。
    delete data_alloc;
    // 销毁后台刷写协程及其持有的资源。
    delete flusher;
    // 构造时取得整块补零缓冲才需要归还。
    if (zero_object)
        // 释放供重定向写共享的对齐零块。
        free(zero_object);
    // 注销消费者，停止事件循环对当前实例的后续调度。
    ringloop->unregister_consumer(&ring_consumer);
    // 关闭数据、元数据和日志设备。
    dsk.close_all();
    // 完整元数据常驻时释放整区缓存。
    if (metadata_buffer)
        free(metadata_buffer);
    // 精简缓存模式另行释放每块的两份位图。
    if (clean_bitmaps)
        free(clean_bitmaps);
}

// 向上层报告恢复流程是否已经进入正常请求调度阶段。
bool blockstore_impl_t::is_started()
{
    // 只有状态十表示可服务，专用日志刷回模式不会在这里就绪。
    return initialized == 10;
}

// 返回最近一次正常调度结束时记录的停滞判断。
bool blockstore_impl_t::is_stalled()
{
    // 调用者看到的是上一轮结果，本次查询不会主动推进队列。
    return queue_stall;
}

// main event loop - produce requests
// 每轮先推进启动恢复，就绪后再调度前台请求和后台刷回。
void blockstore_impl_t::loop()
{
    // FIXME: initialized == 10 is ugly
    // 恢复未结束时暂不消费已排入的普通请求。
    if (initialized != 10)
    {
        // read metadata, then journal
        // 首次进入时只创建一次元数据读取器。
        if (initialized == 0)
        {
            // 让元数据读取器先重建主区对象位置和块占用情况。
            metadata_init_reader = new blockstore_init_meta(this);
            // 后续轮次从元数据读取阶段续办。
            initialized = 1;
        }
        // 每轮继续推进尚未结束的元数据扫描。
        if (initialized == 1)
        {
            // 读取器自行安排异步读并记录断点，返回值指示是否还需继续。
            int res = metadata_init_reader->loop();
            // 返回零才允许用恢复出的清洁索引作为日志回放基准。
            if (!res)
            {
                // 扫描完成后释放元数据读取器的临时资源。
                delete metadata_init_reader;
                // 清除已销毁的读取器指针。
                metadata_init_reader = NULL;
                // 以现有主区索引为基础创建日志回放器。
                journal_init_reader = new blockstore_init_journal(this);
                // 转入日志阶段，下面的独立判断允许本轮立即开始回放。
                initialized = 2;
            }
        }
        // 日志回放尚未结束时继续使用同一个读取器。
        if (initialized == 2)
        {
            // 推进日志读取和版本重建，等待设备时保留读取器状态。
            int res = journal_init_reader->loop();
            // 回放器返回零后才执行启动收尾。
            if (!res)
            {
                // 释放已完成回放的临时读取器。
                delete journal_init_reader;
                // 清空日志读取器指针，恢复出的版本仍保存在实例索引中。
                journal_init_reader = NULL;
                // 标记两轮扫描均已结束，可以依据最终块占用情况收尾。
                initialized = 3;
                // 请求事件循环再运行一轮，使已经排队的业务有机会得到调度。
                ringloop->wakeup();
            }
        }
        // 回放完成后只执行一次启动裁剪和运行模式选择。
        if (initialized == 3)
        {
            // 仅可写实例且配置要求启动丢弃时才操作空闲数据区。
            if (!readonly && dsk.discard_on_start)
                // 按物理块号查询恢复后的分配器，避开仍被占用的数据块。
                dsk.trim_data([this](uint64_t block_num){ return data_alloc->get(block_num); });
            // 指定只刷日志时进入专用刷回流程。
            if (journal.flush_journal)
                // 状态四继续运行刷写器，不向上层宣告正常就绪。
                initialized = 4;
            else
                // 普通启动在这里发布就绪状态，下一轮开始处理队列。
                initialized = 10;
        }
        // 专用模式持续推进日志刷回，结束条件由刷写器检查。
        if (initialized == 4)
        {
            // 只读模式不能完成需要改写主区和日志头的刷回任务。
            if (readonly)
            {
                printf("Can't flush the journal in readonly mode\n");
                // 配置冲突时以失败状态退出，避免误报日志已刷完。
                exit(1);
            }
            // 推进回放后积累的稳定版本及日志裁剪。
            flusher->loop();
            // 把刷写器本轮准备好的设备请求交给提交环。
            ringloop->submit();
        }
    }
    else
    {
        // try to submit ops
        // 保存调度前剩余的提交槽数，轮末据此判断是否取得进展。
        unsigned initial_ring_space = ringloop->space_left();
        // has_writes == 0 - no writes before the current queue item
        // has_writes == 1 - some writes in progress
        // has_writes == 2 - tried to submit some writes, but failed
        // 分别记录前序写的推进情况、原队列读位置和压缩后写位置。
        int has_writes = 0, op_idx = 0, new_idx = 0;
        // 本轮尚未遇到需要保留在队列中的同步请求。
        bool has_unfinished_sync = false;
        // 按原顺序扫描队列，同时把仍需续办的请求向前压紧。
        for (; op_idx < submit_queue.size(); op_idx++, new_idx++)
        {
            // 先取出当前请求，后续处理可能回调上层或追加新请求。
            auto op = submit_queue[op_idx];
            // 暂放到下一个保留位置，确定可出队后再撤销该位置。
            submit_queue[new_idx] = op;
            // FIXME: This needs some simplification
            // Writes should not block reads if the ring is not full and reads don't depend on them
            // In all other cases we should stop submission
            // 上轮因资源不足暂停的请求先复查对应条件。
            if (PRIV(op)->wait_for)
            {
                // 只解除已满足的等待，其余请求仍保留原等待原因。
                check_wait(op);
                // 所需提交槽仍不够时停止整轮扫描，避免后续请求抢走槽位。
                if (PRIV(op)->wait_for == WAIT_SQE)
                {
                    // 保留当前请求和未扫描的队尾，等提交环腾出空间。
                    break;
                }
                // 其他资源尚未就绪时可以继续考察后面的独立请求。
                else if (PRIV(op)->wait_for)
                {
                    // 等待中的写或删除会阻止后续写类请求越过它。
                    if (op->opcode == BS_OP_WRITE || op->opcode == BS_OP_WRITE_STABLE || op->opcode == BS_OP_DELETE)
                    {
                        // 将前序写标为本轮无法提交，后续读仍可尝试。
                        has_writes = 2;
                    }
                    // 当前项继续留队，本轮不进入其业务状态机。
                    continue;
                }
            }
            // 为当前请求保存提交位置，准备失败时只撤回本次新增的提交项。
            unsigned prev_sqe_pos = ringloop->save();
            // 0 = can't submit
            // 1 = in progress
            // 2 = can be removed from queue
            // 默认按本轮无法提交处理，由具体操作返回值决定是否继续留队。
            int wr_st = 0;
            // 读请求可以独立尝试组装数据区和日志区的读取计划。
            if (op->opcode == BS_OP_READ)
            {
                // 读路径可能当场应答，也可能把出队后的完成责任交给磁盘回调。
                wr_st = dequeue_read(op);
            }
            // 普通写与稳定写共用写状态机，稳定意图已记录在脏项中。
            else if (op->opcode == BS_OP_WRITE || op->opcode == BS_OP_WRITE_STABLE)
            {
                // 前面已有写无法推进时，本轮不再启动后面的写。
                if (has_writes == 2)
                {
                    // Some writes already could not be submitted
                    // 保留该写的队列位置，等前序阻塞解除后重试。
                    continue;
                }
                // 继续分配位置、准备写入或收尾已经完成的写请求。
                wr_st = dequeue_write(op);
                // 正值表示写路径已推进，零值阻挡本轮其余写类请求。
                has_writes = wr_st > 0 ? 1 : 2;
            }
            // 删除也参与写顺序约束，但走独立的日志删除路径。
            else if (op->opcode == BS_OP_DELETE)
            {
                // 前序写受阻时不能越过它登记后续删除。
                if (has_writes == 2)
                {
                    // Some writes already could not be submitted
                    // 本轮暂留删除请求，仍允许检查后续非写请求。
                    continue;
                }
                // 尝试追加删除记录或继续处理其完成阶段。
                wr_st = dequeue_del(op);
                // 把删除的提交结果传给后续写类请求的顺序判断。
                has_writes = wr_st > 0 ? 1 : 2;
            }
            // 同步请求需要独占自己接管的待同步版本批次。
            else if (op->opcode == BS_OP_SYNC)
            {
                // sync only completed writes?
                // wait for the data device fsync to complete, then submit journal writes for big writes
                // then submit an fsync operation
                //
                // Only one sync at a time: continue_sync() takes the unsynced writes over into
                // its own state, so a second sync started while the first one is still in flight
                // would find nothing left to sync and report success without anything having
                // reached the disk - while the writes it was supposed to cover are still in the
                // first sync's hands.
                // A deletion takes them over in the very same way, see
                // forget_unstable_before_delete() - so wait for it to be journaled and acked,
                // and it lands in the unsynced lists itself by then
                // 前一个同步已结束且没有删除暂时代管旧写时，才允许推进本次同步。
                if (!has_unfinished_sync && !unsynced_forgotten)
                {
                    // 按当前阶段接管写列表、同步设备或确认本批版本。
                    wr_st = continue_sync(op);
                    // 返回值尚未允许出队时，本轮后面的同步必须继续等待。
                    has_unfinished_sync = (wr_st != 2);
                }
                else
                    // 保留尚不能接管批次的同步请求，走统一的未提交分支。
                    wr_st = 0;
            }
            // 稳定化请求按指定对象版本检查同步前提。
            else if (op->opcode == BS_OP_STABLE)
            {
                // 由稳定化路径拆分待办版本，必要时先安排选择性同步。
                wr_st = dequeue_stable(op);
            }
            // 回滚请求按目标版本处理需要撤销的后继版本。
            else if (op->opcode == BS_OP_ROLLBACK)
            {
                // 交给回滚状态机检查依赖并记录回滚结果。
                wr_st = dequeue_rollback(op);
            }
            // 列表直接读取当前内存索引，无须等待前序修改全部完成。
            else if (op->opcode == BS_OP_LIST)
            {
                // LIST doesn't have to be blocked by previous modifications
                // 组装稳定前缀和未稳定版本数组，并在函数内交付结果。
                process_list(op);
                // 列表回调已执行，调度器只需移除队列项。
                wr_st = 2;
            }
            // 返回二表示不再依赖提交队列，磁盘读仍可能等待异步完成。
            if (wr_st == 2)
            {
                // 清除原槽指针，避免继续保留可能已被回调释放的请求。
                submit_queue[op_idx] = NULL;
                // 抵消循环末尾的写位置递增，让下一个保留项覆盖空位。
                new_idx--;
            }
            // 返回零说明本次准备不能提交，保留请求供后续轮次重试。
            if (wr_st == 0)
            {
                // 恢复本请求开始前的提交环位置，保留前面请求准备好的提交项。
                ringloop->restore(prev_sqe_pos);
                // 若阻塞原因是缺少提交槽，后续请求也不再尝试。
                if (PRIV(op)->wait_for == WAIT_SQE)
                {
                    // ring is full, stop submission
                    // 停止扫描并进入队尾搬移与统一提交。
                    break;
                }
            }
        }
        // 读写位置出现差距说明本轮有请求离开了队列。
        if (op_idx != new_idx)
        {
            // 若中途停止扫描，把当前项及其后的未处理请求按原顺序保留。
            while (op_idx < submit_queue.size())
            {
                // 逐项填补前面出队产生的空位。
                submit_queue[new_idx++] = submit_queue[op_idx++];
            }
            // 将队列截到实际保留的请求数，移除尾部重复指针。
            submit_queue.resize(new_idx);
        }
        // 只读实例不推进会修改主区和日志头的刷写器。
        if (!readonly)
        {
            // 在前台请求之后推进稳定版本刷回和日志回收。
            flusher->loop();
        }
        // 统一提交本轮准备的设备操作，完成结果仍要等各自回调。
        int ret = ringloop->submit();
        // 提交接口返回负错误码时不能继续按正常批次记账。
        if (ret < 0)
        {
            // 把提交失败转换成带系统错误信息的异常向上传递。
            throw std::runtime_error(std::string("io_uring_submit: ") + strerror(-ret));
        }
        // 遍历本批涉及的日志缓冲槽，结束同一批次内的提交合并。
        for (auto s: journal.submitting_sectors)
        {
            // Mark journal sector writes as submitted
            // 只有仍登记提交序号的槽才标记为已经提交过写入。
            if (journal.sector_info[s].submit_id)
                // 记录扇区已有写请求送出，实际完成仍由日志回调确认。
                journal.sector_info[s].written = true;
            // 清除批内提交序号，下一批不能沿用本次合并记录。
            journal.sector_info[s].submit_id = 0;
        }
        // 本批扇区登记已处理完，清空待标记列表。
        journal.submitting_sectors.clear();
        // 比较轮前轮后可用槽数，检查本轮是否消耗了提交资源。
        if ((initial_ring_space - ringloop->space_left()) > 0)
        {
            // 将新提交活动计入本轮进展。
            live = true;
        }
        // 本轮没有活动且事件环也没有待办时，才记录队列停滞。
        queue_stall = !live && !ringloop->has_work();
        // 清除本轮活动标记，下一轮重新收集提交和完成事件。
        live = false;
    }
}

// 供上层反复轮询停机条件，必要时主动补交一次同步。
bool blockstore_impl_t::is_safe_to_stop()
{
    // It's safe to stop blockstore when there are no in-flight operations,
    // no in-progress syncs and flusher isn't doing anything
    // 队列仍有请求，或可写实例的刷写器仍在工作时，暂不能停机。
    if (submit_queue.size() > 0 || !readonly && flusher->is_active())
    {
        // 让上层继续驱动事件循环，等待已有工作结束。
        return false;
    }
    // 即使队列已空，完成写入的大小写批次仍可能尚未同步。
    if (unsynced_big_writes.size() > 0 || unsynced_small_writes.size() > 0)
    {
        // 可写且尚未登记停机同步时才创建内部请求。
        if (!readonly && !stop_sync_submitted)
        {
            // We should sync the blockstore before unmounting
            // 分配由块存储自行持有和回收的停机请求。
            blockstore_op_t *op = new blockstore_op_t;
            // 复用普通同步流程接管全局待同步版本。
            op->opcode = BS_OP_SYNC;
            // 整批同步不需要外部版本数组。
            op->buf = NULL;
            // 内部同步完成后由自身回调收回请求。
            op->callback = [](blockstore_op_t *op)
            {
                // 包装回调已解除内部跟踪，此处可以删除请求本体。
                delete op;
            };
            // 将停机同步纳入内部所有权集合并唤醒提交循环。
            enqueue_own_op(op);
            // 记录已经排队，避免下一次停机查询重复追加。
            stop_sync_submitted = true;
        }
        // 发现未同步版本的这一轮始终返回未就绪，之后再复查。
        return false;
    }
    // 提交队列、活动刷写和两份待同步列表均通过本函数的检查。
    return true;
}

// 通知因日志空间或预留变化而睡眠的请求重新检查容量。
void blockstore_impl_t::wakeup_wait_journal()
{
    // 递增唤醒计数，让等待者能识别上次预检后的变化。
    wait_journal_counter++;
    // 唤醒事件循环，使挂起请求重新进入等待检查。
    ringloop->wakeup();
}

// 按请求保存的等待原因判断能否重新进入业务状态机。
void blockstore_impl_t::check_wait(blockstore_op_t *op)
{
    // 提交槽等待使用所需槽数作为恢复门槛。
    if (PRIV(op)->wait_for == WAIT_SQE)
    {
        // 当前空槽不足以完成本次准备时，继续保留原等待状态。
        if (ringloop->space_left() < PRIV(op)->wait_detail)
        {
            // stop submission if there's still no free space
#ifdef BLOCKSTORE_DEBUG
            printf("Still waiting for %ju SQE(s)\n", PRIV(op)->wait_detail);
#endif
            // 不清除等待标志，外层据此停止本轮后续提交。
            return;
        }
        // 可用槽达到登记数量，允许重新准备请求。
        PRIV(op)->wait_for = 0;
    }
    // 日志容量等待通过唤醒计数变化触发重新预检。
    else if (PRIV(op)->wait_for == WAIT_JOURNAL)
    {
        // 计数仍与暂停时相同，尚未收到新的回收或预留变化通知。
        if (wait_journal_counter == PRIV(op)->wait_detail)
        {
            // do not submit
#ifdef BLOCKSTORE_DEBUG
            printf("Still waiting for flush journal counter %ju\n", PRIV(op)->wait_detail);
#endif
            // 维持回收请求和等待状态，避免在原条件下反复试排。
            return;
        }
        // 收到变化通知后归还先前申请的裁剪需求。
        flusher->release_trim();
        // 解除等待让业务路径重算空间，计数变化本身不保证容量足够。
        PRIV(op)->wait_for = 0;
    }
    // 日志缓冲等待只检查环上的下一槽能否复用。
    else if (PRIV(op)->wait_for == WAIT_JOURNAL_BUFFER)
    {
        // 把当前槽向前移动一格，越过末槽后回到零号槽。
        int next = ((journal.cur_sector + 1) % journal.sector_count);
        // 下一槽仍有在途写或尚未提交的修改时都不能覆盖。
        if (journal.sector_info[next].flush_count > 0 ||
            journal.sector_info[next].dirty)
        {
            // do not submit
#ifdef BLOCKSTORE_DEBUG
            printf("Still waiting for a journal buffer\n");
#endif
            // 保留缓冲等待，直到该槽的两项占用条件都解除。
            return;
        }
        // 下一槽可复用，允许重新执行完整日志预检。
        PRIV(op)->wait_for = 0;
    }
    // 数据区分配失败的请求等待空块或可回收来源耗尽。
    else if (PRIV(op)->wait_for == WAIT_FREE)
    {
        // 没有空块但仍有稳定大写或删除可刷回时，继续等待。
        if (!data_alloc->get_free_count() && big_to_flush > 0)
        {
#ifdef BLOCKSTORE_DEBUG
            printf("Still waiting for free space on the data device\n");
#endif
            // 维持主动回收需求，不在本轮重复分配。
            return;
        }
        // 已有空块或已无可期待的刷回时，归还裁剪需求。
        flusher->release_trim();
        // 重新尝试分配，仍无块且无法回收时由写路径报告空间不足。
        PRIV(op)->wait_for = 0;
    }
    else
    {
        // 未知等待码无法选择恢复条件，作为内部状态错误抛出。
        throw std::runtime_error("BUG: op->wait_for value is unexpected");
    }
}

// 统一校验外部和内部请求，写类请求先登记版本再进入调度队列。
void blockstore_impl_t::enqueue_op(blockstore_op_t *op)
{
    // 拒绝越界操作码，并对读写范围、长度对齐和只读权限作基础检查。
    if (op->opcode < BS_OP_MIN || op->opcode > BS_OP_MAX ||
        // 只有读、普通写和稳定写使用下面的对象内字节范围约束。
        ((op->opcode == BS_OP_READ || op->opcode == BS_OP_WRITE || op->opcode == BS_OP_WRITE_STABLE) && (
            // 起始偏移必须位于对象数据块内。
            op->offset >= dsk.data_block_size ||
            // 按起点之后的剩余字节检查长度，防止操作跨越对象边界。
            op->len > dsk.data_block_size-op->offset ||
            // 请求长度必须是磁盘对齐粒度的整数倍。
            (op->len % dsk.disk_alignment)
        )) ||
        // 只读实例仅接受读取和列举，其他操作在入队前拒绝。
        readonly && op->opcode != BS_OP_READ && op->opcode != BS_OP_LIST)
    {
        // Basic verification not passed
        // 基础校验失败统一返回参数错误。
        op->retval = -EINVAL;
        // 把失败通知安排到事件循环，尚未构造私有状态无需析构。
        ringloop->set_immediate([op]() { std::function<void (blockstore_op_t*)>(op->callback)(op); });
        // 拒绝的请求不进入提交队列。
        return;
    }
    // 通过基本校验后再识别旧格式无法表达的墓碑操作。
    if (op->opcode == BS_OP_TOMBSTONE)
    {
        // Tombstones are only supported by the heap blockstore (meta_format 3)
        // 向调用者明确返回该存储格式不支持此操作。
        op->retval = -EOPNOTSUPP;
        // 沿用异步通知约定，以回调副本交付不支持错误。
        ringloop->set_immediate([op]() { std::function<void (blockstore_op_t*)>(op->callback)(op); });
        // 不为墓碑创建脏版本或排队状态。
        return;
    }
    // 写入和删除先确定版本及前序依赖，预处理已给出结果时不再排队。
    if ((op->opcode == BS_OP_WRITE || op->opcode == BS_OP_WRITE_STABLE || op->opcode == BS_OP_DELETE) && !enqueue_write(op))
    {
        // 保留写预处理设置的返回值，通过事件循环通知调用者。
        ringloop->set_immediate([op]() { std::function<void (blockstore_op_t*)>(op->callback)(op); });
        // 提前完成的写类请求不再构造队列私有对象。
        return;
    }
    // 显式同步和内部追加的同步都划分自动同步计数批次。
    if (op->opcode == BS_OP_SYNC)
    {
        // 从这次同步入队之后重新累计延迟提交的写请求。
        unsynced_queued_ops = 0;
    }
    // 在请求自带存储中建立跨轮状态，保留写预处理已填入的字段。
    init_op(op);
    // 按到达顺序追加请求，实际设备提交由主循环决定。
    submit_queue.push_back(op);
    // 通知事件循环有新工作，即使当前仍处于恢复阶段也保留请求。
    ringloop->wakeup();
}

// 初始化请求通用状态，供普通入队和选择性同步子请求复用。
void blockstore_impl_t::init_op(blockstore_op_t *op)
{
    // Call constructor without allocating memory. We'll call destructor before returning op back
    // 在固定私有区原位构造向量等成员，完成时须显式析构。
    new ((void*)op->private_data) blockstore_op_private_t;
    // 两个端点归零表示本阶段尚未关联任何日志缓冲槽。
    PRIV(op)->min_flushed_journal_sector = PRIV(op)->max_flushed_journal_sector = 0;
    // 新请求还没有需要等待的资源。
    PRIV(op)->wait_for = 0;
    // 从各操作状态机的首次进入阶段开始。
    PRIV(op)->op_state = 0;
    // 尚未登记设备完成事件或共享日志写依赖。
    PRIV(op)->pending_ops = 0;
    // 只有删除实际接管旧写后才需要归还全局接管计数。
    PRIV(op)->forgot_unsynced = false;
}

// 在有序版本数组的指定半开区间内查找对象，命中后原位替换版本。
static bool replace_stable(object_id oid, uint64_t version, int search_start, int search_end, obj_ver_id* list)
{
    // 搜索范围尚未缩空时继续按对象标识二分。
    while (search_start < search_end)
    {
        // 从当前区间中点选出待比较的对象。
        int pos = search_start+(search_end-search_start)/2;
        // 目标位于中点之前时舍弃中点及其右侧。
        if (oid < list[pos].oid)
        {
            // 把右开边界收缩到当前中点。
            search_end = pos;
        }
        // 目标位于中点之后时跳过中点和左侧对象。
        else if (list[pos].oid < oid)
        {
            // 从中点的下一项继续查找。
            search_start = pos+1;
        }
        else
        {
            // 命中同一对象后只更新版本，传入零可标记稍后删除。
            list[pos].version = version;
            // 告知调用者已有位置可复用，无须再追加条目。
            return true;
        }
    }
    // 当前分段未找到对象，调用者可继续查另一段或追加。
    return false;
}

// 按对象所属池和当前分片规则定位清洁索引，缺失的分片会按需创建。
blockstore_clean_db_t& blockstore_impl_t::clean_db_shard(object_id oid)
{
    // 尚未配置分片的池统一使用零号分片。
    uint64_t pg_num = 0;
    // 从对象所属索引节点号的高位提取池号。
    uint64_t pool_id = (oid.inode >> (64-POOL_ID_BITS));
    // 查找该池已经发布的归置组映射参数。
    auto sh_it = clean_db_settings.find(pool_id);
    // 只有已配置的池才按条带位置计算归置组。
    if (sh_it != clean_db_settings.end())
    {
        // like map_to_pg()
        // 以条带字节位置除以分组粒度，再取模得到从一开始的组号。
        pg_num = (oid.stripe / sh_it->second.pg_stripe_size) % sh_it->second.pg_count + 1;
    }
    // 池号放在高位、组号放在低位，返回该组合键对应的索引。
    return clean_db_shards[(pool_id << (64-POOL_ID_BITS)) | pg_num];
}

// 保存一次池内重分片的目标规则、临时索引和跨轮遍历断点。
struct bs_reshard_state_t
{
    // 零表示首次遍历，一表示从上次未搬移的对象继续。
    int state = 0;
    // 限定本次迁移所属的池，其他池的分片留在原表中。
    uint64_t pool_id = 0;
    // 目标归置组数量用于重新计算每个对象的分片。
    uint32_t pg_count = 0;
    // 目标条带分组粒度以字节为单位。
    uint32_t pg_stripe_size = 0;
    // 结构中保留批量计数字段，本实现实际使用每次调用的局部计数。
    uint64_t chunk_size = 0;
    // 暂存从公开索引表移出的旧分片，供分批遍历。
    std::map<pool_pg_id_t, blockstore_clean_db_t> old_shards;
    // 按新规则聚集对象，待全部搬完后发布。
    std::map<pool_pg_id_t, blockstore_clean_db_t> new_shards;
    // 记录暂停时正在遍历的旧分片。
    std::map<pool_pg_id_t, blockstore_clean_db_t>::iterator sh_it;
    // 记录该分片中下一条尚未搬移的对象。
    blockstore_clean_db_t::iterator obj_it;
};

// 启动一个池的清洁索引重分片，未完成时返回供上层续办的状态。
void* blockstore_impl_t::reshard_start(pool_id_t pool, uint32_t pg_count, uint32_t pg_stripe_size, uint64_t chunk_limit)
{
    // 取得该池当前规则，首次访问会建立默认设置。
    auto & settings = clean_db_settings[pool];
    // 归置组数量和分组粒度都未变化时无需搬移对象。
    if (settings.pg_count == pg_count && settings.pg_stripe_size == pg_stripe_size)
    {
        // 空指针表示调用者不必再安排后续分片工作。
        return NULL;
    }
    // 建立跨事件循环保留的迁移上下文。
    bs_reshard_state_t *st = new bs_reshard_state_t;
    // 首次调用从旧分片的起点开始遍历。
    st->state = 0;
    // 固定本次迁移的池号，避免遍历进入下一池。
    st->pool_id = pool;
    // 保存目标组数，续办时始终采用同一套映射。
    st->pg_count = pg_count;
    // 保存计算新组号所需的条带字节粒度。
    st->pg_stripe_size = pg_stripe_size;
    // 从池号对应的最小组合键开始定位旧分片。
    auto sh_it = clean_db_shards.lower_bound((st->pool_id << (64-POOL_ID_BITS)));
    // 连续取出高位池号匹配的分片，到下一池或表尾停止。
    while (sh_it != clean_db_shards.end() &&
        (sh_it->first >> (64-POOL_ID_BITS)) == st->pool_id)
    {
        // 将整棵旧索引移交迁移上下文，避免逐项复制旧表。
        st->old_shards[sh_it->first] = std::move(sh_it->second);
        // 先让迭代器前进，再移除已经移交的公开分片。
        clean_db_shards.erase(sh_it++);
    }
    // 立即执行首批搬移，零额度允许本次处理全部对象。
    bool finished = reshard_continue(st, chunk_limit);
    // 完成时上下文已经释放，只有暂停时才把指针交给调用者。
    return finished ? NULL : st;
}

// 按对象条数继续搬移，全部完成后发布新分片并销毁上下文。
bool blockstore_impl_t::reshard_continue(void *reshard_state, uint64_t chunk_limit)
{
    // 恢复上次启动或暂停时交回的迁移状态。
    bs_reshard_state_t *st = (bs_reshard_state_t*)reshard_state;
    // 每次续办重新计算本轮已搬移条数。
    uint64_t chunk_size = 0;
    // 上次因达到额度而暂停时直接恢复两个已有迭代器。
    if (st->state == 1)
        // 从尚未复制的对象续办，避免重新遍历已经完成的前缀。
        goto resume_1;
    // 逐个消费旧分片，完成一片就释放其旧索引。
    for (st->sh_it = st->old_shards.begin(); st->sh_it != st->old_shards.end(); )
    {
        // 按旧索引中的对象顺序逐项重新计算归属。
        for (st->obj_it = st->sh_it->second.begin(); st->obj_it != st->sh_it->second.end(); st->obj_it++)
        {
            // 非零批量上限达到后，在复制当前对象之前让出事件循环。
            if (chunk_limit > 0 && chunk_size >= chunk_limit)
            {
                // 保存续办标志，两个迭代器仍指向当前未处理项。
                st->state = 1;
                // 返回未完成，上层需要保留上下文并再次调用。
                return false;
            }
resume_1:
            // like map_to_pg()
            // 依据目标条带粒度和组数重新计算从一开始的归置组号。
            uint64_t pg_num = (st->obj_it->first.stripe / st->pg_stripe_size) % st->pg_count + 1;
            // 将目标池和新组号拼成分片键。
            uint64_t shard_id = (st->pool_id << (64-POOL_ID_BITS)) | pg_num;
            // 复制对象对应的清洁版本和主区位置，磁盘数据无需随索引迁移。
            st->new_shards[shard_id][st->obj_it->first] = st->obj_it->second;
            // 每搬移一个对象消耗一个本轮额度。
            chunk_size++;
        }
        // 当前旧分片已搬完，推进迭代器后释放该分片。
        st->old_shards.erase(st->sh_it++);
    }
    // 所有旧对象处理完后逐片安装新索引。
    for (auto sh_it = st->new_shards.begin(); sh_it != st->new_shards.end(); sh_it++)
    {
        // 取得公开分片表中的目标位置。
        auto & to = clean_db_shards[sh_it->first];
        // 交换整棵索引，使新分片接管已收集的对象。
        to.swap(sh_it->second);
    }
    // 分片安装完成后更新该池后续查找使用的映射参数。
    clean_db_settings[st->pool_id] = (pool_shard_settings_t){
        // 发布本次迁移采用的归置组数量。
        .pg_count = st->pg_count,
        // 发布与新分片一致的条带分组粒度。
        .pg_stripe_size = st->pg_stripe_size,
    };
    // 释放迁移期间的临时表和遍历断点，旧指针随即失效。
    delete st;
    // 通知上层本次重分片已全部结束。
    return true;
}

// 从清洁索引和脏版本链组装列表，稳定版本在前，未稳定版本在后。
void blockstore_impl_t::process_list(blockstore_op_t *op)
{
    // 旧格式不产生墓碑段，先把对应的输出条数置零。
    op->tombstone_count = 0; // the v1 store never has tombstones
    // 请求中的组号从零开始，转换为内部从一开始的分片号。
    uint32_t list_pg = op->pg_number+1;
    // 组数为零时不按归置组筛选脏版本。
    uint32_t pg_count = op->pg_count;
    // 取出按条带位置映射归置组所需的字节粒度。
    uint64_t pg_stripe_size = op->pg_alignment;
    // 下界所属索引节点用于判断是否可以限定到一个池。
    uint64_t min_inode = op->min_oid.inode;
    // 结合上界所属索引节点确定是否跨池列举。
    uint64_t max_inode = op->max_oid.inode;
    // Check PG
    // 启用组筛选时检查分组粒度下限和请求组号范围。
    if (pg_count != 0 && (pg_stripe_size < MIN_DATA_BLOCK_SIZE || list_pg > pg_count))
    {
        // 不合法的归置组参数以参数错误结束。
        op->retval = -EINVAL;
        // 销毁已构造的列表私有状态并通知调用者。
        FINISH_OP(op);
        // 校验失败后不再分配列表结果。
        return;
    }
    // Check if the DB needs resharding
    // (we don't know about PGs from the beginning, we only create "shards" here)
    // 默认扫描全部分片，能够确定单池范围时再缩小边界。
    uint64_t first_shard = 0, last_shard = UINT64_MAX;
    // 起始节点非零且两端属于同一池时才使用池内分片范围。
    if (min_inode != 0 &&
        // Check if min_inode == max_inode == pool_id<<N, i.e. this is a pool listing
        (min_inode >> (64-POOL_ID_BITS)) == (max_inode >> (64-POOL_ID_BITS)))
    {
        // 从下界高位提取已确认的目标池号。
        pool_id_t pool_id = (min_inode >> (64-POOL_ID_BITS));
        // 多归置组列举需要核对该池当前的分片规则。
        if (pg_count > 1)
        {
            // Per-pg listing
            // 查找重分片完成后发布的池设置。
            auto sh_it = clean_db_settings.find(pool_id);
            // 缺少设置、组数变化或粒度变化都会使现有分片不适合本次查询。
            if (sh_it == clean_db_settings.end() ||
                sh_it->second.pg_count != pg_count ||
                sh_it->second.pg_stripe_size != pg_stripe_size)
            {
                // Sharding mismatch
                // 让调用者待分片规则就绪后重试，避免返回错误组的对象。
                op->retval = -EAGAIN;
                // 在扫描任何分片之前交付可重试错误。
                FINISH_OP(op);
                // 规则未匹配时不继续拼装部分列表。
                return;
            }
            // 规则一致时将清洁索引扫描范围缩到指定归置组。
            first_shard = last_shard = ((uint64_t)pool_id << (64-POOL_ID_BITS)) | list_pg;
        }
        else
        {
            // Per-pool listing
            // 整池列举从池号对应的最小分片键开始。
            first_shard = ((uint64_t)pool_id << (64-POOL_ID_BITS));
            // 用下一池起点减一得到本池最后一个可能的分片键。
            last_shard = ((uint64_t)(pool_id+1) << (64-POOL_ID_BITS)) - 1;
        }
    }
    // Copy clean_db entries
    // 分别记录已收集的稳定条数和结果数组可容纳的条数。
    int stable_count = 0, stable_alloc = 0;
    // 上下界节点不同才按所选分片的总规模估算初始容量。
    if (min_inode != max_inode)
    {
        // 遍历指定键范围内的清洁索引，统计潜在结果规模。
        for (auto shard_it = clean_db_shards.lower_bound(first_shard);
            shard_it != clean_db_shards.end() && shard_it->first <= last_shard;
            shard_it++)
        {
            // 取得当前分片内按对象排序的清洁记录表。
            auto & clean_db = shard_it->second;
            // 按对象条数累计容量预算，尚未应用对象边界。
            stable_alloc += clean_db.size();
        }
    }
    // 调用者给出稳定条数目标时，以目标替换整片估算。
    if (op->list_stable_limit > 0)
    {
        // 先按请求的稳定条数安排初始容量。
        stable_alloc = op->list_stable_limit;
        // 较大的目标只限制首次分配，后续仍可按需扩容。
        if (stable_alloc > 1024*1024)
            // 初次按目标预留的容量最多为一百零四万八千五百七十六条。
            stable_alloc = 1024*1024;
    }
    // 初始估算较小时仍预留一批空间供脏版本合并。
    if (stable_alloc < 32768)
    {
        // 最少预留三万二千七百六十八个对象版本槽。
        stable_alloc = 32768;
    }
    // 按对象版本记录大小将条数换算成结果数组字节数。
    obj_ver_id *stable = (obj_ver_id*)malloc(sizeof(obj_ver_id) * stable_alloc);
    // 初次分配失败时无法提供列表缓冲。
    if (!stable)
    {
        // 向调用者报告内存不足。
        op->retval = -ENOMEM;
        // 通过列表请求的完成回调交付分配错误。
        FINISH_OP(op);
        // 没有可用数组时停止遍历。
        return;
    }
    // 清洁记录扫描额度独立于请求目标，删除导致缺额时可扩大。
    uint64_t clean_limit = op->list_stable_limit;
again:
    // 每次扩大扫描范围后从数组起点重新收集稳定版本。
    stable_count = 0;
    // 恢复调用者的原始上界，避免沿用上轮提前截断的位置。
    auto max_oid = op->max_oid;
    // 本轮尚未因清洁记录额度而提前停止。
    bool limited = false;
    // 以零作为尚未记录前一分片的初值。
    pool_pg_id_t last_shard_id = 0;
    // 从首个匹配分片开始，遍历到请求允许的末分片。
    for (auto shard_it = clean_db_shards.lower_bound(first_shard);
        shard_it != clean_db_shards.end() && shard_it->first <= last_shard;
        shard_it++)
    {
        // 取出当前分片的有序清洁对象表。
        auto & clean_db = shard_it->second;
        // 未给出对象边界时先选取整片范围。
        auto clean_it = clean_db.begin(), clean_end = clean_db.end();
        // 最小对象的任一字段非零时启用包含下界的定位。
        if (op->min_oid.inode != 0 || op->min_oid.stripe != 0)
        {
            // 从第一个不小于最小对象的位置开始复制。
            clean_it = clean_db.lower_bound(op->min_oid);
        }
        // 上界非零且不小于下界时才收紧扫描终点。
        if ((max_oid.inode != 0 || max_oid.stripe != 0) && !(max_oid < op->min_oid))
        {
            // 以首个大于最大对象的位置作为终点，使上界对象也能入选。
            clean_end = clean_db.upper_bound(max_oid);
        }
        // 逐条复制落在对象范围内的清洁版本。
        for (; clean_it != clean_end; clean_it++)
        {
            // 稳定数组已满时先扩容，再写入当前对象。
            if (stable_count >= stable_alloc)
            {
                // 清洁记录扫描阶段按原容量翻倍。
                stable_alloc *= 2;
                // 用临时指针接收扩容结果，成功后才替换数组地址。
                obj_ver_id* nst = (obj_ver_id*)realloc(stable, sizeof(obj_ver_id) * stable_alloc);
                // 扩容失败时停止本次列表组装。
                if (!nst)
                {
                    // 将清洁记录扩容失败报告为内存不足。
                    op->retval = -ENOMEM;
                    // 通知调用者本次未取得完整列表。
                    FINISH_OP(op);
                    // 错误回调后不再访问请求和结果数组。
                    return;
                }
                // 继续使用扩容后可能已经移动的数组。
                stable = nst;
            }
            // 将清洁对象作为稳定基准条目加入结果前缀。
            stable[stable_count++] = {
                // 保留对象标识，后续脏版本按它查找替换位置。
                .oid = clean_it->first,
                // 采用主区索引中的版本作为尚未合并日志时的基准。
                .version = clean_it->second.version,
            };
            // 设置正数扫描额度且累计达到额度时暂停当前分片。
            if (clean_limit > 0 && stable_count >= clean_limit)
            {
                // 只有首次触及额度才确定本轮共同的对象上界。
                if (!limited)
                {
                    // 记住有清洁记录可能尚未扫描，供删除后补足判断使用。
                    limited = true;
                    // 用最后收集的对象限制后续分片及脏索引的扫描范围。
                    max_oid = stable[stable_count-1].oid;
                }
                // 停止当前分片的内层遍历，外层仍可考察其他分片。
                break;
            }
        }
        // 有限额时逐片整理候选，防止每个分片分别占满额度。
        if (op->list_stable_limit > 0)
        {
            // To maintain the order, we have to include objects in the same range from other shards
            // 已有非零前一分片且切换分片时，需要重新排列合并后的候选。
            if (last_shard_id != 0 && last_shard_id != shard_it->first)
                // 按对象版本顺序整理来自不同分片的稳定记录。
                std::sort(stable, stable+stable_count);
            // 候选超过本轮清洁扫描额度时只保留前面的记录。
            if (stable_count > clean_limit)
                // 缩短有效前缀，后续可覆盖被舍弃的数组尾部。
                stable_count = clean_limit;
        }
        // 保存当前分片键，供下一片判断是否需要排序。
        last_shard_id = shard_it->first;
    }
    // 未设置稳定条数目标且范围跨分片时，统一整理清洁记录顺序。
    if (op->list_stable_limit == 0 && first_shard != last_shard)
    {
        // If that's not a per-PG listing, sort clean entries (already sorted if list_stable_limit != 0)
        // 为后续按对象二分替换建立有序的清洁前缀。
        std::sort(stable, stable+stable_count);
    }
    // 固定清洁前缀长度，后续新增的脏稳定版本另成一段。
    int clean_stable_count = stable_count;
    // Copy dirty_db entries (sorted, too)
    // 单独累计未稳定版本条数及其临时数组容量。
    int unstable_count = 0, unstable_alloc = 0;
    // 遇到首个未稳定版本时才分配临时结果。
    obj_ver_id *unstable = NULL;
    {
        // 脏索引以对象和版本联合排序，默认遍历其完整范围。
        auto dirty_it = dirty_db.begin(), dirty_end = dirty_db.end();
        // 给出最小对象时将脏索引起点限制到该对象。
        if (op->min_oid.inode != 0 || op->min_oid.stripe != 0)
        {
            // 以下界对象的零版本定位，保留该对象全部候选版本。
            dirty_it = dirty_db.lower_bound({
                .oid = op->min_oid,
                .version = 0,
            });
        }
        // 采用本轮有效对象上界，使脏版本与清洁候选处于相同范围。
        if ((max_oid.inode != 0 || max_oid.stripe != 0) && !(max_oid < op->min_oid))
        {
            // 查找上界对象最大版本之后的位置作为排他终点。
            dirty_end = dirty_db.upper_bound({
                .oid = max_oid,
                .version = UINT64_MAX,
            });
        }
        // 按对象及其递增版本遍历，后来的稳定记录可覆盖较早记录。
        for (; dirty_it != dirty_end; dirty_it++)
        {
            // 未指定组数时全收，否则按同一条带映射公式筛选目标组。
            if (!pg_count || ((dirty_it->first.oid.stripe / pg_stripe_size) % pg_count + 1) == list_pg) // like map_to_pg()
            {
                // 删除记录使该对象已有的稳定候选失效。
                if (IS_DELETE(dirty_it->second.state))
                {
                    // Deletions are always stable, so try to zero out two possible entries
                    // 先在清洁前缀中查找对象，把命中版本改为零。
                    if (!replace_stable(dirty_it->first.oid, 0, 0, clean_stable_count, stable))
                    {
                        // 清洁前缀未命中时再清除由脏记录新增的稳定候选。
                        replace_stable(dirty_it->first.oid, 0, clean_stable_count, stable_count, stable);
                    }
                }
                // 已稳定版本及带即时稳定意图的版本都进入列表稳定段。
                else if (IS_STABLE(dirty_it->second.state) || (dirty_it->second.state & BS_ST_INSTANT))
                {
                    // First try to replace a clean stable version in the first part of the list
                    // 若主区已有该对象，直接把清洁前缀中的版本换成当前版本。
                    if (!replace_stable(dirty_it->first.oid, dirty_it->first.version, 0, clean_stable_count, stable))
                    {
                        // Then try to replace the last dirty stable version in the second part of the list
                        // 未命中清洁前缀时，检查最近追加的稳定对象是否与当前对象相同。
                        if (stable_count > 0 && stable[stable_count-1].oid == dirty_it->first.oid)
                        {
                            // 同对象的较新版本覆盖尾项，避免重复返回稳定对象。
                            stable[stable_count-1].version = dirty_it->first.version;
                        }
                        else
                        {
                            // 新增对象前检查稳定数组是否还有空槽。
                            if (stable_count >= stable_alloc)
                            {
                                // 合并脏稳定版本时每次增加三万二千七百六十八个位置。
                                stable_alloc += 32768;
                                // 为新的稳定候选扩展原结果缓冲。
                                obj_ver_id *nst = (obj_ver_id*)realloc(stable, sizeof(obj_ver_id) * stable_alloc);
                                // 扩展失败时先处理另一个临时数组。
                                if (!nst)
                                {
                                    // 已经收集未稳定版本时需归还其独立缓冲。
                                    if (unstable)
                                        // 释放本轮暂存的未稳定数组。
                                        free(unstable);
                                    // 报告无法继续容纳脏稳定记录。
                                    op->retval = -ENOMEM;
                                    // 结束请求并把内存错误交给调用者。
                                    FINISH_OP(op);
                                    // 失败后不再追加该对象。
                                    return;
                                }
                                // 更新稳定结果缓冲地址，供后续追加使用。
                                stable = nst;
                            }
                            // 首次出现且没有清洁基准的稳定对象追加到第二段。
                            stable[stable_count++] = dirty_it->first;
                        }
                    }
                }
                // 其余非删除版本逐条保留在未稳定段。
                else
                {
                    // 未稳定数组装满或尚未分配时申请下一批位置。
                    if (unstable_count >= unstable_alloc)
                    {
                        // 按固定条数增加未稳定版本的临时容量。
                        unstable_alloc += 32768;
                        // 首次传入空指针时同时完成临时数组的初次分配。
                        obj_ver_id *nst = (obj_ver_id*)realloc(unstable, sizeof(obj_ver_id) * unstable_alloc);
                        // 未稳定数组扩容失败时无法返回完整的版本集合。
                        if (!nst)
                        {
                            // 检查已经建立的稳定结果缓冲是否需要释放。
                            if (stable)
                                // 归还稳定结果缓冲，避免把半成品交给调用者。
                                free(stable);
                            // 以内存不足结束列表操作。
                            op->retval = -ENOMEM;
                            // 通过统一完成入口交付未稳定数组分配错误。
                            FINISH_OP(op);
                            // 回调后退出，避免访问可能已被释放的请求。
                            return;
                        }
                        // 保存扩容后的未稳定数组地址。
                        unstable = nst;
                    }
                    // 按脏索引顺序保留每个未稳定对象版本，不合并同对象的不同版本。
                    unstable[unstable_count++] = dirty_it->first;
                }
            }
        }
    }
    // 有限额且新增了脏稳定记录时，需要合并两段各自有序的稳定候选。
    if (op->list_stable_limit > 0 && stable_count > clean_stable_count)
    {
        // 以清洁前缀末端为分界原地归并，恢复按对象排列的顺序。
        std::inplace_merge(stable, stable+clean_stable_count, stable+stable_count);
    }
    // Remove zeroed out stable entries
    // 用独立写游标压缩被删除记录置零后的稳定数组。
    int j = 0;
    // 逐项检查稳定候选，读游标始终沿原数组前进。
    for (int i = 0; i < stable_count; i++)
    {
        // 只保留版本非零的对象，跳过删除留下的占位项。
        if (stable[i].version != 0)
        {
            // 将有效记录顺序搬到前面的空位。
            stable[j++] = stable[i];
        }
    }
    // 以压缩后条数作为真正可返回的稳定前缀长度。
    stable_count = j;
    // 本轮曾提前截断且删除后未达到请求目标时，扩大范围重新收集。
    if (limited && stable_count < op->list_stable_limit)
    {
        // 先释放本轮未稳定结果，下一轮需按新上界重新筛选。
        free(unstable);
        // 清洁记录扫描额度翻倍，给被删除的候选补充后继对象。
        clean_limit *= 2;
        // 复用稳定数组重新扫描，避免遗漏扩大范围内的脏版本。
        goto again;
    }
    // 最终数组必须同时容纳稳定前缀和全部未稳定版本。
    if (stable_count+unstable_count > stable_alloc)
    {
        // 按两段实际条数之和确定最终所需容量。
        stable_alloc = stable_count+unstable_count;
        // 为追加未稳定尾段扩容，保留已有稳定前缀。
        obj_ver_id *nst = (obj_ver_id*)realloc(stable, sizeof(obj_ver_id) * stable_alloc);
        // 最终拼接缓冲扩容失败时不能交付分段结果。
        if (!nst)
        {
            // 如果已建立临时尾段，需要先收回该缓冲。
            if (unstable)
                // 归还暂存未稳定版本的数组。
                free(unstable);
            // 将最终结果缓冲不足报告给调用者。
            op->retval = -ENOMEM;
            // 结束请求，避免上层把部分数组当成成功结果。
            FINISH_OP(op);
            // 错误分支不再执行尾段复制。
            return;
        }
        // 使用扩容成功后的最终结果地址。
        stable = nst;
    }
    // Copy unstable entries
    // 按临时数组顺序遍历全部未稳定版本。
    for (int i = 0; i < unstable_count; i++)
    {
        // 从稳定前缀末尾依次追加未稳定条目。
        stable[j++] = unstable[i];
    }
    // 两段已合入同一缓冲，释放不再需要的临时数组。
    free(unstable);
    // 列表复用版本字段返回稳定前缀条数，供上层划分两段。
    op->version = stable_count;
    // 列表成功值是对象版本总条数，上层发送时再换算为字节。
    op->retval = stable_count+unstable_count;
    // 将最终数组的持有责任交给调用者。
    op->buf = (uint8_t*)stable;
    // 结果字段全部填妥后析构私有状态并执行完成回调。
    FINISH_OP(op);
}

void blockstore_impl_t::dump_diagnostics()
{
    journal.dump_diagnostics();
    flusher->dump_diagnostics();
}

// 设备完成结果不符合预期且调用路径无法恢复时终止进程。
void blockstore_impl_t::disk_error_abort(const char *op, int retval, int expected)
{
    // 单独识别设备返回的暂时不可用错误，此路径不会重新排队。
    if (retval == -EAGAIN)
    {
        fprintf(stderr, "EAGAIN error received from a disk %s during flush."
            " It must never happen with io_uring and indicates a kernel bug."
            " Please upgrade your kernel. Aborting.\n", op);
        // 异常的暂时不可用结果按致命设备错误退出。
        exit(1);
    }
    fprintf(stderr, "Disk %s failed: result is %d, expected %d. Can't continue, sorry :-(\n", op, retval, expected);
    // 其余错误或短完成同样终止，避免沿用不完整的写入结果。
    exit(1);
}

// 向上层提供当前按索引节点或按池汇总的空间字节表。
const std::map<uint64_t, uint64_t> & blockstore_impl_t::get_inode_space_stats()
{
    // 返回实例持有的只读引用，调用者读取时无需复制整张表。
    return inode_space_stats;
}

// 按新的池列表切换空间统计粒度，只重算发生变化的池。
void blockstore_impl_t::set_no_inode_stats(const std::vector<uint64_t> & pool_ids)
{
    // 先遍历原先关闭逐节点统计的所有池。
    for (auto & np: no_inode_stats)
    {
        // 用临时值二标记尚未在新配置中确认的旧池。
        np.second = 2;
    }
    // 逐个确认新配置要求汇总到池级别的池号。
    for (auto pool_id: pool_ids)
    {
        // 此前未关闭逐节点统计的池需要改用统一池键。
        if (!no_inode_stats[pool_id])
            // 按池汇总重新计算该池所有稳定对象的空间。
            recalc_inode_space_stats(pool_id, false);
        // 标记该池仍采用池级统计，后续清理时保留。
        no_inode_stats[pool_id] = 1;
    }
    // 再次扫描旧配置，找出新列表已不再包含的池。
    for (auto np_it = no_inode_stats.begin(); np_it != no_inode_stats.end(); )
    {
        // 仍为二的池需要恢复逐索引节点统计。
        if (np_it->second == 2)
        {
            // 按原始索引节点号重建该池的空间明细。
            recalc_inode_space_stats(np_it->first, true);
            // 推进迭代器后删除该池的汇总标记。
            no_inode_stats.erase(np_it++);
        }
        else
            // 仍需池级统计的项目保留并继续检查下一项。
            np_it++;
    }
}

// 以清洁对象为基数，再按稳定大写和删除修正目标池的空间字节数。
void blockstore_impl_t::recalc_inode_space_stats(uint64_t pool_id, bool per_inode)
{
    // 定位当前池在有序空间表中的第一个可能键。
    auto sp_begin = inode_space_stats.lower_bound((pool_id << (64-POOL_ID_BITS)));
    // 以下一池的起始键作为本次清理的排他终点。
    auto sp_end = inode_space_stats.lower_bound(((pool_id+1) << (64-POOL_ID_BITS)));
    // 先移除旧粒度下的统计，避免重算时重复累计。
    inode_space_stats.erase(sp_begin, sp_end);
    // 定位当前池的第一个清洁索引分片。
    auto sh_it = clean_db_shards.lower_bound((pool_id << (64-POOL_ID_BITS)));
    // 遍历同一池的连续分片，到下一池立即停止。
    while (sh_it != clean_db_shards.end() &&
        (sh_it->first >> (64-POOL_ID_BITS)) == pool_id)
    {
        // 每个清洁对象先按占用一个完整数据块计入基数。
        for (auto & pair: sh_it->second)
        {
            // 逐节点模式保留完整节点号，池级模式只保留高位池号。
            uint64_t space_id = per_inode ? pair.first.inode : (pool_id << (64-POOL_ID_BITS));
            // 按数据块字节数累计空间，局部写入长度不影响这一基数。
            inode_space_stats[space_id] += dsk.data_block_size;
        }
        // 当前分片统计完后继续处理下一个分片。
        sh_it++;
    }
    // 记录最近一次处理的脏对象，供同对象后续版本复用存在性。
    object_id last_oid = {};
    // 尚未处理任何稳定变化时没有可沿用的存在状态。
    bool last_exists = false;
    // 从该池最小对象版本键开始扫描脏索引。
    auto dirty_it = dirty_db.lower_bound((obj_ver_id){ .oid = { .inode = (pool_id << (64-POOL_ID_BITS)) } });
    // 按对象和版本顺序处理当前池的脏项，跨池后结束。
    while (dirty_it != dirty_db.end() && (dirty_it->first.oid.inode >> (64-POOL_ID_BITS)) == pool_id)
    {
        // 仅稳定大写和稳定删除会改变对象是否占据一个逻辑数据块。
        if (IS_STABLE(dirty_it->second.state) && (IS_BIG_WRITE(dirty_it->second.state) || IS_DELETE(dirty_it->second.state)))
        {
            // 先准备当前变化之前的对象存在状态。
            bool exists = false;
            // 同一对象有连续稳定变化时沿用上一版本处理后的结果。
            if (last_oid == dirty_it->first.oid)
            {
                // 避免每次都从清洁基准重新计算而重复增减空间。
                exists = last_exists;
            }
            else
            {
                // 第一次处理该对象时按当前分片规则找到清洁基准。
                auto & clean_db = clean_db_shard(dirty_it->first.oid);
                // 在主区索引中查找该对象的原始位置记录。
                auto clean_it = clean_db.find(dirty_it->first.oid);
                // 清洁记录存在表示基数中已经计入一个数据块。
                exists = clean_it != clean_db.end();
            }
            // 脏版本修正使用与清洁基数一致的统计键。
            uint64_t space_id = per_inode ? dirty_it->first.oid.inode : (pool_id << (64-POOL_ID_BITS));
            // 稳定大写使对象在这个版本之后存在。
            if (IS_BIG_WRITE(dirty_it->second.state))
            {
                // 仅从不存在变为存在时增加一个块，覆盖已有对象不重复计费。
                if (!exists)
                    // 向目标统计键增加完整数据块的字节数。
                    inode_space_stats[space_id] += dsk.data_block_size;
                // 记住本次大写产生的存在状态，供后续版本使用。
                last_exists = true;
            }
            else
            {
                // 稳定删除只有在对象原先存在时才扣减空间。
                if (exists)
                {
                    // 取得该节点或池当前累计的空间字节数。
                    auto & sp = inode_space_stats[space_id];
                    // 扣除一块后仍有其他对象时保留统计项。
                    if (sp > dsk.data_block_size)
                        // 从累计值中减去一个完整数据块。
                        sp -= dsk.data_block_size;
                    else
                        // 最后一个对象消失时移除该统计键，避免留下空项。
                        inode_space_stats.erase(space_id);
                }
                // 删除之后同一对象再次大写需要重新增加空间。
                last_exists = false;
            }
            // 保存刚处理的对象标识，下一条稳定变化据此判断是否切换对象。
            last_oid = dirty_it->first.oid;
        }
        // 无论当前脏项是否影响空间，都推进到下一个版本。
        dirty_it++;
    }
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

uint64_t blockstore_impl_t::get_live_entries()
{
    return used_blocks;
}

uint64_t blockstore_impl_t::get_live_memory()
{
    uint64_t used = 0;
    for (auto & kv: clean_db_shards)
    {
        used += kv.second.size() * sizeof(blockstore_clean_db_t::value_type);
    }
    return used;
}

uint64_t blockstore_impl_t::get_garbage_entries()
{
    return dirty_db.size();
}

uint64_t blockstore_impl_t::get_garbage_memory()
{
    return (sizeof(obj_ver_id) + sizeof(dirty_entry) + 32) * dirty_db.size();
}

} // namespace v1
