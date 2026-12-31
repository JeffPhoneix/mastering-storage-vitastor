// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "blockstore_impl.h"
#include "blockstore_internal.h"

// 推进普通同步请求，只有共享同步流程完成后才向调用方应答。
int blockstore_impl_t::continue_sync(blockstore_op_t *op)
{
    // 尚未进入异步等待阶段时初始化结果，重入等待阶段须保留原有日志序号。
    if (!PRIV(op)->op_state)
    {
        // 普通同步成功返回零，不返回同步的字节数。
        op->retval = 0;
        // 零表示本轮尚未截取需要确认持久化的日志序号。
        PRIV(op)->lsn = 0;
    }
    // 普通同步直接使用从零开始的状态编号。
    int res = do_sync(op, 0);
    // 返回二才表示无需继续等待提交资源或磁盘完成通知。
    if (res == 2)
    {
        // 先销毁私有状态再回调，调用者可以在回调中释放请求。
        FINISH_OP(op);
    }
    // 将调度状态交还事件循环，未完成的普通同步会阻挡本轮后续普通同步。
    return res;
}

// 判断已完成的写入中是否还有按配置需要发起同步的部分，在途同步另行检查。
bool blockstore_impl_t::has_unsynced()
{
    // 数据区启用同步且积累了数据写入时，需要同步数据文件。
    bool data = (!dsk.disable_data_fsync && unsynced_data_write_count);
    // 小写入使用日志缓冲区，其同步需求由日志设备的开关控制。
    bool buffer = (!dsk.disable_journal_fsync && unsynced_buffer_write_count);
    // 元数据块写回调累计的写入次数只有在启用元数据同步时才构成待办。
    bool meta = (!dsk.disable_meta_fsync && unsynced_meta_write_count);
    // 任一类仍需同步，前台请求、后台刷写或停机检查就不能跳过这批写。
    return data || buffer || meta;
}

// 为一批待同步写准备去重后的异步请求，完成回调直接扣减调用者持有的等待计数。
bool blockstore_impl_t::submit_fsyncs(int & wait_count)
{
    // 按元数据、缓冲区、数据的顺序计算所需槽位，后两类按前面有写入的文件描述符去重。
    int n = (unsynced_meta_write_count > 0 && !dsk.disable_meta_fsync ? 1 : 0) +
        (unsynced_buffer_write_count > 0 && !dsk.disable_journal_fsync &&
            (!unsynced_meta_write_count || dsk.journal_fd != dsk.meta_fd) ? 1 : 0) +
        (unsynced_data_write_count > 0 && !dsk.disable_data_fsync &&
            (!unsynced_meta_write_count || dsk.data_fd != dsk.meta_fd) &&
            (!unsynced_buffer_write_count || dsk.data_fd != dsk.journal_fd) ? 1 : 0);
    // 准备任何同步项之前先核对整批容量，避免只发出部分设备的同步请求。
    if (ringloop->space_left() < n)
    {
        // 保留所有未同步写计数，调用者等提交队列腾出空间后重试。
        return false;
    }
    // 按开关和描述符过滤后没有需要单独发出的同步项。
    if (!n)
    {
        // 空批次无需回调，直接报告准备成功并保留现有写计数。
        return true;
    }
    // 各设备共用完成处理，调用方必须让等待计数存活到最后一个回调结束。
    auto cb = [this, & wait_count](ring_data_t *data)
    {
        // 同步成功应返回零，任何非零完成结果都无法兑现持久化承诺。
        if (data->res != 0)
            // 磁盘同步失败直接终止进程，不按提交槽位不足的路径重试。
            disk_error_abort("sync meta", data->res, 0);
        // 从实例级在途数扣除这一项，让其他同步请求重新判断是否还需等待。
        fsyncs_inflight--;
        // 只扣减发起本批请求的前台操作或后台协程所持的计数。
        wait_count--;
        // 每个已登记的同步项只能消耗一次等待名额。
        assert(wait_count >= 0);
        // Always wake up - syncs waiting for somebody else's fsync to complete
        // must retry as soon as any fsync finishes
        // 每完成一项就唤醒事件循环，让本批和依赖其他批次的等待者都能复查。
        ringloop->wakeup();
    };
    // 元数据写已完成且要求显式同步时，优先为元数据文件准备请求。
    if (unsynced_meta_write_count > 0 && !dsk.disable_meta_fsync)
    {
        // fsync meta
        // 从已核对过容量的提交队列取出元数据同步槽位。
        io_uring_sqe *sqe = get_sqe();
        // 整批容量预检通过后，此处应能取得提交项。
        assert(sqe);
        // 取出该槽位关联的完成上下文，供事件循环分发同步结果。
        ring_data_t *data = ((ring_data_t*)sqe->user_data);
        // 对元数据文件准备数据同步，确保此前写入的堆记录进入本次同步范围。
        io_uring_prep_fsync(sqe, dsk.meta_fd, IORING_FSYNC_DATASYNC);
        // 同步操作不传输用户缓冲区，清空完成上下文中的向量。
        data->iov = { 0 };
        // 元数据同步完成后通过共享回调更新两级等待计数。
        data->callback = cb;
        // 本批必须再等待一次元数据同步完成。
        wait_count++;
        // 提前登记全局在途项，使随后看到写计数已清零的请求仍能发现它。
        fsyncs_inflight++;
    }
    // 缓冲区需要同步时，若元数据也有写入且共用描述符，就省去重复同步。
    if (unsynced_buffer_write_count > 0 && !dsk.disable_journal_fsync &&
        (!unsynced_meta_write_count || dsk.journal_fd != dsk.meta_fd))
    {
        // fsync buffer
        // 为需要单独同步的日志缓冲区取得提交槽位。
        io_uring_sqe *sqe = get_sqe();
        // 缓冲区分支的取槽条件应与批次容量计算一致。
        assert(sqe);
        // 使用该日志同步项自己的完成上下文接收结果。
        ring_data_t *data = ((ring_data_t*)sqe->user_data);
        // 缓冲区数据写在日志文件上，因此对 journal_fd 发起数据同步。
        io_uring_prep_fsync(sqe, dsk.journal_fd, IORING_FSYNC_DATASYNC);
        // 日志同步没有读写载荷，清除槽位中原有的缓冲区信息。
        data->iov = { 0 };
        // 将日志同步结果交给同一批次的完成处理。
        data->callback = cb;
        // 本批还须等日志文件的同步结果，不能只等元数据完成。
        wait_count++;
        // 其他前台同步也要能观察到这笔在途日志同步。
        fsyncs_inflight++;
    }
    // 数据区要求同步时，分别排除与有写入的元数据区或缓冲区共用描述符的情况。
    if (unsynced_data_write_count > 0 && !dsk.disable_data_fsync &&
        (!unsynced_meta_write_count || dsk.data_fd != dsk.meta_fd) &&
        (!unsynced_buffer_write_count || dsk.data_fd != dsk.journal_fd))
    {
        // fsync data
        // 为未被前两类覆盖的数据文件取得独立提交项。
        io_uring_sqe *sqe = get_sqe();
        // 预检计入了该数据同步项，取槽失败意味着容量假设被破坏。
        assert(sqe);
        // 取出数据文件同步专用的完成上下文。
        ring_data_t *data = ((ring_data_t*)sqe->user_data);
        // 对数据文件准备数据同步，覆盖此前完成的数据区写入。
        io_uring_prep_fsync(sqe, dsk.data_fd, IORING_FSYNC_DATASYNC);
        // 数据同步只等待设备结果，无须保留读写向量。
        data->iov = { 0 };
        // 数据文件完成时也通过共享回调唤醒等待者。
        data->callback = cb;
        // 将独立的数据文件同步计入本批尚未收到的完成数。
        wait_count++;
        // 让全局在途数覆盖本批最后一种可能的同步请求。
        fsyncs_inflight++;
    }
    // 非空批次已全部准备，三类已累计写入从此归入本批，后续完成的写另行计数。
    unsynced_data_write_count = 0;
    unsynced_buffer_write_count = 0;
    unsynced_meta_write_count = 0;
    // 这里只确认准备成功，实际提交和设备完成仍由事件循环推进。
    return true;
}

// 在普通同步和版本操作之间共用同步状态机，按本批开始时的完成序号确认持久化进度。
int blockstore_impl_t::do_sync(blockstore_op_t *op, int base_state)
{
    // 减去调用方的状态基数，普通同步用零，稳定和回滚用三。
    int op_state = PRIV(op)->op_state - base_state;
    // 已经准备过本批同步，重入时只检查剩余完成数，不能重新截取日志序号。
    if (op_state == 1) goto resume_1;
    // 相对状态二直接登记持久化进度，跳过提交和等待检查。
    if (op_state == 2) goto resume_2;
    // 其余入口只能是尚未开始本轮同步的初始状态。
    assert(!op_state);
    // 后台刷写协程正在组织或等待同步时，前台暂不接管这批写入。
    if (flusher->get_syncing_buffer())
    {
        // Wait for flusher-initiated sync
        // 保持初始状态，后续调度重新检查后台同步是否已经结束。
        return 0;
    }
    // 没有需要新发起的同步时，还要检查此前批次是否已收到设备完成通知。
    if (!has_unsynced())
    {
        // 全局在途数覆盖其他请求已接管、因而不再计入未同步写次数的写入。
        if (fsyncs_inflight > 0)
        {
            // Counters were already zeroed by the previous sync/stabilize, but its
            // fsync is still in flight and our writes may be inside it. Completing
            // now would falsely promise durability - wait for the fsync to finish
            // and re-check. The fsync completion callback wakes the loop up
            // 等任一同步完成回调唤醒后重新判断，当前请求尚无自己的在途项。
            return 0;
        }
        // Nothing is unsynced and no fsync is in flight - we can return immediately
        // because sync only syncs previous writes
        // 没有在途同步时，清除因禁用对应同步而保留下来的写入计数。
        unsynced_data_write_count = unsynced_buffer_write_count = unsynced_meta_write_count = 0;
        // 不必为尚未完成的写额外等待，外层可以立即应答。
        return 2;
    }
    // 新批次开始前不应残留上次提交尝试的日志序号。
    assert(!PRIV(op)->lsn);
    // 固定当前连续完成的日志序号上界，等待期间新完成的写不能据此一并确认。
    PRIV(op)->lsn = heap->get_completed_lsn();
    // 将请求私有的在途计数交给完成回调，整批槽位不足时不会准备任何同步项。
    if (!submit_fsyncs(PRIV(op)->pending_ops))
    {
        // 此次未发出同步，丢弃快照，待重试时重新取得完成上界。
        PRIV(op)->lsn = 0;
        // 至少空出一个槽位就允许重试，届时仍会核对整批所需容量。
        PRIV(op)->wait_detail = 1;
        // 让提交队列按可用槽位检查等待条件。
        PRIV(op)->wait_for = WAIT_SQE;
        // 返回无法提交，外层恢复本轮提交位置并保留请求。
        return 0;
    }
resume_1:
    // 各文件可以乱序完成，只有本批所有回调都已扣减计数才能继续。
    if (PRIV(op)->pending_ops > 0)
    {
        // 记录等待阶段，普通同步恢复到状态一，版本操作恢复到状态四。
        PRIV(op)->op_state = base_state+1;
        // 保留已准备的同步项和请求私有状态，等待设备完成回调。
        return 1;
    }
resume_2:
    // 按快照推进堆的持久化边界，依序应用此前尚未生效的压缩排队和回收操作。
    heap->mark_lsn_fsynced(PRIV(op)->lsn);
    // 本批已完成，由普通同步或版本操作的外层入口负责最终回调。
    return 2;
}
