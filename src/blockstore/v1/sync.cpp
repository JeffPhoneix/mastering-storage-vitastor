// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "impl.h"
#include "internal.h"

namespace v1 {

// 本批只有小写或删除，日志中已有对应记录。
#define SYNC_HAS_SMALL 1
// 本批含大写，补记日志前先处理数据设备同步。
#define SYNC_HAS_BIG 2
// 数据同步已排队，等待完成回调把状态推进一格。
#define SYNC_DATA_SYNC_SENT 3
// 数据同步已完成或按配置跳过，可以为大写分配日志空间。
#define SYNC_DATA_SYNC_DONE 4
// 本批已登记日志扇区写，仍需等待有序完成通知。
#define SYNC_JOURNAL_WRITE_SENT 5
// 本批日志扇区已写完，接下来检查是否需要同步日志设备。
#define SYNC_JOURNAL_WRITE_DONE 6
// 日志设备同步已排队，完成前不能确认本批版本。
#define SYNC_JOURNAL_SYNC_SENT 7
// 本批所需的同步阶段已经结束，可以更新脏版本状态。
#define SYNC_DONE 8

// 推进普通或选择性同步，按数据、日志记录、日志同步的顺序跨回调续办。
int blockstore_impl_t::continue_sync(blockstore_op_t *op)
{
    // 全部写都采用立即提交时，写完成路径已经承担同步职责。
    if (immediate_commit == IMMEDIATE_ALL)
    {
        // We can return immediately because sync is only dequeued after all previous writes
        // 本次无需再接管待同步列表，直接向调用者报告成功。
        op->retval = 0;
        // 释放私有状态后调用完成回调，回调可以立即删除请求。
        FINISH_OP(op);
        // 通知提交循环移除已结束的同步请求。
        return 2;
    }
    // 只有首次进入才确定批次，等待资源后重入仍沿用原来的版本集合。
    if (PRIV(op)->op_state == 0)
    {
        // 同步已开始执行，停机检查可为后来积累的写再次安排同步。
        stop_sync_submitted = false;
        // 两个私有列表都为空才接管全局写，选择性同步已预装自己的范围。
        if (!PRIV(op)->sync_big_writes.size() && !PRIV(op)->sync_small_writes.size())
        {
            // Take over all unsynced writes. selective_sync() pre-fills the
            // lists with an explicitly selected subset and keeps the rest.
            // 仅扣除已写完且本次取走的大写，仍在写入的预留计数继续保留。
            unsynced_big_write_count -= unsynced_big_writes.size();
            // 让本请求持有尚需补记日志的大写版本。
            PRIV(op)->sync_big_writes.swap(unsynced_big_writes);
            // 一并接管已有日志记录的小写和删除，后续新写另入全局列表。
            PRIV(op)->sync_small_writes.swap(unsynced_small_writes);
            // 清空交换回来的容器，供下一批写完成时登记。
            unsynced_big_writes.clear();
            unsynced_small_writes.clear();
        }
        // 混合批次也先走大写路径，最后一次日志同步同时覆盖小写。
        if (PRIV(op)->sync_big_writes.size() > 0)
            PRIV(op)->op_state = SYNC_HAS_BIG;
        // 只有小写或删除时无需同步数据设备中的新大写块。
        else if (PRIV(op)->sync_small_writes.size() > 0)
            PRIV(op)->op_state = SYNC_HAS_SMALL;
        else
            // 空批次直接进入统一完成路径，不发起设备操作。
            PRIV(op)->op_state = SYNC_DONE;
    }
    // 小写的数据和描述已经进入日志，只需检查尾扇区是否还有待写内容。
    if (PRIV(op)->op_state == SYNC_HAS_SMALL)
    {
        // No big writes, just fsync the journal
        // 尾扇区仍脏时，先把尚留在内存中的记录交给日志写路径。
        if (journal.sector_info[journal.cur_sector].dirty)
        {
            // Write out the last journal sector if it happens to be dirty
            // 缺少一个提交槽就登记 WAIT_SQE，保留当前阶段等待重试。
            BS_SUBMIT_CHECK_SQES(1);
            // 登记本请求对尾扇区的完成依赖，同批已有写时可共用它。
            prepare_journal_sector_write(journal.cur_sector, op);
            // 等日志写回调按提交顺序解除全部依赖后再进入同步阶段。
            PRIV(op)->op_state = SYNC_JOURNAL_WRITE_SENT;
            // 请求留在队列，不能在扇区写完成前确认。
            return 1;
        }
        else
        {
            // 尾扇区无需补写，直接检查日志设备的同步要求。
            PRIV(op)->op_state = SYNC_JOURNAL_WRITE_DONE;
        }
    }
    // 大写数据单独放在数据设备上，日志稍后才记录它的位置。
    if (PRIV(op)->op_state == SYNC_HAS_BIG)
    {
        // 1st step: fsync data
        // 配置要求数据同步时，先等数据设备确认再生成大写日志。
        if (!disable_data_fsync)
        {
            // 取不到提交槽时停在本阶段，下一轮重新申请。
            BS_SUBMIT_GET_SQE(sqe, data);
            // 对数据文件准备仅同步数据及必要元数据的请求。
            io_uring_prep_fsync(sqe, dsk.data_fd, IORING_FSYNC_DATASYNC);
            // 同步操作没有传输字节，通用完成处理据此期望返回零。
            data->iov = { 0 };
            // 回调核对设备结果，最后一个在途操作结束时推进状态并唤醒循环。
            data->callback = [this, op](ring_data_t *data) { handle_write_event(data, op); };
            // 本阶段没有待释放的日志扇区，清除通用回调使用的范围。
            PRIV(op)->min_flushed_journal_sector = PRIV(op)->max_flushed_journal_sector = 0;
            // 当前只需等待这一次数据同步。
            PRIV(op)->pending_ops = 1;
            // 回调递增此状态后才允许进入大写日志准备阶段。
            PRIV(op)->op_state = SYNC_DATA_SYNC_SENT;
            // 保留请求，等待数据同步结果。
            return 1;
        }
        else
        {
            // 已禁用数据同步，沿用完成后的路径继续准备日志。
            PRIV(op)->op_state = SYNC_DATA_SYNC_DONE;
        }
    }
    // 数据阶段已结束，先模拟整批日志布局，避免只写入一部分记录。
    if (PRIV(op)->op_state == SYNC_DATA_SYNC_DONE)
    {
        // 2nd step: Data device is synced, prepare & write journal entries
        // Check space in the journal and journal memory buffers
        // 从当前环形日志位置开始累计磁盘空间、缓冲槽和待写扇区需求。
        blockstore_journal_check_t space_check(this);
        // 任一记录无法安放就停止本批实际编码。
        bool space_ok = true;
        // 启用数据校验后，记录尾部长度取决于写入区间覆盖的校验块。
        if (dsk.csum_block_size)
        {
            // More complex check because all journal entries have different lengths
            // 逐个版本推进同一个空间检查器，保留前面记录占用的扇区位置。
            for (auto & sbw: PRIV(op)->sync_big_writes)
            {
                // 按对象和版本取回原写范围，不能套用对象的最新版本。
                auto & dirty_entry = dirty_db.at(sbw);
                // 用块内字节偏移和长度计算位图及校验数据所占字节数。
                uint64_t dyn_size = dsk.dirty_dyn_size(dirty_entry.offset, dirty_entry.len);
                // 每次试放一个大写记录，数据已在数据设备上，日志后面无需另留载荷。
                if (!space_check.check_available(op, 1, sizeof(journal_entry_big_write) + dyn_size, 0))
                {
                    // 保留检查器给出的等待原因或放弃标志，转入统一失败分支。
                    space_ok = false;
                    break;
                }
            }
        }
        // 无分块校验时每条记录都是固定头加位图，可按大写条目数一次预检。
        else if (!space_check.check_available(op, PRIV(op)->sync_big_writes.size(),
            sizeof(journal_entry_big_write) + dsk.clean_entry_bitmap_size, 0))
        {
            space_ok = false;
        }
        // 预检未通过时尚未写入本批大写记录，仍可等待或完整归还版本。
        if (!space_ok)
        {
            // 日志已满且刷写器没有可推进的工作，继续占有这些版本无法解除等待。
            if (space_check.give_up)
            {
                // Return everything back
                // 归还大写时补回移交批次时扣掉的日志预留计数。
                unsynced_big_write_count += PRIV(op)->sync_big_writes.size();
                // 把同步期间新完成的大写接到原批次之后，保留两批的先后顺序。
                PRIV(op)->sync_big_writes.insert(PRIV(op)->sync_big_writes.end(),
                    unsynced_big_writes.begin(), unsynced_big_writes.end());
                // 将合并后的大写列表交回全局，后续同步可以重新选取。
                PRIV(op)->sync_big_writes.swap(unsynced_big_writes);
                // 清掉交换回来的新写副本，避免私有列表继续持有重复条目。
                PRIV(op)->sync_big_writes.clear();
                // 同批小写和删除也尚未确认，连同期间新增的条目一起归还。
                PRIV(op)->sync_small_writes.insert(PRIV(op)->sync_small_writes.end(),
                    unsynced_small_writes.begin(), unsynced_small_writes.end());
                // 恢复全局小写列表，使下一次同步仍能覆盖这些日志记录。
                PRIV(op)->sync_small_writes.swap(unsynced_small_writes);
                // 释放本请求对交换回来那份小写列表的持有。
                PRIV(op)->sync_small_writes.clear();
                // 告知上层本次同步未完成，需要另行重试。
                op->retval = -EAGAIN;
                // 先归还版本再通知调用者，回调可以立即重新调度同步。
                FINISH_OP(op);
                // 失败结果已经交付，移除这一次请求。
                return 2;
            }
            // 缓冲槽或可回收空间暂时不足，保留私有批次等待条件变化。
            return 0;
        }
        // Check SQEs. Don't bother about merging, submit each journal sector as a separate request
        // 按预估扇区数检查提交槽，槽位不足时不修改实际日志。
        BS_SUBMIT_CHECK_SQES(space_check.sectors_to_write);
        // Prepare and submit journal entries
        // 按本批持有的版本顺序生成大写记录。
        auto it = PRIV(op)->sync_big_writes.begin();
        // 统计登记过写依赖的扇区数，最后与预检结果核对。
        int s = 0;
        // 每轮完整编码一个版本，直到所有大写都能由日志定位。
        while (it != PRIV(op)->sync_big_writes.end())
        {
            // 从该版本的脏记录读取数据位置和附加信息。
            auto & dirty_entry = dirty_db.at(*it);
            // 按实际写入范围计算本条记录固定头以外的字节数。
            uint64_t dyn_size = dsk.dirty_dyn_size(dirty_entry.offset, dirty_entry.len);
            // 当前扇区装不下整条记录且仍有脏内容时，换扇区前先安排写出。
            if (!journal.entry_fits(sizeof(journal_entry_big_write) + dyn_size) &&
                journal.sector_info[journal.cur_sector].dirty)
            {
                // 将旧扇区加入本请求必须等待的日志写集合。
                prepare_journal_sector_write(journal.cur_sector, op);
                // 计入因记录跨越扇区边界而结束的这一扇区。
                s++;
            }
            // 必要时换到新扇区，并把即时稳定语义编码到大写日志类型中。
            journal_entry_big_write *je = (journal_entry_big_write*)prefill_single_journal_entry(
                journal, (dirty_entry.state & BS_ST_INSTANT) ? JE_BIG_WRITE_INSTANT : JE_BIG_WRITE,
                sizeof(journal_entry_big_write) + dyn_size
            );
            // 记下日志内的扇区字节偏移，清除脏版本时按此位置解除引用。
            auto jsec = dirty_entry.journal_sector = journal.sector_info[journal.cur_sector].offset;
            // 分别检查日志是否绕回起点，确保新记录落在当前已占用区间。
            assert(journal.next_free >= journal.used_start
                ? (jsec >= journal.used_start && jsec < journal.next_free)
                : (jsec >= journal.used_start || jsec < journal.next_free));
            // 每个脏版本持有一个扇区引用，尚有引用时不能裁掉该扇区。
            journal.used_sectors[journal.sector_info[journal.cur_sector].offset]++;
#ifdef BLOCKSTORE_DEBUG
            printf(
                "journal offset %08jx is used by %jx:%jx v%ju (%ju refs)\n",
                dirty_entry.journal_sector, it->oid.inode, it->oid.stripe, it->version,
                journal.used_sectors[journal.sector_info[journal.cur_sector].offset]
            );
#endif
            // 回放用对象标识和版本号重建这条脏记录的键。
            je->oid = it->oid;
            je->version = it->version;
            // 保存对象块内的起始字节和写入长度，供回放恢复有效范围。
            je->offset = dirty_entry.offset;
            je->len = dirty_entry.len;
            // 记录数据设备上的字节位置，日志无需重复保存大写数据。
            je->location = dirty_entry.location;
            // 外置动态区先跳过内存引用计数，内联动态区则直接复制字段中的字节。
            memcpy((void*)(je+1), (alloc_dyn_data
                ? (uint8_t*)dirty_entry.dyn_data+sizeof(int) : (uint8_t*)&dirty_entry.dyn_data), dyn_size);
            // 固定字段和动态尾部都填完后才能计算整条日志的校验值。
            je->crc32 = je_crc32((journal_entry*)je);
            // 下一条记录会把本条校验值写入前驱字段，供回放检查连续性。
            journal.crc32_last = je->crc32;
            // 当前版本的日志和引用已登记完毕，继续编码下一版本。
            it++;
        }
        // 循环只在换扇区时安排写出，最后一个扇区还需单独登记。
        prepare_journal_sector_write(journal.cur_sector, op);
        // 把尾扇区也算入本批日志写依赖。
        s++;
        // 实际跨过的扇区数量必须与提交槽预检一致。
        assert(s == space_check.sectors_to_write);
        // 全部日志写依赖解除后，回调才把状态推进到 WRITE_DONE。
        PRIV(op)->op_state = SYNC_JOURNAL_WRITE_SENT;
        // 本轮只完成排队，继续保留同步请求。
        return 1;
    }
    // 大写和小写路径在日志写阶段结束后汇合。
    if (PRIV(op)->op_state == SYNC_JOURNAL_WRITE_DONE)
    {
        // 日志设备要求显式同步时，扇区写完成还不足以确认本批。
        if (!disable_journal_fsync)
        {
            // 缺少提交槽时保留日志已写完的状态，重入无需重新编码。
            BS_SUBMIT_GET_SQE(sqe, data);
            // 对日志文件发起数据同步，覆盖本批已写出的记录。
            io_uring_prep_fsync(sqe, dsk.journal_fd, IORING_FSYNC_DATASYNC);
            // 将通用完成检查的期望返回字节数设为零。
            data->iov = { 0 };
            // 设备同步完成后由通用写回调推进状态，异常结果走磁盘错误退出路径。
            data->callback = [this, op](ring_data_t *data) { handle_write_event(data, op); };
            // 扇区写阶段已解除引用范围，本次同步不再释放那些扇区。
            PRIV(op)->min_flushed_journal_sector = PRIV(op)->max_flushed_journal_sector = 0;
            // 仅剩日志设备的这一个同步完成事件。
            PRIV(op)->pending_ops = 1;
            // 完成回调递增状态后才会进入 SYNC_DONE。
            PRIV(op)->op_state = SYNC_JOURNAL_SYNC_SENT;
            // 在收到日志同步结果之前保持请求在队。
            return 1;
        }
        else
        {
            // 配置已免除日志同步，当前轮即可进入确认阶段。
            PRIV(op)->op_state = SYNC_DONE;
        }
    }
    // 所有配置要求的设备阶段都结束后才更新版本工作流。
    if (PRIV(op)->op_state == SYNC_DONE)
    {
        // 逐个确认本批版本、解除后继依赖，最后通知同步调用者。
        ack_sync(op);
        // 回调已经执行，提交循环可以移除本请求。
        return 2;
    }
    // 仍停在已发送状态时等待回调，避免重复提交同一阶段。
    return 1;
}

// 把本批写从已写完推进到已同步，并尝试稳定满足顺序要求的即时版本。
void blockstore_impl_t::ack_sync(blockstore_op_t *op)
{
    // Handle states
    // 大写、小写和删除共用同一套版本确认及后继唤醒规则。
    auto mark_sync = [&](obj_ver_id & ov)
    {
        // 本批接管的对象版本应仍在脏表中，按精确键修改其状态。
        auto dirty_it = dirty_db.find(ov);
        // 只有大写完成同步才能解除后续写对这块新数据的等待。
        bool is_big = ((dirty_it->second.state & BS_ST_TYPE_MASK) == BS_ST_BIG_WRITE);
        // 只替换工作流位，保留写入类型和即时稳定标志。
        dirty_it->second.state = ((dirty_it->second.state & ~BS_ST_WORKFLOW_MASK) | BS_ST_SYNCED);
        // 零表示尚未找到可以尝试自动稳定的版本。
        uint64_t stable_ver = 0;
        // 删除和带 INSTANT 标志的写无需另等显式稳定化请求。
        if (IS_INSTANT(dirty_it->second.state))
        {
            // 先以当前版本为候选，后面还可能有先完成同步的即时版本。
            stable_ver = ov.version;
        }
        else
        {
            // 普通写已跨过同步阶段，扣除为未同步普通写保留的计数。
            unstable_unsynced--;
            // 同一版本不能重复释放未同步写的预留。
            assert(unstable_unsynced >= 0);
            // 日志空间预留需求已变化，唤醒等待者重新计算。
            wakeup_wait_journal();
        }
        // 从同一对象的下一版本开始检查依赖。
        dirty_it++;
        // 按版本递增扫描后继，越过对象边界就结束。
        while (dirty_it != dirty_db.end() && dirty_it->first.oid == ov.oid)
        {
            // 仅在本次大写仍是最近的大写前驱时解除 WAIT_BIG。
            if (is_big && (dirty_it->second.state & BS_ST_WORKFLOW_MASK) == BS_ST_WAIT_BIG)
            {
                // 允许等待中的后继写继续提交，同时保留其操作类型。
                dirty_it->second.state = (dirty_it->second.state & ~BS_ST_WORKFLOW_MASK) | BS_ST_IN_FLIGHT;
            }
            // 后继即时写可能先于当前版本同步完成，此时重新尝试推进稳定边界。
            else if ((dirty_it->second.state & BS_ST_WORKFLOW_MASK) == BS_ST_SYNCED &&
                IS_INSTANT(dirty_it->second.state))
            {
                // 按升序覆盖候选，留下已发现的最高即时同步版本。
                stable_ver = dirty_it->first.version;
            }
            // 遇到下一次大写后，更晚的小写依赖的是新的数据块。
            if (IS_BIG_WRITE(dirty_it->second.state))
            {
                // Small writes after the next big write wait for that one
                // 停止释放 WAIT_BIG，但仍继续寻找后面的即时稳定候选。
                is_big = false;
            }
            // 检查同对象的下一个较高版本。
            dirty_it++;
        }
        // 没有即时候选时，普通写留在 SYNCED 等待显式稳定化。
        if (stable_ver != 0)
        {
            // 交给稳定化逻辑复查所有前驱，避免越过尚未同步的版本。
            mark_stable((obj_ver_id){ .oid = ov.oid, .version = stable_ver });
        }
    };
    // 先确认本批大写，使依赖新数据块的后继写能够继续。
    for (auto & ov: PRIV(op)->sync_big_writes)
    {
#ifdef BLOCKSTORE_DEBUG
        printf("Ack sync big %jx:%jx v%ju\n", ov.oid.inode, ov.oid.stripe, ov.version);
#endif
        // 更新该大写的工作流并检查同对象的后继依赖。
        mark_sync(ov);
    }
    // 再确认本批小写和删除，覆盖仅同步日志的批次。
    for (auto & ov: PRIV(op)->sync_small_writes)
    {
#ifdef BLOCKSTORE_DEBUG
        printf("Ack sync small %jx:%jx v%ju\n", ov.oid.inode, ov.oid.stripe, ov.version);
#endif
        // 对该日志版本执行同步记账及必要的自动稳定化。
        mark_sync(ov);
    }
    // 两类版本都已更新，调用者可以继续安排显式稳定化。
    op->retval = 0;
    // 析构私有批次并回调，选择性同步在这里进入拆分请求的完成汇合。
    FINISH_OP(op);
}

} // namespace v1
