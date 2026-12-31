// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "impl.h"
#include "internal.h"

namespace v1 {

// 从真实写游标建立一份可连续试排多组日志记录的空间检查状态。
blockstore_journal_check_t::blockstore_journal_check_t(blockstore_impl_t *bs)
{
    // 借用所属存储实例，后续检查还要读取槽状态并向刷写器申请回收。
    this->bs = bs;
    // 尚未把任何扇区计入调用者需要准备的写请求数。
    sectors_to_write = 0;
    // 以日志区内下一段空闲空间的字节偏移作为试排起点。
    next_pos = bs->journal.next_free;
    // 先尝试在当前内存槽中继续追加记录。
    next_sector = bs->journal.cur_sector;
    // 用负值表示尚未选定本批首个容纳记录的槽。
    first_sector = -1;
    // 保留当前扇区已占用的字节数，避免把已有记录算作空位。
    next_in_pos = bs->journal.in_sector_pos;
    // 写游标位于占用起点右侧时，仍可先向日志区末尾扩展。
    right_dir = next_pos >= bs->journal.used_start;
    // 只有空间不足且刷写器无法推进时才要求上层放弃本次请求。
    give_up = false;
}

// Check if we can write <required> entries of <size> bytes and <data_after> data bytes after them to the journal
// 试排一组等长记录和额外字节预算，失败时区分等待资源与交回上层重试。
int blockstore_journal_check_t::check_available(blockstore_op_t *op, int entries_required, int size, int data_after)
{
    // 记住本次起始槽，跨次试排共用该槽时只计算一次扇区写。
    uint64_t prev_next = next_sector;
    // 单独递减待放置条数，保留原始批量供容量异常报告使用。
    int required = entries_required;
    // 每轮尽量填满一个扇区，余下记录必须从下一个扇区重新排放。
    while (1)
    {
        // Must match journal_t::entry_fits()
        // 仍在真实写位置时，已提交且禁止覆写或仍有写引用的扇区不能再接收记录。
        int fits = next_pos == bs->journal.next_free && bs->journal.sector_info[next_sector].written &&
            (bs->journal.no_same_sector_overwrites || bs->journal.sector_info[next_sector].flush_count > 0)
            ? 0
            : (bs->journal.block_size - next_in_pos) / size;
        // 只有剩余字节能容纳完整记录时才推进扇区内游标。
        if (fits > 0)
        {
            // 最后一个扇区可能还有余量，留给同一检查对象的下一组记录。
            if (fits > required)
            {
                fits = required;
            }
            // 首次找到可用位置后记下槽号，后续绕回这里就会覆盖本批记录。
            if (first_sector == -1)
            {
                first_sector = next_sector;
            }
            // 扣除本轮已排入的条数，余数决定是否还要换扇区。
            required -= fits;
            // 按单条总字节数推进，包含调用者计入的动态尾部。
            next_in_pos += fits * size;
            // 新槽需要一次整扇区写，起始槽仅在此前尚未计数时加入。
            if (next_sector != prev_next || !sectors_to_write)
            {
                // Except the previous call to this function
                sectors_to_write++;
            }
        }
        // 即使一条新记录也放不下，换槽前仍要排写旧扇区中的脏记录。
        else if (bs->journal.sector_info[next_sector].dirty)
        {
            // 上一次试排已经计入的脏扇区无需再占一个写请求名额。
            if (next_sector != prev_next || !sectors_to_write)
            {
                // Except the previous call to this function
                sectors_to_write++;
            }
        }
        // 本组记录已排完，保留末槽余量并转去核算额外空间。
        if (required <= 0)
        {
            break;
        }
        // 为下一批放不下的记录预留一个完整日志块。
        next_pos = next_pos + bs->journal.block_size;
        // 到达日志区尾部后从起始块之后继续，首块专供回放入口使用。
        if (next_pos >= bs->journal.len)
        {
            next_pos = bs->journal.block_size;
            // 回绕后必须在追上尚未回收的日志之前停止分配。
            right_dir = false;
        }
        // 新扇区从第一个字节开始排放记录。
        next_in_pos = 0;
        // 内存槽按缓冲数量独立循环，槽号与磁盘块号没有固定对应关系。
        next_sector = ((next_sector + 1) % bs->journal.sector_count);
        // 一批记录已绕回自己的首槽，等待旧写完成也无法增加本批容量。
        if (next_sector == first_sector)
        {
            // next_sector may wrap when all sectors are flushed and the incoming batch is too big
            // This is an error condition, we can't wait for anything in this case
            // 抛出带槽数和批量大小的异常，避免把永久容量不足当作临时等待。
            throw std::runtime_error(
                "Blockstore journal_sector_buffer_count="+std::to_string(bs->journal.sector_count)+
                " is too small for a batch of "+std::to_string(entries_required)+" entries of "+std::to_string(size)+" bytes"
            );
        }
        // 新槽仍被写请求引用或留有未排写记录时，不能清空后重新映射。
        if (bs->journal.sector_info[next_sector].flush_count > 0 ||
            bs->journal.sector_info[next_sector].dirty)
        {
            // No memory buffer available. Wait for it.
            int used = 0, dirty = 0;
            for (int i = 0; i < bs->journal.sector_count; i++)
            {
                if (bs->journal.sector_info[i].dirty)
                {
                    dirty++;
                    used++;
                }
                if (bs->journal.sector_info[i].flush_count > 0)
                {
                    used++;
                }
            }
            // In fact, it's even more rare than "ran out of journal space", so print a warning
            printf(
                "Ran out of journal sector buffers: %d/%ju buffers used (%d dirty), next buffer (%jd)"
                " is %s and flushed %ju times. Consider increasing \'journal_sector_buffer_count\'\n",
                used, bs->journal.sector_count, dirty, next_sector,
                bs->journal.sector_info[next_sector].dirty ? "dirty" : "not dirty",
                bs->journal.sector_info[next_sector].flush_count
            );
            // 让事件循环复查当前槽的下一槽，空闲后再从真实游标重新预检。
            PRIV(op)->wait_for = WAIT_JOURNAL_BUFFER;
            // 此次只缺内存槽，无需向刷写器申请回收磁盘空间。
            return 0;
        }
    }
    // 写路径还会为小写载荷和未稳定版本预留字节，纯记录批次可传零。
    if (data_after > 0)
    {
        // 额外预算占用日志区空间，不消耗存放记录头的内存槽。
        next_pos = next_pos + data_after;
        // 预算末端达到或超过区尾时，按回绕后的保护边界检查。
        if (next_pos >= bs->journal.len)
        {
            // 仅首次从右侧回绕时才从首块之后重新计入整段预算。
            if (right_dir)
                next_pos = bs->journal.block_size + data_after;
            // 已在左侧时保留越界的试排值，让后续空间判断拒绝再次回绕。
            right_dir = false;
        }
    }
    // 左侧试排末端达到占用起点前一块时就停止，避免新分配追上旧日志。
    if (!right_dir && next_pos >= bs->journal.used_start-bs->journal.block_size)
    {
        // No space in the journal. Wait until used_start changes.
        if (bs->log_level > 5)
        {
            printf(
                "Ran out of journal space (used_start=%08jx, next_free=%08jx, dirty_start=%08jx, queued %zu)\n",
                bs->journal.used_start, bs->journal.next_free, bs->journal.dirty_start, bs->flusher->get_queue_size()
            );
        }
        // 刷写队列、活动协程和可回收标记都为空时，继续等待没有推进来源。
        if (!bs->flusher->may_advance())
        {
            // 通知调用者按操作类型撤销或恢复待办，并向上层返回可重试错误。
            give_up = true;
        }
        else
        {
            // 尚有回收机会，先挂起请求，避免反复试排同一段空间。
            PRIV(op)->wait_for = WAIT_JOURNAL;
            // 保存唤醒计数快照，计数变化后才允许重新检查容量。
            PRIV(op)->wait_detail = bs->wait_journal_counter;
            // 请求刷写器推进回收，解除等待时由 check_wait 配对释放请求。
            bs->flusher->request_trim();
        }
        // 两种空间不足都返回零，调用者通过 give_up 区分收尾和等待。
        return 0;
    }
    // 容量预检通过，实际修改日志前调用者还需检查提交队列余量。
    return 1;
}

// 在日志缓冲中划出一条记录并填写公共头，业务字段和本条校验值留给调用者。
journal_entry* prefill_single_journal_entry(journal_t & journal, uint16_t type, uint32_t size)
{
    // 当前扇区空间不足或已受覆写限制时，为整条记录另开扇区。
    if (!journal.entry_fits(size))
    {
        // 调用者必须先安排旧扇区的脏内容写出，否则换槽会丢失记录。
        assert(!journal.sector_info[journal.cur_sector].dirty);
        // Move to the next journal sector
        // 已排队的写仍引用当前缓冲时，不能原地清零并改作新扇区。
        if (journal.sector_info[journal.cur_sector].flush_count > 0)
        {
            // Also select next sector buffer in memory
            // 沿内存槽环前进一步，保留旧槽供已准备的写请求读取。
            journal.cur_sector = ((journal.cur_sector + 1) % journal.sector_count);
            // 复核预检选中的目标槽已经没有未完成的写引用。
            assert(!journal.sector_info[journal.cur_sector].flush_count);
        }
        else
        {
            // 原槽可以直接复用，新的写入边界随之移到待分配扇区。
            journal.dirty_start = journal.next_free;
        }
        // 旧映射的提交历史不适用于新扇区，允许在新位置追加记录。
        journal.sector_info[journal.cur_sector].written = false;
        // 将槽绑定到日志区内的相对字节偏移，提交时再加设备基址。
        journal.sector_info[journal.cur_sector].offset = journal.next_free;
        // 新记录从扇区开头写入，旧映射的已用长度随之作废。
        journal.in_sector_pos = 0;
        // 预留整个记录扇区，到区尾时跳过保存 JE_START 的首块。
        auto next_next_free = (journal.next_free+journal.block_size) < journal.len ? journal.next_free + journal.block_size : journal.block_size;
        // double check that next_free doesn't cross used_start from the left
        // 新游标须继续向右前进或落在占用起点左侧，禁止从左侧跨入占用区。
        assert(journal.next_free >= journal.used_start && next_next_free >= journal.next_free || next_next_free < journal.used_start);
        // 发布新的空闲偏移，后续载荷或记录扇区从这里分配。
        journal.next_free = next_next_free;
        // 按镜像偏移或缓冲槽号清零整块，避免回放把未填满的尾部识别成旧记录。
        memset(journal.inmemory
            ? (uint8_t*)journal.buffer + journal.sector_info[journal.cur_sector].offset
            : (uint8_t*)journal.sector_buf + journal.block_size*journal.cur_sector, 0, journal.block_size);
    }
    // 在整段镜像或独立槽的扇区起址上加已用字节数，定位本条记录。
    journal_entry *je = (struct journal_entry*)(
        (journal.inmemory
            ? (uint8_t*)journal.buffer + journal.sector_info[journal.cur_sector].offset
            : (uint8_t*)journal.sector_buf + journal.block_size*journal.cur_sector) + journal.in_sector_pos
    );
    // 一次占满调用者指定的记录长度，后续追加不会覆盖尚待填写的尾部。
    journal.in_sector_pos += size;
    // 回放先用魔数识别日志记录，再检查类型、长度和校验值。
    je->magic = JOURNAL_MAGIC;
    // 记录写入、删除、稳定或回滚类型，供回放选择对应的解析路径。
    je->type = type;
    // 保存含动态字段的总字节数，供校验和寻找下一条记录使用。
    je->size = size;
    // 串接上一条记录的校验值，回放开始后据此识别记录链断点。
    je->crc32_prev = journal.crc32_last;
    // 标记本槽出现了新内容，后续须排写或加入同批已有的扇区写。
    journal.sector_info[journal.cur_sector].dirty = true;
    // 返回缓冲区内的记录地址，调用者填完后计算本条 CRC 并更新链尾。
    return je;
}

// 为脏扇区准备整块写或共享同批写，并登记本请求必须等到的日志序号。
void blockstore_impl_t::prepare_journal_sector_write(int cur_sector, blockstore_op_t *op)
{
    // Don't submit the same sector twice in the same batch
    // 每次登记前都应有新追加的记录，防止无修改时重复加入等待。
    assert(journal.sector_info[cur_sector].dirty);
    // 只有本次新建扇区写的等待项负责归还对应的写引用。
    bool submitted_now = false;
    // 当批已有提交号时，新记录随同一缓冲写出，无需再准备一份整块写。
    if (!journal.sector_info[cur_sector].submit_id)
    {
        // 从调用者已检查过余量的提交队列取得一个扇区写位置。
        io_uring_sqe *sqe = get_sqe();
        // Caller must ensure availability of an SQE
        // 此处已进入排写阶段，队列项缺失说明前置容量检查未满足约定。
        assert(sqe != NULL);
        // 使用随提交项保留的上下文保存写缓冲描述和完成回调。
        ring_data_t *data = ((ring_data_t*)sqe->user_data);
        // <written> flag will be set at the moment of actual submission
        // 扇区写与小写载荷共用递增序号，使两类写能按同一顺序释放。
        journal.sector_info[cur_sector].submit_id = ++journal.submit_id;
        // 零表示本批尚未排写，序号回绕到零会破坏共享判断。
        assert(journal.submit_id != 0); // check overflow
        // 交给主循环在提交后设置 written 并清除本批提交号。
        journal.submitting_sectors.push_back(cur_sector);
        // 从准备写开始占住缓冲槽，直到对应写回调归还引用。
        journal.sector_info[cur_sector].flush_count++;
        // 根据缓冲模式选取映射地址，写出完整扇区而非仅写已填记录。
        data->iov = (struct iovec){
            (journal.inmemory
                ? (uint8_t*)journal.buffer + journal.sector_info[cur_sector].offset
                : (uint8_t*)journal.sector_buf + journal.block_size*cur_sector),
            (size_t)journal.block_size
        };
        // 按值捕获此次写的序号，避免回调看到后来分配的全局序号。
        data->callback = [this, flush_id = journal.submit_id](ring_data_t *data) { handle_journal_write(data, flush_id); };
        // 普通记录扇区不能覆盖偏移零处的日志起始块。
        assert(journal.sector_info[cur_sector].offset > 0);
        // 检查整个扇区都位于日志设备划定的区域内。
        assert(journal.sector_info[cur_sector].offset+journal.block_size <= dsk.journal_len);
        // 把日志区相对字节偏移换算为设备偏移，仅准备写请求，稍后由主循环提交。
        io_uring_prep_writev(
            sqe, dsk.journal_fd, &data->iov, 1, journal.offset + journal.sector_info[cur_sector].offset
        );
        // 标记本次确实创建了写请求，登记等待时要保留槽号。
        submitted_now = true;
    }
    // 新内容已纳入本批写，清除脏标志后仍由写引用保护缓冲。
    journal.sector_info[cur_sector].dirty = false;
    // But always remember that this operation has to wait until this exact journal write is finished.
    // An operation which appends to a sector another one has already queued in this same batch also
    // has to wait for everything queued in between - the journal data write of that other operation
    // in particular. That data lies behind our entry on the disk, and recovery stops at the first
    // hole in the journal, so completing before it is durable would let an acknowledged operation
    // disappear together with the unfinished write in front of it
    // 共享扇区时也挂到最新全局序号，确保此前排入的小写载荷一并完成。
    journal.flushing_ops.emplace(journal.submit_id, (pending_journaling_t){
        // 对应序号收到成功回调后才允许此等待项参与顺序释放。
        .pending = 1,
        // Only the operation which queued the sector write itself releases its flush_count
        // 共享者用负槽号，避免同一次物理写被多个等待者重复减引用。
        .sector = submitted_now ? cur_sector : -1,
        // 保留请求指针，顺序释放时据此归还该请求的一项待办。
        .op = op,
    });
    // 请求私有状态负责汇总本次操作涉及的所有异步写。
    auto priv = PRIV(op);
    // 每登记一个等待项就增加一次待办，包含没有新建写请求的共享者。
    priv->pending_ops++;
    // 首次登记时保存环形范围的起点，槽号加一以保留零表示未登记。
    if (!priv->min_flushed_journal_sector)
        priv->min_flushed_journal_sector = 1+cur_sector;
    // 编码后的首槽不能超过缓冲槽总数。
    assert(priv->min_flushed_journal_sector <= journal.sector_count);
    // 记录最后涉及的槽，完成时从首槽沿环遍历到这里。
    priv->max_flushed_journal_sector = 1+cur_sector;
}

// 接收扇区或载荷写的完成结果，按日志序号连续释放已经完成的请求依赖。
void blockstore_impl_t::handle_journal_write(ring_data_t *data, uint64_t flush_id)
{
    // 通知主循环本轮有完成事件，避免把队列判为停滞。
    live = true;
    // 返回字节数必须与排写长度完全相等，负错误和短写都无法接受。
    if (data->res != data->iov.iov_len)
    {
        // FIXME: our state becomes corrupted after a write error. maybe do something better than just die
        // 内存日志状态已经推进，写失败时终止进程，不能继续按成功路径应答。
        disk_error_abort("journal write", data->res, data->iov.iov_len);
    }
    // 定位此序号的首个等待项，同一写可能被多个操作共同等待。
    auto fl_it = journal.flushing_ops.lower_bound(flush_id);
    // 仅匹配到实际扇区写的首项才归还槽引用，载荷写没有对应槽号。
    if (fl_it != journal.flushing_ops.end() && fl_it->first == flush_id && fl_it->second.sector >= 0)
    {
        // 物理写已结束，即使更早的序号尚未完成也可先解除这次缓冲占用。
        journal.sector_info[fl_it->second.sector].flush_count--;
    }
    // Mark every operation waiting for this exact write as no longer pending
    // 逐个标记同号等待者，遇到下一个序号即停止，保留其独立完成状态。
    for (auto it = fl_it; it != journal.flushing_ops.end() && it->first == flush_id; it++)
    {
        // 这里只记录写已完成，请求待办数要等前序写全部完成后才递减。
        it->second.pending = 0;
    }
    // Do not complete an operation while an earlier journal write is still in flight:
    // a power outage would then leave a hole in the journal in front of it, and recovery
    // stops at the first hole, so an already acknowledged operation would be lost.
    // Only release operations when the write that just finished is the oldest unfinished
    // one, and then cascade over the following writes that are already finished, stopping
    // at the first one which isn't.
    // 乱序完成时保留已清零的等待项，由更早的写回调接续释放。
    if (fl_it != journal.flushing_ops.begin())
    {
        return;
    }
    // 从队首逐项释放连续完成的写，遇到第一个未完成序号就保留后续全部请求。
    while (fl_it != journal.flushing_ops.end() && !fl_it->second.pending)
    {
        // 每个等待项都指向自己的请求，同号共享者分别结算。
        auto priv = PRIV(fl_it->second.op);
        // 当前写及其前序依赖都已满足，归还登记时增加的一项待办。
        priv->pending_ops--;
        // 待办数下溢意味着同一请求的登记与完成次数不匹配。
        assert(priv->pending_ops >= 0);
        // 只有最后一项依赖完成才能让该操作进入下一阶段。
        if (priv->pending_ops == 0)
        {
            // 检查请求涉及的槽，封住不再追加的扇区并按需推进刷写边界。
            release_journal_sectors(fl_it->second.op);
            // 将操作从等待写完成推进到后续状态，是否还需同步由各操作自行判断。
            priv->op_state++;
            // 唤醒事件循环续跑状态机，最终应答由对应操作路径发出。
            ringloop->wakeup();
        }
        // 删除已结算项并保留下一个迭代位置，防止后续回调再次结算。
        journal.flushing_ops.erase(fl_it++);
    }
}

// 释放日志对象持有的内存，设备描述符的关闭由设备管理路径负责。
journal_t::~journal_t()
{
    // 未保留整段日志镜像时，独立分配的扇区缓冲由这里回收。
    if (sector_buf)
        free(sector_buf);
    // 两种缓冲模式共用的槽状态数组单独释放。
    if (sector_info)
        free(sector_info);
    // 启用内存日志时释放按日志区长度分配的整段镜像。
    if (buffer)
        free(buffer);
    // 清除三处已释放的地址，避免继续保留失效的缓冲映射。
    sector_buf = NULL;
    sector_info = NULL;
    buffer = NULL;
}

// 按日志环的回放顺序查找最早仍有引用的扇区，仅返回候选回收边界。
uint64_t journal_t::get_trim_pos()
{
    // 从现有回放起点向区尾查找，先保留起点本身仍被引用的情况。
    auto journal_used_it = used_sectors.lower_bound(used_start);
    // 右侧已无引用时，还要检查回绕到低偏移处的日志。
    if (journal_used_it == used_sectors.end())
    {
        // Journal is cleared to its end, restart from the beginning
        // 有序表的最小偏移就是回绕后最先遇到的引用。
        journal_used_it = used_sectors.begin();
        // 从表头仍找不到记录，说明整个日志环已无引用。
        if (journal_used_it == used_sectors.end())
        {
            // Journal is empty
            // 空日志可把回放起点移到下一次分配位置。
            return next_free;
        }
        else
        {
            // next_free does not need updating during trim
#ifdef BLOCKSTORE_DEBUG
            printf(
                "Trimming journal (used_start=%08jx, next_free=%08jx, dirty_start=%08jx, new_start=%08jx, new_refcount=%jd)\n",
                used_start, next_free, dirty_start,
                journal_used_it->first, journal_used_it->second
            );
#endif
            // 保留回绕后的首个被引用扇区，候选回收区间到它之前为止。
            return journal_used_it->first;
        }
    }
    // 首个引用位于当前起点之后，两者之间的连续区间可以回收。
    else if (journal_used_it->first > used_start)
    {
        // Journal is cleared up to <journal_used_it>
#ifdef BLOCKSTORE_DEBUG
        printf(
            "Trimming journal (used_start=%08jx, next_free=%08jx, dirty_start=%08jx, new_start=%08jx, new_refcount=%jd)\n",
            used_start, next_free, dirty_start,
            journal_used_it->first, journal_used_it->second
        );
#endif
        // 返回仍需回放的扇区起址，由刷写协程复查并更新日志起始块。
        return journal_used_it->first;
    }
    // Can't trim journal
    // 起点本身仍被引用，即使后面存在空洞也不能越过它回收。
    return used_start;
}

void journal_t::dump_diagnostics()
{
    auto journal_used_it = used_sectors.lower_bound(used_start);
    if (journal_used_it == used_sectors.end())
    {
        // Journal is cleared to its end, restart from the beginning
        journal_used_it = used_sectors.begin();
    }
    printf(
        "Journal: used_start=%08jx next_free=%08jx dirty_start=%08jx trim_to=%08jx trim_to_refs=%jd\n",
        used_start, next_free, dirty_start,
        journal_used_it == used_sectors.end() ? 0 : journal_used_it->first,
        journal_used_it == used_sectors.end() ? 0 : journal_used_it->second
    );
}

} // namespace v1
