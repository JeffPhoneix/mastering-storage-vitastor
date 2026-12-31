// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include <limits.h>
#include "blockstore_impl.h"
#include "blockstore_internal.h"

// 从对象版本链拼出本次读请求，能立即完成的直接回调，其余交给磁盘完成事件。
int blockstore_impl_t::dequeue_read(blockstore_op_t *op)
{
    // 找到链头后增加该对象的读者计数，延后旧记录回收并阻止新的原地意向写。
    heap_entry_t *obj = heap->lock_and_read_entry(op->oid);
    // 索引没有该对象时未取得读引用，可以直接报告缺失。
    if (!obj)
    {
        // 用零版本表示没有可供上层沿用的版本记录。
        op->version = 0;
        // 普通缺失由上层根据本次读的容错条件决定能否按零数据处理。
        op->retval = -ENOENT;
        // 析构请求私有状态后调用上层回调，回调可能释放请求本身。
        FINISH_OP(op);
        // 通知提交循环移除这个已经应答的请求。
        return 2;
    }
    // 只累计已经找到来源的请求字节，校验扩读的额外字节不计入。
    uint32_t fulfilled = 0;
    // 本轮重新统计需要等待完成事件的磁盘读数。
    PRIV(op)->pending_ops = 0;
    // 零值表示完成时无需再比较对象链头的日志序号。
    PRIV(op)->lsn = 0;
    // 分段计划保存在请求私有区，供异步完成时回填和校验。
    auto & rv = PRIV(op)->read_vec;
    // 暂存命中版本，准备成功前保留请求中的原始版本上限以便重试。
    uint64_t result_version = 0;
    // 单独记录是否命中，零长度读也需要选出版本。
    bool found = false;
    // 从新到旧遍历时，把较新局部写造成的校验风险传给后续数据段。
    uint32_t skip_csum = 0;
    // 用对象内左闭右开的字节范围判断在途写是否与读取相交。
    uint32_t blk_start = op->offset, blk_end = op->offset+op->len;
    // 一个校验块跨多个位图粒度且未启用精确更新时，邻近修改也可能影响校验。
    bool need_skip = dsk.csum_block_size > dsk.bitmap_granularity && !perfect_csum_update;
    // 仅在这种配置下扩大冲突检查范围并跟踪链头变化。
    if (need_skip)
    {
        // 留下规划时的链头序号，磁盘读完后据此识别期间新增的记录。
        PRIV(op)->lsn = obj->lsn;
        // 起点向下对齐，包含首个校验块中请求之前的字节。
        blk_start = op->offset - op->offset%dsk.csum_block_size;
        // 先取请求末端，扩展范围不改变调用者要求的长度。
        blk_end = op->offset + op->len;
        // 末端已在边界上时无需多检查下一个校验块。
        if (blk_end % dsk.csum_block_size)
            // 把末端补到最后一个相交校验块的右边界。
            blk_end += dsk.csum_block_size - (blk_end % dsk.csum_block_size);
    }
    // 区分因意向写冲突而暂停和因数据已经拼齐而停止遍历。
    bool need_wait = false;
    // 从当前链头向旧记录扫描，堆迭代器剔除已回滚版本，此处不另按 stable 筛选。
    heap->iterate_with_stable(obj, obj->lsn, [&](heap_entry_t *wr, bool stable)
    {
        // 删除先于版本上限判断，禁止越过删除记录读取更早的数据。
        if (wr->type() == BS_HEAP_DELETE)
        {
            // 结束整条链的扫描，是否命中过数据留到遍历后判断。
            return false;
        }
        // 先查这笔写是否完成，写完成与元数据已经同步到盘是两个条件。
        if (!heap->is_lsn_completed(wr->lsn))
        {
            // 大块意向写和局部意向写都可能正在改动底层数据，按各自记录的范围检查交叠。
            if (wr->type() == BS_HEAP_BIG_INTENT && wr->big_intent().offset < blk_end && wr->big_intent().offset+wr->big_intent().len > blk_start ||
                wr->type() == BS_HEAP_INTENT_WRITE && wr->small().offset < blk_end && wr->small().offset+wr->small().len > blk_start)
            {
                // Wait until intent write is completed
                // 标记本轮计划不可用，即使已经从更新记录找到部分字节也要重做。
                need_wait = true;
                // 停止向旧版本查找，旧记录也可能引用正在被改写的数据块。
                return false;
            }
            // 未完成的普通小写放在独立日志区，相交时仍可从旧记录取数。
            else if (wr->type() == BS_HEAP_SMALL_WRITE && wr->small().offset < blk_end && wr->small().offset+wr->small().len > blk_start)
            {
                // Skip entry and read the previous one
                // 跳过本条的版本、位图和数据，继续扫描上一条记录。
                return true;
            }
        }
        // 首个不超过请求上限的候选确定返回版本，即使它只覆盖请求的一部分。
        if (op->version >= wr->version && !found)
        {
            // 后续旧记录只能补数据，不能替换已经选定的版本和位图。
            found = true;
            // 记住实际命中的版本，等本轮读计划可执行时再写回请求。
            result_version = wr->version;
            // 调用者提供位图接收区时才返回对象的外部位图。
            if (op->bitmap)
            {
                // 复制该版本完整的外部位图，长度按单个对象的位图字节数计算。
                memcpy(op->bitmap, wr->get_ext_bitmap(heap), dsk.clean_entry_bitmap_size);
            }
        }
        // 高于版本上限的记录不能为输出缓冲提供数据。
        if (op->version >= wr->version)
        {
            // 只补请求原始范围内的缺口，普通日志小写不继承底层数据块的跳过校验标志。
            fulfilled += prepare_read(PRIV(op)->read_vec, obj, wr, op->offset, op->offset+op->len,
                wr->type() != BS_HEAP_SMALL_WRITE ? skip_csum : 0);
            // 字节已齐即可停止，大写和大块意向写也已用内部位图决定所有剩余位置。
            if (fulfilled == op->len ||
                wr->type() == BS_HEAP_BIG_WRITE ||
                wr->type() == BS_HEAP_BIG_INTENT ||
                wr->type() == BS_HEAP_DELETE)
            {
                // 不再让更旧记录参与本次拼接，删除类型在回调开头已被拦截。
                return false;
            }
        }
        // 即使局部写超过目标版本，只要接触同一校验范围，也可能改变旧数据块的校验依据。
        if (need_skip && (wr->type() == BS_HEAP_SMALL_WRITE || wr->type() == BS_HEAP_INTENT_WRITE) &&
            wr->small().offset < blk_end && wr->small().offset+wr->small().len > blk_start)
        {
            // Small write may mutate big write checksums during flush, and an intent write
            // overwrites part of the data block in place right away. Either way the checksum
            // of a checksum block they only partially cover no longer matches the disk
            // 从下一条记录起对相关数据区读取沿用跳过校验标志。
            skip_csum = COPY_BUF_SKIP_CSUM;
        }
        // 当前记录没有终止扫描，继续从更早版本寻找未覆盖的字节。
        return true;
    });
    // 与未完成意向写冲突时，和申请不到提交项时共用本轮撤销路径。
    if (need_wait)
    {
undo_wait:
        // Need to wait. undo added requests, unlock lsn
        // 重试前归还对象读引用，下一轮重新获取当时的链头。
        heap->unlock_entry(op->oid);
        // 释放本轮已经为校验扩读分配的独占缓冲。
        free_read_buffers(rv);
        // 清除旧分段，避免下一轮把已撤销的区间误当成已有数据。
        rv.clear();
        // 请求留在队列中，由提交循环清零在途计数并回退本轮预留的提交项。
        return 0;
    }
    // 存在链头也可能没有符合条件的数据版本，例如遇到删除或所有版本都过新。
    if (!found)
    {
        // May happen if there are entries but all of them are > requested version
        // 没有需要异步读取的数据，立即结束本次读者占用。
        heap->unlock_entry(op->oid);
        // A versioned tombstone is the head of the chain: its absence is RECORDED,
        // answered as -ENODATA with the recorded version - distinct from -ENOENT
        // ("never existed"), no data and no bitmap, recreations land above it
        // 只认链头本身的非零版本删除记录，不把遍历中遇到的任意删除都当作版本化缺失。
        bool tomb_head = obj->type() == BS_HEAP_DELETE && obj->version != 0;
        // 保留已记录的删除版本，供上层重建对象时选取更高版本。
        op->version = tomb_head ? obj->version : 0;
        // 用不同错误码区分有删除凭据的缺失和没有可返回版本的缺失。
        op->retval = tomb_head ? -ENODATA : -ENOENT;
        // 把缺失状态和版本交给调用者，这条路径不填充数据缓冲。
        FINISH_OP(op);
        // 缺失结果已经交付，请求无需再次出队。
        return 2;
    }
    // 命中版本后，每个请求字节都必须有数据来源或明确的补零段。
    assert(fulfilled == op->len);
    // 执行内存段并准备磁盘读，途中拿不到提交项时整轮重试。
    if (!fulfill_read(op))
    {
        // 部分内存段可能已经写入输出区，此时仍不能向调用者报告完成。
        goto undo_wait;
    }
    // 本轮所有分段均已安排，可以把输入版本上限替换成实际结果版本。
    op->version = result_version;
    // 纯内存复制、补零或零长度请求都没有后续磁盘事件。
    if (!PRIV(op)->pending_ops)
    {
        // everything is fulfilled from memory
        // 数据已就绪，不再需要保护版本链上的来源记录。
        heap->unlock_entry(op->oid);
        // 成功返回逻辑读取字节数，零长度读也能带回命中版本。
        op->retval = op->len;
        // 在私有分段向量析构前回收本次读取拥有的缓冲。
        free_read_buffers(rv);
        // 无需等待事件，直接通过请求回调交付内存结果。
        FINISH_OP(op);
        // 同步完成的请求从提交队列移除。
        return 2;
    }
    // 先以零表示尚无磁盘错误，最后一个事件再决定成功长度。
    op->retval = 0;
    // 请求离开提交队列后仍持有读引用和分段缓冲，登记到在途集合以便清理。
    reads_in_flight.insert(op);
    // 允许移出提交队列，真正的完成回调留给最后一个磁盘读事件。
    return 2;
}

// 就地填好内存可满足的分段，并为每个独立磁盘读准备提交项。
int blockstore_impl_t::fulfill_read(blockstore_op_t *op)
{
    // 按对象内逻辑位置遍历各段，每段只选择一种取数方式。
    for (auto & vec: PRIV(op)->read_vec)
    {
        // 合并段借用前段的读取结果，校验辅助段也不在这里单独发起读取。
        if (vec.copy_flags & (COPY_BUF_COALESCED|COPY_BUF_CSUM_FILL))
        {
            // This buffer references another one
        }
        // 内部位图标出的空白区域直接向调用者提供零值。
        else if (vec.copy_flags == COPY_BUF_ZERO)
        {
            // 从对象内偏移减去请求起点，定位到接收缓冲中的对应位置。
            memset(op->buf + vec.offset - op->offset, 0, vec.len);
        }
        // 日志已有内存副本时，普通小写无需占用磁盘提交项。
        else if ((vec.copy_flags & COPY_BUF_JOURNAL) && dsk.inmemory_journal)
        {
            // disk_loc may be negative - make ubsan happy
            // 先合并日志换算基址与对象偏移，再从内存日志拷贝这一段有效字节。
            memcpy(op->buf + vec.offset - op->offset, buffer_area + (vec.disk_loc + vec.disk_offset), vec.len);
        }
        else
        {
            // 申请读提交项及完成上下文，队列满时宏设置 WAIT_SQE 并从本函数返回零。
            BS_SUBMIT_GET_SQE(sqe, data);
            // 扩读使用临时缓冲，其余直接读入输出区，接收长度按实际磁盘字节数设置。
            data->iov = (struct iovec){ vec.buf ? vec.buf : (op->buf + vec.offset - op->offset), (size_t)vec.disk_len };
            // 每个独立提交项对应一次完成通知，共享缓冲的逻辑段不重复计数。
            PRIV(op)->pending_ops++;
            // 这里只填充 readv 请求，提交循环稍后统一交给内核。
            io_uring_prep_readv(
                sqe,
                // 日志小写从日志设备读取，大块及原地意向写从数据设备读取。
                (vec.copy_flags & COPY_BUF_JOURNAL) ? dsk.journal_fd : dsk.data_fd,
                &data->iov, 1,
                // 区域起点加来源基址和扩读起点，得到设备内的绝对字节偏移。
                ((vec.copy_flags & COPY_BUF_JOURNAL) ? dsk.journal_offset : dsk.data_offset) + vec.disk_loc + vec.disk_offset
            );
            // 把分段完成事件关联回原请求，由同一计数汇合乱序返回的磁盘读。
            data->callback = [this, op](ring_data_t *data) { handle_read_event(data, op); };
        }
    }
    // 全部分段均已安排，调用者仍需检查是否存在待完成的磁盘读。
    return 1;
}

// 按堆记录类型为未覆盖区间选择数据来源，返回本条记录新增覆盖的字节数。
uint32_t blockstore_impl_t::prepare_read(std::vector<copy_buffer_t> & read_vec, heap_entry_t *obj, heap_entry_t *wr, uint32_t start, uint32_t end, uint32_t skip_csum)
{
    // 大写和大块意向写都带有描述整块哪些位置有效的内部位图。
    if (wr->type() == BS_HEAP_BIG_WRITE || wr->type() == BS_HEAP_BIG_INTENT)
    {
        // 按位图区分需要从数据区读取的区间和应当补零的区间。
        return prepare_read_with_bitmaps(read_vec, obj, wr, start, end, skip_csum);
    }
    // 此辅助入口支持把删除记录当作零来源，普通数据读在遍历时已提前截断删除记录。
    if (wr->type() == BS_HEAP_DELETE)
    {
        // 只为尚未被更新记录覆盖的位置安排零值。
        return prepare_read_zero(read_vec, start, end);
    }
    // 局部写按自身记录的范围裁剪，再选择日志或底层数据块。
    return prepare_read_simple(read_vec, obj, wr, start, end, skip_csum);
}

// 扫描大块内部位图，把连续的空白位和有效位分别转成补零段与数据段。
uint32_t blockstore_impl_t::prepare_read_with_bitmaps(std::vector<copy_buffer_t> & read_vec, heap_entry_t *obj, heap_entry_t *wr, uint32_t start, uint32_t end, uint32_t skip_csum)
{
    // BIG_WRITEs contain a bitmap and we have to handle its holes
    // 汇总两类分段新覆盖的逻辑字节数，排除已由更新版本提供的部分。
    uint32_t res = 0;
    // 内部位图决定磁盘数据是否有效，与返回给上层的外部位图用途不同。
    uint8_t *bmp = wr->get_int_bitmap(heap);
    // 把已按位图粒度对齐的字节边界换成位下标，bmp_size 是结束下标。
    uint32_t bmp_start = start/dsk.bitmap_granularity, bmp_end = bmp_start, bmp_size = end/dsk.bitmap_granularity;
    // 每轮先处理连续零位，再处理紧随其后的连续置位，直到请求右边界。
    while (bmp_start < bmp_size)
    {
        // 先按高位选择位图字节，再检查该字节中对应的低三位下标。
        while (bmp_end < bmp_size && !(bmp[bmp_end >> 3] & (1 << (bmp_end & 0x7))))
        {
            // 每个未置位的粒度都并入当前连续空白区。
            bmp_end++;
        }
        // 只有确实扫过零位时才生成补零计划。
        if (bmp_end > bmp_start)
        {
            // 将空白位区间换回字节范围，并扣除更新写已经覆盖的部分。
            res += prepare_read_zero(read_vec, bmp_start * dsk.bitmap_granularity, bmp_end * dsk.bitmap_granularity);
        }
        // 从第一个有效位或扫描终点开始寻找数据段。
        bmp_start = bmp_end;
        // 合并连续置位，遇到空白位就结束这段可读取的数据。
        while (bmp_end < bmp_size && (bmp[bmp_end >> 3] & (1 << (bmp_end & 0x7))))
        {
            // 将当前有效粒度纳入同一段，减少逐粒度安排读取的开销。
            bmp_end++;
        }
        // 若前面的零位已延伸到末端，就没有数据段需要安排。
        if (bmp_end > bmp_start)
        {
            // 只读取有效位中仍缺少的字节，并传递较新写留下的校验限制。
            res += prepare_read_simple(read_vec, obj, wr, bmp_start * dsk.bitmap_granularity, bmp_end * dsk.bitmap_granularity, skip_csum);
            // 下一轮从当前数据段之后的首个空白位继续。
            bmp_start = bmp_end;
        }
    }
    // 返回本次大块扫描补齐的总字节数，供版本遍历判断是否读齐。
    return res;
}

// 在指定范围的剩余缺口中插入补零段，保留已经选定的新版本数据。
uint32_t blockstore_impl_t::prepare_read_zero(std::vector<copy_buffer_t> & read_vec, uint32_t start, uint32_t end)
{
    // 只累计真正插入的零段长度。
    uint32_t res = 0;
    // 逐个接收未覆盖的半开区间和它在有序分段向量中的插入位置。
    find_holes(read_vec, start, end, [&](int & pos, uint32_t start, uint32_t end)
    {
        // 空洞由零值满足，也要计入已完成规划的请求字节。
        res += end-start;
        // 在下一段已有数据之前插入，并推进引用下标以越过新段。
        read_vec.insert(read_vec.begin() + (pos++), (copy_buffer_t){
            // 标明执行阶段只需清零，不会生成磁盘读或校验任务。
            .copy_flags = COPY_BUF_ZERO,
            // 保存对象内起点，执行时再换算成输出缓冲偏移。
            .offset = start,
            // 清零长度严格限制在当前缺口内。
            .len = end-start,
        });
    });
    // 整段已被更新版本覆盖时返回零。
    return res;
}

// 裁出当前写能提供的缺口，并按日志驻留方式和校验块大小安排读取。
uint32_t blockstore_impl_t::prepare_read_simple(std::vector<copy_buffer_t> & read_vec, heap_entry_t *obj, heap_entry_t *wr, uint32_t start, uint32_t end, uint32_t skip_csum)
{
    // 返回值仅统计用户需要的字节，不统计为了校验多读的部分。
    uint32_t res = 0;
    // 普通小写和局部意向写都只能提供自身偏移及长度限定的内容。
    if (wr->type() == BS_HEAP_SMALL_WRITE || wr->type() == BS_HEAP_INTENT_WRITE)
    {
        // 两个半开区间完全错开或仅在端点相接时没有可用数据。
        if (wr->small().offset >= end || wr->small().offset+wr->small().len <= start)
            // 本条写没有新增覆盖，调用者继续寻找旧记录。
            return 0;
        // 取两个起点中较晚的一个，避免从写入范围之前取数。
        start = start < wr->small().offset ? wr->small().offset : start;
        // 取两个末端中较早的一个，避免越过局部写的最后一个字节。
        end = end > wr->small().offset+wr->small().len ? wr->small().offset+wr->small().len : end;
    }
    // 对交集中的每个缺口单独规划，回调里的起止位置已经排除了更新版本。
    find_holes(read_vec, start, end, [&](int & pos, uint32_t start, uint32_t end)
    {
        // 一个缺口即使拆成多次磁盘读，也只累计一次逻辑长度。
        res += end-start;
        // 只有普通小写的数据存放在内存日志中，原地意向写仍须访问数据块。
        if (wr->type() == BS_HEAP_SMALL_WRITE && dsk.inmemory_journal)
        {
            // read buffered data from memory
            // 直接登记内存日志的借用地址，插入后让扫描下标指向原来的下一段。
            read_vec.insert(read_vec.begin() + (pos++), (copy_buffer_t){
                // 标记为日志来源并免去对这份内存副本的磁盘校验。
                .copy_flags = COPY_BUF_JOURNAL | COPY_BUF_SKIP_CSUM,
                // 记录本缺口在对象内的目标起点。
                .offset = start,
                // 只复制尚未由较新记录提供的字节。
                .len = end-start,
                // 从日志位置扣除写入起点，随后加对象内偏移即可定位日志字节。
                .disk_loc = wr->small().location - wr->small().offset,
                // 内存复制无需向校验边界扩展，来源偏移与逻辑起点一致。
                .disk_offset = start,
                // 来源跨度等于当前缺口长度，不额外读取相邻数据。
                .disk_len = end-start,
                // 在日志副本中越过本次写开头未被选中的部分，得到可直接使用的地址。
                .buf = buffer_area + wr->small().location + start - wr->small().offset,
                // 保留来源写记录，供后续按段识别数据所属版本。
                .wr = wr,
            });
        }
        // 未启用校验或校验块不大于位图粒度时，已对齐的缺口可直接读取。
        else if (dsk.csum_block_size <= dsk.bitmap_granularity)
        {
            // simple disk read
            // 实际读取范围等于逻辑范围，无需临时缓冲或大校验块的跳过标志。
            prepare_disk_read(read_vec, pos++, obj, wr, start, end, start, end, 0);
        }
        else
        {
            // the most complex case: read data from disk with padding
            // 单独维护磁盘读取边界，保留原缺口起止位置用于完成后回填。
            uint32_t blk_start = start, blk_end = end;
            // 向前扩展到首个校验块起点，以取得校验所需的前缀。
            blk_start = (start/dsk.csum_block_size) * dsk.csum_block_size;
            // 用最后一个有效字节定位末块，避免末端对齐时额外读取一块。
            blk_end = ((end-1) / dsk.csum_block_size + 1) * dsk.csum_block_size;
            // 局部写的校验范围受本条记录限制，不能照整块边界跨到别的写。
            if (wr->type() == BS_HEAP_INTENT_WRITE || wr->type() == BS_HEAP_SMALL_WRITE)
            {
                // 首块最多向前读到本次局部写的起点。
                blk_start = blk_start < wr->small().offset ? wr->small().offset : blk_start;
                // 末块最多向后读到本次局部写的末端。
                blk_end = blk_end > wr->small().offset+wr->small().len ? wr->small().offset+wr->small().len : blk_end;
            }
            // 单块、相邻两块且两端均需扩读、或者完全不用扩读时，一次描述即可覆盖。
            if ((blk_end-1)/dsk.csum_block_size == blk_start/dsk.csum_block_size ||
                (blk_end-1)/dsk.csum_block_size == blk_start/dsk.csum_block_size+1 && blk_end != end && blk_start != start ||
                blk_end == end && blk_start == start)
            {
                // single block, exactly two partial blocks, or any number of full blocks
                // i.e. [..X.] or [..XX][XX..] or [XXXX]..[XXXX]
                // 同时传入实际读区间和输出区间，让磁盘计划决定是否需要独立缓冲。
                prepare_disk_read(read_vec, pos++, obj, wr, blk_start, blk_end, start, end, skip_csum);
            }
            else
            {
                // one or two partial blocks plus any number of full blocks
                // i.e. [..XX][XXXX][X...]
                // 首段需要额外前缀时，从下一个块边界开始才可直接写入输出区。
                uint32_t full_start = (blk_start != start ? (blk_start/dsk.csum_block_size+1)*dsk.csum_block_size : blk_start);
                // 末段需要额外后缀时，排除最后一个块，并兼顾局部写截短的末端。
                uint32_t full_end = (blk_end != end ? (blk_end % dsk.csum_block_size ? blk_end-blk_end%dsk.csum_block_size : blk_end - dsk.csum_block_size) : blk_end);
                // 只有首块包含请求之前的字节时才单独安排首段。
                if (blk_start != start) // starting padded block
                    // 读入首块前缀用于校验，最终只交付从缺口起点开始的内容。
                    prepare_disk_read(read_vec, pos++, obj, wr, blk_start, full_start, start, full_start, skip_csum);
                // 两端扣除后仍有连续数据时，可以把中间段合成一次直读。
                if (full_end > full_start) // full non-padded blocks
                    // 中段磁盘范围与目标范围相同，省去临时缓冲和回填拷贝。
                    prepare_disk_read(read_vec, pos++, obj, wr, full_start, full_end, full_start, full_end, skip_csum);
                // 末块包含缺口之后的字节时，另建一段承接这部分扩读。
                if (blk_end != end) // ending padded block
                    // 读到校验所需的末端，但只把缺口结束之前的字节交给调用者。
                    prepare_disk_read(read_vec, pos++, obj, wr, full_end, blk_end, full_end, end, skip_csum);
            }
        }
    });
    // 把本条写实际补齐的长度交还版本扫描或刷盘规划过程。
    return res;
}

// 将逻辑片段映射到日志区或数据区，必要时为扩读分配或复用缓冲。
void blockstore_impl_t::prepare_disk_read(std::vector<copy_buffer_t> & read_vec, int pos, heap_entry_t *obj, heap_entry_t *wr,
    uint32_t blk_start, uint32_t blk_end, uint32_t start, uint32_t end, uint32_t copy_flags)
{
    // 来源基址相对于对应设备区域，后续还要加上对象内读取偏移。
    uint64_t loc = 0;
    // 局部意向写原地更新数据，必须沿版本链找到承载它的大块。
    if (wr->type() == BS_HEAP_INTENT_WRITE)
    {
        // 用独立游标寻找物理位置，保留原写记录作为校验依据。
        heap_entry_t *big_wr = wr;
        // 连续的局部意向写共享底层数据块，逐条越过这些记录。
        while (big_wr && big_wr->type() == BS_HEAP_INTENT_WRITE)
        {
            // 沿堆记录的前驱关系向更旧的写推进。
            big_wr = heap->prev(big_wr);
        }
        // 此路径要求意向写链最终落在大写或大块意向写上。
        assert(big_wr->type() == BS_HEAP_BIG_WRITE || big_wr->type() == BS_HEAP_BIG_INTENT);
        // 将底层数据块号换算为相对数据区起点的字节地址。
        loc = big_wr->big_location(heap);
    }
    // 普通小写使用日志里独立存放的局部数据。
    else if (wr->type() == BS_HEAP_SMALL_WRITE)
    {
        // 日志位置对应写入起点，先扣除该偏移才能直接叠加对象内读取位置。
        loc = wr->small().location-wr->small().offset;
    }
    else
    {
        // 其余可直接定位的磁盘来源只能是两类带数据块号的大写记录。
        assert(wr->type() == BS_HEAP_BIG_WRITE || wr->type() == BS_HEAP_BIG_INTENT);
        // 从当前记录自身取得数据块在数据区内的字节基址。
        loc = wr->big_location(heap);
    }
    // 一个分段同时描述上层需要的区间和设备实际要读的区间。
    copy_buffer_t vec = {
        // 仅普通小写走日志设备，同时保留调用者指定的校验标志。
        .copy_flags = (wr->type() == BS_HEAP_SMALL_WRITE ? COPY_BUF_JOURNAL : COPY_BUF_DATA) | copy_flags,
        // 逻辑起点决定返回数据写入输出缓冲的位置。
        .offset = start,
        // 逻辑长度不含为校验追加的前后字节。
        .len = end-start,
        // 保存来源区域内的换算基址，提交时再加设备区域起点。
        .disk_loc = loc,
        // 实际读取从扩展后的对象内字节位置开始。
        .disk_offset = blk_start,
        // 按实际读取跨度分配缓冲并检查完成事件的返回长度。
        .disk_len = blk_end - blk_start,
        // 校验表取自提供这段内容的写记录，即使物理位置来自更旧的大块。
        .wr = wr,
    };
    // 多读了前缀或后缀时不能直接写入调用者限定的输出区。
    if (blk_start != start || blk_end != end)
    {
        // 刷盘使用的校验补齐段不应再作为普通扩读段处理。
        assert(!(copy_flags & COPY_BUF_CSUM_FILL));
        // 标记完成后需要从读取缓冲中截取逻辑区间。
        vec.copy_flags |= COPY_BUF_PADDED;
        // 前一段必须存在、标志和来源写相同，且其实际读区间完整包含当前区间才可共用。
        if (pos > 0 && read_vec.size() >= pos &&
            read_vec[pos-1].copy_flags == vec.copy_flags &&
            read_vec[pos-1].wr == vec.wr &&
            read_vec[pos-1].disk_offset <= vec.disk_offset &&
            read_vec[pos-1].disk_offset+read_vec[pos-1].disk_len >= blk_end)
        {
            // This is the same block as the previous one, we can read it only once
            // 合并段不再发起独立读取，也不单独校验或释放共享内存。
            vec.copy_flags |= COPY_BUF_COALESCED;
            // 按两段实际起点之差定位前一缓冲中属于本段的首字节。
            vec.buf = read_vec[pos-1].buf + vec.disk_offset - read_vec[pos-1].disk_offset;
        }
        else
        {
            // 无可复用的前段时，按设备读取长度申请满足对齐要求的独占缓冲。
            vec.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, vec.disk_len);
        }
    }
    // 在缺口扫描指定的位置插入，维持逻辑区间的顺序供更旧版本继续查缺。
    read_vec.insert(read_vec.begin() + pos, vec);
}

// 在有序逻辑段之间寻找未覆盖区间，并允许回调通过引用下标插入一个或多个新段。
void blockstore_impl_t::find_holes(std::vector<copy_buffer_t> & read_vec,
    uint32_t item_start, uint32_t item_end,
    std::function<void(int&, uint32_t, uint32_t)> callback)
{
    // 游标指向候选范围内第一个尚未分类的对象内字节。
    auto cur_start = item_start;
    // 从向量开头查找可能与本次候选范围相交的已有分段。
    int i = 0;
    // 每轮交出一个缺口或跳过已有覆盖，游标到达右边界即结束。
    while (cur_start < item_end)
    {
        // COPY_BUF_CSUM_FILL items are fake items inserted in the end, their offsets aren't in order
        // 到达向量末尾、无序校验辅助段或范围外的下一段时，余下区间全部为空。
        if (i >= read_vec.size() || (read_vec[i].copy_flags & COPY_BUF_CSUM_FILL) || read_vec[i].offset >= item_end)
        {
            // Hole (at end): cur_start .. item_end
            // 把最后一个缺口和插入位置交给调用者，辅助段仍留在有序数据段之后。
            callback(i, cur_start, item_end);
            // 右侧已无可能覆盖候选范围的逻辑段。
            break;
        }
        // 下一段从游标之后才开始，两者之间的字节尚无来源。
        else if (read_vec[i].offset > cur_start)
        {
            // Hole: cur_start .. min(read_vec[i].offset, item_end)
            // 缺口最远到下一段起点，不能越过本次候选范围。
            auto cur_end = read_vec[i].offset > item_end ? item_end : read_vec[i].offset;
            // 回调可在当前位置插入分段，并把下标推进到原来的下一段。
            callback(i, cur_start, cur_end);
            // 从缺口末端继续检查已有数据，不再重复报告刚交出的区间。
            cur_start = cur_end;
        }
        // 当前段起点不晚于游标且末端仍在其后，说明游标落在已有覆盖内。
        else if (read_vec[i].offset + read_vec[i].len > cur_start)
        {
            // Allocated: cur_start .. min(read_vec[i].offset + read_vec[i].len, item_end)
            // 按逻辑长度跳过已覆盖部分，校验扩读的范围不占用其他逻辑字节。
            auto cur_end = read_vec[i].offset + read_vec[i].len;
            // 已有段跨过候选末端时，只推进到本轮范围的右边界。
            cur_end = cur_end > item_end ? item_end : cur_end;
            //callback(i, true, cur_start, cur_end);
            // 已覆盖字节不调用补洞回调，从而保留较新版本的内容。
            cur_start = cur_end;
            // 该段的覆盖已经计入游标，下一轮检查后继段。
            i++;
        }
        else
            // 整段都在游标之前，只推进下标，不改变尚待检查的范围。
            i++;
    }
}

// 释放读计划拥有的扩读缓冲，保留日志内存和借自其他分段的地址。
void blockstore_impl_t::free_read_buffers(std::vector<copy_buffer_t> & rv)
{
    // 只有校验块大于位图粒度时，普通读计划才可能分配扩读缓冲。
    if (dsk.csum_block_size > dsk.bitmap_granularity)
    {
        // 逐段核对内存归属，兼顾准备中途撤销和全部事件完成两种清理时机。
        for (auto & vec: rv)
        {
            // 排除共享引用、直读的空指针以及落在整块内存日志地址范围内的借用指针。
            if (!(vec.copy_flags & COPY_BUF_COALESCED) && vec.buf &&
                (!buffer_area || vec.buf < buffer_area || vec.buf >= (uint8_t*)buffer_area + dsk.journal_len))
            {
                // 仅由持有独立分配地址的分段释放这块内存。
                free(vec.buf);
                // 清除所有者的地址，避免再次清理时重复释放。
                vec.buf = NULL;
            }
        }
    }
}

// 汇合一个读请求的磁盘完成事件，等最后一段返回后统一校验、释放和应答。
void blockstore_impl_t::handle_read_event(ring_data_t *data, blockstore_op_t *op)
{
    // 告知块存储主循环已有事件推进，供判断提交队列是否停滞。
    live = true;
    // 每个独立磁盘读无论成败都消耗一个待完成计数。
    PRIV(op)->pending_ops--;
    // 按实际提交的读取长度检查结果，负错误码和短读都不能提供完整数据。
    if (data->res != data->iov.iov_len)
    {
        // read error
        fprintf(stderr, "Disk read failed for object %jx:%jx v%ju: result is %d, expected %zu\n",
            op->oid.inode, op->oid.stripe, op->version, data->res, data->iov.iov_len);
        // 记下整笔请求的读错误，后续成功事件不会清除它。
        op->retval = -EIO;
    }
    // 即使已有分段失败，也必须等其余设备读不再使用请求缓冲后才能收尾。
    if (PRIV(op)->pending_ops == 0)
    {
        // verify checksums if required, but not of a buffer that a failed read didn't fill
        // 所有读均成功且启用了校验时，才回填扩读内容并核对校验值。
        if (op->retval >= 0 && dsk.csum_block_size && !verify_read_checksums(op))
            // 用独立的校验错误通知上层数据与记录不符。
            op->retval = -EDOM;
        // 只有仍未记下错误时才把初始零值换成成功长度。
        else if (op->retval == 0)
            // 返回请求字节数，不把校验扩读和合并段重复计入。
            op->retval = op->len;
        // 校验已不再访问来源记录，归还读引用并允许堆继续回收旧版本。
        heap->unlock_entry(op->oid);
        // 无论数据是否通过校验，都回收为本次读取分配的临时内存。
        free_read_buffers(PRIV(op)->read_vec);
        // 在回调可能销毁请求之前，从块存储的在途集合删除它。
        reads_in_flight.erase(op);
        // 析构私有向量并把最终版本、字节数或错误交给上层回调。
        FINISH_OP(op);
    }
}

// 从扩读缓冲取回请求字节，并逐段比对仍有可靠校验依据的数据。
bool blockstore_impl_t::verify_read_checksums(blockstore_op_t *op)
{
    // 默认允许校验数据区，随后再依据链头是否改变收紧校验范围。
    bool skip_all = false;
    // 只有规划时保存了链头序号，才需要在异步读结束后重新查对象。
    if (PRIV(op)->lsn)
    {
        // 在原读引用仍有效时读取当前链头，检查本次磁盘读期间的变化。
        heap_entry_t *obj = heap->read_entry(op->oid);
        // 当前链头与规划时不同，原数据块的校验依据可能已经改变。
        if (obj->lsn != PRIV(op)->lsn) // check top lsn
        {
            // 对非普通小写段停止比对，独立日志小写仍按自身标志决定是否校验。
            skip_all = true;
        }
    }
    // 取回提交时保存的逻辑区间、物理读取范围和来源记录。
    auto & rv = PRIV(op)->read_vec;
    // 按逻辑段逐一回填，共享同一磁盘读的多个区间也各有自己的输出位置。
    for (auto & vec: rv)
    {
        // 补零段在准备提交时已经填好，没有对应的磁盘校验表。
        if (vec.copy_flags & COPY_BUF_ZERO)
            continue;
        // 扩读段即使随后免于校验，也必须先把有效部分复制到输出区。
        if (vec.copy_flags & COPY_BUF_PADDED)
            // 目标按请求起点定位，来源按实际读起点定位，只复制逻辑长度。
            memcpy(op->buf + vec.offset - op->offset, vec.buf + vec.offset - vec.disk_offset, vec.len);
        // 合并段免去重复比对，显式豁免段直接跳过，链头变化只额外豁免非普通小写。
        if (vec.copy_flags & (COPY_BUF_COALESCED|COPY_BUF_SKIP_CSUM) ||
            skip_all && vec.wr->type() != BS_HEAP_SMALL_WRITE)
            continue;
        // 有扩读缓冲时从其首字节校验，否则直接使用已读到输出区的数据。
        uint8_t *buf = vec.buf ? vec.buf : (op->buf + vec.offset - op->offset);
        // 从来源记录的校验表定位本次实际读取所对应的第一个校验值。
        uint32_t *csums = (uint32_t*)(vec.wr->get_checksums(heap)
            // 对象内校验块下标乘以校验类型低八位给出的单项字节数。
            + (vec.disk_offset/dsk.csum_block_size)*(dsk.data_csum_type & 0xFF)
            // 大写的校验表从对象起点编号，局部写则要扣掉其首个校验块之前的项。
            - ((vec.wr->type() == BS_HEAP_BIG_WRITE || vec.wr->type() == BS_HEAP_BIG_INTENT)
                ? 0 : (vec.wr->small().offset/dsk.csum_block_size)*(dsk.data_csum_type & 0xFF)));
        // 按来源内部位图核对实际读取范围，局部写没有内部位图时按连续数据计算。
        if (!heap->calc_block_checksums(csums, buf, vec.wr->get_int_bitmap(heap),
            // 传入扩读后的半开区间并选择比对模式，失配回调接收位置、期望值和实测值。
            vec.disk_offset, vec.disk_offset+vec.disk_len, false, [&](uint32_t mismatch_pos, uint32_t expected_csum, uint32_t real_csum)
            {
                printf(
                    "Checksum mismatch in object %jx:%jx v%ju, offset 0x%x in %s area at offset 0x%jx during read %x+%x: %08x expected vs %08x actual\n",
                    op->oid.inode, op->oid.stripe, op->version, mismatch_pos,
                    (vec.copy_flags & COPY_BUF_JOURNAL) ? "buffer" : "data", vec.disk_loc + vec.disk_offset,
                    op->offset, op->len,
                    expected_csum, real_csum
                );
            }))
        {
            // 任一受检段失配即停止后续检查，由完成事件把整笔读标为校验失败。
            return false;
        }
    }
    // 所有需要比对的区间均未报告失配，免检区间也已完成必要的回填。
    return true;
}

// 同步查询版本上限内的对象外部位图和实际版本，不发起数据区读取。
int blockstore_impl_t::read_bitmap(object_id oid, uint64_t target_version, void *bitmap, uint64_t *result_version)
{
    // 允许调用者只取位图，不提供版本输出地址。
    if (result_version)
    {
        // 先清零版本，避免对象不存在或没有合格记录时沿用上次查询的结果。
        *result_version = 0;
    }
    // 本次查询在函数内完成，从堆索引直接取得链头，无需跨异步事件保留读引用。
    heap_entry_t *obj = heap->read_entry(oid);
    // 默认按普通缺失返回，命中有版本的删除记录时再区分错误码。
    int res = -ENOENT;
    // 索引未命中时跳过版本扫描，直接进入失败位图清零路径。
    if (obj)
    {
        // 只有命中非删除记录才算成功，删除记录仍可提供返回版本。
        bool found = false;
        // 从链头依次检查未被回滚的记录，本查询不额外限制 stable 标志。
        heap->iterate_with_stable(obj, obj->lsn, [&](heap_entry_t *wr, bool stable)
        {
            // 位图查询先比较版本上限，超过上限的删除记录也会被跳过。
            if (target_version >= wr->version)
            {
                // 若调用者需要结果版本，先记录首个合格版本，再区分数据记录与删除记录。
                if (result_version)
                {
                    // 即使随后返回版本化缺失，也保留本次命中的删除版本。
                    *result_version = wr->version;
                }
                // 命中删除记录时不读取外部位图，也不再查找删除之前的内容。
                if (wr->type() == BS_HEAP_DELETE)
                {
                    // Same rule as data reads: a tombstone (versioned delete) answers
                    // -ENODATA with the recorded version, bare absence -ENOENT
                    // 零版本删除沿用普通缺失，非零版本才表示记录了具体删除版本。
                    if (wr->version != 0)
                    {
                        // 在返回版本之外，用错误码表明对象的缺失已有明确记录。
                        res = -ENODATA;
                    }
                    // 终止遍历并保持未命中数据的状态，随后统一清空输出位图。
                    return false;
                }
                // 首个合格的非删除记录即可满足查询，无须再拼接旧版本数据。
                found = true;
                // 仅查询版本时允许省略位图缓冲。
                if (bitmap)
                {
                    // 返回命中版本完整的外部位图，复制长度为单个对象的位图字节数。
                    memcpy(bitmap, wr->get_ext_bitmap(heap), dsk.clean_entry_bitmap_size);
                }
                // 结果已确定，停止遍历以免被更早版本覆盖。
                return false;
            }
            // 当前版本高于目标上限，继续向更旧的记录查找。
            return true;
        });
        // 有可用的数据记录时保留已复制的位图，跳过失败清理。
        if (found)
        {
            // 同步查询以零表示成功，版本和位图通过各自的输出参数交付。
            return 0;
        }
    }
    // 两种缺失结果都不能把调用者缓冲中原有的位图当成本次结果。
    if (bitmap)
    {
        // 清空整份外部位图，同时保留此前可能已写入的删除版本。
        memset(bitmap, 0, dsk.clean_entry_bitmap_size);
    }
    // 返回普通缺失或版本化缺失，调用者可结合结果版本判断对象状态。
    return res;
}
