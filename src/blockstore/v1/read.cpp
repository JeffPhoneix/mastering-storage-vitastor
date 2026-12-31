// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include <limits.h>
#include "impl.h"
#include "internal.h"

namespace v1 {

// 为一个已选定来源的字节段准备读操作，能在内存中满足时直接填入目标缓冲。
int blockstore_impl_t::fulfill_read_push(blockstore_op_t *op, void *buf, uint64_t offset, uint64_t len,
    uint32_t item_state, uint64_t item_version)
{
    // 空段不占提交槽位，也不会产生需要等待的完成事件。
    if (!len)
    {
        // Zero-length read
        return 1;
    }
    // 上层用删除状态表示未分配区间，不能从旧磁盘内容取值。
    else if (IS_DELETE(item_state))
    {
        // item is unallocated - return zeroes
        // 只清零当前缺口，保留其他版本已经填好的字节。
        memset(buf, 0, len);
        return 1;
    }
    // 调用方必须先排除尚未写完的版本，避免读到正在形成的数据。
    assert(!IS_IN_FLIGHT(item_state));
    // 只有小写的载荷存放在日志中，大写即使有日志记录也要读数据区。
    if (journal.inmemory && IS_JOURNAL(item_state))
    {
        // offset 已换算为日志区内的字节位置，可直接索引驻留副本。
        memcpy(buf, (uint8_t*)journal.buffer + offset, len);
        return 1;
    }
    // 取不到提交槽位时宏会登记 WAIT_SQE 并返回零，让上层撤销本轮准备。
    BS_SUBMIT_GET_SQE(sqe, data);
    // 把目标地址和预期字节数保存在随完成事件返回的描述符中。
    data->iov = (struct iovec){ buf, (size_t)len };
    // 每准备一次设备读就增加一次等待计数，最后一个事件负责整笔收尾。
    PRIV(op)->pending_ops++;
    // 按载荷来源选择设备，并将区内偏移加到对应区域的起始字节位置。
    io_uring_prep_readv(
        sqe,
        IS_JOURNAL(item_state) ? dsk.journal_fd : dsk.data_fd,
        &data->iov, 1,
        (IS_JOURNAL(item_state) ? dsk.journal_offset : dsk.data_offset) + offset
    );
    // 让分段读的完成事件回到原请求，统一检查短读并汇总结果。
    data->callback = [this, op](ring_data_t *data) { handle_read_event(data, op); };
    // 返回成功只表示本段已经安排，设备读仍由外层事件循环提交。
    return 1;
}

// 按对象内字节顺序拆分指定半开区间，回调分别接收已覆盖段和缺口。
void blockstore_impl_t::find_holes(std::vector<copy_buffer_t> & read_vec,
    uint32_t item_start, uint32_t item_end,
    std::function<int(int, bool, uint32_t, uint32_t)> callback)
{
    // 游标始终指向本轮尚未交给回调的第一个字节。
    auto cur_start = item_start;
    // 从有序段首部开始查找，回调在当前位置插入新段后需调整下标。
    int i = 0;
    // 每轮推进区间游标或跳过一个落在游标之前的已有段。
    while (cur_start < item_end)
    {
        // COPY_BUF_CSUM_FILL items are fake items inserted in the end, their offsets aren't in order
        // 到达向量末尾、校验辅助项或范围右侧时，剩余部分都没有逻辑覆盖。
        if (i >= read_vec.size() || read_vec[i].copy_flags & COPY_BUF_CSUM_FILL || read_vec[i].offset >= item_end)
        {
            // Hole (at end): cur_start .. item_end
            // 以未覆盖状态交出整个尾段，之后无需再查找相邻段。
            i += callback(i, false, cur_start, item_end);
            break;
        }
        // 下一段从游标右侧开始，先把两者之间的空隙交给旧版本补齐。
        else if (read_vec[i].offset > cur_start)
        {
            // Hole: cur_start .. min(read_vec[i].offset, item_end)
            // 缺口右端不能越过下一个已有段或本次扫描终点。
            auto cur_end = read_vec[i].offset > item_end ? item_end : read_vec[i].offset;
            // 跳过回调新插入的段数，继续检查原先位于右侧的段。
            i += callback(i, false, cur_start, cur_end);
            cur_start = cur_end;
        }
        // 已有段跨过游标时，只报告它与剩余扫描范围重叠的部分。
        else if (read_vec[i].offset + read_vec[i].len > cur_start)
        {
            // Allocated: cur_start .. min(read_vec[i].offset + read_vec[i].len, item_end)
            auto cur_end = read_vec[i].offset + read_vec[i].len;
            // 已有段可能延伸到本次请求之外，回调只应看到范围内的字节。
            cur_end = cur_end > item_end ? item_end : cur_end;
            // 标记为已覆盖，让读路径保留新版本，让校验路径另找临时缓冲。
            i += callback(i, true, cur_start, cur_end);
            cur_start = cur_end;
            // 除去回调插入的项，还要越过刚处理完的原有段。
            i++;
        }
        else
            // 此段已完全落在游标左侧，不消耗本轮待扫描字节。
            i++;
    }
}

// 从当前版本中只取请求尚缺的字节，并把来源、校验引用和覆盖范围登记到读向量。
int blockstore_impl_t::fulfill_read(blockstore_op_t *read_op,
    uint64_t &fulfilled, uint32_t item_start, uint32_t item_end, // FIXME: Rename item_* to dirty_*
    uint32_t item_state, uint64_t item_version, uint64_t item_location,
    uint64_t journal_sector, uint8_t *csum, int *dyn_data)
{
    // 本轮没有重叠也算安排成功，只有准备设备读失败才要求重试。
    int r = 1;
    // 两个半开区间必须有交集，相邻但不重叠的写入不能贡献数据。
    if (item_start < read_op->offset + read_op->len && item_end > read_op->offset)
    {
        // 同一请求的各版本共用覆盖记录，较新版本先占据自己的范围。
        auto & rv = PRIV(read_op)->read_vec;
        // 取写入和请求中较晚的起点，避免向请求缓冲之前写入。
        auto rd_start = item_start < read_op->offset ? read_op->offset : item_start;
        // 取两个右端中较早的一个，限制本版本能提供的字节。
        auto rd_end = item_end > read_op->offset + read_op->len ? read_op->offset + read_op->len : item_end;
        // 按交集中的缺口逐段安排读取，回调返回本次插入的有序段数。
        find_holes(rv, rd_start, rd_end, [&](int pos, bool alloc, uint32_t start, uint32_t end)
        {
            // 先前已经缺少槽位或该段已被覆盖时，不再增加读请求。
            if (!r || alloc)
                return 0;
            // 磁盘日志的小写可能只露出大校验块的一部分，校验还需要同条记录中的相邻字节。
            if (!journal.inmemory && dsk.csum_block_size > dsk.bitmap_granularity && IS_JOURNAL(item_state) && !IS_DELETE(item_state))
            {
                // 向下对齐到首个校验块，再截到日志记录实际保存的起点。
                uint32_t blk_begin = (start/dsk.csum_block_size) * dsk.csum_block_size;
                blk_begin = blk_begin < item_start ? item_start : blk_begin;
                // 用最后一个有效字节确定末块，避免整块结束时再多读一块。
                uint32_t blk_end = ((end-1) / dsk.csum_block_size + 1) * dsk.csum_block_size;
                // 小写末尾可能不满一块，不能把下一条日志的载荷算进来。
                blk_end = blk_end > item_end ? item_end : blk_end;
                // 把扩大后的校验范围放在向量尾部，实际覆盖段稍后由分散读建立。
                rv.push_back((copy_buffer_t){
                    .copy_flags = COPY_BUF_JOURNAL|COPY_BUF_CSUM_FILL,
                    .offset = blk_begin,
                    .len = blk_end-blk_begin,
                    // 保存加一编码的日志扇区位置，异步读期间据此阻止提前回收。
                    .journal_sector = journal_sector,
                    // 按首块相对记录首块的距离移动校验指针，类型低八位给出每项字节数。
                    .csum_buf = (!csum ? NULL : (csum + (blk_begin/dsk.csum_block_size -
                        item_start/dsk.csum_block_size) * (dsk.data_csum_type & 0xFF))),
                    .dyn_data = dyn_data,
                });
                // 校验项借用脏记录的动态数据，必须持有到撤销或完成校验。
                if (dyn_data)
                {
                    (*dyn_data)++;
                }
                // Submit the journal checksum block read
                // 从尾部取刚追加的项，以日志载荷位置减对象内起点换算读基址，首尾不补零。
                if (!read_checksum_block(read_op, 1, fulfilled, item_location - item_start, false))
                {
                    // 记住分批准备失败，让外层撤销同一请求已经安排的各段。
                    r = 0;
                }
                // 内层已自行插入实际覆盖段，外层回调不再额外报告插入数。
                return 0;
            }
            // 普通缺口可直接落入请求缓冲，记录它对应的对象区间和介质来源。
            copy_buffer_t el = {
                .copy_flags = (IS_JOURNAL(item_state) ? COPY_BUF_JOURNAL : COPY_BUF_DATA),
                .offset = start,
                .len = end-start,
                // 从当前记录载荷首字节向后移动缺口在记录内的距离。
                .disk_offset = item_location + start - item_start,
                // 只有日志载荷需要登记扇区，零值表示该段不占用日志引用。
                .journal_sector = (IS_JOURNAL(item_state) ? journal_sector : 0),
                // 有校验数组时跳过缺口之前的完整校验块。
                .csum_buf = !csum ? NULL : (csum + (start - item_start) / dsk.csum_block_size * (dsk.data_csum_type & 0xFF)),
                .dyn_data = dyn_data,
            };
            // 每个引用动态元数据的向量项独立计数，脏记录被移除后仍可校验。
            if (dyn_data)
            {
                (*dyn_data)++;
            }
            // 数据区大写需要保护物理块，后续由 fulfill_clean_read 统一登记引用。
            if (IS_BIG_WRITE(item_state))
            {
                // If we don't track it then we may IN THEORY read another object's data:
                // submit read -> remove the object -> flush remove -> overwrite with another object -> finish read
                // Very improbable, but possible
                // 用最大值表示已计划读盘但尚未登记具体块位置。
                PRIV(read_op)->clean_loc_used = UINT64_MAX;
            }
            // 插入缺口原来的位置，保持逻辑覆盖段按偏移排序。
            rv.insert(rv.begin() + pos, el);
            // 累计本轮新安排的逻辑字节，设备完成情况另由 pending_ops 跟踪。
            fulfilled += el.len;
            // 目标地址相对请求起点计算，读源地址则相对当前记录起点计算。
            if (!fulfill_read_push(read_op,
                (uint8_t*)read_op->buf + el.offset - read_op->offset,
                item_location + el.offset - item_start,
                el.len, item_state, item_version))
            {
                // 已插入的段留给统一撤销路径释放，后续缺口停止安排。
                r = 0;
            }
            // 已在当前位置插入一项，扫描器要越过它。
            return 1;
        });
    }
    // 向版本扫描者报告整次安排是否成功，区别于回调的插入计数。
    return r;
}

// 根据数据块的区内字节位置定位清洁条目的位图，offset 是相对内部位图的字节偏移。
uint8_t* blockstore_impl_t::get_clean_entry_bitmap(uint64_t block_loc, int offset)
{
    uint8_t *clean_entry_bitmap;
    // 每个数据块对应一个元数据条目，先将字节位置换成条目序号。
    uint64_t meta_loc = block_loc / dsk.data_block_size;
    // 完整元数据驻内存时按磁盘元数据块的条目布局寻址。
    if (inmemory_meta)
    {
        // 每块只容纳整数个条目，块尾余量不能当作下一条目的开头。
        uint64_t sector = (meta_loc / (dsk.meta_block_size / dsk.clean_entry_size)) * dsk.meta_block_size;
        // 余数给出条目在所属元数据块内的序号。
        uint64_t pos = (meta_loc % (dsk.meta_block_size / dsk.clean_entry_size));
        // 跳过固定条目头，再按调用方给出的偏移选择内部或外部位图。
        clean_entry_bitmap = ((uint8_t*)metadata_buffer + sector + pos*dsk.clean_entry_size + sizeof(clean_disk_entry) + offset);
    }
    else
        // 精简缓存为每个数据块紧邻保存两份位图，无需跳过磁盘条目头。
        clean_entry_bitmap = (uint8_t*)(clean_bitmaps + meta_loc*2*dsk.clean_entry_bitmap_size + offset);
    return clean_entry_bitmap;
}

// 为跨多个位图单元的校验块补齐零段并合并待读范围，返回追加的辅助读段数。
int blockstore_impl_t::fill_partial_checksum_blocks(std::vector<copy_buffer_t> & rv, uint64_t & fulfilled,
    uint8_t *clean_entry_bitmap, int *dyn_data, bool from_journal, uint8_t *read_buf,
    uint32_t read_offset, uint32_t read_end, uint32_t item_start, uint32_t item_end)
{
    // 空请求没有末字节，直接返回可避免计算 read_end 减一时下溢。
    if (read_end == read_offset)
        return 0;
    // 只统计需要读取的连续区间，已覆盖段和零段不增加此计数。
    int required = 0;
    // 前台读把缓冲基址换成可直接加对象偏移的形式，刷盘扫描可不提供缓冲。
    if (read_buf)
        read_buf -= read_offset;
    // 在裁剪写入边界前记住原始请求首末字节所属的校验块。
    uint32_t last_block = (read_end-1)/dsk.csum_block_size;
    uint32_t start_block = read_offset/dsk.csum_block_size;
    // 大写记录的校验数组从其自身首块开始编号。
    uint32_t item_start_block = item_start/dsk.csum_block_size;
    uint32_t end_block = 0;
    // 为大写有效区间以外的缺口建立零段，避免读取该块上残留的旧内容。
    auto zero_range = [&](int pos, bool alloc, uint32_t cur_start, uint32_t cur_end)
    {
        // 更近版本已写入的部分必须保留，即使它位于当前大写范围之外。
        if (alloc)
            return 0;
        // 零段也占据逻辑区间，后续查找缺口时不能再次填充。
        copy_buffer_t el = {
            .copy_flags = COPY_BUF_ZERO,
            .offset = cur_start,
            .len = cur_end-cur_start,
        };
        // 将零段插到覆盖列表的对应位置，维持按对象偏移递增的顺序。
        rv.insert(rv.begin() + pos, el);
        // 有用户缓冲时立即补零，刷盘规划只需要区间描述。
        if (read_buf)
            memset(read_buf + el.offset, 0, el.len);
        // 补零同样满足请求字节，但不需要设备完成事件。
        fulfilled += el.len;
        return 1;
    };
    // 请求从大写起点之前开始时，先处理两者之间的前缀。
    if (read_offset < item_start)
    {
        // Zero-fill the beginning
        // 前缀最多延伸到请求末尾，只清零尚未被其他版本覆盖的部分。
        find_holes(rv, read_offset, item_start < read_end ? item_start : read_end, zero_range);
        // 后续设备读的候选范围从有效数据起点开始。
        read_offset = item_start;
    }
    // 请求越过大写末尾时，尾部也不能回退到旧版本的数据。
    if (read_end > item_end)
    {
        // Zero-fill the end
        // 从有效数据末尾和当前请求起点中较晚的位置开始补零。
        find_holes(rv, read_offset < item_end ? item_end : read_offset, read_end, zero_range);
        // 将后续校验块检查限制到当前记录实际包含的字节。
        read_end = item_end;
    }
    // 顺次检查请求涉及的校验块，整段可跳过时直接推进到下一块。
    while (start_block <= last_block)
    {
        // 只检查块与请求的交集，大写记录没有内部空洞，普通清洁块则按位图补零。
        if (read_range_fulfilled(rv, fulfilled, read_buf, from_journal ? NULL : clean_entry_bitmap,
            start_block*dsk.csum_block_size < read_offset ? read_offset : start_block*dsk.csum_block_size,
            (start_block+1)*dsk.csum_block_size > read_end ? read_end : (start_block+1)*dsk.csum_block_size))
        {
            // read_range_fulfilled() also adds zero-filled areas
            // 当前块所需字节均已有来源，不必为校验额外读盘。
            start_block++;
        }
        else
        {
            // Find a sequence of checksum blocks required to be read
            // 从首个仍有数据缺口的块开始合并相邻读操作。
            end_block = start_block;
            // 后一块仍在请求内且也需要读盘时才扩展，遇到已满足的块即停止。
            while ((end_block+1)*dsk.csum_block_size < read_end &&
                !read_range_fulfilled(rv, fulfilled, read_buf, from_journal ? NULL : clean_entry_bitmap,
                    (end_block+1)*dsk.csum_block_size < read_offset ? read_offset : (end_block+1)*dsk.csum_block_size,
                    (end_block+2)*dsk.csum_block_size > read_end ? read_end : (end_block+2)*dsk.csum_block_size))
            {
                end_block++;
            }
            // 把最后一个待读块号换成右端不包含的块号。
            end_block++;
            // OK, mark this range as required
            // 向校验块边界扩读，但首尾不能超出本条写入实际拥有的数据。
            uint32_t rv_start = start_block*dsk.csum_block_size < item_start ? item_start : start_block*dsk.csum_block_size;
            uint32_t rv_end = end_block*dsk.csum_block_size > item_end ? item_end : end_block*dsk.csum_block_size;
            // 把待校验范围追加到尾部，避免它被误当成已经填入请求的普通数据。
            rv.push_back((copy_buffer_t){
                // 标明重定向大写的校验来自日志记录，载荷仍从数据设备读取。
                .copy_flags = COPY_BUF_CSUM_FILL | (from_journal ? COPY_BUF_JOURNALED_BIG : 0),
                .offset = rv_start,
                .len = rv_end - rv_start,
                // save checksum reference if we're reading clean data from the journal
                // 大写只有一份外部位图，越过它后按相对块号取校验值。
                .csum_buf = from_journal
                    ? clean_entry_bitmap + dsk.clean_entry_bitmap_size + (start_block-item_start_block)*(dsk.data_csum_type & 0xFF)
                    : NULL,
                .dyn_data = dyn_data,
            });
            // 每段各持一份动态数据引用，避免异步校验时记录已被刷盘移除。
            if (dyn_data)
            {
                (*dyn_data)++;
            }
            // 下一轮从合并范围之后继续，计数按连续范围而非单块累加。
            start_block = end_block;
            required++;
        }
    }
    // 调用者据此从向量尾部逐项取出本轮需要安排的校验读。
    return required;
}

// read_buf should be == op->buf - op->offset
// 检查范围内是否还缺真实数据，同时把内部位图标出的未分配区间登记为已补零。
bool blockstore_impl_t::read_range_fulfilled(std::vector<copy_buffer_t> & rv, uint64_t & fulfilled, uint8_t *read_buf,
    uint8_t *clean_entry_bitmap, uint32_t item_start, uint32_t item_end)
{
    // 任何一个未覆盖且有数据的区间都会使整段仍需读盘。
    bool all_done = true;
    // 仅在现有覆盖段之间检查分配位，避免零段覆盖较新的写入。
    find_holes(rv, item_start, item_end, [&](int pos, bool alloc, uint32_t cur_start, uint32_t cur_end)
    {
        // 已有来源的字节无需再检查旧块位图。
        if (alloc)
            return 0;
        // 未提供内部位图时，缺口全部按有效数据处理，不能推断为零。
        if (!clean_entry_bitmap)
        {
            all_done = false;
            return 0;
        }
        // 一个缺口可能被分成多段零区，记录插入数以修正后续位置。
        int diff = 0;
        // 将对象内字节边界换成位图单元下标，右边界不参与扫描。
        uint32_t bmp_start = cur_start/dsk.bitmap_granularity;
        uint32_t bmp_end = cur_end/dsk.bitmap_granularity;
        uint32_t bmp_pos = bmp_start;
        // 交替扫描连续的未分配位和已分配位，直到走完整个缺口。
        while (bmp_pos < bmp_end)
        {
            // 每字节容纳八个位，连续零位可以合并为一次补零。
            while (bmp_pos < bmp_end && !(clean_entry_bitmap[bmp_pos >> 3] & (1 << (bmp_pos & 0x7))))
                bmp_pos++;
            // 只有实际跨过零位时才创建覆盖项，避免插入空段。
            if (bmp_pos > bmp_start)
            {
                // zero fill
                // 将连续零位的起点和数量换回对象内字节偏移与长度。
                copy_buffer_t el = {
                    .copy_flags = COPY_BUF_ZERO,
                    .offset = bmp_start*dsk.bitmap_granularity,
                    .len = (bmp_pos-bmp_start)*dsk.bitmap_granularity,
                };
                // 同一缺口先前插入的零段会把当前插入点向后推移。
                rv.insert(rv.begin() + pos + diff, el);
                // 前台请求同步写零，刷盘调用只保留零段描述。
                if (read_buf)
                    memset(read_buf + el.offset, 0, el.len);
                // 新覆盖的零段计入逻辑完成量，并计入扫描器要跳过的项数。
                fulfilled += el.len;
                diff++;
            }
            bmp_start = bmp_pos;
            // 越过连续已分配单元，给下一段零区找到起点。
            while (bmp_pos < bmp_end && (clean_entry_bitmap[bmp_pos >> 3] & (1 << (bmp_pos & 0x7))))
                bmp_pos++;
            // 发现任一已分配单元就需读盘，但仍继续找出后面的零段。
            if (bmp_pos > bmp_start)
            {
                // something is to be read
                all_done = false;
            }
            bmp_start = bmp_pos;
        }
        // 让外层扫描器越过本缺口新增的所有零段。
        return diff;
    });
    // 真值表示现有覆盖和本轮补零已经满足整个区间。
    return all_done;
}

// 为校验范围构造分散读，让请求缺口直接接收数据，其余校验字节落入临时缓冲。
bool blockstore_impl_t::read_checksum_block(blockstore_op_t *op, int rv_pos, uint64_t &fulfilled, uint64_t clean_loc, bool padded)
{
    auto & rv = PRIV(op)->read_vec;
    // rv_pos 从尾部按一开始计数，前面插入覆盖项后仍能重新找到辅助项。
    auto *vi = &rv[rv.size()-rv_pos];
    // 先保存实际读取区间，后面会复用辅助项的长度字段保存向量布局。
    uint32_t item_start = vi->offset, item_end = vi->offset+vi->len;
    // 临时区只容纳不能写进请求缓冲的字节，向量表另按项数分配。
    uint32_t fill_size = 0;
    int n_iov = 0;
    // 第一遍只估算临时空间和向量数量，避免构造途中移动缓冲。
    find_holes(rv, item_start, item_end, [&](int pos, bool alloc, uint32_t cur_start, uint32_t cur_end)
    {
        // 新版本已经占用的区间仍需读取旧值参与本次校验，必须另存。
        if (alloc)
        {
            fill_size += cur_end-cur_start;
            n_iov++;
        }
        else
        {
            // 校验范围伸到请求之前时，为多读的前缀预留临时空间。
            if (cur_start < op->offset)
            {
                fill_size += op->offset-cur_start;
                n_iov++;
                // 剩余部分从请求首字节开始，才能直接映射到用户缓冲。
                cur_start = op->offset;
            }
            // 请求末尾以外的校验字节也只能读入临时区。
            if (cur_end > op->offset+op->len)
            {
                fill_size += cur_end-(op->offset+op->len);
                n_iov++;
                cur_end = op->offset+op->len;
            }
            // 去掉请求外的两端后，非空交集还需要一个直达用户缓冲的向量。
            if (cur_end > cur_start)
            {
                n_iov++;
            }
        }
        return 0;
    });
    // 数据区记录首端不对齐时，为校验所需的虚拟零前缀留一个向量。
    if (padded && (item_start % dsk.csum_block_size))
    {
        n_iov++;
    }
    // 数据区记录末端不对齐时，为补足末块的零后缀单独留位。
    if (padded && (item_end % dsk.csum_block_size))
    {
        n_iov++;
    }
    // 一次分配对齐的临时数据区和向量表，完成或撤销时可一起释放。
    void *buf = memalign_or_die(MEM_ALIGNMENT, fill_size + n_iov*sizeof(struct iovec));
    // 向量表紧跟临时字节区，完成回调可凭区长重新定位。
    iovec *iov = (struct iovec*)((uint8_t*)buf+fill_size);
    // 第二遍把先前的容量计数改作向量和临时区的写入游标。
    n_iov = 0;
    fill_size = 0;
    // 需要完整校验块时，首段之前缺失的字节由共享零缓冲提供。
    if (padded && (item_start % dsk.csum_block_size))
    {
        iov[n_iov++] = (struct iovec){ zero_object, item_start % dsk.csum_block_size };
    }
    // 第二遍按介质顺序串起所有向量，使一次分散读能同时满足校验和请求。
    find_holes(rv, item_start, item_end, [&](int pos, bool alloc, uint32_t cur_start, uint32_t cur_end)
    {
        // 仅当本轮新增逻辑覆盖项时才需要外层扫描器跳过它。
        int res = 0;
        // 已覆盖部分的旧数据只用于校验，不得改写已选中的新版本字节。
        if (alloc)
        {
            // 将这部分映射到临时区下一个空闲位置。
            iov[n_iov++] = (struct iovec){ (uint8_t*)buf+fill_size, cur_end-cur_start };
            fill_size += cur_end-cur_start;
        }
        else
        {
            // 先接收请求之前的扩读数据，再把区间起点推进到用户缓冲起点。
            if (cur_start < op->offset)
            {
                iov[n_iov++] = (struct iovec){ (uint8_t*)buf+fill_size, op->offset-cur_start };
                fill_size += op->offset-cur_start;
                cur_start = op->offset;
            }
            // 直接写入用户缓冲的部分最多到请求右边界。
            auto lim_end = cur_end > op->offset+op->len ? op->offset+op->len : cur_end;
            // 只有缺口与请求真正重叠时才增加逻辑覆盖量。
            if (lim_end > cur_start)
            {
                // 用对象内偏移减去请求起点，定位这段数据的最终落点。
                iov[n_iov++] = (struct iovec){ (uint8_t*)op->buf+cur_start-op->offset, lim_end-cur_start };
                // 标记为合并读的子段，完成时由所属辅助项统一校验。
                rv.insert(rv.begin() + pos, (copy_buffer_t){
                    .copy_flags = COPY_BUF_DATA|COPY_BUF_COALESCED,
                    .offset = cur_start,
                    .len = lim_end-cur_start,
                });
                // 只计入直达请求的字节，临时扩读和虚拟零段均不计入。
                fulfilled += lim_end-cur_start;
                res++;
            }
            // 将请求右边界以外的部分接到临时区，保持校验字节顺序。
            if (cur_end > op->offset+op->len)
            {
                iov[n_iov++] = (struct iovec){ (uint8_t*)buf+fill_size, cur_end - (op->offset+op->len) };
                fill_size += cur_end - (op->offset+op->len);
                cur_end = op->offset+op->len;
            }
        }
        // 通知扫描器本轮是否在当前缺口插入了合并读子段。
        return res;
    });
    // 数据区末块不足时，补到下一校验边界的字节只参与计算。
    if (padded && (item_end % dsk.csum_block_size))
    {
        iov[n_iov++] = (struct iovec){ zero_object, dsk.csum_block_size - (item_end % dsk.csum_block_size) };
    }
    // 前面的插入可能使向量重新分配，必须重新取得辅助项地址。
    vi = &rv[rv.size()-rv_pos];
    // Save buf into read_vec too but in a creepy way
    // FIXME: Shit, something else should be invented %)
    // 将规划阶段的辅助项改成完成阶段可恢复完整校验视图的描述符。
    *vi = (copy_buffer_t){
        .copy_flags = vi->copy_flags,
        // 含虚拟前缀时，校验视图从对齐后的块首开始。
        .offset = (padded ? vi->offset - vi->offset % dsk.csum_block_size : vi->offset),
        // 高三十二位保存含零段的向量数，低三十二位保存向量表之前的临时字节数。
        .len = ((uint64_t)n_iov << 32) | fill_size,
        // 保存校验视图在所属区域内的位置，完成时据此定位数据块和块内偏移。
        .disk_offset = clean_loc + (padded ? vi->offset - vi->offset % dsk.csum_block_size : vi->offset),
        // 保留日志占用标记和缓冲所有权，供撤销或最后一次完成时清理。
        .journal_sector = vi->journal_sector,
        .buf = (uint8_t*)buf,
        // 校验指针及其动态引用必须随辅助项保留到异步读结束。
        .csum_buf = vi->csum_buf,
        .dyn_data = vi->dyn_data,
    };
    // 完整向量表已保存，实际设备读要越过只供校验使用的零前缀。
    if (padded && (item_start % dsk.csum_block_size))
    {
        iov++;
        n_iov--;
    }
    // 同样排除虚拟零后缀，避免把设备数据写进共享零缓冲。
    if (padded && (item_end % dsk.csum_block_size))
    {
        n_iov--;
    }
    // 小写从日志设备读取，日志描述的大写和清洁块都从数据设备读取。
    int submit_fd = (vi->copy_flags & COPY_BUF_JOURNAL ? dsk.journal_fd : dsk.data_fd);
    // 选择与文件描述符对应的区域基址，后续再叠加记录和批次偏移。
    uint64_t submit_offset = (vi->copy_flags & COPY_BUF_JOURNAL ? journal.offset : dsk.data_offset);
    // 记录前面各批实际读取的字节数，不能用向量个数推算设备偏移。
    uint32_t d_pos = 0;
    // 单次分散读受 IOV_MAX 限制，过长的向量表按原顺序拆成多批。
    for (int n_pos = 0; n_pos < n_iov; n_pos += IOV_MAX)
    {
        // 最后一批只提交尚未处理的向量。
        int n_cur = n_iov-n_pos < IOV_MAX ? n_iov-n_pos : IOV_MAX;
        // 任一批取不到槽位都要由上层撤销整笔请求，不能只保留前几批。
        BS_SUBMIT_GET_SQE(sqe, data);
        // 分批后的每个设备请求都会独立返回一次完成事件。
        PRIV(op)->pending_ops++;
        // 设备读取从实际记录起点开始，虚拟补零不占介质字节。
        io_uring_prep_readv(sqe, submit_fd, iov + n_pos, n_cur, submit_offset + clean_loc + item_start + d_pos);
        // 各批共享原请求，等所有数据和元数据读都结束后再校验。
        data->callback = [this, op](ring_data_t *data) { handle_read_event(data, op); };
        // 拆成多批时必须逐批计算期望长度，否则正常的单批完成也会被判为短读。
        if (n_pos > 0 || n_iov > IOV_MAX)
        {
            uint32_t d_len = 0;
            // 各向量长度可能不同，累加本批所有实际接收区间。
            for (int i = 0; i < n_cur; i++)
                d_len += iov[n_pos+i].iov_len;
            // 保存本批短读检查的基准，并把下一批起点推进相同字节数。
            data->iov.iov_len = d_len;
            d_pos += d_len;
        }
        else
            // 未拆批时实际区间长度就是本次设备读应返回的字节数。
            data->iov.iov_len = item_end-item_start;
    }
    // 数据设备上的读还要登记物理块引用，日志读则由扇区引用保护。
    if (!(vi->copy_flags & COPY_BUF_JOURNAL))
    {
        // Reads running parallel to flushes of the same clean block may read
        // a mixture of old and new data. So we don't verify checksums for such blocks.
        // 留下待登记标记，交给外层按数据块基址统一记录变化计数。
        PRIV(op)->clean_loc_used = UINT64_MAX;
    }
    return true;
}

// 按版本从新到旧拼出一次对象读，返回零要求留队重试，返回二允许从提交队列移除。
int blockstore_impl_t::dequeue_read(blockstore_op_t *read_op)
{
    // 按对象选择清洁索引分片，查找已刷入数据区的基准版本。
    auto & clean_db = clean_db_shard(read_op->oid);
    auto clean_it = clean_db.find(read_op->oid);
    // 用最大版本找出本对象所有脏记录之后的位置，准备逆序查找。
    auto dirty_it = dirty_db.upper_bound((obj_ver_id){
        .oid = read_op->oid,
        .version = UINT64_MAX,
    });
    // 只有存在前驱时才能后退，前驱还可能属于另一个对象。
    if (dirty_it != dirty_db.begin())
        dirty_it--;
    // 分别确认清洁条目存在及脏索引候选确实属于当前对象。
    bool clean_found = clean_it != clean_db.end();
    bool dirty_found = (dirty_it != dirty_db.end() && dirty_it->first.oid == read_op->oid);
    // 两个索引都没有对象时，不需要准备任何设备读。
    if (!clean_found && !dirty_found)
    {
        // 用零版本和不存在错误回答，不能把输入的目标版本当成实际版本。
        read_op->version = 0;
        read_op->retval = -ENOENT;
        // 先销毁请求私有状态再回调，上层此后可以释放请求。
        FINISH_OP(read_op);
        // 同步答复已完成，外层只需移除队列项。
        return 2;
    }
    // 每次尝试重新统计已安排的逻辑字节，避免沿用上一次撤销的结果。
    uint64_t fulfilled = 0;
    // 重置本轮预期的设备完成数和数据块引用标记。
    PRIV(read_op)->pending_ops = 0;
    PRIV(read_op)->clean_loc_used = 0;
    // 读向量随请求存活，既记录版本覆盖关系也保管异步校验资源。
    auto & rv = PRIV(read_op)->read_vec;
    // 在所有准备成功前单独保存选中的版本，重试仍需原始版本上限。
    uint64_t result_version = 0;
    // 有本对象的脏记录时先取新数据，清洁版本只负责补缺。
    if (dirty_found)
    {
        // 每轮检查一个更旧的版本，越过对象边界即结束。
        while (dirty_it->first.oid == read_op->oid)
        {
            dirty_entry& dirty = dirty_it->second;
            // 排除尚在提交及更早阶段的记录，并限制版本不超过请求上限，无须等到稳定。
            bool version_ok = !IS_IN_FLIGHT(dirty.state) && read_op->version >= dirty_it->first.version;
            // 不可见的记录既不决定返回版本，也不占据请求区间。
            if (version_ok)
            {
                // 可见删除截断旧数据的可见性，不能再回退到清洁版本。
                if (IS_DELETE(dirty.state))
                {
                    // 到达删除记录时应当尚未选中更近的有效版本。
                    assert(!result_version);
                    // 删除按对象不存在答复，返回版本清零。
                    read_op->version = 0;
                    read_op->retval = -ENOENT;
                    // 删除分支直接完成读请求，不等待日志回收。
                    FINISH_OP(read_op);
                    return 2;
                }
                // 启用校验且元数据单独分配时，向量项需要持有开头的引用计数。
                int *dyn_data = (int*)(dsk.csum_block_size > 0 && alloc_dyn_data ? dirty.dyn_data : NULL);
                // 动态布局跳过引用计数，内联布局则直接从字段本身取外部位图。
                uint8_t *bmp_ptr = (alloc_dyn_data
                    ? (uint8_t*)dirty.dyn_data + sizeof(int) : (uint8_t*)&dirty.dyn_data);
                // 首个可见版本决定对象版本和位图，即使它没有覆盖本次读取的字节。
                if (!result_version)
                {
                    // 后续较旧记录只提供缺失数据，不能降低已选中的返回版本。
                    result_version = dirty_it->first.version;
                    // 调用方要求属性时才复制选中版本的一整份外部位图。
                    if (read_op->bitmap)
                    {
                        memcpy(read_op->bitmap, bmp_ptr, dsk.clean_entry_bitmap_size);
                    }
                }
                // If inmemory_journal is false, journal trim will have to wait until the read is completed
                // 排除删除后，非日志载荷是重定向大写，实际数据位于数据设备。
                if (!IS_JOURNAL(dirty.state))
                {
                    // Read from data disk, possibly checking checksums
                    // 传入大写的有效字节边界和脏项位图，以便范围外补零并沿用该版本校验值。
                    if (!fulfill_clean_read(read_op, fulfilled, bmp_ptr, dyn_data,
                        dirty.offset, dirty.offset+dirty.len, dirty.location, dirty_it->first.version))
                    {
                        // 数据块或校验读未能全部安排，撤销此前版本准备的读操作。
                        goto undo_read;
                    }
                }
                else
                {
                    // Copy from memory or read from journal, possibly checking checksums
                    // 小写按日志载荷位置补缺，扇区位置加一以保留零哨兵，驻内存时不传校验数组。
                    if (!fulfill_read(read_op, fulfilled, dirty.offset, dirty.offset + dirty.len,
                        dirty.state, dirty_it->first.version, dirty.location, dirty.journal_sector+1,
                        journal.inmemory || !dsk.csum_block_size ? NULL : bmp_ptr+dsk.clean_entry_bitmap_size, dyn_data))
                    {
                        // 日志读缺少提交资源时也必须整笔回退，不能交付部分结果。
                        goto undo_read;
                    }
                }
            }
            // 请求字节已全部安排或已到索引首项时停止，零长度请求也会命中长度条件。
            if (fulfilled == read_op->len || dirty_it == dirty_db.begin())
            {
                break;
            }
            // 继续寻找能够填补剩余缺口的更旧记录。
            dirty_it--;
        }
    }
    // 存在清洁条目时，它既可提供默认版本，也可补齐脏写没有覆盖的部分。
    if (clean_found)
    {
        // 未选中脏版本才采用清洁版本，此处分支没有再次比较请求版本上限。
        if (!result_version)
        {
            result_version = clean_it->second.version;
            // 仅在清洁条目决定返回版本时才用它的外部位图答复。
            if (read_op->bitmap)
            {
                // 跳过第一份内部位图，取供上层解释对象内容的第二份位图。
                void *bmp_ptr = get_clean_entry_bitmap(clean_it->second.location, dsk.clean_entry_bitmap_size);
                memcpy(read_op->bitmap, bmp_ptr, dsk.clean_entry_bitmap_size);
            }
        }
        // 新版本已覆盖全部请求时，无须再查清洁块的分配位或校验值。
        if (fulfilled < read_op->len)
        {
            // 以完整数据块为候选，空位图参数让被调方自行查找内部位图。
            if (!fulfill_clean_read(read_op, fulfilled, NULL, NULL, 0, dsk.data_block_size,
                clean_it->second.location, clean_it->second.version))
            {
                // 清洁数据或元数据读缺少槽位时，连同先前的日志读一起撤销。
                goto undo_read;
            }
        }
    }
    // 索引有记录也可能没有可见版本，例如只有尚未写完的脏项。
    if (!result_version)
    {
        // May happen if there are entries in dirty_db but all of them are !version_ok
        // 没有可返回的版本时报告对象不存在，不能把空结果当作成功读。
        read_op->version = 0;
        read_op->retval = -ENOENT;
        // 没有后续完成事件接管资源，回调前先清理读向量持有的引用。
        release_read_vec(read_op);
        // 直接通知上层本次版本查找失败，并允许外层移除队列项。
        FINISH_OP(read_op);
        return 2;
    }
    // 找到对象后，每个请求字节都必须已经安排为数据读、内存复制或补零。
    assert(fulfilled == read_op->len);
    // 所有可能回退的准备步骤都已通过，现在才把版本上限替换为实际版本。
    read_op->version = result_version;
    // 没有设备事件可等时，当前调用负责完成整笔请求。
    if (!PRIV(read_op)->pending_ops)
    {
        // everything is fulfilled from memory
        // 未建立任何数据段时，按未分配区域的语义清空请求缓冲。
        if (!PRIV(read_op)->read_vec.size())
        {
            // region is not allocated - return zeroes
            memset(read_op->buf, 0, read_op->len);
        }
        // Nothing was submitted, so no completion handler will run - release the
        // references the read vector holds on entry bitmaps and checksums
        // 内存复制也可能借用了脏项元数据，同步完成前归还这些引用。
        release_read_vec(read_op);
        // 成功读以请求字节数答复，零长度读仍可携带选中的版本和位图。
        read_op->retval = read_op->len;
        // 同步结果已就绪，回调之后不再访问请求私有状态。
        FINISH_OP(read_op);
        return 2;
    }
    // 只有直接从日志设备异步取数时，才需要将扇区保留到最后一个事件。
    if (!journal.inmemory)
    {
        // Journal trim has to wait until the read is completed - record journal sector usage
        // 按向量项逐次增持，多个缺口来自同一扇区时也要分别配对释放。
        for (auto & rv: PRIV(read_op)->read_vec)
        {
            // 零表示没有日志引用，非零值减一还原 used_sectors 的扇区位置键。
            if (rv.journal_sector)
                journal.used_sectors.at(rv.journal_sector-1)++;
        }
    }
    // 先用零表示尚未发现错误，最后一个完成事件才写入成功字节数。
    read_op->retval = 0;
    // 请求离开提交队列后仍由在途集合跟踪，直到设备事件全部返回。
    reads_in_flight.insert(read_op);
    // 允许外层移除队列项，实际回调留给 handle_read_event。
    return 2;
undo_read:
    // need to wait. undo added requests, don't dequeue op
    // 撤销已登记的数据块引用，尚未登记的最大值标记也在这里清除。
    release_clean(read_op);
    // 临时校验缓冲和动态引用已可能分配，日志扇区引用此时尚未增加。
    release_read_vec(read_op);
    // 丢弃本次版本覆盖计划，下次尝试必须重新检查索引。
    rv.clear();
    // 外层收到零后恢复本轮之前的提交位置，保留请求等待可用槽位。
    return 0;
}

// Free the buffers and drop the references that a read vector holds on the bitmaps and
// checksums of dirty entries. Safe to call more than once.
// 在无需等待设备完成的出口，释放读向量拥有的临时内存及借用的脏项引用。
void blockstore_impl_t::release_read_vec(blockstore_op_t *read_op)
{
    // 清理已完成准备和只完成部分准备的项，不能假定每项都有缓冲。
    for (auto & vec: PRIV(read_op)->read_vec)
    {
        // 只有校验辅助项拥有这里分配的缓冲，普通段可能直接指向调用方内存。
        if ((vec.copy_flags & COPY_BUF_CSUM_FILL) && vec.buf)
        {
            // 连同尾部向量表一起释放并清空指针，重复清理时不再释放。
            free(vec.buf);
            vec.buf = NULL;
        }
        // 逐项归还动态位图或校验数组的引用，最后一个持有者释放内存。
        free_dirty_dyn_data(vec);
    }
}

// 归还请求占用的数据块引用，最后一个读者负责兑现刷盘推迟的物理块释放。
void blockstore_impl_t::release_clean(blockstore_op_t *op)
{
    // 最大值只表示计划读数据块，尚未对实际位置增加引用。
    if (PRIV(op)->clean_loc_used == UINT64_MAX)
    {
        // 清掉未兑现的登记意图，避免把哨兵当作真实块地址。
        PRIV(op)->clean_loc_used = 0;
    }
    // 非零实值保存块位置加一，因此位于数据区起点的块也能被追踪。
    if (PRIV(op)->clean_loc_used)
    {
        // Release clean data block
        // 还原数据区内字节位置，查找读路径与刷盘路径共享的占用记录。
        auto uo_it = used_clean_objects.find(PRIV(op)->clean_loc_used - 1);
        // 只有找到实际引用记录才可递减，避免凭空建立占用项。
        if (uo_it != used_clean_objects.end())
        {
            // 每笔请求对同一物理块只登记一次，按请求归还。
            uo_it->second.refs--;
            // 仍有其他读者时必须保留该位置和延迟释放标记。
            if (uo_it->second.refs <= 0)
            {
                // 只有刷盘等路径已要求释放的旧块才应归还分配器。
                if (uo_it->second.was_freed)
                {
                    // 将区内字节位置换成块号，清除占用位后该块才可重新分配。
                    data_alloc->set((PRIV(op)->clean_loc_used - 1) / dsk.data_block_size, false);
                }
                // 最后一个读者离开后不再需要保存块的变化计数。
                used_clean_objects.erase(uo_it);
            }
        }
        // 清除请求上的引用标记，防止后续清理重复扣减。
        PRIV(op)->clean_loc_used = 0;
    }
}

// 为刷盘扫描中的非对齐日志片段安排扩读，返回二表示复用、一表示新增、零表示无需合并。
int blockstore_impl_t::pad_journal_read(std::vector<copy_buffer_t> & rv, copy_buffer_t & cp,
    // FIXME Passing dirty_entry& would be nicer
    uint64_t dirty_offset, uint64_t dirty_end, uint64_t dirty_loc, uint8_t *csum_ptr, int *dyn_data,
    uint64_t offset, uint64_t submit_len, uint64_t & blk_begin, uint64_t & blk_end, uint8_t* & blk_buf)
{
    // 起点或长度没有按校验块对齐时，当前片段可能缺少计算校验值所需的字节。
    if (offset % dsk.csum_block_size || submit_len % dsk.csum_block_size)
    {
        // 同条记录按偏移扫描，起点落入上一组扩读范围时可直接共享缓冲。
        if (offset < blk_end)
        {
            // Already being read as a part of the previous checksum block series
            // 将片段指向共享缓冲中对应的字节，刷盘时只复制这段有效内容。
            cp.buf = blk_buf + offset - blk_begin;
            // 合并标记让刷盘读取阶段跳过这一子段的独立设备读。
            cp.copy_flags |= COPY_BUF_COALESCED;
            // 片段越过共享缓冲末尾时，只保留本次复用能够覆盖的长度。
            if (offset+submit_len > blk_end)
                cp.len = blk_end-offset;
            // 复用旧缓冲无需再追加辅助项。
            return 2;
        }
        else
        {
            // We don't use fill_partial_checksum_blocks for journal because journal writes never have holes (internal bitmap)
            // 从首个校验块向左扩展，但不能读到本条小写载荷之前。
            blk_begin = (offset/dsk.csum_block_size) * dsk.csum_block_size;
            blk_begin = blk_begin < dirty_offset ? dirty_offset : blk_begin;
            // 将末字节所在块扩到块尾，再用实际日志记录末尾裁剪。
            blk_end = ((offset+submit_len-1)/dsk.csum_block_size + 1) * dsk.csum_block_size;
            blk_end = blk_end > dirty_end ? dirty_end : blk_end;
            // 如果裁剪后与片段本身相同，普通读就能取得全部校验输入。
            if (blk_begin < offset || blk_end > offset+submit_len)
            {
                // 为完整扩读范围分配对齐缓冲，供同一记录后续片段复用。
                blk_buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, blk_end-blk_begin);
                // 普通复制项只引用缓冲内自己的有效子区间。
                cp.buf = blk_buf + offset - blk_begin;
                cp.copy_flags |= COPY_BUF_COALESCED;
                // 追加拥有缓冲的日志辅助项，由刷盘读阶段为整段发起一次读取。
                rv.push_back((copy_buffer_t){
                    .copy_flags = COPY_BUF_JOURNAL|COPY_BUF_CSUM_FILL,
                    .offset = blk_begin,
                    .len = blk_end-blk_begin,
                    // 以日志载荷基址加上扩读起点在本条记录中的相对偏移。
                    .disk_offset = dirty_loc + blk_begin - dirty_offset,
                    .buf = blk_buf,
                    // 校验数组从记录首块开始，按扩读首块相对序号选取起始值。
                    .csum_buf = (csum_ptr + (blk_begin/dsk.csum_block_size -
                        dirty_offset/dsk.csum_block_size) * (dsk.data_csum_type & 0xFF)),
                    .dyn_data = dyn_data,
                });
                // 若调用者提供引用计数，新增辅助项也要持有它直到清理。
                if (dyn_data)
                {
                    (*dyn_data)++;
                }
                // 本次新建了扩读缓冲和对应的辅助项。
                return 1;
            }
        }
    }
    // 对齐或已包含整条有效载荷的片段沿用原有读方式。
    return 0;
}

// 为数据设备上的清洁块或重定向大写安排缺口读取，并在确需读盘时保护物理位置。
bool blockstore_impl_t::fulfill_clean_read(blockstore_op_t *read_op, uint64_t & fulfilled,
    uint8_t *clean_entry_bitmap, int *dyn_data, uint32_t item_start, uint32_t item_end, uint64_t clean_loc, uint64_t clean_ver)
{
    // 调用方提供位图表示大写描述来自脏记录，实际载荷仍在数据区。
    bool from_journal = clean_entry_bitmap != NULL;
    // 普通清洁条目未传位图，需要按物理块位置查询内部有效位。
    if (!clean_entry_bitmap)
    {
        // NULL clean_entry_bitmap means we're reading from data, not from the journal,
        // and the bitmap location is obvious
        // 偏移零选取第一份位图，用来区分有效数据和未分配区域。
        clean_entry_bitmap = get_clean_entry_bitmap(clean_loc, 0);
    }
    // 一个校验块跨多个分配单元时，单个缺口可能不足以独立校验。
    if (dsk.csum_block_size > dsk.bitmap_granularity)
    {
        auto & rv = PRIV(read_op)->read_vec;
        // 先补零并按校验块合并剩余缺口，返回值是尾部新增的待读范围数。
        int req = fill_partial_checksum_blocks(rv, fulfilled, clean_entry_bitmap, dyn_data, from_journal,
            (uint8_t*)read_op->buf, read_op->offset, read_op->offset+read_op->len, item_start, item_end);
        // 只有清洁元数据不驻内存且确实要读数据时，才额外读取磁盘校验数组。
        if (!inmemory_meta && !from_journal && req > 0)
        {
            // Read checksums from disk
            // 将元数据辅助项插在本轮待读范围之前，保持这些范围仍可从尾部索引。
            uint8_t *csum_buf = read_clean_meta_block(read_op, clean_loc, rv.size()-req);
            // 取不到元数据读槽位时，交给请求级撤销路径释放已分配的缓冲。
            if (!csum_buf)
            {
                return false;
            }
            // 同一物理块的所有校验范围共享一次元数据读取。
            for (int i = req; i > 0; i--)
            {
                // 这里只保存将被填充的条目地址，必须等元数据事件完成后才能使用。
                rv[rv.size()-i].csum_buf = csum_buf;
            }
        }
        // 按尾部相对位置逐段准备设备读，前方插入的子段不会改变索引含义。
        for (int i = req; i > 0; i--)
        {
            // 数据区按完整校验块验证，记录边界之外的缺失部分用虚拟零段补齐。
            if (!read_checksum_block(read_op, i, fulfilled, clean_loc, true))
            {
                // 分段准备中途失败时，不能把其余未准备的范围当作已读。
                return false;
            }
        }
        // 至少有一个数据读才需要登记物理块，全部补零时无需占用。
        PRIV(read_op)->clean_loc_used = req > 0 ? UINT64_MAX : 0;
    }
    // 校验粒度不大于位图单元时，大写有效范围可直接按连续数据读取。
    else if (from_journal)
    {
        // Don't scan bitmap - journal writes don't have holes (internal bitmap)!
        // 脏大写的校验数组紧跟单份外部位图，未启用校验时传空指针。
        uint8_t *csum = !dsk.csum_block_size ? 0 : (clean_entry_bitmap + dsk.clean_entry_bitmap_size);
        // 用大写状态选择数据设备，记录载荷起点为物理块基址加对象内起点。
        if (!fulfill_read(read_op, fulfilled, item_start, item_end,
            (BS_ST_BIG_WRITE | BS_ST_STABLE), 0, clean_loc + item_start, 0, csum, dyn_data))
        {
            // 直接读缺少槽位时向上返回失败，让整个版本覆盖计划重建。
            return false;
        }
        // 大写前方仍有请求缺口时，那里属于新块未写入的部分。
        if (item_start > 0 && fulfilled < read_op->len)
        {
            // fill with zeroes
            // 用删除状态让前缀缺口走同步补零，调用本身位于断言表达式内。
            assert(fulfill_read(read_op, fulfilled, 0, item_start, (BS_ST_DELETE | BS_ST_STABLE), 0, 0, 0, NULL, NULL));
        }
        // 大写未延伸到块尾且请求尚未满足时，继续检查后缀缺口。
        if (item_end < dsk.data_block_size && fulfilled < read_op->len)
        {
            // fill with zeroes
            // 对有效范围之后未被新版本覆盖的字节补零，避免暴露旧块内容。
            assert(fulfill_read(read_op, fulfilled, item_end, dsk.data_block_size, (BS_ST_DELETE | BS_ST_STABLE), 0, 0, 0, NULL, NULL));
        }
    }
    else
    {
        // 关闭校验或完整元数据驻内存时，不必另排元数据设备读。
        bool csum_done = !dsk.csum_block_size || inmemory_meta;
        // 先以内部位图为条目基址，按需替换成异步元数据读的目标地址。
        uint8_t *csum_buf = clean_entry_bitmap;
        // 用数据块字节数除以分配粒度得到需要扫描的位数。
        uint64_t bmp_start = 0, bmp_end = 0, bmp_size = dsk.data_block_size/dsk.bitmap_granularity;
        // 每轮先归并连续空洞，再归并连续有效数据，直到遍历完整块。
        while (bmp_start < bmp_size)
        {
            // 连续零位对应未分配单元，可按一个字节区间统一补零。
            while (!(clean_entry_bitmap[bmp_end >> 3] & (1 << (bmp_end & 0x7))) && bmp_end < bmp_size)
            {
                bmp_end++;
            }
            // 扫到非空的未分配区间才安排补零。
            if (bmp_end > bmp_start)
            {
                // fill with zeroes
                // 将位号换回字节边界，借助缺口扫描保留较新版本的覆盖。
                assert(fulfill_read(read_op, fulfilled, bmp_start * dsk.bitmap_granularity,
                    bmp_end * dsk.bitmap_granularity, (BS_ST_DELETE | BS_ST_STABLE), 0, 0, 0, NULL, NULL));
            }
            // 从零段结束处开始寻找下一串连续有效位。
            bmp_start = bmp_end;
            // 合并相邻已分配单元，减少按单个位图单元拆分的读请求。
            while (clean_entry_bitmap[bmp_end >> 3] & (1 << (bmp_end & 0x7)) && bmp_end < bmp_size)
            {
                bmp_end++;
            }
            // 只有存在有效数据段时才需要准备校验来源和数据读取。
            if (bmp_end > bmp_start)
            {
                // 第一次遇到有效段且校验值不驻内存时，为整个块取一次元数据。
                if (!csum_done)
                {
                    // Read checksums from disk
                    // 将元数据缓冲登记到读向量，后续各段的校验指针都借用它。
                    csum_buf = read_clean_meta_block(read_op, clean_loc, PRIV(read_op)->read_vec.size());
                    // 元数据读尚未成功排队时，不能继续使用空基址安排数据校验。
                    if (!csum_buf)
                    {
                        return false;
                    }
                    // 已经安排过元数据读，后面的有效段共享这次结果。
                    csum_done = true;
                }
                // 清洁条目的校验数组位于两份位图之后，按当前有效段首位定位。
                uint8_t *csum = !dsk.csum_block_size ? 0 : (csum_buf + 2*dsk.clean_entry_bitmap_size + bmp_start*(dsk.data_csum_type & 0xFF));
                // 将连续有效位换算为数据区字节地址，只读取请求尚缺的交集。
                if (!fulfill_read(read_op, fulfilled, bmp_start * dsk.bitmap_granularity,
                    bmp_end * dsk.bitmap_granularity, (BS_ST_BIG_WRITE | BS_ST_STABLE), 0,
                    clean_loc + bmp_start * dsk.bitmap_granularity, 0, csum, dyn_data))
                {
                    // 任一数据段无法安排时停止扫描，由调用者统一回退。
                    return false;
                }
                // 下一轮从刚处理完的有效段之后继续找空洞。
                bmp_start = bmp_end;
            }
        }
    }
    // Increment reference counter if clean data is being read from the disk
    // 只有准备阶段留下待登记标记时，才为整笔读增加一次数据块引用。
    if (PRIV(read_op)->clean_loc_used == UINT64_MAX)
    {
        // 以物理块起始字节为键，与刷盘和延迟释放路径共享同一条记录。
        auto & uo = used_clean_objects[clean_loc];
        // 读者离开前，旧块即使被逻辑释放也不能重新分配。
        uo.refs++;
        // 大校验块若已与刷盘复制重叠就标记不可校验，否则保存当前变化计数供完成时比较。
        PRIV(read_op)->clean_changes = dsk.csum_block_size > dsk.bitmap_granularity && flusher->is_mutated(clean_loc)
            ? UINT64_MAX : uo.changes;
        // 实际位置加一后保存，零值继续表示请求未持有数据块。
        PRIV(read_op)->clean_loc_used = clean_loc + 1;
    }
    // 此处只确认读取计划和引用已建立，设备结果仍由完成事件决定。
    return true;
}

// 为不驻内存的清洁校验值准备整块元数据读，返回目标条目中位图开始的位置。
uint8_t* blockstore_impl_t::read_clean_meta_block(blockstore_op_t *op, uint64_t clean_loc, int rv_pos)
{
    auto & rv = PRIV(op)->read_vec;
    // 根据数据块号和每个元数据块的条目容量定位所属块的字节偏移。
    auto sector = ((clean_loc / dsk.data_block_size) / (dsk.meta_block_size / dsk.clean_entry_size)) * dsk.meta_block_size;
    // 将条目在块内的序号乘以条目大小，得到固定条目头的位置。
    auto pos = ((clean_loc / dsk.data_block_size) % (dsk.meta_block_size / dsk.clean_entry_size)) * dsk.clean_entry_size;
    // 设备按完整元数据块读取，缓冲要保留到全部相关校验结束。
    uint8_t *buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, dsk.meta_block_size);
    // 先登记缓冲所有权，稍后取不到提交槽位时统一撤销路径也能释放它。
    rv.insert(rv.begin()+rv_pos, (copy_buffer_t){
        // 双重标记使缺口扫描忽略该项，并让完成路径单独保管元数据缓冲。
        .copy_flags = COPY_BUF_META_BLOCK|COPY_BUF_CSUM_FILL,
        // 此项偏移描述元数据块内条目位置，不代表用户数据的覆盖范围。
        .offset = pos,
        .buf = buf,
    });
    // 槽位不足时宏返回空指针并登记等待，由上层撤销此前准备。
    BS_SUBMIT_GET_SQE(sqe, data);
    // 完成时要按整块长度检查短读，不能只检查目标条目的大小。
    data->iov = (struct iovec){ buf, (size_t)dsk.meta_block_size };
    // 元数据读同样加入请求的完成计数，防止数据先到就开始校验。
    PRIV(op)->pending_ops++;
    // 在元数据区域基址之后跳过一个头块，再加目标条目所属块的偏移。
    io_uring_prep_readv(sqe, dsk.meta_fd, &data->iov, 1, dsk.meta_offset + dsk.meta_block_size + sector);
    // 与数据读共用完成处理，任一元数据短读都会使整笔请求失败。
    data->callback = [this, op](ring_data_t *data) { handle_read_event(data, op); };
    // return pointer to checksums + bitmap
    // 跳过固定条目头返回将被填充的位图地址，此时磁盘内容还未必到达。
    return buf + pos + sizeof(clean_disk_entry);
}

// 跨向量累积完整校验块的 CRC，按内部分配位把无效字节作为零计算。
bool blockstore_impl_t::verify_padded_checksums(uint8_t *clean_entry_bitmap, uint8_t *csum_buf, uint32_t offset,
    iovec *iov, int n_iov, std::function<void(uint32_t, uint32_t, uint32_t)> bad_block_cb)
{
    // 调用者必须把首端补到校验块边界，才能从完整块开始计数。
    assert(!(offset % dsk.csum_block_size));
    // 将保存的校验数组按每项一个三十二位 CRC 读取。
    uint32_t *csums = (uint32_t*)csum_buf;
    // 当前块的累积值和已计算字节数跨越向量边界保留。
    uint32_t block_csum = 0;
    uint32_t block_done = 0;
    // 清洁数组按对象块号索引，重定向大写传入的指针已经移到本次首项。
    uint32_t block_num = clean_entry_bitmap ? offset/dsk.csum_block_size : 0;
    // 从校验范围起点对应的分配位开始判断哪些字节应当视为零。
    uint32_t bmp_pos = offset/dsk.bitmap_granularity;
    // 按原始字节顺序消费用户缓冲、临时扩读区和虚拟补零向量。
    for (int i = 0; i < n_iov; i++)
    {
        uint32_t pos = 0;
        // 单个向量可能跨越多个分配状态和校验块，需要分段续算。
        while (pos < iov[i].iov_len)
        {
            uint32_t start = pos;
            // 没有内部位图时默认使用向量实际内容，零边界已由调用者提供。
            uint8_t bit = 1;
            // 普通清洁块必须按内部分配位屏蔽未写位置的磁盘残留。
            if (clean_entry_bitmap)
            {
                // 取当前单元的有效位，作为本次连续区间的分配状态。
                bit = (clean_entry_bitmap[bmp_pos >> 3] >> (bmp_pos & 0x7)) & 1;
                // 在本向量内归并状态相同的相邻位，遇到分配状态变化就停下。
                while (pos < iov[i].iov_len && ((clean_entry_bitmap[bmp_pos >> 3] >> (bmp_pos & 0x7)) & 1) == bit)
                {
                    // 数据游标按字节推进一个分配单元，位图游标同步推进一位。
                    pos += dsk.bitmap_granularity;
                    bmp_pos++;
                }
            }
            else
                // 无位图时整个剩余向量都可以按实际字节参与校验。
                pos = iov[i].iov_len;
            // 取出这一串同状态字节的长度和起始地址，准备按校验块切分。
            uint32_t len = pos-start;
            auto buf = (uint8_t*)iov[i].iov_base+start;
            // 当前连续段足以补满一个或多个校验块时，逐块完成比较。
            while (block_done+len >= dsk.csum_block_size)
            {
                // 只消耗当前块尚缺的字节，剩余数据归入下一块。
                auto cur_len = dsk.csum_block_size-block_done;
                // 有效位续算真实数据，空洞则续算相同长度的零字节。
                block_csum = crc32c_pad(block_csum, buf, bit ? cur_len : 0, bit ? 0 : cur_len, 0);
                // 只有凑齐完整块后才能与对应的持久化校验值比较。
                if (block_csum != csums[block_num])
                {
                    // 提供坏块回调时上报块字节偏移、计算值和保存值，然后继续检查。
                    if (bad_block_cb)
                        bad_block_cb(block_num*dsk.csum_block_size, block_csum, csums[block_num]);
                    else
                        // 没有回调接收坏块信息时，以假值立即报告校验失败。
                        return false;
                }
                // 转到下一校验项，并从当前数据段中扣除已经消费的字节。
                block_num++;
                buf += cur_len;
                len -= cur_len;
                // 每个校验块独立计算，不能把上一块的 CRC 带入下一块。
                block_done = block_csum = 0;
            }
            // 未满一块的尾段留待下一个连续区间或向量补齐。
            if (len > 0)
            {
                // 延续同一块的 CRC，同时记下下一轮还需补多少字节。
                block_csum = crc32c_pad(block_csum, buf, bit ? len : 0, bit ? 0 : len, 0);
                block_done += len;
            }
        }
    }
    // 数据区校验输入应已补齐首尾，遍历结束不能留下半个校验块。
    assert(!block_done);
    // 使用回调时真值只表示遍历完成，坏块由回调另行记录。
    return true;
}

// 按日志小写实际保存的字节校验首尾残块，不把记录以外的字节补进 CRC。
bool blockstore_impl_t::verify_journal_checksums(uint8_t *csums, uint32_t offset,
    iovec *iov, int n_iov, std::function<void(uint32_t, uint32_t, uint32_t)> bad_block_cb)
{
    // 从传入校验数组的第一项开始，累积值在同一块的各向量之间传递。
    uint32_t block_csum = 0;
    uint32_t block_num = 0;
    // 首块之前未写入的字节只影响到边界的距离，不参与 CRC 计算。
    uint32_t block_done = offset%dsk.csum_block_size;
    // 日志载荷可能分散在请求缓冲和扩读缓冲中，按向量顺序连续计算。
    for (int i = 0; i < n_iov; i++)
    {
        // 跟踪本向量尚未消费的字节和下一次续算的地址。
        uint32_t len = iov[i].iov_len;
        auto buf = (uint8_t*)iov[i].iov_base;
        // 每跨过一个校验边界就完成一项比较，同一向量可以覆盖多块。
        while (block_done+len >= dsk.csum_block_size)
        {
            // 首块可能从中间开始，只取距离下一边界尚缺的长度。
            auto cur_len = dsk.csum_block_size-block_done;
            // 日志记录没有内部分配空洞，直接续算实际载荷。
            block_csum = crc32c(block_csum, buf, cur_len);
            // 用本段相对块号取保存值，校验指针已经由读计划移到起始项。
            if (block_csum != ((uint32_t*)csums)[block_num])
            {
                // 有回调时逐项报告相对块偏移和两份 CRC，继续查找其他坏块。
                if (bad_block_cb)
                    bad_block_cb(block_num*dsk.csum_block_size, block_csum, ((uint32_t*)csums)[block_num]);
                else
                    // 无回调时用返回值将首个不匹配直接传给调用者。
                    return false;
            }
            // 进入下一校验项并越过本次已消费的日志字节。
            block_num++;
            buf += cur_len;
            len -= cur_len;
            // 下一块从边界开始，重新初始化其长度和累积值。
            block_done = block_csum = 0;
        }
        // 当前向量不足以到达下个边界时，保留部分 CRC 供后续向量继续。
        if (len > 0)
        {
            block_csum = crc32c(block_csum, buf, len);
            block_done += len;
        }
    }
    // 日志允许在校验块中途结束，最后一项只比较真实尾段的计算结果。
    if (block_done > 0 && block_csum != ((uint32_t*)csums)[block_num])
    {
        // 尾段不匹配也沿用逐块回调，避免遗漏非对齐小写末尾的错误。
        if (bad_block_cb)
            bad_block_cb(block_num*dsk.csum_block_size, block_csum, ((uint32_t*)csums)[block_num]);
        else
            // 未提供坏块回调时，尾段失败同样使整个检查返回假值。
            return false;
    }
    // 提供回调时调用者应以回调记录判断是否发现坏块。
    return true;
}

// 依据数据区读取来自重定向大写还是清洁条目，选择对应位图和校验数组布局。
bool blockstore_impl_t::verify_clean_padded_checksums(blockstore_op_t *op, uint64_t clean_loc, uint8_t *dyn_data, bool from_journal,
    iovec *iov, int n_iov, std::function<void(uint32_t, uint32_t, uint32_t)> bad_block_cb)
{
    // 从数据区字节位置分离对象内偏移，供校验块和位图单元定位。
    uint32_t offset = clean_loc % dsk.data_block_size;
    // 日志描述的大写已传入首个校验值地址，没有可供扫描的内部位图。
    if (from_journal)
        // 按已补齐的完整向量计算，校验项从传入数组的零号位置开始。
        return verify_padded_checksums(NULL, dyn_data, offset, iov, n_iov, bad_block_cb);
    // 普通清洁条目按物理块起点索引，先去掉当前范围的块内偏移。
    clean_loc = (clean_loc / dsk.data_block_size) * dsk.data_block_size;
    // 未附带异步元数据读缓冲时，只能从驻内存的完整元数据取得校验值。
    if (!dyn_data)
    {
        assert(inmemory_meta);
        // 取内部位图起始地址，后面依次是外部位图和整块校验数组。
        dyn_data = get_clean_entry_bitmap(clean_loc, 0);
    }
    // 用内部位图屏蔽空洞，并从两份位图之后取出按对象块号索引的校验值。
    return verify_padded_checksums(dyn_data, dyn_data + 2*dsk.clean_entry_bitmap_size, offset, iov, n_iov, bad_block_cb);
}

// 汇总一次读的全部设备完成事件，最后一个事件负责校验、归还资源并通知上层。
void blockstore_impl_t::handle_read_event(ring_data_t *data, blockstore_op_t *op)
{
    // 标记事件循环本轮取得进展，随后扣除刚返回的这一笔设备读。
    live = true;
    PRIV(op)->pending_ops--;
    // 负错误码和少于预期的读都不能提供完整校验输入。
    if (data->res != data->iov.iov_len)
    {
        // read error
        fprintf(stderr, "Disk read failed for object %jx:%jx v%ju: result is %d, expected %zu\n",
            op->oid.inode, op->oid.stripe, op->version, data->res, data->iov.iov_len);
        // 将设备异常统一记为读失败，后续成功事件不会冲掉该错误。
        op->retval = -EIO;
    }
    // 仅最后一个事件能使用全部缓冲并释放引用，前面的事件即使失败也要等其余读结束。
    if (PRIV(op)->pending_ops == 0)
    {
        // 启用校验后才会有校验辅助缓冲和对应的脏项动态引用需要逐项处理。
        if (dsk.csum_block_size)
        {
            // verify checksums if required
            // 在校验前固定设备读失败状态，后续某块校验失败仍可检查其他块。
            bool read_failed = op->retval < 0;
            auto & rv = PRIV(op)->read_vec;
            // 元数据缓冲可能被多段校验指针共享，先保留到整个向量检查完毕。
            void *meta_block = NULL;
            // 校验块跨越多个位图单元时，需要还原扩读向量和虚拟零段。
            if (dsk.csum_block_size > dsk.bitmap_granularity)
            {
                // 遍历逻辑覆盖项及尾部辅助项，每一项持有的动态引用都要归还。
                for (int i = 0; i < rv.size(); i++)
                {
                    // Every entry holds a reference to the bitmap/checksums of its dirty
                    // entry, so it has to be released even when the entry itself is skipped
                    bool skip = false;
                    // 元数据项只提供位图和校验数组，本身不属于对象载荷。
                    if (rv[i].copy_flags & COPY_BUF_META_BLOCK)
                    {
                        // Metadata read. Skip
                        // 同一请求应只借用一个清洁元数据块，转移所有权后清空原指针。
                        assert(!meta_block);
                        meta_block = rv[i].buf;
                        rv[i].buf = NULL;
                        skip = true;
                    }
                    // 已同步补零的逻辑段没有单独读取的设备数据可校验。
                    else if (rv[i].copy_flags & COPY_BUF_ZERO)
                    {
                        // Zero read
                        skip = true;
                    }
                    // 合并读子段已包含在所属辅助项的向量表中，不能再独立算一次。
                    else if (rv[i].copy_flags & COPY_BUF_COALESCED)
                    {
                        // Sub-block shared with another read. Skip
                        skip = true;
                    }
                    // 驻内存的小写已经直接复制，本路径不重新验证它的日志校验值。
                    else if ((rv[i].copy_flags & COPY_BUF_JOURNAL) && journal.inmemory)
                    {
                        // Do not check journal checksums in-memory
                        skip = true;
                    }
                    // 跳过数据校验并不意味着该项没有借用脏记录。
                    if (skip)
                    {
                        // 在继续下一项之前归还这一项可能持有的动态引用。
                        free_dirty_dyn_data(rv[i]);
                        continue;
                    }
                    // 普通段可用单个栈上向量，扩读段则恢复准备阶段保存的整张向量表。
                    iovec single_iov = {};
                    iovec *iov = NULL;
                    int n_iov = 0;
                    // 校验辅助项把向量布局编码在长度字段中，不能按普通字节长度解释。
                    if (rv[i].copy_flags & COPY_BUF_CSUM_FILL)
                    {
                        // Padded, buffer list passed using a 'creepy way'
                        // 低三十二位是临时区字节数，跳过它即可取得含零段的完整向量表。
                        iov = (struct iovec*)((uint8_t*)rv[i].buf + (rv[i].len & 0xFFFFFFFF));
                        // 高三十二位给出校验遍历所需的全部向量数。
                        n_iov = rv[i].len >> 32;
                    }
                    else
                    {
                        // Not padded, buffer is fully within the input buffer
                        // 普通段必须已有用户数据缓冲和可供比较的校验值。
                        assert(op->buf);
                        assert(rv[i].csum_buf);
                        iov = &single_iov;
                        n_iov = 1;
                        // 确认该段完全位于原请求内，随后才能按请求相对偏移构造向量。
                        assert(rv[i].offset >= op->offset);
                        assert(rv[i].offset + rv[i].len <= op->offset + op->len);
                        // 直接引用已经读入用户缓冲的字节，无须再复制一份。
                        single_iov = { .iov_base = op->buf + rv[i].offset - op->offset, .iov_len = rv[i].len };
                    }
                    // 校验函数可连续报告多个坏块，由回调将本段结果置为失败。
                    bool ok = true;
                    // 任一设备读失败都跳过数据比较，仍继续执行本项资源清理。
                    if (read_failed)
                    {
                        // Nothing to verify, the failed read didn't fill the buffer
                    }
                    // 磁盘日志小写只按记录实际保存的首尾字节校验。
                    else if (rv[i].copy_flags & COPY_BUF_JOURNAL)
                    {
                        // SMALL_WRITE from journal
                        // 传入记录范围起点和完整分散向量，以便跨向量计算日志 CRC。
                        verify_journal_checksums(
                            rv[i].csum_buf, rv[i].offset, iov, n_iov,
                            [&](uint32_t bad_block, uint32_t calc_csum, uint32_t stored_csum)
                            {
                                // 回调收到任一不匹配就记下失败，校验函数仍可报告后续坏块。
                                ok = false;
                                printf(
                                    "Checksum mismatch in object %jx:%jx v%ju in journal at 0x%jx, checksum block #%u: got %08x, expected %08x\n",
                                    op->oid.inode, op->oid.stripe, op->version,
                                    rv[i].disk_offset, bad_block / dsk.csum_block_size, calc_csum, stored_csum
                                );
                            }
                        );
                    }
                    else
                    {
                        // BIG_WRITE from journal or clean data
                        // Do not verify checksums if the data location was mutated by a flush during this read
                        // 将校验范围起点对齐到物理块基址，取得读期间一直保留的变化记录。
                        auto & uo = used_clean_objects.at((rv[i].disk_offset / dsk.data_block_size) * dsk.data_block_size);
                        // 开始时未与刷盘复制重叠且变化计数保持一致时，数据才可与这份校验值比较。
                        if (PRIV(op)->clean_changes != UINT64_MAX && uo.changes == PRIV(op)->clean_changes)
                        {
                            // 依据大写来源标记选择单独的校验数组或清洁条目的双位图布局。
                            verify_clean_padded_checksums(
                                op, rv[i].disk_offset, rv[i].csum_buf, (rv[i].copy_flags & COPY_BUF_JOURNALED_BIG), iov, n_iov,
                                [&](uint32_t bad_block, uint32_t calc_csum, uint32_t stored_csum)
                                {
                                    // 将数据区坏块记录到当前段结果，随后统一转换成请求错误。
                                    ok = false;
                                    printf(
                                        "Checksum mismatch in object %jx:%jx v%ju in %s data at 0x%jx, checksum block #%u: got %08x, expected %08x\n",
                                        op->oid.inode, op->oid.stripe, op->version,
                                        (rv[i].copy_flags & COPY_BUF_JOURNALED_BIG ? "redirect-write" : "clean"),
                                        rv[i].disk_offset, bad_block / dsk.csum_block_size, calc_csum, stored_csum
                                    );
                                }
                            );
                        }
                    }
                    // 只要坏块回调触发过，就不能把这笔读报告为成功。
                    if (!ok)
                    {
                        // 用校验错误区分内容不符与设备没有读足数据。
                        op->retval = -EDOM;
                    }
                    // 当前段的校验已结束或被跳过，可释放临时数据区及其向量表。
                    free(rv[i].buf);
                    rv[i].buf = NULL;
                    // 不再访问保存的校验指针后，归还脏记录的动态引用。
                    free_dirty_dyn_data(rv[i]);
                }
            }
            else
            {
                // Do not verify clean data if its location was mutated by a flush during this read
                // 普通粒度读按请求比较数据块变化计数，未持有数据块时不查占用表。
                bool clean_changed = PRIV(op)->clean_loc_used && PRIV(op)->clean_changes !=
                    used_clean_objects.at(PRIV(op)->clean_loc_used-1).changes;
                // 各段已直接落到请求缓冲，逐段验证并归还各自持有的引用。
                for (auto & vec: rv)
                {
                    // 元数据项只移交缓冲所有权，后面的数据段仍会借用其中的校验数组。
                    if (vec.copy_flags & COPY_BUF_META_BLOCK)
                    {
                        // Metadata read. Skip, but still release the entry reference
                        // 确认只有一个共享元数据块，避免覆盖尚未释放的缓冲地址。
                        assert(!meta_block);
                        meta_block = vec.buf;
                        vec.buf = NULL;
                        // 元数据项不进入数据校验循环，先单独解除可能持有的动态引用。
                        free_dirty_dyn_data(vec);
                        continue;
                    }
                    // 设备读成功且有校验值时才比较，清洁块变化不影响独立的日志小写校验。
                    if (!read_failed && vec.csum_buf && ((vec.copy_flags & COPY_BUF_JOURNAL) || !clean_changed))
                    {
                        // 此段已保存首个校验项地址，按三十二位值逐项前进。
                        uint32_t *csum = (uint32_t*)vec.csum_buf;
                        // 数据偏移每次推进一个校验块，保存值同步移到下一项。
                        for (size_t p = 0; p < vec.len; p += dsk.csum_block_size, csum++)
                        {
                            // 从用户缓冲的请求相对位置重新计算整块 CRC 并比较。
                            if (crc32c(0, (uint8_t*)op->buf + vec.offset - op->offset + p, dsk.csum_block_size) != *csum)
                            {
                                // checksum error
                                printf(
                                    "Checksum mismatch in object %jx:%jx v%ju in %s area at offset 0x%jx+0x%zx: %08x vs %08x\n",
                                    op->oid.inode, op->oid.stripe, op->version,
                                    (vec.copy_flags & COPY_BUF_JOURNAL) ? "journal" : "data", vec.disk_offset, p,
                                    crc32c(0, (uint8_t*)op->buf + vec.offset - op->offset + p, dsk.csum_block_size), *csum
                                );
                                // 当前段发现坏块便保留校验错误，停止本段比较但继续清理其他段。
                                op->retval = -EDOM;
                                break;
                            }
                        }
                    }
                    // 没有校验值、设备失败或数据变化的段也必须归还动态引用。
                    free_dirty_dyn_data(vec);
                }
            }
            // 所有借用元数据的段都已处理完毕，现在才可以释放共享缓冲。
            if (meta_block)
            {
                // Free after checking
                free(meta_block);
                meta_block = NULL;
            }
        }
        // 校验结束后归还数据块引用，必要时完成先前推迟的块回收。
        release_clean(op);
        // 只有非驻留日志读在出队时增加过扇区引用。
        if (!journal.inmemory)
        {
            // Release journal sector usage
            // 按原向量逐项配对释放，即便整笔读失败也不能遗留占用。
            for (auto & rv: PRIV(op)->read_vec)
            {
                // 仅带有加一编码扇区位置的日志段参与引用扣减。
                if (rv.journal_sector)
                {
                    // 还原扇区位置并归还本段引用，其他读者或脏记录仍可能占用它。
                    auto used = --journal.used_sectors.at(rv.journal_sector-1);
                    // 最后一个引用离开时，该扇区才不再限制日志回收边界。
                    if (used == 0)
                    {
                        // 先移除已无使用者的键，使下一次计算回收位置能越过它。
                        journal.used_sectors.erase(rv.journal_sector-1);
                        // 通知刷盘器重新评估日志裁剪，实际推进仍由刷盘协程完成。
                        flusher->mark_trim_possible();
                    }
                }
            }
        }
        // 只有全程未记录设备或校验错误时才将零状态转换为成功字节数。
        if (op->retval == 0)
            op->retval = op->len;
        // 回调可能立即释放请求，必须先从在途集合删除其地址。
        reads_in_flight.erase(op);
        // 销毁私有读向量后调用上层回调，此后版本、数据和返回码由调用者消费。
        FINISH_OP(op);
    }
}

// 同步查询对象的外部位图和实际版本，两个输出均可省略，无需提交数据读。
int blockstore_impl_t::read_bitmap(object_id oid, uint64_t target_version, void *bitmap, uint64_t *result_version)
{
    // 从对象最大版本的上界开始，按与数据读相同的方向寻找可见脏项。
    auto dirty_it = dirty_db.upper_bound((obj_ver_id){
        .oid = oid,
        .version = UINT64_MAX,
    });
    // 上界存在前驱时才后退，避免越过脏索引起点。
    if (dirty_it != dirty_db.begin())
        dirty_it--;
    // 空索引没有可解引用的候选，直接转向清洁索引。
    if (dirty_it != dirty_db.end())
    {
        // 只在当前对象的版本链内逆序扫描，不能借用相邻对象的位图。
        while (dirty_it->first.oid == oid)
        {
            // Condition has to be the same as in dequeue_read()
            // 跳过未写完或高于目标版本的脏项，首个符合条件的版本决定整份位图。
            if (!IS_IN_FLIGHT(dirty_it->second.state) && target_version >= dirty_it->first.version)
            {
                // 可见删除意味着对象不存在，不能继续查找删除之前的位图。
                if (IS_DELETE(dirty_it->second.state))
                {
                    // 仅在调用方要求版本时写回表示不存在的零值。
                    if (result_version)
                        *result_version = 0;
                    // 删除时清空整份输出位图，防止复用的回复缓冲残留旧分配位。
                    if (bitmap)
                        memset(bitmap, 0, dsk.clean_entry_bitmap_size);
                    // 同步返回不存在错误，不再回退到清洁条目。
                    return -ENOENT;
                }
                // 只查版本的调用也能在此得到实际命中的脏版本。
                if (result_version)
                    *result_version = dirty_it->first.version;
                // 省略位图输出时无需解析脏记录的动态数据布局。
                if (bitmap)
                {
                    // 单独分配时跳过引用计数，内联时从字段地址直接取位图。
                    void *dyn_ptr = (alloc_dyn_data
                        ? (uint8_t*)dirty_it->second.dyn_data + sizeof(int) : (uint8_t*)&dirty_it->second.dyn_data);
                    // 只复制一份外部位图，不向上层暴露紧随其后的校验数组。
                    memcpy(bitmap, dyn_ptr, dsk.clean_entry_bitmap_size);
                }
                // 最新可见脏项已提供完整属性，无需合并更旧版本。
                return 0;
            }
            // 当前候选不可见且已到首项时停止回溯，避免迭代器下溢。
            if (dirty_it == dirty_db.begin())
                break;
            // 当前版本仍在途或过新，改查前一个版本。
            dirty_it--;
        }
    }
    // 未命中可见脏项时，到对象对应的清洁索引分片查找基准条目。
    auto & clean_db = clean_db_shard(oid);
    auto clean_it = clean_db.find(oid);
    // 清洁条目存在就直接采用它，此处没有再次按目标版本过滤。
    if (clean_it != clean_db.end())
    {
        // 返回清洁索引中记录的实际版本，供调用方与位图配对。
        if (result_version)
            *result_version = clean_it->second.version;
        // 只取版本时跳过位图定位和复制。
        if (bitmap)
        {
            // 越过内部有效位图，定位清洁条目中供上层使用的外部位图。
            void *bmp_ptr = get_clean_entry_bitmap(clean_it->second.location, dsk.clean_entry_bitmap_size);
            // 将缓存内容复制到调用方缓冲，返回后不再借用条目地址。
            memcpy(bitmap, bmp_ptr, dsk.clean_entry_bitmap_size);
        }
        return 0;
    }
    // 两个索引都未提供可见对象时，将可选版本输出清零。
    if (result_version)
        *result_version = 0;
    // 缺失对象的位图按全零返回，与可见删除的输出保持一致。
    if (bitmap)
        memset(bitmap, 0, dsk.clean_entry_bitmap_size);
    // 通过错误码区分对象缺失和对象存在但外部位图恰好全零。
    return -ENOENT;
}

} // namespace v1
