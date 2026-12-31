// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#undef NDEBUG
#include <assert.h>

#include "cluster_client_impl.h"

// 客户端销毁缓存时，归还各区间仍持有的数据引用。
writeback_cache_t::~writeback_cache_t()
{
    // 同一块分配可能被覆盖操作切成多段，每个存留区间各占一个引用。
    for (auto & bp: dirty_buffers)
    {
        // 删除标记没有数据，普通区间只有在最后一个引用消失时才能释放。
        if (bp.second.buf && !--(*bp.second.refcnt))
        {
            // 计数器位于整块分配的开头，分段后的 buf 可能指向数据中部。
            free(bp.second.refcnt); // refcnt is allocated with the buffer
        }
    }
    // 数据引用已逐项归还，再移除区间键和各自的 OSD 记录。
    dirty_buffers.clear();
}

// 为版本写前的同步判断和快照父层读取检查指定字节范围内是否留有缓存。
bool writeback_cache_t::has_dirty(uint64_t inode, uint64_t offset, uint64_t len)
{
    // 先找覆盖起点或位于起点之后的首个同 inode 区间。
    auto dirty_it = find_dirty(inode, offset);
    // 候选起点必须严格小于请求右端，恰好接在请求之后的区间不相交。
    return dirty_it != dirty_buffers.end() && dirty_it->first.stripe < offset+len;
}

// 按 inode 和字节偏移定位首个可能相交的区间，右端界限由调用者检查。
dirty_buf_it_t writeback_cache_t::find_dirty(uint64_t inode, uint64_t offset)
{
    // 有序表先定位到键不小于查询位置的第一项。
    auto dirty_it = dirty_buffers.lower_bound((object_id){
        .inode = inode,
        // 缓存键的 stripe 存放字节起点，可落在对象条带内部。
        .stripe = offset,
    });
    // 起点更早的长区间也可能覆盖 offset，因此还要向左检查。
    while (dirty_it != dirty_buffers.begin())
    {
        // 即使下界落在表尾，也要检查最后一个实际区间。
        dirty_it--;
        // 跨到其他 inode 或前段已在查询位置前结束，就越过了可用范围。
        if (dirty_it->first.inode != inode ||
            (dirty_it->first.stripe + dirty_it->second.len) <= offset)
        {
            // 回到越界项右侧，从这里开始向后扫描。
            dirty_it++;
            break;
        }
    }
    // 下界可能落在下一 inode，不能把它当成本次查询的候选。
    if (dirty_it != dirty_buffers.end() && dirty_it->first.inode == inode)
    {
        // 返回的区间也可能与 offset 之间仍隔着一段空洞。
        return dirty_it;
    }
    // 当前 inode 在该位置及其后没有可用区间。
    return dirty_buffers.end();
}

// 判断当前待回写段是否与左邻共用一次连续回写的计数。
bool writeback_cache_t::is_left_merged(dirty_buf_it_t dirty_it)
{
    // 表首没有左邻，不能向前合并。
    if (dirty_it != dirty_buffers.begin())
    {
        // 用副本查看前一段，保留调用者正在调整的区间位置。
        auto prev_it = dirty_it;
        prev_it--;
        // 只合并同一 inode 上相接的同类操作，且左邻必须仍在等待回写。
        if (prev_it->first.inode == dirty_it->first.inode &&
            (prev_it->second.buf != NULL) == (dirty_it->second.buf != NULL) &&
            prev_it->first.stripe+prev_it->second.len == dirty_it->first.stripe &&
            prev_it->second.state == CACHE_DIRTY)
        {
            // 左侧已有连续组，当前段可以接在其末尾。
            return true;
        }
    }
    // 左侧不能分担当前段的回写计数。
    return false;
}

// 判断当前待回写段是否与右邻属于同一连续组。
bool writeback_cache_t::is_right_merged(dirty_buf_it_t dirty_it)
{
    // 只需检查紧邻的后一项，空洞之后的区间不能并入本组。
    auto next_it = dirty_it;
    next_it++;
    // 右邻必须存在、同属一个 inode、写删类型一致、首尾相接且尚未发出。
    if (next_it != dirty_buffers.end() &&
        next_it->first.inode == dirty_it->first.inode &&
        (next_it->second.buf != NULL) == (dirty_it->second.buf != NULL) &&
        next_it->first.stripe == dirty_it->first.stripe+dirty_it->second.len &&
        next_it->second.state == CACHE_DIRTY)
    {
        // 右侧已有可共用的回写组。
        return true;
    }
    // 未找到能接续当前段的待回写区间。
    return false;
}

// 用本次写或删除替换重叠区间，保留未覆盖的数据和断线重放所需的历史。
void writeback_cache_t::copy_write(cluster_op_t *op, int state, uint64_t new_flush_id)
{
    // Save operation for replay when one of PGs goes out of sync
    // (primary OSD drops our connection in this case)
    // ...or just save it for writeback if write buffering is enabled
    // 零长度请求没有可登记的字节区间，整对象删除也会在这里直接退出。
    if (op->len == 0)
    {
        // FIXME: OSD_OP_DELETEs are currently only sent by vitastor-cli rm/rm-data and
        // actually have len=0, because delete is actually a delete of the full object
        // containing the requested offset, not a "punch hole" operation. But here, writeback
        // cache assumes it IS a "punch hole" operation. I should select one of these
        // approaches and fix everything accordingly when I decide to implement TRIM.
        return;
    }
    // 暂存所有被覆盖区间曾写到的 OSD，新数据仍需继承这些断线线索。
    small_vector_t<osd_num_t, 4> was_written_to;
    // 首段可能从本次写入起点之前开始，不能只查找完全相等的键。
    auto dirty_it = find_dirty(op->inode, op->offset);
    // 后续裁剪统一使用不包含在新写范围内的右端字节位置。
    auto new_end = op->offset + op->len;
    // 按起点递增消除重叠，换到其他 inode 或到达新写右端就停止。
    while (dirty_it != dirty_buffers.end() &&
        dirty_it->first.inode == op->inode &&
        dirty_it->first.stripe < op->offset+op->len)
    {
        // 每个待裁剪的旧段都必须延伸到新写起点之后。
        assert(dirty_it->first.stripe + dirty_it->second.len > op->offset);
        // 在修改或擦除旧段之前取出它曾收到成功应答的对端。
        for (auto osd_num: dirty_it->second.written_to_osd)
        {
            // 多个旧段可能由同一 OSD 接收，合并历史时每个编号只留一次。
            if (std::find(was_written_to.begin(), was_written_to.end(), osd_num) == was_written_to.end())
                was_written_to.push_back(osd_num);
        }
        // Remove overlapping part(s) of buffers
        // 先保存旧右端，缩短原条目后仍要据此计算保留的后段长度。
        auto old_end = dirty_it->first.stripe + dirty_it->second.len;
        // 旧段起点在新写之前，左侧未覆盖的字节仍使用原键。
        if (dirty_it->first.stripe < op->offset)
        {
            // 新写完全落在旧段内部，需要同时保留前后两段。
            if (old_end > new_end)
            {
                // Split into end and start
                // 原条目缩到新写起点，继续持有前段的引用。
                dirty_it->second.len = op->offset - dirty_it->first.stripe;
                // 在新写右端另建后段，使被替换的中间范围空出来。
                dirty_it = dirty_buffers.emplace_hint(dirty_it, (object_id){
                    .inode = op->inode,
                    .stripe = new_end,
                }, (cluster_buffer_t){
                    // 数据指针跳过前段和覆盖区，删除标记仍保留空指针。
                    .buf = dirty_it->second.buf ? dirty_it->second.buf + new_end - dirty_it->first.stripe : NULL,
                    // 后段只覆盖从新写右端到旧右端的字节。
                    .len = old_end - new_end,
                    // 后段沿用旧状态和批次，让原请求的完成仍能找到它。
                    .state = dirty_it->second.state,
                    .flush_id = dirty_it->second.flush_id,
                    // 前后段共用同一块数据分配。
                    .refcnt = dirty_it->second.refcnt,
                    // 保留后段原有的接收方记录，供断线时独立判断。
                    .written_to_osd = dirty_it->second.written_to_osd,
                });
                // 只有实际数据需要为新增的后段取得一份引用。
                if (dirty_it->second.buf)
                {
                    // 后段现在能独立存活到前段被覆盖或同步完成之后。
                    (*dirty_it->second.refcnt)++;
                }
                // 仅尚未发出的旧段占用待回写额度。
                if (dirty_it->second.state == CACHE_DIRTY)
                {
                    // 删除标记不占数据字节额度。
                    if (dirty_it->second.buf)
                    {
                        // 从旧数据的待回写字节数中扣掉整个新写范围。
                        writeback_bytes -= op->len;
                    }
                    // 中间被挖空后原连续组暂时分成两组，插入新段时再判断能否接回。
                    writeback_queue_size++;
                    // 为新分出的后段留下独立的调度起点。
                    writeback_queue.push_back({ op->inode, new_end });
                }
                // 新写右端已落在本段内，后续旧段都不会再重叠。
                break;
            }
            else
            {
                // Only leave the beginning
                // 新写覆盖旧段尾部，先按裁剪前的边界调整待回写统计。
                if (dirty_it->second.state == CACHE_DIRTY)
                {
                    // 有载荷的旧写才需要扣减被覆盖的尾部字节。
                    if (dirty_it->second.buf)
                    {
                        // 这里只覆盖到旧右端，新写超出的部分由后续区间处理。
                        writeback_bytes -= old_end - op->offset;
                    }
                    // 缩短后将断开原先相接的右邻，必须在修改长度前检查。
                    if (is_right_merged(dirty_it))
                    {
                        // 被隔开的右邻现在单独占一组。
                        writeback_queue_size++;
                    }
                }
                // 前段仍从原地址开始，只需把长度截到本次写入起点。
                dirty_it->second.len = op->offset - dirty_it->first.stripe;
                // 新写可能跨过多个旧段，继续检查下一项。
                dirty_it++;
            }
        }
        // 旧段开头已被覆盖，但右端超出新写，只留下后缀。
        else if (old_end > new_end)
        {
            // Only leave the end
            // 后缀若尚未发出，需要更新计数和调度位置。
            if (dirty_it->second.state == CACHE_DIRTY)
            {
                // 仅从有数据的旧段扣减被覆盖的前缀。
                if (dirty_it->second.buf)
                {
                    // 重叠长度从旧起点算到新写右端。
                    writeback_bytes -= new_end - dirty_it->first.stripe;
                }
                // 右移起点前检查旧段是否原本接在左侧连续组后面。
                if (is_left_merged(dirty_it))
                {
                    // 原先连在一起的左邻和后缀现在分开计数。
                    writeback_queue_size++;
                }
                // 旧候选可能指向被覆盖的前缀，为后缀登记新起点。
                writeback_queue.push_back({ op->inode, new_end });
            }
            // 有序表的起点是键，保留后缀需要按新起点另建条目。
            auto new_dirty_it = dirty_buffers.emplace_hint(dirty_it, (object_id){
                .inode = op->inode,
                .stripe = new_end,
            }, (cluster_buffer_t){
                // 后缀直接引用原载荷中未覆盖的部分，删除区间仍无载荷。
                .buf = dirty_it->second.buf ? dirty_it->second.buf + new_end - dirty_it->first.stripe : NULL,
                // 旧右端保持不变，长度随起点右移而缩短。
                .len = old_end - new_end,
                // 后缀仍由原批次负责完成，不能改用新写的状态。
                .state = dirty_it->second.state,
                .flush_id = dirty_it->second.flush_id,
                // 后缀接替旧条目持有引用，不额外增加计数。
                .refcnt = dirty_it->second.refcnt,
                // 迁移后的后缀仍需响应原接收方的断线事件。
                .written_to_osd = dirty_it->second.written_to_osd,
            });
            // 引用已转交后缀，擦除旧键时不释放共享数据。
            dirty_buffers.erase(dirty_it);
            // 后缀紧接新写右端，可作为插入新条目的位置提示。
            dirty_it = new_dirty_it;
            // 已越过新写覆盖范围，无需再检查后续区间。
            break;
        }
        else
        {
            // Remove the whole buffer
            // 整个旧段被覆盖，仅待回写状态需要从队列统计中移除。
            if (dirty_it->second.state == CACHE_DIRTY)
            {
                // 整段删除标记没有可扣减的数据字节。
                if (dirty_it->second.buf)
                {
                    // 旧写的全部载荷都由本次请求替代。
                    writeback_bytes -= dirty_it->second.len;
                }
                // 擦除前分别确认当前段是否连接左右两个待回写邻段。
                bool lm = is_left_merged(dirty_it);
                bool rm = is_right_merged(dirty_it);
                // 两侧都未合并，移除当前段会消掉一个完整回写组。
                if (!lm && !rm)
                {
                    // 独立旧段必须已经计入待回写组数。
                    assert(writeback_queue_size > 0);
                    writeback_queue_size--;
                }
                // 两侧都相接时，移除中间段使原组断成两组。
                else if (lm && rm)
                {
                    // 只连接单侧时组数不变，两侧都连接才需增加一组。
                    writeback_queue_size++;
                }
            }
            // 放弃旧区间的引用，在途发送或其他残段仍可继续使用原数据。
            if (dirty_it->second.buf && !--(*dirty_it->second.refcnt))
            {
                // 已无其他持有者，连同计数器一起回收原分配。
                free(dirty_it->second.refcnt);
            }
            // 先取得下一项再擦除当前项，继续清理跨段覆盖。
            dirty_buffers.erase(dirty_it++);
        }
    }
    // Overlapping buffers are removed, just insert the new one
    // 用空数据指针区分删除区间和实际写入的数据。
    bool is_del = op->opcode == OSD_OP_DELETE;
    // 普通写把引用计数和请求长度对应的载荷放在同一块分配中。
    uint64_t *refcnt = is_del ? NULL : (uint64_t*)malloc_or_die(sizeof(uint64_t) + op->len);
    // 对外使用的载荷地址跳过前置计数器。
    uint8_t *buf = is_del ? NULL : ((uint8_t*)refcnt + sizeof(uint64_t));
    // 删除标记没有分配计数器，只有普通写需要建立初始引用。
    if (!is_del)
    {
        // 新区间先独占一份引用，后续拆段或发送时再增加。
        *refcnt = 1;
    }
    // 重叠部分已清空，用请求的 inode 和字节起点登记最新内容。
    dirty_it = dirty_buffers.emplace_hint(dirty_it, (object_id){
        .inode = op->inode,
        .stripe = op->offset,
    }, (cluster_buffer_t){
        // 写入保存自有载荷，删除只借助区间长度表达覆盖范围。
        .buf = buf,
        .len = op->len,
        // 调用者用 DIRTY 表示等待回写，用 REPEATING 表示随原请求发送。
        .state = state,
        // 等待回写时批次默认为零，随原请求发送时沿用其完成匹配号。
        .flush_id = new_flush_id,
        // 保存分配起点，便于以后即使只剩后缀也能释放整块内存。
        .refcnt = refcnt,
        // 接管重叠旧段的接收方并集，保留此前写入的重放依据。
        .written_to_osd = std::move(was_written_to),
    });
    // 随原请求发送的重放副本不占等待回写的队列额度。
    if (state == CACHE_DIRTY)
    {
        // 缓存阈值按待发送的实际数据字节计算，删除仅参与组数统计。
        writeback_bytes += is_del ? 0 : op->len;
        // Track consecutive write-back operations
        // 新段可能接在一侧，也可能重新连通裁剪时分开的两侧。
        bool lm = is_left_merged(dirty_it);
        bool rm = is_right_merged(dirty_it);
        // 两侧都不能复用已有组时，必须为新段单独安排回写。
        if (!lm && !rm)
        {
            // <writeback_queue> is OK to contain more than actual number of consecutive
            // requests as long as it doesn't miss anything. But <writeback_queue_size>
            // is always calculated correctly.
            // 连续操作数增加一组，供客户端判断是否超过缓存上限。
            writeback_queue_size++;
            // 只保存查找起点，实际发送范围在调度时根据最新区间重新确定。
            writeback_queue.push_back((object_id){
                .inode = op->inode,
                .stripe = op->offset,
            });
        }
        // 新段同时接通左右两组时合二为一，只接一侧时无需改组数。
        else if (lm && rm)
        {
            // 合并前必须存在已计数的待回写组。
            assert(writeback_queue_size > 0);
            // 旧候选可以保留，启动回写时会跳过已经发出的组。
            writeback_queue_size--;
        }
    }
    // 原请求回调后调用者可复用输入内存，普通写必须先完成载荷复制。
    if (!is_del && op->len > 0)
    {
        // pos 记录已复制的字节数，iov_idx 指向下一块输入。
        uint64_t pos = 0, len = op->len, iov_idx = 0;
        // 按请求给出的顺序把分散输入拼入连续缓存。
        while (iov_idx < op->iov.count)
        {
            // 每轮取出一段输入，保留它在原请求中的字节顺序。
            auto & iov = op->iov.buf[iov_idx];
            // 本段加入后不能超过按 op->len 分配的载荷空间。
            assert(pos + iov.iov_len <= len);
            // 从已复制部分的末尾开始写入，解除缓存对原 iovec 地址的依赖。
            memcpy(buf + pos, iov.iov_base, iov.iov_len);
            // 按本段实际字节数推进目的位置，再转到下一段输入。
            pos += iov.iov_len;
            iov_idx++;
        }
    }
}

// 对端断开后，按历史接收方筛选需要重新发送的连续缓存范围。
int writeback_cache_t::repeat_ops_for(cluster_client_t *cli, osd_num_t peer_osd)
{
    // 返回值按发起的重放组计数，断线回调用它决定是否继续推进操作队列。
    int repeated = 0;
    // 没有保留副本时，无需为断开的 OSD 发起重放。
    if (dirty_buffers.size())
    {
        // peer_osd just dropped connection
        // determine WHICH dirty_buffers are now obsolete and repeat them
        // wr_it 扫描当前项，flush_it 保存待发组起点，last_it 用于检查相邻边界。
        for (auto wr_it = dirty_buffers.begin(), flush_it = wr_it, last_it = wr_it; ; )
        {
            // 表尾也应触发最后一组的收尾，表尾迭代器本身没有可读条目。
            bool end = wr_it == dirty_buffers.end();
            // 此处在下方退出判断之前访问当前项，遍历到表尾时有无效解引用风险。
            auto & wr_to = wr_it->second.written_to_osd;
            // 以历史列表是否包含断开的对端为准，覆盖后的新段也可能命中。
            bool flush_this = std::find(wr_to.begin(), wr_to.end(), peer_osd) != wr_to.end();
            // 命中后清空整份旧接收方列表，后续成功分片会重新登记。
            if (flush_this)
                wr_to.clear();
            // 已积累的非空组在表尾、未命中、切换 inode 或字节不连续时结束。
            if (flush_it != wr_it && (end || !flush_this ||
                wr_it->first.inode != flush_it->first.inode ||
                wr_it->first.stripe != last_it->first.stripe+last_it->second.len))
            {
                // 一段连续范围只计一次重放，不按缓存条目数计数。
                repeated++;
                // 当前项是排他的右界，只发送此前积累的连续范围。
                flush_buffers(cli, flush_it, wr_it);
                // 当前项若也命中但与前组不连续，就从它开始下一组。
                flush_it = wr_it;
            }
            // 最后一组收尾后结束扫描，不再推进表尾迭代器。
            if (end)
                break;
            // 记住本项右端所属的条目，供下一轮判断是否连续。
            last_it = wr_it;
            wr_it++;
            // 未命中项不能成为下一次重放的起点，跳过它重新积累。
            if (!flush_this)
                flush_it = wr_it;
        }
    }
    // 正数仅说明已发起重放，完成仍由各内部操作的回调报告。
    return repeated;
}

// 将非空连续区间组装成一次内部写或删除，并持有载荷直到异步完成。
void writeback_cache_t::flush_buffers(cluster_client_t *cli, dirty_buf_it_t from_it, dirty_buf_it_t to_it)
{
    // to_it 是排他右界，向前一项才能取得最后一段的实际右端。
    auto prev_it = to_it;
    prev_it--;
    // 在覆盖状态之前记下首段是否等待首次回写，以选择后续排队路径。
    bool is_writeback = from_it->second.state == CACHE_DIRTY;
    // 内部请求独立于已经交还上游的原请求，由完成回调销毁。
    cluster_op_t *op = new cluster_op_t;
    // 已接收的写跳过只读复查，并用内部刷新标志阻止再次进入回写缓存。
    op->flags = OSD_OP_IGNORE_READONLY|OP_FLUSH_BUFFER;
    // 首段是否带数据决定整组发送写请求还是删除请求。
    op->opcode = from_it->second.buf ? OSD_OP_WRITE : OSD_OP_DELETE;
    // 原始目标和当前切分目标都从该组所属的 inode 开始。
    op->cur_inode = op->inode = from_it->first.inode;
    // 内部请求从首段的文件字节偏移开始。
    op->offset = from_it->first.stripe;
    // 用末段右端减去首段起点得到完整发送跨度，允许跨越对象边界。
    op->len = prev_it->first.stripe + prev_it->second.len - from_it->first.stripe;
    // 另行累加每段长度，用于核对组内是否存在空洞或重叠。
    uint32_t calc_len = 0;
    // 每次发送取得新批次号，较早的完成不能接管这次重放的区间。
    op->flush_id = ++last_flush_id;
    // 遍历半开区间内的全部缓存段，按文件偏移顺序组装发送向量。
    for (auto it = from_it; it != to_it; it++)
    {
        // 从此按发送中的副本跟踪，后续调度不能再次把它当作待回写段。
        it->second.state = CACHE_REPEATING;
        // 整组共享批次号，分片应答和最终完成都凭它匹配存留区间。
        it->second.flush_id = op->flush_id;
        // 删除只需要范围，普通写才需要在途数据引用和发送向量。
        if (it->second.buf)
        {
            // 发送期间即使有新写擦除缓存条目，原载荷也必须继续存活。
            (*it->second.refcnt)++;
            // 每段引用单独挂在批次号下，回调无需依赖可能已变化的区间表。
            flushed_buffers.emplace(op->flush_id, it->second.refcnt);
            // 发送向量直接借用该段数据，避免合并连续写时再次复制。
            op->iov.push_back(it->second.buf, it->second.len);
        }
        // 删除段虽无载荷，也要计入本次操作覆盖的字节范围。
        calc_len += it->second.len;
    }
    // 各段长度之和应与首尾跨度一致，才能按一个连续范围切分发送。
    assert(calc_len == op->len);
    // 提交前先占用一个活跃名额，客户端据此延后超过深度的前台请求。
    writebacks_active++;
    // erase_op 在唤醒后继 SYNC 前调用这里，先完成本批的引用和状态清理。
    op->callback = [this](cluster_op_t* op)
    {
        // Buffer flushes are always retried, regardless of the error,
        // so they should never result in an error here
        // 正常完成要求返回整个请求长度，客户端已中止时允许异常收尾。
        assert(op->retval == op->len || parent->aborted);
        // 从本批第一条记录开始，只归还该批在组装发送向量时取得的引用。
        for (auto fl_it = flushed_buffers.lower_bound(op->flush_id);
            fl_it != flushed_buffers.end() && fl_it->first == op->flush_id; )
        {
            // 若缓存条目已被覆盖，这份在途引用可能是最后一份。
            if (!--(*fl_it->second)) // refcnt
            {
                // 所有区间和发送者都已放手，可以释放计数器及其后的载荷。
                free(fl_it->second);
            }
            // 每条登记只归还一次，推进后再移除当前记录。
            flushed_buffers.erase(fl_it++);
        }
        // 立即提交无需等待后续 SYNC，普通提交则保留已写副本。
        if (op->flags & OP_IMMEDIATE_COMMIT)
        {
            // 按原范围和批次清理仍由本次发送负责的缓存残段。
            delete_flush(op->inode, op->offset, op->len, op->flush_id);
        }
        // 发送引用和缓存状态处理完毕，内部请求不再被使用。
        delete op;
        // 归还活跃名额，由外层 erase_op 随后推进溢出队列。
        writebacks_active--;
        // We can't call execute_internal because it affects an invalid copy of the list here
        // (erase_op remembers `next` after writeback callback)
    };
    // 首段原为 DIRTY 时按新发起的回写排队，遵循已有同步屏障。
    if (is_writeback)
    {
        // 重新经过客户端校验和依赖计算，内部标志会阻止再次缓存。
        cli->execute_internal(op);
    }
    else
    {
        // Insert repeated flushes into the beginning
        // 断线重放插到队首，同时增加受它影响的后继请求等待数。
        cli->unshift_op(op);
        // 从当前池布局重新切分并尝试发送这次重放。
        cli->continue_rw(op);
    }
}

// 立即提交的内部请求完成后，移除仍属于该批次的发送中区间。
void writeback_cache_t::delete_flush(uint64_t inode, uint64_t offset, uint64_t len, uint64_t flush_id)
{
    // 重新按字节范围查表，发送期间原条目可能被拆成多个残段。
    for (auto dirty_it = find_dirty(inode, offset);
        dirty_it != dirty_buffers.end() && dirty_it->first.inode == inode &&
        dirty_it->first.stripe < offset+len; )
    {
        // 仅处理批次相同且仍在发送的项，保护后来覆盖或再次重放的数据。
        if (dirty_it->second.flush_id == flush_id && dirty_it->second.state == CACHE_REPEATING)
        {
            // 此处归还区间表的引用，在途引用已由刷新回调单独归还。
            if (dirty_it->second.buf && !--(*dirty_it->second.refcnt))
            {
                // 没有其他残段或发送者借用时才释放原分配。
                free(dirty_it->second.refcnt);
            }
            // 立即提交的匹配项不再等待屏障，擦除后继续检查下一段。
            dirty_buffers.erase(dirty_it++);
        }
        else
            // 新批次或已转态的区间交给各自的完成路径。
            dirty_it++;
    }
}

// 非立即提交请求的全部分片成功后，把本批存留区间交给下一次同步屏障。
void writeback_cache_t::mark_flush_written(uint64_t inode, uint64_t offset, uint64_t len, uint64_t flush_id)
{
    // 按整笔请求原来的字节范围扫描，覆盖后留下的前后段都要检查。
    for (auto dirty_it = find_dirty(inode, offset);
        dirty_it != dirty_buffers.end() && dirty_it->first.inode == inode &&
        dirty_it->first.stripe < offset+len; dirty_it++)
    {
        // 后来的写入或断线重放可能已经换批，旧完成只能推进自己的发送中区间。
        if (dirty_it->second.flush_id == flush_id && dirty_it->second.state == CACHE_REPEATING)
        {
            // 清除发送批次关联，迟到的同批分片不能再修改这段记录。
            dirty_it->second.flush_id = 0;
            // OSD 已应答写入，仍需保留数据和接收方直到同步成功。
            dirty_it->second.state = CACHE_WRITTEN;
        }
    }
}

// 单个非立即提交分片应答成功时，记下接收它的 OSD 以便断线重放。
void writeback_cache_t::mark_flush_written_to(uint64_t inode, uint64_t offset, uint64_t len, uint64_t flush_id, osd_num_t osd_num)
{
    // offset 和 len 取自本分片的字节范围，只登记与它相交的缓存项。
    for (auto dirty_it = find_dirty(inode, offset);
        dirty_it != dirty_buffers.end() && dirty_it->first.inode == inode &&
        dirty_it->first.stripe < offset+len; dirty_it++)
    {
        // 分片返回时区间可能已换批，不能把旧接收方追加到无关的新发送中。
        if (dirty_it->second.flush_id == flush_id && dirty_it->second.state == CACHE_REPEATING)
        {
            // 一个缓存项可能跨多个条带，需要保留各分片实际接收方的并集。
            auto & wr_to = dirty_it->second.written_to_osd;
            // 多个分片落在同一 OSD 时只记录一次，断线筛选只关心是否命中。
            if (std::find(wr_to.begin(), wr_to.end(), osd_num) == wr_to.end())
                wr_to.push_back(osd_num);
        }
    }
}

// 从候选起点恢复当前连续脏区间，按指定组数启动异步回写。
void writeback_cache_t::start_writebacks(cluster_client_t *cli, int count)
{
    // 没有调度候选就直接返回，已发出的请求由各自回调收尾。
    if (!writeback_queue.size())
    {
        return;
    }
    // 本轮单独持有待扫描的起点，避免提交期间新增候选打乱遍历。
    std::vector<object_id> queue_copy;
    // 交换后成员队列专门接收本轮执行期间新加入的起点。
    queue_copy.swap(writeback_queue);
    // started 统计实际启动的连续组，i 还包括跳过的过期候选。
    int started = 0, i = 0;
    // count 为零时扫描全部候选，正数只限制实际发出的组数。
    for (i = 0; i < queue_copy.size() && (!count || started < count); i++)
    {
        // 候选只记录当时的 inode 和字节位置，范围可能已经发生变化。
        object_id & req = queue_copy[i];
        // 重新定位覆盖该位置或位于其后的缓存段，允许之前发生拆分或合并。
        auto dirty_it = find_dirty(req.inode, req.stripe);
        // 找不到同一 inode 的候选，或该段已经离开待回写状态，就跳过。
        if (dirty_it == dirty_buffers.end() ||
            dirty_it->first.inode != req.inode ||
            dirty_it->second.state != CACHE_DIRTY)
        {
            // 过期起点不消耗本轮的回写组数配额。
            continue;
        }
        // 先以命中段为中心，再向两端恢复完整的连续范围。
        auto from_it = dirty_it;
        // 向左扩展时，off 表示前一段必须恰好到达的字节位置。
        uint64_t off = dirty_it->first.stripe;
        // 同组只能全写或全删，空指针表示删除。
        bool is_del = (dirty_it->second.buf == NULL);
        // 候选可能位于合并组中部，逐个检查左邻直到表首或遇到边界。
        while (from_it != dirty_buffers.begin())
        {
            // 暂时移到前一项，确认可合并后才更新范围起点。
            from_it--;
            // 已发出、写删不同、跨 inode 或字节不相接都会截断左侧扩展。
            if (from_it->second.state != CACHE_DIRTY ||
                (from_it->second.buf == NULL) != is_del ||
                from_it->first.inode != req.inode ||
                from_it->first.stripe+from_it->second.len != off)
            {
                // 退回第一项有效区间，把不匹配的左邻排除在发送范围外。
                from_it++;
                break;
            }
            // 接纳左邻后，下一轮要与它的起点衔接。
            off = from_it->first.stripe;
        }
        // 改向右扫描，off 从最初命中段的排他右端开始。
        off = dirty_it->first.stripe + dirty_it->second.len;
        // 从命中段的下一项开始寻找不属于本组的首个位置。
        auto to_it = dirty_it;
        to_it++;
        // 连续纳入右邻，直到表尾或遇到不能合并的区间。
        while (to_it != dirty_buffers.end())
        {
            // 右侧也要求同一 inode、同类操作、仍为 DIRTY 且起点紧接当前右端。
            if (to_it->second.state != CACHE_DIRTY ||
                (to_it->second.buf == NULL) != is_del ||
                to_it->first.inode != req.inode ||
                to_it->first.stripe != off)
            {
                // 不匹配的当前项正好充当排他右界。
                break;
            }
            // 吸收右邻后把组的结束位置延伸到该段末尾。
            off = to_it->first.stripe + to_it->second.len;
            to_it++;
        }
        // 已找到一个可发送的完整组，本轮实际启动数增加一次。
        started++;
        // 能找到 DIRTY 组时，待回写组计数必须仍有余额。
        assert(writeback_queue_size > 0);
        // 在提交可能触发回调之前，先把整组移出等待回写的统计。
        writeback_queue_size--;
        // 普通写扣除整组跨度，删除组只消耗操作数。
        writeback_bytes -= (is_del ? 0 : off - from_it->first.stripe);
        // 最后一组移出后不应还有未归属的待回写数据字节。
        assert(writeback_queue_size > 0 || !writeback_bytes);
        // 为选中的半开区间建立内部请求，后续完成由批次回调负责。
        flush_buffers(cli, from_it, to_it);
    }
    // 已发出和确认过期的候选都已消费，只留下本轮尚未扫描的尾部。
    queue_copy.erase(queue_copy.begin(), queue_copy.begin()+i);
    // 提交期间新增的候选也必须保留到下一轮。
    if (writeback_queue.size())
    {
        // 先保留旧队列未处理的起点，再接上新到的起点。
        queue_copy.insert(queue_copy.end(), writeback_queue.begin(), writeback_queue.end());
    }
    // 将合并好的候选序列交还缓存，供下次超限或同步时调度。
    queue_copy.swap(writeback_queue);
}

// 将一段缓存范围映射到读请求的分散缓冲区，并标记有数据的位图粒度。
static void copy_to_op(cluster_op_t *op, uint64_t offset, uint8_t *buf, uint64_t len, uint32_t bitmap_granularity)
{
    // 普通读需要填写实际字节，两种位图查询只走后面的置位路径。
    if (op->opcode == OSD_OP_READ)
    {
        // Not OSD_OP_READ_BITMAP or OSD_OP_READ_CHAIN_BITMAP
        // 每次复制都从读请求的首个目标向量重新定位。
        int iov_idx = 0;
        // cur_offset 表示当前目标向量首字节对应的文件偏移。
        uint64_t cur_offset = op->offset;
        // 跳过完全位于本次复制范围之前的目标向量，边界相接也无需写入。
        while (iov_idx < op->iov.count && cur_offset+op->iov.buf[iov_idx].iov_len <= offset)
        {
            // 累加被跳过的向量长度，保持文件偏移与目标下标对应。
            cur_offset += op->iov.buf[iov_idx].iov_len;
            iov_idx++;
        }
        // 逐个填写与本段相交的目标向量，到达复制右端或耗尽向量时停止。
        while (iov_idx < op->iov.count && cur_offset < offset+len)
        {
            // 当前向量只接收它与缓存范围重叠的字节。
            auto & v = op->iov.buf[iov_idx];
            // 交集从目标起点和缓存起点中较晚的位置开始。
            auto begin = (cur_offset < offset ? offset : cur_offset);
            // 交集在两个右端中较早的位置结束，避免越过任一缓冲区。
            auto end = (cur_offset+v.iov_len > offset+len ? offset+len : cur_offset+v.iov_len);
            // 空载荷表示缓存中的删除范围，需要向普通读提供零值。
            if (!buf)
            {
                // 只清零当前向量内的交集，不影响其余读取结果。
                memset((uint8_t*)v.iov_base + begin - cur_offset, 0, end - begin);
            }
            else
            {
                // 目标按向量起点寻址，源按本次缓存片段起点寻址，跨向量时接续复制。
                memcpy(
                    (uint8_t*)v.iov_base + begin - cur_offset,
                    buf + (cur_offset <= offset ? 0 : cur_offset-offset),
                    end - begin
                );
            }
            // 以整个目标向量的长度推进文件位置，下一轮从后继向量开头计算。
            cur_offset += v.iov_len;
            iov_idx++;
        }
    }
    // 删除范围即使已给普通读填零，也不把对应位标成存在数据。
    if (!buf)
    {
        // Bitmap is initially zero, don't set it
        return;
    }
    // Set bitmap bits
    // 位图从请求起点编号，每一位代表 bitmap_granularity 个字节。
    int start_bit = (offset-op->offset)/bitmap_granularity;
    // 按复制范围的排他右端算出第一个无需置位的位置。
    int end_bit = (offset-op->offset+len)/bitmap_granularity;
    // 在本段位区间内推进，整字节和零散边界采用不同的写法。
    for (int bit = start_bit; bit < end_bit;)
    {
        // 当前位置按八位对齐且剩余至少八位时，可以一次覆盖整个字节。
        if (!(bit%8) && bit <= end_bit-8)
        {
            // 这一字节的八个粒度都由本段提供数据。
            ((uint8_t*)op->bitmap_buf)[bit/8] = 0xFF;
            // 整字节已完成，下一轮从后一个字节开始。
            bit += 8;
        }
        else
        {
            // 首尾不满一字节时只置当前位，保留同字节内已有的其他结果。
            ((uint8_t*)op->bitmap_buf)[bit/8] |= (1 << (bit%8));
            bit++;
        }
    }
}

// 在对象切分前读取当前 inode 的缓存交集，返回是否走过缓存复制路径。
bool writeback_cache_t::read_from_cache(cluster_op_t *op, uint32_t bitmap_granularity)
{
    // 未复制任何范围时，普通读无需因本次缓存查询调整分片布局。
    bool dirty_copied = false;
    // 仅在有缓存且请求为普通读或位图读时查询，显式忽略回写的请求直接跳过。
    if (dirty_buffers.size() && (op->opcode == OSD_OP_READ ||
        op->opcode == OSD_OP_READ_BITMAP || op->opcode == OSD_OP_READ_CHAIN_BITMAP) &&
        !(op->flags & OSD_OP_IGNORE_WRITEBACK))
    {
        // We also have to return reads from CACHE_REPEATING buffers - they are not
        // guaranteed to be present on target OSDs at the moment of repeating
        // And we're also free to return data from other cached buffers just
        // because it's faster
        // 读取快照链时目标会切到父层，因此使用 cur_inode 定位当前层副本。
        auto dirty_it = find_dirty(op->cur_inode, op->offset);
        // 逐段检查当前层与请求相交的缓存，不按是否已收到写应答过滤。
        while (dirty_it != dirty_buffers.end() && dirty_it->first.inode == op->cur_inode &&
            dirty_it->first.stripe < op->offset+op->len)
        {
            // 先取完整缓存段的字节边界，再裁剪到本次读取范围。
            uint64_t begin = dirty_it->first.stripe, end = dirty_it->first.stripe + dirty_it->second.len;
            // 缓存段从请求之前开始时，跳过不属于本次读的前缀。
            if (begin < op->offset)
                begin = op->offset;
            // 缓存段超出请求右端时，只扫描请求能够接收的部分。
            if (end > op->offset+op->len)
                end = op->offset+op->len;
            // 初始按跳过状态开始，遇到首个未置位粒度时建立新段。
            bool skip_prev = true;
            // cur 是当前检查位置，prev 是最近一次位图状态切换的位置。
            uint64_t cur = begin, prev = begin;
            // 以池的位图粒度遍历交集，将相同位值的连续范围归在一起。
            while (cur < end)
            {
                // 当前文件偏移换算成相对整笔读请求的位下标。
                unsigned bmp_loc = (cur - op->offset)/bitmap_granularity;
                // 取出该粒度已有的数据标志，置位时 skip 为真。
                bool skip = (((*((uint8_t*)op->bitmap_buf + bmp_loc/8)) >> (bmp_loc%8)) & 0x1);
                // 位值变化时，前一段在 cur 处结束，当前粒度属于下一段。
                if (skip_prev != skip)
                {
                    // 此处按当前位未置位判断，却复制前一段，因此从置位转为未置位时会复制已置位段。
                    if (cur > prev && !skip)
                    {
                        // Copy data
                        // 记录已调用缓存复制，供普通读切分时重新检查位图。
                        dirty_copied = true;
                        // 源指针按前段起点相对缓存起点的差值移动，删除范围传空指针。
                        copy_to_op(op, prev, dirty_it->second.buf ? (dirty_it->second.buf + prev - dirty_it->first.stripe) : NULL,
                            cur-prev, bitmap_granularity);
                    }
                    // 后续扫描以当前位值作为新连续段的状态。
                    skip_prev = skip;
                    // 新段从发生位值变化的粒度开始。
                    prev = cur;
                }
                // 每轮前进一个位图粒度对应的字节数。
                cur += bitmap_granularity;
            }
            // 扫描结束后最后一段应至少包含一个粒度。
            assert(cur > prev);
            // 尾段没有下一次状态切换，按尾段自身的未置位状态决定是否复制。
            if (!skip_prev)
            {
                // Copy data
                // 即便只有尾段命中，也要通知切分逻辑检查已填充的范围。
                dirty_copied = true;
                // 将尾段交给普通读或位图读，长度取扫描终点与尾段起点之差。
                copy_to_op(op, prev, dirty_it->second.buf ? (dirty_it->second.buf + prev - dirty_it->first.stripe) : NULL,
                    cur-prev, bitmap_granularity);
            }
            // 当前交集处理完毕，继续检查同一 inode 的下一缓存段。
            dirty_it++;
        }
    }
    // 返回值只说明发生过复制，哪些粒度已有数据仍由请求位图表达。
    return dirty_copied;
}

// 发送本轮 OSD 同步请求前，圈定已经收到完整写应答的缓存区间。
void writeback_cache_t::fsync_start()
{
    // 同步屏障覆盖客户端缓存中的各个 inode，逐项查看当前状态。
    for (auto & prev_op: dirty_buffers)
    {
        // 只纳入已写完的区间，等待回写或仍在发送的副本不能提前回收。
        if (prev_op.second.state == CACHE_WRITTEN)
        {
            // 用 FLUSHING 标记本轮同步负责的范围，后续成功和失败都按此状态筛选。
            prev_op.second.state = CACHE_FLUSHING;
        }
    }
}

// 本轮 OSD 同步出现错误时，保留缓存副本并撤销本轮的同步标记。
void writeback_cache_t::fsync_error()
{
    // 逐项复查当前缓存，期间发生覆盖或重放的区间可能已改变状态。
    for (auto & prev_op: dirty_buffers)
    {
        // 仅回退仍在等待本轮同步结果的区间，其他状态不受失败影响。
        if (prev_op.second.state == CACHE_FLUSHING)
        {
            // 写应答仍然有效，恢复为等待下次同步的状态并保留接收方记录。
            prev_op.second.state = CACHE_WRITTEN;
        }
    }
}

// 本轮同步成功后，回收仍由这次屏障负责的缓存区间。
void writeback_cache_t::fsync_ok()
{
    // 遍历时会擦除已同步条目，各分支分别负责推进迭代器。
    for (auto uw_it = dirty_buffers.begin(); uw_it != dirty_buffers.end(); )
    {
        // 只清理仍为 FLUSHING 的项，后来写入或重新发送的副本继续保留。
        if (uw_it->second.state == CACHE_FLUSHING)
        {
            // 数据段归还缓存引用，删除标记没有需要释放的载荷。
            if (uw_it->second.buf && !--(*uw_it->second.refcnt))
            {
                // 最后一个共享区间或在途引用已消失，释放计数器和数据。
                free(uw_it->second.refcnt);
            }
            // 先推进再移除已同步区间，其历史接收方也不再用于断线重放。
            dirty_buffers.erase(uw_it++);
        }
        else
            // 跳过未被本轮屏障确认的区间，留给后续写入或同步完成路径。
            uw_it++;
    }
}
