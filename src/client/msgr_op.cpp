// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#undef NDEBUG
#include <assert.h>

#include "messenger.h"
#include "msgr_op.h"

// 操作退出时检查执行层已经收尾，再释放仍由本操作持有的各类缓冲。
osd_op_t::~osd_op_t()
{
    // 本地块存储操作必须先由执行完成路径释放并解除关联。
    assert(!bs_op);
    // 主操作的 PG、条带和子操作状态应在进入析构前完成清理。
    assert(!op_data);
    // 独立分配的位图存储由操作拥有，区别于可能借用其他内存的 bitmap。
    if (bitmap_buf)
    {
        // 释放存放条带位图或附加链信息的整块内存。
        free(bitmap_buf);
    }
    // 仍挂在此字段的读改写或接收暂存区按自有内存处理。
    if (rmw_buf)
    {
        // 借用条带指针的子操作须在此前清空字段，避免把借用地址当作分配块释放。
        free(rmw_buf);
    }
    // 仅当操作仍持有主体数据缓冲时才由这里回收。
    if (buf)
    {
        // Note: reusing osd_op_t WILL currently lead to memory leaks
        // So we don't reuse it, but free it every time
        // 释放主体数据本身，分散向量析构只负责描述符数组。
        free(buf);
    }
}

// 按二级操作的协议布局识别恢复标志，供恢复限速和独立耗时统计共用。
bool osd_op_t::is_recovery_related()
{
    // 二级读、普通写和稳定写共用 sec_rw，三者都必须显式带有恢复标志。
    return (req.hdr.opcode == OSD_OP_SEC_READ ||
        req.hdr.opcode == OSD_OP_SEC_WRITE ||
        req.hdr.opcode == OSD_OP_SEC_WRITE_STABLE) &&
        // 操作码匹配后才读取读写请求的标志位。
        (req.sec_rw.flags & OSD_OP_RECOVERY_RELATED) ||
        // 二级删除使用独立的删除请求布局，按其自身标志判断。
        req.hdr.opcode == OSD_OP_SEC_DELETE &&
        (req.sec_del.flags & OSD_OP_RECOVERY_RELATED) ||
        // 稳定化请求从版本提交参数中读取恢复标志。
        req.hdr.opcode == OSD_OP_SEC_STABILIZE &&
        (req.sec_stab.flags & OSD_OP_RECOVERY_RELATED) ||
        // 二级同步也可计入恢复统计，其余未列出的操作均不匹配。
        req.hdr.opcode == OSD_OP_SEC_SYNC &&
        (req.sec_sync.flags & OSD_OP_RECOVERY_RELATED);
}

// 在回复入队或本地操作完成时，按请求类型记录执行耗时和请求字节数。
void osd_messenger_t::measure_exec(osd_op_t *cur_op)
{
    // Measure execution latency
    // 操作码直接用作统计数组下标，超出协议上限时跳过整笔统计。
    if (cur_op->req.hdr.opcode > OSD_OP_MAX)
    {
        return;
    }
    // 执行层可能在限速等待前已记下结束时间，只有秒字段为零才补记。
    if (!cur_op->tv_end.tv_sec)
    {
        // 与执行起点使用同一实时时钟，记录当前完成路径所见的结束时刻。
        clock_gettime(CLOCK_REALTIME, &cur_op->tv_end);
    }
    // 没有对应数据长度的操作仍计次数和耗时，字节贡献默认为零。
    uint64_t len = 0;
    // 主读、主写和巡检都使用主请求布局中的字节长度。
    if (cur_op->req.hdr.opcode == OSD_OP_READ ||
        cur_op->req.hdr.opcode == OSD_OP_WRITE ||
        cur_op->req.hdr.opcode == OSD_OP_SCRUB)
    {
        // req.rw.len is internally set to the full object size for scrubs
        // 取请求中约定的长度，巡检路径已将其设为完整对象大小。
        len = cur_op->req.rw.len;
    }
    // 二级读、写和稳定写的长度位于另一种协议布局中。
    else if (cur_op->req.hdr.opcode == OSD_OP_SEC_READ ||
        cur_op->req.hdr.opcode == OSD_OP_SEC_WRITE ||
        cur_op->req.hdr.opcode == OSD_OP_SEC_WRITE_STABLE)
    {
        // 统计二级请求声明的字节数，不按回复返回值改写长度。
        len = cur_op->req.sec_rw.len;
    }
    // 先将这笔操作计入全量统计，此处不按执行成功与否筛选。
    inc_op_stats(stats, cur_op->req.hdr.opcode, cur_op->tv_begin, cur_op->tv_end, len);
    // 带恢复标志的受支持二级操作还要计入恢复工作量。
    if (cur_op->is_recovery_related())
    {
        // 复用同一时间区间和字节数，便于限速逻辑对照全量与恢复耗时。
        inc_op_stats(recovery_stats, cur_op->req.hdr.opcode, cur_op->tv_begin, cur_op->tv_end, len);
    }
}

// 更新指定统计表中一个操作码的累计次数、微秒耗时和请求字节数。
void osd_messenger_t::inc_op_stats(osd_op_stats_t & stats, uint64_t opcode, timespec & tv_begin, timespec & tv_end, uint64_t len)
{
    // 将秒差换算为微秒，再加上纳秒分量差折算的微秒数。
    uint64_t usecs = (
        (tv_end.tv_sec - tv_begin.tv_sec)*1000000 +
        (tv_end.tv_nsec - tv_begin.tv_nsec)/1000
    );
    // 按操作码累加一次完成记录，普通表和恢复表分别维护计数。
    stats.op_stat_count[opcode]++;
    // 无符号次数加一后回绕到零时，为该操作码重新开始一轮累计。
    if (!stats.op_stat_count[opcode])
    {
        // 当前操作作为新一轮的第一笔，避免本次完成被漏计。
        stats.op_stat_count[opcode] = 1;
        // 清除与旧次数对应的累计耗时。
        stats.op_stat_sum[opcode] = 0;
        // 同步清除旧字节总量，使三项统计从同一笔记录重新起算。
        stats.op_stat_bytes[opcode] = 0;
    }
    // 把当前操作的微秒耗时加入对应操作码的总耗时。
    stats.op_stat_sum[opcode] += usecs;
    // 累加请求字节数，无数据长度的操作传入零。
    stats.op_stat_bytes[opcode] += len;
}
