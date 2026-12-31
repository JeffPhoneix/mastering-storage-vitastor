// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// Validation of RPC-over-RDMA read chunk lists

#pragma once

#include "proto/rpc_rdma.h"

#include <stdint.h>
#include <stddef.h>

// 汇总一条读块链的资源需求，供投递前核算队列和内存容量。
struct rdma_read_chunks_info_t
{
    // 记录已通过全部检查的读段数，每段需要一条远程读取请求。
    size_t count = 0;
    // 累计读段的字节数，校验成功后用作连续缓冲区大小。
    size_t total_size = 0;
};

// 区分读块校验失败的原因，调用方统一转换为传输层块错误。
enum rdma_read_chunks_error_t
{
    // 整条链符合约束，空链也属于成功。
    RDMA_READ_CHUNKS_OK = 0,
    // 读段数量超过调用方允许的最大并发读取数。
    RDMA_READ_CHUNKS_TOO_MANY = -1,
    // 缺少输出对象、段长为零或单段超限时返回此值。
    RDMA_READ_CHUNKS_BAD_LENGTH = -2,
    // 累计字节数将超出本机可表示的大小范围。
    RDMA_READ_CHUNKS_SIZE_OVERFLOW = -3,
    // 总字节数可以表示，但超过本次允许分配的容量。
    RDMA_READ_CHUNKS_TOO_LARGE = -4,
    // 远端地址回绕、流位置不连续或位置越界均归入此类。
    RDMA_READ_CHUNKS_BAD_POSITION = -5,
};

// Validate a read chunk list before allocating an MR / posting RDMA reads.
// - count is bounded by max_count
// - each chunk length is non-zero and bounded by max_chunk_size
// - the total length is checked for overflow and bounded by max_total_size
// - remote offset+length does not overflow
// - chunks are contiguous in the XDR stream (no gaps or overlaps)
// 在网卡读取前验证整条读块链，成功时输出所需段数和总字节数。
inline int parse_rdma_read_chunks(const xdr_read_list *reads, size_t max_count,
    size_t max_chunk_size, size_t max_total_size, rdma_read_chunks_info_t *info)
{
    // 调用方必须提供可写的统计结果对象。
    if (!info)
        // 缺少统计目标时直接报参数错误，不访问链表。
        return RDMA_READ_CHUNKS_BAD_LENGTH;
    // 清零上一次统计，确保重试时从链首重新计算。
    *info = rdma_read_chunks_info_t();
    // 没有外置读段时无需占用读取槽位或缓冲区。
    if (!reads)
        // 保留零段、零字节的成功结果。
        return RDMA_READ_CHUNKS_OK;
    // 使用宽于协议位置字段的整数计算下一段应出现的字节位置。
    uint64_t expected_pos = 0;
    // 单独标记是否已有前段，允许首段从任意合法位置开始。
    bool has_prev = false;
    // 按链表顺序逐段检查，遇到首个错误立即停止。
    for (const xdr_read_list *cur = reads; cur; cur = cur->next)
    {
        // 加入当前段前先判断已有段数是否用尽额度。
        if (info->count >= max_count)
            // 拒绝超出数量上限的节点，不再累计其长度。
            return RDMA_READ_CHUNKS_TOO_MANY;
        // 取当前远端目标描述中的字节长度。
        uint32_t len = cur->entry.target.length;
        // 禁止空段，也禁止单次读取超过调用方的字节限制。
        if (!len || len > max_chunk_size)
            // 长度不合法时不再计算该段的地址范围。
            return RDMA_READ_CHUNKS_BAD_LENGTH;
        // 检查远端起始地址加段长是否发生无符号回绕。
        if (cur->entry.target.offset + len < cur->entry.target.offset)
            // 回绕后的结束位置无法表示合法的远端读取范围。
            return RDMA_READ_CHUNKS_BAD_POSITION;
        // 只有从第二段开始才有前段末尾可供比较。
        if (has_prev)
        {
            // 当前 XDR 起点必须恰好接在上一段结束位置。
            if ((uint64_t)cur->entry.position != expected_pos)
                // 起点提前表示重叠，推后表示缺口，两者都拒绝。
                return RDMA_READ_CHUNKS_BAD_POSITION;
        }
        // 首段没有前驱，直接以其 XDR 位置建立连续性基准。
        else
        {
            // 保留首段实际起点，不要求它从流的零偏移开始。
            expected_pos = cur->entry.position;
            // 下一轮开始按前段末尾核对位置。
            has_prev = true;
        }
        // 加上本段字节数得到下一段应有的起点。
        expected_pos += len;
        // 即使已到末段，也检查结束位置能否用协议的 32 位位置表示。
        if (expected_pos > UINT32_MAX)
            // 超出协议位置范围时拒绝整条读块链。
            return RDMA_READ_CHUNKS_BAD_POSITION;
        // 先用减法检查剩余可表示空间，避免累计时发生整数回绕。
        if (info->total_size > SIZE_MAX - len)
            // 无法安全计算分配大小时返回总长度溢出错误。
            return RDMA_READ_CHUNKS_SIZE_OVERFLOW;
        // 确认加法安全后将当前段计入总字节数。
        info->total_size += len;
        // 累计长度恰好等于上限可接受，只有超过才失败。
        if (info->total_size > max_total_size)
            // 此时总量已含超限段，但通过检查的段数尚未增加。
            return RDMA_READ_CHUNKS_TOO_LARGE;
        // 所有检查通过后才把当前段计入可投递数量。
        info->count++;
    }
    // 链表遍历结束，调用方可以使用完整统计值安排远程读取。
    return RDMA_READ_CHUNKS_OK;
}
