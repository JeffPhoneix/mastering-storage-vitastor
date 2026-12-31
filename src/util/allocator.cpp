// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include <stdexcept>
#include "allocator.h"

#include <stdlib.h>
#include <malloc.h>

// 按数据块数建立分层位图，初始时所有有效块都可分配。
allocator_t::allocator_t(uint64_t blocks)
{
    // 只接受至少两个且少于 2^31 个块的地址空间。
    if (blocks >= 0x80000000 || blocks <= 1)
    {
        // 块数不受支持时直接拒绝构造，避免留下不可用的分配器。
        throw std::invalid_argument("blocks");
    }
    // 从只有一个 64 位字的根层开始估算每层宽度。
    uint64_t p2 = 1;
    // 先累计索引层占用的字数，最后再加实际需要的叶字。
    total = 0;
    // 当前层的位数不足以逐块表示整个数据区时，还要向下展开一层。
    while (p2 * 64 < blocks)
    {
        // 索引层按完整宽度预留，使下一层能按固定偏移定位。
        total += p2;
        // 当前层的每一位都能索引下一层的一个字。
        p2 = p2 * 64;
    }
    // 叶层每 64 个块共用一个字，余下的块也要占一个字。
    total += (blocks+63) / 64;
    // 各层从根到叶连续存放，查找和回溯共用这片内存。
    mask = new uint64_t[total];
    // 容量和初始空闲数都只计算真实数据块，排除补齐位。
    size = free = blocks;
    // 尾字恰好装满时比较全部 64 位，否则只要求有效低位全部置一。
    last_one_mask = (blocks % 64) == 0
        ? UINT64_MAX
        : (((uint64_t)1 << (blocks % 64)) - 1);
    // 同时初始化各层索引和叶层，尚未登记任何已用块。
    for (uint64_t i = 0; i < total; i++)
    {
        // 叶位为零表示未占用，上层位为零允许查找继续向下。
        mask[i] = 0;
    }
}

// 分配器销毁时一并回收所有层的内存。
allocator_t::~allocator_t()
{
    // 与构造时分配的整段字数组配对释放。
    delete[] mask;
}

// 直接读取指定数据块的叶位，无须沿满载标记逐层选路。
bool allocator_t::get(uint64_t addr)
{
    // 调用者传入的是从零开始的块号，不能读取容量之外的补齐位。
    if (addr >= size)
    {
        // 越界也返回假，调用者不能仅凭假值认定块号有效。
        return false;
    }
    // 用当前层宽度和起始字下标重建构造时的布局。
    uint64_t p2 = 1, offset = 0;
    // 逐层跳过不能直接覆盖全部块号的索引层。
    while (p2 * 64 < size)
    {
        // 累加跳过的字数，最终得到叶层首字位置。
        offset += p2;
        // 下一层的理论宽度是本层的 64 倍。
        p2 = p2 * 64;
    }
    // 块号的高位选叶字，低六位选字内的占用标记。
    return ((mask[offset + addr/64] >> (addr % 64)) & 1);
}

// 记录块的占用或释放，并把受影响的满载标记从叶层传回根层。
void allocator_t::set(uint64_t addr, bool value)
{
    // 仅允许修改真实数据块对应的位。
    if (addr >= size)
    {
        // 忽略越界请求，位图和空闲计数均保持原值。
        return;
    }
    // 保留层宽和起始偏移，写完叶位后还要反向定位父层。
    uint64_t p2 = 1, offset = 0;
    // 沿构造时的层宽向下找到逐块记账的叶层。
    while (p2 * 64 < size)
    {
        // 越过本层全部索引字。
        offset += p2;
        // 展开到下一层，直到每个数据块都有独立的位。
        p2 = p2 * 64;
    }
    // 首轮使用块号，之后改用下层字在本层对应的位号。
    uint64_t cur_addr = addr;
    // 只有首轮修改叶位，后续索引变化不能重复计算块数。
    bool is_last = true;
    // 把占用请求转换为一、释放请求转换为零，便于与原位比较。
    uint64_t value64 = value ? 1 : 0;
    // 逐层更新，直到父层无需变化或已经处理根字。
    while (1)
    {
        // 将层内位号换算为整片位图中的字下标。
        uint64_t last = offset + cur_addr/64;
        // 取该字内需要更新的位，最低位对应本组第一个成员。
        uint64_t bit = cur_addr % 64;
        // 仅在目标位发生变化时改账或继续向父层传播。
        if (((mask[last] >> bit) & 1) != value64)
        {
            // 上层只描述下层是否已满，不能当成额外的数据块。
            if (is_last)
            {
                // 新占一块扣减一个空闲名额，真正释放时再归还。
                free += value ? -1 : 1;
            }
            // 占用块或标记下层已满时，先检查本字是否也随之填满。
            if (value)
            {
                // 只置目标位，保留同字内其他块或子树的状态。
                mask[last] = mask[last] | ((uint64_t)1 << bit);
                // 索引字和完整叶字要求全一，残缺的尾叶只比较有效位。
                if (mask[last] != (!is_last || cur_addr/64 < size/64
                    ? UINT64_MAX : last_one_mask))
                {
                    // 本字仍未达到满载条件，父层对应位无需置一。
                    break;
                }
            }
            // 释放一个成员就足以让包含它的字不再满载。
            else
            {
                // 清掉目标位，使后续查找能够重新进入这片范围。
                mask[last] = mask[last] & ~((uint64_t)1 << bit);
            }
            // 从下一轮起只维护索引位，不再改动空闲块总数。
            is_last = false;
            // 根层宽度为一，只有更深的层才存在父索引。
            if (p2 > 1)
            {
                // 先还原父层宽度，用它计算向前回退的字数。
                p2 = p2 / 64;
                // 父层紧邻当前层之前，减去其宽度即为父层起点。
                offset -= p2;
                // 本层每 64 位归并为父层的一位，记录整个字是否已满。
                cur_addr /= 64;
            }
            else
            {
                // 根字已更新，整条索引路径维护完毕。
                break;
            }
        }
        else
        {
            // 重复设置叶位或遇到已有正确标记的祖先时停止回溯。
            break;
        }
    }
}

// 从根层按低位优先查找空闲块，返回候选块号但不占用它。
uint64_t allocator_t::find_free()
{
    // 从根字开始，addr 在下降途中表示当前层内的字下标。
    uint64_t p2 = 1, offset = 0, addr = 0, f, i;
    // 每轮选出一个零位，最后一轮将叶字下标展开成数据块号。
    while (p2 < size)
    {
        // 尾部索引可能指向未实际分配的叶字，读取前先检查数组边界。
        if (offset+addr >= total)
        {
            // 已经越过实际叶层，剩余索引无法提供有效块。
            return UINT64_MAX;
        }
        // 取出当前路径对应的字，在其中选择最靠前的可用位置。
        uint64_t m = mask[offset + addr];
        // 从最低位起逐位移动掩码，最多检查一个字的 64 个成员。
        for (i = 0, f = 1; i < 64; i++, f <<= 1)
        {
            // 零位在索引层指向未标满的子树，在叶层指向未占用的块。
            if (!(m & f))
            {
                // 保留首个零位的编号，下一步用它扩展查找地址。
                break;
            }
        }
        // 扫完整个字仍未找到零位，当前范围已满。
        if (i == 64)
        {
            // No space
            // 用专门的失败值区分无空间和合法的第零块。
            return UINT64_MAX;
        }
        // 在已有地址末尾追加本轮选出的六位编号。
        addr = (addr * 64) | i;
        // 跨过当前层，准备按新地址访问下一层。
        offset += p2;
        // 更新层宽，使循环能在叶位已经选出后结束。
        p2 = p2 * 64;
    }
    // A full single-level mask (size < 64) still has zero bits past the end
    // 尾字未使用的高位也可能为零，只有容量内的块号才可交给写路径。
    return addr < size ? addr : UINT64_MAX;
}

// 供等待空间的写路径查询当前还有多少整块可用。
uint64_t allocator_t::get_free_count()
{
    // 直接读取叶位变更时维护的计数，无须重新扫描位图。
    return free;
}

// FIXME: Move to utils?
// 将写入区间换算成粒度位，在调用者的位图中标记有效数据。
void bitmap_set(void *bitmap, uint64_t start, uint64_t len, uint64_t bitmap_granularity)
{
    // 从起点连续覆盖 32 个粒度时，可以一次写满前四个字节。
    if (start == 0 && len == 32*bitmap_granularity)
        // 这 32 位全部属于本次范围，无须保留旧位。
        *((uint32_t*)bitmap) = UINT32_MAX;
    // 从零开始恰好覆盖 64 个粒度时采用八字节写入。
    else if (start == 0 && len == 64*bitmap_granularity)
        // 一次标记全部 64 个有效粒度。
        *((uint64_t*)bitmap) = UINT64_MAX;
    else
    {
        // 将字节起点向下取整到包含它的粒度。
        uint64_t bit_start = start / bitmap_granularity;
        // 将字节终点向上取整，得到不包含在内的结束位号。
        uint64_t bit_end = ((start + len) + bitmap_granularity - 1) / bitmap_granularity;
        // 从首位向结束位推进，完整字节批量置位，边缘逐位保留邻居。
        while (bit_start < bit_end)
        {
            // 当前位置对齐到字节且剩余至少八位时才可覆盖整个字节。
            if (!(bit_start & 7) && bit_end >= bit_start+8)
            {
                // 这八个粒度都在写入范围内，直接全部置一。
                ((uint8_t*)bitmap)[bit_start / 8] = UINT8_MAX;
                // 跳过刚刚标记的八个粒度。
                bit_start += 8;
            }
            else
            {
                // 首尾不足一字节时只置当前位，保留范围外已有标记。
                ((uint8_t*)bitmap)[bit_start / 8] |= 1 << (bit_start % 8);
                // 继续检查下一位是否已可按完整字节处理。
                bit_start++;
            }
        }
    }
}

// 从已有位图中移除指定范围的有效标记，供刷写路径重算部分校验块。
void bitmap_clear(void *bitmap, uint64_t start, uint64_t len, uint64_t bitmap_granularity)
{
    // 清除范围恰为起始的 32 个粒度时，直接覆盖首个 32 位字。
    if (start == 0 && len == 32*bitmap_granularity)
        // 清空前四个字节，后续位图保持不变。
        *((uint32_t*)bitmap) = 0;
    // 起点为零且要清除 64 个粒度时可一次清空八字节。
    else if (start == 0 && len == 64*bitmap_granularity)
        // 将前 64 个粒度全部标为无效。
        *((uint64_t*)bitmap) = 0;
    else
    {
        // 根据每位代表的字节数确定首个待清除的粒度。
        uint64_t bit_start = start / bitmap_granularity;
        // 终点落在粒度内部时也纳入该粒度，结束位本身不处理。
        uint64_t bit_end = ((start + len) + bitmap_granularity - 1) / bitmap_granularity;
        // 逐段清除目标位，直到游标到达右边界。
        while (bit_start < bit_end)
        {
            // 只有完整落在区间内的对齐字节才可以整体清零。
            if (!(bit_start & 7) && bit_end >= bit_start+8)
            {
                // 同时撤销这八个粒度的有效标记。
                ((uint8_t*)bitmap)[bit_start / 8] = 0;
                // 从下一字节的首位继续处理。
                bit_start += 8;
            }
            else
            {
                // 用仅目标位为零的掩码保留同一字节内的其他有效数据。
                ((uint8_t*)bitmap)[bit_start / 8] &= (0xFF ^ (1 << (bit_start % 8)));
                // 边界部分每次只消耗一个粒度。
                bit_start++;
            }
        }
    }
}

// 判断待覆盖的字节区间内是否已有任一有效粒度。
bool bitmap_check(void *bitmap, uint64_t start, uint64_t len, uint64_t bitmap_granularity)
{
    // 尚未发现置位的粒度，空的位区间也沿用此结果。
    bool r = false;
    // 查询恰好覆盖开头 32 位时，整个字都在检查范围内。
    if (start == 0 && len == 32*bitmap_granularity)
        // 任一位为一即可确认与已有数据重叠。
        r = !!*((uint32_t*)bitmap);
    // 查询起始的 64 个粒度时可直接检查首个 64 位字。
    else if (start == 0 && len == 64*bitmap_granularity)
        // 将整字是否非零转换为重叠判断。
        r = !!*((uint64_t*)bitmap);
    else
    {
        // 用字节偏移定位第一个可能重叠的粒度。
        uint64_t bit_start = start / bitmap_granularity;
        // 右端向上取整，避免漏查末尾只覆盖一部分的粒度。
        uint64_t bit_end = ((start + len) + bitmap_granularity - 1) / bitmap_granularity;
        // 游标遍历整个范围，发现有效位后逻辑或会短路后续位图读取。
        while (bit_start < bit_end)
        {
            // 对齐且剩余范围足够时，八个粒度可以一起判断。
            if (!(bit_start & 7) && bit_end >= bit_start+8)
            {
                // 当前字节非零即有重叠，并保留此前已经命中的结果。
                r = r || !!((uint8_t*)bitmap)[bit_start / 8];
                // 整字节检查后越过八位。
                bit_start += 8;
            }
            else
            {
                // 边缘单独测试目标位，避免把范围外的有效位算入结果。
                r = r || (((uint8_t*)bitmap)[bit_start / 8] & (1 << (bit_start % 8)));
                // 将查询起点推进到下一个粒度。
                bit_start++;
            }
        }
    }
    // 调用者据此决定是否进入已有数据的覆盖处理流程。
    return r;
}

// 将另一份位图的有效范围原地并入结果，保留两边任一方已有的标记。
void mem_or(void *res, const void *r2, size_t len)
{
    // len 是位图自身的字节数，每轮合并相同位置的八个位。
    for (size_t i = 0; i < len; i++)
    {
        // Hope the compiler vectorizes this
        // 刷写时把旧数据仍有效的粒度补入新写已经标记的位图。
        ((uint8_t*)res)[i] = ((uint8_t*)res)[i] | ((uint8_t*)r2)[i];
    }
}
