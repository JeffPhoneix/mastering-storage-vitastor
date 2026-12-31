// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#pragma once

#include <stdint.h>

#pragma GCC visibility push(default)

// Hierarchical bitmap allocator
// 用叶位记录数据块占用情况，用上层满载标记跳过已无空位的范围。
class allocator_t
{
    // 包含全部索引层和叶层的 64 位字总数，也是访问数组的上界。
    uint64_t total;
    // 有效数据块总数，合法块号从零到 size 减一。
    uint64_t size;
    // 当前未占用的整块数量，仅在叶位实际翻转时变化。
    uint64_t free;
    // 最后一个叶字的有效位掩码，用于判断尾部真实块是否全部占满。
    uint64_t last_one_mask;
    // 分配器拥有的连续字数组，按根层到叶层排列。
    uint64_t *mask;
public:
    // 按块数创建全空闲的分配器，块数须大于一且小于 2^31。
    allocator_t(uint64_t blocks);
    // 释放内存位图，不对数据设备发起回收操作。
    ~allocator_t();
    // 查询块号是否已占用，越界块号也返回假。
    bool get(uint64_t addr);
    // 真表示占用，假表示释放，越界或重复设置不会改变空闲数。
    void set(uint64_t addr, bool value);
    // 返回最靠前的空闲块号或 UINT64_MAX，调用者仍须另行标记占用。
    uint64_t find_free();
    // 返回尚可分配的块数，供等待空间的操作判断能否继续。
    uint64_t get_free_count();
};

// 按字节起点、长度和每位代表的字节数，在调用者提供的位图中置位。
void bitmap_set(void *bitmap, uint64_t start, uint64_t len, uint64_t bitmap_granularity);
// 清除字节区间对应的粒度位，区间边界按粒度向外取整。
void bitmap_clear(void *bitmap, uint64_t start, uint64_t len, uint64_t bitmap_granularity);
// 检查指定字节区间对应的位，只要其中一位为一就返回真。
bool bitmap_check(void *bitmap, uint64_t start, uint64_t len, uint64_t bitmap_granularity);
// 将 r2 的前 len 个字节按位或入 res，结果直接保存在 res 中。
void mem_or(void *res, const void *r2, size_t len);

#pragma GCC visibility pop
