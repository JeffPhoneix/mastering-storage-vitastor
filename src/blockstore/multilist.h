// Variable-length O(1) disk space allocator
// Copyright (c) Vitaliy Filippov, 2025+
// License: VNPL-1.1 (see README.md for details)

#pragma once

#include <stdint.h>
#include <vector>

// 用首尾长度标记和分长度空闲链管理缓冲小写所需的连续空间。
struct multilist_alloc_t
{
    // count 是缓冲区总粒度数，maxn 是单次查询的最大粒度数兼空闲档数。
    const uint32_t count, maxn;
    // 段首存正长度、长段末格存负长度、内部为零，单格段只存正值 1。
    std::vector<int32_t> sizes;
    // 前驱和表头存位置加一，后继存位置加二，并以零表示占用、一表示空闲链尾。
    std::vector<uint32_t> nexts, prevs, heads;

    // 初始整区为空闲段，所有达到最大请求长度的段共用末档。
    multilist_alloc_t(uint32_t count, uint32_t maxn);
    // 查询一个粒度位置所属段是否空闲，不验证从该位置开始的整段请求。
    bool is_free(uint32_t pos);
    // 返回足够长的空闲段首下标，失败为 UINT32_MAX，成功后还需调用 use 领用。
    uint32_t find(uint32_t size);
    // 按段首摘下完整空闲段并保留首尾长度，供切分和合并复用。
    void use_full(uint32_t pos);
    // 从空闲段的指定位置切出非空范围，剩余跨度不足返回假，调用前须确认该段空闲。
    bool use(uint32_t pos, uint32_t size);
    // 合并左右相邻的空闲段，并把最终连续段头插到对应长度档。
    void do_free(uint32_t pos);
    // 由占用段首归还整个分配，长度取自段首记录。
    void free(uint32_t pos);
    void verify();
    void print();
};

// 每个元数据块只属于一个分配档，堆负责决定档位，索引维护块号双向链。
struct multilist_index_t
{
    // count 是可索引的元数据块数，max_used 是档位数量，合法档号从零开始。
    const uint32_t count, max_used;
    // 前后链接按块号索引，表头按档号索引，三者都用 UINT32_MAX 表示不存在。
    std::vector<uint32_t> nexts, prevs, heads;

    // used should be always < max_used
    // 把所有块按编号放进 init_used 指定的初始档，其余档保持为空。
    multilist_index_t(uint32_t count, uint32_t max_used, uint32_t init_used);
    // 只返回指定档的首块号，空档返回 UINT32_MAX，不自动跨档搜索。
    uint32_t find(uint32_t wanted_used);
    // 返回同档后继块号，选块方可据此逐个核对近满块的真实剩余容量。
    uint32_t next(uint32_t pos);
    // 调用者须给出块原属档和新档，档位不变时保留原链位置。
    void change(uint32_t pos, uint32_t old_used, uint32_t new_used);
    void print();
};
