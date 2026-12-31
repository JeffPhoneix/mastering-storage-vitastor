// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#pragma once

#include "cli.h"
#include <algorithm>

// 将数字、分隔文本或数组解析为编号列表，调用方按用途自行去重。
std::vector<uint64_t> parse_uint64_list(json11::Json val);

// 原地排序并合并重复项，供修复对象列表和查询节点列表共用。
template<class T> void remove_duplicates(std::vector<T> & ret)
{
    // 空列表没有可作为首个保留项的元素，直接保持为空。
    if (!ret.size())
        return;
    // 让相同项相邻，修复对象按 inode 和已清除角色位的条带偏移排序。
    std::sort(ret.begin(), ret.end());
    // 首项已保留，j 始终指向去重后最后一个有效元素。
    int j = 0;
    // 从第二项开始扫描，逐步把不同的元素紧凑地放到向量前部。
    for (int i = 1; i < ret.size(); i++)
    {
        // 与最后保留项相同就跳过，避免重复派发同一对象或节点。
        if (ret[i] != ret[j])
            // 只在遇到新值时推进写入位置并保存该值。
            ret[++j] = ret[i];
    }
    // 将最后一个有效下标换算成元素个数，截去压缩后多余的尾部。
    ret.resize(j+1);
}
