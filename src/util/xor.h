// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#pragma once

#include <stdint.h>

// 将两段等长数据逐字节异或到目标区，供缺失条带重建和校验条带计算复用。
inline void memxor(const void *r1, const void *r2, void *res, unsigned int len)
{
    // 三个缓冲区共用同一个字节偏移，起始范围由条带调用方事先对齐。
    unsigned int i;
    // 只遍历本次传入的 len 个字节，长度为零时不访问任何缓冲区。
    for (i = 0; i < len; ++i)
    {
        // 先读取两侧同一位置再写回，允许把已有校验结果作为同址输入继续累积。
        ((uint8_t*)res)[i] = ((uint8_t*)r1)[i] ^ ((uint8_t*)r2)[i];
    }
}
