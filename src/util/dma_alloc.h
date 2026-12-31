// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// Simple & stupid freelist memory allocator (allocates buffers within regions)

#pragma once

#include <stdint.h>

// 让收发代码通过同一接口申请片段、查询注册信息并归还内存。
class dma_allocator_i
{
public:
    // 允许连接通过接口指针销毁分配器，由具体后端清理注册区域。
    virtual ~dma_allocator_i() = default;
    // 按字节申请片段，可分别取回所属区域的句柄和片段相对区域首址的字节偏移。
    virtual void *alloc(size_t size, void **handle = NULL, size_t *offset = NULL) = 0;
    // 等使用该片段的操作结束后，用申请时返回的首址归还。
    virtual void free(void *buf) = 0;
    // 传入片段内的地址即可查到区域句柄，也可取回该地址在区域内的字节偏移。
    virtual void *get_handle(void *buf, size_t *offset = NULL) = 0;
};
