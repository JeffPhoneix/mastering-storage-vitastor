// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#pragma once

#include <malloc.h>
#include <stdlib.h>

// Memory allocation alignment (page size is usually optimal)
#ifndef MEM_ALIGNMENT
#define MEM_ALIGNMENT 4096
#endif

#pragma GCC visibility push(default)

// Memory allocation alignment (page size is usually optimal)
#ifndef MEM_ALIGNMENT
#define MEM_ALIGNMENT 4096
#endif

// 申请指定字节边界对齐的堆内存，供需要页对齐首址的区域分配使用。
inline void* memalign_or_die(size_t alignment, size_t size)
{
    // alignment 指定首址对齐字节数，size 指定实际申请的字节数。
    void *buf = memalign(alignment, size);
    // 空指针表示没有取得满足要求的内存，不能继续注册该区域。
    if (!buf)
    {
        printf("Failed to allocate %zu bytes\n", size);
        // 以失败状态退出，调用方不会收到需要自行处理的空指针。
        exit(1);
    }
    // 返回对齐后的堆地址，用完后可直接交给全局 free。
    return buf;
}

// 申请无需额外对齐的堆缓冲区，内容由调用方在使用前填充。
inline void* malloc_or_die(size_t size)
{
    // 按请求字节数分配原始存储，接收缓冲区还需由连接另行注册。
    void *buf = malloc(size);
    // 底层返回空指针时不再进入调用方的初始化路径。
    if (!buf)
    {
        printf("Failed to allocate %zu bytes\n", size);
        // 分配失败直接结束进程，外层没有重试分支。
        exit(1);
    }
    // 将未清零的缓冲区交给调用方持有和释放。
    return buf;
}

// 将已有堆块调整到新的总字节数，调用方须用返回地址更新原指针。
inline void* realloc_or_die(void *ptr, size_t size)
{
    // 原指针可为空，扩容时底层可能搬移已有内容，新增空间不会自动清零。
    void *buf = realloc(ptr, size);
    // 任何空返回值都走失败路径，零长度请求也没有单独豁免。
    if (!buf)
    {
        printf("Failed to allocate %zu bytes\n", size);
        // 调整失败时退出进程，不向上层提供继续使用原块的恢复路径。
        exit(1);
    }
    // 返回调整后的基址，指向块内各部分的指针也应据此重新计算。
    return buf;
}

// 为需要从全零状态开始的操作上下文或数组分配内存。
inline void* calloc_or_die(size_t nmemb, size_t size)
{
    // 分别传入元素个数和每个元素的字节数，由 calloc 分配并清零。
    void *buf = calloc(nmemb, size);
    // 未取得清零存储时，调用方无法按初始状态进入处理流程。
    if (!buf)
    {
        printf("Failed to allocate %zu bytes\n", size * nmemb);
        // 失败时终止进程，不让调用方继续访问空的操作上下文。
        exit(1);
    }
    // 返回按字节清零的存储，首次进入的状态机可从零值状态开始。
    return buf;
}

#pragma GCC visibility pop
