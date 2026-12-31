// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// Simple & stupid freelist memory allocator (allocates buffers within regions)

#pragma once

#include <stdint.h>
#include <map>
#include <set>
#include "dma_alloc.h"

// 一次注册覆盖一整块连续内存，切出的片段共用这份区域描述。
struct dma_region_t
{
    // 整区首址既是注册起点，也是计算区域内偏移的基准。
    void *buf = NULL;
    // 整区的实际字节数，用于判断相邻片段是否已合回完整区域。
    size_t len = 0;
    // 大页映射成功才置位，销毁时据此选择 munmap 或堆释放。
    bool mapped = false;
    // 后端注册整区后返回的句柄，在 RDMA 路径中指向 ibv_mr。
    void *handle = NULL;
};

// 描述地址索引中的一段内存，片段首址由索引键保存。
struct dma_frag_t
{
    // 指回所属注册区域，地址相邻的不同区域不能合并。
    dma_region_t *rgn = NULL;
    // 当前片段占用的字节数，切分时缩短，合并时增长。
    size_t len = 0;
    // 只有空闲邻居才可并入本次归还的片段。
    bool is_free = false;
};

// 空闲索引单独保存长度和首址，供分配时按容量挑选片段。
struct dma_free_t
{
    // 空闲片段的字节数，也是查找足够大空间时的首要排序键。
    size_t len = 0;
    // 首址区分同长度的空闲片段，并用于回查完整片段记录。
    void *buf = NULL;
};

// 为按需查找和从大到小回收提供同一套空闲项顺序。
inline bool operator < (const dma_free_t &a, const dma_free_t &b)
{
    // 长度相同时按地址排序，避免集合把两块等长内存当成同一项。
    return a.len < b.len || a.len == b.len && a.buf < b.buf;
}

// 基类维护区域和片段的分配状态，整区的设备注册交给派生类。
class dma_allocator_t: public dma_allocator_i
{
protected:
    // 构造时读取系统页大小，普通堆分配按这个字节边界对齐。
    size_t page_size = 4096;
    // 新区域按此字节粒度扩展，大请求可一次分配多个粒度。
    size_t region_size = 1048576;
    // 完全闲置区域的字节总数超过此值时尝试回收。
    size_t max_unused = 500*1048576;
    // 切分前将请求长度向上取整到这个字节边界。
    size_t alignment = 1;
    // 区域粒度和片段对齐条件允许时，扩容先尝试大页映射。
    bool try_hugepages = false;

    // 跟踪仍由分配器持有的整区，包括没有任何空闲片段的区域。
    std::set<dma_region_t*> regions;
    // 按首址排列全部片段，归还时找邻居，查句柄时找覆盖指定地址的片段。
    std::map<void*, dma_frag_t> frags;
    // 按长度再按地址排列空闲片段，切分和合并时需要同步维护长度键。
    std::set<dma_free_t> freelist;
    // 只累计整区都空闲的字节数，仍有在用片段的区域不计入。
    size_t freebuffers = 0;

    // 给新区域注册从 buf 起的 len 字节，返回供区内片段共享的句柄。
    virtual void* reg_mr(void* buf, size_t len) = 0;
    // 在释放区域内存前撤销对应句柄的设备注册。
    virtual void dereg_mr(void* buf, size_t len, void* handle) = 0;
    // 销毁完全空闲的区域，片段和空闲索引由调用者移除。
    void destroy_region(dma_region_t *rgn);
    // 从大到小回收整区，强制清理遇到只空闲了一部分的区域会终止进程。
    void free_unused_buffers(size_t max_unused, bool force);
public:
    // 以字节指定区域增长粒度、整区闲置额度和片段对齐要求。
    dma_allocator_t(size_t region_size, size_t max_unused, size_t alignment);
    // 派生类须先完成注销与回收，基类析构时检查剩余记录。
    virtual ~dma_allocator_t();
    // 优先复用足够大的空闲片段，找不到时才分配并注册新区域。
    void *alloc(size_t size, void **handle = NULL, size_t *offset = NULL) override;
    // 根据归还首址合并同区的连续空闲片段，必要时回收整区。
    void free(void *buf) override;
    // 从地址索引定位所属区域，查不到覆盖该地址的片段时终止进程。
    void *get_handle(void *buf, size_t *offset = NULL) override;
};
