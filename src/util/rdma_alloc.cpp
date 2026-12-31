// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// Simple & stupid RDMA-enabled memory allocator (allocates buffers within ibv_mr's)

#include <stdio.h>
#include <stdlib.h>
#include <infiniband/verbs.h>
#include "dma_alloc_impl.h"
#include "rdma_alloc.h"

// 将通用片段分配器接到 RDMA 注册接口，使同一区域内的收发片段共享访问键。
class rdma_allocator_t: public dma_allocator_t
{
protected:
    // 每次注册新区域时使用的权限掩码，NFS 连接传入本地写权限。
    int ibv_access = IBV_ACCESS_LOCAL_WRITE;
    // 借用连接提供的保护域，池中所有区域均在此域内注册。
    ibv_pd *pd = NULL;

    // 把基类取得的整块内存注册给设备，返回包含本地访问键的区域描述。
    void* reg_mr(void* buf, size_t len) override
    {
        // 从区域首址起注册 len 字节，使后续切出的片段可以使用同一个 lkey。
        ibv_mr *mr = ibv_reg_mr(pd, buf, len, ibv_access);
        // 注册失败时没有可交给收发描述符的访问键。
        if (!mr)
        {
            fprintf(stderr, "Failed to register RDMA memory region: %s\n", strerror(errno));
            // 直接退出进程，不将未注册的内存交回分配池。
            exit(1);
        }
        // 基类保存这份 ibv_mr，申请片段和查询地址时都可取回。
        return mr;
    }

    // 整区退出缓存时撤销共享注册，底层内存仍由基类负责释放。
    void dereg_mr(void* buf, size_t len, void* handle) override
    {
        // 注销只需注册时得到的句柄，此处未检查注销返回值。
        ibv_dereg_mr((ibv_mr*)handle);
    }

public:
    // 为连接保存注册所需的保护域与权限，等基类扩容时再注册内存。
    rdma_allocator_t(ibv_pd *pd, size_t region_size, size_t max_unused, int ibv_access):
        // 片段按 1 字节切分，整区仍由基类按系统页边界分配。
        dma_allocator_t(region_size, max_unused, 1)
    {
        // 后续新增的区域使用连接传入的保护域。
        this->pd = pd;
        // 以调用方指定的注册权限覆盖成员初值。
        this->ibv_access = ibv_access;
    }

    // 在派生类的注销实现仍可调用时清理缓存，再交给基类核对索引。
    ~rdma_allocator_t()
    {
        // 析构不保留闲置额度，遇到尚未合回整区的空闲片段会中止。
        free_unused_buffers(0, true);
    }
};

// 为连接设备状态创建可通过 DMA 接口管理的 RDMA 分配器。
dma_allocator_i *rdma_malloc_create(ibv_pd *pd, size_t region_size, size_t max_unused, int rdma_access)
{
    // 将注册参数和缓存预算交给具体实现，返回对象由调用方销毁。
    return new rdma_allocator_t(pd, region_size, max_unused, rdma_access);
}
