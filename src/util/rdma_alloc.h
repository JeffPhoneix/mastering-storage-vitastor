// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// RDMA variant of our stupid memory allocator (allocates buffers within ibv_mr's)

#pragma once

#include "dma_alloc.h"

// 工厂只需借用调用方持有的 RDMA 保护域指针，具体定义留给实现文件。
struct ibv_pd;

// 在指定保护域中创建分配器，按字节设置扩容粒度和闲置额度，并指定整区注册权限。
dma_allocator_i *rdma_malloc_create(ibv_pd *pd, size_t rdma_alloc_size, size_t rdma_max_unused, int rdma_access);
