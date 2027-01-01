# 11　为什么要在回调之前归还槽位？

[上一篇](10-journal.md) · [目录](README.md) · [下一篇](12-images.md)

[交接依据](architecture.md#arrows)　/　[L 事件循环 详图](images/role-L.svg)　/　[L1 事件消费](architecture.md#layer-l1)　｜　相关角色　[Messenger](architecture.md#role-n)

[![Vitastor 系统定位 · 事件循环](images/loc-11.svg)](images/loc-11.svg)

网络和磁盘都会把后续工作交给事件循环。考虑一个极端情况，所有槽位都已占满，而当前回调要立刻提交下一次读。归还顺序此时决定新操作能否排入队列。

[![L1 事件消费 · 本条是否带 IORING_CQE_F_MORE](images/11.svg)](images/11.svg)

完成事件带回的 user_data 指向可复用槽位。先判断这是否是最后一次通知，再判断回调能否移出。回调里可能立即申请同一个槽。

从[同一请求还会再次通知](../../src/util/ringloop.cpp#L169)进入。对照[把最后一次回调移到局部对象](../../src/util/ringloop.cpp#L196)。

## 1　同一请求还会再次通知

**[同一请求还会再次通知 · ringloop.cpp L169–188](../../src/util/ringloop.cpp#L169)**

<a href="../../src/util/ringloop.cpp#L169">

```cpp
struct ring_data_t *d = (struct ring_data_t*)cqe->user_data;
// MORE 表明本次结果之后还有通知，原上下文暂时不能复用。
if (cqe->flags & IORING_CQE_F_MORE)
{
    // There will be a second notification
    // 下标仍由当前请求独占，先解锁再允许业务回调申请其他槽位。
    if (mt)
        mu.unlock();
    // 将本次完成结果交给发送等业务路径判断进度。
    d->res = cqe->res;
    // 回调据此保留仍需等后续通知的缓冲区和连接引用。
    d->more = true;
    // 有接收方时直接使用仍在池中占用的上下文。
    if (d->callback)
        d->callback(d);
    // 本次回调结束后才标记已有前次通知，供下一次回调区分阶段。
    d->prev = true;
    // MORE 只描述刚分发的完成项，下次按新的 CQE 重新判断。
    d->more = false;
}
```

</a>

带 MORE 时保留原始上下文，把本次结果交给回调，再记录已经收到过前序通知。结合第 4 章观察发送引用，第一次通知不足以释放全部资源。

**换一个条件推演**　假设回调会立即提交下一次 I/O。末次通知先摘走旧回调，可避免复用同一槽后覆盖它。多次通知中途仍需用原 user_data，提前归还会让后续结果找错对象。

对照[把最后一次回调移到局部对象](../../src/util/ringloop.cpp#L196)，再回到[L1 事件消费](architecture.md#layer-l1)。

## 2　把最后一次回调移到局部对象

**[把最后一次回调移到局部对象 · ringloop.cpp L196–216](../../src/util/ringloop.cpp#L196)**

<a href="../../src/util/ringloop.cpp#L196">

```cpp
    struct ring_data_t dl;
    // 复制单段缓冲区描述，底层数据仍由业务方管理。
    dl.iov = d->iov;
    // 末次结果直接取自当前 CQE，可能与前次发送结果不同。
    dl.res = cqe->res;
    // 通知接收方这次之后不再等待该请求的完成项。
    dl.more = false;
    // 保留是否已有通知的信息，让零拷贝发送方识别释放阶段。
    dl.prev = d->prev;
    // 移出回调及其捕获对象，池中上下文不再持有旧回调。
    dl.callback.swap(d->callback);
    // 清除跨通知标志，下一位使用者从首次完成状态开始。
    d->prev = d->more = false;
    // 在通知业务前归还下标，使 epoll 回调有机会立即续挂监听。
    free_ring_data.push_back(d - ring_datas.data());
    // 释放与领用方共用的锁，回调内再次 get_sqe 不会自锁。
    if (mt)
        mu.unlock();
    // 同步调用移出的回调，接收方不能在返回后保留这个栈地址。
    dl.callback(&dl);
}
```

</a>

终结分支把回调和必要数据转入局部对象，归还原槽位，再解锁并调用回调。回调可以立即申请新槽位。局部对象的地址只在本次调用期间有效，跨异步边界需另行保存所需数据。

## 回到调用现场

如果每次完成都先释放原槽位，会破坏哪种操作？

带 MORE 的完成项仍可能有下一次通知。释放并复用槽位会把后来的通知交给错误的上下文。

## 本章源码

- **059-异步事件和定时器**　[ringloop.cpp](../../src/util/ringloop.cpp#L14) · [ringloop.h](../../src/util/ringloop.h#L22) · [epoll_manager.cpp](../../src/util/epoll_manager.cpp#L13) · [epoll_manager.h](../../src/util/epoll_manager.h#L12) · [timerfd_manager.cpp](../../src/util/timerfd_manager.cpp#L17) · [timerfd_manager.h](../../src/util/timerfd_manager.h#L11)
- **060-设备与空间分配**　[allocator.cpp](../../src/util/allocator.cpp#L11) · [allocator.h](../../src/util/allocator.h#L12) · [disk_util.cpp](../../src/util/disk_util.cpp#L16) · [disk_util.h](../../src/util/disk_util.h#L10)
- **061-注册内存与对齐分配**　[dma_alloc.h](../../src/util/dma_alloc.h#L11) · [dma_alloc_impl.cpp](../../src/util/dma_alloc_impl.cpp#L18) · [dma_alloc_impl.h](../../src/util/dma_alloc_impl.h#L14) · [rdma_alloc.cpp](../../src/util/rdma_alloc.cpp#L13) · [rdma_alloc.h](../../src/util/rdma_alloc.h#L11) · [malloc_or_die.h](../../src/util/malloc_or_die.h#L22)
- **062-网络地址与TLS接入**　[addr_util.cpp](../../src/util/addr_util.cpp#L16) · [addr_util.h](../../src/util/addr_util.h#L9) · [openssl_util.cpp](../../src/util/openssl_util.cpp#L10) · [openssl_util.h](../../src/util/openssl_util.h#L11)
- **063-配置与数值单位**　[str_util.cpp](../../src/util/str_util.cpp#L16) · [str_util.h](../../src/util/str_util.h#L14) · [json_util.cpp](../../src/util/json_util.cpp#L8) · [json_util.h](../../src/util/json_util.h#L14)
- **064-条带与校验支撑**　[small_vector.h](../../src/util/small_vector.h#L14) · [xor.h](../../src/util/xor.h#L9) · [crc32c.h](../../src/util/crc32c.h#L17) · [xxhash.h](../../src/util/xxhash.h#L38)

**关联阅读**　[04　发送完成后，缓冲区归谁？](04-transport.md)　·　[回到 事件循环](architecture.md#role-l)

[上一篇](10-journal.md) · [目录](README.md) · [下一篇](12-images.md)
