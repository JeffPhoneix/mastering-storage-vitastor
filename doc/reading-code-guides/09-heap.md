# 09　所有计数都清零后，还有什么要等？

[上一篇](08-engine.md) · [目录](README.md) · [下一篇](10-journal.md)

[交接依据](architecture.md#arrows)　/　[S Blockstore 详图](images/role-S.svg)　/　[S2 并列实现](architecture.md#layer-s2)　｜　相关角色　[事件循环](architecture.md#role-l)

[![Vitastor 系统定位 · Blockstore](images/loc-09.svg)](images/loc-09.svg)

本地写入要管理设备队列深度、元数据和同步依赖。以稳定写为例，前一笔同步可能已经接管了这批写的刷盘责任，此时新进来的同步请求看到的是一组已经清零的待处理计数。

[![S2 并列实现 · fsyncs_inflight 是否归零](images/09.svg)](images/09.svg)

没有新脏写只说明当前没有待发工作。上一批可能已取走全部脏写并提交同步，设备却还没报告完成。这里的返回值是内部调度信号。

从[识别新请求和恢复执行](../../src/blockstore/blockstore_write.cpp#L165)进入。关键判断见[区分脏计数与在途同步](../../src/blockstore/blockstore_sync.cpp#L176)。

## 1　识别新请求和恢复执行

**[识别新请求和恢复执行 · blockstore_write.cpp L165–177](../../src/blockstore/blockstore_write.cpp#L165)**

<a href="../../src/blockstore/blockstore_write.cpp#L165">

```cpp
int blockstore_impl_t::dequeue_write(blockstore_op_t *op)
{
    // 已启动的请求先沿原状态恢复，避免重复分配空间或再次占用写深度。
    if (PRIV(op)->op_state)
    {
        // 即使深度已满，也要让在途请求完成并归还名额。
        return continue_write(op);
    }
    // 新请求达到并发写上限时留在队列中，等已有请求结束。
    if (write_iodepth >= max_write_iodepth)
    {
        return 0;
    }
```

</a>

已经记录 op_state 的请求先回到 continue_write。新请求才检查写入深度上限。队列饱和时返回 0 表示留待后续处理，调用者不能把它理解成写入成功了 0 字节。

## 2　区分脏计数与在途同步

**[区分脏计数与在途同步 · blockstore_sync.cpp L176–194](../../src/blockstore/blockstore_sync.cpp#L176)**

<a href="../../src/blockstore/blockstore_sync.cpp#L176">

```cpp
if (!has_unsynced())
{
    // 全局在途数覆盖其他请求已接管、因而不再计入未同步写次数的写入。
    if (fsyncs_inflight > 0)
    {
        // Counters were already zeroed by the previous sync/stabilize, but its
        // fsync is still in flight and our writes may be inside it. Completing
        // now would falsely promise durability - wait for the fsync to finish
        // and re-check. The fsync completion callback wakes the loop up
        // 等任一同步完成回调唤醒后重新判断，当前请求尚无自己的在途项。
        return 0;
    }
    // Nothing is unsynced and no fsync is in flight - we can return immediately
    // because sync only syncs previous writes
    // 没有在途同步时，清除因禁用对应同步而保留下来的写入计数。
    unsynced_data_write_count = unsynced_buffer_write_count = unsynced_meta_write_count = 0;
    // 不必为尚未完成的写额外等待，外层可以立即应答。
    return 2;
}
```

</a>

没有待同步数据时再检查 fsyncs_inflight。前一次同步可能已经把计数转移走，却尚未完成。等待者依赖完成回调重新唤醒循环，只有两个条件都满足才走立即结束分支。

**换一个条件推演**　让前一个同步批次接走所有脏写，但保留一次设备同步在途。此时新请求看不到未同步数据，仍然不能立即完成。比较最后一条完成事件到来前后的返回值。

对照[识别新请求和恢复执行](../../src/blockstore/blockstore_write.cpp#L165)，再回到[S2 并列实现](architecture.md#layer-s2)。

## 回到调用现场

没有新增脏写，但上一笔 fsync 仍在设备上执行，此时能回成功吗？

需要等它完成后重新检查。否则上层可能在设备确认之前就把这批对象版本当成已经持久化。

## 本章源码

- **047-堆格式数据读取**　[blockstore_read.cpp](../../src/blockstore/blockstore_read.cpp#L9)
- **048-堆格式写入与覆盖**　[blockstore_write.cpp](../../src/blockstore/blockstore_write.cpp#L9)
- **049-堆格式同步和稳定版本**　[blockstore_stable.cpp](../../src/blockstore/blockstore_stable.cpp#L9) · [blockstore_sync.cpp](../../src/blockstore/blockstore_sync.cpp#L8)
- **050-堆格式刷盘与回收**　[blockstore_flush.cpp](../../src/blockstore/blockstore_flush.cpp#L14) · [blockstore_flush.h](../../src/blockstore/blockstore_flush.h#L5)

**关联阅读**　[11　为什么要在回调之前归还槽位？](11-loop.md)　·　[回到 Blockstore](architecture.md#role-s)

[上一篇](08-engine.md) · [目录](README.md) · [下一篇](10-journal.md)
