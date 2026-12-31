[上一篇](09-heap.md) · [目录](README.md) · [下一篇](11-loop.md)

# 10　旧格式如何决定哪个版本可以读？

旧格式把已经整理的数据和日志中的更新分开管理。恢复时需要找出有效日志边界。运行时读请求既要遵守目标版本，也要识别删除记录，不能看到更老的干净副本就把它当作最新值。

![单机存储中的旧格式如何决定哪个版本可以读](images/10.svg)

图中从「回放日志」开始，沿箭头追到「限制回滚」。下面按真实分支核对交接条件。

## 1　筛选可用脏记录

**[筛选可用脏记录 · read.cpp L659–678](../../src/blockstore/v1/read.cpp#L659)**

<a href="../../src/blockstore/v1/read.cpp#L659">

```cpp
while (dirty_it->first.oid == read_op->oid)
{
    dirty_entry& dirty = dirty_it->second;
    // 排除尚在提交及更早阶段的记录，并限制版本不超过请求上限，无须等到稳定。
    bool version_ok = !IS_IN_FLIGHT(dirty.state) && read_op->version >= dirty_it->first.version;
    // 不可见的记录既不决定返回版本，也不占据请求区间。
    if (version_ok)
    {
        // 可见删除截断旧数据的可见性，不能再回退到清洁版本。
        if (IS_DELETE(dirty.state))
        {
            // 到达删除记录时应当尚未选中更近的有效版本。
            assert(!result_version);
            // 删除按对象不存在答复，返回版本清零。
            read_op->version = 0;
            read_op->retval = -ENOENT;
            // 删除分支直接完成读请求，不等待日志回收。
            FINISH_OP(read_op);
            return 2;
        }
```

</a>

在途版本先排除，超出目标版本的记录也不能取用。可见的删除记录将结果设为 ENOENT 并完成操作。继续向旧数据寻找字节会让已经删除的对象重新出现。

## 2　回滚前区分等待和拒绝

**[回滚前区分等待和拒绝 · rollback.cpp L50–73](../../src/blockstore/v1/rollback.cpp#L50)**

<a href="../../src/blockstore/v1/rollback.cpp#L50">

```cpp
if (IS_IN_FLIGHT(dirty_it->second.state))
{
    // Object write is still in progress. Wait until the write request completes
    // 暂缓整个对象的回滚，待写入推进后重新检查版本链。
    return STAB_SPLIT_WAIT;
}
// 稳定版本构成回滚边界，需区分对象已删除和仍有稳定数据两种情况。
else if (IS_STABLE(dirty_it->second.state))
{
    // LIST shows a stable delete as no version, so stop at it like mark_rolled_back() does
    // 稳定删除本身保留，停止向前检查，仍可为其上的版本记录回滚。
    if (IS_DELETE(dirty_it->second.state))
        break;
    // Can't jump back over a stable version
    // 目标低于稳定数据版本，交给拆分器恢复暂存的待同步写并报错。
    return -EBUSY;
}
// 已写完但未同步的版本需先完成同步，才能在其后追加回滚记录。
else if (!IS_SYNCED(dirty_it->second.state))
{
    // Sync the object
    // 拆分器提取高于目标的待同步写，已由其他同步接管的写则等待重查。
    return STAB_SPLIT_SYNC;
}
```

</a>

尚在写入时等待，未同步时申请同步。已经稳定的普通版本是不能越过的边界。这些返回值决定调用者要等待另一次事件、补做同步，还是把请求作为错误结束。

## 回到调用现场

遇到稳定删除时是否应当像稳定普通写一样返回 EBUSY？

代码对稳定删除单独 break。它和列表里看不到该版本的语义一致。稳定普通写则阻止向前跨越。

## 本章源码

- **051-旧格式启动与日志重放**　[init.cpp](../../src/blockstore/v1/init.cpp#L11) · [init.h](../../src/blockstore/v1/init.h#L7)
- **052-旧格式队列和运行状态**　[impl.cpp](../../src/blockstore/v1/impl.cpp#L10) · [impl.h](../../src/blockstore/v1/impl.h#L43) · [internal.h](../../src/blockstore/v1/internal.h#L9) · [open.cpp](../../src/blockstore/v1/open.cpp#L10)
- **053-旧格式日志布局**　[journal.cpp](../../src/blockstore/v1/journal.cpp#L10) · [journal.h](../../src/blockstore/v1/journal.h#L7)
- **054-旧格式读路径**　[read.cpp](../../src/blockstore/v1/read.cpp#L11)
- **055-旧格式写路径**　[write.cpp](../../src/blockstore/v1/write.cpp#L25)
- **056-旧格式同步与稳定化**　[sync.cpp](../../src/blockstore/v1/sync.cpp#L10) · [stable.cpp](../../src/blockstore/v1/stable.cpp#L48)
- **057-旧格式回滚**　[rollback.cpp](../../src/blockstore/v1/rollback.cpp#L10)
- **058-旧格式刷盘**　[flush.cpp](../../src/blockstore/v1/flush.cpp#L10) · [flush.h](../../src/blockstore/v1/flush.h#L5)

[上一篇](09-heap.md) · [目录](README.md) · [下一篇](11-loop.md)
