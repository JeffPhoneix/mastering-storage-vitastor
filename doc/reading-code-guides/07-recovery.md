# 07　副本重连后，为什么还不能马上提供服务？

[上一篇](06-write.md) · [目录](README.md) · [下一篇](08-engine.md)

[交接依据](architecture.md#arrows)　/　[O OSD 详图](images/role-O.svg)　/　[O3 恢复](architecture.md#layer-o3)　｜　相关角色　[etcd 契约](architecture.md#role-k)

[![Vitastor 系统定位 · OSD](images/loc-07.svg)](images/loc-07.svg)

假设 PG 2 的一个成员掉线，另一份副本可能记有更新但尚未稳定的版本。新一轮对等协商需要检查当前和历史集合、可用角色及对象版本，再决定哪些记录可以前进，哪些需要回滚。

[![O3 恢复 · 此时 PG 是否仍在活动](images/07.svg)](images/07.svg)

恢复批次最后一个回调负责摘除批对象。记录错误后，还要根据 PG 的当前状态决定重新协商还是继续原来的状态转换。

从[拒绝证据不足的激活](../../src/osd/osd_peering.cpp#L452)进入。关键判断见[等整批刷新结果](../../src/osd/osd_flush.cpp#L175)。

## 1　拒绝证据不足的激活

**[拒绝证据不足的激活 · osd_peering.cpp L452–460](../../src/osd/osd_peering.cpp#L452)**

<a href="../../src/osd/osd_peering.cpp#L452">

```cpp
if (pg.state == PG_INCOMPLETE)
{
    // 清除协商上下文，等待新的成员或配置事件重新启动。
    release_peering_state(pg);
    // 上报不完整状态，并让锁协调路径撤销不再需要的锁。
    report_pg_state(pg);
    // 本轮不再申请协商锁，也不发起新的版本枚举。
    return;
}
```

</a>

当现有信息只能得出 INCOMPLETE，释放本次协商的临时状态，报告 PG 状态并退出。少数副本可读也不能据此推导整个放置组具备安全写入条件。

## 2　等整批刷新结果

**[等整批刷新结果 · osd_flush.cpp L175–199](../../src/osd/osd_flush.cpp#L175)**

<a href="../../src/osd/osd_flush.cpp#L175">

```cpp
fb->flush_done++;
// 只有全部已计数请求都返回，才能释放批次并改变对象的等待状态。
if (fb->flush_done == fb->flush_ops)
{
    // This flush batch is done
    // 取回通过批次身份检查的 PG，以下变更都落在该 PG 上。
    auto & pg = pgs.at(pg_id);
    // 子请求各自持有数据副本，全部返回后可释放批次中的原始列表。
    delete fb;
    // 解除批次对停组、重新协商和下一轮组批的阻挡。
    pg.flush_batch = NULL;
    // 部分成功也不能按整批完成清表，实际副本版本需要重新核对。
    if (errors > 0)
    {
        // Repeer the PG on errors
        // 仍在服务的 PG 需要主动退出活动状态并重新协商。
        if (pg.state & PG_ACTIVE)
            // 让协商流程重新收集版本，并处理等待此次刷写的请求。
            repeer_pg(pg);
        else
            // 已进入停组或重新协商的 PG 继续原有状态转换。
            continue_pg(pg);
        // 失败批次不能撤销版本限制，也不能按成功路径唤起写队首。
        return;
    }
```

</a>

计数到齐后释放批次，错误分支依照 PG 是否活动决定重新协商或继续状态推进。清单协商解决版本取舍，巡检负责发现内容分歧。两者需要的证据不同。

**换一个条件推演**　先让两项中的第一项失败，观察批对象还在。最后一项完成才清空 flush_batch。再用 PG_ACTIVE 区分 repeer_pg 和 continue_pg，不能从连接恢复直接跳到可服务。

对照[拒绝证据不足的激活](../../src/osd/osd_peering.cpp#L452)，再回到[O3 恢复](architecture.md#layer-o3)。

## 回到调用现场

修复批次最后一项成功，前面有一项失败，可以直接唤醒所有写吗？

不能。收齐后看的是整批错误数。有错误时会重新协商或继续 PG 的状态转换，不能按成功批次删除动作。

## 本章源码

- **037-对等协商与激活**　[osd_peering.cpp](../../src/osd/osd_peering.cpp#L14)
- **038-对象版本与副本分类**　[osd_peering_pg.cpp](../../src/osd/osd_peering_pg.cpp#L8) · [osd_peering_pg.h](../../src/osd/osd_peering_pg.h#L18)
- **039-恢复队列和刷写**　[osd_flush.cpp](../../src/osd/osd_flush.cpp#L8)
- **040-巡检与副本校验**　[osd_scrub.cpp](../../src/osd/osd_scrub.cpp#L7) · [osd_primary_describe.cpp](../../src/osd/osd_primary_describe.cpp#L8)

**关联阅读**　[06　主副本何时能给写请求回包？](06-write.md)　·　[回到 OSD](architecture.md#role-o)

[上一篇](06-write.md) · [目录](README.md) · [下一篇](08-engine.md)
