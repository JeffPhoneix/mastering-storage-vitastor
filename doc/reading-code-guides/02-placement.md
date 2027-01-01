# 02　为什么可用磁盘未必能当主副本？

[上一篇](01-monitor.md) · [目录](README.md) · [下一篇](03-split.md)

[交接依据](architecture.md#arrows)　/　[M Monitor 详图](images/role-M.svg)　/　[M1 布局计算](architecture.md#layer-m1)　｜　相关角色　[etcd 契约](architecture.md#role-k)

[![Vitastor 系统定位 · Monitor](images/loc-02.svg)](images/loc-02.svg)

放置组（PG）把对象到设备的映射分成两步。客户端先算 PG，控制面决定这组对象由哪些 OSD 承担。选设备要考虑故障域，还要核对数据布局。

[![M1 布局计算 · 允许迁主、best 本轮未接新主且旧主在本池至少多管 2 个主 PG 吗](images/02.svg)](images/02.svg)

先剔除不合格节点，再比较存活候选。旧主若已不在候选中，均衡偏好就无法保住它。仍在候选时才需要检查目标本轮是否已经接任新主，以及两端在本池各自担任主节点的 PG 数。

从[剔除布局冲突的叶节点](../../mon/osd_tree.js#L279)进入。关键判断见[决定是否保留仍然存活的旧主](../../mon/pg_gen.js#L95)。

## 1　剔除布局冲突的叶节点

**[剔除布局冲突的叶节点 · osd_tree.js L279–291](../../mon/osd_tree.js#L279)**

<a href="../../mon/osd_tree.js#L279">

```javascript
const osd_stat = osd_stats[osd];
// 有统计且上报了非零数据块大小时按字节比较，缺报本身不触发删除。
if (osd_stat && (osd_stat.data_block_size && osd_stat.data_block_size != block_size ||
    // 已上报的位图粒度也必须与池要求的每位覆盖字节数一致。
    osd_stat.bitmap_granularity && osd_stat.bitmap_granularity != bitmap_granularity ||
    // 只支持小写入立即提交的设备无法满足所有写入都立即提交的池。
    osd_stat.immediate_commit == 'small' && immediate_commit == 'all' ||
    // 禁用立即提交的设备只适用于同样要求 none 的池。
    osd_stat.immediate_commit == 'none' && immediate_commit != 'none'))
{
    // 任一不兼容条件成立就移出池索引，不再交给故障域折叠和优化。
    delete orig_tree[osd];
}
```

</a>

以 128 KiB 块和 4 KiB 位图粒度为例。显式报告不同粒度的设备会被删除，支持 small 的设备也不能满足 all 的要求。注意 osd_stat 这个前提，缺少统计和明确不兼容走的是不同路径。

## 2　决定是否保留仍然存活的旧主

**[决定是否保留仍然存活的旧主 · pg_gen.js L95–103](../../mon/pg_gen.js#L95)**

<a href="../../mon/pg_gen.js#L95">

```javascript
const current = alive_set.find(osd_num => osd_num == cur_primary);
// 未开放主动均衡、目标本轮已接主或本池差距不足两个时保留合格旧主。
if (current && (!gained || gained[best] || (in_pool[current]||0) <= (in_pool[best]||0)+1))
{
    // 沿用旧主可避免仅为微小负载差异重启该 PG。
    return current;
}
// 旧主失去资格时直接改选，故障接管不受本轮主动迁移次数限制。
return best;
```

</a>

先看[按池统计主 PG 数](../../mon/pg_gen.js#L107)。这里每个 PG 只给它的主节点加一，其他副本不增加这个计数。挑出 best 之后还有一步。迁主需要两端重新启动 PG，轻微不均衡不值得立即搬动。代码先查旧主是否仍在候选里，再检查本轮是否限制增量、目标是否已获新主角色以及池内差值。返回值还要经过上一章的配置事务。

**换一个条件推演**　让 current 在本池承担 6 个主 PG，best 承担 4 个。差值超过 1 仍不足以预测迁主，还要令 gained 存在且 best 本轮还没有接任新的主 PG。再删掉旧主的候选资格，对比两个返回点。

对照[剔除布局冲突的叶节点](../../mon/osd_tree.js#L279)，再回到[M1 布局计算](architecture.md#layer-m1)。

## 回到调用现场

同一个池里，旧主负责 5 个主 PG，候选 best 负责 4 个。旧主仍有资格，会因为相差 1 个主 PG 就迁走吗？

不会。当前差值只有 1，保留旧主的条件成立。若旧主已不在候选集合，前面的 current 判断就不成立。

## 本章源码

- **007-资源池与故障域**　[pool_config.js](../../mon/pool_config.js#L5) · [osd_tree.js](../../mon/osd_tree.js#L5)
- **008-放置组事务和主副本**　[pg_gen.js](../../mon/pg_gen.js#L5) · [pg_utils.js](../../mon/pg_utils.js#L5)
- **009-放置约束与重排代价**　[lp_optimizer.js](../../mon/lp_optimizer/lp_optimizer.js#L7) · [murmur3.js](../../mon/lp_optimizer/murmur3.js#L2)
- **010-拓扑候选生成与折叠**　[dsl_pgs.js](../../mon/lp_optimizer/dsl_pgs.js#L2) · [simple_pgs.js](../../mon/lp_optimizer/simple_pgs.js#L2) · [fold.js](../../mon/lp_optimizer/fold.js#L11)
- **011-对象分布与容量汇总**　[stats.js](../../mon/stats.js#L5)

**关联阅读**　[01　谁有权改写集群布局？](01-monitor.md)　·　[回到 Monitor](architecture.md#role-m)

[上一篇](01-monitor.md) · [目录](README.md) · [下一篇](03-split.md)
