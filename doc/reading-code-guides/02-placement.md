[上一篇](01-monitor.md) · [目录](README.md) · [下一篇](03-split.md)

# 02　为什么可用磁盘未必能当主副本？

放置组（PG）把对象到设备的映射分成两步。客户端先算 PG，控制面决定这组对象由哪些 OSD 承担。选设备要考虑故障域，还要核对数据布局。

![控制面中的为什么可用磁盘未必能当主副本](images/02.svg)

图中从「建立拓扑」开始，沿箭头追到「写入候选布局」。下面按真实分支核对交接条件。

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

挑出 best 之后还有一步。迁主需要两端重新启动 PG，轻微不均衡不值得立即搬动。代码先查旧主是否仍在候选里，再检查本轮是否限制增量、目标是否已获新主角色以及池内差值。返回值还要经过上一章的配置事务。

## 回到调用现场

旧主有 5 个主角色，最轻的候选有 4 个，旧主仍在候选里。会因为这一票差距而迁走吗？

不会。当前差值只有 1，保留旧主的条件成立。若旧主已不在候选集合，前面的 current 判断就不成立。

## 本章源码

- **007-资源池与故障域**　[pool_config.js](../../mon/pool_config.js#L5) · [osd_tree.js](../../mon/osd_tree.js#L5)
- **008-放置组事务和主副本**　[pg_gen.js](../../mon/pg_gen.js#L5) · [pg_utils.js](../../mon/pg_utils.js#L5)
- **009-放置约束与重排代价**　[lp_optimizer.js](../../mon/lp_optimizer/lp_optimizer.js#L7) · [murmur3.js](../../mon/lp_optimizer/murmur3.js#L2)
- **010-拓扑候选生成与折叠**　[dsl_pgs.js](../../mon/lp_optimizer/dsl_pgs.js#L2) · [simple_pgs.js](../../mon/lp_optimizer/simple_pgs.js#L2) · [fold.js](../../mon/lp_optimizer/fold.js#L11)
- **011-对象分布与容量汇总**　[stats.js](../../mon/stats.js#L5)

[上一篇](01-monitor.md) · [目录](README.md) · [下一篇](03-split.md)
