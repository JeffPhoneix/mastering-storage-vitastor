# 01　谁有权改写集群布局？

[上一篇](README.md) · [目录](README.md) · [下一篇](02-placement.md)

[交接依据](architecture.md#arrows)　/　[M Monitor 详图](images/role-M.svg)　/　[M2 配置发布](architecture.md#layer-m2)　｜　相关角色　[etcd 契约](architecture.md#role-k)

[![Vitastor 系统定位 · Monitor](images/loc-01.svg)](images/loc-01.svg)

客户端准备发出写请求前，必须知道该找哪个主副本。先看这个答案从哪里来。监视器从元数据服务读出上一版布局，订阅变更，再决定是否需要重排。

[![M2 配置发布 · 主租约和配置修订号都满足吗](images/01.svg)](images/01.svg)

同一笔事务同时检查谁仍是主、布局是否已被改写，以及调用者附加的条件。提交成功后，各客户端还要等自己的配置视图前进。

从[接管时检查池状态](../../mon/mon.js#L183)进入。关键判断见[用租约和修订号约束发布](../../mon/mon.js#L1073)。

## 1　接管时检查池状态

**[接管时检查池状态 · mon.js L183–201](../../mon/mon.js#L183)**

<a href="../../mon/mon.js#L183">

```javascript
await this.etcd.start_watcher(this.config.etcd_mon_retries);
// 标记监听启动调用已返回，外部 etcd 的订阅确认仍由消息回调接收。
this.watcher_active = true;
// 逐池检查旧集群是否缺少布局优化器生成的实际 PG 宽度。
for (const pool_id in this.state.config.pools)
{
    // 池统计缺失或实际宽度转换后为零、无效，都需要补算。
    if (!this.state.pool.stats[pool_id] ||
        !Number(this.state.pool.stats[pool_id].pg_real_size))
    {
        // Generate missing data in etcd
        // 使已存摘要失效，即使拓扑没变也会进入完整优化流程。
        this.state.pg.config.hash = null;
        // 一个池缺数据就足以触发全局重算，无需继续检查。
        break;
    }
}
// 先按当前拓扑检查布局和主节点，再检查可用于后续优化的干净布局。
await this.recheck_pgs();
```

</a>

接管者逐个检查池统计。缺少实际副本数时，它清空缓存的布局散列，让后面的 recheck_pgs 重新判定。这里还没改写任何 OSD 的数据。订阅刚启动与客户端已经应用新配置之间还隔着通知过程。

## 2　用租约和修订号约束发布

**[用租约和修订号约束发布 · mon.js L1073–1095](../../mon/mon.js#L1073)**

<a href="../../mon/mon.js#L1073">

```javascript
async save_pg_config(new_pg_config, etcd_request = { compare: [], success: [] })
{
    // 保留调用方已有的池和历史比较，再追加所有布局写入共用的约束。
    etcd_request.compare.push(
        // 主键必须仍由本实例租约持有，失去主身份后旧计算不能覆盖新主的布局。
        { key: b64(this.config.etcd_prefix+'/mon/master'), target: 'LEASE', lease: ''+this.etcd_lease_id },
        // 当前配置的修改版本必须小于下一监听版本，避免覆盖尚未观察的更新。
        { key: b64(this.config.etcd_prefix+'/pg/config'), target: 'MOD', mod_revision: ''+this.etcd_watch_revision, result: 'LESS' },
    );
    // 将完整新布局追加到成功分支，与调用方准备的历史和统计同时生效。
    etcd_request.success.push(
        { requestPut: { key: b64(this.config.etcd_prefix+'/pg/config'), value: b64(JSON.stringify(new_pg_config)) } },
    );
    // 旧配置路径仍在使用时，新旧读取方需要看到同一份布局。
    if (this.old_pg_config)
    {
        // 将兼容键放进同一事务，任一比较失败时两条路径都不更新。
        etcd_request.success.push({ requestPut: { key: b64(this.config.etcd_prefix+'/config/pgs'), value: b64(JSON.stringify(new_pg_config)) } });
    }
    // 以常规毫秒超时提交一次，通信异常直接传给调用方。
    const txn_res = await this.etcd.etcd_call('/kv/txn', etcd_request, this.config.etcd_mon_timeout, 0);
    // 返回比较是否通过，本地镜像仍由监听事件更新。
    return txn_res.succeeded;
```

</a>

租约回答“我还是主吗”，修改版本回答“我计算时读到的配置还有效吗”。两个条件缺一不可。监视器把更新放进事务成功分支，最终把服务端的比较结果交还上层。若只做无条件写，较慢的一次重算可能覆盖较新的放置结果。

**换一个条件推演**　假设下一监听版本为 42，配置键的修改版本也是 42。LESS 不含等号，主租约即使有效也不能覆盖它。改成 41 后还要检查调用者附加的比较项。

对照[接管时检查池状态](../../mon/mon.js#L183)，再回到[M2 配置发布](architecture.md#layer-m2)。

## 回到调用现场

旧监视器卡顿后恢复，还能覆盖新主的布局吗？

只要租约比较不再成立，成功分支就不会写入。观察事务的 succeeded 以及随后订阅到的修订号，不能用 HTTP 成功代替这两项。

## 本章源码

- **001-监视器选主与状态重算**　[mon-main.js](../../mon/mon-main.js#L7) · [mon.js](../../mon/mon.js#L22)
- **002-元数据键与一致序列化**　[etcd_schema.js](../../mon/etcd_schema.js#L6) · [stable-stringify.js](../../mon/stable-stringify.js#L5) · [utils.js](../../mon/utils.js#L5)
- **003-集群配置订阅**　[etcd_state_client.cpp](../../src/client/etcd_state_client.cpp#L14) · [etcd_state_client.h](../../src/client/etcd_state_client.h#L15)
- **004-元数据请求重连**　[etcd_state_client_http.cpp](../../src/client/etcd_state_client_http.cpp#L12) · [etcd_state_client_http.h](../../src/client/etcd_state_client_http.h#L9)
- **005-监视器状态源与订阅恢复**　[antietcd_adapter.js](../../mon/antietcd_adapter.js#L5) · [etcd_adapter.js](../../mon/etcd_adapter.js#L5)
- **006-元数据权限及持久化过滤**　[vitastor_auth_filter.js](../../mon/vitastor_auth_filter.js#L21) · [vitastor_persist_filter.js](../../mon/vitastor_persist_filter.js#L6)

**关联阅读**　[02　为什么可用磁盘未必能当主副本？](02-placement.md)　·　[回到 Monitor](architecture.md#role-m)

[上一篇](README.md) · [目录](README.md) · [下一篇](02-placement.md)
