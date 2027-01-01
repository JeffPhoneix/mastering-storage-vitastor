# 03　一次 12 KiB 写入为什么有两个结果？

[上一篇](02-placement.md) · [目录](README.md) · [下一篇](04-transport.md)

[交接依据](architecture.md#arrows)　/　[C Cluster Client 详图](images/role-C.svg)　/　[C1 分片执行](architecture.md#layer-c1)　｜　相关角色　[OSD](architecture.md#role-o)

[![Vitastor 系统定位 · Cluster Client](images/loc-03.svg)](images/loc-03.svg)

假设普通三副本池已有 8 个 PG，数据块和 PG 条带均为 128 KiB，位图粒度为 4 KiB。关闭客户端写回，使用普通写，偏移 124 KiB，长度 12 KiB。区间是左闭右开的 [124,136)。

[![C1 分片执行 · 是否要求按新布局重新切片](images/03.svg)](images/03.svg)

两段写不一定一起重试。沿父操作回收分片的路径，先确认没有仍在使用旧数组的请求，再检查是否重切。旧片已完成的标志只在布局仍适用时有意义。

从[计算首尾条带](../../src/client/cluster_client.cpp#L1940)进入。关键判断见[决定哪些分片需要重试](../../src/client/cluster_client.cpp#L1836)。按每个分片的左边界计算条带编号，再查 PG 的当前主副本。两段各有回调，返回的先后顺序没有保证。

## 1　计算首尾条带

**[计算首尾条带 · cluster_client.cpp L1940–1952](../../src/client/cluster_client.cpp#L1940)**

<a href="../../src/client/cluster_client.cpp#L1940">

```cpp
auto & pool_cfg = pool_it->second;
// 复制池每条带只有一份逻辑数据，纠删码池只计算非校验块。
uint32_t pg_data_size = (pool_cfg.scheme == POOL_SCHEME_REPLICATED ? 1 : pool_cfg.pg_size-pool_cfg.parity_chunks);
// 单块字节数乘数据块数得到客户端一次可交给主节点的条带宽度。
uint64_t pg_block_size = pool_cfg.data_block_size * pg_data_size;
// 起始偏移向下取整到覆盖首字节的条带起点。
uint64_t first_stripe = (op->offset / pg_block_size) * pg_block_size;
// 用最后一个包含的字节定位末条带，零长度请求仍保留首条带。
uint64_t last_stripe = op->len > 0 ? ((op->offset + op->len - 1) / pg_block_size) * pg_block_size : first_stripe;
// 本轮重新汇总结果，先清除之前的返回值。
op->retval = 0;
// 首末条带都要计入，每个逻辑条带对应一个分片。
op->parts.resize((last_stripe - first_stripe) / pg_block_size + 1);
```

</a>

三副本的逻辑数据宽度是 1。若改成四个数据角色、两个校验角色，逻辑条带扩大到 512 KiB，原例会落在同一条带。末字节计算减 1，避免请求刚好贴着边界时多建一个空分片。

## 2　求交集并定位 PG

**[求交集并定位 PG · cluster_client.cpp L1992–2002](../../src/client/cluster_client.cpp#L1992)**

<a href="../../src/client/cluster_client.cpp#L1992">

```cpp
for (uint64_t stripe = first_stripe; stripe <= last_stripe; stripe += pg_block_size)
{
    // 条带起点按映射步长分组，再对实际 PG 数取余并转换为从一开始的编号。
    pg_num_t pg_num = (stripe/pool_cfg.pg_stripe_size) % pool_cfg.real_pg_count + 1; // like map_to_pg()
    // 分片起点取请求起点与条带起点中较晚的字节位置。
    uint64_t begin = (op->offset < stripe ? stripe : op->offset);
    // 分片右端取两个结束位置的较小值，右端字节本身不包含在内。
    uint64_t end = (op->offset + op->len) > (stripe + pg_block_size)
        ? (stripe + pg_block_size) : (op->offset + op->len);
    // 清除复用分片上旧的缓冲视图和发送状态。
    op->parts[i].iov.reset();
```

</a>

第一段从 124 到 128 KiB，占 4 KiB，条带起点是 0，组号为 1。第二段从 128 到 136 KiB，占 8 KiB，组号为 2。各段沿自己的 iov 发送。两段不代表两台固定机器，主副本由当前映射指定。

## 3　决定哪些分片需要重试

**[决定哪些分片需要重试 · cluster_client.cpp L1836–1875](../../src/client/cluster_client.cpp#L1836)**

<a href="../../src/client/cluster_client.cpp#L1836">

```cpp
else if (op->retval != 0 && op->opcode != OSD_OP_SYNC && !(op->flags & OP_FLUSH_BUFFER) &&
    op->retval != -EPIPE && op->retval != -EAGAIN &&
    (op->retval != -EIO || !client_eio_retry_interval) &&
    (op->retval != -ENOSPC || !client_retry_enospc))
{
    // Fatal error (neither -EPIPE, -EAGAIN, -EIO nor -ENOSPC)
    // 保留已汇总的错误回调上层，成功分片不会在此撤销。
    erase_op(op);
    return 1;
}
else
{
    // Non-fatal error - clear the error and retry
    // 开始下一轮尝试前清除旧错误，重新汇总本轮应答。
    op->retval = 0;
    // 映射已失效时旧分片的成功计数不能直接复用。
    if (op->needs_reslice)
    {
        // 在途引用已清空，释放整组旧片并从零统计新布局。
        op->parts.clear();
        op->done_count = 0;
        // 按最新实际 PG 数重新分配整笔请求。
        goto resume_0;
    }
    else
    {
        // 布局未变时逐片筛出尚未成功的部分。
        for (int i = 0; i < op->parts.size(); i++)
        {
            // 已成功或本地满足的分片保留原标志和完成数。
            if (!(op->parts[i].flags & PART_DONE))
            {
                // 用重试标志替换旧发送和错误标志，使本片可再次投递。
                op->parts[i].flags = PART_RETRY;
            }
        }
        // 复用原来的分片范围和用户缓冲视图重新选路。
        goto resume_1;
    }
}
```

</a>

沿可恢复错误分支回看。布局没变时保留已完成片，只给其他片标记重试。需要重切时清掉分片和完成计数，再从原始请求重建。若第一段已完成而第二段断连，单靠整体失败不能推断第一段已回滚。

[提交单片](../../src/client/cluster_client.cpp#L2203)时，默认回调捕获的是分片地址。回复到达后，处理器用 [part->parent](../../src/client/cluster_client.cpp#L2363) 找回父请求。若旧数组仍有在途引用，这些地址就不能提前失效。

**换一个条件推演**　固定区间 [124,136) KiB。仅断连时应先找 PART_DONE。若同时改变 PG 映射并置位 needs_reslice，就连已成功部分的旧分片描述也会被丢弃。丢弃描述不撤销设备写入。

对照[求交集并定位 PG](../../src/client/cluster_client.cpp#L1992)，再回到[C1 分片执行](architecture.md#layer-c1)。

## 切片已经保存了偏移，消息返回时怎么找回同一片？

**[回调怎样拿回分片 · cluster_client.cpp L2194–2205](../../src/client/cluster_client.cpp#L2194)**

<a href="../../src/client/cluster_client.cpp#L2194">

```cpp
    .callback = cb ? cb : [this, part](osd_op_t *op_part)
    {
        // 应答或取消均通过分片指针回到父请求。
        handle_op_part(part);
    },
};
// 将切分时建立的用户缓冲视图附到本次网络操作。
part->op.iov = part->iov;
// 交给消息层排队，连接已失效时这里也可能当场触发取消回调。
msgr->outbox_push(&part->op);
// 此状态只表示已交给消息层，分片成败仍由应答决定。
return TRY_SEND_OK;
```

</a>

普通回调捕获 part，沿 handle_op_part 回到父操作。显式传入 cb 时采用调用者提供的回调。TRY_SEND_OK 只回答这次投递，不能填进父请求的完成计数。

## 回到调用现场

把长度改成 4 KiB，是否还要访问 PG 2？

末字节是 128 KiB 减 1，仍在第一条带。还要注意带检查版本的写有自己的边界检查，不能把普通跨条带写的拆分推到 CAS 写上。

## 本章源码

- **012-客户端分片与重试**　[cluster_client.cpp](../../src/client/cluster_client.cpp#L12)
- **013-请求生命周期与集群接入**　[cluster_client.h](../../src/client/cluster_client.h#L11) · [cluster_client_impl.h](../../src/client/cluster_client_impl.h#L10) · [cluster_client_real.cpp](../../src/client/cluster_client_real.cpp#L10)
- **014-回写缓存与刷新屏障**　[cluster_client_wb.cpp](../../src/client/cluster_client_wb.cpp#L10)
- **015-对象枚举和属性缓存**　[cluster_client_list.cpp](../../src/client/cluster_client_list.cpp#L10) · [cluster_client_icache.cpp](../../src/client/cluster_client_icache.cpp#L11)
- **016-C接口与回调归属**　[vitastor_c.cpp](../../src/client/vitastor_c.cpp#L17) · [vitastor_c.h](../../src/client/vitastor_c.h#L32)

**关联阅读**　[06　主副本何时能给写请求回包？](06-write.md)　·　[回到 Cluster Client](architecture.md#role-c)

[上一篇](02-placement.md) · [目录](README.md) · [下一篇](04-transport.md)
