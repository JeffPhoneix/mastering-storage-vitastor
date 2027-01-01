# 05　读快照时，缺失的区间去哪里找？

[上一篇](04-transport.md) · [目录](README.md) · [下一篇](06-write.md)

[交接依据](architecture.md#arrows)　/　[O OSD 详图](images/role-O.svg)　/　[O1 主请求](architecture.md#layer-o1)　｜　相关角色　[Cluster Client](architecture.md#role-c)

[![Vitastor 系统定位 · OSD](images/loc-05.svg)](images/loc-05.svg)

再读 [124,136) 时，客户端分别组装两段结果。若一个子镜像只覆盖其中一部分，返回零、沿父镜像找数据和读取当前镜像是三种不同结果。先检查当前请求实际带来的链信息。

[![O1 主请求 · 该 PG 是否仍处于活动状态](images/05.svg)](images/05.svg)

只讨论已找到 PG 的链读。先按当前拓扑修正错误码，再判断是否还应该复查副本。否则一次成员变化很容易被误判为数据损坏。

从[选择普通读或链读](../../src/osd/osd_primary.cpp#L401)进入。关键判断见[失败后放弃哪份中间结果](../../src/osd/osd_primary_chain.cpp#L79)。

## 1　选择普通读或链读

**[选择普通读或链读 · osd_primary.cpp L401–414](../../src/osd/osd_primary.cpp#L401)**

<a href="../../src/osd/osd_primary.cpp#L401">

```cpp
if (!cur_op->op_data && !prepare_primary_rw(cur_op))
{
    return;
}
osd_primary_op_data_t *op_data = cur_op->op_data;
// 没有本地 PG 条目的复制读仍可从本机块存储取数。
pg_t *pg = op_data->pg;
// 有同池父层时让链读状态机解释阶段号，避免与普通读的恢复点混用。
if (op_data->chain_size)
{
    // 先按层读取位图，再从每个粒度最靠近子镜像的有效层拼出结果。
    continue_chained_read(cur_op);
    return;
}
```

</a>

准备阶段可能提前结束。只有准备成功并且 chain_size 非零，才交给 continue_chained_read。普通读继续走自己的状态机。用这个入口区分后续两个看起来相似的错误分支。

## 2　先取覆盖范围再读数据

**[先取覆盖范围再读数据 · osd_primary_chain.cpp L56–72](../../src/osd/osd_primary_chain.cpp#L56)**

<a href="../../src/osd/osd_primary_chain.cpp#L56">

```cpp
    if (read_bitmaps(cur_op, pg, 1) != 0)
        // 等待远端回调或请求已失败完成，两种情况都不能继续访问读计划。
        return;
    // Prepare & submit reads
    // 由覆盖关系裁剪每层范围，无法取得所需分片时下层会直接结束请求。
    if (submit_chained_read_requests(pg, cur_op) != 0)
        return;
    // 纯位图读和全链空洞都可能没有任何数据子操作。
    if (op_data->n_subops > 0)
    {
        // Wait for reads
        // 最后一个数据子操作记账后会把状态从 3 推进到 4。
        op_data->st = 3;
resume_3:
        // 交回事件循环，直到整批成功和失败的数量之和达到预期。
        return;
    }
```

</a>

先收齐位图，才能知道每个区间由哪一层提供。发出实际数据子操作后，仍有在途请求就记录状态并退出。回调重新进入同一函数，不能在第一次 return 时归还所有缓冲区。

## 3　失败后放弃哪份中间结果

**[失败后放弃哪份中间结果 · osd_primary_chain.cpp L79–101](../../src/osd/osd_primary_chain.cpp#L79)**

<a href="../../src/osd/osd_primary_chain.cpp#L79">

```cpp
if (pg && !(pg->state & PG_ACTIVE))
    // 改报连接或归属失效，让调用方重新选择读路径。
    op_data->errcode = -EPIPE; // the PG stopped: don't judge the copies, as in continue_primary_read()
// 只有具备 PG 状态的 I/O 或校验错误才在本机检查副本并重试。
if (pg && (op_data->errcode == -EIO || op_data->errcode == -EDOM))
{
    // Handle corrupted reads and retry...
    // 释放角色描述前先用其中的错误标志和实际来源核对各层。
    check_corrupted_chained(pg, cur_op);
    // 新一轮可能改读其他角色，丢弃整批旧数据。
    free(cur_op->buf);
    // 下次分配数据区前要求请求不再持有旧缓冲。
    cur_op->buf = NULL;
    // 计划、角色描述和临时位图在同一块内存中。
    free(op_data->chain_reads);
    // 清除已失效的计划指针，避免后续收尾重复释放。
    op_data->chain_reads = NULL;
    // FIXME: We can in theory retry only specific parts instead of the whole operation
    // 让位图函数按首次进入处理，保留入口确定的请求范围与父链。
    op_data->st = 0;
    // 从整链位图重新选层，不能沿用失败前的覆盖关系。
    goto resume_1;
}
```

</a>

有 PG 且错误仍是 EIO 或 EDOM 时，检查异常副本、释放临时缓冲和链读计划，回到前面的阶段重新取位图。只重发最后一次网络读可能继续使用已经过时的覆盖关系。

**换一个条件推演**　先令链读出错为 EIO，再让 PG 在回调前失活。前一个判断会把错误改为 EPIPE，后面的损坏复查与释放重读分支便不会按原来的 EIO 进入。

对照[先取覆盖范围再读数据](../../src/osd/osd_primary_chain.cpp#L56)，再回到[O1 主请求](architecture.md#layer-o1)。

## 回到调用现场

读取数据时 PG 已经停用，能否直接把介质错误归因于坏副本？

这条路径先改写为 EPIPE，避免把拓扑切换当作副本损坏。需要重选主副本时，重试责任会回到上层。

## 本章源码

- **027-OSD启动和请求分派**　[osd_main.cpp](../../src/osd/osd_main.cpp#L13) · [osd.cpp](../../src/osd/osd.cpp#L21) · [osd.h](../../src/osd/osd.h#L27)
- **028-集群注册与放置变更**　[osd_cluster.cpp](../../src/osd/osd_cluster.cpp#L18)
- **029-主副本读路径**　[osd_primary.cpp](../../src/osd/osd_primary.cpp#L17) · [osd_primary.h](../../src/osd/osd_primary.h#L10)
- **030-快照链读取**　[osd_primary_chain.cpp](../../src/osd/osd_primary_chain.cpp#L8)

**关联阅读**　[07　副本重连后，为什么还不能马上提供服务？](07-recovery.md)　·　[回到 OSD](architecture.md#role-o)

[上一篇](04-transport.md) · [目录](README.md) · [下一篇](06-write.md)
