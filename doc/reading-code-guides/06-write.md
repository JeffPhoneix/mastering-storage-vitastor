# 06　主副本何时能给写请求回包？

[上一篇](05-read.md) · [目录](README.md) · [下一篇](07-recovery.md)

[交接依据](architecture.md#arrows)　/　[O OSD 详图](images/role-O.svg)　/　[O1 主请求](architecture.md#layer-o1)　｜　相关角色　[Blockstore](architecture.md#role-s)　·　[Cluster Client](architecture.md#role-c)

[![Vitastor 系统定位 · OSD](images/loc-06.svg)](images/loc-06.svg)

以 4 KiB 那段为例。同一对象上的并发写需要确定先后关系，主副本检查对象写队列，再计算要读的旧区间、选择写版本、提交本地与远端子操作。纠删码路径还要为部分覆盖准备旧数据和校验分片。

[![O1 主请求 · 收齐后 PG 还是 ACTIVE 吗](images/06.svg)](images/06.svg)

把成功数和失败数相加只说明回调收齐。恢复写状态机后，先看 PG 是否仍然活动，再检查部分成功需要怎样处理。

从[发送前确认 PG 仍可用](../../src/osd/osd_primary_write.cpp#L413)进入。关键判断见[回调之后再次确认拓扑](../../src/osd/osd_primary_write.cpp#L433)。

## 1　发送前确认 PG 仍可用

**[发送前确认 PG 仍可用 · osd_primary_write.cpp L413–432](../../src/osd/osd_primary_write.cpp#L413)**

<a href="../../src/osd/osd_primary_write.cpp#L413">

```cpp
    if (!(pg.state & PG_ACTIVE))
    {
        // 放弃这次写入时先解除为并行读保留的旧版本限制。
        pg.ver_override.erase(op_data->oid);
        // 让同对象排队请求一起得知原 PG 已不可用。
        pg_cancel_write_queue(pg, cur_op, op_data->oid, -EPIPE);
        return;
    }
    // 旧对象允许缺失的例外到此结束，写回执必须按写入规则核对。
    op_data->flags &= ~OP_DATA_ENOENT_OK;
    // 向当前集合的每个非零成员发同一目标版本，未改动角色也可收到零长度写。
    submit_primary_subops(SUBMIT_WRITE, op_data->target_ver, pg.cur_set.data(), cur_op);
resume_4:
    // 已派发的写要等整批回执，无目标时直接进入提交错误检查。
    if (op_data->n_subops > 0)
    {
        // 写回调收齐成功和失败项后将状态从 4 推到 5。
        op_data->st = 4;
        return;
    }
```

</a>

等待 epoch 上报也给了布局变化的机会。若此时 PG 已失活，清理版本覆盖并取消排队的写。仍活动才用目标版本和当前集合提交。批次非空时记录状态 4，留给完成回调推进。

## 2　从子操作返回父操作

**[从子操作返回父操作 · osd_primary_subops.cpp L763–780](../../src/osd/osd_primary_subops.cpp#L763)**

<a href="../../src/osd/osd_primary_subops.cpp#L763">

```cpp
if ((op_data->errors + op_data->done) >= op_data->n_subops)
{
    // The subop array belongs to the calling machine - it frees it on the
    // next submit or at finish_op
    // 从等待状态推进到结果处理状态，保留数组供调用方逐个检查副本回执。
    op_data->st++;
    // 用父请求操作码选择恢复入口，同一种副本读可能服务于读、写或删除。
    if (cur_op->req.hdr.opcode == OSD_OP_READ)
    {
        // 读状态机决定重建缺失数据、切换读取目标或组织客户端回复。
        continue_primary_read(cur_op);
    }
    // 写请求可能刚完成补读、写入、稳定化、回滚或旧副本清理。
    else if (cur_op->req.hdr.opcode == OSD_OP_WRITE)
    {
        // 按推进后的状态消费本轮结果，必要时继续下一批写或补偿。
        continue_primary_write(cur_op);
    }
```

</a>

成功和失败都占据一个已回收位置。达到本批总数才递增状态并按原始操作码分派。写请求回到 continue_primary_write，继续检查活动状态和错误。单纯数成功次数会让有失败的批次永远等不齐。

## 3　回调之后再次确认拓扑

**[回调之后再次确认拓扑 · osd_primary_write.cpp L433–442](../../src/osd/osd_primary_write.cpp#L433)**

<a href="../../src/osd/osd_primary_write.cpp#L433">

```cpp
resume_5:
    // 即使已有成员写成功，PG 失活时也不能再按旧布局宣布成功。
    if (!(pg.state & PG_ACTIVE))
    {
        // 撤销本次读版本限制，后续版本判断交给重新配对后的 PG。
        pg.ver_override.erase(op_data->oid);
        // 以 EPIPE 结束当前队列，跳过依赖活跃 PG 的局部补偿。
        pg_cancel_write_queue(pg, cur_op, op_data->oid, -EPIPE);
        return;
    }
```

</a>

发出时成立的条件可能在网络往返期间失效。再次检查能防止旧主用过期布局完成写操作。即便数据已经送达，是否还需同步和稳定版本，也取决于立即提交模式与实际写入范围。

**换一个条件推演**　把最后一份成功改成错误。done 加 errors 依然能达到 3，所以父状态机仍会恢复。若此时 PG 已失活，会先按 EPIPE 清理，不能从计数相等推出成功写入。

对照[从子操作返回父操作](../../src/osd/osd_primary_subops.cpp#L763)，再回到[O1 主请求](architecture.md#layer-o1)。

## 4　部分成功怎样收尾

**[部分成功怎样收尾 · osd_primary_write.cpp L444–490](../../src/osd/osd_primary_write.cpp#L444)**

<a href="../../src/osd/osd_primary_write.cpp#L444">

```cpp
    if (op_data->errors > 0)
    {
        // Handle ENOSPC/EAGAIN/EDOM/ERANGE/EIO. If some subops fail, but others succeed,
        // next writes to the same object will also fail because they'll try
        // to overwrite the same version number which will result in EEXIST.
        // To fix it, we should mark the object as degraded for replicas,
        // and rollback successful part updates in case of EC.
        // 只有确有成功项且本批未触发断连时，才在当前布局上补偿部分成功。
        if (op_data->done > 0 && !op_data->drops)
        {
            // 编码分片必须保持版本一致，不能让部分新片与旧片拼成一个对象。
            if (pg.scheme != POOL_SCHEME_REPLICATED)
            {
                // 对仍可达且未标记写错的角色提交回滚，保留到目标版本减一为止。
                submit_primary_rollback_subops(cur_op, pg.cur_set.data());
resume_11:
                // 有可回滚的成员时等待回执，没有目标则直接进入失败收尾。
                if (op_data->n_subops > 0)
                {
                    // 回滚批次完成后从状态 12 继续，避免再次发送回滚。
                    op_data->st = 11;
                    return;
                }
resume_12:
                // 只有实际构造过回滚版本数组的路径才需要回收。
                if (op_data->unstable_writes)
                {
                    // 回滚子操作不再引用这些对象版本，释放数组并清空指针。
                    delete[] op_data->unstable_writes;
                    op_data->unstable_writes = NULL;
                }
                // Ignore ROLLBACK errors - submit_primary_subops will repeer the PG if it fails
            }
            else
            {
                // 更新副本位置记录前清除该对象可能残留的读版本限制。
                pg.ver_override.erase(op_data->oid);
                // 按各副本回执标记落后位置，并纳入已经接收新版本的新位置。
                op_data->object_state = mark_partial_write(pg, cur_op);
            }
        }
        // 所有写失败出口都解除旧版本限制，包括全失败和没有执行补偿的路径。
        pg.ver_override.erase(op_data->oid);
        // 回滚完成也不能把原写入改判为成功，返回当前汇总错误码。
        cur_op->reply.hdr.retval = op_data->errcode;
        goto continue_others;
    }
```

</a>

若有成功子操作且没有 drops，三副本分支通过 mark_partial_write 标记部分写入，纠删码分支则投递回滚并在需要时挂起。只要进入外层错误分支，最终会清理版本覆盖并把错误交给后续收尾。这里处理的是同一对象的不同副本，跨 PG 的另一段并不在这个回滚集合中。

## 5　先摘队再回复

**[先摘队再回复 · osd_primary_write.cpp L651–679](../../src/osd/osd_primary_write.cpp#L651)**

<a href="../../src/osd/osd_primary_write.cpp#L651">

```cpp
    cur_op->reply.hdr.retval = cur_op->req.rw.len;
    // 采用写回执确认的实际版本，供调用者后续读取或条件写使用。
    cur_op->reply.rw.version = op_data->fact_ver;
continue_others:
    // 成功和可单独结束的错误共用出队路径，先假定没有同对象后继。
    osd_op_t *next_op = NULL;
    // 重新查当前对象的队首，不能跨异步等待保留旧迭代器。
    auto next_it = pg.write_queue.find(op_data->oid);
    // Remove the operation from queue before calling finish_op so it doesn't see the completed operation in queue
    // 只有仍由本请求占据队首时才能摘除，避免动到新一轮排队的请求。
    if (next_it != pg.write_queue.end() && next_it->second == cur_op)
    {
        // 先移到下一项再擦除当前项，让完成回调看不到已经结束的队首。
        pg.write_queue.erase(next_it++);
        // 相邻项可能属于另一个对象，只有对象号相同才接续执行。
        if (next_it != pg.write_queue.end() && next_it->first == op_data->oid)
            next_op = next_it->second;
    }
    // finish_op would invalidate next_it if it cleared pg.write_queue, but it doesn't do that :)
    // 释放请求上下文和 PG 在途引用，再调用内部回调或将外部应答放入发送队列。
    finish_op(cur_op, cur_op->reply.hdr.retval);
    // 延迟写累计达到阈值或状态变化要求同步时，尝试启动后台同步。
    if (unstable_write_count >= autosync_writes)
    {
        // 从下一批重新累计触发次数，待同步对象仍由脏集合记录。
        unstable_write_count = 0;
        // 已有自动同步在途时不会重复启动，本次请求的应答也不等待它。
        autosync();
    }
```

</a>

成功路径用本次请求的字节数作为返回值。以第二段为例，它只负责 8 KiB。先移除队列项，避免 finish_op 看到一个已经完成的请求。累积到阈值时，自动同步的调用在 finish_op 之后。这解释了为什么仅凭一次写回复无法推断所有设备已经刷盘。

## 6　区分设备同步与版本稳定化

**[区分设备同步与版本稳定化 · osd_primary_sync.cpp L277–314](../../src/osd/osd_primary_sync.cpp#L277)**

<a href="../../src/osd/osd_primary_sync.cpp#L277">

```cpp
    if (immediate_commit != IMMEDIATE_ALL)
    {
        // SYNC
        // 向本机块存储和已连接的目标 OSD 提交同步，未连接的远端不会计入实际子操作数。
        submit_primary_sync_subops(cur_op);
resume_3:
        // 只有实际派发了子操作才等待回调，零个目标时直接检查结果。
        if (op_data->n_subops > 0)
        {
            // 记住同步等待点，最后一个结果到达后由回调把状态推进到 4。
            op_data->st = 3;
            // 保留快照和 PG 引用，把执行权交还事件循环。
            return;
        }
resume_4:
        // 任一同步子操作失败都不能继续确认这批对象版本。
        if (op_data->errors > 0)
        {
            // 跳过稳定化，直接恢复本批取走的脏记录。
            goto resume_6;
        }
    }
    // 没有待稳定版本时，副本同步之后即可检查删除清理条件。
    if (op_data->unstable_writes)
    {
        // Stabilize version sets, if any
        // 按 OSD 分组提交稳定化，本地传版本条数，远端协议传版本数组的字节长度。
        submit_primary_stab_subops(cur_op);
resume_5:
        // 有稳定化子操作时，必须等本组所有目标返回才能处理快照。
        if (op_data->n_subops > 0)
        {
            // 状态 5 等待稳定化完成，汇齐成功与失败结果后进入状态 6。
            op_data->st = 5;
            // 子操作仍引用版本数组，此处不能释放快照或唤醒删除。
            return;
        }
    }
```

</a>

显式同步进入 continue_primary_sync。先前的同步仍在执行时，新请求会排队。轮到它时，先检查客户连接及其涉及的 PG，再取出这一批脏状态。非 IMMEDIATE_ALL 模式先投递 SYNC，出错直接转到 resume_6。存在待稳定版本才进入下一阶段。收到同步失败时还要恢复相应的脏集合，供后续处理。对照[第 9 章](09-heap.md)看单机同步的完成信号，再从[第 16 章](16-files.md)追到文件接口如何消费这个结果。

## 最后一批子操作的数组会留到发送完成吗？

**[回包前清理主请求状态 · osd_primary_subops.cpp L104–124](../../src/osd/osd_primary_subops.cpp#L104)**

<a href="../../src/osd/osd_primary_subops.cpp#L104">

```cpp
if (cur_op->op_data)
{
    // 单 PG 请求持有的在途引用由这里归还，跨 PG 同步另行逐个归还。
    if (cur_op->op_data->pg)
    {
        auto & pg = *cur_op->op_data->pg;
        // Before rm_inflight(): it may reset the PG and free its state_dict
        // 放下对象状态引用并清空指针，避免 PG 重置后再访问旧状态字典。
        deref_object_state(pg, &cur_op->op_data->object_state, true);
        // 减少 PG 在途数，最后一笔请求退出可能立即推进停用或重新配对。
        rm_inflight(pg);
    }
    // The machine may leave the finished subop array behind - it's the last
    // chance, the op_data blob goes away right here
    // 回收最后一批已完成的子操作，后面已没有下一轮投递来替它清理。
    free_op_subops(cur_op->op_data);
    // 释放主状态机的私有内存，回复数据仍由请求对象持有。
    free(cur_op->op_data);
    // 标明执行上下文已销毁，满足请求析构时对 op_data 的检查。
    cur_op->op_data = NULL;
}
```

</a>

先放下对象状态引用，再减少 PG 在途计数。因为最后一次扣减可能重置 PG，这个顺序保护了状态字典。子请求数组和私有上下文随后释放，回复头使用的外层请求还在。

## 回到调用现场

两个子操作成功，一个失败，父状态机是否可以恢复？恢复是否意味着成功？

若这批共三个操作，计数已经足够恢复。接下来仍要检查 PG 和错误。部分成功的复制写与纠删码写有不同补偿路径，不能把已收齐解释为已持久化。

## 本章源码

- **031-主副本写入状态机**　[osd_primary_write.cpp](../../src/osd/osd_primary_write.cpp#L8)
- **032-子操作投递与回收**　[osd_primary_subops.cpp](../../src/osd/osd_primary_subops.cpp#L7)
- **033-从副本执行与应答**　[osd_secondary.cpp](../../src/osd/osd_secondary.cpp#L14)
- **034-纠删码读改写**　[osd_rmw.cpp](../../src/osd/osd_rmw.cpp#L24) · [osd_rmw.h](../../src/osd/osd_rmw.h#L11)
- **035-主副本同步与稳定化**　[osd_primary_sync.cpp](../../src/osd/osd_primary_sync.cpp#L8)
- **036-对象删除和空间回收**　[osd_primary_delete.cpp](../../src/osd/osd_primary_delete.cpp#L15)

**关联阅读**　[08　本地请求进入哪一套存储引擎？](08-engine.md)　·　[回到 OSD](architecture.md#role-o)

[上一篇](05-read.md) · [目录](README.md) · [下一篇](07-recovery.md)
