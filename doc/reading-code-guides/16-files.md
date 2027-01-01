# 16　稳定写为什么会多一次同步？

[上一篇](15-rpc.md) · [目录](README.md) · [下一篇](17-csi.md)

[交接依据](architecture.md#arrows)　/　[F NFS 代理 详图](images/role-F.svg)　/　[F2 文件操作](architecture.md#layer-f2)　｜　相关角色　[Cluster Client](architecture.md#role-c)

[![Vitastor 系统定位 · NFS 代理](images/loc-16.svg)](images/loc-16.svg)

先看数据实际存在哪里。小文件可能寄存在共享 inode 的一个区间中，独占文件则直接按自身 inode 和偏移写入。它们对上层暴露同一个文件接口，却需要不同的地址换算。

[![F2 文件操作 · 写成功且要求稳定，又未即时提交吗](images/16.svg)](images/16.svg)

先锁定共享文件的原地写。只有写成功、调用者要求稳定、且本次没有即时提交，才会发出额外同步。同步回调随后恢复原状态机。

从[在共享区间内定位](../../src/nfs/nfs_kv_write.cpp#L1445)进入。对照[追到集群同步回调](../../src/nfs/nfs_kv_write.cpp#L545)。

## 1　在共享区间内定位

**[在共享区间内定位 · nfs_kv_write.cpp L1445–1460](../../src/nfs/nfs_kv_write.cpp#L1445)**

<a href="../../src/nfs/nfs_kv_write.cpp#L1445">

```cpp
            nfs_do_align_write(st, st->ientry["shared_ino"].uint64_value(),
                // 实际数据位置等于记录头偏移加头部长度再加文件内偏移。
                st->ientry["shared_offset"].uint64_value() + sizeof(shared_file_header_t) + st->offset,
                // 传入现有记录容量，以便需要时重建共享头。
                st->ientry["shared_alloc"].uint64_value(), 7);
            // 等待所有原地写入分片完成。
            return;
resume_7:
            // 数据写成功、请求稳定提交且未启用即时提交时才追加同步。
            if (st->res == 0 && st->stable && !st->was_immediate)
            {
                // 提交集群同步，完成后进入共享属性更新阶段。
                nfs_do_fsync(st, 8);
                // 同步尚未返回时不能提前发布共享版本。
                return;
            }
```

</a>

实际偏移由共享区间起点、共享文件头长度和文件内偏移相加得到。等待状态 7 恢复后先检查写结果。若要同步，把下一状态设置为 8 并返回，等回调恢复。

**换一个条件推演**　把共享区间改成独占文件，比较回调恢复点 8 和 14。两者都可要求一次同步，但后续分别面对共享属性和文件长度。数据写失败时跳过同步也不能发布成功。

对照[追到集群同步回调](../../src/nfs/nfs_kv_write.cpp#L545)，再回到[F2 文件操作](architecture.md#layer-f2)。

## 2　对比独占文件

**[对比独占文件 · nfs_kv_write.cpp L1595–1616](../../src/nfs/nfs_kv_write.cpp#L1595)**

<a href="../../src/nfs/nfs_kv_write.cpp#L1595">

```cpp
    nfs_do_align_write(st, st->ino, st->offset, 0, 13);
    // 等待中间直接写和两端读改写全部结束。
    return;
resume_13:
    // 独立数据写成功且要求稳定提交时，非即时提交模式还需同步。
    if (st->res == 0 && st->stable && !st->was_immediate)
    {
        // 提交集群同步，完成后进入文件属性处理阶段。
        nfs_do_fsync(st, 14);
        // 同步完成之前不开始扩容或应答。
        return;
    }
resume_14:
    // 独立数据写入或同步失败时不继续提交新长度。
    if (st->res < 0)
    {
        // 取出负责最终应答的回调。
        auto cb = std::move(st->cb);
        // 返回实际写入或同步错误。
        cb(st->res);
        return;
    }
```

</a>

普通路径使用本文件的 inode，状态 13 和 14 分别标识写入后与同步后。比较两段代码可以看到，布局改变了定位方式，稳定性判断仍然一致。错误会交给此前保存的完成函数。

## 3　追到集群同步回调

**[追到集群同步回调 · nfs_kv_write.cpp L545–564](../../src/nfs/nfs_kv_write.cpp#L545)**

<a href="../../src/nfs/nfs_kv_write.cpp#L545">

```cpp
static void nfs_do_fsync(nfs_kv_write_state *st, int state)
{
    // Client requested a stable write. Add an fsync
    // 同步使用独立操作对象，不再携带本次写入的数据向量。
    auto op = new cluster_op_t;
    // 请求集群客户端同步此前的写入。
    op->opcode = OSD_OP_SYNC;
    // 等待同步结果后再决定是否更新元数据或应答。
    op->callback = [st, state](cluster_op_t *op)
    {
        // 让同步的返回值成为后续阶段检查的结果。
        st->res = op->retval;
        // 同步操作结束后释放其描述对象。
        delete op;
        // 回到调用方指定的同步完成阶段。
        nfs_kv_continue_write(st, state);
    };
    // 提交同步请求，返回时尚不能据此判定同步成功。
    st->proxy->cli->execute(op);
}
```

</a>

新建 OSD_OP_SYNC，把结果保存进文件写状态，销毁本次同步操作，再按状态号恢复文件写。这里直接接回第 6 章的同步流程，底层仍需遵守第 9 或第 10 章的持久化约束。

## 回到调用现场

写已成功，调用者要求稳定，底层这次已经立即提交，还要为了 stable 再同步一次吗？

这里不会。条件同时要求写成功、请求稳定并且此前没有立即提交。失败路径也不会用一次同步掩盖原始写错误。

## 本章源码

- **084-NFS键值元数据**　[nfs_kv.cpp](../../src/nfs/nfs_kv.cpp#L14) · [nfs_kv.h](../../src/nfs/nfs_kv.h#L11) · [nfs_kv_getattr.cpp](../../src/nfs/nfs_kv_getattr.cpp#L13) · [nfs_kv_setattr.cpp](../../src/nfs/nfs_kv_setattr.cpp#L13)
- **085-NFS创建和目录查找**　[nfs_kv_create.cpp](../../src/nfs/nfs_kv_create.cpp#L13) · [nfs_kv_lookup.cpp](../../src/nfs/nfs_kv_lookup.cpp#L12) · [nfs_kv_readdir.cpp](../../src/nfs/nfs_kv_readdir.cpp#L12)
- **086-NFS链接重命名和移除**　[nfs_kv_link.cpp](../../src/nfs/nfs_kv_link.cpp#L12) · [nfs_kv_rename.cpp](../../src/nfs/nfs_kv_rename.cpp#L13) · [nfs_kv_remove.cpp](../../src/nfs/nfs_kv_remove.cpp#L13)
- **087-NFS文件写入**　[nfs_kv_write.cpp](../../src/nfs/nfs_kv_write.cpp#L14)
- **088-NFS文件读取和整理**　[nfs_kv_read.cpp](../../src/nfs/nfs_kv_read.cpp#L12) · [nfs_kv_defrag.cpp](../../src/nfs/nfs_kv_defrag.cpp#L15)

**关联阅读**　[06　主副本何时能给写请求回包？](06-write.md)　·　[回到 NFS 代理](architecture.md#role-f)

[上一篇](15-rpc.md) · [目录](README.md) · [下一篇](17-csi.md)
