# 15　NFS 代理何时可以释放 RPC 消息？

[上一篇](14-kv.md) · [目录](README.md) · [下一篇](16-files.md)

[交接依据](architecture.md#arrows)　/　[F NFS 代理 详图](images/role-F.svg)　/　[F1 协议分派](architecture.md#layer-f1)　｜　相关角色　[KV 库](architecture.md#role-v)

[![Vitastor 系统定位 · NFS 代理](images/loc-15.svg)](images/loc-15.svg)

接收缓冲区里有一条完整消息，还得确认它是发给服务端的调用，并找到能处理该程序号、版本和过程号的函数。异步处理器可能在下一次事件循环中才开始读取消息字段。

[![F1 协议分派 · 处理器是否返回非零引用标志](images/15.svg)](images/15.svg)

协议分派的返回值告诉外层请求对象是否仍被持有。文件操作的结果要沿对应处理器和异步回复继续找。

从[拒绝无法分派的输入](../../src/nfs/nfs_proxy.cpp#L1544)进入。关键判断见[把生命周期交给处理器](../../src/nfs/nfs_proxy.cpp#L1800)。

## 1　拒绝无法分派的输入

**[拒绝无法分派的输入 · nfs_proxy.cpp L1544–1566](../../src/nfs/nfs_proxy.cpp#L1544)**

<a href="../../src/nfs/nfs_proxy.cpp#L1544">

```cpp
XDR *xdrs = parent->get_xdr();
// Decode the RPC header
// 用临时空间接收通用调用头，长期使用的字段稍后复制到请求对象。
char inmsg_data[sizeof(rpc_msg)];
rpc_msg *inmsg = (rpc_msg*)&inmsg_data;
// 仅在本条记录的有效载荷范围内解码 RPC 头。
if (!xdr_decode(xdrs, msg_buf, msg_len, (xdrproc_t)xdr_rpc_msg, inmsg))
{
    // Invalid message, ignore it
    // 无法解析调用头时归还上下文，不构造错误回复。
    parent->free_xdr(xdrs);
    // 丢弃消息且不借用输入缓冲，此处未回退外层请求计数。
    return 0;
}
// 服务端只接受调用方向的消息。
if (inmsg->body.dir != RPC_CALL)
{
    // Reply sent to the server? Strange thing. Also ignore it
    // 非调用消息无需执行过程，直接回收解码上下文。
    parent->free_xdr(xdrs);
    // 不保留输入数据，也不为这条消息排入回复。
    return 0;
}
```

</a>

头部解码失败或方向不是 RPC_CALL 时，先归还 XDR 上下文，再返回 0。到这里没有建立业务操作。排查无响应请求时，先确认调用有没有走过这两个入口判断。

## 2　把生命周期交给处理器

**[把生命周期交给处理器 · nfs_proxy.cpp L1800–1812](../../src/nfs/nfs_proxy.cpp#L1800)**

<a href="../../src/nfs/nfs_proxy.cpp#L1800">

```cpp
rop->out_msg.body.rbody.areply.reply_data.stat = RPC_SUCCESS;
// 保存本过程的结果编码器，供同步或异步回复时使用。
rop->reply_fn = proc_it->resp_fn;
// 先假定处理函数返回后不再依赖接收内存。
rop->referenced = 0;
// 把注册时绑定的上下文和本次请求交给实际服务过程。
int ref = proc_it->handler_fn(proc_it->opaque, rop);
// 非零返回值要求在处理函数返回后继续保留输入缓冲。
if (ref)
    // 记录借用关系，使 TCP 发送完成回调能够配对归还。
    rop->referenced = 1;
// 将借用标志传回接收层，用于更新当前缓冲的引用数。
return ref;
```

</a>

回复编码函数来自已匹配的过程表。调用处理器后，通过 referenced 留下占用标记。RPC_SUCCESS 描述的是这层 RPC 处理状态，文件写是否成功还要向下看 NFS 结果。

**换一个条件推演**　让处理器提交异步写后立即返回。要判断消息还能否回收，检查 handler_fn 的返回值与 referenced 的赋值。RPC_SUCCESS 在调用前已经写入，无法说明文件写的结果。

对照[拒绝无法分派的输入](../../src/nfs/nfs_proxy.cpp#L1544)，再回到[F1 协议分派](architecture.md#layer-f1)。

## 回到调用现场

处理函数已经返回，是否可以立刻归还输入缓冲区？

检查处理器返回的引用标志。非零表明后续流程还要用输入，提前复用可能让回调看到下一条请求的内容。

## 本章源码

- **079-NFS代理请求生命周期**　[nfs_proxy.cpp](../../src/nfs/nfs_proxy.cpp#L33) · [nfs_proxy.h](../../src/nfs/nfs_proxy.h#L15) · [nfs_common.h](../../src/nfs/nfs_common.h#L11)
- **080-NFS远程内存数据传输**　[nfs_proxy_rdma.cpp](../../src/nfs/nfs_proxy_rdma.cpp#L27) · [nfs_rdma_chunks.h](../../src/nfs/nfs_rdma_chunks.h#L14)
- **081-RPC处理与XDR缓冲区**　[rpc_impl.h](../../src/nfs/proto/rpc_impl.h#L7) · [xdr_impl.cpp](../../src/nfs/proto/xdr_impl.cpp#L9) · [xdr_impl.h](../../src/nfs/proto/xdr_impl.h#L14) · [xdr_impl_inline.h](../../src/nfs/proto/xdr_impl_inline.h#L70)
- **082-NFS挂载发现及容量**　[nfs_mount.cpp](../../src/nfs/nfs_mount.cpp#L12) · [nfs_portmap.cpp](../../src/nfs/nfs_portmap.cpp#L24) · [nfs_portmap.h](../../src/nfs/nfs_portmap.h#L15) · [nfs_fsstat.cpp](../../src/nfs/nfs_fsstat.cpp#L13)
- **083-NFS块映射**　[nfs_block.cpp](../../src/nfs/nfs_block.cpp#L19) · [nfs_block.h](../../src/nfs/nfs_block.h#L11)

**关联阅读**　[16　稳定写为什么会多一次同步？](16-files.md)　·　[回到 NFS 代理](architecture.md#role-f)

[上一篇](14-kv.md) · [目录](README.md) · [下一篇](16-files.md)
