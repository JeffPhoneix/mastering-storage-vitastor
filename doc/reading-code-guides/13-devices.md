# 13　块设备前端什么时候可以提交写入？

[上一篇](12-images.md) · [目录](README.md) · [下一篇](14-kv.md)

[交接依据](architecture.md#arrows)　/　[B 块设备前端 详图](images/role-B.svg)　/　[B1 协议接入](architecture.md#layer-b1)　｜　相关角色　[Cluster Client](architecture.md#role-c)

[![Vitastor 系统定位 · 块设备前端](images/loc-13.svg)](images/loc-13.svg)

从 Linux NBD 前端再看那笔 12 KiB 写入。内核传来的请求头给出长度，实际写入的数据还在后面。读、刷新和有载荷的写由此走向不同的接收状态。QEMU 和 ublk 是另外的接入方式，不会先经过 NBD。

[![B1 协议接入 · 当前监视配置是否禁止写入](images/13.svg)](images/13.svg)

把请求头和写入载荷的到达分开。按名字打开的镜像在收齐数据时还要重新看监视配置，收到完整载荷也可能在本地结束。

从[切换接收目标](../../src/client/nbd_proxy.cpp#L1798)进入。关键判断见[对照执行和拒绝两条路径](../../src/client/nbd_proxy.cpp#L1829)。

## 1　切换接收目标

**[切换接收目标 · nbd_proxy.cpp L1798–1823](../../src/client/nbd_proxy.cpp#L1798)**

<a href="../../src/client/nbd_proxy.cpp#L1798">

```cpp
if (req_type == NBD_CMD_WRITE && op->len > 0)
{
    // 保留已填好元数据和回调的写操作，等待正文收齐。
    cur_op = op;
    // 将后续输入直接定位到客户端数据向量所指的区域。
    cur_buf = (uint8_t*)buf + sizeof(nbd_reply);
    // 本阶段必须收足请求声明的全部写入字节。
    cur_left = op->len;
    // 切换到正文阶段，下一次收齐时不再把输入解释为请求头。
    read_state = CL_READ_DATA;
}
// 读、刷新及零长度写没有待收正文，可以立即交给客户端。
else
{
    // READ, FLUSH and zero-length WRITE have no data phase
    // 清除待收正文的操作引用，避免下一条请求误用。
    cur_op = NULL;
    // 恢复请求头接收地址，准备消费同一批中可能剩余的字节。
    cur_buf = &cur_req;
    // 重新要求完整的固定长度请求头。
    cur_left = sizeof(nbd_request);
    // 先恢复头部状态，再调用可能立即执行完成回调的客户端。
    read_state = CL_READ_HDR;
    // 提交无正文操作，零长度写仍由客户端校验并可能返回无效参数。
    cli->execute(op);
}
```

</a>

把待写操作留在 cur_op，设置剩余长度并切到 CL_READ_DATA。无数据阶段的命令直接交给 execute，同时准备下一份请求头。此处已经能接下一份头，也不表示前一份请求已经回包。

## 2　对照执行和拒绝两条路径

**[对照执行和拒绝两条路径 · nbd_proxy.cpp L1829–1849](../../src/client/nbd_proxy.cpp#L1829)**

<a href="../../src/client/nbd_proxy.cpp#L1829">

```cpp
if (cur_op->opcode == OSD_OP_WRITE && !inode && watch->cfg.readonly)
{
    // 把本地拒绝写入的原因设置为只读文件系统错误。
    cur_op->retval = -EROFS;
    // 复制回调后立即生成失败应答，回调会删除持有原回调的操作对象。
    std::function<void(cluster_op_t*)>(cur_op->callback)(cur_op);
}
// 未被观察结果拒绝的写操作可以交给集群客户端。
else
{
    // 提交完整写数据，启用回写时客户端可能在复制数据后立即回调。
    cli->execute(cur_op);
}
// 无论本地拒绝还是已经提交，都不再持有待收正文的操作。
cur_op = NULL;
// 下一段输入重新填入请求头缓冲。
cur_buf = &cur_req;
// 将剩余接收量重置为一份完整请求头的字节数。
cur_left = sizeof(nbd_request);
// 恢复头部解析状态，允许继续消费本批中紧随写正文的请求。
read_state = CL_READ_HDR;
```

</a>

按名称观察镜像时，写操作还要看 watch 配置的只读位。满足拒绝条件则填入 EROFS 并调用原回调，否则才交给集群客户端。两条路径最后都重新指向头部缓冲区。

**换一个条件推演**　在头部到达后、最后一个数据字节到达前切换只读标志。进入数据完成分支时重新读取配置。显式指定 inode 的调用不满足同一个条件，不能直接推广。

对照[切换接收目标](../../src/client/nbd_proxy.cpp#L1798)，再回到[B1 协议接入](architecture.md#layer-b1)。

## 回到调用现场

客户端发来非零写请求，头部已完整，能否直接进入第 3 章的拆分流程？

还需收齐负载。否则 iov 指向的内容尚未准备完毕。零长度写和 FLUSH 没有这个阶段。

## 本章源码

- **074-QEMU块设备请求**　[qemu_driver.c](../../src/client/qemu_driver.c#L70)
- **075-NBD块设备请求**　[nbd_proxy.cpp](../../src/client/nbd_proxy.cpp#L46)
- **076-ublk请求和队列**　[ublk_server.cpp](../../src/client/ublk_server.cpp#L71)
- **077-Node客户端异步绑定**　[addon.cc](../../node-binding/addon.cc#L8) · [addon.h](../../node-binding/addon.h) · [client.cc](../../node-binding/client.cc#L9) · [client.h](../../node-binding/client.h#L12) · [index.js](../../node-binding/index.js#L2)

**关联阅读**　[03　一次 12 KiB 写入为什么有两个结果？](03-split.md)　·　[回到 块设备前端](architecture.md#role-b)

[上一篇](12-images.md) · [目录](README.md) · [下一篇](14-kv.md)
