# 04　发送完成后，缓冲区归谁？

[上一篇](03-split.md) · [目录](README.md) · [下一篇](05-read.md)

[交接依据](architecture.md#arrows)　/　[N Messenger 详图](images/role-N.svg)　/　[N1 消息传输](architecture.md#layer-n1)　｜　相关角色　[Cluster Client](architecture.md#role-c)　·　[事件循环](architecture.md#role-l)

[![Vitastor 系统定位 · Messenger](images/loc-04.svg)](images/loc-04.svg)

跟住前一章的 8 KiB 分片。应用持有数据缓冲区，消息层维护连接和收发位置。排入发送队列、内核通知可回收、对端拼好请求和远端写入成功是四个观察点。

[![N1 消息传输 · 本次通知之后还有通知吗](images/04.svg)](images/04.svg)

这里跟踪的是一次发送对连接的引用。通知次数可以多于提交次数，直到最后一次才减引用。收到通知仍无法判断接收方是否执行了这笔写。

从[解释 prev、more 和引用计数](../../src/client/msgr_send.cpp#L1096)进入。对照[确认逻辑包是否齐全](../../src/client/msgr_receive.cpp#L1439)。

## 1　解释 prev、more 和引用计数

**[解释 prev、more 和引用计数 · msgr_send.cpp L1096–1122](../../src/client/msgr_send.cpp#L1096)**

<a href="../../src/client/msgr_send.cpp#L1096">

```cpp
bool osd_messenger_t::handle_send(int result, bool prev, bool more, osd_client_t *cl, uint64_t free_from, uint64_t free_to)
{
    // 仅首次结果对应本次发送描述，后续释放通知到达时可能已有新批次在途。
    if (!prev)
    {
        // 允许下一次发送重新设置消息散布列表，原数据缓冲可能仍待释放通知。
        cl->write_msg.msg_iovlen = 0;
    }
    // 还有后续通知时继续持有连接，最后一次回调才归还引用。
    if (!more)
    {
        // 与提交发送前增加的连接引用配对。
        cl->refs--;
    }
    // 等待发送结果期间连接可能已被其他路径关闭，此时只处理生命周期收尾。
    if (cl->peer_state == PEER_STOPPED)
    {
        // 所有在途操作都已归还引用时，停止中的连接可以最终销毁。
        if (cl->refs <= 0)
        {
            // 从连接表移除对象并由析构过程取消请求、释放剩余发送资源。
            destroy_client(cl);
        }
        // FIXME: Return error codes instead of true/false (?)
        // 通知同步调用方停止遍历，连接对象可能已经不存在。
        return false;
    }
```

</a>

第一次通知处理发送向量，最后一次通知才减引用。连接已停也不能无条件销毁，仍要检查 refs。若同步发送只接受部分数据，未发尾部还需提交。要把这种短写与异步出错后的断连路径分开。

**换一个条件推演**　设连接已停止且 refs 为 1。首次通知若带 more，函数不会在这里把计数降到零。末次才可能销毁连接。对端是否收齐整包要看接收位置，写成功还要等业务应答。

对照[确认逻辑包是否齐全](../../src/client/msgr_receive.cpp#L1439)，再回到[N1 消息传输](architecture.md#layer-n1)。

## 2　确认逻辑包是否齐全

**[确认逻辑包是否齐全 · msgr_receive.cpp L1439–1448](../../src/client/msgr_receive.cpp#L1439)**

<a href="../../src/client/msgr_receive.cpp#L1439">

```cpp
bool osd_messenger_t::handle_finished_op(osd_client_t *cl)
{
    // 一批直收向量耗尽时可能仍未覆盖完整消息，例如本批受 IOV_MAX 限制。
    if (cl->read_op_pos < cl->read_op_size+OSD_PACKET_SIZE)
    {
        // 这里只表示本批没有错误，保留 read_op 等待后续字段。
        return true;
    }
    // 逻辑长度已满足要求，开始检查即将交付的当前操作。
    osd_op_t *op = cl->read_op;
```

</a>

位置尚未覆盖头部和载荷时，函数返回 true，让接收处理继续。此时 read_op 还在连接上，业务层尚未拿到完整请求。要顺着长度检查后的校验、入队和 OSD 分派去找真正的接收完成点。

## 回到调用现场

收到第一次零拷贝完成通知时 more 仍为真，能否释放这份发送引用？

不能。这次通知没有减少引用计数。后续通知还要使用连接及相关缓冲区，只有满足最后一次通知的条件才能归还。

## 本章源码

- **017-对象寻址和请求协议**　[object_id.h](../../src/client/object_id.h#L10) · [osd_ops.cpp](../../src/client/osd_ops.cpp) · [osd_ops.h](../../src/client/osd_ops.h#L10) · [pg_states.cpp](../../src/client/pg_states.cpp#L7) · [pg_states.h](../../src/client/pg_states.h#L14)
- **018-消息连接调度**　[messenger.cpp](../../src/client/messenger.cpp#L21) · [messenger.h](../../src/client/messenger.h#L32)
- **019-握手协商**　[msgr_handshake.cpp](../../src/client/msgr_handshake.cpp#L48) · [msgr_handshake.h](../../src/client/msgr_handshake.h#L24)
- **020-连接加密状态切换**　[msgr_encrypt.cpp](../../src/client/msgr_encrypt.cpp#L22) · [msgr_encrypt.h](../../src/client/msgr_encrypt.h#L16)
- **021-消息接收和请求装配**　[msgr_receive.cpp](../../src/client/msgr_receive.cpp#L14)
- **022-消息排队与发送**　[msgr_send.cpp](../../src/client/msgr_send.cpp#L15)
- **023-线程交接和断连清理**　[msgr_iothread.cpp](../../src/client/msgr_iothread.cpp#L12) · [msgr_iothread.h](../../src/client/msgr_iothread.h#L11) · [msgr_stop.cpp](../../src/client/msgr_stop.cpp#L14) · [msgr_op.cpp](../../src/client/msgr_op.cpp#L11) · [msgr_op.h](../../src/client/msgr_op.h#L17)
- **024-RDMA收发与完成队列**　[msgr_rdma.cpp](../../src/client/msgr_rdma.cpp#L11) · [msgr_rdma.h](../../src/client/msgr_rdma.h#L15)
- **025-RDMA连接管理**　[msgr_rdmacm.cpp](../../src/client/msgr_rdmacm.cpp#L12)
- **026-HTTP请求与流式响应**　[http_client.cpp](../../src/client/http_client.cpp#L38) · [http_client.h](../../src/client/http_client.h#L12)

**关联阅读**　[11　为什么要在回调之前归还槽位？](11-loop.md)　·　[回到 Messenger](architecture.md#role-n)

[上一篇](03-split.md) · [目录](README.md) · [下一篇](05-read.md)
