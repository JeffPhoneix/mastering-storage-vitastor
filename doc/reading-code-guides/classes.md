# Vitastor · 从字段找回对象寿命

[导读首页](README.md) · [架构与层次](architecture.md)

<a id="topics"></a>

## 先选一个持有关系

1. [Cluster Client / 分片执行　分片回调如何找到父请求？](#type-1)

2. [OSD / 主请求　主请求收尾时释放哪些状态？](#type-2)

本页只展开下列两个问题直接涉及的类型及字段。实心菱形贴在按值持有者一侧，箭头从指针持有者指向被引用对象。指针本身不说明谁释放，嵌套声明也不代表按值持有。表中直接基类按当前头文件的声明列出。

### 命名空间与作用域

- 这里的请求结构定义在全局作用域。客户端分片中的 `op` 是值成员，服务端的 `subops` 是指针。
- 旧引擎的 `v1` 命名空间只用于区分后端，不能拿来限定这些请求类型。

<a id="type-1"></a>

## Cluster Client / 分片执行　分片回调如何找到父请求？

[![分片回调如何找到父请求？](images/types-1.svg)](images/types-1.svg)

父请求的向量按值保存分片。每片用 parent 指回整笔请求，又内嵌一个独立网络操作。回调捕获分片地址，因此重切之前必须先等旧片的在途引用退出。

| 定义 | 直接基类 | 状态与边界 |
|---|---|---|
| [`cluster_op_part_t`](../../src/client/cluster_client.h#L36) | — | 保存当前片的 PG、偏移和发送状态。 |
| [`cluster_op_t`](../../src/client/cluster_client.h#L57) | — | 拥有 parts，汇总完成数与错误。 |
| [`osd_op_t`](../../src/client/msgr_op.h#L248) | — | 作为分片内的网络请求保存收发信息。 |

核对成员　[parent](../../src/client/cluster_client.h#L39) · [op](../../src/client/cluster_client.h#L53)

[回到Cluster Client / 分片执行](architecture.md#layer-c1) · [沿请求继续读](03-split.md) · [返回问题](#topics)

<a id="type-2"></a>

## OSD / 主请求　主请求收尾时释放哪些状态？

[![主请求收尾时释放哪些状态？](images/types-2.svg)](images/types-2.svg)

服务端请求经 op_data 指向状态机。状态机内有对象键及子操作数组指针。最后一批子操作可在 finish_op 回收，回复头仍留在原请求里。不能把客户端内嵌的网络操作当成服务端同一块内存。

| 定义 | 直接基类 | 状态与边界 |
|---|---|---|
| [`osd_primary_op_data_t`](../../src/osd/osd_primary.h#L40) | — | 记录阶段、目标版本和成功失败数。 |
| [`object_id`](../../src/client/object_id.h#L51) | — | 用 inode 和 stripe 标识对象。 |
| [`osd_op_t`](../../src/client/msgr_op.h#L248) | — | 此处指服务端子请求数组中的元素。 |

核对成员　[oid](../../src/osd/osd_primary.h#L47) · [subops](../../src/osd/osd_primary.h#L63)

[回到OSD / 主请求](architecture.md#layer-o1) · [沿请求继续读](06-write.md) · [返回问题](#topics)
