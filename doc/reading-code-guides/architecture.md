# Vitastor 架构导读

[首页](README.md)　·　[按组件查实现](#roles)　·　[按判断查源码](#questions)　·　[C++ 持有关系](classes.md)

**Monitor 负责决定布局，客户端负责算地址，OSD 负责把一次对象操作执行完。** 客户端与 OSD 通过各自的状态客户端接收配置。即使二者都能连到 etcd，也不能假定它们同时采用同一版布局。

<a id="map"></a>

## 系统分层与交互

[![Vitastor 系统分层与交互](images/00.svg)](images/00.svg)

图中 12 个框对应本书涉及的服务、进程内模块和外部接口。虚线表示控制信息，实线表示数据路径或执行依赖。按箭头方向读动作。反向的结果、事件和回调另画一条线，普通回包省略。同一角色可以有多个实例。

### 保持偏移不变，分别换布局和故障点

| 观察点 | 三副本、128 KiB 条带 | 改一个条件 |
|---|---|---|
| [客户端切片](03-split.md) | [124,136) KiB 得到 4 与 8 KiB 两片 | 四数据片、每片 128 KiB 时逻辑条带为 512 KiB，同一范围只占一条 |
| [主 OSD 写入](06-write.md) | 每个 PG 的主节点分别维护对象队列和目标版本 | 一项失败也能凑齐回调数，恢复执行后还要检查 PG 和错误 |
| [设备后端](08-engine.md) | 先看工厂返回值 | [堆格式](09-heap.md) 查在途同步，[旧格式](10-journal.md) 查脏记录，不能把两套条件合并 |

若第二片断连，先回客户端确认是否重切。若读的是快照，按[链读位图](05-read.md)追踪当前层缺少的区域。若成员重连，则从[对等协商](07-recovery.md)确定是否已有足够版本证据。三处都可能出现等待，各自由不同对象解除。

### 三条不会串成一条的通路

- [Monitor 写布局](01-monitor.md) 后，[客户端的池和 PG 回调](../../src/client/cluster_client.cpp#L94) 与 [OSD 的状态回调](../../src/osd/osd_cluster.cpp#L75) 各自推进。应用不需要为每个条带向 Monitor 发送业务数据。
- 客户端[交给消息层](../../src/client/cluster_client.cpp#L2203) 后，主 OSD 对本地成员[直接入块存储队列](../../src/osd/osd_primary_subops.cpp#L337)，对远端成员[发送子请求](../../src/osd/osd_primary_subops.cpp#L429)。接收端再[交给自己的块存储](../../src/osd/osd_secondary.cpp#L405)。
- [NFS 的键值更新](../../src/nfs/nfs_kv_write.cpp#L175) 和[文件数据同步](16-files.md) 会走不同接口。NBD、ublk 以及 QEMU 驱动是[并列接入方式](../../src/client/CMakeLists.txt#L91)。CSI 的控制器和节点插件管理卷的生命周期，不逐笔转发应用写入。

<a id="arrows"></a>

### 沿箭头查源码

按组件名称及动作查找连线。主图保留影响结果判断的应答和回调，其余应答省略。层名概括代码职责，具体入口见下方组件表。查找回调时先确定谁保留等待状态，再查谁有权移除它。

| 方向与动作 | 接口或传递方式 | 何时发生，接收方做什么 | 源码依据 |
|---|---|---|---|
| [CSI](#role-i) → [vitastor-cli](#role-a)　创建镜像 | 本机命令行 | 控制器经命令行创建镜像，重名后须核对已有容量。 | [调用进程](../../csi/src/controllerserver.go#L174) · [创建入口](../../src/cmd/cli_create.cpp#L864) |
| [vitastor-cli](#role-a) → [etcd 契约](#role-k)　写入索引 | etcd 事务 | 创建器将条件和成功、失败两组操作交给 etcd，根据返回的键区分冲突。 | [提交事务](../../src/cmd/cli_create.cpp#L855) · [解析失败](../../src/cmd/cli_create.cpp#L317) |
| [Monitor](#role-m) → [etcd 契约](#role-k)　发布布局 | etcd /kv/txn | Monitor 在租约和修订号比较通过后写入布局。事务成功与各客户端采纳分开。 | [组装约束](../../mon/mon.js#L1073) · [提交事务](../../mon/mon.js#L1093) |
| [NFS 代理](#role-f) → [KV 库](#role-v)　更新索引 | 进程内接口 | 仅 KV 后端的文件路径需要索引更新，文件数据还有直接的客户端路径。 | [提交键值](../../src/nfs/nfs_kv_write.cpp#L175) · [库的写入口](../../src/kv/kv_db.cpp#L3179) |
| [KV 库](#role-v) → [Cluster Client](#role-c)　条件写块 | 进程内接口 | 索引块的版本随写入交给客户端，冲突时由 KV 层决定重放位置。 | [执行块写](../../src/kv/kv_db.cpp#L2030) · [接收操作](../../src/client/cluster_client.cpp#L1088) |
| [块设备前端](#role-b) → [Cluster Client](#role-c)　提交读写 | 进程内接口 | NBD 写收齐数据并通过只读检查后才能交给集群客户端。 | [提交写](../../src/client/nbd_proxy.cpp#L1840) · [客户端入口](../../src/client/cluster_client.cpp#L1088) |
| [etcd 契约](#role-k) → [Cluster Client](#role-c)　配置变更 | etcd 配置事件 | 状态客户端解析键值，客户端注册池和 PG 变更处理。箭头表示配置流向。 | [触发变更](../../src/client/etcd_state_client.cpp#L974) · [注册处理](../../src/client/cluster_client.cpp#L95) |
| [Cluster Client](#role-c) → [OSD](#role-o)　请求主端 | OSD 消息，经 N | 逻辑目的为主 OSD，分片消息实际经过 Messenger。OSD 接收后才分派。 | [发送分片](../../src/client/cluster_client.cpp#L2203) · [OSD分派](../../src/osd/osd.cpp#L852) |
| [OSD](#role-o) → [Blockstore](#role-s)　本地入队 | 本机入队 | 本机子操作提交到 Blockstore。以堆格式为例，排队后仍需等回调。 | [本机子操作](../../src/osd/osd_primary_subops.cpp#L337) · [接收入队](../../src/blockstore/blockstore_impl.cpp#L456) |
| [OSD](#role-o) → [Messenger](#role-n)　发送副本 | OSD 子操作消息 | 远端子操作走消息队列。回包计数归父操作，发送完成不能替代结果。 | [发送子操作](../../src/osd/osd_primary_subops.cpp#L429) · [消息入队](../../src/client/msgr_send.cpp#L621) |
| [事件循环](#role-l) → [Blockstore](#role-s)　调度循环 | 进程内接口 | 以堆格式为例，Blockstore 注册消费者，事件循环反向调用注册的 loop。 | [注册消费者](../../src/blockstore/blockstore_impl.cpp#L24) · [执行回调](../../src/util/ringloop.cpp#L239) |
| [etcd 契约](#role-k) → [OSD](#role-o)　配置变更 | etcd 配置事件 | OSD 使用本地状态客户端的池配置钩子接收变更。 | [绑定回调](../../src/osd/osd_cluster.cpp#L75) · [处理配置](../../src/osd/osd_cluster.cpp#L473) |
| [NFS 代理](#role-f) → [Cluster Client](#role-c)　同步文件 | 进程内接口 | 文件稳定写需要附加同步时，NFS 直接向客户端提交同步操作。 | [构造同步](../../src/nfs/nfs_kv_write.cpp#L545) · [提交同步](../../src/nfs/nfs_kv_write.cpp#L563) |
| [Cluster Client](#role-c) → [Messenger](#role-n)　发送分片 | 进程内接口 | 分片请求由客户端移交 Messenger 发送。 | [客户端发送](../../src/client/cluster_client.cpp#L2203) · [队列接收](../../src/client/msgr_send.cpp#L621) |
| [Messenger](#role-n) → [OSD](#role-o)　分派请求 | OSD 消息分派 | 消息接收端回调 OSD，副本路径在从端另行提交本地存储。 | [接收分派](../../src/client/msgr_receive.cpp#L806) · [绑定入口](../../src/osd/osd.cpp#L88) |
| [CSI](#role-i) → [块设备前端](#role-b)　映射设备 | 本机命令行 | 仅选用 NBD 时运行映射程序。节点挂载还要继续。 | [调用映射程序](../../csi/src/utils.go#L171) · [映射程序入口](../../src/client/nbd_proxy.cpp#L1869) |
| [OSD](#role-o) → [etcd 契约](#role-k)　申请租约 | etcd /lease/grant | 向 etcd 申请租约，编号用于后续注册。这里不推断外部服务内部的选举。 | [申请租约](../../src/osd/osd_cluster.cpp#L697) · [取出租约编号](../../src/osd/osd_cluster.cpp#L715) |
| [OSD](#role-o) → [Cluster Client](#role-c)　回复分片 | OSD 应答，经 N | 远程写完成后，主 OSD 通过消息队列交回响应。客户端回调重新取得分片，父操作再判断是否重切。 | [远程回复入队](../../src/osd/osd_primary_subops.cpp#L149) · [分片回调](../../src/client/cluster_client.cpp#L2197) |
| [Blockstore](#role-s) → [OSD](#role-o)　回调子项 | 本机回调 | 堆格式用已登记的回调交还本地子项，OSD 读取返回码。主请求可能还有其他未完成子项。 | [调用回调](../../src/blockstore/blockstore_internal.h#L46) · [回到主端](../../src/osd/osd_primary_subops.cpp#L309) |

<a id="roles"></a>

## 组件与层次

| 职责区域 | 按角色进入独立详图 |
|---|---|
| 控制面 | [CSI](architecture.md#role-i)　·　[vitastor-cli](architecture.md#role-a)　·　[etcd 契约](architecture.md#role-k)　·　[Monitor](architecture.md#role-m) |
| 数据面 · 接入和寻址 | [NFS 代理](architecture.md#role-f)　·　[KV 库](architecture.md#role-v)　·　[Cluster Client](architecture.md#role-c)　·　[块设备前端](architecture.md#role-b) |
| 数据面 · 执行与设备 | [事件循环](architecture.md#role-l)　·　[Blockstore](architecture.md#role-s)　·　[OSD](architecture.md#role-o)　·　[Messenger](architecture.md#role-n) |

按总图中的组件名找到对应区域。层名所在的虚线框标出职责边界，内侧实框为具体成员。同一行的成员并列，层的上下位置不表示执行顺序。进入章节后，红框在相同位置标出参与方，第二张图只展开当前判断所在的组件。

[![各组件内部分层总览](images/layers.svg)](images/layers.svg)

<a id="role-i"></a>

## CSI · 卷与挂载生命周期

控制面　/　[服务接口](#layer-i1)

[![CSI内部职责](images/role-I.svg)](images/role-I.svg)

**ControllerServer → vitastor-cli**　[创建镜像](../../csi/src/controllerserver.go#L323)。同名时重新查询容量。

<a id="layer-i1"></a>

### 服务接口

| 实现入口 | 状态、条件和交接 |
|---|---|
| [ControllerServer](../../csi/src/controllerserver.go#L323) | 发起镜像创建，遇同名检查实际容量。 |
| [NodeServer](../../csi/src/nodeserver.go#L1600) | 将暂存目录绑定到工作负载的目标目录。 |

[回到总图](#map)　·　[第 17 章](17-csi.md)

<a id="role-a"></a>

## vitastor-cli · 镜像名称与编号

控制面　/　[镜像创建](#layer-a1)

[![vitastor-cli内部职责](images/role-A.svg)](images/role-A.svg)

**cli_create → etcd**　[提交条件事务](../../src/cmd/cli_create.cpp#L855)。比较失败后按返回的键区分冲突。

**etcd → cli_create**　[返回事务结果与冲突键](../../src/cmd/cli_create.cpp#L855)，再看[接收后的处理](../../src/cmd/cli_create.cpp#L317)。

<a id="layer-a1"></a>

### 镜像创建

| 实现入口 | 状态、条件和交接 |
|---|---|
| [cli_create](../../src/cmd/cli_create.cpp#L300) | 读取下一编号并发起条件事务。 |
| [失败响应](../../src/cmd/cli_create.cpp#L317) | 按返回范围区分同名冲突与父镜像变化。 |

[回到总图](#map)　·　[第 12 章](12-images.md)　·　[第 17 章](17-csi.md)

<a id="role-k"></a>

## etcd 契约 · 版本与订阅

控制面　/　[键空间](#layer-k1)

[![etcd 契约内部职责](images/role-K.svg)](images/role-K.svg)

**etcd → 状态客户端**　[交付配置键值](../../src/client/etcd_state_client.cpp#L487)。解析后供本地映射使用。

<a id="layer-k1"></a>

### 键空间

| 实现入口 | 状态、条件和交接 |
|---|---|
| [布局事务](../../mon/mon.js#L1073) | 比较主租约与布局修订号，成功分支写入配置。 |
| [状态订阅](../../src/client/etcd_state_client.cpp#L487) | 客户端解析键值，服务内部复制策略不在本仓展开。 |

[回到总图](#map)　·　[第 01 章](01-monitor.md)　·　[第 02 章](02-placement.md)　·　[第 07 章](07-recovery.md)　·　[第 12 章](12-images.md)

<a id="role-m"></a>

## Monitor · 池布局与主选择

控制面　/　[布局计算](#layer-m1)　·　[配置发布](#layer-m2)

[![Monitor内部职责](images/role-M.svg)](images/role-M.svg)

**save_pg_config → etcd**　[提交布局和比较条件](../../mon/mon.js#L1093)。租约与修订号都匹配才有机会写入。

**etcd → save_pg_config**　[返回比较结果](../../mon/mon.js#L1093)，再看[接收后的处理](../../mon/mon.js#L1095)。

<a id="layer-m1"></a>

### 布局计算

| 实现入口 | 状态、条件和交接 |
|---|---|
| [osd_tree](../../mon/osd_tree.js#L279) | 去除显式不兼容的叶节点。 |
| [pg_gen](../../mon/pg_gen.js#L95) | 在存活候选中权衡保留旧主与均衡。 |

<a id="layer-m2"></a>

### 配置发布

| 实现入口 | 状态、条件和交接 |
|---|---|
| [mon.js](../../mon/mon.js#L183) | 接管后核对已存统计，触发重算。 |
| [save_pg_config](../../mon/mon.js#L1073) | 向事务追加比较条件，避免覆盖未观察的更新。 |

[回到总图](#map)　·　[第 01 章](01-monitor.md)　·　[第 02 章](02-placement.md)

<a id="role-f"></a>

## NFS 代理 · RPC 分派与文件状态

数据面 · 接入和寻址　/　[协议分派](#layer-f1)　·　[文件操作](#layer-f2)

[![NFS 代理内部职责](images/role-F.svg)](images/role-F.svg)

**nfs_do_fsync → Cluster Client**　[提交 OSD_OP_SYNC](../../src/nfs/nfs_kv_write.cpp#L563)。回调保存结果并恢复原状态机。

**Cluster Client → nfs_do_fsync**　[回调交回同步结果](../../src/nfs/nfs_kv_write.cpp#L553)，再看[接收后的处理](../../src/nfs/nfs_kv_write.cpp#L560)。

<a id="layer-f1"></a>

### 协议分派

| 实现入口 | 状态、条件和交接 |
|---|---|
| [nfs_proxy](../../src/nfs/nfs_proxy.cpp#L1800) | 把解码后的请求交给注册处理器，按返回值记引用。 |

<a id="layer-f2"></a>

### 文件操作

| 实现入口 | 状态、条件和交接 |
|---|---|
| [nfs_kv_write](../../src/nfs/nfs_kv_write.cpp#L1445) | 区分共享空间和独占文件的地址。 |
| [nfs_do_fsync](../../src/nfs/nfs_kv_write.cpp#L545) | 在同步回调中保存结果，再恢复原状态机。 |

[回到总图](#map)　·　[第 15 章](15-rpc.md)　·　[第 16 章](16-files.md)

<a id="role-v"></a>

## KV 库 · 索引块与条件写

数据面 · 接入和寻址　/　[版本更新](#layer-v1)

[![KV 库内部职责](images/role-V.svg)](images/role-V.svg)

**kv_db → Cluster Client**　[请求条件写](../../src/kv/kv_db.cpp#L2030)。版本冲突触发重新定位。

<a id="layer-v1"></a>

### 版本更新

| 实现入口 | 状态、条件和交接 |
|---|---|
| [kv_db](../../src/kv/kv_db.cpp#L1952) | 根据块所在区域的已知版本生成条件写。 |
| [place_again](../../src/kv/kv_db.cpp#L2105) | 发生冲突后按对齐条件重新放置或重读。 |

[回到总图](#map)　·　[第 14 章](14-kv.md)　·　[第 15 章](15-rpc.md)

<a id="role-c"></a>

## Cluster Client · 镜像区间与分片

数据面 · 接入和寻址　/　[分片执行](#layer-c1)　·　[发送选择](#layer-c2)

[![Cluster Client内部职责](images/role-C.svg)](images/role-C.svg)

**try_send → Messenger**　[发送分片请求](../../src/client/cluster_client.cpp#L2203)。默认回调按分片找回父操作。

**Messenger → try_send**　[调用分片完成处理器](../../src/client/msgr_receive.cpp#L815)，再看[接收后的处理](../../src/client/cluster_client.cpp#L2197)。

<a id="layer-c1"></a>

### 分片执行

| 实现入口 | 状态、条件和交接 |
|---|---|
| [slice_rw](../../src/client/cluster_client.cpp#L1940) | 按逻辑条带拆分，记录父请求和 PG。 |
| [continue_rw](../../src/client/cluster_client.cpp#L1836) | 区分可重试错误和必须重切的布局变化。 |

<a id="layer-c2"></a>

### 发送选择

| 实现入口 | 状态、条件和交接 |
|---|---|
| [try_send](../../src/client/cluster_client.cpp#L2203) | 把每片的消息交给发送队列，由回调回到父操作。 |

[回到总图](#map)　·　[第 03 章](03-split.md)　·　[第 04 章](04-transport.md)　·　[第 05 章](05-read.md)　·　[第 06 章](06-write.md)　·　[第 13 章](13-devices.md)　·　[第 14 章](14-kv.md)　·　[第 16 章](16-files.md)

<a id="role-b"></a>

## 块设备前端 · 请求头与数据区

数据面 · 接入和寻址　/　[协议接入](#layer-b1)

[![块设备前端内部职责](images/role-B.svg)](images/role-B.svg)

**NBD 写入口 → Cluster Client**　[提交可写请求](../../src/client/nbd_proxy.cpp#L1840)。按名打开只读镜像时直接回调错误。

<a id="layer-b1"></a>

### 协议接入

| 实现入口 | 状态、条件和交接 |
|---|---|
| [nbd_proxy](../../src/client/nbd_proxy.cpp#L1798) | 按请求类型决定是否继续接收载荷。 |
| [只读保护](../../src/client/nbd_proxy.cpp#L1829) | 写数据收齐后，检查按名字打开的镜像是否只读。 |

[回到总图](#map)　·　[第 13 章](13-devices.md)　·　[第 17 章](17-csi.md)

<a id="role-l"></a>

## 事件循环 · 完成槽与回调

数据面 · 执行与设备　/　[事件消费](#layer-l1)

[![事件循环内部职责](images/role-L.svg)](images/role-L.svg)

**ring_loop → 完成回调**　[按 user_data 找回上下文](../../src/util/ringloop.cpp#L169)。末次通知才允许复用槽位。

<a id="layer-l1"></a>

### 事件消费

| 实现入口 | 状态、条件和交接 |
|---|---|
| [ring_loop](../../src/util/ringloop.cpp#L169) | 仍会收到通知时保留原槽位。 |
| [最终回调](../../src/util/ringloop.cpp#L196) | 把需要的上下文移至局部对象，允许回调复用槽位。 |

[回到总图](#map)　·　[第 04 章](04-transport.md)　·　[第 09 章](09-heap.md)　·　[第 11 章](11-loop.md)

<a id="role-s"></a>

## Blockstore · 本地版本与持久化

数据面 · 执行与设备　/　[格式选择](#layer-s1)　·　[并列实现](#layer-s2)

[![Blockstore内部职责](images/role-S.svg)](images/role-S.svg)

**blockstore_i::create → Heap 或 v1**　[按格式构造实例](../../src/blockstore/blockstore.cpp#L10)。同一实例只进入一套实现。

<a id="layer-s1"></a>

### 格式选择

| 实现入口 | 状态、条件和交接 |
|---|---|
| [blockstore_i](../../src/blockstore/blockstore.cpp#L10) | 根据 meta_format 返回一个实例，构造后仍需完成设备初始化。 |

<a id="layer-s2"></a>

### 并列实现

| 实现入口 | 状态、条件和交接 |
|---|---|
| [Heap](../../src/blockstore/blockstore_sync.cpp#L176) | 检查未同步写和在途同步，两者都结束才可快速完成。 |
| [v1](../../src/blockstore/v1/rollback.cpp#L50) | 依据脏记录状态决定等待、同步或拒绝回滚。 |

[回到总图](#map)　·　[第 06 章](06-write.md)　·　[第 08 章](08-engine.md)　·　[第 09 章](09-heap.md)　·　[第 10 章](10-journal.md)

<a id="role-o"></a>

## OSD · 对象版本与副本

数据面 · 执行与设备　/　[主请求](#layer-o1)　·　[副本执行](#layer-o2)　·　[恢复](#layer-o3)

[![OSD内部职责](images/role-O.svg)](images/role-O.svg)

**主写入 → primary_subops**　[提交带版本的子操作](../../src/osd/osd_primary_write.cpp#L424)。结果收齐再检查拓扑和错误。

**primary_subops → 主写入**　[收齐后恢复主请求](../../src/osd/osd_primary_subops.cpp#L763)，再看[接收后的处理](../../src/osd/osd_primary_write.cpp#L433)。

<a id="layer-o1"></a>

### 主请求

| 实现入口 | 状态、条件和交接 |
|---|---|
| [链式读取](../../src/osd/osd_primary_chain.cpp#L56) | 先合并位图，确定还要从哪些父层取数据。 |
| [主写入](../../src/osd/osd_primary_write.cpp#L413) | 在发送前复查 PG 和目标版本。 |

<a id="layer-o2"></a>

### 副本执行

| 实现入口 | 状态、条件和交接 |
|---|---|
| [primary_subops](../../src/osd/osd_primary_subops.cpp#L763) | 收齐成功和错误后恢复父操作。 |
| [secondary](../../src/osd/osd_secondary.cpp#L405) | 从端把请求提交给本机块存储。 |

<a id="layer-o3"></a>

### 恢复

| 实现入口 | 状态、条件和交接 |
|---|---|
| [peering](../../src/osd/osd_peering.cpp#L452) | 证据不足时保留不完整状态。 |
| [flush](../../src/osd/osd_flush.cpp#L175) | 批次回收后根据错误和 PG 状态决定下一步。 |

[回到总图](#map)　·　[第 03 章](03-split.md)　·　[第 05 章](05-read.md)　·　[第 06 章](06-write.md)　·　[第 07 章](07-recovery.md)　·　[第 08 章](08-engine.md)　·　[第 10 章](10-journal.md)

<a id="role-n"></a>

## Messenger · 收发与连接引用

数据面 · 执行与设备　/　[消息传输](#layer-n1)

[![Messenger内部职责](images/role-N.svg)](images/role-N.svg)

**直收路径 → handle_finished_op**　[接收列表清空后请求检查](../../src/client/msgr_receive.cpp#L756)。本批收完未必整包到齐，仍须检查逻辑长度与已启用的校验。

从[完整性判断](../../src/client/msgr_receive.cpp#L1439)回查，若本批仅收到了前半个包，函数也可以返回 true。此时消息仍留在接收端等待后半包。

<a id="layer-n1"></a>

### 消息传输

| 实现入口 | 状态、条件和交接 |
|---|---|
| [handle_send](../../src/client/msgr_send.cpp#L1096) | 仅在 more 为假时减少发送引用。 |
| [handle_finished_op](../../src/client/msgr_receive.cpp#L1439) | 校验头和负载是否收齐，决定能否分派。 |

[回到总图](#map)　·　[第 04 章](04-transport.md)　·　[第 11 章](11-loop.md)

<a id="questions"></a>

## 从实现反查系统位置

先选正在看的文件和判断。左边回到组件，中间直达源码，右边回到完整场景。

| 位置 | 核对判断 | 场景 |
|---|---|
| [Monitor / 配置发布](#layer-m2) | [mon.js · 主租约和配置修订号都满足吗](../../mon/mon.js#L1073) | [01　谁有权改写集群布局？](01-monitor.md) |
| [Monitor / 布局计算](#layer-m1) | [pg_gen.js · 允许迁主、best 本轮未接新主且旧主在本池至少多管 2 个主 PG 吗](../../mon/pg_gen.js#L95) | [02　为什么可用磁盘未必能当主副本？](02-placement.md) |
| [Cluster Client / 分片执行](#layer-c1) | [cluster_client.cpp · 是否要求按新布局重新切片](../../src/client/cluster_client.cpp#L1836) | [03　一次 12 KiB 写入为什么有两个结果？](03-split.md) |
| [Messenger / 消息传输](#layer-n1) | [msgr_send.cpp · 本次通知之后还有通知吗](../../src/client/msgr_send.cpp#L1096) | [04　发送完成后，缓冲区归谁？](04-transport.md) |
| [OSD / 主请求](#layer-o1) | [osd_primary_chain.cpp · 该 PG 是否仍处于活动状态](../../src/osd/osd_primary_chain.cpp#L79) | [05　读快照时，缺失的区间去哪里找？](05-read.md) |
| [OSD / 主请求](#layer-o1) | [osd_primary_write.cpp · 收齐后 PG 还是 ACTIVE 吗](../../src/osd/osd_primary_write.cpp#L433) | [06　主副本何时能给写请求回包？](06-write.md) |
| [OSD / 恢复](#layer-o3) | [osd_flush.cpp · 此时 PG 是否仍在活动](../../src/osd/osd_flush.cpp#L175) | [07　副本重连后，为什么还不能马上提供服务？](07-recovery.md) |
| [Blockstore / 格式选择](#layer-s1) | [blockstore.cpp · meta_format 是否等于 HEAP 常量](../../src/blockstore/blockstore.cpp#L10) | [08　本地请求进入哪一套存储引擎？](08-engine.md) |
| [Blockstore / 并列实现](#layer-s2) | [blockstore_sync.cpp · fsyncs_inflight 是否归零](../../src/blockstore/blockstore_sync.cpp#L176) | [09　所有计数都清零后，还有什么要等？](09-heap.md) |
| [Blockstore / 并列实现](#layer-s2) | [rollback.cpp · 哪种情况要等，哪种情况拒绝](../../src/blockstore/v1/rollback.cpp#L50) | [10　旧格式如何决定哪个版本可以读？](10-journal.md) |
| [事件循环 / 事件消费](#layer-l1) | [ringloop.cpp · 本条是否带 IORING_CQE_F_MORE](../../src/util/ringloop.cpp#L169) | [11　为什么要在回调之前归还槽位？](11-loop.md) |
| [vitastor-cli / 镜像创建](#layer-a1) | [cli_create.cpp · 事务失败后，名字键是否已有值](../../src/cmd/cli_create.cpp#L317) | [12　两个管理员同时建同名镜像会怎样？](12-images.md) |
| [块设备前端 / 协议接入](#layer-b1) | [nbd_proxy.cpp · 当前监视配置是否禁止写入](../../src/client/nbd_proxy.cpp#L1829) | [13　块设备前端什么时候可以提交写入？](13-devices.md) |
| [KV 库 / 版本更新](#layer-v1) | [kv_db.cpp · 块偏移是否落在分配边界](../../src/kv/kv_db.cpp#L2105) | [14　两个写者为什么不能直接覆盖同一索引块？](14-kv.md) |
| [NFS 代理 / 协议分派](#layer-f1) | [nfs_proxy.cpp · 处理器是否返回非零引用标志](../../src/nfs/nfs_proxy.cpp#L1800) | [15　NFS 代理何时可以释放 RPC 消息？](15-rpc.md) |
| [NFS 代理 / 文件操作](#layer-f2) | [nfs_kv_write.cpp · 写成功且要求稳定，又未即时提交吗](../../src/nfs/nfs_kv_write.cpp#L1445) | [16　稳定写为什么会多一次同步？](16-files.md) |
| [CSI / 服务接口](#layer-i1) | [controllerserver.go · 原镜像能否覆盖申请容量](../../csi/src/controllerserver.go#L323) | [17　卷已经创建，为什么 Pod 还看不见？](17-csi.md) |

静态走读基线为 [77c4def47d](https://github.com/JeffPhoneix/mastering-storage-vitastor/tree/77c4def47d8c2c083a71be3fe881723ab08f67bb)。源码链接指向本阅读分支，点击图片可放大。 图中覆盖本书所读生产路径。外部系统只说明可见接口，未依据部署配置推断实例数量。

[返回首页](README.md)　·　[图与版本记录](../.repo-knowledge/README.md)
