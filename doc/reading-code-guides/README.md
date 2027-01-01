# Vitastor 源码导读

**[交互式架构图集](vitastor-atlas.html)**　17 章 · 50 张图　｜　[下载单文件 HTML](https://github.com/JeffPhoneix/mastering-storage-vitastor/raw/refs/heads/reading-code-branch-master/doc/reading-code-guides/vitastor-atlas.html)

在 GitHub 文件页点右上角的 **Download raw file**，用浏览器打开下载的 `vitastor-atlas.html`。可离线切换章节、对照系统图与组件详图、放大图片。跳转正文和源码需要联网。

**[先读架构与组件分层](architecture.md)**　·　[按 C++ 类型找持有关系](classes.md)　·　[按判断找源码](architecture.md#questions)

从一笔跨条带写入开始。假设数据块为 128 KiB，位图粒度为 4 KiB，使用三副本，PG 条带宽度为 128 KiB，实际 PG 数为 8。客户端关闭写回，向普通镜像的 **124 KiB** 处写入 **12 KiB**。第一段落到 PG 1，第二段落到 PG 2。先追踪两份回调，再问设备上哪份版本能够经受重启。

[![Vitastor 系统分层与交互](images/00.svg)](images/00.svg)

[沿图中箭头查发起方、接收方和生效条件](architecture.md#arrows)

## 按组件查实现

| 职责区域 | 按角色进入独立详图 |
|---|---|
| 控制面 | [CSI](architecture.md#role-i)　·　[vitastor-cli](architecture.md#role-a)　·　[etcd 契约](architecture.md#role-k)　·　[Monitor](architecture.md#role-m) |
| 数据面 · 接入和寻址 | [NFS 代理](architecture.md#role-f)　·　[KV 库](architecture.md#role-v)　·　[Cluster Client](architecture.md#role-c)　·　[块设备前端](architecture.md#role-b) |
| 数据面 · 执行与设备 | [事件循环](architecture.md#role-l)　·　[Blockstore](architecture.md#role-s)　·　[OSD](architecture.md#role-o)　·　[Messenger](architecture.md#role-n) |

[![Vitastor 各组件内部分层总览](images/layers.svg)](images/layers.svg)

静态走读基线为 [77c4def47d](https://github.com/JeffPhoneix/mastering-storage-vitastor/tree/77c4def47d8c2c083a71be3fe881723ab08f67bb)。源码链接指向本阅读分支，点击图片可放大。

## 三条阅读路线

- **从一次写入入手**，读 [条带拆分](03-split.md)、[网络](04-transport.md)、[主副本](06-write.md)、[引擎选择](08-engine.md)，再回看 [读取](05-read.md)。
- **从故障入手**，读 [布局发布](01-monitor.md)、[选主](02-placement.md)、[副本恢复](07-recovery.md)，对照 [堆同步](09-heap.md) 与 [旧格式回滚](10-journal.md)。
- **从用户入口入手**，从 [CSI](17-csi.md)、[NFS](15-rpc.md) 或 [块设备](13-devices.md) 进入，区分卷、文件和对象的地址空间。

## 章节与源码范围

| 章节 | 层次 | 涵盖模块 |
|---|---|---|
| [01　谁有权改写集群布局？](01-monitor.md) | 控制面 | 001、002、003、004、005、006 |
| [02　为什么可用磁盘未必能当主副本？](02-placement.md) | 控制面 | 007、008、009、010、011 |
| [03　一次 12 KiB 写入为什么有两个结果？](03-split.md) | 客户端 | 012、013、014、015、016 |
| [04　发送完成后，缓冲区归谁？](04-transport.md) | 网络 | 017、018、019、020、021、022、023、024、025、026 |
| [05　读快照时，缺失的区间去哪里找？](05-read.md) | 主副本 | 027、028、029、030 |
| [06　主副本何时能给写请求回包？](06-write.md) | 主副本 | 031、032、033、034、035、036 |
| [07　副本重连后，为什么还不能马上提供服务？](07-recovery.md) | 恢复 | 037、038、039、040 |
| [08　本地请求进入哪一套存储引擎？](08-engine.md) | 单机存储 | 041、042、043、044、045、046 |
| [09　所有计数都清零后，还有什么要等？](09-heap.md) | 单机存储 | 047、048、049、050 |
| [10　旧格式如何决定哪个版本可以读？](10-journal.md) | 单机存储 | 051、052、053、054、055、056、057、058 |
| [11　为什么要在回调之前归还槽位？](11-loop.md) | 异步执行 | 059、060、061、062、063、064 |
| [12　两个管理员同时建同名镜像会怎样？](12-images.md) | 控制面 | 065、066、067、068、069、070、071、072、073 |
| [13　块设备前端什么时候可以提交写入？](13-devices.md) | 客户端 | 074、075、076、077 |
| [14　两个写者为什么不能直接覆盖同一索引块？](14-kv.md) | 键值引擎 | 078 |
| [15　NFS 代理何时可以释放 RPC 消息？](15-rpc.md) | 文件协议 | 079、080、081、082、083 |
| [16　稳定写为什么会多一次同步？](16-files.md) | 文件协议 | 084、085、086、087、088 |
| [17　卷已经创建，为什么 Pod 还看不见？](17-csi.md) | 卷控制 | 089、090、091 |

## 如何验证一次读写

在第 3 章演算两段偏移，逐段跟到第 6 章的成功和错误计数。假设 PG 1 已经写完、PG 2 的连接断开，再看客户端保留了哪些完成标志。若读取时链上有缺口，再去第 5 章查位图。重启后的版本依据要回到第 7 章和相应的单机引擎。

## 版本与边界

基于个人 fork 的 [原始提交](https://github.com/JeffPhoneix/mastering-storage-vitastor/commit/c606dfb3cf788fbb7108e38d06f0f0c3f6870fe5) 与 [注释定稿](https://github.com/JeffPhoneix/mastering-storage-vitastor/commit/d429dd0b59bd604842d980003afef7831652d5f6)。范围为 91 个模块、207 个核心文件。示例均为静态推演，未构建、运行服务或执行测试。实际设备时序和外部系统行为需要结合部署配置另行确认。源码摘录使用相对路径，位置索引保存在本目录的 source_refs.json。
