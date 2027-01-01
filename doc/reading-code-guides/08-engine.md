# 08　本地请求进入哪一套存储引擎？

[上一篇](07-recovery.md) · [目录](README.md) · [下一篇](09-heap.md)

[交接依据](architecture.md#arrows)　/　[S Blockstore 详图](images/role-S.svg)　/　[S1 格式选择](architecture.md#layer-s1)　｜　相关角色　[OSD](architecture.md#role-o)

[![Vitastor 系统定位 · Blockstore](images/loc-08.svg)](images/loc-08.svg)

服务端把对象请求交到本地块存储接口。先在工厂处选定格式，再沿同一实例追踪。两套实现都进入生产库，读代码时不能把堆格式的元数据初始化接到旧日志引擎的回放流程。

[![S1 格式选择 · meta_format 是否等于 HEAP 常量](images/08.svg)](images/08.svg)

同名函数在两套后端里都有实现。先用工厂选定实际类型，再读它的初始化和恢复路径，避免把旧格式的回滚条件套进堆格式。

从[在工厂处固定分支](../../src/blockstore/blockstore.cpp#L10)进入。对照[区分读与写队列](../../src/blockstore/blockstore_impl.cpp#L223)。

## 1　在工厂处固定分支

**[在工厂处固定分支 · blockstore.cpp L10–22](../../src/blockstore/blockstore.cpp#L10)**

<a href="../../src/blockstore/blockstore.cpp#L10">

```cpp
blockstore_i* blockstore_i::create(blockstore_config_t & config, ring_loop_i *ringloop, timerfd_manager_t *tfd)
{
    // 读取配置中的格式号，缺项会插入空串，空串或无法完整解析的值按零处理。
    auto meta_format = stoull_full(config["meta_format"]);
    // 只有格式 3 使用堆元数据，盘上超级块与配置是否一致留到初始化时核对。
    if (meta_format == BLOCKSTORE_META_FORMAT_HEAP)
        // 堆引擎借用 OSD 的事件循环和定时器，构造时打开设备并注册恢复入口。
        return new blockstore_impl_t(config, ringloop, tfd);
    // 零值、固定表格式和未知格式都先走旧引擎，由磁盘布局计算继续判定。
    else
        // 旧引擎负责格式 1 和 2，构造失败时异常交给 OSD 的初始化入口。
        return new v1::blockstore_impl_t(config, ringloop, tfd);
}
```

</a>

只有解析出的格式等于 BLOCKSTORE_META_FORMAT_HEAP 才选择堆实现。其余值走 v1 工厂分支。后续设备打开和盘头校验仍可能失败，创建对象不代表已经能够服务。

**换一个条件推演**　在两份实现中搜索相同的方法名之前，先记下工厂返回对象的命名空间。创建成功还需要后续设备校验。追查旧盘恢复应从 v1 索引开始，跳过堆格式的脏计数。

对照[区分读与写队列](../../src/blockstore/blockstore_impl.cpp#L223)，再回到[S1 格式选择](architecture.md#layer-s1)。

## 2　区分读与写队列

**[区分读与写队列 · blockstore_impl.cpp L223–238](../../src/blockstore/blockstore_impl.cpp#L223)**

<a href="../../src/blockstore/blockstore_impl.cpp#L223">

```cpp
int wr_st = 0;
// 读请求自行按对象版本和未完成写判断是否能取得数据。
if (op->opcode == BS_OP_READ)
{
    // 磁盘读安排好后也可返回 2，后续由在途读集合和完成回调接管。
    wr_st = dequeue_read(op);
}
// 普通写、稳定写、删除和带版本墓碑共用写状态机。
else if (op->opcode == BS_OP_WRITE || op->opcode == BS_OP_WRITE_STABLE ||
    op->opcode == BS_OP_DELETE || op->opcode == BS_OP_TOMBSTONE)
{
    // 新请求选择写入方式，已有进度的请求从上次暂停处继续。
    wr_st = dequeue_write(op);
    // 任何尚未出队的写都会让后面的 LIST 暂缓。
    has_unfinished_writes = has_unfinished_writes || (wr_st != 2);
}
```

</a>

堆实现把普通写、稳定写、删除和墓碑送入同一出队入口。返回值决定操作是否还留在提交队列。磁盘读可能已经移出提交队列，却仍须等异步回调，观察队列长度无法判断用户请求完成数。

## 回到调用现场

同样叫 blockstore_impl_t 的两个类型能互换阅读吗？

看命名空间和工厂实际返回的对象。v1 路径有自己的索引、日志和恢复步骤，堆格式的完成规则不能套用到它上面。

## 本章源码

- **041-存储引擎选择与磁盘格式**　[blockstore.cpp](../../src/blockstore/blockstore.cpp#L10) · [blockstore.h](../../src/blockstore/blockstore.h#L22) · [ondisk_formats.h](../../src/blockstore/ondisk_formats.h#L10)
- **042-设备布局与对齐**　[blockstore_disk.cpp](../../src/blockstore/blockstore_disk.cpp#L19) · [blockstore_disk.h](../../src/blockstore/blockstore_disk.h#L17)
- **043-堆格式队列和提交调度**　[blockstore_impl.cpp](../../src/blockstore/blockstore_impl.cpp#L11) · [blockstore_impl.h](../../src/blockstore/blockstore_impl.h#L26) · [blockstore_open.cpp](../../src/blockstore/blockstore_open.cpp#L9) · [blockstore_internal.h](../../src/blockstore/blockstore_internal.h#L7)
- **044-堆格式启动恢复**　[blockstore_init.cpp](../../src/blockstore/blockstore_init.cpp#L11) · [blockstore_init.h](../../src/blockstore/blockstore_init.h#L7)
- **045-堆元数据与版本索引**　[blockstore_heap.cpp](../../src/blockstore/blockstore_heap.cpp#L36)
- **046-堆字段和分配索引**　[blockstore_heap.h](../../src/blockstore/blockstore_heap.h#L19) · [multilist.cpp](../../src/blockstore/multilist.cpp#L13) · [multilist.h](../../src/blockstore/multilist.h#L11)

**关联阅读**　[09　所有计数都清零后，还有什么要等？](09-heap.md)　·　[回到 Blockstore](architecture.md#role-s)

[上一篇](07-recovery.md) · [目录](README.md) · [下一篇](09-heap.md)
