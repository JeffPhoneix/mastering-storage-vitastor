// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "str_util.h"

#include "blockstore_impl.h"
#include "v1/impl.h"

// OSD 通过统一工厂选择本地存储引擎，返回实例后仍需事件循环完成磁盘恢复。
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
