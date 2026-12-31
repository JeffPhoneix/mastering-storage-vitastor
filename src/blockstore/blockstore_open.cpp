// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include <sys/file.h>
#include <stdexcept>
#include "blockstore_impl.h"

// OSD 更新运行配置时使用此入口，保留已经打开的设备和启动布局。
void blockstore_impl_t::parse_config(blockstore_config_t & config)
{
    // 传入 false，使解析在在线选项处理完毕后返回。
    return parse_config(config, false);
}

// 构造和在线更新共用配置解析，只有首次初始化才检查设备级约束。
void blockstore_impl_t::parse_config(blockstore_config_t & config, bool init)
{
    // Online-configurable options:
    // 读取刷写协程上限，刷写器构造时按该数量分配协程数组。
    max_flusher_count = strtoull(config["max_flusher_count"].c_str(), NULL, 10);
    // 新配置未给出有效非零上限时，先兼容旧的协程数量选项。
    if (!max_flusher_count)
    {
        // 旧选项只补充上限，不覆盖已经设置的 max_flusher_count。
        max_flusher_count = strtoull(config["flusher_count"].c_str(), NULL, 10);
    }
    // 刷写器以该下限作为初始并行度和缩减协程时的最低目标。
    min_flusher_count = strtoull(config["min_flusher_count"].c_str(), NULL, 10);
    // 按意图写完成笔数设置零号刷写协程推进同步边界的间隔。
    journal_trim_interval = strtoull(config["journal_trim_interval"].c_str(), NULL, 10);
    // 常规刷写在待压实队列长度超过这个条目数时启动。
    flusher_start_threshold = strtoull(config["flusher_start_threshold"].c_str(), NULL, 10);
    // 新写进入状态机前要检查当前写深度是否已达到此上限。
    max_write_iodepth = strtoull(config["max_write_iodepth"].c_str(), NULL, 10);
    // 仅这三种真值开启日志小写的延迟应答。
    throttle_small_writes = config["throttle_small_writes"] == "true" || config["throttle_small_writes"] == "1" || config["throttle_small_writes"] == "yes";
    // 目标每秒操作数决定小写限流公式中的单笔固定时间。
    throttle_target_iops = strtoull(config["throttle_target_iops"].c_str(), NULL, 10);
    // 目标带宽按 MiB/s 解析，限流时再结合实际写入字节数折算。
    throttle_target_mbs = strtoull(config["throttle_target_mbs"].c_str(), NULL, 10);
    // 写深度超过目标并行度后，按两者比例放大目标耗时。
    throttle_target_parallelism = strtoull(config["throttle_target_parallelism"].c_str(), NULL, 10);
    // 目标时间比实际耗时多出超过该微秒数时才值得设置定时器。
    throttle_threshold_us = strtoull(config["throttle_threshold_us"].c_str(), NULL, 10);
    // 控制小写覆盖部分校验块时是否在压实期间补齐并更新校验。
    perfect_csum_update = config["perfect_csum_update"] == "true" || config["perfect_csum_update"] == "1" || config["perfect_csum_update"] == "yes";
    // 元数据加载时由该开关决定是否允许堆跳过损坏条目。
    skip_corrupted_meta_entries = config["skip_corrupted_meta_entries"] == "true" || config["skip_corrupted_meta_entries"] == "1" || config["skip_corrupted_meta_entries"] == "yes";
    // 未提供该字段时保留原值，显式填写零则会写入零。
    if (config["autosync_writes"] != "")
    {
        // 保存配置的自动同步写入笔数，此处不触发同步。
        autosync_writes = strtoull(config["autosync_writes"].c_str(), NULL, 10);
    }
    // 新旧两个上限选项均为零时使用默认协程容量。
    if (!max_flusher_count)
    {
        // 默认最多为刷写器准备 256 个协程槽位。
        max_flusher_count = 256;
    }
    // 未设置最小并行度时至少保留一个刷写协程。
    if (!min_flusher_count)
    {
        min_flusher_count = 1;
    }
    // 零间隔回退到每累计 4096 笔意图写检查一次同步进度。
    if (!journal_trim_interval)
    {
        journal_trim_interval = 4096;
    }
    // 阈值为零时使用 32，常规队列长度须超过该值才触发。
    if (!flusher_start_threshold)
    {
        flusher_start_threshold = 32;
    }
    // 避免零深度阻止所有新写进入，缺省允许 128 笔写并行推进。
    if (!max_write_iodepth)
    {
        max_write_iodepth = 128;
    }
    // 限流公式需要用操作数作除数，零值回退到每秒 100 次。
    if (!throttle_target_iops)
    {
        throttle_target_iops = 100;
    }
    // 带宽为零时使用 100 MiB/s，供按字节量估算传输时间。
    if (!throttle_target_mbs)
    {
        throttle_target_mbs = 100;
    }
    // 并行度为零时以单笔并行为基准计算写深度倍率。
    if (!throttle_target_parallelism)
    {
        throttle_target_parallelism = 1;
    }
    // 零阈值回退到 50 微秒，避免为很小的时间差安排延迟。
    if (!throttle_threshold_us)
    {
        throttle_threshold_us = 50;
    }
    // 在线更新到此结束，后面的设备布局和同步模式只在构造时确定。
    if (!init)
    {
        return;
    }
    // Offline-configurable options:
    // Common disk options
    // 先解析通用设备配置，后续对齐和立即提交检查依赖其中的块大小与同步开关。
    dsk.parse_config(config);
    // Parse
    // 启动配置显式指定真值时限制为只读服务。
    if (config["readonly"] == "true" || config["readonly"] == "1" || config["readonly"] == "yes")
    {
        // 请求入口、恢复写回、启动丢弃和后台刷写都会检查此标记。
        readonly = true;
    }
    // all 要求数据、日志和元数据三个区域都禁用显式 fsync。
    if (config["immediate_commit"] == "all")
    {
        // 记录全量立即提交模式，稍后统一校验设备同步配置。
        immediate_commit = IMMEDIATE_ALL;
    }
    // small 仅要求日志和元数据禁用 fsync，其他取值保留默认模式。
    else if (config["immediate_commit"] == "small")
    {
        // 选择小写立即提交模式，仍允许数据设备执行同步。
        immediate_commit = IMMEDIATE_SMALL;
    }
    // meta_buf_size 按字节指定恢复时每个读缓冲的容量。
    metadata_buf_size = strtoull(config["meta_buf_size"].c_str(), NULL, 10);
    // 限制启动期间并行复查写入和回写修正块的数量。
    meta_write_recheck_parallelism = strtoull(config["meta_write_recheck_parallelism"].c_str(), NULL, 10);
    log_level = strtoull(config["log_level"].c_str(), NULL, 10);
    // Validate
    // 缓冲小于 64 KiB 时采用默认大小，恰好 64 KiB 仍保留原值。
    if (metadata_buf_size < 65536)
    {
        // 默认单个缓冲为 4 MiB，恢复读取器会分配两份。
        metadata_buf_size = 4*1024*1024;
    }
    // 每批恢复读取必须容纳整数个元数据块，默认值也要经过此检查。
    if (metadata_buf_size % dsk.meta_block_size)
    {
        // 无法按完整元数据块分批时拒绝启动，不对用户值静默取整。
        throw std::runtime_error("metadata_buf_size should be a multiple of meta_block_size");
    }
    // 复查并行度为零时采用 16，避免写回循环始终触及零上限。
    if (!meta_write_recheck_parallelism)
    {
        meta_write_recheck_parallelism = 16;
    }
    // 任一立即提交模式下，只要日志或元数据仍需显式同步就拒绝配置。
    if (immediate_commit != IMMEDIATE_NONE && (!dsk.disable_journal_fsync || !dsk.disable_meta_fsync))
    {
        // 将两个必须同时满足的禁用条件报告给创建引擎的调用方。
        throw std::runtime_error("immediate_commit requires disable_journal_fsync and disable_meta_fsync");
    }
    // 全量立即提交还要求数据设备也无需显式 fsync。
    if (immediate_commit == IMMEDIATE_ALL && !dsk.disable_data_fsync)
    {
        // 数据设备仍要求同步时中止构造，不能按全量立即提交继续启动。
        throw std::runtime_error("immediate_commit=all requires disable_data_fsync");
    }
}
