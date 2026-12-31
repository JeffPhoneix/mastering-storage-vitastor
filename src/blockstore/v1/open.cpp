// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include <sys/file.h>
#include "impl.h"

namespace v1 {

// 上层重载配置时只更新运行期参数，保留已打开设备的布局。
void blockstore_impl_t::parse_config(blockstore_config_t & config)
{
    // 传入非初始化标志，使解析在固定设备选项之前返回。
    return parse_config(config, false);
}

// 先解析可在线调整的调度参数，首次构造时再确定磁盘和提交方式。
void blockstore_impl_t::parse_config(blockstore_config_t & config, bool init)
{
    // Online-configurable options:
    // 读取刷写协程的并发上限，供刷写器创建时确定容量。
    max_flusher_count = strtoull(config["max_flusher_count"].c_str(), NULL, 10);
    // 新配置项缺失或解析为零时兼容旧的协程数量设置。
    if (!max_flusher_count)
    {
        // 从旧配置项取得并发上限，仍为零时稍后使用默认值。
        max_flusher_count = strtoull(config["flusher_count"].c_str(), NULL, 10);
    }
    // 读取刷写器启动及调节并发时采用的最小协程数。
    min_flusher_count = strtoull(config["min_flusher_count"].c_str(), NULL, 10);
    // 按刷回次数设置周期性推进日志回收的间隔。
    journal_trim_interval = strtoull(config["journal_trim_interval"].c_str(), NULL, 10);
    // 读取允许同时占用写入流程的请求数量上限。
    max_write_iodepth = strtoull(config["max_write_iodepth"].c_str(), NULL, 10);
    // 显式启用小写限速后，写完成路径才会计算额外应答延迟。
    throttle_small_writes = config["throttle_small_writes"] == "true" || config["throttle_small_writes"] == "1" || config["throttle_small_writes"] == "yes";
    // 配置目标每秒操作数，用于估算单次写入的固定时间成本。
    throttle_target_iops = strtoull(config["throttle_target_iops"].c_str(), NULL, 10);
    // 配置目标吞吐量，限速计算按每秒兆二进制字节换算传输时间。
    throttle_target_mbs = strtoull(config["throttle_target_mbs"].c_str(), NULL, 10);
    // 设置目标并发数，实际写深度超过它时放大参考耗时。
    throttle_target_parallelism = strtoull(config["throttle_target_parallelism"].c_str(), NULL, 10);
    // 设置值得安排延迟定时器的最小时间差，单位为微秒。
    throttle_threshold_us = strtoull(config["throttle_threshold_us"].c_str(), NULL, 10);
    // 自动同步项未提供时保留当前值，显式填写零则可以关闭按数量触发。
    if (config["autosync_writes"] != "")
    {
        // 以排队写请求数作为追加内部同步的判断阈值。
        autosync_writes = strtoull(config["autosync_writes"].c_str(), NULL, 10);
    }
    // 新旧上限配置都没有给出有效非零值时采用默认容量。
    if (!max_flusher_count)
    {
        // 默认最多为刷写器配置二百五十六个协程位置。
        max_flusher_count = 256;
    }
    // 下限未设置或此时已经处于专用刷回模式时采用单协程下限。
    if (!min_flusher_count || journal.flush_journal)
    {
        // 保证刷写器的最小并发数至少有一个默认工作位置。
        min_flusher_count = 1;
    }
    // 裁剪间隔为零时恢复按次数触发的默认行为。
    if (!journal_trim_interval)
    {
        // 默认累计五百一十二次刷回后检查周期性裁剪。
        journal_trim_interval = 512;
    }
    // 写深度上限未给出非零值时采用默认限制。
    if (!max_write_iodepth)
    {
        // 默认允许一百二十八个请求同时占用写深度。
        max_write_iodepth = 128;
    }
    // 目标操作数为零时补入可用于耗时除法的默认值。
    if (!throttle_target_iops)
    {
        // 固定成本默认按每秒一百次操作估算。
        throttle_target_iops = 100;
    }
    // 目标吞吐量为零时补入非零带宽，避免限速计算除零。
    if (!throttle_target_mbs)
    {
        // 默认按每秒一百兆二进制字节估算传输成本。
        throttle_target_mbs = 100;
    }
    // 目标并发为零时不能计算超额并发比例。
    if (!throttle_target_parallelism)
    {
        // 默认以一个并行请求作为限速参考基准。
        throttle_target_parallelism = 1;
    }
    // 未设置非零时间差时使用默认的定时器触发门槛。
    if (!throttle_threshold_us)
    {
        // 默认仅在额外等待超过五十微秒时延迟应答。
        throttle_threshold_us = 50;
    }
    // 在线重载到此结束，不重新解释已在使用的设备和缓存布局。
    if (!init)
    {
        // 保留现有只读模式、同步开关以及日志游标。
        return;
    }
    // Offline-configurable options:
    // Common disk options
    // 首次启动先由磁盘对象解析设备路径、偏移和块大小等公共参数。
    dsk.parse_config(config);
    // Parse
    // 识别只读配置，限制后续入队操作及后台写盘行为。
    if (config["readonly"] == "true" || config["readonly"] == "1" || config["readonly"] == "yes")
    {
        // 只读实例不执行正常刷回和启动丢弃。
        readonly = true;
    }
    // 检查是否允许略过数据设备的显式同步。
    if (config["disable_data_fsync"] == "true" || config["disable_data_fsync"] == "1" || config["disable_data_fsync"] == "yes")
    {
        // 大写同步阶段可据此跳过数据设备同步请求。
        disable_data_fsync = true;
    }
    // 独立读取元数据设备的显式同步策略。
    if (config["disable_meta_fsync"] == "true" || config["disable_meta_fsync"] == "1" || config["disable_meta_fsync"] == "yes")
    {
        // 刷回更新元数据时据此决定是否等待设备同步。
        disable_meta_fsync = true;
    }
    // 读取日志设备是否免于单独发起显式同步。
    if (config["disable_journal_fsync"] == "true" || config["disable_journal_fsync"] == "1" || config["disable_journal_fsync"] == "yes")
    {
        // 日志写完后可按此设置跳过日志设备同步阶段。
        disable_journal_fsync = true;
    }
    // 识别只回放并刷空日志的专用启动模式。
    if (config["flush_journal"] == "true" || config["flush_journal"] == "1" || config["flush_journal"] == "yes")
    {
        // Only flush journal and exit
        // 恢复结束后主循环将转入专用刷回阶段，完成后由刷写器退出。
        journal.flush_journal = true;
    }
    // 全部立即提交要求大小写都能在写入流程内满足同步语义。
    if (config["immediate_commit"] == "all")
    {
        // 将所有写入交给立即提交路径，后面还要核对设备同步开关。
        immediate_commit = IMMEDIATE_ALL;
    }
    // 仅小写立即提交时，大写仍需走后续同步批次。
    else if (config["immediate_commit"] == "small")
    {
        // 选择日志小写立即提交模式，保留大写的数据设备同步流程。
        immediate_commit = IMMEDIATE_SMALL;
    }
    // 按字节读取启动扫描元数据时单个缓冲的容量。
    metadata_buf_size = strtoull(config["meta_buf_size"].c_str(), NULL, 10);
    // 除非明确关闭，默认在内存保留完整的元数据区域。
    inmemory_meta = config["inmemory_metadata"] != "false" && config["inmemory_metadata"] != "0" &&
        config["inmemory_metadata"] != "no";
    // 按槽数配置日志记录扇区缓冲环，后续按日志块大小换算字节。
    journal.sector_count = strtoull(config["journal_sector_buffer_count"].c_str(), NULL, 10);
    // 启用后日志预检会避免重复覆盖已经写过的同一扇区。
    journal.no_same_sector_overwrites = config["journal_no_same_sector_overwrites"] == "true" ||
        config["journal_no_same_sector_overwrites"] == "1" || config["journal_no_same_sector_overwrites"] == "yes";
    // 除非显式关闭，默认把整个日志区保存在内存中。
    journal.inmemory = config["inmemory_journal"] != "false" && config["inmemory_journal"] != "0" &&
        config["inmemory_journal"] != "no";
    log_level = strtoull(config["log_level"].c_str(), NULL, 10);
    // Validate
    // 缓冲环至少需要两个槽，才能区分当前追加槽和下一可用槽。
    if (journal.sector_count < 2)
    {
        // 配置不足两个槽时改用三十二个日志缓冲槽。
        journal.sector_count = 32;
    }
    // 元数据扫描缓冲小于六万五千五百三十六字节时使用默认容量。
    if (metadata_buf_size < 65536)
    {
        // 默认每个元数据扫描缓冲为四兆二进制字节。
        metadata_buf_size = 4*1024*1024;
    }
    // 元数据和数据指向同一设备时统一两者的显式同步策略。
    if (dsk.meta_device == dsk.data_device)
    {
        // 以数据设备配置覆盖单独指定的元数据同步开关。
        disable_meta_fsync = disable_data_fsync;
    }
    // 日志与元数据设备同名时继续沿用元数据设备的同步策略。
    if (dsk.journal_device == dsk.meta_device)
    {
        // 若三区共用设备，此处也会继承前面确定的数据同步开关。
        disable_journal_fsync = disable_meta_fsync;
    }
    // 任一立即提交模式都要求日志写入后无需再发显式同步。
    if (immediate_commit != IMMEDIATE_NONE && !disable_journal_fsync)
    {
        // 日志同步仍开启时拒绝该配置，避免写完成即确认的前提不成立。
        throw std::runtime_error("immediate_commit requires disable_journal_fsync");
    }
    // 全部立即提交还要求重定向数据写无需额外的数据设备同步。
    if (immediate_commit == IMMEDIATE_ALL && !disable_data_fsync)
    {
        // 数据同步条件不满足时抛出配置异常，终止实例构造。
        throw std::runtime_error("immediate_commit=all requires disable_journal_fsync and disable_data_fsync");
    }
    // init some fields
    // 将磁盘配置的日志块字节数作为记录扇区大小。
    journal.block_size = dsk.journal_block_size;
    // 空日志的首个可分配位置跳过保存起始信息的第一块。
    journal.next_free = dsk.journal_block_size;
    // 初始占用起点与空闲游标相同，实际位置由回放恢复。
    journal.used_start = dsk.journal_block_size;
    // no free space because sector is initially unmapped
    // 初始槽还未映射，先把块内游标设到末尾以强制首次选槽。
    journal.in_sector_pos = dsk.journal_block_size;
}

// 设备打开后计算区域长度，并按常驻策略分配元数据和日志缓存。
void blockstore_impl_t::calc_lengths()
{
    // 依据实际设备容量核定各区边界、数据块数和元数据区大小。
    dsk.calc_lengths();
    // 保存环形日志总字节长度，后续分配和回绕以此为界。
    journal.len = dsk.journal_len;
    // 采用最终磁盘布局中的日志块字节数。
    journal.block_size = dsk.journal_block_size;
    // 记录日志区在设备上的起始字节偏移，提交时加到区内位置上。
    journal.offset = dsk.journal_offset;
    // 完整元数据常驻时为整个元数据区一次性分配内存。
    if (inmemory_meta)
    {
        // 按设备读写要求对齐缓冲，容量取最终元数据区域字节数。
        metadata_buffer = memalign(MEM_ALIGNMENT, dsk.meta_area_size);
        // 无法取得完整元数据缓存时不能继续采用常驻模式。
        if (!metadata_buffer)
            // 带上所需容量抛出异常，由外层构造路径关闭已打开的设备。
            throw std::runtime_error("Failed to allocate memory for the metadata ("+std::to_string(dsk.meta_area_size/1024/1024)+" MB)");
    }
    // 元数据不常驻但使用位图或校验时，仍需保留逐块位图缓存。
    else if (dsk.clean_entry_bitmap_size || dsk.data_csum_type)
    {
        // 每个数据块连续预留内部有效位图和外部位图两份空间。
        clean_bitmaps = (uint8_t*)malloc(dsk.block_count * 2 * dsk.clean_entry_bitmap_size);
        // 精简位图缓存分配失败时终止布局初始化。
        if (!clean_bitmaps)
        {
            // 按块数和双位图大小报告所需容量，交由构造调用者处理异常。
            throw std::runtime_error(
                "Failed to allocate memory for the metadata sparse write bitmap ("+
                std::to_string(dsk.block_count * 2 * dsk.clean_entry_bitmap_size / 1024 / 1024)+" MB)"
            );
        }
    }
    // 日志常驻时直接为完整环形日志建立对齐镜像。
    if (journal.inmemory)
    {
        // 按实际日志区总字节数分配，便于回放后直接从内存读取载荷。
        journal.buffer = memalign(MEM_ALIGNMENT, journal.len);
        // 完整日志镜像缺失时无法继续走内存日志路径。
        if (!journal.buffer)
            // 将所需日志容量随分配异常传给上层。
            throw std::runtime_error("Failed to allocate memory for journal ("+std::to_string(journal.len/1024/1024)+" MB)");
    }
    // 日志不常驻时仅保留用于追加和提交记录的扇区缓冲环。
    else
    {
        // 以槽数乘单个日志块字节数，分配连续且对齐的扇区缓冲。
        journal.sector_buf = (uint8_t*)memalign(MEM_ALIGNMENT, journal.sector_count * dsk.journal_block_size);
        // 无法建立扇区环时不能准备日志写请求。
        if (!journal.sector_buf)
            // 抛出内存分配异常，停止创建旧格式实例。
            throw std::bad_alloc();
    }
    // 两种日志模式都需要逐槽状态表，清零后初始无脏标记和在途写引用。
    journal.sector_info = (journal_sector_info_t*)calloc(journal.sector_count, sizeof(journal_sector_info_t));
    // 缺少状态表就无法判断槽位复用和写完成依赖。
    if (!journal.sector_info)
    {
        // 将状态表分配失败交给外层构造异常路径处理。
        throw std::bad_alloc();
    }
}

}
