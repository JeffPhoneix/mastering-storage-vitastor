// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include <sys/file.h>
#include <sys/ioctl.h>
#include <unistd.h>

#include <stdexcept>

#include "blockstore.h"
#include "ondisk_formats.h"
#include "blockstore_disk.h"
#include "blockstore_heap.h"
#include "str_util.h"
#include "disk_util.h"
#include "allocator.h"

// 在引擎初始化时解析三区布局，先核对配置间的约束，设备扇区限制留待打开后核对。
void blockstore_disk_t::parse_config(std::map<std::string, std::string> & config)
{
    // Parse
    // 只有显式认可的真值才取消默认的设备排他锁。
    if (config["disable_device_lock"] == "true" || config["disable_device_lock"] == "1" || config["disable_device_lock"] == "yes")
    {
        // 后续三个打开入口都会据此跳过 flock。
        disable_flock = true;
    }
    // 暂存请求的日志字节数，等算出实际空间后再检查能否容纳。
    cfg_journal_size = parse_size(config["journal_size"]);
    // 数据设备是另外两个区域省略路径时最终共用的设备。
    data_device = config["data_device"];
    // 数据块位置以这个设备内字节偏移为基准。
    data_offset = parse_size(config["data_offset"]);
    // 非零请求会限制数据区长度，不能越过后续区域。
    cfg_data_size = parse_size(config["data_size"]);
    // 暂时保留空路径，以便按原始配置决定是否继承数据区的打开模式。
    meta_device = config["meta_device"];
    // 元数据头部从这个设备内字节位置开始。
    meta_offset = parse_size(config["meta_offset"]);
    // 数据块长同时决定可分配块数和每条记录的位图大小。
    data_block_size = parse_size(config["block_size"]);
    // 日志路径留空时，后面沿用元数据设备。
    journal_device = config["journal_device"];
    // 日志区起点相对于所在设备计算，单位为字节。
    journal_offset = parse_size(config["journal_offset"]);
    // 读取数据起点和显式位图粒度共同遵守的字节对齐要求。
    disk_alignment = parse_size(config["disk_alignment"]);
    // 日志块长用于检查日志起点及设备扇区边界。
    journal_block_size = parse_size(config["journal_block_size"]);
    // 元数据块长还决定一个块能完整容纳多少条记录。
    meta_block_size = parse_size(config["meta_block_size"]);
    // 将稀疏写跟踪范围换算为每个有效位覆盖的字节数。
    bitmap_granularity = parse_size(config["bitmap_granularity"]);
    // 保留引擎选择所用的格式号，计算容量时据此选取条目结构。
    meta_format = stoull_full(config["meta_format"]);
    // 缺省允许最多 4096 字节的原子写，显式配置零则保留零值。
    atomic_write_size = (config.find("atomic_write_size") != config.end()
        ? parse_size(config["atomic_write_size"]) : 4096);
    // 只有显式开启时，堆引擎才给原地意图写附加 RWF_ATOMIC。
    use_atomic_flag = config.find("use_atomic_flag") != config.end() &&
        (config["use_atomic_flag"] == "true" || config["use_atomic_flag"] == "1" || config["use_atomic_flag"] == "yes");
    // 三个新模式键全部缺失时才解释旧版缓存开关，避免两套配置混用。
    if (config.find("data_io") == config.end() &&
        config.find("meta_io") == config.end() &&
        config.find("journal_io") == config.end())
    {
        // 老配置默认让数据区绕过页缓存，显式真值才启用缓存。
        bool cached_io_data = config["cached_io_data"] == "true" || config["cached_io_data"] == "yes" || config["cached_io_data"] == "1";
        // 元数据未单独配置且与数据共用路径时继承缓存设置，显式真值也可独立开启。
        bool cached_io_meta = cached_io_data && (meta_device == data_device || meta_device == "") &&
            config.find("cached_io_meta") == config.end() ||
            config["cached_io_meta"] == "true" || config["cached_io_meta"] == "yes" || config["cached_io_meta"] == "1";
        // 日志按原始路径与元数据比较，缺省共用时继承元数据的缓存选择。
        bool cached_io_journal = cached_io_meta && (journal_device == meta_device || journal_device == "") &&
            config.find("cached_io_journal") == config.end() ||
            config["cached_io_journal"] == "true" || config["cached_io_journal"] == "yes" || config["cached_io_journal"] == "1";
        // 把旧开关转换成统一模式名，后续打开设备只需解释模式字符串。
        data_io = cached_io_data ? "cached" : "direct";
        // 保留元数据独立选择缓存的结果，供描述符复用判断。
        meta_io = cached_io_meta ? "cached" : "direct";
        // 日志最终模式可能与同路径的元数据不同，此时需要单独打开。
        journal_io = cached_io_journal ? "cached" : "direct";
    }
    else
    {
        // 使用新配置时，未指定的数据区模式默认为直接 I/O。
        data_io = config.find("data_io") != config.end() ? config["data_io"] : "direct";
        // 元数据显式模式优先，否则共用数据路径时继承，独立路径默认直接 I/O。
        meta_io = config.find("meta_io") != config.end()
            ? config["meta_io"]
            : (meta_device == data_device || meta_device == "" ? data_io : "direct");
        // 日志显式模式优先，否则根据是否共用元数据路径选取默认值。
        journal_io = config.find("journal_io") != config.end()
            ? config["journal_io"]
            : (journal_device == meta_device || journal_device == "" ? meta_io : "direct");
    }
    // 校验算法会改变盘上动态部分的大小，必须先确定算法编码。
    if (config["data_csum_type"] == "crc32c")
    {
        // 每个校验块保存一个四字节 CRC32C。
        data_csum_type = BLOCKSTORE_CSUM_CRC32C;
    }
    // 允许使用截取为 32 位的 XXH3，盘上仍为每个校验块分配四字节。
    else if (config["data_csum_type"] == "xxh3_32")
    {
        // 记录独立的算法编号，恢复时可区分相同长度的校验算法。
        data_csum_type = BLOCKSTORE_CSUM_XXH3_32;
    }
    // 未指定算法和显式选择 none 都关闭数据校验。
    else if (config["data_csum_type"] == "" || config["data_csum_type"] == "none")
    {
        // 零编码让后续布局计算省去数据校验数组。
        data_csum_type = BLOCKSTORE_CSUM_NONE;
    }
    else
    {
        // 未知算法无法确定盘上校验值的解释方式，拒绝继续启动。
        throw std::runtime_error("data_csum_type="+config["data_csum_type"]+" is unsupported, only \"crc32c\", \"xxh3_32\" and \"none\" are supported");
    }
    // 先读取请求的校验区间长度，再按算法和位图粒度补齐或清零。
    csum_block_size = parse_size(config["csum_block_size"]);
    // 只有显式要求时，启动流程才会考虑丢弃恢复后确认空闲的数据块。
    discard_on_start = config.find("discard_on_start") != config.end() &&
        (config["discard_on_start"] == "true" || config["discard_on_start"] == "1" || config["discard_on_start"] == "yes");
    // 未配置时默认在堆恢复阶段复查可回收记录。
    gc_on_start = config.find("gc_on_start") == config.end() ||
        (config["gc_on_start"] == "true" || config["gc_on_start"] == "1" || config["gc_on_start"] == "yes");
    // 显式启用后，堆恢复可尝试清理重复认领同一数据块的旧对象。
    skip_double_claim = (config["skip_double_claim"] == "true" || config["skip_double_claim"] == "1" || config["skip_double_claim"] == "yes");
    // 以连续空闲段的总字节数筛选值得提交的丢弃请求。
    min_discard_size = parse_size(config["min_discard_size"]);
    // 未设置或给出零时，仍保留最小丢弃门槛。
    if (!min_discard_size)
        // 默认跳过不足 1 MiB 的连续空闲段。
        min_discard_size = 1024*1024;
    // 非零时把丢弃范围向内裁到指定的设备字节边界。
    discard_granularity = parse_size(config["discard_granularity"]);
    // 元数据默认驻留内存，只有明确的否定值才关闭。
    inmemory_meta = config["inmemory_metadata"] != "false" && config["inmemory_metadata"] != "0" &&
        config["inmemory_metadata"] != "no";
    // 日志缓存独立控制，堆引擎用它决定是否分配整个缓冲区。
    inmemory_journal = config["inmemory_journal"] != "false" && config["inmemory_journal"] != "0" &&
        config["inmemory_journal"] != "no";
    // 数据区是否省略显式同步还会影响共用路径的元数据区。
    disable_data_fsync = config["disable_data_fsync"] == "true" || config["disable_data_fsync"] == "1" || config["disable_data_fsync"] == "yes";
    // 先保留元数据自己的同步选项，路径补齐后再处理继承。
    disable_meta_fsync = config["disable_meta_fsync"] == "true" || config["disable_meta_fsync"] == "1" || config["disable_meta_fsync"] == "yes";
    // 日志独立于元数据设备时保留这里解析的同步选项。
    disable_journal_fsync = config["disable_journal_fsync"] == "true" || config["disable_journal_fsync"] == "1" || config["disable_journal_fsync"] == "yes";
    if (mock_mode)
    {
        data_device_size = parse_size(config["data_device_size"]);
        data_device_sect = parse_size(config["data_device_sect"]);
        meta_device_size = parse_size(config["meta_device_size"]);
        meta_device_sect = parse_size(config["meta_device_sect"]);
        journal_device_size = parse_size(config["journal_device_size"]);
        journal_device_sect = parse_size(config["journal_device_sect"]);
    }
    // Validate
    // 数据块长为零时先补默认值，再统一检查范围和二次幂约束。
    if (!data_block_size)
    {
        // 默认每个数据块为 128 KiB。
        data_block_size = (1 << DEFAULT_DATA_BLOCK_ORDER);
    }
    // 数据块必须是 4 KiB 至 128 MiB 范围内的二次幂。
    if ((data_block_size & (data_block_size-1)) || data_block_size < MIN_DATA_BLOCK_SIZE || data_block_size > MAX_DATA_BLOCK_SIZE)
    {
        // 拒绝无法作为合法数据分配单位的块长。
        throw std::runtime_error("Bad block size");
    }
    // 未指定数据对齐单位时采用常用的 4 KiB 边界。
    if (!disk_alignment)
    {
        disk_alignment = 4096;
    }
    // 显式对齐单位必须包含整数个直接 I/O 对齐单位。
    else if (disk_alignment % DIRECT_IO_ALIGNMENT)
    {
        // 此时尚未打开设备，先拒绝不满足基础对齐要求的配置。
        throw std::runtime_error("disk_alignment must be a multiple of "+std::to_string(DIRECT_IO_ALIGNMENT));
    }
    // 日志块长为零时单独补成 4 KiB。
    if (!journal_block_size)
    {
        journal_block_size = 4096;
    }
    // 显式日志块长必须满足直接 I/O 的基础对齐要求。
    else if (journal_block_size % DIRECT_IO_ALIGNMENT)
    {
        // 拒绝无法按完整对齐单位读写的日志块。
        throw std::runtime_error("journal_block_size must be a multiple of "+std::to_string(DIRECT_IO_ALIGNMENT));
    }
    // 日志块长也受系统支持的最大数据块长限制。
    else if (journal_block_size > MAX_DATA_BLOCK_SIZE)
    {
        // 超出上限时停止解析，避免后续按过大的块分配日志缓冲。
        throw std::runtime_error("journal_block_size must not exceed "+std::to_string(MAX_DATA_BLOCK_SIZE));
    }
    // 元数据块长缺省为 4 KiB，与数据块长分别配置。
    if (!meta_block_size)
    {
        meta_block_size = 4096;
    }
    // 元数据整块读写的长度必须满足直接 I/O 基础对齐。
    else if (meta_block_size % DIRECT_IO_ALIGNMENT)
    {
        // 拒绝会使元数据块边界偏离直接 I/O 对齐单位的配置。
        throw std::runtime_error("meta_block_size must be a multiple of "+std::to_string(DIRECT_IO_ALIGNMENT));
    }
    // 限制元数据单块长度，避免超过支持的块大小范围。
    else if (meta_block_size > MAX_DATA_BLOCK_SIZE)
    {
        // 超限后不再用该块长推算元数据区容量。
        throw std::runtime_error("meta_block_size must not exceed "+std::to_string(MAX_DATA_BLOCK_SIZE));
    }
    // 数据区基址未对齐时，区内对齐的写入换算到设备上仍会偏移。
    if (data_offset % disk_alignment)
    {
        // 要求调用方调整起始位置，不能擅自挪动已有数据。
        throw std::runtime_error("data_offset must be a multiple of disk_alignment = "+std::to_string(disk_alignment));
    }
    // 零值使用默认位图粒度，不进入下面针对显式粒度的余数检查。
    if (!bitmap_granularity)
    {
        // 默认用一位跟踪 4096 字节的数据范围。
        bitmap_granularity = DEFAULT_BITMAP_GRANULARITY;
    }
    // 显式位图粒度须覆盖整数个磁盘对齐单位。
    else if (bitmap_granularity % disk_alignment)
    {
        // 避免位图标记边界落在配置的最小对齐单位内部。
        throw std::runtime_error("Sparse write tracking granularity must be a multiple of disk_alignment = "+std::to_string(disk_alignment));
    }
    // 一个完整数据块要能划分为整数个位图跟踪区间。
    if (data_block_size % bitmap_granularity)
    {
        // 不能留下不足一位覆盖范围的数据块尾部。
        throw std::runtime_error("Data block size must be a multiple of sparse write tracking granularity");
    }
    // 每个数据块至少要有八个可分别标记的区间。
    if (data_block_size / bitmap_granularity < 8)
    {
        // 即使块长本身合法，位图不足八位也拒绝该组合。
        throw std::runtime_error("Data block size must be at least bitmap_granularity*8");
    }
    // 关闭数据校验时忽略单独提供的校验块长。
    if (!data_csum_type)
    {
        // 用零值让条目长度计算跳过校验数组和相关除法。
        csum_block_size = 0;
    }
    // 启用算法但未指定校验块长时，以一个位图区间为单位。
    else if (!csum_block_size)
    {
        // 默认使每个稀疏跟踪区间对应一个校验值。
        csum_block_size = bitmap_granularity;
    }
    // 启用校验时，一个校验区间必须完整覆盖若干个位图区间。
    if (csum_block_size && (csum_block_size % bitmap_granularity))
    {
        // 拒绝从位图区间中间切开校验范围的配置。
        throw std::runtime_error("Checksum block size must be a multiple of sparse write tracking granularity");
    }
    // 整个数据块必须恰好划分为整数个校验块。
    if (csum_block_size && (data_block_size % csum_block_size))
    {
        // 否则按整除计算校验数组时会漏掉块尾。
        throw std::runtime_error("Checksum block size must be a divisor of data block size");
    }
    // 元数据未指定单独路径时，后面的容量计算按共用数据设备处理。
    if (meta_device == "")
    {
        // 补齐实际路径，让共享判断能直接比较字符串。
        meta_device = data_device;
    }
    // 日志路径缺省时使用刚刚确定的元数据路径。
    if (journal_device == "")
    {
        // 若元数据也未另置，三个区域最终落在同一路径上。
        journal_device = meta_device;
    }
    // 元数据头和后续条目块都从元数据块边界开始。
    if (meta_offset % meta_block_size)
    {
        // 起点不符合元数据块长时不能按当前布局读取头部。
        throw std::runtime_error("meta_offset must be a multiple of meta_block_size = "+std::to_string(meta_block_size));
    }
    // 日志区起点按自己的块长检查，不能套用数据区对齐值。
    if (journal_offset % journal_block_size)
    {
        // 拒绝从日志块内部开始的区域配置。
        throw std::runtime_error("journal_offset must be a multiple of journal_block_size = "+std::to_string(journal_block_size));
    }
    // 同一路径上的元数据和数据共享同步策略，即使打开模式不同。
    if (meta_device == data_device)
    {
        // 用数据区的最终设置覆盖元数据单独配置的值。
        disable_meta_fsync = disable_data_fsync;
    }
    // 日志与元数据同路径时继续沿用元数据的最终同步策略。
    if (journal_device == meta_device)
    {
        // 三区共用路径时，数据区设置由此传递到日志区。
        disable_journal_fsync = disable_meta_fsync;
    }
}

// A metadata entry must fit into one metadata block; a large block_size with a small
// csum_block_size otherwise inflates the entry past it and makes the callers divide by zero.
// 计算单个元数据块能保存的完整记录数，无法容纳一条时报告影响条目大小的参数。
static uint64_t entries_per_meta_block(uint64_t entry_size, uint64_t meta_block_size,
    uint64_t data_block_size, uint32_t bitmap_granularity, uint32_t csum_block_size)
{
    // 条目长度必须非零且不超过块长，才能得到可作为除数的记录数。
    if (entry_size && entry_size <= meta_block_size)
    {
        // 块尾放不下的零头不能与下一块拼成一条记录。
        return meta_block_size / entry_size;
    }
    std::string msg = "Metadata entry size ("+std::to_string(entry_size)+" bytes) exceeds meta_block_size ("+
        std::to_string(meta_block_size)+" bytes) with block_size="+std::to_string(data_block_size)+
        ", bitmap_granularity="+std::to_string(bitmap_granularity);
    // 只有启用数据校验时才计算每块校验值数量，避免除以零。
    if (csum_block_size)
    {
        msg += ", csum_block_size="+std::to_string(csum_block_size)+" ("+
            std::to_string(data_block_size/csum_block_size)+" checksums per block)";
    }
    msg += ". Decrease block_size";
    // 开启校验时还可通过增大校验区间来减少条目中的校验值。
    if (csum_block_size)
    {
        msg += ", increase csum_block_size";
    }
    msg += " or increase meta_block_size";
    // 单条记录已无法放入一块，增加元数据区总长度也不能解决。
    throw std::runtime_error(msg);
}

// 从设备实际容量和三区起点推算可用范围，再按盘上格式估算容纳所有数据块所需的元数据空间。
void blockstore_disk_t::calc_lengths(bool skip_meta_check)
{
    // data
    // 先把数据起点到设备末尾的全部字节作为候选范围。
    data_len = data_device_size - data_offset;
    // 只有同设备且元数据起点严格在数据之后时，才用它截断数据区。
    if (data_device == meta_device && data_offset < meta_offset)
    {
        // 数据区终点不能越过后面的元数据头。
        data_len = meta_offset - data_offset;
    }
    // 日志也可能位于数据之后，需要与已有终点比较。
    if (data_device == journal_device && data_offset < journal_offset)
    {
        // 保留先遇到的边界，避免较远的日志起点把数据区重新扩大。
        data_len = data_len < journal_offset-data_offset
            ? data_len : journal_offset-data_offset;
    }
    // 请求长度为零时沿用可用范围，非零时必须完整满足。
    if (cfg_data_size != 0)
    {
        // 配置长度越过设备末尾或相邻区域时不能静默裁短。
        if (data_len < cfg_data_size)
        {
            // 同时报告实际容量和请求长度，启动方据此调整布局。
            throw std::runtime_error("Data area ("+std::to_string(data_len)+
                " bytes) is smaller than configured size ("+std::to_string(cfg_data_size)+" bytes)");
        }
        // 将可分配范围限制为明确请求的数据字节数。
        data_len = cfg_data_size;
    }
    // meta
    // 共用数据路径时直接取数据设备容量，复用描述符的元数据容量字段可能为零。
    meta_area_size = (meta_device == data_device ? data_device_size : meta_device_size) - meta_offset;
    // 数据起点在元数据之后或与其重合时，都构成元数据区上界。
    if (meta_device == data_device && meta_offset <= data_offset)
    {
        // 起点重合会得到零字节，随后由元数据容量检查拒绝。
        meta_area_size = data_offset - meta_offset;
    }
    // 同设备上的日志若不早于元数据，也会限制元数据空间。
    if (meta_device == journal_device && meta_offset <= journal_offset)
    {
        // 选择数据和日志两处边界中离元数据起点最近的一处。
        meta_area_size = meta_area_size < journal_offset-meta_offset
            ? meta_area_size : journal_offset-meta_offset;
    }
    // journal
    // 日志优先按共享的数据或元数据设备取容量，独立路径才使用日志自己的容量。
    journal_len = (journal_device == data_device ? data_device_size : (journal_device == meta_device ? meta_device_size : journal_device_size)) - journal_offset;
    // 同设备上的数据起点可以截断日志区，起点重合时日志长度为零。
    if (journal_device == data_device && journal_offset <= data_offset)
    {
        // 用两个设备内偏移之差得到日志可用字节数。
        journal_len = data_offset - journal_offset;
    }
    // 元数据位于日志之后或与其重合时，还需考虑元数据边界。
    if (journal_device == meta_device && journal_offset <= meta_offset)
    {
        // 取较短的候选范围，避免日志覆盖同设备上的其他区域。
        journal_len = journal_len < meta_offset-journal_offset
            ? journal_len : meta_offset-journal_offset;
    }
    // required metadata size
    // 只为完整数据块建立分配和元数据记录，尾部零头不计入块数。
    block_count = data_len / data_block_size;
    // 每个位图区间占一位，向上取整得到一份完整位图的字节数。
    clean_entry_bitmap_size = (data_block_size / bitmap_granularity + 7) / 8;
    // 整块记录的动态部分包括两份位图，以及启用校验时整块所需的全部校验值。
    clean_dyn_size = clean_entry_bitmap_size*2 + (csum_block_size
        ? data_block_size/csum_block_size*(data_csum_type & 0xFF) : 0);
    // 每种格式的固定开销不同，选定格式后才能计算单块记录数。
    uint64_t entries_per_block = 0;
// V2 允许回退时只重算格式相关的条目和容量，保留已裁定的设备范围。
recalc:
    // 堆格式按每个数据块对应一条大写记录估算最低元数据需求。
    if (meta_format == BLOCKSTORE_META_FORMAT_HEAP)
    {
        // 将堆大写记录头与两份位图及校验数组合计，检查单条能否放入一块。
        entries_per_block = entries_per_meta_block(sizeof(heap_big_write_t) + clean_dyn_size,
            meta_block_size, data_block_size, bitmap_granularity, csum_block_size);
        // 数据记录向上取整为整块并另留一个头块，实际容量由 check_lengths 核验。
        min_meta_len = (1 + (block_count+entries_per_block-1) / entries_per_block) * meta_block_size;
    }
    // V1 使用不带条目校验和数据校验数组的旧布局。
    else if (meta_format == BLOCKSTORE_META_FORMAT_V1)
    {
        // 旧条目只包含 24 字节固定字段和两份稀疏位图。
        clean_entry_size = 24 /*sizeof(clean_disk_entry)*/ + 2*clean_entry_bitmap_size;
        // 按 V1 实际条目大小计算每块容量，明确排除数据校验开销。
        entries_per_block = entries_per_meta_block(clean_entry_size, meta_block_size,
            data_block_size, bitmap_granularity, 0);
        // 覆盖全部数据块的记录之外，还要为格式头保留一个元数据块。
        min_meta_len = (1 + (block_count - 1 + entries_per_block) / entries_per_block) * meta_block_size;
        // 正常启动时 V1 空间不足已没有更小的兼容布局可选。
        if (!skip_meta_check && meta_area_size < min_meta_len)
        {
too_small:
            // V1 空间不足和不能回退的 V2 共用这个容量异常。
            throw std::runtime_error("Metadata area is too small, need at least "+std::to_string(min_meta_len)+
                " bytes, have only "+std::to_string(meta_area_size)+" bytes");
        }
    }
    // 显式 V2 和未指定格式的旧引擎都先尝试带条目校验的布局。
    else if (meta_format == BLOCKSTORE_META_FORMAT_V2 || !meta_format)
    {
        // 把缺省格式落实为 V2，后续恢复可据此与盘上头部比较。
        meta_format = BLOCKSTORE_META_FORMAT_V2;
        // V2 在固定字段及动态部分之后再保留四字节条目校验值。
        clean_entry_size = 24 /*sizeof(clean_disk_entry)*/ + clean_dyn_size + 4 /*entry_csum*/;
        // 先验证单条能装入元数据块，失败时不会进入后面的总容量回退。
        entries_per_block = entries_per_meta_block(clean_entry_size, meta_block_size,
            data_block_size, bitmap_granularity, csum_block_size);
        // 按完整条目装箱后向上取整，再加一个元数据头块。
        min_meta_len = (1 + (block_count - 1 + entries_per_block) / entries_per_block) * meta_block_size;
        // 只有执行容量校验且 V2 所需空间超过实际区域时才考虑回退。
        if (!skip_meta_check && meta_area_size < min_meta_len)
        {
            // 未启用数据校验时，旧格式不需要保存额外的校验数组。
            if (!data_csum_type)
            {
                printf("Warning: Using old metadata format without checksums because the new format"
                    " doesn't fit into provided area (%ju bytes required, %ju bytes available)\n", min_meta_len, meta_area_size);
                // 改用更短的 V1 条目，更新后续读取所依据的格式号。
                meta_format = BLOCKSTORE_META_FORMAT_V1;
                // 回到格式分支重新核算容量，V1 仍放不下就抛出异常。
                goto recalc;
            }
            else
            {
                // 已要求数据校验时不能退到不保存校验值的 V1。
                goto too_small;
            }
        }
    }
    else
    {
        // 未知格式没有对应的记录尺寸，拒绝据此分配元数据空间。
        throw std::runtime_error("meta_format = "+std::to_string(meta_format)+" is not supported");
    }
}

// 堆引擎在分配缓冲区前核验元数据需求，并确定最终可用的日志长度。
void blockstore_disk_t::check_lengths()
{
    // 比较实际元数据区与按数据块数推算的最低字节数。
    if (meta_area_size < min_meta_len)
    {
        // 堆格式没有兼容格式回退，空间不足只能终止本次打开。
        throw std::runtime_error("Metadata area is too small, need at least "+std::to_string(min_meta_len)+" bytes, have only "+std::to_string(meta_area_size)+" bytes");
    }
    // requested journal size
    // 配置的日志长度不能越过同设备上的下一区域或设备末尾。
    if (cfg_journal_size > journal_len)
    {
        // 拒绝超出可用空间的请求，避免缓冲分配依据错误的长度。
        throw std::runtime_error("Requested journal_size is too large");
    }
    // 正数表示明确限制日志区，零则继续使用全部可用空间。
    else if (cfg_journal_size > 0)
    {
        // 后续最小容量检查和缓冲分配都使用这一最终长度。
        journal_len = cfg_journal_size;
    }
    // 即使原区域足够大，配置缩短后的日志也必须至少有 1 MiB。
    if (journal_len < MIN_JOURNAL_SIZE)
    {
        // 日志连通用最低容量都不满足时直接终止初始化。
        throw std::runtime_error("Journal is too small, need at least "+std::to_string(MIN_JOURNAL_SIZE)+" bytes");
    }
    // 堆格式将日志区用作小写缓冲，还要检查一笔最大的小写能否放下。
    if (meta_format == BLOCKSTORE_META_FORMAT_HEAP)
    {
        // The heap store allocates small-write buffers from the journal area, with
        // the largest small write being block_size - bitmap_granularity bytes.
        // 比整块少一个位图粒度的写入仍可能占用小写缓冲。
        uint64_t max_buffer_len = data_block_size - bitmap_granularity;
        // 大数据块配置下，这个下限可能高于通用的 1 MiB 门槛。
        if (journal_len < max_buffer_len)
        {
            // 拒绝连单笔最大缓冲请求都无法满足的堆布局。
            throw std::runtime_error("Journal is too small for the heap store, need at least "+
                std::to_string(max_buffer_len)+" bytes (block_size - bitmap_granularity), have only "+
                std::to_string(journal_len)+" bytes");
        }
    }
}

// 将各区配置的 I/O 模式转换为打开文件时附加的内核标志。
static int bs_openmode(const std::string & mode)
{
    // directsync 同时要求绕过页缓存并采用同步写语义。
    if (mode == "directsync")
        return O_DIRECT|O_SYNC;
    // cached 保留页缓存，并通过 O_SYNC 请求同步写入。
    else if (mode == "cached")
        return O_SYNC;
    // direct、空字符串及其他未识别的模式都落到直接 I/O。
    else
        return O_DIRECT;
}

// 首先取得数据设备描述符和几何信息，验证布局后尝试独占该设备。
void blockstore_disk_t::open_data()
{
    // 已保留描述符时拒绝重复打开，避免覆盖原有锁和关闭所需的引用。
    if (data_fd >= 0)
    {
        throw std::runtime_error("data device is already opened");
    }
    // 真实设备按数据区模式读写打开，保存描述符以便后续失败时统一清理。
    data_fd = mock_mode ? MOCK_DATA_FD : open(data_device.c_str(), bs_openmode(data_io) | O_RDWR);
    // 打开失败时还没有可用于查询容量的描述符。
    if (data_fd == -1)
    {
        // 将设备路径及系统错误传给构造方。
        throw std::runtime_error("Failed to open data device "+data_device+": "+std::string(strerror(errno)));
    }
    // 真实设备须读取实际容量和扇区信息，不能仅凭配置推算。
    if (!mock_mode)
    {
        // 块设备取逻辑扇区大小，普通文件取文件系统报告的块大小。
        check_size(data_fd, &data_device_size, &data_device_sect, "data device");
    }
    // 配置的磁盘对齐单位必须覆盖整数个实际设备扇区。
    if (disk_alignment % data_device_sect)
    {
        // 基础直接 I/O 校验通过后仍可能与当前设备的扇区大小不兼容。
        throw std::runtime_error(
            "disk_alignment ("+std::to_string(disk_alignment)+
            ") is not a multiple of data device sector size ("+std::to_string(data_device_sect)+")"
        );
    }
    // 数据起点必须严格位于设备内部，避免计算剩余容量时越界。
    if (data_offset >= data_device_size)
    {
        // 起点恰好等于设备末尾也没有可用数据空间。
        throw std::runtime_error("data_offset exceeds device size = "+std::to_string(data_device_size));
    }
    // 默认非阻塞地请求设备排他锁，已有冲突持锁者时不等待。
    if (!mock_mode && !disable_flock && flock(data_fd, LOCK_EX|LOCK_NB) != 0)
    {
        // 锁失败交给构造方收尾，已经打开的描述符由 close_all 关闭。
        throw std::runtime_error(std::string("Failed to lock data device: ") + strerror(errno));
    }
}

// 在数据设备之后确定元数据描述符，核对元数据起点和整块读写的扇区约束。
void blockstore_disk_t::open_meta()
{
    // 元数据描述符已经独立打开或复用时都不能再次赋值。
    if (meta_fd >= 0)
    {
        throw std::runtime_error("metadata device is already opened");
    }
    // 路径或模式任一不同就需要独立描述符，同路径也可能要求不同的缓存行为。
    if (meta_device != data_device || meta_io != data_io)
    {
        // 按元数据模式重新打开，保留数据设备原有的打开标志。
        meta_fd = mock_mode ? MOCK_META_FD : open(meta_device.c_str(), bs_openmode(meta_io) | O_RDWR);
        // 独立打开失败时不能退回复用模式不匹配的数据描述符。
        if (meta_fd == -1)
        {
            // 抛出路径及系统错误，构造方还需关闭先前打开的数据设备。
            throw std::runtime_error("Failed to open metadata device "+meta_device+": "+std::string(strerror(errno)));
        }
        // 独立打开的真实描述符需要查询自己的设备几何信息。
        if (!mock_mode)
        {
            // 用实际容量检查元数据起点，并保留扇区大小供块长校验。
            check_size(meta_fd, &meta_device_size, &meta_device_sect, "metadata device");
        }
        // 元数据头至少应有位于设备内部的起始位置。
        if (meta_offset >= meta_device_size)
        {
            // 起点越界时停止打开，避免后面用无符号减法计算错误容量。
            throw std::runtime_error("meta_offset exceeds device size = "+std::to_string(meta_device_size));
        }
        // 仅路径不同才另取排他锁，同路径因模式不同另开时沿用数据设备的锁。
        if (!mock_mode && !disable_flock && meta_device != data_device && flock(meta_fd, LOCK_EX|LOCK_NB) != 0)
        {
            // 非阻塞取锁失败后由构造方一并释放元数据和数据描述符。
            throw std::runtime_error(std::string("Failed to lock metadata device: ") + strerror(errno));
        }
    }
    else
    {
        // 路径和模式均相同，元数据读写可直接使用数据描述符。
        meta_fd = data_fd;
        // 复用时沿用同一设备的扇区约束。
        meta_device_sect = data_device_sect;
        // 零表示没有单独保存元数据设备容量，后续需要回查数据设备。
        meta_device_size = 0;
        // 即使描述符共享，元数据起点仍须独立核对。
        if (meta_offset >= data_device_size)
        {
            // 与实际共享设备的容量比较，拒绝位于末尾及其后的元数据头。
            throw std::runtime_error("meta_offset exceeds device size = "+std::to_string(data_device_size));
        }
    }
    // 两条打开路径最终都要求每个元数据块包含整数个设备扇区。
    if (meta_block_size % meta_device_sect)
    {
        // 起点已按元数据块长对齐，块长本身也必须满足实际设备要求。
        throw std::runtime_error(
            "meta_block_size ("+std::to_string(meta_block_size)+
            ") is not a multiple of data device sector size ("+std::to_string(meta_device_sect)+")"
        );
    }
}

// 最后打开日志区，按元数据描述符的共享关系确定可用容量和扇区大小。
void blockstore_disk_t::open_journal()
{
    // 防止重复打开覆盖已有日志描述符或共享引用。
    if (journal_fd >= 0)
    {
        throw std::runtime_error("journal device is already opened");
    }
    // 日志只与元数据比较复用条件，任一路径或模式不同就另开描述符。
    if (journal_device != meta_device || journal_io != meta_io)
    {
        // 按日志自己的 I/O 模式读写打开，供日志或堆缓冲区使用。
        journal_fd = mock_mode ? MOCK_JOURNAL_FD : open(journal_device.c_str(), bs_openmode(journal_io) | O_RDWR);
        // 独立打开失败时不能再用该描述符查询日志容量。
        if (journal_fd == -1)
        {
            // 将失败传回构造方，先前已打开的数据和元数据设备仍需关闭。
            throw std::runtime_error("Failed to open journal device "+journal_device+": "+std::string(strerror(errno)));
        }
        // 真实日志设备必须按新取得的描述符查询容量。
        if (!mock_mode)
        {
            // 保存日志设备实际字节数和扇区大小，供边界校验使用。
            check_size(journal_fd, &journal_device_size, &journal_device_sect, "journal device");
        }
        // 日志起点须严格小于设备容量，才能从该位置向后划分空间。
        if (journal_offset >= journal_device_size)
        {
            // 设备内已无可用起点时拒绝继续计算日志区长度。
            throw std::runtime_error("journal_offset exceeds device size = "+std::to_string(journal_device_size));
        }
        // 取锁条件只比较日志与元数据路径，同路径仅模式不同则不重复取锁。
        if (!mock_mode && !disable_flock && journal_device != meta_device && flock(journal_fd, LOCK_EX|LOCK_NB) != 0)
        {
            // 日志锁无法立即取得时抛出异常，由构造方关闭已打开的各区。
            throw std::runtime_error(std::string("Failed to lock journal device: ") + strerror(errno));
        }
    }
    else
    {
        // 日志与元数据路径和模式一致，直接共用其描述符。
        journal_fd = meta_fd;
        // 继承元数据设备的扇区大小，三区共用时它来自数据设备。
        journal_device_sect = meta_device_sect;
        // 清零独立容量字段，日志区实际容量从所共享的设备取得。
        journal_device_size = 0;
        // 元数据若也复用了数据描述符，就用数据设备容量核对日志起点。
        if (journal_offset >= (meta_device_size > 0 ? meta_device_size : data_device_size))
        {
            // 共用描述符并不意味着日志偏移一定在设备范围内。
            throw std::runtime_error("journal_offset exceeds device size");
        }
    }
    // 无论独立打开还是共享，日志块长都必须是实际扇区大小的整数倍。
    if (journal_block_size % journal_device_sect)
    {
        // 拒绝无法按完整扇区读写日志块的设备布局。
        throw std::runtime_error(
            "journal_block_size ("+std::to_string(journal_block_size)+
            ") is not a multiple of journal device sector size ("+std::to_string(journal_device_sect)+")"
        );
    }
}

// 清理完整或中途失败的打开过程，按描述符共享关系逐个关闭并解除相应设备锁。
void blockstore_disk_t::close_all()
{
    // 只有真实打开的描述符才交给系统关闭。
    if (!mock_mode)
    {
        // 数据设备可能尚未打开成功，跳过负值描述符。
        if (data_fd >= 0)
            // 先关闭数据描述符，暂留其数值供后面判断是否共享。
            close(data_fd);
        // 元数据若复用了数据描述符，前一步已经关闭它。
        if (meta_fd >= 0 && meta_fd != data_fd)
            // 同路径但不同模式另开的元数据描述符也要独立关闭。
            close(meta_fd);
        // 日志只可能直接复用元数据描述符，比较两者即可排除重复关闭。
        if (journal_fd >= 0 && journal_fd != meta_fd)
            // 释放最后一个独立打开的日志描述符。
            close(journal_fd);
    }
    // 全部比较完成后再清空引用，使再次清理不会误关已复用的描述符编号。
    data_fd = meta_fd = journal_fd = -1;
}

// Sadly DISCARD only works through ioctl(), but it seems to always block the device queue,
// so it's not a big deal that we can only run it synchronously.
// 依据恢复出的块占用信息合并连续空闲段，同步向数据设备提交丢弃请求。
int blockstore_disk_t::trim_data(std::function<bool(uint64_t)> is_used)
{
    // 模拟描述符不能接收真实设备的丢弃命令。
    if (mock_mode)
    {
        // 在扫描前返回负错误码，避免对模拟编号执行系统调用。
        return -EINVAL;
    }
    // 保存每次同步丢弃的系统调用结果，首个失败即停止扫描。
    int r = 0;
    // j 保存候选空闲段的起始块号，i 逐块探查该段的右边界。
    uint64_t j = 0, i = 0;
    // 只累计设备已成功接受的丢弃字节数。
    uint64_t discarded = 0;
    // 多扫描一个末尾哨兵，让一直延伸到数据区末尾的空闲段也能结算。
    for (; i <= block_count; i++)
    {
        // 遇到占用块才结束前面的空闲段，哨兵通过短路避免查询越界块号。
        if (i >= block_count || is_used(i))
        {
            // 先按未对齐的连续空闲字节数筛选，空段和不足门槛的短段直接跳过。
            if (i > j && (i-j)*data_block_size >= min_discard_size)
            {
                // 将半开块号区间换算为设备绝对起点和字节长度，不能遗漏数据区基址。
                uint64_t range[2] = { data_offset + j*data_block_size, (i-j)*data_block_size };
                // 配置额外丢弃粒度时仅向空闲段内部收缩，避免触及相邻占用块。
                if (discard_granularity)
                {
                    // 暂把长度换成不包含在内的绝对终点，便于分别对齐两端。
                    range[1] += range[0];
                    // 终点未对齐时舍弃尾部不足一个粒度的部分。
                    if (range[1] % discard_granularity)
                        // 向下取整使丢弃范围不超过原空闲段终点。
                        range[1] = range[1] - (range[1] % discard_granularity);
                    // 起点未对齐时跳过开头不完整的丢弃单位。
                    if (range[0] % discard_granularity)
                        // 向上取整使丢弃范围不会伸入前一个已占用区间。
                        range[0] = range[0] + discard_granularity - (range[0] % discard_granularity);
                    // 两端收缩后可能重合或交错，先判断再做无符号减法。
                    if (range[0] >= range[1])
                        // 没有完整丢弃单位时用零长度跳过设备调用。
                        range[1] = 0;
                    else
                        // 将对齐后的绝对终点还原为 BLKDISCARD 要求的字节长度。
                        range[1] -= range[0];
                }
                // 对齐后只检查范围非空，不再用最小丢弃门槛筛选一次。
                if (range[1] > 0)
                {
                    // 同步提交这段空闲空间，返回后才能判断是否继续扫描。
                    r = ioctl(data_fd, BLKDISCARD, &range);
                    // 设备拒绝本段时立即停止，先前成功的丢弃不会回滚。
                    if (r != 0)
                    {
                        fprintf(stderr, "Failed to execute BLKDISCARD %ju+%ju on %s: %s (code %d)\n",
                            range[0], range[1], data_device.c_str(), strerror(-r), r);
                        // 将系统错误以负值交回调用者，当前启动循环没有据此重试。
                        return -errno;
                    }
                    // 只计入实际提交成功的对齐后长度。
                    discarded += range[1];
                }
            }
            // 无论前一段是否达到门槛，都从当前占用块之后寻找下一段空闲空间。
            j = i+1;
        }
    }
    fprintf(stderr, "%s (%ju bytes) of unused data discarded on %s\n", format_size(discarded).c_str(), discarded, data_device.c_str());
    // 全部候选段扫描完毕即返回成功，没有符合条件的空闲段也属于成功。
    return 0;
}
