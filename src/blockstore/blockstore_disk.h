// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#pragma once

#include <stdint.h>

#include <string>
#include <map>

// Memory alignment for direct I/O (usually 512 bytes)
#ifndef DIRECT_IO_ALIGNMENT
#define DIRECT_IO_ALIGNMENT 512
#endif

// 关闭数据校验时，元数据条目无需为数据校验值预留空间。
#define BLOCKSTORE_CSUM_NONE 0
// Lower byte of checksum type is its length
// CRC32C 的低字节为 4，每个校验区间保存四字节结果。
#define BLOCKSTORE_CSUM_CRC32C 0x104
// XXH3 截取为 32 位，与 CRC32C 占用相同的条目空间。
#define BLOCKSTORE_CSUM_XXH3_32 0x204

#define MOCK_DATA_FD 1000
#define MOCK_META_FD 1001
#define MOCK_JOURNAL_FD 1002

class allocator_t;

// 两种存储引擎共用这份设备布局，先解析配置并打开设备，再计算各区容量。
struct blockstore_disk_t
{
    // 三个路径依次对应数据、元数据和日志，路径相等时还要结合打开模式判断能否共用描述符。
    std::string data_device, meta_device, journal_device;
    // 每个数据块占用的字节数，也是块号换算为数据区内偏移的步长。
    uint64_t data_block_size;
    // 配置请求的日志和数据区字节数，零表示不额外缩小对应区域。
    uint64_t cfg_journal_size, cfg_data_size;
    // Required write alignment and journal/metadata/data areas' location alignment
    // 数据起点按此字节数对齐，打开数据设备后还要核对其扇区大小。
    uint32_t disk_alignment = 4096;
    // Journal block size - minimum_io_size of the journal device is the best choice
    // 日志起点必须落在完整日志块的边界上，块长以字节计。
    uint64_t journal_block_size = 4096;
    // Metadata block size - minimum_io_size of the metadata device is the best choice
    // 元数据按此字节数分块，首块存放头部，单条记录必须能装进一块。
    uint64_t meta_block_size = 4096;
    // Atomic write size of the data block device
    // 堆引擎用这个字节上限筛选原地意图写，零会排除所有非空写。
    uint32_t atomic_write_size = 4096;
    // Whether we should set RWF_ATOMIC on atomic writes
    // 开启后，提交原地意图写时显式要求内核执行原子写。
    bool use_atomic_flag = false;
    // Sparse write tracking granularity. 4 KB is a good choice. Must be a multiple of disk_alignment
    // 稀疏位图中的一位覆盖多少数据字节，决定每块需要多少位。
    uint32_t bitmap_granularity = 4096;
    // Data checksum type, BLOCKSTORE_CSUM_NONE or BLOCKSTORE_CSUM_CRC32C
    // 算法编号同时编码单个校验值的字节数，布局计算取其低八位。
    uint32_t data_csum_type = BLOCKSTORE_CSUM_NONE;
    // Checksum block size, must be a multiple of bitmap_granularity
    // 每个数据校验值覆盖的字节数，解析后为零表示不生成数据校验值。
    uint32_t csum_block_size = 4096;
    // By default, Blockstore locks all opened devices exclusively. This option can be used to disable locking
    // 为真时跳过设备排他锁，打开路径不再通过 flock 拒绝其他持锁者。
    bool disable_flock = false;
    // I/O modes for data, metadata and journal: direct or "" = O_DIRECT, cached = O_SYNC, directsync = O_DIRECT|O_SYNC
    // O_SYNC without O_DIRECT = use Linux page cache for reads and writes
    // 分别决定三区的打开标志，同一路径使用不同模式时仍需另开描述符。
    std::string data_io, meta_io, journal_io;
    // It is safe to disable fsync() if drive write cache is writethrough
    // 分别控制数据、元数据和日志是否省略显式同步，同路径相邻区域继承前一区的设置。
    bool disable_data_fsync = false, disable_meta_fsync = false, disable_journal_fsync = false;
    // Keep journal (buffered data) in memory?
    // 此字段读取 inmemory_metadata，表示是否将元数据保存在内存中。
    bool inmemory_meta = true;
    // Keep metadata in memory?
    // 此字段读取 inmemory_journal，堆引擎据此决定是否分配整片日志缓冲内存。
    bool inmemory_journal = true;
    // Data discard granularity and minimum size (for the sake of performance)
    // 可写启动恢复出占用信息后，是否向设备提交空闲数据区间。
    bool discard_on_start = false;
    // GC on start (new store)
    // 堆引擎重建占用关系后是否执行完整的垃圾回收复查。
    bool gc_on_start = true;
    // Skip double claim conflicts on start (new store, temporary until the bug is found)
    // 堆恢复遇到同一数据块被重复认领时，允许按记录先后处理冲突。
    bool skip_double_claim = false;
    // 空闲段在裁齐前至少达到这个字节数才尝试丢弃。
    uint64_t min_discard_size = 1024*1024;
    // 丢弃区间按设备绝对字节位置向内对齐，零表示保留原数据块边界。
    uint64_t discard_granularity = 0;

    // 负值表示尚未打开，共用设备时多个字段可持有同一个描述符。
    int meta_fd = -1, data_fd = -1, journal_fd = -1;
    // 依次记录元数据起点、扇区大小、独立设备容量、可用空间和格式要求的最小空间，单位均为字节。
    uint64_t meta_offset = 0, meta_device_sect = 0, meta_device_size = 0, meta_area_size = 0, min_meta_len = 0;
    // 数据区起点、扇区大小、设备容量和裁定后的区长均以字节计。
    uint64_t data_offset = 0, data_device_sect = 0, data_device_size = 0, data_len = 0;
    // 日志起点、扇区大小、独立设备容量和区长均以字节计，堆引擎用该区存放小写数据。
    uint64_t journal_offset = 0, journal_device_sect = 0, journal_device_size = 0, journal_len = 0;
    // 格式号决定条目布局，零在旧引擎中先按 V2 估算。
    uint64_t meta_format = 0;

    // 数据区能容纳的完整块数，尾部不足一块的空间不分配。
    uint64_t block_count = 0;
    // 一份覆盖整块的稀疏位图所需的字节数。
    uint32_t clean_entry_bitmap_size = 0;
    // 前者是旧格式完整条目字节数，后者合计两份位图和整块数据校验值的字节数。
    uint32_t clean_entry_size = 0, clean_dyn_size = 0; // for meta_v1/2

    // 模拟模式由构造方指定，设备几何信息来自配置，跳过真实打开和关闭。
    bool mock_mode = false;

    // 将启动配置转换为字节布局和同步策略，无法满足格式约束时抛出异常。
    void parse_config(std::map<std::string, std::string> & config);
    // 首先打开数据设备，取得后续共享路径需要的容量和扇区信息。
    void open_data();
    // 在数据设备就绪后打开或复用元数据设备，并校验元数据块边界。
    void open_meta();
    // 在元数据设备就绪后确定日志描述符及其实际扇区约束。
    void open_journal();
    // 根据设备容量计算三区长度，传入真值只跳过旧格式的元数据容量检查及回退。
    void calc_lengths(bool skip_meta_check = false);
    // 验证元数据下限并应用日志长度配置，堆格式还须容纳最大的小写缓冲。
    void check_lengths();
    // 关闭已取得的独立描述符并清空共享引用，供初始化失败和析构共用。
    void close_all();
    // 回调按数据块号报告是否占用，同步丢弃空闲段，成功返回零，失败返回负错误码。
    int trim_data(std::function<bool(uint64_t)> is_used);

    // 按块内字节偏移和写入长度计算旧引擎脏记录的位图及校验值总字节数。
    inline uint64_t dirty_dyn_size(uint64_t offset, uint64_t len)
    {
        // Checksums may be partial if write is not aligned with csum_block_size
        // 每条脏记录先计一份完整位图，只有非空且启用校验的写入才追加校验值。
        return clean_entry_bitmap_size + (csum_block_size && len > 0
            // 末端向上取整、起点向下取整，两者之差覆盖首尾未写满的校验块。
            ? ((offset+len+csum_block_size-1)/csum_block_size - offset/csum_block_size)
                // 将涉及的校验块数换算为实际保存校验值的字节数。
                * (data_csum_type & 0xFF)
            : 0);
    }
};
