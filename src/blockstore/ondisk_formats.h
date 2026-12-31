// Metadata on-disk structures
// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#pragma once

#include "crc32c.h"

// 旧引擎扫描日志时先用此魔数识别记录头。
#define JOURNAL_MAGIC 0x4A33
// 日志版本 1 使用不带数据校验配置的短起始记录。
#define JOURNAL_VERSION_V1 1
// 日志版本 2 可带数据校验参数，回放也兼容其 32 字节短头。
#define JOURNAL_VERSION_V2 2
// 日志未常驻内存时，启动回放每次最多读取 4 MiB。
#define JOURNAL_BUFFER_SIZE 4*1024*1024
// 公共记录头占 16 字节，最后四字节在起始记录中留作保留位。
#define JOURNAL_ENTRY_HEADER_SIZE 16

// Journal entries
// Journal entries are linked to each other by their crc32 value
// The journal is almost a blockchain, because object versions constantly increase
// 回放用首尾类型号排除不属于当前日志格式的记录。
#define JE_MIN         0x01
// 日志首块保存回放起点及格式信息。
#define JE_START       0x01
// 小写记录指向日志区中另行存放的对象数据。
#define JE_SMALL_WRITE 0x02
// 大写记录引用已经分配的数据区位置。
#define JE_BIG_WRITE   0x03
// 回放时确认该对象截至指定版本的写入已稳定。
#define JE_STABLE      0x04
// 记录对象删除版本，让回放能判断哪些旧数据已被删除覆盖。
#define JE_DELETE      0x05
// 回放时撤销对象目标版本之后的未稳定修改。
#define JE_ROLLBACK    0x06
// 此类小写自带稳定语义，恢复时无需再等独立的稳定记录。
#define JE_SMALL_WRITE_INSTANT 0x07
// 此类大写恢复数据区映射后即可按稳定版本处理。
#define JE_BIG_WRITE_INSTANT   0x08
// 超过此类型号的记录不能作为当前日志链的有效后继。
#define JE_MAX         0x08

// crc32c comes first to ease calculation
// 起始记录独占日志首块，紧凑布局使旧版短头可以只覆盖前面的字段。
struct __attribute__((__packed__)) journal_entry_start
{
    // 校验起始记录声明的字节范围，回放前须与重新计算的 CRC32C 一致。
    uint32_t crc32;
    // 首块也必须带有日志魔数，否则无法信任其中的回放位置。
    uint16_t magic;
    // 首条只能是 JE_START，普通写记录不能充当日志起点。
    uint16_t type;
    // 记录头实际占用的字节数，与版本共同决定尾部校验参数是否存在。
    uint32_t size;
    // 起始记录没有前驱，此位置与普通记录的前驱校验字段等宽。
    uint32_t reserved;
    // 相对日志区起点的字节偏移，恢复时用它初始化扫描位置和已用区起点。
    uint64_t journal_start;
    // 日志自身的格式版本，与元数据超级块的版本分别检查。
    uint64_t version;
    // 指明日志写数据采用的校验类型，短头恢复时补零并与设备配置核对。
    uint32_t data_csum_type;
    // 每个数据校验单元覆盖的字节数，零表示未启用分块数据校验。
    uint32_t csum_block_size;
};
// 24 字节的早期起始记录缺少版本字段，当前回放器识别后拒绝加载。
#define JE_START_V0_SIZE 24
// 32 字节头到版本字段为止，版本 1 和兼容短头的版本 2 均可使用。
#define JE_START_V1_SIZE 32
// 40 字节的完整版本 2 起始记录还包含两个数据校验参数。
#define JE_START_V2_SIZE 40

// 小写把版本、写入范围和数据位置记入日志，回放时还须验证另存的数据。
struct __attribute__((__packed__)) journal_entry_small_write
{
    // 对记录头和变长尾部计算 CRC32C，另存的写入数据单独校验。
    uint32_t crc32;
    // 日志扫描器据此判断当前位置能否解释为一条记录。
    uint16_t magic;
    // 区分普通小写和写入即稳定的小写，决定回放后是否直接稳定化。
    uint16_t type;
    // 记录字节数包含外部位图及可选校验数组，不包含另存的写入数据。
    uint32_t size;
    // 保存前一条记录的 CRC32C，回放开始后据此检查日志是否连续。
    uint32_t crc32_prev;
    // 按对象键查找固定表中的已有版本，决定是否还需恢复这笔小写。
    object_id oid;
    // 与对象键组成脏版本索引键，已被固定表覆盖的旧版本可跳过。
    uint64_t version;
    // 小写在对象内的起始字节位置，也用于确定首个涉及的校验块。
    uint32_t offset;
    // 另存的数据字节数，回放收齐这一范围后才能核验写入内容。
    uint32_t len;
    // small_write entries contain <len> bytes of data which is stored in next sectors
    // data_offset is its offset within journal
    // 相对日志区的字节位置，须与回放器按分配顺序推算的位置一致。
    uint64_t data_offset;
    // 未分块校验时保存整段小写数据的 CRC32C，启用分块校验后置零。
    uint32_t crc32_data; // zero when data_csum_type != 0
    // small_write and big_write entries are followed by the "external" bitmap
    // its size is dynamic and included in journal entry's <size> field
    // 变长尾部先放外部位图，再按写入涉及的校验块数存放校验值。
    uint8_t bitmap[];
    // and then data checksums if data_csum_type != 0
    // uint32_t data_crc32c[];
};

// 大写的数据位于数据区，日志保留恢复对象版本和物理块映射所需的信息。
struct __attribute__((__packed__)) journal_entry_big_write
{
    // 记录校验覆盖位置、写入范围及变长尾部，不读取所指向的数据块。
    uint32_t crc32;
    // 与其他日志类型共用魔数，便于回放器在解析布局前识别记录。
    uint16_t magic;
    // 普通大写与立即稳定的大写共用布局，类型决定恢复后的稳定状态。
    uint16_t type;
    // 以字节计入固定字段、外部位图和可选校验值，供扫描器推进记录位置。
    uint32_t size;
    // 回放已有前驱时须与上一条实际读取的记录校验值匹配。
    uint32_t crc32_prev;
    // 标识占用所指数据块的对象，恢复时据此合并固定表与日志状态。
    object_id oid;
    // 标识本次大写生成的版本，防止把较旧映射当作对象的新内容。
    uint64_t version;
    // 本次有效写入范围相对对象起点的字节偏移。
    uint32_t offset;
    // 记录实际写入的字节数，大写分配整块并不意味着覆盖整块。
    uint32_t len;
    // 相对数据区起点的字节位置，除以数据块大小得到分配器中的块号。
    uint64_t location;
    // small_write and big_write entries are followed by the "external" bitmap
    // its size is dynamic and included in journal entry's <size> field
    // 外部位图从固定字段末尾开始，启用数据校验时其后紧跟校验数组。
    uint8_t bitmap[];
    // and then data checksums if data_csum_type != 0
    // uint32_t data_crc32c[];
};

// 稳定记录只需保存对象和确认边界，回放时交给 mark_stable 恢复稳定状态。
struct __attribute__((__packed__)) journal_entry_stable
{
    // 稳定化前校验记录，避免将损坏的版本边界用于确认写入。
    uint32_t crc32;
    // 以公共魔数识别稳定记录所在的日志位置。
    uint16_t magic;
    // JE_STABLE 使回放器走版本确认分支。
    uint16_t type;
    // 固定长度记录的字节数，校验范围止于目标版本末尾。
    uint32_t size;
    // 将稳定记录接到前一条日志记录的校验链上。
    uint32_t crc32_prev;
    // 只确认此对象的版本，不改变其他对象的稳定状态。
    object_id oid;
    // 本次确认包含的最高对象版本。
    uint64_t version;
};

// 回滚记录保留要退回的版本，重启回放时据此撤销更高的未稳定版本。
struct __attribute__((__packed__)) journal_entry_rollback
{
    // 先校验整条回滚记录，再使用其中的对象和保留边界。
    uint32_t crc32;
    // 与公共日志魔数不符时不能按回滚记录解释后续字节。
    uint16_t magic;
    // JE_ROLLBACK 让回放器把对象版本对交给 mark_rolled_back。
    uint16_t type;
    // 声明回滚记录占用的字节数，供校验和定位下一条记录使用。
    uint32_t size;
    // 用前驱 CRC32C 检查回滚指令是否接在当前回放链上。
    uint32_t crc32_prev;
    // 限定本次回滚要检索的对象版本链。
    object_id oid;
    // 保留到此版本，回滚针对其后的未稳定写入。
    uint64_t version;
};

// 旧引擎用删除记录覆盖先前版本，回放时同时检查固定表和脏版本索引。
struct __attribute__((__packed__)) journal_entry_del
{
    // 对删除目标和版本一并校验，损坏的记录不能用于恢复删除状态。
    uint32_t crc32;
    // 通过日志魔数确认删除记录的起始位置。
    uint16_t magic;
    // JE_DELETE 指示按普通删除恢复，不携带写入数据。
    uint16_t type;
    // 删除记录的字节范围止于删除版本，无需附带写入位图。
    uint32_t size;
    // 前驱校验值用于排除与当前回放序列不连续的旧删除记录。
    uint32_t crc32_prev;
    // 用此对象键查找仍可能被删除记录覆盖的旧映射。
    object_id oid;
    // 删除发生时的对象版本，回放时只把更早的固定表版本视为被覆盖。
    uint64_t version;
};

// 日志扫描器在原始字节上先读取公共头，再按类型选择对应的紧凑记录布局。
struct __attribute__((__packed__)) journal_entry
{
    // 各视图从同一地址开始，磁盘上的实际记录步长由 size 给出。
    union
    {
        // 公共前缀允许扫描器在识别具体业务类型之前检查记录边界和校验链。
        struct __attribute__((__packed__))
        {
            // 当前记录保存的校验值，也是下一条记录应引用的前驱值。
            uint32_t crc32;
            // 扫描时与 JOURNAL_MAGIC 比较，排除无效记录起点。
            uint16_t magic;
            // 决定后续字节按写入、稳定、回滚还是删除布局读取。
            uint16_t type;
            // 从记录起点计量的总字节数，包含变长尾部，用于边界检查和 CRC 计算。
            uint32_t size;
            // 普通记录从第二条起核对前驱校验值，起始记录的同一位置是保留字段。
            uint32_t crc32_prev;
        };
        // 读取首块中的回放偏移和日志版本。
        journal_entry_start start;
        // 通过小写视图找到日志区数据及对应的校验信息。
        journal_entry_small_write small_write;
        // 通过大写视图重建数据区块位置和对象版本的对应关系。
        journal_entry_big_write big_write;
        // 取出需要确认稳定的对象版本对。
        journal_entry_stable stable;
        // 取出回滚后应保留的对象版本边界。
        journal_entry_rollback rollback;
        // 取出删除目标及其版本，用于判断旧映射是否仍有效。
        journal_entry_del del;
    };
};

// 写入和回放共用此算法，把记录开头的校验字段视作四个零字节。
inline uint32_t je_crc32(journal_entry *je)
{
    // 0x48674bc7 = crc32(4 zero bytes)
    // 长度不足四字节时返回零以免减法下溢，否则从第五字节起续算到声明的记录末尾。
    return je->size < 4 ? 0 : crc32c(0x48674bc7, ((uint8_t*)je)+4, je->size-4);
}

// "VITAstor"
// 三种元数据格式共用这一魔数，具体布局还须读取版本字段。
#define BLOCKSTORE_META_MAGIC_V1 0x726F747341544956l
// 格式 1 使用固定槽表，不含格式 2 增加的头校验和条目校验。
#define BLOCKSTORE_META_FORMAT_V1 1
// 格式 2 延续固定槽映射，增加校验配置和 CRC32C 字段。
#define BLOCKSTORE_META_FORMAT_V2 2
// 格式 3 由堆引擎加载，超级块还要记录元数据区大小和已完成的日志序号。
#define BLOCKSTORE_META_FORMAT_HEAP 3

// metadata header (superblock)
// 最早的固定表超级块保存识别信息及解释后续槽位所需的几何参数。
struct __attribute__((__packed__)) blockstore_meta_header_v1_t
{
    // 已有超级块的首字段必须为零，非零时初始化器拒绝按当前格式加载。
    uint64_t zero;
    // 与元数据魔数比较，防止把其他内容当作固定表超级块。
    uint64_t magic;
    // 值为 1 时旧引擎按无校验的槽位布局重新核算元数据长度。
    uint64_t version;
    // 每个元数据块的字节数，决定固定表每块能容纳多少完整槽位。
    uint32_t meta_block_size;
    // 每个数据块的字节数，乘以槽号即可还原数据区相对位置。
    uint32_t data_block_size;
    // 每个位图位覆盖的字节数，与数据块大小共同决定两份位图的长度。
    uint32_t bitmap_granularity;
};

// 格式 2 保留旧头前缀，并附加数据校验配置与超级块自身的校验值。
struct __attribute__((__packed__)) blockstore_meta_header_v2_t
{
    // 与旧头相同的零前缀，加载已有头时先核对该字段。
    uint64_t zero;
    // 用共用元数据魔数识别超级块，具体校验布局由其后的版本决定。
    uint64_t magic;
    // 盘上版本为 2 时先验证头 CRC，再按需切换到带校验的固定槽长度。
    uint64_t version;
    // 元数据块字节数须与启动参数一致，否则每块的槽位边界会改变。
    uint32_t meta_block_size;
    // 固定槽对应的数据块字节数，恢复物理位置时作为块号的乘数。
    uint32_t data_block_size;
    // 位图每位覆盖的字节数，决定槽内校验数组之前的位图占用。
    uint32_t bitmap_granularity;
    // 记录数据校验类型，零表示不为数据块附加分块校验值。
    uint32_t data_csum_type;
    // 单个数据校验块的字节数，用于计算每个固定槽需要的校验值数量。
    uint32_t csum_block_size;
    // 将本字段清零后按格式 2 头的完整长度计算 CRC32C，校验不符则停止启动。
    uint32_t header_csum;
};

// 堆超级块占元数据区首块，恢复器据此核对设备布局并确定序号恢复起点。
struct __attribute__((__packed__)) blockstore_meta_header_v3_t
{
    // 已有头要求此前缀为零，整个首块全零时则进入新盘初始化分支。
    uint64_t zero;
    // 堆格式沿用固定表魔数，还须检查版本才能确认选对了引擎。
    uint64_t magic;
    // 堆恢复器只接受格式 3，遇到固定表版本会退出并要求修正启动配置。
    uint64_t version;
    // 元数据块字节数，扫描跳过首块，回写堆块时也要把块号加一。
    uint32_t meta_block_size;
    // 数据区的分配单元字节数，恢复前核对它以保持块号和物理位置的对应关系。
    uint32_t data_block_size;
    // 位图一位所代表的字节数，启动配置必须与盘上记录一致。
    uint32_t bitmap_granularity;
    // 指定堆条目所用的数据校验类型，恢复器在读取条目之前核对它。
    uint32_t data_csum_type;
    // 数据分块校验的字节粒度，决定复核写入时如何划分校验范围。
    uint32_t csum_block_size;
    // 头 CRC32C 也覆盖后面的区域长度和完成序号，更新序号后必须重新计算。
    uint32_t header_csum;
    // 含超级块的元数据区总字节数，恢复器用它核对配置并限定后续块的扫描范围。
    uint64_t meta_area_size;
    // 持久记录的完成序号为新 LSN 设置下限，也用于判断哪些意图写仍需复核。
    uint64_t completed_lsn;

    // 写头前清零校验字段再回填 CRC32C，格式 3 覆盖整个堆头，其他版本按格式 2 头长计算。
    void set_crc32c();
};

// 32 bytes = 24 bytes + block bitmap (4 bytes by default) + external attributes (also bitmap, 4 bytes by default)
// per "clean" entry on disk with fixed metadata tables
// 固定表中每个槽对应一个数据块，物理位置由槽号推导，变长尾部大小由格式和配置决定。
struct __attribute__((__packed__)) clean_disk_entry
{
    // inode 为零表示空槽，非空槽按对象键加入固定表索引。
    object_id oid;
    // 该槽已保存的对象版本，恢复时用它筛除被覆盖的旧槽及日志写入。
    uint64_t version;
    // 尾部依次容纳内部和外部位图，格式 2 还在其后存放可选数据校验值及末尾的条目 CRC。
    uint8_t bitmap[];
    // Two more fields come after bitmap in metadata version 2:
    // uint32_t data_csum[];
    // uint32_t entry_csum;
};
