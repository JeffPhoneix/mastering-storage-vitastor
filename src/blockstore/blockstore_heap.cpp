// Metadata storage version 3 ("lsm heap")
// Copyright (c) Vitaliy Filippov, 2025+
// License: VNPL-1.1 (see README.md for details)

#undef NDEBUG
#include <assert.h>
#include <string.h>
#include <stddef.h>

#include <stdexcept>
#include <algorithm>

#include "blockstore_heap.h"
#include "../util/allocator.h"
#include "../util/crc32c.h"
#include "../util/xxh_x86dispatch.h"
#include "../util/malloc_or_die.h"

#define BS_HEAP_FREE_MVCC 1
#define BS_HEAP_FREE_MAIN 2
#define META_ALLOC_LEVELS 8

#define BS_HEAP_FREE_SPACE 0xAB8F

#define HEAP_INFLIGHT_DONE 1
#define HEAP_INFLIGHT_COMPACTABLE 2
#define HEAP_INFLIGHT_OVERWRITE 4
#define HEAP_INFLIGHT_GC 8
#define HEAP_INFLIGHT_EXPLICIT 16

#define IMAP_MALLOC_LOW_BITS ((size_t)0x0F)
#define IMAP_MAX_LOW 16
#define POSTPONE_INSERT_COUNT 10

// 内存估算含链节点前缀和一个指针的开销，最后向上对齐到 16 字节。
#define list_item_overhead(a) (((a) + sizeof(heap_list_item_t) - sizeof(heap_entry_t) + sizeof(void*) + 15) & ~15)

// 给 inode 增加一个条带链头，索引扩容时会改写调用者保存的指针。
void inode_map_put(void* & inode_idx, heap_list_item_t* li);
// 按条带查链头，调用者先将 li 置空，哈希索引还会返回可供替换或删除的迭代器。
void inode_map_get(void *inode_idx, heap_inode_map_t::iterator & li_it, heap_list_item_t* & li, uint64_t stripe);
// 只释放条带索引容器，版本节点另由元数据块或在途回收项持有。
void inode_map_free(void* inode_idx);
// 判断现有索引是否已扩成可逐条带续扫的哈希集合。
bool inode_map_is_big(void* & inode_idx);
// 对 inode 下每个非空条带链头各调用一次回调。
void inode_map_iterate(void* & inode_idx, std::function<void(heap_list_item_t*)> cb);
// 条带键保持不变，只把已有索引位置改指新的版本链头。
void inode_map_replace(void* & inode_idx, const heap_inode_map_t::iterator & li_it, heap_list_item_t* new_li);
// 删除最后一个版本对应的条带键，必要时连同 PG 中的 inode 键一起移除。
void inode_map_erase(robin_hood::unordered_flat_map<inode_t, void*, i64hash_t> & pg_idx, void* & inode_idx,
    const heap_inode_map_t::iterator & li_it, heap_list_item_t* li);

// 从内嵌的盘上记录退回内存节点，取得链指针和所属元数据块号。
static inline heap_list_item_t *list_item(heap_entry_t *wr)
{
    return (heap_list_item_t*)((uint8_t*)wr - offsetof(struct heap_list_item_t, entry));
}

// 让仅访问 entry.stripe 的哈希和相等比较器直接使用查询用的条带值。
static inline heap_list_item_t *list_item_key(uint64_t *stripe)
{
    return (heap_list_item_t*)((uint8_t*)stripe - offsetof(struct heap_list_item_t, entry) - offsetof(struct heap_entry_t, stripe));
}

// 沿同一对象的版本链向旧记录移动，到链尾返回空指针。
heap_entry_t *blockstore_heap_t::prev(heap_entry_t *wr)
{
    auto li = list_item(wr);
    return li->prev ? &li->prev->entry : NULL;
}

// 删除、提交和回滚只占公共记录头的字节数。
uint32_t blockstore_heap_t::get_simple_entry_size()
{
    return sizeof(heap_entry_t);
}

// 普通大写需要两份位图，启用分块校验时再给整个数据块预留校验数组。
uint32_t blockstore_heap_t::get_big_entry_size()
{
    return sizeof(heap_big_write_t) + dsk->clean_entry_bitmap_size*2 +
        (!dsk->csum_block_size ? 0 : dsk->data_block_size/dsk->csum_block_size * (dsk->data_csum_type & 0xFF));
}

// 大意图还记录写入范围，关闭分块校验时仍保留四字节供重启核验。
uint32_t blockstore_heap_t::get_big_intent_entry_size()
{
    return sizeof(heap_big_intent_t) + dsk->clean_entry_bitmap_size*2 +
        (!dsk->csum_block_size ? 4 : dsk->data_block_size/dsk->csum_block_size * (dsk->data_csum_type & 0xFF));
}

// 小写只带一份位图，按写入字节区间覆盖的校验块数计算变长尾部。
uint32_t blockstore_heap_t::get_small_entry_size(uint32_t offset, uint32_t len)
{
    return sizeof(heap_small_write_t) + dsk->clean_entry_bitmap_size +
        (!dsk->csum_block_size ? 4 : (dsk->data_csum_type & 0xFF) *
            ((offset+len+dsk->csum_block_size-1)/dsk->csum_block_size - offset/dsk->csum_block_size));
}

// 从记录本身提取计算分块校验数组长度所需的参数。
uint32_t blockstore_heap_t::get_csum_size(heap_entry_t *wr)
{
    // 缓冲小写和原地小意图都只保存本次写入涉及的校验值。
    if (wr->type() == BS_HEAP_SMALL_WRITE || wr->type() == BS_HEAP_INTENT_WRITE)
    {
        return get_csum_size(wr->type(), wr->small().offset, wr->small().len);
    }
    // 大记录的数组覆盖整块，控制记录没有数组，两者都无需传局部范围。
    return get_csum_size(wr->type());
}

// 返回分块校验数组的字节数，算法标识低八位给出单个校验值的宽度。
uint32_t blockstore_heap_t::get_csum_size(uint32_t entry_type, uint32_t offset, uint32_t len)
{
    // 单值校验槽由条目大小函数另算，不计入分块数组。
    if (!dsk->csum_block_size)
    {
        return 0;
    }
    // 起点向下、终点向上取整，跨越校验块边界的局部写要包含两侧。
    if ((entry_type & BS_HEAP_TYPE) == BS_HEAP_SMALL_WRITE ||
        (entry_type & BS_HEAP_TYPE) == BS_HEAP_INTENT_WRITE)
    {
        return ((dsk->data_csum_type & 0xFF) *
            ((offset+len+dsk->csum_block_size-1)/dsk->csum_block_size - offset/dsk->csum_block_size));
    }
    // 大写与大意图按数据块总长度保留所有校验槽。
    else if ((entry_type & BS_HEAP_TYPE) == BS_HEAP_BIG_WRITE ||
        (entry_type & BS_HEAP_TYPE) == BS_HEAP_BIG_INTENT)
    {
        return (dsk->data_block_size/dsk->csum_block_size * (dsk->data_csum_type & 0xFF));
    }
    return 0;
}

// 按当前磁盘布局反推记录应有长度，用来核对盘上声明的 size。
uint32_t heap_entry_t::get_size(blockstore_heap_t *heap)
{
    // 普通大写的固定头只需在公共字段后保存数据块号。
    if (type() == BS_HEAP_BIG_WRITE)
    {
        return heap->get_big_entry_size();
    }
    // 大意图还含偏移和长度，不能套用普通大写的头部尺寸。
    if (type() == BS_HEAP_BIG_INTENT)
    {
        return heap->get_big_intent_entry_size();
    }
    // 两种小记录共用一套范围字段和变长布局。
    if (type() == BS_HEAP_SMALL_WRITE || type() == BS_HEAP_INTENT_WRITE)
    {
        // 声明长度连小写头都容不下时，避免越界读取 offset 和 len。
        if (size < sizeof(heap_small_write_t))
            return heap->get_small_entry_size(0, 0);
        // 头部完整后才能用实际字节范围推算校验尾部。
        return heap->get_small_entry_size(small().offset, small().len);
    }
    return heap->get_simple_entry_size();
}

// 忽略垃圾标志，只有稳定大写、稳定大意图和稳定删除能遮住整条旧链。
bool heap_entry_t::is_overwrite() const
{
    return ((entry_type & ~BS_HEAP_GARBAGE) == (BS_HEAP_BIG_WRITE|BS_HEAP_STABLE) ||
        (entry_type & ~BS_HEAP_GARBAGE) == (BS_HEAP_BIG_INTENT|BS_HEAP_STABLE) ||
        (entry_type & ~BS_HEAP_GARBAGE) == (BS_HEAP_DELETE|BS_HEAP_STABLE));
}

// 稳定的局部更新以及提交、回滚记录需要由压实流程归并。
bool heap_entry_t::is_compactable() const
{
    return !is_overwrite() && (entry_type & BS_HEAP_STABLE) ||
        (entry_type & ~BS_HEAP_GARBAGE) == BS_HEAP_COMMIT ||
        (entry_type & ~BS_HEAP_GARBAGE) == BS_HEAP_ROLLBACK;
}

// LSN 小的记录更旧，同号时让压实产生的覆盖项排在原记录之前供读取。
bool heap_entry_t::is_before(const heap_entry_t *other) const
{
    return lsn < other->lsn || lsn == other->lsn && !is_overwrite() && other->is_overwrite();
}

// 查询这条记录是否已失效但仍占着节点或元数据块空间。
bool heap_entry_t::is_garbage() const
{
    return (entry_type & BS_HEAP_GARBAGE);
}

// 只置失效位，空间记账、数据释放和最终摘链由调用路径分别完成。
void heap_entry_t::set_garbage()
{
    entry_type |= BS_HEAP_GARBAGE;
}

// 外部位图紧随各自的固定头，读请求可从选中的版本复制它。
uint8_t *heap_entry_t::get_ext_bitmap(blockstore_heap_t *heap)
{
    // 两种小写共享带 location、offset 和 len 的头部。
    if (type() == BS_HEAP_SMALL_WRITE || type() == BS_HEAP_INTENT_WRITE)
        return ((uint8_t*)this + sizeof(heap_small_write_t));
    // 普通大写从块号之后开始存放外部位图。
    else if (type() == BS_HEAP_BIG_WRITE)
        return ((uint8_t*)this + sizeof(heap_big_write_t));
    // 大意图要越过额外的写入范围字段。
    else if (type() == BS_HEAP_BIG_INTENT)
        return ((uint8_t*)this + sizeof(heap_big_intent_t));
    // 控制记录不携带可继承的外部位图。
    return NULL;
}

// 内部位图位于外部位图之后，标明大记录所指数据块中哪些粒度已有数据。
uint8_t *heap_entry_t::get_int_bitmap(blockstore_heap_t *heap)
{
    // 普通大写跳过自己的固定头和一份外部位图。
    if (type() == BS_HEAP_BIG_WRITE)
        return ((uint8_t*)this + sizeof(heap_big_write_t) + heap->dsk->clean_entry_bitmap_size);
    // 大意图从更长的固定头起算同一份位图偏移。
    else if (type() == BS_HEAP_BIG_INTENT)
        return ((uint8_t*)this + sizeof(heap_big_intent_t) + heap->dsk->clean_entry_bitmap_size);
    return NULL;
}

// 定位分块校验数组，调用方按记录种类决定数组下标的起点。
uint8_t *heap_entry_t::get_checksums(blockstore_heap_t *heap)
{
    // 未启用分块校验时应另取单值校验槽。
    if (!heap->dsk->csum_block_size)
        return NULL;
    // 非空小写的校验数组从唯一一份位图之后开始。
    if ((type() == BS_HEAP_SMALL_WRITE || type() == BS_HEAP_INTENT_WRITE) && small().len > 0)
        return ((uint8_t*)this + sizeof(heap_small_write_t) + heap->dsk->clean_entry_bitmap_size);
    // 普通大写与大意图都要越过两份位图，但固定头长度不同。
    if (type() == BS_HEAP_BIG_WRITE)
        return ((uint8_t*)this + sizeof(heap_big_write_t) + 2*heap->dsk->clean_entry_bitmap_size);
    if (type() == BS_HEAP_BIG_INTENT)
        return ((uint8_t*)this + sizeof(heap_big_intent_t) + 2*heap->dsk->clean_entry_bitmap_size);
    return NULL;
}

// 为整次写入的单个数据校验值定位存储槽，区别于记录头自身的 checksum。
uint32_t *heap_entry_t::get_checksum(blockstore_heap_t *heap)
{
    if (type() == BS_HEAP_SMALL_WRITE || type() == BS_HEAP_INTENT_WRITE)
    {
        // a zero-length small_write still has a checksum slot reserved by
        // get_small_entry_size when block checksums are off, and its entry
        // checksum covers it - so it has to be filled with a defined value
        // 小写启用分块校验后不再另外保存单值。
        if (heap->dsk->csum_block_size)
            return NULL;
        return (uint32_t*)((uint8_t*)this + sizeof(heap_small_write_t) + heap->dsk->clean_entry_bitmap_size);
    }
    // 大意图的单值位置在第二份位图之后，单值模式由调用者选择。
    if (type() == BS_HEAP_BIG_INTENT)
    {
        return (uint32_t*)((uint8_t*)this + sizeof(heap_big_intent_t) + 2*heap->dsk->clean_entry_bitmap_size);
    }
    return NULL;
}

// 先把块号扩为 64 位，再换算成相对数据区起点的字节偏移。
uint64_t heap_entry_t::big_location(blockstore_heap_t *heap)
{
    return ((uint64_t)big().block_num) * heap->dsk->data_block_size;
}

// 将整块对齐的数据区字节位置压缩成盘上存储的块号。
void heap_entry_t::set_big_location(blockstore_heap_t *heap, uint64_t location)
{
    // 块内偏移另有字段，不能在整除时丢掉位置低位。
    assert(!(location % heap->dsk->data_block_size));
    big().block_num = location / heap->dsk->data_block_size;
}

// 对完整的变长元数据记录计算校验值，包含位图和已写入的数据校验槽。
uint32_t heap_entry_t::calc_checksum(blockstore_disk_t *dsk)
{
    // 暂存盘上值并把自身字段归零，使生成与验证采用完全相同的输入。
    auto old_checksum = checksum;
    checksum = 0;
    uint32_t res = 0;
    // 选择 XXH3 时截取低 32 位，其余配置走 CRC32C。
    if (dsk->data_csum_type == BLOCKSTORE_CSUM_XXH3_32)
        res = (uint32_t)XXH3_64bits(this, size);
    else
        res = ::crc32c(0, (uint8_t*)this, size);
    // 恢复旧值，让加载方仍能拿它与计算结果比较。
    checksum = old_checksum;
    return res;
}

// 从堆取出对应设备的算法配置，复用同一条目校验实现。
uint32_t heap_entry_t::calc_checksum(blockstore_heap_t *heap)
{
    return calc_checksum(heap->dsk);
}

// 把 inode 的池号和条带所属 PG 合成内存分片键。
uint64_t blockstore_heap_t::get_pg_id(inode_t inode, uint64_t stripe)
{
    // 尚未配置分片的池暂把所有对象集中到内部 PG 0。
    uint64_t pg_num = 0;
    // inode 高位编码池号，低位的卷内编号不参与选 PG。
    uint64_t pool_id = (inode >> (64-POOL_ID_BITS));
    auto sh_it = pool_shard_settings.find(pool_id);
    // 仅在已有非零 PG 数时按条带跨度分组，再映射到从 1 开始的 PG。
    if (sh_it != pool_shard_settings.end() && sh_it->second.pg_count > 0)
    {
        // like map_to_pg()
        pg_num = (stripe / sh_it->second.pg_stripe_size) % sh_it->second.pg_count + 1;
    }
    // 保留池号高位，避免不同池中编号相同的 PG 共用索引。
    return ((pool_id << (64-POOL_ID_BITS)) | pg_num);
}

// 借用设备参数和可选的内存缓冲区，分别建立元数据、数据和日志缓冲分配状态。
blockstore_heap_t::blockstore_heap_t(blockstore_disk_t *dsk, uint8_t *buffer_area, int log_level):
    dsk(dsk),
    buffer_area(buffer_area),
    log_level(log_level),
    // 元数据区首块保存超级块，块表只给余下的记录块编号。
    meta_block_count(dsk->meta_area_size/dsk->meta_block_size-1), // first block is the superblock
    // 以大意图的记录长度作为判断还能否容纳最大条目的标准。
    max_entry_size(get_big_intent_entry_size())
{
    // 要求元数据块小于 32 KiB，并且设备已给出非空元数据区。
    assert(dsk->meta_block_size < 32768);
    assert(dsk->meta_area_size > 0);
    // 新空块从普通可分配级别 2 起步，另留两级优先回收垃圾。
    meta_alloc = new multilist_index_t(meta_block_count, META_ALLOC_LEVELS+1, 2);
    // 每个可写元数据块各有一份条目表、占用计数和在写状态。
    block_info.resize(meta_block_count);
    // 数据块编号必须在这里允许的 32 位范围内。
    assert(dsk->block_count <= 0xFFFF0000);
    // Tools may construct the heap without data/buffer geometry (manual
    // dump-meta/write-meta file forms)
    // 有数据区几何参数时才建立按整块分配的位图。
    data_alloc = dsk->block_count ? new allocator_t(dsk->block_count) : NULL;
    // 缓冲分配以位图粒度计数，单次小写最多占少于一个完整数据块的粒度数。
    buffer_alloc = dsk->journal_len
        ? new multilist_alloc_t(dsk->journal_len / dsk->bitmap_granularity, dsk->data_block_size / dsk->bitmap_granularity - 1)
        : NULL;
}

// 先拆除只引用链头的索引，再按节点当前归属释放内存。
blockstore_heap_t::~blockstore_heap_t()
{
    // 逐个分片释放其 inode 下可能独立分配的条带容器。
    for (auto & pgp: block_index)
    {
        for (auto & ip: pgp.second)
        {
            inode_map_free(ip.second);
        }
    }
    // 在途 GC 节点已从块表移出，析构时需要单独收回。
    for (auto & inflight: inflight_lsn)
    {
        // 普通在途写仍由块表持有，不能在这里重复释放。
        if (inflight.flags & HEAP_INFLIGHT_GC)
        {
            free(list_item(inflight.wr));
        }
    }
    // 余下每个节点只从所属元数据块的条目数组释放一次。
    for (auto & inf: block_info)
    {
        for (auto & entry: inf.entries)
        {
            free(entry);
        }
    }
    // 节点释放后清除块表和对象读者状态，再销毁三个分配器。
    block_info.clear();
    object_mvcc.clear();
    delete meta_alloc;
    delete data_alloc;
    delete buffer_alloc;
}

// 从超级块恢复完成线，并为本次扫描和后续新写设置序号下界。
void blockstore_heap_t::start_load(uint64_t completed_lsn)
{
    this->completed_lsn = completed_lsn;
    // The persisted completed_lsn may be larger than the lsn of the last entry which survived:
    // entries above it were still in flight when the power went away. New entries must never
    // reuse an lsn which is at or below completed_lsn, or on the next load they'd look already
    // fsynced and escape the rollback of unfinished writes
    // 即使盘上幸存记录的最大序号较小，也不能重新发放完成线以内的 LSN。
    if (completed_lsn > next_lsn)
    {
        next_lsn = completed_lsn;
    }
}

// 扫描一批完整元数据块，分别向调用者交付合法记录和每块的扫描终点。
int blockstore_heap_t::read_blocks(uint64_t disk_offset, uint64_t disk_size, uint8_t *buf, bool allow_corrupted,
    std::function<void(uint32_t block_num, heap_entry_t* wr)> handle_write,
    std::function<void(uint32_t, uint32_t, uint8_t*)> handle_block)
{
    // 只处理缓冲区内完整的块，末尾不足一块的字节不进入解析。
    for (uint64_t buf_offset = 0; buf_offset + dsk->meta_block_size <= disk_size; buf_offset += dsk->meta_block_size)
    {
        // disk_offset 已扣掉超级块，叠加批内字节偏移即可换算块表下标。
        uint32_t block_num = (disk_offset + buf_offset) / dsk->meta_block_size;
        assert(block_num < block_info.size());
        // 每块从首字节重新扫描，至少还需两字节才能读取长度字段。
        uint32_t block_offset = 0;
        while (block_offset <= dsk->meta_block_size-2)
        {
            // 当前记录直接借用读缓冲，跨批保留时由后续回调另行复制。
            uint8_t *data = buf + buf_offset + block_offset;
            heap_entry_t *wr = (heap_entry_t*)data;
            // 声明长度越过块尾时无法可靠定位本块的下一条记录。
            if (wr->size > dsk->meta_block_size-block_offset)
            {
                fprintf(stderr, "Error: entry is too large in metadata block %u at %u (%u > max %ju bytes). ",
                    block_num, block_offset, wr->size, dsk->meta_block_size-block_offset);
corrupted_block:
                // 宽容模式保留此前已接收的条目，登记整块重写并放弃余部。
                if (allow_corrupted)
                {
                    fprintf(stderr, "Metadata block is corrupted, skipping\n");
                    recheck_modified_blocks.insert(block_num);
                    break;
                }
                else
                {
                    fprintf(stderr, "Metadata is corrupted, aborting\n");
                    // 严格模式把块结构损坏直接报告给初始化调用方。
                    return EDOM;
                }
            }
            // 余量不足公共头或读到空闲标记时，按块尾填充格式解释。
            if (dsk->meta_block_size-block_offset < sizeof(heap_entry_t) ||
                wr->size >= 4 && wr->entry_type == BS_HEAP_FREE_SPACE)
            {
                // Empty end of the block - required to be filled with heap_empty_pattern
                // 空闲长度必须恰好到块尾，足四字节时还必须有正确的类型标记。
                if (wr->size != dsk->meta_block_size-block_offset || wr->size >= 4 && wr->entry_type != BS_HEAP_FREE_SPACE)
                {
                    goto corrupted_block;
                }
                // 合法空闲尾部没有下一条记录，保留其起点交给块回调。
                break;
            }
            // 非空闲记录若连公共头都不完整，无法靠其长度安全前进。
            if (wr->size < sizeof(heap_entry_t))
            {
                fprintf(stderr, "Error: entry is too small in metadata block %u at %u (%u < min %zu bytes). ",
                    block_num, block_offset, wr->size, sizeof(heap_entry_t));
                goto corrupted_block;
            }
            // Garbage collection is only performed when writing new entries into the block
            // because it needs a fake LSN and modified blocks require consecutive modified LSNs
            // At the same time, further modifications _after_ putting new entries into the block,
            // but _before_ writing it, may mark some entries in it as garbage. That's why garbage
            // entries may still be present on disk.
            // 清除上次运行留下的垃圾位，恢复时依据完整版本链重新判断覆盖关系。
            wr->entry_type &= ~BS_HEAP_GARBAGE;
            // 限制类型和标志组合，删除必须稳定，提交与回滚本身不能带稳定位。
            if ((wr->entry_type & BS_HEAP_TYPE) < BS_HEAP_BIG_WRITE ||
                (wr->entry_type & BS_HEAP_TYPE) > BS_HEAP_ROLLBACK ||
                (wr->entry_type & ~(BS_HEAP_TYPE|BS_HEAP_STABLE)) ||
                (wr->entry_type == BS_HEAP_DELETE) ||
                (wr->entry_type == (BS_HEAP_ROLLBACK|BS_HEAP_STABLE)) ||
                (wr->entry_type == (BS_HEAP_COMMIT|BS_HEAP_STABLE)))
            {
                fprintf(stderr, "Error: entry has unknown type %u in metadata block %u at %u. ",
                    wr->entry_type, block_num, block_offset);
corrupted_object:
                // 已知这条记录的边界，宽容模式可以跳过它并继续扫描同块后续条目。
                if (allow_corrupted)
                {
                    fprintf(stderr, "Entry is corrupted, skipping\n");
                    // 记下需要重写的块，前进时仍按坏记录声明的字节数跨过它。
                    recheck_modified_blocks.insert(block_num);
                    block_offset += wr->size;
                    continue;
                }
                else
                {
                    fprintf(stderr, "Metadata is corrupted, aborting\n");
                    // 未允许跳过损坏条目时终止本批加载。
                    return EDOM;
                }
            }
            // 用当前位图和校验配置推算布局，拒绝长度不相符的记录。
            if (wr->size != wr->get_size(this))
            {
                // Check entry size
                fprintf(stderr, "Error: entry %jx:%jx v%ju has invalid size in metadata block %u at %u (%u != %u bytes)\n",
                    wr->inode, wr->stripe, wr->version, block_num, block_offset, wr->size, wr->get_size(this));
                goto corrupted_object;
            }
            // 提交记录必须指向非零版本，零值不能用作提交上界。
            if (wr->entry_type == BS_HEAP_COMMIT && !wr->version)
            {
                fprintf(stderr, "Error: commit entry has zero version in metadata block %u at %u. ",
                    block_num, block_offset);
                goto corrupted_object;
            }
            // Verify crc
            // 此处核验元数据记录本身，写入的数据内容留到重查阶段验证。
            uint32_t expected_checksum = wr->calc_checksum(this);
            // 校验不符的记录不能交给版本索引，按坏条目策略处置。
            if (wr->checksum != expected_checksum)
            {
                fprintf(stderr, "Error: entry %jx:%jx v%ju l%ju in metadata block %u at %u is corrupt (checksum mismatch: expected %08x, got %08x). ",
                    wr->inode, wr->stripe, wr->version, wr->lsn,
                    block_num, block_offset, expected_checksum, wr->checksum);
                goto corrupted_object;
            }
            // Verify offset & len
            // 小写的块内范围不能越过数据块，偏移和长度都要按位图粒度对齐。
            if ((wr->type() == BS_HEAP_SMALL_WRITE || wr->type() == BS_HEAP_INTENT_WRITE) &&
                (wr->small().offset+wr->small().len > dsk->data_block_size ||
                wr->small().offset % dsk->bitmap_granularity ||
                wr->small().len % dsk->bitmap_granularity))
            {
                fprintf(stderr, "Error: %s entry %jx:%jx v%ju has invalid offset/length: %u/%u. Metadata is incompatible with current parameters. ",
                    wr->type() == BS_HEAP_SMALL_WRITE ? "small_write" : "intent_write",
                    wr->inode, wr->stripe, wr->version, wr->small().offset, wr->small().len);
                goto corrupted_object;
            }
            // 大意图的重查范围保存在另一种头部，同样受块界和粒度约束。
            if (wr->type() == BS_HEAP_BIG_INTENT &&
                (wr->big_intent().offset+wr->big_intent().len > dsk->data_block_size ||
                wr->big_intent().offset % dsk->bitmap_granularity ||
                wr->big_intent().len % dsk->bitmap_granularity))
            {
                fprintf(stderr, "Error: big_intent entry %jx:%jx v%ju has invalid offset/length: %u/%u. Metadata is incompatible with current parameters. ",
                    wr->inode, wr->stripe, wr->version, wr->big_intent().offset, wr->big_intent().len);
                goto corrupted_object;
            }
            // 已知数据区大小时，拒绝指向末块以外的大写或大意图。
            if ((wr->type() == BS_HEAP_BIG_INTENT || wr->type() == BS_HEAP_BIG_WRITE) &&
                dsk->block_count && wr->big().block_num >= dsk->block_count)
            {
                fprintf(stderr, "Error: big_write or big_intent entry %jx:%jx v%ju block_num is too large: %u > %ju. Metadata is incompatible with current parameters. ",
                    wr->inode, wr->stripe, wr->version, wr->big_intent().block_num, dsk->block_count);
                goto corrupted_object;
            }
            // 所有结构检查通过后才把块号和记录交给上层建索引。
            handle_write(block_num, wr);
            // 按实际变长记录的字节数推进，下一条紧跟在尾部。
            block_offset += wr->size;
        }
        // 即使宽容模式提前停在坏块处，也把停止偏移和块首地址交给块回调。
        handle_block(block_num, block_offset, buf+buf_offset);
    }
    return 0;
}

// 把本批合法盘上记录复制到堆中，同时重建按对象和按元数据块组织的两套引用。
int blockstore_heap_t::load_blocks(uint64_t disk_offset, uint64_t size, uint8_t *buf, bool allow_corrupted, uint64_t &entries_loaded)
{
    // 输出计数只覆盖本批，初始化层在批次之间累加。
    entries_loaded = 0;
    // 解析失败直接向上传递错误，已执行的记录回调不会在此撤销。
    return read_blocks(disk_offset, size, buf, allow_corrupted, [&](uint32_t block_num, heap_entry_t *wr_orig)
    {
        // 在盘上记录长度之外加上内存链指针和块号，保留完整变长尾部。
        auto alloc_size = wr_orig->size + sizeof(heap_list_item_t) - sizeof(heap_entry_t);
        heap_list_item_t *li = (heap_list_item_t*)malloc_or_die(alloc_size);
        // 先计入所有已分配节点，覆盖关系确定后再单独统计垃圾。
        live_entries++;
        live_memory += list_item_overhead(wr_orig->size);
        // 记住所属块并初始化双向链接，延迟插入的节点也能先归入块表。
        li->block_num = block_num;
        li->prev = li->next = NULL;
        // 复制后初始化层就能复用原始读缓冲。
        memcpy(&li->entry, wr_orig, wr_orig->size);
        auto wr = &li->entry;
        // 新写序号必须超过超级块完成线和本次扫描见到的所有记录。
        if (wr->lsn > next_lsn)
        {
            next_lsn = wr->lsn;
        }
        // 已接收的条目即计数，深链上的实际归并可以推迟到批量收尾。
        entries_loaded++;
        // 单条加载允许暂存插入代价较高的旧版本。
        insert_list_items(&li, 1, true);
        // 按物理块登记节点，并同步更新该块的分配级别和有效字节数。
        modify_alloc(block_num, [&](heap_block_info_t & inf)
        {
            // 首条记录到来时先按最大条目尺寸估计可容纳的节点数。
            if (!inf.entries.size())
                inf.entries.reserve(dsk->meta_block_size / max_entry_size);
            // 块内占用只累计盘上字节，链指针不写入元数据区。
            inf.entries.push_back(li);
            inf.used_space += wr->size;
        });
    }, [&](uint32_t block_num, uint32_t last_offset, uint8_t *buf)
    {
    });
}

// Validate object entry sequence
// 从新到旧核验一条对象链，确认控制记录、稳定边界和局部写基底彼此相容。
bool blockstore_heap_t::validate_object(heap_entry_t *obj)
{
    // 记住尚未找到大写基底的局部写，以便识别悬空的小写。
    heap_entry_t *small_wr = NULL;
    // 记录最新提交和扫描中遇到的最低回滚版本。
    heap_entry_t *commit_wr = NULL, *rollback_wr = NULL;
    // 已遇到稳定写后，较旧且仍有效的写不能处于未提交状态。
    heap_entry_t *stable_wr = NULL;
    // 保留相邻的较新节点，用于核对同号记录及覆盖边界。
    heap_entry_t *next_wr = NULL;
    // 只验证尚未标为垃圾的链段，逐步累积控制记录对旧写的影响。
    for (auto wr = obj; wr && !wr->is_garbage(); wr = prev(wr))
    {
        // 同一 LSN 只允许覆盖项与非覆盖项并存，两个同类记录视为重复。
        if (next_wr && wr->lsn == next_wr->lsn && (wr->is_overwrite() == next_wr->is_overwrite()))
        {
            // Check duplicate lsns
            fprintf(stderr, "Error: there are two entries for %jx:%jx with lsn %ju\n", wr->inode, wr->stripe, wr->lsn);
            return false;
        }
        // 相邻重复检查完成后，较新覆盖项以下的历史不再影响有效对象。
        if (next_wr && next_wr->is_overwrite())
        {
            // Don't care if the object is overwritten/deleted
            return true;
        }
        // 当前记录成为下一轮比较时较新的邻居。
        next_wr = wr;
        // 回滚只收紧后续旧写允许保留的版本上界。
        if (wr->type() == BS_HEAP_ROLLBACK)
        {
            if (!rollback_wr || wr->version < rollback_wr->version)
                rollback_wr = wr;
            continue;
        }
        // 提交记录用于判断旧写是否稳定，本身不提供数据基底。
        if (wr->type() == BS_HEAP_COMMIT)
        {
            // 较旧提交若超过最新提交版本，说明提交顺序不合法。
            if (commit_wr && wr->version > commit_wr->version)
            {
                // commit may not come before commit with a smaller version
                fprintf(stderr, "Error: commit entry %jx:%jx v%ju l%ju comes before a commit entry v%ju l%ju\n",
                    wr->inode, wr->stripe, wr->version, wr->lsn, commit_wr->version, commit_wr->lsn);
                return false;
            }
            // 首次遇到的提交保留为后续比较基准。
            if (!commit_wr)
            {
                commit_wr = wr;
            }
            continue;
        }
        // 写记录自带稳定位时直接建立稳定边界。
        if (wr->entry_type & BS_HEAP_STABLE)
        {
            stable_wr = wr;
        }
        // 已被回滚的非稳定写不参与稳定性冲突判断，仍继续核对链的结构。
        else if (rollback_wr && wr->version > rollback_wr->version)
        {
            // neither stable nor unstable but ignored
        }
        // 未显式标稳的写也可能已被较新的提交覆盖。
        else if (commit_wr && wr->version <= commit_wr->version)
        {
            stable_wr = wr;
        }
        else
        {
            // 若较新写已经稳定，剩下的未提交旧写会使版本顺序不成立。
            if (stable_wr)
            {
                // a stable write may not come over unstable
                fprintf(stderr, "Error: uncommitted entry %jx:%jx v%ju l%ju comes before a committed entry v%ju l%ju\n",
                    wr->inode, wr->stripe, wr->version, wr->lsn, stable_wr->version, stable_wr->lsn);
                return false;
            }
        }
        // 小写或原地意图需要更旧的大记录提供完整数据块。
        if (wr->type() == BS_HEAP_SMALL_WRITE || wr->type() == BS_HEAP_INTENT_WRITE)
        {
            small_wr = wr;
        }
        // 大写和大意图都能补齐此前局部写缺少的基底。
        else if (wr->type() == BS_HEAP_BIG_WRITE || wr->type() == BS_HEAP_BIG_INTENT)
        {
            small_wr = NULL;
        }
        // 删除切断了旧数据来源，未找到基底的小写不能直接叠在删除上。
        else if (wr->type() == BS_HEAP_DELETE)
        {
            if (small_wr)
            {
                // small_write may not come over delete
                fprintf(stderr, "Error: entry %jx:%jx v%ju l%ju comes over a DELETE but a BIG_WRITE or BIG_INTENT is expected\n",
                    small_wr->inode, small_wr->stripe, small_wr->version, small_wr->lsn);
                return false;
            }
        }
    }
    // 扫到链尾仍有悬空局部写，无法从这条链还原对象。
    if (small_wr)
    {
        fprintf(stderr, "Error: entry %jx:%jx v%ju l%ju comes first but a BIG_WRITE or BIG_INTENT is expected before it\n",
            small_wr->inode, small_wr->stripe, small_wr->version, small_wr->lsn);
        return false;
    }
    return true;
}

// 扫描结束后把延迟记录按对象成批归并，补全重查要遍历的版本链。
void blockstore_heap_t::finish_load()
{
    // 没有延迟项时可直接结束，重复调用不会再次插入已归并的记录。
    if (postponed_items.size())
    {
        // Sort "postponed" items and load in batches
        // 先按 inode 和条带聚集同一对象，再按版本链的新旧顺序排列。
        std::sort(postponed_items.begin(), postponed_items.end(), [](const heap_list_item_t* a, const heap_list_item_t* b)
        {
            return a->entry.inode < b->entry.inode || a->entry.inode == b->entry.inode &&
                (a->entry.stripe < b->entry.stripe || a->entry.stripe == b->entry.stripe &&
                    !a->entry.is_before(&b->entry)); // object ASC, lsn DESC
        });
        // 用半开区间记录当前对象的连续条目，末端允许走到数组长度。
        size_t s = 0, e, n = postponed_items.size();
        for (e = 1; e <= n; e++)
        {
            // 到数组末端或对象键切换时一次交付上一组。
            if (e >= n || postponed_items[e]->entry.inode != postponed_items[s]->entry.inode ||
                postponed_items[e]->entry.stripe != postponed_items[s]->entry.stripe)
            {
                // 批量归并禁止再次延迟，确保随后能从链头看到全部版本。
                insert_list_items(postponed_items.data()+s, e-s, false);
                s = e;
            }
        }
        // 节点已挂入索引和块表，只清除暂存指针。
        postponed_items.clear();
    }
}

// Count the newest entries of the object which have to be rechecked after a restart, i.e.
// the ones whose data may be absent from the disk even though the entry itself is there.
// Those are buffered small writes - their data is written in parallel with the entry - and
// the newest intent write if it wasn't fsynced yet.
// A big-redirect intent may also be hidden under a series of small writes: it is acked as
// soon as its entry is written, without an explicit data fsync, so a power outage may drop
// its data from the disk cache while keeping the entry. Its data block belongs to it alone,
// so rechecking it is always safe. In-place intent writes are only rechecked when they're
// the newest entry - the block under them may have been rewritten by a later compaction,
// which would make the recheck fail on perfectly good data.
// <need_data> is set if any of them requires reading the data device, i.e. if the recheck
// can't be done synchronously in memory.
// Commit and rollback entries carry no data of their own, but they're kept in the object's
// chain, so a stabilize or a rollback right after a write leaves one sitting on top of - or
// in between - the writes whose data still has to be rechecked. Skip over them.
// 越过不携带数据的提交和回滚，定位下一条需要判断是否重查的记录。
heap_entry_t *blockstore_heap_t::skip_commits(heap_entry_t *wr)
{
    while (wr && (wr->type() == BS_HEAP_COMMIT || wr->type() == BS_HEAP_ROLLBACK))
    {
        wr = prev(wr);
    }
    return wr;
}

// 统计本轮应核验的数据读次数，并告知调度方是否必须访问数据设备。
int blockstore_heap_t::count_recheck_entries(heap_entry_t *obj, bool & need_data)
{
    int count = 0;
    // 默认只需缓冲区内容，遇到应重查的意图才要求读取数据区。
    need_data = false;
    // 忽略链头控制记录后保存最新数据项，以限制原地意图的重查位置。
    auto wr = skip_commits(obj);
    auto newest = wr;
    // 收集链首连续的缓冲小写，每次跨过夹在两次写之间的控制记录。
    for (; wr && wr->type() == BS_HEAP_SMALL_WRITE; wr = skip_commits(prev(wr)))
    {
        // Zero-sized writes have nothing to read and verify
        // 零长度写没有数据读，不能占用异步完成计数。
        if (wr->small().len > 0)
            count++;
    }
    // 完成线以上的非空大意图可藏在小写下，原地小意图则必须是最新数据项。
    if (wr && wr->lsn > completed_lsn &&
        (wr->type() == BS_HEAP_BIG_INTENT || wr == newest && wr->type() == BS_HEAP_INTENT_WRITE) &&
        (wr->type() == BS_HEAP_BIG_INTENT ? wr->big_intent().len : wr->small().len) > 0)
    {
        // 额外加入一次数据区读，不能再仅靠内存中的缓冲副本完成核验。
        count++;
        need_data = true;
    }
    return count;
}

// 从各分片的条带链头构造首次重查队列，每个对象暂只排一次。
void blockstore_heap_t::fill_recheck_queue()
{
    // 遍历所有已加载分片，再逐个访问其中的 inode。
    for (auto & pgp: block_index)
    {
        for (auto & ip: pgp.second)
        {
            // 统一展开单节点、数组和哈希集合三种条带索引。
            inode_map_iterate(ip.second, [&](heap_list_item_t *li)
            {
                auto obj = &li->entry;
                bool need_data = false;
                // 这里只筛选有实际数据要读的对象，出队时再决定同步或异步。
                if (count_recheck_entries(obj, need_data) > 0)
                {
                    recheck_queue.push_back(obj);
                }
            });
        }
    }
}

// 重查剔除未完成写后，依据幸存链重建空间占用、垃圾计数和压实候选。
int blockstore_heap_t::mark_used_blocks()
{
    int res = 0;
    std::vector<heap_list_item_t*> used_by;
    // 只有兼容重复占用的模式需要为每个数据块保留首次认领节点。
    if (dsk->skip_double_claim)
    {
        used_by.resize(dsk->block_count);
    }
    // 逐分片和 inode 扫描，遍历期间先不删除索引中的键。
    for (auto & pgp: block_index)
    {
        for (auto & ip: pgp.second)
        {
            // 每个条带从最新记录向旧版本追溯实际仍被引用的存储。
            inode_map_iterate(ip.second, [&](heap_list_item_t *li)
            {
                // 同一对象可含多条可压实记录，启动队列只需放一次对象键。
                bool added = false;
                auto wr = &li->entry;
                // 链结构错误时停止登记该对象，保留错误供外层初始化判定失败。
                if (!validate_object(wr))
                {
                    res = EDOM;
                    return;
                }
                // 没有旧版本需要遮挡的零版本删除可以回收，非零墓碑仍要保留。
                if (wr->entry_type == (BS_HEAP_DELETE|BS_HEAP_STABLE) && !li->prev &&
                    wr->version == 0)
                {
                    // Without a version it's a delete, not a tombstone
                    // 标记删除节点失效并累计其内存开销，节点暂留在块表中。
                    wr->set_garbage();
                    garbage_entries++;
                    garbage_memory += list_item_overhead(wr->size);
                    // 把该记录的盘上长度转为本块可回收字节。
                    modify_alloc(li->block_num, [&](heap_block_info_t & inf)
                    {
                        inf.garbage_space += wr->size;
                    });
                    // 跳过后面的占用扫描，避免再次登记这个孤立删除。
                    li = NULL;
                }
                // 首个稳定覆盖项本身仍有效，只有它下面的旧链无需认领数据。
                bool overwritten = false;
                // 从链头向后处理所有物理节点，包括需要统计为垃圾的旧版本。
                for (; li; li = li->prev)
                {
                    auto wr = &li->entry;
                    // 已跨过覆盖边界的记录只计垃圾，避免重复认领已被替换的空间。
                    if (overwritten)
                    {
                        wr->set_garbage();
                        garbage_entries++;
                        garbage_memory += list_item_overhead(wr->size);
                        // 每个旧版本可能位于不同元数据块，按节点自身块号调整分配索引。
                        modify_alloc(li->block_num, [&](heap_block_info_t & inf)
                        {
                            inf.garbage_space += wr->size;
                        });
                        continue;
                    }
                    // 只有缓冲小写单独占用日志区，原地意图共享底层数据块。
                    if (wr->type() == BS_HEAP_SMALL_WRITE)
                    {
                        // 非空小写的起始粒度若已占用，不能再把同一位置分给第二条记录。
                        if (!is_buffer_area_free(wr->small().location, wr->small().len))
                        {
                            fprintf(stderr, "Error: double-claimed %u bytes in buffer area at %ju, second time by %jx:%jx l%ju\n",
                                wr->small().len, wr->small().location, wr->inode, wr->stripe, wr->lsn);
                            // 缓冲区冲突没有数据块兼容清理分支，返回元数据错误。
                            res = EDOM;
                            return;
                        }
                        // 按保存的字节位置和长度向缓冲分配器重新登记整段。
                        use_buffer_area(wr->inode, wr->small().location, wr->small().len);
                    }
                    // 大写和大意图都以完整物理数据块为占用单位。
                    else if (wr->type() == BS_HEAP_BIG_WRITE || wr->type() == BS_HEAP_BIG_INTENT)
                    {
                        // 本次恢复中已有记录认领这个块时，先解决归属冲突。
                        if (is_data_used(wr->big_location(this)))
                        {
                            // 兼容模式允许依据两条链的 LSN 范围清除冲突对象。
                            if (dsk->skip_double_claim)
                            {
                                // There was a bug in 3.0.x before 3.0.16 - deletion entries were sometimes
                                // removed from the disk earlier than previous big_writes. Provide a workaround
                                // for stores affected by this bug: ignore such objects on start.
                                // 找到先前登记的节点，用它与当前节点比较写入先后。
                                auto prev_li = used_by[wr->big().block_num];
                                assert(prev_li);
                                // Newer LSN must be trusted. Remove the older object.
                                fprintf(stderr, "Block %u is double-claimed by entries %jx:%jx l%ju and %jx:%jx l%ju\n",
                                    wr->big().block_num, prev_li->entry.inode, prev_li->entry.stripe, prev_li->entry.lsn, wr->inode, wr->stripe, wr->lsn);
                                // 返回真表示当前对象也被清除，不能再登记它的旧版本或数据块。
                                if (init_erase_double_claim(prev_li, li))
                                {
                                    return;
                                }
                            }
                            else
                            {
                                fprintf(stderr, "Error: double-claimed data block %u, second time by %jx:%jx l%ju\n",
                                    wr->big().block_num, wr->inode, wr->stripe, wr->lsn);
                                // 未启用兼容清理时，重复指向物理块会使启动失败。
                                res = EDOM;
                                return;
                            }
                        }
                        // 保存最终保留的认领者，供后续对象再次撞到同一块时查找。
                        if (dsk->skip_double_claim)
                        {
                            // Record the object which uses the data block
                            used_by[wr->big().block_num] = li;
                        }
                        // 将块号换成数据区字节位置，恢复分配位和空间统计。
                        use_data(wr->inode, wr->big_location(this));
                    }
                    // 每条需要归并的有效记录都计入待压实数量。
                    if (wr->is_compactable())
                    {
                        to_compact_count++;
                        // 同一条链第一次遇到候选时才把对象键放进启动压实队列。
                        if (!added)
                        {
                            compact_queue.push_back((object_id){ .inode = wr->inode, .stripe = wr->stripe });
                            added = true;
                        }
                    }
                    // 覆盖项自身的占用已登记，从下一条旧记录起只统计垃圾。
                    if (wr->is_overwrite())
                    {
                        overwritten = true;
                    }
                }
            });
        }
    }
    // 所有索引遍历结束后才能安全摘除兼容清理暂存的冲突节点。
    for (auto li: init_erase_items)
    {
        unlink_list_item(li);
    }
    init_erase_items.clear();
    // 启动即回收时直接收紧块表，并将改变的块交给初始化层重写。
    if (dsk->gc_on_start)
    {
        recheck_full_gc();
    }
    return res;
}

// 对恢复过程中已经登记过的坏记录，按存储类型撤销其空间占用。
void blockstore_heap_t::init_free_bad_entry(heap_entry_t *wr)
{
    // 缓冲小写释放原先登记的日志区范围。
    if (wr->type() == BS_HEAP_SMALL_WRITE)
    {
        free_buffer_area(wr->inode, wr->small().location, wr->small().len);
    }
    // 大记录释放整块，控制记录和原地小意图没有独立的数据分配。
    else if (wr->type() == BS_HEAP_BIG_WRITE || wr->type() == BS_HEAP_BIG_INTENT)
    {
        free_data(wr->inode, wr->big_location(this));
    }
}

// 从物理块表移除坏节点并标记待重写，版本链的摘除由调用者安排。
void blockstore_heap_t::init_erase_bad_entry(heap_list_item_t *li)
{
    // 在统一的分配记账入口内修改块内容，保持有效容量与分级一致。
    modify_alloc(li->block_num, [&](heap_block_info_t & inf)
    {
        // 按节点地址匹配，避免把同对象其他版本从块表中误删。
        for (size_t i = 0; i < inf.entries.size(); i++)
        {
            if (inf.entries[i] == li)
            {
                inf.entries.erase(inf.entries.begin()+i);
                break;
            }
        }
        // 总占用始终扣除记录长度，原先已失效的节点还要同步扣减垃圾量。
        inf.used_space -= li->entry.size;
        inf.garbage_space -= (li->entry.is_garbage() ? li->entry.size : 0);
    });
    // 同一块可删除多条记录，集合只保留一次写回请求。
    recheck_modified_blocks.insert(li->block_num);
}

// 处理恢复时的数据块重复认领，返回值表示当前遍历的对象是否被清除。
bool blockstore_heap_t::init_erase_double_claim(heap_list_item_t *prev_li, heap_list_item_t *cur_li)
{
    bool erase_prev = false;
    bool erase_cur = false;
    // 先前认领者的记录更旧时，先选它作为清除对象。
    if (prev_li->entry.lsn < cur_li->entry.lsn)
    {
        erase_prev = true;
        auto latest_li = prev_li;
        // 从冲突记录向更新方向追到链头，判断旧对象是否还写过更晚的版本。
        while (latest_li->next)
        {
            latest_li = latest_li->next;
        }
        // 旧对象的写入区间延伸到当前认领之后，两个对象都会被剔除。
        if (latest_li->entry.lsn >= cur_li->entry.lsn)
        {
            // LSN ranges intersect, erase both
            erase_cur = true;
        }
    }
    else
    {
        // 当前记录较旧或同号时，优先清除当前正在扫描的对象。
        erase_cur = true;
        auto latest_li = cur_li;
        // 查出当前对象最新的 LSN，不能只比较发生冲突的两个节点。
        while (latest_li->next)
        {
            latest_li = latest_li->next;
        }
        // 此方向还要求对象键不同，且当前链延伸到先前认领的 LSN 才同时清除对方。
        if ((latest_li->entry.inode != prev_li->entry.inode ||
            latest_li->entry.stripe != prev_li->entry.stripe) &&
            latest_li->entry.lsn >= prev_li->entry.lsn)
        {
            // LSN ranges intersect, erase both
            erase_prev = true;
        }
    }
    // 先前对象已经过占用扫描，清除它时要撤销有效链段的分配。
    if (erase_prev)
    {
        fprintf(stderr, "Erasing object %jx:%jx due to double-claim\n", prev_li->entry.inode, prev_li->entry.stripe);
        auto erase_li = prev_li;
        // 回到先前对象的链头，包含冲突节点之上的局部写。
        while (erase_li->next)
        {
            erase_li = erase_li->next;
        }
        bool overwritten = false;
        // 逐项从物理块表删除整条链，索引变更延迟到外层遍历结束。
        while (erase_li)
        {
            auto prev_erase_li = erase_li->prev;
            // 覆盖边界以下没有登记过占用，不能再次释放那些旧引用。
            if (!overwritten)
            {
                // 先撤销当前节点已登记的空间，再判断下一轮是否越过覆盖点。
                init_free_bad_entry(&erase_li->entry);
                overwritten = erase_li->entry.is_overwrite();
            }
            // 无论是否占用数据，都要从所属元数据块的重写内容中移除。
            init_erase_bad_entry(erase_li);
            // Can't erase (mutate map) while iterating, so postpone it
            init_erase_items.push_back(erase_li);
            erase_li = prev_erase_li;
        }
    }
    // 当前对象只扫描到冲突位置，较新和较旧的两段需要分别清理。
    if (erase_cur)
    {
        fprintf(stderr, "Erasing object %jx:%jx due to double-claim\n", cur_li->entry.inode, cur_li->entry.stripe);
        // 向链头撤销已登记的新版本，当前冲突节点还没有认领成功。
        auto erase_li = cur_li->next;
        while (erase_li)
        {
            // Only newer entries are marked as used
            auto next_erase_li = erase_li->next;
            // 较新节点已经计入分配器，先归还空间再移出块表。
            init_free_bad_entry(&erase_li->entry);
            init_erase_bad_entry(erase_li);
            // Can't erase (mutate map) while iterating, so postpone it
            init_erase_items.push_back(erase_li);
            erase_li = next_erase_li;
        }
        // 从冲突节点向旧版本只删除元数据，避免释放仍归其他对象所有的块。
        erase_li = cur_li;
        // Older ones are not
        while (erase_li)
        {
            auto prev_erase_li = erase_li->prev;
            init_erase_bad_entry(erase_li);
            // Can't erase (mutate map) while iterating, so postpone it
            // 暂存仍需摘链的节点，不在条带遍历回调内修改索引。
            init_erase_items.push_back(erase_li);
            erase_li = prev_erase_li;
        }
    }
    // 调用者据此决定是否停止当前链的扫描。
    return erase_cur;
}

// 启动阶段直接摘除所有已标记垃圾，收紧块表并登记需要重写的块。
void blockstore_heap_t::recheck_full_gc()
{
    uint32_t block_num = 0;
    // 数组顺序就是元数据块号，未修改的块也要推进编号。
    for (auto & inf: block_info)
    {
        // Instantly collect all garbage on restart
        // 没有垃圾字节的块保持原样，不增加启动写回量。
        if (inf.garbage_space > 0)
        {
            if (log_level > 5)
            {
                fprintf(stderr, "Clearing %u out of %u garbage bytes in block %u\n", inf.garbage_space, inf.used_space, block_num);
            }
            // 分别记录实际移除的字节数、扫描下标和幸存条目的写入下标。
            uint32_t collected_garbage = 0;
            size_t i = 0, j = 0;
            // 原地压紧节点数组，保留幸存条目原有的块内顺序。
            for (; i < inf.entries.size(); i++)
            {
                // 失效节点先累计长度再摘链，释放后不能再读取其 size。
                if (inf.entries[i]->entry.is_garbage())
                {
                    collected_garbage += inf.entries[i]->entry.size;
                    unlink_list_item(inf.entries[i]);
                }
                else
                {
                    // 前面出现过垃圾时，让幸存节点填入最早空出的槽。
                    if (j != i)
                        inf.entries[j] = inf.entries[i];
                    j++;
                }
            }
            // 截掉尾部旧指针，后续序列化只遍历保留下来的节点。
            inf.entries.resize(j);
            // 同额扣减总占用和垃圾量，重新计算块的分配优先级。
            modify_alloc(block_num, [&](heap_block_info_t & inf)
            {
                inf.used_space -= collected_garbage;
                inf.garbage_space -= collected_garbage;
            });
            // 初始化层稍后将收紧后的整块内容写回原位置。
            recheck_modified_blocks.insert(block_num);
        }
        block_num++;
    }
}

// The entries which were hiding under the ones just dropped are the newest ones of the object
// now, and their data may be unfinished just as well - a redirect intent acked without a data
// fsync, or a buffered small write, both of which the outage may have left without their data.
// So look at what became visible and recheck it too
// 删除坏写后按对象键重新取链头，让新露出的旧写也有机会接受重查。
void blockstore_heap_t::recheck_requeue(object_id oid)
{
    auto obj = read_entry(oid);
    // 整条链已被删除时没有可排队的对象。
    if (obj)
    {
        recheck_queue.push_back(obj);
    }
}

// 从链头回退到最早失败写之前，同时保留仍作用于幸存版本的控制记录。
void blockstore_heap_t::recheck_drop_entries(heap_entry_t *obj, heap_entry_t *bad_wr)
{
    // write entry is invalid, erase it and all newer entries
    int bad_count = 1;
    for (auto wr = obj; wr && wr != bad_wr; wr = prev(wr))
    {
        if (wr->type() != BS_HEAP_COMMIT && wr->type() != BS_HEAP_ROLLBACK)
            bad_count++;
    }
    // 先保存坏写的旧邻居，作为本次摘链不应跨越的边界。
    auto prev_wr = prev(bad_wr);
    if (prev_wr)
    {
        fprintf(stderr, "Notice: %u unfinished %s to %jx:%jx v%ju since good lsn %ju, rolling back\n",
            bad_count, bad_count > 1 ? "writes" : "write", obj->inode, obj->stripe, obj->version, prev_wr->lsn);
    }
    else
    {
        fprintf(stderr, "Notice: the whole object %jx:%jx only has unfinished writes, rolling back\n", obj->inode, obj->stripe);
    }
    // 从原链头开始删除，直到遇到坏写下面应保留的第一条记录。
    auto li = list_item(obj);
    while (li && prev_wr != &li->entry)
    {
        // 当前节点可能立即释放，先保存向旧版本继续遍历的指针。
        auto prev = li->prev;
        auto type = li->entry.type();
        // 控制记录虽更新，若目标版本严格低于坏写，仍要维持旧版本的提交或回滚结果。
        if ((type == BS_HEAP_COMMIT || type == BS_HEAP_ROLLBACK) && li->entry.version < bad_wr->version)
        {
            // A commit or a rollback of an older version refers to versions which are below
            // the unfinished write and survive it, so it has to survive too - otherwise a
            // version the client was told is stable would silently become unstable again
            li = prev;
            continue;
        }
        // Small writes may be stacked on top of an intent write, so the types may differ
        // 此处只允许撤销重查覆盖的写入种类及随附的控制记录。
        assert(type == BS_HEAP_SMALL_WRITE || type == BS_HEAP_INTENT_WRITE ||
            type == BS_HEAP_BIG_INTENT || type == BS_HEAP_COMMIT || type == BS_HEAP_ROLLBACK);
        // 先从物理块移走并登记修复，再改版本索引和释放节点。
        init_erase_bad_entry(li);
        unlink_list_item(li);
        li = prev;
    }
}

// Verify the data of a rechecked entry, skipping the checksum blocks which newer entries of the
// same object overwrite. Compaction merges those newer writes into the data block in place: it
// changes bytes which <wr>'s checksums still describe, without touching <wr> itself. Nothing ever
// reads those bytes from <wr> - they're shadowed - so a mismatch there means nothing.
// A shadow only holds while the entry casting it stays, though: the very same recheck may find
// that newer entry unfinished and drop it, and then the bytes under it become visible again.
// So entries which this recheck is about to drop cast no shadow. This is why the entry needing
// a data read is always verified last, see recheck_start_reads() - by then it is already known
// which of the entries above it survive.
// This is only exact while a checksum block isn't larger than the write granularity. With larger
// blocks an overwritten part poisons the checksum of the whole block, and skipping the block
// would hide a genuinely unfinished write in the rest of it - so there the flusher instead makes
// sure such an entry is below the persisted completed_lsn and never gets rechecked at all,
// see the big_intent trim in journal_flusher_co::loop()
// 校验一条重查读的结果，只跳过确定会被幸存新写完整遮住的校验块。
bool blockstore_heap_t::recheck_verify(heap_recheck_state_t *st, heap_entry_t *wr, uint8_t *buf)
{
    auto obj = st->obj;
    // 无法按写粒度区分遮挡、记录就在链头或数据有独立缓冲副本时直接整段校验。
    if (!dsk->csum_block_size || dsk->csum_block_size > dsk->bitmap_granularity ||
        wr == obj || wr->type() == BS_HEAP_SMALL_WRITE)
    {
        // The newest entry isn't shadowed by anything, and a small write has its own copy
        // of the data in the buffer area which compaction only ever reads
        return calc_checksums(wr, buf, false);
    }
    uint32_t start = 0, end = 0;
    uint8_t *bitmap = NULL;
    // 大意图使用自己的块内字节范围，并按内部位图辨别有效数据。
    if (wr->type() == BS_HEAP_BIG_INTENT)
    {
        start = wr->big_intent().offset;
        end = start + wr->big_intent().len;
        bitmap = wr->get_int_bitmap(this);
    }
    else
    {
        // 原地小意图只核验本次写入范围，没有独立的内部位图。
        assert(wr->type() == BS_HEAP_INTENT_WRITE);
        start = wr->small().offset;
        end = start + wr->small().len;
    }
    // 校验数组按字节定位，每个槽的宽度取自算法编码。
    uint32_t csum_size = (dsk->data_csum_type & 0xFF);
    uint8_t *csums = wr->get_checksums(this);
    // 大意图数组从数据块首部编号，小意图数组已从写入范围起点编号。
    if (wr->type() == BS_HEAP_BIG_INTENT)
        csums += start/dsk->csum_block_size * csum_size;
    bool ok = true;
    // 对每个校验块单独判断新版本是否已经取代这段数据。
    for (uint32_t pos = start; pos < end; pos += dsk->csum_block_size)
    {
        bool shadowed = false;
        // 只检查待验证记录上方的新写，找到一个有效遮挡就停止内层扫描。
        for (auto newer = obj; newer && newer != wr && !shadowed; newer = prev(newer))
        {
            // 控制记录不写数据，已知将随坏写一起撤销的新写也不能遮挡旧内容。
            if (newer->type() != BS_HEAP_SMALL_WRITE && newer->type() != BS_HEAP_INTENT_WRITE ||
                st->bad_wr && newer->lsn >= st->bad_wr->lsn)
                continue;
            // 按半开字节区间判断交叠，相邻但不相交的写不会掩盖当前块。
            shadowed = newer->small().offset < pos+dsk->csum_block_size &&
                newer->small().offset+newer->small().len > pos;
        }
        // 已被幸存新写替代的字节可能由压实改写，不再与旧校验值比较。
        if (shadowed)
            continue;
        // 校验槽和读缓冲相对写入起点移动，位图判断仍使用对象内绝对偏移。
        ok = calc_block_checksums((uint32_t*)(csums + (pos-start)/dsk->csum_block_size * csum_size),
            buf + (pos-start), bitmap, pos, pos+dsk->csum_block_size, false, NULL) && ok;
    }
    return ok;
}

// 在全局并发额度内为一个对象续发重查读，返回本次实际交给读取回调的数量。
int blockstore_heap_t::recheck_start_reads(heap_recheck_state_t *st)
{
    int started = 0;
    // 已全部发出的对象只需等待回调，不能再次提交相同读取。
    if (st->sent_reads >= st->total_reads)
        return 0;
    // 队列深度由所有对象共享，尚未发送的部分留给后续回调续排。
    while (recheck_in_progress < recheck_queue_depth)
    {
        // 沿保存的游标越过控制记录，取下一条含数据的写。
        auto wr = skip_commits(st->next_wr);
        uint64_t loc = 0, len = 0;
        bool from_data = false;
        // 缓冲小写的 location 已是相对日志区起点的字节位置。
        if (wr->type() == BS_HEAP_SMALL_WRITE)
        {
            loc = wr->small().location;
            len = wr->small().len;
        }
        // 大意图自带数据块号，叠加块内偏移即可定位待核验的字节。
        else if (wr->type() == BS_HEAP_BIG_INTENT)
        {
            auto & bi = wr->big_intent();
            loc = (uint64_t)bi.block_num * dsk->data_block_size + bi.offset;
            len = bi.len;
            // 请求初始化层选择数据设备并加上数据区基址。
            from_data = true;
        }
        else
        {
            assert(wr->type() == BS_HEAP_INTENT_WRITE);
            // 原地小意图没有独立块号，沿旧链寻找它所修改的大记录。
            auto prev_wr = prev(wr);
            // 这里只跨过类型和稳定标志都相同的连续意图。
            while (prev_wr && prev_wr->entry_type == wr->entry_type)
            {
                // Skip other intent_writes
                prev_wr = prev(prev_wr);
            }
            // 找不到稳定标志匹配的大写或大意图时，无法确定原地写的数据来源。
            if (!prev_wr || prev_wr->entry_type != (BS_HEAP_BIG_WRITE | (wr->entry_type & BS_HEAP_STABLE)) &&
                prev_wr->entry_type != (BS_HEAP_BIG_INTENT | (wr->entry_type & BS_HEAP_STABLE)))
            {
                fprintf(stderr, "Error: intent_write entry %jx:%jx v%ju l%ju is not written over a big_write\n",
                    wr->inode, wr->stripe, wr->version, wr->lsn);
                // 该结构错误直接中止启动，不进入数据校验失败的回退流程。
                exit(1);
            }
            // 用基底的整块位置加小意图的块内偏移，读取本次改写范围。
            loc = wr->small().offset + prev_wr->big_location(this);
            len = wr->small().len;
            from_data = true;
        }
        // 零长度项只推进版本游标，不增加提交数和在途数。
        if (!len)
        {
            // Zero-sized entries have nothing to read and verify
            st->next_wr = prev(wr);
            continue;
        }
        // 同一对象尚有新写未查完时暂缓数据区读，等遮挡关系确定后再发。
        if (from_data && st->checked_reads < st->sent_reads)
        {
            // Part of this entry's data may be shadowed by the newer entries of the same
            // object, and whether it really is depends on whether they survive the recheck.
            // So verify it only when all of them are already verified - see recheck_verify()
            break;
        }
        // 发读前先移到下一条，并记下本轮已发读所到达的最老记录。
        st->next_wr = prev(wr);
        st->oldest_wr = wr;
        // 将一次待发读转为在途读，回调据此判断所有数据是否到齐。
        st->sent_reads++;
        recheck_in_progress++;
        recheck_pending_reads--;
        // 在调用读取方之前保存末次标志，完成回调可能移除对象状态。
        bool is_last = st->sent_reads >= st->total_reads;
        // 初始化层拥有读缓冲，回调返回前必须完成校验和必要的链修复。
        recheck_cb(from_data, loc, len, [this, st, wr](uint8_t *buf)
        {
            // 每份读结果只计一次，提交顺序不限定完成顺序。
            st->checked_reads++;
            // 多次失败取 LSN 最小的坏写，回退范围才能覆盖所有失败项。
            if (!recheck_verify(st, wr, buf))
                st->bad_wr = !st->bad_wr || st->bad_wr->lsn > wr->lsn ? wr : st->bad_wr;
            // 同对象全部读回后才允许改链，避免其他在途回调引用被释放的节点。
            if (st->checked_reads >= st->total_reads)
            {
                auto bad_wr = st->bad_wr;
                auto obj = st->obj;
                // Entries below the oldest one we read are unverified, the rest of the set
                // is already known to be good
                // 仅当最老已查项也要删除时，下面才可能露出本轮没有验证的写。
                bool check_more = (bad_wr && bad_wr == st->oldest_wr);
                // 先结束本轮对象状态，后续重排会为幸存链头建立新状态。
                recheck_states.erase(obj);
                if (bad_wr)
                {
                    // 摘链可能释放原链头，先复制对象键供重新查找。
                    object_id oid = { .inode = obj->inode, .stripe = obj->stripe };
                    // 删除不完整的写和依赖它的新记录，必要时再检查露出的旧链。
                    recheck_drop_entries(obj, bad_wr);
                    if (check_more)
                        recheck_requeue(oid);
                }
            }
            // 归还一个全局读额度，再沿用原回调和深度推进剩余工作。
            recheck_in_progress--;
            recheck_small_writes(NULL, 0);
        });
        started++;
        // 当前对象的读数已经发足，即使全局还有余量也不能继续下探。
        if (is_last)
            break;
    }
    return started;
}

// 调度启动重查，首次接收读取接口，后续回调以空接口续排直到发送结束通知。
bool blockstore_heap_t::recheck_small_writes(std::function<void(bool is_data, uint64_t offset, uint64_t len, std::function<void(uint8_t* buf)>)> read_buffer, int queue_depth)
{
    // 回调若在当前调度尚未退出时重入，交由外层继续推进。
    if (in_recheck)
    {
        // Recheck already entered
        return false;
    }
    // 首次进入先归并延迟记录，再从完整索引建立待查对象队列。
    if (!recheck_queue_filled)
    {
        finish_load();
        fill_recheck_queue();
        // 后续续排不再全表扫描，失败后露出的链头由回退路径单独加入。
        recheck_queue_filled = true;
    }
    // 只有调用者提供新读取接口时才更新并发上限，内部续排传入的零值不覆盖它。
    if (read_buffer)
    {
        recheck_cb = read_buffer;
        recheck_queue_depth = queue_depth;
    }
    // 在遍历活动对象和待查队列期间阻止嵌套调度。
    in_recheck = true;
    // 先为已经建立状态但尚未发完的对象补发读取。
    while (recheck_pending_reads > 0 && recheck_in_progress < recheck_queue_depth)
    {
        int started = 0;
        // 累计这一轮成功发出的读数，判断是否仍有对象能立即推进。
        for (auto & sp: recheck_states)
            started += recheck_start_reads(&sp.second);
        // 所有剩余读取都依赖在途结果时停止空转，等完成回调再次进入。
        if (!started)
        {
            // Everything left is postponed until the reads in flight complete
            break;
        }
    }
    // 仍有全局额度时取出新对象，也会处理此前回退后重新加入的链头。
    while (recheck_queue.size() > 0 && recheck_in_progress < recheck_queue_depth)
    {
        heap_entry_t *obj = recheck_queue.front();
        recheck_queue.pop_front();
        bool need_data = false;
        // 链头可能因回退改变，重新计算实际读数及是否涉及数据设备。
        int recheck_count = count_recheck_entries(obj, need_data);
        // 新露出的记录若不符合重查条件，直接结束该对象本轮工作。
        if (!recheck_count)
        {
            // Nothing left to recheck - the object was requeued after a drop which exposed
            // entries that are already known to be good
            continue;
        }
        // 不需要访问数据区且日志缓冲已在内存时，直接核验缓冲副本。
        if (!need_data && buffer_area)
        {
            // Check this object synchronously
            // 分别跟踪最老失败项和最老实际核验项，决定回退后是否继续下探。
            heap_entry_t *bad_wr = NULL, *oldest_wr = NULL;
            int checked = 0;
            auto wr = skip_commits(obj);
            // 从新到旧核验计数范围内的小写，跳过其间不带数据的控制记录。
            for (; wr && wr->type() == BS_HEAP_SMALL_WRITE && checked < recheck_count; wr = skip_commits(prev(wr)))
            {
                // 空写未纳入预计读数，也不推进已核验数量。
                if (!wr->small().len)
                    continue;
                fprintf(stderr, "Notice: rechecking %jx:%jx l%ju - %u bytes at %ju in buffer area\n",
                    wr->inode, wr->stripe, wr->lsn, wr->small().len, wr->small().location);
                // 顺序向旧版本扫描，最后遇到的坏写就是需要回退到的最早失败点。
                oldest_wr = wr;
                checked++;
                // location 以缓冲区首字节为原点，校验时保留记录原有校验值。
                if (!calc_checksums(wr, buffer_area + wr->small().location, false))
                    bad_wr = wr;
            }
            // 全部同步核验结束后统一摘链，避免中途使遍历指针失效。
            if (bad_wr)
            {
                object_id oid = { .inode = obj->inode, .stripe = obj->stripe };
                // 最老已查项失败才需要从删除后的新链头再次判断。
                bool check_more = (bad_wr == oldest_wr);
                // 先撤销失败范围，再用保存的对象键定位幸存节点。
                recheck_drop_entries(obj, bad_wr);
                if (check_more)
                    recheck_requeue(oid);
            }
        }
        else
        {
            // Recheck will be asynchronous. Create state and start it
            // 异步路径以原链头为键保存跨回调的游标和计数。
            auto & st = recheck_states[obj];
            st.obj = obj;
            st.next_wr = obj;
            // 总数固定本轮结束条件，尚未提交的读先加入全局待发计数。
            st.total_reads = recheck_count;
            recheck_pending_reads += st.total_reads;
            // 立即用可用额度启动读取，余下部分由完成回调续排。
            recheck_start_reads(&st);
        }
    }
    // 结束本轮遍历后再允许后续完成通知重新进入调度器。
    in_recheck = false;
    // 待查队列为空且没有在途读时，所有对象的重查状态也应已销毁。
    if (!recheck_queue.size() && !recheck_in_progress)
    {
        assert(!recheck_states.size());
        // 移走回调并清空深度，避免下次续排重复通知原调用者。
        auto cb = std::move(recheck_cb);
        recheck_queue_depth = 0;
        if (cb)
        {
            // 零长度和空完成函数通知初始化层进入占用重建，修复块尚待写回。
            cb(false, 0, 0, NULL);
        }
        return true;
    }
    // 还有对象或读取在等待，初始化层需继续驱动事件循环。
    return false;
}

// 一次取走去重后的修复块号，调用方决定写回还是在只读启动时丢弃。
std::vector<uint32_t> blockstore_heap_t::get_recheck_modified_blocks()
{
    std::vector<uint32_t> modified(recheck_modified_blocks.begin(), recheck_modified_blocks.end());
    // 返回副本已持有本批块号，清空集合防止重复安排修复。
    recheck_modified_blocks.clear();
    return modified;
}

// 完成恢复期空间重建，并将幸存记录的序号范围交接给正常写入流程。
int blockstore_heap_t::finish_recheck()
{
    // 成功重建过的占用不能再登记一次，否则会误报重复认领。
    if (!marked_used_blocks)
    {
        // We can't mark data/buffers as used before loading and rechecking the whole store, so mark them here
        // 所有未完成写都已处理，此时才根据最终版本链认领空间。
        int res = mark_used_blocks();
        // 链结构或空间冲突未解决时原样上报，不发布新的完成线。
        if (res != 0)
        {
            return res;
        }
        marked_used_blocks = true;
    }
    // 扫描见过的序号即使对应记录后来被删除，也不再分配给新写。
    completed_lsn = next_lsn;
    // 在途队列下标零从下一次新分配的 LSN 开始。
    first_inflight_lsn = next_lsn+1;
    // Everything we just loaded from disk is durable by definition
    // 堆将恢复出的序号视为已同步，初始化层随后另行处理修复块写回。
    fsynced_lsn = next_lsn;
    // 以当前链头的 LSN 从小到大安排启动压实顺序。
    std::sort(compact_queue.begin(), compact_queue.end(), [this](const object_id & a, const object_id & b)
    {
        auto ao = read_entry(a);
        auto bo = read_entry(b);
        return ao->lsn < bo->lsn;
    });
    return 0;
}

// 按记录布局生成或核验数据校验值，set 为真时写槽，为假时只比较。
bool blockstore_heap_t::calc_checksums(heap_entry_t *wr, uint8_t *data, bool set, uint32_t offset, uint32_t len)
{
    // 关闭分块校验后仍要为可能先留下元数据的写核验整段内容。
    if (!dsk->csum_block_size)
    {
        // 普通大写在这种布局下没有数据校验槽。
        if (wr->type() == BS_HEAP_BIG_WRITE)
        {
            return true;
        }
        // Single checksum
        // 取出记录尾部的单值槽，没有可核验数据的记录直接通过。
        uint32_t *wr_csum = wr->get_checksum(this);
        if (!wr_csum)
        {
            return true;
        }
        // 单值覆盖本次写入的全部字节，长度取自对应类型的头部。
        if (wr->type() == BS_HEAP_SMALL_WRITE || wr->type() == BS_HEAP_INTENT_WRITE)
            len = wr->small().len;
        else if (wr->type() == BS_HEAP_BIG_INTENT)
            len = wr->big_intent().len;
        else
            assert(0);
        // 空写无数据可比，生成记录时仍将保留槽置零以固定元数据校验输入。
        if (!len)
        {
            if (set)
                *wr_csum = 0;
            return true;
        }
        uint32_t real_csum = 0;
        // 对连续写入数据计算 32 位结果，算法选择与条目校验沿用同一配置。
        if (dsk->data_csum_type == BLOCKSTORE_CSUM_XXH3_32)
            real_csum = (uint32_t)XXH3_64bits(data, len);
        else
            real_csum = crc32c(0, data, len);
        // 写路径保存实算值，重查路径则在下方与原槽逐值比较。
        if (set)
        {
            *wr_csum = real_csum;
            return true;
        }
        return ((*wr_csum) == real_csum);
    }
    // 普通大写不保存局部写范围，调用者必须显式传入块内偏移和长度。
    if (wr->type() == BS_HEAP_BIG_WRITE)
    {
        assert(offset != UINT32_MAX && len != UINT32_MAX);
        // 从覆盖起点的校验槽开始，内部位图决定哪些数据粒度有效。
        return calc_block_checksums((uint32_t*)(wr->get_checksums(this) + offset/dsk->csum_block_size * (dsk->data_csum_type & 0xFF)),
            data, wr->get_int_bitmap(this), offset, offset+len, set, NULL);
    }
    // 大意图自己记录了待核验范围，数组下标仍相对整个数据块。
    if (wr->type() == BS_HEAP_BIG_INTENT)
    {
        auto & bi = wr->big_intent();
        return calc_block_checksums((uint32_t*)(wr->get_checksums(this) + bi.offset/dsk->csum_block_size * (dsk->data_csum_type & 0xFF)),
            data, wr->get_int_bitmap(this), bi.offset, bi.offset+bi.len, set, NULL);
    }
    // 两种小写的校验数组只覆盖本次写入，从首槽开始且无需内部位图。
    assert(wr->type() == BS_HEAP_SMALL_WRITE || wr->type() == BS_HEAP_INTENT_WRITE);
    return calc_block_checksums((uint32_t*)wr->get_checksums(this), data, NULL,
        wr->small().offset, wr->small().offset+wr->small().len, set, NULL);
}

// 将连续读缓冲适配为分段取数接口，复用同一套空洞和校验块处理。
bool blockstore_heap_t::calc_block_checksums(uint32_t *block_csums, uint8_t *data, uint8_t *bitmap, uint32_t start, uint32_t end,
    bool set, std::function<void(uint32_t, uint32_t, uint32_t)> bad_block_cb)
{
    return calc_block_checksums(block_csums, bitmap, start, end, [&](uint32_t pos, uint32_t & len)
    {
        // 连续缓冲不另限段长，实际消费字节由校验范围截断。
        len = UINT32_MAX;
        // pos 是对象内偏移，减去 start 后才是本次缓冲内的下标。
        return data+pos-start;
    }, set, bad_block_cb);
}

// 跨多个不连续数据段延续同一 CRC32C，直到消费完指定字节数。
static uint32_t crc32c_iter(uint32_t prev_crc, const std::function<uint8_t*(uint32_t start, uint32_t & len)> & next, uint32_t pos, uint32_t size)
{
    uint32_t cur_len = 0;
    // 每轮从当前对象内位置取段，段末可能早于校验范围末端。
    while (size > 0)
    {
        uint8_t *data = next(pos, cur_len);
        assert(data);
        // 最后一段最多消费剩余字节，防止把下一校验块混入当前结果。
        cur_len = (cur_len < size ? cur_len : size);
        // 以上一段结果为初值续算，并同步推进位置与剩余长度。
        prev_crc = crc32c(prev_crc, data, cur_len);
        pos += cur_len;
        size -= cur_len;
    }
    return prev_crc;
}

// 将指定范围的各个数据片段依次送入当前校验块共用的 XXH3 状态。
static void xxh3_iter(XXH3_state_t* xxh3_state, const std::function<uint8_t*(uint32_t start, uint32_t & len)> & next, uint32_t pos, uint32_t size)
{
    uint32_t cur_len = 0;
    // 取数回调可返回短段，循环直到完整覆盖所需范围。
    while (size > 0)
    {
        uint8_t *data = next(pos, cur_len);
        assert(data);
        // 截断最后一段，只更新本次要求的字节，摘要由外层在块末提取。
        cur_len = (cur_len < size ? cur_len : size);
        XXH3_64bits_update(xxh3_state, data, cur_len);
        pos += cur_len;
        size -= cur_len;
    }
}

// 在左闭右开的字节区间内逐块计算校验，按位图排除无效数据并处理块内空洞。
bool blockstore_heap_t::calc_block_checksums(uint32_t *block_csums, uint8_t *bitmap,
    uint32_t start, uint32_t end, std::function<uint8_t*(uint32_t start, uint32_t & len)> next,
    bool set, std::function<void(uint32_t, uint32_t, uint32_t)> bad_block_cb)
{
    // 有坏块回调时允许继续扫描，整体结果仍须记住此前的任一失败。
    bool res = true;
    XXH3_state_t* xxh3_state = NULL;
    uint32_t pos = start;
    // 起点可以位于校验块中间，先找到包含它的块的右边界。
    uint32_t block_end = (start/dsk->csum_block_size + 1)*dsk->csum_block_size;
    uint32_t block_crc = 0;
    // 每轮对应一个校验槽，最后一轮可在请求终点提前结束。
    while (pos < end)
    {
        // 记录本块是否读到有效数据，以及出错回调应报告的起始位置。
        bool isset = false;
        uint32_t blk_start = pos;
        // 有内部位图时只消费已写粒度，不能把磁盘空洞中的残留字节算进去。
        if (bitmap)
        {
            uint32_t prev = pos;
            // 在本校验块和请求范围共同限定的区域内交替寻找空洞与有效段。
            while (pos < end && pos < block_end)
            {
                // 每个未置位的粒度跳过一次，直到遇到数据或抵达边界。
                while (pos < end && pos < block_end && !(bitmap[pos/dsk->bitmap_granularity/8] & (1 << ((pos/dsk->bitmap_granularity) % 8))))
                    pos += dsk->bitmap_granularity;
                // zero padding at the beginning or at the end of the block is not counted
                // 空洞前已有数据且尚未到校验块末端时，以零字节延续校验。
                if (pos > prev && prev > blk_start && pos < block_end)
                {
                    if (dsk->data_csum_type == BLOCKSTORE_CSUM_XXH3_32)
                    {
                        // 首次需要 XXH3 流式计算时才为本次调用创建状态。
                        if (!xxh3_state)
                        {
                            xxh3_state = XXH3_createState();
                            XXH3_64bits_reset(xxh3_state);
                        }
                        // 按空洞实际字节数分批送入零页，每批最多使用 4096 字节。
                        uint32_t zeropad = pos-prev;
                        while (zeropad > 0)
                        {
                            uint32_t zerolen = zeropad > 4096 ? 4096 : zeropad;
                            XXH3_64bits_update(xxh3_state, zero_page, zerolen);
                            zeropad -= zerolen;
                        }
                    }
                    else
                        // CRC32C 可直接按空洞长度补零，无需读取空洞内容。
                        block_crc = crc32c_pad(block_crc, NULL, 0, pos-prev, 0);
                }
                // 从空洞末端开始收集连续置位的有效粒度。
                prev = pos;
                while (pos < end && pos < block_end && (bitmap[pos/dsk->bitmap_granularity/8] & (1 << ((pos/dsk->bitmap_granularity) % 8))))
                    pos += dsk->bitmap_granularity;
                // 至少找到一个有效粒度才取数据并允许后续校验比较。
                if (pos > prev)
                {
                    isset = true;
                    if (dsk->data_csum_type == BLOCKSTORE_CSUM_XXH3_32)
                    {
                        // 本块从有效区起步时也可能尚未创建哈希状态。
                        if (!xxh3_state)
                        {
                            xxh3_state = XXH3_createState();
                            XXH3_64bits_reset(xxh3_state);
                        }
                        // 将有效区间按取数回调给出的片段并入当前块的哈希。
                        xxh3_iter(xxh3_state, next, prev, pos-prev);
                    }
                    else
                        // 保留当前块前面各段的 CRC，并从有效段起点继续计算。
                        block_crc = crc32c_iter(block_crc, next, prev, pos-prev);
                }
                prev = pos;
            }
        }
        else
        {
            // 没有内部位图时整个交集都有效，按请求末端和块末端中的较小值截断。
            if (dsk->data_csum_type == BLOCKSTORE_CSUM_XXH3_32)
            {
                if (!xxh3_state)
                {
                    xxh3_state = XXH3_createState();
                    XXH3_64bits_reset(xxh3_state);
                }
                // 连续的逻辑范围仍可由多个物理缓冲片段组成。
                xxh3_iter(xxh3_state, next, pos, (end > block_end ? block_end : end)-pos);
            }
            else
                block_crc = crc32c_iter(block_crc, next, pos, (end > block_end ? block_end : end)-pos);
            // 消费完本块交集后将它标为有数据，校验失败不能被空洞规则忽略。
            pos = (end > block_end ? block_end : end);
            isset = true;
        }
        // 在每个校验块末尾截取 32 位摘要，再重置状态供下一块独立计算。
        if (dsk->data_csum_type == BLOCKSTORE_CSUM_XXH3_32 && xxh3_state)
        {
            block_crc = (uint32_t)XXH3_64bits_digest(xxh3_state);
            XXH3_64bits_reset(xxh3_state);
        }
        // 生成模式将本块结果写到当前槽，验证模式保留原值。
        if (set)
        {
            *block_csums = block_crc;
        }
        // 验证时只比较含有效数据的块，全空洞块不报告损坏。
        else if (isset && block_crc != *block_csums)
        {
            res = false;
            // 有回调就报告位置、预期值和实算值继续扫描，否则首错即停。
            if (bad_block_cb)
                bad_block_cb(blk_start, *block_csums, block_crc);
            else
                break;
        }
        // 进入下一校验块，清空 CRC 累计值并同步移动校验槽指针。
        block_end += dsk->csum_block_size;
        block_crc = 0;
        block_csums++;
    }
    // 正常结束和首错退出都在此释放按需创建的 XXH3 状态。
    if (dsk->data_csum_type == BLOCKSTORE_CSUM_XXH3_32 && xxh3_state)
    {
        block_crc = (uint32_t)XXH3_64bits_digest(xxh3_state);
        XXH3_freeState(xxh3_state);
        xxh3_state = NULL;
    }
    return res;
}

// 保存一个池分批重分片时的新旧索引和断点，跨事件循环复用版本节点。
struct heap_reshard_state_t
{
    // 0 从头开始，1 在小索引前恢复，2 在哈希集合的当前条带前恢复。
    int state = 0;
    // 本次迁移所属池，用于构造新分片键的高位。
    uint64_t pool_id = 0;
    // 从主索引移出旧分片时使用的 PG 编号上界。
    uint32_t old_pg_count = 0;
    // 新布局的 PG 总数，迁移时用作取模基数。
    uint32_t pg_count = 0;
    // 映射到下一组 PG 前每个条带分组覆盖的字节跨度。
    uint32_t pg_stripe_size = 0;
    // 本轮已迁移的条带链头数，每次继续执行时重新计数。
    uint64_t chunk_size = 0;
    // 暂存按新布局组织的链头，全部完成后才移回主索引。
    heap_block_index_t new_shards;
    // 接管从主索引移出的旧分片，供后续分批遍历。
    heap_block_index_t old_shards;
    // 记录下一次续扫所在的旧分片。
    heap_block_index_t::iterator sh_it;
    // 保存当前分片内尚未迁完的 inode。
    robin_hood::unordered_flat_map<inode_t, void*, i64hash_t>::iterator inode_it;
    // 大索引需要保留当前条带集合，直到其中全部链头迁完。
    heap_inode_map_t *stripe_map = NULL;
    // 在大 inode 内暂停时指向尚未加入新分片的条带。
    heap_inode_map_t::iterator stripe_it;

    // 按新参数重新定位一个链头并计入本轮工作量。
    void add(heap_list_item_t *li);
    // 执行一批迁移，返回假时调用方须保存状态供下次继续。
    bool run(uint64_t chunk_limit);
};

// 只重建条带到链头的映射，整条版本链仍留在原来的内存和元数据块中。
void heap_reshard_state_t::add(heap_list_item_t *li)
{
    // like map_to_pg()
    // 按新条带跨度分组并取模，外部 PG 编号从 1 起算。
    uint64_t pg_num = (li->entry.stripe / pg_stripe_size) % pg_count + 1;
    uint64_t shard_id = (pool_id << (64-POOL_ID_BITS)) | pg_num;
    // 在新分片对应的 inode 下登记同一个节点，再累计已搬迁对象数。
    inode_map_put(new_shards[shard_id][li->entry.inode], li);
    chunk_size++;
}

// 从上次暂停处续扫旧分片，零限额表示本轮不按对象数暂停。
bool heap_reshard_state_t::run(uint64_t chunk_limit)
{
    // 预算按本次调用计算，已经迁入新表的链头不再重复计入。
    chunk_size = 0;
    // 小索引从整个 inode 开始恢复，哈希集合则从保存的条带迭代器恢复。
    if (state == 1)
        goto resume_1;
    else if (state == 2)
        goto resume_2;
    // 首次运行从旧分片首项开始，逐个展开其中的 inode。
    sh_it = old_shards.begin();
    for (; sh_it != old_shards.end(); sh_it++)
    {
        inode_it = sh_it->second.begin();
        for (; inode_it != sh_it->second.end(); inode_it++)
        {
            // 单节点和短数组作为整体迁移，不在一个小索引内部暂停。
            if (!inode_map_is_big(inode_it->second))
            {
                // 已用完本轮额度时停在该 inode 前，整批迁移可能略超额度。
                if (chunk_limit > 0 && chunk_size >= chunk_limit)
                {
                    state = 1;
                    return false;
                }
resume_1:
                // 一次搬完小索引中所有非空条带，再释放旧容器。
                inode_map_iterate(inode_it->second, [&](heap_list_item_t *li) { add(li); });
            }
            else
            {
                // 大索引可能含大量对象，保存集合及其内部游标以便细分批次。
                stripe_map = (heap_inode_map_t*)inode_it->second;
                stripe_it = stripe_map->begin();
                for (; stripe_it != stripe_map->end(); stripe_it++)
                {
                    // 在搬迁当前条带前检查预算，恢复时不会重复添加上一条。
                    if (chunk_limit > 0 && chunk_size >= chunk_limit)
                    {
                        state = 2;
                        return false;
                    }
resume_2:
                    // 将断点所在或当前遍历到的链头挂入新 PG。
                    add(*stripe_it);
                }
            }
            // 当前 inode 的所有链头都已被新索引引用，可以销毁旧索引容器。
            inode_map_free(inode_it->second);
        }
    }
    // 所有旧分片均已遍历，调用方可以发布新布局。
    return true;
}

// 接管指定池的旧分片并立即执行首批，只有尚未结束时才返回续跑状态。
void* blockstore_heap_t::reshard_start(pool_id_t pool, uint32_t pg_count, uint32_t pg_stripe_size, uint64_t chunk_limit)
{
    auto & pool_settings = pool_shard_settings[pool];
    // PG 数和条带跨度都未变化时没有搬迁工作。
    if (pool_settings.pg_count == pg_count && pool_settings.pg_stripe_size == pg_stripe_size)
    {
        return NULL;
    }
    // 状态对象跨批保存目标布局，直至最后一次继续调用将其销毁。
    heap_reshard_state_t *st = new heap_reshard_state_t;
    st->pool_id = (uint64_t)pool;
    st->pg_count = pg_count;
    st->pg_stripe_size = pg_stripe_size;
    // 未分片池也要覆盖内部 PG 0，循环还会检查编号 1。
    st->old_pg_count = !pool_settings.pg_count ? 1 : pool_settings.pg_count;
    // 按原布局逐个查找该池存在的分片，其他池仍留在主索引。
    for (uint32_t pg_num = 0; pg_num <= st->old_pg_count; pg_num++)
    {
        auto sh_it = block_index.find((st->pool_id << (64-POOL_ID_BITS)) | pg_num);
        if (sh_it != block_index.end())
        {
            // 转移旧表所有权并移除主表入口，迁移尚未完成时新分片仍在暂存区。
            st->old_shards[pg_num] = std::move(sh_it->second);
            block_index.erase(sh_it);
        }
    }
    // 首批若已完成，继续函数已经销毁状态，调用者无需再续跑。
    bool finished = reshard_continue(st, chunk_limit);
    return finished ? NULL : st;
}

// 继续搬迁链头，全部完成后安装新分片并释放调用者持有的状态。
bool blockstore_heap_t::reshard_continue(void *reshard_state, uint64_t chunk_limit)
{
    heap_reshard_state_t *st = (heap_reshard_state_t*)reshard_state;
    // 本批暂停时保留新旧索引和迭代器，不提前切换池参数。
    if (!st->run(chunk_limit))
    {
        return false;
    }
    // 每个新分片使用已经包含池号的完整键移回主索引。
    for (auto sh_it = st->new_shards.begin(); sh_it != st->new_shards.end(); sh_it++)
    {
        block_index[sh_it->first] = std::move(sh_it->second);
    }
    // 新索引就位后再发布匹配的 PG 数和条带跨度。
    pool_shard_settings[st->pool_id] = (pool_shard_settings_t){
        .pg_count = st->pg_count,
        .pg_stripe_size = st->pg_stripe_size,
    };
    // 返回成功后原续跑指针失效，不可再次传入。
    delete st;
    return true;
}

// 列举对象前核对池的实际分片参数，缺少设置或任一参数不同都返回假。
bool blockstore_heap_t::reshard_check(pool_id_t pool, uint32_t pg_count, uint32_t pg_stripe_size)
{
    auto set_it = pool_shard_settings.find(pool);
    return (set_it != pool_shard_settings.end() &&
        set_it->second.pg_count == pg_count &&
        set_it->second.pg_stripe_size == pg_stripe_size);
}

// 取得对象链头并登记一个读者，读者存续期间推迟回收被覆盖的数据。
heap_entry_t *blockstore_heap_t::lock_and_read_entry(object_id oid)
{
    // 先定位链头，未命中时不创建读者状态，调用方也无需解锁。
    auto obj = read_entry(oid);
    if (!obj)
    {
        return NULL;
    }
    // 同一对象的读请求和压实读取共用计数，后续写仍可更新链头。
    auto & mvcc = object_mvcc[oid];
    mvcc.readers++;
    return obj;
}

// 归还一次对象读取引用，最后一个读者离开时补做延迟的覆盖回收。
bool blockstore_heap_t::unlock_entry(object_id oid)
{
    auto mvcc_it = object_mvcc.find(oid);
    // 找不到读者登记时返回假，不能为一次无匹配的解锁创建新状态。
    if (mvcc_it == object_mvcc.end())
    {
        return false;
    }
    // 只减少当前调用持有的引用，其他读者仍可能使用旧链上的数据。
    mvcc_it->second.readers--;
    if (!mvcc_it->second.readers)
    {
        // 先保存回收边界并移除读者登记，避免重新进入回收时再次推迟。
        auto garbage_entry = mvcc_it->second.garbage_entry;
        object_mvcc.erase(mvcc_it);
        // 只有读期间发生过稳定覆盖才需要追溯旧链。
        if (garbage_entry)
        {
            mark_garbage_up_to(garbage_entry);
        }
    }
    return true;
}

// 供原地写路径判断是否仍有读者依赖当前物理块中的旧内容。
bool blockstore_heap_t::is_entry_locked(object_id oid)
{
    return object_mvcc.find(oid) != object_mvcc.end();
}

// 按池与 PG、inode、条带三级索引返回最新物理记录，不增加读者计数。
heap_entry_t *blockstore_heap_t::read_entry(object_id oid)
{
    // 使用当前池配置计算分片键，未分片时落到该池内部的 PG 0。
    auto pool_pg_id = get_pg_id(oid.inode, oid.stripe);
    auto & pg_idx = block_index[pool_pg_id];
    // 分片中不存在该 inode 时无需继续查条带。
    auto inode_it = pg_idx.find(oid.inode);
    if (inode_it == pg_idx.end())
        return NULL;
    auto stripe = oid.stripe;
    heap_inode_map_t::iterator li_it;
    // 短数组未命中时不会改写输出指针，因此查找前必须初始化为空。
    heap_list_item_t *li = NULL;
    // 按条带取出版本链头，提交、回滚或删除也可能处在头部。
    inode_map_get(inode_it->second, li_it, li, stripe);
    // inode 存在不代表指定条带已有记录。
    if (!li)
        return NULL;
    return &li->entry;
}

// 在线分配前压紧元数据块，为移出的垃圾节点登记随本块写回完成的虚拟序号。
void blockstore_heap_t::gc_block(heap_block_info_t & inf)
{
    // 没有垃圾时无需扫描数组，也不额外消耗 LSN。
    if (inf.garbage_space > 0)
    {
        size_t i = 0, j = 0;
        // i 扫描原数组，j 指向下一个幸存节点应占的位置。
        for (; i < inf.entries.size(); i++)
        {
            // 失效记录不再序列化，但其内存节点要等本次回收生效才能释放。
            if (inf.entries[i]->entry.is_garbage())
            {
                // old entry invalidated by a newer one, mark it as freeable on block write
                // assign a 'virtual' LSN to track GC completion
                // 本块已有修改时，其末序号必须与接下来追加的回收序号连续。
                assert(!inf.mod_lsn_to || inf.mod_lsn_to == next_lsn);
                // 每个移出的节点单独占一个在途槽，便于依次摘链。
                uint64_t gc_lsn = ++next_lsn;
                // 保留本块第一笔修改的序号，把区间终点扩展到当前回收项。
                inf.mod_lsn = inf.mod_lsn ? inf.mod_lsn : gc_lsn;
                inf.mod_lsn_to = gc_lsn;
                // 转交在途队列持有，后续由 apply_inflight 完成节点释放。
                push_inflight_lsn(gc_lsn, &inf.entries[i]->entry, HEAP_INFLIGHT_GC);
            }
            else
            {
                // 将有效记录向前填补空槽，保持原有块内顺序。
                if (j != i)
                    inf.entries[j] = inf.entries[i];
                j++;
            }
        }
        // 截去移出节点并扣除全部垃圾字节，腾出的空间可供本次新记录使用。
        inf.entries.resize(j);
        inf.used_space -= inf.garbage_space;
        inf.garbage_space = 0;
    }
}

// When the previous object's entry is not fsynced yet, we can't write a new one EXCEPT into
// the same block which is passed here as <prefer_block>. If prefer_block is set but we can't
// write into it right now, we return EAGAIN.
// 为一条指定字节数的记录选择元数据块，预留空间并分配连续的修改序号。
int blockstore_heap_t::allocate_entry(uint32_t entry_size, uint32_t *block_num, bool allow_last_free, uint32_t prefer_block)
{
    // 指定块号时只允许在该块追加，不能绕开尚未同步的同对象旧记录。
    if (prefer_block != UINT32_MAX)
    {
        auto & inf = block_info.at(prefer_block);
        // A block accumulates a consecutive LSN range only, see modify_alloc() below
        // 块正写出、修改序号出现间断或回收后仍放不下时都要等待。
        if (inf.is_writing ||
            inf.mod_lsn_to && inf.mod_lsn_to != next_lsn ||
            inf.used_space - inf.garbage_space + entry_size > dsk->meta_block_size)
        {
            // 上层会等待旧 LSN 同步，再重新判断是否还必须写同一块。
            return EAGAIN;
        }
        // 指定块满足条件后直接预留，不再走普通候选块筛选。
        last_allocated_block = prefer_block;
        goto allocated;
    }
    // 没有强制位置时先尝试上一次分配的块，以便合并同一批元数据写。
    if (last_allocated_block != UINT32_MAX)
    {
        // First try to write into the same block as the previous time
        auto & inf = block_info.at(last_allocated_block);
        // 排除正在写、有效余量不足或会耗尽最后一个大条目位置的缓存候选。
        if (inf.is_writing ||
            inf.used_space - inf.garbage_space + entry_size > dsk->meta_block_size ||
            // Do not allow to make the last non-nearfull block nearfull
            !allow_last_free && meta_nearfull_blocks >= meta_block_count-1 &&
            inf.used_space - inf.garbage_space <= dsk->meta_block_size-max_entry_size &&
            inf.used_space - inf.garbage_space + entry_size > dsk->meta_block_size-max_entry_size)
        {
            // 放弃缓存块，转向分级空闲索引寻找其他位置。
            last_allocated_block = UINT32_MAX;
        }
    }
    // 缓存未命中时优先查找垃圾多或有效占用低的普通分配级别。
    if (last_allocated_block == UINT32_MAX)
    {
        int i;
        // 逐级取首个可用块，暂不搜索近满级和不可分配级。
        for (i = 0; last_allocated_block == UINT32_MAX && i < META_ALLOC_LEVELS-1; i++)
        {
            // First try to write into most free blocks
            last_allocated_block = meta_alloc->find(i);
        }
        // 命中最后一个普通级别时，先检查是否应把大条目余量留给压实。
        if (last_allocated_block != UINT32_MAX && i == META_ALLOC_LEVELS-1 && !allow_last_free && meta_nearfull_blocks >= meta_block_count-1)
        {
            // Do not allow to make the last non-nearfull block nearfull
            auto & inf = block_info.at(last_allocated_block);
            // 只有从可容纳最大记录跨到近满状态的这次分配需要被拦下。
            if (inf.used_space - inf.garbage_space <= dsk->meta_block_size-max_entry_size &&
                inf.used_space - inf.garbage_space + entry_size > dsk->meta_block_size-max_entry_size)
            {
                last_allocated_block = UINT32_MAX;
            }
        }
        // 普通级别无合适位置时，再尝试利用近满块中剩余的小段空间。
        if (last_allocated_block == UINT32_MAX)
        {
            // Then into nearfull blocks
            // 近满块余量各不相同，逐块检查回收垃圾后能否放下本条记录。
            for (uint32_t b = meta_alloc->find(META_ALLOC_LEVELS-1); b != UINT32_MAX; b = meta_alloc->next(b))
            {
                auto & inf = block_info.at(b);
                if (inf.used_space - inf.garbage_space + entry_size <= dsk->meta_block_size)
                {
                    // 找到首个能容纳本次写入的近满块即可停止。
                    last_allocated_block = b;
                    break;
                }
            }
        }
        // 普通块与近满块都没有合适位置，交给上层决定等待压实或报告无空间。
        if (last_allocated_block == UINT32_MAX)
        {
            // Then fail :)
            return ENOSPC;
        }
    }
    // 对普通选块结果统一复核最后一个非近满块的保留条件。
    if (!allow_last_free && meta_nearfull_blocks >= meta_block_count-1)
    {
        // Do not allow to make the last non-nearfull block nearfull
        auto & inf = block_info.at(last_allocated_block);
        // 不允许本次写耗掉最后一处可容纳最大条目的余量。
        if (inf.used_space - inf.garbage_space <= dsk->meta_block_size-max_entry_size &&
            inf.used_space - inf.garbage_space + entry_size > dsk->meta_block_size-max_entry_size)
        {
            // 清除不合适的缓存候选并返回无空间，下一次分配重新选块。
            last_allocated_block = UINT32_MAX;
            return ENOSPC;
        }
    }
allocated:
    // Write into the same block
    // 先输出选中的块号，后续回收策略可能清空最近分配块的缓存。
    *block_num = last_allocated_block;
    // 将回收、占用预留和修改区间扩展合并为一次分配索引更新。
    modify_alloc(last_allocated_block, [&](heap_block_info_t & inf)
    {
        // Write just 1 entry to the block to collect garbage
        // 垃圾超过有效字节的一半时只在此块放一条，下一次继续寻找回收机会。
        if (inf.garbage_space > (inf.used_space-inf.garbage_space)/2)
            last_allocated_block = UINT32_MAX;
        // 先移出垃圾并登记虚拟 LSN，再为新记录累计实际占用。
        gc_block(inf);
        inf.used_space += entry_size;
        // 同时核对块容量和序号连续性，块完成回调将整段遍历这些序号。
        assert(inf.used_space - inf.garbage_space <= dsk->meta_block_size);
        assert(!inf.mod_lsn_to || inf.mod_lsn_to == next_lsn);
        // 新记录使用回收项之后的下一个序号，必要时建立本块修改区间的起点。
        ++next_lsn;
        inf.mod_lsn = inf.mod_lsn ? inf.mod_lsn : next_lsn;
        inf.mod_lsn_to = next_lsn;
    });
    return 0;
}

// 将同对象的新到旧记录序列归并进双向链，只有链头变化时才更新条带索引。
void blockstore_heap_t::insert_list_items(heap_list_item_t** v, size_t count, bool postpone)
{
    // 批次中的记录共享对象键，首项即可决定分片和 inode。
    auto wr = &v[0]->entry;
    auto & inode_idx = block_index[get_pg_id(wr->inode, wr->stripe)][wr->inode];
    heap_inode_map_t::iterator li_it;
    heap_list_item_t *old_head = NULL;
    // 已存在条带索引时取出旧链头，并保留哈希集合的替换位置。
    if (inode_idx)
        inode_map_get(inode_idx, li_it, old_head, wr->stripe);
    // next_li 指向更新侧邻居，prev_li 从旧链头开始向更旧的记录移动。
    heap_list_item_t *next_li = NULL;
    heap_list_item_t *prev_li = old_head;
    int skips = 0;
    // Merge entry array and inode_idx linked list (both sorted in newest first order)
    // 批内记录已按新到旧排列，逐条插入时可以沿用上一轮的链游标。
    for (size_t i = 0; i < count; i++)
    {
        // BIG_WRITE may be inserted into the middle of the sequence during compaction
        // and it overrides SMALL_WRITEs and COMMITs with the same LSN
        // However, all entries of other types (say DELETE) override previous ones
        auto li = v[i];
        // 跨过不比待插项旧的节点，同号覆盖项由 is_before 决定优先位置。
        while (prev_li && !prev_li->entry.is_before(&li->entry))
        {
            next_li = prev_li;
            prev_li = prev_li->prev;
            skips++;
        }
        // 单条恢复插入若跨过十个以上节点，暂存到扫描结束再按对象批量归并。
        if (postpone && skips > POSTPONE_INSERT_COUNT)
        {
            postponed_items.push_back(li);
            return;
        }
        // 没有更新侧邻居说明本项要成为新的条带链头。
        if (next_li == NULL)
        {
            // Replace the latest entry pointer
            // 已有条带就原位换头，首次出现的条带才需要扩充 inode 索引。
            if (old_head)
                inode_map_replace(inode_idx, li_it, li);
            else
                inode_map_put(inode_idx, li);
        }
        // Insert <li> between <next_li> and <prev_li>
        // 先连接较新一侧，并让较新节点沿 prev 能访问本项。
        li->next = next_li;
        if (next_li)
            next_li->prev = li;
        // 再连接较旧一侧，使旧节点沿 next 能回到新插入项。
        li->prev = prev_li;
        if (prev_li)
            prev_li->next = li;
        // 批内下一项不会更新，从刚插入节点的旧侧继续查找。
        next_li = li;
    }
}

// <prev_obj> is the newest entry of the object the new entry is added to, or NULL if there is
// none. It is used to keep all not-yet-durable entries of one object in the same metadata block,
// see allocate_entry(). May return EAGAIN or EBUSY, meaning "retry later" - see there.
// 为各种写入统一完成选块、构造、登记在途状态和插链，成功仅表示内存记录已就位。
int blockstore_heap_t::add_entry(uint32_t wr_size, heap_entry_t *prev_obj, uint32_t *modified_block, bool prefer_same,
    bool allow_last_free, bool explicit_complete, std::function<void(heap_entry_t *wr)> fill_entry)
{
    uint32_t block_num;
    // 仅在请求同块且旧头超过已同步线时强制使用旧头所属元数据块。
    int res = allocate_entry(wr_size, &block_num, allow_last_free, prefer_same && prev_obj
        && prev_obj->lsn > get_fsynced_lsn() ? list_item(prev_obj)->block_num : UINT32_MAX);
    // 选块失败时尚未构造节点，也不会调用具体记录的填充回调。
    if (res != 0)
    {
        return res;
    }
    // 调用方需要安排整块写回时，通过输出参数带回所选块号。
    if (modified_block)
    {
        *modified_block = block_num;
    }
    // 同一段内存容纳双向链节点及完整变长盘上记录。
    auto li = (heap_list_item_t*)malloc_or_die(wr_size + sizeof(heap_list_item_t) - sizeof(heap_entry_t));
    // 统计已分配节点和估算内存，稍后回收时按相同口径扣除。
    live_entries++;
    live_memory += list_item_overhead(wr_size);
    auto new_wr = &li->entry;
    auto & inf = block_info.at(block_num);
    // 空块首次接收节点时按最大条目长度预留指针数组。
    if (!inf.entries.size())
        inf.entries.reserve(dsk->meta_block_size / max_entry_size);
    // 先让物理块表持有节点，序列化时可从这里找到新记录。
    inf.entries.push_back(li);
    // 默认逻辑序号等于本次修改号，压实回调可改成被合并记录的旧 LSN。
    new_wr->lsn = next_lsn;
    // 具体写入路径填入类型、对象键、版本和相应的位图或数据校验。
    fill_entry(new_wr);
    // Remember the object as dirty and remove older entries when this block is written and fsynced
    // 在途队列始终使用本次分配号，并区分显式完成、覆盖回收和待压实三种职责。
    push_inflight_lsn(next_lsn, new_wr,
        (explicit_complete ? HEAP_INFLIGHT_EXPLICIT : 0) |
        (new_wr->is_overwrite() ? HEAP_INFLIGHT_OVERWRITE : 0) |
        (new_wr->is_compactable() ? HEAP_INFLIGHT_COMPACTABLE : 0));
    // 运行期立即按记录的逻辑 LSN 插链，读取方另查该写是否已经完成。
    insert_list_items(&li, 1, false);
    // 补齐所属块号和盘上长度后，才能对完整记录计算自身校验。
    li->block_num = block_num;
    new_wr->size = wr_size;
    new_wr->checksum = new_wr->calc_checksum(this);
    return 0;
}

// 1st step: post a write

// 在已有对象上追加缓冲小写或稳定原地小意图，并向调用者返回新记录。
int blockstore_heap_t::add_small_write(object_id oid, heap_entry_t **obj_ptr, uint16_t type, uint64_t version,
    uint32_t offset, uint32_t len, uint64_t location, uint8_t *bitmap, uint8_t *data, uint32_t *modified_block)
{
    auto obj = *obj_ptr;
    // 拒绝缺失或已删除的基底、版本倒退、非法类型，以及在非稳定头上直接追加稳定写。
    if (!obj || obj->type() == BS_HEAP_DELETE || obj->version > version ||
        type != (BS_HEAP_SMALL_WRITE|BS_HEAP_STABLE) && type != BS_HEAP_SMALL_WRITE && type != (BS_HEAP_INTENT_WRITE|BS_HEAP_STABLE) ||
        (type & BS_HEAP_STABLE) && !(obj->entry_type & BS_HEAP_STABLE))
    {
        return EINVAL;
    }
    // 按本次块内字节范围计算小记录所需的校验尾部。
    uint32_t wr_size = get_small_entry_size(offset, len);
    // Small writes are written in parallel with buffered data so they require explicit_complete
    // 旧头未同步时要求同块，且必须等写请求显式完成，不能仅靠元数据写回置完成。
    return add_entry(wr_size, obj, modified_block, true, false, true, [&](heap_entry_t *wr)
    {
        // 保存写入种类、稳定标志和完整对象版本键。
        wr->entry_type = type;
        wr->inode = oid.inode;
        wr->stripe = oid.stripe;
        wr->version = version;
        // offset 和 len 描述对象内范围，location 对缓冲小写表示日志区字节偏移。
        wr->small().offset = offset;
        wr->small().len = len;
        wr->small().location = location;
        // 调用者提供外部位图时整份复制，节点不能依赖请求缓冲的后续寿命。
        if (bitmap)
            memcpy(wr->get_ext_bitmap(this), bitmap, dsk->clean_entry_bitmap_size);
        else
        {
            bool found = false;
            // 未提供位图时沿可见版本查找，跳过被回滚的写与控制记录。
            iterate_with_stable(obj, UINT64_MAX, [&](heap_entry_t *old_wr, bool stable)
            {
                // 首个带外部位图的版本即可提供继承值，复制后停止遍历。
                if (old_wr->get_ext_bitmap(this))
                {
                    found = true;
                    memcpy(wr->get_ext_bitmap(this), old_wr->get_ext_bitmap(this), dsk->clean_entry_bitmap_size);
                    return false;
                }
                return true;
            });
            // 没有可继承位图时清零，避免把未初始化内存写进元数据。
            if (!found)
                memset(wr->get_ext_bitmap(this), 0, dsk->clean_entry_bitmap_size);
        }
        // 按当前模式保存数据校验，供重启时辨别只留下记录的未完成写。
        calc_checksums(wr, (uint8_t*)data, true);
        // 调用者从新记录提取 LSN，等数据和元数据就绪后显式完成。
        *obj_ptr = wr;
    });
}

// 为已经写入新数据块的内容建立普通大写记录，按请求决定是否直接稳定。
int blockstore_heap_t::add_big_write(object_id oid, heap_entry_t *old_head, bool stable, uint64_t version,
    uint32_t offset, uint32_t len, uint64_t location, uint8_t *bitmap, uint8_t *data, uint32_t *modified_block)
{
    // 版本不能倒退，稳定大写也不能直接越过未标稳的已有链头。
    if ((old_head && old_head->version > version) ||
        (stable && old_head && !(old_head->entry_type & BS_HEAP_STABLE)))
    {
        return EINVAL;
    }
    // 普通大写按整块布局预留两份位图和可选校验数组。
    uint32_t wr_size = get_big_entry_size();
    // Big writes are written after writing data so they don't require explicit_complete
    // 数据写已先完成，新记录可另选元数据块并随该块写回完成。
    return add_entry(wr_size, old_head, modified_block, false, false, false, [&](heap_entry_t *wr)
    {
        // 只有携带稳定位的大写才会在生效时回收整条旧链。
        wr->entry_type = BS_HEAP_BIG_WRITE | (stable ? BS_HEAP_STABLE : 0);
        wr->inode = oid.inode;
        wr->stripe = oid.stripe;
        wr->version = version;
        // 把调用方给出的整块字节位置转换为数据块号。
        wr->set_big_location(this, location);
        // 新数据块没有默认继承的外部位图，未提供时按全零保存。
        if (bitmap)
            memcpy(wr->get_ext_bitmap(this), bitmap, dsk->clean_entry_bitmap_size);
        else
            memset(wr->get_ext_bitmap(this), 0, dsk->clean_entry_bitmap_size);
        // 从全空的内部位图开始，只将本次实际写入的粒度标为有效。
        memset(wr->get_int_bitmap(this), 0, dsk->clean_entry_bitmap_size);
        bitmap_set(wr->get_int_bitmap(this), offset, len, dsk->bitmap_granularity);
        // 启用分块校验时先清空整块校验槽，再填入本次写入覆盖的部分。
        if (dsk->csum_block_size)
        {
            memset(wr->get_checksums(this), 0, get_csum_size(wr));
            calc_checksums(wr, (uint8_t*)data, true, offset, len);
        }
    });
}

// 为已重定向到新物理块的数据建立稳定大意图，保留重启时需要核验的写入范围。
int blockstore_heap_t::add_redirect_intent(object_id oid, heap_entry_t **obj_ptr, uint64_t version,
    uint32_t offset, uint32_t len, uint64_t location, uint8_t *bitmap, uint8_t *data, uint32_t *modified_block)
{
    auto obj = *obj_ptr;
    // 可以从空对象开始，但不能用较低版本替代现有链头。
    if (obj && obj->version > version)
    {
        return EINVAL;
    }
    uint32_t wr_size = get_big_intent_entry_size();
    // Big-redirect intents, just like regular big writes, are written after writing data so they don't require explicit_complete
    // 重定向数据已先写出，虽然记录类型是大意图，也不需要显式完成槽。
    return add_entry(wr_size, obj, modified_block, false, false, false, [&](heap_entry_t *wr)
    {
        // 稳定大意图生效后可完整遮住旧对象。
        wr->entry_type = BS_HEAP_BIG_INTENT|BS_HEAP_STABLE;
        wr->inode = oid.inode;
        wr->stripe = oid.stripe;
        wr->version = version;
        // 保存新物理块号以及写入该块的准确字节区间。
        wr->set_big_location(this, location);
        auto & bi = wr->big_intent();
        bi.offset = offset;
        bi.len = len;
        // 外部位图取自请求，缺省时新建全零副本。
        if (bitmap)
            memcpy(wr->get_ext_bitmap(this), bitmap, dsk->clean_entry_bitmap_size);
        else
            memset(wr->get_ext_bitmap(this), 0, dsk->clean_entry_bitmap_size);
        // 新物理块只有此次写入范围有效，不能沿用旧块内部位图。
        memset(wr->get_int_bitmap(this), 0, dsk->clean_entry_bitmap_size);
        bitmap_set(wr->get_int_bitmap(this), offset, len, dsk->bitmap_granularity);
        // 分块模式先清空未写区域的槽，单值模式也要为本次数据生成校验。
        if (dsk->csum_block_size)
            memset(wr->get_checksums(this), 0, get_csum_size(wr));
        calc_checksums(wr, (uint8_t*)data, true);
        // 把构造好的新头返回给写请求继续跟踪。
        *obj_ptr = wr;
    });
}

// 在稳定大记录原有的数据块上建立新的写意图，保存未改动范围的有效性和校验信息。
int blockstore_heap_t::add_big_intent(object_id oid, heap_entry_t **obj_ptr, uint64_t version,
    uint32_t offset, uint32_t len, uint8_t *bitmap, uint8_t *data, uint8_t *checksums, uint32_t *modified_block)
{
    auto obj = *obj_ptr;
    // 基底必须是稳定大写或大意图，版本不能倒退，跨粒度校验还要求调用方给出完整校验数组。
    if (!obj || obj->version > version ||
        (obj->entry_type != (BS_HEAP_BIG_INTENT|BS_HEAP_STABLE) &&
        obj->entry_type != (BS_HEAP_BIG_WRITE|BS_HEAP_STABLE)) ||
        (dsk->csum_block_size > dsk->bitmap_granularity && !checksums))
    {
        return EINVAL;
    }
    uint32_t wr_size = get_big_intent_entry_size();
    // Big intents are written before writing data so they require explicit_complete
    // 意图先于数据写出，必须等原地数据写完成后再显式结束本次 LSN。
    return add_entry(wr_size, obj, modified_block, false, false, true, [&](heap_entry_t *wr)
    {
        wr->entry_type = BS_HEAP_BIG_INTENT | BS_HEAP_STABLE;
        wr->inode = oid.inode;
        wr->stripe = oid.stripe;
        wr->version = version;
        // 持久保存本次块内修改范围，断电后据此重读数据区。
        auto & bi = wr->big_intent();
        bi.offset = offset;
        bi.len = len;
        // 原地更新继续引用旧大记录的块号，不为本次意图另分配数据块。
        bi.block_num = (obj->type() == BS_HEAP_BIG_INTENT
            ? obj->big_intent().block_num
            : obj->big().block_num);
        // 请求可整体替换外部位图，未提供时继承旧版本。
        if (bitmap)
            memcpy(wr->get_ext_bitmap(this), bitmap, dsk->clean_entry_bitmap_size);
        else
            memcpy(wr->get_ext_bitmap(this), obj->get_ext_bitmap(this), dsk->clean_entry_bitmap_size);
        // 保留原来已有数据的粒度，再将此次改写范围加入有效位图。
        memcpy(wr->get_int_bitmap(this), obj->get_int_bitmap(this), dsk->clean_entry_bitmap_size);
        bitmap_set(wr->get_int_bitmap(this), offset, len, dsk->bitmap_granularity);
        // 分块校验必须保留未改写区域的槽值。
        if (dsk->csum_block_size)
        {
            // 调用方已合成整块校验时直接采用，避免只凭局部数据重算跨粒度校验。
            if (checksums)
                memcpy(wr->get_checksums(this), checksums, get_csum_size(wr));
            else
            {
                // 可独立计算局部校验时先复制旧数组，再覆盖本次写入涉及的槽。
                memcpy(wr->get_checksums(this), obj->get_checksums(this), get_csum_size(wr));
                calc_checksums(wr, (uint8_t*)data, true);
            }
        }
        else
            // 未启用分块模式时只保存此次写入范围的单个校验值。
            calc_checksums(wr, (uint8_t*)data, true);
        // 返回新意图，写路径将用它的 LSN 通知数据写完成。
        *obj_ptr = wr;
    });
}

// 将已复制的数据或压实删除结果插回原逻辑位置，避免越过并发产生的新覆盖项。
int blockstore_heap_t::add_compact(heap_entry_t *obj, uint64_t compact_version, uint64_t compact_lsn, uint64_t compact_location,
    bool do_delete, uint32_t *modified_block, uint8_t *new_int_bitmap, uint8_t *new_ext_bitmap, uint8_t *new_csums)
{
    // 压实复制期间链头可能变化，只复查目标 LSN 以上的较新记录。
    for (auto wr = obj; wr && wr->lsn > compact_lsn; wr = prev(wr))
    {
        // 新稳定覆盖已经使本次合并失去依据，通知刷写协程放弃本轮。
        if (wr->is_overwrite())
            return EBUSY;
    }
    // 没有幸存数据需要合并时写入零版本稳定删除。
    if (do_delete)
    {
        // Compaction only ever touches durable entries and reuses their LSNs, so it doesn't
        // need the "same block as the previous entry of the object" placement
        // 删除只占公共头，按普通空间限制分配，不要求与旧头同块。
        return add_entry(get_simple_entry_size(), NULL, modified_block, false, false, false, [&](heap_entry_t *wr)
        {
            wr->entry_type = BS_HEAP_DELETE|BS_HEAP_STABLE;
            wr->inode = obj->inode;
            wr->stripe = obj->stripe;
            // 零版本允许以后回收删除标记，逻辑序号仍取被压实的边界。
            wr->version = 0;
            wr->lsn = compact_lsn;
        });
    }
    uint32_t wr_size = get_big_entry_size();
    // Compaction entry is added after copying data so it doesn't require explicit_complete
    // 数据合并已完成，允许使用最后的保留空间写入稳定大记录。
    return add_entry(wr_size, NULL, modified_block, false, true, false, [&](heap_entry_t *new_wr)
    {
        new_wr->entry_type = BS_HEAP_BIG_WRITE|BS_HEAP_STABLE;
        new_wr->inode = obj->inode;
        new_wr->stripe = obj->stripe;
        // 版本来自幸存写，逻辑 LSN 决定它在并发新写下方的插入位置。
        new_wr->version = compact_version;
        new_wr->lsn = compact_lsn;
        // 记录合并后的数据块位置，依次复制内部有效范围和外部版本位图。
        new_wr->set_big_location(this, compact_location);
        memcpy(new_wr->get_int_bitmap(this), new_int_bitmap, dsk->clean_entry_bitmap_size);
        memcpy(new_wr->get_ext_bitmap(this), new_ext_bitmap, dsk->clean_entry_bitmap_size);
        // 启用分块校验且刷写方提供了结果时，复制整块校验数组。
        if (dsk->csum_block_size && new_csums)
            memcpy(new_wr->get_checksums(this), new_csums, dsk->data_block_size/dsk->csum_block_size*(dsk->data_csum_type & 0xFF));
    });
}

// A bit of a hack: overwrite the bitmap in an existing entry
// 在原大记录中更新打洞后的有效位图和校验值，返回需要重新写出的元数据块号。
int blockstore_heap_t::punch_holes(heap_entry_t *wr, uint8_t *new_bitmap, uint8_t *new_csums, uint32_t *modified_block)
{
    // 这条路径针对一个校验块跨多个位图粒度的情形，要求已有重算结果。
    assert(dsk->data_csum_type && dsk->csum_block_size > dsk->bitmap_granularity);
    assert(new_csums);
    // 由记录反查其所在元数据块，原地修改不能另选空块。
    uint32_t block_num = list_item(wr)->block_num;
    auto & inf = block_info.at(block_num);
    // 该块已经在写出时暂不改动内存内容，等待调用方稍后重试。
    if (inf.is_writing)
    {
        return EAGAIN;
    }
    // 将同一个块交给调用方写回，并成对更新有效位图和整块校验槽。
    *modified_block = block_num;
    memcpy(wr->get_int_bitmap(this), new_bitmap, dsk->clean_entry_bitmap_size);
    memcpy(wr->get_checksums(this), new_csums, dsk->data_block_size/dsk->csum_block_size*(dsk->data_csum_type & 0xFF));
    // 位图和数据校验都在记录校验范围内，修改后必须更新记录自身校验。
    wr->checksum = wr->calc_checksum(dsk);
    return 0;
}

// 在已有对象上追加只含公共头的控制记录，由具体操作选择是否要求同块。
int blockstore_heap_t::add_simple(heap_entry_t *obj, uint64_t version, uint32_t *modified_block, uint32_t entry_type, bool prefer_same)
{
    uint32_t wr_size = get_simple_entry_size();
    // Simple entries don't have data so they don't require explicit_complete
    // 控制记录不伴随数据写，元数据块写完即可标记该项完成。
    return add_entry(wr_size, obj, modified_block, prefer_same, false, false, [&](heap_entry_t *wr)
    {
        // 沿用原对象键，version 在提交和回滚中表示操作边界。
        wr->entry_type = entry_type;
        wr->inode = obj->inode;
        wr->stripe = obj->stripe;
        wr->version = version;
    });
}

// 判断目标版本是否仍需提交，已稳定或已由旧提交覆盖时不追加重复记录。
int blockstore_heap_t::add_commit(heap_entry_t *obj, uint64_t version, uint32_t *modified_block)
{
    heap_entry_t *wr = obj;
    // 分开判断是否见过足够新的写，以及目标范围内是否仍有未提交写。
    bool found = false, uncommitted = false;
    uint64_t commit_version = 0;
    // 从最新记录向旧链扫描，遇到控制记录先更新它对历史写的影响。
    while (wr)
    {
        // 回滚之后，被撤销的高版本不能拿来证明提交目标存在。
        if (wr->type() == BS_HEAP_ROLLBACK)
        {
            auto rollback_version = wr->version;
            wr = prev(wr);
            // 越过该回滚界限以上的旧记录，它们不应包含已稳定的写。
            while (wr && wr->version > rollback_version)
            {
                assert(!(wr->entry_type & BS_HEAP_STABLE));
                wr = prev(wr);
            }
            continue;
        }
        // 已有提交只更新已覆盖的最大版本，继续寻找实际数据写。
        if (wr->type() == BS_HEAP_COMMIT)
        {
            if (commit_version < wr->version)
            {
                commit_version = wr->version;
            }
            wr = prev(wr);
            continue;
        }
        // 看到等于或高于请求版本的写即可确认历史已到达该版本范围。
        if (wr->version >= version)
        {
            // A version may be already committed, flushed, and removed, and it's not a bug
            found = true;
        }
        // 首个不高于目标的写决定是否还需要补一条提交记录。
        if (wr->version <= version)
        {
            // 既没有稳定位又超过已提交上界时，现有记录尚不能证明它稳定。
            if (!(wr->entry_type & BS_HEAP_STABLE) && wr->version > commit_version)
            {
                uncommitted = true;
            }
            break;
        }
        // 更高版本的稳定覆盖已经取代旧链，不再追索下面可能被回收的历史。
        if (wr->is_overwrite())
        {
            break;
        }
        wr = prev(wr);
    }
    // 没有找到达到请求版本的有效写，向稳定操作报告目标不存在。
    if (!found)
    {
        return ENOENT;
    }
    // 无需新增提交时直接成功，调用方的修改块输出保持原值。
    if (!uncommitted)
    {
        return 0;
    }
    // 追加提交上界，旧头未同步时让两者进入同一元数据块。
    return add_simple(obj, version, modified_block, BS_HEAP_COMMIT, true);
}

// 只允许撤销目标版本以上的未提交写，不能跨过已经稳定的版本。
int blockstore_heap_t::add_rollback(heap_entry_t *obj, uint64_t version, uint32_t *modified_block)
{
    heap_entry_t *wr = obj;
    // 记录是否有实际可撤销的写，同时维护提交上界与回滚保留上界。
    bool found_uncommitted = false;
    uint64_t commit_version = 0;
    uint64_t rollback_version = UINT64_MAX;
    // 从新到旧检查整个相关版本区间，不能发现一个未提交写就立即执行回滚。
    while (wr)
    {
        if (wr->type() == BS_HEAP_ROLLBACK)
        {
            // 已有回滚保留的版本不高于目标时，更旧部分无需再撤销。
            if (wr->version <= version)
            {
                // All previous writes are already rolled back, stop
                break;
            }
            // 取已见回滚中的最低上界，过滤下面已经撤销的旧版本。
            if (wr->version < rollback_version)
                rollback_version = wr->version;
            wr = prev(wr);
            continue;
        }
        // 保存最高提交版本，后续判断不能仅依赖写记录本身的稳定位。
        if (wr->type() == BS_HEAP_COMMIT)
        {
            if (commit_version < wr->version)
            {
                commit_version = wr->version;
            }
            wr = prev(wr);
            continue;
        }
        // 已被后续回滚遮掉的版本不再参与本次冲突判断。
        if (wr->version > rollback_version)
        {
            // Already rolled back, skip
            wr = prev(wr);
            continue;
        }
        // 自带稳定位或已在提交范围内的写都受回滚保护。
        bool stable = (wr->entry_type & BS_HEAP_STABLE) || wr->version <= commit_version;
        if (stable)
        {
            // 目标低于已稳定版本时拒绝本次请求，不能靠追加回滚抹掉稳定结果。
            if (wr->version > version)
            {
                return EBUSY;
            }
            else
            {
                // 已到达允许保留的稳定边界，下面的旧版本不必继续检查。
                break;
            }
        }
        // 仅高于目标的有效未提交写需要被本次回滚遮住。
        else if (wr->version > version)
        {
            found_uncommitted = true;
        }
        wr = prev(wr);
    }
    // 没有可撤销内容时幂等成功，不产生新的元数据修改。
    if (!found_uncommitted)
    {
        return 0;
    }
    // 将保留版本写成回滚记录，旧头尚未同步时要求同块。
    return add_simple(obj, version, modified_block, BS_HEAP_ROLLBACK, true);
}

// 为已有对象追加零版本稳定删除，旧链清理完后这个标记也可回收。
int blockstore_heap_t::add_delete(heap_entry_t *obj, uint32_t *modified_block)
{
    assert(obj);
    // 普通删除无需沿用旧头的块位置，直接以覆盖记录切断旧数据。
    return add_simple(obj, 0, modified_block, BS_HEAP_DELETE|BS_HEAP_STABLE, false);
}

// Write a versioned tombstone: a stable deletion record at version `version`.
// It erases the chain below it (is_overwrite) but, unlike a versionless delete marker,
// it survives GC and compaction until it's purged by a delete or overwritten.
// 记录带版本的稳定墓碑，使对象被删除后仍能在列举结果中报告删除版本。
int blockstore_heap_t::add_tombstone(object_id oid, heap_entry_t *obj, uint64_t version, uint32_t *modified_block)
{
    // 零版本专用于可清除的普通删除，不能用来表示持久墓碑。
    assert(version);
    uint32_t wr_size = get_simple_entry_size();
    // Same shape as add_simple but filling inode/stripe from oid, so that a
    // tombstone can be recorded over a chain that doesn't exist
    // 从调用参数取得对象键，即使原链不存在也能新建墓碑。
    return add_entry(wr_size, obj, modified_block, false, false, false, [&](heap_entry_t *wr)
    {
        wr->entry_type = BS_HEAP_DELETE|BS_HEAP_STABLE;
        wr->inode = oid.inode;
        wr->stripe = oid.stripe;
        wr->version = version;
    });
}

// 2nd step: mark the block as being written (to prevent further in-memory updates to it),
// then mark it as written, then mark LSN as fsynced, then compact objects

// 按有效占用、垃圾比例和写出状态决定元数据块在分配索引中的级别。
uint32_t blockstore_heap_t::meta_alloc_pos(const heap_block_info_t & inf)
{
    // 下一次分配可先移走垃圾，因此容量判断只看仍有效的字节数。
    auto real_used = (inf.used_space-inf.garbage_space);
    // 在写、已有待写修改或连公共头都容不下的块不参与普通索引选块。
    if (inf.is_writing || inf.mod_lsn || real_used > dsk->meta_block_size-sizeof(heap_entry_t))
    {
        // 100% full - no entry can be written into this block at all
        return META_ALLOC_LEVELS;
    }
    // 尚能写小记录却容不下最大记录的块归入近满级。
    if (real_used > dsk->meta_block_size-max_entry_size)
    {
        // nearfull - big_entries won't fit into this block so it can't be used for compaction
        return META_ALLOC_LEVELS-1;
    }
    // First we want to write to blocks with most garbage:
    // >= 2*used, >= used/2
    // (i.e. 66% garbage, 33% garbage)
    // Then to mostly free blocks:
    // >= 75% free, >= 50% free, >= 25% free
    // 垃圾超过有效字节两倍的块优先级最高，适合借新写触发大量回收。
    if (inf.garbage_space > real_used*2)
        return 0;
    // 垃圾超过有效字节一半的块排在其他普通空闲级别之前。
    if (inf.garbage_space > real_used/2)
        return 1;
    // META_ALLOC_LEVELS-3 levels left
    // 剩余级别按有效占用分段，预留一个最大条目的空间作为分段上界。
    return 2 + real_used / ((dsk->meta_block_size-max_entry_size+META_ALLOC_LEVELS-4) / (META_ALLOC_LEVELS-3));
}

// 围绕一次块状态变更统一维护分配级别、有效字节总数和近满块计数。
void blockstore_heap_t::modify_alloc(uint32_t block_num, std::function<void(heap_block_info_t &)> change_cb)
{
    auto & inf = block_info.at(block_num);
    // 变更前保存旧级别和扣除垃圾后的有效占用。
    uint32_t old_pos = meta_alloc_pos(inf);
    uint32_t old_used = inf.used_space-inf.garbage_space;
    // 在同一个块状态上执行调用方提供的装载、分配、回收或写出变更。
    change_cb(inf);
    // 回调结束后重新计算级别，连写出状态改变也会影响能否分配。
    uint32_t new_pos = meta_alloc_pos(inf);
    uint32_t new_used = inf.used_space-inf.garbage_space;
    // 移动分级索引中的块号，并用新旧有效占用之差修正全局空间。
    meta_alloc->change(block_num, old_pos, new_pos);
    meta_used_space -= old_used;
    meta_used_space += new_used;
    // 只有跨过近满分界才修改计数，不可分配级也计入这一侧。
    if ((old_pos < META_ALLOC_LEVELS-1) != (new_pos < META_ALLOC_LEVELS-1))
    {
        meta_nearfull_blocks += (new_pos >= META_ALLOC_LEVELS-1 ? 1 : -1);
    }
}

// 整块内容复制到写缓冲后标记在写，阻止其他路径继续修改这批记录。
void blockstore_heap_t::start_block_write(uint32_t block_num)
{
    auto & inf = block_info.at(block_num);
    // 同一个元数据块不允许同时存在两次写出。
    assert(!inf.is_writing);
    // 没有新增 LSN 的原地更新尚未退出空闲索引，需要重新分级。
    if (!inf.mod_lsn)
    {
        modify_alloc(block_num, [&](heap_block_info_t & inf)
        {
            inf.is_writing = true;
        });
    }
    else
    {
        // 已有修改区间的块本就不可普通分配，直接置在写标志即可。
        inf.is_writing = true;
    }
}

// 元数据整块写回完成后解除在写限制，并给无需显式确认的序号置完成位。
void blockstore_heap_t::complete_block_write(uint32_t block_num)
{
    uint64_t mod_lsn = 0, mod_lsn_to = 0;
    // 在统一记账入口内释放块的写出状态，使其重新参与空间分配。
    modify_alloc(block_num, [&](heap_block_info_t & inf)
    {
        assert(inf.is_writing);
        inf.is_writing = false;
        // 复制本次写回的闭区间，再清空块上的起止序号供下一批使用。
        mod_lsn = inf.mod_lsn;
        mod_lsn_to = inf.mod_lsn_to;
        inf.mod_lsn = 0;
        inf.mod_lsn_to = 0;
    });
    // 仅修改原记录而没有新序号时，不需要推进在途队列。
    if (mod_lsn)
    {
        // 用修改起点减队首序号定位本块对应的第一个在途槽。
        auto it = inflight_lsn.begin() + (mod_lsn-first_inflight_lsn);
        // 本块修改号连续，可一次遍历到包含末序号在内的全部槽。
        for (uint64_t lsn = mod_lsn; lsn <= mod_lsn_to; lsn++, it++)
        {
            assert(!(it->flags & HEAP_INFLIGHT_DONE));
            // 缓冲并写和先写意图的路径还要等数据完成，不能由块回调代为确认。
            if (!(it->flags & HEAP_INFLIGHT_EXPLICIT))
                it->flags |= HEAP_INFLIGHT_DONE;
        }
        // 从本批首号尝试推进连续完成线，遇到未完成项仍会停下。
        mark_completed_lsns(mod_lsn);
    }
}

// 写请求确认数据与元数据都就绪后，显式结束对应的单个在途序号。
void blockstore_heap_t::complete_lsn_write(uint64_t lsn)
{
    // 由全局 LSN 换算相对队首的槽位，检查它确实需要且尚未收到显式完成。
    auto it = inflight_lsn.begin() + (lsn-first_inflight_lsn);
    assert(!(it->flags & HEAP_INFLIGHT_DONE));
    assert(it->flags & HEAP_INFLIGHT_EXPLICIT);
    // 先公开单项完成，再尝试跨过此次补齐的连续区间。
    it->flags |= HEAP_INFLIGHT_DONE;
    mark_completed_lsns(lsn);
}

// 在覆盖项生效后回收它以下的旧引用，仍有读者时仅保存待处理边界。
void blockstore_heap_t::mark_garbage_up_to(heap_entry_t *wr)
{
    // 以完整对象键查读者，读请求和压实都可能仍引用旧块。
    auto mvcc_it = object_mvcc.find((object_id){ .inode = wr->inode, .stripe = wr->stripe });
    // 读者尚未全部离开时不能把旧数据位置重新分配给其他写。
    if (mvcc_it != object_mvcc.end())
    {
        // Postpone until all readers complete
        auto & mvcc = mvcc_it->second;
        // 读期间发生多次覆盖只保留最新边界，最后解锁时一次追溯旧链。
        mvcc.garbage_entry = !mvcc.garbage_entry || mvcc.garbage_entry->lsn < wr->lsn ? wr : mvcc.garbage_entry;
        return;
    }
    // 只有能独立表示对象最终内容或删除状态的记录才能淘汰整段历史。
    assert(wr->is_overwrite());
    // <wr> survives, so its data block must not be freed no matter how far down the chain
    // another entry referring to it turns out to be: compaction merges newer writes into the
    // base block in place and gives its location to the entry it adds, and a rolled back big
    // write of its own may well sit in between the two.
    // <used_big> additionally keeps the walk from freeing the same block twice when several
    // entries in a row share it
    // 整次扫描都保护新覆盖项继续引用的数据块，删除则没有必须保留的块。
    uint32_t keep_big = (wr->type() == BS_HEAP_BIG_WRITE || wr->type() == BS_HEAP_BIG_INTENT ? wr->big().block_num : UINT32_MAX);
    // 另记最近遇到的大块号，避免连续共享同一块的意图造成重复释放。
    uint32_t used_big = keep_big;
    // 覆盖项自己要保留，从它的旧邻居开始，到已处理过的垃圾链段为止。
    wr = prev(wr);
    while (wr && !wr->is_garbage())
    {
        auto prev_wr = prev(wr);
        // 按当前节点所属元数据块登记垃圾，并按两种保留条件释放数据引用。
        mark_garbage(list_item(wr)->block_num, wr, used_big, keep_big);
        // 只有大记录会改变最近的数据块号，夹在中间的小写不改变它。
        if (wr->type() == BS_HEAP_BIG_WRITE || wr->type() == BS_HEAP_BIG_INTENT)
        {
            used_big = wr->big().block_num;
        }
        wr = prev_wr;
    }
}

// 将一个旧版本转为垃圾并归还可复用的数据空间，节点仍需等待元数据回收。
void blockstore_heap_t::mark_garbage(uint32_t block_num, heap_entry_t *prev_wr, uint32_t used_big, uint32_t keep_big)
{
    // 标记失效并统计待释放节点，保留总分配计数直到真正摘链。
    prev_wr->set_garbage();
    garbage_entries++;
    garbage_memory += list_item_overhead(prev_wr->size);
    // And this is the moment when we can free the data reference
    // 只有非空缓冲小写拥有独立的日志区分配。
    if (prev_wr->type() == BS_HEAP_SMALL_WRITE && prev_wr->small().len > 0)
    {
        free_buffer_area(prev_wr->inode, prev_wr->small().location, prev_wr->small().len);
    }
    // 旧大块既不能是最近已处理的共享块，也不能是幸存覆盖项仍在使用的块。
    else if ((prev_wr->type() == BS_HEAP_BIG_WRITE || prev_wr->type() == BS_HEAP_BIG_INTENT) &&
        prev_wr->big().block_num != used_big && prev_wr->big().block_num != keep_big)
    {
        free_data(prev_wr->inode, prev_wr->big_location(this));
    }
    // 被覆盖的可压实记录已不需要再合并，扣除相应积压数。
    if (prev_wr->is_compactable())
    {
        to_compact_count--;
    }
    // 将盘上长度计入块内垃圾，后续分配即可把这些字节视作可回收空间。
    modify_alloc(block_num, [&](heap_block_info_t & inf)
    {
        inf.garbage_space += prev_wr->size;
    });
}

// 从压实队列取走一个对象键，刷写协程随后重新读取它的当前版本链。
int blockstore_heap_t::get_next_compact(object_id & oid)
{
    // 队列为空时用 ENOENT 告知刷写方当前没有候选对象。
    if (!compact_queue.size())
    {
        return ENOENT;
    }
    // 只移除队首候选，实际完成数要等覆盖记录生效后才增加。
    oid = compact_queue.front();
    compact_queue.pop_front();
    return 0;
}

// 按首个可见版本判断对象是否缺失，彻底清除时仍把非零墓碑视作待删对象。
bool blockstore_heap_t::is_absent(heap_entry_t *obj, bool wipe_only)
{
    bool present = false;
    // 从当前链头开始应用提交和回滚规则，不限制版本序号。
    iterate_with_stable(obj, UINT64_MAX, [&](heap_entry_t *wr, bool stable)
    {
        // 普通读取视删除为缺失，wipe_only 还要允许显式清除带版本墓碑。
        present = (wr->type() != BS_HEAP_DELETE || wipe_only && wr->version != 0);
        // 最新可见记录已决定结果，不再到已被遮住的旧链寻找数据。
        return false;
    });
    return !present;
}

// 从指定 LSN 上界向旧版本遍历，把未被回滚的写和推导出的稳定状态交给调用者。
void blockstore_heap_t::iterate_with_stable(heap_entry_t *obj, uint64_t max_lsn, std::function<bool(heap_entry_t*, bool)> cb)
{
    auto old_wr = obj;
    // 上界以外的记录连同提交、回滚效果一起跳过。
    while (old_wr && old_wr->lsn > max_lsn)
    {
        // skip new entries
        old_wr = prev(old_wr);
    }
    // 初始没有非零提交上界，也没有回滚对旧版本施加的限制。
    uint64_t commit_version = 0, rollback_version = UINT64_MAX;
    // 由新向旧扫描，使控制记录只影响位于它们下方的历史写。
    for (; old_wr; old_wr = prev(old_wr))
    {
        // 多次回滚取最低保留上界，已撤销的高版本不交给回调。
        if (old_wr->type() == BS_HEAP_ROLLBACK)
        {
            if (rollback_version > old_wr->version)
            {
                rollback_version = old_wr->version;
            }
        }
        // 多次提交取最高覆盖版本，控制记录自身不作为数据返回。
        else if (old_wr->type() == BS_HEAP_COMMIT)
        {
            if (commit_version < old_wr->version)
                commit_version = old_wr->version;
        }
        else
        {
            // 1) 1 2 3 ROLLBACK(2) COMMIT(3) -> 3 is unstable
            // 2) 1 2 3 4 ROLLBACK(3) COMMIT(2) -> OK
            // 3) 1 2 3 ROLLBACK(2) 3 COMMIT(3) -> first 3 is unstable
            // 4) 1 2 3 COMMIT(3) ROLLBACK(2) -> impossible
            //    I.e. a rollback always has version >= previous commit
            // 5) 1 2 3 4 5 ROLLBACK(4) 5 ROLLBACK(3)
            // 先过滤回滚范围，避免后来提交同号新写时复活此前已撤销的版本。
            if (old_wr->version > rollback_version)
            {
                continue;
            }
            // 显式稳定位和已覆盖该版本的提交都能使本条写被视为稳定。
            auto cont = cb(old_wr, (old_wr->entry_type & BS_HEAP_STABLE) || (old_wr->version <= commit_version));
            // 回调返回假表示已找到所需版本或已收集足够数据，立即结束遍历。
            if (!cont)
            {
                break;
            }
        }
    }
}

// Interesting cases:
// 1) BIG_STABLE(v1 l1) SMALL(v2 l2) SMALL(v3 l3) SMALL(v4 l4) ROLLBACK(v3 l5) COMMIT(v2 l6)
//    -> compact by adding BIG_STABLE(v2 l2)
// 2) BIG_STABLE(v1 l1) DELETE(l2) BIG_UNSTABLE(v1 l3) ROLLBACK(v0 l4)
//    -> compact by adding DELETE(l4)
// 3) BIG_STABLE(v1 l1) SMALL(v2 l2) SMALL(v3 l3) ROLLBACK(v2 l4) SMALL(v3 l5) COMMIT(v3 l6)
//    -> compact by adding BIG_STABLE(v3 l6) and skip l3
// 4) BIG_STABLE(v1 l1) SMALL_STABLE(v2 l2) BIG_UNSTABLE(v3 l3)
//    -> skip compaction of l2 into l1 if not under pressure
// 为刷写协程选择可合并的稳定范围、目标版本和数据基底，并逐项交付局部写。
heap_compact_t blockstore_heap_t::iterate_compaction(heap_entry_t *obj, uint64_t fsynced_lsn, bool under_pressure, std::function<void(heap_entry_t*)> small_wr_cb)
{
    // 零 compact_lsn 表示尚未确定可写回的压实位置。
    heap_compact_t res = {};
    // 只让已同步的提交与回滚改变候选旧写的可见性。
    uint64_t commit_version = 0, rollback_version = UINT64_MAX;
    bool has_small = false;
    // 暂按没有幸存数据处理，后续遇到有效写会取消删除候选。
    res.do_delete = true;
    // 从对象最新记录向后寻找可归并写，直到抵达大记录或删除边界。
    for (heap_entry_t *wr = obj; wr; wr = prev(wr))
    {
        // 只有已同步回滚才能让压实永久忽略其下方被撤销的版本。
        if (wr->type() == BS_HEAP_ROLLBACK && wr->lsn <= fsynced_lsn)
        {
            // compact_version in commit/rollback is taken from actual write entries
            // to handle lsn=0 reset correctly
            // 第一条有效控制记录可确定合并位置，目标版本仍需从实际写推导。
            if (!res.compact_lsn)
            {
                res.compact_lsn = wr->lsn;
            }
            // 逐次收紧旧写可保留的最高版本。
            if (rollback_version > wr->version)
            {
                rollback_version = wr->version;
            }
            continue;
        }
        // 已同步的提交能让原先未标稳的写加入压实范围。
        if (wr->type() == BS_HEAP_COMMIT && wr->lsn <= fsynced_lsn)
        {
            // 先按提交下方存在数据处理，若只剩删除或控制项再修正。
            res.do_delete = false;
            // 尚无更靠前的候选位置时，沿用这条提交的逻辑序号。
            if (!res.compact_lsn)
            {
                res.compact_lsn = wr->lsn;
            }
            // 扩大已提交范围，但不拿控制记录版本替代真实写版本。
            if (commit_version < wr->version)
            {
                commit_version = wr->version;
            }
            continue;
        }
        // 已回滚的写不提供数据，也不能成为待合并的基底。
        bool rolled_back = (wr->version > rollback_version);
        if (rolled_back)
        {
            continue;
        }
        // 区分记录本身已稳定和由上方提交推导出的稳定状态。
        bool stable = (wr->entry_type & BS_HEAP_STABLE);
        bool committed = (wr->version <= commit_version);
        // 未稳定且未提交，或超出同步线时，压实结果都不能跨过这一项。
        if (!stable && !committed || wr->lsn > fsynced_lsn)
        {
            // Unstable and non-fsynced writes can't be compacted yet
            // Reset newer compact_lsn to place compact entry correctly
            // 丢弃此前选定的较新位置和版本，允许在它下面重新寻找合并范围。
            res.do_delete = false;
            res.compact_lsn = 0;
            res.compact_version = 0;
            // 无空间压力时遇到潜在整块覆盖就推迟，稳定覆盖尚未同步时即使有压力也要停。
            if ((!under_pressure || stable) && (wr->type() == BS_HEAP_BIG_WRITE || wr->type() == BS_HEAP_BIG_INTENT || wr->type() == BS_HEAP_DELETE))
            {
                // We may postpone compaction if we have an unstable overwrite when not under pressure
                // We MUST postpone if the overwrite is STABLE (even if under pressure), 
                // because add_compact will reject STABLE overwrites with EBUSY.
                return res;
            }
            continue;
        }
        // 找到可用的大写或大意图后，局部写有了可合并的物理基底。
        if (wr->type() == BS_HEAP_BIG_WRITE || wr->type() == BS_HEAP_BIG_INTENT)
        {
            // Big_write to merge small_writes into is here
            // 大写靠提交才稳定且尚未选定位置时，以它自身的 LSN 生成稳定覆盖项。
            if (!stable && !res.compact_lsn)
            {
                res.compact_lsn = wr->lsn;
            }
            // 合并版本取幸存数据写中的最大版本，不能仅取控制记录版本。
            if (res.compact_version < wr->version)
            {
                res.compact_version = wr->version;
            }
            // 把基底交回刷写方，停止继续追溯已被它覆盖的历史。
            res.clean_wr = wr;
            res.do_delete = false;
            return res;
        }
        // 删除边界不提供可合并的数据块，不能有仍待合并的小写依附其上。
        if (wr->type() == BS_HEAP_DELETE)
        {
            // Object is deleted
            assert(!has_small && stable); // unstable deletes are not supported
            // 非零墓碑仍需向外报告删除版本，清空本次压实候选并保留记录。
            if (wr->version != 0)
            {
                // A versioned tombstone must survive compaction. Entries below it were
                // already marked as garbage by the tombstone write itself, there's
                // nothing to merge and nothing to sweep
                res.do_delete = false;
                res.compact_lsn = 0;
                res.compact_version = 0;
                return res;
            }
            // 上方提交没有对应幸存数据时，恢复零版本删除所代表的最终状态。
            if (!res.do_delete && res.compact_lsn)
            {
                // A COMMIT above the delete reset do_delete, but all writes between
                // them are lost (incorrect chain / no fsync). Restore do_delete.
                res.do_delete = true;
                res.compact_version = 0;
            }
            return res;
        }
        // 余下能参与合并的记录只应是缓冲小写或原地小意图。
        assert(wr->type() == BS_HEAP_SMALL_WRITE || wr->type() == BS_HEAP_INTENT_WRITE);
        // 尚无控制项指定合并位置时，选中本段最新局部写的序号。
        if (!res.compact_lsn)
        {
            res.compact_lsn = wr->lsn;
        }
        // 用实际写入的最高版本更新压实结果。
        if (res.compact_version < wr->version)
        {
            res.compact_version = wr->version;
        }
        // 已有幸存数据不能按删除处理，刷写回调用它构造复制范围。
        res.do_delete = false;
        has_small = true;
        small_wr_cb(wr);
    }
    // 走到链尾仍没有大记录时，区分无基底的局部写和只剩控制项两种情况。
    if (!res.clean_wr && !res.do_delete && res.compact_lsn)
    {
        // 有局部数据却无合法基底时取消压实，保留原链供后续处理。
        if (has_small)
        {
            // The chain holds no big entry surviving the rollbacks and no executed
            // delete: neither a merge nor a delete is possible. The chain is invalid
            // but we can't just remove it, so abort compaction and leave it as is.
            res.compact_lsn = 0;
        }
        else
        {
            // Otherwise it means that there are no entries: it's either a bare COMMIT
            // or a COMMIT over a ROLLBACK which masks all previous entries. Remove everything.
            // 只有控制项且没有幸存写时，允许用删除结果清理这段历史。
            res.do_delete = true;
        }
        res.compact_version = 0;
    }
    return res;
}

void blockstore_heap_t::iterate_objects(std::function<void(heap_entry_t*, uint32_t block_num)> cb)
{
    for (auto & pgp: block_index)
    {
        for (auto & ip: pgp.second)
        {
            inode_map_iterate(ip.second, [&](heap_list_item_t *li)
            {
                cb(&li->entry, li->block_num);
            });
        }
    }
}

// 列举一个 PG 内闭区间中的对象版本，按稳定、未稳定、带版本墓碑三段返回。
int blockstore_heap_t::list_objects(uint32_t pg_num, object_id min_oid, object_id max_oid,
    obj_ver_id **result_list, size_t *stable_count, size_t *unstable_count, size_t *tombstone_count)
{
    // 稳定版本直接写进最终数组，另外两类先分别收集以保持结果分段。
    obj_ver_id *res = NULL;
    size_t res_size = 0, res_alloc = 0;
    obj_ver_id *unstable = NULL;
    size_t unstable_size = 0, unstable_alloc = 0;
    obj_ver_id *tombstone = NULL;
    size_t tombstone_size = 0, tombstone_alloc = 0;
    // 由范围起点提取池号，两个端点必须属于同一个非零池。
    uint64_t pool_id = (min_oid.inode >> (64-POOL_ID_BITS));
    if (pool_id == 0 || pool_id != (max_oid.inode >> (64-POOL_ID_BITS)))
    {
        return EINVAL;
    }
    // 查询实际 PG 数，尚未分片时对调用方只允许请求 PG 1。
    auto sh_it = pool_shard_settings.find(pool_id);
    uint32_t pg_count = (sh_it != pool_shard_settings.end() ? sh_it->second.pg_count : 0);
    // 外部编号从 1 开始，越界请求不能映射到其他分片。
    if (pg_num == 0 || pg_num > (pg_count == 0 ? 1 : pg_count))
    {
        return EINVAL;
    }
    // 未分片池的外部 PG 1 对应内部键 0，已分片池使用实际编号。
    uint64_t pool_pg_id = (pool_id << (64-POOL_ID_BITS)) | (pg_count == 0 ? 0 : pg_num);
    auto first_it = block_index[pool_pg_id].begin();
    auto last_it = block_index[pool_pg_id].end();
    // inode 表无序，必须逐项筛选范围，不能遇到超出上界的键就停止。
    for (auto inode_it = first_it; inode_it != last_it; inode_it++)
    {
        // 整个 inode 都在请求范围之外时不再展开其条带。
        if (inode_it->first < min_oid.inode || inode_it->first > max_oid.inode)
        {
            continue;
        }
        // 展开该 inode 的各个条带链头，逐对象判断边界和可见版本。
        inode_map_iterate(inode_it->second, [&](heap_list_item_t *li)
        {
            heap_entry_t *obj = &li->entry;
            auto oid = (object_id){ .inode = obj->inode, .stripe = obj->stripe };
            // 端点 inode 内还需比较条带，保留恰好等于上下界的对象。
            if (oid < min_oid || max_oid < oid)
            {
                return;
            }
            uint64_t stable_version = 0;
            // 从最新版本向旧版本收集未稳定写，遇到首个稳定结果即停止。
            iterate_with_stable(obj, UINT64_MAX, [&](heap_entry_t* wr, bool stable)
            {
                if (stable)
                {
                    // 稳定删除只有带版本时才作为墓碑单独返回。
                    if (wr->type() == BS_HEAP_DELETE && wr->version != 0)
                    {
                        // Versioned tombstone: a deleted stable version, reported
                        // in a separate trailing section
                        // 墓碑暂存区按元素数扩容，起步 128 项，之后翻倍。
                        if (tombstone_size >= tombstone_alloc)
                        {
                            tombstone_alloc = (!tombstone_alloc ? 128 : tombstone_alloc*2);
                            tombstone = (obj_ver_id*)realloc_or_die(tombstone, sizeof(obj_ver_id) * tombstone_alloc);
                        }
                        // 保存原对象键和删除版本，稍后拼接到结果末尾。
                        tombstone[tombstone_size++] = (obj_ver_id){ .oid = oid, .version = wr->version };
                    }
                    else
                        // 普通稳定写保留版本，零版本删除则不会产生稳定数据项。
                        stable_version = wr->version;
                    // 每个对象只报告最新稳定状态，更旧的版本不再列出。
                    return false;
                }
                // 同一对象可有多个未稳定版本，按实际条目数独立扩容。
                if (unstable_size >= unstable_alloc)
                {
                    unstable_alloc = (!unstable_alloc ? 128 : unstable_alloc*2);
                    unstable = (obj_ver_id*)realloc_or_die(unstable, sizeof(obj_ver_id) * unstable_alloc);
                }
                // 收入当前未稳定版本并继续向下寻找该对象的稳定基线。
                unstable[unstable_size++] = (obj_ver_id){ .oid = oid, .version = wr->version };
                return true;
            });
            // 非零稳定数据版本才进入首段，墓碑和普通删除均不占这一段。
            if (stable_version)
            {
                // 按需要扩大最终数组，预留的富余容量也可用于拼接后两段。
                if (res_size >= res_alloc)
                {
                    res_alloc = (!res_alloc ? 128 : res_alloc*2);
                    res = (obj_ver_id*)realloc_or_die(res, sizeof(obj_ver_id) * res_alloc);
                }
                res[res_size++] = (obj_ver_id){ .oid = oid, .version = stable_version };
            }
        });
    }
    // 有附加版本时在稳定段之后一次拼接，避免三类结果相互穿插。
    if (unstable_size || tombstone_size)
    {
        // 现有容量不足才按三个分段的元素总数重新分配。
        if (res_size+unstable_size+tombstone_size > res_alloc)
        {
            res_alloc = res_size+unstable_size+tombstone_size;
            res = (obj_ver_id*)realloc_or_die(res, sizeof(obj_ver_id) * res_alloc);
        }
        // 未稳定段紧随稳定段，墓碑段起点还要加上未稳定版本数量。
        if (unstable_size > 0)
            memcpy(res + res_size, unstable, sizeof(obj_ver_id) * unstable_size);
        if (tombstone_size > 0)
            memcpy(res + res_size+unstable_size, tombstone, sizeof(obj_ver_id) * tombstone_size);
        // 数据已复制进最终数组，释放两份临时存储。
        free(unstable);
        free(tombstone);
    }
    // 将数组所有权和各段元素数交给列举请求，供其排序、截断或直接返回。
    *result_list = res;
    *stable_count = res_size;
    *unstable_count = unstable_size;
    *tombstone_count = tombstone_size;
    return 0;
}

// 查找可用数据块并返回数据区字节位置，真正占用要由 use_data 另行登记。
uint64_t blockstore_heap_t::find_free_data()
{
    uint64_t loc = data_alloc->find_free();
    // 仅对有效块号做单位换算，找不到空间时原样返回 UINT64_MAX。
    if (loc != UINT64_MAX)
    {
        loc = loc * dsk->data_block_size;
    }
    return loc;
}

// 把数据区字节位置换成块号，查询分配位供恢复冲突检查或启动 discard 使用。
bool blockstore_heap_t::is_data_used(uint64_t location)
{
    return data_alloc->get(location / dsk->data_block_size);
}

// 认领一个完整数据块，并按池配置将占用字节计入 inode 或池汇总。
void blockstore_heap_t::use_data(inode_t inode, uint64_t location)
{
    auto sh_it = pool_shard_settings.find(INODE_POOL(inode));
    // 禁用逐 inode 统计的池使用保留池号、卷内编号为零的汇总键。
    if (sh_it != pool_shard_settings.end() && sh_it->second.no_inode_stats)
        inode = INODE_WITH_POOL(INODE_POOL(inode), 0);
    // 先确认未被认领再置分配位，避免同一块被重复计入空间。
    assert(!data_alloc->get(location / dsk->data_block_size));
    data_alloc->set(location / dsk->data_block_size, true);
    // 即使只写入部分字节，物理分配和全局占用仍按整块累计。
    inode_space_stats[inode] += dsk->data_block_size;
    data_used_space += dsk->data_block_size;
}

// 归还已占用的数据块，按当前统计粒度扣减所属对象和全局空间。
void blockstore_heap_t::free_data(inode_t inode, uint64_t location)
{
    auto sh_it = pool_shard_settings.find(INODE_POOL(inode));
    // 释放与分配采用相同的池汇总键，否则无法抵消原来的计费。
    if (sh_it != pool_shard_settings.end() && sh_it->second.no_inode_stats)
        inode = INODE_WITH_POOL(INODE_POOL(inode), 0);
    // 只允许释放已登记的块，清除分配位后后续写可以重新选中它。
    assert(data_alloc->get(location / dsk->data_block_size));
    data_alloc->set(location / dsk->data_block_size, false);
    auto sp_it = inode_space_stats.find(inode);
    // 仅修改已存在的统计项，最后一块释放后移除零占用键。
    if (sp_it != inode_space_stats.end())
    {
        sp_it->second -= dsk->data_block_size;
        if (sp_it->second == 0)
            inode_space_stats.erase(sp_it);
    }
    // 全局占用独立于是否保留逐 inode 统计。
    data_used_space -= dsk->data_block_size;
}

// 为缓冲小写寻找连续空闲粒度，返回相对日志区起点的字节位置。
uint64_t blockstore_heap_t::find_free_buffer_area(uint64_t size)
{
    // 请求长度必须是位图粒度的整数倍，分配器接收的是粒度个数。
    assert(!(size % dsk->bitmap_granularity));
    uint32_t pos = buffer_alloc->find(size / dsk->bitmap_granularity);
    // 将分配器的 32 位无位置标记转换成写路径使用的 64 位失败值。
    if (pos == UINT32_MAX)
    {
        return UINT64_MAX;
    }
    return pos * dsk->bitmap_granularity;
}

// 恢复时检查缓冲分配的起点，零长度无需占用，非空范围在 use 时实际登记。
bool blockstore_heap_t::is_buffer_area_free(uint64_t location, uint64_t size)
{
    assert(!(location % dsk->bitmap_granularity));
    return !size || buffer_alloc->is_free(location / dsk->bitmap_granularity);
}

// 按字节位置和长度认领缓冲区，分配器内部按位图粒度管理。
void blockstore_heap_t::use_buffer_area(inode_t inode, uint64_t location, uint64_t size)
{
    // 只更新位图的空写不需要日志空间，也不增加缓冲使用量。
    if (!size)
    {
        return;
    }
    // 长度对齐后，把起点和占用长度都换成分配器使用的粒度单位。
    assert(!(size % dsk->bitmap_granularity));
    bool ok = buffer_alloc->use(location / dsk->bitmap_granularity, size / dsk->bitmap_granularity);
    // 登记必须成功，缓冲区总使用量仍以原始字节数累计。
    assert(ok);
    buffer_area_used_space += size;
}

// 按已登记的起始粒度释放整段缓冲分配，并扣减对应字节数。
void blockstore_heap_t::free_buffer_area(inode_t inode, uint64_t location, uint64_t size)
{
    assert(!(location % dsk->bitmap_granularity));
    // 分配器凭起点找到记录的范围，size 仅用于堆侧空间记账。
    buffer_alloc->free(location / dsk->bitmap_granularity);
    buffer_area_used_space -= size;
}

// 返回当前缓冲占用字节数，写入节流据此估算日志区剩余空间。
uint64_t blockstore_heap_t::get_buffer_area_used_space()
{
    return buffer_area_used_space;
}

// 将一个元数据块中的变长记录连续序列化，并写入恢复扫描可识别的空闲尾部。
void blockstore_heap_t::get_meta_block(uint32_t block_num, uint8_t *buffer)
{
    auto & inf = block_info.at(block_num);
    size_t pos = 0;
    // 按块表顺序复制全部仍在表内的记录，尚未执行块回收的垃圾也可能在内。
    for (auto li: inf.entries)
    {
        // 从 entry 起复制盘上长度，跳过仅在内存中使用的链指针和块号。
        memcpy(buffer+pos, &li->entry, li->entry.size);
        pos += li->entry.size;
    }
    // 所有记录必须容纳在调用者提供的单个元数据块缓冲中。
    assert(pos <= dsk->meta_block_size);
    // 至少剩两字节时填入包含空闲头自身在内的尾部总长度。
    if (pos <= dsk->meta_block_size-2)
    {
        *((uint16_t*)(buffer+pos)) = dsk->meta_block_size-pos;
        pos += 2;
    }
    // 长度字段之后还能放两字节时，再写入专用空闲类型标记。
    if (pos <= dsk->meta_block_size-2)
    {
        *((uint16_t*)(buffer+pos)) = BS_HEAP_FREE_SPACE;
        pos += 2;
    }
    // 剩余填充全部清零，避免把旧缓冲中的内容带回盘上。
    if (pos < dsk->meta_block_size)
    {
        memset(buffer+pos, 0, dsk->meta_block_size-pos);
    }
}

// 为初始化缓冲补写空闲区头，调用者负责准备其余填充字节。
void blockstore_heap_t::fill_block_empty_space(uint8_t *buffer, uint64_t pos)
{
    // 偏移超过一块时先找到目标块首地址，再换算为块内字节位置。
    if (pos > dsk->meta_block_size)
    {
        buffer += (pos / dsk->meta_block_size) * dsk->meta_block_size;
        pos = pos % dsk->meta_block_size;
    }
    // 可容纳长度字段时写入从当前位置到本块末尾的总字节数。
    if (pos <= dsk->meta_block_size-2)
    {
        *((uint16_t*)(buffer+pos)) = dsk->meta_block_size-pos;
        pos += 2;
    }
    // 仍有足够空间才写空闲标记，与 read_blocks 对短尾部的判定一致。
    if (pos <= dsk->meta_block_size-2)
    {
        *((uint16_t*)(buffer+pos)) = BS_HEAP_FREE_SPACE;
        pos += 2;
    }
}

uint32_t blockstore_heap_t::get_meta_block_used_space(uint32_t block_num)
{
    auto & inf = block_info.at(block_num);
    return inf.used_space - inf.garbage_space;
}

// 返回已分配数据块的总字节数，调用方按块大小换算剩余块数。
uint64_t blockstore_heap_t::get_data_used_space()
{
    return data_used_space;
}

// 以只读引用交出按 inode 或池汇总的物理数据占用，表仍由堆维护。
const std::map<uint64_t, uint64_t> & blockstore_heap_t::get_inode_space_stats()
{
    return inode_space_stats;
}

uint64_t blockstore_heap_t::get_meta_total_space()
{
    return (uint64_t)meta_block_count*dsk->meta_block_size;
}

uint64_t blockstore_heap_t::get_meta_used_space()
{
    return meta_used_space;
}

uint32_t blockstore_heap_t::get_meta_nearfull_blocks()
{
    return meta_nearfull_blocks;
}

// 返回当前排队的对象键数量，刷写方用它判断是否达到启动阈值。
uint32_t blockstore_heap_t::get_compact_queue_size()
{
    return compact_queue.size();
}

// 返回尚待归并或等待覆盖生效的记录计数，空间不足时据此判断是否值得等待。
uint32_t blockstore_heap_t::get_to_compact_count()
{
    return to_compact_count;
}

// 返回已生效覆盖项的累计数，等待压实的操作通过比较旧值检测进展。
uint64_t blockstore_heap_t::get_compacted_count()
{
    return compacted_count;
}

uint64_t blockstore_heap_t::get_live_entries()
{
    return live_entries-garbage_entries;
}

uint64_t blockstore_heap_t::get_live_memory()
{
    return live_memory-garbage_memory;
}

uint64_t blockstore_heap_t::get_garbage_entries()
{
    return garbage_entries;
}

uint64_t blockstore_heap_t::get_garbage_memory()
{
    return garbage_memory;
}

// 按本次物理修改序号登记在途槽，保存完成方式和同步后应施加的效果。
void blockstore_heap_t::push_inflight_lsn(uint64_t lsn, heap_entry_t *wr, uint64_t flags)
{
    // 队首序号加当前长度就是可以直接追加的下一个 LSN。
    uint64_t next_inf = first_inflight_lsn + inflight_lsn.size();
    // 可压实项和即将覆盖历史的项都可能带来空间回收，先纳入待处理计数。
    if (flags & (HEAP_INFLIGHT_COMPACTABLE|HEAP_INFLIGHT_OVERWRITE))
    {
        to_compact_count++;
    }
    // 顺序发号时只需在队尾追加记录指针和状态位。
    if (lsn == next_inf)
    {
        inflight_lsn.push_back((heap_inflight_lsn_t){ .flags = flags, .wr = wr });
    }
    else
    {
        // 若指定序号越过现有队尾，用已完成的空槽填补间隔。
        if (lsn > next_inf)
        {
            inflight_lsn.resize(lsn-first_inflight_lsn+1, (heap_inflight_lsn_t){ .flags = HEAP_INFLIGHT_DONE });
        }
        // 用相对队首的下标写入真实状态，替换该位置原有的占位值。
        inflight_lsn[lsn-first_inflight_lsn] = (heap_inflight_lsn_t){ .flags = flags, .wr = wr };
    }
}

// 写完成后只推进无缺口的序号前缀，是否立即应用回收效果由同步配置决定。
void blockstore_heap_t::mark_completed_lsns(uint64_t mod_lsn)
{
    // 元数据和日志同步都禁用时，完成前缀可直接触发覆盖、压实排队与节点回收。
    if (dsk->disable_meta_fsync && dsk->disable_journal_fsync)
    {
        // Apply effects immediately if metadata doesn't need fsyncing
        // 只从队首依次消费，后面先完成的记录不能越过前面的缺口。
        while (inflight_lsn.size())
        {
            auto & first = inflight_lsn.front();
            // 首项尚未完成时保留整个剩余队列，等待其完成通知。
            if (!(first.flags & HEAP_INFLIGHT_DONE))
            {
                break;
            }
            // 前移完成线并应用当前槽的效果，随后弹出该槽、更新下标基准。
            completed_lsn++;
            apply_inflight(first);
            inflight_lsn.pop_front();
            first_inflight_lsn++;
        }
    }
    // 需要同步时，只有此次补上的序号紧接完成线才可能扩大连续前缀。
    else if (mod_lsn == completed_lsn+1)
    {
        // Only advance completed_lsn
        assert(inflight_lsn.size() > mod_lsn-first_inflight_lsn);
        // 连同此前乱序完成的相邻槽一起推进，但保留队列供同步完成后应用。
        for (auto it = inflight_lsn.begin()+(mod_lsn-first_inflight_lsn); it != inflight_lsn.end() && (it->flags & HEAP_INFLIGHT_DONE); it++)
        {
            completed_lsn++;
        }
    }
}

// 接收外层同步完成时确认的 LSN 上界，按序兑现该前缀内的在途效果。
void blockstore_heap_t::mark_lsn_fsynced(uint64_t lsn)
{
    // 两类同步都禁用时已在写完成路径兑现效果，不应再走这里。
    assert(!dsk->disable_meta_fsync || !dsk->disable_journal_fsync);
    // 重复或较晚返回的旧同步通知不能让已同步线倒退。
    if (lsn > fsynced_lsn)
    {
        // 同步只能确认提交同步前已经连续完成的写。
        assert(lsn <= completed_lsn);
        // 逐项应用直到包含目标序号，保留同步期间新增的更高序号。
        while (lsn >= first_inflight_lsn)
        {
            assert(inflight_lsn.size() > 0);
            // 在移除队首引用之前执行覆盖回收、压实排队或最终摘链。
            apply_inflight(inflight_lsn.front());
            inflight_lsn.pop_front();
            first_inflight_lsn++;
        }
        // 全部前缀效果处理完才发布新的同步上界。
        fsynced_lsn = lsn;
    }
}

// 对已经可以生效的一项在途修改执行相应的版本与资源变更。
void blockstore_heap_t::apply_inflight(heap_inflight_lsn_t & inflight)
{
    auto wr = inflight.wr;
    // 稳定覆盖使旧历史失效，仍有读者时实际归还数据会推迟到最后解锁。
    if (inflight.flags & HEAP_INFLIGHT_OVERWRITE)
    {
        // Mark previous entries as garbage, sequentially
        // 从覆盖项下方向旧版本标记垃圾，覆盖项自身仍作为有效记录保留。
        mark_garbage_up_to(wr);
        // 覆盖已经生效，减少待处理量并让等待压实的请求观察到进展。
        to_compact_count--;
        compacted_count++;
    }
    // 稳定小写或控制项到达可合并阶段，按对象键交给刷写协程重新选链。
    else if (inflight.flags & HEAP_INFLIGHT_COMPACTABLE)
    {
        // Add to the compaction queue
        compact_queue.push_back((object_id){ .inode = wr->inode, .stripe = wr->stripe });
    }
    // 虚拟回收序号生效时，移出块表的旧节点才可从内存版本链释放。
    else if (inflight.flags & HEAP_INFLIGHT_GC)
    {
        // Remove entry
        auto li = list_item(wr);
        // 待释放节点已是链头时，它只能是没有旧邻居的稳定删除标记。
        if (!li->next)
        {
            // The last freed entry must be a deletion
            assert(!li->prev);
            assert((li->entry.entry_type & ~BS_HEAP_GARBAGE) == (BS_HEAP_DELETE|BS_HEAP_STABLE));
        }
        // 最后一个旧邻居即将消失时，紧邻的零版本删除也不必再遮挡历史。
        else if (!li->prev && li->next->entry.entry_type == (BS_HEAP_DELETE|BS_HEAP_STABLE) &&
            li->next->entry.version == 0)
        {
            // Free versionless BS_HEAP_DELETE markers when all previous entries are also
            // freed. A versioned tombstone is never garbage-collected this way: it's the
            // only record that the object was deleted and must survive as a chain head
            // 先将删除记录计入其所在块的垃圾，等该块以后回收再真正摘除。
            mark_garbage(li->next->block_num, &li->next->entry, UINT32_MAX, UINT32_MAX);
        }
        // 本次虚拟序号对应的节点已可解除索引引用并释放。
        unlink_list_item(li);
    }
}

// 从双向版本链摘除节点，必要时换头或删除条带键，最后归还节点内存。
void blockstore_heap_t::unlink_list_item(heap_list_item_t *li)
{
    // 先保存旧侧和新侧邻居，后面要让它们绕过当前节点互相连接。
    auto prev = li->prev;
    auto next = li->next;
    // 存在较旧节点时，让它的向新指针越过即将删除的节点。
    if (prev)
    {
        prev->next = next;
    }
    // 没有较新邻居说明当前项就是索引中的链头，必须同时维护条带入口。
    if (!next)
    {
        auto wr = &li->entry;
        // 根据当前分片参数重新定位对象所属的 PG 和 inode。
        auto & pg_idx = block_index[get_pg_id(wr->inode, wr->stripe)];
        auto & inode_idx = pg_idx[wr->inode];
        heap_inode_map_t::iterator li_it;
        heap_list_item_t *old_li = NULL;
        // 取得现有链头及哈希集合中的位置，供删除或换头使用。
        inode_map_get(inode_idx, li_it, old_li, wr->stripe);
        // 没有旧版本就删除整个条带键，否则让最近的幸存旧版本接任链头。
        if (!prev)
            inode_map_erase(pg_idx, inode_idx, li_it, old_li);
        else
            inode_map_replace(inode_idx, li_it, prev);
    }
    else
    {
        // 删除中间或最旧节点时只需修复较新邻居的向旧指针。
        next->prev = prev;
    }
    // 只有此前纳入垃圾统计的节点才扣减垃圾数和对应内存。
    if (li->entry.is_garbage())
    {
        garbage_entries--;
        garbage_memory -= list_item_overhead(li->entry.size);
    }
    // 所有摘链路径都要扣减总分配量，在最后一次读取长度后释放节点。
    live_entries--;
    live_memory -= list_item_overhead(li->entry.size);
    free(li);
}

// 判断某一写是否已完成，允许查询连续完成线之外已经乱序完成的单项。
bool blockstore_heap_t::is_lsn_completed(uint64_t lsn)
{
    // 连续完成线以内的记录可能早已出队，无须再访问在途数组。
    if (lsn <= completed_lsn)
        return true;
    // 更高序号必须仍在队列范围内，读取该槽的完成位即可。
    assert(lsn-first_inflight_lsn < inflight_lsn.size());
    auto it = inflight_lsn.begin() + (lsn-first_inflight_lsn);
    return (it->flags & HEAP_INFLIGHT_DONE);
}

// 返回没有未完成缺口的最大序号，外层提交同步前用它保存本轮确认上界。
uint64_t blockstore_heap_t::get_completed_lsn()
{
    return completed_lsn;
}

// 两类同步都禁用时以连续完成线代替同步线，否则返回已确认的同步前缀。
uint64_t blockstore_heap_t::get_fsynced_lsn()
{
    return dsk->disable_meta_fsync && dsk->disable_journal_fsync ? completed_lsn : fsynced_lsn;
}

// 切换指定池的空间统计粒度，只对配置发生变化的池重新扫描版本链。
void blockstore_heap_t::set_no_inode_stats(const std::vector<uint64_t> & pool_ids)
{
    // 把旧的禁用标志移到第二位，最低位留给本轮配置。
    for (auto & ps: pool_shard_settings)
    {
        ps.second.no_inode_stats *= 2;
    }
    // 本轮要求按池汇总的池在最低位置位，新出现的池也会建立设置。
    for (auto pool_id: pool_ids)
    {
        pool_shard_settings[pool_id].no_inode_stats |= 1;
    }
    for (auto & ps: pool_shard_settings)
    {
        // Recalculate if changed
        // 二进制 10 表示恢复逐 inode 统计，01 表示改用池汇总，另外两种无需重算。
        if (ps.second.no_inode_stats == 2 || ps.second.no_inode_stats == 1)
            recalc_inode_space_stats(ps.first, ps.second.no_inode_stats == 2);
        // 完成转换后只保留新配置，供以后分配与释放查询。
        ps.second.no_inode_stats &= 1;
    }
}

// 清理目标池的旧统计，按当前仍持有的物理数据块重建逐 inode 或汇总字节数。
void blockstore_heap_t::recalc_inode_space_stats(uint64_t pool_id, bool per_inode)
{
    auto & ps = pool_shard_settings.at(pool_id);
    // 用本池和下一池的起始键界定旧统计范围，其他池的计数保持不变。
    auto sp_begin = inode_space_stats.lower_bound((pool_id << (64-POOL_ID_BITS)));
    auto sp_end = inode_space_stats.lower_bound(((pool_id+1) << (64-POOL_ID_BITS)));
    inode_space_stats.erase(sp_begin, sp_end);
    uint32_t pg_count = ps.pg_count;
    // 已分片时扫描 PG 1 到总数，未分片时只检查内部 PG 0。
    for (uint32_t pg_num = pg_count ? 1 : 0; pg_num <= pg_count; pg_num++)
    {
        auto & pg_idx = block_index[(pool_id << (64-POOL_ID_BITS)) | pg_num];
        // 逐个 inode 选择原键或本池汇总键，再展开所属条带。
        for (auto & ip: pg_idx)
        {
            uint64_t space_id = per_inode ? ip.first : (pool_id << (64-POOL_ID_BITS));
            inode_map_iterate(ip.second, [&](heap_list_item_t *li)
            {
                // 每个对象独立记录最近遇到的大块号，避免共享块的连续意图重复计费。
                uint32_t used_big = UINT32_MAX;
                // 追溯到垃圾链段为止，只统计尚未释放的数据引用。
                for (auto wr = &li->entry; wr && !wr->is_garbage(); wr = prev(wr))
                {
                    // 只有大写或大意图引用了不同于上次的大块时才增加整块占用。
                    if ((wr->type() == BS_HEAP_BIG_WRITE || wr->type() == BS_HEAP_BIG_INTENT) &&
                        wr->big().block_num != used_big)
                    {
                        inode_space_stats[space_id] += dsk->data_block_size;
                        used_big = wr->big().block_num;
                    }
                }
            });
        }
    }
}

// sizeof(robin_hood_map) is 56 bytes which is quite a bit of overhead for us if an inode has, say, only 1 object.
// small-size-optimized inode_maps utilize the fact that malloc returns 16-byte aligned pointers on 64-bit systems
// and allow to reduce memory usage when some inodes on the OSD have a very low number of objects. 4 lower bits
// of map pointers are used to store the type of the "map":
// - 4 lower bits equal to 0 mean that the stored void* is a robin_hood_map*.
// - 4 lower bits equal to 1 mean that the stored void* is a single heap_list_item_t*.
// - 4 lower bits equal to 2-15 mean that the stored void* is an array of heap_list_item_t** of that size (some of them possibly zero).
// This is some really crazy shit but it seems to work well :)
// At the same time it has almost zero overhead and works just as fast for fat inodes.

// 根据指针低四位选择查找方式，返回指定条带的链头，哈希路径还保留迭代器。
void inode_map_get(void *inode_idx, heap_inode_map_t::iterator & li_it, heap_list_item_t* & li, uint64_t stripe)
{
    // 低位为零标识哈希集合，为一标识单节点，其余值表示短数组容量。
    size_t map_n = ((size_t)inode_idx & IMAP_MALLOC_LOW_BITS);
    // 哈希和相等判断只读条带字段，可以用查询值构造临时查找键。
    if (!map_n)
    {
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Warray-bounds"
        li_it = ((heap_inode_map_t*)inode_idx)->find(list_item_key(&stripe));
#pragma GCC diagnostic pop
        // 查到集合末端时明确返回空指针，命中则解出实际链头。
        li = li_it != ((heap_inode_map_t*)inode_idx)->end() ? *li_it : NULL;
    }
    // 单节点索引没有独立容器，清掉标签后直接比较唯一条带。
    else if (map_n == 1)
    {
        heap_list_item_t *single = (heap_list_item_t*)((size_t)inode_idx & ~IMAP_MALLOC_LOW_BITS);
        li = single->entry.stripe == stripe ? single : NULL;
    }
    else
    {
        // 清除容量标签后才能将地址作为指针数组访问。
        heap_list_item_t **lis = (heap_list_item_t**)((size_t)inode_idx & ~IMAP_MALLOC_LOW_BITS);
        // 数组可有空槽，未命中时保留调用者预先设置的空输出。
        for (size_t i = 0; i < map_n; i++)
        {
            // 仅比较有效槽中的条带键，命中一个链头即可停止。
            if (lis[i] && lis[i]->entry.stripe == stripe)
            {
                li = lis[i];
                break;
            }
        }
    }
}

// 销毁 inode 的索引存储，不释放它引用的任何版本链节点。
void inode_map_free(void* inode_idx)
{
    size_t n = ((size_t)inode_idx & IMAP_MALLOC_LOW_BITS);
    // 低位为零时地址就是用 new 创建的哈希集合。
    if (!n)
    {
        delete (heap_inode_map_t*)inode_idx;
    }
    // 短数组要先清标签再释放，单节点形式没有额外分配。
    else if (n > 1)
    {
        free((heap_list_item_t**)((size_t)inode_idx & ~IMAP_MALLOC_LOW_BITS));
    }
}

// 对已有索引检查是否为哈希集合，重分片据此决定能否在 inode 内暂停。
bool inode_map_is_big(void* & inode_idx)
{
    return !((size_t)inode_idx & IMAP_MALLOC_LOW_BITS);
}

// 屏蔽三种索引存储形式，向调用者逐个交付实际存在的条带链头。
void inode_map_iterate(void* & inode_idx, std::function<void(heap_list_item_t*)> cb)
{
    size_t n = ((size_t)inode_idx & IMAP_MALLOC_LOW_BITS);
    // 大索引直接遍历哈希集合中的节点指针。
    if (!n)
    {
        for (auto li: *((heap_inode_map_t*)inode_idx))
        {
            cb(li);
        }
    }
    // 只有一个条带时去掉标签后调用一次回调。
    else if (n == 1)
    {
        cb((heap_list_item_t*)((size_t)inode_idx & ~IMAP_MALLOC_LOW_BITS));
    }
    else
    {
        // 短数组的标签记录容量，不能据此假设每个槽都有对象。
        heap_list_item_t **lis = (heap_list_item_t**)((size_t)inode_idx & ~IMAP_MALLOC_LOW_BITS);
        for (size_t i = 0; i < n; i++)
        {
            // 跳过扩容预留或删除后留下的空槽。
            if (lis[i])
            {
                cb(lis[i]);
            }
        }
    }
}

// 给 inode 加入新的条带链头，按对象数量从单指针扩展到短数组和哈希集合。
void inode_map_put(void* & inode_idx, heap_list_item_t* li)
{
    // 首个条带直接复用节点地址，避免为单对象 inode 分配独立容器。
    if (!inode_idx)
    {
        // Insert a single item
        // 地址低四位必须全零，才能用最低位置一而不损失真实地址。
        assert(!((size_t)li & IMAP_MALLOC_LOW_BITS));
        inode_idx = (void*)(1 | (size_t)li);
        return;
    }
    // 已有索引先解出其表示形式或数组容量。
    size_t map_n = ((size_t)inode_idx & IMAP_MALLOC_LOW_BITS);
    // 大索引直接按条带键插入新链头，由哈希集合负责扩容。
    if (!map_n)
    {
        ((heap_inode_map_t*)inode_idx)->insert(li);
    }
    // 第二个条带出现时，原来的单节点表示升级为双槽数组。
    else if (map_n == 1)
    {
        // Convert to list
        // 解出原链头并分配两项指针空间，节点本身无需搬动。
        heap_list_item_t *single = (heap_list_item_t*)((size_t)inode_idx & ~IMAP_MALLOC_LOW_BITS);
        heap_list_item_t **lis = (heap_list_item_t**)malloc_or_die(sizeof(heap_list_item_t *) * 2);
        assert(!((size_t)lis & IMAP_MALLOC_LOW_BITS));
        // 保存原链头和新链头，再用容量 2 标记数组地址。
        lis[0] = single;
        lis[1] = li;
        inode_idx = (void*)(2 | (size_t)lis);
    }
    else
    {
        heap_list_item_t **lis = (heap_list_item_t**)((size_t)inode_idx & ~IMAP_MALLOC_LOW_BITS);
        // 扩容前先遍历已有容量，优先复用删除或上次扩容留下的空槽。
        for (size_t i = 0; i < map_n; i++)
        {
            // 找到空槽即可加入新条带，原索引地址和容量保持不变。
            if (!lis[i])
            {
                // Add into a free slot
                lis[i] = li;
                return;
            }
        }
        // 十五个槽均已用满，新增第十六个条带时低四位无法再编码容量。
        if (map_n == IMAP_MAX_LOW-1)
        {
            // Convert to map
            // 创建低位为零的哈希集合，直接以无标签指针表示大索引。
            auto imap = new heap_inode_map_t;
            assert(!((size_t)imap & IMAP_MALLOC_LOW_BITS));
            // 逐个迁入原数组的全部链头，此分支进入时不存在空槽。
            for (size_t i = 0; i < map_n; i++)
            {
                imap->insert(lis[i]);
            }
            // 加入新条带后发布集合地址，随后只释放旧指针数组。
            imap->insert(li);
            inode_idx = (void*)imap;
            free(lis);
        }
        else
        {
            // Enlarge list
            // 短数组通常按两倍扩容，达到标签上限时容量封顶为十五。
            size_t next_n = map_n*2;
            if (next_n >= IMAP_MAX_LOW)
                next_n = IMAP_MAX_LOW-1;
            // 新数组仍须满足低四位可用于编码容量的对齐条件。
            heap_list_item_t **new_lis = (heap_list_item_t**)malloc_or_die(sizeof(heap_list_item_t *) * next_n);
            assert(!((size_t)new_lis & IMAP_MALLOC_LOW_BITS));
            size_t i = 0;
            // 原有槽全部占用，先顺序复制，再把新增条带接到末尾。
            for (; i < map_n; i++)
                new_lis[i] = lis[i];
            new_lis[i++] = li;
            // 把剩余槽初始化为空，后续查找和遍历才能安全跳过。
            for (; i < next_n; i++)
                new_lis[i] = 0;
            // 释放旧数组后把新容量编码到新地址低位。
            free(lis);
            inode_idx = (void*)(next_n | (size_t)new_lis);
        }
    }
}

// 同一条带插入更新版本或删除旧链头时，原位替换索引指向的节点。
void inode_map_replace(void* & inode_idx, const heap_inode_map_t::iterator & li_it, heap_list_item_t* new_li)
{
    size_t map_n = ((size_t)inode_idx & IMAP_MALLOC_LOW_BITS);
    // 哈希键只取条带号，新旧链头同键，因此可沿用查找时的集合位置。
    if (!map_n)
    {
        *li_it = new_li;
    }
    // 单节点形式把新地址重新标为一，旧节点仍由版本链生命周期管理。
    else if (map_n == 1)
    {
        assert(!((size_t)new_li & IMAP_MALLOC_LOW_BITS));
        inode_idx = (void*)((size_t)new_li | 1);
    }
    else
    {
        // 短数组没有可复用的哈希迭代器，需要按条带号找出原槽。
        heap_list_item_t **lis = (heap_list_item_t**)((size_t)inode_idx & ~IMAP_MALLOC_LOW_BITS);
        for (size_t i = 0; i < map_n; i++)
        {
            // 只替换匹配的非空槽，其余条带和数组容量均不变化。
            if (lis[i] && lis[i]->entry.stripe == new_li->entry.stripe)
            {
                lis[i] = new_li;
                break;
            }
        }
    }
}

// 一个条带的版本链已空，移除其索引并按剩余条带数量缩小存储形式。
void inode_map_erase(robin_hood::unordered_flat_map<inode_t, void*, i64hash_t> & pg_idx, void* & inode_idx,
    const heap_inode_map_t::iterator & li_it, heap_list_item_t* li)
{
    size_t map_n = ((size_t)inode_idx & IMAP_MALLOC_LOW_BITS);
    // 哈希集合使用查找得到的迭代器删除目标条带。
    if (!map_n)
    {
        auto imap = ((heap_inode_map_t*)inode_idx);
        imap->erase(li_it);
        // 正常大索引在删除一个条带后仍应保留多个对象。
        assert(imap->size() > 1);
        // 剩余数量降到十五及以下时，可以重新用指针低位编码短数组容量。
        if (imap->size() < IMAP_MAX_LOW)
        {
            // Convert to list
            // 按幸存条带数精确分配指针数组，并检查地址对齐。
            heap_list_item_t **lis = (heap_list_item_t**)malloc_or_die(sizeof(heap_list_item_t *) * imap->size());
            assert(!((size_t)lis & IMAP_MALLOC_LOW_BITS));
            size_t i = 0;
            // 将剩余链头逐项转入短数组，版本数据不复制。
            for (heap_list_item_t *li: *imap)
            {
                lis[i++] = li;
            }
            // 用集合当前大小标记数组地址，再销毁不再需要的集合。
            inode_idx = (void*)(imap->size() | (size_t)lis);
            delete imap;
        }
    }
    // 单节点形式删除的是最后一个条带，直接从 PG 表移除整个 inode。
    else if (map_n == 1)
    {
        // Erase
        pg_idx.erase(li->entry.inode);
    }
    else
    {
        // 短数组需要同时清除目标槽并统计其余实际占用数。
        heap_list_item_t **lis = (heap_list_item_t**)((size_t)inode_idx & ~IMAP_MALLOC_LOW_BITS);
        size_t filled = 0;
        // 扫描全部容量，删除位置之前和之后的幸存项都要计入缩容判断。
        for (size_t i = 0; i < map_n; i++)
        {
            if (lis[i])
            {
                // 匹配条带置空，其他非空槽才累计到剩余条带数。
                if (lis[i]->entry.stripe == li->entry.stripe)
                    lis[i] = NULL;
                else
                    filled++;
            }
        }
        // 只有占用降至容量一半或以下才缩容，否则保留空槽供下一次插入。
        if (filled <= map_n/2)
        {
            // 数组表示不应直接删到零，最后一个条带应由单节点分支移除。
            assert(filled > 0);
            // 只剩一个条带时恢复直接编码链头地址的紧凑表示。
            if (filled == 1)
            {
                // Convert to a single entry
                heap_list_item_t *single = NULL;
                // 数组可能有多个空槽，先找出唯一幸存节点再释放数组。
                for (size_t i = 0; i < map_n; i++)
                {
                    if (lis[i])
                    {
                        single = lis[i];
                        break;
                    }
                }
                // 收回数组并检查幸存节点对齐，再把单节点标签写入低位。
                free(lis);
                assert(!((size_t)single & IMAP_MALLOC_LOW_BITS));
                inode_idx = (void*)(1 | (size_t)single);
            }
            else
            {
                // Convert to a smaller list
                // 仍有多个条带时按实际占用量创建更短的指针数组。
                heap_list_item_t **new_lis = (heap_list_item_t**)malloc_or_die(sizeof(heap_list_item_t**) * filled);
                assert(!((size_t)new_lis & IMAP_MALLOC_LOW_BITS));
                size_t j = 0;
                // 跳过所有空槽，连续复制剩余链头以消除旧数组中的间隙。
                for (size_t i = 0; i < map_n; i++)
                {
                    if (lis[i])
                        new_lis[j++] = lis[i];
                }
                // 核对迁移数量后释放旧数组，用幸存项数标记新容量。
                assert(j == filled);
                free(lis);
                inode_idx = (void*)(filled | (size_t)new_lis);
            }
        }
    }
}
