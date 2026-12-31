// Metadata storage version 3 ("lsm heap")
// Copyright (c) Vitaliy Filippov, 2025+
// License: VNPL-1.1 (see README.md for details)

#pragma once

#include <map>
#include <unordered_map>
#include <set>
#include <deque>
#include <vector>

#include "../client/object_id.h"
#include "../util/robin_hood.h"
#include "blockstore_disk.h"
#include "multilist.h"

// 同一存储池共用对象分片规则和数据空间统计粒度。
struct pool_shard_settings_t
{
    // 非零时按 PG 数取模，零表示对象暂归该池的第 0 分片。
    uint32_t pg_count;
    // 先用对象的字节位置除以这个条带跨度，再计算所属 PG。
    uint32_t pg_stripe_size;
    // 常态为 1 时全池合并记账，切换配置时临时用高一位保存旧值。
    uint32_t no_inode_stats;
};

// 低三位区分记录布局及操作，稳定和垃圾标记另占高位。
#define BS_HEAP_TYPE 0x07
// 大写直接记录数据区块号和整块位图。
#define BS_HEAP_BIG_WRITE 1
// 缓冲小写另存日志区位置，读取时覆盖基础块的对应范围。
#define BS_HEAP_SMALL_WRITE 2
// 原地小写意图沿旧链寻找承载数据的基础块。
#define BS_HEAP_INTENT_WRITE 3
// 大意图同时保存数据块号和重启后可能需要复核的写入范围。
#define BS_HEAP_BIG_INTENT 4
// 删除记录以版本零表示清除对象，非零版本表示需要保留的墓碑。
#define BS_HEAP_DELETE 5
// 提交记录使链中不高于指定版本的有效写进入稳定状态。
#define BS_HEAP_COMMIT 6
// 回滚记录遮住旧链中超过目标版本的未稳定写。
#define BS_HEAP_ROLLBACK 7
// 版本稳定性用于判断覆盖和压缩资格，设备同步进度另由 LSN 跟踪。
#define BS_HEAP_STABLE 0x40
// 已失效记录可暂留块内，重新加载时先清除此位再按对象链判定。
#define BS_HEAP_GARBAGE 0x80

// 记录访问器借助所属堆的设备参数解释变长尾部。
class blockstore_heap_t;

// 缓冲小写和原地小意图共享这一固定前缀。
struct heap_small_write_t;
// 普通大写在公共头后直接保存数据块号。
struct heap_big_write_t;
// 大意图在块号之后还要描述本次修改的字节范围。
struct heap_big_intent_t;

// 元数据块中的每条变长记录都从这个无填充公共头开始。
struct __attribute__((__packed__)) heap_entry_t
{
    // 整条记录的字节数含位图和校验尾部，扫描器据此定位下一项。
    uint16_t size;
    // 将操作类型与稳定、垃圾状态合存，解析布局时只取类型位。
    uint16_t entry_type;
    // 覆盖整条元数据记录的校验值，计算时临时把本字段置零。
    uint32_t checksum;
    // 对象链按此序号排序，压缩结果可复用被合并记录的序号。
    uint64_t lsn;
    // 高位携带池号，与条带位置一起确定对象身份。
    uint64_t inode;
    // 对象在 inode 内的条带位置参与 PG 映射和链头查找。
    uint64_t stripe;
    // 写记录保存对象版本，提交和回滚记录保存作用到的版本边界。
    uint64_t version;

    // uint8_t[] external_bitmap
    // uint8_t[] internal_bitmap
    // uint32_t[] checksums

    // 去掉状态位，使同一布局的稳定写和未稳定写走同一解析路径。
    inline uint8_t type() const { return (entry_type & BS_HEAP_TYPE); }
    // 调用者确认是小写或小意图后，直接访问头后的范围字段。
    inline heap_small_write_t& small() { return *(heap_small_write_t*)this; }
    // 大写与大意图的块号位置相同，可共用这一视图读取块号。
    inline heap_big_write_t& big() { return *(heap_big_write_t*)this; }
    // 只有大意图布局才在块号后提供本次写入的偏移和长度。
    inline heap_big_intent_t& big_intent() { return *(heap_big_intent_t*)this; }
    // 判断记录是否已被标为可从元数据块清除。
    bool is_garbage() const;
    // 只置失效位，空间记账和从对象链摘除由堆分别执行。
    void set_garbage();
    // 只有稳定的大写、大意图或删除才能截断对更旧记录的依赖。
    bool is_overwrite() const;
    // 稳定的非覆盖写以及提交、回滚标记需要后续合并。
    bool is_compactable() const;
    // 序号较小者更旧，同序号的非覆盖项位于压缩覆盖项的旧侧。
    bool is_before(const heap_entry_t *other) const;
    // 按操作布局与设备校验参数重算应有字节数，供加载时核对。
    uint32_t get_size(blockstore_heap_t *heap);
    // 返回写记录固定部分之后的外部位图，无位图的控制记录返回空指针。
    uint8_t *get_ext_bitmap(blockstore_heap_t *heap);
    // 仅大写和大意图有第二份位图，用来标识数据块内的有效区域。
    uint8_t *get_int_bitmap(blockstore_heap_t *heap);
    // 定位分块校验数组，未启用分块校验或小写长度为零时返回空指针。
    uint8_t *get_checksums(blockstore_heap_t *heap);
    // 单次写校验使用位图后的槽位，关闭分块校验时零长度小写也预留该槽。
    uint32_t *get_checksum(blockstore_heap_t *heap);
    // 将大写或大意图的块号换算为相对数据区起点的字节偏移。
    uint64_t big_location(blockstore_heap_t *heap);
    // 要求传入按数据块对齐的字节位置，再压缩存为块号。
    void set_big_location(blockstore_heap_t *heap, uint64_t location);
    // 从所属堆取得设备配置后计算记录自身的校验值。
    uint32_t calc_checksum(blockstore_heap_t *heap);
    // 按设备配置选用截断的 XXH3 或 CRC32C，返回前还原原校验字段。
    uint32_t calc_checksum(blockstore_disk_t *dsk);
};

// 小写只描述一个局部范围，尾部跟外部位图及对应的数据校验信息。
struct __attribute__((__packed__)) heap_small_write_t
{
    // 公共头位于首地址，扫描器可先判明小写还是原地意图。
    heap_entry_t hdr;

    // 缓冲小写在日志区内的相对字节位置，原地意图复核另从基础块定位。
    uint64_t location;
    // 本次修改在对象数据块内的起始字节，须按位图粒度对齐。
    uint32_t offset;
    // 修改的字节数，零长度可只推进版本且无需分配缓冲区。
    uint32_t len;

    // Also includes 1 bitmap and 1 checksum after the bitmap if block checksums are disabled
};

// 大写以完整数据块为基础，尾部两份位图描述外部状态和实际有效范围。
struct __attribute__((__packed__)) heap_big_write_t
{
    // 公共头中的稳定位决定该大写能否使旧链失效。
    heap_entry_t hdr;

    // 数据区从零开始的物理块号，加载时按设备块数检查上界。
    uint32_t block_num;
};

// 大意图既能指向重定向的新块，也能沿用原块记录一次局部更新。
struct __attribute__((__packed__)) heap_big_intent_t
{
    // 恢复时将头部 LSN 与超级块完成边界比较，判定是否需要复读数据。
    heap_entry_t hdr;

    // 与普通大写共用块号位置，直接指出意图对应的数据块。
    uint32_t block_num;
    // 复核读取从数据块基址加上此块内字节偏移开始。
    uint32_t offset;
    // 本次意图覆盖的字节数，零长度不产生复核读。
    uint32_t len;

    // Also includes 2 bitmaps and 1 checksums if block checksums are disabled
};

// 一个内存节点同时属于对象版本链和某个元数据块的记录数组。
struct __attribute__((__packed__)) heap_list_item_t
{
    // 指向同一对象更旧的节点，读取和压缩沿此方向追溯。
    heap_list_item_t *prev;
    // 指向更新的节点，空指针表示当前节点是索引中的链头。
    heap_list_item_t *next;
    // 所属元数据块的零基编号，不计超级块，也不同于数据块号。
    uint32_t block_num;
    // 从此处起复制或序列化整条盘上记录，额外尾部随节点一起分配。
    heap_entry_t entry;
};

// 读和压缩按对象持有引用，使覆盖写可以先挂链、稍后再回收旧数据。
struct heap_object_mvcc_t
{
    // 成功锁读才递增，最后一个持有者退出时才可执行延期回收。
    uint32_t readers = 0;
    // 保存等待生效的最高 LSN 覆盖项，回收范围从它的前一项开始。
    heap_entry_t *garbage_entry = NULL;
};

// 每个元数据块独立记录空间、待写序号范围和下一次序列化的节点。
struct heap_block_info_t
{
    // 两个字节计数一起描述块内现有记录和其中可回收的部分。
    struct __attribute__((__packed__))
    {
        // 当前块记录数组的总字节数，包含尚未清出的垃圾。
        uint32_t used_space = 0;
        // 已标记失效的字节数，选块时从总占用中扣除。
        uint32_t garbage_space = 0;
    };
    // 本批修改占用的连续 LSN 闭区间，起点为零表示没有待结算的修改。
    uint64_t mod_lsn = 0, mod_lsn_to = 0; // only 1 block write of LSN sequence is allowed at a moment
    // 块写开始后禁止再次改写该块，完成时清除此位并重算分配档位。
    bool is_writing = false;
    // 按数组次序拼出块内容，清垃圾只先移走指针，节点仍可由在途队列持有。
    std::vector<heap_list_item_t*> entries;
};

// 每个在途序号保留完成条件以及按序生效时要执行的动作。
struct heap_inflight_lsn_t
{
    // DONE 表示写已完成，EXPLICIT 要求请求单独确认，其余位决定回收或压缩。
    uint64_t flags;
    // 指向动作所需的记录，清垃圾时由该队列继续持有已移出块数组的节点。
    heap_entry_t *wr;
};

// 压缩扫描把可合并边界、基础块和删除决策一起交给刷写流程。
struct heap_compact_t
{
    // 前者为压缩结果复用的序号，零表示暂无可提交边界，后者取自有效写版本。
    uint64_t compact_lsn, compact_version;
    // 接收局部写的基础大写或大意图，未找到可用基础块时为空。
    heap_entry_t *clean_wr;
    // 有有效压缩边界时据此选择生成无版本删除标记还是合并数据。
    bool do_delete;
};

// 跨批保存重分片的旧索引、新索引和暂停位置。
struct heap_reshard_state_t;

// 同一 inode 内只需按 stripe 散列链头，查找键也只提供这个字段。
struct heap_li_hash
{
    // 节点地址随链头替换而改变，散列值只依赖对象条带位置。
    size_t operator()(const heap_list_item_t* li) const noexcept
    {
        // 直接散列条带值，使临时查询键和实际节点落入相同探测序列。
        return robin_hood::hash_int(li->entry.stripe);
    }
};

// 外层索引已限定 inode，内层据条带位置判断是否为同一对象。
struct heap_li_equal
{
    // 比较时允许其中一侧是由条带字段构造的查找键。
    constexpr bool operator()(const heap_list_item_t* a, const heap_list_item_t* b) const noexcept
    {
        // 同一条带的不同版本共用一个索引位置，索引只保留最新节点。
        return a->entry.stripe == b->entry.stripe;
    }
};

// 一个异步复核对象共享这份状态，所有读返回后才决定回退范围。
struct heap_recheck_state_t
{
    // 本轮开始时的对象链头，也是复核状态表的键。
    heap_entry_t *obj = NULL;
    // 下次发读从此处向旧链继续，经过版本控制项时跳过它们。
    heap_entry_t *next_wr = NULL;
    // 本轮需要核验的数据读总数，不含零长度写。
    size_t total_reads = 0;
    // 已交给读回调的请求数，达到总数后不再为该对象发读。
    size_t sent_reads = 0;
    // 已返回并进入核验的读数，较新写全返回后才能复核被遮盖的基础数据。
    size_t checked_reads = 0;
    // 多个读乱序失败时保留最低 LSN 的坏写，统一从该处回退。
    heap_entry_t *bad_wr = NULL;
    // The oldest entry a read was issued for. Everything below it is unverified, so if it
    // turns out to be bad the object has to be looked at again after dropping it
    // 若最旧的已读项也失败，删除后须把新露出的链头重新排队。
    heap_entry_t *oldest_wr = NULL;
};

// 池与 PG 的组合键以及 inode 键都按 64 位整数散列。
using i64hash_t = robin_hood::hash<uint64_t>;
// 条带较多时用集合保存各对象链头，以节点内的 stripe 作为键。
using heap_inode_map_t = robin_hood::unordered_flat_set<heap_list_item_t*, heap_li_hash, heap_li_equal, 88>;
// 外层按池和 PG 分组，内层按 inode 保存带低位标记的单节点、数组或集合指针。
using heap_block_index_t = robin_hood::unordered_flat_map<uint64_t,
    robin_hood::unordered_flat_map<inode_t, void*, i64hash_t>, i64hash_t>;
// 以完整对象标识隔离不同 inode 和条带的读引用及延期回收边界。
using heap_mvcc_map_t = robin_hood::unordered_flat_map<object_id, heap_object_mvcc_t>;

// 堆维护对象版本链和三类空间索引，并把写完成、同步和旧版本回收串起来。
class blockstore_heap_t
{
    // 允许盘上记录访问堆私有的块大小、位图长度及校验配置。
    friend struct heap_entry_t;

    // 借用块存储实例的设备参数，所有块号与字节位置换算均依赖它。
    blockstore_disk_t *dsk = NULL;
    // 借用可选的内存日志副本，存在时纯缓冲小写可直接在内存复核。
    uint8_t* buffer_area = NULL;
    // 控制启动清理等路径输出的详细程度。
    int log_level = 0;
    // 元数据区总块数扣除首个超级块，限定块表和分配索引的范围。
    const uint32_t meta_block_count = 0;
    // 以大意图记录的字节数划定近满阈值，并估算每块节点容量。
    const uint32_t max_entry_size = 0;

    // 按池号查 PG 映射参数以及是否把 inode 空间合并到池级。
    robin_hood::unordered_flat_map<pool_id_t, pool_shard_settings_t> pool_shard_settings;
    // PG => inode => stripe => block number
    // 对象查找最终得到版本链头，再从节点读取所属元数据块号。
    heap_block_index_t block_index;
    // 下标是扣除超级块后的元数据块号，记录各块的占用和写入状态。
    std::vector<heap_block_info_t> block_info;
    // 每个数据块占一个分配位，未提供数据区块数时不创建。
    allocator_t *data_alloc = NULL;
    // 按可写性、垃圾比例和净占用组织元数据块，使选块无需遍历整张块表。
    multilist_index_t *meta_alloc = NULL;
    // 统计近满档和不可选档的块数，普通分配据此保护最后的压缩空间。
    uint32_t meta_nearfull_blocks = 0;
    // 汇总所有元数据块扣除垃圾后的记录字节数。
    uint64_t meta_used_space = 0;
    // 将日志区切成位图粒度的单元，用连续空闲段承载变长小写。
    multilist_alloc_t *buffer_alloc = NULL;
    // 数据块按字节计入 inode，禁用分 inode 统计的池统一记到池内编号零。
    std::map<uint64_t, uint64_t> inode_space_stats;
    // 已占用的缓冲小写总字节数，分配和释放时按实际写长增减。
    uint64_t buffer_area_used_space = 0;
    // 数据区每领用或归还一个物理块，就增减一个完整数据块的字节数。
    uint64_t data_used_space = 0;

    // 已分配且尚未摘链释放的节点数，包含仅标为垃圾的节点。
    uint64_t live_entries = 0;
    // 按节点额外开销和 16 字节对齐估算的驻留内存字节数。
    uint64_t live_memory = 0;
    // 驻留节点中已经失效但尚未释放的记录数。
    uint64_t garbage_entries = 0;
    // 已标垃圾节点占用的估算内存，实际摘链释放后才扣减。
    uint64_t garbage_memory = 0;

    // 保存迄今最大的分配序号，新写和清垃圾的虚拟操作都先递增再取号。
    uint64_t next_lsn = 0;
    // 优先尝试续写上次选中的块，UINT32_MAX 表示需要重新查档。
    uint32_t last_allocated_block = UINT32_MAX;
    // 有读者的对象在此保留引用状态，覆盖完成不能立即回收其旧数据。
    heap_mvcc_map_t object_mvcc;

    // LSN queue: inflight (writing) -> completed [-> fsynced]
    // 下标为 LSN 减队首序号，允许后面的写先完成而按序应用副作用。
    std::deque<heap_inflight_lsn_t> inflight_lsn;
    // 计入待合并记录及尚未应用的覆盖动作，空间不足时据此决定能否等待回收。
    uint32_t to_compact_count = 0;
    // 每应用一个覆盖动作递增，等待压缩的请求用它判断是否已有进展。
    uint64_t compacted_count = 0;
    // 此处预留在途覆盖计数，当前实现的等待判断使用前面两个计数。
    uint32_t inflight_overwrite_count = 0;
    // 队首对应的绝对序号，弹出一项时同步前移。
    uint64_t first_inflight_lsn = 0;
    // 从起点连续完成的最高序号，单个后续写先完成不能跨过缺口。
    uint64_t completed_lsn = 0;
    // 已按同步通知应用完副作用的序号，双重禁用同步时查询改用完成边界。
    uint64_t fsynced_lsn = 0;
    // 保存待压缩对象标识，出队后仍需重新读取链头判断可合并范围。
    std::deque<object_id> compact_queue;

    // 只有启动占用重建成功才置位，避免再次登记已领用的数据块。
    bool marked_used_blocks = false;
    // 初次扫描对象索引后置位，后续回调只继续消化已有复核任务。
    bool recheck_queue_filled = false;
    // 加载时插入位置过深的节点先暂存，收尾再按对象分组批量归并。
    std::vector<heap_list_item_t*> postponed_items;
    // 重复占块修复期间暂存待摘链节点，避免遍历索引时删除其中的键。
    std::vector<heap_list_item_t*> init_erase_items;
    // 对跳坏、回退或启动清理影响的元数据块号去重，交给初始化器回写。
    std::set<uint32_t> recheck_modified_blocks;
    // 待复核的链头队列也接收回退后新露出的旧链。
    std::deque<heap_entry_t*> recheck_queue;
    // 异步读按对象链头共用核验进度，最后一次读回调移除对应状态。
    std::map<heap_entry_t*, heap_recheck_state_t> recheck_states;
    // 已建立对象复核状态但尚未发出的读数，发出一笔就减一。
    size_t recheck_pending_reads = 0;
    // 已交给读回调且尚未完成处理的读数，用于限制全局并发。
    int recheck_in_progress = 0;
    // 阻止同步触发的回调再次进入正在调度的复核循环。
    bool in_recheck = false;
    // 首参选择数据区或日志区，偏移和长度按字节传递，零长度专门通知复核结束。
    std::function<void(bool is_data, uint64_t offset, uint64_t len, std::function<void(uint8_t*)>)> recheck_cb;
    // 初始化器给出的并发复核读上限，发完结束通知后不再沿用。
    int recheck_queue_depth = 0;

    // 从 inode 提取池号，再按条带位置计算 PG 并拼成外层索引键。
    uint64_t get_pg_id(inode_t inode, uint64_t stripe);
    // 重建占用前检查有效版本链的序号、提交回滚关系和写入依赖。
    bool validate_object(heap_entry_t *obj);
    // 遍历全部链头，只把存在非空待核验写的对象放入初始队列。
    void fill_recheck_queue();
    // 旧链重新暴露后按对象标识查当前链头，已被全部删除则无需再排队。
    void recheck_requeue(object_id oid);
    // 移除坏写和依赖它的更新，保留仍作用于更旧幸存版本的提交与回滚。
    void recheck_drop_entries(heap_entry_t *obj, heap_entry_t *bad_wr);
    // 在并发额度内继续发读，较新的缓冲写尚未核完时暂缓基础数据读。
    int recheck_start_reads(heap_recheck_state_t *st);
    // 从复核后的版本链恢复空间占用和压缩候选，无法解决的冲突返回 EDOM。
    int mark_used_blocks();
    // 删除重复占块对象时，撤销其已登记的小写缓冲段或大写数据块。
    void init_free_bad_entry(heap_entry_t *wr);
    // 从块数组扣除坏项及对应字节，并记下需要回写的块号。
    void init_erase_bad_entry(heap_list_item_t *li);
    // 比较两条占用链的序号范围，交叠时可清除双方，返回值表示当前对象是否被删。
    bool init_erase_double_claim(heap_list_item_t *prev_li, heap_list_item_t *cur_li);
    // 启动全量清理直接摘除块内垃圾节点并登记需重写的元数据块。
    void recheck_full_gc();
    // 此处仅声明单条缓冲复核接口，当前异步读结果由 recheck_start_reads 的回调核验。
    void recheck_buffer(heap_entry_t *cwr, uint8_t *buf);
    // 此处仅声明按块整理接口，当前块内容由 get_meta_block 按节点顺序紧凑写出。
    void defragment_block(uint32_t block_num);
    // 此处保留单节点重分片声明，实际迁移由 heap_reshard_state_t::add 执行。
    void reshard_add(heap_reshard_state_t *st, heap_list_item_t *li);

    // 从待写数组移出垃圾项，为每项分配虚拟序号以便写入生效后再摘链。
    void gc_block(heap_block_info_t & inf);
    // 按记录字节数选块并登记新序号，指定块暂不可写返回 EAGAIN，普通选块失败返回 ENOSPC。
    int allocate_entry(uint32_t entry_size, uint32_t *block_num, bool allow_last_free, uint32_t prefer_block);
    // 把同一对象的新到旧节点序列归并进版本链，加载时允许推迟深层插入。
    void insert_list_items(heap_list_item_t** v, size_t count, bool postpone);
    // 修复双向链和必要的链头索引，扣除驻留及垃圾统计后释放节点。
    void unlink_list_item(heap_list_item_t *li);
    // 按同块约束和保留空间策略分配记录，再由回调填充并登记是否须显式完成。
    int add_entry(uint32_t wr_size, heap_entry_t *prev_obj, uint32_t *modified_block, bool prefer_same,
        bool allow_last_free, bool explicit_complete, std::function<void(heap_entry_t *wr)> fill_entry);
    // 提交、回滚和普通删除只写公共头，完成条件随元数据块写入结算。
    int add_simple(heap_entry_t *obj, uint64_t version, uint32_t *modified_block, uint32_t entry_type, bool prefer_same);
    // 结合写入状态、净占用和垃圾比例计算分配档位，数值较小的档优先查找。
    uint32_t meta_alloc_pos(const heap_block_info_t & inf);
    // 在变更回调前后重算档位与净字节数，同时更新近满块计数。
    void modify_alloc(uint32_t block_num, std::function<void(heap_block_info_t &)> change_cb);
    // 保留覆盖项本身并回收更旧记录，存在读者时先记录延期边界。
    void mark_garbage_up_to(heap_entry_t *wr);
    // 标记单条旧记录并释放其独占空间，跳过刚见过及幸存覆盖项仍引用的数据块。
    void mark_garbage(uint32_t block_num, heap_entry_t *prev_wr, uint32_t used_big, uint32_t keep_big);
    // 按绝对 LSN 放入写入动作，序号有空档时用已完成的占位项补齐。
    void push_inflight_lsn(uint64_t lsn, heap_entry_t *wr, uint64_t flags);
    // 从完成缺口处推进连续前缀，元数据和日志均免同步时一并应用队首动作。
    void mark_completed_lsns(uint64_t mod_lsn);
    // 跳过不携带数据的提交和回滚标记，定位下一条可复核写。
    heap_entry_t *skip_commits(heap_entry_t *wr);
    // 统计链顶待核验的非空写，并通过引用说明是否必须读取数据设备。
    int count_recheck_entries(heap_entry_t *obj, bool & need_data);
    // 核验读回数据，适用分块校验时可跳过被幸存新写遮住的旧校验块。
    bool recheck_verify(heap_recheck_state_t *st, heap_entry_t *wr, uint8_t *buf);
    // 依序执行覆盖回收、压缩入队或垃圾摘链，使写入的后续影响生效。
    void apply_inflight(heap_inflight_lsn_t & inflight);
public:
    // 借用设备参数和可空日志副本，按已确定的设备尺寸创建三类分配索引。
    blockstore_heap_t(blockstore_disk_t *dsk, uint8_t *buffer_area, int log_level = 0);
    // 释放分片索引、在途清理节点、块内记录及堆拥有的分配器。
    ~blockstore_heap_t();
    // 以超级块保存的完成序号作为新序号下限，防止重启后复用已完成的序号。
    void start_load(uint64_t completed_lsn);
    // load data from the disk, returns EDOM on corruption
    // 按不含超级块的相对字节偏移扫描完整块，分别回调合法记录和块尾，宽容模式登记跳坏块。
    int read_blocks(uint64_t disk_offset, uint64_t size, uint8_t *buf, bool allow_corrupted,
        std::function<void(uint32_t block_num, heap_entry_t* wr)> handle_write,
        std::function<void(uint32_t, uint32_t, uint8_t*)> handle_block);
    // 把本批合法记录复制到堆内并更新块表，输出本批加载条数且透传解析错误。
    int load_blocks(uint64_t disk_offset, uint64_t size, uint8_t *buf,
        bool allow_corrupted, uint64_t &entries_loaded);
    // finish loading - should be called after load_blocks
    // 将延迟插入项按对象分组归并，完成建链后仍需复核数据和重建占用。
    void finish_load();
    // get blocks which are modified during loading and should be written to the disk
    // before finishing initialization if not R/O
    // 一次性取走去重后的修复块号，是否实际回写由初始化器按只读设置决定。
    std::vector<uint32_t> get_recheck_modified_blocks();
    // recheck small write data after reading the database from disk
    // 在给定读并发下推进复核，队列与在途读都清空时以零长度回调通知并返回真。
    bool recheck_small_writes(std::function<void(bool is_data, uint64_t offset, uint64_t len, std::function<void(uint8_t* buf)>)> read_buffer, int queue_depth);
    // 重建占用成功后对齐完成和同步边界并排序压缩队列，失败时返回重建错误。
    int finish_recheck();
    // reshard database according to the pool's PG count
    // 移出该池旧分片并尝试首批迁移，配置相同或已完成时返回空指针。
    void* reshard_start(pool_id_t pool, uint32_t pg_count, uint32_t pg_stripe_size, uint64_t chunk_limit);
    // 按对象数量预算续迁，零预算表示不限量，完成后发布新分片并销毁状态。
    bool reshard_continue(void* reshard_state, uint64_t chunk_limit);
    // 只有池设置已存在且 PG 数和条带跨度都相同才返回真。
    bool reshard_check(pool_id_t pool, uint32_t pg_count, uint32_t pg_stripe_size);
    // 以传入池列表替换禁用逐 inode 统计的范围，仅重算统计模式改变的池。
    void set_no_inode_stats(const std::vector<uint64_t> & pool_ids);
    // 清除该池旧账，再遍历有效大写按 inode 或按池重建数据块字节统计。
    void recalc_inode_space_stats(uint64_t pool_id, bool per_inode);
    // read an object entry and lock it against removal
    // in the future, may become asynchronous
    // 查到链头才为对象增加读引用，调用者用同一对象标识配对解锁。
    heap_entry_t *lock_and_read_entry(object_id oid);
    // read an object entry without locking it
    // 按池、PG、inode 和条带查当前链头，未命中返回空指针且不增加引用。
    heap_entry_t *read_entry(object_id oid);
    // true if a read of the chain would return ENOENT: the head is a DELETE entry
    // or all entries are cut off by a ROLLBACK to version 0
    // 检查回滚后首个可见项，wipe_only 为真时仍把非零版本墓碑视为存在。
    bool is_absent(heap_entry_t *obj, bool wipe_only = false);
    // unlock an entry
    // 没有对应引用状态返回假，最后一次解锁负责执行积压的旧链回收。
    bool unlock_entry(object_id oid);
    // true if any read or compaction currently holds a lock on the object
    // 查询对象是否仍有读或压缩引用，供可能改动其数据的路径判断。
    bool is_entry_locked(object_id oid);
    // set or verify checksums in a write request
    // set 为真时写入数据校验值，否则比较并报告是否匹配，普通大写分块校验须给出字节范围。
    bool calc_checksums(heap_entry_t *wr, uint8_t *data, bool set, uint32_t offset = UINT32_MAX, uint32_t len = UINT32_MAX);
    // set or verify raw block checksums
    // 在连续数据上校验左闭右开的字节范围，位图可为空，失败回调接收位置、期望值和实算值。
    bool calc_block_checksums(uint32_t *block_csums, uint8_t *data, uint8_t *bitmap, uint32_t start, uint32_t end,
        bool set, std::function<void(uint32_t, uint32_t, uint32_t)> bad_block_cb);
    // 分段数据由 next 按位置返回指针及可用长度，未提供坏块回调时首次不匹配即停止。
    bool calc_block_checksums(uint32_t *block_csums, uint8_t *bitmap,
        uint32_t start, uint32_t end, std::function<uint8_t*(uint32_t start, uint32_t & len)> next,
        bool set, std::function<void(uint32_t, uint32_t, uint32_t)> bad_block_cb);
    // adds a small_write or intent_write entry to an object
    // return 0 if OK, or maybe ENOSPC
    // 要求已有可续写的对象，成功后回填新记录和修改块号，数据与元数据完成后还须显式结算 LSN。
    int add_small_write(object_id oid, heap_entry_t **obj_ptr, uint16_t type, uint64_t version,
        uint32_t offset, uint32_t len, uint64_t location, uint8_t *bitmap, uint8_t *data, uint32_t *modified_block);
    // adds a big_write (overwrite) entry to an object
    // 数据写完后记录对齐的块位置及有效范围，拒绝版本倒退或越过未稳定链头直接写稳定版本。
    int add_big_write(object_id oid, heap_entry_t *old_head, bool stable, uint64_t version,
        uint32_t offset, uint32_t len, uint64_t location, uint8_t *bitmap, uint8_t *data, uint32_t *modified_block);
    // adds a "redirecting" big_intent entry to an object (same as big_write, used to avoid fsync on desktop SSDs)
    // 先写重定向数据再挂稳定大意图，保留写入范围供重启复核，随元数据块写完成。
    int add_redirect_intent(object_id oid, heap_entry_t **obj_ptr, uint64_t version,
        uint32_t offset, uint32_t len, uint64_t location, uint8_t *bitmap, uint8_t *data, uint32_t *modified_block);
    // adds a big_intent (atomic partial modification) entry to an object
    // 沿用稳定基础块并先记意图，校验块大于位图粒度时须提供校验数组，数据写后显式完成。
    int add_big_intent(object_id oid, heap_entry_t **obj_ptr, uint64_t version,
        uint32_t offset, uint32_t len, uint8_t *bitmap, uint8_t *data, uint8_t *checksums, uint32_t *modified_block);
    // adds a compacted up to <version> entry to an object
    // 复用压缩边界序号生成稳定大写或无版本删除，边界之上已有稳定覆盖则返回 EBUSY。
    int add_compact(heap_entry_t *obj, uint64_t compact_version, uint64_t compact_lsn, uint64_t compact_location,
        bool do_delete, uint32_t *modified_block, uint8_t *new_int_bitmap, uint8_t *new_ext_bitmap, uint8_t *new_csums);
    // "punch holes" in a big_entry
    // 原位替换内部位图和分块校验后重算记录校验，所属块正在写时返回 EAGAIN。
    int punch_holes(heap_entry_t *wr, uint8_t *new_bitmap, uint8_t *new_csums, uint32_t *modified_block);
    // stabilize an unstable object version
    // return 0 if OK, ENOENT if not exists
    // 跳过已回滚版本并检查提交边界，目标已稳定时直接成功，无可覆盖目标时返回 ENOENT。
    int add_commit(heap_entry_t *obj, uint64_t version, uint32_t *modified_block);
    // rollback an unstable object version
    // return 0 if OK, ENOENT if not exists, EBUSY if already stable
    // 只在目标以上仍有未提交写时追加回滚，遇到更高稳定版本返回 EBUSY，无需回滚则成功。
    int add_rollback(heap_entry_t *obj, uint64_t version, uint32_t *modified_block);
    // forget an object
    // return error code
    // 给已有对象追加版本零的稳定删除，旧链清空后这条删除记录也可回收。
    int add_delete(heap_entry_t *obj, uint32_t *modified_block);
    // write a versioned tombstone, obj may be NULL
    // return error code
    // 直接从对象标识建立非零版本墓碑，即使没有旧链也能记录这次删除。
    int add_tombstone(object_id oid, heap_entry_t *obj, uint64_t version, uint32_t *modified_block);
    // get the next object to compact
    // guaranteed to return objects in min lsn order
    // returns 0 if OK, ENOENT if nothing to compact
    // 取出并移除队首对象标识，空队列返回 ENOENT，实际压缩资格仍须检查当前链。
    int get_next_compact(object_id & oid);
    // 从不超过 max_lsn 的位置向旧链迭代，过滤回滚项并告知有效稳定性，回调返回假即停。
    void iterate_with_stable(heap_entry_t *obj, uint64_t max_lsn, std::function<bool(heap_entry_t*, bool stable)> cb);
    // iterate compactable entries
    // 只合并同步边界内的稳定写，逐项回调局部写，空间压力可放宽对未稳定覆盖的等待。
    heap_compact_t iterate_compaction(heap_entry_t *obj, uint64_t fsynced_lsn, bool under_pressure,
        std::function<void(heap_entry_t*)> small_wr_cb);
    // iterate all objects
    // 对每个索引中的对象只回调当前链头和它所在的元数据块号。
    void iterate_objects(std::function<void(heap_entry_t*, uint32_t block_num)> cb);
    // retrieve object listing from a PG
    // result layout is [stable][unstable][tombstones], tombstone_count is the tail length
    // 校验起止对象属于同一非零池且 PG 有效，再返回分段排列的版本数组及三段各自条数。
    int list_objects(uint32_t pg_num, object_id min_oid, object_id max_oid,
        obj_ver_id **result_list, size_t *stable_count, size_t *unstable_count, size_t *tombstone_count);

    // inflight write tracking
    // 将指定元数据块置为在写，排除后续分配对正在提交的块内容的改动。
    void start_block_write(uint32_t block_num);
    // 块写返回后清空修改区间并恢复选块资格，只为无需显式确认的序号置完成位。
    void complete_block_write(uint32_t block_num);
    // 请求确认相关数据和元数据写已结束后，单独完成带显式标志的序号。
    void complete_lsn_write(uint64_t lsn);
    // 先查连续完成边界，边界以外再查该序号自身的完成位。
    bool is_lsn_completed(uint64_t lsn);
    // 返回没有完成缺口的最高 LSN，供同步流程确定本批上限。
    uint64_t get_completed_lsn();
    // 元数据和日志均免同步时返回完成边界，否则返回已确认同步的边界。
    uint64_t get_fsynced_lsn();
    // 只接受不超过连续完成边界的新同步进度，按序应用并弹出覆盖范围内的动作。
    void mark_lsn_fsynced(uint64_t lsn);

    // data device block allocator functions
    // 查询空闲整块的相对字节位置，未找到返回 UINT64_MAX，查询本身不占用。
    uint64_t find_free_data();
    // 将数据区相对字节位置换成块号，检查对应的分配位。
    bool is_data_used(uint64_t location);
    // 要求目标块尚未占用，置位后同时增加所属 inode 或池及全局用量。
    void use_data(inode_t inode, uint64_t location);
    // 清除已占用块的分配位，按整块扣账并删除用量归零的统计键。
    void free_data(inode_t inode, uint64_t location);

    // buffer device allocator functions
    // 将非零对齐字节数换成粒度数找连续段，失败返回 UINT64_MAX，成功返回日志区相对字节位置。
    uint64_t find_free_buffer_area(uint64_t size);
    // 零长度直接视为空闲，否则只检查对齐起点所属段，完整长度在领用时再核对。
    bool is_buffer_area_free(uint64_t location, uint64_t size);
    // 按粒度切出指定连续段，非零请求须能完整放下，成功后按字节累计用量。
    void use_buffer_area(inode_t inode, uint64_t location, uint64_t size);
    // 根据起点归还整段并合并邻接空闲段，传入长度用于扣减字节统计。
    void free_buffer_area(inode_t inode, uint64_t location, uint64_t size);
    // 返回已占缓冲字节总数，连续空闲段是否足够仍由分配器查询。
    uint64_t get_buffer_area_used_space();

    // get metadata block data buffer and used space
    // 把块内记录顺次复制到调用者的整块缓冲，写入空闲尾标记并清零余部。
    void get_meta_block(uint32_t block_num, uint8_t *buffer);
    // 按字节位置定位块尾空闲区，剩余空间足够时分别写入长度和空闲类型。
    void fill_block_empty_space(uint8_t *buffer, uint64_t pos);
    // 返回指定元数据块扣除可回收垃圾后的有效字节数。
    uint32_t get_meta_block_used_space(uint32_t block_num);

    // get space usage statistics
    // 以字节返回已分配数据块的总容量。
    uint64_t get_data_used_space();
    // 借出堆维护的只读空间账表，键可能是完整 inode 或池级汇总键。
    const std::map<uint64_t, uint64_t> & get_inode_space_stats();
    // 返回可存放堆记录的元数据总字节数，排除超级块。
    uint64_t get_meta_total_space();
    // 返回所有元数据块的有效记录字节总量。
    uint64_t get_meta_used_space();
    // 返回处于近满或不可选档的块数，其中也可能有暂时在写的块。
    uint32_t get_meta_nearfull_blocks();
    // 返回压缩队列中尚未取出的对象标识条数。
    uint32_t get_compact_queue_size();
    // 查询还有多少待合并记录和待生效覆盖动作可推动空间回收。
    uint32_t get_to_compact_count();
    // 返回累计生效的覆盖动作数，等待方与入睡前的值比较以决定重试。
    uint64_t get_compacted_count();
    // 获取尚未释放的全部记录数，包含仍驻留的失效项。
    uint64_t get_live_entries();
    // 获取全部驻留记录及节点开销的估算字节数。
    uint64_t get_live_memory();
    // 获取已失效但尚未实际摘链释放的记录数。
    uint64_t get_garbage_entries();
    // 获取驻留垃圾节点的估算内存字节数。
    uint64_t get_garbage_memory();

    // 此处仅声明由块号和块内偏移生成位置的接口，当前对象索引直接保存节点。
    uint64_t entry_pos(uint32_t block_num, uint32_t offset);
    // 此处仅声明按位置反查记录的接口，当前读路径由 read_entry 查找链头。
    heap_entry_t *entry_from_pos(uint64_t entry_pos, bool allow_unallocated = false);
    // 从嵌入的记录头回到内存节点，返回同对象更旧的记录或空指针。
    heap_entry_t *prev(heap_entry_t *wr);
    // 提交、回滚和删除只占一个公共头，返回其字节数。
    uint32_t get_simple_entry_size();
    // 大写长度包含块号、两份位图和启用时的整块校验数组。
    uint32_t get_big_entry_size();
    // 大意图还保存修改范围，关闭分块校验时仍配置一个四字节校验槽。
    uint32_t get_big_intent_entry_size();
    // 小写长度按字节范围跨越的校验块数计算，关闭分块校验时固定预留四字节。
    uint32_t get_small_entry_size(uint32_t offset, uint32_t len);
    // 从现有小写提取偏移和长度，其他类型按自身布局计算分块校验字节数。
    uint32_t get_csum_size(heap_entry_t *wr);
    // 小写只计触及的校验块，大写按整块计，关闭分块校验时返回零。
    uint32_t get_csum_size(uint32_t entry_type, uint32_t offset = 0, uint32_t len = 0);
};
