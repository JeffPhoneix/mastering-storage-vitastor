// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#pragma once

#include "blockstore.h"
#include "blockstore_disk.h"
#include "blockstore_heap.h"
#include "ondisk_formats.h"

#include <sys/types.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#include <vector>
#include <list>
#include <deque>
#include <new>
#include <unordered_map>
#include <unordered_set>

#include "malloc_or_die.h"

// 恢复读取器和后台刷写器通过此类型回访所属的堆格式引擎。
class blockstore_impl_t;

//#define BLOCKSTORE_DEBUG

#include "blockstore_init.h"

#include "blockstore_flush.h"

// 每笔请求自带的跨轮次状态，在入队时原位构造，交还请求前析构。
struct blockstore_op_private_t
{
    // Wait status
    // 零表示可以分派，非零指定需要复查的提交空间、压实或同步条件。
    int wait_for;
    // 依等待类型保存所需 SQE 数、暂停时的压实计数或目标持久化 LSN。
    uint64_t wait_detail;
    // 当前阶段仍待完成的子操作数，可包含共享元数据块写和限流定时器。
    int pending_ops;
    // 零从头执行，非零由各操作状态机解释为跨轮次恢复位置。
    int op_state;

    // Write, sync, stabilize
    // 当前等待写回的元数据块号，写和稳定路径用 UINT32_MAX 表示没有待跟踪块。
    uint32_t modified_block;

    // Read
    // 描述各段数据来源、补零区和校验缓冲，磁盘读出队后仍须保留到最后一次完成。
    std::vector<copy_buffer_t> read_vec;

    // Read, write
    // 读时可保存链头 LSN，写和同步时记录目标序号，大写批量同步还复用它保存数据写序号。
    uint64_t lsn;

    // Write
    // 大写或意图写在数据区内的字节位置，发盘时再叠加设备起始偏移。
    uint64_t location;
    // 记录选定的大写、小写、意图写或删除路径，决定后续阶段和完成记账。
    uint32_t write_type;

    // Stabilize, rollback
    // 稳定或回滚当前版本时查到的对象链头，供追加记录和检查前序 LSN 使用。
    heap_entry_t *obj;
    // stab_pos 是版本数组下标，res 保存当前追加结果，跨越前一块写回等待。
    int stab_pos, res;
    // 新条目修改的块号，与前一块比较后决定合并写回还是先送出前一块。
    uint32_t modified_block2;

    // Write
    // 入队准备时记录的实时时钟时间，小写完成时据此计算已耗微秒数。
    timespec tv_begin;
};

// 同一元数据块的多次修改共用一份待写镜像和一次磁盘写。
struct bs_modified_block_t
{
    // 预留写入时为假，主循环填好块并标记写入中后置真，此时尚未收到完成事件。
    bool sent;
    // 长度为一个元数据块的对齐缓冲，由写完成回调或实例析构释放。
    uint8_t *buf;
};

// 堆格式块存储实现，统一调度启动恢复、对象请求与后台压实。
class blockstore_impl_t: public blockstore_i
{
public:
    // 保存各设备描述符、区域字节范围、块大小和独立的同步策略。
    blockstore_disk_t dsk;

    // 允许上层使用带版本的删除记录，区分已记录的缺失与从未存在。
    virtual bool supports_tombstones() { return true; }

    /******* OPTIONS *******/
    // 只读时入口仅接受读取和列举，并跳过启动丢弃及后台刷写。
    bool readonly = false;
    // Enable if you want every operation to be executed with an "implicit fsync"
    // Suitable only for server SSDs with capacitors, requires disabled data and journal fsyncs
    // 默认不启用立即提交，启动时按模式检查各设备的 fsync 配置。
    int immediate_commit = IMMEDIATE_NONE;
    // 此处保留内存元数据选项，堆实例的创建并不以该字段为条件。
    bool inmemory_meta = false;
    // 加载元数据块时传给堆，控制遇到损坏条目时是否允许跳过。
    bool skip_corrupted_meta_entries = false;
    // 启动复查的并行上限，也限制复查后同时写回的元数据块数。
    uint32_t meta_write_recheck_parallelism = 0;
    // Maximum and minimum flusher count
    // 刷写器构造时复制协程上下限，并按上限分配协程数组。
    unsigned max_flusher_count = 0, min_flusher_count = 0;
    // 已完成的意图写达到该笔数时，零号刷写协程尝试推进已同步 LSN。
    unsigned journal_trim_interval = 0;
    // 常规启动条件之一是待压实队列长度严格超过此值。
    unsigned flusher_start_threshold = 0;
    // Maximum queue depth
    // 限制同时推进的新写请求数，已进入状态机的写仍可继续收尾。
    unsigned max_write_iodepth = 128;
    // Enable small (journaled) write throttling, useful for the SSD+HDD case
    // 开启后小写可以在 I/O 完成后延迟回调，按目标设备能力调节应答速度。
    bool throttle_small_writes = false;
    // Target data device iops, bandwidth and parallelism for throttling (100/100/1 is the default for HDD)
    // 每秒目标操作数，用于估算每笔小写的固定耗时。
    int throttle_target_iops = 100;
    // 目标带宽以 MiB/s 计，按请求字节数换算传输时间。
    int throttle_target_mbs = 100;
    // 当前写深度超过该并行度时放大目标耗时。
    int throttle_target_parallelism = 1;
    // Minimum difference in microseconds between target and real execution times to throttle the response
    // 目标耗时超过实际耗时的差值必须大于该微秒数才安排延迟。
    int throttle_threshold_us = 50;
    // Maximum writes between automatically added fsync operations
    // 保存配置的自动同步写入笔数，未提供配置时沿用 128。
    uint64_t autosync_writes = 128;
    // Log level (0-10)
    int log_level = 0;
    // Enable correct block checksum validation on objects updated with small writes when checksum block
    // is larger than bitmap_granularity, at the expense of extra metadata fsyncs during compaction
    // 压实时控制不完整校验块的补读与更新，读路径也据此决定是否跳过部分校验。
    bool perfect_csum_update = false;
    /******* END OF OPTIONS *******/

    // 注册到共享事件环的成员对象，其回调驱动当前实例的 loop。
    struct ring_consumer_t ring_consumer;

    // 持有恢复后的对象版本索引、空间分配信息和各阶段 LSN 边界。
    blockstore_heap_t *heap = NULL;
    // 一个元数据块大小的盘头缓冲，恢复时用于读取或初始化超级块。
    uint8_t* meta_superblock = NULL;
    // 启用内存日志时持有整段小写数据副本，否则为空。
    uint8_t *buffer_area = NULL;
    // 按入队顺序保存尚需分派或继续推进的请求指针，每轮原地压紧。
    std::vector<blockstore_op_t*> submit_queue;
    // Reads waiting for their disk requests. They're out of submit_queue already, but we
    // still own their private state, including the read vector - see the destructor
    // 已离开提交队列的磁盘读由最后一个读回调移除，异常销毁时据此回收私有资源。
    robin_hood::unordered_flat_set<blockstore_op_t*> reads_in_flight;
    // 分别累计数据区、日志缓冲区和元数据区已完成但尚未纳入同步批次的写。
    int unsynced_data_write_count = 0, unsynced_buffer_write_count = 0, unsynced_meta_write_count = 0;
    // Fsyncs submitted but not yet completed. The counters are zeroed at submission,
    // so a zero counter does not mean everything is durable - a previous sync or
    // stabilize may still have its fsync in flight. Syncs must wait for it instead
    // of falsely reporting success
    // submit_fsyncs 每准备一个设备同步就加一，完成回调减一并唤醒等待者。
    int fsyncs_inflight = 0;
    // 同步请求入队时清零的排队计数，不能据此判断设备是否已经持久化。
    int unsynced_queued_ops = 0;

    // 本轮已预留 SQE、仍需在提交前从堆导出镜像的元数据块号。
    std::vector<uint32_t> pending_modified_blocks;
    // 以元数据块号去重并持有写缓冲，映射项存在期间相关请求仍需等待。
    robin_hood::unordered_flat_map<uint32_t, bs_modified_block_t> modified_blocks;

    // 后台刷写器接收空间回收和前序 LSN 同步请求，由主循环推进。
    journal_flusher_t *flusher;
    // 已进入写状态机的请求数，同时参与写准入、刷写并行度和小写限流判断。
    int write_iodepth = 0;
    // 累计完成的意图写笔数，达到间隔后由零号刷写协程重置。
    int intent_write_counter = 0;
    // 需要数据同步的大写按递增序号登记，跳过该阶段的重定向意图写不占号。
    uint64_t data_fsync_next = 0;
    // 已连续完成数据写的最大序号，前面有空洞时不能越过它。
    uint64_t data_fsync_cur = 0;
    // 已安排数据 fsync 覆盖到的序号，防止同一批写重复提交同步。
    uint64_t data_fsync_sent = 0;
    // 数据 fsync 完成回调确认的最大覆盖序号，等待者据此继续写元数据。
    uint64_t data_fsync_done = 0;
    // 队首对应 data_fsync_cur 加一，乱序完成先置位，连续完成后才从队首弹出。
    std::deque<bool> data_fsyncs;

    // live 汇集本轮提交和完成活动，queue_stall 保存轮末结合事件环待办得出的判断。
    bool live = false, queue_stall = false;
    // 借用外部事件环安排磁盘 I/O、延后回调和下一轮调度。
    ring_loop_i *ringloop = NULL;
    // 借用外部定时器管理器，供小写限流在指定延迟后恢复请求。
    timerfd_manager_t *tfd = NULL;

    // 停机轮询首次追加同步后置真，避免重复提交内部同步请求。
    bool stop_sync_submitted = false;

    // 向共享事件环申请一个提交项，资源不足时调用方须处理空指针。
    inline struct io_uring_sqe* get_sqe()
    {
        // 直接返回环分配的 SQE，关联的回调数据由 user_data 指向。
        return ringloop->get_sqe();
    }

    // 数据区打开接口的声明，当前构造路径直接调用 dsk.open_data。
    void open_data();
    // 元数据区打开接口的声明，当前由设备层确定对应描述符。
    void open_meta();
    // 日志区打开接口的声明，当前构造路径使用 dsk.open_journal。
    void open_journal();

    // 写或同步完成值不符合预期时报告实际值与期望值并终止进程。
    void disk_error_abort(const char *op, int retval, int expected);

    // Asynchronous init
    // 启动阶段依次为 0 待创建、1 恢复中、3 启动清理、10 可服务。
    int initialized;
    // 启动分批读取的单个缓冲字节数，读取器按两份分配。
    int metadata_buf_size;
    // 阶段 1 跨轮次持有恢复读取器，恢复成功后释放并置空。
    blockstore_init_meta* metadata_init_reader;

    // 复查暂停条件，达到门槛才清除等待标记并释放对应刷写请求。
    void check_wait(blockstore_op_t *op);
    // 在请求自带空间构造私有对象并重置调度状态。
    void init_op(blockstore_op_t *op);

    // Read
    // 按版本链组织读取，返回 2 允许出队，磁盘读仍可由完成回调接管。
    int dequeue_read(blockstore_op_t *op);
    // 执行读向量中的补零、内存复制和磁盘读取，提交项不足时返回零。
    int fulfill_read(blockstore_op_t *op);
    // 在对象内的半开字节区间中按写记录类型补齐尚未覆盖的片段，返回新增覆盖字节数。
    uint32_t prepare_read(std::vector<copy_buffer_t> & read_vec, heap_entry_t *obj, heap_entry_t *wr, uint32_t start, uint32_t end, uint32_t skip_csum);
    // 依大写记录的内部位图把连续区间拆成有效数据段和补零段。
    uint32_t prepare_read_with_bitmaps(std::vector<copy_buffer_t> & read_vec, heap_entry_t *obj, heap_entry_t *wr, uint32_t start, uint32_t end, uint32_t skip_csum);
    // 仅为尚未由较新版本覆盖的区间插入补零片段。
    uint32_t prepare_read_zero(std::vector<copy_buffer_t> & read_vec, uint32_t start, uint32_t end);
    // 将当前写记录能提供的字节映射到读向量空洞，保留所需校验策略。
    uint32_t prepare_read_simple(std::vector<copy_buffer_t> & read_vec, heap_entry_t *obj, heap_entry_t *wr, uint32_t start, uint32_t end, uint32_t skip_csum);
    // 分别记录实际读盘范围和用户所需范围，必要时为完整校验块分配或复用缓冲。
    void prepare_disk_read(std::vector<copy_buffer_t> & read_vec, int pos, heap_entry_t *obj, heap_entry_t *wr,
        uint32_t blk_start, uint32_t blk_end, uint32_t start, uint32_t end, uint32_t copy_flags);
    // 在已有片段之间找出指定字节范围的空洞，回调取得插入位置和区间边界。
    void find_holes(std::vector<copy_buffer_t> & read_vec, uint32_t item_start, uint32_t item_end,
        std::function<void(int&, uint32_t, uint32_t)> callback);
    // 释放读向量拥有的临时内存，避免对合并读取共享的缓冲重复释放。
    void free_read_buffers(std::vector<copy_buffer_t> & rv);
    // 每个磁盘读完成时扣减计数，最后一次负责校验、解锁、移出在途集合并回调。
    void handle_read_event(ring_data_t *data, blockstore_op_t *op);
    // 按片段标志和链头变化决定校验范围，发现数据校验不符时返回假。
    bool verify_read_checksums(blockstore_op_t *op);

    // Write
    // 写入队前记录限流计时起点，返回假时入口会直接安排完成回调。
    bool enqueue_write(blockstore_op_t *op);
    // 为尚未登记的元数据块预留写缓冲和提交项，实际内容由轮末填充。
    void prepare_meta_block_write(uint32_t modified_block);
    // 通过块号是否仍在映射中判断共享元数据写是否尚未完成。
    bool meta_block_is_pending(uint32_t modified_block);
    // 根据设备同步策略、对象链和写入范围判断能否使用意图写。
    bool intent_write_allowed(blockstore_op_t *op, heap_entry_t *obj);
    // 对新写检查深度并选择写入路径，已启动的请求转交继续执行。
    int dequeue_write(blockstore_op_t *op);
    // 恢复分阶段的数据写、同步、元数据写或限流等待，完成记账后交还请求。
    int continue_write(blockstore_op_t *op);
    // 接收写完成结果，核对字节数并减少该请求仍待完成的子操作。
    void handle_write_event(ring_data_t *data, blockstore_op_t *op);

    // Sync
    // 推进独立 SYNC 请求，只有共享同步流程返回 2 才结束请求。
    int continue_sync(blockstore_op_t *op);
    // 按设备描述符合并所需 fsync，空间不足返回假，完成回调通过引用扣减等待计数。
    bool submit_fsyncs(int & wait_count);
    // 独立同步与版本稳定共用这段流程，base_state 区分两者的恢复状态编号。
    int do_sync(blockstore_op_t *op, int base_state);
    // 检查启用 fsync 的各区域是否有未同步写，在途同步另由 fsyncs_inflight 跟踪。
    bool has_unsynced();

    // Stabilize
    // 逐个处理对象版本的提交或回滚，合并元数据块写并在末尾同步。
    int dequeue_stable(blockstore_op_t *op);

    // List
    // 核对池分片后生成稳定、未稳定和墓碑三段结果，并直接调用完成回调。
    void process_list(blockstore_op_t *op);

/*public:*/

    // 借用调用方的事件环和定时器，构造完成后仍需事件循环推进元数据恢复。
    blockstore_impl_t(blockstore_config_t & config, ring_loop_i *ringloop, timerfd_manager_t *tfd, bool mock_mode = false);
    // 清理遗留请求的私有资源、设备缓冲及事件注册，不负责释放调用方的请求对象。
    ~blockstore_impl_t();

    // 运行中更新可在线解析的选项，不重新打开设备或更改布局。
    void parse_config(blockstore_config_t & config);
    // init 为真时额外解析启动选项并验证元数据缓冲和立即提交条件。
    void parse_config(blockstore_config_t & config, bool init);

    // 按池启动重分片，chunk_limit 为零时不限条目数，非空返回值用于续做。
    void* reshard_start(pool_id_t pool, uint32_t pg_count, uint32_t pg_stripe_size, uint64_t chunk_limit);
    // 继续迁移索引，返回真表示新分片已生效且传入状态已释放。
    bool reshard_continue(void *reshard_state, uint64_t chunk_limit);

    // Event loop
    // 由注册的消费者驱动，先恢复堆，再逐轮分派请求并提交磁盘操作。
    void loop();

    // Returns true when blockstore is ready to process operations
    // (Although you're free to enqueue them before that)
    // 仅当启动阶段到达 10 时通知 OSD 可以开始正常服务。
    bool is_started();

    // Returns true when it's safe to destroy the instance. If destroying the instance
    // requires to purge some queues, starts that process. Should be called in the event
    // loop until it returns true.
    // 停机检查可能自行排入一次同步，调用方应继续驱动事件环并复查。
    bool is_safe_to_stop();

    // Returns true if stalled
    // 返回上轮是否既没有观察到活动也没有事件环待办。
    bool is_stalled();

    // Submission
    // 调用方须保留请求和所需缓冲直到回调，参数错误也通过回调返回。
    void enqueue_op(blockstore_op_t *op);

    // Simplified synchronous operation: get object bitmap & current version
    // 同步查找不超过目标版本的位图，可选返回实际版本，带版本墓碑返回 -ENODATA。
    int read_bitmap(object_id oid, uint64_t target_version, void *bitmap, uint64_t *result_version = NULL);

    // Set per-pool no_inode_stats
    // 将无需逐 inode 统计的池号集合传给堆，调整空间统计粒度。
    void set_no_inode_stats(const std::vector<uint64_t> & pool_ids);

    // Print diagnostics to stdout
    void dump_diagnostics();

    // Get diagnostic string for an operation
    std::string get_op_diag(blockstore_op_t *op);

    // 借用堆维护的空间统计映射，值按占用的数据块字节数累计。
    const std::map<uint64_t, uint64_t> & get_inode_space_stats() { return heap->get_inode_space_stats(); }
    // 返回单个数据块的字节数，也是单次对象读写的范围上限。
    inline uint32_t get_block_size() { return dsk.data_block_size; }
    // 返回数据区能够容纳的完整数据块总数。
    inline uint64_t get_block_count() { return dsk.block_count; }
    // 从总块数扣除堆已经分配的数据块，得到剩余块数。
    uint64_t get_free_block_count();
    // 返回位图每一位代表的字节数，入口按此检查读写对齐。
    inline uint32_t get_bitmap_granularity() { return dsk.bitmap_granularity; }
    // 返回小写日志区域的字节容量，OSD 据此约束自动同步间隔。
    inline uint64_t get_journal_size() { return dsk.journal_len; }

    inline uint64_t get_live_entries() { return heap->get_live_entries(); }
    inline uint64_t get_live_memory() { return heap->get_live_memory(); }
    inline uint64_t get_garbage_entries() { return heap->get_garbage_entries(); }
    inline uint64_t get_garbage_memory() { return heap->get_garbage_memory(); }
};
