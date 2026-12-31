// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#pragma once

#include <set>

#include "blockstore.h"
#include "blockstore_disk.h"
#include "ondisk_formats.h"

#include <sys/types.h>
#include <sys/ioctl.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <time.h>
#include <unistd.h>
#include <linux/fs.h>

#include <vector>
#include <list>
#include <deque>
#include <new>
#include <unordered_map>
#include <unordered_set>

#include "cpp-btree/btree_map.h"

#include "malloc_or_die.h"
#include "allocator.h"
#include "crc32c.h"

//#define BLOCKSTORE_DEBUG

struct bs_test_t;

namespace v1 {

#include "journal.h"

// 32 = 16 + 16 bytes per "clean" entry in memory (object_id => clean_entry)
// 清洁索引为每个对象保存已经反映在主区元数据中的基准版本和位置。
struct __attribute__((__packed__)) clean_entry
{
    // 记录主区当前版本，读取和列表合并以此为基准。
    uint64_t version;
    // 数据块起点相对数据区的字节偏移，可换算成分配器块号。
    uint64_t location;
};

// 64 = 24 + 40 bytes per dirty entry in memory (obj_ver_id => dirty_entry). Plus checksums
// 每个尚未并入清洁索引的对象版本拥有独立的脏记录。
struct __attribute__((__packed__)) dirty_entry
{
    // 组合操作类型、执行阶段和即时稳定意图，读写与回放共用这些判断。
    uint32_t state;
    // 保留对齐字段，业务状态由前面的状态字表达。
    uint32_t flags;    // unneeded, but present for alignment
    // 按写入类型解释为日志载荷或重定向数据块的区内字节位置。
    uint64_t location; // location in either journal or data -> in BYTES
    // 本版本覆盖范围在对象内的起始字节偏移。
    uint32_t offset;   // data offset within object (stripe)
    // 本版本实际覆盖的字节数，供读合并和日志刷回计算区间。
    uint32_t len;      // data length
    // 保存记录所在日志扇区的区内字节偏移，供引用计数和裁剪使用。
    uint64_t journal_sector; // journal sector used for this entry
    // 小位图可直接内联，单独存储时通过此字段访问位图及校验数据。
    void* dyn_data;    // dynamic data: external bitmap and data block checksums. may be a pointer to the in-memory journal
};

// - Sync must be submitted after previous writes/deletes (not before!)
// - Reads to the same object must be submitted after previous writes/deletes
//   are written (not necessarily synced) in their location. This is because we
//   rely on read-modify-write for erasure coding and we must return new data
//   to calculate parity for subsequent writes
// - Writes may be submitted in any order, because they don't overlap. Each write
//   goes into a new location - either on the journal device or on the data device
// - Stable (stabilize) must be submitted after sync of that object is completed
//   It's even OK to return an error to the caller if that object is not synced yet
// - Journal trim may be processed only after all versions are moved to
//   the main storage AND after all read operations for older versions complete
// - If an operation can not be submitted because the ring is full
//   we should stop submission of other operations. Otherwise some "scatter" reads
//   may end up blocked for a long time.
// Otherwise, the submit order is free, that is all operations may be submitted immediately
// In fact, adding a write operation must immediately result in dirty_db being populated

// 跟踪正在被读取的数据块，防止并行刷回后旧位置过早复用。
struct used_clean_obj_t
{
    // 持有该物理位置的读请求数，最后一个读者负责检查延迟释放。
    int refs;
    // 刷回已淘汰此块时置位，等读引用归零再归还分配器。
    bool was_freed; // was freed by a parallel flush?
    // 刷回修改数据或元数据时递增，读完成时据此判断校验依据是否变化。
    uint64_t changes; // number of parallel flushes which changed it while it was used
};

// https://github.com/algorithm-ninja/cpp-btree
// https://github.com/greg7mdp/sparsepp/ was used previously, but it was TERRIBLY slow after resizing
// with sparsepp, random reads dropped to ~700 iops very fast with just as much as ~32k objects in the DB
// 每个分片按对象标识有序保存唯一清洁版本，支持范围列举。
typedef btree::btree_map<object_id, clean_entry> blockstore_clean_db_t;
// 以对象和版本联合排序，使同一对象的多次修改可按版本遍历。
typedef std::map<obj_ver_id, dirty_entry> blockstore_dirty_db_t;

#include "init.h"

#include "flush.h"

// 原位存放在请求内部的跨轮状态，完成通知前须显式析构。
struct blockstore_op_private_t
{
    // Wait status
    // 零表示可以尝试推进，非零值说明需要复查哪一种资源。
    int wait_for;
    // 等待提交槽时记录所需数量，等待日志容量时记录唤醒计数快照。
    uint64_t wait_detail;
    // 本阶段尚未归还的异步依赖数，包含共享日志写的等待项。
    int pending_ops;
    // 由具体操作解释的续办阶段，回调推进后由调度循环继续执行。
    int op_state;

    // Read
    // 持有块位置加一，零表示未持有，最大值表示准备阶段尚待登记。
    uint64_t clean_loc_used;
    // used_clean_obj_t::changes at read start, UINT64_MAX if a flush was already running and the read is padded
    // 保存读开始时的变化计数，最大值表示已与刷回修改重叠。
    uint64_t clean_changes;
    // 记录来自主区、日志、补零和校验补读的各段及其资源引用。
    std::vector<copy_buffer_t> read_vec;

    // Sync, write
    // 本阶段关联日志槽的首尾编号均加一保存，零表示还没有关联槽。
    uint64_t min_flushed_journal_sector, max_flushed_journal_sector;

    // Write
    // 为重定向写组合前置补零、用户数据和尾部补零三个向量段。
    struct iovec iov_zerofill[3];
    // Warning: must not have a default value here because it's written to before calling constructor in blockstore_write.cpp O_o
    // 保留删除后重建要恢复的原版本，最大值用作后继写已取消的标记。
    uint64_t real_version;
    // 限速小写从入队时开始计时，应答前扣除已经耗去的时间。
    timespec tv_begin;
    // Set on a deletion which dropped preceding unsynced writes of the same object,
    // see forget_unstable_before_delete()
    // 记录本次删除是否接管未同步旧写，完成或取消时须归还计数。
    bool forgot_unsynced;

    // Sync
    // 同步请求独占本批大写及小写和删除版本，续办时不再重新取全局列表。
    std::vector<obj_ver_id> sync_big_writes, sync_small_writes;
};

// 记录一个池当前用于清洁索引查找和列举的分片规则。
struct pool_shard_settings_t
{
    // 按条带分组取模所用的归置组总数。
    uint32_t pg_count;
    // 计算归置组之前划分条带位置的字节粒度。
    uint32_t pg_stripe_size;
};

// 高位存池号，低位存内部归置组号，零号组用于未分片的池。
typedef uint64_t pool_pg_id_t;

// 旧格式块存储实现统一接口，协调恢复、前台请求与后台日志刷回。
class blockstore_impl_t: public blockstore_i
{
    friend struct ::bs_test_t;
    // 持有设备描述符和各区字节布局，供数据、元数据与日志路径共用。
    blockstore_disk_t dsk;

    /******* OPTIONS *******/
    // 只读模式限制入队操作，并跳过启动丢弃和正常后台刷回。
    bool readonly = false;
    // It is safe to disable fsync() if drive write cache is writethrough
    // 分别控制数据、元数据和日志设备是否跳过显式同步。
    bool disable_data_fsync = false, disable_meta_fsync = false, disable_journal_fsync = false;
    // Enable if you want every operation to be executed with an "implicit fsync"
    // Suitable only for server SSDs with capacitors, requires disabled data and journal fsyncs
    // 指定哪些写入可在写完成时按已同步处理，默认仍需独立同步。
    int immediate_commit = IMMEDIATE_NONE;
    // 决定是否保留完整元数据区，关闭时按需读取元数据块。
    bool inmemory_meta = false;
    // Maximum and minimum flusher count
    // 刷写器构造时采用的协程并发上限和下限。
    unsigned max_flusher_count, min_flusher_count;
    // 按完成刷回的次数触发周期性日志裁剪，主动回收另有触发条件。
    unsigned journal_trim_interval;
    // Maximum queue depth
    // 限制同时进入写入流程的请求数，达到上限时后续写等待。
    unsigned max_write_iodepth = 128;
    // Enable small (journaled) write throttling, useful for the SSD+HDD case
    // 开启后可根据日志余量和目标设备能力延迟小写应答。
    bool throttle_small_writes = false;
    // Target data device iops, bandwidth and parallelism for throttling (100/100/1 is the default for HDD)
    // 目标每秒操作数用于估算每次写入的固定微秒成本。
    int throttle_target_iops = 100;
    // 以每秒兆二进制字节估算按写入长度产生的传输耗时。
    int throttle_target_mbs = 100;
    // 实际写深度超过目标并发时按比例提高限速参考耗时。
    int throttle_target_parallelism = 1;
    // Minimum difference in microseconds between target and real execution times to throttle the response
    // 目标耗时与实际耗时之差超过该微秒阈值才安排定时器。
    int throttle_threshold_us = 50;
    // Maximum writes between automatically added fsync operations
    // 按排队写数触发额外同步，零关闭这项按数量触发的机制。
    uint64_t autosync_writes = 128;
    // Log level (0-10)
    int log_level = 0;
    /******* END OF OPTIONS *******/

    // 注册到共享事件循环的消费者，驱动恢复与正常请求提交。
    struct ring_consumer_t ring_consumer;

    // 按池保存已发布的清洁分片规则，供查找和列表一致性检查使用。
    std::map<pool_id_t, pool_shard_settings_t> clean_db_settings;
    // 按池与归置组的组合键维护各自有序的清洁对象索引。
    std::map<pool_pg_id_t, blockstore_clean_db_t> clean_db_shards;
    // 记录按池汇总空间的池号，更新配置期间用临时值识别已移除的池。
    std::map<uint64_t, int> no_inode_stats;
    // 以完整节点号或只含池号的键累计逻辑空间字节数。
    std::map<uint64_t, uint64_t> inode_space_stats;
    // 元数据不常驻时按块连续存放内部有效位图和外部位图。
    uint8_t *clean_bitmaps = NULL;
    // 写入排队时即登记脏版本，回放、读取、稳定化和刷回共享此索引。
    blockstore_dirty_db_t dirty_db;
    // 保存尚需调度的请求指针，出队与实际设备完成可以发生在不同轮次。
    std::vector<blockstore_op_t*> submit_queue;
    // Reads waiting for their disk requests. They're out of submit_queue already, but we
    // still own their private state, including the read vector - see the destructor
    // 跟踪已离开提交队列但仍持有读向量的磁盘读请求。
    std::set<blockstore_op_t*> reads_in_flight;
    // 登记实例自行创建的请求，正常回调前解除登记，提前销毁时统一回收。
    std::set<blockstore_op_t*> own_ops;
    // 分别收集待同步的大写以及小写和删除，启动同步时移交给请求。
    std::vector<obj_ver_id> unsynced_big_writes, unsynced_small_writes;
    // 分别统计尚需预留日志的大写和未同步的非即时稳定写。
    int unsynced_big_write_count = 0, unstable_unsynced = 0;
    // Number of deletions which took over the durability of preceding unsynced writes but
    // aren't journaled themselves yet, see forget_unstable_before_delete()
    // 仍有删除接管前序旧写时阻止其他同步过早确认空批次。
    int unsynced_forgotten = 0;
    // 记录自动同步判断使用的排队写数，同步入队时归零。
    int unsynced_queued_ops = 0;
    // 按物理数据块编号跟踪已分配位置，读引用可能延迟旧块归还。
    allocator_t *data_alloc = NULL;
    // 清洁基准和稳定版本变化共同维护的逻辑占用块数。
    uint64_t used_blocks = 0;
    // 供局部重定向写复用的整块对齐零缓冲。
    uint8_t *zero_object = NULL;

    // 完整元数据常驻时保存按磁盘条目布局组织的区内镜像。
    void *metadata_buffer = NULL;

    // 维护环形日志位置、缓冲槽、扇区引用和有序完成记录。
    struct journal_t journal;
    // 负责把稳定版本合并回主区，并在引用允许时推进日志起点。
    journal_flusher_t *flusher;
    // 待刷回的稳定大写和删除数量，用于判断缺块时是否仍值得等待。
    int big_to_flush = 0;
    // 当前占用写深度的请求数，延迟应答期间仍计入其中。
    int write_iodepth = 0;
    // 决定脏项是否单独保存带引用计数的位图和校验数据。
    bool alloc_dyn_data = false;

    // clean data blocks referenced by read operations
    // 按物理块起始字节记录读者数量、延迟释放标志及刷回变化次数。
    std::map<uint64_t, used_clean_obj_t> used_clean_objects;

    // 前者汇总本轮活动，后者保存轮末结合事件环待办得到的停滞判断。
    bool live = false, queue_stall = false;
    // 借用上层事件环以申请提交槽、提交设备请求和安排完成通知。
    ring_loop_i *ringloop;
    // 借用定时器管理器，在小写限速到期后唤醒请求。
    timerfd_manager_t *tfd;

    // 停机查询用它避免重复追加同步，普通同步开始接管批次时清零。
    bool stop_sync_submitted;

    // 为提交辅助宏提供当前实例使用的提交槽申请入口。
    inline struct io_uring_sqe* get_sqe()
    {
        // 直接向共享事件环申请一个槽，空指针由调用路径转为等待。
        return ringloop->get_sqe();
    }

    // 允许元数据恢复器重建清洁索引、块分配和空间基数。
    friend class blockstore_init_meta;
    // 允许日志回放器恢复脏版本、日志游标和待刷回状态。
    friend class blockstore_init_journal;
    // 日志容量预检需要读取全局预留并登记等待和裁剪需求。
    friend struct blockstore_journal_check_t;
    // 刷写器调度依据实例的日志余量、写深度和并发设置。
    friend class journal_flusher_t;
    // 刷回协程需要更新对象位置、日志引用和延迟释放的数据块。
    friend class journal_flusher_co;

    // 设备打开后确定可用区间，并为元数据与日志建立缓存。
    void calc_lengths();
    // 按数据块字节位置定位清洁条目，再用字节偏移选择所需位图。
    uint8_t* get_clean_entry_bitmap(uint64_t block_loc, int offset);

    // 按对象所属池和归置组返回清洁索引分片引用。
    blockstore_clean_db_t& clean_db_shard(object_id oid);
    // 切换统计粒度时按指定池重建空间，真值表示逐节点统计。
    void recalc_inode_space_stats(uint64_t pool_id, bool per_inode);

    // Journaling
    // 为指定日志缓冲槽准备写入，并给请求登记对应的完成依赖。
    void prepare_journal_sector_write(int sector, blockstore_op_t *op);
    // 按零起始槽号推进日志已写边界，唤醒等待写出的刷回任务。
    void mark_not_dirty(int journal_sector);
    // 按提交序号接收日志完成事件，有序释放共享该批次的请求依赖。
    void handle_journal_write(ring_data_t *data, uint64_t flush_id);
    // 设备结果与期望值不符且无法继续时报告操作种类并退出。
    void disk_error_abort(const char *op, int retval, int expected);

    // Asynchronous init
    // 零到三推进恢复，四为专用刷回，十表示可以调度普通操作。
    int initialized;
    // 元数据初始化单个读缓冲的字节数，分批扫描时用于限制读取长度。
    int metadata_buf_size;
    // 元数据恢复阶段持有扫描断点，完成后由主循环销毁。
    blockstore_init_meta* metadata_init_reader;
    // 日志回放阶段持有环形读取和解析进度，结束后由主循环销毁。
    blockstore_init_journal* journal_init_reader;

    // 日志空间相关条件发生变化时递增，等待者保存旧值供比较。
    uint64_t wait_journal_counter = 0;
    // 更新日志等待计数并通知事件循环重新检查挂起请求。
    void wakeup_wait_journal();
    // 根据等待原因复查资源，必要时归还先前申请的裁剪需求。
    void check_wait(blockstore_op_t *op);
    // 原位构造请求通用状态，供普通排队和内部选择性同步使用。
    void init_op(blockstore_op_t *op);

    // Read
    // 组装可见版本的读取计划，返回可出队时仍可能有磁盘读在途。
    int dequeue_read(blockstore_op_t *read_op);
    // 归还整笔读持有的数据块引用，最后一个读者可释放已淘汰旧块。
    void release_clean(blockstore_op_t *op);
    // 释放读取计划中的临时缓冲和借用的动态数据。
    void release_read_vec(blockstore_op_t *read_op);
    // 在对象字节区间内寻找尚未被较新版本覆盖的缺口并逐段回调。
    void find_holes(std::vector<copy_buffer_t> & read_vec, uint32_t item_start, uint32_t item_end,
        std::function<int(int, bool, uint32_t, uint32_t)> callback);
    // 用一个候选版本覆盖读请求中的缺口，累计已满足的字节数。
    int fulfill_read(blockstore_op_t *read_op,
        uint64_t &fulfilled, uint32_t item_start, uint32_t item_end,
        uint32_t item_state, uint64_t item_version, uint64_t item_location,
        uint64_t journal_sector, uint8_t *csum, int *dyn_data);
    // 利用主区位图补足剩余读取区间，并为实际磁盘读登记块引用。
    bool fulfill_clean_read(blockstore_op_t *read_op, uint64_t & fulfilled,
        uint8_t *clean_entry_bitmap, int *dyn_data,
        uint32_t item_start, uint32_t item_end, uint64_t clean_loc, uint64_t clean_ver);
    // 为不完整校验块安排额外读取，区分清洁数据和日志记录的大写。
    int fill_partial_checksum_blocks(std::vector<copy_buffer_t> & rv, uint64_t & fulfilled,
        uint8_t *clean_entry_bitmap, int *dyn_data, bool from_journal, uint8_t *read_buf,
        uint32_t read_offset, uint32_t read_end, uint32_t item_start, uint32_t item_end);
    // 把日志读向两端补齐至校验边界，并返回实际读取区间和缓冲。
    int pad_journal_read(std::vector<copy_buffer_t> & rv, copy_buffer_t & cp,
        uint64_t dirty_offset, uint64_t dirty_end, uint64_t dirty_loc, uint8_t *csum_ptr, int *dyn_data,
        uint64_t offset, uint64_t submit_len, uint64_t & blk_begin, uint64_t & blk_end, uint8_t* & blk_buf);
    // 检查指定字节范围能否由现有读取计划和稀疏位图满足。
    bool read_range_fulfilled(std::vector<copy_buffer_t> & rv, uint64_t & fulfilled, uint8_t *read_buf,
        uint8_t *clean_entry_bitmap, uint32_t item_start, uint32_t item_end);
    // 按读向量下标准备校验块读取，必要时包含请求外的校验补齐部分。
    bool read_checksum_block(blockstore_op_t *op, int rv_pos, uint64_t &fulfilled, uint64_t clean_loc, bool padded);
    // 元数据未常驻时追加一次元数据块读取，返回目标条目动态区位置。
    uint8_t* read_clean_meta_block(blockstore_op_t *read_op, uint64_t clean_loc, int rv_pos);
    // 结合内部位图校验补齐后的数据向量，逐个报告不匹配的校验块。
    bool verify_padded_checksums(uint8_t *clean_entry_bitmap, uint8_t *csum_buf, uint32_t offset,
        iovec *iov, int n_iov, std::function<void(uint32_t, uint32_t, uint32_t)> bad_block_cb);
    // 按日志记录中的校验数组验证数据向量，向回调传递错误块信息。
    bool verify_journal_checksums(uint8_t *csums, uint32_t offset,
        iovec *iov, int n_iov, std::function<void(uint32_t, uint32_t, uint32_t)> bad_block_cb);
    // 按清洁条目或重定向写的动态数据布局选择校验依据。
    bool verify_clean_padded_checksums(blockstore_op_t *op, uint64_t clean_loc, uint8_t *dyn_data, bool from_journal,
        iovec *iov, int n_iov, std::function<void(uint32_t, uint32_t, uint32_t)> bad_block_cb);
    // 为指定来源和版本准备一段读取，内存日志可直接复制所需字节。
    int fulfill_read_push(blockstore_op_t *op, void *buf, uint64_t offset, uint64_t len,
        uint32_t item_state, uint64_t item_version);
    // 汇总异步读结果，最后一项完成后校验、解除引用并通知上层。
    void handle_read_event(ring_data_t *data, blockstore_op_t *op);

    // Write
    // 删除前检查能否接管同对象未同步旧写，并调整相关预留。
    bool forget_unstable_before_delete(blockstore_op_t *op, blockstore_dirty_db_t::iterator dirty_it);
    // 入队前确定版本、写入类型和依赖，返回假时请求已有处理结果。
    bool enqueue_write(blockstore_op_t *op);
    // 优先安排阻塞后续重建的稳定版本刷回，已在刷回的对象另行登记。
    void unshift_stable_flush(obj_ver_id ov);
    // 取消失败版本及同对象后继写，把指定错误传给受影响的请求。
    void cancel_all_writes(blockstore_op_t *op, blockstore_dirty_db_t::iterator dirty_it, int retval);
    // 检查写深度、日志预算与数据块余量，再准备写入或继续已有阶段。
    int dequeue_write(blockstore_op_t *op);
    // 为删除版本准备日志记录，后续沿用写入完成流程。
    int dequeue_del(blockstore_op_t *op);
    // 根据设备完成阶段推进写入、同步记账和可能延迟的应答。
    int continue_write(blockstore_op_t *op);
    // 检查请求登记的首尾槽范围，封闭已经写完且未再变脏的日志扇区。
    void release_journal_sectors(blockstore_op_t *op);
    // 核对数据写或同步的实际结果，最后一个依赖结束时推进请求阶段。
    void handle_write_event(ring_data_t *data, blockstore_op_t *op);
    // 为实例自建请求包装回调，确保提前销毁时仍能找到并回收它。
    void enqueue_own_op(blockstore_op_t *op);

    // Sync
    // 接管待同步版本，依次推进数据同步、大写日志登记和日志同步。
    int continue_sync(blockstore_op_t *op);
    // 确认本批版本已同步，更新预留并解除依赖此前大写的等待。
    void ack_sync(blockstore_op_t *op);

    // Stabilize
    // 按对象版本检查稳定化前提，拆出需等待或先同步的部分。
    int dequeue_stable(blockstore_op_t *op);
    // 继续稳定记录的日志写入及同步，完成后更新内存版本状态。
    int continue_stable(blockstore_op_t *op);
    // 将目标及所需前序版本标为稳定，回放时可额外清除被覆盖的旧项。
    void mark_stable(obj_ver_id ov, bool forget_dirty = false);
    // 声明按对象及版本上界稳定化的接口，当前旧格式源码未见对应实现。
    void stabilize_object(object_id oid, uint64_t max_ver);
    // 把选中的版本移交独立同步请求，当场结束时通过结果指针返回状态。
    blockstore_op_t* selective_sync(blockstore_op_t *op, int *retval);
    // 按逐版本判定结果拆分稳定化或回滚批次，并汇总各分支完成情况。
    int split_stab_op(blockstore_op_t *op, std::function<int(obj_ver_id v)> decider);

    // Rollback
    // 检查回滚目标之后的版本状态，分离可直接处理和需要等待的部分。
    int dequeue_rollback(blockstore_op_t *op);
    // 推进回滚记录写入和同步，确认后再撤销相应版本。
    int continue_rollback(blockstore_op_t *op);
    // 移除指定对象超过回滚目标的可撤销版本并修正未稳定记录。
    void mark_rolled_back(const obj_ver_id & ov);
    // 清理半开版本区间的日志引用和数据块，保留仍作清洁基准的位置。
    void erase_dirty(blockstore_dirty_db_t::iterator dirty_start, blockstore_dirty_db_t::iterator dirty_end, uint64_t clean_loc);
    // 释放脏项持有的动态位图及校验数据引用。
    void free_dirty_dyn_data(dirty_entry & e);
    // 归还读或刷回向量借用的动态数据，最后一份引用消失时回收。
    void free_dirty_dyn_data(copy_buffer_t & e);

    // List
    // 按对象和归置组范围合并版本，结果数组由调用者接收。
    void process_list(blockstore_op_t *op);

public:

    // 创建旧格式实例并注册事件消费者，返回时恢复流程仍可能尚未开始。
    blockstore_impl_t(blockstore_config_t & config, ring_loop_i *ringloop, timerfd_manager_t *tfd, bool mock_mode = false);
    // 按归属清理未完成请求和缓存，注销消费者并关闭设备。
    ~blockstore_impl_t();

    // 运行期更新可在线调整的参数，不重新打开设备。
    void parse_config(blockstore_config_t & config);
    // 初始化入口额外解析固定布局、缓存方式和设备同步约束。
    void parse_config(blockstore_config_t & config, bool init);

    // Reshard database for a pool
    // 按池启动清洁索引重分片，批量上限按对象计，零表示不限。
    void* reshard_start(pool_id_t pool, uint32_t pg_count, uint32_t pg_stripe_size, uint64_t chunk_limit);
    // 用上次交回的状态继续重分片，返回真后该状态指针失效。
    bool reshard_continue(void *reshard_state, uint64_t chunk_limit);

    // Event loop
    // 事件循环每轮调用，依次承担启动恢复、队列推进和后台刷回。
    void loop();

    // Returns true when blockstore is ready to process operations
    // (Although you're free to enqueue them before that)
    // 上层可提前排队，只有普通恢复收尾完成后才报告已启动。
    bool is_started();

    // Returns true when it's safe to destroy the instance. If destroying the instance
    // requires to purge some queues, starts that process. Should be called in the event
    // loop until it returns true.
    // 停机期间反复调用以检查队列和刷写活动，并按需补交同步。
    bool is_safe_to_stop();

    // Returns true if stalled
    // 查询上一轮是否既无活动也无事件环待办。
    bool is_stalled();

    // Submission
    // 接收由调用者持有至回调的请求，校验失败也经事件循环通知。
    void enqueue_op(blockstore_op_t *op);

    // Simplified synchronous operation: get object bitmap & current version
    // 同步查询可见位图和版本，两个输出均可省略，对象缺失返回不存在。
    int read_bitmap(object_id oid, uint64_t target_version, void *bitmap, uint64_t *result_version = NULL);

    // Unstable writes are added here (map of object_id -> version)
    // 按对象记录已同步但尚未稳定的版本，供稳定化与回滚推进。
    std::unordered_map<object_id, uint64_t> unstable_writes;

    // Get space usage statistics
    // 返回实例维护的空间字节表，键随池配置采用节点号或池级汇总值。
    const std::map<uint64_t, uint64_t> & get_inode_space_stats();

    // Set per-pool no_inode_stats
    // 指定关闭逐节点统计的池集合，增删池时重算相应空间。
    void set_no_inode_stats(const std::vector<uint64_t> & pool_ids);

    // Print diagnostics to stdout
    void dump_diagnostics();

    // Get diagnostic string for an operation
    std::string get_op_diag(blockstore_op_t *op);

    // 返回单个数据块的字节数，用于将块数换算为容量。
    inline uint32_t get_block_size() { return dsk.data_block_size; }
    // 返回磁盘布局确定的数据块总数。
    inline uint64_t get_block_count() { return dsk.block_count; }
    // 按逻辑占用块数推算剩余块数，实际分配还受在途块引用影响。
    inline uint64_t get_free_block_count() { return dsk.block_count - used_blocks; }
    // 旧格式接口在此返回磁盘对齐字节数。
    inline uint32_t get_bitmap_granularity() { return dsk.disk_alignment; }
    // 返回日志区域总字节长度，包含日志起始块。
    inline uint64_t get_journal_size() { return dsk.journal_len; }
    uint64_t get_live_entries();
    uint64_t get_live_memory();
    uint64_t get_garbage_entries();
    uint64_t get_garbage_memory();
};

} // namespace v1
