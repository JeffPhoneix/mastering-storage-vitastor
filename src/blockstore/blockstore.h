// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#pragma once

#ifndef _LARGEFILE64_SOURCE
#define _LARGEFILE64_SOURCE
#endif

#include <stdint.h>

#include <string>
#include <map>
#include <functional>

#include "object_id.h"
#include "ringloop.h"
#include "timerfd_manager.h"

// Default block size is 128 KB, current allowed range is 4K - 128M
// 未指定数据块大小时用 1 左移此位数，得到默认的 128 KiB。
#define DEFAULT_DATA_BLOCK_ORDER 17
// 数据块至少为 4 KiB，还须容纳至少八个位图粒度单元。
#define MIN_DATA_BLOCK_SIZE 4*1024
// 数据块大小须为二的幂，磁盘配置检查也用此上限约束日志块和元数据块。
#define MAX_DATA_BLOCK_SIZE 128*1024*1024
// 默认每个位图位覆盖 4096 字节，读写偏移和长度也按这一粒度对齐。
#define DEFAULT_BITMAP_GRANULARITY 4096

// 日志区至少需要 1 MiB，堆引擎还会检查缓冲区能否容纳最大的小写请求。
#define MIN_JOURNAL_SIZE 1024*1024

// 入队时用首尾操作码检查取值范围，默认的零值不能提交。
#define BS_OP_MIN 1
// 按对象和版本条件读取指定字节范围，并回传实际命中的版本。
#define BS_OP_READ 1
// 写入普通对象版本，后续可按版本稳定化或回滚。
#define BS_OP_WRITE 2
// 写入时直接赋予稳定状态，省去单独提交稳定化请求。
#define BS_OP_WRITE_STABLE 3
// 同步已完成的修改，调用方不能据此认定尚在执行的写也已完成。
#define BS_OP_SYNC 4
// 按输入数组逐对象确认截至目标版本的写入。
#define BS_OP_STABLE 5
// 普通删除可携带版本保护，避免删掉在目标版本之后重建的对象。
#define BS_OP_DELETE 6
// 按对象范围和 PG 条件列举版本，供副本对等检查或巡检使用。
#define BS_OP_LIST 7
// 按对象版本数组撤销目标版本之后的未稳定写入。
#define BS_OP_ROLLBACK 8
// 持久保留带版本的删除标记，让副本对等检查能区分已删除和数据缺失。
#define BS_OP_TOMBSTONE 9
// 范围检查包含墓碑操作，具体引擎仍可因不支持该能力而拒绝请求。
#define BS_OP_MAX 9

// 每个请求内嵌 256 字节供引擎放置跨事件循环保存的私有状态。
#define BS_OP_PRIVATE_DATA_SIZE 256

// 不启用立即提交，已完成的写仍可由后续同步请求集中处理。
#define IMMEDIATE_NONE 0
// 仅小写采用立即提交，堆引擎要求关闭日志和元数据的显式同步。
#define IMMEDIATE_SMALL 1
// 所有写均采用立即提交时，堆引擎还要求关闭数据区的显式同步。
#define IMMEDIATE_ALL 2

/*

All operations may be submitted in any order, because reads only see completed writes,
syncs only sync completed writes and writes don't depend on each other.

The only restriction is that the external code MUST NOT submit multiple writes for one
object in parallel. This is a natural restriction because `version` numbers are used though.

Blockstore opcode documentation:

## BS_OP_READ / BS_OP_WRITE / BS_OP_WRITE_STABLE

Read or write object data. WRITE_STABLE writes a version that doesn't require marking as stable.

Input:
- oid = requested object
- version = requested version.
  For reads:
  - version == 0: read the last stable version,
  - version == UINT64_MAX: read the last version,
  - otherwise: read the newest version that is <= the specified version
  - reads aren't guaranteed to return data from previous unfinished writes
  For writes:
  - if version == 0, a new version is assigned automatically
  - if version != 0, it is assigned for the new write if possible, otherwise -EINVAL is returned
- offset, len = offset and length within object. length may be zero, in that case
  read operation only returns the version / write operation only bumps the version
- buf = pre-allocated buffer for data (read) / with data (write). may be NULL if len == 0.
- bitmap = pointer to the new 'external' object bitmap data. Its part which is respective to the
  write request is copied into the metadata area bitwise and stored there.

Output:
- retval = number of bytes actually read/written or negative error number
  -EINVAL = invalid input parameters
  -ENOENT = requested object/version does not exist for reads
  -ENODATA = requested object/version is a tombstone
  -EEXIST = requested version to write already exists
  -ENOSPC = no space left in the store for writes
  -EAGAIN = temporary failure, operation should be retried (notably, writes may be retried
    after stabilizing some journaled entries and freeing up journal space)
  -EDOM = checksum error
- version = the version actually read or written

## BS_OP_DELETE

Delete an object.

Input:
- oid = requested object
- version = requested version. Treated the same as with BS_OP_WRITE, except that a delete
  is guarded: if the object's current head version is greater than `version`, the object
  was recreated above this delete and it's skipped (retval = 0). version = 0 means an
  unconditional delete

Output:
- retval = 0 or negative error number (-EINVAL, -EAGAIN)
- version = the version actually written (delete is initially written as an object version)

## BS_OP_TOMBSTONE

Write a versioned deletion marker (tombstone): an object version that records the object
as DELETED as of `version`. Unlike BS_OP_DELETE, which is physically removed from the
index once all older versions are garbage, a tombstone persists and is reported by
BS_OP_LIST in a dedicated tombstone section, so that "deleted" can be told apart from
"lost" after peering. Like a delete, a tombstone is stable immediately, it erases all
older versions of the object (they become garbage), and reads over it return -ENODATA.
A versioned tombstone is never removed by compaction; it is only erased by a newer
write or a newer tombstone over the same object.

Input:
- oid = requested object
- version = tombstone version. 0 = assign head_version + 1 automatically.
  A tombstone may only be written over a version strictly lower than itself; writing
  over an absent object (already deleted) is a no-op success, writing version <= the
  version already present returns -EEXIST for data heads.

Output:
- retval = 0, -EEXIST or negative error number (-EINVAL, -EAGAIN, -ENOSPC)
- version = the tombstone version actually written

## BS_OP_SYNC

Make sure all previously issued modifications reach physical media.

Input: Nothing except opcode
Output:
- retval = 0 or negative error number (-EINVAL, -EAGAIN)

## BS_OP_STABLE / BS_OP_ROLLBACK

Mark objects as stable / rollback previous unstable writes.

Input:
- len = count of obj_ver_id's to stabilize or rollback
  - stabilize: all object versions up to the requested version of each object are marked as stable
  - rollback: all objects are rolled back to the requested stable versions
- buf = pre-allocated obj_ver_id array <len> units long

Output:
- retval = 0 or negative error number (-ENOENT if no such version for stabilize)

## BS_OP_LIST

Get a list of all objects in this Blockstore.

Input:
- pg_alignment = PG alignment
- pg_count = PG count or 0 to list all objects
- pg_number = PG number
- list_stable_limit
  it's guaranteed that dirty objects are returned from the same interval,
  i.e. from (min_oid .. min(max_oid, max(returned stable OIDs)))
- min_oid = min inode/stripe or 0 to list all objects
- max_oid = max inode/stripe or 0 to list all objects

Output:
- retval = total obj_ver_id count or negative error number
  -ENOMEM = could not allocate memory for the listing
  -EAGAIN = pool sharding settings are incorrect, please reshard and retry
- version = stable obj_ver_id count
- buf = obj_ver_id array allocated by the blockstore. Stable versions come first.
  You must free it yourself after usage with free().
- tombstone_count = number of trailing obj_ver_id entries which are versioned tombstones
  (deleted markers). The reply layout is [stable][unstable][tombstones]: entries in
  buf[retval-tombstone_count .. retval) are tombstones. When list_stable_limit is set,
  the page ends at its last stable oid: unstable and tombstone entries beyond it are
  cut, so a limited listing may omit tombstones. Consumers that must see every
  tombstone (peering) have to list without a limit.
  Output includes all objects for which (((inode + stripe / <PG alignment>) % <PG count>) == <PG number>).

*/

// 调用方持有请求直到完成回调，同一对象的多笔写须由上层串行提交。
struct __attribute__ ((visibility("default"))) blockstore_op_t
{
    // operation
    // 操作码决定联合体、缓冲区和返回值的含义，提交前必须填入有效值。
    uint64_t opcode = 0;
    // finish callback
    // 引擎填好结果后以原请求指针通知调用方，回调可以接管结果并释放请求。
    std::function<void (blockstore_op_t*)> callback;
    // 两组参数共用内存，列举完成时写回的稳定项数量会覆盖部分输入范围。
    union __attribute__((__packed__))
    {
        // R/W
        // 单对象读写和删除使用这一组字段，批量稳定化与回滚也借用其中的长度。
        struct __attribute__((__packed__))
        {
            // 由 inode 和条带位置共同定位本地对象。
            object_id oid;
            // 读时限定版本，写时零值请求自动分配，完成后返回实际版本，列举时则返回稳定项数。
            uint64_t version;
            // 对象内的起始字节偏移必须小于数据块大小并按位图粒度对齐。
            uint32_t offset;
            // 读写按字节计且不可越过块尾，稳定化与回滚按缓冲区中的对象版本对数计。
            uint32_t len;
        };
        // List
        // 列举同时限定对象键范围和分片，堆引擎要求两端属于同一个非零存储池。
        struct __attribute__((__packed__))
        {
            // 列举起点包含此对象，副本对等检查把它设为该池的最小对象键。
            object_id min_oid;
            // 列举终点包含此对象，覆盖整个池时条带上界取最大无符号值。
            object_id max_oid;
            // 用条带字节位置除以这一对齐大小，再按 PG 数取模确定所属分片。
            uint32_t pg_alignment;
            // 传入当前生效的 PG 总数，旧引擎允许零表示不限分片，堆引擎拒绝零值。
            uint32_t pg_count;
            // 请求使用从零开始的下标，OSD 提交前将从一开始的 PG 编号减一。
            uint32_t pg_number;
            // 非零时按稳定项分页并裁剪超出页尾的其他版本，对等检查取零以免漏掉墓碑。
            uint32_t list_stable_limit;
        };
    };
    // BS_OP_LIST output: count of trailing tombstone entries (see BS_OP_LIST docs)
    // 列举成功后从总项数减去此值，即为结果数组中第一条墓碑的下标。
    uint64_t tombstone_count = 0;
    // 读写缓冲区和批量版本数组由调用方提供，列举结果由引擎分配并交调用方用 free 释放。
    uint8_t *buf = NULL;
    // 可选的外部对象位图，写入时更新相应范围，读取时接收命中版本的位图。
    uint8_t *bitmap = NULL;
    // 负值表示错误，成功读写返回字节数，列举返回含墓碑在内的对象版本总数。
    int64_t retval = 0;

    // 引擎在这里原地构造等待状态和在途计数，正常完成时先析构再交还请求。
    uint8_t private_data[BS_OP_PRIVATE_DATA_SIZE];
};

// OSD 将合并后的配置转成字符串键值表，工厂和具体引擎分别解析所需选项。
typedef std::map<std::string, std::string> blockstore_config_t;

// OSD 通过此接口驱动本地恢复、对象操作和停机排空，具体盘面布局由实现持有。
class __attribute__((visibility("default"))) blockstore_i
{
public:
    // 按配置创建使用给定事件循环和定时器的实例，调用方还需检查初始化是否完成。
    static blockstore_i* create(blockstore_config_t & config, ring_loop_i *ringloop, timerfd_manager_t *tfd);

    // 允许 OSD 经基类指针销毁具体引擎，正常停机应先等到可以安全停止。
    virtual ~blockstore_i() = default;

    // Update configuration
    // 将更新后的配置交给现有实例处理，调用此接口不会重新选择引擎。
    virtual void parse_config(blockstore_config_t & config) = 0;

    // Reshard database for a pool in chunks
    // MUST be called only when nobody makes any modifications to the DB for this pool
    // 按新 PG 数和条带字节数重排池索引，分批预算按对象计，零表示不限，返回空表示无需续做。
    virtual void* reshard_start(pool_id_t pool, uint32_t pg_count, uint32_t pg_stripe_size, uint64_t chunk_limit) = 0;
    // 传回上轮保留的状态继续搬移，返回真时新分片已发布且状态已释放。
    virtual bool reshard_continue(void *reshard_state, uint64_t chunk_limit) = 0;

    // Event loop
    // 事件循环先推进启动恢复，就绪后再驱动排队请求和后台刷盘。
    virtual void loop() = 0;

    // Returns true when blockstore is ready to process operations
    // (Although you're free to enqueue them before that)
    // 两种引擎均以初始化状态到达 10 为就绪信号，OSD 据此继续启动。
    virtual bool is_started() = 0;

    // Returns true when blockstore is stalled
    // 返回引擎记录的停滞状态，供上层判断当前循环能否继续推进请求。
    virtual bool is_stalled() = 0;

    // Returns true when it's safe to destroy the instance. If destroying the instance
    // requires to purge some queues, starts that process. Should be called in the event
    // loop until it returns true.
    // 检查排队工作和后台刷盘，必要时发起停机同步，返回假时须继续驱动事件循环。
    virtual bool is_safe_to_stop() = 0;

    // Submission
    // 提交后保留请求及关联缓冲区直至回调，参数校验失败也通过回调报告。
    virtual void enqueue_op(blockstore_op_t *op) = 0;

    // Simplified synchronous operation: get object bitmap & current version
    // 同步按版本上限查询，可省略位图或版本输出，堆引擎用 -ENODATA 区分墓碑与普通缺失。
    virtual int read_bitmap(object_id oid, uint64_t target_version, void *bitmap, uint64_t *result_version = NULL) = 0;

    // Get per-inode space usage statistics
    // 借用引擎维护的空间统计表，键为 inode，值为已占用的数据区字节数。
    virtual const std::map<uint64_t, uint64_t> & get_inode_space_stats() = 0;

    // Set per-pool no_inode_stats
    // 指定不逐 inode 记账的池，堆引擎将这些池的空间占用汇总到各池零号 inode。
    virtual void set_no_inode_stats(const std::vector<uint64_t> & pool_ids) = 0;

    // Print diagnostics to stdout
    virtual void dump_diagnostics() = 0;

    // Get diagnostic string for an operation
    virtual std::string get_op_diag(blockstore_op_t *op) = 0;

    // 返回单个数据块的字节数，用于换算容量及限制对象内读写范围。
    virtual uint32_t get_block_size() = 0;
    // 返回数据区可容纳的完整数据块总数。
    virtual uint64_t get_block_count() = 0;
    // 从总块数扣除已分配的数据块，结果按块计。
    virtual uint64_t get_free_block_count() = 0;

    // 返回日志或缓冲区的字节容量，OSD 据此限制自动同步前积累的写入数。
    virtual uint64_t get_journal_size() = 0;

    // 返回位图每一位覆盖的字节数，供上层换算位图长度和对齐边界。
    virtual uint32_t get_bitmap_granularity() = 0;

    // 堆引擎返回扣除垃圾后的有效条目数，旧引擎返回已用数据块数。
    virtual uint64_t get_live_entries() = 0;
    // 按字节统计有效元数据内存，旧引擎按各固定表分片的键值项大小估算。
    virtual uint64_t get_live_memory() = 0;
    // 堆引擎统计垃圾条目，旧引擎在此报告脏版本索引的条目数。
    virtual uint64_t get_garbage_entries() = 0;
    // 按字节报告垃圾条目内存，旧引擎按脏版本记录和索引开销估算。
    virtual uint64_t get_garbage_memory() = 0;

    // Whether this store persists tombstones (BS_OP_TOMBSTONE), enabling two-phase deletes
    // 默认不支持持久墓碑，堆引擎覆盖为真，OSD 还会结合 PG 活跃状态决定是否启用。
    virtual bool supports_tombstones() { return false; }
};
