// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include <map>
#include <vector>
#include <algorithm>
#include <stdint.h>

#include "cpp-btree/btree_map.h"
#include "../util/robin_hood.h"

#include "object_id.h"
#include "osd_ops.h"
#include "pg_states.h"
#include <set>

// 对象版本的高 48 位保存 PG 纪元，低位留给纪元内的版本递增。
#define PG_EPOCH_BITS 48

// 描述一份对象数据或删除标记实际落在哪个节点、占哪个角色。
struct pg_obj_loc_t
{
    // 纠删码分片从零编号，复制对象清单中的角色固定为零。
    uint64_t role;
    // 保存实际持有者，即使它已经不在当前写集合中。
    osd_num_t osd_num;
    // 位置标志区分过期、损坏、不一致和墓碑，零表示未标记异常。
    uint32_t loc_bad; // LOC_OUTDATED / LOC_CORRUPTED / LOC_INCONSISTENT / LOC_TOMB
};

// 按位置顺序保存对象布局，向量内容及顺序共同决定状态字典的键。
typedef std::vector<pg_obj_loc_t> pg_osd_set_t;

// 布局相同的对象共享读目标和异常状态，在途请求可继续持有该条目。
struct pg_osd_set_state_t
{
    // (role -> osd_num_t) map, as in pg.target_set and pg.cur_set
    // 复制池顺排可选节点，纠删码池按角色取节点，空槽用零表示。
    std::vector<osd_num_t> read_target;
    // full OSD set including additional OSDs where the object is misplaced
    // 保留读路径跳过的旧位置，后续删除和迁移仍需找到它们。
    pg_osd_set_t osd_set;
    // 记录这组位置对应的对象状态位，可同时包含墓碑和错位。
    uint64_t state = 0;
    // 统计仍通过对象索引指向此布局的对象数。
    uint64_t object_count = 0;
    // 在途操作持有的引用也归零后，才可删除已无对象的字典项。
    uint64_t ref_count = 0;
};

// 保存一个 OSD 返回的三段版本清单，所有长度均以条目计。
struct pg_list_result_t
{
    // 成功回调把缓冲区交给协商上下文，归并结束或结果作废时释放。
    obj_ver_id *buf = NULL;
    // 总数包含稳定数据、未稳定数据和末尾墓碑。
    uint64_t total_count;
    // 开头连续的稳定数据条目数，不含另行计数的墓碑。
    uint64_t stable_count;
    // trailing tombstone entries (reply layout is [stable][unstable][tombstones])
    // 末尾删除标记的条目数，归并时按稳定版本参与选择。
    uint64_t tombstone_count = 0;
};

// 协商和写队列只需保存操作指针，操作实体由 OSD 请求路径管理。
struct osd_op_t;

// 一轮 PG 协商的临时上下文，重协商时可复用仍在线节点的清单。
struct pg_peering_state_t
{
    // osd_num -> list result
    // 按节点登记尚未完成的 LIST，防止重复提交并支持改写取消回调。
    std::map<osd_num_t, osd_op_t*> list_ops;
    // 节点成功返回后在此交接清单，空清单也算已收到结果。
    std::map<osd_num_t, pg_list_result_t> list_results;
    // 用池编号限制 LIST 的 inode 范围并查找分组配置。
    pool_id_t pool_id = 0;
    // 保存从一开始的 PG 编号，本地存储列举时再减一。
    pg_num_t pg_num = 0;
    // 锁协调已允许列举，禁用 PG 锁时也可直接置位。
    bool locked = false;
    // 当前参与节点均有结果后置位，计算仍须等事件循环允许继续。
    bool lists_done = false;
};

// 用具体分片和所在节点标识一条独立的回滚或稳定化记录。
struct obj_piece_id_t
{
    // 保留条带低位角色，避免同一节点上的不同分片共用版本边界。
    object_id oid;
    // 同一角色迁移前后的两个持有者需要分别处理。
    osd_num_t osd_num;
};

// 记录同步后待删除的具体副本及对应版本，也用于传递删除请求。
struct obj_ver_osd_t
{
    // crosses the wire (SEC_DELETE payload) - keep uint64
    // 目标节点编号随删除载荷传输，字段宽度固定为 64 位。
    uint64_t osd_num;
    // 删除指向原位置的分片，纠删码角色编码在条带低位。
    object_id oid;
    // 携带排入清理列表时记录的对象版本。
    uint64_t version;
};

// 一处副本可同时需要撤销过新写入和稳定保留下来的版本。
struct flush_action_t
{
    // 两个开关分别控制是否向该节点的回滚表和稳定化表追加条目。
    bool rollback = false, make_stable = false;
    // 前者是要稳定的版本，后者是回滚后允许保留的最高本地版本。
    uint64_t stable_to = 0, rollback_to = 0;
    // 编入当前批次即置位，等待纪元上报期间也可能尚未发出请求。
    bool submitted = false;
};

// 删除尚未完成同步时，为同一对象的重建保留版本下限。
struct pg_del_t
{
    // 新建对象分配版本时须考虑这次删除已经占用的版本号。
    uint64_t ver = 0; // recreation floor: the version the delete consumed
    // 记录设置下限时的删除序号，供同步完成时区分后来的删除。
    uint64_t seq = 0; // osd_t::sync_del_seq at the moment this floor was armed
};

// PG 持有一批按节点拆分的版本修正请求，直至全部子请求收尾。
struct pg_flush_batch_t
{
    // 每个节点收到一组分片及其回滚保留上限。
    std::map<osd_num_t, std::vector<obj_ver_id>> rollback_lists;
    // 按节点汇集需要确认稳定的分片版本。
    std::map<osd_num_t, std::vector<obj_ver_id>> stable_lists;
    // 0 while the batch waits for its epoch to be reported
    // 分别统计发出的子请求、已完成的子请求和其中的失败数。
    int flush_ops = 0, flush_done = 0, flush_errors = 0;
    // 按动作条目计数，同一分片既回滚又稳定时累计两次。
    int flush_objects = 0;
};

// 主 OSD 用此对象贯穿 PG 协商、读写、版本修正和后台恢复。
struct pg_t
{
    // 主阶段与附加异常位共用此字段，带异常位的 PG 仍可能活跃。
    int state = 0;
    // 池的冗余方案决定按副本数还是不同分片角色数判断完整性。
    uint64_t scheme = 0;
    // 依次为当前在线目标数、配置宽度、激活所需最少成员数和数据恢复门槛。
    uint64_t pg_cursize = 0, pg_size = 0, pg_minsize = 0, pg_data_size = 0;
    // 与 PG 编号合用，定位所属池的配置和历史。
    pool_id_t pool_id = 0;
    // 池内从一开始的分组编号，异步完成时据此重新查找 PG。
    pg_num_t pg_num = 0;
    // 按逻辑对象统计布局正常数和总数，同一对象的多个版本不重复计数。
    uint64_t clean_count = 0, total_count = 0;
    // 激活后核实本地存储及当前对端均支持墓碑，才允许两阶段删除。
    bool enable_tombstones = false;
    // 禁用本组的新锁请求，已有的对端锁仍需清退。
    bool disable_pg_locks = false;
    // epoch number - should increase with each non-clean activation of the PG
    // 依次保存本地纪元、已确认上报的纪元和已发起上报的纪元。
    uint64_t epoch = 0, reported_epoch = 0, reporting_epoch = 0;
    // target history and all potential peers
    // 记录后续协商必须检查的历史集合，也包括待稳定目标版本的持有者。
    std::vector<std::vector<osd_num_t>> target_history;
    // 列出可能仍有本组数据的节点，范围可超过当前配置目标。
    std::vector<osd_num_t> all_peers;
    // next scrub time
    // 下次巡检的时间戳以秒计，零表示尚未排定。
    uint64_t next_scrub = 0;
    // recovery is paused after errors until recovery_retry_us (CLOCK_MONOTONIC)
    // 前者为单调时钟上的重试时刻，后者为退避间隔，单位均为微秒。
    uint64_t recovery_retry_us = 0, recovery_backoff_us = 0;
    // 上报状态时据此携带历史变更，上报失败可重新标记待提交。
    bool history_changed = false;
    // peer list from the last peering event
    // 本轮可参与列举的节点包括在线的历史持有者。
    std::vector<osd_num_t> cur_peers;
    // dead_peers = all_peers - cur_peers
    // 暂时无法取得清单的潜在持有者，重新上线后需重新核对。
    std::vector<osd_num_t> dead_peers;
    // target_set is the "correct" peer OSD set for this PG
    // 按配置槽位记录期望布局，节点掉线不会从这里删除其编号。
    std::vector<osd_num_t> target_set;
    // cur_set is the current set of connected peer OSDs for this PG
    // cur_set = (role => osd_num or 0 if missing). role numbers begin with zero
    // 写入使用的实际槽位集合，离线目标保留零占位以维持角色下标。
    std::vector<osd_num_t> cur_set;
    // locked peer list => pg state reported to the peer
    // 按对端记录已协调的 PG 状态，解锁成功后移除对应节点。
    std::map<osd_num_t, uint64_t> lock_peers;
    // 统计锁协调期间的占用和未完成锁请求，非零时不能结束停组。
    int inflight_locks = 0;
    // 锁操作失败后等待定时器重试，期间避免立即重复发起协调。
    bool lock_waiting = false;
    // same thing in state_dict-like format
    // 将当前非零目标槽转换为位置记录，保留各自的槽位编号。
    pg_osd_set_t cur_loc_set;
    // moved object map. by default, each object is considered to reside on cur_set.
    // this map stores all objects that differ.
    // it may consume up to ~ (raw storage / object size) * 24 bytes in the worst case scenario
    // which is up to ~192 MB per 1 TB in the worst case scenario
    // 以完整位置向量复用状态，异常对象索引只保存指向字典值的指针。
    std::map<pg_osd_set_t, pg_osd_set_state_t> state_dict;
    // 单独累计带损坏标记的对象，损坏可与其他分类并存。
    uint64_t corrupted_count;
    // 分别按对象编号索引不一致、不完整、错位、降级和墓碑对象。
    btree::btree_map<object_id, pg_osd_set_state_t*> inconsistent_objects, incomplete_objects, misplaced_objects, degraded_objects, tomb_objects;

    // 同一对象的分片动作按键相邻，组批时可在对象边界停下。
    std::map<obj_piece_id_t, flush_action_t> flush_actions;
    // 新位置的数据完成同步后，再清理这些留在旧节点的副本。
    std::vector<obj_ver_osd_t> copies_to_delete_after_sync;
    // ver_override is only for EC to prevent reading the newest version
    // when it's not target or not fully written yet (set from peering and write only)
    // 以去角色对象编号限制读取版本，协商回滚完成后按对象解除。
    btree::btree_map<object_id, uint64_t> ver_override;
    // temporary delete versions saved until the delete is fsynced to prevent
    // recreating the object below the delete version, cleaned up on fsync
    // 删除尚未同步时按对象保留版本下限及其生效序号。
    robin_hood::unordered_map<object_id, pg_del_t> del_version;
    // objects with fsync-pending deletes or tombstones
    // 以删除序号区分本次同步覆盖的操作和随后新增的删除。
    robin_hood::unordered_map<object_id, uint64_t> unsynced_deletes;
    // 指向正在收集清单的上下文，分类完成或取消协商后置空。
    pg_peering_state_t *peering_state = NULL;
    // 等待纪元上报或子请求完成的批次都会阻止停组和重新协商。
    pg_flush_batch_t *flush_batch = NULL;

    // 计入尚在写队列中的请求，归零后才可通过请求排空检查。
    int inflight = 0; // including write_queue
    // 按对象排列等待中的操作，版本修正完成后可找到该对象的队首。
    std::multimap<object_id, osd_op_t*> write_queue;

    // 注册对象的实际布局并返回共享状态，跨异步阶段持有时需另记引用。
    pg_osd_set_state_t* add_object_to_state(const object_id oid, const uint64_t state, const pg_osd_set_t & osd_set);
    // 消费已收齐的 LIST，重建分类和版本修正计划并释放协商上下文。
    void calc_object_states(int log_level);
    void print_state();
    // 停组要求请求、锁操作、对端锁记录和版本修正批次全部排空。
    bool can_stop();
    // 重新协商只等待在途请求和版本修正批次结束。
    bool can_repeer();
    // 此处仅声明成员接口，实际请求收尾由 osd_t::rm_inflight(pg_t &) 推进。
    void rm_inflight();
};

// 为位置向量提供有序比较，使状态字典能区分状态、角色和节点。
inline bool operator < (const pg_obj_loc_t &a, const pg_obj_loc_t &b)
{
    // 先比较位置标志，标志相同时才依次比较角色和实际持有者。
    return a.loc_bad < b.loc_bad ||
        a.loc_bad == b.loc_bad && a.role < b.role ||
        a.loc_bad == b.loc_bad && a.role == b.role && a.osd_num < b.osd_num;
}

// 逐位置汇总版本时，只有分片编号和节点都相同才能合并。
inline bool operator == (const obj_piece_id_t & a, const obj_piece_id_t & b)
{
    // 对象编号保留角色位，避免把同节点的其他角色算作同一份数据。
    return a.oid == b.oid && a.osd_num == b.osd_num;
}

// 让回滚和稳定化动作先按分片排列，再按持有节点排列。
inline bool operator < (const obj_piece_id_t & a, const obj_piece_id_t & b)
{
    // 同一分片在多个节点上的待办动作必须保留为不同键。
    return a.oid < b.oid || a.oid == b.oid && a.osd_num < b.osd_num;
}

namespace std
{
    // 为位置向量提供按顺序组合的哈希，当前有序状态字典使用位置比较。
    template<> struct hash<pg_osd_set_t>
    {
        // 只混合角色和节点，位置异常标志不参与这个哈希值。
        inline size_t operator()(const pg_osd_set_t &s) const
        {
            // 空位置集合的哈希从零开始。
            size_t seed = 0;
            // 依次纳入各位置，使同一组节点的不同角色排列影响结果。
            for (auto e: s)
            {
                // Copy-pasted from spp::hash_combine()
                // 先把分片角色混入此前所有位置的累计值。
                seed ^= (e.role + 0xc6a4a7935bd1e995 + (seed << 6) + (seed >> 2));
                // 再加入持有者编号，区分相同角色落在不同节点的布局。
                seed ^= (e.osd_num + 0xc6a4a7935bd1e995 + (seed << 6) + (seed >> 2));
            }
            return seed;
        }
    };

    // 为逐分片、逐节点的版本汇总表提供与相等判断一致的哈希。
    template<> struct hash<obj_piece_id_t>
    {
        // 同一位置的各个版本共用一个键，版本号留在汇总值中。
        inline size_t operator()(const obj_piece_id_t &s) const
        {
            // 先取含角色位的对象编号哈希。
            size_t seed = std::hash<object_id>()(s.oid);
            // Copy-pasted from spp::hash_combine()
            // 再混入实际节点编号，使迁移前后的副本可分别汇总。
            seed ^= (s.osd_num + 0xc6a4a7935bd1e995 + (seed << 6) + (seed >> 2));
            return seed;
        }
    };
}
