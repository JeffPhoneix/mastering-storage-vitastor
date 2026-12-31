// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#pragma once

#include <sys/types.h>
#include <time.h>
#include <sys/ioctl.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
#include <malloc.h>
#include <arpa/inet.h>
#include <malloc.h>

#include <set>
#include <deque>

#include "blockstore.h"
#include "ringloop.h"
#include "timerfd_manager.h"
#include "osd_peering_pg.h"
#include "messenger.h"
#include "etcd_state_client.h"

// 以下位可组合在 peering_state 中，加载位表示尚在获取集群 PG 配置。
#define OSD_LOADING_PGS 0x01
// 仍有 PG 需要收集成员列表或计算对象状态。
#define OSD_PEERING_PGS 0x04
// 活动 PG 仍有待回滚或稳定的版本，恢复扫描需等整理结束。
#define OSD_FLUSHING_PGS 0x08
// 允许事件循环继续挑选降级、错位或墓碑清理任务。
#define OSD_RECOVERING 0x10
// 有校验工作需要事件循环继续推进。
#define OSD_SCRUBBING 0x20

// 内部请求使用零号来源，完成时直接回调而不走网络回复。
#define SELF_CLIENT 0

// 自动同步周期按秒配置，超过一小时回退到默认值。
#define MAX_AUTOSYNC_INTERVAL 3600
// 没有另行指定时，每五秒尝试一次自动同步。
#define DEFAULT_AUTOSYNC_INTERVAL 5
// 默认按未稳定写入次数触发同步，启动时还会受日志容量约束。
#define DEFAULT_AUTOSYNC_WRITES 128
// 恢复并发、校验并发和恢复同步批量共用这个配置上限。
#define MAX_RECOVERY_QUEUE 2048
// 恢复深度无效时只允许一个对象在途。
#define DEFAULT_RECOVERY_QUEUE 1
// 默认在同类任务中选取一批对象后轮换到其他 PG。
#define DEFAULT_RECOVERY_PG_SWITCH 128
// 延迟提交模式下，默认每完成十六次恢复尝试一次同步。
#define DEFAULT_RECOVERY_BATCH 16
// A PG's recovery pauses after an error, the pause doubles up to the maximum
// 首次恢复失败后，所属 PG 至少暂停一百万微秒。
#define RECOVERY_RETRY_MIN_US 1000000
// 连续失败的指数退避最多延长到六千万微秒。
#define RECOVERY_RETRY_MAX_US 60000000

//#define OSD_STUB

// 用所在 OSD 和分片对象共同标识一条待稳定版本记录。
struct osd_object_id_t
{
    // 区分同一对象在不同存储节点上的副本。
    osd_num_t osd_num;
    // 对象键包含镜像编号和条带位置，纠删码分片还带角色位。
    object_id oid;
};

// 降级恢复优先补齐缺少的有效分片或副本。
#define OSD_REC_DEGRADED 0
// 再均衡负责把错位对象移向当前目标集合。
#define OSD_REC_MISPLACED 1
// 墓碑清理单独扫描已删除对象的遗留记录。
#define OSD_REC_TOMBSTONE 2
// 三类任务分别保存 PG 和对象扫描游标。
#define OSD_REC_MAX 3

// 一个在途对象对应一条恢复记录，完成后从 recovery_ops 移除。
struct osd_recovery_op_t
{
    // OSD_REC_*: 0 = degraded (recovery), 1 = misplaced (rebalance), 2 = tombstone cleanup
    // 任务类别决定提交内部恢复写还是墓碑清理请求。
    int kind = 0;
    // 用逻辑对象键去重，避免同时派发两笔针对同一对象的恢复。
    object_id oid = { 0 };
    // 保留内部主请求，正常完成或 OSD 析构时负责回收。
    osd_op_t *osd_op = NULL;

    // OSD_REC_FORGET fields
    // 墓碑清理按阶段持有发往各成员的子请求。
    std::vector<osd_op_t*> subops;
    // 已结束数包含失败项，失败数另计供阶段结束时判断。
    int subops_done = 0, subops_failed = 0;
    // 当前阶段应收齐的回调数，达到后才能推进清理。
    int subops_expected = 0;
    // 记录本轮要清理的墓碑版本，供分片操作核对。
    uint64_t tomb_ver = 0;
    // 保存选中时的对象位置状态，恢复执行时检查它是否已被替换。
    pg_osd_set_state_t *state = NULL;
};

// Posted as /osd/inodestats/$osd, then accumulated by the monitor
#define INODE_STATS_READ 0
#define INODE_STATS_WRITE 1
#define INODE_STATS_DELETE 2
struct inode_stats_t
{
    uint64_t op_sum[3] = { 0 };
    uint64_t op_count[3] = { 0 };
    uint64_t op_bytes[3] = { 0 };
};

// 一项位图查询把目标分片及版本与链读结果区中的位置关联起来。
struct bitmap_request_t
{
    // 按目标 OSD 排序后，同一节点的多个查询可合成一个子请求。
    osd_num_t osd_num;
    // 指明父链中的镜像、条带及需要读取的分片。
    object_id oid;
    // 限定本次位图查询使用的对象版本。
    uint64_t version;
    // 借用主请求的位图存储区，收到结果后直接写入对应层和角色。
    void *bmp_buf;
};

// 先聚合同一 OSD 的查询，再按对象键排列组内条目。
inline bool operator < (const bitmap_request_t & a, const bitmap_request_t & b)
{
    // 版本和目标缓冲不参与排序，回调靠排列后的条目找回写入位置。
    return a.osd_num < b.osd_num || a.osd_num == b.osd_num && a.oid < b.oid;
}

// 一层快照至多生成一个数据读取区间，区间内部仍可能有被子层覆盖的粒度。
struct osd_chain_read_t
{
    // 从零开始的链下标，零指向客户端请求的镜像。
    int chain_pos;
    // 实际提供这一段数据的镜像编号。
    inode_t inode;
    // 相对当前逻辑条带起点的字节偏移及读取字节数。
    uint32_t offset, len;
};

// 条带描述同时携带分片区间、数据、位图及读错误信息。
struct osd_rmw_stripe_t;

struct recovery_stat_t
{
    uint64_t count, usec, bytes;
};

// 从端按 PG 保存主端授予的状态，供副本访问和本地读核验。
struct osd_pg_lock_t
{
    // 持锁的主 OSD 编号，连接断开时按此编号撤销对应记录。
    osd_num_t primary_osd = 0;
    // 主端通告的 PG 状态位，本地复制读只接受特定的活动状态组合。
    uint64_t state = 0;
};

// 跟踪已派发同步快照对逻辑对象的引用，协调后来的删除。
struct osd_stab_ref_t
{
    // 尚未释放的稳定化引用数，归零后才允许等待的删除继续。
    uint32_t refs = 0;
    // 同一对象的删除已由写队列串行化，这里只保留正在等待的队首。
    osd_op_t *waiting_op = NULL;
};

struct osd_test_fixture_t;
// 主请求的私有上下文跨越多轮子操作回调，保存 PG 和状态机进度。
struct osd_primary_op_data_t;

// 单个 OSD 连接集群状态、网络消息与本地存储，并协调主端和副本操作。
class osd_t
{
    friend struct osd_test_fixture_t;
    friend struct chaos_t;

    // config

    // 分别保存命令行、文件、全局及单节点配置，最后一个对象是合并结果。
    json11::Json::object cli_config, file_config, etcd_global_config, etcd_osd_config, config;
    // 续租间隔以秒计，也参与计算状态键租约的生存时间。
    uint64_t etcd_report_interval = 5;
    // 向集群上报统计信息的周期，单位为秒。
    uint64_t etcd_stats_interval = 30;

    // 拦截只读白名单外的操作，并暂停后台版本整理和恢复。
    bool readonly = false;
    // 本机在握手、节点状态键和 PG 成员集合中的统一编号。
    osd_num_t osd_num = 1; // OSD numbers start with 1
    // 决定是否应用主端 PG 配置并承担主端调度。
    bool run_primary = false;
    // 暂停错位对象迁移，保留独立控制降级恢复的能力。
    bool no_rebalance = false;
    // 控制降级对象恢复任务的选取。
    bool no_recovery = false;
    // 暂停后台校验调度，解除后重新检查各 PG 的计划。
    bool no_scrub = false;
    // 决定协商时是否允许在成员尚未全部连通的情况下继续。
    bool allow_net_split = false;
    // 配置明确指定的地址，空列表表示绑定时再自动选择。
    std::vector<std::string> cfg_bind_addresses;
    // 请求绑定的 TCP 端口和等待接入队列长度，零端口允许自动选择。
    int bind_port, listen_backlog = 128;
    // 是否额外使用 RDMA 连接管理器建立监听。
    bool use_rdmacm = false;
    // 仅在启用 RDMA-CM 时允许省略 TCP 监听。
    bool disable_tcp = false;
    // FIXME: Implement client queue depth limit
    // 保存客户端队列深度配置，当前分派入口尚未据此限流。
    int client_queue_depth = 128;
    uint64_t print_stats_interval = 3;
    uint64_t slow_log_interval = 10;
    // 决定哪些写需要留给后续 SYNC，以及是否立即稳定纠删码版本。
    int immediate_commit = IMMEDIATE_NONE;
    // 周期性自动同步的秒数，零值关闭这个时间触发器。
    uint64_t autosync_interval = DEFAULT_AUTOSYNC_INTERVAL; // "emergency" sync every 5 seconds
    // 按未稳定写入次数触发同步的阈值，创建存储后按日志容量收紧。
    int autosync_writes = DEFAULT_AUTOSYNC_WRITES;
    // 同时占用恢复记录的对象数量上限。
    uint64_t recovery_queue_depth = 1;
    // 自动调节关闭时使用的固定等待微秒数。
    uint64_t recovery_sleep_us = 0;
    // 客户端繁忙时采用的恢复目标利用率。
    double recovery_tune_util_low = 0.1;
    // 客户端利用率低于该值时采用较高的恢复目标。
    double recovery_tune_client_util_low = 0;
    // 客户端空闲时允许恢复达到的目标利用率。
    double recovery_tune_util_high = 1.0;
    // 客户端利用率达到该值时采用较低的恢复目标。
    double recovery_tune_client_util_high = 0.5;
    // 恢复负载采样周期以秒计，零值停用自动调节。
    uint64_t recovery_tune_interval = 1;
    // 对最近多少次延迟样本求平均，单位为采样项。
    uint64_t recovery_tune_agg_interval = 10;
    // 额外等待必须超过此微秒数才值得加入恢复延迟。
    int recovery_tune_sleep_min_us = 10;
    // 超出此微秒数的异常样本不进入平滑窗口。
    int recovery_tune_sleep_cutoff_us = 10000000;
    // 同一类别在当前 PG 选取多少个对象后切换扫描位置。
    int recovery_pg_switch = DEFAULT_RECOVERY_PG_SWITCH;
    // 延迟提交时累计多少次恢复完成后尝试自动同步。
    int recovery_sync_batch = DEFAULT_RECOVERY_BATCH;
    int inode_vanish_time = 60;
    int log_level = 0;
    // 是否为符合条件的 PG 自动安排后续校验。
    bool auto_scrub = false;
    // 全局校验周期以秒计，默认三十天。
    uint64_t global_scrub_interval = 30*86400;
    // 限制同时进行校验的对象数。
    uint64_t scrub_queue_depth = 1;
    // 校验完成到继续调度之间可额外等待的毫秒数。
    uint64_t scrub_sleep_ms = 0;
    // 单次校验枚举允许返回的稳定对象项数。
    uint32_t scrub_list_limit = 262144;
    // 副本出现分歧时是否尝试选出可信内容并识别损坏位置。
    bool scrub_find_best = true;
    // 限制纠删码校验为寻找可信分片集合而尝试的组合数量。
    uint64_t scrub_ec_max_bruteforce = 100;
    // 副本路径是否需要按 PG 锁核验请求主端。
    bool enable_pg_locks = false;
    // 仅对支持副本本地读的复制池要求 PG 锁。
    bool pg_locks_localize_only = false;
    // 重新申请 PG 锁前等待的毫秒数。
    uint64_t pg_lock_retry_interval_ms = 100;
    // 分批重分片的批大小，当前解析配置时固定为零。
    uint64_t pg_reshard_chunk_size = 0;
    // 分批模式下两次重分片工作之间的暂停毫秒数。
    uint64_t pg_reshard_chunk_pause_ms = 100;

    // cluster state

    // 独占集群状态客户端，池布局、父链元数据和节点状态都从这里读取。
    std::unique_ptr<etcd_state_client_t> st_cli;
    // 保存启动入口传入的工厂，配置就绪后才创建实际存储实例。
    std::function<blockstore_i*(blockstore_config_t & config)> bs_factory;
    // 消息层持有连接和收发队列，通过钩子调用本机分派及 PG 协商。
    osd_messenger_t msgr;
    // 启用后依据握手身份检查主端镜像访问和副本操作权限。
    bool use_perms = false;
    // 集群登记及续租失败时累计，续租成功后清零。
    int etcd_failed_attempts = 0;
    // 租约生存期以秒计，覆盖续期间隔和集群请求重试预算。
    uint64_t etcd_lease_ttl = 0;
    // 当前租约标识用于登记、续期及退出撤销，空串表示没有可撤销的租约。
    std::string etcd_lease_id;
    // 缓存本机要登记到集群的地址、端口及节点状态。
    json11::Json self_state;
    bool loading_peer_config = false;
    // 按池号和 PG 号合并尚需向集群报告的状态变化。
    std::set<pool_pg_num_t> pg_state_dirty;
    // 首次全局配置加载后，池配置变化才可按完整策略重新检查 PG 锁。
    bool etcd_global_config_loaded = false;
    // 记录目标 PG 配置是否全部应用，旧 PG 离线后可据此重试。
    bool pg_config_applied = false;
    // 等待观察进度时只保留一次重试安排，避免重复注册唤醒。
    bool watch_progress_retry = false;
    // Set in ~osd_t before clients start dying: cancellation callbacks of unfinished
    // operations must not drive the state machines on half-destroyed internals
    // 销毁连接前置位，使取消回调不再启动新的协商或网络工作。
    bool in_destruction = false;
    // 标记已有 PG 状态事务在途，后续变化先留在待报告集合。
    bool etcd_reporting_pg_state = false;
    bool etcd_reporting_stats = false;
    int print_stats_timer_id = -1, slow_log_timer_id = -1;
    uint64_t cur_slow_op_primary = 0;
    uint64_t cur_slow_op_secondary = 0;

    // peers and PGs

    // 从端按池和 PG 保存主端身份及状态，断连时按主端编号清理。
    std::map<pool_pg_num_t, osd_pg_lock_t> pg_locks;
    // 本机维护的主端 PG，包含成员集合、对象状态和逐对象写队列。
    std::map<pool_pg_num_t, pg_t> pgs;
    // 收集存在延迟提交操作的 PG，供同步阶段建立快照。
    std::set<pool_pg_num_t> dirty_pgs;
    // 汇总需要发送同步请求的节点，同一节点只记录一次。
    std::set<osd_num_t> dirty_osds;
    // 记录还有重分片工作需要继续的存储池。
    std::vector<pool_id_t> reshard_pools;
    // 分批重分片的唤醒定时器，负值表示没有登记。
    int reshard_timer_id = -1;
    // 跨 PG 累计需要等同步后才能删除的旧副本数。
    int copies_to_delete_after_sync_count = 0;
    // 分别汇总错位、降级、不完整、不一致及损坏对象，供恢复与状态报告使用。
    uint64_t misplaced_objects = 0, degraded_objects = 0, incomplete_objects = 0, inconsistent_objects = 0, corrupted_objects = 0;
    // 尚有墓碑时，同步完成还需推动可清理删除序号前进。
    uint64_t tombstone_objects = 0;
    // 组合记录配置加载、协商、版本整理、恢复和校验的待办工作。
    int peering_state = 0;
    // Armed after a PG calc; the next calc waits for it
    // 一次 PG 计算后短暂让出事件循环，定时器解除后才计算下一个 PG。
    int peering_yield_timer_id = -1;
    // 按逻辑对象键管理在途恢复，同时承担去重和并发计数。
    std::map<object_id, osd_recovery_op_t> recovery_ops;
    // OSD-owned in-flight ops (flush batches, peering LIST subops): their only
    // owners are completion callbacks, so the destructor needs a handle on them
    // to release what a dropped callback will never free
    // 为仅靠完成回调释放的自有请求保留索引，异常拆除时可以逐项回收。
    robin_hood::unordered_set<osd_op_t*> pending_owned_ops;
    // 按对象跟踪校验请求，完成后腾出队列名额。
    std::map<object_id, osd_op_t*> scrub_ops;
    // 决定下轮先挑降级恢复还是墓碑清理，错位迁移另作后备选择。
    int recovery_pick = 0;
    // 每类后台任务分别记住上次扫描的池和 PG。
    pool_pg_num_t recovery_last_pg[OSD_REC_MAX] = {};
    // 与同类 PG 游标配对，记录上一次选中的对象键。
    object_id recovery_last_oid[OSD_REC_MAX] = {};
    // 各类别在当前 PG 已选取的对象数，达到轮换阈值后重置。
    int recovery_pg_done[OSD_REC_MAX] = {};
    // 非全部立即提交时，累计本批已结束的恢复操作数。
    int recovery_done = 0;
    // 在暂停恢复的 PG 到达可重试时间后唤醒扫描。
    int recovery_retry_timer_id = -1;
    // 非空表示已有自动同步在途，防止并行创建第二笔自动同步。
    osd_op_t *autosync_op = NULL;
    // 为同步后删除旧副本保留的自动同步轮数，每次启动时递减。
    int autosync_copies_to_delete = 0;
    // 周期性同步定时器的登记编号，负值表示没有活动定时器。
    int autosync_timer_id = -1;

    // Scrubbing
    // 所有已安排校验中最近的到期时间，以秒级时间戳表示。
    uint64_t scrub_nearest_ts = 0;
    // 等待最近一次 PG 校验到期的单次定时器。
    int scrub_timer_id = -1;
    // 记录校验扫描上次停留的池和 PG。
    pool_pg_num_t scrub_last_pg = {};
    // 正在向成员索取对象列表的请求，返回前不能重复发起该轮枚举。
    osd_op_t *scrub_list_op = NULL;
    // 当前批次的对象列表及缓冲所有权由校验流程保管。
    pg_list_result_t scrub_cur_list = {};
    // 下一次从本批列表中取对象时使用的下标。
    uint64_t scrub_list_pos = 0;

    // Unstable writes
    // 累积按延迟提交处理的写入次数，供写入阈值触发自动同步。
    uint64_t unstable_write_count = 0;
    // next sequence number used to track SYNCed deletions (pg_del_t::seq, unsynced_deletes)
    // 为待同步删除分配序号，使同步快照能划定覆盖范围。
    uint64_t sync_del_seq = 0;
    // completed SYNC sequence number
    // 墓碑清理只推进到已完成同步所覆盖的删除序号。
    uint64_t sync_del_done = 0;
    // 按目标节点和分片对象记录待稳定的版本号。
    std::map<osd_object_id_t, uint64_t> unstable_writes;
    // 保存正在协调的同步请求及其顺序。
    std::deque<osd_op_t*> syncs_in_progress;
    // 收集稳定化引用归零后可以重新进入删除状态机的请求。
    std::vector<osd_op_t*> delete_wakeups;
    // Objects covered by stabilize snapshots of SYNCs that are already dispatched, with a
    // refcount. A delete of a covered object waits until the SYNC finishes
    // 按去掉分片角色位的逻辑对象键协调已派发的稳定化和后续删除。
    robin_hood::unordered_map<object_id, osd_stab_ref_t> stabilize_refs;
    // 将同步快照覆盖的对象计入引用，防止删除越过在途稳定化。
    void add_stabilize_refs(obj_ver_id *unstable_writes, int count);
    // 释放该快照的对象引用，最后一个引用离开时登记等待删除的唤醒。
    void remove_stabilize_refs(obj_ver_id *unstable_writes, int count);
    // 移除全局待稳定记录，返回假表示仍有同步快照持有对象，删除需等待。
    bool delete_purge_unstable(osd_op_t *cur_op);

    // client & peer I/O

    // shutdown 置位后，分派入口不再接纳新的在途请求。
    bool stopping = false;
    // 从 exec_op 接纳到 finish_op 收尾之间的请求数，不包含后续网络发送等待。
    int inflight_ops = 0;
    // 工厂创建并由本机释放的块存储，未初始化或禁用时为空。
    blockstore_i *bs = NULL;
    // 链读回复用这个共享零缓冲表示所有层都未写入的区间。
    void *zero_buffer = NULL;
    // 每次回复向量最多能从零缓冲借用的字节数。
    uint64_t zero_buffer_size = 0;
    // 依次为分片块字节数、每个位图位覆盖的字节数和每块位图字节数。
    uint32_t bs_block_size, bs_bitmap_granularity, clean_entry_bitmap_size;
    // 借用进程主循环，提交异步工作并安排后续回调。
    ring_loop_i *ringloop = NULL;
    // 借用定时器管理器，登记监听描述符、延时任务和周期任务。
    timerfd_manager_t *tfd = NULL;

    // 首个 TCP 绑定回填的实际端口，其余地址复用此值。
    int listening_port = 0;
    // 经过显式配置或本机网段筛选后实际参与绑定的地址。
    std::vector<std::string> bind_addresses;
    // 保存各地址对应的 TCP 监听描述符，析构时逐个关闭。
    std::vector<int> listen_fds;
#ifdef WITH_RDMACM
    // 持有成功创建的 RDMA-CM 监听器，销毁时交还消息层。
    std::vector<rdma_cm_id *> rdmacm_listeners;
    // RDMA-CM 单独选择并复用端口，避免与 TCP 监听冲突。
    int rdmacm_port = 0;
#endif
    // 常驻消费者负责每轮推进 PG 和消息收发。
    ring_consumer_t consumer;
    // 临时消费者只等块存储就绪，排入后续启动动作后即注销。
    ring_consumer_t init_consumer;

    // op statistics
    osd_op_stats_t prev_stats = {}, prev_report_stats = {};
    timespec report_stats_ts = {};
    std::map<uint64_t, inode_stats_t> inode_stats;
    std::map<uint64_t, timespec> vanishing_inodes;
    const char* recovery_stat_names[2] = { "degraded", "misplaced" };
    recovery_stat_t recovery_stat[2] = {};
    recovery_stat_t recovery_print_prev[2] = {};
    recovery_stat_t recovery_report_prev[2] = {};

    // recovery auto-tuning
    // 恢复负载采样的周期定时器，禁用自动调节时撤销。
    int rtune_timer_id = -1;
    // 最近一次采样得到的恢复操作平均耗时，单位为微秒。
    uint64_t rtune_avg_lat = 0;
    // 当前客户端利用率及据此插值得到的目标恢复利用率。
    double rtune_client_util = 0, rtune_target_util = 1;
    // 上次采样的总量和恢复专属计数，用差值分离本周期的负载。
    osd_op_stats_t rtune_prev_stats = {}, rtune_prev_recovery_stats = {};
    // 环形窗口保存最近各次计算得到的目标等待微秒数。
    std::vector<uint64_t> recovery_target_sleep_items;
    // 实际供恢复相关副本操作使用的等待微秒数，零值无需延迟。
    uint64_t recovery_target_sleep_us = 0;
    // 窗口内有效延迟样本的总和，替换样本时增量更新。
    uint64_t recovery_target_sleep_total = 0;
    // 分别记录下次写入窗口的位置和已经积累的有效样本数。
    int recovery_target_sleep_cur = 0, recovery_target_sleep_count = 0;

    // cluster connection
    // init 为真时还初始化身份和布局，为假时只应用可更新的配置。
    void parse_config(bool init);
    // 创建存储，非空回调在已就绪或明确禁用存储时执行。
    void init_blockstore(std::function<void()> on_init);
    // 安装集群状态钩子并启动配置加载，按主端设置安排自动同步。
    void init_cluster();
    // 对端状态消失时重启相关 PG 协商，出现时连接需要的成员。
    void on_change_osd_state_hook(osd_num_t peer_osd);
    // 池的回填容量限制变化后，重新唤醒可能被暂停的恢复扫描。
    void on_change_backfillfull_hook(pool_id_t pool_id);
    // PG 历史更新后检查等待纪元确认的写入能否继续。
    void on_change_pg_history_hook(pool_id_t pool_id, pg_num_t pg_num);
    // 根据本批变更的键重新应用全局参数、池布局和 PG 配置。
    void on_change_etcd_state_hook(std::map<std::string, etcd_kv_t> & changes);
    // 首次取得全局配置后创建块存储，就绪后再检查旧节点状态。
    void on_load_config_hook(json11::Json::object & changes);
    // 重载全局配置后先续租，再按主端角色决定是否重载 PG。
    void on_reload_config_hook(json11::Json::object & changes);
    // 池布局变化时重算最大写请求字节数，并复查已有 PG 的锁策略。
    void on_change_pool_config_hook();
    // 按池的本地读策略更新锁范围及最小成员数，必要时重新协商。
    void apply_pg_locks_localize_only();
    // 为加载 PG 的事务提供检查条件，要求本机状态键仍属于当前租约。
    json11::Json on_load_pgs_checks_hook();
    // 加载检查失败时请求停止，成功时清除加载位并应用主端布局。
    void on_load_pgs_hook(bool success);
    // 建立本机 TCP 或 RDMA-CM 监听，并保存实际地址和端口。
    void bind_socket();
    // 按累计等待毫秒数检查旧状态租约，等待预算为三个租约生存期。
    void wait_old_osd_state(uint64_t waited = 0);
    // 申请本机在线状态使用的租约，并安排续租和周期上报。
    void acquire_lease();
    // 生成其他节点发现本机服务入口所需的状态值。
    json11::Json get_osd_state();
    // 通过集群事务登记附带当前租约的本机状态。
    void create_osd_state();
    // 续租出错时按预算重试，reload 为真且承担主端时在成功后重新加载 PG。
    void renew_lease(bool reload);
    void print_stats();
    // 根据客户端和恢复负载的采样差值计算下一轮恢复延迟。
    void tune_recovery();
    // 替换恢复调节定时器，周期为零时改用固定微秒延迟。
    void apply_recovery_tune_interval();
    void print_slow();
    json11::Json get_statistics();
    void report_statistics();
    // 将单个 PG 的状态变化记入待报告集合，并更新活动 PG 的校验计划。
    void report_pg_state(pg_t & pg);
    // 合并提交待报告的 PG 状态及历史，回调再处理期间新增的变化。
    void report_pg_states();
    void apply_no_inode_stats();
    // 核对当前应用的 PG 数和条带跨度，协调必要的存储重分片。
    void apply_pg_count();
    // 对照集群目标决定哪些本地主 PG 需要启动、停止或重新协商。
    void apply_pg_config();
    // 继续处理尚未完成重分片的池，并在布局就绪后推进 PG 配置。
    void reshard_continue();

    // event loop, socket read/write
    // 由常驻消费者调用，推进后台状态、收发消息并提交异步工作。
    void loop();

    // peer handling (primary OSD logic)
    void parse_test_peer(std::string peer);
    // 根据工作位安排协商、版本整理、恢复和校验的执行顺序。
    void handle_peers();
    // 核对对端报告的布局和提交能力，不兼容时返回假。
    bool check_peer_config(osd_client_t *cl, json11::Json conf);
    // 只重新评估与指定对端连接变化有关的 PG。
    void repeer_pgs(osd_num_t osd_num);
    // 让单个 PG 在已有操作允许时重新收集成员状态。
    void repeer_pg(pg_t & pg);
    // 删除由指定主端持有的从端 PG 锁，阻止继续使用过期授权。
    void break_pg_locks(osd_num_t osd_num);
    // 建立新一轮 PG 协商上下文并确定参与成员。
    void start_pg_peering(pg_t & pg);
    // PG 退出服务时断开仍有该 PG 未同步写入的客户端连接。
    void drop_dirty_pg_connections(pool_pg_num_t pg);
    // 按成员保存已通告的锁状态，状态为零时移除该成员记录。
    void record_pg_lock(pg_t & pg, osd_num_t peer_osd, uint64_t pg_state);
    // 按当前成员和锁策略更新各副本上的 PG 授权。
    void relock_pg(pg_t & pg);
    // 向一个本地或远程成员索取协商所需的对象版本列表。
    void submit_list_subop(osd_num_t role_osd, pg_peering_state_t *ps);
    // 丢弃不再使用的枚举子请求，并按本地或远程来源释放结果。
    void discard_list_subop(osd_op_t *list_op);
    // 已停止或正在停止时返回假，新发起停止时可能仍需等待在途操作。
    bool stop_pg(pg_t & pg);
    // 清理旧一轮 PG 对象状态，为离线或重新协商释放资源。
    void reset_pg(pg_t & pg);
    // PG 具备停止条件后转为离线、重置状态并报告变化。
    void finish_stop_pg(pg_t & pg);
    // 解除 PG 对协商上下文、在途列表及已收结果的持有。
    void release_peering_state(pg_t & pg);
    // 归还一个 PG 在途引用，最后一次归还可能触发停止或重新协商。
    void rm_inflight(pg_t & pg);
    // 在异步操作结束后重新检查该 PG 当前状态允许的后续动作。
    void continue_pg(pg_t & pg);
    // 锁就绪后补发缺少的 LIST，列表齐全且允许计算时完成本轮状态计算。
    bool continue_pg_peering(pg_t & pg);

    // flushing, recovery and backfill
    // 把 PG 的未清理版本按目标节点和回滚或稳定动作组织成批次。
    void submit_pg_flush_ops(pg_t & pg);
    // 发出当前整理批次的各成员请求，等待回调汇总。
    void submit_flush_batch(pg_t & pg);
    // 按批次和成员接收整理结果，区分回滚与稳定化后推进等待请求。
    void handle_flush_op(bool rollback, pool_id_t pool_id, pg_num_t pg_num, pg_flush_batch_t *fb, osd_num_t peer_osd, int retval);
    // 提交指定节点的对象版本数组，count 按条目计，rollback 选择回滚路径。
    bool submit_flush_op(pool_id_t pool_id, pg_num_t pg_num, pg_flush_batch_t *fb, bool rollback, osd_num_t peer_osd, int count, obj_ver_id *data);
    // 按单调时钟微秒值跳过退避中的 PG，找到可派发对象时填充恢复记录。
    bool pick_next_recovery(osd_recovery_op_t &op, uint64_t now_us);
    // 根据恢复类别构造本机内部写入或墓碑清理操作。
    void submit_recovery_op(osd_recovery_op_t *op);
    // 释放恢复请求及其索引，按批量触发同步并尝试补满队列。
    void finish_recovery_op(osd_recovery_op_t *op);
    // 作为同一对象写队列中的内部操作，分阶段清除墓碑和遗留版本。
    void continue_primary_forget(osd_op_t *cur_op);
    // 统计一个清理子操作的成败，收齐本阶段回调后重新推进主操作。
    void handle_forget_subop(osd_recovery_op_t *op, osd_op_t *sub, bool failed);
    // 向指定节点提交针对对象和墓碑版本的清理子请求。
    void submit_forget_subop(object_id oid, uint64_t version, osd_num_t osd, osd_recovery_op_t *op);
    // 按深度补充恢复队列，找不到可选对象时安排必要的重试并返回假。
    bool continue_recovery();
    // 以本轮选取使用的同一单调时间为基准，安排最早的恢复重试。
    void schedule_recovery_retry(uint64_t now_us);
    pg_osd_set_state_t* change_osd_set(pg_osd_set_state_t *st, pg_t *pg);

    // scrub
    // 从给定对象键开始向指定 PG 成员获取一批校验候选对象。
    void scrub_list(pool_pg_num_t pg_id, osd_num_t role_osd, object_id min_oid);
    // 释放当前校验列表的结果缓冲并重置批内位置。
    void clear_scrub_list();
    // 从到期 PG 的列表挑选对象，用返回值区分无任务、等待和已选中。
    int pick_next_scrub(object_id & next_oid);
    // 将选中的对象包装成内部校验请求并登记到在途表。
    void submit_scrub_op(object_id oid);
    // 在校验并发额度内继续挑选对象，返回值供主循环决定是否保留工作位。
    bool continue_scrub();
    // 为一次对象校验向成员提交需要比较的分片读取。
    void submit_scrub_subops(osd_op_t *cur_op);
    // 比较成员返回的数据，结合复制或纠删码布局判断异常位置。
    void scrub_check_results(osd_op_t *cur_op);
    // 需要额外核对版本时派发查询，返回值表示是否提交了这轮工作。
    bool submit_scrub_version_subops(osd_op_t *cur_op);
    // 根据校验观察到的版本和损坏情况重新计算对象位置状态。
    void scrub_recalc_state(osd_op_t *cur_op);
    // 计算 PG 的下次校验计划，调用者可关闭本次状态上报。
    void plan_scrub(pg_t & pg, bool report_state = true);
    // 比较最近到期时间，立即唤醒已到期校验或安排单次定时器。
    void schedule_scrub(pg_t & pg);

    // op execution
    // 接纳网络或内部请求，统一检查协议、只读限制和分派目标。
    void exec_op(osd_op_t *cur_op);
    // 归还在途引用并填写结果，内部请求直接回调，网络回复交给发送队列。
    void finish_op(osd_op_t *cur_op, int retval);
    // Release an op abandoned mid-execution: its op_data (one calloc owning the
    // union arm), the subop array if one was submitted (each subop may still own
    // its blockstore_op_t; subop rmw_buf aliases the op_data blob and is not owned)
    // and the op itself.  ~osd_t uses it after the messenger and the blockstore
    // are gone; chaos uses it for crash-path user ops
    // 仅在完成路径不再接管请求时，按实际所有权释放遗留操作。
    static void free_abandoned_op(osd_op_t *op);

    // secondary ops
    // 先排除缺池或正在重分片，再按锁策略和标志核验主端身份。
    bool sec_check_pg_lock(osd_num_t primary_osd, const object_id & oid, uint32_t flags);
    // 处理连接配置协商，返回本机布局及支持的协议能力。
    void exec_show_config(osd_op_t *cur_op);
    // 对恢复相关的副本请求应用延迟策略，再进入实际执行路径。
    void exec_secondary(osd_op_t *cur_op);
    // 复查连接和权限，分派特殊操作或把副本请求转换为本地存储操作。
    void exec_secondary_real(osd_op_t *cur_op);
    // 批量读取指定对象版本的位图，每项回复携带版本号和位图。
    void exec_sec_read_bmp(osd_op_t *cur_op);
    // 在副本端处理主端发来的 PG 加锁、状态更新或解锁请求。
    void exec_sec_lock(osd_op_t *cur_op);
    // 本地存储完成后整理副本回复，按恢复节流策略决定何时完成请求。
    void secondary_op_callback(osd_op_t *cur_op);

    // primary ops
    // 非全部立即提交且没有自动同步在途时，创建内部 SYNC 请求。
    void autosync();
    // 校验池、PG、字节范围、权限和快照修订号，失败时已完成请求并返回假。
    bool prepare_primary_rw(osd_op_t *cur_op);
    // 首次进入时准备读上下文，存在同池父链时转入链读状态机。
    void continue_primary_read(osd_op_t *cur_op);
    // 协调对象校验的成员读取、结果比较和状态修正。
    void continue_primary_scrub(osd_op_t *cur_op);
    void continue_local_secondary_read(osd_op_t *cur_op);
    // 根据主端维护的对象位置状态回答描述请求。
    void continue_primary_describe(osd_op_t *cur_op);
    // 处理带主端枚举标志、已通过副本入口权限检查的 LIST。
    void continue_primary_list(osd_op_t *cur_op);
    // 协调同对象写队列、读改写、版本分配以及分片写入的完成。
    void continue_primary_write(osd_op_t *cur_op);
    // 对脏节点和未稳定版本建立同步快照，推进同步和稳定化各阶段。
    void continue_primary_sync(osd_op_t *cur_op);
    // 等待冲突的稳定化结束，再协调各成员删除及墓碑登记。
    void continue_primary_del(osd_op_t *cur_op);
    // 结合 PG 纪元和对象版本为本次修改分配目标版本。
    void alloc_write_ver(pg_t & pg, osd_primary_op_data_t *op_data);
    // 必要时发起纪元上报，返回真表示当前纪元仍未得到确认。
    bool report_epoch(pg_t & pg);
    // 只有 PG 活动、没有待整理版本且取得同对象队首时才允许立即执行。
    bool check_write_queue(osd_op_t *cur_op, pg_t & pg);
    // PG 停止时取消原本只能由成功整理动作唤醒的队首请求。
    void pg_cancel_flush_waiting_ops(pg_t & pg);
    // 将对象归入对应的位置集合，并按原状态调整 PG 的分类计数。
    pg_osd_set_state_t* add_object_to_set(pg_t & pg, const object_id oid, const pg_osd_set_t & osd_set,
        uint64_t old_pg_state, int log_at_level);
    // 从异常状态索引中移除对象，可由调用者决定是否随即报告变化。
    bool remove_object_from_state(object_id & oid, pg_osd_set_state_t **object_state, pg_t &pg,
        bool report = true);
    // 通过回调计算新的位置集合，按 ref 参数决定是否为调用者保留引用。
    pg_osd_set_state_t *mark_object(pg_t & pg, object_id oid, pg_osd_set_state_t *prev_object_state, bool ref,
        std::function<int(pg_osd_set_t & new_set)> calc_set);
    // 由分片读错误定位损坏成员，更新对象可用位置集合。
    pg_osd_set_state_t *mark_object_corrupted(pg_t & pg, object_id oid, pg_osd_set_state_t *prev_object_state,
        osd_rmw_stripe_t *stripes, bool ref);
    // 分片写只有部分成功时，按实际成功位置记录新的对象状态。
    pg_osd_set_state_t *mark_partial_write(pg_t & pg, osd_op_t *cur_op);
    // 解除操作对对象状态的关联，按参数决定是否归还已持有的引用。
    void deref_object_state(pg_t & pg, pg_osd_set_state_t **object_state, bool deref);
    // 根据提交模式立即稳定版本或记入待同步集合，仍需等待子请求时返回假。
    bool remember_unstable_write(osd_op_t *cur_op, pg_t & pg, pg_osd_set_t & loc_set, int base_state);
    // 汇总每个子请求的成功和失败，收齐后推进主操作状态并重新分派。
    void handle_primary_subop(osd_op_t *subop, osd_op_t *cur_op);
    // 将本地块存储完成结果转换成主端可统一汇总的子操作结果。
    void handle_primary_bs_subop(osd_op_t *subop);
    void add_bs_subop_stats(osd_op_t *subop, bool recovery_related = false);
    // 用指定错误结束受影响的同对象排队请求。
    void pg_cancel_write_queue(pg_t & pg, osd_op_t *first_op, object_id oid, int retval);
    // 按操作码恢复已取得队首的下一笔对象操作。
    void pg_continue_queued_op(osd_op_t *next_op);
    // 普通读若占据写队列队首，先摘除自身，完成后再唤醒同对象后继。
    void finish_read_op(osd_op_t *cur_op, int64_t retval);

    // 按提交类型、目标版本和成员集合统计并分配本轮分片子操作。
    void submit_primary_subops(int submit_type, uint64_t op_version, const osd_num_t* osd_set, osd_op_t *cur_op);
    // 从给定数组下标追加一个镜像的分片子请求，供多层链读共用同一批次。
    int submit_primary_subop_batch(int submit_type, inode_t inode, uint64_t op_version,
        osd_rmw_stripe_t *stripes, const osd_num_t* osd_set, osd_op_t *cur_op, int subop_idx, int zero_read);
    // 为单个分片构造本地或远程读写请求，按需保存条带关联。
    void submit_primary_subop(osd_op_t *cur_op, osd_op_t *subop,
        osd_rmw_stripe_t *si, bool wr, inode_t inode, uint64_t op_version, bool save_si);
    // 连接可用时入队，缺连接时安排管道错误回调，析构中则同步回调并返回假。
    bool submit_to_osd(osd_op_t *subop, osd_num_t osd_num);
    // 结合当前成员和实际位置集合派发删除，按参数选择是否写入墓碑。
    void submit_primary_del_subops(osd_op_t *cur_op, osd_num_t *cur_set, uint64_t set_size, pg_osd_set_t & loc_set, bool as_tombstone = false);
    // 向列出的分片节点提交指定版本的删除或墓碑操作。
    void submit_primary_del_batch(osd_op_t *cur_op, obj_ver_osd_t *chunks_to_delete, int chunks_to_delete_count, bool as_tombstone = false);
    // 全部应用时使用完整位置集合，部分成功时根据子操作结果登记墓碑。
    void register_tombstone(osd_primary_op_data_t *op_data, pg_t & pg, bool all_applied);
    // 向同步快照中的目标节点发出持久化请求。
    void submit_primary_sync_subops(osd_op_t *cur_op);
    // 按节点分组提交待稳定的对象版本。
    void submit_primary_stab_subops(osd_op_t *cur_op);
    // 针对目标成员集合提交回滚，撤销不应保留的分片版本。
    void submit_primary_rollback_subops(osd_op_t *cur_op, const osd_num_t* osd_set);

    // 查找对象实际可读的成员集合，同时向调用方返回对应的异常状态记录。
    osd_num_t* get_object_osd_set(pg_t &pg, object_id &oid, pg_osd_set_state_t **object_state);

    // 先取各层位图，再读取所需数据，收齐后按子层优先顺序合成回复。
    void continue_chained_read(osd_op_t *cur_op);
    // 为各层读取区间建立分片请求，无法找到足够可读分片时结束主读。
    int submit_chained_read_requests(pg_t *pg, osd_op_t *cur_op);
    // 链读出错后逐层检查损坏，排除并发写删造成的对象消失。
    void check_corrupted_chained(pg_t *pg, osd_op_t *cur_op);
    // 必要时重建缺失分片，按粒度拼接数据、空洞、合并位图及可选层号。
    void send_chained_read_results(pg_t *pg, osd_op_t *cur_op);
    // 从子层向父层合并位图，每层只保留首尾仍需读取的一个连续区间。
    std::vector<osd_chain_read_t> collect_chained_read_requests(osd_op_t *cur_op);
    // 按各层实际可用位置选择位图来源，并按目标 OSD 排序以便合批。
    int collect_bitmap_requests(osd_op_t *cur_op, pg_t *pg, std::vector<bitmap_request_t> & bitmap_requests);
    // 本地位图直接读取，远程位图按节点批量请求并在回调中填回层缓冲。
    int submit_bitmap_subops(osd_op_t *cur_op, pg_t *pg);
    // 返回零表示位图已可用，正值表示等待子请求，负值表示已按错误完成。
    int read_bitmaps(osd_op_t *cur_op, pg_t *pg, int base_state);

    // 按已经生效的池布局将对象条带映射到从 1 开始的 PG 编号。
    inline pg_num_t map_to_pg(object_id oid)
    {
        // 从镜像编号提取池号，查找该池当前应用的分片规则。
        auto pool_it = st_cli->pool_config.find(INODE_POOL(oid.inode));
        // 没有池配置时只回退到编号 1，调用方仍需自行检查池是否可服务。
        if (pool_it == st_cli->pool_config.end())
            return 1;
        // 先按条带字节跨度分组，再对已应用的 PG 数取余，二者均须有效。
        return (oid.stripe / pool_it->second.applied_pg_stripe_size) % pool_it->second.applied_pg_count + 1;
    }

public:
    // 接管集群状态客户端并借用事件设施，块存储留给启动流程按配置创建。
    osd_t(const json11::Json & config, ring_loop_i *ringloop, timerfd_manager_t *tfd, std::unique_ptr<etcd_state_client_t> st_cli_ptr,
        std::function<blockstore_i*(blockstore_config_t & config)> bs_factory);
    // 先终止可能访问内部状态的回调来源，再释放请求、存储和 PG。
    ~osd_t();
    // Wire the OSD into the world: install timers, hook the messenger up to
    // ringloop, register as a ringloop consumer, and kick off the etcd
    // config-load chain. Separated from the constructor so tests can build
    // an inert osd_t, prime mocks, then drive startup explicitly.
    // 连接消息层和事件循环并发起集群加载，返回时配置及 PG 可能尚未就绪。
    void start();
    // 有租约时在撤销回调中以指定状态退出，无租约时直接退出。
    void force_stop(int exitcode);
    // 关闭新请求入口，返回真表示在途操作已清空且块存储允许停止。
    bool shutdown();
};

// 判断两条版本记录是否指向同一节点上的同一分片对象。
inline bool operator == (const osd_object_id_t & a, const osd_object_id_t & b)
{
    // 节点、镜像和条带必须全部相同，不能混淆不同副本的待稳定版本。
    return a.osd_num == b.osd_num && a.oid.inode == b.oid.inode && a.oid.stripe == b.oid.stripe;
}

// 为待稳定版本表建立先按节点、再按镜像和条带排列的顺序。
inline bool operator < (const osd_object_id_t & a, const osd_object_id_t & b)
{
    // 同一节点的记录连续排列，便于同步阶段按目标节点组织批次。
    return a.osd_num < b.osd_num || a.osd_num == b.osd_num && (
        a.oid.inode < b.oid.inode || a.oid.inode == b.oid.inode && a.oid.stripe < b.oid.stripe
    );
}
