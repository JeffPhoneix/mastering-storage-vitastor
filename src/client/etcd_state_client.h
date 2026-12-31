// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#pragma once

#include <set>
#include <memory>

#include "json11/json11.hpp"
#include "object_id.h"
#include "timerfd_manager.h"
#include "../util/robin_hood.h"

// 配置目录的订阅编号，供接收端识别配置进度。
#define ETCD_CONFIG_WATCH_ID 1
// 单独跟踪 OSD 在线状态目录的订阅进度。
#define ETCD_OSD_STATE_WATCH_ID 2
// 整个 PG 目录共用此编号，涵盖布局、历史和运行状态。
#define ETCD_PG_STATE_WATCH_ID 3
// 三条基础订阅均收到创建确认后才具备完整的进度跟踪条件。
#define ETCD_TOTAL_WATCHES 3

// 全局未指定块大小时，每个数据块采用 128 KiB。
#define DEFAULT_BLOCK_SIZE 128*1024
// 池的数据块至少为 4 KiB。
#define MIN_DATA_BLOCK_SIZE 4*1024
// 池的数据块最多为 128 MiB，纠删码还受整组长度限制。
#define MAX_DATA_BLOCK_SIZE 128*1024*1024
// 默认每个位图位覆盖 4096 字节数据。
#define DEFAULT_BITMAP_GRANULARITY 4096

// 镜像密钥字段以此前缀标识外部 Vault 引用。
#define VAULT_KEY_PREFIX "vault:"

#ifndef IMMEDIATE_NONE
// 不要求写入采用立即提交模式。
#define IMMEDIATE_NONE 0
// 仅小写入采用立即提交模式。
#define IMMEDIATE_SMALL 1
// 所有写入均采用立即提交模式。
#define IMMEDIATE_ALL 2
#endif

// 默认将读请求交给 PG 主节点。
#define POOL_LOCAL_READ_PRIMARY 0
// 允许按节点拓扑距离选择较近的读取位置。
#define POOL_LOCAL_READ_NEAREST 1
// 允许从候选读取位置中随机选择。
#define POOL_LOCAL_READ_RANDOM 2

// 快照读取和订阅增量都先转换为同一种键值记录。
struct etcd_kv_t
{
    // 解码后的完整 etcd 路径，空串还用于标记解析失败。
    std::string key;
    // 解码后的 JSON，删除事件没有值时保留 null。
    json11::Json value;
    // 该键最后一次修改的修订号，未提供时为零。
    uint64_t mod_revision = 0;
};

// 一个 PG 同时接收监视器布局、历史记录和主节点发布的运行状态。
struct pg_config_t
{
    // 分别标记布局、历史和状态记录是否存在，重载时据此决定保留哪些数据。
    bool config_exists, history_exists, state_exists;
    // 布局指定的目标主 OSD，可能尚未取得该 PG。
    osd_num_t primary;
    // 按角色位置保存目标 OSD 编号，零占位也保留。
    std::vector<osd_num_t> target_set;
    // 历史成员集合经排序去重，供启动 PG 时核对旧成员。
    std::vector<std::vector<osd_num_t>> target_history;
    // 在目标集合之外，成员协商还需考虑的历史 OSD 编号。
    std::vector<osd_num_t> all_peers;
    // 布局要求暂停或目标集合宽度不符时阻止正常启用。
    bool pause;
    // 运行状态报告的当前主 OSD，状态删除后为零。
    osd_num_t cur_primary;
    // 已识别的 PG 状态位之和，零表示没有可用状态位。
    int cur_state;
    // 当前状态键的修改版本，主 OSD 据此检查配置订阅是否追上。
    uint64_t cur_state_rev;
    // 历史键公布的 PG 代次，等待代次确认的写入会核对它。
    uint64_t epoch;
    // 下次巡检的秒级时间戳，零表示尚无待执行的巡检时间。
    uint64_t next_scrub;
};

// 将池的目标参数、已发布布局和 OSD 本地应用进度放在同一条记录中。
struct pool_config_t
{
    // 仅当前池配置通过校验后置真，表中仍可能保留失效池的旧记录。
    bool exists = false;
    // 有效池号从一开始，也编码在完整镜像编号的高位。
    pool_id_t id = 0;
    // 对外使用的池名，空名称无法通过池配置校验。
    std::string name;
    // 决定副本或纠删码布局，零表示未识别的编码方案。
    uint64_t scheme = 0;
    // 依次为每组角色总数、最少成员数和校验分块数。
    uint64_t pg_size = 0, pg_minsize = 0, parity_chunks = 0;
    // 每块字节数、每个位图位覆盖的字节数及写入立即提交策略。
    uint32_t data_block_size = 0, bitmap_granularity = 0, immediate_commit = 0;
    // 池配置期望的 PG 数量，布局变更期间可能尚未达到。
    uint64_t pg_count = 0;
    // 布局中从一连续编号的 PG 总数，出现断档时整池归零。
    uint64_t real_pg_count = 0;
    // 放置成员时要求隔离的故障域层级。
    std::string failure_domain;
    // 池允许考虑的 OSD 组合数量上限，未配置时采用一万。
    uint64_t max_osd_combinations = 0;
    // 映射到 PG 时使用的条带字节数，至少容纳一组数据分块。
    uint64_t pg_stripe_size = 0;
    // 以池内 PG 号排序，便于检查有效布局是否连续。
    std::map<pg_num_t, pg_config_t> pg_config;
    // 池级巡检间隔按秒保存，零表示未指定池级间隔。
    uint64_t scrub_interval = 0;
    // 标记专用应用，OSD 据此选择关闭逐镜像统计的池。
    std::string used_for_app;
    // 池配置指定的镜像创建权限组。
    std::string creator_group;
    // 稳态低位表示回填空间不足，解析新布局时第二位暂存新值。
    int backfillfull = 0;
    // 读取位置策略，零值选择主节点。
    int local_reads = 0;

    // runtime data, used only by OSD:
    // OSD 当前用于对象映射的 PG 数，配置刷新时沿用旧值。
    uint64_t applied_pg_count = 0;
    // 与已应用 PG 数配套使用的条带字节数。
    uint64_t applied_pg_stripe_size = 0;
    // 块存储返回的重分片上下文，非空时可继续分批处理。
    void *reshard_state = NULL;
};

// 一份镜像元数据同时供名称查找、父链解析和访问判定使用。
struct inode_config_t
{
    // 高位含池号的完整镜像编号，空观察结果使用零。
    uint64_t num = 0;
    // 非空名称会进入反向索引并匹配按名注册的观察者。
    std::string name;
    // 镜像对外提供的逻辑容量，单位为字节。
    uint64_t size = 0;
    // 已补齐池号的父镜像编号，零表示没有父引用。
    inode_t parent_id = 0;
    // 镜像自身的只读属性，独立于用户所属权限组。
    bool readonly = false;
    // 元数据中的删除标记，置真时该配置键仍可存在。
    bool deleted = false;
    // 保存通过格式检查的密钥文本或 Vault 引用，空串表示未保留密钥。
    std::string enc_key;
    // Permissions
    // 依次为所有者用户名、可读写组和只读组。
    std::string owner, owner_group, reader_group;
    // Arbitrary metadata
    // 随镜像配置读取的附加数据，写回时只保留对象类型。
    json11::Json meta;
    // Change revision of the metadata in etcd
    // 镜像配置键的修改版本，用于识别元数据变化。
    uint64_t mod_revision = 0;
};

// 本地按名称订阅的句柄，由状态客户端登记并负责释放。
struct inode_watch_t
{
    // 持续观察的镜像名，名称重新绑定时可指向另一个编号。
    std::string name;
    // 最近匹配的元数据副本，未找到或旧绑定撤销时清空。
    inode_config_t cfg = {};
    // 同名配置写入副本后触发，单独清空旧绑定不会调用它。
    std::function<void(inode_watch_t*)> callback;
};

// 将 etcd 的连接目标、原始主机和 API 路径分开保存。
struct http_url_t
{
    // HTTPS 端点要求传输层建立 TLS 连接。
    bool ssl;
    // 实际连接地址，名称解析成功后可替换为解析结果。
    std::string addr;
    // 保留配置中的主机信息，供请求和 WebSocket 使用。
    std::string hostname;
    // 拼接事务与订阅接口前使用的 API 路径前缀。
    std::string path;
};

// 缓存某个用户对单个镜像的权限级别及判定时的版本。
struct user_perm_t
{
    // 用独立的单字节枚举区分三种访问级别。
    enum class perm_type_t: uint8_t;
    // 读写检查都不通过。
    constexpr static perm_type_t DENY = (perm_type_t)0;
    // 只允许通过读取检查。
    constexpr static perm_type_t READER = (perm_type_t)1;
    // 所有者本人或所有者组成员可通过读写检查。
    constexpr static perm_type_t OWNER = (perm_type_t)2;
    // 只有与当前共享权限版本相等时才能复用判定。
    uint64_t mod_revision = 0;
    // 尚未计算权限时默认拒绝。
    perm_type_t perm = DENY;
};

// 已登记用户可由多个连接共享，组变更直接作用于同一对象。
struct user_info_t
{
    // 与镜像所有者字段直接比较的用户名。
    std::string name;
    // 从用户配置重建的非空组名集合。
    robin_hood::unordered_flat_set<std::string> groups;
    // 按完整镜像编号缓存权限，用户组变化时整表清空。
    robin_hood::unordered_flat_map<inode_t, user_perm_t> perm_cache;
};

// 订阅扩展钩子只需持有 HTTP 连接指针。
struct http_co_t;

// 共用集群状态解析和通知机制，具体传输实现负责发请求及维护订阅。
struct __attribute__((visibility("default"))) etcd_state_client_t
{
protected:
    // 本机接口地址集合，用于识别可优先尝试的 etcd 端点。
    std::set<std::string> local_ips;
    // 经规范化并去重的本机 etcd 地址。
    std::vector<std::string> etcd_local;
    // 其余配置地址，包含还需解析的主机名。
    std::vector<std::string> etcd_addresses;
    // 可直接加入本机优先候选队列的连接参数。
    std::vector<http_url_t> etcd_local_addr_urls;
    // 无需名称解析的非本机数字地址。
    std::vector<http_url_t> etcd_nonlocal_addr_urls;
    // 交给 HTTP 解析器展开成连接候选的域名端点。
    std::vector<http_url_t> etcd_name_urls;
    // 所有尚未关闭的本地镜像观察句柄。
    std::vector<inode_watch_t*> watches;
    // 快照中重新见到的在线 OSD，用来识别已消失的旧节点。
    std::set<osd_num_t> seen_peers;
    // 重载前已有、尚未在新快照中匹配的完整镜像编号。
    std::set<inode_t> unseen_inodes;
    // 新布局键非空时屏蔽旧版配置键。
    bool new_pg_config = false;

    // 将不可恢复的错误交给上层，未设置处理者时终止进程。
    void fatal_error(int errcode, const std::string & error);
    // 规范化单个地址并登记到对应的连接候选集合。
    void add_etcd_url(std::string);
    // 快照应用前准备状态、历史、在线节点和镜像的核对标记。
    void reset_pg_exists();
    // 快照遍历完成后补齐缺失记录的删除处理。
    void clean_nonexistent_pgs();
public:
    // HTTP 长连接请求声明的保活秒数。
    int etcd_keepalive_timeout = 30;
    // WebSocket 活性检查周期，传给定时器前从秒换算为毫秒。
    int etcd_ws_keepalive_interval = 5;
    // 一轮请求允许的尝试总次数，包含第一次发送。
    int max_etcd_attempts = 5;
    // 快速请求的超时毫秒数，也用于订阅初次连接失败后的等待。
    int etcd_quick_timeout = 1000;
    // 大范围读取的超时毫秒数，也用于加载失败后的延迟重试。
    int etcd_slow_timeout = 5000;
    // HTTP 层两次启动 PG 全量读取之间的最小毫秒间隔。
    int etcd_min_reload_interval = 1000;
    // 全局配置读取失败后是否继续等待并重试启动。
    bool infinite_start = true;
    // 未单独配置块大小的池继承此字节数。
    uint64_t global_block_size = DEFAULT_BLOCK_SIZE;
    // 池未指定时，每个位图位默认覆盖的字节数。
    uint32_t global_bitmap_granularity = DEFAULT_BITMAP_GRANULARITY;
    // 全局配置加载后重新解析，供未指定提交策略的池继承。
    uint32_t global_immediate_commit = IMMEDIATE_NONE;

    // 非零表示本实例代表指定 OSD，影响缺省证书选择。
    osd_num_t osd_num = 0;
    // 集群所有配置和状态键共享的绝对路径前缀。
    std::string etcd_prefix;
    // 初始化 etcd HTTP 上下文时使用的客户端证书配置。
    std::string etcd_client_cert;
    // 与客户端证书配对传入 TLS 上下文的私钥配置。
    std::string etcd_client_key;
    // 供 HTTP 上下文验证 etcd 服务端的 CA 配置。
    std::string etcd_ca;
    // 控制状态加载和订阅过程的日志详细程度。
    int log_level = 0;

    // 配置目录的续订版本，主 OSD 还用它判断配置是否追上状态。
    uint64_t etcd_watch_revision_config = 0;
    // OSD 状态目录独立保存的续订版本。
    uint64_t etcd_watch_revision_osd = 0;
    // PG 目录独立保存的续订版本，避免其他目录的进度覆盖它。
    uint64_t etcd_watch_revision_pg = 0;

    // 以池号聚合布局及运行信息，使用时还需区分池是否存在。
    std::map<pool_id_t, pool_config_t> pool_config;
    // 按 OSD 编号查找在线节点发布的连接信息。
    std::map<osd_num_t, json11::Json> peer_states;
    // 以含池号的完整编号保存镜像配置。
    std::map<inode_t, inode_config_t> inode_config;
    // 将非空镜像名反查到当前绑定的完整编号。
    std::map<std::string, inode_t> inode_by_name;
    // 按用户名保存共享对象，授权连接可继续持有其引用。
    robin_hood::unordered_flat_map<std::string, std::shared_ptr<user_info_t>> user_info;
    // 镜像配置变化时改写此标记，使不同版本的权限缓存失效。
    uint64_t user_perm_cache_revision = 0;
    // 节点放置拓扑，客户端据此维护读取位置的距离缓存。
    json11::Json node_placement;

    // 一条订阅消息内的键值全部应用后，把按键合并的变化交给上层。
    std::function<void(std::map<std::string, etcd_kv_t> &)> on_change_hook;
    // 全局缺省值及随附池配置解析后，交给调用方继续初始化。
    std::function<void(json11::Json::object &)> on_load_config_hook;
    // 为快照事务提供可选比较条件，OSD 用它校验自己的状态键租约。
    std::function<json11::Json()> load_pgs_checks_hook;
    // 真表示快照已应用并清理，假表示事务比较未通过。
    std::function<void(bool)> on_load_pgs_hook;
    // 整份池定义解析后通知订阅者重新检查池参数。
    std::function<void()> on_change_pool_config_hook;
    // 各池实际 PG 数重算后通知客户端检查请求切片。
    std::function<void()> on_change_pg_config_hook;
    // 回填空间不足标志翻转时传出池号，供 OSD 重新调度恢复。
    std::function<void(pool_id_t)> on_change_backfillfull_hook;
    // 运行状态更新后传出池号、PG 号和更新前的主 OSD 编号。
    std::function<void(pool_id_t, pg_num_t, osd_num_t)> on_change_pg_state_hook;
    // 历史记录更新后通知指定池和 PG 的代次等待者。
    std::function<void(pool_id_t, pg_num_t)> on_change_pg_history_hook;
    // 在线表变更后传出节点编号，调用方可重新查找连接信息。
    std::function<void(osd_num_t)> on_change_osd_state_hook;
    // 拓扑替换后通知客户端丢弃旧距离计算结果。
    std::function<void()> on_change_node_placement_hook;
    // 订阅版本已被压缩时由传输层请求重新加载集群状态。
    std::function<void()> on_reload_hook;
    // 传出完整镜像编号，第二个参数为真表示删除，为假表示写入。
    std::function<void(inode_t, bool)> on_inode_change_hook;
    // 基础订阅请求发出后提供连接，供上层追加订阅。
    std::function<void(http_co_t *)> on_start_watcher_hook;
    // 接管致命错误码和说明，安装后由调用方决定如何收尾。
    std::function<void(int, const std::string&)> on_fatal_error_hook;

    // 将内存中的镜像属性编码为可写入配置键的 JSON 对象。
    json11::Json::object serialize_inode_cfg(inode_config_t *cfg);
    // 用键中取得的完整编号和修订号补齐镜像值中的元数据。
    inode_config_t deserialize_inode_cfg(uint64_t inode_num, json11::Json value, uint64_t mod_revision);
    // 解码 etcd 网关的键值表示，非法 JSON 返回空键。
    etcd_kv_t parse_etcd_kv(const json11::Json & kv_json);
    // 返回本机地址在前的配置地址副本。
    std::vector<std::string> get_addresses();
    // 返回已登记的共享用户，未登记时返回仅含用户名的独立对象。
    std::shared_ptr<user_info_t> get_user(const std::string & username);
    // 对给定用户和完整镜像编号检查权限，写入要求所有者级别。
    bool check_image_perm(const std::shared_ptr<user_info_t> & user_info, inode_t inode_num, bool write);
    // 针对指定端点发起单次请求，以毫秒限制等待并回传错误或响应。
    virtual void etcd_call_oneshot(const std::string & etcd_address, const std::string & api, json11::Json payload, int timeout, std::function<void(std::string, json11::Json)> callback) = 0;
    // 由传输层选址，按尝试次数及毫秒级超时和间隔完成请求。
    virtual void etcd_call(const std::string & api, json11::Json payload, int timeout, int retries, int interval, std::function<void(std::string, json11::Json)> callback) = 0;
    // 以调用方指定的超时和尝试策略提交 etcd 事务。
    void etcd_txn(json11::Json txn, int timeout, int retries, int interval, std::function<void(std::string, json11::Json)> callback);
    // 大范围事务使用慢超时和配置的尝试次数。
    void etcd_txn_slow(json11::Json txn, std::function<void(std::string, json11::Json)> callback);
    // 通过现有订阅连接发送附加的 watch 请求。
    virtual void etcd_add_watch(json11::Json watch) = 0;
    // Asks etcd to tell how far all watches are; the answer comes as a watch message without events
    // 请求异步进度通知，调用返回时各目录版本可能仍未追上。
    virtual void request_watch_progress() = 0;
    // 获取传输实现使用的身份名，HTTP 实现读取证书通用名。
    virtual std::string get_username() = 0;
    // 执行一轮全局配置读取，以空错误串表示本轮解析完成。
    void load_global_config(std::function<void(const std::string &)> cb);
    // 供业务方启动配置加载，重试策略由具体传输实现决定。
    virtual void load_global_config() = 0;
    // 读取并应用一次快照，比较失败单独经加载钩子返回。
    void load_pgs(std::function<void(const std::string &)> cb);
    // 供业务方启动 PG 加载，HTTP 实现完成后衔接增量订阅。
    virtual void load_pgs() = 0;
    // 按完整键路径将快照、增量或合成删除事件应用到本地表。
    void parse_state(const etcd_kv_t & kv);
    // 从合并后的配置重建端点、证书选择和请求时间参数。
    virtual void parse_config(const json11::Json & config);
    // 发布镜像配置到编号表和名称表，再通知观察者。
    void insert_inode_config(const inode_config_t & cfg);
    // 注册本地名称观察并返回当前副本，调用方用 close_watch 结束观察。
    inode_watch_t* watch_inode(std::string name);
    // 解除登记并释放句柄，调用后不能继续访问或再次关闭。
    void close_watch(inode_watch_t* watch);
    // 统计配置端点数，尚未展开域名对应的多个 IP。
    int address_count();
    // 销毁状态客户端时一并释放未主动关闭的镜像观察句柄。
    virtual ~etcd_state_client_t();

    // 将提交策略字符串转换为内部常量，未知值由调用方决定缺省策略。
    static uint32_t parse_immediate_commit(const std::string & immediate_commit_str, uint32_t default_value);
    // 识别池编码方案及兼容名称，无法识别时返回零。
    static uint32_t parse_scheme(const std::string & scheme_str);
};
