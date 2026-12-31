// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#pragma once

#include "messenger.h"
#include "etcd_state_client_http.h"
#include "../util/robin_hood.h"

// 未配置未同步字节上限时，累计写入达到 32 MiB 后在后续写删前插入同步。
#define DEFAULT_CLIENT_MAX_DIRTY_BYTES 32*1024*1024
// 未同步写删按请求计数，默认累计 1024 笔后触发下一次自动同步检查。
#define DEFAULT_CLIENT_MAX_DIRTY_OPS 1024
// 写回缓存中尚未发出的数据默认超过 32 MiB 就开始后台刷写。
#define DEFAULT_CLIENT_MAX_BUFFERED_BYTES 32*1024*1024
// 连续写删合并后的待刷区间数默认以 1024 为上限。
#define DEFAULT_CLIENT_MAX_BUFFERED_OPS 1024
// 活动刷写达到默认深度 256 时，新的普通写删先排队等空位。
#define DEFAULT_CLIENT_MAX_WRITEBACK_IODEPTH 256
// 单层位图查询在客户端借用此操作码，发给主 OSD 时转换为零长度读。
#define OSD_OP_READ_BITMAP OSD_OP_SEC_READ_BMP
// 查询快照链的覆盖位图，必要时由客户端继续访问父层。
#define OSD_OP_READ_CHAIN_BITMAP 0x102

// 允许本次写删跳过客户端对 inode 只读属性的检查。
#define OSD_OP_IGNORE_READONLY 0x08
// 为无法投递的分片启用等待上线期限，超时后记录 ETIMEDOUT。
#define OSD_OP_WAIT_UP_TIMEOUT 0x10
// 读取时绕过本地写回和重放副本，以便从 OSD 回包取得版本。
#define OSD_OP_IGNORE_WRITEBACK 0x20

// 分片回调需要通过父请求汇总结果，先声明整笔请求类型。
struct cluster_op_t;

// 普通读写按对象条带拆成分片，同步则为每个目标 OSD 建立一片。
struct cluster_op_part_t
{
    // 回包沿此指针更新整笔请求的在途数、完成数和错误。
    cluster_op_t *parent;
    // 当前分片在 inode 内的起始字节位置，直接用于网络请求。
    uint64_t offset;
    // 当前片实际传输的字节数，位图查询和删除在协议中填零。
    uint32_t len;
    // 由条带起点映射出的池内 PG 编号，从 1 开始。
    pg_num_t pg_num;
    // 切分时置零，投递时记录选中的 OSD，供回包记账和后续同步使用。
    osd_num_t osd_num;
    // 引用整笔请求中属于本片的缓冲区段，重发时可重新装入网络操作。
    osd_op_buf_list_t iov;
    // PART_* 位区分已投递、已完成、出错、待重试及网络结果是否有效。
    uint32_t flags;
    // 内嵌网络操作保存请求头、应答和完成函数，通信层持有其地址直至回调。
    osd_op_t op;
};

// 调用者提交整笔逻辑请求，客户端在同一对象中维护切分、重试和最终结果。
struct __attribute__((visibility("default"))) cluster_op_t
{
    // 操作码决定走数据分片、位图查询、删除还是按 OSD 同步。
    uint64_t opcode; // OSD_OP_READ, OSD_OP_WRITE, OSD_OP_SYNC, OSD_OP_DELETE, OSD_OP_READ_BITMAP, OSD_OP_READ_CHAIN_BITMAP
    // 原始目标 inode 的高位标识存储池，追读父快照时仍保留此值。
    uint64_t inode;
    // 逻辑范围的起始字节偏移，须按目标池的位图粒度对齐。
    uint64_t offset;
    // 整笔范围的字节数也须对齐，写入和两类位图查询不接受零长度。
    uint64_t len;
    // for reads and writes within a single object (stripe),
    // non-cached reads return current version and writes can use "CAS" semantics
    // 写删传非零版本即走单条带条件更新，普通多片读写不能返回统一版本。
    uint64_t version = 0;
    // flags: OSD_OP_IGNORE_READONLY - ignore inode readonly flag
    // OSD_OP_WAIT_UP_TIMEOUT - do not retry the operation infinitely if PG is inactive, only for for <wait_up_timeout>
    // OSD_OP_IGNORE_WRITEBACK - do not read from write-back/write-repeat cache (it doesn't return version number)
    // 公开入口只保留上述三个选项，内部再按池配置和刷写来源补充标志。
    uint64_t flags = 0;
    // negative retval is an error number
    // write and read return len on success
    // sync and delete return 0 on success
    // read_bitmap and read_chain_bitmap return the length of bitmap in bits(!)
    // 回调读取最终结果，普通写删汇总成功取请求长度，位图结果按位计，失败为负错误码。
    int retval;
    // 调用者提供的分散缓冲区供切片引用，写回提前应答前会复制其中的数据。
    osd_op_buf_list_t iov;
    // READ, READ_BITMAP, READ_CHAIN_BITMAP return the bitmap here
    // 分配区前部存合并位图，后部供分片接收，调用者接管时须先清空此指针。
    void *bitmap_buf = NULL;
    // 完成函数可能在提交期间直接执行，调用者可在其中读取结果并释放请求。
    std::function<void(cluster_op_t*)> callback;
    // 释放仍归请求所有的整块位图内存，分片位图无须另行释放。
    ~cluster_op_t();

    // for deletions, remove after 'atomic delete':
    // 仅当存在分片且每片均成功删除并声明支持时，才能依赖离线残留报告。
    bool support_left_on_dead();
    // 从删除应答尾部提取可能仍有副本的 OSD 编号，按报文容量截断并去重。
    std::vector<osd_num_t> get_left_on_dead();
protected:
    // 读写阶段 0 切分、1 补发、2 汇总，同步用 1 表示等待已发出的应答。
    int state = 0;
    // 当前实际访问的 inode，沿快照链补读时切换到下一层。
    uint64_t cur_inode; // for snapshot reads
    // 池的实际 PG 数变化后置位，未能全部完成时丢弃旧映射重新切分。
    bool needs_reslice: 1;
    // 同池快照链有重叠缓存时改由客户端逐层补读，避免跳过本地新数据。
    bool deoptimise_snapshot: 1;
    // 距下次重试剩余的毫秒数，由共享定时器回调逐次扣减。
    int retry_after = 0;
    // 前者统计尚未收回的分片并在发送循环临时加一，后者累计本轮成功片数。
    int inflight_count = 0, done_count = 0;
    // 启用限时等待后保存离线截止时刻，开始新连接时可清零重新计时。
    timespec wait_up_until = {};
    // 持有本轮所有分片，普通重试保留成功项，重切或切换父层时重新建立。
    std::vector<cluster_op_part_t> parts;
    // 指向总位图之后的分片接收区，各片按下标取自己的位图和可选链信息。
    void *part_bitmaps = NULL;
    // 记录当前位图分配区的字节容量，重切时据此决定是否扩容。
    unsigned bitmap_buf_size = 0;
    // 串入客户端双向请求队列，摘队后清空两侧链接再交还请求。
    cluster_op_t *prev = NULL, *next = NULL;
    // 尚须等待的前序操作数，降为零后才可跨过同步或内部刷写依赖。
    int prev_wait = 0;
    // 将本次发送与缓存区间的批次关联，旧回包不能确认已被覆盖的新数据。
    uint64_t flush_id = 0;
    // 通过别名共享指针保留 inode 缓存所有权，使在途操作引用的密钥链持续有效。
    std::shared_ptr<osd_op_enc_t> enc;
    // 客户端负责推进受保护的执行阶段并汇总网络分片。
    friend class cluster_client_t;
    // 写回缓存创建内部请求时需要设置当前层、刷写批次和队列状态。
    friend class writeback_cache_t;
};

// 一次 inode 枚举持有各 PG 的进度和向调用者交付结果的回调。
struct inode_list_t;
// 每个枚举目标 OSD 单独保存网络操作和所属 PG。
struct inode_list_osd_t;
// 单个 PG 汇总各目标返回的对象，并独立跟踪等待和重试。
struct inode_list_pg_t;
// 客户端通过此缓存管理提前应答的数据和断连后需要重放的副本。
class writeback_cache_t;

// 从 inode 和池配置派生读写所需的快照关系、访问限制及密钥信息。
struct inode_cache_t
{
    // 下标零为当前 inode，后续依次保存遍历中遇到的同池祖先。
    std::vector<inode_t> chain; // only parents from the same pool
    // 保留跨池在内的祖先编号，以便配置改变时撤销全部反向依赖。
    std::vector<inode_t> all_parents; // every ancestor seen in the parent walk
    // 一次分配容纳解码后的密钥、逐层指针表和加密操作描述。
    uint8_t *key_data = NULL;
    // 指向上述分配区内的描述，读写请求借它按快照层选择密钥。
    osd_op_enc_t *op_enc = NULL;
    // 从 inode 配置复制只读属性，未经显式豁免的写删会收到 EROFS。
    bool readonly = false;
    // 父链重复访问同一 inode 时置位，阻止读请求沿环无限追溯。
    bool has_parent_loop = false;
    // 记录首次跨池遇到的父 inode，零表示没有待切换的跨池父层。
    inode_t other_pool_parent_id = 0;
    // EAGAIN 表示等待外部密钥，EPERM 表示当前不能使用密钥，零表示未记录错误。
    int err_code = 0;
    // 有期限的错误在此实时时钟秒数之前复用，到期后重新构造缓存项。
    timespec err_timeout = {};

    // 最后一个共享持有者退出后统一释放密钥和链描述所在的内存。
    ~inode_cache_t();
};

// 同一外部密钥标识共用一次加载状态，多个 inode 可等待同一份结果。
struct vault_load_key_t
{
    // 初值表示尚未加载，入队后转为加载中，响应解析后转为可用或失败。
    int key_state = 0;
    // 解析密钥响应时记录实时时刻，失败后据此判断何时允许重新加载。
    timespec load_time = {};
    // 仅在加载成功后使用经格式和长度校验的十六进制密钥文本。
    std::string key;
};

// FIXME: Split into public and private interfaces
// 连接集群状态订阅与 OSD 通信，把上层逻辑请求推进到分片回包和最终回调。
class __attribute__((visibility("default"))) cluster_client_t
{
    // 借用事件环境的定时器管理器，安排请求退避、枚举等待和 HTTP 超时。
    timerfd_manager_t *tfd = NULL;
    // 可空的事件环，存在时注册通信消费者并可在 flush 中主动驱动完成。
    ring_loop_t *ringloop = NULL;
    // 禁用进程退出时，首次致命错误通过此钩子向使用方传递错误码和原因。
    std::function<void(int, const std::string&)> on_fatal_error_hook;

    // config:

    // client_max_dirty_* is actually "max unsynced", for the case when immediate_commit is off
    // 非立即提交写入累计到此字节数后，后续写删会先安排额外同步。
    uint64_t client_max_dirty_bytes = 0;
    // 未同步写删的笔数阈值，删除也计一笔但不增加数据字节数。
    uint64_t client_max_dirty_ops = 0;
    // writeback improves (1) small consecutive writes and (2) Q1 writes without fsync
    // 只有客户端请求启用且配置允许写回时，普通写删才能复制后提前应答。
    bool enable_writeback = false;
    // client_max_buffered_* is the real "dirty limit" - maximum amount of writes buffered in memory
    // 尚在内存等待刷写的数据超过此字节数时启动后台发送。
    uint64_t client_max_buffered_bytes = 0;
    // 按合并后的连续待刷区间限制缓存规模，独立于字节上限。
    uint64_t client_max_buffered_ops = 0;
    // 活动刷写达到此深度后，新写删暂存到溢出队列。
    uint64_t client_max_writeback_iodepth = 0;
    // 配置指定的主机名，留空时由系统主机名确定客户端拓扑位置。
    std::string conf_hostname;
    // 控制致命错误是否直接终止进程，构造时未配置该选项则默认退出。
    bool exit_on_error = false;

    // 证书登录和密钥查询共用的 Vault 服务地址。
    std::string vault_url;
    // Vault 客户端证书未单独配置时沿用通用证书配置。
    std::string vault_client_cert;
    // 与客户端证书配套的私钥配置，缺省时读取通用 pkey。
    std::string vault_client_key;
    // 建立 Vault HTTP 上下文时用于校验服务端证书的 CA 配置。
    std::string vault_ca;
    // 密钥查询路径前缀，后面拼接去掉 Vault 标记的密钥标识。
    std::string vault_secret_api_path;
    // 登录和取密钥请求共用的 HTTP 超时毫秒数，零配置回落到 5000。
    uint64_t vault_timeout_ms = 0;
    // 登录异常或密钥加载失败后使用的等待秒数，零配置回落到 60。
    uint64_t vault_error_timeout_sec = 0;
    // 在令牌租期结束前预留的刷新秒数，租期更短时改取一半租期。
    uint64_t vault_refresh_leeway_sec = 0;

    // 控制断连、映射变化等客户端事件的日志详细程度。
    int log_level = 0;
    // EPIPE、EAGAIN 等短暂错误的重试间隔，按毫秒配置。
    int client_retry_interval = 50; // ms
    // EIO 及允许重试的空间不足错误使用此毫秒间隔，零关闭普通 EIO 重试。
    int client_eio_retry_interval = 1000; // ms
    // 决定普通请求遇到 ENOSPC 时保留重试机会还是向上返回失败。
    bool client_retry_enospc = true;
    // 枚举及显式限时读写等待 PG 上线的秒数，配置为零时不等待。
    int client_wait_up_timeout = 16; // sec (for listings)

    // state:

    // 实际参与就近选副本的主机名，发生变化时重建本机祖先距离。
    std::string client_hostname;
    // 从本机沿放置树向上记录节点到本机的层数，本机距离为零。
    std::map<std::string, int> self_tree_metrics;
    // 按 OSD 缓存其与本机相遇的祖先距离，负值不参与就近选择。
    std::map<osd_num_t, int> osd_tree_metrics;

    // 普通请求共享的单次重试定时器编号，负值表示尚未安排。
    int retry_timeout_id = -1;
    // 当前定时器设定的毫秒时长，到期后用它扣减各请求的剩余退避。
    int retry_timeout_duration = 0;
    // PG 配置尚未加载时保存已提交请求，加载回调中逐个重新进入公开入口。
    std::vector<cluster_op_t*> offline_ops;
    // 密钥未就绪的请求及不能越过它们的同步在此等候，尚未串入主队列。
    std::vector<cluster_op_t*> key_wait_ops;
    // 主请求链表支持普通请求尾插、断连重放头插和按回包顺序摘除。
    cluster_op_t *op_queue_head = NULL, *op_queue_tail = NULL;
    // 客户端拥有的缓存同时保存待回写数据和已发送但尚需防断连的副本。
    writeback_cache_t *wb = NULL;
    // 收到非立即提交写删成功应答的 OSD 集合，下一次同步据此选目标。
    std::set<osd_num_t> dirty_osds;
    // 自上次安排同步以来累计的写入字节和写删笔数，用于判断是否追加同步。
    uint64_t dirty_bytes = 0, dirty_ops = 0;

    // inodes require some extra state for read/write, it's stored here.
    // moreover, robin_hood access is slightly faster than std::map :)
    // 按 inode 复用派生状态，配置缺失可缓存空指针，在途请求可另持共享引用。
    robin_hood::unordered_flat_map<inode_t, std::shared_ptr<inode_cache_t>> inode_cache;
    // 按祖先和依赖它的 inode 成对索引，配置变动时定位需要失效的后代。
    std::set<std::pair<inode_t, inode_t>> inode_cache_children;

    // 首次取密钥时创建的 HTTP 上下文，保存事件和证书校验环境。
    http_context_t *vault_http_ctx = NULL;
    // 在同一上下文中串行发起登录及密钥 GET 的 HTTP 客户端。
    http_co_t *vault_http_cli = NULL;
    // 登录或密钥请求在途时置位，阻止新的队列推进重复发送。
    bool vault_loading = false;
    // 登录响应给出的访问令牌，取密钥时写入请求头，被拒绝后清空。
    std::string vault_token;
    // 预留的认证错误标记，当前令牌检查直接依据令牌内容和刷新时刻。
    bool vault_auth_error = false;
    // 实时时钟上的下一次登录判断期限，零表示需要登录，异常时也用于退避。
    timespec vault_token_expire = {};
    // 按入队顺序保存待取的完整密钥标识，发起 GET 前移走队首。
    std::vector<std::string> vault_key_load_queue;
    // 以完整密钥标识共享加载进度、失败时间和已校验的密钥内容。
    std::map<std::string, vault_load_key_t> vault_keys;

    // 首次 PG 加载回调到达后打开普通请求入口，允许推进离线积压。
    bool pgs_loaded = false;
    // 按池保存上次实际 PG 数，变化时标记该池中尚在排队的请求重新切分。
    std::map<pool_id_t, uint64_t> pg_counts;
    // 注册到事件环后驱动通信层收发并提交本轮 I/O。
    ring_consumer_t consumer;
    // 暂存启动期间登记的通知函数，PG 加载或启动致命错误时调用。
    std::vector<std::function<void(void)>> on_ready_hooks;
    // 枚举任务独立使用的唤醒定时器编号，负值表示当前没有定时器。
    int list_retry_timeout_id = -1;
    // 已安排的最早枚举唤醒时刻，只有更早的期限需要替换定时器。
    timespec list_retry_time = {};
    // 保存尚未结束的 inode 枚举，PG 或连接变化时重新推进。
    std::vector<inode_list_t*> lists;
    // 按目标 OSD 暂存未建立连接的原始协议请求，同一目标可积压多笔。
    std::multimap<osd_num_t, osd_op_t*> raw_ops;
    // 标识主队列正在遍历，防止完成回调重入扫描或重复推进后继请求。
    int continuing_ops = 0;
    // 首次初始化通信层后置位，避免重复初始化和注册事件消费者。
    bool msgr_initialized = false;
    // 非零表示客户端已停止正常推进，析构时写入 ECANCELED，致命错误路径置真。
    int aborted = 0;
    // 保存致命错误的文本原因，供 is_failed 在停止后交给调用者。
    std::string abort_error;

public:
    // 独占集群状态客户端，路由和快照读取依赖它维护的池、PG、节点及 inode 配置。
    std::unique_ptr<etcd_state_client_t> st_cli;
    // 维护 OSD 连接并投递分片，连接变化回调会唤醒请求或触发缓存重放。
    osd_messenger_t* msgr = NULL;

    // 首次需要通信时初始化收发环境，有事件环时一并注册消费者。
    void init_msgr();

    // 分别保留调用参数、配置文件和集群全局配置，重载时重新合并。
    json11::Json::object cli_config, file_config, etcd_global_config;
    // 当前生效的合并配置，供重试、写回、Vault 和通信层共同解析。
    json11::Json::object config;

    // 创建使用 HTTP 访问集群状态的客户端，返回时配置加载可能仍在进行。
    static cluster_client_t* create(ring_loop_t *ringloop, timerfd_manager_t *tfd, json11::Json config);
    // 接管传入的状态客户端，绑定事件回调并启动全局配置加载。
    cluster_client_t(ring_loop_t *ringloop, timerfd_manager_t *tfd, json11::Json config, std::unique_ptr<etcd_state_client_t> st_cli);
    // 取消定时器和通信注册，以 ECANCELED 收尾主队列并释放缓存与 Vault 资源。
    ~cluster_client_t();
    // 提交逻辑请求并通过其回调交付结果，参数错误可在本次调用内完成。
    void execute(cluster_op_t *op);
    // 将已组装的协议操作发给指定 OSD，连接未就绪时按目标暂存。
    void execute_raw(osd_num_t osd_num, osd_op_t *op);
    // PG 加载或客户端中止均结束启动等待，调用者还需检查失败状态。
    bool is_ready();
    // 返回中止标记，非零时将保存的错误文本复制给调用者。
    int is_failed(std::string & error);
    // 已结束启动等待时立即调用，否则保存到启动通知队列。
    void on_ready(std::function<void(void)> fn);
    // 发起同步，有事件环时驱动到回调完成，无环时报告主队列和密钥等待队列是否已空。
    bool flush();
    // 登记关闭自动退出后接收首次致命错误的通知函数。
    void set_on_fatal_error_hook(std::function<void(int, const std::string&)>);

    // 开启写回时返回假，否则按所属池是否全部立即提交判断，未知池返回真。
    bool get_immediate_commit(uint64_t inode);

    // 按字节范围并发枚举各 PG，逐次交回状态、剩余 PG 数、编号和对象集合。
    void list_inode(inode_t inode, uint64_t min_offset, uint64_t max_offset, int max_parallel_pgs, std::function<void(
        int status, int pgs_left, pg_num_t pg_num, std::set<object_id>&& objects)> pg_callback);

protected:
    // 扫描主队列，按经过的毫秒数扣减退避，只推进无前序依赖且已到期的请求。
    void continue_ops(int time_passed = 0);
    // 根据退出策略终止进程或通知等待者与错误钩子，再记录客户端中止状态。
    void fatal_error(int errcode, const std::string & error);

    // 查找或重建 inode 派生信息，缺少配置可返回空项，外部密钥未到时记录 EAGAIN。
    std::shared_ptr<inode_cache_t> inode_cache_get(inode_t ino);
    // 从合并配置读取 Vault 地址、证书、查询路径及以毫秒或秒计的时限。
    void vault_parse_config();
    // 仅在当前令牌可用于 GET 时返回真，登录在途或已处理空令牌失败时返回假。
    bool vault_check_token();
    // 串行推进待加载密钥，先取得令牌，再逐个请求并解析密钥。
    void vault_load_keys();
    // 先关闭 Vault HTTP 客户端，再释放它依赖的上下文。
    void vault_destroy();
    // 校验密钥响应并登记结果，认证被拒时废弃令牌，队列排空后唤醒等待请求。
    void vault_parse_secret(const std::string & key_id, const std::string & err, json11::Json data, int http_status = 0);

    // 全局配置到达后更新客户端参数和通信配置，继续加载 PG 映射。
    void on_load_config_hook(json11::Json::object & config);
    // 记录各池实际 PG 数，重新提交离线请求并依次通知启动等待者。
    void on_load_pgs_hook(bool success);
    // 比较新旧 PG 数并标记受影响请求，清除派生 inode 缓存后恢复队列。
    void on_change_pool_config_hook();
    // PG 状态变化可能恢复主节点，重新尝试挂起的普通请求和枚举。
    void on_change_pg_state_hook(pool_id_t pool_id, pg_num_t pg_num, osd_num_t prev_primary);
    // 使该 OSD 的拓扑距离失效，并用新地址重试客户端正在等待的连接。
    void on_change_osd_state_hook(osd_num_t peer_osd);
    // 放置树变化时清空本机和各 OSD 的距离缓存，供下次选副本重算。
    void on_change_node_placement_hook();
    // inode 修改或删除时沿反向依赖清理自身及后代的快照和密钥缓存。
    void on_change_inode_hook(uint64_t inode, bool removed);

    // 重置执行进度并校验请求，再按条件更新、写回、普通排队或同步分流。
    void execute_internal(cluster_op_t *op);
    // 条件写删只允许一个条带，重叠缓存同步成功后以 nosync 跳过重复前置同步。
    void execute_cas(cluster_op_t *op, bool nosync = false);
    // 把断连重放请求插到队首，同时增加受它阻挡的后续请求等待数。
    void unshift_op(cluster_op_t *op);
    // 恢复读写的切分、发送或收尾阶段，返回 1 表示已摘队，0 表示尚未收尾。
    int continue_rw(cluster_op_t *op);
    // 校验池、对齐、只读和密钥条件，返回假时请求已回调或已转入密钥等待。
    bool check_rw(cluster_op_t *op);
    // 按当前层的条带边界拆分字节范围和缓冲区，池不存在或无 PG 时返回假。
    bool slice_rw(cluster_op_t *op);
    // 仅为非零且比已有安排更早的毫秒间隔重设共享重试定时器。
    void reset_retry_timer(int new_duration);
    // 尝试投递第 i 片，区分已发送、刚发起连接和暂不可用，可为条件更新改用专属回调。
    int try_send(cluster_op_t *op, int i, std::function<void(osd_op_t *op_part)> cb = nullptr);
    // 向仍连接的脏 OSD 分发同步并汇总结果，失败时恢复待同步目标和缓存状态。
    int continue_sync(cluster_op_t *op);
    // 为指定目标构造同步报文并计入父请求的在途数。
    void send_sync(cluster_op_t *op, cluster_op_part_t *part);
    // 核对应答长度、合并错误并登记成功分片，在途归零且无退避时恢复父请求。
    void handle_op_part(cluster_op_part_t *part);
    // 把有效网络分片的覆盖位按请求内偏移合并到总位图，保留已命中的层。
    void copy_part_bitmap(cluster_op_t *op, cluster_op_part_t *part);
    // 摘链并解除后继依赖，内部刷写先回调更新缓存，普通请求在解除依赖后回调。
    void erase_op(cluster_op_t *op);
    // 从前序同步和内部刷写计算当前请求的等待数，没有阻挡时直接启动。
    void calc_wait(cluster_op_t *op);
    // 按前序操作类型和标志给相关后继增减等待数，收集刚解除阻挡的请求再推进。
    void inc_wait(uint64_t opcode, uint64_t flags, cluster_op_t *next, int inc);

    // 逆序推进活动枚举，使本轮完成并移除的任务不影响前面的任务。
    void continue_lists();
    // 在并发上限内启动待枚举 PG，返回假表示整个枚举已释放。
    bool continue_listing(inode_list_t *lst);
    // 检查池和 PG 数，未交付结果时可重建列表，已交付后映射变化则报告 EAGAIN。
    bool restart_listing(inode_list_t* lst);
    // 跳过已发或已完成的 PG，按重试期限、连接状态和上线期限决定是否再次启动。
    void retry_start_pg_listing(inode_list_pg_t *pg);
    // 根据 PG 状态和目标连接选择枚举节点，返回等上线、等连接或已发送。
    int start_pg_listing(inode_list_pg_t *pg);
    // 向一个目标 OSD 提交限定 inode 和条带范围的枚举请求并收集其结果。
    void send_list(inode_list_osd_t *cur_list);
    // 比较绝对唤醒时刻，仅为更早的枚举期限设置对应毫秒延时。
    void set_list_retry_timeout(int ms, timespec new_time);
    // 本 PG 的在途请求收齐后，按重试选项延后 EPIPE 或 EAGAIN，否则交付对象集合。
    void finish_list_pg(inode_list_pg_t *pg, bool retry_epipe);
    // 全部 PG 结束后移除并释放枚举及其子项，返回真表示调用方不能再访问它。
    bool check_finish_listing(inode_list_t *lst);
    // 指定 OSD 连通后取出该目标积压的原始操作，补入连接编号再投递。
    void continue_raw_ops(osd_num_t peer_osd);

    // 从存在在线状态的候选副本中随机选择，无可选节点时返回零。
    osd_num_t select_random_osd(const std::vector<osd_num_t> & osds);
    // 选择与本机共享最近放置树祖先的可用副本，返回零时保留主节点。
    osd_num_t select_nearest_osd(const std::vector<osd_num_t> & osds);

    // 缓存需要借用客户端内部入口，把首次刷写和故障重放放入不同队列位置。
    friend class writeback_cache_t;
    friend class cluster_client_test_t;
};
