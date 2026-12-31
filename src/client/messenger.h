// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#pragma once

#include <sys/types.h>
#include <stdint.h>
#include <arpa/inet.h>

#include <set>
#include <map>
#include <deque>
#include <vector>

#include <openssl/types.h>

#ifdef WITH_ISAL_CRYPTO
#include <isa-l_crypto/aes_gcm.h>
#endif

#include "../util/xxh_x86dispatch.h"
#include "../util/robin_hood.h"
#include "malloc_or_die.h"
#include "json11/json11.hpp"
#include "msgr_op.h"
#include "timerfd_manager.h"
#include "addr_util.h"
#include "msgr_handshake.h"
#include <ringloop.h>

// 接收阶段标识保留了消息头、请求体和应答体三种区分。
#define CL_READ_HDR 1
#define CL_READ_DATA 2
#define CL_READ_REPLY_DATA 3
// 表示连接已登记到待发送队列，用于合并重复的写唤醒。
#define CL_WRITE_READY 1

// 主动 TCP 拨号尚未通过 SO_ERROR 检查。
#define PEER_CONNECTING 1
// TCP 已可收发，主动连接还要通过配置查询才能发布给业务层。
#define PEER_CONNECTED 2
// 接收端已接通 RDMA 队列对，尚需用 TCP 发完配置应答。
#define PEER_RDMA_CONNECTING 3
// 后续消息经 RDMA 工作队列收发。
#define PEER_RDMA 4
// 已停止接收新操作，可能仍在等待异步引用归零。
#define PEER_STOPPED 5

// 有消息体时校验负载，空负载不附带摘要。
#define MSGR_CSUM_PAYLOAD 1
// 完整校验模式将协议头和消息体一起纳入摘要。
#define MSGR_CSUM_FULL 2
// 双方都选择此模式且连接已加密时使用 GCM 认证。
#define MSGR_CSUM_GCM 4
// 接收端协商出的模式暂未启用，待配置应答发送完毕后清除此位。
#define MSGR_CSUM_NEG 8

// 未显式指定配置路径时读取这一系统文件。
#define VITASTOR_CONFIG_PATH "/etc/vitastor/vitastor.conf"

// 默认按发送向量的平均段长是否达到 32 KiB 决定零拷贝候选资格。
#define DEFAULT_MIN_ZEROCOPY_SEND_SIZE 32*1024

// 传输加密每个方向使用的 AES 密钥长度，以字节计。
#define AES_256_GCM_KEY_SIZE 32
// 派生材料中为每个方向保留的 GCM 初始向量字节数。
#define AES_256_GCM_IV_SIZE 12

// 配置 JSON 等简单负载以 1 MiB 为接收分配上限。
#define MAX_SIMPLE_PAYLOAD_SIZE 1048576

// 释放记录指向单独分配的发送缓冲，解除引用后用 free 回收。
#define MSGR_SENDP_BUF 1
// 入站操作的应答已编码完，发送引用解除后可删除操作。
#define MSGR_SENDP_IN 2
// 出站请求仍归应答或取消路径管理，发送回收不能直接删除它。
#define MSGR_SENDP_OUT 4
// 当前发送批次仍引用该项，队首回收不得越过它。
#define MSGR_SENDP_REF 8

struct osd_client_t;

// 为发送批次记录需要延迟回收的缓冲或操作，支持完成通知乱序到达。
struct msgr_sendp_t
{
    // 由标志区分独立内存和操作指针，部分操作也可只登记引用。
    void *buf;
    // 组合资源类别和引用状态，决定何时以及如何释放。
    uint32_t flags;
};

#ifdef WITH_RDMA
// 单条连接的队列对、收发缓冲和在途工作请求由此对象持有。
struct msgr_rdma_connection_t;
// 同一设备上的连接共享设备上下文及完成通道。
struct msgr_rdma_context_t;
#endif

// 写方向按数据块推进 XTS 加密，状态可跨越多个发送段。
class op_aes_xts_encrypt_t;
// 读方向保留按块解密及快照密钥选择所需的状态。
class op_aes_xts_decrypt_t;
// 由加密实现销毁无法继续缓存的写上下文。
void destroy_aes_xts_encrypt(op_aes_xts_encrypt_t *encrypt_ctx);
// 释放读方向上下文，供池清理和连接停止路径使用。
void destroy_aes_xts_decrypt(op_aes_xts_decrypt_t *decrypt_ctx);

// 宿主可把握手识别出的用户与权限信息关联到连接。
struct user_info_t;

// 一条主动或被动连接的完整状态，贯穿建连、消息收发、断开和延迟销毁。
struct osd_client_t
{
    // 消息器分配的连接编号，零表示尚未分配，异步操作据此重新查表。
    uint64_t client_id = 0;
    // 在途收发及停止过程持有的引用数，普通停止待其归零才销毁对象。
    int refs = 0;

    // 实际对端套接字地址，选择 RDMA 网络时也要匹配它。
    sockaddr_storage peer_addr = {};
    // 主动连接保存目标服务端口，被动连接保存来端端口，均为主机字节序。
    int peer_port = 0;
    // TCP 描述符，尚未绑定、已关闭或纯 CM 连接时可为负值。
    int peer_fd = -1;
    // 当前传输阶段决定能否接收、如何发送以及是否参与保活。
    int peer_state = 0;
    // 主动 TCP 拨号的一次性定时器编号，负值表示无需撤销。
    int connect_timeout_id = -1;
    // 探测等待的剩余保活节拍，收到消息或探测完成后清零。
    int ping_time_remaining = 0;
    // 距发起下一次空闲探测的剩余节拍，正常接收会刷新窗口。
    int idle_time_remaining = 0;
    // 主动连接期望访问的 OSD 编号，配置应答必须与它相符。
    osd_num_t osd_num = 0;
    // 被动连接从配置请求取得的来端 OSD 编号，零表示未声明节点身份。
    osd_num_t in_osd_num = 0;
    // 被动接入时为真，用于选择握手的服务端角色。
    bool is_incoming = false;

    // 连接独占的接收暂存区，普通 TCP 读取先在此拼装协议消息。
    uint8_t *in_buf = NULL;

#ifdef WITH_RDMA
    // 可在升级协商期间预建，实际是否走 RDMA 仍由连接阶段决定。
    msgr_rdma_connection_t *rdma_conn = NULL;
#endif

    // 该连接是否启用传输加密，与最终协商的协议摘要模式分别记录。
    bool gcm_enabled = false;
    // 握手进行中持有其状态和待发字节，握手结束并排空输出后可释放。
    msgr_handshake_i *hs = NULL;
    // 保存握手产出的对端身份与证书，供配置验证和宿主权限判断使用。
    msgr_handshake_result_t hs_result;
    // 与上层共享认证用户信息，使该连接上的请求可沿用身份。
    std::shared_ptr<user_info_t> user_info;
    // 分别保存发送和接收方向的派生材料，供传输加密及可选摘要使用。
    std::vector<uint8_t> my_key, peer_key;
    // 收发方向独立推进初始向量计数，更新相应方向密钥时归零。
    uint64_t my_iv_ctr = 0, peer_iv_ctr = 0;
#ifdef WITH_ISAL_CRYPTO
    // ISA-L 后端分别缓存本端发送和对端接收方向的预处理密钥。
    isal_gcm_key_data my_key_isal, peer_key_isal;
    // 当前消息跨段加密时保留的 ISA-L 发送状态。
    isal_gcm_context_data *enc_ctx = NULL;
    // 当前消息跨段解密和认证时保留的 ISA-L 接收状态。
    isal_gcm_context_data *dec_ctx = NULL;
#else
    // OpenSSL 后端为当前发送消息保留独立的加密上下文。
    EVP_CIPHER_CTX *enc_ctx = NULL;
    // 接收方向单独持有解密上下文，允许同时推进收发。
    EVP_CIPHER_CTX *dec_ctx = NULL;
#endif
    // 输出空间不足时暂存尚未完整写出的 16 字节认证标签。
    uint8_t enc_tag[16];
    // 发送标签中仍需写出的字节数，归零表示标签已写完。
    size_t enc_tag_size = 0;
    // 认证标签跨接收批次时在此拼接完整的 16 字节。
    uint8_t dec_tag[16];
    // 已收集的标签字节数，和发送方向的剩余计数含义不同。
    size_t dec_tag_size = 0;

    // Peer feature flags
    // 对端声明支持后，按预期序号检查新到的请求头。
    bool check_sequencing = false;
    // 配置应答公布的 PG 锁能力，决定对等阶段能否采用锁协议。
    bool enable_pg_locks = false;
    // 对端是否支持删除墓碑，PG 汇总成员能力时读取此值。
    bool enable_tombstones = false;

    // Read state
    // 编解码发现不可继续的错误时置位，区别于暂时缺少输入或输出空间。
    bool io_error = false;
    // 尚待消费的可读通知数，从零变为一时才将连接加入读队列。
    int read_ready = 0;
    // 当前正在拼装的入站请求，或根据应答序号找回的原出站操作。
    osd_op_t *read_op = NULL;
    // 固定协议头之后还应接收的总字节数，按模式可包含尾部摘要。
    size_t read_op_size = 0;
    // 从固定消息头起累计的解析字节位置，跨多次接收保留。
    size_t read_op_pos = 0;
    // 暂存读取时描述单个接收区，直接接收时基址置空以区分路径。
    iovec read_iov = { 0 };
    // 正在提交或等待完成的接收描述，非零向量数阻止重复提交。
    msghdr read_msg = { 0 };
    // 大负载直接接收的目标片段，已读前缀在完成处理时移除。
    std::vector<iovec> recv_list;
    // 与接收向量逐项对应，标出哪些字节应跳过摘要计算。
    std::vector<int> recv_flags;
    // 下一条入站请求期望的序号，首个请求从一开始。
    uint64_t read_op_id = 1;
    // 读应答携带加密数据时，跨接收片段保留 XTS 解密进度。
    op_aes_xts_decrypt_t *xts_dec_ctx = NULL;
    // 直接接收前保存的明文输出位置，最大 size_t 值表示没有待原地解密段。
    size_t read_op_inline_decrypt_pos = 0;
    // 已交给 XTS 解密器的密文负载字节数，不含协议头和位图。
    size_t read_op_inline_decrypt_in = 0;
    // 保存本连接协商出的校验模式及等待配置应答发完的过渡标志。
    int proto_csum_status = 0;
    // 接收过程中逐段累计 XXH3 摘要，整条消息收齐后核对。
    XXH3_state_t* read_csum_state = NULL;

    // Incoming operations
    // 已完整收到但尚未提交应答的入站操作，回送时从这里移除。
    std::vector<osd_op_t*> received_ops;

    // Outbound operations
    // 按连接内请求序号保存待应答操作，收到对应应答头后转交接收路径。
    robin_hood::unordered_flat_map<uint64_t, osd_op_t*> sent_ops;
    // 主动发送时先递增再赋给请求头，因此首个序号为一。
    uint64_t send_op_id = 0;

    // PGs dirtied by this client's primary-writes
    // 记录此连接写脏的池和 PG，PG 重置时据此找出需要断开的客户端。
    std::set<pool_pg_num_t> dirty_pgs;

    // Write state
    // 等待编码的出站请求和入站应答共用一个先进先出队列。
    std::deque<osd_op_t *> write_ops;
    // 当前正在编码的操作，单批空间不足时留到下一批继续。
    osd_op_t *write_op = NULL;
    // 当前操作已经编码到的字节位置，不能据此判断对端是否收到。
    size_t write_op_pos = 0;
    // 当前套接字发送描述，向量数非零时避免重复提交同一批数据。
    msghdr write_msg = { 0 };
    // 已进入待发送队列时置为就绪，队列消费前不再重复登记。
    int write_state = 0;
    // Socket is writable. Only tracked with use_sync_send_recv, io_uring doesn't need it
    // 同步发送遇到写满后清除，收到可写通知才继续发送尾部。
    bool write_ready = true;
    // 本批尚未交给套接字的连续或分散数据段，短写时保留剩余部分。
    std::vector<iovec> send_list;
    // 当前发送向量剩余总字节数，用于判断短写和平均段长。
    size_t send_list_size = 0;
    // 回收队首对应的绝对序号，使旧批次通知不依赖可变化的容器下标。
    uint64_t next_send_free = 0;
    // 按发送顺序保存延迟释放项，乱序完成只能先解除对应区间引用。
    std::deque<msgr_sendp_t> send_free;
    // 写负载跨批编码时保留 XTS 分块加密状态。
    op_aes_xts_encrypt_t *xts_enc_ctx = NULL;
    // 发送方向独立累计当前消息的 XXH3 摘要。
    XXH3_state_t* write_csum_state = NULL;

    // 传输停止后释放缓冲、取消未完成操作并销毁连接私有加密状态。
    ~osd_client_t();
    // 先清空待应答索引再逐个取消，允许取消回调重入上层。
    void cancel_ops();
    // 解除绝对序号区间 [from, to) 的引用，仅从队首连续回收安全项。
    void unref_send_free(uint64_t from, uint64_t to);
};

// 对一台尚未发布可用连接的 OSD 保存候选地址、在途尝试和重试进度。
struct osd_wanted_peer_t
{
    // 保存对端原始公告，判断下一次状态更新是否真的更换了地址。
    json11::Json raw_address_list;
    // 根据本端网络角色筛选后的拨号列表，无匹配时回退到原列表。
    json11::Json address_list;
    // 最新公告中的 TCP 服务端口，下一次尝试再复制到当前目标。
    int port = 0;
    // FIXME: Remove separate WITH_RDMACM?
#ifdef WITH_RDMACM
    // 对端公布的 CM 服务端口，零值使调度器跳过 CM 尝试。
    int rdmacm_port = 0;
#endif
    // 整轮候选耗尽时记录的墙钟秒数，供下一轮检查最小间隔。
    time_t last_connect_attempt = 0;
    // 前者阻止重复建连，后者要求下一次失败后从候选首项重新开始。
    bool connecting = false, address_changed = false;
    // 当前地址在筛选列表中的零基下标，整轮失败后归零。
    int address_index = 0;
    // 本次已经选中的地址快照，独立于后续公告更新。
    std::string cur_addr;
    // 本次保存的 TCP 端口，也供 CM 异步失败后回退使用。
    int cur_port = 0;
};

struct osd_op_stats_t
{
    uint64_t op_stat_sum[OSD_OP_MAX+1] = { 0 };
    uint64_t op_stat_count[OSD_OP_MAX+1] = { 0 };
    uint64_t op_stat_bytes[OSD_OP_MAX+1] = { 0 };
    uint64_t subop_stat_sum[OSD_OP_MAX+1] = { 0 };
    uint64_t subop_stat_count[OSD_OP_MAX+1] = { 0 };
};

// 工作线程可代主环提交网络 I/O，再把完成通知接回宿主循环。
class msgr_iothread_t;

#ifdef WITH_RDMA
struct rdma_event_channel;
struct rdma_cm_id;
struct rdma_cm_event;
struct ibv_context;
struct osd_messenger_t;
// CM 地址解析到连接建立之间的临时状态，成功后转换为正式连接。
struct rdmacm_connecting_t;
#endif

// 接收解析器通过统一接口访问暂存、直接接收或加密输入。
class msgr_op_reader_t;
// 消息编码器通过统一接口输出到发送向量或连续缓冲。
class msgr_op_writer_t;

// 客户端与 OSD 共用的消息调度器，管理对端发现、传输协商、请求匹配和断连。
struct __attribute__((visibility("default"))) osd_messenger_t
{
protected:
    // 复制读取器需访问消息器的接收缓冲和分段解密接口。
    friend class copy_op_reader_t;
    // 加密读取器可取用接收方向的 GCM 上下文池。
    friend class gcm_op_reader_t;
    // 直接读取器根据协议字段构造目标接收向量。
    friend class get_op_reader_t;
    // 连续缓冲写入器复用消息器的负载加密及编码逻辑。
    friend class copy_op_writer_t;
    // 加密写入器需要从消息器取得并归还发送方向的 GCM 状态。
    friend class gcm_op_writer_t;
    // 向量写入器可为当前发送批次登记暂存缓冲及延迟释放项。
    friend class get_op_writer_t;
    // 连接状态对象可访问消息器内部的收发与资源管理接口。
    friend struct osd_client_t;

    // 周期保活定时器的注册编号，负值表示尚未注册或已经清除。
    int keepalive_timer_id = -1;
    // 上次保活回调的单调时钟采样，用于识别密集补触发。
    timespec keepalive_last = {};

    // 每条连接接收暂存区的字节容量，也是大负载直接接收的判断门槛。
    uint32_t receive_buffer_size = 0;
    // 一轮候选全部失败后至少等待的秒数。
    int peer_connect_interval = 0;
    // 单次建连等待秒数，注册定时器时转换为毫秒。
    int peer_connect_timeout = 0;
    // 对端持续无接收活动多少个一秒节拍后发起探测。
    int osd_idle_timeout = 0;
    // 发出探测后允许等待对端活动的节拍数。
    int osd_ping_timeout = 0;
    int log_level = 0;
    // 为真时直接调用非阻塞套接字收发，短写依赖可写事件继续。
    bool use_sync_send_recv = false;
    // 零拷贝发送所需平均向量段长，以字节计，负值禁用，零值不限长度。
    int min_zerocopy_send_size = DEFAULT_MIN_ZEROCOPY_SEND_SIZE;
    // 有外层事件环且数量为正时创建对应数量的网络工作线程。
    int iothread_count = 0;
    // 密码上下文回收时比较的缓存数量门槛，超过后直接销毁。
    int max_cipher_pool_size = 256;
    // 强制经接收暂存区复制负载，关闭大块数据直接接收优化。
    bool rxbounce = false;

    // 本端握手证书，客户端和 OSD 从不同配置键读取。
    std::string client_cert;
    // 与本端握手证书匹配的私钥配置。
    std::string client_key;
    // 验证对端 OSD 身份所用的证书信任根。
    std::string osd_ca;
    // OSD 接受普通客户端时使用的信任根。
    std::string client_ca;
    // OSD 用于识别管理身份的独立信任根配置。
    std::string admin_ca;

#ifdef WITH_RDMA
    // 允许初始化普通 RDMA 设备，最终能力还取决于可用上下文。
    bool use_rdma = true;
    // 选择由 RDMA 连接管理器推进建连，替代普通设备预枚举路径。
    bool use_rdmacm = false;
    // CM 模式可禁止 TCP 拨号及失败回退。
    bool disable_tcp = false;
    // 指定 RDMA 设备名称，空字符串不按名称限制枚举。
    std::string rdma_device;
    // 设备上的物理端口号，与网络服务监听端口分开配置。
    uint64_t rdma_port_num = 1;
    // 建立 RDMA 路径时传入的最大传输单元配置。
    int rdma_mtu = 0;
    // 设备全局标识表的索引，未指定时保留负值供自动选择。
    int rdma_gid_index = -1;
    // 分别设置 RDMA 路径的流量类别和服务等级。
    uint8_t rdma_traffic_class = 0, rdma_sl = 0;
    // 控制新建路径是否设置流标签。
    bool rdma_set_flow_label = false;
    // 消息器持有的设备上下文，按对端网络选择并在析构时统一释放。
    std::vector<msgr_rdma_context_t *> rdma_contexts;
    // 分别限制每次工作请求的散布段数、在途发送数和预投递接收数。
    uint64_t rdma_max_sge = 0, rdma_max_send = 0, rdma_max_recv = 0;
    // 本端单条 RDMA 消息字节上限，普通升级时还要与对端容量取较小值。
    uint64_t rdma_max_msg = 0;
    // 承载 CM 地址、路由和连接状态通知的共享事件通道。
    rdma_event_channel *rdmacm_evch = NULL;
    // 按 CM 标识查找已建立的连接，供断开等后续事件使用。
    robin_hood::unordered_flat_map<rdma_cm_id*, osd_client_t*> rdmacm_connections;
    // 按 CM 标识保存尚在解析或握手的连接尝试及其超时资源。
    robin_hood::unordered_flat_map<rdma_cm_id*, rdmacm_connecting_t*> rdmacm_connecting;
#endif

    // 共享握手环境启用后，新连接由此决定是否建立传输加密状态。
    bool gcm_enabled = false;
    // 持有本端凭据及信任配置，为每条加密连接创建独立握手对象。
    msgr_handshake_ctx_i *hs_ctx = NULL;

    // 上报错误码和原因，未安装宿主钩子时终止进程。
    void fatal_error(int errcode, const std::string & error);
    // 检查不同角色所需凭据，建立可供多条连接共享的握手环境。
    void init_tls();
    // 在连接清理后销毁共享握手环境和缓存的传输加密状态。
    void destroy_tls();
    // 为连接启动握手及首批输出，返回真不表示对端认证已经结束。
    bool init_tls_client(osd_client_t *cl);
    // 保留按接收来源区分握手推进方式的接口声明。
    bool do_tls_handshake(osd_client_t *cl, bool from_recv = false);
    // 两个开关分别指定是否更新本端发送和对端接收方向的派生材料。
    bool derive_aes_keys(osd_client_t *cl, bool update_my, bool update_peer);

    // 可选收发工作线程集合，套接字路径按描述符分配工作环。
    std::vector<msgr_iothread_t*> iothreads;
    // 待处理读就绪的连接编号，消费时再确认连接仍处于 TCP 接收态。
    std::vector<uint64_t> read_ready_clients;
    // 等待异步发送机会的连接编号，提交环空间不足时保留未处理部分。
    std::vector<uint64_t> write_ready_clients;
    // We don't use ringloop->set_immediate here because we may have no ringloop in client :)
    // 已收齐并通过校验的操作先排队，再统一分派入站执行或出站回调。
    std::deque<osd_op_t*> set_immediate_ops;

    // 缓存已结束写操作归还的 XTS 加密上下文。
    std::vector<op_aes_xts_encrypt_t*> encrypt_xts_pool;
    // 读操作的 XTS 解密上下文独立复用，避免与写方向混用。
    std::vector<op_aes_xts_decrypt_t*> decrypt_xts_pool;

#ifdef WITH_ISAL_CRYPTO
    // ISA-L 发送方向可复用的消息认证加密状态。
    std::vector<isal_gcm_context_data*> encrypt_gcm_pool;
    // ISA-L 接收方向可复用的解密认证状态。
    std::vector<isal_gcm_context_data*> decrypt_gcm_pool;
#else
    // OpenSSL 发送方向空闲上下文，结束时由传输清理路径统一释放。
    std::vector<EVP_CIPHER_CTX*> encrypt_gcm_pool;
    // OpenSSL 接收方向空闲上下文，独立于发送池。
    std::vector<EVP_CIPHER_CTX*> decrypt_gcm_pool;
#endif

public:
    // 宿主提供的定时器和描述符事件管理器，保活及建连都依赖它。
    timerfd_manager_t *tfd = NULL;
    // 可选宿主事件环，空指针使客户端直接采用同步套接字收发。
    ring_loop_i *ringloop = NULL;
    // 记录环是否支持零拷贝发送，具体批次还需通过长度门槛。
    bool has_sendmsg_zc = false;
    // 主动和被动连接共用的下一个本地编号，从一开始保留零值。
    uint64_t next_client_id = 1;
    // osd_num = 0 for client messenger, osd_num > 0 for OSD messenger
    // 本机身份决定证书来源、网络选择以及是否在配置请求中声明节点编号。
    osd_num_t osd_num = 0;
    // 单个存储条目的位图字节数，用于限制副本写属性及检查位图应答。
    uint32_t clean_entry_bitmap_size = 0;
    // 后端数据块字节数，接收副本写时据此限制单次数据长度。
    uint32_t bs_block_size = 0;
    // 接收主写请求前允许分配的最大数据字节数，由 OSD 提供。
    uint32_t max_write_request_size = 0;
    // 按本地连接编号持有全部连接，包含尚在拨号或等待引用归零的对象。
    robin_hood::unordered_flat_map<uint64_t, osd_client_t*> clients;
    // 按目标 OSD 编号发布通过配置验证的主动连接，业务请求由此选路。
    robin_hood::unordered_flat_map<osd_num_t, osd_client_t*> osd_peers;
    // TCP 就绪事件通过文件描述符反查连接，停止时先撤销此索引。
    robin_hood::unordered_flat_map<int, osd_client_t*> clients_by_fd;
    // 按目标 OSD 编号保存尚未满足的连接需求及重试状态。
    robin_hood::unordered_flat_map<osd_num_t, osd_wanted_peer_t> wanted_peers;
    // 客户端选址使用的公共网段文本，必要时回退到集群网。
    std::vector<std::string> osd_networks;
    // 已解析的公共网掩码，用于筛选对端地址及普通 RDMA 设备。
    std::vector<addr_mask_t> osd_network_masks;
    // OSD 之间优先使用的集群内部网络范围。
    std::vector<std::string> osd_cluster_networks;
    // OSD 主动连接时以这些掩码筛选多地址公告。
    std::vector<addr_mask_t> osd_cluster_network_masks;
    // 合并后的公共网和集群网名称，供监听地址选择使用。
    std::vector<std::string> all_osd_networks;
    // 汇集两类掩码，OSD 枚举本机可监听接口时按此匹配。
    std::vector<addr_mask_t> all_osd_network_masks;
    // 本端拟协商的协议校验模式，零值关闭本端校验协商。
    int use_proto_checksums = 0;
    // 开启校验协商时允许接受的最低模式值，低于它会拒绝连接。
    int force_proto_checksums = 0;
    // op statistics
    osd_op_stats_t stats, recovery_stats;

    // 宿主设置配置与事件管理器后调用，建立传输资源并启动保活。
    void init();
    // 创建配置数量的网络工作线程并将其通知接入外层事件环。
    void init_iothreads();
    // 首次传真解析完整配置，后续传假只刷新可动态调整的部分。
    void parse_config(const json11::Json & config, bool init);
    // 根据 OSD 状态公告发起或更新异步建连，返回时连接可能尚未可用。
    void connect_peer(osd_num_t osd_num, json11::Json peer_state);
    // 按编号停止连接，通常等待引用归零，析构时才要求强制删除。
    void stop_client(uint64_t client_id, bool force_delete = false);
    // 从主索引移除连接再析构，取消回调不会重新找到旧对象。
    void destroy_client(osd_client_t *cl);
    // 输入本次单调时钟采样，返回真表示跳过密集补触发的保活扫描。
    bool keepalive_catch_up(const timespec & now);
    // 投递主动请求或入站应答，失效连接可能在此同步触发取消。
    void outbox_push(osd_op_t *cur_op);
    // 完整入站操作交给宿主执行，OSD 在此进入协议命令分派。
    std::function<void(osd_op_t*)> exec_op;
    // 连接发布或失效后通知宿主，宿主查对端表区分接通和断开。
    std::function<void(osd_num_t)> repeer_pgs;
    // 入站 OSD 连接停止时按其节点编号通知宿主解除相关 PG 锁。
    std::function<void(osd_num_t)> break_pg_locks;
    // 宿主可核验对端存储配置并记录特性，返回假时拒绝发布连接。
    std::function<bool(osd_client_t*, json11::Json)> check_config_hook;
    // 握手产生身份结果后交给宿主建立连接对应的用户信息。
    std::function<void(osd_client_t*)> handshake_hook;
    // 安装后由宿主接管消息器的致命错误码和原因。
    std::function<void(int, const std::string&)> on_fatal_error_hook;
    // 消费可读连接队列并分派已完成消息，提交读取不保证本轮收齐。
    void read_requests();
    // 重试已排队的 TCP 发送，提交空间不足时保留后续连接。
    void send_replies();
    // 监听描述符可读时接入全部待处理 TCP 连接，直到队列暂空。
    void accept_connections(int listen_fd);
    // 停止网络工作线程并清理消息器持有的线程集合。
    void destroy_iothreads();
    // 撤销保活，清理连接，再释放线程、设备和加密资源。
    ~osd_messenger_t();

    // 从指定或默认文件读取配置对象，文件不可读时允许调用者继续合并。
    static json11::Json::object read_config(const json11::Json & config);
    // 按来源逐键覆盖配置，两层 etcd 均跳过本地专用参数。
    static json11::Json::object merge_configs(const json11::Json::object & cli_config,
        const json11::Json::object & file_config,
        const json11::Json::object & etcd_global_config,
        const json11::Json::object & etcd_osd_config);

#ifdef WITH_RDMA
    // 查询当前是否存在可用于普通 RDMA 协商的设备上下文。
    bool is_rdma_enabled();
    // 接收端用对方地址和消息字节上限准备升级，成功返回应答所需字段。
    json11::Json connect_rdma(uint64_t client_id, std::string rdma_address, uint64_t client_max_msg);
#endif
#ifdef WITH_RDMACM
    // 查询是否选择 CM 建连模式，不代表已有连接建立成功。
    bool is_use_rdmacm();
    // 在指定地址和 CM 端口监听，通过输出参数交回实际绑定端口。
    rdma_cm_id *rdmacm_listen(const std::string & bind_address, int rdmacm_port, int *bound_port, int log_level);
    // 释放先前建立的 CM 监听标识，停止接受该监听点的新连接。
    void rdmacm_destroy_listener(rdma_cm_id *listener);
#endif
    // 根据本机凭据配置判断是否请求加密，不能替代单条连接的认证结果。
    bool is_encryption_enabled();

    void inc_op_stats(osd_op_stats_t & stats, uint64_t opcode, timespec & tv_begin, timespec & tv_end, uint64_t len);
    void measure_exec(osd_op_t *cur_op);

protected:
    // 将配置名称转换为校验模式，空值使用调用方传入的默认策略。
    int parse_proto_checksums(const json11::Json & val, int default_value);
    // 复查待连状态和重试间隔，选择当前地址及可用传输方式。
    void try_connect_peer(uint64_t osd_num);
    // 对指定地址端口启动 TCP 拨号，也承接 CM 失败后的回退。
    void try_connect_peer_tcp(osd_num_t peer_osd, const char *peer_host, int peer_port);
    // 已连接套接字的就绪事件入口，负责排读、恢复短写或停止连接。
    void handle_peer_epoll(int peer_fd, int epoll_events);
    // 从套接字读取拨号结果，成功后切换监听并发起配置验证。
    void handle_connect_epoll(int peer_fd);
    // 负错误码触发地址重试，成功时清除待连记录并通知宿主。
    void on_connect_peer(osd_num_t peer_osd, int errcode, uint64_t client_id);
    // 发出异步配置查询，只有应答通过检查才登记可用 OSD 连接。
    void check_peer_config(osd_client_t *cl);
    // 保留按连接取消 OSD 操作的接口，当前停止路径由连接析构收尾。
    void cancel_osd_ops(osd_client_t *cl);
    // 单操作取消接口声明，实际断连回调由操作对象的取消方法分派。
    void cancel_op(osd_op_t *op);

    // 按同步或异步方式推进 TCP 发送，返回真也可能仍在等待资源。
    bool try_send(osd_client_t *cl);
    // 根据传输和事件环状态立即尝试发送或登记一次待发送唤醒。
    bool wakeup_send(osd_client_t *cl);
    // 按发送结果及后续通知标志推进短写、解除批次引用或停止连接。
    bool handle_send(int result, bool prev, bool more, osd_client_t *cl, uint64_t free_from, uint64_t free_to);
    // 用指定写入器编码当前操作，空间不足时保留进度供下一批继续。
    bool op_write_to(osd_client_t *cl, msgr_op_writer_t & wr);
    // 从队首取下一条消息，按协商模式重置发送摘要状态。
    void next_write_op(osd_client_t *cl);
    // 分段写缓冲接口以字节描述源和目标，并分别传递跳过校验及进度参数。
    bool op_write_buf(osd_client_t *cl, uint8_t *src, size_t src_len, uint8_t *dst, size_t dst_len, bool skip_csum, size_t & from, size_t & done);
    // 数据复制接口通过引用传递源位置和本次已写字节数。
    bool op_copy_data_to(osd_client_t *cl, uint8_t *dst, size_t dst_len, size_t & from, size_t & done);
    // 向限定容量的连续缓冲输出握手或操作数据，返回本批写入字节数。
    size_t copy_ops_to(osd_client_t *cl, uint8_t *dst, size_t dst_len);
    // 按写入器类型批量编码队列中的操作，并登记对应的延迟回收记录。
    template<typename T> size_t copy_ops_to_with(osd_client_t *cl, uint8_t *dst, size_t dst_len);

    // 消费一次接收的字节数或负错误码，同时归还在途连接引用。
    void handle_read(int result, osd_client_t *cl);
    // 先消费握手输入，再按连接加密状态选择消息读取器。
    bool handle_read_buffer(osd_client_t *cl, uint8_t *curbuf, size_t bufsize);
    // 用指定读取器解析当前批次中的多条消息，半条消息留到下一批。
    template<typename T> bool handle_buffer_with(osd_client_t *cl, uint8_t *curbuf, size_t bufsize);
    // 区分请求和应答头，检查请求序号或找回待应答的原操作。
    bool handle_hdr(osd_client_t *cl);
    // 按入站操作码核对负载长度上限，再准备接收数据所需缓冲。
    bool allocate_op_buffers(osd_client_t *cl);
    // 结合原请求和应答返回值确定数据、位图等后续接收尺寸。
    bool allocate_reply_buffers(osd_client_t *cl, osd_op_t *op);
    // 从当前字节位置继续读取协议各段，未收齐时保留操作状态。
    bool op_read_from(osd_client_t *cl, msgr_op_reader_t & rdr);
    // 消息收齐后核验摘要、收尾解密并排入待分派队列。
    bool handle_finished_op(osd_client_t *cl);
    // 入站请求只交给仍存活的连接执行，出站应答交给原操作回调。
    void handle_immediate_ops();

    // 分块加密写负载，分别返回已消费的明文字节和已生成的密文字节。
    void op_encrypted_copy_buf(osd_client_t *cl, uint8_t *enc_buf, size_t enc_len, uint8_t *plain, size_t plain_len, size_t & done_plain, size_t & done_enc);
    // 写负载编码完成后归还或销毁连接借用的 XTS 加密上下文。
    void op_encrypt_free(osd_client_t* cl);
    // 解密读负载时分别记录密文输入和明文输出进度，允许分块暂存。
    void op_decrypted_copy_buf(osd_client_t *cl, uint8_t *enc_buf, size_t enc_len, uint8_t *plain, size_t plain_len, size_t & done_plain, size_t & done_enc);
    // 按读请求携带的密钥链、偏移和位图信息初始化分块解密。
    void op_decrypt_start(osd_client_t* cl);
    // 对直接接收到目标向量中的密文继续原地解密。
    void op_decrypt_inline(osd_client_t* cl);
    // 读操作收尾时归还解密上下文，并解除连接对它的占用。
    void op_decrypt_free(osd_client_t* cl);

#ifdef WITH_RDMA
    // 在 RDMA 发送深度允许时编码消息并投递工作请求。
    bool try_send_rdma(osd_client_t *cl);
    // 注册接收内存并按接收深度预投递缓冲，失败时上报致命错误并返回假。
    bool init_recv_rdma(osd_client_t *cl);
    // 消费指定设备上下文的完成通知，推进对应连接的收发和错误收尾。
    void handle_rdma_events(msgr_rdma_context_t *rdma_context);
    // 按对端 IP 选择设备上下文，没有可用候选时返回空指针。
    msgr_rdma_context_t* choose_rdma_context(osd_client_t *cl);
    // 停止连接时拆除 RDMA 资源，并处理可能存在的 CM 关联。
    void destroy_rdma_conn(msgr_rdma_connection_t *rdma_conn);
#endif
#ifdef WITH_RDMACM
    // 从共享 CM 事件通道提取通知，按连接标识和事件类型分派。
    void handle_rdmacm_events();
    // 按 verbs 设备查找可共享的上下文，首次使用时按需创建。
    msgr_rdma_context_t* rdmacm_get_context(ibv_context *verbs);
    // 为 CM 连接建立队列对，返回承载该队列对的设备上下文。
    msgr_rdma_context_t* rdmacm_create_qp(rdma_cm_id *cmid);
    // 响应远端的 CM 连接申请，准备被动接入所需的临时连接状态。
    void rdmacm_accept(rdma_cm_event *ev);
    // 向指定地址的 CM 端口发起连接，同时保留允许回退时使用的 TCP 端口。
    void rdmacm_try_connect_peer(osd_num_t peer_osd, const std::string & addr, int rdmacm_port, int fallback_tcp_port);
    // 为尚未完成的 CM 连接安排一次性超时处理。
    void rdmacm_set_conn_timeout(rdmacm_connecting_t *conn);
    // 释放失败尝试的定时器和队列资源，按策略改走 TCP 或报告失败。
    void rdmacm_on_connect_peer_error(rdma_cm_id *cmid, int res);
    // 地址解析完成后继续解析到对端的 RDMA 路由。
    void rdmacm_address_resolved(rdma_cm_event *ev);
    // 路由解析成功后准备队列对并向远端提交连接请求。
    void rdmacm_route_resolved(rdma_cm_event *ev);
    // 建连成功后把临时状态转为正式连接，预投递接收并为主动端启动配置查询。
    void rdmacm_established(rdma_cm_event *ev);
#endif
};
