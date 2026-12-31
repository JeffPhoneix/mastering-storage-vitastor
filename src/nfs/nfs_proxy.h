// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// Simplified NFS proxy - main entrypoint header

#pragma once

#include "cluster_client.h"
#include "epoll_manager.h"
#include "nfs_portmap.h"
#include "proto/xdr_impl.h"
#include "vitastor_kv.h"

// 挂载回复和根目录相关查询共用这一固定文件句柄。
#define NFS_ROOT_HANDLE "R"
// TCP 首次接收及普通换缓冲时至少分配 32 KiB。
#define RPC_INIT_BUF_SIZE 32768
// 块后端用 128 MiB 限制单次读写请求的数据量。
#define MAX_REQUEST_SIZE 128*1024*1024
#define TRUE 1
#define FALSE 0

// 镜像管理操作通过共享集群客户端的工具对象执行。
class cli_tool_t;

// KV 后端保存目录、文件元数据及数据库操作状态。
struct kv_fs_state_t;
// 块后端维护镜像名称、文件句柄与虚拟目录之间的映射。
struct block_fs_state_t;
// 每个接入的 RPC 客户端独立维护传输和请求生命周期。
class nfs_client_t;
// 代理级 RDMA 上下文负责监听和设备资源。
struct nfs_rdma_context_t;

// 汇集服务配置、共享存储后端、事件循环以及所有接入连接。
class nfs_proxy_t
{
public:
    // 网络服务绑定的地址，本地挂载会固定为回环地址。
    std::string bind_address;
    // 文件属性回复中标识所属文件系统的编号。
    uint64_t fsid = 1;
    // 本次运行生成的写入校验值，由写入和提交回复共同返回。
    uint64_t server_id = 0;
    // FIXME: Maybe allow to create files in different pools?
    // 默认池的配置名称，初始化完成后与池编号对应。
    std::string default_pool;
    // 挂载服务公布的导出路径，未设置时使用根目录。
    std::string export_root;
    // 控制支持权限校验的后端是否检查请求携带的用户身份。
    bool enforce_perms = false;
    // 决定是否另外在固定端口监听端口映射请求。
    bool portmap_enabled = false;
    // 记录用户是否显式要求系统自动分配并公布服务端口。
    bool nfs_port_auto = false;
    // TCP 请求端口，零表示自动分配，无符号负一表示跳过 TCP 监听。
    unsigned nfs_port = 0;
    // RDMA 连接管理端口，零表示不启动该传输。
    unsigned nfs_rdma_port = 0;
    // 每条 RDMA 连接允许的发送工作请求数上限。
    uint32_t nfs_rdma_max_send = 1024;
    // RDMA 注册内存分配的取整粒度，单位为字节。
    uint64_t nfs_rdma_alloc = 1048576;
    // RDMA 内存池的闲置字节阈值，运行时按配置重新赋值。
    uint64_t nfs_rdma_gc = 500*1048576;
    // 每连接换下缓冲的字节阈值，同时用于拒绝达到该长度的 TCP 记录。
    uint64_t nfs_max_bytes_per_client = 64*1048576;
    // 每连接在途请求阈值，运行入口未取得非零配置时会改用 64。
    uint64_t nfs_max_ops_per_client = 32;
    // 控制是否记录连接和文件操作的跟踪信息。
    int trace = 0;
    // 代理转入后台后接收标准输出和错误输出的文件路径。
    std::string logfile = "/dev/null";
    // 非空时在服务启动阶段记录代理进程编号。
    std::string pidfile;
    // 允许最后一条连接关闭后根据本机挂载表决定是否退出。
    bool exit_on_umount = false;
    // 本地挂载目录，为空时启动独立网络服务。
    std::string mountpoint;
    // 本地预读量以字节保存，最大无符号值表示沿用系统设置。
    uint64_t readahead = UINT64_MAX;
    // 保留挂载参数原文，挂载时再筛掉代理自身选项。
    std::string mountopts;
    // KV 元数据镜像名称，空值让代理选择块伪文件系统。
    std::string fsname;

    // TCP 接入时增加、连接最终清理时减少，供卸载退出判断使用。
    int active_connections = 0;
    // 初始化等待和主事件循环共同检查的退出标记。
    bool finished = false;
    // 实际分配到的服务端口，用于登记服务和构造本地挂载参数。
    int listening_port = 0;
    // 默认池解析后的编号，零表示尚未找到有效池。
    pool_id_t default_pool_id = 0;

    // 保存可查询的程序端口及需要合并到各连接的映射过程。
    portmap_service_t pmap;
    // 网络收发和集群操作共享的异步事件循环。
    ring_loop_t *ringloop = NULL;
    // 负责将监听套接字、客户端事件和定时器接入主循环。
    epoll_manager_t *epmgr = NULL;
    // 各后端通过该客户端访问集群配置并提交读写和同步请求。
    cluster_client_t *cli = NULL;
    // 文件后端调用镜像管理操作时复用此工具上下文。
    cli_tool_t *cmd = NULL;
    // KV 文件系统打开的数据库包装对象，由代理在退出时释放。
    vitastorkv_dbw_t *db = NULL;
    // 非空时新连接注册 KV 文件系统过程表。
    kv_fs_state_t *kvfs = NULL;
    // 块模式下保存镜像句柄索引和虚拟目录状态。
    block_fs_state_t *blockfs = NULL;
    // 启用 RDMA 监听后保存的代理级传输上下文。
    nfs_rdma_context_t* rdma_context = NULL;
    // 登记已创建且尚未最终销毁的 RPC 连接对象。
    std::set<nfs_client_t*> rpc_clients;

    // 跨连接复用已重置的 XDR 上下文，在途请求独占借出的对象。
    std::vector<XDR*> xdr_pool;

    // inode ID => statistics
    // 按包含池号的完整镜像编号保存统计值，供块文件属性查询使用。
    std::map<inode_t, json11::Json> inode_stats;
    // pool ID => statistics
    // 按存储池编号保存容量统计，供文件系统空间查询使用。
    std::map<pool_id_t, json11::Json> pool_stats;

    // 退出时释放后端，等待集群同步并拆除事件循环。
    ~nfs_proxy_t();

    // 统一解析服务和挂载助手入口，返回客户端及后端共享的配置。
    static json11::Json::object parse_args(int narg, const char *args[]);
    // 准备集群和文件系统并驱动事件循环，收到退出标记后返回。
    void run(json11::Json cfg);
    // 只设置运行结束标记，实际清理由运行入口返回后执行。
    void request_stop();
    // 建立传输监听和程序端口登记，按配置启动本地挂载。
    void run_server(json11::Json cfg);
    // 安装统计快照与增量监听，供文件属性和容量查询读取。
    void watch_stats();
    // 解析单个集群统计键值，忽略不属于统计前缀的变更。
    void parse_stats(etcd_kv_t & kv);
    // 从已加载的池配置解析默认池，无法确定时终止启动。
    void check_default_pool();
    // 创建并登记连接对象，由调用方补充实际传输资源。
    nfs_client_t* create_client();
    // 接收指定监听描述符上的等待连接并安装事件回调。
    void do_accept(int listen_fd);
    // 转入后台并保留向启动进程报告服务就绪状态的通道。
    void daemonize_fork(int *notifyfd);
    // 后台运行时重新安排标准输入输出及工作目录。
    void daemonize_reopen_stdio();
    // 根据已配置的文件路径写入当前服务进程编号。
    void write_pid();
    // 在响应本机挂载 RPC 的同时等待系统挂载程序完成。
    void mount_fs();
    // 目标目录在挂载表中已被占用时拒绝重复挂载。
    void check_already_mounted();
    // 将配置的字节预读量换算为挂载设备使用的 KiB。
    void set_readahead();
    // 没有活动连接时核对本机挂载是否仍依赖该服务端口。
    void check_exit();

    // 使用绑定地址、端口、队列深度及内存池字节参数建立 RDMA 监听。
    nfs_rdma_context_t* create_rdma(const std::string & bind_address, int rdmacm_port,
        uint32_t max_iodepth, uint32_t max_send_wr, uint64_t rdma_malloc_round_to, uint64_t rdma_max_unused_buffers);
    // 退出服务时销毁代理级 RDMA 资源。
    void destroy_rdma();

    // 借出一个独立的 XDR 上下文，无空闲对象时新建。
    XDR *get_xdr();
    // 释放上下文托管的数据并将重置后的对象送回空闲池。
    void free_xdr(XDR *xdrs);
};

// 描述当前 TCP 接收块中有效数据、解析进度及异步借用情况。
struct rpc_cur_buffer_t
{
    // 原始分配基址，换下缓冲后也用该地址识别借用关系。
    uint8_t *buf;
    // 接收块的完整分配容量，单位为字节。
    unsigned size;
    // 已收到的有效数据末端偏移，也是下一次接收的写入起点。
    unsigned read_pos;
    // 已消费记录的线上字节数，包含各片头部。
    unsigned parsed_pos;
    // 仍需访问本块输入数据的请求数，与连接引用计数分开维护。
    int refs;
};

// 保存已换下但仍被请求借用的接收块信息。
struct rpc_used_buffer_t
{
    // 按整块分配字节数记账，最后一次归还时从在途容量扣除。
    unsigned size;
    // 等待多少个借用请求完成后才可释放该块。
    int refs;
};

// 描述一块可用缓冲的地址和容量，当前代理收发路径未使用此类型。
struct rpc_free_buffer_t
{
    // 指向缓冲分配起点的字节地址。
    uint8_t *buf;
    // 描述该内存块可容纳的字节数。
    unsigned size;
};

// 单条 RDMA 连接独立持有的队列、额度及设备状态。
struct nfs_rdma_conn_t;

// 维护一个 RPC 对端的过程分派、异步收发和延迟销毁状态。
class nfs_client_t
{
public:
    // 父代理提供共享后端、事件循环和编解码对象池。
    nfs_proxy_t *parent = NULL;
    // 统计尚未归还的收发和请求引用，停止后归零才能销毁连接。
    int refs = 0;
    // 记录已请求停止，使最后一个释放引用的回调执行清理。
    bool stopped = false;
    // 按程序号、版本和过程号索引处理函数与参数结果编解码器。
    std::set<rpc_service_proc_t> proc_table;
    // 非空时使用 RDMA 的接收、内存分配和回复路径。
    nfs_rdma_conn_t *rdma_conn = NULL;

    // <TCP>
    // 已连接的 TCP 套接字，负值表示没有可关闭的 TCP 描述符。
    int nfs_fd = -1;
    // 累计事件管理器报告的套接字就绪事件位。
    int epoll_events = 0;

    // Read state
    // 当前可追加字节并扫描完整 RPC 记录的接收块。
    rpc_cur_buffer_t cur_buffer = { 0 };
    // 用原始内存地址索引换下缓冲的容量及剩余借用数。
    std::map<void*, rpc_used_buffer_t> used_buffers;
    // 已换下且尚未释放的接收块总容量，单位为字节。
    uint64_t inflight_bytes = 0;
    // 完整记录分派前增加，正常回复最后一段发完后减少。
    uint64_t inflight_ops = 0;

    // 描述本次接收可写入的连续字节范围。
    iovec read_iov;
    // 接收消息向量数非零时表示已有接收在途。
    msghdr read_msg = { 0 };

    // Write state
    // 发送消息引用当前向量数组，完成前不能改动其底层存储。
    msghdr write_msg = { 0 };
    // 当前发送向量与发送期间新增的向量分开保存，完成后按顺序合并。
    std::vector<iovec> send_list, next_send_list;
    // 与两组向量逐项对应，只有回复末段保存待释放的请求指针。
    std::vector<rpc_op_t*> outbox, next_outbox;

    // 按指定的最少字节数配置新接收块，同时重置解析进度。
    void select_read_buffer(unsigned wanted_size);
    // 提交一次异步接收，长度为零时使用缓冲剩余容量。
    void submit_read(unsigned wanted_size);
    // 消费实际接收字节数或负错误码，并按记录边界分派请求。
    void handle_read(int result);
    // 在没有发送在途时提交当前队首的一批向量。
    void submit_send();
    // 按发送完成量推进短写余量，回收完整回复并尝试恢复接收。
    void handle_send(int result);
    // 解码一条去除分片头的 TCP 消息，返回是否需要继续借用原缓冲。
    int handle_rpc_message(void *base_buf, void *msg_buf, uint32_t msg_len);
    // </TCP>

    // 按过程表分配请求及结果空间，查找失败时排入错误回复并返回空指针。
    rpc_op_t *create_rpc_op(XDR *xdrs, void *buffer, rpc_msg *inmsg, rdma_msg *rmsg);
    // 解码参数和身份后调用过程，非零返回值表示仍需保留输入数据。
    int handle_rpc_op(rpc_op_t *rop);
    // 归还连接引用，返回真时调用者必须停止访问当前对象。
    bool deref();
    // 请求停连，有引用尚未归还时推迟实际销毁。
    void stop();
    // 根据传输类型按字节分配业务缓冲，并绑定请求的回收路径。
    void *malloc_or_rdma(rpc_op_t *rop, size_t size);
    // 提前释放业务缓冲时撤销 XDR 托管或 RDMA 数据块关联。
    void free_or_rdma(rpc_op_t *rop, void *buf);
    // 从当前 RDMA 设备的注册内存分配器取得指定字节数。
    void *rdma_malloc(size_t size);
    // 把注册内存归还当前 RDMA 连接所属的分配器。
    void rdma_free(void *buf);
    // 将已编码的 RPC 回复交给 RDMA 连接排队并尝试发送。
    void rdma_queue_reply(rpc_op_t *rop);
    // 连接最终停止时释放关联的 RDMA 传输对象。
    void destroy_rdma_conn();
};
