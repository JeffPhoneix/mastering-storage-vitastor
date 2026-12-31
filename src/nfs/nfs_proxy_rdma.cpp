// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// NFS RDMA support

#ifdef WITH_RDMACM

#define _XOPEN_SOURCE

#include <rdma/rdma_cma.h>
#include <fcntl.h>

#include "addr_util.h"

#include "proto/nfs.h"
#include "proto/rpc.h"
#include "proto/rpc_rdma.h"

#include "nfs_proxy.h"
#include "nfs_rdma_chunks.h"

#include "rdma_alloc.h"

#define NFS_RDMACM_PRIVATE_DATA_MAGIC_LE 0x180eabf6

// 按紧凑布局交换 NFS 连接参数，避免编译器填充改变线上字段位置。
struct __attribute__((__packed__)) nfs_rdmacm_private
{
    // 接收端先核对格式标识，再解释后续能力字段。
    uint32_t format_identifier; // magic, should be 0xf6ab0e18 in big endian
    // 当前只识别第一版连接私有数据。
    uint8_t version;            // version, 1
    // 记录对端是否允许发送应答时使远端访问键失效。
    uint8_t remote_invalidate;  // remote invalidation flag (1 or 0)
    // 按千字节数减一编码发送上限，零代表 1 KiB。
    uint8_t max_send_size;      // maximum RDMA Send operation size / 1024 - 1 (i.e. 0 is 1 KB, 255 is 256 KB)
    // 对端声明的接收上限用于约束本端发送长度。
    uint8_t max_recv_size;      // maximum RDMA Receive operation size / 1024 - 1 (i.e. 0 is 1 KB, 255 is 256 KB)
};

// 把接收内存及其注册凭据一起保存，供重复投递使用。
struct nfs_rdma_buf_t
{
    // 接收区首地址也用作查找注册信息的键。
    void *buf = NULL;
    // 记录可供网卡写入的字节容量。
    size_t len = 0;
    // 保存注册区域句柄，投递时取本地键，销毁时注销。
    ibv_mr *mr = NULL;
};

// 监听上下文通过连接指针关联后续管理事件。
struct nfs_rdma_conn_t;

// 每条连接单独持有设备能力、完成通知和注册内存池。
struct nfs_rdma_dev_state_t
{
    // 保留创建这些设备资源所用的连接标识。
    rdma_cm_id *cmid = NULL;
    // 设备查询结果用于限制每个队列对的并发远程读取数。
    ibv_device_attr dev_attr;
    // 事件循环监听此通道的文件描述符以接收完成通知。
    ibv_comp_channel *channel = NULL;
    // 同一连接的发送与接收完成项汇入这条队列。
    ibv_cq *cq = NULL;
    // 按连接的保护域分配可供网卡访问的应答和分块内存。
    dma_allocator_i *alloc = NULL;
    // 记录创建完成队列时请求的条目数。
    int max_cqe = 0;

    // 按连接的设备和内存池参数创建资源，初始化失败返回空指针。
    static nfs_rdma_dev_state_t *create(rdma_cm_id *cmid, uint64_t rdma_malloc_round_to, uint64_t rdma_max_unused_buffers);
    // 释放已创建的完成队列、通知通道和分配器。
    ~nfs_rdma_dev_state_t();
};

// 为新连接准备设备资源，失败时由调用方延后销毁连接标识。
nfs_rdma_dev_state_t *nfs_rdma_dev_state_t::create(rdma_cm_id *cmid, uint64_t rdma_malloc_round_to, uint64_t rdma_max_unused_buffers)
{
    // 先创建可逐项清理的设备状态，供初始化失败时回收。
    nfs_rdma_dev_state_t *self = new nfs_rdma_dev_state_t;
    // 保存事件携带的连接标识以关联设备上下文。
    self->cmid = cmid;
    // 查询当前网卡支持的远程读取并发能力。
    int r = ibv_query_device(cmid->verbs, &self->dev_attr);
    // 设备能力不可用时终止本次连接初始化。
    if (r != 0)
    {
        fprintf(stderr, "Failed to query listerning RDMA device: %s (code %d)\n", strerror(r), r);
        // 释放尚未交给连接的设备状态。
        delete self;
        // 通知接入方放弃本次连接。
        return NULL;
    }
    // 创建可被事件循环监听的完成通知通道。
    self->channel = ibv_create_comp_channel(cmid->verbs);
    // 没有通知通道就无法按事件驱动收发完成处理。
    if (!self->channel)
    {
        fprintf(stderr, "Couldn't create RDMA completion channel\n");
        // 回收已经分配的设备状态。
        delete self;
        // 让接入方负责后续连接标识清理。
        return NULL;
    }
    // 本连接申请容纳 4096 个完成项的队列。
    self->max_cqe = 4096;
    // 把完成队列绑定到刚创建的通知通道。
    self->cq = ibv_create_cq(cmid->verbs, self->max_cqe, NULL, self->channel, 0);
    // 队列创建失败时不能继续建立收发队列对。
    if (!self->cq)
    {
        fprintf(stderr, "Couldn't create RDMA completion queue\n");
        // 析构设备状态并释放此前创建的通知通道。
        delete self;
        // 把完成队列初始化失败传回接入方。
        return NULL;
    }
    // 在连接保护域内创建允许本地写入的注册内存池，两个容量参数均按字节计。
    self->alloc = rdma_malloc_create(cmid->pd, rdma_malloc_round_to, rdma_max_unused_buffers, IBV_ACCESS_LOCAL_WRITE);
    // 将通知通道设为非阻塞，允许首次轮询时尚无完成事件。
    fcntl(self->channel->fd, F_SETFL, fcntl(self->channel->fd, F_GETFL, 0) | O_NONBLOCK);
    // 把完整设备状态交给连接接入流程。
    return self;
}

// 按已取得的资源逐项清理，兼顾初始化中途失败。
nfs_rdma_dev_state_t::~nfs_rdma_dev_state_t()
{
    // 只有完成队列创建成功才需要销毁。
    if (cq)
    {
        // 先请求销毁依赖通知通道的完成队列。
        ibv_destroy_cq(cq);
        // 清除本对象保存的队列指针。
        cq = NULL;
    }
    // 检查通知通道是否已经建立。
    if (channel)
    {
        // 释放传递完成事件的通道。
        ibv_destroy_comp_channel(channel);
        // 清除已释放的通道引用。
        channel = NULL;
    }
    // 只有创建过注册内存池才进入分配器清理。
    if (alloc)
    {
        // 由分配器析构处理其管理的注册区域。
        delete alloc;
        // 清除设备状态中的内存池入口。
        alloc = NULL;
    }
}

// 汇总代理的 RDMA 监听配置和按连接标识查询的活动连接。
struct nfs_rdma_context_t
{
    // 保存代理指定的本地监听地址。
    std::string bind_address;
    // 保存连接管理器使用的监听端口。
    int rdmacm_port = 0;
    // 分别限制每连接接收请求数和发送队列工作请求数。
    uint32_t max_iodepth = 16, max_send_wr = 1024;
    // 按字节记录注册内存扩充分配粒度和空闲缓存上限。
    uint64_t rdma_malloc_round_to = 1048576, rdma_max_unused_buffers = 64*1048576;
    // 本端发送和接收消息容量默认各为 256 KiB。
    uint64_t max_send_size = 256*1024, max_recv_size = 256*1024;

    // 借助所属代理创建客户端并借还 XDR 对象。
    nfs_proxy_t *proxy = NULL;
    // 通过代理的事件管理器注册连接和完成通知回调。
    epoll_manager_t *epmgr = NULL;

    // 监听器与新连接的管理事件经此通道到达。
    rdma_event_channel *rdmacm_evch = NULL;
    // 保存绑定本地地址并接受连接请求的监听标识。
    rdma_cm_id *listener_id = NULL;
    // 以事件中的连接标识查找对应的传输状态。
    std::map<rdma_cm_id*, nfs_rdma_conn_t*> rdma_connections;

    // 销毁监听标识并移除管理通道的事件监听。
    ~nfs_rdma_context_t();
    // 读取一批连接事件，确认后再集中处理销毁。
    void handle_rdmacm_events();
    // 接入成功返回空指针，失败返回需要延后销毁的标识。
    rdma_cm_id *rdmacm_accept(rdma_cm_event *ev);
    // 收到建立完成事件后更新已登记连接的状态。
    void rdmacm_established(rdma_cm_event *ev);
};

// 维护单个 NFS 客户端的 RDMA 收发资源和在途请求。
struct nfs_rdma_conn_t
{
    // 引用监听上下文以取得代理、事件循环和发送上限。
    nfs_rdma_context_t *ctx = NULL;
    // 关联负责 RPC 分派、引用计数和停止处理的客户端。
    nfs_client_t *client = NULL;
    // 持有本连接的完成队列及注册内存分配器。
    nfs_rdma_dev_state_t *conn_dev = NULL;
    // 通过连接标识取得队列对和保护域。
    rdma_cm_id *id = NULL;
    // 按字节保存本连接的发送上限与接收区容量。
    int max_send_size = 256*1024, max_recv_size = 256*1024;
    // 保留独立的缓冲区大小默认值，当前收发路径未读取此字段。
    int max_buf_size = 256*1024;
    // 未解析对端私有数据时，两项远端容量记录均为 1 KiB。
    int remote_max_send_size = 1024, remote_max_recv_size = 1024;
    // 限制本连接同时在途的远程读取工作请求数。
    int max_rdma_reads = 16;
    // 默认允许远端键失效，识别对端参数后按其声明更新。
    bool remote_invalidate = true;
    // 仅在收到连接建立事件后置位，初始接收在此之前已可投递。
    bool established = false;
    // 记录剩余请求额度，接收时扣减，发送收尾时归还。
    uint32_t cur_credit = 16;
    // 统计已投递且尚未结算的读取、写入和发送工作请求总数。
    uint32_t cur_send = 0;
    // 单独统计占用远程读取深度的在途段数。
    uint32_t cur_rdma_reads = 0;
    // 按投递顺序保存等待接收完成的缓冲区。
    std::vector<nfs_rdma_buf_t> recv_buffers;
    // 按原始地址保存接收区描述，供请求结束后重新投递。
    std::map<void*, nfs_rdma_buf_t> used_buffers;
    // 接收完成从该下标取出缓冲区，当前实现保持在队首。
    int next_recv_buf = 0;
    // 按应答顺序同时保存已投递和等待投递的请求。
    std::vector<rpc_op_t*> outbox;
    // 逐笔记录已投递应答实际占用的工作请求数。
    std::vector<int> outbox_wrs;
    // 分别保存已发起远程读取和因额度不足暂缓读取的请求。
    std::vector<rpc_op_t*> chunk_inbox, chunk_read_postponed;
    // 指向首个尚未投递的应答，之前的请求仍在等待完成。
    int outbox_pos = 0;

    // 轮询完成项并按工作请求编号推进对应的 RPC。
    void handle_io();
    // 按初始额度准备并投递接收区。
    void post_initial_receives();
    // 等待业务队列清空后释放连接所属资源。
    ~nfs_rdma_conn_t();
    // 按指定字节数分配并注册一个接收区。
    nfs_rdma_buf_t create_buf(size_t len);
    // 将已注册的缓冲区交给队列对接收下一条消息。
    void post_recv(nfs_rdma_buf_t b);
    // 优先重试延迟读取，再为等待中的应答组织传输。
    void post_send();
    // 首次调用可加入等待队列，返回正数表示已投递、零表示暂缓、负数表示校验失败。
    int post_chunk_reads(rpc_op_t *rop, bool push);
    // 校验收到的报文并返回请求是否仍需异步处理。
    bool handle_recv(void *buf, size_t len);
    // 发送完成后回收请求持有的注册内存并归还客户端引用。
    void free_rdma_rpc_op(rpc_op_t *rop);
    // 按接收地址找回原注册区域并重新排入接收队列。
    void reuse_buffer(void *buf);
    // 根据错误状态和回复块使用情况编码传输层报头。
    void rdma_encode_header(XDR *xdrs, rpc_op_t *rop, bool nomsg);
};

// 代理启动时按监听地址、端口和每连接资源限制创建 RDMA 服务。
nfs_rdma_context_t* nfs_proxy_t::create_rdma(const std::string & bind_address, int rdmacm_port,
    uint32_t max_iodepth, uint32_t max_send_wr, uint64_t rdma_malloc_round_to, uint64_t rdma_max_unused_buffers)
{
    // 分配监听上下文，后续失败统一通过析构回收已建资源。
    nfs_rdma_context_t* self = new nfs_rdma_context_t;
    // 保留创建客户端和管理 XDR 池所需的代理入口。
    self->proxy = this;
    // 复用代理已有的事件循环监听 RDMA 文件描述符。
    self->epmgr = epmgr;
    // 记录本次服务绑定的地址。
    self->bind_address = bind_address;
    // 记录独立于普通 NFS 套接字的连接管理端口。
    self->rdmacm_port = rdmacm_port;
    // 以客户端最大并发操作数作为初始接收深度。
    self->max_iodepth = max_iodepth;
    // 未给出发送队列容量时使用 1024 个工作请求。
    self->max_send_wr = max_send_wr ? max_send_wr : 1024;
    // 传递注册内存池按字节扩展的粒度。
    self->rdma_malloc_round_to = rdma_malloc_round_to;
    // 传递允许内存池保留的空闲字节数。
    self->rdma_max_unused_buffers = rdma_max_unused_buffers;
    // 创建接收连接请求、建立和断开事件的通道。
    self->rdmacm_evch = rdma_create_event_channel();
    // 通道创建失败时无法启用 RDMA 监听。
    if (!self->rdmacm_evch)
    {
        fprintf(stderr, "Failed to initialize RDMA-CM event channel: %s (code %d)\n", strerror(errno), errno);
        // 释放尚未完成初始化的监听上下文。
        delete self;
        // 向代理返回空上下文。
        return NULL;
    }
    // 使用非阻塞读取，使事件回调能在当前事件读尽时返回。
    fcntl(self->rdmacm_evch->fd, F_SETFL, fcntl(self->rdmacm_evch->fd, F_GETFL, 0) | O_NONBLOCK);
    // 把管理通道的可读事件交给监听上下文。
    epmgr->tfd->set_fd_handler(self->rdmacm_evch->fd, false, [self](int rdmacm_eventfd, int epoll_events)
    {
        // 每次唤醒集中读取当前可取得的连接事件。
        self->handle_rdmacm_events();
    });
    // 在管理通道上创建使用 TCP 端口空间的监听标识。
    int r = rdma_create_id(self->rdmacm_evch, &self->listener_id, NULL, RDMA_PS_TCP);
    // 创建监听标识失败时撤销已经注册的通道监听。
    if (r != 0)
    {
        fprintf(stderr, "Failed to create RDMA-CM ID: %s (code %d)\n", strerror(errno), errno);
        // 由析构函数注销文件描述符并销毁事件通道。
        delete self;
        // 告知代理监听器未能建立。
        return NULL;
    }
    // 为解析后的本地套接字地址预留空间。
    sockaddr_storage addr;
    // 把配置地址与 RDMA 端口转换为可绑定的地址结构。
    if (!string_to_addr(bind_address, 0, rdmacm_port, &addr))
    {
        fprintf(stderr, "Server address: %s is not valid\n", bind_address.c_str());
        // 地址无效时回收监听标识和管理通道。
        delete self;
        // 停止本次服务初始化，不继续绑定。
        return NULL;
    }
    // 将监听标识绑定到选定的本地地址。
    r = rdma_bind_addr(self->listener_id, (sockaddr*)&addr);
    // 绑定失败时还没有进入接受连接的状态。
    if (r != 0)
    {
        fprintf(stderr, "Failed to bind RDMA-CM to %s:%d: %s (code %d)\n", bind_address.c_str(), rdmacm_port, strerror(errno), errno);
        // 撤销已创建的监听资源。
        delete self;
        // 把绑定失败传回代理。
        return NULL;
    }
    // 开始监听并允许积压最多 128 个待接入请求。
    r = rdma_listen(self->listener_id, 128);
    // 监听调用失败时不能依赖管理事件接入客户端。
    if (r != 0)
    {
        fprintf(stderr, "Failed to listen RDMA-CM: %s (code %d)\n", strerror(errno), errno);
        // 清理已绑定的标识及其通道。
        delete self;
        // 返回空指针表示服务未启动。
        return NULL;
    }
    // 代理保存监听上下文，后续连接由事件回调接管。
    return self;
}

// 代理关闭时释放此前成功创建的 RDMA 监听上下文。
void nfs_proxy_t::destroy_rdma()
{
    // 未配置或初始化失败时无需销毁监听器。
    if (rdma_context)
    {
        // 触发监听标识和事件通道的清理。
        delete rdma_context;
        // 清空代理入口，避免再次销毁同一上下文。
        rdma_context = NULL;
    }
}

// 停止监听并解除事件循环对管理通道的引用。
nfs_rdma_context_t::~nfs_rdma_context_t()
{
    // 兼容在监听标识创建前就失败的初始化路径。
    if (listener_id)
    {
        // 销毁负责接入新连接的管理标识。
        int r = rdma_destroy_id(listener_id);
        // 销毁失败仅记录错误，仍继续清理通道。
        if (r != 0)
            fprintf(stderr, "Failed to destroy RDMA-CM ID: %s (code %d)\n", strerror(errno), errno);
        else
            // 仅在销毁成功后清空监听标识。
            listener_id = NULL;
    }
    // 管理通道存在时还需解除文件描述符回调。
    if (rdmacm_evch)
    {
        // 先删除捕获当前上下文的事件处理器。
        epmgr->tfd->set_fd_handler(rdmacm_evch->fd, false, NULL);
        // 再释放承载管理事件的通道。
        rdma_destroy_event_channel(rdmacm_evch);
        // 清除已销毁的管理通道指针。
        rdmacm_evch = NULL;
    }
}

// 按事件类型处理接入和断开，先确认管理事件再回收相关对象。
void nfs_rdma_context_t::handle_rdmacm_events()
{
    // 暂存当前从管理通道取得的事件。
    rdma_cm_event *ev = NULL;
    // 收集本轮需要停止的客户端，避免在事件确认前销毁连接。
    std::vector<nfs_client_t*> stop_clients;
    // 单独收集接入失败且尚无客户端接管的连接标识。
    std::vector<rdma_cm_id*> destroy_ids;
    // 持续读取管理事件，直到通道暂时无数据或读取被中断。
    while (1)
    {
        // 从非阻塞通道取得下一条待确认事件。
        int r = rdma_get_cm_event(rdmacm_evch, &ev);
        // 读取失败时区分暂时不可读和不可恢复的通道错误。
        if (r != 0)
        {
            // 本轮事件读尽或系统调用被中断时结束本次读取。
            if (errno == EAGAIN || errno == EINTR)
                // 转入本批已收集对象的延后清理。
                break;
            fprintf(stderr, "Failed to get RDMA-CM event: %s (code %d)\n", strerror(errno), errno);
            // 其他管理通道读取错误直接终止进程。
            exit(1);
        }
        // 新连接请求需要分配设备资源并答复协商参数。
        if (ev->event == RDMA_CM_EVENT_CONNECT_REQUEST)
        {
            // 尝试建立队列对并为连接创建 NFS 客户端。
            auto destroy_id = rdmacm_accept(ev);
            // 非空返回值表示接入失败，连接标识仍待销毁。
            if (destroy_id)
                // 保存失败标识，等事件全部确认后再销毁。
                destroy_ids.push_back(destroy_id);
        }
        // 连接错误、拒绝、断开和设备移除均转入停止客户端流程。
        else if (ev->event == RDMA_CM_EVENT_CONNECT_ERROR ||
            ev->event == RDMA_CM_EVENT_REJECTED ||
            ev->event == RDMA_CM_EVENT_DISCONNECTED ||
            ev->event == RDMA_CM_EVENT_DEVICE_REMOVAL)
        {
            auto event_type_name = ev->event == RDMA_CM_EVENT_CONNECT_ERROR ? "RDMA_CM_EVENT_CONNECT_ERROR" : (
                ev->event == RDMA_CM_EVENT_REJECTED ? "RDMA_CM_EVENT_REJECTED" : (
                ev->event == RDMA_CM_EVENT_DISCONNECTED ? "RDMA_CM_EVENT_DISCONNECTED" : "RDMA_CM_EVENT_DEVICE_REMOVAL"));
            // 按事件携带的标识查找仍由代理管理的连接。
            auto conn_it = rdma_connections.find(ev->id);
            // 找不到连接时仅记录事件，不再安排停止。
            if (conn_it == rdma_connections.end())
            {
                fprintf(stderr, "Received %s event for an unknown connection 0x%jx - ignoring\n",
                    event_type_name, (uint64_t)ev->id);
            }
            // 已登记连接交给其客户端执行引用计数收尾。
            else
            {
                fprintf(stderr, "Received %s event for connection 0x%jx - closing it\n",
                    event_type_name, (uint64_t)ev->id);
                // 取得与当前管理事件对应的传输对象。
                auto conn = conn_it->second;
                // 暂存客户端指针，当前事件仍须确认。
                stop_clients.push_back(conn->client);
            }
        }
        // 连接建立通知只更新此前接入的连接状态。
        else if (ev->event == RDMA_CM_EVENT_ESTABLISHED)
        {
            // 按连接标识标记握手已经完成。
            rdmacm_established(ev);
        }
        // 地址变化和等待期结束事件不改变这里的连接状态。
        else if (ev->event == RDMA_CM_EVENT_ADDR_CHANGE || ev->event == RDMA_CM_EVENT_TIMEWAIT_EXIT)
        {
            // Do nothing
        }
        else
        {
            // Other events are unexpected
            fprintf(stderr, "Unexpected RDMA-CM event type: %d\n", ev->event);
        }
        // 完成当前事件的使用并释放事件资源。
        r = rdma_ack_cm_event(ev);
        // 确认失败时不能按正常流程继续销毁连接标识。
        if (r != 0)
        {
            fprintf(stderr, "Failed to ack (free) RDMA-CM event: %s (code %d)\n", strerror(errno), errno);
            // 管理事件无法释放时直接退出进程。
            exit(1);
        }
    }
    // Destroy failed accepts and stop clients only after flushing all events,
    // otherwise rdma_destroy_id infinitely waits for pthread_cond
    // 逐个清理本轮接入失败且未由客户端持有的标识。
    for (auto id: destroy_ids)
    {
        // 销毁失败仅记录错误，不在此处重新接入。
        if (rdma_destroy_id(id) != 0)
            fprintf(stderr, "Failed to destroy RDMA-CM ID: %s (code %d)\n", strerror(errno), errno);
    }
    // 管理事件读取结束后再逐个通知客户端停止。
    for (auto cli: stop_clients)
    {
        // 客户端先置停止标志，引用耗尽时才销毁连接。
        cli->stop();
    }
}

// 接受连接并协商传输限制，失败时把标识交回事件循环延后处理。
rdma_cm_id *nfs_rdma_context_t::rdmacm_accept(rdma_cm_event *ev)
{
    // 使用请求所属设备和配置的内存池容量创建连接专用资源。
    nfs_rdma_dev_state_t *conn_dev = nfs_rdma_dev_state_t::create(ev->id, rdma_malloc_round_to, rdma_max_unused_buffers);
    // 设备初始化未完成时无法创建队列对。
    if (!conn_dev)
    {
        // 保留事件标识供确认事件后销毁。
        return ev->id;
    }
    // 为可靠连接配置收发队列及每条工作请求的散布聚集限制。
    ibv_qp_init_attr init_attr = {
        // 发送完成项进入本连接的完成队列。
        .send_cq = conn_dev->cq,
        // 接收完成项也由同一个轮询入口消费。
        .recv_cq = conn_dev->cq,
        .cap     = {
            // each op at each moment takes 1 RDMA_RECV or 1 RDMA_READ or 1 RDMA_WRITE + 1 RDMA_SEND
            // 发送队列容量涵盖分块读写和最终应答发送。
            .max_send_wr  = max_send_wr,
            // 按客户端请求深度预留接收工作请求槽位。
            .max_recv_wr  = max_iodepth,
            // 每条发送工作请求只引用一个连续本地片段。
            .max_send_sge = 1,
            // 每条接收请求使用一个完整注册缓冲区。
            .max_recv_sge = 1, // we don't need S/G currently
        },
        // 选择可靠连接类型以按同一队列对组织传输。
        .qp_type = IBV_QPT_RC,
    };
    // 让连接管理器按上述容量在请求标识上创建队列对。
    int r = rdma_create_qp(ev->id, NULL, &init_attr);
    // 队列对创建失败时尚未接受对端连接。
    if (r != 0)
    {
        fprintf(stderr, "Failed to create a queue pair via RDMA-CM: %s (code %d)\n", strerror(errno), errno);
        // 释放已分配的完成队列、通知通道和内存池。
        delete conn_dev;
        // 把尚待销毁的连接标识交回管理事件处理器。
        return ev->id;
    }
    // 核对发送完成项确实路由到本连接的完成队列。
    assert(ev->id->qp->send_cq == conn_dev->cq);
    // 核对接收完成项也能由同一回调取得。
    assert(ev->id->qp->recv_cq == conn_dev->cq);
    // 构造随接受响应发给客户端的 NFS 能力数据。
    nfs_rdmacm_private private_data = {
        // 写入双方识别私有数据格式所需的标识。
        .format_identifier = NFS_RDMACM_PRIVATE_DATA_MAGIC_LE,
        // 声明使用第一版能力字段布局。
        .version = 1,
        // 向对端声明支持远端访问键失效。
        .remote_invalidate = 1,
        // 把发送容量换算为 KiB 减一，超过表示范围时取 255。
        .max_send_size = (uint8_t)(max_send_size <= 256*1024 ? max_send_size/1024 - 1 : 255),
        // 以相同编码告知对端本端可接收的消息大小。
        .max_recv_size = (uint8_t)(max_recv_size <= 256*1024 ? max_recv_size/1024 - 1 : 255),
    };
    // should be responder_resources, but it's 0 for Linux NFS client
    // so probably RDMA-CM swaps these values in _accept for the "convenience" :)
    // 以连接请求携带的发起深度作为读取并发数初值。
    int max_rdma_reads = ev->param.conn.initiator_depth;
    // just 16 on ConnectX-4...
    // 对端未给深度或超过本地响应能力时采用设备上限。
    if (!max_rdma_reads || max_rdma_reads > conn_dev->dev_attr.max_qp_rd_atom)
        // 按设备每队列对允许的响应资源数调整深度。
        max_rdma_reads = conn_dev->dev_attr.max_qp_rd_atom;
    // 还需满足本地队列对主动发起读取的能力限制。
    if (max_rdma_reads > conn_dev->dev_attr.max_qp_init_rd_atom)
        // 将并发数压到本地可发起的读取数以内。
        max_rdma_reads = conn_dev->dev_attr.max_qp_init_rd_atom;
    // 协商字段只有八位，不能直接写入更大的深度。
    if (max_rdma_reads > 255)
        // 把可通告的读取深度限制在 255 以内。
        max_rdma_reads = 255;
    // 将私有能力和读并发限制装入接受连接的参数。
    rdma_conn_param conn_params = {
        // 附带前面构造的 NFS 能力数据。
        .private_data = &private_data,
        // 明确给出紧凑结构占用的字节数。
        .private_data_len = sizeof(private_data),
        // 按计算出的深度声明可响应的远程读取资源。
        .responder_resources = (uint8_t)max_rdma_reads, // min(max_qp_rd_atom of the local device, max_qp_init_rd_atom of the remote device)
        // 用同一限制声明本端主动发起读取的深度。
        .initiator_depth = (uint8_t)max_rdma_reads, // max_qp_init_rd_atom of the local device
        // 把接收端尚未准备好时的重试字段设为 7。
        .rnr_retry_count = 7,
    };
    // 提交接受请求，握手完成仍由后续管理事件通知。
    r = rdma_accept(ev->id, &conn_params);
    // 接受失败时需要回收已经创建的队列对。
    if (r != 0)
    {
        fprintf(stderr, "Failed to accept RDMA-CM connection: %s (code %d)\n", strerror(errno), errno);
        // 先解除失败连接与队列对的关联。
        rdma_destroy_qp(ev->id);
        // 再释放队列对所用的设备资源。
        delete conn_dev;
        // 连接标识留到当前管理事件确认后销毁。
        return ev->id;
    }
    // 接受成功后把传输资源交给新的连接对象。
    else
    {
        // 建立独立的额度、缓冲区和应答队列状态。
        auto conn = new nfs_rdma_conn_t();
        // 关联监听上下文以访问代理和队列限制。
        conn->ctx = this;
        // 保存新连接标识供后续投递和断开使用。
        conn->id = ev->id;
        // 初始可接收请求数取自每客户端并发上限。
        conn->cur_credit = max_iodepth;
        // 先使用本端发送上限，随后按对端接收能力缩小。
        conn->max_send_size = max_send_size;
        // 初始接收缓冲区按本端接收容量分配。
        conn->max_recv_size = max_recv_size;
        // 保存协商阶段计算出的在途读取限制。
        conn->max_rdma_reads = max_rdma_reads;
        // 登记连接，使后续建立或断开事件可查到它。
        rdma_connections[ev->id] = conn;
        // Handle NFS private_data
        // 对端私有数据足够容纳整个结构时才读取字段。
        if (ev->param.conn.private_data_len >= sizeof(nfs_rdmacm_private))
        {
            // 在当前事件有效期间按紧凑布局解释对端数据。
            nfs_rdmacm_private *private_data = (nfs_rdmacm_private *)ev->param.conn.private_data;
            // 格式标识和版本同时匹配才采用对端声明的能力。
            if (private_data->format_identifier == NFS_RDMACM_PRIVATE_DATA_MAGIC_LE &&
                private_data->version == 1)
            {
                // 按对端标志决定后续是否可发送带失效操作的应答。
                conn->remote_invalidate = private_data->remote_invalidate;
                // 将对端发送容量从 KiB 减一还原为字节数。
                conn->remote_max_send_size = (private_data->max_send_size+1) * 1024;
                // 将对端接收容量还原为本端可比较的字节数。
                conn->remote_max_recv_size = (private_data->max_recv_size+1) * 1024;
                // 只有对端接收能力更小时才收紧发送上限。
                if (conn->remote_max_recv_size < conn->max_send_size)
                    // 限制普通发送消息不能超过对端声明的接收容量。
                    conn->max_send_size = conn->remote_max_recv_size;
            }
        }
        // 由代理创建带 RPC 过程表和引用计数的客户端。
        auto cli = this->proxy->create_client();
        // 让统一应答入口能从客户端找到 RDMA 连接。
        cli->rdma_conn = conn;
        // 让完成回调能从连接进入客户端的 RPC 分派。
        conn->client = cli;
        // 将本次创建的设备资源交由连接持有。
        conn->conn_dev = conn_dev;
        // 把该连接的完成通知通道注册到代理事件循环。
        epmgr->tfd->set_fd_handler(conn_dev->channel->fd, false, [conn](int channel_eventfd, int epoll_events)
        {
            // 通知到达后轮询本连接的收发完成项。
            conn->handle_io();
        });
        // run handle_io() once to reset poll state
        // 首次主动轮询并申请下一次完成通知。
        conn->handle_io();
        // Post initial receive requests
        // 按初始额度提前准备接收请求，等待客户端发送。
        conn->post_initial_receives();
    }
    // 空返回值表示连接标识已由新连接接管。
    return NULL;
}

// 连接析构时检查请求队列并释放接收区、设备资源和管理标识。
nfs_rdma_conn_t::~nfs_rdma_conn_t()
{
    // 所有等待发送或等待发送完成的应答都应已移除。
    assert(!outbox.size());
    // 不能遗留仍在等待远程读取完成的请求。
    assert(!chunk_inbox.size());
    // 因资源不足暂缓的读块请求也应已清空。
    assert(!chunk_read_postponed.size());
    // 逐一释放当前仍在接收队列中的注册缓冲区。
    for (auto & b: recv_buffers)
    {
        // 解除网卡对该接收内存的注册。
        ibv_dereg_mr(b.mr);
        // 注销后释放对应的堆内存。
        free(b.buf);
    }
    // 移除已经释放的接收区描述。
    recv_buffers.clear();
    // 设备状态存在时先解除完成通知回调。
    if (conn_dev)
    {
        // 防止事件循环继续调用即将销毁的连接对象。
        ctx->epmgr->tfd->set_fd_handler(conn_dev->channel->fd, false, NULL);
        // 释放连接专用完成资源和注册内存池。
        delete conn_dev;
        // 清除连接保存的设备状态指针。
        conn_dev = NULL;
    }
    // 持有管理标识时还需撤销连接登记。
    if (id)
    {
        // 让之后到达的管理事件无法再查到此连接。
        ctx->rdma_connections.erase(id);
        // 仅在标识仍关联队列对时请求销毁。
        if (id->qp)
        {
            // 释放该连接的收发队列对。
            rdma_destroy_qp(id);
        }
        // 最后销毁连接管理标识。
        rdma_destroy_id(id);
    }
}

// 根据建立事件更新已接受连接的握手状态。
void nfs_rdma_context_t::rdmacm_established(rdma_cm_event *ev)
{
    // 使用事件标识查找接入阶段登记的连接。
    auto conn_it = rdma_connections.find(ev->id);
    // 未知标识不能对应到可更新的客户端。
    if (conn_it == rdma_connections.end())
    {
        fprintf(stderr, "Received RDMA_CM_EVENT_ESTABLISHED event for an unknown connection 0x%jx - ignoring\n", (uint64_t)ev->id);
        // 忽略这次建立通知，不补建连接。
        return;
    }
    fprintf(stderr, "Received RDMA_CM_EVENT_ESTABLISHED event for connection 0x%jx - connection established\n", (uint64_t)ev->id);
    // 取得已经完成接入资源配置的连接。
    auto conn = conn_it->second;
    // 标记管理器已经确认连接建立。
    conn->established = true;
}

// 为初始请求额度中的每个位置预投递一个接收区。
void nfs_rdma_conn_t::post_initial_receives()
{
    // 按当前可接受的请求数逐个准备缓冲区。
    for (int i = 0; i < cur_credit; i++)
    {
        // 每个接收区均可容纳本端允许的最大消息。
        auto b = create_buf(max_recv_size);
        // 按投递顺序记录缓冲区，供接收完成时取出。
        recv_buffers.push_back(b);
        // 另存地址到注册描述的映射，便于稍后复用。
        used_buffers[b.buf] = b;
        // 把该缓冲区交给网卡接收一条请求。
        post_recv(b);
    }
}

// 创建独立注册的接收区，长度以字节为单位。
nfs_rdma_buf_t nfs_rdma_conn_t::create_buf(size_t len)
{
    // 把本次分配的地址、容量和注册句柄封装在一起。
    nfs_rdma_buf_t b;
    // 分配实际承接入站消息的连续内存。
    b.buf = malloc_or_die(len);
    // 保留容量供后续每次重新投递使用。
    b.len = len;
    // 在本连接保护域注册内存并允许网卡向本地写入。
    b.mr = ibv_reg_mr(id->pd, b.buf, len, IBV_ACCESS_LOCAL_WRITE);
    // 注册失败意味着没有可用于接收的本地访问键。
    if (!b.mr)
    {
        fprintf(stderr, "Failed to register RDMA memory region: %s\n", strerror(errno));
        // 接收区注册失败直接终止进程。
        exit(1);
    }
    // 返回可重复投递的完整接收区描述。
    return b;
}

// 把一块已注册内存作为单条接收工作请求投递。
void nfs_rdma_conn_t::post_recv(nfs_rdma_buf_t b)
{
    // 客户端进入停止状态后不再补充接收请求。
    if (client->stopped)
    {
        // 保留已有缓冲区描述，跳过网卡投递。
        return;
    }
    // 以一个散布聚集元素描述接收目标。
    ibv_sge sge = {
        // 指定入站数据落入的本地首地址。
        .addr = (uintptr_t)b.buf,
        // 向网卡声明该区域最多可接收的字节数。
        .length = (uint32_t)b.len,
        // 使用注册区域对应的本地访问键。
        .lkey = b.mr->lkey,
    };
    // 由投递接口返回首个未成功投递的工作请求。
    ibv_recv_wr *bad_wr = NULL;
    // 构造只承接一条消息的接收请求。
    ibv_recv_wr wr = {
        // 完成编号 1 让轮询器从接收队列取缓冲区。
        .wr_id   = 1, // 1 is any read, 2 is any write :)
        // 将接收请求指向刚构造的内存描述。
        .sg_list = &sge,
        // 整条消息使用一个连续接收区。
        .num_sge = 1,
    };
    // 把接收请求提交到本连接队列对，实际到达由完成项通知。
    int err = ibv_post_recv(id->qp, &wr, &bad_wr);
    // 返回错误或指出失败请求时均视作投递失败。
    if (err || bad_wr)
    {
        fprintf(stderr, "RDMA receive failed: %s\n", strerror(err));
        // 接收投递失败直接退出，没有局部重试。
        exit(1);
    }
}

// 按原事务信息、剩余额度和传输结果编码应答头。
void nfs_rdma_conn_t::rdma_encode_header(XDR *xdrs, rpc_op_t *rop, bool nomsg)
{
    // 为本次应答单独构造 RPC-over-RDMA 报头。
    rdma_msg outrmsg = {
        // 回传原传输事务号，供客户端匹配请求。
        .rdma_xid = rop->in_rdma_msg.rdma_xid,
        // 沿用入站报头中的协议版本字段。
        .rdma_vers = rop->in_rdma_msg.rdma_vers,
        // 通告编码时连接记录的剩余请求额度。
        .rdma_credit = cur_credit,
        .rdma_body = {
            // 错误优先编码为错误报文，正常应答按正文是否另写选择消息类型。
            .proc = rop->rdma_error ? RDMA_ERROR : (nomsg ? RDMA_NOMSG : RDMA_MSG),
        },
    };
    // 传输层错误只填写错误分支的内容。
    if (rop->rdma_error)
    {
        // 把请求记录的传输错误写入应答。
        outrmsg.rdma_body.rdma_error.err = rop->rdma_error;
        // 版本不兼容时还需提供服务端支持的版本区间。
        if (rop->rdma_error == ERR_VERS)
            // 最低和最高版本均为 1。
            outrmsg.rdma_body.rdma_error.range = (rpc_rdma_errvers){ 1, 1 };
    }
    // 正常应答回传客户端提供的写块和回复块描述。
    else
    {
        // Copy chunks... it's a real shit
        // 构造应答所需的块列表，读块列表保持为空。
        outrmsg.rdma_body.rdma_msg = (rpc_rdma_header){
            // 回传用于放置读取结果的写块描述。
            .rdma_writes = rop->in_rdma_msg.rdma_body.rdma_msg.rdma_writes,
            // 回传用于放置 RPC 正文的回复块描述。
            .rdma_reply = rop->in_rdma_msg.rdma_body.rdma_msg.rdma_reply,
        };
    }
    // 将构造好的报头编码进独立的 XDR 输出流。
    int r = xdr_encode(xdrs, (xdrproc_t)xdr_rdma_msg, &outrmsg);
    // 编码失败违反后续按报头长度组织发送的前提。
    assert(r);
}

// 接收统一 RPC 应答入口已编码的结果并启动 RDMA 发送。
void nfs_client_t::rdma_queue_reply(rpc_op_t *rop)
{
    // 先保留请求对象，直到对应发送完成才能释放。
    rdma_conn->outbox.push_back(rop);
    // 立即尝试投递，资源不足时请求仍留在队列中。
    rdma_conn->post_send();
}

// 先补投延迟的读块，再按应答顺序构造远程写入和最终发送。
void nfs_rdma_conn_t::post_send()
{
    // 从等待队首重试，直到所有读块投递完或再次受限。
    while (chunk_read_postponed.size() > 0)
    {
        // 重试时禁止重复入队，以免一笔请求被安排多次。
        int posted = post_chunk_reads(chunk_read_postponed[0], false);
        // 已投递或已判错的请求均不再占用等待队首。
        if (posted)
            // 移除本轮已有明确处理结果的读块请求。
            chunk_read_postponed.erase(chunk_read_postponed.begin(), chunk_read_postponed.begin()+1);
        // 返回零说明仍缺发送槽或读深度。
        else
            // 保留队首并等待后续完成事件释放资源。
            break;
    }
    // 跳过已投递的应答，只处理尚未提交的队列后缀。
    while (outbox.size() > outbox_pos)
    {
        // 取得下一笔准备发送的请求。
        auto rop = outbox[outbox_pos];
        // 首次准备应答时该字段可能还指向原接收区。
        if (rop->buffer)
        {
            // 把不再需要的请求接收区重新交给网卡。
            reuse_buffer(rop->buffer);
            // 清除接收地址，后面同一字段将持有应答发送区。
            rop->buffer = NULL;
        }
        // 另借一个 XDR 对象编码传输头，避免改动已编码的 RPC 正文。
        XDR *hdr_xdr = ctx->proxy->get_xdr();
send_again:
        // 首次按普通消息编码，出错重入时由请求错误码选择错误头。
        rdma_encode_header(hdr_xdr, rop, false);
        // 先取得报头字节数，用于容量检查和发送区分配。
        size_t hdr_size = xdr_encode_get_size(hdr_xdr);
        // 暂存需要从普通消息中分离的读取结果。
        iovec *chunk_iov = NULL;
        // 准备接收 RPC 编码产生的分散数据片段。
        iovec *iov_list = NULL;
        // 错误应答默认没有需要发送的 RPC 正文片段。
        unsigned iov_count = 0;
        // 没有传输错误时才提取已经编码的 RPC 应答。
        if (!rop->rdma_error)
        {
            // 完成正文编码并取得按顺序排列的内存片段。
            xdr_encode_finish(rop->xdrs, &iov_list, &iov_count);
            // 正常 RPC 应答至少应有一个编码片段。
            assert(iov_count > 0);
            // READ3resok and READLINK3resok - extract last byte buffer from iovecs and send it in a "write chunk"
            // 仅在客户端提供写块且 NFS 读取或读取链接成功时分离末尾数据。
            if (rop->in_rdma_msg.rdma_body.rdma_msg.rdma_writes &&
                rop->in_msg.body.cbody.prog == NFS_PROGRAM &&
                (rop->in_msg.body.cbody.proc == NFS3_READ && ((READ3res*)rop->reply)->status == NFS3_OK ||
                rop->in_msg.body.cbody.proc == NFS3_READLINK && ((READLINK3res*)rop->reply)->status == NFS3_OK))
            {
                // 分离数据后仍须保留承载 RPC 元数据的片段。
                assert(iov_count > 1);
                // 从普通正文的片段计数中扣除最后的数据区。
                iov_count--;
                // 保留末段供后续直接写入客户端内存。
                chunk_iov = &iov_list[iov_count];
                // 分别从文件读取计数或链接内容长度取得实际字节数。
                auto expected_size = (rop->in_msg.body.cbody.proc == NFS3_READ
                    ? ((READ3res*)rop->reply)->resok.count
                    : ((READLINK3res*)rop->reply)->resok.data.size);
                // 确认分离的片段正好覆盖本次返回的数据。
                assert(chunk_iov->iov_len == expected_size);
            }
        }
        // 此时正文长度尚未包含传输头和独立写块。
        size_t msg_size = 0;
        // 遍历仍需作为 RPC 正文传输的所有片段。
        for (unsigned i = 0; i < iov_count; i++)
        {
            // 累计正文所需字节数，供回复块容量检查。
            msg_size += iov_list[i].iov_len;
        }
        // Estimate reply WR count, create WR and SGE arrays
        // 取得客户端为整段 RPC 应答提供的远端目标。
        xdr_write_chunk *reply_chunk = rop->in_rdma_msg.rdma_body.rdma_msg.rdma_reply;
        // 每个回复目标段先按一条远程写请求估算。
        uint32_t reply_chunk_wr_count = (reply_chunk ? reply_chunk->target.target_len : 0);
        // 为最终发送、可选数据写块和回复段预估总工作请求数。
        uint32_t wr_count = 1 + (chunk_iov ? 1 : 0) + reply_chunk_wr_count;
        // 单笔应答的估算量已超过整个发送队列时转入块错误路径。
        if (wr_count > ctx->max_send_wr)
        {
            fprintf(stderr, "Reply fragmentation (%u) exceeds max_send_wr (%u), sending ERR_CHUNK\n", wr_count, ctx->max_send_wr);
chunk_error:
            // 丢弃刚才编码的正常报头，准备重编码错误信息。
            xdr_reset(hdr_xdr);
            // 标记传输块错误，使重入时跳过 RPC 正文提取。
            rop->rdma_error = ERR_CHUNK;
            // 重新构造应答，原请求中的回复块描述仍然保留。
            goto send_again;
        }
        // 没有回复块且报头加正文超过发送上限时无法内联应答。
        if (msg_size+hdr_size > max_send_size && !reply_chunk)
        {
            fprintf(stderr, "RPC message size (%zu) exceeds client's max_send_size (%u)"
                " and reply chunk is not provided, sending ERR_CHUNK\n", msg_size+hdr_size, max_send_size);
            // 改走传输块错误应答路径。
            goto chunk_error;
        }
        // 分离出的读取数据必须能装进客户端唯一的写目标段。
        if (chunk_iov && chunk_iov->iov_len > rop->in_rdma_msg.rdma_body.rdma_msg.rdma_writes->entry.target.target_val[0].length)
        {
            fprintf(stderr, "%s write chunk size (%u) is smaller than read size (%zu), sending ERR_CHUNK\n",
                rop->in_msg.body.cbody.proc == NFS3_READ ? "READ3" : "READLINK3",
                rop->in_rdma_msg.rdma_body.rdma_msg.rdma_writes->entry.target.target_val[0].length,
                chunk_iov->iov_len);
            // 写块容量不足时不截断业务数据，转为块错误。
            goto chunk_error;
        }
        // 单笔可以容纳但当前剩余发送槽不足时暂缓整笔应答。
        if (cur_send + wr_count > ctx->max_send_wr)
        {
            // Retry later
            // 释放本轮临时报头编码器，保留队列里的原请求。
            ctx->proxy->free_xdr(hdr_xdr);
            // 等待完成回调回收发送槽后重新尝试。
            return;
        }
        // Check reply chunk size and set actual reply segment sizes
        // 记录是否需要按实际写入长度重新编码报头。
        bool reencode = false;
        // 客户端提供回复块时逐段分配 RPC 正文。
        if (reply_chunk)
        {
            // 累计所有回复段原先声明的总容量。
            size_t reply_chunk_len = 0;
            // 用剩余正文字节数跟踪各段实际需要写入的长度。
            size_t left = msg_size;
            // 按客户端声明的目标顺序核算每个回复段。
            for (uint32_t i = 0; i < reply_chunk_wr_count; i++)
            {
                // 在改写段长度之前保存其原始容量。
                reply_chunk_len += reply_chunk->target.target_val[i].length;
                // 当前目标容量超过剩余正文时只需使用其中一部分。
                if (reply_chunk->target.target_val[i].length > left)
                    // 将多余容量裁掉，正文用尽后的段长会变成零。
                    reply_chunk->target.target_val[i].length = left;
                // 扣除本段实际承载的字节数。
                left -= reply_chunk->target.target_val[i].length;
            }
            // 遍历所有目标后仍有正文剩余，说明回复块总容量不足。
            if (left > 0)
            {
                // Message doesn't fit even in the reply chunk
                fprintf(stderr, "RPC message payload size (%zu) exceeds reply chunk size (%zu), sending ERR_CHUNK\n",
                    msg_size, reply_chunk_len);
                // 放弃正常回复块发送并重新构造错误头。
                goto chunk_error;
            }
            // 使用回复块时需要改用正文另置的报文类型。
            reencode = true;
        }
        // 实际读取结果小于客户提供的写块时还需缩短回传长度。
        if (chunk_iov && chunk_iov->iov_len < rop->in_rdma_msg.rdma_body.rdma_msg.rdma_writes->entry.target.target_val[0].length)
        {
            // Set actual write chunk size
            // 通知后续编码采用更新后的写块描述。
            reencode = true;
            // 将目标段长度从可用容量改为本次实际返回的字节数。
            rop->in_rdma_msg.rdma_body.rdma_msg.rdma_writes->entry.target.target_val[0].length = chunk_iov->iov_len;
        }
        // 块长度或正文放置方式改变时重建传输头。
        if (reencode)
        {
            // ...and re-encode the header :-( shitty protocol
            // 清除旧报头产生的输出片段。
            xdr_reset(hdr_xdr);
            // 存在回复块时标记正文另置，并写入更新后的段长度。
            rdma_encode_header(hdr_xdr, rop, reply_chunk != NULL);
            // 重新取得最终报头字节数供内存布局使用。
            hdr_size = xdr_encode_get_size(hdr_xdr);
        }
        // 按估算上限为每条工作请求准备一个本地片段描述。
        ibv_sge sges[wr_count];
        // 为远程写入和最后的发送预留工作请求数组。
        ibv_send_wr wrs[wr_count];
        // 跟踪实际构造的请求数，未使用的回复段不必投递。
        uint32_t wr_pos = 0;
        // Use a buffer from rdma_malloc for the reply
        // 此时原接收区应已归还，字段可改作发送区。
        assert(!rop->buffer);
        // 接收分配器返回的注册区域句柄。
        ibv_mr *handle = NULL;
        // 分配连续注册内存存放最终报头和剩余 RPC 正文。
        rop->buffer = conn_dev->alloc->alloc(hdr_size+msg_size, (void**)&handle);
        // 取本次发送区所属注册区域的本地访问键。
        auto buf_lkey = handle->lkey;
        // 用字节偏移跟踪下一段编码数据的复制位置。
        size_t pos = 0;
        {
            // Copy and free the RDMA-RPC header
            // 取得传输头编码片段所需的列表入口。
            iovec *hdr_iov_list = NULL;
            // 单独记录传输头片段数，避免与正文混用。
            unsigned hdr_iov_count = 0;
            // 结束报头编码并展开可复制的片段列表。
            xdr_encode_finish(hdr_xdr, &hdr_iov_list, &hdr_iov_count);
            // 传输应答必须至少包含一个报头片段。
            assert(hdr_iov_count > 0);
            // 按编码顺序将各个报头片段拼入注册发送区。
            for (unsigned i = 0; i < hdr_iov_count; i++)
            {
                // 把当前报头片段复制到已拼接内容之后。
                memcpy((uint8_t*)rop->buffer + pos, hdr_iov_list[i].iov_base, hdr_iov_list[i].iov_len);
                // 按本段长度推进发送区写入位置。
                pos += hdr_iov_list[i].iov_len;
            }
            // 核对复制出的报头长度与编码器统计一致。
            assert(pos == hdr_size);
            // 报头已复制完毕，临时 XDR 对象可以归池。
            ctx->proxy->free_xdr(hdr_xdr);
        }
        // 继续拼接未被单独分离的 RPC 正文片段。
        for (unsigned i = 0; i < iov_count; i++)
        {
            // 把当前正文片段接在报头或前一片段之后。
            memcpy((uint8_t*)rop->buffer + pos, iov_list[i].iov_base, iov_list[i].iov_len);
            // 记录已经复制进注册区的总字节数。
            pos += iov_list[i].iov_len;
        }
        // Include header size in msg_size now and then
        // 从这里开始消息长度包含报头和剩余正文。
        msg_size += hdr_size;
        // 核对注册发送区实际填充长度与预计长度一致。
        assert(msg_size == pos);
        // Check if we have to use the reply chunk
        // 存在回复块时先把 RPC 正文写到客户端指定位置。
        if (reply_chunk)
        {
            // 跳过本地报头，只将后面的正文放入回复块。
            size_t pos = hdr_size;
            // 按目标段依次组织写入，正文全部分配后提前结束。
            for (uint32_t i = 0; i < reply_chunk_wr_count && pos < msg_size; i++)
            {
                // 本段最多写入声明长度与剩余正文长度中的较小值。
                uint32_t len = (reply_chunk->target.target_val[i].length < msg_size-pos
                    ? reply_chunk->target.target_val[i].length : msg_size-pos);
                // 从连续发送区切出当前回复段的本地数据范围。
                sges[wr_pos] = {
                    // 以报头后的当前偏移作为远程写入的数据源。
                    .addr = (uintptr_t)((uint8_t*)rop->buffer + pos),
                    // 本次网卡读取的本地字节数与目标段匹配。
                    .length = len,
                    // 使用连续发送区对应的注册键。
                    .lkey = buf_lkey,
                };
                // 为当前回复段构造一条远程写工作请求。
                wrs[wr_pos] = (ibv_send_wr){
                    // 编号 4 标识分块写入，正常完成由后续发送统一结算。
                    .wr_id = 4, // 4 is chunk write
                    // 主动把本地正文推送到客户端注册内存。
                    .opcode = IBV_WR_RDMA_WRITE,
                    .wr = {
                        .rdma = {
                            // 取客户端提供的本段远端起始地址。
                            .remote_addr = reply_chunk->target.target_val[i].offset,
                            // 使用该段句柄作为远端访问键。
                            .rkey = reply_chunk->target.target_val[i].handle,
                        },
                    },
                };
                // 下一条工作请求使用数组中的后续位置。
                wr_pos++;
                // 从已分配给本段的正文末尾继续取数据。
                pos += len;
            }
        }
        // Check if we have a DDP chunk
        // 保存独立数据写块的目标，最终发送可能需要使其键失效。
        xdr_rdma_segment *wr_chunk = NULL;
        // 存在单独分离的读取结果时追加一次远程写入。
        if (chunk_iov != NULL)
        {
            // 取接收阶段已限制为单段的写块目标。
            wr_chunk = rop->in_rdma_msg.rdma_body.rdma_msg.rdma_writes->entry.target.target_val;
            // 直接描述读取结果所在的注册内存，无需再拼入普通发送区。
            sges[wr_pos] = {
                // 把结果片段的首地址交给网卡作为源地址。
                .addr = (uintptr_t)chunk_iov->iov_base,
                // 仅传输本次读取实际产生的字节。
                .length = (uint32_t)chunk_iov->iov_len,
                // 从结果缓冲区自己的注册区域取得本地访问键。
                .lkey = ((ibv_mr*)conn_dev->alloc->get_handle(chunk_iov->iov_base))->lkey,
            };
            // 为读取结果单独建立远程写工作请求。
            wrs[wr_pos] = (ibv_send_wr){
                // 标记该请求属于由最终发送统一结算的分块写入。
                .wr_id = 4, // 4 is chunk write
                // 将读取结果直接写到客户端的写块。
                .opcode = IBV_WR_RDMA_WRITE,
                .wr = {
                    .rdma = {
                        // 使用写块描述给出的客户端内存地址。
                        .remote_addr = wr_chunk->offset,
                        // 由客户端提供的远端键授权访问该区域。
                        .rkey = wr_chunk->handle,
                    },
                },
            };
            // 为最后的普通消息发送留出下一个数组位置。
            wr_pos++;
        }
        // Add the normal send
        // 最后一条发送始终从完整传输报头开始。
        sges[wr_pos] = {
            // 使用拼接后的注册发送区首地址。
            .addr = (uintptr_t)rop->buffer,
            // 已写回复块时只发送报头，否则一并发送 RPC 正文。
            .length = (uint32_t)(reply_chunk ? hdr_size : msg_size),
            // 普通发送使用报头所在注册区域的本地键。
            .lkey = buf_lkey,
        };
        // 把通知客户端本次应答的发送请求放在所有写入之后。
        wrs[wr_pos] = (ibv_send_wr){
            // 编号 2 的完成项对应应答队首及其整组工作请求。
            .wr_id = 2, // 2 is send
            // 仅在允许失效、有数据写块且无回复块时使用带失效的发送。
            .opcode = remote_invalidate && !reply_chunk && wr_chunk ? IBV_WR_SEND_WITH_INV : IBV_WR_SEND,
            // 要求最终发送产生完成通知，作为整笔应答的回收时点。
            .send_flags = IBV_SEND_SIGNALED,
            // 只有实际使用带失效发送时才传入数据写块的远端键。
            .invalidate_rkey = remote_invalidate && !reply_chunk && wr_chunk ? wr_chunk->handle : 0,
        };
        // 将最终发送计入本次实际工作请求数。
        wr_pos++;
        // Send it all
        // 遍历已构造的写入和发送请求，按数组顺序串成一条链。
        for (int i = 0; i < wr_pos; i++)
        {
            // 让当前工作请求指向下一项，末项稍后单独截断。
            wrs[i].next = &wrs[i+1];
            // 每条工作请求关联相同下标的本地片段。
            wrs[i].sg_list = &sges[i];
            // 每条请求只使用一个连续内存范围。
            wrs[i].num_sge = 1;
        }
        // 以空指针标明最终发送是本次投递链的末项。
        wrs[wr_pos-1].next = NULL;
        // 预留指针接收网卡接口报告的首个失败请求。
        ibv_send_wr *bad_wr = NULL;
        // 一次提交整条写入和发送链，实际完成仍要等待队列通知。
        int err = ibv_post_send(id->qp, &wrs[0], &bad_wr);
        // 接口报错或返回失败请求时都不进入正常记账流程。
        if (err || bad_wr)
        {
            fprintf(stderr, "Posting RDMA send failed: %s\n", strerror(err));
            // 投递失败直接退出，未在此处重放可能已提交的前缀。
            exit(1);
        }
        // 按实际投递条数占用发送槽，避免把未用段算入在途量。
        cur_send += wr_pos;
        // 记下本笔应答的槽位数，发送完成时整笔扣回。
        outbox_wrs.push_back(wr_pos);
        // 推进已投递应答边界，原请求继续留在队列等待完成。
        outbox_pos++;
    }
}

#define RDMA_EVENTS_AT_ONCE 32

// 从共享完成队列取出本连接的接收、发送和分块读取结果。
void nfs_rdma_conn_t::handle_io()
{
    // 后续各类完成处理都操作当前连接的队列和计数。
    auto conn = this;
    // Request next notification
    // 由通知接口返回触发本次唤醒的完成队列。
    ibv_cq *ev_cq;
    // 接收创建完成队列时关联的用户上下文。
    void *ev_ctx;
    // This is inefficient as it calls read()... (but there is no other way)
    // 非阻塞取得一次通知，初次主动调用时可能没有事件。
    if (ibv_get_cq_event(conn_dev->channel, &ev_cq, &ev_ctx) == 0)
    {
        // 仅在取得事件后确认一次完成队列通知。
        ibv_ack_cq_events(conn_dev->cq, 1);
    }
    // 轮询前重新申请下一次通知，覆盖轮询期间到达的完成项。
    if (ibv_req_notify_cq(conn_dev->cq, 0) != 0)
    {
        fprintf(stderr, "Failed to request RDMA completion notification, exiting\n");
        // 无法继续接收完成通知时终止进程。
        exit(1);
    }
    // 每批最多暂存 32 个工作完成项。
    ibv_wc wc[RDMA_EVENTS_AT_ONCE];
    // 保存每次轮询实际取得的完成项数量。
    int event_count;
    // 即使尚无通知也主动检查一次完成队列。
    do
    {
        // 批量取出已完成的工作请求及其状态。
        event_count = ibv_poll_cq(conn_dev->cq, RDMA_EVENTS_AT_ONCE, wc);
        // 按本轮取得的完成顺序逐项结算连接状态。
        for (int i = 0; i < event_count; i++)
        {
            // 任何失败完成都会先触发客户端停止处理。
            if (wc[i].status != IBV_WC_SUCCESS)
            {
                fprintf(stderr, "RDMA work request failed for queue %d with status: %s, stopping client\n", wc[i].qp_num, ibv_wc_status_str(wc[i].status));
                // 标记客户端停止，仍继续按工作请求编号清理队列。
                conn->client->stop();
                // but continue to handle events to purge the queue
            }
            // 编号 1 表示一个预投递的接收区已经返回。
            if (wc[i].wr_id == 1)
            {
                // 1 = receive
                // 按接收投递顺序找到本次返回的缓冲区。
                auto b = conn->recv_buffers[conn->next_recv_buf];
                // Due to the credit-based flow control in RPC-RDMA, we can just remove that buffer and reuse it later
                // 先从待接收列表移除，避免业务处理期间重复使用。
                conn->recv_buffers.erase(conn->recv_buffers.begin()+conn->next_recv_buf, conn->recv_buffers.begin()+conn->next_recv_buf+1);
                // 只有仍有请求额度且客户端未停止时才分派消息。
                if (conn->cur_credit > 0 && !conn->client->stopped)
                {
                    // Increase client refcount while the RPC call is being processed
                    // 为本次 RPC 增持客户端引用，供异步回调继续使用。
                    conn->client->refs++;
                    // 占用一份请求额度，正常应答完成时才归还。
                    conn->cur_credit--;
                    // 按完成项报告的实收字节数解码，不能使用整块容量。
                    conn->handle_recv(b.buf, wc[i].byte_len);
                }
                // 额度耗尽或客户端已停止时不再进入业务分派。
                else
                {
                    fprintf(stderr, "Warning: NFS client credit exceeded for queue %d, stopping client\n", wc[i].qp_num);
                    // 调用客户端停止流程，禁止继续补投接收。
                    conn->client->stop();
                }
            }
            // 编号 2 表示一笔应答末尾的发送工作请求完成。
            else if (wc[i].wr_id == 2)
            {
                // 2 = send
                // 按投递顺序取出等待完成的第一笔应答。
                auto rop = conn->outbox[0];
                // 一次归还该应答包含的写入和发送槽位。
                conn->cur_send -= conn->outbox_wrs[0];
                // 从应答队列移除已结算的请求。
                conn->outbox.erase(conn->outbox.begin(), conn->outbox.begin()+1);
                // 同步移除与这笔应答对应的工作请求计数。
                conn->outbox_wrs.erase(conn->outbox_wrs.begin(), conn->outbox_wrs.begin()+1);
                // 队首移除后，首个未投递应答的下标随之前移。
                conn->outbox_pos--;
                // Retry send for corner cases of exceeded max_send_wr
                // 利用刚释放的发送槽重试延迟读取和待发应答。
                conn->post_send();
                // Free rpc_op
                // 完成发送侧结算后释放请求、缓冲区和客户端引用。
                conn->free_rdma_rpc_op(rop);
            }
            // 编号 3 表示分块远程读取的完成通知。
            else if (wc[i].wr_id == 3)
            {
                // 3 = chunk read
                // 按投递顺序取出等待数据的首笔 RPC。
                auto rop = conn->chunk_inbox[0];
                // 先解除在途读取队列对该请求的持有。
                conn->chunk_inbox.erase(conn->chunk_inbox.begin(), conn->chunk_inbox.begin()+1);
                // 准备重新统计本笔请求占用的读取槽位。
                size_t read_chunk_count = 0;
                // 沿原读块链表逐段核算本次读取工作请求数。
                for (auto cur = rop->in_rdma_msg.rdma_body.rdma_msg.rdma_reads; cur; cur = cur->next)
                    // 每个远端读段对应一条已投递的读取请求。
                    read_chunk_count++;
                // 从发送队列总占用中扣除该笔读取的全部段。
                conn->cur_send -= read_chunk_count;
                // 同步释放远程读取专用的并发额度。
                conn->cur_rdma_reads -= read_chunk_count;
                // 只有成功完成才允许解码刚读入的业务数据。
                if (wc[i].status == IBV_WC_SUCCESS)
                {
                    // 交给客户端解析参数、认证并调用对应的 NFS 过程。
                    conn->client->handle_rpc_op(rop);
                }
                // 读取失败时缓冲区内容不能作为有效业务输入。
                else
                {
                    // RDMA READ did not fill the chunk buffer - don't decode and commit stale data
                    // 将本次传输标记为块错误，阻止正常数据处理。
                    rop->rdma_error = ERR_CHUNK;
                    // 把错误请求交给统一应答入口。
                    rpc_queue_reply(rop);
                }
                // Retry send for corner cases of exceeded max_send_wr
                // 利用释放的读深度和发送槽继续推进积压请求。
                conn->post_send();
            }
            // 未识别的完成编号没有对应的队列结算分支。
            else
            {
                fprintf(stderr, "BUG: unknown RDMA work completion with wr_id=%ju\n", wc[i].wr_id);
            }
        }
    // 只要本轮取得完成项就继续轮询，直到返回非正数。
    } while (event_count > 0);
}

// 发送完成后统一解除一笔 RPC 对内存和客户端的持有。
void nfs_rdma_conn_t::free_rdma_rpc_op(rpc_op_t *rop)
{
    // 检查请求是否持有拼接后的注册发送区。
    if (rop->buffer)
    {
        // 把普通应答发送区退回连接的注册内存池。
        conn_dev->alloc->free(rop->buffer);
        // 清除已经归还的发送区地址。
        rop->buffer = NULL;
    }
    // 查找 XDR 额外持有的输入读块或输出数据块。
    auto rdma_chunk = xdr_get_rdma_chunk(rop->xdrs);
    // 独立数据块存在时需要与普通发送区分别回收。
    if (rdma_chunk)
    {
        // 将独立数据缓冲区归还同一连接的内存池。
        conn_dev->alloc->free(rdma_chunk);
        // 解除 XDR 对已释放数据块的引用。
        xdr_set_rdma_chunk(rop->xdrs, NULL);
    }
    // 重置请求的编解码状态并交还代理对象池。
    ctx->proxy->free_xdr(rop->xdrs);
    // 释放包含请求和应答结构的 RPC 对象。
    free(rop);
    // 本次请求收尾后恢复一份接收额度。
    cur_credit++;
    // 最后释放客户端引用，停止中的客户端可能在这里销毁。
    client->deref();
}

// 按原地址找回接收区注册信息并恢复接收顺序。
void nfs_rdma_conn_t::reuse_buffer(void *buf)
{
    // 从地址索引取出容量及注册句柄，要求该地址属于接收池。
    auto ub = used_buffers.at(buf);
    // 把归还的接收区放到等待接收列表末尾。
    recv_buffers.push_back(ub);
    // 复用原有注册区域投递下一次接收，停止时会跳过投递。
    post_recv(ub);
}

// returns false if handling is done, returns true if handling is continued asynchronously
// 解析实际收到的 RDMA 消息，完成校验后决定直接分派还是先拉取数据。
bool nfs_rdma_conn_t::handle_recv(void *buf, size_t len)
{
    // 从代理池借用贯穿本次 RPC 的 XDR 对象。
    XDR *xdrs = ctx->proxy->get_xdr();
    // 开启 RDMA 编解码模式，让可分块字段能够引用独立数据区。
    xdr_set_rdma(xdrs);
    // Decode the RDMA-RPC header
    // 保存外层事务号、版本、额度和分块描述。
    rdma_msg rmsg;
    // 以实收长度为解码边界，先解析外层传输头。
    if (!xdr_decode(xdrs, buf, len, (xdrproc_t)xdr_rdma_msg, &rmsg))
    {
        // Invalid message, ignore it
        fprintf(stderr, "Invalid RDMA-RPC header on connection 0x%jx, ignoring message\n", (uint64_t)this);
ignore_msg:
        // 无法继续解释的消息直接归还原接收区。
        reuse_buffer(buf);
        // 释放本次失败解码占用的临时数据和 XDR 对象。
        ctx->proxy->free_xdr(xdrs);
        // 撤销接收时增加的客户端引用，此路径未显式回补请求额度。
        client->deref();
        // 告知调用方无需等待这条无效消息的业务处理。
        return 0;
    }
    // 当前入口只接受第一版且正文随消息传入的请求。
    if (rmsg.rdma_vers != 1 || rmsg.rdma_body.proc != RDMA_MSG)
    {
        // Bad RDMA-RPC version or message type
        fprintf(
            stderr, "Unsupported RDMA-RPC version (%d) or message type (%d), sending %s\n",
            rmsg.rdma_vers, rmsg.rdma_body.proc,
            rmsg.rdma_vers != 1 ? "ERR_VERS" : "ERR_CHUNK"
        );
        // 为可识别但不支持的传输头单独分配错误应答对象。
        rpc_op_t *rop = (rpc_op_t*)malloc_or_die(sizeof(rpc_op_t));
        // 只填入形成传输错误应答所需的关联信息。
        *rop = (rpc_op_t){
            // 这里保存的是当前连接指针，统一应答入口会按客户端指针解释。
            .client = this,
            // 保留已解析传输头所用的 XDR 上下文。
            .xdrs = xdrs,
            .in_msg = {
                // 用外层事务号标识这笔未进入正常 RPC 解码的请求。
                .xid = rmsg.rdma_xid,
            },
            // 保留原传输头，供错误应答引用其事务号和版本。
            .in_rdma_msg = rmsg,
            // 版本错误优先返回版本范围，其他不支持的类型返回块错误。
            .rdma_error = rmsg.rdma_vers != 1 ? ERR_VERS : ERR_CHUNK,
        };
        // 调用统一应答入口尝试发送传输错误。
        rpc_queue_reply(rop);
        // Incoming buffer isn't needed to handle request, so return 0
        // 结束该分支，不再解析内部 RPC 调用。
        return 0;
    }
    // 准备在同一解码流中接收内层 RPC 头。
    rpc_msg inmsg;
    // 从外层报头结束的位置继续解码 RPC 消息。
    if (!xdr_rpc_msg(xdrs, &inmsg))
    {
        // Invalid message, ignore it
        fprintf(stderr, "Invalid RDMA-RPC body on connection 0x%jx, ignoring message\n", (uint64_t)this);
        // 内部消息无法解码时走统一忽略和资源归还路径。
        goto ignore_msg;
    }
    // 内外两层事务号必须指向同一笔调用。
    if (inmsg.xid != rmsg.rdma_xid)
    {
        fprintf(stderr, "RPC XID (%u) and RDMA XID (%u) mismatch on connection 0x%jx, ignoring message\n", inmsg.xid, rmsg.rdma_xid, (uint64_t)this);
        // 事务号不一致时丢弃消息，避免分派到错误的请求。
        goto ignore_msg;
    }
    // 服务端入口只处理客户端发来的 RPC 调用。
    if (inmsg.body.dir != RPC_CALL)
    {
        fprintf(stderr, "Non-RPC_CALL message direction (%d) on connection 0x%jx, ignoring message\n", inmsg.body.dir, (uint64_t)this);
        // 非调用方向的报文不进入过程查找。
        goto ignore_msg;
    }
    // 由客户端查找程序、版本和过程并关联接收区及两层报头。
    rpc_op_t *rop = client->create_rpc_op(xdrs, buf, &inmsg, &rmsg);
    // 未找到过程时创建函数已安排 RPC 层错误应答。
    if (!rop)
    {
        // No such procedure
        // 无需再次分派或重复发送错误。
        return 0;
    }
    // Read chunks may only be provided for WRITE3 and SYMLINK3
    // 针对 NFS 程序，只有写文件和创建链接可携带待拉取的数据。
    if (inmsg.body.cbody.prog == NFS_PROGRAM &&
        rmsg.rdma_body.rdma_msg.rdma_reads &&
        inmsg.body.cbody.proc != NFS3_WRITE && inmsg.body.cbody.proc != NFS3_SYMLINK)
    {
        fprintf(stderr, "Read chunk(s) are provided for non-WRITE or SYMLINK operation (procedure %u), sending ERR_CHUNK\n", inmsg.body.cbody.proc);
        // 其他 NFS 过程携带读块时标记传输格式错误。
        rop->rdma_error = ERR_CHUNK;
        // 排队返回块错误，不向客户端内存发起读取。
        rpc_queue_reply(rop);
        // 结束当前请求的正常分派路径。
        return 0;
    }
    // Write chunk may be provided only for READ3 and READLINK3
    // 针对 NFS 程序，只有读取文件和读取链接可提供结果写块。
    if (inmsg.body.cbody.prog == NFS_PROGRAM &&
        rmsg.rdma_body.rdma_msg.rdma_writes &&
        inmsg.body.cbody.proc != NFS3_READ && inmsg.body.cbody.proc != NFS3_READLINK)
    {
        fprintf(stderr, "Write chunk(s) are provided for non-READ or READLINK operation (procedure %u), sending ERR_CHUNK\n", inmsg.body.cbody.proc);
        // 不匹配的过程不能使用客户端提供的写目标。
        rop->rdma_error = ERR_CHUNK;
        // 通过统一应答路径通知客户端块描述不适用。
        rpc_queue_reply(rop);
        // 不再尝试按正常 NFS 请求解码。
        return 0;
    }
    // Only 1 write chunk is supported
    // NFS 写块必须只有一个节点且该节点恰有一个目标段。
    if (inmsg.body.cbody.prog == NFS_PROGRAM &&
        rmsg.rdma_body.rdma_msg.rdma_writes && (
        rmsg.rdma_body.rdma_msg.rdma_writes->next ||
        rmsg.rdma_body.rdma_msg.rdma_writes->entry.target.target_len != 1))
    {
        int n = 0, seg = 0;
        for (auto cur = rmsg.rdma_body.rdma_msg.rdma_writes; cur; cur = cur->next)
        {
            n++;
            seg += cur->entry.target.target_len;
        }
        fprintf(stderr, "Only 1 write chunk with 1 segment may be provided, but we got %d chunks with %d segments, sending ERR_CHUNK\n", n, seg);
        // 多块、零段或多段写目标均不符合当前发送实现。
        rop->rdma_error = ERR_CHUNK;
        // 将不支持的写块布局作为传输错误返回。
        rpc_queue_reply(rop);
        // 阻止后续代码按单一目标段使用该描述。
        return 0;
    }
    // Process read chunk(s)
    // 存在读块时必须先取得远端数据才能解码业务参数。
    if (rmsg.rdma_body.rdma_msg.rdma_reads)
    {
        // 首次尝试允许资源不足的请求进入等待队列。
        int r = post_chunk_reads(rop, true);
        // 已投递和暂缓均需保留请求，校验失败则已转入错误应答。
        return (r >= 0 ? 1 : 0);
    }
    // 没有外置读块时直接从当前 XDR 流解析并执行 RPC。
    return client->handle_rpc_op(rop);
}

// 校验读块布局和资源预算，再把所有远端段读入同一注册缓冲区。
int nfs_rdma_conn_t::post_chunk_reads(rpc_op_t *rop, bool push)
{
    // 标记请求仍被读取流程持有，等待期间需保留其输入数据。
    rop->referenced = 1;
    // 以代理配置的每客户端字节上限作为本次读块预算初值。
    size_t max_read_chunk_size = ctx->proxy->nfs_max_bytes_per_client;
    // 未设置限制或配置超过最大请求长度时采用请求上限。
    if (!max_read_chunk_size || max_read_chunk_size > MAX_REQUEST_SIZE)
        // 将单段和整笔读取的字节预算限制到 128 MiB。
        max_read_chunk_size = MAX_REQUEST_SIZE;
    // 准备接收校验器返回的总段数与总字节数。
    rdma_read_chunks_info_t chunks;
    // 分配注册内存前检查读块数量、长度、地址和 XDR 连续性。
    int rc = parse_rdma_read_chunks(
        // 从原始传输头取得客户端提供的远端读段链表。
        rop->in_rdma_msg.rdma_body.rdma_msg.rdma_reads,
        // 段数受协商读取深度限制，单段和总量共用同一字节上限。
        max_rdma_reads, max_read_chunk_size, max_read_chunk_size, &chunks
    );
    // 任一校验错误都禁止继续构造网卡读取请求。
    if (rc != RDMA_READ_CHUNKS_OK)
    {
        fprintf(stderr, "Invalid RDMA read chunk list (error %d: count %zu, total %zu, max %zu), sending ERR_CHUNK\n",
            rc, chunks.count, chunks.total_size, max_read_chunk_size);
        // 将不同的本地校验错误统一映射为协议块错误。
        rop->rdma_error = ERR_CHUNK;
        // 排队返回错误，此时尚未分配读块缓冲区。
        rpc_queue_reply(rop);
        // 用负值告知调用者该请求无需留在读取等待队列。
        return -1;
    }
    // 使用已校验的总字节数确定连续缓冲区容量。
    size_t read_chunk_size = chunks.total_size;
    // 按校验通过的节点数预留工作请求和读取额度。
    size_t read_chunk_count = chunks.count;
    // 总发送槽或远程读取深度任一不足时暂缓整笔读取。
    if (cur_send+read_chunk_count > ctx->max_send_wr ||
        cur_rdma_reads+read_chunk_count > max_rdma_reads)
    {
        // Send it later
        // 只有首次尝试才允许把请求加入等待队列。
        if (push)
            // 保留完整 RPC，等待后续完成事件释放资源。
            chunk_read_postponed.push_back(rop);
        // 零表示尚未投递，重试方应保留现有等待项。
        return 0;
    }
    // 接收覆盖整块目标内存的注册区域句柄。
    ibv_mr *handle = NULL;
    // 一次分配所有远端段合并后所需的本地注册内存。
    void *buf = conn_dev->alloc->alloc(read_chunk_size, (void**)&handle);
    // 所有本地子段共用这块内存的注册键。
    uint32_t buf_lkey = handle->lkey;
    // 为每个远端段准备一个本地目标描述。
    ibv_sge chunk_sge[read_chunk_count];
    // 每个读块节点对应一条远程读取工作请求。
    ibv_send_wr chunk_wr[read_chunk_count];
    // 按链表顺序为本地描述和工作请求编号。
    size_t i = 0;
    // 从连续缓冲区起点累计已安排的字节数。
    size_t pos = 0;
    // 依次把各个远端读段映射到相邻的本地内存范围。
    for (auto cur = rop->in_rdma_msg.rdma_body.rdma_msg.rdma_reads; cur; cur = cur->next)
    {
        // 构造当前段在本地连续缓冲区中的写入目标。
        chunk_sge[i] = {
            // 目标首地址按此前各段长度之和向后偏移。
            .addr = (uintptr_t)((uint8_t*)buf + pos),
            // 本地接收长度与当前远端段声明的字节数一致。
            .length = cur->entry.target.length,
            // 使用整块注册内存的本地键授权网卡写入。
            .lkey = buf_lkey,
        };
        // 构造从客户端注册内存主动读取数据的工作请求。
        chunk_wr[i] = (ibv_send_wr){
            // 编号 3 让完成处理器进入读块队列结算分支。
            .wr_id = 3, // 3 is chunk read
            // 除最后一段外依次链接下一条读取请求。
            .next = (i == read_chunk_count-1 ? NULL : &chunk_wr[i+1]),
            // 让本条读取写入同下标的本地目标片段。
            .sg_list = &chunk_sge[i],
            // 每次远程读取只需一个连续本地目标。
            .num_sge = 1,
            // 指定由服务端主动拉取客户端的数据。
            .opcode = IBV_WR_RDMA_READ,
            // 只为末段请求正常完成通知，以此推进整笔 RPC。
            .send_flags = (unsigned)(i == read_chunk_count-1 ? IBV_SEND_SIGNALED : 0),
            .wr = {
                .rdma = {
                    // 使用本段描述中的远端地址，允许各段位于不同内存位置。
                    .remote_addr = cur->entry.target.offset,
                    // 使用当前段提供的远端访问键读取客户端内存。
                    .rkey = cur->entry.target.handle,
                },
            },
        };
        // 按当前段字节数推进下一段的本地写入位置。
        pos += cur->entry.target.length;
        // 进入下一个远端读段对应的数组位置。
        i++;
    }
    // 核对实际构造的读取条数与预先校验的段数一致。
    assert(i == read_chunk_count);
    // 核对所有本地片段恰好填满预先计算的读取范围。
    assert(pos == read_chunk_size);
    // 预留指针接收投递接口标出的失败请求。
    ibv_send_wr *bad_wr = NULL;
    // 把整条读取链提交到发送队列，数据此时尚不能交给业务层。
    int err = ibv_post_send(id->qp, &chunk_wr[0], &bad_wr);
    // 投递接口报错或指出失败工作请求时终止正常流程。
    if (err || bad_wr)
    {
        fprintf(stderr, "Posting RDMA read failed: %s\n", strerror(err));
        // 读取投递失败直接退出，不尝试重新提交部分请求。
        exit(1);
    }
    // 将目标地址和总字节数挂到 XDR，完成成功后才供参数解码。
    xdr_set_rdma_chunk(rop->xdrs, buf, read_chunk_size);
    // 按投递顺序保存等待读取完成的 RPC。
    chunk_inbox.push_back(rop);
    // 每个读段都占用一个发送队列槽位。
    cur_send += read_chunk_count;
    // 同时按段数占用远程读取专用并发额度。
    cur_rdma_reads += read_chunk_count;
    // 正值表示读取链已提交，调用方可移除对应等待项。
    return 1;
}

// 为客户端业务应答按字节申请可供 RDMA 直接访问的内存。
void *nfs_client_t::rdma_malloc(size_t size)
{
    // 从当前连接的注册内存池取得缓冲区。
    return rdma_conn->conn_dev->alloc->alloc(size);
}

// 供客户端提前释放不再需要的 RDMA 数据区。
void nfs_client_t::rdma_free(void *buf)
{
    // 把缓冲区交还其所属连接的注册内存池。
    rdma_conn->conn_dev->alloc->free(buf);
}

// 客户端停止且引用耗尽后解除其 RDMA 连接。
void nfs_client_t::destroy_rdma_conn()
{
    // 普通客户端或已清理的连接无需再次销毁。
    if (rdma_conn)
    {
        // 触发连接析构，清理队列资源并撤销管理标识登记。
        delete rdma_conn;
        // 清空客户端的连接入口，避免重复释放。
        rdma_conn = NULL;
    }
}

#endif
