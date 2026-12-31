// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <fcntl.h>
#include "msgr_rdma.h"
#include "messenger.h"

// 保存一次尚未建立的 RDMA-CM 连接，供解析事件、建连结果和超时回调共同查找。
struct rdmacm_connecting_t
{
    // 本次尝试的 CM 标识，也是待连接表的键，成功后交给正式连接。
    rdma_cm_id *cmid = NULL;
    // 提前分配消息层客户端编号，建立后用它关联收发完成事件。
    uint64_t client_id = 0;
    // 主动连接记录目标 OSD 编号，来连保持零，不触发主动重试。
    osd_num_t peer_osd = 0;
    // 保留主动连接的原始地址，失败时可用同一地址尝试 TCP。
    std::string addr;
    // 主动端保存解析目标，接收端保存从请求中取得的远端套接字地址。
    sockaddr_storage parsed_addr = {};
    // 主动端使用对方公布的 RDMA-CM 端口，来连未单独填写此字段。
    int rdmacm_port = 0;
    // 回退时使用对方公布的普通 TCP 端口，允许它与 CM 端口不同。
    int tcp_port = 0;
    // 地址解析和路由解析分别向 CM 传入这段毫秒时限。
    int timeout_ms = 0;
    // 一次性建连定时器的编号，负值表示没有待取消的定时器。
    int timeout_id = -1;
    // 接受对方请求时置为真，建立后据此选择握手方向。
    bool is_incoming = false;
    // QP 创建成功后记录共享设备上下文，失败清理时据此归还完成队列额度。
    msgr_rdma_context_t *rdma_context = NULL;
};

// 在指定本地地址监听 RDMA-CM 请求，成功时把监听 ID 交给 OSD 持有。
rdma_cm_id *osd_messenger_t::rdmacm_listen(const std::string & bind_address, int rdmacm_port, int *bound_port, int log_level)
{
    // 用同一块地址存储容纳 IPv4 或 IPv6 绑定结果。
    sockaddr_storage addr = {};
    // 从空指针开始，统一失败出口只释放已取得的监听 ID。
    rdma_cm_id *listener = NULL;
    // 在消息层的 CM 事件通道上创建使用 TCP 端口空间的监听标识。
    int r = rdma_create_id(rdmacm_evch, &listener, NULL, RDMA_PS_TCP);
    // 创建失败时没有可供绑定的监听端点。
    if (r != 0)
    {
        fprintf(stderr, "Failed to create RDMA-CM ID: %s (code %d)\n", strerror(errno), errno);
        goto fail;
    }
    {
        // 将配置的流量类别收窄为 CM 的单字节 TOS 选项。
        uint8_t tos = rdma_traffic_class;
        // 仅在配置非零时申请流量标记，设置失败仍继续绑定。
        if (tos && rdma_set_option(listener, RDMA_OPTION_ID, RDMA_OPTION_ID_TOS, &tos, sizeof(tos)) != 0)
        {
            // TOS is optional: the connection works without it, just unmarked
            fprintf(stderr, "Failed to set TOS on RDMA-CM listener: %s (code %d)\n", strerror(errno), errno);
        }
    }
    // 地址文本只解析 IP，端口取独立参数，零端口允许绑定时分配。
    if (!string_to_addr(bind_address, 0, rdmacm_port, &addr))
    {
        fprintf(stderr, "Server address: %s is not valid\n", bind_address.c_str());
        // 无法构造本地地址时释放此前创建的监听标识。
        goto fail;
    }
    // 把监听 ID 绑定到选定的本地网络地址和 CM 端口。
    r = rdma_bind_addr(listener, (sockaddr*)&addr);
    // 当前地址绑定失败，交给调用方决定是否还能使用其他监听地址。
    if (r != 0)
    {
        fprintf(stderr, "Failed to bind RDMA-CM to %s:%d: %s (code %d)\n", bind_address.c_str(), rdmacm_port, strerror(errno), errno);
        goto fail;
    }
    // 开始接收连接请求，将待处理请求的队列长度设为 128。
    r = rdma_listen(listener, 128);
    // 仅绑定成功还不能接入客户端，监听失败也要销毁该 ID。
    if (r != 0)
    {
        fprintf(stderr, "Failed to listen to RDMA-CM address %s:%d: %s (code %d)\n", bind_address.c_str(), rdmacm_port, strerror(errno), errno);
        goto fail;
    }
    // OSD 传入端口存储地址，后续绑定和状态发布都要使用实际端口。
    if (bound_port)
    {
        // 将 CM 返回的网络字节序端口转为调用方使用的主机字节序。
        *bound_port = ntohs(rdma_get_src_port(listener));
    }
    if (log_level > 0)
    {
        fprintf(stderr, "Listening to RDMA-CM address %s port %d\n", bind_address.c_str(), *bound_port);
    }
    // 调用方将成功的监听器加入列表，关闭 OSD 时统一销毁。
    return listener;
fail:
    // 创建、解析、绑定和监听错误共用此出口，先判断是否已有资源。
    if (listener)
    {
        // 释放本次未能投入使用的监听端点及其绑定。
        rdma_destroy_id(listener);
    }
    // 空结果使调用方跳过这个地址的监听器登记。
    return NULL;
}

// OSD 关闭时逐个撤销成功创建的 RDMA-CM 监听器。
void osd_messenger_t::rdmacm_destroy_listener(rdma_cm_id *listener)
{
    // 释放监听 ID，已接入的连接由各自的子 ID 管理。
    rdma_destroy_id(listener);
}

// CM 通道可读时接收建连事件，将需要销毁连接的处理延后到事件确认之后。
void osd_messenger_t::handle_rdmacm_events()
{
    // rdma_destroy_id infinitely waits for pthread_cond if called before all events are acked :-(...
    // 暂存本轮非请求事件的结构副本，确认后仍可按 ID、类型和状态分派。
    std::vector<rdma_cm_event> events_copy;
    // 每轮取出并确认一个事件，直到非阻塞读取暂时无法继续。
    while (1)
    {
        rdma_cm_event *ev = NULL;
        // 从所有监听器和主动连接共用的通道取得下一条 CM 通知。
        int r = rdma_get_cm_event(rdmacm_evch, &ev);
        // 读取失败时区分本轮结束与事件通道故障。
        if (r != 0)
        {
            // 暂无事件或读取被信号中断时，先处理已经复制的事件。
            if (errno == EAGAIN || errno == EINTR)
                break;
            // 其他错误使后续建连通知无法正常取得，向消息层报告 I/O 故障。
            fatal_error(EIO, std::string("Failed to get RDMA-CM event: ")+strerror(errno)+" (code "+std::to_string(errno)+")");
            return;
        }
        // ...so we save a copy of all events EXCEPT connection requests, otherwise they sometimes fail with EVENT_DISCONNECT
        // 来连请求需要在原事件仍有效时处理，避免推迟接受导致断连。
        if (ev->event == RDMA_CM_EVENT_CONNECT_REQUEST)
        {
            // 使用请求携带的子 ID 创建队列并接受连接。
            rdmacm_accept(ev);
        }
        else
        {
            // 其余事件按读取顺序保存，后续处理不再依赖原事件对象。
            events_copy.push_back(*ev);
        }
        // 交还本条事件，随后只使用已保存的副本。
        r = rdma_ack_cm_event(ev);
        // 确认失败时不能假定相关 ID 已可安全销毁。
        if (r != 0)
        {
            // 将事件释放错误交给致命错误处理器并终止本轮分派。
            fatal_error(EIO, std::string("Failed to ack (free) RDMA-CM event: ")+strerror(errno)+" (code "+std::to_string(errno)+")");
            return;
        }
    }
    // 按原顺序处理本批通知，前一条可能已改变后一条所属连接的状态。
    for (auto & evl: events_copy)
    {
        // 各阶段处理函数接收当前副本的地址，只在此次分派期间使用。
        auto ev = &evl;
        // 请求已在读取阶段接受，不应再次为同一子 ID 创建 QP。
        if (ev->event == RDMA_CM_EVENT_CONNECT_REQUEST)
        {
            // Do nothing, handled above
        }
        // 建连错误、拒绝、断连和设备移除都要先辨别连接是否已交给消息层。
        else if (ev->event == RDMA_CM_EVENT_CONNECT_ERROR ||
            ev->event == RDMA_CM_EVENT_REJECTED ||
            ev->event == RDMA_CM_EVENT_DISCONNECTED ||
            ev->event == RDMA_CM_EVENT_DEVICE_REMOVAL)
        {
            auto event_type_name = ev->event == RDMA_CM_EVENT_CONNECT_ERROR ? "RDMA_CM_EVENT_CONNECT_ERROR" : (
                ev->event == RDMA_CM_EVENT_REJECTED ? "RDMA_CM_EVENT_REJECTED" : (
                ev->event == RDMA_CM_EVENT_DISCONNECTED ? "RDMA_CM_EVENT_DISCONNECTED" : "RDMA_CM_EVENT_DEVICE_REMOVAL"));
            // 按事件中的 CM ID 查找已经登记的客户端。
            auto cli_it = rdmacm_connections.find(ev->id);
            // 已建立连接可能带有在途请求，必须走客户端停用流程。
            if (cli_it != rdmacm_connections.end())
            {
                fprintf(stderr, "Received %s event for client %ju, closing connection\n",
                    event_type_name, cli_it->second->client_id);
                // 按客户端编号撤销连接，让消息层处理待完成操作和 RDMA 资源。
                stop_client(cli_it->second->client_id);
            }
            // 尚在建连表中的 ID 仍保留超时和回退参数。
            else if (rdmacm_connecting.find(ev->id) != rdmacm_connecting.end())
            {
                fprintf(stderr, "Received %s event for RDMA-CM OSD %ju connection\n",
                    event_type_name, rdmacm_connecting[ev->id]->peer_osd);
                // 交给建连结果处理器，由非 ESTABLISHED 事件触发失败清理。
                rdmacm_established(ev);
            }
            // 两张表均未命中时没有可停用的连接，忽略这条通知。
            else
            {
                fprintf(stderr, "Received %s event for an unknown RDMA-CM connection 0x%jx - ignoring\n",
                    event_type_name, (uint64_t)ev->id);
            }
        }
        // 地址解析成功和失败共用入口，由处理器再核对状态码。
        else if (ev->event == RDMA_CM_EVENT_ADDR_RESOLVED || ev->event == RDMA_CM_EVENT_ADDR_ERROR)
        {
            // 地址可达后准备设备队列并继续解析路由，失败则结束本次尝试。
            rdmacm_address_resolved(ev);
        }
        // 路由解析的结果决定能否向对端提交连接请求。
        else if (ev->event == RDMA_CM_EVENT_ROUTE_RESOLVED || ev->event == RDMA_CM_EVENT_ROUTE_ERROR)
        {
            // 让路由阶段处理器发起连接或回收已创建的 QP。
            rdmacm_route_resolved(ev);
        }
        // 收到连接响应时仍等待 ESTABLISHED，暂不登记客户端。
        else if (ev->event == RDMA_CM_EVENT_CONNECT_RESPONSE)
        {
            // Just OK
        }
        // 拒绝事件已由前面的错误分支接走，此处实际接收不可达通知。
        else if (ev->event == RDMA_CM_EVENT_UNREACHABLE || ev->event == RDMA_CM_EVENT_REJECTED)
        {
            // Handle error
            // 不可达也按建连失败处理，沿用该 ID 保存的回退策略。
            rdmacm_established(ev);
        }
        // 主动发起和被动接受的连接都在建立事件到达后进入同一出口。
        else if (ev->event == RDMA_CM_EVENT_ESTABLISHED)
        {
            // 再核对事件状态，成功才把临时连接转换为消息层客户端。
            rdmacm_established(ev);
        }
        // 地址变化和等待期结束通知在这里不改变连接表或触发重连。
        else if (ev->event == RDMA_CM_EVENT_ADDR_CHANGE || ev->event == RDMA_CM_EVENT_TIMEWAIT_EXIT)
        {
            // Do nothing
        }
        // 未识别的事件只记录类型，保留原有连接状态。
        else
        {
            // Other events are unexpected
            fprintf(stderr, "Unexpected RDMA-CM event type: %d\n", ev->event);
        }
    }
}

// 为 CM 选中的设备建立消息层共享的保护域、完成通道和完成队列。
msgr_rdma_context_t* msgr_rdma_context_t::create_cm(ibv_context *ctx)
{
    // 将逐步取得的设备资源放入同一个对象，便于中途失败时统一析构。
    auto rdma_context = new msgr_rdma_context_t;
    // 标记设备由 CM 提供，析构时不自行关闭借用的 verbs 上下文。
    rdma_context->is_cm = true;
    // 保留设备上下文指针，后续连接可按指针匹配并复用资源。
    rdma_context->context = ctx;
    // 为同一设备上的 QP 和注册内存分配共同的保护域。
    rdma_context->pd = ibv_alloc_pd(ctx);
    // 没有保护域就无法为此设备创建可用的收发队列。
    if (!rdma_context->pd)
    {
        fprintf(stderr, "Couldn't allocate RDMA protection domain\n");
        // 丢弃未初始化完成的包装对象，设备仍归 CM 管理。
        delete rdma_context;
        return NULL;
    }
    // 创建能由事件循环监听的完成通道，接收数据收发完成通知。
    rdma_context->channel = ibv_create_comp_channel(rdma_context->context);
    // 无法取得通知通道时停止组装设备上下文。
    if (!rdma_context->channel)
    {
        fprintf(stderr, "Couldn't create RDMA completion channel\n");
        // 析构已分配的保护域，避免失败尝试占用设备资源。
        delete rdma_context;
        return NULL;
    }
    // 完成队列初始容纳 4096 条记录，连接增加时由 reserve_cqe 扩容。
    rdma_context->max_cqe = 4096;
    // 将共享完成队列关联到刚创建的通道，使收发完成能唤醒事件循环。
    rdma_context->cq = ibv_create_cq(rdma_context->context, rdma_context->max_cqe, NULL, rdma_context->channel, 0);
    // 没有完成队列便无法跟踪各连接已投递的工作请求。
    if (!rdma_context->cq)
    {
        fprintf(stderr, "Couldn't create RDMA completion queue\n");
        // 释放已创建的完成通道和保护域。
        delete rdma_context;
        return NULL;
    }
    // 查询设备能力，创建 QP 时据此限制每个工作请求的散聚段数。
    if (ibv_query_device_ex(rdma_context->context, NULL, &rdma_context->attrx))
    {
        fprintf(stderr, "Couldn't query RDMA device for its features\n");
        // 能力查询失败时连同完成队列一起回收，避免使用未知上限。
        delete rdma_context;
        return NULL;
    }
    // 返回资源齐备的设备上下文，由消息层接入事件循环。
    return rdma_context;
}

// 按 CM 给出的 verbs 指针复用设备上下文，首次使用时接入完成事件。
msgr_rdma_context_t* osd_messenger_t::rdmacm_get_context(ibv_context *verbs)
{
    // Find the context by device
    // We assume that RDMA_CM ev->id->verbs is always the same for the same device (but PD for example isn't)
    // 空值表示尚未找到可与当前 CM 标识共享资源的设备。
    msgr_rdma_context_t *rdma_context = NULL;
    // 逐个检查消息层保存的设备上下文，找到匹配项就停止搜索。
    for (auto ctx: rdma_contexts)
    {
        // 以设备上下文指针相同为复用条件，不比较各连接的保护域。
        if (ctx->context == verbs)
        {
            // 沿用该设备已有的完成队列和通知处理器。
            rdma_context = ctx;
            break;
        }
    }
    // 只有首次遇到这台设备才分配资源并注册文件描述符。
    if (!rdma_context)
    {
        // Wrap into a new msgr_rdma_context_t
        // 用 CM 已选定的设备建立共享收发资源。
        rdma_context = msgr_rdma_context_t::create_cm(verbs);
        // 初始化失败时将空结果交给 QP 创建方，跳过事件注册。
        if (!rdma_context)
            return NULL;
        // 保留原文件状态并启用非阻塞读取，首次轮询时不必等待完成事件。
        fcntl(rdma_context->channel->fd, F_SETFL, fcntl(rdma_context->channel->fd, F_GETFL, 0) | O_NONBLOCK);
        // 监听完成通道的可读事件，回调捕获对应设备以选中正确的 CQ。
        tfd->set_fd_handler(rdma_context->channel->fd, false, [this, rdma_context](int notify_fd, int epoll_events)
        {
            // 通道唤醒后确认通知、重新申请通知并处理已完成的收发请求。
            handle_rdma_events(rdma_context);
        });
        // 主动调用一次以申请首次 CQ 通知，同时检查队列中已有的完成记录。
        handle_rdma_events(rdma_context);
        // 缓存已经接入事件循环的上下文，供后续 QP 共用。
        rdma_contexts.push_back(rdma_context);
    }
    // 创建方通过返回对象取得保护域、完成队列和设备能力。
    return rdma_context;
}

// 为一个 CM 标识创建可靠连接型队列对，并按收发深度预留完成队列额度。
msgr_rdma_context_t* osd_messenger_t::rdmacm_create_qp(rdma_cm_id *cmid)
{
    // 使用地址解析或来连请求已经选定的 RDMA 设备。
    auto rdma_context = rdmacm_get_context(cmid->verbs);
    // 设备资源准备失败时还没有为此连接预留完成记录。
    if (!rdma_context)
    {
        return NULL;
    }
    // 按最大发送和接收工作请求数之和预留 CQE，扩容失败就放弃创建 QP。
    if (!rdma_context->reserve_cqe(rdma_max_send+rdma_max_recv))
    {
        return NULL;
    }
    // 每个工作请求能引用的散聚段数同时受配置和硬件能力限制。
    auto max_sge = rdma_max_sge > rdma_context->attrx.orig_attr.max_sge
        ? rdma_context->attrx.orig_attr.max_sge : rdma_max_sge;
    // 将共享完成队列与这条连接独立的收发容量组合成 QP 创建参数。
    ibv_qp_init_attr init_attr = {
        // 发送完成记录进入设备共享的 CQ。
        .send_cq = rdma_context->cq,
        // 接收完成也进入同一 CQ，由完成处理器区分收发方向。
        .recv_cq = rdma_context->cq,
        .cap     = {
            // 限制此 QP 同时容纳的发送工作请求数。
            .max_send_wr  = (uint32_t)rdma_max_send,
            // 接收队列深度决定建立后预投递多少个接收请求。
            .max_recv_wr  = (uint32_t)rdma_max_recv,
            // 发送请求使用经过设备上限裁剪的分段数。
            .max_send_sge = (uint32_t)max_sge,
            // 接收请求采用相同的单次散聚段数上限。
            .max_recv_sge = (uint32_t)max_sge,
        },
        // 选择可靠连接模式，让这对队列服务于一个确定的对端。
        .qp_type = IBV_QPT_RC,
    };
    // 在共享保护域内创建 QP，成功后可通过 cmid->qp 取得它。
    int r = rdma_create_qp(cmid, rdma_context->pd, &init_attr);
    // 创建失败时尚无正式连接对象代为归还预留额度。
    if (r != 0)
    {
        fprintf(stderr, "Failed to create a queue pair via RDMA-CM: %s (code %d)\n", strerror(errno), errno);
        // 用负的收发深度抵消本次预留，保留共享 CQ 供其他连接使用。
        rdma_context->reserve_cqe(-rdma_max_send-rdma_max_recv);
        return NULL;
    }
    // 返回承担该 QP 完成记录的上下文，供后续建连和清理使用。
    return rdma_context;
}

// 接受一条入站 CM 请求，先准备队列，随后等待独立的建立通知。
void osd_messenger_t::rdmacm_accept(rdma_cm_event *ev)
{
    // 为请求携带的子 ID 分配 QP，监听 ID 继续接受其他连接。
    auto rdma_context = rdmacm_create_qp(ev->id);
    // 队列准备失败时没有可接受此请求的数据通路。
    if (!rdma_context)
    {
        // 释放本次来连的子 ID，不向待连接表登记。
        rdma_destroy_id(ev->id);
        return;
    }
    // We don't need private_data, RDMA_READ or ATOMIC so use default 1
    // 接受请求时只设置连接资源和重试参数，不携带应用层配置。
    rdma_conn_param conn_params = {
        // 将响应对端读或原子操作的资源参数设为 1。
        .responder_resources = 1,
        // 将本端发起读或原子操作的深度参数设为 1。
        .initiator_depth = 1,
        // 将可靠传输的重试计数参数设为 7。
        .retry_count = 7,
        // 对端接收端尚未就绪时采用 RNR 重试编码 7。
        .rnr_retry_count = 7,
    };
    // 向 CM 提交接受请求，调用成功后仍须等待连接建立事件。
    if (rdma_accept(ev->id, &conn_params) != 0)
    {
        fprintf(stderr, "Failed to accept RDMA-CM connection: %s (code %d)\n", strerror(errno), errno);
        // 接受失败时撤销创建队列前为这条来连预留的 CQE。
        rdma_context->reserve_cqe(-rdma_max_send-rdma_max_recv);
        // 先销毁附着在子 ID 上的队列对。
        rdma_destroy_qp(ev->id);
        // 再释放子 ID，结束这次尚未登记的来连。
        rdma_destroy_id(ev->id);
        return;
    }
    // Wait for RDMA_CM_ESTABLISHED, and enable the connection only after it
    // 接受请求后仅创建临时记录，待建立成功再分配消息层客户端。
    auto conn = new rdmacm_connecting_t;
    // 保存子 ID，以便建立通知或超时回调定位同一次来连。
    conn->cmid = ev->id;
    // 从消息层统一编号序列为来连预留客户端编号。
    conn->client_id = next_client_id++;
    // 复制 CM 提供的远端地址，正式客户端将沿用这份地址。
    conn->parsed_addr = *(sockaddr_storage*)rdma_get_peer_addr(ev->id);
    // 留存已分配 QP 的设备上下文，超时也能归还对应额度。
    conn->rdma_context = rdma_context;
    // 标记为被动接受的一端，目标 OSD 编号继续保持零。
    conn->is_incoming = true;
    // 从接受请求后开始限制等待建立通知的时间。
    rdmacm_set_conn_timeout(conn);
    // 将来连挂到子 ID 下，使后续事件和定时器能够找到它。
    rdmacm_connecting[ev->id] = conn;
    fprintf(stderr, "[OSD %ju] new client %ju: connection from %s via RDMA-CM\n", this->osd_num, conn->client_id,
        addr_to_string(conn->parsed_addr).c_str());
}

// 为一次建连设置解析时限和贯穿剩余建连阶段的一次性定时器。
void osd_messenger_t::rdmacm_set_conn_timeout(rdmacm_connecting_t *conn)
{
    // 配置以秒计，CM 地址和路由解析接口使用毫秒。
    conn->timeout_ms = peer_connect_timeout*1000;
    // 只有正时限才额外注册消息层的建连超时回调。
    if (peer_connect_timeout > 0)
    {
        // 定时器不重复触发，按值捕获 CM ID，解析阶段切换时不重新计时。
        conn->timeout_id = tfd->set_timer(1000*peer_connect_timeout, false, [this, cmid = conn->cmid](int timer_id)
        {
            // 按 ID 取出仍在等待的记录，正常收尾须在移除它之前取消定时器。
            auto conn = rdmacm_connecting.at(cmid);
            // 一次性定时器已经触发，避免错误清理再次取消它。
            conn->timeout_id = -1;
            if (conn->peer_osd)
                fprintf(stderr, "RDMA-CM connection to %s timed out\n", conn->addr.c_str());
            else
                fprintf(stderr, "Incoming RDMA-CM connection from %s timed out\n", addr_to_string(conn->parsed_addr).c_str());
            // 将超时作为连接中断交给统一清理逻辑，主动端再决定是否回退。
            rdmacm_on_connect_peer_error(cmid, -EPIPE);
        });
    }
}

// 撤销待连接对象持有的资源，再为主动连接选择 TCP 回退或上报失败。
void osd_messenger_t::rdmacm_on_connect_peer_error(rdma_cm_id *cmid, int res)
{
    // 调用方已确认此 ID 在建连表中，清理所需状态都保存在该记录内。
    auto conn = rdmacm_connecting.at(cmid);
    // 复制原始地址，使删除临时对象后仍能向同一主机发起 TCP 连接。
    auto addr = conn->addr;
    // 保留普通 TCP 服务端口，回退时不使用 RDMA-CM 端口。
    auto tcp_port = conn->tcp_port;
    // 保存目标编号，用它区分需要重试的主动连接和只需回收的来连。
    auto peer_osd = conn->peer_osd;
    // 超时回调自身已把编号清为负值，其他失败路径仍需撤销计时。
    if (conn->timeout_id >= 0)
        // 在记录消失之前取消回调，防止稍后按旧 ID 查找。
        tfd->clear_timer(conn->timeout_id);
    // 只有成功取得 QP 的尝试才在记录中保存设备上下文。
    if (conn->rdma_context)
        // 归还这对收发队列占用的完成记录额度。
        conn->rdma_context->reserve_cqe(-rdma_max_send-rdma_max_recv);
    // 按当前建连阶段释放已取得的 CM 资源。
    if (conn->cmid)
    {
        // 地址解析阶段可能尚未创建 QP，只销毁实际存在的队列对。
        if (conn->cmid->qp)
            // 先解除此 ID 关联的硬件收发队列。
            rdma_destroy_qp(conn->cmid);
        // 队列清理完成后释放这次尝试的 CM 标识。
        rdma_destroy_id(conn->cmid);
    }
    // 从待连接表移除旧 ID，后续事件查表时不再使用这条记录。
    rdmacm_connecting.erase(cmid);
    // 释放临时状态，后续回退仅使用此前保存的值。
    delete conn;
    // 来连没有本地待连接目标，资源回收后无需向对方反向拨号。
    if (peer_osd)
    {
        // 允许 TCP 时先在当前地址继续尝试，暂不推进上层地址下标。
        if (!disable_tcp)
        {
            // Fall back to TCP instead of just reporting the error to on_connect_peer()
            // 把本次目标交给普通 TCP 建连流程，由它继续处理结果。
            try_connect_peer_tcp(peer_osd, addr.c_str(), tcp_port);
        }
        else
        {
            // TCP is disabled
            // 上层以负值识别失败，正状态取反，失败事件的零状态改报 -EINVAL。
            on_connect_peer(peer_osd, res == 0 ? -EINVAL : (res > 0 ? -res : res), 0);
        }
    }
}

// 为已选中的 OSD 地址启动主动建连，保存独立的 TCP 回退端口。
void osd_messenger_t::rdmacm_try_connect_peer(osd_num_t peer_osd, const std::string & addr, int rdmacm_port, int fallback_tcp_port)
{
    // 准备容纳目标 IP 和 RDMA-CM 服务端口的套接字地址。
    struct sockaddr_storage sa = {};
    // 不从地址文本提取端口，使用目标状态中公布的 CM 端口。
    if (!string_to_addr(addr, false, rdmacm_port, &sa))
    {
        fprintf(stderr, "Address %s is invalid\n", addr.c_str());
        // 无效 IP 同样不能用于 TCP，直接让上层处理当前地址失败。
        on_connect_peer(peer_osd, -EINVAL, 0);
        return;
    }
    // 为当前目标单独创建 CM 标识，后续事件将以它关联本次尝试。
    rdma_cm_id *cmid = NULL;
    // 将主动连接绑定到共享事件通道，创建失败时还没有待清理的连接记录。
    if (rdma_create_id(rdmacm_evch, &cmid, NULL, RDMA_PS_TCP) != 0)
    {
        // 在其他调用可能改变 errno 前保存上层使用的负错误码。
        int res = -errno;
        fprintf(stderr, "Failed to create RDMA-CM ID: %s (code %d), using TCP\n", strerror(errno), errno);
        // 是否允许 TCP 由配置决定，创建 CM 标识失败并不强制回退。
        if (!disable_tcp)
            // 地址已经通过解析，可直接改用同一主机的普通服务端口。
            try_connect_peer_tcp(peer_osd, addr.c_str(), fallback_tcp_port);
        else
            // 禁用 TCP 时报告原始创建错误，交给上层选择其他地址或延迟重试。
            on_connect_peer(peer_osd, res, 0);
        return;
    }
    {
        // 为本次主动连接准备单字节流量类别。
        uint8_t tos = rdma_traffic_class;
        // 解析地址前尝试设置非零 TOS，标记失败不阻断建连。
        if (tos && rdma_set_option(cmid, RDMA_OPTION_ID, RDMA_OPTION_ID_TOS, &tos, sizeof(tos)) != 0)
        {
            // TOS is optional: the connection works without it, just unmarked
            fprintf(stderr, "Failed to set TOS on RDMA-CM ID: %s (code %d)\n", strerror(errno), errno);
        }
    }
    if (log_level > 0)
        fprintf(stderr, "Trying to connect to OSD %ju at %s:%d via RDMA-CM\n", peer_osd, addr.c_str(), rdmacm_port);
    // 分配跨越地址解析、路由解析和连接建立三个阶段的临时状态。
    auto conn = new rdmacm_connecting_t;
    // 发起异步解析前先登记 ID，使同步失败也能走统一清理路径。
    rdmacm_connecting[cmid] = conn;
    // 临时记录保留 CM 标识，供定时器捕获及失败时销毁。
    conn->cmid = cmid;
    // 为本次尝试分配独立客户端编号，成功后继续用作消息层索引。
    conn->client_id = next_client_id++;
    // 保存预期 OSD 编号，建立后用它校验对方返回的身份。
    conn->peer_osd = peer_osd;
    // 将目标地址文本复制到连接记录，异步失败后仍可用于 TCP 回退。
    conn->addr = addr;
    // 保存带 CM 端口的二进制目标地址，供解析接口和正式客户端使用。
    conn->parsed_addr = sa;
    // 建立成功后将此服务端口写入客户端的对端信息。
    conn->rdmacm_port = rdmacm_port;
    // 单独保存 TCP 端口，避免回退时误连到 CM 监听器。
    conn->tcp_port = fallback_tcp_port;
    // 在启动首次解析前设置毫秒时限，整个主动建连过程共用一次计时。
    rdmacm_set_conn_timeout(conn);
    // 源地址留空让 CM 选择本地路径，提交成功后等待地址解析事件。
    if (rdma_resolve_addr(cmid, NULL, (sockaddr*)&conn->parsed_addr, conn->timeout_ms) != 0)
    {
        // 解析请求未能提交，立即保存错误码，无需等待异步结果。
        auto res = -errno;
        // ENODEV means that the client doesn't have an RDMA device for this address
        if (res != -ENODEV || log_level > 0)
            fprintf(stderr, "Failed to resolve address %s via RDMA-CM: %s (code %d)\n", addr.c_str(), strerror(errno), errno);
        // 即使缺少设备的日志被抑制，也要撤销定时器和 ID 并决定是否回退。
        rdmacm_on_connect_peer_error(cmid, res);
        return;
    }
}

// 消费主动端的地址解析结果，在选定设备上创建 QP 后继续解析路由。
void osd_messenger_t::rdmacm_address_resolved(rdma_cm_event *ev)
{
    // 从事件副本取出此次地址解析对应的 CM 标识。
    auto cmid = ev->id;
    // 查询当前仍处于建连阶段的记录，不为迟到的通知创建新状态。
    auto conn_it = rdmacm_connecting.find(cmid);
    // 记录已被清理时直接结束，不能继续使用旧 ID 创建队列。
    if (conn_it == rdmacm_connecting.end())
    {
        // Silently ignore unknown IDs
        return;
    }
    // 取回目标地址和建连时限，后续路由解析继续沿用这条记录。
    auto conn = conn_it->second;
    // 只有地址解析成功事件且状态为零，才可使用 CM 选出的设备。
    if (ev->event != RDMA_CM_EVENT_ADDR_RESOLVED || ev->status != 0)
    {
        fprintf(stderr, "Failed to resolve address %s via RDMA-CM: %s (code %d)\n", conn->addr.c_str(),
            ev->status > 0 ? "unknown error" : strerror(-ev->status), ev->status);
        // 将异步解析状态交给统一错误出口，此时尚未分配 QP。
        rdmacm_on_connect_peer_error(cmid, ev->status);
        return;
    }
    // 现在 cmid 已关联设备，可为此连接预留 CQE 并创建队列对。
    auto rdma_context = rdmacm_create_qp(cmid);
    // 设备上下文、队列容量或 QP 任一项准备失败都无法继续建连。
    if (!rdma_context)
    {
        // 创建函数未返回具体错误码，按 I/O 失败回收本次连接。
        rdmacm_on_connect_peer_error(cmid, -EIO);
        return;
    }
    // 在提交路由解析前记下上下文，使之后的错误和超时都能归还 CQE。
    conn->rdma_context = rdma_context;
    // 使用同一毫秒参数请求解析路由，外层建连定时器继续计时。
    if (rdma_resolve_route(cmid, conn->timeout_ms) != 0)
    {
        // 路由解析提交失败时保存负 errno，区别于稍后到达的事件状态。
        int res = -errno;
        fprintf(stderr, "Failed to resolve route to %s via RDMA-CM: %s (code %d)\n", conn->addr.c_str(), strerror(errno), errno);
        // 路由请求未提交成功，立即释放已经创建的 QP 和 CM 标识。
        rdmacm_on_connect_peer_error(cmid, res);
        return;
    }
}

// 路由解析完成后向目标 OSD 发起连接，最终结果由后续 CM 事件给出。
void osd_messenger_t::rdmacm_route_resolved(rdma_cm_event *ev)
{
    // 使用路由事件所属的 ID 继续此前已经创建 QP 的连接。
    auto cmid = ev->id;
    // 重新查表确认这次尝试在等待路由期间仍然有效。
    auto conn_it = rdmacm_connecting.find(cmid);
    // 超时或其他错误可能已撤销记录，此时不再提交连接请求。
    if (conn_it == rdmacm_connecting.end())
    {
        // Silently ignore unknown IDs
        return;
    }
    // 取出当前路由对应的目标信息，保留到连接结果到达。
    auto conn = conn_it->second;
    // 路由错误事件或非零状态都表示本次路径不可用于发起连接。
    if (ev->event != RDMA_CM_EVENT_ROUTE_RESOLVED || ev->status != 0)
    {
        fprintf(stderr, "Failed to resolve route to %s via RDMA-CM: %s (code %d)\n", conn->addr.c_str(),
            ev->status > 0 ? "unknown error" : strerror(-ev->status), ev->status);
        // 回收先前创建的队列及完成记录额度，再按配置处理回退。
        rdmacm_on_connect_peer_error(cmid, ev->status);
        return;
    }
    // We don't need private_data, RDMA_READ or ATOMIC so use default 1
    // 主动端使用与接受端对应的资源和重试参数，应用层身份稍后再校验。
    rdma_conn_param conn_params = {
        // 向对端声明本端用于响应读或原子操作的资源参数为 1。
        .responder_resources = 1,
        // 本端发起读或原子操作的深度参数也取 1。
        .initiator_depth = 1,
        // 为可靠传输设置重试计数参数 7。
        .retry_count = 7,
        // 接收方暂未准备好时使用 RNR 重试编码 7。
        .rnr_retry_count = 7,
    };
    // 提交连接请求，成功返回只表示开始等待对端接受和 CM 建立通知。
    if (rdma_connect(cmid, &conn_params) != 0)
    {
        // 请求立即失败时保留负 errno，后续无需等待建立事件。
        int res = -errno;
        fprintf(stderr, "Failed to connect to %s:%d via RDMA-CM: %s (code %d)\n", conn->addr.c_str(), conn->rdmacm_port, strerror(errno), errno);
        // 撤销该请求的建连状态，允许回退到原地址的 TCP 服务。
        rdmacm_on_connect_peer_error(cmid, res);
        return;
    }
}

// 汇合主动和被动建连结果，成功后将 CM 资源交给消息层并启动收发。
void osd_messenger_t::rdmacm_established(rdma_cm_event *ev)
{
    // 用事件所属的 CM 标识关联连接建立前后的两张表。
    auto cmid = ev->id;
    // 只有仍在等待结果的连接才能执行这次状态转换。
    auto conn_it = rdmacm_connecting.find(cmid);
    // 已经清理或转入正式连接表的 ID 不再重复登记客户端。
    if (conn_it == rdmacm_connecting.end())
    {
        // Silently ignore unknown IDs
        return;
    }
    // 取出建连阶段保存的队列、地址和客户端编号。
    auto conn = conn_it->second;
    // 提前保存目标编号，释放临时对象后仍要决定是否主动查询配置。
    auto peer_osd = conn->peer_osd;
    // 该入口也接收拒绝和断连等错误，只有建立事件且状态为零才算成功。
    if (ev->event != RDMA_CM_EVENT_ESTABLISHED || ev->status != 0)
    {
        fprintf(stderr, "Failed to connect to %s:%d via RDMA-CM: %s (code %d)\n", conn->addr.c_str(), conn->rdmacm_port,
            ev->status > 0 ? "unknown error" : strerror(-ev->status), ev->status);
        // 即使错误事件的状态为零，也按建连失败撤销资源并处理回退。
        rdmacm_on_connect_peer_error(cmid, ev->status);
        return;
    }
    // Wrap into a new msgr_rdma_connection_t
    // 为已建立的数据通路分配长期保存收发状态的连接对象。
    msgr_rdma_connection_t *rc = new msgr_rdma_connection_t;
    // 接管建连时选定的共享上下文，继续使用原保护域和完成队列。
    rc->ctx = conn->rdma_context;
    // 记录已建立的 CM 连接引用，析构时递减，待连接对象未计入。
    rc->ctx->cm_refs++; // FIXME now unused, count also connecting_t's when used
    // 保存发送队列深度，供投递限流及析构时归还 CQE 使用。
    rc->max_send = rdma_max_send;
    // 保存接收队列深度，初始接收缓冲区和请求按此数量分配。
    rc->max_recv = rdma_max_recv;
    // 收发路径沿用创建 QP 时配置与硬件两者中较小的散聚段数上限。
    rc->max_sge = rdma_max_sge > rc->ctx->attrx.orig_attr.max_sge
        ? rc->ctx->attrx.orig_attr.max_sge : rdma_max_sge;
    // 以字节记录单条 RDMA 消息上限，每个接收缓冲区按此大小切分。
    rc->max_msg = rdma_max_msg;
    // 将 CM 标识交给正式连接，断开时由其析构函数释放。
    rc->cmid = conn->cmid;
    // 直接沿用已建立的 QP，后续收发请求投递到这对队列。
    rc->qp = conn->cmid->qp;
    // And an osd_client_t
    // 创建统一的消息层客户端，让 RDMA 连接进入请求解析和应答流程。
    auto cl = new osd_client_t();
    // 复制主动解析的目标地址或被动接受时取得的远端地址。
    cl->peer_addr = conn->parsed_addr;
    // 主动端记录目标 CM 端口，来连的独立端口字段仍为零。
    cl->peer_port = conn->rdmacm_port;
    // 沿用建连阶段分配的编号，使工作请求完成时可以反查客户端。
    cl->client_id = conn->client_id;
    // 把连接方向传给后续握手逻辑，区分主动端与接收端。
    cl->is_incoming = conn->is_incoming;
    // 切换到 RDMA 收发路径，接下来的握手发送也将使用该 QP。
    cl->peer_state = PEER_RDMA;
    // 客户端不继承临时对象的建连定时器，停用时无需按该编号取消。
    cl->connect_timeout_id = -1;
    // 主动端带上待校验的 OSD 编号，来连暂不指定目标 OSD。
    cl->osd_num = peer_osd;
    // 按消息层配置的字节数分配输入缓冲区，RDMA 注册接收区稍后另行创建。
    cl->in_buf = (uint8_t*)malloc_or_die(receive_buffer_size);
    // 客户端持有正式 RDMA 连接，收发和停用流程由此访问设备资源。
    cl->rdma_conn = rc;
    // 先登记客户端编号，使随后投递的工作请求能按编号找到所属连接。
    clients[conn->client_id] = cl;
    // 建立事件已到达，仍在计时的临时连接无需再等待超时。
    if (conn->timeout_id >= 0)
    {
        // 删除临时记录前取消定时器，避免回调再按此 ID 查表。
        tfd->clear_timer(conn->timeout_id);
    }
    // CM 标识和 QP 已转交正式连接，此处只释放建连阶段的包装对象。
    delete conn;
    // 撤销待连接索引，后续建立通知不能再重复接管同一组资源。
    rdmacm_connecting.erase(cmid);
    // 建立 CM 标识到客户端的映射，断连和设备移除事件据此调用 stop_client。
    rdmacm_connections[cmid] = cl;
    if (log_level > 0 && peer_osd)
    {
        fprintf(stderr, "Successfully connected with OSD %ju using RDMA-CM\n", peer_osd);
    }
    // Add initial receive request(s)
    // 按配置初始化安全握手，若初始握手数据无法发出则停止本次初始化。
    if (!init_tls_client(cl))
    {
        // 握手初始化返回失败后不再投递接收请求或发起配置查询。
        return;
    }
    // 注册接收内存并预投递接收请求，失败由该函数报告致命错误，此处未检查返回值。
    init_recv_rdma(cl);
    // 只有主动连接已知目标 OSD，来连等待对方发起协议交互。
    if (peer_osd)
    {
        // 发送配置查询，待应答中的身份和协议等校验通过后才登记为可用 OSD。
        check_peer_config(cl);
    }
}
