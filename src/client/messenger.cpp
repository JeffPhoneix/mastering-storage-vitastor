// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#include <unistd.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/epoll.h>
#include <netinet/tcp.h>
#include <stdexcept>

#include "addr_util.h"
#include "json_util.h"
#include "str_util.h"
#include "messenger.h"
#ifdef WITH_RDMA
#include "msgr_rdma.h"
#endif

// 将消息层无法自行恢复的错误交给宿主决定如何收尾。
void osd_messenger_t::fatal_error(int errcode, const std::string & error)
{
    // 客户端可以安装错误钩子，接管默认的进程退出行为。
    if (on_fatal_error_hook)
    {
        // 复制回调再传入错误码和原因，允许回调期间改变原有注册。
        (std::function<void(int, const std::string&)>(on_fatal_error_hook))(errcode, error);
    }
    else
    {
        fprintf(stderr, "Error: %s\n", error.c_str());
        // 没有宿主接管时终止进程，避免继续使用初始化失败的资源。
        exit(1);
    }
}

// 在宿主提供事件管理器和配置后建立各传输通道及周期性保活。
void osd_messenger_t::init()
{
    // 先检查本机凭据并创建供各连接生成握手对象的共享环境。
    init_tls();
#ifdef WITH_RDMACM
    // 选择连接管理器时，设备上下文留到解析具体连接事件时建立。
    if (use_rdmacm)
    {
        // RDMA-CM only requires the event channel. All the remaining work is done separately
        // 主动建连和被动接入共用这个异步事件来源。
        rdmacm_evch = rdma_create_event_channel();
        // 通道创建失败时不注册事件，也不会进入下方普通 RDMA 初始化分支。
        if (!rdmacm_evch)
        {
            // ENODEV means that the client doesn't have RDMA devices available
            if (errno != ENODEV || log_level > 0)
                fprintf(stderr, "Failed to initialize RDMA-CM event channel: %s (code %d)\n", strerror(errno), errno);
        }
        else
        {
            // 让事件处理器读完已有通知后立即返回主循环。
            fcntl(rdmacm_evch->fd, F_SETFL, fcntl(rdmacm_evch->fd, F_GETFL, 0) | O_NONBLOCK);
            // 只监听通道可读事件，连接进度由 CM 事件类型决定。
            tfd->set_fd_handler(rdmacm_evch->fd, false, [this](int rdmacm_eventfd, int epoll_events)
            {
                // 分派地址解析、路由解析、连接建立和断开等通知。
                handle_rdmacm_events();
            });
        }
    }
    else
#endif
#ifdef WITH_RDMA
    // 未走 CM 且允许 RDMA 时，预先寻找可用于协议升级的设备。
    if (use_rdma)
    {
        // 按网络、设备和端口限制建立候选上下文，供后续连接挑选。
        rdma_contexts = msgr_rdma_context_t::create_all(
            // OSD 配有集群网时优先用它，其他情况使用公共网掩码。
            osd_num && osd_cluster_network_masks.size() ? osd_cluster_network_masks : osd_network_masks,
            // 空设备名传空指针，让设备枚举不受指定名称限制。
            rdma_device != "" ? rdma_device.c_str() : NULL,
            rdma_port_num, rdma_gid_index, rdma_mtu, log_level
        );
        // 没有可用上下文时仍可运行 TCP，配置请求不会携带升级地址。
        if (!rdma_contexts.size())
        {
            if (log_level > 0)
                fprintf(stderr, "[OSD %ju] Couldn't initialize RDMA, proceeding with TCP only\n", osd_num);
        }
        else
        {
            fprintf(stderr, "[OSD %ju] RDMA initialized successfully\n", osd_num);
            // 每个设备上下文都要独立接收完成通知。
            for (msgr_rdma_context_t* rdma_context: rdma_contexts)
            {
                // 将流量类别交给后续创建的 RDMA 路径使用。
                rdma_context->traffic_class = rdma_traffic_class;
                // 记录队列对寻址所用的服务等级。
                rdma_context->sl = rdma_sl;
                // 按配置决定是否给路径设置流标签。
                rdma_context->set_flow_label = rdma_set_flow_label;
                // 完成通道使用非阻塞读取，避免一个设备拖住其他连接。
                fcntl(rdma_context->channel->fd, F_SETFL, fcntl(rdma_context->channel->fd, F_GETFL, 0) | O_NONBLOCK);
                // 捕获当前上下文，让通知回到对应的完成队列。
                tfd->set_fd_handler(rdma_context->channel->fd, false, [this, rdma_context](int notify_fd, int epoll_events)
                {
                    // 消费该设备的收发完成事件并推进对应连接。
                    handle_rdma_events(rdma_context);
                });
                // 注册后立即检查一次完成队列，无需等待下一次可读通知。
                handle_rdma_events(rdma_context);
            }
        }
    }
#endif
    // 无环客户端走同步套接字路径，无需探测环上的发送能力。
    if (ringloop)
    {
        // 后续发送还要结合配置门槛决定是否使用零拷贝。
        has_sendmsg_zc = ringloop->has_sendmsg_zc();
    }
    // 工作线程依赖外层环接收完成通知，数量为零时由主环承担。
    if (ringloop && iothread_count > 0)
    {
        // 创建各自持有提交环的线程并接入宿主事件循环。
        init_iothreads();
    }
    // 用单调时钟建立保活基准，避免系统日期调整改变相邻触发间隔。
    clock_gettime(CLOCK_MONOTONIC, &keepalive_last);
    // 每 1000 毫秒触发一次，保存定时器编号供析构时撤销。
    keepalive_timer_id = tfd->set_timer(1000, true, [this](int)
    {
        timespec now;
        // 采样本次实际运行时间，以识别事件循环恢复后的连续补触发。
        clock_gettime(CLOCK_MONOTONIC, &now);
        // 同一轮唤醒的密集补触发不再扣减连接的剩余时间。
        if (keepalive_catch_up(now))
        {
            return;
        }
        // 暂存超时连接的编号，遍历结束后再执行可能改动连接表的停止操作。
        std::vector<uint64_t> clients_to_stop;
        // 探测请求同样延后发送，避免发送失败的回调干扰扫描。
        std::vector<osd_op_t*> ops_to_send;
        auto cl_it = clients.begin();
        // 每轮只检查一个连接，各连接独立维护空闲和探测倒计时。
        while (cl_it != clients.end())
        {
            auto cl = cl_it->second;
            cl_it++;
            // 任一方向有 OSD 身份且 TCP 或 RDMA 已就绪，才参与保活。
            if (!cl->osd_num && !cl->in_osd_num || cl->peer_state != PEER_CONNECTED && cl->peer_state != PEER_RDMA)
            {
                // Do not run keepalive on regular clients
                continue;
            }
            // 已有探测等待响应时优先计算超时，不在本轮再发一份。
            if (cl->ping_time_remaining > 0)
            {
                // 每次有效触发只扣一个节拍，接收数据也能清除此计数。
                cl->ping_time_remaining--;
                // 本轮耗尽等待预算，标记这条连接待断开。
                if (!cl->ping_time_remaining)
                {
                    // Ping timed out, stop the client
                    fprintf(stderr, "Ping timed out for OSD %ju (client %ju), disconnecting peer\n",
                        cl->in_osd_num ? cl->in_osd_num : cl->osd_num, cl->client_id);
                    // 只保存稳定的连接编号，停止时再查连接表。
                    clients_to_stop.push_back(cl->client_id);
                }
            }
            // 没有待确认的探测时，才推进已启动的空闲倒计时。
            else if (cl->idle_time_remaining > 0)
            {
                // 收到正常消息会重置空闲窗口，持续无流量才会减到零。
                cl->idle_time_remaining--;
                // 空闲窗口刚好用尽时创建探测，仍给对端留出应答时间。
                if (!cl->idle_time_remaining)
                {
                    // Connection is idle for <osd_idle_time>, send ping
                    // 探测与普通请求共用发送队列、应答匹配及取消回调。
                    osd_op_t *op = new osd_op_t();
                    // 标为主动发出的操作，使发送层为它分配请求序号。
                    op->op_type = OSD_OP_OUT;
                    // 固定本次探测的连接，避免重连后误伤同一 OSD 的新连接。
                    op->client_id = cl->client_id;
                    // 只发送 PING 请求头，OSD 的正常应答返回零。
                    op->req = (osd_any_op_t){
                        .hdr = {
                            .magic = SECONDARY_OSD_OP_MAGIC,
                            .opcode = OSD_OP_PING,
                        },
                    };
                    // 正常应答和断连取消都可能进入此回调。
                    op->callback = [this](osd_op_t *op)
                    {
                        // 回调执行时连接可能已析构，不能沿用扫描时的指针。
                        auto cl_it = clients.find(op->client_id);
                        // 旧编号已失效时只回收探测对象，无须再次停连接。
                        if (cl_it == clients.end())
                        {
                            // client is already dropped
                            delete op;
                            return;
                        }
                        auto cl = cl_it->second;
                        // 释放操作前记住失败连接，零返回值表示探测成功。
                        uint64_t fail_client_id = (op->reply.hdr.retval != 0 ? op->client_id : 0);
                        auto fail_osd_num = cl->in_osd_num ? cl->in_osd_num : cl->osd_num;
                        // 收到结果后结束本次等待，后续保活可重新计算空闲期。
                        cl->ping_time_remaining = 0;
                        // 探测由消息层创建，回调负责释放它。
                        delete op;
                        // 非零结果说明本次探测未按协议成功完成。
                        if (fail_client_id)
                        {
                            fprintf(stderr, "Ping failed for OSD %ju (client %ju), disconnecting peer\n", fail_osd_num, fail_client_id);
                            // 断开原连接，让上层获知对端状态变化。
                            stop_client(fail_client_id);
                        }
                    };
                    // 入队前先启动应答倒计时，避免同步取消回调后再写旧连接。
                    cl->ping_time_remaining = osd_ping_timeout;
                    // 预置下一轮空闲窗口，等待探测期间不会同时扣减它。
                    cl->idle_time_remaining = osd_idle_timeout;
                    // 本次扫描只登记请求，稍后统一交给发送层。
                    ops_to_send.push_back(op);
                }
            }
            else
            {
                // 尚未启动空闲计时的连接先获得完整窗口。
                cl->idle_time_remaining = osd_idle_timeout;
            }
        }
        // 先逐个停掉超时连接，允许其回调更新对等关系。
        for (uint64_t client_id: clients_to_stop)
        {
            // 停止路径会撤销映射，并在引用释放后取消未完成请求。
            stop_client(client_id);
        }
        // 再提交本轮新探测，发送层会重新核对连接是否仍存在。
        for (osd_op_t *op: ops_to_send)
        {
            // 发送时才登记请求序号，实际结果由上面的回调接收。
            outbox_push(op);
        }
    });
}

// 判断本次保活是否属于密集补触发，返回真时调用者跳过整轮扫描。
bool osd_messenger_t::keepalive_catch_up(const timespec & now)
{
    // 把两次单调时钟采样的秒差和纳秒差合并成毫秒。
    int64_t since_ms = (int64_t)(now.tv_sec - keepalive_last.tv_sec)*1000 +
        (now.tv_nsec - keepalive_last.tv_nsec)/1000000;
    // 即使跳过本轮，也让下一次比较以上一次实际回调为基准。
    keepalive_last = now;
    // 相邻回调不足 100 毫秒时不把它算作新的一秒。
    if (since_ms < 100)
    {
        // Catch-up call of the same wakeup
        return true;
    }
    if (since_ms >= 2000 && log_level > 0)
    {
        // The timer period is 1 s, the rest is the stall
        fprintf(stderr, "Event loop was blocked for about %jd ms, keepalive counted it as one tick\n",
            (intmax_t)(since_ms - 1000));
    }
    // 即使间隔跨过多个周期，也只让调用者推进一个节拍。
    return false;
}
// 先停止可能触发收发的连接和事件源，再释放共享传输及加密资源。
osd_messenger_t::~osd_messenger_t()
{
    // 未完成初始化的实例可能还没有注册保活定时器。
    if (keepalive_timer_id >= 0)
    {
        // 撤销捕获当前消息器的周期回调，防止后续访问已释放对象。
        tfd->clear_timer(keepalive_timer_id);
        // 恢复未注册标记，避免再把旧编号视为有效定时器。
        keepalive_timer_id = -1;
    }
    // 停止及取消回调可能改变连接表，每次重新取当前首项。
    while (clients.size() > 0)
    {
        // 析构传入强制删除标志，即使事件循环仍持有引用也完成清理。
        stop_client(clients.begin()->first, true);
    }
    // 连接清理后停止承接异步套接字请求的工作线程。
    destroy_iothreads();
#ifdef WITH_RDMA
    // 逐个卸下设备完成通道，避免留有捕获上下文指针的回调。
    for (auto rdma_context: rdma_contexts)
    {
        // 在销毁设备上下文之前先解除其文件描述符监听。
        tfd->set_fd_handler(rdma_context->channel->fd, false, NULL);
        // 释放该设备持有的 RDMA 资源。
        delete rdma_context;
    }
    // 移除已销毁上下文的指针，结束设备列表的生命周期。
    rdma_contexts.clear();
#endif
#ifdef WITH_RDMACM
    // 只有成功建立 CM 通道才需要撤销监听并销毁它。
    if (rdmacm_evch)
    {
        // 先禁止新的 CM 通知进入消息器。
        tfd->set_fd_handler(rdmacm_evch->fd, false, NULL);
        // 归还连接管理器分配的事件通道。
        rdma_destroy_event_channel(rdmacm_evch);
        rdmacm_evch = NULL;
    }
#endif
    // 连接停止时可能归还了写入加密上下文，逐个销毁池中剩余对象。
    for (auto encrypt_ctx: encrypt_xts_pool)
    {
        // 经加密实现提供的释放接口销毁不透明的 XTS 写上下文。
        destroy_aes_xts_encrypt(encrypt_ctx);
    }
    // 读路径的 XTS 解密上下文单独缓存，也要全部回收。
    for (auto decrypt_ctx: decrypt_xts_pool)
    {
        // 释放已有读请求归还的解密状态。
        destroy_aes_xts_decrypt(decrypt_ctx);
    }
    // 最后释放传输加密上下文池和共享握手环境。
    destroy_tls();
}

// 将协议校验配置转换为协商使用的数值，缺省策略由调用处指定。
int osd_messenger_t::parse_proto_checksums(const json11::Json & val, int default_value)
{
    // 显式模式只接受约定的字符串名称。
    if (val.is_string())
    {
        const auto & str = val.string_value();
        // 完整校验将协议头也纳入摘要。
        if (str == "full")
            return MSGR_CSUM_FULL;
        // 负载模式只给有数据的消息附加校验值。
        else if (str == "payload")
            return MSGR_CSUM_PAYLOAD;
        // 请求使用 GCM 认证，连接协商时还要核实传输加密已启用。
        else if (str == "gcm")
            return MSGR_CSUM_GCM;
        // 显式关闭时返回零，即使调用者提供了非零默认值。
        else if (str == "none")
            return 0;
        // 空字符串保留当前配置项自己的默认策略。
        else if (str == "")
            return default_value;
    }
    // 缺项或 JSON 空值也采用调用方传入的默认值。
    else if (val.is_null())
        return default_value;
    // 未知名称和其他类型都作为配置错误上报。
    fatal_error(EINVAL, "proto_checksums should be \"full\", \"payload\", \"gcm\", \"none\""
        ", \"\" or null (default), but it is: "+val.dump());
    // 宿主错误钩子若允许返回，仍提供可确定的解析结果。
    return default_value;
}

// 刷新可动态调整的收发参数，仅在首次配置时确定传输方式和网络范围。
void osd_messenger_t::parse_config(const json11::Json & config, bool init)
{
    // 按上下文个数设置密码对象回收池的保留门槛。
    this->max_cipher_pool_size = config["max_cipher_pool_size"].uint64_value();
    // 缺项和零值都恢复默认的 256 个上下文。
    if (!this->max_cipher_pool_size)
        this->max_cipher_pool_size = 256;
    // TCP 接收暂存区以字节计，新连接按此大小分配内存。
    this->receive_buffer_size = (uint32_t)config["tcp_header_buffer_size"].uint64_value();
    // 转换后为零或超过 1 GiB 时回退到 64 KiB。
    if (!this->receive_buffer_size || this->receive_buffer_size > 1024*1024*1024)
        this->receive_buffer_size = 65536;
    // 缺项采用默认字节门槛，负值禁用零拷贝，零值跳过平均段长限制。
    this->min_zerocopy_send_size = config["min_zerocopy_send_size"].is_null()
        ? DEFAULT_MIN_ZEROCOPY_SEND_SIZE
        : (int)config["min_zerocopy_send_size"].int64_value();
    // 所有候选地址均失败后，按秒限制下一轮建连频率。
    this->peer_connect_interval = config["peer_connect_interval"].uint64_value();
    // 零值采用五秒间隔，避免整轮失败后立即重复拨号。
    if (!this->peer_connect_interval)
        this->peer_connect_interval = 5;
    // 设置一次连接尝试的等待秒数，TCP 在收到连接结果时撤销计时。
    this->peer_connect_timeout = config["peer_connect_timeout"].uint64_value();
    // 未指定或填零时单次连接仍有五秒超时。
    if (!this->peer_connect_timeout)
        this->peer_connect_timeout = 5;
    // 以一秒保活节拍计算多久未收到消息才主动探测。
    this->osd_idle_timeout = config["osd_idle_timeout"].uint64_value();
    // 默认连续空闲五个有效节拍后发起探测。
    if (!this->osd_idle_timeout)
        this->osd_idle_timeout = 5;
    // 单独设置发出探测后允许等待对端活动的秒数。
    this->osd_ping_timeout = config["osd_ping_timeout"].uint64_value();
    // 零值恢复五个节拍的应答预算。
    if (!this->osd_ping_timeout)
        this->osd_ping_timeout = 5;
    this->log_level = config["log_level"].uint64_value();
    // 开启后大负载也经接收暂存区，跳过直接构造目标散布缓冲的路径。
    this->rxbounce = json_is_true(config["rxbounce"]);
    // All other parameters are only set on init
    // 热更新到此为止，已有连接的握手环境和网络选择不在这里重建。
    if (!init)
        return;
#ifdef WITH_RDMA
    // 只有显式提供开关才覆盖支持 RDMA 的构建所用默认值。
    if (!config["use_rdma"].is_null())
    {
        // RDMA is on by default in RDMA-enabled builds
        // 这里先取 JSON 布尔值，再据此决定是否初始化普通 RDMA。
        this->use_rdma = json_is_true(config["use_rdma"].bool_value());
    }
#ifdef WITH_RDMACM
    // Use RDMA CM? (required for iWARP and may be useful for IB)
    // FIXME: Only parse during start
    // 连接管理器模式使用独立事件通道和对端公布的 CM 端口。
    this->use_rdmacm = json_is_true(config["use_rdmacm"]);
    // 仅 CM 模式允许禁止 TCP，包括禁止 CM 失败后的回退。
    this->disable_tcp = this->use_rdmacm && json_is_true(config["disable_tcp"]);
#endif
    // 可按设备名限制普通 RDMA 的设备枚举。
    this->rdma_device = config["rdma_device"].string_value();
    // 读取网卡物理端口号，和对端服务监听端口分开使用。
    this->rdma_port_num = (uint8_t)config["rdma_port_num"].uint64_value();
    // 未指定 GID 索引时保留自动选择所用的负值。
    if (!config["rdma_gid_index"].is_null())
        // 指定索引时按八位值传给设备上下文创建路径。
        this->rdma_gid_index = (uint8_t)config["rdma_gid_index"].uint64_value();
    // 配置 RDMA 路径的流量类别。
    this->rdma_traffic_class = (uint8_t)config["rdma_traffic_class"].uint64_value();
    // 设置设备寻址所需的服务等级。
    this->rdma_sl = (uint8_t)config["rdma_sl"].uint64_value();
    // 决定新建路径是否设置流标签。
    this->rdma_set_flow_label = json_is_true(config["rdma_set_flow_label"]);
    // 将配置的路径 MTU 交给 RDMA 设备初始化逻辑。
    this->rdma_mtu = (uint32_t)config["rdma_mtu"].uint64_value();
    // 限定一次工作请求允许引用的散布段数。
    this->rdma_max_sge = config["rdma_max_sge"].uint64_value();
    // 零值采用 128 段，实际可用数量还受设备能力限制。
    if (!this->rdma_max_sge)
        this->rdma_max_sge = 128;
    // 设定每条 RDMA 连接允许并行投递的发送请求数。
    this->rdma_max_send = config["rdma_max_send"].uint64_value();
    // 未配置发送深度时使用八个位置。
    if (!this->rdma_max_send)
        this->rdma_max_send = 8;
    // 接收深度决定初始化时预投递多少个接收缓冲。
    this->rdma_max_recv = config["rdma_max_recv"].uint64_value();
    // 默认给每条连接准备十六个接收位置。
    if (!this->rdma_max_recv)
        this->rdma_max_recv = 16;
    // 单条 RDMA 消息的字节上限还会参与两端协商。
    this->rdma_max_msg = config["rdma_max_msg"].uint64_value();
    // 为零或超过 128 MiB 时使用 129 KiB 的默认消息容量。
    if (!this->rdma_max_msg || this->rdma_max_msg > 128*1024*1024)
        this->rdma_max_msg = 129*1024;
#endif
    // 本机编号为零表示普通客户端，只读取客户端身份及 OSD 信任根。
    if (!osd_num)
    {
        // 用客户端证书向目标 OSD 表明本端身份。
        client_cert = config["cert"].string_value();
        // 配套私钥由共享握手环境加载。
        client_key = config["pkey"].string_value();
        // 客户端使用 OSD 信任根核验服务端身份。
        osd_ca = config["osd_ca"].string_value();
    }
    else
    {
        // OSD 主动和被动建连共用自身的服务证书。
        client_cert = config["osd_cert"].string_value();
        // 从 OSD 专用配置取得与证书对应的私钥。
        client_key = config["osd_pkey"].string_value();
        // 节点间连接需要能验证其他 OSD 的证书。
        osd_ca = config["osd_ca"].string_value();
        // 接受普通客户端时另用客户端信任根。
        client_ca = config["client_ca"].string_value();
        // 管理身份可使用单独提供的信任根。
        admin_ca = config["admin_ca"].string_value();
    }
    // 默认向对端提出负载校验，最终模式由两端能力共同决定。
    this->use_proto_checksums = parse_proto_checksums(config["proto_checksums"], MSGR_CSUM_PAYLOAD);
    // 配有本端证书时默认至少要求负载校验，否则默认下限为零。
    this->force_proto_checksums = parse_proto_checksums(config["force_proto_checksums"], client_cert != "" ? MSGR_CSUM_PAYLOAD : 0);
    // 客户端和 OSD 的网络线程数分别配置，避免共享同一并发设置。
    if (!osd_num)
        // 普通客户端按客户端线程数建立收发工作环。
        this->iothread_count = (uint32_t)config["client_iothread_count"].uint64_value();
    else
        // 有本机编号时使用 OSD 专属的工作线程数。
        this->iothread_count = (uint32_t)config["osd_iothread_count"].uint64_value();
    // 显式布尔真、非零数值或没有事件环都会选用同步套接字收发。
    this->use_sync_send_recv = config["use_sync_send_recv"].bool_value() ||
        config["use_sync_send_recv"].uint64_value() || !ringloop;
    // OSD public & cluster networks
    // 重新构造公共网络列表，兼容单个网段和网段数组。
    this->osd_networks.clear();
    // 单字符串直接作为一个网段，避免按数组读取时丢失。
    if (config["osd_network"].is_string())
        this->osd_networks.push_back(config["osd_network"].string_value());
    else
        // 数组中的公共网段按配置顺序保留。
        for (auto v: config["osd_network"].array_items())
            this->osd_networks.push_back(v.string_value());
    // 集群内部通信使用另一份独立的地址范围。
    this->osd_cluster_networks.clear();
    // 单个集群网段也统一放入列表供后续匹配。
    if (config["osd_cluster_network"].is_string())
        this->osd_cluster_networks.push_back(config["osd_cluster_network"].string_value());
    else
        // 多个集群网段逐项收集，不在这里做地址解析。
        for (auto v: config["osd_cluster_network"].array_items())
            this->osd_cluster_networks.push_back(v.string_value());
    // 配有集群网时，从公共网列表剔除文字完全相同的条目。
    if (this->osd_cluster_networks.size())
        // 每个集群网段都要与所有公共网段比较。
        for (auto & net: this->osd_cluster_networks)
            // 倒序删除，防止后面的条目左移后被跳过。
            for (int i = this->osd_networks.size()-1; i >= 0; i--)
                // 此处按字符串判重，不计算不同 CIDR 之间的包含关系。
                if (this->osd_networks[i] == net)
                    // 仅移除当前公共网条目，集群网列表保持完整。
                    this->osd_networks.erase(this->osd_networks.begin()+i, this->osd_networks.begin()+i+1);
    // 两组已解析的掩码都要与本次网段配置重新对应。
    this->osd_network_masks.clear();
    this->osd_cluster_network_masks.clear();
    addr_mask_t mask;
    // 将公共网字符串逐个转换为可直接匹配套接字地址的掩码。
    for (auto & netstr: this->osd_networks)
    {
        // 只把成功解析的地址族、网络地址和前缀加入候选范围。
        if (cidr_parse(netstr, &mask))
            this->osd_network_masks.push_back(mask);
        else
            // 公共网配置非法时向宿主报告具体的网段字符串。
            fatal_error(EINVAL, "Invalid IP address mask: "+netstr);
    }
    // 集群网的掩码供 OSD 选择对端地址和 RDMA 设备。
    for (auto & netstr: this->osd_cluster_networks)
    {
        // 有效集群网段才参与后续地址匹配。
        if (cidr_parse(netstr, &mask))
            this->osd_cluster_network_masks.push_back(mask);
        else
            // 无法解析的集群网段同样按配置错误上报。
            fatal_error(EINVAL, "Invalid IP address mask: "+netstr);
    }
    // 在公共网回退之前合并两组网络，供 OSD 枚举本机监听地址。
    this->all_osd_networks.clear();
    // 先保留去重后的公共网名称，便于对应监听地址选择结果。
    this->all_osd_networks.insert(this->all_osd_networks.end(), this->osd_networks.begin(), this->osd_networks.end());
    // 再附加全部集群网，使内部通信地址也能被监听。
    this->all_osd_networks.insert(this->all_osd_networks.end(), this->osd_cluster_networks.begin(), this->osd_cluster_networks.end());
    // 用同样的分组次序重建供接口地址筛选的掩码集合。
    this->all_osd_network_masks.clear();
    // 将公共网的有效掩码纳入本机地址枚举范围。
    this->all_osd_network_masks.insert(this->all_osd_network_masks.end(), this->osd_network_masks.begin(), this->osd_network_masks.end());
    // 同时允许本机匹配集群网的接口参与监听。
    this->all_osd_network_masks.insert(this->all_osd_network_masks.end(), this->osd_cluster_network_masks.begin(), this->osd_cluster_network_masks.end());
    // 只配置集群网或公共网全部重复时，客户端仍可使用这些网段。
    if (!this->osd_networks.size())
    {
        // 将集群网名称作为公共网络的回退配置。
        this->osd_networks = this->osd_cluster_networks;
        // 同步替换实际参与客户端选址的掩码。
        this->osd_network_masks = this->osd_cluster_network_masks;
    }
}

// 根据目标 OSD 最新公布的地址更新待连记录，并尝试启动一次连接。
void osd_messenger_t::connect_peer(osd_num_t peer_osd, json11::Json peer_state)
{
    // 比较原始地址列表，避免拿筛选后的子集与公告反复比较。
    if (wanted_peers[peer_osd].raw_address_list != peer_state["addresses"])
    {
        // 保存本次公告快照，供后续状态更新识别地址变化。
        wanted_peers[peer_osd].raw_address_list = peer_state["addresses"];
        // We are an OSD -> try to select a cluster address
        // We are a client -> try to select a public address
        // OSD only has 1 address -> don't try anything, it's pointless
        // FIXME: Maybe support optional fallback from cluster to public network?
        // 本端是 OSD 时按集群网筛选，普通客户端按公共网筛选。
        auto & match_masks = (this->osd_num ? osd_cluster_network_masks : osd_network_masks);
        // 只有存在多个地址且配置了匹配范围时才有必要筛选。
        if (peer_state["addresses"].array_items().size() > 1 && match_masks.size())
        {
            json11::Json::array address_list;
            // 按公告顺序检查每个候选，使后续地址轮换保持原有次序。
            for (auto json_addr: peer_state["addresses"].array_items())
            {
                struct sockaddr_storage addr;
                // 匹配网段只需要 IP，服务端口在实际拨号时再填入。
                auto ok = string_to_addr(json_addr.string_value(), false, 0, &addr);
                // 无法转换为套接字地址的项不加入本轮匹配结果。
                if (ok)
                {
                    // 每个候选独立判定，不能沿用上一个地址的匹配结论。
                    bool matches = false;
                    // 任意一个本端目标网段覆盖该地址即可入选。
                    for (auto & mask: match_masks)
                    {
                        // 同时按地址族和网络前缀比对候选 IP。
                        if (cidr_sockaddr_match(addr, mask))
                        {
                            matches = true;
                            // 已命中一个网段，停止扫描以免重复加入同一候选。
                            break;
                        }
                    }
                    // 仅保留符合本端网络选择的原始地址项。
                    if (matches)
                        address_list.push_back(json_addr);
                }
            }
            // 没有任何匹配时退回全部公告地址，仍允许尝试建连。
            if (!address_list.size())
                address_list = peer_state["addresses"].array_items();
            // 将本轮筛选结果交给按下标轮换的连接调度器。
            wanted_peers[peer_osd].address_list = address_list;
        }
        else
            // 单地址或未配置掩码时直接沿用对端公告。
            wanted_peers[peer_osd].address_list = peer_state["addresses"];
        // 首次填入地址也会置位，下次失败将从新列表首项重新尝试。
        wanted_peers[peer_osd].address_changed = true;
    }
#ifdef WITH_RDMACM
    // 地址没变也刷新 CM 监听端口，零值表示本次没有可用的 CM 端口。
    wanted_peers[peer_osd].rdmacm_port = (int)peer_state["rdmacm_port"].int64_value();
#endif
    // TCP 端口独立更新，供普通连接或 CM 失败回退使用。
    wanted_peers[peer_osd].port = (int)peer_state["port"].int64_value();
    // 是否立即拨号还取决于已有连接、在途尝试和重试间隔。
    try_connect_peer(peer_osd);
}

// 为指定 OSD 选择当前候选地址，同一待连记录一次只推进一个尝试。
void osd_messenger_t::try_connect_peer(osd_num_t peer_osd)
{
    // 定时器再次进入时，原来的待连记录可能已被成功路径删除。
    auto wp_it = wanted_peers.find(peer_osd);
    // 已无需求、已有尝试在途或距整轮失败还不到规定秒数时先返回。
    if (wp_it == wanted_peers.end() || wp_it->second.connecting ||
        (time(NULL) - wp_it->second.last_connect_attempt) < peer_connect_interval)
    {
        return;
    }
    // 如果其他路径已发布可用连接，就不再重复拨号。
    if (osd_peers.find(peer_osd) != osd_peers.end())
    {
        // 清除已经满足的连接需求，使后续重试定时器自然失效。
        wanted_peers.erase(peer_osd);
        return;
    }
    auto & wp = wp_it->second;
    // 列表为空或当前下标已超出新列表时，本次不发起连接。
    if (wp.address_index >= wp.address_list.array_items().size())
    {
        return;
    }
    // 固定本次尝试使用的地址，以便失败时仍能识别原目标。
    wp.cur_addr = wp.address_list[wp.address_index].string_value();
    // 保存当前 TCP 端口，CM 异步失败后也按这个端口回退。
    wp.cur_port = wp.port;
    // 先占用建连状态，后面的函数可能同步失败并重新进入调度。
    wp.connecting = true;
#ifdef WITH_RDMACM
    // 本端启用 CM 且对端公布了端口才使用 CM 建连。
    if (use_rdmacm && wp.rdmacm_port)
        // 一并交出 TCP 回退端口，后续由 CM 事件推进连接。
        rdmacm_try_connect_peer(peer_osd, wp.cur_addr.c_str(), wp.rdmacm_port, wp.cur_port);
    else
#endif
        // 没有选中 CM 时尝试普通 TCP，禁用策略在其入口检查。
        try_connect_peer_tcp(peer_osd, wp.cur_addr.c_str(), wp.cur_port);
}

// 对当前候选启动非阻塞 TCP 连接，后续由套接字事件或超时回调收尾。
void osd_messenger_t::try_connect_peer_tcp(osd_num_t peer_osd, const char *peer_host, int peer_port)
{
    // 本机操作应走本地路径，不能给自己的 OSD 编号建立对等连接。
    assert(peer_osd != this->osd_num);
#ifdef WITH_RDMACM
    // CM 专用配置禁止直接拨号和失败回退两种 TCP 入口。
    if (disable_tcp)
    {
        // 未创建连接对象，用零编号向统一重试路径报告配置不允许。
        on_connect_peer(peer_osd, -EINVAL, 0);
        return;
    }
#endif
    struct sockaddr_storage addr;
    // 把候选 IP 和服务端口组合成对应地址族的套接字地址。
    if (!string_to_addr(peer_host, 0, peer_port, &addr))
    {
        // 候选无法解析时不申请套接字，交给地址轮换逻辑。
        on_connect_peer(peer_osd, -EINVAL, 0);
        return;
    }
    // 依据解析出的 IPv4 或 IPv6 地址族创建流式套接字。
    int peer_fd = socket(addr.ss_family, SOCK_STREAM, 0);
    // 创建失败时尚无描述符和连接索引需要回收。
    if (peer_fd < 0)
    {
        // 将系统错误转成连接调度器使用的负错误码。
        on_connect_peer(peer_osd, -errno, 0);
        return;
    }
    // 在拨号前开启非阻塞模式，避免连接等待占住整个事件循环。
    fcntl(peer_fd, F_SETFL, fcntl(peer_fd, F_GETFL, 0) | O_NONBLOCK);
    // 启动内核连接尝试，立即成功也走后续统一的事件确认路径。
    int r = connect(peer_fd, (sockaddr*)&addr, sizeof(addr));
    // EINPROGRESS 仍在等待结果，其他负返回才属于立即失败。
    if (r < 0 && errno != EINPROGRESS)
    {
        // 此时描述符尚未交给连接对象，必须在本地关闭。
        close(peer_fd);
        // 结束本次尝试，让调度器决定换地址还是延迟重试。
        on_connect_peer(peer_osd, -errno, 0);
        return;
    }
    // 分配独立于文件描述符的连接编号，供异步回调辨认本次连接。
    const uint64_t client_id = next_client_id++;
    // 为待连接套接字建立后续收发与握手共用的状态对象。
    osd_client_t *cl = new osd_client_t();
    if (log_level > 0)
    {
        fprintf(stderr, "Connecting to OSD %ju at %s:%d (client %ju, FD %d)\n", peer_osd, peer_host, peer_port, client_id, peer_fd);
    }
    // 将异步操作和定时器使用的编号写入连接对象。
    cl->client_id = client_id;
    // 保存实际目标地址，协议升级时据此选择 RDMA 网络。
    cl->peer_addr = addr;
    // 保存本次拨号的服务端口，后续公告变化不会改写它。
    cl->peer_port = peer_port;
    // 从此由连接停止路径负责注销并关闭这个描述符。
    cl->peer_fd = peer_fd;
    // 尚未确认内核连接结果，暂不进入普通收发和保活扫描。
    cl->peer_state = PEER_CONNECTING;
    // 注册超时之前用负编号表示没有可撤销的计时器。
    cl->connect_timeout_id = -1;
    // 记住期望的 OSD 编号，稍后与对端配置应答核对。
    cl->osd_num = peer_osd;
    // 为该连接分配接收头部及暂存负载的字节缓冲。
    cl->in_buf = (uint8_t*)malloc_or_die(receive_buffer_size);
    // 先按连接编号登记，使超时和操作回调能够找到对象。
    clients[client_id] = cl;
    // 再按描述符登记，供内核就绪通知反查连接。
    clients_by_fd[peer_fd] = cl;
    // 建连阶段必须监听可写事件，完成后再换成常规收发回调。
    tfd->set_fd_handler(peer_fd, true, [this](int peer_fd, int epoll_events)
    {
        // Kernel sometimes reports EPOLLRDHUP before connect() actually succeeds
        // and it means absolutely nothing, it's just an erroneous event
        // EPOLLOUT, on the other hand, ALWAYS means a completed connection attempt
        // 仅可写或错误通知触发结果检查，单独的半关闭通知不作结论。
        if (epoll_events & (EPOLLOUT|EPOLLERR))
        {
            // 读取 SO_ERROR 才能区分真正连通和异步失败。
            handle_connect_epoll(peer_fd);
        }
    });
    // 只为正的等待预算注册一次性连接超时。
    if (peer_connect_timeout > 0)
    {
        // 秒数换算为毫秒，按连接编号定位本次尝试。
        cl->connect_timeout_id = tfd->set_timer(1000*peer_connect_timeout, false, [this, client_id](int timer_id)
        {
            // 停止可能销毁连接，先取出重试所需的目标 OSD 编号。
            osd_num_t peer_osd = clients.at(client_id)->osd_num;
            // 关闭未完成拨号的套接字并撤销它的事件监听。
            stop_client(client_id);
            // 将超时归为连接中断，交给统一的地址重试逻辑。
            on_connect_peer(peer_osd, -EPIPE, 0);
            return;
        });
    }
}

// 读取非阻塞拨号结果，成功后安装收发回调并启动对端身份检查。
void osd_messenger_t::handle_connect_epoll(int peer_fd)
{
    // 通过建连时登记的描述符索引定位等待确认的对象。
    auto cl = clients_by_fd.at(peer_fd);
    // 连接事件已经到达，无论成败都不再等待拨号超时。
    if (cl->connect_timeout_id >= 0)
    {
        // 撤销一次性计时器，避免后续握手期间误触发连接超时。
        tfd->clear_timer(cl->connect_timeout_id);
        // 清掉编号，使停止路径不会再次撤销同一个计时器。
        cl->connect_timeout_id = -1;
    }
    // 失败路径可能释放连接，先保存后续重试需要的目标编号。
    osd_num_t peer_osd = cl->osd_num;
    int result = 0;
    socklen_t result_len = sizeof(result);
    // 从套接字读取待决连接错误，事件可写本身不足以确认成功。
    if (getsockopt(peer_fd, SOL_SOCKET, SO_ERROR, &result, &result_len) < 0)
    {
        // 查询本身失败时也按连接失败处理，使用此次系统调用的错误码。
        result = errno;
    }
    // 内核连接错误和读取结果失败都在这里结束本次尝试。
    if (result != 0)
    {
        // 仍处于建连态，停止时不按已建立对等关系触发重新对等。
        stop_client(cl->client_id);
        // 把正的套接字错误转成调度器约定的负值。
        on_connect_peer(peer_osd, -result, 0);
        return;
    }
    int one = 1;
    // 禁用 Nagle 合并，减少配置请求等小消息等待后续数据的时间。
    setsockopt(peer_fd, SOL_TCP, TCP_NODELAY, &one, sizeof(one));
    // 允许 TCP 收发，此时还不能从 osd_peers 取得业务连接。
    cl->peer_state = PEER_CONNECTED;
    // EPOLLOUT is only required without io_uring, to continue partially sent messages
    // 用常规收发处理器替换拨号处理器，同步模式额外监听可写恢复。
    tfd->set_fd_handler(peer_fd, use_sync_send_recv, [this](int peer_fd, int epoll_events)
    {
        // 后续读、写和半关闭事件统一交给连接调度入口。
        handle_peer_epoll(peer_fd, epoll_events);
    });
    // Check OSD number
    // 启动握手可能同步触发发送失败，先保存可安全重查的编号。
    uint64_t client_id = cl->client_id;
    // 未启用加密可直接通过，启用时这里仅启动握手及其首批输出。
    if (!init_tls_client(cl))
    {
        // 无法启动握手发送时终止当前连接。
        stop_client(client_id);
        // 尚未登记可用对端，以连接中断通知重试路径。
        on_connect_peer(peer_osd, -EPIPE, 0);
        return;
    }
    // 排入配置查询，发送层会在仍有握手状态时优先推进握手。
    check_peer_config(cl);
}

// 将已连接套接字的就绪事件转换为读队列任务、续发动作或断连。
void osd_messenger_t::handle_peer_epoll(int peer_fd, int epoll_events)
{
    // 内核提供描述符，先还原其所属的连接状态。
    auto cl = clients_by_fd.at(peer_fd);
    // read_requests() below may stop and delete the client, so remember its id
    // 保存不会随描述符复用而改变含义的连接编号。
    uint64_t client_id = cl->client_id;
    // 对端关闭写方向时优先终止连接，同批可读和可写事件不再处理。
    if (epoll_events & EPOLLRDHUP)
    {
        // Stop client
        if (log_level > 0)
        {
            fprintf(stderr, "[OSD %ju] client %ju disconnected\n", this->osd_num, client_id);
        }
        // 撤销监听并启动在途操作的断连收尾。
        stop_client(client_id);
        return;
    }
    // 可读通知只说明有接收机会，完整消息由后续读取路径拼装。
    if (epoll_events & EPOLLIN)
    {
        // Mark client as ready (i.e. some data is available)
        // 累计读就绪次数，让在途读取结束后仍能看到后续通知。
        cl->read_ready++;
        // 只在从零变为一时入队，防止同一连接重复提交并行读取。
        if (cl->read_ready == 1)
        {
            // 队列保留编号，消费时重新检查连接状态和在途读取。
            read_ready_clients.push_back(client_id);
            // 有事件环时让宿主在统一的收发阶段处理就绪队列。
            if (ringloop)
                // 唤醒环上的消费者，当前回调不直接解析消息。
                ringloop->wakeup();
            else
                // 无环客户端立即收取数据，期间可能停止并删除当前连接。
                read_requests();
        }
    }
    // 同步发送曾因套接字写满暂停时，等待这里恢复。
    if (epoll_events & EPOLLOUT)
    {
        // The socket became writable again - continue the interrupted use_sync_send_recv
        // read_requests() above may have stopped the client, so look it up again
        // 使用之前保存的编号重查，不能再解引用读事件前的对象。
        auto cl_it = clients.find(client_id);
        // 读路径已经销毁连接时，本次可写通知也随之失效。
        if (cl_it == clients.end())
        {
            return;
        }
        // 后续续发只使用重新查到的连接。
        cl = cl_it->second;
        // 解除同步发送因 EAGAIN 等原因留下的不可写标志。
        cl->write_ready = true;
        // send_list is only left non-empty when we're waiting for EPOLLOUT
        // 只有还有未发完的套接字段且数据路径未切到 RDMA 才续发。
        if (cl->send_list.size() && cl->peer_state != PEER_RDMA)
        {
            // 从保留的发送向量继续，避免重新生成已发送的前缀。
            try_send(cl);
        }
    }
}

// 汇合连接尝试结果，失败时轮换候选或延期，成功时通知上层恢复工作。
void osd_messenger_t::on_connect_peer(osd_num_t peer_osd, int errcode, uint64_t client_id)
{
    // 本次完成必须对应一条仍由调度器持有的待连记录。
    auto & wp = wanted_peers.at(peer_osd);
    // 先释放在途标志，使下方立即重试能够通过入口检查。
    wp.connecting = false;
    // 负错误码表示本次未建立可用对等关系。
    if (errcode < 0)
    {
        fprintf(stderr, "Failed to connect to peer OSD %ju address %s port %d: %s\n", peer_osd, wp.cur_addr.c_str(), wp.cur_port, strerror(-errcode));
        // 地址列表更新后优先从头重试，首次装入列表也会进入此分支。
        if (wp.address_changed)
        {
            // 消费一次变更标志，下一次失败才能继续轮换地址。
            wp.address_changed = false;
            // 从新列表首项开始，即使它与刚失败的地址相同。
            wp.address_index = 0;
            // 重新通过统一入口核对连接需求和重试间隔。
            try_connect_peer(peer_osd);
        }
        // 列表没有变动且后面仍有候选时，不必等待整轮重试定时器。
        else if (wp.address_index < wp.address_list.array_items().size()-1)
        {
            // Try other addresses
            // 前移到尚未尝试的下一项。
            wp.address_index++;
            // 使用新下标立即尝试同一 OSD 的另一个地址。
            try_connect_peer(peer_osd);
        }
        else
        {
            // Retry again in <peer_connect_interval> seconds
            // 仅在整轮耗尽时记录墙钟秒数，限制后续重复拨号。
            wp.last_connect_attempt = time(NULL);
            // 下一轮再从首个候选开始。
            wp.address_index = 0;
            // 按配置秒数转换成毫秒，安排一次延迟重试。
            tfd->set_timer(1000*peer_connect_interval, false, [this, peer_osd](int)
            {
                // 定时器只捕获 OSD 编号，触发时重新查询最新待连状态。
                try_connect_peer(peer_osd);
            });
        }
        // 失败路径保留连接需求，不发送成功通知。
        return;
    }
    if (log_level > 0)
    {
        fprintf(stderr, "[OSD %ju] Connected with peer OSD %ju (client %ju)\n", osd_num, peer_osd, client_id);
    }
    // 可用连接已由配置回调发布，先删除待连记录再允许上层重入。
    wanted_peers.erase(peer_osd);
    // 客户端据此续发等待中的请求，OSD 据此重新评估相关 PG。
    repeer_pgs(peer_osd);
}

// 用配置请求核实目标 OSD 的身份和协议能力，通过后才向业务层发布连接。
void osd_messenger_t::check_peer_config(osd_client_t *cl)
{
    // 创建由本次配置查询回调负责释放的独立操作。
    osd_op_t *op = new osd_op_t();
    // 主动查询需要发送层分配序号并登记待匹配应答。
    op->op_type = OSD_OP_OUT;
    // 直接使用待验证连接的编号，此时还没有可查的 OSD 映射。
    op->client_id = cl->client_id;
    // 采用 SHOW_CONFIG 协议头，后面另附协商能力的 JSON。
    op->req = (osd_any_op_t){
        .show_conf = {
            .header = {
                .magic = SECONDARY_OSD_OP_MAGIC,
                .opcode = OSD_OP_SHOW_CONFIG,
            },
        },
    };
    // 汇集本端身份、协议特性以及可选的 RDMA 升级参数。
    json11::Json::object payload;
    // 只有 OSD 主动建连才向接收方声明节点编号。
    if (osd_num)
    {
        // Inform that we're OSD <osd_num>
        // 接收方据此设置入站 OSD 身份，用于保活及断连时解除 PG 锁。
        payload["osd_num"] = osd_num;
    }
    // 告知接收端可检查本连接后续请求编号是否连续。
    auto features = json11::Json::object{ { "check_sequencing", true } };
    // 本端关闭协议校验时不在特性表中提出校验模式。
    if (use_proto_checksums)
    {
        // 发出本端偏好，实际生效值要等对端能力返回。
        features["proto_checksums"] = use_proto_checksums;
    }
    // 即使没有附加传输参数，序号检查特性也会使请求带有负载。
    payload["features"] = features;
#ifdef WITH_RDMA
    // 只有非 CM 路径且已发现设备时才通过配置请求协商 RDMA 升级。
    if (!use_rdmacm && rdma_contexts.size())
    {
        // Choose the right context for the selected network
        // 根据此次连接的实际对端 IP 匹配本机设备上下文。
        msgr_rdma_context_t *selected_ctx = choose_rdma_context(cl);
        // 找不到合适设备时保留 TCP，配置查询仍可继续。
        if (!selected_ctx)
        {
            if (log_level > 0)
                fprintf(stderr, "No RDMA context for OSD %ju connection (client %ju), using only TCP\n", cl->osd_num, cl->client_id);
        }
        else
        {
            // 按发送深度、接收深度、散布段数和消息字节上限准备队列对。
            cl->rdma_conn = msgr_rdma_connection_t::create(selected_ctx, rdma_max_send, rdma_max_recv, rdma_max_sge, rdma_max_msg);
            // 只有本端资源创建成功才邀请对端建立 RDMA 数据通道。
            if (cl->rdma_conn)
            {
                // 发送本端队列对地址，让对端能够连接回来。
                payload["connect_rdma"] = cl->rdma_conn->addr.to_string();
                // 公告本端可接收的单条消息字节上限。
                payload["rdma_max_msg"] = cl->rdma_conn->max_msg;
            }
        }
    }
#endif
    // 有协商字段时为配置请求构造独立的消息体。
    if (payload.size())
    {
        // 序列化后按实际字节数填写协议长度。
        std::string payload_str = json11::Json(payload).dump();
        // 请求长度不含字符串结尾的零字节。
        op->req.show_conf.json_len = payload_str.size();
        // 负载需要跨越异步发送，不能直接引用局部字符串。
        op->buf = malloc_or_die(payload_str.size());
        // 把操作持有的缓冲作为一个发送段交给消息编码器。
        op->iov.push_back(op->buf, payload_str.size());
        // 复制恰好与请求头声明长度一致的 JSON 字节。
        memcpy(op->buf, payload_str.c_str(), payload_str.size());
    }
    // 按值捕获本次连接编号和目标 OSD，断连取消后仍能报告原尝试结果。
    op->callback = [this, client_id = cl->client_id, peer_osd = cl->osd_num](osd_op_t *op)
    {
        // 收到应答或取消回调时，先重新确认连接对象是否存在。
        auto cl_it = clients.find(client_id);
        // 连接已从主表移除，不能再读取它的握手或协议状态。
        if (cl_it == clients.end())
        {
            // 利用捕获的目标编号报告连接中断，重新安排建连。
            on_connect_peer(peer_osd, -EPIPE, 0);
            // 此分支没有后续校验，直接释放查询及其缓冲。
            delete op;
            return;
        }
        // 后续检查使用与原连接编号匹配的当前对象。
        auto cl = cl_it->second;
        std::string json_err;
        json11::Json config;
        // 各项验证共用失败标记，让首个不满足的条件阻止后续协商。
        bool err = false;
        // 成功应答至少包含结尾零字节，零长度或负错误码都无法解析。
        if (op->reply.hdr.retval <= 0)
        {
            // 阻止无有效负载的应答进入 JSON 和版本检查。
            err = true;
            fprintf(stderr, "Failed to get config from OSD %ju (retval=%jd), disconnecting peer\n", cl->osd_num, op->reply.hdr.retval);
        }
        // 启用传输加密时，对端还必须在握手中通过 OSD 身份认证。
        else if (cl->gcm_enabled && !cl->hs_result.peer_is_osd)
        {
            // 认证角色不符时不接受负载里自行声明的 OSD 编号。
            err = true;
            fprintf(stderr, "Client %ju is not authenticated as an OSD, disconnecting peer\n", cl->client_id);
        }
        else
        {
            // 服务端返回的字节数包含末尾零字节，解析前将它排除。
            config = json11::Json::parse(std::string((char*)op->buf, op->reply.hdr.retval-1), json_err);
            // 配置解析失败时不能继续信任其中的身份和能力字段。
            if (json_err != "")
            {
                // 将格式错误汇入统一的断连和重试分支。
                err = true;
                fprintf(stderr, "Failed to get config from OSD %ju: bad JSON: %s, disconnecting peer\n", cl->osd_num, json_err.c_str());
            }
        }
        // 地址公告可能已经过期，必须核对实际响应者正是目标 OSD。
        if (!err && config["osd_num"].uint64_value() != cl->osd_num)
        {
            // 编号不符时禁止把这条连接登记到目标节点名下。
            err = true;
            fprintf(stderr, "Connected to OSD %ju instead of OSD %ju, peer state is outdated, disconnecting peer\n", config["osd_num"].uint64_value(), cl->osd_num);
        }
        // 此处要求协议版本精确相同，不在连接内尝试版本降级。
        if (!err && config["protocol_version"].uint64_value() != OSD_PROTOCOL_VERSION)
        {
            // 不兼容的协议不能进入业务收发阶段。
            err = true;
            fprintf(
                stderr, "OSD %ju protocol version is %ju, but only version %u is supported.\n"
                " If you need to upgrade from 0.5.x please request it via the issue tracker.\n",
                cl->osd_num, config["protocol_version"].uint64_value(), OSD_PROTOCOL_VERSION
            );
        }
        // 基本协议验证通过后，允许宿主进一步检查存储参数和节点能力。
        if (!err && check_config_hook)
        {
            // 钩子返回真表示接受，返回假转换为本次配置验证失败。
            err = !check_config_hook(cl, config);
        }
        // 本端启用校验时才协商实际模式，并在同一分支检查强制下限。
        if (!err && use_proto_checksums)
        {
            // 读取对端公布的模式，缺少该特性时数值为零。
            auto peer_csums = config["features"]["proto_checksums"].uint64_value();
            // 双方都选择 GCM 且这条连接已启用加密时才能依赖其认证。
            if (peer_csums == MSGR_CSUM_GCM && use_proto_checksums == MSGR_CSUM_GCM && cl->gcm_enabled)
                // 将连接后续消息的校验方式定为 GCM。
                cl->proto_csum_status = MSGR_CSUM_GCM;
            // 双方都明确选择完整校验时才把消息头纳入摘要。
            else if (peer_csums == MSGR_CSUM_FULL && use_proto_checksums == MSGR_CSUM_FULL)
                // 收发两侧按完整消息计算和验证摘要。
                cl->proto_csum_status = MSGR_CSUM_FULL;
            // 双方模式均非零但未满足前两种组合时，退到负载校验。
            else if (peer_csums && use_proto_checksums)
                // 没有负载的消息在此模式下不追加摘要。
                cl->proto_csum_status = MSGR_CSUM_PAYLOAD;
            // 用实际协商结果与本端要求比较，对端未声明时也可能低于下限。
            if (cl->proto_csum_status < force_proto_checksums)
            {
                fprintf(stderr, "Error: OSD %ju use_proto_checksums security level is lower than force_proto_checksums\n", cl->osd_num);
                // 不允许以低于配置要求的模式发布这条连接。
                err = true;
            }
        }
        // 任一配置或能力检查失败，都在发布 OSD 映射之前退出。
        if (err)
        {
            // 先关闭未通过验证的连接，避免后续操作复用它。
            stop_client(op->client_id);
            // 对统一重试入口报告配置不合格，继续按候选地址策略处理。
            on_connect_peer(peer_osd, -EINVAL, 0);
            // 当前查询已从应答匹配路径交回，由回调释放。
            delete op;
            return;
        }
#ifdef WITH_RDMA
        // 非 CM 升级需要本端已创建队列对且服务端返回了 RDMA 地址。
        if (!use_rdmacm && cl->rdma_conn && config["rdma_address"].is_string())
        {
            msgr_rdma_address_t addr;
            // 先解析远端队列对地址，格式有效后才尝试将本端队列对接通。
            if (!msgr_rdma_address_t::from_string(config["rdma_address"].string_value().c_str(), &addr) ||
                cl->rdma_conn->connect(&addr) != 0)
            {
                fprintf(
                    stderr, "Failed to connect to OSD %ju (address %s) using RDMA, switching back to TCP\n",
                    cl->osd_num, config["rdma_address"].string_value().c_str()
                );
                // 升级失败只销毁预建的 RDMA 资源，保留已验证的 TCP 通道。
                delete cl->rdma_conn;
                // 清掉失效指针，防止停止连接时再次回收。
                cl->rdma_conn = NULL;
            }
            else
            {
                // 取出服务端能接受的单条 RDMA 消息字节数。
                uint64_t server_max_msg = config["rdma_max_msg"].uint64_value();
                // 对端容量更小时，发送端必须收紧自己的消息上限。
                if (cl->rdma_conn->max_msg > server_max_msg)
                {
                    // 后续分配接收缓冲及分批发送均使用缩小后的容量。
                    cl->rdma_conn->max_msg = server_max_msg;
                }
                if (log_level > 0)
                {
                    fprintf(stderr, "Connected to OSD %ju using RDMA\n", cl->osd_num);
                }
                // 队列对接通后将后续消息调度切到 RDMA。
                cl->peer_state = PEER_RDMA;
                // Add the initial receive request
                // 注册接收内存并预投递接收请求，内部失败通过致命错误入口上报。
                init_recv_rdma(cl);
            }
        }
#endif
        // 在通知上层前发布已验证连接，使被唤醒的请求能立即查到它。
        osd_peers[cl->osd_num] = cl;
        // 以零错误码结束待连状态并触发客户端续发或 PG 重新对等。
        on_connect_peer(cl->osd_num, 0, cl->client_id);
        // 对端配置已消费完毕，释放此次查询对象。
        delete op;
    };
    // 先完成回调注册再投递，连接已失效时发送入口也可能同步取消。
    outbox_push(op);
}

// 排空监听套接字上已到达的 TCP 连接，为每个来端建立独立收发状态。
void osd_messenger_t::accept_connections(int listen_fd)
{
    // Accept new connections
    sockaddr_storage addr;
    // 将地址缓冲容量传给 accept，成功后内核会改写为实际长度。
    socklen_t peer_addr_size = sizeof(addr);
    int peer_fd;
    // 每次成功取出一条连接，直到非阻塞监听队列暂时为空或发生错误。
    while ((peer_fd = accept(listen_fd, (sockaddr*)&addr, &peer_addr_size)) >= 0)
    {
        // 此接入路径要求新套接字不占用描述符零。
        assert(peer_fd != 0);
        // 来端与主动连接共用递增编号，避免旧异步任务命中新套接字。
        const uint64_t client_id = next_client_id++;
        fprintf(stderr, "[OSD %ju] new client %ju (FD %d): connection from %s\n", this->osd_num, client_id, peer_fd,
            addr_to_string(addr).c_str());
        // 新套接字也要单独设为非阻塞，不能让单个客户端阻塞收发循环。
        fcntl(peer_fd, F_SETFL, fcntl(peer_fd, F_GETFL, 0) | O_NONBLOCK);
        int one = 1;
        // 让短应答可以及时发出，不等待更多数据合并。
        setsockopt(peer_fd, SOL_TCP, TCP_NODELAY, &one, sizeof(one));
        // 为新来端创建独立的握手、接收、发送和请求匹配状态。
        auto cl = new osd_client_t();
        // 后续收到的每个操作都用此编号定位应答连接。
        cl->client_id = client_id;
        // 握手可能触发发送，先使连接可通过编号查找。
        clients[cl->client_id] = cl;
        // 为后续就绪事件建立描述符到连接对象的反向索引。
        clients_by_fd[peer_fd] = cl;
        // 标为被动接入，使握手按接收端角色初始化。
        cl->is_incoming = true;
        // 保留来端地址，供后续选取与该网络匹配的 RDMA 上下文。
        cl->peer_addr = addr;
        cl->peer_addr = addr;
        // 把网络字节序的来端端口转为本机整数。
        cl->peer_port = ntohs(((sockaddr_in*)&addr)->sin_port);
        // 连接对象接管已接受的套接字。
        cl->peer_fd = peer_fd;
        // accept 已完成 TCP 建连，来端的 OSD 身份仍待配置请求声明。
        cl->peer_state = PEER_CONNECTED;
        // 按当前字节配置分配该连接独占的接收暂存区。
        cl->in_buf = (uint8_t*)malloc_or_die(receive_buffer_size);
        // 根据传输加密设置启动接收端握手，关闭加密时直接通过。
        if (!init_tls_client(cl))
        {
            // 握手启动未能继续时跳过本次监听注册，继续接受其他连接。
            continue;
        }
        // Add FD to epoll. EPOLLOUT is only required without io_uring
        // 安装正常收发监听，只有同步套接字模式需要等待可写恢复。
        tfd->set_fd_handler(peer_fd, use_sync_send_recv, [this](int peer_fd, int epoll_events)
        {
            // 被动连接和主动连接共用相同的读写及断开调度。
            handle_peer_epoll(peer_fd, epoll_events);
        });
        // Try to accept next connection
        // 下一次接受连接前恢复地址缓冲容量，以容纳不同地址族。
        peer_addr_size = sizeof(addr);
    }
    // EAGAIN 表示当前已接完，其他 accept 错误在这里被视为致命错误。
    if (peer_fd == -1 && errno != EAGAIN)
    {
        fprintf(stderr, "Error: accept: %s (code %d), exiting\n", strerror(errno), errno);
        // 监听接入失败直接退出进程，不进入主动连接的地址重试流程。
        exit(1);
    }
}

#ifdef WITH_RDMA
// 按连接的对端地址选择 RDMA 上下文，无网段约束的设备可作为回退。
msgr_rdma_context_t* osd_messenger_t::choose_rdma_context(osd_client_t *cl)
{
    // Choose the right context for the selected network
    // 尚无可选设备时保持空指针，调用者可继续使用 TCP。
    msgr_rdma_context_t *selected_ctx = NULL;
    // 遍历所有上下文，后续明确匹配的网段可以覆盖之前的选择。
    for (auto rdma_ctx: rdma_contexts)
    {
        // 无掩码只在尚未选中设备时生效，有掩码则必须匹配对端 IP。
        if (!rdma_ctx->net_mask.family && !selected_ctx ||
            rdma_ctx->net_mask.family && cidr_sockaddr_match(cl->peer_addr, rdma_ctx->net_mask))
        {
            // 记录当前候选，多个网段都命中时最终保留最后一个。
            selected_ctx = rdma_ctx;
        }
    }
    // 返回消息器持有的上下文，连接不接管其生命周期。
    return selected_ctx;
}

// 供配置应答判断当前是否已有可公布的 RDMA 上下文。
bool osd_messenger_t::is_rdma_enabled()
{
    // 以实际上下文数量为准，单独打开配置开关并不足以返回真。
    return rdma_contexts.size() > 0;
}
#endif
#ifdef WITH_RDMACM
// 向监听和建连调用方暴露是否选择了 RDMA 连接管理器。
bool osd_messenger_t::is_use_rdmacm()
{
    // 这里只反映模式配置，不检查事件通道是否成功建立。
    return use_rdmacm;
}
#endif

// 通过本端凭据配置判断是否请求传输加密，供宿主检查配置前提。
bool osd_messenger_t::is_encryption_enabled()
{
    // 证书、私钥或 OSD 信任根任一非空即返回真，完整性另由初始化验证。
    return client_cert != "" || client_key != "" || osd_ca != "";
}

// 从本机配置文件读取 JSON 对象，供调用方与其他配置来源合并。
json11::Json::object osd_messenger_t::read_config(const json11::Json & config)
{
    // 打开、查询大小或读取失败时返回这份空配置。
    json11::Json::object file_config;
    // 调用者给出非空路径时覆盖系统默认配置文件位置。
    const char *config_path = config["config_path"].string_value() != ""
        ? config["config_path"].string_value().c_str() : VITASTOR_CONFIG_PATH;
    // 只读打开配置，文件内容不在消息器内修改。
    int fd = open(config_path, O_RDONLY);
    // 文件不存在可以静默继续，其他打开错误记录后也交回空对象。
    if (fd < 0)
    {
        if (errno != ENOENT)
            fprintf(stderr, "Error reading %s: %s\n", config_path, strerror(errno));
        return file_config;
    }
    struct stat st;
    // 在分配读取缓冲前取得文件大小，作为本次读取目标。
    if (fstat(fd, &st) != 0)
    {
        fprintf(stderr, "Error reading %s: %s\n", config_path, strerror(errno));
        // 查询失败也要释放已经打开的描述符。
        close(fd);
        return file_config;
    }
    std::string buf;
    // 按文件报告的字节数预留连续空间，供 JSON 解析器一次读取。
    buf.resize(st.st_size);
    // 用已读字节数同时定位下一段写入位置和剩余长度。
    int done = 0;
    // 短读后继续补齐到初始文件大小，这里没有单独处理提前到达文件尾。
    while (done < st.st_size)
    {
        // 从已填充部分的末尾继续读，避免覆盖之前取得的配置。
        int r = read(fd, (uint8_t*)buf.data()+done, st.st_size-done);
        // 任一次读取报错都放弃整份内容，不解析半截 JSON。
        if (r < 0)
        {
            fprintf(stderr, "Error reading %s: %s\n", config_path, strerror(errno));
            // 失败返回之前关闭文件，后续配置来源仍可独立合并。
            close(fd);
            return file_config;
        }
        // 只按实际读到的字节推进，返回零时本轮不会前进。
        done += r;
    }
    // 文件内容已在内存中，解析前即可归还描述符。
    close(fd);
    std::string json_err;
    // 只取 JSON 顶层对象的键值，供各来源逐键覆盖。
    file_config = json11::Json::parse(buf, json_err).object_items();
    // 解析错误只记录原因，本函数仍返回解析所得的对象部分。
    if (json_err != "")
    {
        fprintf(stderr, "Invalid JSON in %s: %s\n", config_path, json_err.c_str());
    }
    // 将文件层配置交给合并逻辑，不在此处应用默认参数。
    return file_config;
}

// 文件层重放时查询的命令行专用键表，按字典序排列供二分查找。
static const char* cli_only_params[] = {
    // The list has to be sorted
    "bitmap_granularity",
    "block_size",
    "data_device",
    "data_offset",
    "data_size",
    "disable_data_fsync",
    "disable_device_lock",
    "disable_journal_fsync",
    "disable_meta_fsync",
    "disk_alignment",
    "flush_journal",
    "immediate_commit",
    "inmemory_journal",
    "inmemory_metadata",
    "journal_block_size",
    "journal_device",
    "journal_no_same_sector_overwrites",
    "journal_offset",
    "journal_sector_buffer_count",
    "journal_size",
    "meta_block_size",
    "meta_buf_size",
    "meta_device",
    "meta_offset",
    "osd_num",
    "readonly",
};

// 保存专用键表末项之后的位置，作为查找区间的排他上界。
static const char **cli_only_end = cli_only_params + (sizeof(cli_only_params)/sizeof(cli_only_params[0]));

// 两个 etcd 配置层都不能覆盖这些依赖本机环境的选项。
static const char* local_only_params[] = {
    // The list has to be sorted
    "config_path",
    "min_zerocopy_send_size",
    "rdma_device",
    "rdma_gid_index",
    "rdma_max_msg",
    "rdma_max_recv",
    "rdma_max_send",
    "rdma_max_sge",
    "rdma_mtu",
    "rdma_port_num",
    "tcp_header_buffer_size",
    "use_rdma",
    "use_sync_send_recv",
};

// 用数组实际元素数确定本地配置键的查找边界。
static const char **local_only_end = local_only_params + (sizeof(local_only_params)/sizeof(local_only_params[0]));

// Basically could be replaced by std::lower_bound()...
// 在有序配置键区间中查找名称，命中返回相对下标，未命中返回负一。
static int find_str_array(const char **start, const char **end, const std::string & s)
{
    // 初始范围覆盖整个左闭右开区间，空表也可直接进入末尾检查。
    int min = 0, max = end-start;
    // 每轮通过中点缩小范围，剩一个候选时退出循环。
    while (max-min >= 2)
    {
        // 取当前上下界的中间下标作为比较位置。
        int mid = (min+max)/2;
        // 查找顺序必须与两个静态键表使用的字符串字典序一致。
        int r = strcmp(s.c_str(), start[mid]);
        // 目标排在中点之前时排除中点及其右侧。
        if (r < 0)
            max = mid;
        // 目标较大时提高下界，下一轮继续缩小右半段。
        else if (r > 0)
            min = mid;
        else
            // 命中后直接返回，调用方用非负值识别受限制的键。
            return mid;
    }
    // 先检查下界没有越过表尾，再核对最后一个候选。
    if (min < end-start && !strcmp(s.c_str(), start[min]))
        return min;
    // 负值表示该键不在当前来源的限制名单中。
    return -1;
}

// 依次叠加文件、全局 etcd、命令行和单 OSD 配置，在远端层排除本地专用键。
json11::Json::object osd_messenger_t::merge_configs(const json11::Json::object & cli_config,
    const json11::Json::object & file_config,
    const json11::Json::object & etcd_global_config,
    const json11::Json::object & etcd_osd_config)
{
    // Priority: most important -> less important:
    // etcd_osd_config -> cli_config -> etcd_global_config -> file_config
    // 初始结果已经包含文件中的全部键，包括后续循环跳过的命令行专用键。
    json11::Json::object res = file_config;
    // 再逐项检查文件来源，这个循环只重新赋值，没有删除已有项。
    for (auto & kv: file_config)
    {
        // 查询当前文件键是否列在命令行专用表中。
        int cli_only = find_str_array(cli_only_params, cli_only_end, kv.first);
        // 未列入时重写原值，列入时仍保留初始复制的值。
        if (cli_only < 0)
        {
            res[kv.first] = kv.second;
        }
    }
    // 全局集群配置按键覆盖文件层允许远端设置的参数。
    for (auto & kv: etcd_global_config)
    {
        // 在本地专用表中查找该全局键，防止远端替换本机传输配置。
        int local_only = find_str_array(local_only_params, local_only_end, kv.first);
        // 仅当查询未命中时允许全局 etcd 值进入结果。
        if (local_only < 0)
        {
            // 相同名称的文件配置在此被全局值覆盖。
            res[kv.first] = kv.second;
        }
    }
    // 命令行来源逐项覆盖前两层，不受本地专用键表限制。
    for (auto & kv: cli_config)
    {
        // 对普通键而言，此值仍可能被下一层单节点配置替换。
        res[kv.first] = kv.second;
    }
    // 最后应用目标 OSD 自己的远端配置。
    for (auto & kv: etcd_osd_config)
    {
        // 单节点配置同样必须保留本地专用参数的本机取值。
        int local_only = find_str_array(local_only_params, local_only_end, kv.first);
        // 只有不在本地限制表中的键才享有最后覆盖权。
        if (local_only < 0)
        {
            // 更新最终值，允许单 OSD 配置覆盖同名命令行普通参数。
            res[kv.first] = kv.second;
        }
    }
    // 返回合并后的独立对象，供宿主和消息器分别解析所需参数。
    return res;
}
