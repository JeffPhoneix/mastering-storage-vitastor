// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

// Simplified C client library for QEMU, fio and other external drivers
// Also acts as a C-C++ proxy for the QEMU driver (QEMU headers don't compile with g++)

#include <sys/epoll.h>
#include <sys/eventfd.h>

#include "ringloop.h"
#include "epoll_manager.h"
#include "cluster_client.h"

#include "vitastor_c.h"

// 把宿主只接收的 opaque 还原为一个描述符及其客户端事件处理函数。
struct vitastor_qemu_fd_t
{
    // 宿主通知读写就绪时，用这个编号找回事件来源。
    int fd;
    // 接收描述符和 epoll 事件掩码，读写通知共用这一份回调。
    std::function<void(int, int)> callback;
};

// C 句柄集中持有集群客户端及所选事件后端，销毁时按依赖顺序释放。
struct vitastor_c
{
    // 以 fd 为键保存宿主回调上下文，注册期间宿主持有对应映射项的地址。
    std::map<int, vitastor_qemu_fd_t> handlers;
    // 只有启用 io_uring 时才由包装层主动推进这个循环。
    ring_loop_t *ringloop = NULL;
    // 内建 epoll 后端拥有自己的定时器管理器，也可挂到 ringloop 上。
    epoll_manager_t *epmgr = NULL;
    // 直接接入 QEMU 时单独持有定时器管理器，由宿主监听其描述符。
    timerfd_manager_t *tfd = NULL;
    // 所有请求、就绪钩子和镜像监视最终都交给这个客户端。
    cluster_client_t *cli = NULL;
    // 此字段初值为无效描述符，实际注册结果由 ringloop 保存并直接返回。
    int uring_eventfd = -1;

    // 宿主提供的注册入口也负责更新监听方向和撤销监听。
    QEMUSetFDHandler *aio_set_fd_handler = NULL;
    // 每次修改 fd 监听时原样传回宿主指定的事件上下文。
    void *aio_ctx = NULL;

    // 先让客户端撤销事件依赖，再释放管理器和最外层的环。
    ~vitastor_c()
    {
        // 已创建的客户端析构时还需要定时器和事件循环来注销任务。
        if (cli)
            // 客户端会以取消状态收尾仍在普通操作队列中的请求。
            delete cli;
        // 内建后端会自行注销环消费者并释放它拥有的定时器管理器。
        if (epmgr)
            delete epmgr;
        // 直接接入宿主时没有 epmgr，单独创建的 tfd 由这里释放。
        else if (tfd)
            delete tfd;
        // 等依赖环的对象都已退出，再销毁可选的 io_uring 后端。
        if (ringloop)
            delete ringloop;
    }
};

extern "C" {

// 将固定参数接口转换成集群客户端识别的配置键，未指定的选项留给下层解析。
static json11::Json vitastor_c_common_config(const char *config_path, const char *etcd_host, const char *etcd_prefix,
    int use_rdma, const char *rdma_device, int rdma_port_num, int rdma_gid_index, int rdma_mtu, int log_level)
{
    // 只收集调用方明确传入的覆盖项。
    json11::Json::object cfg;
    // 空指针保留默认配置文件查找方式，非空路径复制到配置对象。
    if (config_path)
        cfg["config_path"] = std::string(config_path);
    // 外部接口的 etcd_host 对应客户端使用的 etcd_address 键。
    if (etcd_host)
        cfg["etcd_address"] = std::string(etcd_host);
    // 调用方给出前缀时，限定客户端读取的 etcd 键空间。
    if (etcd_prefix)
        cfg["etcd_prefix"] = std::string(etcd_prefix);
    // -1 means unspecified
    // 负值不覆盖配置，零则必须作为显式关闭传下去。
    if (use_rdma >= 0)
        // 将任意正值归一为启用 RDMA 的布尔值。
        cfg["use_rdma"] = use_rdma > 0;
    // 指定设备名时复制字符串，配置不再依赖调用方的字符数组。
    if (rdma_device)
        cfg["rdma_device"] = std::string(rdma_device);
    // 端口号为零时不覆盖设备端口选择。
    if (rdma_port_num)
        cfg["rdma_port_num"] = rdma_port_num;
    // 这个入口把 GID 索引零当作省略，无法用它显式覆盖为零。
    if (rdma_gid_index)
        cfg["rdma_gid_index"] = rdma_gid_index;
    // 仅用非零 MTU 覆盖 RDMA 链路参数。
    if (rdma_mtu)
        cfg["rdma_mtu"] = rdma_mtu;
    // 日志级别传零时沿用下层配置。
    if (log_level)
        cfg["log_level"] = log_level;
    // 把收集到的选项作为一个 JSON 对象传给各创建入口。
    return json11::Json(cfg);
}

// 将 QEMU 的可读通知转换为客户端统一使用的 EPOLLIN 事件。
static void vitastor_c_read_handler(void *opaque)
{
    // opaque 指向注册时保留在 handlers 中的映射项。
    vitastor_qemu_fd_t *data = (vitastor_qemu_fd_t *)opaque;
    // 把原描述符一并交还，供客户端读取对应连接或定时器。
    data->callback(data->fd, EPOLLIN);
}

// 将宿主的可写通知送回为该 fd 登记的客户端处理函数。
static void vitastor_c_write_handler(void *opaque)
{
    // 读写入口共享映射项，事件方向由当前入口决定。
    vitastor_qemu_fd_t *data = (vitastor_qemu_fd_t *)opaque;
    // 以 EPOLLOUT 通知上层可以继续发送。
    data->callback(data->fd, EPOLLOUT);
}

// 为两种直接接入 QEMU 的创建方式建立宿主监听桥接。
static vitastor_c *vitastor_c_create_qemu_common(QEMUSetFDHandler *aio_set_fd_handler, void *aio_context)
{
    // 先建立长期存活的句柄，后续监听回调会捕获它。
    vitastor_c *self = new vitastor_c;
    // 保存宿主注册函数，供定时器和网络连接动态增删监听。
    self->aio_set_fd_handler = aio_set_fd_handler;
    // 将监听变更送回创建时选定的 AIO 上下文。
    self->aio_ctx = aio_context;
    // 定时器管理器通过这个闭包把 fd、写监听需求和处理函数交给 QEMU。
    self->tfd = new timerfd_manager_t([self](int fd, bool wr, std::function<void(int, int)> callback)
    {
        // 有处理函数表示新增或更新监听，空函数表示撤销。
        if (callback != NULL)
        {
            // 先保存最新回调，再把映射项地址作为宿主可回传的上下文。
            self->handlers[fd] = { .fd = fd, .callback = callback };
            // 始终监听可读，仅在 wr 为真时额外安装可写入口。
            self->aio_set_fd_handler(self->aio_ctx, fd, false,
                vitastor_c_read_handler, wr ? vitastor_c_write_handler : NULL, NULL, &self->handlers[fd]);
        }
        else
        {
            // 擦除后原 opaque 已失效，宿主不能再用旧地址分派事件。
            self->handlers.erase(fd);
            // 用空的读写入口通知宿主取消该 fd 的监听。
            self->aio_set_fd_handler(self->aio_ctx, fd, false, NULL, NULL, NULL, NULL);
        }
    });
    // 此时已能登记事件，具体创建入口还要接上集群客户端。
    return self;
}

// 创建完全由 QEMU 分派描述符事件的客户端。
vitastor_c *vitastor_c_create_qemu(QEMUSetFDHandler *aio_set_fd_handler, void *aio_context,
    const char *config_path, const char *etcd_host, const char *etcd_prefix,
    int use_rdma, const char *rdma_device, int rdma_port_num, int rdma_gid_index, int rdma_mtu, int log_level)
{
    // 将存储配置和传输参数汇总为客户端的初始覆盖项。
    json11::Json cfg_json = vitastor_c_common_config(
        config_path, etcd_host, etcd_prefix, use_rdma,
        rdma_device, rdma_port_num, rdma_gid_index, rdma_mtu, log_level
    );
    // 在启动集群连接前准备好宿主的 fd 注册入口。
    auto self = vitastor_c_create_qemu_common(aio_set_fd_handler, aio_context);
    // 传空环并使用宿主桥接的 tfd，后续事件由 QEMU 推进。
    self->cli = cluster_client_t::create(NULL, self->tfd, cfg_json);
    // 返回可登记就绪回调的句柄，集群配置可能仍在加载。
    return self;
}

// 同时使用 QEMU 的 fd 注册接口和客户端自己的 io_uring 循环。
vitastor_c *vitastor_c_create_qemu_uring(QEMUSetFDHandler *aio_set_fd_handler, void *aio_context,
    const char *config_path, const char *etcd_host, const char *etcd_prefix,
    int use_rdma, const char *rdma_device, int rdma_port_num, int rdma_gid_index, int rdma_mtu, int log_level)
{
    // 环创建成功后才交给包装句柄持有。
    ring_loop_t *ringloop = NULL;
    try
    {
        // 先尝试建立默认深度的环，失败时尚未向宿主登记事件。
        ringloop = new ring_loop_t(RINGLOOP_DEFAULT_SIZE);
    }
    // 此处只捕获构造环时抛出的标准异常。
    catch (std::exception & e)
    {
        // 以空句柄让调用方决定是否改用其他后端。
        return NULL;
    }
    // 沿用固定参数接口的配置覆盖规则。
    json11::Json cfg_json = vitastor_c_common_config(
        config_path, etcd_host, etcd_prefix, use_rdma,
        rdma_device, rdma_port_num, rdma_gid_index, rdma_mtu, log_level
    );
    // 为仍需宿主分派的 fd 建立监听上下文。
    auto self = vitastor_c_create_qemu_common(aio_set_fd_handler, aio_context);
    // 把环交给句柄，供后续提交和销毁共用。
    self->ringloop = ringloop;
    // 集群客户端同时取得环和接入宿主的定时器管理器。
    self->cli = cluster_client_t::create(self->ringloop, self->tfd, cfg_json);
    // 主动推进初始化工作，后续完成仍可依赖外部事件。
    ringloop->loop();
    return self;
}

// 用固定配置参数创建自带 epoll 管理器的 io_uring 客户端。
vitastor_c *vitastor_c_create_uring(const char *config_path, const char *etcd_host, const char *etcd_prefix,
    int use_rdma, const char *rdma_device, int rdma_port_num, int rdma_gid_index, int rdma_mtu, int log_level)
{
    // 先探明环能否创建，再分配其余客户端资源。
    ring_loop_t *ringloop = NULL;
    try
    {
        // 采用库默认队列深度建立提交和完成队列。
        ringloop = new ring_loop_t(RINGLOOP_DEFAULT_SIZE);
    }
    // 这里只把环构造异常转换为 C 接口可识别的失败结果。
    catch (std::exception & e)
    {
        // 空指针表示本次没有建立可用的环客户端。
        return NULL;
    }
    // 将固定参数转换成下层配置加载器识别的键。
    json11::Json cfg_json = vitastor_c_common_config(
        config_path, etcd_host, etcd_prefix, use_rdma,
        rdma_device, rdma_port_num, rdma_gid_index, rdma_mtu, log_level
    );
    // 由同一 C 句柄管理后续创建的环、事件管理器和客户端。
    vitastor_c *self = new vitastor_c;
    // 保存环以便 C 调用方之后驱动完成事件。
    self->ringloop = ringloop;
    // 把 epoll 监听接入环，集中分派网络和定时器事件。
    self->epmgr = new epoll_manager_t(self->ringloop);
    // 借用 epmgr 拥有的 tfd 启动集群配置加载。
    self->cli = cluster_client_t::create(self->ringloop, self->epmgr->tfd, cfg_json);
    // 推进首批初始化任务，不在创建入口等待全部 PG 就绪。
    ringloop->loop();
    return self;
}

// 为外部事件循环取得可监听的 io_uring 完成通知描述符。
int vitastor_c_uring_register_eventfd(vitastor_c *client)
{
    // 纯 epoll 和纯宿主模式没有可绑定 eventfd 的环。
    if (!client->ringloop)
    {
        // 明确区分后端不匹配与下层注册失败。
        return -EINVAL;
    }
    // 环负责复用已有描述符或新建并注册，负值原样交给调用方。
    return client->ringloop->register_eventfd();
}

// 用交替排列的键值字符串创建环客户端，并支持向宿主回填库版本。
vitastor_c *vitastor_c_create_uring_json(const char **options, int options_len)
{
    // 环创建失败时尚未消费选项，调用方可以沿用它们回退到 epoll。
    ring_loop_t *ringloop = NULL;
    try
    {
        // 先建立后续事件管理器所依赖的默认深度环。
        ringloop = new ring_loop_t(RINGLOOP_DEFAULT_SIZE);
    }
    // 只有这段环构造发生的标准异常会走空指针返回路径。
    catch (std::exception & e)
    {
        // QEMU 据此转入禁用写回的 epoll 创建分支。
        return NULL;
    }
    // 普通选项汇总到配置表，版本探测缓冲单独处理。
    json11::Json::object cfg;
    // 每轮消费两个字符串，末尾缺少值的单独键不会被访问。
    for (int i = 0; i < options_len-1; i += 2)
    {
        // 保留键的值是宿主提供的可写字符数组，用于协商事件驱动方式。
        if (!strcmp(options[i], "__version_check_buffer"))
        {
            // 以原字符串连同终止符的长度推算可写字节数。
            int buf_size = strlen(options[i+1])+1;
            // 只有连版本末尾的空字符也放得下时才覆盖原内容。
            if (buf_size > strlen(VITASTOR_VERSION))
                // 直接写回调用方缓冲，QEMU 随后解析主版本决定是否自动推进。
                strncpy((char*)options[i+1], VITASTOR_VERSION, buf_size);
        }
        else
            // 普通值按字符串复制，同名选项以后出现的值为准。
            cfg[options[i]] = std::string(options[i+1]);
    }
    // 将剔除版本探测项后的配置交给集群客户端。
    json11::Json cfg_json(cfg);
    // 创建承载本次连接和事件资源的 C 句柄。
    vitastor_c *self = new vitastor_c;
    // 保存环供 eventfd 注册、请求推进和最终回收使用。
    self->ringloop = ringloop;
    // 让环监听内建 epoll 后端汇集的描述符事件。
    self->epmgr = new epoll_manager_t(self->ringloop);
    // 共享事件管理器的定时器，启动客户端配置发现与连接流程。
    self->cli = cluster_client_t::create(self->ringloop, self->epmgr->tfd, cfg_json);
    // 在交还句柄前推进启动阶段已排入环的工作。
    ringloop->loop();
    return self;
}

// 创建由外部调用者轮询 epoll 描述符的无环客户端。
vitastor_c *vitastor_c_create_epoll_json(const char **options, int options_len)
{
    // 该入口将完整键值对统一作为字符串配置接收。
    json11::Json::object cfg;
    // options_len 统计数组元素，每轮跳过一对，忽略孤立的尾键。
    for (int i = 0; i < options_len-1; i += 2)
    {
        // 后写的同名键覆盖旧值，QEMU 回退时借此关闭写回。
        cfg[options[i]] = std::string(options[i+1]);
    }
    // 固化本次选项，后续配置加载无需引用原字符串数组。
    json11::Json cfg_json(cfg);
    // 保持句柄中的 ringloop 为空，供事件接口识别纯 epoll 模式。
    vitastor_c *self = new vitastor_c;
    // 不注册环消费者，由宿主直接等待这个管理器的 epoll fd。
    self->epmgr = new epoll_manager_t(NULL);
    // 网络和定时器事件统一经 epmgr 的 tfd 登记。
    self->cli = cluster_client_t::create(NULL, self->epmgr->tfd, cfg_json);
    // 后续初始化和请求完成需要调用者继续分派 epoll 事件。
    return self;
}

// 让需要 C++ 客户端的扩展复用现有连接和事件循环。
void* vitastor_c_get_internal_client(vitastor_c *client)
{
    // 返回内部对象的借用指针，所有权仍在 C 句柄。
    return client->cli;
}

// 结束 C 句柄的生命周期，按其实际创建的后端释放依赖。
void vitastor_c_destroy(vitastor_c *client)
{
    // 析构可能触发排队请求的取消回调，调用方上下文此时仍需有效。
    delete client;
}

// 查询启动等待是否可以结束，调用方还需单独判断失败状态。
int vitastor_c_is_ready(vitastor_c *client)
{
    // 下层将 PG 已加载和客户端已中止都视为就绪。
    return client->cli->is_ready();
}

// 查询客户端中止状态，并在失败时为 C 调用方复制错误说明。
int vitastor_c_is_failed(vitastor_c *client, char **errstr)
{
    // 临时字符串接收客户端保存的中止原因。
    std::string err;
    // 下层返回中止标志，原始错误码由致命错误钩子传递。
    int errcode = client->cli->is_failed(err);
    // 只有失败时才写调用方提供的错误字符串指针。
    if (errcode)
    {
        // 为独立副本多留一个终止字节，便于调用方随后用 free 释放。
        *errstr = (char*)malloc(err.size()+1);
        // 分配失败时保留空指针，仍向调用方报告中止状态。
        if (*errstr)
            // 连终止符一起复制，避免返回局部字符串的内部地址。
            memcpy(*errstr, err.c_str(), err.size()+1);
        // 错误文本是否复制成功不改变客户端原有失败标志。
        return errcode;
    }
    // 未中止时不改写 errstr 指向的内容。
    return 0;
}

// 将集群客户端的致命错误通知接入调用方指定的 C 回调。
void vitastor_c_on_fatal_error(vitastor_c *client, VitastorErrorHandler cb, void *opaque)
{
    // 按值保存函数和上下文指针，替换客户端当前的错误钩子。
    client->cli->set_on_fatal_error_hook([=](int retval, const std::string & error)
    {
        // 错误说明借自下层字符串，需要跨回调保留时由接收方复制。
        cb(opaque, retval, error.c_str());
    });
}

// 将启动阶段结束的通知转成通用 C 回调。
void vitastor_c_on_ready(vitastor_c *client, VitastorIOHandler cb, void *opaque)
{
    // 已就绪时下层会立即调用，否则保存闭包等待启动流程通知。
    client->cli->on_ready([=]()
    {
        // 固定传零只表示收到通知，启动失败也可能触发此钩子。
        cb(opaque, 0);
    });
    // 只有环后端能在此主动推进启动过程。
    if (client->ringloop)
    {
        // 分派当前可执行的工作，回调可能在本函数返回前发生。
        client->ringloop->loop();
    }
}

// 由调用线程驱动 io_uring，直到客户端结束启动等待。
void vitastor_c_uring_wait_ready(vitastor_c *client)
{
    // 每轮都检查 PG 加载或中止状态，已就绪时无需等待事件。
    while (!client->cli->is_ready())
    {
        // 先消费已有完成事件，让配置加载回调有机会改变就绪状态。
        client->ringloop->loop();
        // 本轮若已结束启动，立即退出以免再等一个无关事件。
        if (client->cli->is_ready())
            break;
        // 尚未就绪才等待下一条完成记录，返回后由下一轮分派。
        client->ringloop->wait();
    }
}

// 外部循环收到环通知后通过这里执行客户端的完成处理。
void vitastor_c_uring_handle_events(vitastor_c *client)
{
    // 分派环内工作时可能同步进入已登记的 C 回调。
    client->ringloop->loop();
}

// 在环后端等待完成队列出现事件，供调用方组织阻塞式驱动循环。
void vitastor_c_uring_wait_events(vitastor_c *client)
{
    // 此处只等待 CQE，包装层忽略等待返回码，回调由 loop 分派。
    client->ringloop->wait();
}

// 查询环是否要求再次运行，供宿主决定是否继续推进。
int vitastor_c_uring_has_work(vitastor_c *client)
{
    // 读取 loop_again 标志，不能据此统计在途存储请求。
    return client->ringloop->has_work();
}

// 为宿主取得可直接加入其事件循环的纯 epoll 描述符。
int vitastor_c_epoll_get_fd(vitastor_c *client)
{
    // 环模式即使也有 epmgr 仍返回 -1，直接接入 QEMU 时也没有独立 epoll fd。
    return !client->ringloop && client->epmgr ? client->epmgr->get_fd() : -1;
}

// 将外部轮询得到的就绪事件交给内建 epoll 管理器分派。
void vitastor_c_epoll_handle_events(vitastor_c *client, int timeout)
{
    // 首批按毫秒超时等待，满批后管理器用零超时继续取事件。
    return client->epmgr->handle_events(timeout);
}

// 将一次分散缓冲区读取封装成集群请求，完成时同时交回结果和版本。
void vitastor_c_read(vitastor_c *client, uint64_t inode, uint64_t offset, uint64_t len,
    struct iovec *iov, int iovcnt, VitastorReadHandler cb, void *opaque)
{
    // 请求可能跨越多轮事件分派，保留到完成闭包执行后再回收。
    cluster_op_t *op = new cluster_op_t;
    // 普通读需要填充调用方的数据缓冲，并可沿镜像父链补读。
    op->opcode = OSD_OP_READ;
    // 保留含池编号的原始镜像标识，供下层查池和定位条带。
    op->inode = inode;
    // 以镜像内字节位置作为首个读取范围的起点。
    op->offset = offset;
    // 总读取字节数独立于缓冲区段数，由下层检查粒度对齐。
    op->len = len;
    // 按调用方给定的顺序收集所有目标段，供跨对象切分时连续填充。
    for (int i = 0; i < iovcnt; i++)
    {
        // 仅保存地址和字节数，实际目标内存在回调前须保持可写。
        op->iov.push_back(iov[i].iov_base, iov[i].iov_len);
    }
    // 提交前绑定原请求上下文，以接住校验失败等立即完成路径。
    op->callback = [cb, opaque](cluster_op_t *op)
    {
        // 返回读取字节数或负错误，并透传下层版本，跨条带读可能得到零。
        cb(opaque, op->retval, op->version);
        // 接收方取完结果再释放请求，调用方的数据缓冲仍归调用方。
        delete op;
    };
    // 客户端负责等待配置、按条带拆读并汇总结果，提交后不能再解引用 op。
    client->cli->execute(op);
    // 使用环时主动推进，其他后端依赖宿主分派描述符事件。
    if (client->ringloop)
    {
        // 处理当前可运行的读任务，剩余分片仍可异步完成。
        client->ringloop->loop();
    }
}

// 把宿主的一次写保留为一个父请求，分片、重试和写回策略由集群客户端决定。
void vitastor_c_write(vitastor_c *client, uint64_t inode, uint64_t offset, uint64_t len, uint64_t check_version,
    struct iovec *iov, int iovcnt, VitastorIOHandler cb, void *opaque)
{
    // 为整笔写分配独立请求，所有分片共用这一处 C 完成回调。
    cluster_op_t *op = new cluster_op_t;
    // 写操作会进入目标池校验、只读检查以及写缓存策略选择。
    op->opcode = OSD_OP_WRITE;
    // 将池号和镜像号组成的完整 inode 交给下层映射 PG。
    op->inode = inode;
    // 镜像内的字节偏移决定第一片从哪个条带的何处开始。
    op->offset = offset;
    // 记录整笔写的字节数，普通写成功时调用方用它核对完成长度。
    op->len = len;
    // 零走普通写，非零进入单条带 CAS 路径，跨条带会返回 -EINVAL。
    op->version = check_version;
    // 依次拼接所有来源段，缓冲区边界无需与对象边界重合。
    for (int i = 0; i < iovcnt; i++)
    {
        // 这里只复制段描述，调用方须保持源数据有效且不变直到收到回调。
        op->iov.push_back(iov[i].iov_base, iov[i].iov_len);
    }
    // 按值捕获函数和上下文指针，客户端即使立即完成也能通知原任务。
    op->callback = [cb, opaque](cluster_op_t *op)
    {
        // 交回整笔写的结果，启用写回时复制入缓存即可应答，持久化还要看同步。
        cb(opaque, op->retval);
        // C 回调返回后释放父请求，opaque 仍由提交方管理。
        delete op;
    };
    // 提交可能排队，也可能因校验失败或缓存接收而当场回调并删除 op。
    client->cli->execute(op);
    // 仅对环后端补一次主动驱动，纯 epoll 由外部循环继续推进。
    if (client->ringloop)
    {
        // 推进可发送的分片和已到达的应答，函数返回时仍可能有分片在重试。
        client->ringloop->loop();
    }
}

// 用镜像范围描述待删除的对象，无需提供写入数据缓冲。
void vitastor_c_delete(vitastor_c *client, uint64_t inode, uint64_t offset, uint64_t len, uint64_t check_version,
    VitastorIOHandler cb, void *opaque)
{
    // 删除也可能等待配置或重试，直到完成闭包执行才释放请求。
    cluster_op_t *op = new cluster_op_t;
    // 下层按删除语义切片，每个删除子请求的数据长度为零。
    op->opcode = OSD_OP_DELETE;
    // 以完整 inode 查找目标池并检查镜像只读属性。
    op->inode = inode;
    // 字节偏移定位第一个待删除条带。
    op->offset = offset;
    // 范围长度用于确定覆盖的条带，零长度仍定位起点所在条带。
    op->len = len;
    // 非零版本改走条件删除，绕过普通写回和分片重试队列。
    op->version = check_version;
    // 把整次删除的完成通知关联到调用方原有任务。
    op->callback = [cb, opaque](cluster_op_t *op)
    {
        // 原样交回结果，单条带 CAS 删除的成功应答可以是零。
        cb(opaque, op->retval);
        // 回调取走状态后回收删除请求及其分片描述。
        delete op;
    };
    // 下层按版本和缓存配置选择执行路径，拒绝请求时可立即回调。
    client->cli->execute(op);
    // 有环时可在提交栈内推进删除流程。
    if (client->ringloop)
    {
        // 分派已有事件，删除最终结果仍由上面的闭包交付。
        client->ringloop->loop();
    }
}

// 查询字节范围内的数据分配位图，并将成功结果的缓冲区交给调用方。
void vitastor_c_read_bitmap(vitastor_c *client, uint64_t inode, uint64_t offset, uint64_t len,
    int with_parents, VitastorReadBitmapHandler cb, void *opaque)
{
    // 让集群请求持有分片位图和合并结果，直至决定是否交出缓冲区。
    cluster_op_t *op = new cluster_op_t;
    // 非零表示合并父链的数据覆盖情况，零只查询当前镜像。
    op->opcode = with_parents ? OSD_OP_READ_CHAIN_BITMAP : OSD_OP_READ_BITMAP;
    // 指定查询起始镜像，结果位数按该镜像所在池的粒度计算。
    op->inode = inode;
    // 传入镜像内字节偏移，位图的第一位对应该范围的起点。
    op->offset = offset;
    // 查询长度按数据字节计，成功回调另以位数表示覆盖范围。
    op->len = len;
    // 在请求析构前决定合并位图的所有权。
    op->callback = [cb, opaque](cluster_op_t *op)
    {
        // 默认交回空指针，避免失败时暴露仅完成部分合并的位图。
        uint8_t *bitmap = NULL;
        // 只有非负结果才允许接收方取得位图内存。
        if (op->retval >= 0)
        {
            // 取出合并后的缓冲区首地址，供接收方按返回位数读取。
            bitmap = (uint8_t*)op->bitmap_buf;
            // 清除请求持有的指针，防止析构函数释放已移交的内存。
            op->bitmap_buf = NULL;
        }
        // 成功时交出位数和缓冲区，负错误时交出空指针。
        cb(opaque, op->retval, bitmap);
        // 失败路径仍由请求析构释放未移交的位图。
        delete op;
    };
    // 交由客户端校验范围、收集条带位图并按需合并父层。
    client->cli->execute(op);
    // 环后端可直接驱动查询，纯 epoll 后端继续等待外部轮询。
    if (client->ringloop)
    {
        // 推进当前可处理的查询事件，位图由完成回调交付。
        client->ringloop->loop();
    }
}

// 向当前客户端提交同步请求，供宿主等待先前写入的同步结果。
void vitastor_c_sync(vitastor_c *client, VitastorIOHandler cb, void *opaque)
{
    // 同步可能等待先前的写和后台刷写，需要独立的完成上下文。
    cluster_op_t *op = new cluster_op_t;
    // 同步针对客户端跟踪的待同步写入，无需指定镜像范围。
    op->opcode = OSD_OP_SYNC;
    // 在提交前装好回调，以覆盖没有脏 OSD 时的直接完成路径。
    op->callback = [cb, opaque](cluster_op_t *op)
    {
        // 把同步状态交给宿主的 flush 任务，成功为零。
        cb(opaque, op->retval);
        // 通知结束后释放同步请求，调用方自行收尾等待任务。
        delete op;
    };
    // 下层负责安排写回、依赖顺序及向脏 OSD 发送同步请求。
    client->cli->execute(op);
    // 配有环时主动推进已经满足依赖的同步工作。
    if (client->ringloop)
    {
        // 此次循环可以触发回调，仍在等待的同步由后续事件继续驱动。
        client->ringloop->loop();
    }
}

// 按镜像名建立持续更新的监视句柄，只在建立时向 C 调用方通知一次。
void vitastor_c_watch_inode(vitastor_c *client, char *image, VitastorIOHandler cb, void *opaque)
{
    // 先复制名称，延迟执行的闭包无需借用原字符数组。
    std::string image_name = image;
    // 已结束启动时可立即执行，否则等状态客户端完成初始化通知。
    client->cli->on_ready([=]()
    {
        // 监视按名称登记，即使暂时没有同名镜像也会创建句柄。
        auto watch = client->cli->st_cli->watch_inode(image_name);
        // 用通用回调的 long 槽传回指针，调用方还要检查镜像编号。
        cb(opaque, (long)watch);
    });
    // 环模式下主动推进等待中的元数据加载。
    if (client->ringloop)
    {
        // 本轮可能交付监视句柄，后续属性由调用方通过句柄读取。
        client->ringloop->loop();
    }
}

// 建立带变更通知的镜像监视，首次交付句柄后继续复用同一回调。
void vitastor_c_watch_image(vitastor_c *client, char *image, VitastorIOHandler cb, void *opaque)
{
    // 复制镜像名，使等待就绪期间原输入字符串可以释放。
    std::string image_name = image;
    // 将名称、客户端指针和通知上下文保存到启动钩子中。
    client->cli->on_ready([=]()
    {
        // 状态客户端登记监视并在名称已存在时填入当前配置。
        inode_watch_t *watch = client->cli->st_cli->watch_inode(image_name);
        // 先交付初始句柄，回调返回后还要访问它，不能在首次通知中关闭。
        cb(opaque, (long)watch);
        // 首次通知结束后才安装持续回调，opaque 需要跨后续变更保持有效。
        watch->callback = [cb, opaque](inode_watch_t *watch)
        {
            // 同名配置刷新时回传已更新的监视对象，接收方可重新读取容量。
            cb(opaque, (long)watch);
        };
    });
    // 有环时可主动推进触发首次通知所需的客户端启动工作。
    if (client->ringloop)
    {
        // 后续变更仍依赖宿主持续分派事件。
        client->ringloop->loop();
    }
}

// 结束按名称登记的监视，关闭后不能再用该句柄查询属性。
void vitastor_c_close_watch(vitastor_c *client, void *handle)
{
    // 由创建监视的状态客户端从列表移除并删除对象。
    client->cli->st_cli->close_watch((inode_watch_t*)handle);
}

// 从监视对象读取最近一次配置中的镜像逻辑容量。
uint64_t vitastor_c_inode_get_size(void *handle)
{
    // 还原仍然有效的监视指针，无需重新请求 etcd。
    inode_watch_t *watch = (inode_watch_t*)handle;
    // 容量以字节返回，供宿主比较镜像是否发生扩缩容。
    return watch->cfg.size;
}

// 将按名称建立的监视解析为当前读写使用的完整 inode 编号。
uint64_t vitastor_c_inode_get_num(void *handle)
{
    // 读取监视对象当前配置，名称重新绑定后编号可能改变。
    inode_watch_t *watch = (inode_watch_t*)handle;
    // 编号为零时宿主不能仅凭监视句柄存在就认定镜像已找到。
    return watch->cfg.num;
}

// 按目标池的数据布局计算一次逻辑对象条带覆盖的字节数。
uint32_t vitastor_c_inode_get_block_size(vitastor_c *client, uint64_t inode_num)
{
    // 从完整 inode 的高位提取池号，查当前缓存的布局配置。
    auto pool_it = client->cli->st_cli->pool_config.find(INODE_POOL(inode_num));
    // 池尚未加载或已经移除时无法推算条带边界。
    if (pool_it == client->cli->st_cli->pool_config.end())
        // 返回零表示当前查不到可用的条带宽度。
        return 0;
    // 从同一份池配置取得编码方式、分片数及单块大小。
    auto & pool_cfg = pool_it->second;
    // 复制池只计一份数据，纠删码池扣除校验片后才是有效数据片数。
    uint32_t pg_data_size = (pool_cfg.scheme == POOL_SCHEME_REPLICATED ? 1 : pool_cfg.pg_size-pool_cfg.parity_chunks);
    // 与 slice_rw 使用相同的条带宽度，宿主可据此对齐位图查询范围。
    return pool_cfg.data_block_size * pg_data_size;
}

// 查询当前镜像所在池中每个位图位代表的数据字节数。
uint32_t vitastor_c_inode_get_bitmap_granularity(vitastor_c *client, uint64_t inode_num)
{
    // 由目标 inode 选择池配置，此处不遍历父镜像。
    auto pool_it = client->cli->st_cli->pool_config.find(INODE_POOL(inode_num));
    // 缺少池配置时无法把位图下标换算为字节位置。
    if (pool_it == client->cli->st_cli->pool_config.end())
        // 调用方取得零时应避免用它作除数或对齐单位。
        return 0;
    // FIXME: READ_BITMAP may fails if parent bitmap granularity differs from inode bitmap granularity
    // 同一粒度也用于客户端检查读写偏移和长度是否对齐。
    return pool_it->second.bitmap_granularity;
}

// 向宿主提供镜像配置中的只读标志，便于提交写入前检查。
int vitastor_c_inode_get_readonly(void *handle)
{
    // 属性来自已登记监视的当前配置。
    inode_watch_t *watch = (inode_watch_t*)handle;
    // 仅返回镜像自身标志，宿主可再叠加打开时指定的只读限制。
    return watch->cfg.readonly;
}

// 取得当前镜像配置所指向的直接父镜像编号。
uint64_t vitastor_c_inode_get_parent_id(void *handle)
{
    // 使用现有监视对象，无需为父镜像另建监视。
    inode_watch_t *watch = (inode_watch_t*)handle;
    // 零表示没有配置直接父镜像，此处不继续解析祖先。
    return watch->cfg.parent_id;
}

// 将镜像附加元数据导出为调用方独立持有的 JSON 字符串。
char* vitastor_c_inode_get_meta(void *handle)
{
    // 读取监视中最近一次配置携带的 meta 值。
    inode_watch_t *watch = (inode_watch_t*)handle;
    // JSON 空值表示没有可导出的附加元数据。
    if (watch->cfg.meta.is_null())
    {
        // 直接交回空指针，省去空值文本的分配。
        return NULL;
    }
    // 复制序列化结果，使其在临时字符串销毁或配置刷新后仍有效。
    return strdup(watch->cfg.meta.dump().c_str());
}

// 读取镜像配置的修改修订号，用于识别元数据更新。
uint64_t vitastor_c_inode_get_mod_revision(void *handle)
{
    // 修订号随监视中的配置一起更新。
    inode_watch_t *watch = (inode_watch_t*)handle;
    // 这里返回 etcd 配置修订号，条件写使用的对象版本来自数据读回调。
    return watch->cfg.mod_revision;
}

// 查询镜像所在池的即时提交策略，供上层决定同步方式。
uint32_t vitastor_c_inode_get_immediate_commit(vitastor_c *client, uint64_t inode_num)
{
    // 以 inode 编码的池号定位策略，同池镜像共享该配置。
    auto pool_it = client->cli->st_cli->pool_config.find(INODE_POOL(inode_num));
    // 目标池在当前配置中不存在时无法确认即时提交能力。
    if (pool_it == client->cli->st_cli->pool_config.end())
        // 缺池返回值与 IMMEDIATE_NONE 相同，调用方不能据此区分两者。
        return 0;
    // 保留完整策略枚举，便于调用方区分小写即时提交和全部即时提交。
    return pool_it->second.immediate_commit;
}

}
