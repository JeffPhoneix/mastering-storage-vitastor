// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
// Similar to qemu-nbd, but sets timeout and uses io_uring

#include <thread>
#include <mutex>

#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <linux/genetlink.h>
#include <linux/nbd.h>
#include <linux/netlink.h>
#include <sys/ioctl.h>

#include <arpa/inet.h>
#include <dirent.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <unistd.h>

#include "cluster_client.h"
#include "epoll_manager.h"
#include "str_util.h"

#ifdef HAVE_NBD_NETLINK_H
#include <netlink/attr.h>
#include <netlink/genl/ctrl.h>
#include <netlink/genl/genl.h>
#include <netlink/handlers.h>
#include <netlink/msg.h>
#include <netlink/netlink.h>
#include <netlink/socket.h>
#include <netlink/errno.h>
#include <linux/nbd-netlink.h>

#define fail(...) { fprintf(stderr, __VA_ARGS__); exit(1); }

// 一次设备控制请求共用同一条通道和内核分配的协议族编号。
struct netlink_ctx
{
    // 控制套接字只承载设备配置和断开消息。
    struct nl_sock *sk;
    // 组装消息头时用该编号选中内核的 NBD 协议族。
    int driver_id;
};

// 建立通用 Netlink 通道并解析本次控制请求使用的协议族。
static void netlink_sock_alloc(struct netlink_ctx *ctx)
{
    // 连接和协议族查询都成功后才把套接字交给调用者。
    struct nl_sock *sk;
    // 暂存查询结果，以便先识别负错误码。
    int nl_driver_id;

    // 为本次设备控制操作分配独立的通信端点。
    sk = nl_socket_alloc();
    // 分配失败时尚无可供发送的控制通道，直接退出。
    if (!sk)
    {
        fail("Failed to alloc netlink socket\n");
    }

    // 通用 Netlink 连接失败时无法继续查询 NBD 协议族。
    if (genl_connect(sk))
    {
        // 退出前释放已分配但连接失败的套接字。
        nl_socket_free(sk);
        fail("Couldn't connect to the generic netlink socket\n");
    }

    // 向内核查询当前系统给 NBD 分配的协议族编号。
    nl_driver_id = genl_ctrl_resolve(sk, "nbd");
    // 负值表示查询失败，不能用来构造设备命令。
    if (nl_driver_id < 0)
    {
        // 协议族不可用时释放已经接通的控制通道。
        nl_socket_free(sk);
        fail("Couldn't resolve the nbd netlink family: %s (code %d)\n", nl_geterror(nl_driver_id), nl_driver_id);
    }

    // 保存消息头所需的目标协议族。
    ctx->driver_id = nl_driver_id;
    // 把已连接的套接字交给后续发送和回调注册逻辑。
    ctx->sk = sk;
}

// 结束本次设备控制交互并清除上下文中的通道指针。
static void netlink_sock_free(struct netlink_ctx *ctx)
{
    // 释放控制连接，不影响独立的数据套接字。
    nl_socket_free(ctx->sk);
    // 清空已释放的指针，标明控制通道已经关闭。
    ctx->sk = NULL;
}

// 从新建设备的内核应答中提取实际设备号并写回配置调用者。
static int netlink_status_cb(struct nl_msg *sk_msg, void *devnum)
{
    // 外层消息头用于定位通用 Netlink 载荷。
    struct nlmsghdr *nl_hdr;
    // 通用消息头之后是 NBD 返回的属性区。
    struct genlmsghdr *gnl_hdr;
    // 按属性编号存放解析结果，留出最大编号对应的槽位。
    struct nlattr *msg_attr[NBD_ATTR_MAX + 1];
    // 记录待解析属性序列的起点。
    struct nlattr *attr_data;
    // 限定解析器可读取的属性字节数。
    int attr_len;
    // 指向配置函数为实际设备号保留的存储位置。
    uint32_t* dev_num;

    // 还原注册回调时传入的设备号地址。
    dev_num = (uint32_t*)devnum;

    // 先取出收到的外层消息头。
    nl_hdr = nlmsg_hdr(sk_msg);
    // 从外层载荷起点取得通用协议头。
    gnl_hdr = (struct genlmsghdr *)nlmsg_data(nl_hdr);
    // 跳过通用协议头，按没有额外私有头定位属性。
    attr_data = genlmsg_attrdata(gnl_hdr, 0);
    // 取出与属性起点对应的剩余字节数。
    attr_len = genlmsg_attrlen(gnl_hdr, 0);

    // 属性解析失败时无法可信地确定映射到了哪个设备。
    if (nla_parse(msg_attr, NBD_ATTR_MAX, attr_data, attr_len, NULL))
    {
        fail("Failed to parse netlink response\n");
    }

    // 缺少设备索引时不能向上层报告映射结果。
    if (!msg_attr[NBD_ATTR_INDEX])
    {
        fail("Got malformed netlink reponse\n");
    }

    // 将内核返回的无符号设备号写入配置函数的局部变量。
    *dev_num = nla_get_u32(msg_attr[NBD_ATTR_INDEX]);

    // 通知消息分发器本次有效应答已经处理。
    return NL_OK;
}

// 把数据套接字和设备参数交给内核，成功返回设备号，发送失败返回错误码。
static int netlink_configure(const int *sockfd, int sock_size, int dev_num, uint64_t size,
    uint64_t blocksize, uint64_t flags, uint64_t cflags, uint64_t timeout, uint64_t conn_timeout,
    const char *backend, bool reconfigure)
{
    // 本次配置独占控制通道及其应答回调。
    struct netlink_ctx ctx;
    // 分别保存套接字列表和当前列表项的嵌套起点。
    struct nlattr *msg_attr, *msg_opt_attr;
    // 所有设备参数和数据通道描述符装进同一条消息。
    struct nl_msg *msg;
    // 遍历数据通道时分别记录下标、发送结果和当前描述符。
    int i, err, sock;
    // 先沿用请求的设备号，新建时允许内核应答覆盖它。
    uint32_t devnum = dev_num;

    // 恢复已有映射必须明确目标，不能由内核另选设备。
    if (reconfigure && dev_num < 0)
    {
        // 在分配控制资源前返回无效参数错误。
        return -NLE_INVAL;
    }

    // 建立向内核发送连接或重配置命令的通道。
    netlink_sock_alloc(&ctx);

    // 只有新建映射需要从应答中取得实际分配的设备号。
    if (!reconfigure)
    {
        // A callback we set for a response we get on send
        // 同步发送期间由回调把设备索引写回当前栈帧。
        nl_socket_modify_cb(ctx.sk, NL_CB_VALID, NL_CB_CUSTOM, netlink_status_cb, &devnum);
    }

    // 为连接命令及其嵌套属性分配消息缓冲。
    msg = nlmsg_alloc();
    // 消息分配失败时还没有可发送的设备配置。
    if (!msg)
    {
        // 先释放已建立的控制通道再退出。
        netlink_sock_free(&ctx);
        fail("Failed to allocate netlink message\n");
    }

    // 恢复映射使用重配置命令，新建映射使用连接命令。
    genlmsg_put(msg, NL_AUTO_PORT, NL_AUTO_SEQ, ctx.driver_id, 0, 0,
        reconfigure ? NBD_CMD_RECONFIGURE : NBD_CMD_CONNECT, 0);

    // 未指定设备号时省略索引，让内核选择设备。
    if (dev_num >= 0)
    {
        // 指定索引时要求内核操作该编号对应的设备。
        NLA_PUT_U32(msg, NBD_ATTR_INDEX, (uint32_t)dev_num);
    }

    // 以字节上报镜像对外提供的总容量。
    NLA_PUT_U64(msg, NBD_ATTR_SIZE_BYTES, size);
    // 以字节声明内核块设备的逻辑块大小。
    NLA_PUT_U64(msg, NBD_ATTR_BLOCK_SIZE_BYTES, blocksize);
    // 向内核声明刷新支持以及可选的只读限制。
    NLA_PUT_U64(msg, NBD_ATTR_SERVER_FLAGS, flags);
    // 传递断开销毁、最后关闭时断开等内核端行为选项。
    NLA_PUT_U64(msg, NBD_ATTR_CLIENT_FLAGS, cflags);

    // 请求超时为零时不附加该属性。
    if (timeout)
    {
        // 以秒设置内核等待单次请求的超时。
        NLA_PUT_U64(msg, NBD_ATTR_TIMEOUT, timeout);
    }

    // 连接失效超时为零时保留内核原有处理方式。
    if (conn_timeout)
    {
        // 以秒指定连接失效后等待自动断开的时间。
        NLA_PUT_U64(msg, NBD_ATTR_DEAD_CONN_TIMEOUT, conn_timeout);
    }

#ifdef NBD_ATTR_BACKEND_IDENTIFIER
    // 调用者提供后端标识时才把它加入设备配置。
    if (backend)
    {
        // Backend is an attribute useful for identication of the device
        // Also it prevents reconfiguration of the device with a different backend string
        // 随连接请求提交可供后续重配置核对的标识。
        NLA_PUT_STRING(msg, NBD_ATTR_BACKEND_IDENTIFIER, backend);
    }
#endif

    // 开始封装供内核收发块请求的数据通道列表。
    msg_attr = nla_nest_start(msg, NBD_ATTR_SOCKETS);
    // 列表头无法写入时整条配置消息都不可发送。
    if (!msg_attr)
    {
        // 转到统一清理路径释放未发送的消息。
        goto nla_put_failure;
    }

    // 逐个登记调用者提供的数据套接字，当前映射只传一个。
    for (i = 0; i < sock_size; i++)
    {
        // 为当前描述符单独创建一个嵌套列表项。
        msg_opt_attr = nla_nest_start(msg, NBD_SOCK_ITEM);
        // 无法容纳当前项时放弃整份通道配置。
        if (!msg_opt_attr)
        {
            goto nla_put_failure;
        }

        // 取出当前要交给内核的数据端点。
        sock = sockfd[i];
        // 把进程内的文件描述符编码进当前通道项。
        NLA_PUT_U32(msg, NBD_SOCK_FD, sock);

        // 封闭当前项，使下一条描述符拥有独立的属性边界。
        nla_nest_end(msg, msg_opt_attr);
    }

    // 完成通道列表后才发送整份设备配置。
    nla_nest_end(msg, msg_attr);

    // 同步等待控制请求结果，新建时有效应答可更新设备号。
    if ((err = nl_send_sync(ctx.sk, msg)) != 0)
    {
        // 发送失败也要关闭本次控制连接。
        netlink_sock_free(&ctx);
        // 把原始库错误码交给映射入口判断设备是否繁忙。
        return err;
    }

    // 内核完成配置后无需继续保留控制套接字。
    netlink_sock_free(&ctx);

    // 新建返回应答中的编号，恢复沿用原先指定的编号。
    return devnum;

// 属性写入宏和嵌套创建失败共用未发送消息的清理路径。
nla_put_failure:
    // 释放尚未交给同步发送函数的消息缓冲。
    nlmsg_free(msg);
    // 关闭控制通道后终止本次映射。
    netlink_sock_free(&ctx);
    fail("Failed to create netlink message\n");
}

// 按设备索引请求内核断开现有 NBD 映射。
static void netlink_disconnect(uint32_t dev_num)
{
    // 断开请求使用独立于数据流的控制连接。
    struct netlink_ctx ctx;
    // 断开消息只需命令头和目标设备号。
    struct nl_msg *msg;
    // 保留同步发送结果以区分内核拒绝和成功返回。
    int err;

    // 先解析 NBD 协议族以确定断开命令的目标。
    netlink_sock_alloc(&ctx);

    // 分配承载断开命令的消息。
    msg = nlmsg_alloc();
    // 没有消息缓冲时无法继续发起断开。
    if (!msg)
    {
        // 释放控制通道后报告分配失败。
        netlink_sock_free(&ctx);
        fail("Failed to allocate netlink message\n");
    }

    // 指定断开命令，不再提交容量或新的数据连接。
    genlmsg_put(msg, NL_AUTO_PORT, NL_AUTO_SEQ, ctx.driver_id, 0, 0, NBD_CMD_DISCONNECT, 0);
    // 将调用者已校验的设备号作为断开目标。
    NLA_PUT_U32(msg, NBD_ATTR_INDEX, dev_num);

    // 同步发送失败时终止命令，不能把失败报告成已断开。
    if ((err = nl_send_sync(ctx.sk, msg)) < 0)
    {
        // 退出前释放发送失败所使用的控制通道。
        netlink_sock_free(&ctx);
        fail("Failed to send netlink message %d\n", err);
    }

    // 收到成功结果后关闭本次控制连接。
    netlink_sock_free(&ctx);

    // 正常路径在这里结束，避免落入属性构造失败分支。
    return;

// 设备号属性写入失败时消息仍归当前函数持有。
nla_put_failure:
    // 释放未发送的断开消息。
    nlmsg_free(msg);
    // 关闭已连接的控制端点后退出。
    netlink_sock_free(&ctx);
    fail("Failed to create netlink message\n");
}

#undef fail

#endif

#ifndef MSG_ZEROCOPY
#define MSG_ZEROCOPY 0
#endif

const char *exe_name = NULL;

const char *help_text =
    "Vitastor NBD proxy " VITASTOR_VERSION "\n"
    "(c) Vitaliy Filippov, 2020+ (VNPL-1.1)\n"
    "\n"
    "COMMANDS:\n"
    "\n"
    "vitastor-nbd map [OPTIONS] [/dev/nbdN] (--image <image> | --pool <pool> --inode <inode> --size <size in bytes>)\n"
    "  Map an NBD device using ioctl interface. Options:\n"
    "  --nbd_timeout 0\n"
    "    Timeout for I/O operations in seconds after exceeding which the kernel stops the device.\n"
    "    Before Linux 5.19, if nbd_timeout is 0, a dead NBD device can't be removed from\n"
    "    the system at all without rebooting.\n"
    "  --nbd_max_devices 64 --nbd_max_part 3\n"
    "    Options for the \"nbd\" kernel module when modprobing it (nbds_max and max_part).\n"
    "  --logfile /path/to/log/file.txt\n"
    "    Write log messages to the specified file instead of dropping them (in background mode)\n"
    "    or printing them to the standard output (in foreground mode).\n"
    "  --dev_num N\n"
    "    Use the specified device /dev/nbdN instead of automatic selection (alternative syntax\n"
    "    to /dev/nbdN positional parameter).\n"
    "  --readonly\n"
    "    Make the device read-only.\n"
    "  --foreground 1\n"
    "    Stay in foreground, do not daemonize.\n"
    "\n"
    "vitastor-nbd unmap [--force] /dev/nbdN\n"
    "  Unmap an ioctl-mapped NBD device. Do not check if it's actually mapped if --force is specified.\n"
    "\n"
    "vitastor-nbd ls [--json]\n"
    "  List ioctl-mapped Vitastor NBD devices, optionally in JSON format.\n"
    "\n"
#ifdef HAVE_NBD_NETLINK_H
    "vitastor-nbd netlink-map [/dev/nbd<number>] (--image <image> | --pool <pool> --inode <inode> --size <size in bytes>)\n"
    "  Map a device using netlink interface. Experimental mode. Differences from 'map':\n"
    "  1) netlink-map can create new /dev/nbdN devices.\n"
    "  2) netlink-mapped devices can be unmapped only using netlink-unmap command.\n"
    "  3) netlink-mapped devices don't show up `ls` output (yet).\n"
    "  4) dead netlink-mapped devices can be 'revived' (however, old I/O may hang forever without timeout).\n"
    "  5) netlink-map supports additional options:\n"
    "     --nbd_conn_timeout 0\n"
    "       Disconnect a dead device automatically after this number of seconds.\n"
#ifdef NBD_CFLAG_DESTROY_ON_DISCONNECT
    "     --nbd_destroy_on_disconnect 1\n"
    "       Delete the nbd device on disconnect.\n"
#endif
#ifdef NBD_CFLAG_DISCONNECT_ON_CLOSE
    "     --nbd_disconnect_on_close 1\n"
    "       Disconnect the nbd device on close by last opener.\n"
#endif
    "     --readonly\n"
    "     --nbd_ro 1\n"
    "       Set device into read only mode.\n"
    "\n"
    "vitastor-nbd netlink-unmap /dev/nbdN\n"
    "  Unmap a device using netlink interface. Works with both netlink and ioctl mapped devices.\n"
    "\n"
    "vitastor-nbd netlink-revive /dev/nbdN (--image <image> | --pool <pool> --inode <inode> --size <size in bytes>)\n"
    "  Restart a dead NBD device without removing it. Supports the same options as netlink-map.\n"
    "\n"
#endif
    "Use vitastor-nbd --help <command> for command details or vitastor-nbd --help --all for all details.\n"
    "\n"
    "All usual Vitastor config options like --config_path <path_to_config> may also be specified in CLI.\n"
;

// 每个代理实例负责一台 NBD 设备与集群客户端之间的请求交接。
class nbd_proxy
{
protected:
    // 按名称映射时用它订阅镜像配置变化。
    std::string image_name;
    // 非零时固定访问该完整镜像编号，零时逐请求读取名称观察结果。
    uint64_t inode = 0;
    // 记录目标容量的字节数，运行中由观察回调更新。
    uint64_t device_size = 0;
    // 以秒保存 Netlink 模式下连接失效后的断开等待时间。
    uint64_t nbd_conn_timeout = 0;
    // 内核请求超时按秒配置，零值跳过显式设置。
    int nbd_timeout = 0;
    // 首次加载模块时请求预建的设备数量默认是六十四。
    int nbd_max_devices = 64;
    // 首次加载模块时每台设备默认配置三个分区名额。
    int nbd_max_part = 3;
    // 按名称映射时持有状态客户端登记的观察句柄。
    inode_watch_t *watch = NULL;
    // 协调观察回调与调容线程对目标容量和工作标记的访问。
    std::mutex new_size_mu;
    // 标记已有线程负责追赶容量变化，避免每次通知都启动线程。
    bool changing_size = false;
    // 保留调容线程以便再次启动或析构前等待它结束。
    std::unique_ptr<std::thread> change_thread;

    // 驱动套接字收发完成回调和集群客户端的异步工作。
    ring_loop_t *ringloop = NULL;
    // 把数据端点就绪事件和客户端定时器接入同一事件循环。
    epoll_manager_t *epmgr = NULL;
    // 接收转换后的集群操作，并通过回调交还执行结果。
    cluster_client_t *cli = NULL;
    // 每轮事件处理后尝试补交读写请求。
    ring_consumer_t consumer;

    // 前一队列供当前发送使用，后一队列暂存发送期间完成的新应答。
    std::vector<iovec> send_list, next_send_list;
    // 按两批应答的先后顺序保留原始分配地址，短写后仍可正确释放。
    std::vector<void*> to_free;
    // 保存最终选中的设备号，负值表示尚未指定或分配。
    int dev_num = -1;
    // 代理持有的数据套接字，负值阻止继续提交收发。
    int nbd_fd = -1;
    // 小段接收共用的暂存区，可在一次收包中容纳多个请求片段。
    void *recv_buf = NULL;
    // 剩余数据不足九千字节时改用固定大小的暂存区。
    int receive_buffer_size = 9000;
    // 逐段拼出当前请求头，解析后该位置可供下一条请求复用。
    nbd_request cur_req;
    // 收取非空写正文期间保留尚未交给客户端的操作。
    cluster_op_t *cur_op = NULL;
    // 指向当前请求头或写正文中下一处待填位置。
    void *cur_buf = NULL;
    // 当前接收阶段距离收齐还差的字节数。
    int cur_left = 0;
    // 区分正在拼接请求头还是接收写正文。
    int read_state = 0;
    // 累计尚未消耗的可读提示，短读或暂时无数据时扣减。
    int read_ready = 0;
    // 收发消息各自用向量数量标记是否已有操作在途。
    msghdr read_msg = { 0 }, send_msg = { 0 };
    // 描述本轮接收写入暂存区还是直接写入正文。
    iovec read_iov = { 0 };
    // 信号或设备断开后置位，供启动等待和服务循环检查。
    bool stop = false;

    std::string logfile = "/dev/null";

public:
    // 先等调容线程退出，再按依赖关系拆除客户端和事件资源。
    ~nbd_proxy()
    {
        // 只有按名称观察到容量变化后才可能创建调容线程。
        if (change_thread)
        {
            // 等待线程停止使用代理中的设备号、目标容量和互斥锁。
            change_thread->join();
            // 线程已结束，可以释放线程对象。
            change_thread.reset();
        }
        // 启动途中未创建客户端时跳过客户端清理。
        if (cli)
        {
            // 在定时器和事件环仍可用时销毁集群客户端。
            delete cli;
            cli = NULL;
        }
        // 客户端退出后才拆除事件管理器。
        if (epmgr)
        {
            // 释放接入事件环的描述符管理资源。
            delete epmgr;
            epmgr = NULL;
        }
        // 事件环由代理创建，最后解除其异步资源。
        if (ringloop)
        {
            // 此时客户端和事件管理器都已不再依赖事件环。
            delete ringloop;
            ringloop = NULL;
        }
        // 尚未进入收包阶段时没有暂存区需要释放。
        if (recv_buf)
        {
            // 归还代理为小段接收长期保留的缓冲。
            free(recv_buf);
            recv_buf = NULL;
        }
    }

    // 把命令、可选设备号及集群参数整理成统一配置对象。
    static json11::Json::object parse_args(int narg, const char *args[])
    {
        // 代理选项和下传客户端的选项共用一份配置。
        json11::Json::object cfg;
        // 按非选项参数出现的次序区分命令与目标设备。
        int pos = 0;
        // 跳过程序名，逐项解析其余参数并在需要时消费选项值。
        for (int i = 1; i < narg; i++)
        {
            if (!strcmp(args[i], "-h") || !strcmp(args[i], "--help"))
            {
                cfg["help"] = 1;
            }
            // 双横线开头的参数按命名配置项处理。
            else if (args[i][0] == '-' && args[i][1] == '-')
            {
                // 去掉选项前缀以匹配后续读取的配置键。
                const char *opt = args[i]+2;
                // 无值开关和末尾选项记为字符串一，其余选项消费下一个参数。
                cfg[opt] = !strcmp(opt, "json") || !strcmp(opt, "all") || !strcmp(opt, "readonly") ||
                    !strcmp(opt, "force") || i == narg-1 ? "1" : args[++i];
            }
            // 第一个位置参数决定执行映射还是断开等操作。
            else if (pos == 0)
            {
                // 保存命令供执行入口分派。
                cfg["command"] = args[i];
                pos++;
            }
            // 第二个位置参数允许直接提供设备路径或编号。
            else if (pos == 1)
            {
                // 与命名设备选项写入同一配置键，后出现的值覆盖前值。
                cfg["dev_num"] = args[i];
                pos++;
            }
        }
        // 将解析结果交给命令分派或映射识别逻辑。
        return cfg;
    }

    // Never fall back to /dev/nbd0 when the device name is wrong or missing
    // 校验设备号的规范十进制写法，允许自动分配时才接受缺省。
    static int get_dev_num(json11::Json cfg, bool required)
    {
        // 先区分没有传入设备和传入了无效设备名。
        if (cfg["dev_num"].is_null())
        {
            // 断开或恢复已有设备时不能省略目标。
            if (required)
            {
                fprintf(stderr, "device name or number is missing\n");
                // 缺少必需设备号时在接触内核设备前退出。
                exit(1);
            }
            // 负一交给新建映射路径触发自动选号。
            return -1;
        }
        // 统一取出位置参数或命名选项提供的设备文本。
        std::string dev = cfg["dev_num"].as_string();
        // 完整设备路径只保留编号部分，纯数字输入直接解析。
        std::string s = dev.substr(0, 8) == "/dev/nbd" ? dev.substr(8) : dev;
        // The round trip refuses signs, spaces and overflows, which would name another device
        // 按十进制转换后再用原始文本校验转换结果。
        int n = strtol(s.c_str(), NULL, 10);
        // 负号、前导零、空串或多余字符都会使编号校验失败。
        if (n < 0 || std::to_string(n) != s)
        {
            fprintf(stderr, "invalid device name: %s, expected /dev/nbdN\n", dev.c_str());
            // 拒绝继续操作可能由错误输入转换出的其他设备。
            exit(1);
        }
        // 返回可直接用于构造设备路径的非负编号。
        return n;
    }

    // 信号处理器通过这个入口请求服务循环退出。
    void request_stop()
    {
        // 只设置停止标记，后续收尾由正常执行路径完成。
        stop = true;
    }

    // 按命令选择设备映射、恢复或断开入口。
    void exec(json11::Json cfg)
    {
        if (cfg["help"].bool_value())
        {
            goto help;
        }
        // 普通映射使用内核的 ioctl 配置接口。
        if (cfg["command"] == "map")
        {
            // 关闭 Netlink 和恢复选项，启动新的设备代理。
            start(cfg, false, false);
        }
        // 普通卸载通过设备文件发出断开请求。
        else if (cfg["command"] == "unmap")
        {
            // 要求明确设备号，并把强制选项交给映射检查逻辑。
            ioctl_unmap(get_dev_num(cfg, true), cfg["force"].bool_value());
        }
#ifdef HAVE_NBD_NETLINK_H
        // 支持 Netlink 的构建可用控制消息新建映射。
        else if (cfg["command"] == "netlink-map")
        {
            // 启用 Netlink，但不要求已有设备可供恢复。
            start(cfg, true, false);
        }
        // 恢复命令复用已有设备号并重新交接数据套接字。
        else if (cfg["command"] == "netlink-revive")
        {
            // 同时开启 Netlink 和重配置模式。
            start(cfg, true, true);
        }
        // 通过协议族断开时使用设备索引定位目标。
        else if (cfg["command"] == "netlink-unmap")
        {
            // 先校验必需的设备号，再提交内核断开命令。
            netlink_disconnect(get_dev_num(cfg, true));
        }
#endif
        else if (cfg["command"] == "ls" || cfg["command"] == "list" || cfg["command"] == "list-mapped")
        {
            auto mapped = list_mapped();
            print_mapped(mapped, !cfg["json"].is_null());
        }
        else
        {
help:
            print_help(help_text, "vitastor-nbd", cfg["command"].string_value(), cfg["all"].bool_value());
            exit(0);
        }
    }

    // 通过设备文件断开映射，强制选项只放宽事前映射检查。
    void ioctl_unmap(int dev_num, bool force)
    {
        char path[64] = { 0 };
        // Check if mapped
        // 用内核公布的服务进程入口判断该设备是否已有映射。
        snprintf(path, sizeof(path), "/sys/block/nbd%d/pid", dev_num);
        // 无法访问进程入口时按未确认映射处理。
        if (access(path, F_OK) != 0)
        {
            fprintf(stderr, "/dev/nbd%d is not mapped: /sys/block/nbd%d/pid does not exist\n", dev_num, dev_num);
            // 非强制模式在检查失败后停止，不再打开设备。
            if (!force)
                exit(1);
        }
        // Run unmap
        // 把已校验的设备号转换为断开操作使用的设备路径。
        snprintf(path, sizeof(path), "/dev/nbd%d", dev_num);
        // Not O_RDWR: closing a writable descriptor makes udev rescan the device
        // 以只读方式取得控制描述符，避免可写关闭触发重新扫描。
        int r, nbd = open(path, O_RDONLY);
        // 即使指定强制断开也必须能打开目标设备。
        if (nbd < 0)
        {
            perror("open");
            exit(1);
        }
        // 要求内核终止该设备与代理之间的数据连接。
        r = ioctl(nbd, NBD_DISCONNECT);
        // 内核拒绝断开时命令以失败退出。
        if (r < 0)
        {
            perror("NBD_DISCONNECT");
            exit(1);
        }
        // 断开请求成功后释放本次打开的设备描述符。
        close(nbd);
    }

    // 确定镜像和设备参数，建立内核数据通道并持续驱动块请求。
    void start(json11::Json cfg, bool netlink, bool revive)
    {
        // Check options
        // 恢复模式必须指定设备号，普通映射可以留给后续自动选择。
        int req_dev_num = get_dev_num(cfg, revive);
        // 提供镜像名时优先从状态客户端取得编号和容量。
        if (cfg["image"].string_value() != "")
        {
            // Use image name
            // 保存名称供客户端就绪后登记观察。
            image_name = cfg["image"].string_value();
            // 用零标记动态解析模式，后续读写从观察句柄取得编号。
            inode = 0;
        }
        // 没有名称时必须由调用者提供直接映射所需的信息。
        else
        {
            // Use pool, inode number and size
            // 直接映射无法从名称观察补齐容量，拒绝零字节设备。
            if (!cfg["size"].uint64_value())
            {
                fprintf(stderr, "device size is missing\n");
                exit(1);
            }
            // 保存对内核公布的字节容量。
            device_size = cfg["size"].uint64_value();
            // 先接收可能已经包含池编号的完整镜像编号。
            inode = cfg["inode"].uint64_value();
            // 单独提供的池编号可以覆盖镜像编号中的池位。
            uint64_t pool = cfg["pool"].uint64_value();
            // 池参数为零时保留原编号已有的高位。
            if (pool)
            {
                // 保留低位镜像序号，把显式池编号写到高位。
                inode = (inode & (((uint64_t)1 << (64-POOL_ID_BITS)) - 1)) | (pool << (64-POOL_ID_BITS));
            }
            // 合并后仍缺少池编号时客户端无法定位目标存储池。
            if (!(inode >> (64-POOL_ID_BITS)))
            {
                fprintf(stderr, "pool is missing\n");
                // 在创建客户端和内核设备之前拒绝缺少池的映射。
                exit(1);
            }
        }
        // 仅在调用者未指定回写许可时使用代理的默认值。
        if (cfg["client_writeback_allowed"].is_null())
        {
            // NBD is always aware of fsync, so we allow write-back cache
            // by default if it's enabled
            // 复制配置项以便补入回写许可并保留其他客户端配置。
            auto obj = cfg.object_items();
            // 允许客户端按自身配置启用回写，后续刷新请求负责发起同步。
            obj["client_writeback_allowed"] = true;
            // 用补齐后的配置创建客户端。
            cfg = obj;
        }

        // Create client
        // 建立同时驱动内核数据通道和集群请求的异步事件环。
        ringloop = new ring_loop_t(RINGLOOP_DEFAULT_SIZE);
        // 让描述符事件和定时器复用这条事件环。
        epmgr = new epoll_manager_t(ringloop);
        // 把事件环、定时器及配置交给集群客户端建立后端访问。
        cli = cluster_client_t::create(ringloop, epmgr->tfd, cfg);
        // 动态镜像编号必须等名称索引可用后才能映射。
        if (!inode)
        {
            // Load image metadata
            // 在客户端尚未就绪且未收到停止请求时持续推进初始化。
            while (!cli->is_ready() && !stop)
            {
                // 执行已到达的元数据和连接回调。
                ringloop->loop();
                // 本轮已完成初始化或收到停止请求时跳过阻塞等待。
                if (cli->is_ready() || stop)
                    break;
                // 等待下一批可推进初始化的事件。
                ringloop->wait();
            }
            // 按名称登记观察并取得当前镜像配置副本。
            watch = cli->st_cli->watch_inode(image_name);
            // 使用观察结果中的字节容量配置内核设备。
            device_size = watch->cfg.size;
            // 名称尚未解析到编号或容量为零时拒绝建立映射。
            if (!watch->cfg.num || !device_size)
            {
                // Image does not exist
                fprintf(stderr, "Image %s does not exist\n", image_name.c_str());
                // 初始镜像不可用时退出，不等待后续同名镜像出现。
                exit(1);
            }
            // 把后续配置通知接入容量变化检查。
            watch->callback = [this](inode_watch_t*) { on_change_watch(); };
        }
        // 初始化过程中已经请求停止时不再建立内核连接。
        if (stop)
        {
            // 交由上层析构已创建的客户端和事件资源。
            return;
        }

        // cli->config contains merged config
        // 合并配置中存在设备数量限制时覆盖模块加载默认值。
        if (cli->config.find("nbd_max_devices") != cli->config.end())
        {
            // 保存首次加载模块时请求的设备数量。
            nbd_max_devices = cli->config["nbd_max_devices"].uint64_value();
        }
        // 只有显式配置分区上限时才覆盖默认值。
        if (cli->config.find("nbd_max_part") != cli->config.end())
        {
            // 把每台设备的分区上限留给模块加载入口。
            nbd_max_part = cli->config["nbd_max_part"].uint64_value();
        }
        // 从客户端合并后的配置取得请求超时选项。
        if (cli->config.find("nbd_timeout") != cli->config.end())
        {
            // 将秒数传给后续选中的内核配置接口。
            nbd_timeout = cli->config["nbd_timeout"].uint64_value();
        }
        // 连接失效等待时间只在配置存在时更新。
        if (cli->config.find("nbd_conn_timeout") != cli->config.end())
        {
            // 保存 Netlink 设备断线后等待自动断开的秒数。
            nbd_conn_timeout = cli->config["nbd_conn_timeout"].uint64_value();
        }

        // Initialize NBD
        // 两个端点分别供用户态代理和内核驱动使用。
        int sockfd[2];
        // 创建双向字节流，接收端必须自行识别请求头和写正文边界。
        if (socketpair(AF_UNIX, SOCK_STREAM, 0, sockfd) < 0)
        {
            perror("socketpair");
            // 数据通道创建失败时无法把设备请求交给代理。
            exit(1);
        }

        // 将代理端设为非阻塞，使暂时无数据能交回事件循环。
        fcntl(sockfd[0], F_SETFL, fcntl(sockfd[0], F_GETFL, 0) | O_NONBLOCK);
        // 后续收发和断开判断都使用代理端描述符。
        nbd_fd = sockfd[0];
        // 在尝试绑定设备前确保内核 NBD 模块可用。
        load_module();

        // 未提供前台选项时由后台进程持有映射。
        bool bg = cfg["foreground"].is_null();
        if (cfg["logfile"].string_value() != "")
        {
            logfile = cfg["logfile"].string_value();
        }
        // 另设通知通道把映射结果传给启动进程，避免混入块请求流。
        int notifyfd[2] = { -1, -1 };
        // 只有后台启动需要跨进程传递实际设备号。
        if (bg)
        {
            // 为启动结果单独建立一对本地套接字。
            if (socketpair(AF_UNIX, SOCK_STREAM, 0, notifyfd) < 0)
            {
                perror("socketpair");
                exit(1);
            }
            // 让启动进程等待结果，后台代理继续执行设备绑定。
            daemonize_fork(notifyfd);
            // 后台代理只保留发送映射结果的一端。
            close(notifyfd[0]);
        }

        // 按命令选择 Netlink 配置或传统设备控制路径。
        if (netlink)
        {
#ifdef HAVE_NBD_NETLINK_H
            // 保留指定编号或自动选号标记，等待内核返回实际编号。
            dev_num = req_dev_num;
            // 向内核声明代理可以接收刷新请求。
            uint64_t flags = NBD_FLAG_SEND_FLUSH;
            // 默认不附加断开销毁等客户端行为标志。
            uint64_t cflags = 0;
            // 两种只读选项只要有一个出现就请求只读设备。
            if (!cfg["readonly"].is_null() || !cfg["nbd_ro"].is_null())
                // 将只读约束加入提交给内核的设备能力。
                flags |= NBD_FLAG_READ_ONLY;
#ifdef NBD_CFLAG_DESTROY_ON_DISCONNECT
            // 构建支持且配置存在时启用断开销毁。
            if (!cfg["nbd_destroy_on_disconnect"].is_null())
                // 要求内核在断开后删除设备。
                cflags |= NBD_CFLAG_DESTROY_ON_DISCONNECT;
#endif
#ifdef NBD_CFLAG_DISCONNECT_ON_CLOSE
            // 按配置启用最后一个使用者关闭时断开连接的行为。
            if (!cfg["nbd_disconnect_on_close"].is_null())
                // 把最后关闭时断开的要求写入客户端标志。
                cflags |= NBD_CFLAG_DISCONNECT_ON_CLOSE;
#endif
            // 交出一个数据端点，按四千零九十六字节块大小新建或恢复映射。
            int err = netlink_configure(sockfd + 1, 1, dev_num, device_size, 4096, flags, cflags, nbd_timeout, nbd_conn_timeout, NULL, revive);
            // 负值表示配置失败，不能作为设备号继续使用。
            if (err < 0)
            {
                // 单独保留设备繁忙语义，其余配置错误归为输入输出失败。
                errno = (err == -NLE_BUSY ? EBUSY : EIO);
                fprintf(stderr, "netlink_configure failed: %s (code %d)\n", nl_geterror(err), err);
                // Netlink 配置失败直接退出，不进入传统接口的逐号查找。
                exit(1);
            }
            // 成功返回值就是向调用者公布的实际设备号。
            dev_num = err;
            // 内核已接收数据端点，代理关闭自己多余的那份描述符。
            close(sockfd[1]);
#else
            fprintf(stderr, "netlink support is disabled in this build\n");
            exit(1);
#endif
        }
        // 传统接口需要通过设备文件把另一端绑定到内核。
        else
        {
            // 指定编号时只尝试该设备，不自动切换到其他编号。
            if (req_dev_num >= 0)
            {
                int r;
                // 显式选号的设备首先声明支持刷新。
                uint64_t flags = NBD_FLAG_SEND_FLUSH;
                // 传统指定设备路径依据只读选项追加限制。
                if (!cfg["readonly"].is_null())
                    // 把只读标志与刷新能力一并传给设备配置进程。
                    flags |= NBD_FLAG_READ_ONLY;
                // 提前记录目标编号，供后续通知和在线调容使用。
                dev_num = req_dev_num;
                // 等待子进程报告绑定结果，任何非零错误都终止指定设备映射。
                if ((r = run_nbd(sockfd, req_dev_num, device_size, flags, nbd_timeout, bg)) != 0)
                {
                    fprintf(stderr, "run_nbd: %s\n", strerror(-r));
                    exit(1);
                }
            }
            // 没有指定编号时按序尝试可用的设备节点。
            else
            {
                // Find an unused device
                // 先取得可识别的已有映射，减少重复启动配置子进程。
                auto mapped = list_mapped();
                // 从零号设备开始探测。
                int i = 0;
                // 每轮尝试一个候选编号，成功或遇到不可恢复错误时结束。
                while (true)
                {
                    // 已识别为在用的设备不再调用内核绑定接口。
                    if (mapped.find("/dev/nbd"+std::to_string(i)) != mapped.end())
                    {
                        // 跳到下一个候选设备号。
                        i++;
                        continue;
                    }
                    // 自动选号路径只传刷新标志，没有追加指定设备路径的只读标志。
                    int r = run_nbd(sockfd, i, device_size, NBD_FLAG_SEND_FLUSH, nbd_timeout, bg);
                    // 子进程报告配置成功后停止搜索。
                    if (r == 0)
                    {
                        // 保存此次成功绑定的编号用于通知和后续调容。
                        dev_num = i;
                        break;
                    }
                    // 候选节点不存在时按没有空闲设备处理并终止搜索。
                    else if (r == -ENOENT)
                    {
                        fprintf(stderr, "No free NBD devices found\n");
                        exit(1);
                    }
                    // 内核报告设备繁忙时仍可使用原套接字尝试下一台。
                    else if (r == -EBUSY)
                    {
                        // 递增编号后重新检查已有映射和实际绑定结果。
                        i++;
                    }
                    // 其他配置错误不通过更换设备号重试。
                    else
                    {
                        fprintf(stderr, "run_nbd: %s\n", strerror(-r));
                        exit(1);
                    }
                }
            }
        }
        // 后台代理在完成绑定后才把设备号交给等待的启动进程。
        if (bg)
        {
            daemonize_reopen_stdio();
            // MSG_NOSIGNAL: a killed parent must not take the daemon down with SIGPIPE
            // 发送实际编号时抑制断开信号，启动进程退出也不终止代理。
            (void)send(notifyfd[1], &dev_num, sizeof(dev_num), MSG_NOSIGNAL);
            // 设备号只通知一次，随后关闭通知端点。
            close(notifyfd[1]);
        }
        else
            printf("/dev/nbd%d\n", dev_num);
        // Initialize read state
        // 首轮接收从固定长度的 NBD 请求头开始。
        read_state = CL_READ_HDR;
        // 为可能跨越多个协议片段的小段接收分配暂存区。
        recv_buf = malloc_or_die(receive_buffer_size);
        // 首批有效字节应填入当前请求头。
        cur_buf = &cur_req;
        // 收齐完整请求头前不能解释命令和长度。
        cur_left = sizeof(nbd_request);
        // 每轮由同一个消费者协调接收、应答和提交。
        consumer.loop = [this]()
        {
            // 根据可读提示和在途状态尝试安排下一次接收。
            submit_read();
            // 把已经完成的集群操作应答交给数据套接字。
            submit_send();
            // 集中提交本轮准备好的异步操作，具体结果由完成回调接收。
            ringloop->submit();
        };
        // 把收发调度加入事件环的消费者列表。
        ringloop->register_consumer(&consumer);
        // Add FD to epoll
        // 监听代理端的读事件及对端关闭通知，无需订阅可写事件。
        epmgr->tfd->set_fd_handler(sockfd[0], false, [this](int peer_fd, int epoll_events)
        {
            // 对端关闭优先于普通可读处理，进入设备退出路径。
            if (epoll_events & EPOLLRDHUP)
            {
                // 先让后续调度和完成回调识别出连接已失效。
                nbd_fd = -1;
                // 要求主服务循环停止接收新请求。
                stop = true;
                // Destroys this handler, so `this` can't be used after it
                // 移除当前描述符回调，避免再次分发已断开的连接。
                epmgr->tfd->set_fd_handler(peer_fd, false, NULL);
                // 利用回调参数关闭端点，不再访问已销毁的回调对象。
                close(peer_fd);
            }
            // 未收到对端关闭通知时把事件记为一次可读提示。
            else
            {
                // 累积提示以保留接收在途期间新到达的读事件。
                read_ready++;
                // 立即尝试准备接收，在途时由后续轮次接手。
                submit_read();
            }
        });
        // 持续驱动设备服务，直到停止标记被信号或断开路径置位。
        while (!stop)
        {
            // 分发异步完成事件，并运行已登记的收发消费者。
            ringloop->loop();
            // 等待下一批事件后再回到循环条件检查。
            ringloop->wait();
        }
        // 按名称映射且数据端已经断开时提前撤销观察。
        if (watch && nbd_fd < 0)
        {
            // The device is disconnected and may already be mapped by someone else
            // 从状态客户端移除并释放观察句柄，避免继续调节已断开设备的容量。
            cli->st_cli->close_watch(watch);
            // 清除本地引用，后续不再使用已释放的观察对象。
            watch = NULL;
        }
        // 退出前由客户端提交同步并驱动事件环等待回调，此处不检查同步错误。
        cli->flush();
    }

    // 收到镜像配置通知后合并容量变化，必要时启动独立调容线程。
    void on_change_watch()
    {
        // 与调容线程互斥地检查目标容量并决定是否需要启动工作。
        new_size_mu.lock();
        // 只有容量发生变化才更新目标，其他镜像属性变化不发起调容。
        if (device_size != watch->cfg.size)
        {
            // 保留更新前的工作标记，用于解锁后判断是否已有线程负责。
            bool chg = changing_size;
            // 覆盖为最新字节容量，运行中的线程会在本轮控制调用后复查。
            device_size = watch->cfg.size;
            // 在释放锁前标记调容已有人负责，避免重复启动。
            changing_size = true;
            // 等待旧线程和创建新线程都放在临界区外。
            new_size_mu.unlock();
            // 已有线程会自行读取新目标，只有此前空闲时才创建线程。
            if (!chg)
            {
                // NBD quiesces the device queue before changing device size, so we have
                // to do ioctl in a separate thread to avoid blocking the main I/O handler
                // 上次工作结束后线程对象仍可能等待回收。
                if (change_thread)
                    // 先等旧线程完全退出，再替换保存它的对象。
                    change_thread->join();
                // 将可能等待设备队列静止的调容操作移出主收发循环。
                change_thread = std::make_unique<std::thread>(&nbd_proxy::change_size, this);
            }
        }
        // 容量不变时没有新工作需要发布。
        else
            // 释放检查容量时取得的互斥锁。
            new_size_mu.unlock();
    }

    // 在独立线程中设置设备容量，若执行期间目标改变则继续追赶。
    void change_size()
    {
        // 保存本轮准备提交给内核的容量快照，单位为字节。
        uint64_t new_size = 0;
        char path[64] = { 0 };
        // 按映射成功时记录的编号定位需要调容的设备。
        snprintf(path, sizeof(path), "/dev/nbd%d", dev_num);
        // 取得可写设备描述符以提交容量变更。
        int r, nbd = open(path, O_RDWR);
        // 设备打不开时本轮无法执行调容。
        if (nbd < 0)
        {
            fprintf(stderr, "Failed to update device size: %s (code %u)\n", strerror(errno), errno);
            // 此处直接返回，调容工作标记仍保持置位。
            return;
        }
        // 读取目标容量时与镜像观察回调互斥。
        new_size_mu.lock();
        // 取得打开设备期间可能已经更新过的最新目标。
        new_size = device_size;
        // 内核控制调用可能阻塞，等待期间允许观察回调继续更新容量。
        new_size_mu.unlock();
        // 首次必须执行一次容量设置，之后由目标是否变化决定结束。
        bool done = false;
        // 每轮提交一个容量快照并在返回后核对是否还有更新。
        while (!done)
        {
            // 把当前快照的字节容量提交给内核块设备。
            r = ioctl(nbd, NBD_SET_SIZE, new_size);
            // 设置失败只报告错误，是否再执行取决于目标有没有变化。
            if (r < 0)
            {
                fprintf(stderr, "Failed to update device size: %s (code %u)\n", strerror(errno), errno);
            }
            // 重新加锁，把目标复查和工作标记清除放在同一临界区。
            new_size_mu.lock();
            // 即使本次设置失败，只要没有更新的目标也结束本轮工作。
            if (new_size == device_size)
            {
                // 阻止循环再次提交相同容量。
                done = true;
                // 允许以后到达的不同容量通知重新启动线程。
                changing_size = false;
            }
            // 若目标已变化，下一轮直接使用最新值并跳过中间变化。
            new_size = device_size;
            // 在下一次控制调用或线程退出之前释放互斥锁。
            new_size_mu.unlock();
        }
        // 调容循环结束后关闭独立打开的设备描述符。
        close(nbd);
    }

    void load_module()
    {
        if (access("/sys/module/nbd", F_OK) == 0)
        {
            return;
        }
        int r;
        // NBD module creates ALL <nbd_max_devices> devices in /dev/ when loaded
        // Kernel built-in default is 16 devices with up to 16 partitions per device which is a bit too low.
        // ...and ioctl setup method can't create additional devices.
        // netlink setup method, however, CAN create additional devices.
        if ((r = system(("modprobe nbd nbds_max="+std::to_string(nbd_max_devices)+" max_part="+std::to_string(nbd_max_part)).c_str())) != 0)
        {
            if (r < 0)
                perror("Failed to load NBD kernel module");
            else
                fprintf(stderr, "Failed to load NBD kernel module\n");
            exit(1);
        }
    }

    void daemonize_fork(int *notifyfd)
    {
        if (fork())
        {
            // Parent - wait for the device number
            close(notifyfd[1]);
            int child_dev_num = -1;
            (void)read(notifyfd[0], &child_dev_num, sizeof(child_dev_num));
            if (child_dev_num < 0)
                exit(1);
            printf("/dev/nbd%d\n", child_dev_num);
            exit(0);
        }
        setsid();
        if (fork())
            exit(0);
    }

    void daemonize_reopen_stdio()
    {
        close(0);
        close(1);
        close(2);
        open("/dev/null", O_RDONLY);
        open(logfile.c_str(), O_WRONLY|O_APPEND|O_CREAT, 0666);
        open(logfile.c_str(), O_WRONLY|O_APPEND|O_CREAT, 0666);
        if (chdir("/") != 0)
            fprintf(stderr, "Warning: Failed to chdir into /\n");
    }

    json11::Json::object list_mapped()
    {
        const char *self_filename = exe_name;
        for (int i = 0; exe_name[i] != 0; i++)
        {
            if (exe_name[i] == '/')
                self_filename = exe_name+i+1;
        }
        char path[64] = { 0 };
        json11::Json::object mapped;
        int dev_num = -1;
        int pid;
        // Not a counter: netlink devices can sit above nbds_max or above a destroyed device
        DIR *sys_block = opendir("/sys/block");
        while (sys_block)
        {
            dirent *ent = readdir(sys_block);
            if (!ent)
            {
                closedir(sys_block);
                break;
            }
            if (sscanf(ent->d_name, "nbd%d", &dev_num) != 1)
                continue;
            snprintf(path, sizeof(path), "/sys/block/nbd%d/pid", dev_num);
            std::string pid_str = read_file(path);
            if (pid_str == "")
                continue;
            if (sscanf(pid_str.c_str(), "%d", &pid) < 1)
            {
                printf("Failed to read pid from /sys/block/nbd%d/pid\n", dev_num);
                continue;
            }
            snprintf(path, sizeof(path), "/proc/%d/cmdline", pid);
            std::string cmdline = read_file(path);
            std::vector<const char*> argv;
            int last = 0;
            for (int i = 0; i < cmdline.size(); i++)
            {
                if (cmdline[i] == 0)
                {
                    argv.push_back(cmdline.c_str()+last);
                    last = i+1;
                }
            }
            if (argv.size() > 0)
            {
                const char *pid_filename = argv[0];
                for (int i = 0; argv[0][i] != 0; i++)
                {
                    if (argv[0][i] == '/')
                        pid_filename = argv[0]+i+1;
                }
                if (!strcmp(pid_filename, self_filename))
                {
                    json11::Json::object cfg = nbd_proxy::parse_args(argv.size(), argv.data());
                    if (cfg["command"] == "map" || cfg["command"] == "netlink-map")
                    {
                        cfg["interface"] = (cfg["command"] == "netlink-map") ? "netlink" : "nbd";
                        cfg.erase("command");
                        cfg["pid"] = pid;
                        mapped["/dev/nbd"+std::to_string(dev_num)] = cfg;
                    }
                }
            }
        }
        return mapped;
    }

    void print_mapped(json11::Json mapped, bool json)
    {
        if (json)
        {
            printf("%s\n", mapped.dump().c_str());
        }
        else
        {
            for (auto & dev: mapped.object_items())
            {
                printf("%s\n", dev.first.c_str());
                for (auto & k: dev.second.object_items())
                {
                    printf("%s: %s\n", k.first.c_str(), k.second.as_string().c_str());
                }
                printf("\n");
            }
        }
    }

    std::string read_file(char *path)
    {
        int fd = open(path, O_RDONLY);
        if (fd < 0)
        {
            if (errno == ENOENT)
                return "";
            auto err = "open "+std::string(path);
            perror(err.c_str());
            exit(1);
        }
        std::string r;
        while (true)
        {
            int l = r.size();
            r.resize(l + 1024);
            int rd = read(fd, (void*)(r.c_str() + l), 1024);
            if (rd <= 0)
            {
                r.resize(l);
                break;
            }
            r.resize(l + rd);
        }
        close(fd);
        return r;
    }

protected:
    // 由同一子进程配置并运行内核设备，父进程依据通知决定是否继续选号。
    int run_nbd(int sockfd[2], int dev_num, uint64_t size, uint64_t flags, unsigned timeout, bool bg)
    {
        // Check handle size
        // 请求句柄必须正好八字节，才能按固定长度原样回送。
        assert(sizeof(cur_req.handle) == 8);
        char path[64] = { 0 };
        // 独立通知通道只传递配置阶段的错误号。
        int notifyfd[2] = { 0 };
        // 在派生子进程之前建立通道，使两边都能继承端点。
        if (socketpair(AF_UNIX, SOCK_STREAM, 0, notifyfd) < 0)
        {
            // 通知通道建立失败时把负错误号交给选设备逻辑。
            return -errno;
        }
        // 让子进程承担阻塞的内核设备服务，父进程继续代理集群请求。
        pid_t child = fork();
        // 只有子进程进入设备配置和长期运行路径。
        if (!child)
        {
            // Do all NBD configuration in the child process, after the last fork.
            // Why? It's needed because there is a race condition in the Linux kernel nbd driver
            // in nbd_add_socket() - it saves `current` task pointer as `nbd->task_setup` and
            // then rechecks if the new `current` is the same. Problem is that if that process
            // is already dead, `current` may be freed and then replaced by another process
            // with the same pointer value. So the check passes and NBD allows a different process
            // to set up a device which is already set up. Proper fix would have to be done in the
            // kernel code, but the workaround is obviously to perform NBD setup from the process
            // which will then actually call NBD_DO_IT. That process stays alive during the whole
            // time of NBD device execution and the (nbd->task_setup != current) check always
            // works correctly, and we don't accidentally break previous NBD devices while setting
            // up a new device. Forking to check every device is of course rather slow, so we also
            // do an additional check by calling list_mapped() before searching for a free NBD device.
            // 配置进程只需向代理进程发送一次状态。
            close(notifyfd[0]);
            // 用本轮候选编号定位内核已经创建的设备节点。
            snprintf(path, sizeof(path), "/dev/nbd%d", dev_num);
            // 以可写方式打开设备，后续绑定和运行都使用同一描述符。
            int r, nbd = open(path, O_RDWR), qd_fd;
            // 打开失败时尚未绑定数据套接字，无需清除映射。
            if (nbd < 0)
            {
                // 把打开失败的错误号交回父进程判断是否停止搜索。
                (void)write(notifyfd[1], &errno, sizeof(errno));
                // 配置尚未开始，子进程直接退出。
                exit(1);
            }
            // 把数据通道的内核端绑定到本轮候选设备。
            r = ioctl(nbd, NBD_SET_SOCK, sockfd[1]);
            // 绑定失败时没有取得该设备的套接字所有权。
            if (r < 0)
            {
                // 只关闭本次打开的设备，避免清除其他进程已有的绑定。
                goto end_close;
            }
            // 将内核设备的逻辑块大小设为四千零九十六字节。
            r = ioctl(nbd, NBD_SET_BLKSIZE, 4096);
            // 设置块大小失败时套接字已经绑定，需要撤销。
            if (r < 0)
            {
                // 转入已绑定设备的清理路径。
                goto end_unmap;
            }
            // 按字节设置对外可见的镜像总容量。
            r = ioctl(nbd, NBD_SET_SIZE, size);
            // 设置容量失败后设备不能按目标大小服务。
            if (r < 0)
            {
                // 撤销先前成功建立的套接字绑定。
                goto end_unmap;
            }
            // 提交刷新和可选只读标志，此处没有检查控制调用的返回值。
            ioctl(nbd, NBD_SET_FLAGS, flags);
            // 只有正数超时才显式修改内核等待请求的时限。
            if (timeout > 0)
            {
                // 把请求超时秒数传给内核驱动。
                r = ioctl(nbd, NBD_SET_TIMEOUT, (unsigned long)timeout);
                // 非零超时配置失败时放弃当前设备初始化。
                if (r < 0)
                {
                    // 按已绑定状态清理设备并向父进程报告失败。
                    goto end_unmap;
                }
            }
            // Configure request size
            // 定位当前设备队列中以千字节表示的单请求上限。
            snprintf(path, sizeof(path), "/sys/block/nbd%d/queue/max_sectors_kb", dev_num);
            // 打开队列参数入口以调整最大请求大小。
            qd_fd = open(path, O_WRONLY);
            // 无法打开队列参数时按设备配置失败处理。
            if (qd_fd < 0)
            {
                // 撤销绑定并保留失败原因供父进程判断。
                goto end_unmap;
            }
            // 尝试把队列单请求上限设为三万二千七百六十八千字节。
            r = write(qd_fd, "32768", 5);
            // 写入不足五字节只产生警告，仍继续启动设备。
            if (r != 5)
            {
                fprintf(stderr, "Warning: Failed to configure max_sectors_kb\n");
            }
            // 设置尝试结束后不再持有队列参数文件。
            close(qd_fd);
            // Notify parent
            // 用零错误号表示前面的必要配置步骤已通过。
            errno = 0;
            // 先通知父进程配置结果，随后才进入长期阻塞的设备运行调用。
            (void)write(notifyfd[1], &errno, sizeof(errno));
            // 配置结果只发送一次，运行期错误不再走这条通道。
            close(notifyfd[1]);
            // 子进程关闭代理端副本，让代理退出时对端能够感知断开。
            close(sockfd[0]);
            // 后台运行的配置进程也要脱离原启动终端。
            if (bg)
            {
                daemonize_reopen_stdio();
            }
            // 由完成绑定的子进程进入内核设备服务，直到断开或发生错误。
            r = ioctl(nbd, NBD_DO_IT);
            // 运行期错误发生在成功通知之后，只在子进程本地报告。
            if (r < 0)
            {
                fprintf(stderr, "NBD device /dev/nbd%d terminated with error: %s\n", dev_num, strerror(errno));
            }
            // 内核服务返回后关闭子进程持有的数据端点。
            close(sockfd[1]);
            // 请求内核清理设备队列中遗留的请求。
            ioctl(nbd, NBD_CLEAR_QUE);
            // 清除设备与数据套接字的关联。
            ioctl(nbd, NBD_CLEAR_SOCK);
            // 清理后退出配置子进程，运行期错误不再回传父进程。
            exit(0);
    // 尚未绑定成功时只需报告失败并关闭设备。
    end_close:
            // 在关闭设备可能改变错误号之前发送原始失败原因。
            (void)write(notifyfd[1], &errno, sizeof(errno));
            // 释放本次打开的候选设备描述符。
            close(nbd);
            exit(2);
    // 绑定之后的配置失败需要额外撤销套接字关联。
    end_unmap:
            // 先回传失败步骤的错误号，避免清理调用覆盖原因。
            (void)write(notifyfd[1], &errno, sizeof(errno));
            // 释放本次已经建立的内核绑定。
            ioctl(nbd, NBD_CLEAR_SOCK);
            // 关闭设备后结束失败的配置尝试。
            close(nbd);
            exit(3);
        }
        // Parent - check status
        // 父进程关闭通知发送端，只等待子进程返回配置结果。
        close(notifyfd[1]);
        // 用于接收子进程报告的正错误号，零代表配置成功。
        int child_errno = 0;
        // 读取一次配置通知，返回值记录本次读取结果。
        int ok = read(notifyfd[0], &child_errno, sizeof(child_errno));
        // 后续服务状态不再通过配置通知通道传递。
        close(notifyfd[0]);
        // 读取返回值非零且错误号为零就进入成功路径，未核对完整读取长度。
        if (ok && !child_errno)
        {
            // 绑定成功后父进程只保留代理端，内核端由子进程持有。
            close(sockfd[1]);
            // 向设备选择逻辑报告本轮绑定成功。
            return 0;
        }
        // The map daemon serves for long, don't leave zombies of failed tries
        // 回收失败尝试的子进程，避免反复选号留下僵尸进程。
        waitpid(child, NULL, 0);
        // 把通知中的错误号取负返回，未收到错误号时该值仍为零。
        return -child_errno;
    }

    // 为当前应答队列准备一次异步发送，同一时刻只允许一批在途。
    void submit_send()
    {
        // 端点失效、没有待发数据或上一批尚未完成时都不重复提交。
        if (nbd_fd < 0 || !send_list.size() || send_msg.msg_iovlen > 0)
        {
            return;
        }
        // 从事件环取得发送所需的提交槽位。
        io_uring_sqe* sqe = ringloop->get_sqe();
        // 槽位耗尽时保留全部待发向量，留给后续消费者轮次重试。
        if (!sqe)
        {
            return;
        }
        // 取得随提交槽位一起分配的完成回调记录。
        ring_data_t* data = ((ring_data_t*)sqe->user_data);
        // 把实际发送字节数或负错误码交给发送完成处理。
        data->callback = [this](ring_data_t *data) { handle_send(data->res); };
        // 直接借用当前应答向量数组，在途期间新应答必须另存。
        send_msg.msg_iov = send_list.data();
        // 记录本批向量数，同时标明发送消息正在使用。
        send_msg.msg_iovlen = send_list.size();
        // 准备向内核端发送整批应答，由消费者统一提交到事件环。
        io_uring_prep_sendmsg(sqe, nbd_fd, &send_msg, MSG_ZEROCOPY);
    }

    // 按本次实际发送量回收完整应答并保留短写剩余区间。
    void handle_send(int result)
    {
        // 完成回调已取得发送结果，可以再次修改当前向量数组。
        send_msg.msg_iovlen = 0;
        // 连接仍有效时，除暂不可写之外的发送错误都终止代理。
        if (result < 0 && result != -EAGAIN && nbd_fd >= 0)
        {
            fprintf(stderr, "Socket disconnected: %s\n", strerror(-result));
            // 不可恢复的发送错误不再重排或补发当前应答。
            exit(1);
        }
        // 统计队首已有多少个完整应答可一次移除。
        int to_eat = 0;
        // 沿发送顺序分摊完成字节数，耗尽字节或遍历完本批即停。
        while (result > 0 && to_eat < send_list.size())
        {
            // 本次剩余发送量足以覆盖当前向量时才能释放整个应答。
            if (result >= send_list[to_eat].iov_len)
            {
                // 使用保留的原始分配地址释放缓冲，兼容此前发生过短写的向量。
                free(to_free[to_eat]);
                // 扣除当前应答实际剩余的长度，再核算下一条。
                result -= send_list[to_eat].iov_len;
                // 把完整发出的当前应答计入待删除前缀。
                to_eat++;
            }
            // 发送结果落在当前应答中间时保留尚未发送的尾部。
            else
            {
                // 把发送起点推进到第一个未发字节，原始释放地址保持不变。
                send_list[to_eat].iov_base = (uint8_t*)send_list[to_eat].iov_base + result;
                // 缩短待发长度，避免下一次重复发送已经交出的内容。
                send_list[to_eat].iov_len -= result;
                // 本次完成字节已经全部分配，后面的应答尚未发送。
                break;
            }
        }
        // 只有完整发出的前缀才能从队列中删除。
        if (to_eat > 0)
        {
            // 移除已经发送并释放的应答向量。
            send_list.erase(send_list.begin(), send_list.begin() + to_eat);
            // 同步移除对应原始地址，维持释放队列与发送顺序一致。
            to_free.erase(to_free.begin(), to_free.begin() + to_eat);
        }
        // 依次接纳上一批发送在途期间新完成的应答。
        for (int i = 0; i < next_send_list.size(); i++)
        {
            // 将新应答接在未发完的数据之后，保持字节流连续。
            send_list.push_back(next_send_list[i]);
        }
        // 向量已并入主队列，清空暂存列表供下一批发送复用。
        next_send_list.clear();
        // 短写、暂不可写或新应答到达都可能留下待发数据。
        if (send_list.size() > 0)
        {
            // 请求事件环再运行一轮消费者，继续发送剩余应答。
            ringloop->wakeup();
        }
    }

    // 根据当前接收阶段和可读提示准备一次非阻塞异步收包。
    void submit_read()
    {
        // 端点失效、没有可读提示或已有接收在途时不再安排新的接收。
        if (nbd_fd < 0 || !read_ready || read_msg.msg_iovlen > 0)
        {
            return;
        }
        // 向事件环申请本次接收的提交槽位。
        io_uring_sqe* sqe = ringloop->get_sqe();
        // 槽位暂缺时不消耗可读提示，后续轮次仍可尝试接收。
        if (!sqe)
        {
            return;
        }
        // 取得与本次接收关联的完成记录。
        ring_data_t* data = ((ring_data_t*)sqe->user_data);
        // 把返回字节数或负错误码交给协议流解析入口。
        data->callback = [this](ring_data_t *data) { handle_read(data->res); };
        // 当前阶段剩余长度小于暂存区时允许一次多读后续片段。
        if (cur_left < receive_buffer_size)
        {
            // 先把字节流收进共用缓冲，完成后再按协议边界拆分。
            read_iov.iov_base = recv_buf;
            // 使用整个暂存区容量，允许一次收齐多条小请求。
            read_iov.iov_len = receive_buffer_size;
        }
        // 剩余长度足够大时直接收进当前目标区，省去一次复制。
        else
        {
            // 从上次写正文结束的位置继续接收。
            read_iov.iov_base = cur_buf;
            // 直收长度限制在当前阶段内，不能覆盖下一条请求。
            read_iov.iov_len = cur_left;
        }
        // 消息头引用代理持有的接收向量，直到异步操作完成。
        read_msg.msg_iov = &read_iov;
        // 本次只使用一个连续区间，同时标记接收已经在途。
        read_msg.msg_iovlen = 1;
        // 准备从代理端读取内核发来的请求字节流。
        io_uring_prep_recvmsg(sqe, nbd_fd, &read_msg, 0);
    }

    // 按实际收到的字节推进请求头或写正文，并处理同一批中的后续请求。
    void handle_read(int result)
    {
        // 接收操作已返回，后续轮次可以重新安排收包。
        read_msg.msg_iovlen = 0;
        // 有效连接上的非暂时性接收错误直接终止服务。
        if (result < 0 && result != -EAGAIN && nbd_fd >= 0)
        {
            fprintf(stderr, "Socket disconnected: %s\n", strerror(-result));
            // 无法继续解析可靠的请求字节流时退出代理。
            exit(1);
        }
        // 暂时无数据或未填满接收区时消耗一次可读提示。
        if (result == -EAGAIN || result < read_iov.iov_len)
        {
            // 仅扣掉本轮提示，保留接收期间新累积的事件。
            read_ready--;
        }
        // 还有可读提示时无需等待新的描述符通知。
        if (read_ready > 0)
        {
            // 要求事件环下一轮继续尝试收包。
            ringloop->wakeup();
        }
        // 暂存区游标指向本批尚未分配给协议片段的首字节。
        void *b = recv_buf;
        // 只要还有输入且解析过程中没有断开设备，就继续拆分本批数据。
        while (result > 0 && nbd_fd >= 0)
        {
            // 使用暂存区接收时必须把字节分别复制到当前阶段的目标位置。
            if (read_iov.iov_base == recv_buf)
            {
                // 本轮最多取当前阶段所缺的字节，其余留给后续片段。
                int inc = result >= cur_left ? cur_left : result;
                // 把本段数据填入请求头或尚未收齐的写正文。
                memcpy(cur_buf, b, inc);
                // 更新当前阶段还需接收的字节数。
                cur_left -= inc;
                // 扣除已消费的输入，余量仍可能包含下一个请求。
                result -= inc;
                // 推进目标游标，使下一次复制紧接已经填入的内容。
                cur_buf = (uint8_t*)cur_buf + inc;
                // 推进暂存区游标，避免再次消费同一段输入。
                b = (uint8_t*)b + inc;
            }
            // 直接接收时字节已经写入最终位置，只需更新接收进度。
            else
            {
                // 核对直收没有越过当前阶段的目标区间。
                assert(result <= cur_left);
                // 从当前阶段剩余长度中扣除本次直收量。
                cur_left -= result;
                // 下一次接收从本次直收结束的位置继续。
                cur_buf = (uint8_t*)cur_buf + result;
                // 直收不会携带其他阶段的数据，本批已全部消费。
                result = 0;
            }
            // 当前请求头或写正文完整后才能进入下一阶段。
            if (cur_left <= 0)
            {
                // 解析完整片段并改设接收目标，循环随后继续处理暂存区余量。
                handle_finished_read();
            }
        }
    }

    // 在请求头和写正文收齐时转换协议状态，并把完整操作交给集群客户端。
    void handle_finished_read()
    {
        // 请求头阶段先辨认命令，正文阶段则已有待提交的写操作。
        if (read_state == CL_READ_HDR)
        {
            // 将网络字节序的完整命令字段转换为本机整数。
            int req_type = be32toh(cur_req.type);
            // 只有魔数正确且命令恰为断开时才按正常关闭处理。
            if (be32toh(cur_req.magic) == NBD_REQUEST_MAGIC && req_type == NBD_CMD_DISC)
            {
                // Disconnect
                // 先撤销描述符监听，避免关闭后仍收到该端点的事件。
                epmgr->tfd->set_fd_handler(nbd_fd, false, NULL);
                // 关闭本地数据端点，断开命令不构造普通应答。
                close(nbd_fd);
                // 让收包循环和后续收发调度都停止使用旧描述符。
                nbd_fd = -1;
                // 通知外层服务循环进入退出收尾。
                stop = true;
                // 断开后无需创建集群操作，也不再解析本批后续字节。
                return;
            }
            // 魔数不符或完整命令值不属于读、写、刷新时终止代理。
            if (be32toh(cur_req.magic) != NBD_REQUEST_MAGIC ||
                req_type != NBD_CMD_READ && req_type != NBD_CMD_WRITE && req_type != NBD_CMD_FLUSH)
            {
                printf("Unexpected request: magic=%x type=%x, terminating\n", cur_req.magic, req_type);
                // 无法识别的请求不尝试跳过正文或继续解析后续请求。
                exit(1);
            }
            // 保存内核提供的八字节关联标识，回包时原样复制。
            uint64_t handle = *((uint64_t*)cur_req.handle);
#ifdef DEBUG
            printf("request %jx +%x %jx\n", be64toh(cur_req.from), be32toh(cur_req.len), handle);
#endif
            // 缓冲首部预留给应答头，读写操作还会在其后分配数据区。
            void *buf = NULL;
            // 每个已识别请求单独创建集群操作，完成回调负责删除。
            cluster_op_t *op = new cluster_op_t;
            // 只有读写命令需要目标镜像、字节区间和数据向量。
            if (req_type == NBD_CMD_READ || req_type == NBD_CMD_WRITE)
            {
                // 把内核读写命令转换为客户端接受的操作码。
                op->opcode = req_type == NBD_CMD_READ ? OSD_OP_READ : OSD_OP_WRITE;
                // 直接映射使用固定编号，按名称映射取当前观察到的编号。
                op->inode = inode ? inode : watch->cfg.num;
                // 把请求起始位置从大端转换为镜像内的字节偏移。
                op->offset = be64toh(cur_req.from);
                // 把大端长度转换为本次读写的字节数。
                op->len = be32toh(cur_req.len);
                // 一次分配应答头和数据区，使成功读能连续发送头与正文。
                buf = malloc_or_die(sizeof(nbd_reply) + op->len);
                // 客户端只访问应答头之后的数据区，写入时也从这里取正文。
                op->iov.push_back((uint8_t*)buf + sizeof(nbd_reply), op->len);
            }
            // 剩余合法命令是刷新，不需要指定读写区间。
            else if (req_type == NBD_CMD_FLUSH)
            {
                // 将内核刷新转换为客户端同步操作，交由客户端协调先前写入。
                op->opcode = OSD_OP_SYNC;
                // 刷新应答只需协议头，不分配正文空间。
                buf = malloc_or_die(sizeof(nbd_reply));
            }
            // 按值保留缓冲和句柄，使请求头被复用后仍能关联正确的应答。
            op->callback = [this, buf, handle](cluster_op_t *op)
            {
#ifdef DEBUG
                printf("reply %jx e=%d\n", handle, op->retval);
#endif
                // 在预留空间中构造应答头，不覆盖已经读出的数据。
                nbd_reply *reply = (nbd_reply*)buf;
                // 按网络字节序写入内核识别应答所需的魔数。
                reply->magic = htobe32(NBD_REPLY_MAGIC);
                // 原样回送八字节句柄，内核可据此匹配异步完成的请求。
                memcpy(reply->handle, &handle, 8);
                // 负返回值转成大端正错误号，非负结果统一报告成功。
                reply->error = htobe32(op->retval < 0 ? -op->retval : 0);
                // 发送在途时另存新应答，避免扩容使正在使用的向量地址失效。
                auto & to_list = send_msg.msg_iovlen > 0 ? next_send_list : send_list;
                // 失败请求及所有非读操作都只回送应答头。
                if (op->retval < 0 || op->opcode != OSD_OP_READ)
                    // 限制发送长度，避免把写正文或失败读的数据区交给内核。
                    to_list.push_back({ .iov_base = buf, .iov_len = sizeof(nbd_reply) });
                else
                    // 成功读把应答头和请求长度对应的数据作为一个连续向量排队。
                    to_list.push_back({ .iov_base = buf, .iov_len = sizeof(nbd_reply) + (size_t)op->len });
                // 保留分配起点，直到发送完成处理确认整条应答已经发出。
                to_free.push_back(buf);
                // 应答已独立持有缓冲，集群操作对象可以立即销毁。
                delete op;
                // 让事件环再运行发送消费者，排队本身尚未把应答送达内核。
                ringloop->wakeup();
            };
            // 只有非空写请求还需要从套接字接收正文。
            if (req_type == NBD_CMD_WRITE && op->len > 0)
            {
                // 保留已填好元数据和回调的写操作，等待正文收齐。
                cur_op = op;
                // 将后续输入直接定位到客户端数据向量所指的区域。
                cur_buf = (uint8_t*)buf + sizeof(nbd_reply);
                // 本阶段必须收足请求声明的全部写入字节。
                cur_left = op->len;
                // 切换到正文阶段，下一次收齐时不再把输入解释为请求头。
                read_state = CL_READ_DATA;
            }
            // 读、刷新及零长度写没有待收正文，可以立即交给客户端。
            else
            {
                // READ, FLUSH and zero-length WRITE have no data phase
                // 清除待收正文的操作引用，避免下一条请求误用。
                cur_op = NULL;
                // 恢复请求头接收地址，准备消费同一批中可能剩余的字节。
                cur_buf = &cur_req;
                // 重新要求完整的固定长度请求头。
                cur_left = sizeof(nbd_request);
                // 先恢复头部状态，再调用可能立即执行完成回调的客户端。
                read_state = CL_READ_HDR;
                // 提交无正文操作，零长度写仍由客户端校验并可能返回无效参数。
                cli->execute(op);
            }
        }
        // 进入这里时前一条非空写请求的正文已经完整。
        else
        {
            // 按名称映射时复查当前只读属性，固定编号路径交由客户端校验。
            if (cur_op->opcode == OSD_OP_WRITE && !inode && watch->cfg.readonly)
            {
                // 把本地拒绝写入的原因设置为只读文件系统错误。
                cur_op->retval = -EROFS;
                // 复制回调后立即生成失败应答，回调会删除持有原回调的操作对象。
                std::function<void(cluster_op_t*)>(cur_op->callback)(cur_op);
            }
            // 未被观察结果拒绝的写操作可以交给集群客户端。
            else
            {
                // 提交完整写数据，启用回写时客户端可能在复制数据后立即回调。
                cli->execute(cur_op);
            }
            // 无论本地拒绝还是已经提交，都不再持有待收正文的操作。
            cur_op = NULL;
            // 下一段输入重新填入请求头缓冲。
            cur_buf = &cur_req;
            // 将剩余接收量重置为一份完整请求头的字节数。
            cur_left = sizeof(nbd_request);
            // 恢复头部解析状态，允许继续消费本批中紧随写正文的请求。
            read_state = CL_READ_HDR;
        }
    }
};

// 保存当前代理实例，供进程信号处理入口请求停止。
nbd_proxy *srv = NULL;

// 把中断和终止信号转交给代理的正常退出路径。
static void handle_sigint(int sig)
{
    // 仅在代理实例已经建立时转交停止请求。
    if (srv)
    {
        // 设置停止标记，把同步和资源释放留给服务循环及析构函数。
        srv->request_stop();
    }
}

// 创建单个设备代理，安装停止信号处理器并分派启动参数。
int main(int narg, const char *args[])
{
    setvbuf(stdout, NULL, _IONBF, 0);
    setvbuf(stderr, NULL, _IONBF, 0);
    // 保留程序名，自动选设备时用于识别同一代理已有的映射。
    exe_name = args[0];
    // 在注册信号处理器之前建立可接收停止请求的代理实例。
    srv = new nbd_proxy();
    // 让终端中断请求代理结束事件循环。
    signal(SIGINT, handle_sigint);
    // 让进程终止信号复用同一停止入口。
    signal(SIGTERM, handle_sigint);
    // 解析命令行并进入对应的映射服务或设备控制路径。
    srv->exec(nbd_proxy::parse_args(narg, args));
    // 命令正常返回后等待调容线程并释放客户端与事件资源。
    delete srv;
    // 正常执行路径向启动方返回成功状态。
    return 0;
}
