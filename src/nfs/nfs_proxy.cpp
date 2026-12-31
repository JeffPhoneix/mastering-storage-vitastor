// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// NFS proxy entrypoint, common for both pseudo-FS and Vitastor-KV based FS

#define _XOPEN_SOURCE
#include <limits.h>

#include <netinet/tcp.h>
#include <sys/epoll.h>
#include <sys/wait.h>
#include <sys/stat.h>
#include <sys/sysmacros.h>
#include <unistd.h>
#include <libgen.h>
#include <fcntl.h>
#include <signal.h>

#include "proto/nfs.h"
#include "proto/rpc.h"
#include "proto/portmap.h"

#include "addr_util.h"
#include "str_util.h"
#include "json_util.h"
#include "nfs_proxy.h"
#include "nfs_kv.h"
#include "nfs_block.h"
#include "nfs_common.h"
#include "cli.h"

// 为镜像统计订阅分配独立编号，便于与集群其他监听区分。
#define ETCD_INODE_STATS_WATCH_ID 101
// 存储池统计使用另一个编号，与镜像统计共用监听连接。
#define ETCD_POOL_STATS_WATCH_ID 102

// 保存入口程序的短名，供参数解析区分普通服务和挂载助手。
const char *exe_name = NULL;

// 服务主循环返回后，按依赖关系释放后端、集群客户端和事件循环。
nfs_proxy_t::~nfs_proxy_t()
{
#ifdef WITH_RDMACM
    // 启用 RDMA 的构建先撤销代理持有的传输上下文。
    destroy_rdma();
#endif
    // Destroy the client
    // 只有启用了 KV 文件系统才需要清理它的运行状态。
    if (kvfs)
    {
        // 在数据库和集群客户端仍可用时销毁 KV 文件系统对象。
        delete kvfs;
        kvfs = NULL;
    }
    // 块模式单独持有镜像句柄与目录索引。
    if (blockfs)
    {
        // 释放伪文件系统维护的镜像映射。
        delete blockfs;
        blockfs = NULL;
    }
    // KV 初始化创建的数据库包装对象由代理负责销毁。
    if (db)
    {
        // 先释放依赖集群客户端的数据库对象。
        delete db;
        db = NULL;
    }
    // 管理操作辅助对象与文件系统共用客户端和事件循环。
    if (cmd)
    {
        // 在释放共享资源前结束管理操作辅助对象的生命周期。
        delete cmd;
        cmd = NULL;
    }
    // 初始化未创建集群客户端时跳过同步收尾。
    if (cli)
    {
        // 通过仍在工作的事件循环等待客户端同步回调。
        cli->flush();
        // 同步调用返回后释放集群客户端。
        delete cli;
        cli = NULL;
    }
    // 客户端退出后再拆除文件描述符和定时器管理器。
    if (epmgr)
    {
        // 解除事件管理器对底层循环的依赖。
        delete epmgr;
        epmgr = NULL;
    }
    // 最后释放支撑异步请求的环形队列。
    if (ringloop)
    {
        delete ringloop;
        ringloop = NULL;
    }
}

static const char* help_text =
    "Vitastor NFS 3.0 proxy " VITASTOR_VERSION "\n"
    "(c) Vitaliy Filippov, 2021+ (VNPL-1.1)\n"
    "\n"
    "vitastor-nfs (--fs <NAME> | --block) [-o <OPT>] mount <MOUNTPOINT>\n"
    "  Start local filesystem server and mount file system to <MOUNTPOINT>.\n"
    "  Use regular `umount <MOUNTPOINT>` to unmount the FS.\n"
    "  The server will be automatically stopped when the FS is unmounted.\n"
    "  -o|--options <OPT>\n"
    "    Pass additional NFS mount options (ex.: -o async).\n"
    "  --readahead <SIZE>\n"
    "    Set Linux FS readahead to <SIZE>. Default is 128 KB, larger values\n"
    "    increase sequential read speed (try --readahead 2M).\n"
    "\n"
    "vitastor-nfs (--fs <NAME> | --block) start\n"
    "  Start network NFS server. Options:\n"
    "  --bind <IP>\n"
    "    bind service to <IP> address (default 0.0.0.0)\n"
    "  --port <PORT>\n"
    "    use port <PORT> for NFS services (default is 2049)\n"
    "    specify \"auto\" to auto-select and print port\n"
    "  --portmap 0\n"
    "    do not listen on port 111 (portmap/rpcbind, listening requires root)\n"
    "  --nfs_max_ops_per_client 32\n"
    "    maximum inflight operations per 1 NFS client\n"
    "  --nfs_max_bytes_per_client 67108864\n"
    "    maximum inflight received bytes per 1 NFS client\n"
#ifdef WITH_RDMACM
    "  --nfs_rdma <PORT>\n"
    "    enable NFS-RDMA at RDMA-CM port <PORT> (you can try 20049)\n"
    "    if RDMA is enabled and --port is set to 0, TCP will be disabled\n"
    "  --nfs_rdma_send 1024\n"
    "    maximum RDMA send operation count (should be larger than iodepth)\n"
    "  --nfs_rdma_alloc 1M\n"
    "    RDMA memory allocation rounding\n"
    "  --nfs_rdma_gc 64M\n"
    "    maximum unused (pooled) RDMA buffers\n"
#endif
    "\n"
    "vitastor-nfs --fs <NAME> upgrade\n"
    "  Upgrade FS metadata. Can be run online, but server(s) should be restarted\n"
    "  after upgrade.\n"
    "\n"
    "vitastor-nfs --fs <NAME> defrag [OPTIONS] [--dry-run]\n"
    "  Defragment volumes used for small file storage having more than <defrag_percent> %%\n"
    "  of data removed. Can be run online.\n"
    "  In VitastorFS, small files are stored in large \"volumes\" / \"shared inodes\" one\n"
    "  after another. When you delete or extend such files, they are moved and garbage is left\n"
    "  behind. Defragmentation removes garbage and moves data still in use to new volumes.\n"
    "  Options:\n"
    "  --volume_untouched 86400\n"
    "    Defragment volumes last appended to at least this number of seconds ago\n"
    "  --defrag_percent 50\n"
    "    Defragment volumes with at least this %% of removed data\n"
    "  --defrag_block_count 16\n"
    "    Read this number of pool blocks at once during defrag\n"
    "  --defrag_iodepth 16\n"
    "    Move up to this number of files in parallel during defrag\n"
    "  --trace\n"
    "    Print verbose defragmentation status\n"
    "  --dry-run\n"
    "    Skip modifications, only print status\n"
    "  --recalc-stats\n"
    "    Recalculate all volume statistics\n"
    "  --include-empty\n"
    "    Include old and empty volumes; make sure to restart NFS servers before using it\n"
    "  --no-rm\n"
    "    Move, but do not delete data\n"
    "\n"
    "OPTIONS:\n"
    "  --fs <NAME>       use VitastorFS with metadata in image <NAME>\n"
    "  --block           use pseudo-FS presenting images as files\n"
    "  --pool <POOL>     use <POOL> as default pool for new files\n"
    "  --subdir <DIR>    export <DIR> instead of root directory (pseudo-FS only)\n"
    "  --nfspath <PATH>  set NFS export path to <PATH> (default is /)\n"
    "  --pidfile <FILE>  write process ID to the specified file\n"
    "  --logfile <FILE>  log to the specified file\n"
    "  --enforce 1       enforce permissions at the server side (default is disabled)\n"
    "  --foreground 1    stay in foreground, do not daemonize\n"
    "  --trace           trace all NFS requests\n"
    "\n"
    "NFS proxy is stateless if you use immediate_commit=all in your cluster and if\n"
    "you do not use client_enable_writeback=true, so you can freely use multiple\n"
    "NFS proxies with L3 load balancing in this case.\n"
    "\n"
    "Example start and mount commands for a custom NFS port:\n"
    "  vitastor-nfs start --block --etcd_address 192.168.5.10:2379 --portmap 0 --port 2050 --pool testpool\n"
    "  mount localhost:/ /mnt/ -o port=2050,mountport=2050,nfsvers=3,soft,sync,nolock,tcp\n"
    "Or just:\n"
    "  vitastor-nfs mount --block --pool testpool /mnt/\n"
;

static const char* mount_helper_help =
    "VitastorFS mount helper " VITASTOR_VERSION "\n"
    "(c) Vitaliy Filippov, 2021+ (VNPL-1.1)\n"
    "\n"
    "mount -t vitastorfs <FSNAME> <MOUNTPOINT> -o <OPTS>\n"
    "mount -t vitastorblk none <MOUNTPOINT> -o <OPTS>\n"
    "  Start local filesystem server and mount VitastorFS <FSNAME> or pseudo-FS to <MOUNTPOINT>.\n"
    "  Use regular `umount <MOUNTPOINT>` to unmount the FS.\n"
    "  The server will be automatically stopped when the FS is unmounted.\n"
    "  -o <OPTS>\n"
    "    Additional comma-separated Vitastor and NFS mount options (mixed).\n"
    "    Options are treated as NFS options if they do not start with --, pool=, readahead=,\n"
    "    or if they do not contain = or _. Other options are treated as Vitastor options.\n"
    "    Example: -o async,hard,pool=fspool,readahead=2M,--config_path=/etc/vitastor.conf\n"
    "\n"
    "Example /etc/fstab entries:\n"
    "  myfs /S vitastorfs pool=fspool,readahead=2M,--etcd_address=10.0.2.15:2379,soft,sync 0 0\n"
    "  none /mnt/blk vitastorblk pool=ecpool 0 0\n"
;

// 把服务入口和挂载助手的参数统一成后端初始化所需的配置。
json11::Json::object nfs_proxy_t::parse_args(int narg, const char *args[])
{
    // 按配置键保存服务、集群和挂载选项。
    json11::Json::object cfg;
    // 单独保留位置参数，以便按入口解释命令和挂载点。
    std::vector<std::string> cmd;
    // 从程序名之后逐项读取，带值选项会额外消费下一项。
    for (int i = 1; i < narg; i++)
    {
        if (!strcmp(args[i], "-h") || !strcmp(args[i], "--help"))
        {
            printf("%s", help_text);
            exit(0);
        }
        // 允许多次提供挂载参数，稍后按逗号分隔处理。
        else if (!strcmp(args[i], "-o") || !strcmp(args[i], "--options"))
        {
            // 挂载选项缺少参数时直接结束解析。
            if (i >= narg-1)
            {
                printf("%s", help_text);
                exit(0);
            }
            // 取出此前累计的挂载选项，避免后一次覆盖前一次。
            const std::string & old = cfg["options"].string_value();
            // 用逗号连接多组选项并保留用户给出的顺序。
            cfg["options"] = old != "" ? old+","+args[i+1] : args[i+1];
            // 跳过已经作为选项值消费的参数。
            i++;
        }
        // 带双横线的参数进入代理或集群配置。
        else if (args[i][0] == '-' && args[i][1] == '-')
        {
            // 去掉选项前缀后再判断是否需要读取参数值。
            const char *opt = args[i]+2;
            // 配置键统一用下划线，已知开关及末尾无值选项记为开启。
            cfg[str_replace(opt, "-", "_")] = !strcmp(opt, "json") || !strcmp(opt, "block") ||
                !strcmp(opt, "dry-run") || !strcmp(opt, "recalc-stats") || !strcmp(opt, "trace") ||
                !strcmp(opt, "include-empty") || !strcmp(opt, "no-rm") || i == narg-1 ? "1" : args[++i];
        }
        else
        {
            // 其余参数留给后续的命令或挂载助手分支。
            cmd.push_back(args[i]);
        }
    }
    // 挂载助手按设备名和挂载点解释位置参数。
    if (!strcmp(exe_name, "mount.vitastorfs") || !strcmp(exe_name, "mount.vitastorblk"))
    {
        // 缺少挂载源或目标目录时拒绝启动。
        if (cmd.size() < 2)
        {
            fprintf(stderr, "%s", mount_helper_help);
            exit(1);
        }
        // 文件系统助手把第一个位置参数当作元数据镜像名。
        if (!strcmp(exe_name, "mount.vitastorfs"))
            cfg["fs"] = cmd[0];
        else
            // 块设备助手选择把镜像展示为文件的伪文件系统。
            cfg["block"] = "1";
        // 两个助手都从第二个位置参数取得本地挂载目录。
        cfg["mount"] = cmd[1];
        // 逐个拆分混合选项，提取需要交给代理的配置。
        for (auto & opt: explode(",", cfg["options"].string_value(), true))
        {
            // 只在第一个等号处分开键和值。
            auto eq = opt.find("=");
            // 无等号的挂载开关留给系统挂载程序处理。
            if (eq == std::string::npos)
                continue;
            // 取出选项名，用于区分代理配置和普通挂载参数。
            auto optname = opt.substr(0, eq);
            // 保留等号后面的完整配置值。
            auto optval = opt.substr(eq+1);
            // 显式标记的代理参数允许使用带横线的长选项名。
            if (optname.substr(0, 2) == "--")
                // 去掉显式标记并转换为配置对象使用的键名。
                cfg[str_replace(optname.substr(2), "-", "_")] = optval;
            // 默认存储池是无需额外标记的代理选项。
            else if (optname == "pool")
                cfg["pool"] = optval;
            // 预读大小由代理在挂载成功后设置。
            else if (optname == "readahead")
                cfg["readahead"] = optval;
            // 含下划线的键值对也作为 Vitastor 配置传入。
            else if (optname.find("_") != std::string::npos)
                cfg[optname] = optval;
        }
        // 助手已确定后端和挂载点，无需再解析服务子命令。
        return cfg;
    }
    // 普通入口至少要提供块模式或文件系统配置。
    if (cfg.find("block") == cfg.end() && cfg.find("fs") == cfg.end())
    {
        fprintf(stderr, "Specify one of --block or --fs NAME. Use vitastor-nfs --help for details\n");
        // 未指定任何后端时终止启动。
        exit(1);
    }
    // 本地挂载命令必须同时给出目标目录。
    if (cmd.size() >= 2 && cmd[0] == "mount")
    {
        // 挂载点非空会使服务改为仅监听本机。
        cfg["mount"] = cmd[1];
    }
    // 网络服务沿用已有配置，无需添加挂载点。
    else if (cmd.size() >= 1 && cmd[0] == "start")
    {
    }
    else if (cmd.size() >= 1 && (cmd[0] == "upgrade" || cmd[0] == "defrag") && cfg["fs"].string_value() != "")
    {
        cfg["cmd"] = cmd[0];
    }
    else
    {
        printf("%s", help_text);
        exit(1);
    }
    // 把整理后的配置交给代理运行入口。
    return cfg;
}

// 初始化文件系统和网络服务，并持续驱动异步请求直到收到停止标记。
void nfs_proxy_t::run(json11::Json cfg)
{
    timespec tv;
    // 读取实时时钟，为本次服务实例生成写入校验值。
    clock_gettime(CLOCK_REALTIME, &tv);
    // 把秒和纳秒合成随机数生成器的种子。
    srand48(tv.tv_sec*1000000000 + tv.tv_nsec);
    // 拼出供写入和提交回复共用的服务实例标识。
    server_id = (uint64_t)lrand48() | ((uint64_t)lrand48() << 31) | ((uint64_t)lrand48() << 62);
    // Parse options
    // 挂载目录是否为空决定使用本地挂载还是独立服务模式。
    mountpoint = cfg["mount"].string_value();
    // 未指定预读大小时保留不修改系统设置的哨兵值。
    if (!cfg["readahead"].is_null())
        // 将带容量单位的预读参数换算成字节。
        readahead = parse_size(cfg["readahead"].string_value());
    if (cfg["logfile"].string_value() != "")
        logfile = cfg["logfile"].string_value();
    pidfile = cfg["pidfile"].string_value();
    trace = cfg["log_level"].uint64_value() > 5 || cfg["trace"].uint64_value() > 0;
    // 先读取用户指定的监听地址，本地挂载稍后会覆盖它。
    bind_address = cfg["bind"].string_value();
    // 没有显式绑定地址时监听所有 IPv4 接口。
    if (bind_address == "")
        bind_address = "0.0.0.0";
    // 保存默认池名称，等待集群配置就绪后解析成池编号。
    default_pool = cfg["pool"].as_string();
    // 读取每条连接允许占用的接收缓冲字节阈值。
    nfs_max_bytes_per_client = cfg["nfs_max_bytes_per_client"].uint64_value();
    // 未设置或设为零时采用 64 MiB。
    if (!nfs_max_bytes_per_client)
        nfs_max_bytes_per_client = 64*1048576;
    // 读取每条连接的在途请求数阈值。
    nfs_max_ops_per_client = cfg["nfs_max_ops_per_client"].uint64_value();
    // 运行配置为零时采用 64 个请求，覆盖类中的初始值。
    if (!nfs_max_ops_per_client)
        nfs_max_ops_per_client = 64;
    // 除非显式关闭，否则另开端口提供端口映射服务。
    portmap_enabled = !json_is_false(cfg["portmap"]);
    // 只有显式开启时才让支持权限检查的后端执行服务端校验。
    enforce_perms = json_is_true(cfg["enforce"]);
    // 将 TCP 端口限制在低 16 位。
    nfs_port = cfg["port"].uint64_value() & 0xffff;
#ifdef WITH_RDMACM
    // 支持 RDMA 时独立读取连接管理端口。
    nfs_rdma_port = cfg["nfs_rdma"].uint64_value() & 0xffff;
#endif
    // Allow RDMA-only mode if port is explicitly set to 0
    // Allow port auto-selection in server mode if explicitly set to --port auto
    // 区分要求系统分配端口和普通数值零。
    nfs_port_auto = cfg["port"] == "auto";
    // 数值端口为零时结合自动选端口标记及 RDMA 配置决定监听方式。
    if (!nfs_port)
        // 自动选择保留零，显式零且启用 RDMA 时禁用 TCP，其余使用 2049。
        nfs_port = nfs_port_auto ? 0 : (!cfg["port"].is_null() && nfs_rdma_port ? -1 : 2049);
#ifdef WITH_RDMACM
    // 读取每条 RDMA 连接可提交的发送工作请求数。
    nfs_rdma_max_send = cfg["nfs_rdma_send"].uint64_value();
    // 未配置发送队列深度时使用 1024。
    if (!nfs_rdma_max_send)
        nfs_rdma_max_send = 1024;
    // 读取 RDMA 内存分配的字节取整粒度。
    nfs_rdma_alloc = cfg["nfs_rdma_alloc"].uint64_value();
    // 取整粒度为零时按 1 MiB 分配。
    if (!nfs_rdma_alloc)
        nfs_rdma_alloc = 1048576;
    // 读取 RDMA 分配器允许保留的闲置缓冲字节数。
    nfs_rdma_gc = cfg["nfs_rdma_gc"].uint64_value();
    // 运行配置为零时将闲置缓冲阈值设为 64 MiB。
    if (!nfs_rdma_gc)
        nfs_rdma_gc = 64*1048576;
#endif
    // 读取挂载服务向客户端公布的导出路径。
    export_root = cfg["nfspath"].string_value();
    // 未指定导出路径时使用根目录。
    if (!export_root.size())
        export_root = "/";
    // 只有用户未设置写回许可时才补入代理默认值。
    if (cfg["client_writeback_allowed"].is_null())
    {
        // NFS is always aware of fsync, so we allow write-back cache
        // by default if it's enabled
        // 复制配置对象，以便向集群客户端传递补充后的选项。
        auto obj = cfg.object_items();
        // 允许客户端使用已启用的写回缓存，提交请求负责触发同步。
        obj["client_writeback_allowed"] = true;
        // 后续创建客户端时使用更新后的配置。
        cfg = obj;
    }
    // 本地挂载使用私有监听端口并跟踪卸载状态。
    if (mountpoint != "")
    {
        // 只允许本机通过回环地址访问该挂载服务。
        bind_address = "127.0.0.1";
        // 让系统为本次挂载分配空闲 TCP 端口。
        nfs_port = 0;
        // 挂载程序直接使用实际端口，无需单独监听端口映射服务。
        portmap_enabled = false;
        // 最后一条连接关闭后允许检查本地挂载是否已消失。
        exit_on_umount = true;
    }
    // 保留混合挂载参数，交给挂载子进程筛选。
    mountopts = cfg["options"].string_value();
    // 非空文件系统名选择 KV 后端，空名称选择块后端。
    fsname = cfg["fs"].string_value();
    // Create client
    // 创建承载网络和集群异步操作的事件循环。
    ringloop = new ring_loop_t(RINGLOOP_DEFAULT_SIZE);
    // 将套接字事件和定时器接入同一个循环。
    epmgr = new epoll_manager_t(ringloop);
    // 用共享循环和配置创建集群客户端，后续通过它提交块操作。
    cli = cluster_client_t::create(ringloop, epmgr->tfd, cfg);
    // 为镜像管理操作创建可复用的命令执行对象。
    cmd = new cli_tool_t();
    // 管理操作也由代理主循环驱动。
    cmd->ringloop = ringloop;
    // 让管理操作复用代理的事件管理器。
    cmd->epmgr = epmgr;
    // 管理操作与 NFS 数据请求共享集群连接和元数据。
    cmd->cli = cli;
    // 在启动监听前安装镜像及存储池统计回调。
    watch_stats();
    // Init Pseudo-FS before starting client because it depends on inode_change_hook
    // 没有元数据镜像名时提前安装块后端的镜像变更钩子。
    if (fsname == "")
    {
        // 为镜像文件和虚拟目录建立独立状态。
        blockfs = new block_fs_state_t();
        // 注册镜像变更回调，使初次加载也能建立文件句柄索引。
        blockfs->init(this, cfg);
    }
    // Load image metadata
    // 等待集群元数据可用，同时允许停止请求中断初始化。
    while (!cli->is_ready() && !finished)
    {
        // 推进配置加载和已经到达的异步完成事件。
        ringloop->loop();
        // 回调可能刚使客户端就绪或请求退出，等待前再次检查。
        if (cli->is_ready() || finished)
            break;
        // 尚未达到启动条件时等待下一批事件。
        ringloop->wait();
    }
    // 初始化期间收到停止请求就不再创建监听服务。
    if (finished)
    {
        return;
    }
    // Check default pool
    // 在已有存储池配置中确认新文件使用的默认池。
    check_default_pool();
    // Daemonize before initializing messenger and RDMA because otherwise RDMA doesn't survive fork()
    // 只有未指定前台运行且没有维护任务时才转入后台。
    bool bg = cfg["foreground"].is_null() && cfg["cmd"].is_null();
    int notifyfd[2] = { -1, -1 };
    if (bg)
    {
        if (socketpair(AF_UNIX, SOCK_STREAM, 0, notifyfd) < 0)
        {
            perror("socketpair");
            exit(1);
        }
        daemonize_fork(notifyfd);
        close(notifyfd[0]);
    }
    // Init VitastorFS after starting client because it depends on loaded inode configuration
    // KV 后端依赖已经加载的镜像配置。
    if (fsname != "")
    {
        // 为指定的元数据镜像创建文件系统状态。
        kvfs = new kv_fs_state_t();
        // 打开 KV 元数据并建立后续文件操作所需的上下文。
        kvfs->init(this, cfg);
    }
    // 没有维护子命令时才对外提供 NFS 服务。
    if (cfg["cmd"].is_null())
    {
        // 建立监听、注册 RPC 服务并按需完成本地挂载。
        run_server(cfg);
    }
    else if (cfg["cmd"] == "defrag")
    {
        kvfs->defrag_all(cfg, [this](int res) { finished = true; });
    }
    else if (cfg["cmd"] == "upgrade")
    {
        kvfs->upgrade_db([this](int res) { finished = true; });
    }
    if (bg)
    {
        daemonize_reopen_stdio();
        int ok = 0;
        (void)write(notifyfd[1], &ok, sizeof(ok));
        close(notifyfd[1]);
    }
    // 持续处理连接、集群请求和回调，直到服务被标记为结束。
    while (!finished)
    {
        // 分发已完成的异步操作并推进后续提交。
        ringloop->loop();
        // 等待下一次网络、定时器或存储完成事件。
        ringloop->wait();
    }
}

// 为信号处理入口提供请求主循环退出的轻量操作。
void nfs_proxy_t::request_stop()
{
    // 设置退出条件，由运行循环在检查时结束。
    finished = true;
}

// 配置 NFS、挂载和端口映射服务共用的请求入口。
void nfs_proxy_t::run_server(json11::Json cfg)
{
    // 仅在未选择纯 RDMA 模式时创建 NFS TCP 监听套接字。
    if (nfs_port != -1)
    {
        // Create NFS socket and add it to epoll
        // 以 128 的等待队列长度绑定端口，并取回系统实际分配的端口号。
        int nfs_socket = create_and_bind_socket(bind_address, nfs_port, 128, &listening_port);
        // 把监听套接字设为非阻塞，便于一次接收所有待建连接。
        fcntl(nfs_socket, F_SETFL, fcntl(nfs_socket, F_GETFL, 0) | O_NONBLOCK);
        // 把监听事件交给代理的文件描述符管理器。
        epmgr->tfd->set_fd_handler(nfs_socket, false, [this](int nfs_socket, int epoll_events)
        {
            // 监听端发生对端关闭事件时终止服务。
            if (epoll_events & EPOLLRDHUP)
            {
                fprintf(stderr, "Listening portmap socket disconnected, exiting\n");
                exit(1);
            }
            else
            {
                // 从 NFS 监听队列取出等待建立的连接。
                do_accept(nfs_socket);
            }
        });
        if (nfs_port_auto)
        {
            printf("Port: %d\n", listening_port);
        }
    }
    else
    {
        // 没有 TCP 监听时将 RDMA 端口作为服务登记端口。
        listening_port = nfs_rdma_port;
    }
    // Self-register portmap and NFS
    // 登记第二版端口映射服务，供客户端按程序号查询。
    pmap.reg_ports.insert((portmap_id_t){
        .prog = PMAP_PROGRAM,
        .vers = PMAP_V2,
        // 独立映射服务使用 111，否则公布共用的服务端口。
        .port = (unsigned)(portmap_enabled ? 111 : listening_port),
        .owner = "portmapper-service",
        .addr = portmap_enabled ? "0.0.0.0.0.111" : ("0.0.0.0.0."+std::to_string(listening_port)),
    });
    // 同时登记第三版映射服务以支持地址查询。
    pmap.reg_ports.insert((portmap_id_t){
        .prog = PMAP_PROGRAM,
        .vers = PMAP_V3,
        .port = (unsigned)(portmap_enabled ? 111 : listening_port),
        .owner = "portmapper-service",
        .addr = portmap_enabled ? "0.0.0.0.0.111" : ("0.0.0.0.0."+std::to_string(listening_port)),
    });
    // 将第三版 NFS 程序映射到当前实际服务端口。
    pmap.reg_ports.insert((portmap_id_t){
        .prog = NFS_PROGRAM,
        .vers = NFS_V3,
        .port = (unsigned)listening_port,
        .owner = "nfs-server",
        .addr = "0.0.0.0.0."+std::to_string(listening_port),
    });
    // 挂载协议与文件访问协议共用同一个服务端口。
    pmap.reg_ports.insert((portmap_id_t){
        .prog = MOUNT_PROGRAM,
        .vers = MOUNT_V3,
        .port = (unsigned)listening_port,
        .owner = "rpc.mountd",
        .addr = "0.0.0.0.0."+std::to_string(listening_port),
    });
    // 启用独立端口映射时才额外监听固定端口。
    if (portmap_enabled)
    {
        // Create portmap socket and add it to epoll
        // 在相同绑定地址上为端口查询建立监听套接字。
        int portmap_socket = create_and_bind_socket(bind_address, 111, 128, NULL);
        // 监听队列读空后应立即返回事件循环。
        fcntl(portmap_socket, F_SETFL, fcntl(portmap_socket, F_GETFL, 0) | O_NONBLOCK);
        // 通过同一事件管理器接收端口查询连接。
        epmgr->tfd->set_fd_handler(portmap_socket, false, [this](int portmap_socket, int epoll_events)
        {
            // 映射监听端关闭时退出，避免继续公布失效入口。
            if (epoll_events & EPOLLRDHUP)
            {
                fprintf(stderr, "Listening portmap socket disconnected, exiting\n");
                exit(1);
            }
            else
            {
                // 端口查询连接也使用统一的 RPC 客户端对象。
                do_accept(portmap_socket);
            }
        });
    }
#ifdef WITH_RDMACM
    // 只有配置了非零 RDMA 端口才启动相应传输。
    if (nfs_rdma_port)
    {
        // 传入请求深度、发送队列上限和内存池容量参数创建 RDMA 上下文。
        rdma_context = create_rdma(bind_address, nfs_rdma_port, nfs_max_ops_per_client, nfs_rdma_max_send, nfs_rdma_alloc, nfs_rdma_gc);
    }
#endif
    // 本地模式需等实际服务端口确定后才能挂载。
    if (mountpoint != "")
    {
        // 启动系统挂载程序，同时继续响应它发起的 RPC。
        mount_fs();
    }
    if (pidfile != "")
    {
        write_pid();
    }
}

// 在集群监听启动时取得统计快照，再从下一修订号接收增量。
void nfs_proxy_t::watch_stats()
{
    // 启动监听钩子必须尚未被其他使用者占用。
    assert(cli->st_cli->on_start_watcher_hook == NULL);
    // 每次启动监听时都发起统计数据的初始读取。
    cli->st_cli->on_start_watcher_hook = [this](http_co_t *etcd_watch_ws)
    {
        // 在同一事务中读取镜像和池统计，取得共同的修订号。
        cli->st_cli->etcd_txn_slow(json11::Json::object {
            { "success", json11::Json::array {
                json11::Json::object {
                    { "request_range", json11::Json::object {
                        // 镜像统计范围从该前缀本身开始。
                        { "key", base64_encode(cli->st_cli->etcd_prefix+"/inode/stats/") },
                        // 用紧邻前缀之后的键作为排他上界，覆盖所有镜像统计项。
                        { "range_end", base64_encode(cli->st_cli->etcd_prefix+"/inode/stats0") },
                    } }
                },
                json11::Json::object {
                    { "request_range", json11::Json::object {
                        // 第二个范围查询读取各存储池的容量统计。
                        { "key", base64_encode(cli->st_cli->etcd_prefix+"/pool/stats/") },
                        // 池统计上界排除相邻的其他键空间。
                        { "range_end", base64_encode(cli->st_cli->etcd_prefix+"/pool/stats0") },
                    } }
                },
            } },
        // 事务回调直接消费响应内容，此处没有单独处理错误字符串。
        }, [this](std::string err, json11::Json res)
        {
            // 逐个处理事务中两个范围查询的结果。
            for (auto & rsp: res["responses"].array_items())
            {
                // 遍历当前范围内返回的全部统计键值。
                for (auto & item: rsp["response_range"]["kvs"].array_items())
                {
                    // 交给集群状态客户端还原键名和统计值。
                    etcd_kv_t kv = cli->st_cli->parse_etcd_kv(item);
                    // 快照与后续变更共用同一套统计索引更新规则。
                    parse_stats(kv);
                }
            }
            // 从快照修订号的下一版接收变化，衔接读取期间发生的更新。
            auto watch_rev = res["header"]["revision"].uint64_value()+1;
            // 为镜像统计前缀添加持续监听。
            cli->st_cli->etcd_add_watch(json11::Json::object {
                { "create_request", json11::Json::object {
                    { "key", base64_encode(cli->st_cli->etcd_prefix+"/inode/stats/") },
                    { "range_end", base64_encode(cli->st_cli->etcd_prefix+"/inode/stats0") },
                    // 镜像增量从快照之后的第一版开始。
                    { "start_revision", watch_rev },
                    // 用专用编号标识镜像统计事件。
                    { "watch_id", ETCD_INODE_STATS_WATCH_ID },
                    // 请求监听进度通知，以便跟踪没有数据变化时的进度。
                    { "progress_notify", true },
                } }
            });
            // 为池容量统计再建立一条独立监听。
            cli->st_cli->etcd_add_watch(json11::Json::object {
                { "create_request", json11::Json::object {
                    { "key", base64_encode(cli->st_cli->etcd_prefix+"/pool/stats/") },
                    { "range_end", base64_encode(cli->st_cli->etcd_prefix+"/pool/stats0") },
                    // 池统计与镜像统计从相同的修订号起步。
                    { "start_revision", watch_rev },
                    // 用池统计编号区分两类订阅。
                    { "watch_id", ETCD_POOL_STATS_WATCH_ID },
                    // 让池统计监听也接收进度通知。
                    { "progress_notify", true },
                } }
            });
        });
    };
    // 安装变更回调，捕获的旧回调在此函数体内未被调用。
    cli->st_cli->on_change_hook = [this, old_hook = cli->st_cli->on_change_hook](std::map<std::string, etcd_kv_t> & changes)
    {
        // 逐项检查本批集群变更，非统计键由解析函数跳过。
        for (auto & p: changes)
        {
            // 按变更键覆盖本地对应的统计值。
            parse_stats(p.second);
        }
    };
}

// 从统计键中解析池号和镜像号，更新文件属性及容量查询所用的缓存。
void nfs_proxy_t::parse_stats(etcd_kv_t & kv)
{
    // 后续前缀判断和编号解析共用已解码的键名。
    auto & key = kv.key;
    // 只把镜像统计前缀下的记录当作两级编号处理。
    if (key.substr(0, cli->st_cli->etcd_prefix.length()+13) == cli->st_cli->etcd_prefix+"/inode/stats/")
    {
        // 池号单独解析，稍后与池内镜像号组合。
        pool_id_t pool_id = 0;
        // 暂存键中不含池号的镜像编号。
        inode_t inode_num = 0;
        // 额外读取一个字符以检测编号后是否还有多余内容。
        char null_byte = 0;
        // 跳过集群和统计前缀，解析由斜杠分隔的池号与镜像号。
        int scanned = sscanf(key.c_str() + cli->st_cli->etcd_prefix.length()+13, "%u/%ju%c", &pool_id, &inode_num, &null_byte);
        // 字段数不符、池号为零或达到编号上界时忽略此项。
        if (scanned != 2 || !pool_id || pool_id >= POOL_ID_MAX)
        {
            fprintf(stderr, "Bad etcd key %s, ignoring\n", key.c_str());
        }
        else
        {
            // 以带池号的完整镜像编号为键保存统计值。
            inode_stats[INODE_WITH_POOL(pool_id, inode_num)] = kv.value;
        }
    }
    // 池统计前缀下只允许出现一个池编号。
    else if (key.substr(0, cli->st_cli->etcd_prefix.length()+12) == cli->st_cli->etcd_prefix+"/pool/stats/")
    {
        pool_id_t pool_id = 0;
        char null_byte = 0;
        // 尝试读取编号后的字符，借助返回字段数识别多余后缀。
        int scanned = sscanf(key.c_str() + cli->st_cli->etcd_prefix.length()+12, "%u%c", &pool_id, &null_byte);
        // 只接受恰好一个有效且未越界的非零池号。
        if (scanned != 1 || !pool_id || pool_id >= POOL_ID_MAX)
        {
            fprintf(stderr, "Bad etcd key %s, ignoring\n", key.c_str());
        }
        else
        {
            // 按池号更新容量数据，供文件系统统计请求读取。
            pool_stats[pool_id] = kv.value;
        }
    }
}

// 把默认池名称解析为集群中的实际池号，无法唯一确定时中止启动。
void nfs_proxy_t::check_default_pool()
{
    // 没有指定名称时尝试从现有池配置自动选择。
    if (default_pool == "")
    {
        // 仅有一个池时才能无歧义地使用它。
        if (cli->st_cli->pool_config.size() == 1)
        {
            // 取出唯一的池配置，同时保留编号和名称。
            auto pool_it = cli->st_cli->pool_config.begin();
            // 后端创建文件和查询容量时使用这个池号。
            default_pool_id = pool_it->first;
            // 需要以名称调用镜像管理接口时使用同一个池。
            default_pool = pool_it->second.name;
        }
        else
        {
            fprintf(stderr, "There are %zu pools. Please select default pool with --pool option\n", cli->st_cli->pool_config.size());
            // 没有池或存在多个候选池时要求显式选择。
            exit(1);
        }
    }
    else
    {
        // 按名称遍历集群已加载的存储池。
        for (auto & p: cli->st_cli->pool_config)
        {
            // 只有名称完全一致的池才可作为默认池。
            if (p.second.name == default_pool)
            {
                // 保存匹配到的池号，供后续请求直接索引。
                default_pool_id = p.first;
                // 首次匹配后结束查找。
                break;
            }
        }
        // 池号仍为零表示没有找到指定名称。
        if (!default_pool_id)
        {
            fprintf(stderr, "Pool %s is not found\n", default_pool.c_str());
            // 不能确定有效的默认池时拒绝继续启动。
            exit(1);
        }
    }
}

// 为 TCP 或 RDMA 连接建立独立的 RPC 分派表并登记到代理。
nfs_client_t *nfs_proxy_t::create_client()
{
    // 新连接拥有各自的收发状态和引用计数。
    auto cli = new nfs_client_t();
    // 通过父代理访问共享后端、事件循环和 XDR 对象池。
    cli->parent = this;
    // 根据已初始化的文件系统状态选择过程实现。
    if (kvfs)
        // KV 模式注册以元数据数据库为基础的 NFS 和挂载过程。
        nfs_kv_procs(cli);
    else
        // 块模式注册将镜像映射为文件的 NFS 和挂载过程。
        nfs_block_procs(cli);
    // 逐项合并端口映射过程，使同一连接也能查询服务地址。
    for (auto & fn: pmap.proc_table)
        // 过程表按程序号、版本号和过程号排序查找。
        cli->proc_table.insert(fn);
    // 登记连接对象，最终停止时由连接自身移除。
    rpc_clients.insert(cli);
    // 调用者继续绑定 TCP 描述符或 RDMA 连接。
    return cli;
}

// 从非阻塞监听套接字接收连接，并为每个连接安装收发事件回调。
void nfs_proxy_t::do_accept(int listen_fd)
{
    // 使用能容纳不同地址族的空间接收对端地址。
    struct sockaddr_storage addr;
    // 向接收调用提供地址缓冲区的字节容量。
    socklen_t addr_size = sizeof(addr);
    int nfs_fd = 0;
    // 连续取出等待连接，直到监听队列暂时为空或发生错误。
    while ((nfs_fd = accept(listen_fd, (struct sockaddr *)&addr, &addr_size)) >= 0)
    {
        if (trace)
            fprintf(stderr, "New client %d: connection from %s\n", nfs_fd, addr_to_string(addr).c_str());
        // 将新接入的 TCP 连接计入本地卸载判断。
        active_connections++;
        // 客户端套接字也使用非阻塞模式，收发结果交由完成回调处理。
        fcntl(nfs_fd, F_SETFL, fcntl(nfs_fd, F_GETFL, 0) | O_NONBLOCK);
        int one = 1;
        // 关闭小包延迟合并，让短 RPC 回复可以及时发送。
        setsockopt(nfs_fd, SOL_TCP, TCP_NODELAY, &one, sizeof(one));
        // 为此连接装入当前后端及端口映射过程。
        auto cli = this->create_client();
        // 保存实际用于收发请求的已连接套接字。
        cli->nfs_fd = nfs_fd;
        // 把该套接字的就绪事件关联到对应客户端对象。
        epmgr->tfd->set_fd_handler(nfs_fd, true, [cli](int nfs_fd, int epoll_events)
        {
            // Handle incoming event
            // 优先处理对端关闭，避免在同一批事件中继续发起收发。
            if (epoll_events & EPOLLRDHUP)
            {
                if (cli->parent->trace)
                    fprintf(stderr, "Client %d disconnected\n", nfs_fd);
                // 标记连接停止，仍有异步引用时延后销毁。
                cli->stop();
                // 停止操作可能已经删除客户端，不能继续访问它。
                return;
            }
            // 累计本次报告的套接字事件位。
            cli->epoll_events |= epoll_events;
            // 可读事件触发接收尝试。
            if (epoll_events & EPOLLIN)
            {
                // Something is available for reading
                // 传零表示尽量读满当前缓冲的剩余空间。
                cli->submit_read(0);
            }
            // 可写事件允许继续提交等待中的回复。
            if (epoll_events & EPOLLOUT)
            {
                // 已有发送在途或队列为空时由提交函数直接返回。
                cli->submit_send();
            }
        });
    }
    // 暂时没有更多连接属于正常结束，其他接收错误会终止服务。
    if (nfs_fd < 0 && errno != EAGAIN)
    {
        fprintf(stderr, "Failed to accept connection: %s\n", strerror(errno));
        // 监听接收失败时不再进入下一轮事件等待。
        exit(1);
    }
}

// FIXME Move these functions to "rpc_context"
// 为当前连接分配至少能容纳指定字节数的新接收缓冲。
void nfs_client_t::select_read_buffer(unsigned wanted_size)
{
    // 普通接收从 32 KiB 起步。
    unsigned sz = RPC_INIT_BUF_SIZE;
    // 已知记录所需空间更大时扩大本次分配。
    if (sz < wanted_size)
    {
        // 直接使用本次需要的完整容量，避免尾部仍放不下。
        sz = wanted_size;
    }
    // 替换当前缓冲并将读入位置、解析位置和引用数清零。
    cur_buffer = {
        // 为尚未到达的报文字节分配连续空间。
        .buf = (uint8_t*)malloc_or_die(sz),
        // 保存分配容量，供后续补读和在途字节记账使用。
        .size = sz,
    };
}

// 按剩余容量或指定缺口提交一次 TCP 异步接收。
void nfs_client_t::submit_read(unsigned wanted_size)
{
    // 已有接收使用这组消息描述符时禁止重复提交。
    if (read_msg.msg_iovlen)
    {
        return;
    }
    // 首次读取或当前缓冲已满时才需要选择可写空间。
    if (!cur_buffer.buf || cur_buffer.size <= cur_buffer.read_pos)
    {
        // 定长补读应已由解析器预留空间，不能在这里换缓冲。
        assert(!wanted_size);
        // 已有缓冲时先判断能否直接覆盖其中的数据。
        if (cur_buffer.buf)
        {
            // 仍有请求借用旧数据时必须保留整块缓冲。
            if (cur_buffer.refs > 0)
            {
                // 用原始分配地址登记换下的缓冲，供回复完成时查回。
                used_buffers[cur_buffer.buf] = (rpc_used_buffer_t){
                    // 保存整块容量，以便最后一个引用归还时扣减字节数。
                    .size = cur_buffer.size,
                    // 把尚未完成的请求引用数随缓冲一起转移。
                    .refs = cur_buffer.refs,
                };
                // 按换下缓冲的容量计费，尚在使用的当前缓冲不计入此项。
                inflight_bytes += cur_buffer.size;
                // 清空当前槽位，防止新数据覆盖被借用的内存。
                cur_buffer = {};
            }
            else
            {
                // Just reset the position and reuse the buffer
                // 无人借用时保留分配地址和容量，从头重新接收。
                cur_buffer = { .buf = cur_buffer.buf, .size = cur_buffer.size };
            }
        }
        // 只有缺少可复用缓冲时才检查是否允许再分配。
        if (!cur_buffer.buf)
        {
            // 旧缓冲占用或在途请求数达到阈值时暂停新一轮接收。
            if (inflight_bytes >= parent->nfs_max_bytes_per_client ||
                inflight_ops >= parent->nfs_max_ops_per_client)
            {
                // Undo read
                // 保留未提交状态，供发送完成释放额度后重试。
                read_msg.msg_iovlen = 0;
                // 本次不向内核提交新的接收请求。
                return;
            }
            // 额度允许时为下一批记录准备接收空间。
            select_read_buffer(wanted_size);
        }
    }
    // 从共享事件循环申请一项异步接收提交槽位。
    io_uring_sqe* sqe = parent->ringloop->get_sqe();
    // 暂时没有提交槽位时保留现有缓冲和解析进度。
    if (!sqe)
    {
        // 清除接收在途标记，允许后续再次尝试。
        read_msg.msg_iovlen = 0;
        // 唤醒事件循环推进已有操作，当前分支没有提交接收。
        parent->ringloop->wakeup();
        return;
    }
    // 确认指定的补读长度不会超过当前可写尾部。
    assert(wanted_size <= cur_buffer.size-cur_buffer.read_pos);
    // 把本次允许内核写入的范围记录在连接对象中。
    read_iov = {
        // 从已接收数据的末尾继续填充，保留尚未解析的字节。
        .iov_base = cur_buffer.buf+cur_buffer.read_pos,
        // 有明确缺口时只读所缺字节，否则使用全部剩余空间。
        .iov_len = wanted_size ? wanted_size : cur_buffer.size-cur_buffer.read_pos,
    };
    // 让接收消息指向连接持有的缓冲描述符。
    read_msg.msg_iov = &read_iov;
    // 非零向量数同时标记已有一次接收在途。
    read_msg.msg_iovlen = 1;
    // 取得提交项对应的完成上下文。
    ring_data_t* data = ((ring_data_t*)sqe->user_data);
    // 完成时把实际字节数或负错误码交回该连接的解析入口。
    data->callback = [this](ring_data_t *data) { handle_read(data->res); };
    // 准备异步接收，数据到达后才由回调推进读入位置。
    io_uring_prep_recvmsg(sqe, nfs_fd, &read_msg, 0);
    // 为接收回调保留连接引用，防止等待期间被删除。
    refs++;
}

// 消费一次接收结果，组装完整 RPC 记录并保留未收齐的尾部。
void nfs_client_t::handle_read(int result)
{
    // 先解除本次接收占用，允许解析过程中提交补读。
    read_msg.msg_iovlen = 0;
    // 归还接收引用，若停止中的连接已销毁就立即结束。
    if (deref())
        return;
    // 零字节及不可恢复错误触发停连，暂时不可读、中断和取消可继续尝试。
    if (result <= 0 && result != -EAGAIN && result != -EINTR && result != -ECANCELED)
    {
        if (result != 0)
            fprintf(stderr, "Failed read from client %d: %d (%s)\n", nfs_fd, result, strerror(-result));
        // 请求关闭连接，已有引用决定何时实际释放。
        stop();
        return;
    }
    // 只有取得新字节时才重新扫描记录边界。
    if (result > 0)
    {
        // 按本次实际读入量推进缓冲有效数据末端。
        cur_buffer.read_pos += result;
        // 检查有效数据范围没有超过分配容量。
        assert(cur_buffer.read_pos <= cur_buffer.size);
        // Try to parse incoming RPC messages
        // 从上一条已消费记录之后开始解析。
        uint8_t *data = cur_buffer.buf + cur_buffer.parsed_pos;
        // 有效数据末端减去解析位置得到未消费字节数。
        unsigned left = cur_buffer.read_pos - cur_buffer.parsed_pos;
        // 一批接收可能包含多条记录，逐条消费直到遇到不完整尾部。
        while (left > 0)
        {
            // Assemble all fragments
            // 每条记录独立统计分片数，解码时要扣除所有分片头。
            unsigned fragments = 0;
            // 累计当前记录在线上占用的字节数，包括各个分片头。
            uint32_t wanted = 0;
            // 扫描分片头，遇到末片或缺少数据时停止。
            while (1)
            {
                // 先将正在尝试读取的分片纳入计数。
                fragments++;
                // 每个分片首先需要四字节记录标记。
                wanted += 4;
                // 连标记都没有收齐时先补足头部。
                if (left < wanted)
                {
                    break;
                }
                // 从网络字节序还原包含末片标志的分片长度。
                uint32_t frag_size = be32toh(*(uint32_t*)(data + wanted - 4));
                // 低 31 位是载荷字节数，高位不参与长度累加。
                wanted += (frag_size & 0x7FFFFFFF);
                // 分片载荷未齐或已看到末片标志时结束本轮扫描。
                if (left < wanted || (frag_size & 0x80000000))
                {
                    break;
                }
            }
            // 记录所需字节数达到连接字节阈值就停止连接，等于阈值也会拒绝。
            if (wanted >= parent->nfs_max_bytes_per_client)
            {
                fprintf(stderr, "Too long message from client %d: %u > nfs_max_bytes_per_client(%ju)\n",
                    nfs_fd, wanted, parent->nfs_max_bytes_per_client);
                // 不再为超限记录分配更大缓冲。
                stop();
                return;
            }
            // 已收字节覆盖完整记录时才能进入 RPC 解码。
            if (left >= wanted)
            {
                // 多片记录需要去除中间的记录标记并拼接载荷。
                if (fragments > 1)
                {
                    // Merge fragments. Fragmented messages are probably not that common,
                    // so it's probably fine to do an additional memory copy
                    // 跳过首片和第二片的头部，定位第二片载荷。
                    unsigned frag_offset = 8+be32toh(*(uint32_t*)(data));
                    // 把首片载荷末端作为下一段紧凑写入的位置。
                    unsigned dest_offset = 4+be32toh(*(uint32_t*)(data));
                    // 首片载荷已在正确位置，从下一片开始搬移。
                    unsigned frag_num = 1;
                    // 依次将后续分片载荷向前移动，保留原有顺序。
                    while (frag_num < fragments)
                    {
                        // 从当前载荷前的标记取出这一片的实际字节数。
                        uint32_t frag_size = be32toh(*(uint32_t*)(data + frag_offset - 4)) & 0x7FFFFFFF;
                        // 源和目标可能重叠，使用允许重叠的内存移动。
                        memmove(data + dest_offset, data + frag_offset, frag_size);
                        // 源位置跨过本片载荷和下一片的四字节标记。
                        frag_offset += 4+frag_size;
                        // 目标位置只前进载荷长度，从而消除中间头部。
                        dest_offset += frag_size;
                        // 记录已经拼入连续载荷的分片数。
                        frag_num++;
                    }
                }
                // Increase client refcount while the RPC call is being processed
                // 每条完整记录单独持有连接引用，正常情况下由回复发送完成归还。
                refs++;
                // 在调用处理函数前登记请求，供后续接收限流使用。
                inflight_ops++;
                // Handle full message
                // 传入原缓冲基址和去掉所有分片头后的连续 RPC 载荷。
                int referenced = handle_rpc_message(cur_buffer.buf, data+4, wanted-4*fragments);
                // 处理函数要求保留输入时，给当前缓冲增加一个请求引用。
                cur_buffer.refs += referenced ? 1 : 0;
                // parsed_pos indexes the raw receive buffer, so advance it by the
                // full wire size of the record (including all fragment headers),
                // even though fragmented payloads were compacted in place above
                // 用完整线上长度更新已消费位置，避免把压紧后留下的字节当成新记录。
                cur_buffer.parsed_pos += wanted;
                // 下一条记录仍从原始接收布局中的边界开始。
                data += wanted;
                // 从待解析字节中扣除本条记录的全部线上长度。
                left -= wanted;
            }
            // 当前记录起点之后还有足够容量时可直接在原地补读。
            else if (cur_buffer.size >= (data - cur_buffer.buf + wanted))
            {
                // Read the tail and come back
                // 只请求当前已知缺口，收齐后重新检查分片边界。
                submit_read(wanted-left);
                // 后续解析由下一次接收完成回调继续。
                return;
            }
            else
            {
                // No place to put the whole tail
                // 尾部空间不足且已有请求引用本块时，不能原地压缩。
                if (cur_buffer.refs > 0)
                {
                    // 保存旧缓冲及其引用状态，使先前的异步请求仍能访问原数据。
                    used_buffers[cur_buffer.buf] = (rpc_used_buffer_t){
                        .size = cur_buffer.size,
                        .refs = cur_buffer.refs,
                    };
                    // 把不能立即释放的整块容量纳入在途字节数。
                    inflight_bytes += cur_buffer.size;
                    // 为正在组装的记录分配至少能放下已知长度的新缓冲。
                    select_read_buffer(wanted);
                    // 仅复制尚未解析的尾部，已分派记录留在旧缓冲。
                    memcpy(cur_buffer.buf, data, left);
                }
                // 没有借用者但整块容量仍不足时直接换成更大的缓冲。
                else if (cur_buffer.size < wanted)
                {
                    // 保留旧分配地址，等尾部复制完成后再释放。
                    uint8_t *old_buf = cur_buffer.buf;
                    // 按当前记录已知需求扩充接收空间。
                    select_read_buffer(wanted);
                    // 把未完成记录搬到新缓冲起点。
                    memcpy(cur_buffer.buf, data, left);
                    // 旧缓冲无人借用，复制完成后即可释放。
                    free(old_buf);
                }
                else
                {
                    // 整块容量足够且无人借用时，把未完成记录移到原缓冲开头。
                    memmove(cur_buffer.buf, data, left);
                }
                // 搬移后仅未消费的尾部属于有效数据。
                cur_buffer.read_pos = left;
                // 下一轮从新的记录起点重新扫描分片。
                cur_buffer.parsed_pos = 0;
                // Restart from the beginning
                // 在整理好的空间中继续接收当前记录缺少的字节。
                submit_read(wanted-left);
                return;
            }
        }
    }
    // 已消费完本批记录或遇到可重试结果时尝试继续接收。
    submit_read(0);
}

// 把当前发送队列的前一批向量提交给内核。
void nfs_client_t::submit_send()
{
    // 已有发送在途时保持向量地址稳定，空队列也无需提交。
    if (write_msg.msg_iovlen || !send_list.size())
    {
        return;
    }
    // 为此次批量发送申请异步提交槽位。
    io_uring_sqe* sqe = parent->ringloop->get_sqe();
    // 槽位暂不可用时保留所有待发向量。
    if (!sqe)
    {
        // 标记当前没有发送在途，允许下一次提交尝试。
        write_msg.msg_iovlen = 0;
        // 通知事件循环推进已有工作，此处尚未发送任何字节。
        parent->ringloop->wakeup();
        return;
    }
    // 直接引用当前发送向量数组，完成之前不能让该数组重新分配。
    write_msg.msg_iov = send_list.data();
    // 单次发送最多提交系统允许的向量数，其余留待后续批次。
    write_msg.msg_iovlen = send_list.size() < IOV_MAX ? send_list.size() : IOV_MAX;
    // 取出用于接收本次发送结果的完成上下文。
    ring_data_t* data = ((ring_data_t*)sqe->user_data);
    // 完成回调按实际已发送字节数推进队列。
    data->callback = [this](ring_data_t *data) { handle_send(data->res); };
    // 准备向当前 TCP 连接发送这批分散存放的回复数据。
    io_uring_prep_sendmsg(sqe, nfs_fd, &write_msg, 0);
    // 发送完成前保留连接，确保回调能够访问队列。
    refs++;
}

// 归还一次异步引用，返回真表示停止中的连接已被销毁。
bool nfs_client_t::deref()
{
    // 接收、发送和单条 RPC 各自归还先前取得的引用。
    refs--;
    // 只有已请求停止且引用耗尽时才进入最终清理。
    if (stopped && refs <= 0)
    {
        // 再次进入停止路径，执行此前因在途引用而推迟的销毁。
        stop();
        // 通知调用者不得再访问当前连接对象。
        return true;
    }
    // 连接仍存在，调用者可以继续处理完成结果。
    return false;
}

// 标记连接停止，待最后一个持有者退出后撤销事件并释放对象。
void nfs_client_t::stop()
{
    // 先记住停止意图，让后续归还引用的路径接手清理。
    stopped = true;
    // 仍有异步操作持有连接时暂不关闭描述符或删除对象。
    if (refs <= 0)
    {
#ifdef WITH_RDMACM
        // 若连接使用 RDMA，先释放对应的传输对象。
        destroy_rdma_conn();
#endif
        // 删除自身之前留存父代理，后面还要检查退出条件。
        auto parent = this->parent;
        // 从代理的连接集合移除即将销毁的对象。
        parent->rpc_clients.erase(this);
        // 更新活动连接计数，供本地挂载存活检查使用。
        parent->active_connections--;
        // 只有绑定了 TCP 描述符的连接才需撤销套接字事件。
        if (nfs_fd >= 0)
        {
            // 先移除捕获当前连接指针的事件回调。
            parent->epmgr->tfd->set_fd_handler(nfs_fd, true, NULL);
            // 事件回调撤销后关闭已连接套接字。
            close(nfs_fd);
        }
        // 最后一个引用已归还，此后只能访问预先保存的父代理。
        delete this;
        // 检查本地挂载是否已经卸载并允许服务退出。
        parent->check_exit();
    }
}

// 按发送完成的实际字节数消费向量，并在整条回复发完后释放请求。
void nfs_client_t::handle_send(int result)
{
    // 内核已结束对本批向量的使用，现在可以调整发送队列。
    write_msg.msg_iovlen = 0;
    // 先归还发送操作的连接引用，连接已销毁时停止处理。
    if (deref())
        return;
    // 零进展或不可重试的发送错误触发停连，暂时不可写和中断保留队列。
    if (result <= 0 && result != -EAGAIN && result != -EINTR)
    {
        fprintf(stderr, "Failed send to client %d: %d (%s)\n", nfs_fd, result, strerror(-result));
        // 标记停止并等待剩余引用归还。
        stop();
        return;
    }
    // 累计本批释放额度后是否需要恢复接收。
    bool want_read = false;
    // 只有实际发送了字节时才移动向量和回收回复。
    if (result > 0)
    {
        // 统计本批已经完整消费的向量个数。
        int done = 0;
        // 按队列顺序分摊已发送字节，直到字节耗尽或遇到短写。
        while (result > 0 && done < send_list.size())
        {
            // 当前下标同时定位数据向量和对应的请求结束标记。
            iovec & iov = send_list[done];
            // 剩余发送结果足以覆盖整个向量时才能将它移出队列。
            if (iov.iov_len <= result)
            {
                // 从平行队列读取此向量是否标志一条回复结束。
                auto rop = outbox[done];
                // 只有最后一个向量带请求指针，前面的片段不能提前释放请求。
                if (rop)
                {
                    // Reply fully sent
                    // 完整回复已交给内核，归还编码上下文及其托管内存。
                    parent->free_xdr(rop->xdrs);
                    // 仅对确实借用了输入数据的请求归还缓冲引用。
                    if (rop->buffer && rop->referenced)
                    {
                        // Dereference the buffer
                        // 原始数据仍在当前接收缓冲时直接更新当前引用数。
                        if (rop->buffer == cur_buffer.buf)
                        {
                            // 最后一个借用者退出后该缓冲可在下次换块时复用。
                            cur_buffer.refs--;
                        }
                        else
                        {
                            // 输入缓冲已被换下时按原分配地址找回引用记录。
                            auto & ub = used_buffers.at(rop->buffer);
                            // 每个借用请求只能归还一次有效引用。
                            assert(ub.refs > 0);
                            // 同一接收块可能承载多个请求，逐条扣减引用。
                            ub.refs--;
                            // 最后一个借用者退出后才能释放整块旧缓冲。
                            if (ub.refs == 0)
                            {
                                // 判断释放本块后占用量是否会从达到阈值降到阈值以下。
                                if (inflight_bytes >= parent->nfs_max_bytes_per_client &&
                                    inflight_bytes - ub.size < parent->nfs_max_bytes_per_client)
                                {
                                    // 记录字节额度恢复，等本批发送结果处理完再尝试接收。
                                    want_read = true;
                                }
                                // 按旧缓冲的完整容量扣回在途字节数。
                                inflight_bytes -= ub.size;
                                // 先从索引删除记录，后续不再通过该地址查找。
                                used_buffers.erase(rop->buffer);
                                // 所有借用者均已结束，归还原始接收内存。
                                free(rop->buffer);
                            }
                        }
                    }
                    // 释放合并分配的 RPC 对象、参数区和回复区。
                    free(rop);
                    // 在扣减请求数之前判断本次完成是否可能解除请求数限流。
                    if (inflight_ops >= parent->nfs_max_ops_per_client)
                    {
                        // 请求额度发生变化，安排一次接收尝试。
                        want_read = true;
                    }
                    // 只有整条回复发送完成才扣减这笔在途请求。
                    inflight_ops--;
                    // 归还解析完整记录时取得的连接引用，必要时立即结束回调。
                    if (deref())
                    {
                        return;
                    }
                }
                // 从本次完成字节数中扣除已完整发送的向量长度。
                result -= iov.iov_len;
                // 推进完整向量计数，稍后批量删除队首。
                done++;
            }
            else
            {
                // 短写只缩短当前向量，尚未发出的尾部继续排队。
                iov.iov_len -= result;
                // 把起始地址移到首个未发送字节，避免下次重发前缀。
                iov.iov_base = (uint8_t*)iov.iov_base + result;
                // 本次完成字节已用完，保留当前向量及其请求结束标记。
                break;
            }
        }
        // 仅移除已经全部发送的前缀向量。
        if (done > 0)
        {
            // 从数据队列删除本批完整发送的部分。
            send_list.erase(send_list.begin(), send_list.begin()+done);
            // 同步删除相同数量的请求标记，保持两个队列下标一致。
            outbox.erase(outbox.begin(), outbox.begin()+done);
        }
        // 发送在途期间新生成的回复暂存在下一批队列中。
        if (next_send_list.size())
        {
            // 将新回复接到尚未发送的数据之后，保留排队顺序。
            send_list.insert(send_list.end(), next_send_list.begin(), next_send_list.end());
            // 按相同顺序合并请求结束标记。
            outbox.insert(outbox.end(), next_outbox.begin(), next_outbox.end());
            // 新向量已转入当前队列，清空临时存放区。
            next_send_list.clear();
            // 同步清空下一批的请求标记。
            next_outbox.clear();
        }
        // 仍有未发送向量时继续推进当前队列。
        if (outbox.size() > 0)
        {
            // 短写余量和新加入的回复都可进入下一次批量发送。
            submit_send();
        }
    }
    // 本批完成可能已释放此前限制接收的额度。
    if (want_read)
    {
        // 重新走接收提交检查，已有接收在途时不会重复提交。
        submit_read(0);
    }
}

// 把处理结果编码成 RPC 回复，再交给对应传输排队发送。
void rpc_queue_reply(rpc_op_t *rop)
{
    // 从请求找回发起调用的连接，确保回复沿原连接返回。
    nfs_client_t *self = (nfs_client_t*)rop->client;
    // 先编码携带事务号和 RPC 状态的通用回复头。
    int r = xdr_encode(rop->xdrs, (xdrproc_t)xdr_rpc_msg, &rop->out_msg);
    // 通用回复头必须能够成功编码。
    assert(r);
    // 只有已指定结果编码器的过程才追加业务回复体。
    if (rop->reply_fn != NULL)
    {
        // 按过程表选择的编码格式序列化 NFS 或其他服务结果。
        r = xdr_encode(rop->xdrs, rop->reply_fn, rop->reply);
        // 业务结果编码失败时由断言报告内部状态异常。
        assert(r);
    }
#ifdef WITH_RDMACM
    // TCP 回复需要记录标记，RDMA 连接使用自己的传输封装。
    if (!self->rdma_conn)
#endif
    {
        // 准备接收编码器返回的分散数据向量。
        iovec *iov_list = NULL;
        unsigned iov_count = 0;
        // 结束本次编码，取得仍由请求上下文持有的数据段。
        xdr_encode_finish(rop->xdrs, &iov_list, &iov_count);
        // 即使没有业务回复体也应至少包含 RPC 头。
        assert(iov_count > 0);
        // 从零累计本条回复的载荷字节数。
        rop->reply_marker = 0;
        // 遍历所有编码向量，计算 TCP 记录标记中的总长度。
        for (unsigned i = 0; i < iov_count; i++)
        {
            // 只累计编码结果，记录标记本身不计入载荷长度。
            rop->reply_marker += iov_list[i].iov_len;
        }
        // 设置末片位并转成网络字节序，把回复作为一个 RPC 分片发送。
        rop->reply_marker = htobe32(rop->reply_marker | 0x80000000);
        // 已有发送在途时改用下一批队列，避免改变内核引用的数组。
        auto & to_send_list = self->write_msg.msg_iovlen ? self->next_send_list : self->send_list;
        // 请求结束标记必须与所选的数据队列配对。
        auto & to_outbox = self->write_msg.msg_iovlen ? self->next_outbox : self->outbox;
        // 先排入请求对象中保存的四字节 TCP 记录标记。
        to_send_list.push_back((iovec){ .iov_base = &rop->reply_marker, .iov_len = 4 });
        // 记录标记发送完还不能释放整条回复。
        to_outbox.push_back(NULL);
        // 按编码顺序依次排入回复各段。
        for (unsigned i = 0; i < iov_count; i++)
        {
            // 直接保存向量描述，底层数据须保留到发送完成。
            to_send_list.push_back(iov_list[i]);
            // 先为每个数据段建立空的完成标记。
            to_outbox.push_back(NULL);
        }
        // 只在最后一段登记请求指针，让发送回调准确识别回复边界。
        to_outbox[to_outbox.size()-1] = rop;
        // 尝试启动发送，已有批次在途时由其完成回调合并新回复。
        self->submit_send();
    }
#ifdef WITH_RDMACM
    else
    {
        // RDMA 回复进入连接专用队列，由传输层安排数据块和消息发送。
        self->rdma_queue_reply(rop);
    }
#endif
}

// 为一次 RPC 取得独占的编码解码上下文。
XDR *nfs_proxy_t::get_xdr()
{
    // Take an XDR object from the pool
    XDR *xdrs;
    // 池中存在已重置对象时优先复用。
    if (xdr_pool.size())
    {
        // 取出最近归还的上下文。
        xdrs = xdr_pool.back();
        // 从空闲池移除，避免两个在途请求共享同一编码状态。
        xdr_pool.pop_back();
    }
    else
    {
        // 没有空闲对象时创建新的 XDR 上下文。
        xdrs = xdr_create();
    }
    // 调用者在请求完成或报文被丢弃时负责归还。
    return xdrs;
}

// 清除一次请求留下的编解码状态并回收上下文。
void nfs_proxy_t::free_xdr(XDR *xdrs)
{
    // 释放登记的普通内存，同时清空输入、输出及数据块状态。
    xdr_reset(xdrs);
    // 将已重置的对象放回代理共享的空闲池。
    xdr_pool.push_back(xdrs);
}

// 解析去除 TCP 分片头的 RPC 消息，返回是否还需保留原始接收缓冲。
int nfs_client_t::handle_rpc_message(void *base_buf, void *msg_buf, uint32_t msg_len)
{
    // 为本条消息借用独立的 XDR 上下文。
    XDR *xdrs = parent->get_xdr();
    // Decode the RPC header
    // 用临时空间接收通用调用头，长期使用的字段稍后复制到请求对象。
    char inmsg_data[sizeof(rpc_msg)];
    rpc_msg *inmsg = (rpc_msg*)&inmsg_data;
    // 仅在本条记录的有效载荷范围内解码 RPC 头。
    if (!xdr_decode(xdrs, msg_buf, msg_len, (xdrproc_t)xdr_rpc_msg, inmsg))
    {
        // Invalid message, ignore it
        // 无法解析调用头时归还上下文，不构造错误回复。
        parent->free_xdr(xdrs);
        // 丢弃消息且不借用输入缓冲，此处未回退外层请求计数。
        return 0;
    }
    // 服务端只接受调用方向的消息。
    if (inmsg->body.dir != RPC_CALL)
    {
        // Reply sent to the server? Strange thing. Also ignore it
        // 非调用消息无需执行过程，直接回收解码上下文。
        parent->free_xdr(xdrs);
        // 不保留输入数据，也不为这条消息排入回复。
        return 0;
    }
    // 先核对 RPC 协议版本，再查找具体服务的程序版本。
    if (inmsg->body.cbody.rpcvers != RPC_MSG_VERSION)
    {
        // Bad RPC version
        // 版本不符时只需要容纳通用拒绝回复的请求对象。
        rpc_op_t *rop = (rpc_op_t*)malloc_or_die(sizeof(rpc_op_t));
        u_int x = RPC_MSG_VERSION;
        // 把连接和解码上下文转交给错误回复的发送路径。
        *rop = (rpc_op_t){
            .client = this,
            .xdrs = xdrs,
            .out_msg = (rpc_msg){
                // 沿用来访事务号，使客户端能匹配被拒绝的调用。
                .xid = inmsg->xid,
                .body = (rpc_msg_body){
                    // 将消息方向切换为回复。
                    .dir = RPC_REPLY,
                    .rbody = (rpc_reply_body){
                        // 在 RPC 协议层拒绝本次调用。
                        .stat = RPC_MSG_DENIED,
                        .rreply = (rpc_rejected_reply){
                            // 明确拒绝原因是通用 RPC 版本不匹配。
                            .stat = RPC_MISMATCH,
                            .mismatch_info = (rpc_mismatch_info){
                                // Without at least one reference to a non-constant value (local variable or something else),
                                // with gcc 8 we get "internal compiler error: side-effects element in no-side-effects CONSTRUCTOR" here
                                // FIXME: get rid of this after raising compiler requirement
                                // 可接受版本区间的下界为本服务使用的协议版本。
                                .min_version = x,
                                // 上下界相同，表示只支持这一版 RPC。
                                .max_version = RPC_MSG_VERSION,
                            },
                        },
                    },
                },
            },
        };
        // 把拒绝结果交给统一回复路径，发送完成后再释放请求对象。
        rpc_queue_reply(rop);
        // Incoming buffer isn't needed to handle request, so return 0
        // 拒绝回复只需事务号和版本信息，无需保留原始载荷。
        return 0;
    }
    // 按调用头创建过程请求，TCP 路径没有额外的 RDMA 消息头。
    auto rop = create_rpc_op(xdrs, base_buf, inmsg, NULL);
    // 创建函数已为查无过程的调用安排错误回复。
    if (!rop)
    {
        // No such procedure
        // 不再解码业务参数，也不借用该输入缓冲。
        return 0;
    }
    // 把业务处理函数的输入借用结果传回记录解析器。
    return handle_rpc_op(rop);
}

// 按程序、版本和过程确定请求布局，查找失败时直接排入 RPC 错误回复。
rpc_op_t *nfs_client_t::create_rpc_op(XDR *xdrs, void *buffer, rpc_msg *inmsg, rdma_msg *rmsg)
{
    // Find decoder for the request
    // 使用过程表的三元排序键精确查找本次调用。
    auto proc_it = proc_table.find((rpc_service_proc_t){
        // 程序号区分文件访问、挂载和端口映射服务。
        .prog = inmsg->body.cbody.prog,
        // 程序版本选择同一服务的协议版本。
        .vers = inmsg->body.cbody.vers,
        // 过程号决定具体处理函数和参数编解码器。
        .proc = inmsg->body.cbody.proc,
    });
    // 精确查找失败后需要区分程序、版本和过程不可用。
    if (proc_it == proc_table.end())
    {
        // Procedure not implemented
        // 先以零表示尚未取得任何支持版本。
        uint32_t min_vers = 0, max_vers = 0;
        // 从程序号对应的下界开始寻找版本范围。
        auto prog_it = proc_table.lower_bound((rpc_service_proc_t){
            .prog = inmsg->body.cbody.prog,
        });
        // 这里仅检查下界是否到达表尾，尚未比较下界元素的程序号。
        if (prog_it != proc_table.end())
        {
            // 取下界元素的版本作为候选最低版本。
            min_vers = prog_it->vers;
            // 查找下一程序号的起始位置以确定当前程序范围的末端。
            auto max_vers_it = proc_table.lower_bound((rpc_service_proc_t){
                .prog = inmsg->body.cbody.prog+1,
            });
            // 向前移动迭代器前要求它不在表首。
            assert(max_vers_it != proc_table.begin());
            // 回退一项取得候选的最高版本所在记录。
            max_vers_it--;
            // 要求回退得到的记录确实属于请求的程序。
            assert(max_vers_it->prog == inmsg->body.cbody.prog);
            // 保存用于版本错误回复的上界。
            max_vers = max_vers_it->vers;
        }
        // 未匹配过程时无需为业务参数和业务结果另留空间。
        rpc_op_t *rop = (rpc_op_t*)malloc_or_die(sizeof(rpc_op_t));
        *rop = (rpc_op_t){
            // 错误回复仍需通过发起请求的连接送回。
            .client = this,
            // 保留输入分配地址，供不同传输层按各自规则回收。
            .buffer = buffer,
            // 复用当前上下文编码错误状态。
            .xdrs = xdrs,
            .out_msg = (rpc_msg){
                // 错误回复也要携带原调用事务号。
                .xid = inmsg->xid,
                .body = (rpc_msg_body){
                    .dir = RPC_REPLY,
                    .rbody = (rpc_reply_body){
                        // 通用 RPC 协议已经接受，具体服务查找结果放在接受回复内部。
                        .stat = RPC_MSG_ACCEPTED,
                        .areply = (rpc_accepted_reply){
                            .reply_data = (rpc_accepted_reply_body){
                                // 没有版本下界时报告程序不可用。
                                .stat = (min_vers == 0
                                    ? RPC_PROG_UNAVAIL
                                    // 请求版本位于候选范围内时报告过程不可用，范围外报告版本不匹配。
                                    : (min_vers <= inmsg->body.cbody.vers &&
                                        max_vers >= inmsg->body.cbody.vers
                                        ? RPC_PROC_UNAVAIL
                                        : RPC_PROG_MISMATCH)),
                                // 同时填入服务支持的版本区间供客户端选择。
                                .mismatch_info = (rpc_mismatch_info){ .min_version = min_vers, .max_version = max_vers },
                            },
                        },
                    },
                },
            },
        };
        // FIXME: malloc and avoid copy?
        // 复制通用调用头，使排队后的请求不依赖调用方的临时头部空间。
        memcpy(&rop->in_msg, inmsg, sizeof(rpc_msg));
        // 来自 RDMA 的请求还要保留传输层头部。
        if (rmsg)
        {
            // 将 RDMA 消息信息交给后续错误回复封装使用。
            memcpy(&rop->in_rdma_msg, rmsg, sizeof(rdma_msg));
        }
        // 现在就排入查找错误回复，调用方无需再次应答。
        rpc_queue_reply(rop);
        // Incoming buffer isn't needed to handle request, so return 0
        // 空指针通知上层跳过正常的参数解码和业务分派。
        return NULL;
    }
    // Allocate memory
    // 一次分配请求对象及过程表指定大小的参数区和回复区。
    rpc_op_t *rop = (rpc_op_t*)malloc_or_die(
        sizeof(rpc_op_t) + proc_it->req_size + proc_it->resp_size
    );
    // 正常路径先构造已接受的 RPC 回复，业务结果稍后填写。
    rpc_reply_stat x = RPC_MSG_ACCEPTED;
    *rop = (rpc_op_t){
        // 记录回送连接，异步业务回调可通过请求找回它。
        .client = this,
        // 保存输入缓冲基址，供借用结束时定位所属内存块。
        .buffer = buffer,
        // 沿用已读完 RPC 头的解码上下文继续读取过程参数。
        .xdrs = xdrs,
        .out_msg = (rpc_msg){
            // 将调用事务号复制到回复，使并发请求可以独立匹配。
            .xid = inmsg->xid,
            .body = (rpc_msg_body){
                // 预填回复方向，后续过程只需补充状态和结果。
                .dir = RPC_REPLY,
                .rbody = (rpc_reply_body){
                    // Without at least one reference to a non-constant value (local variable or something else),
                    // with gcc 8 we get "internal compiler error: side-effects element in no-side-effects CONSTRUCTOR" here
                    // FIXME: get rid of this after raising compiler requirement
                    // 初始状态仅表示 RPC 调用已接受，参数还需校验。
                    .stat = x,
                },
            },
        },
        // 参数区紧接请求对象，供过程解码器填充。
        .request = ((uint8_t*)rop) + sizeof(rpc_op_t),
        // 回复区从参数区之后开始，按已登记的参数大小定位。
        .reply = ((uint8_t*)rop) + sizeof(rpc_op_t) + proc_it->req_size,
    };
    // FIXME: malloc and avoid copy?
    // 把调用头复制到能够跨越异步操作的请求对象中。
    memcpy(&rop->in_msg, inmsg, sizeof(rpc_msg));
    // 只有 RDMA 调用需要附带其传输头。
    if (rmsg)
    {
        // 保留数据块描述，供后续传输层安排读写。
        memcpy(&rop->in_rdma_msg, rmsg, sizeof(rdma_msg));
    }
    // 交还已建立布局的请求，业务参数尚未解码。
    return rop;
}

// 解码过程参数和系统身份凭据，再调用已注册的业务处理函数。
int nfs_client_t::handle_rpc_op(rpc_op_t *rop)
{
    // Try to decode the request
    // req_fn may be NULL, that means function has no arguments
    // 从请求保存的程序、版本和过程号重新定位编解码器及处理函数。
    auto proc_it = proc_table.find((rpc_service_proc_t){
        .prog = rop->in_msg.body.cbody.prog,
        .vers = rop->in_msg.body.cbody.vers,
        .proc = rop->in_msg.body.cbody.proc,
    });
    // 过程不存在或有参数的过程解码失败时，直接走参数错误路径。
    if (proc_it == proc_table.end() || proc_it->req_fn && !proc_it->req_fn(rop->xdrs, rop->request))
    {
        // Invalid request
        // 将错误标记在 RPC 接受回复中，避免进入具体文件操作。
        rop->out_msg.body.rbody.areply.reply_data.stat = RPC_GARBAGE_ARGS;
        // 参数无效时只发送通用错误结果。
        rpc_queue_reply(rop);
        // Incoming buffer isn't needed to handle request, so return 0
        // 错误处理不再需要原始请求载荷。
        return 0;
    }
    // 只有系统身份认证格式才按用户组和用户编号解析凭据。
    if (rop->in_msg.body.cbody.cred.flavor == RPC_AUTH_SYS)
    {
        // Parse authentication header
        // 将凭据体作为独立的 XDR 输入，解出后端权限检查所需的身份字段。
        if (!xdr_decode(rop->xdrs, rop->in_msg.body.cbody.cred.body.data, rop->in_msg.body.cbody.cred.body.size, (xdrproc_t)xdr_authsys_parms, &rop->auth_sys))
        {
            // 凭据内容无法解码时也按调用参数错误返回。
            rop->out_msg.body.rbody.areply.reply_data.stat = RPC_GARBAGE_ARGS;
            // 在调用后端之前结束该请求并排入错误回复。
            rpc_queue_reply(rop);
            // 凭据校验失败的请求不持有输入缓冲引用。
            return 0;
        }
    }
    // 通用调用已解码成功，具体 NFS 成败由业务回复体表达。
    rop->out_msg.body.rbody.areply.reply_data.stat = RPC_SUCCESS;
    // 保存本过程的结果编码器，供同步或异步回复时使用。
    rop->reply_fn = proc_it->resp_fn;
    // 先假定处理函数返回后不再依赖接收内存。
    rop->referenced = 0;
    // 把注册时绑定的上下文和本次请求交给实际服务过程。
    int ref = proc_it->handler_fn(proc_it->opaque, rop);
    // 非零返回值要求在处理函数返回后继续保留输入缓冲。
    if (ref)
        // 记录借用关系，使 TCP 发送完成回调能够配对归还。
        rop->referenced = 1;
    // 将借用标志传回接收层，用于更新当前缓冲的引用数。
    return ref;
}

// 按连接的传输方式分配请求数据区，并绑定相应的回收方式。
void *nfs_client_t::malloc_or_rdma(rpc_op_t *rop, size_t size)
{
#ifdef WITH_RDMACM
    // 普通 TCP 连接使用由 XDR 上下文托管的堆内存。
    if (!rdma_conn)
    {
#endif
        // 按业务请求的字节数分配连续数据空间。
        void *buf = malloc_or_die(size);
        // 登记到本次请求的分配列表，重置上下文时一起释放。
        xdr_add_malloc(rop->xdrs, buf);
        // 返回可供后端读写的普通内存。
        return buf;
#ifdef WITH_RDMACM
    }
    // RDMA 连接从设备对应的注册内存分配器取得数据区。
    void *buf = rdma_malloc(size);
    // 把数据区关联到 XDR 数据块，供传输完成路径识别并回收。
    xdr_set_rdma_chunk(rop->xdrs, buf);
    // 返回能够参与 RDMA 传输的缓冲地址。
    return buf;
#endif
}

// 业务提前放弃数据区时，先解除请求对它的托管再释放内存。
void nfs_client_t::free_or_rdma(rpc_op_t *rop, void *buf)
{
#ifdef WITH_RDMACM
    // 普通连接从 XDR 的堆内存登记表中撤销这次分配。
    if (!rdma_conn)
    {
#endif
        // 移除待回收记录，避免上下文重置时重复释放。
        xdr_del_malloc(rop->xdrs, buf);
        // 已解除托管的普通缓冲由当前调用直接释放。
        free(buf);
#ifdef WITH_RDMACM
    }
    else
    {
        // 清空关联的数据块，防止 RDMA 完成路径再次回收同一地址。
        xdr_set_rdma_chunk(rop->xdrs, NULL);
        // 将注册内存交还原连接的设备分配器。
        rdma_free(buf);
    }
#endif
}

void nfs_proxy_t::daemonize_fork(int *notifyfd)
{
    if (fork())
    {
        // Parent - check status
        close(notifyfd[1]);
        int child_errno = 1;
        (void)read(notifyfd[0], &child_errno, sizeof(child_errno));
        exit(child_errno);
    }
    setsid();
    if (fork())
        exit(0);
}

void nfs_proxy_t::daemonize_reopen_stdio()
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

void nfs_proxy_t::write_pid()
{
    int fd = open(pidfile.c_str(), O_WRONLY|O_CREAT|O_TRUNC, 0666);
    if (fd < 0)
    {
        fprintf(stderr, "Failed to create pid file %s: %s (code %d)\n", pidfile.c_str(), strerror(errno), errno);
        return;
    }
    auto pid = std::to_string(getpid());
    if (write(fd, pid.c_str(), pid.size()) < 0)
    {
        fprintf(stderr, "Failed to write pid to %s: %s (code %d)\n", pidfile.c_str(), strerror(errno), errno);
    }
    close(fd);
}

// 记录本次本地挂载子进程的编号，供子进程退出通知使用。
static pid_t wanted_pid = 0;
// 父进程在驱动 RPC 的同时检查挂载子进程是否已结束。
static bool child_finished = false;
// 保存等待调用返回的子进程状态，用来判断挂载是否成功。
static int child_status = -1;

// 收到子进程状态变化通知时唤起挂载结果检查。
void single_child_handler(int signal)
{
    // 让父进程的挂载等待循环在下次检查时结束。
    child_finished = true;
    // 非阻塞收取目标子进程状态，避免信号处理期间等待。
    waitpid(wanted_pid, &child_status, WNOHANG);
}

// 让子进程执行本地挂载，父进程同时为该挂载提供 NFS 服务。
void nfs_proxy_t::mount_fs()
{
    // 先检查目标目录是否已经出现在本机挂载表中。
    check_already_mounted();
    // 安装子进程状态通知，以便父进程继续驱动网络事件。
    signal(SIGCHLD, single_child_handler);
    // 将系统挂载操作与代理的请求处理循环分开执行。
    auto pid = fork();
    // 无法创建挂载子进程时中止本次启动。
    if (pid < 0)
    {
        fprintf(stderr, "Failed to fork: %s (code %d)\n", strerror(errno), errno);
        exit(1);
    }
    // 父进程保留现有监听和集群客户端，等待挂载结果。
    if (pid > 0)
    {
        // Parent - loop and wait until child finishes
        // 保存需要收取退出状态的挂载子进程编号。
        wanted_pid = pid;
        // 挂载尚未完成时，临时连接关闭不能触发自动退出。
        exit_on_umount = false;
        // 等待子进程结束期间持续为本机挂载请求提供服务。
        while (!child_finished)
        {
            // 推进挂载协商需要的 RPC 以及相关集群操作。
            ringloop->loop();
            // 等待新事件或子进程状态变化。
            ringloop->wait();
        }
        // 子进程异常结束或退出码非零都视为挂载失败。
        if (!WIFEXITED(child_status) || WEXITSTATUS(child_status) != 0)
        {
            // Mounting failed
            // 挂载未成功时不再维持本地代理服务。
            exit(1);
        }
        if (fsname != "")
            fprintf(stderr, "Successfully mounted VitastorFS %s at %s\n", fsname.c_str(), mountpoint.c_str());
        else
            fprintf(stderr, "Successfully mounted Vitastor pseudo-FS at %s\n", mountpoint.c_str());
        // 只有指定了预读量时才调整新挂载的预读设置。
        if (readahead != UINT64_MAX)
            // 在挂载设备已经可见后设置预读大小。
            set_readahead();
        // 挂载成功后重置主循环的结束标记。
        finished = false;
        // 重新允许最后一条连接关闭时检查卸载状态。
        exit_on_umount = true;
    }
    else
    {
        // Child
        // 将本机地址与配置的导出路径组合为挂载源。
        std::string src = ("localhost:"+export_root);
        // 固定使用第三版 NFS 和 TCP，并让挂载服务与文件服务使用实际监听端口。
        std::string opts = ("port="+std::to_string(listening_port)+",mountport="+std::to_string(listening_port)+",nfsvers=3,nolock,tcp");
        // 跟踪用户是否显式选择了硬挂载或异步写入。
        bool hard = false, async = false;
        // 逐项筛选混合参数，避免代理配置被传给系统挂载程序。
        for (auto & opt: explode(",", mountopts, true))
        {
            // 识别硬挂载选项，后面不再追加默认软挂载选项。
            if (opt == "hard")
                hard = true;
            // 识别异步选项，后面不再追加默认同步选项。
            else if (opt == "async")
                async = true;
            // 排除代理已经确定的端口、协议版本、传输方式和显式代理选项。
            else if (opt.substr(0, 4) != "port" && opt.substr(0, 9) != "mountport" &&
                opt.substr(0, 7) != "nfsvers" && opt.substr(0, 5) != "proto" &&
                opt != "udp" && opt != "tcp" && opt != "rdma" &&
                // -- is an explicit vitastor config marker
                opt.substr(0, 2) != "--")
            {
                // 检查剩余参数是否为需要进一步区分的键值对。
                auto eq = opt.find("=");
                bool nonmnt = false;
                // 只有带值选项才按名称检查是否属于代理。
                if (eq != std::string::npos)
                {
                    // 截取等号之前的配置名进行保留项匹配。
                    auto optname = opt.substr(0, eq);
                    // pool= is our reserved option; real NFS options don't contain _
                    // 默认池、预读量和带下划线的配置由代理自行消费。
                    if (optname == "pool" || optname == "readahead" || optname.find("_") != std::string::npos)
                        nonmnt = true;
                }
                // 其余普通挂载选项才追加到系统调用参数中。
                if (!nonmnt)
                    opts += ","+opt;
            }
        }
        // 没有请求硬挂载时追加软挂载默认值。
        if (!hard)
            opts += ",soft";
        // 没有请求异步写入时追加同步挂载默认值。
        if (!async)
            opts += ",sync";
        // 将挂载源、目标目录和筛选后的选项作为独立参数传递。
        const char *args[] = { "mount", src.c_str(), mountpoint.c_str(), "-o", opts.c_str(), NULL };
        // 用系统挂载程序替换子进程，父进程继续处理 NFS 请求。
        execvp("mount", (char* const*)args);
        fprintf(stderr, "Failed to run mount %s %s -o %s: %s (code %d)\n",
            src.c_str(), mountpoint.c_str(), opts.c_str(), strerror(errno), errno);
        // 程序替换失败时以非零状态通知等待中的父进程。
        exit(1);
    }
}

// 在本机挂载表中核对规范化后的目标目录，防止重复挂载。
void nfs_proxy_t::check_already_mounted()
{
    // 先解析目标目录的实际路径，便于与挂载记录比较。
    std::string realpoint = realpath_str(mountpoint, false);
    // 无法得到实际路径时跳过这次预检查。
    if (realpoint == "")
    {
        return;
    }
    // 读取当前进程可见的挂载记录。
    std::string mountstr = read_file("/proc/mounts");
    // 挂载表没有可读内容时不据此认定目标已被占用。
    if (mountstr == "")
    {
        return;
    }
    // 按行拆分，每行对应一个挂载记录。
    auto mounts = explode("\n", mountstr, true);
    // 逐条核对已有挂载的目标路径。
    for (auto & str: mounts)
    {
        // 拆出挂载源和目录等字段。
        auto mnt = explode(" ", str, true);
        // 第二个字段与目标实际路径一致时判定为重复挂载。
        if (mnt.size() >= 2 && mnt[1] == realpoint)
        {
            fprintf(stderr, "%s is already mounted\n", mountpoint.c_str());
            // 已有挂载占用该目录时终止当前启动。
            exit(1);
        }
    }
}

void nfs_proxy_t::set_readahead()
{
    std::string realpoint = realpath_str(mountpoint, false);
    if (realpoint == "")
    {
        return;
    }
    struct stat mp_st;
    if (stat(realpoint.c_str(), &mp_st) < 0)
    {
        fprintf(stderr, "Failed to set readahead: stat %s failed: %s (code %d)\n", realpoint.c_str(), strerror(errno), errno);
        return;
    }
    char *parent = dirname((char*)realpoint.c_str());
    struct stat parent_st;
    if (stat(parent, &parent_st) < 0)
    {
        fprintf(stderr, "Failed to set readahead: stat %s failed: %s (code %d)\n", parent, strerror(errno), errno);
        return;
    }
    if (mp_st.st_dev == parent_st.st_dev)
    {
        fprintf(stderr, "Failed to set readahead: %s is not a mountpoint\n", realpoint.c_str());
        return;
    }
    std::string bdi = "/sys/class/bdi/"+std::to_string(major(mp_st.st_dev))+
        ":"+std::to_string(minor(mp_st.st_dev));
    system(("udevadm trigger --settle "+bdi).c_str());
    int r = write_file(bdi+"/read_ahead_kb", std::to_string(readahead/1024));
    if (r != 0)
    {
        fprintf(stderr, "Failed to set readahead: %s (code %d)\n", strerror(-r), -r);
    }
}

// 连接销毁后核对本机挂载状态，决定是否结束本地代理。
void nfs_proxy_t::check_exit()
{
    // 仍有活动连接或未允许卸载退出时保持服务运行。
    if (active_connections || !exit_on_umount)
    {
        return;
    }
    fprintf(stderr, "All active NFS connections are closed, checking /proc/mounts\n");
    // 最后一条连接关闭后读取系统挂载表，区分临时断连和真正卸载。
    std::string mountstr = read_file("/proc/mounts");
    // 无法取得挂载记录时保留服务，避免仅凭空结果退出。
    if (mountstr == "")
    {
        return;
    }
    // 生成与本实例文件服务端口对应的挂载选项。
    auto port_opt = "port="+std::to_string(listening_port);
    // 同时接受挂载协议端口指向本实例的记录。
    auto mountport_opt = "mountport="+std::to_string(listening_port);
    // 按行拆分挂载表以检查每一个挂载。
    auto mounts = explode("\n", mountstr, true);
    // 逐条查找仍使用本机代理地址和端口的挂载。
    for (auto & str: mounts)
    {
        // 从记录中分离文件系统类型和选项字段。
        auto opts = explode(" ", str, true);
        // 筛选类型以 NFS 开头且含挂载选项的记录。
        if (opts[2].size() >= 3 && opts[2].substr(0, 3) == "nfs" && opts.size() >= 4)
        {
            // 按逗号逐项检查当前挂载的连接参数。
            opts = explode(",", opts[3], true);
            // 每个挂载单独记录是否匹配本实例端口。
            bool port_found = false;
            // 地址也必须在同一条挂载记录中匹配。
            bool addr_found = false;
            // 遍历本条记录的全部选项，分别寻找地址和端口证据。
            for (auto & opt: opts)
            {
                // 文件端口或挂载端口任一匹配即可满足端口条件。
                if (opt == port_opt || opt == mountport_opt)
                    port_found = true;
                // 文件服务地址或挂载地址指向本机回环时满足地址条件。
                if (opt == "addr=127.0.0.1" || opt == "mountaddr=127.0.0.1")
                    addr_found = true;
            }
            // 同一挂载同时匹配地址与端口时继续提供服务。
            if (port_found && addr_found)
            {
                // OK, do not unmount
                fprintf(stderr, "NFS mount to 127.0.0.1:%d still active, leaving server active\n", listening_port);
                // 即使暂时没有连接，也为仍存在的挂载保留代理。
                return;
            }
        }
    }
    fprintf(stderr, "NFS mount to 127.0.0.1:%d not found, exiting\n", listening_port);
    // Not found, unmount
    // 遍历结束仍未找到对应挂载，通知主循环退出。
    finished = true;
}

// 保存当前服务实例，供终止信号处理函数请求退出。
nfs_proxy_t *srv = NULL;

// 将中断和终止信号转换成代理主循环的停止请求。
static void handle_sigint(int sig)
{
    // 仅在服务对象存在时传递停止意图。
    if (srv)
    {
        // 通过实例设置结束标记，资源释放留给主入口。
        srv->request_stop();
    }
}

// 建立代理实例，解析启动方式并在服务循环结束后统一销毁。
int main(int narg, const char *args[])
{
    setvbuf(stdout, NULL, _IONBF, 0);
    setvbuf(stderr, NULL, _IONBF, 0);
    // 寻找执行路径的最后一个分隔符以识别实际入口名称。
    exe_name = strrchr(args[0], '/');
    // 保留程序短名，使同一可执行文件能识别不同挂载助手入口。
    exe_name = exe_name ? exe_name+1 : args[0];
    // 创建持有集群客户端、监听和连接集合的服务对象。
    srv = new nfs_proxy_t();
    // 用户中断时请求代理结束运行。
    signal(SIGINT, handle_sigint);
    // 进程终止通知也走相同的停止路径。
    signal(SIGTERM, handle_sigint);
    // 先将命令参数转换成配置，再初始化后端并进入服务循环。
    srv->run(nfs_proxy_t::parse_args(narg, args));
    // 运行入口返回后执行代理析构和客户端同步收尾。
    delete srv;
    // 正常退出服务循环后向调用方返回成功状态。
    return 0;
}
