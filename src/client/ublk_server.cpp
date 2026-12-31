// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
// ublk-based Vitastor block device in userspace

#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <sys/ioctl.h>
#include <dirent.h>

#include <fcntl.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <sys/mman.h>
#include <unistd.h>

#include "../liburing/include/ublk_cmd.h"
#include "cluster_client.h"
#include "epoll_manager.h"
#include "str_util.h"

const char *exe_name = NULL;

// Kernel-internal ENOTSUPP is not exposed by all userspace headers
#ifndef ENOTSUPP
#define ENOTSUPP 524
#endif

const char *help_text =
    "Vitastor ublk server " VITASTOR_VERSION "\n"
    "(c) Vitaliy Filippov, 2025+ (VNPL-1.1)\n"
    "\n"
    "COMMANDS:\n"
    "\n"
    "vitastor-ublk map [OPTIONS] (--image <image> | --pool <pool> --inode <inode> --size <size in bytes>)\n"
    "  Map a ublk device. Options:\n"
    "  --recover\n"
    "    Recover a mapped device if the previous ublk server is dead.\n"
    "  --queue_depth 256\n"
    "    Maximum queue size for the device.\n"
    "  --max_io_size 1M\n"
    "    Maximum single I/O size for the device. Default: max(1 MB, pool block size * EC part count).\n"
    "  --readonly\n"
    "    Make the device read-only.\n"
    "  --hdd\n"
    "    Mark the device as rotational.\n"
    "  --dev_num N\n"
    "    Use the specified device /dev/ublkbN instead of automatic selection (alternative syntax\n"
    "    to /dev/ublkbN positional parameter).\n"
    "  --pidfile /run/ublk_pid_file.pid\n"
    "    Write process ID to the specified file.\n"
    "  --logfile /path/to/log/file.txt\n"
    "    Write log messages to the specified file instead of dropping them (in background mode)\n"
    "    or printing them to the standard output (in foreground mode).\n"
    "  --foreground 1\n"
    "    Stay in foreground, do not daemonize.\n"
    "\n"
    "vitastor-ublk unmap [--force] /dev/ublkb<N>\n"
    "  Unmap a Vitastor ublk device. Do not check if it's actually mapped if --force is specified.\n"
    "\n"
    "vitastor-ublk ls [--json]\n"
    "  List mapped Vitastor ublk devices, optionally in JSON format.\n"
    "\n"
    "Use vitastor-ublk --help <command> for command details or vitastor-ublk --help --all for all details.\n"
    "\n"
    "All usual Vitastor config options like --config_path <path_to_config> may also be specified in CLI.\n"
;

// 环上暂时没有空位时，保存一次取请求或回交结果所需的全部参数。
struct ublk_request
{
    // 区分首次取请求与交回上一笔结果后继续取请求的命令。
    uint64_t ublk_cmd;
    // 第 0 队列内的 tag，同时定位描述符和该请求的数据缓冲区。
    int index;
    // 回交命令要带给内核的完成值，首次取请求时填零。
    int result;
};

// 将一个 ublk 设备的单队列请求交给集群客户端，并用原 tag 回交结果。
class ublk_server
{
protected:
    // 按名称映射时用它订阅镜像元数据，后续请求从订阅配置取 inode。
    std::string image_name;
    // 非零时直接指定含池号的 inode，零表示每次从 watch 读取当前编号。
    uint64_t inode = 0;
    // 前端期望的设备字节容量，提交内核参数时换成 512 字节扇区数。
    uint64_t device_size = 0;
    // 新建时默认让内核分配设备号，恢复时必须明确指定已有设备。
    int req_dev_num = -1;
    // 新设备声明只读时也不向内核公布丢弃能力。
    bool readonly = false;
    // 控制新设备是否向块层声明为旋转介质。
    bool hdd = false;
    // 为真时接管旧设备并沿用其队列参数，跳过新建设备流程。
    bool recover = false;
    // 新建队列申请的 tag 数，实际分配缓冲区时以设备返回的深度为准。
    uint16_t queue_depth = 256;
    // 单次 I/O 的配置上限以字节计，零表示根据池布局选择默认值。
    uint32_t max_io_size = 0;

    // 控制命令、队列收发和集群网络共用这一个 io_uring 事件循环。
    ring_loop_t *ringloop = NULL;
    // 把文件描述符事件接入共享循环，并为集群客户端提供定时器。
    epoll_manager_t *epmgr = NULL;
    // 接收块请求转换出的集群操作，完成后通过各操作的回调交还结果。
    cluster_client_t *cli = NULL;
    // 只有按名称映射时才持有观察对象，用于读取容量、当前 inode 和父镜像。
    inode_watch_t *watch = NULL;
    // 标记尚待准备的容量更新，取得提交项后就清除，不等待内核确认。
    bool size_changed = false;
    // 启动或结束恢复命令成功后才允许消费者向内核更新容量。
    bool started = false;
    // Discard / write zeroes: the unit the OSD deletes and a buffer of zeros
    // 一个完整对象承载的数据字节数，零表示不能按对象删除。
    uint64_t delete_block = 0;
    // 各零写子操作共用这块预先清零的内存作为只读数据源。
    uint8_t *zero_buf = NULL;

    std::string logfile = "/dev/null";
    std::string pidfile;

public:
    // 在打开控制设备前创建能够容纳 ublk 命令体的提交环。
    ublk_server()
    {
        // 关闭多线程模式并启用 128 字节 SQE，命令体从 addr3 所在位置开始。
        ringloop = new ring_loop_t(RINGLOOP_DEFAULT_SIZE, false, true);
    }

    // 命令正常返回后，先销毁事件循环的使用者，再关闭设备并释放各 tag 的内存。
    ~ublk_server()
    {
        // 只有映射路径创建客户端，销毁时其依赖的事件设施仍然存在。
        if (cli)
        {
            delete cli;
            cli = NULL;
        }
        // 客户端退出后再撤掉为它提供事件和定时器的管理器。
        if (epmgr)
        {
            delete epmgr;
            epmgr = NULL;
        }
        // 释放共享环及其跟踪提交项的回调存储。
        if (ringloop)
        {
            delete ringloop;
            ringloop = NULL;
        }
        // 控制节点可能尚未打开，只关闭已取得的描述符。
        if (ctrl_fd >= 0)
        {
            close(ctrl_fd);
            ctrl_fd = -1;
        }
        // 启动队列后保留的字符设备描述符在此关闭。
        if (cdev_fd >= 0)
        {
            close(cdev_fd);
            cdev_fd = -1;
        }
        // 每个 tag 都独立分配了对齐缓冲区，逐个归还后再清空指针表。
        for (auto & buf: buffers)
        {
            free(buf);
        }
        buffers.clear();
    }

    static json11::Json::object parse_args(int narg, const char *args[])
    {
        json11::Json::object cfg;
        int pos = 0;
        for (int i = 1; i < narg; i++)
        {
            if (!strcmp(args[i], "-h") || !strcmp(args[i], "--help"))
            {
                cfg["help"] = 1;
            }
            else if (args[i][0] == '-' && args[i][1] == '-')
            {
                const char *opt = args[i]+2;
                cfg[opt] = !strcmp(opt, "json") || !strcmp(opt, "all") ||
                    !strcmp(opt, "readonly") || !strcmp(opt, "hdd") || !strcmp(opt, "recover") ||
                    !strcmp(opt, "force") || i == narg-1 ? "1" : args[++i];
            }
            else if (pos == 0)
            {
                cfg["command"] = args[i];
                pos++;
            }
            else if (pos == 1)
            {
                char c = 0;
                int n = 0;
                if (sscanf(args[i], "/dev/ublkb%d%c", &n, &c) == 1)
                    cfg["dev_num"] = n;
                else if (sscanf(args[i], "/dev/ublkc%d%c", &n, &c) == 1)
                    cfg["dev_num"] = n;
                else
                    cfg["dev_num"] = args[i];
                pos++;
            }
        }
        return cfg;
    }

    // 信号处理函数只登记停止请求，把客户端同步留给服务循环。
    void request_stop()
    {
        // 等待元数据的循环和运行中的服务循环都会检查此标记。
        stop = true;
    }

    // 根据命令选择长期运行的映射服务或一次性的设备控制操作。
    void exec(json11::Json cfg)
    {
        if (cfg["help"].bool_value())
        {
            goto help;
        }
        // 映射命令负责建立客户端并持续接收内核块请求。
        if (cfg["command"] == "map")
        {
            // 将镜像选择、队列参数和恢复选项一起交给启动流程。
            start(cfg);
        }
        // 解除映射直接向内核操作指定设备，无需连接集群。
        else if (cfg["command"] == "unmap")
        {
            // 数字类型和字符串“0”都可表示设备零，其他字符串须能解析出非零编号。
            if (!cfg["dev_num"].is_number() &&
                cfg["dev_num"].string_value() != "0" &&
                !cfg["dev_num"].uint64_value())
            {
                fprintf(stderr, "device name or number is missing\n");
                // 缺少可用编号时退出，避免把缺省值当成设备零。
                exit(1);
            }
            // 先探测控制命令版本，再选择停用和删除设备的命令。
            open_control();
            // unpriv 决定是否携带设备路径，wait 决定新版接口是否等待删除。
            unmap_device(cfg["dev_num"].uint64_value(), cfg["unpriv"].bool_value(), cfg["wait"].bool_value());
        }
        else if (cfg["command"] == "ls" || cfg["command"] == "list" || cfg["command"] == "list-mapped")
        {
            auto mapped = list_mapped();
            print_mapped(mapped, !cfg["json"].is_null());
        }
        else
        {
help:
            print_help(help_text, "vitastor-ublk", cfg["command"].string_value(), cfg["all"].bool_value());
            exit(0);
        }
    }

    // 解析映射目标并等待池配置就绪，建立或接管队列后驱动请求直至停止。
    void start(json11::Json cfg)
    {
        // Check options
        // 未传设备号时保留自动分配的负值，显式指定的零也是有效编号。
        if (cfg["dev_num"].string_value() != "" || cfg["dev_num"].is_number())
        {
            req_dev_num = cfg["dev_num"].uint64_value();
        }
        // 给出镜像名时优先使用元数据中的编号和容量。
        if (cfg["image"].string_value() != "")
        {
            // Use image name
            image_name = cfg["image"].string_value();
            // 保留零作为按名称查找的标志，避免把首次解析的编号固定下来。
            inode = 0;
        }
        else
        {
            // Use pool, inode number and size
            // 直接映射 inode 时没有容量订阅，必须把输入大小解析为字节。
            device_size = cfg["size"].is_string()
                ? parse_size(cfg["size"].string_value())
                : cfg["size"].uint64_value();
            // 容量缺失或解析为零时不能据此创建块设备。
            if (!device_size)
            {
                fprintf(stderr, "device size is missing\n");
                exit(1);
            }
            // 允许 inode 本身已经编码池号，也允许另传池号。
            inode = cfg["inode"].uint64_value();
            uint64_t pool = cfg["pool"].uint64_value();
            // 提供独立池号时将它合入后续集群操作使用的编号。
            if (pool)
            {
                inode = INODE_WITH_POOL(pool, inode);
            }
            // 最终编号必须指向某个池，才能确定布局和请求路由。
            if (!INODE_POOL(inode))
            {
                fprintf(stderr, "pool is missing\n");
                exit(1);
            }
        }
        // 只在用户未指定策略时允许客户端使用写回，实际启用仍取决于客户端配置。
        if (cfg["client_writeback_allowed"].is_null())
        {
            // ublk is always aware of fsync, so we allow write-back cache
            // by default if it's enabled
            // 复制配置对象以补入默认许可，再把更新后的配置传给客户端。
            auto obj = cfg.object_items();
            obj["client_writeback_allowed"] = true;
            cfg = obj;
        }
        // 只读和旋转介质标志用于新设备的块层属性。
        readonly = cfg["readonly"].bool_value();
        hdd = cfg["hdd"].bool_value();
        // 恢复模式将复用已有设备，不能让内核另选编号。
        recover = cfg["recover"].bool_value();
        // 未指定恢复目标时在建立集群连接前终止。
        if (recover && req_dev_num < 0)
        {
            fprintf(stderr, "device is missing\n");
            exit(1);
        }

        // Create client
        // 将客户端所需的事件与定时器接到 ublk 使用的同一环上。
        epmgr = new epoll_manager_t(ringloop);
        // 创建客户端后才能读取合并了配置文件的设备选项。
        cli = cluster_client_t::create(ringloop, epmgr->tfd, cfg);

        // cli->config contains merged config
        // 显式队列深度优先于合并配置中的 ublk_queue_depth。
        if (!cfg["queue_depth"].is_null())
        {
            queue_depth = cfg["queue_depth"].uint64_value();
        }
        // 两处都未配置时沿用成员初始化的 256 个 tag。
        else if (cli->config.find("ublk_queue_depth") != cli->config.end())
        {
            queue_depth = cli->config["ublk_queue_depth"].uint64_value();
        }
        // 命令行给出的单次 I/O 上限按大小字符串解析。
        if (!cfg["max_io_size"].is_null())
        {
            max_io_size = parse_size(cfg["max_io_size"].string_value());
        }
        // 未显式指定时再查客户端配置，兼容带单位的字符串和字节数。
        else if (cli->config.find("ublk_max_io_size") != cli->config.end())
        {
            max_io_size = cli->config["ublk_max_io_size"].is_string()
                ? parse_size(cli->config["ublk_max_io_size"].string_value())
                : cli->config["ublk_max_io_size"].uint64_value();
        }

        // Load image metadata
        // 驱动元数据加载，直到客户端就绪或收到停止请求。
        while (!cli->is_ready() && !stop)
        {
            // 派发已完成的网络和定时器事件，让客户端推进初始化。
            ringloop->loop();
            // 回调可能刚刚满足退出条件，此时不能再阻塞等待下一条事件。
            if (cli->is_ready() || stop)
                break;
            // 仍缺元数据时等下一条完成通知再检查。
            ringloop->wait();
        }
        // 初始化期间被要求停止就直接返回，尚未向内核申请设备。
        if (stop)
        {
            return;
        }
        // 固定 inode 已由调用方提供容量，只有按名映射才建立观察对象。
        if (!inode)
        {
            // 读取当前镜像配置并登记后续同名镜像的元数据变化。
            watch = cli->st_cli->watch_inode(image_name);
            // 用订阅返回的字节容量初始化内核设备大小。
            device_size = watch->cfg.size;
            // 未解析出 inode 或容量为零时拒绝启动映射。
            if (!watch->cfg.num || !device_size)
            {
                // Image does not exist
                fprintf(stderr, "Image %s does not exist\n", image_name.c_str());
                exit(1);
            }
            // 订阅回调只登记容量变化，实际控制命令由环消费者准备。
            watch->callback = [this](inode_watch_t* watch) { on_change_watch(); };
        }
        // 客户端不能保证立即提交时，向块层声明易失缓存以接收刷新请求。
        const bool writeback = !cli->get_immediate_commit(inode ? inode : watch->cfg.num);
        // 从实际映射目标的池号查出块大小、位图粒度与纠删码布局。
        auto pool_it = cli->st_cli->pool_config.find(INODE_POOL(inode ? inode : watch->cfg.num));
        // 找不到池就无法确定合法的 I/O 粒度，终止映射。
        if (pool_it == cli->st_cli->pool_config.end())
        {
            fprintf(stderr, "Pool %u does not exist\n", INODE_POOL(inode ? inode : watch->cfg.num));
            exit(1);
        }
        auto & pool_cfg = pool_it->second;
        // 复制池只算一份数据，纠删码池按去掉校验分片后的数据宽度计算对象字节数。
        uint32_t pg_data_size = pool_cfg.data_block_size * (pool_cfg.scheme == POOL_SCHEME_REPLICATED
            ? 1 : pool_cfg.pg_size-pool_cfg.parity_chunks);
        // 显式上限必须是二的幂，零通过此检查并在下方选择默认值。
        if (max_io_size & (max_io_size-1))
        {
            fprintf(stderr, "max_io_size must be a power of 2\n");
            exit(1);
        }
        // 默认缓冲区至少为 1 MiB，并且能容纳一个完整数据对象。
        uint32_t buf_size = max_io_size ? max_io_size : (1024*1024 < pg_data_size ? pg_data_size : 1024*1024);
        // 用池位图的字节粒度设置新设备的逻辑块、物理块及最小 I/O。
        uint32_t bitmap_granularity = pool_cfg.bitmap_granularity;
        // 删除范围只能覆盖完整对象，后续按此宽度向内对齐两端。
        delete_block = pg_data_size;
        // 按本次计算的单次 I/O 上限分配所有零写共用的数据源。
        zero_buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, buf_size);
        // 一次清零后，各子写只引用所需长度，无需逐请求填充。
        memset(zero_buf, 0, buf_size);

        load_module();

        bool bg = cfg["foreground"].is_null();
        logfile = cfg["logfile"].string_value();
        pidfile = cfg["pidfile"].string_value();

        // 通过控制节点探测内核接受的命令编码。
        open_control();
        // 接管旧设备时保留内核已有的队列深度和单次缓冲区大小。
        if (recover)
        {
            // 确认旧服务已消失并通知内核开始用户态恢复。
            recover_device(req_dev_num);
            // The kernel keeps the pre-crash device capacity across recovery, so
            // always reconcile it with the current image size once the device starts
            // 即使还没收到镜像变化通知，恢复后也要重新提交当前容量。
            size_changed = true;
        }
        else
        {
            // 新建时将缓存、只读及介质属性连同队列和池布局一起交给内核。
            add_device(
                req_dev_num,
                (writeback ? UBLK_ATTR_VOLATILE_CACHE : 0) |
                (readonly ? UBLK_ATTR_READ_ONLY : 0) | (hdd ? UBLK_ATTR_ROTATIONAL : 0),
                queue_depth, bitmap_granularity, buf_size, pg_data_size, device_size
            );
        }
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
        // 在每轮完成事件派发后检查待更新容量和因环满而推迟的请求。
        consumer.loop = [this]()
        {
            // Not before START_DEV or after stop: UPDATE_SIZE on a device without a disk crashes unpatched 6.16-6.19 kernels
            // 设备启动完成且仍在服务时才允许更新容量。
            if (size_changed && started && !stop)
                // 尝试把最新容量排入控制队列，缺少提交项时留到下一轮。
                try_resize();
            // 容量没有变化时也要利用本轮释放的环槽重试队列命令。
            submit_postponed();
        };
        // 启动控制命令等待完成期间也会驱动这个消费者。
        ringloop->register_consumer(&consumer);
        // 先为各 tag 挂接取请求命令，再启动新设备或结束恢复。
        start_device(recover);
        // 同步启动命令已成功返回，从此允许消费者提交容量更新。
        started = true;
        if (pidfile != "")
            write_pid();
        if (bg)
        {
            daemonize_reopen_stdio();
            int ok = 0;
            (void)write(notifyfd[1], &ok, sizeof(ok));
            close(notifyfd[1]);
        }
        else
            printf("/dev/ublkb%d\n", ublk_dev.dev_id);
        // 进入服务循环前重新清除停止标记。
        stop = false;
        // 信号处理函数或取请求返回设备已移除时会置位 stop。
        while (!stop)
        {
            // 派发队列和客户端完成回调，再运行已注册的消费者。
            ringloop->loop();
            // 本轮派发结束后等待下一条完成事件，返回循环头再检查 stop。
            ringloop->wait();
        }
        // 退出服务时驱动客户端同步至回调完成，此处不检查同步操作的返回码。
        cli->flush();
        // 同步期间仍可推进队列，结束后才撤销本对象的环消费者。
        ringloop->unregister_consumer(&consumer);
    }

    void load_module()
    {
        if (access("/sys/module/ublk_drv", F_OK) == 0)
        {
            return;
        }
        int r;
        if ((r = system("modprobe ublk_drv")) != 0)
        {
            if (r < 0)
                perror("Failed to load ublk_drv kernel module");
            else
                fprintf(stderr, "Failed to load ublk_drv kernel module\n");
            exit(1);
        }
    }

    void daemonize_fork(int *notifyfd)
    {
        if (fork())
        {
            // Parent - check status
            close(notifyfd[1]);
            int child_errno = 1;
            (void)read(notifyfd[0], &child_errno, sizeof(child_errno));
            if (!child_errno)
                printf("/dev/ublkb%d\n", ublk_dev.dev_id);
            exit(child_errno);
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

    void write_pid()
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

    json11::Json::object list_mapped()
    {
        int n_in_dev = 0;
        DIR *d = opendir("/dev");
        if (!d)
        {
            fprintf(stderr, "Failed to list /dev: %s (code %d)\n", strerror(errno), errno);
            exit(1);
        }
        dirent *ent;
        while ((ent = readdir(d)) != NULL)
        {
            if (!strncmp(ent->d_name, "ublkc", strlen("ublkc")))
                n_in_dev++;
        }
        closedir(d);
        json11::Json::object mapped;
        const char *self_filename = exe_name;
        for (int i = 0; exe_name[i] != 0; i++)
        {
            if (exe_name[i] == '/')
                self_filename = exe_name+i+1;
        }
        char path[64] = { 0 };
        int dev_num = -1, n_in_ctrl = 0;
        open_control();
        while (true)
        {
            dev_num++;
            int res = get_dev_info(dev_num, false);
            if (res == -ENODEV)
            {
                if (n_in_ctrl >= n_in_dev)
                    break;
                continue;
            }
            n_in_ctrl++;
            sprintf(path, "/proc/%d/cmdline", ublk_dev.ublksrv_pid);
            std::string cmdline = read_file(path);
            if (cmdline == "")
            {
                // Process is dead
                mapped["/dev/ublkb"+std::to_string(dev_num)] = json11::Json::object{{"dead", true}};
                continue;
            }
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
                    json11::Json::object cfg = ublk_server::parse_args(argv.size(), argv.data());
                    if (cfg["command"] == "map")
                    {
                        cfg.erase("command");
                        cfg["pid"] = ublk_dev.ublksrv_pid;
                        mapped["/dev/ublkb"+std::to_string(dev_num)] = cfg;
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
    // 信号或设备移除置位后，初始化和服务循环据此决定何时退出。
    bool stop = false;
    // 默认使用带 ioctl 编码的新命令，特性探测确认不支持时回退。
    bool new_opcodes = true;
    // 接收内核返回的 64 位特性掩码，当前仅按探测返回码选择命令版本。
    uint64_t ublk_features = 0;
    // 等待字符节点的累计上限，实际循环每次休眠 100 微秒并把计数加 100。
    int max_wait_time_ms = 5000;
    // 前者发送设备控制命令，后者映射队列并收发 I/O，负值表示未打开。
    int ctrl_fd = -1, cdev_fd = -1;
    // 新建或查询设备时与内核交换设备号、队列参数及服务进程编号。
    ublksrv_ctrl_dev_info ublk_dev = {};
    // 内核共享的只读描述符数组，取请求成功后按 tag 读取对应条目。
    ublksrv_io_desc *ublk_queue = NULL;
    // 每个 tag 固定使用一块独立数据内存，命令与集群操作引用同一地址。
    std::vector<uint8_t*> buffers;
    // 注册到共享环的回调负责重试延期命令和发起容量更新。
    ring_consumer_t consumer;
    // 未能取得 SQE 的命令从尾部压入和取出，保留原 tag 与完成值。
    std::vector<ublk_request> postponed_requests;

    // 打开全局控制节点，用特性查询的返回码确定后续控制和 I/O 命令版本。
    void open_control()
    {
        // 设备创建、查询、启动和删除都通过这个描述符发出。
        ctrl_fd = open("/dev/ublk-control", O_RDWR);
        // 控制节点打不开时无法继续建立或管理设备。
        if (ctrl_fd < 0)
        {
            fprintf(stderr, "Failed to open /dev/ublk-control: %s (code %d)\n", strerror(errno), errno);
            exit(1);
        }
        // Check features
        // 用新版命令读取八字节特性掩码，并等待内核给出探测结果。
        int res = sync_ublk_cmd(UBLK_U_CMD_GET_FEATURES, &ublk_features, 8, 0);
        // 仅在特性探测阶段把这三种错误视为旧接口的兼容信号。
        if (res == -EOPNOTSUPP || res == -ENODEV || res == -ENOTSUPP)
        {
            // Linux 6.0-6.4 lacks GET_FEATURES and returns ENODEV or ENOTSUPP for it
            // 后续创建、启动和队列取交请求都改用旧命令号。
            new_opcodes = false;
        }
        // 其他非零结果无法靠切换命令版本解释，直接终止操作。
        else if (res != 0)
        {
            fprintf(stderr, "Failed to get ublk features: %s (code %d)\n", strerror(-res), res);
            exit(1);
        }
    }

    // 申请可恢复的单队列设备，等待字符节点出现后设置容量、块布局和丢弃上限。
    void add_device(int32_t dev_num, uint32_t attrs, uint16_t queue_depth, uint32_t phys_block_size,
        uint32_t max_io_buf_bytes, uint64_t opt_block_size, uint64_t device_size)
    {
        // Add device
        // 传入指定编号或自动分配标志，成功后从同一结构读取实际设备号。
        ublk_dev.dev_id = dev_num;
        // 本服务只映射队列零，所有 tag 都属于这一条硬件队列。
        ublk_dev.nr_hw_queues = 1;
        // 请求的队列深度决定可同时挂接多少个取请求槽。
        ublk_dev.queue_depth = queue_depth;
        // 告知内核每个 tag 的数据缓冲区最多能容纳多少字节。
        ublk_dev.max_io_buf_bytes = max_io_buf_bytes;
        // 允许服务重启后接管设备，并请求内核重新发出中断时尚未完成的 I/O。
        ublk_dev.flags = UBLK_F_USER_RECOVERY | UBLK_F_USER_RECOVERY_REISSUE;
        // 等待 ADD_DEV 回填设备信息，后续路径必须使用实际分配的编号。
        int res = sync_ublk_cmd(new_opcodes ? UBLK_U_CMD_ADD_DEV : UBLK_CMD_ADD_DEV, &ublk_dev, sizeof(ublk_dev));
        // 内核拒绝创建设备时停止，不能继续设置队列参数。
        if (res != 0)
        {
            fprintf(stderr, "Failed to add ublk device: %s (code %d)\n", strerror(-res), res);
            exit(1);
        }
        // Wait until the device appears
        // 字符节点按返回的设备号命名，队列映射也会使用这个节点。
        std::string ublkc_path = "/dev/ublkc"+std::to_string(ublk_dev.dev_id);
        int wait_time = 0;
        // 在累计计数达到上限前反复尝试打开可能尚未出现的设备节点。
        while (wait_time < max_wait_time_ms)
        {
            // 这里的打开只用于探测节点，正式服务阶段会重新以非阻塞方式打开。
            cdev_fd = open(ublkc_path.c_str(), O_RDWR);
            // 一旦打开成功便结束轮询。
            if (cdev_fd >= 0)
                break;
            // 只有节点尚不存在时继续等待，权限等其他错误立即终止。
            else if (errno != ENOENT)
            {
                fprintf(stderr, "Failed to open %s: %s (code %d)", ublkc_path.c_str(), strerror(errno), errno);
                exit(1);
            }
            // 每轮等待 100 微秒，累计值按同样的数值递增。
            usleep(100);
            wait_time += 100;
        }
        // 循环耗尽时也会走到这里，代码没有另设超时退出分支。
        close(cdev_fd);
        cdev_fd = -1;
        // Set device params
        // 内核用以二为底的指数表示推荐 I/O 大小。
        uint8_t io_opt_shift = 0;
        // 逐位右移整对象字节数，非二次幂大小会取向下的整数指数。
        while ((opt_block_size >> io_opt_shift) > 1)
        {
            io_opt_shift++;
        }
        // 同样把池位图粒度换成块大小指数。
        uint8_t phys_shift = 0;
        // 移到只剩最高有效位时，移位次数就是要提交的指数。
        while ((phys_block_size >> phys_shift) > 1)
        {
            phys_shift++;
        }
        // 在启动队列前一次性组织内核块层所需的设备参数。
        ublk_params params = {
            .len = sizeof(ublk_params),
            // 总是提供基本参数，仅可写且有删除粒度时启用丢弃参数组。
            .types = (uint32_t)(UBLK_PARAM_TYPE_BASIC | ((attrs & UBLK_ATTR_READ_ONLY) || !delete_block ? 0 : UBLK_PARAM_TYPE_DISCARD)),
            .basic = {
                .attrs = attrs, // UBLK_ATTR_READ_ONLY | UBLK_ATTR_ROTATIONAL | UBLK_ATTR_VOLATILE_CACHE | UBLK_ATTR_FUA
                // 逻辑块和物理块都按同一池粒度对齐。
                .logical_bs_shift = phys_shift,
                .physical_bs_shift = phys_shift,
                // 推荐按整对象发起 I/O，最小单位仍采用位图粒度。
                .io_opt_shift = io_opt_shift,
                .io_min_shift = phys_shift,
                // 将每个 tag 的字节容量换算成普通请求的最大扇区数。
                .max_sectors = max_io_buf_bytes / 512,
                .chunk_sectors = 0,
                // 内核容量只计完整的 512 字节扇区。
                .dev_sectors = device_size / 512,
                .virt_boundary_mask = 0,
            },
            .discard = {
                .discard_alignment = 0,
                // 丢弃粒度以字节表示，与后端可删除的完整对象等宽。
                .discard_granularity = (uint32_t)delete_block,
                // 丢弃无需传输等量数据，单次允许覆盖最多 1 GiB。
                .max_discard_sectors = (uint32_t)(1024*1024*1024 / 512),
                // 清零可能退化成整段写零，因此按单次缓冲区大小限制扇区数。
                .max_write_zeroes_sectors = max_io_buf_bytes / 512,
                // 每次丢弃只接受一段连续范围，供后续按首尾边界拆分。
                .max_discard_segments = 1,
            },
        };
        // 以不附带设备路径的形式同步提交参数，返回前保持栈上参数有效。
        res = sync_unpriv_cmd(false, new_opcodes ? UBLK_U_CMD_SET_PARAMS : UBLK_CMD_SET_PARAMS, &params, sizeof(params));
        // 参数设置失败时设备已经申请，当前路径直接退出，不再启动。
        if (res != 0)
        {
            fprintf(stderr, "Failed to set ublk device params: %s (code %d)\n", strerror(-res), res);
            exit(1);
        }
    }

    // 镜像订阅通知到达时合并容量变化，把内核更新留给事件循环。
    void on_change_watch()
    {
        // 其他元数据变化不需要重设块设备容量。
        if (device_size != watch->cfg.size)
        {
            // 保存最新字节数，连续通知可在提交前覆盖旧目标。
            device_size = watch->cfg.size;
            // 标记仍有一次容量更新需要准备。
            size_changed = true;
            // 让共享循环再运行一轮消费者，重新检查是否可以更新容量。
            ringloop->wakeup();
        }
    }

    // 异步提交当前容量，只有尚未取得 SQE 时才保留本次待办标记。
    void try_resize()
    {
        // UPDATE_SIZE 将新容量按 512 字节扇区数写入控制命令的 data[0]。
        io_uring_sqe *sqe = ublk_cmd(UBLK_U_CMD_UPDATE_SIZE, NULL, 0, 0, device_size / 512);
        // 环满时不清除 size_changed，消费者下一轮还能重试。
        if (!sqe)
        {
            return;
        }
        // 此次命令已有提交项，之后的新容量通知可以再次置位。
        size_changed = false;
        ring_data_t* data = ((ring_data_t*)sqe->user_data);
        // 按值保存本次目标容量，避免完成时把后来的容量误记为本次参数。
        data->callback = [this, size = device_size](ring_data_t *data)
        {
            // 内核拒绝更新时只报告错误，不重新设置待办标记。
            if (data->res != 0)
            {
                fprintf(stderr, "Failed to update size of /dev/ublkb%d to %ju bytes: %s (code %d)\n", ublk_dev.dev_id, size, strerror(-data->res), data->res);
            }
        };
        // 立即提交控制命令，完成结果由上面的回调接收。
        ringloop->submit();
    }

    // 把第 0 队列的内核请求描述符数组只读映射到服务进程。
    void map_ublk_queue()
    {
        // 映射长度必须覆盖完整页，先取得系统页大小。
        const unsigned page_sz = getpagesize();
        // 每个 tag 对应一条描述符，按实际队列深度计算后向上补齐整页。
        size_t cmd_buf_size = (ublk_dev.queue_depth * sizeof(ublksrv_io_desc) + page_sz-1) / page_sz * page_sz;
        //const unsigned queue_offset = (UBLK_MAX_QUEUE_DEPTH * sizeof(ublksrv_io_desc) + page_sz-1) / page_sz * page_sz;
        //off = q_id * queue_offset;
        // 单队列从偏移零映射共享描述符，读写数据另由 buffers 承载。
        ublk_queue = (ublksrv_io_desc*)mmap(0, cmd_buf_size, PROT_READ, MAP_SHARED | MAP_POPULATE, cdev_fd, 0);
        // 映射失败就无法根据完成的 tag 读取操作类型和扇区范围。
        if ((void*)ublk_queue == MAP_FAILED)
        {
            fprintf(stderr, "Failed to mmap() ublk queue buffer\n");
            exit(1);
        }
    }

    // 读取旧设备的队列配置，确认可接管后通知内核进入用户态恢复。
    void recover_device(uint32_t dev_num)
    {
        // 查询目标是调用者明确指定的旧设备。
        ublk_dev.dev_id = dev_num;
        // 由内核回填原队列深度、缓冲区字节上限及旧服务 PID。
        int res = sync_ublk_cmd(new_opcodes ? UBLK_U_CMD_GET_DEV_INFO : UBLK_CMD_GET_DEV_INFO, &ublk_dev, sizeof(ublk_dev));
        // 查询失败时不能用本次配置猜测旧设备的队列布局。
        if (res != 0)
        {
            fprintf(stderr, "Failed to get /dev/ublkb%u device info: %s (code %d)\n", dev_num, strerror(-res), res);
            exit(1);
        }
        // 映射偏移和请求命令都固定使用队列零，拒绝其他队列数量。
        if (ublk_dev.nr_hw_queues != 1)
        {
            fprintf(stderr, "Device /dev/ublkb%u is not supported because it has %d queues\n", dev_num, ublk_dev.nr_hw_queues);
            exit(1);
        }
        // 仅当内核记录了正的服务 PID 时才探测原进程。
        if (ublk_dev.ublksrv_pid > 0)
        {
            // 信号零只检查进程是否存在及访问权限，不向旧服务发送终止信号。
            res = kill(ublk_dev.ublksrv_pid, 0);
            // 探测成功说明旧服务仍在，拒绝第二个进程接管队列。
            if (res == 0)
            {
                fprintf(stderr, "Device /dev/ublkb%u is still alive, daemon PID is %u\n", dev_num, ublk_dev.ublksrv_pid);
                exit(1);
            }
            // 只有 ESRCH 能让此处继续恢复，权限不足等错误不能证明进程已消失。
            else if (errno != ESRCH)
            {
                fprintf(stderr, "Device /dev/ublkb%u is still alive, failed to check if the daemon with PID %u is running: %s (code %d)\n",
                    dev_num, ublk_dev.ublksrv_pid, strerror(errno), errno);
                exit(1);
            }
        }
        // Send the "start recovery" command
        // 先让内核切入恢复阶段，重新挂好各 tag 后再结束恢复。
        res = sync_unpriv_cmd(false, new_opcodes ? UBLK_U_CMD_START_USER_RECOVERY : UBLK_CMD_START_USER_RECOVERY, NULL, 0);
        // 内核未接受恢复请求时终止，不进入后续队列挂接。
        if (res != 0)
        {
            fprintf(stderr, "Failed to start /dev/ublkb%u device recovery: %s (code %d)\n", dev_num, strerror(-res), res);
            exit(1);
        }
    }

    // 为实际设备建立队列和每个 tag 的缓冲区，再请求内核开始派发 I/O。
    void start_device(bool recover)
    {
        // 新建使用内核分配的编号，恢复使用查询到的原设备编号。
        std::string ublkc_path = "/dev/ublkc"+std::to_string(ublk_dev.dev_id);
        // 保留非阻塞字符设备描述符，供队列映射和后续 URING_CMD 使用。
        cdev_fd = open(ublkc_path.c_str(), O_RDWR|O_NONBLOCK);
        // 正式打开失败时无法挂接队列，直接退出。
        if (cdev_fd < 0)
        {
            fprintf(stderr, "Failed to open %s: %s (code %d)", ublkc_path.c_str(), strerror(errno), errno);
            exit(1);
        }
        // FIXME Here we could optionally do ublk_get_queue_affinity
        // Map queue command buffer
        // 首次取请求完成前先建立可按 tag 查询的描述符数组。
        map_ublk_queue();
        // submit initial fetch requests to ublk driver
        // 按内核返回的实际深度为每个 tag 准备一条首次取请求命令。
        for (int i = 0; i < ublk_dev.queue_depth; i++)
        {
            // 每个 tag 单独分配设备允许的最大字节数，直到服务退出才释放。
            buffers.push_back((uint8_t*)memalign_or_die(MEM_ALIGNMENT, ublk_dev.max_io_buf_bytes));
            // 首次 FETCH 没有上笔结果，若环满则由 submit_request 保存待办。
            submit_request(new_opcodes ? UBLK_U_IO_FETCH_REQ : UBLK_IO_FETCH_REQ, i, 0);
        }
        // 将已准备好的 FETCH 一批提交，暂未取得槽位的命令仍留在延期表。
        ringloop->submit();
        // start device
        // 此时已完成可能的后台化，向内核登记实际负责队列的进程。
        ublk_dev.ublksrv_pid = getpid();
        // 恢复时结束接管，新建时启动设备，两种命令都携带当前服务 PID。
        int res = sync_unpriv_cmd(false, (recover
            ? (new_opcodes ? UBLK_U_CMD_END_USER_RECOVERY : UBLK_CMD_END_USER_RECOVERY)
            : (new_opcodes ? UBLK_U_CMD_START_DEV : UBLK_CMD_START_DEV)), NULL, 0, ublk_dev.ublksrv_pid);
        // 控制命令失败就退出，调用方不会把 started 置为真。
        if (res != 0)
        {
            fprintf(stderr, "Failed to start ublk device: %s (code %d)\n", strerror(-res), res);
            exit(1);
        }
    }

    // 为指定 tag 准备取请求或回交命令，返回真只表示已填好 SQE。
    bool submit_request(uint64_t ublk_cmd, int i, int res)
    {
        // 从共享环申请提交项及其完成回调槽。
        io_uring_sqe *sqe = ringloop->get_sqe();
        // 暂无回调槽时不能丢掉已经得到的集群结果。
        if (!sqe)
        {
            // Handle full io_uring by postponing the request
            // 按值保存命令、tag 和完成值，重试无需继续持有原集群操作。
            postponed_requests.push_back((ublk_request){
                .ublk_cmd = ublk_cmd,
                .index = i,
                .result = res,
            });
            // 告知重试循环本次没有准备成功，命令已由延期表接管。
            return false;
        }
        // 取出环为该 SQE 绑定的回调记录，完成时由 user_data 找回。
        ring_data_t* data = ((ring_data_t*)sqe->user_data);
        // 队列请求发往该设备的字符节点，区别于全局控制节点。
        sqe->fd = cdev_fd;
        // 使用 io_uring 的设备命令通道传送 ublk 命令体。
        sqe->opcode = IORING_OP_URING_CMD;
        //sqe->flags = IOSQE_FIXED_FILE;
        // 直接使用普通文件描述符，不启用固定文件或额外读写标志。
        sqe->flags = 0;
        sqe->rw_flags = 0;
        // 在 URING_CMD 的命令号位置区分 FETCH 和 COMMIT_AND_FETCH。
        sqe->off = ublk_cmd;
        // 扩展 SQE 的内联空间存放队列号、tag、数据地址及回交结果。
        ublksrv_io_cmd *cmd = (ublksrv_io_cmd *)&sqe->addr3; // sqe128 command buffer address
        // 本服务只处理第 0 条硬件队列。
        cmd->q_id = 0;
        // 沿用原 tag，让内核把结果与对应的在途块请求配对。
        cmd->tag = i;
        // 向内核提供该 tag 固定的数据区，后端读写也直接引用这块内存。
        cmd->addr = (uint64_t)buffers[i];
        // 回交命令携带上一笔操作的字节数、零或负错误码。
        cmd->result = res;
        // 捕获 tag，完成回调收到的是取下一笔请求的状态，与上笔回交值分开。
        data->callback = [this, i](ring_data_t *data) { exec_request(data->res, i); };
        // 提交由调用方或共享环消费者完成，这里尚未收到内核应答。
        return true;
    }

    // 每轮从延期表尾部重试命令，直到清空或再次用尽共享环槽位。
    void submit_postponed()
    {
        // 只统计本轮成功准备的提交项，决定是否需要批量提交。
        int sent = 0;
        // 只要还有延期项就继续复用本轮释放的槽位。
        while (postponed_requests.size())
        {
            // 先复制尾项，随后删除原记录，避免失败重入表时产生两份命令。
            ublk_request r = postponed_requests.back();
            postponed_requests.pop_back();
            // 失败时 submit_request 已将同一项放回尾部，本轮立即停止以免空转。
            if (!submit_request(r.ublk_cmd, r.index, r.result))
                break;
            // 已填好一个 SQE，继续尝试下一条延期命令。
            sent++;
        }
        // 即使最后一次尝试失败，前面准备成功的命令也要提交。
        if (sent)
            ringloop->submit();
    }

    // 接收 FETCH 或 COMMIT_AND_FETCH 的完成状态，按 tag 将新请求分派给集群。
    void exec_request(int res, int i)
    {
        // 只有取请求成功才可读取该 tag 的新描述符。
        if (res != 0)
        {
            // Note: res may be also UBLK_IO_RES_NEED_GET_DATA if UBLK_F_NEED_GET_DATA is enabled,
            // in this case you should submit_request(UBLK_IO_NEED_GET_DATA, i) again with buffer
            // 内核报告设备已消失时结束服务，不再为这个 tag 获取请求。
            if (res == -ENODEV)
            {
                // ublk device is removed
                // 让外层服务循环走停止后的客户端同步路径。
                stop = true;
                return;
            }
            fprintf(stderr, "Fetching ublk request failed: %s (code %d)\n", strerror(-res), res);
            // 本实现没有启用二次取写数据模式，其他非零状态均导致进程退出。
            exit(1);
        }
        // 通过完成回调保存的 tag 找到内核刚填好的共享描述符。
        ublksrv_io_desc *iod = &ublk_queue[i];
        // 从 op_flags 低八位提取操作码，其他标志留给具体分支检查。
        uint8_t opcode = ublksrv_get_op(iod);
        // 块层刷新请求没有数据范围，交由客户端同步此前的写入。
        if (opcode == UBLK_IO_OP_FLUSH)
        {
            // 为这次刷新单独保存集群操作及完成回调。
            cluster_op_t *op = new cluster_op_t;
            // 使用客户端级 SYNC，客户端负责确定需要同步的脏 OSD。
            op->opcode = OSD_OP_SYNC;
            // 先绑定原 tag，客户端没有待同步数据时可能立即调用回调。
            op->callback = [this, i](cluster_op_t *op)
            {
                // 用同步结果完成原刷新请求，同时在相同 tag 上继续取请求。
                submit_request(new_opcodes ? UBLK_U_IO_COMMIT_AND_FETCH_REQ : UBLK_IO_COMMIT_AND_FETCH_REQ, i, op->retval);
                // 回交值已复制到提交项或延期表，集群操作可以释放。
                delete op;
            };
            // 将同步操作交给客户端，之后由回调负责结束这个 tag 的当前请求。
            cli->execute(op);
        }
        // 写零和丢弃共用整对象边界计算，但对无法删除的部分有不同要求。
        else if (opcode == UBLK_IO_OP_WRITE_ZEROES || opcode == UBLK_IO_OP_DISCARD)
        {
            // 只有 DISCARD 允许忽略不适合删除的字节范围。
            exec_zeroes(i, iod, opcode == UBLK_IO_OP_DISCARD);
        }
        // 普通读写使用取请求时登记的同一块 tag 缓冲区。
        else if (opcode == UBLK_IO_OP_READ || opcode == UBLK_IO_OP_WRITE)
        {
            // 每笔在途读写独立持有操作对象，直至客户端回调。
            cluster_op_t *op = new cluster_op_t;
            // 读操作把数据填入缓冲区，写操作从中取出内核交付的数据。
            op->opcode = opcode == UBLK_IO_OP_READ ? OSD_OP_READ : OSD_OP_WRITE;
            // 固定映射直接使用指定编号，按名映射在接单时读取当前 inode。
            op->inode = inode ? inode : watch->cfg.num;
            // 集群偏移以字节计，内核起点以 512 字节扇区计。
            op->offset = iod->start_sector * 512;
            // 同样将扇区数量换成集群操作的数据字节数。
            op->len = iod->nr_sectors * 512;
            // 只把本次有效范围挂入 iov，缓冲区所有权仍属于服务端。
            op->iov.push_back(buffers[i], op->len);
            // 绑定当前 tag，允许不同请求按各自的集群完成顺序回交。
            op->callback = [this, i](cluster_op_t *op)
            {
                // 原样回交客户端返回的完成字节数或负错误码，并请求复用此 tag。
                submit_request(new_opcodes ? UBLK_U_IO_COMMIT_AND_FETCH_REQ : UBLK_IO_COMMIT_AND_FETCH_REQ, i, op->retval);
                // 只释放操作对象，数据区还要供内核读取结果或接收下一笔写。
                delete op;
            };
            // 写回启用时客户端可能复制数据后立即回调，写成功不单独证明已经落盘。
            cli->execute(op);
        }
        else
        {
            // 未支持的操作只拒绝当前请求，并继续为同一 tag 取下一笔。
            submit_request(new_opcodes ? UBLK_U_IO_COMMIT_AND_FETCH_REQ : UBLK_IO_COMMIT_AND_FETCH_REQ, i, -EINVAL);
        }
    }

    // 同一笔清零或丢弃拆出的删除和零写共用一个完成状态。
    struct zeroes_req_t
    {
        // 初始一份属于拆分过程，防止子操作立即回调时提前释放汇总状态。
        int pending = 1;
        // 初值零表示尚无失败，后续只保留回调最先报告的负错误码。
        int retval = 0;
    };

    // Whole objects are deleted only in images without a parent: in a clone a deleted
    // object would show the parent's data. The rest is zeroed, discard is just a hint.
    // 按整对象边界拆分请求，汇总所有已发子操作后只向原 tag 回交一次。
    void exec_zeroes(int i, ublksrv_io_desc *iod, bool discard)
    {
        // 把扇区范围转换成字节半开区间，计算长度前先扩为 64 位。
        const uint64_t start = iod->start_sector * 512, end = start + (uint64_t)iod->nr_sectors * 512;
        // 拆分前固定本次目标 inode，使所有子操作访问同一镜像。
        const uint64_t inode_num = inode ? inode : watch->cfg.num;
        // 仅按名观察到无父镜像且删除粒度有效、请求未禁止解除映射时才允许删除。
        const bool can_delete = !inode && watch && !watch->cfg.parent_id && delete_block &&
            !(iod->op_flags & UBLK_IO_F_NOUNMAP);
        // 默认把删除区间放在末尾并设为空，写零分支将覆盖整个请求。
        uint64_t del_start = end, del_end = end;
        // 固定 inode、克隆镜像或 NOUNMAP 请求都跳过整对象删除计算。
        if (can_delete)
        {
            // 起点向上对齐，保留包含请求起点但未被完整覆盖的对象。
            del_start = (start + delete_block - 1) / delete_block * delete_block;
            // 终点向下对齐，避免删除请求范围以外的尾部数据。
            del_end = end / delete_block * delete_block;
            // 两个边界相遇或交错时没有完整对象可删。
            if (del_start >= del_end)
                // 统一恢复为空删除区间，避免首尾零写重叠或范围倒置。
                del_start = del_end = end;
        }
        // 汇总对象需要活到最后一个子回调，不能放在当前调用栈上。
        auto *st = new zeroes_req_t;
        // 各子操作和拆分过程都用同一收尾函数交还自己的计数。
        auto done = [this, i, st](int res)
        {
            // 只记录第一次到达的失败，后续成功或其他错误都不覆盖它。
            if (res < 0 && !st->retval)
                st->retval = res;
            // 拆分已结束且所有已发操作都已回调时，最后一份计数负责回交。
            if (--st->pending == 0)
            {
                // 清零与丢弃以零或负错误码结束，不累加子操作返回的字节数。
                submit_request(new_opcodes ? UBLK_U_IO_COMMIT_AND_FETCH_REQ : UBLK_IO_COMMIT_AND_FETCH_REQ, i, st->retval);
                // 即使环满，回交参数也已按值保存，可以释放汇总对象。
                delete st;
            }
        };
        // 只有非空的整对象区间才需要向集群发删除操作。
        if (del_start < del_end)
        {
            // 在调用客户端前给删除操作记一份，兼容同步触发的完成回调。
            st->pending++;
            // 整段连续对象共用一个集群操作，由客户端进一步切分。
            cluster_op_t *op = new cluster_op_t;
            // 让后端删除这些完整对象，免去传输等长的全零数据。
            op->opcode = OSD_OP_DELETE;
            // 使用本次拆分开始时选定的镜像编号。
            op->inode = inode_num;
            // 删除从第一个完整对象的字节边界开始。
            op->offset = del_start;
            // 长度只涵盖向内对齐后留下的整对象区间。
            op->len = del_end - del_start;
            // 删除完成时经共享收尾函数通知原块请求。
            op->callback = [done](cluster_op_t *op)
            {
                // 删除成功统一记零，失败保留客户端的负错误码。
                int res = op->retval < 0 ? op->retval : 0;
                // 先取出结果再释放删除操作，汇总状态由 done 单独管理。
                delete op;
                // 交还删除占用的计数，其他零写可能仍在进行。
                done(res);
            };
            // 发出中间段删除，首尾零写无需等待它完成。
            cli->execute(op);
        }
        // DISCARD 只是回收提示，可以跳过剩余部分，WRITE_ZEROES 必须写零。
        if (!discard)
        {
            // Head and tail around the deleted objects (or the whole range)
            // 删除区间前后各取一段，未删除时第一段就是完整请求。
            const uint64_t ranges[2][2] = { { start, del_start }, { del_end, end } };
            // 最多检查首尾两个区间，每个非空区间各发一次写。
            for (int r = 0; r < 2; r++)
            {
                // 两端都是字节偏移，差值即本次要引用的零缓冲区长度。
                const uint64_t len = ranges[r][1] - ranges[r][0];
                // 已经对齐的边界不产生零写，也不占用完成计数。
                if (!len)
                    continue;
                // 防御性检查当前段是否超过内核设备声明的单次缓冲区上限。
                if (len > ublk_dev.max_io_buf_bytes)
                {
                    // Cannot happen: limited by max_write_zeroes_sectors
                    // 用参数错误交还拆分者份额，先前发出的操作仍须各自完成。
                    done(-EINVAL);
                    // 不再发后续零写，也不能重复执行末尾的 done(0)。
                    return;
                }
                // 每个非空零写都先增加待完成数，再交给可能立即回调的客户端。
                st->pending++;
                // 首尾写使用不同操作对象，允许各自独立完成。
                cluster_op_t *op = new cluster_op_t;
                // 用普通写覆盖不能删除的范围，避免暴露父镜像原有数据。
                op->opcode = OSD_OP_WRITE;
                // 零写与中间段删除使用同一个请求开始时的 inode。
                op->inode = inode_num;
                // 从当前首段或尾段的起点写入，仅覆盖该段有效字节。
                op->offset = ranges[r][0];
                op->len = len;
                // 从共享全零内存取所需前缀，无需使用原 tag 的数据缓冲区。
                op->iov.push_back(zero_buf, len);
                // 每段写完成后独立交账，回调顺序不影响最终完成次数。
                op->callback = [done](cluster_op_t *op)
                {
                    // 把非负写结果归为成功，仅把负错误码传给汇总者。
                    int res = op->retval < 0 ? op->retval : 0;
                    // 释放本段操作对象，共享零缓冲区仍可供其他写使用。
                    delete op;
                    // 扣除本段零写的计数，最后完成者可能在此回交原请求。
                    done(res);
                };
                // 交给客户端执行当前段，返回时该段的回调可能已运行。
                cli->execute(op);
            }
        }
        // 释放拆分者的初始份额，没有可删对象的 DISCARD 也能在这里直接成功。
        done(0);
    }

    int get_dev_info(int dev_num, bool unpriv)
    {
        // Get device info
        ublk_dev.dev_id = dev_num;
        int res = unpriv
            ? sync_unpriv_cmd(true, new_opcodes ? UBLK_U_CMD_GET_DEV_INFO2 : UBLK_CMD_GET_DEV_INFO2, &ublk_dev, sizeof(ublk_dev))
            : sync_ublk_cmd(new_opcodes ? UBLK_U_CMD_GET_DEV_INFO : UBLK_CMD_GET_DEV_INFO, &ublk_dev, sizeof(ublk_dev));
        if (res != 0 && res != -ENODEV)
        {
            fprintf(stderr, "Failed to get device info from /dev/ublkc%d: %s (code %d)\n", dev_num, strerror(-res), res);
            exit(1);
        }
        return res;
    }

    // 按设备号先停止请求派发，再按命令版本和等待选项删除设备。
    void unmap_device(int dev_num, bool unpriv, bool wait)
    {
        int res = 0;
        // Stop the device
        // 后续两条控制命令都从这个成员读取同一目标设备号。
        ublk_dev.dev_id = dev_num;
        // 先同步等待 STOP_DEV 的完成结果，成功后才允许发删除命令。
        res = sync_unpriv_cmd(unpriv, new_opcodes ? UBLK_U_CMD_STOP_DEV : UBLK_CMD_STOP_DEV, NULL, 0);
        // 停止失败时直接退出，避免继续删除尚未确认停用的设备。
        if (res != 0)
        {
            fprintf(stderr, "Failed to stop device /dev/ublkc%d: %s (code %d)\n", dev_num, strerror(-res), res);
            exit(1);
        }
        // Delete the device
        // 仅新版且不要求等待时选择异步删除，旧版始终使用 DEL_DEV。
        res = sync_unpriv_cmd(unpriv, new_opcodes ? (wait ? UBLK_U_CMD_DEL_DEV : UBLK_U_CMD_DEL_DEV_ASYNC) : UBLK_CMD_DEL_DEV, NULL, 0);
        // 删除命令失败时设备此前已经停用，这里不重新启动它。
        if (res != 0)
        {
            fprintf(stderr, "Failed to delete device /dev/ublkc%d: %s (code %d)\n", dev_num, strerror(-res), res);
            exit(1);
        }
    }

    // 按权限模式决定是否给控制参数加上字符设备路径，并同步返回内核结果。
    int sync_unpriv_cmd(bool unpriv, uint32_t cmd_op, void *addr, uint32_t len, uint64_t data0 = 0)
    {
        int res;
        // 非特权控制命令需要把目标设备路径放在实际参数之前。
        if (unpriv)
        {
            // 为设备路径固定预留 64 字节，后面的 len 字节承载原参数。
            static const int path_max = 64;
            char buf[path_max + len];
            // 清空路径区未用字节，再将原参数复制到前缀之后。
            memset(buf, 0, path_max);
            memcpy(buf + path_max, addr, len);
            // 按当前设备编号生成内核用来核验目标的字符节点路径。
            snprintf(buf, path_max, "/dev/ublkc%d", ublk_dev.dev_id);
            // 同时传递总缓冲区长度和路径前缀长度，等待期间栈缓冲区保持有效。
            res = sync_ublk_cmd(cmd_op, buf, sizeof(buf), path_max, data0);
            // 只有控制命令成功时才把路径之后的输出参数复制回调用方。
            if (!res)
                memcpy(addr, buf + path_max, len);
        }
        else
        {
            // 普通控制命令直接引用原参数，路径长度置零。
            res = sync_ublk_cmd(cmd_op, addr, len, 0, data0);
        }
        // 保留内核返回码，让具体命令的调用方决定兼容回退或退出。
        return res;
    }

    // 在共享异步环上等待指定控制命令完成，同时继续派发其他已就绪事件。
    int sync_ublk_cmd(uint32_t cmd_op, void *addr, uint32_t len, uint16_t dev_path_len = 0, uint64_t data0 = 0)
    {
        // 先把目标、参数地址、长度及附加数据填入控制命令。
        io_uring_sqe *sqe = ublk_cmd(cmd_op, addr, len, dev_path_len, data0);
        // 同步控制路径没有延期表，取不到提交项就终止进程。
        if (!sqe)
        {
            fprintf(stderr, "Error: io_uring is full when trying to execute a control command\n");
            exit(1);
        }
        // 取得本条命令独有的回调记录，其他完成事件不能替它解除等待。
        ring_data_t* data = ((ring_data_t*)sqe->user_data);
        // 单独记录是否完成，因为返回值零本身就是合法的成功结果。
        bool done = false;
        int res = 0;
        // 回调引用本次调用的栈变量，下面的循环会等它执行后才返回。
        data->callback = [&](ring_data_t *data)
        {
            // 先保存内核完成值，再通知等待循环可以读取结果。
            res = data->res;
            done = true;
        };
        // 提交已绑定回调的命令，提交本身不代表控制操作成功。
        ringloop->submit();
        // 其他命令可能先完成，必须等本条命令的回调置位。
        while (!done)
        {
            // 派发共享环中的完成通知，也让已注册的消费者继续推进。
            ringloop->loop();
            // 若本轮已收到目标结果就直接返回，避免多等一次事件。
            if (!done)
                ringloop->wait();
        }
        // 把本条控制命令的完成值原样交给上层判断。
        return res;
    }

    // 在扩展 SQE 中封装设备级控制命令，回调绑定和提交由调用者负责。
    io_uring_sqe *ublk_cmd(uint32_t cmd_op, void *addr, uint32_t len, uint16_t dev_path_len = 0, uint64_t data0 = 0)
    {
        // 控制命令与数据请求竞争同一组提交项和回调槽。
        io_uring_sqe *sqe = ringloop->get_sqe();
        // 无空位时返回空指针，容量更新可稍后重试，同步调用则会退出。
        if (!sqe)
        {
            return NULL;
        }
        // 设备级命令发往全局控制节点，不使用某个 tag 的字符设备通道。
        sqe->fd = ctrl_fd;
        // 通过 URING_CMD 传递设备专用命令，使用默认 I/O 优先级。
        sqe->opcode = IORING_OP_URING_CMD;
        sqe->ioprio = 0;
        // 写入调用方已经选定的新旧接口命令号。
        sqe->off = cmd_op;
        // 在 128 字节 SQE 的内联区域构造控制命令体。
        ublksrv_ctrl_cmd *cmd = (ublksrv_ctrl_cmd *)&sqe->addr3; // sqe128 command buffer address
        // 从共享设备信息取得当前操作目标，创建设备时也可携带自动分配值。
        cmd->dev_id = ublk_dev.dev_id;
        // 队列号用全一值表示命令针对整个设备。
        cmd->queue_id = -1;
        // 记录参数缓冲区地址及总字节数，没有参数时由调用方传空地址和零长度。
        cmd->addr = (uint64_t)addr;
        cmd->len = len;
        // 附加参数按命令解释，启动时传服务 PID，更新容量时传扇区数。
        cmd->data[0] = data0;
        // 标明参数区开头有多少字节属于设备路径，普通命令填零。
        cmd->dev_path_len = dev_path_len;
        // 返回尚未提交的命令，让同步等待或异步更新路径安装各自的回调。
        return sqe;
    }
};

// 信号处理函数通过该指针把停止请求转交给当前服务实例。
ublk_server *srv = NULL;

// SIGINT 和 SIGTERM 共用这一入口，只请求停止，不在信号处理期间同步集群。
static void handle_sigint(int sig)
{
    // 已有服务实例时才向它登记退出请求。
    if (srv)
    {
        srv->request_stop();
    }
}

// 建立服务实例和停止信号入口，再根据命令行选择设备映射或控制流程。
int main(int narg, const char *args[])
{
    setvbuf(stdout, NULL, _IONBF, 0);
    setvbuf(stderr, NULL, _IONBF, 0);
    exe_name = args[0];
    // 创建控制命令和队列收发共用的事件环。
    srv = new ublk_server();
    // 交互中断与进程终止都交给同一停止处理函数。
    signal(SIGINT, handle_sigint);
    signal(SIGTERM, handle_sigint);
    // 解析参数后分派命令，映射模式会在这里持续驱动块请求。
    srv->exec(ublk_server::parse_args(narg, args));
    // 命令正常返回后销毁客户端、事件环、设备描述符和每个 tag 的缓冲区。
    delete srv;
    return 0;
}
