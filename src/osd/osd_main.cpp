// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "epoll_manager.h"
#include "etcd_state_client_http.h"
#include "osd.h"

#include <sys/prctl.h>
#include <signal.h>
#include <unistd.h>

// 主循环通过这个实例启动服务并发起停止。
static osd_t *osd = NULL;
// 信号处理器只记录停止请求，主循环负责访问 OSD 对象。
static volatile sig_atomic_t stop_signal = 0;

// Only async-signal-safe calls are allowed here, the OSD is stopped by the main loop
// 第一次信号交给事件循环，重复信号允许立即结束进程。
static void handle_sigint(int sig)
{
    // 已经要求停止时，不再等待租约撤销等异步工作。
    if (stop_signal)
    {
        // 直接退出，跳过普通退出处理和对象析构。
        _exit(0);
    }
    // 留给下一次主循环检查，避免在信号上下文中调用集群客户端。
    stop_signal = 1;
}

static const char* help_text =
    "Vitastor OSD (block object storage daemon) " VITASTOR_VERSION "\n"
    "(c) Vitaliy Filippov, 2019+ (VNPL-1.1)\n"
    "\n"
    "OSDs are usually started by vitastor-disk.\n"
    "Manual usage: vitastor-osd [--option value] ...\n"
;

// 组装网络、集群状态和本地存储共用的事件循环，并持续驱动 OSD。
int main(int narg, char *args[])
{
    setvbuf(stdout, NULL, _IONBF, 0);
    setvbuf(stderr, NULL, _IONBF, 0);
    // 两种协议头都必须装得下固定大小的收发缓冲区。
    if (sizeof(osd_any_op_t) > OSD_PACKET_SIZE ||
        sizeof(osd_any_reply_t) > OSD_PACKET_SIZE)
    {
        perror("BUG: too small packet size");
        // 协议布局与包长不兼容时拒绝启动。
        return 1;
    }
    // 单独保留命令行配置，后续还要与文件和集群配置合并。
    json11::Json::object config;
    // 跳过程序名，每次识别一个选项并在取值时一并消费下一个参数。
    for (int i = 1; i < narg; i++)
    {
        // 只有双横线开头且后面仍有参数，才按键值对解析。
        if (args[i][0] == '-' && args[i][1] == '-' && i < narg-1)
        {
            // 去掉选项前缀，得到配置系统使用的键名。
            char *opt = args[i]+2;
            // 值先按字符串保存，同名选项以后一次为准。
            config[std::string(opt)] = std::string(args[++i]);
        }
        else if (!strcmp(args[i], "--help"))
        {
            printf("%s", help_text);
            return 0;
        }
    }
    // 没有任何配置项时不创建事件循环和存储实例。
    if (!config.size())
    {
        printf("%s", help_text);
        return 1;
    }
    char osdname[16] = { 0 };
    snprintf(osdname, 16, "osd%ju", config["osd_num"].uint64_value());
    prctl(PR_SET_NAME, (unsigned long)osdname, 0, 0, 0);
    // 交互中断和服务终止共用同一个停止标志。
    signal(SIGINT, handle_sigint);
    signal(SIGTERM, handle_sigint);
    // 网络和块存储共用这一套异步提交与完成队列。
    ring_loop_t *ringloop = new ring_loop_t(RINGLOOP_DEFAULT_SIZE);
    // 将文件描述符就绪事件和定时器接入同一事件循环。
    epoll_manager_t *epmgr = new epoll_manager_t(ringloop);
    // 集群状态客户端借用事件管理器的定时器安排请求和重试。
    auto st_cli = new etcd_state_client_http_t(epmgr->tfd);
    try
    {
        // 将状态客户端的所有权交给 OSD，事件循环和定时器仍由入口持有。
        osd = new osd_t(
            config, ringloop, epmgr->tfd, std::unique_ptr<etcd_state_client_t>(st_cli),
            // 延后创建块存储，让集群配置有机会先补齐存储参数。
            [ringloop, tfd = epmgr->tfd](blockstore_config_t & cfg)
            {
                // 用最终传入的块存储配置接入主循环和定时器。
                return blockstore_i::create(cfg, ringloop, tfd);
            }
        );
    }
    // 此处只捕获构造阶段抛出的标准异常，后面的启动调用在捕获范围之外。
    catch (std::exception & e)
    {
        fprintf(stderr, "%s\n", e.what());
        return 1;
    }
    // 安装消息回调并发起集群初始化，PG 可能仍在等待加载。
    osd->start();
    // 防止等待异步退出期间每轮都重复请求撤销租约。
    bool force_stopping = false;
    // 正常运行期间持续推进事件，停止路径最终直接退出进程。
    while (1)
    {
        // 先处理已完成的 I/O，并让注册的消费者提交后续工作。
        ringloop->loop();
        // 把信号留下的请求转换为一次普通事件上下文中的停止调用。
        if (stop_signal && !force_stopping)
        {
            // 在调用前记下已发起停止，覆盖撤销租约尚未回调的时间窗口。
            force_stopping = true;
            // 有租约时等撤销回调退出，无租约时立即以成功状态退出。
            osd->force_stop(0);
        }
        // 等待新的完成事件，也让尚未结束的停止流程有机会继续。
        ringloop->wait();
    }
    delete osd;
    delete epmgr;
    delete ringloop;
    return 0;
}
