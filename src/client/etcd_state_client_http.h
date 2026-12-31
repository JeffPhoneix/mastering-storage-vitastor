// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#pragma once

#include "etcd_state_client.h"

// 普通请求和订阅共用的 HTTP 上下文由传输层定义。
struct http_context_t;

// 为集群状态客户端提供 etcd 请求选址、失败重试和增量订阅。
struct __attribute__((visibility("default"))) etcd_state_client_http_t: public etcd_state_client_t
{
protected:
    // 借用调用方的事件管理器，网络事件和重试定时器都依赖它。
    timerfd_manager_t *tfd = NULL;
    // 周期探测订阅连接的定时器编号，负值表示尚未注册。
    int ws_keepalive_timer = -1;
    // 发出进度探测时清零，收到非空消息后置一，供下个周期检查。
    int ws_alive = 0;
    // 记录本实例是否已为候选地址洗牌设置过随机种子。
    bool rand_initialized = false;
    // 累计本次连接收到的核心订阅创建确认，重连时归零，析构时置负。
    int etcd_watches_initialised = 0;
    // 记录上次发起 PG 快照读取的实时时钟值，供下次计算间隔。
    timespec etcd_last_reload = {};
    // 合并间隔过短的 PG 重载请求，负值表示没有登记延后读取。
    int load_pgs_timer_id = -1;
    // 普通 etcd 请求复用此 HTTP 句柄，忙时由传输层排队。
    http_co_t *keepalive_client = NULL;
    // 各订阅共用此 WebSocket 句柄，关闭底层连接后仍可重新打开。
    http_co_t *etcd_watch_ws = NULL;
    // 首次使用时创建并缓存名称解析和 TLS 所需的上下文。
    http_context_t *http_ctx = NULL;
    // 本轮候选表开头的本地地址数，洗牌时跳过这段前缀。
    size_t local_to_try = 0;
    // 保存本轮还没选用的端点，当前地址失效后从队首继续取。
    std::vector<http_url_t> etcd_urls_to_try;
    // 登记请求、订阅和快照失败后的单次重试，供析构时统一撤销。
    std::set<int> timers;
    // 请求和订阅共享当前端点，地址为空时需要重新选址。
    http_url_t selected_etcd_url;
    // 统计未完成的域名解析，提交查询期间额外占一份计数。
    size_t resolve_count = 0;
    // 暂存等待本轮解析结束的操作，即使没有可用地址也要唤醒。
    std::vector<std::function<void()>> on_resolve_queue;

    // 优先复用当前端点，有现成地址时可在返回前直接执行回调。
    void pick_next_etcd(std::function<void()> cb);
    // 汇总本轮候选并通知等待者，调用方通过所选地址判断成败。
    void pick_next_etcd_on_resolve();
    // 为首次订阅或断线续订取得一个 etcd 端点。
    void start_etcd_watcher();
    // 按各自保存的版本创建三个核心订阅，选址失败时安排重试。
    void start_etcd_watcher_selected();
    // 撤销周期探测，供修改保活周期和析构时使用。
    void stop_ws_keepalive();
    // 共用一个周期定时器检查订阅是否仍有消息返回。
    void start_ws_keepalive();
    // 返回缓存的 HTTP 上下文，初始化失败时通过致命错误钩子报告。
    http_context_t *get_http_ctx();
public:
    // 绑定外部事件管理器，待读取配置后再建立传输上下文。
    etcd_state_client_http_t(timerfd_manager_t *tfd);
    // 向指定 URL 独立提交一次请求，绕过共享选址和重试流程。
    void etcd_call_oneshot(const std::string & etcd_url, const std::string & api, json11::Json payload,
        int timeout, std::function<void(std::string, json11::Json)> callback) override;
    // 自动选址并交回最终错误和 JSON，超时与重试间隔均以毫秒计。
    void etcd_call(const std::string & api, json11::Json payload, int timeout,
        int retries, int interval, std::function<void(std::string, json11::Json)> callback) override;
    // 消耗一次尝试额度，按选址结果发送请求或安排下一次尝试。
    void etcd_call_selected(const std::string & api, json11::Json payload, int timeout,
        int retries, int interval, std::function<void(std::string, json11::Json)> callback);
    // 在已有订阅句柄上追加调用方构造的监视请求。
    void etcd_add_watch(json11::Json watch) override;
    // 核心订阅确认齐全后可主动索取进度，推动无变更的订阅更新版本。
    void request_watch_progress() override;
    // 提供客户端证书的通用名，供创建镜像时确定默认所有者。
    std::string get_username() override;
    // 读取全局配置，按启动策略决定失败后继续等待还是上报错误。
    void load_global_config() override;
    // 限制 PG 快照读取频率，快照成功应用后启动增量订阅。
    void load_pgs() override;
    // 解析端点和超时配置，必要时更新正在运行的保活周期。
    void parse_config(const json11::Json & config) override;
    // 撤销本实例登记的定时器并释放长期连接和共享上下文。
    ~etcd_state_client_http_t();
};
