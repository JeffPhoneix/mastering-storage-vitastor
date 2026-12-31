// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#undef NDEBUG
#include <assert.h>
#include "etcd_state_client_http.h"
#include "addr_util.h"
#include "http_client.h"
#include "str_util.h"

// 客户端和 OSD 都把自己的事件管理器传给这套 etcd 传输实现。
etcd_state_client_http_t::etcd_state_client_http_t(timerfd_manager_t *tfd)
{
    // 保存外部管理器指针，后续连接和定时任务沿用同一事件循环。
    this->tfd = tfd;
}

// 拆除订阅、普通请求及延迟重试持有的资源。
etcd_state_client_http_t::~etcd_state_client_http_t()
{
    // 先停止周期探测，避免继续向即将销毁的订阅句柄发消息。
    stop_ws_keepalive();
    // 首次加载尚未进入订阅阶段时可能还没有 WebSocket 句柄。
    if (etcd_watch_ws)
    {
        // 结束长期订阅并放弃本实例保存的句柄。
        http_destroy(etcd_watch_ws);
        etcd_watch_ws = NULL;
    }
    // 普通请求句柄按需创建，需与订阅句柄分别清理。
    if (keepalive_client)
    {
        // 结束可复用的 HTTP 客户端，清除其成员引用。
        http_destroy(keepalive_client);
        keepalive_client = NULL;
    }
    // PG 限频定时器单独登记，不在下面的重试集合中。
    if (load_pgs_timer_id >= 0)
    {
        // 撤销尚未执行的快照读取并恢复未登记状态。
        tfd->clear_timer(load_pgs_timer_id);
        load_pgs_timer_id = -1;
    }
    // 逐个撤销尚未触发的单次重试，这些回调捕获了当前对象。
    for (int timer_id: timers)
    {
        // 从外部事件管理器移除该次回调。
        tfd->clear_timer(timer_id);
    }
    // 所有已登记的重试都已撤销，丢弃本地编号。
    timers.clear();
    // 仅在上下文初始化成功后才有共享资源需要释放。
    if (http_ctx)
    {
        // 长期句柄结束后再释放它们共用的解析和 TLS 上下文。
        http_context_destroy(http_ctx);
        http_ctx = NULL;
    }
    // 负值不满足断线处理中的延迟重连或立即重连条件。
    etcd_watches_initialised = -1;
}

// 主 OSD 等待配置版本追上 PG 锁版本时，可主动向 etcd 查询订阅进度。
void etcd_state_client_http_t::request_watch_progress()
{
    // 句柄存在且三个核心订阅的创建确认已收齐才发送请求。
    if (etcd_watch_ws && etcd_watches_initialised >= ETCD_TOTAL_WATCHES)
    {
        // 只提交进度请求，版本要等订阅消息回调收到响应后才更新。
        http_post_message(etcd_watch_ws, WS_TEXT, json11::Json(json11::Json::object {
            { "progress_request", json11::Json::object { } }
        }).dump());
    }
}

// 允许 NFS 等使用者在同一连接上追加自己的监视范围。
void etcd_state_client_http_t::etcd_add_watch(json11::Json watch)
{
    // 尚无订阅句柄时直接跳过，本层不保存待补发的请求。
    if (etcd_watch_ws)
    {
        // 保留调用方指定的键范围、起始版本和订阅编号，编码为文本帧。
        http_post_message(etcd_watch_ws, WS_TEXT, watch.dump());
    }
}

// 从本地客户端证书提取默认用户名。
std::string etcd_state_client_http_t::get_username()
{
    // 读取证书身份前先确保配置已经装入 HTTP 上下文。
    if (!get_http_ctx())
    {
        // 初始化失败且错误钩子返回时，没有可用的证书身份。
        return "";
    }
    // 返回本地证书的通用名，未装入该名称时结果为空。
    return http_context_get_ssl_cn(http_ctx);
}

// 为域名解析、普通请求和订阅提供同一个 HTTP 上下文。
http_context_t *etcd_state_client_http_t::get_http_ctx()
{
    // 已初始化时直接复用，后续解析配置不会在这里替换已有上下文。
    if (!http_ctx)
    {
        // 接收传输层返回的初始化失败原因。
        std::string error;
        // 传入客户端证书、私钥和信任的 CA，并要求 TLS 验证对端。
        http_ctx = http_context_init(tfd, etcd_client_cert, etcd_client_key, etcd_ca, true, error);
        // 无法建立公共上下文时，切换 etcd 地址也无法发起本次请求。
        if (!http_ctx)
        {
            // 将初始化失败作为配置错误上报，未安装错误钩子时基类会退出。
            fatal_error(EINVAL, "Failed to initialize HTTP context: "+error);
        }
    }
    // 若错误钩子允许继续运行，调用者仍需检查返回的空指针。
    return http_ctx;
}

// 对指定端点执行一次独立的 JSON 请求，不改变共享端点的选择。
void etcd_state_client_http_t::etcd_call_oneshot(const std::string & etcd_url, const std::string & api, json11::Json payload,
    int timeout, std::function<void(std::string, json11::Json)> callback)
{
    // 上下文初始化已报告错误时停止提交，不再调用本次响应回调。
    if (!get_http_ctx())
    {
        return;
    }
    // 为本次调用单独创建句柄，避免占用普通请求的复用队列。
    auto http_cli = http_init(http_ctx);
    // 拼接调用方指定的地址和接口，按毫秒超时提交并留存句柄至响应到达。
    http_json_post(http_cli, etcd_url+api, payload, "", { .timeout = timeout }, [http_cli, callback](http_message_t *response)
    {
        // 分开保存传输或解析错误与返回的 JSON 数据。
        std::string err;
        json11::Json data;
        // 将连接错误、非 200 状态和无效 JSON 统一转为错误字符串。
        response->parse_json_response(err, data);
        // 一次性调用直接交付本次结果，不进入自动重试。
        callback(err, data);
        // 调用方处理完结果后结束这个独立句柄。
        http_destroy(http_cli);
    });
}

// 普通事务和租约请求都从这里进入共享选址流程。
void etcd_state_client_http_t::etcd_call(const std::string & api, json11::Json payload, int timeout,
    int retries, int interval, std::function<void(std::string, json11::Json)> callback)
{
    // 保存请求参数和最终回调，已有端点时立即继续，否则等待解析。
    pick_next_etcd([=]()
    {
        // 解析完成也可能没有地址，交给同一入口核算尝试次数。
        etcd_call_selected(api, payload, timeout, retries, interval, callback);
    });
}

// 执行当前尝试，按选址失败或响应失败分别决定何时重新选址。
void etcd_state_client_http_t::etcd_call_selected(const std::string & api, json11::Json payload, int timeout,
    int retries, int interval, std::function<void(std::string, json11::Json)> callback)
{
    // 先扣掉本次尝试，传入 0 或 1 都会执行本次但不再重试。
    retries--;
    // 从共享端点取连接地址、原始主机名、API 前缀和 TLS 标记。
    const auto & url = selected_etcd_url;
    // 本轮没有得到可连接的地址，不能继续构造并提交 HTTP 请求。
    if (url.addr.empty())
    {
        // Resolving failed
        // 解析失败也消耗一次额度，剩余额度为正才继续等待。
        if (retries > 0)
        {
            if (log_level > 0)
            {
                fprintf(stderr, "Warning: etcd request failed, retrying %d more times\n", retries);
            }
            // 即使调用方要求立即重试，解析失败也至少等待 500 毫秒。
            timers.insert(tfd->set_timer(interval < 500 ? 500 : interval, false, [this, api, payload, timeout, retries, interval, callback](int timer_id)
            {
                // 单次定时器已经触发，先从析构时要撤销的集合中移除。
                timers.erase(timer_id);
                // 保留剩余次数和原始间隔，重新进入端点选择。
                etcd_call(api, payload, timeout, retries, interval, callback);
            }));
        }
        // 次数耗尽时没有 HTTP 响应可供上层解析。
        else
        {
            // 用明确的解析错误和空 JSON 结束本次调用。
            callback("None of etcd addresses could be resolved", json11::Json());
        }
        // 已安排重试或交付错误，避免向空地址提交请求。
        return;
    }
    // 先序列化请求体，以其字节数填写 Content-Length。
    std::string req = payload.dump();
    // 请求路径带上端点的 API 前缀，Host 保留原主机名，长连接超时以秒计。
    req = "POST "+url.path+api+" HTTP/1.1\r\n"
        "Host: "+url.hostname+"\r\n"
        "Content-Type: application/json\r\n"
        "Content-Length: "+std::to_string(req.size())+"\r\n"
        "Connection: keep-alive\r\n"
        "Keep-Alive: timeout="+std::to_string(etcd_keepalive_timeout)+"\r\n"
        "\r\n"+req;
    // 单独保存发出请求时的地址，响应到达前共享端点可能已被其他操作更换。
    auto cb = [this, api, payload, timeout, retries, interval, callback,
        cur_addr = url.addr](http_message_t *response)
    {
        // 将本次响应的错误和业务数据分开，便于决定是否重发。
        std::string err;
        json11::Json data;
        // 检查传输、HTTP 状态和 JSON 格式，事务比较结果留给上层。
        response->parse_json_response(err, data);
        // 只有响应解析给出错误时才触发端点失效和重试。
        if (err != "")
        {
            // 迟到的失败响应不能清除已经选中的另一个地址。
            if (cur_addr == selected_etcd_url.addr)
                // 让下一次选址优先尝试本轮剩余的候选端点。
                selected_etcd_url = (http_url_t){};
            // 尚有尝试额度时暂不向调用方交付中间错误。
            if (retries > 0)
            {
                if (this->log_level > 0)
                {
                    fprintf(
                        stderr, "Warning: etcd request failed: %s, retrying %d more times\n",
                        err.c_str(), retries
                    );
                }
                // 请求失败只在指定正间隔时等待，不套用解析失败的最低延迟。
                if (interval > 0)
                {
                    // 按调用方给出的毫秒间隔登记一次重发，并保留原始请求。
                    timers.insert(tfd->set_timer(interval, false, [this, api, payload, timeout, retries, interval, callback](int timer_id)
                    {
                        // 发起下一次尝试前注销已经触发的重试编号。
                        timers.erase(timer_id);
                        // 等待期间端点可能改变，重发前重新选址。
                        etcd_call(api, payload, timeout, retries, interval, callback);
                    }));
                }
                else
                    // 间隔非正时直接尝试下一个可用端点。
                    etcd_call(api, payload, timeout, retries, interval, callback);
            }
            else
                // 次数已耗尽，把最后一次失败交给事务或租约调用方。
                callback(err, data);
        }
        else
            // 有效 JSON 直接交付，即使其中的事务比较结果为假。
            callback(err, data);
    };
    // 首次普通请求才创建复用句柄，后续请求沿用其连接或等待队列。
    if (!keepalive_client)
    {
        // 公共上下文不可用时已上报致命错误，停止本次提交。
        if (!get_http_ctx())
            return;
        // 用共享解析和 TLS 配置创建普通请求专用的客户端。
        keepalive_client = http_init(http_ctx);
    }
    // 按解析地址和 TLS 模式提交，句柄忙时传输层排队，完成后才运行响应回调。
    http_request(keepalive_client, url.addr, req, { .timeout = timeout, .keepalive = true, .ssl = url.ssl }, cb);
}

// 在基类端点配置之上同步 HTTP 上下文和正在使用的保活周期。
void etcd_state_client_http_t::parse_config(const json11::Json & config)
{
    // 保存旧周期，供配置更新后判断现有定时器是否需要替换。
    auto old_etcd_ws_keepalive_interval = this->etcd_ws_keepalive_interval;
    // 由基类拆分本地地址、远端地址和域名，并补齐超时默认值。
    etcd_state_client_t::parse_config(config);
    // 仅在周期改变且探测已经启动时重设，首次启动仍由订阅流程负责。
    if (this->etcd_ws_keepalive_interval != old_etcd_ws_keepalive_interval && ws_keepalive_timer >= 0)
    {
        // 撤销按旧周期注册的探测任务。
        stop_ws_keepalive();
        // 立即用新周期重新登记探测。
        start_ws_keepalive();
    }
    // 本地和其他地址均为空时，后续选址没有任何输入。
    if (!etcd_addresses.size() && !etcd_local.size())
    {
        // 缺少端点属于配置错误，交给致命错误处理路径。
        fatal_error(EINVAL, "etcd_address is missing in Vitastor configuration");
        // 错误钩子返回后也不再为无地址配置初始化传输层。
        return;
    }
    // 首次解析配置时提前装入证书和解析器，已有上下文则沿用。
    get_http_ctx();
}

// 依次尝试当前端点、剩余候选和新一轮名称解析。
void etcd_state_client_http_t::pick_next_etcd(std::function<void()> cb)
{
    // 选址入口也检查配置，防止无端点时进入反复解析。
    if (!etcd_addresses.size() && !etcd_local.size())
    {
        // 无地址可选时上报 EINVAL，不将其当作暂时的 DNS 失败。
        fatal_error(EINVAL, "etcd_address is missing in Vitastor configuration");
        // 致命配置错误不会唤起本次选址回调。
        return;
    }
    // 即使有数字地址，后续连接仍需要可用的 HTTP 上下文。
    if (!get_http_ctx())
    {
        // 初始化错误已由上下文入口报告，不再加入解析等待队列。
        return;
    }
    // 当前端点尚未被请求失败或断线回调清除时优先复用。
    if (selected_etcd_url.addr != "")
    {
        // 直接继续原操作，无需等待新的解析事件。
        cb();
        // 保留后备地址，等当前端点失效再取用。
        return;
    }
    // 已有候选时直接取用，这个判断先于解析等待队列检查。
    if (etcd_urls_to_try.size() != 0)
    {
        // 将队首完整端点转为普通请求和订阅共享的当前选择。
        selected_etcd_url = std::move(etcd_urls_to_try[0]);
        // 移除已取用项，使下次失效后能继续尝试其他地址。
        etcd_urls_to_try.erase(etcd_urls_to_try.begin());
        // 当前选择已就绪，立即恢复请求或订阅。
        cb();
        // 本次已有地址，不再启动另一轮解析。
        return;
    }
    // 暂存没有现成端点的操作，等候本轮名称解析收尾。
    on_resolve_queue.push_back(std::move(cb));
    // 只有第一个等待者负责建立候选表并发起查询。
    if (on_resolve_queue.size() > 1)
    {
        // Already resolving
        // 后来的等待者保留在队列中，由已有查询统一唤醒。
        return;
    }
    // 开始新一轮时，上一轮的查询和提交占位都应已经结清。
    assert(!resolve_count);
    // 重新统计本轮排在候选表前部的本地地址。
    local_to_try = 0;
    // 先逐个放入配置中已经识别出的本机地址。
    for (auto & url: etcd_local_addr_urls)
    {
        // Prefer local IPs, if any
        // 保留本地端点的协议、主机名和 API 路径。
        etcd_urls_to_try.push_back(url);
        // 扩大后续洗牌需要跳过的本地前缀。
        local_to_try++;
    }
    // 非本机数字地址无需 DNS 查询，直接追加到本地候选之后。
    for (auto & url: etcd_nonlocal_addr_urls)
    {
        // 将该地址纳入本轮可轮换的远端候选。
        etcd_urls_to_try.push_back(url);
    }
    // 提交期间先占一份计数，防止同步解析回调提前结束整轮选址。
    resolve_count++;
    // 每个域名单独查询，一次查询可能补入多个可连接地址。
    for (auto & url: etcd_name_urls)
    {
        // 调用解析器前先记账，回调即使同步执行也有对应计数可扣。
        resolve_count++;
        // 保存原端点供各解析结果继承主机名、TLS 模式和路径。
        http_resolve(http_ctx, url.ssl, url.addr, [this, url](const std::string & error, const std::vector<std::string>& addresses)
        {
            // 单个域名失败只记录原因，其他端点仍可参与选址。
            if (error != "")
                fprintf(stderr, "Error resolving %s: %s\n", url.addr.c_str(), error.c_str());
            // 将解析器返回的每个地址展开为独立候选，空列表直接结算查询。
            for (auto & addr: addresses)
            {
                // 每个结果各留一份原始端点信息，避免覆盖同名的其他地址。
                auto url_copy = url;
                // 仅替换实际连接地址，HTTP Host 仍取原主机名。
                url_copy.addr = addr;
                // 按返回的完整地址字符串检查是否命中本机地址集合。
                if (local_ips.find(addr) != local_ips.end())
                {
                    // 命中本机时插到最前面，优先于现有候选尝试。
                    etcd_urls_to_try.insert(etcd_urls_to_try.begin(), std::move(url_copy));
                    // 将新插入项也计入不参与洗牌的前缀。
                    local_to_try++;
                }
                else
                    // 其余解析结果追加到可打乱顺序的远端部分。
                    etcd_urls_to_try.push_back(std::move(url_copy));
            }
            // 无论是否得到地址，这个域名的查询都已结束。
            resolve_count--;
            // 所有查询和提交占位都已结清时，由最后一个回调收尾。
            if (!resolve_count)
                // 从汇总结果选出端点并唤醒此前排队的操作。
                pick_next_etcd_on_resolve();
        });
    }
    // 全部查询已提交，释放防止提前收尾的占位计数。
    resolve_count--;
    // 没有域名或所有查询都同步完成时，无需再等异步回调。
    if (!resolve_count)
    {
        // 由提交方完成本轮选址，确保纯数字地址配置也能继续。
        pick_next_etcd_on_resolve();
    }
}

// 解析收尾时先发布选址结果，再恢复等待该结果的请求和订阅。
void etcd_state_client_http_t::pick_next_etcd_on_resolve()
{
    // 数字地址和域名结果都未留下候选时，向等待者显式传达选址失败。
    if (!etcd_urls_to_try.size())
    {
        // 清空共享端点，等待者据此走各自的失败重试路径。
        selected_etcd_url = {};
        // 先移出本轮回调，避免回调重新选址时混入正在遍历的队列。
        auto cbs = std::move(on_resolve_queue);
        // 逐个恢复本轮等待者，让普通请求和订阅分别决定如何恢复。
        for (auto cb: cbs)
        {
            // 即使解析失败也通知调用方，避免请求一直悬挂。
            cb();
        }
        // 空表不能继续计算末项下标或取队首。
        return;
    }
    // 本实例首次得到候选时才为地址随机排序设置种子。
    if (!rand_initialized)
    {
        timespec tv;
        // 读取实时时钟，为不同启动时刻提供不同的种子输入。
        clock_gettime(CLOCK_REALTIME, &tv);
        // 将秒和纳秒合并后初始化后续 lrand48 使用的随机序列。
        srand48(tv.tv_sec*1000000000 + tv.tv_nsec);
        // 后续重选沿用随机序列，避免每轮重新播种。
        rand_initialized = true;
    }
    // Shuffle addresses
    // 从表尾向前打乱远端候选，保留本地前缀的优先次序。
    for (size_t i = etcd_urls_to_try.size()-1; i > local_to_try; i--)
    {
        // 交换目标位于首个远端下标到当前位置之前，不包含当前位置。
        size_t j = local_to_try + lrand48() % (i - local_to_try);
        // 仅在两个下标不同时交换端点。
        if (j != i)
            // 将选中的较早候选移到本轮正在确定的尾部位置。
            std::swap(etcd_urls_to_try[i], etcd_urls_to_try[j]);
    }
    // 用排序后的首个端点恢复请求，有本地候选时优先取本地。
    selected_etcd_url = std::move(etcd_urls_to_try[0]);
    // 余下端点留给当前选择失效后的后续尝试。
    etcd_urls_to_try.erase(etcd_urls_to_try.begin());
    // 先把待通知队列移到局部变量，允许回调再次进入选址流程。
    auto cbs = std::move(on_resolve_queue);
    // 按此前排队的次序恢复等待本轮解析的操作。
    for (auto cb: cbs)
    {
        // 回调执行时从共享成员读取当前端点。
        cb();
    }
}

// 首次加载、订阅断线和保活失败都从这里重新取得连接端点。
void etcd_state_client_http_t::start_etcd_watcher()
{
    // 与普通请求共用选址状态，已有端点时可直接进入建连阶段。
    pick_next_etcd([this]()
    {
        // 等选址结束后再检查地址并按保存的版本恢复订阅。
        start_etcd_watcher_selected();
    });
}

// 重建订阅连接，接收版本进度与变更，并在中断时选择恢复路径。
void etcd_state_client_http_t::start_etcd_watcher_selected()
{
    // 本次握手使用当前选择的连接地址、主机名和 API 前缀。
    const auto & url = selected_etcd_url;
    // 新连接必须重新等待三个核心订阅的创建确认，保留各自的续订版本。
    etcd_watches_initialised = 0;
    // 没有可连接地址时不能发起握手，订阅独立等待下一轮选址。
    if (url.addr.empty())
    {
        // Resolving failed, retry in <etcd_slow_timeout>
        // 按慢速超时的毫秒数登记一次重试，订阅没有请求次数上限。
        timers.insert(tfd->set_timer(etcd_slow_timeout, false, [this](int timer_id)
        {
            // 本次等待已经结束，从待撤销集合中移除编号。
            timers.erase(timer_id);
            // 重新选址，允许先前未能解析的域名再次参与。
            start_etcd_watcher();
        }));
        // 等待定时器唤醒，本轮不提交订阅消息。
        return;
    }
    // 先给新连接一次探测机会，首次保活检查会发出进度请求。
    ws_alive = 1;
    if (this->log_level > 1)
    {
        fprintf(stderr, "Trying to connect to etcd websocket at %s%s%s (hostname %s), watch from revision %ju/%ju/%ju\n",
            url.ssl ? "https://" : "http://", url.addr.c_str(), url.path.c_str(), url.hostname.c_str(),
            etcd_watch_revision_config, etcd_watch_revision_osd, etcd_watch_revision_pg);
    }
    // 首次订阅需要创建独立句柄，后续重连可沿用该对象。
    if (!etcd_watch_ws)
    {
        // 上下文创建失败时停止建连，错误已由初始化入口报告。
        if (!get_http_ctx())
            return;
        // 为持续接收事件单独分配句柄，避免占住普通请求连接。
        etcd_watch_ws = http_init(http_ctx);
    }
    else
        // 重连时关闭旧套接字和超时任务，保留句柄供下一次握手。
        http_close(etcd_watch_ws);
    // 向所选端点的 /watch 发起握手，按慢速超时等待建连并保存本次地址。
    open_websocket(etcd_watch_ws, url.addr, url.hostname, url.path+"/watch", { .timeout = etcd_slow_timeout, .ssl = url.ssl },
        [this, cur_addr = url.addr](http_message_t *msg)
    {
        // 有正文时先消费消息，末尾再检查这次通知是否同时带有 EOF。
        if (msg->body.length())
        {
            // 收到非空正文就视为连接有活动，即使随后发现 JSON 无效。
            ws_alive = 1;
            // 单独记录消息解码错误，避免把坏消息当成空进度通知。
            std::string json_err;
            // 解析当前帧中的订阅结果、事件和版本头。
            json11::Json data = json11::Json::parse(msg->body, json_err);
            // 无法解码时跳过本条状态更新，仍保留后面的断线检查。
            if (json_err != "")
            {
                fprintf(stderr, "Bad JSON in etcd event: %s, ignoring event\n", json_err.c_str());
            }
            else
            {
                // 订阅编号决定创建确认归属和应更新的续订位置。
                uint64_t watch_id = data["result"]["watch_id"].uint64_value();
                // 创建确认只用来统计订阅就绪情况，不能据此跳过待追赶的事件。
                if (data["result"]["created"].bool_value())
                {
                    // 只统计配置、PG 和 OSD 三类核心订阅，忽略附加统计订阅的确认。
                    if (watch_id == ETCD_CONFIG_WATCH_ID ||
                        watch_id == ETCD_PG_STATE_WATCH_ID ||
                        watch_id == ETCD_OSD_STATE_WATCH_ID)
                    {
                        // 每收到一条匹配的创建确认就加一，此处没有按编号去重。
                        etcd_watches_initialised++;
                    }
                    if (etcd_watches_initialised == ETCD_TOTAL_WATCHES && this->log_level > 0)
                    {
                        fprintf(stderr, "Successfully subscribed to etcd at %s, revision %ju/%ju/%ju\n", cur_addr.c_str(),
                            etcd_watch_revision_config, etcd_watch_revision_osd, etcd_watch_revision_pg);
                    }
                }
                // 服务端取消订阅时先判断历史是否被压缩，不能照常消费这条消息。
                if (data["result"]["canceled"].bool_value())
                {
                    // etcd watch canceled, maybe because the revision was compacted
                    // 非零压缩版本说明原来的续订位置可能已无法补齐历史。
                    if (data["result"]["compact_revision"].uint64_value())
                    {
                        // we may miss events if we proceed
                        // so we should restart from the beginning if we can
                        // 只有上层提供了重载入口，才能通过重新读取快照恢复。
                        if (on_reload_hook != NULL)
                        {
                            // check to not trigger on_reload_hook multiple times
                            // 仍持有订阅句柄时才关闭旧连接并通知上层重载。
                            if (etcd_watch_ws != NULL)
                            {
                                fprintf(stderr, "Revisions before %ju were compacted by etcd, reloading state\n",
                                    data["result"]["compact_revision"].uint64_value());
                                // 停止旧连接继续收取增量，句柄本身仍留给后续重连。
                                http_close(etcd_watch_ws);
                                // 一并废弃三个续订位置，等待新快照重新给出共同起点。
                                etcd_watch_revision_config = etcd_watch_revision_osd = etcd_watch_revision_pg = 0;
                                // 由客户端或 OSD 从全局配置开始重新建立集群状态。
                                on_reload_hook();
                            }
                        }
                        else
                        {
                            // 没有重载入口就无法补回压缩掉的事件，向上层报告 EIO。
                            fatal_error(EIO, "Revisions before "+data["result"]["compact_revision"].as_string()+" were compacted by etcd, exiting");
                        }
                    }
                    else
                    {
                        // 其他取消原因不进入快照恢复流程，连同服务端原因上报 EIO。
                        fatal_error(EIO, "Watch canceled by etcd, reason: "+data["result"]["cancel_reason"].string_value()+", exiting");
                    }
                    // 取消消息不再推进版本、应用事件或进入本次 EOF 重连分支。
                    return;
                }
                // Save revision only if it's present in the message - because sometimes etcd sends something without a header, like:
                // {"error": {"grpc_code": 14, "http_code": 503, "http_status": "Service Unavailable", "message": "error reading from server: EOF"}}
                // Also don't save revision from the initial created: true messages because they always contain the latest revision
                // 确认数恰好等于三个且消息带版本、不是创建确认时，才更新续订位置。
                if (etcd_watches_initialised == ETCD_TOTAL_WATCHES &&
                    !data["result"]["header"]["revision"].is_null() &&
                    !data["result"]["created"].bool_value())
                {
                    // Restart watchers from the same revision number as in the last received message,
                    // not from the next one to protect against revision being split into multiple messages,
                    // even though etcd guarantees not to do that **within a single watcher** without fragment=true:
                    // https://etcd.io/docs/v3.5/learning/api_guarantees/#watch-apis
                    // Revision contents are ALWAYS split into separate messages for different watchers though!
                    // So generally we have to resume each watcher from its own revision...
                    // Progress messages may have watch_id=-1 if sent on behalf of multiple watchers though.
                    // And antietcd has an advanced semantic which merges the same revision for all watchers
                    // into one message and just omits watch_id.
                    // So we also have to handle the case where watch_id is -1 or not present (0).
                    // 先取消息头版本，空事件的进度通知和跨订阅消息沿用该值。
                    auto watch_rev = data["result"]["header"]["revision"].uint64_value();
                    // 取出本批事件，判断单个订阅实际追赶到了哪一版。
                    auto & events = data["result"]["events"].array_items();
                    // 只有明确指向单个订阅且携带事件时，才用事件版本修正消息头。
                    if (watch_id && watch_id != UINT64_MAX && events.size())
                    {
                        // A watcher that catches up gets its events in portions, each with the current etcd revision in the header
                        // 从最后一条实际修改的版本续读，防止跳过仍未送达的追赶批次。
                        watch_rev = events[events.size()-1]["kv"]["mod_revision"].uint64_value();
                    }
                    // 编号缺失、为零或为无符号形式的 -1 时，按跨订阅进度处理。
                    if (!watch_id || watch_id == UINT64_MAX)
                        // 将共同进度写入三个位置，重连时均从该版本本身开始。
                        etcd_watch_revision_config = etcd_watch_revision_osd = etcd_watch_revision_pg = watch_rev;
                    // 单独的配置消息只能证明配置订阅已经到达此版本。
                    else if (watch_id == ETCD_CONFIG_WATCH_ID)
                        // 主 OSD 会用此位置判断配置是否追上 PG 锁版本。
                        etcd_watch_revision_config = watch_rev;
                    // PG 范围的进度独立于配置和 OSD 状态。
                    else if (watch_id == ETCD_PG_STATE_WATCH_ID)
                        // 保留 PG 配置、历史和状态共同使用的续订起点。
                        etcd_watch_revision_pg = watch_rev;
                    // 仅 OSD 状态订阅的消息更新对应位置。
                    else if (watch_id == ETCD_OSD_STATE_WATCH_ID)
                        // 下次重连从该版本重新接收 OSD 状态变化。
                        etcd_watch_revision_osd = watch_rev;
                    // 收到符合版本条件的消息后丢弃旧候选，下次失效时可重新解析。
                    etcd_urls_to_try.clear();
                }
                // First gather all changes into a hash to remove multiple overwrites
                // 事件处理独立于版本保存条件，即使确认尚未收齐也会应用有效事件。
                std::map<std::string, etcd_kv_t> changes;
                // 按消息中的先后顺序遍历事件，使同键后写入的值覆盖前值。
                for (auto & ev: data["result"]["events"].array_items())
                {
                    // 解码键和值并提取修改版本，空值可表示键已删除。
                    auto kv = parse_etcd_kv(ev["kv"]);
                    // 跳过空键，包括值解析失败后被基类清空的键。
                    if (kv.key != "")
                    {
                        // 以完整键为索引，只保留本条消息内该键最后一次变更。
                        changes[kv.key] = kv;
                    }
                }
                // 按映射表的键序逐项应用去重后的状态变化。
                for (auto & kv: changes)
                {
                    if (this->log_level > 3)
                    {
                        fprintf(stderr, "Incoming event: %s -> %s\n", kv.first.c_str(), kv.second.value.dump().c_str());
                    }
                    // 基类更新对应的本地状态，并按键类型触发细分回调。
                    parse_state(kv.second);
                }
                // React to changes
                // 注册了整批通知的使用者也可能收到不含变更的进度消息。
                if (on_change_hook != NULL)
                {
                    // 所有有效键都已应用，再让 OSD 等使用者按整批变化作出反应。
                    on_change_hook(changes);
                }
            }
        }
        // 传输层报告连接结束时，按本轮是否收到核心确认选择重连时机。
        if (msg->eof)
        {
            fprintf(stderr, "Disconnected from etcd %s\n", cur_addr.c_str());
            // 只让断开的地址失效，保留其他请求已经切换到的新地址。
            if (cur_addr == selected_etcd_url.addr)
                // 清空当前选择，使重连能够尝试剩余候选或重新解析。
                selected_etcd_url = (http_url_t){};
            // 连一条核心创建确认都没收到时，先等待再发起下一次连接。
            if (etcd_watches_initialised == 0)
            {
                // Connection not established, retry in <etcd_quick_timeout>
                // 用快速超时的毫秒数登记一次重连，避免连续失败时立即循环。
                timers.insert(tfd->set_timer(etcd_quick_timeout, false, [this](int timer_id)
                {
                    // 从重试登记中移除已经到期的定时器。
                    timers.erase(timer_id);
                    // 等待结束后重新选择端点并恢复三类订阅。
                    start_etcd_watcher();
                }));
            }
            // 已收到任一核心确认就立即重连，无需等满三个确认。
            else if (etcd_watches_initialised > 0)
            {
                // Connection was live, retry immediately
                // 在可能异步的选址开始前清零确认数，暂停旧连接的保活检查。
                etcd_watches_initialised = 0;
                // 保留三个已记录的版本，立即从各自位置续订。
                start_etcd_watcher();
            }
        }
    });
    // 提交配置前缀的创建帧，握手未完成时由传输层暂存。
    http_post_message(etcd_watch_ws, WS_TEXT, json11::Json(json11::Json::object {
        { "create_request", json11::Json::object {
            // 用 Base64 编码半开键区间，覆盖 /config/ 下的所有配置。
            { "key", base64_encode(etcd_prefix+"/config/") },
            { "range_end", base64_encode(etcd_prefix+"/config0") },
            // 从配置快照或上次保存的配置版本本身开始，允许边界事件重放。
            { "start_revision", etcd_watch_revision_config },
            // 固定编号用于识别配置创建确认和后续版本进度。
            { "watch_id", ETCD_CONFIG_WATCH_ID },
            // 配置长期无变化时也请求服务端发送进度通知。
            { "progress_notify", true },
        } }
    }).dump());
    // 在同一连接上独立订阅 OSD 在线状态。
    http_post_message(etcd_watch_ws, WS_TEXT, json11::Json(json11::Json::object {
        { "create_request", json11::Json::object {
            // 将范围限定在 /osd/state/，避免混入其他 OSD 键。
            { "key", base64_encode(etcd_prefix+"/osd/state/") },
            { "range_end", base64_encode(etcd_prefix+"/osd/state0") },
            // 使用 OSD 自己的进度，避免被更快的配置订阅跨过尚未接收的事件。
            { "start_revision", etcd_watch_revision_osd },
            // 用 OSD 专属编号将响应路由到对应续订位置。
            { "watch_id", ETCD_OSD_STATE_WATCH_ID },
            // 即使没有 OSD 上下线，也允许服务端报告当前进度。
            { "progress_notify", true },
        } }
    }).dump());
    // 最后提交 PG 订阅，三个核心订阅共享连接但分别保存版本。
    http_post_message(etcd_watch_ws, WS_TEXT, json11::Json(json11::Json::object {
        { "create_request", json11::Json::object {
            // /pg/ 前缀同时覆盖 PG 配置、历史和实时状态。
            { "key", base64_encode(etcd_prefix+"/pg/") },
            { "range_end", base64_encode(etcd_prefix+"/pg0") },
            // 从最近保存的 PG 版本续读，不对版本号加一。
            { "start_revision", etcd_watch_revision_pg },
            // 用 PG 专属编号识别这一范围的确认和事件。
            { "watch_id", ETCD_PG_STATE_WATCH_ID },
            // 允许空闲期间通过进度通知更新 PG 续订位置。
            { "progress_notify", true },
        } }
    }).dump());
    // FIXME: Do not watch /pg/history/ at all in client code (not in OSD)
    // 核心创建帧提交后即可启动附加订阅，此时尚未要求收到创建确认。
    if (on_start_watcher_hook)
    {
        // 把当前句柄交给扩展钩子，NFS 可据此启动统计快照和后续订阅。
        on_start_watcher_hook(etcd_watch_ws);
    }
    // 注册或沿用周期探测，确认数不足时探测回调会暂时跳过。
    start_ws_keepalive();
}

// 停止当前的订阅保活周期，允许随后按新间隔重新注册。
void etcd_state_client_http_t::stop_ws_keepalive()
{
    // 仅撤销已登记的定时器，重复停止不会清理其他任务。
    if (ws_keepalive_timer >= 0)
    {
        // 从事件管理器移除周期回调。
        tfd->clear_timer(ws_keepalive_timer);
        // 恢复未注册标记，使下一次启动能够创建定时器。
        ws_keepalive_timer = -1;
    }
}

// 周期性索取订阅进度，用两个检查时点之间的消息判断连接是否仍有响应。
void etcd_state_client_http_t::start_ws_keepalive()
{
    // 重连会再次走到这里，已有周期任务时避免重复注册。
    if (ws_keepalive_timer < 0)
    {
        // 将配置的秒数换成毫秒，使用重复定时器持续检查连接。
        ws_keepalive_timer = tfd->set_timer(etcd_ws_keepalive_interval*1000, true, [this](int)
        {
            // 尚无句柄或核心确认未收齐时，不发送探测也不据此判断断线。
            if (!etcd_watch_ws || etcd_watches_initialised < ETCD_TOTAL_WATCHES)
            {
                // Do nothing
            }
            // 上次清零后一直没有非空消息返回，视为本轮探测失败。
            else if (!ws_alive)
            {
                if (this->log_level > 0)
                {
                    fprintf(stderr, "Websocket ping failed, disconnecting from etcd %s\n", selected_etcd_url.addr.c_str());
                }
                // 重建订阅但不主动清空所选端点，因此可能再次连接原地址。
                start_etcd_watcher();
            }
            else
            {
                // 开始新的观察周期，等待消息回调重新置活。
                ws_alive = 0;
                // 发送 etcd 进度请求，让没有键变化的连接也有机会返回消息。
                http_post_message(etcd_watch_ws, WS_TEXT, json11::Json(json11::Json::object {
                    { "progress_request", json11::Json::object { } }
                }).dump());
            }
        });
    }
}

// 为全局配置读取增加启动策略控制的整轮重试。
void etcd_state_client_http_t::load_global_config()
{
    // 基类读取全局配置和池，成功时先通知配置使用者再回调空错误。
    etcd_state_client_t::load_global_config([this](const std::string & err)
    {
        // 只有本轮事务最终失败才需要在这里决定是否重新加载。
        if (err != "")
        {
            // 允许无限等待的启动或重载流程可以重新发起整轮配置读取。
            if (infinite_start)
            {
                fprintf(stderr, "Failed to read configuration from etcd: %s\n", err.c_str());
                // 在请求自身的尝试额度耗尽后，再等待一个慢速超时间隔。
                timers.insert(tfd->set_timer(etcd_slow_timeout, false, [this](int timer_id)
                {
                    // 本次等待已结束，移除登记以免析构时再次撤销。
                    timers.erase(timer_id);
                    // 重新读取全局配置和池，获得新一轮事务尝试额度。
                    load_global_config();
                }));
            }
            else
            {
                // 不允许无限启动时，以 EIO 交给上层错误钩子或默认退出路径。
                fatal_error(EIO, "Failed to read configuration from etcd: "+err);
            }
        }
    });
}

// 合并过密的 PG 快照读取，成功应用快照后再衔接增量订阅。
void etcd_state_client_http_t::load_pgs()
{
    timespec tv;
    // 使用与上次记录相同的实时时钟取得本次请求时刻。
    clock_gettime(CLOCK_REALTIME, &tv);
    // 把秒差和纳秒差合并为距上次发起快照读取的毫秒数。
    uint64_t ms_passed = (tv.tv_sec-etcd_last_reload.tv_sec)*1000 + (tv.tv_nsec-etcd_last_reload.tv_nsec)/1000000;
    // 两次发起时间过近时先延后，避免短时间反复读取整份状态。
    if (ms_passed < etcd_min_reload_interval)
    {
        // 已经有延后任务时合并本次请求，不再新增定时器。
        if (load_pgs_timer_id < 0)
        {
            // 等满剩余间隔并额外留 50 毫秒，到期后重新进入限频检查。
            load_pgs_timer_id = tfd->set_timer(etcd_min_reload_interval+50-ms_passed, false, [this](int) { load_pgs(); });
        }
        // 由已登记的任务负责后续读取，本轮不提交事务。
        return;
    }
    // 在发起事务前记下本次起点，限频间隔从此时开始计算。
    etcd_last_reload = tv;
    // 若此前登记过延后读取，现在可以清除其定时器记录。
    if (load_pgs_timer_id >= 0)
    {
        // 取消仍在等待的旧任务，避免当前读取之后又触发一次。
        tfd->clear_timer(load_pgs_timer_id);
        // 释放限频定时器编号，允许后续过密请求再次登记。
        load_pgs_timer_id = -1;
    }
    // 基类读取并应用快照，事务比较失败只通知加载钩子，不进入此回调。
    etcd_state_client_t::load_pgs([this](const std::string & err)
    {
        // 快照请求最终报错时保留重试路径，不从失败结果启动订阅。
        if (err != "")
        {
            // Retry indefinitely
            fprintf(stderr, "Error loading PGs from etcd: %s\n", err.c_str());
            // 按慢速超时的毫秒数延后整轮读取，不受全局配置启动策略限制。
            timers.insert(tfd->set_timer(etcd_slow_timeout, false, [this](int timer_id)
            {
                // 先注销到期的失败重试，再进入可能另设限频任务的读取入口。
                timers.erase(timer_id);
                // 重新检查最小间隔，并再次读取完整的 PG 和 OSD 状态。
                load_pgs();
            }));
        }
        else
        {
            // 基类已应用快照并通知加载成功，从快照写入的三个版本开始订阅。
            start_etcd_watcher();
        }
    });
}
