// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#undef NDEBUG
#include <assert.h>

#include <netinet/tcp.h>
#include <sys/epoll.h>

#include <arpa/inet.h>

#include <ctype.h>
#include <unistd.h>
#include <fcntl.h>
#include <string.h>

#include <stdexcept>

#ifdef WITH_OPENSSL
#include <openssl/bio.h>
#include <openssl/err.h>
#include <openssl/pem.h>
#include <openssl/ssl.h>
#include "openssl_util.h"
#endif

// libc-ares
#include <ares.h>

#include "addr_util.h"
#include "str_util.h"
#include "json_util.h"
#include "json11/json11.hpp"
#include "http_client.h"
#include "timerfd_manager.h"

// 每次从套接字读取最多 9000 字节，跨次到达的报文另行累积。
#define READ_BUFFER_SIZE 9000

// 根据操作码和载荷字节数生成帧头，载荷由发送方随后拼接。
static std::string ws_format_frame(int type, uint64_t size);
// 只有完整帧到齐才从缓冲中移除该帧并交出载荷。
static bool ws_parse_frame(std::string & buf, uint8_t & type, std::string & res);
// 按请求或响应解释首行，消费头部后把剩余字节留给正文解析。
static void parse_http_headers(std::string & res, http_message_t *parsed, bool is_request);

// 同一组 HTTP 连接共享事件入口、域名解析器和 TLS 身份配置。
struct http_context_t
{
    // 事件管理器由上层持有，也负责驱动解析器的套接字。
    timerfd_manager_t *tfd = NULL;
    // 该通道承接上下文内的地址列表查询和建连前查询。
    ares_channel ares = NULL;

    // 保存初始化时传入的本地证书配置。
    std::string ssl_cert;
    // 保存与本地证书配套的私钥配置。
    std::string ssl_key;
    // 预留的 CA 配置字符串，初始化实际直接使用同名入参加载证书。
    std::string ssl_ca;

#ifdef WITH_OPENSSL
    // 每条 TLS 连接从这里创建自己的会话。
    SSL_CTX *ssl_ctx = NULL;
    // 加载本地证书时提取通用名，供上层查询身份。
    std::string ssl_cn;
    // 按加载顺序保留 CA 引用，服务端用下标区分签发者。
    std::vector<X509*> ssl_ca_certs;
#endif

    // 上下文退出时集中释放解析通道和自己持有的证书引用。
    ~http_context_t()
    {
        // 先销毁共享查询通道，结束该通道的解析工作。
        ares_destroy(ares);
        ares = NULL;
#ifdef WITH_OPENSSL
        // 初始化中途失败时可能尚未取得 TLS 上下文。
        if (ssl_ctx)
        {
            // 释放用于创建连接会话的公共配置。
            SSL_CTX_free(ssl_ctx);
            ssl_ctx = NULL;
        }
        // 逐个归还加载证书时留在列表中的引用。
        for (X509 *ca: ssl_ca_certs)
        {
            X509_free(ca);
        }
        ssl_ca_certs.clear();
#endif
    }
};

// 忙碌连接把一次调用所需的全部数据保存到队列，出队后重新判断能否复用。
struct http_call_t
{
    // 目标地址随请求保存，排队期间连接可能已换到其他主机。
    std::string host;
    // 保存完整报文字节，调用方的临时字符串可以先释放。
    std::string request;
    // 超时、流式交付和连接策略在该请求真正启动时生效。
    http_options_t options;
    // 结果回调跟随自己的请求出队，避免覆盖当前请求的回调。
    std::function<void(http_message_t *)> cb;
};

// 一条连接用同一套事件和缓冲状态推进 HTTP 收发、协议升级及服务端应答。
struct http_co_t
{
    // 借用共享上下文访问解析通道和 TLS 配置。
    http_context_t *ctx = NULL;
#ifdef WITH_OPENSSL
    // 当前套接字对应的 TLS 会话，关闭连接时释放。
    SSL *ssl_cli = NULL;
    // 读写共用的套接字 BIO，绑定后由 TLS 会话管理。
    BIO *ssl_bio = NULL;
#endif

    // 缓存事件管理器，供连接切换监听和撤销超时使用。
    timerfd_manager_t *tfd = NULL;

    // 普通响应终结时移出此回调，连续消息则保留它供下一次交付。
    std::function<void(http_message_t*)> response_callback;

    // 保存换算默认值后的毫秒期限，只有正值才启动计时。
    int request_timeout = 0;
    // 决定本次读写是否经过 TLS，也是空闲连接复用条件之一。
    bool ssl = false;
    // 初始为调用方给出的目标，域名解析前可能拆去端口。
    std::string host;
    // c-ares 查询使用的数字端口字符串，空值表示尚未拆分。
    std::string host_port;
    // 当前待发送字节，可装入客户端请求、服务端应答或升级后的帧。
    std::string request;
    // 升级应答到达前暂存已编码的帧，避免混入握手请求。
    std::string ws_outbox;
    // 累积尚未消费的接收字节，半个头部、数据块或帧都留在这里。
    std::string response;
    // 分块响应是否在每轮解析后立即交付已收集的正文。
    bool want_streaming;
    // 当前消息完成后能否回到可接收下一次请求的状态。
    bool keepalive;

    // 保存忙碌期间提交的普通请求，统一完成路径每次取出队首一项。
    std::vector<http_call_t> keepalive_queue;

    // 当前协议阶段决定事件应推进建连、发送还是哪一种接收解析。
    int state = 0;
    // 记录发起连接时的主机字符串，复用前与新目标逐字比较。
    std::string connected_host;
    // 当前连接拥有的套接字，负一表示没有待关闭的描述符。
    int peer_fd = -1;
    // 正在等待的单次定时器编号，负一表示没有登记的期限。
    int timeout_id = -1;
    // 累积事件循环尚未消费的读、写、断开和错误标志。
    int epoll_events = 0;
    // 发送缓冲中已被写接口接受的前缀字节数。
    int sent = 0;
    // 单次读取的临时存储，实际读到的字节随后追加到接收缓冲。
    std::vector<uint8_t> rbuf;
    // 分别指向本轮可写入的接收区和仍待发送的后缀。
    iovec read_iov, send_iov;
    // 明文套接字通过这两个消息描述符使用各自的单段缓冲。
    msghdr read_msg = { 0 }, send_msg = { 0 };
    // 跨读取保存解析结果，回调收到的指针直接指向此成员。
    http_message_t parsed;
    // 定长请求和响应共用的正文目标字节数，不包含头部。
    uint64_t target_response_size = 0;

    // 统计受保护的嵌套调用层数，回调可能同步进入另一条连接操作。
    int onstack = 0;
    // 销毁请求已到达时置位，由最后退出的受保护调用完成删除。
    bool ended = false;

    // 析构时收回仍登记的事件、计时器和连接资源。
    ~http_co_t();
    // 在可能触发上层回调前增加嵌套计数。
    inline void stackin() { onstack++; }
    // 最外层退出时兑现延迟销毁，此后调用方不能再访问该对象。
    inline void stackout() { onstack--; if (!onstack && ended) end(); }
    // 无受保护调用时立即删除，否则只记录销毁意图。
    inline void end() { ended = true; if (!onstack) { delete this; } }
    // 交付终止消息并尝试启动一个排队请求。
    void run_cb_and_clear();
    // 区分可直接连接的数字地址和需要解析的主机名。
    void resolve_and_connect();
    // 按给定地址结构及其字节长度发起非阻塞连接。
    void start_connection(sockaddr *addr, size_t addr_size);
    // 启动升级连接并为握手阶段单独计时。
    void start_ws_connection();
    // 撤销传输资源，保留解析结果供调用方决定如何通知。
    void close_connection();
    // 从等待队列取一项交回正常的请求入口。
    void next_request();
    // 按连接阶段消费累计的套接字事件。
    void handle_events();
    // 查询异步连接结果，成功后开始写请求。
    void handle_connect_result();
    // 超时补读时将无可读数据视为超时，普通事件读取则等下一次通知。
    void submit_read(bool check_timeout);
    // 从已发送偏移继续写出当前报文。
    void submit_send();
    // 安排普通请求到期检查，必要时补读并重新计时。
    void arm_timeout();
    // 按当前协议解析接收缓冲，明确拒绝不支持的报文时返回假。
    bool handle_read();
#ifdef WITH_OPENSSL
    // 在读事件中完成握手时可立即恢复先前暂停的发送。
    bool do_ssl_handshake(bool init_send);
    // 把无法继续的 TLS 读写结果转换为连接终止通知。
    void on_ssl_error(int res);
#endif
    // 将消息编码成帧，依据升级进度直接发送或暂存。
    void post_message(uint8_t type, const std::string & msg);
    // 仅在服务端已经收齐请求时接收应答字节。
    void reply(const std::string & msg);
    // 为普通请求选择排队、复用现有连接或重新建连。
    void send_request(const std::string & host, const std::string & request,
        const http_options_t & options, std::function<void(http_message_t *response)> response_callback);

    // 处理本连接的域名查询结果，成功时选一个候选地址连接。
    void ares_addrinfo_cb(int status, int timeouts, struct ares_addrinfo *result);
};

// 关闭态允许新请求从地址解析或建连开始。
#define HTTP_CO_CLOSED 0
// 等待 c-ares 交回目标地址。
#define HTTP_CO_RESOLVING 1
// 已发起连接，等套接字事件后查询连接结果。
#define HTTP_CO_CONNECTING 2
// 还有请求字节需要交给明文或 TLS 写接口。
#define HTTP_CO_SENDING_REQUEST 3
// 请求已写完，等待完整的 HTTP 响应头。
#define HTTP_CO_REQUEST_SENT 4
// 普通响应头已消费，正文依赖长度或断开事件定界。
#define HTTP_CO_HEADERS_RECEIVED 5
// 已完成协议升级，后续字节按 WebSocket 帧解释。
#define HTTP_CO_WEBSOCKET 6
// 按十六进制块长逐块提取响应正文。
#define HTTP_CO_CHUNKED 7
// 上一条普通响应已完成，连接空闲可供复用。
#define HTTP_CO_KEEPALIVE 8
// 服务端等待新请求的首行和头部。
#define HTTP_CO_SERVER 9
// 服务端已解析请求头，正在等待指定长度的正文。
#define HTTP_CO_REQ_HDR_RECEIVED 10
// 请求已交给服务端业务回调，当前应答写完前暂停解析下一条。
#define HTTP_CO_REQUEST_RECEIVED 11

// 调用方传入零时使用五秒的默认请求期限。
#define DEFAULT_TIMEOUT 5000

// 将 c-ares 报告的套接字监听需求接入现有事件循环。
void http_ares_cb(void *data, ares_socket_t socket_fd, int readable, int writable)
{
    // 回调数据指向创建该解析通道的共享上下文。
    http_context_t *ctx = (http_context_t *)data;
    // 按解析器的写需求注册事件，读事件由管理器的常规监听提供。
    ctx->tfd->set_fd_handler(socket_fd, writable, [ctx](int fd, int epoll_events)
    {
        // 读就绪或对端半关闭时传入读描述符，可写时传入写描述符。
        ares_process_fd(ctx->ares, (epoll_events & (EPOLLIN|EPOLLRDHUP)) ? fd : 0, (epoll_events & EPOLLOUT) ? fd : 0);
    });
}

// 创建解析通道并准备可供多个连接复用的 TLS 配置。
http_context_t* http_context_init(timerfd_manager_t *tfd, const std::string & ssl_cert, const std::string & ssl_key,
    const std::string & ssl_ca, bool verify_peer, std::string & error)
{
    // 独立分配上下文，使解析回调能够持有稳定的地址。
    http_context_t *ctx = new http_context_t;
    // 记录调用方的事件管理器，后续查询和连接共用它。
    ctx->tfd = tfd;
    // 将套接字状态回调及其所属上下文一起交给 c-ares。
    ares_options opts = {
        .sock_state_cb = http_ares_cb,
        .sock_state_cb_data = ctx,
    };
    // 按套接字状态回调选项建立通道，此处未检查初始化返回值。
    ares_init_options(&ctx->ares, &opts, ARES_OPT_SOCK_STATE_CB);
#ifdef WITH_OPENSSL
    // 使用通用 TLS 方法创建共享配置，具体连接随后选择会话角色。
    SSL_CTX *ssl_ctx = SSL_CTX_new(TLS_method());
    // 留存本地证书和私钥配置，证书通用名待加载时填写。
    ctx->ssl_cert = ssl_cert;
    ctx->ssl_key = ssl_key;
    // 先把 TLS 上下文交给析构路径，后续失败可统一回收。
    ctx->ssl_ctx = ssl_ctx;
    ctx->ssl_cn = "";
    // 分配失败时无法继续配置证书和协议版本。
    if (!ssl_ctx)
        goto init_err;
    // 调用方决定握手是否要求验证对端证书。
    SSL_CTX_set_verify(ssl_ctx, verify_peer ? SSL_VERIFY_PEER : SSL_VERIFY_NONE, NULL);
    // 将最低协议版本设为 TLS 1.2，设置失败则放弃此上下文。
    if (!SSL_CTX_set_min_proto_version(ssl_ctx, TLS1_2_VERSION))
        goto init_err;
    // 只有提供了 CA 配置才显式向信任库添加证书。
    if (ssl_ca != "")
    {
        // 将配置解析为可保存和验证的证书对象。
        X509 *ca = openssl_load_cert(ssl_ca);
        // 指定的 CA 无法加载时向调用方报告初始化失败。
        if (!ca)
            goto init_err;
        // 首张 CA 占下标零，后续追加的证书依次排列。
        ctx->ssl_ca_certs.push_back(ca);
        // 把同一证书加入 TLS 验证使用的信任库。
        X509_STORE_add_cert(SSL_CTX_get_cert_store(ssl_ctx), ca);
    }
    // 证书和私钥同时提供时才装入本地身份，并从证书提取通用名。
    if (ssl_cert != "" && ssl_key != "" &&
        (!openssl_ctx_use_cert(ssl_ctx, ssl_cert, ctx->ssl_cn) ||
        !openssl_ctx_use_key(ssl_ctx, ssl_key)))
        goto init_err;
#endif
    // 调用方持有成功创建的上下文，连接只借用它。
    return ctx;
init_err:
    // 保留 OpenSSL 给出的失败原因，再释放已完成的部分初始化。
    error = std::string("openssl initialization failed: ")+ERR_error_string(ERR_get_error(), NULL);
    // 析构同时回收解析通道、TLS 上下文及已载入的 CA。
    delete ctx;
    return NULL;
}

// 在已有信任证书的上下文中增加一个可按顺序识别的签发者。
bool http_context_add_ca(http_context_t *ctx, const std::string & add_ca)
{
    // 未创建 TLS 配置或没有初始 CA 时拒绝追加。
    if (!ctx->ssl_ctx || !ctx->ssl_ca_certs.size())
        return false;
    // 先解析新证书，失败时保持原列表不变。
    X509 *ca = openssl_load_cert(add_ca);
    if (!ca)
        return false;
    // 保留证书引用供服务端查找签发者，并交给验证库使用。
    ctx->ssl_ca_certs.push_back(ca);
    X509_STORE_add_cert(SSL_CTX_get_cert_store(ctx->ssl_ctx), ca);
    // 此返回值未检查信任库添加操作的返回码。
    return true;
}

// 返回初始化时从本地证书提取的名称，未装入身份时为空。
std::string http_context_get_ssl_cn(http_context_t *ctx)
{
    return ctx->ssl_cn;
}

// 独立地址查询通过这个对象把 C++ 回调传过 c-ares 的 C 接口。
struct http_ctx_resolve_t
{
    // 查询完成后用错误字符串和地址列表通知发起者。
    std::function<void(const std::string & error, const std::vector<std::string> & addrs)> cb;
};

// 将一次地址查询的全部结果转换成上层可保存的地址字符串。
void http_resolve_ares_cb(void *data, int status, int timeouts, struct ares_addrinfo *result)
{
    // 取回这次查询独有的回调对象。
    http_ctx_resolve_t *obj = (http_ctx_resolve_t*)data;
    // 解析失败时没有候选地址可供上层选择。
    if (status != ARES_SUCCESS)
    {
        // 以解析器的错误说明和空列表结束本次查询。
        obj->cb(ares_strerror(status), {});
        // 错误回调返回后释放为本次查询分配的对象。
        delete obj;
        return;
    }
    std::vector<std::string> addrs;
    // 遍历全部地址节点，保留解析器给出的顺序供上层筛选。
    for (auto node = result->nodes; node; node = node->ai_next)
    {
        sockaddr_storage ss;
        // 按节点实际长度复制地址，兼容不同地址族的结构大小。
        memset(&ss, 0, sizeof(ss));
        memcpy(&ss, node->ai_addr, node->ai_addrlen);
        // 格式化时保留端口，IPv6 地址另加方括号。
        addrs.push_back(addr_to_string(ss));
    }
    // 地址列表是本次回调的局部数据，上层要在返回前取走所需内容。
    obj->cb("", addrs);
    // 全部候选已交付，释放承载回调的临时对象。
    delete obj;
}

// 为 etcd 等调用方查询完整地址列表，目标选择留给调用方。
void http_resolve(http_context_t *ctx, bool ssl, std::string host,
    std::function<void(const std::string & error, const std::vector<std::string> & addrs)> cb)
{
    // 将回调移入可跨越异步查询的独立对象。
    auto obj = new http_ctx_resolve_t();
    obj->cb = std::move(cb);
    // 要求端口为数字，并保留解析器返回的原始地址顺序。
    ares_addrinfo_hints hints = { .ai_flags = ARES_AI_NOSORT|ARES_AI_NUMERICSERV };
    // 以最后一个冒号作为主机和显式端口的分界。
    auto pos = host.rfind(':');
    if (pos != std::string::npos)
        // 用空字符截断主机名，端口仍保留在同一字符串后半段。
        host[pos] = 0;
    // 无显式端口时按 TLS 选用 443 或 80，完成后交给列表回调。
    ares_getaddrinfo(ctx->ares, host.c_str(),
        pos != std::string::npos ? host.c_str()+pos+1 : (ssl ? "443" : "80"), &hints, http_resolve_ares_cb, obj);
}

// 由上下文所有者触发析构，统一释放共享资源。
void http_context_destroy(http_context_t *ctx)
{
    delete ctx;
}

// 为后续请求创建独立连接状态，暂不分配套接字。
http_co_t *http_init(http_context_t *ctx)
{
    http_co_t *handler = new http_co_t();
    // 这里直接访问上下文，调用方必须先完成上下文初始化。
    handler->tfd = ctx->tfd;
    // 从关闭态开始，首个请求负责选择目标并建立连接。
    handler->state = HTTP_CO_CLOSED;
    // 连接保存借用指针，销毁连接不会同时销毁上下文。
    handler->ctx = ctx;
    return handler;
}

// 为持续订阅准备 HTTP 升级握手和后续逐帧交付的回调。
void open_websocket(http_co_t *handler, const std::string & addr, const std::string & hostname, const std::string & path,
    const http_options_t & options, std::function<void(http_message_t *msg)> response_callback)
{
    // 空闲连接的目标或 TLS 模式不符时先关闭旧传输。
    if (handler->state == HTTP_CO_KEEPALIVE && (handler->connected_host != addr || handler->ssl != options.ssl))
        handler->close_connection();
    // 只允许从空闲或关闭状态启动升级，避免覆盖正在处理的报文。
    if (handler->state != HTTP_CO_KEEPALIVE && handler->state != HTTP_CO_CLOSED)
        throw std::runtime_error("Attempt to open websocket on a keepalive stream");
    // 请求行使用订阅路径，Host 保留原主机名，连接地址可另传已解析的 IP。
    std::string request = "GET "+path+" HTTP/1.1\r\n"
        "Host: "+hostname+"\r\n"
        "Upgrade: websocket\r\n"
        "Connection: upgrade\r\n"
        "Sec-WebSocket-Key: x3JJHMbDL1EzLkh9GBhXDw==\r\n"
        "Sec-WebSocket-Version: 13\r\n"
        "\r\n";
    // 保存实际连接目标，并让地址解析阶段重新确定端口。
    handler->host = addr;
    handler->host_port = "";
    // 握手期限取调用方毫秒值，零用默认值，负值跳过计时。
    handler->request_timeout = options.timeout < 0 ? -1 : (options.timeout == 0 ? DEFAULT_TIMEOUT : options.timeout);
    // 升级后的帧由专门分支持续交付，不使用普通分块和空闲复用策略。
    handler->want_streaming = false;
    handler->keepalive = false;
    // 本次升级是否先建立 TLS 由调用者选择。
    handler->ssl = options.ssl;
    // 首次发送的是握手报文，消息回调在升级后仍须保留。
    handler->request = request;
    handler->response_callback = response_callback;
    // 丢弃上次会话的待发帧、残留输入和收发进度。
    handler->ws_outbox = "";
    handler->response = "";
    handler->sent = 0;
    handler->parsed = {};
    // 进入连接流程，握手成功后才可发送订阅帧。
    handler->start_ws_connection();
}

// 将上层已组装的 HTTP 报文和完整选项交给连接调度。
void http_request(http_co_t *handler, const std::string & host, const std::string & request,
    const http_options_t & options, std::function<void(http_message_t *response)> response_callback)
{
    // 由连接当前阶段决定立即发送还是保存请求等待出队。
    handler->send_request(host, request, options, response_callback);
}

// 将带协议前缀的 URL 和附加头转换为一次普通 GET。
void http_get(http_co_t *handler, const std::string & url, const std::string & headers,
    const http_options_t & options, std::function<void(http_message_t *response)> response_callback)
{
    std::string path;
    // 以 https 前缀决定 TLS 模式及要跳过的协议字符数。
    auto ssl = url.substr(0, 8) == "https://";
    auto host = url.substr(ssl ? 8 : 7);
    // 首个斜杠之后作为请求路径，缺少斜杠时路径保持为空。
    auto pos = host.find('/');
    if (pos != std::string::npos)
    {
        // 保留路径开头的斜杠，连接目标只留下主机和可选端口。
        path = host.substr(pos);
        host = host.substr(0, pos);
    }
    // 将复用策略写进 Connection 头，并原样附上调用方提供的头部。
    std::string req = "GET "+path+" HTTP/1.1\r\n"
        "Host: "+host+"\r\n"
        "Connection: "+(options.keepalive ? "keep-alive" : "close")+"\r\n"+
        headers+"\r\n";
    // 转交超时和复用选项，TLS 来自 URL，此封装未开启分块流式回调。
    handler->send_request(host, req, { .timeout = options.timeout, .keepalive = options.keepalive, .ssl = ssl }, response_callback);
}

// 把 JSON 编码为一次 POST，供独立 etcd 调用和 Vault 登录使用。
void http_json_post(http_co_t *handler, const std::string & url, json11::Json body, const std::string & headers,
    const http_options_t & options, std::function<void(http_message_t *response)> response_callback)
{
    std::string path;
    // 根据 URL 判断是否加密，并去掉相应的协议前缀。
    auto ssl = url.substr(0, 8) == "https://";
    auto host = url.substr(ssl ? 8 : 7);
    // 从主机后第一个斜杠开始截取 API 路径。
    auto pos = host.find('/');
    if (pos != std::string::npos)
    {
        // 分开请求行所需路径与连接和 Host 头所需目标。
        path = host.substr(pos);
        host = host.substr(0, pos);
    }
    // 先得到实际发送的 JSON 字节串，才能计算正文长度。
    std::string req = body.dump();
    // 用序列化后的字节数填写 Content-Length，再将正文拼在头部空行之后。
    req = "POST "+path+" HTTP/1.1\r\n"
        "Host: "+host+"\r\n"
        "Content-Type: application/json\r\n"
        "Content-Length: "+std::to_string(req.size())+"\r\n"
        "Connection: "+(options.keepalive ? "keep-alive" : "close")+"\r\n"+
        headers+
        "\r\n"+req;
    // 交给普通请求调度，沿用超时和复用策略并等待整体响应。
    handler->send_request(host, req, { .timeout = options.timeout, .keepalive = options.keepalive, .ssl = ssl }, response_callback);
}

// 将已接受的连接切入服务端请求解析流程。
void http_serve(http_co_t *handler, int peer_fd, const http_options_t & options, std::function<void(http_message_t *msg)> request_callback)
{
    // 只有同一描述符且仍在等待请求头时才保留原传输。
    if (handler->state != HTTP_CO_SERVER || handler->peer_fd != peer_fd)
        handler->close_connection();
    // 服务端已有对端套接字，无需沿用客户端的地址和端口。
    handler->host = "";
    handler->host_port = "";
    // 保存请求期限配置，此入口本身没有登记新的超时定时器。
    handler->request_timeout = options.timeout < 0 ? -1 : (options.timeout == 0 ? DEFAULT_TIMEOUT : options.timeout);
    // 服务端等待完整请求，是否继续接收下一个请求由收到的头部决定。
    handler->want_streaming = false;
    handler->keepalive = false;
    // 选择后续读写分支，并保存可重复通知的服务端请求回调。
    handler->ssl = options.ssl;
    handler->request = "";
    handler->response_callback = request_callback;
    // 清除此前会话的帧、输入和解析进度。
    handler->ws_outbox = "";
    handler->response = "";
    handler->sent = 0;
    handler->parsed = {};
    // 接管调用方传入的描述符，从等待请求头开始。
    handler->peer_fd = peer_fd;
    handler->state = HTTP_CO_SERVER;
    // 先监听请求输入，收到完整请求后才由业务方提交应答。
    handler->tfd->set_fd_handler(peer_fd, false, [handler](int peer_fd, int epoll_events)
    {
        // 合并尚未处理的事件，再按当前服务端阶段推进。
        handler->epoll_events |= epoll_events;
        handler->handle_events();
    });
}

// 普通响应完成或连接终止时交付最后一次通知，再推进等待队列。
void http_co_t::run_cb_and_clear()
{
    // 正常完成和错误收尾都标记结束，具体结果由消息字段区分。
    parsed.eof = true;
    std::function<void(http_message_t*)> cb;
    // 先取走旧回调，允许上层在通知期间为新请求安装自己的回调。
    cb.swap(response_callback);
    // Call callback after clearing it because otherwise we may hit reenterability problems
    // 只有仍有接收者时才交出连接内的消息对象。
    if (cb != NULL)
        cb(&parsed);
    // 上层回调可能已启动新请求，出队项仍需经过状态检查。
    next_request();
}

// 串行调度同一连接上的请求，并在启动之后安排超时检查。
void http_co_t::send_request(const std::string & host, const std::string & request,
    const http_options_t & options, std::function<void(http_message_t *response)> response_callback)
{
    // 连接或发送可能同步失败并触发销毁，先保护当前调用栈。
    stackin();
    // 已升级的连接只接受帧，不能再插入普通 HTTP 报文。
    if (state == HTTP_CO_WEBSOCKET)
    {
        // 抛出状态错误前先归还本层占用。
        stackout();
        throw std::runtime_error("Attempt to send HTTP request into a websocket or chunked stream");
    }
    // 既非空闲也未关闭时，当前报文仍占用收发状态。
    else if (state != HTTP_CO_KEEPALIVE && state != HTTP_CO_CLOSED)
    {
        // 连同目标、报文和选项保存回调，排队期间尚未启动本次请求计时。
        keepalive_queue.emplace_back((http_call_t){ host, request, options, std::move(response_callback) });
        stackout();
        return;
    }
    // 即使连接空闲，地址字符串或 TLS 模式不同也必须重新建连。
    if (state == HTTP_CO_KEEPALIVE && (connected_host != host || ssl != options.ssl))
    {
        // 释放旧目标的套接字和会话，让后续走解析路径。
        close_connection();
    }
    // 将负期限折为禁用计时的零，调用方传零则采用默认期限。
    this->request_timeout = options.timeout < 0 ? 0 : (options.timeout == 0 ? DEFAULT_TIMEOUT : options.timeout);
    // 保存当前响应的交付方式和完成后的连接复用意愿。
    this->want_streaming = options.want_streaming;
    this->keepalive = options.keepalive;
    // 装入本次传输模式和目标，清空上次解析出的端口。
    this->ssl = options.ssl;
    this->host = host;
    this->host_port = "";
    // 用新报文替换发送区，从字节零开始写并清空旧输入。
    this->request = request;
    this->response = "";
    this->sent = 0;
    // 在可能同步报错的建连操作前装好回调并清空旧消息。
    this->response_callback = response_callback;
    this->parsed = {};
    // 仍处于空闲态说明目标和 TLS 模式已通过复用检查。
    if (state == HTTP_CO_KEEPALIVE)
    {
        // 先进入发送态，写完时才能正确切换到等响应头。
        state = HTTP_CO_SENDING_REQUEST;
        // 直接使用现有套接字写出请求，跳过地址查询和连接。
        submit_send();
    }
    else
    {
        // 没有可复用的传输时从目标地址开始建立连接。
        resolve_and_connect();
    }
    // Do it _after_ state assignment because set_timer() can actually trigger
    // other timers and requests (reenterability is our friend).
    // Skip it if the request has already failed: its callback may have closed
    // the client or started the next request, which armed its own timer
    // 只为仍有回调且没有定时器的有效请求计时，避免覆盖重入请求的期限。
    if (request_timeout > 0 && this->response_callback && timeout_id < 0)
    {
        // 启动一次到期检查，等待响应期间可由补读结果决定续期。
        arm_timeout();
    }
    stackout();
}

// 请求到期时先区分仍在建连发送和已经可以读取响应的阶段。
void http_co_t::arm_timeout()
{
    // 注册一次性毫秒定时器，是否继续等待由本次回调重新判断。
    timeout_id = tfd->set_timer(request_timeout, false, [this](int timer_id)
    {
        // 补读可能触发上层完成回调，保护连接直到定时处理退出。
        stackin();
        // 当前定时器已经触发，允许补读或重入请求登记新期限。
        timeout_id = -1;
        // 请求已写完、头部已收齐或正在读分块时，都可能已有数据滞留在套接字。
        if (state == HTTP_CO_REQUEST_SENT || state == HTTP_CO_HEADERS_RECEIVED || state == HTTP_CO_CHUNKED)
        {
            // In case of high CPU load, we may not handle responses in time
            // For this case, first check the socket and only then terminate request with the timeout
            // 用超时模式补读一次，若暂时无数据则由读取路径直接报告超时。
            submit_read(true);
            // 补读后复查回调、定时器和阶段，防止给已完成或已换代的请求重复计时。
            if (response_callback && timeout_id < 0 &&
                (state == HTTP_CO_REQUEST_SENT || state == HTTP_CO_HEADERS_RECEIVED || state == HTTP_CO_CHUNKED))
            {
                // Response is still incomplete (partial headers or body) - keep waiting
                // 已有进展但报文仍未收齐，再等待一个请求期限。
                arm_timeout();
            }
        }
        else
        {
            // 尚未进入响应读取阶段时直接结束本次传输。
            close_connection();
            // 用 ETIMEDOUT 标明本地等待失败，替换尚未完成的消息。
            parsed = { .error = "HTTP request timed out", .status_code = ETIMEDOUT };
            // 通知当前调用者后让队列里的请求重新选择连接。
            run_cb_and_clear();
        }
        stackout();
    });
}

// 把上层提交的操作码和载荷交给连接按升级阶段安排发送。
void http_post_message(http_co_t *handler, uint8_t type, const std::string & msg)
{
    handler->post_message(type, msg);
}

// 把服务端组装好的应答交给持有该请求的连接。
void http_reply(http_co_t *handler, const std::string & reply)
{
    handler->reply(reply);
}

// 已升级时直接写帧，握手期间将完整帧留到升级成功后再发。
void http_co_t::post_message(uint8_t type, const std::string & msg)
{
    stackin();
    // 只有升级完成后，发送缓冲才可直接追加 WebSocket 数据。
    if (state == HTTP_CO_WEBSOCKET)
    {
        // 帧头按载荷字节数编码，再追加原始消息。
        request += ws_format_frame(type, msg.size());
        request += msg;
        // 从已有发送进度继续写，前一次残留的字节排在新帧之前。
        submit_send();
    }
    // 普通空闲连接、分块响应和服务端各阶段明确拒绝发送帧。
    else if (state == HTTP_CO_KEEPALIVE || state == HTTP_CO_CHUNKED ||
        state == HTTP_CO_SERVER || state == HTTP_CO_REQ_HDR_RECEIVED || state == HTTP_CO_REQUEST_RECEIVED)
    {
        throw std::runtime_error("Attempt to send websocket message on a regular HTTP connection");
    }
    else
    {
        // 其他阶段先将帧头和载荷顺序加入发件缓冲，等待 101 升级。
        ws_outbox += ws_format_frame(type, msg.size());
        ws_outbox += msg;
    }
    stackout();
}

// 服务端为已交付给业务方的请求写出完整应答报文。
void http_co_t::reply(const std::string & reply)
{
    stackin();
    // 请求尚未收齐或已经回到等待阶段时不能提交应答。
    if (state != HTTP_CO_REQUEST_RECEIVED)
    {
        throw std::runtime_error("Attempt to send HTTP response in invalid connection state");
    }
    // 把调用方提供的状态行、头部和正文作为待发字节。
    request += reply;
    // 写完后由发送路径决定关闭连接还是继续等待下一条请求。
    submit_send();
    stackout();
}

// 将销毁交给嵌套计数处理，允许调用方在完成回调内释放句柄。
void http_destroy(http_co_t *handler)
{
    handler->end();
}

// 只撤销当前连接资源，调用方仍可用原句柄发起下一次连接。
void http_close(http_co_t *handler)
{
    handler->close_connection();
}

// 按传输、HTTP 状态和 JSON 语法的顺序给上层返回一个结果。
void http_message_t::parse_json_response(std::string & error, json11::Json & r) const
{
    // 连接层已经给出错误时，状态字段可能是本地错误号。
    if (this->error != "")
    {
        // 原样传递底层错误并清空调用方此前保存的 JSON。
        error = this->error;
        r = json11::Json();
    }
    // 此接口只接受 200，其他状态即使带有 JSON 也作为 HTTP 错误返回。
    else if (status_code != 200)
    {
        // 保留状态码、状态文本和去除首尾空白的正文供上层判断。
        error = "HTTP "+std::to_string(status_code)+" "+status_line+" body: "+trim(body);
        r = json11::Json();
    }
    else
    {
        std::string json_err;
        // 对成功响应尝试解析整个正文，另存解析器给出的错误。
        json11::Json data = json11::Json::parse(body, json_err);
        // 状态成功仍可能收到非 JSON 内容，不能把它当成有效业务结果。
        if (json_err != "")
        {
            // 给出解析原因及原响应，并让结果恢复为空值。
            error = "Bad JSON: "+json_err+" (response: "+trim(body)+")";
            r = json11::Json();
        }
        else
        {
            // 解析成功后同时清除旧错误并交出新数据。
            error = "";
            r = data;
        }
    }
}

// 句柄最终删除时关闭仍在使用的传输。
http_co_t::~http_co_t()
{
    close_connection();
}

// 收回当前传输的事件和资源，保留回调、解析结果及等待队列供外层收尾。
void http_co_t::close_connection()
{
    // 仅已登记的定时器需要撤销，避免旧期限影响下一次连接。
    if (timeout_id >= 0)
    {
        // 取消事件管理器中的回调并恢复未计时标记。
        tfd->clear_timer(timeout_id);
        timeout_id = -1;
    }
    // 解析期间可能还没有套接字，已有描述符才需要解除监听。
    if (peer_fd >= 0)
    {
        // 先移除捕获当前对象的事件回调，再归还描述符。
        tfd->set_fd_handler(peer_fd, false, NULL);
        // 关闭套接字并使重复清理跳过该描述符。
        close(peer_fd);
        peer_fd = -1;
    }
#ifdef WITH_OPENSSL
    // 已建立的 TLS 会话负责释放绑定给它的读写 BIO。
    if (ssl_cli)
    {
        // Frees client and bios at once
        SSL_free(ssl_cli);
        ssl_cli = NULL;
    }
    // 清除已随会话失效的 BIO 指针。
    ssl_bio = NULL;
#endif
    // 回到关闭态，旧主机不能再作为可复用目标。
    state = HTTP_CO_CLOSED;
    connected_host = "";
    // 丢弃旧连接的未解析输入和尚未消费的事件。
    response = "";
    epoll_events = 0;
}

// 发起 WebSocket 连接，期限只覆盖建立和升级阶段。
void http_co_t::start_ws_connection()
{
    stackin();
    // 先启动地址查询或连接，期间可能同步报告失败。
    resolve_and_connect();
    // As in send_request(): skip it if the connection has already failed
    // 仍有消息回调且尚未计时时才给本次升级登记期限。
    if (request_timeout > 0 && response_callback && timeout_id < 0)
    {
        // 使用一次性定时器，升级成功时由响应解析路径撤销。
        timeout_id = tfd->set_timer(request_timeout, false, [this](int timer_id)
        {
            stackin();
            // 到期仍未切换为帧协议，说明握手没有按时完成。
            if (state != HTTP_CO_WEBSOCKET)
            {
                // 关闭未升级的传输，向订阅方报告建连超时。
                close_connection();
                parsed = { .error = "Websocket connection timed out", .status_code = ETIMEDOUT };
                // 终止通知带 eof，订阅方据此决定何时重新建立监听。
                run_cb_and_clear();
            }
            stackout();
        });
    }
    stackout();
}

// 将 c-ares 的连接查询回调转交给发起查询的句柄。
void http_ares_addrinfo_cb(void *data, int status, int timeouts, struct ares_addrinfo *result)
{
    ((http_co_t*)data)->ares_addrinfo_cb(status, timeouts, result);
}

// 从域名查询结果中选择一个目标，失败时结束当前请求。
void http_co_t::ares_addrinfo_cb(int status, int timeouts, struct ares_addrinfo *result)
{
    stackin();
    // 解析器未返回成功状态时没有可用于连接的地址。
    if (status != ARES_SUCCESS)
    {
        // 退出解析态并撤销请求期限，避免随后重复超时。
        close_connection();
        // 将解析器说明和本地 EINVAL 一起交给请求回调。
        parsed = { .error = ares_strerror(status), .status_code = EINVAL };
        // 当前查询失败后仍允许队列中的下一条请求启动。
        run_cb_and_clear();
        stackout();
        return;
    }
    ares_addrinfo_node *node = NULL;
    int count = 0;
    // 第一遍遍历统计候选数量，为随机选择确定范围。
    for (node = result->nodes; node; node = node->ai_next)
    {
        count++;
    }
    // 成功结果必须至少有一项，才能按候选数取余。
    assert(count > 0);
    // 本次只选择一个下标，连接失败时这里不会遍历其余候选。
    int pos = lrand48() % count;
    // 第二遍从链表头跳过指定数量的节点。
    for (node = result->nodes; node && pos > 0; node = node->ai_next)
    {
        pos--;
    }
    // 确认已到达选中的地址节点再读取其地址结构。
    assert(node);
    // 使用解析器提供的地址族、端口和结构长度发起连接。
    start_connection(node->ai_addr, node->ai_addrlen);
    stackout();
}

// 优先解析数字地址，无法直接转换时才提交域名查询。
void http_co_t::resolve_and_connect()
{
    stackin();
    struct sockaddr_storage addr;
    // 允许地址自带端口，缺省端口由明文或 TLS 模式决定。
    if (!string_to_addr(host.c_str(), 1, ssl ? 443 : 80, &addr))
    {
        // Try to resolve host via c-ares
        // 先记录正在解析，后续请求会排队等待当前连接。
        state = HTTP_CO_RESOLVING;
        // 端口按数字服务解析，候选顺序无需由 c-ares 排序。
        ares_addrinfo_hints hints = { .ai_flags = ARES_AI_NOSORT|ARES_AI_NUMERICSERV };
        // 尚未保存服务端口时才从当前目标中拆分。
        if (host_port.empty())
        {
            // 最后的冒号用于定位显式指定的服务端口。
            auto pos = host.rfind(':');
            if (pos != std::string::npos)
            {
                // 分离数字端口，后续查询和 TLS 主机参数使用剩余主机名。
                host_port = host.substr(pos+1);
                host = host.substr(0, pos);
            }
            else
                // 没有端口时为加密连接选 443，明文连接选 80。
                host_port = ssl ? "443" : "80";
        }
        // 将当前连接作为回调数据，地址返回后由它选择目标。
        ares_getaddrinfo(ctx->ares, host.c_str(), host_port.c_str(), &hints, http_ares_addrinfo_cb, this);
    }
    else
    {
        // 数字地址已经包含网络字节序端口，可以直接建立套接字。
        start_connection((sockaddr*)&addr, sizeof(addr));
    }
    stackout();
}

// 创建非阻塞 TCP 套接字，按需准备 TLS，再将连接结果交给事件循环。
void http_co_t::start_connection(sockaddr *addr, size_t addr_size)
{
    stackin();
    // 套接字使用目标地址对应的 IPv4 或 IPv6 地址族。
    peer_fd = socket(addr->sa_family, SOCK_STREAM, 0);
    // 分配套接字失败时无法进入异步连接阶段。
    if (peer_fd < 0)
    {
        // 撤销已有期限并回到关闭态，再报告创建套接字失败。
        close_connection();
        parsed = { .error = std::string("socket: ")+strerror(errno), .status_code = errno };
        // 立即交付失败结果，不再登记描述符监听。
        run_cb_and_clear();
        stackout();
        return;
    }
    // 保留原文件状态标志并启用非阻塞模式，避免连接等待占住事件循环。
    fcntl(peer_fd, F_SETFL, fcntl(peer_fd, F_GETFL, 0) | O_NONBLOCK);
    // 新套接字不能继承上一次传输尚未处理的事件。
    epoll_events = 0;
#ifdef WITH_OPENSSL
    // https://wiki.openssl.org/index.php/Hostname_validation
    // 仅加密连接需要在 TCP 建连前准备会话和套接字 BIO。
    if (ssl)
    {
        // 缺少共享配置时无法创建 TLS 会话，转到初始化错误出口。
        if (!ctx)
            goto init_err;
        // 创建连接 OpenSSL 与当前套接字的读写适配对象。
        ssl_bio = BIO_new(BIO_s_socket());
        // BIO 分配失败时尚无会话可接管它。
        if (!ssl_bio)
            goto init_err;
        // 绑定描述符但让连接自身负责关闭它，绑定失败则终止初始化。
        if (!BIO_set_fd(ssl_bio, peer_fd, BIO_NOCLOSE))
            goto init_err;
        // 从共享证书和协议配置创建本连接独有的 TLS 会话。
        ssl_cli = SSL_new(ctx->ssl_ctx);
        // 会话尚未创建成功时需单独清理已分配的 BIO。
        if (!ssl_cli)
            goto init_err;
        // 读写均交给同一 BIO，之后由会话统一释放。
        SSL_set_bio(ssl_cli, ssl_bio, ssl_bio);
        // 将当前 host 作为 TLS 服务名传给握手，设置失败也走初始化错误出口。
        if (!SSL_set_tlsext_host_name(ssl_cli, host.c_str()))
        {
init_err:
            // 已创建会话时由它回收所接管的 BIO。
            if (ssl_cli)
            {
                SSL_free(ssl_cli);
                ssl_cli = NULL;
            }
            // 若只创建了 BIO，直接释放尚未移交的对象。
            else if (ssl_bio)
            {
                BIO_free(ssl_bio);
                ssl_bio = NULL;
            }
            // 保存 OpenSSL 初始化错误，此路径没有设置统一完成标记。
            parsed = { .error = std::string("openssl initialization failed: ")+ERR_error_string(ERR_get_error(), NULL) };
            // 直接通知并随后清空回调，此处未执行统一关连接和出队流程。
            response_callback(&parsed);
            response_callback = NULL;
            stackout();
            return;
        }
        // 将会话设为客户端角色，实际握手由后续读写驱动。
        SSL_set_connect_state(ssl_cli);
    }
#endif
    // Finally call connect
    // 向目标地址发起连接，返回值只反映本次非阻塞调用的进度。
    int r = ::connect(peer_fd, addr, addr_size);
    // EINPROGRESS 表示仍可等待事件，其他立即失败的结果直接收尾。
    if (r < 0 && errno != EINPROGRESS)
    {
        // 收回已创建的套接字和 TLS 会话，再向调用方交付连接错误。
        close_connection();
        parsed = { .error = std::string("connect: ")+strerror(errno), .status_code = errno };
        // 结束当前请求，允许队列中的请求重新建连。
        run_cb_and_clear();
        stackout();
        return;
    }
    // 建连阶段额外监听可写事件，届时再查询实际连接结果。
    tfd->set_fd_handler(peer_fd, true, [this](int peer_fd, int epoll_events)
    {
        // 合并此前保留的事件，防止分次通知丢失读写进度。
        this->epoll_events |= epoll_events;
        // 可写出现时按连接尝试已经结束处理，交由 SO_ERROR 区分成败。
        if (this->epoll_events & EPOLLOUT)
        {
            // Kernel sometimes reports EPOLLRDHUP before connect() actually succeeds
            // and it means absolutely nothing, it's just an erroneous event
            // EPOLLOUT, on the other hand, ALWAYS means a completed connection attempt
            // 只保留读写标志，清除建连期间可能提前出现的半关闭等事件。
            this->epoll_events &= (EPOLLOUT|EPOLLIN);
        }
        // 进入统一事件处理，连接确认后可以立即开始发送。
        handle_events();
    });
    // 保存此时的目标字符串供后续复用比较，连接成功仍待事件确认。
    connected_host = host;
    state = HTTP_CO_CONNECTING;
    stackout();
}

// 处理累计事件，优先确认连接结果并在断开前尽量读完可用数据。
void http_co_t::handle_events()
{
    stackin();
    // 每轮按最新协议阶段消费事件，读到数据后可以继续排空套接字。
    while (epoll_events)
    {
        // 尚未确认连接时不能按普通响应解析输入。
        if (state == HTTP_CO_CONNECTING)
        {
            // 可写或报错都表示需要读取套接字的连接结果。
            if (epoll_events & (EPOLLOUT|EPOLLERR))
            {
                // 成功会切入发送态，失败则关闭并通知调用方。
                handle_connect_result();
            }
            else
            {
                // 只有其他事件时保留标志，等待连接完成通知再处理。
                break;
            }
        }
        else
        {
            // 离开建连阶段后不再用可写标志判断连接结果。
            epoll_events &= ~EPOLLOUT;
            // 可读和断开同时出现时先取出对端已经发来的尾部数据。
            if (epoll_events & EPOLLIN)
            {
                // 普通事件读到暂时无数据时只清可读标志，等待下一次通知。
                submit_read(false);
            }
            // 没有可读事件且对端半关闭或报错时进入连接收尾。
            else if (epoll_events & (EPOLLRDHUP|EPOLLERR))
            {
                // 普通响应已收头时把剩余输入作为最后的正文交付。
                if (state == HTTP_CO_HEADERS_RECEIVED)
                    std::swap(parsed.body, response);
                // 服务端各阶段借助错误字段通知业务方客户端已经离开。
                else if (state == HTTP_CO_SERVER || state == HTTP_CO_REQ_HDR_RECEIVED || state == HTTP_CO_REQUEST_RECEIVED)
                    parsed = { .error = "client has disconnected normally" };
                // 先解除监听并关闭传输，再发出终止通知。
                close_connection();
                run_cb_and_clear();
                // 当前连接的事件已失效，不再沿这轮循环继续处理。
                break;
            }
        }
    }
    stackout();
}

// 查询非阻塞连接的最终错误号，确认成功后交给发送路径。
void http_co_t::handle_connect_result()
{
    stackin();
    int result = 0;
    socklen_t result_len = sizeof(result);
    // 事件只表示连接尝试有结果，SO_ERROR 才给出实际成败。
    if (getsockopt(peer_fd, SOL_SOCKET, SO_ERROR, &result, &result_len) < 0)
    {
        // 查询本身失败时用系统错误号作为此次连接结果。
        result = errno;
    }
    // 非零结果既包括连接失败，也包括无法取得结果。
    if (result != 0)
    {
        // 先关闭失败的传输，使用已保存的错误号构造回调消息。
        close_connection();
        parsed = { .error = std::string("connect: ")+strerror(result), .status_code = result };
        // 连接失败时尚未写出请求，通知上层决定是否重试。
        run_cb_and_clear();
        stackout();
        return;
    }
    int one = 1;
    // 请求 TCP 及时发送小报文，减少短请求等待合并的时间。
    setsockopt(peer_fd, SOL_TCP, TCP_NODELAY, &one, sizeof(one));
    // 连接结果已经确认，换成常规读事件监听。
    tfd->set_fd_handler(peer_fd, false, [this](int peer_fd, int epoll_events)
    {
        // 后续事件继续汇入连接状态机，按接收阶段解释。
        this->epoll_events |= epoll_events;
        handle_events();
    });
    // 切入发送态后立即尝试握手或写请求。
    state = HTTP_CO_SENDING_REQUEST;
    submit_send();
    stackout();
}

// 按发送偏移写出剩余字节，并依据请求、应答或帧的角色切换阶段。
void http_co_t::submit_send()
{
    stackin();
    ssize_t res = 0;
again:
    // 每轮只在还有未写字节时提交，空缓冲直接退出。
    if (sent < request.size())
    {
        // 跳过先前已写入的前缀，本轮长度只覆盖剩余字节。
        send_iov = (iovec){ .iov_base = (void*)(request.data()+sent), .iov_len = request.size()-sent };
#ifdef WITH_OPENSSL
        // 明文连接直接把剩余字节交给套接字。
        if (!ssl)
#endif
        {
            // 将待发后缀作为单段消息，避免重新拼装缓冲。
            send_msg.msg_iov = &send_iov;
            send_msg.msg_iovlen = 1;
            // 禁止断开时产生 SIGPIPE，通过返回值处理写失败。
            res = sendmsg(peer_fd, &send_msg, MSG_NOSIGNAL);
            // 先保存为负错误号，便于与 TLS 路径共用后续判断。
            if (res < 0)
                res = -errno;
        }
#ifdef WITH_OPENSSL
        else
        {
            // 写路径先推进 TLS 握手，未完成时保留发送偏移并退出本轮。
            if (!do_ssl_handshake(false))
                goto out;
            // 加密写接口把实际接受的明文字节数写入 res。
            int ok = SSL_write_ex(ssl_cli, send_iov.iov_base, send_iov.iov_len, (size_t*)&res);
            // 未写成功时先区分等待条件、系统错误和 TLS 错误。
            if (!ok)
            {
                res = SSL_get_error(ssl_cli, ok);
                // 需要再次写入或没有错误码时，本轮按零字节进度处理。
                if (res == SSL_ERROR_WANT_WRITE || res == 0)
                    res = 0;
                // 需要先读取对端数据时暂停发送，保留尚未写出的后缀。
                else if (res == SSL_ERROR_WANT_READ)
                    goto out;
                // 底层系统调用失败时沿用明文路径的负错误号约定。
                else if (res == SSL_ERROR_SYSCALL)
                    res = -errno;
                else
                {
                    // 其他 TLS 错误由专用路径关闭连接并通知上层。
                    on_ssl_error(res);
                    goto out;
                }
            }
        }
#endif
        // 暂时不可写或被信号中断时保留当前偏移，后续发送分支会再次尝试。
        if (res == -EAGAIN || res == -EINTR)
        {
            res = 0;
        }
        // 其他负值表示发送无法继续，当前请求可能已经写出部分字节。
        else if (res < 0)
        {
            // 关闭可能只写出半条报文的连接，避免下一请求接在残缺报文之后。
            close_connection();
            parsed = { .error = std::string("sendmsg: ")+strerror(errno), .status_code = errno };
            // 将发送失败交给调用者，本层不自动重放已写出的请求。
            run_cb_and_clear();
            stackout();
            return;
        }
        // 只按本轮实际接受的字节数推进，写入完成仍需等待对端响应。
        sent += res;
        // 服务端正在写出已收到请求的应答。
        if (state == HTTP_CO_REQUEST_RECEIVED)
        {
            // 整个应答都已写出后才允许关闭或接受下一条请求。
            if (sent >= request.size())
            {
                // 请求未明确要求复用时，写完本次应答便结束连接。
                if (!keepalive)
                {
                    // 关闭后通过服务端回调告知业务方该连接不再接收请求。
                    close_connection();
                    parsed = { .error = "connection is not keep-alive" };
                    run_cb_and_clear();
                    stackout();
                    return;
                }
                // 长连接回到等请求头阶段，清空旧应答及发送偏移。
                state = HTTP_CO_SERVER;
                request = "";
                sent = 0;
            }
            else
                // 应答未写完时立即从当前偏移继续尝试。
                goto again;
            // 等待应答期间可能已缓存下一条请求，先检查已有输入。
            handle_read();
        }
        // 客户端的普通请求和升级握手都先走这个发送阶段。
        else if (state == HTTP_CO_SENDING_REQUEST)
        {
            // 全部请求字节写出后才开始等待 HTTP 响应头。
            if (sent >= request.size())
                state = HTTP_CO_REQUEST_SENT;
            else
                // 短写时重新计算未写后缀并继续提交。
                goto again;
        }
        // 升级后的连接持续收发帧，写完无需切回 HTTP 等待态。
        else if (state == HTTP_CO_WEBSOCKET)
        {
            // 删除已经写出的帧字节，剩余部分从新缓冲的零偏移继续发送。
            request = request.substr(sent);
            sent = 0;
            // 重新检查是否还有待发字节，没有则退出。
            goto again;
        }
    }
out:
    stackout();
}

// 从明文或 TLS 连接读取一批字节，区分事件驱动读取和到期补读。
void http_co_t::submit_read(bool check_timeout)
{
    stackin();
    ssize_t res = 0;
again:
    // 首次读取或缓冲大小变化时才调整单次接收区。
    if (rbuf.size() != READ_BUFFER_SIZE)
    {
        rbuf.resize(READ_BUFFER_SIZE);
    }
    // 每轮重新指向接收区起点，上一轮有效字节已经另存。
    read_iov = { .iov_base = rbuf.data(), .iov_len = READ_BUFFER_SIZE };
#ifdef WITH_OPENSSL
    // 明文连接直接从套接字取得应用报文字节。
    if (!ssl)
#endif
    {
        // 让 recvmsg 将本轮输入写入单段临时缓冲。
        read_msg.msg_iov = &read_iov;
        read_msg.msg_iovlen = 1;
        // 返回正值为实际读取字节数，零表示对端已结束发送。
        res = recvmsg(peer_fd, &read_msg, 0);
        // 保存负错误号，后面统一判断是否可以继续等待。
        if (res < 0)
            res = -errno;
    }
#ifdef WITH_OPENSSL
    else
    {
        // 若读事件完成了握手，先恢复被握手暂停的请求发送。
        if (!do_ssl_handshake(true))
            goto out;
        // 将解密后的数据写入同一接收区，res 保存明文字节数。
        int ok = SSL_read_ex(ssl_cli, read_iov.iov_base, read_iov.iov_len, (size_t*)&res);
        // TLS 未交付数据时先判断仍需等待、正常关闭或发生错误。
        if (!ok)
        {
            res = SSL_get_error(ssl_cli, ok);
            // 等待更多密文与非阻塞套接字暂时无数据共用同一处理分支。
            if (res == SSL_ERROR_WANT_READ)
                res = -EAGAIN;
            // 保留系统调用错误号供统一读取错误路径使用。
            else if (res == SSL_ERROR_SYSCALL)
                res = -errno;
            // TLS 的正常关闭通知按读到文件尾处理。
            else if (res == SSL_ERROR_ZERO_RETURN)
                res = 0;
            else
            {
                // 其他 TLS 错误在专用路径中完成终止通知。
                on_ssl_error(res);
                goto out;
            }
        }
    }
#endif
    // 暂无数据和信号中断都没有交付字节，是否结束取决于读取来源。
    if (res == -EAGAIN || res == -EINTR)
    {
        // 到期补读需要确认套接字确实没有可取的数据。
        if (check_timeout)
        {
            // 补读被信号打断时立即再读，不能据此判定超时。
            if (res == -EINTR)
                goto again;
            else
            {
                // Timeout happened and there is no data to read
                // 补读返回 EAGAIN，关闭传输并将请求标记为等待超时。
                close_connection();
                parsed = { .error = "HTTP request timed out", .status_code = ETIMEDOUT };
                // 交付终止通知，使外层到期检查无需再为本请求续期。
                run_cb_and_clear();
            }
        }
        else
        {
            // 普通读取没有进展时清除可读标志，交还事件循环等待新通知。
            epoll_events = epoll_events & ~EPOLLIN;
        }
    }
    // 排除可重试结果后，零为输入结束，负值为读取失败。
    else if (res <= 0)
    {
        // < 0 means error, 0 means EOF
        // 本轮输入已经终止，不再根据旧的可读标志重复读取。
        epoll_events = epoll_events & ~EPOLLIN;
        // 普通响应头已解析时将已收字节交为正文，这里没有再核对目标长度。
        if (state == HTTP_CO_HEADERS_RECEIVED)
            std::swap(parsed.body, response);
        // 真正的读取错误会用错误消息覆盖此前收集的部分结果。
        if (res < 0)
            parsed = { .error = std::string("recvmsg: ")+strerror(-res), .status_code = (int)-res };
        // 服务端收到正常文件尾时也需要通知业务方清理对端状态。
        else if (state == HTTP_CO_SERVER || state == HTTP_CO_REQ_HDR_RECEIVED || state == HTTP_CO_REQUEST_RECEIVED)
            parsed = { .error = "client has disconnected normally" };
        // 先关闭传输，再将最后的消息交给当前回调。
        close_connection();
        run_cb_and_clear();
    }
    else
    {
        // 只追加本轮实际读到的字节，保留前次未解析完的报文。
        response += std::string((char*)rbuf.data(), res);
        // 立即检查是否已收齐头部、正文、数据块或一个完整帧。
        handle_read();
    }
out:
    stackout();
}

#ifdef WITH_OPENSSL
// 将不能继续的 TLS 读写结果转换为上层可识别的终止消息。
void http_co_t::on_ssl_error(int res)
{
    // 先撤销当前连接的事件和会话，避免错误回调重入旧传输。
    close_connection();
    // 此错误出口收到正常关闭码时单独说明对端已关闭 TLS。
    if (res == SSL_ERROR_ZERO_RETURN)
    {
        // Client closed the connection
        parsed = { .error = "peer closed the SSL connection" };
    }
    else
        // 其他错误携带 OpenSSL 错误文本和本地 I/O 错误号。
        parsed = { .error = std::string("SSL error: ")+ERR_error_string(ERR_get_error(), NULL), .status_code = EIO };
    // 统一结束本次调用并检查是否有排队请求。
    run_cb_and_clear();
}

// 在实际读写前推进 TLS 握手，读侧完成时可恢复待发请求。
bool http_co_t::do_ssl_handshake(bool init_send)
{
    // 已经完成握手的连接可直接进入应用数据读写。
    if (SSL_is_init_finished(ssl_cli))
        return true;
    int r;
    // 尝试握手，成功、等待对端输入或失败时结束本次推进。
    while (1)
    {
        // 让 OpenSSL 通过绑定的非阻塞 BIO 交换握手数据。
        r = SSL_do_handshake(ssl_cli);
        // 正返回值表示握手完成，可以收发应用报文。
        if (r > 0)
        {
            // OK
            // 由读事件完成握手时，先发送此前尚未写出的请求。
            if (init_send)
                submit_send();
            return true;
        }
        // 根据握手返回值取得具体的 TLS 等待或失败原因。
        r = SSL_get_error(ssl_cli, r);
        // 只对等待输入的结果保留会话，后续读事件可再次推进。
        if (r == SSL_ERROR_WANT_READ)
        {
            break;
        }
        else
        {
            // 其余握手结果进入失败路径，保存 OpenSSL 错误并报告 EIO。
            int errcode = ERR_get_error();
            parsed = { .error = ERR_error_string(errcode, NULL), .status_code = EIO };
            // 关闭未完成握手的连接并终止当前请求。
            close_connection();
            run_cb_and_clear();
            // 阻止调用方继续使用已经释放的会话读写。
            return false;
        }
    }
    // 等待输入时也返回假，本轮读写暂停但保留连接。
    return false;
}
#endif

// 从累计输入中识别消息边界，按协议阶段决定何时向业务回调交付。
bool http_co_t::handle_read()
{
    // 解析可能同步触发应答、下一次请求或销毁，先保护当前对象。
    stackin();
    // 服务端上个请求仍待应答时只积累输入，写完应答再解析。
    if (state == HTTP_CO_REQUEST_RECEIVED)
    {
    }
    // 客户端写完请求后，首先需要确认响应头边界。
    else if (state == HTTP_CO_REQUEST_SENT)
    {
        // 双换行尚未到齐时保留所有字节，等待下一次读取。
        int pos = response.find("\r\n\r\n");
        if (pos >= 0)
        {
            // 先进入已收头阶段，再根据状态码和头部选择具体协议。
            state = HTTP_CO_HEADERS_RECEIVED;
            // 以响应格式解析首行并移除头部，同批到达的正文留在缓冲中。
            parse_http_headers(response, &parsed, false);
            // 仅当状态为 101、存在接受头且两个升级字段完全匹配时切换为帧协议。
            if (parsed.status_code == 101 &&
                parsed.headers.find("sec-websocket-accept") != parsed.headers.end() &&
                parsed.headers["upgrade"] == "websocket" &&
                parsed.headers["connection"] == "upgrade")
            {
                // 升级成功后不再用建连期限限制长期订阅。
                if (timeout_id >= 0)
                {
                    // Timeout is cleared when the websocket is established
                    // 撤销握手定时器并清空其登记编号。
                    tfd->clear_timer(timeout_id);
                    timeout_id = -1;
                }
                // Don't care about validating the key
                // 后续输入按帧解析，当前握手报文可以从发送区移除。
                state = HTTP_CO_WEBSOCKET;
                // 将等待升级的订阅帧整体移入发送区，清空暂存并从头写出。
                request = ws_outbox;
                ws_outbox = "";
                sent = 0;
                // 立即尝试发送订阅，不必等待第一条服务端消息。
                submit_send();
            }
            // 非升级响应若声明分块编码，正文边界由各块长度决定。
            else if (parsed.headers["transfer-encoding"] == "chunked")
            {
                // 切换后本轮剩余输入即可继续解析首个数据块。
                state = HTTP_CO_CHUNKED;
                // 仅流式分块在收头时主动取消已有期限，普通分块继续等待结束块。
                if (want_streaming && timeout_id >= 0)
                {
                    // A streaming response is not bounded by the request timeout
                    // 撤销已登记的请求定时器，使后续流式消息可持续到达。
                    tfd->clear_timer(timeout_id);
                    timeout_id = -1;
                }
            }
            // 没有声明关闭定界且未使用分块时，需要长度来判断正文何时结束。
            else if (parsed.headers["connection"] != "close")
            {
                // 将 Content-Length 解析为正文目标字节数，缺失或解析失败会得到零。
                target_response_size = stoull_full(parsed.headers["content-length"]);
                // 此处也拒绝显式零长度，不能把零当作已经收齐的普通响应。
                if (!target_response_size)
                {
                    // Sorry, unsupported response
                    // 无法按本分支确定边界，关闭连接并用 EINVAL 报告不支持的响应。
                    close_connection();
                    parsed = { .error = "Response has neither Connection: close, nor Transfer-Encoding: chunked nor Content-Length headers", .status_code = EINVAL };
                    // 通知调用者后立即退出，避免再把残留输入当成正文。
                    run_cb_and_clear();
                    stackout();
                    return false;
                }
            }
            else
            {
                // 对端声明关闭时禁止复用，此分支没有另行设置正文目标长度。
                keepalive = false;
            }
        }
    }
    // 服务端从等待新请求的状态开始识别请求头。
    else if (state == HTTP_CO_SERVER)
    {
        // 只有头部终止空行到齐后才向下解析请求。
        int pos = response.find("\r\n\r\n");
        if (pos >= 0)
        {
            // 若已有等待头部的定时器，收齐后撤销并清空编号。
            if (timeout_id >= 0)
            {
                // Timeout is cleared when headers are received
                tfd->clear_timer(timeout_id);
                timeout_id = -1;
            }
            // Start of a new request: drop headers/body left over from the previous one
            // 复用连接上开始新消息，避免继承上一请求的头和正文。
            parsed = {};
            // 先记录已收请求头，再从缓冲中取出请求行和全部字段。
            state = HTTP_CO_REQ_HDR_RECEIVED;
            parse_http_headers(response, &parsed, true);
            // 加密请求另从当前 TLS 会话取得对端身份信息。
            if (ssl)
            {
                // 借用会话持有的对端证书，将通用名写入本次消息。
                auto x509 = SSL_get0_peer_certificate(ssl_cli);
                parsed.tls_cn = openssl_get_cn(x509);
                // 存在多个信任来源时才按签发证书区分请求身份。
                if (ctx->ssl_ca_certs.size() > 1)
                {
                    int ca_idx = 0;
                    // 先取签发者名称摘要，缩小需要验证签名的候选范围。
                    auto hash = X509_issuer_name_hash(x509);
                    // 按 CA 加载顺序逐张尝试，首个通过验证的下标即为结果。
                    for (X509 *ca: ctx->ssl_ca_certs)
                    {
                        // 签发者名称匹配后还要用候选 CA 公钥验证对端证书签名。
                        if (hash == X509_subject_name_hash(ca) &&
                            X509_verify(x509, X509_get0_pubkey(ca)) > 0)
                        {
                            break;
                        }
                        // 当前候选未通过，推进到下一张证书的下标。
                        ca_idx++;
                    }
                    // 若没有匹配项，此时下标已经等于 CA 列表长度。
                    parsed.tls_ca_idx = ca_idx;
                }
            }
            // 服务端只在请求明确给出 keep-alive 时保留应答后的连接。
            auto conn_it = parsed.headers.find("connection");
            keepalive = (conn_it != parsed.headers.end() && conn_it->second == "keep-alive");
            // 检查请求是否带传输编码，服务端这里只接受按长度读取的正文。
            auto enc_it = parsed.headers.find("transfer-encoding");
            // 只要存在该字段就拒绝请求，此处未按字段值进一步区分。
            if (enc_it != parsed.headers.end())
            {
                // Sorry, unsupported request
                // 关闭无法继续定界的输入，向服务端回调报告不支持的请求。
                close_connection();
                parsed = { .error = "Chunked requests are not supported", .status_code = EINVAL };
                // 终止通知后停止解析，避免误交付尚未解码的正文。
                run_cb_and_clear();
                stackout();
                return false;
            }
            // 从请求头取正文长度，缺失时传入空串并得到零。
            auto len_it = parsed.headers.find("content-length");
            target_response_size = stoull_full(len_it != parsed.headers.end() ? len_it->second : "");
            // 服务端把零目标长度视作无正文请求，可立即交付。
            if (!target_response_size)
            {
                // 先切到允许应答的状态，使业务回调能够同步调用 http_reply。
                state = HTTP_CO_REQUEST_RECEIVED;
                // 交出请求并保留回调，以便长连接继续接收后续请求。
                response_callback(&parsed);
            }
        }
    }
    // 收头后继续检查同批输入，客户端和服务端都以达到正目标长度为完成条件。
    if ((state == HTTP_CO_HEADERS_RECEIVED || state == HTTP_CO_REQ_HDR_RECEIVED) &&
        target_response_size > 0 && response.size() >= target_response_size)
    {
        // 将整个接收缓冲交换给正文，此处没有按目标长度切分多余字节。
        std::swap(parsed.body, response);
        // 服务端收齐的是请求正文，下一步由业务方决定应答内容。
        if (state == HTTP_CO_REQ_HDR_RECEIVED)
        {
            // 交付前切换到已收请求阶段，后续输入等待本次应答。
            state = HTTP_CO_REQUEST_RECEIVED;
            // 调用服务端请求回调，保持连接以便发送应答。
            response_callback(&parsed);
        }
        else
        {
            // 客户端定长正文已经收齐，若仍在计时则取消本次期限。
            if (timeout_id >= 0)
            {
                tfd->clear_timer(timeout_id);
                timeout_id = -1;
            }
            // 调用方未要求复用时先关闭，否则先把连接标为空闲。
            if (!keepalive)
                close_connection();
            else
                state = HTTP_CO_KEEPALIVE;
            // 在连接状态确定后通知完成，回调可立即提交下一条请求。
            run_cb_and_clear();
        }
    }
    // 分块模式只在缓冲非空时尝试解析，可能一次取出多个完整块。
    else if (state == HTTP_CO_CHUNKED && response.size() > 0)
    {
        // prev 指向尚未消费的块长行，pos 用来寻找该行的结尾。
        int prev = 0, pos = 0;
        // 逐行寻找块长，若连长度行都未收齐则停止并保留剩余输入。
        while ((pos = response.find("\r\n", prev)) >= prev)
        {
            // 从块长行起点按十六进制取出本块的载荷字节数。
            uint64_t len = strtoull(response.c_str()+prev, NULL, 16);
            // 解析值为零就视作结束块，这里没有另行核验长度文本。
            if (!len)
            {
                // Zero length chunk indicates EOF
                // 标记消息结束并停止遍历，当前零块没有计入已消费偏移。
                parsed.eof = true;
                break;
            }
            // 长度行之后必须还有完整载荷和两个结尾字节，半块留待下次读取。
            if (response.size() < pos+2+len+2)
            {
                break;
            }
            // 只拼接数据部分，去掉块长行及块尾分隔符。
            parsed.body += response.substr(pos+2, len);
            // 将下一轮起点移到本块尾部换行之后。
            prev = pos+2+len+2;
        }
        // 只有消费过完整的非零块时才裁去输入前缀。
        if (prev > 0)
        {
            // 保存尚未收齐的块或未消费的结束块，供后续处理。
            response = response.substr(prev);
        }
        // 流式交付优先于结束判断，即使本轮只有半块也会进入回调。
        if (want_streaming)
        {
            // Streaming response
            // 交付本轮完整块和当前 eof，见到零块也不会在此清回调或出队。
            response_callback(&parsed);
            // 回调返回后丢弃已交付正文，下一轮只累积新块。
            parsed.body = "";
        }
        // 普通分块响应跨轮保留正文，直到解析到零块才统一完成。
        else if (parsed.eof)
        {
            // Normal response
            // 收到结束块后撤销仍在等待的普通请求定时器。
            if (timeout_id >= 0)
            {
                tfd->clear_timer(timeout_id);
                timeout_id = -1;
            }
            // 依据本次复用策略关闭传输或切回空闲态。
            if (!keepalive)
                close_connection();
            else
                state = HTTP_CO_KEEPALIVE;
            // 一次交付合并后的全部正文，然后尝试处理队首请求。
            run_cb_and_clear();
        }
    }
    // 已升级连接按帧解释剩余字节，包括随升级响应一起到达的首帧。
    else if (state == HTTP_CO_WEBSOCKET && response.size() > 0)
    {
        // 每轮取走一个完整帧，最后的半帧仍留在接收缓冲。
        while (ws_parse_frame(response, parsed.ws_msg_type, parsed.body))
        {
            // 探活请求由连接内部应答，不交给订阅事件解析器。
            if (parsed.ws_msg_type == WS_PING)
            {
                // Reply with WS_PONG
                // 返回空载荷的 PONG 帧。
                post_message(WS_PONG, "");
            }
            else
                // 其余帧连同操作码交给持续注册的消息回调。
                response_callback(&parsed);
            // 清空当前帧载荷，防止下一帧追加到旧消息。
            parsed.body = "";
        }
    }
    stackout();
    // 正常解析或仍需等待更多字节都返回真，完整性由状态和回调体现。
    return true;
}

// 当前调用结束后取一个等待项，重新通过连接调度判断如何发送。
void http_co_t::next_request()
{
    // 没有等待项时保留当前空闲或关闭状态。
    if (keepalive_queue.size() > 0)
    {
        // 先移出队首的报文和回调，避免删除队首后丢失调用参数。
        auto next = std::move(keepalive_queue[0]);
        // 发送可能同步完成并再次进入出队逻辑，因此先删除原队首。
        keepalive_queue.erase(keepalive_queue.begin());
        // 若上层回调已经占用连接，该请求会通过正常入口重新排队。
        send_request(next.host, next.request, next.options, next.cb);
    }
}

// 解析完整 HTTP 头部，首行按方向解释，空行之后的字节留给消息正文。
static void parse_http_headers(std::string & res, http_message_t *parsed, bool is_request)
{
    // 先定位首行边界，避免把状态行或请求行当成普通字段。
    int pos = res.find("\r\n");
    // 找到换行时连同两个分隔字节取出，否则取剩余全部文本。
    pos = pos < 0 ? res.length() : pos+2;
    std::string status_line = res.substr(0, pos);
    int http_version;
    char *status_text = NULL;
    // 客户端响应从 HTTP 版本后读取状态码和首个状态文本词。
    if (!is_request)
    {
        // 使用动态分配的字符串接收状态文本，后续由本函数释放。
        sscanf(status_line.c_str(), "HTTP/1.%d %d %ms", &http_version, &parsed->status_code, &status_text);
        // 只有成功取得状态文本时才复制并回收扫描缓冲。
        if (status_text)
        {
            parsed->status_line = status_text;
            // %ms = allocate a buffer
            free(status_text);
            status_text = NULL;
        }
    }
    else
    {
        // Should be GET/POST / HTTP/1.1
        // 服务端把含方法、路径和版本的原始首行留给业务方拆解。
        parsed->status_line = status_line;
    }
    // 从首行之后开始逐行读取头字段。
    int prev = pos;
    // 每次寻找一个完整字段行，遇到头部终止空行就停止。
    while ((pos = res.find("\r\n", prev)) >= prev)
    {
        // 行首就是换行符，表示全部头部已经消费完毕。
        if (pos == prev)
        {
            // 移去头部和空行，保留已随头部到达的正文或帧。
            res = res.substr(pos+2);
            break;
        }
        // 取出不含换行的字段行，以首个冒号分隔名称和值。
        std::string header = res.substr(prev, pos-prev);
        int p2 = header.find(":");
        // 没有冒号的行跳过，不写入消息的头字段表。
        if (p2 >= 0)
        {
            // 字段名统一转小写，让协议判断无需区分原始大小写。
            std::string key = strtolower(header.substr(0, p2));
            int p3 = p2+1;
            // 从冒号后跳过空格和制表符，定位字段值的首字节。
            while (p3 < header.length() && isblank(header[p3]))
                p3++;
            // 仅将连接、升级和传输编码的值转小写，同名字段覆盖前值。
            parsed->headers[key] = key == "connection" || key == "upgrade" || key == "transfer-encoding"
                ? strtolower(header.substr(p3)) : header.substr(p3);
        }
        // 跳过当前行的两个换行字节，再检查下一字段。
        prev = pos+2;
    }
}

// 生成单帧消息的头部，按载荷大小选择短长度或扩展长度编码。
static std::string ws_format_frame(int type, uint64_t size)
{
    // Always zero mask
    std::string res;
    int p = 0;
    // 为固定两字节、可选的两或八字节长度以及四字节掩码预留空间。
    res.resize(2 + (size >= 126 ? 2 : 0) + (size >= 65536 ? 6 : 0) + /*mask*/4);
    // 设置 FIN 位并写入操作码，发送方把本次消息放在一个完整帧中。
    res[p++] = 0x80 | type;
    // 少于 126 字节时直接用第二字节的低七位表示长度。
    if (size < 126)
        res[p++] = size | /*mask*/0x80;
    // 能放入十六位的较长载荷用 126 标记后续两字节长度。
    else if (size < 65536)
    {
        res[p++] = (char)(126 | /*mask*/0x80);
        // 按网络字节序先写高字节，再写低字节。
        res[p++] = (size >> 8) & 0xFF;
        res[p++] = (size >> 0) & 0xFF;
    }
    else
    {
        // 更大载荷使用 127 标记，随后按高位在前写入八字节长度。
        res[p++] = (char)(127 | /*mask*/0x80);
        res[p++] = (size >> 56) & 0xFF;
        res[p++] = (size >> 48) & 0xFF;
        res[p++] = (size >> 40) & 0xFF;
        res[p++] = (size >> 32) & 0xFF;
        res[p++] = (size >> 24) & 0xFF;
        res[p++] = (size >> 16) & 0xFF;
        res[p++] = (size >>  8) & 0xFF;
        res[p++] = (size >>  0) & 0xFF;
    }
    // 四字节掩码均为零，因此调用方可直接追加未经变换的载荷。
    res[p++] = 0;
    res[p++] = 0;
    res[p++] = 0;
    res[p++] = 0;
    // 返回值只包含帧头，消息本身由发送缓冲追加。
    return res;
}

// 从缓冲前端提取一个 WebSocket 帧，数据不足时保留输入等待续读。
static bool ws_parse_frame(std::string & buf, uint8_t & type, std::string & res)
{
    // 先按最短两字节帧头检查，后面再加扩展长度和掩码。
    uint64_t hdr = 2;
    // 固定头尚未到齐时无法读取操作码和长度标志。
    if (buf.size() < hdr)
    {
        return false;
    }
    // 去掉首字节的 FIN 位，此处不负责将延续帧合并为一条消息。
    type = (uint8_t)buf[0] & ~0x80;
    // 第二字节最高位表示载荷前是否有四字节掩码。
    bool mask = !!((uint8_t)buf[1] & 0x80);
    // 将可选掩码计入头部，确保后续载荷偏移指向数据起点。
    hdr += mask ? 4 : 0;
    // 低七位直接给出短载荷长度，或指示后续扩展长度的宽度。
    uint64_t len = ((uint8_t)buf[1] & ~0x80);
    // 标记 126 表示真实长度保存在接下来的两个字节中。
    if (len == 126)
    {
        hdr += 2;
        // 扩展长度和可能存在的掩码尚未到齐时不消费输入。
        if (buf.size() < hdr)
        {
            return false;
        }
        // 将高字节在前的十六位长度还原为载荷字节数。
        len = ((uint64_t)(uint8_t)buf[2] << 8) | ((uint64_t)(uint8_t)buf[3] << 0);
    }
    // 标记 127 表示需要读取八字节扩展长度。
    else if (len == 127)
    {
        hdr += 8;
        // 等待整个长帧头到齐，避免读取尚未接收的长度字节。
        if (buf.size() < hdr)
        {
            return false;
        }
        // 按网络字节序将八个无符号字节拼成载荷长度。
        len = ((uint64_t)(uint8_t)buf[2] << 56) |
            ((uint64_t)(uint8_t)buf[3] << 48) |
            ((uint64_t)(uint8_t)buf[4] << 40) |
            ((uint64_t)(uint8_t)buf[5] << 32) |
            ((uint64_t)(uint8_t)buf[6] << 24) |
            ((uint64_t)(uint8_t)buf[7] << 16) |
            ((uint64_t)(uint8_t)buf[8] << 8) |
            ((uint64_t)(uint8_t)buf[9] << 0);
    }
    // 头部完整但载荷尚未到齐时返回假，下一轮从原帧头重新解析。
    if (buf.size() < hdr+len)
    {
        return false;
    }
    // 只有带掩码的帧需要在提取载荷前还原数据。
    if (mask)
    {
        // 对每个载荷字节循环使用帧头末尾四个掩码字节进行异或。
        for (int i = 0; i < len; i++)
            buf[hdr+i] ^= buf[hdr-4+(i & 3)];
    }
    // 将完整载荷追加到当前消息，跳过头部及掩码。
    res += buf.substr(hdr, len);
    // 从接收缓冲移除本帧，保留紧随其后的完整帧或半帧。
    buf = buf.substr(hdr+len);
    // 返回真表示已提取一个帧，调用方可立即交付并尝试解析下一帧。
    return true;
}
