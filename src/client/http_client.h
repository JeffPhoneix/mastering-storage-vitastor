// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#pragma once
#include <string>
#include <vector>
#include <map>
#include <functional>
#include "json11/json11.hpp"

// 延续帧沿用前一数据帧的消息类型，本接口按帧交付。
#define WS_CONTINUATION 0
// etcd 的订阅和进度请求使用文本帧承载 JSON。
#define WS_TEXT 1
// 二进制帧的载荷按原始字节交给回调。
#define WS_BINARY 2
// 关闭帧也会交给消息回调，连接结束另由 eof 表示。
#define WS_CLOSE 8
// 收到探活帧时由连接内部发送应答。
#define WS_PING 9
// 探活应答使用独立操作码，接收时按普通帧交付。
#define WS_PONG 10

// HTTP 连接借用调用方的事件管理器监听套接字和定时器。
class timerfd_manager_t;

#pragma GCC visibility push(default)

// 每次提交请求时指定等待期限、响应交付方式和连接策略。
struct http_options_t
{
    // 客户端超时以毫秒计，零取默认五秒，负值不启动请求定时器。
    int timeout;
    // 原始 HTTP 请求为真时按接收进度交付分块响应，回调可能收到空正文。
    bool want_streaming;
    // 为真时允许完成普通响应后保留连接供下一次请求使用。
    bool keepalive;
    // 原始请求和升级连接据此选择 TLS，URL 封装从协议前缀取值。
    bool ssl;
};

// 同一调用方的多个连接可以共享解析通道和证书配置。
struct http_context_t;

// 消息由连接持有并复用，回调返回后仍需使用的内容应在回调内复制。
struct http_message_t
{
    // 本地连接、传输或解析失败的说明，判断结果时优先检查此字段。
    std::string error;

    // 标记终止通知或分块结束，错误收尾也可能置位。
    bool eof = false;
    // 正常响应保存 HTTP 状态码，部分本地错误在这里保存错误号。
    int status_code = 0;
    // 服务端保留请求首行，客户端只取状态码后的首个词。
    std::string status_line;
    // 用小写字段名查找头部，重复字段以最后一次赋值为准。
    std::map<std::string, std::string> headers;
    // 服务端解析 TLS 请求时从对端证书提取的通用名。
    std::string tls_cn;
    // 多个 CA 时记录匹配下标，未执行查找为负一，遍历无匹配时等于证书数。
    int tls_ca_idx = -1;
    // WebSocket 回调据此区分文本、二进制和控制帧。
    uint8_t ws_msg_type = 0;
    // 普通请求交付完整正文，流式回调交付本轮累积的块或当前帧载荷。
    std::string body;

    // 仅在传输无错误、状态为 200 且正文可解析时返回 JSON，否则清空结果并给出原因。
    void parse_json_response(std::string & error, json11::Json & r) const;
};

// Opened websocket or keepalive HTTP connection
// 句柄保存当前连接、在途消息和等待串行发送的请求。
struct http_co_t;

// 创建共享上下文，按 verify_peer 配置对端验证，TLS 初始化失败时返回空指针并填写错误。
http_context_t* http_context_init(timerfd_manager_t *tfd, const std::string & ssl_cert, const std::string & ssl_key,
    const std::string & ssl_ca, bool verify_peer, std::string & error);
// 已配置初始 CA 时才允许追加信任证书，加载失败返回假。
bool http_context_add_ca(http_context_t *ctx, const std::string & add_ca);
// 返回上下文本地证书的通用名，供 etcd 客户端取得用户名。
std::string http_context_get_ssl_cn(http_context_t *ctx);
// 解析主机和数字端口，通过回调返回全部候选地址或错误说明。
void http_resolve(http_context_t *ctx, bool ssl, std::string host,
    std::function<void(const std::string & error, const std::vector<std::string> & addrs)> cb);
// 使用该上下文的连接应先结束，再释放共享解析和证书资源。
void http_context_destroy(http_context_t *ctx);
// 创建尚未连接的句柄，当前实现要求传入可用的非空上下文。
http_co_t* http_init(http_context_t *ctx = NULL);
// 按 addr 连接并用 hostname 构造 Host 头，升级后持续回调接收到的帧。
void open_websocket(http_co_t *handler, const std::string & addr, const std::string & hostname, const std::string & path,
    const http_options_t & options, std::function<void(http_message_t *msg)> on_message);
// 提交已含请求行、头部和正文的报文，普通连接忙时将请求连同回调排队。
void http_request(http_co_t *handler, const std::string & host, const std::string & request,
    const http_options_t & options, std::function<void(http_message_t *response)> response_callback);
// 从 URL 组装 GET，调用方提供的附加头应自行带行结束符。
void http_get(http_co_t *handler, const std::string & url, const std::string & headers,
    const http_options_t & options, std::function<void(http_message_t *response)> response_callback);
// 将 JSON 序列化为 POST 正文并填写字节长度，按普通响应方式回调。
void http_json_post(http_co_t *handler, const std::string & url, json11::Json body, const std::string & headers,
    const http_options_t & options, std::function<void(http_message_t *response)> response_callback);
// 提交一个带操作码的帧，升级尚未完成时可暂存在连接的发件缓冲。
void http_post_message(http_co_t *handler, uint8_t type, const std::string & msg);
// 接管已接受的套接字，读齐请求后调用业务回调，断开时也通过该回调通知。
void http_serve(http_co_t *handler, int peer_fd, const http_options_t & options,
    std::function<void(http_message_t *msg)> request_callback);
// 收到完整请求后提交调用方组装的 HTTP 应答。
void http_reply(http_co_t *handler, const std::string & reply);
// 关闭当前传输并保留句柄，此调用本身不触发完成回调。
void http_close(http_co_t *co);
// 请求销毁句柄，若仍在受保护的回调栈内则推迟到最外层退出。
void http_destroy(http_co_t *co);

#pragma GCC visibility pop
