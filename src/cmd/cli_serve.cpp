// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include <signal.h>
#include <sys/socket.h>
#include <netinet/tcp.h>
#include <stdexcept>
#include "cli.h"
#include "cluster_client.h"
#include "epoll_manager.h"
#include "http_client.h"
#include "str_util.h"
#include "json_util.h"
#include "addr_util.h"
#include "openapi.json.h"

// 保存一条 HTTP 连接及其当前命令，让断连通知和命令完成回调能找到同一份状态。
struct cli_serve_conn_t
{
    // 记录 accept 返回的对端描述符，实际收发和关闭由 HTTP 处理器负责。
    int peer_fd = 0;
    // 保留对端地址，后续请求可沿用建立连接时取得的来源信息。
    std::string peer_addr;
    // 每条连接单独维护 HTTP 解析、发送进度和事件回调。
    http_co_t *co = NULL;
    // 当前请求独享的命令工具，非空时断连路径会暂缓释放连接。
    cli_tool_t *p = NULL;
    // 保存本次请求的错误码、说明文本和可选 JSON 数据，供组装响应时读取。
    cli_result_t result;
    // 仅当本次请求明确要求保持连接时才在响应中声明复用。
    bool keepalive = false;
    // 命令尚未收尾时收到关闭通知，完成回调据此跳过发送。
    bool closed = false;
    // 记录请求交给命令层时的实时时钟秒数和纳秒部分，供计算响应耗时。
    timespec request_time;
    // 请求方法决定参数取自查询串还是 JSON 正文。
    std::string request_method;
    // 保留带查询串的请求目标，分派时再拆出路由键。
    std::string request_path;
    // 接管 HTTP 消息中的正文，供 POST 参数解析使用。
    std::string request_body;
    // 文本结果可指定媒体类型，空串表示使用默认的 UTF-8 纯文本。
    std::string response_type;
    // 命令动作每轮返回是否完成，空回调表示无需再驱动命令。
    std::function<bool(cli_result_t &)> action_cb;
};

// 把 HTTP 路径对应的命令名、方法限制和普通用户准入条件放在一起。
struct cli_serve_path_t
{
    // 作为 command 数组的唯一元素交给 CLI 分派器。
    std::string cmd;
    // 为真时除 POST 外还可用 GET 调用该路径。
    bool allow_get;
    // 开启权限检查后，为真才允许非管理员进入该命令的资源权限检查。
    bool allow_client;
};

// Serve vitastor-cli commands over HTTP in JSON format
// 由外层 serve 命令持续驱动，统一管理监听入口、共享 HTTP 上下文和各连接的请求。
struct cli_serve_t
{
    // 用去掉首尾斜杠的路径查找允许转发的命令，两个布尔值依次控制 GET 和普通用户访问。
    std::map<std::string, cli_serve_path_t> cmd_paths = {
        // 数据操作仅向管理员开放，其中只有数据描述允许通过 GET 查询。
        {"data/delete",   {"rm-data",     false, false}},
        {"data/describe", {"describe",    true,  false}},
        {"data/fix",      {"fix",         false, false}},
        {"data/merge",    {"merge-data",  false, false}},
        // 镜像命令允许普通用户进入，具体镜像或池的权限由相应命令再判断。
        {"image/create",  {"create",      false, true}},
        {"image/delete",  {"rm",          false, true}},
        {"image/flatten", {"flatten",     false, true}},
        {"image/list",    {"ls",          true,  true}},
        {"image/modify",  {"modify",      false, true}},
        // OSD 管理要求管理员权限，只有列表接受 GET。
        {"osd/alloc",     {"alloc-osd",   false, false}},
        {"osd/delete",    {"rm-osd",      false, false}},
        {"osd/list",      {"ls-osd",      true,  false}},
        {"osd/modify",    {"modify-osd",  false, false}},
        // PG 列表允许 GET，但启用权限检查后仍要求管理员身份。
        {"pg/list",       {"ls-pgs",      true,  false}},
        // 池的创建、删除和修改只接受 POST，列表另开放 GET。
        {"pool/create",   {"create-pool", false, false}},
        {"pool/delete",   {"rm-pool",     false, false}},
        {"pool/list",     {"pools",       true,  false}},
        {"pool/modify",   {"modify-pool", false, false}},
        // 用户管理的三个入口都要求 POST，包括用户列表查询。
        {"user/delete",   {"remove-user", false, false}},
        {"user/list",     {"ls-user",     false, false}},
        {"user/modify",   {"modify-user", false, false}},
        // 集群状态可由 GET 查询，普通用户不能通过权限检查进入该命令。
        {"status",        {"status",      true,  false}},
    };

    // 借用启动 serve 的工具对象，从中取得共享客户端和事件循环。
    cli_tool_t *parent = NULL;
    // 保存启动命令传来的监听配置，等集群客户端就绪后再初始化服务。
    json11::Json options;
    // 只交回整个 serve 动作的结果，各 HTTP 请求另有自己的结果。
    cli_result_t result;

    // 默认不记录请求和响应正文，本文件没有开启该开关的赋值。
    bool log_body = false;
    // 为真时从等待服务转入关闭连接流程，本文件内未见置位入口。
    bool stop = false;
    // 每个地址单独建立监听套接字，共用下方端口和队列长度。
    std::vector<std::string> bind_addresses;
    // 监听端口号为零时采用服务默认端口 8080。
    int port = 0;
    // 传给 listen 的待接收连接队列长度，零值按 128 个连接处理。
    int listen_backlog = 0;
    // 决定新接入的套接字是否由 HTTP 层按 TLS 连接处理。
    bool ssl = false;
    // 从集群客户端配置读取，决定是否根据证书身份限制命令访问。
    bool use_perms = false;
    // 保存已注册接收事件的监听描述符，和每条连接的对端描述符分开。
    std::vector<int> listen_fds;
    // 所有连接共用的 HTTP 上下文，持有事件管理器引用及 TLS 配置。
    http_context_t *http_ctx = NULL;
    // 跟踪尚未释放的连接，包括已断开但仍等待命令完成的连接。
    std::set<cli_serve_conn_t*> connections;

    // 0 表示首次启动，1 等待停服，2 等待连接清空，100 表示服务结束。
    int state = 0;

    // 供外层动作判断能否取走服务结果并释放服务对象。
    bool is_done()
    {
        // 启动失败和正常收尾都以 100 通知调用方结束等待。
        return state == 100;
    }

    // 首轮建立监听，后续轮次从上次等待的位置继续检查服务状态。
    void loop()
    {
        // 服务已启动时直接检查停服标志，避免重复绑定端口。
        if (state == 1)
            goto resume_1;
        // 已发起关闭时只复查连接集合，避免反复关闭同一批连接。
        else if (state == 2)
            goto resume_2;
        // 终态保留既有结果，不再初始化任何资源。
        else if (state == 100)
            return;
        // 仅字符串配置会进入多地址解析，空字符串也走这一分支。
        if (options["bind_address"].is_string())
            // 按空格分隔并丢弃空项，纯空白不会产生监听地址。
            bind_addresses = explode(" ", options["bind_address"].string_value(), true);
        else
            // 未给字符串地址时仅监听本机 IPv4 回环地址。
            bind_addresses.push_back("127.0.0.1");
        // 先把配置的端口号存入监听调用使用的整数变量。
        port = options["port"].uint64_value();
        // 零值选用固定端口 8080，不交给内核动态分配。
        if (!port)
            port = 8080;
        // 转入 int 后端口若为负数或超过 65535，就不能启动监听。
        else if (port < 0 || port > 65535)
        {
            // 将端口配置错误交给外层 serve 命令报告。
            result = (cli_result_t){ .err = EINVAL, .text = "HTTP port can't be larger than 65536" };
            // 立即结束服务动作，跳过 HTTP 上下文和套接字创建。
            state = 100;
            return;
        }
        // 从启动参数读取每个监听套接字的待接收连接队列长度。
        listen_backlog = options["listen_backlog"].uint64_value();
        // 未提供有效的非零长度时采用 128 个连接的默认值。
        if (!listen_backlog)
            listen_backlog = 128;
        // 权限开关取自共享客户端配置，单个请求不能在参数中切换它。
        use_perms = json_is_true(parent->cli->config["use_perms"]);
        {
            // 读取 API 服务端证书，缺项用空串参与 HTTPS 配置判断。
            std::string api_cert = (parent->cli->config.find("api_cert") != parent->cli->config.end()
                ? parent->cli->config["api_cert"].string_value() : "");
            // 服务端私钥需与证书一起交给 TLS 上下文。
            std::string api_pkey = (parent->cli->config.find("api_pkey") != parent->cli->config.end()
                ? parent->cli->config["api_pkey"].string_value() : "");
            // 客户端 CA 非空时开启对端验证，并作为首个受信 CA。
            std::string client_ca = (parent->cli->config.find("client_ca") != parent->cli->config.end()
                ? parent->cli->config["client_ca"].string_value() : "");
            // 管理员 CA 只有和客户端 CA 同时配置时才会追加到验证列表。
            std::string admin_ca = (parent->cli->config.find("admin_ca") != parent->cli->config.end()
                ? parent->cli->config["admin_ca"].string_value() : "");
            // 任一 TLS 配置非空就进入 HTTPS 初始化，只有全部为空时才走普通 HTTP。
            if (api_cert != "" || api_pkey != "" || client_ca != "" || admin_ca != "")
            {
                // 后续接收的每条连接都沿用这一 TLS 模式。
                ssl = true;
                // 即使只配置了 CA，也必须同时提供服务证书和私钥。
                if (api_cert == "" || api_pkey == "")
                {
                    // 缺少服务身份材料时报告参数错误，不能继续建立监听。
                    result = (cli_result_t){ .err = EINVAL, .text = "api_cert and api_pkey are required to serve HTTPS" };
                    // 让外层轮询在本轮取回启动失败结果。
                    state = 100;
                    return;
                }
                std::string error;
                // 复用事件管理器创建上下文，以客户端 CA 是否非空决定是否验证对端。
                http_ctx = http_context_init(parent->epmgr->tfd, api_cert, api_pkey, client_ca, client_ca != "", error);
                // 上下文初始化返回错误时直接终止，避免拿失败的上下文接收连接。
                if (error != "")
                {
                    // 保留 HTTP 层给出的初始化原因，随 EINVAL 交回启动方。
                    result = (cli_result_t){ .err = EINVAL, .text = error };
                    // 标记服务结束，不再尝试加载额外 CA。
                    state = 100;
                    return;
                }
                // 只有已配置首个客户端 CA 时才允许追加管理员 CA。
                if (client_ca != "" && admin_ca != "")
                {
                    // 把管理员 CA 排在客户端 CA 之后，供请求层按 CA 下标区分身份。
                    bool ok = http_context_add_ca(http_ctx, admin_ca);
                    // 追加失败时放弃本次启动，避免使用不完整的信任列表。
                    if (!ok)
                    {
                        // 此时初始化已成功，须先释放刚建立的共享上下文。
                        http_context_destroy(http_ctx);
                        // 明确指出失败项是管理员 CA，便于启动方区分证书配置错误。
                        result = (cli_result_t){ .err = EINVAL, .text = "Failed to load admin_ca" };
                        // 进入终态后不会再用到已销毁的上下文。
                        state = 100;
                        return;
                    }
                }
            }
            // 未配置任何 TLS 材料时仍需为普通 HTTP 连接创建共享上下文。
            else
            {
                std::string error;
                // 传入空证书、空密钥和空 CA，并关闭对端证书验证。
                http_ctx = http_context_init(parent->epmgr->tfd, "", "", "", false, error);
                // 普通 HTTP 上下文若初始化失败，也不能注册监听入口。
                if (error != "")
                {
                    // 将底层错误文本保存在服务结果中供调用者读取。
                    result = (cli_result_t){ .err = EINVAL, .text = error };
                    // 结束本次 serve 动作，跳过后续权限检查和绑定。
                    state = 100;
                    return;
                }
            }
            // 按证书身份授权要求配置客户端 CA，单独提供管理员 CA 也不满足条件。
            if (use_perms && client_ca == "")
            {
                // 权限前提不成立时返回配置错误，不开放管理接口。
                result = (cli_result_t){ .err = EINVAL, .text = "use_perms requires client_ca" };
                // 此处直接进入终态，未经过下方正常停服的上下文释放分支。
                state = 100;
                return;
            }
        }
        // 为每个解析出的地址分别建立监听，并把新连接交给同一个服务对象。
        for (auto & bind_address: bind_addresses)
        {
            // 一次完成建套接字、绑定和监听，地址无效或系统调用失败会抛出异常。
            int listen_fd = create_and_bind_socket(bind_address, port, listen_backlog, NULL);
            // 保留原有标志并开启非阻塞模式，让接收循环能在队列耗尽时退出。
            fcntl(listen_fd, F_SETFL, fcntl(listen_fd, F_GETFL, 0) | O_NONBLOCK);
            // 向共享事件管理器登记监听套接字的可读回调。
            parent->epmgr->set_fd_handler(listen_fd, false, [this](int fd, int events)
            {
                // 用本次就绪的描述符接收该地址上排队的连接。
                accept_connections(fd);
            });
            // 记下已经完成事件注册的监听描述符。
            listen_fds.push_back(listen_fd);
        }
    resume_1:
        // 未请求停服时把控制权交还事件循环，连接收发由各自的回调推进。
        if (!stop)
        {
            // 下轮从停服判断处恢复，保留现有监听和连接。
            state = 1;
            return;
        }
        // 收到停服请求后遍历仍登记在服务中的连接。
        for (auto conn: connections)
        {
            // 关闭底层套接字，连接记录仍需由相应收尾路径从集合移除。
            http_close(conn->co);
        }
    resume_2:
        // Wait for all connections to finish
        // 只要还有连接记录，就暂不销毁它们共用的 HTTP 上下文。
        if (connections.size() > 0)
        {
            // 下一轮从连接数量检查处继续等待。
            state = 2;
            return;
        }
        // 连接集合已经清空，此时才检查是否有共享上下文需要释放。
        if (http_ctx)
        {
            // 释放 HTTP 层持有的共享资源。
            http_context_destroy(http_ctx);
            // 清除已释放的上下文指针。
            http_ctx = NULL;
        }
        // 通知外层闭包服务收尾已走完，可以交回结果。
        state = 100;
    }

    // 一次监听就绪事件尽量接完当前排队的连接，为每个对端建立独立的 HTTP 处理器。
    void accept_connections(int listen_fd)
    {
        // 使用能容纳不同地址族的缓冲区接收对端地址。
        sockaddr_storage addr;
        // accept 以字节数读取缓冲区容量，并回写实际地址长度。
        socklen_t peer_addr_size = sizeof(addr);
        int peer_fd;
        // 每次成功取出一条连接，直到非阻塞 accept 暂无结果或发生错误。
        while ((peer_fd = accept(listen_fd, (sockaddr*)&addr, &peer_addr_size)) >= 0)
        {
            // 在下一次 accept 覆盖地址缓冲区之前保存当前对端的可读地址。
            auto peer_addr_str = addr_to_string(addr);
            // 此处要求已接受的描述符不同于连接结构中的初始零值。
            assert(peer_fd != 0);
            timespec ts;
            clock_gettime(CLOCK_REALTIME, &ts);
            printf("[%s.%03ju] New connection %d from %s\n", format_datetime(ts.tv_sec).c_str(), (uint64_t)ts.tv_nsec/1000000,
                peer_fd, peer_addr_str.c_str());
            // 将对端套接字也设为非阻塞，单个慢连接不能占住共享事件循环等待收发。
            fcntl(peer_fd, F_SETFL, fcntl(peer_fd, F_GETFL, 0) | O_NONBLOCK);
            int one = 1;
            // 禁用 Nagle 算法，减少小块管理响应等待合并发送的机会。
            setsockopt(peer_fd, SOL_TCP, TCP_NODELAY, &one, sizeof(one));
            // 单独分配连接记录，让后续请求和命令完成回调都能引用它。
            cli_serve_conn_t *conn = new cli_serve_conn_t;
            // 将本次接收的描述符及来源地址留在连接记录中。
            conn->peer_fd = peer_fd;
            conn->peer_addr = peer_addr_str;
            // 在共享上下文上创建该连接独有的 HTTP 收发状态。
            conn->co = http_init(http_ctx);
            // 按服务的 TLS 模式接管套接字，登记接收完整请求或关闭通知时的回调。
            http_serve(conn->co, peer_fd, (http_options_t){ .ssl = ssl }, [this, conn](http_message_t *msg)
            {
                // 将消息与建立连接时捕获的记录一起交给请求分派器。
                process_request(conn, msg);
            });
            // 连接登记后，停服检查会一直计入它，直到关闭路径将其移除。
            connections.insert(conn);
            // Try to accept next connection
            // 恢复完整缓冲区容量，下一条连接的地址长度可能不同。
            peer_addr_size = sizeof(addr);
        }
        // EAGAIN 表示本轮接收队列已空，后续连接由新的就绪事件触发。
        if (peer_fd == -1 && errno != EAGAIN)
        {
            // 其他接收错误携带系统原因向调用栈抛出，本轮不在这里重试。
            throw std::runtime_error(std::string("accept: ") + strerror(errno));
        }
    }

    // 将命令错误码映射到 HTTP 状态码，调用方提供文本指针时同时填写状态短语。
    int map_to_http(int err, std::string *text)
    {
        int code = 0;
        // 请求格式或命令参数无效时返回 400。
        if (err == EINVAL)
        {
            code = 400;
            // 状态短语是可选输出，以下各分支也允许调用方只取状态码。
            if (text)
                *text = "Bad Request";
        }
        // 路由或下游资源权限检查拒绝访问时返回 403。
        else if (err == EACCES)
        {
            code = 403;
            if (text)
                *text = "Forbidden";
        }
        // 未匹配到支持的命令时把请求路径报告为 404。
        else if (err == EOPNOTSUPP)
        {
            code = 404;
            if (text)
                *text = "Not Found";
        }
        // 方法不受支持或该路径不接受 GET 时返回 405。
        else if (err == ENOSYS)
        {
            code = 405;
            if (text)
                *text = "Method Not Allowed";
        }
        // 命令以 EAGAIN 报告更新冲突时返回 409，由调用者决定是否重新发起请求。
        else if (err == EAGAIN)
        {
            code = 409;
            if (text)
                *text = "Update Conflict";
        }
        // 目标非空、已存在、不存在或正忙都表示操作前提不满足，统一返回 412。
        else if (err == ENOTEMPTY || err == EEXIST || err == ENOENT || err == EBUSY)
        {
            code = 412;
            if (text)
                *text = "Precondition Failed";
        }
        // 所有未单独映射的错误都落到 500，范围不限于旁注中的两个错误码。
        else /*if (err == EIO || err == EBADF)*/
        {
            code = 500;
            if (text)
                *text = "Internal Server Error";
        }
        // 将映射结果交给响应构造函数生成 HTTP 状态行。
        return code;
    }

    // 将当前请求的命令结果编码成完整 HTTP 响应，实际发送由调用者发起。
    std::string cli_http_response(cli_serve_conn_t *conn)
    {
        timespec now;
        clock_gettime(CLOCK_REALTIME, &now);
        // 命令未报告错误时默认应答 200。
        int code = 200;
        std::string response;
        // 状态码只取决于错误码，正文是否含 JSON 另行判断。
        if (conn->result.err)
        {
            std::string status_line;
            // 同时取得 HTTP 错误码和状态短语，命令给出的详细原因仍保留在结果中。
            code = map_to_http(conn->result.err, &status_line);
            response = "HTTP/1.1 "+std::to_string(code)+" "+status_line+"\r\n";
        }
        else
        {
            // 成功结果统一使用 HTTP 200，即使命令没有返回正文。
            response = "HTTP/1.1 200 OK\r\n";
        }
        // 将本次请求是否要求复用连接写入响应头。
        response += (conn->keepalive
            ? "Connection: keep-alive\r\n"
            : "Connection: close\r\n");
        std::string body;
        // 只要 data 非 null 就优先返回结构化结果，即使同时存在说明文本。
        if (!conn->result.data.is_null())
        {
            // 明确告知调用者正文采用 JSON 编码。
            response += "Content-Type: application/json\r\n";
            // 先序列化为实际发送的字节串，随后才能计算准确的正文长度。
            body = conn->result.data.dump();
        }
        else
        {
            // 直接放在 text 中的预编码内容可以指定自己的媒体类型。
            if (!conn->response_type.empty())
                response += "Content-Type: "+conn->response_type+"\r\n";
            else
                // 没有特殊类型时按 UTF-8 纯文本返回命令说明或错误原因。
                response += "Content-Type: text/plain; charset=utf-8\r\n";
            // 文本结果直接作为正文，避免给已编码的内容再套一层 JSON 字符串。
            body = conn->result.text;
        }
        // Content-Length 只统计正文的字节数，空行用于分隔响应头和正文。
        response += "Content-Length: "+std::to_string(body.size())+"\r\n\r\n";
        // 拼入刚才计量的同一份正文，供 HTTP 层按发送进度写出。
        response += body;
        if (conn->request_method.find("\n") != std::string::npos)
            conn->request_method = str_replace(conn->request_method, "\n", "%0a");
        if (conn->request_method.find(" ") != std::string::npos)
            conn->request_method = str_replace(conn->request_method, " ", "%20");
        if (conn->request_path.find("\n") != std::string::npos)
            conn->request_path = str_replace(conn->request_path, "\n", "%0a");
        if (conn->request_path.find(" ") != std::string::npos)
            conn->request_path = str_replace(conn->request_path, " ", "%20");
        uint64_t response_time = (now.tv_sec-conn->request_time.tv_sec)*1000 + (now.tv_nsec-conn->request_time.tv_nsec)/1000000;
        printf("[%s.%03ju] %s %s %s %d %.03f sec\n",
            format_datetime(now.tv_sec).c_str(), (uint64_t)now.tv_nsec/1000000,
            conn->peer_addr.c_str(), conn->request_method.c_str(), conn->request_path.c_str(), code,
            response_time/1000.0);
        if (log_body)
        {
            if (conn->request_body.find("\n") != std::string::npos)
                conn->request_body = str_replace(conn->request_body, "\n", " ");
            if (conn->request_body.size())
                printf("  %s\n", conn->request_body.c_str());
            printf("  %s\n", body.c_str());
        }
        // 返回已组装的响应字符串，此时尚未由 http_reply 提交发送。
        return response;
    }

    // 接收 HTTP 层交付的请求或关闭通知，按路由启动 CLI 命令并安排应答与回收。
    void process_request(cli_serve_conn_t *conn, http_message_t *msg)
    {
        timespec ts;
        // 在进入分派器时取得实时时钟，正常请求以此作为耗时起点。
        clock_gettime(CLOCK_REALTIME, &ts);
        // HTTP 层也用非空错误通知连接关闭，包括非长连接响应发送完毕后的关闭。
        if (!msg->error.empty())
        {
            // connection is closed
            fprintf(stderr, "[%s.%03ju] Connection %d closed: %s\n", format_datetime(ts.tv_sec).c_str(),
                (uint64_t)ts.tv_nsec/1000000, conn->peer_fd, msg->error.c_str());
            // 请求工具仍存在时，回调可能还要访问连接记录，不能在此直接删除。
            if (conn->p)
                // 只记下断连事实，已启动的命令继续执行，完成时将跳过应答。
                conn->closed = true;
            // 没有请求工具占用连接时，可以在关闭通知中直接回收。
            else
            {
                // 先从服务登记表移除，停服检查不再等待该连接。
                connections.erase(conn);
                // 通知 HTTP 处理器结束，仍在其调用栈内时会延后实际删除。
                http_destroy(conn->co);
                // 释放上层保存的连接信息和本次请求结果。
                delete conn;
            }
            // 关闭通知没有新命令需要解析，也不再构造 HTTP 错误应答。
            return;
        }
        // 仅在请求头存在且值精确等于 keep-alive 时声明保持连接。
        conn->keepalive = msg->headers.find("connection") != msg->headers.end() &&
            msg->headers.at("connection") == "keep-alive";
        // 即便复用同一条连接，每个请求也重新分配命令工具，隔离用户和命令执行状态。
        conn->p = new cli_tool_t;
        // 暂用父级的在途操作上限，正式分派前还会按请求参数重新赋值。
        conn->p->iodepth = parent->iodepth;
        // 同样先继承并行访问的 OSD 数量，稍后由 parse_api_opts 重读。
        conn->p->parallel_osds = parent->parallel_osds;
        // 要求支持结构化输出的命令填充 JSON 结果。
        conn->p->json_output = true;
        // 命令动作注册到父级事件循环，不为每个请求另建循环。
        conn->p->ringloop = parent->ringloop;
        // 复用已有的描述符和定时器事件管理器。
        conn->p->epmgr = parent->epmgr;
        // 用同一个集群客户端访问集群状态和执行后续操作。
        conn->p->cli = parent->cli;
        // 标明动作由 HTTP 接口发起，供下游区分命令行调用。
        conn->p->is_command_line = false;
        // Parse request
        // 按空格拆分请求行并忽略空项，前两项分别用作方法和请求目标。
        auto req_line = explode(" ", msg->status_line, true);
        // 连方法都取不到时无法继续路由，直接走错误应答。
        if (req_line.empty())
        {
            // 用 EINVAL 表示请求行无效，响应层会将它映射为 400。
            conn->result = { .err = EINVAL, .text = "Invalid request line" };
            // 此处尚未设置本轮请求时间和路径，直接用现有连接状态构造并提交错误响应。
            http_reply(conn->co, cli_http_response(conn));
            // 没有命令动作需要等待，提交响应后立即释放本次请求工具。
            delete conn->p;
            // 清除请求占用标记，后续关闭通知可以直接回收连接。
            conn->p = NULL;
            return;
        }
        // 只有方法而没有目标时补一个占位路径，继续走一般方法和路由检查。
        if (req_line.size() < 2)
        {
            // Checked if req_line is empty, so size must be 1 now
            // 用短横线占据路径位置，避免把缺失目标当作根路径。
            req_line.push_back("-");
        }
        // 请求行已有可用字段，保存本轮进入分派器的时间。
        conn->request_time = ts;
        // 接管方法字段，后续按原字符串精确匹配 GET 或 POST。
        conn->request_method = std::move(req_line[0]);
        // 接管完整请求目标，保留查询参数供 GET 分派时解码。
        conn->request_path = std::move(req_line[1]);
        // 把正文移到连接记录中，使其不依赖 HTTP 消息对象后续的复用。
        conn->request_body = std::move(msg->body);
        // 清除上一轮可能指定的媒体类型，避免长连接上的响应互相影响。
        conn->response_type = "";
        // 只有启用权限检查才把 TLS 身份填入本次命令工具。
        if (use_perms)
        {
            // 用证书通用名查找用户，未命中时 get_user 也会返回带该名字的新对象。
            conn->p->user = parent->cli->st_cli->get_user(msg->tls_cn);
            // 按 HTTP 层给出的 CA 下标判定管理员，默认值 -1 和首个 CA 的下标 0 均不满足。
            conn->p->is_admin = msg->tls_ca_idx >= 1;
        }
        // Don't insert a new value
        // 只查找请求已有的媒体类型，供下面按方法校验。
        auto ctype_it = msg->headers.find("content-type");
        // 未提供 Content-Type 时按空串比较。
        std::string ctype = (ctype_it != msg->headers.end()) ? ctype_it->second : "";
        // 先检查整个管理接口支持的方法，再检查具体路径允许的方法。
        if (conn->request_method != "GET" && conn->request_method != "POST")
        {
            // 不受支持的方法以 ENOSYS 交给响应层返回 405。
            conn->result = { .err = ENOSYS, .text = "Unsupported request method "+conn->request_method };
        }
        // GET 要求类型为空，POST 要求精确等于 application/json，附加参数也会使比较失败。
        else if (ctype != (conn->request_method == "GET" ? "" : "application/json"))
        {
            // 方法与媒体类型不匹配时返回 400，不再解析路径或正文。
            conn->result = { .err = EINVAL, .text = "Unsupported Content-Type: "+ctype+" for "+conn->request_method+" requests" };
        }
        else
        {
            // 按问号拆分并跳过空项，首项用于路由，GET 至多读取下一项作为查询串。
            auto uri = explode("?", conn->request_path, true);
            // 拆分后没有可用项时无法取得路径，不能继续访问首项。
            if (uri.empty())
            {
                // 无效请求目标对应 400，与找不到已登记命令的 404 分开。
                conn->result = { .err = EINVAL, .text = "Invalid request path" };
            }
            else
            {
                // 去掉路径两端的斜杠，保留 image/create 这类路径内部的层次。
                uri[0] = trim(uri[0], "/");
                // 在固定路由表中查找命令及其方法和身份限制。
                auto cmd_it = cmd_paths.find(uri[0]);
                // 根路径直接生成接口目录，不进入后面的普通命令授权和执行分支。
                if (uri[0] == "")
                {
                    std::string text = "Supported APIs:\n\n- GET /openapi\n";
                    for (auto & pp: cmd_paths)
                    {
                        text += (pp.second.allow_get ? "- GET" : "- POST") + (" /" + pp.first) + "\n";
                    }
                    conn->result = { .text = text };
                }
                // 接口描述单独应答，启用权限时在此分支决定返回哪些路径。
                else if (uri[0] == "openapi")
                {
                    conn->response_type = "application/json";
                    conn->result = { .text = openapi_description };
                    // 未启用权限检查时保留完整描述，启用后才根据请求身份处理。
                    if (use_perms)
                    {
                        // Filter available paths by privileges
                        // 非管理员先进入路径筛选分支，不会再走后面的空用户判断。
                        if (!conn->p->is_admin)
                        {
                            std::string error;
                            // 取出描述对象以便替换路径集合，其他接口描述字段继续保留。
                            auto openapi = json11::Json::parse(openapi_description, error).object_items();
                            // 从空集合开始，只收集路由表明确允许普通用户访问的路径。
                            json11::Json::object paths;
                            // 逐条核对描述中的路径和实际转发规则。
                            for (auto & kv: openapi["paths"].object_items())
                            {
                                // 去掉描述路径开头的斜杠后再按路由键查找。
                                auto cmd_it = cmd_paths.find(kv.first.substr(1));
                                // 未登记的路径和仅管理员可用的路径均不加入普通用户的结果。
                                if (cmd_it != cmd_paths.end() && cmd_it->second.allow_client)
                                {
                                    // 保留获准路径的原始名称和对应操作定义。
                                    paths[kv.first] = kv.second;
                                }
                            }
                            // 用筛选结果整体替换原路径表，避免继续返回被排除的条目。
                            openapi["paths"] = paths;
                            conn->response_type = "application/json";
                            conn->result = { .text = json11::Json(openapi).dump() };
                        }
                        // 只有管理员分支才检查用户指针是否为空。
                        else if (!conn->p->user)
                        {
                            // 拒绝访问时撤销预设的 JSON 类型，改用普通错误文本。
                            conn->response_type = "";
                            // 用权限错误覆盖之前准备的完整接口描述。
                            conn->result = { .err = EACCES, .text = "Access denied" };
                        }
                    }
                }
                // 排除特殊入口后，普通路径必须在固定命令表中存在。
                else if (cmd_it == cmd_paths.end())
                {
                    // 未知路径返回 404，不能直接把路径字符串当成 CLI 命令执行。
                    conn->result = { .err = EOPNOTSUPP, .text = "unknown command: "+uri[0] };
                }
                // 仅在请求为 GET 时检查 allow_get，允许 GET 的路径同样可以接收 POST。
                else if (conn->request_method == "GET" && !cmd_it->second.allow_get)
                {
                    // 对只接受 POST 的路径返回 405，不继续读取命令参数。
                    conn->result = { .err = ENOSYS, .text = "method /"+uri[0]+" only allows POST requests" };
                }
                // 权限开启、调用者非管理员且路由不向普通用户开放时，三项同时成立才拒绝。
                else if (use_perms && !conn->p->is_admin && !cmd_it->second.allow_client)
                {
                    // 直接返回 403，尚未创建任何下游命令动作。
                    conn->result = { .err = EACCES, .text = "Access denied" };
                }
                else
                {
                    // 保存 POST 正文的 JSON 解析错误，GET 查询串路径不会设置该错误。
                    std::string error;
                    // 用同一份配置对象承接两种请求方法的参数，随后交给 CLI 分派器。
                    json11::Json::object cfg;
                    // POST 只从正文取命令参数，不合并 URL 中的查询串。
                    if (conn->request_method == "POST")
                    {
                        // 提取 JSON 对象成员，合法的非对象值在这里得到空参数表。
                        cfg = json11::Json::parse(conn->request_body, error).object_items();
                    }
                    else
                    {
                        // Parse URI
                        // GET 解码查询串，裸键取布尔真，重复键合并为数组，无查询串则传空串。
                        cfg = parse_uri_params(uri.size() > 1 ? uri[1] : "");
                    }
                    // 解析器报告语法错误时不调用命令分派器。
                    if (error != "")
                    {
                        // 保留 JSON 解析原因并返回 400，调用者可修正正文后重发。
                        conn->result = { .err = EINVAL, .text = "Invalid JSON in body: "+error };
                    }
                    else
                    {
                        // 用路由映射出的单元素命令数组覆盖同名输入，确保实际执行的命令就是已检查的路径。
                        cfg["command"] = json11::Json::array{cmd_it->second.cmd};
                        // 重新读取请求的在途操作数和并行 OSD 数，缺失或为零时分别取 32 和 4。
                        conn->p->parse_api_opts(cfg);
                        // 复用 CLI 分派逻辑，取得待驱动的命令动作或由 start 直接填入结果。
                        conn->action_cb = conn->p->start(cfg, conn->result);
                    }
                }
            }
        }
        // 路由错误、直接应答的特殊入口以及未返回动作的命令都无需进入事件循环等待。
        if (!conn->action_cb)
        {
            // 将现有结果交给 HTTP 层尝试发送，发送过程中也可能同步收到关闭通知。
            http_reply(conn->co, cli_http_response(conn));
            // 没有待完成的命令动作，提交响应后释放请求工具。
            delete conn->p;
            // 清空指针，标明此连接当前没有请求工具占用。
            conn->p = NULL;
            // 即时应答路径到此结束，不再注册命令消费者。
            return;
        }
        // 客户端就绪后在共享事件循环中驱动动作，动作返回真并注销消费者后才执行完成回调。
        conn->p->loop_and_wait(conn->action_cb, [this, conn](const cli_result_t & r)
        {
            // 在轮询对象释放结果之前复制到连接记录，供应答使用。
            conn->result = r;
            // 清除已完成的动作，避免复用连接时误把旧命令当成新请求的待办动作。
            conn->action_cb = NULL;
            // 命令已经结束，可以释放本次请求工具，父级共享的集群客户端仍继续工作。
            delete conn->p;
            // 在发送前清除占用标记，让发送期间触发的关闭回调能够直接回收连接。
            conn->p = NULL;
            // 只有尚未收到关闭通知时才向客户端返回命令结果。
            if (!conn->closed)
                // 提交最终响应，剩余字节的发送和长连接复用由 HTTP 层继续推进。
                http_reply(conn->co, cli_http_response(conn));
            // 对端已在命令执行期间断开，完成的命令不会因无法回复而自动回滚。
            else
            {
                // 补做断连时推迟的移除操作，服务不再等待此连接。
                connections.erase(conn);
                // 结束这条连接的 HTTP 处理器，不再尝试发送结果。
                http_destroy(conn->co);
                // 命令完成回调已用完连接状态，释放最后保留的上层记录。
                delete conn;
            }
        });
    }
};

// 将 serve 封装成 CLI 事件循环可反复调用的动作，直到服务结束才交回结果。
std::function<bool(cli_result_t &)> cli_tool_t::start_serve(json11::Json cfg)
{
    // 为跨越多轮事件循环的服务状态分配独立对象。
    auto server = new cli_serve_t();
    // 保留启动方引用，实际运行时再从中取得已创建的客户端和事件管理器。
    server->parent = this;
    // 保存本次 serve 的启动配置，供首次调用 loop 时读取。
    server->options = cfg;
    // 闭包持有服务指针，调用者通过返回值判断是否继续调度。
    return [server](cli_result_t & result)
    {
        // 推进一次启动、运行等待或停服收尾流程。
        server->loop();
        // 仅服务自身进入终态才完成外层命令，单个 HTTP 请求结束不会触发这里。
        if (server->is_done())
        {
            // 在销毁服务对象之前把启动错误或收尾结果复制给轮询方。
            result = server->result;
            // 服务动作不再需要跨轮状态，释放闭包指向的对象。
            delete server;
            // 通知 loop_and_wait 注销该消费者并执行外层完成回调。
            return true;
        }
        // 服务仍在运行或等待连接收尾，保留动作供后续事件循环继续调用。
        return false;
    };
}
