// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#include "cluster_client.h"
#include "cluster_client_impl.h"
#include "etcd_state_client_http.h"
#include "http_client.h"

// 为生产客户端接入基于 HTTP 的集群状态订阅，配置加载由构造函数启动。
cluster_client_t* cluster_client_t::create(ring_loop_t *ringloop, timerfd_manager_t *tfd, json11::Json config)
{
    // 让集群状态请求使用调用者提供的定时器环境处理连接和超时。
    auto st_cli = new etcd_state_client_http_t(tfd);
    // 将状态客户端的唯一所有权交给集群客户端，返回的实例可能仍在等待 PG 配置。
    return new cluster_client_t(ringloop, tfd, config, std::unique_ptr<etcd_state_client_t>(st_cli));
}

// 决定当前能否发送密钥查询，需要登录或已处理认证失败时暂停本轮取钥。
bool cluster_client_t::vault_check_token()
{
    // 用与令牌刷新期限相同的实时时钟判断是否需要重新登录。
    timespec now;
    clock_gettime(CLOCK_REALTIME, &now);
    // 尚无期限或截止秒已过去才登录，当前秒恰好等于截止秒时继续检查已有令牌。
    if (!vault_token_expire.tv_sec || vault_token_expire.tv_sec < now.tv_sec)
    {
        // 在提交异步登录前占用加载状态，防止其他密钥请求同时发起登录。
        vault_loading = true;
        // 通过已配置客户端证书的连接向认证端点提交空 JSON 对象。
        http_json_post(
            vault_http_cli, vault_url+"/v1/auth/cert/login", json11::Json::object{}, "",
            // 登录使用配置的毫秒超时，并保留连接供后续密钥查询复用。
            (http_options_t){ .timeout = (int)vault_timeout_ms, .keepalive = true },
            // 登录响应到达后更新下一次认证期限，再由同一客户端继续推进队列。
            [this](http_message_t *response)
            {
                // 从收到响应的时刻起计算租期或错误等待期。
                clock_gettime(CLOCK_REALTIME, &vault_token_expire);
                // 登录已结束，允许回调末尾重新进入密钥加载流程。
                vault_loading = false;
                // 分开接收解析错误和响应数据，只有成功响应才读取认证字段。
                std::string err;
                json11::Json data;
                // 将传输失败、非 200 状态和无效 JSON 统一转换为错误文本。
                response->parse_json_response(err, data);
                // 请求或解析失败时保留原令牌内容，仅推迟下一次登录检查。
                if (err != "")
                {
                    // 用配置的错误等待秒数限制重新登录的频率。
                    vault_token_expire.tv_sec += vault_error_timeout_sec;
                    fprintf(stderr, "Vault request failed: %s\n", err.c_str());
                }
                // 响应可以解析时，还需分别核对令牌内容和租期。
                else
                {
                    // 读取服务端授予的有效秒数，供计算提前刷新时刻。
                    uint64_t ttl = data["auth"]["lease_duration"].uint64_value();
                    // 以本次响应中的令牌替换旧值，后续 GET 从这里取得认证信息。
                    vault_token = data["auth"]["client_token"].string_value();
                    // 缺少令牌或租期为零都无法按正常租期安排刷新。
                    if (vault_token.empty() || !ttl)
                    {
                        // 改用错误等待期，此处不会清除刚取得的非空令牌。
                        vault_token_expire.tv_sec += vault_error_timeout_sec;
                        fprintf(stderr, "No token or lease_duration in Vault response (token %s, lease_duration %ju)\n",
                            vault_token.empty() ? "missing" : "present", (uintmax_t)ttl);
                    }
                    // 令牌和租期均有效时，将下次登录安排在租期结束之前。
                    else
                    {
                        // 租期比预留时间还短时，直接相减会越过租期起点。
                        if (ttl < vault_refresh_leeway_sec)
                            // 短租期取一半秒数作为下一次刷新检查的间隔。
                            vault_token_expire.tv_sec += ttl/2;
                        // 租期足够时按配置预留刷新时间，二者相等则增加零秒。
                        else
                            // 用租期减去提前量，得到从本次响应起算的刷新间隔。
                            vault_token_expire.tv_sec += ttl - vault_refresh_leeway_sec;
                    }
                }
                // 登录成功和异常都重新检查队列，由更新后的期限和令牌决定下一步。
                vault_load_keys();
            }
        );
        // 本次只发起登录，调用者须等登录回调，不能继续发送密钥 GET。
        return false;
    }
    // 尚未到重新登录时刻却没有可用令牌，本轮排队的密钥无法请求。
    if (vault_token.empty())
    {
        // Auth error happened, mark all loads as failed
        // 遍历所有尚未发出的密钥标识，让共享这些密钥的请求都能重新判断结果。
        for (auto & key_id: vault_key_load_queue)
        {
            // 取出按完整密钥标识共享的加载记录，供后续 inode 查询复用。
            auto & k = vault_keys[key_id];
            // 将加载中改为失败，此处不更新密钥记录原有的加载时间。
            k.key_state = VAULT_KEY_ERROR;
        }
        // 本批标识已全部置错，移除待发送项以免继续对空令牌发起查询。
        vault_key_load_queue.clear();
        // 移出当前等待批次，使重新执行期间新挂起的请求留在成员队列中。
        auto ops = std::move(key_wait_ops);
        // 在恢复任何请求前，先统一撤销这批请求此前缓存的等待状态。
        for (cluster_op_t *op: ops)
            // 删除对应 inode 的派生项，下次校验将重新查询共享密钥记录。
            inode_cache.erase(op->inode);
        // 按原等待顺序重新提交，让后排同步继续受前面写删的约束。
        for (cluster_op_t *op: ops)
            // 重新进入参数和密钥检查，由最新状态决定报错、等待或正常入队。
            execute_internal(op);
        // 本批已通过重新执行处理，外层不能再从已清空的队列取队首。
        return false;
    }
    // 尚未达到刷新条件且令牌非空，允许调用方发出下一条密钥查询。
    return true;
}

// 客户端析构时按依赖顺序释放延迟创建的 Vault HTTP 资源。
void cluster_client_t::vault_destroy()
{
    // 未使用外部密钥或上下文创建失败时，没有这组资源需要销毁。
    if (vault_http_ctx)
    {
        // 先销毁使用连接和事件环境的 HTTP 客户端。
        http_destroy(vault_http_cli);
        // 客户端释放后再销毁其依赖的证书和 HTTP 上下文。
        http_context_destroy(vault_http_ctx);
        // 清空两个已释放的句柄，后续检查不会复用旧地址。
        vault_http_cli = NULL;
        vault_http_ctx = NULL;
    }
}

// 串行取出外部密钥，登录及每次 GET 的完成回调负责推动下一步。
void cluster_client_t::vault_load_keys()
{
    // 已有登录或查询在途时交给其回调续跑，队列为空时也无须建立连接。
    if (vault_loading || !vault_key_load_queue.size())
    {
        // 保留当前队列和在途标记，不重复取出同一密钥。
        return;
    }
    // 队列中已有外部密钥却缺少服务地址，无法构造认证和查询端点。
    if (vault_url.empty())
    {
        // 将地址缺失作为客户端配置错误交给统一的致命错误策略。
        fatal_error(EINVAL, "Vault URL is missing");
        // 即使错误策略允许进程继续运行，也停止本轮加载。
        return;
    }
    // 首次真正需要加载时才创建上下文，后续登录和密钥查询共用它。
    if (!vault_http_ctx)
    {
        // 接收证书或 HTTP 环境初始化失败的具体原因。
        std::string error;
        // 传入定时器、客户端证书、私钥和 CA，并开启服务端证书校验。
        vault_http_ctx = http_context_init(tfd, vault_client_cert, vault_client_key, vault_ca, true, error);
        // 上下文创建失败时不能继续构造依赖它的 HTTP 客户端。
        if (!vault_http_ctx)
        {
            // 将初始化原因连同 EINVAL 交给客户端的致命错误处理入口。
            fatal_error(EINVAL, "Failed to initialize HTTP context for Vault: "+error);
            // 停止本轮加载，尚未从队列移走任何密钥标识。
            return;
        }
        // 基于已校验配置的上下文创建可复用的请求客户端。
        vault_http_cli = http_init(vault_http_ctx);
    }
    // 先检查令牌，可能异步发起证书登录，也可能已经清理认证失败的等待批次。
    if (!vault_check_token())
    {
        // 两种情况下都不能继续访问原队首，后续推进由登录回调或重新执行负责。
        return;
    }
    // 先复制完整密钥标识，使请求发出后仍能把响应写回正确的共享记录。
    std::string key_id = vault_key_load_queue[0];
    // 当前标识转交即将发出的请求，队列只保留后续待加载项。
    vault_key_load_queue.erase(vault_key_load_queue.begin());
    // 提交前标记查询在途，其他 inode 追加密钥时不会并发使用同一客户端。
    vault_loading = true;
    // 发起异步 GET，密钥结果由响应回调交给统一解析入口。
    http_get(
        // 从标识中剥离 Vault 前缀拼接查询路径，并在请求头携带当前令牌。
        vault_http_cli, vault_url+vault_secret_api_path+key_id.substr(strlen(VAULT_KEY_PREFIX)), "X-Vault-Token: "+vault_token+"\r\n",
        // 单次取钥按配置的毫秒数超时，连接可供下一条队列请求复用。
        (http_options_t){ .timeout = (int)vault_timeout_ms, .keepalive = true },
        // 按值捕获已出队的标识，使异步回包不依赖队列元素的生命周期。
        [this, key_id](http_message_t *response)
        {
            // 本次网络查询已经返回，允许解析逻辑继续启动下一条加载。
            vault_loading = false;
            // 分别保留响应解析错误和 JSON 数据，供密钥校验选择成功或失败路径。
            std::string err;
            json11::Json data;
            // 检查传输结果、HTTP 状态和 JSON 格式，失败原因写入 err。
            response->parse_json_response(err, data);
            // 连同原始状态码交给密钥解析器，以便识别令牌被拒、推进队列或恢复等待请求。
            vault_parse_secret(key_id, err, data, response->status_code);
        }
    );
}
