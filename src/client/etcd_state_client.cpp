// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#include "malloc_or_die.h"
#include "osd_ops.h"
#include "msgr_op.h"
#include "pg_states.h"
#include "etcd_state_client.h"
#include "addr_util.h"
#include "str_util.h"
#include "json_util.h"

// 将无法继续的配置或传输错误交给上层统一收尾。
void etcd_state_client_t::fatal_error(int errcode, const std::string & error)
{
    // 安装错误钩子的调用方自行决定是否退出。
    if (on_fatal_error_hook)
    {
        // 先复制回调再调用，使本次调用不依赖成员中的函数对象继续存在。
        (std::function<void(int, const std::string&)>(on_fatal_error_hook))(errcode, error);
    }
    else
    {
        fprintf(stderr, "Error: %s\n", error.c_str());
        // 没有上层接管时直接结束进程，避免带着不可用的配置继续运行。
        exit(1);
    }
}

// 状态客户端销毁时收回仍登记在本地的镜像观察句柄。
etcd_state_client_t::~etcd_state_client_t()
{
    // 主动关闭的句柄已从列表移除，剩余对象由这里逐个释放。
    for (auto watch: watches)
    {
        delete watch;
    }
    // 清除已释放对象的指针记录。
    watches.clear();
}

// 把范围查询和订阅事件中的网关键值转换为统一的状态记录。
etcd_kv_t etcd_state_client_t::parse_etcd_kv(const json11::Json & kv_json)
{
    etcd_kv_t kv;
    // 恢复带集群前缀的原始路径，后续依据它分派状态更新。
    kv.key = base64_decode(kv_json["key"].string_value());
    // 网关把 JSON 文本作为字节串编码，先还原文本再解析。
    std::string json_err, json_text = base64_decode(kv_json["value"].string_value());
    // 删除事件没有值，空文本直接表示 null，避免当作损坏的 JSON。
    kv.value = json_text == "" ? json11::Json() : json11::Json::parse(json_text, json_err);
    // 非空文本解析失败时不能让它误入正常的删除分支。
    if (json_err != "")
    {
        fprintf(stderr, "Bad JSON in etcd key %s: %s (value: %s)\n", kv.key.c_str(), json_err.c_str(), json_text.c_str());
        // 清空路径使订阅批次过滤该项，快照分派也无法匹配它。
        kv.key = "";
    }
    else
        // 保留该键的修改版本，供 PG 启动和镜像权限缓存核对。
        kv.mod_revision = kv_json["mod_revision"].uint64_value();
    return kv;
}

// 为调用方提供可指定请求时间和尝试次数的事务入口。
void etcd_state_client_t::etcd_txn(json11::Json txn, int timeout, int retries, int interval, std::function<void(std::string, json11::Json)> callback)
{
    // 将事务正文及毫秒级超时、重试间隔原样交给选址和传输实现。
    etcd_call("/kv/txn", txn, timeout, retries, interval, callback);
}

// 大范围读取共用较长的请求超时和配置中的尝试上限。
void etcd_state_client_t::etcd_txn_slow(json11::Json txn, std::function<void(std::string, json11::Json)> callback)
{
    // 零间隔允许普通请求失败后直接重试，地址解析失败仍由传输层延时。
    etcd_call("/kv/txn", txn, etcd_slow_timeout, max_etcd_attempts, 0, callback);
}

// 汇总配置端点，返回副本以保留内部地址分组。
std::vector<std::string> etcd_state_client_t::get_addresses()
{
    // 本机端点排在前面，随后追加非本机地址和域名。
    auto addrs = etcd_local;
    addrs.insert(addrs.end(), etcd_addresses.begin(), etcd_addresses.end());
    return addrs;
}

// 为连接取得与用户名对应的权限对象。
std::shared_ptr<user_info_t> etcd_state_client_t::get_user(const std::string & username)
{
    // 先查订阅维护的用户表，避免为同一已登记用户复制组和权限缓存。
    auto user_it = user_info.find(username);
    // 命中时返回共享对象，后续组变更能被持有该对象的连接看到。
    if (user_it != user_info.end())
    {
        return user_it->second;
    }
    // 未登记用户没有组，临时对象不写入订阅维护的用户表。
    auto inf = std::make_shared<user_info_t>();
    // 保留用户名，仍可按镜像所有者本人进行判定。
    inf->name = username;
    return inf;
}

// 根据镜像所有者和用户组判定本次读写所需的访问级别。
bool etcd_state_client_t::check_image_perm(const std::shared_ptr<user_info_t> & user_info, inode_t inode_num, bool write)
{
    // 权限按用户和完整镜像编号缓存，避免重复查组。
    auto cache_it = user_info->perm_cache.find(inode_num);
    // 镜像配置可能已变化，只有缓存版本仍与共享标记一致才可复用。
    if (cache_it != user_info->perm_cache.end() &&
        cache_it->second.mod_revision == user_perm_cache_revision)
    {
        // 写入只接受所有者级别，读取还接受只读组。
        return write ? (cache_it->second.perm == user_perm_t::OWNER) : (cache_it->second.perm != user_perm_t::DENY);
    }
    // 未命中或版本失配时重新取得镜像的授权字段。
    auto inode_it = inode_config.find(inode_num);
    // 缺少镜像配置时无法确认所有者或组，直接拒绝。
    if (inode_it == inode_config.end())
    {
        return false;
    }
    // FIXME Implement cache reset after reworking etcd interaction to not keep everything in memory
    // 同一缓存项同时服务读写检查，保存级别而非本次布尔结果。
    auto & perm_item = user_info->perm_cache[inode_num];
    // 标记本次计算依据的共享权限版本。
    perm_item.mod_revision = user_perm_cache_revision;
    // 本人或非空所有者组成员优先获得读写权，否则再检查非空只读组。
    perm_item.perm = (user_info->name == inode_it->second.owner || inode_it->second.owner_group != "" &&
        user_info->groups.find(inode_it->second.owner_group) != user_info->groups.end()
        ? user_perm_t::OWNER : (inode_it->second.reader_group != "" &&
            user_info->groups.find(inode_it->second.reader_group) != user_info->groups.end()
            ? user_perm_t::READER : user_perm_t::DENY));
    // 将新计算的权限级别折算为本次请求能否通过。
    return write ? (perm_item.perm == user_perm_t::OWNER) : (perm_item.perm != user_perm_t::DENY);
}

// 将单个 etcd 端点拆成协议、连接地址和路径，再按选址需要分类。
void etcd_state_client_t::add_etcd_url(std::string etcd_address)
{
    // 忽略空地址，包括逗号分隔列表中的空项。
    if (etcd_address.size() > 0)
    {
        // 尚无本机地址时才枚举网络接口，后续端点复用结果。
        if (!local_ips.size())
        {
            // Fill local_ips
            // 收集接口地址，供直接配置的 IP 和域名解析结果判断本地性。
            for (auto & ip: getifaddr_list(std::vector<addr_mask_t>(), true))
                local_ips.insert(ip);
        }
        std::string etcd_api_path;
        // 未写协议的端点沿用普通 HTTP。
        bool ssl = false;
        // HTTPS 端点需单独保留 TLS 标记，再剥离协议头。
        if (etcd_address.substr(0, 8) == "https://")
        {
            ssl = true;
            etcd_address = etcd_address.substr(8);
        }
        // 显式 HTTP 只需去掉协议头，后续统一拆分主机和路径。
        else if (etcd_address.substr(0, 7) == "http://")
            etcd_address = etcd_address.substr(7);
        // 协议头已去除，第一个斜杠开始的是自定义 API 路径。
        auto pos = etcd_address.find('/');
        // 保留调用方指定的路径，并从连接地址中移除它。
        if (pos != std::string::npos)
        {
            etcd_api_path = etcd_address.substr(pos);
            etcd_address = etcd_address.substr(0, pos);
        }
        else
            // 端点没有路径时使用 etcd v3 网关。
            etcd_api_path = "/v3";
        // 取首个冒号之前的部分与本机接口地址比较。
        pos = etcd_address.find(':');
        auto check_addr = (pos != std::string::npos ? etcd_address.substr(0, pos) : etcd_address);
        // 直接命中本机 IP 的端点进入优先候选组。
        bool is_local = local_ips.find(check_addr) != local_ips.end();
        auto & to = (is_local ? etcd_local : etcd_addresses);
        // 补齐协议与路径，让省略默认项的同一端点也能去重。
        check_addr = (ssl ? "https://" : "http://") + etcd_address + etcd_api_path;
        size_t i;
        // 逐个比较本组完整 URL，首次命中即可结束查找。
        for (i = 0; i < to.size(); i++)
        {
            if (to[i] == check_addr)
                break;
        }
        // 只有未出现过的端点才同时加入地址列表和连接参数列表。
        if (i >= to.size())
        {
            to.push_back(check_addr);
            // Check if it's a domain name
            sockaddr_storage ss;
            // 非本机端点若无法直接解析为数字地址，留给后续名称解析。
            bool is_name = !is_local && !string_to_addr(etcd_address, true, 0, &ss);
            // 将可直连的本机、远端地址与待解析的名称分开排队。
            auto & to_addr = (is_local ? etcd_local_addr_urls : (is_name ? etcd_name_urls : etcd_nonlocal_addr_urls));
            // 初始连接目标与主机名相同，解析域名后只需替换连接目标。
            to_addr.push_back((http_url_t){ .ssl = ssl, .addr = etcd_address, .hostname = etcd_address, .path = etcd_api_path });
        }
    }
}

// 根据当前配置重新建立 etcd 端点、身份选择和请求时间参数。
void etcd_state_client_t::parse_config(const json11::Json & config)
{
    // 同时撤下旧地址及其分类结果，避免已删除的端点留在新配置中。
    this->etcd_local.clear();
    this->etcd_addresses.clear();
    this->etcd_local_addr_urls.clear();
    this->etcd_nonlocal_addr_urls.clear();
    this->etcd_name_urls.clear();
    // 字符串形式允许用逗号提供多个端点。
    if (config["etcd_address"].is_string())
    {
        std::string ea = config["etcd_address"].string_value();
        // 每轮消费一个地址，最后一段没有逗号也要送入解析。
        while (1)
        {
            int pos = ea.find(',');
            // 只提交当前分段，由统一入口处理缺省路径和重复地址。
            add_etcd_url(pos >= 0 ? ea.substr(0, pos) : ea);
            // 存在分隔符时保留其后的未处理部分，否则已读到末项。
            if (pos >= 0)
                ea = ea.substr(pos+1);
            else
                break;
        }
    }
    // 数组形式直接按元素读取，空数组不会产生候选端点。
    else if (config["etcd_address"].array_items().size())
    {
        // 逐项复用字符串端点的分类和去重规则。
        for (auto & ea: config["etcd_address"].array_items())
        {
            add_etcd_url(ea.string_value());
        }
    }
    // 此处判断的是成员已有的证书值，非空时才读取专用 etcd 证书对。
    if (this->etcd_client_cert != "")
    {
        this->etcd_client_cert = config["etcd_client_cert"].string_value();
        this->etcd_client_key = config["etcd_client_key"].string_value();
    }
    // 已有证书为空且设置了本机 OSD 编号时，取 OSD 的证书和私钥。
    else if (this->osd_num)
    {
        this->etcd_client_cert = config["osd_cert"].string_value();
        this->etcd_client_key = config["osd_pkey"].string_value();
    }
    else
    {
        // 其余实例使用普通客户端配置中的证书对。
        this->etcd_client_cert = config["cert"].string_value();
        this->etcd_client_key = config["pkey"].string_value();
    }
    // 各类客户端共用 etcd 专用的服务端信任配置。
    this->etcd_ca = config["etcd_ca"].string_value();
    // 统一配置读取、状态发布与订阅使用的集群键空间。
    this->etcd_prefix = config["etcd_prefix"].string_value();
    // 未指定键空间时沿用默认集群目录。
    if (this->etcd_prefix == "")
    {
        this->etcd_prefix = "/vitastor";
    }
    // 补齐前导斜杠，使后续拼接得到一致的绝对键路径。
    else if (this->etcd_prefix[0] != '/')
    {
        this->etcd_prefix = "/"+this->etcd_prefix;
    }
    this->log_level = config["log_level"].int64_value();
    // HTTP 保活时长按秒配置，明确指定的正值直接采用。
    this->etcd_keepalive_timeout = config["etcd_keepalive_timeout"].uint64_value();
    // 缺省保活时长按两个上报周期计算。
    if (this->etcd_keepalive_timeout <= 0)
    {
        this->etcd_keepalive_timeout = config["etcd_report_interval"].uint64_value() * 2;
        // 只有自动推算的保活时长才受三十秒下限约束。
        if (this->etcd_keepalive_timeout < 30)
            this->etcd_keepalive_timeout = 30;
    }
    // WebSocket 活性检查使用独立的秒级周期。
    this->etcd_ws_keepalive_interval = config["etcd_ws_keepalive_interval"].uint64_value();
    // 无有效周期时每五秒检查一次。
    if (this->etcd_ws_keepalive_interval <= 0)
    {
        this->etcd_ws_keepalive_interval = 5;
    }
    // 每轮请求的总尝试次数由传输层逐次扣减。
    this->max_etcd_attempts = config["max_etcd_attempts"].uint64_value();
    // 未提供正数时一轮最多尝试五次。
    if (this->max_etcd_attempts <= 0)
    {
        this->max_etcd_attempts = 5;
    }
    // 为全量快照等较慢的请求读取毫秒级超时。
    this->etcd_slow_timeout = config["etcd_slow_timeout"].uint64_value();
    // 慢请求未设置有效超时时使用五秒。
    if (this->etcd_slow_timeout <= 0)
    {
        this->etcd_slow_timeout = 5000;
    }
    // 全局配置等短请求使用独立的快速超时。
    this->etcd_quick_timeout = config["etcd_quick_timeout"].uint64_value();
    // 快速超时缺省为一千毫秒。
    if (this->etcd_quick_timeout <= 0)
    {
        this->etcd_quick_timeout = 1000;
    }
    // 限制短时间内重复触发全量 PG 读取的频率。
    this->etcd_min_reload_interval = config["etcd_min_reload_interval"].uint64_value();
    // 未指定正间隔时，两次启动读取至少间隔一秒。
    if (this->etcd_min_reload_interval <= 0)
    {
        this->etcd_min_reload_interval = 1000;
    }
}

// 先在一次事务中取得全局缺省值和池定义，再交给调用方继续启动。
void etcd_state_client_t::load_global_config(std::function<void(const std::string & error)> cb)
{
    // 两个点查按固定顺序排列，完成回调按相同下标取结果。
    json11::Json::object req = { { "success", json11::Json::array {
        json11::Json::object {
            { "request_range", json11::Json::object {
                // 第一项读取各池可以继承的全局配置。
                { "key", base64_encode(etcd_prefix+"/config/global") },
            } }
        },
        json11::Json::object {
            { "request_range", json11::Json::object {
                // 第二项取得池定义，供后续初始化提前使用。
                { "key", base64_encode(etcd_prefix+"/config/pools") },
            } }
        },
    } } };
    // 以快速超时发起事务，响应到达后再解析并通知本轮调用者。
    etcd_txn(req, etcd_quick_timeout, max_etcd_attempts, 0, [this, cb](std::string err, json11::Json data)
    {
        // 请求失败时保留原有配置，不进入任何成功通知。
        if (err != "")
        {
            fprintf(stderr, "Error reading configuration from etcd: %s\n", err.c_str());
            // 交由 HTTP 加载入口决定延迟重试还是报告致命错误。
            cb(err);
            return;
        }
        // 两次点查各取首条记录，键不存在时相应结果为 null。
        json11::Json config_kv = data["responses"][0]["response_range"]["kvs"][0];
        json11::Json pools_kv = data["responses"][1]["response_range"]["kvs"][0];
        json11::Json::object global_config;
        // 全局键缺失时保留空对象，后面逐项补上缺省值。
        if (!config_kv.is_null())
        {
            // 先解码网关返回的键值，再判断配置是否为对象。
            auto kv = parse_etcd_kv(config_kv);
            // 只有对象可作为后续按字段读取的全局配置。
            if (kv.value.is_object())
            {
                global_config = kv.value.object_items();
            }
        }
        // 先确定全局块字节数，池解析会直接读取这个成员。
        global_block_size = global_config["block_size"].uint64_value();
        // 零值和未配置都回退到每块 128 KiB。
        if (!global_block_size)
        {
            global_block_size = DEFAULT_BLOCK_SIZE;
        }
        // 提取每个位图位覆盖的数据字节数。
        global_bitmap_granularity = global_config["bitmap_granularity"].uint64_value();
        // 缺少有效粒度时按每位 4096 字节处理。
        if (!global_bitmap_granularity)
        {
            global_bitmap_granularity = DEFAULT_BITMAP_GRANULARITY;
        }
        // 全局提交策略缺失或无法识别时按全部立即提交解析。
        global_immediate_commit = parse_immediate_commit(global_config["immediate_commit"].string_value(), IMMEDIATE_ALL);
        // 只有查到池键时才刷新池表，缺失时不合成删除事件。
        if (!pools_kv.is_null())
        {
            // 池定义沿用快照和增量共用的解码路径。
            auto kv = parse_etcd_kv(pools_kv);
            // 此时全局缺省值已就绪，未覆盖这些字段的池可以继承。
            parse_state(kv);
        }
        // 先让客户端或 OSD 接收配置并启动各自的下一阶段。
        on_load_config_hook(global_config);
        // 空错误只表示本轮全局配置处理完成，PG 快照可能仍在读取。
        cb("");
    });
}

// 在同一事务版本读取集群快照，为后续三条增量订阅建立共同起点。
void etcd_state_client_t::load_pgs(std::function<void(const std::string &)> cb)
{
    // 将配置、布局、历史、运行状态和在线节点放入同一批范围读取。
    json11::Json::array txn = {
        json11::Json::object {
            { "request_range", json11::Json::object {
                // 读取配置目录下的池、镜像、用户、拓扑及旧版布局等键。
                { "key", base64_encode(etcd_prefix+"/config/") },
                // 将末尾斜杠递增为字符 0，作为该前缀范围的排他上界。
                { "range_end", base64_encode(etcd_prefix+"/config0") },
            } }
        },
        json11::Json::object {
            { "request_range", json11::Json::object {
                // 新版 PG 布局位于配置目录之外，需要单独点查。
                { "key", base64_encode(etcd_prefix+"/pg/config") },
            } }
        },
        json11::Json::object {
            { "request_range", json11::Json::object {
                // 读取所有 PG 的历史成员、代次和巡检计划。
                { "key", base64_encode(etcd_prefix+"/pg/history/") },
                { "range_end", base64_encode(etcd_prefix+"/pg/history0") },
            } }
        },
        json11::Json::object {
            { "request_range", json11::Json::object {
                // 当前主节点与状态位由运行状态键提供。
                { "key", base64_encode(etcd_prefix+"/pg/state/") },
                { "range_end", base64_encode(etcd_prefix+"/pg/state0") },
            } }
        },
        json11::Json::object {
            { "request_range", json11::Json::object {
                // 获取在线 OSD 发布的地址等连接信息。
                { "key", base64_encode(etcd_prefix+"/osd/state/") },
                { "range_end", base64_encode(etcd_prefix+"/osd/state0") },
            } }
        },
    };
    // 仅当事务前置条件成立时才执行这一组读取。
    json11::Json::object req = { { "success", txn } };
    // OSD 可要求自身状态键仍绑定当前租约，普通客户端可省略检查。
    json11::Json checks = load_pgs_checks_hook != NULL ? load_pgs_checks_hook() : json11::Json();
    // 没有比较条件时直接提交读取，避免构造无意义的比较项。
    if (checks.array_items().size() > 0)
    {
        req["compare"] = checks;
    }
    // 全量结果可能较大，使用慢超时并在事务返回后统一应用。
    etcd_txn_slow(req, [this, cb](std::string err, json11::Json data)
    {
        // 传输失败尚未改动缓存，允许外层重新发起整轮读取。
        if (err != "")
        {
            // Retry indefinitely
            fprintf(stderr, "Error loading PGs from etcd: %s\n", err.c_str());
            // 将错误交给 HTTP 层安排延迟重试。
            cb(err);
            return;
        }
        // 请求已返回但比较不成立，不能按空快照清理现有集群状态。
        if (!data["succeeded"].bool_value())
        {
            // 只通知业务层检查失败，OSD 会停止，普通完成回调不会执行。
            on_load_pgs_hook(false);
            return;
        }
        // 比较通过后才把旧状态标为待核对，随后逐键重新确认。
        reset_pg_exists();
        // 三条订阅均从响应头修订号本身开始，允许重放同版本事件。
        etcd_watch_revision_config = etcd_watch_revision_osd = etcd_watch_revision_pg = data["header"]["revision"].uint64_value();
        if (this->log_level > 3)
        {
            fprintf(stderr, "Loaded revision %ju of PG configuration\n", etcd_watch_revision_pg-1);
        }
        // 按事务中的读取顺序遍历结果，使新版布局有机会覆盖旧版布局。
        for (auto & res: data["responses"].array_items())
        {
            // 每个范围可能返回多个键，逐项更新相应缓存和存在标记。
            for (auto & kv_json: res["response_range"]["kvs"].array_items())
            {
                // 还原键路径、JSON 值和单键修改版本。
                auto kv = parse_etcd_kv(kv_json);
                if (this->log_level > 3)
                {
                    fprintf(stderr, "Loaded key: %s -> %s\n", kv.key.c_str(), kv.value.dump().c_str());
                }
                // 复用增量分派逻辑，单项钩子可能早于整批加载完成触发。
                parse_state(kv);
            }
        }
        // 所有范围都已处理，剩余未见记录才能按消失处理。
        clean_nonexistent_pgs();
        // 先让业务层使用清理后的快照，客户端可在此重放离线请求。
        on_load_pgs_hook(true);
        // 再通知传输层启动订阅，此时尚未收到订阅创建确认。
        cb("");
    });
}

// 为一次成功返回的全量快照建立旧记录核对清单。
void etcd_state_client_t::reset_pg_exists()
{
    // 遍历所有缓存池，包括仍保留历史记录的池。
    for (auto & pool_item: pool_config)
    {
        // 只重置每个 PG 的状态和历史标志，布局标志由布局键单独重建。
        for (auto & pg_item: pool_item.second.pg_config)
        {
            // 暂时保留旧状态内容，以便缺失时仍能通知原主节点编号。
            pg_item.second.state_exists = false;
            pg_item.second.history_exists = false;
        }
    }
    // 在线节点采用正向登记，本轮只有重新读到 up 才会入集合。
    seen_peers.clear();
    // 镜像采用反向核对，先清掉上轮留下的待确认编号。
    unseen_inodes.clear();
    // 把旧镜像全部列为待确认，解析到对应键时逐个移出。
    for (auto & inode_item: inode_config)
    {
        unseen_inodes.insert(inode_item.first);
    }
}

// 在快照末尾补做断开订阅期间可能错过的删除处理。
void etcd_state_client_t::clean_nonexistent_pgs()
{
    // 按池核对仍在内存中的各个 PG。
    for (auto & pool_item: pool_config)
    {
        // 删除和保留分支分别推进迭代器，避免跳过紧邻的下一项。
        for (auto pg_it = pool_item.second.pg_config.begin(); pg_it != pool_item.second.pg_config.end(); )
        {
            auto & pg_cfg = pg_it->second;
            // 布局、状态和历史均不存在时，整个 PG 条目都可移除。
            if (!pg_cfg.config_exists && !pg_cfg.state_exists && !pg_cfg.history_exists)
            {
                if (this->log_level > 3)
                {
                    fprintf(stderr, "PG %u/%u disappeared after reload, forgetting it\n", pool_item.first, pg_it->first);
                }
                // 先取得下一位置再移除当前条目，不再为它合成单项通知。
                pool_item.second.pg_config.erase(pg_it++);
            }
            else
            {
                // PG 仍有其他记录但状态消失，旧主节点和状态位不能继续使用。
                if (!pg_cfg.state_exists)
                {
                    if (this->log_level > 3 && (pg_cfg.cur_primary || pg_cfg.cur_state))
                    {
                        fprintf(stderr, "PG %u/%u primary OSD disappeared after reload, forgetting it\n", pool_item.first, pg_it->first);
                    }
                    // 用只有路径的空值事件复用状态删除及旧主节点通知逻辑。
                    parse_state((etcd_kv_t){
                        .key = etcd_prefix+"/pg/state/"+std::to_string(pool_item.first)+"/"+std::to_string(pg_it->first),
                    });
                }
                // 历史键缺失时还需清除旧成员集合、代次和巡检时间。
                if (!pg_cfg.history_exists)
                {
                    if (this->log_level > 3 && (pg_cfg.target_history.size() || pg_cfg.all_peers.size() || pg_cfg.epoch || pg_cfg.next_scrub))
                    {
                        fprintf(stderr, "PG %u/%u history disappeared after reload, forgetting it\n", pool_item.first, pg_it->first);
                    }
                    // 合成历史删除事件，让历史钩子看到清理后的内容。
                    parse_state((etcd_kv_t){
                        .key = etcd_prefix+"/pg/history/"+std::to_string(pool_item.first)+"/"+std::to_string(pg_it->first),
                    });
                }
                // 保留的 PG 已核对完两类独立记录。
                pg_it++;
            }
        }
    }
    // 先收集失效节点，避免删除事件在遍历在线表时改动该表。
    std::vector<osd_num_t> stale_peers;
    // 对照本轮出现的在线节点，逐个排查旧连接信息。
    for (auto & peer_item: peer_states)
    {
        // 快照中没有重新确认在线的节点需要撤下。
        if (seen_peers.find(peer_item.first) == seen_peers.end())
            stale_peers.push_back(peer_item.first);
    }
    // 单独遍历失效编号，允许状态分派和上层回调更新在线表。
    for (auto & stale_peer: stale_peers)
    {
        fprintf(stderr, "OSD %ju state disappeared after reload, forgetting it\n", stale_peer);
        // 按 OSD 状态键删除处理，同时通知连接管理方。
        parse_state((etcd_kv_t){
            .key = etcd_prefix+"/osd/state/"+std::to_string(stale_peer),
        });
    }
    // 本轮在线集合已完成核对，不再保留这些临时标记。
    seen_peers.clear();
    std::set<inode_t> stale_inodes;
    // 将剩余镜像编号移到局部集合，分派删除时仍可修改成员集合。
    stale_inodes.swap(unseen_inodes);
    // 逐个撤销在旧缓存中存在、此次快照中却消失的镜像。
    for (auto stale_inode: stale_inodes)
    {
        if (this->log_level > 3)
        {
            fprintf(stderr, "Inode %u/%ju disappeared after reload, forgetting it\n", INODE_POOL(stale_inode), INODE_NO_POOL(stale_inode));
        }
        // 从完整编号拆出池号和池内编号，重建镜像配置键。
        parse_state((etcd_kv_t){
            .key = etcd_prefix+"/config/inode/"+std::to_string(INODE_POOL(stale_inode))+"/"+std::to_string(INODE_NO_POOL(stale_inode)),
            // The loaded revision: a new one, so that cached permissions are dropped
            // 没有原删除事件的版本，使用本次快照版本更新权限缓存标记。
            .mod_revision = etcd_watch_revision_config,
        });
    }
}

// 按键所属目录更新共享状态表，并在对应数据可见时通知业务层。
void etcd_state_client_t::parse_state(const etcd_kv_t & kv)
{
    // 保留完整路径用于匹配集群前缀，空值的含义由各类键分别确定。
    const std::string & key = kv.key;
    const json11::Json & value = kv.value;
    // 池定义键描述整份池列表，每次都重新确认哪些池有效。
    if (key == etcd_prefix+"/config/pools")
    {
        // 先撤销旧池的有效标记，暂留其 PG 表和 OSD 运行状态。
        for (auto & pool_item: this->pool_config)
        {
            pool_item.second.exists = false;
        }
        // 逐池独立校验，一项不合法只跳过该池。
        for (auto & pool_item: value.object_items())
        {
            // 在临时对象中组装新参数，通过全部检查后再替换旧值。
            pool_config_t pc = {};
            // ID
            pool_id_t pool_id;
            char null_byte = 0;
            // 多读一个字符以识别数字后仍带有额外内容的池键。
            int scanned = sscanf(pool_item.first.c_str(), "%u%c", &pool_id, &null_byte);
            // 池号必须非零、低于编码上界，且解析后不能残留字符。
            if (scanned != 1 || !pool_id || pool_id >= POOL_ID_MAX)
            {
                fprintf(stderr, "Pool ID %s is invalid (must be a number less than 0x%x), skipping pool\n", pool_item.first.c_str(), POOL_ID_MAX);
                continue;
            }
            // 将通过检查的键编号写入池记录，供后续布局与映射使用。
            pc.id = pool_id;
            // Pool Name
            pc.name = pool_item.second["name"].string_value();
            // 无名池不能进入本轮有效池集合。
            if (pc.name == "")
            {
                fprintf(stderr, "Pool %u has empty name, skipping pool\n", pool_id);
                continue;
            }
            // Failure Domain
            // 保留监视器放置成员时使用的故障隔离层级。
            pc.failure_domain = pool_item.second["failure_domain"].string_value();
            // Coding Scheme
            // 先统一编码名称，后面按副本、异或或通用纠删码分别校验。
            pc.scheme = parse_scheme(pool_item.second["scheme"].string_value());
            // 未知编码无法确定角色数和数据宽度，跳过此池。
            if (!pc.scheme)
            {
                fprintf(stderr, "Pool %u has invalid coding scheme (one of \"xor\", \"replicated\", \"ec\" or \"jerasure\" required), skipping pool\n", pool_id);
                continue;
            }
            // PG Size
            // 每个 PG 的角色总数包含数据和校验位置。
            pc.pg_size = pool_item.second["pg_size"].uint64_value();
            // 副本至少一个角色，纠删码至少三个，所有方案最多支持六十四个。
            if (pc.pg_size < 1 ||
                pc.pg_size < 3 && (pc.scheme == POOL_SCHEME_XOR || pc.scheme == POOL_SCHEME_EC) ||
                // limit is 64 because osd_peering_pg.cpp uses a 64-bit mask for has_roles
                pc.pg_size > 64)
            {
                fprintf(stderr, "Pool %u has invalid pg_size, skipping pool\n", pool_id);
                continue;
            }
            // Parity Chunks
            // 读取校验角色数，后续用它推算实际数据分块数。
            pc.parity_chunks = pool_item.second["parity_chunks"].uint64_value();
            // 异或编码固定只占一个校验位置。
            if (pc.scheme == POOL_SCHEME_XOR)
            {
                // 显式要求多个校验块无法用该方案表示。
                if (pc.parity_chunks > 1)
                {
                    fprintf(stderr, "Pool %u has invalid parity_chunks (must be 1), skipping pool\n", pool_id);
                    continue;
                }
                // 允许省略或填写零，统一补成一个异或校验块。
                pc.parity_chunks = 1;
            }
            // 通用纠删码至少有一个校验块，并且至少留下两个数据块。
            if (pc.scheme == POOL_SCHEME_EC &&
                (pc.parity_chunks < 1 || pc.parity_chunks > pc.pg_size-2))
            {
                fprintf(stderr, "Pool %u has invalid parity_chunks (must be between 1 and pg_size-2), skipping pool\n", pool_id);
                continue;
            }
            // PG MinSize
            // 读取允许 PG 工作所要求的最小成员数量。
            pc.pg_minsize = pool_item.second["pg_minsize"].uint64_value();
            // 最小成员数须落在组宽以内，纠删码还不能低于数据分块数。
            if (pc.pg_minsize < 1 || pc.pg_minsize > pc.pg_size ||
                (pc.scheme == POOL_SCHEME_XOR || pc.scheme == POOL_SCHEME_EC) &&
                pc.pg_minsize < (pc.pg_size-pc.parity_chunks))
            {
                fprintf(stderr, "Pool %u has invalid pg_minsize, skipping pool\n", pool_id);
                continue;
            }
            // PG Count
            // 这里读取期望数量，实际可映射数量要等布局键校验完成。
            pc.pg_count = pool_item.second["pg_count"].uint64_value();
            // 目标 PG 数为零的池无法建立正常映射。
            if (pc.pg_count < 1)
            {
                fprintf(stderr, "Pool %u has invalid pg_count, skipping pool\n", pool_id);
                continue;
            }
            // Max OSD Combinations
            // 池可以限制生成布局时考虑的 OSD 组合总数。
            pc.max_osd_combinations = pool_item.second["max_osd_combinations"].uint64_value();
            // 未指定组合上限时保留一万个候选名额。
            if (!pc.max_osd_combinations)
                pc.max_osd_combinations = 10000;
            // 显式配置的一至九十九个候选不足以通过池参数校验。
            if (pc.max_osd_combinations > 0 && pc.max_osd_combinations < 100)
            {
                fprintf(stderr, "Pool %u has invalid max_osd_combinations (must be at least 100), skipping pool\n", pool_id);
                continue;
            }
            // Data Block Size
            // 先以宽整数读取块字节数，在写入较窄字段前检查范围。
            uint64_t data_block_size = pool_item.second["block_size"].uint64_value();
            // 池没有覆盖块大小时继承已加载的全局值。
            if (!data_block_size)
                data_block_size = global_block_size;
            // 块大小须为范围内的二次幂，非副本布局的整组字节数还须能用 32 位表示。
            if ((data_block_size & (data_block_size-1)) ||
                data_block_size < MIN_DATA_BLOCK_SIZE || data_block_size > MAX_DATA_BLOCK_SIZE ||
                pc.scheme != POOL_SCHEME_REPLICATED && data_block_size*pc.pg_size > UINT32_MAX)
            {
                fprintf(stderr, "Pool %u has invalid block_size (must be a power of two between %u and %u; must not exceed 2^32-1 when multiplied by pg_size), skipping pool\n",
                    pool_id, MIN_DATA_BLOCK_SIZE, MAX_DATA_BLOCK_SIZE);
                continue;
            }
            // 通过范围校验后再保存实际使用的块大小。
            pc.data_block_size = data_block_size;
            // Bitmap Granularity
            // 位图粒度表示一个位覆盖多少字节。
            pc.bitmap_granularity = pool_item.second["bitmap_granularity"].uint64_value();
            // 池级粒度为零时使用全局设置。
            if (!pc.bitmap_granularity)
                pc.bitmap_granularity = global_bitmap_granularity;
            // 每个块必须能拆成整数个位图单位，且粒度不能为零。
            if (!pc.bitmap_granularity || pc.data_block_size % pc.bitmap_granularity)
            {
                fprintf(stderr, "Pool %u has invalid bitmap_granularity (must divide block_size), skipping pool\n", pool_id);
                continue;
            }
            // Scrub Interval
            // 将配置中的巡检时长转为秒，供 OSD 计算下次巡检时间。
            pc.scrub_interval = parse_time(pool_item.second["scrub_interval"].string_value());
            if (!pc.scrub_interval)
                pc.scrub_interval = 0;
            // Mark pool as VitastorFS pool (disable per-inode stats and block volume creation)
            // 优先兼容旧版文件系统专用池标记。
            pc.used_for_app = pool_item.second["used_for_fs"].as_string();
            // 将旧文件系统名称转换为通用应用标识。
            if (pc.used_for_app != "")
                pc.used_for_app = "fs:"+pc.used_for_app;
            else
                // 没有旧版标记时直接采用通用应用配置。
                pc.used_for_app = pool_item.second["used_for_app"].as_string();
            // Create group permission
            // 保留创建镜像时需要核对的用户组。
            pc.creator_group = pool_item.second["creator_group"].string_value();
            // Local Read Configuration
            // 将池的读位置偏好转换为请求选址使用的常量。
            std::string local_reads = pool_item.second["local_reads"].string_value();
            // 就近读取需要结合拓扑和节点距离选择候选。
            if (local_reads == "nearest")
                pc.local_reads = POOL_LOCAL_READ_NEAREST;
            // 随机策略允许在候选读取位置间分散请求。
            else if (local_reads == "random")
                pc.local_reads = POOL_LOCAL_READ_RANDOM;
            // 未配置或明确指定主节点时沿用主节点读取。
            else if (local_reads == "" || local_reads == "primary")
                pc.local_reads = POOL_LOCAL_READ_PRIMARY;
            else
            {
                // 未知读策略回退到主节点，仍保留该池的其他有效参数。
                pc.local_reads = POOL_LOCAL_READ_PRIMARY;
                fprintf(stderr, "Warning: Pool %u has invalid local_reads, using 'primary'\n", pool_id);
            }
            // Immediate Commit Mode
            // 池级字符串无法识别时取全部立即提交，字段非字符串时才继承全局策略。
            pc.immediate_commit = pool_item.second["immediate_commit"].is_string()
                ? parse_immediate_commit(pool_item.second["immediate_commit"].string_value(), IMMEDIATE_ALL)
                : global_immediate_commit;
            // PG Stripe Size
            // 读取对象偏移映射到 PG 时使用的条带字节数。
            pc.pg_stripe_size = pool_item.second["pg_stripe_size"].uint64_value();
            // 副本只算一份数据，纠删码按去掉校验角色后的数据宽度计算。
            uint64_t min_stripe_size = pc.data_block_size * (pc.scheme == POOL_SCHEME_REPLICATED ? 1 : (pc.pg_size-pc.parity_chunks));
            // 条带过小或未指定时至少覆盖一组完整数据分块。
            if (pc.pg_stripe_size < min_stripe_size)
                pc.pg_stripe_size = min_stripe_size;
            // Save
            // 从旧记录接回由布局键和 OSD 本地流程维护的字段。
            auto & old_pc = this->pool_config[pool_id];
            // 新的期望 PG 数不能直接取代布局已经确认的实际数量。
            pc.real_pg_count = old_pc.real_pg_count;
            // 保留当前对象映射正在使用的 PG 数和条带宽度。
            pc.applied_pg_count = old_pc.applied_pg_count;
            pc.applied_pg_stripe_size = old_pc.applied_pg_stripe_size;
            // 正在进行的块存储重分片仍需通过原上下文继续。
            pc.reshard_state = old_pc.reshard_state;
            // 将旧 PG 表移到新记录，使独立到达的状态和历史不丢失。
            std::swap(pc.pg_config, old_pc.pg_config);
            // 新参数和保留的运行数据准备齐全后一起替换池记录。
            std::swap(this->pool_config[pool_id], pc);
            auto & parsed_cfg = this->pool_config[pool_id];
            // 只有完整通过上述校验的池才重新标记为存在。
            parsed_cfg.exists = true;
            // 池宽度可能已变，逐个复核继承下来的目标集合。
            for (auto & pg_item: parsed_cfg.pg_config)
            {
                // 目标角色数量与新组宽不一致时无法按当前布局启用。
                if (pg_item.second.target_set.size() != parsed_cfg.pg_size)
                {
                    fprintf(stderr, "Pool %u PG %u configuration is invalid: osd_set size %zu != pool pg_size %ju\n",
                        pool_id, pg_item.first, pg_item.second.target_set.size(), parsed_cfg.pg_size);
                    // 先暂停此 PG，等待后续布局键提供匹配的成员表。
                    pg_item.second.pause = true;
                }
            }
        }
        // 整份池表已处理完，再让订阅者核对变化和待处理的请求。
        if (on_change_pool_config_hook)
        {
            on_change_pool_config_hook();
        }
    }
    // 新旧两种布局键都包含各池的目标 PG 成员和回填限制。
    else if (key == etcd_prefix+"/pg/config" || key == etcd_prefix+"/config/pgs")
    {
        // 新键出现或删除都会改变后续旧键是否可以生效。
        if (key == etcd_prefix+"/pg/config")
        {
            // 非空新键取得优先权，删除新键后解除对旧键的屏蔽。
            new_pg_config = !value.is_null();
        }
        // 已有新版布局时忽略旧键，不能让它重置当前布局标志。
        else if (new_pg_config)
        {
            // Ignore old key if the new one is present
            return;
        }
        // 先把本轮报告回填空间不足的池标在第二位，保留低位旧状态。
        for (auto & pool_id_json: value["backfillfull_pools"].array_items())
        {
            auto pool_id = pool_id_json.uint64_value();
            // 仅在已有池记录中查找，避免回填列表凭空创建池。
            auto pool_it = this->pool_config.find(pool_id);
            // 未知池没有可更新的本地回填状态。
            if (pool_it != this->pool_config.end())
            {
                // 按位合并新标志，使重复池号也只记录一次。
                pool_it->second.backfillfull |= 2;
            }
        }
        // 所有已有池都要参与核对，包括本轮已退出回填限制的池。
        for (auto & pool_item: this->pool_config)
        {
            // 先取消旧布局的存在标志，保留由其他键维护的历史与运行状态。
            for (auto & pg_item: pool_item.second.pg_config)
            {
                pg_item.second.config_exists = false;
            }
            // 3 = was 1 and became 1, 0 = was 0 and became 0
            // 二进制 10 和 01 分别表示进入和退出限制，只有这两种情况需要通知。
            if (pool_item.second.backfillfull == 2 || pool_item.second.backfillfull == 1)
            {
                // OSD 可据此重新安排恢复，调用时新旧标志尚未合并为稳态。
                if (on_change_backfillfull_hook)
                    on_change_backfillfull_hook(pool_item.first);
            }
            // 将本轮标志移入低位，为下一次布局比较保存当前值。
            pool_item.second.backfillfull = pool_item.second.backfillfull >> 1;
        }
        // 遍历布局中各池的 PG 字典，重新建立有效配置集合。
        for (auto & pool_item: value["items"].object_items())
        {
            pool_id_t pool_id;
            char null_byte = 0;
            // 读取数字池号并检查是否带有多余后缀。
            int scanned = sscanf(pool_item.first.c_str(), "%u%c", &pool_id, &null_byte);
            // 池号无效时跳过该池下全部 PG，避免写入错误的编号空间。
            if (scanned != 1 || !pool_id || pool_id >= POOL_ID_MAX)
            {
                fprintf(stderr, "Pool ID %s is invalid in PG configuration (must be a number less than 0x%x), skipping pool\n", pool_item.first.c_str(), POOL_ID_MAX);
                continue;
            }
            // 池内每个键对应一个目标 PG，单个坏键不阻断后续解析。
            for (auto & pg_item: pool_item.second.object_items())
            {
                pg_num_t pg_num = 0;
                // 读取池内编号并检测尾随字符，连续性留到整批完成后检查。
                int scanned = sscanf(pg_item.first.c_str(), "%u%c", &pg_num, &null_byte);
                // 编号从一开始，零或带后缀的键不能作为 PG 编号。
                if (scanned != 1 || !pg_num)
                {
                    fprintf(stderr, "Bad key in pool %u PG configuration: %s (must be a number), skipped\n", pool_id, pg_item.first.c_str());
                    continue;
                }
                // 按池号和 PG 号复用已有条目，允许布局与状态分批到达。
                auto & parsed_cfg = this->pool_config[pool_id].pg_config[pg_num];
                // 确认本轮布局包含此 PG，后面还需整池检查编号。
                parsed_cfg.config_exists = true;
                // 先采用监视器的暂停决定，成员数量错误时还会强制暂停。
                parsed_cfg.pause = pg_item.second["pause"].bool_value();
                // 记录目标主节点，当前实际主节点仍由状态键控制。
                parsed_cfg.primary = pg_item.second["primary"].uint64_value();
                // 本轮成员表完整覆盖上次布局，不沿用任何旧角色位置。
                parsed_cfg.target_set.clear();
                // 按发布顺序逐个追加角色，零占位也不能过滤或重排。
                for (auto & pg_osd: pg_item.second["osd_set"].array_items())
                {
                    parsed_cfg.target_set.push_back(pg_osd.uint64_value());
                }
                // 目标位置数必须与池定义的角色总数一致。
                if (parsed_cfg.target_set.size() != pool_config[pool_id].pg_size)
                {
                    fprintf(stderr, "Pool %u PG %u configuration is invalid: osd_set size %zu != pool pg_size %ju\n",
                        pool_id, pg_num, parsed_cfg.target_set.size(), pool_config[pool_id].pg_size);
                    // 宽度不符只强制暂停，条目仍参与后面的编号检查。
                    parsed_cfg.pause = true;
                }
            }
        }
        // 所有布局项写入后，分别核算每个池可用于映射的实际 PG 数。
        for (auto & pool_item: this->pool_config)
        {
            // 每个池独立从一开始期待连续编号。
            int n = 0;
            // 有序表中还可能有仅存历史或运行状态的条目。
            for (auto pg_it = pool_item.second.pg_config.begin(); pg_it != pool_item.second.pg_config.end(); pg_it++)
            {
                // 短路条件保证仅对有布局的 PG 递增计数，遇到缺号即判整池无效。
                if (pg_it->second.config_exists && pg_it->first != ++n)
                {
                    fprintf(
                        stderr, "Invalid pool %u PG configuration: PG numbers don't cover whole 1..%zu range\n",
                        pool_item.second.id, pool_item.second.pg_config.size()
                    );
                    // 从头撤销该池所有布局标志，不能只使用断档前的连续部分。
                    for (pg_it = pool_item.second.pg_config.begin(); pg_it != pool_item.second.pg_config.end(); pg_it++)
                    {
                        pg_it->second.config_exists = false;
                    }
                    // 将实际数量归零并停止本池检查，其他池仍独立处理。
                    n = 0;
                    break;
                }
            }
            // 发布通过连续性检查的数量，可能与目标 pg_count 不同。
            pool_item.second.real_pg_count = n;
        }
        // 各池实际数量都已更新，客户端此时可判断哪些请求需要重新切片。
        if (on_change_pg_config_hook)
        {
            on_change_pg_config_hook();
        }
    }
    // 历史键补充成员协商所需的旧集合、代次和巡检计划。
    else if (key.substr(0, etcd_prefix.length()+12) == etcd_prefix+"/pg/history/")
    {
        // <etcd_prefix>/pg/history/%d/%d
        pool_id_t pool_id = 0;
        pg_num_t pg_num = 0;
        char null_byte = 0;
        // 从历史目录后的两段提取池号与 PG 号，并检测额外后缀。
        int scanned = sscanf(key.c_str() + etcd_prefix.length()+12, "%u/%u%c", &pool_id, &pg_num, &null_byte);
        // 路径不完整、池号越界或 PG 号为零时不触碰缓存。
        if (scanned != 2 || !pool_id || pool_id >= POOL_ID_MAX || !pg_num)
        {
            fprintf(stderr, "Bad etcd key %s, ignoring\n", key.c_str());
        }
        else
        {
            // 即使目标布局尚未到达，也可先按编号保存历史。
            auto & pg_cfg = this->pool_config[pool_id].pg_config[pg_num];
            // 新历史完整替换旧集合，空值事件也会清掉原成员信息。
            pg_cfg.target_history.clear();
            pg_cfg.all_peers.clear();
            // 区分历史键存在但内容为空和整个历史键已删除。
            pg_cfg.history_exists = !value.is_null();
            // Refuse to start PG if any set of the <osd_sets> has no live OSDs
            // 每个历史集合独立整理，保留不同历史布局之间的边界。
            for (auto & hist_item: value["osd_sets"].array_items())
            {
                // 临时数组只收集本组实际出现的 OSD。
                std::vector<osd_num_t> history_set;
                // 逐个读取历史角色，将成员关系转换成有序集合。
                for (auto & pg_osd: hist_item.array_items())
                {
                    osd_num_t pg_osd_num = pg_osd.uint64_value();
                    // 零表示空位置，不作为可参与协商的历史节点。
                    if (pg_osd_num != 0)
                    {
                        // 在已排序的本组成员中查找插入位置。
                        auto it = std::lower_bound(history_set.begin(), history_set.end(), pg_osd_num);
                        // 相同 OSD 在一组中只保留一次。
                        if (it == history_set.end() || *it != pg_osd_num)
                            history_set.insert(it, pg_osd_num);
                    }
                }
                // 用整理后的成员向量比较整组，使顺序不同的相同集合可合并。
                auto it = std::lower_bound(pg_cfg.target_history.begin(), pg_cfg.target_history.end(), history_set);
                // 只有此前没有相同成员集合时才加入历史列表。
                if (it == pg_cfg.target_history.end() || *it != history_set)
                    pg_cfg.target_history.insert(it, history_set);
            }
            // Include these additional OSDs when peering the PG
            // 另行收集参与成员协商的额外节点，不混入某一轮历史布局。
            for (auto pg_osd: value["all_peers"].array_items())
            {
                osd_num_t pg_osd_num = pg_osd.uint64_value();
                // 额外节点列表同样排除无实际节点的零编号。
                if (pg_osd_num != 0)
                {
                    // 在现有额外节点中定位编号，维持升序。
                    auto it = std::lower_bound(pg_cfg.all_peers.begin(), pg_cfg.all_peers.end(), pg_osd_num);
                    // 重复出现的节点无需再次加入协商列表。
                    if (it == pg_cfg.all_peers.end() || *it != pg_osd_num)
                        pg_cfg.all_peers.insert(it, pg_osd_num);
                }
            }
            // Read epoch
            // OSD 用已发布代次判断等待历史确认的写入能否恢复。
            pg_cfg.epoch = value["epoch"].uint64_value();
            // Next scrub timestamp (0 or empty = scrub is not needed)
            // 保存下次巡检的秒级时间戳，删除历史时随空值归零。
            pg_cfg.next_scrub = value["next_scrub"].uint64_value();
            // 所有历史字段就绪后再通知 OSD 检查对应 PG 的等待队列。
            if (on_change_pg_history_hook != NULL)
            {
                on_change_pg_history_hook(pool_id, pg_num);
            }
        }
    }
    // 运行状态键提供实际主节点和状态位，独立于目标布局。
    else if (key.substr(0, etcd_prefix.length()+10) == etcd_prefix+"/pg/state/")
    {
        // <etcd_prefix>/pg/state/%d/%d
        pool_id_t pool_id = 0;
        pg_num_t pg_num = 0;
        char null_byte = 0;
        // 在状态目录后精确读取池号和 PG 号。
        int scanned = sscanf(key.c_str() + etcd_prefix.length()+10, "%u/%u%c", &pool_id, &pg_num, &null_byte);
        // 无法唯一定位合法 PG 时只报告异常，不修改本地状态。
        if (scanned != 2 || !pool_id || pool_id >= POOL_ID_MAX || !pg_num)
        {
            fprintf(stderr, "Bad etcd key %s, ignoring\n", key.c_str());
        }
        // 空值来自真实删除或重载补偿，均表示已没有当前状态。
        else if (value.is_null())
        {
            auto & pg_cfg = this->pool_config[pool_id].pg_config[pg_num];
            // 清空前先保存旧主节点，供上层识别此次主节点变化。
            auto prev_primary = pg_cfg.cur_primary;
            // 撤销状态存在标志，布局和历史仍可能保留。
            pg_cfg.state_exists = false;
            // 旧主节点和运行状态不能继续用于请求路由。
            pg_cfg.cur_primary = 0;
            pg_cfg.cur_state = 0;
            // 清除已删除状态对应的版本，后续新状态会重新赋值。
            pg_cfg.cur_state_rev = 0;
            // 让订阅者在当前主节点已清零后重新检查等待中的操作。
            if (on_change_pg_state_hook)
            {
                on_change_pg_state_hook(pool_id, pg_num, prev_primary);
            }
        }
        else
        {
            // 按编号取得运行状态的存放位置，保留其他来源写入的字段。
            auto & pg_cfg = this->pool_config[pool_id].pg_config[pg_num];
            // 保存替换前的主节点编号，通知时可与新值对照。
            auto prev_primary = pg_cfg.cur_primary;
            // 非空记录即标记为已见，后面的异常组合检查只告警。
            pg_cfg.state_exists = true;
            // 取状态发布者报告的当前主节点，不使用布局中的目标值替代。
            osd_num_t cur_primary = value["primary"].uint64_value();
            // 每次从零重建状态位，避免残留上次已经消失的标志。
            int state = 0;
            // 一个 PG 可同时报告多个状态名，逐项转换为位掩码。
            for (auto & e: value["state"].array_items())
            {
                int i;
                // 在名称表中查找对应下标，用它取同位置的状态位。
                for (i = 0; i < pg_state_bit_count; i++)
                {
                    // 找到名称后合入该位并结束本次查找。
                    if (e.string_value() == pg_state_names[i])
                    {
                        state = state | pg_state_bits[i];
                        break;
                    }
                }
                // 未知名称只产生告警，不丢弃同一记录中的其他已知状态。
                if (i >= pg_state_bit_count)
                {
                    fprintf(stderr, "Unexpected pool %u PG %u state keyword in etcd: %s\n", pool_id, pg_num, e.dump().c_str());
                }
            }
            // 检查主节点、数组和状态位是否有效，离线或协商中状态应单独出现。
            // 不完整状态还可与无效对象标志并存，异常组合也会继续写入缓存。
            if (!cur_primary || !value["state"].is_array() || !state ||
                (state & PG_OFFLINE) && state != PG_OFFLINE ||
                (state & PG_PEERING) && state != PG_PEERING ||
                (state & PG_INCOMPLETE) && state != PG_INCOMPLETE && state != (PG_INCOMPLETE|PG_HAS_INVALID))
            {
                fprintf(stderr, "Unexpected pool %u PG %u state in etcd: primary=%ju, state=%s\n", pool_id, pg_num, cur_primary, value["state"].dump().c_str());
            }
            // 发布解析出的主节点和状态位，即使上面的检查已发出告警。
            pg_cfg.cur_primary = cur_primary;
            pg_cfg.cur_state = state;
            // 记录状态键自身的修改版本，供启动中的主节点等待配置进度。
            pg_cfg.cur_state_rev = kv.mod_revision;
            // 每次有效路径更新都可唤起请求和列表操作，不要求主节点编号改变。
            if (on_change_pg_state_hook)
            {
                on_change_pg_state_hook(pool_id, pg_num, prev_primary);
            }
        }
    }
    // 在线节点目录提供 OSD 的存活状态和连接地址。
    else if (key.substr(0, etcd_prefix.length()+11) == etcd_prefix+"/osd/state/")
    {
        // <etcd_prefix>/osd/state/%d
        osd_num_t peer_osd = 0;
        char null_byte = 0;
        // 只接受目录后单个完整的 OSD 数字编号。
        int scanned = sscanf(key.c_str() + etcd_prefix.length()+11, "%ju%c", &peer_osd, &null_byte);
        // 零编号或附带额外字符的路径不能更新在线表。
        if (scanned != 1 || !peer_osd)
        {
            fprintf(stderr, "Bad etcd key %s, ignoring\n", key.c_str());
        }
        else
        {
            // 只有对象明确报告 up 时才把它当作当前在线节点。
            if (value.is_object() && value["state"] == "up")
            {
                // 保留完整状态对象，连接方还要读取其中的地址和端口。
                this->peer_states[peer_osd] = value;
                // 标记该节点在本次快照中已确认在线，避免收尾时误删。
                this->seen_peers.insert(peer_osd);
            }
            else
            {
                // 删除、非对象或非在线状态都撤销缓存中的连接信息。
                this->peer_states.erase(peer_osd);
            }
            // 更新在线表后通知连接管理方按节点编号重新检查连接。
            if (on_change_osd_state_hook != NULL)
            {
                on_change_osd_state_hook(peer_osd);
            }
        }
    }
    // 镜像键同时影响编号表、名称索引、本地观察者和权限缓存。
    else if (key.substr(0, etcd_prefix.length()+14) == etcd_prefix+"/config/inode/")
    {
        // <etcd_prefix>/config/inode/%d/%d
        uint64_t pool_id = 0;
        uint64_t inode_num = 0;
        char null_byte = 0;
        // 键路径把池号与池内镜像号分开保存，并要求路径在编号后结束。
        int scanned = sscanf(key.c_str() + etcd_prefix.length()+14, "%ju/%ju%c", &pool_id, &inode_num, &null_byte);
        // 两个编号均须非零，池内编号还不能占用预留给池号的高位。
        if (scanned != 2 || !pool_id || pool_id >= POOL_ID_MAX || !inode_num || (inode_num >> (64-POOL_ID_BITS)))
        {
            fprintf(stderr, "Bad etcd key %s, ignoring\n", key.c_str());
        }
        else
        {
            // 将池号写入高位，得到跨池唯一的内存索引。
            inode_num |= (pool_id << (64-POOL_ID_BITS));
            // 本轮已处理该镜像，快照结束时不再为它补发删除。
            this->unseen_inodes.erase(inode_num);
            // 在覆盖或删除之前查找旧配置，先解除旧名称绑定。
            auto it = this->inode_config.find(inode_num);
            // 只有已有且具名的镜像才需要维护旧名称索引。
            if (it != this->inode_config.end() && it->second.name != "")
            {
                // 按旧名称查回当前绑定，此处依赖具名记录已有对应索引。
                auto n_it = this->inode_by_name.find(it->second.name);
                // 名称已转给其他镜像时不能撤销新绑定。
                if (n_it->second == inode_num)
                {
                    // 移除仍指向本编号的名称，后续插入会按新名称重新登记。
                    this->inode_by_name.erase(n_it);
                    // 同一个名称可能有多个观察者，需要逐个解除旧副本。
                    for (auto w: watches)
                    {
                        // 只清空关注旧名称的句柄，其他观察者不受影响。
                        if (w->name == it->second.name)
                        {
                            // 保留观察登记但清空配置，此处不直接调用句柄回调。
                            w->cfg = { 0 };
                        }
                    }
                }
            }
            // 非对象值按删除处理，与对象内部的 deleted 标记分开。
            if (!value.is_object())
            {
                // 先通知上层使镜像及后代缓存失效，此时编号表尚未执行删除。
                if (on_inode_change_hook != NULL)
                {
                    on_inode_change_hook(inode_num, true);
                }
                // 只有编号表中仍有该镜像时才改写共享权限版本。
                if (this->inode_config.find(inode_num) != this->inode_config.end())
                {
                    // 使依赖旧镜像配置的缓存权限在下次检查时重新计算。
                    user_perm_cache_revision = kv.mod_revision;
                }
                // 撤销完整编号对应的元数据，后续查询将无法命中。
                this->inode_config.erase(inode_num);
            }
            else
            {
                // 将值与键编号、修改版本合成配置，再发布到索引并通知观察者。
                insert_inode_config(deserialize_inode_cfg(inode_num, kv.value, kv.mod_revision));
            }
        }
    }
    // 节点拓扑单独更新，不必等待池布局重新发布。
    else if (key == etcd_prefix+"/config/node_placement")
    {
        // <etcd_prefix>/config/node_placement
        // 整体替换拓扑，删除事件的空值也会覆盖旧内容。
        node_placement = value;
        // 通知客户端清除基于旧拓扑计算的节点和本机距离缓存。
        if (on_change_node_placement_hook)
            on_change_node_placement_hook();
    }
    // 用户配置改变共享组成员关系及其派生的镜像权限。
    else if (key.substr(0, etcd_prefix.length()+13) == etcd_prefix+"/config/user/")
    {
        // <etcd_prefix>/config/user/<username>
        // 用户目录之后的路径作为用户名，与连接身份使用同一索引。
        auto name = key.substr(etcd_prefix.length()+13);
        // 取得表内共享指针的引用，便于新建对象或原地更新旧对象。
        auto & inf = user_info[name];
        // 删除和其他非对象值都撤销当前用户配置。
        if (!value.is_object())
        {
            // 其他连接仍可能持有共享对象，先撤销其中的组和权限缓存。
            if (inf)
            {
                inf->groups.clear();
                inf->perm_cache.clear();
            }
            // 再从用户名表移除，后续查询不再返回原登记对象。
            user_info.erase(name);
        }
        else
        {
            // 首次见到该用户时创建共享对象，后续更新保持对象身份不变。
            if (!inf)
            {
                inf = std::make_shared<user_info_t>();
                // 用户名还用于直接匹配镜像所有者。
                inf->name = name;
            }
            // 组列表以本轮配置为准，先移除已经撤销的旧成员关系。
            inf->groups.clear();
            // 遍历本次提供的全部组名，集合自然合并重复项。
            for (auto & group: value["groups"].array_items())
            {
                // 空组名不授予任何组权限。
                if (group.string_value() != "")
                    inf->groups.insert(group.string_value());
            }
            // 即使镜像版本未变，组变动也要求该用户重新计算所有访问级别。
            inf->perm_cache.clear();
        }
    }
}

// 解析立即提交策略，保留调用方对未识别值的缺省选择。
uint32_t etcd_state_client_t::parse_immediate_commit(const std::string & immediate_commit_str, uint32_t default_value)
{
    // 分别识别全部、小写入和不立即提交，其他字符串返回传入的缺省值。
    return (immediate_commit_str == "all" ? IMMEDIATE_ALL :
        (immediate_commit_str == "small" ? IMMEDIATE_SMALL :
        (immediate_commit_str == "none" ? IMMEDIATE_NONE : default_value)));
}

// 将配置中的编码方案名归一化为布局校验使用的常量。
uint32_t etcd_state_client_t::parse_scheme(const std::string & scheme)
{
    // 副本布局的多个角色保存同一份逻辑数据。
    if (scheme == "replicated")
        return POOL_SCHEME_REPLICATED;
    // 异或方案在池校验阶段固定使用一个校验角色。
    else if (scheme == "xor")
        return POOL_SCHEME_XOR;
    // 兼容旧名称 jerasure，与 ec 采用相同的纠删码校验规则。
    else if (scheme == "ec" || scheme == "jerasure")
        return POOL_SCHEME_EC;
    // 返回零让池解析方明确跳过未知编码。
    return 0;
}

// 将镜像元数据发布到本地索引，并按名称及编号先后通知使用者。
void etcd_state_client_t::insert_inode_config(const inode_config_t & cfg)
{
    // 按完整编号取得旧记录或建立空记录，先比较版本再覆盖。
    auto & cfg_ref = this->inode_config[cfg.num];
    // 同版本重放无需再次改写共享权限缓存标记。
    if (cfg_ref.mod_revision != cfg.mod_revision)
    {
        // 以此次镜像修改版本标识新的权限判定依据。
        user_perm_cache_revision = cfg.mod_revision;
    }
    // 先更新编号表，使后续观察回调能够查到新配置。
    cfg_ref = cfg;
    // 无名镜像只更新编号表，不建立空名称绑定。
    if (cfg.name != "")
    {
        // 名称重新绑定时，以本次发布的镜像编号为准。
        this->inode_by_name[cfg.name] = cfg.num;
        // 遍历所有观察句柄，同一名称可以有多个独立订阅者。
        for (auto w: watches)
        {
            // 观察按名称匹配，因此同名换号也会更新句柄。
            if (w->name == cfg.name)
            {
                // 在调用观察者之前替换副本，保证回调读取到本次配置。
                w->cfg = cfg;
                // 未安装回调的句柄仍可通过直接读取副本取得更新。
                if (w->callback)
                    w->callback(w);
            }
        }
    }
    // 按名观察处理完后，通知按编号维护父链等缓存的调用方。
    if (on_inode_change_hook != NULL)
    {
        // 假表示新增或更新，删除由独立分支传入真。
        on_inode_change_hook(cfg.num, false);
    }
}

// 注册本地镜像名称观察，直接返回当前缓存快照和后续更新句柄。
inode_watch_t* etcd_state_client_t::watch_inode(std::string name)
{
    // 每次登记独立分配句柄，由关闭入口或状态客户端析构时释放。
    inode_watch_t *watch = new inode_watch_t;
    watch->name = name;
    // 即使镜像尚不存在也保留登记，以便接收之后的同名配置。
    watches.push_back(watch);
    // 通过名称索引取得当前绑定的完整镜像编号。
    auto it = inode_by_name.find(name);
    // 名称已存在时填充初始副本，未命中时保留空配置。
    if (it != inode_by_name.end())
    {
        watch->cfg = inode_config[it->second];
    }
    // 返回登记句柄即可读取初值，不需为该名称再建一条 etcd 订阅。
    return watch;
}

// 结束一次名称观察并释放该次登记返回的句柄。
void etcd_state_client_t::close_watch(inode_watch_t* watch)
{
    // 按指针查找具体登记，不能按名称误删其他同名观察者。
    for (int i = 0; i < watches.size(); i++)
    {
        // 命中后只移除当前句柄并停止遍历。
        if (watches[i] == watch)
        {
            watches.erase(watches.begin()+i, watches.begin()+i+1);
            break;
        }
    }
    // 无论列表是否命中都会释放传入指针，调用方必须保证只关闭一次。
    delete watch;
}

// 构造镜像配置键的 JSON 值，编号及修改版本由键和事务另行表达。
json11::Json::object etcd_state_client_t::serialize_inode_cfg(inode_config_t *cfg)
{
    // 名称与逻辑容量始终写出，容量按字节保存。
    json11::Json::object new_cfg = json11::Json::object {
        { "name", cfg->name },
        { "size", cfg->size },
    };
    // 只有存在父引用时才编码父镜像位置。
    if (cfg->parent_id)
    {
        // 同池父镜像可由子镜像推断池号，跨池才需单独写出。
        if (INODE_POOL(cfg->num) != INODE_POOL(cfg->parent_id))
            new_cfg["parent_pool"] = (uint64_t)INODE_POOL(cfg->parent_id);
        // 父编号字段只保存池内部分，避免重复编码高位池号。
        new_cfg["parent_id"] = (uint64_t)INODE_NO_POOL(cfg->parent_id);
    }
    // 空密钥配置不写入值，非空时保留原文本或外部引用。
    if (!cfg->enc_key.empty())
    {
        new_cfg["enc_key"] = cfg->enc_key;
    }
    // 只读属性为真时才写出，缺省读取为可写属性。
    if (cfg->readonly)
    {
        new_cfg["readonly"] = true;
    }
    // 保留逻辑删除标记，实际删除配置键由调用方另行决定。
    if (cfg->deleted)
    {
        new_cfg["deleted"] = true;
    }
    // 指定了所有者时写出直接授权的用户名。
    if (!cfg->owner.empty())
    {
        new_cfg["owner"] = cfg->owner;
    }
    // 非空所有者组可授予组成员读写级别。
    if (!cfg->owner_group.empty())
    {
        new_cfg["owner_group"] = cfg->owner_group;
    }
    // 单独保存只读组，避免与所有者组的访问级别混淆。
    if (!cfg->reader_group.empty())
    {
        new_cfg["reader_group"] = cfg->reader_group;
    }
    // 附加元数据仅在类型为对象时随配置写回。
    if (cfg->meta.is_object())
    {
        new_cfg["meta"] = cfg->meta;
    }
    // 返回供调用方编码并提交的值，此处尚未修改 etcd。
    return new_cfg;
}

// 将镜像键值恢复为内存配置，兼容完整父编号和分开保存的父池号。
inode_config_t etcd_state_client_t::deserialize_inode_cfg(uint64_t inode_num, json11::Json value, uint64_t mod_revision)
{
    // 先读取父镜像编号，零表示不建立父链。
    inode_t parent_inode_num = value["parent_id"].uint64_value();
    // 只有非零且高位尚无池号的父编号需要补齐，已有完整编号直接沿用。
    if (parent_inode_num && !INODE_POOL(parent_inode_num))
    {
        // 新格式可用独立字段指定父镜像所在池。
        uint64_t parent_pool_id = value["parent_pool"].uint64_value();
        // 未指定父池时默认与当前镜像同池。
        if (!parent_pool_id)
            parent_inode_num = INODE_WITH_POOL(INODE_POOL(inode_num), parent_inode_num);
        // 显式父池超过高位编码范围时放弃该父引用。
        else if (parent_pool_id >= POOL_ID_MAX)
        {
            fprintf(
                stderr, "Inode %u/%ju parent_pool value is invalid, ignoring parent setting\n",
                INODE_POOL(inode_num), INODE_NO_POOL(inode_num)
            );
            // 只清除无效父关系，仍继续加载镜像自身的其他属性。
            parent_inode_num = 0;
        }
        else
            // 将合法的跨池编号写进父镜像编号的高位。
            parent_inode_num |= parent_pool_id << (64-POOL_ID_BITS);
    }
    std::string enc_key;
    // 没有密钥字段时保持空串，存在时再检查其表示格式。
    if (!value["enc_key"].is_null())
    {
        enc_key = value["enc_key"].string_value();
        // Vault 前缀表示外部引用，其他文本须满足规定的十六进制长度和字符要求。
        if (enc_key.substr(0, strlen(VAULT_KEY_PREFIX)) != VAULT_KEY_PREFIX &&
            (enc_key.size() != 2*AES_256_XTS_KEY_SIZE || !ishexstr(enc_key)))
        {
            // 格式错误时丢弃该字段，继续构造其余镜像元数据。
            enc_key = "";
            fprintf(stderr, "Inode %u/%ju has invalid enc_key, should be %u bit hex string or Vault key reference\n",
                INODE_POOL(inode_num), INODE_NO_POOL(inode_num), AES_256_XTS_KEY_SIZE);
        }
    }
    // 组合路径中的编号、值中的属性及网关返回的版本，交给索引更新入口。
    return (inode_config_t){
        // 完整镜像编号来自配置键，不能由值中的同名字段覆盖。
        .num = inode_num,
        .name = value["name"].string_value(),
        // 逻辑容量直接按字节读取，无需再乘块大小。
        .size = value["size"].uint64_value(),
        // 父链使用已经补齐池号并检查过的完整编号。
        .parent_id = parent_inode_num,
        // 分开保留只读和逻辑删除属性，缺失时均取假。
        .readonly = value["readonly"].bool_value(),
        .deleted = value["deleted"].bool_value(),
        // 转交格式检查后的密钥文本或外部引用。
        .enc_key = std::move(enc_key),
        // 保存所有者和两类授权组，供后续按用户计算访问级别。
        .owner = value["owner"].string_value(),
        .owner_group = value["owner_group"].string_value(),
        .reader_group = value["reader_group"].string_value(),
        // 附加元数据读取时保持原 JSON 值。
        .meta = value["meta"],
        // 绑定此次键修改版本，插入时据此判断权限缓存是否需要失效。
        .mod_revision = mod_revision,
    };
}

// 让调用方判断是否配置了可供集群状态客户端使用的端点。
int etcd_state_client_t::address_count()
{
    // 相加的是去重后的配置地址数，域名解析出的多个 IP 不重复计入。
    return etcd_addresses.size() + etcd_local.size();
}
