// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "osd.h"
#include "str_util.h"
#include "etcd_state_client_http.h"
#include "http_client.h"
#include "osd_rmw.h"
#include "addr_util.h"

// Startup sequence:
//   Start etcd watcher -> Load global OSD configuration -> Bind socket -> Acquire lease -> Report&lock OSD state
//   -> Load PG config -> Report&lock PG states -> Load peers -> Connect to peers -> Peer PGs
// Event handling
//   Wait for PG changes -> Start/Stop PGs when requested
//   Peer connection is lost -> Reload connection data -> Try to reconnect
// 按是否配置 etcd 选择启动路径，并为主副本安排周期同步。
void osd_t::init_cluster()
{
    // 没有集群状态服务地址时，跳过租约注册和配置订阅。
    if (!st_cli->address_count())
    {
        // 本地启动无需在块存储就绪后续接 etcd 注册流程。
        init_blockstore(NULL);
        if (run_primary)
        {
            // Test version of clustering code with 1 pool, 1 PG and 2 peers
            // Example: peers = 2:127.0.0.1:11204,3:127.0.0.1:11205
            std::string peerstr = config["peers"].string_value();
            while (peerstr.size())
            {
                int pos = peerstr.find(',');
                parse_test_peer(pos < 0 ? peerstr : peerstr.substr(0, pos));
                peerstr = pos < 0 ? std::string("") : peerstr.substr(pos+1);
            }
            if (st_cli->peer_states.size() < 2)
            {
                throw std::runtime_error("run_primary requires at least 2 peers");
            }
            pgs[{ 1, 1 }] = (pg_t){
                .state = PG_PEERING,
                .scheme = POOL_SCHEME_XOR,
                .pg_cursize = 0,
                .pg_size = 3,
                .pg_minsize = 2,
                .pg_data_size = 2,
                .pool_id = 1,
                .pg_num = 1,
                .target_set = { 1, 2, 3 },
                .cur_set = { 0, 0, 0 },
            };
            st_cli->pool_config[1] = (pool_config_t){
                .exists = true,
                .id = 1,
                .name = "testpool",
                .scheme = POOL_SCHEME_XOR,
                .pg_size = 3,
                .pg_minsize = 2,
                .pg_count = 1,
                .real_pg_count = 1,
                .applied_pg_count = 1,
                .applied_pg_stripe_size = bs_block_size*2,
            };
            report_pg_state(pgs[{ 1, 1 }]);
        }
        // 无租约可等待，完成本地配置后直接建立监听。
        bind_socket();
    }
    else
    {
        st_cli->log_level = log_level;
        // 对端上线或下线时，按 OSD 编号更新连接或重新协商受影响的 PG。
        st_cli->on_change_osd_state_hook = [this](osd_num_t peer_osd) { on_change_osd_state_hook(peer_osd); };
        // 池布局变化会同时影响写请求大小上限和副本锁策略。
        st_cli->on_change_pool_config_hook = [this]() { on_change_pool_config_hook(); };
        // 池进入或解除回填空间限制时，让恢复循环重新判断可执行的工作。
        st_cli->on_change_backfillfull_hook = [this](pool_id_t pool_id) { on_change_backfillfull_hook(pool_id); };
        // 历史键回传的新 epoch 可唤醒等待该 PG 版本生效的写请求。
        st_cli->on_change_pg_history_hook = [this](pool_id_t pool_id, pg_num_t pg_num) { on_change_pg_history_hook(pool_id, pg_num); };
        // 等一批观察事件更新完本地缓存，再统一决定各 PG 的启停。
        st_cli->on_change_hook = [this](std::map<std::string, etcd_kv_t> & changes) { on_change_etcd_state_hook(changes); };
        // 首次取得全局配置后才能按集群参数初始化块存储。
        st_cli->on_load_config_hook = [this](json11::Json::object & cfg) { on_load_config_hook(cfg); };
        // 把本机状态键的租约校验并入读取 PG 配置的事务。
        st_cli->load_pgs_checks_hook = [this]() { return on_load_pgs_checks_hook(); };
        // 由加载结果决定应用本批放置配置还是因失去注册身份而退出。
        st_cli->on_load_pgs_hook = [this](bool success) { on_load_pgs_hook(success); };
        // 观察流需要重建时，从全局配置开始重新取得集群视图。
        st_cli->on_reload_hook = [this]() { st_cli->load_global_config(); };
        // 先标明 PG 视图尚未装载，成功回调再清除此位。
        peering_state = OSD_LOADING_PGS;
        // 所有回调就位后发起首次读取，后续注册由配置回调推进。
        st_cli->load_global_config();
    }
    // 只有启用主副本且同步周期为正时，才在这里安装同步定时器。
    if (run_primary && autosync_interval > 0)
    {
        // 配置周期以秒计，定时器使用毫秒，保存编号供重配或销毁时取消。
        autosync_timer_id = this->tfd->set_timer(autosync_interval*1000, true, [this](int timer_id)
        {
            // 由同步入口检查即时提交模式及是否已有自动同步在途。
            autosync();
        });
    }
}

void osd_t::parse_test_peer(std::string peer)
{
    // OSD_NUM:IP:PORT
    int pos1 = peer.find(':');
    int pos2 = peer.find(':', pos1+1);
    if (pos1 < 0 || pos2 < 0)
        throw new std::runtime_error("OSD peer string must be in the form OSD_NUM:IP:PORT");
    std::string addr = peer.substr(pos1+1, pos2-pos1-1);
    std::string osd_num_str = peer.substr(0, pos1);
    std::string port_str = peer.substr(pos2+1);
    osd_num_t peer_osd = strtoull(osd_num_str.c_str(), NULL, 10);
    if (!peer_osd)
        throw new std::runtime_error("Could not parse OSD peer osd_num");
    else if (st_cli->peer_states.find(peer_osd) != st_cli->peer_states.end())
        throw std::runtime_error("Same osd number "+std::to_string(peer_osd)+" specified twice in peers");
    int port = strtoull(port_str.c_str(), NULL, 10);
    if (!port)
        throw new std::runtime_error("Could not parse OSD peer port");
    st_cli->peer_states[peer_osd] = json11::Json::object {
        { "state", "up" },
        { "addresses", json11::Json::array { addr } },
        { "port", port },
    };
    msgr.connect_peer(peer_osd, st_cli->peer_states[peer_osd]);
}

// 在连接握手阶段核对对端存储语义，返回假会使消息层放弃这次连接。
bool osd_t::check_peer_config(osd_client_t *cl, json11::Json conf)
{
    // Check block_size, bitmap_granularity and immediate_commit of the peer
    // 三项中缺少任一项就只警告，兼容未完整通告配置的旧对端。
    if (conf["block_size"].is_null() ||
        conf["bitmap_granularity"].is_null() ||
        conf["immediate_commit"].is_null())
    {
        printf(
            "[OSD %ju] Warning: peer OSD %ju does not report block_size/bitmap_granularity/immediate_commit."
            " Is it older than 0.6.3?\n", this->osd_num, cl->osd_num
        );
    }
    else
    {
        // 只识别全部写和小写即时提交，其余取值按不保证即时提交处理。
        int peer_immediate_commit = (conf["immediate_commit"].string_value() == "all"
            ? IMMEDIATE_ALL : (conf["immediate_commit"].string_value() == "small" ? IMMEDIATE_SMALL : IMMEDIATE_NONE));
        // 本机要求全部即时提交时对端也必须全部支持，要求小写时则允许更强保证。
        if (immediate_commit == IMMEDIATE_ALL && peer_immediate_commit != IMMEDIATE_ALL ||
            immediate_commit == IMMEDIATE_SMALL && peer_immediate_commit == IMMEDIATE_NONE)
        {
            printf(
                "[OSD %ju] My immediate_commit is \"%s\", but peer OSD %ju has \"%s\". We can't work together\n",
                this->osd_num, immediate_commit == IMMEDIATE_ALL ? "all" : "small",
                cl->osd_num, conf["immediate_commit"].string_value().c_str()
            );
            // 对端提供的持久化保证不足，不能按本机策略确认写入。
            return false;
        }
        // 单块字节数不一致会使双方对同一对象的块边界理解不同。
        else if (conf["block_size"].uint64_value() != (uint64_t)this->bs_block_size)
        {
            printf(
                "[OSD %ju] My block_size is %u, but peer OSD %ju has %ju. We can't work together\n",
                this->osd_num, this->bs_block_size, cl->osd_num, conf["block_size"].uint64_value()
            );
            // 拒绝用不一致的块布局建立副本连接。
            return false;
        }
        // 每个位图位覆盖的字节数必须相同，才能按相同范围解释快照覆盖位。
        else if (conf["bitmap_granularity"].uint64_value() != (uint64_t)this->bs_bitmap_granularity)
        {
            printf(
                "[OSD %ju] My bitmap_granularity is %u, but peer OSD %ju has %ju. We can't work together\n",
                this->osd_num, this->bs_bitmap_granularity, cl->osd_num, conf["bitmap_granularity"].uint64_value()
            );
            // 位图无法按本机粒度解释时拒绝该对端。
            return false;
        }
    }
    // 在连接对象上记下对端是否接受 PG 加锁请求，未通告时取假。
    cl->enable_pg_locks = conf["features"]["pg_locks"].bool_value();
    // 保存墓碑支持能力，成员协商时据此判断能否在该组使用墓碑。
    cl->enable_tombstones = conf["features"]["tombstones"].bool_value();
    // 消息层可继续完成握手并登记可用连接。
    return true;
}

// 生成写入本机租约状态键的监听端点和角色信息。
json11::Json osd_t::get_osd_state()
{
    json11::Json::object st;
    // 状态客户端只把标为 up 的记录纳入可连接的 OSD 集合。
    st["state"] = "up";
    // 仅在唯一绑定地址为 IPv4 通配地址时展开本机网卡地址。
    if (bind_addresses.size() != 1 || bind_addresses[0] != "0.0.0.0")
        // 显式绑定的地址列表直接交给对端选路。
        st["addresses"] = bind_addresses;
    else
        // 对端无法连接通配地址，改为公布网卡上的实际地址。
        st["addresses"] = getifaddr_list();
    // 注册主机名，后续状态上报也从这份本机记录取值。
    st["host"] = gethostname_str();
    st["version"] = VITASTOR_VERSION;
    // 公布绑定成功后的实际监听端口，兼容启动时由系统分配端口。
    st["port"] = listening_port;
#ifdef WITH_RDMACM
    // 只有已经建立 RDMA CM 监听器时才发布对应端口。
    if (rdmacm_listeners.size())
        st["rdmacm_port"] = rdmacm_port;
#endif
    // 标明本机是否允许承担 PG 主副本职责。
    st["primary_enabled"] = run_primary;
    // 这里只报告是否有块存储实例，启动完成另由块存储状态判断。
    st["blockstore_enabled"] = bs ? true : false;
    return st;
}

json11::Json osd_t::get_statistics()
{
    json11::Json::object st;
    timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    uint64_t ts_diff = 0;
    if (report_stats_ts.tv_sec != 0)
        ts_diff = (ts.tv_sec - report_stats_ts.tv_sec + (ts.tv_nsec - report_stats_ts.tv_nsec) / 1000000000);
    if (!ts_diff)
        ts_diff = 1;
    report_stats_ts = ts;
    char time_str[50] = { 0 };
    sprintf(time_str, "%jd.%03ld", (uint64_t)ts.tv_sec, ts.tv_nsec/1000000);
    st["time"] = time_str;
    if (bs)
    {
        st["blockstore_ready"] = bs->is_started();
        st["size"] = bs->get_block_count() * bs->get_block_size();
        st["free"] = bs->get_free_block_count() * bs->get_block_size();
    }
    st["data_block_size"] = (uint64_t)bs_block_size;
    st["bitmap_granularity"] = (uint64_t)bs_bitmap_granularity;
    st["immediate_commit"] = immediate_commit == IMMEDIATE_ALL ? "all" : (immediate_commit == IMMEDIATE_SMALL ? "small" : "none");
    st["host"] = self_state["host"];
    st["version"] = VITASTOR_VERSION;
    if (cur_slow_op_primary > 0)
    {
        st["slow_ops_primary"] = cur_slow_op_primary;
    }
    if (cur_slow_op_secondary > 0)
    {
        st["slow_ops_secondary"] = cur_slow_op_secondary;
    }
    json11::Json::object op_stats, subop_stats;
    for (int i = OSD_OP_MIN; i <= OSD_OP_MAX; i++)
    {
        auto n = (msgr.stats.op_stat_count[i] - prev_report_stats.op_stat_count[i]);
        op_stats[osd_op_names[i]] = json11::Json::object {
            { "count", msgr.stats.op_stat_count[i] },
            { "usec", msgr.stats.op_stat_sum[i] },
            { "bytes", msgr.stats.op_stat_bytes[i] },
            { "lat", (msgr.stats.op_stat_sum[i] - prev_report_stats.op_stat_sum[i]) / (n < 1 ? 1 : n) },
            { "bps", (msgr.stats.op_stat_bytes[i] - prev_report_stats.op_stat_bytes[i]) / ts_diff },
            { "iops", n / ts_diff },
        };
    }
    for (int i = OSD_OP_MIN; i <= OSD_OP_MAX; i++)
    {
        auto n = (msgr.stats.subop_stat_count[i] - prev_report_stats.subop_stat_count[i]);
        subop_stats[osd_op_names[i]] = json11::Json::object {
            { "count", msgr.stats.subop_stat_count[i] },
            { "usec", msgr.stats.subop_stat_sum[i] },
            { "lat", (msgr.stats.subop_stat_sum[i] - prev_report_stats.subop_stat_sum[i]) / (n < 1 ? 1 : n) },
            { "iops", n / ts_diff },
        };
    }
    st["op_stats"] = op_stats;
    st["subop_stats"] = subop_stats;
    auto n0 = recovery_stat[0].count - recovery_report_prev[0].count;
    auto n1 = recovery_stat[1].count - recovery_report_prev[1].count;
    st["recovery_stats"] = json11::Json::object {
        { recovery_stat_names[0], json11::Json::object {
            { "count", recovery_stat[0].count },
            { "bytes", recovery_stat[0].bytes },
            { "usec", recovery_stat[0].usec },
            { "lat", (recovery_stat[0].usec - recovery_report_prev[0].usec) / (n0 < 1 ? 1 : n0) },
            { "bps", (recovery_stat[0].bytes - recovery_report_prev[0].bytes) / ts_diff },
            { "iops", n0 / ts_diff },
        } },
        { recovery_stat_names[1], json11::Json::object {
            { "count", recovery_stat[1].count },
            { "bytes", recovery_stat[1].bytes },
            { "usec", recovery_stat[1].usec },
            { "lat", (recovery_stat[1].usec - recovery_report_prev[1].usec) / (n1 < 1 ? 1 : n1) },
            { "bps", (recovery_stat[1].bytes - recovery_report_prev[1].bytes) / ts_diff },
            { "iops", n1 / ts_diff },
        } },
    };
    prev_report_stats = msgr.stats;
    memcpy(recovery_report_prev, recovery_stat, sizeof(recovery_stat));
    return st;
}

void osd_t::report_statistics()
{
    if (etcd_reporting_stats)
    {
        return;
    }
    etcd_reporting_stats = true;
    // Report space usage statistics as a whole
    // Maybe we'll report it using deltas if we tune for a lot of inodes at some point
    json11::Json::object inode_space;
    json11::Json::object last_stat;
    pool_id_t last_pool = 0;
    std::map<uint64_t, uint64_t> bs_empty_space;
    auto & bs_inode_space = bs ? bs->get_inode_space_stats() : bs_empty_space;
    for (auto kv: bs_inode_space)
    {
        pool_id_t pool_id = INODE_POOL(kv.first);
        uint64_t only_inode_num = INODE_NO_POOL(kv.first);
        if (!last_pool || pool_id != last_pool)
        {
            if (last_pool)
                inode_space[std::to_string(last_pool)] = last_stat;
            last_stat = json11::Json::object();
            last_pool = pool_id;
        }
        last_stat[std::to_string(only_inode_num)] = kv.second;
    }
    if (last_pool)
        inode_space[std::to_string(last_pool)] = last_stat;
    last_stat = json11::Json::object();
    last_pool = 0;
    json11::Json::object inode_ops;
    timespec tv_now = { 0, 0 };
    for (auto st_it = inode_stats.begin(); st_it != inode_stats.end(); )
    {
        auto & kv = *st_it;
        auto spc_it = bs_inode_space.find(kv.first);
        if (spc_it == bs_inode_space.end() || !spc_it->second) // prevent autovivification
        {
            // Is it an empty inode?
            if (!tv_now.tv_sec)
                clock_gettime(CLOCK_REALTIME, &tv_now);
            auto & tv_van = vanishing_inodes[kv.first];
            if (!tv_van.tv_sec)
                tv_van = tv_now;
            else if (tv_van.tv_sec < tv_now.tv_sec-inode_vanish_time)
            {
                // Inode vanished <inode_vanish_time> seconds ago, remove it from stats
                vanishing_inodes.erase(kv.first);
                inode_stats.erase(st_it++);
                continue;
            }
        }
        pool_id_t pool_id = INODE_POOL(kv.first);
        uint64_t only_inode_num = (kv.first & (((uint64_t)1 << (64-POOL_ID_BITS)) - 1));
        if (!last_pool || pool_id != last_pool)
        {
            if (last_pool)
                inode_ops[std::to_string(last_pool)] = last_stat;
            last_stat = json11::Json::object();
            last_pool = pool_id;
        }
        last_stat[std::to_string(only_inode_num)] = json11::Json::object {
            { "read", json11::Json::object {
                { "count", kv.second.op_count[INODE_STATS_READ] },
                { "usec", kv.second.op_sum[INODE_STATS_READ] },
                { "bytes", kv.second.op_bytes[INODE_STATS_READ] },
            } },
            { "write", json11::Json::object {
                { "count", kv.second.op_count[INODE_STATS_WRITE] },
                { "usec", kv.second.op_sum[INODE_STATS_WRITE] },
                { "bytes", kv.second.op_bytes[INODE_STATS_WRITE] },
            } },
            { "delete", json11::Json::object {
                { "count", kv.second.op_count[INODE_STATS_DELETE] },
                { "usec", kv.second.op_sum[INODE_STATS_DELETE] },
                { "bytes", kv.second.op_bytes[INODE_STATS_DELETE] },
            } },
        };
        st_it++;
    }
    if (last_pool)
        inode_ops[std::to_string(last_pool)] = last_stat;
    json11::Json::array txn = {
        json11::Json::object {
            { "request_put", json11::Json::object {
                { "key", base64_encode(st_cli->etcd_prefix+"/osd/stats/"+std::to_string(osd_num)) },
                { "value", base64_encode(get_statistics().dump()) },
            } },
        },
        json11::Json::object {
            { "request_put", json11::Json::object {
                { "key", base64_encode(st_cli->etcd_prefix+"/osd/space/"+std::to_string(osd_num)) },
                { "value", base64_encode(json11::Json(inode_space).dump()) },
            } },
        },
        json11::Json::object {
            { "request_put", json11::Json::object {
                { "key", base64_encode(st_cli->etcd_prefix+"/osd/inodestats/"+std::to_string(osd_num)) },
                { "value", base64_encode(json11::Json(inode_ops).dump()) },
            } },
        },
    };
    for (auto & p: pgs)
    {
        auto & pg = p.second;
        if (pg.state & (PG_OFFLINE | PG_STARTING))
        {
            // Don't report statistics for offline PGs
            continue;
        }
        json11::Json::object pg_stats;
        pg_stats["object_count"] = pg.total_count;
        pg_stats["clean_count"] = pg.clean_count;
        pg_stats["misplaced_count"] = pg.misplaced_objects.size();
        pg_stats["degraded_count"] = pg.degraded_objects.size();
        pg_stats["incomplete_count"] = pg.incomplete_objects.size();
        if (pg.corrupted_count)
            pg_stats["corrupted_count"] = pg.corrupted_count;
        if (pg.tomb_objects.size())
            pg_stats["tombstone_count"] = pg.tomb_objects.size();
        pg_stats["write_osd_set"] = pg.cur_set;
        txn.push_back(json11::Json::object {
            { "request_put", json11::Json::object {
                { "key", base64_encode(st_cli->etcd_prefix+"/pgstats/"+std::to_string(pg.pool_id)+"/"+std::to_string(pg.pg_num)) },
                { "value", base64_encode(json11::Json(pg_stats).dump()) },
            } }
        });
    }
    st_cli->etcd_txn_slow(json11::Json::object { { "success", txn } }, [this](std::string err, json11::Json res)
    {
        etcd_reporting_stats = false;
        if (err != "")
        {
            printf("[OSD %ju] Error reporting state to etcd: %s\n", this->osd_num, err.c_str());
            // Retry indefinitely
            tfd->set_timer(st_cli->etcd_slow_timeout, false, [this](int timer_id)
            {
                report_statistics();
            });
        }
        else if (res["error"].string_value() != "")
        {
            printf("[OSD %ju] Error reporting state to etcd: %s\n", this->osd_num, res["error"].string_value().c_str());
            force_stop(1);
        }
    });
}

// 对端状态缓存更新后，分别处理成员消失和待连接地址变化。
void osd_t::on_change_osd_state_hook(osd_num_t peer_osd)
{
    // 状态键删除或不再标为 up 时，缓存中已没有可用端点。
    if (st_cli->peer_states[peer_osd].is_null())
    {
        // 重新检查包含该成员且处于协商、活动或不完整状态的 PG。
        repeer_pgs(peer_osd);
    }
    // 对端重新出现时只主动更新消息层已经要求连接的成员。
    else if (msgr.wanted_peers.find(peer_osd) != msgr.wanted_peers.end())
    {
        // 用最新地址和端口刷新连接目标，连接结果由消息层异步处理。
        msgr.connect_peer(peer_osd, st_cli->peer_states[peer_osd]);
    }
}

// 池配置解析完成后，按新布局更新现有 PG 策略和接收写请求的大小上限。
void osd_t::on_change_pool_config_hook()
{
    // 首次解析全局配置之前，本机锁策略尚未确定。
    if (etcd_global_config_loaded)
    {
        // 根据各池本地读模式和最小成员数重新判断是否需要协商。
        apply_pg_locks_localize_only();
    }
    // 从零重算，允许删除大条带池后降低原有上限。
    msgr.max_write_request_size = 0;
    // 遍历池配置，找出一次写请求可能覆盖的最大数据条带。
    for (auto & pc: st_cli->pool_config)
    {
        auto & pool_cfg = pc.second;
        // 复制池只计算一份数据，纠删码池从总分片数扣除校验分片。
        uint32_t pg_data_size = (pool_cfg.scheme == POOL_SCHEME_REPLICATED ? 1 : pool_cfg.pg_size-pool_cfg.parity_chunks);
        // 单分片块字节数乘数据分片数，得到整个数据条带的字节数。
        uint32_t pg_block_size = pool_cfg.data_block_size * pg_data_size;
        // 保留各池最大值，避免消息层拒绝其他池的合法大写入。
        if (msgr.max_write_request_size < pg_block_size)
        {
            msgr.max_write_request_size = pg_block_size;
        }
    }
    // 尚无有效条带大小时，用系统允许的最大数据块大小兜底。
    if (!msgr.max_write_request_size)
    {
        msgr.max_write_request_size = MAX_DATA_BLOCK_SIZE;
    }
}

// 将本地读锁策略和最小成员数应用到已有 PG，每组至多触发一次重新协商。
void osd_t::apply_pg_locks_localize_only()
{
    // 逐个检查本机维护的 PG，沿联合键找到所属池的新配置。
    for (auto & pp: pgs)
    {
        auto pool_it = st_cli->pool_config.find(pp.first.pool_id);
        // 池记录已消失时没有可应用的策略，留给放置变更路径处理。
        if (pool_it == st_cli->pool_config.end())
        {
            continue;
        }
        auto & pool_cfg = pool_it->second;
        auto & pg = pp.second;
        // 合并锁策略与完整性变化产生的重新协商需求。
        bool need_repeer = false;
        // 保存旧值，以便区分重新启用锁和继续禁用锁。
        auto old_disable_pg_locks = pg.disable_pg_locks;
        // 仅为本地读加锁时，非复制池或只从主副本读的池无需这类副本锁。
        pg.disable_pg_locks = pg_locks_localize_only &&
            (pool_cfg.scheme != POOL_SCHEME_REPLICATED ||
            pool_cfg.local_reads == POOL_LOCAL_READ_PRIMARY);
        // 原来跳过锁而现在需要加锁，必须重新协商才能取得成员锁。
        if (!pg.disable_pg_locks && old_disable_pg_locks)
        {
            // Relock PG
            printf("[PG %u/%u] Repeer to enable PG locks\n", pg.pool_id, pg.pg_num);
            need_repeer = true;
        }
        // 池调整最小可用成员数时，用现有可用成员重新检查完整性。
        if (pg.pg_minsize != pool_cfg.pg_minsize)
        {
            // Always update the effective pg_minsize, even if completeness doesn't change
            // 比较当前是否恰为不完整状态与按新门槛判断出的成员不足结果。
            bool completeness_changed = (pg.state == PG_INCOMPLETE) != (pg.pg_cursize < pool_cfg.pg_minsize);
            // 即使此次没有跨过门槛，今后的成员变化也要按新值判断。
            pg.pg_minsize = pool_cfg.pg_minsize;
            // 新旧完整性结论不同才因最小成员数变化重新协商。
            if (completeness_changed)
            {
                // Repeer PG with the new pg_minsize
                printf("[PG %u/%u] Repeer to apply pg_minsize\n", pg.pool_id, pg.pg_num);
                need_repeer = true;
            }
        }
        // 两项策略检查都完成后再切换状态，避免对同一 PG 重复发起协商。
        if (need_repeer)
            // 若在途操作尚未结束，重新协商入口会先停止接收新操作。
            repeer_pg(pg);
    }
}

// 任一池的回填空间限制发生变化时，唤起 OSD 级恢复调度。
void osd_t::on_change_backfillfull_hook(pool_id_t pool_id)
{
    // 已在恢复时无需重复启动，正在刷写时由刷写结束路径接续恢复。
    if (!(peering_state & (OSD_RECOVERING | OSD_FLUSHING_PGS)))
    {
        // 保留其他工作位，交由协商循环重新挑选可恢复对象。
        peering_state = peering_state | OSD_RECOVERING;
    }
}

// 在一批 etcd 事件解析完毕后，按全局参数、池映射和 PG 归属的顺序应用变化。
void osd_t::on_change_etcd_state_hook(std::map<std::string, etcd_kv_t> & changes)
{
    // 只有本批包含全局配置键时才替换缓存并重读动态参数。
    if (changes.find(st_cli->etcd_prefix+"/config/global") != changes.end())
    {
        // 取本次事件携带的完整配置对象，供配置合并过程使用。
        etcd_global_config = changes[st_cli->etcd_prefix+"/config/global"].value.object_items();
        // 按运行中重配处理，避免重复执行首次初始化。
        parse_config(false);
    }
    // 池定义变化既可能改变统计策略，也可能改变对象到 PG 的映射。
    bool pools = changes.find(st_cli->etcd_prefix+"/config/pools") != changes.end();
    if (pools)
    {
        // 把应用专用池的最新列表交给块存储，即使本机不承担主角色也要更新。
        apply_no_inode_stats();
    }
    // 只有允许承担主角色的 OSD 才在此应用放置和接管变化。
    if (run_primary)
    {
        // PG 配置键也可能改变实际存在的 PG 数量。
        bool pgs = changes.find(st_cli->etcd_prefix+"/pg/config") != changes.end();
        // 池定义或放置表有变化时，先核对映射参数再处理各组。
        if (pools || pgs)
        {
            // 先检查旧映射是否仍被使用，再按新参数重排本地索引。
            apply_pg_count();
        }
        // 即使仅收到状态或观察进度，也可能解除此前等待的接管条件。
        apply_pg_config();
    }
}

// 首次取得全局参数后初始化本地存储，并把注册流程接到存储就绪回调。
void osd_t::on_load_config_hook(json11::Json::object & global_config)
{
    // 保存集群级参数，供本机配置合并时读取。
    etcd_global_config = global_config;
    // 首次解析还要确定初始化块存储和监听端点所需的参数。
    parse_config(true);
    // 后续全量重载改走续租路径，避免再次创建块存储实例。
    st_cli->on_load_config_hook = [this](json11::Json::object & cfg) { on_reload_config_hook(cfg); };
    // 此后池配置回调可以使用已经解析的本机锁策略。
    etcd_global_config_loaded = true;
    // 块存储可能已经就绪，也可能等待事件循环完成初始化。
    init_blockstore([this]()
    {
        // 存储就绪或明确禁用后，先检查同编号旧实例留下的状态。
        wait_old_osd_state();
    });
}

// 观察流重载时复用现有实例，重新确认租约后再读取 PG。
void osd_t::on_reload_config_hook(json11::Json::object & global_config)
{
    // 更新重新读取的全局配置快照。
    etcd_global_config = global_config;
    // 只应用运行中可调整的配置项。
    parse_config(false);
    // 真值要求续租成功且启用主角色时重新加载 PG 视图。
    renew_lease(true);
}

// A killed OSD leaves its state key in etcd until its lease expires, and etcd restarts lease
// TTLs when its leader changes. So recheck the key for up to 3 TTLs, and only then start listening
// 轮询同编号 OSD 的旧状态键，累计等待量以毫秒计且不包含失败的读取。
void osd_t::wait_old_osd_state(uint64_t waited)
{
    // 只检查当前 OSD 编号对应的注册键，避免把其他节点的租约当作冲突。
    std::string state_key = st_cli->etcd_prefix+"/osd/state/"+std::to_string(osd_num);
    // Maximum lease TTL is (report interval) + retries * (timeout + repeat interval)
    // 每次尝试预留一次超时和一次重试间隔，毫秒预算向上取整为秒后加上上报周期。
    etcd_lease_ttl = etcd_report_interval+(st_cli->max_etcd_attempts*(2*st_cli->etcd_quick_timeout)+999)/1000;
    // 先只读查询旧键，真正的排他注册还要由后续创建事务裁决。
    st_cli->etcd_txn(json11::Json::object {
        { "success", json11::Json::array {
            json11::Json::object {
                { "request_range", json11::Json::object {
                    { "key", base64_encode(state_key) },
                } }
            },
        } },
    // 回调按值保留本轮查询键和已累计的等待毫秒数。
    }, st_cli->etcd_quick_timeout, 0, 0, [this, state_key, waited](std::string err, json11::Json data)
    {
        // 将三个租约周期换算成毫秒，与 waited 使用相同单位。
        uint64_t max_wait = 3000*etcd_lease_ttl;
        // 读取失败时无法判断旧实例是否存在，继续轮询且不消耗等待额度。
        if (err != "")
        {
            printf("Error reading OSD state from etcd: %s, retrying\n", err.c_str());
        }
        // 未读到租约字段或累计等待到上限时转入注册，仍存的旧键不会被强行覆盖。
        else if (data["responses"][0]["response_range"]["kvs"][0]["lease"].is_null() || waited >= max_wait)
        {
            // If the key is still there, create_osd_state() says that the OSD is up and exits
            // 先确定实际监听端口，以便生成可供其他节点连接的注册记录。
            bind_socket();
            // 申请本次实例的租约，后续由授予回调发起状态键创建。
            acquire_lease();
            // 已进入注册阶段，不再安排旧状态查询。
            return;
        }
        else if (!waited)
        {
            printf(
                "[OSD %ju] Key %s already exists in etcd, waiting up to %ju seconds for its lease to expire\n",
                this->osd_num, state_key.c_str(), max_wait/1000
            );
        }
        // 只有成功查到仍需等待的旧租约时，才把下一次轮询间隔计入预算。
        uint64_t next = err != "" ? waited : waited+st_cli->etcd_quick_timeout;
        // 使用一次性毫秒定时器，等待期间让事件循环继续处理其他任务。
        tfd->set_timer(st_cli->etcd_quick_timeout, false, [this, next](int timer_id)
        {
            // 传入更新后的累计等待量，重新读取旧键而非沿用上次结果。
            wait_old_osd_state(next);
        });
    });
}

// Acquire lease
// 为本实例申请租约，取得有效编号后启动保活和状态发布。
void osd_t::acquire_lease()
{
    // Apply no_inode_stats before the first statistics report
    // 首次上报前先让块存储知道哪些池无需按 inode 汇总。
    apply_no_inode_stats();
    // 把按秒计算的有效期交给 etcd，等待服务端分配租约编号。
    st_cli->etcd_call("/lease/grant", json11::Json::object {
        { "TTL", etcd_lease_ttl }
    }, st_cli->etcd_quick_timeout, 0, 0, [this](std::string err, json11::Json data)
    {
        // 请求失败或响应未给出可用 ID 都不能进入带租约的注册流程。
        if (err != "" || data["ID"].string_value() == "")
        {
            printf("Error acquiring a lease from etcd: %s, retrying\n", err.c_str());
            // 延迟一个快速超时间隔后重新申请，此处不使用续租失败计数。
            tfd->set_timer(st_cli->etcd_quick_timeout, false, [this](int timer_id)
            {
                // 尚未持有可保活的租约，重试的是授予请求。
                acquire_lease();
            });
            // 本次申请失败，不能安装周期任务或发布状态键。
            return;
        }
        // 保存服务端返回的字符串编号，OSD 和 PG 状态键共用这份租约。
        etcd_lease_id = data["ID"].string_value();
        // 把以秒配置的上报周期换算成毫秒，周期性刷新租约。
        tfd->set_timer(etcd_report_interval*1000, true, [this](int timer_id)
        {
            // 常规保活不要求重新加载 PG 配置。
            renew_lease(false);
        });
        // 统计发布使用独立周期，频率不影响租约的保活间隔。
        tfd->set_timer(etcd_stats_interval*1000, true, [this](int timer_id)
        {
            report_statistics();
        });
        // 发起排他注册，是否成功须等待创建事务的回调。
        create_osd_state();
        // Flush PG state reports that were held back until the lease existed
        // 此时已有租约编号，可尝试发送此前积压的 PG 更新，无需等待创建回包。
        report_pg_states();
    });
    printf(
        "[OSD %ju] reporting to etcd at %s every %ju seconds (statistics every %ju seconds)\n", this->osd_num,
        (config["etcd_address"].is_string() ? config["etcd_address"].string_value() : config["etcd_address"].dump()).c_str(),
        etcd_report_interval, etcd_stats_interval
    );
}

// Report "up" state once, then keep it alive using the lease
// Do it first to allow "monitors" check it when moving PGs
// 原子创建本机在线记录，重试时用租约编号识别已经成功的同一次注册。
void osd_t::create_osd_state()
{
    // 编码本机专属状态键，比较、写入和冲突回读都使用同一键。
    std::string state_key = base64_encode(st_cli->etcd_prefix+"/osd/state/"+std::to_string(osd_num));
    // 缓存当前端点和角色，作为本次注册要发布的完整状态。
    self_state = get_osd_state();
    // 让不存在性检查和写入在同一事务内完成，避免两个实例同时取得同一编号。
    st_cli->etcd_txn(json11::Json::object {
        // Check that the state key does not exist
        { "compare", json11::Json::array {
            json11::Json::object {
                // 创建修订号为零表示事务执行时此键不存在。
                { "target", "CREATE" },
                { "create_revision", 0 },
                { "key", state_key },
            }
        } },
        // 只有编号空闲时才允许写入本机在线记录。
        { "success", json11::Json::array {
            json11::Json::object {
                { "request_put", json11::Json::object {
                    { "key", state_key },
                    { "value", base64_encode(self_state.dump()) },
                    // 将在线记录绑定至本实例租约，租约失效后该键随之撤销。
                    { "lease", etcd_lease_id },
                } }
            },
        } },
        // 编号已占用时原样读回当前记录，以租约区分自身重试和其他实例。
        { "failure", json11::Json::array {
            json11::Json::object {
                { "request_range", json11::Json::object {
                    { "key", state_key },
                } }
            },
        } },
    }, st_cli->etcd_quick_timeout, 0, 0, [this](std::string err, json11::Json data)
    {
        // 通信错误不能证明写入失败，下一次仍用原租约尝试创建。
        if (err != "")
        {
            // 创建与保活共用集群通信失败计数。
            etcd_failed_attempts++;
            printf("Error creating OSD state key: %s\n", err.c_str());
            // 只有累计次数严格超过配置上限时才终止创建重试。
            if (etcd_failed_attempts > st_cli->max_etcd_attempts)
            {
                // Die
                // 注册结果长期无法确认，向上抛出集群连接失败。
                throw std::runtime_error("Cluster connection failed");
            }
            // Retry
            // 延迟一个快速超时间隔，保留当前租约再次提交创建事务。
            tfd->set_timer(st_cli->etcd_quick_timeout, false, [this](int timer_id)
            {
                // 若上次已经写入，重试可通过回读同一租约确认成功。
                create_osd_state();
            });
            // 注册尚未得到确认，本轮不能继续加载放置表。
            return;
        }
        // A key with our own lease means an earlier attempt went through but its reply was lost
        // 只有创建比较失败且现有租约不同才视为编号冲突。
        if (!data["succeeded"].bool_value() &&
            data["responses"][0]["response_range"]["kvs"][0]["lease"].string_value() != etcd_lease_id)
        {
            // OSD is already up
            // 解码冲突记录，以便指出占用该编号的实际监听端点。
            auto kv = st_cli->parse_etcd_kv(data["responses"][0]["response_range"]["kvs"][0]);
            printf("Key %s already exists in etcd, OSD %ju is still up\n", kv.key.c_str(), this->osd_num);
            int64_t port = kv.value["port"].int64_value();
            for (auto & addr: kv.value["addresses"].array_items())
            {
                printf("  listening at: %s:%jd\n", addr.string_value().c_str(), port);
            }
            // 放弃本实例的租约并退出，保留其他实例的在线记录。
            force_stop(1);
            // 撤销租约可能异步返回，明确阻止冲突实例继续启动。
            return;
        }
        // 注册已确认，只有承担主角色的实例才在这里读取放置表。
        if (run_primary)
        {
            // 加载事务还会再次验证状态键仍归本租约所有。
            st_cli->load_pgs();
        }
        // 注册确认后即可首次上报，不等待异步 PG 加载结束。
        report_statistics();
    });
}

// Renew lease
// 刷新现有租约，并在重载请求成功后按主角色决定是否重读放置表。
void osd_t::renew_lease(bool reload)
{
    // 保活使用已登记在状态键上的租约编号，避免更换注册身份。
    st_cli->etcd_call("/lease/keepalive", json11::Json::object {
        { "ID", etcd_lease_id }
    // 保留本次是否需要重载的意图，失败重试时仍沿用该值。
    }, st_cli->etcd_quick_timeout, 0, 0, [this, reload](std::string err, json11::Json data)
    {
        // 通信正常但返回的剩余有效期为零时，当前租约已无法继续保活。
        if (err == "" && data["result"]["TTL"].uint64_value() == 0)
        {
            // Die
            fprintf(stderr, "Error refreshing etcd lease\n");
            // 发起撤租退出，有租约时真正退出发生在撤销回调中。
            force_stop(1);
        }
        // 通信失败单独记账，这个判断与上面的零有效期检查相互独立。
        if (err != "")
        {
            // 累计尚未被成功保活清零的集群请求失败次数。
            etcd_failed_attempts++;
            printf("Error renewing etcd lease: %s\n", err.c_str());
            // 超过重试预算后不再信任当前集群连接。
            if (etcd_failed_attempts > st_cli->max_etcd_attempts)
            {
                // Die
                fprintf(stderr, "Cluster connection failed\n");
                // 请求强制退出，撤销回调执行前本函数仍可能继续安排重试。
                force_stop(1);
            }
            // Retry
            // 使用快速超时作为重试间隔，无需等到下一个周期保活。
            tfd->set_timer(st_cli->etcd_quick_timeout, false, [this, reload](int timer_id)
            {
                // 重试时保留重载标志，避免观察流恢复后漏掉全量读取。
                renew_lease(reload);
            });
        }
        else
        {
            // 只按通信错误是否为空清零计数，此分支没有再次判断 TTL。
            etcd_failed_attempts = 0;
            // Reload PGs
            // 周期保活和不承担主角色的实例都无需触发全量 PG 读取。
            if (reload && run_primary)
            {
                // 重新读取集群视图时，由事务中的租约比较再次确认本机身份。
                st_cli->load_pgs();
            }
        }
    });
}

// 强制停止时尽力撤销本实例租约，并将调用方给出的退出码传给进程。
void osd_t::force_stop(int exitcode)
{
    // 已分配租约时，先请求清除依附于它的 OSD 和 PG 状态键。
    if (etcd_lease_id != "")
    {
        // 发起异步撤销，调用者不能假定本函数会立即终止进程。
        st_cli->etcd_call("/kv/lease/revoke", json11::Json::object {
            { "ID", etcd_lease_id }
        // 撤销采用配置的尝试上限，回调按值保留最终退出码。
        }, st_cli->etcd_quick_timeout, st_cli->max_etcd_attempts, 0, [this, exitcode](std::string err, json11::Json data)
        {
            if (err != "")
            {
                printf("Error revoking etcd lease: %s\n", err.c_str());
            }
            printf("[OSD %ju] Force stopping\n", this->osd_num);
            // 即使撤销请求失败也结束进程，遗留状态由租约到期清理。
            exit(exitcode);
        });
    }
    else
    {
        printf("[OSD %ju] Force stopping\n", this->osd_num);
        // 尚未取得租约，无需等待远端撤销结果。
        exit(exitcode);
    }
}

// 为 PG 全量读取提供前置条件，要求本机在线键仍绑定当前租约。
json11::Json osd_t::on_load_pgs_checks_hook()
{
    json11::Json::array checks = {
        json11::Json::object {
            // 以服务端记录的租约判定所有权，仅有相同 OSD 编号还不够。
            { "target", "LEASE" },
            { "lease", etcd_lease_id },
            { "key", base64_encode(st_cli->etcd_prefix+"/osd/state/"+std::to_string(osd_num)) },
        }
    };
    // 状态客户端将这组比较条件并入读取放置表的同一事务。
    return checks;
}

// 接收全量 PG 事务的比较结果，在缓存解析完成后应用新的集群视图。
void osd_t::on_load_pgs_hook(bool success)
{
    // 这里的失败来自事务前置条件未通过，通信错误由状态客户端另行重试。
    if (!success)
    {
        printf("Error loading PGs from etcd: lease expired\n");
        // 无法证明在线键仍归本机，放弃继续承担主副本职责。
        force_stop(1);
    }
    else
    {
        // 仅清除加载标记，保留可能已排队的恢复和协商工作。
        peering_state &= ~OSD_LOADING_PGS;
        // 用刚装载的池列表重新设置块存储的按 inode 统计范围。
        apply_no_inode_stats();
        // 只有主角色需要根据完整放置表建立本地 PG。
        if (run_primary)
        {
            // 先确定对象归组使用的 PG 数量和条带跨度。
            apply_pg_count();
            // 再依据已应用的映射决定各组的接管、停止和成员协商。
            apply_pg_config();
        }
    }
}

// 根据池用途生成块存储无需逐 inode 统计的完整池编号列表。
void osd_t::apply_no_inode_stats()
{
    // 禁用块存储或实例尚未创建时，没有可更新的本地统计对象。
    if (!bs)
    {
        return;
    }
    std::vector<uint64_t> no_inode_stats;
    // 每次重新遍历池配置，已取消专用用途的池不会留在旧名单里。
    for (auto & pool_item: st_cli->pool_config)
    {
        // used_for_app 非空的应用专用池按池编号排除逐 inode 统计。
        if (!pool_item.second.used_for_app.empty())
        {
            no_inode_stats.push_back(pool_item.first);
        }
    }
    // 即使列表为空也提交，让块存储撤销此前的排除设置。
    bs->set_no_inode_stats(no_inode_stats);
}

// 在旧放置映射不再被本机活动主组或副本锁使用后，切换对象归组参数。
void osd_t::apply_pg_count()
{
    // 每个池独立维护实际放置数量、已应用数量和索引重排进度。
    for (auto & pool_item: st_cli->pool_config)
    {
        auto & pool_cfg = pool_item.second;
        // 池已删除或没有实际 PG 时，不能据此建立新的取模映射。
        if (pool_cfg.real_pg_count == 0 || !pool_cfg.exists)
        {
            continue;
        }
        // PG 数量和条带字节跨度任一变化，都会改变对象所属的 PG。
        if (pool_cfg.real_pg_count != pool_cfg.applied_pg_count ||
            pool_cfg.pg_stripe_size != pool_cfg.applied_pg_stripe_size)
        {
            // Check that all pool PGs are offline. It is not allowed to change PG count when any PGs are online
            // The external tool must wait for all PGs to come down before changing PG count
            // If it doesn't wait, a restarted OSD may apply the new count immediately which will lead to bugs
            // So an OSD just dies if it detects PG count change while there are active PGs
            // 分开检查本机作为主副本和作为其他主节点的加锁副本两种占用。
            int still_active_primary = 0;
            // 扫描本机管理的各组，统计仍按旧映射提供主服务的组。
            for (auto & kv: pgs)
            {
                // 仅计入当前池且带活动位的 PG，附带降级等标志也算活动。
                if (kv.first.pool_id == pool_item.first && (kv.second.state & PG_ACTIVE))
                {
                    still_active_primary++;
                }
            }
            int still_active_secondary = 0;
            // 从该池最小联合键起扫描有序副本锁表，遇到下一池即结束。
            for (auto lock_it = pg_locks.lower_bound((pool_pg_num_t){ .pool_id = pool_item.first, .pg_num = 0 });
                lock_it != pg_locks.end() && lock_it->first.pool_id == pool_item.first; lock_it++)
            {
                // 每条尚未释放的副本锁都表示旧映射仍可能被远端主使用。
                still_active_secondary++;
            }
            // 任一角色仍占用旧映射时拒绝切换，避免同一对象被不同节点归入不同 PG。
            if (still_active_primary > 0 || still_active_secondary > 0)
            {
                if (pool_cfg.real_pg_count != pool_cfg.applied_pg_count)
                {
                    printf(
                        "[OSD %ju] PG count change detected for pool %u (new is %ju, old is %ju),"
                        " but %u PG(s) are still active as primary and %u as secondary. This is not allowed. Exiting\n",
                        this->osd_num, pool_item.first, pool_cfg.real_pg_count, pool_cfg.applied_pg_count,
                        still_active_primary, still_active_secondary
                    );
                }
                else
                {
                    printf(
                        "[OSD %ju] PG stripe change detected for pool %u (new is %ju, old is %ju),"
                        " but %u PG(s) are still active as primary and %u as secondary. This is not allowed. Exiting\n",
                        this->osd_num, pool_item.first, pool_cfg.pg_stripe_size, pool_cfg.applied_pg_stripe_size,
                        still_active_primary, still_active_secondary
                    );
                }
                // 检测到不安全的在线映射变更，发起撤租退出。
                force_stop(1);
                // 撤租可能尚未完成，立即停止本轮映射更新。
                return;
            }
            // 保存主读写定位 PG 时使用的实际组数，而非池配置中的期望组数。
            pool_cfg.applied_pg_count = pool_cfg.real_pg_count;
            // 保存按对象条带起点计算 PG 编号时使用的字节跨度。
            pool_cfg.applied_pg_stripe_size = pool_cfg.pg_stripe_size;
            // 有本地块存储且该池没有未完成的重排时，才启动新的索引重排。
            if (bs && !pool_cfg.reshard_state)
            {
                // 按新组数和字节跨度重建池索引，分批上限为零时堆索引实现一次完成。
                pool_cfg.reshard_state = bs->reshard_start(pool_item.first, pool_cfg.real_pg_count, pool_cfg.pg_stripe_size, pg_reshard_chunk_size);
                // 返回非空进度对象表示仍需续做，空值表示无需再调度。
                if (pool_cfg.reshard_state)
                {
                    // 队列只存池编号，续做时再从池配置取最新进度对象。
                    reshard_pools.push_back(pool_item.first);
                }
            }
        }
    }
    // 多个池共用一个续做定时器，已有任务排队时不重复安装。
    if (reshard_pools.size() && reshard_timer_id < 0)
    {
        // 按配置的毫秒间隔让出事件循环，再推进队首池的索引重排。
        reshard_timer_id = tfd->set_timer(pg_reshard_chunk_pause_ms, false, [this](int)
        {
            // 一次性定时器触发后，由续做函数决定是否还需下一轮。
            reshard_continue();
        });
    }
}

// 继续队首池的分批索引重排，完成后重新检查映射并恢复放置配置处理。
void osd_t::reshard_continue()
{
again:
    // 每轮从队首先取池编号，依赖调度方提供非空队列。
    auto pool_id = reshard_pools[0];
    // 间隔期间池配置可能变化，按编号重新定位进度对象。
    auto pool_it = st_cli->pool_config.find(pool_id);
    // 池已消失或已没有重排进度时，丢弃失效的队首记录。
    if (pool_it == st_cli->pool_config.end() || !pool_it->second.reshard_state)
    {
        reshard_pools.erase(reshard_pools.begin());
        // 立即重新取队首，此跳转前没有另行检查队列是否已空。
        goto again;
    }
    auto & pool_cfg = pool_it->second;
    // 让块存储从保存位置继续搬移索引项，返回真表示这一轮重排已完成。
    bool done = bs->reshard_continue(pool_cfg.reshard_state, pg_reshard_chunk_size);
    // 仅在旧一轮结束后检查当前组数或字节跨度是否又偏离已应用值。
    if (done &&
        (pool_cfg.real_pg_count != pool_cfg.applied_pg_count ||
        pool_cfg.pg_stripe_size != pool_cfg.applied_pg_stripe_size))
    {
        // PG count changed again, reshard again
        // 将新一轮索引重排所依据的组数和跨度一并记入池配置。
        pool_cfg.applied_pg_count = pool_cfg.real_pg_count;
        pool_cfg.applied_pg_stripe_size = pool_cfg.pg_stripe_size;
        // 用最新映射重新启动重排，替换上一轮已结束的进度对象。
        pool_cfg.reshard_state = bs->reshard_start(pool_id, pool_cfg.real_pg_count, pool_cfg.pg_stripe_size, pg_reshard_chunk_size);
        // 新一轮若同步完成就可以直接收尾，否则保持该池在队首。
        done = !pool_cfg.reshard_state;
    }
    // 只有当前轮次无需继续时，才放开该池的 PG 配置应用。
    if (done)
    {
        // Pool is resharded
        // 清除进度指针，使放置检查不再跳过该池。
        pool_cfg.reshard_state = NULL;
        // 移走已完成的池，让后续定时任务可以推进下一池。
        reshard_pools.erase(reshard_pools.begin());
        // 索引映射就绪后重新判断哪些 PG 应由本机接管。
        apply_pg_config();
    }
    // 当前池未完成或还有其他池等待时，继续安排一次性定时任务。
    if (reshard_pools.size())
    {
        // 分批之间按毫秒暂停，避免连续重排长期占用事件循环。
        reshard_timer_id = tfd->set_timer(pg_reshard_chunk_pause_ms, false, [this](int)
        {
            reshard_continue();
        });
    }
    else
    {
        // 用负编号标明没有待触发的续做任务，允许新变更重新调度。
        reshard_timer_id = -1;
    }
}

// 将目标放置、已观察到的主身份和本地 PG 状态对齐，按需停组、申请主身份或开始协商。
void osd_t::apply_pg_config()
{
    // 分别记录本轮是否还要等待状态转换，以及是否已向观察流请求进度。
    bool all_applied = true, progress_requested = false;
    // 按池逐组核对配置，联合键中的 PG 编号只在所属池内有效。
    for (auto & pool_item: st_cli->pool_config)
    {
        auto & pool_cfg = pool_item.second;
        // 本地索引尚在重排的池暂不处理，续做完成后会再次进入本函数。
        if (pool_cfg.reshard_state)
        {
            // Can't apply anything for pools being resharded
            continue;
        }
        bool warned_block_size = false;
        auto pool_id = pool_item.first;
        // 同时查看目标放置和状态缓存，识别新分配、暂停及已移交的组。
        for (auto & kv: pool_cfg.pg_config)
        {
            pg_num_t pg_num = kv.first;
            auto & pg_cfg = kv.second;
            // 配置存在、指定本机为主、未暂停且没有其他当前主时，才允许接管。
            bool take = pg_cfg.config_exists && pg_cfg.primary == this->osd_num &&
                !pg_cfg.pause && (!pg_cfg.cur_primary || pg_cfg.cur_primary == this->osd_num);
            // 只查询本地 PG，确认需要接管之前不创建新对象。
            auto pg_it = this->pgs.find({ .pool_id = pool_id, .pg_num = pg_num });
            // 启动中和停止中的 PG 仍有本地状态，只有缺失或离线才按未接管处理。
            bool currently_taken = pg_it != this->pgs.end() && pg_it->second.state != PG_OFFLINE;
            // Check pool block size and bitmap granularity
            // 块大小不符仅在拟接管时触发，位图每位覆盖字节数不符则独立触发。
            if (take && this->bs_block_size != pool_cfg.data_block_size ||
                this->bs_bitmap_granularity != pool_cfg.bitmap_granularity)
            {
                if (!warned_block_size)
                {
                    printf(
                        "[OSD %ju] My block_size and bitmap_granularity are %u/%u"
                        ", but pool %u has %u/%u. Refusing to start PGs of this pool\n",
                        this->osd_num, bs_block_size, bs_bitmap_granularity,
                        pool_id, pool_cfg.data_block_size, pool_cfg.bitmap_granularity
                    );
                }
                warned_block_size = true;
                // 布局不兼容时取消接管资格，已由本机管理的组也会走停组路径。
                take = false;
            }
            // 已接管但不再满足目标配置时，先结束本机对该组的服务。
            if (currently_taken && !take)
            {
                // Stop this PG
                // 停组可能等待在途操作排空，最终由离线状态上报释放主身份。
                stop_pg(pg_it->second);
            }
            // 仍应由本机负责时，先汇总所有可能保留对象副本的成员。
            else if (take)
            {
                // Take this PG
                // 用有序集合去重，使不同来源的成员能按稳定顺序比较。
                std::set<osd_num_t> all_peers;
                // 先纳入当前目标放置里的成员，保留原目标数组供后续按角色使用。
                for (osd_num_t pg_osd: pg_cfg.target_set)
                {
                    // 零号表示该角色暂缺成员，不能作为连接目标。
                    if (pg_osd != 0)
                    {
                        all_peers.insert(pg_osd);
                    }
                }
                // 再纳入历史记录列出的成员，避免遗漏已移出目标集合的旧副本。
                for (osd_num_t pg_osd: pg_cfg.all_peers)
                {
                    // 历史成员清单中的空位同样不参与协商。
                    if (pg_osd != 0)
                    {
                        all_peers.insert(pg_osd);
                    }
                }
                // 逐套遍历历史放置，旧布局中的成员也可能持有恢复所需的数据。
                for (auto & hist_item: pg_cfg.target_history)
                {
                    // 将每套旧布局中的实际 OSD 汇入同一个候选集合。
                    for (auto pg_osd: hist_item)
                    {
                        // 跳过历史布局中没有分配 OSD 的角色。
                        if (pg_osd != 0)
                        {
                            all_peers.insert(pg_osd);
                        }
                    }
                }
                // 转成有序向量，与本地 PG 上次保存的成员并集直接比较。
                auto vec_all_peers = std::vector<osd_num_t>(all_peers.begin(), all_peers.end());
                // 对尚未离线的本地组，先判断能否沿用当前协商结果。
                if (currently_taken)
                {
                    // 活动、不完整及正在协商的组都已使用一套成员布局。
                    if (pg_it->second.state & (PG_ACTIVE | PG_INCOMPLETE | PG_PEERING | PG_REPEERING))
                    {
                        // 目标角色顺序、历史布局和候选成员并集全部一致才保留原组。
                        if (pg_it->second.target_set == pg_cfg.target_set &&
                            pg_it->second.target_history == pg_cfg.target_history &&
                            pg_it->second.all_peers == vec_all_peers)
                        {
                            // No change in osd_set and history
                            // 仅下次巡检时间变化时，无需为了调整计划停组。
                            if (pg_it->second.next_scrub != pg_cfg.next_scrub)
                            {
                                // 保存新的秒级巡检时间戳，零值表示没有指定下次时间。
                                pg_it->second.next_scrub = pg_cfg.next_scrub;
                                // 用新时间重新判断是否需要调整最近的巡检唤醒点。
                                schedule_scrub(pg_it->second);
                            }
                            // 当前布局仍然有效，跳过后面的 PG 重建和连接步骤。
                            continue;
                        }
                        else
                        {
                            // Stop PG, reapply change after stopping
                            // 成员布局已经变化，先让使用旧布局的操作结束。
                            stop_pg(pg_it->second);
                            // 标明尚有配置需重放，离线通知可据此再次应用放置。
                            all_applied = false;
                            // 本轮不直接覆盖仍可能被在途操作引用的成员信息。
                            continue;
                        }
                    }
                    // 已在停止的组必须等待排空，不能立即按新配置启动。
                    else if (pg_it->second.state & PG_STOPPING)
                    {
                        // Reapply change after stopping
                        // 保留配置未完成标记，等待停组路径发出离线通知。
                        all_applied = false;
                        continue;
                    }
                    // 启动中的组已申请主身份，需要观察状态键确认归属。
                    else if (pg_it->second.state & PG_STARTING)
                    {
                        // 只有状态缓存已显示本机为主，才能进一步检查配置观察进度。
                        if (pg_cfg.cur_primary == this->osd_num)
                        {
                            // PG locked, continue. But a primary must know every /config/ change made before its lock
                            // 配置观察流必须覆盖取得主身份时的修订号，避免按更早的配置开始协商。
                            if (st_cli->etcd_watch_revision_config < pg_cfg.cur_state_rev)
                            {
                                // 一轮遍历只需为所有落后的 PG 请求一次观察进度。
                                if (!progress_requested)
                                    // 促使没有新配置事件的观察流也报告已经追到的修订号。
                                    st_cli->request_watch_progress();
                                // 记录已发出请求，循环结束时还会安排延迟复查。
                                progress_requested = true;
                                // 已看到主身份仍不足以启动，等待配置观察流追上。
                                all_applied = false;
                                continue;
                            }
                        }
                        else
                        {
                            // Reapply change after locking the PG
                            // 尚未观察到本机取得状态键，保持启动中并等待下一批变化。
                            all_applied = false;
                            continue;
                        }
                    }
                    else
                    {
                        // 本地组既未离线又不属于可处理阶段，拒绝在未知状态上重建。
                        throw std::runtime_error(
                            "Unexpected PG "+std::to_string(pool_id)+"/"+std::to_string(pg_num)+
                            " state: "+std::to_string(pg_it->second.state)
                        );
                    }
                }
                // 到这里才创建本地 PG，或复用已离线、已完成接管等待的对象。
                auto & pg = this->pgs[{ .pool_id = pool_id, .pg_num = pg_num }];
                // 复用旧 EC 组时先按旧分片参数释放编码资源引用。
                if (pg.scheme == POOL_SCHEME_EC)
                    use_ec(pg.pg_size, pg.pg_data_size, false);
                // 已观察到本机为主就进入成员协商，否则先发布启动状态申请主身份。
                pg.state = pg_cfg.cur_primary == this->osd_num ? PG_PEERING : PG_STARTING;
                // 新布局的编码方式决定分片数计算和后续读写路径。
                pg.scheme = pool_cfg.scheme;
                // 清空可用成员计数，实际可用数由本次成员协商重新计算。
                pg.pg_cursize = 0;
                // 记录目标角色总数，纠删码布局中包括校验分片。
                pg.pg_size = pool_cfg.pg_size;
                // 保存判断成员是否足以提供服务的最低数量。
                pg.pg_minsize = pool_cfg.pg_minsize;
                // 复制池每条带只有一份逻辑数据，编码池的数据分片数不含校验分片。
                pg.pg_data_size = pool_cfg.scheme == POOL_SCHEME_REPLICATED
                     ? 1 : pool_cfg.pg_size - pool_cfg.parity_chunks;
                // 将池号与组号写入对象，后续上报和成员请求都用这对编号定位。
                pg.pool_id = pool_id;
                pg.pg_num = pg_num;
                // 以历史键已记录的 epoch 作为本机已确认的版本起点。
                pg.reported_epoch = pg_cfg.epoch;
                // 待发布版本从相同起点开始，首次修改需要推进时再单独更新。
                pg.reporting_epoch = pg_cfg.epoch;
                // 保存每套历史布局，供成员协商判断旧副本分布。
                pg.target_history = pg_cfg.target_history;
                // 保存去重后的全部候选成员，后续连接变化也据此定位受影响的组。
                pg.all_peers = vec_all_peers;
                // 沿用历史记录中的下次巡检时间，避免接管时丢失原计划。
                pg.next_scrub = pg_cfg.next_scrub;
                // 目标数组保留角色顺序和空位，不能用去重后的成员并集代替。
                pg.target_set = pg_cfg.target_set;
                // 仅为本地读加锁时，只给允许从副本读的复制池保留加锁需求。
                pg.disable_pg_locks = pg_locks_localize_only &&
                    (pool_cfg.scheme != POOL_SCHEME_REPLICATED ||
                    pool_cfg.local_reads == POOL_LOCAL_READ_PRIMARY);
                // 只有通用 EC 布局需要按新的总分片数和数据分片数取得编码资源。
                if (pg.scheme == POOL_SCHEME_EC)
                    use_ec(pg.pg_size, pg.pg_data_size, true);
                // 将新建或换阶段的 PG 放入待发布集合，遍历结束后统一提交。
                this->pg_state_dirty.insert({ .pool_id = pool_id, .pg_num = pg_num });
                pg.print_state();
                // 仅在已观察到本机为主时发起实际成员连接和协商。
                if (pg_cfg.cur_primary == this->osd_num)
                {
                    // Add peers
                    // 当前与历史成员都要检查连接，旧位置也可能是有效数据来源。
                    for (auto pg_osd: all_peers)
                    {
                        // 跳过本机及已有可用连接的对端。
                        if (pg_osd != this->osd_num && msgr.osd_peers.find(pg_osd) == msgr.osd_peers.end())
                        {
                            // 按状态缓存中的端点发起连接，完成时间由消息层决定。
                            msgr.connect_peer(pg_osd, st_cli->peer_states[pg_osd]);
                        }
                    }
                    // 依据实际连通情况检查成员并开始协商，此时仍可能判为不完整。
                    start_pg_peering(pg);
                }
                else
                {
                    // Reapply change after locking the PG
                    // 还需等待启动状态写入并由观察流确认本机身份。
                    all_applied = false;
                }
            }
        }
    }
    // 批量发送本轮积累的状态变更，其中可能包含首次申请主身份的组。
    report_pg_states();
    // 记录本轮是否还有待重放的配置，不能据此判断全部 PG 已经活动。
    this->pg_config_applied = all_applied;
    // 观察进度落后且没有复查任务时，安排一次延迟重试。
    if (progress_requested && !watch_progress_retry)
    {
        // etcd drops a progress request while a watch of the connection is not in sync, and syncs them every 100 ms
        // 多批观察事件共用这个标记，避免堆积相同的复查定时器。
        watch_progress_retry = true;
        // 等待 200 毫秒后重新检查，覆盖观察流暂时未同步而丢弃进度请求的情况。
        tfd->set_timer(200, false, [this](int)
        {
            // 先释放复查标记，本轮若仍落后便可再次安排定时器。
            watch_progress_retry = false;
            // 重新读取当前缓存中的主身份和修订号，不沿用上轮接管结论。
            apply_pg_config();
        });
    }
}

// 为异步状态事务保留提交时的 PG 标识和历史修改标记，供回调恢复或清理。
struct reporting_pg_t
{
    // 用池号和组号重新查找当前对象，避免回调持有可能失效的 PG 引用。
    pool_pg_num_t pool_pg_num;
    // 记录组装事务前历史是否已变脏，失败时据此补回待发布标记。
    bool history_changed;
};

// 将积压的 PG 状态及历史更新合并为带所有权和修订号检查的 etcd 事务。
void osd_t::report_pg_states()
{
    // The lease is part of the state, so there's nothing to report before it's
    // acquired. PG init may complete before acquire_lease() when blockstore init
    // is asynchronous; reporting early would write lease 0 and then the lease
    // check of every subsequent CAS on the state key would fail forever
    // 无租约、已有事务在途、无脏项或未配置 etcd 时均不取走待发布集合。
    if (etcd_lease_id == "" || etcd_reporting_pg_state || !this->pg_state_dirty.size() || !st_cli->address_count())
    {
        return;
    }
    // 保存本批提交快照，区分提交前的修改和等待回包期间的新变化。
    std::vector<reporting_pg_t> reporting_pgs;
    // 汇集整批必须同时通过的状态所有权和历史版本条件。
    json11::Json::array checks;
    // 比较全部通过时执行状态写入、离线删除及必要的历史更新。
    json11::Json::array success;
    // 比较失败时回读相关状态键，检查是否已有其他主占用。
    json11::Json::array failure;
    // 按脏集合逐组构造事务，同一组的多次本地变化合并为最新状态。
    for (auto it = pg_state_dirty.begin(); it != pg_state_dirty.end(); it++)
    {
        // 仅使用仍在本机 PG 表中的对象生成状态记录。
        auto pg_it = this->pgs.find(*it);
        // 已被回收的组无需再次提交，也不为它创建空 PG。
        if (pg_it == this->pgs.end())
        {
            continue;
        }
        auto & pg = pg_it->second;
        // 在清除历史脏标记之前保存快照，确保整批失败时可以恢复。
        reporting_pgs.push_back((reporting_pg_t){ *it, pg.history_changed });
        // 用池号和组号构造唯一状态键，比较与更新共用其编码结果。
        std::string state_key_base64 = base64_encode(st_cli->etcd_prefix+"/pg/state/"+std::to_string(pg.pool_id)+"/"+std::to_string(pg.pg_num));
        // 默认按尚无状态键处理，只有观察缓存提供现存状态时才改用租约检查。
        bool pg_state_exists = false;
        // 启动阶段必须竞争空键，不能仅凭缓存里已有记录就覆盖主身份。
        if (pg.state != PG_STARTING)
        {
            // 对已越过启动阶段的组，从状态客户端查询最近观察到的所属池。
            auto pool_it = st_cli->pool_config.find(pg.pool_id);
            // 池记录存在时才有可供核对的 PG 状态缓存。
            if (pool_it != st_cli->pool_config.end())
            {
                // 用组号定位观察流维护的当前主和状态位。
                auto pg_it = pool_it->second.pg_config.find(pg.pg_num);
                // 仅有目标放置记录还不够，非零当前状态才表明观察到了状态键。
                if (pg_it != pool_it->second.pg_config.end() &&
                    pg_it->second.cur_state != 0)
                {
                    // 后续更新或删除现存键时需要验证本实例租约。
                    pg_state_exists = true;
                    // 本地已离线且缓存中的主不属于本机时，不能删除接管者的状态。
                    if (pg.state == PG_OFFLINE && pg_it->second.cur_primary != this->osd_num)
                    {
                        // Nothing to report, PG is already taken over by another OSD
                        // 只要求键的最后修改不晚于已观察的 PG 修订号，防止忽略更新的交接。
                        checks.push_back(json11::Json::object {
                            { "target", "MOD" },
                            { "key", state_key_base64 },
                            { "result", "LESS" },
                            { "mod_revision", st_cli->etcd_watch_revision_pg+1 },
                        });
                        // 跳过删除、历史写入及失败回读，仍保留本批离线清理记录。
                        continue;
                    }
                }
            }
        }
        // 首次申请主身份或缓存中没有现存状态时，要求服务端确认键为空。
        if (!pg_state_exists)
        {
            // Check that the PG key does not exist
            // Failed check indicates an unsuccessful PG lock attempt in this case
            // VERSION 为零才允许本次操作，其他节点抢先建键会使整批比较失败。
            checks.push_back(json11::Json::object {
                { "target", "VERSION" },
                { "version", 0 },
                { "key", state_key_base64 },
            });
        }
        else
        {
            // Check that the key is ours if it already exists
            // 已有状态必须仍挂在本实例租约下，防止旧实例改写新主记录。
            checks.push_back(json11::Json::object {
                { "target", "LEASE" },
                { "lease", etcd_lease_id },
                { "key", state_key_base64 },
            });
        }
        // 离线通过移除状态键释放主身份，历史键继续保留。
        if (pg.state == PG_OFFLINE)
        {
            // 将单键删除加入成功分支，比较失败时不会误删现有记录。
            success.push_back(json11::Json::object {
                { "request_delete_range", json11::Json::object {
                    { "key", state_key_base64 },
                } }
            });
        }
        else
        {
            // 非离线状态以关键字数组发布，允许活动位与降级等附加位并存。
            json11::Json::array pg_state_keywords;
            // 按状态位表逐项检查，用同一下标获取对应名称。
            for (int i = 0; i < pg_state_bit_count; i++)
            {
                // 只发布本组当前置位的状态，未设置的标志不进入记录。
                if (pg.state & pg_state_bits[i])
                {
                    pg_state_keywords.push_back(pg_state_names[i]);
                }
            }
            // 将本机主身份、状态名称和当前成员一起写入状态键。
            success.push_back(json11::Json::object {
                { "request_put", json11::Json::object {
                    { "key", state_key_base64 },
                    { "value", base64_encode(json11::Json(json11::Json::object {
                        { "primary", this->osd_num },
                        { "state", pg_state_keywords },
                        // 公布当前成员列表，历史候选成员另存于历史键。
                        { "peers", pg.cur_peers },
                    }).dump()) },
                    // 主身份随 OSD 租约失效而释放，避免离线实例长期占组。
                    { "lease", etcd_lease_id },
                } }
            });
            // 只有非离线组的历史确有变化时才追加历史键写入。
            if (pg.history_changed)
            {
                // Prevent race conditions (for the case when the monitor is updating this key at the same time)
                // 本次修改已交给事务快照，先清标记以便捕获回包前的新修改。
                pg.history_changed = false;
                // 历史按同一池号和组号独立保存，不随临时主身份一起删除。
                std::string history_key = base64_encode(st_cli->etcd_prefix+"/pg/history/"+std::to_string(pg.pool_id)+"/"+std::to_string(pg.pg_num));
                json11::Json::object history_value = {
                    // Only report_epoch() moves the epoch, for the first modification; other history updates keep it
                    // 取已确认和正在发布的较大 epoch，避免其他历史修改把版本写回旧值。
                    { "epoch", std::max(pg.reported_epoch, pg.reporting_epoch) },
                    // 保留可能持有对象的完整成员并集，供后续接管者寻找旧副本。
                    { "all_peers", pg.all_peers },
                    // 逐套保留历史角色布局，单靠成员并集无法还原分片位置。
                    { "osd_sets", pg.target_history },
                };
                // 有明确巡检计划时才持久化下次巡检的秒级时间戳。
                if (pg.next_scrub)
                    history_value["next_scrub"] = pg.next_scrub;
                // 历史键的修改修订号必须小于已观察值加一，防止覆盖尚未看到的监视器更新。
                checks.push_back(json11::Json::object {
                    { "target", "MOD" },
                    { "key", history_key },
                    { "result", "LESS" },
                    { "mod_revision", st_cli->etcd_watch_revision_pg+1 },
                });
                // 将不附带租约的历史写入和状态更新放入同一成功分支。
                success.push_back(json11::Json::object {
                    { "request_put", json11::Json::object {
                        { "key", history_key },
                        { "value", base64_encode(json11::Json(history_value).dump()) },
                    } }
                });
            }
        }
        // 为本组追加比较失败时的状态回读，用于区分普通冲突和主身份丢失。
        failure.push_back(json11::Json::object {
            { "request_range", json11::Json::object {
                { "key", state_key_base64 },
            } }
        });
    }
    // 已组装的修改由本批快照接管，之后产生的变化重新进入脏集合。
    pg_state_dirty.clear();
    // 发出请求前标记在途，阻止其他入口同时提交下一批状态事务。
    etcd_reporting_pg_state = true;
    // 整批条件共同决定执行更新还是回读，任一比较失败都不会部分写入。
    st_cli->etcd_txn(json11::Json::object {
        { "compare", checks }, { "success", success }, { "failure", failure }
    // 按值捕获本批记录，异步回调不依赖已经清空的脏集合。
    }, st_cli->etcd_quick_timeout, 0, 0, [this, reporting_pgs](std::string err, json11::Json data)
    {
        // 先结束本批在途状态，使回调后续可以继续发送或安排重试。
        etcd_reporting_pg_state = false;
        // 未取得明确成功结果就恢复本批修改，包括比较冲突和没有成功响应的通信错误。
        if (!data["succeeded"].bool_value())
        {
            std::string rpgnames = "";
            for (auto pp: reporting_pgs)
            {
                rpgnames += (rpgnames.size() ? ", " : "")+std::to_string(pp.pool_pg_num.pool_id)+"/"+std::to_string(pp.pool_pg_num.pg_num);
            }
            printf("Error reporting PG %s states, will repeat the attempt: %s\n", rpgnames.c_str(), err.c_str());
            // One of PG state updates failed, put dirty flags back
            // 事务未确认成功，逐组恢复提交前交出的待发布状态。
            for (auto pp: reporting_pgs)
            {
                // 重新插入集合，与等待期间已经变脏的同一组自动合并。
                this->pg_state_dirty.insert(pp.pool_pg_num);
                // 本批原先需要写历史的组还须补回历史脏标记。
                if (pp.history_changed)
                {
                    // 异步等待期间对象可能已经移除，按联合键重新查找。
                    auto pg_it = this->pgs.find(pp.pool_pg_num);
                    // 只恢复仍存在的本地对象，避免复活已经回收的组。
                    if (pg_it != this->pgs.end())
                    {
                        // 下一次组装事务时重新取最新历史内容一并提交。
                        pg_it->second.history_changed = true;
                    }
                }
            }
            // 逐项检查比较失败时读回的状态，通信失败时可能没有任何回读结果。
            for (auto & res: data["responses"].array_items())
            {
                // 空结果没有可供判定的当前主，保留待重试状态。
                if (res["response_range"]["kvs"].array_items().size())
                {
                    // 每次范围查询只针对一个状态键，解码首条记录即可。
                    auto kv = st_cli->parse_etcd_kv(res["response_range"]["kvs"][0]);
                    // 只从当前集群前缀下的 PG 状态记录提取主身份。
                    if (kv.key.substr(0, st_cli->etcd_prefix.length()+10) == st_cli->etcd_prefix+"/pg/state/")
                    {
                        pool_id_t pool_id = 0;
                        pg_num_t pg_num = 0;
                        char null_byte = 0;
                        // 在池号和组号后额外尝试读取一个字符，以识别带多余后缀的键。
                        int scanned = sscanf(kv.key.c_str() + st_cli->etcd_prefix.length()+10, "%u/%u%c", &pool_id, &pg_num, &null_byte);
                        // 恰好匹配两个数字才是合法的池号与组号组合。
                        if (scanned == 2)
                        {
                            // 用回读键定位此刻的本地 PG，按现阶段判断冲突的严重性。
                            auto pg_it = pgs.find({ .pool_id = pool_id, .pg_num = pg_num });
                            // 本地组存在且既未离线也非启动中时，其他非零主意味着已承担的主身份发生冲突。
                            if (pg_it != pgs.end() && pg_it->second.state != PG_OFFLINE && pg_it->second.state != PG_STARTING &&
                                kv.value["primary"].uint64_value() != 0 &&
                                kv.value["primary"].uint64_value() != this->osd_num)
                            {
                                // PG is somehow captured by another OSD
                                printf("BUG: OSD %ju captured our PG %u/%u. Race condition detected, exiting\n",
                                    kv.value["primary"].uint64_value(), pool_id, pg_num);
                                // 为避免两个主继续服务同一 PG，撤销本实例租约并退出。
                                force_stop(1);
                                // 已决定停止，不能再为这批冲突状态安排重试。
                                return;
                            }
                        }
                    }
                }
            }
            // Retry after a short pause (hope we'll get some updates and update PG states accordingly)
            // 未发现必须退出的主身份冲突，等待 500 毫秒后按最新缓存重新组装事务。
            tfd->set_timer(500, false, [this](int) { report_pg_states(); });
        }
        else
        {
            // Success. We'll get our changes back via the watcher and react to them
            // 成功回包只负责收尾，主身份和历史版本的生效仍由观察流驱动。
            for (auto pp: reporting_pgs)
            {
                // 用提交时保存的编号重新定位当前对象，避免沿用过期引用。
                auto pg_it = this->pgs.find(pp.pool_pg_num);
                // 本地对象必须仍存在且提交后没有再次变脏，旧回包才可用于清理。
                if (pg_it != this->pgs.end() &&
                    pg_state_dirty.find(pp.pool_pg_num) == pg_state_dirty.end())
                {
                    // 只有当前仍为离线的 PG 才能从本机管理表移除。
                    if (pg_it->second.state == PG_OFFLINE)
                    {
                        // Forget offline PGs after reporting their state
                        // (if the state wasn't changed again)
                        // EC 组回收前还需归还按编码参数持有的资源引用。
                        if (pg_it->second.scheme == POOL_SCHEME_EC)
                        {
                            // 用该组的总分片数和数据分片数释放对应编码资源。
                            use_ec(pg_it->second.pg_size, pg_it->second.pg_data_size, false);
                        }
                        // 停组必须已经排空在途操作，否则删除对象会使操作持有悬空引用。
                        assert(!pg_it->second.inflight);
                        // 远端离线处理已确认且本地没有新变化，至此才回收 PG 对象。
                        this->pgs.erase(pg_it);
                    }
                }
            }
            // Push other PG state updates, if any
            // 立即尝试发送等待本批回包期间积累的新变化，无脏项时入口直接返回。
            report_pg_states();
        }
    });
}
