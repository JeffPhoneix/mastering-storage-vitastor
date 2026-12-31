// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include <sys/socket.h>
#include <sys/poll.h>
#include <sys/mman.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>

#include "addr_util.h"
#include "osd_primary.h"
#include "osd.h"
#include "osd_rmw.h"
#include "http_client.h"
#include "str_util.h"
#include "json_util.h"
#include "openssl_util.h"

// 保存外部事件设施和延迟创建存储的工厂，先解析本地可用的配置。
osd_t::osd_t(const json11::Json & config, ring_loop_i *ringloop, timerfd_manager_t *tfd,
    std::unique_ptr<etcd_state_client_t> st_cli_ptr, std::function<blockstore_i*(blockstore_config_t & config)> bs_factory)
{
    // 链读遇到连续空洞时，按最多 1 MiB 一段复用零数据。
    zero_buffer_size = 1<<20;
    // 零缓冲属于整个 OSD，可供多个回复的向量同时引用。
    zero_buffer = malloc_or_die(zero_buffer_size);
    // 在首次拼接空洞之前清零全部字节。
    memset(zero_buffer, 0, zero_buffer_size);

    // 借用主程序创建的循环和定时器，后续消费者依赖它们存活。
    this->ringloop = ringloop;
    this->tfd = tfd;
    // 接管集群状态客户端，后续回调从它读取池、PG 和镜像配置。
    this->st_cli = std::move(st_cli_ptr);
    // 先保留工厂，等选定存储配置后再打开本地块存储。
    this->bs_factory = bs_factory;

    // 分开保存各配置来源，便于集群配置变化时重新合并。
    this->cli_config = config.object_items();
    // 根据命令行指定的配置来源读取本地文件。
    this->file_config = msgr.read_config(this->cli_config);
    // 首次解析同时建立 OSD 身份和协议所需的块布局。
    parse_config(true);
}

// 将消息分派、集群配置加载和后台任务接入事件循环。
void osd_t::start()
{
    // 只有显式要求锁定内存时才向内核申请常驻内存。
    if (json_is_true(this->config["osd_memlock"]))
    {
        // Lock all OSD memory if requested
        // 覆盖已有及后续映射，支持按需锁页的平台还会启用该标志。
        if (mlockall(MCL_CURRENT|MCL_FUTURE
#ifdef MCL_ONFAULT
            | MCL_ONFAULT
#endif
            ) != 0)
        {
            fprintf(stderr, "osd_memlock is set to true, but mlockall() failed: %s\n", strerror(errno));
            // 无法兑现配置要求时终止启动。
            exit(-1);
        }
    }

    if (print_stats_timer_id == -1)
    {
        print_stats_timer_id = this->tfd->set_timer(print_stats_interval*1000, true, [this](int timer_id)
        {
            print_stats();
        });
    }
    if (slow_log_timer_id == -1)
    {
        slow_log_timer_id = this->tfd->set_timer(slow_log_interval*1000, true, [this](int timer_id)
        {
            print_slow();
        });
    }
    // 根据调节周期选择定时采样或固定的恢复延迟。
    apply_recovery_tune_interval();

    // 消息层借用 OSD 的定时器和提交环驱动连接及收发。
    msgr.tfd = this->tfd;
    msgr.ringloop = this->ringloop;
    // 收齐入站请求并确认连接仍有效后，由消息层交给统一分派入口。
    msgr.exec_op = [this](osd_op_t *op) { exec_op(op); };
    // 对端连接变化时重新核对受影响 PG 的可用成员。
    msgr.repeer_pgs = [this](osd_num_t peer_osd) { repeer_pgs(peer_osd); };
    // 主端连接失效时撤销它留在本机的 PG 锁记录。
    msgr.break_pg_locks = [this](osd_num_t peer_osd) { break_pg_locks(peer_osd); };
    // 握手时核对对端块布局和提交能力，并记下支持的协议特性。
    msgr.check_config_hook = [this](osd_client_t *cl, json11::Json conf) { return check_peer_config(cl, conf); };
    // 在握手得到证书身份后，为后续镜像权限检查准备用户信息。
    msgr.handshake_hook = [this](osd_client_t *cl)
    {
        // OSD 和管理员有独立身份，只有普通连接需要查用户记录。
        if (!cl->hs_result.peer_is_osd && !cl->hs_result.peer_is_admin)
            // 按证书通用名查找用户，缺失记录会影响后续权限判断。
            cl->user_info = st_cli->get_user(openssl_get_cn(cl->hs_result.peer_cert));
    };
    // 在消息层开始工作前装齐所有依赖 OSD 状态的回调。
    msgr.init();

    // 有集群地址时先加载全局配置，再由回调继续启动存储与监听。
    init_cluster();

    // 每轮事件处理都要推进 PG 状态并收发请求。
    consumer.loop = [this]() { loop(); };
    // 注册常驻消费者，独立于仅等待块存储就绪的临时消费者。
    ringloop->register_consumer(&consumer);
}

// 按回调依赖顺序拆除事件源、连接、存储和仍由 OSD 持有的请求。
osd_t::~osd_t()
{
    if (slow_log_timer_id >= 0)
    {
        tfd->clear_timer(slow_log_timer_id);
        slow_log_timer_id = -1;
    }
    // 取消恢复采样，避免继续读取即将销毁的消息统计。
    if (rtune_timer_id >= 0)
    {
        tfd->clear_timer(rtune_timer_id);
        rtune_timer_id = -1;
    }
    if (print_stats_timer_id >= 0)
    {
        tfd->clear_timer(print_stats_timer_id);
        print_stats_timer_id = -1;
    }
    // 停掉自动同步入口，防止拆除过程中再创建内部 SYNC。
    if (autosync_timer_id >= 0)
    {
        tfd->clear_timer(autosync_timer_id);
        autosync_timer_id = -1;
    }
    // 取消等待 PG 退避结束的恢复任务。
    if (recovery_retry_timer_id >= 0)
    {
        tfd->clear_timer(recovery_retry_timer_id);
        recovery_retry_timer_id = -1;
    }
    // 撤销为下一次 PG 状态计算安排的唤醒。
    if (peering_yield_timer_id >= 0)
    {
        tfd->clear_timer(peering_yield_timer_id);
        peering_yield_timer_id = -1;
    }
    // 先摘除常驻循环，再摘除可能仍在等待存储启动的消费者。
    ringloop->unregister_consumer(&consumer);
    ringloop->unregister_consumer(&init_consumer);
    // Tear down clients first: destroying a client cancels its operations and the
    // cancellation callbacks (continue_primary_*) still use the blockstore and the
    // PGs. The messenger is a member, so its own destructor would otherwise cancel
    // any still-bound operations after this body already cleared pgs. Destroy the
    // clients directly rather than through stop_client(): the stop protocol would
    // fire repeer and PG-report hooks on the way out of a dying OSD
    // 先让取消回调看见析构状态，阻止它们派发新的子请求。
    in_destruction = true;
    // 每次销毁都会改变连接表，下一轮重新取首项。
    while (!msgr.clients.empty())
        // 直接销毁连接，让遗留请求在 PG 和存储仍可访问时取消。
        msgr.destroy_client(msgr.clients.begin()->second);
    // 连接取消结束后才释放可能被回调引用的块存储。
    if (bs)
        delete bs;
    // Ops still in flight after the clients are gone will never complete; their
    // completion callbacks were the only owners.  The blockstore is already dead
    // (it dropped private state of queued ops in its own destructor), so nothing
    // can reference these ops anymore - release them here
    // 逐个回收已失去完成回调的后台恢复请求。
    for (auto & rp: recovery_ops)
        // 有些恢复记录尚未关联实际请求，跳过空指针。
        if (rp.second.osd_op)
            free_abandoned_op(rp.second.osd_op);
    // 请求释放后移除按对象索引的恢复记录。
    recovery_ops.clear();
    // 自动同步由单独的指针持有，不能依赖已消失的完成回调清理。
    if (autosync_op)
    {
        // 连同同步快照和子操作一起释放这笔内部请求。
        free_abandoned_op(autosync_op);
        autosync_op = NULL;
    }
    // 逐个 PG 区分仍在执行的 LIST 和已经交回的列表结果。
    for (auto & pp: pgs)
    {
        // 对等协商上下文持有本轮枚举请求及其结果缓冲。
        pg_peering_state_t *ps = pp.second.peering_state;
        // 没有协商上下文的 PG 无需清理枚举资源。
        if (!ps)
            continue;
        // 先处理还挂在协商上下文中的各成员 LIST。
        for (auto & lo: ps->list_ops)
        {
            // 从兜底集合摘除，避免下面再次回收同一请求。
            pending_owned_ops.erase(lo.second);
            // 本地 LIST 仍可能通过块存储操作持有结果内存。
            if (lo.second->bs_op)
            {
                // a self LIST's reply buffer is owned by the bs op (see
                // discard_list_subop); list_results entries own theirs
                // 先释放尚未移交给列表结果的缓冲，再删除块存储操作。
                free(lo.second->bs_op->buf);
                delete lo.second->bs_op;
                lo.second->bs_op = NULL;
            }
            // 当前成员的 LIST 已无后续完成者，直接释放外层请求。
            delete lo.second;
        }
        // 已完成的 LIST 把缓冲所有权交给了结果表，需逐项释放。
        for (auto & lr: ps->list_results)
            if (lr.second.buf)
                free(lr.second.buf);
        // 所有列表资源清理完毕后解除 PG 对协商上下文的引用。
        delete ps;
        pp.second.peering_state = NULL;
    }
    // 回收未被上述协商上下文覆盖的自有在途请求。
    for (osd_op_t *op: pending_owned_ops)
    {
        // a self LIST's reply buffer is owned by its bs op (see discard_list_subop)
        // 仅本地 LIST 的结果缓冲需要在通用清理之前单独释放。
        if (op->bs_op && op->bs_op->opcode == BS_OP_LIST && op->bs_op->buf)
            free(op->bs_op->buf);
        // 释放请求私有状态以及仍挂在其上的块存储操作。
        free_abandoned_op(op);
    }
    pending_owned_ops.clear();
    // 请求不再回调后，才可逐个销毁 PG 的版本整理批次。
    for (auto & pp: pgs)
    {
        // 只释放尚未由正常完成路径清空的批次。
        if (pp.second.flush_batch)
        {
            delete pp.second.flush_batch;
            pp.second.flush_batch = NULL;
        }
    }
#ifdef WITH_RDMACM
    // 通过消息层逐个撤销 RDMA-CM 监听资源。
    for (rdma_cm_id *listener: rdmacm_listeners)
        msgr.rdmacm_destroy_listener(listener);
    rdmacm_listeners.clear();
#endif
    // 关闭各绑定地址对应的 TCP 监听描述符。
    for (auto listen_fd: listen_fds)
        close(listen_fd);
    listen_fds.clear();
    // 请求及连接已拆除，此时回复向量不再借用零缓冲。
    free(zero_buffer);
    // 按每个 EC PG 的总分片数和数据分片数归还编码资源引用。
    for (auto & pp: pgs)
        if (pp.second.scheme == POOL_SCHEME_EC)
            use_ec(pp.second.pg_size, pp.second.pg_data_size, false);
    // 最后销毁 PG 表，结束其余状态对象的生命周期。
    pgs.clear();
}

// 在正常完成回调不会再到达时，按请求实际拥有的资源逐层回收。
void osd_t::free_abandoned_op(osd_op_t *op)
{
    // 只有已建立主操作上下文的请求才可能持有子操作和联合体资源。
    if (op->op_data)
    {
        auto od = op->op_data;
        // 本轮子操作数组可能尚未分配，也可能已由完成路径清除。
        if (od->subops)
        {
            // 按本轮分配的子操作数逐项解除所有权。
            for (unsigned i = 0; i < od->n_subops; i++)
            {
                // A subop's blockstore_op_t is owned by the subop (the completion
                // path deletes it); its rmw_buf aliases this very op_data blob
                // 各子操作独立拥有自己的块存储请求。
                delete od->subops[i].bs_op;
                od->subops[i].bs_op = NULL;
                // 读改写缓冲指向外层私有区，清掉别名以免子操作析构时误释放。
                od->subops[i].rmw_buf = NULL;
            }
            // 所有借用指针已解除，数组析构可以安全运行。
            delete[] od->subops;
            od->subops = NULL;
        }
        // unstable_* / dirty_pgs and chain_reads share one anonymous union:
        // which arm is live depends on the opcode, freeing both double-frees
        // READ 使用联合体中的快照链成员，只能按读请求的布局清理。
        if (op->req.hdr.opcode == OSD_OP_READ)
        {
            // 仅已规划数据区间的链读才可能另有链读数组。
            if (od->chain_reads)
                free(od->chain_reads);
        }
        // 非读操作按待稳定版本和脏 PG 快照的布局释放。
        else
        {
            // 待稳定版本数组与按 OSD 分组的索引配套分配。
            if (od->unstable_writes)
            {
                delete od->unstable_write_osds;
                delete[] od->unstable_writes;
            }
            // 脏 PG 快照单独分配，不能依赖版本数组是否存在。
            if (od->dirty_pgs)
                free(od->dirty_pgs);
        }
        // 子资源清空后一次释放主操作及其内嵌的条带和链信息。
        free(od);
        op->op_data = NULL;
    }
    // 外层请求自身也可能直接拥有块存储操作。
    delete op->bs_op;
    op->bs_op = NULL;
    // 最后交给请求析构函数回收其余自有缓冲。
    delete op;
}

// 创建本地存储，并在它具备服务能力后继续指定的启动步骤。
void osd_t::init_blockstore(std::function<void()> on_init)
{
    // 禁用本地存储时跳过工厂及其就绪等待。
    if (!json_is_true(this->config["disable_blockstore"]))
    {
        // 块存储工厂接收字符串键值表，使用当前合并后的配置。
        auto bs_cfg = json_to_string_map(this->config);
        try
        {
            // 工厂返回实例只表示创建成功，启动状态还要单独检查。
            this->bs = bs_factory(bs_cfg);
        }
        // 存储创建失败时不能继续登记一个可服务的 OSD。
        catch (std::exception & e)
        {
            fprintf(stderr, "[OSD %ju] %s\n", this->osd_num, e.what());
            // 请求以失败状态退出，并停止执行后续初始化。
            force_stop(1);
            return;
        }
        // Pre-configure pool PG shards
        // 对当前已知的每个池预设对象到 PG 的分片规则。
        for (auto & pool_item: st_cli->pool_config)
        {
            // 传入池号、PG 数和条带字节跨度，末参数为零表示不分批。
            auto st = bs->reshard_start(pool_item.first, pool_item.second.pg_count, pool_item.second.pg_stripe_size, 0);
            // 启动预配置要求当场结束，不应留下待继续的重分片状态。
            assert(!st);
        }
        // Autosync based on the number of unstable writes to prevent stalls due to insufficient journal space
        // 按整块折算日志容量，只取一半作为自动同步写入次数的上限。
        uint64_t max_autosync = bs->get_journal_size() / bs->get_block_size() / 2;
        // 配置阈值超过容量预算时向下收紧，较小值保持不变。
        if (autosync_writes > max_autosync)
            autosync_writes = max_autosync;
        // 调用方未传后续动作时，无需注册等待存储就绪的消费者。
        if (on_init)
        {
            // 存储已经启动时可在当前调用栈继续初始化。
            if (bs->is_started())
                on_init();
            // 尚在恢复本地状态时让事件循环继续运行，避免阻塞存储初始化。
            else
            {
                // 按值保存后续动作，使它在本函数返回后仍然有效。
                init_consumer.loop = [this, on_init]()
                {
                    // Wait for blockstore initialisation before actually starting OSD logic
                    // to prevent peering timeouts during restart with filled databases
                    // 只在存储报告就绪后交出后续启动步骤。
                    if (bs->is_started())
                    {
                        // 将后续动作排入立即队列，执行前先清除临时回调。
                        ringloop->set_immediate([this, on_init] { init_consumer.loop = NULL; on_init(); });
                        // 本轮就注销轮询者，防止再次排入同一个启动动作。
                        ringloop->unregister_consumer(&init_consumer);
                    }
                };
                // 临时消费者随每轮事件处理检查一次就绪状态。
                ringloop->register_consumer(&init_consumer);
            }
        }
    }
    // 明确跳过块存储时，非空后续动作无需等候就绪信号。
    else if (on_init)
    {
        on_init();
    }
}

// 合并各来源配置，区分启动布局与运行中可以调整的调度参数。
void osd_t::parse_config(bool init)
{
    // 允许远端覆盖的键依次由全局配置、命令行和单 OSD 配置覆盖文件值。
    config = msgr.merge_configs(cli_config, file_config, etcd_global_config, etcd_osd_config);
    if (config.find("log_level") == this->config.end())
        config["log_level"] = 1;
    // 初始化解析确定身份，后续普通热更新不重新编号。
    if (init)
    {
        // OSD number
        // 取出本机编号，消息握手和集群状态键都依赖它。
        osd_num = config["osd_num"].uint64_value();
        // 编号从 1 起，缺失或解析为零都无法标识本机。
        if (!osd_num)
        {
            fprintf(stderr, "osd_num is required in the configuration\n");
            // 在建立连接或登记状态之前拒绝无效身份。
            exit(1);
        }
        // 消息层和集群状态客户端必须使用同一 OSD 编号。
        msgr.osd_num = osd_num;
        st_cli->osd_num = osd_num;
    }
    // 存储实例已创建时才向其转交本轮配置。
    if (bs)
    {
        // 将合并后的 JSON 值转换为块存储接口使用的字符串。
        auto bs_cfg = json_to_string_map(config);
        // 已运行的块存储自行决定哪些参数可以立即生效。
        bs->parse_config(bs_cfg);
    }
    // 更新集群访问参数，供配置加载、租约和重试路径使用。
    st_cli->parse_config(config);
    // 消息层也需要区分首次建立传输配置与在线更新。
    msgr.parse_config(config, init);
    // 权限、数据布局、监听地址及运行角色在初始化解析时确定。
    if (init)
    {
        // 开启权限后，普通连接的镜像访问依赖握手身份。
        use_perms = json_is_true(config["use_perms"]);
        // 消息层没有启用加密时，拒绝启动依赖证书身份的权限检查。
        if (use_perms && !msgr.is_encryption_enabled())
        {
            fprintf(stderr, "use_perms requires encryption\n");
            exit(1);
        }
        // Vital Blockstore parameters
        // 每个本地数据分片的块大小以字节计，零值采用默认布局。
        bs_block_size = config["block_size"].uint64_value();
        if (!bs_block_size)
            bs_block_size = DEFAULT_BLOCK_SIZE;
        // 一个位图位代表的字节数也决定读写偏移和长度的对齐要求。
        bs_bitmap_granularity = config["bitmap_granularity"].uint64_value();
        if (!bs_bitmap_granularity)
            bs_bitmap_granularity = DEFAULT_BITMAP_GRANULARITY;
        // 每块的粒度数除以 8，得到一份块位图的字节数。
        clean_entry_bitmap_size = bs_block_size / bs_bitmap_granularity / 8;
        // 将数据块和位图长度交给消息层，用于确定协议载荷大小。
        msgr.bs_block_size = bs_block_size;
        msgr.clean_entry_bitmap_size = clean_entry_bitmap_size;
        // 池布局尚未加载时先用单块上限，随后按各池最大数据条带更新。
        msgr.max_write_request_size = MAX_DATA_BLOCK_SIZE; // will be changed after pool config
        // immediate_commit
        // 全部立即提交时，后台自动同步无需再为普通延迟写兜底。
        if (config["immediate_commit"] == "all")
            immediate_commit = IMMEDIATE_ALL;
        // 小写立即提交模式下，覆盖完整分片的写仍按未同步写记录。
        else if (config["immediate_commit"] == "small")
            immediate_commit = IMMEDIATE_SMALL;
        // 其余取值按非立即提交处理，由后续同步推进持久化。
        else
            immediate_commit = IMMEDIATE_NONE;
        // Bind address
        // 初始化可能在全局配置到达后再次执行，先清除上一次的地址。
        cfg_bind_addresses.clear();
        // 未指定地址时保留空列表，绑定阶段再根据网段选择。
        if (config.find("bind_address") != config.end())
        {
            // 单个字符串表示只显式指定一个绑定地址。
            if (config["bind_address"].is_string())
                cfg_bind_addresses.push_back(config["bind_address"].string_value());
            // 数组形式允许在多个本地地址上使用同一监听端口。
            else if (config["bind_address"].is_array())
                // 保留配置顺序，首个成功绑定的 TCP 端口将供其他地址复用。
                for (auto & addr: config["bind_address"].array_items())
                    cfg_bind_addresses.push_back(addr.string_value());
        }
        // 保存请求的 TCP 端口，实际监听端口由绑定调用回填。
        bind_port = config["bind_port"].uint64_value();
        // 无有效端口时传零，让绑定过程选择可用端口。
        if (bind_port <= 0 || bind_port > 65535)
            bind_port = 0;
#ifdef WITH_RDMACM
        // Use RDMA CM? (required for iWARP and may be useful for IB)
        // 支持 RDMA-CM 的构建接受布尔值或非零数字开关。
        this->use_rdmacm = config["use_rdmacm"].bool_value() || config["use_rdmacm"].uint64_value() != 0;
        // 只有同时启用 RDMA-CM 才允许关闭 TCP 监听。
        this->disable_tcp = this->use_rdmacm && (config["disable_tcp"].bool_value() || config["disable_tcp"].uint64_value() != 0);
#endif
        // OSD configuration
        // 租约续期节奏以秒计，未提供有效值时使用 5 秒。
        etcd_report_interval = config["etcd_report_interval"].uint64_value();
        if (etcd_report_interval <= 0)
            etcd_report_interval = 5;
        // 集群统计上报使用独立的秒级周期，零值回退到 30 秒。
        etcd_stats_interval = config["etcd_stats_interval"].uint64_value();
        if (etcd_stats_interval <= 0)
            etcd_stats_interval = 30;
        // 只读模式同时约束请求分派以及后台整理和恢复。
        readonly = json_is_true(config["readonly"]);
        // 仅显式关闭时才跳过主端 PG 配置应用。
        run_primary = !json_is_false(config["run_primary"]);
    }
    log_level = config["log_level"].uint64_value();
    // 记录是否刚解除再均衡暂停，以便重新唤醒放错位置的对象迁移。
    auto old_no_rebalance = no_rebalance;
    no_rebalance = json_is_true(config["no_rebalance"]);
    // 单独比较降级恢复开关，恢复与再均衡可以分别暂停。
    auto old_no_recovery = no_recovery;
    no_recovery = json_is_true(config["no_recovery"]);
    // 保留校验暂停状态，重新允许校验时需检查已有 PG 的计划。
    auto old_no_scrub = no_scrub;
    no_scrub = json_is_true(config["no_scrub"]);
    // 对等协商据此决定成员未全部连接时是否允许继续。
    allow_net_split = json_is_true(config["allow_net_split"]);
    // 周期变化时才替换已有的自动同步定时器。
    auto old_autosync_interval = autosync_interval;
    // 缺省保留当前周期，显式传零则关闭周期性同步。
    if (!config["autosync_interval"].is_null())
    {
        // Allow to set it to 0
        // 这里保存秒数，注册定时器时再转换为毫秒。
        autosync_interval = config["autosync_interval"].uint64_value();
        // 超过一小时的值回退到默认周期。
        if (autosync_interval > MAX_AUTOSYNC_INTERVAL)
            autosync_interval = DEFAULT_AUTOSYNC_INTERVAL;
    }
    // 数字和非空字符串都可指定写入次数阈值，包括显式的零。
    if (config["autosync_writes"].is_number() ||
        config["autosync_writes"].string_value() != "")
    {
        // Allow to set it to 0
        // 按未稳定写的次数计数，与按时间触发的同步分开配置。
        autosync_writes = config["autosync_writes"].uint64_value();
    }
    // 只在提供配置时更新客户端队列深度参数。
    if (!config["client_queue_depth"].is_null())
    {
        client_queue_depth = config["client_queue_depth"].uint64_value();
        // 将配置值抬到至少 128，此处没有执行请求限流。
        if (client_queue_depth < 128)
            client_queue_depth = 128;
    }
    // 恢复队列深度限制同时登记在 recovery_ops 中的对象数。
    recovery_queue_depth = config["recovery_queue_depth"].uint64_value();
    // 深度不在 1 到 2048 之间时退回单对象并发。
    if (recovery_queue_depth < 1 || recovery_queue_depth > MAX_RECOVERY_QUEUE)
        recovery_queue_depth = DEFAULT_RECOVERY_QUEUE;
    // 关闭自动调节时，恢复相关操作使用这个固定微秒延迟。
    recovery_sleep_us = config["recovery_sleep_us"].uint64_value();
    // 客户端负载较高时，恢复目标利用率向低端收缩。
    recovery_tune_util_low = config["recovery_tune_util_low"].is_null()
        ? 0.1 : config["recovery_tune_util_low"].number_value();
    // 调节公式会除以目标利用率，低端至少保留 0.01。
    if (recovery_tune_util_low < 0.01)
        recovery_tune_util_low = 0.01;
    // 客户端负载较低时采用恢复目标利用率的高端值。
    recovery_tune_util_high = config["recovery_tune_util_high"].is_null()
        ? 1.0 : config["recovery_tune_util_high"].number_value();
    // 高端值也不能低于调节公式允许的最小值。
    if (recovery_tune_util_high < 0.01)
        recovery_tune_util_high = 0.01;
    // 客户端利用率低于此端点时不再提高恢复目标。
    recovery_tune_client_util_low = config["recovery_tune_client_util_low"].is_null()
        ? 0 : config["recovery_tune_client_util_low"].number_value();
    // 包括缺省读出的零在内，低端点最终至少为 0.01。
    if (recovery_tune_client_util_low < 0.01)
        recovery_tune_client_util_low = 0.01;
    // 客户端利用率达到高端点时使用较低的恢复目标。
    recovery_tune_client_util_high = config["recovery_tune_client_util_high"].is_null()
        ? 0.5 : config["recovery_tune_client_util_high"].number_value();
    // 将客户端高端点限制在不小于 0.01 的范围。
    if (recovery_tune_client_util_high < 0.01)
        recovery_tune_client_util_high = 0.01;
    // 保留旧采样周期，稍后决定是否重建调节定时器。
    auto old_recovery_tune_interval = recovery_tune_interval;
    // 调节周期单位为秒，显式零值切换到固定延迟。
    recovery_tune_interval = config["recovery_tune_interval"].is_null()
        ? 1 : config["recovery_tune_interval"].uint64_value();
    // 平滑窗口按采样项计数，默认保留十次目标延迟。
    recovery_tune_agg_interval = config["recovery_tune_agg_interval"].is_null()
        ? 10 : config["recovery_tune_agg_interval"].uint64_value();
    // 计算出的额外等待未超过该微秒门槛时不插入延迟。
    recovery_tune_sleep_min_us = config["recovery_tune_sleep_min_us"].is_null()
        ? 10 : config["recovery_tune_sleep_min_us"].uint64_value();
    // 超过此微秒上限的样本会被调节器丢弃。
    recovery_tune_sleep_cutoff_us = config["recovery_tune_sleep_cutoff_us"].is_null()
        ? 10000000 : config["recovery_tune_sleep_cutoff_us"].uint64_value();
    // 按同类恢复在一个 PG 中选出的对象数决定何时轮换 PG。
    recovery_pg_switch = config["recovery_pg_switch"].uint64_value();
    // 零值回退到默认的每轮 128 个对象。
    if (recovery_pg_switch < 1)
        recovery_pg_switch = DEFAULT_RECOVERY_PG_SWITCH;
    // 非全部立即提交时，累计完成一批恢复操作后触发自动同步。
    recovery_sync_batch = config["recovery_sync_batch"].uint64_value();
    // 批量超出允许范围时恢复为每 16 次完成触发一次。
    if (recovery_sync_batch < 1 || recovery_sync_batch > MAX_RECOVERY_QUEUE)
        recovery_sync_batch = DEFAULT_RECOVERY_BATCH;
    auto old_print_stats_interval = print_stats_interval;
    print_stats_interval = config["print_stats_interval"].uint64_value();
    if (!print_stats_interval)
        print_stats_interval = 3;
    auto old_slow_log_interval = slow_log_interval;
    slow_log_interval = config["slow_log_interval"].uint64_value();
    if (!slow_log_interval)
        slow_log_interval = 10;
    inode_vanish_time = config["inode_vanish_time"].uint64_value();
    if (!inode_vanish_time)
        inode_vanish_time = 60;
    // PG 锁缺省启用，显式关闭才跳过这层主端身份约束。
    enable_pg_locks = config["enable_pg_locks"].is_null() || json_is_true(config["enable_pg_locks"]);
    // 记下锁的适用范围，变更后需要重新检查已存在的 PG。
    bool old_pg_locks_localize_only = pg_locks_localize_only;
    // 未明确指定时，只对允许从副本本地读的复制池启用锁。
    pg_locks_localize_only = config["enable_pg_locks"].is_null();
    // PG 重新取锁失败后的等待时间以毫秒计。
    pg_lock_retry_interval_ms = config["pg_lock_retry_interval"].uint64_value();
    // 配置为 0 或 1 毫秒时改用默认的 100 毫秒。
    if (pg_lock_retry_interval_ms <= 1)
        pg_lock_retry_interval_ms = 100;
    // 区分刚打开自动校验与原本已有校验计划的情况。
    auto old_auto_scrub = auto_scrub;
    auto_scrub = json_is_true(config["auto_scrub"]);
    // 将可读时间配置解析为秒，供 PG 计算下一次校验时间。
    global_scrub_interval = parse_time(config["scrub_interval"].string_value());
    // 未解析出有效周期时使用 30 天。
    if (!global_scrub_interval)
        global_scrub_interval = 30*86400;
    // 校验并发按在途对象数限制。
    scrub_queue_depth = config["scrub_queue_depth"].uint64_value();
    // 非法深度回退到一次校验一个对象。
    if (scrub_queue_depth < 1 || scrub_queue_depth > MAX_RECOVERY_QUEUE)
        scrub_queue_depth = 1;
    // 只有显式关闭时才不尝试从不一致的副本中找出可信组合。
    scrub_find_best = !json_is_false(config["scrub_find_best"]);
    // 限制 EC 校验为定位错误而枚举分片组合的工作量。
    scrub_ec_max_bruteforce = config["scrub_ec_max_bruteforce"].uint64_value();
    // 未提供正数时使用默认的 100 次组合预算。
    if (scrub_ec_max_bruteforce < 1)
        scrub_ec_max_bruteforce = 100;
    // 校验操作完成后的调度延迟以毫秒计。
    scrub_sleep_ms = config["scrub_sleep"].uint64_value();
    // 每次枚举限制返回的稳定对象数量，避免一次拉取整个 PG。
    scrub_list_limit = config["scrub_list_limit"].uint64_value();
    // 未设置上限时每批采用 262144 项。
    if (!scrub_list_limit)
        scrub_list_limit = 262144;
    // FIXME: chunked resharding disabled for now, will be re-enabled after fixes
    // 当前固定为零，重分片不按配置拆成多个小批次。
    pg_reshard_chunk_size = 0;
    // 保留分批重分片的暂停毫秒数，当前批大小为零。
    pg_reshard_chunk_pause_ms = config["pg_reshard_chunk_pause_ms"].uint64_value();
    if (!pg_reshard_chunk_pause_ms)
        pg_reshard_chunk_pause_ms = 100;
    // 仅从关闭切换到开启时，为现有 PG 补做自动校验计划。
    if (!old_auto_scrub && auto_scrub)
    {
        // Schedule scrubbing
        // 遍历已经建立的 PG，避免只有后续新建的 PG 获得计划。
        for (auto & pgp: pgs)
        {
            // 根据该 PG 的状态和校验周期确定下次执行时间。
            plan_scrub(pgp.second);
        }
    }
    // 解除全局暂停时需要重新调度已有计划。
    if (old_no_scrub && !no_scrub)
    {
        // Wakeup scrubbing
        // 逐个比较 PG 的下一次校验时间，找出最近的唤醒点。
        for (auto & pgp: pgs)
        {
            // 已到期的校验可直接唤醒，未来的计划交给定时器。
            schedule_scrub(pgp.second);
        }
    }
    // 解除任一恢复限制时，若没有恢复或版本整理在推进，就重新启动扫描。
    if ((old_no_rebalance && !no_rebalance || old_no_recovery && !no_recovery) &&
        !(peering_state & (OSD_RECOVERING | OSD_FLUSHING_PGS)))
    {
        // 保留其他工作位，让下一轮 handle_peers 选择可恢复对象。
        peering_state = peering_state | OSD_RECOVERING;
    }
    // 自动同步周期未变时保留现有定时器及其触发时间。
    if (old_autosync_interval != autosync_interval)
    {
        // 已有周期任务时先取消旧任务，避免新旧周期同时触发。
        if (autosync_timer_id >= 0)
        {
            // 通过原定时器编号撤销回调，并恢复未注册标记。
            this->tfd->clear_timer(autosync_timer_id);
            autosync_timer_id = -1;
        }
        // 新周期为零时只执行取消，不再安排周期性同步。
        if (autosync_interval != 0)
        {
            // 将配置秒数转换为毫秒，并注册重复执行的定时器。
            autosync_timer_id = this->tfd->set_timer(autosync_interval*1000, true, [this](int timer_id)
            {
                // 到期时尝试发起内部 SYNC，已有自动同步在途时不会重复创建。
                autosync();
            });
        }
    }
    if (old_print_stats_interval != print_stats_interval)
    {
        if (print_stats_timer_id >= 0)
        {
            tfd->clear_timer(print_stats_timer_id);
            print_stats_timer_id = -1;
        }
        if (print_stats_interval != 0)
        {
            print_stats_timer_id = this->tfd->set_timer(print_stats_interval*1000, true, [this](int timer_id)
            {
                print_stats();
            });
        }
    }
    if (old_slow_log_interval != slow_log_interval)
    {
        if (slow_log_timer_id >= 0)
        {
            tfd->clear_timer(slow_log_timer_id);
            slow_log_timer_id = -1;
        }
        if (slow_log_interval != 0)
        {
            slow_log_timer_id = this->tfd->set_timer(slow_log_interval*1000, true, [this](int timer_id)
            {
                print_slow();
            });
        }
    }
    // 调节周期改变时才切换采样任务或固定延迟。
    if (old_recovery_tune_interval != recovery_tune_interval)
    {
        // 由恢复调节器撤销旧定时器并应用新周期。
        apply_recovery_tune_interval();
    }
    // 锁从按本地读策略启用切换到显式配置，或反向切换时重新评估。
    if (old_pg_locks_localize_only != pg_locks_localize_only)
    {
        // 重新核对各池锁策略，必要时让已有 PG 重新协商。
        apply_pg_locks_localize_only();
    }
}

// 选取本机可服务的地址，为启用的传输方式建立监听入口。
void osd_t::bind_socket()
{
    // 显式指定的绑定地址优先于网段自动筛选。
    if (cfg_bind_addresses.size())
    {
        // 保存实际参与绑定的地址列表，供后续监听和状态登记使用。
        bind_addresses = cfg_bind_addresses;
    }
    // 没有显式地址但配置了 OSD 网段时，只选择匹配的本机接口。
    else if (msgr.all_osd_network_masks.size())
    {
        // 根据消息层解析出的网络掩码筛选本地地址。
        bind_addresses = getifaddr_list(msgr.all_osd_network_masks);
        // 指定网段却无匹配接口时不能回退到任意地址。
        if (!bind_addresses.size())
        {
            auto nets = implode(", ", msgr.all_osd_networks);
            fprintf(stderr, "Addresses matching osd_network(s) %s not found\n", nets.c_str());
            // 没有符合网络约束的入口，请求以失败状态停止。
            force_stop(1);
        }
    }
    // 两种地址约束都没有时采用 IPv4 通配地址。
    else
    {
        bind_addresses.push_back("0.0.0.0");
    }
    // 仅在配置允许 TCP 时创建普通套接字监听者。
    if (!disable_tcp)
    {
        // 每个地址单独监听，但同一 OSD 对外使用同一个 TCP 端口。
        for (auto & bind_address: bind_addresses)
        {
            // 首次使用配置端口并回填实际值，后续地址沿用该实际端口。
            int listen_fd = create_and_bind_socket(bind_address, listening_port ? listening_port : bind_port, listen_backlog, &listening_port);
            // 保留现有描述符标志并启用非阻塞，避免接入连接时卡住事件循环。
            fcntl(listen_fd, F_SETFL, fcntl(listen_fd, F_GETFL, 0) | O_NONBLOCK);
            // 将监听描述符的就绪事件交给事件管理器。
            tfd->set_fd_handler(listen_fd, false, [this](int fd, int events)
            {
                // 由消息层接收新连接并建立后续收发状态。
                msgr.accept_connections(fd);
            });
            // 保存描述符，析构时逐个关闭。
            listen_fds.push_back(listen_fd);
        }
    }
#ifdef WITH_RDMACM
    // 支持 RDMA-CM 的构建还需检查本次运行是否启用该传输。
    if (use_rdmacm)
    {
        // 在同一批地址上分别尝试建立 RDMA-CM 监听。
        for (auto & bind_address: bind_addresses)
        {
            // iWARP shares port numbers with TCP traffic and can't listen on the same port with TCP and RDMACM
            // 单独回填并复用 RDMA-CM 端口，避免与 TCP 共用端口的限制。
            auto listener = msgr.rdmacm_listen(bind_address, rdmacm_port, &rdmacm_port, log_level);
            // 只持有创建成功的监听器，其他地址仍可继续尝试。
            if (listener)
                rdmacm_listeners.push_back(listener);
        }
        // 所有 RDMA-CM 监听都失败且没有 TCP 后备入口时无法提供服务。
        if (!rdmacm_listeners.size() && disable_tcp)
        {
            fprintf(stderr, "Failed to create RDMA-CM listeners, exiting\n");
            // 请求失败退出，避免登记一个没有可用监听者的实例。
            force_stop(1);
        }
    }
#endif
}

// 停止接纳新请求，并让调用者轮询现有操作和块存储是否已可退出。
bool osd_t::shutdown()
{
    // 先关闭分派入口，后续检查期间不再增加新请求的在途计数。
    stopping = true;
    // 仍有已接纳的操作没有进入 finish_op，调用者需要继续驱动事件。
    if (inflight_ops > 0)
    {
        return false;
    }
    // 在途数归零后，还要让存在的块存储确认内部工作允许停止。
    return !bs || bs->is_safe_to_stop();
}

// 常驻消费者每轮推进后台 PG 工作以及网络收发。
void osd_t::loop()
{
    // 根据工作位推进对等协商、版本整理、恢复和校验。
    handle_peers();
    // 推进就绪连接上的请求读取，完整入站操作随后进入分派回调。
    msgr.read_requests();
    // 推进已排队的回复及发往其他 OSD 的子请求。
    msgr.send_replies();
    // 将准备好的异步工作提交给内核，完成结果由后续事件处理。
    ringloop->submit();
}

// 网络入站请求和内部后台请求共用校验、在途记账及操作码分派。
void osd_t::exec_op(osd_op_t *cur_op)
{
    // 记录本次开始执行的时间，供完成路径计算耗时。
    clock_gettime(CLOCK_REALTIME, &cur_op->tv_begin);
    // 已进入停止流程时直接丢弃新请求，不记入在途数也不发送回复。
    if (stopping)
    {
        // Throw operation away
        // 内部构造的请求可能在分派前就附带私有上下文。
        if (cur_op->op_data)
            free(cur_op->op_data);
        // 请求尚未进入执行状态，释放后不再走统一完成入口。
        delete cur_op;
        return;
    }
    // Clear the reply buffer
    // 清空整个固定回复头，避免未填写的字段带出旧内容。
    memset(cur_op->reply.buf, 0, OSD_PACKET_SIZE);
    // 校验失败也会走 finish_op，先记账才能与完成时的减计数配对。
    inflight_ops++;
    // 先校验协议魔数及操作码范围，再按操作类型解释联合体中的字段。
    if (cur_op->req.hdr.magic != SECONDARY_OSD_OP_MAGIC ||
        cur_op->req.hdr.opcode < OSD_OP_MIN || cur_op->req.hdr.opcode > OSD_OP_MAX ||
        // 副本读、写及稳定写使用分片内的 sec_rw 字节区间。
        ((cur_op->req.hdr.opcode == OSD_OP_SEC_READ ||
            cur_op->req.hdr.opcode == OSD_OP_SEC_WRITE ||
            cur_op->req.hdr.opcode == OSD_OP_SEC_WRITE_STABLE) &&
            // 拒绝超长请求以及长度或偏移未对齐位图粒度的分片访问。
            (cur_op->req.sec_rw.len > OSD_RW_MAX ||
            cur_op->req.sec_rw.len % bs_bitmap_granularity ||
            cur_op->req.sec_rw.offset % bs_bitmap_granularity)) ||
        // 主端读、写、删除使用镜像逻辑区间，不能套用副本头布局。
        ((cur_op->req.hdr.opcode == OSD_OP_READ ||
            cur_op->req.hdr.opcode == OSD_OP_WRITE ||
            cur_op->req.hdr.opcode == OSD_OP_DELETE) &&
            // 此处允许对齐的零长度读，链读可据此只请求位图。
            (cur_op->req.rw.len > OSD_RW_MAX ||
            cur_op->req.rw.len % bs_bitmap_granularity ||
            cur_op->req.rw.offset % bs_bitmap_granularity)))
    {
        // Bad command
        // 非法请求统一回报参数错误，并由完成入口归还在途计数。
        finish_op(cur_op, -EINVAL);
        return;
    }
    // 连通性探测无需访问 PG 或块存储，只读模式下也可应答。
    if (cur_op->req.hdr.opcode == OSD_OP_PING)
    {
        // Pong
        // 返回零表示探测成功，没有数据载荷。
        finish_op(cur_op, 0);
        return;
    }
    // 只读模式仅放行列出的读、锁、枚举、校验及查询操作。
    if (readonly &&
        cur_op->req.hdr.opcode != OSD_OP_SEC_READ &&
        cur_op->req.hdr.opcode != OSD_OP_SEC_LOCK &&
        cur_op->req.hdr.opcode != OSD_OP_SEC_LIST &&
        cur_op->req.hdr.opcode != OSD_OP_READ &&
        cur_op->req.hdr.opcode != OSD_OP_SEC_READ_BMP &&
        cur_op->req.hdr.opcode != OSD_OP_SCRUB &&
        cur_op->req.hdr.opcode != OSD_OP_DESCRIBE &&
        cur_op->req.hdr.opcode != OSD_OP_SHOW_CONFIG)
    {
        // Readonly mode
        // 其余操作在进入各自状态机前以只读错误结束。
        finish_op(cur_op, -EROFS);
        return;
    }
    // 配置查询也用于连接握手，独立于普通副本 I/O 分派。
    if (cur_op->req.hdr.opcode == OSD_OP_SHOW_CONFIG)
    {
        // 返回本机协议能力、块布局及提交策略等协商信息。
        exec_show_config(cur_op);
    }
    // 普通读与快照链读共用 READ 操作码。
    else if (cur_op->req.hdr.opcode == OSD_OP_READ)
    {
        // 主读入口检查元数据修订号和同池父链，再按 chain_size 选择读法。
        continue_primary_read(cur_op);
    }
    // 主端写需要协调同一对象的排队、版本分配和分片写入。
    else if (cur_op->req.hdr.opcode == OSD_OP_WRITE)
    {
        // 进入可由读改写及写子请求回调继续推进的状态机。
        continue_primary_write(cur_op);
    }
    // 客户端同步与 OSD 自发的自动同步共用主端同步流程。
    else if (cur_op->req.hdr.opcode == OSD_OP_SYNC)
    {
        // 对待同步目标和待稳定版本取快照，再分阶段等待各成员完成。
        continue_primary_sync(cur_op);
    }
    // 主端删除必须与同一对象已有的写入和稳定化操作协调。
    else if (cur_op->req.hdr.opcode == OSD_OP_DELETE)
    {
        // 由删除状态机决定分片删除、墓碑登记及后续收尾。
        continue_primary_del(cur_op);
    }
    // 墓碑清理是后台恢复的一部分，与客户端发起的普通删除分开。
    else if (cur_op->req.hdr.opcode == OSD_OP_TOMB_CLEANUP)
    {
        // Internal operation of the cleanup engine, never accepted from clients
        // 只认可本机内部请求标识，外部连接不能主动触发清理。
        if (cur_op->client_id != SELF_CLIENT)
            // 即使操作码合法，外部来源仍按非法请求结束。
            finish_op(cur_op, -EINVAL);
        else
            // 内部清理继续检查墓碑版本和各成员的清理进度。
            continue_primary_forget(cur_op);
    }
    // 校验请求需要跨成员比较对象内容和版本。
    else if (cur_op->req.hdr.opcode == OSD_OP_SCRUB)
    {
        // 交由主端校验状态机收集结果并更新对象异常状态。
        continue_primary_scrub(cur_op);
    }
    // 对象状态描述从主端维护的 PG 信息中取得。
    else if (cur_op->req.hdr.opcode == OSD_OP_DESCRIBE)
    {
        // 按请求条件构造对象位置和状态的回复。
        continue_primary_describe(cur_op);
    }
    // 其余已通过前置检查的操作进入副本侧分派。
    else
    {
        // 副本入口处理恢复节流和权限检查，带主端标志的 LIST 还会转回主端枚举。
        exec_secondary(cur_op);
    }
}

void osd_t::print_stats()
{
    if (bs && log_level > 1)
    {
        printf("[OSD %ju] Live entries: %ju (%ju bytes), garbage entries: %ju (%ju bytes)\n", osd_num,
            bs->get_live_entries(), bs->get_live_memory(), bs->get_garbage_entries(), bs->get_garbage_memory());
    }
    for (int i = OSD_OP_MIN; i <= OSD_OP_MAX; i++)
    {
        if (msgr.stats.op_stat_count[i] != prev_stats.op_stat_count[i] && i != OSD_OP_PING)
        {
            uint64_t avg = (msgr.stats.op_stat_sum[i] - prev_stats.op_stat_sum[i])/(msgr.stats.op_stat_count[i] - prev_stats.op_stat_count[i]);
            uint64_t bw = (msgr.stats.op_stat_bytes[i] - prev_stats.op_stat_bytes[i]) / print_stats_interval;
            if (msgr.stats.op_stat_bytes[i] != 0)
            {
                printf(
                    "[OSD %ju] avg latency for op %d (%s): %ju us, B/W: %.2f %s\n", osd_num, i, osd_op_names[i], avg,
                    (bw > 1024*1024*1024 ? bw/1024.0/1024/1024 : (bw > 1024*1024 ? bw/1024.0/1024 : bw/1024.0)),
                    (bw > 1024*1024*1024 ? "GB/s" : (bw > 1024*1024 ? "MB/s" : "KB/s"))
                );
            }
            else
            {
                printf("[OSD %ju] avg latency for op %d (%s): %ju us\n", osd_num, i, osd_op_names[i], avg);
            }
            prev_stats.op_stat_count[i] = msgr.stats.op_stat_count[i];
            prev_stats.op_stat_sum[i] = msgr.stats.op_stat_sum[i];
            prev_stats.op_stat_bytes[i] = msgr.stats.op_stat_bytes[i];
        }
    }
    for (int i = OSD_OP_MIN; i <= OSD_OP_MAX; i++)
    {
        if (msgr.stats.subop_stat_count[i] != prev_stats.subop_stat_count[i])
        {
            uint64_t avg = (msgr.stats.subop_stat_sum[i] - prev_stats.subop_stat_sum[i])/(msgr.stats.subop_stat_count[i] - prev_stats.subop_stat_count[i]);
            printf("[OSD %ju] avg latency for subop %d (%s): %jd us\n", osd_num, i, osd_op_names[i], avg);
            prev_stats.subop_stat_count[i] = msgr.stats.subop_stat_count[i];
            prev_stats.subop_stat_sum[i] = msgr.stats.subop_stat_sum[i];
        }
    }
    for (int i = 0; i < 2; i++)
    {
        if (recovery_stat[i].count > recovery_print_prev[i].count)
        {
            uint64_t bw = (recovery_stat[i].bytes - recovery_print_prev[i].bytes) / print_stats_interval;
            printf(
                "[OSD %ju] %s recovery: %.1f op/s, B/W: %.2f %s, avg latency %jd us, delay %jd us\n", osd_num, recovery_stat_names[i],
                (recovery_stat[i].count - recovery_print_prev[i].count) * 1.0 / print_stats_interval,
                (bw > 1024*1024*1024 ? bw/1024.0/1024/1024 : (bw > 1024*1024 ? bw/1024.0/1024 : bw/1024.0)),
                (bw > 1024*1024*1024 ? "GB/s" : (bw > 1024*1024 ? "MB/s" : "KB/s")),
                (recovery_stat[i].usec - recovery_print_prev[i].usec) / (recovery_stat[i].count - recovery_print_prev[i].count),
                recovery_target_sleep_us
            );
        }
    }
    memcpy(recovery_print_prev, recovery_stat, sizeof(recovery_stat));
    if (corrupted_objects > 0)
    {
        printf("[OSD %ju] %ju object(s) corrupted\n", osd_num, corrupted_objects);
    }
    if (incomplete_objects > 0)
    {
        printf("[OSD %ju] %ju object(s) incomplete\n", osd_num, incomplete_objects);
    }
    if (degraded_objects > 0)
    {
        printf("[OSD %ju] %ju object(s) degraded\n", osd_num, degraded_objects);
    }
    if (misplaced_objects > 0)
    {
        printf("[OSD %ju] %ju object(s) misplaced\n", osd_num, misplaced_objects);
    }
}

void osd_t::print_slow()
{
    cur_slow_op_primary = 0;
    cur_slow_op_secondary = 0;
    char alloc[1024];
    timespec now;
    clock_gettime(CLOCK_REALTIME, &now);
    // FIXME: Also track slow local blockstore ops and recovery/flush/scrub ops
    for (auto & kv: msgr.clients)
    {
        for (auto op: kv.second->received_ops)
        {
            if ((now.tv_sec - op->tv_begin.tv_sec) >= slow_log_interval)
            {
                int l = sizeof(alloc), n;
                char *buf = alloc;
#define bufprintf(s, ...) { n = snprintf(buf, l, s, __VA_ARGS__); n = n < 0 ? 0 : n; buf += n; l -= n; }
                bufprintf("[OSD %ju] Slow op %jx", osd_num, (uint64_t)op);
                if (kv.second->osd_num)
                {
                    bufprintf(" from peer OSD %ju (client %ju)", kv.second->osd_num, kv.second->client_id);
                }
                else
                {
                    bufprintf(" from client %ju", kv.second->client_id);
                }
                bufprintf(": %s id=%ju", osd_op_names[op->req.hdr.opcode], op->req.hdr.id);
                if (op->req.hdr.opcode == OSD_OP_SEC_READ || op->req.hdr.opcode == OSD_OP_SEC_WRITE ||
                    op->req.hdr.opcode == OSD_OP_SEC_WRITE_STABLE || op->req.hdr.opcode == OSD_OP_SEC_DELETE ||
                    op->req.hdr.opcode == OSD_OP_SEC_TOMBSTONE)
                {
                    bufprintf(" %jx:%jx v", op->req.sec_rw.oid.inode, op->req.sec_rw.oid.stripe);
                    if (op->req.sec_rw.version == UINT64_MAX)
                    {
                        bufprintf("%s", "max");
                    }
                    else
                    {
                        bufprintf("%ju", op->req.sec_rw.version);
                    }
                    if (op->req.hdr.opcode != OSD_OP_SEC_DELETE && op->req.hdr.opcode != OSD_OP_SEC_TOMBSTONE)
                    {
                        bufprintf(" offset=%x len=%x", op->req.sec_rw.offset, op->req.sec_rw.len);
                    }
                }
                else if (op->req.hdr.opcode == OSD_OP_SEC_STABILIZE || op->req.hdr.opcode == OSD_OP_SEC_ROLLBACK)
                {
                    for (uint64_t i = 0; i < op->req.sec_stab.len && i < sizeof(obj_ver_id)*12; i += sizeof(obj_ver_id))
                    {
                        obj_ver_id *ov = (obj_ver_id*)((uint8_t*)op->buf + i);
                        bufprintf(i == 0 ? " %jx:%jx v%ju" : ", %jx:%jx v%ju", ov->oid.inode, ov->oid.stripe, ov->version);
                    }
                    if (op->req.sec_stab.len > sizeof(obj_ver_id)*12)
                    {
                        bufprintf(", ... (%ju items)", op->req.sec_stab.len/sizeof(obj_ver_id));
                    }
                }
                else if (op->req.hdr.opcode == OSD_OP_SEC_LIST)
                {
                    bufprintf(
                        " oid=%jx/%jx-%jx/%jx pg=%u/%u, stripe=%ju, limit=%u",
                        op->req.sec_list.min_inode, op->req.sec_list.min_stripe,
                        op->req.sec_list.max_inode, op->req.sec_list.max_stripe,
                        op->req.sec_list.list_pg, op->req.sec_list.pg_count,
                        op->req.sec_list.pg_stripe_size, op->req.sec_list.stable_limit
                    );
                }
                else if (op->req.hdr.opcode == OSD_OP_READ || op->req.hdr.opcode == OSD_OP_WRITE ||
                    op->req.hdr.opcode == OSD_OP_DELETE)
                {
                    bufprintf(" inode=%jx offset=%jx len=%x", op->req.rw.inode, op->req.rw.offset, op->req.rw.len);
                }
                if (op->req.hdr.opcode == OSD_OP_SEC_READ || op->req.hdr.opcode == OSD_OP_SEC_WRITE ||
                    op->req.hdr.opcode == OSD_OP_SEC_WRITE_STABLE || op->req.hdr.opcode == OSD_OP_SEC_DELETE ||
                    op->req.hdr.opcode == OSD_OP_SEC_SYNC || op->req.hdr.opcode == OSD_OP_SEC_LIST ||
                    op->req.hdr.opcode == OSD_OP_SEC_TOMBSTONE ||
                    op->req.hdr.opcode == OSD_OP_SEC_STABILIZE || op->req.hdr.opcode == OSD_OP_SEC_ROLLBACK ||
                    op->req.hdr.opcode == OSD_OP_SEC_READ_BMP)
                {
                    cur_slow_op_secondary++;
                    if (op->bs_op)
                    {
                        auto diag = bs->get_op_diag(op->bs_op);
                        if (diag != "")
                            bufprintf(" %s", diag.c_str());
                    }
                }
                else if (op->req.hdr.opcode == OSD_OP_READ || op->req.hdr.opcode == OSD_OP_WRITE ||
                    op->req.hdr.opcode == OSD_OP_SYNC || op->req.hdr.opcode == OSD_OP_DELETE)
                {
                    cur_slow_op_primary++;
                    bufprintf(" state=%d", !op->op_data ? -1 : op->op_data->st);
                }
                else
                {
                    cur_slow_op_primary++;
                }
#undef bufprintf
                printf("%s\n", alloc);
            }
        }
    }
    if ((cur_slow_op_primary+cur_slow_op_secondary) > 0 && bs)
    {
        bs->dump_diagnostics();
    }
}
