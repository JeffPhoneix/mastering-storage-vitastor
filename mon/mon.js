// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

const { URL } = require('url');
const fs = require('fs');
const crypto = require('crypto');
const os = require('os');
const AntiEtcdAdapter = require('./antietcd_adapter.js');
const EtcdAdapter = require('./etcd_adapter.js');
const { create_http_server } = require('./http_server.js');
const { export_prometheus_metrics } = require('./prometheus.js');
const { etcd_tree, etcd_allow, etcd_nonempty_keys } = require('./etcd_schema.js');
const { validate_pool_cfg } = require('./pool_config.js');
const { sum_op_stats, sum_object_counts, sum_inode_stats, serialize_bigints } = require('./stats.js');
const stableStringify = require('./stable-stringify.js');
const { scale_pg_history } = require('./pg_utils.js');
const { get_osd_tree } = require('./osd_tree.js');
const { b64, de64, local_ips } = require('./utils.js');
const { recheck_primary, save_new_pgs_txn, generate_pool_pgs, count_primaries } = require('./pg_gen.js');

// 每个 Mon 实例持有一份集群状态镜像、选主租约和基于镜像重算的任务。
class Mon
{
    // 初始化进程共用的存储后端，并在当前监视器失效时创建下一代实例。
    static async run_forever(config)
    {
        // 没有本地配置文件时，直接用启动参数决定是否启用内嵌后端。
        let mergedConfig = config;
        // 优先检查指定路径，未指定时查找系统默认配置。
        if (fs.existsSync(config.config_path||'/etc/vitastor/vitastor.conf'))
        {
            // 在创建实例前读取后端启动参数，读取或解析失败会拒绝启动器的 Promise。
            const fileConfig = JSON.parse(fs.readFileSync(config.config_path||'/etc/vitastor/vitastor.conf', { encoding: 'utf-8' }));
            // 同名命令行参数覆盖文件中的后端配置。
            mergedConfig = { ...fileConfig, ...config };
        }
        // 等待可选的 AntiEtcd 初始化，后续各代适配器共用返回的后端。
        let antietcd = await AntiEtcdAdapter.start_antietcd(mergedConfig);
        // 保存当前实例，供退出信号和旧实例的失败回调辨认归属。
        let mon;
        // 每次重启重新建立本地状态和适配器，避免沿用失效实例的订阅游标。
        const run = () =>
        {
            console.log('Starting Monitor');
            // 传入原始启动参数，让新实例重新读取文件并保留配置优先级。
            const my_mon = new Mon(config);
            // 有内嵌后端就接入该实例，否则通过外部 etcd 访问集群元数据。
            my_mon.etcd = antietcd
                ? new AntiEtcdAdapter(my_mon, antietcd)
                : new EtcdAdapter(my_mon);
            // 首次读取全局配置前，先让适配器取得本地连接参数。
            my_mon.etcd.parse_config(my_mon.config);
            // 先发布当前实例，再安装可能触发下一次重启的回调。
            mon = my_mon;
            // 回调捕获本代实例，用于过滤迟到的失败通知。
            my_mon.on_die = () =>
            {
                // 只有尚未被替换的实例可以启动下一代，避免重复失败创建多个监视器。
                if (mon == my_mon)
                {
                    // Start a new instance
                    // 立即发起新一轮启动，旧实例的异步清理可能仍在进行。
                    run();
                }
            };
            // 启动过程独立运行，选主或载入状态失败时转入本实例的故障清理。
            my_mon.start().catch(my_mon.die);
        };
        // 启动首代监视器，不等待它获得主身份就继续注册进程信号。
        run();
        // 收到退出信号后等待当前实例停止，清理失败也会结束进程。
        const on_stop_cb = () => mon.on_stop().then(() => process.exit(0)).catch(err =>
        {
            console.error(err);
            // 退出请求不会因清理失败转入实例重启流程。
            process.exit(0);
        });
        // 交互中断和服务终止共用同一套撤租与退出流程。
        process.on('SIGINT', on_stop_cb);
        process.on('SIGTERM', on_stop_cb);
    }

    // 为一代监视器建立独立的配置、状态镜像和异步任务标志。
    constructor(config)
    {
        // 初始允许访问后端，停止时再阻止本实例发起后续工作。
        this.stopped = false;
        // 固定故障处理所属实例，便于直接作为 Promise 的拒绝回调传递。
        this.die = (e) => this._die(e);
        // 文件配置独立保留，集群全局配置删除后仍可恢复本地值。
        this.fileConfig = {};
        // 重建实例时重新检查配置文件，缺失时保留空的文件配置。
        if (fs.existsSync(config.config_path||'/etc/vitastor/vitastor.conf'))
        {
            // 从磁盘读取本代实例使用的原始配置，后续归一化只改合并结果。
            this.fileConfig = JSON.parse(fs.readFileSync(config.config_path||'/etc/vitastor/vitastor.conf', { encoding: 'utf-8' }));
        }
        // 保留最高优先级的命令行参数，供每次全局配置变化时重新覆盖。
        this.cliConfig = config;
        // 尚未读取集群配置，先合并本地两层参数以便连接后端。
        this.config = { ...this.fileConfig, ...this.cliConfig };
        // 首次访问后端前统一键前缀、超时单位和默认值。
        this.check_config();
        // 深拷贝空状态模板，避免各代实例共享嵌套的池、OSD 和 PG 记录。
        this.state = JSON.parse(JSON.stringify(etcd_tree));
        // 按 OSD 保存上次累计值和差分，供后续统计计算采样间变化。
        this.prev_stats = { osd_stats: {}, osd_diff: {} };
        // 标记是否已有布局重查在途，统计写池信息时也会检查它。
        this.recheck_pgs_active = false;
        // 防止两次统计汇总同时改写前次采样和汇总结果。
        this.updating_total_stats = false;
        // 订阅启动流程返回前，实例对外仍处于待命状态。
        this.watcher_active = false;
        // 初始只写新 PG 配置键，载入旧布局后才启用兼容双写。
        this.old_pg_config = false;
        // 记录本代监听是否见过旧路径下的 PG 统计事件。
        this.old_pg_stats_seen = false;
    }

    // 获得主身份后衔接全量快照与增量监听，再启动布局和统计维护。
    async start()
    {
        if (this.config.enable_prometheus || !('enable_prometheus' in this.config))
        {
            this.http = await create_http_server(this.config, (req, res) =>
            {
                const u = new URL(req.url, 'http://'+(req.headers.host || 'localhost'));
                if (u.pathname.replace(/\/+$/, '') == (this.config.mon_metrics_path||'/metrics'))
                {
                    if (!this.watcher_active)
                    {
                        res.writeHead(503);
                        res.write('Monitor is in standby mode. Please retrieve metrics from master monitor instance\n');
                    }
                    else
                    {
                        res.setHeader('Content-Type', 'text/plain; version=0.0.4; charset=utf-8');
                        res.write(export_prometheus_metrics(this.state));
                    }
                }
                else if (u.pathname.replace(/\/+$/, '') == (this.config.mon_healthcheck_path||'/healthcheck'))
                {
                    if (!this.watcher_active)
                    {
                        res.writeHead(503);
                        res.write('Monitor is in standby mode. Please retrieve metrics from master monitor instance\n');
                    }
                    else
                    {
                        res.setHeader('Content-Type', 'text/plain; version=0.0.4; charset=utf-8');
                        res.write('Monitor is active');
                    }
                }
                else
                {
                    res.writeHead(404);
                    res.write('Not found. Metrics path: '+(this.config.prometheus_path||'/metrics\n'));
                }
                res.end();
            });
            if (this.http)
            {
                this.http_connections = new Set();
                this.http.on('connection', conn =>
                {
                    this.http_connections.add(conn);
                    conn.once('close', () => this.http_connections.delete(conn));
                });
            }
        }
        // 先加载集群级参数，使申请租约和竞争主键使用合并后的配置。
        await this.load_config();
        // 完成成员登记并启动续租，让等待选主的实例也能保持租约。
        await this.get_lease();
        // 由适配器按后端模式取得主身份，等待期间还不会载入完整状态。
        await this.etcd.become_master();
        // A standby saw no changes: the primary rebalance waits from the takeover
        // 以接管时刻的毫秒时间戳作为本代首次主节点均衡的计时起点。
        this.last_unclean_time = Date.now();
        // 一次范围读取建立状态镜像，并记录快照之后的首个监听版本。
        await this.load_cluster_state();
        // 从快照留下的版本开始订阅，补接读取完成后发生的变化。
        await this.etcd.start_watcher(this.config.etcd_mon_retries);
        // 标记监听启动调用已返回，外部 etcd 的订阅确认仍由消息回调接收。
        this.watcher_active = true;
        // 逐池检查旧集群是否缺少布局优化器生成的实际 PG 宽度。
        for (const pool_id in this.state.config.pools)
        {
            // 池统计缺失或实际宽度转换后为零、无效，都需要补算。
            if (!this.state.pool.stats[pool_id] ||
                !Number(this.state.pool.stats[pool_id].pg_real_size))
            {
                // Generate missing data in etcd
                // 使已存摘要失效，即使拓扑没变也会进入完整优化流程。
                this.state.pg.config.hash = null;
                // 一个池缺数据就足以触发全局重算，无需继续检查。
                break;
            }
        }
        // 先按当前拓扑检查布局和主节点，再检查可用于后续优化的干净布局。
        await this.recheck_pgs();
        // Arms the primary rebalance timer when this monitor takes over a clean cluster
        // 接管时即使没有新的 PG 状态事件，也主动检查一次全局稳定条件。
        await this.save_last_clean();
        // 首轮统计交由定时器合并执行，启动流程不等统计写回。
        this.schedule_update_stats();
    }

    // 选主前单独读取全局配置，避免为待命实例加载整棵状态树。
    async load_config()
    {
        // 只查询当前前缀下的全局键，启动阶段传入负次数以持续尝试。
        const res = await this.etcd.etcd_call('/kv/txn', { success: [
            { requestRange: { key: b64(this.config.etcd_prefix+'/config/global') } }
        ] }, this.config.etcd_start_timeout, -1);
        // 找不到全局键时保留构造阶段的文件配置和命令行参数。
        if (res.responses[0].response_range.kvs)
        {
            // 复用监听事件的解析入口，统一配置覆盖顺序和适配器更新。
            this.parse_kv(res.responses[0].response_range.kvs[0]);
        }
    }

    // 将每次重新合并的原始参数转换成后端请求和定时器使用的值。
    check_config()
    {
        // 未指定命名空间时，所有集群键都从默认前缀下读取。
        this.config.etcd_prefix = this.config.etcd_prefix || '/vitastor';
        // 合并重复斜杠并规范普通前缀的首尾，后续键路径自行补分隔符。
        this.config.etcd_prefix = this.config.etcd_prefix.replace(/\/\/+/g, '/').replace(/^\/?(.*[^\/])\/?$/, '/$1');
        // 启动超时按秒配置，传给请求和等待定时器前换成毫秒。
        this.config.etcd_start_timeout = (this.config.etcd_start_timeout || 5) * 1000;
        // 基础续租周期以秒计，零或无效输入回退到五秒。
        this.config.etcd_mon_ttl = Number(this.config.etcd_mon_ttl) || 5;
        // 小于一秒的有效输入统一抬到一秒。
        if (this.config.etcd_mon_ttl < 1)
        {
            this.config.etcd_mon_ttl = 1;
        }
        // 监视器常规请求的单次超时直接使用毫秒。
        this.config.etcd_mon_timeout = Number(this.config.etcd_mon_timeout) || 0;
        // 非正超时统一回退到一秒，供续租和配置事务使用。
        if (this.config.etcd_mon_timeout <= 0)
        {
            this.config.etcd_mon_timeout = 1000;
        }
        // 尝试次数转换为数字，显式零也会选用默认的五次。
        this.config.etcd_mon_retries = Number(this.config.etcd_mon_retries) || 5;
        // 将负值收敛为零，避免常规请求沿用启动阶段的无限尝试语义。
        if (this.config.etcd_mon_retries < 0)
        {
            this.config.etcd_mon_retries = 0;
        }
        // 布局变更和干净布局补查共用这一毫秒级合并窗口。
        this.config.mon_change_timeout = Number(this.config.mon_change_timeout) || 1000;
        // 窗口至少保留一百毫秒，合并短时间内到达的多条变化。
        if (this.config.mon_change_timeout < 100)
        {
            this.config.mon_change_timeout = 100;
        }
        // 布局应用受阻时按此毫秒间隔检查监听游标是否已前进。
        this.config.mon_retry_change_timeout = Number(this.config.mon_retry_change_timeout) || 50;
        // 最短等待五十毫秒，避免冲突后连续轮询同一版本。
        if (this.config.mon_retry_change_timeout < 50)
        {
            this.config.mon_retry_change_timeout = 50;
        }
        // 统计汇总使用独立的毫秒级延迟，默认一秒。
        this.config.mon_stats_timeout = Number(this.config.mon_stats_timeout) || 1000;
        // 将统计合并间隔限制在一百毫秒以上或等于一百毫秒。
        if (this.config.mon_stats_timeout < 100)
        {
            this.config.mon_stats_timeout = 100;
        }
        // After this number of seconds, a dead OSD will be removed from PG distribution
        // 失联宽限期按秒与 OSD 最后一次统计报告时间相加。
        this.config.osd_out_time = Number(this.config.osd_out_time) || 0;
        // 零和无效输入都使用十分钟宽限期。
        if (!this.config.osd_out_time)
        {
            this.config.osd_out_time = 600; // 10 minutes by default
        }
        // With sticky_primaries, primaries are evened out after this number of seconds without changes
        // 未设置时等待三百秒，显式零或无效值会关闭定时均衡。
        this.config.primary_rebalance_time = this.config.primary_rebalance_time == null
            ? 300 : (Number(this.config.primary_rebalance_time) || 0);
    }

    // 接收一批监听事件，先更新本地镜像，再按变化种类分别安排后续工作。
    on_message(msg)
    {
        // 三个标志分别汇集统计输入、布局输入和 PG 运行状态变化。
        let stats_changed = false, changed = false, pg_states_changed = false;
        if (this.config.verbose)
        {
            console.log('Revision '+msg.header.revision+' events: ');
        }
        // A watcher that catches up gets its events in portions, each with the current etcd revision in the header
        // 进度通知可以没有事件，仍要据其头部更新续订位置。
        const events = msg.events||[];
        // 追赶历史时按本批末条事件的修改版本加一续读，避免跳过未送达的批次。
        this.etcd_watch_revision = BigInt(msg.watch_id && !msg.created && events.length
            ? events[events.length-1].kv.mod_revision : msg.header.revision)+BigInt(1);
        // 按收到的顺序逐条应用，同一键的后续事件可覆盖前一条结果。
        for (const e of events)
        {
            // 先解码并更新状态树，使后续调度读取本批已经应用的变化。
            const kv = this.parse_kv(e.kv);
            // 去掉集群前缀但保留开头斜杠，按键所属子树分类。
            const key = kv.key.substr(this.config.etcd_prefix.length);
            // OSD 上下线同时影响可用主节点、统计结果和集群稳定期。
            if (key.substr(0, 11) == '/osd/state/')
            {
                // 重新汇总在线状态变化后的统计数据。
                stats_changed = true;
                // 即便失联 OSD 仍在宽限期内，也要重查主节点可用性。
                changed = true;
                // 从最近一次 OSD 状态变化重新计算主节点均衡等待时间。
                this.last_unclean_time = Date.now();
            }
            // OSD、当前格式 PG 和分 inode 的原始采样都进入统计汇总。
            else if (key.substr(0, 11) == '/osd/stats/' || key.substr(0, 9) == '/pgstats/' || key.substr(0, 16) == '/osd/inodestats/')
            {
                // 容量变化需要的布局重查已由 parse_kv 单独安排。
                stats_changed = true;
            }
            // 兼容仍向旧 PG 统计路径上报的 OSD。
            else if (key.substr(0, 10) == '/pg/stats/')
            {
                // 记下旧格式事件已经出现，并让该批数据参与下一轮汇总。
                this.old_pg_stats_seen = true;
                stats_changed = true;
            }
            // PG 的实际运行状态决定能否更新最近一次干净布局。
            else if (key.substr(0, 10) == '/pg/state/')
            {
                // 同批多个 PG 上报只触发一次全池检查。
                pg_states_changed = true;
            }
            // 排除监视器自身写出的全局和 inode 汇总，其他未分类键触发布局重查。
            else if (key != '/stats' && key.substr(0, 13) != '/inode/stats/')
            {
                // 旧配置键被清除后，后续写入不再重建这个兼容键。
                if (key == '/config/pgs' && !kv.value)
                {
                    // 关闭暂停事务和普通配置事务中的旧路径双写。
                    this.old_pg_config = false;
                }
                // 将剩余配置、历史等变化合并为一次重查请求。
                changed = true;
            }
            if (this.config.verbose)
            {
                console.log(JSON.stringify({ ...e, kv: kv || undefined }));
            }
        }
        // 等整批状态都进入镜像后再评估各池是否干净。
        if (pg_states_changed)
        {
            // 异步保存干净布局，写入异常交由实例故障流程接管。
            this.save_last_clean().catch(this.die);
        }
        // 只有统计输入发生变化才安排这一批的汇总。
        if (stats_changed)
        {
            // 与已经等待中的统计任务共享一次定时唤醒。
            this.schedule_update_stats();
        }
        // 布局相关变化独立于统计和干净状态检查，可以同时触发。
        if (changed)
        {
            // 延迟重查，让相邻批次的配置和状态更新有机会一起生效。
            this.schedule_recheck();
        }
    }

    // Schedule save_last_clean() to to run after a small timeout (1s) (to not spam etcd)
    // 前一次干净布局保存尚未结束时，合并期间收到的补查请求。
    schedule_save_last_clean()
    {
        // 已停止的实例不再安排历史写入。
        if (this.stopped)
        {
            return;
        }
        // 已有补查定时器时沿用原定期限，避免每条事件都推迟执行。
        if (!this.save_last_clean_timer)
        {
            // 按变更合并窗口延迟读取届时最新的 PG 状态。
            this.save_last_clean_timer = setTimeout(() =>
            {
                // 先释放定时器槽位，若保存仍在运行就能再次排队。
                this.save_last_clean_timer = null;
                // 重新检查所有池，保存失败时让当前实例退出并重建。
                this.save_last_clean().catch(this.die);
            }, this.config.mon_change_timeout || 1000);
        }
    }

    // With sticky_primaries, even out primaries when all PGs stay clean and no OSD goes up or down
    // for primary_rebalance_time
    // 为保持现有主节点的策略安排一次稳定期结束后的均衡检查。
    schedule_primary_rebalance()
    {
        // 仅运行中的实例在全局干净、启用粘性主节点且等待时间为正时安排唯一计时器。
        if (this.stopped || this.primary_rebalance_timer || !this.all_pgs_clean || !this.config.sticky_primaries ||
            !(this.config.primary_rebalance_time > 0))
        {
            return;
        }
        // 将稳定期秒数换成毫秒，扣除从上次不稳定时刻到现在的时间。
        const wait = this.last_unclean_time + this.config.primary_rebalance_time*1000 - Date.now();
        // 已超过期限时也通过定时器异步触发，避免同步递归检查。
        this.primary_rebalance_timer = setTimeout(() =>
        {
            // 清除本次计时器引用，允许稳定期改变后重新计时。
            this.primary_rebalance_timer = null;
            // 等待期间可能再次失联或出现不干净的 PG，到时重新核实。
            if (this.primary_rebalance_calm())
            {
                // 只登记均衡需求，实际更换主节点由布局重查统一完成。
                this.primary_rebalance_due = true;
                // 与同期的拓扑变化共用重查队列。
                this.schedule_recheck();
            }
            else
            {
                // 若稳定期被推后则重新计算剩余时间，条件不满足时暂不计时。
                this.schedule_primary_rebalance();
            }
        }, wait > 0 ? wait : 0);
    }

    // Checked again when the pass runs: an OSD may go down or the option be set to 0 after the timer fires
    // 判断最近一次干净状态检查通过后，当前稳定期限是否已经到达。
    primary_rebalance_calm()
    {
        // 全局仍干净、等待功能仍开启且毫秒时钟已越过期限才允许执行。
        return this.all_pgs_clean && this.config.primary_rebalance_time > 0 &&
            Date.now() >= this.last_unclean_time + this.config.primary_rebalance_time*1000;
    }

    // 逐池保存最近一次干净布局，让后续优化能从稳定的 OSD 集合出发。
    async save_last_clean()
    {
        // 上一次事务尚未返回时，不并发写同一个历史键。
        if (this.save_last_clean_running)
        {
            // 留下一次延迟补查，本次调用直接返回而不等待原事务。
            this.schedule_save_last_clean();
            return;
        }
        // 在扫描前占用保存任务，直到本轮历史写入返回。
        this.save_last_clean_running = true;
        // last_clean_pgs is used to avoid extra data move when observing a series of changes in the cluster
        // 只为当前仍有配置的池重建历史映射，已删池不会被复制回来。
        const new_clean_pgs = { items: {} };
        // 任一有效池出现未就绪的 PG 都会取消本轮全局干净判定。
        let all_clean = true;
        // eslint-disable-next-line indent
    next_pool:
        // 每轮检查一个池，遇到首个不合格的 PG 就转到下一池。
        for (const pool_id in this.state.config.pools)
        {
            // 先沿用该池上次干净布局，整池检查通过后才替换。
            new_clean_pgs.items[pool_id] = (this.state.history.last_clean_pgs.items||{})[pool_id];
            // 从当前池配置取得应检查的 PG 数量和放置约束。
            const pool_cfg = this.state.config.pools[pool_id];
            // 静默校验失败的池保留旧记录，不参与这一轮全局干净判定。
            if (!validate_pool_cfg(pool_id, pool_cfg, this.config.placement_levels, false))
            {
                continue next_pool;
            }
            // PG 编号从一开始，必须覆盖配置要求的全部编号。
            for (let pg_num = 1; pg_num <= pool_cfg.pg_count; pg_num++)
            {
                // 池、PG 或状态数组尚未上报时，没有证据认定该池已干净。
                if (!this.state.pg.state[pool_id] ||
                    !this.state.pg.state[pool_id][pg_num] ||
                    !(this.state.pg.state[pool_id][pg_num].state instanceof Array))
                {
                    // Unclean
                    // 缺失状态会阻止全局均衡，同时保留本池原有历史。
                    all_clean = false;
                    // 跳过本池余下 PG，继续为其他池更新可用的干净布局。
                    continue next_pool;
                }
                // 保留状态标志的原始顺序，按完整组合判断是否允许保存。
                let st = this.state.pg.state[pool_id][pg_num].state.join(',');
                // 只接受单独 active，或 active 与 left_on_dead 的两种排列。
                if (st != 'active' && st != 'active,left_on_dead' && st != 'left_on_dead,active')
                {
                    // Unclean
                    // 任何额外状态都使本轮全局检查失败。
                    all_clean = false;
                    // 不用尚在恢复的布局覆盖本池上一次干净记录。
                    continue next_pool;
                }
            }
            // 全部 PG 通过后，记录此池当前配置中的目标 OSD 集合和主节点。
            new_clean_pgs.items[pool_id] = this.state.pg.config.items[pool_id];
        }
        // 先替换内存中的优化参考，后面的事务再将其发布到集群。
        this.state.history.last_clean_pgs = new_clean_pgs;
        // 将整轮检查结果交给定时器和实际均衡流程复查。
        this.all_pgs_clean = all_clean;
        // 只有全部参与检查的池都干净时才尝试安排主节点均衡。
        if (all_clean)
            // 由调度器继续判断粘性策略、等待时长和已有计时器。
            this.schedule_primary_rebalance();
        else
            // 仍有未就绪的 PG，稳定期限从此次检查的毫秒时间重新起算。
            this.last_unclean_time = Date.now();
        // 将各池共同组成的历史快照一次写入，未附加主租约或版本比较。
        await this.etcd.etcd_call('/kv/txn', {
            success: [ { requestPut: {
                key: b64(this.config.etcd_prefix+'/history/last_clean_pgs'),
                value: b64(JSON.stringify(this.state.history.last_clean_pgs))
            } } ],
        }, this.config.etcd_start_timeout, 0);
        // 写请求正常返回后才允许下一轮直接保存，异常由调用者处理。
        this.save_last_clean_running = false;
    }

    // 构造成员登记和主键公布时共用的监视器身份信息。
    get_mon_state()
    {
        // 返回本机地址列表和主机名，租约编号由登记或选主调用方另加。
        return { ip: local_ips(), hostname: os.hostname() };
    }

    // 申请当前实例的租约，登记成员并在等待选主期间持续续租。
    async get_lease()
    {
        // 在基础周期上加请求超时乘尝试次数的余量，申请时统一按秒计算。
        const max_ttl = this.config.etcd_mon_ttl + this.config.etcd_mon_timeout/1000*this.config.etcd_mon_retries;
        // Get lease
        // 申请失败时允许适配器持续尝试，取得租约后才能登记成员。
        let res = await this.etcd.etcd_call('/lease/grant', { TTL: max_ttl }, this.config.etcd_mon_timeout, -1);
        // 保存后端分配的租约号，供选主、条件写入、续租和停止时撤销。
        this.etcd_lease_id = res.ID;
        // Register in /mon/member, just for the information
        // 成员信息只描述本机，是否成为主监视器由独立主键决定。
        const state = this.get_mon_state();
        // 等待成员记录写入成功后再启动周期续租。
        res = await this.etcd.etcd_call('/kv/put', {
            // 用租约号区分同一主机上不同生命周期的监视器实例。
            key: b64(this.config.etcd_prefix+'/mon/member/'+this.etcd_lease_id),
            value: b64(JSON.stringify(state)),
            // 成员键随租约失效而清除，避免长期残留已离开的实例。
            lease: ''+this.etcd_lease_id
        }, this.config.etcd_start_timeout, 0);
        // Set refresh timer
        // 按基础周期运行续租，下一次触发不等待上一次请求完成。
        this.lease_timer = setInterval(() =>
        {
            // 续租使用常规请求超时和有限尝试次数，避免无限等待失效租约。
            this.etcd.etcd_call('/lease/keepalive', { ID: this.etcd_lease_id }, this.config.etcd_mon_timeout, this.config.etcd_mon_retries)
                .then(res =>
                {
                    // 返回的剩余 TTL 为假值时，当前实例不能继续依赖该租约。
                    if (!res.result.TTL)
                        // 退出当前实例，由启动器重新申请租约并竞争主身份。
                        this.die('Lease expired');
                })
                // 续租请求最终拒绝时走相同的故障重建路径。
                .catch(this.die);
        // 定时器使用毫秒，周期不包含申请租约时额外预留的重试时间。
        }, this.config.etcd_mon_ttl*1000);
    }

    // 停止本代实例的事件来源和待执行任务，并尝试撤销其成员及主键租约。
    async on_stop()
    {
        console.log('Stopping Monitor');
        if (this.http)
        {
            await new Promise(ok =>
            {
                this.http.close(ok);
                for (const conn of this.http_connections)
                    conn.destroy();
            });
            this.http = null;
        }
        // 停止接收新的集群变化，再撤掉由监听事件安排的各类定时任务。
        this.etcd.stop_watcher();
        // 取消尚未启动的干净布局补查，已经发出的历史写入另行完成。
        if (this.save_last_clean_timer)
        {
            // 清除延时回调并释放本代保存定时器的引用。
            clearTimeout(this.save_last_clean_timer);
            this.save_last_clean_timer = null;
        }
        // 停止稳定期计时，避免旧实例继续发起主节点均衡。
        if (this.primary_rebalance_timer)
        {
            // 取消本次均衡唤醒并清空其句柄。
            clearTimeout(this.primary_rebalance_timer);
            this.primary_rebalance_timer = null;
        }
        // 取消按 OSD 报告过期时间安排的未来检查。
        if (this.next_recheck_timer)
        {
            // 移除失联宽限期到点后的回调并释放句柄。
            clearTimeout(this.next_recheck_timer);
            this.next_recheck_timer = null;
        }
        // 已合并但尚未执行的布局变更交给后续实例重新读取。
        if (this.recheck_timer)
        {
            // 取消近期布局重查并清空排队标记。
            clearTimeout(this.recheck_timer);
            this.recheck_timer = null;
        }
        // 停止等待中的统计汇总，避免退出后再生成一批写请求。
        if (this.stats_timer)
        {
            // 移除统计定时回调并释放对应句柄。
            clearTimeout(this.stats_timer);
            this.stats_timer = null;
        }
        // 已开始续租的实例要先停止周期刷新，再尝试撤租。
        if (this.lease_timer)
        {
            // 清除周期任务只阻止后续触发，已发出的续租请求仍可能返回。
            clearInterval(this.lease_timer);
            this.lease_timer = null;
        }
        // 只有已取得租约时才有需要等待的撤销请求。
        let p = null;
        // 启动早期失败可能尚未获得租约，此时直接进入停止状态。
        if (this.etcd_lease_id)
        {
            // 暂存待撤销的编号，让本实例先放弃对该租约的引用。
            const lease_id = this.etcd_lease_id;
            // 后续再次进入停止流程时不会重复取出同一租约号。
            this.etcd_lease_id = null;
            // 在 stopped 阻止新请求之前发起撤租，暂不等待后端响应。
            p = this.etcd.etcd_call('/lease/revoke', { ID: lease_id }, this.config.etcd_mon_timeout, this.config.etcd_mon_retries);
        }
        // 'stopped' flag prevents all further etcd communications of this instance
        // 从这里开始调度器和适配器可拒绝本代实例的后续工作。
        this.stopped = true;
        // 只有实际发出了撤租请求，停止流程才需要等待其结果。
        if (p)
        {
            // 撤租拒绝会传给停止调用方，发出请求本身不能证明主键已释放。
            await p;
        }
    }

    // 获得主身份后建立一致版本的集群镜像，并兼容旧 PG 配置路径。
    async load_cluster_state()
    {
        // 在同一事务中读取集群前缀下的所有键，启动阶段允许持续尝试。
        const res = await this.etcd.etcd_call('/kv/txn', { success: [
            // 以斜杠的下一个字符 0 作为开区间上界，限定本集群的子键。
            { requestRange: { key: b64(this.config.etcd_prefix+'/'), range_end: b64(this.config.etcd_prefix+'0') } },
        ] }, this.config.etcd_start_timeout, -1);
        // 快照已包含返回版本的变化，从下一版本监听并用大整数保留精度。
        this.etcd_watch_revision = BigInt(res.header.revision)+BigInt(1);
        // 重建空树后再填充快照，避免保留先前单独加载的旧键。
        this.state = JSON.parse(JSON.stringify(etcd_tree));
        // 按事务中的范围读取结果逐组恢复集群状态。
        for (const response of res.responses)
        {
            // 每个键值都走与增量事件相同的解码、校验和配置更新路径。
            for (const kv of response.response_range.kvs)
            {
                // 解析时也会为已知 OSD 安排报告过期检查。
                this.parse_kv(kv);
            }
        }
        // 旧路径仍含池布局时，需要继续照顾读取旧键的 OSD。
        if (Object.keys((this.state.config.pgs||{}).items||{}).length)
        {
            // Support seamless upgrade to new OSDs
            // 新路径已有布局就保留它，仅在缺少条目时从旧路径复制。
            if (!Object.keys((this.state.pg.config||{}).items||{}).length)
            {
                // 同一份序列化结果既用于创建独立内存副本，也用于写入新键。
                const pgs = JSON.stringify(this.state.config.pgs);
                // 先让本地布局计算可以使用新路径下的配置对象。
                this.state.pg.config = JSON.parse(pgs);
                // 用条件事务发布兼容副本，避免覆盖快照之后写入的新配置。
                const res = await this.etcd.etcd_call('/kv/txn', {
                    success: [
                        { requestPut: { key: b64(this.config.etcd_prefix+'/pg/config'), value: b64(pgs) } },
                    ],
                    compare: [
                        // 新键最后修改版本必须早于下一监听版本，才能采用旧键内容。
                        { key: b64(this.config.etcd_prefix+'/pg/config'), target: 'MOD', mod_revision: ''+this.etcd_watch_revision, result: 'LESS' },
                    ],
                }, this.config.etcd_mon_timeout, this.config.etcd_mon_retries);
                // 比较未通过时本地副本可能过时，终止本次启动并重新读取快照。
                if (!res.succeeded)
                    throw new Error('Failed to duplicate old PG config to new PG config');
            }
            // 只要旧布局存在，即使新键原本已有数据，后续也保持双写。
            this.old_pg_config = true;
        }
    }

    // 为暂停事务枚举已有统计记录的 OSD，包括当前未在线的成员。
    all_osds()
    {
        // 返回统计树中的 OSD 编号字符串，调用方据此构造状态键。
        return Object.keys(this.state.osd.stats);
    }

    // 删池或调整 PG 数前，先发布整池暂停要求，再等待运行状态退出。
    async stop_all_pgs(pool_id)
    {
        // 分别跟踪是否仍有活动状态，以及是否所有配置都已经带暂停标志。
        let has_online = false, paused = true;
        // 遍历旧布局中的 PG，池没有条目时两个初始条件直接满足。
        for (const pg in this.state.pg.config.items[pool_id]||{})
        {
            // FIXME: Change all (||{}) to ?. (optional chaining) at some point
            // 缺失的运行状态按空列表处理，已有状态按完整组合检查。
            const cur_state = (((this.state.pg.state[pool_id]||{})[pg]||{}).state||[]).join(',');
            // 只有空状态或单独 offline 才允许继续切换布局。
            if (cur_state != '' && cur_state != 'offline')
            {
                // 任一 PG 尚未退出就阻止整池跨过暂停阶段。
                has_online = true;
            }
            // 运行状态已经离线也要检查目标配置是否明确要求暂停。
            if (!this.state.pg.config.items[pool_id][pg].pause)
            {
                // 只要一个条目缺少暂停标志，本轮就需要重新发布整池配置。
                paused = false;
            }
        }
        // 尚未全部标记暂停时先提交暂停配置，不能直接改变 PG 编号映射。
        if (!paused)
        {
            console.log('Stopping all PGs for pool '+pool_id+' before changing PG count');
            // 在独立副本上修改，保留监听镜像用于判断暂停是否已生效。
            const new_cfg = JSON.parse(JSON.stringify(this.state.pg.config));
            // 给目标池的每个旧 PG 设置暂停要求，其他池保持原样。
            for (const pg in new_cfg.items[pool_id])
            {
                // OSD 读取该标记后才能按暂停配置停止相应 PG。
                new_cfg.items[pool_id][pg].pause = true;
            }
            // Check that no OSDs change their state before we pause PGs
            // Doing this we make sure that OSDs don't wake up in the middle of our "transaction"
            // and can't see the old PG configuration
            // 同一次事务核实主身份、布局版本和已知 OSD 的状态版本。
            const checks = [
                // 只有主键仍绑定本实例租约时才允许发布暂停指令。
                { key: b64(this.config.etcd_prefix+'/mon/master'), target: 'LEASE', lease: ''+this.etcd_lease_id },
                // 拒绝覆盖本地镜像尚未看到的 PG 配置修改。
                { key: b64(this.config.etcd_prefix+'/pg/config'), target: 'MOD', mod_revision: ''+this.etcd_watch_revision, result: 'LESS' },
            ];
            // 逐个加入有统计记录的 OSD，检查暂停前是否出现新状态。
            for (const osd_num of this.all_osds())
            {
                // 从统计编号定位对应的在线状态键。
                const key = b64(this.config.etcd_prefix+'/osd/state/'+osd_num);
                // 当前状态键若已修改到监听游标或更晚版本，就拒绝本次暂停写入。
                checks.push({ key, target: 'MOD', result: 'LESS', mod_revision: ''+this.etcd_watch_revision });
            }
            // 所有比较同时通过才写入带暂停标记的布局副本。
            const txn = {
                compare: checks,
                success: [
                    { requestPut: { key: b64(this.config.etcd_prefix+'/pg/config'), value: b64(JSON.stringify(new_cfg)) } },
                ],
            };
            // 仍处于旧配置兼容期时，两条路径必须同时收到暂停要求。
            if (this.old_pg_config)
            {
                // 将旧键写入加入同一成功分支，避免分两次发布。
                txn.success.push({ requestPut: { key: b64(this.config.etcd_prefix+'/config/pgs'), value: b64(JSON.stringify(new_cfg)) } });
            }
            // 等待事务响应，此处不区分比较成功与失败，下一轮以监听镜像为准。
            await this.etcd.etcd_call('/kv/txn', txn, this.config.etcd_mon_timeout, 0);
            // 已发出暂停要求也不能证明 PG 已退出，通知调用方等待变化后重试。
            return false;
        }
        // 全部配置已经暂停时，只有未观察到活动 PG 才允许调整或删除布局。
        return !has_online;
    }

    // 比较放置输入摘要，决定重新优化全部池还是只检查现有布局的主节点。
    async recheck_pgs()
    {
        // 定时器触发前实例可能已停止，此时不再基于旧镜像计算。
        if (this.stopped)
        {
            return;
        }
        // 已有一轮优化或条件写入在途时，不让第二轮并行修改布局。
        if (this.recheck_pgs_active)
        {
            // 合并为稍后的复查，以便处理当前计算期间到达的新变化。
            this.schedule_recheck();
            return;
        }
        // 标记布局任务在途，统计汇总据此避开池统计和回填限制写入。
        this.recheck_pgs_active = true;
        // 均衡请求到期后仍须确认当前所有 PG 干净且稳定时间足够。
        const rebalance_primaries = this.primary_rebalance_due && this.primary_rebalance_calm();
        // 到期请求若因近期变化失去执行条件，尝试按新的期限再安排。
        if (this.primary_rebalance_due && !rebalance_primaries)
            // 调度器会在集群未干净或等待功能关闭时暂缓计时。
            this.schedule_primary_rebalance();
        // 消费本轮到期标志，等待期间新产生的请求可再次置位。
        this.primary_rebalance_due = false;
        // The next pass waits again, also before the moved PGs report their state
        // 本轮准备均衡时先重置起点，避免下一轮立即再次搬动主节点。
        if (rebalance_primaries)
            this.last_unclean_time = Date.now();
        // Take configuration and state, check it against the stored configuration hash
        // Recalculate PGs and save them to etcd if the configuration is changed
        // FIXME: Do not change anything if the distribution is good and random enough and no PGs are degraded
        // 在线集合用于选主，放置树则可暂时保留仍在失联宽限期内的 OSD。
        const { up_osds, levels, osd_tree } = get_osd_tree(this.config, this.state);
        // 只把放置树、层级和池配置纳入摘要，在线集合单独参与主节点选择。
        const tree_cfg = {
            osd_tree,
            levels,
            pools: this.state.config.pools,
        };
        // 稳定序列化消除对象键顺序差异，再计算可与已存布局比较的摘要。
        const tree_hash = sha1hex(stableStringify(tree_cfg));
        // 输入摘要变化或首次接管时摘要被清空，都需要重新生成各池布局。
        if (this.state.pg.config.hash != tree_hash)
        {
            // 本轮优先重排布局，原定的主节点均衡另等一个稳定期。
            if (rebalance_primaries)
                // 重新安排定时检查，让新布局有时间完成状态上报。
                this.schedule_primary_rebalance();
            // Something has changed
            console.log('Pool configuration or OSD tree changed, re-optimizing');
            // First re-optimize PGs, but don't look at history yet
            // 并行求解各池目标分布，等待全部结果后再共同构造写事务。
            const optimize_results = (await Promise.all(Object.keys(this.state.config.pools)
                // 每个池共享本轮树和层级，过滤配置校验等原因产生的空结果。
                .map(pool_id => generate_pool_pgs(this.state, this.config, pool_id, osd_tree, levels)))).filter(r => r);
            // Then apply the modification in the form of an optimistic transaction,
            // each time considering new pg/history modifications (OSDs modify it during rebalance)
            // 暂停尚未完成或事务比较失败时，保留优化结果并等待镜像更新。
            while (!await this.apply_pool_pgs(optimize_results, up_osds, osd_tree, tree_hash))
            {
                console.log(
                    'Someone changed PG configuration while we also tried to change it.'+
                    ' Retrying in '+this.config.mon_retry_change_timeout+' ms'
                );
                // Failed to apply - parallel change detected. Wait a bit and retry
                // 记下应用失败后看到的游标，避免持续用同一份历史重建事务。
                const old_rev = this.etcd_watch_revision;
                // 只有监听位置发生变化才重新评估输入，这个循环没有独立截止时间。
                while (this.etcd_watch_revision === old_rev)
                {
                    // 按重试间隔让出事件循环，允许监听回调更新状态和游标。
                    await new Promise(ok => setTimeout(ok, this.config.mon_retry_change_timeout));
                }
                // 用新镜像重建放置树，判断已有优化结果是否仍可使用。
                const new_ot = get_osd_tree(this.config, this.state);
                // 保持与首次计算相同的摘要字段，纳入等待期间的新池配置。
                const new_tcfg = {
                    osd_tree: new_ot.osd_tree,
                    levels: new_ot.levels,
                    pools: this.state.config.pools,
                };
                // 摘要改变时旧解失效，摘要相同则回到循环重取历史并再次应用。
                if (sha1hex(stableStringify(new_tcfg)) !== tree_hash)
                {
                    // Configuration actually changed, restart from the beginning
                    // 先释放当前任务标志，否则新一轮会被当成重复重查。
                    this.recheck_pgs_active = false;
                    // 下一次事件循环重新优化，异步失败交给故障重建流程。
                    setImmediate(() => this.recheck_pgs().catch(this.die));
                    // 当前调用在新一轮完成前返回，不再提交已经过时的结果。
                    return;
                }
                // Configuration didn't change, PG history probably changed, so just retry
            }
            console.log('PG configuration successfully changed');
        }
        else
        {
            // Nothing changed, but we still want to recheck the distribution of primaries
            // 放置输入未变时仍按在线集合修正主节点，并检查是否需要解除暂停。
            let new_pg_config = recheck_primary(this.state, this.config, up_osds, osd_tree, rebalance_primaries);
            // 只有主节点或暂停标志确有修改时才产生待写配置。
            if (new_pg_config)
            {
                // 以当前主租约和已观察的 PG 配置版本为条件发布修改。
                const ok = await this.save_pg_config(new_pg_config);
                // 比较通过表示配置已写入，OSD 是否完成切换仍要看后续状态。
                if (ok)
                    console.log('PG configuration successfully changed');
                else
                {
                    console.log('Someone changed PG configuration while we also tried to change it. Retrying in '+this.config.mon_change_timeout+' ms');
                    // 比较失败时保留本轮均衡意图，也保留等待期间新到的请求。
                    this.primary_rebalance_due = this.primary_rebalance_due || rebalance_primaries;
                    // 延后按最新状态重新选择主节点，不直接重发旧配置。
                    this.schedule_recheck();
                }
            }
        }
        // 正常完成后允许下一轮重查，并恢复统计任务对池信息的写入。
        this.recheck_pgs_active = false;
    }

    // 将各池优化结果与当前 PG 历史合并，构造一次有版本保护的布局更新。
    async apply_pool_pgs(results, up_osds, osd_tree, tree_hash)
    {
        // 每次尝试都新建事务，重新收集这一轮所依据的版本和写删操作。
        const etcd_request = {
            compare: [
                // 池配置若已在本地监听位置之后更新，拒绝按旧约束发布布局。
                { key: b64(this.config.etcd_prefix+'/config/pools'), target: 'MOD', mod_revision: ''+this.etcd_watch_revision, result: 'LESS' },
            ],
            // 各池清理、历史、统计和最终 PG 配置都追加到此成功分支。
            success: [],
        };
        // 先遍历原布局，找出必须停止旧 PG 才能继续的池。
        for (const pool_id in (this.state.pg.config||{}).items||{})
        {
            // We should stop all PGs when deleting a pool or changing its PG count
            // 已删池或目标 PG 数不同于旧布局最大编号时，旧编号映射需要退出。
            if (!this.state.config.pools[pool_id] ||
                this.state.pg.config.items[pool_id] && this.state.config.pools[pool_id].pg_count !=
                // 对编号取数值最大值，存在编号空洞时也不会误用键的个数。
                Object.keys(this.state.pg.config.items[pool_id]).reduce((a, c) => (a < (0|c) ? (0|c) : a), 0))
            {
                // 等待整池配置已暂停且无活动状态，必要时由该调用先发暂停事务。
                if (!await this.stop_all_pgs(pool_id))
                {
                    // 任一池还未停妥就放弃本轮组装，调用方等监听变化后再试。
                    return false;
                }
            }
            // 已从池配置中消失的池，在新布局提交时一并清理关联记录。
            if (!this.state.config.pools[pool_id])
            {
                // Delete PG history and stats of the deleted pool
                // 范围只覆盖该池编号下的 PG 历史，避免误删编号前缀相同的池。
                etcd_request.success.push({ requestDeleteRange: {
                    key: b64(this.config.etcd_prefix+'/pg/history/'+pool_id+'/'),
                    range_end: b64(this.config.etcd_prefix+'/pg/history/'+pool_id+'0'),
                } });
                // 兼容清理旧路径中按池和 PG 编号保存的统计。
                etcd_request.success.push({ requestDeleteRange: {
                    key: b64(this.config.etcd_prefix+'/pg/stats/'+pool_id+'/'),
                    range_end: b64(this.config.etcd_prefix+'/pg/stats/'+pool_id+'0'),
                } });
                // 同时清除新路径下该池全部 PG 的统计记录。
                etcd_request.success.push({ requestDeleteRange: {
                    key: b64(this.config.etcd_prefix+'/pgstats/'+pool_id+'/'),
                    range_end: b64(this.config.etcd_prefix+'/pgstats/'+pool_id+'0'),
                } });
            }
        }
        // 在独立布局副本上累积变更，提交前不直接修改监听维护的配置。
        const new_pg_config = JSON.parse(JSON.stringify(this.state.pg.config));
        // 开启粘性主节点时共享各 OSD 的主节点计数，让后续池看到前面池的调整。
        const primary_counts = this.config.sticky_primaries ? count_primaries(new_pg_config) : null;
        // 从布局副本中逐池移除已删除的配置，并同步修正主节点计数。
        for (const pool_id in (new_pg_config||{}).items||{})
        {
            // 仍有池配置的条目留给后面的优化结果更新。
            if (!this.state.config.pools[pool_id])
            {
                // 收集删池前的实际 OSD 集合，供历史清理按旧编号展开。
                const prev_pgs = [];
                // 按旧布局逐个提取 PG 对应的存储成员。
                for (const pg in new_pg_config.items[pool_id]||{})
                {
                    // 配置中的 PG 编号从一开始，布局数组下标从零开始。
                    prev_pgs[pg-1] = new_pg_config.items[pool_id][pg].osd_set;
                }
                // Also delete pool statistics
                // 删除该池单独的汇总键，与前面的逐 PG 统计清理一起提交。
                etcd_request.success.push({ requestDeleteRange: {
                    key: b64(this.config.etcd_prefix+'/pool/stats/'+pool_id),
                } });
                // 以空目标布局和空历史移除池条目，并追加旧 PG 历史的条件清理。
                save_new_pgs_txn(new_pg_config, etcd_request, this.state, this.config.etcd_prefix,
                    this.etcd_watch_revision, pool_id, up_osds, osd_tree, prev_pgs, [], [], primary_counts);
            }
        }
        // 对每个有效优化结果重新读取当前历史，避免沿用求解开始时的旧记录。
        for (const pool_res of results)
        {
            // 用优化结果携带的池号关联本地配置、历史和统计。
            const pool_id = pool_res.pool_id;
            const pool_cfg = this.state.config.pools[pool_id];
            // 按旧 PG 编号建立可独立修改的历史数组。
            let pg_history = [];
            // 只从现有布局中的 PG 收集历史，尚未创建的池按空列表处理。
            for (const pg in ((this.state.pg.config.items||{})[pool_id]||{}))
            {
                // 只有已经上报历史的 PG 才需要保留原有恢复线索。
                if (this.state.pg.history[pool_id] &&
                    this.state.pg.history[pool_id][pg])
                {
                    // 深拷贝历史，后续合并旧集合时不改动监听镜像。
                    pg_history[pg-1] = JSON.parse(JSON.stringify(this.state.pg.history[pool_id][pg]));
                }
            }
            // 另存当前真正生效的目标集合，与优化器参考的最近干净布局区分。
            const real_prev_pgs = [];
            // 逐个导出现有 PG 的成员顺序，供新旧分布比较。
            for (const pg in ((this.state.pg.config.items||{})[pool_id]||{}))
            {
                // 复制成员数组，保留旧编号到实际 OSD 集合的对应关系。
                real_prev_pgs[pg-1] = [ ...this.state.pg.config.items[pool_id][pg].osd_set ];
            }
            // 只有已有布局且 PG 数发生变化时，才需要重建编号之间的历史映射。
            if (real_prev_pgs.length > 0 && real_prev_pgs.length != pool_res.pgs.length)
            {
                console.log(
                    `Changing PG count for pool ${pool_id} (${pool_cfg.name || 'unnamed'})`+
                    ` from: ${real_prev_pgs.length} to ${pool_res.pgs.length}`
                );
                // 将可能包含同一批对象的旧 PG 历史合并到对应的新 PG。
                pg_history = scale_pg_history(pg_history, real_prev_pgs, pool_res.pgs);
                // Drop stats
                // 编号含义已变，删除当前格式下该池旧的逐 PG 统计以待重新上报。
                etcd_request.success.push({ requestDeleteRange: {
                    key: b64(this.config.etcd_prefix+'/pgstats/'+pool_id+'/'),
                    range_end: b64(this.config.etcd_prefix+'/pgstats/'+pool_id+'0'),
                } });
            }
            // 把已有空间占用与本轮优化得出的容量、实际宽度和效率合并。
            const stats = {
                // 保留按 1024 的四次方折算的原始已用空间，首次建池从零开始。
                used_raw_tb: (this.state.pool.stats[pool_id]||{}).used_raw_tb || 0,
                // 采用优化器针对新目标分布计算的池统计字段。
                ...pool_res.stats,
            };
            // 在发布新布局的同一事务中更新该池汇总信息。
            etcd_request.success.push({ requestPut: {
                key: b64(this.config.etcd_prefix+'/pool/stats/'+pool_id),
                value: b64(JSON.stringify(stats)),
            } });
            // 为新布局选择主节点、合并旧成员历史，并追加逐 PG 的版本比较和写删操作。
            save_new_pgs_txn(new_pg_config, etcd_request, this.state, this.config.etcd_prefix,
                this.etcd_watch_revision, pool_id, up_osds, osd_tree, real_prev_pgs, pool_res.pgs, pg_history, primary_counts);
        }
        // 将本次求解依据的输入摘要随布局保存，供下一轮判断是否需要重算。
        new_pg_config.hash = tree_hash;
        // 按候选布局估算回填后的容量压力，得到需要限制回填的池及相关 OSD。
        const { backfillfull_pools, backfillfull_osds } = sum_object_counts(
            // 临时替换计算视图中的 PG 配置，其他统计仍取当前集群镜像。
            { ...this.state, pg: { ...this.state.pg, config: new_pg_config } }, this.config
        );
        if (backfillfull_pools.join(',') != ((this.state.pg.config||{}).backfillfull_pools||[]).join(','))
        {
            this.log_backfillfull(backfillfull_osds, backfillfull_pools);
        }
        // 非空时发布受限池列表，空列表用 undefined 让序列化结果省略旧字段。
        new_pg_config.backfillfull_pools = backfillfull_pools.length ? backfillfull_pools : undefined;
        // 在整批操作上补齐主身份和布局版本检查，再一次性尝试发布。
        if (!await this.save_pg_config(new_pg_config, etcd_request))
        {
            // 条件未通过时让外层等监听推进，重新收集可能变化的历史。
            return false;
        }
        // 元数据事务已成功，后续数据迁移和 PG 状态收敛仍由 OSD 完成。
        return true;
    }

    // 为已有布局事务或单独的主节点、回填限制更新统一补上条件写入。
    async save_pg_config(new_pg_config, etcd_request = { compare: [], success: [] })
    {
        // 保留调用方已有的池和历史比较，再追加所有布局写入共用的约束。
        etcd_request.compare.push(
            // 主键必须仍由本实例租约持有，失去主身份后旧计算不能覆盖新主的布局。
            { key: b64(this.config.etcd_prefix+'/mon/master'), target: 'LEASE', lease: ''+this.etcd_lease_id },
            // 当前配置的修改版本必须小于下一监听版本，避免覆盖尚未观察的更新。
            { key: b64(this.config.etcd_prefix+'/pg/config'), target: 'MOD', mod_revision: ''+this.etcd_watch_revision, result: 'LESS' },
        );
        // 将完整新布局追加到成功分支，与调用方准备的历史和统计同时生效。
        etcd_request.success.push(
            { requestPut: { key: b64(this.config.etcd_prefix+'/pg/config'), value: b64(JSON.stringify(new_pg_config)) } },
        );
        // 旧配置路径仍在使用时，新旧读取方需要看到同一份布局。
        if (this.old_pg_config)
        {
            // 将兼容键放进同一事务，任一比较失败时两条路径都不更新。
            etcd_request.success.push({ requestPut: { key: b64(this.config.etcd_prefix+'/config/pgs'), value: b64(JSON.stringify(new_pg_config)) } });
        }
        // 以常规毫秒超时提交一次，通信异常直接传给调用方。
        const txn_res = await this.etcd.etcd_call('/kv/txn', etcd_request, this.config.etcd_mon_timeout, 0);
        // 返回比较是否通过，本地镜像仍由监听事件更新。
        return txn_res.succeeded;
    }

    // Schedule next recheck at least at <unixtime>
    // 汇集各 OSD 的报告过期时间，只为最早的检查点保留一次唤醒。
    schedule_next_recheck_at(unixtime)
    {
        // 停止后不再为旧镜像中的 OSD 设定过期检查。
        if (this.stopped)
        {
            return;
        }
        // 参数是 Unix 秒时间戳，新期限更早或尚无期限时才替换原值。
        this.next_recheck_at = !this.next_recheck_at || this.next_recheck_at > unixtime
            ? unixtime : this.next_recheck_at;
        // 将本机毫秒时钟换成秒，与 OSD 报告时间使用同一单位。
        const now = Date.now()/1000;
        // 已有定时器时先撤销，再按选出的最早期限统一安排。
        if (this.next_recheck_timer)
        {
            // 清掉旧唤醒，避免两个过期回调重复提交重查。
            clearTimeout(this.next_recheck_timer);
            this.next_recheck_timer = null;
        }
        // 期限已过或删除统计传入零时，直接进入近期变更队列。
        if (this.next_recheck_at < now)
        {
            // 消费已经到期的时间点，让后续报告可以登记新期限。
            this.next_recheck_at = 0;
            // 过期只触发重查，是否移出放置树由实时状态和 noout 等条件决定。
            this.schedule_recheck();
        }
        else
        {
            // 尚未到期时等待剩余时间，期间更早的报告期限可以替换此定时器。
            this.next_recheck_timer = setTimeout(() =>
            {
                // 到点后同时释放计时器和已消费的最早期限。
                this.next_recheck_timer = null;
                this.next_recheck_at = 0;
                // 与同时到达的配置变化合并，再按最新镜像重建放置树。
                this.schedule_recheck();
            // 将两个 Unix 秒时间戳之差换成定时器需要的毫秒数。
            }, (this.next_recheck_at-now)*1000);
        }
    }

    // Schedule a recheck to run after a small timeout (1s)
    // This is required for multiple change events to trigger at most 1 recheck in 1s
    // 把连续的拓扑、配置和主节点均衡请求合并成一次延迟重查。
    schedule_recheck()
    {
        // 停止后忽略迟到的事件和在途任务发出的补查请求。
        if (this.stopped)
        {
            return;
        }
        // 已有等待中的重查就保留原来的唤醒时刻，不反复延长窗口。
        if (!this.recheck_timer)
        {
            // 第一条变化开启毫秒级合并窗口，到点再读取最新状态。
            this.recheck_timer = setTimeout(() =>
            {
                // 先清掉排队标记，使执行期间的新事件可以安排下一轮。
                this.recheck_timer = null;
                // 异步重查失败交给实例重建，普通版本冲突由重查内部处理。
                this.recheck_pgs().catch(this.die);
            }, this.config.mon_change_timeout || 1000);
        }
    }

    // 汇总集群、池和 inode 统计，并按容量估算更新回填受限池。
    async update_total_stats()
    {
        // 收集本轮统计的写入和过期记录删除操作，稍后一起提交。
        const txn = [];
        // 按对象状态汇总数量和字节数，同时估算目标布局下的 OSD 容量压力。
        const { object_counts, object_bytes, backfillfull_pools, backfillfull_osds } = sum_object_counts(this.state, this.config);
        // 从当前累计采样和前次记录计算操作差分，并更新各 OSD 的采样基准。
        let stats = sum_op_stats(this.state.osd, this.prev_stats);
        // 使用刚算出的差分汇总 inode，同时更新池占用并标记仍有来源的池。
        let { inode_stats, seen_pools } = sum_inode_stats(this.state, this.prev_stats);
        // 将各状态对象数量并入集群操作统计。
        stats.object_counts = object_counts;
        // 同时保留按对象大小折算的字节总量。
        stats.object_bytes = object_bytes;
        // 将集群计数中的大整数转换成可以写入 JSON 的表示。
        stats = serialize_bigints(stats);
        // 逐 inode 的空间和操作计数也需要在序列化前转换。
        inode_stats = serialize_bigints(inode_stats);
        // 每轮先加入全局汇总键，供集群统计读取方获取本次结果。
        txn.push({ requestPut: { key: b64(this.config.etcd_prefix+'/stats'), value: b64(JSON.stringify(stats)) } });
        // 按池分组发布统计，避免不同池中的相同 inode 编号相互覆盖。
        for (const pool_id in inode_stats)
        {
            // 每个本轮有结果的 inode 对应一条独立的汇总键。
            for (const inode_num in inode_stats[pool_id])
            {
                // 将该 inode 的新统计加入本轮批量写入。
                txn.push({ requestPut: {
                    key: b64(this.config.etcd_prefix+'/inode/stats/'+pool_id+'/'+inode_num),
                    value: b64(JSON.stringify(inode_stats[pool_id][inode_num])),
                } });
            }
        }
        // 反向遍历镜像中的旧统计，找出本轮结果不再包含的记录。
        for (const pool_id in this.state.inode.stats)
        {
            // 按旧池号和 inode 号逐条核对，整池消失时也能清理。
            for (const inode_num in this.state.inode.stats[pool_id])
            {
                // 新结果缺少整个池或单个 inode 时，旧汇总不应继续对外可见。
                if (!inode_stats[pool_id] || !inode_stats[pool_id][inode_num])
                {
                    // 只删除对应的 inode 汇总键，不影响原始 OSD 采样。
                    txn.push({ requestDeleteRange: {
                        key: b64(this.config.etcd_prefix+'/inode/stats/'+pool_id+'/'+inode_num),
                    } });
                }
            }
        }
        // 布局重算也会更新池容量字段，组装统计事务时先避开在途重算。
        if (!this.recheck_pgs_active)
        {
            // PG recheck also modifies /pool/stats, so don't touch it here if it's active
            // 逐池比较现有统计与本轮配置、空间上报所覆盖的池集合。
            for (const pool_id in this.state.pool.stats)
            {
                // 配置和空间采样都未再出现该池时，清理残留汇总。
                if (!seen_pools[pool_id])
                {
                    // 把后端池统计键的删除加入同一批事务。
                    txn.push({ requestDeleteRange: {
                        key: b64(this.config.etcd_prefix+'/pool/stats/'+pool_id),
                    } });
                    // 提交前先移除本地旧记录，后端写入结果仍须等待事务返回。
                    delete this.state.pool.stats[pool_id];
                }
                else
                {
                    // 复制池统计顶层字段，保留布局优化器计算的容量信息。
                    const pool_stats = { ...this.state.pool.stats[pool_id] };
                    // 将副本中的大整数转换为可序列化的值。
                    serialize_bigints(pool_stats);
                    // 将本轮空间占用连同已有池统计字段一起写回。
                    txn.push({ requestPut: {
                        key: b64(this.config.etcd_prefix+'/pool/stats/'+pool_id),
                        value: b64(JSON.stringify(pool_stats)),
                    } });
                }
            }
        }
        // 当前流程已加入全局汇总，操作列表非空时统一提交统计。
        if (txn.length)
        {
            // 等待统计事务返回后再考虑修改 PG 配置中的回填限制。
            await this.etcd.etcd_call('/kv/txn', { success: txn }, this.config.etcd_mon_timeout, 0);
        }
        // 等待期间可能启动布局重算，重新确认空闲且受限池列表确有变化。
        if (!this.recheck_pgs_active &&
            backfillfull_pools.join(',') != ((this.state.pg.config||{}).backfillfull_pools||[]).join(','))
        {
            this.log_backfillfull(backfillfull_osds, backfillfull_pools);
            // 从当前布局复制配置，解除全部限制时省略受限池字段。
            const new_pg_config = { ...this.state.pg.config, backfillfull_pools: backfillfull_pools.length ? backfillfull_pools : undefined };
            // 另行条件写入回填限制，此处等待请求结束但未单独重试比较失败。
            await this.save_pg_config(new_pg_config);
        }
    }

    log_backfillfull(osds, pools)
    {
        for (const osd in osds)
        {
            const bf = osds[osd];
            console.log('OSD '+osd+' may fill up during rebalance: capacity '+(bf.cap/1024n/1024n)+
                ' MB, target user data '+(bf.clean/1024n/1024n)+' MB');
        }
        console.log(
            (pools.length ? 'Pool(s) '+pools.join(', ') : 'No pools')+
            ' are backfillfull now, applying rebalance configuration'
        );
    }

    // 将密集的统计事件合并，确保同一实例一次只执行一轮汇总。
    schedule_update_stats()
    {
        // 已停止或已有定时任务时不重复排队。
        if (this.stopped || this.stats_timer)
        {
            return;
        }
        // 按统计专用的毫秒间隔延后采样，让多条上报共用一轮计算。
        this.stats_timer = setTimeout(() =>
        {
            // 先释放等待槽位，稍后若发现上一轮未结束还能重新排队。
            this.stats_timer = null;
            // 前次汇总可能仍在等待后端写入，此时不能并行更新差分基准。
            if (this.updating_total_stats)
            {
                // 保留一次后续汇总机会，本次唤醒不再启动新计算。
                this.schedule_update_stats();
                return;
            }
            // 在调用汇总前标记任务在途，覆盖计算和异步写回两个阶段。
            this.updating_total_stats = true;
            try
            {
                // 统计异常只记录错误，成功或拒绝都通过 finally 结束本轮占用。
                this.update_total_stats().catch(console.error).finally(() =>
                {
                    // 汇总 Promise 结束后，下一次唤醒可以使用新的采样基准。
                    this.updating_total_stats = false;
                });
            }
            // 若建立异步调用链时同步抛错，也要恢复可调度状态。
            catch (e)
            {
                console.error(e);
                // 解除本轮占用，避免后续统计一直被判定为运行中。
                this.updating_total_stats = false;
            }
        }, this.config.mon_stats_timeout);
    }

    // 统一解析快照和监听键值，更新本地镜像并触发依赖该键的配置或期限检查。
    parse_kv(kv)
    {
        // 缺少键的输入无法定位状态树节点，原样交回调用方。
        if (!kv || !kv.key)
        {
            return kv;
        }
        // 在浅副本上解码，让原始监听事件保留后端传来的编码内容。
        kv = { ...kv };
        // 解码完整键名，返回时仍保留集群前缀供事件分类。
        kv.key = de64(kv.key);
        // 没有编码值时先记为 null，后续按普通删除或保留空对象处理。
        kv.value = kv.value ? de64(kv.value) : null;
        // 去掉前缀及分隔符，得到与状态模板对应的相对路径。
        let key = kv.key.substr(this.config.etcd_prefix.length+1);
        // 只允许预定义的键路径进入状态树，其他键不创建本地节点。
        if (!etcd_allow.exec(key))
        {
            console.log('Bad key in etcd: '+kv.key+' = '+kv.value);
            // 返回已解码的键值供上层识别，本地镜像保持原状。
            return kv;
        }
        try
        {
            // 非空载荷按 JSON 解码，删除事件继续保留空值语义。
            kv.value = kv.value ? JSON.parse(kv.value) : null;
        }
        // 格式损坏的载荷不能覆盖上一次成功解析的状态。
        catch (e)
        {
            console.log('Bad value in etcd: '+kv.key+' = '+kv.value);
            // 将未能解析的值交回调用方，不执行下方配置更新和定时调度。
            return kv;
        }
        // 按斜杠拆分子树名、池号和 PG 等编号，最后一段作为叶键。
        let key_parts = key.split('/');
        // 从本代实例的状态根开始定位键值所在的父对象。
        let cur = this.state;
        // 逐级进入叶键之前的路径，缺少的中间节点由本次事件补齐。
        for (let i = 0; i < key_parts.length-1; i++)
        {
            // 将新建的空对象挂回树上，再用它承接下一层路径。
            cur = (cur[key_parts[i]] = cur[key_parts[i]] || {});
        }
        // 全局配置、池配置和布局等固定节点被清除后仍须可供后续代码访问。
        if (etcd_nonempty_keys[key])
        {
            // Do not clear these to null
            // 对这些固定键用空对象替代假值，保留状态树的基本形状。
            kv.value = kv.value || {};
        }
        // 写入前保留旧叶值，后续据此识别 OSD 增删和容量变化。
        const old = cur[key_parts[key_parts.length-1]];
        // 普通键的空值表示移除该记录，父级容器仍然保留。
        if (kv.value == null)
        {
            // 从镜像中删除叶键，使后续枚举不再看到已撤销的记录。
            delete cur[key_parts[key_parts.length-1]];
        }
        else
        {
            // 用完整新值替换叶节点，避免遗留上个版本已经删除的字段。
            cur[key_parts[key_parts.length-1]] = kv.value;
        }
        // 全局配置变化会影响后端参数以及所有已知 OSD 的失联宽限期。
        if (key === 'config/global')
        {
            // 从原始配置层重新合并，集群值覆盖文件值，命令行值最后覆盖。
            this.config = { ...this.fileConfig, ...this.state.config.global, ...this.cliConfig };
            // 对新合并结果重新应用默认值和单位转换。
            this.check_config();
            // 将更新后的连接配置交给当前后端适配器。
            this.etcd.parse_config(this.config);
            // 宽限期可能改变，逐个重新提交已知 OSD 的检查期限。
            for (const osd_num in this.state.osd.stats)
            {
                // Recheck PGs <osd_out_time> later
                // 由调度器比较各报告期限，只保留较早的唤醒时间。
                this.schedule_next_recheck_at(
                    // 报告时间和宽限期均为秒，缺失记录用零请求尽快检查。
                    !this.state.osd.stats[osd_num] ? 0 : this.state.osd.stats[osd_num].time+this.config.osd_out_time
                );
            }
        }
        // 池配置到达后先归一化放置参数，让摘要和优化器使用一致的输入。
        else if (key === 'config/pools')
        {
            // 逐池检查配置，保留每个池在状态树中的原对象。
            for (const pool_id in this.state.config.pools)
            {
                // Adjust pool configuration so PG distribution hash doesn't change on recheck()
                // 取得可原地调整的配置引用，避免后续求解时才改变摘要输入。
                const pool_cfg = this.state.config.pools[pool_id];
                // 开启校验告警并原地规范字段，此处不因返回 false 删除池配置。
                validate_pool_cfg(pool_id, pool_cfg, this.config.placement_levels, true);
            }
        }
        // OSD 统计既提供容量权重，也提供失联后保留在放置树中的时间依据。
        else if (key_parts[0] === 'osd' && key_parts[1] === 'stats')
        {
            // Recheck OSD tree on OSD addition/deletion
            // 路径第三段是上报统计的 OSD 编号。
            const osd_num = key_parts[2];
            // 记录从无到有、从有到无或容量改变时，放置树需要尽快重建。
            if ((!old) != (!kv.value) || old && kv.value && old.size != kv.value.size)
            {
                // 将成员或容量变化并入近期重查，不必等到失联期限。
                this.schedule_recheck();
            }
            // Recheck PGs <osd_out_time> after last OSD statistics report
            // 即便容量未变，也要提交最后一次报告对应的过期检查点。
            this.schedule_next_recheck_at(
                // 删除统计时传零，否则按报告的 Unix 秒时间加失联宽限期计算。
                !this.state.osd.stats[osd_num] ? 0 : this.state.osd.stats[osd_num].time+this.config.osd_out_time
            );
        }
        // 返回解码后的完整键和值，让监听入口继续按路径汇集本批变化。
        return kv;
    }

    // 将启动、续租、监听或布局维护的致命错误转交本代清理和重建流程。
    _die(err)
    {
        // Stop this instance of Monitor so we can restart
        console.error(err instanceof Error ? err : new Error(err || 'Cluster connection failed'));
        // 异步停止旧实例并记录清理错误，此处不等待撤租完成。
        this.on_stop().catch(console.error);
        // 立即通知启动器，由它判断失败的实例是否仍是当前一代。
        this.on_die();
    }
}

// 为稳定序列化后的放置输入生成摘要，供布局重查和冲突重试比较。
function sha1hex(str)
{
    // 每次比较独立计算一份 SHA-1 摘要，避免混入前一轮的输入。
    const hash = crypto.createHash('sha1');
    // 输入包含放置树、层级和池配置的稳定字符串。
    hash.update(str);
    // 返回可直接存入 PG 配置并按字符串比较的十六进制摘要。
    return hash.digest('hex');
}

// 向进程入口导出监视器类，由静态启动方法管理各代实例。
module.exports = Mon;
