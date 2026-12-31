// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

// 内嵌节点同时提供键值请求、订阅和 Raft 角色通知。
const AntiEtcd = require('antietcd');

// 启用权限控制时，由 Vitastor 的过滤器按调用者角色检查键访问。
const vitastor_auth_filter = require('./vitastor_auth_filter.js');
// 本地保存状态前按键筛掉可重新采集的动态数据。
const vitastor_persist_filter = require('./vitastor_persist_filter.js');
// 两种适配器共用键编码、租约选主和本机地址枚举规则。
const { b64, elect_master, local_ips } = require('./utils.js');

// 将监视器的选主、状态读取和增量订阅接到进程内的 AntiEtcd 节点。
class AntiEtcdAdapter
{
    // 在创建监视器实例前，从合并后的启动配置判断本机是否需要承载节点。
    static async start_antietcd(config)
    {
        // 保持未赋值时，调用方会改用外部 etcd 适配器。
        let antietcd;
        // 只有显式启用内嵌服务才从成员列表寻找本机身份。
        if (config.use_antietcd)
        {
            // 同一份成员列表既用于定位本机，也用于构造节点间的地址映射。
            let cluster = config.etcd_address;
            // 数组保留原有分项，字符串按一个或多个逗号分隔。
            if (!(cluster instanceof Array))
                // 没有配置地址时留下空列表，后续不会选出本机节点。
                cluster = cluster ? (''+(cluster||'')).split(/,+/) : [];
            // 以规范化地址为对象键去重，避免同一地址因 API 路径不同被重复选中。
            cluster = Object.keys(cluster.reduce((a, url) =>
            {
                // 统一小写并去掉路径，未写协议的成员按 HTTP 访问。
                a[url.toLowerCase().replace(/^(https?:\/\/)?(.*?)(\/.*)?$/, (m, m1, m2) => (m1||'http://')+m2)] = true;
                // 把已识别的成员集合交给下一轮累积。
                return a;
            }, {}));
            // 指定监听端口后，只接受该端口上的本机成员。
            const cfg_port = config.antietcd_port;
            // 枚举全部接口地址，包括回环和 IPv6，供成员地址直接查表。
            const is_local = local_ips(true).reduce((a, c) => { a[c] = true; return a; }, {});
            // IPv4 和 IPv6 的通配监听地址也视为本机地址。
            is_local['0.0.0.0'] = true;
            is_local['::'] = true;
            // 地址表还将空主机名标为本地。
            is_local[''] = true;
            // split :, 3 -> <schema>:<//ip>:<port>
            // 候选项保留成员下标，选定后可找回带协议的原地址。
            const selected = [];
            // 扫完整个成员表再决定是否启动，以便发现多个本地匹配。
            for (let i = 0; i < cluster.length; i++)
            {
                // 分别提取方括号内的 IPv6 地址或普通主机字段，以及可选的数字端口。
                const m = /^(https?:\/\/)?(?:\[(.*)\]|([^\[\:]+))(?::(\d+))?$/.exec(cluster[i]);
                // 无法拆出主机和端口的项不参与本机筛选。
                if (!m)
                    continue;
                // 取不带方括号的地址文本，与接口枚举结果直接比较。
                const ip = m[3] || m[2];
                // 未指定端口时按 etcd 默认客户端端口 2379 匹配和监听。
                const port = m[4] || 2379;
                // 地址必须属于本机，配置了端口时还要与成员端口相等。
                if (is_local[ip] && (!cfg_port || port == cfg_port))
                    // 同时记下监听参数和集群成员位置，供唯一性检查后使用。
                    selected.push({ idx: i, ip, port });
            }
            // 多个本机成员使节点身份无法唯一确定，不能任选一个启动。
            if (selected.length > 1)
            {
                console.error('More than 1 etcd_address matches local IPs, please specify port');
                // 以失败状态结束进程，要求启动配置进一步限定端口。
                process.exit(1);
            }
            // 唯一命中的成员决定本进程承载的节点。
            else if (selected.length == 1)
            {
                // 与 Mon.check_config 使用相同的默认前缀和斜杠整理规则。
                const etcd_prefix = (config.etcd_prefix || '/vitastor')
                    // 合并重复分隔符，避免过滤器按另一条键路径匹配。
                    .replace(/\/\/+/g, '/')
                    // 普通前缀保留开头的斜杠并去掉末尾斜杠，便于追加子键。
                    .replace(/^\/?(.*[^\/])\/?$/, '/$1');
                // 先构造自管数据的节点配置，再按代理和权限模式调整。
                const antietcd_config = {
                    // 以匹配到的接口地址作为初始监听地址。
                    ip: selected[0].ip,
                    // 监听端口沿用筛选本机成员时确定的值。
                    port: selected[0].port,
                    // 内嵌服务向连接方出示的证书及配套私钥。
                    cert: config.antietcd_cert,
                    key: config.antietcd_key,
                    // 将客户端证书的信任来源交给内嵌服务。
                    ca: config.client_ca,
                    // 显式文件优先，否则在数据目录下按端口区分各节点的压缩状态文件。
                    data: config.antietcd_data_file || ((config.antietcd_data_dir || '/var/lib/vitastor') + '/mon_'+selected[0].port+'.json.gz'),
                    // 为当前前缀生成持久化过滤器，精简 OSD 属性并跳过多类运行统计。
                    persist_filter: vitastor_persist_filter({ vitastor_prefix: etcd_prefix }),
                    // 将 Vitastor 键空间的根路径传给节点内的业务过滤逻辑。
                    vitastor_prefix: etcd_prefix,
                    // 去掉协议后的成员地址必须与下方映射中的本机键一致。
                    node_id: cluster[selected[0].idx].replace(/^(https?:\/\/)/, ''), // same as in <cluster> below
                    // 单成员默认不建集群，多成员则把每个节点标识映射到带协议的地址。
                    cluster: (cluster.length == 1 ? null : cluster.reduce((a, c) => { a[c.replace(/^(https?:\/\/)/, '')] = c; return a; }, {})),
                    // 默认用监视器的键前缀作为集群标识配置。
                    cluster_key: etcd_prefix,
                    // 向内嵌节点启用允许读取旧状态的选项。
                    stale_read: 1,
                    log_level: 1,
                    logs: { cluster: true },
                };
                // 代理模式把请求交给上游 etcd，需改用上游连接配置。
                if (config.etcd_proxy)
                {
                    // Monitor may use the builtin etcd_proxy mode
                    // 未提供可用的 urls 配置值时无法确定代理目标。
                    if (!config.etcd_proxy.urls)
                    {
                        console.error('etcd_proxy.urls are empty');
                        // 缺少代理目标时直接退出，避免按本地数据模式继续启动。
                        process.exit(1);
                    }
                    // 把代理配置中的上游地址列表交给 AntiEtcd。
                    antietcd_config.etcd_proxy = config.etcd_proxy.urls;
                    // 连接上游时使用代理自己的客户端证书及私钥。
                    antietcd_config.etcd_cert = config.etcd_proxy.cert;
                    antietcd_config.etcd_key = config.etcd_proxy.key;
                    // 上游服务端证书由代理配置中的 CA 校验。
                    antietcd_config.etcd_ca = config.etcd_proxy.ca;
                    // 撤掉默认本地数据文件，避免沿用自管数据的存储设置。
                    delete antietcd_config.data;
                    // 上游负责保存数据，移除本地持久化过滤器。
                    delete antietcd_config.persist_filter;
                    // 移除默认成员表，使代理无需按本地 Raft 成员身份运行。
                    delete antietcd_config.cluster;
                    // 同时撤掉与默认成员表配套的集群标识。
                    delete antietcd_config.cluster_key;
                }
                // 启用权限管理时，将客户端身份验证和键访问检查一起交给节点。
                if (config.use_perms)
                {
                    // 要求连接方提供客户端证书以识别身份。
                    antietcd_config.client_cert_auth = true;
                    // 用 Vitastor 的权限规则区分各角色可读写的键。
                    antietcd_config.auth_filter = vitastor_auth_filter;
                    // 客户端 CA 用于验证接入节点的证书。
                    antietcd_config.ca = config.client_ca;
                    // OSD、监视器和管理员各自的 CA 供权限过滤器判断角色。
                    antietcd_config.osd_ca = config.osd_ca;
                    antietcd_config.mon_ca = config.mon_ca;
                    antietcd_config.admin_ca = config.admin_ca;
                }
                // 最后遍历启动配置，补充适配器没有显式设置的节点选项。
                for (const key in config)
                {
                    // 仅转交使用 antietcd_ 命名空间的配置项。
                    if (key.substr(0, 9) === 'antietcd_')
                    {
                        // 去掉九个字符的前缀，得到 AntiEtcd 接收的字段名。
                        const noprefix = key.substr(9);
                        // 已有字段只允许覆盖 ip 和 cluster_key，代理分支删除的字段也可重新补入。
                        if (!(noprefix in antietcd_config) || noprefix == 'ip' || noprefix == 'cluster_key')
                        {
                            // 保留调用方给出的值及类型，直接写入最终节点配置。
                            antietcd_config[noprefix] = config[key];
                        }
                    }
                }
                console.log('Starting Antietcd node '+antietcd_config.node_id);
                // 用经过模式切换和选项合并的配置创建进程内节点。
                antietcd = new AntiEtcd(antietcd_config);
                // 等节点启动完成后再交给监视器，启动异常直接传回 run_forever。
                await antietcd.start();
            }
            // 未命中本机成员时不创建节点，监视器仍可连接外部服务。
            else
            {
                console.log('Antietcd is enabled, but etcd_address does not contain local IPs, proceeding without it');
            }
        }
        // run_forever 按返回值选择适配器，并在重建 Mon 时复用已启动的节点。
        return antietcd;
    }

    // 每个 Mon 实例单独管理自己的订阅句柄和等待主角色的回调。
    constructor(mon, antietcd)
    {
        // 当前监视器持有租约、状态树和下一次订阅的起始修订号。
        this.mon = mon;
        // 内嵌节点由 run_forever 持有，停止本适配器时无需关闭整个节点。
        this.antietcd = antietcd;
        // 尚未成为 Raft 主节点时，become_master 把等待完成函数排在这里。
        this.on_leader = [];
        // 保存同一个监听函数引用，停止监视器时才能从共享节点解除订阅。
        this.on_change = (st) =>
        {
            // 只有进入 leader 状态才允许等待中的主键登记继续执行。
            if (st.state === 'leader')
            {
                // 遍历本次角色转换前积累的全部等待者。
                for (const cb of this.on_leader)
                {
                    // 完成等待角色的 Promise，后续仍需写入绑定租约的主键。
                    cb();
                }
                // 本批等待者已被唤醒，后续选举只需通知新加入的等待者。
                this.on_leader = [];
            }
        };
        // 在执行选主流程前就监听节点角色变化。
        this.antietcd.on('raftchange', this.on_change);
    }

    // 保留 Mon 的统一配置入口，运行时全局配置更新不会在这里重建内嵌节点。
    parse_config(/*config*/)
    {
    }

    // 监视器停止时撤下本实例的角色监听，并发起取消键空间订阅。
    stop_watcher()
    {
        // 共享节点还会被新实例使用，先移除旧实例的角色回调。
        this.antietcd.off('raftchange', this.on_change);
        // 暂存旧句柄，以便先清除本地记录再提交取消请求。
        const watch_id = this.watch_id;
        // 尚未取得有效句柄时没有可提交的取消操作。
        if (watch_id)
        {
            // 后续重复停止不再使用同一订阅句柄。
            this.watch_id = null;
            // 停止路径不等待取消完成，失败只记录，也不会撤回已排队的消息回调。
            this.antietcd.cancel_watch(watch_id).catch(console.error);
        }
    }

    // 从监视器保存的下一修订号订阅整棵 Vitastor 状态树。
    async start_watcher()
    {
        // 同一适配器已有订阅时，先处理旧句柄再申请新订阅。
        if (this.watch_id)
        {
            // 此处等待取消成功，取消失败会中断重建并向调用方抛错。
            await this.antietcd.cancel_watch(this.watch_id);
            // 旧订阅取消完成后才清掉原句柄。
            this.watch_id = null;
        }
        // 等内嵌节点返回订阅句柄，消息则由随请求注册的回调独立接收。
        const watch_id = await this.antietcd.create_watch({
            // 将前缀后的斜杠一并编码，限定到该前缀下的子键。
            key: b64(this.mon.config.etcd_prefix+'/'),
            // 字符 0 紧随斜杠，用它构造与快照查询相同的排他上界。
            range_end: b64(this.mon.config.etcd_prefix+'0'),
            // 将 BigInt 游标转成十进制字符串，首次从快照修订号加一开始。
            start_revision: ''+this.mon.etcd_watch_revision,
            // 请求使用非零订阅编号，便于 Mon 识别带事件的追赶批次。
            watch_id: 1,
            // 请求无键变更时也能收到用于推进修订号的进度通知。
            progress_notify: true,
        // 内嵌节点交付消息时保留结果对象，交由监视器统一解释。
        }, (message) =>
        {
            // 将状态更新排到后续事件循环，避免在节点通知栈内直接进入监视器。
            setImmediate(() => this.mon.on_message(message.result));
        });
        console.log('Successfully subscribed to antietcd revision '+this.antietcd.etctree.mod_revision);
        // 保存实际返回的句柄，供下次重建或停止时取消。
        this.watch_id = watch_id;
    }

    // 按代理、单机或 Raft 集群模式确定何时可以登记主监视器。
    async become_master()
    {
        // 无本地集群且代理到共享 etcd 时，多个监视器仍需竞争同一主键。
        if (!this.antietcd.cluster && this.antietcd.cfg.etcd_proxy)
        {
            // etcd_proxy mode: there is no Antietcd cluster and no raft leader to follow,
            // but several monitors share the same etcd, so the master is elected through
            // etcd in the same way as in etcd_adapter.js
            // 通过内嵌 API 执行创建修订号为零的比较事务，主键被占用就等待再争用。
            await elect_master(this.mon, (...args) => this.etcd_call(...args));
            // 选主事务已登记租约，跳过下方无条件写主键的路径。
            return;
        }
        // 非代理单机没有 Raft 角色需要等待，可直接进入主键登记。
        if (!this.antietcd.cluster)
        {
            console.log('Running in non-clustered mode');
        }
        // 集群模式由本机 Raft 角色决定是否需要等待。
        else
        {
            console.log('Waiting to become master');
            // 已经是 leader 时直接继续，其他角色等待后续选举通知。
            if (this.antietcd.cluster.raft.state !== 'leader')
            {
                // 把 Promise 的完成函数交给 raftchange 监听器，收到 leader 事件后恢复执行。
                await new Promise(ok => this.on_leader.push(ok));
            }
        }
        // 将本监视器的运行信息与字符串形式的租约编号一起发布。
        const state = { ...this.mon.get_mon_state(), id: ''+this.mon.etcd_lease_id };
        // 单机或已获主角色的节点直接提交写事务，这里没有额外的主键存在性比较。
        await this.etcd_call('/kv/txn', {
            // 主键和值按接口要求编码，并把键的生命周期绑定到当前监视器租约。
            success: [ { requestPut: { key: b64(this.mon.config.etcd_prefix+'/mon/master'), value: b64(JSON.stringify(state)), lease: ''+this.mon.etcd_lease_id } } ],
        // 次数传零会折算为一次请求，失败交给监视器启动链处理。
        }, this.mon.config.etcd_start_timeout, 0);
        if (this.antietcd.cluster)
        {
            console.log('Became master');
        }
    }

    // 将监视器的 etcd 路径转换为内嵌 API 调用，并按尝试次数处理失败。
    async etcd_call(path, body, timeout, retries)
    {
        // 计数包含首次调用，供循环判断本次请求还剩多少次机会。
        let retry = 0;
        // 非负且不足一次的预算仍执行一次，负数保留持续重试语义。
        if (retries >= 0 && retries < 1)
        {
            retries = 1;
        }
        // 记录上次调用开始的毫秒时间戳，初值使首次请求无需等待。
        let prev = 0;
        // 负数预算持续尝试，其余预算用尽后由循环外统一报错。
        while (retries < 0 || retry < retries)
        {
            // 每轮开始即占用一次机会，接口返回错误和抛出异常都计入。
            retry++;
            // 在进入本轮等待前检查实例状态，停止错误不进入下方重试捕获。
            if (this.mon.stopped)
            {
                // 旧监视器不能再开始下一轮内嵌请求。
                throw new Error('Monitor instance is stopped');
            }
            try
            {
                // timeout 在这里限制两次尝试的起点间隔，不会中止在途 API。
                if (Date.now()-prev < timeout)
                {
                    // 上轮调用耗掉的时间已计入间隔，只等剩余毫秒数。
                    await new Promise(ok => setTimeout(ok, timeout-(Date.now()-prev)));
                }
                // 从实际发起调用的时刻算起，供失败后的下一轮限速。
                prev = Date.now();
                // 去掉首尾斜杠并把内部斜杠改为下划线，以监视器身份调用如 kv_txn 的接口。
                const res = await this.antietcd.api(path.replace(/^\/+/, '').replace(/\/+$/, '').replace(/\/+/g, '_'), body, { user_type: 'mon' });
                // 内嵌接口在响应中报告错误时，本轮不向上游交付结果。
                if (res.error)
                {
                    console.error('Failed to query antietcd '+path+' (retry '+retry+'/'+retries+'): '+res.error);
                }
                // 无接口错误即可交回响应，事务条件是否成立由业务调用者检查。
                else
                {
                    // 保留响应中的修订号、租约和事务结果等原始字段。
                    return res;
                }
            }
            // API 抛出的异常与错误响应一样消耗本轮机会，仍有预算时继续尝试。
            catch (e)
            {
                console.error('Failed to query antietcd '+path+' (retry '+retry+'/'+retries+'): '+e.stack);
            }
        }
        // 所有尝试均未交付有效结果，拒绝当前请求并交由上游决定是否重建实例。
        throw new Error('Failed to query antietcd ('+retries+' retries)');
    }
}

// Mon.run_forever 先调用类上的启动入口，再为每个监视器创建适配器。
module.exports = AntiEtcdAdapter;
