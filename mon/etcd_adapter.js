// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

// TLS 配置给出文件路径时，需要在建立连接前读取证书或私钥。
const fs = require('fs');
// 普通键值和租约请求按目标协议选择 HTTP 或 HTTPS。
const http = require('http');
const https = require('https');
// 状态增量通过独立的长连接接收，普通请求仍走 HTTP 接口。
const WebSocket = require('ws');
// 复用监视器的键编码、主键竞争和本机地址识别逻辑。
const { b64, elect_master, local_ips } = require('./utils.js');

// 请求发出前或回包后发现实例已停止时，向调用方报告同一种终止原因。
const MON_STOPPED = 'Monitor instance is stopped';

// 为监视器提供外部 etcd 的地址切换、租约选主、快照请求和增量订阅。
class EtcdAdapter
{
    // 每个监视器实例独立持有连接、心跳定时器和客户端连接选项。
    constructor(mon)
    {
        // 从所属 Mon 读取配置和修订号，并向它交付消息或致命错误。
        this.mon = mon;
        // 建连时保存 WebSocket，关闭或握手失败后恢复为空。
        this.ws = null;
        // 心跳检查用此标志判断上次探测后是否收到过消息。
        this.ws_alive = false;
        // 记录当前连接的周期探测任务，重连前必须撤销。
        this.ws_keepalive_timer = null;
        // 普通请求与订阅连接共用这组 TLS 选项。
        this.opts = {};
    }

    // 启动和全局配置变化时刷新候选地址，并更新本次提供的证书选项。
    parse_config(config)
    {
        // 优先采用地址列表，未提供时兼容 etcd_url 配置。
        this.parse_etcd_addresses(config.etcd_address||config.etcd_url);
        // 仅在本次配置给出客户端证书时更新已有选项。
        if (config.mon_etcd_client_cert || config.etcd_client_cert)
        {
            // 监视器专用证书优先于所有客户端共用的证书。
            this.opts.cert = config.mon_etcd_client_cert || config.etcd_client_cert;
            // 以五个短横线开头的内容直接当作 PEM，其余值按路径读取。
            if (this.opts.cert.substr(0, 5) != '-----')
                // 同步载入证书文本，文件读取失败会中断本次配置解析。
                this.opts.cert = fs.readFileSync(this.opts.cert, { encoding: 'utf-8' });
        }
        // 提供私钥时才替换连接选项中的旧值。
        if (config.mon_etcd_client_key || config.etcd_client_key)
        {
            // 与证书独立选择私钥，优先使用监视器专用配置。
            this.opts.key = config.mon_etcd_client_key || config.etcd_client_key;
            // 直接配置的 PEM 私钥无需再访问文件系统。
            if (this.opts.key.substr(0, 5) != '-----')
                // 将路径指向的私钥读成后续 TLS 连接可用的文本。
                this.opts.key = fs.readFileSync(this.opts.key, { encoding: 'utf-8' });
        }
        // 指定 etcd 的信任来源后，后续连接使用该 CA 配置。
        if (config.etcd_ca)
        {
            // 先保留配置原值，允许直接传入 CA 证书内容。
            this.opts.ca = config.etcd_ca;
            // 不带 PEM 起始标记时将 CA 配置解释为文件路径。
            if (this.opts.ca.substr(0, 5) != '-----')
                // 读取用于校验 etcd 服务端证书的 CA 文本。
                this.opts.ca = fs.readFileSync(this.opts.ca, { encoding: 'utf-8' });
        }
    }

    // 按本机优先的选址规则重建地址池，保留显式配置的 API 路径。
    parse_etcd_addresses(addrs)
    {
        // 收集包括回环在内的全部接口地址，供主机文本直接匹配。
        const is_local_ip = local_ips(true).reduce((a, c) => { a[c] = true; return a; }, {});
        // 本机地址按配置顺序保存，每轮优先尝试。
        this.etcd_local = [];
        // 未匹配本机地址的端点单独保存，每轮再随机排列。
        this.etcd_urls = [];
        // 配置重读后不再沿用上次选中的请求地址。
        this.selected_etcd_url = null;
        // 丢弃旧配置下未尝试的候选，下一次选址时重新填充。
        this.etcd_urls_to_try = [];
        // 数组按原分项遍历，其他输入先转换成逗号分隔的地址列表。
        if (!(addrs instanceof Array))
            // 未配置地址时生成空列表，交给下方启动检查。
            addrs = addrs ? (''+(addrs||'')).split(/,/) : [];
        // 没有任何候选项时，监视器无法读取初始配置和快照。
        if (!addrs.length)
        {
            console.error('Vitastor etcd address(es) not specified. Please set on the command line or in the config file');
            // 地址缺失属于启动配置错误，直接以失败状态退出。
            process.exit(1);
        }
        // 每个端点分别确定协议、API 根路径和本机优先级。
        for (let url of addrs)
        {
            // 未注明协议的地址默认使用明文 HTTP。
            let scheme = 'http';
            // 去掉两端空白并暂时剥离协议，保留小写协议名供重组地址。
            url = url.trim().replace(/^(https?):\/\//i, (m, m1) => { scheme = m1.toLowerCase(); return ''; });
            // 首个斜杠标出显式 API 路径的起点。
            const slash = url.indexOf('/');
            // 首个冒号用作主机与端口的分界位置。
            const colon = url.indexOf(':');
            // 优先截取冒号前的文本查表，未单独解析带冒号的 IPv6 主机。
            const is_local = is_local_ip[colon >= 0 ? url.substr(0, colon) : (slash >= 0 ? url.substr(0, slash) : url)];
            // 仅在地址没有路径时补上 /v3，后续请求会继续追加具体接口路径。
            url = scheme+'://'+(slash >= 0 ? url : url+'/v3');
            // 能直接匹配本机接口的端点进入优先队列。
            if (is_local)
                // 保留本机端点在原配置中的相对顺序。
                this.etcd_local.push(url);
            else
                // 其余端点留给本机候选之后的随机选取阶段。
                this.etcd_urls.push(url);
        }
    }

    // 普通请求和订阅共用当前端点，只有选择失效时才消费下一个候选。
    pick_next_etcd()
    {
        // 已有选择时继续复用，不因一次成功请求而轮换地址。
        if (this.selected_etcd_url)
            return this.selected_etcd_url;
        // 首次选址或上一轮候选耗尽时重新生成尝试顺序。
        if (!this.etcd_urls_to_try || !this.etcd_urls_to_try.length)
        {
            // 复制本机列表作为队首，后续出队不会改变配置池。
            this.etcd_urls_to_try = [ ...this.etcd_local ];
            // 远端列表也先复制，便于随机抽取后从本轮移除。
            const others = [ ...this.etcd_urls ];
            // 每轮取走一个剩余端点，直至全部排到本机候选之后。
            while (others.length)
            {
                // 随机下标取整后从副本删除一项，避免重复抽中同一项。
                const url = others.splice(0|(others.length*Math.random()), 1);
                // splice 返回数组，将其中的地址追加到待尝试队列。
                this.etcd_urls_to_try.push(url[0]);
            }
        }
        // 队首成为共享的当前地址，队列剩余部分留给故障切换。
        this.selected_etcd_url = this.etcd_urls_to_try.shift();
        // 返回带协议和 API 路径的根地址，调用方继续拼接具体接口。
        return this.selected_etcd_url;
    }

    // 停止当前订阅并撤销心跳，按故障地址判断是否需要重新选址。
    stop_watcher(cur_addr)
    {
        // 正常停机未传故障地址时，使用当前选中的端点。
        cur_addr = cur_addr || this.selected_etcd_url;
        // 只有仍持有套接字才需要发起关闭。
        if (this.ws)
        {
            console.log('Disconnected from etcd at '+this.ws_used_url);
            // 发起关闭握手，此处不等待对端确认。
            this.ws.close();
            // 立即撤掉本地连接引用，后续逻辑不能继续用它发送探测。
            this.ws = null;
        }
        // 建连阶段可能尚未安装周期任务，按定时器句柄判断。
        if (this.ws_keepalive_timer)
        {
            // 取消旧连接的周期检查，避免后续继续触发重连。
            clearInterval(this.ws_keepalive_timer);
            // 清空句柄以区分已停止与仍在探测的连接。
            this.ws_keepalive_timer = null;
        }
        // 请求路径可能已经切换地址，仅在仍指向此次端点时撤销共享选择。
        if (this.selected_etcd_url == cur_addr)
        {
            // 下次选址将从剩余候选中取出端点。
            this.selected_etcd_url = null;
        }
    }

    // 已建立的订阅发生错误或心跳失效时，沿用 Mon 保存的修订号重新连接。
    restart_watcher(cur_addr)
    {
        // 先清理当前连接及其心跳，再为新连接安装监听器。
        this.stop_watcher(cur_addr);
        // 在事件回调中异步重建订阅，未捕获的建连异常交给监视器重启逻辑。
        this.start_watcher(this.mon.config.etcd_mon_retries).catch(this.mon.die);
    }

    // 限次建立 WebSocket 并发出订阅请求，服务端创建确认由消息回调接收。
    async start_watcher(retries)
    {
        // 仅在握手失败后累加，成功时立即离开尝试循环。
        let retry = 0;
        // 订阅次数为空或小于一时统一尝试一次，负数在此也会被改写。
        if (!retries || retries < 1)
        {
            retries = 1;
        }
        // 本次建连按 WebSocket 根地址分别记录上次尝试的毫秒时间戳。
        const tried = {};
        // 在本次建连预算内逐个尝试端点，失败后才消耗下一次机会。
        while (retries < 0 || retry < retries)
        {
            // 先复用当前 etcd 选择，失效后再从候选队列取地址。
            const cur_addr = this.pick_next_etcd();
            // 替换协议开头的 http，使 HTTP 和 HTTPS 分别对应 ws 和 wss。
            const base = 'ws'+cur_addr.substr(4);
            // 以毫秒计算该地址距离上次建连尝试已经过去多久。
            let now = Date.now();
            // 同一地址过早再次出现时按启动超时间隔限速，首次尝试其他地址无需等待。
            if (tried[base] && now-tried[base] < this.mon.config.etcd_start_timeout)
            {
                // 只补足距离 etcd_start_timeout 还差的毫秒数。
                await new Promise(ok => setTimeout(ok, this.mon.config.etcd_start_timeout-(now-tried[base])));
                // 等待完成后重新取时间，避免下一轮沿用等待前的起点。
                now = Date.now();
            }
            // 记录此次尝试起点，供本轮候选耗尽后再次访问该地址时使用。
            tried[base] = now;
            // 等待期间可能已进入停机流程，此时不再创建套接字。
            if (this.mon.stopped)
            {
                return;
            }
            // 握手成功、连接错误和超时竞争完成同一个 Promise。
            const ok = await new Promise(ok =>
            {
                // 单次握手用 etcd_mon_timeout 毫秒限时，与同地址重试间隔分开。
                const timer_id = setTimeout(() =>
                {
                    // 到期时若仍持有套接字，先发起关闭再报告本轮失败。
                    if (this.ws)
                    {
                        console.log('Disconnected from etcd at '+this.ws_used_url);
                        // 中止等待中的连接，释放本次尝试占用的套接字。
                        this.ws.close();
                        // 超时后不能把这条连接当成成功建立的订阅通道。
                        this.ws = null;
                    }
                    // 以失败结果唤醒外层循环，由它决定是否换址再试。
                    ok(false);
                }, this.mon.config.etcd_mon_timeout);
                // 用与普通请求共用的 TLS 选项连接该端点的 /watch 接口。
                this.ws = new WebSocket(base+'/watch', this.opts);
                // 单独保存实际建连地址，便于共享选址变化后仍能辨认本连接。
                this.ws_used_url = cur_addr;
                // 握手期错误只结束当前尝试，重试次数由外层循环控制。
                const fail = () =>
                {
                    // 已收到失败通知，撤销此轮可能影响后续连接的超时任务。
                    clearTimeout(timer_id);
                    // 返回失败标志，让外层清除旧地址并累计失败次数。
                    ok(false);
                };
                // 在握手完成前使用临时错误处理器。
                this.ws.on('error', fail);
                // open 表明传输连接已可用，此时尚未发送订阅创建请求。
                this.ws.on('open', () =>
                {
                    // 解除握手期处理器，连接建立后的错误由重连逻辑接管。
                    this.ws.removeListener('error', fail);
                    // 握手已完成，有定时器时取消本轮超时关闭。
                    if (timer_id)
                        clearTimeout(timer_id);
                    // 通知外层可以安装心跳并发送订阅请求。
                    ok(true);
                });
            });
            // 首次握手成功就停止尝试，保留当前连接。
            if (ok)
                break;
            // 失败地址仍是共享选择时才清除，保留其他请求已经选出的新地址。
            if (this.selected_etcd_url == cur_addr)
                this.selected_etcd_url = null;
            // 清掉失败连接，循环结束时据此识别是否已耗尽尝试。
            this.ws = null;
            // 每次失败消耗一个建连名额。
            retry++;
        }
        // 离开尝试循环仍无连接时，当前实例无法继续跟踪集群变化。
        if (!this.ws)
        {
            // 通知 Mon 清理旧实例，并由 run_forever 决定是否启动替代实例。
            this.mon.die('Failed to open etcd watch websocket');
            // die 调用后显式返回，避免继续向空连接发送订阅请求。
            return;
        }
        // 握手期间也可能收到停机请求，安装心跳前再次检查。
        if (this.mon.stopped)
        {
            // 关闭刚建立的连接，停止实例不再登记新订阅。
            this.stop_watcher();
            return;
        }
        // 捕获此时的共享选择，供后续错误和心跳回调判断是否撤销选址。
        const cur_addr = this.selected_etcd_url;
        // 初始视为活跃，使第一次定时检查先发探测而非立即重连。
        this.ws_alive = true;
        // 周期性请求订阅进度，即使没有键变更也能检查消息通道。
        this.ws_keepalive_timer = setInterval(() =>
        {
            // 仍有连接且上个周期观察到活动时才发出下一次探测。
            if (this.ws_alive && this.ws)
            {
                // 先清除活跃标记，接下来收到的任意消息都会将它恢复。
                this.ws_alive = false;
                // 主动请求当前订阅进度，使空闲集群也有机会返回消息。
                this.ws.send(JSON.stringify({ progress_request: {} }));
            }
            // 上次探测后未收到消息，或当前连接已丢失。
            else
            {
                console.log('etcd websocket timed out, restarting it');
                // 清理失效通道，从监视器最近保存的修订号恢复订阅。
                this.restart_watcher(cur_addr);
            }
        // 配置按秒计，缺省取五秒，转换成定时器使用的毫秒数。
        }, (Number(this.mon.config.etcd_ws_keepalive_interval) || 5)*1000);
        // 握手后的连接错误直接触发重连，无需等到下一轮心跳检查。
        this.ws.on('error', () => this.restart_watcher(cur_addr));
        // 发出创建请求后继续安装接收回调，方法返回时可能仍未收到创建确认。
        this.ws.send(JSON.stringify({
            // 订阅范围与 Mon.load_cluster_state 读取的快照范围保持一致。
            create_request: {
                // 将带尾部斜杠的前缀编码为范围起点，限定到该目录下的键。
                key: b64(this.mon.config.etcd_prefix+'/'),
                // 以斜杠后的相邻字符 0 构造排他上界，覆盖整个子键空间。
                range_end: b64(this.mon.config.etcd_prefix+'0'),
                // 用十进制字符串发送下一修订号，首次接快照，重连时接上次消息进度。
                start_revision: ''+this.mon.etcd_watch_revision,
                // 非零编号使 Mon 能对补发事件批次使用末条事件的修改修订号。
                watch_id: 1,
                // 请求进度通知，让没有匹配事件的时段也能推进订阅游标。
                progress_notify: true,
            },
        }));
        // 分别接收创建确认、取消通知以及需要交给状态树的增量和进度消息。
        this.ws.on('message', (msg) =>
        {
            // 对停机后到达的消息只做清理，不再更新旧实例的状态树。
            if (this.mon.stopped)
            {
                // 撤销仍保留的连接和心跳，随后丢弃本帧。
                this.stop_watcher();
                return;
            }
            // 收到帧即视为通道活跃，后续 JSON 解析失败也不会撤销该标记。
            this.ws_alive = true;
            // 解析失败时保留未赋值状态，与缺少 result 的消息一起处理。
            let data;
            try
            {
                // 将网关发来的 JSON 帧还原为携带 result 的响应对象。
                data = JSON.parse(msg);
            }
            // 格式异常不立即重连，交给下方的未知消息分支。
            catch (e)
            {
            }
            // 缺少可识别的订阅结果时只记录原帧，不推进修订号。
            if (!data || !data.result)
            {
                console.error('Unknown message received from watch websocket: '+msg);
            }
            // 服务端主动取消订阅时交给实例恢复流程，不沿原游标直接重连。
            else if (data.result.canceled)
            {
                // etcd watch canceled
                // 返回压缩修订号说明所需历史可能已被清理，继续增量消费可能遗漏变化。
                if (data.result.compact_revision)
                {
                    // we may miss events if we proceed
                    // 交由 Mon 重建实例，从新快照重新确定订阅起点。
                    this.mon.die('Revisions before '+data.result.compact_revision+' were compacted by etcd, exiting');
                }
                // 压缩分支没有提前返回，因此也会执行这次通用取消通知。
                this.mon.die('Watch canceled by etcd, reason: '+data.result.cancel_reason+', exiting');
            }
            // 创建确认只说明订阅已登记，不能用其头部修订号跳过尚未补发的事件。
            else if (data.result.created)
            {
                // etcd watch created
                console.log('Successfully subscribed to etcd at '+this.selected_etcd_url+', revision '+data.result.header.revision);
            }
            // 其余有效结果包括事件批次和无事件的进度响应。
            else
            {
                // 由 Mon 更新下一修订号、应用键变化并安排统计或 PG 复查。
                this.mon.on_message(data.result);
            }
        });
    }

    // 已取得监视器租约后，通过共享 etcd 的主键事务争取主监视器身份。
    async become_master()
    {
        // 保留适配器调用上下文，等待主键不存在且绑定自身租约的写事务成功。
        await elect_master(this.mon, (...args) => this.etcd_call(...args));
    }

    // 在候选端点上执行键值或租约请求，区分传输失败和服务端业务错误。
    async etcd_call(path, body, timeout, retries)
    {
        // 尝试次数包含首次请求，供调用者限制一次操作的总请求量。
        let retry = 0;
        // 零表示仅执行一次，负数保留给启动读配置等持续尝试的操作。
        if (retries >= 0 && retries < 1)
        {
            retries = 1;
        }
        // 每次业务调用独立记录各端点最近一次发起请求的毫秒时间。
        const tried = {};
        // 负数预算不限制轮数，有限预算耗尽后向业务调用方抛错。
        while (retries < 0 || retry < retries)
        {
            // 发起本轮前先计数，失败后不会额外增加一次隐含重试。
            retry++;
            // 与订阅共用端点选择，前一次传输失败可能已使原地址失效。
            const base = this.pick_next_etcd();
            // 计算本端点两次请求起点之间的毫秒间隔。
            let now = Date.now();
            // 仅重复选到同一端点且距上轮不足 timeout 毫秒时需要等待。
            if (tried[base] && now-tried[base] < timeout)
            {
                // 扣除上次请求和切换端点已耗用的时间，补足剩余等待时间。
                await new Promise(ok => setTimeout(ok, timeout-(now-tried[base])));
                // 等待后按实际时刻重置本轮尝试起点。
                now = Date.now();
            }
            // 按根地址保存本轮时间，避免快速失败时连续冲击同一端点。
            tried[base] = now;
            // 重试等待期间若实例已停止，不再发送新的 HTTP 请求。
            if (this.mon.stopped)
            {
                // 直接结束业务调用，不把停机当成可换址的传输故障。
                throw new Error(MON_STOPPED);
            }
            // 在 API 根地址后追加操作路径，带上 JSON 请求体、毫秒超时和 TLS 配置。
            const res = await POST(base+path, body, timeout, this.opts);
            // 请求在途时实例也可能停止，回包后再次确认是否还能交付结果。
            if (this.mon.stopped)
            {
                // 丢弃旧实例的回包，此处无法撤销服务端可能已执行的操作。
                throw new Error(MON_STOPPED);
            }
            // POST 返回真值错误时按请求失败处理，包括网络、超时和响应解析错误。
            if (res.error)
            {
                // 仅撤销本次失败的地址，避免覆盖并发请求后来选中的其他端点。
                if (this.selected_etcd_url == base)
                    this.selected_etcd_url = null;
                console.error('Failed to query etcd '+path+' (retry '+retry+'/'+retries+'): '+res.error);
                // 仍有预算时重新选址并发送同一份业务请求。
                continue;
            }
            // 只有取得真值 JSON 结果才检查服务端错误或向上游返回。
            if (res.json)
            {
                // 网关成功返回 JSON 但 etcd 在其中报告错误时，不再切换端点重试。
                if (res.json.error)
                {
                    console.error(path+': etcd returned error: '+res.json.error);
                    // 提前结束尝试，由循环外统一抛出查询失败。
                    break;
                }
                // 原样交回业务响应，比较事务的 succeeded 为假仍是有效结果。
                return res.json;
            }
        }
        // 尝试耗尽或遇到服务端错误时拒绝本次调用，由上游决定恢复方式。
        throw new Error('Failed to query etcd ('+retries+' retries)');
    }
}

// 向一个确定的网关地址发送 JSON 请求，将异步传输和解析结果交回选址循环。
function POST(url, body, timeout, opts)
{
    // 多个事件都可能报告完成，Promise 只采用最先到达的结果。
    return new Promise(ok =>
    {
        // 先把 JSON 编成字节缓冲区，确保请求长度按实际发送字节计算。
        const body_text = Buffer.from(JSON.stringify(body));
        // 正超时启用毫秒定时器，收到响应分块时会刷新等待期限。
        let timer_id = timeout > 0 ? setTimeout(() =>
        {
            // 超时时若仍持有请求对象，主动终止本地传输。
            if (req)
                req.abort();
            // 清空请求引用，让随后才到达的响应头回调识别超时状态。
            req = null;
            // 向 etcd_call 报告超时，交由它判断是否还有重试机会。
            ok({ error: 'timeout' });
        }, timeout) : null;
        // 按规范化地址选择 HTTP 或 HTTPS，并以 POST 发送网关操作。
        let req = (url.substr(0, 5) == 'https' ? https : http).request(url, { method: 'POST', headers: {
            // 标明请求体是网关使用的 JSON 编码。
            'Content-Type': 'application/json',
            // 使用缓冲区字节数，避免非 ASCII 字符导致报文长度不符。
            'Content-Length': body_text.length,
        // 合入客户端连接选项，收到响应头后再注册响应流的接收逻辑。
        }, ...(opts||{}) }, (res) =>
        {
            // 定时器已中止请求时，忽略迟到的响应头。
            if (!req)
            {
                return;
            }
            // 逐块积累完整响应，等流结束后再解析 JSON。
            let res_body = '';
            // 按 UTF-8 解码响应流，跨分块的多字节字符由流解码器拼接。
            res.setEncoding('utf8');
            // 已收到响应头但读取正文失败时，将流错误交给外层重试判断。
            res.on('error', (error) => ok({ error }));
            // 每次收到正文分块都同时更新已收内容和等待期限。
            res.on('data', chunk =>
            {
                // 保持响应分块的到达顺序，避免把局部 JSON 当作完整结果。
                res_body += chunk;
                // 仅在启用了超时控制时刷新计时。
                if (timer_id)
                    // 从最新分块重新计算超时，持续接收数据的总耗时可以超过 timeout。
                    timer_id.refresh();
            });
            // 正文接收完成后才根据 HTTP 状态和 JSON 内容决定返回结果。
            res.on('end', () =>
            {
                // 已收完正文，撤销继续等待响应数据的定时器。
                clearTimeout(timer_id);
                // 只把 HTTP 200 的正文送入正常 JSON 解析路径。
                if (res.statusCode != 200)
                {
                    // 非 200 时把原始正文作为错误值，并附带状态码。
                    ok({ error: res_body, code: res.statusCode });
                    // 已按 HTTP 错误返回，不再尝试把正文解释成成功响应。
                    return;
                }
                try
                {
                // 完整正文必须能解析为 JSON，业务层才能读取事务或租约字段。
                    res_body = JSON.parse(res_body);
                // 返回解析结果和原响应对象，etcd_call 接着检查 JSON 内的错误字段。
                    ok({ response: res, json: res_body });
                }
                // HTTP 成功仍可能收到截断或格式错误的 JSON。
                catch (e)
                {
                    // 保留解析异常和原始正文，以请求失败的形式交给外层。
                    ok({ error: e, response: res, body: res_body });
                }
            });
        });
        // 请求侧的连接或发送错误也通过同一 Promise 返回。
        req.on('error', (error) => ok({ error }));
        // 若连接关闭先于其他完成信号则报告提前关闭，已有结果不会被覆盖。
        req.on('close', () => ok({ error: new Error('Connection closed prematurely') }));
        // 写入与 Content-Length 对应的 JSON 字节缓冲区。
        req.write(body_text);
        // 结束请求体发送，最终结果仍由响应、错误或超时回调决定。
        req.end();
    });
}

// 未启动本机 AntiEtcd 节点时，Mon.run_forever 使用此适配器访问集群状态。
module.exports = EtcdAdapter;
