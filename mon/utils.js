// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

// 从运行监视器的主机读取网卡地址，供成员通告和本机端点识别使用。
const os = require('os');

// 默认收集对外通告的非内部 IPv4 地址，适配器传入真值时收集全部地址。
function local_ips(all)
{
    // 每次查询独立汇集地址，保留系统枚举顺序和重复项。
    const ips = [];
    // 一次取得按网卡名分组的地址记录，后续在这份结果上筛选。
    const ifaces = os.networkInterfaces();
    // 遍历所有网卡，避免只通告第一块网卡的地址。
    for (const ifname in ifaces)
    {
        // 同一网卡可能配置多个地址，逐条判断地址族和内部标记。
        for (const iface of ifaces[ifname])
        {
            // all 为真时绕过两个筛选条件，本机端点匹配也能看到回环和 IPv6 地址。
            if (iface.family == 'IPv4' && !iface.internal || all)
            {
                // 通告和端点查询只消费地址字符串，无需携带网卡名或掩码。
                ips.push(iface.address);
            }
        }
    }
    // 没有地址符合条件时返回空列表，调用方仍可单独记录主机名。
    return ips;
}

// 将集群键路径或已序列化的值编码为 etcd 接口所需的 Base64 文本。
function b64(str)
{
    // 字符串先按 UTF-8 转成字节，再编码，保留非 ASCII 名称的原始字节。
    return Buffer.from(str).toString('base64');
}

// 快照和监听事件共用此入口，把接口返回的键值恢复成文本。
function de64(str)
{
    // 先还原 Base64 字节再按 UTF-8 解码，路径检查和 JSON 解析由 parse_kv 负责。
    return Buffer.from(str, 'base64').toString();
}

// Wait until the monitor becomes the master: create <etcd_prefix>/mon/master
// bound to the lease of the monitor if the key does not exist, otherwise retry.
// etcd_call is the etcd_call() of the adapter used to talk to etcd
// 已登记成员并启动续租后，监视器在这里等待取得主键，成功返回后才加载集群快照。
async function elect_master(mon, etcd_call)
{
    // 固定本轮选举使用的集群主键，比较和写入必须指向同一个编码后的键。
    const key = b64(mon.config.etcd_prefix+'/mon/master');
    // 在重试前取一次地址和主机名，把当前租约 ID 以字符串形式加入身份记录。
    const state = { ...mon.get_mon_state(), id: ''+mon.etcd_lease_id };
    console.log('Waiting to become master');
    // 每轮只发起一次竞争事务，已有主监视器时等待后再试，不限制竞争轮数。
    // eslint-disable-next-line no-constant-condition
    while (1)
    {
        // 等待适配器返回事务结果，调用异常直接上抛给监视器启动流程。
        const res = await etcd_call('/kv/txn', {
            // 创建修订号等于零表示主键不存在，避免覆盖仍持有主键的实例。
            compare: [ { target: 'CREATE', create_revision: 0, key: key } ],
            // 比较通过才在同一事务写入身份并绑定租约，租约失效后主键可随之清除。
            success: [ { requestPut: { key: key, value: b64(JSON.stringify(state)), lease: ''+mon.etcd_lease_id } } ],
        // 启动超时已换算为毫秒，末参零由两种适配器归一为本轮只尝试一次。
        }, mon.config.etcd_start_timeout, 0);
        // 收到响应还要检查比较是否通过，只有成功分支执行后才算取得主键。
        if (res.succeeded)
        {
            // 退出竞争循环后异步函数正常完成，解除 become_master 对启动流程的等待。
            break;
        }
        // 未取得主键时按启动超时毫秒数等待，定时器唤醒后重新比较主键是否空缺。
        await new Promise(ok => setTimeout(ok, mon.config.etcd_start_timeout));
    }
    console.log('Became master');
}

// 让监视器和两种元数据适配器共用地址筛选、键值编码及租约选主实现。
module.exports = {
    b64,
    de64,
    elect_master,
    local_ips,
};
