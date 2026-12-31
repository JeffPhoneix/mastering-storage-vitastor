// AntiEtcd persistence filter for Vitastor
// (c) Vitaliy Filippov, 2024
// License: Mozilla Public License 2.0 or Vitastor Network Public License 1.1

// 为当前集群构造逐键持久化过滤器，区分长期配置和可重新上报的运行数据。
function vitastor_persist_filter(cfg)
{
    // 捕获适配器指定的集群键前缀，未指定时使用默认的 /vitastor。
    const prefix = cfg.vitastor_prefix || '/vitastor';
    // 每次接收完整键名和原值，返回待保留的值或用 undefined 表示跳过。
    return (key, value) =>
    {
        // 先提取 OSD 统计中的布局信息，避免被后面覆盖整个 osd 目录的规则略过。
        if (key.substr(0, prefix.length+'/osd/stats/'.length) == prefix+'/osd/stats/')
        {
            // 仅在原值为真时尝试解析 OSD 上报的统计内容。
            if (value)
            {
                // 将解析和摘要生成放在同一异常分支内，单个异常值可退回空对象文本。
                try
                {
                    // 还原 OSD 上报的 JSON 对象，按字段挑选需要保留的信息。
                    value = JSON.parse(value);
                    // 重新序列化四项摘要，各字段的假值转为 undefined 后会从 JSON 中省略。
                    value = JSON.stringify({
                        // 位图每位覆盖的字节数用于核对 OSD 与存储池的布局是否兼容。
                        bitmap_granularity: value.bitmap_granularity || undefined,
                        // 保留以字节为单位的数据块大小，供池布局筛选使用。
                        data_block_size: value.data_block_size || undefined,
                        // 主机名用于在放置树中确定 OSD 所属的主机节点。
                        host: value.host || undefined,
                        // 保留 all、small 或 none 提交模式，供监视器核对池的提交要求。
                        immediate_commit: value.immediate_commit || undefined,
                    });
                }
                // JSON 损坏或提取字段时抛错，均进入同一回退路径。
                catch (e)
                {
                    console.error('invalid JSON in '+key+' = '+value+': '+e);
                    // 用合法的空对象文本代替异常内容，仍为该键返回一个值。
                    value = '{}';
                }
            }
            // 原值为空时没有布局摘要可供保留。
            else
            {
                // 以跳过标记区分无值输入和前面解析失败产生的空对象。
                value = undefined;
            }
            // 将摘要、空对象文本或跳过标记交给 AntiEtcd，实际写盘由调用方负责。
            return value;
        }
        // 排除其余 OSD 运行记录，以及镜像、新旧 PG 和存储池统计目录。
        else if (key.substr(0, prefix.length+'/osd/'.length) == prefix+'/osd/' ||
            key.substr(0, prefix.length+'/inode/stats/'.length) == prefix+'/inode/stats/' ||
            key.substr(0, prefix.length+'/pg/stats/'.length) == prefix+'/pg/stats/' || // old name
            key.substr(0, prefix.length+'/pgstats/'.length) == prefix+'/pgstats/' ||
            key.substr(0, prefix.length+'/pool/stats/'.length) == prefix+'/pool/stats/' ||
            // 全局统计只匹配这个完整键，其他同名开头的键不受此项影响。
            key == prefix+'/stats')
        {
            // 这些运行数据无需保留原值，向持久化层返回跳过标记。
            return undefined;
        }
        // 配置、索引、PG 历史等未命中过滤规则的键原值透传。
        return value;
    };
}

// 适配器用此工厂创建绑定本集群前缀的持久化回调。
module.exports = vitastor_persist_filter;
