// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

// 用同一 OSD 的前后两次累计读数计算窗口速率和平均延迟。
function derive_osd_stats(st, prev, prev_diff)
{
    // 复用该 OSD 上次的派生结果，首次采样先备好四类空表。
    const diff = prev_diff || { op_stats: {}, subop_stats: {}, recovery_stats: {}, inode_stats: {} };
    // 两次采样都要有时间，且本次时间必须晚于上次，才能计算新的速率。
    if (!st || !st.time || !prev || !prev.time || prev.time >= st.time)
    {
        // 没有可用窗口时沿用旧结果，首次采样暂不贡献操作统计。
        return diff;
    }
    // 将上报的秒时间换算成毫秒差，后续用整数除法计算各项速率。
    const timediff = BigInt(st.time*1000 - prev.time*1000);
    // iops are in 1/1000 op/s until sum_op_stats() and sum_inode_stats() add them up
    // 按普通操作名分别求差，避免读写等不同请求共用计数基线。
    for (const op in st.op_stats||{})
    {
        // 新出现的操作找不到前次记录时，各累计量从零起算。
        const pr = prev && prev.op_stats && prev.op_stats[op];
        // 取本次累计读数，下面只选取重新计算速率所需的字段。
        let c = st.op_stats[op];
        // 将累计字节、耗时微秒和操作次数统一成大整数，缺失字段按零计。
        c = { bytes: BigInt(c.bytes||0), usec: BigInt(c.usec||0), count: BigInt(c.count||0) };
        // 扣除上次已统计的字节，得到本窗口传输量。
        const b = c.bytes - BigInt(pr && pr.bytes||0);
        // 本窗口新增的累计耗时用于计算每次操作的平均微秒数。
        const us = c.usec - BigInt(pr && pr.usec||0);
        // 次数增量同时决定是否有新操作以及平均延迟的分母。
        const n = c.count - BigInt(pr && pr.count||0);
        // 保留当前累计值，次数未增加或回退时把字节速率、操作速率和延迟都置零。
        diff.op_stats[op] = { ...c, bps: n > 0 ? b*1000n/timediff : 0n, iops: n > 0 ? n*1000000n/timediff : 0n, lat: n > 0 ? us/n : 0n };
    }
    // 子操作只按次数和耗时统计，无需从普通操作中分摊字节数。
    for (const op in st.subop_stats||{})
    {
        // 以同名子操作的上一份报告为基线，首次出现时按零起算。
        const pr = prev && prev.subop_stats && prev.subop_stats[op];
        // 读取该子操作当前的累计统计。
        let c = st.subop_stats[op];
        // 只保留累计微秒和次数，忽略 OSD 已经计算的瞬时指标。
        c = { usec: BigInt(c.usec||0), count: BigInt(c.count||0) };
        // 计算采样期间所有新增子操作合计耗费的微秒数。
        const us = c.usec - BigInt(pr && pr.usec||0);
        // 用同一窗口内的子操作次数增量判断计数是否前进。
        const n = c.count - BigInt(pr && pr.count||0);
        // 有新增子操作才计算千分之一精度的 IOPS 和每次操作的平均微秒数。
        diff.subop_stats[op] = { ...c, iops: n > 0 ? n*1000000n/timediff : 0n, lat: n > 0 ? us/n : 0n };
    }
    // 分开统计降级恢复与错放迁移，保留各自的传输量和操作次数。
    for (const op in st.recovery_stats||{})
    {
        // 只与同一种恢复工作的上次累计值比较。
        const pr = prev && prev.recovery_stats && prev.recovery_stats[op];
        // 取本轮报告中该类恢复工作的计数。
        let c = st.recovery_stats[op];
        // 恢复汇总只使用累计字节和次数，不带入上报的延迟值。
        c = { bytes: BigInt(c.bytes||0), count: BigInt(c.count||0) };
        // 用新增字节量计算恢复带宽，前次没有该类别时从零扣起。
        const b = c.bytes - BigInt(pr && pr.bytes||0);
        // 检查窗口内恢复次数是否增加，避免把计数回退当成恢复进度。
        const n = c.count - BigInt(pr && pr.count||0);
        // 次数增加时换算每秒字节数和千分之一精度的 IOPS，否则两项归零。
        diff.recovery_stats[op] = { ...c, bps: n > 0 ? b*1000n/timediff : 0n, iops: n > 0 ? n*1000000n/timediff : 0n };
    }
    // 有效采样时重建 inode 派生表，清掉本次报告中已经消失的 inode。
    diff.inode_stats = {};
    // inode 编号只在池内定位，先按池拆分该 OSD 的操作报告。
    for (const pool_id in st.inode_stats||{})
    {
        // 为当前池建立独立的 inode 速率表。
        diff.inode_stats[pool_id] = {};
        // 逐个计算该池在本 OSD 上报告的 inode。
        for (const inode_num in st.inode_stats[pool_id])
        {
            // 直接把当前 inode 的派生指标挂到返回表，供跨 OSD 汇总。
            const inode_diff = diff.inode_stats[pool_id][inode_num] = {};
            // 读、写和删除各有独立的累计计数与延迟分母。
            for (const op of [ 'read', 'write', 'delete' ])
            {
                // 上报格式为每个 inode 提供这三类操作的当前读数。
                const c = st.inode_stats[pool_id][inode_num][op];
                // 前次报告可能尚无此池或 inode，沿相同层级查找可用基线。
                const pr = prev && prev.inode_stats && prev.inode_stats[pool_id] &&
                    prev.inode_stats[pool_id][inode_num] && prev.inode_stats[pool_id][inode_num][op];
                // 新出现的操作按累计次数起算，非正差值不产生窗口指标。
                const n = BigInt(c.count||0) - BigInt(pr && pr.count||0);
                // 这里只缓存窗口指标，累计值由汇总阶段直接从 inode 报告读取。
                inode_diff[op] = {
                    // 将窗口新增字节按毫秒间隔折算成每秒字节数。
                    bps: n > 0 ? (BigInt(c.bytes||0) - BigInt(pr && pr.bytes||0))*1000n/timediff : 0n,
                    // 操作速率先放大一千倍，保留低频操作对跨 OSD 汇总的贡献。
                    iops: n > 0 ? n*1000000n/timediff : 0n,
                    // 以新增次数平摊新增耗时，得到每次操作的平均微秒数。
                    lat: n > 0 ? (BigInt(c.usec||0) - BigInt(pr && pr.usec||0))/n : 0n,
                };
            }
        }
    }
    // 把该 OSD 的四类派生数据交回监控进程缓存。
    return diff;
}

// sum_op_stats(this.state.osd, this.prev_stats)
// 先推进每个 OSD 的采样基线，再合并有在线状态的 OSD 的操作统计。
function sum_op_stats(all_osd, prev_stats)
{
    // 按已有统计报告更新样本，此阶段不依据在线状态过滤。
    for (const osd in all_osd.stats)
    {
        // 将独立上报的 inode 计数并入该 OSD 的采样快照，共用其采样时间。
        const cur = { ...all_osd.stats[osd], inode_stats: all_osd.inodestats[osd]||{} };
        // 在覆盖前次样本前求差，同时保留无新时间窗口时可复用的结果。
        prev_stats.osd_diff[osd] = derive_osd_stats(
            cur, prev_stats.osd_stats[osd], prev_stats.osd_diff[osd]
        );
        // 即使本轮未算出新速率，也用当前快照作为下次比较的基线。
        prev_stats.osd_stats[osd] = cur;
    }
    // 集群操作表预留两种恢复类别，inode 指标交由 sum_inode_stats 单独汇总。
    const sum_diff = { op_stats: {}, subop_stats: {}, recovery_stats: { degraded: {}, misplaced: {} } };
    // Sum derived values instead of deriving summed
    // 从状态表选取参与本次集群合计的 OSD，避免离线节点的旧报告继续贡献速率。
    for (const osd in all_osd.state)
    {
        // 取该 OSD 最近一次可用的派生表，可能沿用上个采样窗口。
        const derived = prev_stats.osd_diff[osd];
        // 状态为空或尚未建立派生表时，没有可纳入本轮合计的数据。
        if (!all_osd.state[osd] || !derived)
        {
            continue;
        }
        // 只遍历集群操作表定义的普通操作、子操作和恢复三类。
        for (const type in sum_diff)
        {
            // 按操作名对齐不同 OSD 的指标，缺少整个类别时自然跳过。
            for (const op in derived[type]||{})
            {
                // 同一操作的累计值、速率和延迟采用不同的合并规则。
                for (const k in derived[type][op])
                {
                    // 首次遇到该操作时创建汇总项，后续 OSD 继续累加。
                    sum_diff[type][op] = sum_diff[type][op] || {};
                    // 平均延迟需要根据各 OSD 的操作速率加权。
                    if (k == 'lat')
                        // 先累计延迟与未取整 IOPS 的乘积，等全部 OSD 加完再除以总权重。
                        sum_diff[type][op].lat = (sum_diff[type][op].lat || 0n) + derived[type][op].lat*derived[type][op].iops;
                    // 其余字段包括累计次数、微秒、字节和两类速率，均可直接相加。
                    else
                        sum_diff[type][op][k] = (sum_diff[type][op][k] || 0n) + derived[type][op][k];
                }
            }
        }
    }
    // Calculate average (weighted by iops) op latency across all OSDs
    // 所有 OSD 的权重已齐备，逐类完成延迟和速率的单位换算。
    for (const type in sum_diff)
    {
        // 每种操作都用自己的总 IOPS 计算平均延迟。
        for (const op in sum_diff[type])
        {
            // 加权和为零或该类别没有延迟字段时无需做除法。
            if (sum_diff[type][op].lat)
            {
                // 使用尚未取整的总速率还原按操作量加权的平均微秒数。
                sum_diff[type][op].lat /= sum_diff[type][op].iops;
            }
            // 保留没有速率字段的空恢复项，零速率也无需换算。
            if (sum_diff[type][op].iops)
            {
                // 汇总后再向上取整到整次每秒，避免逐个 OSD 取整放大总量。
                sum_diff[type][op].iops = (sum_diff[type][op].iops + 999n) / 1000n;
            }
        }
    }
    // 返回集群操作指标，调用者还会补入对象数量和逻辑字节数。
    return sum_diff;
}

// sum_object_counts(this.state, this.config)
// 汇总各 PG 的对象分布，并按当前或候选放置方案预测哪些池会遇到回填容量限制。
function sum_object_counts(state, global_config)
{
    // 分别累计对象总数、干净、错放、降级和不完整对象数，不把各状态相加推算总数。
    const object_counts = { object: 0n, clean: 0n, misplaced: 0n, degraded: 0n, incomplete: 0n };
    // 同一批分类还要按各池对象大小换算逻辑字节数。
    const object_bytes = { object: 0n, clean: 0n, misplaced: 0n, degraded: 0n, incomplete: 0n };
    // 直接引用新格式的统计树，下面合并旧数据时也会更新这棵树。
    let pgstats = state.pgstats;
    // 仍有旧版 PG 统计时，用它补齐新路径尚未上报的条目。
    if (state.pg.stats)
    {
        // Merge with old stats for seamless transition to new stats
        // 按池合并两套以 PG 编号为键的统计表。
        for (const pool_id in state.pg.stats)
        {
            // 后展开的新表覆盖同编号旧记录，避免同一 PG 被统计两次。
            pgstats[pool_id] = { ...(state.pg.stats[pool_id] || {}), ...(pgstats[pool_id] || {}) };
        }
    }
    // 记录每个目标 OSD 承接了哪些池，超限时据此找出受影响的池。
    const pool_per_osd = {};
    // 按 OSD 累计放置完成后应存放的块数，容量判断还要包括尚未迁入的数据。
    const clean_per_osd = {};
    // 同一池的 PG 共用对象大小，不同池可能采用不同块大小和编码方案。
    for (const pool_id in pgstats)
    {
        // 零表示尚未找到可用的块大小，随后需要从配置补齐。
        let object_size = 0;
        // 此处查找池级写集合，只有 PG 级 write_osd_set 的报告会跳过这轮查找。
        for (const osd_num of pgstats[pool_id].write_osd_set||[])
        {
            // 排除空槽和无统计的 OSD，并要求报告中存在这里读取的 block_size。
            if (osd_num && state.osd.stats[osd_num] && state.osd.stats[osd_num].block_size)
            {
                // 以第一个可用 OSD 的块字节数作为本池的计算基数。
                object_size = state.osd.stats[osd_num].block_size;
                // 同一池只选一个块大小，找到后结束搜索。
                break;
            }
        }
        // 统计可能仍含已无配置的池，此时后续字段读取落到各自的缺省值。
        const pool_cfg = (state.config.pools[pool_id]||{});
        // 写集合未提供可用块大小时转向配置。
        if (!object_size)
        {
            // 池级块大小优先，其次取全局配置，两者都没有时采用 128 KiB。
            object_size = pool_cfg.block_size || global_config.block_size || 131072;
        }
        // 复制池的一个逻辑对象只计一个块，其他方案按数据分块数换算。
        if (pool_cfg.scheme !== 'replicated')
        {
            // 从 PG 总槽位中减去校验块，缺失的两个计数字段分别按零计算。
            object_size *= ((pool_cfg.pg_size||0) - (pool_cfg.parity_chunks||0));
        }
        // 转成大整数后再乘对象数，统一各池逻辑字节的累计类型。
        object_size = BigInt(object_size);
        // 在本池内逐个读取 PG 的对象计数。
        for (const pg_num in pgstats[pool_id])
        {
            // 同一份 PG 报告同时提供状态分类和目标负载估算所需的总数。
            const st = pgstats[pool_id][pg_num];
            // 统计条目为空时既不累加对象，也不推算放置负载。
            if (st)
            {
                // 只提取汇总表列出的五类计数，不额外计入损坏或墓碑字段。
                for (const k in object_counts)
                {
                    // 通过分类名定位对应的计数字段，缺失或数值为零时无需累加。
                    if (st[k+'_count'])
                    {
                        // 对象个数直接跨 PG、跨池累加。
                        object_counts[k] += BigInt(st[k+'_count']);
                        // 先按本池对象大小换算字节，再并入集群同类总量。
                        object_bytes[k] += BigInt(st[k+'_count']) * object_size;
                    }
                }
                // 用 PG 全部对象估算最终放置量，尚未干净的对象也需要目标空间。
                if (st.object_count)
                {
                    // 遍历配置中的目标槽位，缺少该 PG 的目标集合时只保留前面的对象汇总。
                    for (const pg_osd of (((state.pg.config.items||{})[pool_id]||{})[pg_num]||{}).osd_set||[])
                    {
                        // 同一 OSD 可能承接多个池的多个 PG，只在首次出现时清零。
                        if (!(pg_osd in clean_per_osd))
                        {
                            // 目标负载按物理数据块计数，稍后再与该 OSD 的整块容量比较。
                            clean_per_osd[pg_osd] = 0n;
                        }
                        // 每个目标槽位为每个对象承担一个块，累加时使用对象总数而非 clean_count。
                        clean_per_osd[pg_osd] += BigInt(st.object_count);
                        // 为目标 OSD 保留跨 PG 共享的池编号集合。
                        pool_per_osd[pg_osd] = pool_per_osd[pg_osd]||{};
                        // 同一池即使有多个 PG 落在此处，也只需登记一次。
                        pool_per_osd[pg_osd][pool_id] = true;
                    }
                }
            }
        }
    }
    // If clean_per_osd[osd] is larger than osd capacity then it will fill up during rebalance
    // 用池编号作键收集受限池，避免多个超限 OSD 重复标记同一池。
    let backfillfull_pools = {};
    // 单独保留超限 OSD 的总容量和目标字节量，供监控进程说明判定依据。
    let backfillfull_osds = {};
    // 合并所有池的目标负载后，逐个检查承担放置任务的 OSD。
    for (const osd in clean_per_osd)
    {
        // 取目标 OSD 上报的总字节数和物理数据块大小。
        const st = state.osd.stats[osd];
        // 缺少容量或块大小时无法换算整块上限，本轮跳过该 OSD。
        if (!st || !st.size || !st.data_block_size)
        {
            continue;
        }
        // 用总容量而非剩余空间计算可容纳的完整数据块数。
        let cap = BigInt(st.size)/BigInt(st.data_block_size);
        // 比例为假值时按 99% 计算，放大到百万分比后用整数除法舍去不足一块的余量。
        cap = cap * BigInt((global_config.osd_backfillfull_ratio||0.99)*1000000) / 1000000n;
        // 目标块数严格超过折算上限才限制回填，恰好达到上限仍可通过。
        if (cap < clean_per_osd[osd])
        {
            // 明细以字节记录原始总容量和预计占用量，便于与缩放后的块数阈值区分。
            backfillfull_osds[osd] = { cap: BigInt(st.size), clean: clean_per_osd[osd]*BigInt(st.data_block_size) };
            // 容量由该 OSD 上的目标 PG 共享，逐一标记所有已登记的池。
            for (const pool_id in pool_per_osd[osd])
            {
                // 该池随后会随 PG 配置传给 OSD，影响恢复和迁移任务的选择。
                backfillfull_pools[pool_id] = true;
            }
        }
    }
    // 按字符串顺序固定去重后的池编号列表，供调用者与已有配置逐项比较。
    backfillfull_pools = Object.keys(backfillfull_pools).sort();
    // 统计更新使用对象汇总，放置和统计两条路径都使用回填限制名单及其依据。
    return { object_counts, object_bytes, backfillfull_pools, backfillfull_osds };
}

// sum_inode_stats(this.state, this.prev_stats)
// 合并各 OSD 的 inode 空间与操作统计，同时刷新池的原始占用并标记本轮仍出现的池。
function sum_inode_stats(state, prev_stats)
{
    // 本轮按池编号和池内 inode 编号重建汇总表。
    const inode_stats = {};
    // 每次创建独立计数对象，允许空间、累计操作或窗口指标先到其中任一项。
    const inode_stub = () => ({
        // 原始占用以字节累加，包含各 OSD 实际报告的存储开销。
        raw_used: 0n,
        // 读操作分别保留累计次数、微秒、字节，以及窗口吞吐、操作速率和延迟。
        read: { count: 0n, usec: 0n, bytes: 0n, bps: 0n, iops: 0n, lat: 0n },
        // 写操作独立累计，计算平均延迟时只使用写入速率作为权重。
        write: { count: 0n, usec: 0n, bytes: 0n, bps: 0n, iops: 0n, lat: 0n },
        // 删除也单独统计，避免其操作次数影响读写延迟。
        delete: { count: 0n, usec: 0n, bytes: 0n, bps: 0n, iops: 0n, lat: 0n },
    });
    // 配置或空间报告中出现过的池都需要保留池统计，并且只初始化一次用量。
    const seen_pools = {};
    // 先纳入全部已配置池，使没有空间报告的空池也能得到零用量。
    for (const pool_id in state.config.pools)
    {
        // 记住已初始化的池，后续多个 OSD 上报时不再清零。
        seen_pools[pool_id] = true;
        // 复用原有池统计，保留放置计算写入的其他容量字段。
        state.pool.stats[pool_id] = state.pool.stats[pool_id] || {};
        // 暂以大整数字节重算本轮用量，全部空间报告合并后再转成 TiB。
        state.pool.stats[pool_id].used_raw_tb = 0n;
    }
    // 空间占用取所有留存的 OSD 空间报告，离线状态不会在这里扣除已存数据。
    for (const osd_num in state.osd.space)
    {
        // 一个 OSD 可以同时存放多个池的数据，按池分别累计原始用量。
        for (const pool_id in state.osd.space[osd_num])
        {
            // 空间报告可能仍包含配置中已找不到的池，为它保留统计位置。
            state.pool.stats[pool_id] = state.pool.stats[pool_id] || {};
            // 只对本轮首次从空间报告发现的池重新初始化。
            if (!seen_pools[pool_id])
            {
                // 丢弃上一轮换算后的池用量，从零字节重新累加。
                state.pool.stats[pool_id].used_raw_tb = 0n;
                // 后续 OSD 的报告继续叠加，并让调用者保留该池的统计键。
                seen_pools[pool_id] = true;
            }
            // 把各 OSD 上相同池编号的 inode 汇入同一张表。
            inode_stats[pool_id] = inode_stats[pool_id] || {};
            // 逐个读取该 OSD 在这个池内按 inode 统计的空间。
            for (const inode_num in state.osd.space[osd_num][pool_id])
            {
                // 将本地占用字节转成大整数，空值不增加用量。
                const u = BigInt(state.osd.space[osd_num][pool_id][inode_num]||0);
                // 仅非空字符串键进入 inode 明细，枚举得到的字符串“0”也会通过。
                if (inode_num)
                {
                    // 首次见到该 inode 时补齐三类操作计数，后续 OSD 复用同一行。
                    inode_stats[pool_id][inode_num] = inode_stats[pool_id][inode_num] || inode_stub();
                    // 将分布在各 OSD 上的原始字节合计到该 inode。
                    inode_stats[pool_id][inode_num].raw_used += u;
                }
                // 池总量包含所有空间条目，即使某个键未进入 inode 明细。
                state.pool.stats[pool_id].used_raw_tb += u;
            }
        }
    }
    // 只换算本轮已从配置或空间报告初始化过的池。
    for (const pool_id in seen_pools)
    {
        // 取合并全部 OSD 后的原始字节总数。
        const used = state.pool.stats[pool_id].used_raw_tb;
        // 转成浮点数并除以 2 的 40 次方，按 TiB 写回 used_raw_tb。
        state.pool.stats[pool_id].used_raw_tb = Number(used)/1024/1024/1024/1024;
    }
    // 操作计数按 OSD 状态表筛选，采用与空间占用不同的参与范围。
    for (const osd_num in state.osd.state)
    {
        // 取该 OSD 单独上报的按池和 inode 分组的累计操作表。
        const ist = state.osd.inodestats[osd_num];
        // 没有 inode 操作报告或在线状态为空时，不累加该 OSD 的历史计数。
        if (!ist || !state.osd.state[osd_num])
        {
            continue;
        }
        // 遍历本 OSD 报告过操作的池，包括没有空间明细的池。
        for (const pool_id in ist)
        {
            // 沿用空间汇总阶段的池表，只有操作数据时才新建。
            inode_stats[pool_id] = inode_stats[pool_id] || {};
            // 将同一 inode 分散在不同 OSD 上的操作记录对齐。
            for (const inode_num in ist[pool_id])
            {
                // 允许尚无占用的 inode 通过操作报告建立统计项。
                inode_stats[pool_id][inode_num] = inode_stats[pool_id][inode_num] || inode_stub();
                // 按读、写、删除分别求累计量，窗口速率留到下一轮遍历合并。
                for (const op of [ 'read', 'write', 'delete' ])
                {
                    // 把该 OSD 上报的累计操作次数计入 inode 总次数。
                    inode_stats[pool_id][inode_num][op].count += BigInt(ist[pool_id][inode_num][op].count||0);
                    // 汇入累计耗时微秒，保留与窗口平均延迟不同的时间口径。
                    inode_stats[pool_id][inode_num][op].usec += BigInt(ist[pool_id][inode_num][op].usec||0);
                    // 累加操作处理的字节量，与实际占用 raw_used 分开记录。
                    inode_stats[pool_id][inode_num][op].bytes += BigInt(ist[pool_id][inode_num][op].bytes||0);
                }
            }
        }
    }
    // 再按在线状态合并各 OSD 独立采样得到的 inode 速率和延迟。
    for (const osd in state.osd.state)
    {
        // 读取本轮 sum_op_stats 已经刷新或沿用的 OSD 派生结果。
        const osd_diff = prev_stats.osd_diff[osd];
        // 尚无派生样本或状态已清空的 OSD 不贡献窗口指标。
        if (!osd_diff || !state.osd.state[osd])
        {
            continue;
        }
        // 按池查找派生记录在本轮空间或累计操作汇总中的归属。
        for (const pool_id in osd_diff.inode_stats)
        {
            // 本轮没有该池的汇总表时，跳过缓存中的旧速率，避免单靠旧样本重建池。
            if (!inode_stats[pool_id])
            {
                continue;
            }
            // 在已纳入的池内，逐个合并该 OSD 缓存的 inode 指标。
            for (const inode_num in prev_stats.osd_diff[osd].inode_stats[pool_id])
            {
                // 即使本轮尚无该 inode 的累计值，也为可用的窗口速率留出位置。
                inode_stats[pool_id][inode_num] = inode_stats[pool_id][inode_num] || inode_stub();
                // 每种操作分别累计吞吐、速率和延迟权重。
                for (const op of [ 'read', 'write', 'delete' ])
                {
                    // 取单个 OSD 的窗口指标，正常采样会为三种操作分别生成数值。
                    const op_diff = prev_stats.osd_diff[osd].inode_stats[pool_id][inode_num][op] || {};
                    // 后面的累加直接更新该 inode 对应操作的集群汇总项。
                    const op_st = inode_stats[pool_id][inode_num][op];
                    // 各 OSD 的每秒字节数可直接相加。
                    op_st.bps += op_diff.bps;
                    // 暂保留千分之一精度的总 IOPS，供延迟加权和最终取整使用。
                    op_st.iops += op_diff.iops;
                    // 用本 OSD 的操作速率加权其平均延迟，繁忙节点贡献更大的权重。
                    op_st.lat += op_diff.lat*op_diff.iops;
                }
            }
        }
    }
    // 所有来源合并完毕后，逐池完成速率换算并清理消失的 inode。
    for (const pool_id in inode_stats)
    {
        // 每个 inode 独立判断是否还有数据、近期操作或有效配置。
        for (const inode_num in inode_stats[pool_id])
        {
            // 只要仍有原始空间占用，即使配置已经删除也要保留统计。
            let nonzero = inode_stats[pool_id][inode_num].raw_used > 0;
            // 逐类完成指标换算，任一类仍有活动都能保留这个 inode。
            for (const op of [ 'read', 'write', 'delete' ])
            {
                // 取已经跨 OSD 累加的单类操作指标。
                const op_st = inode_stats[pool_id][inode_num][op];
                // 延迟加权和为零时维持零值，避免空窗口除以零。
                if (op_st.lat)
                    // 先除以未取整的总 IOPS，得到按操作速率加权的平均微秒数。
                    op_st.lat /= op_st.iops;
                // 再把千分之一精度的速率向上取整为每秒操作次数。
                op_st.iops = (op_st.iops + 999n) / 1000n;
                // 近期有正吞吐或正操作速率即可保留，历史累计次数本身不参与判断。
                if (op_st.bps > 0 || op_st.iops > 0)
                    // 记住已发现活动，后续空闲的操作类别不会清除此标记。
                    nonzero = true;
            }
            // 同时没有占用、近期活动和 inode 配置时，才从本轮结果剔除。
            if (!nonzero && (!state.config.inode[pool_id] || !state.config.inode[pool_id][inode_num]))
            {
                // Deleted inode (no data, no I/O, no config)
                // 让调用者通过新旧结果差集删除 etcd 中残留的 inode 统计键。
                delete inode_stats[pool_id][inode_num];
            }
        }
    }
    // 返回 inode 明细及应保留池统计的编号集合，池用量已写回共享状态。
    return { inode_stats, seen_pools };
}

// 递归生成可交给 JSON.stringify 的统计对象副本，将大整数保留为十进制文本。
function serialize_bigints(obj)
{
    // 每层先复制字段，后续替换不会改写原统计对象中的大整数。
    obj = { ...obj };
    // 逐字段检查当前层，普通数值和字符串保持原值。
    for (const k in obj)
    {
        // JSON 不能直接编码 BigInt，需要在提交统计事务前转换。
        if (typeof obj[k] == 'bigint')
        {
            // 直接转为十进制字符串，避免先转浮点数丢失大计数的低位。
            obj[k] = ''+obj[k];
        }
        // 池、inode 和操作分类等嵌套对象中也可能包含大整数。
        else if (typeof obj[k] == 'object')
        {
            // 用转换后的子对象替换副本中的引用，逐层完成序列化准备。
            obj[k] = serialize_bigints(obj[k]);
        }
    }
    // 调用者需要接收返回值才能使用转换后的字段。
    return obj;
}

// 向监控进程提供单节点采样、集群汇总、放置容量检查和统计编码入口。
module.exports = {
    derive_osd_stats,
    sum_op_stats,
    sum_object_counts,
    sum_inode_stats,
    serialize_bigints,
};
