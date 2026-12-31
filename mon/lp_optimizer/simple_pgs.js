// 简单布局分别对故障域和域内设备做确定性的哈希选择。
const { select_murmur3 } = require('./murmur3.js');

// 可用故障域不足时用 Z 保留缺失槽位。
const NO_OSD = 'Z';

// 为只要求同组设备分属不同故障域的旧布局路径提供组合器。
class SimpleCombinator
{
    // 保存当前池的两层拓扑和组合生成参数。
    constructor(flat_tree, pg_size, max_combinations, ordered)
    {
        // 外层键是故障域，内层键是设备编号，值是设备容量权重。
        this.osd_tree = flat_tree;
        // 每个候选 PG 需要保留的槽位数，包含可能缺失的位置。
        this.pg_size = pg_size;
        // 额外采样预算不包含逐设备覆盖阶段。
        this.max_combinations = max_combinations;
        // 真值允许追加采样按不同顺序选择相同的一组故障域。
        this.ordered = ordered;
    }

    // 生成以设备序列命名的候选变量表。
    random_combinations()
    {
        // 将故障域、组宽和采样方式一并交给两阶段生成器。
        return random_combinations(this.osd_tree, this.pg_size, this.max_combinations, this.ordered);
    }

    // 复核旧组合或轮换后的设备是否仍然存在并分属不同域。
    check_combinations(pgs)
    {
        // 按当前池的域成员关系过滤输入，保留合法组合的原始顺序。
        return check_combinations(this.osd_tree, pgs);
    }
}

// Convert multi-level osd_tree = { level: number|string, id?: string, size?: number, children?: osd_tree }[]
// levels = { string: number }
// to a two-level osd_tree suitable for all_combinations()
// 从多层树找到故障域边界，将每个域下的设备收进独立映射。
function flatten_tree(osd_tree, levels, failure_domain_level, osd_level, domains = {}, i = { i: 1 })
{
    // 将 OSD 层名换成可比较的层级值，递归传入的数值也可直接沿用。
    osd_level = levels[osd_level] || osd_level;
    // 同样解析故障域层级，以决定在哪一层停止划分子树。
    failure_domain_level = levels[failure_domain_level] || failure_domain_level;
    // 遍历同层各节点，各递归分支共享域表和递增编号。
    for (const node of osd_tree)
    {
        // 位于故障域之上的节点可能包含多个独立域，必须继续向下划分。
        if ((levels[node.level] || node.level) < failure_domain_level)
        {
            // 把子树找到的域直接追加到同一结果表，缺少孩子时不产生新域。
            flatten_tree(node.children||[], levels, failure_domain_level, osd_level, domains, i);
        }
        else
        {
            // 首次达到或越过域边界就分配唯一域名，整棵子树共用该域。
            domains['dom'+(i.i++)] = extract_osds([ node ], levels, osd_level);
        }
    }
    // 返回所有域及其设备权重，空域由采样阶段过滤。
    return domains;
}

// 在单个故障域内递归收集达到设备层级的节点。
function extract_osds(osd_tree, levels, osd_level, osds = {})
{
    // 同一域内的各个分支共同填充一张设备表。
    for (const node of osd_tree)
    {
        // 达到或越过设备层级时直接收录该节点，不再展开其孩子。
        if ((levels[node.level] || node.level) >= osd_level)
        {
            // 以设备编号为键保留输入拓扑中的加权容量。
            osds[node.id] = node.size;
        }
        else
        {
            // 未达到设备层级时只能从孩子收集，空子树不会贡献设备。
            extract_osds(node.children||[], levels, osd_level, osds);
        }
    }
    // 将域内设备表交给上层作为一个不可重复选择的故障域。
    return osds;
}

// ordered = don't treat (x,y) and (y,x) as equal
// 先覆盖所有可选设备，再按预算补充跨故障域的候选组合。
function random_combinations(osd_tree, pg_size, count, ordered)
{
    // 各域只取按字符串排序的设备编号，容量权重由优化器另行处理。
    const osds = Object.keys(osd_tree).reduce((a, c) => { a[c] = Object.keys(osd_tree[c]).sort(); return a; }, {});
    // 固定故障域遍历顺序，排除没有设备可选的域。
    const hosts = Object.keys(osd_tree).sort().filter(h => osds[h].length > 0);
    // 完整的设备顺序构成变量键，重复序列只保留一次。
    const r = {};
    // Generate random combinations including each OSD at least once
    // 依次让每个非空故障域提供首槽设备。
    for (let h = 0; h < hosts.length; h++)
    {
        // 域内每台设备都至少作为首项尝试一次，避免纯采样遗漏设备。
        for (let o = 0; o < osds[hosts[h]].length; o++)
        {
            // 固定首项，后续域和设备的哈希都以它为输入。
            const pg = [ osds[hosts[h]][o] ];
            // 为本组复制可选域，避免移除动作影响下一台首槽设备。
            const cur_hosts = [ ...hosts ];
            // 首项所属域已经占用，其他槽位不能再从该域取设备。
            cur_hosts.splice(h, 1);
            // 达到目标组宽或用完非空故障域时停止选择。
            for (let i = 1; i < pg_size && i < hosts.length; i++)
            {
                // 用首设备和剩余域名计算哈希，选出下一个域的相对下标。
                const next_host = select_murmur3(cur_hosts.length, i => pg[0]+':i:'+cur_hosts[i]);
                // 在选定域内再比较设备哈希，确定本槽位的成员。
                const next_osd = select_murmur3(osds[cur_hosts[next_host]].length, i => pg[0]+':i:'+osds[cur_hosts[next_host]][i]);
                // 按选择顺序追加设备，保留本轮指定的首项。
                pg.push(osds[cur_hosts[next_host]][next_osd]);
                // 移除刚刚使用的域，保证本组每个域最多贡献一个设备。
                cur_hosts.splice(next_host, 1);
            }
            // 非空域少于目标槽位时，剩余位置只能作为缺位保留。
            while (pg.length < pg_size)
            {
                // 追加一个缺位标记，不重复使用已经选过的域。
                pg.push(NO_OSD);
            }
            // 覆盖阶段按实际选择顺序生成键，不额外排序首项。
            r['pg_'+pg.join('_')] = pg;
        }
    }
    // Generate purely random combinations
    // 每次消耗一个采样名额，即使本轮生成的键已经存在。
    while (count > 0)
    {
        // 按槽位记录选中域在完整域列表中的原始下标。
        let host_idx = [];
        // 只修改本轮的候选下标数组，使域列表本身保持稳定。
        const cur_hosts = [ ...hosts.map((h, i) => i) ];
        // 实际能放入的设备数同时受 PG 宽度和非空域数限制。
        const max_hosts = pg_size < hosts.length ? pg_size : hosts.length;
        // 位置有区别时允许下一槽选择原始下标更小的剩余域。
        if (ordered)
        {
            // 每个可填位置都从全部尚未使用的域中取一个。
            for (let i = 0; i < max_hosts; i++)
            {
                // 以剩余轮数和域下标为哈希输入，取得当前候选数组中的位置。
                const r = select_murmur3(cur_hosts.length, i => count+':h:'+cur_hosts[i]);
                // 保存原始域下标，后续删除候选不会改变其含义。
                host_idx[i] = cur_hosts[r];
                // 只删除选中的域，其他域仍可排在它后面。
                cur_hosts.splice(r, 1);
            }
        }
        else
        {
            // 无序采样只生成域下标递增的选择序列。
            for (let i = 0; i < max_hosts; i++)
            {
                // 从可选前缀中取域，给后续每个槽位预留至少一个更大的下标。
                const r = select_murmur3(cur_hosts.length - (max_hosts - i - 1), i => count+':h:'+cur_hosts[i]);
                // 记录本位置对应的原始域编号。
                host_idx[i] = cur_hosts[r];
                // 连同选中域一起删除更小的下标，下一轮只能向后选。
                cur_hosts.splice(0, r+1);
            }
        }
        // 按选定域的顺序各取一台设备，设备哈希使用独立于选域的标识。
        let pg = host_idx.map(h => osds[hosts[h]][select_murmur3(osds[hosts[h]].length, i => count+':o:'+osds[hosts[h]][i])]);
        // 采样得到的真实设备不足时仍需保持固定的 PG 数组长度。
        while (pg.length < pg_size)
        {
            // 末尾缺位沿用覆盖阶段的 Z 表示。
            pg.push(NO_OSD);
        }
        // 合并到同一候选表，使重复设备序列共享一个优化变量。
        r['pg_'+pg.join('_')] = pg;
        // 递减预算也会改变下一轮参与哈希的数值。
        count--;
    }
    // 将两阶段产生的不同序列交给优化器决定各自出现次数。
    return r;
}

// Super-stupid algorithm. Given the current OSD tree, generate all possible OSD combinations
// osd_tree = { failure_domain1: { osd1: size1, ... }, ... }
// ordered = return combinations without duplicates having different order
function all_combinations(osd_tree, pg_size, ordered, count)
{
    const hosts = Object.keys(osd_tree).sort();
    const osds = Object.keys(osd_tree).reduce((a, c) => { a[c] = Object.keys(osd_tree[c]).sort(); return a; }, {});
    while (hosts.length < pg_size)
    {
        osds[NO_OSD] = [ NO_OSD ];
        hosts.push(NO_OSD);
    }
    let host_idx = [];
    let osd_idx = [];
    for (let i = 0; i < pg_size; i++)
    {
        host_idx.push(i);
        osd_idx.push(0);
    }
    const r = [];
    while (!count || count < 0 || r.length < count)
    {
        r.push(host_idx.map((hi, i) => osds[hosts[hi]][osd_idx[i]]));
        let inc = pg_size-1;
        while (inc >= 0)
        {
            osd_idx[inc]++;
            if (osd_idx[inc] >= osds[hosts[host_idx[inc]]].length)
            {
                osd_idx[inc] = 0;
                inc--;
            }
            else
            {
                break;
            }
        }
        if (inc < 0)
        {
            // no osds left in the current host combination, select the next one
            inc = pg_size-1;
            same_again: while (inc >= 0)
            {
                host_idx[inc]++;
                for (let prev_host = 0; prev_host < inc; prev_host++)
                {
                    if (host_idx[prev_host] == host_idx[inc])
                    {
                        continue same_again;
                    }
                }
                if (host_idx[inc] < (ordered ? hosts.length-(pg_size-1-inc) : hosts.length))
                {
                    while ((++inc) < pg_size)
                    {
                        host_idx[inc] = (ordered ? host_idx[inc-1]+1 : 0);
                    }
                    break;
                }
                else
                {
                    inc--;
                }
            }
            if (inc < 0)
            {
                break;
            }
        }
    }
    return r;
}

// 按当前域成员表筛掉含未知设备或同域重复设备的组合。
function check_combinations(osd_tree, pgs)
{
    // 反向索引让每个旧设备只需一次查找即可确定所属域。
    const host_per_osd = {};
    // 遍历当前池仍可用的每个故障域。
    for (const host in osd_tree)
    {
        // 将域内所有设备登记到同一域名下。
        for (const osd in osd_tree[host])
        {
            // 之后可直接用 PG 中的设备编号查出故障域。
            host_per_osd[osd] = host;
        }
    }
    // 只收集整组通过域检查的输入。
    const res = [];
    // 任意一个槽位冲突就跳过整组，继续检查下一项。
    skip_pg: for (const pg of pgs)
    {
        // 每个 PG 独立记录已占用的域，不限制其他 PG 使用相同域。
        const seen_hosts = {};
        // 检查输入实际提供的各个设备，这里不另行校验组宽。
        for (const osd of pg)
        {
            // 设备已移除、槽位为 Z 或同域已有成员时，该组不能直接复用。
            if (!host_per_osd[osd] || seen_hosts[host_per_osd[osd]])
            {
                // 立即放弃当前组合，避免把仅有部分成员合法的组加入结果。
                continue skip_pg;
            }
            // 登记本设备占用的故障域，供后续槽位查重。
            seen_hosts[host_per_osd[osd]] = true;
        }
        // 保留合法组合的原顺序，便于优化器比较旧布局与新布局。
        res.push(pg);
    }
    // 返回通过检查的组合子集，空数组表示没有可复用方案。
    return res;
}

function compat(params)
{
    return {
        ...params,
        osd_weights: Object.assign({}, ...Object.values(params.osd_tree)),
        combinator: new SimpleCombinator(params.osd_tree, params.pg_size, params.max_combinations||10000),
    };
}

module.exports = {
    flatten_tree,
    all_combinations,
    SimpleCombinator,
    compat,
    NO_OSD,
};
