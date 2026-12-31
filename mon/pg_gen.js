// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

// 按池的多层放置规则生成候选成员组合。
const { RuleCombinator } = require('./lp_optimizer/dsl_pgs.js');
// 旧组合器使用按单一故障域铺平的 OSD 列表。
const { SimpleCombinator, flatten_tree } = require('./lp_optimizer/simple_pgs.js');
// 优化前把下层设备归入故障域，求解后再分配到实际 OSD。
const { fold_failure_domains, unfold_failure_domains, fold_prev_pgs } = require('./lp_optimizer/fold.js');
// 先核验池参数，再把放置约束转换为组合器可读的规则。
const { validate_pool_cfg, get_pg_rules } = require('./pool_config.js');
// 优化器负责分配各候选组合的 PG 数量并估算空间。
const LPOptimizer = require('./lp_optimizer/lp_optimizer.js');
// 调整旧布局的组数，为增量优化提供逐组比较的参照。
const { scale_pg_count } = require('./pg_utils.js');
// 生成布局时筛选池树，选主时另从在线成员中筛选亲和节点。
const { make_hier_tree, filter_osds_by_root_node,
    filter_osds_by_tags, filter_osds_by_block_layout, get_affinity_osds } = require('./osd_tree.js');

// cur_primary and counts ({ pool_id: { osd_num: primaries } }) are only passed with sticky_primaries
// gained ({ osd_num: true } of OSDs given a primary in this pass) is only passed when the cluster is calm
// 从本组优先级最高的非空候选集合中选主，没有在线成员时返回 0。
function pick_primary(pool_id, pg_num, pool_config, osd_set, up_osds, aff_osds, cur_primary = 0, counts = null, gained = null)
{
    // 候选保留原槽位顺序，后续按 PG 编号轮换比较起点。
    let alive_set;
    // 副本池各槽位都保存完整副本，选主无需区分数据与校验位置。
    if (pool_config.scheme === 'replicated')
    {
        // Prefer "affinity" OSDs
        // 排除编号为 0 的空槽，只留下符合主节点标签要求的在线副本。
        alive_set = osd_set.filter(osd_num => osd_num && aff_osds[osd_num]);
        // 亲和条件无人满足时允许其他在线副本接管。
        if (!alive_set.length)
            alive_set = osd_set.filter(osd_num => osd_num && up_osds[osd_num]);
    }
    // 编码池先比较亲和性，在同一亲和等级内优先选数据槽。
    else
    {
        // Prefer data OSDs for EC because they can actually read something without an additional network hop
        // 从每组总槽位数扣除校验块数，得到前部数据槽的长度。
        const pg_data_size = (pool_config.pg_size||0) - (pool_config.parity_chunks||0);
        // 先在数据槽中找符合亲和要求的在线 OSD。
        alive_set = osd_set.slice(0, pg_data_size).filter(osd_num => osd_num && aff_osds[osd_num]);
        // 数据槽未命中时，符合亲和要求的校验槽也能担任主节点。
        if (!alive_set.length)
            alive_set = osd_set.filter(osd_num => osd_num && aff_osds[osd_num]);
        // 整组都没有亲和成员时才放宽标签限制。
        if (!alive_set.length)
        {
            // 放宽标签后仍先尝试在线的数据块持有者。
            alive_set = osd_set.slice(0, pg_data_size).filter(osd_num => osd_num && up_osds[osd_num]);
            // 数据槽全部不可用时将在线校验槽纳入候选。
            if (!alive_set.length)
                alive_set = osd_set.filter(osd_num => osd_num && up_osds[osd_num]);
        }
    }
    // 所有候选层级都为空时无法为这组指定在线主节点。
    if (!alive_set.length)
    {
        // 配置中的 0 表示暂时没有目标主 OSD。
        return 0;
    }
    // 未启用粘性选主时，无需参考旧主及各 OSD 的主 PG 数。
    if (!counts)
    {
        // 直接用从 1 开始的 PG 编号对候选数取余，分散相邻组的主节点。
        return alive_set[pg_num % alive_set.length];
    }
    // Fewest primaries in this pool first: pools carry different I/O, the sum alone can leave an OSD idle in one
    // 取本池按 OSD 统计的主 PG 数，新池尚无记录时各项按零计算。
    const in_pool = counts[pool_id] || {};
    // 本池数量相同时，再累计该 OSD 在所有池承担的主 PG 数。
    const total = (osd_num) => Object.values(counts).reduce((sum, pool) => sum + (pool[osd_num]||0), 0);
    // 0 标记尚未比较过任何有效候选。
    let best = 0;
    // 环绕候选数组一周，每个成员只参与一次比较。
    for (let i = 0; i < alive_set.length; i++)
    {
        // 按 PG 号错开首个候选，使计数完全相同时也能分散选主。
        const osd_num = alive_set[(pg_num + i) % alive_set.length];
        // 差值为负表示当前候选在本池承担的主 PG 更少。
        const diff = (in_pool[osd_num]||0) - (in_pool[best]||0);
        // 首个候选直接入选，随后仅在本池更少或本池相同且全局更少时替换。
        if (!best || diff < 0 || !diff && total(osd_num) < total(best))
        {
            // 保存当前最优 OSD，供后续候选和旧主比较。
            best = osd_num;
        }
    }
    // Moving a primary restarts the PG on both OSDs: keep a live one while it is a candidate, unless the cluster
    // is calm and it has at least 2 primaries in this pool more than the best one, which gets at most one new PG
    // per pass
    // 旧主即使在线，也必须仍在本轮选出的优先候选集合内。
    const current = alive_set.find(osd_num => osd_num == cur_primary);
    // 未开放主动均衡、目标本轮已接主或本池差距不足两个时保留合格旧主。
    if (current && (!gained || gained[best] || (in_pool[current]||0) <= (in_pool[best]||0)+1))
    {
        // 沿用旧主可避免仅为微小负载差异重启该 PG。
        return current;
    }
    // 旧主失去资格时直接改选，故障接管不受本轮主动迁移次数限制。
    return best;
}

// 从目标配置汇总每个池内各 OSD 担任主节点的 PG 个数。
function count_primaries(pg_config)
{
    // 外层以池编号为键，内层以 OSD 编号为键。
    const counts = {};
    // 初次建池尚无 PG 配置时，返回可继续累加的空计数表。
    for (const pool_id in (pg_config||{}).items||{})
    {
        // 每个已配置的 PG 至多为一个目标主节点贡献一次计数。
        for (const pg_num in pg_config.items[pool_id])
        {
            // 来源填 0 表示只增加当前主的计数，无主的 PG 不计入任何 OSD。
            move_primary(counts, pool_id, 0, pg_config.items[pool_id][pg_num].primary);
        }
    }
    // 调用方在同一轮跨池选主时持续更新这份计数。
    return counts;
}

// 在本轮计数表中转移一个主 PG，任一端为 0 表示该端没有主节点。
function move_primary(counts, pool_id, from, to)
{
    // 普通轮转选主不维护负载表，调用方可共用同一条更新路径。
    if (!counts)
        return;
    // 首次遇到该池时建表，后续迁移直接修改同一份记录。
    const in_pool = counts[pool_id] = counts[pool_id] || {};
    // 撤销旧主在本池承担的这一组，删除池时也走此分支。
    if (from)
        in_pool[from]--;
    // 有新主才累加，首次接管的 OSD 从零开始计数。
    if (to)
        in_pool[to] = (in_pool[to]||0) + 1;
}

// 放置哈希未变时复查现有成员的主节点和暂停标志，按需返回待提交的配置副本。
function recheck_primary(state, global_config, up_osds, osd_tree, rebalance = false)
{
    // 保持未赋值直到发现首处变化，调用方据此跳过无变化的写入。
    let new_pg_config;
    // 开启粘性选主后，以当前全部池的目标主分布作为本轮起点。
    const counts = global_config.sticky_primaries ? count_primaries(state.pg.config) : null;
    // 只有调用方确认均衡到期且集群平稳时，才跨池记录本轮已经接主的 OSD。
    const gained = counts && rebalance ? {} : null;
    // 逐池使用各自的配置和亲和标签，负载计数则贯穿整轮。
    for (const pool_id in state.config.pools)
    {
        // 直接取状态中的池配置，校验函数会原位规范化数值参数。
        const pool_cfg = state.config.pools[pool_id];
        // 池参数或放置规则无效时，跳过该池的选主和恢复操作。
        if (!validate_pool_cfg(pool_id, pool_cfg, global_config.placement_levels, false))
        {
            continue;
        }
        // 从在线 OSD 中筛出满足本池主节点标签的成员，供各组复用。
        const aff_osds = get_affinity_osds(pool_cfg, up_osds, osd_tree);
        // 只要本池有一个受检 PG 暂停，稍后就统一恢复整池。
        let paused = false;
        // 按配置规定的 1 到 pg_count 逐个查找现有 PG。
        for (let pg_num = 1; pg_num <= pool_cfg.pg_count; pg_num++)
        {
            // 池尚无已发布的成员表时，此路径不会凭空生成布局。
            if (!state.pg.config.items[pool_id])
            {
                continue;
            }
            // 从原配置读取旧主和目标成员，后续只在副本上改写主节点。
            const pg_cfg = state.pg.config.items[pool_id][pg_num];
            // 缺失的 PG 条目留给布局生成路径补建。
            if (pg_cfg)
            {
                // 固定本组成员，用最新在线集合和本轮已更新的计数重新选主。
                const new_primary = pick_primary(pool_id, pg_num, state.config.pools[pool_id], pg_cfg.osd_set,
                    up_osds, aff_osds, pg_cfg.primary, counts, gained);
                // 主编号发生变化才转移计数，包括失去全部在线成员而变为 0。
                if (pg_cfg.primary != new_primary)
                {
                    // 先更新负载，使后续 PG 选主时能看到这次拟议迁移。
                    move_primary(counts, pool_id, pg_cfg.primary, new_primary);
                    // 均衡轮次记录每次改选的目标，后续主动迁移会检查该记录。
                    if (gained)
                        gained[new_primary] = true;
                    // 第一次迁移才复制整份配置，之后各池共用该副本。
                    if (!new_pg_config)
                    {
                        // 隔离嵌套的 PG 条目，避免事务确认前改动 watcher 持有的布局。
                        new_pg_config = JSON.parse(JSON.stringify(state.pg.config));
                    }
                    console.log(
                        `Moving pool ${pool_id} (${pool_cfg.name || 'unnamed'}) PG ${pg_num}`+
                        ` primary OSD from ${pg_cfg.primary} to ${new_primary}`
                    );
                    // 只改目标主编号，保留原有成员顺序及其他 PG 属性。
                    new_pg_config.items[pool_id][pg_num].primary = new_primary;
                }
                // 即使主节点未变，也要记住本组是否留有暂停标志。
                paused = paused || !!pg_cfg.pause;
            }
        }
        // 配置哈希已匹配时，清理由先前暂停整池留下的标志。
        if (paused)
        {
            // 只有恢复操作而没有主迁移时，也需要独立的待提交副本。
            if (!new_pg_config)
            {
                new_pg_config = JSON.parse(JSON.stringify(state.pg.config));
            }
            console.log(`Resuming paused pool ${pool_id}`);
            // 遍历副本中该池的全部条目，统一撤销暂停。
            for (const pg in new_pg_config.items[pool_id])
            {
                // 删除字段后，OSD 读取配置时按未暂停处理。
                delete new_pg_config.items[pool_id][pg].pause;
            }
        }
    }
    // 返回候选配置交给监视器做版本比较，未发生变化时返回 undefined。
    return new_pg_config;
}

// counts: from count_primaries() with sticky_primaries, shared by the calls for all pools of one change
// 将一个池的新布局写入候选配置，并向共享 etcd 事务追加历史检查和写删操作。
function save_new_pgs_txn(save_to, request, state, etcd_prefix, etcd_watch_revision, pool_id, up_osds, osd_tree, prev_pgs, new_pgs, pg_history, counts = null)
{
    // 删除池时配置已不存在，允许用空配置完成旧布局和历史清理。
    const aff_osds = get_affinity_osds(state.config.pools[pool_id] || {}, up_osds, osd_tree);
    // 按从 1 开始的 PG 编号重建本池的目标成员表。
    const pg_items = {};
    // 仅在维护主计数时读取已发布的旧主，首次建池则没有旧记录。
    const old_pgs = counts && (state.pg.config.items||{})[pool_id] || {};
    // PG numbers keep their meaning only while the PG count is the same
    // 用实际旧布局与新布局的组数判断能否沿用同号 PG 的主节点。
    const same_count = prev_pgs.length == new_pgs.length;
    // 组数变化后先撤销整池旧主负载，再从新布局逐组计入。
    if (!same_count)
    {
        // 删除池也要逐组扣减，避免其他池选主时仍计入已撤销的负载。
        for (const pg in old_pgs)
            move_primary(counts, pool_id, old_pgs[pg].primary, 0);
    }
    // 按新布局的零基下标逐组生成配置，同时补齐对应的历史记录。
    new_pgs.map((osd_set, i) =>
    {
        // 把优化器的空槽标记 Z 改为配置使用的数字 0，保留槽位位置。
        osd_set = osd_set.map(osd_num => osd_num === LPOptimizer.NO_OSD ? 0 : osd_num);
        // 只有组数未变且能查到旧主时，才把它作为优先保留的候选。
        const cur_primary = same_count && (old_pgs[i+1]||{}).primary || 0;
        // 将数组下标转换为 etcd 配置中的一基 PG 编号。
        pg_items[i+1] = {
            // 成员数组按槽位原序发布，编码池据此区分数据块和校验块。
            osd_set,
            // 重建布局时不传主动均衡记录，合格旧主可继续负责本组。
            primary: pick_primary(pool_id, i+1, state.config.pools[pool_id], osd_set, up_osds, aff_osds, cur_primary, counts),
        };
        // 将本组选择计入共享负载表，下一组和后续池都会看到变化。
        move_primary(counts, pool_id, cur_primary, pg_items[i+1].primary);
        // 同号旧布局存在、槽位序列改变且旧组至少有一个有效成员时才追加历史。
        if (prev_pgs[i] && prev_pgs[i].join(' ') != osd_set.join(' ') &&
            prev_pgs[i].filter(osd_num => osd_num).length > 0)
        {
            // 保留调用方已合并的历史字段，首次变更才创建历史对象。
            pg_history[i] = pg_history[i] || {};
            // 旧记录可能只有代次或额外成员，按需补上历史布局数组。
            pg_history[i].osd_sets = pg_history[i].osd_sets || [];
            // 留下迁移前的目标成员，供新主对等检查时寻找旧数据。
            pg_history[i].osd_sets.push(prev_pgs[i]);
        }
        // 即使本次未追加，缩放或已有历史也可能包含重复布局。
        if (pg_history[i] && pg_history[i].osd_sets)
        {
            // 用有序成员串作为键去重，再还原为配置要求的布局数组。
            pg_history[i].osd_sets = Object.values(pg_history[i].osd_sets
                .reduce((a, c) => { a[c.join(' ')] = c; return a; }, {}));
        }
    });
    // 覆盖新旧组数中的较大值，缩容或删池时也能处理尾部旧历史键。
    for (let i = 0; i < new_pgs.length || i < prev_pgs.length; i++)
    {
        // FIXME: etcd has max_txn_ops limit, and it's 128 by default
        // Sooo we probably want to change our storage scheme for PG histories...
        // 每个历史键都参与乐观比较，避免覆盖 OSD 在监视器读取之后上报的历史。
        request.compare.push({
            // 历史按池号和一基 PG 号分键存储，键名需按 etcd 接口要求编码。
            key: b64(etcd_prefix+'/pg/history/'+pool_id+'/'+(i+1)),
            // 比较该键的最后修改修订号，键的创建时间无法反映后续更新。
            target: 'MOD',
            // 监听边界是已处理修订号加一，转为十进制字符串保留整数精度。
            mod_revision: ''+etcd_watch_revision,
            // 修改修订号达到或超过监听边界时，整笔事务不执行成功分支。
            result: 'LESS',
        });
        // 有历史对象就覆盖该键，缺失或显式置空则安排删除。
        if (pg_history[i])
        {
            // 仅排入成功分支，等待调用方连同 PG 配置一次提交。
            request.success.push({
                requestPut: {
                    key: b64(etcd_prefix+'/pg/history/'+pool_id+'/'+(i+1)),
                    // 将该组完整历史序列化为 JSON，再编码为 etcd 的字节字段。
                    value: b64(JSON.stringify(pg_history[i])),
                },
            });
        }
        else
        {
            // 不提供范围上界，只删除当前组的历史键。
            request.success.push({
                requestDeleteRange: {
                    key: b64(etcd_prefix+'/pg/history/'+pool_id+'/'+(i+1)),
                },
            });
        }
    }
    // 首次发布布局时为各池创建共同的配置容器。
    save_to.items = save_to.items || {};
    // 调用方以空的新布局表示删除整个池。
    if (!new_pgs.length)
    {
        // 从待提交配置移除该池，旧历史的删除已加入同一请求。
        delete save_to.items[pool_id];
    }
    else
    {
        // 整池替换可同时去掉缩容后多余的 PG 和旧暂停标志。
        save_to.items[pool_id] = pg_items;
    }
}

// 按池筛选故障域并异步生成实际 OSD 布局和容量估算，事务由上层统一组装。
async function generate_pool_pgs(state, global_config, pool_id, osd_tree, levels)
{
    // 从共享状态取得本池参数，后续校验会把组数和槽位数等规范为整数。
    const pool_cfg = state.config.pools[pool_id];
    // 在筛设备和求解前检查池编号、编码参数及放置层级是否合法。
    if (!validate_pool_cfg(pool_id, pool_cfg, global_config.placement_levels, false))
    {
        // 调用方会过滤空结果，本池不参与这一轮新布局的组装。
        return null;
    }
    // 浅复制节点索引，使本池删除不合格节点时不影响并行计算的其他池。
    let pool_tree = { ...osd_tree };
    // 指定根节点时只保留其子树及连接上层所需的祖先。
    filter_osds_by_root_node(global_config, pool_tree, pool_cfg.root_node);
    // 移除缺少任一必需标签的 OSD，约束所有成员的放置范围。
    filter_osds_by_tags(pool_tree, pool_cfg.osd_tags);
    // 对照设备上报的块布局和提交能力，剔除与池要求冲突的 OSD。
    filter_osds_by_block_layout(
        pool_tree,
        // 节点树记录层级和权重，设备格式参数另从 OSD 统计中读取。
        state.osd.stats,
        // 数据块大小以字节计，优先使用池设置和全局设置，缺省为 128 KiB。
        pool_cfg.block_size || global_config.block_size || 131072,
        // 位图每位覆盖的字节数同样按池、全局、默认 4 KiB 的顺序选取。
        pool_cfg.bitmap_granularity || global_config.bitmap_granularity || 4096,
        // 未指定即时提交级别时按 all 筛选设备。
        pool_cfg.immediate_commit || global_config.immediate_commit || 'all'
    );
    // First try last_clean_pgs to minimize data movement
    // 存放优化用的旧成员数组，后续缩放和补槽只修改这些副本。
    let prev_pgs = [];
    // 优先遍历本池最近一次清洁时的布局，减少连续变化引起的重复迁移。
    for (const pg in ((state.history.last_clean_pgs.items||{})[pool_id]||{}))
    {
        // 把一基 PG 号转成零基下标，并复制成员数组以隔离历史快照。
        prev_pgs[pg-1] = [ ...state.history.last_clean_pgs.items[pool_id][pg].osd_set ];
    }
    // 仅在本池完全没有清洁布局时回退，不逐个填补快照中的缺项。
    if (!prev_pgs.length)
    {
        // Fall back to pg/config if it's empty
        // 读取已发布的目标布局，首次建池时这里也可能没有条目。
        for (const pg in ((state.pg.config.items||{})[pool_id]||{}))
        {
            // 复制当前组的槽位顺序，供增量优化对照旧成员。
            prev_pgs[pg-1] = [ ...state.pg.config.items[pool_id][pg].osd_set ];
        }
    }

    // 默认使用规则组合器，显式层级或原始放置规则也会覆盖旧算法开关。
    const use_rules = !global_config.use_old_pg_combinator || pool_cfg.level_placement || pool_cfg.raw_placement;
    // 将池的放置约束解析成各槽位需要满足的层级规则。
    const rules = use_rules ? get_pg_rules(pool_id, pool_cfg, global_config.placement_levels) : null;
    // 找出旧布局中的最大 OSD 编号，避免已离开当前树的旧设备与临时编号冲突。
    const max_prev_osd = prev_pgs.reduce((a, pg) => pg.reduce((m, id) => m < (0|id) ? (0|id) : m, a), 0);
    // 合并规则无需区分的下层节点，旧算法只要求保留指定故障域层级。
    const folded = fold_failure_domains(Object.values(pool_tree), use_rules ? rules : [ [ [ pool_cfg.failure_domain ] ] ], max_prev_osd);
    // FIXME: Remove/merge make_hier_tree() step somewhere, however it's needed to remove empty nodes
    // 按折叠后的编号重建父子关系，清掉筛选后没有有效叶子的空节点。
    const folded_tree = make_hier_tree(global_config, folded.nodes.reduce((a, c) => { a[c.id] = c; return a; }, {}));
    // 在缩放前记下参照布局的组数，用于判断是否具备增量优化的基础。
    const old_pg_count = prev_pgs.length;
    // 两条优化路径共用同一份容量权重、候选生成器和目标布局参数。
    const optimize_cfg = {
        // 以数字编号且带容量的节点为分配对象，折叠节点的权重为下属加权容量之和。
        osd_weights: folded.nodes.reduce((a, c) => { if (/^\d+$/.exec(c.id) && c.size != null) { a[c.id] = c.size||0; } return a; }, {}),
        // 组合器负责提出候选成员并验证已有组合是否仍符合放置约束。
        combinator: use_rules
            // new algorithm:
            // 在完整层级树上按规则选槽，并把池的组合数量限制交给生成器。
            ? new RuleCombinator(folded_tree, rules, pool_cfg.max_osd_combinations)
            // old algorithm:
            // 旧算法先按层级顺序铺平故障域，再按每组槽位数生成组合。
            : new SimpleCombinator(flatten_tree(folded_tree[''].children, levels, pool_cfg.failure_domain, 'osd'), pool_cfg.pg_size, pool_cfg.max_osd_combinations),
        // 初始求解按此目标组数分配组合，增量求解从缩放后的旧数组取得组数。
        pg_count: pool_cfg.pg_count,
        // 每个 PG 的目标宽度包括所有副本或数据块与校验块。
        pg_size: pool_cfg.pg_size,
        // 传入池要求的最少成员数，优化器用它划分槽位权重区间。
        pg_minsize: pool_cfg.pg_minsize,
        // 编码池的槽位对应具体分片，优化时需考虑成员所在的位置。
        ordered: pool_cfg.scheme != 'replicated',
        // 增量优化按绝对和相对负载容差判断能否沿用合规旧布局。
        tolerance: global_config.pg_optimize_tolerance,
    };
    // 两条异步路径都返回折叠域上的整组分配及容量统计。
    let optimize_result;
    // Re-shuffle PGs if pg/config.hash is empty
    // 既有旧布局又有已发布的配置哈希时，才以减少既有数据迁移为目标。
    if (old_pg_count > 0 && state.pg.config.hash)
    {
        // 清洁快照可能仍是旧组数，须按实际选中的参照数组判断。
        if (prev_pgs.length != pool_cfg.pg_count)
        {
            // Scale PG count
            // Do it even if old_pg_count is already equal to pool_cfg.pg_count,
            // because last_clean_pgs may still contain the old number of PGs
            // 只把优化参照调整到目标组数，真正的历史合并由提交路径另做。
            scale_pg_count(prev_pgs, pool_cfg.pg_count);
        }
        // 逐组检查旧布局能否覆盖当前规定的全部槽位。
        for (const pg of prev_pgs)
        {
            // 宽度增加时在尾部补空槽，较长的旧组在这里不截断。
            while (pg.length < pool_cfg.pg_size)
                // 用 0 表示新增位置没有可沿用的旧成员。
                pg.push(0);
        }
        // 将旧设备映射到对应的折叠域，未参与折叠的编号原样保留。
        const folded_prev_pgs = fold_prev_pgs(prev_pgs, folded.leaves);
        // 等待增量优化返回保留或重排后的布局，求解异常向上传给整轮生成任务。
        optimize_result = await LPOptimizer.optimize_change({
            // 让旧成员和候选组合使用同一套域编号，才能比较迁移代价。
            prev_pgs: folded_prev_pgs,
            ...optimize_cfg,
        });
    }
    else
    {
        // 新池或哈希被清空时重新求解，初始分配不以旧组合为约束。
        optimize_result = await LPOptimizer.optimize_initial(optimize_cfg);
    }
    // 按域内设备权重及原槽位分配实际 OSD，替换求解结果中的临时域编号。
    optimize_result.int_pgs = unfold_failure_domains(optimize_result.int_pgs, prev_pgs, folded.leaves);
    // 从筛选后的原树提取实际 OSD 的加权 TiB 容量，供展开后重新估算。
    const osd_weights = Object.values(pool_tree).reduce((a, c) => { if (c.level === 'osd') { a[c.id] = c.size; } return a; }, {});
    // 按最先耗尽空间的设备估算容量，再乘优化器给出的有效槽位宽度。
    optimize_result.space = optimize_result.pg_effsize * LPOptimizer.pg_list_space_efficiency(optimize_result.int_pgs,
        // 末参数为 1，估算时最低成员数之后的槽位也按完整一份空间计。
        osd_weights, optimize_cfg.pg_minsize, 1);
    console.log(`Pool ${pool_id} (${pool_cfg.name || 'unnamed'}):`);
    LPOptimizer.print_change_stats(optimize_result);
    // 从目标宽度开始，另行统计实际非空 PG 中最小的成员数。
    let pg_effsize = pool_cfg.pg_size;
    // 逐组检查展开后的布局，识别故障域不足留下的空位。
    for (const pg of optimize_result.int_pgs)
    {
        // 此时优化器的空槽仍以 NO_OSD 标记，发布配置时才转成数字 0。
        const this_pg_size = pg.filter(osd => osd != LPOptimizer.NO_OSD).length;
        // 全空组不参与取最小值，所有组均为空时仍保留目标宽度。
        if (this_pg_size && this_pg_size < pg_effsize)
        {
            // 记录目前遇到的最窄非空组，作为池的实际宽度统计。
            pg_effsize = this_pg_size;
        }
    }
    // 生成任务至此完成，返回方案供监视器与最新历史一起组装事务。
    return {
        // 池编号让调用方能把并行生成的结果对应到配置和统计键。
        pool_id,
        // 数组第 i 项对应 PG i+1，主节点将在组装事务时确定。
        pgs: optimize_result.int_pgs,
        // 这些估算值将和调用方保留的已用原始容量一起写入池统计。
        stats: {
            // 按实际分配比例估出的原始容量，沿用设备权重的 TiB 单位。
            total_raw_tb: optimize_result.space,
            // 对外报告非空组的最小实占宽度，缺少有效值时退回配置宽度。
            pg_real_size: pg_effsize || pool_cfg.pg_size,
            // 原始空间倍数以实占宽度作分子，副本池每组只含一份独立数据。
            raw_to_usable: (pg_effsize || pool_cfg.pg_size) / (pool_cfg.scheme === 'replicated'
                // 编码池按配置总槽位数扣除校验块数，得到独立数据块数。
                ? 1 : (pool_cfg.pg_size - (pool_cfg.parity_chunks||0))),
            // 估算原始容量除以总容量权重得到利用比例，分母为空或为零时用 1。
            space_efficiency: optimize_result.space/(optimize_result.total_space||1),
        },
    };
}

// 为 etcd 的 JSON 事务接口编码历史键名和序列化后的值。
function b64(str)
{
    // 先按 UTF-8 取得字符串字节，再返回其 Base64 表示。
    return Buffer.from(str).toString('base64');
}

// 监视器通过这四个入口统计主负载、复查旧配置、组装事务和生成新布局。
module.exports = {
    count_primaries,
    recheck_primary,
    save_new_pgs_txn,
    generate_pool_pgs,
};
