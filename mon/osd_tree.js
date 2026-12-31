// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

// 从监视器状态提取放置拓扑和在线集合，让成员重排与主节点切换分别判断。
function get_osd_tree(global_config, state)
{
    // 复用已配置的层级表，未提供时建立本次构树使用的默认表。
    const levels = global_config.placement_levels||{};
    // 主机默认取层级 100，数值更小的机架等节点可以成为它的父节点。
    levels.host = levels.host || 100;
    // OSD 默认取层级 101，使主机到设备的关系满足层级递增条件。
    levels.osd = levels.osd || 101;
    // 放置索引以节点 ID 为键，先收集设备和主机，再叠加显式拓扑。
    const tree = {};
    // 在线集合只记录可供选主的 OSD 编号，独立于参与放置摘要的节点索引。
    let up_osds = {};
    // This requires monitor system time to be in sync with OSD system times (at least to some extent)
    // 用当前 Unix 秒减去退出宽限秒数，得到离线设备仍可保留的最早上报时间。
    const down_time = Date.now()/1000 - global_config.osd_out_time;
    // 按编号的数值顺序扫描有统计记录的 OSD，逐台判断放置和选主资格。
    for (const osd_num of Object.keys(state.osd.stats).sort((a, b) => a - b))
    {
        // 统计提供容量、所属主机和最近上报时间。
        const stat = state.osd.stats[osd_num];
        // 单盘配置提供权重、禁止自动移出标记以及池筛选所需的标签。
        const osd_cfg = state.config.osd[osd_num];
        // 没有单盘配置时使用全部容量，否则先把配置权重转成数字。
        let reweight = osd_cfg == null ? 1 : Number(osd_cfg.reweight);
        // 缺失、无法解析或超出区间的权重恢复为 1，显式零权重仍然有效。
        if (isNaN(reweight) || reweight < 0 || reweight > 1)
            reweight = 1;
        // 容量和权重都要非零，在线或最近上报时间尚未越过截止点的设备可参与放置。
        if (stat && stat.size && reweight && (state.osd.state[osd_num] || Number(stat.time) >= down_time ||
            // noout 允许离线超时后继续保留设备，但不能绕过容量和权重检查。
            osd_cfg && osd_cfg.noout))
        {
            // Numeric IDs are reserved for OSDs
            // 仅凭宽限期或 noout 留在树中的离线盘不能成为主节点。
            if (state.osd.state[osd_num] && reweight > 0)
            {
                // React to down OSDs immediately
                // 以编号到 true 的映射供选主时与当前 PG 成员求交。
                up_osds[osd_num] = true;
            }
            // 在统一节点索引中取得该设备的记录，随后补齐放置所需字段。
            tree[osd_num] = tree[osd_num] || {};
            // 保留统计键中的 OSD 编号，供后续从节点列表还原成员编号。
            tree[osd_num].id = osd_num;
            // 没有既有父节点时先采用上报的主机，显式节点配置稍后仍可覆盖。
            tree[osd_num].parent = tree[osd_num].parent || stat.host;
            // 标记为设备层，后面的标签和块布局筛选只删除这一层的节点。
            tree[osd_num].level = 'osd';
            // 上报容量按字节乘以权重，再除以 2 的 40 次方得到优化器使用的 TiB 权重。
            tree[osd_num].size = reweight * stat.size / 1024 / 1024 / 1024 / 1024; // terabytes
            // 只有配置了标签的设备才建立标签索引。
            if (osd_cfg && osd_cfg.tags)
            {
                // 统一单标签和数组写法，再把每个标签映射为 true 供筛选时直接查找。
                tree[osd_num].tags = (osd_cfg.tags instanceof Array ? [ ...osd_cfg.tags ] : [ osd_cfg.tags ])
                    .reduce((a, c) => { a[c] = true; return a; }, {});
            }
            // 设备按叶节点交给后续放置流程，清掉可能已有的子节点列表。
            delete tree[osd_num].children;
            // 同一主机的多块盘共用一个主机节点，只在首次遇到时创建。
            if (!tree[stat.host])
            {
                // 即使没有手工拓扑，也可用设备上报的主机形成默认故障域。
                tree[stat.host] = {
                    // 主机名同时作为索引键和设备引用的父节点 ID。
                    id: stat.host,
                    // 主机层用于默认的跨主机放置约束。
                    level: 'host',
                    // 上报信息未给出更高层归属，等待节点配置补入父节点。
                    parent: null,
                    // 主机暂不挂设备，层次树会按最终父关系统一连边。
                    children: [],
                };
            }
        }
    }
    // 在统计推导的拓扑上逐项应用节点配置，补入机架等上层节点或改写归属。
    for (const node_id in state.config.node_placement||{})
    {
        // 这里直接引用监视器保存的节点配置，下面修正层名也会写回原对象。
        const node_cfg = state.config.node_placement[node_id];
        // 纯数字 ID 保留给设备，不能用同一编号另建主机或机架。
        if (/^\d+$/.exec(node_id))
        {
            // 强制按设备层检查该编号是否已从统计中入选。
            node_cfg.level = 'osd';
        }
        // 空 ID、缺少层名或找不到有效层级的配置均不能加入拓扑。
        if (!node_id || !node_cfg.level || !levels[node_cfg.level] ||
            // 设备还必须已在索引中，单靠节点配置不能恢复被权重或超时条件排除的盘。
            node_cfg.level === 'osd' && !tree[node_id])
        {
            // All nodes must have non-empty IDs and valid levels
            // OSDs have to actually exist
            continue;
        }
        // 复用已有设备记录以保留容量和标签，新增容器则从空记录开始。
        tree[node_id] = tree[node_id] || {};
        // 节点转为列表后仍靠自身 ID 还原父子关系和筛选范围。
        tree[node_id].id = node_id;
        // 采用显式层名，后续按层级表比较父子顺序。
        tree[node_id].level = node_cfg.level;
        // 配置中的父节点直接覆盖默认归属，父关系是否合法留到建树时判断。
        tree[node_id].parent = node_cfg.parent;
        // 仅为非设备节点准备容器，实际子节点由最终父关系推导。
        if (node_cfg.level !== 'osd')
        {
            tree[node_id].children = [];
        }
    }
    // 返回在线编号、层级表和扁平拓扑，监视器只把后两者连同池配置计算摘要。
    return { up_osds, levels, osd_tree: tree };
}

// 从扁平节点索引重建父子关系并逐轮清理空节点，供根范围筛选和组合器使用。
function make_hier_tree(global_config, tree)
{
    // 将配置里的层名映射到可比较的层级序号。
    const levels = global_config.placement_levels||{};
    // 补齐主机和设备的默认层级，使独立建树时也沿用相同的上下级顺序。
    levels.host = levels.host || 100;
    levels.osd = levels.osd || 101;
    // 先复制索引，使新增合成根和删除空节点不会改动调用方的键集合。
    tree = { ...tree };
    // 逐个复制节点，避免不同池建树时共享可变的子节点列表。
    for (const node_id in tree)
    {
        // 丢弃旧的 children，按本轮筛选后仍存在的节点重新连接。
        tree[node_id] = { ...tree[node_id], children: [] };
    }
    // 空字符串键代表合成根，收纳顶层节点和不能接到指定父节点的节点。
    tree[''] = { children: [] };
    // 等所有节点都有独立的子列表后，再逐个查找父节点并挂接。
    for (const node_id in tree)
    {
        // 合成根没有上级，跳过它以免把根挂到自身。
        if (node_id === '')
        {
            continue;
        }
        // 从本轮副本读取节点的层名和配置中的父节点 ID。
        const node_cfg = tree[node_id];
        // 优先使用层级表中的序号，未映射时保留节点自带的层级值。
        const node_level = levels[node_cfg.level] || node_cfg.level;
        // 只有父节点仍在当前索引且已有子列表时才读取它的层级。
        let parent_level = node_cfg.parent && tree[node_cfg.parent] && tree[node_cfg.parent].children
            && tree[node_cfg.parent].level;
        // 父层也按同一张表换算，缺失时用 null 表示无法采用这条父关系。
        parent_level = parent_level ? (levels[parent_level] || parent_level) : null;
        // Parent's level must be less than child's; OSDs must be leaves
        // 父层序号必须严格小于子层，否则改挂合成根，不改写原有 parent 字段。
        const parent = parent_level && parent_level < node_level ? node_cfg.parent : '';
        // 子列表持有索引中的同一节点对象，后续裁剪按对象身份移除引用。
        tree[parent].children.push(tree[node_id]);
    }
    // Delete empty nodes
    // 用每轮删除数量判断是否还有因失去最后一个子节点而变空的上层容器。
    let deleted = 0;
    // 至少检查一次，允许先访问父节点、后删除其最后一个子节点。
    do
    {
        // 清零后只统计这一轮从索引中移除的节点。
        deleted = 0;
        // 每轮重扫剩余节点，直到无法继续向上裁剪。
        for (const node_id in tree)
        {
            // 无子节点且没有正容量才删除，保留有容量的叶子和仍有子节点的容器。
            if (!(tree[node_id].children||[]).length && (tree[node_id].size||0) <= 0)
            {
                // 清理引用时读取原 parent，它可能与建树时回退选用的合成根不同。
                const parent = tree[node_id].parent;
                // 只更新仍存在且键非空的原父节点，空键合成根不会走此分支。
                if (parent && tree[parent])
                {
                    // 从父节点的子列表剔除当前对象，父节点可能因此在下一轮被删除。
                    tree[parent].children = tree[parent].children.filter(c => c != tree[node_id]);
                }
                // 记录本轮发生了裁剪，结束后还要复查剩下的层级。
                deleted++;
                // 从副本索引移除空节点，后续按 ID 查询不再命中它。
                delete tree[node_id];
            }
        }
    } while (deleted > 0);
    // 返回带子列表的节点索引，完全空的输入可能连合成根也被裁掉。
    return tree;
}

// 在池自己的索引中只保留指定根的子树及其祖先，以保留上层故障域信息。
function filter_osds_by_root_node(global_config, pool_tree, root_node)
{
    // 未限定根节点时允许使用整个拓扑，无需额外建树。
    if (!root_node)
    {
        return;
    }
    // 在副本上按有效层级连边，向下遍历时只沿实际挂接的 children 前进。
    let hier_tree = make_hier_tree(global_config, pool_tree);
    // 从根的直接子节点开始，根不存在或已被裁剪时没有可展开的后代。
    let included = [ ...(hier_tree[root_node] || {}).children||[] ];
    // 循环上界随列表增长，使本轮插入的更深层节点也能被访问。
    for (let i = 0; i < included.length; i++)
    {
        // 有子列表才继续向下展开，叶节点自身仍留在保留集合中。
        if (included[i].children)
        {
            // 把子节点插到当前位置之后，下一轮先走这条分支再处理同级节点。
            included.splice(i+1, 0, ...included[i].children);
        }
    }
    // 回到原池索引，从指定根自身开始补齐向上的配置路径。
    let cur = pool_tree[root_node] || {};
    // 单独记录已经访问的祖先，原配置的父指针可能形成环。
    const seen = {};
    // 到达缺失节点、空 ID 或已访问的节点就停止追溯。
    while (cur && cur.id && !seen[cur.id])
    {
        // 跳转到父节点之前先记下当前 ID，自指关系也能在下一轮终止。
        seen[cur.id] = true;
        // 把根及其祖先放入保留列表，使上层放置规则仍能找到这些节点。
        included.unshift(cur);
        // 沿原 parent 键继续向上查找，未指定父节点时尝试空键。
        cur = pool_tree[cur.parent||''];
    }
    // 将来自层次副本的后代和原索引的祖先统一按 ID 去重。
    included = included.reduce((a, c) => { a[c.id||''] = true; return a; }, {});
    // 对照保留集合逐项裁剪池索引，不修改其他池共享的节点对象。
    for (const item in pool_tree)
    {
        // 指定根在两份索引中都找不到时，普通节点均不在保留集合中。
        if (!included[item])
        {
            // 移除范围外的节点，后续标签和布局筛选只看到剩余部分。
            delete pool_tree[item];
        }
    }
}

// 原地筛出具备全部指定标签的 OSD，成员资格和主节点偏好共用这套匹配逻辑。
function filter_osds_by_tags(orig_tree, tags)
{
    // 未指定标签时保留调用方提供的全部候选。
    if (!tags)
    {
        return;
    }
    // 将单个标签包装成数组，逐项求交，空数组不会淘汰任何节点。
    for (const tag of (tags instanceof Array ? tags : [ tags ]))
    {
        // 每轮只检查通过了此前所有标签条件的剩余节点。
        for (const osd in orig_tree)
        {
            // 只检查设备层，主机和机架等容器不需要携带设备标签。
            if (orig_tree[osd].level === 'osd' &&
                // 没有标签表或缺少当前标签都表示该设备不符合本轮要求。
                (!orig_tree[osd].tags || !orig_tree[osd].tags[tag]))
            {
                // 从本次候选映射删除，后续标签即使匹配也不会把设备加回来。
                delete orig_tree[osd];
            }
        }
    }
}

// 用池最终采用的块布局和立即提交要求，剔除已上报不兼容参数的 OSD。
function filter_osds_by_block_layout(orig_tree, osd_stats, block_size, bitmap_granularity, immediate_commit)
{
    // 遍历经过根范围和标签筛选后仍留在池索引中的节点。
    for (const osd in orig_tree)
    {
        // 块布局属于具体设备，上层故障域不参与参数比较。
        if (orig_tree[osd].level === 'osd')
        {
            // 按设备编号读取原始统计，拓扑中的容量权重无法反映块布局。
            const osd_stat = osd_stats[osd];
            // 有统计且上报了非零数据块大小时按字节比较，缺报本身不触发删除。
            if (osd_stat && (osd_stat.data_block_size && osd_stat.data_block_size != block_size ||
                // 已上报的位图粒度也必须与池要求的每位覆盖字节数一致。
                osd_stat.bitmap_granularity && osd_stat.bitmap_granularity != bitmap_granularity ||
                // 只支持小写入立即提交的设备无法满足所有写入都立即提交的池。
                osd_stat.immediate_commit == 'small' && immediate_commit == 'all' ||
                // 禁用立即提交的设备只适用于同样要求 none 的池。
                osd_stat.immediate_commit == 'none' && immediate_commit != 'none'))
            {
                // 任一不兼容条件成立就移出池索引，不再交给故障域折叠和优化。
                delete orig_tree[osd];
            }
        }
    }
}

// 从在线设备中取得主节点优选集合，最终选择还要与具体 PG 的成员列表求交。
function get_affinity_osds(pool_cfg, up_osds, osd_tree)
{
    // 没有亲和偏好时直接复用在线映射，所有在线成员享有相同的标签优先级。
    let aff_osds = up_osds;
    // 指定偏好后单独筛选，保留完整在线集合供选主失败时回退。
    if (pool_cfg.primary_affinity_tags)
    {
        // 只为在线编号取回带标签的拓扑节点，另建映射承受后续删除。
        aff_osds = Object.keys(up_osds).reduce((a, c) => { a[c] = osd_tree[c]; return a; }, {});
        // 沿用全部标签都要匹配的条件，缺少任一亲和标签就失去优先资格。
        filter_osds_by_tags(aff_osds, pool_cfg.primary_affinity_tags);
        // 将通过筛选的节点逐个转换回选主逻辑使用的成员标记。
        for (const osd in aff_osds)
        {
            // 仅替换新映射中的值，原拓扑仍保留设备的权重和标签。
            aff_osds[osd] = true;
        }
    }
    // 优选集合允许为空，pick_primary 会继续尝试该 PG 中的其他在线成员。
    return aff_osds;
}

module.exports = {
    get_osd_tree,
    make_hier_tree,
    filter_osds_by_root_node,
    filter_osds_by_tags,
    filter_osds_by_block_layout,
    get_affinity_osds,
};
