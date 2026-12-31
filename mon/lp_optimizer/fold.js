// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

// Extract OSDs from the lowest affected tree level into a separate (flat) map
// to run PG optimisation on failure domains instead of individual OSDs
//
// node_list = same input as for index_tree()
// rules = [ level, operator, value ][][]
// returns { nodes: new_node_list, leaves: { new_folded_node_id: [ extracted_leaf_nodes... ] } }
// 逐层合并规则无需区分的叶子，保留优化后的编号到真实设备的映射。
function fold_failure_domains(node_list, rules, max_prev_osd = 0)
{
    // 记录放置规则直接引用的层级，折叠不能吞掉这些层的节点。
    const interest = {};
    // 汇总所有槽位的约束，任一位置需要的层级都必须保留。
    for (const level_rules of rules)
    {
        // 折叠只关心规则作用在哪一层，无须解释运算符和比较值。
        for (const rule of level_rules)
            // 三元组首项是层级名，重复引用只登记一次。
            interest[rule[0]] = true;
    }
    // 按整数转换后的节点编号寻找当前拓扑使用的最大值。
    const max_numeric_id = node_list.reduce((a, c) => a < (0|c.id) ? (0|c.id) : a, 0);
    // 也避开已离开当前拓扑但仍出现在旧 PG 中的设备编号。
    let next_id = Math.max(max_numeric_id, max_prev_osd);
    // 用独立的编号表维护本轮拓扑，替换节点时无需改写输入列表。
    const node_map = node_list.reduce((a, c) => { a[c.id||''] = c; return a; }, {});
    // 用临时编号查原节点名，识别已经合并过的子树。
    const old_ids_by_new = {};
    // 每个最终临时编号对应一组可在展开阶段重新分配的原始叶子。
    const extracted_nodes = {};
    // 先执行一轮，之后只有拓扑确实缩小时才继续。
    let folded = true;
    // 下层折叠会使上层成为新的叶子集合，直到没有父节点可合并。
    while (folded)
    {
        // 每轮重新建立父节点到直接孩子的映射，反映上一轮删除的节点。
        const per_parent = {};
        // 只遍历仍在工作拓扑中的节点，已提取叶子不再参加分组。
        for (const node_id in node_map)
        {
            // 当前节点可能是原始叶子，也可能代表上一轮合并的整棵子树。
            const node = node_map[node_id];
            // 没有父编号的顶层节点统一归到空字符串代表的虚拟根。
            const p = node.parent || '';
            // 首次看到这个父编号时为其建立本轮孩子列表。
            per_parent[p] = per_parent[p]||[];
            // 按直接父子关系分组，后面据此判断孩子是否仍有下级。
            per_parent[p].push(node);
        }
        // 默认本轮结束后停止，成功合并任意一组才重新置位。
        folded = false;
        // 针对每组兄弟节点判断能否用一个带总权重的父节点替代。
        for (const node_id in per_parent)
        {
            // 排除虚拟根，且每个孩子都必须没有下级并且所在层未被规则引用。
            const fold_node = node_id !== '' && per_parent[node_id].length > 0 && per_parent[node_id].filter(child => per_parent[child.id||''] || interest[child.level]).length == 0;
            // 只有整组孩子都可隐藏时才替换父节点，避免丢失部分层级约束。
            if (fold_node)
            {
                // 保留父节点原有的层级和上级关系，供后续重建拓扑。
                const old_node = node_map[node_id];
                // 从当前和历史最大编号之后分配一个新的优化节点编号。
                const new_id = ++next_id;
                // 让父节点以数字编号和聚合容量参与后面的设备权重计算。
                node_map[new_id] = {
                    // 继承原父节点的拓扑属性，使上一级仍能识别其所属位置。
                    ...old_node,
                    // 用新编号替代原先可能是字符串的故障域标识。
                    id: new_id,
                    // 另存原域名，使候选哈希可使用该名称。
                    name: node_id, // for use in murmur3 hashes
                    // 汇总直接孩子的加权容量，缺失或无法转成数值的容量按零计。
                    size: per_parent[node_id].reduce((a, c) => a + (Number(c.size)||0), 0),
                };
                // 移除旧编号，防止同一父节点在工作拓扑中出现两次。
                delete node_map[node_id];
                // 标记新节点已折叠，下一层合并时须取出它保存的真实叶子。
                old_ids_by_new[new_id] = node_id;
                // 为本次合并建立独立的原始叶子列表。
                extracted_nodes[new_id] = [];
                // 将每个孩子贡献的真实设备收拢到新的临时编号下。
                for (const child of per_parent[node_id])
                {
                    // 已折叠的孩子只代表一组设备，不能把临时编号当成最终设备。
                    if (old_ids_by_new[child.id])
                    {
                        // 直接并入下层保存的叶子，让展开阶段只需查一次映射。
                        extracted_nodes[new_id].push(...extracted_nodes[child.id]);
                        // 叶子归属已上移，删除不会再出现在优化结果中的中间映射。
                        delete extracted_nodes[child.id];
                    }
                    else
                        // 尚未折叠的叶子直接保留原编号和容量。
                        extracted_nodes[new_id].push(child);
                    // 孩子的容量已并入父节点，从优化拓扑移除以免重复计算。
                    delete node_map[child.id];
                }
                // 本轮改变了父子关系，下一轮需要重新检查更高层。
                folded = true;
            }
        }
    }
    // nodes 用于生成候选，leaves 同时用于折叠历史布局和展开求解结果。
    return { nodes: Object.values(node_map), leaves: extracted_nodes };
}

// Distribute PGs mapped to "folded" nodes to individual OSDs according to their weights
// folded_pgs = optimize_result.int_pgs before folding
// prev_pgs = optional previous PGs from optimize_change() input
// extracted_nodes = output from fold_failure_domains
// 按每个折叠域的出现顺序，将求解得到的槽位重新分配给真实设备。
function unfold_failure_domains(folded_pgs, prev_pgs, extracted_nodes)
{
    // 每个临时编号单独保存容量、旧成员、分配结果和回填游标。
    const maps = {};
    // 跟踪是否有折叠映射，空映射可以直接复用求解结果。
    let found = false;
    // 逐域准备分配状态，设备只能在所属折叠域内竞争槽位。
    for (const new_id in extracted_nodes)
    {
        // 以真实设备编号为键收集该域内部的容量比例。
        const weights = {};
        // 遍历合并时保存的原始叶子，恢复各设备独立权重。
        for (const sub_node of extracted_nodes[new_id])
        {
            // 沿用折叠前的加权容量，后续按域内总量归一化。
            weights[sub_node.id] = sub_node.size;
        }
        // prev 和 next 的下标均表示该域第几次出现，pos 从首项开始回填。
        maps[new_id] = { weights, prev: [], next: [], pos: 0 };
        // 已有需要展开的域，后面必须扫描求解结果。
        found = true;
    }
    // 没有任何临时编号时无需重建 PG 数组。
    if (!found)
    {
        // 原样返回输入对象，未折叠的成员保持不变。
        return folded_pgs;
    }
    // 按新布局的 PG 下标收集旧成员，回填时必须保持相同遍历顺序。
    for (let i = 0; i < folded_pgs.length; i++)
    {
        // 逐槽对照旧布局，保留尽可能多的原位置归属。
        for (let j = 0; j < folded_pgs[i].length; j++)
        {
            // 只有新布局选中临时编号的槽位才参加域内再分配。
            if (maps[folded_pgs[i][j]])
            {
                // 记下相同 PG 和槽位的旧设备，没有历史成员时用 0 占位。
                maps[folded_pgs[i][j]].prev.push(prev_pgs && prev_pgs[i] && prev_pgs[i][j] || 0);
            }
        }
    }
    // 各域的出现次数已经确定，可独立按域内权重分配。
    for (const new_id in maps)
    {
        // 以旧成员为起点调整槽位归属，返回与出现序列等长的设备数组。
        maps[new_id].next = adjust_distribution(maps[new_id].weights, maps[new_id].prev);
    }
    // 单独构造真实设备布局，保留输入的折叠结果。
    const mapped_pgs = [];
    // 再按收集旧成员时的 PG 顺序逐组还原。
    for (let i = 0; i < folded_pgs.length; i++)
    {
        // 每遇到一个临时编号就消费其下一项，真实设备和缺位标记直接透传。
        mapped_pgs.push(folded_pgs[i].map(osd => (maps[osd] ? maps[osd].next[maps[osd].pos++] : osd)));
    }
    // 将展开的成员数组交回池生成器计算真实设备上的容量分布。
    return mapped_pgs;
}

// Return the new array of items re-distributed as close as possible to weights in wanted_weights
// wanted_weights = { [key]: weight }
// cur_items = key[]
// 在固定槽位总数下按设备权重调整旧归属，只为改善分布而额外移动位置。
function adjust_distribution(wanted_weights, cur_items)
{
    // 每个设备保存目标出现次数和当前占用的槽位下标列表。
    const item_map = {};
    // 先按旧设备反查其占用的位置，后续迁移只需移动下标。
    for (let i = 0; i < cur_items.length; i++)
    {
        // 这里也可能读到未分配的 0 或已经不属于该域的旧设备。
        const item = cur_items[i];
        // 旧成员默认目标为零，只有仍有正权重的设备才能重新获得配额。
        item_map[item] = (item_map[item] || { target: 0, cur: [] });
        // 保留位置索引，最终可按原出现顺序重建结果。
        item_map[item].cur.push(i);
    }
    // 用该折叠域内所有设备的权重之和作为分配比例的分母。
    let total_weight = 0;
    // 新增设备即使从未出现在旧布局中也要计入总容量。
    for (const item in wanted_weights)
    {
        // 将容量转换为数值，无法解析的权重不增加总量。
        total_weight += Number(wanted_weights[item]) || 0;
    }
    // 再遍历一次权重表，为每台可用设备计算目标槽位数。
    for (const item in wanted_weights)
    {
        // 容量占比乘域内出现次数得到浮点目标，暂不取整。
        const weight = wanted_weights[item] / total_weight * cur_items.length;
        // 只有正目标才允许接收槽位，零权重旧成员稍后全部迁出。
        if (weight > 0)
        {
            // 新设备从空位置表开始，已有设备继续保留原槽位。
            item_map[item] = (item_map[item] || { target: 0, cur: [] });
            // 保存未取整目标，迁移时可比较相邻整数分配的误差。
            item_map[item].target = weight;
        }
    }
    // 实际次数减目标次数，负值表示设备还缺槽位，正值表示超额。
    const diff = (item) => (item_map[item].cur.length - item_map[item].target);
    // 建立可接收设备的偏差队列，首尾分别用于补足和迁出。
    const most_underweighted = Object.keys(item_map)
        // 排除失效设备和未分配占位符，防止迁出的槽位又分给它们。
        .filter(item => item_map[item].target > 0)
        // 按偏差升序排列，最缺槽位的设备优先接收。
        .sort((a, b) => diff(a) - diff(b));
    // Items with zero target weight MUST never be selected - remove them
    // and remap each of them to a most underweighted item
    // 无论是否改善误差，都必须先清空目标为零的旧成员。
    for (const item in item_map)
    {
        // 没有获得正配额的成员不能出现在最终分配中。
        if (!item_map[item].target)
        {
            // 暂存原位置列表，以便从设备表删除后继续逐个迁移。
            const prev = item_map[item];
            // 移除无效归属，最终回填只遍历剩下的设备。
            delete item_map[item];
            // 每个旧位置都要重新找到接收者，不能因旧设备退出而丢失槽位。
            for (const idx of prev.cur)
            {
                // 取当前偏差最小的设备，这一步依赖至少一个正目标接收者。
                const move_to = most_underweighted[0];
                // 把原位置交给新设备，其实际出现次数随之增加一。
                item_map[move_to].cur.push(idx);
                // 接收者的偏差增大，重新确定下一次应优先接收的设备。
                move_leftmost(most_underweighted, diff);
            }
        }
    }
    // Other over-weighted items are only moved if it improves the distribution
    // 至少两个可用设备时才有必要比较从队尾向队首转移的收益。
    while (most_underweighted.length > 1)
    {
        // 队首是当前相对目标最缺槽位的设备。
        const first = most_underweighted[0];
        // 队尾是当前相对目标超额最多的设备。
        const last = most_underweighted[most_underweighted.length-1];
        // 读取接收前的偏差，接收一个槽位后该值增加一。
        const first_diff = diff(first);
        // 读取迁出前的偏差，交出一个槽位后该值减少一。
        const last_diff = diff(last);
        // 仅当两台设备的绝对偏差总和严格下降时才改变已有归属。
        if (Math.abs(first_diff+1)+Math.abs(last_diff-1) < Math.abs(first_diff)+Math.abs(last_diff))
        {
            // 从超额设备取出最后一个位置并交给缺额设备，槽位总数不变。
            item_map[first].cur.push(item_map[last].cur.pop());
            // 接收端增加一个位置后，按新偏差向右调整。
            move_leftmost(most_underweighted, diff);
            // 再将队尾按更新后的偏差向左调整，供下一轮选择两端。
            move_rightmost(most_underweighted, diff);
        }
        else
        {
            // 转移无法继续减小误差时停止，避免为相同误差反复换设备。
            break;
        }
    }
    // 分配结果与输入位置数相同，保留每个槽位在域内的出现顺序。
    const new_items = new Array(cur_items.length);
    // 将按设备归集的位置列表重新转换为按位置排列的设备编号。
    for (const item in item_map)
    {
        // 同一设备可能接收多个 PG 的槽位，逐个写回对应下标。
        for (const idx of item_map[item].cur)
        {
            // 对象枚举得到的设备键以字符串形式写入结果。
            new_items[idx] = item;
        }
    }
    // 返回域内完整分配序列，由展开函数按游标依次消费。
    return new_items;
}

// 队首接收槽位后只需向右寻找新位置，原位更新偏差队列。
function move_leftmost(sorted_array, diff)
{
    // Re-sort by moving the leftmost item to the right if it changes position
    // 暂存原队首，移动相邻元素时仍能恢复该设备。
    const first = sorted_array[0];
    // 按更新后的槽位数重新取得接收端偏差。
    const new_diff = diff(first);
    // 从队首开始寻找接收端应当插入的位置。
    let r = 0;
    // 越过偏差更小或相等的设备，让同等缺额的其他设备排在前面。
    while (r < sorted_array.length-1 && diff(sorted_array[r+1]) <= new_diff)
        r++;
    // 仍然位于首位时无需改动数组。
    if (r > 0)
    {
        // 将越过的区间逐项左移，为接收端腾出新位置。
        for (let i = 0; i < r; i++)
            sorted_array[i] = sorted_array[i+1];
        // 把原队首插到新偏差对应的位置。
        sorted_array[r] = first;
    }
}

// 队尾迁出槽位后向左寻找插入点，恢复按偏差升序排列的队列。
function move_rightmost(sorted_array, diff)
{
    // Re-sort by moving the rightmost item to the left if it changes position
    // 保存待重新定位的尾部设备，防止区间移动时覆盖它。
    const last = sorted_array[sorted_array.length-1];
    // 用迁移后的实际次数计算尾部设备的新偏差。
    const new_diff = diff(last);
    // 初始假定该设备仍应排在队尾。
    let r = sorted_array.length-1;
    // 只越过偏差严格更大的前项，遇到相等偏差时停止。
    while (r > 0 && diff(sorted_array[r-1]) > new_diff)
        r--;
    // 插入点离开队尾时才需要搬移其他设备。
    if (r < sorted_array.length-1)
    {
        // 从右向左腾出插入点，避免覆盖尚未搬移的元素。
        for (let i = sorted_array.length-1; i > r; i--)
            sorted_array[i] = sorted_array[i-1];
        // 将原队尾放到偏差较大的设备之前。
        sorted_array[r] = last;
    }
}

// map previous PGs to folded nodes
// 将真实设备组成的历史 PG 转换到当前折叠拓扑的编号空间。
function fold_prev_pgs(pgs, extracted_nodes)
{
    // 建立真实设备到临时编号的反向表，供逐槽转换时直接查询。
    const unmap = {};
    // 每个折叠域可能包含多个原始设备，它们在求解阶段共享一个编号。
    for (const new_id in extracted_nodes)
    {
        // 遍历折叠时保存的真实叶子，包括从更低层合并上来的设备。
        for (const sub_node of extracted_nodes[new_id])
        {
            // 将旧布局中的设备编号关联到当前优化节点。
            unmap[sub_node.id] = new_id;
        }
    }
    // 另建折叠布局，展开时仍需读取原始历史设备。
    const mapped_pgs = [];
    // 按原 PG 下标逐组转换，保持历史位置与求解输入一一对应。
    for (let i = 0; i < pgs.length; i++)
    {
        // 只替换映射命中的设备，未折叠设备、已移除编号和缺位原样保留。
        mapped_pgs.push(pgs[i].map(osd => (unmap[osd] || osd)));
    }
    // 将折叠后的旧组合交给变更优化器计算可复用布局和迁移代价。
    return mapped_pgs;
}

module.exports = {
    fold_failure_domains,
    unfold_failure_domains,
    adjust_distribution,
    fold_prev_pgs,
};
