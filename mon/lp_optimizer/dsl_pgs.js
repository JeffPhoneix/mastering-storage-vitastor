// 各位置从符合拓扑规则的节点中按哈希选出一个候选。
const { select_murmur3 } = require('./murmur3.js');

// 无法选出节点的槽位用 Z 表示，保存 PG 配置时再转换为 0。
const NO_OSD = 'Z';

// 让优化器用同一份拓扑和位置规则生成新组合、复核已有组合。
class RuleCombinator
{
    // 为当前池建立一次节点索引，供多轮采样和位置校验复用。
    constructor(osd_tree, rules, max_combinations, ordered)
    {
        // 排除调用方的虚拟根，由索引函数重建根和各节点的祖先层级。
        this.osd_tree = index_tree(Object.values(osd_tree).filter(o => o.id));
        // 数组下标对应 PG 槽位，每个槽位可同时受多条层级规则约束。
        this.rules = rules;
        // 记录覆盖首节点之外的额外采样轮数，重复结果也占用轮次。
        this.max_combinations = max_combinations;
        // 只有显式传入真值才保留采样时的槽位顺序。
        this.ordered = ordered;
    }

    // 返回以 PG 变量名为键的候选表，供优化器构造容量约束。
    random_combinations()
    {
        // 用当前池的规则和采样预算生成一批去重后的设备组合。
        return random_custom_combinations(this.osd_tree, this.rules, this.max_combinations, this.ordered);
    }

    // 从旧布局或轮换方案中筛出仍满足逐位置规则的 PG。
    check_combinations(pgs)
    {
        // 校验时沿用输入顺序，使位置引用指向调用方实际提供的槽位。
        return check_custom_combinations(this.osd_tree, this.rules, pgs);
    }
}

// Convert alternative "level-index" format to rules
// level_index = { [level: string]: string | string[] }
// level_sequence = optional, levels from upper to lower, i.e. [ 'dc', 'host' ]
// Example: level_index = { dc: "112233", host: "ABCDEF" }
// 把各层的分组标记转换成引用先前槽位的相等或排斥条件。
function parse_level_indexes(level_index, level_sequence)
{
    // 同一个槽位在不同层生成的约束汇入同一个规则数组。
    const rules = [];
    // 按层记录各标记第一次出现的位置。
    const lvl_first = {};
    // 每层独立解释分组标记，避免不同层使用相同字符时相互影响。
    for (const level in level_index)
    {
        // 标记序列的第 i 项描述该层对第 i 个槽位的分组要求。
        const idx = level_index[level];
        // 为本层涉及的所有位置补齐容器，保留之前层级写入的约束。
        while (rules.length < idx.length)
        {
            // 空数组允许该槽位在尚无约束时任选节点。
            rules.push([]);
        }
        // 每组只需保留一个代表位置，后续相同标记都引用它。
        const seen = {};
        // 从左到右生成规则，确保引用的槽位已经出现。
        for (let i = 0; i < idx.length; i++)
        {
            // 新标记需要与此前所有分组在这一层分开。
            if (!seen[idx[i]])
            {
                // 取出已出现各组的代表位置，作为本次排斥列表。
                const other = Object.values(seen);
                // 第一个分组没有需要避开的节点。
                if (other.length)
                {
                    // 要求本槽位的层级节点与所有已知代表都不同。
                    rules[i].push([ level, '!=', other ]);
                }
                // 规则引用从 1 开始，数组下标需加一。
                seen[idx[i]] = i+1;
            }
            else
            {
                // 重复标记要求落到首次出现该标记的同一层级节点。
                rules[i].push([ level, '=', seen[idx[i]] ]);
            }
        }
        // 保存本层的代表位置表，下一层重新建立独立的分组关系。
        lvl_first[level] = seen;
    }
    // 只有调用方提供从上到下的层级顺序时才能推导冗余排斥条件。
    if (level_sequence)
    {
        // Prune useless rules for the sake of prettiness
        // For simplicity, call "upper" level DC and "lower" level host
        // 将层级名称映射到顺序下标，便于判断规则是否位于当前层之下。
        const level_prio = Object.keys(level_sequence).reduce((a, c) => { a[level_sequence[c]] = c; return a; }, {});
        // 最底层没有可继续精简的下级约束。
        for (let upper_i = 0; upper_i < level_sequence.length-1; upper_i++)
        {
            // 用这一层的分组差异判断哪些槽位必然位于不同子树。
            const upper_level = level_sequence[upper_i];
            // 分别计算每个槽位可以省略的下层排斥引用。
            for (let i = 0; i < rules.length; i++)
            {
                // 键使用规则中的位置编号，便于直接过滤引用列表。
                const noteq = {};
                // 对照当前槽位与本层所有位置的分组标记。
                for (let k = 0; k < level_index[upper_level].length; k++)
                {
                    // If upper_level[x] is different from upper_level[y]
                    // then lower_level[x] is also different from lower_level[y]
                    // 上层标记不同意味着两者不可能共享同一棵下级子树。
                    if (level_index[upper_level][k] != level_index[upper_level][i])
                    {
                        // 记下已由上层隔开的引用编号。
                        noteq[k+1] = true;
                    }
                }
                // 就地缩短当前槽位的排斥列表。
                for (let j = 0; j < rules[i].length; j++)
                {
                    // 只精简顺序已知且位于下层的不等规则，保留相等要求。
                    if (level_prio[rules[i][j][0]] != null && level_prio[rules[i][j][0]] > upper_i && rules[i][j][1] == '!=')
                    {
                        // 留下仍须在下层显式区分的其他位置。
                        rules[i][j][2] = rules[i][j][2].filter(other_host => !noteq[other_host]);
                        // 引用全被上层覆盖时，整条排斥规则已无约束作用。
                        if (!rules[i][j][2].length)
                        {
                            // 删除后回退游标，下一轮继续检查移到此处的规则。
                            rules[i].splice(j--, 1);
                        }
                    }
                }
            }
        }
    }
    // 返回按 PG 槽位排列的条件，供折叠和候选筛选共同使用。
    return rules;
}

// Parse rules in DSL format
// dsl := item | item ("\n" | ",") items
// item := "any" | rules
// rules := rule | rule rules
// rule := level operator arg
// level := /\w+/
// operator := "!=" | "=" | ">" | "?="
// arg := value | "(" values ")"
// values := value | value "," values
// value := item_ref | constant_id
// item_ref := /\d+/
// constant_id := /"([^"]+)"/
//
// Output: [ level, operator, value ][][]
// 校验数字参数能否引用已经选过的槽位，错误位置沿用原文偏移。
function parse_pg_dsl_ref(token, positions, pos)
{
    // 将未加引号的数字转换成位置编号。
    const n = Number(token);
    // 拒绝负数及无法精确表示的整数，避免引用落到错误位置。
    if (!Number.isSafeInteger(n) || n < 0)
    {
        // 将出错参数的起始偏移交给池配置校验层报告。
        throw new Error('Level reference must be a positive integer (refs count from 1) at '+pos);
    }
    // 第一个可引用位置为 1，零不能作为槽位编号。
    else if (!n)
    {
        throw new Error('Level reference cannot be 0 (refs count from 1) at '+pos);
    }
    // 当前位置已经计入数组长度，等于该长度也会形成自引用。
    else if (n >= positions.length)
    {
        // positions includes the current item, so only items before it are allowed
        // 采样时当前及后续位置尚未确定，无法读取它们的层级。
        throw new Error('Forward references are forbidden at '+pos);
    }
    // 保留从 1 开始的编号，筛选时再换算成数组下标。
    return n;
}

// 将池的原始放置表达式解析成逐槽位规则，语法错误抛给配置校验方。
function parse_pg_dsl(text)
{
    // 提取识别到的词、运算符和分隔符，同时保留其在原字符串中的偏移。
    const tokens = [ ...text.matchAll(/\w+|!=|\?=|[>=\-\(\),\n]|"([^\"]+)"/g) ].map(t => [ t[0], t.index ]);
    // 即使首项没有约束，也为第一个槽位保留规则数组。
    let positions = [ [] ];
    // 当前数组直接挂在位置表中，追加条件即可更新该槽位。
    let rules = positions[0];
    // 每个分支按实际消耗的词数推进游标，列表会一次读取多个参数。
    for (let i = 0; i < tokens.length; )
    {
        // 列表之外的换行或逗号切换到下一槽位。
        if (tokens[i][0] === '\n' || tokens[i][0] === ',')
        {
            // 新位置独立累积条件，避免继续改写上一个位置。
            rules = [];
            // 先登记当前槽位，使引用校验能识别自引用。
            positions.push(rules);
            i++;
        }
        // any 只有独占当前项时才表示该位置没有筛选条件。
        else if (!rules.length && tokens[i][0] === 'any' && (i == tokens.length-1 || tokens[i+1][0] === ',' || tokens[i+1][0] === '\n'))
        {
            // 消耗占位词并保留空规则集。
            i++;
        }
        else
        {
            // 一条条件必须从层级名开始，不能直接从运算符或列表开始。
            if (!/^\w/.exec(tokens[i][0]))
            {
                throw new Error('Unexpected '+tokens[i][0]+' at '+tokens[i][1]+' (level name expected)');
            }
            // 尾部不足三个词时无法组成层级、运算符和参数。
            if (i > tokens.length-3)
            {
                throw new Error('Unexpected EOF (operator and value expected)');
            }
            // 运算符位置出现普通单词或槽位分隔符时立即报告缺失。
            if (/^\w/.exec(tokens[i+1][0]) || tokens[i+1][0] === ',' || tokens[i+1][0] === '\n')
            {
                throw new Error('Unexpected '+tokens[i+1][0]+' at '+tokens[i+1][1]+' (operator expected)');
            }
            // 参数须从普通标识符、带引号的常量或左括号开始。
            if (!/^[\w"(]/.exec(tokens[i+2][0])) // "
            {
                throw new Error('Unexpected '+tokens[i+2][0]+' at '+tokens[i+2][1]+' (id, round brace, number or node ID expected)');
            }
            // 先保存规则三元组，再按参数类型改写第三项。
            let rule = [ tokens[i][0], tokens[i+1][0], tokens[i+2][0] ];
            // 游标越过三元组，若第三项是左括号则从首个列表元素继续。
            i += 3;
            // 引号使纯数字也能作为固定节点名使用。
            if (rule[2][0] == '"')
            {
                // 去掉两端引号，用对象将节点常量与数字引用区分开。
                rule[2] = { id: rule[2].substr(1, rule[2].length-2) };
            }
            // 括号参数允许同一条件引用多个位置或节点。
            else if (rule[2] === '(')
            {
                // 用参数数组替换左括号，持续收集元素直到右括号。
                rule[2] = [];
                // eslint-disable-next-line no-constant-condition
                while (true)
                {
                    // 输入耗尽仍未闭合列表时终止整条表达式的解析。
                    if (i > tokens.length-1)
                    {
                        throw new Error('Unexpected EOF (expected list and a closing round brace)');
                    }
                    // 括号内逗号只分隔参数，不增加 PG 槽位。
                    if (tokens[i][0] === ',')
                    {
                        i++;
                    }
                    // 消耗右括号后回到外层，继续读取同一槽位的其他条件。
                    else if (tokens[i][0] === ')')
                    {
                        i++;
                        break;
                    }
                    // 列表中的引号同样强制按节点常量解释。
                    else if (tokens[i][0][0] === '"')
                    {
                        // 保存去掉引号的节点标识，供筛选时直接比较。
                        rule[2].push({ id: tokens[i][0].substr(1, tokens[i][0].length-2) });
                        i++;
                    }
                    // 未带引号的纯数字指向之前的槽位。
                    else if (/^\d+$/.exec(tokens[i][0]))
                    {
                        // 逐项验证引用范围，出错时定位到该列表元素。
                        rule[2].push(parse_pg_dsl_ref(tokens[i][0], positions, tokens[i][1]));
                        i++;
                    }
                    // 其余非单词符号不能充当节点名，也不允许嵌套列表。
                    else if (!/^\w/.exec(tokens[i][0]))
                    {
                        throw new Error('Unexpected '+tokens[i][0]+' at '+tokens[i][1]+' (number or node ID expected)');
                    }
                    else
                    {
                        // 普通名称直接作为固定节点标识加入比较集合。
                        rule[2].push({ id: tokens[i][0] });
                        i++;
                    }
                }
            }
            // 单个非数字参数按固定节点名解释。
            else if (!/^\d+$/.exec(rule[2]))
            {
                // 统一常量的对象形式，使筛选器无需再次解析文本。
                rule[2] = { id: rule[2] };
            }
            else
            {
                // 单个数字也必须指向前面的槽位，偏移取刚读过的参数。
                rule[2] = parse_pg_dsl_ref(rule[2], positions, tokens[i-1][1]);
            }
            // 按书写顺序追加条件，后续筛选将在前一条结果上继续。
            rules.push(rule);
        }
    }
    // 返回所有槽位，包括 any 或分隔符产生的空规则集。
    return positions;
}

// osd_tree = index_tree() output
// levels = { string: number }
// rules = [ level, operator, value ][][]
//   level = string
//   operator = '=' | '!=' | '>' | '?='
//   value = number|number[] | { id: string|string[] }
// examples:
// 1) simple 3 replicas with failure_domain=host:
//    [ [], [ [ 'host', '!=', 1 ] ], [ [ 'host', '!=', [ 1, 2 ] ] ] ]
//    in DSL form: any, host!=1, host!=(1,2)
// 2) EC 4+2 in 3 DC:
//    [ [], [ [ 'dc', '=', 1 ], [ 'host', '!=', 1 ] ],
//      [ 'dc', '!=', 1 ], [ [ 'dc', '=', 3 ], [ 'host', '!=', 3 ] ],
//      [ 'dc', '!=', [ 1, 3 ] ], [ [ 'dc', '=', 5 ], [ 'host', '!=', 5 ] ] ]
//    in DSL form: any, dc=1 host!=1, dc!=1, dc=3 host!=3, dc!=(1,3), dc=5 host!=5
// 3) 1 replica in fixed DC + 2 in random DCs:
//    [ [ [ 'dc', '=', { id: 'meow' } ] ], [ [ 'dc', '!=', 1 ] ], [ [ 'dc', '!=', [ 1, 2 ] ] ] ]
//    in DSL form: dc=meow, dc!=1, dc!=(1,2)
// 4) 2 replicas in each DC (almost the same as (2)):
//    DSL: any, dc=1 host!=1, dc!=1, dc=3 host!=3
// Alternative simpler way to specify rules would be: [ DC: 112233 HOST: 123456 ]
// 先遍历可用首节点，再追加哈希采样，最终保留有效槽位最多的候选。
function random_custom_combinations(osd_tree, rules, count, ordered)
{
    // 用完整的设备序列构造优化变量名，相同序列只保留一份。
    const r = {};
    // 第一位置没有前序引用，筛选结果可在所有采样轮次中复用。
    const first = filter_tree_by_rules(osd_tree, rules[0], []);
    // 记录两阶段实际达到的最大非空槽位数。
    let max_size = 0;
    // All combinations for the first item (usually "any") to try to include each OSD at least once
    // 让每个符合首位置约束的叶子都获得一次组建 PG 的机会。
    for (const f of first)
    {
        // 保留完整节点对象，后续位置需要查询其祖先层级。
        const selected = [ f ];
        // 固定首项后依次选择余下位置，已选前缀决定下一步约束。
        for (let i = 1; i < rules.length; i++)
        {
            // 将当前规则中的位置引用解析为已选节点所属的故障域。
            const filtered = filter_tree_by_rules(osd_tree, rules[i], selected);
            // 按首项编号和候选名称比较哈希，折叠节点优先使用原名称。
            const idx = select_murmur3(filtered.length, i => 'p:'+f.id+':'+(filtered[i].name || filtered[i].id));
            // 无解时留下带空层级表的占位节点，使后续引用仍能按位置读取。
            selected.push(idx == null ? { levels: {}, id: null } : filtered[idx]);
        }
        // 只统计选中真实编号的位置，空槽不增加候选宽度。
        const size = selected.filter(s => s.id !== null).length;
        // 更新最终淘汰较短组合所用的宽度门槛。
        max_size = max_size < size ? size : max_size;
        // 将选中节点转换为整数编号，空位置保留优化器识别的 Z。
        const pg = selected.map(s => s.id === null ? NO_OSD : (0|s.id));
        // 未要求保留位置时，先按默认字符串顺序排列再生成组合键。
        if (!ordered)
            pg.sort();
        // 同一组合再次出现时覆盖旧值，不重复创建优化变量。
        r['pg_'+pg.join('_')] = pg;
    }
    // Pseudo-random selection
    // 每轮更换哈希输入，采样次数与最终不同组合的数量可以不同。
    for (let n = 0; n < count; n++)
    {
        // 每次从空前缀重新选择，避免沿用上一轮的故障域。
        const selected = [];
        // 按规则数组的顺序为本轮每个槽位选择节点。
        for (const item_rules of rules)
        {
            // 首项复用预筛选结果，其余位置根据本轮前缀重新筛选。
            const filtered = selected.length ? filter_tree_by_rules(osd_tree, item_rules, selected) : first;
            // 轮次参与哈希，使同一候选集合在不同轮次有机会选出不同节点。
            const idx = select_murmur3(filtered.length, i => n+':'+(filtered[i].name || filtered[i].id));
            // 空集合也占一个槽位，避免错移后续数字引用。
            selected.push(idx == null ? { levels: {}, id: null } : filtered[idx]);
        }
        // 本轮有效宽度只包括实际取得节点的槽位。
        const size = selected.filter(s => s.id !== null).length;
        // 追加采样可能找到比首节点遍历阶段更完整的布局。
        max_size = max_size < size ? size : max_size;
        // 统一两阶段的编号和缺位表示，便于合并候选表。
        const pg = selected.map(s => s.id === null ? NO_OSD : (0|s.id));
        // 无序模式下用相同排序规则合并不同选择顺序。
        if (!ordered)
            pg.sort();
        // 与覆盖阶段共享键空间，重复采样不会增加变量数量。
        r['pg_'+pg.join('_')] = pg;
    }
    // Exclude PGs with less successful selections than maximum
    // 两阶段结束后再统一比较，避免早期较短组合留在结果中。
    for (const k in r)
    {
        // 只与实际采到的最大宽度比较，域不足时仍可保留含 Z 的组合。
        if (r[k].filter(s => s !== NO_OSD).length < max_size)
        {
            // 排除缺位更多的方案，使优化器使用同一有效宽度。
            delete r[k];
        }
    }
    // 返回筛选后的变量表，具体采用次数由后续优化决定。
    return r;
}

// 将一个槽位的条件逐条应用到拓扑，返回当前可选的叶子节点。
function filter_tree_by_rules(osd_tree, rules, selected)
{
    // 起始数组直接引用虚拟根的孩子，首次原位展开也会改变索引中的数组。
    let cur = osd_tree[''].children;
    // 每条规则只在上一条留下的节点中继续筛选。
    for (const rule of rules)
    {
        // 单值和列表统一为数组，固定节点取 id，位置引用取已选节点对应层的编号。
        const val = (rule[2] instanceof Array ? rule[2] : [ rule[2] ])
            .map(v => v instanceof Object ? v.id : selected[v-1].levels[rule[0]]);
        // 分开保存满足条件的节点和仅在软约束无匹配时可用的节点。
        let preferred = [], other = [];
        // 遍历期间可能插入下级节点，循环长度随展开结果变化。
        for (let i = 0; i < cur.length; i++)
        {
            // 当前对象可能是整棵可选子树，也可能已是叶子。
            const item = cur[i];
            // 从自身或祖先继承的层级表取得本条规则要比较的节点。
            const level_id = item.levels[rule[0]];
            // 已知目标层级时直接判断整棵子树是否符合要求。
            if (level_id)
            {
                // 大于条件排除任一不大于的比较，相等要求全部匹配，不等要求全部避开。
                if (rule[1] == '>' && val.filter(v => level_id <= v).length == 0 ||
                    (rule[1] == '=' || rule[1] == '?=') && val.filter(v => level_id != v).length == 0 ||
                    rule[1] == '!=' && val.filter(v => level_id == v).length == 0)
                {
                    // Include
                    // 完全匹配的节点进入下一条规则的首选集合。
                    preferred.push(item);
                }
                // 只有软相等允许保留不匹配节点，硬条件失败直接淘汰。
                else if (rule[1] == '?=' && val.filter(v => level_id != v).length > 0)
                {
                    // Non-preferred
                    // 暂存备选节点，等待确认本轮是否存在首选项。
                    other.push(item);
                }
            }
            // 当前路径尚未经过目标层级时，继续向有孩子的节点下探。
            else if (item.children)
            {
                // Descend
                // 把孩子接到当前游标之后，让下一轮立即检查下一层。
                cur.splice(i+1, 0, ...item.children);
            }
        }
        // 只要本条规则有首选命中就舍弃备选，后续规则不会回溯。
        cur = preferred.length ? preferred : other;
    }
    // Get leaf items
    // 所有约束用完后，把入选的中间层节点继续展开到叶子。
    for (let i = 0; i < cur.length; i++)
    {
        // 仍有孩子的节点不能直接作为最终设备候选。
        if (cur[i].children)
        {
            // Descend
            // 用子节点替换父节点，空孩子数组会使该项消失。
            cur.splice(i, 1, ...cur[i].children);
            // 抵消循环自增，继续处理刚移入当前位置的节点。
            i--;
        }
    }
    // 空数组表示该位置在当前选择前缀下没有可用叶子。
    return cur;
}

// Convert from
// node_list = { id: string|number, name?: string, level: string, size?: number, parent?: string|number }[]
// to
// node_tree = { [node_id]: { id, name?, level, size?, parent?, children?: child_node[], levels: { [level]: id, ... } } }
// 从平铺节点建立按编号访问的树，并缓存每个节点所属的各级故障域。
function index_tree(node_list)
{
    // 空字符串代表虚拟根，接收没有可用父节点的顶层对象。
    const tree = { '': { children: [], levels: {} } };
    // 先登记全部编号，使父子关系不依赖输入顺序。
    for (const node of node_list)
    {
        // 复制节点并单独建立层级表，避免写回输入节点的祖先信息。
        tree[node.id] = { ...node, levels: {} };
        // 丢弃旧孩子引用，后续只连接本次索引中的节点副本。
        delete tree[node.id].children;
    }
    // 第二遍按父编号连接已登记的节点。
    for (const node of node_list)
    {
        // 父节点未提供或已被池筛选移除时，将当前节点挂到虚拟根。
        const parent_id = node.parent && tree[node.parent] ? node.parent : '';
        // 只有实际接收孩子的父节点才需要孩子数组。
        tree[parent_id].children = tree[parent_id].children || [];
        // 树路径与编号索引共享同一个节点对象。
        tree[parent_id].children.push(tree[node.id]);
    }
    // 复制根节点列表作为遍历队列，传播层级时保留原树连接。
    const cur = [ ...tree[''].children ];
    // 先补齐父节点的路径，再把路径传给孩子。
    for (let i = 0; i < cur.length; i++)
    {
        // 当前节点也属于自身所在层，规则可以直接引用这一层。
        cur[i].levels[cur[i].level] = cur[i].id;
        // 叶子已取得完整路径，无须继续传播。
        if (cur[i].children)
        {
            // 每个孩子都继承同一条父级路径。
            for (const child of cur[i].children)
            {
                // 为孩子建立独立层级对象，保留其已有的同名层级值。
                child.levels = { ...cur[i].levels, ...child.levels };
            }
            // 已处理的父节点退出队列，换入待补充自身层级的孩子。
            cur.splice(i, 1, ...cur[i].children);
            // 重新访问替换位置，避免跳过第一个孩子。
            i--;
        }
    }
    // 生成器从虚拟根遍历，校验器可按设备编号直接查找同一批节点。
    return tree;
}

// selection = id[]
// osd_tree = index_tree output
// rules = parse_pg_dsl output
// 按输入槽位顺序复核每组设备，只返回逐项通过规则的原组合。
function check_custom_combinations(osd_tree, rules, pgs)
{
    // 收集可以继续参与优化或位置轮换的组合。
    const res = [];
    // 一个位置不合法即可跳到下一组，无需检查剩余位置。
    skip_pg: for (const pg of pgs)
    {
        // 把旧编号还原为当前拓扑对象，已移除设备和缺位标记查不到时记为 null。
        let selected = pg.map(id => osd_tree[id] || null);
        // 逐个规则位置验证输入设备是否仍属于允许集合。
        for (let i = 0; i < rules.length; i++)
        {
            // 用输入组合中先前槽位的层级重新计算本位置可选的叶子。
            const filtered = filter_tree_by_rules(osd_tree, rules[i], selected);
            // 缺失节点在有候选时直接拒绝，候选为空时也找不到匹配编号。
            if (selected[i] === null && filtered.length ||
                !filtered.filter(ok => selected[i].id === ok.id).length)
            {
                // 整组失效，不把部分匹配的布局交给优化器复用。
                continue skip_pg;
            }
        }
        // 所有规则位置均命中时保留原数组及其顺序。
        res.push(pg);
    }
    // 调用方可通过结果长度判断轮换是否可行或旧组合是否全部有效。
    return res;
}

module.exports = {
    RuleCombinator,
    NO_OSD,

    index_tree,
    parse_level_indexes,
    parse_pg_dsl,
    random_custom_combinations,
    check_custom_combinations,
};
