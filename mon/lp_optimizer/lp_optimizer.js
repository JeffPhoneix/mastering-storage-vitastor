// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

// Data distribution optimizer using linear programming (lp_solve)

// 监控器通过子进程把放置约束交给外部线性规划求解器。
const child_process = require('child_process');

// 故障域不足时用 Z 保留缺失槽位，写入 PG 配置时再转换为 0。
const NO_OSD = 'Z';

// 提交一份放置模型，等输出读完后返回目标值和各组合的求解变量。
async function lp_solve(text)
{
    // 每份模型使用独立进程，输入和输出都属于本次求解。
    const cp = child_process.spawn('lp_solve');
    // 两条输出流分别缓存，finished 记录已读到末尾的流数。
    let stdout = '', stderr = '', finish_cb, finished = 0;
    // 求解结果可能跨多个数据块，拼齐后才能按行识别变量。
    cp.stdout.on('data', buf => stdout += buf.toString());
    // 单独接收诊断输出，避免它混入目标值和变量表。
    cp.stderr.on('data', buf => stderr += buf.toString());
    // 标准输出结束只表明结果流已读完，还要等诊断流结束。
    cp.stdout.on('end', () => finish_cb());
    // 两条流共用完成回调，哪条最后结束都能唤醒等待者。
    cp.stderr.on('end', () => finish_cb());
    // 将目标函数、设备上限和变量约束一次交给求解器。
    cp.stdin.write(text);
    // 关闭输入端，让求解器知道本份模型已经传完。
    cp.stdin.end();
    // 这里等待输出流结束，不检查子进程的退出码。
    await new Promise(ok => (finish_cb = () =>
    {
        // 每个 end 事件为本次求解登记一条已完成的流。
        finished++;
        // 第二条流结束后才允许解析完整的标准输出。
        if (finished == 2)
            ok();
    }));
    // 仅收到空白或诊断信息时，没有可用于分配 PG 的结果。
    if (!stdout.trim())
    {
        // 由初始放置或增量重排入口统一报告求解失败。
        return null;
    }
    // 未识别出目标值时保留默认分数，后续分配直接使用变量表。
    let score = 0;
    // 以模型变量名为键，保留求解器给出的数值文本。
    let vars = {};
    // 逐行区分目标值、变量表标题、失败提示和变量赋值。
    for (const line of stdout.split(/\n/))
    {
        // 两种标题都要跳过，只有目标函数所在行含有分数捕获组。
        let m = /^(^Value of objective function: (-?[\d\.]+)|Actual values of the variables:)\s*$/.exec(line);
        if (m)
        {
            // 变量表标题不改变此前读到的目标值。
            if (m[2])
            {
                // 保存原始分数字符串，避免把目标值当成组合权重。
                score = m[2];
            }
            // 标题行不参与后面的键值拆分。
            continue;
        }
        // 约束无可行解或目标无上界时，都无法据此生成布局。
        else if (/This problem is (infeasible|unbounded)/.exec(line))
        {
            // 即使前面已读到部分变量，也不把它们交给取整阶段。
            return null;
        }
        // 其余行只取前两列，分别作为变量名和权重文本。
        let [ k, v ] = line.trim().split(/\s+/, 2);
        // 忽略缺少数值列的行，字符串形式的零仍会被保留。
        if (v)
        {
            vars[k] = v;
        }
    }
    // 初始模型直接分配组合权重，增量模型还要解释增减变量。
    return { score, vars };
}

// osd_weights = { [id]: weight }
// 在没有可沿用布局时，按设备容量份额求出各候选组合应承担的 PG 数。
async function optimize_initial({ osd_weights, combinator, pg_count, pg_size = 3, pg_minsize = 2, parity_space = 1, ordered = false })
{
    // 缺少目标组数或权重表时无法建立设备份额约束。
    if (!pg_count || !osd_weights)
    {
        return null;
    }
    // 汇总折叠后各节点的容量权重，作为计算每台设备占比的分母。
    const total_weight = Object.values(osd_weights).reduce((a, c) => Number(a) + Number(c), 0);
    // 由组合器按故障域规则采样，后段槽位更耗空间时再扩充轮转排列。
    const all_pgs = Object.values(make_cyclic(combinator.random_combinations(), parity_space));
    // 从设备反查所有占用它的组合变量，便于逐台限制总负载。
    const pg_per_osd = {};
    // 同一个候选组合的权重会同时消耗其各成员的容量份额。
    for (const pg of all_pgs)
    {
        // 逐槽记账，使重复出现的折叠节点也按出现次数承担负载。
        for (let i = 0; i < pg.length; i++)
        {
            const osd = pg[i];
            // 首次遇到该节点时建立它在设备约束左侧的各项。
            pg_per_osd[osd] = pg_per_osd[osd] || [];
            // 从下标 pg_minsize 起乘以额外空间倍率，前面的槽位系数为一。
            pg_per_osd[osd].push((i >= pg_minsize ? parity_space+'*' : '')+"pg_"+pg.join("_"));
        }
    }
    // 候选可能缺少成员，以能放下的最大非空槽位数估算每组负载。
    let pg_effsize = all_pgs.reduce((a, c) => Math.max(a, c.filter(e => e != NO_OSD).length), 0);
    // 将有效槽位折成统一计量单位，后段只计算到目标组宽为止。
    pg_effsize = Math.min(pg_minsize, pg_effsize) + Math.max(0, Math.min(pg_size, pg_effsize) - pg_minsize) * parity_space;
    let lp = '';
    // 在设备上限内最大化各组合权重之和，实际 PG 数留到取整时确定。
    lp += "max: "+all_pgs.map(pg => 'pg_'+pg.join('_')).join(' + ')+";\n";
    // 每个出现在候选中的节点对应一条容量约束。
    for (const osd in pg_per_osd)
    {
        // 空槽仅维持数组位置，没有可分配的设备容量。
        if (osd !== NO_OSD)
        {
            // 按容量比例分摊全池的加权槽位总数，允许上限带小数。
            let osd_pg_count = osd_weights[osd]/total_weight*pg_effsize*pg_count;
            // 全部候选落在该设备上的加权份额不得超过其预算。
            lp += pg_per_osd[osd].join(' + ')+' <= '+osd_pg_count+';\n';
        }
    }
    // 每种候选都可不选，但不能用负权重抵消其他组合的负载。
    for (const pg of all_pgs)
    {
        lp += 'pg_'+pg.join('_')+" >= 0;\n";
    }
    // 用求解器的 sec 声明列出半连续变量，整数 PG 列表另行生成。
    lp += "sec "+all_pgs.map(pg => 'pg_'+pg.join('_')).join(', ')+";\n";
    // 等候本池模型的权重结果，其他池可同时进行各自的求解。
    const lp_result = await lp_solve(lp);
    // 无可用解时终止本池计算，避免将空结果继续展开成物理设备。
    if (!lp_result)
    {
        console.log(lp);
        // 异常沿 generate_pool_pgs 向上传递，本轮不会进入布局应用阶段。
        throw new Error('Problem is infeasible or unbounded - is it a bug?');
    }
    // 将权重分配成目标数量的 PG，非复制池还会尝试轮换重复组合的分片位置。
    const int_pgs = make_int_pgs(lp_result.vars, pg_count, ordered, combinator);
    // 取整会改变每台设备的负载，按实际列表重新估算容量瓶颈。
    const eff = pg_list_space_efficiency(int_pgs, osd_weights, pg_minsize, parity_space);
    const res = {
        // 求解目标值反映模型中的组合权重总和。
        score: lp_result.score,
        // 保留取整前的变量表，键中编码了候选成员顺序。
        weights: lp_result.vars,
        // 每一行对应一个 PG，行内仍可能包含折叠节点编号。
        int_pgs,
        // 每组可承担的有效加权槽位数用于把单份容量折成原始容量。
        pg_effsize,
        // 估算当前布局受最先装满的设备限制时可利用的原始容量。
        space: eff * pg_effsize,
        // 全部设备权重之和供上游计算空间利用率。
        total_space: total_weight,
    };
    // 上游还要展开故障域并按物理设备重新估算容量。
    return res;
}

// 按成员顺序扩充候选，让同一组设备有机会分担不同位置的空间开销。
function make_cyclic(pgs, parity_space)
{
    // 后段槽位更昂贵时才为原候选增加循环排列。
    if (parity_space > 1)
    {
        // 保留已有候选，在同一张以成员序列命名的表中补充排列。
        for (const id in pgs)
        {
            const pg = pgs[id];
            // 原顺序已经在表里，只枚举非零偏移。
            for (let i = 1; i < pg.length; i++)
            {
                // 将前 i 个成员移到尾部，成员数量和相对循环顺序不变。
                const cyclic = [ ...pg.slice(i), ...pg.slice(0, i) ];
                // 相同排列共用一个变量名，此处不再次调用组合器检查位置规则。
                pgs['pg_'+cyclic.join('_')] = cyclic;
            }
        }
    }
    // 返回原候选表，倍率不大于一时表内内容保持不变。
    return pgs;
}

// 原地打乱整组的排列，避免相同组合总是挤在连续的 PG 编号中。
function shuffle(array)
{
    // 从尾部逐个确定组的位置，已经选定的后缀不再参与抽取。
    for (let i = array.length - 1, j, x; i > 0; i--)
    {
        // 在尚未固定的前缀中等概率选择一行，允许选中当前位置。
        j = Math.floor(Math.random() * (i + 1));
        // 交换整行而不打乱行内的分片位置。
        x = array[i];
        array[i] = array[j];
        array[j] = x;
    }
}

// 将连续权重换成逐组成员列表，每轮按剩余份额分配尚未确定的 PG。
function make_int_pgs(weights, pg_count, round_robin, combinator)
{
    // 求解器可能返回数字字符串，先转成数值再汇总组合权重。
    const total_weight = Object.values(weights).reduce((a, c) => Number(a) + Number(c), 0);
    // 列表中的每一项都将获得独立的成员数组。
    let int_pgs = [];
    // pg_left 以组为单位，记录还需分配多少个 PG。
    let pg_left = pg_count;
    // weight_left 只覆盖当前及后续组合，供下一轮重新计算比例。
    let weight_left = total_weight;
    // 按变量表遍历顺序分配，前面取整产生的余差由后续组合吸收。
    for (const pg_name in weights)
    {
        // 去掉 pg_ 前缀，将变量名还原为按槽位排列的字符串编号。
        let cur_pg = pg_name.substr(3).split('_');
        // 当前组合占剩余权重的比例决定本轮要复制的整数行数。
        let n = Math.round(weights[pg_name] / weight_left * pg_left);
        // 开启轮转且没有额外规则检查时，默认每次移动一个槽位。
        let shift_step = 1;
        // 只有同一组合要生成多行且支持规则校验时，才需探测轮转步长。
        if (round_robin && n > 1 && combinator && combinator.check_combinations)
        {
            // Probe the smallest valid cyclic shift step (e.g., step 2 for coupled rules like rack=112233)
            // 先用整组宽度表示不轮转，找不到可接受的偏移就维持原顺序。
            shift_step = cur_pg.length;
            // 从最小偏移开始试，避免直接拆散规则要求相邻的槽位。
            for (let step = 1; step < cur_pg.length; step++)
            {
                // 构造试验排列，暂不改变当前要输出的成员顺序。
                const shifted = [ ...cur_pg.slice(step), ...cur_pg.slice(0, step) ];
                // 校验返回非空表示这次轮转仍符合组合器的放置条件。
                if (combinator.check_combinations([ shifted ]).length > 0)
                {
                    // 记下第一个通过的步长，后续重复应用它，不逐行再验。
                    shift_step = step;
                    break;
                }
            }
        }
        // 输出本轮分得的 n 个 PG，零份额组合不会产生行。
        for (let i = 0; i < n; i++)
        {
            // 复制当前排列，使其他 PG 的后续位置调整不会改到本行。
            int_pgs.push([ ...cur_pg ]);
            // 仅在启用轮转且找到非整圈步长时改变下一行的顺序。
            if (round_robin && shift_step < cur_pg.length)
            {
                // 从当前排列继续偏移，让重复出现的成员轮流占据不同的分片位置。
                cur_pg = [ ...cur_pg.slice(shift_step), ...cur_pg.slice(0, shift_step) ];
            }
        }
        // 当前组合已经分配完毕，下一轮的分母扣除其连续权重。
        weight_left -= weights[pg_name];
        // 剩余组数按实际取整结果扣减，保留累计舍入偏差。
        pg_left -= n;
    }
    // 先打散按组合成批生成的行，增量路径还会再匹配旧 PG 编号。
    shuffle(int_pgs);
    return int_pgs;
}

// 用候选与最相似旧组合的重合程度估计替换槽位数，供重排目标函数扣分。
function calc_intersect_weights(old_pg_size, pg_size, pg_count, prev_weights, all_pgs, ordered)
{
    // 每个候选序列对应一个代价，不在这里决定它最终替换哪个旧 PG。
    const move_weights = {};
    // 旧组掩码数量小于 PG 数时，先索引子集以减少逐对比较。
    if ((1 << old_pg_size) < pg_count)
    {
        // 子集键映射到该键在旧组合中能保留的最大槽位数。
        const intersect = {};
        // 相同旧组合只建立一次索引，出现次数留给增减变量处理。
        for (const pg_name in prev_weights)
        {
            // 从旧变量名恢复成员序列，便于按位掩码省略槽位。
            const pg = pg_name.substr(3).split(/_/);
            // 从非零掩码开始，每个置位都代表本次不参与匹配的旧槽位。
            for (let omit = 1; omit < (1 << old_pg_size); omit++)
            {
                // 每个掩码使用独立副本，避免上次省略的位置影响本轮。
                let pg_omit = [ ...pg ];
                // 从完整旧宽度开始计数，逐个扣除被掩码覆盖的槽位。
                let intersect_count = old_pg_size;
                // 检查旧组的每个位置是否还应出现在子集键中。
                for (let i = 0; i < old_pg_size; i++)
                {
                    // 掩码置位时移除该成员，有序模式仍需保留下标空隙。
                    if (omit & (1 << i))
                    {
                        // 空字符串标识本轮省略的位置，与实际缺位标记 Z 区分。
                        pg_omit[i] = '';
                        // 被省略的成员不计入可复用槽位数。
                        intersect_count--;
                    }
                }
                // 无序副本只比较成员，去掉省略位置并排序以统一键的表示。
                if (!ordered)
                    pg_omit = pg_omit.filter(n => n).sort();
                // 有序模式中的连续分隔符保留被省略槽位的相对位置。
                pg_omit = pg_omit.join(':');
                // 多个旧组合产生相同键时，只保留最大的重合计数。
                intersect[pg_omit] = Math.max(intersect[pg_omit] || 0, intersect_count);
            }
        }
        // 用每个新候选的子集反查已建立的旧组合索引。
        for (const pg of all_pgs)
        {
            // 未命中任何旧子集时，暂按所有槽位都需替换估计。
            let max_int = 0;
            // 按目标宽度枚举非零省略掩码，允许新旧组宽不同。
            for (let omit = 1; omit < (1 << pg_size); omit++)
            {
                // 保留完整候选，后面仍要用它生成求解变量名。
                let pg_omit = [ ...pg ];
                // 将掩码指定的新槽位清空，构造与旧索引同格式的子集。
                for (let i = 0; i < pg_size; i++)
                {
                    // 只忽略本轮掩码选中的位置，其他成员继续参加匹配。
                    if (omit & (1 << i))
                        pg_omit[i] = '';
                }
                // 无序候选也要去空并排序，才能命中顺序不同的旧成员集合。
                if (!ordered)
                    pg_omit = pg_omit.filter(n => n).sort();
                // 与旧组合使用相同分隔符，使有序匹配能够区分槽位。
                pg_omit = pg_omit.join(':');
                // 未收录的子集按零重合处理，只保留本候选的最佳命中。
                max_int = Math.max(max_int, intersect[pg_omit] || 0);
            }
            // 用目标槽位数减去最佳重合数，得到模型中的移动扣分。
            move_weights['pg_'+pg.join('_')] = pg_size-max_int;
        }
    }
    // 掩码枚举规模较大时，改为直接比较候选与每种旧组合。
    else
    {
        // 旧成员映射到从一开始的位置，零值留给未命中，重复编号只保留最后位置。
        const prev_pg_hashed = Object.keys(prev_weights).map(pg_name => pg_name
            .substr(3).split(/_/).reduce((a, c, i) => { a[c] = i+1; return a; }, {}));
        // 每个新组合都要找到能复用最多成员的旧组合。
        for (const pg of all_pgs)
        {
            // 完全相同的旧序列使用增减变量，无需另算新组合扣分。
            if (!prev_weights['pg_'+pg.join('_')])
            {
                // 本候选的最佳重合数独立于上一个候选。
                let max_int = 0;
                // 依次对照去重后的旧组，完整命中即可提前停止。
                for (const prev_hash of prev_pg_hashed)
                {
                    // 有序分片要求编号和位置都相同，无序副本只检查成员是否出现。
                    const intersect_count = ordered
                        ? pg.reduce((a, osd, i) => a + (prev_hash[osd] == 1+i ? 1 : 0), 0)
                        : pg.reduce((a, osd) => a + (prev_hash[osd] ? 1 : 0), 0);
                    // 只有找到重合更多的旧组时才降低当前候选的估算代价。
                    if (max_int < intersect_count)
                    {
                        max_int = intersect_count;
                        // 已覆盖全部目标槽位，继续比较无法得到更高的重合数。
                        if (max_int >= pg_size)
                        {
                            break;
                        }
                    }
                }
                // 未被最佳旧组覆盖的目标槽位越多，新组合在目标函数中得分越低。
                move_weights['pg_'+pg.join('_')] = pg_size-max_int;
            }
        }
    }
    // 这里只返回各候选的近似代价，实际变化数要等编号和位置对齐后再统计。
    return move_weights;
}

// Check if all used OSDs are live and per-OSD load is within tolerance
// 在旧组合已经通过规则检查后，判断设备权重与负载是否允许原样沿用布局。
function can_shortcut({ prev_int_pgs, prev_pg_per_osd, cur_osd_load, osd_weights, pg_size, pg_minsize, parity_space, total_weight, tolerance = { abs: 1.5, rel: 0.015 } })
{
    // 使用上游缩放后的实际组数，保证目标负载与当前统计覆盖同一批 PG。
    const pg_count = prev_int_pgs.length;
    // 先检查旧布局用到的设备，已经移除的编号不会出现在新权重表中。
    for (const osd in prev_pg_per_osd)
    {
        // 除缺位标记外，旧成员必须仍有可用的正权重。
        if (osd !== NO_OSD && !(Number(osd_weights[osd]) > 0))
        {
            // 旧设备失去分配资格时，即使其他设备很均衡也必须重新求解。
            return false;
        }
    }
    // 以旧组中最大的非空宽度估计当前布局能够承担的槽位数。
    const max_slots = prev_int_pgs.reduce((a, c) => Math.max(a, c.filter(e => e != NO_OSD).length), 0);
    // 按与旧负载统计相同的槽位倍率折算每组目标负载。
    const pg_effsize = Math.min(pg_minsize, max_slots) + Math.max(0, Math.min(pg_size, max_slots) - pg_minsize) * parity_space;
    // 遍历当前权重表，连旧布局尚未使用的新增设备也要检查。
    for (const osd in osd_weights)
    {
        // 没有正权重且未被旧组占用的节点无需分配目标负载。
        if (!(Number(osd_weights[osd]) > 0))
        {
            continue;
        }
        // 新加入而尚未承载 PG 的设备从零负载开始比较。
        const cur_l = cur_osd_load[osd] || 0;
        // 按设备容量份额计算应承担的加权槽位数。
        const tgt_l = osd_weights[osd] * pg_effsize / total_weight * pg_count;
        // 取绝对槽位容差与目标负载相对容差中的较大值，恰好等于上限仍可沿用。
        if (Math.abs(cur_l - tgt_l) > Math.max(tolerance.abs, tgt_l * tolerance.rel))
        {
            // 任意一台设备偏重或偏轻超限，都会使本池进入重排路径。
            return false;
        }
    }
    // 旧设备仍可用且所有正权重设备都在容差内，无需启动求解器。
    return true;
}

// Try to minimize data movement
// 从旧 PG 列表建立增量模型，在当前放置规则和容量预算下尽量减少成员变动。
async function optimize_change({ prev_pgs: prev_int_pgs, osd_weights, combinator, pg_size = 3, pg_minsize = 2, parity_space = 1, ordered = false, tolerance = { abs: 1.5, rel: 0.015 } })
{
    // 没有当前设备权重表时，既不能检查旧负载，也无法建立新约束。
    if (!osd_weights)
    {
        return null;
    }
    // 上游已处理 PG 数量变化，此处按收到的旧列表长度生成新布局。
    const pg_count = prev_int_pgs.length;
    // 汇总当前节点容量，后面按这一总量重新分摊全池负载。
    const total_weight = Object.values(osd_weights).reduce((a, c) => Number(a) + Number(c), 0);
    // 组合名映射到旧布局中使用该序列的 PG 个数。
    const prev_weights = {};
    // 逐设备保存旧组合名和槽位系数，建模时只扣仍可沿用的部分。
    const prev_pg_per_osd = {};
    // 逐设备累加旧布局的加权槽位数，供容差检查直接使用。
    const cur_osd_load = {};
    // 每个旧 PG 都贡献一次实际负载，即使其成员序列与其他组相同。
    for (const pg of prev_int_pgs)
    {
        // 用完整有序序列生成与候选变量一致的名称。
        const pg_name = 'pg_'+pg.join('_');
        // 合并重复组合的次数，作为后续净增减的基数。
        prev_weights[pg_name] = (prev_weights[pg_name]||0) + 1;
        // 逐槽记录当前 PG 对各节点造成的空间负担。
        for (let i = 0; i < pg.length; i++)
        {
            const osd = pg[i];
            // 这里以 pg_minsize 为倍率分界，生产调用默认每个槽位都计一份。
            const slot_weight = (i >= pg_minsize ? parity_space : 1);
            // 首次遇到设备时为其建立旧组合明细。
            prev_pg_per_osd[osd] = prev_pg_per_osd[osd] || [];
            // 保留每次出现的组合名，便于稍后排除失效组合的负载。
            prev_pg_per_osd[osd].push([ pg_name, slot_weight ]);
            // 同一设备在不同组或同组多个位置出现时都要累计。
            cur_osd_load[osd] = (cur_osd_load[osd] || 0) + slot_weight;
        }
    }
    // 用首行判断旧布局宽度，空列表没有可供比较的旧组。
    const old_pg_size = prev_int_pgs.length ? prev_int_pgs[0].length : pg_size;
    // Check deduplicated old combinations from prev_weights instead of full prev_int_pgs to avoid redundant rule checks
    // 宽度不符时不复用整组，宽度一致才将去重后的旧成员交给当前规则复验。
    const still_valid = (old_pg_size == pg_size)
        ? combinator.check_combinations(Object.keys(prev_weights).map(pg_name => pg_name.substr(3).split('_')))
        : [];
    // 有旧组、总权重为正且每种旧组合都通过规则，才有资格跳过求解。
    if (pg_count && total_weight > 0 && still_valid.length === Object.keys(prev_weights).length &&
        // 再检查设备资格及负载偏差，避免遗漏新设备应分得的份额。
        can_shortcut({ prev_int_pgs, prev_pg_per_osd, cur_osd_load, osd_weights, pg_size, pg_minsize, parity_space, total_weight, tolerance }))
    {
        // 沿用布局时直接从旧批次取得最大非空槽位数。
        const max_slots = prev_int_pgs.reduce((a, c) => Math.max(a, c.filter(e => e != NO_OSD).length), 0);
        // 快速返回也要提供与求解路径同口径的加权组宽。
        const pg_effsize = Math.min(pg_minsize, max_slots) + Math.max(0, Math.min(pg_size, max_slots) - pg_minsize) * parity_space;
        // 逐行复制旧成员，让返回的新布局与输入数组互不共享行对象。
        const kept_pgs = prev_int_pgs.map(pg => [ ...pg ]);
        // 直接交回零变化结果，跳过候选采样、外部求解和编号对齐。
        return {
            // 保留原始列表作为变化统计的比较基准。
            prev_pgs: prev_int_pgs,
            // 未启动求解器，按每组合满分给出本分支的分数。
            score: pg_count * (pg_size + 1),
            // 旧组合的整数出现次数就是沿用布局的权重。
            weights: { ...prev_weights },
            // 上游将从这份副本展开到物理设备。
            int_pgs: kept_pgs,
            // 整组编号和成员序列均未变化。
            differs: 0,
            // 没有新增成员或需要替换的分片位置。
            osd_differs: 0,
            pg_effsize,
            // 即使沿用旧布局，也要按当前设备容量更新空间估计。
            space: pg_effsize * pg_list_space_efficiency(kept_pgs, osd_weights, pg_minsize, parity_space),
            // 当前总权重仍作为空间利用率的分母。
            total_space: total_weight,
        };
    }
    // FIXME: use parity_chunks with parity_space instead of pg_minsize
    // 无法沿用整份旧布局时重新生成候选，必要时加入不同槽位轮转。
    let all_pgs = make_cyclic(combinator.random_combinations(), parity_space);
    // 在补入旧组合前，先用当前采样结果确定最大可放置宽度。
    let pg_effsize = Object.values(all_pgs).reduce((a, c) => Math.max(a, c.filter(e => e != NO_OSD).length), 0);
    // 将采样宽度折算成后续设备预算使用的每组加权槽位数。
    pg_effsize = Math.min(pg_minsize, pg_effsize) + Math.max(0, Math.min(pg_size, pg_effsize) - pg_minsize) * parity_space;
    // Get all combinations
    // 只有新旧组宽相同，旧组合才能作为同一变量继续增减。
    if (old_pg_size == pg_size)
    {
        // 补回仍符合当前规则但本轮采样可能没有覆盖的旧组合。
        for (const pg of still_valid)
        {
            // 同序列使用同一个键，避免重复建立候选变量。
            all_pgs['pg_'+pg.join('_')] = pg;
        }
    }
    // 候选去重完成，后续按成员数组计算负载和重合程度。
    all_pgs = Object.values(all_pgs);
    // 新候选的设备索引与旧布局明细分开，便于计算净变化。
    const pg_per_osd = {};
    // 将每个候选拆成各设备约束所需的变量和系数。
    for (const pg of all_pgs)
    {
        // 统一变量命名，使同序列候选可以查到旧布局中的出现次数。
        const pg_name = 'pg_'+pg.join('_');
        // 每个槽位都要向其设备的负载约束贡献一项。
        for (let i = 0; i < pg.length; i++)
        {
            const osd = pg[i];
            // 设备首次出现时建立它所参与的新候选列表。
            pg_per_osd[osd] = pg_per_osd[osd] || [];
            // 将位置决定的空间系数与变量名一起存下，供增减项共用。
            pg_per_osd[osd].push([ pg_name, (i >= pg_minsize ? parity_space : 1) ]);
        }
    }
    // Penalize PGs based on their similarity to old PGs
    // 按最相似旧组合估计新候选需替换多少位置，有序池还要比较所在槽位。
    const move_weights = calc_intersect_weights(old_pg_size, pg_size, pg_count, prev_weights, all_pgs, ordered);
    // Calculate total weight - old PG weights
    // 统一列出当前可选组合，供目标函数和变量约束共用。
    const all_pg_names = all_pgs.map(pg => 'pg_'+pg.join('_'));
    // 通过名称快速判定哪些旧组合仍可保留，哪些必须彻底移除。
    const all_pgs_hash = all_pg_names.reduce((a, c) => { a[c] = true; return a; }, {});
    // Generate the LP problem
    let lp = '';
    // 最大化旧组合净增量和新组合得分，让重合较多的候选获得更高系数。
    lp += 'max: '+all_pg_names.map(pg_name => (
        // 旧组合增减按整组满分计，新组合从满分中扣去估算移动槽位数。
        prev_weights[pg_name] ? `${pg_size+1}*add_${pg_name} - ${pg_size+1}*del_${pg_name}` : `${pg_size+1-move_weights[pg_name]}*${pg_name}`
    )).join(' + ')+';\n';
    // 每台参与候选的设备都需要单独限制重排后的总负载。
    for (const osd in pg_per_osd)
    {
        // 缺失成员没有实际容量，不能为 Z 建立设备预算。
        if (osd !== NO_OSD)
        {
            // 左侧累计相对可保留旧负载的加权变化量。
            const osd_sum = (pg_per_osd[osd]||[]).map(([ pg_name, space ]) => (
                // 旧组合只计增加与删除的差，新组合的全部份额都是新增负载。
                prev_weights[pg_name] ? `${space} * add_${pg_name} - ${space} * del_${pg_name}` : `${space} * ${pg_name}`
            )).join(' + ');
            // 设备从未承载旧组时以空明细开始，不预扣任何负载。
            const rm_osd_pg_count = (prev_pg_per_osd[osd]||[])
                // 只把仍在候选中的旧组合计入基数，失效组合无需再用删除变量释放。
                .reduce((a, [ old_pg_name, space ]) => (a + (all_pgs_hash[old_pg_name] ? space : 0)), 0);
            // 目标份额减去基数就是净增量上限，负值意味着必须减载。
            const osd_pg_count = osd_weights[osd]*pg_effsize/total_weight*pg_count - rm_osd_pg_count;
            // 把该设备允许的净变化写入求解模型。
            lp += osd_sum + ' <= ' + osd_pg_count + ';\n';
        }
    }
    // 汇集实际使用的变量名，旧组合和新组合采用不同的表示。
    let pg_vars = [];
    // 为每个仍可选择的组合补上数量边界。
    for (const pg_name of all_pg_names)
    {
        // 已有组合以旧次数为起点，只求需要增加或减少多少。
        if (prev_weights[pg_name])
        {
            // 两个非负变量的差可以表达正负两种方向的负载调整。
            pg_vars.push(`add_${pg_name}`, `del_${pg_name}`);
            // Can't add or remove less than zero
            // 增加量只能贡献非负份额。
            lp += `add_${pg_name} >= 0;\n`;
            // 减少量也取非负值，负号已经写入目标函数和设备约束。
            lp += `del_${pg_name} >= 0;\n`;
            // Can't remove more than the PG already has
            // 限制净删除量不超过原有组数，保证调整后的组合权重非负。
            lp += `add_${pg_name} - del_${pg_name} >= -${prev_weights[pg_name]};\n`;
        }
        // 没有旧份额的新组合直接以最终权重参与求解。
        else
        {
            // 新组合只需要一个变量，无需维护旧组的增减对。
            pg_vars.push(pg_name);
            // 禁止用负的新组合权重虚增其他设备的可用预算。
            lp += `${pg_name} >= 0;\n`;
        }
    }
    // 将新组合变量和旧组合的增减变量一并声明为半连续变量。
    lp += 'sec '+pg_vars.join(', ')+';\n';
    // Solve it
    // 等候增量模型求解完成，此时尚未改变输入中的旧 PG 列表。
    const lp_result = await lp_solve(lp);
    // 无可用解时停止生成新布局，不把部分增减量应用到旧组。
    if (!lp_result)
    {
        console.log(lp);
        // 向池生成调用者抛出异常，事务冲突重试不能修复求解失败。
        throw new Error('Problem is infeasible or unbounded - is it a bug?');
    }
    // Generate the new distribution
    // 从旧组合次数的副本开始恢复最终权重，保留原表供比较。
    const weights = { ...prev_weights };
    // 先清除所有不再存在于当前模型中的旧序列。
    for (const k in prev_weights)
    {
        // 未进入候选集的旧组合没有对应增减变量，必须在此移除。
        if (!all_pgs_hash[k])
        {
            // 防止已失去放置资格的成员通过旧权重重新进入列表。
            delete weights[k];
        }
    }
    // 按变量名前缀区分旧组合增减量与新组合最终份额。
    for (const k in lp_result.vars)
    {
        // 增加变量对应的组合名位于 add_ 前缀之后。
        if (k.substr(0, 4) === 'add_')
        {
            // 先把求解值转换为数字，避免与已有次数进行字符串拼接。
            weights[k.substr(4)] = (weights[k.substr(4)] || 0) + Number(lp_result.vars[k]);
        }
        // 删除变量与增加变量写回同一个旧组合权重。
        else if (k.substr(0, 4) === 'del_')
        {
            // 扣减求解器分配的删除份额，得到该组合尚可保留的数量。
            weights[k.substr(4)] = (weights[k.substr(4)] || 0) - Number(lp_result.vars[k]);
        }
        // 直接以 pg_ 命名的变量代表没有旧基数的新组合。
        else if (k.substr(0, 3) === 'pg_')
        {
            // 新组合直接采用求解数值，不再叠加旧次数。
            weights[k] = Number(lp_result.vars[k]);
        }
    }
    // 在按剩余权重取整前清理没有分配份额的组合。
    for (const k in weights)
    {
        // 删除后归零的旧组合和未选中的新组合都不再生成 PG。
        if (!weights[k])
        {
            delete weights[k];
        }
    }
    // 增量取整不启用轮转，先保留候选顺序供旧编号匹配。
    const int_pgs = make_int_pgs(weights, pg_count);
    // Align them with most similar previous PGs
    // 将取整后的组合尽量放回成员相似的旧 PG 编号，减少跨组变化。
    const new_pgs = align_pgs(prev_int_pgs, int_pgs);
    // 非复制池的分片编号取决于槽位，还需要在组内匹配旧位置。
    if (ordered)
    {
        // 在规则允许的范围内优先让保留成员继续承担原来的分片。
        align_positions(prev_int_pgs, new_pgs, combinator);
    }
    // 分别累计成员序列变化的 PG 数和需要替换的成员数。
    let differs = 0, osd_differs = 0;
    // 以对齐后的相同 PG 编号逐行比较新旧布局。
    for (let i = 0; i < pg_count; i++)
    {
        // 整行比较保留成员顺序，无序副本仅交换位置也会计入组变化。
        if (new_pgs[i].join('_') != prev_int_pgs[i].join('_'))
        {
            // 同一 PG 即使变化多个槽位，组数也只增加一次。
            differs++;
        }
    }
    // 有序分片按位置计算变化，同一设备换到另一槽位也可能需要重写分片。
    if (ordered)
    {
        // 对每个 PG 单独核对新旧分片归属。
        for (let i = 0; i < pg_count; i++)
        {
            // 只扫描目标组宽覆盖的位置，不额外计入被缩掉的尾部。
            for (let j = 0; j < pg_size; j++)
            {
                // 数字编号与等值字符串视为同一成员，避免仅因表示不同而计数。
                if (new_pgs[i][j] != prev_int_pgs[i][j])
                {
                    // 一个目标位置与原来不同，就增加一次槽位变化。
                    osd_differs++;
                }
            }
        }
    }
    // 无序副本只关心原组还有多少同编号成员可供复用。
    else
    {
        // 每组重新建立旧成员计数，不能把其他 PG 的副本拿来抵扣。
        for (let i = 0; i < pg_count; i++)
        {
            // 以出现次数记录旧成员，兼容折叠后同一编号占据多个槽位。
            const old_map = prev_int_pgs[i].reduce((a, c) => { a[c] = (a[c]|0) + 1; return a; }, {});
            // 逐个查找新成员在本组旧布局中是否还有未使用的对应项。
            for (let j = 0; j < pg_size; j++)
            {
                // 还剩同编号旧成员时，无论原位置在哪都可抵扣一次。
                if ((0|old_map[new_pgs[i][j]]) > 0)
                {
                    // 消耗一次旧成员额度，防止多个新槽位重复使用它。
                    old_map[new_pgs[i][j]]--;
                }
                else
                {
                    // 旧组不存在该成员或次数已耗尽，计作一次新增成员。
                    osd_differs++;
                }
            }
        }
    }
    // 将折叠层面的布局和变化统计交回池生成器，尚未发布到 etcd。
    return {
        // 输入旧组作为本次重排的比较基准。
        prev_pgs: prev_int_pgs,
        // 分数来自增量模型，包含旧组合净变化及新候选的移动扣分。
        score: lp_result.score,
        // 此表保存合并增减量后的连续权重，尚未体现取整和位置调整。
        weights,
        // 对齐后的列表下标对应旧 PG 编号减一。
        int_pgs: new_pgs,
        // 成员序列发生变化的 PG 总数。
        differs,
        // 按池的顺序语义计算的成员变化次数，不代表实际迁移字节数。
        osd_differs,
        // 设备份额约束采用的每组有效加权宽度。
        pg_effsize,
        // 按最终列表重新统计最紧张设备所限制的原始容量。
        space: pg_effsize * pg_list_space_efficiency(new_pgs, osd_weights, pg_minsize, parity_space),
        // 当前容量权重总和供上游与可利用容量比较。
        total_space: total_weight,
    };
}

function print_change_stats(retval, detailed)
{
    const new_pgs = retval.int_pgs;
    const prev_int_pgs = retval.prev_pgs;
    if (prev_int_pgs)
    {
        if (detailed)
        {
            for (let i = 0; i < new_pgs.length; i++)
            {
                if (new_pgs[i].join('_') != prev_int_pgs[i].join('_'))
                {
                    console.log("pg "+i+": "+prev_int_pgs[i].join(' ')+" -> "+new_pgs[i].join(' '));
                }
            }
        }
        console.log(
            "Data movement: "+retval.differs+" pgs, "+
            retval.osd_differs+" pg*osds = "+Math.round(retval.osd_differs / prev_int_pgs.length / 3 * 10000)/100+" %"
        );
    }
    console.log(
        "Total space (raw): "+Math.round(retval.space*100)/100+" TB, space efficiency: "+
        Math.round(retval.space/(retval.total_space||1)*10000)/100+" %"
    );
}

// EC chunk number = position: items of the previous set keep their positions, new items fill
// the vacated ones, rotated by PG number. Items may repeat (folded failure domains)
// 为有序分片保留能复用的旧位置，再尝试用新成员填补空位并复验放置规则。
function align_positions(prev_int_pgs, new_pgs, combinator)
{
    // 此时组编号已完成匹配，只在同一个 PG 内重新安排成员。
    for (let i = 0; i < new_pgs.length; i++)
    {
        // 同一下标的旧组提供分片位置，新组提供本轮选中的成员。
        const prev = prev_int_pgs[i], pg = new_pgs[i];
        // 新旧组宽不一致时跳过组内调整，保留优化器给出的排列。
        if (prev.length != pg.length)
            continue;
        // 每个旧成员对应一个可复用位置队列，允许折叠节点重复出现。
        const old_pos = {};
        // 按旧槽位从前到后登记，使重复成员优先复用靠前的位置。
        for (let j = 0; j < prev.length; j++)
        {
            // Z 没有实际分片可保留，不为缺位建立复用队列。
            if (prev[j] != NO_OSD)
            {
                // 同一成员的所有旧槽位共用一个队列。
                old_pos[prev[j]] = old_pos[prev[j]] || [];
                // 保存零起始的分片位置，后续按出现次数逐个取出。
                old_pos[prev[j]].push(j);
            }
        }
        // Place pg's own items: prev read from etcd may hold OSD numbers where pg holds strings
        // kept 中的 null 是待填位置，fresh 保存还没有匹配旧位置的新成员。
        const kept = pg.map(() => null), fresh = [];
        // 按新组成员逐一消耗旧位置，不能把已经删除的旧成员带回新组。
        for (const osd of pg)
        {
            // 只有同编号旧成员仍有未占用的位置时才能原位保留。
            if (old_pos[osd] && old_pos[osd].length)
                // 取出一个旧位置并放入新组自身的编号，避免混用输入的编号类型。
                kept[old_pos[osd].shift()] = osd;
            else
                // 新加入或超出旧出现次数的成员留待填入剩余位置。
                fresh.push(osd);
        }
        // 没有新成员时也校验一次保留排列，并避免后面按零取余。
        const n = fresh.length || 1;
        // 每次试排只移动未匹配成员，已经保留的旧位置保持固定。
        const rotated = (r) =>
        {
            // 复制并循环移动待填成员，使每次尝试都从同一份原列表开始。
            const f = [ ...fresh.slice(r), ...fresh.slice(0, r) ];
            // 按槽位顺序填满空缺，保留成员不消耗待填队列。
            return kept.map(osd => (osd === null ? f.shift() : osd));
        };
        // A positional placement rule may forbid an order: try every rotation of the new items
        // 用空值区分尚未找到合法排列与已找到可采用的候选。
        let found = null;
        // 最多尝试一整圈，遇到第一个符合位置规则的排列就停止。
        for (let r = 0; r < n && !found; r++)
        {
            // 将 PG 下标作为起始偏移，使不同组不总从同一个新成员开始填。
            const cand = rotated((i+r) % n);
            // 保留旧位置可能改变成员间的故障域关系，需用当前组合器重新检查。
            if (combinator.check_combinations([ cand ]).length)
                // 保存能同时满足旧位置复用和当前放置规则的排列。
                found = cand;
        }
        // Sets with NO_OSD never pass the check: then any order is as good as the optimizer's.
        // Otherwise keep the optimizer's order if no rotation fits
        // 若所有试排均失败而原顺序仍合法，就不覆盖优化器原来的排列。
        if (found || !combinator.check_combinations([ pg ]).length)
            // 优先采用已通过的排列，原顺序也未通过时回退到按组编号轮转的结果。
            new_pgs[i] = found || rotated(i % n);
    }
}

// 将新组合贪心匹配到旧 PG 编号，先争取整组不变，再逐步放宽匹配条件。
function align_pgs(prev_int_pgs, int_pgs)
{
    // 按旧列表下标保存匹配结果，未赋值的位置仍可接收候选。
    const aligned_pgs = [];
    // 第一轮要求完整成员序列相同，优先保住无需改变的 PG。
    put_aligned_pgs(aligned_pgs, int_pgs, prev_int_pgs, (pg) => [ pg.join(':') ]);
    // 第二轮只用前三个位置构造双槽匹配键，依次尝试三种配对。
    put_aligned_pgs(aligned_pgs, int_pgs, prev_int_pgs, (pg) => [ pg[0]+'::'+pg[2], ':'+pg[1]+':'+pg[2], pg[0]+':'+pg[1]+':' ]);
    // 第三轮再放宽到前三个位置中的单槽匹配，不枚举更靠后的槽位。
    put_aligned_pgs(aligned_pgs, int_pgs, prev_int_pgs, (pg) => [ pg[0]+'::', ':'+pg[1]+':', '::'+pg[2] ]);
    // 按旧编号顺序收集尚未占用的位置，显式保留下标为零的空位。
    const free_slots = prev_int_pgs.map((pg, i) => !aligned_pgs[i] ? i : null).filter(i => i != null);
    // 前几轮已经从输入数组移走匹配项，余下组合按空位顺序安排。
    for (const pg of int_pgs)
    {
        // 仍有新组合却没有对应旧编号，说明无法按原组数容纳这份列表。
        if (!free_slots.length)
        {
            // 终止本轮重排，避免把多余组合静默丢弃。
            throw new Error("Can't place unaligned PG");
        }
        // 每个未匹配组合占用一个剩余编号，不再要求成员相似。
        aligned_pgs[free_slots.shift()] = pg;
    }
    // 返回按旧编号组织的列表，供位置对齐和逐组变化统计使用。
    return aligned_pgs;
}

// 用本轮指定的匹配键建立旧编号索引，并从待分配列表中移走已配对的新组。
function put_aligned_pgs(aligned_pgs, int_pgs, prev_int_pgs, keygen)
{
    // 每轮重新建立键到旧下标队列的映射，已分配状态由 aligned_pgs 跨轮保存。
    let prev_indexes = {};
    // 按旧 PG 编号递增建立索引，相同键优先取较小的旧编号。
    for (let i = 0; i < prev_int_pgs.length; i++)
    {
        // 一个旧组可以同时满足本轮的多个局部匹配条件。
        for (let k of keygen(prev_int_pgs[i]))
        {
            // 不同旧组可能有相同成员，需为同一个键保留多个候选下标。
            prev_indexes[k] = prev_indexes[k] || [];
            // 将当前旧编号登记到该匹配键的候选队列尾部。
            prev_indexes[k].push(i);
        }
    }
    // 倒序扫描便于就地删除已匹配行，标签用于成功后直接转到下一组。
    PG: for (let i = int_pgs.length-1; i >= 0; i--)
    {
        let pg = int_pgs[i];
        // 对新组应用与旧索引完全相同的键生成规则。
        let keys = keygen(int_pgs[i]);
        // 按键的生成顺序尝试，找到一个空闲编号即可完成本组匹配。
        for (let k of keys)
        {
            // 当前键可能包含已被其他键或前一轮占用的下标，逐个取出核对。
            while (prev_indexes[k] && prev_indexes[k].length)
            {
                // 已检查的编号不再回到本键队列，避免后续反复扫描。
                let idx = prev_indexes[k].shift();
                // 只接受尚未绑定新组合的旧编号，保护先前更严格的匹配结果。
                if (!aligned_pgs[idx])
                {
                    // 将当前候选绑定到找到的旧 PG 编号。
                    aligned_pgs[idx] = pg;
                    // 从共享待分配数组移除该行，下一轮只处理剩余组合。
                    int_pgs.splice(i, 1);
                    // 跳出本组的全部键查找，防止一行占用多个旧编号。
                    continue PG;
                }
            }
        }
    }
}

function pg_weights_space_efficiency(weights, pg_count, osd_sizes)
{
    const per_osd = {};
    for (const pg_name in weights)
    {
        for (const osd of pg_name.substr(3).split(/_/))
        {
            per_osd[osd] = (per_osd[osd]||0) + weights[pg_name];
        }
    }
    return pg_per_osd_space_efficiency(per_osd, pg_count, osd_sizes);
}

// 按实际 PG 列表汇总每台设备的加权槽位数，估算单份数据可用的容量上限。
function pg_list_space_efficiency(pgs, osd_sizes, pg_minsize, parity_space)
{
    // 设备编号映射到它在整份布局中承担的等效槽位数。
    const per_osd = {};
    // 每行代表一个实际 PG，使用取整后的出现次数计算负载。
    for (const pg of pgs)
    {
        // 逐槽统计才能区分同一设备承担的不同位置开销。
        for (let i = 0; i < pg.length; i++)
        {
            const osd = pg[i];
            // 前段每槽计一份，后段使用传入倍率，未提供有效倍率时也计一份。
            per_osd[osd] = (per_osd[osd]||0) + (i >= pg_minsize ? (parity_space||1) : 1);
        }
    }
    // 以实际列表长度作为 PG 总数，从各设备上限中求出容量瓶颈。
    return pg_per_osd_space_efficiency(per_osd, pgs.length, osd_sizes);
}

// 假设数据均匀落入各 PG，以最先达到容量上限的设备限制全池单份容量。
function pg_per_osd_space_efficiency(per_osd, pg_count, osd_sizes)
{
    // each PG gets randomly selected in 1/N cases
    // & there are x PGs per OSD
    // => an OSD is selected in x/N cases
    // => total space * x/N <= OSD size
    // => total space <= OSD size * N/x
    // 未初始化表示目前还没有任何已知设备给出容量上限。
    let space;
    // 只遍历实际承担槽位的节点，未分到 PG 的设备不会成为本布局的瓶颈。
    for (let osd in per_osd)
    {
        // 跳过没有容量记录的编号，包括仅用于保留位置的 Z。
        if (osd in osd_sizes)
        {
            // 设备容量除以其加权槽位占 PG 总数的比例，结果与输入容量同单位。
            const space_estimate = osd_sizes[osd] * pg_count / per_osd[osd];
            // 第一台已知设备给出初值，之后只有更紧的上限才能降低估计。
            if (space == null || space > space_estimate)
            {
                // 保存当前最先装满的设备所允许的全池单份容量。
                space = space_estimate;
            }
        }
    }
    // 没有可计算上限的设备时返回零，调用者再按有效组宽折算原始容量。
    return space == null ? 0 : space;
}

module.exports = {
    NO_OSD,

    optimize_initial,
    optimize_change,
    print_change_stats,
    pg_weights_space_efficiency,
    pg_list_space_efficiency,
    pg_per_osd_space_efficiency,

    lp_solve,
    make_int_pgs,
    align_pgs,
};
