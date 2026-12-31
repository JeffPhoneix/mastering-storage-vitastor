// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

// 分层标记和原始放置表达式分别交给优化器的两种解析入口。
const { parse_level_indexes, parse_pg_dsl } = require('./lp_optimizer/dsl_pgs.js');

// 池显式指定的数据块至少为 4096 字节。
const MIN_DATA_BLOCK_SIZE = 4096;
// 单个数据块最多为 128 MiB，编码池还要检查整组的字节数。
const MAX_DATA_BLOCK_SIZE = 128*1024*1024;

// 原地规整池配置并预检放置规则，返回值决定调用方是否继续为该池生成或检查 PG。
function validate_pool_cfg(pool_id, pool_cfg, placement_levels, warn)
{
    // 每个 PG 的副本或分片位置数向下取整，后续规则按此数量逐位展开。
    pool_cfg.pg_size = Math.floor(pool_cfg.pg_size);
    // 将最少成员数规整为整数，再与整组的位置数比较。
    pool_cfg.pg_minsize = Math.floor(pool_cfg.pg_minsize);
    // 校验分片数取整后为零或 NaN 时写成 undefined，后面的编码分支对此处理不同。
    pool_cfg.parity_chunks = Math.floor(pool_cfg.parity_chunks) || undefined;
    // 池内 PG 总数决定优化目标及重查主节点时的遍历上界。
    pool_cfg.pg_count = Math.floor(pool_cfg.pg_count);
    // 候选组合上限取整后为零或 NaN 时使用 10000，负数留给下方检查。
    pool_cfg.max_osd_combinations = Math.floor(pool_cfg.max_osd_combinations) || 10000;
    // 池编号必须写成不带前导零的十进制正整数，避免同一编号出现多种键名。
    if (!/^[1-9]\d*$/.exec(''+pool_id))
    {
        // warn 只控制这一类配置错误是否打印，关闭告警也会拒绝该池。
        if (warn)
            console.log('Pool ID '+pool_id+' is invalid');
        // 校验失败直接返回，开头写回池对象的数值仍然保留。
        return false;
    }
    // 只接受副本、XOR、EC 和 jerasure，后续分片约束依赖这些编码名称。
    if (pool_cfg.scheme !== 'xor' && pool_cfg.scheme !== 'replicated' &&
        pool_cfg.scheme !== 'ec' && pool_cfg.scheme !== 'jerasure')
    {
        if (warn)
            console.log('Pool '+pool_id+' has invalid coding scheme (one of "xor", "replicated", "ec" and "jerasure" required)');
        return false;
    }
    // OSDs don't support pg_size > 64 for now
    // 副本池允许 1 至 64 个位置，其余方案至少需要三个位置。
    if (!pool_cfg.pg_size || pool_cfg.pg_size < 1 || pool_cfg.pg_size > 64 ||
        pool_cfg.scheme !== 'replicated' && pool_cfg.pg_size < 3)
    {
        if (warn)
            console.log('Pool '+pool_id+' has invalid pg_size');
        return false;
    }
    // 最少成员数须在 1 到整组大小之间，XOR 还要求至多缺一个成员。
    if (!pool_cfg.pg_minsize || pool_cfg.pg_minsize < 1 || pool_cfg.pg_minsize > pool_cfg.pg_size ||
        pool_cfg.scheme === 'xor' && pool_cfg.pg_minsize < (pool_cfg.pg_size - 1))
    {
        if (warn)
            console.log('Pool '+pool_id+' has invalid pg_minsize');
        return false;
    }
    // XOR 要求一个校验分片，先前由零规整出的 undefined 也会被此条件拒绝。
    if (pool_cfg.scheme === 'xor' && pool_cfg.parity_chunks != 0 && pool_cfg.parity_chunks != 1)
    {
        if (warn)
            console.log('Pool '+pool_id+' has invalid parity_chunks (must be 1)');
        return false;
    }
    // EC 和 jerasure 的数值校验要留出至少两个数据位置，undefined 不会命中这两个大小比较。
    if ((pool_cfg.scheme === 'ec' || pool_cfg.scheme === 'jerasure') &&
        (pool_cfg.parity_chunks < 1 || pool_cfg.parity_chunks > pool_cfg.pg_size-2))
    {
        if (warn)
            console.log('Pool '+pool_id+' has invalid parity_chunks (must be between 1 and pg_size-2)');
        return false;
    }
    // 未给出有效真值时留给生成阶段选用全局或默认块大小。
    if (pool_cfg.block_size &&
        // 先排除转换后为零或 NaN 的值，再用相邻整数的按位与检查二次幂。
        (!Number(pool_cfg.block_size) || (pool_cfg.block_size & (pool_cfg.block_size-1)) ||
        // 按字节比较单块大小，两个边界值都允许使用。
        pool_cfg.block_size < MIN_DATA_BLOCK_SIZE || pool_cfg.block_size > MAX_DATA_BLOCK_SIZE ||
        // 非副本池还要求块大小乘全部分片数不超过无符号 32 位上限。
        pool_cfg.scheme !== 'replicated' && pool_cfg.block_size*pool_cfg.pg_size > 0xFFFFFFFF))
    {
        if (warn)
        {
            console.log('Pool '+pool_id+' has invalid block_size (must be a power of two between '+
                MIN_DATA_BLOCK_SIZE+' and '+MAX_DATA_BLOCK_SIZE+'; must not exceed 2^32-1 when multiplied by pg_size)');
        }
        return false;
    }
    // 取整后至少要有一个 PG，缺失或无法转成数字的组数也会被拒绝。
    if (!pool_cfg.pg_count || pool_cfg.pg_count < 1)
    {
        if (warn)
            console.log('Pool '+pool_id+' has invalid pg_count');
        return false;
    }
    // 池名为空时停止校验，此处只检查真值，不检查名称是否重复。
    if (!pool_cfg.name)
    {
        if (warn)
            console.log('Pool '+pool_id+' has empty name');
        return false;
    }
    // 应用默认值后，交给组合器的候选数量上限不得低于 100。
    if (pool_cfg.max_osd_combinations < 100)
    {
        if (warn)
            console.log('Pool '+pool_id+' has invalid max_osd_combinations (must be at least 100)');
        return false;
    }
    // 指定放置根时要求字符串键，节点是否存在要到筛选池拓扑时才能知道。
    if (pool_cfg.root_node && typeof(pool_cfg.root_node) != 'string')
    {
        if (warn)
            console.log('Pool '+pool_id+' has invalid root_node (must be a string)');
        return false;
    }
    // 限制成员资格的标签可写成单个字符串或全由字符串组成的数组。
    if (pool_cfg.osd_tags && typeof(pool_cfg.osd_tags) != 'string' &&
        (!(pool_cfg.osd_tags instanceof Array) || pool_cfg.osd_tags.filter(t => typeof t != 'string').length > 0))
    {
        if (warn)
            console.log('Pool '+pool_id+' has invalid osd_tags (must be a string or array of strings)');
        return false;
    }
    // 主节点偏好单独校验，生成成员集合时不会用它淘汰普通副本。
    if (pool_cfg.primary_affinity_tags && typeof(pool_cfg.primary_affinity_tags) != 'string' &&
        (!(pool_cfg.primary_affinity_tags instanceof Array) || pool_cfg.primary_affinity_tags.filter(t => typeof t != 'string').length > 0))
    {
        if (warn)
            console.log('Pool '+pool_id+' has invalid primary_affinity_tags (must be a string or array of strings)');
        return false;
    }
    // 即使外层关闭告警，也开启规则解析告警，解析失败就跳过该池。
    if (!get_pg_rules(pool_id, pool_cfg, placement_levels, true))
    {
        return false;
    }
    // 配置已通过本地检查，实际能否找到足够多的故障域还要看候选树。
    return true;
}

// 按分层标记、原始表达式、默认故障域的优先顺序生成各个 PG 位置的约束。
function get_pg_rules(pool_id, pool_cfg, placement_levels, warn)
{
    // 只要分层配置为真就优先解析它，即使同时提供了原始表达式。
    if (pool_cfg.level_placement)
    {
        // 用整数位置数构造故障域标记，并检查每一层是否覆盖整组。
        const pg_size = (0|pool_cfg.pg_size);
        // 先取得配置里的层级标记，随后统一转成可以补写规则的映射。
        let rules = pool_cfg.level_placement;
        // 紧凑写法把多个层级的标记串放在同一段文本中。
        if (typeof rules === 'string')
        {
            // 按空白分项，再拆出层名和标记串，同名层以后出现的值为准。
            rules = rules.split(/\s+/).map(s => s.split(/=/, 2)).reduce((a, c) => { a[c[0]] = c[1]; return a; }, {});
        }
        else
        {
            // 复制映射后再覆盖故障域这一项，保留池配置中原有的标记。
            rules = { ...rules };
        }
        // Always add failure_domain to prevent rules from being totally incorrect
        // 为故障域准备互不重复的标记，使每个位置都要选不同的域。
        const all_diff = [];
        // 从第一个位置遍历到最后一个位置，标记数与 PG 大小相同。
        for (let i = 1; i <= pg_size; i++)
        {
            // 以位置编号作为独立标记，避免多位数编号被拆成多个字符。
            all_diff.push(i);
        }
        // 强制覆盖指定故障域上的自定义分组，未指定时按主机隔离。
        rules[pool_cfg.failure_domain || 'host'] = all_diff;
        // 有全局层级表时直接补全该表，缺失时只为本次解析建立映射。
        placement_levels = placement_levels||{};
        // 主机默认层级为 100，与构造 OSD 树时的约定一致。
        placement_levels.host = placement_levels.host || 100;
        // OSD 默认层级为 101，使它能排在默认主机层之下。
        placement_levels.osd = placement_levels.osd || 101;
        // 连同强制加入的故障域一起检查，任一层无效都会使整套规则失效。
        for (const k in rules)
        {
            // 层名要能查到非零层级，标记可用字符串或字符串与数字组成的数组。
            if (!placement_levels[k] || typeof rules[k] !== 'string' &&
                (!(rules[k] instanceof Array) ||
                rules[k].filter(s => typeof s !== 'string' && typeof s !== 'number').length > 0))
            {
                if (warn)
                    console.log('Pool '+pool_id+' configuration is invalid: level_placement should be { [level]: string | (string|number)[] }');
                // 未知层级或非法标记无法转换成位置约束，向校验方返回空结果。
                return null;
            }
            // 字符串按长度、数组按元素数检查，每个位置都必须有一个标记。
            else if (rules[k].length != pg_size)
            {
                if (warn)
                    console.log('Pool '+pool_id+' configuration is invalid: values in level_placement should contain exactly pg_size ('+pg_size+') items');
                // 标记数不符时不截断也不补齐，避免改变配置指定的分组。
                return null;
            }
        }
        // 重复标记引用首次出现的位置，新标记要求避开此前各组的代表位置。
        return parse_level_indexes(rules);
    }
    // 原始规则只要求输入是字符串，这条路径不会自动追加故障域隔离条件。
    else if (typeof pool_cfg.raw_placement === 'string')
    {
        try
        {
            // 由 DSL 解析器拆分位置并检查引用，直接返回解析出的规则列表。
            return parse_pg_dsl(pool_cfg.raw_placement);
        }
        // 语法错误或引用了尚未选取的位置时捕获异常，函数随后隐式返回 undefined。
        catch (e)
        {
            if (warn)
                console.log('Pool '+pool_id+' configuration is invalid: invalid raw_placement: '+e.message);
        }
    }
    // 没有显式规则时，只要求各位置在指定故障域上互不相同。
    else
    {
        // 第一个位置没有前驱，保留空约束以便从任意合格域开始选择。
        let rules = [ [] ];
        // 规则引用从 1 起算，第二个位置首先要避开第一个位置所在的域。
        let prev = [ 1 ];
        // 依次生成其余位置的约束，每轮只引用已经排在前面的成员。
        for (let i = 1; i < pool_cfg.pg_size; i++)
        {
            // 当前成员不能与任何前驱处于同一故障域，默认比较主机。
            rules.push([ [ pool_cfg.failure_domain||'host', '!=', prev ] ]);
            // 为下一轮新建引用数组，避免已写入的规则反过来引用自己或后继。
            prev = [ ...prev, i+1 ];
        }
        // 单副本池只返回首位的空约束，其余池每个位置各有一项规则列表。
        return rules;
    }
}

module.exports = {
    validate_pool_cfg,
    get_pg_rules,
};
