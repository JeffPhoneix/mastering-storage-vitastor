// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

// 优化器调用路径调整参照组数，监视器提交路径另行重组真实历史。
module.exports = {
    scale_pg_count,
    scale_pg_history,
};

// 将一个旧 PG 的目标布局和历史并入指定新组，两个组号参数均为零基下标。
function add_pg_history(new_pg_history, new_pg, prev_pgs, prev_pg_history, old_pg)
{
    // 首次并入该目标组时建表，后续旧组继续向同一份历史累加。
    if (!new_pg_history[new_pg])
    {
        // 重建时只汇集历史布局、额外成员和代次三个字段。
        new_pg_history[new_pg] = {
            // 以按槽位排列的成员串为键，避免重复收录相同旧布局。
            osd_sets: {},
            // 以 OSD 编号为键合并对等检查还需联系的额外设备。
            all_peers: {},
            // 尚无来源代次时从 0 开始，之后保留所有来源中的最大值。
            epoch: 0,
        };
    }
    // 新组的汇总对象始终存在，旧组则可能尚未写过独立历史键。
    const nh = new_pg_history[new_pg], oh = prev_pg_history[old_pg];
    // 即使旧组没有历史记录，也要纳入它在当前配置中的目标成员。
    nh.osd_sets[prev_pgs[old_pg].join(' ')] = prev_pgs[old_pg];
    // 旧组还有更早的目标布局时，一并保留这些可能持有数据的成员组合。
    if (oh && oh.osd_sets && oh.osd_sets.length)
    {
        // 逐个合并历史布局，同一组成员按不同槽位排列时会形成不同键。
        for (const pg of oh.osd_sets)
        {
            // 用成员串覆盖重复项，并把历史数组中的 OSD 编号统一转为数字。
            nh.osd_sets[pg.join(' ')] = pg.map(osd_num => Number(osd_num));
        }
    }
    // 额外对等成员独立于目标布局记录，不能仅靠合并 osd_sets 找齐。
    if (oh && oh.all_peers && oh.all_peers.length)
    {
        // 每个来源的额外成员都加入新组的去重表。
        for (const osd_num of oh.all_peers)
        {
            // 重复编号共用一个键，最终输出数字形式的 OSD 编号。
            nh.all_peers[osd_num] = Number(osd_num);
        }
    }
    // 来源未记录代次或代次为零时，保留已经汇总的值。
    if (oh && oh.epoch)
    {
        // 取各旧组代次的最大值，避免合并后回退到较早的代次。
        nh.epoch = nh.epoch < oh.epoch ? oh.epoch : nh.epoch;
    }
}

// 所有来源并入后，将临时去重表原位转换为历史键要求的数组格式。
function finish_pg_history(merged_history)
{
    // 去掉用于比较的成员串键，仅保留各套完整槽位数组。
    merged_history.osd_sets = Object.values(merged_history.osd_sets);
    // 输出去重后的额外 OSD 编号列表，供新主建立对等连接。
    merged_history.all_peers = Object.values(merged_history.all_peers);
}

// 按新旧组数的映射关系重建历史，为缩容后消失的组保留删除标记。
function scale_pg_history(prev_pg_history, prev_pgs, new_pgs)
{
    // 结果按零基 PG 下标排列，调用方随后按下标加一生成历史键。
    const new_pg_history = [];
    // 以实际旧布局的长度计算来源组数，历史数组可能缺少从未写过的条目。
    const old_pg_count = prev_pgs.length;
    // 新布局在这里只提供目标组数，成员变化由事务组装阶段另行比较。
    const new_pg_count = new_pgs.length;
    // Add all possibly intersecting PGs to the history of new PGs
    // 新组数是旧组数的整数倍时，每个新组只需继承一个旧组的历史。
    if (!(new_pg_count % old_pg_count))
    {
        // New PG count is a multiple of old PG count
        // 为每个新组单独建表，使同一来源拆出的组可以独立追加历史。
        for (let i = 0; i < new_pg_count; i++)
        {
            // 对旧组数取余即可找到该新组拆分前所属的旧组。
            add_pg_history(new_pg_history, i, prev_pgs, prev_pg_history, i % old_pg_count);
            // 唯一来源已合并完毕，立即把当前组的去重表转成数组。
            finish_pg_history(new_pg_history[i]);
        }
    }
    // 旧组数是新组数的整数倍时，多个同余旧组汇入一个新组。
    else if (!(old_pg_count % new_pg_count))
    {
        // Old PG count is a multiple of the new PG count
        // 缩容倍数就是每个新组应接收的旧组数量。
        const mul = (old_pg_count / new_pg_count);
        // 外层固定新组下标，内层找齐它对应的全部旧组。
        for (let i = 0; i < new_pg_count; i++)
        {
            // 每轮跨过一个新组数，访问下一个余数相同的旧组。
            for (let j = 0; j < mul; j++)
            {
                // 例如四组缩为两组时，下标 0 和 2 的旧历史都归入新下标 0。
                add_pg_history(new_pg_history, i, prev_pgs, prev_pg_history, i+j*new_pg_count);
            }
            // 所有同余来源合并完毕后才结束去重，避免遗漏后续旧组。
            finish_pg_history(new_pg_history[i]);
        }
    }
    // 两个组数互不整除时，保守地把全部旧组历史交给每个新组。
    else
    {
        // Any PG may intersect with any PG after non-multiple PG count change
        // So, merge ALL PGs history
        // 共用一个临时汇总槽，避免为每个新组重新遍历所有旧组。
        let merged_history = {};
        // 每个旧组只向全池历史汇总一次。
        for (let i = 0; i < old_pg_count; i++)
        {
            // 固定键 1 仅用于暂存全池并集，与最终的 PG 编号无关。
            add_pg_history(merged_history, 1, prev_pgs, prev_pg_history, i);
        }
        // 在分发给新组前统一完成布局和额外成员的去重。
        finish_pg_history(merged_history[1]);
        // 所有新组继承同一批可能持有旧数据的成员。
        for (let i = 0; i < new_pg_count; i++)
        {
            // 深拷贝嵌套数组，防止事务组装时给一组追加布局而连带修改其他组。
            new_pg_history[i] = JSON.parse(JSON.stringify(merged_history[1]));
        }
    }
    // Mark history keys for removed PGs as removed
    // 缩容时继续覆盖已超出新组数的旧下标，扩容时循环自然跳过。
    for (let i = new_pg_count; i < old_pg_count; i++)
    {
        // 空值让 save_new_pgs_txn 为该旧编号安排历史键删除。
        new_pg_history[i] = null;
    }
    // 返回内存中的新历史和删除标记，实际写删要等配置事务通过比较。
    return new_pg_history;
}

// 原地调整增量优化使用的旧布局副本，使其长度等于目标组数。
function scale_pg_count(prev_pgs, new_pg_count)
{
    // Just for the lp_solve optimizer - pick a "previous" PG for each "new" one
    // 调用方已有非空旧布局，扩容时需为新增 PG 补齐参照成员。
    if (prev_pgs.length < new_pg_count)
    {
        // 从旧数组末尾连续追加，每轮赋值后数组长度也随之增加。
        for (let i = prev_pgs.length; i < new_pg_count; i++)
        {
            // 此时 i 等于当前数组长度，取余始终为 0，因此每次都独立复制首组。
            prev_pgs[i] = [ ...prev_pgs[i % prev_pgs.length] ];
        }
    }
    // 缩容只保留目标数量的参照组，组数相等时无需改动。
    else if (prev_pgs.length > new_pg_count)
    {
        // 截去优化参照的尾部，提交时仍会从实际旧布局收集这些组的历史。
        prev_pgs.splice(new_pg_count, prev_pgs.length-new_pg_count);
    }
}
