// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "osd_primary.h"

// Save and clear unstable_writes -> SYNC all -> STABLE all
// 串行处理主同步请求，按批次确认脏写、稳定对象版本，再清理多余副本。
void osd_t::continue_primary_sync(osd_op_t *cur_op)
{
    // 首次进入才检查身份并分配上下文，子操作回调沿用原来的批次状态。
    if (!cur_op->op_data)
    {
        // 开启权限检查时只核验外部连接，本机自动同步没有对端身份。
        if (use_perms && cur_op->client_id != SELF_CLIENT)
        {
            // 从接收请求的连接取得握手时确认的对端角色。
            osd_client_t *cl = msgr.clients.at(cur_op->client_id);
            // 对端若是 OSD，只允许走副本协议，不能代客户端发起主同步。
            if (cl->hs_result.peer_is_osd)
            {
                // OSDs are not allowed to execute "primary" operations
                // 请求尚未入队，直接返回权限错误，无需执行队首清理。
                finish_op(cur_op, -EPERM);
                return;
            }
        }
        // 零初始化使新请求从状态 0 入队，未分配的快照指针也保持为空。
        cur_op->op_data = (osd_primary_op_data_t*)calloc_or_die(1, sizeof(osd_primary_op_data_t));
    }
    // 当前上下文保存跨回调使用的快照、子操作计数和错误码。
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 状态 1 仍在等待前一批退出，不能重复入队或提前取走脏记录。
    if (op_data->st == 1)      goto resume_1;
    // 状态 2 已取得队首位置，可以确定本批同步范围。
    else if (op_data->st == 2) goto resume_2;
    // 状态 3 回到副本同步等待点，避免重复提交同步请求。
    else if (op_data->st == 3) goto resume_3;
    // 状态 4 已收齐同步结果，先判断是否允许继续稳定化。
    else if (op_data->st == 4) goto resume_4;
    // 状态 5 保留版本快照，等待各 OSD 完成稳定化。
    else if (op_data->st == 5) goto resume_5;
    // 状态 6 按本阶段结果恢复脏记录或进入删除清理。
    else if (op_data->st == 6) goto resume_6;
    // 状态 7 等待多余副本的删除结果，尚不能移除 PG 中的待删记录。
    else if (op_data->st == 7) goto resume_7;
    // 状态 8 已收齐删除结果，可以决定是否扣除本批待删条目。
    else if (op_data->st == 8) goto resume_8;
    // 只有尚未排队的新请求才应落到这里。
    assert(op_data->st == 0);
    // 同一时刻只让队首接管全局脏集合，后来的同步按到达顺序等待。
    if (syncs_in_progress.size() > 0)
    {
        // Wait for previous syncs, if any
        // FIXME: We may try to execute the current one in parallel, like in Blockstore, but I'm not sure if it matters at all
        // 保留完整请求，由前一批结束时取出新的队首继续执行。
        syncs_in_progress.push_back(cur_op);
        // 记录排队状态，前一批收尾时会把它推进到状态 2。
        op_data->st = 1;
resume_1:
        // 等待期间不采集快照，前一批失败放回的记录仍可纳入本批。
        return;
    }
    else
    {
        // 空队列中的首个请求立即执行，同时占住队首直到完成。
        syncs_in_progress.push_back(cur_op);
    }
resume_2:
    // 以成功作为本批初值，连接检查或子操作失败时再记录错误码。
    op_data->errcode = 0;
    // 清零失败条数，让跳过子操作的路径也能正确判断结果。
    op_data->errors = 0;
    // Floors armed up to this point cover journal entries written before this
    // sync, so a successful sync makes them durable on every holder and they
    // can be dropped at the end (see resume_6)
    // 固定本批覆盖的最大删除序号，等待期间新增的删除留给后续同步。
    op_data->del_seq_snapshot = this->sync_del_seq;
    // 外部请求需验证本连接此前写过的 PG，本机自动同步直接使用全局记录。
    if (cur_op->client_id)
    {
        // 排队期间连接可能已经断开，轮到本请求时重新查找。
        auto it = msgr.clients.find(cur_op->client_id);
        // 找不到原连接时无法再确认它此前提交的写入。
        if (it == msgr.clients.end())
        {
            // Client is already dropped
            // 记录连接失效，直接收尾并让出队首，保留全局脏集合。
            op_data->errcode = -EPIPE;
            goto finish;
        }
        // 取出当前连接独有的脏 PG 清单，检查其同步前提。
        auto cl = it->second;
        // 逐个核验客户端自上次同步以来留下的 PG，任一失效都会中止本次请求。
        for (auto dirty_pg_num: cl->dirty_pgs)
        {
            // 按池号和 PG 编号查当前实例，不能沿用写入时的状态。
            auto pg_it = pgs.find(dirty_pg_num);
            // PG 必须仍存在且带有 ACTIVE 位，这里不要求其他状态位全部清零。
            if (pg_it == pgs.end() || !(pg_it->second.state & PG_ACTIVE))
            {
                // PG is not in a clean state (repeering or stopped), can't sync it
                // It will be removed from dirty_pgs on stop/repeer
                // 无法为原连接确认该 PG 的写入，按连接失效处理并跳过快照。
                op_data->errcode = -EPIPE;
                goto finish;
            }
        }
        // We can forget client's dirty PGs and even skip restoring them on error because
        // a failed SYNC drops the client's connection - there are no legitimate errors for SYNC
        // 验证通过后清空连接记录，之后的新写会重新登记，失败时则断开原连接。
        cl->dirty_pgs.clear();
    }
    // 实际同步按本主 OSD 的全局脏目标执行，集合为空就无需派发。
    if (dirty_osds.size() == 0)
    {
        // Nothing to sync
        // 空批次直接完成，也不推进后面的删除水位。
        goto finish;
    }
    // Save and clear unstable_writes and dirty_pgs
    // In theory it is possible to do in on a per-client basis, but this seems to be an unnecessary complication
    // It would be cool not to copy these here at all, but someone has to deduplicate them by object IDs anyway
    {
        // 记下原始 PG 槽位数，后面即使跳过失效 PG 也沿用这个布局。
        op_data->dirty_pg_count = dirty_pgs.size();
        // 保存去重后的目标 OSD 数，供同步子操作分配空间。
        op_data->dirty_osd_count = dirty_osds.size();
        // 一次分配四段快照，统一由首地址释放，避免异步期间引用可变的全局容器。
        void *dirty_buf = malloc_or_die(
            // 第一段按槽位保存池号与 PG 编号。
            sizeof(pool_pg_num_t)*dirty_pgs.size() +
            // 第二段为每个 PG 保存一个待删前缀的条目数。
            sizeof(uint64_t)*dirty_pgs.size() +
            // 第三段记录本批需要同步的 OSD 编号。
            sizeof(osd_num_t)*dirty_osds.size() +
            // 最后一段按全局待删总数预留对象、版本和目标 OSD 的空间。
            sizeof(obj_ver_osd_t)*this->copies_to_delete_after_sync_count
        );
        // PG 数组同时持有整个缓冲区的起始地址。
        op_data->dirty_pgs = (pool_pg_num_t*)dirty_buf;
        // 越过完整 PG 数组定位计数区，两段使用相同的 PG 下标。
        uint64_t *pg_del_counts = (uint64_t*)((uint8_t*)op_data->dirty_pgs + (sizeof(pool_pg_num_t))*op_data->dirty_pg_count);
        // 每个删除计数占 8 字节，计数区之后才是 OSD 数组。
        op_data->dirty_osds = (osd_num_t*)((uint8_t*)pg_del_counts + 8*op_data->dirty_pg_count);
        // 全局存在延迟删除时才设置尾段指针，后续据此决定是否进入删除阶段。
        if (this->copies_to_delete_after_sync_count)
        {
            // 实际收集的条数从零累加，可能小于全局预留条数。
            op_data->copies_to_delete_count = 0;
            // 跳过全部 OSD 编号，将剩余空间解释为待删副本数组。
            op_data->copies_to_delete = (obj_ver_osd_t*)(op_data->dirty_osds + op_data->dirty_osd_count);
        }
        // 用紧凑下标记录已经纳入快照的有效 PG 数。
        int dpg = 0;
        // 遍历全局脏 PG，逐个保留在途引用并收集其待删副本。
        for (auto dirty_pg_num: dirty_pgs)
        {
            // 其他连接留下的脏 PG 也要按当前状态重新查找。
            auto pg_it = pgs.find(dirty_pg_num);
            // 已消失或不再活跃的 PG 不加入本批，也不增加在途计数。
            if (pg_it == pgs.end() || !(pg_it->second.state & PG_ACTIVE))
                continue;
            // 从有效 PG 取得本批需保护的状态和延迟删除队列。
            auto & pg = pg_it->second;
            // 在异步提交前占用 PG，阻止停止或重新协商过早回收其状态。
            pg.inflight++;
            // 保存该 PG 的键，失败恢复和最终释放引用时按此键查找。
            op_data->dirty_pgs[dpg] = dirty_pg_num;
            // 截取当前队列长度，删除成功后只移除这一段，保留后来追加的副本。
            pg_del_counts[dpg] = pg.copies_to_delete_after_sync.size();
            // 有尾段空间且当前 PG 确有待删项时，才把这些条目纳入批量删除。
            if (this->copies_to_delete_after_sync_count && pg.copies_to_delete_after_sync.size() > 0)
            {
                // 检查当前 PG 的全部条目能装进快照剩余容量。
                assert(pg.copies_to_delete_after_sync.size() <= this->copies_to_delete_after_sync_count - op_data->copies_to_delete_count);
                // 按条目大小换算字节数，复制到已收集条目之后，原队列暂时不动。
                memcpy(
                    op_data->copies_to_delete + op_data->copies_to_delete_count,
                    pg.copies_to_delete_after_sync.data(),
                    sizeof(obj_ver_osd_t)*pg.copies_to_delete_after_sync.size()
                );
                // 更新有效条目总数，同时确定下一组副本的写入起点。
                op_data->copies_to_delete_count += pg.copies_to_delete_after_sync.size();
            }
            // 只有实际持有在途引用的 PG 才占用一个有效槽位。
            dpg++;
        }
        // 将跳过失效 PG 后剩下的尾部槽位全部标成无效。
        while (dpg < op_data->dirty_pg_count)
        {
            // PG 编号 0 表示没有对应引用，后续遍历也不会读取该槽的删除计数。
            op_data->dirty_pgs[dpg++] = { 0, 0 };
        }
        // 本批 PG 已由快照接管，全局集合重新接收同步期间的写入。
        dirty_pgs.clear();
        // 复用下标，从 OSD 数组的第一个位置开始填充。
        dpg = 0;
        // 将去重后的每个脏 OSD 固定到本批目标列表。
        for (auto osd_num: dirty_osds)
        {
            // 保留原始目标编号，派发和失败恢复都使用这份列表。
            op_data->dirty_osds[dpg++] = osd_num;
        }
        // 清空全局目标集合，使等待期间再次变脏的 OSD 能进入下一批。
        dirty_osds.clear();
    }
    // 只有登记了待稳定版本才构造分组，单纯的复制池延迟写无需这一步。
    if (unstable_writes.size() > 0)
    {
        // 每个分组记录目标 OSD 和它在版本数组中占用的连续区间。
        op_data->unstable_write_osds = new std::vector<unstable_osd_num_t>();
        // 每个 OSD 与对象组成的唯一键对应一个待稳定版本。
        op_data->unstable_writes = new obj_ver_id[this->unstable_writes.size()];
        // 用 OSD 编号 0 表示尚未开始第一组。
        osd_num_t last_osd = 0;
        // 两个下标以版本条目为单位，分别指向组首和下一个空位。
        int last_start = 0, last_end = 0;
        // 映射先按 OSD 排序，同一目标的各对象版本可连续写入同一组。
        for (auto it = this->unstable_writes.begin(); it != this->unstable_writes.end(); it++)
        {
            // 从对象的 inode 取池号，再按对象映射确定所属 PG。
            pool_pg_num_t wpg = {
                .pool_id = INODE_POOL(it->first.oid.inode),
                .pg_num = map_to_pg(it->first.oid),
            };
            // Should already be protected by dirty_pgs - any object in unstable_writes
            // should also be represented by an entry in dirty_pgs
            // 待稳定对象应由前面纳入快照的活跃 PG 保护，发现状态不符立即触发断言。
            assert(pgs.at(wpg).state & PG_ACTIVE);
            // 目标编号变化说明上一组已经收齐，当前条目属于新组。
            if (last_osd != it->first.osd_num)
            {
                // 首个目标出现时还没有上一组可提交。
                if (last_osd != 0)
                {
                    // 保存上一组的目标及版本区间，稍后每组派发一个稳定化子操作。
                    op_data->unstable_write_osds->push_back((unstable_osd_num_t){
                        .osd_num = last_osd,
                        // 起点是版本数组下标，供本地和远端子操作定位数据。
                        .start = last_start,
                        // 区间长度是版本条数，远端发送时再换算成字节数。
                        .len = last_end - last_start,
                    });
                }
                // 切换到当前条目所属的目标 OSD。
                last_osd = it->first.osd_num;
                // 新组从上一组末尾的下一个空位开始。
                last_start = last_end;
            }
            // 把分块对象 ID 和待确认版本复制到请求持有的连续数组中。
            op_data->unstable_writes[last_end] = (obj_ver_id){
                // 保留分块角色位，使目标 OSD 能定位具体分块。
                .oid = it->first.oid,
                // 固定取快照时的版本，后续新写不会改动本次确认目标。
                .version = it->second,
            };
            // Deletes of these objects must wait while this snapshot is in flight
            // 为这一条版本增加引用，按去掉角色位的对象键阻挡同一对象的删除。
            add_stabilize_refs(&(op_data->unstable_writes[last_end]), 1);
            // 将组尾推进到下一条版本的写入位置。
            last_end++;
        }
        // 最后一组没有后续目标变化来触发收尾，需要单独登记。
        if (last_osd != 0)
        {
            // 补上最后一个 OSD 的版本区间，使派发和释放引用都覆盖数组尾部。
            op_data->unstable_write_osds->push_back((unstable_osd_num_t){
                .osd_num = last_osd,
                .start = last_start,
                .len = last_end - last_start,
            });
        }
        // 快照及删除引用均已就绪，清空原映射以接收之后的新版本。
        this->unstable_writes.clear();
    }
    // 只有全部写都立即提交时才跳过显式同步，后面仍单独判断是否存在待稳定版本。
    if (immediate_commit != IMMEDIATE_ALL)
    {
        // SYNC
        // 向本机块存储和已连接的目标 OSD 提交同步，未连接的远端不会计入实际子操作数。
        submit_primary_sync_subops(cur_op);
resume_3:
        // 只有实际派发了子操作才等待回调，零个目标时直接检查结果。
        if (op_data->n_subops > 0)
        {
            // 记住同步等待点，最后一个结果到达后由回调把状态推进到 4。
            op_data->st = 3;
            // 保留快照和 PG 引用，把执行权交还事件循环。
            return;
        }
resume_4:
        // 任一同步子操作失败都不能继续确认这批对象版本。
        if (op_data->errors > 0)
        {
            // 跳过稳定化，直接恢复本批取走的脏记录。
            goto resume_6;
        }
    }
    // 没有待稳定版本时，副本同步之后即可检查删除清理条件。
    if (op_data->unstable_writes)
    {
        // Stabilize version sets, if any
        // 按 OSD 分组提交稳定化，本地传版本条数，远端协议传版本数组的字节长度。
        submit_primary_stab_subops(cur_op);
resume_5:
        // 有稳定化子操作时，必须等本组所有目标返回才能处理快照。
        if (op_data->n_subops > 0)
        {
            // 状态 5 等待稳定化完成，汇齐成功与失败结果后进入状态 6。
            op_data->st = 5;
            // 子操作仍引用版本数组，此处不能释放快照或唤醒删除。
            return;
        }
    }
resume_6:
    // 同步、稳定化或后续批量删除失败都走这里，恢复待办记录供下一批重试。
    if (op_data->errors > 0)
    {
        // Return PGs and OSDs back into their dirty sets
        // 逐槽检查原先纳入本批的 PG，避免把已退出服务的 PG 重新标脏。
        for (int i = 0; i < op_data->dirty_pg_count; i++)
        {
            // 编号为零的填充槽没有对应 PG。
            if (op_data->dirty_pgs[i].pg_num != 0)
            {
                // 跨过异步等待后重新查询 PG 的当前状态。
                auto pg_it = pgs.find(op_data->dirty_pgs[i]);
                // 仅恢复仍存在且处于活跃状态的 PG。
                if (pg_it != pgs.end() && (pg_it->second.state & PG_ACTIVE))
                {
                    // 合并到现有脏集合，保留等待期间新写登记的其他 PG。
                    dirty_pgs.insert(op_data->dirty_pgs[i]);
                }
            }
        }
        // 按原始快照遍历全部同步目标，即使部分子操作已成功也一并重新登记。
        for (int i = 0; i < op_data->dirty_osd_count; i++)
        {
            // 让下一次同步重新考虑该 OSD，集合会合并重复目标。
            dirty_osds.insert(op_data->dirty_osds[i]);
        }
        // 若本批还接管了版本映射，需要把未能整体确认的版本合并回去。
        if (op_data->unstable_writes)
        {
            // Return objects back into the unstable write set
            // 从分组中恢复目标 OSD，版本数组自身只保存对象和版本。
            for (auto unstable_osd: *(op_data->unstable_write_osds))
            {
                // 在当前目标的连续区间内逐条检查版本是否仍应重试。
                for (int i = 0; i < unstable_osd.len; i++)
                {
                    // Except those from peered PGs
                    // 用组首下标加组内偏移取出这条分块版本。
                    auto & w = op_data->unstable_writes[unstable_osd.start + i];
                    // 根据快照中的对象重新计算池号与 PG 编号。
                    pool_pg_num_t wpg = {
                        .pool_id = INODE_POOL(w.oid.inode),
                        .pg_num = map_to_pg(w.oid),
                    };
                    // 查找重试时仍负责该对象的 PG。
                    auto pg_it = pgs.find(wpg);
                    // PG 已消失或退出活跃状态时，不把旧版本放回待稳定集合。
                    if (pg_it != pgs.end() && (pg_it->second.state & PG_ACTIVE))
                    {
                        // 用目标 OSD 和分块对象 ID 找到新写留下的版本，缺项时从零开始。
                        uint64_t & dest = this->unstable_writes[(osd_object_id_t){
                            .osd_num = unstable_osd.osd_num,
                            .oid = w.oid,
                        }];
                        // 保留两者中较大的版本，避免失败的旧批次覆盖等待期间的新写。
                        dest = dest < w.version ? w.version : dest;
                        // 恢复版本的同时标脏所属 PG，下一批才能为它持有在途引用。
                        dirty_pgs.insert(wpg);
                    }
                }
            }
        }
    }
    // 同步和所需的稳定化都无错误，才允许解除旧删除的版本保护并清理多余副本。
    else
    {
        // Deletes floored before the sync start are now durable everywhere
        // One watermark covers the whole OSD
        // 有墓碑待恢复且本批覆盖了更新的删除序号时，才需要重新扫描墓碑。
        if (op_data->del_seq_snapshot > sync_del_done && tombstone_objects > 0)
        {
            // 将完成水位推进到批次起点，之后登记的删除仍需等待下一次同步。
            sync_del_done = op_data->del_seq_snapshot;
            // 清空墓碑扫描的 PG 游标，重新检查先前因水位不足而跳过的 PG。
            recovery_last_pg[OSD_REC_TOMBSTONE] = {};
            // 同时重置对象游标，使新满足条件的墓碑不会被旧位置略过。
            recovery_last_oid[OSD_REC_TOMBSTONE] = {};
            // 保留其他状态位并开启恢复工作，由恢复选择逻辑检查删除水位。
            peering_state = peering_state | OSD_RECOVERING;
        }
        // 分别清理本批 PG 的删除版本下限，这一步不依赖是否存在墓碑。
        for (int i = 0; i < op_data->dirty_pg_count; i++)
        {
            // 跳过没有实际纳入快照的 PG 槽位。
            if (op_data->dirty_pgs[i].pg_num == 0)
            {
                continue;
            }
            // 根据快照键取得当前 PG 的删除版本表。
            auto pg_it = pgs.find(op_data->dirty_pgs[i]);
            // PG 已不存在时没有可清理的版本下限。
            if (pg_it == pgs.end())
            {
                continue;
            }
            // 逐对象核对删除序号，遍历中可能删除当前条目。
            for (auto dv = pg_it->second.del_version.begin(); dv != pg_it->second.del_version.end(); )
            {
                // 只有在本批取快照前已经登记的删除才被这次同步覆盖。
                if (dv->second.seq <= op_data->del_seq_snapshot)
                {
                    // 撤销已覆盖的版本下限，使用擦除返回的下一个位置继续遍历。
                    dv = pg_it->second.del_version.erase(dv);
                }
                else
                {
                    // 较新的删除仍需约束后续写入分配的版本，保留该项并继续。
                    dv++;
                }
            }
        }
        // 已预留待删数组时进入清理阶段，实际提交数量以本批收集的条数为准。
        if (op_data->copies_to_delete)
        {
            // Actually delete copies which we wanted to delete
            // 按快照中的对象、版本和 OSD 发起普通副本删除，不生成新的墓碑。
            submit_primary_del_batch(cur_op, op_data->copies_to_delete, op_data->copies_to_delete_count);
resume_7:
            // 实际收集到待删副本才需要等待，空批次直接检查删除结果。
            if (op_data->n_subops > 0)
            {
                // 状态 7 等待删除回调，最后一个结果到达后推进到状态 8。
                op_data->st = 7;
                // 删除尚未全部确认，PG 原队列及其计数保持不变。
                return;
            }
resume_8:
            // 即使只有部分副本删除失败，也不能按整批成功扣减待删记录。
            if (op_data->errors > 0)
            {
                // 保留待删前缀并恢复脏集合，前面已推进的删除水位不会回退。
                goto resume_6;
            }
            {
                // 从快照第二段重新取得每个 PG 在批次开始时的待删条数。
                uint64_t *pg_del_counts = (uint64_t*)((uint8_t*)op_data->dirty_pgs + (sizeof(pool_pg_num_t))*op_data->dirty_pg_count);
                // 删除全部成功后，逐个 PG 核销本批处理的队列前缀。
                for (int i = 0; i < op_data->dirty_pg_count; i++)
                {
                    // 无效槽位没有初始化删除计数，必须在读取之前跳过。
                    if (op_data->dirty_pgs[i].pg_num == 0)
                        continue;
                    // Protected by inflight++
                    // 快照持有的在途引用尚未释放，此处仍可按键访问该 PG。
                    auto & pg = pgs.at(op_data->dirty_pgs[i]);
                    // 取出快照记录的条数，不能用可能已经增长的当前队列长度。
                    auto n = pg_del_counts[i];
                    // 核对全局待删总数足以扣除该 PG 的已完成条目。
                    assert(copies_to_delete_after_sync_count >= n);
                    // 从整个主 OSD 的待删计数中扣除这一批已确认的副本。
                    copies_to_delete_after_sync_count -= n;
                    // 仅擦除队首的 n 条，异步等待期间新追加的副本留到下一批。
                    pg.copies_to_delete_after_sync.erase(pg.copies_to_delete_after_sync.begin(), pg.copies_to_delete_after_sync.begin()+n);
                    // 错位对象和延迟删除队列都已清空，且仍带错位标记时才更新 PG 状态。
                    if (!pg.misplaced_objects.size() && !pg.copies_to_delete_after_sync.size() && (pg.state & PG_HAS_MISPLACED))
                    {
                        // 只清除错位标记，保留 PG 的其他状态位。
                        pg.state = pg.state & ~PG_HAS_MISPLACED;
                        // 将清理完成后的 PG 状态交给状态上报路径。
                        report_pg_state(pg);
                    }
                }
            }
            // 完全延迟提交时，本轮同步之后执行的删除还需要下一轮同步。
            if (immediate_commit == IMMEDIATE_NONE)
            {
                // Mark OSDs as dirty because deletions have to be synced too!
                // 逐条查看本批已删除的副本，找出产生新脏数据的目标 OSD。
                for (int i = 0; i < op_data->copies_to_delete_count; i++)
                {
                    // 从仍保留的删除快照取得实际承接删除的分块位置。
                    auto & chunk = op_data->copies_to_delete[i];
                    // 将删除目标重新标脏，同一 OSD 上的多次删除只需登记一次。
                    this->dirty_osds.insert(chunk.osd_num);
                }
            }
        }
    }
    // 成功清理或失败恢复结束后，逐一归还本批持有的 PG 在途引用。
    for (int i = 0; i < op_data->dirty_pg_count; i++)
    {
        // 只有取快照时实际增加过在途计数的槽位才需要归还。
        if (op_data->dirty_pgs[i].pg_num != 0)
        {
            // 用快照键取得仍受本批引用保护的 PG。
            auto & pg = pgs.at(op_data->dirty_pgs[i]);
            // 递减计数并尝试推进停止或重新协商，此后不能继续依赖该 PG 的原状态。
            rm_inflight(pg);
        }
    }
finish:
    // FIXME: Free those in the destructor (not here)?
    // 连接检查失败或空批次可能没有分配共享快照，按首地址判断是否需要释放。
    if (op_data->dirty_pgs)
    {
        // 按首地址一次释放 PG、删除计数、OSD 和待删副本四段数据。
        free(op_data->dirty_pgs);
        // 清除首地址及指向同一缓冲区内部的两个指针，避免后续再访问。
        op_data->dirty_pgs = NULL;
        op_data->dirty_osds = NULL;
        op_data->copies_to_delete = NULL;
    }
    // 只有构造过稳定化快照的请求才持有对象引用和独立版本数组。
    if (op_data->unstable_writes)
    {
        // Releases the delete waits held by this snapshot
        // 按原分组遍历全部版本区间，逐条抵消取快照时增加的引用。
        for (auto & run: *(op_data->unstable_write_osds))
        {
            // 同一对象的最后一个引用归零时，将等待删除的请求放入唤醒队列。
            remove_stabilize_refs(op_data->unstable_writes + run.start, run.len);
        }
        // 所有引用都已归还，释放记录各 OSD 区间的分组容器。
        delete op_data->unstable_write_osds;
        // 稳定化回调和引用清理均已结束，可以释放连续版本数组。
        delete[] op_data->unstable_writes;
        // 将两份已释放的快照指针一起清空。
        op_data->unstable_writes = NULL;
        op_data->unstable_write_osds = NULL;
    }
    // 已入队的外部同步一旦失败就断开原连接，内部自动同步则通过回调接收错误。
    if (cur_op->client_id && op_data->errcode)
    {
        // Forcibly drop client's connection instead of returning the error
        // 让客户端按连接中断处理未确认的写入，不能继续沿用已清空的连接脏记录。
        msgr.stop_client(cur_op->client_id);
    }
    // 释放请求上下文并填写结果，内部请求直接调用回调，外部回复交给消息队列。
    finish_op(cur_op, op_data->errcode);
    // 完成回调可能追加新同步，但本次完成的请求仍应占据队首。
    assert(syncs_in_progress.front() == cur_op);
    // 从串行队列移除已完成请求，之后不再访问它的上下文。
    syncs_in_progress.pop_front();
    // 用局部列表保存本轮可继续执行的删除请求。
    std::vector<osd_op_t*> delete_wakeups_local;
    // 先交换出当前唤醒列表，避免恢复删除时新增的等待项干扰本次遍历。
    delete_wakeups_local.swap(delete_wakeups);
    // 逐个恢复已经解除稳定化等待的删除请求。
    for (osd_op_t *op: delete_wakeups_local)
    {
        // 让删除状态机从保存的进度继续，重新处理该对象的删除条件。
        continue_primary_del(op);
    }
    // 唤醒删除后再次检查同步队列，有等待者就直接接手下一批。
    if (syncs_in_progress.size() > 0)
    {
        // 取最早排队的同步请求，保持同步批次的先后顺序。
        cur_op = syncs_in_progress.front();
        // 切换到新队首自己的上下文，前一批的上下文已由 finish_op 释放。
        op_data = cur_op->op_data;
        // 将新队首从排队状态 1 推进到可以采集快照的状态 2。
        op_data->st++;
        // 在当前调用内开始下一批，重新检查连接并接收此前恢复或新增的脏记录。
        goto resume_2;
    }
}
