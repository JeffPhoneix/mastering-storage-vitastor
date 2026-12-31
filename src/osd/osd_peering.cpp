// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include <netinet/tcp.h>
#include <sys/epoll.h>

#include <algorithm>

#include "str_util.h"
#include "osd.h"

// Peering loop
// 主循环按工作标记推进各 PG 的协商、版本清理、恢复和巡检。
void osd_t::handle_peers()
{
    // 上一次清单计算让出事件循环期间，暂缓扫描待协商的 PG。
    if ((peering_state & OSD_PEERING_PGS) && peering_yield_timer_id < 0)
    {
        // 记录本轮是否还有 PG 在等锁或对象清单。
        bool still = false;
        // 同一台主 OSD 可以同时为多个 PG 收集副本状态。
        for (auto & p: pgs)
        {
            // 只推进已经进入协商阶段的 PG，等待旧请求退出的 PG 另由完成回调唤醒。
            if (p.second.state == PG_PEERING)
            {
                // 返回真表示已经合并过一组清单，即使计算结果不允许激活也要让出本轮。
                if (continue_pg_peering(p.second))
                {
                    // 把执行机会还给网络收发，避免连续计算大 PG 耽误心跳。
                    return;
                }
                else
                {
                    // 尚未完成计算，保留协商工作位供后续循环复查。
                    still = true;
                }
            }
        }
        // 完整扫描后没有待推进的 PG，才可撤销全局协商标记。
        if (!still)
        {
            // Done all PGs
            peering_state = peering_state & ~OSD_PEERING_PGS;
        }
    }
    // 回滚和稳定化会修改副本，处于只读模式时不提交这些动作。
    if ((peering_state & OSD_FLUSHING_PGS) && !readonly)
    {
        // 已经提交但尚未完成的刷新批次也算待处理工作。
        bool still = false;
        // 检查所有 PG，允许不同 PG 各自推进一批版本清理。
        for (auto & p: pgs)
        {
            // PG 必须已激活且仍有未清理版本，其他附加状态不妨碍刷新。
            if ((p.second.state & (PG_ACTIVE | PG_HAS_UNCLEAN)) == (PG_ACTIVE | PG_HAS_UNCLEAN))
            {
                // 同一 PG 的上一批可能还在等 epoch 上报或子请求应答。
                if (!p.second.flush_batch)
                {
                    // 按对象边界组织回滚和稳定化请求，必要时先上报版本历史。
                    submit_pg_flush_ops(p.second);
                }
                // 本轮见过未清理状态，下一轮再确认它是否已经消失。
                still = true;
            }
        }
        // 全部活动 PG 都不再需要刷新时，才放行后续恢复。
        if (!still)
        {
            // 保留其他工作位，并允许下面的恢复分支在本轮运行。
            peering_state = peering_state & ~OSD_FLUSHING_PGS | OSD_RECOVERING;
        }
    }
    // 有刷新工作时暂停恢复选取，避免依据尚未处理完的版本修复副本。
    if (!(peering_state & OSD_FLUSHING_PGS) && (peering_state & OSD_RECOVERING) && !readonly)
    {
        // 恢复队列尚有空位却选不到对象时返回假，退避中的 PG 可由定时器重新唤醒。
        if (!continue_recovery())
        {
            // 暂停主动扫描，已经发出的恢复请求仍由各自回调收尾。
            peering_state = peering_state & ~OSD_RECOVERING;
        }
    }
    // 巡检有独立的调度标记，此处不以刷新是否结束为前提。
    if (peering_state & OSD_SCRUBBING)
    {
        // 巡检被禁用或本轮没有后续工作时停止轮询。
        if (!continue_scrub())
        {
            // 下次巡检到期时由调度器重新置位。
            peering_state = peering_state & ~OSD_SCRUBBING;
        }
    }
}

// 入站 OSD 断连后，解除本机作为副本替该主节点保存的 PG 锁。
void osd_t::break_pg_locks(osd_num_t peer_osd)
{
    // 锁表以池号和 PG 号为键，需逐项查找同一主节点占用的全部 PG。
    for (auto lock_it = pg_locks.begin(); lock_it != pg_locks.end(); )
    {
        // 只撤销断连主节点的所有权，保留其他主节点的锁。
        if (lock_it->second.primary_osd == peer_osd)
        {
            if (log_level > 3)
            {
                printf("Break PG %u/%u lock on disconnection of OSD %ju\n", lock_it->first.pool_id, lock_it->first.pg_num, peer_osd);
            }
            // 先取得下一项再删除当前锁，后续主节点可以重新申请该 PG。
            pg_locks.erase(lock_it++);
        }
        else
            // 未删除的记录需要显式移到下一项。
            lock_it++;
    }
}

// 连接建立、断开或对端状态消失时，找出需要重新核对副本的 PG。
void osd_t::repeer_pgs(osd_num_t peer_osd)
{
    // Re-peer affected PGs
    // 一个对端可能同时保存多个 PG 的当前副本或历史副本。
    for (auto & p: pgs)
    {
        auto & pg = p.second;
        // 每个 PG 单独判断本次成员变化是否影响它。
        bool repeer = false;
        // 正在停用或已经等待重新协商的 PG 无需再发起一次状态切换。
        if (pg.state & (PG_PEERING | PG_ACTIVE | PG_INCOMPLETE))
        {
            // 历史成员也可能带回有效版本，因此不能只查当前写入目标。
            for (osd_num_t pg_osd: pg.all_peers)
            {
                // 成员编号命中即可确定该 PG 的可达集合可能改变。
                if (pg_osd == peer_osd)
                {
                    // 结束成员扫描后再重建 PG，避免遍历期间改动成员集合。
                    repeer = true;
                    break;
                }
            }
            // 未包含该对端的 PG 继续沿用原有协商结果。
            if (repeer)
            {
                // Repeer this pg
                printf("[PG %u/%u] Repeer because of OSD %ju\n", pg.pool_id, pg.pg_num, peer_osd);
                // 撤销旧活动状态，并根据在途操作决定能否立即重新枚举。
                repeer_pg(pg);
            }
        }
    }
}

// 将 PG 从原来的服务阶段切换到等待重新协商的阶段。
void osd_t::repeer_pg(pg_t & pg)
{
    // 先清理本 PG 未同步的写入记录和关联连接，阻止旧版本随后被稳定化。
    drop_dirty_pg_connections({ .pool_id = pg.pool_id, .pg_num = pg.pg_num });
    // 清除互斥的生命周期状态并撤销 ACTIVE，保留对象异常等附加标记。
    pg.state = pg.state & ~PG_STARTING & ~PG_PEERING & ~PG_INCOMPLETE & ~PG_ACTIVE & ~PG_STOPPING & ~PG_OFFLINE | PG_REPEERING;
    // 普通在途操作归零且没有刷新批次便可重新协商，锁差异留给后续协调。
    if (pg.can_repeer())
    {
        // 旧操作已不再使用对象状态，可以立即按当前连接重建成员集合。
        start_pg_peering(pg);
    }
    else
    {
        // Stop accepting new operations, wait for current ones to finish or fail
        // 发布等待状态并调整对端所见的 PG 状态，后续完成事件会再次检查条件。
        report_pg_state(pg);
        // 对卡在刷新动作后的对象写队列返回 -EPIPE，避免它们一直占用在途计数。
        pg_cancel_flush_waiting_ops(pg);
    }
}

// Reset PG state (when peering or stopping)
// 停用或重新协商时撤回旧对象分类及其统计，保留用于重新判定的目标和历史。
void osd_t::reset_pg(pg_t & pg)
{
    // 上轮参与枚举的成员将按当前连接重新选取。
    pg.cur_peers.clear();
    // 对端可能已经重连，不能沿用上轮不可达名单。
    pg.dead_peers.clear();
    // 旧副本位置组合对应的共享对象状态不再适用于新一轮协商。
    pg.state_dict.clear();
    // 先从 OSD 总数扣除本 PG 尚待同步后删除的副本数。
    copies_to_delete_after_sync_count -= pg.copies_to_delete_after_sync.size();
    // 旧位置上的删除计划必须由新版本判断重新确定。
    pg.copies_to_delete_after_sync.clear();
    // 损坏对象使用 PG 独立计数，先撤销它对全局统计的贡献。
    corrupted_objects -= pg.corrupted_count;
    // 以下分类必须在清空容器前按各自条目数从 OSD 汇总中扣回。
    inconsistent_objects -= pg.inconsistent_objects.size();
    // 撤销上轮判定为数据不足的对象数。
    incomplete_objects -= pg.incomplete_objects.size();
    // 撤销副本位置偏离目标布局的对象数。
    misplaced_objects -= pg.misplaced_objects.size();
    // 撤销仍需补齐副本或分片的对象数。
    degraded_objects -= pg.degraded_objects.size();
    // 墓碑清理对象也会在下一轮枚举时重新计入。
    tombstone_objects -= pg.tomb_objects.size();
    // 清零本地损坏计数，防止下次重置重复扣减。
    pg.corrupted_count = 0;
    // 清空旧的异常对象索引，后续读写和修复不能再引用旧位置判断。
    pg.inconsistent_objects.clear();
    pg.incomplete_objects.clear();
    // 丢弃旧布局下选出的迁移与降级恢复候选。
    pg.misplaced_objects.clear();
    pg.degraded_objects.clear();
    // 删除标记是否仍需清理，要由重新取得的清单决定。
    pg.tomb_objects.clear();
    // 放弃依据旧清单制定的回滚和稳定化动作。
    pg.flush_actions.clear();
    // 清除刷新前临时指定的对象读取版本。
    pg.ver_override.clear();
    // 清零以微秒计的恢复重试时刻和退避时长，让新状态可立即参与选取。
    pg.recovery_retry_us = pg.recovery_backoff_us = 0;
    // 若仍挂有批次对象，释放其保存的各副本动作列表。
    if (pg.flush_batch)
    {
        delete pg.flush_batch;
    }
    // 让后续调度明确看到本 PG 已无刷新批次。
    pg.flush_batch = NULL;
    // Protected by inflight - reset_pg is impossible with active inflight operations
    // 等待写入也占用 inflight，重置时队列必须已经排空。
    assert(!pg.write_queue.size());
    // Just check that unstable_writes are cleared on stop/repeer and not re-added
    // 核查全局不稳定写入表，确认清理后没有旧请求重新登记本 PG。
    for (auto uw: unstable_writes)
    {
        // 不同池可有同号 PG，必须同时匹配 inode 所属池和对象映射结果。
        bool this_pg = INODE_POOL(uw.first.oid.inode) == pg.pool_id && map_to_pg(uw.first.oid) == pg.pg_num;
        // 残留记录可能让后续同步操作稳定化已经重新判定的版本。
        assert(!this_pg);
    }
}

// Drop connections of clients who have this PG in dirty_pgs
// 使本 PG 上尚未完成同步的客户端连接失效，并撤销主节点的待同步记录。
void osd_t::drop_dirty_pg_connections(pool_pg_num_t pg)
{
    // 全部写入立即提交时无需清理延迟同步所维护的脏状态。
    if (immediate_commit != IMMEDIATE_ALL)
    {
        // Forget this PG's unstable_writes
        // If we don't do that we may create a race with STABILIZE after LIST
        // 遍历各副本的未稳定版本，其他 PG 的记录仍需留给后续同步。
        for (auto it = unstable_writes.begin(); it != unstable_writes.end();)
        {
            // 按池号和对象映射出的 PG 号精确定位本次要放弃的写入。
            if (INODE_POOL(it->first.oid.inode) == pg.pool_id && map_to_pg(it->first.oid) == pg.pg_num)
                // 删除命中记录并把迭代器推进到下一条。
                unstable_writes.erase(it++);
            else
                it++;
        }
        // 先保存连接编号，避免断连回调在遍历期间改变客户端表。
        std::vector<uint64_t> to_stop;
        // 每条连接单独记录其写过但尚未完成同步的 PG。
        for (auto & cp: msgr.clients)
        {
            // 只有依赖该 PG 旧写入结果的客户端才需要重新建立连接。
            if (cp.second->dirty_pgs.find(pg) != cp.second->dirty_pgs.end())
            {
                // 保存编号而非连接指针，后续断连可能释放连接对象。
                to_stop.push_back(cp.second->client_id);
            }
        }
        // 收集结束后再逐条关闭，允许消息层同步清理关联请求。
        for (auto client_id: to_stop)
        {
            // 让客户端感知旧连接已失效，不能继续在其上确认这批写入。
            msgr.stop_client(client_id);
        }
        // 从 OSD 级待同步集合中移除本 PG，其他 PG 仍可正常同步。
        dirty_pgs.erase({ .pool_id = pg.pool_id, .pg_num = pg.pg_num });
    }
}

// Repeer on each connect/disconnect peer event
// 依据当前连接、目标布局和历史布局判断能否开始收集对象版本。
void osd_t::start_pg_peering(pg_t & pg)
{
    // 重新进入协商阶段，旧的活动和异常状态都由本轮重新判定。
    pg.state = PG_PEERING;
    // 让主循环持续检查锁和清单的异步完成情况。
    this->peering_state |= OSD_PEERING_PGS;
    // 撤回上轮对象统计和刷新计划，已有协商清单稍后按成员筛选。
    reset_pg(pg);
    // Try to connect with current peers if they're up, but we don't have connections to them
    // Otherwise we may erroneously decide that the pg is incomplete :-)
    // 只要仍有已登记在线却尚未连通的成员，就不能认定连接准备完毕。
    bool all_connected = true;
    // 连接范围包括历史上可能保存有效版本的 OSD。
    for (auto pg_osd: pg.all_peers)
    {
        // 本机可直接访问块存储，已连接的远端也无需重复发起连接。
        if (pg_osd != this->osd_num &&
            msgr.osd_peers.find(pg_osd) == msgr.osd_peers.end())
        {
            // 消息层已在尝试连接的目标由原有连接流程继续处理。
            if (msgr.wanted_peers.find(pg_osd) == msgr.wanted_peers.end())
                // 将当前登记的地址状态交给消息层尝试建连。
                msgr.connect_peer(pg_osd, st_cli->peer_states[pg_osd]);
            // 仍有状态记录意味着可能只是网络不通，不能直接把它当作已下线。
            if (!st_cli->peer_states[pg_osd].is_null())
                // 记住存在尚未连通的在线成员，继续检查其余成员。
                all_connected = false;
        }
    }
    // 不允许网络分区时，即使已连接目标达到最小数量也要等待。
    if (!all_connected && !allow_net_split)
    {
        // Wait until all OSDs are either connected or their /osd/state disappears from etcd
        // 标记暂不可启动，仍继续计算成员并清理上一轮的异步请求。
        pg.state = PG_INCOMPLETE;
        // Fall through to cleanup list results
    }
    // Calculate current write OSD set
    // 从零统计当前可用于写入的目标角色数，不把额外历史成员算进去。
    pg.pg_cursize = 0;
    // 角色数组与目标布局等长，使不可达分片仍保留原来的下标。
    pg.cur_set.resize(pg.target_set.size());
    // 重新生成仅包含可用角色的紧凑位置列表。
    pg.cur_loc_set.clear();
    // 按目标角色顺序检查每个副本或纠删码分片。
    for (int role = 0; role < pg.target_set.size(); role++)
    {
        // 本机和已连接目标保留 OSD 编号，缺失角色以零占位。
        pg.cur_set[role] = pg.target_set[role] == this->osd_num ||
            msgr.osd_peers.find(pg.target_set[role]) != msgr.osd_peers.end() ? pg.target_set[role] : 0;
        // 空槽不计入可写数量，也不生成实际存储位置。
        if (pg.cur_set[role] != 0)
        {
            // 这里累计的是可用角色数，稍后与池的最小写入要求比较。
            pg.pg_cursize++;
            // 同时保留角色号和所在 OSD，供后续对象布局判断使用。
            pg.cur_loc_set.push_back({
                .role = (uint64_t)role,
                .osd_num = pg.cur_set[role],
                // 初始位置没有异常标记，具体对象的异常由清单比较判定。
                .loc_bad = 0,
            });
        }
    }
    // 可用目标数不足 pg_minsize 时，历史成员再多也不能补足当前写入布局。
    if (pg.pg_cursize < pg.pg_minsize)
    {
        // FIXME: Incomplete EC PGs may currently easily lead to write hangs ("slow ops" in OSD logs)
        // because such PGs don't flush unstable entries on secondary OSDs so they can't remove these
        // entries from their journals...
        // 阻止本轮激活，等待成员或最小副本要求发生变化。
        pg.state = PG_INCOMPLETE;
    }
    // 用有序集合去重，避免对同一 OSD 重复请求版本清单。
    std::set<osd_num_t> cur_peers;
    // 单独保留未参与本轮枚举的成员，以便跟踪可能遗留的副本。
    std::set<osd_num_t> dead_peers;
    // 枚举范围取全部潜在持有者，可能比当前目标角色集合更大。
    for (auto pg_osd: pg.all_peers)
    {
        // 本机总能走本地枚举路径，远端则必须有现存连接。
        if (pg_osd == this->osd_num || msgr.osd_peers.find(pg_osd) != msgr.osd_peers.end())
            // 可达的历史成员也要参与版本比较。
            cur_peers.insert(pg_osd);
        else
            // 未连通成员暂不发 LIST，保留其身份供后续重连时核查。
            dead_peers.insert(pg_osd);
    }
    // 固定本轮锁协调和收集清单所使用的成员名单。
    pg.cur_peers.insert(pg.cur_peers.begin(), cur_peers.begin(), cur_peers.end());
    // 保存本轮未能检查的成员，供对象状态计算识别缺失位置。
    pg.dead_peers.insert(pg.dead_peers.begin(), dead_peers.begin(), dead_peers.end());
    // 有历史布局时还要检查旧版本是否可能只存在于不可达成员上。
    if (pg.target_history.size())
    {
        // Refuse to start PG if no peers are available from any of the historical OSD sets
        // (PG history is kept up to the latest active+clean state)
        // 每一组历史布局独立检查，不能把不同布局的可达数量相加。
        for (auto & history_set: pg.target_history)
        {
            // 分别统计历史布局实际分配的角色数和其中当前可达的角色数。
            int nonzero = 0, found = 0;
            // 逐槽核对历史 OSD，保留该布局自身的可恢复性判断。
            for (auto history_osd: history_set)
            {
                // 零表示当时就没有分配成员，不能作为数据来源。
                if (history_osd != 0)
                {
                    // 即使成员当前失联，它仍计入历史布局原有的有效槽数。
                    nonzero++;
                    // 本地或已经连通的历史成员才可为本轮提供清单。
                    if (history_osd == this->osd_num ||
                        msgr.osd_peers.find(history_osd) != msgr.osd_peers.end())
                    {
                        // 累加这一组历史布局中现在可检查的成员数量。
                        found++;
                    }
                }
            }
            // 原本足以组成数据的历史布局，如今仍须能找到至少 pg_data_size 个成员。
            if (nonzero >= pg.pg_data_size && found < pg.pg_data_size)
            {
                // 任一符合检查条件的历史布局缺少足够成员，就不能据现有清单激活。
                pg.state = PG_INCOMPLETE;
            }
        }
    }
    // 协商期间再次发生成员变化时，尽量复用仍然有效的在途请求和结果。
    if (pg.peering_state)
    {
        // Adjust the peering operation that's still in progress - discard unneeded results
        // 逐个检查旧 LIST 的目标，删除时由当前分支推进迭代器。
        for (auto it = pg.peering_state->list_ops.begin(); it != pg.peering_state->list_ops.end();)
        {
            // PG 已不能启动时全部丢弃，否则只丢弃不再参与的成员请求。
            if (pg.state == PG_INCOMPLETE || cur_peers.find(it->first) == cur_peers.end())
            {
                // Discard the result after completion, which, chances are, will be unsuccessful
                // 改写回调使迟到的结果只释放资源，不再写入本轮协商状态。
                discard_list_subop(it->second);
                // 立即撤销在途登记，实际请求对象留到消息层或块存储回调时释放。
                pg.peering_state->list_ops.erase(it++);
            }
            else
                // 仍参与本轮的成员沿用原请求，避免重复枚举。
                it++;
        }
        // 对已经返回的版本清单使用与在途请求相同的成员筛选条件。
        for (auto it = pg.peering_state->list_results.begin(); it != pg.peering_state->list_results.end();)
        {
            // 无法启动或来源已退出本轮时，旧结果不能再参与版本合并。
            if (pg.state == PG_INCOMPLETE || cur_peers.find(it->first) == cur_peers.end())
            {
                // 已完成请求的结果缓冲区由协商上下文持有，可就地释放。
                if (it->second.buf)
                {
                    free(it->second.buf);
                }
                // 删除结果索引，防止下轮误以为该成员已经返回清单。
                pg.peering_state->list_results.erase(it++);
            }
            else
                // 保留仍可达成员的结果，后续只补齐缺少的清单。
                it++;
        }
    }
    // 任一连接、目标数量或历史布局检查失败都会汇入此处。
    if (pg.state == PG_INCOMPLETE)
    {
        // 清除协商上下文，等待新的成员或配置事件重新启动。
        release_peering_state(pg);
        // 上报不完整状态，并让锁协调路径撤销不再需要的锁。
        report_pg_state(pg);
        // 本轮不再申请协商锁，也不发起新的版本枚举。
        return;
    }
    // 没有可沿用的上下文时才新建，避免覆盖此前保留的清单。
    if (!pg.peering_state)
    {
        // 由 PG 持有此轮在途请求和各 OSD 返回的版本数组。
        pg.peering_state = new pg_peering_state_t();
        // 池号用于限定 LIST 的 inode 区间并查询生效布局。
        pg.peering_state->pool_id = pg.pool_id;
        // 保存从一开始的 PG 编号，本地提交时再转换为块存储下标。
        pg.peering_state->pg_num = pg.pg_num;
    }
    // 成员集合可能已变，必须重新确认当前所需的锁。
    pg.peering_state->locked = false;
    // 即使保留了部分清单，也要按新成员名单重新核对是否齐全。
    pg.peering_state->lists_done = false;
    // 登记协商状态并启动锁协调，锁条件已满足时可同步进入清单阶段。
    report_pg_state(pg);
}

// 补齐当前成员的版本清单，只有实际执行了对象状态计算才返回真。
bool osd_t::continue_pg_peering(pg_t & pg)
{
    // 销毁期间取消请求也可能触发回调，此时不再启动新的协商工作。
    if (in_destruction)
    {
        // Teardown: cancelled peering subops must not resume the peering machine
        return false;
    }
    // 锁协调完成或已按配置跳过后，才能向当前成员请求版本清单。
    if (pg.peering_state->locked)
    {
        // 先假定结果齐全，扫描时只要缺少一个成员就撤销该判断。
        pg.peering_state->lists_done = true;
        // 逐一核对当前可达成员，包括仍可能持有旧版本的历史成员。
        for (osd_num_t peer_osd: pg.cur_peers)
        {
            // 以结果表中是否存在该成员为准，返回零条版本也算完成。
            if (pg.peering_state->list_results.find(peer_osd) == pg.peering_state->list_results.end())
            {
                // 仅仅发出了 LIST 还不能开始合并版本。
                pg.peering_state->lists_done = false;
            }
            // 已有在途请求或可复用结果时，跳过该成员以免重复提交。
            if (pg.peering_state->list_ops.find(peer_osd) != pg.peering_state->list_ops.end() ||
                pg.peering_state->list_results.find(peer_osd) != pg.peering_state->list_results.end())
            {
                continue;
            }
            // 只为既没有结果又没有在途请求的成员启动本地或远端枚举。
            submit_list_subop(peer_osd, pg.peering_state);
        }
    }
    // continue_pg() gets here too, and a re-peer keeps the lists of the peers that stay
    // 主循环和完成回调都可能到达这里，两者共用同一个计算让出计时器。
    if (pg.peering_state->lists_done && peering_yield_timer_id < 0)
    {
        // 记录合并前的历史布局数量，稍后识别新发现的版本持有者集合。
        auto history_size = pg.target_history.size();
        // The calc blocks the loop, and continue_pg() runs it from a completion: send the queued replies first
        // 先把已排队的应答交给消息层发送，缩短同步计算造成的等待。
        msgr.send_replies();
        // 将排好的 I/O 提交给内核，此处无需等待网络应答实际送达。
        ringloop->submit();
        // 合并各成员清单、判定对象和 PG 状态，并释放清单及协商上下文。
        pg.calc_object_states(log_level);
        // Not wakeup(): it runs the next calc in the same ring loop pass, before
        // any completion is read, and back-to-back calcs of large PGs starve pings
        // 用一次性 1 毫秒定时器隔开两次计算，给事件循环读取完成事件的机会。
        peering_yield_timer_id = tfd->set_timer(1, false, [this](int)
        {
            // 负值表示让出期已结束，其他 PG 可以进入清单计算。
            peering_yield_timer_id = -1;
            // 唤醒主循环以继续检查尚未计算的 PG。
            ringloop->wakeup();
        });
        // Two-phase delete needs tombstone support in stores of all PG members
        // 只有成功激活且本地存储支持墓碑，才继续检查两阶段删除能力。
        pg.enable_tombstones = (pg.state & PG_ACTIVE) && bs->supports_tombstones();
        // 本地条件不满足时直接保持禁用，无需查询远端能力。
        if (pg.enable_tombstones)
        {
            // 所有参与本轮的远端成员都必须支持墓碑。
            for (auto peer_osd: pg.cur_peers)
            {
                // 本机已经通过块存储接口检查，无需查找网络连接。
                if (peer_osd == osd_num)
                    continue;
                // 从当前连接取得握手时记录的对端能力。
                auto peer_it = msgr.osd_peers.find(peer_osd);
                // 连接已消失或对端未声明支持时，不能依赖它保存删除标记。
                if (peer_it == msgr.osd_peers.end() || !peer_it->second->enable_tombstones)
                {
                    // 一个成员不支持就足以禁用整个 PG 的两阶段删除。
                    pg.enable_tombstones = false;
                    break;
                }
            }
        }
        // 对象检查可能发现原历史中没有记录的版本持有者布局。
        if (pg.target_history.size() != history_size)
        {
            // Reported with the epoch before the first write or flush. Like there: otherwise
            // the PG reconciling loop sees the old history and stops the PG
            // 先同步本地配置缓存，避免配置核对在 epoch 上报前用旧历史停掉该 PG。
            st_cli->pool_config[pg.pool_id].pg_config[pg.pg_num].target_history = pg.target_history;
        }
        // 上报计算得到的实际状态，无效对象也可能使结果仍为不完整。
        report_pg_state(pg);
        // 按该 PG 的下次巡检时间更新 OSD 最近的巡检唤醒点。
        schedule_scrub(pg);
        // 将重新计算出的不一致对象数加入 OSD 汇总。
        inconsistent_objects += pg.inconsistent_objects.size();
        // 统计缺少足够数据而无法完整读取的对象。
        incomplete_objects += pg.incomplete_objects.size();
        // 统计位置偏离目标、需要重新放置的对象。
        misplaced_objects += pg.misplaced_objects.size();
        // FIXME: degraded objects may currently include misplaced, too! Report them separately?
        // 按降级索引计数，不能据此假定与错位对象完全互斥。
        degraded_objects += pg.degraded_objects.size();
        // 将需要跟踪删除标记的对象纳入全局统计。
        tombstone_objects += pg.tomb_objects.size();
        // 仍有未清理版本时优先安排回滚或稳定化。
        if (pg.state & PG_HAS_UNCLEAN)
            // 主循环在可写模式下按 PG 提交刷新批次。
            this->peering_state = peering_state | OSD_FLUSHING_PGS;
        // 无需刷新时，降级、错位和墓碑三类对象都能直接触发恢复调度。
        else if (pg.state & (PG_HAS_DEGRADED | PG_HAS_MISPLACED | PG_HAS_TOMB))
        {
            // A clean tomb-only PG is also pending recovery (tombstone deletion)
            // 即使只剩墓碑，也需要后台恢复路径清理删除标记。
            this->peering_state = peering_state | OSD_RECOVERING;
            // 新发现的降级对象可能位于上次恢复扫描位置之前。
            if (pg.state & PG_HAS_DEGRADED)
            {
                // Restart recovery from degraded objects
                // 恢复类别零对应降级对象，下一次选取先检查这一类。
                this->recovery_pick = 0;
                // 将降级扫描的 PG 游标退回起点。
                this->recovery_last_pg[OSD_REC_DEGRADED] = {};
                // 同时清除对象游标，避免跳过起始 PG 中较早的对象。
                this->recovery_last_oid[OSD_REC_DEGRADED] = {};
            }
        }
        // 通知调用方本轮已经完成一次计算，应让出事件循环。
        return true;
    }
    // 锁、清单或计算时机尚未就绪，后续循环仍需检查。
    return false;
}

// 在主节点缓存每个对端已接受的 PG 状态，供下一轮锁差异比较。
void osd_t::record_pg_lock(pg_t & pg, osd_num_t peer_osd, uint64_t pg_state)
{
    // 零状态约定为解除锁，后续停止检查不再等待该成员。
    if (!pg_state)
        // 移除已解除或因断连而失效的对端锁记录。
        pg.lock_peers.erase(peer_osd);
    else
        // 记录实际申请的状态位，之后 PG 状态变化时可识别出需要更新的成员。
        pg.lock_peers[peer_osd] = pg_state;
}

// 比较当前成员、期望状态和已记录的锁，异步补齐申请、更新或解除操作。
void osd_t::relock_pg(pg_t & pg)
{
    // 全局禁锁可直接跳过，单个 PG 禁锁时仍要先处理已有的对端锁记录。
    if (!enable_pg_locks || pg.disable_pg_locks && !pg.lock_peers.size())
    {
        // 只有协商阶段才持有需要放行清单收集的上下文。
        if (pg.state & PG_PEERING)
            // 无需执行锁协议时，把该阶段视为已满足。
            pg.peering_state->locked = true;
        // 同步复查停止、重新协商或收集清单的后续条件。
        continue_pg(pg);
        return;
    }
    // 上一批锁请求尚未收齐，或失败后还在退避时，不重复发送差异。
    if (pg.inflight_locks > 0 || pg.lock_waiting)
    {
        // 由请求完成回调或重试定时器重新进入锁协调。
        return;
    }
    // Check that lock_peers are equal to cur_peers and correct the difference, if any
    // 锁中携带 PG 状态，成员不变但状态变化时也要通知副本。
    uint64_t wanted_state = pg.state;
    // 同一列表先收集申请与更新目标，随后追加需要解除锁的成员。
    std::vector<osd_num_t> diff_osds;
    // 停止、离线、不完整或单独禁锁时不保留成员锁，只走旧锁清理。
    if (!(pg.state & (PG_STOPPING | PG_OFFLINE | PG_INCOMPLETE)) && !pg.disable_pg_locks)
    {
        // 逐个比对本轮仍需要参与的 OSD 与上次记录的远端状态。
        for (osd_num_t peer_osd: pg.cur_peers)
        {
            // 主节点本身不通过副本锁协议向自己申请锁。
            if (peer_osd != this->osd_num)
            {
                // 按成员编号查找已确认或按兼容路径记账的状态。
                auto lock_it = pg.lock_peers.find(peer_osd);
                // 新加入的远端没有锁记录，需要首次申请。
                if (lock_it == pg.lock_peers.end())
                    diff_osds.push_back(peer_osd);
                else
                {
                    // 已持锁但副本所见状态过旧时，重新发送当前状态。
                    if (lock_it->second != wanted_state)
                        diff_osds.push_back(peer_osd);
                    // 临时借用最高位标记仍在目标名单中的旧记录，供下一遍排除。
                    lock_it->second |= ((uint64_t)1 << 63);
                }
            }
        }
    }
    // 保存申请和更新动作的数量，后面追加的成员按解除锁处理。
    int relock_osd_count = diff_osds.size();
    // 从旧锁表反向找出已经退出当前成员集合的 OSD。
    for (auto & lp: pg.lock_peers)
    {
        // 未被上一轮遍历标记的锁已经不再需要。
        if (!(lp.second & ((uint64_t)1 << 63)))
            // 把需要解锁的成员追加到差异列表尾部。
            diff_osds.push_back(lp.first);
        // 清掉临时标记，恢复可直接与 PG 状态比较的原始值。
        lp.second &= ~((uint64_t)1 << 63);
    }
    // 已记录状态完全满足要求时，不必等待网络往返。
    if (!diff_osds.size())
    {
        // 协商中的 PG 现在可以开始或继续收集清单。
        if (pg.state & PG_PEERING)
            pg.peering_state->locked = true;
        // 无差异也可能意味着停止所等待的最后一把锁已经解除。
        continue_pg(pg);
        return;
    }
    // 提交循环先占一个在途计数，防止同步完成的子请求在本批尚未发完时重入。
    pg.inflight_locks++;
    // 为每项差异选择断连处理、兼容记账或真正的锁协议请求。
    for (int i = 0; i < diff_osds.size(); i++)
    {
        // 按当前下标与前面保存的分界判断本项是否解除锁。
        bool unlock_peer = (i >= relock_osd_count);
        // 解除时携带零状态，申请或更新时携带本 PG 的状态位。
        uint64_t new_state = unlock_peer ? 0 : pg.state;
        auto peer_osd = diff_osds[i];
        // 发送前再次查连接，成员名单建立后对端可能已离线。
        auto peer_it = msgr.osd_peers.find(peer_osd);
        // 没有连接时无法发出锁请求，申请和解除需要区别处理。
        if (peer_it == msgr.osd_peers.end())
        {
            // 对端断连会清除其代管的锁，解除操作可在本地直接销账。
            if (unlock_peer)
            {
                // Peer is dead - unlocked automatically
                // 用零状态移除主节点缓存中的旧锁。
                record_pg_lock(pg, peer_osd, new_state);
                // 从待确认列表移除该项，回退下标以访问移入当前位置的下一项。
                diff_osds.erase(diff_osds.begin()+(i--));
            }
            // 失联时的申请仍留在差异列表中，不能据此放行清单收集。
            continue;
        }
        auto cl = peer_it->second;
        // 对端握手未启用 PG 锁协议时走兼容路径。
        if (!cl->enable_pg_locks)
        {
            // Peer does not support locking - just instantly remember the lock as successful
            // 本地按期望状态记账，该分支没有远端锁应答。
            record_pg_lock(pg, peer_osd, new_state);
            // 已在本地收尾的项无需等待，下一轮继续检查当前下标。
            diff_osds.erase(diff_osds.begin()+(i--));
            continue;
        }
        // 每个实际发出的锁请求另占一个计数，由对应完成回调归还。
        pg.inflight_locks++;
        // 请求对象保存此次提交的 PG 标识和状态，回调据此识别应答。
        osd_op_t *op = new osd_op_t();
        op->op_type = OSD_OP_OUT;
        // 将请求绑定到当前对端连接，断连时消息层可取消它。
        op->client_id = cl->client_id;
        // 组装副本锁协议报文，由远端 exec_sec_lock 校验主节点归属。
        op->req = (osd_any_op_t){
            .sec_lock = {
                .header = {
                    .magic = SECONDARY_OSD_OP_MAGIC,
                    .opcode = OSD_OP_SEC_LOCK,
                },
                // 使用同一操作码，通过标志区分申请或更新与解除。
                .flags = (uint64_t)(unlock_peer ? OSD_SEC_UNLOCK_PG : OSD_SEC_LOCK_PG),
                // 池号和从一开始的 PG 编号共同标识副本侧锁表中的记录。
                .pool_id = pg.pool_id,
                .pg_num = pg.pg_num,
                // 保留发出时的状态，避免应答到达后误记为此时的新状态。
                .pg_state = new_state,
            },
        };
        // 异步应答按对端逐项记账，最终依据 PG 最新状态重新计算差异。
        op->callback = [this, peer_osd](osd_op_t *op)
        {
            // 从原请求还原池和 PG 的组合键，不跨异步边界保存 PG 引用。
            pool_pg_num_t pg_id = { .pool_id = (pool_id_t)op->req.sec_lock.pool_id, .pg_num = (pg_num_t)op->req.sec_lock.pg_num };
            // 请求等待期间配置可能改变，重新查找当前仍存在的 PG。
            auto pg_it = pgs.find(pg_id);
            // PG 已不存在时无法更新其锁表或继续推进状态机。
            if (pg_it == pgs.end())
            {
                printf("Warning: PG %u/%u is gone during lock attempt\n", pg_id.pool_id, pg_id.pg_num);
                return;
            }
            auto & pg = pg_it->second;
            // 副本返回零才表示此次锁操作成功。
            if (op->reply.hdr.retval == 0)
            {
                // 按原请求中的状态登记成功，零值会移除解除完毕的锁。
                record_pg_lock(pg_it->second, peer_osd, op->req.sec_lock.pg_state);
            }
            // 断连错误不设置此处的退避计时器，其他错误都延迟重试。
            else if (op->reply.hdr.retval != -EPIPE)
            {
                printf("Failed to %s PG %u/%u on OSD %ju - ", op->req.sec_lock.flags == OSD_SEC_UNLOCK_PG ? "unlock" : "lock",
                    pg_id.pool_id, pg_id.pg_num, peer_osd);
                if (op->reply.hdr.retval == -ENOENT)
                    printf("peer didn't load PG info yet\n");
                else if (op->reply.sec_lock.cur_primary)
                    printf("taken by OSD %ju (retval=%jd)\n", op->reply.sec_lock.cur_primary, op->reply.hdr.retval);
                else
                    printf("retval=%jd\n", op->reply.hdr.retval);
                // Retry relocking/unlocking PG after a short time
                // 暂停新一轮锁协调，避免配置尚未加载或锁仍被占用时反复请求。
                pg.lock_waiting = true;
                // 按配置的毫秒间隔安排一次重试，只捕获 PG 标识。
                tfd->set_timer(pg_lock_retry_interval_ms, false, [this, pg_id](int)
                {
                    // 退避期间 PG 可能已被撤销，定时器到期后再次查表。
                    auto pg_it = pgs.find(pg_id);
                    // 只有仍存在的 PG 才需要解除等待并重新计算锁差异。
                    if (pg_it != pgs.end())
                    {
                        // 允许新的锁协调轮次进入。
                        pg_it->second.lock_waiting = false;
                        // 按最新成员和状态重算，避免照搬已经过时的失败请求。
                        relock_pg(pg_it->second);
                    }
                });
            }
            // 成功、失败和断连都结束了本次请求，先归还其在途计数。
            pg.inflight_locks--;
            // 最后一个应答到达且没有退避时，可继续补差异或放行下一阶段。
            relock_pg(pg);
            // 锁结果已记入 PG，释放此次出站请求。
            delete op;
        };
        // 交给消息层排队发送，锁成功与否由上面的回调判定。
        msgr.outbox_push(op);
    }
    // 本轮仍处于协商时，记录是否还有需要等待的锁差异。
    if (pg.state & PG_PEERING)
    {
        // 只有所有差异都已在本地消除时才立即放行，否则等待重新核对。
        pg.peering_state->locked = !diff_osds.size();
    }
    // 归还提交循环的临时占位，尚未应答的请求仍各自占用计数。
    pg.inflight_locks--;
    // 兼容记账或自动解锁可能已经满足后续条件，立即复查一次。
    continue_pg(pg);
}

// 针对一个 OSD 枚举指定池和 PG 的版本，统一把本地与远端结果交给协商上下文。
void osd_t::submit_list_subop(osd_num_t role_osd, pg_peering_state_t *ps)
{
    // 使用已经生效的 PG 数量和条带宽度，使本地与远端按同一布局筛选对象。
    auto & pool_cfg = st_cli->pool_config.at(ps->pool_id);
    // 目标是本机时直接访问块存储，不经过副本网络协议。
    if (role_osd == this->osd_num)
    {
        // Self
        // 外层请求负责跟踪本地枚举，内层块存储请求保存实际结果。
        osd_op_t *op = new osd_op_t();
        // 登记由 OSD 自己持有的异步请求，完成或丢弃时再注销。
        pending_owned_ops.insert(op);
        op->op_type = 0;
        // 用本机专用连接标识区分后续需要改写的回调类型。
        op->client_id = SELF_CLIENT;
        clock_gettime(CLOCK_REALTIME, &op->tv_begin);
        // 单独分配块存储请求，使枚举参数和返回数组存活到异步完成。
        op->bs_op = new blockstore_op_t();
        // 请求版本清单，以同时取得稳定、未稳定和墓碑条目。
        op->bs_op->opcode = BS_OP_LIST;
        // PG 映射的条带对齐宽度以字节为单位。
        op->bs_op->pg_alignment = pool_cfg.applied_pg_stripe_size;
        // 将池号放入 inode 高位，得到本池第一个可能的 inode。
        op->bs_op->min_oid.inode = ((uint64_t)ps->pool_id << (64 - POOL_ID_BITS));
        // 下一池起始值减一，得到当前池包含在内的 inode 上界。
        op->bs_op->max_oid.inode = ((uint64_t)(ps->pool_id+1) << (64 - POOL_ID_BITS)) - 1;
        // 覆盖上界 inode 的全部条带，避免漏掉最后一个对象范围。
        op->bs_op->max_oid.stripe = UINT64_MAX;
        // 按已生效的 PG 总数计算对象所属分组。
        op->bs_op->pg_count = pool_cfg.applied_pg_count;
        // OSD 的 PG 编号从一开始，块存储筛选下标从零开始。
        op->bs_op->pg_number = ps->pg_num-1;
        // 块存储完成后才可读取版本数组；若本轮被放弃，此回调会被替换。
        op->bs_op->callback = [this, ps, op, role_osd](blockstore_op_t *bs_op)
        {
            // 负返回值表示本地枚举失败，不能把错误当成空清单。
            if (op->bs_op->retval < 0)
            {
                printf("Local OP_LIST failed: retval=%jd\n", op->bs_op->retval);
                // 本地存储无法提供协商依据，进入强制停止流程。
                force_stop(1);
                return;
            }
            // 在释放请求前记录这次本地 LIST 的耗时与完成信息。
            add_bs_subop_stats(op);
            printf(
                "[PG %u/%u] Got object list from OSD %ju (local): %jd object versions (%ju of them stable, %ju tombstones)\n",
                ps->pool_id, ps->pg_num, role_osd, bs_op->retval, bs_op->version, bs_op->tombstone_count
            );
            // 按来源 OSD 发布完整结果，后续协商扫描以该条目判断完成。
            ps->list_results[role_osd] = {
                // 版本数组交由协商结果持有，直到合并或放弃该成员时释放。
                .buf = (obj_ver_id*)op->bs_op->buf,
                // LIST 的返回值是对象版本条目总数，零也表示成功。
                .total_count = (uint64_t)op->bs_op->retval,
                // 本地 LIST 借用 version 字段返回数组开头的稳定条目数。
                .stable_count = op->bs_op->version,
                // 尾部墓碑条目单独计数，中间剩余部分为未稳定版本。
                .tombstone_count = op->bs_op->tombstone_count,
            };
            // 先保存结果再撤销在途登记，后续无需为本机重复发起 LIST。
            ps->list_ops.erase(role_osd);
            // 释放已完成的块存储请求，保留移交给结果表的版本数组。
            delete op->bs_op;
            // 清除外层对象对已释放子请求的引用。
            op->bs_op = NULL;
            // 注销自持请求后才能销毁外层对象。
            pending_owned_ops.erase(op);
            delete op;
        };
        // 入队前按成员登记请求，重新协商时可找到它并改写完成回调。
        ps->list_ops[role_osd] = op;
        // 提交本地异步枚举，结果由块存储完成回调填入。
        bs->enqueue_op(op->bs_op);
    }
    else
    {
        // 远端清单必须发给该 OSD 当前有效的连接。
        auto peer_it = msgr.osd_peers.find(role_osd);
        // 从选出成员到实际提交之间，对端可能已经断开。
        if (peer_it == msgr.osd_peers.end())
        {
            printf("Failed to get object list from OSD %ju because it is disconnected\n", role_osd);
            // 不登记虚假的在途请求或空结果，留给后续扫描或重新协商。
            return;
        }
        // Peer
        // 为该远端单独创建出站 LIST，回复数组由请求暂时持有。
        osd_op_t *op = new osd_op_t();
        // 在发送前登记自持请求，迟到回复也需要完成资源回收。
        pending_owned_ops.insert(op);
        op->op_type = OSD_OP_OUT;
        // 保存此次发送使用的连接编号，失败时只断开这条连接。
        op->client_id = peer_it->second->client_id;
        // 构造副本枚举报文，让远端按相同的池范围和 PG 映射读取清单。
        op->req = (osd_any_op_t){
            .sec_list = {
                .header = {
                    .magic = SECONDARY_OSD_OP_MAGIC,
                    .opcode = OSD_OP_SEC_LIST,
                },
                // 网络协议沿用从一开始的 PG 编号，副本接收后再减一。
                .list_pg = ps->pg_num,
                // 发送已生效的 PG 总数，避免两端按不同分组枚举。
                .pg_count = (uint32_t)pool_cfg.applied_pg_count,
                // 与本地 pg_alignment 使用相同的字节宽度。
                .pg_stripe_size = pool_cfg.applied_pg_stripe_size,
                // 用池号高位构造与本地 LIST 一致的 inode 闭区间。
                .min_inode = ((uint64_t)(ps->pool_id) << (64 - POOL_ID_BITS)),
                .max_inode = ((uint64_t)(ps->pool_id+1) << (64 - POOL_ID_BITS)) - 1,
            },
        };
        // 收到远端回复或连接取消通知后，根据返回值接管清单或清理请求。
        op->callback = [this, ps, role_osd](osd_op_t *op)
        {
            // 负值意味着没有可信的版本清单，不能将该成员计为已完成。
            if (op->reply.hdr.retval < 0)
            {
                printf("Failed to get object list from OSD %ju (retval=%jd), disconnecting peer\n", role_osd, op->reply.hdr.retval);
                // 请求即将释放，先保存失败连接的编号。
                uint64_t fail_client_id = op->client_id;
                // 在断连可能触发重新协商前，从上下文移除这个已结束的请求。
                ps->list_ops.erase(role_osd);
                // 同步撤销 OSD 持有记录，防止清理路径再次找到它。
                pending_owned_ops.erase(op);
                // 失败请求没有移交结果，可连同自身缓冲区一起销毁。
                delete op;
                // 关闭出错连接，让消息层按断连后的可达成员重新评估 PG。
                msgr.stop_client(fail_client_id);
                // 断连可能已释放原协商上下文，不能再访问其结果表。
                return;
            }
            printf(
                "[PG %u/%u] Got object list from OSD %ju: %jd object versions (%ju of them stable, %ju tombstones)\n",
                ps->pool_id, ps->pg_num, role_osd, op->reply.hdr.retval, op->reply.sec_list.stable_count,
                op->reply.sec_list.tombstone_count
            );
            // 把远端回复转换为与本地枚举相同的清单结构。
            ps->list_results[role_osd] = {
                // 直接移交接收缓冲区，避免复制整份版本数组。
                .buf = (obj_ver_id*)op->buf,
                // 回复返回值按版本条目计数，并非网络载荷字节数。
                .total_count = (uint64_t)op->reply.hdr.retval,
                // 稳定前缀和墓碑尾段的长度用于合并时划分三类版本。
                .stable_count = op->reply.sec_list.stable_count,
                .tombstone_count = op->reply.sec_list.tombstone_count,
            };
            // set op->buf to NULL so it doesn't get freed
            // 解除请求对象对数组的所有权，防止析构时释放已移交的清单。
            op->buf = NULL;
            // 结果已经可见，该成员不再占用在途请求槽。
            ps->list_ops.erase(role_osd);
            // 移除自持登记后释放请求，协商扫描稍后再判断全体是否完成。
            pending_owned_ops.erase(op);
            delete op;
        };
        // 发送前登记清单请求，成员变化时可以替换其回调。
        ps->list_ops[role_osd] = op;
        // 将远端 LIST 放入发送队列，入队本身不代表已经取得版本。
        msgr.outbox_push(op);
    }
}

// 放弃仍在执行的 LIST，改由不依赖原协商上下文的回调回收资源。
void osd_t::discard_list_subop(osd_op_t *list_op)
{
    // 本地请求由块存储触发完成，远端请求由消息层触发完成。
    if (list_op->client_id == SELF_CLIENT)
    {
        // Self
        // 替换块存储回调，迟到的本地结果不再写入已撤销的结果表。
        list_op->bs_op->callback = [this, list_op](blockstore_op_t *bs_op)
        {
            // 本地枚举可能已经分配数组，但此时已没有协商上下文接管它。
            if (list_op->bs_op->buf)
                // 直接释放被放弃的本地版本数组。
                free(list_op->bs_op->buf);
            // 直到块存储完成才可销毁子请求并清空外层引用。
            delete list_op->bs_op;
            list_op->bs_op = NULL;
            // 从 OSD 自持集合注销后释放外层请求。
            pending_owned_ops.erase(list_op);
            delete list_op;
        };
    }
    else
    {
        // Peer
        // 远端回复或取消到达时只回收请求，不再触发原协商的成功或失败路径。
        list_op->callback = [this](osd_op_t *list_op)
        {
            // 注销后销毁请求，由其析构释放未移交的接收缓冲区。
            pending_owned_ops.erase(list_op);
            delete list_op;
        };
    }
}

// 终止本轮协商，先隔离迟到回调，再释放已经接收的版本清单。
void osd_t::release_peering_state(pg_t & pg)
{
    // 已完成计算或此前已清理的 PG 没有剩余协商资源。
    if (!pg.peering_state)
    {
        return;
    }
    // In-flight LIST subops reference this state in their callbacks, so discard
    // them (which rewrites the callbacks to be state-independent) before freeing
    // 所有尚未返回的 LIST 都可能持有即将删除的上下文指针。
    for (auto & lo: pg.peering_state->list_ops)
    {
        // 让每个在途请求独立收尾，无需等待网络或块存储完成。
        discard_list_subop(lo.second);
    }
    // 已经移交给结果表的数组不再由原请求释放。
    for (auto & lr: pg.peering_state->list_results)
    {
        // 仅回收实际持有缓冲区的成员结果。
        if (lr.second.buf)
        {
            // 这些清单不再进入对象状态计算，必须在此释放。
            free(lr.second.buf);
        }
    }
    // 在途回调已脱离上下文，已完成结果也已回收，可以销毁两张索引表。
    delete pg.peering_state;
    // 清空 PG 所持指针，后续重复清理或重新协商可识别当前状态。
    pg.peering_state = NULL;
}

// 请求停用 PG，返回值表示本次是否发起停止，真正离线可能需要等待异步完成。
bool osd_t::stop_pg(pg_t & pg)
{
    // 先切断依赖本 PG 未同步写入的连接，清除旧稳定化记录。
    drop_dirty_pg_connections({ .pool_id = pg.pool_id, .pg_num = pg.pg_num });
    // 停用后不再需要协商结果，提前隔离仍在执行的枚举请求。
    release_peering_state(pg);
    // 已处于停止过程或已经离线时，不重复发起停止。
    if (pg.state & (PG_STOPPING | PG_OFFLINE))
    {
        // 调用方可据此识别本次没有新触发状态切换。
        return false;
    }
    // 撤销服务和协商资格，保留附加状态并转入等待停止。
    pg.state = pg.state & ~PG_STARTING & ~PG_PEERING & ~PG_INCOMPLETE & ~PG_ACTIVE & ~PG_REPEERING & ~PG_OFFLINE | PG_STOPPING;
    // 停止要求普通操作及锁请求都已结束、对端锁表为空且没有刷新批次。
    if (pg.can_stop())
    {
        // 所有资源均可释放，直接完成本地离线转换。
        finish_stop_pg(pg);
    }
    else
    {
        // 登记停止状态并通过锁协调撤销仍由本机持有的对端锁。
        report_pg_state(pg);
        // 取消等待刷新才能执行的写队列，使这些操作可以归还在途计数。
        pg_cancel_flush_waiting_ops(pg);
    }
    // 即便仍在等请求或锁结束，本次停止申请也已受理。
    return true;
}

// 停止条件全部满足后把 PG 转为离线，并交给状态上报流程完成后续清理。
void osd_t::finish_stop_pg(pg_t & pg)
{
    // 用单一离线状态替换停止阶段和残留的对象异常标记。
    pg.state = PG_OFFLINE;
    // 在不再有在途引用时回收对象分类并撤销全局统计。
    reset_pg(pg);
    // 通知配置与上报流程，本地离线并不表示 etcd 已确认删除。
    report_pg_state(pg);
}

// 汇总 PG 状态变化，按清洁程度缩减历史，并协调对端锁和集群状态上报。
void osd_t::report_pg_state(pg_t & pg)
{
    // 销毁过程中不再安排锁请求、配置重算或新的状态事务。
    if (in_destruction)
        return;
    pg.print_state();
    // 以池号和 PG 号去重，事务提交时再读取该 PG 的最新状态。
    this->pg_state_dirty.insert({ .pool_id = pg.pool_id, .pg_num = pg.pg_num });
    // 只要已激活就可以规划巡检，即使仍携带降级等附加标记。
    if (pg.state & PG_ACTIVE)
    {
        // 当前已在上报路径中，传假避免规划巡检时再次递归上报。
        plan_scrub(pg, false);
    }
    // 只有纯 ACTIVE 且存在历史布局或额外成员时，才能把记录收缩至目标布局。
    if (pg.state == PG_ACTIVE && (pg.target_history.size() > 0 || pg.all_peers.size() > pg.target_set.size()))
    {
        // Clear history of active+clean PGs
        // 通知批量上报路径将精简后的历史元数据一并写回。
        pg.history_changed = true;
        // 所有对象均已清洁，旧布局不再参与下一次可恢复性检查。
        pg.target_history.clear();
        // 后续只需关注当前目标成员的连接变化。
        pg.all_peers = pg.target_set;
        // 统一为按 OSD 编号排序的成员表，便于与配置生成的集合比较。
        std::sort(pg.all_peers.begin(), pg.all_peers.end());
        // 当前参与成员按目标顺序重建，不再保留额外的历史持有者。
        pg.cur_peers = pg.target_set;
        // Change pg_config at the same time, otherwise our PG reconciling loop may try to apply the old metadata
        // 同步修改配置核对使用的缓存，避免把尚未回传的历史误判为新变更。
        auto & pg_cfg = st_cli->pool_config[pg.pool_id].pg_config[pg.pg_num];
        // 缓存中的历史布局和潜在成员必须与刚刚精简的 PG 一致。
        pg_cfg.target_history = pg.target_history;
        pg_cfg.all_peers = pg.all_peers;
    }
    // 唯一附加状态为离线成员可能留有副本时，可以清历史布局但仍须跟踪这些成员。
    else if (pg.state == (PG_ACTIVE|PG_LEFT_ON_DEAD))
    {
        // Clear history of active+left_on_dead PGs, but leave dead OSDs in all_peers
        // 仅在确实有旧布局需要移除时登记这项历史变化。
        if (pg.target_history.size())
        {
            // 清空历史布局也属于需要持久化的元数据变更。
            pg.history_changed = true;
            pg.target_history.clear();
        }
        // 先用集合求出未参与本轮的旧成员，随后再并入当前目标。
        std::set<osd_num_t> dead_peers;
        // 从全部潜在副本持有者开始，按 OSD 编号去重。
        for (auto pg_osd: pg.all_peers)
        {
            dead_peers.insert(pg_osd);
        }
        // 逐个排除本轮已经检查过的可达成员。
        for (auto pg_osd: pg.cur_peers)
        {
            // 删除后剩下的旧成员仍可能在重新上线时带回副本。
            dead_peers.erase(pg_osd);
        }
        // 当前目标无论刚才是否被移除，都必须保留在后续关注名单中。
        for (auto pg_osd: pg.target_set)
        {
            // 未分配的零号槽没有可跟踪的连接。
            if (pg_osd)
            {
                // 合并目标成员与未检查的旧成员，集合自动消除重复编号。
                dead_peers.insert(pg_osd);
            }
        }
        // 将有序集合转回配置使用的成员向量。
        auto new_all_peers = std::vector<osd_num_t>(dead_peers.begin(), dead_peers.end());
        // 只有成员集合实际变化才需为此额外标记历史更新。
        if (pg.all_peers != new_all_peers)
        {
            // 将成员缩减结果纳入下一次历史上报。
            pg.history_changed = true;
            // 重新上线的旧成员仍可通过这份名单触发协商。
            pg.all_peers = new_all_peers;
        }
        // 当前参与名单只保留目标成员，历史离线成员仍由 all_peers 跟踪。
        pg.cur_peers.clear();
        // 按目标布局顺序重建用于锁协调的成员列表。
        for (auto pg_osd: pg.target_set)
        {
            // 跳过空角色，避免为零号 OSD 申请锁。
            if (pg_osd)
            {
                // 加入当前非零目标，已清理的额外在线成员不再持锁。
                pg.cur_peers.push_back(pg_osd);
            }
        }
        // 让本地配置核对立即使用保留离线成员后的新历史。
        auto & pg_cfg = st_cli->pool_config[pg.pool_id].pg_config[pg.pg_num];
        // 同步清空历史布局，并保留仍需关注的旧成员编号。
        pg_cfg.target_history = pg.target_history;
        pg_cfg.all_peers = pg.all_peers;
    }
    // 根据最终成员名单和状态更新、申请或解除对端锁，条件满足时可同步续推 PG。
    relock_pg(pg);
    // 旧 PG 已经离线时，先前因等待停止而未能应用的配置可以重新检查。
    if (pg.state == PG_OFFLINE && !this->pg_config_applied)
    {
        // 重新执行配置协调，让待接管或待调整的 PG 继续启动。
        apply_pg_config();
    }
    // 尝试批量提交脏状态，租约未就绪或已有事务在途时由上报路径暂缓。
    report_pg_states();
}

// 一个使用 PG 状态的操作结束后归还计数，并检查是否能完成等待中的状态切换。
void osd_t::rm_inflight(pg_t & pg)
{
    // 必须先减少在途数，最后一次完成才能满足停止或重新协商条件。
    pg.inflight--;
    // 负数意味着同一操作重复归还计数或提交时漏记。
    assert(pg.inflight >= 0);
    // 此调用可能立即重置 PG，调用方应已释放对旧对象状态的引用。
    continue_pg(pg);
}

// 在普通操作、刷新批次或锁请求完成后，按 PG 当前阶段重新检查推进条件。
void osd_t::continue_pg(pg_t & pg)
{
    // 停止还要等所有对端锁解除以及在途锁请求结束。
    if ((pg.state & PG_STOPPING) && pg.can_stop())
    {
        // 最后一项阻塞条件消失后完成离线并登记状态变化。
        finish_stop_pg(pg);
    }
    // 重新协商只需等普通操作和刷新批次退出，新的锁集合由下一轮处理。
    else if ((pg.state & PG_REPEERING) && pg.can_repeer())
    {
        // 使用完成时的连接情况重新计算可达成员和历史布局门槛。
        start_pg_peering(pg);
    }
    // 已在协商阶段且锁条件满足时，回调可以直接推动清单收集。
    else if ((pg.state & PG_PEERING) && pg.peering_state->locked)
    {
        // 补发缺失的 LIST，清单齐全且让出期结束时还可在此完成对象状态计算。
        continue_pg_peering(pg);
    }
}
