// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "osd.h"
#include "osd_primary.h"

// 每个目标 OSD 的回滚或稳定列表达到 512 项后，在下一个逻辑对象边界切批。
#define FLUSH_BATCH 512

// 编译时核对按此阈值打包的对象版本记录能装入协议的简单载荷。
static_assert(FLUSH_BATCH <= MAX_SIMPLE_PAYLOAD_SIZE / sizeof(obj_ver_id));

// 从协商留下的版本动作中选出一批完整对象，等持有者历史上报后再刷写。
void osd_t::submit_pg_flush_ops(pg_t & pg)
{
    // PG 仍带有未清理标志但已无版本动作时，没有子请求能触发完成回调。
    if (pg.flush_actions.empty())
    {
        // Nothing to flush, an empty batch would make the PG hang
        // 只撤销未清理标志，保留降级、错位等后续恢复仍需检查的状态。
        pg.state = pg.state & ~PG_HAS_UNCLEAN;
        // 将无需刷写的结果交给 PG 状态上报流程。
        report_pg_state(pg);
        return;
    }
    // 新批次分别保存各 OSD 的回滚、稳定列表及请求完成计数。
    pg_flush_batch_t *fb = new pg_flush_batch_t();
    // 先挂到 PG 上，等待历史确认期间也能阻止重复组批和直接重启协商。
    pg.flush_batch = fb;
    // 从尚未清除的动作表头开始，用前一项判断是否跨过逻辑对象边界。
    auto it = pg.flush_actions.begin(), prev_it = pg.flush_actions.begin();
    // 首项没有前驱，必须先收入本批再判断切分位置。
    bool first = true;
    // 顺序收取连续动作，完成时可从表头一次删除这段前缀。
    while (it != pg.flush_actions.end())
    {
        // 仅在换对象且当前目标 OSD 的任一列表已满时停止，避免拆散同一对象的分片。
        if (!first &&
            (it->first.oid.inode != prev_it->first.oid.inode ||
                // 条带低位携带分片角色，比较对象身份时要先剔除这些位。
                (it->first.oid.stripe & ~STRIPE_MASK) != (prev_it->first.oid.stripe & ~STRIPE_MASK)) &&
            (fb->rollback_lists[it->first.osd_num].size() >= FLUSH_BATCH ||
                fb->stable_lists[it->first.osd_num].size() >= FLUSH_BATCH))
        {
            // Stop only at the object boundary
            break;
        }
        // 标出本批覆盖的动作范围，此时可能还要等待 epoch 上报。
        it->second.submitted = true;
        // 分片上存在超过协商目标的版本时，先安排撤销多余版本。
        if (it->second.rollback)
        {
            // 按动作条目计数，同一分片若还需稳定会再贡献一项。
            fb->flush_objects++;
            // 按实际持有分片的 OSD 聚合请求，保留对象号中的角色位。
            fb->rollback_lists[it->first.osd_num].push_back((obj_ver_id){
                .oid = it->first.oid,
                // 回滚边界取该分片不超过协商目标的最大可保留版本。
                .version = it->second.rollback_to,
            });
        }
        // 独立检查保留版本是否还需稳定，允许同一分片同时进入两类列表。
        if (it->second.make_stable)
        {
            // 稳定动作也计入批次条目总数，不与回滚动作合并。
            fb->flush_objects++;
            // 把需要确认稳定的分片送往持有它的 OSD。
            fb->stable_lists[it->first.osd_num].push_back((obj_ver_id){
                .oid = it->first.oid,
                // 使用协商阶段选定的稳定版本，避免把应回滚的高版本稳定下来。
                .version = it->second.stable_to,
            });
        }
        // 保存刚收入批次的动作，下一轮以它为基准识别对象变化。
        prev_it = it;
        // 从第二项起才允许在对象边界结束本批。
        first = false;
        // 这里只移动游标，动作要等整批成功才从 PG 中删除。
        it++;
    }
    // 当前 epoch 尚未得到确认时，不能先改变各副本的稳定版本。
    if (pg.epoch > pg.reported_epoch)
    {
        // Flushes wait until the history with the holders of their versions is reported
        // Report it like a write does, with the current OSD set: the first write of this epoch won't
        // 把当前 OSD 集合和版本持有者历史交给与主写共用的上报流程。
        report_epoch(pg);
        // 留下请求数为零的批次，由历史变更回调复查 PG 后继续或释放。
        return;
    }
    // 已确认的历史覆盖当前 epoch，可以直接派发两类版本操作。
    submit_flush_batch(pg);
}

// 将一个 PG 批次按目标 OSD 和动作类型拆成独立请求，先发回滚再发稳定。
void osd_t::submit_flush_batch(pg_t & pg)
{
    // 直接复用 PG 保存的批次，使历史等待前后的派发共用同一份动作列表。
    pg_flush_batch_t *fb = pg.flush_batch;
    // 每个持有待撤销版本的 OSD 最多接收一个合并回滚请求。
    for (auto & l: fb->rollback_lists)
    {
        // 组批时检查容量可能创建空列表，空列表不占用完成计数。
        if (l.second.size() > 0)
        {
            // 在提交前计入预期回调数，提交失败也会经回调返回结果。
            fb->flush_ops++;
            // true 选择回滚，传入目标 OSD、记录条数和连续版本数组。
            if (!submit_flush_op(pg.pool_id, pg.pg_num, fb, true, l.first, l.second.size(), l.second.data()))
                // 发送失败后停止扩大发送范围，已计数的请求仍由回调收尾。
                return;
        }
    }
    // 回滚请求派发完便开始发稳定请求，两轮之间没有等待回调的屏障。
    for (auto & l: fb->stable_lists)
    {
        // 只有确实存在待稳定版本时才向该 OSD 发请求。
        if (l.second.size() > 0)
        {
            // 同一 OSD 的稳定请求与此前的回滚请求分别等待完成。
            fb->flush_ops++;
            // false 选择稳定操作，列表中的每项都带有独立的目标版本。
            if (!submit_flush_op(pg.pool_id, pg.pg_num, fb, false, l.first, l.second.size(), l.second.data()))
                // 余下未派发的列表不计入本批等待数，失败后由 PG 重新判断版本。
                return;
        }
    }
}

// 汇总本地和远端的刷写结果，最后一个请求决定重新协商还是放行等待的对象操作。
void osd_t::handle_flush_op(bool rollback, pool_id_t pool_id, pg_num_t pg_num, pg_flush_batch_t *fb, osd_num_t peer_osd, int retval)
{
    // OSD 析构期间只让外层回调回收请求，避免在销毁中的 PG 上启动新工作。
    if (in_destruction)
    {
        // Teardown: don't complete flush batches (and never repeer) on a dying OSD
        return;
    }
    if (log_level > 2)
    {
        printf("[PG %u/%u] flush batch %jx completed on OSD %ju with result %d\n",
            pool_id, pg_num, (uint64_t)fb, peer_osd, retval);
    }
    // 按提交时捕获的池号和 PG 号重新定位状态，避免跨异步等待保存 PG 引用。
    pool_pg_num_t pg_id = { .pool_id = pool_id, .pg_num = pg_num };
    // PG 已消失或当前批次已更换时，迟到结果不能记到新批次上。
    if (pgs.find(pg_id) == pgs.end() || pgs[pg_id].flush_batch != fb)
    {
        // Throw the result away
        return;
    }
    // 回滚和稳定都以零为成功，任一非零结果都会使整批走失败路径。
    if (retval != 0)
    {
        // 在可能触发连接清理前记录错误，后续成功回调不能覆盖这个失败。
        fb->flush_errors++;
        printf("Error while doing flush on OSD %ju: %d (%s)\n", peer_osd, retval, strerror(-retval));
        // 本地错误和远端暂时不可用仍计入失败，但不在这里断开连接。
        if (peer_osd != this->osd_num && retval != -EAGAIN)
        {
            // 重新查找出错 OSD 当前登记的连接，回调到达前它可能已经断开。
            auto peer_it = msgr.osd_peers.find(peer_osd);
            // 仅对仍在通信层登记的对端执行断连。
            if (peer_it != msgr.osd_peers.end())
            {
                // stop_client won't repeer the PG because flush_batch is not deleted yet
                // 触发对端掉线处理，尚未释放的批次会阻止 PG 立即开始新一轮协商。
                msgr.stop_client(peer_it->second->client_id);
            }
        }
    }
    // 批次即将可能被释放，先保存决定后续分支的累计错误数。
    auto errors = fb->flush_errors;
    // 无论成功或失败，本次回调都消耗一个已派发请求的等待名额。
    fb->flush_done++;
    // 只有全部已计数请求都返回，才能释放批次并改变对象的等待状态。
    if (fb->flush_done == fb->flush_ops)
    {
        // This flush batch is done
        // 取回通过批次身份检查的 PG，以下变更都落在该 PG 上。
        auto & pg = pgs.at(pg_id);
        // 子请求各自持有数据副本，全部返回后可释放批次中的原始列表。
        delete fb;
        // 解除批次对停组、重新协商和下一轮组批的阻挡。
        pg.flush_batch = NULL;
        // 部分成功也不能按整批完成清表，实际副本版本需要重新核对。
        if (errors > 0)
        {
            // Repeer the PG on errors
            // 仍在服务的 PG 需要主动退出活动状态并重新协商。
            if (pg.state & PG_ACTIVE)
                // 让协商流程重新收集版本，并处理等待此次刷写的请求。
                repeer_pg(pg);
            else
                // 已进入停组或重新协商的 PG 继续原有状态转换。
                continue_pg(pg);
            // 失败批次不能撤销版本限制，也不能按成功路径唤起写队首。
            return;
        }
        // 先收集待恢复的队首，避免执行回调时改变正在遍历的动作表。
        std::vector<osd_op_t*> continue_ops;
        // 从批次覆盖的首项开始，前一项标识即将结算的逻辑对象。
        auto it = pg.flush_actions.begin(), prev_it = it;
        // 扫描已提交前缀，在跨对象或到达前缀末尾时各结算一次。
        while (1)
        {
            // 表尾、未提交项或新的逻辑对象都表示前一对象的动作已全部扫过。
            if (it == pg.flush_actions.end() || !it->second.submitted ||
                it->first.oid.inode != prev_it->first.oid.inode ||
                (it->first.oid.stripe & ~STRIPE_MASK) != (prev_it->first.oid.stripe & ~STRIPE_MASK))
            {
                // 该对象的版本操作已成功，移除协商阶段为它指定的临时版本。
                pg.ver_override.erase((object_id){
                    .inode = prev_it->first.oid.inode,
                    // 版本覆盖表以不含分片角色的逻辑条带为键。
                    .stripe = (prev_it->first.oid.stripe & ~STRIPE_MASK),
                });
                // 用相同的逻辑对象键查找因刷写而排队的第一个操作。
                auto wr_it = pg.write_queue.find((object_id){
                    .inode = prev_it->first.oid.inode,
                    .stripe = (prev_it->first.oid.stripe & ~STRIPE_MASK),
                });
                // 没有等待者时只需撤销版本覆盖，无需创建新的写请求。
                if (wr_it != pg.write_queue.end())
                {
                    if (log_level > 2)
                    {
                        printf("[PG %u/%u] continuing write %jx to object %jx:%jx after flush\n",
                            pool_id, pg_num, (uint64_t)wr_it->second, wr_it->first.inode, wr_it->first.stripe);
                    }
                    // 每个对象只恢复队首，同对象后继仍由正常队列顺序推进。
                    continue_ops.push_back(wr_it->second);
                }
            }
            // 遇到下一批的首项便停止，保留尚未派发的全部动作。
            if (it == pg.flush_actions.end() || !it->second.submitted)
            {
                // 只有已经走过提交项时才需要删除表头区间。
                if (it != pg.flush_actions.begin())
                {
                    // 删除左闭右开的已完成前缀，让后续写入不再命中这些刷写动作。
                    pg.flush_actions.erase(pg.flush_actions.begin(), it);
                }
                // 本批对象均已结算，剩余动作交给后续的 PG 刷写扫描。
                break;
            }
            // 保留当前分片作为下一轮的前驱，再检查下一条动作。
            prev_it = it++;
        }
        // 只有最后一批也清空后，PG 才不再需要版本刷写。
        if (!pg.flush_actions.size())
        {
            // 清除未清理位，其他对象恢复标志继续保留。
            pg.state = pg.state & ~PG_HAS_UNCLEAN;
            // 把版本刷写结束后的 PG 状态交给上报流程。
            report_pg_state(pg);
        }
        // 等动作表和版本覆盖都更新完，再逐个恢复本批对象的队首。
        for (osd_op_t *op: continue_ops)
        {
            // 根据原操作码回到对应的主读、主写、删除或墓碑清理状态机。
            pg_continue_queued_op(op);
        }
        // 批次释放后重新检查等待中的停组或重新协商是否已具备条件。
        continue_pg(pg);
    }
}

// 为一个 OSD 构造一类版本请求，返回值只表示能否继续派发本批后续请求。
bool osd_t::submit_flush_op(pool_id_t pool_id, pg_num_t pg_num, pg_flush_batch_t *fb, bool rollback, osd_num_t peer_osd, int count, obj_ver_id *data)
{
    // 每份版本列表对应一个独立请求，由完成回调负责释放。
    osd_op_t *op = new osd_op_t();
    // 登记仅由 OSD 持有的请求，析构时即使回调被丢弃也能找到它。
    pending_owned_ops.insert(op);
    // Copy buffer so it gets freed along with the operation
    // count 是对象版本记录数，分配缓冲区时换算为字节。
    op->buf = malloc_or_die(sizeof(obj_ver_id) * count);
    // 复制版本数组，使异步请求的载荷寿命独立于 PG 批次列表。
    memcpy(op->buf, data, sizeof(obj_ver_id) * count);
    if (log_level > 2)
    {
        printf(
            "[PG %u/%u] flush batch %jx on OSD %ju: %s objects: ",
            pool_id, pg_num, (uint64_t)fb, peer_osd, rollback ? "rollback" : "stabilize"
        );
        for (int i = 0; i < count; i++)
        {
            printf(i > 0 ? ", %jx:%jx v%ju" : "%jx:%jx v%ju", data[i].oid.inode, data[i].oid.stripe, data[i].version);
        }
        printf("\n");
    }
    // 目标就是本机时直接交给块存储，其他目标使用副本协议。
    if (peer_osd == this->osd_num)
    {
        // local
        // 记录本地提交起点，供块存储子操作完成时统计耗时。
        clock_gettime(CLOCK_REALTIME, &op->tv_begin);
        // 将外层 OSD 请求与本地块存储请求关联，完成时沿同一对象释放资源。
        op->bs_op = new blockstore_op_t((blockstore_op_t){
            // 回滚撤销边界以上的版本，稳定操作确认列表指定的版本。
            .opcode = (uint64_t)(rollback ? BS_OP_ROLLBACK : BS_OP_STABLE),
            // 捕获提交时的 PG 标识和批次指针，完成时据此识别过期结果。
            .callback = [this, op, pool_id, pg_num, fb](blockstore_op_t *bs_op)
            {
                // 在释放块存储请求前记入本地子操作统计。
                add_bs_subop_stats(op);
                // 将实际操作类型、本机编号和块存储返回码交给批次汇总。
                handle_flush_op(bs_op->opcode == BS_OP_ROLLBACK, pool_id, pg_num, fb, this->osd_num, bs_op->retval);
                // 结果已经交付，释放本地子请求并清除外层请求中的旧指针。
                delete op->bs_op;
                op->bs_op = NULL;
                // 正常回调已接管释放，移除析构时兜底回收的登记。
                pending_owned_ops.erase(op);
                // 最后释放外层请求及其复制的版本数组。
                delete op;
            },
            {
                // 块存储的回滚和稳定接口按记录条数解释 len。
                .len = (uint32_t)count,
            },
            // 块存储借用外层请求持有的数组，直到本地回调结束。
            .buf = (uint8_t*)op->buf,
        });
        // 入队后等待块存储回调，此处尚不能判定版本操作成功。
        bs->enqueue_op(op->bs_op);
    }
    else
    {
        // Peer
        // 远端分片通过发往对端 OSD 的出站请求处理。
        op->op_type = OSD_OP_OUT;
        // 将连续版本数组作为网络载荷，发送长度按字节计算。
        op->iov.push_back(op->buf, count * sizeof(obj_ver_id));
        // 两种版本操作共用副本协议的 sec_stab 请求布局。
        op->req = (osd_any_op_t){
            .sec_stab = {
                .header = {
                    .magic = SECONDARY_OSD_OP_MAGIC,
                    // 由操作码告诉对端应回滚版本还是将其标为稳定。
                    .opcode = (uint64_t)(rollback ? OSD_OP_SEC_ROLLBACK : OSD_OP_SEC_STABILIZE),
                },
                // 协议头记录载荷字节数，对端再除以单条记录大小。
                .len = count * sizeof(obj_ver_id),
            },
        };
        // 正常应答和发送失败共用回调，捕获目标编号以便定位出错副本。
        op->callback = [this, pool_id, pg_num, fb, peer_osd](osd_op_t *op)
        {
            // 从请求头辨认动作类型，从应答头取得该 OSD 的整份列表结果。
            handle_flush_op(op->req.hdr.opcode == OSD_OP_SEC_ROLLBACK, pool_id, pg_num, fb, peer_osd, op->reply.hdr.retval);
            // 批次已经收到结果，撤销请求登记后释放网络载荷。
            pending_owned_ops.erase(op);
            delete op;
        };
        // 无可用连接时提交函数会安排失败回调，析构期间还可能同步完成。
        if (!submit_to_osd(op, peer_osd))
        {
            // 通知上层停止派发，不在此处重复释放回调负责的请求。
            return false;
        }
    }
    // 本地已入队或远端已交给通信层，最终结果仍由对应回调报告。
    return true;
}

// 为 PG 退避期限和重试定时器提供同一单调时钟下的微秒时间。
static uint64_t monotonic_us()
{
    timespec tv;
    // 使用单调时钟，避免系统日历时间调整改变恢复等待时长。
    clock_gettime(CLOCK_MONOTONIC, &tv);
    // 秒换算为微秒，纳秒部分截去不足一微秒的余数。
    return tv.tv_sec*1000000 + tv.tv_nsec/1000;
}

// 按恢复类别和独立扫描游标挑选一个可立即执行且尚未在途的对象。
bool osd_t::pick_next_recovery(osd_recovery_op_t &op, uint64_t now_us)
{
    // 本机没有可扫描的 PG，调用方无需继续尝试填充恢复队列。
    if (!pgs.size())
    {
        return false;
    }
    // Degraded objects (recovery) and tombstones (cleanup) take turns,
    // misplaced objects (rebalance) wait until both have nothing to pick
    // 降级修复与墓碑清理互为第二选择，避免其中一类长期占满队列。
    int other = recovery_pick == OSD_REC_DEGRADED ? OSD_REC_TOMBSTONE : OSD_REC_DEGRADED;
    // 每轮最多检查三类候选，找到一个对象就把选择权交还给提交方。
    for (int tried = 0; tried < OSD_REC_MAX; tried++)
    {
        // 先试上次留下的优先类别，再试另一类，最后才考虑错位迁移。
        int kind = tried == 0 ? recovery_pick : (tried == 1 ? other : OSD_REC_MISPLACED);
        // 停止恢复只跳过降级对象，停止再均衡只跳过错位对象，两者均不屏蔽墓碑。
        if ((kind == OSD_REC_DEGRADED && no_recovery) || (kind == OSD_REC_MISPLACED && no_rebalance))
        {
            continue;
        }
        // Don't try to "recover" misplaced objects if "recovery" would make them degraded
        // 错位迁移额外检查 PG_DEGRADED，防止迁移后反而缺少目标副本。
        auto mask = kind == OSD_REC_DEGRADED ? (PG_ACTIVE | PG_HAS_DEGRADED) :
            kind == OSD_REC_MISPLACED ? (PG_ACTIVE | PG_DEGRADED | PG_HAS_MISPLACED) : (PG_ACTIVE | PG_HAS_TOMB);
        // 三类都要求 PG 活动并存在相应对象，错位类别还要求降级位为零。
        auto check = kind == OSD_REC_DEGRADED ? (PG_ACTIVE | PG_HAS_DEGRADED) :
            kind == OSD_REC_MISPLACED ? (PG_ACTIVE | PG_HAS_MISPLACED) : (PG_ACTIVE | PG_HAS_TOMB);
        // Each kind restarts from its own last object, then rescans from the beginning
        // 每个类别分别记住上次扫描的池和 PG，切换类别不会丢失进度。
        auto & last_pg = recovery_last_pg[kind];
        // 对象游标只在对应的起始 PG 内使用。
        auto & last_oid = recovery_last_oid[kind];
        // 池号为零表示本轮已从头扫描，无需到表尾后再绕一遍。
        bool from_start = !last_pg.pool_id;
    restart:
        // 从游标所在或其后的首个 PG 开始，原 PG 被移除也能继续向后找。
        for (auto pg_it = pgs.lower_bound(last_pg); pg_it != pgs.end(); pg_it++)
        {
            // 当前类别决定扫描降级对象、错位对象还是保留删除记录的对象。
            auto & src = kind == OSD_REC_DEGRADED ? pg_it->second.degraded_objects :
                kind == OSD_REC_MISPLACED ? pg_it->second.misplaced_objects : pg_it->second.tomb_objects;
            // 状态不匹配、仍在微秒退避期或实际集合为空时，跳过整个 PG。
            if ((pg_it->second.state & mask) != check || pg_it->second.recovery_retry_us > now_us || !src.size())
                continue;
            // 清理墓碑要检查离线节点上的遗留数据，普通恢复则检查池容量。
            if (kind == OSD_REC_TOMBSTONE)
            {
                // 死亡节点可能仍保存旧副本，此时不能提前抹去删除记录。
                if (pg_it->second.state & PG_LEFT_ON_DEAD)
                    continue;
            }
            else
            {
                // 从当前池配置读取是否已达到禁止回填的容量水位。
                auto pool_it = st_cli->pool_config.find(pg_it->first.pool_id);
                // 仅在查到配置且明确禁止回填时，才跨过该池的所有 PG。
                if (pool_it != st_cli->pool_config.end() && pool_it->second.backfillfull)
                {
                    // Skip the pool
                    // 把搜索下界推进到下一池的起点，避免逐个检查同池 PG。
                    last_pg = { .pool_id = pg_it->first.pool_id+1, .pg_num = 0 };
                    // 原池的对象位置不能带入新池。
                    last_oid = {};
                    // 用新的池号重新定位有序 PG 表中的起始位置。
                    goto restart;
                }
            }
            // Restart scanning from the next object
            // 起始 PG 从上次对象之后继续，其他 PG 从零对象键之后开始。
            for (auto obj_it = src.upper_bound(pg_it->first == last_pg ? last_oid : object_id{}); obj_it != src.end(); obj_it++)
            {
                // 只有墓碑清理需要逐对象等待此前删除操作的同步确认。
                if (kind == OSD_REC_TOMBSTONE)
                {
                    // Cleanup must wait for the fsync of tombstone and misplaced deletions
                    // 查出该对象最近一次需要同步的删除序号。
                    auto erase_it = pg_it->second.unsynced_deletes.find(obj_it->first);
                    // 删除序号仍高于全 OSD 的已同步水位时，暂时保留墓碑。
                    if (erase_it != pg_it->second.unsynced_deletes.end() &&
                        erase_it->second > sync_del_done)
                        continue;
                }
                // 三类任务共用对象索引，已有在途任务时继续寻找其他对象。
                if (recovery_ops.find(obj_it->first) == recovery_ops.end())
                {
                    // 把选中的类别交给提交阶段，决定走内部写还是墓碑清理。
                    op.kind = kind;
                    // 错位任务只是后备选择，不改变下轮两类优先任务的次序。
                    if (kind != OSD_REC_MISPLACED)
                        // 本轮选中降级对象后优先检查墓碑，选中墓碑后反向切换。
                        recovery_pick = kind == OSD_REC_DEGRADED ? OSD_REC_TOMBSTONE : OSD_REC_DEGRADED;
                    // 记录实际选中对象所在的 PG，供同类下一轮续扫。
                    last_pg = pg_it->first;
                    // 同时填写待提交对象号和本类别的最后选取位置。
                    last_oid = op.oid = obj_it->first;
                    // Switch to another PG after recovery_pg_switch operations
                    // to always mix all PGs during recovery but still benefit
                    // from recovery queue depth greater than 1
                    // 按本类别成功选取的次数切换 PG，计数发生在请求执行之前。
                    if (++recovery_pg_done[kind] >= recovery_pg_switch)
                    {
                        // 用完本轮选取额度，下一轮重新累计。
                        recovery_pg_done[kind] = 0;
                        // 将下次查找的下界移到当前 PG 之后。
                        last_pg.pg_num++;
                        // 新 PG 从头选取，不能沿用刚选中的对象键。
                        last_oid = {};
                    }
                    // 此处只选定对象，调用方还要登记在途任务并实际提交。
                    return true;
                }
            }
        }
        // 已扫到 PG 表尾，重置本类别的两个游标以便从头查找。
        last_pg = {};
        last_oid = {};
        // 若本轮从中途开始，再从表头补扫一次此前略过的对象。
        if (!from_start)
        {
            // 标记已经回绕，避免没有合格对象时无限重复扫描。
            from_start = true;
            // 保持当前类别不变，使用清零后的 PG 和对象游标重新查找。
            goto restart;
        }
    }
    // 所有类别暂时都没有可选对象，仍可能存在在途任务或暂停中的 PG。
    return false;
}

// 把已登记的恢复任务转换为内部墓碑清理或零字节主写，并安装对应的完成处理。
void osd_t::submit_recovery_op(osd_recovery_op_t *op)
{
    if (log_level > 2)
    {
        printf("Submitting recovery operation for %jx:%jx (%s)\n", op->oid.inode, op->oid.stripe,
            op->kind == OSD_REC_TOMBSTONE ? "tombstone cleanup" : (op->kind == OSD_REC_MISPLACED ? "misplaced" : "degraded"));
    }
    // 墓碑清理需要核对删除记录和旧副本，使用专门的内部操作码。
    if (op->kind == OSD_REC_TOMBSTONE)
    {
        // Tombstone cleanup runs as an internal write-like operation
        // 单独创建可进入对象写队列的请求，供清理状态机跨轮使用。
        osd_op_t *cleanup_op = new osd_op_t();
        // 清零主操作上下文，让清理流程从首次入队状态开始。
        osd_primary_op_data_t *od = (osd_primary_op_data_t*)calloc_or_die(1, sizeof(osd_primary_op_data_t));
        // 对象写队列使用完整逻辑对象号定位清理任务。
        od->oid = op->oid;
        // 保留指向在途任务的引用，供清理流程保存墓碑版本和分批子请求。
        od->recovery_op = op;
        // 清理请求作为本机接收的操作进入统一分派流程。
        cleanup_op->op_type = OSD_OP_IN;
        // 标明内部来源，执行入口会拒绝外部客户端发起的墓碑清理。
        cleanup_op->client_id = SELF_CLIENT;
        // 把预建的对象上下文交给主操作状态机和完成流程。
        cleanup_op->op_data = od;
        // 借用读写请求头承载内部清理指令，完整条带位置已保存在上下文中。
        cleanup_op->req = (osd_any_op_t){ .rw = {
            .header = {
                .magic = SECONDARY_OSD_OP_MAGIC,
                // 此操作码使执行入口转入 continue_primary_forget。
                .opcode = OSD_OP_TOMB_CLEANUP,
            },
            // 请求头保留所属 inode，便于按对象归属识别本次清理。
            .inode = op->oid.inode,
        } };
        // 清理流程结束时直接归还恢复名额，不经过普通恢复写的退避分支。
        cleanup_op->callback = [this, op](osd_op_t *qop)
        {
            // Deletes the queue op (op->osd_op) and the recovery_ops entry
            // 统一释放队列请求和在途任务，是否仍需清理由下一次对象扫描决定。
            finish_recovery_op(op);
        };
        // 执行前建立任务到请求的反向关联，完成路径将通过它释放请求。
        op->osd_op = cleanup_op;
        // 经统一入口检查内部身份，再让墓碑清理与同对象写入排队。
        exec_op(cleanup_op);
        // 清理已交给专用状态机，不能再为这个对象发起恢复写。
        return;
    }
    // 降级修复和错位迁移共用主写流程，由对象现有布局决定要补写的分片。
    op->osd_op = new osd_op_t();
    // 将恢复引擎构造的请求标为主动发起的操作。
    op->osd_op->op_type = OSD_OP_OUT;
    // 构造普通主写格式，使恢复复用版本选择、读改写和副本提交逻辑。
    op->osd_op->req = (osd_any_op_t){
        .rw = {
            .header = {
                .magic = SECONDARY_OSD_OP_MAGIC,
                .id = 1,
                // 使用主写操作码，让主 OSD 根据当前对象状态决定修复工作。
                .opcode = OSD_OP_WRITE,
            },
            // inode 携带池归属，与条带位置共同确定需要恢复的对象。
            .inode = op->oid.inode,
            // 逻辑条带起点直接作为主写的字节偏移。
            .offset = op->oid.stripe,
            // 不提供新用户数据，借零长度写触发已有对象的布局修复。
            .len = 0,
        },
    };
    // 标记为本机内部请求，完成结果交回恢复引擎。
    op->osd_op->client_id = SELF_CLIENT;
    // 主写完成后保留在途任务，直到事件循环处理结果并归还队列名额。
    op->osd_op->callback = [this, op](osd_op_t *osd_op)
    {
        // 延后释放请求和补充队列，避免在主写完成调用栈中直接重入恢复扫描。
        ringloop->set_immediate([this, op]()
        {
            // 按对象当前映射重新查找 PG，异步执行期间原 PG 可能已经移除。
            auto pg_it = pgs.find((pool_pg_num_t){ .pool_id = INODE_POOL(op->oid.inode), .pg_num = map_to_pg(op->oid) });
            // 使用完成时的单调微秒时间判断已有暂停是否到期。
            uint64_t now_us = monotonic_us();
            // 零长度恢复写以非负结果结束，负值才参与失败退避判断。
            if (op->osd_op->reply.hdr.retval < 0)
            {
                // Error recovering object
                // EPIPE is totally harmless (peer is gone), others like EIO/EDOM may be not
                // and usually repeat (ENOSPC too), so pause the PG's recovery instead of spinning
                uint64_t retry_ms = 0;
                // 对端掉线交给连接和协商流程处理，其他错误只暂停仍存在的 PG。
                if (op->osd_op->reply.hdr.retval != -EPIPE && pg_it != pgs.end())
                {
                    // 退避由整个 PG 共用，同组其他对象也会暂缓选取。
                    auto & pg = pg_it->second;
                    // 已有暂停尚未结束时，同批在途请求的失败不再叠加等待时间。
                    if (pg.recovery_retry_us <= now_us)
                    {
                        // 首次失败等待一秒，此后每次到期再失败便加倍，最多六十秒。
                        pg.recovery_backoff_us = pg.recovery_backoff_us
                            ? std::min(pg.recovery_backoff_us*2, (uint64_t)RECOVERY_RETRY_MAX_US) : RECOVERY_RETRY_MIN_US;
                        // 保存绝对微秒期限，供对象选择和最早重试定时器共同检查。
                        pg.recovery_retry_us = now_us + pg.recovery_backoff_us;
                    }
                    retry_ms = (pg.recovery_retry_us - now_us) / 1000;
                }
                printf(
                    "[PG %u/%u] Recovery operation failed with object %jx:%jx: error %jd, retrying in %ju ms\n",
                    INODE_POOL(op->oid.inode), map_to_pg(op->oid),
                    op->oid.inode, op->oid.stripe, op->osd_op->reply.hdr.retval, retry_ms
                );
            }
            // 成功结果可以重置过往退避，但要保留同组其他请求刚触发的暂停。
            else
            {
                // An operation started before the pause doesn't end it
                // 只有 PG 仍存在且当前时间已越过暂停期限，才允许清除退避历史。
                if (pg_it != pgs.end() && pg_it->second.recovery_retry_us <= now_us)
                {
                    // 下次发生需要暂停的错误时重新从最短间隔起步。
                    pg_it->second.recovery_backoff_us = 0;
                }
                if (log_level > 2)
                {
                    printf("Recovery operation done for %jx:%jx\n", op->oid.inode, op->oid.stripe);
                }
            }
            // 无论成败都释放本次任务，后续扫描依据对象状态和暂停期限重新选择。
            finish_recovery_op(op);
        });
    };
    // 通过本机执行入口进入主写状态机，完成后由上面的回调处理返回码。
    exec_op(op->osd_op);
}

// 根据恢复调节周期重设采样定时器，关闭自动调节时改用固定延迟。
void osd_t::apply_recovery_tune_interval()
{
    // 已注册过调节定时器时先撤销旧周期，避免同时运行两套采样。
    if (rtune_timer_id >= 0)
    {
        // 从定时器管理器移除旧的重复回调。
        tfd->clear_timer(rtune_timer_id);
        // 负编号表示当前没有生效的自动调节定时器。
        rtune_timer_id = -1;
    }
    // 非零周期启用按恢复负载动态计算的等待时间。
    if (recovery_tune_interval != 0)
    {
        // 配置周期以秒计，换算成毫秒后注册重复定时器。
        rtune_timer_id = this->tfd->set_timer(recovery_tune_interval*1000, true, [this](int timer_id)
        {
            // 每个周期根据新增的副本操作统计更新恢复延迟目标。
            tune_recovery();
        });
    }
    else
    {
        // 停用采样后直接使用配置的固定微秒延迟。
        recovery_target_sleep_us = recovery_sleep_us;
    }
}

// 回收一次恢复或清理任务，按完成数触发自动同步，再补充空出的恢复名额。
void osd_t::finish_recovery_op(osd_recovery_op_t *op)
{
    // CAREFUL! op = &recovery_ops[op->oid]. Don't access op->* after recovery_ops.erase()
    // 在删除任务映射项之前，先释放它持有的内部操作请求。
    delete op->osd_op;
    // 解除任务对已释放请求的引用。
    op->osd_op = NULL;
    // 解除对象在途去重并释放队列名额，此后不能再访问 op。
    recovery_ops.erase(op->oid);
    // 未采用全部立即提交时，需要周期性推动恢复产生的删除等变更同步。
    if (immediate_commit != IMMEDIATE_ALL)
    {
        // 这里累计进入收尾的任务次数，失败的恢复写也会经过此处。
        recovery_done++;
        // 达到配置的完成批量后尝试发起一次内部同步。
        if (recovery_done >= recovery_sync_batch)
        {
            // Force sync every <recovery_sync_batch> operations
            // This is required not to pile up an excessive amount of delete operations
            // 已有自动同步在途时不会重复创建请求，此处也不等待同步完成。
            autosync();
            // 发起同步尝试后重新累计下一批完成次数。
            recovery_done = 0;
        }
    }
    // 立即尝试填补空位，没有合格对象时由扫描流程安排最早重试。
    continue_recovery();
}

// 根据前台与恢复副本操作的耗时增量，计算平滑后的恢复子操作等待时间。
void osd_t::tune_recovery()
{
    // 仅统计列出的副本读写、稳定、同步、删除和墓碑操作。
    static int accounted_ops[] = {
        OSD_OP_SEC_READ, OSD_OP_SEC_WRITE, OSD_OP_SEC_WRITE_STABLE,
        OSD_OP_SEC_STABILIZE, OSD_OP_SEC_SYNC, OSD_OP_SEC_DELETE, OSD_OP_SEC_TOMBSTONE
    };
    // 分别累计本周期全部操作耗时、恢复耗时和恢复次数，耗时单位为微秒。
    uint64_t total_client_usec = 0, total_recovery_usec = 0, recovery_count = 0;
    // 每个操作码各取一次累计值差分，并保存供下一周期使用的快照。
    for (int i = 0; i < sizeof(accounted_ops)/sizeof(accounted_ops[0]); i++)
    {
        // 总统计包含恢复操作，先汇总本周期新增的全部耗时。
        total_client_usec += (msgr.stats.op_stat_sum[accounted_ops[i]]
            - rtune_prev_stats.op_stat_sum[accounted_ops[i]]);
        // 从恢复专用统计中取出同一操作码的新增耗时。
        total_recovery_usec += (msgr.recovery_stats.op_stat_sum[accounted_ops[i]]
            - rtune_prev_recovery_stats.op_stat_sum[accounted_ops[i]]);
        // 恢复次数增量同时用于计算平均延迟和每秒子操作数。
        recovery_count += (msgr.recovery_stats.op_stat_count[accounted_ops[i]]
            - rtune_prev_recovery_stats.op_stat_count[accounted_ops[i]]);
        // 将当前总耗时作为下次采样的起点，避免重复计算本周期。
        rtune_prev_stats.op_stat_sum[accounted_ops[i]] = msgr.stats.op_stat_sum[accounted_ops[i]];
        // 恢复耗时与次数分别保存，下一轮仍按相同操作码取差值。
        rtune_prev_recovery_stats.op_stat_sum[accounted_ops[i]] = msgr.recovery_stats.op_stat_sum[accounted_ops[i]];
        rtune_prev_recovery_stats.op_stat_count[accounted_ops[i]] = msgr.recovery_stats.op_stat_count[accounted_ops[i]];
    }
    // 扣除恢复占用后，剩余耗时用于估计客户端负载。
    total_client_usec -= total_recovery_usec;
    // 本周期没有恢复样本时无法计算平均延迟，保留原有等待目标。
    if (recovery_count == 0)
    {
        return;
    }
    // example:
    // total 3 GB/s
    // recovery queue 1
    // 120 OSDs
    // EC 5+3
    // 128kb block_size => 640kb object
    // 3000*1024/640/120 = 40 MB/s per OSD = 64 recovered objects per OSD
    //   = 64*8*2 subops = 1024 recovery subop iops
    // 8 recovery subop queue
    // => subop avg latency = 0.0078125 sec
    // utilisation = 8
    // target util 1
    // intuitively target latency should be 8x of real
    // target_lat = rtune_avg_lat * utilisation / target_util
    //            = rtune_avg_lat * rtune_avg_lat * rtune_avg_iops / target_util
    //            = 0.0625
    // recovery utilisation will be 1
    // 客户端累计微秒耗时除以周期微秒数，估算并发操作的平均占用量。
    rtune_client_util = total_client_usec/1000000.0/recovery_tune_interval;
    // 客户端负载低时允许较高恢复占用，高于上界时降到最低目标，中间线性过渡。
    rtune_target_util = (rtune_client_util < recovery_tune_client_util_low
        ? recovery_tune_util_high
        : recovery_tune_util_low + (rtune_client_util >= recovery_tune_client_util_high
            ? 0 : (recovery_tune_util_high-recovery_tune_util_low)*
                (recovery_tune_client_util_high-rtune_client_util)/(recovery_tune_client_util_high-recovery_tune_client_util_low)
        )
    );
    // 用本周期恢复总耗时除以子操作次数，得到平均微秒延迟。
    rtune_avg_lat = total_recovery_usec/recovery_count;
    // 按当前估算占用量与目标占用量的比例缩放平均延迟，得到期望总时长。
    uint64_t target_lat = rtune_avg_lat * rtune_avg_lat/1000000.0 * recovery_count/recovery_tune_interval / rtune_target_util;
    // 目标时长超过实测延迟的部分才需额外等待，差值不超过最小门槛时取零。
    auto sleep_us = target_lat > rtune_avg_lat+recovery_tune_sleep_min_us ? target_lat-rtune_avg_lat : 0;
    // 推算出的等待时间超过截止值时舍弃这次样本，不把异常值加入移动平均。
    if (sleep_us > recovery_tune_sleep_cutoff_us)
    {
        return;
    }
    // 配置的聚合样本数改变后，旧窗口的下标和累计值不能继续沿用。
    if (recovery_target_sleep_items.size() != recovery_tune_agg_interval)
    {
        // 按新的采样窗口长度调整保存微秒延迟的环形数组。
        recovery_target_sleep_items.resize(recovery_tune_agg_interval);
        // 清空全部槽位，防止保留下来的旧样本参与新窗口求和。
        for (int i = 0; i < recovery_tune_agg_interval; i++)
            recovery_target_sleep_items[i] = 0;
        // 新窗口从零累计，不再包含旧周期的延迟总量。
        recovery_target_sleep_total = 0;
        // 下一个有效样本从首个槽位开始写入。
        recovery_target_sleep_cur = 0;
        // 重新统计已填入的有效样本，避免起步时把空槽算进平均值。
        recovery_target_sleep_count = 0;
    }
    // 覆盖槽位之前先扣掉其中的旧延迟，保持窗口总和准确。
    recovery_target_sleep_total -= recovery_target_sleep_items[recovery_target_sleep_cur];
    // 将本周期推算的等待微秒数写入当前槽位。
    recovery_target_sleep_items[recovery_target_sleep_cur] = sleep_us;
    // 按窗口长度循环推进写入位置，窗口长度必须为正。
    recovery_target_sleep_cur = (recovery_target_sleep_cur+1) % recovery_tune_agg_interval;
    // 把本轮新样本加入最近若干周期的总延迟。
    recovery_target_sleep_total += sleep_us;
    // 窗口填满前逐次增加分母，填满后每次只替换最老样本。
    if (recovery_target_sleep_count < recovery_tune_agg_interval)
        recovery_target_sleep_count++;
    // 发布有效样本的平均微秒延迟，供恢复相关子操作设置等待定时器。
    recovery_target_sleep_us = recovery_target_sleep_total / recovery_target_sleep_count;
    if (log_level > 1)
    {
        printf(
            "[OSD %ju] auto-tune: client util: %.2f, recovery util: %.2f, lat: %ju us -> target util %.2f, delay %ju us\n",
            osd_num, rtune_client_util, total_recovery_usec/1000000.0/recovery_tune_interval,
            rtune_avg_lat, rtune_target_util, recovery_target_sleep_us
        );
    }
}

// Just trigger write requests for degraded objects. They'll be recovered during writing
// 尽量填满恢复队列，返回 false 表示本轮已找不到可立即提交的对象。
bool osd_t::continue_recovery()
{
    // One time for picking and the retry timer, or a pause ending in between is lost
    // 选择和安排重试共用时间快照，避免扫描途中到期的 PG 错过唤醒。
    uint64_t now_us = monotonic_us();
    // 以在途对象数限制并发，不把一个对象内部的多个副本请求分别占位。
    while (recovery_ops.size() < recovery_queue_depth)
    {
        // 每个空位先使用临时任务接收选中的对象号和恢复类别。
        osd_recovery_op_t op;
        // 只有找到符合状态、容量、同步和退避要求的对象才占用名额。
        if (pick_next_recovery(op, now_us))
        {
            // 提交前先按对象号登记，后续扫描便不会重复选中同一对象。
            recovery_ops[op.oid] = op;
            // 将映射中跨回调存活的任务交给执行流程，不能传入栈上临时对象。
            submit_recovery_op(&recovery_ops[op.oid]);
        }
        else
        {
            // 暂无可选对象时查找最近的 PG 暂停期限，避免反复空扫。
            schedule_recovery_retry(now_us);
            // 通知主调度循环可清除恢复位，在途完成或定时器仍可触发后续扫描。
            return false;
        }
    }
    // 队列已经达到深度上限，调用方应保留恢复调度状态。
    return true;
}

// Wake recovery up when the nearest paused PG may be retried
// 为全部暂停中的 PG 共用一个一次性定时器，在最早期限到达时重启恢复扫描。
void osd_t::schedule_recovery_retry(uint64_t now_us)
{
    // 零表示尚未找到晚于本轮扫描时间的重试期限。
    uint64_t retry_us = 0;
    // 遍历本机所有 PG，从各自的绝对微秒期限中选出最近一个。
    for (auto & pgp: pgs)
    {
        // 只考虑选取对象时仍在暂停的 PG，并用更早的期限替换当前候选。
        if (pgp.second.recovery_retry_us > now_us && (!retry_us || retry_us > pgp.second.recovery_retry_us))
        {
            // 保存绝对到期时间，注册定时器前再扣除扫描已经花掉的时间。
            retry_us = pgp.second.recovery_retry_us;
        }
    }
    // 上一轮安排的唤醒可能已经过时，本轮即使没有候选也要撤销它。
    if (recovery_retry_timer_id >= 0)
    {
        // 清除旧定时器，避免多个唤醒同时推动同一恢复队列。
        tfd->clear_timer(recovery_retry_timer_id);
        // 先标记为未注册，只有找到新期限时才会重新获得编号。
        recovery_retry_timer_id = -1;
    }
    // 没有未来暂停期限时无需设置定时器，等待其他状态变化重新驱动恢复。
    if (retry_us)
    {
        // 重新读取当前单调时间，将扫描时选出的绝对期限转换为剩余等待时间。
        uint64_t cur_us = monotonic_us();
        // 使用一次性微秒定时器，扫描期间已经到期的任务只再等一微秒。
        recovery_retry_timer_id = tfd->set_timer_us(retry_us > cur_us ? retry_us - cur_us : 1, false, [this](int timer_id)
        {
            // 本次定时器已经触发，下一次扫描可以重新安排唤醒。
            recovery_retry_timer_id = -1;
            // 重新置恢复调度位，让主循环按最新 PG 状态挑选对象。
            peering_state = peering_state | OSD_RECOVERING;
            // 唤醒事件循环执行扫描，定时器本身不直接重发失败请求。
            ringloop->wakeup();
        });
    }
}
