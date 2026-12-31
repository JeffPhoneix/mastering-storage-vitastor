// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "osd_primary.h"

// 丢弃已接收的巡检页，让下一页从下标零开始消费。
void osd_t::clear_scrub_list()
{
    // 本地和远端列举成功后都把结果数组交给当前页持有。
    if (scrub_cur_list.buf)
        free(scrub_cur_list.buf);
    // 同时清空缓冲区指针和三种计数，避免沿用上一页的结束条件。
    scrub_cur_list = {};
    scrub_list_pos = 0;
}

// 向选中的一个 PG 成员索取从 min_oid 开始的一页对象版本。
void osd_t::scrub_list(pool_pg_num_t pg_id, osd_num_t role_osd, object_id min_oid)
{
    // 池号限定 inode 范围，PG 号限定这个池内要列举的分区。
    pool_id_t pool_id = pg_id.pool_id;
    pg_num_t pg_num = pg_id.pg_num;
    // 使用已生效的条带步长和 PG 数，让列举与当前对象映射一致。
    auto & pool_cfg = st_cli->pool_config.at(pool_id);
    // 所有 PG 共用一个结果页，同一时刻只允许一笔列举在途。
    assert(!scrub_list_op);
    // 成员就是本机时直接提交块存储操作，省去对端协议往返。
    if (role_osd == this->osd_num)
    {
        // Self
        // 用内部请求持有块存储操作和本次列举的计时信息。
        osd_op_t *op = new osd_op_t();
        op->op_type = 0;
        // 标明来源为本机，完成后直接回到巡检调度器。
        op->client_id = SELF_CLIENT;
        // 从构造本地列举时开始计算子操作耗时。
        clock_gettime(CLOCK_REALTIME, &op->tv_begin);
        // 单独分配异步列举描述符，直到块存储回调才释放。
        op->bs_op = new blockstore_op_t();
        op->bs_op->opcode = BS_OP_LIST;
        // 按池的 PG 条带字节数对齐后计算对象归属。
        op->bs_op->pg_alignment = pool_cfg.applied_pg_stripe_size;
        // 任一分量非零都表示已有续页起点，保留其原始角色位。
        if (min_oid.inode != 0 || min_oid.stripe != 0)
            op->bs_op->min_oid = min_oid;
        else
        {
            // 首次列举从池号占据 inode 高位的最小对象键开始。
            op->bs_op->min_oid.inode = ((uint64_t)pool_id << (64 - POOL_ID_BITS));
            op->bs_op->min_oid.stripe = 0;
        }
        // 上界取下一池首个 inode 的前一个值，并覆盖其所有条带。
        op->bs_op->max_oid.inode = ((uint64_t)(pool_id+1) << (64 - POOL_ID_BITS)) - 1;
        op->bs_op->max_oid.stripe = UINT64_MAX;
        // 页限按稳定版本条目计，返回数组还可能包含其他版本和墓碑。
        op->bs_op->list_stable_limit = scrub_list_limit;
        // 块存储按生效的 PG 总数取模，分区下标从零开始。
        op->bs_op->pg_count = pool_cfg.applied_pg_count;
        op->bs_op->pg_number = pg_num-1;
        // 块存储完成列举后才可读取返回数组并推进调度。
        op->bs_op->callback = [this, op](blockstore_op_t *bs_op)
        {
            // 先解除列举占位，使后面的续扫能够提交下一页。
            scrub_list_op = NULL;
            // 本地列举失败时没有可消费的结果页，走强制停机路径。
            if (op->bs_op->retval < 0)
            {
                printf("Local OP_LIST failed: retval=%jd\n", op->bs_op->retval);
                // 以失败状态停止本 OSD，避免把错误当作空页结束巡检。
                force_stop(1);
                return;
            }
            // 在释放请求之前计入本地列举耗时。
            add_bs_subop_stats(op);
            // 接管块存储返回的对象版本数组，后续由 clear_scrub_list 释放。
            scrub_cur_list = {
                .buf = (obj_ver_id*)op->bs_op->buf,
                // 返回值统计全部条目，包含尾部的删除记录。
                .total_count = (uint64_t)op->bs_op->retval,
                // LIST 借用 version 字段传递稳定区长度，续页要用其末项。
                .stable_count = op->bs_op->version,
                // 记下尾部墓碑数量，扫描时从总条目数中扣除。
                .tombstone_count = op->bs_op->tombstone_count,
            };
            // 新页从第一项开始，旧请求不再持有块存储描述符。
            scrub_list_pos = 0;
            delete op->bs_op;
            op->bs_op = NULL;
            delete op;
            // 请求已销毁，调度器只依赖刚接管的页和 PG 游标。
            continue_scrub();
        };
        // 入队前登记在途请求，防止重复列举覆盖共享页。
        scrub_list_op = op;
        // 提交后等待块存储回调，当前还没有对象可供比较。
        bs->enqueue_op(op->bs_op);
    }
    else
    {
        // Peer
        // 远端成员通过现有 OSD 连接接收普通的分区列举请求。
        osd_op_t *op = new osd_op_t();
        op->op_type = OSD_OP_OUT;
        // 将请求绑定到所选成员的连接，失败时按该连接断开。
        op->client_id = msgr.osd_peers.at(role_osd)->client_id;
        // 不带主端合并标志，只取这个成员本地保存的版本清单。
        op->req = (osd_any_op_t){
            .sec_list = {
                .header = {
                    .magic = SECONDARY_OSD_OP_MAGIC,
                    .opcode = OSD_OP_SEC_LIST,
                },
                // 线上 PG 号从一开始，由接收端换算成块存储下标。
                .list_pg = pg_num,
                // 将当前映射参数一并传给对端，以同一规则筛选分区。
                .pg_count = (uint32_t)pool_cfg.applied_pg_count,
                .pg_stripe_size = pool_cfg.applied_pg_stripe_size,
                // 首次请求限定整个池，续页则从指定 inode 和条带开始。
                .min_inode = min_oid.inode ? min_oid.inode : ((uint64_t)(pool_id) << (64 - POOL_ID_BITS)),
                .max_inode = ((uint64_t)(pool_id+1) << (64 - POOL_ID_BITS)) - 1,
                .min_stripe = min_oid.stripe,
                // 与本地使用同一个稳定项页限，便于统一判断是否还有下一页。
                .stable_limit = scrub_list_limit,
            },
        };
        // 收到对端回复后才能决定接管结果还是断开失败连接。
        op->callback = [this, role_osd](osd_op_t *op)
        {
            // 无论成功失败，这笔请求都不再阻塞新的列举。
            scrub_list_op = NULL;
            // 负返回值表示本次没有有效清单，本回调不直接重试。
            if (op->reply.hdr.retval < 0)
            {
                printf("Failed to get object list from OSD %ju (retval=%jd), disconnecting peer\n", role_osd, op->reply.hdr.retval);
                // 先保存连接标识，释放请求后仍需通知消息层断开。
                uint64_t fail_client_id = op->client_id;
                delete op;
                // 交由连接断开路径处理成员变化，不能用失败结果推进游标。
                msgr.stop_client(fail_client_id);
                return;
            }
            // 统一成本地列举使用的页结构，保留总数、稳定区长度和墓碑数。
            scrub_cur_list = {
                .buf = (obj_ver_id*)op->buf,
                .total_count = (uint64_t)op->reply.hdr.retval,
                .stable_count = op->reply.sec_list.stable_count,
                .tombstone_count = op->reply.sec_list.tombstone_count,
            };
            // 从新页首项开始扫描，数组的所有权随即从网络请求转出。
            scrub_list_pos = 0;
            // set op->buf to NULL so it doesn't get freed
            op->buf = NULL;
            delete op;
            // 回到对象调度循环，按剩余并发名额消费这一页。
            continue_scrub();
        };
        // 先登记唯一在途列举，再把请求交给消息层发送。
        scrub_list_op = op;
        msgr.outbox_push(op);
    }
}

// 返回 2 时填入待巡检对象，1 表示等待列举，0 表示本轮无可派发对象。
int osd_t::pick_next_scrub(object_id & next_oid)
{
    // 本机已没有 PG，旧页及它所属的 PG 游标都失效。
    if (!pgs.size())
    {
        // 释放最后一页，下一次从新的 PG 集合起点搜索。
        clear_scrub_list();
        scrub_last_pg = {};
        return 0;
    }
    // 共享页正在获取中，等回调接管数组后再选对象。
    if (scrub_list_op)
    {
        return 1;
    }
    timespec tv_now;
    // 用实时时钟的秒数与 PG 历史里记录的绝对期限比较。
    clock_gettime(CLOCK_REALTIME, &tv_now);
    // 有续扫位置时允许从表尾回绕一次，以覆盖排在它之前的 PG。
    bool rescan = scrub_last_pg.pool_id != 0 || scrub_last_pg.pg_num != 0;
    // Restart scanning from the same PG as the last time
    // 上次的 PG 若已移除，就从仍存在的下一个键接着找。
    auto pg_it = pgs.lower_bound(scrub_last_pg);
    // 续扫键已越过表尾，立即回到表头并用掉这次回绕机会。
    if (pg_it == pgs.end() && rescan)
    {
        pg_it = pgs.begin();
        rescan = false;
    }
    // 搜索期间顺便记下未来最早到期的活动 PG。
    pg_t *nearest_pg = NULL;
    // 逐个检查 PG，拿到对象或发起列举就把控制权交还调度器。
    while (pg_it != pgs.end())
    {
        // 只有活动、已安排巡检且期限已到的 PG 才能启动数据读取。
        if ((pg_it->second.state & PG_ACTIVE) && pg_it->second.next_scrub && pg_it->second.next_scrub <= tv_now.tv_sec)
        {
            // Continue scrubbing from the next object
            // 共享页只属于上次记录的 PG，切换分区后必须重新列举。
            if (scrub_last_pg == pg_it->first)
            {
                // Tombstone entries at the tail don't need data comparison - skip them
                // 扫描范围包含稳定和不稳定数据项，止于首条墓碑之前。
                uint64_t scrub_scan_end = scrub_cur_list.total_count - scrub_cur_list.tombstone_count;
                // 每轮消费一个版本条目，直到找到可派发对象或用完本页。
                while (scrub_list_pos < scrub_scan_end)
                {
                    // 复制原始键，保留数组中的角色位供稳定区续页使用。
                    auto oid = scrub_cur_list.buf[scrub_list_pos].oid;
                    // 去掉分片角色位，让同一条带的各角色共用对象级占位。
                    oid.stripe &= ~STRIPE_MASK;
                    // 在检查冲突前前移游标，繁忙条目不会卡住这一页。
                    scrub_list_pos++;
                    // 跳过正在恢复、已占巡检名额或已有排队写入的对象。
                    if (recovery_ops.find(oid) == recovery_ops.end() &&
                        scrub_ops.find(oid) == scrub_ops.end() &&
                        pg_it->second.write_queue.find(oid) == pg_it->second.write_queue.end())
                    {
                        // 将去掉角色位的对象键交给调用者构造整条带巡检。
                        next_oid = oid;
                        // 若 PG 尚未显示巡检中，在交出对象前补上状态并上报。
                        if (!(pg_it->second.state & PG_SCRUBBING))
                        {
                            // Currently scrubbing this PG
                            pg_it->second.state = pg_it->second.state | PG_SCRUBBING;
                            // 将巡检状态变化加入 PG 状态上报流程。
                            report_pg_state(pg_it->second);
                        }
                        // 只交出一个对象，下一次从已经前移的页内位置继续。
                        return 2;
                    }
                }
            }
            // 同一 PG 的数据项已耗尽且稳定区未满页，才可结束该 PG 的列举。
            if (scrub_last_pg == pg_it->first &&
                scrub_list_pos >= scrub_cur_list.total_count - scrub_cur_list.tombstone_count &&
                scrub_cur_list.stable_count < scrub_list_limit)
            {
                // End of the list, mark this PG as scrubbed and go to the next PG
            }
            else
            {
                // Continue listing
                // 新 PG 默认从池首开始，满页续查才需要计算下一个对象键。
                object_id scrub_last_oid = {};
                // 只有本 PG 的稳定区非空，才有可用的有序分页边界。
                if (scrub_last_pg == pg_it->first && scrub_cur_list.stable_count > 0)
                {
                    // 取最后一条稳定记录，不能用后面的不稳定版本或墓碑续页。
                    scrub_last_oid = scrub_cur_list.buf[scrub_cur_list.stable_count-1].oid;
                    // 列举下界包含自身，原始条带键加一可越过上一页末项。
                    scrub_last_oid.stripe++;
                }
                // 零表示尚未选出提供清单的成员。
                osd_num_t scrub_osd = 0;
                // 遍历当前成员，先保留首个非零 OSD，遇到本机则优先用本机。
                for (osd_num_t pg_osd: pg_it->second.cur_set)
                {
                    // 已选远端后只有本机能替换它，后续空位不会覆盖选择。
                    if (pg_osd == this->osd_num || scrub_osd == 0)
                        scrub_osd = pg_osd;
                }
                // 首次请求清单时就标记巡检中，即使这一页最终为空。
                if (!(pg_it->second.state & PG_SCRUBBING))
                {
                    // Currently scrubbing this PG
                    pg_it->second.state = pg_it->second.state | PG_SCRUBBING;
                    // 让 PG 状态观察者看到列举阶段也已经开始。
                    report_pg_state(pg_it->second);
                }
                // 续页键已经复制，可以释放上一页的版本数组。
                clear_scrub_list();
                // 先记录新页所属 PG，回调续扫时才会消费正确的清单。
                scrub_last_pg = pg_it->first;
                // 向选中的单个成员异步请求本页，返回 1 让调用者暂停派发。
                scrub_list(pg_it->first, scrub_osd, scrub_last_oid);
                return 1;
            }
            // 这里表示清单已扫完，之前派发的对象读仍可能在途。
            if (pg_it->second.state & PG_SCRUBBING)
            {
                // 清掉续扫键及 PG 巡检位，后续选择不再复用本轮页面。
                scrub_last_pg = {};
                pg_it->second.state = pg_it->second.state & ~PG_SCRUBBING;
                // 清除已消费的期限，使自动计划能在状态上报时安排下一轮。
                pg_it->second.next_scrub = 0;
                // 巡检期限属于 PG 历史，随这次状态变化一起更新。
                pg_it->second.history_changed = true;
                // 活动 PG 的上报路径会再次检查是否需要自动安排巡检。
                report_pg_state(pg_it->second);
            }
            // The list is definitely not needed anymore
            // 本 PG 不再续页，释放最后一批条目后继续检查其他 PG。
            clear_scrub_list();
        }
        // 活动但尚未到期的 PG 可作为下一次全局唤醒的候选。
        else if ((pg_it->second.state & PG_ACTIVE) && pg_it->second.next_scrub > tv_now.tv_sec)
        {
            // 只保留期限最早的候选，避免为每个 PG 创建定时器。
            if (!nearest_pg || pg_it->second.next_scrub < nearest_pg->next_scrub)
                nearest_pg = &pg_it->second;
        }
        // 当前 PG 没有可立即交出的对象，转向下一个分区。
        pg_it++;
        // 从中间恢复扫描时再从表头检查一遍，清掉标志以免无限回绕。
        if (pg_it == pgs.end() && rescan)
        {
            // Scan one more time to guarantee that there are no PGs to scrub
            pg_it = pgs.begin();
            rescan = false;
        }
    }
    // Re-arm the single global scrub timer for the earliest remaining PG, if any
    // 没有当前任务时，给最近的未来期限保留一次唤醒。
    if (nearest_pg)
    {
        // 调度函数会比较已有期限，避免推迟更早的唤醒。
        schedule_scrub(*nearest_pg);
    }
    // Scanned all PGs - no more scrubs to do
    // 本轮没有可派发工作，允许事件循环清除 OSD 级巡检标志。
    return 0;
}

// 把一个逻辑对象交给主端巡检，并在完成后按限速配置归还队列名额。
void osd_t::submit_scrub_op(object_id oid)
{
    // 请求存活到本机完成回调，期间以对象键登记在 scrub_ops 中。
    auto osd_op = new osd_op_t();
    osd_op->op_type = OSD_OP_OUT;
    // SELF_CLIENT 让 finish_op 直接调用回调，无需发送网络回复。
    osd_op->client_id = SELF_CLIENT;
    // 复用读写请求布局，把巡检操作送入主端统一分派入口。
    osd_op->req = (osd_any_op_t){
        .rw = {
            .header = {
                .magic = SECONDARY_OSD_OP_MAGIC,
                .id = 1,
                .opcode = OSD_OP_SCRUB,
            },
            // inode 与已去角色位的字节偏移共同定位要比较的逻辑对象。
            .inode = oid.inode,
            .offset = oid.stripe,
            // 这里只传定位信息，实际整条带长度由主端按池布局补齐。
            .len = 0,
        },
    };
    if (log_level > 2)
    {
        printf("Submitting scrub for %jx:%jx\n", oid.inode, oid.stripe);
    }
    // 主端结束巡检后在此释放请求，并决定何时允许补发下一笔。
    osd_op->callback = [this](osd_op_t *osd_op)
    {
        // 在销毁请求前还原占位键，延时回调只需保留这个值。
        object_id oid = { .inode = osd_op->req.rw.inode, .stripe = osd_op->req.rw.offset };
        // 对象不存在和已记录删除不计入这里的巡检失败日志。
        if (osd_op->reply.hdr.retval < 0 && osd_op->reply.hdr.retval != -ENOENT &&
            osd_op->reply.hdr.retval != -ENODATA)
        {
            // Scrub error
            printf(
                "Scrub failed with object %jx:%jx (PG %u/%u): error %jd\n",
                oid.inode, oid.stripe, INODE_POOL(oid.inode),
                map_to_pg(oid),
                osd_op->reply.hdr.retval
            );
        }
        else if (log_level > 2)
        {
            printf("Scrubbed %jx:%jx\n", oid.inode, oid.stripe);
        }
        // 成功和失败都释放本次请求，后面只按键归还并发名额。
        delete osd_op;
        // 配置了间隔时，已完成对象仍占一个名额直到等待结束。
        if (scrub_sleep_ms)
        {
            // 安排一次性毫秒定时器，避免阻塞其他对象的完成回调。
            this->tfd->set_timer(scrub_sleep_ms, false, [this, oid](int timer_id)
            {
                // 等待结束再移除键，允许同一对象重新入选。
                scrub_ops.erase(oid);
                // 名额已归还，立即尝试补满巡检队列。
                continue_scrub();
            });
        }
        else
        {
            // 未启用限速时立即清掉本对象的占位。
            scrub_ops.erase(oid);
            // 在完成回调中接着选对象，无需等待下一次全局定时器。
            continue_scrub();
        }
    };
    // 分派前先占位，确保即使请求同步结束，回调也能找到对应的键。
    scrub_ops[oid] = osd_op;
    // 进入与外部 SCRUB 相同的主端请求状态机。
    exec_op(osd_op);
}

// Triggers scrub requests
// Scrub reads data from all replicas and compares it
// To scrub first we need to read objects listings
// 用空闲对象名额推进巡检，返回值供 handle_peers 决定是否保留调度标志。
bool osd_t::continue_scrub()
{
    // 在途列举优先等待其回调，禁用后的清理也要等它交回结果。
    if (scrub_list_op)
    {
        return true;
    }
    // 禁用后停止新派发并撤销调度状态，已经发出的对象请求自行收尾。
    if (no_scrub)
    {
        // Return false = no more scrub work to do
        // 丢弃还没消费完的页与 PG 起点，恢复时重新选择分区。
        clear_scrub_list();
        scrub_last_pg = {};
        // 清空全局最近期限，重新启用时可再次接受原定时间。
        scrub_nearest_ts = 0;
        // 非负编号表示还挂着可撤销的全局巡检定时器。
        if (scrub_timer_id >= 0)
        {
            // 撤销将来的唤醒，并用负值标明没有定时器待触发。
            tfd->clear_timer(scrub_timer_id);
            scrub_timer_id = -1;
        }
        // 遍历本机 PG，撤掉此前已经对外报告的巡检中状态。
        for (auto pg_it = pgs.begin(); pg_it != pgs.end(); pg_it++)
        {
            // 只上报实际带有巡检位的 PG，保留它们原来的巡检期限。
            if (pg_it->second.state & PG_SCRUBBING)
            {
                // 单独清巡检位，不改变活动、降级等其他状态。
                pg_it->second.state = pg_it->second.state & ~PG_SCRUBBING;
                // 将停止巡检的变化交给 PG 上报路径。
                report_pg_state(pg_it->second);
            }
        }
        // 通知事件循环本次不再需要继续派发。
        return false;
    }
    // 按对象数填充并发窗口，处于限速等待的键也计入深度。
    while (scrub_ops.size() < scrub_queue_depth)
    {
        object_id oid;
        // 挑选器会推进页内游标，必要时自行发起异步列举。
        int r = pick_next_scrub(oid);
        // 只有返回 2 才写入了有效对象键。
        if (r == 2)
            // 提交一笔对象巡检后重新检查剩余名额。
            submit_scrub_op(oid);
        else
            // 等待列表时返回真，无到期任务时返回假。
            return r;
    }
    // 窗口已满，等完成回调或限速定时器归还名额。
    return true;
}

// 为尚未安排自动巡检的活动 PG 计算下一次期限，并按需上报。
void osd_t::plan_scrub(pg_t & pg, bool report_state)
{
    // 已有期限时保留原计划，关闭自动巡检也不会在这里生成新期限。
    if ((pg.state & PG_ACTIVE) && !pg.next_scrub && auto_scrub)
    {
        timespec tv_now;
        // 用当前实时时钟生成可写入 PG 历史的绝对秒数。
        clock_gettime(CLOCK_REALTIME, &tv_now);
        // 从该 PG 所属池读取单独设置的巡检周期。
        auto & pool_cfg = st_cli->pool_config.at(pg.pool_id);
        // 池级周期非零时优先使用，否则沿用全局周期，单位为秒。
        auto interval = pool_cfg.scrub_interval ? pool_cfg.scrub_interval : global_scrub_interval;
        // 只有计算出的期限变化时才修改历史并请求上报。
        if (pg.next_scrub != tv_now.tv_sec + interval)
        {
            // 同步更新配置缓存和运行中的 PG，避免两处看到不同期限。
            pool_cfg.pg_config[pg.pg_num].next_scrub = pg.next_scrub = tv_now.tv_sec + interval;
            // 标出待提交的历史变化，让期限随 PG 状态发布。
            pg.history_changed = true;
            // 从 report_pg_state 进入时传入假，由外层完成这次上报。
            if (report_state)
                report_pg_state(pg);
        }
        // 将新期限与其他 PG 共用的最近唤醒时间比较。
        schedule_scrub(pg);
    }
}

// 维护全 OSD 共用的最早巡检期限，到期时唤醒对等协商循环。
void osd_t::schedule_scrub(pg_t & pg)
{
    // 禁用、无期限或已有更早及相同期限时，不替换全局调度。
    if (!no_scrub && pg.next_scrub && (!scrub_nearest_ts || scrub_nearest_ts > pg.next_scrub))
    {
        // 保存新的最早绝对时间，供后续 PG 比较。
        scrub_nearest_ts = pg.next_scrub;
        timespec tv_now;
        // 重新读当前时间，区分已经到期和仍需等待的任务。
        clock_gettime(CLOCK_REALTIME, &tv_now);
        // 更早的计划接管唤醒职责，原定时器不能再触发一次。
        if (scrub_timer_id >= 0)
        {
            // 取消旧计时并清除编号，随后按新期限决定是否重建。
            tfd->clear_timer(scrub_timer_id);
            scrub_timer_id = -1;
        }
        // 期限已经到达时直接通知事件循环，无需设置零延时定时器。
        if (tv_now.tv_sec >= scrub_nearest_ts)
        {
            // 当前期限已消费，允许后续扫描安排新的最近期限。
            scrub_nearest_ts = 0;
            // 增加巡检任务位，保留协商、刷新和恢复等其他任务。
            peering_state = peering_state | OSD_SCRUBBING;
            // 唤醒主循环，由 handle_peers 统一推进巡检。
            ringloop->wakeup();
        }
        else
        {
            // 把剩余整秒换算成毫秒，注册一次性唤醒。
            scrub_timer_id = tfd->set_timer((scrub_nearest_ts-tv_now.tv_sec)*1000, false, [this](int timer_id)
            {
                // 先清掉已触发的定时器编号和期限，便于重新调度。
                scrub_timer_id = -1;
                scrub_nearest_ts = 0;
                // 到时只置任务位，实际选择 PG 时还会复查其活动状态。
                peering_state = peering_state | OSD_SCRUBBING;
                // 让休眠中的事件循环及时处理该任务位。
                ringloop->wakeup();
            });
        }
    }
}

// 展开该对象所有可检查的位置，分别读取整块数据和位图。
void osd_t::submit_scrub_subops(osd_op_t *cur_op)
{
    // 主请求上下文跨越所有分片回调，保存目标版本和汇总计数。
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 清理上阶段留下的子请求数组，再按实际位置数重新分配。
    free_op_subops(op_data);
    // prepare_primary_rw 为巡检留空分片列表，由这里按实际布局展开。
    assert(!op_data->stripe_count);
    // 逻辑条带字节数只计数据块，校验块另按位置读取。
    cur_op->req.rw.len = bs_block_size * op_data->pg->pg_data_size;
    // Determine version
    // 查找并发写入期间为该对象保留的可读版本。
    auto vo_it = op_data->pg->ver_override.find(op_data->oid);
    // 有版本覆盖时各位置共用该版本，否则请求各自最新版本。
    op_data->target_ver = vo_it != op_data->pg->ver_override.end() ? vo_it->second : UINT64_MAX;
    // Find object state and pin it: the entry may be unregistered and freed
    // while the scrub legs are in flight
    // 暂存原先持有的状态，以便只在状态切换时调整引用计数。
    pg_osd_set_state_t *old_state = op_data->object_state;
    // 同时取得读目标和异常状态，后者还记录同一角色的其他位置。
    op_data->prev_set = get_object_osd_set(*op_data->pg, op_data->oid, &op_data->object_state);
    // 状态指针未变时沿用原引用，避免同一请求重复计数。
    if (op_data->object_state != old_state)
    {
        // 有旧状态才需归还之前持有的引用。
        if (old_state)
            // 旧状态若已无对象且无人引用，可从 PG 状态字典释放。
            deref_object_state(*op_data->pg, &old_state, true);
        // 普通对象没有独立异常状态，只有非空状态需要跨回调保留。
        if (op_data->object_state)
            // 即使并发操作撤销对象映射，读回调仍可安全比较状态指针。
            op_data->object_state->ref_count++;
    }
    // 无单独状态记录时，按 PG 当前成员布局检查所有有效位置。
    if (!op_data->object_state)
    {
        // 先统计实际有 OSD 的位置数，按这个数紧凑分配读取描述符。
        op_data->stripe_count = 0;
        // 扫描全部角色槽，空槽不对应可提交的读请求。
        for (int i = 0; i < op_data->pg->pg_size; i++)
        {
            // OSD 编号零表示该位置没有成员，不计入待完成数。
            if (op_data->prev_set[i] != 0)
                op_data->stripe_count++;
        }
        // 清零使每个位置默认从块首读取，错误和缺失标志初始为假。
        op_data->stripes = (osd_rmw_stripe_t*)calloc_or_die(op_data->stripe_count, sizeof(osd_rmw_stripe_t));
        // i 保留原角色编号，stripe 仅在填入有效位置后递增。
        for (int i = 0, stripe = 0; i < op_data->pg->pg_size; i++)
        {
            // 与计数阶段使用同一条件，跳过没有成员的槽位。
            if (op_data->prev_set[i] != 0)
            {
                // 保存实际 OSD，后续按它选择本地块存储或远端连接。
                op_data->stripes[stripe].osd_num = op_data->prev_set[i];
                // 复制池各副本都用角色零，纠删码池保留布局中的原角色。
                op_data->stripes[stripe].role = (op_data->pg->scheme == POOL_SCHEME_REPLICATED ? 0 : i);
                // 读区间为从零到块大小的半开字节区间。
                op_data->stripes[stripe].read_end = bs_block_size;
                stripe++;
            }
        }
    }
    else
    {
        // 异常对象按实际位置集合计数，同一角色可能保存在多个 OSD。
        op_data->stripe_count = 0;
        // 遍历完整位置集合，不能只检查普通读取会选中的目标。
        for (auto & chunk: op_data->object_state->osd_set)
        {
            // Read all chunks except outdated
            // 排除过期版本和空位置，已有损坏或不一致标记的位置仍参与复查。
            if (!(chunk.loc_bad & LOC_OUTDATED) && chunk.osd_num != 0)
                op_data->stripe_count++;
        }
        // 每个入选位置独占一份描述符，以便分别记录读取结果。
        op_data->stripes = (osd_rmw_stripe_t*)calloc_or_die(op_data->stripe_count, sizeof(osd_rmw_stripe_t));
        int i = 0;
        // 再按相同顺序填充位置数组，后续使用数组下标关联数据与位图。
        for (auto & chunk: op_data->object_state->osd_set)
        {
            // 只为计数时入选的非过期位置构造完整块读取。
            if (!(chunk.loc_bad & LOC_OUTDATED) && chunk.osd_num != 0)
            {
                // 使用状态表记录的 OSD 与角色，不能由紧凑数组下标推断角色。
                op_data->stripes[i].osd_num = chunk.osd_num;
                op_data->stripes[i].role = chunk.role;
                // 每个副本或分片读取一个完整的块存储数据块。
                op_data->stripes[i].read_end = bs_block_size;
                i++;
            }
        }
    }
    // 巡检自行管理逐位置位图，主请求此时应尚未绑定其他位图。
    assert(!cur_op->bitmap_buf);
    // 为所有位置分配连续的零初始化位图空间，大小按字节计算。
    cur_op->bitmap_buf = (uint8_t*)calloc_or_die(1, clean_entry_bitmap_size * op_data->stripe_count);
    // 按位置下标切分位图，各异步读只写自己的区段。
    for (int i = 0; i < op_data->stripe_count; i++)
    {
        // 位图步长是单个块的位图字节数，与数据块大小不同。
        op_data->stripes[i].bmp_buf = (uint8_t*)cur_op->bitmap_buf + clean_entry_bitmap_size * i;
    }
    // 按各位置的读区间分配数据缓冲区，由主请求持有整块内存。
    cur_op->buf = alloc_read_buffer(op_data->stripes, op_data->stripe_count, 0);
    // 允许读到不存在的副本，由结果检查统一决定移除或追查旧版本。
    op_data->flags |= OP_DATA_ENOENT_OK;
    // 首个有效回复到来前尚无可供后续子读比较的事实版本。
    op_data->fact_ver = 0;
    // 清空本轮成功数、失败数和汇总错误码。
    op_data->done = op_data->errors = op_data->errcode = 0;
    // 先登记整个批次的完成门槛，再逐个提交，避免提前进入比较阶段。
    op_data->n_subops = op_data->stripe_count;
    // 每个实际位置对应一个子请求，数组在后续阶段或 finish_op 中释放。
    op_data->subops = new osd_op_t[op_data->stripe_count];
    // 状态 1 等待数据读，最后一个子请求完成后推进到状态 2。
    op_data->st = 1;
    // 将同一目标版本的读取分发给每个选中的位置。
    for (int i = 0; i < op_data->stripe_count; i++)
    {
        // false 选择读操作，末尾的 true 让回调能把错误写回对应分片。
        submit_primary_subop(cur_op, &op_data->subops[i], &op_data->stripes[i],
            false, op_data->oid.inode, op_data->target_ver, true);
    }
}

// The idea is that scrub should not only find out if the object
// is corrupted, but it should also verify availability of all copies
// 结合各位置的存在性、读错误和内容差异，决定如何更新对象状态。
void osd_t::scrub_check_results(osd_op_t *cur_op)
{
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 只有无法判定一致内容时才需要给位置附加不一致标记。
    bool inconsistent = false;
    // 第一轮统计没有明确报告不存在的位置，读错也计在其中。
    int total = 0;
    // 扫描实际提交的每个位置，判断本轮所查版本是否已全部消失。
    for (int role = 0; role < op_data->stripe_count; role++)
    {
        // 仅凭读错误不能断定副本已被删除。
        if (!op_data->stripes[role].not_exists)
            total++;
    }
    // 所有已查位置都不存在时，先确认状态仍有效，再寻找遗漏的旧版本。
    if (!total)
    {
        pg_osd_set_state_t *object_state = NULL;
        // 重新查询当前对象映射，与发起读时保留的状态比较。
        get_object_osd_set(*op_data->pg, op_data->oid, &object_state);
        // 并发操作已替换状态时放弃这批删除判断，以免撤掉新映射。
        if (object_state != op_data->object_state)
        {
            // Object state changed in between by a parallel I/O operation
            return;
        }
        // 统计第一轮刻意跳过的过期位置，决定是否需要第二次查询。
        int left = 0;
        // 只有单独记录了异常布局的对象才有过期位置可查。
        if (object_state)
        {
            // 遍历保留的实际位置集合，按位置而非角色计数。
            for (auto & chunk: object_state->osd_set)
            {
                // 过期标记只说明它落后于原目标，尚不能证明数据已消失。
                if (chunk.loc_bad & LOC_OUTDATED)
                    left++;
            }
        }
        // 仍有旧位置时暂缓移除对象，先收集其当前版本。
        if (left > 0)
        {
            // All parts of the target version are deleted manually, but older ones are left:
            // continue_primary_scrub() learns their versions and recalculates the object state
            // 为每个旧位置留出查询结果，版本初值零表示尚无有效版本。
            op_data->scrub_parts = (obj_ver_osd_t*)calloc_or_die(left, sizeof(obj_ver_osd_t));
            // 重新从零记录实际填入的候选项数，供第二阶段遍历。
            op_data->scrub_part_count = 0;
            // 从原状态复制查询键，之后即可释放第一轮的读取描述符。
            for (auto & chunk: object_state->osd_set)
            {
                // 当前版本的位置已确认不存在，第二轮只查被跳过的旧位置。
                if (chunk.loc_bad & LOC_OUTDATED)
                {
                    // 每项同时保存 OSD 和物理对象键，区分不同成员上的同一角色。
                    op_data->scrub_parts[op_data->scrub_part_count++] = (obj_ver_osd_t){
                        .osd_num = chunk.osd_num,
                        .oid = {
                            .inode = op_data->oid.inode,
                            // 复制池直接用条带起点，纠删码池在低位补回分片角色。
                            .stripe = op_data->oid.stripe | (op_data->pg->scheme == POOL_SCHEME_REPLICATED ? 0 : chunk.role),
                        },
                    };
                }
            }
            // 保留候选数组交给主状态机查版本，本阶段不改位置集合。
            return;
        }
        // Object is deleted manually from all OSDs, forget it
        printf(
            "[PG %u/%u] Scrub detected a deleted object %jx:%jx\n",
            INODE_POOL(op_data->oid.inode), op_data->pg_num,
            op_data->oid.inode, op_data->oid.stripe
        );
        // 没有旧位置需要追查，撤销该对象的异常映射并按需上报 PG 变化。
        remove_object_from_state(op_data->oid, &op_data->object_state, *op_data->pg, true);
        // 归还巡检持有的状态引用，无对象且无引用的共享记录可被释放。
        deref_object_state(*op_data->pg, &op_data->object_state, true);
        // 清空上下文中的状态指针，收尾时无需再次释放。
        op_data->object_state = NULL;
        return;
    }
    // 复制池各位置保存同样内容，可以直接按数据和位图分组计票。
    if (op_data->pg->scheme == POOL_SCHEME_REPLICATED)
    {
        // Check that all chunks have returned the same data
        // 这里重新计数，仅把成功读到完整内容的副本计入投票总数。
        int total = 0;
        // 每项记录所属内容组的代表下标，负一表示这个位置不能投票。
        int eq_to[op_data->stripe_count];
        // 逐份副本与前面已建立的内容组比较。
        for (int role = 0; role < op_data->stripe_count; role++)
        {
            // 默认排除该位置，只有通过读取条件后才给它分组。
            eq_to[role] = -1;
            // 未发起数据读、读取失败或明确不存在的位置都不参与内容比较。
            if (op_data->stripes[role].read_end != 0 &&
                !op_data->stripes[role].read_error &&
                !op_data->stripes[role].not_exists)
            {
                // 有效副本贡献一票，暂时把它视作一个新组的代表。
                total++;
                eq_to[role] = role;
                // 只查已经处理过的副本，找到第一个相同组即可结束。
                for (int other = 0; other < role; other++)
                {
                    // Only compare with unique chunks (eq_to[other] == other)
                    // 仅与各组代表比较，整块数据和位图逐字节相同才算同一组。
                    if (eq_to[other] == other &&
                        memcmp(op_data->stripes[role].read_buf, op_data->stripes[other].read_buf, bs_block_size) == 0 &&
                        memcmp(op_data->stripes[role].bmp_buf, op_data->stripes[other].bmp_buf, clean_entry_bitmap_size) == 0)
                    {
                        // 改指向已有代表，后续投票统一累加到该代表下标。
                        eq_to[role] = eq_to[other];
                        break;
                    }
                }
            }
        }
        // 票数数组按代表下标索引，非代表位置的票数保持为零。
        int votes[op_data->stripe_count];
        // 先为所有可能的代表清零，再统计各组的副本数量。
        for (int role = 0; role < op_data->stripe_count; role++)
            votes[role] = 0;
        // 逐个有效副本给所属内容组投一票。
        for (int role = 0; role < op_data->stripe_count; role++)
        {
            // 排除读取失败和不存在的位置，避免使用负下标。
            if (eq_to[role] != -1)
                votes[eq_to[role]]++;
        }
        // 尚无得票组时保留负一，以区分没有可比较副本的情况。
        int best = -1;
        // 遍历各组寻找最高票，这里没有要求票数超过有效副本的一半。
        for (int role = 0; role < op_data->stripe_count; role++)
        {
            // 只有严格更高的票数才替换候选，并列情况留到下一轮判定。
            if (votes[role] > (best >= 0 ? votes[best] : 0))
                best = role;
        }
        // 最高票少于全部有效票才有内容分歧，零票或全体相同无需择优。
        if (best >= 0 && votes[best] < total)
        {
            // 记录是否无法选出唯一可信组，稍后决定是否标记不一致。
            bool unknown = false;
            // 同时检查最高票并列和各副本所属组是否落后。
            for (int role = 0; role < op_data->stripe_count; role++)
            {
                // 另一个代表也拿到最高票，单凭票数无法确定正确内容。
                if (role != best && votes[role] == votes[best])
                {
                    unknown = true;
                }
                // 只对确实参加投票且所属组票数较低的副本应用择优策略。
                if (eq_to[role] != -1 && votes[eq_to[role]] > 0 && votes[eq_to[role]] < votes[best])
                {
                    printf(
                        "[PG %u/%u] Object %jx:%jx v%ju copy on OSD %ju doesn't match %d other copies%s\n",
                        INODE_POOL(op_data->oid.inode), op_data->pg_num,
                        op_data->oid.inode, op_data->oid.stripe, op_data->fact_ver,
                        op_data->stripes[role].osd_num, votes[best],
                        scrub_find_best ? ", marking it as corrupted" : ""
                    );
                    // 允许择优时低票组按损坏处理，即使最高票还存在并列。
                    if (scrub_find_best)
                    {
                        // 复用读错标志，后面的状态更新会给该位置写入损坏标记。
                        op_data->stripes[role].read_error = true;
                    }
                }
            }
            // 禁止自动择优时，即使有唯一最高票也保留争议。
            if (!scrub_find_best)
            {
                unknown = true;
            }
            // 无法选定可信内容时转为对象不一致，留给后续处置。
            if (unknown)
            {
                // It's unknown which replica is good. There are multiple versions with no majority
                // Mark all good replicas as ambiguous
                // 放弃候选代表并要求给仍存在的匹配位置标记不一致。
                best = -1;
                inconsistent = true;
                printf(
                    "[PG %u/%u] Object %jx:%jx v%ju is inconsistent: copies don't match. Use vitastor-cli fix to fix it\n",
                    INODE_POOL(op_data->oid.inode), op_data->pg_num,
                    op_data->oid.inode, op_data->oid.stripe, op_data->fact_ver
                );
            }
        }
    }
    else
    {
        // 非复制布局只接受 EC 或 XOR，分片内容本来就可能不同。
        assert(op_data->pg->scheme == POOL_SCHEME_EC || op_data->pg->scheme == POOL_SCHEME_XOR);
        // 按编码关系寻找可保留的分片下标，传入块和位图字节数及组合搜索上限。
        auto good_subset = ec_find_good(
            op_data->stripes, op_data->stripe_count,
            op_data->pg->pg_size, op_data->pg->pg_data_size, op_data->pg->scheme == POOL_SCHEME_XOR,
            bs_block_size, clean_entry_bitmap_size, scrub_ec_max_bruteforce, scrub_find_best
        );
        // 没有得到可保留的子集时，无法据此指定哪个分片正确。
        if (!good_subset.size())
        {
            // 将无法判定的一致性问题交给统一的位置状态更新。
            inconsistent = true;
            printf(
                "[PG %u/%u] Object %jx:%jx v%ju is inconsistent: parity chunks don't match data. Use vitastor-cli fix to fix it\n",
                INODE_POOL(op_data->oid.inode), op_data->pg_num,
                op_data->oid.inode, op_data->oid.stripe, op_data->fact_ver
            );
        }
        else
        {
            // 先把所有未明确删除的位置列为待排除项，再按返回下标逐个恢复。
            for (int i = 0; i < op_data->stripe_count; i++)
            {
                // 明确不存在的位置稍后直接移除，不参与内容失配判定。
                if (!op_data->stripes[i].not_exists)
                {
                    // use "missing" flag to distinguish actual read errors and inconsistent chunks
                    // 暂借 missing 标示尚未被选中，与底层返回的读错分开记录。
                    op_data->stripes[i].missing = true;
                }
            }
            // 返回值是读取数组下标，同一编码角色可以对应多个位置。
            for (int i: good_subset)
            {
                // 清除已入选位置的临时排除标记。
                op_data->stripes[i].missing = false;
            }
            // 再扫一遍找出未被保留的位置，供后续统一标损坏。
            for (int i = 0; i < op_data->stripe_count; i++)
            {
                // 仍带临时标记说明该位置不在返回的可用子集中。
                if (op_data->stripes[i].missing)
                {
                    // 把校验失配归入位置错误，沿用读错的状态更新路径。
                    op_data->stripes[i].read_error = true;
                    printf(
                        "[PG %u/%u] Object %jx:%jx v%ju chunk %d on OSD %ju doesn't match other chunks%s\n",
                        INODE_POOL(op_data->oid.inode), op_data->pg_num,
                        op_data->oid.inode, op_data->oid.stripe, op_data->fact_ver,
                        op_data->stripes[i].role, op_data->stripes[i].osd_num,
                        scrub_find_best ? ", marking it as corrupted" : ""
                    );
                }
            }
        }
    }
    // 内容无法裁决时必需更新状态，即便每次底层读取都成功。
    bool mark = inconsistent;
    // 若内容没有争议，再找第一处读错或缺失作为状态更新依据。
    for (int role = 0; !mark && role < op_data->stripe_count; role++)
    {
        // 读错需要标损坏，明确不存在则需要移除对应位置。
        if (op_data->stripes[role].read_error || op_data->stripes[role].not_exists)
            mark = true;
    }
    // 本轮没有任何异常就直接结束，也不会单独为清旧标记重建状态。
    if (!mark)
    {
        return;
    }
    // We hold the state pinned, so the swap transfers the pin to the new state
    // mark_object 复查状态指针，若并发操作已替换映射就跳过下面的旧结果。
    op_data->object_state = mark_object(*op_data->pg, op_data->oid, op_data->object_state, true, [op_data, inconsistent](pg_osd_set_t & new_set)
    {
        // Mark object chunk(s) as corrupted and/or missing and/or inconsistent
        // 仅当位置集合确实发生变化时，外层才重新计算对象和 PG 状态。
        int changes = 0;
        // 按首轮读取位置逐一修订副本集合，过期位置未参与这次读。
        for (int i = 0; i < op_data->stripe_count; i++)
        {
            // Find the same stripe in new_set
            // 前一次删除可能移动元素，每个读取结果都从头定位对应位置。
            int set_pos = 0;
            // 同时匹配 OSD 和角色，避免误改同角色的另一份副本。
            while (set_pos < new_set.size() && (op_data->stripes[i].osd_num != new_set[set_pos].osd_num ||
                op_data->stripes[i].role != new_set[set_pos].role))
            {
                set_pos++;
            }
            // 新集合里找不到该位置时跳过，不能按旧下标修改其他副本。
            if (set_pos >= new_set.size())
            {
                continue;
            }
            // 明确不存在优先于损坏判断，直接撤掉该位置的记录。
            if (op_data->stripes[i].not_exists)
            {
                changes++;
                // 只删除这一项，随即跳过后续标志处理，避免引用已移动的元素。
                new_set.erase(new_set.begin()+set_pos, new_set.begin()+set_pos+1);
                continue;
            }
            // 对仍存在的位置分别更新损坏位和一致性位。
            auto & chunk = new_set[set_pos];
            // 底层读错或比较后被排除的副本均走损坏分支。
            if (op_data->stripes[i].read_error)
            {
                // 已有损坏位时不重复计入变化。
                if (!(chunk.loc_bad & LOC_CORRUPTED))
                {
                    changes++;
                    // 这里整体赋为损坏，是否还带不一致位由下方重新判断。
                    chunk.loc_bad = LOC_CORRUPTED;
                }
            }
            // 实际读过、未报错且未被校验排除的位置，才可撤销原损坏位。
            else if (op_data->stripes[i].read_end > 0 && !op_data->stripes[i].missing &&
                (chunk.loc_bad & LOC_CORRUPTED))
            {
                changes++;
                // 仅清除损坏标记，保留其他位置属性。
                chunk.loc_bad &= ~LOC_CORRUPTED;
            }
            // 对象内容仍有争议时，给每个匹配且存在的位置补不一致位。
            if (inconsistent && !(chunk.loc_bad & LOC_INCONSISTENT))
            {
                changes++;
                // 追加不一致位，允许它与损坏位同时存在。
                chunk.loc_bad |= LOC_INCONSISTENT;
            }
            // 本轮已有明确判断时，移除匹配位置遗留的不一致位。
            else if (!inconsistent && (chunk.loc_bad & LOC_INCONSISTENT))
            {
                changes++;
                // 清除争议标记不会把仍损坏的副本恢复为正常。
                chunk.loc_bad &= ~LOC_INCONSISTENT;
            }
        }
        // 返回实际变化次数，零让 mark_object 保留原有共享状态。
        return changes;
    });
}

// Ask OSDs for versions of the parts left in scrub_parts. Returns false if all of them are local
// 查询残留旧位置的最新版本，返回真表示由远端子请求完成路径继续推进。
bool osd_t::submit_scrub_version_subops(osd_op_t *cur_op)
{
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 只为远端位置建立异步完成计数，本地查询在当前调用内完成。
    int remote = 0;
    // 逐一检查首轮留下的过期位置，并统计需要网络查询的数量。
    for (int i = 0; i < op_data->scrub_part_count; i++)
    {
        obj_ver_osd_t & part = op_data->scrub_parts[i];
        // 本机位置可以直接从块存储获取版本。
        if (part.osd_num == this->osd_num)
            // 请求最新版本且不取位图内容，版本直接写入候选项。
            bs->read_bitmap(part.oid, UINT64_MAX, NULL, &part.version);
        else
            // 每个远端物理位置占用一笔独立的版本查询。
            remote++;
    }
    // 首轮数据读已全部结束，可以释放它的子请求数组。
    free_op_subops(op_data);
    // 版本查询单独汇总完成和错误，不能沿用首轮允许的读取错误。
    op_data->done = op_data->errors = op_data->errcode = 0;
    // 只有远端请求会回到统一子操作完成函数。
    op_data->n_subops = remote;
    // 状态 3 等待版本回复，收齐后由完成处理推进到状态 4。
    op_data->st = 3;
    // 全部查询都在本机完成时不会再有回调，由调用者直接重算。
    if (!remote)
    {
        return false;
    }
    // 仅为需要发送的远端查询分配子请求。
    op_data->subops = new osd_op_t[remote];
    // The last subop may complete the operation, so op_data is not touched after it's submitted
    // 遍历候选位置，以已提交的远端请求数终止，最后一次提交后不再访问上下文。
    for (int i = 0, subop_idx = 0; subop_idx < remote; i++)
    {
        // 回调持有该候选项指针，所有版本查询收齐前数组必须保持有效。
        obj_ver_osd_t *part = &op_data->scrub_parts[i];
        // 跳过第一遍已完成的本地查询，不占远端数组下标。
        if (part->osd_num == this->osd_num)
            continue;
        // 先取得并推进远端子请求槽位，再提交可能立即完成的操作。
        osd_op_t *subop = &op_data->subops[subop_idx++];
        subop->op_type = OSD_OP_OUT;
        // 请求体只携带一个物理对象键及其查询版本。
        subop->buf = malloc_or_die(sizeof(obj_ver_id));
        // UINT64_MAX 要求对端报告该旧位置目前能查到的最新版本。
        *(obj_ver_id*)subop->buf = (obj_ver_id){ .oid = part->oid, .version = UINT64_MAX };
        // 借用位图读取协议查询版本，不再传输整块数据。
        subop->req = (osd_any_op_t){
            .sec_read_bmp = {
                .header = {
                    .magic = SECONDARY_OSD_OP_MAGIC,
                    .opcode = OSD_OP_SEC_READ_BMP,
                },
                // len 表示请求体字节数，接收端据此还原查询项数。
                .len = sizeof(obj_ver_id),
            }
        };
        // 先把版本写回对应候选项，再通知主请求当前查询已经结束。
        subop->callback = [this, cur_op, part](osd_op_t *subop)
        {
            // 单项完整回复由八字节版本和一个块的位图组成。
            if (subop->reply.hdr.retval == 8 + clean_entry_bitmap_size)
                // 只复制回复开头的版本，后续重算不使用位图内容。
                memcpy(&part->version, subop->buf, 8);
            // 统一检查返回长度并累计成功或失败，最后一笔可直接完成主请求。
            handle_primary_subop(subop, cur_op);
        };
        // 按旧位置记录的 OSD 投递查询，保持角色与版本的对应关系。
        submit_to_osd(subop, part->osd_num);
    }
    // 已移交给子请求完成路径，调用者不得再次同步执行重算。
    return true;
}

// Recalculate the object state from the parts left: the newest version becomes the target,
// like in peering, older ones stay outdated, and parts which are gone are removed
// 在原目标位置全部消失后，用残留位置的版本重新确定对象布局。
void osd_t::scrub_recalc_state(osd_op_t *cur_op)
{
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 以零表示尚未找到仍然存在的版本。
    uint64_t target_ver = 0;
    // 汇总本地和远端旧位置的查询结果，选择数值最大的版本。
    for (int i = 0; i < op_data->scrub_part_count; i++)
    {
        // 只用更高版本替换候选，相同版本的位置稍后一起恢复资格。
        if (op_data->scrub_parts[i].version > target_ver)
            target_ver = op_data->scrub_parts[i].version;
    }
    // 所有旧位置都没有非零版本时，按对象已消失处理。
    if (!target_ver)
    {
        printf(
            "[PG %u/%u] Scrub detected a deleted object %jx:%jx\n",
            INODE_POOL(op_data->oid.inode), op_data->pg_num, op_data->oid.inode, op_data->oid.stripe
        );
        pg_osd_set_state_t *object_state = NULL;
        // 第二轮查询期间也可能发生并发写入，移除映射前重新取当前状态。
        get_object_osd_set(*op_data->pg, op_data->oid, &object_state);
        // 仅在仍是原状态时删除记录，状态已换则保留新结果。
        if (object_state == op_data->object_state)
        {
            // 从异常对象表撤销该键，并在 PG 状态变化时上报。
            remove_object_from_state(op_data->oid, &op_data->object_state, *op_data->pg, true);
            // false 只检查能否回收状态，巡检持有的引用留给 finish_op 归还。
            deref_object_state(*op_data->pg, &op_data->object_state, false);
        }
        // 没有新目标版本，无需再执行位置筛选。
        return;
    }
    printf(
        "[PG %u/%u] Scrub detected deleted parts of object %jx:%jx, recalculating its state from version %ju\n",
        INODE_POOL(op_data->oid.inode), op_data->pg_num, op_data->oid.inode, op_data->oid.stripe, target_ver
    );
    // We hold the state pinned, so the swap transfers the pin to the new state
    // 通过 mark_object 复查并发变化，再把新集合重新归入相应的 PG 状态表。
    op_data->object_state = mark_object(*op_data->pg, op_data->oid, op_data->object_state, true, [op_data, target_ver](pg_osd_set_t & new_set)
    {
        // 统计移除位置和撤销过期标记的次数，供外层判断是否需要换状态。
        int changes = 0;
        // 从后向前遍历，删除当前位置不会改变尚未检查的下标。
        for (int i = new_set.size()-1; i >= 0; i--)
        {
            // 默认视为没有版本，原目标位置已在第一轮确认不存在。
            uint64_t version = 0;
            // 只有原本过期的位置才可能在第二轮查到残留版本。
            if (new_set[i].loc_bad & LOC_OUTDATED)
            {
                // 在查询数组中寻找当前物理位置对应的版本结果。
                for (int j = 0; j < op_data->scrub_part_count; j++)
                {
                    // 同时核对 OSD 和条带低位中的角色，复制池统一按角色零匹配。
                    if (op_data->scrub_parts[j].osd_num == new_set[i].osd_num &&
                        (op_data->scrub_parts[j].oid.stripe & STRIPE_MASK) == (op_data->pg->scheme == POOL_SCHEME_REPLICATED ? 0 : new_set[i].role))
                    {
                        // 找到位置后采用它自己的版本，无需再遍历其他候选。
                        version = op_data->scrub_parts[j].version;
                        break;
                    }
                }
            }
            // 原目标已消失，旧位置若也无有效版本就从集合中一并移除。
            if (!version)
            {
                // Target version parts are checked by scrub as deleted, other parts are gone
                // 删除这一处物理位置，后续按剩余位置重新判断可用性。
                new_set.erase(new_set.begin()+i, new_set.begin()+i+1);
                changes++;
            }
            // 仅最高版本的位置重新成为当前候选，更低的非零版本仍保持过期。
            else if (version == target_ver)
            {
                // 只撤销过期位，保留该位置原有的其他异常信息。
                new_set[i].loc_bad &= ~LOC_OUTDATED;
                changes++;
            }
        }
        // 交回变更次数，由 mark_object 决定是否重建共享状态和转移引用。
        return changes;
    });
}

// 推进单对象巡检的两轮异步读取，先比较数据，必要时再查询残留版本。
void osd_t::continue_primary_scrub(osd_op_t *cur_op)
{
    // 首次进入才校验映射、范围和权限并持有 PG，准备失败时已经完成应答。
    if (!cur_op->op_data && !prepare_primary_rw(cur_op))
        return;
    // 状态 1 仍在等待数据子读，不能重复发起整批请求。
    if (cur_op->op_data->st == 1)
        goto resume_1;
    // 状态 2 表示首轮成功数与失败数之和已达到提交数。
    else if (cur_op->op_data->st == 2)
        goto resume_2;
    // 状态 3 仍在等待旧位置的版本回复，与首轮共用等待出口。
    else if (cur_op->op_data->st == 3)
        goto resume_1;
    // 状态 4 已收齐版本查询，跳过首轮比较和清理。
    else if (cur_op->op_data->st == 4)
        goto resume_4;
    // 初始状态展开所有待查位置，提交后立即把控制权交给完成回调。
    submit_scrub_subops(cur_op);
resume_1:
    return;
resume_2:
    // 有失败且汇总错误不是读错或校验错时，保留错误码并跳过内容判断。
    if (cur_op->op_data->errors > 0 &&
        // I/O and checksum errors (represented by stripes[i].read_error) are OK
        (cur_op->op_data->errcode != -EIO && cur_op->op_data->errcode != -EDOM))
    {
    }
    else
    {
        // 读取成功或仅汇总为可分析的读错时，根据逐位置结果更新异常状态。
        scrub_check_results(cur_op);
        // 已纳入巡检判断的错误不再作为请求失败返回，发现损坏也可能回零。
        cur_op->op_data->errcode = 0;
    }
    // 首轮比较结束或已因错误跳过，版本查询只依赖单独保存的候选数组。
    if (cur_op->op_data->stripes)
    {
        // 释放逐位置描述符并清空指针，数据和位图仍由主请求持有。
        free(cur_op->op_data->stripes);
        cur_op->op_data->stripes = NULL;
    }
    // 仅有残留候选时查版本，全本地查询可直接进入下方重算。
    if (cur_op->op_data->scrub_parts && submit_scrub_version_subops(cur_op))
    {
        // 存在远端查询时由最后一个回调续办，当前调用不能提前释放候选。
        return;
    }
resume_4:
    // 只有实际进入过旧版本查询的请求才需要第二轮收尾。
    if (cur_op->op_data->scrub_parts)
    {
        // 任一版本子请求失败都跳过重算，避免把不完整回复当作对象已删除。
        if (!cur_op->op_data->errors)
            // 所需版本齐备后按最高残留版本重新分类对象。
            scrub_recalc_state(cur_op);
        // 无论重算成功还是因错误跳过，都释放本轮候选数组。
        free(cur_op->op_data->scrub_parts);
        cur_op->op_data->scrub_parts = NULL;
    }
    // 解除对象引用和 PG 在途计数，再向本机回调或网络请求方交回汇总结果。
    finish_op(cur_op, cur_op->op_data->errcode);
}
