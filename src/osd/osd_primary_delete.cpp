// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

// Primary deletion machinery: the delete state machine, tombstone record
// registration, phase-2 tombstone cleanup and the delete subop dispatch

#include "osd_primary.h"
#include "allocator.h"
#include "util/small_vector.h"

// Delete supersedes the whole version chain below it. Forget the object in the global
// unstable write set, then wait while some dispatched SYNC still has it in its snapshot.
// Forgotten entries are not restored on a failed delete: failures repeer the PG.
// 删除前撤掉尚未被同步取走的写记录，并判断是否还要等待在途稳定化。
bool osd_t::delete_purge_unstable(osd_op_t *cur_op)
{
    // 队首请求保存了本次要删除的逻辑对象及其所属 PG。
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 清掉条带低位的分片角色，得到各成员共用的条带起始字节偏移。
    uint64_t base_stripe = op_data->oid.stripe & ~STRIPE_MASK;
    // A delete can't be the head of the write queue without a PG
    // 删除已取得对象队首，按该 PG 的当前布局查找未稳定写入。
    pg_t & pg = *op_data->pg;
    // 每个当前位置都可能在未稳定写表里单独占有一条记录。
    for (auto & chunk: pg.cur_loc_set)
    {
        // 还原写入时使用的分片对象键，避免只清掉角色零。
        object_id chunk_oid = {
            .inode = op_data->oid.inode,
            // 复制池共用同一对象 ID，纠删码池把角色编码回低位。
            .stripe = base_stripe | (pg.scheme != POOL_SCHEME_REPLICATED ? (uint64_t)chunk.role : 0),
        };
        // 同一分片可能存放在不同 OSD，查找时还要限定持有者。
        auto it = unstable_writes.find((osd_object_id_t){ .osd_num = chunk.osd_num, .oid = chunk_oid });
        // 没有待同步版本的成员无需清表，继续检查其他位置。
        if (it == unstable_writes.end())
            continue;
        // 后续同步不再选取即将被删除覆盖的版本。
        unstable_writes.erase(it);
    }
    // 在途同步按整个逻辑对象累计引用，所有分片共用一个等待点。
    object_id ref_key = {
        .inode = op_data->oid.inode,
        .stripe = op_data->oid.stripe & ~STRIPE_MASK,
    };
    // 已经进入同步快照的写入不再受上面清表的影响。
    auto stab_it = stabilize_refs.find(ref_key);
    // 任一分片仍有稳定化引用时，删除都不能越过该批同步。
    if (stab_it != stabilize_refs.end())
    {
        // A SYNC may be about to stabilize this object (SEC_STABILIZE can be requeued by the
        // blockstore on EBUSY and overtake SEC_DELETE), so wait until the object leaves the
        // snapshot. Deletes are serialized in write_queue, the wait is bounded
        // 同对象删除由写队列串行化，最后一个引用释放时唤醒这个队首。
        stab_it->second.waiting_op = cur_op;
        // 调用方保留请求及队列位置，暂不向成员发删除。
        return false;
    }
    // 当前没有快照持有该对象，可以继续派发删除。
    return true;
}

// Registers a tombstone on full or partial delete.
// - all_applied means to not scan <subops>
// 将已写入的墓碑和可能残留的数据合并成后台清理所需的位置表。
void osd_t::register_tombstone(osd_primary_op_data_t *op_data, pg_t & pg, bool all_applied)
{
    // 复制池各副本角色均为零，纠删码分片必须保留原角色。
    bool rep = pg.scheme == POOL_SCHEME_REPLICATED;
    // 以角色和 OSD 区分位置，分别记录墓碑与待清除的旧数据。
    pg_osd_set_t tomb_set;
    // 全部记录已应用时直接使用当前布局，内联回退时子操作也可能已换批。
    if (all_applied)
    {
        // 把当前布局中的每个位置列为后续清理墓碑的目标。
        for (auto & loc : pg.cur_loc_set)
            // LOC_TOMB 表示该位置按墓碑记录处理，清理顺序晚于旧副本。
            tomb_set.push_back((pg_obj_loc_t){ .role = rep ? 0 : loc.role, .osd_num = loc.osd_num, .loc_bad = LOC_TOMB });
    }
    else
    {
        // Per-role answer of the record batch: applied copies are records,
        // refused ones left stale data under the record - the cleanup engine
        // erases both under the same tombstone version
        // 部分成功时逐项读取原墓碑批的应答，不能把失败成员算成已记录。
        for (int i = 0; i < op_data->n_subops; i++)
        {
            // 子操作数组仍保留请求中的分片 ID、目标 OSD 和返回值。
            osd_op_t *sub = &op_data->subops[i];
            // 为每个实际派发的位置保存本轮可确认的结果。
            tomb_set.push_back((pg_obj_loc_t){
                // 从二级请求的条带低位取回纠删码角色。
                .role = (uint64_t)(rep ? 0 : sub->req.sec_del.oid.stripe & STRIPE_MASK),
                .osd_num = sub->osd_num,
                // 非负应答记为墓碑，负应答位置仍可能留有删除前的数据。
                .loc_bad = sub->reply.hdr.retval >= 0 ? (unsigned)LOC_TOMB : (unsigned)LOC_OUTDATED,
            });
        }
    }
    // 补入旧布局独有的位置，同时保留本批已经确认的状态。
    auto add_outdated = [this, &tomb_set](int role, osd_num_t osd_num)
    {
        // 对照已登记的每个位置，避免旧布局覆盖本轮成功的墓碑。
        for (auto & t : tomb_set)
            // 角色和持有者都相同才是同一份分片。
            if (t.role == (uint64_t)role && t.osd_num == osd_num)
                return;
        // 本批没有覆盖的旧位置要在清除墓碑之前处理。
        tomb_set.push_back((pg_obj_loc_t){ .role = (uint64_t)role, .osd_num = osd_num, .loc_bad = LOC_OUTDATED });
    };
    // 有独立对象状态时，旧副本可能分布在当前布局之外。
    if (op_data->object_state)
    {
        // 先复制所有旧位置，解除状态引用后不能再遍历这张表。
        for (auto & loc : op_data->object_state->osd_set)
            // 只给尚未登记的位置补上过期标记。
            add_outdated(loc.role, loc.osd_num);
        // 从原有异常对象分类摘除该对象，更新对应的 PG 状态和计数。
        remove_object_from_state(op_data->oid, &op_data->object_state, pg);
        // 释放删除请求持有的旧状态引用，最后一个使用者可回收共享条目。
        deref_object_state(pg, &op_data->object_state, true);
    }
    // 全局墓碑计数供同步完成路径判断是否需要推进清理水位。
    this->tombstone_objects++;
    // 读路径据 OBJ_TOMB 返回零，恢复扫描据位置表继续清理。
    pg.add_object_to_state(op_data->oid, OBJ_TOMB, tomb_set);
    // 未启用全即时提交时，写入墓碑的应答还不能放行后台擦除。
    if (immediate_commit != IMMEDIATE_ALL)
    {
        // The tombstone isn't fsynced yet, make pick_next_recovery wait
        // for unsynced_deletes before cleaning it up
        // 为本次登记分配同步序号，扫描器须等完成水位追上它。
        pg.unsynced_deletes[op_data->oid] = ++sync_del_seq;
        // 将墓碑所在 PG 纳入后续同步快照。
        dirty_pgs.insert({ .pool_id = pg.pool_id, .pg_num = pg.pg_num });
        // 同步范围覆盖合并后的位置表，包括当前布局之外的成员。
        for (auto & t : tomb_set)
            // 零号表示布局空位，没有可接收同步的 OSD。
            if (t.osd_num)
                // 按 OSD 去重，使同步能够覆盖该成员的未持久化修改。
                dirty_osds.insert(t.osd_num);
    }
    // 通知恢复循环已有墓碑可供扫描，具体对象仍受同步水位限制。
    peering_state = peering_state | OSD_RECOVERING;
    // 唤醒事件循环，让新登记的恢复工作有机会被调度。
    ringloop->wakeup();
}

// 串行执行对象删除，从探测版本、确认各成员结果一直推进到应答和交接队首。
void osd_t::continue_primary_del(osd_op_t *cur_op)
{
    // 首次进入时校验请求并按字节偏移定位对象，回调重入复用原上下文。
    if (!cur_op->op_data && !prepare_primary_rw(cur_op))
    {
        // 准备失败已经结束请求，不能再读取其操作上下文。
        return;
    }
    // 跨批保存版本、对象状态引用、子操作结果及恢复位置。
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 准备阶段已为删除占用该 PG 的在途计数。
    auto & pg = *op_data->pg;
    // 排队后取得对象队首，从查找现有副本开始。
    if (op_data->st == 1)      goto resume_1;
    // 状态 2 对应版本探读的等待点。
    else if (op_data->st == 2) goto resume_2;
    // 探读批收齐后检查错误、PG 状态和条件删除版本。
    else if (op_data->st == 3) goto resume_3;
    // 状态 4 对应首批删除或墓碑写入的等待点。
    else if (op_data->st == 4) goto resume_4;
    // 首批完成后按全部成功、部分成功或全部失败分别收尾。
    else if (op_data->st == 5) goto resume_5;
    // 内联清理的布局外副本批已完成，检查能否继续删除墓碑。
    else if (op_data->st == 6) goto resume_6;
    // 当前布局的墓碑清理批已完成，决定注销还是转交后台。
    else if (op_data->st == 7) goto resume_7;
    // PG 历史确认新 epoch 后沿用已分配的目标版本。
    else if (op_data->st == PG_EPOCH_WAIT_STATE) goto resume_10;
    // 只有尚未入队的新请求可以从这里进入写队列。
    assert(op_data->st == 0);
    // 与同对象写入、删除和墓碑清理互斥，未完成的 flush 也会阻塞入场。
    if (!check_write_queue(cur_op, pg))
    {
        // 请求已排队等待或已因 PG 失活取消，当前调用不再推进。
        return;
    }
resume_1:
    // The OSD always reports incomplete deletions - with or without tombstones
    // 先声明支持报告离线残留，是否实际附名单由成功收尾路径决定。
    cur_op->reply.del.flags = OSD_DEL_SUPPORT_LEFT_ON_DEAD;
    // Determine which OSDs contain this object and delete it
    // 根据对象异常状态或默认布局选出探读位置，并取得可选的旧状态指针。
    op_data->prev_set = get_object_osd_set(pg, op_data->oid, &op_data->object_state);
    // 只有独立登记过的对象才需要跨异步阶段持有状态引用。
    if (op_data->object_state)
    {
        // 即使等待期间对象被摘出状态表，仍可安全读取原位置集合。
        op_data->object_state->ref_count++;
    }
    // Submit 1 read to determine the actual version number. ENOENT is a legal answer:
    // the object may be already deleted (a repeated delete - the client's remedy for a
    // delete that reported left_on_dead). fact_ver 0 then makes the delete a no-op
    // success instead of failing the repeated delete forever
    // 允许重复删除探读到 ENOENT，由子操作完成路径将其归为版本零。
    op_data->flags |= OP_DATA_ENOENT_OK;
    // 用零长度读查询最新版本，UINT64_MAX 指定不限制读取版本上界。
    submit_primary_subops(SUBMIT_RMW_READ, UINT64_MAX, op_data->prev_set, cur_op);
    // 探读目标已经写入子操作，后续删除另按完整位置集合派发。
    op_data->prev_set = NULL;
resume_2:
    // 有探读子操作时等待回调，找不到目标时直接检查提交阶段记录的错误。
    if (op_data->n_subops > 0)
    {
        // 最后一个探读应答会把状态递增到 3 并重入。
        op_data->st = 2;
        return;
    }
    // 无子操作直接落到结果检查时撤销本次探读的缺失容忍标记。
    op_data->flags &= ~OP_DATA_ENOENT_OK;
resume_3:
    // 无法确定版本时停止删除，避免用未知版本覆盖现有数据。
    if (op_data->errors > 0)
    {
        // 将探读阶段选出的错误码带入统一应答路径。
        cur_op->reply.hdr.retval = op_data->errcode;
        // 结束本次操作后仍可让同对象的后继请求取得队首。
        goto continue_others;
    }
    // 探读期间可能发生主副本切换，失活后不能按旧布局继续删除。
    if (!(pg.state & PG_ACTIVE))
    {
        // 以 EPIPE 取消本次及同对象待执行请求，让上游重新选择主 OSD。
        pg_cancel_write_queue(pg, cur_op, op_data->oid, -EPIPE);
        return;
    }
    // Check CAS version
    // 请求版本零表示无条件删除，否则要求当前版本恰好是指定版本的前一版。
    if (cur_op->req.rw.version && op_data->fact_ver != (cur_op->req.rw.version-1))
    {
        // 版本条件不成立时不提交任何删除子操作。
        cur_op->reply.hdr.retval = -EINTR;
        // 返回探测到的实际版本，供调用方判断并发修改。
        cur_op->reply.rw.version = op_data->fact_ver;
        goto continue_others;
    }
    // Delete if not already deleted OR if the object is not present on live
    // members, but the PG is LEFT_ON_DEAD and maybe it's present on dead members
    // which may come back - in this case we should write a tombstone anyway
    // 已存在的对象需要删除，启用墓碑且离线成员可能留有数据时也要覆盖缺失对象。
    if (op_data->fact_ver || (pg.enable_tombstones && (pg.state & PG_LEFT_ON_DEAD)))
    {
        // 带版本的墓碑参与正常写入的版本排序。
        if (pg.enable_tombstones)
        {
            // Tombstone is allocated a version number with epoch, just like any write
            // 保存原版本，并结合删除版本下限和当前 epoch 选出新版本。
            alloc_write_ver(pg, op_data);
            // 新 epoch 尚未被集群历史确认时，先暂停使用这个版本。
            if (report_epoch(pg))
            {
                // 历史变更回调按此状态找到等待中的队首请求。
                op_data->st = PG_EPOCH_WAIT_STATE;
                return;
            }
        }
        else
            // 传统删除直接用探读版本的下一版作为删除上界。
            op_data->fact_ver++;
resume_10: ;
        // 等待 epoch 后再次确认 PG 仍然活动，避免向过时成员派发。
        if (!(pg.state & PG_ACTIVE))
        {
            // 旧主无法继续保证队列顺序，整组同对象请求以 EPIPE 结束。
            pg_cancel_write_queue(pg, cur_op, op_data->oid, -EPIPE);
            return;
        }
        // Forget unstable writes of this object so that no next SYNC picks them up,
        // then wait while some running SYNC still has the object in its stabilize
        // snapshot. Purge and wait must stay atomic and must precede the SEC_DELETE
        // dispatch: a SEC_STABILIZE requeued by the blockstore on EBUSY could
        // otherwise overtake the delete and stabilize a version it removes
        // 先阻止后续同步选中旧写，再检查当前同步是否仍持有该对象。
        if (!delete_purge_unstable(cur_op))
        {
            // 保留现有状态和队首，等待同步收尾从等待表唤醒本请求。
            return;
        }
        // Submit tombstones / legacy deletes
        // 墓碑路径在真正派发前才将已分配的版本交给删除批。
        if (pg.enable_tombstones)
            // 后续写墓碑和清除旧副本共用这个版本上界。
            op_data->fact_ver = op_data->target_ver;
        // 传统删除没有持久墓碑，异步提交期间需要额外记住删除版本。
        if (!pg.enable_tombstones && immediate_commit != IMMEDIATE_ALL)
        {
            // Only for fsync mode and legacy delete: remember delete version
            // so that an object can't be recreated under the same version and doesn't
            // produce a data collision if different data/delete entries disappear
            // without fsync
            // 对象即使已读不到数据，重建时也要越过这次删除的版本。
            pg.del_version[op_data->oid] = (pg_del_t){
                .ver = op_data->fact_ver,
                // 只有覆盖该序号的同步完成后才能清除版本下限。
                .seq = ++sync_del_seq,
            };
        }
        // 空保留集合表示整对象删除，从旧位置或当前布局起步并补齐当前成员。
        submit_primary_del_subops(cur_op, NULL, 0, op_data->object_state ? op_data->object_state->osd_set : pg.cur_loc_set, pg.enable_tombstones);
resume_4:
        // 有目标时等待整批结果，空批则直接进入成功或失败检查。
        if (op_data->n_subops > 0)
        {
            // 最后一个成员应答将状态推进到 5。
            op_data->st = 4;
            return;
        }
resume_5:
        // 任一成员失败都要返回错误，已成功成员的修改仍须单独记账。
        if (op_data->errors > 0)
        {
            // 仅传统异步删除在派发前登记过本次删除版本。
            if (!pg.enable_tombstones && immediate_commit != IMMEDIATE_ALL)
            {
                // Undo del_version, the object isn't fully deleted
                // 批次未全部成功，撤销按完整删除预先设置的版本下限。
                pg.del_version.erase(op_data->oid);
            }
            // 只有至少一个成员确认成功，才按部分删除重建对象位置状态。
            if (op_data->done > 0)
            {
                // 已有墓碑时保留删除事实，同时跟踪其他成员的残留数据。
                if (pg.enable_tombstones)
                {
                    // Some members have written the tombstone
                    // Remove the object from the old state
                    // 原版本为零时，本次成功写入的墓碑新增了一个对象头。
                    if (op_data->orig_ver == 0)
                    {
                        // Count a new tombstone for a previously absent object
                        // 墓碑在最终清理前仍计入 PG 对象总数。
                        pg.total_count++;
                    }
                    // 传入 false，要求按保留下来的每个子操作应答区分位置。
                    register_tombstone(op_data, pg, false);
                }
                // 传统删除没有墓碑，需从尚存的应答数组推导可能剩余的副本。
                else if (op_data->subops)
                {
                    // Legacy delete - some members have erased the object, some not
                    // 复制池按成员定位，纠删码池还要恢复每个失败分片的角色。
                    bool rep = pg.scheme == POOL_SCHEME_REPLICATED;
                    // 收集未确认擦除的位置，供降级对象的后续访问使用。
                    pg_osd_set_t survivors;
                    // 逐个核对本批删除结果，已成功的位置不再列入幸存集合。
                    for (int i = 0; i < op_data->n_subops; i++)
                    {
                        // 从同一个子操作取得失败结果和原目标，避免错配成员。
                        osd_op_t *sub = &op_data->subops[i];
                        // 负返回值只能说明未确认删除，因此保留该位置。
                        if (sub->reply.hdr.retval < 0)
                        {
                            // 按原角色和 OSD 登记可能仍有数据的分片。
                            survivors.push_back((pg_obj_loc_t){
                                .role = (uint64_t)(rep ? 0 : sub->req.sec_del.oid.stripe & STRIPE_MASK),
                                .osd_num = sub->osd_num, .loc_bad = 0 });
                        }
                    }
                    // 原位置集合已包含被删副本，先解除旧分类。
                    remove_object_from_state(op_data->oid, &op_data->object_state, pg);
                    // 至少有一个未确认删除的位置时才建立降级状态。
                    if (survivors.size() > 0)
                    {
                        // 后续读写和恢复按剩余位置访问这个部分删除的对象。
                        pg.add_object_to_state(op_data->oid, OBJ_DEGRADED, survivors);
                    }
                }
            }
            // 修正位置状态并不抵消原删除批的失败，客户端仍收到聚合错误。
            cur_op->reply.hdr.retval = op_data->errcode;
            // 跳过全部成功时的计数和内联清理，统一释放队首。
            goto continue_others;
        }
        // 成员全部应答后仍要检查等待期间 PG 是否已经失活。
        if (!(pg.state & PG_ACTIVE))
        {
            // 清掉该对象的临时版本覆盖，避免旧主继续限定读取版本。
            pg.ver_override.erase(op_data->oid);
            // 失活时取消同对象队列，不再按当前 PG 更新成功统计。
            pg_cancel_write_queue(pg, cur_op, op_data->oid, -EPIPE);
            return;
        }
        // 非全即时提交只确认本批操作完成，还要安排后续同步。
        if (immediate_commit != IMMEDIATE_ALL)
        {
            // Mark PG and OSDs as dirty
            // 让下一次同步快照包含本次删除所在的 PG。
            dirty_pgs.insert({ .pool_id = pg.pool_id, .pg_num = pg.pg_num });
            // 仅当发起连接仍存在时，给该连接补记一次脏 PG。
            for (auto cl_it = msgr.clients.find(cur_op->client_id); cl_it != msgr.clients.end(); )
            {
                // 保存连接关联的未同步修改，供连接级清理路径识别。
                cl_it->second->dirty_pgs.insert({ .pool_id = pg.pool_id, .pg_num = pg.pg_num });
                break;
            }
            // 将当前布局的每个成员纳入待同步范围。
            for (auto & chunk: pg.cur_loc_set)
            {
                // 同一 OSD 上的多次修改合并为一个同步目标。
                this->dirty_osds.insert(chunk.osd_num);
            }
            // Autosync
            // 一次成功的对象删除计作一次待自动同步的写操作。
            unstable_write_count++;
            // 累计操作数达到配置阈值时触发自动同步。
            if (unstable_write_count >= autosync_writes)
            {
                // 重新开始统计下一批修改，避免重复触发同一阈值。
                unstable_write_count = 0;
                // 发起同步工作，当前删除路径不在这里等待其完成。
                autosync();
            }
        }
        // total_count includes tombstones, phantom delete is a tombstone for an absent object
        // 传统删除成功后没有需要保留的墓碑对象头。
        if (!pg.enable_tombstones)
        {
            // 没有独立异常状态的对象原来计入正常对象数。
            if (!op_data->object_state)
            {
                // 该对象已从正常布局中删除，扣减正常对象计数。
                pg.clean_count--;
            }
            else
            {
                // 异常对象按原分类摘除，避免继续被恢复扫描选中。
                remove_object_from_state(op_data->oid, &op_data->object_state, pg);
                // 释放本次删除跨批持有的对象状态。
                deref_object_state(pg, &op_data->object_state, true);
            }
            // 传统删除到此才从 PG 对象总数中扣除一项。
            pg.total_count--;
        }
        else
        {
            // Cleanup tombstones instantly when possible
            // 仅全即时提交且无离线残留风险时，允许在应答前直接清理墓碑。
            bool inline_forget = immediate_commit == IMMEDIATE_ALL && !(pg.state & PG_LEFT_ON_DEAD);
            // 原来没有独立状态且读到版本零，说明此次为缺失对象建立了墓碑。
            bool phantom = !op_data->object_state && op_data->orig_ver == 0;
            // 新增的墓碑要占用总数，但没有对应的正常对象可扣减。
            if (phantom)
            {
                // 将新记录计入 PG，待最终注销墓碑时再扣回。
                pg.total_count++;
            }
            // 已有正常对象转为墓碑时只改变分类，暂不减少总数。
            else if (!op_data->object_state)
            {
                // 被墓碑覆盖的正常数据对象不再计入 clean_count。
                pg.clean_count--;
            }
            // 仍需等待同步或离线成员时，将第二阶段交给恢复循环。
            if (!inline_forget)
            {
                // Remember the copy locations before the object state is dropped: the phase 2
                // sweep has to reach outdated and misplaced copies too
                // 首批全部成功，按当前布局登记墓碑并补入旧布局独有位置。
                register_tombstone(op_data, pg, true);
            }
            else
            {
                // First erase misplaced copies without tombstones
                // 复制池比较成员即可，纠删码池同一成员上的角色也要匹配。
                bool rep = pg.scheme == POOL_SCHEME_REPLICATED;
                // 只有保存过独立位置状态时，才需查找当前布局之外的副本。
                if (op_data->object_state)
                {
                    // 暂存需要先清除的布局外分片及其删除版本。
                    small_vector_t<obj_ver_osd_t, 16> chunks;
                    // 逐个检查旧布局位置，找出不属于当前墓碑集合的分片。
                    for (auto & loc : op_data->object_state->osd_set)
                    {
                        // 布局空位没有实际持有者，不能作为删除目标。
                        if (loc.osd_num == 0)
                            continue;
                        // 每个旧位置独立判断是否仍由当前布局覆盖。
                        bool in_cur = false;
                        // 遍历当前成员，核对旧分片在新布局中的归属。
                        for (auto & c : pg.cur_loc_set)
                            // 复制池不依赖副本顺序，纠删码则要求角色相同。
                            if (c.osd_num == loc.osd_num && (rep || c.role == loc.role))
                                in_cur = true;
                        // 当前布局覆盖的位置要留到第二批再清除墓碑。
                        if (!in_cur)
                        {
                            // 仅把布局外位置加入第一批普通删除。
                            chunks.push_back((obj_ver_osd_t){
                                .osd_num = loc.osd_num,
                                .oid = {
                                    .inode = op_data->oid.inode,
                                    // 用旧角色还原该成员实际存储的分片 ID。
                                    .stripe = op_data->oid.stripe | (rep ? 0 : loc.role),
                                },
                                // 以本次墓碑版本为上界，避免清除更高版本的重建数据。
                                .version = op_data->fact_ver,
                            });
                        }
                    }
                    // 找到布局外分片时，必须先等这一批结束再清除当前记录。
                    if (chunks.size() > 0)
                    {
                        // handle_primary_subop st++s on batch completion -> resume_6
                        // 预置状态 5，批次完成回调递增后进入 resume_6。
                        op_data->st = 5;
                        // 传入 false 发普通删除，避免在旧位置再写一层墓碑。
                        submit_primary_del_batch(cur_op, chunks.data(), chunks.size(), false);
                        // 有异步子操作时保留队首，等所有旧位置返回。
                        if (op_data->n_subops > 0)
                        {
                            return;
                        }
                    }
                }
                // 无布局外分片时无需等待第一批，直接准备删除墓碑。
                goto resume_6;
            }
        }
    }
    // 完成传统删除、登记后台墓碑或确认对象已缺失后，均可返回成功。
    cur_op->reply.hdr.retval = 0;
    // 传统模式无法用墓碑覆盖离线副本，需向客户端报告可能残留的成员。
    if (!pg.enable_tombstones && pg.dead_peers.size() > 0)
    {
        // Indicate possibly unfinished (left_on_dead) deletions - only if not a tombstone
        // 从固定报文剩余字节数算出最多可附带多少个 32 位 OSD 编号。
        int max_del = (OSD_PACKET_SIZE-sizeof(cur_op->reply.del)) / sizeof(uint32_t);
        // 该标志表明本次成功应答仍存在离线残留风险。
        cur_op->reply.del.flags |= OSD_DEL_LEFT_ON_DEAD;
        // 列表长度取失联成员数和报文容量中较小者。
        cur_op->reply.del.left_on_dead_count = pg.dead_peers.size() < max_del
            ? pg.dead_peers.size() : max_del;
        // 删除应答结构之后的连续空间用于存放成员编号。
        uint32_t *left_on_dead = (uint32_t*)((&cur_op->reply.del) + 1);
        // 只写入应答声明的条目数，客户端按相同布局读取。
        for (int i = 0; i < cur_op->reply.del.left_on_dead_count; i++)
        {
            // 将可能留有旧数据的成员编号逐项返回给调用方。
            left_on_dead[i] = pg.dead_peers[i];
        }
    }
    // 普通成功路径跳过内联清理标签，直接交还对象队首。
    goto continue_others;
resume_6:
    // Inline cleanup, misplaced copies are erased (or there were none)
    // 墓碑写入已经成功，随后清理失败可转后台，不改前台成功结果。
    cur_op->reply.hdr.retval = 0;
    // 布局外旧副本未全部清除时，必须保留当前墓碑作为删除依据。
    if (op_data->errors > 0)
    {
        // 停止内联擦除，由恢复循环重新检查各位置。
        goto inline_fallback;
    }
    {
        // Step 2: erase the tombstone records themselves
        // 按池类型构造当前成员持有的墓碑分片 ID。
        bool rep = pg.scheme == POOL_SCHEME_REPLICATED;
        // 第二批只收集当前布局中需要清除的墓碑记录。
        std::vector<obj_ver_osd_t> chunks;
        // 逐一创建当前成员的普通删除目标。
        for (auto & loc : pg.cur_loc_set)
        {
            // 跳过没有分配实际 OSD 的角色。
            if (loc.osd_num != 0)
            {
                // 每个有效位置携带持有者、分片键和墓碑版本上界。
                chunks.push_back((obj_ver_osd_t){
                    .osd_num = loc.osd_num,
                    .oid = {
                        .inode = op_data->oid.inode,
                        // 复制池使用基础条带，纠删码池叠加当前位置的角色。
                        .stripe = op_data->oid.stripe | (rep ? 0 : loc.role),
                    },
                    // 限定在本次墓碑版本以内，保留后来产生的更高版本。
                    .version = op_data->fact_ver,
                });
            }
        }
        // handle_primary_subop st++s on batch completion -> resume_7
        // 最后一个墓碑删除回调将状态从 6 推进到 7。
        op_data->st = 6;
        // 对已记录删除事实的位置下发普通删除，清除墓碑本身。
        submit_primary_del_batch(cur_op, chunks.data(), chunks.size(), false);
        // 还有成员应答未收齐时，不提前注销对象状态。
        if (op_data->n_subops > 0)
        {
            return;
        }
        // 空批不会触发完成回调，直接执行最终结果检查。
        goto resume_7;
    }
resume_7:
    // 清除记录的任一子操作失败时，仍需保留后台清理入口。
    if (op_data->errors > 0)
    {
        // 已成功擦除的位置无需回滚，后续扫描会重新探测墓碑。
        goto inline_fallback;
    }
    // The object is fully erased
    // 两批清理均已结束，解除该对象原有的位置分类。
    remove_object_from_state(op_data->oid, &op_data->object_state, pg);
    // 清理期间持有的旧状态引用到此可以释放。
    deref_object_state(pg, &op_data->object_state, true);
    // 仅在 PG 仍活动时更新当前主副本维护的对象统计。
    if (pg.state & PG_ACTIVE)
    {
        // 墓碑也已清除，该对象不再占用总数中的一个位置。
        pg.total_count--;
        // 此处保留非即时提交的脏标记检查，正常内联入口要求全即时提交。
        if (immediate_commit != IMMEDIATE_ALL)
        {
            // 若此时需要后续同步，则把发生清理的 PG 加入同步集合。
            dirty_pgs.insert({ .pool_id = pg.pool_id, .pg_num = pg.pg_num });
        }
    }
    // 内联成功后直接完成请求，跳过后台登记。
    goto continue_others;
inline_fallback:
    // Cleanup failed halfway - register the tombstone for async cleanup
    // 清理中途失效的 PG 不再由本次请求重建墓碑状态。
    if (pg.state & PG_ACTIVE)
    {
        // 原始墓碑批已全部成功，按当前布局重新登记，留待后台收尾。
        register_tombstone(op_data, pg, true);
    }
continue_others:
    // 在完成回调释放当前请求之前，先记下可以继续执行的后继。
    osd_op_t *next_op = NULL;
    // 按逻辑对象查找写队列中最早的请求。
    auto next_it = pg.write_queue.find(op_data->oid);
    // 仅当当前请求仍占队首时才摘除，避免误删其他操作。
    if (next_it != pg.write_queue.end() && next_it->second == cur_op)
    {
        // 删除当前队项并保留下一位置，供同对象连续排队的操作接续。
        pg.write_queue.erase(next_it++);
        // 相邻条目也可能属于另一个对象，必须重新核对对象键。
        if (next_it != pg.write_queue.end() && next_it->first == op_data->oid)
            // 保存后继指针，等当前请求完成后再分派。
            next_op = next_it->second;
    }
    // 释放在途计数和子操作资源，再按请求来源发送应答或调用内部回调。
    finish_op(cur_op, cur_op->reply.hdr.retval);
    // 没有同对象后继时，这次删除的队列职责已经结束。
    if (next_op)
    {
        // Continue next operation on the same object
        // 按后继操作码恢复读、写、删除或内部墓碑清理。
        pg_continue_queued_op(next_op);
    }
}

// 回收一个后台探读或擦除子操作，并在整批回齐后唤醒墓碑清理状态机。
void osd_t::handle_forget_subop(osd_recovery_op_t *op, osd_op_t *sub, bool failed)
{
    // OSD 正在销毁时仅释放回调持有的资源，不再访问恢复任务状态。
    if (in_destruction)
    {
        // The OSD is going away: free the subop but do not advance the operation
        // 只有本地子操作还附带独立分配的块存储请求。
        if (sub->bs_op)
        {
            // 销毁本地请求并清空指针，防止外层对象再次释放它。
            delete sub->bs_op;
            sub->bs_op = NULL;
        }
        // 从析构时兜底回收的集合摘除已完成的子操作。
        pending_owned_ops.erase(sub);
        // 此子操作独立分配，回调结束前由这里直接释放。
        delete sub;
        return;
    }
    // A local leg owns its blockstore_op_t (the remote ones have none)
    // 正常完成时同样由本地回调承担块存储请求的释放责任。
    if (sub->bs_op)
    {
        // 结果已由调用者提取，块存储请求不再参与批次统计。
        delete sub->bs_op;
        sub->bs_op = NULL;
    }
    // 取消 OSD 对该子操作的兜底持有，避免析构时重复释放。
    pending_owned_ops.erase(sub);
    // 后续只使用恢复任务的计数，不再解引用已释放的子操作。
    delete sub;
    // 探读与删除的失败判据不同，由各自回调先归一为布尔值。
    if (failed)
        // 一项失败就足以阻止下一阶段，仍要等其余回调结束。
        op->subops_failed++;
    // 成功和失败均占一次完成，达到预先计算的目标数才推进整批。
    if (++op->subops_done >= op->subops_expected)
        // 用恢复任务关联的内部队列请求重入，重新核对 PG 和墓碑状态。
        continue_primary_forget(op->osd_op);
}

// Delete object versions up to <version> on one member
// 向指定成员提交带版本上界的普通删除，用于清除旧数据或墓碑记录。
void osd_t::submit_forget_subop(object_id oid, uint64_t version, osd_num_t osd, osd_recovery_op_t *op)
{
    // 分片位于本机时直接交给块存储，远端则通过二级协议发送。
    if (osd == this->osd_num)
    {
        // Track through pending_owned_ops to free in destructor
        // 为本地异步删除单独分配外层请求，供完成回调定位和释放。
        osd_op_t *lo = new osd_op_t();
        // 将未完成请求纳入 OSD 析构时的兜底回收集合。
        pending_owned_ops.insert(lo);
        // 在本轮恢复任务中记录已派发的子操作。
        op->subops.push_back(lo);
        // 普通删除可清除已有墓碑，不会再创建新的带版本记录。
        lo->bs_op = new blockstore_op_t({ .opcode = BS_OP_DELETE, .callback = nullptr, { {
            // 调用方已把目标角色编码进分片 ID。
            .oid = oid,
            // 将探测到的墓碑版本作为上界，保护更高版本的重建数据。
            .version = version,
        } } });
        // 回调保留本地请求和所属恢复任务，直到块存储返回。
        lo->bs_op->callback = [this, lo, op](blockstore_op_t *bo)
        {
            // 普通删除返回负值即记为失败，交由公共完成路径收齐整批。
            handle_forget_subop(op, lo, bo->retval < 0);
        };
        // 入队只启动本地删除，任务推进由完成回调负责。
        bs->enqueue_op(lo->bs_op);
    }
    else
    {
        // 为远端成员分配独立的网络子请求。
        osd_op_t *sub = new osd_op_t();
        // 远端请求在应答到来前也由 OSD 跟踪其生命周期。
        pending_owned_ops.insert(sub);
        // 使本批派发记录包含远端删除。
        op->subops.push_back(sub);
        // 标记为出站请求，使消息层按远端应答完成它。
        sub->op_type = OSD_OP_OUT;
        // 按二级删除报文传递分片、版本上界及恢复标志。
        sub->req = (osd_any_op_t){ .sec_del = {
            .header = {
                .magic = SECONDARY_OSD_OP_MAGIC,
                // 第二阶段要求擦除记录，不能再次下发写墓碑命令。
                .opcode = OSD_OP_SEC_DELETE,
            },
            .oid = oid,
            // 远端使用与本地相同的版本限制。
            .version = version,
            // 标明这是后台恢复流量，供目标 OSD 区分普通客户端操作。
            .flags = OSD_OP_RECOVERY_RELATED,
        } };
        // 应答回调关联原恢复任务，网络失败也通过同一入口计数。
        sub->callback = [this, sub, oid, version, osd, op](osd_op_t *s)
        {
            if (s->reply.hdr.retval < 0 && log_level > 0)
            {
                printf("Tombstone cleanup delete of %jx:%jx up to v%ju on osd %ju failed: %jd\n",
                    oid.inode, oid.stripe, version, osd, s->reply.hdr.retval);
            }
            // 先提取远端失败标志，公共完成函数随后会释放子操作。
            handle_forget_subop(op, sub, s->reply.hdr.retval < 0);
        };
        // 按持有者编号发送，目标连接缺失时由提交路径安排 EPIPE 回调。
        submit_to_osd(sub, osd);
    }
}

// Phase 2 of a tombstone deletion: internal tombstone cleanup operation - erases
// extra copies without the tombstone, then erases the tombstone records themselves.
// Serialized with writes and deletes via pg.write_queue.
// 在对象写队列内分阶段清理墓碑，先确认版本，再清旧副本，最后注销删除记录。
void osd_t::continue_primary_forget(osd_op_t *cur_op)
{
    // 销毁期间不再派发新的探读和擦除操作。
    if (in_destruction)
    {
        // The OSD is going away
        return;
    }
    // 内部队列请求保存状态机进度以及恢复任务入口。
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 恢复任务跨批保存位置引用、探测版本和子操作计数。
    osd_recovery_op_t *op = op_data->recovery_op;
    // 复制逻辑对象键，后续按此键查墓碑表并归还队列位置。
    object_id oid = op->oid;
    // 从 inode 取池号并按当前映射计算 PG 编号。
    pool_pg_num_t pgn = { .pool_id = INODE_POOL(op->oid.inode), .pg_num = map_to_pg(op->oid) };
    // 每次重入重新查找 PG，不能假设排队期间它一直存在。
    auto pg_it = pgs.find(pgn);
    // PG 已被移除时，本轮任务没有可以继续清理的状态。
    if (pg_it == pgs.end())
    {
        // The PG is gone: destruct the op and return.
        // 释放内部请求并从恢复表删除任务，之后不再访问 op。
        finish_recovery_op(op);
        return;
    }
    // 后续检查和队列操作使用本次重新查到的 PG。
    pg_t &pg = pg_it->second;
    // 只有首次进入才占用在途计数并申请对象队首。
    if (op_data->st == 0)
    {
        // First entry (the readonly/exec drop already happened behind us):
        // pg enters op_data exactly together with the pg.inflight increment
        // it owns - finish_op balances through op_data->pg, so a drop not
        // reaching this point never decrements
        // 将 PG 交给请求上下文，finish_op 据此归还在途计数。
        op_data->pg = &pg;
        // 从入队前开始保护 PG，覆盖排队和整个异步清理过程。
        pg.inflight++;
        // Take the object slot in the queue on common grounds (it also marks
        // st=1). Parked or cancelled - the drained/cancelled op finishes itself
        // 与同对象写入和删除共用一条队列，防止清理跨过对象重建。
        if (!check_write_queue(cur_op, pg))
        {
            // 已排队或取消，不能重复增加在途计数或从这里继续发请求。
            return;
        }
    }
    // true on the paths that completed a full round: the armed state is then
    // dropped for real, otherwise it stays armed for the next scan
    // 默认保留墓碑，只有确认无需再清理时才允许注销。
    bool forget = false;
    // Invariants every step relies on: the PG is active and quiet, the armed
    // state is still registered and, once pinned, is still the one we pinned,
    // and no leg of the previous batch failed. Losing any of them ends the
    // round: the state stays armed and peering / the next scan re-dispatch
    // 按对象键重查当前登记，确认异步等待期间没有被写入替换。
    auto sit = pg.tomb_objects.find(oid);
    // 登记消失、PG 失活、成员失联、上一批失败或状态被替换都终止本轮。
    if (sit == pg.tomb_objects.end() || !(pg.state & PG_ACTIVE) || !pg.dead_peers.empty() ||
        op->subops_failed > 0 || (op->state && sit->second != op->state))
        // 此检查先于各恢复标签，失败重入会直接收尾并保留尚存的登记。
        goto finish;
    // 版本探读已收齐，依据探测结果决定是否清除旧副本。
    if (cur_op->op_data->st == 2)
        goto resume_2;
    // 旧副本批已结束，判断是否需要先等待一次同步。
    else if (cur_op->op_data->st == 3)
        goto resume_3;
    // 墓碑擦除批已通过统一失败检查，可以进入注销阶段。
    else if (cur_op->op_data->st == 4)
        goto resume_4;
    // 初次取得对象队首时尚未对任何位置发起探读。
    assert(cur_op->op_data->st == 1);
    {
        // Pin the armed state: a racing op may unlink the registration and
        // only the reference keeps the entry alive across our batches
        // 保存本轮要清理的确切状态，后续重入按指针检查是否仍为同一条登记。
        op->state = sit->second;
        // 增加引用，避免登记被摘除后异步回调访问已释放的位置集合。
        op->state->ref_count++;
        // 复制池的探读键不携带角色，纠删码池需按目标角色构造。
        bool rep = pg.scheme == POOL_SCHEME_REPLICATED;
        // 仅当位置表包含本机时才提交本地探读。
        bool have_local = false;
        // 零表示尚未找到可用远端，本轮最多选一个已连接成员。
        osd_num_t remote = 0;
        // 分别保存两个探测目标在条带中的角色编号。
        uint64_t local_role = 0, remote_role = 0;
        // 从已登记位置选取探读目标，此处不按 LOC_TOMB 筛选。
        for (auto & loc : op->state->osd_set)
        {
            // 本机持有该对象时直接记下对应分片角色。
            if (loc.osd_num == osd_num)
                have_local = true, local_role = loc.role;
            // 远端只取第一个非空且已有连接的位置。
            else if (!remote && loc.osd_num && msgr.osd_peers.count(loc.osd_num))
                remote = loc.osd_num, remote_role = loc.role;
        }
        // 本地和远端探读共用此回调，先合并墓碑版本再计入完成数。
        auto look_done = [this, op](osd_op_t *sub, bool recorded, uint64_t ver, bool failed)
        {
            // 只采信明确返回墓碑的结果，保留所探位置中最大的记录版本。
            if (recorded && ver > op->tomb_ver)
                // 后续所有普通删除都使用该版本限制擦除范围。
                op->tomb_ver = ver;
            // 先更新版本再通知批次完成，最后一个回调可能立即推进状态机。
            handle_forget_subop(op, sub, failed);
        };
        // 清空上一批的指针记录，子操作本身由各自完成回调释放。
        op->subops.clear();
        // 新探读批独立累计完成数与失败数。
        op->subops_done = op->subops_failed = 0;
        // 先算出实际会发出的零至两个请求，作为回调汇合条件。
        op->subops_expected = (have_local ? 1 : 0) + (remote ? 1 : 0);
        // 探读回调直接重入状态 2，后台批次不会自动递增状态。
        cur_op->op_data->st = 2;
        // Find the tombstone version
        // 本机在位置表中时向本地块存储查询最新记录。
        if (have_local)
        {
            // 分配可独立回收的本地探读子操作。
            osd_op_t *lo = new osd_op_t();
            // 在回调完成前保留析构时可追踪的所有权。
            pending_owned_ops.insert(lo);
            // 将本地探读列入当前恢复批次。
            op->subops.push_back(lo);
            // 通过普通读结果区分带版本墓碑和完全缺失。
            lo->bs_op = new blockstore_op_t({ .opcode = BS_OP_READ });
            // 按本机持有的角色拼出块存储层的分片对象键。
            lo->bs_op->oid = { .inode = oid.inode,
                .stripe = rep ? oid.stripe : (oid.stripe | local_role) };
            // 查询最新版本，让较新的重建数据也能影响探测结果。
            lo->bs_op->version = UINT64_MAX;
            // 从分片起点发起零字节探读，只需要返回状态和版本。
            lo->bs_op->offset = 0;
            lo->bs_op->len = 0;
            // 回调将块存储返回值转换成是否有记录、记录版本和是否失败。
            lo->bs_op->callback = [lo, look_done](blockstore_op_t *bo)
            {
                // ENODATA 表明存在带版本的删除记录。
                bool recorded = bo->retval == -ENODATA;
                // ENOENT and ENODATA are answers, not failures
                // ENOENT 表示完全缺失，两种缺失应答均不算探读失败。
                bool failed = bo->retval < 0 && bo->retval != -ENODATA && bo->retval != -ENOENT;
                // 只有确认存在墓碑才向汇合回调传递其版本。
                look_done(lo, recorded, recorded ? bo->version : 0, failed);
            };
            // 请求提交后由本地回调负责计数和释放。
            bs->enqueue_op(lo->bs_op);
        }
        // 找到已连接远端时，再从该成员探测一个版本。
        if (remote)
        {
            // 网络探读拥有独立请求，便于和本地结果异步汇合。
            osd_op_t *sub = new osd_op_t();
            // 跟踪尚未收到应答的远端请求，供销毁路径回收。
            pending_owned_ops.insert(sub);
            // 记录本批选中的远端探读操作。
            op->subops.push_back(sub);
            // 使用出站请求类型，由消息层回送二级读应答。
            sub->op_type = OSD_OP_OUT;
            // 构造与本地探读等价的远端零长度读。
            sub->req = (osd_any_op_t){ .sec_rw = {
                .header = {
                    .magic = SECONDARY_OSD_OP_MAGIC,
                    // 直接读取该成员的分片状态，不重新走主 OSD 的逻辑读路径。
                    .opcode = OSD_OP_SEC_READ,
                },
                // 纠删码分片使用选中远端的角色，不能沿用本地角色。
                .oid = { .inode = oid.inode,
                    .stripe = rep ? oid.stripe : (oid.stripe | remote_role) },
                // 请求最新版本，偏移和长度均为零字节。
                .version = UINT64_MAX,
                .offset = 0,
                .len = 0,
            } };
            // 将网络应答归一为与本地探读相同的结果格式。
            sub->callback = [look_done](osd_op_t *s)
            {
                // 远端只有 ENODATA 能证明存在删除记录。
                bool recorded = s->reply.hdr.retval == -ENODATA;
                // 缺失与墓碑均是有效回答，其他负值阻止本轮继续清理。
                bool failed = s->reply.hdr.retval < 0 &&
                    s->reply.hdr.retval != -ENODATA && s->reply.hdr.retval != -ENOENT;
                // 从二级读应答提取墓碑版本，并让公共回调合并结果。
                look_done(s, recorded, recorded ? s->reply.sec_rw.version : 0, failed);
            };
            // 发往选定成员，连接已经消失时也会通过失败回调收尾。
            submit_to_osd(sub, remote);
        }
        // 有探测目标才等待回调，否则直接按未取得墓碑版本处理。
        if (op->subops_expected > 0)
        {
            // Otherwise fallthrough to resume_2
            return;
        }
    }
resume_2:
    {
        // 所选位置均未给出非零墓碑版本，或本轮没有可探读的位置。
        if (op->tomb_ver == 0)
        {
            // Shouldn't happen, but if it happens, the tombstone doesn't exist anymore
            // 按无需进一步擦除处理，允许收尾路径注销当前墓碑登记。
            forget = true;
            // 没有版本上界时不下发普通删除。
            goto finish;
        }
        if (log_level > 2)
        {
            printf("Tombstone cleanup of %jx:%jx v%ju\n", oid.inode, oid.stripe, op->tomb_ver);
        }
        // 准备按池类型构造旧副本的分片键。
        bool rep = pg.scheme == POOL_SCHEME_REPLICATED;
        // 探读子操作已回收，清空记录以容纳旧副本删除批。
        op->subops.clear();
        // 重新统计这一批普通删除的完成和失败数量。
        op->subops_done = op->subops_failed = 0;
        // 先统计待删旧位置数，再进行异步派发。
        op->subops_expected = 0;
        // 遍历固定住的位置集合，计算第一批应收的回调数。
        for (auto & loc : op->state->osd_set)
        {
            // 只清除标为过期且不持有墓碑的位置，先保留删除证据。
            if (!(loc.loc_bad & LOC_TOMB) && (loc.loc_bad & LOC_OUTDATED))
                // 每个符合条件的位置对应一个删除子操作。
                op->subops_expected++;
        }
        // 旧副本批完成后从状态 3 判断是否需要同步。
        cur_op->op_data->st = 3;
        // 非全即时提交时，最终擦除也可能尚未持久化。
        if (immediate_commit != IMMEDIATE_ALL)
        {
            // Remember final delete version so the object can't be recreated
            // with the same version again and can't lead to tombstone/data or
            // even different data collisions if some entries are lost without fsync
            // 暂存删除版本下限，避免重建操作复用仍可能恢复的版本。
            pg.del_version[oid] = (pg_del_t){
                // 版本下限取自本轮探测到的最大墓碑版本。
                .ver = op->tomb_ver,
                // 记录同步序号，供成功同步按快照范围清除下限。
                .seq = ++sync_del_seq,
            };
        }
        // First erase all non-tombstone copies; if there were any, phase 2
        // waits at resume_3 for a sync covering these erasures
        // 以与前面计数一致的条件派发所有旧副本删除。
        for (auto & loc : op->state->osd_set)
        {
            // 含墓碑的位置留到旧副本确认清除后再处理。
            if (!(loc.loc_bad & LOC_TOMB) && (loc.loc_bad & LOC_OUTDATED))
            {
                // 从逻辑对象和原持有角色构造实际分片 ID。
                object_id chunk = { .inode = oid.inode, .stripe = oid.stripe | (rep ? 0 : loc.role) };
                // 使用墓碑版本限制该成员可清除的数据范围。
                submit_forget_subop(chunk, op->tomb_ver, loc.osd_num, op);
            }
        }
        // 没有旧副本时不会有回调，主动重入已设置的状态 3。
        if (op->subops_expected == 0)
        {
            // 重新经过统一状态检查，再决定能否直接清除墓碑。
            continue_primary_forget(cur_op);
        }
        // 有目标则等待回调，空批重入也可能已经释放当前请求。
        return;
    }
resume_3:
    {
        // 保留此处的失败补偿判断，正常失败重入已由入口检查转到 finish。
        if (op->subops_failed > 0)
        {
            // 只有非全即时提交模式曾为本轮写入删除版本下限。
            if (immediate_commit != IMMEDIATE_ALL)
            {
                // Undo del_version, the object is not fully deleted yet
                // 若执行到该补偿分支，撤销尚未完整删除对象的版本记录。
                pg.del_version.erase(oid);
            }
            // 终止本轮，避免旧副本仍在时清除最后的墓碑。
            goto finish;
        }
        // 非全即时提交且本轮确实删过旧副本时，要等同步后再清墓碑。
        if (immediate_commit != IMMEDIATE_ALL && op->subops_expected > 0)
        {
            // The erasure is not durable yet: a crash could bring the copies
            // back. Update the state, tag the oid, wait for a sync to cover it
            // 新位置表只保留下一轮仍需处理的记录。
            pg_osd_set_t new_set;
            // 单独保存已擦除位置的持有者，移出位置表后仍需同步它们。
            std::vector<osd_num_t> erased_holders;
            // 按本批实际派发条件划分已删除位置和仍保留的位置。
            for (auto & loc : op->state->osd_set)
            {
                // 已应答成功的过期非墓碑位置不再进入下一轮清理表。
                if (!(loc.loc_bad & LOC_TOMB) && (loc.loc_bad & LOC_OUTDATED))
                    // 记下需要持久化本批擦除的 OSD。
                    erased_holders.push_back(loc.osd_num);
                else
                    // 其余位置仍作为带墓碑对象的状态登记。
                    new_set.push_back(loc);
            }
            // mark_object() derives the class from the set and would drop the
            // OBJ_TOMB registration, so re-register the record set directly
            // 暂不报告中间状态，先解除包含旧副本的那份登记。
            remove_object_from_state(oid, &op->state, pg, false);
            // 释放本轮持有的旧位置表引用。
            deref_object_state(pg, &op->state, true);
            // 补回摘除旧登记时扣减的全局墓碑计数。
            this->tombstone_objects++;
            // 显式保留 OBJ_TOMB 分类，让后续读和恢复继续识别删除记录。
            op->state = pg.add_object_to_state(oid, OBJ_TOMB, new_set);
            // 固定新登记直到本轮收尾，替代已经释放的旧引用。
            op->state->ref_count++;
            // 位置表替换完成后再报告 PG 的最终状态。
            report_pg_state(pg);
            // 已从新位置表移除的持有者也必须收到同步请求。
            for (osd_num_t holder_osd: erased_holders)
            {
                // The sync cycle has to flush the journals carrying the erasures
                // 将实际执行擦除的成员加入脏 OSD 集合。
                this->dirty_osds.insert(holder_osd);
            }
            // 让下一批同步覆盖这次旧副本清理所在的 PG。
            dirty_pgs.insert(pgn);
            // 分配新的等待序号，先前覆盖墓碑写入的同步不足以覆盖本批擦除。
            pg.unsynced_deletes[oid] = ++sync_del_seq;
            // 本轮先释放队首，待同步水位达标后由恢复扫描重新选取。
            goto finish;
        }
        // Now erase tombstone records themselves.
        // 无需等待旧副本同步时，开始构造墓碑记录的删除目标。
        bool rep = pg.scheme == POOL_SCHEME_REPLICATED;
        // 上一批回调已经结束，清空子操作记录供最后一批使用。
        op->subops.clear();
        // 墓碑擦除单独计数，不能沿用旧副本批的完成数。
        op->subops_done = op->subops_failed = 0;
        // 重新计算本轮应等待的墓碑删除应答数。
        op->subops_expected = 0;
        // 在派发前遍历位置表，统计仍标记为墓碑的成员。
        for (auto & loc : op->state->osd_set)
        {
            // 只有 LOC_TOMB 位置才属于最后一批擦除。
            if (loc.loc_bad & LOC_TOMB)
                op->subops_expected++;
        }
        // 最后一批回齐时从状态 4 进入注销路径。
        cur_op->op_data->st = 4;
        // 按刚才计数的位置逐一发送普通删除。
        for (auto & loc : op->state->osd_set)
        {
            // 跳过没有墓碑标记的位置，保持派发数量与预期一致。
            if (loc.loc_bad & LOC_TOMB)
            {
                // 用该记录所在的角色构造成员实际持有的分片键。
                object_id chunk = { .inode = oid.inode, .stripe = oid.stripe | (rep ? 0 : loc.role) };
                // 删除不高于探测版本的墓碑，避免误删后来重建的对象。
                submit_forget_subop(chunk, op->tomb_ver, loc.osd_num, op);
            }
        }
        // 没有墓碑目标时主动推进，避免等待不存在的回调。
        if (op->subops_expected == 0)
        {
            // 通过入口再次验证登记仍有效，随后进入状态 4。
            continue_primary_forget(cur_op);
        }
        // 本层不再使用恢复任务，空批递归可能已完成并释放它。
        return;
    }
resume_4:
    {
        // Everything landed: stale copies erased, records erased - the armed
        // recorded-deletion state can finally go
        // 最后一批已经通过入口失败检查，允许移除逻辑墓碑登记。
        forget = true;
    }
finish:
    {
        // 只有获准注销且仍持有对应状态时才修改对象表和总数。
        if (forget && op->state)
        {
            // Everything is erased, but maybe not synced yet.
            // 非全即时提交下，最后一批删除仍要纳入后续同步。
            if (immediate_commit != IMMEDIATE_ALL)
            {
                // 按当前 PG 布局收集需要同步的成员。
                for (auto & chunk: pg.cur_loc_set)
                {
                    // 标记该成员可能存在尚未持久化的墓碑擦除。
                    this->dirty_osds.insert(chunk.osd_num);
                }
                // 同时记录对应 PG，供后续同步处理版本下限。
                dirty_pgs.insert({ .pool_id = pg.pool_id, .pg_num = pg.pg_num });
            }
            // 注销前最后一次查找对象当前的墓碑登记。
            auto sit2 = pg.tomb_objects.find(oid);
            // 确认即将摘除的仍是本轮持有的状态，不能删除后来的替换项。
            assert(sit2 != pg.tomb_objects.end() && sit2->second == op->state);
            // 从墓碑表摘除对象，清理等待序号并按需报告 PG 状态变化。
            remove_object_from_state(oid, &op->state, pg, true);
            // The object stops existing also as a tombstone head - it leaves total_count
            // 逻辑墓碑头也已注销，PG 对象总数到此才减少。
            pg.total_count--;
        }
        // 成功、失败和等待同步的出口都要归还本轮取得的状态引用。
        if (op->state)
        {
            // 解除固定，只有既无对象登记又无引用的共享状态才可回收。
            deref_object_state(pg, &op->state, true);
        }
        // 本轮未注销且 PG 仍活动时，安排恢复循环重新检查墓碑。
        if (!forget && (pg.state & PG_ACTIVE))
        {
            // Something failed - retry tombstone cleanup from the event loop
            // 重置墓碑扫描的 PG 游标，避免遗漏更早位置的待重试任务。
            recovery_last_pg[OSD_REC_TOMBSTONE] = {};
            // 对象游标也从头开始，等待同步的对象仍会受水位检查。
            recovery_last_oid[OSD_REC_TOMBSTONE] = {};
            // 保留其他事件标志并重新开启恢复调度。
            peering_state = peering_state | OSD_RECOVERING;
        }
        // Release write_queue and continue other operations
        // 在内部完成回调销毁请求之前，先保存可运行的下一项。
        osd_op_t *next_op = NULL;
        // 查找当前对象的写队首，准备解除本次清理占用。
        auto wit = pg.write_queue.find(oid);
        // 队首仍是本次清理时才允许摘除它。
        if (wit != pg.write_queue.end() && wit->second == cur_op)
        {
            // 删除当前队项后继续检查相邻的等待请求。
            pg.write_queue.erase(wit++);
            // 同一对象的后继才由这次清理负责唤醒。
            if (wit != pg.write_queue.end() && wit->first == oid)
                next_op = wit->second;
        }
        // 清理结束时若 PG 已失活，不能让旧队列继续修改对象。
        if (next_op && !(pg.state & PG_ACTIVE))
        {
            // PG is not active anymore, drop other ops with EPIPE
            // 从后继开始取消同对象排队请求，统一返回 EPIPE。
            pg_cancel_write_queue(pg, next_op, oid, -EPIPE);
            // 取消过程已完成这些请求，禁止稍后再次调度该指针。
            next_op = NULL;
        }
        // 清除恢复任务保存的状态指针，结束本轮对位置表的使用。
        op->state = NULL;
        // finish_op balances pg.inflight (op_data->pg), frees the op_data block
        // and runs the callback, which deletes osd_op_t and osd_recovery_op_t,
        // so neither of them may be touched below this line
        // 零表示内部任务本轮结束，回调会销毁请求和恢复表项，未注销对象仍可重试。
        finish_op(cur_op, 0);
        // 此后仅使用预先保存的后继，不再访问已释放的恢复任务。
        if (next_op)
            // 按后继请求类型恢复被本轮清理阻塞的操作。
            pg_continue_queued_op(next_op);
        return;
    }
}

// 根据保留布局和已知位置生成删除清单，整对象删除还会补查所有当前成员。
void osd_t::submit_primary_del_subops(osd_op_t *cur_op, osd_num_t *cur_set, uint64_t set_size, pg_osd_set_t & loc_set, bool as_tombstone)
{
    // 从父操作取得逻辑对象、所属 PG 和本次删除使用的版本。
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 复制池位置无顺序，纠删码池的成员必须和分片角色一一对应。
    bool rep = op_data->pg->scheme == POOL_SCHEME_REPLICATED;
    // A primary delete (cur_set == NULL) also has to clear copies the object state
    // doesn't know about: peering drops copies of a *current* role owner that lag
    // behind target, so they are invisible to object_state, never deleted, and they
    // resurrect old bytes under a recreated object (blockstore read-merge walks every
    // version below the newest one). Deleting from every live member is safe: a
    // delete of an absent copy is a 0 no-op.
    // 仅整对象删除额外预留每个当前角色一个目标，写后清理只检查旧位置。
    int n_extra_roles = cur_set || !op_data->pg ? 0 : op_data->pg->pg_size;
    // 临时数组最多容纳全部已知位置和补入的当前角色。
    obj_ver_osd_t extra_chunks[loc_set.size() + (size_t)n_extra_roles];
    // 仅数组前面已填充的元素会被提交，计数单位为分片目标数。
    int chunks_to_del = 0;
    // 遍历调用方给出的旧对象位置或 PG 默认位置。
    for (auto & chunk: loc_set)
    {
        // A hole in the set (osd_num 0) owns nothing to delete
        // OSD 编号为零表示空位，无需派发网络请求。
        if (chunk.osd_num == 0)
            continue;
        // ordered comparison for EC/XOR, unordered for replicated pools
        // 无保留集合时全部删除，否则仅删除已不属于新布局的副本或角色。
        if (!cur_set || (rep
            ? !contains_osd(cur_set, set_size, chunk.osd_num)
            : (chunk.osd_num != cur_set[chunk.role])))
        {
            // 追加一个实际删除目标，记录持有者、分片 ID 和版本限制。
            extra_chunks[chunks_to_del++] = (obj_ver_osd_t){
                .osd_num = chunk.osd_num,
                .oid = {
                    .inode = op_data->oid.inode,
                    // 复制池直接使用条带起点，纠删码池在低位附加旧角色。
                    .stripe = op_data->oid.stripe | (rep ? 0 : chunk.role),
                },
                // Same version as write
                // 复用父操作确定的版本，写后清理也不能越过该版本。
                .version = op_data->fact_ver,
            };
        }
    }
    // 整对象删除不能只信旧状态表，还要覆盖当前成员可能隐藏的落后副本。
    if (!cur_set && op_data->pg)
    {
        // 从 PG 实际当前集合读取每个角色的持有者。
        pg_t & pg = *op_data->pg;
        // 按角色下标枚举当前布局，逐项补查第一轮遗漏的位置。
        for (int role = 0; role < (int)pg.cur_set.size(); role++)
        {
            // 当前角色尚未分配成员时，没有可补发的目标。
            if (pg.cur_set[role] == 0)
            {
                continue;
            }
            // 构造当前角色的实际分片 ID，供去重及最终派发使用。
            object_id role_oid = {
                .inode = op_data->oid.inode,
                // 复制池不同下标仍对应同一个对象键，纠删码池则区分角色。
                .stripe = op_data->oid.stripe | (rep ? 0 : (uint64_t)role),
            };
            // 查找结束后用下标是否到达已填数量判断是否命中。
            int j;
            // 检查已收集的全部目标，避免同一位置收到两次删除。
            for (j = 0; j < chunks_to_del; j++)
            {
                // 只有持有者和分片键同时相同才能合并，不能仅按 OSD 去重。
                if (extra_chunks[j].osd_num == pg.cur_set[role] &&
                    extra_chunks[j].oid == role_oid)
                {
                    // 已有相同目标，无需继续扫描或追加。
                    break;
                }
            }
            // 扫完清单仍无匹配，说明当前角色尚未纳入删除。
            if (j >= chunks_to_del)
            {
                // 补发到当前持有者，即使旧状态表没有记载该副本。
                extra_chunks[chunks_to_del++] = (obj_ver_osd_t){
                    .osd_num = pg.cur_set[role],
                    .oid = role_oid,
                    // 补入目标与原清单使用同一删除版本。
                    .version = op_data->fact_ver,
                };
            }
        }
    }
    // 将有效目标数和墓碑模式交给批量派发器，临时清单无需跨回调保留。
    submit_primary_del_batch(cur_op, extra_chunks, chunks_to_del, as_tombstone);
}

// 将删除清单复制到父操作持有的子请求数组，并统一汇合本地与远端结果。
void osd_t::submit_primary_del_batch(osd_op_t *cur_op, obj_ver_osd_t *chunks_to_delete, int chunks_to_delete_count, bool as_tombstone)
{
    // 父操作上下文负责保存本批数组和完成计数。
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 上一批结果已由调用方消费，派发新批前释放旧子操作数组。
    free_op_subops(op_data);
    // 每个清单元素对应一个应答，按目标个数设置本批完成门槛。
    op_data->n_subops = chunks_to_delete_count;
    // 清零成功数、失败数和聚合错误码，避免沿用上一阶段结果。
    op_data->done = op_data->errors = op_data->errcode = 0;
    // 空清单不会产生回调，调用方依据 n_subops 直接推进。
    if (op_data->n_subops <= 0)
    {
        return;
    }
    // 按目标总数一次分配，回调期间各子操作地址保持稳定。
    osd_op_t *subops = new osd_op_t[chunks_to_delete_count];
    // 数组归父操作管理，部分成功时还要逐项读取原请求和应答。
    op_data->subops = subops;
    // 逐个复制清单内容并派发，使调用方的临时目标数组可以及时释放。
    for (int i = 0; i < chunks_to_delete_count; i++)
    {
        // 当前元素指定目标 OSD、实际分片键及本次操作版本。
        auto & chunk = chunks_to_delete[i];
        // 本机分片直接走块存储，其他成员走二级 OSD 协议。
        if (chunk.osd_num == this->osd_num)
        {
            clock_gettime(CLOCK_REALTIME, &subops[i].tv_begin);
            // 本地完成适配器从 op_type 取回父操作指针。
            subops[i].op_type = (uint64_t)cur_op;
            // 保留持有者编号，部分失败时据此重建对象位置表。
            subops[i].osd_num = chunk.osd_num;
            // 本地请求也填充二级删除字段，使结果分析无需区分提交路径。
            subops[i].req.sec_del.oid = chunk.oid;
            // 保存派发时的版本，与实际块存储请求使用同一限制。
            subops[i].req.sec_del.version = chunk.version;
            // 为该位置创建异步块存储操作，由本地完成适配器回收。
            subops[i].bs_op = new blockstore_op_t({
                // true 写入带版本的缺失记录，false 执行普通删除。
                .opcode = (uint64_t)(as_tombstone ? BS_OP_TOMBSTONE : BS_OP_DELETE),
                // 捕获数组中当前子操作的固定地址，回调时关联原派发位置。
                .callback = [subop = &subops[i], this](blockstore_op_t *bs_subop)
                {
                    // 转换本地返回值并释放块存储请求，再计入父操作的批次结果。
                    handle_primary_bs_subop(subop);
                },
                { {
                    // 块存储按包含角色的对象键找到本地版本链。
                    .oid = chunk.oid,
                    // 同一字段在墓碑模式指定记录版本，在普通删除模式限制擦除上界。
                    .version = chunk.version,
                } },
            });
            // 入队后等待块存储回调，不能在提交时增加成功数。
            bs->enqueue_op(subops[i].bs_op);
        }
        else
        {
            // 远端子操作按出站消息发送，父操作由回调显式捕获。
            subops[i].op_type = OSD_OP_OUT;
            // 二级删除报文携带实际分片键、操作版本和流量分类。
            subops[i].req = (osd_any_op_t){ .sec_del = {
                .header = {
                    .magic = SECONDARY_OSD_OP_MAGIC,
                    // 与本地操作模式对应，区分写入墓碑和擦除已有版本。
                    .opcode = (uint64_t)(as_tombstone ? OSD_OP_SEC_TOMBSTONE : OSD_OP_SEC_DELETE),
                },
                // 远端直接使用已编码角色的分片键，无需重新映射逻辑对象。
                .oid = chunk.oid,
                // 保持各成员使用同一批次确定的版本语义。
                .version = chunk.version,
                // 仅内部发起且非巡检的请求携带恢复标志。
                .flags = cur_op->client_id == SELF_CLIENT && cur_op->req.hdr.opcode != OSD_OP_SCRUB ? OSD_OP_RECOVERY_RELATED : 0,
            } };
            // 应答或发送失败时直接回到原父操作的公共完成路径。
            subops[i].callback = [cur_op, this](osd_op_t *subop)
            {
                // 累计成功和失败，收齐全部目标后按父操作码推进相应状态机。
                handle_primary_subop(subop, cur_op);
            };
            // 提交到指定 OSD，连接缺失时也由提交路径安排错误回调。
            submit_to_osd(&subops[i], chunk.osd_num);
        }
    }
}
