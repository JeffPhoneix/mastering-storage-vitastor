// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "osd_primary.h"
#include "allocator.h"

// 判断该逻辑对象是否还有分片等待回滚或稳定化。
static bool has_flush_actions(pg_t & pg, const object_id & oid)
{
    // 从对象起点和最小 OSD 编号开始找，覆盖这个对象的所有分片位置。
    auto act_it = pg.flush_actions.lower_bound((obj_piece_id_t){
        .oid = oid,
        .osd_num = 0,
    });
    // 下界可能已落到下一个对象，须同时核对 inode 和去掉角色位的条带起点。
    return act_it != pg.flush_actions.end() &&
        act_it->first.oid.inode == oid.inode &&
        (act_it->first.oid.stripe & ~STRIPE_MASK) == oid.stripe;
}

// 将修改请求登记到同对象队列，只有可以立即执行的队首返回 true。
bool osd_t::check_write_queue(osd_op_t *cur_op, pg_t & pg)
{
    // 请求准备阶段已经算出不含分片角色的对象号。
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 先记下入队后的恢复点，唤醒时跳过排队检查，避免重复插入。
    op_data->st = 1;
    // First check if PG is not active anymore
    // PG 已失去活跃资格时，不能再按原成员集合发起修改。
    if (!(pg.state & PG_ACTIVE))
    {
        // 以断链错误结束请求，只有它仍是队首时才连同其后继一起取消。
        pg_cancel_write_queue(pg, cur_op, op_data->oid, -EPIPE);
        return false;
    }
    // Check if actions are pending for this object: uncommitted flushes. A
    // running tombstone cleanup needs no special marker: it is an operation
    // in this very queue, so the collision check below parks writers behind it
    // PG 有未收敛版本时再查具体对象，其他对象仍可独立推进。
    if ((pg.state & PG_HAS_UNCLEAN) && has_flush_actions(pg, op_data->oid))
    {
        // 即使是这个对象的首个请求，也要等旧版本处理完成后再选读源。
        pg.write_queue.emplace(op_data->oid, cur_op);
        return false;
    }
    // Check if there are other write requests to the same object
    // 查找同对象正在执行或等待的首项，写、删除和墓碑清理共用这条队列。
    auto vo_it = pg.write_queue.find(op_data->oid);
    // 已有前序操作时，当前请求还不能确定应该读取哪个版本。
    if (vo_it != pg.write_queue.end())
    {
        // 追加到同键请求之后，由前序操作结束时按操作码唤醒。
        pg.write_queue.emplace(op_data->oid, cur_op);
        return false;
    }
    // 可立即执行的请求也占住队首，直到异步写入和必要的收尾全部结束。
    pg.write_queue.emplace(op_data->oid, cur_op);
    return true;
}

// Fail operations waiting for flush_actions at the head of the write queue (see
// check_write_queue): they are only continued by a successful flush of an active PG
// PG 停止或重新配对时，取消依赖旧版本处理才能启动的对象队列。
void osd_t::pg_cancel_flush_waiting_ops(pg_t & pg)
{
    // 没有待处理的旧版本，就没有依赖这类完成通知的队首。
    if (!pg.flush_actions.size())
    {
        return;
    }
    // 先保存对象号和队首指针，避免结束请求时的回调改变正在遍历的队列。
    std::vector<std::pair<object_id, osd_op_t*>> waiting;
    // 每轮直接跳到下一个对象，同一对象只需检查一次队首。
    for (auto it = pg.write_queue.begin(); it != pg.write_queue.end(); it = pg.write_queue.upper_bound(it->first))
    {
        // 只选仍有分片动作的对象，其他在途操作沿自己的完成路径退出。
        if (has_flush_actions(pg, it->first))
        {
            // 同时保留当前首项身份，取消时可识别已经更换的队首。
            waiting.push_back(*it);
        }
    }
    // 扫描结束后逐个对象取消，此时可以安全地从原队列摘除请求。
    for (auto & w: waiting)
    {
        // 队首仍匹配时整组返回 EPIPE，避免后继永远等不到唤醒。
        pg_cancel_write_queue(pg, w.second, w.first, -EPIPE);
    }
}

// 推进一次主 OSD 写入，从同对象排队、读改写到副本确认和最终应答。
void osd_t::continue_primary_write(osd_op_t *cur_op)
{
    // 首次进入才校验请求、定位 PG 并划分分片，准备失败时已向上游交回错误。
    if (!cur_op->op_data && !prepare_primary_rw(cur_op))
    {
        return;
    }
    // 分片缓冲、版本和各批子操作结果都保存在跨回调存活的请求上下文中。
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // Set when the head is a recorded deletion; only paths that run retry_1
    // read it, and retry_1 always assigns it first
    // 本轮若以墓碑为对象头，未被新写覆盖的旧内容按零处理。
    int tomb_head;
    // 准备阶段已增加该 PG 的在途计数，最终由 finish_op 归还。
    auto & pg = *cur_op->op_data->pg;
    // 排队结束后重新查对象位置，前一个请求可能已经迁移了副本。
    if (op_data->st == 1)      goto resume_1;
    // 状态 2 保持在旧数据或版本查询的等待点。
    else if (op_data->st == 2) goto resume_2;
    // 读批次收齐后从状态 3 检查错误和实际版本。
    else if (op_data->st == 3) goto resume_3;
    // 状态 4 等待当前写集合的回执，不能再次分配版本。
    else if (op_data->st == 4) goto resume_4;
    // 写批次收齐后从状态 5 判断是否需要补偿部分成功的写入。
    else if (op_data->st == 5) goto resume_5;
    // 状态 6 交回稳定化逻辑识别已提交的批次。
    else if (op_data->st == 6) goto resume_6;
    // 状态 7 表示稳定化已回调，可以回收版本列表并检查结果。
    else if (op_data->st == 7) goto resume_7;
    // 状态 8 保持等待旧位置删除，不再重复提交删除请求。
    else if (op_data->st == 8) goto resume_8;
    // 状态 9 检查额外副本删除是否成功。
    else if (op_data->st == 9) goto resume_9;
    // PG 历史更新唤醒状态 10，沿用已分配版本并重新检查 epoch。
    else if (op_data->st == 10) goto resume_10;
    // 状态 11 等待编码分片回滚，保留原写入失败的信息。
    else if (op_data->st == 11) goto resume_11;
    // 状态 12 回收回滚参数并进入写失败收尾。
    else if (op_data->st == 12) goto resume_12;
    // 没有命中任何恢复点时，只允许尚未入队的新请求继续。
    assert(op_data->st == 0);
    // 返回 false 时请求可能已被取消，也可能等候唤醒，两种情况都不能继续发读。
    if (!check_write_queue(cur_op, pg))
    {
        return;
    }
resume_1:
    // Determine blocks to read and write
    // Missing chunks are allowed to be overwritten even in incomplete objects
    // FIXME: Allow to do small writes to the old (degraded/misplaced) OSD set for lower performance impact
    // 暂存请求原先持有的状态，查到新位置后再决定是否转移引用。
    pg_osd_set_state_t *old_state;
    old_state = op_data->object_state;
    // 异常对象从记录的可读位置取旧数据，普通对象直接使用当前 PG 集合。
    op_data->prev_set = get_object_osd_set(pg, op_data->oid, &op_data->object_state);
    // 仅在状态身份变化时调整引用，避免重复持有同一条共享记录。
    if (op_data->object_state != old_state)
    {
        // 原来持有异常状态时，先放弃本请求对旧位置记录的引用。
        if (old_state)
            // 对象和在途请求都不再引用旧记录时，允许从状态字典回收。
            deref_object_state(pg, &old_state, true);
        // 普通对象没有单独的状态记录，无需增加引用。
        if (op_data->object_state)
        {
            // Protect object_state from being freed by a parallel read operation changing it
            // 保留读源和旧位置清单，直到后续写入或错误收尾不再使用它们。
            op_data->object_state->ref_count++;
        }
    }
retry_1:
    // A recorded deletion is its own head: the state cache (kept current by
    // peering adoption and by every settled write) already holds the exact
    // version that any write over it must land above
    // 每次换读源重试都重新判断墓碑，决定是否需要实际读取旧数据。
    tomb_head = op_data->object_state && (op_data->object_state->state & OBJ_TOMB);
    // 清除上一轮允许对象缺失的标记，按本轮对象状态重新授权。
    op_data->flags &= ~(uint32_t)OP_DATA_ENOENT_OK;
    // 副本内容相同，共用一个数据范围，无须为各成员分别计算校验片。
    if (pg.scheme == POOL_SCHEME_REPLICATED)
    {
        // Simplified algorithm
        // 初始写范围取请求在块内的字节区间，结束位置不包含在内。
        op_data->stripes[0].write_start = op_data->stripes[0].req_start;
        op_data->stripes[0].write_end = op_data->stripes[0].req_end;
        // 未扩成恢复写之前直接引用请求携带的数据。
        op_data->stripes[0].write_buf = cur_op->buf;
        // 使用独立旧读集合且未整块覆盖时，新位置还需要请求范围之外的旧字节。
        if (pg.cur_set.data() != op_data->prev_set && (op_data->stripes[0].write_start != 0 ||
            op_data->stripes[0].write_end != bs_block_size))
        {
            // 不完整对象没有可信的整块底本，局部覆盖无法补齐其余内容。
            if (op_data->object_state->state & OBJ_INCOMPLETE)
            {
                // Refuse partial overwrite of an incomplete (corrupted) object
                // 拒绝本次写入并保留队列后继尝试整块覆盖的机会。
                cur_op->reply.hdr.retval = -EIO;
                goto continue_others;
            }
            // Object is degraded/misplaced and will be moved to <write_osd_set>
            // 将旧数据读取扩大到整个块，后面在这份底本上覆盖请求字节。
            op_data->stripes[0].read_start = 0;
            op_data->stripes[0].read_end = bs_block_size;
            // 重试前必须已释放上一轮的恢复缓冲。
            assert(!cur_op->rmw_buf);
            // 请求持有对齐的整块缓冲，分片读描述直接指向同一块内存。
            cur_op->rmw_buf = op_data->stripes[0].read_buf = memalign_or_die(MEM_ALIGNMENT, bs_block_size);
        }
    }
    else
    {
        // 编码池重新规划前不能遗留上一轮分配的读改写缓冲。
        assert(!cur_op->rmw_buf);
        // 按新旧角色位置、数据片数和块大小规划读写区间，墓碑允许缺片按零补齐。
        cur_op->rmw_buf = calc_rmw(cur_op->buf, op_data->stripes, op_data->prev_set,
            pg.pg_size, pg.pg_data_size, pg.pg_cursize, pg.cur_set.data(), bs_block_size, clean_entry_bitmap_size,
            tomb_head);
        // 返回空指针表示现有分片不足以完成这次读改写。
        if (!cur_op->rmw_buf)
        {
            // Refuse partial overwrite of an incomplete object
            // 无法还原所需旧内容时，在提交任何新版本之前返回 EIO。
            cur_op->reply.hdr.retval = -EIO;
            goto continue_others;
        }
    }
    // 没有单独状态记录的对象可能尚未创建，允许读到无记录的缺失。
    if (!op_data->object_state)
    {
        // 读回调可将 ENOENT 解释为版本零，后续仍要进行适用的版本检查。
        op_data->flags |= OP_DATA_ENOENT_OK;
    }
    // 墓碑已经证明旧内容为空，重建时只需向成员核实删除版本。
    if (tomb_head)
    {
        // For a tombstone, only check 1 PG member to read version and NEVER read data
        // 逐个检查本次规划出的数据片和校验片，填好原本需要读回的范围。
        for (int role = 0; role < op_data->stripe_count; role++)
        {
            // 只修改当前角色的读缓冲和缺失标记，保留请求提供的新数据。
            osd_rmw_stripe_t *sl = &op_data->stripes[role];
            // 没有数据缓冲或读区间为空的角色不需要填零。
            if (sl->read_buf && sl->read_start < sl->read_end)
            {
                // 缓冲首地址对应计划读区间的起点，只清零该区间的字节数。
                memset(sl->read_buf, 0, sl->read_end - sl->read_start);
                // 告知后续校验计算，这部分零值来自已记录的删除。
                sl->not_exists = true;
            }
        }
        // 用负值区分尚未找到成员和已经选中角色零。
        int chosen = -1;
        // 扫描旧集合的全部角色，即使已有远端候选也继续寻找本机。
        for (int role = 0; role < pg.pg_size; role++)
        {
            // 本机可以替换先前候选，远端只取第一个非零位置。
            if (op_data->prev_set[role] == this->osd_num || op_data->prev_set[role] != 0 && chosen == -1)
                chosen = role;
        }
        // 进入墓碑版本查询的前提是旧集合至少提供一个可选成员。
        assert(chosen >= 0);
        // 实际版本由这一次查询的回执重新填入。
        op_data->fact_ver = 0;
        // 单独构造查询批次前先释放上一批已经完成的子操作。
        free_op_subops(op_data);
        // 清空上一轮成功、失败、断连和错误码，避免提前满足完成条件。
        op_data->done = op_data->errors = op_data->drops = op_data->errcode = 0;
        // 本轮只等待一个成员返回版本，子操作数组也只分配一项。
        op_data->n_subops = 1;
        op_data->subops = new osd_op_t[1];
        // 临时分片只指定目标和角色，其余字段置零形成零长度读。
        osd_rmw_stripe_t lookup_stripe = (osd_rmw_stripe_t){
            .osd_num = op_data->prev_set[chosen],
            .role = chosen,
        };
        // 查询最新版本，末尾的 false 禁止异步子操作保存栈上分片指针。
        submit_primary_subop(cur_op, &op_data->subops[0], &lookup_stripe, false, op_data->oid.inode, UINT64_MAX, false);
    }
    else
    {
        // 从旧集合读取计划范围，若没有数据可读则尝试选一个成员只查最新版本。
        submit_primary_subops(SUBMIT_RMW_READ, UINT64_MAX, op_data->prev_set, cur_op);
    }
resume_2:
    // 有子操作时交给回调汇总，无可用成员时直接检查提交阶段记录的错误。
    if (op_data->n_subops > 0)
    {
        // 最后一份读回执会把状态从 2 推到 3，再次进入本函数。
        op_data->st = 2;
        return;
    }
resume_3:
    // 先处理整批旧数据读取的失败，不能用不完整的结果做版本比较。
    if (op_data->errors > 0)
    {
        // 只对介质读错或校验错误尝试修正可读位置并重读。
        if (op_data->errcode == -EIO || op_data->errcode == -EDOM)
        {
            // Mark object corrupted and retry
            // 依据各角色的缺失和读错标记更新位置记录，同时为请求保留新状态引用。
            pg_osd_set_state_t *new_object_state = mark_object_corrupted(pg, op_data->oid, op_data->object_state, op_data->stripes, true);
            // 读源状态没有变化时停止重试，避免反复读取同一批坏分片。
            if (new_object_state != op_data->object_state)
            {
                // 接收标记函数返回的状态，下一轮用它重新判断缺片和墓碑。
                op_data->object_state = new_object_state;
                // 新状态给出替代读源，恢复为普通对象时改用 PG 当前集合。
                op_data->prev_set = op_data->object_state ? op_data->object_state->read_target.data() : pg.cur_set.data();
                // 上轮若分配了恢复区，必须在重新规划各片范围之前释放。
                if (cur_op->rmw_buf)
                {
                    // 释放整块或编码读改写缓冲，随后清除持有指针。
                    free(cur_op->rmw_buf);
                    cur_op->rmw_buf = NULL;
                }
                // A retry of a mark-corrupted round must not carry the marks and counters of
                // the failed one: a stale not_exists would erase a chunk that answers fine now
                // 逐片丢弃失败轮次的读结果，保留原始请求区间供重新规划。
                for (int role = 0; role < op_data->stripe_count; role++)
                {
                    // 新读源独立报告读错和缺失，不能沿用旧位置的判断。
                    op_data->stripes[role].read_error = false;
                    op_data->stripes[role].not_exists = false;
                    // calc_rmw re-plans missing too: a stale flag would make the RS
                    // decoder rebuild a row that this round reads or zeroes as a fact
                    // 让下一轮按实际可读集合重新决定哪些角色需要解码恢复。
                    op_data->stripes[role].missing = false;
                    // 清掉旧目标编号，避免把新一轮结果归到原成员。
                    op_data->stripes[role].osd_num = 0;
                    // Drop the previous round's read plan too: its buffer is freed below
                    // when the state changed, and the dispatch below recomputes everything
                    // 旧区间和缓冲地址一起失效，下一轮可能根本不读这个角色。
                    op_data->stripes[role].read_start = 0;
                    op_data->stripes[role].read_end = 0;
                    op_data->stripes[role].read_buf = NULL;
                }
                // 保持队首身份，用刚取得的状态重做读改写计划。
                goto retry_1;
            }
        }
        // 错误不可重试或没有替代读源时，将汇总错误交给本次请求。
        cur_op->reply.hdr.retval = op_data->errcode;
        goto continue_others;
    }
    // 等待旧数据期间 PG 可能已停止或重新配对，写入前重新检查资格。
    if (!(pg.state & PG_ACTIVE))
    {
        // 原读结果已不能作为写入依据，取消匹配的同对象队列。
        pg_cancel_write_queue(pg, cur_op, op_data->oid, -EPIPE);
        return;
    }
    // Check CAS version
    // 请求版本为零时无条件写，否则只接受实际旧版本恰好为请求版本减一。
    if (cur_op->req.rw.version && op_data->fact_ver != (cur_op->req.rw.version-1))
    {
        // 条件写冲突用 EINTR 返回，不分配新版本也不提交副本写。
        cur_op->reply.hdr.retval = -EINTR;
        // 把读到的版本交给调用者，供其判断是否重新发起条件写。
        cur_op->reply.rw.version = op_data->fact_ver;
        goto continue_others;
    }
    // 副本池只需合并一份数据和位图，所有目标共享写入内容。
    if (pg.scheme == POOL_SCHEME_REPLICATED)
    {
        // Set bitmap bits
        // 在扩大恢复写范围前按用户实际覆盖的字节设置位图，保留其余区域原有标记。
        bitmap_set(op_data->stripes[0].bmp_buf, op_data->stripes[0].write_start,
            op_data->stripes[0].write_end-op_data->stripes[0].write_start, bs_bitmap_granularity);
        // Possibly copy new data from the request into the recovery buffer
        // 对应前面的整块预读分支，将局部新内容合并到旧块后再迁移。
        if (pg.cur_set.data() != op_data->prev_set && (op_data->stripes[0].write_start != 0 ||
            op_data->stripes[0].write_end != bs_block_size))
        {
            // 零长度恢复请求没有用户字节可复制，直接复用读回的整块。
            if (op_data->stripes[0].req_end > op_data->stripes[0].req_start)
            {
                // 按块内起始偏移覆盖请求区间，首尾未修改的旧数据保持不变。
                memcpy(
                    (uint8_t*)op_data->stripes[0].read_buf + op_data->stripes[0].req_start,
                    op_data->stripes[0].write_buf,
                    op_data->stripes[0].req_end - op_data->stripes[0].req_start
                );
            }
            // 后续副本写改用合并后的缓冲，并把实际提交范围扩大为整块。
            op_data->stripes[0].write_buf = op_data->stripes[0].read_buf;
            op_data->stripes[0].write_start = 0;
            op_data->stripes[0].write_end = bs_block_size;
        }
    }
    else
    {
        // For EC/XOR pools, save version override to make it impossible
        // for parallel reads to read different versions of data and parity
        // 编码分片尚未全部写完时，让并行读继续选择本轮读到的旧版本。
        pg.ver_override[op_data->oid] = op_data->fact_ver;
        // Recover missing stripes, calculate parity
        // 单异或校验和通用纠删码使用不同的恢复与编码算法。
        if (pg.scheme == POOL_SCHEME_XOR)
        {
            // 结合旧读源和新目标恢复所需数据，生成异或校验内容及位图。
            calc_rmw_parity_xor(op_data->stripes, pg.pg_size, op_data->prev_set, pg.cur_set.data(), bs_block_size, clean_entry_bitmap_size);
        }
        // 通用纠删码还需要数据角色数来区分数据片和校验片。
        else if (pg.scheme == POOL_SCHEME_EC)
        {
            // 按编码布局重建缺失范围并填充需要提交的各校验片。
            calc_rmw_parity_ec(op_data->stripes, pg.pg_size, pg.pg_data_size, op_data->prev_set, pg.cur_set.data(), bs_block_size, clean_entry_bitmap_size);
        }
    }
    // Allocate a version and send writes
    // 保存写前实际版本，并结合删除水位与 PG epoch 分配本次目标版本。
    alloc_write_ver(pg, op_data);
resume_10:
    // 本地 epoch 尚未得到历史配置确认时暂停发写，唤醒后仍需复查。
    if (report_epoch(pg))
    {
        // 保留队首、缓冲和目标版本，等待历史变更钩子按状态 10 找回请求。
        op_data->st = PG_EPOCH_WAIT_STATE;
        return;
    }
    // 等待 epoch 期间 PG 可能失活，不能再向原当前集合提交。
    if (!(pg.state & PG_ACTIVE))
    {
        // 放弃这次写入时先解除为并行读保留的旧版本限制。
        pg.ver_override.erase(op_data->oid);
        // 让同对象排队请求一起得知原 PG 已不可用。
        pg_cancel_write_queue(pg, cur_op, op_data->oid, -EPIPE);
        return;
    }
    // 旧对象允许缺失的例外到此结束，写回执必须按写入规则核对。
    op_data->flags &= ~OP_DATA_ENOENT_OK;
    // 向当前集合的每个非零成员发同一目标版本，未改动角色也可收到零长度写。
    submit_primary_subops(SUBMIT_WRITE, op_data->target_ver, pg.cur_set.data(), cur_op);
resume_4:
    // 已派发的写要等整批回执，无目标时直接进入提交错误检查。
    if (op_data->n_subops > 0)
    {
        // 写回调收齐成功和失败项后将状态从 4 推到 5。
        op_data->st = 4;
        return;
    }
resume_5:
    // 即使已有成员写成功，PG 失活时也不能再按旧布局宣布成功。
    if (!(pg.state & PG_ACTIVE))
    {
        // 撤销本次读版本限制，后续版本判断交给重新配对后的 PG。
        pg.ver_override.erase(op_data->oid);
        // 以 EPIPE 结束当前队列，跳过依赖活跃 PG 的局部补偿。
        pg_cancel_write_queue(pg, cur_op, op_data->oid, -EPIPE);
        return;
    }
    // 任一子写失败都不能按完整写入收尾，先判断是否已有新版本留在部分成员。
    if (op_data->errors > 0)
    {
        // Handle ENOSPC/EAGAIN/EDOM/ERANGE/EIO. If some subops fail, but others succeed,
        // next writes to the same object will also fail because they'll try
        // to overwrite the same version number which will result in EEXIST.
        // To fix it, we should mark the object as degraded for replicas,
        // and rollback successful part updates in case of EC.
        // 只有确有成功项且本批未触发断连时，才在当前布局上补偿部分成功。
        if (op_data->done > 0 && !op_data->drops)
        {
            // 编码分片必须保持版本一致，不能让部分新片与旧片拼成一个对象。
            if (pg.scheme != POOL_SCHEME_REPLICATED)
            {
                // 对仍可达且未标记写错的角色提交回滚，保留到目标版本减一为止。
                submit_primary_rollback_subops(cur_op, pg.cur_set.data());
resume_11:
                // 有可回滚的成员时等待回执，没有目标则直接进入失败收尾。
                if (op_data->n_subops > 0)
                {
                    // 回滚批次完成后从状态 12 继续，避免再次发送回滚。
                    op_data->st = 11;
                    return;
                }
resume_12:
                // 只有实际构造过回滚版本数组的路径才需要回收。
                if (op_data->unstable_writes)
                {
                    // 回滚子操作不再引用这些对象版本，释放数组并清空指针。
                    delete[] op_data->unstable_writes;
                    op_data->unstable_writes = NULL;
                }
                // Ignore ROLLBACK errors - submit_primary_subops will repeer the PG if it fails
            }
            else
            {
                // 更新副本位置记录前清除该对象可能残留的读版本限制。
                pg.ver_override.erase(op_data->oid);
                // 按各副本回执标记落后位置，并纳入已经接收新版本的新位置。
                op_data->object_state = mark_partial_write(pg, cur_op);
            }
        }
        // 所有写失败出口都解除旧版本限制，包括全失败和没有执行补偿的路径。
        pg.ver_override.erase(op_data->oid);
        // 回滚完成也不能把原写入改判为成功，返回当前汇总错误码。
        cur_op->reply.hdr.retval = op_data->errcode;
        goto continue_others;
    }
    // 编码池的写批次成功后，才允许后续读脱离旧版本。
    if (pg.scheme != POOL_SCHEME_REPLICATED)
    {
        // Remove version override just after the write, but before stabilizing
        // 此处已解除读版本限制，后面的稳定化仍可能需要异步等待。
        pg.ver_override.erase(op_data->oid);
    }
    // 写前有异常位置记录时，需要核对旧集合中是否还留下多余分片。
    if (op_data->object_state)
    {
        // Any kind of a non-clean object can have extra chunks, because we don't record objects
        // as degraded & misplaced or incomplete & misplaced at the same time. So try to remove extra chunks
        // 汇总多余副本登记和对象状态移除引起的 PG 标志变化。
        bool changed = false;
        // 只要没有配置全部立即提交，就把旧位置清理交给后续同步流程。
        if (immediate_commit != IMMEDIATE_ALL)
        {
            // We can't remove extra chunks yet if fsyncs are explicit, because
            // new copies may not be committed to stable storage yet
            // We can only remove extra chunks after a successful SYNC for this PG
            // 逐个检查旧状态记录的实际位置，不能只看本次参与读取的成员。
            for (auto & chunk: op_data->object_state->osd_set)
            {
                // Check is the same as in submit_primary_del_subops()
                // 副本只要求成员仍在集合内，编码片还必须由相同角色的目标持有。
                if (pg.scheme == POOL_SCHEME_REPLICATED
                    ? !contains_osd(pg.cur_set.data(), pg.pg_size, chunk.osd_num)
                    : (chunk.osd_num != pg.cur_set[chunk.role]))
                {
                    // 保存旧 OSD、具体分片和写回版本，供同步成功后的删除批次使用。
                    pg.copies_to_delete_after_sync.push_back((obj_ver_osd_t){
                        .osd_num = chunk.osd_num,
                        .oid = {
                            .inode = op_data->oid.inode,
                            // 副本共用角色零，编码分片把角色号编码到条带低位。
                            .stripe = op_data->oid.stripe | (pg.scheme == POOL_SCHEME_REPLICATED ? 0 : chunk.role),
                        },
                        // 删除使用本批写回执确认的版本，避免沿用写前旧版本。
                        .version = op_data->fact_ver,
                    });
                    // 全局待删条目数供同步阶段预留快照空间。
                    copies_to_delete_after_sync_count++;
                }
            }
            // 只在存在待删副本且尚未标记错位时新增 PG 状态变化。
            if (pg.copies_to_delete_after_sync.size() && !(pg.state & PG_HAS_MISPLACED))
            {
                // PG can't be active+clean until extra copies aren't removed, so mark it as PG_HAS_MISPLACED
                // 旧位置尚未清理，暂时保留 PG 的错位标志。
                pg.state |= PG_HAS_MISPLACED;
                changed = true;
                // 将池号和 PG 号加入待上报集合，使控制面能看到错位状态。
                this->pg_state_dirty.insert({ .pool_id = pg.pool_id, .pg_num = pg.pg_num });
            }
        }
        // We must forget the unclean state of the object before deleting it
        // so the next reads don't accidentally read a deleted version
        // And it should be done at the same time as the removal of the version override.
        // 复查并移除仍匹配的旧状态，传 false 将 PG 状态上报合并到下方。
        if (remove_object_from_state(op_data->oid, &op_data->object_state, pg, false))
        {
            // 移除对象导致 PG 标志改变时也要触发本轮上报。
            changed = true;
        }
        // 仅在 PG 可见状态有变化时通知控制面。
        if (changed)
        {
            // 一次报告待删副本和对象状态变化合并后的结果。
            report_pg_state(pg);
        }
        // 这条原有异常对象已按新布局写完，计入干净对象数。
        pg.clean_count++;
    }
resume_6:
resume_7:
    // 清掉上一批的子操作数量，避免将已完成的写误当成待稳定化或待删除请求。
    op_data->n_subops = 0;
    // 按实际写范围和提交策略登记延迟同步，或用状态 6、7 等待当前各位置稳定化。
    if (!remember_unstable_write(cur_op, pg, pg.cur_loc_set, 6))
    {
        // 稳定化仍在进行，保留请求和队首，等最后一份回执重新进入。
        return;
    }
    // 稳定化流程已返回并不保证成功，仍须检查子操作汇总结果。
    if (op_data->errors > 0)
    {
        // 将稳定化错误返回上游，跳过成功计数和即时旧副本清理。
        cur_op->reply.hdr.retval = op_data->errcode;
        goto continue_others;
    }
    // 等待稳定化时若 PG 已失活，就不能继续使用原位置清单删除副本。
    if (!(pg.state & PG_ACTIVE))
    {
        // 取消当前队列，让请求方在有效的 PG 布局下重新决定如何处理。
        pg_cancel_write_queue(pg, cur_op, op_data->oid, -EPIPE);
        return;
    }
    // 用分配新版本前保存的实际版本识别首次创建，墓碑已有非零版本。
    if (op_data->orig_ver == 0)
    {
        // Object is created. A recreation over a tombstone head is not a creation:
        // total_count counts tombstone heads, so the recorded deletion already
        // accounts for the object, and clean_count was bumped by the object_state
        // branch above
        // 首次创建同时增加干净对象数和对象总数。
        pg.clean_count++;
        pg.total_count++;
    }
    // 请求仍持有旧位置记录时，完成恢复记账并按提交策略清理额外副本。
    if (op_data->object_state)
    {
        {
            int recovery_type = op_data->object_state->state & (OBJ_DEGRADED|OBJ_INCOMPLETE) ? 0 : 1;
            recovery_stat[recovery_type].count++;
            if (!recovery_stat[recovery_type].count) // wrapped
            {
                memset(&recovery_print_prev[recovery_type], 0, sizeof(recovery_print_prev[recovery_type]));
                memset(&recovery_stat[recovery_type], 0, sizeof(recovery_stat[recovery_type]));
                recovery_stat[recovery_type].count++;
            }
            for (int role = 0; role < (pg.scheme == POOL_SCHEME_REPLICATED ? 1 : pg.pg_size); role++)
            {
                recovery_stat[recovery_type].bytes += op_data->stripes[role].write_end - op_data->stripes[role].write_start;
            }
            if (!cur_op->tv_end.tv_sec)
            {
                clock_gettime(CLOCK_REALTIME, &cur_op->tv_end);
            }
            uint64_t usec = (
                (cur_op->tv_end.tv_sec - cur_op->tv_begin.tv_sec)*1000000 +
                (cur_op->tv_end.tv_nsec - cur_op->tv_begin.tv_nsec)/1000
            );
            recovery_stat[recovery_type].usec += usec;
        }
        // 只有全部立即提交模式才在本次写应答前直接清理旧位置。
        if (immediate_commit == IMMEDIATE_ALL)
        {
            // 用当前集合过滤旧位置，只向已多余的副本或角色发送删除。
            submit_primary_del_subops(cur_op, pg.cur_set.data(), pg.pg_size, op_data->object_state->osd_set);
        }
        // 删除参数已构造完毕，释放请求持有的旧状态引用，无须等删除回调。
        deref_object_state(pg, &op_data->object_state, true);
        // 只有实际派发了删除子操作，才需要推迟成功应答。
        if (op_data->n_subops > 0)
        {
resume_8:
            // 保持队首等待删除批次，最后一份回执将状态推进到 9。
            op_data->st = 8;
            return;
resume_9:
            // 主数据已写完，但本次要求的旧位置删除仍可能失败。
            if (op_data->errors > 0)
            {
                // 将删除错误交回调用者，不用原请求长度覆盖失败结果。
                cur_op->reply.hdr.retval = op_data->errcode;
                goto continue_others;
            }
        }
    }
    // 成功返回客户端请求的字节数，恢复时额外写入的字节不计入应答。
    cur_op->reply.hdr.retval = cur_op->req.rw.len;
    // 采用写回执确认的实际版本，供调用者后续读取或条件写使用。
    cur_op->reply.rw.version = op_data->fact_ver;
continue_others:
    // 成功和可单独结束的错误共用出队路径，先假定没有同对象后继。
    osd_op_t *next_op = NULL;
    // 重新查当前对象的队首，不能跨异步等待保留旧迭代器。
    auto next_it = pg.write_queue.find(op_data->oid);
    // Remove the operation from queue before calling finish_op so it doesn't see the completed operation in queue
    // 只有仍由本请求占据队首时才能摘除，避免动到新一轮排队的请求。
    if (next_it != pg.write_queue.end() && next_it->second == cur_op)
    {
        // 先移到下一项再擦除当前项，让完成回调看不到已经结束的队首。
        pg.write_queue.erase(next_it++);
        // 相邻项可能属于另一个对象，只有对象号相同才接续执行。
        if (next_it != pg.write_queue.end() && next_it->first == op_data->oid)
            next_op = next_it->second;
    }
    // finish_op would invalidate next_it if it cleared pg.write_queue, but it doesn't do that :)
    // 释放请求上下文和 PG 在途引用，再调用内部回调或将外部应答放入发送队列。
    finish_op(cur_op, cur_op->reply.hdr.retval);
    // 延迟写累计达到阈值或状态变化要求同步时，尝试启动后台同步。
    if (unstable_write_count >= autosync_writes)
    {
        // 从下一批重新累计触发次数，待同步对象仍由脏集合记录。
        unstable_write_count = 0;
        // 已有自动同步在途时不会重复启动，本次请求的应答也不等待它。
        autosync();
    }
    // 当前项确实移交了同对象队首时才需要主动唤醒。
    if (next_op)
    {
        // Continue next operation on the same object
        // 后继可能是读重试、写、删除或墓碑清理，按其操作码恢复对应状态机。
        pg_continue_queued_op(next_op);
    }
}

// PG 历史确认本地 epoch 后，恢复受该版本门槛阻塞的队首和旧版本处理批次。
void osd_t::on_change_pg_history_hook(pool_id_t pool_id, pg_num_t pg_num)
{
    // 按历史变更携带的池号和 PG 号定位本机仍管理的 PG。
    auto pg_it = pgs.find({
        .pool_id = pool_id,
        .pg_num = pg_num,
    });
    // 历史通知到达前 PG 可能已被移除，此时没有本地请求需要唤醒。
    if (pg_it == pgs.end())
    {
        return;
    }
    // 用本地已分配和已确认的 epoch 判断这次通知能否解除等待。
    auto & pg = pg_it->second;
    // 本地确有未确认的 epoch 且配置已追上它时才放行，忽略重复或滞后通知。
    if (pg.epoch > pg.reported_epoch &&
        st_cli->pool_config[pool_id].pg_config[pg_num].epoch >= pg.epoch)
    {
        // 在唤醒请求之前更新确认水位，使恢复后的 report_epoch 能看到新历史。
        pg.reported_epoch = st_cli->pool_config[pool_id].pg_config[pg_num].epoch;
        // 只暂存对象号，执行回调时再查当前队首，避免持有可能失效的操作指针。
        std::vector<object_id> resume_oids;
        // 扫描所有对象的排队项，找出明确等待历史确认的操作。
        for (auto & op: pg.write_queue)
        {
            // 排在其他操作之后或仍等子操作的请求不能被 epoch 通知提前唤醒。
            if (op.second->op_data->st == PG_EPOCH_WAIT_STATE)
            {
                // Run separately to prevent side effects
                // 将唤醒动作延后到扫描结束，避免回调改写正在遍历的队列。
                resume_oids.push_back(op.first);
            }
        }
        // 逐对象恢复，前一个操作可能同步结束并改变后续对象所处的 PG 状态。
        for (auto & oid: resume_oids)
        {
            // 每轮都重新定位 PG，不能沿用调用其他状态机之前的迭代器。
            auto pg_it = pgs.find({
                .pool_id = pool_id,
                .pg_num = pg_num,
            });
            // 若此前的完成回调已移除 PG，跳过这条旧通知。
            if (pg_it != pgs.end())
            {
                auto & pg = pg_it->second;
                // 在仍存活的 PG 中按对象号重新取得队首。
                auto op_it = pg.write_queue.find(oid);
                // 队首必须仍存在并等待 epoch，已推进或已取消的请求不重复执行。
                if (op_it != pg.write_queue.end() &&
                    op_it->second->op_data->st == PG_EPOCH_WAIT_STATE)
                {
                    // 按实际操作码恢复，写请求回到重新检查 epoch 的位置。
                    pg_continue_queued_op(op_it->second);
                }
            }
        }
        // 所有队首恢复后再查一次 PG，接下来还要处理共享这道门槛的批次。
        pg_it = pgs.find({ .pool_id = pool_id, .pg_num = pg_num });
        // 仅接手仍存在且没有在途子操作的批次，避免重复派发已启动的回滚或稳定化。
        if (pg_it != pgs.end() && pg_it->second.flush_batch && !pg_it->second.flush_batch->flush_ops)
        {
            // A flush batch waits for the epoch too, and holds a repeer or a stop like a write
            // 历史已确认后还要检查 PG 是否仍活跃，停止中的 PG 不再发新批次。
            if (pg_it->second.state & PG_ACTIVE)
                // 按成员提交批次中已经准备好的回滚和稳定化清单。
                submit_flush_batch(pg_it->second);
            else
            {
                // 批次尚未派发且 PG 已失活，直接销毁等待中的清单。
                delete pg_it->second.flush_batch;
                // 清空批次指针，解除它对 PG 停止或重新配对的阻挡。
                pg_it->second.flush_batch = NULL;
                // 重新检查 PG 的推进条件，让挂起的停止或重新配对继续。
                continue_pg(pg_it->second);
            }
        }
    }
}

// 按提交策略立即稳定编码版本或登记后续同步，返回 false 表示仍需等待回调。
bool osd_t::remember_unstable_write(osd_op_t *cur_op, pg_t & pg, pg_osd_set_t & loc_set, int base_state)
{
    // 借用主请求上下文保存稳定化参数，跨越本地和远端子操作的异步执行。
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 基准状态表示已进入稳定化等待点，不能再构造一批相同的版本列表。
    if (op_data->st == base_state)
    {
        goto resume_6;
    }
    // 回调将状态加一后直接回收本批参数，保留错误计数供调用者检查。
    else if (op_data->st == base_state+1)
    {
        goto resume_7;
    }
    // 首次决定提交策略时 PG 必须活跃，回调恢复则由外层重新核对。
    assert(pg.state & PG_ACTIVE);
    // 全部立即提交时，无论各分片写了多少字节都走立即路径。
    if (immediate_commit == IMMEDIATE_ALL)
    {
immediate:
        // 副本池已用稳定写提交，只有编码池还要逐位置确认版本稳定。
        if (pg.scheme != POOL_SCHEME_REPLICATED)
        {
            // Send STABILIZE ops immediately
            // 目标列表记录每个 OSD 应从版本数组取哪一段。
            op_data->unstable_write_osds = new std::vector<unstable_osd_num_t>();
            // 当前每个有效位置对应一条对象版本记录，数组保留到整批完成。
            op_data->unstable_writes = new obj_ver_id[loc_set.size()];
            {
                // 下标以对象版本记录为单位，由提交函数换算成传输字节数。
                int last_start = 0;
                // 遍历调用者传入的当前分片位置，为每个角色构造独立的稳定化参数。
                for (auto & chunk: loc_set)
                {
                    // 将逻辑对象号还原为该位置实际存储的分片对象号。
                    op_data->unstable_writes[last_start] = (obj_ver_id){
                        .oid = {
                            .inode = op_data->oid.inode,
                            // 角色位区分同一条带内的数据片和校验片。
                            .stripe = op_data->oid.stripe | chunk.role,
                        },
                        // 稳定化针对刚由写回执确认的实际版本。
                        .version = op_data->fact_ver,
                    };
                    // 将目标 OSD 与刚写入数组的单条记录关联，长度一表示一个版本项。
                    op_data->unstable_write_osds->push_back((unstable_osd_num_t){
                        .osd_num = chunk.osd_num,
                        .start = last_start,
                        .len = 1,
                    });
                    // 下一位置使用新的数组槽，避免覆盖先前成员的参数。
                    last_start++;
                }
            }
            // 本地提交块存储稳定化操作，远端发送携带对应版本记录的请求。
            submit_primary_stab_subops(cur_op);
resume_6:
            // 只有确实派发了稳定化子操作才需挂起，空批次可直接释放参数。
            if (op_data->n_subops > 0)
            {
                // 由调用者指定等待状态，本文件的主写路径传入 6。
                op_data->st = base_state;
                // 通知外层暂停，不得提前应答或回收仍被子操作引用的数组。
                return false;
            }
resume_7:
            // Ignore STABILIZE errors - submit_primary_subops will repeer the PG if it fails
            // FIXME: Free those in the destructor?
            // 子操作已结束，释放目标索引和版本数组，错误结果留给外层判断。
            delete op_data->unstable_write_osds;
            delete[] op_data->unstable_writes;
            // 清空两个持有指针，避免请求清理时再次释放。
            op_data->unstable_writes = NULL;
            op_data->unstable_write_osds = NULL;
        }
    }
    // 仅小写立即提交时，按读改写完成后的实际分片范围选择路径。
    else if (immediate_commit == IMMEDIATE_SMALL)
    {
        // 副本共用一份写描述，编码池须检查全部数据和校验角色。
        int stripe_count = (pg.scheme == POOL_SCHEME_REPLICATED ? 1 : pg.pg_size);
        // 只要发现一个整块写就可停止扫描，整次请求都按延迟同步登记。
        for (int role = 0; role < stripe_count; role++)
        {
            // 从块首写到块尾才算整块，局部请求因恢复而扩成整块也满足条件。
            if (op_data->stripes[role].write_start == 0 &&
                op_data->stripes[role].write_end == bs_block_size)
            {
                // Big write. Treat write as unsynced
                // 留待显式或自动同步统一提交这批写入。
                goto lazy;
            }
        }
        // 所有角色都没有整块写时，复用立即提交的稳定化流程。
        goto immediate;
    }
    else
    {
lazy:
        // 每个延迟提交的主请求累计一次，供外层判断是否达到自动同步阈值。
        unstable_write_count++;
        // 编码池同步后还要稳定具体分片版本，因此需同时记录成员和版本。
        if (pg.scheme != POOL_SCHEME_REPLICATED)
        {
            // Remember version as unstable for EC/XOR
            // 遍历当前写入位置，逐片登记下一轮同步需要接管的工作。
            for (auto & chunk: loc_set)
            {
                // 按 OSD 去重，同一成员上的多个分片共享一次同步目标。
                this->dirty_osds.insert(chunk.osd_num);
                // 按成员和分片对象号保存待稳定版本，同一位置的后续写更新该记录。
                this->unstable_writes[(osd_object_id_t){
                    .osd_num = chunk.osd_num,
                    .oid = {
                        .inode = op_data->oid.inode,
                        // 保留角色位，使同一逻辑对象的各编码片能分别稳定化。
                        .stripe = op_data->oid.stripe | chunk.role,
                    },
                }] = op_data->fact_ver;
            }
        }
        else
        {
            // Only remember to sync OSDs for replicated pools
            // 副本写已携带稳定语义，延迟路径只需列出要执行同步的成员。
            for (auto & chunk: loc_set)
            {
                // 将该副本所在 OSD 并入下一轮同步目标集合。
                this->dirty_osds.insert(chunk.osd_num);
            }
        }
        // Remember PG as dirty to drop the connection when PG goes offline
        // (this is required because of the "lazy sync")
        // 根据提交请求的连接查找客户端，内部恢复请求可能没有对应网络连接。
        auto cl_it = msgr.clients.find(cur_op->client_id);
        // 只有连接仍存在时，才能在该连接上登记尚未同步的 PG。
        if (cl_it != msgr.clients.end())
        {
            // PG 离线时可据此找出持有未同步写入的连接并断开。
            cl_it->second->dirty_pgs.insert({ .pool_id = pg.pool_id, .pg_num = pg.pg_num });
        }
        // 无论是否存在客户端连接，都把 PG 纳入主 OSD 的下一轮同步快照。
        dirty_pgs.insert({ .pool_id = pg.pool_id, .pg_num = pg.pg_num });
    }
    // 本阶段已无须等待，调用者仍需检查稳定化错误和 PG 是否活跃。
    return true;
}
