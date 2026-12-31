// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "impl.h"
#include "internal.h"

namespace v1 {

// 筛出可回滚的对象版本，为每个保留边界追加一条日志记录。
int blockstore_impl_t::dequeue_rollback(blockstore_op_t *op)
{
    // 非零状态表示已经安排过日志写，重新出队时不能重复追加记录。
    if (PRIV(op)->op_state)
    {
        // 根据异步完成回调推进的状态继续同步或应用回滚。
        return continue_rollback(op);
    }
    // 逐个判定对象，拆出需等待或先同步的部分，当前请求只留下可立即记日志的项。
    int r = split_stab_op(op, [this](obj_ver_id ov)
    {
        // Check that there are some versions greater than v->version (which may be zero),
        // check that they're unstable, synced, and not currently written to
        // 用最大版本号定位倒查起点，ov.version 是允许保留的版本上限，可以为零。
        auto dirty_it = dirty_db.lower_bound((obj_ver_id){
            .oid = ov.oid,
            .version = UINT64_MAX,
        });
        // 查找位置前没有任何记录，也就没有可供倒查的更高版本。
        if (dirty_it == dirty_db.begin())
        {
            // Already rolled back, skip this object version
            // 让拆分器跳过此项，无需为它写回滚日志。
            return STAB_SPLIT_DONE;
        }
        else
        {
            // 退到查找位置之前，先检查最靠近该对象版本上界的记录。
            dirty_it--;
            // 前一项属于别的对象，或本对象最高候选版本已在保留范围内，均无需回滚。
            if (dirty_it->first.oid != ov.oid || dirty_it->first.version <= ov.version)
            {
                // Already rolled back, skip this object version
                // 重复请求命中已满足的版本边界时按完成处理。
                return STAB_SPLIT_DONE;
            }
            // 从新到旧检查同一对象超出保留上限的版本，遇到目标版本便停止。
            while (dirty_it->first.oid == ov.oid && dirty_it->first.version > ov.version)
            {
                // 等待前序删除或大写的请求也算在途，尚不能撤掉它们的脏记录。
                if (IS_IN_FLIGHT(dirty_it->second.state))
                {
                    // Object write is still in progress. Wait until the write request completes
                    // 暂缓整个对象的回滚，待写入推进后重新检查版本链。
                    return STAB_SPLIT_WAIT;
                }
                // 稳定版本构成回滚边界，需区分对象已删除和仍有稳定数据两种情况。
                else if (IS_STABLE(dirty_it->second.state))
                {
                    // LIST shows a stable delete as no version, so stop at it like mark_rolled_back() does
                    // 稳定删除本身保留，停止向前检查，仍可为其上的版本记录回滚。
                    if (IS_DELETE(dirty_it->second.state))
                        break;
                    // Can't jump back over a stable version
                    // 目标低于稳定数据版本，交给拆分器恢复暂存的待同步写并报错。
                    return -EBUSY;
                }
                // 已写完但未同步的版本需先完成同步，才能在其后追加回滚记录。
                else if (!IS_SYNCED(dirty_it->second.state))
                {
                    // Sync the object
                    // 拆分器提取高于目标的待同步写，已由其他同步接管的写则等待重查。
                    return STAB_SPLIT_SYNC;
                }
                // 首项已经检查完毕，不能再向前移动迭代器。
                if (dirty_it == dirty_db.begin())
                {
                    break;
                }
                // 继续查找更旧版本中可能阻止本次回滚的写。
                dirty_it--;
            }
            // 将此对象及其保留上限交给当前批次写入日志。
            return STAB_SPLIT_TODO;
        }
    });
    // 只有返回 1 才有当前批次可写，其他结果由拆分器决定等待、完成或转交子请求。
    if (r != 1)
    {
        // 原样交回队列调度结果，此时请求可能已经执行过完成回调。
        return r;
    }
    // Check journal space
    // 从当前日志写入位置模拟本批记录的布局，先算出需要写多少个扇区。
    blockstore_journal_check_t space_check(this);
    // len 按对象版本对计数，每条占固定字节数，记录后不附带对象数据。
    if (!space_check.check_available(op, op->len, sizeof(journal_entry_rollback), 0))
    {
        // 日志已满且刷写器无法推进回收位置时，继续占着队列等待也无法腾出空间。
        if (space_check.give_up)
        {
            // 将可重试的空间不足错误交给上层决定后续处理。
            op->retval = -EAGAIN;
            // 销毁请求私有状态并调用当前回调，拆分过的请求由包装回调汇总结果。
            FINISH_OP(op);
            // 通知主循环移除此队列项，回调可能已经释放请求。
            return 2;
        }
        // 检查器已登记等待日志空间或扇区缓冲区，条件满足后重新出队。
        return 0;
    }
    // There is sufficient space. Check SQEs
    // 修改日志缓冲区前先检查提交队列容量，不足时登记所需 SQE 数并返回 0。
    BS_SUBMIT_CHECK_SQES(space_check.sectors_to_write);
    // Prepare and submit journal entries
    // 统计实际安排写出的扇区数，稍后与空间预估核对。
    int s = 0;
    // 拆分器可能已替换缓冲区，从当前数组读取对象和保留版本。
    auto v = (obj_ver_id*)op->buf;
    // 每轮消耗一对对象和版本，同一对象的多个待撤版本由一条边界记录描述。
    for (int i = 0; i < op->len; i++, v++)
    {
        // 当前扇区不能继续追加且仍有未安排写出的内容时，先把这些内容交给写队列。
        if (!journal.entry_fits(sizeof(journal_entry_rollback)) &&
            journal.sector_info[journal.cur_sector].dirty)
        {
            // 登记本请求对该扇区写的等待，同批已有写请求时可共用提交。
            prepare_journal_sector_write(journal.cur_sector, op);
            // 换扇区前计入刚安排的这一扇区。
            s++;
        }
        // 必要时切换日志扇区，预填回滚类型、记录长度和前一条记录的校验值。
        journal_entry_rollback *je = (journal_entry_rollback*)
            prefill_single_journal_entry(journal, JE_ROLLBACK, sizeof(journal_entry_rollback));
        // 回放时按这个对象标识定位需要截去高版本的脏记录。
        je->oid = v->oid;
        // 保存要保留的版本上限，回放时只考虑严格高于它的版本。
        je->version = v->version;
        // 对象和版本填齐后再计算整条回滚记录的校验值。
        je->crc32 = je_crc32((journal_entry*)je);
        // 让下一条日志记录引用本条校验值，延续日志校验链。
        journal.crc32_last = je->crc32;
    }
    // 循环只在换扇区前安排写出，最后一个扇区即使未满也要在这里登记。
    prepare_journal_sector_write(journal.cur_sector, op);
    // 将末尾扇区纳入本批写出总数。
    s++;
    // 实际扇区数必须与预检一致，否则先前检查的提交队列容量可能不足。
    assert(s == space_check.sectors_to_write);
    // 进入等待日志写的状态，按提交顺序结清本请求的所有等待项后才推进到 2。
    PRIV(op)->op_state = 1;
    // 保留队列项，日志写完成前尚不能修改对象的可见版本。
    return 1;
}

// 在日志写和可选的数据同步完成后应用回滚，再向当前请求的回调交付结果。
int blockstore_impl_t::continue_rollback(blockstore_op_t *op)
{
    // 状态 2 表示日志写等待项已全部结清，接下来检查是否还需同步日志设备。
    if (PRIV(op)->op_state == 2)
        goto resume_2;
    // 状态 4 表示同步回调已成功返回，可以直接更新内存中的版本索引。
    else if (PRIV(op)->op_state == 4)
        goto resume_4;
    else
        // 状态 1 或 3 仍在等待异步完成，保留请求且不重复提交。
        return 1;
resume_2:
    // 启用日志同步时必须再等一次 DATASYNC，禁用时由日志写完成直接进入回滚。
    if (!disable_journal_fsync)
    {
        // 为同步取得一个提交项，暂时没有空位时保持状态 2 等待重试。
        BS_SUBMIT_GET_SQE(sqe, data);
        // 对日志文件描述符安排数据同步，覆盖刚才写出的回滚记录。
        io_uring_prep_fsync(sqe, dsk.journal_fd, IORING_FSYNC_DATASYNC);
        // 同步成功应返回零，共用写完成处理器时将预期传输长度也设为零。
        data->iov = { 0 };
        // 完成处理器核对返回值，异常时终止进程，成功结清后推进状态并唤醒主循环。
        data->callback = [this, op](ring_data_t *data) { handle_write_event(data, op); };
        // 同步不占用新的日志扇区，清空范围以免完成时再次释放先前的扇区。
        PRIV(op)->min_flushed_journal_sector = PRIV(op)->max_flushed_journal_sector = 0;
        // 此阶段只等待刚准备的一个同步请求。
        PRIV(op)->pending_ops = 1;
        // 标记正在等待同步，由完成处理器将状态从 3 推进到 4。
        PRIV(op)->op_state = 3;
        // 提交准备完成后继续留队，等同步结果到达再应用回滚。
        return 1;
    }
resume_4:
    // 从本批实际记入日志的对象版本数组重新开始遍历。
    obj_ver_id* v;
    int i;
    // 按数组中的保留边界逐项调整脏版本，全部处理完才能通知调用方。
    for (i = 0, v = (obj_ver_id*)op->buf; i < op->len; i++, v++)
    {
        // 与启动回放共用同一套清理规则，重新检查当前仍可移除的版本。
        mark_rolled_back(*v);
    }
    // Acknowledge op
    // 当前批次已完成内存更新，回滚成功以零返回。
    op->retval = 0;
    // 销毁私有状态后调用回调，拆分请求还需等待其余部分结束才通知原调用方。
    FINISH_OP(op);
    // 主循环可移除当前队列项，之后不再访问可能已释放的请求。
    return 2;
}

// 在线回滚和日志回放共用此入口，删除对象顶部连续可撤销的版本并修正未稳定写索引。
void blockstore_impl_t::mark_rolled_back(const obj_ver_id & ov)
{
    // 应用时重新查找对象的版本上界，避免沿用日志写入前的迭代器。
    auto it = dirty_db.lower_bound((obj_ver_id){
        .oid = ov.oid,
        .version = UINT64_MAX,
    });
    // 只有上界前存在记录时才能退一步检查，空表也在这里跳过。
    if (it != dirty_db.begin())
    {
        // 零表示尚未找到需保留在未稳定写索引中的版本。
        uint64_t max_unstable = 0;
        // 待删区间初始为空，每确认一个可撤版本就向前扩展左端。
        auto rm_start = it;
        // 固定不包含在删除范围内的右端，防止清理越过本对象的版本上界。
        auto rm_end = it;
        // 从上界之前的最新候选版本开始核实。
        it--;
        // 逐项向旧版本移动，只收集遇到第一个保留边界之前的连续记录。
        while (1)
        {
            // 已退到其他对象，不能把它的版本纳入本次回滚。
            if (it->first.oid != ov.oid)
                break;
            // 第一个不高于目标的版本应保留，即使目标版本本身不存在也在此停止。
            else if (it->first.version <= ov.version)
            {
                // 保留版本尚未稳定时，未稳定写索引仍需指向它。
                if (!IS_STABLE(it->second.state))
                    // 倒序遇到的首个保留版本就是新的未稳定版本上限。
                    max_unstable = it->first.version;
                // 更旧的版本均在保留范围内，无需继续扫描。
                break;
            }
            // 即使高于目标也不能越过在途写或稳定记录，稳定删除同样留在原处。
            else if (IS_IN_FLIGHT(it->second.state) || IS_STABLE(it->second.state))
                break;
            // Remove entry
            // 该版本可撤销，先扩展区间，扫描结束后再统一释放资源。
            rm_start = it;
            // 表首已计入删除区间，到此结束倒查。
            if (it == dirty_db.begin())
                break;
            // 检查前一版本是否也能并入同一删除区间。
            it--;
        }
        // 没有实际撤销版本时保留原索引，重复回放也不会再次释放资源。
        if (rm_start != rm_end)
        {
            // 回滚没有新转为清洁数据的块，传入无效位置以回收区间内所有有效大写块。
            erase_dirty(rm_start, rm_end, UINT64_MAX);
            // 脏记录删除后查找该对象原先登记的最高未稳定版本。
            auto unstab_it = unstable_writes.find(ov.oid);
            // 只修正已经存在的索引项，回放期间也可能尚未登记该对象。
            if (unstab_it != unstable_writes.end())
            {
                // 倒查没有留下可登记的非零未稳定版本时，移除整个对象的索引项。
                if (max_unstable == 0)
                {
                    // 后续查询不应再看到已撤销的最高版本。
                    unstable_writes.erase(unstab_it);
                    // 递增日志等待计数并唤醒主循环，让等待空间的请求重新判断能否推进。
                    wakeup_wait_journal();
                }
                else
                    // 对象仍有未稳定写，将索引降到实际保留的最高版本。
                    unstab_it->second = max_unstable;
            }
        }
    }
}

// 清理左闭右开的脏版本区间，解除后继写的删除依赖并归还未被清洁数据沿用的资源。
void blockstore_impl_t::erase_dirty(blockstore_dirty_db_t::iterator dirty_start, blockstore_dirty_db_t::iterator dirty_end, uint64_t clean_loc)
{
    // 空区间没有资源可释放，也不能从右端回退取末项。
    if (dirty_end == dirty_start)
    {
        return;
    }
    // 从不包含在区间内的右端退一步，定位此次清理的最后一条记录。
    auto dirty_it = dirty_end;
    dirty_it--;
    // 末项是删除记录时，后续同对象写可能正在等待这次删除清理完毕。
    if (IS_DELETE(dirty_it->second.state))
    {
        // 记住被删除对象的标识，向后解除等待时不能影响下一对象。
        object_id oid = dirty_it->first.oid;
#ifdef BLOCKSTORE_DEBUG
        printf("Unblock writes-after-delete %jx:%jx v%ju\n", oid.inode, oid.stripe, dirty_it->first.version);
#endif
        // 从区间之外的第一条记录开始查找需要恢复的后继写。
        dirty_it = dirty_end;
        // Unblock operations blocked by delete flushing
        // 尚未遇到需要串行等待的大写，首批解除删除依赖的写可进入在途阶段。
        uint32_t next_state = BS_ST_IN_FLIGHT;
        // 按版本递增检查后继写，遇到其他对象或表尾便结束。
        while (dirty_it != dirty_db.end() && dirty_it->first.oid == oid)
        {
            // 只转换确实因删除而等待的记录，其他工作阶段保持不变。
            if ((dirty_it->second.state & BS_ST_WORKFLOW_MASK) == BS_ST_WAIT_DEL)
            {
                // 仅替换工作流状态位，保留大小写类型和即时稳定等标志。
                dirty_it->second.state = (dirty_it->second.state & ~BS_ST_WORKFLOW_MASK) | next_state;
                // Entering WAIT_DEL -> request_trim, exiting -> release_trim
                // 每解除一条删除等待，就抵消它进入等待时登记的一次回收请求。
                flusher->release_trim();
                // 刚解除删除等待的大写会成为后续写的新依赖。
                if (IS_BIG_WRITE(dirty_it->second.state))
                {
                    // 后面的等待项改为等待大写推进，不能与它同时放行。
                    next_state = BS_ST_WAIT_BIG;
                }
            }
            // 即使当前项无需转换，也要继续查找同一对象更高版本的等待项。
            dirty_it++;
        }
        // 后继写只需改变状态，返回原区间末项开始实际回收。
        dirty_it = dirty_end;
        dirty_it--;
    }
    // 从区间末项倒序释放每个版本持有的资源，直到包含左端项为止。
    while (1)
    {
        // 只有已稳定的大写和删除计入待刷写数量，撤销未稳定写时不扣减。
        if ((IS_BIG_WRITE(dirty_it->second.state) || IS_DELETE(dirty_it->second.state)) &&
            IS_STABLE(dirty_it->second.state))
        {
            // 该记录即将离开脏表，不再贡献待刷写的大写或删除任务。
            big_to_flush--;
        }
        // 大写已分配有效位置且该位置未被清洁版本沿用时，才能归还数据块。
        if (IS_BIG_WRITE(dirty_it->second.state) && dirty_it->second.location != clean_loc &&
            dirty_it->second.location != UINT64_MAX)
        {
#ifdef BLOCKSTORE_DEBUG
            printf("Free block %ju from %jx:%jx v%ju\n", dirty_it->second.location / dsk.data_block_size,
                dirty_it->first.oid.inode, dirty_it->first.oid.stripe, dirty_it->first.version);
#endif
            // 将数据区内的字节位置换算成块号，清除分配位供后续写复用。
            data_alloc->set(dirty_it->second.location / dsk.data_block_size, false);
        }
        // A big write is only journaled when it gets synced, so an entry erased before that
        // holds no journal sector reference at all
        // 扇区偏移为零表示未持有日志引用，例如尚未记入同步日志的大写。
        if (dirty_it->second.journal_sector != 0)
        {
            // 按日志内的扇区字节偏移查找共用该扇区的脏记录计数。
            auto used_it = journal.used_sectors.find(dirty_it->second.journal_sector);
            // 已登记时减去当前引用，查不到时用最大值避免误走最后一次释放分支。
            uint64_t used = used_it == journal.used_sectors.end() ? UINT64_MAX : --used_it->second;
#ifdef BLOCKSTORE_DEBUG
            printf(
                "remove usage of journal offset %08jx by %jx:%jx v%ju (%ju refs)\n", dirty_it->second.journal_sector,
                dirty_it->first.oid.inode, dirty_it->first.oid.stripe, dirty_it->first.version, used
            );
#endif
            // 只有最后一个引用消失后，这个扇区才不再阻挡日志起点前移。
            if (used == 0)
            {
                // 从占用表移除该偏移，让刷写器计算回收位置时跳过它。
                journal.used_sectors.erase(dirty_it->second.journal_sector);
                // 若刚解除最后引用的是当前追加扇区，后续记录需换到新扇区。
                if (dirty_it->second.journal_sector == journal.sector_info[journal.cur_sector].offset)
                {
                    // Mark current sector as "full" to select the new one
                    // 将扇区内写入位置置于块尾，使下一次追加无法在这里继续。
                    journal.in_sector_pos = dsk.journal_block_size;
                }
                // 通知刷写器重新评估可回收范围，日志起点要等回收流程更新后才前移。
                flusher->mark_trim_possible();
            }
        }
        // 解除脏记录对位图和校验数据的引用，仍在使用它的读缓冲区可继续持有。
        free_dirty_dyn_data(dirty_it->second);
        // 左端项的资源也已释放，不能继续退到区间之外。
        if (dirty_it == dirty_start)
        {
            break;
        }
        // 转向前一条待删记录，分别结清它的数据块和日志引用。
        dirty_it--;
    }
    // 所有资源和等待关系处理完后统一擦除节点，此时区间内迭代器才失效。
    dirty_db.erase(dirty_start, dirty_end);
}

// 解除脏记录对位图和校验数据的持有，区分独立分配的数据与直接存放的内容。
void blockstore_impl_t::free_dirty_dyn_data(dirty_entry & e)
{
    // 空值无需清理，已解除引用的记录再次经过这里也不会重复扣减。
    if (e.dyn_data)
    {
        // 只有独立分配时才能把起始位置解释为引用计数，并在减至零时释放。
        if (alloc_dyn_data &&
            --*((int*)e.dyn_data) == 0) // refcount
        {
            // dyn_data contains the bitmap and checksums
            // free it if it doesn't refer to the in-memory journal
            // 脏记录和复制缓冲区都不再持有这份数据，归还整块分配。
            free(e.dyn_data);
        }
        // 即使还有其他持有者，也要清除当前脏记录保存的引用。
        e.dyn_data = NULL;
    }
}

// 读或刷写使用的复制缓冲区结束使用时，交还它单独持有的动态数据引用。
void blockstore_impl_t::free_dirty_dyn_data(copy_buffer_t & e)
{
    // 只有读取时保存了共享数据引用的缓冲区才需要参与释放。
    if (e.dyn_data)
    {
        // 复制缓冲区中的非空指针必须指向带引用计数的独立分配。
        assert(alloc_dyn_data);
        // 扣除当前缓冲区的一份引用，其他读或脏记录仍持有时继续保留内存。
        if (--*e.dyn_data == 0) // refcount
        {
            // 当前缓冲区是最后一个持有者，即使原脏记录早已移除也由这里释放。
            free(e.dyn_data);
        }
        // 清空缓冲区中的指针，防止后续清理再次扣减同一份引用。
        e.dyn_data = NULL;
    }
}

} // namespace v1
