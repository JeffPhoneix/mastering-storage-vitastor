// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "blockstore_impl.h"
#include "blockstore_internal.h"
#include "allocator.h"

// 用请求私有类型区分先写新块的意图与先记元数据的原地意图，两者最终都可生成大意图记录。
#define _REDIRECT_INTENT 0x101

// 为通过入口检查的写入、删除和墓碑请求记录排队起点。
bool blockstore_impl_t::enqueue_write(blockstore_op_t *op)
{
    // 小写节流从这里计算已消耗的时间，包含在提交队列中的等待。
    clock_gettime(CLOCK_REALTIME, &PRIV(op)->tv_begin);
    // 允许 enqueue_op 继续初始化请求并放入提交队列。
    return true;
}

// 按堆元数据块号合并本轮修改，准备整块异步写并登记完成回调。
void blockstore_impl_t::prepare_meta_block_write(uint32_t modified_block)
{
    // 同一块已有待提交或在途写时，共用原来的缓冲区和完成通知。
    if (modified_blocks.find(modified_block) != modified_blocks.end())
        return;
    // 调用方已检查提交队列容量，每个首次登记的块占一个提交项。
    io_uring_sqe *sqe = get_sqe();
    assert(sqe != NULL);
    // 将整块写的向量和回调保存在随提交项返回的上下文中。
    ring_data_t *data = ((ring_data_t*)sqe->user_data);
    // 先分配对齐的整块空间，等本轮修改汇总后再由主循环填入堆内容。
    uint8_t *buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, dsk.meta_block_size);
    // 元数据即使只新增一条记录，也按完整元数据块的字节数写出。
    data->iov = (struct iovec){ buf, (size_t)dsk.meta_block_size };
    // 回调只捕获块号，让共享该块的请求各自在恢复时检查完成情况。
    data->callback = [this, modified_block](ring_data_t *data)
    {
        // 向主循环标明本轮收到了设备完成事件。
        live = true;
        // 负错误码和短写都不能作为完整元数据块交给堆确认。
        if (data->res != data->iov.iov_len)
        {
            // FIXME: our state becomes corrupted after a write error. maybe do something better than just die
            // 内存版本链已经改变，当前实现遇到写失败直接终止进程。
            disk_error_abort("data write", data->res, data->iov.iov_len);
        }
        // 按块号重新查表，确认这笔写仍持有登记时分配的缓冲区。
        auto it = modified_blocks.find(modified_block);
        assert(it != modified_blocks.end());
        // 设备已用完写入快照，此时才可释放对齐内存。
        free(it->second.buf);
        // 移除表项后，等待这个块的请求才能观察到写入结束。
        modified_blocks.erase(it);
        // 按实际完成的元数据块写计数，供后续同步路径判断是否需要刷盘。
        unsynced_meta_write_count++;
        // 解除堆块的在写标记，仅自动完成无需单独确认的日志序号。
        heap->complete_block_write(modified_block);
        // 唤醒提交循环，让共享这一块的请求重新核对各自的等待项。
        ringloop->wakeup();
    };
    // 元数据区首块留给头部，检查跳过它后目标块的末端仍在区域内。
    assert(((uint64_t)modified_block+2)*dsk.meta_block_size <= dsk.meta_area_size);
    // 将从零开始的堆块号换成元数据设备上的绝对字节偏移。
    io_uring_prep_writev(
        sqe, dsk.meta_fd, &data->iov, 1, dsk.meta_offset + ((uint64_t)modified_block+1)*dsk.meta_block_size
    );
    // 主循环提交前按此列表取出最新块内容，并调用 start_block_write。
    pending_modified_blocks.push_back(modified_block);
    // 先登记为尚未发送，使后续同块修改无需再准备一次写入。
    modified_blocks[modified_block] = { .sent = false, .buf = buf };
}

// 查询某个元数据块是否仍有尚未收到完成事件的写入。
bool blockstore_impl_t::meta_block_is_pending(uint32_t modified_block)
{
    // 以块号查共享表，准备完但尚未提交的块也在表中。
    auto mb_it = modified_blocks.find(modified_block);
    // 等待者只关心表项是否已移除，无需区分 sent 的两个阶段。
    return mb_it != modified_blocks.end();
}

// 检查已有对象的局部写能否先记录意图，再直接覆盖原数据块。
bool blockstore_impl_t::intent_write_allowed(blockstore_op_t *op, heap_entry_t *obj)
{
    // Parallel writes to the same object are forbidden so "one intent at a time" is fulfilled automatically
    // Intent writes are disabled when metadata fsync is enabled
    // 这里在元数据写完成后就会覆盖旧数据，不能再依赖额外的元数据同步。
    if (!dsk.disable_meta_fsync)
    {
        return false;
    }
    // Intent writes are only for replication
    // 普通写仍可能需要回滚，不能通过原地覆盖丢掉旧内容。
    if (op->opcode != BS_OP_WRITE_STABLE)
    {
        return false;
    }
    // Operation size should be less than or equal to atomic write size
    // 只允许非空且不超过设备原子写字节上限的请求，等于上限也可继续。
    if (!op->len || op->len > dsk.atomic_write_size)
    {
        return false;
    }
    // In-place intent writes must not overwrite the data block under an in-flight read or compaction
    // 读或压缩仍持有该对象的旧视图时，改走缓冲写以保留底层数据。
    if (heap->is_entry_locked(op->oid))
    {
        return false;
    }
    // Intent-writes are disabled if "absolutely correct during compaction" checksum validation algorithm is enabled
    // We could also do RMW here when perfect_csum_update is enabled, but it's unclear if we need it
    // 精确校验且校验块更大时，起点或长度不对齐都会留下需要读旧数据补算的部分。
    if (perfect_csum_update && dsk.csum_block_size > dsk.bitmap_granularity &&
        ((op->offset % dsk.csum_block_size) || (op->len % dsk.csum_block_size)))
    {
        return false;
    }
    // 默认拒绝，只有沿有效版本链找到可覆盖的稳定基础才放行。
    bool ok = false;
    // 从当前链头的日志序号往前遍历，由堆解释提交记录并跳过已回滚版本。
    heap->iterate_with_stable(obj, obj->lsn, [&](heap_entry_t *wr, bool stable)
    {
        // 去掉稳定标志后按写入类型区分基础大块、已有意图和缓冲记录。
        auto t = wr->type();
        // 碰到尚未稳定的有效版本就停止，不能越过它去覆盖更老的数据。
        if (!stable)
        {
            // Intent writes are not allowed over unstable writes
            return false;
        }
        // 两种已有意图都要确认前一次覆盖已越过堆的同步边界。
        else if (t == BS_HEAP_INTENT_WRITE || t == BS_HEAP_BIG_INTENT)
        {
            // Intent writes are not allowed over unfinished intent writes
            // 同步边界已包含该序号才允许再写，不能只看记录上的稳定标志。
            ok = (wr->lsn <= heap->get_fsynced_lsn());
        }
        // Intent writes are allowed over BIG_WRITEs even with enable data_fsync
        // because BIG_WRITEs are always fsynced before adding the entry
        // 普通稳定大写在建立记录前已处理所需的数据同步。
        else if (t == BS_HEAP_BIG_WRITE)
        {
            // But sadly with one exception: a BIG_WRITE may be a result of compaction, with a
            // reused older LSN, still in progress of being written. In that case it can still
            // disappear after a reboot, and if it disappears, an older small_write may be replayed
            // again over our intent write data if it's there. So we have to check the previous write too...
            // 正在压缩的同一对象可能复用了旧序号，不能仅凭这条大写判断可覆盖。
            if (wr->lsn == flusher->get_flushing_lsn({ .inode = wr->inode, .stripe = wr->stripe }))
            {
                // 返回真让遍历器继续看前一条有效记录，避免重启后旧小写覆盖新数据。
                return true;
            }
            // 这条稳定大写不属于当前压缩，可作为原地覆盖的基础。
            ok = true;
        }
        // Intent writes are not allowed over buffered writes and other write types
        // 结束遍历并保留本条的判断，缓冲写等未放行的类型仍为拒绝。
        return false;
    });
    // 返回给出队逻辑选择原地意图或日志缓冲覆盖。
    return ok;
}

// 从提交队列推进写请求，返回零表示本轮无法提交，一表示仍在进行，二表示可移出队列。
int blockstore_impl_t::dequeue_write(blockstore_op_t *op)
{
    // 已启动的请求先沿原状态恢复，避免重复分配空间或再次占用写深度。
    if (PRIV(op)->op_state)
    {
        // 即使深度已满，也要让在途请求完成并归还名额。
        return continue_write(op);
    }
    // 新请求达到并发写上限时留在队列中，等已有请求结束。
    if (write_iodepth >= max_write_iodepth)
    {
        return 0;
    }
    // 用无效块号表示尚未登记元数据等待项，防止误扣完成计数。
    PRIV(op)->modified_block = UINT32_MAX;
    // 重新分流前清掉上次尚未启动成功的写入类型。
    PRIV(op)->write_type = 0;
    // 按对象标识查当前链头，后续再区分没有记录和记录已失效。
    heap_entry_t *obj = heap->read_entry(op->oid);
    // 墓碑为对象的缺失状态保留版本，可在没有旧链时显式创建。
    if (op->opcode == BS_OP_TOMBSTONE)
    {
        // Record the absence of the object as a versioned record
        // (even of a non-existing object)
        // 自动分配版本且对象已经缺失时，无需再插入删除记录。
        if (!op->version && (!obj || heap->is_absent(obj)))
        {
            // An auto-versioned tombstone can't record anything new
            // 以零字节成功结束，并向调用者回传已有链头版本或零。
            op->retval = 0;
            op->version = obj ? obj->version : 0;
            // 直接回调并允许主循环移除请求，此路径没有占用写深度。
            FINISH_OP(op);
            return 2;
        }
        // 显式版本按原值写入，自动版本此时已有链头可供递增。
        uint64_t version = op->version ? op->version : obj->version + 1;
        // 链头已经达到或超过目标版本时，先检查是否早已完成删除。
        if (obj && obj->version >= version)
        {
            // A tombstone above the requested version is already OK
            // 只有带非零版本的删除标记能够满足已有墓碑的幂等条件。
            if (obj->type() == BS_HEAP_DELETE && obj->version != 0)
            {
                // 成功返回实际墓碑版本，可能高于本次请求的版本。
                op->retval = 0;
                op->version = obj->version;
            }
            else
            {
                // The version is occupied by data
                // 目标版本已被其他记录占用，拒绝用墓碑覆盖该版本。
                op->retval = -EEXIST;
            }
            // 已有墓碑或版本冲突都无需提交设备写，立即交还请求。
            FINISH_OP(op);
            return 2;
        }
        // 墓碑与普通删除共用只等待元数据的完成路径。
        PRIV(op)->write_type = BS_HEAP_DELETE;
        // 先确认能安排一次元数据写，再改变内存版本链。
        BS_SUBMIT_CHECK_SQES(1);
        // 写入带版本的稳定删除记录，并取回需要刷写的堆块号。
        int res = heap->add_tombstone(op->oid, obj, version, &PRIV(op)->modified_block);
        // 墓碑不要求与前项放在同一块，不预期出现同块放置重试。
        assert(res != EAGAIN);
        // 堆没有容纳墓碑的空间时，统一判断能否等待压缩回收。
        if (res == ENOSPC)
            goto enospc;
        assert(res == 0);
        // 将墓碑所在块加入本轮元数据写，已有同块写时共用它。
        prepare_meta_block_write(PRIV(op)->modified_block);
        // 本请求只欠一次块完成确认，状态五会轮询共享块表。
        PRIV(op)->pending_ops++;
        PRIV(op)->op_state = 5;
        // 保存实际采用的版本，供异步完成后上层构造删除应答。
        op->version = version;
        // 从此处起占用一个在途写名额，直到统一应答。
        write_iodepth++;
    }
    // 普通删除还承担清除已确认版本墓碑的第二阶段。
    else if (op->opcode == BS_OP_DELETE)
    {
        // Delete
        // An absent chain (deleted or fully rolled back) is already "not there"
        // 仅把彻底清除或没有有效记录视为已删除，非零版本墓碑仍须清扫。
        if (!obj || heap->is_absent(obj, true))
        {
            // 对已清除的对象幂等返回成功，不再消耗元数据空间。
            op->retval = 0;
            FINISH_OP(op);
            return 2;
        }
        // 指定了删除版本上限且链头更新时，保留删除后重新创建的对象。
        if (op->version && obj->version > op->version)
        {
            // Double-check for tombstone removal - do not delete if the object is recreated
            // 过期清扫按成功结束，避免调用者重复删除较新版本。
            op->retval = 0;
            FINISH_OP(op);
            return 2;
        }
        // A DELETE over a versioned tombstone sweeps it (phase 2 of deletion)
        // 删除没有数据载荷，只需等待零版本删除记录写完。
        PRIV(op)->write_type = BS_HEAP_DELETE;
        // 提交空间不足时先挂起，避免先改链再发现无法排队。
        BS_SUBMIT_CHECK_SQES(1);
        // 追加稳定的零版本删除标记，覆盖原有数据链或版本墓碑。
        int res = heap->add_delete(obj, &PRIV(op)->modified_block);
        // 删除记录可以另选元数据块，无需等待前项同步来解除放置限制。
        assert(res != EAGAIN);
        // 连删除标记也放不下时，转入公共空间不足处理。
        if (res == ENOSPC)
            goto enospc;
        assert(res == 0);
        // 安排删除记录所在的整块写入。
        prepare_meta_block_write(PRIV(op)->modified_block);
        // 登记唯一的元数据等待项，进入状态五并占用写深度。
        PRIV(op)->pending_ops++;
        PRIV(op)->op_state = 5;
        write_iodepth++;
    }
    // FIXME: Allow to do initial writes as buffered, not redirected
    // FIXME: Allow to do direct writes over holes
    // 首次写、删除后重建或从零偏移写满整块都另选数据块，初写可以只写部分。
    else if (!obj || heap->is_absent(obj) || op->offset == 0 && op->len == dsk.data_block_size)
    {
        // Big (redirect) write
        // 只有需要数据同步的稳定写采用重定向意图，其余新块写采用普通大写。
        PRIV(op)->write_type = dsk.disable_data_fsync || op->opcode != BS_OP_WRITE_STABLE ? BS_HEAP_BIG_WRITE : _REDIRECT_INTENT;
        // 新块路径先提交数据，元数据提交项留到数据阶段结束后再申请。
        BS_SUBMIT_CHECK_SQES(1);
        // 查找空闲整块，返回值是相对数据区起点的字节偏移。
        PRIV(op)->location = heap->find_free_data();
        // 找不到可用数据块时，与前面堆记录分配失败共用恢复路径。
        if (PRIV(op)->location == UINT64_MAX)
        {
enospc:
            // 没有可压缩记录时不能靠等待回收解决本次空间不足。
            if (!heap->get_to_compact_count())
            {
                // no space
                // 尚未占用新数据块和写深度，直接向上层返回空间耗尽。
                op->retval = -ENOSPC;
                FINISH_OP(op);
                return 2;
            }
            // 暂停首次提交，等待后台至少再完成一次压缩。
            PRIV(op)->wait_for = WAIT_COMPACTION;
            // 保存累计压缩次数，check_wait 只在计数严格增加后解除等待。
            PRIV(op)->wait_detail = heap->get_compacted_count();
            // 请求回收并保留队列中的操作，恢复后重新检查可用空间。
            flusher->request_trim();
            return 0;
        }
        // 保留块起点用于计算写入地址，私有副本还要供后续建记录或释放使用。
        uint64_t loc = PRIV(op)->location;
#ifdef BLOCKSTORE_DEBUG
        printf(
            "Allocate offset %ju for %jx:%jx v%ju\n",
            loc, op->oid.inode, op->oid.stripe, op->version
        );
#endif
        // 先占用整个新块并计入所属 inode，防止其他请求选中相同位置。
        heap->use_data(op->oid.inode, PRIV(op)->location);
        // 取出先前检查过容量的提交项及其异步上下文。
        io_uring_sqe *sqe = get_sqe();
        ring_data_t *data = ((ring_data_t*)sqe->user_data);
        // 即使分配了整块，设备也只接收调用者提供的有效字节范围。
        data->iov = (struct iovec){ op->buf, op->len };
        // 数据返回后由公共回调核对写入长度并扣减本请求的等待计数。
        data->callback = [this, op](ring_data_t *data) { handle_write_event(data, op); };
        // 将块起点、块内偏移和长度相加，检查写入末端没有越出数据区。
        assert(loc+op->offset+op->len <= dsk.block_count*dsk.data_block_size);
        // 将数据区基址与新块内的目标位置相加，准备设备写入。
        io_uring_prep_writev(sqe, dsk.data_fd, &data->iov, 1, dsk.data_offset + loc + op->offset);
        // redirect_intent writes skip the data fsync (resume_2), so they must not take a slot
        // 仅需显式同步的普通大写参加批次，重定向意图不会回来填完成槽。
        if (!dsk.disable_data_fsync && PRIV(op)->write_type == BS_HEAP_BIG_WRITE)
        {
            // use PRIV->lsn for fsync_data_id
            // 临时借用 lsn 保存顺序递增的数据写编号，此时尚未创建堆记录。
            PRIV(op)->lsn = ++data_fsync_next;
            // 为这笔数据写追加未完成标记，允许设备乱序返回。
            data_fsyncs.push_back(false);
        }
        // 登记一笔在途数据写，并为整个重定向请求占用一个并发名额。
        PRIV(op)->pending_ops++;
        write_iodepth++;
        // 普通大写从状态一等到数据完成，再进入状态二判断是否要同步。
        if (PRIV(op)->write_type == BS_HEAP_BIG_WRITE)
            PRIV(op)->op_state = 1;
        else
            // 重定向意图从状态三直接恢复到建记录阶段，跳过批量数据同步。
            PRIV(op)->op_state = 3;
    }
    // 已有对象的局部写通过原地准入检查后，先写意图再改旧块。
    else if (intent_write_allowed(op, obj))
    {
        // Direct intent-write
        // 先为意图记录预留提交容量，数据写要等元数据完成后再准备。
        BS_SUBMIT_CHECK_SQES(1);
        int res = 0;
        // 校验块不大于位图粒度且链头自身是稳定大记录时，可直接继承整块信息。
        if (dsk.csum_block_size <= dsk.bitmap_granularity &&
            (obj->entry_type == (BS_HEAP_BIG_INTENT|BS_HEAP_STABLE) ||
            obj->entry_type == (BS_HEAP_BIG_WRITE|BS_HEAP_STABLE)))
        {
            // Even more simplified BIG_INTENT writes
            // FIXME: Support RMW mode for csum_block_size > bitmap_granularity
            // 大意图记录携带基础块位置、位图及更新后的校验信息。
            PRIV(op)->write_type = BS_HEAP_BIG_INTENT;
            // 在 obj 被替换成新链头前保存旧数据块的字节位置。
            PRIV(op)->location = obj->big_location(heap);
            // 继承原块并按本次写入范围更新校验，成功后 obj 指向新意图。
            res = heap->add_big_intent(op->oid, &obj, op->version, op->offset, op->len, op->bitmap,
                (uint8_t*)op->buf, NULL, &PRIV(op)->modified_block);
            // 大意图不依赖前项所在块，分配失败时无需同块放置重试。
            assert(res != EAGAIN);
            // 元数据空间不足时原块尚未覆盖，可以等待压缩后重新分流。
            if (res == ENOSPC)
                goto enospc;
            // 堆拒绝版本或基础记录条件时，原地数据写还没有发生。
            if (res == EINVAL)
            {
                // 将堆的正错误码转为调用者接收的负错误码并结束请求。
                op->retval = -EINVAL;
                FINISH_OP(op);
                return 2;
            }
            assert(res == 0);
            // 保存新意图的堆日志序号，待实际覆盖完成后单独确认。
            PRIV(op)->lsn = obj->lsn;
        }
        else
        {
            // 其余准入成功的写用局部意图描述范围，数据仍直接写到基础块。
            PRIV(op)->write_type = BS_HEAP_INTENT_WRITE;
            // 用独立游标寻找物理块，保留原链头供追加新记录使用。
            auto wr = obj;
            // 逐项越过不携带基础块地址的局部意图、提交和回滚记录。
            while (wr && (wr->type() == BS_HEAP_INTENT_WRITE || wr->type() == BS_HEAP_COMMIT || wr->type() == BS_HEAP_ROLLBACK))
            {
                // 沿对象的前驱链继续寻找最近的大写或大意图。
                wr = heap->prev(wr);
            }
            // 准入通过后应能找到带有物理地址的基础大记录。
            assert(wr && (wr->type() == BS_HEAP_BIG_WRITE || wr->type() == BS_HEAP_BIG_INTENT));
            // 保存基础块在数据区内的字节位置，稍后再叠加请求偏移。
            PRIV(op)->location = wr->big_location(heap);
            // 复用小记录格式追加意图，位置参数为零，因为不分配日志数据区。
            res = heap->add_small_write(op->oid, &obj, (BS_HEAP_INTENT_WRITE | (op->opcode == BS_OP_WRITE_STABLE ? BS_HEAP_STABLE : 0)),
                op->version, op->offset, op->len, 0, op->bitmap, (uint8_t*)op->buf, &PRIV(op)->modified_block);
            // 前项尚未同步且无法同块追加时，申请同步并等前项序号达标后重试。
            BS_SUBMIT_CHECK_PLACEMENT(res, obj->lsn);
            // 解除放置限制也无法直接解决的空间不足交给压缩路径。
            if (res == ENOSPC)
                goto enospc;
            // 版本倒退或链头不满足稳定写约束时，禁止继续覆盖原块。
            if (res == EINVAL)
            {
                // 在发出任何原地数据写之前把无效请求返回上层。
                op->retval = -EINVAL;
                FINISH_OP(op);
                return 2;
            }
            assert(res == 0);
            // obj 已改指新局部意图，记录其序号供数据完成后确认。
            PRIV(op)->lsn = obj->lsn;
        }
        // 两种原地意图都先安排元数据写，旧数据此时仍未改动。
        prepare_meta_block_write(PRIV(op)->modified_block);
        // 只登记意图块这一项，必须等它从共享表消失才可发起覆盖。
        PRIV(op)->pending_ops++;
        // 状态九等待元数据，恢复到状态十才准备原地数据写。
        PRIV(op)->op_state = 9;
        // 从意图排队到数据应答始终只占一个写名额。
        write_iodepth++;
    }
    // 无法安全原地覆盖时，把增量另存到日志缓冲区，保留基础块。
    else
    {
        // Small (buffered) overwrite
        // First check if there is free buffer space
        // 标记为缓冲小写，以便完成时执行节流并单独确认日志序号。
        PRIV(op)->write_type = BS_HEAP_SMALL_WRITE;
        // 非空写寻找连续的日志字节区间，零长度版本更新无需分配空间。
        uint64_t loc = !op->len ? 0 : heap->find_free_buffer_area(op->len);
        // 返回无效偏移表示找不到足够长的连续缓冲区。
        if (loc == UINT64_MAX)
        {
            // 没有待压缩记录时，本请求无法在内部等待回收进展。
            if (!heap->get_to_compact_count())
            {
                // 缓冲区分配失败向调用者返回可重试错误，区别于数据块耗尽。
                op->retval = -EAGAIN;
                FINISH_OP(op);
                return 2;
            }
            // 有压缩工作时保留请求，等累计完成数超过当前值再重新找空间。
            PRIV(op)->wait_for = WAIT_COMPACTION;
            PRIV(op)->wait_detail = heap->get_compacted_count();
            // 促使后台回收日志空间，本轮尚未占用找到的任何区间。
            flusher->request_trim();
            return 0;
        }
        // There is sufficient space. Check SQE(s)
        // 一项用于元数据，非空写还要一项用于日志数据，容量不足时先暂停。
        BS_SUBMIT_CHECK_SQES(1 + (op->len > 0 ? 1 : 0));
        // 将对象内偏移、字节长度、日志位置和稳定属性写入新小记录。
        int res = heap->add_small_write(op->oid, &obj, (BS_HEAP_SMALL_WRITE | (op->opcode == BS_OP_WRITE_STABLE ? BS_HEAP_STABLE : 0)),
            op->version, op->offset, op->len, loc, op->bitmap, (uint8_t*)op->buf, &PRIV(op)->modified_block);
        // 同块放置受阻时等旧链头同步，此时还没有占用日志区间。
        BS_SUBMIT_CHECK_PLACEMENT(res, obj->lsn);
        // 日志有位置但堆记录放不下时，按元数据空间不足处理。
        if (res == ENOSPC)
            goto enospc;
        // 堆拒绝对象、版本或稳定性条件时，不能发出对应的日志写。
        if (res == EINVAL)
        {
            // 把参数错误直接回调给上层，无需释放尚未占用的日志空间。
            op->retval = -EINVAL;
            FINISH_OP(op);
            return 2;
        }
        assert(res == 0);
        // 取新链头的序号，后续必须等元数据和载荷都完成才可确认。
        PRIV(op)->lsn = obj->lsn;
        // 排入小记录所在元数据块的写入，可与本轮同块请求合并。
        prepare_meta_block_write(PRIV(op)->modified_block);
        // 为共享元数据块保留一个由状态机自行扣除的等待项。
        PRIV(op)->pending_ops++;
        // 只有非空覆盖需要占用日志区并提交第二笔设备写。
        if (op->len > 0)
        {
            // Prepare buffered data write
            // 堆记录创建成功后才把对应字节区间标为已用并累计缓冲占用。
            heap->use_buffer_area(op->oid.inode, loc, op->len);
            // 启用内存日志时同步维护一份按日志偏移寻址的载荷副本。
            if (dsk.inmemory_journal)
            {
                // 将请求数据复制到内存镜像，后续读取可直接使用这段字节。
                memcpy((uint8_t*)buffer_area + loc, op->buf, op->len);
            }
            // 即使保留了内存副本，也要为日志设备准备独立的提交项。
            BS_SUBMIT_GET_SQE(sqe2, data2);
            // 设备写直接引用请求缓冲区，回调前调用者须保留这段数据。
            data2->iov = (struct iovec){ op->buf, op->len };
            // 日志完成回调只负责载荷这一项，元数据由共享块表确认。
            data2->callback = [this, op](ring_data_t *data) { handle_write_event(data, op); };
            // 检查分配出的区间末端未超过日志区字节长度。
            assert(loc+op->len <= dsk.journal_len);
            // 日志按分配位置连续存放载荷，写入地址无需再加对象内偏移。
            io_uring_prep_writev(sqe2, dsk.journal_fd, &data2->iov, 1, dsk.journal_offset + loc);
            // 将日志数据加入等待计数，允许它与元数据以任意顺序完成。
            PRIV(op)->pending_ops++;
        }
        else
        {
            // Zero-length overwrite. Allowed to bump object version in EC placement groups without actually writing data
        }
        // 即使只是推进版本，也必须有元数据等待项。
        assert(PRIV(op)->pending_ops);
        // 状态五汇合所有写完成信号，再进入小写节流判断。
        PRIV(op)->op_state = 5;
        // 两笔设备写归属同一请求，只增加一次写深度。
        write_iodepth++;
    }
    // 已排好本阶段的写入，保留请求等待主循环提交和后续完成事件。
    return 1;
}

// 恢复在途写请求，依次处理设备完成、批量同步、元数据登记、节流与应答。
int blockstore_impl_t::continue_write(blockstore_op_t *op)
{
    // 用局部状态在本次调用内跳转，跨轮等待时才把阶段写回请求。
    int op_state = PRIV(op)->op_state;
again:
    // 普通大写的数据已返回，检查能否进入批量同步。
    if (op_state == 2)
        goto resume_2;
    // 重定向数据阶段结束，为新块建立堆记录。
    else if (op_state == 4)
        goto resume_4;
    // 元数据及可能存在的日志写已结束，检查是否需要延迟小写应答。
    else if (op_state == 6)
        goto resume_6;
    // 节流定时器或原地数据写已结束，可以统一应答。
    else if (op_state == 8)
        goto resume_8;
    // 原地意图的元数据已写完，此时才可覆盖基础块。
    else if (op_state == 10)
        goto resume_10;
    // 已登记过数据完成的普通大写从批次等待处恢复，避免重复更新队列。
    else if (op_state == 11)
        goto resume_11;
    else
    {
        // In progress
        // 其余合法阶段都在等数据、共享元数据块或定时器。
        assert(op_state < 10);
        // 请求登记过元数据块且共享表项已消失，说明整块写回调已经执行。
        if (PRIV(op)->modified_block != UINT32_MAX &&
            !meta_block_is_pending(PRIV(op)->modified_block))
        {
            // 共享回调不持有单个请求，由各等待者自行扣除这一项。
            PRIV(op)->pending_ops--;
            // 清掉块号，避免等待其他设备事件期间重复扣减。
            PRIV(op)->modified_block = UINT32_MAX;
        }
        // 任一依赖尚未完成就留在队列，不能提前进入下一阶段。
        if (PRIV(op)->pending_ops > 0)
            return 1;
        // 所有等待项归零，从奇数等待状态推进到相邻的执行状态。
        op_state++;
        // 在本轮立即分派新阶段，无需再等一次设备唤醒。
        goto again;
    }
resume_2:
    // We must fsync all big writes to avoid complex write workflows
    // It's OK for all HDDs and for server SSDs, but slightly worse for desktop SSDs
    // 配置要求数据同步时，普通大写必须等同步覆盖本批后才能登记新块。
    if (!dsk.disable_data_fsync)
    {
        // Mark our data write as completed and advance data_fsync_cur
        // 队首对应 cur 加一，用请求的数据写编号定位并标记乱序完成的槽位。
        data_fsyncs[PRIV(op)->lsn - data_fsync_cur - 1] = true;
        // 只消费队首连续完成的写，遇到第一笔未完成写便停下。
        while (data_fsyncs.size() > 0 && data_fsyncs.front())
        {
            // 每移除一个完成槽，就把可同步的连续编号上界推进一位。
            data_fsyncs.pop_front();
            data_fsync_cur++;
        }
        // 固定恢复点，下一轮不再用已经消费过的槽位登记完成。
        PRIV(op)->op_state = 11;
        // Then wait for all other data writes currently in progress to do less fsync calls
        // I.e. to fsync data in batches
        // 用当前队尾编号替换单笔编号，随后新加入的写不会延长本请求的目标批次。
        PRIV(op)->lsn = data_fsync_cur + data_fsyncs.size();
resume_11:
        // 批尾之前仍有数据写未返回时，继续等待连续完成边界推进。
        if (data_fsync_cur < PRIV(op)->lsn)
        {
            return 1;
        }
        // 已安排的同步覆盖不到目标批尾时才新增一次同步，同批请求可共用。
        if (PRIV(op)->lsn > data_fsync_sent)
        {
            // 若提交队列已满，保留状态十一及目标批尾，等空位后重试。
            BS_SUBMIT_GET_SQE(sqe, data);
            // 对数据设备准备仅同步数据及必要元数据的异步请求。
            io_uring_prep_fsync(sqe, dsk.data_fd, IORING_FSYNC_DATASYNC);
            // 同步操作不传输用户缓冲区，清空上下文中的写向量。
            data->iov = { 0 };
            // 捕获本次同步能够覆盖的连续编号，回调不能借用之后增长的 cur。
            data->callback = [this, fs = data_fsync_cur](ring_data_t *data)
            {
                // 告知事件循环已有一笔数据同步返回。
                live = true;
                // 数据同步只接受零结果，失败时终止进程，禁止发布新块记录。
                if (data->res != 0)
                    disk_error_abort("sync data", data->res, 0);
                // 较早批次可能更晚返回，不能让已同步的编号上界倒退。
                if (fs > data_fsync_done)
                {
                    // 先发布新的完成上界，再唤醒所有等待该批次的请求。
                    data_fsync_done = fs;
                    ringloop->wakeup();
                }
            };
            // 记下已安排同步的范围，后续请求据此去重，实际完成另看 done。
            data_fsync_sent = data_fsync_cur;
        }
        // 即使已经排入同步请求，也须等成功回调覆盖目标批尾。
        if (PRIV(op)->lsn > data_fsync_done)
        {
            return 1;
        }
        // 数据同步阶段结束，清除借用 lsn 保存的批次编号。
        PRIV(op)->lsn = 0;
    }
resume_4:
    {
        // 新块数据已经写完，先检查元数据提交容量，避免重复提交数据。
        BS_SUBMIT_CHECK_SQES(1);
        // 数据写和同步可能跨多轮，重新取得当前链头供堆校验版本。
        auto obj = heap->read_entry(op->oid);
        int res = 0;
        // 依据首次分流保存的类型选择新块对应的持久记录格式。
        if (PRIV(op)->write_type == _REDIRECT_INTENT)
        {
            // 对已经写过的新块追加稳定大意图，记录位置及本次有效范围。
            res = heap->add_redirect_intent(op->oid, &obj, op->version, op->offset, op->len,
                PRIV(op)->location, op->bitmap, (uint8_t*)op->buf, &PRIV(op)->modified_block);
        }
        else
        {
            // 普通大写按操作码设置稳定标志，并用有效区间生成块内位图。
            res = heap->add_big_write(op->oid, obj, op->opcode == BS_OP_WRITE_STABLE,
                op->version, op->offset, op->len, PRIV(op)->location, op->bitmap, (uint8_t*)op->buf, &PRIV(op)->modified_block);
        }
        // 两类重定向记录都可另选元数据块，不需要等待同块放置。
        assert(res != EAGAIN);
        // 数据块已占用并写入，建记录失败时须区分暂时等待与最终放弃。
        if (res == ENOSPC)
        {
            // 已无可压缩项时，继续保留新块也无法推进元数据分配。
            if (!heap->get_to_compact_count())
            {
                // no space
                // 新块尚未被成功的堆记录引用，归还块及对应的 inode 用量。
                heap->free_data(op->oid.inode, PRIV(op)->location);
                // 释放首次提交数据时占用的写名额，随后回调空间耗尽错误。
                write_iodepth--;
                op->retval = -ENOSPC;
                // 资源已退还，调用者可在回调中销毁请求。
                FINISH_OP(op);
                return 2;
            }
            // 仍有后台压缩机会时保留新块及写深度，恢复后重试建记录。
            PRIV(op)->wait_for = WAIT_COMPACTION;
            // 以当前累计压缩数作为重新检查元数据空间的起点。
            PRIV(op)->wait_detail = heap->get_compacted_count();
            // 请求后台加速回收，本轮不再准备新的设备提交项。
            flusher->request_trim();
            return 0;
        }
        // 新链头使版本或稳定性校验失败时，等待空间无法修复请求。
        if (res == EINVAL)
        {
            // 释放已经写过但未能接入版本链的新块。
            heap->free_data(op->oid.inode, PRIV(op)->location);
            // 归还并发名额后以负参数错误结束，避免重复使用这笔写的状态。
            write_iodepth--;
            op->retval = -EINVAL;
            FINISH_OP(op);
            return 2;
        }
        // 仅在堆已成功关联新位置后安排元数据写。
        assert(res == 0);
        // 把引用新数据块的记录所在块加入本轮提交。
        prepare_meta_block_write(PRIV(op)->modified_block);
        // 增加元数据等待项并转入状态五，沿用原有写深度。
        PRIV(op)->pending_ops++;
        PRIV(op)->op_state = 5;
        // 保留请求直到共享元数据块写完成，不能在建好内存记录时应答。
        return 1;
    }
resume_6:
    // Apply throttling to not fill the journal too quickly for the SSD+HDD case
    // 只对启用了节流的缓冲小写计算应答延迟，其他写直接进入完成路径。
    if (PRIV(op)->write_type == BS_HEAP_SMALL_WRITE && throttle_small_writes)
    {
        // Apply throttling
        timespec tv_end;
        // 使用与入队时相同的实时时钟取得本次写结束时间。
        clock_gettime(CLOCK_REALTIME, &tv_end);
        // 将秒差和纳秒差合并为微秒，已等待的时间可抵扣目标延迟。
        uint64_t exec_us =
            (tv_end.tv_sec - PRIV(op)->tv_begin.tv_sec)*1000000 +
            (tv_end.tv_nsec - PRIV(op)->tv_begin.tv_nsec)/1000;
        // Compare with target execution time
        // 100% free -> target time = 0
        // 0% free -> target time = iodepth/parallelism * (iops + size/bw) / write per second
        // 从日志总字节数扣除已分配的缓冲区，得到当前空闲字节数。
        uint64_t buffer_free_space = dsk.journal_len - heap->get_buffer_area_used_space();
        // 将每次操作和按字节传输的目标耗时相加，写深度超出目标并行度时按比例放大。
        uint64_t ref_us =
            (write_iodepth <= throttle_target_parallelism ? 100 : 100*write_iodepth/throttle_target_parallelism)
            * (1000000/throttle_target_iops + op->len*1000000/throttle_target_mbs/1024/1024)
            / 100;
        // 按日志空闲比例扣减目标耗时，日志越满保留的延迟越多。
        ref_us -= ref_us * buffer_free_space / dsk.journal_len;
        // 仅当还欠的时间严格超过微秒阈值时才安排定时器。
        if (ref_us > exec_us + throttle_threshold_us)
        {
            // Pause reply
            // 定时器可能在注册期间立即触发，须先登记等待项并设置状态七。
            PRIV(op)->pending_ops++;
            PRIV(op)->op_state = 7;
            // Remember that the timer can in theory be called right here
            // 设置一次性微秒定时器，只补足目标时间与实际耗时的差额。
            tfd->set_timer_us(ref_us-exec_us, false, [this, op](int timer_id)
            {
                // 到期后解除应答等待，状态机将从七推进到八。
                PRIV(op)->pending_ops--;
                // 让主循环执行统一记账与回调，定时器本身不释放请求。
                ringloop->wakeup();
            });
            // 延迟期间保留写深度和请求，避免在定时器返回前提前应答。
            return 1;
        }
    }
resume_8:
    // Acknowledge write
#ifdef BLOCKSTORE_DEBUG
    printf("Ack write %jx:%jx v%ju\n", op->oid.inode, op->oid.stripe, op->version);
#endif
    // 成功结果为请求字节数，零长度版本更新也在这里返回零。
    op->retval = op->len;
    // 普通大写的堆序号已由元数据块完成路径处理。
    if (PRIV(op)->write_type == BS_HEAP_BIG_WRITE)
    {
        // 将本次数据写计入后续同步检查，是否实际同步由设备配置决定。
        unsynced_data_write_count++;
    }
    // 缓冲小写要等日志和元数据都完成，并经过可能的应答节流。
    else if (PRIV(op)->write_type == BS_HEAP_SMALL_WRITE)
    {
        // 累计缓冲写次数，供同步路径决定是否处理日志设备。
        unsynced_buffer_write_count++;
        // 元数据块回调跳过了这条显式完成记录，现在才把对应序号标为完成。
        heap->complete_lsn_write(PRIV(op)->lsn);
    }
    // 两种原地意图都是先写记录再改数据，必须在覆盖完成后单独确认。
    else if (PRIV(op)->write_type == BS_HEAP_BIG_INTENT ||
        PRIV(op)->write_type == BS_HEAP_INTENT_WRITE)
    {
        // 原地覆盖写入数据设备，同时计入意图写统计。
        unsynced_data_write_count++;
        intent_write_counter++;
        // 数据写已经完整返回，解除该意图对堆连续完成序号的阻挡。
        heap->complete_lsn_write(PRIV(op)->lsn);
    }
    // 重定向意图先写数据后建记录，其序号随元数据块完成，无需再次确认。
    else if (PRIV(op)->write_type == _REDIRECT_INTENT)
    {
        // 新块写仍计入数据设备同步需求和意图写次数。
        unsynced_data_write_count++;
        intent_write_counter++;
    }
    // 在调用上层回调前归还写名额，删除和墓碑也由此统一收尾。
    write_iodepth--;
    // 析构请求私有状态再回调，上层可能立即释放整个操作对象。
    FINISH_OP(op);
    // 通知提交循环移除队列项，之后不再访问该请求。
    return 2;
resume_10:
    // Direct intent-write
    // LSN is not marked as completed so big_write won't be freed
    // 意图块已经写完，若暂时取不到提交项则保留原块位置等待重试。
    BS_SUBMIT_GET_SQE(sqe, data);
    // 直接使用请求缓冲中的覆盖字节，不分配新的数据块或日志位置。
    data->iov = (struct iovec){ op->buf, op->len };
    // 原地写也通过公共数据回调检查完整长度并解除等待。
    data->callback = [this, op](ring_data_t *data) { handle_write_event(data, op); };
    // 此处断言检查写入起点，块内偏移和长度的完整范围已在入队时验证。
    assert(PRIV(op)->location + op->offset <= dsk.block_count*dsk.data_block_size);
    // 将原块相对位置和对象内偏移叠加到数据区基址，覆盖指定区间。
    io_uring_prep_writev(sqe, dsk.data_fd, &data->iov, 1, dsk.data_offset + PRIV(op)->location + op->offset);
    // 仅当设备配置要求显式原子写标志时才给这一笔覆盖设置 RWF_ATOMIC。
    if (dsk.use_atomic_flag)
        sqe->rw_flags = RWF_ATOMIC;
    // 登记数据写等待项，状态七归零后直达应答阶段并确认意图序号。
    PRIV(op)->pending_ops++;
    PRIV(op)->op_state = 7;
    // 继续持有请求及原块引用，等待实际写完成。
    return 1;
}

// 接收新块写、原地覆盖和日志载荷写的完成事件，推进所属请求的等待计数。
void blockstore_impl_t::handle_write_event(ring_data_t *data, blockstore_op_t *op)
{
    // 记录设备有完成进展，供事件循环判断当前活跃状态。
    live = true;
    // 必须写满提交向量指定的全部字节，短写和设备错误都不能继续确认。
    if (data->res != data->iov.iov_len)
    {
        // FIXME: our state becomes corrupted after a write error. maybe do something better than just die
        // 堆记录或空间占用可能已更新，当前错误路径直接退出进程。
        disk_error_abort("data write", data->res, data->iov.iov_len);
    }
    // 只扣除本次完成的载荷写，元数据等待项由 continue_write 独立核销。
    PRIV(op)->pending_ops--;
    // 计数变负说明完成事件与先前登记的等待项不匹配。
    assert(PRIV(op)->pending_ops >= 0);
    // 只有这次回调解除最后一项等待时，才由它主动唤醒提交循环。
    if (PRIV(op)->pending_ops == 0)
    {
        // 让状态机决定下一步是同步、建记录还是应答，设备回调不直接结束请求。
        ringloop->wakeup();
    }
}
