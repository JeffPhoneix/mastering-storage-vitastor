// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "blockstore_impl.h"
#include "blockstore_internal.h"

// Handles both stabilize (commit) and rollback
// 逐对象追加提交或回滚标记，合并同一元数据块的修改，最后等待同步完成。
int blockstore_impl_t::dequeue_stable(blockstore_op_t *op)
{
    // 借用调用方的对象版本数组，后续按元素下标读取对象标识和目标版本。
    obj_ver_id *v = (obj_ver_id*)op->buf;
    // 将遍历位置、待写块号和恢复状态保存在请求内，跨事件循环继续使用。
    auto priv = PRIV(op);
    // 当前标记已处理，等待提交槽位后从前一块的写回检查继续。
    if (priv->op_state == 1)      goto resume_1;
    // 前一块已登记写回，只需复查该块是否仍在途。
    else if (priv->op_state == 2) goto resume_2;
    // 数组已遍历完，重新检查能否启动末尾同步。
    else if (priv->op_state == 3) goto resume_3;
    // 本批同步已准备，保留原先截取的完成序号并检查剩余回调数。
    else if (priv->op_state == 4) goto resume_4;
    // 相对同步状态为二时直接进入持久化序号登记阶段。
    else if (priv->op_state == 5) goto resume_5;
    // 追加标记失败后缺少提交槽位，先继续补写前一块。
    else if (priv->op_state == 6) goto resume_6;
    // 错误路径的补写已登记，等它完成后再处理保存的错误码。
    else if (priv->op_state == 7) goto resume_7;
    // 只有初始状态可以重新初始化整批遍历信息。
    assert(!priv->op_state);
    // 稳定和回滚成功均返回零，遇到终止性错误再改为负错误码。
    op->retval = 0;
    // 尚未为末尾同步截取堆中连续完成的日志序号。
    PRIV(op)->lsn = 0;
    // 前一项待写块和本项修改块都先置为空，零号块本身是有效位置。
    priv->modified_block = priv->modified_block2 = UINT32_MAX;
    // len 是对象版本对的个数，暂停时保留下标，完成本项后才移到下一项。
    for (priv->stab_pos = 0; priv->stab_pos < op->len; priv->stab_pos++)
    {
        {
            // 按对象标识取当前版本链头，堆层从这里回溯已有的写入和版本标记。
            priv->obj = heap->read_entry(v[priv->stab_pos].oid);
            // 找不到对象链时直接结束，不进入下方追加失败后的前块补写流程。
            if (!priv->obj)
            {
                // 将对象不存在作为整批请求的结果返回。
                op->retval = -ENOENT;
                // 释放请求私有状态并通知调用方，回调可能立即删除请求。
                FINISH_OP(op);
                // 通知队列移除此请求，不再检查剩余对象。
                return 2;
            }
            // 已经满足目标版本时堆层可直接成功，清空输出块号以免沿用上一项。
            priv->modified_block2 = UINT32_MAX;
            // 稳定请求提交到指定版本，回滚请求撤销其上的未提交写，新增标记时带回块号。
            priv->res = op->opcode == BS_OP_STABLE
                ? heap->add_commit(priv->obj, v[priv->stab_pos].version, &priv->modified_block2)
                : heap->add_rollback(priv->obj, v[priv->stab_pos].version, &priv->modified_block2);
            // 保留堆层返回的正错误码，先处理此前已追加但尚未写出的标记。
            if (priv->res != 0)
            {
                // Flush the previous modified block on error or nobody may flush it at all
resume_6:
                // 只有前面确实修改过元数据块时才需在错误路径补写。
                if (priv->modified_block != UINT32_MAX)
                {
                    // 先保存补写入口，避免缺槽重入时再次执行失败的追加。
                    priv->op_state = 6;
                    // 至少需要一个提交槽位，空间不足时登记 WAIT_SQE 并返回零。
                    BS_SUBMIT_CHECK_SQES(1);
                    // 为前块登记整块写入，已有同块写请求时复用其完成通知。
                    prepare_meta_block_write(priv->modified_block);
resume_7:
                    // 块写回调移除登记项后，才可继续解释本项的追加错误。
                    if (meta_block_is_pending(priv->modified_block))
                    {
                        // 下次只检查补写进度，保留当前对象和原始错误码。
                        priv->op_state = 7;
                        // 保留已准备的写入和队列中的请求，等待块写回调唤醒。
                        return 1;
                    }
                    // 前块已写完，后续重试无须再补写该块。
                    priv->modified_block = UINT32_MAX;
                    // 清除补写阶段，使需要等待资源的错误可以从批首重新检查。
                    priv->op_state = 0;
                }
            }
            // 指定块暂时放不下标记时，EAGAIN 触发后台同步，等原链头的日志序号持久化再试。
            BS_SUBMIT_CHECK_PLACEMENT(priv->res, priv->obj->lsn);
            // 回滚目标低于已稳定版本时，不能撤销这部分写入。
            if (priv->res == EBUSY)
            {
                // 将堆层的版本冲突转换为调用方接收的负错误码。
                op->retval = -EBUSY;
                // 直接报告回滚冲突，不再执行批末同步。
                FINISH_OP(op);
                // 本批到此结束，前面已追加的标记不会在这里撤销。
                return 2;
            }
            // 对象链存在，但提交检查没有找到达到目标版本的有效写记录。
            if (priv->res == ENOENT)
            {
                // 向上层报告提交所需的版本不存在。
                op->retval = -ENOENT;
                // 前块补写已经收尾，可以释放私有状态并回调。
                FINISH_OP(op);
                // 停止遍历，交由队列移除本次提交请求。
                return 2;
            }
            // 元数据分配器找不到可容纳新标记的块，判断后台压缩能否腾出位置。
            if (priv->res == ENOSPC)
            {
                // 没有待压缩对象时，等待压缩进度无法解除此次空间不足。
                if (!heap->get_to_compact_count())
                {
                    // no space
                    // 将无法继续分配元数据空间的结果交给调用方。
                    op->retval = -ENOSPC;
                    // 结束请求并回调，不持有后台回收请求。
                    FINISH_OP(op);
                    // 让提交队列移除这笔无法继续的操作。
                    return 2;
                }
                // 暂停本批，交给队列按压缩进度决定何时重试。
                priv->wait_for = WAIT_COMPACTION;
                // 记住累计压缩完成数，只有计数严格增加才解除等待。
                priv->wait_detail = heap->get_compacted_count();
                // 唤醒后台回收，检查到压缩进展后由 check_wait 释放此次请求。
                flusher->request_trim();
                // 本轮无法继续提交，保留队列项等待重新检查整批版本。
                return 0;
            }
            // 已知错误都应在上方退出，只有追加成功或无需追加才能继续合并块写。
            assert(priv->res == 0);
        }
resume_1:
        // 连续修改同一块时暂缓写回，换块或本项没有新增标记时先写前块。
        if (priv->modified_block != UINT32_MAX && priv->modified_block2 != priv->modified_block)
        {
            // 保存换块位置，申请槽位失败后无需再次追加当前标记。
            priv->op_state = 1;
            // 检查整块元数据写所需的一个提交槽位。
            BS_SUBMIT_CHECK_SQES(1);
            // 登记前块写入，事件循环提交前再从堆中取出完整块内容。
            prepare_meta_block_write(priv->modified_block);
resume_2:
            // 等待前块写回调清除在途登记，再接管当前项的块号。
            if (meta_block_is_pending(priv->modified_block))
            {
                // 恢复时直接检查前块，避免重复准备写入。
                priv->op_state = 2;
                // 请求仍在进行，保留本轮准备的写操作供事件循环提交。
                return 1;
            }
        }
        // 将本项的块留给下一项比较，空块号表示当前没有待合并的修改。
        priv->modified_block = priv->modified_block2;
        // 最后一项之后没有下一次换块机会，仍有修改时主动触发尾块写回。
        if (priv->stab_pos == op->len-1 && priv->modified_block2 != UINT32_MAX)
        {
            // 用空块号模拟切换到另一块，同时防止写完尾块后再次进入此分支。
            priv->modified_block2 = UINT32_MAX;
            // 复用前块写回和等待逻辑，不再读取当前对象的版本链。
            goto resume_1;
        }
    }
    // Fsync, just because our semantics imply that commit (stabilize) is immediately fsynced
    // 标记所在块已完成写入，稳定和回滚都从状态三进入同步阶段。
    priv->op_state = 3;
resume_3:
resume_4:
resume_5:
    // 以三为同步状态基数，让共享逻辑区分初次提交、等待回调和登记持久化进度。
    int res = do_sync(op, 3);
    // 同步尚未完成时不能释放请求，异步回调仍可能引用其等待计数。
    if (res != 2)
    {
        // 原样返回无法提交或正在等待的状态，由外层队列决定是否保留本轮提交项。
        return res;
    }
    // Done. Don't touch op->retval - if anything resulted in ENOENT, return it as is
    // 保留已有返回值，析构私有状态后通知上层版本操作已经完成。
    FINISH_OP(op);
    // 回调后不再访问请求，通知提交队列移除该项。
    return 2;
}
