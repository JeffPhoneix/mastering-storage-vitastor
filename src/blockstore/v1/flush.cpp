// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "impl.h"
#include "internal.h"

namespace v1 {

// 共享元数据块刚登记时内容尚不可用，借用者必须等待读完成。
#define META_BLOCK_UNREAD 0
// 发起读取的协程确认完成后才把共享块标为可读。
#define META_BLOCK_READ 1

// 为旧格式块存储建立刷盘队列、日志回收状态和协程池。
journal_flusher_t::journal_flusher_t(blockstore_impl_t *bs)
{
    // 保留所属块存储，后续通过它访问设备、版本索引和事件环。
    this->bs = bs;
    // 按配置上限预留协程，运行时扩容无需搬动在途状态。
    this->max_flusher_count = bs->max_flusher_count;
    // 记录低负载时仍保留的协程数。
    this->min_flusher_count = bs->min_flusher_count;
    // 启动时只调度最小规模的协程池。
    this->cur_flusher_count = bs->min_flusher_count;
    // 第一次根据写入深度调整前，目标并发与初始值一致。
    this->target_flusher_count = bs->min_flusher_count;
    // 先积累稳定对象，达到启动条件再开始取队列。
    dequeuing = false;
    // 初始化时没有协程占用日志起始块。
    trimming = false;
    // 尚无对象刷盘或强制回收任务在执行。
    active_flushers = 0;
    // 尚无协程加入设备同步批次。
    syncing_flushers = 0;
    // FIXME: allow to configure flusher_start_threshold and journal_trim_interval
    // 按一个日志块能容纳的稳定记录数设置积攒对象的门槛。
    flusher_start_threshold = bs->dsk.journal_block_size / sizeof(journal_entry_stable);
    // 专门清空日志时给周期计数预置一次进度。
    journal_trim_counter = bs->journal.flush_journal ? 1 : 0;
    // 清空日志模式从启动起就持有回收请求，少量对象也要刷完。
    trim_wanted = bs->journal.flush_journal ? 1 : 0;
    // 内存日志直接借用首块，否则单独分配一个对齐的日志块。
    journal_superblock = bs->journal.inmemory ? bs->journal.buffer : memalign_or_die(MEM_ALIGNMENT, bs->dsk.journal_block_size);
    // 一次创建最大数量的协程，供调度器按负载启用。
    co = new journal_flusher_co[max_flusher_count];
    // 为每个预留协程绑定同一块存储和共享调度器。
    for (int i = 0; i < max_flusher_count; i++)
    {
        // 设备访问和完成回调都通过所属块存储执行。
        co[i].bs = bs;
        // 让协程能协调对象占用、扇区写入和批量同步。
        co[i].flusher = this;
    }
}

// 分别建立普通读、日志读和写入完成回调，供各阶段复用。
journal_flusher_co::journal_flusher_co()
{
    // 元数据和旧数据读取共用普通在途计数。
    simple_callback_r = [this](ring_data_t* data)
    {
        // 向块存储主循环报告本轮已有完成事件。
        bs->live = true;
        // 读取结果必须等于请求字节数，短读也不能用于重算校验。
        if (data->res != data->iov.iov_len)
            // 读取不完整时终止进程，避免将残缺数据写成稳定版本。
            bs->disk_error_abort("read operation during flush", data->res, data->iov.iov_len);
        // 普通读全部返回后，对应等待点才可继续。
        wait_count--;
    };
    // 日志读单独计数，允许元数据准备与日志读取交叠。
    simple_callback_rj = [this](ring_data_t* data)
    {
        // 通知主循环日志数据读取已有进展。
        bs->live = true;
        // 核对日志片段是否完整读回。
        if (data->res != data->iov.iov_len)
            // 日志读失败或短读时无法可靠重建对象，直接终止。
            bs->disk_error_abort("read operation during flush", data->res, data->iov.iov_len);
        // 最后一次日志读完成后解除日志数据等待。
        wait_journal_count--;
    };
    // 数据写、元数据写和同步请求共用此完成回调。
    simple_callback_w = [this](ring_data_t* data)
    {
        // 记录设备完成事件，供块存储判断循环是否有进展。
        bs->live = true;
        // 写入要求返回完整字节数，同步请求则要求返回零。
        if (data->res != data->iov.iov_len)
            // 写入或同步结果异常时终止，不能继续释放旧版本。
            bs->disk_error_abort("write operation during flush", data->res, data->iov.iov_len);
        // 扣除本次完成，等待者以计数归零判断本阶段结束。
        wait_count--;
    };
}

// 异常停机时只清理协程仍持有的片段及动态数据引用。
journal_flusher_co::~journal_flusher_co()
{
    // A flush interrupted by an emergency shutdown still holds its read buffers and
    // references to entry bitmaps/checksums. free_buffers() can't be used here because
    // it also touches the shared metadata sector map, which may already be gone.
    // 逐项检查中断的刷盘计划，回收尚未正常释放的资源。
    for (auto & vi: v)
    {
        // 只释放独立日志读或校验补读缓冲，排除内存日志中的借用地址。
        if (vi.buf && (vi.copy_flags == COPY_BUF_JOURNAL || (vi.copy_flags & COPY_BUF_CSUM_FILL)) &&
            (!bs->journal.inmemory || vi.buf < bs->journal.buffer ||
            vi.buf >= (uint8_t*)bs->journal.buffer + bs->journal.len))
        {
            // 归还该片段实际拥有的对齐内存。
            free(vi.buf);
        }
        // 撤销片段对位图和校验数据的引用。
        bs->free_dirty_dyn_data(vi);
    }
    // 丢弃失效的片段描述，结束协程资源清理。
    v.clear();
}

// 销毁刷盘器时按日志缓冲的所有权释放资源。
journal_flusher_t::~journal_flusher_t()
{
    // 仅磁盘日志模式单独分配了起始块。
    if (!bs->journal.inmemory)
        // 释放刷盘器自有的日志首块缓冲。
        free(journal_superblock);
    // 逐个析构协程，收回尚未完成的读缓冲。
    delete[] co;
}

// 供块存储停机检查判断后台刷盘是否仍在工作。
bool journal_flusher_t::is_active()
{
    // 有在途协程或仍允许继续取队列时都算活跃。
    return active_flushers > 0 || dequeuing;
}

// 返回等待调度的队列项数，供日志空间检查观察积压。
size_t journal_flusher_t::get_queue_size()
{
    // 这里只统计队列中的对象项，已经取走的任务另行计数。
    return flush_queue.size();
}

// 日志空间不足时判断继续等待是否还有推进机会。
bool journal_flusher_t::may_advance()
{
    // 排队对象、在途刷盘或待检查的回收边界都可能释放空间。
    return flush_queue.size() || active_flushers > 0 || trim_possible;
}

// 回收协程判断除自己以外是否还有任务能推进日志。
bool journal_flusher_t::may_advance_except_one()
{
    // 当前协程已占一个活跃名额，至少再有一个才算其他进展来源。
    return flush_queue.size() || active_flushers > 1 || trim_possible;
}

// 每轮按前台写入深度调整并发，再推进可运行的刷盘协程。
void journal_flusher_t::loop()
{
    // 以当前写入深度的两倍作为本轮并发目标。
    target_flusher_count = bs->write_iodepth*2;
    // 写入很少时仍需维持最低后台处理能力。
    if (target_flusher_count < min_flusher_count)
        // 把并发目标抬到配置下限。
        target_flusher_count = min_flusher_count;
    // 写入积压过多时不能超出预分配的协程池。
    else if (target_flusher_count > max_flusher_count)
        // 将目标限制到配置上限。
        target_flusher_count = max_flusher_count;
    // 需要增加并发时可直接启用预留协程。
    if (target_flusher_count > cur_flusher_count)
        // 扩大本轮会被轮询的协程范围。
        cur_flusher_count = target_flusher_count;
    // 负载下降时尝试从池尾逐步缩减并发。
    else if (target_flusher_count < cur_flusher_count)
    {
        // 每轮检查最后一个启用的协程，直到达到目标或遇到未完成任务。
        while (target_flusher_count < cur_flusher_count)
        {
            // 非零恢复点说明尾部协程仍需继续执行。
            if (co[cur_flusher_count-1].wait_state)
                // 保留该协程及之前的槽位，避免丢失异步完成后的续跑机会。
                break;
            // 只移出已经空闲的尾部协程。
            cur_flusher_count--;
        }
    }
    // 有调用者等待回收时，即使队列为空也要检查日志。
    if (trim_wanted)
        // 指定首个协程承担空队列下的强制回收尝试。
        co[0].try_trim = true;
    // 只要仍有在途工作、可取对象或回收需求，就依次推进启用的协程。
    for (int i = 0; (active_flushers > 0 || dequeuing || trim_wanted > 0) && i < cur_flusher_count; i++)
        // 协程推进到下一个等待点或没有工作为止。
        co[i].loop();
}

// 稳定路径按对象合并版本，普通新任务排在队尾。
void journal_flusher_t::enqueue_flush(obj_ver_id ov)
{
#ifdef BLOCKSTORE_DEBUG
    printf("enqueue_flush %jx:%jx v%ju\n", ov.oid.inode, ov.oid.stripe, ov.version);
#endif
    // 先查此对象是否已有待刷版本。
    auto it = flush_versions.find(ov.oid);
    // 已有队列项时复用其位置，避免每个版本都排一次。
    if (it != flush_versions.end())
    {
        // 只接受更高目标，迟到的旧版本不能覆盖新请求。
        if (it->second < ov.version)
            // 更新对象出队时应查找的最高版本。
            it->second = ov.version;
    }
    else
    {
        // 首次排队时先登记目标版本。
        flush_versions[ov.oid] = ov.version;
        // 队列仅保存对象标识，实际版本在出队时查询。
        flush_queue.push_back(ov.oid);
    }
    // 取队列已停且积压达标或有人等空间时重新启动。
    if (!dequeuing && (flush_queue.size() >= flusher_start_threshold || trim_wanted > 0))
    {
        // 允许后续协程从队首领取对象。
        dequeuing = true;
        // 唤醒事件环，避免等待下一次前台请求才开始刷盘。
        bs->ringloop->wakeup();
    }
}

// 将急需刷出的对象放到队首，强制模式可越过积攒门槛。
void journal_flusher_t::unshift_flush(obj_ver_id ov, bool force)
{
#ifdef BLOCKSTORE_DEBUG
    printf("unshift_flush %jx:%jx v%ju\n", ov.oid.inode, ov.oid.stripe, ov.version);
#endif
    // 检查当前对象是否已占有待刷版本记录。
    auto it = flush_versions.find(ov.oid);
    // 已排队的对象沿用现有版本记录。
    if (it != flush_versions.end())
    {
        // 即使要求优先刷盘，也不能把目标降到旧版本。
        if (it->second < ov.version)
            // 保留两次请求中较新的版本。
            it->second = ov.version;
    }
    else
    {
        // 为首次出现的对象建立版本映射。
        flush_versions[ov.oid] = ov.version;
        // 普通优先请求只在新建映射时插入队首。
        if (!force)
            // 让本轮结束后需要重刷的对象优先被取走。
            flush_queue.push_front(ov.oid);
    }
    // 强制请求即使已有队列项也要再放到最前面。
    if (force)
        // 立即暴露急需处理的对象，旧队列项随后可能失效。
        flush_queue.push_front(ov.oid);
    // 强制请求直接启动，普通请求仍受积压或回收条件限制。
    if (force || !dequeuing && (flush_queue.size() >= flusher_start_threshold || trim_wanted > 0))
    {
        // 重新打开取队列开关。
        dequeuing = true;
        // 通知事件环尽快处理队首对象。
        bs->ringloop->wakeup();
    }
}

// If the object is being flushed, let that flush requeue <ov> when it finishes. Queueing it now
// would leave it in the queue after the flush erases it, and it would hide newer versions
// 让正在刷同一对象的协程在收尾时负责补排更高版本。
bool journal_flusher_t::requeue_after_flush(obj_ver_id ov)
{
    // 按对象查找当前刷盘持有者留下的重刷记录。
    auto repeat_it = sync_to_repeat.find(ov.oid);
    // 没有持有者时无法委托收尾阶段补排。
    if (repeat_it == sync_to_repeat.end())
    {
        // 返回失败，让写入路径自行强制插到队首。
        return false;
    }
    // 只提升尚待处理的最高版本。
    if (repeat_it->second < ov.version)
    {
        // 将新目标留给持有对象的协程检查。
        repeat_it->second = ov.version;
    }
    // 已有协程接管，调用者无需立刻另排同一对象。
    return true;
}

// 日志回放撤销对象时移除其待刷版本和对应队列项。
void journal_flusher_t::remove_flush(object_id oid)
{
#ifdef BLOCKSTORE_DEBUG
    printf("undo_flush %jx:%jx\n", oid.inode, oid.stripe);
#endif
    // 先查版本映射，避免无任务时扫描整个队列。
    auto v_it = flush_versions.find(oid);
    // 只有仍在等待刷盘的对象需要撤销。
    if (v_it != flush_versions.end())
    {
        // 先取消该对象出队时使用的版本目标。
        flush_versions.erase(v_it);
        // 按队列顺序寻找对应对象的首个位置。
        for (auto q_it = flush_queue.begin(); q_it != flush_queue.end(); q_it++)
        {
            // 只删除与撤销对象完全相同的标识。
            if (*q_it == oid)
            {
                // 从调度队列移除命中的项。
                flush_queue.erase(q_it);
                // 找到一次即停止，避免继续使用已失效的迭代器。
                break;
            }
        }
    }
}

// 读路径据此判断目标数据块是否处于小写覆盖过程中。
bool journal_flusher_t::is_mutated(uint64_t clean_loc)
{
    // 逐个检查当前启用的协程所持数据位置。
    for (int i = 0; i < cur_flusher_count; i++)
    {
        // 位置相同且仍有日志片段要复制时，旧校验视图可能失效。
        if (co[i].clean_loc == clean_loc && co[i].copy_count > 0)
        {
            // 通知读路径不要把此次读取当作未受并发覆盖影响。
            return true;
        }
    }
    // 当前没有匹配的复制任务，读路径可记录正常变更计数。
    return false;
}

// 为等待日志空间、数据块或删除完成的请求登记回收需求。
void journal_flusher_t::request_trim()
{
    // 即使积压不足也允许立即处理现有对象。
    dequeuing = true;
    // 每个等待者独立占一份需求，其他请求退出不能提前取消它。
    trim_wanted++;
    // 唤醒主循环尝试刷盘和推进日志起点。
    bs->ringloop->wakeup();
}

// 日志引用释放或回放结束后标记可重新计算回收边界。
void journal_flusher_t::mark_trim_possible()
{
    // 记录边界可能变化，实际能否推进还要检查引用表。
    trim_possible = true;
    // 已有请求等待回收时无需再等周期触发。
    if (trim_wanted > 0)
    {
        // 恢复取队列，继续移走可能阻塞日志起点的版本。
        dequeuing = true;
        // 从本次紧急回收重新计算周期进度。
        journal_trim_counter = 0;
        // 提醒事件环立即复查可回收空间。
        bs->ringloop->wakeup();
    }
}

// 等待条件解除时撤销该请求持有的一份回收需求。
void journal_flusher_t::release_trim()
{
    // 其他等待者仍有计数时继续保留强制回收条件。
    trim_wanted--;
}

// The flusher puts back entries whose journal sector isn't written yet and stops if it finds
// nothing else. Writing the sector makes them flushable, and nothing else may wake it then
// 日志写完成推进可刷边界后，重新检查此前停下的队列。
void journal_flusher_t::wakeup_on_journal_written()
{
    // 仅在已停、有积压且达到门槛或存在回收需求时重启。
    if (!dequeuing && flush_queue.size() && (flush_queue.size() >= flusher_start_threshold || trim_wanted > 0))
    {
        // 允许协程再次尝试此前因日志未写完而回排的对象。
        dequeuing = true;
        // 主动唤醒事件环，避免最后一次日志完成后无人继续调度。
        bs->ringloop->wakeup();
    }
}

void journal_flusher_t::dump_diagnostics()
{
    const char *unflushable_type = "";
    obj_ver_id unflushable = {};
    // Try to find out if there is a flushable object for information
    for (object_id cur_oid: flush_queue)
    {
        obj_ver_id cur = { .oid = cur_oid, .version = flush_versions[cur_oid] };
        auto dirty_end = bs->dirty_db.find(cur);
        if (dirty_end == bs->dirty_db.end())
        {
            // Already flushed
            continue;
        }
        auto repeat_it = sync_to_repeat.find(cur.oid);
        if (repeat_it != sync_to_repeat.end())
        {
            // Someone is already flushing it
            unflushable_type = "locked,";
            unflushable = cur;
            break;
        }
        if (dirty_end->second.journal_sector >= bs->journal.dirty_start &&
            (bs->journal.dirty_start >= bs->journal.used_start ||
            dirty_end->second.journal_sector < bs->journal.used_start))
        {
            // Object is more recent than possible to flush
            bool found = try_find_older(dirty_end, cur);
            if (!found)
            {
                unflushable_type = "dirty,";
                unflushable = cur;
                break;
            }
        }
        unflushable_type = "ok,";
        unflushable = cur;
        break;
    }
    printf(
        "Flusher: queued=%zd first=%s%jx:%jx trim_wanted=%d dequeuing=%d trimming=%d cur=%d target=%d active=%d syncing=%d\n",
        flush_queue.size(), unflushable_type, unflushable.oid.inode, unflushable.oid.stripe,
        trim_wanted, dequeuing, trimming, cur_flusher_count, target_flusher_count,
        active_flushers, syncing_flushers
    );
}

// 当前目标的日志尚未写完时，倒查同对象可先刷出的旧版本。
bool journal_flusher_t::try_find_older(std::map<obj_ver_id, dirty_entry>::iterator & dirty_end, obj_ver_id & cur)
{
    // 默认没有找到可用的历史版本。
    bool found = false;
    // 从当前版本之前开始逆序查找，不能越过有序表起点。
    while (dirty_end != bs->dirty_db.begin())
    {
        // 每次退到紧邻的更旧版本。
        dirty_end--;
        // 对象标识变化说明已查完本对象的历史。
        if (dirty_end->first.oid != cur.oid)
        {
            // 禁止把相邻对象的版本误当作当前刷盘目标。
            break;
        }
        // 排除仍处于日志写入区间的扇区，比较时考虑环形回绕。
        if (!(dirty_end->second.journal_sector >= bs->journal.dirty_start &&
            (bs->journal.dirty_start >= bs->journal.used_start ||
            dirty_end->second.journal_sector < bs->journal.used_start)))
        {
            // 逆序遇到的首个合格版本就是本次可选的较新旧版本。
            found = true;
            // 让目标版本与已经回退的脏表迭代器保持一致。
            cur.version = dirty_end->first.version;
            // 保留该迭代位置供后续扫描使用。
            break;
        }
    }
    // 未命中时由调用者释放对象占用并尝试其他对象。
    return found;
}

// 同一对象没有可刷旧版本时，在其余队列项中寻找替代任务。
bool journal_flusher_t::try_find_other(std::map<obj_ver_id, dirty_entry>::iterator & dirty_end, obj_ver_id & cur)
{
    // 排除刚放回队尾的原目标，限定本轮最多检查的项数。
    int search_left = flush_queue.size() - 1;
#ifdef BLOCKSTORE_DEBUG
    printf("Flusher overran writers (%jx:%jx v%ju, dirty_start=%08jx) - searching for older flushes (%d left)\n",
        cur.oid.inode, cur.oid.stripe, cur.version, bs->journal.dirty_start, search_left);
#endif
    // 每轮取一个候选，回排的过新对象不会造成无限轮转。
    while (search_left > 0)
    {
        // 读取下一候选对象的标识。
        cur.oid = flush_queue.front();
        // 从映射取出合并后的目标版本。
        cur.version = flush_versions[cur.oid];
        // 先移出队首，候选若过新再重新排到队尾。
        flush_queue.pop_front();
        // 撤销待刷映射，后续请求可重新登记版本。
        flush_versions.erase(cur.oid);
        // 核实候选版本仍存在于脏表。
        dirty_end = bs->dirty_db.find(cur);
        // 已被其他路径清除的队列项直接跳过。
        if (dirty_end != bs->dirty_db.end())
        {
            // 根据日志脏区起点和已用区起点判断该扇区是否仍在写入。
            if (dirty_end->second.journal_sector >= bs->journal.dirty_start &&
                (bs->journal.dirty_start >= bs->journal.used_start ||
                dirty_end->second.journal_sector < bs->journal.used_start))
            {
#ifdef BLOCKSTORE_DEBUG
                printf("Write %jx:%jx v%ju is too new: offset=%08jx\n", cur.oid.inode, cur.oid.stripe, cur.version, dirty_end->second.journal_sector);
#endif
                // 过新的目标保留到后续轮次，继续寻找其他对象。
                enqueue_flush(cur);
            }
            else
            {
                // 日志已可用时还要检查是否已有协程占用此对象。
                auto repeat_it = sync_to_repeat.find(cur.oid);
                // 同对象不能由两个协程同时刷不同历史区间。
                if (repeat_it != sync_to_repeat.end())
                {
                    // 只把更高的目标留给当前持有者。
                    if (repeat_it->second < cur.version)
                        // 持有者释放对象前会根据此版本决定是否重排。
                        repeat_it->second = cur.version;
                }
                else
                {
                    // 登记新持有者，零表示尚无额外重刷目标。
                    sync_to_repeat[cur.oid] = 0;
                    // 候选版本和脏表位置已就绪，停止搜索。
                    break;
                }
            }
        }
        // 本项未能接手，扣减剩余搜索次数。
        search_left--;
    }
    if (search_left <= 0)
    {
#ifdef BLOCKSTORE_DEBUG
        printf("No older flushes, stopping\n");
#endif
    }
    // 提前命中时仍有搜索额度，耗尽则通知上层暂停取队列。
    return search_left > 0;
}

// 提交槽不足时保存阶段编号并让出执行，下轮从同一申请点重试。
#define await_sqe(label) \
    resume_##label:\
        sqe = bs->get_sqe();\
        if (!sqe)\
        {\
            wait_state = wait_base+label;\
            return false;\
        }\
        data = ((ring_data_t*)sqe->user_data);

// 按恢复点推进一个对象的刷盘、元数据发布和日志回收。
bool journal_flusher_co::loop()
{
    // 主流程从零编号，子阶段使用各自的编号区间。
    int wait_base = 0;
    // This is much better than implementing the whole function as an FSM
    // Maybe I should consider a coroutine library like https://github.com/hnes/libaco ...
    // Or just C++ coroutines, but they require some wrappers
    // 恢复旧数据补读的提交，保留上轮遍历进度。
    if (wait_state == 1)       goto resume_1;
    // 恢复日志片段读取的提交。
    else if (wait_state == 2)  goto resume_2;
    // 继续取得目标位置的元数据块。
    else if (wait_state == 3)  goto resume_3;
    // 继续取得换址前的旧元数据块。
    else if (wait_state == 4)  goto resume_4;
    // 等待临时清位前由本协程发起的普通读完成。
    else if (wait_state == 5)  goto resume_5;
    // 复查其他协程正在读取的共享元数据块。
    else if (wait_state == 6)  goto resume_6;
    // 重试取得临时元数据写入所需的扇区占用。
    else if (wait_state == 7)  goto resume_7;
    // 等待校验补读所需的日志数据返回。
    else if (wait_state == 8)  goto resume_8;
    // 重试申请临时元数据写入的提交槽。
    else if (wait_state == 9)  goto resume_9;
    // 等待清位后的元数据块写完。
    else if (wait_state == 10) goto resume_10;
    // 继续申请临时元数据同步的提交槽。
    else if (wait_state == 11) goto resume_11;
    // 复查临时元数据同步批次的状态。
    else if (wait_state == 12) goto resume_12;
    // 等待自己发起的临时元数据同步完成。
    else if (wait_state == 13) goto resume_13;
    // 等待全部日志读完成，再验证和复制数据。
    else if (wait_state == 14) goto resume_14;
    // 从尚未提交的日志片段继续准备数据写。
    else if (wait_state == 15) goto resume_15;
    // 等待本协程的数据写和元数据读收齐。
    else if (wait_state == 16) goto resume_16;
    // 复查共享元数据是否已由读取者发布。
    else if (wait_state == 17) goto resume_17;
    // 继续申请数据设备同步所需的提交槽。
    else if (wait_state == 18) goto resume_18;
    // 重新检查数据同步批次能否发出或已经完成。
    else if (wait_state == 19) goto resume_19;
    // 等待本协程发起的数据同步返回。
    else if (wait_state == 20) goto resume_20;
    // 复查旧元数据扇区能否单独写回。
    else if (wait_state == 21) goto resume_21;
    // 继续准备已清零的旧元数据块写入。
    else if (wait_state == 22) goto resume_22;
    // 等待旧位置的元数据写完成再解除占用。
    else if (wait_state == 23) goto resume_23;
    // 复查目标元数据扇区是否仍有其他写入。
    else if (wait_state == 24) goto resume_24;
    // 继续提交已更新的目标元数据块。
    else if (wait_state == 25) goto resume_25;
    // 等待目标元数据写完成再释放缓冲。
    else if (wait_state == 26) goto resume_26;
    // 继续申请最终元数据同步的提交槽。
    else if (wait_state == 27) goto resume_27;
    // 复查最终元数据同步批次的进展。
    else if (wait_state == 28) goto resume_28;
    // 等待本协程发起的最终元数据同步完成。
    else if (wait_state == 29) goto resume_29;
    // 等待其他协程交还日志起始块的更新权。
    else if (wait_state == 30) goto resume_30;
    // 继续申请日志起始记录写入的提交槽。
    else if (wait_state == 31) goto resume_31;
    // 等待日志首块写入返回。
    else if (wait_state == 32) goto resume_32;
    // 继续申请日志设备同步的提交槽。
    else if (wait_state == 33) goto resume_33;
    // 等待日志同步完成后再公布新的回收边界。
    else if (wait_state == 34) goto resume_34;
resume_0:
    // 无强制需求且积压低于最低并发数，或队列为空、已停取时进入停刷路径。
    if (flusher->flush_queue.size() < flusher->min_flusher_count && !flusher->trim_wanted ||
        !flusher->flush_queue.size() || !flusher->dequeuing)
    {
stop_flusher:
        // 关闭共享取队列开关，避免其他空闲协程反复查找。
        flusher->dequeuing = false;
        // 仍有人等空间且本协程获准尝试时，空队列也要检查回收。
        if (flusher->trim_wanted > 0 && try_trim)
        {
            // Attempt forced trim
            // 消耗本次尝试资格，避免立即重复进入同一回收路径。
            try_trim = false;
            // 强制回收也占用活跃名额，直到异步步骤全部结束。
            flusher->active_flushers++;
            // 没有对象需要处理，直接进入日志回收判断。
            goto trim_journal;
        }
        // 清除恢复点，使调度器能够缩减空闲协程。
        wait_state = 0;
        // 本轮已无工作，无需等待设备完成。
        return true;
    }
    // 新对象尚未规划任何日志复制片段。
    copy_count = 0;
    // 取过对象后允许在队列停止时再尝试一次回收。
    try_trim = true;
    // 从队首领取对象，优先请求可能排在普通对象之前。
    cur.oid = flusher->flush_queue.front();
    // 读取最新合并版本，避免按最初入队的旧目标刷盘。
    cur.version = flusher->flush_versions[cur.oid];
    // 移走已领取的队列项。
    flusher->flush_queue.pop_front();
    // 清除待刷映射，让随后到来的新版本能够独立排队。
    flusher->flush_versions.erase(cur.oid);
    // 按对象和版本精确查找仍待刷出的脏记录。
    dirty_end = bs->dirty_db.find(cur);
    // 失效队列项没有对应记录，不能再访问其历史。
    if (dirty_end != bs->dirty_db.end())
    {
        // 检查其他协程是否正在刷同一对象。
        repeat_it = flusher->sync_to_repeat.find(cur.oid);
        // 已有持有者时把新目标委托给它，避免两次发布互相覆盖。
        if (repeat_it != flusher->sync_to_repeat.end())
        {
#ifdef BLOCKSTORE_DEBUG
            printf("Postpone %jx:%jx v%ju\n", cur.oid.inode, cur.oid.stripe, cur.version);
#endif
            // We don't flush different parts of history of the same object in parallel
            // So we check if someone is already flushing this object
            // In that case we set sync_to_repeat and pick another object
            // Another coroutine will see it and re-queue the object after it finishes
            // 只记录尚未处理的最高版本。
            if (repeat_it->second < cur.version)
                // 当前持有者完成后会检查此重刷目标。
                repeat_it->second = cur.version;
            // 当前协程没有取得对象，清空续跑状态。
            wait_state = 0;
            // 立即返回取队列入口，尝试其他对象。
            goto resume_0;
        }
        else
            // 首次领取时登记对象占用，零表示没有重刷请求。
            flusher->sync_to_repeat[cur.oid] = 0;
        // 日志扇区落在尚未写完的环形区间时，本轮不能直接复制它。
        if (dirty_end->second.journal_sector >= bs->journal.dirty_start &&
            (bs->journal.dirty_start >= bs->journal.used_start ||
            dirty_end->second.journal_sector < bs->journal.used_start))
        {
            // 先保留原目标，避免回退历史时丢掉新版本。
            flusher->enqueue_flush(cur);
            // We can't flush journal sectors that are still written to
            // However, as we group flushes by oid, current oid may have older writes to flush!
            // And it may even block writes if we don't flush the older version
            // (if it's in the beginning of the journal)...
            // So first try to find an older version of the same object to flush.
            // 优先查同对象的旧版本，以便释放它占用的早期日志。
            if (!flusher->try_find_older(dirty_end, cur))
            {
                // Try other objects
                // 同对象无可刷历史，先释放占用再改选对象。
                flusher->sync_to_repeat.erase(cur.oid);
                // 在剩余队列中寻找日志已写完且未被占用的目标。
                if (!flusher->try_find_other(dirty_end, cur))
                {
                    // 清除无效候选，避免后续把它当成已持有对象。
                    cur.oid = {};
                    // 没有可刷目标时停止轮转，等待日志推进或回收请求。
                    goto stop_flusher;
                }
            }
        }
#ifdef BLOCKSTORE_DEBUG
        printf("Flushing %jx:%jx v%ju\n", cur.oid.inode, cur.oid.stripe, cur.version);
#endif
        // 已接手有效对象，从此计入在途刷盘数。
        flusher->active_flushers++;
        // Find it in clean_db
        {
            // 按对象定位所属的干净版本索引分片。
            auto & clean_db = bs->clean_db_shard(cur.oid);
            // 查询刷盘前已发布的数据位置和版本。
            auto clean_it = clean_db.find(cur.oid);
            // 未找到干净条目时用零表示缺少旧版本。
            old_clean_ver = (clean_it != clean_db.end() ? clean_it->second.version : 0);
            // 用最大无符号值区分未分配位置与合法的零字节偏移。
            old_clean_loc = (clean_it != clean_db.end() ? clean_it->second.location : UINT64_MAX);
        }
        // Scan dirty versions of the object to determine what we need to read
        // 倒查稳定历史，生成最终要复制的片段和元数据初值。
        scan_dirty();
        // Writes and deletes shouldn't happen at the same time
        // 当前有效结果必须在写入与删除之间二选一。
        assert(!has_writes || !has_delete);
        // 没有有效修改或删除本就没有干净副本的对象时无需写设备。
        if (!has_writes && !has_delete || has_delete && old_clean_loc == UINT64_MAX)
        {
            // Nothing to flush
            // 直接清理本轮历史并撤销引用，结束位置取目标的下一项。
            bs->erase_dirty(dirty_start, std::next(dirty_end), clean_loc);
            // 跳过数据和元数据写入，仍要检查后续版本并释放对象。
            goto release_oid;
        }
        // 扫描没有找到新大写位置时，需要沿用旧数据块。
        if (clean_loc == UINT64_MAX)
        {
            // 既无新位置也无旧块，无法承载本次有效修改。
            if (old_clean_loc == UINT64_MAX)
            {
                // Object not allocated. This is a bug.
                char err[1024];
                snprintf(
                    err, 1024, "BUG: Object %jx:%jx v%ju that we are trying to flush is not allocated on the data device",
                    cur.oid.inode, cur.oid.stripe, cur.version
                );
                // 分配状态与脏历史矛盾时抛错，禁止写到无效偏移。
                throw std::runtime_error(err);
            }
            else
            {
                // 小写原地覆盖或删除都以原数据块为目标。
                clean_loc = old_clean_loc;
                // 保存原块对应版本，供后续识别基准数据。
                clean_ver = old_clean_ver;
            }
        }
        // Submit dirty data and old checksum data reads
resume_1:
resume_2:
        // 安排日志片段读和校验所需的旧数据补读。
        if (!read_dirty(1))
            // 提交槽不足时保留片段下标，下一轮从中断点继续。
            return false;
        // Also we may need to read metadata. We do read-modify-write cycle(s) for every operation.
    resume_3:
    resume_4:
        // 为目标位置和可能需要清空的旧位置准备元数据块。
        if (!modify_meta_do_reads(3))
            // 元数据读取暂时无法排队时保留已取得的块引用。
            return false;
        // Now, if csum_block_size is > bitmap_granularity and if we are doing partial checksum block updates,
        // perform a trick: clear bitmap bits in the metadata entry and recalculate block checksum with zeros
        // in place of overwritten parts. Then, even if the actual partial update fully or partially fails,
        // we'll have a correct checksum because it won't include overwritten parts!
        // The same thing actually happens even when csum_block_size == bitmap_granularity, but in that case
        // we never need to read (and thus verify) overwritten parts from the data device.
    resume_5:
    resume_6:
    resume_7:
    resume_8:
    resume_9:
    resume_10:
    resume_11:
    resume_12:
    resume_13:
        // 部分校验块覆盖时，必要时先把将改写的区域从旧校验中排除。
        if (fill_incomplete && !clear_incomplete_csum_block_bits(5))
            // 临时元数据写入及所需同步完成前不能开始覆盖数据。
            return false;
        // Wait for journal data reads if the journal is not inmemory
    resume_14:
        // 磁盘日志读有独立计数，普通读完成并不代表日志内容已齐。
        if (wait_journal_count > 0)
        {
            // 保存日志等待点，后续只复查计数而不重复发读。
            wait_state = wait_base+14;
            // 交还事件环，等待日志读回调扣减计数。
            return false;
        }
        // 启用数据校验时还需通知并发读者并检查日志内容。
        if (bs->dsk.csum_block_size)
        {
            // Mark objects used by reads as modified
            // 查找正在使用目标数据块的读请求记录。
            auto uo_it = bs->used_clean_objects.find(clean_loc);
            // 只有已有读者时才需要更新其并发变更标记。
            if (uo_it != bs->used_clean_objects.end())
            {
                // 使读者保存的旧计数失效，避免用旧校验解释新内容。
                uo_it->second.changes++;
            }
            // 磁盘日志刚读出的片段需要在写入数据区前校验。
            if (!bs->journal.inmemory)
            {
                // Verify journaled data checksums (but not COALESCED)
                // 依次检查复制计划中的独立日志读片段。
                for (it = v.begin(); it != v.end(); it++)
                {
                    // 合并片段借用补读缓冲，这里只校验普通日志片段。
                    if (it->copy_flags == COPY_BUF_JOURNAL)
                    {
                        // 用该片段的实际地址与字节数构造校验输入。
                        iovec iov = { .iov_base = it->buf, .iov_len = it->len };
                        // 按原日志校验数组验证片段，把错误交给回调登记。
                        bs->verify_journal_checksums(
                            it->csum_buf, it->offset, &iov, 1,
                            // 校验不匹配时保留坏块信息，后续仍会执行刷盘。
                            [&](uint32_t bad_block, uint32_t calc_csum, uint32_t stored_csum)
                            {
                                printf(
                                    "Checksum mismatch in object %jx:%jx v%ju in journal at 0x%jx, checksum block #%u: got %08x, expected %08x\n",
                                    cur.oid.inode, cur.oid.stripe, cur.version, it->disk_offset,
                                    bad_block / bs->dsk.csum_block_size, calc_csum, stored_csum
                                );
                                // 将校验回调给出的相对字节位置移到当前片段所在区间。
                                bad_block += it->offset;
                                // 确认登记位置按校验块对齐且未超出对象数据块。
                                assert(!(bad_block % bs->dsk.csum_block_size) && bad_block < bs->dsk.data_block_size);
                                // 记录需要破坏结果校验值的块，避免重算掩盖原有损坏。
                                mangle_csum_blocks.insert(bad_block);
                            }
                        );
                    }
                }
            }
        }
        // Submit data writes
        // 按对象内偏移遍历已拼好的片段，准备实际的数据覆盖。
        for (it = v.begin(); it != v.end(); it++)
        {
            // 只写日志有效片段及其合并切片，补读和零洞不单独写回。
            if (it->copy_flags == COPY_BUF_JOURNAL || it->copy_flags == (COPY_BUF_JOURNAL|COPY_BUF_COALESCED))
            {
                // 提交槽不足时停在当前片段，已排队的写入无需重发。
                await_sqe(15);
                // 让写请求直接引用当前片段的缓冲及有效字节数。
                data->iov = (struct iovec){ it->buf, (size_t)it->len };
                // 由普通写回调核对写入长度并扣减在途计数。
                data->callback = simple_callback_w;
                // 校验目标块位置与片段末尾没有越过数据区容量。
                assert(clean_loc+it->offset+it->len <= bs->dsk.block_count*bs->dsk.data_block_size);
                // 设备起点叠加数据块位置和对象内偏移，定位实际写入地址。
                io_uring_prep_writev(
                    sqe, bs->dsk.data_fd, &data->iov, 1, bs->dsk.data_offset + clean_loc + it->offset
                );
                // 登记已准备的写入，回调返回前不能复用片段缓冲。
                wait_count++;
            }
        }
        // Wait for data writes and metadata reads
    resume_16:
    resume_17:
        // 同时等本协程普通 I/O 及借用的元数据块准备完成。
        if (!wait_meta_reads(16))
            // 任一数据写或所需元数据读未完成时继续挂起。
            return false;
        // Sync data before writing metadata
    resume_18:
    resume_19:
    resume_20:
        // 实际复制过日志数据时，按数据设备配置参加同步批次。
        if (copy_count && !fsync_batch(false, 18))
            // 数据同步条件未满足前不能发布指向新内容的元数据。
            return false;
        // 对象换到新块且原先有块时，需要一并清除旧位置的条目。
        if (old_clean_loc != UINT64_MAX && old_clean_loc != clean_loc)
        {
            // zero out old metadata entry
            {
                // Reads of the old location must not verify checksums against the zeroed entry
                // 检查是否有读者仍按旧位置读取数据和校验。
                auto uo_it = bs->used_clean_objects.find(old_clean_loc);
                // 旧块被读者引用时应使其先前记录的校验视图失效。
                if (uo_it != bs->used_clean_objects.end())
                {
                    // 递增旧块变更计数，防止读者用清零后的条目验证旧数据。
                    uo_it->second.changes++;
                }
                // 用块内条目下标乘条目大小定位待清空的旧记录。
                clean_disk_entry *old_entry = (clean_disk_entry*)((uint8_t*)meta_old.buf + meta_old.pos*bs->dsk.clean_entry_size);
                // 非空旧条目必须属于当前对象，否则清零会破坏其他对象。
                if (old_entry->oid.inode != 0 && old_entry->oid != cur.oid)
                {
                    printf("Fatal error (metadata corruption or bug): tried to wipe metadata entry %ju (%jx:%jx v%ju) as old location of %jx:%jx\n",
                        old_clean_loc / bs->dsk.data_block_size, old_entry->oid.inode, old_entry->oid.stripe,
                        old_entry->version, cur.oid.inode, cur.oid.stripe);
                    // 归属冲突时立即退出，保留磁盘现场。
                    exit(1);
                }
            }
            // 将旧条目的对象、版本、位图及校验数据一并清空。
            memset((uint8_t*)meta_old.buf + meta_old.pos*bs->dsk.clean_entry_size, 0, bs->dsk.clean_entry_size);
            // 旧、新条目不在同一元数据块时才需要单独写旧块。
            if (meta_old.sector != meta_new.sector)
            {
    resume_21:
                // 检查该旧扇区是否已有其他协程提交写入。
                if (flusher->inflight_meta_sectors.find(meta_old.sector) != flusher->inflight_meta_sectors.end())
                {
                    // 记住等待旧扇区的阶段，恢复后重新检查占用。
                    wait_state = wait_base+21;
                    // 让已有扇区写完成，避免重叠写入顺序倒置。
                    return false;
                }
                // 占住旧扇区直至本次整块写返回。
                flusher->inflight_meta_sectors.insert(meta_old.sector);
    resume_22:
                // 将清零后的旧元数据块排入设备写队列。
                if (!write_meta_block(meta_old, 22))
                    // 无提交槽时继续保留旧扇区占用。
                    return false;
    resume_23:
                // 必须等旧块写回调确认完成才能解除扇区占用。
                if (wait_count > 0)
                {
                    // 记录旧块写完成等待点，避免重复排写。
                    wait_state = wait_base+23;
                    // 交还事件环处理在途元数据写。
                    return false;
                }
                // 旧扇区写已返回，允许其他协程提交该扇区的新内容。
                flusher->inflight_meta_sectors.erase(meta_old.sector);
            }
        }
    resume_24:
        // 目标元数据块也需要与其他整块写串行。
        if (flusher->inflight_meta_sectors.find(meta_new.sector) != flusher->inflight_meta_sectors.end())
        {
            // 保存目标扇区等待点，恢复时复查占用集合。
            wait_state = wait_base+24;
            // 在其他写返回前不修改并发布目标条目。
            return false;
        }
        // 取得目标扇区写入权，同块迁移会连同旧条目一起写出。
        flusher->inflight_meta_sectors.insert(meta_new.sector);
        // Modify the new metadata entry
        // 把目标版本、有效位和校验值写入共享元数据缓冲。
        update_metadata_entry();
        // Update clean_db - it must be equal to the metadata entry
        // 同步更新内存索引，使后续查找与当前缓冲中的条目一致。
        update_clean_db();
        // And write metadata entries
    resume_25:
        // 准备整块写回，内存索引此时已经更新。
        if (!write_meta_block(meta_new, 25))
            // 暂缺提交槽时保留更新结果，恢复后只重试排写。
            return false;
    resume_26:
        // 元数据写仍在途时不能归还共享缓冲。
        if (wait_count > 0)
        {
            // 保存目标块写等待点，后续仅等待完成。
            wait_state = wait_base+26;
            // 让事件环接收元数据写回调。
            return false;
        }
        // 写完成后释放目标扇区的串行写入权。
        flusher->inflight_meta_sectors.erase(meta_new.sector);
        // Done, free all buffers
        // 设备不再引用本轮缓冲，归还片段和共享元数据引用。
        free_buffers();
        // And sync metadata (in batches - not per each operation!)
    resume_27:
    resume_28:
    resume_29:
        // 参加元数据同步批次，是否实际发出同步由设备配置决定。
        if (!fsync_batch(true, 27))
            // 同步尚未完成时保留脏历史与旧块分配状态。
            return false;
        // Free the data block only when metadata is synced
        // 元数据同步阶段结束后才允许回收换址或删除留下的块。
        free_data_blocks();
        // Erase dirty_db entries
        // 撤销已刷版本的日志引用，保留目标位置及更高版本。
        bs->erase_dirty(dirty_start, std::next(dirty_end), clean_loc);
#ifdef BLOCKSTORE_DEBUG
        printf("Flushed %jx:%jx v%ju (%d copies, wr:%d, del:%d), %jd left\n", cur.oid.inode, cur.oid.stripe, cur.version,
            copy_count, has_writes, has_delete, flusher->flush_queue.size());
#endif
    release_oid:
        // 重新查找刷盘期间登记的同对象重刷请求。
        repeat_it = flusher->sync_to_repeat.find(cur.oid);
        // 只有目标高于本轮实际刷出的版本才需要再排队。
        if (repeat_it != flusher->sync_to_repeat.end() && repeat_it->second > cur.version)
        {
            // Requeue version
            // 以普通优先方式补排最高新版本，已有更新目标仍可合并。
            flusher->unshift_flush({ .oid = cur.oid, .version = repeat_it->second }, false);
        }
        // 释放对象级占用，之后其他协程才能接手其历史。
        flusher->sync_to_repeat.erase(repeat_it);
    trim_journal:
        // Clear unused part of the journal every <journal_trim_interval> flushes
        // 达到非零回收周期或存在强制需求，且边界可能变化时才检查日志。
        if ((bs->journal_trim_interval && !((++flusher->journal_trim_counter) % bs->journal_trim_interval) ||
            flusher->trim_wanted > 0) && flusher->trim_possible)
        {
            // 先消费此次变化提示，异步回收期间的新提示可再次置位。
            flusher->trim_possible = false;
    resume_30:
    resume_31:
    resume_32:
    resume_33:
    resume_34:
            // 推进日志首块更新，恢复点覆盖占用、写入和同步阶段。
            if (!trim_journal(30))
                // 回收尚未完成时继续占用活跃名额。
                return false;
        }
        // All done
        // 对象刷盘及其触发的回收都结束后归还活跃名额。
        flusher->active_flushers--;
        // 撤销复制标记，让读路径不再把该位置判为正在修改。
        copy_count = 0; // used by is_mutated()...
        // 清空恢复编号，表示可以领取全新任务。
        wait_state = 0;
        // 同一轮继续取队列，直到遇到等待或停止条件。
        goto resume_0;
    }
    // 队列目标已从脏表消失时结束本次调用。
    return true;
}

// 在目标元数据条目中合成删除结果或最新稳定版本的完整描述。
void journal_flusher_co::update_metadata_entry()
{
    // 按元数据块内条目下标定位目标记录的起始地址。
    clean_disk_entry *new_entry = (clean_disk_entry*)((uint8_t*)meta_new.buf + meta_new.pos*bs->dsk.clean_entry_size);
    // 已有非空记录若归属其他对象，覆盖或删除都会破坏索引。
    if (new_entry->oid.inode != 0 && new_entry->oid != cur.oid)
    {
        printf(
            has_delete
                ? "Fatal error (metadata corruption or bug): tried to delete metadata entry %ju (%jx:%jx v%ju) while deleting %jx:%jx v%ju\n"
                : "Fatal error (metadata corruption or bug): tried to overwrite non-zero metadata entry %ju (%jx:%jx v%ju) with %jx:%jx v%ju\n",
            clean_loc / bs->dsk.data_block_size, new_entry->oid.inode, new_entry->oid.stripe,
            new_entry->version, cur.oid.inode, cur.oid.stripe, cur.version
        );
        // 检测到目标槽位归属冲突后终止进程。
        exit(1);
    }
    // 删除版本通过清空整个元数据条目表示。
    if (has_delete)
    {
        // Zero out the new metadata entry
        // 同时清除对象标识、版本、位图和校验内容。
        memset((uint8_t*)meta_new.buf + meta_new.pos*bs->dsk.clean_entry_size, 0, bs->dsk.clean_entry_size);
    }
    else
    {
        // Set initial internal bitmap bits from the big write
        // 存在新大写时从它建立内部位图，不能继承旧槽位的有效位。
        if (clean_init_bitmap)
        {
            // 先将目标数据块的全部区域视为空洞。
            memset(new_clean_bitmap, 0, bs->dsk.clean_entry_bitmap_size);
            // 按位图粒度标记大写实际覆盖的字节区间。
            bitmap_set(new_clean_bitmap, clean_bitmap_offset, clean_bitmap_len, bs->dsk.bitmap_granularity);
        }
        // 遍历最终保留的小写片段，补充大写之后的有效范围。
        for (auto it = v.begin(); it != v.end(); it++)
        {
            // Set internal bitmap bits from small writes
            // 只有将要写入数据区的日志片段能新增有效位。
            if (it->copy_flags == COPY_BUF_JOURNAL || it->copy_flags == (COPY_BUF_JOURNAL|COPY_BUF_COALESCED))
                // 把该片段覆盖的位图单元标为有数据。
                bitmap_set(new_clean_bitmap, it->offset, it->len, bs->dsk.bitmap_granularity);
        }
        // Copy latest external bitmap/attributes
        {
            // 按动态区是否独立分配，选择跳过引用计数或直接读取内联内容。
            void *dyn_ptr = bs->alloc_dyn_data
                ? (uint8_t*)dirty_end->second.dyn_data+sizeof(int) : (uint8_t*)&dirty_end->second.dyn_data;
            // 外部位图取本轮目标版本的属性，接在内部位图之后。
            memcpy(new_clean_bitmap + bs->dsk.clean_entry_bitmap_size, dyn_ptr, bs->dsk.clean_entry_bitmap_size);
        }
        // Copy initial (big_write) data checksums
        // 启用校验且有新大写时，需要重建目标块的初始校验数组。
        if (bs->dsk.csum_block_size && clean_init_bitmap)
        {
            // 越过内部和外部两份位图，定位数据校验区。
            uint8_t *new_clean_data_csum = new_clean_bitmap + 2*bs->dsk.clean_entry_bitmap_size;
            // big_write partial checksums are calculated from a padded csum_block_size, we can just copy them
            // 先清空整个数据块对应的校验槽，去除旧条目残留。
            memset(new_clean_data_csum, 0, bs->dsk.data_block_size / bs->dsk.csum_block_size * (bs->dsk.data_csum_type & 0xFF));
            // 根据大写起点和长度计算其动态数据实际占用字节数。
            uint64_t dyn_size = bs->dsk.dirty_dyn_size(clean_bitmap_offset, clean_bitmap_len);
            // 从大写动态区跳过外部位图，取得已计算好的校验值。
            uint32_t *csums = (uint32_t*)(clean_init_dyn_ptr + bs->dsk.clean_entry_bitmap_size);
            // 按首个校验块编号定位目标槽，只复制大写携带的校验部分。
            memcpy(new_clean_data_csum + clean_bitmap_offset / bs->dsk.csum_block_size * (bs->dsk.data_csum_type & 0xFF),
                csums, dyn_size - bs->dsk.clean_entry_bitmap_size);
        }
        // Calculate or copy small_write checksums
        // 取得最终数据校验表，供小写覆盖更新。
        uint32_t *new_data_csums = (uint32_t*)(new_clean_bitmap + 2*bs->dsk.clean_entry_bitmap_size);
        // 未配置校验块时无需拼接或重算校验。
        if (bs->dsk.csum_block_size)
            // 按实际写入内容计算最终校验，完整块可直接沿用已有值。
            calc_block_checksums(new_data_csums, false);
        // Update entry
        // 将目标槽位归属更新为当前对象。
        new_entry->oid = cur.oid;
        // 发布本轮实际刷出的版本，可能低于最初排队的目标。
        new_entry->version = cur.version;
        // 元数据不常驻时，读路径还依赖独立的内存位图副本。
        if (!bs->inmemory_meta)
        {
            // 用目标数据块编号定位两份连续的缓存位图。
            auto inmem_bmp = (uint8_t*)bs->clean_bitmaps + (clean_loc / bs->dsk.data_block_size)*2*bs->dsk.clean_entry_bitmap_size;
            // 同步内部有效位和外部属性，供后续读请求直接使用。
            memcpy(inmem_bmp, new_clean_bitmap, 2*bs->dsk.clean_entry_bitmap_size);
        }
        // 从第二版元数据格式起还要保护条目自身的完整性。
        if (bs->dsk.meta_format >= BLOCKSTORE_META_FORMAT_V2)
        {
            // Calculate metadata entry checksum
            // 最后四字节预留给条目校验值。
            uint32_t *new_entry_csum = (uint32_t*)((uint8_t*)new_entry + bs->dsk.clean_entry_size - 4);
            // 仅对校验字段之前的内容计算 CRC32C，避免把旧校验算入。
            *new_entry_csum = crc32c(0, new_entry, bs->dsk.clean_entry_size - 4);
        }
    }
}

// 正常写回后释放共享元数据引用、独立读缓冲和动态数据引用。
void journal_flusher_co::free_buffers()
{
    // 常驻元数据由块存储统一管理，无需逐次归还扇区。
    if (!bs->inmemory_meta)
    {
        // 撤销本轮对目标元数据块的一次借用。
        meta_new.it->second.usage_count--;
        // 最后一个使用者退出时才能回收共享块。
        if (meta_new.it->second.usage_count == 0)
        {
            // 释放目标扇区的对齐读缓冲。
            free(meta_new.it->second.buf);
            // 删除缓存映射，避免后续借用已释放的地址。
            flusher->meta_sectors.erase(meta_new.it);
        }
        // 只有换址且原块存在时才额外取得过旧块引用。
        if (old_clean_loc != UINT64_MAX && old_clean_loc != clean_loc)
        {
            // 即使新旧条目同处一块，两次借用也要分别归还。
            meta_old.it->second.usage_count--;
            // 旧扇区仍有其他协程引用时继续保留。
            if (meta_old.it->second.usage_count == 0)
            {
                // 最后一个旧块引用释放后归还其缓冲。
                free(meta_old.it->second.buf);
                // 从共享表移除已无使用者的旧扇区。
                flusher->meta_sectors.erase(meta_old.it);
            }
        }
    }
    // 逐个清理本轮复制计划中的片段。
    for (auto it = v.begin(); it != v.end(); it++)
    {
        // Free it if it's not taken from the journal
        // 独立日志读和补读拥有缓冲，合并切片及内存日志地址不能单独释放。
        if (it->buf && (it->copy_flags == COPY_BUF_JOURNAL || (it->copy_flags & COPY_BUF_CSUM_FILL)) &&
            (!bs->journal.inmemory || it->buf < bs->journal.buffer || it->buf >= (uint8_t*)bs->journal.buffer + bs->journal.len))
        {
            // 只归还当前片段实际拥有的内存。
            free(it->buf);
        }
        // prepare_read() takes a reference to the entry's bitmap/checksums, drop it
        // 释放读计划可能持有的脏条目位图和校验引用。
        bs->free_dirty_dyn_data(*it);
    }
    // 清空片段列表，让协程能接手下一个对象。
    v.clear();
}

// 准备一次完整元数据块写入，完成状态由调用者另行等待。
bool journal_flusher_co::write_meta_block(flusher_meta_write_t & meta_block, int wait_base)
{
    // 此前因提交槽不足挂起时直接回到申请点。
    if (wait_state == wait_base)
        goto resume_0;
    // 取得环提交槽后才填充本次元数据写请求。
    await_sqe(0);
    // 整块写回共享缓冲，保留同一块中其他对象的条目。
    data->iov = (struct iovec){ meta_block.buf, (size_t)bs->dsk.meta_block_size };
    // 写完成后由统一回调校验结果并扣减计数。
    data->callback = simple_callback_w;
    // 把元数据首块也计入边界，确保整次写位于元数据区域内。
    assert(bs->dsk.meta_block_size + meta_block.sector + bs->dsk.meta_block_size <= bs->dsk.meta_area_size);
    // 跳过元数据超级块，再叠加目标扇区的相对字节偏移。
    io_uring_prep_writev(
        sqe, bs->dsk.meta_fd, &data->iov, 1, bs->dsk.meta_offset + bs->dsk.meta_block_size + meta_block.sector
    );
    // 将本次元数据写纳入普通在途计数。
    wait_count++;
    // 此时仅完成排写，调用者仍须等待回调。
    return true;
}

// Punch holes in incomplete checksum blocks
// 部分覆盖旧数据前先清除相关有效位，并按空洞重算临时校验。
bool journal_flusher_co::clear_incomplete_csum_block_bits(int wait_base)
{
    // 恢复本协程普通读取的完成检查。
    if (wait_state == wait_base)        goto resume_0;
    // 恢复共享元数据读取的就绪检查。
    else if (wait_state == wait_base+1) goto resume_1;
    // 重新竞争目标元数据扇区的写入权。
    else if (wait_state == wait_base+2) goto resume_2;
    // 继续等待用于验证补读内容的日志读取。
    else if (wait_state == wait_base+3) goto resume_3;
    // 继续申请临时元数据写入的提交槽。
    else if (wait_state == wait_base+4) goto resume_4;
    // 等待临时元数据写入回调。
    else if (wait_state == wait_base+5) goto resume_5;
    // 恢复临时元数据同步请求的提交。
    else if (wait_state == wait_base+6) goto resume_6;
    // 复查临时元数据同步批次是否完成。
    else if (wait_state == wait_base+7) goto resume_7;
    // 继续等待自己发起的临时元数据同步。
    else if (wait_state == wait_base+8) goto resume_8;
    // 先假定待写范围没有覆盖已标为有效的数据。
    cleared_incomplete = false;
    // 扫描复制计划，寻找任一需要事先清位的日志覆盖区间。
    for (auto it = v.begin(); it != v.end(); it++)
    {
        // 只检查真实日志写片段，范围内有任一有效位就需先清位。
        if ((it->copy_flags == COPY_BUF_JOURNAL || it->copy_flags == (COPY_BUF_JOURNAL|COPY_BUF_COALESCED)) &&
            bitmap_check(new_clean_bitmap, it->offset, it->len, bs->dsk.bitmap_granularity))
        {
            // 已发现现存数据会被覆盖，启用临时元数据更新。
            cleared_incomplete = true;
            // 命中一段即可决定走清位流程，后面会统一清除全部写区间。
            break;
        }
    }
    // 如果所有目标本来都是空洞，就跳过这次额外写入和同步。
    if (cleared_incomplete)
    {
        // This modification may only happen in place
        // 临时清位只适用于原地修改，新大写须先单独刷出。
        assert(old_clean_loc == clean_loc);
        // Wait for data writes and metadata reads
    resume_0:
    resume_1:
        // 先等旧数据补读及所需元数据读完成，再核验旧内容。
        if (!wait_meta_reads(wait_base+0))
            // 读未完成时保留缓冲和阶段状态。
            return false;
    resume_2:
        // 检查目标扇区是否已有尚未完成的整块写。
        if (flusher->inflight_meta_sectors.find(meta_new.sector) != flusher->inflight_meta_sectors.end())
        {
            // 保存扇区竞争等待点，恢复后再次检查。
            wait_state = wait_base+2;
            // 让出执行，防止并发提交同一元数据块。
            return false;
        }
        // 占用目标扇区直至清位后的整块写完成。
        flusher->inflight_meta_sectors.insert(meta_new.sector);
    resume_3:
        // 校验补读可能引用磁盘日志，须等待这部分数据全部返回。
        if (wait_journal_count > 0)
        {
            // 保存日志等待点，恢复时继续持有扇区占用。
            wait_state = wait_base+3;
            // 日志缓冲未齐时不能验证或重算校验。
            return false;
        }
        // Verify data checksums
        // 从向量尾部逆序检查补读项，遇到普通片段即结束。
        for (i = v.size()-1; i >= 0 && (v[i].copy_flags & COPY_BUF_CSUM_FILL); i--)
        {
            // If we encounter bad checksums during flush, we still update the bad block,
            // but intentionally mangle checksums to avoid hiding the corruption.
            // 用整个补读范围验证原始内容，不能只验证最终保留的切片。
            iovec iov = { .iov_base = v[i].buf, .iov_len = (size_t)v[i].len };
            // 数据区补读按旧位图把无效区域视为零。
            if (!(v[i].copy_flags & COPY_BUF_JOURNAL))
            {
                // 旧数据补读起点必须处于校验块边界。
                assert(!(v[i].offset % bs->dsk.csum_block_size));
                // 补读长度必须覆盖整数个校验块。
                assert(!(v[i].len % bs->dsk.csum_block_size));
                // 用旧条目的位图和数据校验表验证补读块。
                bs->verify_padded_checksums(new_clean_bitmap, new_clean_bitmap + 2*bs->dsk.clean_entry_bitmap_size,
                    v[i].offset, &iov, 1, [&](uint32_t bad_block, uint32_t calc_csum, uint32_t stored_csum)
                {
                    printf("Checksum mismatch in object %jx:%jx v%ju in data area at offset 0x%jx+0x%x during flush: got %08x, expected %08x\n",
                        cur.oid.inode, cur.oid.stripe, old_clean_ver, old_clean_loc, bad_block, calc_csum, stored_csum);
                    // 确认坏块位置对齐且落在当前对象内。
                    assert(!(bad_block % bs->dsk.csum_block_size) && bad_block < bs->dsk.data_block_size);
                    // 保留旧数据损坏标记，避免重算校验后把错误掩盖。
                    mangle_csum_blocks.insert(bad_block);
                });
            }
            else
            {
                // 日志补读用该日志片段携带的校验表验证连续内容。
                bs->verify_journal_checksums(v[i].csum_buf, v[i].offset, &iov, 1, [&](uint32_t bad_block, uint32_t calc_csum, uint32_t stored_csum)
                {
                    printf("Checksum mismatch in object %jx:%jx v%ju in journal at offset 0x%jx+0x%x (block offset 0x%jx) during flush: got %08x, expected %08x\n",
                        cur.oid.inode, cur.oid.stripe, old_clean_ver,
                        v[i].disk_offset, bad_block, v[i].offset, calc_csum, stored_csum);
                    // 检查回调给出的坏块字节位置满足校验块边界。
                    assert(!(bad_block % bs->dsk.csum_block_size) && bad_block < bs->dsk.data_block_size);
                    // 按回调返回的位置登记坏块，后续统一翻转校验位。
                    mangle_csum_blocks.insert(bad_block);
                });
            }
        }
        {
            // 定位将要暂时清除有效位的对象条目。
            clean_disk_entry *new_entry = (clean_disk_entry*)((uint8_t*)meta_new.buf + meta_new.pos*bs->dsk.clean_entry_size);
            // 条目归属变化意味着当前缓冲与预期对象不一致。
            if (new_entry->oid != cur.oid)
            {
                printf(
                    "Fatal error (metadata corruption or bug): tried to make holes in %ju (%jx:%jx v%ju) with %jx:%jx v%ju\n",
                    clean_loc / bs->dsk.data_block_size, new_entry->oid.inode, new_entry->oid.stripe,
                    new_entry->version, cur.oid.inode, cur.oid.stripe, cur.version
                );
            }
            // 要求目标条目确属当前对象，防止给别的对象制造空洞。
            assert(new_entry->oid == cur.oid);
            // Actually clear bits
            // 重新遍历所有实际覆盖区间，统一更新内部位图。
            for (auto it = v.begin(); it != v.end(); it++)
            {
                // 排除只为补齐校验而读取的旧数据和辅助缓冲。
                if (it->copy_flags == COPY_BUF_JOURNAL || it->copy_flags == (COPY_BUF_JOURNAL|COPY_BUF_COALESCED))
                    // 把即将写入的区域暂时标为空洞，旧校验不再依赖这些字节。
                    bitmap_clear(new_clean_bitmap, it->offset, it->len, bs->dsk.bitmap_granularity);
            }
            // Calculate block checksums with new holes
            // 跳过两份位图，定位需要重算的块校验数组。
            uint32_t *new_data_csums = (uint32_t*)(new_clean_bitmap + 2*bs->dsk.clean_entry_bitmap_size);
            // 临时校验把日志覆盖部分按零处理，未覆盖旧数据仍参与计算。
            calc_block_checksums(new_data_csums, true);
            // 元数据不常驻时还须让读路径看到临时位图。
            if (!bs->inmemory_meta)
            {
                // 按当前数据块编号定位对应的内存位图缓存。
                auto inmem_bmp = (uint8_t*)bs->clean_bitmaps + (clean_loc / bs->dsk.data_block_size)*2*bs->dsk.clean_entry_bitmap_size;
                // 将清位后的内部位图和外部位图一起复制到缓存。
                memcpy(inmem_bmp, new_clean_bitmap, 2*bs->dsk.clean_entry_bitmap_size);
            }
            // 带条目校验的格式还需重新保护临时元数据。
            if (bs->dsk.meta_format >= BLOCKSTORE_META_FORMAT_V2)
            {
                // calculate metadata entry checksum
                // 定位条目末尾四字节的校验字段。
                uint32_t *new_entry_csum = (uint32_t*)((uint8_t*)new_entry + bs->dsk.clean_entry_size - 4);
                // 重算清位后条目的 CRC32C，排除校验字段自身。
                *new_entry_csum = crc32c(0, new_entry, bs->dsk.clean_entry_size - 4);
            }
        }
        // Write and fsync the modified metadata entry
    resume_4:
        // 先把临时空洞及其校验写回元数据设备。
        if (!write_meta_block(meta_new, wait_base+4))
            // 缺少提交槽时保留扇区占用和已修改缓冲。
            return false;
    resume_5:
        // 临时写回尚未完成时不能放开同扇区的其他写操作。
        if (wait_count > 0)
        {
            // 记录写完成等待点，避免重做位图和校验修改。
            wait_state = wait_base+5;
            // 等待统一写回调确认整块写入。
            return false;
        }
        // 临时元数据写已返回，解除该扇区的写入占用。
        flusher->inflight_meta_sectors.erase(meta_new.sector);
    resume_6:
    resume_7:
    resume_8:
        // 按元数据同步配置完成临时状态的持久化步骤。
        if (!fsync_batch(true, wait_base+6))
            // 同步未结束时继续阻止后续数据覆盖。
            return false;
    }
    // 无需清位或清位阶段已完成，允许主流程继续。
    return true;
}

// 按对象内顺序合成校验块，临时阶段可将待覆盖的字节视为零。
void journal_flusher_co::calc_block_checksums(uint32_t *new_data_csums, bool skip_overwrites)
{
    // 保存当前校验块在对象内的起始字节位置。
    uint64_t block_offset = 0;
    // 记录当前块已经纳入计算的字节数。
    uint32_t block_done = 0;
    // 跨片段保存尚未算完整块的 CRC32C。
    uint32_t block_csum = 0;
    // 按有效片段顺序拼接完整校验块。
    for (auto it = v.begin(); it != v.end(); it++)
    {
        // 补读描述集中放在尾部，其数据已由前面的切片引用。
        if (it->copy_flags & COPY_BUF_CSUM_FILL)
            // 停止遍历，避免把补读缓冲重复计入校验。
            break;
        // 上一块恰好结束时，可以从下一个对齐区间重新开始。
        if (block_done == 0)
        {
            // `v` should contain aligned items, possibly split into pieces
            // 每组分片的起点必须与校验块对齐。
            assert(!(it->offset % bs->dsk.csum_block_size));
            // 使用新片段起点定位接下来要填写的校验槽。
            block_offset = it->offset;
        }
        // 显式零洞始终按零计算，临时阶段还要把日志覆盖区按零计算。
        bool zero = (it->copy_flags & COPY_BUF_ZERO) || (skip_overwrites && (it->copy_flags & COPY_BUF_JOURNAL));
        // 用剩余长度追踪此片段尚未参与计算的部分。
        auto len = it->len;
        // 只要当前片段足以补完一个块，就连续产出完整块校验。
        while ((block_done+len) >= bs->dsk.csum_block_size)
        {
            // 最终阶段若从块边界开始且已有校验表，可直接复用整块校验。
            if (!skip_overwrites && !block_done && it->csum_buf)
            {
                // We may take existing checksums if an overwrite contains a full block
                // 按片段已消费的字节数换算首个完整块在源校验表中的下标。
                auto full_csum_offset = (it->offset+it->len-len+bs->dsk.csum_block_size-1) / bs->dsk.csum_block_size
                    - it->offset / bs->dsk.csum_block_size;
                // 只选择剩余片段中完整覆盖的校验块数。
                auto full_csum_count = len/bs->dsk.csum_block_size;
                // 把连续的四字节校验值复制到对应目标槽。
                memcpy(new_data_csums + block_offset/bs->dsk.csum_block_size,
                    it->csum_buf + full_csum_offset*4, full_csum_count*4);
                // 扣掉已复用校验的整块字节数。
                len -= full_csum_count*bs->dsk.csum_block_size;
                // 目标起点跨过这些整块，继续处理片段尾部。
                block_offset += full_csum_count*bs->dsk.csum_block_size;
            }
            else
            {
                // 计算当前校验块距离填满还差多少字节。
                auto cur_len = bs->dsk.csum_block_size-block_done;
                // 按零洞或实际缓冲续算 CRC，实际数据从片段已消费处开始。
                block_csum = zero
                    ? crc32c_pad(block_csum, NULL, 0, cur_len, 0)
                    : crc32c(block_csum, (uint8_t*)it->buf+(it->len-len), cur_len);
                // 完整块算完后按对象内块号存入校验表。
                new_data_csums[block_offset / bs->dsk.csum_block_size] = block_csum;
                // 下一校验块重新从零开始累计 CRC。
                block_csum = 0;
                // 清空当前块的已计算字节数。
                block_done = 0;
                // 将目标位置推进一个校验块。
                block_offset += bs->dsk.csum_block_size;
                // 从当前片段扣除刚用于补齐校验块的部分。
                len -= cur_len;
            }
        }
        // 片段尾部不足一个完整块时，需要和下个片段合算。
        if (len > 0)
        {
            // 保留尾部真实字节或等长零串的中间校验值。
            block_csum = zero
                ? crc32c_pad(block_csum, NULL, 0, len, 0)
                : crc32c(block_csum, (uint8_t*)it->buf+(it->len-len), len);
            // 累加未满块的长度，下轮只补剩余部分。
            block_done += len;
        }
    }
    // `v` should contain aligned items, possibly split into pieces
    // 所有有效片段结束时必须恰好拼成完整校验块。
    assert(!block_done);
    // 逐一处理读取时发现的坏块，同一位置只处理一次。
    for (uint32_t mangle_block: mangle_csum_blocks)
    {
        // Flip 1 bit
        // 翻转目标校验值的一位，让后续读取仍能发现损坏。
        new_data_csums[mangle_block / bs->dsk.csum_block_size] ^= 1;
    }
}

// 从目标稳定版本倒查对象历史，确定数据基准、复制片段和清理范围。
void journal_flusher_co::scan_dirty()
{
    // 以本次目标为扫描起点，同时初始化待删除历史的最早位置。
    dirty_it = dirty_start = dirty_end;
    // 丢弃上一对象的片段描述，重新构造有序覆盖计划。
    v.clear();
    // 本轮尚无需要从日志复制的区间。
    copy_count = 0;
    // 先把目标标为未分配，找到大写后再设置实际位置。
    clean_loc = UINT64_MAX;
    // 清空基准版本，避免沿用上一对象的版本号。
    clean_ver = 0;
    // 尚未遇到决定最终结果的删除记录。
    has_delete = false;
    // 尚未遇到本轮有效的写入记录。
    has_writes = false;
    // 遇到大写或删除之前，较旧小写仍可能补足未覆盖范围。
    skip_copy = false;
    // 默认从已有干净位图继续更新。
    clean_init_bitmap = false;
    // 尚未发现跨校验块边界的部分覆盖。
    fill_incomplete = false;
    // 初始无需从旧数据区额外补读。
    read_to_fill_incomplete = 0;
    // 逐版本向前扫描，遇到表头或其他对象时停止。
    while (1)
    {
        // 刷盘历史内的记录必须全部稳定，不能清除仍可回滚的版本。
        if (!IS_STABLE(dirty_it->second.state))
        {
            char err[1024];
            snprintf(
                err, 1024, "BUG: Unexpected dirty_entry %jx:%jx v%ju unstable state during flush: 0x%x",
                dirty_it->first.oid.inode, dirty_it->first.oid.stripe, dirty_it->first.version, dirty_it->second.state
            );
            // 发现不稳定历史时抛出异常，阻止发布错误版本。
            throw std::runtime_error(err);
        }
        // 只有尚未被较新大写或删除截断的小写才参与复制。
        else if (IS_JOURNAL(dirty_it->second.state) && !skip_copy)
        {
            // Partial dirty overwrite
            // 即使长度为零也可能携带需要发布的属性变化。
            has_writes = true;
            // 有实际数据时才查找本次小写还保留的字节范围。
            if (dirty_it->second.len != 0)
            {
                // 记录本条日志已扩展读取的区间，供多个切片复用。
                uint64_t blk_begin = 0, blk_end = 0;
                // 保存扩展读取缓冲的基址，供合并片段借用。
                uint8_t *blk_buf = NULL;
                // 在本次写入范围中寻找尚未被较新版本覆盖的空隙。
                bs->find_holes(
                    v, dirty_it->second.offset, dirty_it->second.offset + dirty_it->second.len,
                    // 回调按对象内字节区间返回插入位置及是否已经覆盖。
                    [&](int pos, bool alloc, uint32_t cur_start, uint32_t cur_end)
                    {
                        // 已由较新版本提供的数据必须保持不变。
                        if (alloc)
                            // 跳过已覆盖区间，不新增片段。
                            return 0;
                        // 记录实际需要复制的日志片段数，供同步和并发读判断。
                        copy_count++;
                        // 把对象内空隙起点换算成日志区域内的源字节位置。
                        uint64_t submit_offset = dirty_it->second.location + cur_start - dirty_it->second.offset;
                        // 按对象偏移插入片段，使后续旧版本只填剩余空隙。
                        auto it = v.insert(v.begin()+pos, (copy_buffer_t){
                            // 标记数据来源为日志，后续需要写入目标数据块。
                            .copy_flags = COPY_BUF_JOURNAL,
                            // 保存片段在对象内的目标起点。
                            .offset = cur_start,
                            // 以右开区间的端点差记录有效字节数。
                            .len = cur_end-cur_start,
                            // 记录读取日志时使用的相对偏移。
                            .disk_offset = submit_offset,
                        });
                        // 日志常驻内存时可直接借用已缓存的原始内容。
                        if (bs->journal.inmemory)
                        {
                            // Take it from memory, don't copy it
                            // 把片段指到日志缓冲对应位置，清理时不可单独释放。
                            it->buf = (uint8_t*)bs->journal.buffer + submit_offset;
                        }
                        // 启用数据校验时还需关联源校验值并检查对齐。
                        if (bs->dsk.csum_block_size)
                        {
                            // FIXME Remove this > sizeof(void*) inline perversion from everywhere.
                            // I think it doesn't matter but I couldn't stop myself from implementing it :)
                            // 找到动态数据中的校验数组，跳过可能存在的引用计数及外部位图。
                            uint8_t* dyn_from = (uint8_t*)(bs->alloc_dyn_data
                                ? (uint8_t*)dirty_it->second.dyn_data+sizeof(int) : (uint8_t*)&dirty_it->second.dyn_data) +
                                bs->dsk.clean_entry_bitmap_size;
                            // 按片段首块相对原写首块的编号差定位源校验值。
                            it->csum_buf = dyn_from + (it->offset/bs->dsk.csum_block_size -
                                dirty_it->second.offset/bs->dsk.csum_block_size) * (bs->dsk.data_csum_type & 0xFF);
                            // 片段任一端未按校验块对齐时，单靠片段可能无法验证整块。
                            if (cur_start % bs->dsk.csum_block_size || cur_end % bs->dsk.csum_block_size)
                            {
                                // Small write not aligned for checksums. We may have to pad it
                                // 通知后续阶段补齐校验所需的其他字节。
                                fill_incomplete = true;
                                // 磁盘日志需要扩展读范围，内存日志已经可以直接访问。
                                if (!bs->journal.inmemory)
                                {
                                    // 在原写范围内扩展校验读取，允许相邻切片共享同一缓冲。
                                    bs->pad_journal_read(v, *it, dirty_it->second.offset,
                                        dirty_it->second.offset + dirty_it->second.len, dirty_it->second.location,
                                        dyn_from, NULL, cur_start, cur_end-cur_start, blk_begin, blk_end, blk_buf);
                                }
                            }
                        }
                        // 返回给空隙扫描器，继续检查本次写入的后续区间。
                        return 0;
                    }
                );
            }
        }
        // 遇到最新有效大写后，以其已分配数据块作为小写覆盖基准。
        else if (IS_BIG_WRITE(dirty_it->second.state) && !skip_copy)
        {
            // There is an unflushed big write. Copy small writes in its position
            // 大写即使无需复制日志数据也要发布元数据。
            has_writes = true;
            // 选用大写已写入的数据区相对字节位置。
            clean_loc = dirty_it->second.location;
            // 记下作为数据基准的大写版本。
            clean_ver = dirty_it->first.version;
            // 新位置的内部位图需要从这次大写重新建立。
            clean_init_bitmap = true;
            // 保留大写在对象内的有效起点。
            clean_bitmap_offset = dirty_it->second.offset;
            // 保留大写覆盖长度，供初始化位图和校验数组使用。
            clean_bitmap_len = dirty_it->second.len;
            // 取得大写的属性和初始校验数据，独立分配时跳过引用计数。
            clean_init_dyn_ptr = bs->alloc_dyn_data
                ? (uint8_t*)dirty_it->second.dyn_data+sizeof(int) : (uint8_t*)&dirty_it->second.dyn_data;
            // 更早版本已被大写替代，只需扫描其清理范围。
            skip_copy = true;
        }
        // 最新有效边界若是删除，本轮应移除对象的干净记录。
        else if (IS_DELETE(dirty_it->second.state) && !skip_copy)
        {
            // There is an unflushed delete
            // 标记删除结果，后续清零元数据并回收旧块。
            has_delete = true;
            // 删除截断旧历史，之前的数据不能再补入当前结果。
            skip_copy = true;
        }
        // 每访问一个同对象版本就扩大最终需要清除的历史区间。
        dirty_start = dirty_it;
        // 已到有序表开头时不能继续递减迭代器。
        if (dirty_it == bs->dirty_db.begin())
        {
            // 当前记录就是本轮最早需要清理的版本。
            break;
        }
        // 移到前一个版本，检查它是否仍属于本对象。
        dirty_it--;
        // 对象标识改变说明本对象的全部历史已扫描完。
        if (dirty_it->first.oid != cur.oid)
        {
            // 保留上一次记录的清理起点，不跨对象合并。
            break;
        }
    }
    // 部分校验块覆盖且没有新大写时，从已有干净块补足其余内容。
    if (fill_incomplete && !clean_init_bitmap)
    {
        // Rescan and fill incomplete writes with old data to calculate checksums
        // 缺少干净块就无法还原未覆盖字节，不能继续原地更新。
        if (old_clean_loc == UINT64_MAX)
        {
            // May happen if the metadata entry is corrupt, but journal isn't
            // FIXME: Report corrupted object to the upper layer (OSD)
            printf(
                "Warning: object %jx:%jx has overwrites, but doesn't have a clean version."
                " Metadata is likely corrupted. Dropping object from the DB.\n",
                cur.oid.inode, cur.oid.stripe
            );
            // 放弃无法拼齐的覆盖计划。
            v.clear();
            // 取消写入结果，避免尝试向不存在的数据块写入。
            has_writes = false;
            // 改走无旧块的删除清理路径，丢弃这段对象历史。
            has_delete = skip_copy = true;
            // 清空复制计数，避免读路径误判存在进行中的覆盖。
            copy_count = 0;
            // 取消临时清位和校验补齐阶段。
            fill_incomplete = false;
            // 撤销旧数据补读需求。
            read_to_fill_incomplete = 0;
            // 交回主流程，由无有效旧块的分支清理脏表。
            return;
        }
        // 取得旧块内部位图，用它区分真实数据与零洞。
        uint8_t *bmp_ptr = bs->get_clean_entry_bitmap(old_clean_loc, 0);
        // 记录补齐过程中已经由片段或零洞提供的字节数。
        uint64_t fulfilled = 0;
        // 从复制向量末尾寻找最后一个实际数据片段。
        int last = v.size()-1;
        // 末尾额外的校验补读项不参与有效范围边界计算。
        while (last >= 0 && (v[last].copy_flags & COPY_BUF_CSUM_FILL))
            // 逐项跳过辅助读描述，直到找到最后一个覆盖片段。
            last--;
        // 把首尾范围扩到校验块边界，插入零洞并登记必须读取的旧数据段数。
        read_to_fill_incomplete = bs->fill_partial_checksum_blocks(
            v, fulfilled, bmp_ptr, NULL, false, NULL, v[0].offset/bs->dsk.csum_block_size * bs->dsk.csum_block_size,
            ((v[last].offset+v[last].len-1) / bs->dsk.csum_block_size + 1) * bs->dsk.csum_block_size,
            0, bs->dsk.data_block_size
        );
    }
    // 部分覆盖同时遇到新大写时，先发布大写再做原地校验更新。
    else if (fill_incomplete && clean_init_bitmap)
    {
        // If we actually have partial checksum block overwrites AND a new clean_loc
        // at the same time then we can't use our fancy checksum block mutation algorithm.
        // So in this case we'll have to first flush the clean write separately.
        // 从原目标回退到作为基准的最近一次大写。
        while (!IS_BIG_WRITE(dirty_end->second.state))
        {
            // 扫描已经确认存在大写，回退不得越过表头。
            assert(dirty_end != bs->dirty_db.begin());
            // 将本轮清理终点逐步退到大写记录。
            dirty_end--;
        }
        // 先把原目标重新排队，保留大写之后的小写任务。
        flusher->enqueue_flush(cur);
        // 本轮只发布大写版本，后续小写仍留在脏表。
        cur.version = dirty_end->first.version;
#ifdef BLOCKSTORE_DEBUG
        printf("Partial checksum block overwrites found - rewinding flush back to %jx:%jx v%ju\n", cur.oid.inode, cur.oid.stripe, cur.version);
#endif
        // 舍弃原先为更高版本准备的复制计划。
        v.clear();
        // 本轮大写数据已在目标位置，无需从日志复制。
        copy_count = 0;
        // 推迟部分覆盖处理，待大写成为干净基准后再执行。
        fill_incomplete = false;
        // 本轮不再安排用于拼接小写校验块的旧数据读。
        read_to_fill_incomplete = 0;
    }
}

// 分别安排旧数据补读和磁盘日志读取，实际完成由后续阶段等待。
bool journal_flusher_co::read_dirty(int wait_base)
{
    // 恢复旧数据读取时从原片段申请提交槽。
    if (wait_state == wait_base)        goto resume_0;
    // 恢复日志读取时沿用已分配的片段缓冲。
    else if (wait_state == wait_base+1) goto resume_1;
    // 首次进入时清零普通读写和日志读两套在途计数。
    wait_count = wait_journal_count = 0;
    // 清除上一对象留下的坏块位置。
    mangle_csum_blocks.clear();
    // 日志已在内存且无需补读旧内容时没有设备读取任务。
    if (bs->journal.inmemory && !read_to_fill_incomplete)
    {
        // Happy path: nothing to read :)
        // 可以直接开始准备元数据，现有片段地址已经可用。
        return true;
    }
    // 从尾部按倒数下标遍历补读描述，前方插入切片后仍可定位下一项。
    for (i = 1; i <= v.size() && (v[v.size()-i].copy_flags & COPY_BUF_CSUM_FILL); i++)
    {
        // 日志补读由后面的日志设备读取循环统一安排。
        if (v[v.size()-i].copy_flags & COPY_BUF_JOURNAL)
            // 跳过日志来源，当前循环只处理数据区旧内容。
            continue;
        // Read old data from disk to calculate checksums
        // 先申请提交槽，避免重试时重复分配旧数据缓冲。
        await_sqe(0);
        // 按恢复后仍有效的倒数下标取得当前补读项。
        auto & vi = v[v.size()-i];
        // 补读描述必须指向非空区间。
        assert(vi.len != 0);
        // 为整个旧数据补读范围分配对齐缓冲。
        vi.buf = memalign_or_die(MEM_ALIGNMENT, vi.len);
        // 把请求长度设为完整补读范围的字节数。
        data->iov = (struct iovec){ vi.buf, (size_t)vi.len };
        // 旧数据补读计入普通 I/O，完成时核对读回长度。
        data->callback = simple_callback_r;
        // 从旧数据块起点加上对象内偏移读取校验所需内容。
        io_uring_prep_readv(
            sqe, bs->dsk.data_fd, &data->iov, 1, bs->dsk.data_offset + old_clean_loc + vi.offset
        );
        // 登记尚未完成的旧数据读。
        wait_count++;
        // 在补读范围中重新找空隙，只让旧数据补上较新片段未覆盖的位置。
        bs->find_holes(v, vi.offset, vi.offset+vi.len, [this, buf = (uint8_t*)vi.buf-vi.offset](int pos, bool alloc, uint32_t cur_start, uint32_t cur_end)
        {
            // 已经由日志或零洞提供的区间不能再被旧数据替换。
            if (!alloc)
            {
                // 按对象内顺序插入指向补读缓冲的切片。
                v.insert(v.begin()+pos, (copy_buffer_t){
                    // 标记为旧数据，只参与校验拼接，不作为日志写回。
                    .copy_flags = COPY_BUF_DATA,
                    // 记录需要补入的对象内起点。
                    .offset = cur_start,
                    // 只引用空隙实际需要的字节数。
                    .len = cur_end-cur_start,
                    // 从整段补读缓冲中定位当前空隙，避免再复制数据。
                    .buf = buf+cur_start,
                });
                // 告诉空隙扫描器本次新增了一项，继续时跳过它。
                return 1;
            }
            // 已覆盖范围没有新增描述，无需修正扫描下标。
            return 0;
        });
    }
    // 日志未常驻内存时再安排日志设备读。
    if (!bs->journal.inmemory)
    {
        // 按向量下标遍历所有普通日志片段及扩展补读项。
        for (i = 0; i < v.size(); i++)
        {
            // 只读取独立日志片段和日志补读缓冲，合并切片共享后者。
            if (v[i].copy_flags == COPY_BUF_JOURNAL ||
                v[i].copy_flags == (COPY_BUF_JOURNAL | COPY_BUF_CSUM_FILL))
            {
                // Read journal data from disk
                // 扩展补读可能已提前分配缓冲，不能覆盖已有地址。
                if (!v[i].buf)
                    // 为尚无缓冲的普通日志片段分配对齐空间。
                    v[i].buf = memalign_or_die(MEM_ALIGNMENT, v[i].len);
                // 提交槽不足时保留下标和缓冲，下轮直接续排。
                await_sqe(1);
                // 用当前日志范围的实际地址和长度构造读向量。
                data->iov = (struct iovec){ v[i].buf, (size_t)v[i].len };
                // 日志读完成后只扣减日志计数，便于与其他读取交叠。
                data->callback = simple_callback_rj;
                // 日志设备起始偏移加上片段源位置，得到实际读取地址。
                io_uring_prep_readv(
                    sqe, bs->dsk.journal_fd, &data->iov, 1, bs->journal.offset + v[i].disk_offset
                );
                // 记录仍需等待的日志读请求数。
                wait_journal_count++;
            }
        }
    }
    // 全部所需读取均已准备，返回时设备可能尚未完成。
    return true;
}

// 为元数据读改写取得目标块，并在换址时额外取得旧块。
bool journal_flusher_co::modify_meta_do_reads(int wait_base)
{
    // 目标块尚未排读时从第一个读取步骤继续。
    if (wait_state == wait_base)        goto resume_0;
    // 旧块申请中断时跳过已取得的目标块，避免重复加引用。
    else if (wait_state == wait_base+1) goto resume_1;
resume_0:
    // 先取得目标数据位置对应的元数据缓冲及槽位。
    if (!modify_meta_read(clean_loc, meta_new, wait_base+0))
        // 目标块申请受阻时等待下轮重试。
        return false;
    // 跳过块内前序条目和固定头，定位目标条目的内部位图。
    new_clean_bitmap = (uint8_t*)meta_new.buf + meta_new.pos*bs->dsk.clean_entry_size + sizeof(clean_disk_entry);
    // 旧位置存在且与新位置不同，才需要清除另一条元数据记录。
    if (old_clean_loc != UINT64_MAX && old_clean_loc != clean_loc)
    {
    resume_1:
        // 取得旧位置对应的元数据块，同扇区时可以复用目标缓冲。
        if (!modify_meta_read(old_clean_loc, meta_old, wait_base+1))
            // 旧块尚未准备好时保留目标块引用。
            return false;
    }
    else
        // 没有旧块读取任务时清除上个对象遗留的提交标记。
        meta_old.submitted = false;
    // 元数据缓冲已取得，内容是否就绪仍由等待函数确认。
    return true;
}

// 先收齐本协程普通 I/O，再确认借用的共享元数据块可读。
bool journal_flusher_co::wait_meta_reads(int wait_base)
{
    // 恢复本协程的完成计数检查。
    if (wait_state == wait_base)        goto resume_0;
    // 已发布自己的读取结果后，只需复查其他协程的共享块。
    else if (wait_state == wait_base+1) goto resume_1;
resume_0:
    // 普通计数还可能包含旧数据补读或后续的数据写入。
    if (wait_count > 0)
    {
        // 保留等待本地 I/O 的阶段编号。
        wait_state = wait_base+0;
        // 计数清零前不能把本协程读取的块标为可用。
        return false;
    }
    // Our own reads completed
    // 只有实际发起目标块读取的协程负责发布就绪状态。
    if (meta_new.submitted)
    {
        // 目标元数据整块已读完，其他借用者可以使用。
        meta_new.it->second.state = META_BLOCK_READ;
        // 唤醒可能正在等待该共享块的其他协程。
        bs->ringloop->wakeup();
    }
    // 旧块由本协程独立发起读取时也需发布就绪。
    if (meta_old.submitted)
    {
        // 把原位置对应的共享扇区标为已读。
        meta_old.it->second.state = META_BLOCK_READ;
        // 通知借用旧扇区的其他任务继续检查。
        bs->ringloop->wakeup();
    }
resume_1:
    // 非驻留模式下，目标块或确需借用的旧块仍未读完就继续等。
    if (!bs->inmemory_meta && (meta_new.it->second.state == META_BLOCK_UNREAD ||
        (old_clean_loc != UINT64_MAX && old_clean_loc != clean_loc) && meta_old.it->second.state == META_BLOCK_UNREAD))
    {
        // Metadata block is being read by another coroutine
        // 保存共享块等待点，避免再次发布自己的读完成。
        wait_state = wait_base+1;
        // 让出执行，等待真正的提交者更新共享状态。
        return false;
    }
    // All reads completed
    // 所有需要的元数据现已可用，调用者可以操作条目。
    return true;
}

// 把数据块字节位置换算成元数据扇区及槽位，并复用并发读取。
bool journal_flusher_co::modify_meta_read(uint64_t meta_loc, flusher_meta_write_t &wr, int wait_base)
{
    // 若已建共享记录但未取得提交槽，直接续排该次读取。
    if (wait_state == wait_base)
        // 绕过重复查表和加引用，保持本协程为首次读取者。
        goto resume_0;
    // We must check if the same sector is already in memory if we don't keep all metadata in memory all the time.
    // And yet another option is to use LSM trees for metadata, but it sophisticates everything a lot,
    // so I'll avoid it as long as I can.
    // 默认只借用缓冲，只有新发起设备读取时才承担完成发布责任。
    wr.submitted = false;
    // 先换算数据块号，再按每个元数据块能放的条目数求扇区字节偏移。
    wr.sector = ((meta_loc / bs->dsk.data_block_size) / (bs->dsk.meta_block_size / bs->dsk.clean_entry_size)) * bs->dsk.meta_block_size;
    // 用数据块号取余得到元数据块内的条目下标。
    wr.pos = ((meta_loc / bs->dsk.data_block_size) % (bs->dsk.meta_block_size / bs->dsk.clean_entry_size));
    // 元数据全量常驻时无需维护临时扇区缓存。
    if (bs->inmemory_meta)
    {
        // 从常驻元数据缓冲基址直接定位目标块。
        wr.buf = (uint8_t*)bs->metadata_buffer + wr.sector;
        // 常驻内容可直接使用，不产生异步读等待。
        return true;
    }
    // 按元数据扇区相对偏移查找其他协程已经取得的缓冲。
    wr.it = flusher->meta_sectors.find(wr.sector);
    // 首次访问此扇区的协程负责分配和读取整块。
    if (wr.it == flusher->meta_sectors.end())
    {
        // Not in memory yet, read it
        // 为设备整块读取申请满足对齐要求的缓冲。
        wr.buf = memalign_or_die(MEM_ALIGNMENT, bs->dsk.meta_block_size);
        // 先登记共享记录，提交槽不足时其他协程也能发现正在准备的块。
        wr.it = flusher->meta_sectors.emplace(wr.sector, (meta_sector_t){
            // 缓存偏移与共享表的扇区键保持一致。
            .offset = wr.sector,
            // 缓冲长度固定为一个元数据块的字节数。
            .len = bs->dsk.meta_block_size,
            // 初始标为未读，借用者不得提前把内容视为有效。
            .state = META_BLOCK_UNREAD, // 0 = not read yet
            // 共享记录保存此次读取实际填充的缓冲地址。
            .buf = wr.buf,
            // 首次取得者持有一份引用，最后归还者负责释放。
            .usage_count = 1,
        }).first;
        // 从这里恢复可沿用已登记的共享缓冲和初始引用。
        await_sqe(0);
        // 读取完整扇区，后续更新只修改其中一个对象条目。
        data->iov = (struct iovec){ wr.it->second.buf, (size_t)bs->dsk.meta_block_size };
        // 通过普通读回调确认完整读取并扣减在途计数。
        data->callback = simple_callback_r;
        // 记录本协程负责将共享状态从未读改成可读。
        wr.submitted = true;
        // 跳过元数据首块并叠加设备起点与目标扇区偏移。
        io_uring_prep_readv(
            sqe, bs->dsk.meta_fd, &data->iov, 1, bs->dsk.meta_offset + bs->dsk.meta_block_size + wr.sector
        );
        // 将该元数据读计入本协程普通等待数。
        wait_count++;
    }
    else
    {
        // 直接借用已有缓冲，尚未完成的读由原提交者负责。
        wr.buf = wr.it->second.buf;
        // 增加借用计数，避免原提交者提前释放共享块。
        wr.it->second.usage_count++;
    }
    // 返回已取得的缓冲描述，借用者仍须等待共享就绪。
    return true;
}

// 把内存干净索引调整到与刚修改的元数据条目一致。
void journal_flusher_co::update_clean_db()
{
    // 定位当前对象所属的干净索引分片。
    auto & clean_db = bs->clean_db_shard(cur.oid);
    // 删除版本对应的磁盘条目已清零。
    if (has_delete)
    {
        // 移除内存映射，使后续索引查找不再返回旧位置。
        clean_db.erase(cur.oid);
    }
    else
    {
        // 写入结果覆盖或新建该对象的干净版本记录。
        clean_db[cur.oid] = {
            // 记录本轮实际发布的稳定版本号。
            .version = cur.version,
            // 保存相对数据区起点的字节位置，供后续读取定位。
            .location = clean_loc,
        };
    }
}

// 在元数据同步阶段结束后回收旧数据块，仍有读者时推迟复用。
void journal_flusher_co::free_data_blocks()
{
    // 对象换址时只回收真实存在且不再作为目标的旧块。
    if (old_clean_loc != UINT64_MAX && old_clean_loc != clean_loc)
    {
        // 按旧块字节位置查找尚在使用它的读取记录。
        auto uo_it = bs->used_clean_objects.find(old_clean_loc);
        // 有读者在途就不能立即把旧位置分配给新写入。
        bool used = uo_it != bs->used_clean_objects.end();
#ifdef BLOCKSTORE_DEBUG
        printf("%s block %ju from %jx:%jx v%ju (new location is %ju)\n",
            used ? "Postpone free" : "Free",
            old_clean_loc / bs->dsk.data_block_size,
            cur.oid.inode, cur.oid.stripe, cur.version,
            clean_loc / bs->dsk.data_block_size);
#endif
        // 旧块仍被引用时将回收责任交给最后一个读者。
        if (used)
            // 登记待释放标志，读路径引用归零后再清分配位。
            uo_it->second.was_freed = true;
        else
            // 没有读者时把字节位置换算成块号并立即归还分配器。
            bs->data_alloc->set(old_clean_loc / bs->dsk.data_block_size, false);
    }
    // 删除不发生换址，但同样需要释放原对象的数据块。
    if (has_delete)
    {
        // 删除路径应沿用旧位置，不能误释放另一个新块。
        assert(clean_loc == old_clean_loc);
        // 检查删除前是否还有读请求持有该位置。
        auto uo_it = bs->used_clean_objects.find(old_clean_loc);
        // 根据读取引用选择延迟回收或立即释放。
        bool used = uo_it != bs->used_clean_objects.end();
#ifdef BLOCKSTORE_DEBUG
        printf("%s block %ju from %jx:%jx v%ju (delete)\n",
            used ? "Postpone free" : "Free",
            old_clean_loc / bs->dsk.data_block_size,
            cur.oid.inode, cur.oid.stripe, cur.version);
#endif
        // 删除并不取消已经发出的旧块读取。
        if (used)
            // 让最后一个读者完成后归还删除对象的空间。
            uo_it->second.was_freed = true;
        else
            // 无人读取时立即清除该数据块的分配位。
            bs->data_alloc->set(old_clean_loc / bs->dsk.data_block_size, false);
    }
}

// 将同类设备同步合并成批次，让多个刷盘协程共享一次完成信号。
bool journal_flusher_co::fsync_batch(bool fsync_meta, int wait_base)
{
    // 恢复已加入批次但尚未取得提交槽的同步请求。
    if (wait_state == wait_base)        goto resume_0;
    // 重新检查批次是否可提交或已经被其他协程完成。
    else if (wait_state == wait_base+1) goto resume_1;
    // 继续等待本协程已经发出的同步请求。
    else if (wait_state == wait_base+2) goto resume_2;
    // 按同步目标选择配置，关闭对应同步时直接通过该阶段。
    if (!(fsync_meta ? bs->disable_meta_fsync : bs->disable_data_fsync))
    {
        // 从最近创建的同步批次开始寻找可加入者。
        cur_sync = flusher->syncs.end();
        // 逆向遍历现存批次，直到命中或检查完全部批次。
        while (cur_sync != flusher->syncs.begin())
        {
            // 退到前一个有效批次，避免解引用尾后位置。
            cur_sync--;
            // 只合并相同设备类别且尚未提交的批次。
            if (cur_sync->fsync_meta == fsync_meta && cur_sync->state == 0)
            {
                // 复用已有批次，跳过新建步骤。
                goto sync_found;
            }
        }
        // 没有可加入的批次时在链表尾部创建新批次。
        cur_sync = flusher->syncs.emplace(flusher->syncs.end(), (flusher_sync_t){
            // 记录本批同步元数据设备还是数据设备。
            .fsync_meta = fsync_meta,
            // 新批次尚未登记任何等待协程。
            .ready_count = 0,
            // 初始状态允许其他协程继续加入。
            .state = 0,
        });
    sync_found:
        // 为本协程持有一份批次引用，离开时再归还。
        cur_sync->ready_count++;
        // 增加全局等待同步的协程数，用于判断是否还要积攒。
        flusher->syncing_flushers++;
    resume_1:
        // 只有尚未发出的批次可由当前协程尝试提交。
        if (cur_sync->state == 0)
        {
            // 全部活跃协程都在等同步，或队列已空时，不再等待更多成员。
            if (flusher->syncing_flushers >= flusher->active_flushers || !flusher->flush_queue.size())
            {
                // Sync batch is ready. Do it.
                // 申请同步操作的提交槽，受阻时保留本次批次成员资格。
                await_sqe(0);
                // 同步成功应返回零，清空向量以复用写完成检查。
                data->iov = { 0 };
                // 由统一写回调处理同步结果及在途计数。
                data->callback = simple_callback_w;
                // 按批次类型选择文件描述符，准备仅同步数据所需内容的请求。
                io_uring_prep_fsync(sqe, fsync_meta ? bs->dsk.meta_fd : bs->dsk.data_fd, IORING_FSYNC_DATASYNC);
                // 批次进入在途状态，后续普通加入者不能再合并进来。
                cur_sync->state = 1;
                // 发起者负责等待本次设备同步的完成回调。
                wait_count++;
            resume_2:
                // 同步请求还未返回时不能通知其他成员继续。
                if (wait_count > 0)
                {
                    // 保存发起者专用等待点，避免再次提交同步。
                    wait_state = wait_base+2;
                    // 交还事件环，等待设备报告同步结果。
                    return false;
                }
                // Sync completed. All previous coroutines waiting for it must be resumed
                // 回调完成后将整个批次标成已完成。
                cur_sync->state = 2;
                // 唤醒共享本次同步的所有等待协程。
                bs->ringloop->wakeup();
            }
            else
            {
                // Wait until someone else sends and completes a sync.
                // 仍有其他活跃工作且队列未空时暂等更多协程加入。
                wait_state = wait_base+1;
                // 保留批次引用，下一轮复查是否达到提交条件。
                return false;
            }
        }
        // 其他成员已发出同步时只等待其发布完成状态。
        else if (cur_sync->state == 1)
        {
            // Wait for fsync completion
            // 记录批次状态复查点，无需等待自己的设备回调。
            wait_state = wait_base+1;
            // 让出执行，避免为同批次重复发同步。
            return false;
        }
        // 同步完成后当前协程退出全局等待计数。
        flusher->syncing_flushers--;
        // 归还本协程持有的一份批次引用。
        cur_sync->ready_count--;
        // 所有参与者都已观察到完成后才能销毁该批次。
        if (cur_sync->ready_count == 0)
        {
            // 删除无人继续引用的同步记录。
            flusher->syncs.erase(cur_sync);
        }
    }
    // 对应同步已完成或配置允许跳过，调用者可推进下一阶段。
    return true;
}

// 根据日志引用更新可回放起点，先写设备再允许内存分配复用空间。
bool journal_flusher_co::trim_journal(int wait_base)
{
    // 恢复日志回收权的竞争检查。
    if (wait_state == wait_base)        goto resume_0;
    // 继续申请日志起始块写入的提交槽。
    else if (wait_state == wait_base+1) goto resume_1;
    // 等待日志起始块写入完成。
    else if (wait_state == wait_base+2) goto resume_2;
    // 继续申请日志设备同步的提交槽。
    else if (wait_state == wait_base+3) goto resume_3;
    // 等待日志同步完成，恢复后再推进内存边界。
    else if (wait_state == wait_base+4) goto resume_4;
    // 按环形顺序找首个仍有引用的扇区，全部空闲时取下一写入位置。
    new_trim_pos = bs->journal.get_trim_pos();
    // 候选起点不同于当前已用起点时才需要重写日志头。
    if (new_trim_pos != bs->journal.used_start)
    {
    resume_0:
        // Wait for other coroutines trimming the journal, if any
        // 其他协程正在更新共享日志头时必须等待。
        if (flusher->trimming)
        {
            // 记录等待回收权的恢复点。
            wait_state = wait_base+0;
            // 让当前持有者先完成日志头写入和边界发布。
            return false;
        }
        // 取得共享日志首块的独占更新权，跨异步等待保持占用。
        flusher->trimming = true;
        // Recheck the position with the "lock" taken
        // 等待期间引用和起点可能改变，取得占用后重新计算候选。
        new_trim_pos = bs->journal.get_trim_pos();
        // 重新计算仍可前进时才准备新的起始记录。
        if (new_trim_pos != bs->journal.used_start)
        {
            // First update journal "superblock" and only then update <used_start> in memory
            // 先取得提交槽，避免未能排写时改动共享起始记录。
            await_sqe(1);
            // 重建日志起始记录，供下次启动确定回放边界和校验布局。
            *((journal_entry_start*)flusher->journal_superblock) = {
                // 计算新记录校验前先清除原校验字段。
                .crc32 = 0,
                // 写入日志格式识别标记，供启动读取时验证。
                .magic = JOURNAL_MAGIC,
                // 将首条记录标为日志起始记录。
                .type = JE_START,
                // 无数据校验且原记录为第一版时保留旧长度，否则使用第二版长度。
                .size = ((!bs->dsk.data_csum_type && ((journal_entry_start*)flusher->journal_superblock)->version == JOURNAL_VERSION_V1)
                    ? (uint32_t)JE_START_V1_SIZE : (uint32_t)JE_START_V2_SIZE),
                // 清空保留字段，避免带入旧首块内容。
                .reserved = 0,
                // 保存首个仍需保留的日志字节位置。
                .journal_start = new_trim_pos,
                // 版本号与所选记录长度一致，启用数据校验时使用第二版。
                .version = (uint64_t)(!bs->dsk.data_csum_type && ((journal_entry_start*)flusher->journal_superblock)->version == JOURNAL_VERSION_V1
                    ? JOURNAL_VERSION_V1 : JOURNAL_VERSION_V2),
                // 在起始记录中保存当前数据校验算法标识。
                .data_csum_type = bs->dsk.data_csum_type,
                // 保存每个校验块的字节数，供恢复时解释日志数据。
                .csum_block_size = bs->dsk.csum_block_size,
            };
            // 按日志条目格式计算新起始记录的完整性校验。
            ((journal_entry_start*)flusher->journal_superblock)->crc32 = je_crc32((journal_entry*)flusher->journal_superblock);
            // 即使起始记录较短，也按一个完整日志块准备写入。
            data->iov = (struct iovec){ flusher->journal_superblock, (size_t)bs->dsk.journal_block_size };
            // 用普通写回调核对日志首块是否完整写出。
            data->callback = simple_callback_w;
            // 写到日志区域的设备起点，暂不改变内存中的已用边界。
            io_uring_prep_writev(sqe, bs->dsk.journal_fd, &data->iov, 1, bs->journal.offset);
            // 登记日志头写入，完成前不能复用其缓冲或推进起点。
            wait_count++;
        resume_2:
            // 等待首块写回调确认成功。
            if (wait_count > 0)
            {
                // 保留写完成等待点，恢复时不重复生成起始记录。
                wait_state = wait_base+2;
                // 让出执行，继续持有日志回收权。
                return false;
            }
            // 未关闭日志同步时，首块写完后还必须执行设备同步。
            if (!bs->disable_journal_fsync)
            {
                // 为日志同步单独申请提交槽。
                await_sqe(3);
                // 要求日志设备同步刚更新的起始记录。
                io_uring_prep_fsync(sqe, bs->dsk.journal_fd, IORING_FSYNC_DATASYNC);
                // 同步请求成功返回零，按零长度复用写结果检查。
                data->iov = { 0 };
                // 完成回调检查同步错误并扣减在途数。
                data->callback = simple_callback_w;
                // 登记尚未完成的日志同步。
                wait_count++;
            resume_4:
                // 同步未返回时内存中的旧起点仍然有效。
                if (wait_count > 0)
                {
                    // 保存同步完成等待点，避免重复发出同步。
                    wait_state = wait_base+4;
                    // 将执行权交还事件环，等待持久化步骤结束。
                    return false;
                }
            }
            // 区分回绕和未回绕两种区间，检查脏区起点是否落在刚回收的范围内。
            if (new_trim_pos < bs->journal.used_start
                ? (bs->journal.dirty_start >= bs->journal.used_start || bs->journal.dirty_start < new_trim_pos)
                : (bs->journal.dirty_start >= bs->journal.used_start && bs->journal.dirty_start < new_trim_pos))
            {
                // 脏区起点已被回收越过时，将它一同推进到新边界。
                bs->journal.dirty_start = new_trim_pos;
            }
            // 日志头更新及所需同步结束后，才向空间分配路径公布新起点。
            bs->journal.used_start = new_trim_pos;
#ifdef BLOCKSTORE_DEBUG
            printf("Journal trimmed to %08jx (next_free=%08jx dirty_start=%08jx)\n", bs->journal.used_start, bs->journal.next_free, bs->journal.dirty_start);
#endif
            // 专门清空日志且已无待刷项时，检查是否可以结束进程。
            if (bs->journal.flush_journal && !flusher->flush_queue.size())
            {
                // 清空完成要求已用起点追上下一写入位置。
                assert(bs->journal.used_start == bs->journal.next_free);
                printf("Journal flushed\n");
                // 确认日志清空后以成功状态退出。
                exit(0);
            }
            // 推进日志等待计数并唤醒主循环，让缺空间的请求重新尝试。
            bs->wakeup_wait_journal();
        }
        // 取得占用后发现边界不再变化，且没有其他推进来源时也要唤醒等待者。
        else if (!flusher->may_advance_except_one())
        {
            // 让等待请求重新判断空间状态，避免无人再触发检查。
            bs->wakeup_wait_journal();
        }
        // 完成本次独占回收尝试后重置周期计数。
        flusher->journal_trim_counter = 0;
        // 归还日志首块更新权，允许下一协程重新计算边界。
        flusher->trimming = false;
    }
    // 初次检查即无法回收且没有其他任务可推进时，不让等待者永久挂起。
    else if (!flusher->may_advance_except_one())
    {
        // 即使起点未变也通知上层复查能否继续等待。
        bs->wakeup_wait_journal();
    }
    // 本轮回收检查已经结束，返回成功不代表一定释放了空间。
    return true;
}

} // namespace v1
