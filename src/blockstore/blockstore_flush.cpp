// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "blockstore_impl.h"
#include "blockstore_internal.h"
#include "crc32c.h"
#include "allocator.h"

#define META_BLOCK_UNREAD 0
#define META_BLOCK_READ 1

// FIXME rename to compactor_t
// 为块存储预建全部合并协程，运行时只调整参与调度的数组范围。
journal_flusher_t::journal_flusher_t(blockstore_impl_t *bs)
{
    // 保留所属实例，后续从这里访问堆、设备参数和事件循环。
    this->bs = bs;
    // 最大值决定预分配容量，最小值保证写深度较低时仍有后台处理能力。
    this->max_flusher_count = bs->max_flusher_count;
    this->min_flusher_count = bs->min_flusher_count;
    // 初次调度从最低并发开始，后续按实际写深度调整目标。
    this->cur_flusher_count = bs->min_flusher_count;
    this->target_flusher_count = bs->min_flusher_count;
    // 预建协程尚未取得对象，也没有正在等待的同步工作。
    active_flushers = 0;
    // 一次构造整个数组，使回调捕获的协程地址在扩缩调度范围时保持不变。
    co = new journal_flusher_co[max_flusher_count];
    // 为每个可能同时工作的协程准备独立的合并材料。
    for (int i = 0; i < max_flusher_count; i++)
    {
        // 数组下标同时用于识别零号协程和排除自身的重复对象查找。
        co[i].co_id = i;
        // 回调执行时通过所属块存储报告进展和磁盘错误。
        co[i].bs = bs;
        // 连续申请三份等长位图，首段存合并后的内部有效位。
        co[i].new_bmp = (uint8_t*)malloc_or_die(3*bs->dsk.clean_entry_bitmap_size);
        // 第二段保存对外发布的位图，不与内部有效位做按位合并。
        co[i].new_ext_bmp = co[i].new_bmp + bs->dsk.clean_entry_bitmap_size;
        // 第三段暂存覆盖前打孔的旧位图，避免破坏最终合并位图。
        co[i].punch_bmp = co[i].new_bmp + 2*bs->dsk.clean_entry_bitmap_size;
        // 未配置分块校验时无需为每个协程保留校验数组。
        if (bs->dsk.csum_block_size > 0)
        {
            // 数据块字节数除以校验粒度得到项数，校验类型低八位给出每项字节数。
            co[i].new_csums = (uint8_t*)malloc_or_die(bs->dsk.data_block_size / bs->dsk.csum_block_size * (bs->dsk.data_csum_type & 0xFF));
        }
        // 绑定调度器，后续通过它查找同对象任务并加入共享同步批次。
        co[i].flusher = this;
    }
}

// 初始化空闲恢复点和可复用的完成回调，等待数由各轮任务设置。
journal_flusher_co::journal_flusher_co()
{
    // 零表示尚无需要恢复的 I/O 或堆修改阶段。
    wait_state = 0;
    // 日志读取和基底补读共用本回调，完成顺序不影响剩余读数。
    simple_callback_r = [this](ring_data_t* data)
    {
        // 通知块存储本轮有进展，避免把刚完成的读取视为停滞。
        bs->live = true;
        // 短读和负错误码都不能提供完整的校验或复制材料。
        if (data->res != data->iov.iov_len)
            // 磁盘读失败直接终止进程，不让残缺数据进入原地覆盖。
            bs->disk_error_abort("read operation during flush", data->res, data->iov.iov_len);
        // 最后一笔完整读取返回后，读阶段可以继续验算。
        wait_count--;
    };
    // 数据写、超级块写和预期返回零的设备同步共用完成检查。
    simple_callback_w = [this](ring_data_t* data)
    {
        // 写或同步回调到达也计作事件循环取得进展。
        bs->live = true;
        // 普通写须返回全部字节，同步请求的空向量要求结果恰为零。
        if (data->res != data->iov.iov_len)
            // 无法确认完整写入时终止进程，不能继续发布合并后的元数据。
            bs->disk_error_abort("write operation during flush", data->res, data->iov.iov_len);
        // 只在结果符合预期后扣减本阶段在途数。
        wait_count--;
    };
}

// 连同当前未参与调度的预建协程一起析构。
journal_flusher_t::~journal_flusher_t()
{
    // 数组析构逐个调用协程析构函数，归还各自的工作区。
    delete[] co;
}

// 释放协程持有的长期工作区及最后一轮遗留的读缓冲。
journal_flusher_co::~journal_flusher_co()
{
    // 只有启用分块校验的协程才分配了该数组。
    if (new_csums)
    {
        // 校验数组独立分配，不属于下方的位图工作区。
        free(new_csums);
        new_csums = NULL;
    }
    // 三份位图只有首地址拥有分配，不能分别释放各段。
    if (new_bmp)
    {
        // 一次归还内部位图、外部位图和打孔位图占用的内存。
        free(new_bmp);
        new_bmp = NULL;
    }
    // 清除指向已释放分配内部的两个别名。
    new_ext_bmp = NULL;
    punch_bmp = NULL;
    // 未进入下一轮扫描时，读向量仍可能保留上次分配的缓冲。
    free_buffers();
}

// 前台同步通过此计数判断后台是否正在确认一批设备写入。
int journal_flusher_t::get_syncing_buffer()
{
    // 非零时 do_sync 暂缓发起自己的同步并在后续循环重查。
    return syncing_buffer;
}

// 让意图写识别已加入版本链但元数据尚在写回的合并记录。
uint64_t journal_flusher_t::get_flushing_lsn(object_id oid)
{
    // 以 inode 和条带组成的完整对象标识查找本轮合并边界。
    auto it = flushing.find(oid);
    // 对象不在占用表时没有正在发布的合并记录。
    if (it == flushing.end())
    {
        // 合并只登记非零 LSN，因此零可表示未命中。
        return 0;
    }
    // 若大写的 LSN 与此值相同，意图写还要核查更早的记录。
    return it->second;
}

// 安全停止检查据此判断后台合并或同步是否仍未收尾。
bool journal_flusher_t::is_active()
{
    // 只看已进入活动阶段的工作，队列里尚未领取的对象不计入。
    return active_flushers > 0;
}

// 空间不足的前台请求要求后台即使未达到队列阈值也尝试合并。
void journal_flusher_t::request_trim()
{
    // 每个等待者持有一份引用，其他请求恢复时不会撤销本次需求。
    force_start++;
    // 主动唤醒事件循环，避免所有前台请求都在等空间而无人推动回收。
    bs->ringloop->wakeup();
}

// check_wait 观察到合并计数超过请求记录的值后调用。
void journal_flusher_t::release_trim()
{
    // 只撤销这一名空间等待者持有的强制调度引用。
    force_start--;
}

// Ask for an fsync. Used when a new entry depends on another not-yet-durable entry
// 新条目受前序条目落盘位置限制时，要求零号协程推进持久化水位。
void journal_flusher_t::request_fsync()
{
    // 即使当前没有足够多的可合并对象也要启动后台调度。
    force_start++;
    // 单独记录同步需求，避免只尝试取队而没有推进前序 LSN。
    force_fsync++;
    // 让下一轮尽快检查是否有尚未同步的设备写入。
    bs->ringloop->wakeup();
}

// 前台确认所依赖的 LSN 已达到持久化水位后解除等待。
void journal_flusher_t::release_fsync()
{
    // 对称撤销本请求登记的同步需求和强制调度需求。
    force_fsync--;
    force_start--;
}

void journal_flusher_t::dump_diagnostics()
{
    printf(
        "Compaction queue: %u items + %u future, data: %ju/%ju blocks used, buffer: %ju/%ju bytes used, meta: %ju/%ju bytes used, %u/%ju blocks nearfull\n",
        bs->heap->get_compact_queue_size(), bs->heap->get_to_compact_count(),
        bs->heap->get_data_used_space()/bs->dsk.data_block_size, bs->dsk.block_count,
        bs->heap->get_buffer_area_used_space(), bs->dsk.journal_len,
        bs->heap->get_meta_used_space(), bs->heap->get_meta_total_space(),
        bs->heap->get_meta_nearfull_blocks(), bs->dsk.meta_area_size/bs->dsk.meta_block_size-1
    );
}

// 每轮根据前台写负载调整并发，并推进仍有工作或被强制启动的协程。
void journal_flusher_t::loop()
{
    // 用当前写 I/O 深度的两倍作为本轮目标协程数。
    target_flusher_count = bs->write_iodepth*2;
    // 写入很少时仍保留配置要求的最低后台并发。
    if (target_flusher_count < min_flusher_count)
        target_flusher_count = min_flusher_count;
    // 高写深度下最多启用已经预分配的协程数。
    else if (target_flusher_count > max_flusher_count)
        target_flusher_count = max_flusher_count;
    // 扩容只需扩大遍历范围，已有协程的恢复位置保持不变。
    if (target_flusher_count > cur_flusher_count)
        cur_flusher_count = target_flusher_count;
    // 缩容只能移出尾部空闲协程，不能丢下尚需恢复的任务。
    else if (target_flusher_count < cur_flusher_count)
    {
        // 每轮尝试移出一个尾部成员，达到目标或遇到挂起任务就停。
        while (target_flusher_count < cur_flusher_count)
        {
            // 尾部仍保存恢复点时必须继续调度它，前面的空闲槽也暂时保留。
            if (co[cur_flusher_count-1].wait_state)
                break;
            // 仅缩小活动数组范围，不释放这个协程的工作区。
            cur_flusher_count--;
        }
    }
    // 保存进入本轮时的活动数，用于识别后台刚刚全部空闲的时刻。
    int prev_active = active_flushers;
    // 逐个复查活动数、强制请求和队列阈值，只有零号还可单凭意图写计数启动。
    for (int i = 0; (active_flushers > 0 || force_start > 0 ||
        bs->heap->get_compact_queue_size() > bs->flusher_start_threshold ||
        i == 0 && bs->intent_write_counter >= bs->journal_trim_interval) && i < cur_flusher_count; i++)
    {
        // 协程自行保存暂停位置，调度器继续给其他对象推进的机会。
        co[i].loop();
    }
    // 本轮耗尽活动工作但前台仍在等待时，再给等待条件一次重查机会。
    if (prev_active && !active_flushers && force_start > 0)
        // 即使没有新的磁盘回调也能进入下一轮调度。
        bs->ringloop->wakeup();
}

#define await_sqe(label) \
    resume_##label:\
        sqe = bs->get_sqe();\
        if (!sqe)\
        {\
            wait_state = wait_base+label;\
            return false;\
        }\
        data = ((ring_data_t*)sqe->user_data);

// 从取队到发布合并记录逐阶段推进，缺提交槽或等待回调时保存现场返回。
bool journal_flusher_co::loop()
{
    // 主流程直接申请提交槽时以零为基数，子过程另用各自的恢复编号区间。
    int wait_base = 0;
    // This is much better than implementing the whole function as an FSM
    // Maybe I should consider a coroutine library like https://github.com/hnes/libaco ...
    // Or just C++ coroutines, but they require some wrappers
    // 同对象重扫从重新取得读者引用开始，不再弹出队列。
    if (wait_state == 1)       goto resume_1;
    // 读取阶段分别恢复到申请提交槽和等待全部读回调的位置。
    else if (wait_state == 2)  goto resume_2;
    else if (wait_state == 3)  goto resume_3;
    // 原元数据块忙时只重试打孔，保留先前读出的校验材料。
    else if (wait_state == 4)  goto resume_4;
    // 打孔元数据写可能停在排队前，也可能已排队而尚未写回。
    else if (wait_state == 5)  goto resume_5;
    else if (wait_state == 6)  goto resume_6;
    // 打孔后的元数据同步依次可能等待其他协程、提交槽或同步回调。
    else if (wait_state == 7)  goto resume_7;
    else if (wait_state == 8)  goto resume_8;
    else if (wait_state == 9)  goto resume_9;
    // 数据复制缺提交槽时从当前片段恢复，已排队的片段不再提交。
    else if (wait_state == 10) goto resume_10;
    // 全部片段已排队，只需等待尚未返回的数据写。
    else if (wait_state == 11) goto resume_11;
    // 最终合并记录已生成，恢复时只推进其所在元数据块的写回。
    else if (wait_state == 12) goto resume_12;
    else if (wait_state == 13) goto resume_13;
    // 空队列受压时发起的额外同步使用独立恢复区间。
    else if (wait_state == 14) goto resume_14;
    else if (wait_state == 15) goto resume_15;
    else if (wait_state == 16) goto resume_16;
    // 周期性或前台强制同步恢复后仍需判断是否更新超级块。
    else if (wait_state == 17) goto resume_17;
    else if (wait_state == 18) goto resume_18;
    else if (wait_state == 19) goto resume_19;
    // 数据同步批次可能等成员就绪、提交槽、自己的回调或其他成员发布结果。
    else if (wait_state == 22) goto resume_22;
    else if (wait_state == 23) goto resume_23;
    else if (wait_state == 24) goto resume_24;
    else if (wait_state == 25) goto resume_25;
    // 即将覆盖大意图写基底时，先恢复保护启动重查边界的超级块更新。
    else if (wait_state == 26) goto resume_26;
    else if (wait_state == 27) goto resume_27;
    else if (wait_state == 28) goto resume_28;
    // 周期性更新超级块完成后回到原先的取队结果。
    else if (wait_state == 29) goto resume_29;
    else if (wait_state == 30) goto resume_30;
    else if (wait_state == 31) goto resume_31;
resume_0:
    // 从头取队时清掉上一任务的恢复点和已结清的等待计数。
    wait_state = 0;
    wait_count = 0;
    // 取队失败不会写出对象标识，先清空以免沿用上一对象。
    cur_oid = {};
    // 从堆的可合并队列弹出一个对象，空队列返回 ENOENT。
    res = bs->heap->get_next_compact(cur_oid);
    // 只有零号负责按意图写间隔或前台持久化依赖发起这一轮同步。
    if ((bs->intent_write_counter >= bs->journal_trim_interval || flusher->force_fsync > 0) && co_id == 0)
    {
resume_17:
resume_18:
resume_19:
        // 先同步尚未确认的设备写入，使后续超级块只记录已同步的水位。
        if (!fsync_buffer(17))
        {
            // 保留本次取队结果，等待设备同步子过程恢复。
            return false;
        }
        // 单纯的前台同步请求不要求每次都重写超级块。
        if (bs->intent_write_counter >= bs->journal_trim_interval)
        {
            // Advance fsynced_lsn every <journal_trim_interval> intent writes
            // 在可能挂起的更新前清零，让此后完成的意图写计入下一轮。
            bs->intent_write_counter = 0;
resume_29:
resume_30:
resume_31:
            // 把当前已同步 LSN 记入超级块，缩小重新启动时需要重查的范围。
            if (!trim_lsn(29))
            {
                // 等其他更新者让出超级块，或等本次同步写完成。
                return false;
            }
        }
    }
    // 队列为空且有强制请求时，只要仍有设备需要同步，就由零号尝试推进可合并队列。
    if (res == ENOENT && flusher->force_start > 0 && co_id == 0 &&
        (!bs->dsk.disable_journal_fsync || !bs->dsk.disable_meta_fsync || !bs->dsk.disable_data_fsync))
    {
        // When under pressure, do an additional fsync to force entries to be marked compactable
        // 把受压重试阶段计作活动工作，跨轮等待期间仍需继续调度。
        flusher->active_flushers++;
resume_14:
resume_15:
resume_16:
        // 已完成但未同步的条目可能在确认持久化后才进入合并队列。
        if (!fsync_buffer(14))
        {
            return false;
        }
        // 额外同步已结束，撤销外层受压阶段的活动计数。
        flusher->active_flushers--;
        // res 仍是先前取队结果，数值为 2 时重新取队，否则沿用空队列结果。
        res = (res == 2 ? bs->heap->get_next_compact(cur_oid) : ENOENT);
    }
    // 同步尝试之后仍无对象时结束本次调度。
    if (res == ENOENT)
    {
        // 清空对象和恢复点，使调度器可在缩容时移出这个空闲协程。
        cur_oid = {};
        wait_state = 0;
        // 返回真表示本次取队工作已结束，无需等待异步恢复。
        return true;
    }
    // 同一对象可能因多条已持久化记录重复入队，不能同时原地改写同一基底。
    if (flusher->flushing.find(cur_oid) != flusher->flushing.end())
    {
        // 在仍参与调度的协程中查找已经占用该对象的执行者。
        for (int i = 0; i < flusher->cur_flusher_count; i++)
        {
            // 排除刚刚取到重复队列项的自己。
            if (i != co_id && flusher->co[i].cur_oid == cur_oid)
            {
                // Already flushing it
                // 把重复请求折叠为一次重扫，让原执行者成功收尾后读取最新版本链。
                flusher->co[i].should_repeat = true;
                // 当前协程不再持有重复任务，继续领取其他对象。
                goto resume_0;
            }
        }
        // 有在途登记却找不到执行者，说明对象占用表与协程现场不一致。
        assert(false);
    }
resume_1:
    // 标记正在处理当前对象，后续各挂起点会改写为更具体的恢复编号。
    wait_state = 1;
    // 本轮已开始重新扫描，之后再到达的重复请求才需要下一次重扫。
    should_repeat = false;
    // 增加对象的 MVCC 读者数，推迟旧块回收，并阻止前台意图写原地覆盖。
    cur_obj = bs->heap->lock_and_read_entry(cur_oid);
    // 排队后对象可能已消失，未取得读者引用时无需解锁。
    if (!cur_obj)
    {
        // Object does not exist
        // 丢弃失效的队列项，继续寻找下一个对象。
        goto resume_0;
    }
    // Scan versions to flush
    // 新一轮扫描前归还上一轮的独立读取缓冲。
    free_buffers();
    // 重新统计本对象真正需要写回数据区的日志片段。
    copy_count = 0;
    // 固定本次扫描的持久化上界，避免把尚未同步的版本提前合并。
    fsynced_lsn = bs->heap->get_fsynced_lsn();
    // 尚未选定外部位图，内部有效位从空集合开始累积。
    bitmap_copied = false;
    memset(new_bmp, 0, bs->dsk.clean_entry_bitmap_size);
    // 清除上一对象留下的校验来源指针。
    csum_copy.clear();
    // 堆从新到旧按提交、回滚和同步水位筛选版本，强制调度允许采用受压扫描规则。
    compact_info = bs->heap->iterate_compaction(cur_obj, fsynced_lsn, flusher->force_start, [&](heap_entry_t *wr)
    {
        // 首个进入回调的小写是本次选中范围里最新的外部位图来源。
        if (!bitmap_copied)
        {
            // 整份复制外部位图，保留该版本对外提供的位图内容。
            memcpy(new_ext_bmp, wr->get_ext_bitmap(bs->heap), bs->dsk.clean_entry_bitmap_size);
            // 阻止较旧记录覆盖已经选定的外部位图。
            bitmap_copied = true;
        }
        // 按位图粒度把这笔写的对象内字节区间标成有效。
        bitmap_set(new_bmp, wr->small().offset, wr->small().len, bs->dsk.bitmap_granularity);
        // 校验块不大于写入粒度时，已有校验项可直接覆盖对应范围。
        if (bs->dsk.csum_block_size && bs->dsk.csum_block_size <= bs->dsk.bitmap_granularity)
        {
            // 暂存来源条目，稍后反向应用以保证重叠区间由新写决定。
            csum_copy.push_back(wr);
        }
        // 日志小写需要复制，已写入数据区的意图写仅在大校验块下需要读回参与重算。
        if (wr->type() == BS_HEAP_SMALL_WRITE ||
            wr->type() == BS_HEAP_INTENT_WRITE && bs->dsk.csum_block_size > bs->dsk.bitmap_granularity)
        {
            // 在整个对象范围内只补尚未被较新片段占用的部分，非严格模式可跳过大粒度意图写校验。
            bs->prepare_read(read_vec, cur_obj, wr, 0, bs->dsk.data_block_size,
                wr->type() == BS_HEAP_INTENT_WRITE && bs->dsk.csum_block_size > bs->dsk.bitmap_granularity && !bs->perfect_csum_update
                ? COPY_BUF_SKIP_CSUM : 0);
        }
    });
    // 没有可发布的合并 LSN 时不能改写基底或登记在途任务。
    if (!compact_info.compact_lsn)
    {
        // Flushing is aborted
        // 本次扫描已取得读者引用，放弃前须允许堆继续延迟回收。
        bs->heap->unlock_entry(cur_oid);
        // 当前条件下无法合并，转去领取其他队列项。
        goto resume_0;
    }
    // 在首次异步等待之前登记合并边界，使重复取队和前台意图写都能识别它。
    flusher->flushing[cur_oid] = compact_info.compact_lsn;
    // 从现在到成功或放弃收尾，本对象持续占用一份活动计数。
    flusher->active_flushers++;
    // 大意图写的整段校验或跨粒度校验会被原地覆盖破坏，须先让启动重查跳过已完成的基底。
    if (!compact_info.do_delete && compact_info.clean_wr &&
        compact_info.clean_wr->type() == BS_HEAP_BIG_INTENT &&
        (!bs->dsk.csum_block_size || bs->dsk.csum_block_size > bs->dsk.bitmap_granularity))
    {
        // Compaction merges newer writes into the data block in place, which changes bytes that
        // <clean_wr>'s checksums still describe. Reads never take those bytes from it, but the
        // startup recheck does, and it can only skip the overwritten parts when a checksum block
        // covers exactly one write granule. With a larger block an overwritten part poisons the
        // checksum of the whole block, and with checksums disabled a big_intent still carries a
        // single checksum of its whole extent - it's the only way to tell an unfinished in-place
        // write from a finished one. Either way see blockstore_heap_t::recheck_verify().
        // So make sure the entry is out of the recheck's scope by persisting completed_lsn first.
        // It is below fsynced_lsn already - iterate_compaction() doesn't return anything above it
resume_26:
resume_27:
resume_28:
        // 在复制任何新字节前，确认超级块已记录当前持久化水位。
        if (!trim_lsn(26))
            // 更新尚未完成时保留对象读者引用和在途登记。
            return false;
    }
    // 遍历已筛选的有效片段，预先计算需要独立写回数据区的数量。
    for (i = 0; i < read_vec.size(); i++)
    {
        // 只统计日志来源且未借用其他读取项的片段，与后面的写提交条件一致。
        if ((read_vec[i].copy_flags & COPY_BUF_JOURNAL) &&
            !(read_vec[i].copy_flags & COPY_BUF_COALESCED))
        {
            // 每个符合条件的片段将对应一次数据区写请求。
            copy_count++;
        }
    }
    // 只有确实要复制日志数据且要求数据同步时才加入批次。
    if (copy_count > 0 && !bs->dsk.disable_data_fsync)
    {
        // 在异步读取之前登记成员，避免同批协程漏等本对象的数据写。
        init_fsync_data();
    }
    // 堆判定合并结果为删除时，无需保留旧数据块或复制内容。
    if (compact_info.do_delete)
    {
        if (bs->log_level > 10)
        {
            printf("Compacting %jx:%jx up to l%ju (delete)\n", cur_oid.inode, cur_oid.stripe, compact_info.compact_lsn);
        }
        // Delete discards everything, so reset to the empty state
        // 用无效位置表示删除记录不再引用数据区基底。
        clean_loc = UINT64_MAX;
        // 删除结果不消费读取片段或旧写的校验项。
        read_vec.clear();
        csum_copy.clear();
        // 禁止后续数据复制和数据同步阶段按普通写路径执行。
        copy_count = 0;
        // 内外位图都重置为空，避免残留上一版本的有效范围。
        memset(new_bmp, 0, bs->dsk.clean_entry_bitmap_size);
        memset(new_ext_bmp, 0, bs->dsk.clean_entry_bitmap_size);
    }
    // 保留对象时把选中的小写合并到已有大写的物理位置。
    else
    {
        if (bs->log_level > 10)
        {
            printf("Compacting %jx:%jx v%ju..v%ju / l%ju..l%ju (%d writes)\n", cur_oid.inode, cur_oid.stripe,
                compact_info.clean_wr->version, compact_info.compact_version,
                compact_info.clean_wr->lsn, compact_info.compact_lsn, copy_count);
        }
        // 合并基底有效位和小写有效位，未被覆盖的旧内容仍然可读。
        mem_or(new_bmp, compact_info.clean_wr->get_int_bitmap(bs->heap), bs->dsk.clean_entry_bitmap_size);
        // 没有小写提供更新的外部位图时，沿用基底记录的整份位图。
        if (!bitmap_copied)
        {
            // 复制长度按单份位图字节数计算，不包含相邻的校验数组。
            memcpy(new_ext_bmp, compact_info.clean_wr->get_ext_bitmap(bs->heap), bs->dsk.clean_entry_bitmap_size);
            // 标记本轮已取得完整的外部位图。
            bitmap_copied = true;
        }
        // 校验块能完整落在一个写入粒度内时，无需读取旧数据拼算校验。
        if (bs->dsk.csum_block_size && bs->dsk.csum_block_size <= bs->dsk.bitmap_granularity)
        {
            // 先复制基底的全块校验数组，保留没有被小写改动的校验项。
            memcpy(new_csums, compact_info.clean_wr->get_checksums(bs->heap), bs->dsk.data_block_size/bs->dsk.csum_block_size * (bs->dsk.data_csum_type & 0xFF));
            // 反向遍历从新到旧收集的记录，让重叠区间最后采用最新校验。
            for (size_t i = csum_copy.size(); i > 0; i--)
            {
                // 循环下标从元素数开始，减一取得当前较旧的来源记录。
                auto wr = csum_copy[i-1];
                // 零长度写没有对应的数据校验项可覆盖。
                if (wr->small().len > 0)
                    // 对象内字节偏移和长度先换算成校验项，再乘每项字节数定位复制范围。
                    memcpy(new_csums + wr->small().offset/bs->dsk.csum_block_size*(bs->dsk.data_csum_type & 0xFF),
                        wr->get_checksums(bs->heap), wr->small().len/bs->dsk.csum_block_size*(bs->dsk.data_csum_type & 0xFF));
            }
            // 校验数组已经独立保存，不再需要这些来源条目指针。
            csum_copy.clear();
        }
        // 保存数据区内的基底字节位置，供旧块补读和日志原地写回共同使用。
        clean_loc = compact_info.clean_wr->big_location(bs->heap);
    }
    // 空读取计划没有覆盖区间，先清除上一对象的边界。
    overwrite_start = overwrite_end = 0;
    // 仅在补读项尚未追加时读取有序向量的首尾边界。
    if (read_vec.size() > 0)
    {
        // 记录首片段起点和末片段排他终点，中间仍可能存在未覆盖的间隙。
        overwrite_start = read_vec[0].offset;
        overwrite_end = read_vec[read_vec.size()-1].offset + read_vec[read_vec.size()-1].len;
    }
    // 本轮先假定无需补读，发现部分覆盖的校验块时再置位。
    read_to_fill_incomplete = false;
    // 一个校验块跨越多个位图单元时，单次小写可能只提供部分校验输入。
    if (bs->dsk.csum_block_size > bs->dsk.bitmap_granularity)
    {
        // Read original checksum blocks to calculate padded checksums if required
        // 把未覆盖的边缘字节映射到旧数据块的整块读取缓冲。
        fill_partial_checksum_blocks();
        // 严格模式下需要先保护旧校验，登记正在准备打孔的读取。
        if (read_to_fill_incomplete && bs->perfect_csum_update)
        {
            // 其他协程的元数据同步会等待这些补读阶段退出。
            flusher->wanting_meta_fsync++;
        }
    }
    // Read buffered data
    // 不跨异步读取沿用旧链头，读者引用仍保留以保护正在使用的基底。
    cur_obj = NULL;
resume_2:
resume_3:
    // 提交日志和数据区读取，全部完成之后才能验证来源内容。
    if (!read_buffered(2))
    {
        // 缺少提交槽或仍有读回调时，保存片段进度等待下轮。
        return false;
    }
    // Now, if csum_block_size is > bitmap_granularity and if we are doing partial checksum block updates,
    // perform a trick: clear bitmap bits in the metadata entry and recalculate block checksum with zeros
    // in place of overwritten parts. Then, even if the actual partial update fully or partially fails,
    // we'll have a correct checksum because it won't include overwritten parts!
    // The same thing actually happens even when csum_block_size == bitmap_granularity, but in that case
    // we never need to read (and thus verify) overwritten parts from the data device.
    // 仅撤销实际登记过的严格校验补读等待。
    if (read_to_fill_incomplete && bs->perfect_csum_update)
    {
        // 本协程的旧数据已读齐，不再阻挡其他协程进入元数据同步。
        flusher->wanting_meta_fsync--;
    }
    // 先验算来源数据，必要时生成把待覆盖部分视为零的临时位图与校验。
    res = check_and_punch_checksums();
    // 对象消失或校验不符时均不能继续覆盖数据块。
    if (res == ENOENT || res == EDOM)
    {
        // Abort compaction
abort_compact:
        // 只有先前加入数据同步批次的任务才需要撤销成员资格。
        if (copy_count > 0 && !bs->dsk.disable_data_fsync)
        {
            // 当前协程不会再到达写就绪阶段，缩小批次所等待的成员总数。
            cur_sync->member_count--;
            // 仍有成员时，减少总数可能已经满足全员就绪条件。
            if (cur_sync->member_count > 0)
                // 让已经挂起的同批成员尽快重查就绪数。
                bs->ringloop->wakeup();
        }
        // 撤销对象占用登记，后续队列项可以重新尝试合并。
        flusher->flushing.erase(cur_oid);
        // 解除基底的读者保护，让堆继续可能延迟的垃圾标记。
        bs->heap->unlock_entry(cur_oid);
        // 结清本对象的活动计数，失败路径不发布合并记录。
        flusher->active_flushers--;
        // 继续消费队列，当前失败对象没有在此处直接重新入队。
        goto resume_0;
    }
    // 此处 EBUSY 表示临时校验已生成，需要先写出打孔后的旧元数据。
    if (res == EBUSY)
    {
resume_4:
        // 每次尝试前清除旧块号，成功时由堆返回实际修改的元数据块。
        modified_block = UINT32_MAX;
        // 就地替换基底内部位图和校验数组，并由堆更新条目自身的校验。
        res = bs->heap->punch_holes(compact_info.clean_wr, punch_bmp, new_csums, &modified_block);
        // 调用方防御性处理基底不存在的结果，统一走覆盖前的撤销路径。
        if (res == ENOENT)
        {
            // Abort compaction
            // 此时仍持有对象读者引用和可能存在的数据同步批次资格。
            goto abort_compact;
        }
        // 元数据块正在写出时不能改动它，保留已算好的打孔材料。
        if (res == EAGAIN)
        {
            // Retry, block is busy
            // 恢复点设在 punch_holes 之前，避免重复读取和重复加入同步批次。
            wait_state = 4;
            // 让出事件循环，待原有元数据写完成后重试。
            return false;
        }
        // 进入写回阶段前必须已经取得成功修改的元数据块号。
        assert(res == 0);
resume_5:
resume_6:
        // 先等旧位图与临时校验所在的元数据块写回。
        if (!write_meta_block(5))
        {
            // 尚未写完时禁止开始覆盖基底数据。
            return false;
        }
resume_7:
resume_8:
resume_9:
        // 按设备配置进一步确认打孔元数据持久化，之后才能改写旧字节。
        if (!fsync_meta(7))
        {
            // 等待同步资格、提交槽或完成回调，继续持有基底读者引用。
            return false;
        }
        // 打孔前置步骤已经完成，后续可与无需打孔的路径汇合。
        res = 0;
    }
    // 只有校验通过且所有必要的打孔步骤结束后才允许提交数据写。
    assert(res == 0);
    // Submit data writes
    // 保留成员下标逐段提交，提交槽用尽时可从当前片段继续。
    for (i = 0; i < read_vec.size(); i++)
    {
        // 只复制独立日志片段，数据区补读和借用片段不在这里单独写出。
        if ((read_vec[i].copy_flags & COPY_BUF_JOURNAL) &&
            !(read_vec[i].copy_flags & COPY_BUF_COALESCED))
        {
            // 来源必须已由读取回调填好，或直接指向内存日志。
            assert(read_vec[i].buf);
            // 缺提交槽时以状态 10 挂起，恢复后仍处理当前下标。
            await_sqe(10);
            // 扩大读取过的片段跳过前置填充，只写逻辑范围内的有效字节。
            data->iov = (struct iovec){ read_vec[i].buf + (read_vec[i].copy_flags & COPY_BUF_PADDED
                ? read_vec[i].offset - read_vec[i].disk_offset : 0), (size_t)read_vec[i].len };
            // 写回调核对完整长度，再扣减本协程的在途写数。
            data->callback = simple_callback_w;
            // 在叠加设备起始偏移之前检查写入末端没有越过数据区容量。
            assert(clean_loc + read_vec[i].offset + data->iov.iov_len <= bs->dsk.block_count*bs->dsk.data_block_size);
            // 数据区起点加基底位置和对象内偏移，得到这段原地覆盖的设备字节地址。
            io_uring_prep_writev(sqe, bs->dsk.data_fd, &data->iov, 1, bs->dsk.data_offset + clean_loc + read_vec[i].offset);
            // 排队一次增加一份等待，不能把准备提交当成写入完成。
            wait_count++;
        }
    }
resume_11:
    // 所有片段都已安排后，等最后一笔数据写回调归还。
    if (wait_count > 0)
    {
        // 以后只检查等待数，不再从头提交已经发出的写请求。
        wait_state = 11;
        return false;
    }
    // 没有复制日志片段或设备已禁用数据同步时直接进入发布前复查。
    if (copy_count > 0 && !bs->dsk.disable_data_fsync)
    {
resume_22:
resume_23:
resume_24:
resume_25:
        // 将本协程标为写就绪，并等待本批共享的数据设备同步完成。
        if (!fsync_data(22))
        {
            // 批次尚未完成时仍需保护正在被原地更新的基底。
            return false;
        }
    }
    // Lock is only needed to prevent freeing the big_write because we overwrite it...
    // 数据覆盖及所需同步结束，解除读者保护，最后一个读者可能触发延迟回收。
    bs->heap->unlock_entry(cur_oid);
    // Mark the object compacted, but don't free and remove small_writes
    // We'll free and remove them only when trimming
    // The only thing we modify here are big_write block checksums if >4k block is used
    // 解锁后重新查找当前版本链头，异步等待期间可能已有新写或删除。
    cur_obj = bs->heap->read_entry(cur_oid);
    // 对象已不存在时不能再向旧版本链发布合并记录。
    if (!cur_obj)
    {
        // Abort compaction
        // 读者引用已释放，这里只需结清活动计数及对象登记。
        flusher->active_flushers--;
        flusher->flushing.erase(cur_oid);
        // 放弃本次发布并重新取队，避免重复解锁。
        goto resume_0;
    }
    // 用最终位图和拼齐的新旧字节重算大校验块，失败时不发布新记录。
    if (!calc_block_checksums())
    {
        // Abort compaction
        // 校验生成失败的防御分支只撤销仍保留的活动计数和对象登记。
        flusher->active_flushers--;
        flusher->flushing.erase(cur_oid);
        goto resume_0;
    }
    // 以选定版本和复用的 LSN 添加稳定大写或删除记录，取回需要写出的元数据块号。
    res = bs->heap->add_compact(cur_obj, compact_info.compact_version, compact_info.compact_lsn, clean_loc,
        compact_info.do_delete, &modified_block, new_bmp, new_ext_bmp, new_csums);
    // 新链头到合并边界之间已有覆盖记录时，堆拒绝发布过期结果。
    if (res == EBUSY)
    {
        // Abort compaction, object is already overwritten by something else
        // 保留较新的覆盖结果，撤销本轮合并占用并继续取队。
        flusher->active_flushers--;
        flusher->flushing.erase(cur_oid);
        goto resume_0;
    }
    // 进入最终元数据写阶段前要求合并记录已成功加入堆。
    assert(res == 0);
resume_12:
resume_13:
    // 等待新记录所在元数据块写回，旧条目的回收仍由堆按持久化进度处理。
    if (!write_meta_block(12))
    {
        // 在写回完成前保留 flushing 登记，意图写仍需识别这条复用 LSN 的大写。
        return false;
    }
    // Done
    if (bs->log_level > 10)
    {
        printf("Compacted %jx:%jx l%ju (%d writes)\n", cur_oid.inode, cur_oid.stripe, compact_info.compact_lsn, copy_count);
    }
    // 最终元数据写已返回，本轮对象合并退出活动状态。
    flusher->active_flushers--;
    // 移除在途 LSN，使后续对象扫描不再被本轮占用阻挡。
    flusher->flushing.erase(cur_oid);
    // 合并期间有其他协程取到同一对象时，仍需重新检查最新版本链。
    if (should_repeat)
    {
        // Flush the same object again
        // 沿用对象标识重新取得读者引用，避免再消耗一个队列项。
        goto resume_1;
    }
    // All done
    // 没有重复请求时继续取队，直至没有任务或新阶段挂起。
    goto resume_0;
}

// 从未覆盖区间中挑出与已覆盖字节共用校验块的边缘，完整空块无需补读。
void journal_flusher_co::iterate_checksum_holes(std::function<void(int & pos, uint32_t hole_start, uint32_t hole_end)> cb)
{
    // 在整个数据块的对象内字节范围寻找缺口，回调可更新向量插入位置。
    bs->find_holes(read_vec, 0, bs->dsk.data_block_size, [&](int & pos, uint32_t hole_start, uint32_t hole_end)
    {
        // 缺口起点在校验块内部时，需要该块从缺口起点开始的旧字节。
        if (hole_start % bs->dsk.csum_block_size)
        {
            // 向下对齐起点再加一个校验块，得到首块排他终点。
            uint32_t blk_end = hole_start - (hole_start % bs->dsk.csum_block_size) + bs->dsk.csum_block_size;
            // 首段最多延伸到本块末尾，缺口更短时只取缺口本身。
            cb(pos, hole_start, hole_end < blk_end ? hole_end : blk_end);
        }
        // 尾端未对齐且尚未由首段覆盖时，再补最后一个校验块的前半段。
        if ((hole_end % bs->dsk.csum_block_size) &&
            (!(hole_start % bs->dsk.csum_block_size) || (hole_end / bs->dsk.csum_block_size) != (hole_start / bs->dsk.csum_block_size)))
        {
            // 从末端所在块的起点补到缺口排他终点，跳过中间完整空块。
            cb(pos, hole_end - (hole_end % bs->dsk.csum_block_size), hole_end);
        }
    });
}

// 为校验跨越新旧数据的范围准备整块读取缓冲和按偏移排列的借用片段。
void journal_flusher_co::fill_partial_checksum_blocks()
{
    // 每个回调处理一个不足整块的缺口边缘，并维护下一次插入的下标。
    iterate_checksum_holes([&](int & vec_pos, uint32_t hole_start, uint32_t hole_end)
    {
        // 后续严格校验路径据此决定是否需要先给原元数据打孔。
        read_to_fill_incomplete = true;
        // 将缺口起点向下对齐，确定需要读取的完整校验块范围。
        uint32_t blk_begin = (hole_start - hole_start % bs->dsk.csum_block_size);
        uint32_t blk_end = (blk_begin + bs->dsk.csum_block_size);
        // 补读项用于提供旧字节，非严格模式允许跳过对这份旧块的校验。
        uint32_t copy_flags = COPY_BUF_CSUM_FILL | (bs->perfect_csum_update ? 0 : COPY_BUF_SKIP_CSUM);
        // 尾项的标志、起点和长度必须全部匹配才沿用其缓冲，否则追加整块读取项。
        if (!read_vec.size() || read_vec.back().copy_flags != copy_flags ||
            read_vec.back().offset != blk_begin || read_vec.back().len != blk_end-blk_begin)
        {
            // 整块读取项放在向量尾部，与前面按对象偏移排序的有效片段分开。
            read_vec.push_back((copy_buffer_t){
                // 标明从数据设备读取，后续不会把它作为日志片段复制回去。
                .copy_flags = COPY_BUF_DATA | copy_flags,
                // 整块缓冲覆盖对齐后的对象内范围，长度以字节计。
                .offset = blk_begin,
                .len = blk_end - blk_begin,
                // 基底的区域内位置加对齐偏移即可定位旧校验块。
                .disk_loc = clean_loc,
                .disk_offset = blk_begin,
                .disk_len = blk_end - blk_begin,
                // 提前申请对齐内存，使下方子区间可直接借用其地址。
                .buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, blk_end - blk_begin),
                // 用原基底记录的位图和校验项验证补读数据。
                .wr = compact_info.clean_wr,
            });
        }
        // 取尾部整块缓冲，为本次缺口建立无需额外 I/O 的视图。
        auto & vec = read_vec[read_vec.size()-1];
        // 按缺口位置插入借用片段，让最终校验按对象偏移连续读取新旧字节。
        read_vec.insert(read_vec.begin()+vec_pos, (copy_buffer_t){
            // 借用项不独立提交读取，也不单独释放其缓冲。
            .copy_flags = COPY_BUF_DATA|COPY_BUF_COALESCED,
            // 仅暴露缺口对应的旧内容，不能遮住已选定的新写片段。
            .offset = hole_start,
            .len = hole_end - hole_start,
            // 子视图的缓冲起点已经移到缺口处，按缺口自身的字节范围寻址。
            .disk_offset = hole_start,
            .disk_len = hole_end - hole_start,
            // 从整块缓冲起点前进到缺口起点，避免再复制一次旧字节。
            .buf = vec.buf + hole_start - vec.offset,
        });
        // 跳过刚插入的片段，让缺口扫描从后一个位置继续。
        vec_pos++;
    });
}

// 按缓冲归属清理上一轮读取计划，防止重复释放或误释放内存日志。
void journal_flusher_co::free_buffers()
{
    // 检查每个有效片段和尾部整块补读项是否独立拥有内存。
    for (auto it = read_vec.begin(); it != read_vec.end(); it++)
    {
        // Free it if it's not taken from the journal
        // 排除空指针、借用视图和落在内存日志半开地址范围内的指针。
        if (it->buf && !(it->copy_flags & COPY_BUF_COALESCED) &&
            (!bs->dsk.inmemory_journal || it->buf < bs->buffer_area || it->buf >= (uint8_t*)bs->buffer_area + bs->dsk.journal_len))
        {
            // 只有协程独立申请的磁盘读取缓冲才在这里归还。
            free(it->buf);
        }
    }
    // 自有内存已处理完，同时丢弃所有借用视图和来源条目指针。
    read_vec.clear();
}

// 先验证读取材料，严格更新部分校验块时再生成覆盖前的临时校验和位图。
int journal_flusher_co::check_and_punch_checksums()
{
    // 未启用分块校验时无需验算，也不生成打孔材料。
    if (!bs->dsk.csum_block_size)
    {
        // Nothing to do
        // 返回零让主流程直接进入数据复制。
        return 0;
    }
    // Verify data checksums
    // 读取可能跨越多轮调度，先重新确认对象仍能从堆索引找到。
    cur_obj = bs->heap->read_entry(cur_oid);
    // 对象已消失时不再使用旧读取结果覆盖数据。
    if (!cur_obj)
    {
        // Object is deleted, abort compaction
        // 交由主流程统一解除对象读者引用并撤销同步批次资格。
        return ENOENT;
    }
    // 任一片段出现不匹配就保留失败结果，后续成功片段不能将其清除。
    bool csum_ok = true;
    // 逐项验证真正拥有读取内容且要求校验的来源，包括严格模式的旧块补读。
    for (int i = 0; i < read_vec.size(); i++)
    {
        // 本项同时携带来源条目、实际读取范围和对应缓冲。
        auto & vec = read_vec[i];
        // 借用视图、逻辑零区间和已标明免验的读取项没有独立校验任务。
        if (!(vec.copy_flags & (COPY_BUF_COALESCED|COPY_BUF_ZERO|COPY_BUF_SKIP_CSUM)))
        {
            // 大写校验从对象起点编号，小写校验从本次写入起点编号，定位时须扣除后者的起始项。
            uint32_t *csums = (uint32_t*)(vec.wr->get_checksums(bs->heap)
                + (vec.disk_offset/bs->dsk.csum_block_size)*(bs->dsk.data_csum_type & 0xFF)
                - ((vec.wr->type() == BS_HEAP_BIG_WRITE || vec.wr->type() == BS_HEAP_BIG_INTENT)
                    ? 0 : (vec.wr->small().offset/bs->dsk.csum_block_size)*(bs->dsk.data_csum_type & 0xFF)));
            // 按实际读取范围及来源内部位图验算，传入 false 表示比较已有校验值。
            bs->heap->calc_block_checksums(
                csums, vec.buf, vec.wr->get_int_bitmap(bs->heap), vec.disk_offset, vec.disk_offset+vec.disk_len, false,
                // 每个不匹配位置都可报告实际值与期望值，整轮合并共享失败标记。
                [&](uint32_t mismatch_pos, uint32_t expected_csum, uint32_t real_csum)
                {
                    printf("Checksum mismatch during compaction in object %jx:%jx v%ju, offset 0x%x in %s area at offset 0x%jx: got %08x, expected %08x\n",
                        cur_oid.inode, cur_oid.stripe, vec.wr->version, mismatch_pos,
                        (vec.copy_flags & COPY_BUF_JOURNAL ? "buffer" : "data"),
                        vec.disk_loc+vec.disk_offset, real_csum, expected_csum);
                    // 即使其他片段正确，也不得把这批读取内容发布为稳定大写。
                    csum_ok = false;
                }
            );
        }
    }
    // 先检查整轮验证结果，避免对已发现损坏的基底执行打孔。
    if (!csum_ok)
    {
        // Checksum error, abort compaction
        // FIXME: Report the corrupted object to the upper layer
        // 用 EDOM 通知主流程放弃本轮，当前路径没有向前台返回对象损坏结果。
        return EDOM;
    }
    // 只有确实补读了部分校验块且开启严格更新时才需要修改旧元数据。
    if (!read_to_fill_incomplete || !bs->perfect_csum_update)
    {
        // Nothing to do
        // 其他情况通过验证后即可继续安排数据写。
        return 0;
    }
    // 从旧内部位图开始清位，保留不受本轮覆盖影响的旧有效单元。
    memcpy(punch_bmp, compact_info.clean_wr->get_int_bitmap(bs->heap), bs->dsk.clean_entry_bitmap_size);
    // 先复制整个旧校验数组，之后只替换补读块对应的临时校验。
    memcpy(new_csums, compact_info.clean_wr->get_checksums(bs->heap), bs->dsk.data_block_size/bs->dsk.csum_block_size * (bs->dsk.data_csum_type & 0xFF));
    // Clear bits
    // 扫描有序有效片段，找出无法按完整校验块直接覆盖的写入范围。
    for (auto & vec: read_vec)
    {
        // 遇到尾部整块补读项即结束，不能把补读范围当成将被覆盖的数据。
        if (vec.copy_flags & COPY_BUF_CSUM_FILL)
        {
            break;
        }
        // 排除借用片段，只对起点或长度未按校验块对齐的独立片段清位。
        if (!(vec.copy_flags & COPY_BUF_COALESCED) &&
            ((vec.offset % bs->dsk.csum_block_size) || (vec.len % bs->dsk.csum_block_size)))
        {
            // 按位图粒度清除待覆盖字节对应的旧有效位，使临时校验将其视为零。
            bitmap_clear(punch_bmp, vec.offset, vec.len, bs->dsk.bitmap_granularity);
        }
    }
    // Update partial block checksums
    // 再遍历读取计划，利用完整的旧块内容重算受影响的临时校验。
    for (auto & vec: read_vec)
    {
        // 只有尾部补读项保存了本次所需的整块旧字节。
        if (vec.copy_flags & COPY_BUF_CSUM_FILL)
        {
            // 将对象内校验块序号换算为校验数组中的字节偏移。
            uint32_t csum_off = vec.offset/bs->dsk.csum_block_size * (bs->dsk.data_csum_type & 0xFF);
            // 指定打孔后的位图和写入模式，生成不依赖即将被覆盖字节的校验值。
            bs->heap->calc_block_checksums((uint32_t*)(new_csums+csum_off), vec.buf, punch_bmp, vec.offset, vec.offset+vec.len, true, NULL);
        }
    }
    // Modified, we should punch_holes and then write the block to disk
    // 用 EBUSY 向调用者指出还有打孔和元数据写回步骤，暂不能覆盖数据。
    return EBUSY;
}

// 将小写内容与补读的旧字节拼成完整校验块，生成最终大写记录的校验数组。
bool journal_flusher_co::calc_block_checksums()
{
    // 小粒度校验已经直接复制，关闭校验或生成删除记录时也不需要重算。
    if (bs->dsk.csum_block_size <= bs->dsk.bitmap_granularity || compact_info.do_delete)
    {
        // 这些路径的合并材料已经齐备。
        return true;
    }
    // 以基底现有校验为起点，保留本轮未涉及的整块校验。
    memcpy(new_csums, compact_info.clean_wr->get_checksums(bs->heap), bs->dsk.data_block_size/bs->dsk.csum_block_size * (bs->dsk.data_csum_type & 0xFF));
    // Update block checksums
    // 从有序有效片段的首项开始合并相邻区间。
    size_t i = 0;
    // 每轮生成一段连续范围，遇到尾部整块补读项就结束区间扫描。
    while (i < read_vec.size() && !(read_vec[i].copy_flags & COPY_BUF_CSUM_FILL))
    {
        // 以首片段的对象内起点和排他终点建立当前校验区间。
        uint32_t start = read_vec[i].offset;
        uint32_t end = read_vec[i].offset+read_vec[i].len;
        // 首片段已纳入范围，继续检查下一个片段是否紧邻。
        i++;
        // 只合并首尾相接的有效片段，跨越完整空块时另起一个校验区间。
        while (i < read_vec.size() && !(read_vec[i].copy_flags & COPY_BUF_CSUM_FILL) &&
            read_vec[i].offset == end)
        {
            // 用相邻片段的末端扩展当前范围，并推进到尚未处理的项。
            end = read_vec[i].offset+read_vec[i].len;
            i++;
        }
        // `read_vec` should contain aligned items, possibly split into pieces
        // 补读必须已填齐首尾边缘，重算范围两端都应落在校验块边界。
        assert(!(start % bs->dsk.csum_block_size));
        assert(!(end % bs->dsk.csum_block_size));
        // 将起始校验块编号换算成目标校验数组的字节偏移。
        uint32_t csum_off = start/bs->dsk.csum_block_size * (bs->dsk.data_csum_type & 0xFF);
        // 按最终内部位图计算校验，数据由下方回调分段提供。
        bs->heap->calc_block_checksums(
            (uint32_t*)(new_csums+csum_off), new_bmp, start, end,
            // 校验器给出对象内读取起点，回调返回该处地址和当前片段剩余字节数。
            [&](uint32_t start, uint32_t & len)
            {
                // O(n^2) search, may be fixed later :-p
                // 每次从头查找包含请求起点的有序片段，允许一个校验块跨多个缓冲。
                for (size_t i = 0; i < read_vec.size(); i++)
                {
                    // 在找到目标前不应越过请求起点，否则拼好的连续区间仍有空洞。
                    assert(read_vec[i].offset <= start);
                    // 片段排他终点越过请求位置时，当前片段即可提供下一段字节。
                    if (read_vec[i].offset+read_vec[i].len > start)
                    {
                        // 告知校验器本缓冲最多可以连续使用到逻辑片段末尾。
                        len = read_vec[i].offset+read_vec[i].len-start;
                        // 以实际读取起点为基准定位，兼容带前置填充的读取缓冲。
                        return read_vec[i].buf + start-read_vec[i].disk_offset;
                    }
                }
                // 遍历后仍无覆盖该位置的片段时，向取数方返回空指针。
                return (uint8_t*)NULL;
            }, true, NULL
        );
    }
    // 所有涉及的连续区间已重算，最终校验数组可交给 add_compact。
    return true;
}

// 为打孔或最终合并安排元数据块写入，按待写表判断实际写回是否结束。
bool journal_flusher_co::write_meta_block(int wait_base)
{
    // 尚未安排写入时，恢复到检查提交队列空间的位置。
    if (wait_state == wait_base)
        goto resume_0;
    // 已经安排过该块时只重查待写表，避免重复准备写请求。
    else if (wait_state == wait_base+1)
        goto resume_1;
resume_0:
    // 准备新元数据写可能需要一个提交槽，空间不足时先让出本轮。
    if (bs->ringloop->space_left() < 1)
    {
        // 保存当前调用阶段的基号，区分打孔写与最终记录写。
        wait_state = wait_base+0;
        // 返回假表示尚未排入元数据写，不是磁盘失败。
        return 0;
    }
    // 同一块已登记时复用待写项，块内容由块存储在本轮提交前汇集。
    bs->prepare_meta_block_write(modified_block);
resume_1:
    // 元数据写回调从 modified_blocks 移除块号后，等待才结束。
    if (bs->meta_block_is_pending(modified_block))
    {
        // 下一轮从检查写回状态继续，不再申请提交槽。
        wait_state = wait_base+1;
        return false;
    }
    // 这里只确认块写已返回，是否还要设备同步由调用阶段决定。
    return true;
}

// 从日志或数据设备读取合并材料，保留跨轮提交下标及未完成读取数。
bool journal_flusher_co::read_buffered(int wait_base)
{
    // 提交槽不足时恢复到本次未发出的读取项，保留先前在途计数。
    if (wait_state == wait_base)
        goto resume_0;
    // 所有读取已排队时直接等待完成，避免重复发出请求。
    else if (wait_state == wait_base+1)
        goto resume_1;
    // 仅首次进入读取阶段时重置计数，恢复路径跳过这里。
    wait_count = 0;
    // 内存日志可直接取数且校验无需跨粒度拼接时，没有额外磁盘读取。
    if (bs->dsk.inmemory_journal && bs->dsk.csum_block_size <= bs->dsk.bitmap_granularity)
    {
        // Happy path: nothing to read :)
        // We may have to read intent writes to recalculate block checksums, so proceed
        // even if read_to_fill_incomplete is false, but csum_block_size is > bitmap_granularity
        // 直接使用准备读取计划时保存的内存日志地址。
        return true;
    }
    // 依次处理有效片段和整块补读项，下标跨提交槽等待保留。
    for (i = 0; i < read_vec.size(); i++)
    {
        // 借用项不再读取，磁盘日志及数据设备来源的独立项才需要发出 I/O。
        if (!(read_vec[i].copy_flags & COPY_BUF_COALESCED) &&
            ((read_vec[i].copy_flags & COPY_BUF_JOURNAL) && !bs->dsk.inmemory_journal || (read_vec[i].copy_flags & COPY_BUF_DATA)))
        {
            // 未取得提交槽时保存当前片段下标，恢复后再初始化本次向量。
            await_sqe(0);
            // 取得提交槽后重新引用当前向量元素，使用准备阶段确定的实际读取范围。
            auto & vec = read_vec[i];
            // 补齐或共享读取可能已预留缓冲，简单磁盘读取在此按实际长度分配。
            if (!vec.buf)
                // 使用满足设备对齐要求的独立缓冲，后续由 free_buffers 归还。
                vec.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, vec.disk_len);
            // 按 disk_len 读取可能包含校验填充的全部字节，不只读取逻辑长度。
            data->iov = (struct iovec){ vec.buf, (size_t)vec.disk_len };
            // 记录一笔待完成读取，所有回调归零后才允许使用整批数据。
            wait_count++;
            // 按来源选择日志或数据设备，区域起点加地址基数和实际读偏移得到设备字节地址。
            io_uring_prep_readv(
                sqe,
                (vec.copy_flags & COPY_BUF_JOURNAL) ? bs->dsk.journal_fd : bs->dsk.data_fd,
                &data->iov, 1,
                ((vec.copy_flags & COPY_BUF_JOURNAL) ? bs->dsk.journal_offset : bs->dsk.data_offset) + vec.disk_loc + vec.disk_offset
            );
            // 回调统一核对完整读取长度并减少本协程的等待数。
            data->callback = simple_callback_r;
        }
    }
    // Wait for reads/writes if the journal is not inmemory
resume_1:
    // 已经排完读取计划，仍有未返回请求时不能进入校验阶段。
    if (wait_count > 0)
    {
        // 恢复时只检查未完成数，保留已经填好的全部读取缓冲。
        wait_state = wait_base+1;
        return false;
    }
    // 无需读取或全部读取已返回，主流程可以校验并准备覆盖。
    return true;
}

// 在复制开始前加入一个尚未有成员写就绪的数据同步批次。
void journal_flusher_co::init_fsync_data()
{
    // 优先尝试加入链表头部最新建立的批次。
    cur_sync = flusher->data_syncs.begin();
    // 没有批次或首个成员已就绪时另开一批，避免继续扩大旧批次的等待范围。
    if (cur_sync == flusher->data_syncs.end() || cur_sync->ready_count > 0)
    {
        // 在表头建立独立计数，已有成员仍通过原迭代器访问旧批次。
        cur_sync = flusher->data_syncs.emplace(cur_sync);
    }
    // 新成员尚未写完，先增加批次最终需要等齐的成员数。
    cur_sync->member_count++;
}

// 汇合同批数据写并共享设备同步结果，最后离开的成员回收批次节点。
bool journal_flusher_co::fsync_data(int wait_base)
{
    // 已登记写就绪的成员恢复时直接重查其他成员进度。
    if (wait_state == wait_base)
        goto resume_0;
    // 申请同步提交槽时挂起的成员从申请处继续。
    else if (wait_state == wait_base+1)
        goto resume_1;
    // 发出同步的协程恢复时只等待自己的完成回调。
    else if (wait_state == wait_base+2)
        goto resume_2;
    // 其他成员恢复时检查共享的完成标志。
    else if (wait_state == wait_base+3)
        goto resume_3;
    // 每个成员首次进入时只登记一次，表示其所有数据写均已返回。
    cur_sync->ready_count++;
resume_0:
    // 尚有成员在复制数据时，提前同步无法覆盖全批写入。
    if (cur_sync->ready_count < cur_sync->member_count)
    {
        // 保存等成员阶段，后续重查不会再次增加就绪数。
        wait_state = wait_base;
        return false;
    }
    // 批次尚未标记发出时尝试准备同步，已发出的批次直接等待共享结果。
    if (!cur_sync->sent)
    {
        // Sync batch is ready. Do it.
        // 同步请求也占一个提交槽，不足时以批次子状态一挂起。
        await_sqe(1);
        // 同步成功返回零，清空向量使通用写回调按零检查。
        data->iov = { 0 };
        // 发起协程通过自己的等待数观察设备同步是否完成。
        data->callback = simple_callback_w;
        // 对数据设备准备 DATASYNC，覆盖批次成员已完成的原地数据写。
        io_uring_prep_fsync(sqe, bs->dsk.data_fd, IORING_FSYNC_DATASYNC);
        // 标记请求已经安排，其他到达批次判断处的成员转去等完成。
        cur_sync->sent = true;
        // 同步尚未返回，发起者此时不能公布批次完成。
        wait_count++;
resume_2:
        // 发起者必须等自己的同步回调确认成功。
        if (wait_count > 0)
        {
            // 保存等待设备回调的恢复点，避免再次发起同步。
            wait_state = wait_base+2;
            return false;
        }
        // 发起者观察到回调归零后才向全批公布同步完成。
        cur_sync->done = true;
        // Wake up other flushers
        // 主动唤醒其他成员，使它们能继续发布各自的合并记录。
        bs->ringloop->wakeup();
    }
resume_3:
    // 非发起者不能凭自己的等待数判断共享同步是否结束。
    if (!cur_sync->done)
    {
        // 等待发起者更新共享标志，恢复后只重查完成状态。
        wait_state = wait_base+3;
        return false;
    }
    // 当前成员已消费完成结果，记录它即将离开批次。
    cur_sync->done_count++;
    // 只有所有仍在批次内的成员都经过完成点才能销毁共享节点。
    if (cur_sync->done_count >= cur_sync->member_count)
    {
        // 最后一个离开的协程从调度器链表移除批次。
        flusher->data_syncs.erase(cur_sync);
        // 删除节点后将本协程的迭代器改为结束位置。
        cur_sync = flusher->data_syncs.end();
    }
    // 当前成员所需的数据同步已确认，可以解除基底读者保护。
    return true;
}

// 在原地覆盖数据前同步打孔后的元数据，并协调其他正在补读的协程。
bool journal_flusher_co::fsync_meta(int wait_base)
{
    // 尚未取得同步资格时重新检查补读计数和当前同步占用。
    if (wait_state == wait_base)        goto resume_0;
    // 已取得资格但缺提交槽时保留占用，直接恢复申请。
    else if (wait_state == wait_base+1) goto resume_1;
    // 已安排元数据同步时等待本次回调，不重复提交。
    else if (wait_state == wait_base+2) goto resume_2;
    // 配置禁用元数据同步时，前面已经完成的块写足以通过此阶段。
    if (bs->dsk.disable_meta_fsync)
    {
        return true;
    }
resume_0:
    // 仍有严格校验补读尚未结束，或已有协程负责同步时暂不发起新请求。
    if (flusher->wanting_meta_fsync || flusher->fsyncing_meta > 0)
    {
        // 后续仍需重新竞争同步资格，尚未占用提交槽。
        wait_state = wait_base;
        return false;
    }
    // 在申请提交槽之前占用同步阶段，防止等待槽位期间其他协程也进入。
    flusher->fsyncing_meta = true;
    // Sync batch is ready. Do it.
    // 取得一个元数据同步提交槽，暂时无槽时保持同步占用。
    await_sqe(1);
    // 设置零长度预期，让通用回调将非零同步结果视为失败。
    data->iov = { 0 };
    // 通过本协程的写回调确认元数据设备同步结果。
    data->callback = simple_callback_w;
    // 对元数据设备准备 DATASYNC，使打孔后的位图和校验先于数据覆盖得到确认。
    io_uring_prep_fsync(sqe, bs->dsk.meta_fd, IORING_FSYNC_DATASYNC);
    // 登记待返回的同步请求，保持同步资格直到回调成功。
    wait_count++;
resume_2:
    // 元数据同步尚未返回时不能复用同步资格或开始覆盖数据。
    if (wait_count > 0)
    {
        // 恢复时只等待已发出的设备请求。
        wait_state = wait_base+2;
        return false;
    }
    // Sync completed. All previous coroutines waiting for it must be resumed
    // 成功回调已扣清等待数，释放元数据同步占用。
    flusher->fsyncing_meta = false;
    // 让等待同步资格的其他协程重新检查自己的进入条件。
    bs->ringloop->wakeup();
    // 当前协程可以继续执行日志片段的原地覆盖。
    return true;
}

// 推进已经完成但尚未同步的写入，按提交前的 LSN 快照向堆确认持久化。
bool journal_flusher_co::fsync_buffer(int wait_base)
{
    // 等待其他后台同步者时恢复到共享占用检查。
    if (wait_state == wait_base)        goto resume_0;
    // 已占用同步阶段但提交空间不足时重新取完成水位并尝试提交。
    else if (wait_state == wait_base+1) goto resume_1;
    // 设备同步已经安排时只等待该批回调归零。
    else if (wait_state == wait_base+2) goto resume_2;
    // 按设备同步开关和未同步写计数判断是否存在需要安排的请求。
    if (!bs->has_unsynced())
    {
        // 没有待同步写时直接返回，不在此分支额外推进堆水位。
        return true;
    }
resume_0:
    // 已有后台同步占用时不能同时消费同一组未同步写计数。
    if (flusher->syncing_buffer)
    {
        // 保存等待资格的位置，尚未增加自己的活动和同步计数。
        wait_state = wait_base+0;
        return false;
    }
    // 将跨轮等待的设备同步计入活动工作，避免调度和停止检查遗漏它。
    flusher->active_flushers++;
    // 占用后台同步阶段，前台 do_sync 也会通过此计数等待。
    flusher->syncing_buffer++;
resume_1:
    // 重新尝试整批提交前不应遗留任何已经发出的同步请求。
    assert(!wait_count);
    // 只记下此刻连续完成的 LSN 前缀，之后完成的写不能由本批提前确认。
    fsynced_lsn = bs->heap->get_completed_lsn();
    // 按未同步设备及共享描述符安排整批同步，实际发出的请求共同更新等待数。
    if (!bs->submit_fsyncs(wait_count))
    {
        // 整批提交槽不足时尚未发出请求，保留占用并在下轮重新取快照。
        wait_state = wait_base+1;
        return false;
    }
resume_2:
    // 任何一个所需设备仍未确认时，都不能公布这批 LSN 已持久化。
    if (wait_count > 0)
    {
        // 等待 submit_fsyncs 设置的完成回调逐个扣减计数。
        wait_state = wait_base+2;
        return false;
    }
    // 全部同步返回后按序应用快照内的堆变更，可能产生新的可合并对象和回收进度。
    bs->heap->mark_lsn_fsynced(fsynced_lsn);
    // 本批持久化状态已交给堆，结束额外的后台活动阶段。
    flusher->active_flushers--;
    // 释放同步占用，允许前台或下一轮后台同步继续。
    flusher->syncing_buffer--;
    return true;
}

// 将堆已同步的 LSN 串行写入超级块，限制重启后需要重新验证的意图写范围。
bool journal_flusher_co::trim_lsn(int wait_base)
{
    // 等另一个超级块更新结束后重新读取最新持久化水位。
    if (wait_state == wait_base)        goto resume_0;
    // 已经改好共享超级块但尚无提交槽时，直接继续申请槽位。
    else if (wait_state == wait_base+1) goto resume_1;
    // 已发出带同步语义的超级块写时，只等该次回调。
    else if (wait_state == wait_base+2) goto resume_2;
resume_0:
    // 其他协程仍在写同一超级块时，不能改动其缓冲或并发提交旧水位。
    if (flusher->trimming_lsn)
    {
        // Allow only one coroutine to update the superblock at a time to prevent parallel
        // block updates or the device may in theory apply them in any order.
        // 保留调用阶段的恢复基号，待当前更新者完成后重新竞争。
        wait_state = wait_base;
        return false;
    }
    // 取得更新资格后读取已同步前缀，不能直接使用仅完成写入的 LSN。
    fsynced_lsn = bs->heap->get_fsynced_lsn();
    // 超级块已记录相同水位时无需再写一个元数据块。
    if (((blockstore_meta_header_v3_t*)bs->meta_superblock)->completed_lsn == fsynced_lsn)
    {
        // 复用此前完成的更新，不增加活动计数也不占用提交槽。
        return true;
    }
    // 从修改共享缓冲之前一直到同步写回调结束都禁止其他更新者进入。
    flusher->trimming_lsn = true;
    // 即使正在等待提交槽，超级块更新也属于尚未完成的后台工作。
    flusher->active_flushers++;
    // 将堆的已同步水位写入 v3 头部供下次启动读取。
    ((blockstore_meta_header_v3_t*)bs->meta_superblock)->completed_lsn = fsynced_lsn;
    // 头部内容改变后重新计算 CRC32C，使重启校验覆盖新的完成水位。
    ((blockstore_meta_header_v3_t*)bs->meta_superblock)->set_crc32c();
    // 缺少提交槽时保留已更新的超级块缓冲和独占状态。
    await_sqe(1);
    // 以整个元数据块为写入单位，缓冲在回调结束之前必须保持有效。
    data->iov = (struct iovec){ bs->meta_superblock, (size_t)bs->dsk.meta_block_size };
    // 通用写回调要求返回完整元数据块长度，短写或错误会终止进程。
    data->callback = simple_callback_w;
    // 超级块位于元数据区起点，普通堆元数据块从它之后开始。
    io_uring_prep_writev(sqe, bs->dsk.meta_fd, &data->iov, 1, bs->dsk.meta_offset);
    // Update superblock with datasync
    // 为这次超级块写单独要求数据同步语义，等待完成后再放行后续覆盖。
    sqe->rw_flags = RWF_DSYNC;
    // 已安排写入但尚未收到完整写回结果。
    wait_count++;
resume_2:
    // 同步写尚未完成时继续保护共享超级块及其更新顺序。
    if (wait_count > 0)
    {
        // 保存等待回调的位置，恢复后不重复修改头部或提交写入。
        wait_state = wait_base+2;
        return false;
    }
    // Superblock is updated, resume everyone who was waiting for it
    // 完整同步写回后解除独占，下一更新者才可修改同一缓冲。
    flusher->trimming_lsn = false;
    // 唤醒等待超级块的协程，让它们重新比较各自所需的持久化水位。
    bs->ringloop->wakeup();
    // 结清本次超级块更新的活动引用，调用方原有的对象活动引用仍由其管理。
    flusher->active_flushers--;
    // 返回原调用阶段，继续周期性取队流程或执行已受保护的基底覆盖。
    return true;
}
