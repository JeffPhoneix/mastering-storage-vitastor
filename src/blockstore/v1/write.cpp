// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "impl.h"
#include "internal.h"

namespace v1 {

// A deletion supersedes everything written before it and is stable as soon as it's written,
// so versions preceding it that aren't in the journal yet are free to forget. And they have to
// be forgotten: a big write is only journaled when it gets synced, so leaving one behind would
// put its journal entry after the deletion and recovery would replay them in the wrong
// order, resurrecting the object. Returns false if a preceding write is still running -
// its completion refers to the entry, so we have to let it finish first.
//
// Entries which are already synced must NOT be forgotten. Their journal entries are on the disk
// and can't be taken back, while the deletion itself only reaches the journal on the next sync.
// Forgetting them drops their journal references, and the journal may then be trimmed past the
// object's big write while its small writes still sit in later sectors kept alive by other
// objects - recovery would then replay those small writes with no base under them.
// An entry which isn't in the unsynced lists any more has been taken over by a sync which is
// still in flight: continue_sync() swaps those lists over to itself, but the entries only get
// the SYNCED state later, in ack_sync()
// 判断指定对象版本是否仍由公共待同步队列持有，供删除决定能否撤销它。
static bool is_still_unsynced(const std::vector<obj_ver_id> & unsynced, obj_ver_id ov)
{
    // 同一对象可能积累多个版本，必须逐项核对完整版本键。
    for (auto & u: unsynced)
        // 命中说明同步操作尚未取走这个版本。
        if (u == ov)
            return true;
    // 队列中找不到时，不能仅凭脏项尚未标为同步就将它删除。
    return false;
}

// 在追加删除日志前清理可被删除覆盖的未同步版本，返回 false 时保留请求等待重试。
bool blockstore_impl_t::forget_unstable_before_delete(blockstore_op_t *op, blockstore_dirty_db_t::iterator dirty_it)
{
    // 全部立即提交时，大写自行追加日志，无需从后续同步批次中剔除。
    if (immediate_commit == IMMEDIATE_ALL)
    {
        // Everything is journaled as soon as it's written here, so nothing can end up
        // behind the deletion in the journal and there is nothing to forget
        return true;
    }
    // 先确定可撤销区间的左端，右端始终排除当前删除项。
    auto first_it = dirty_it;
    // 从删除版本向前检查，整段确认安全后才改动队列和引用。
    while (first_it != dirty_db.begin())
    {
        // 用临时迭代器探查前项，遇到必须保留的版本时不扩大清理范围。
        auto prev_it = first_it;
        prev_it--;
        // 到达其他对象或已同步版本即停止，保留回放仍需的日志引用。
        if (prev_it->first.oid != op->oid || IS_SYNCED(prev_it->second.state))
            break;
        // 等待提交或尚未完成的写仍要使用脏项，删除须让它先完成。
        if (IS_IN_FLIGHT(prev_it->second.state))
            return false;
        // 按写类型查公共队列，识别已被某次同步取走却尚未标为 SYNCED 的版本。
        if (!is_still_unsynced(IS_BIG_WRITE(prev_it->second.state) ? unsynced_big_writes : unsynced_small_writes, prev_it->first))
        {
            // A sync in flight already owns it, so we can't erase it here: that would leave
            // the sync with a dangling dirty_db entry in ack_sync() and would decrement
            // unstable_unsynced a second time.
            // A small write is journaled as soon as it's dequeued, so it is already in front
            // of our deletion. A big write is not: its journal entry is only written when the
            // sync reaches its journaling phase, which may well be after our deletion is
            // journaled. Journal replay would then take it for a new write over the deletion
            // and resurrect the object, so wait for that sync to finish instead
            // 大写的日志可能还没生成，必须等同步完成，防止回放时它排到删除之后。
            if (IS_BIG_WRITE(prev_it->second.state))
                return false;
            // 小写在出队时已占好日志位置，保留该项及更早版本即可。
            break;
        }
        // 前项仍在公共队列中，将它纳入本次删除接管的连续区间。
        first_it = prev_it;
    }
    // 没有版本需要接管时，也无需阻挡后续同步。
    if (first_it == dirty_it)
        return true;
    // Their durability becomes ours: they're acknowledged, but from now on the only thing
    // on the disk which accounts for them is our deletion. A sync started before we're
    // journaled and acked would otherwise find nothing to do and report success
    // 暂停队列中的同步，避免旧写已移走而删除尚未登记时误报同步完成。
    unsynced_forgotten++;
    // 由本次删除在完成记账或取消时归还这一次同步阻挡计数。
    PRIV(op)->forgot_unsynced = true;
    // 逐版本撤销待同步记账，保留作为右端点的删除记录。
    for (auto it = first_it; it != dirty_it; it++)
    {
        // Drop it from the unsynced lists so that a later sync doesn't journal it
        // 大写还占用未来补写日志条目的预算，需要单独退还。
        bool is_big = IS_BIG_WRITE(it->second.state);
        // 小写和删除共用待同步小写数组。
        auto & unsynced = is_big ? unsynced_big_writes : unsynced_small_writes;
        // 在对应数组中定位当前脏项，不影响别的对象或同对象其他版本。
        for (size_t i = 0; i < unsynced.size(); i++)
        {
            // 对象和版本必须同时匹配才能撤销这笔待同步写。
            if (unsynced[i].oid == it->first.oid && unsynced[i].version == it->first.version)
            {
                // 移出公共数组，后续同步便不会再为该版本补日志或确认状态。
                unsynced.erase(unsynced.begin()+i, unsynced.begin()+i+1);
                // 仅延迟写日志的大写需要减少预留条目数。
                if (is_big && immediate_commit != IMMEDIATE_ALL)
                    unsynced_big_write_count--;
                // 每个版本只撤销一次，删除元素后不再沿原下标继续扫描。
                break;
            }
        }
        // 对未带 INSTANT 位且未同步的记录，撤销为后续稳定操作预留的计数。
        if (!(it->second.state & BS_ST_INSTANT) && !IS_SYNCED(it->second.state))
        {
            unstable_unsynced--;
            // 负数意味着同一份未同步预算被重复扣除。
            assert(unstable_unsynced >= 0);
        }
    }
    // 从对象所属分片找到刷回后仍在使用的数据块。
    auto & clean_db = clean_db_shard(op->oid);
    auto clean_it = clean_db.find(op->oid);
    // 没有干净副本时用最大值表示无需保护任何实际块位置。
    uint64_t clean_loc = clean_it != clean_db.end() ? clean_it->second.location : UINT64_MAX;
    // 释放区间内的动态数据、日志引用和不再保留的大写数据块。
    erase_dirty(first_it, dirty_it, clean_loc);
    // 空间预算已变化，通知等待日志的请求重新检查容量。
    wakeup_wait_journal();
    return true;
}

// 为写入或删除确定版本、依赖和脏项，返回 false 时入队方直接安排结果回调。
bool blockstore_impl_t::enqueue_write(blockstore_op_t *op)
{
    // Check or assign version number
    // 分别记录是否命中脏版本、前一版本是否已删除、是否仍需同步及本次操作类型。
    bool found = false, deleted = false, unsynced = false, is_del = (op->opcode == BS_OP_DELETE);
    // 跟踪前序大写、删除刷回及当前开放日志扇区对新版本的约束。
    bool wait_big = false, wait_del = false, in_open_sector = false;
    // dyn 最终交给脏项保存，dyn_ptr 指向实际位图起始地址。
    void *dyn = NULL;
    uint8_t *dyn_ptr = NULL;
    // 删除只记录版本，不携带数据也不分配位图和校验数组。
    if (is_del)
    {
        op->len = 0;
    }
    else
    {
        // 动态信息放不进指针字段时，另行分配带引用计数的缓冲区。
        if (alloc_dyn_data)
        {
            // FIXME: Working with `dyn_data` has to be refactored somehow but I first have to decide how :)
            // +sizeof(int) = refcount
            // 按本次写入的字节范围计算位图和所覆盖校验块所需的总字节数。
            size_t dyn_size = dsk.dirty_dyn_size(op->offset, op->len);
            // 清零新缓冲区，为没有前序版本的对象提供空位图。
            dyn = calloc_or_die(1, dyn_size+sizeof(int));
            // 新建的脏版本先持有一个引用，后续读路径可以共享这段信息。
            *((int*)dyn) = 1;
        }
        // 外置布局跳过引用计数，内联布局直接使用 dyn 字段本身的字节。
        dyn_ptr = (alloc_dyn_data ? (uint8_t*)dyn+sizeof(int) : (uint8_t*)&dyn);
    }
    // 没有脏版本和干净版本时，从版本 1 开始分配。
    uint64_t version = 1;
    // 脏表还包含已排队的写，优先据此排定同对象新请求的版本。
    if (dirty_db.size() > 0)
    {
        // 以对象的最大版本为上界，向前寻找该对象最新的脏记录。
        auto dirty_it = dirty_db.upper_bound((obj_ver_id){
            .oid = op->oid,
            .version = UINT64_MAX,
        });
        dirty_it--; // segfaults when dirty_db is empty
        // 上界前一项可能属于相邻对象，只有对象标识一致才能沿用其状态。
        if (dirty_it != dirty_db.end() && dirty_it->first.oid == op->oid)
        {
            // 稳定写不能直接跟在仍需单独确认稳定性的普通脏版本后面。
            if (op->opcode == BS_OP_WRITE_STABLE && !IS_INSTANT(dirty_it->second.state))
            {
                // 以参数错误拒绝这种版本链，调用方不会再把它加入提交队列。
                op->retval = -EINVAL;
                // 脏表还未接管新缓冲区，提前退出时由这里释放外置数据。
                if (!is_del && alloc_dyn_data)
                {
                    free(dyn);
                }
                return false;
            }
            // 命中脏版本后不再从较旧的干净副本推导新版本。
            found = true;
            // 自动分配和显式版本冲突检查都以最新脏版本加一为基准。
            version = dirty_it->first.version + 1;
            // 删除后的第一次写需要建立新的数据基底，不能沿用旧位图。
            deleted = IS_DELETE(dirty_it->second.state);
            // 低版本重建对象时，先据此决定是否需要补发同步。
            unsynced = !IS_SYNCED(dirty_it->second.state);
            // 前一写仍在等删除刷回时，后来的写也不能提前恢复低版本。
            wait_del = ((dirty_it->second.state & BS_ST_WORKFLOW_MASK) == BS_ST_WAIT_DEL);
            // 未同步的大写直接形成依赖，跟在它后面的小写继续传递该依赖。
            wait_big = (dirty_it->second.state & BS_ST_TYPE_MASK) == BS_ST_BIG_WRITE
                ? !IS_SYNCED(dirty_it->second.state)
                : ((dirty_it->second.state & BS_ST_WORKFLOW_MASK) == BS_ST_WAIT_BIG);
            // 记录前项是否仍落在当前可追加的日志扇区，供删除刷回前检查。
            in_open_sector = dirty_it->second.journal_sector == journal.sector_info[journal.cur_sector].offset;
            // 只有在现存对象上继续写入时，才继承上一脏版本的外部位图。
            if (!is_del && !deleted)
            {
                // 读取旧脏项时也要区分带引用计数的外置布局和内联布局。
                void *dyn_from = alloc_dyn_data
                    ? (uint8_t*)dirty_it->second.dyn_data + sizeof(int) : (uint8_t*)&dirty_it->second.dyn_data;
                // 仅复制位图，本次覆盖范围的校验值随后重新计算。
                memcpy(dyn_ptr, dyn_from, dsk.clean_entry_bitmap_size);
            }
        }
    }
    // 没有同对象脏项时，改从已刷回的元数据取得版本和位图。
    if (!found)
    {
        // 按对象定位干净索引分片，查找已有的数据块映射。
        auto & clean_db = clean_db_shard(op->oid);
        auto clean_it = clean_db.find(op->oid);
        // 找到干净副本时，新版本必须排在该副本之后。
        if (clean_it != clean_db.end())
        {
            version = clean_it->second.version + 1;
            // 删除不需要携带干净副本的位图。
            if (!is_del)
            {
                // 从干净块对应的元数据取得外部位图，作为当前写的默认值。
                void *bmp_ptr = get_clean_entry_bitmap(clean_it->second.location, dsk.clean_entry_bitmap_size);
                memcpy(dyn_ptr, bmp_ptr, dsk.clean_entry_bitmap_size);
            }
        }
        else
        {
            // 两级索引都未命中，按对象不存在处理首次写入和重复删除。
            deleted = true;
        }
    }
    // 对不存在或最新版本已删除的对象重复删除，直接成功且不再生成日志。
    if (deleted && is_del)
    {
        // Already deleted
        op->retval = 0;
        return false;
    }
    // 零表示当前版本键就是最终版本，无需在出队时换回原键。
    PRIV(op)->real_version = 0;
    // 调用者传入版本 0 时，由本地索引分配下一个递增版本。
    if (op->version == 0)
    {
        op->version = version;
    }
    // 显式版本低于下一可用值时，仅删除后的重建路径允许暂时改用更高的键。
    else if (op->version < version)
    {
        // Implicit operations must be added like that: DEL [FLUSH] BIG [SYNC] SMALL SMALL
        // 删除本身或已经等待其刷回的后继写，都可能处于版本重新起算阶段。
        if (deleted || wait_del)
        {
            // It's allowed to write versions with low numbers over deletes
            // However, we have to flush those deletes first as we use version number for ordering
#ifdef BLOCKSTORE_DEBUG
            printf("Write %jx:%jx v%ju over delete (real v%ju) offset=%u len=%u\n", op->oid.inode, op->oid.stripe, version, op->version, op->offset, op->len);
#endif
            // 在旧删除记录离开脏表之前，禁止按原低版本提交。
            wait_del = true;
            // 保存调用者指定的低版本，解除等待后还要再次检查冲突。
            PRIV(op)->real_version = op->version;
            // 暂借递增版本，让新写在有序脏表中排到删除及其后继之后。
            op->version = version;
            // 前项已同步却仍位于开放扇区且没有在途扇区写时，检查刷回边界能否推进。
            if (!unsynced && in_open_sector &&
                journal.sector_info[journal.cur_sector].flush_count == 0)
            {
                // In exotic configurations without no_same_sector_overwrites, the deletion may reside
                // in the current sector. In that case nothing advances dirty_start and the deletion
                // becomes unflushable... Example is test_blockstore_chaos --seed 10901878
                // 扇区没有新修改时可直接封口，不必再写一次日志。
                if (!journal.sector_info[journal.cur_sector].dirty)
                {
                    // If it's unmodified we can just move to the next sector
                    // Probably unreachable currently due to "Forcibly move to the next sector" logic below
                    // 将剩余容量视为用尽，使下一条日志换到新扇区。
                    journal.in_sector_pos = journal.block_size;
                    // 推进已写边界，让后台刷回可以越过这个删除所在的扇区。
                    mark_not_dirty(journal.cur_sector);
                }
                else
                {
                    // If it's modified we may add a SYNC so it writes the sector out
                    // 全部立即提交的路径不应留下这种无人提交的脏扇区。
                    assert(immediate_commit != IMMEDIATE_ALL);
                    // 扇区还有未写修改，转入补发同步路径。
                    unsynced = true;
                }
            }
            // 前项尚未同步或扇区仍脏时，让内部同步排在新写之前。
            if (unsynced)
            {
                // Issue an additional sync so the delete reaches the journal
                // 单独分配内部请求，使其能跨越异步同步阶段存活到回调。
                blockstore_op_t *sync_op = new blockstore_op_t;
                sync_op->opcode = BS_OP_SYNC;
                // 携带对象和临时版本，回调据此定位排在新写之前的版本。
                sync_op->oid = op->oid;
                sync_op->version = op->version;
                // 同步回调只尝试加速已稳定版本的刷回，不能假定本次同步接管了前项。
                sync_op->callback = [this](blockstore_op_t *sync_op)
                {
                    // 临时版本减一就是入队时观察到的前驱版本。
                    unshift_stable_flush((obj_ver_id){
                        .oid = sync_op->oid,
                        .version = sync_op->version-1,
                    });
                    // 内部同步已完成回调职责，释放它自己的请求对象。
                    delete sync_op;
                };
                // 将同步交给块存储跟踪并先行入队，新写此时尚未进入提交队列。
                enqueue_own_op(sync_op);
            }
            else
            {
                // 前项无需再同步时，直接尝试把稳定版本放到刷回队首。
                unshift_stable_flush((obj_ver_id){
                    .oid = op->oid,
                    .version = version-1,
                });
            }
        }
        else
        {
            // Invalid version requested
#ifdef BLOCKSTORE_DEBUG
            printf("Write %jx:%jx v%ju requested, but we already have v%ju\n", op->oid.inode, op->oid.stripe, op->version, version);
#endif
            // 普通对象上的显式旧版本会破坏递增顺序，向调用者报告版本冲突。
            op->retval = -EEXIST;
            // 冲突请求没有建立脏项，外置缓冲区仍归本函数释放。
            if (!is_del && alloc_dyn_data)
            {
                free(dyn);
            }
            return false;
        }
    }
    // 此处按请求长度判断是否补同步，部分写新对象稍后仍会被归为大写。
    bool imm = (op->len < dsk.data_block_size ? (immediate_commit != IMMEDIATE_NONE) : (immediate_commit == IMMEDIATE_ALL));
    // 非立即提交的局部覆盖依赖前序大写，或排队数达到非零阈值时，先插入同步。
    if (wait_big && !is_del && !deleted && op->len < dsk.data_block_size && !imm ||
        !imm && autosync_writes && unsynced_queued_ops >= autosync_writes)
    {
        // Issue an additional sync so that the previous big write can reach the journal
        // 建立独立的同步操作，让已完成的大写有机会先取得日志位置。
        blockstore_op_t *sync_op = new blockstore_op_t;
        sync_op->opcode = BS_OP_SYNC;
        // 内部同步没有外部结果接收者，完成后自行释放请求。
        sync_op->callback = [](blockstore_op_t *sync_op)
        {
            delete sync_op;
        };
        // 同步经过 enqueue_op 时会重置自动同步所用的排队计数。
        enqueue_own_op(sync_op);
    }
    // 本次未插入同步时，只累计按长度判定为延迟提交的请求。
    else if (!imm)
        unsynced_queued_ops++;
#ifdef BLOCKSTORE_DEBUG
    if (is_del)
        printf("Delete %jx:%jx v%ju\n", op->oid.inode, op->oid.stripe, op->version);
    else if (!wait_del)
        printf("Write %jx:%jx v%ju offset=%u len=%u\n", op->oid.inode, op->oid.stripe, op->version, op->offset, op->len);
#endif
    // No strict need to add it into dirty_db here except maybe for listings to return
    // correct data when there are inflight operations in the queue
    // 将操作类型、提交前等待阶段和即时稳定标志编码到同一个脏项状态中。
    uint32_t state;
    // 删除无需分配数据块，先登记为待执行的删除版本。
    if (is_del)
        state = BS_ST_DELETE | BS_ST_IN_FLIGHT;
    else
    {
        // 整块覆盖或对象不存在时分配新数据块，只有现存对象的局部覆盖写入日志载荷。
        state = (op->len == dsk.data_block_size || deleted ? BS_ST_BIG_WRITE : BS_ST_SMALL_WRITE);
        // 启用限速的小写从入队开始计时，后续计算延迟时包含排队时间。
        if (state == BS_ST_SMALL_WRITE && throttle_small_writes)
            clock_gettime(CLOCK_REALTIME, &PRIV(op)->tv_begin);
        // 删除刷回优先于大写依赖，erase_dirty 解除删除等待时再安排后继顺序。
        if (wait_del)
            state |= BS_ST_WAIT_DEL;
        // 小写必须等作为基底的大写同步后，才能追加自己的日志。
        else if (state == BS_ST_SMALL_WRITE && wait_big)
            state |= BS_ST_WAIT_BIG;
        else
            // 没有前序依赖时允许出队，读路径此时仍会跳过该版本。
            state |= BS_ST_IN_FLIGHT;
        // 稳定写携带 INSTANT 位，完成同步后可直接尝试进入稳定流程。
        if (op->opcode == BS_OP_WRITE_STABLE)
            state |= BS_ST_INSTANT;
        // 调用者显式提供位图时，用它覆盖继承或初始化得到的位图。
        if (op->bitmap)
            memcpy(dyn_ptr, op->bitmap, dsk.clean_entry_bitmap_size);
    }
    // 等待旧删除刷回时主动请求回收，解除 WAIT_DEL 时由 erase_dirty 配对释放。
    if (wait_del)
    {
        // Entering WAIT_DEL -> request_trim, exiting -> release_trim
        flusher->request_trim();
    }
    // Calculate checksums
    // FIXME: Allow to receive checksums from outside?
    // 仅为启用数据校验且有实际载荷的写计算校验值，避免空范围末字节下溢。
    if (!is_del && dsk.data_csum_type && op->len > 0)
    {
        // 校验数组紧跟在外部位图之后，下标从本次覆盖的首个校验块算起。
        uint32_t *data_csums = (uint32_t*)(dyn_ptr + dsk.clean_entry_bitmap_size);
        // 用首字节和末字节分别确定覆盖区间两端的校验块编号。
        uint32_t start = op->offset / dsk.csum_block_size;
        uint32_t end = (op->offset+op->len-1) / dsk.csum_block_size;
        // 新数据块边缘按零补齐计算，小写仅校验日志实际保存的片段。
        auto fn = state & BS_ST_BIG_WRITE ? crc32c_pad : crc32c_nopad;
        // 写入只落在一个校验块时，一次传入首尾两侧的缺口长度。
        if (start == end)
            data_csums[0] = fn(0, op->buf, op->len, op->offset - start*dsk.csum_block_size, (end+1)*dsk.csum_block_size - (op->offset+op->len));
        else
        {
            // First block
            // 首块只取请求起点至块尾的数据，并给出块首缺口的字节数。
            data_csums[0] = fn(0, op->buf, dsk.csum_block_size*(start+1)-op->offset, op->offset - start*dsk.csum_block_size, 0);
            // Intermediate blocks
            // 中间各块均被完整覆盖，按相对请求缓冲区的偏移逐块计算 CRC。
            for (uint32_t i = start+1; i < end; i++)
                data_csums[i-start] = crc32c(0, (uint8_t*)op->buf + dsk.csum_block_size*i-op->offset, dsk.csum_block_size);
            // Last block
            // 末块从块首取到请求结束，剩余尾部是否补零由写类型决定。
            data_csums[end-start] = fn(
                0, (uint8_t*)op->buf + end*dsk.csum_block_size - op->offset,
                op->offset+op->len - end*dsk.csum_block_size,
                0, (end+1)*dsk.csum_block_size - (op->offset+op->len)
            );
        }
    }
    // 以对象和当前排队版本登记脏项，让后续请求在实际提交前也能看到版本依赖。
    dirty_db.emplace((obj_ver_id){
        .oid = op->oid,
        .version = op->version,
    }, (dirty_entry){
        // 保留已判定的写类型和等待阶段，出队时只推进工作阶段。
        .state = state,
        // 新脏项尚无附加标志，数据位置待出队分配后填写。
        .flags = 0,
        .location = 0,
        // 保存对象内的字节范围，删除统一使用零偏移和零长度。
        .offset = is_del ? 0 : op->offset,
        .len = is_del ? 0 : op->len,
        // 零表示还没有持有日志扇区引用，延迟提交的大写到同步阶段才填写。
        .journal_sector = 0,
        // 将位图和校验信息交给脏项，后续由脏项清理路径释放。
        .dyn_data = dyn,
    });
    // 告知 enqueue_op 继续初始化私有状态并排入提交队列。
    return true;
}

// Ask the flusher to flush <ov> right now, but only if it's already stable.
// A sync we submit ourselves may complete without syncing anything, because a sync submitted
// before it has already taken those writes over and is still in flight. In that case the entry
// becomes stable - and is queued for flushing by mark_stable() - when that sync completes,
// and forcing a flush of a still unstable entry would abort the flusher
// 仅为仍存在且已稳定的前驱加速刷回，避免把同步尚未确认的版本交给刷回器。
void blockstore_impl_t::unshift_stable_flush(obj_ver_id ov)
{
    // 异步同步返回时原版本可能已经刷回，须按键重新查找。
    auto dirty_it = dirty_db.find(ov);
    // 同对象正在刷回时登记后续目标版本，只有未被接管的稳定项才需要插队。
    if (dirty_it != dirty_db.end() && IS_STABLE(dirty_it->second.state) && !flusher->requeue_after_flush(ov))
    {
        // 优先刷回阻塞低版本重建的前驱，缩短 WAIT_DEL 的等待时间。
        flusher->unshift_flush(ov, true);
    }
}

// 撤销失败版本起的同对象脏项，给队列里的后继写留下相同错误并完成当前请求。
void blockstore_impl_t::cancel_all_writes(blockstore_op_t *op, blockstore_dirty_db_t::iterator dirty_it, int retval)
{
    // 若失败的是已接管旧写的删除，不能让它继续阻挡同步队列。
    if (PRIV(op)->forgot_unsynced)
    {
        // 清除请求上的接管标志并归还对应的全局计数。
        PRIV(op)->forgot_unsynced = false;
        unsynced_forgotten--;
    }
    // 按有序键从失败版本向后清理，遇到下一对象即停止。
    while (dirty_it != dirty_db.end() && dirty_it->first.oid == op->oid)
    {
        // 删除索引项之前先释放它持有的位图和校验数据引用。
        free_dirty_dyn_data(dirty_it->second);
        // 先取得下一项再移除当前键，保留继续遍历的位置。
        dirty_db.erase(dirty_it++);
    }
    // 以当前请求在提交队列中的位置区分前驱和应取消的后继。
    bool found = false;
    // 扫描提交队列，为仍在等待的同对象写传播失败结果。
    for (auto other_op: submit_queue)
    {
        // 队列压缩期间已完成的槽位可能为空，不能再访问其请求。
        if (!other_op)
        {
            // freed operations during submitting are zeroed
        }
        // 遇到当前请求只开启后继扫描，重复出现也不把它标为后继。
        else if (other_op == op)
        {
            // <op> may be present in queue multiple times due to moving operations in submit_queue
            found = true;
        }
        // 只标记当前位置之后的同对象普通写和稳定写，不在这里回调其他操作。
        else if (found && other_op->oid == op->oid &&
            (other_op->opcode == BS_OP_WRITE || other_op->opcode == BS_OP_WRITE_STABLE))
        {
            // Mark operations to cancel them
            // 用保留的最大版本值区别取消标记与删除后待恢复的真实版本。
            PRIV(other_op)->real_version = UINT64_MAX;
            // 后继写沿用引发整段取消的错误码。
            other_op->retval = retval;
        }
    }
    // 当前失败请求立即交回错误，回调可能释放请求本身。
    op->retval = retval;
    FINISH_OP(op);
}

// First step of the write algorithm: dequeue operation and submit initial write(s)
// 首次出队时准备数据块写或日志写，已启动的操作则按异步阶段继续执行。
int blockstore_impl_t::dequeue_write(blockstore_op_t *op)
{
    // 非零阶段已有提交或等待记录，不能重复分配块或追加日志。
    if (PRIV(op)->op_state)
    {
        return continue_write(op);
    }
    // 使用入队时分配的版本键找到此次写对应的脏项。
    auto dirty_it = dirty_db.find((obj_ver_id){
        .oid = op->oid,
        .version = op->version,
    });
    // 首次出队依赖脏项存在，下面的等待检查先于取消标记判断。
    assert(dirty_it != dirty_db.end());
    // WAIT_DEL 和 WAIT_BIG 均排在 IN_FLIGHT 之前，依赖解除前留队重试。
    if ((dirty_it->second.state & BS_ST_WORKFLOW_MASK) < BS_ST_IN_FLIGHT)
    {
        // Don't dequeue
        return 0;
    }
    // 非零 real_version 可能是取消哨兵，也可能是删除后要恢复的低版本。
    if (PRIV(op)->real_version != 0)
    {
        // 识别前序失败传播的取消标记，沿用已填写的错误结果。
        if (PRIV(op)->real_version == UINT64_MAX)
        {
            // This is the flag value used to cancel operations
            // 析构请求私有状态并通知调用者，返回 2 让循环移出该请求。
            FINISH_OP(op);
            return 2;
        }
        // Restore original low version number for unblocked operations
#ifdef BLOCKSTORE_DEBUG
        printf("Restoring %jx:%jx version: v%ju -> v%ju\n", op->oid.inode, op->oid.stripe, op->version, PRIV(op)->real_version);
#endif
        // 恢复低版本前重新查看临时键的前驱，等待期间对象版本链可能已经变化。
        auto prev_it = dirty_it;
        // 位于表首时没有更早的脏项可与原版本冲突。
        if (prev_it != dirty_db.begin())
        {
            prev_it--;
            // 同对象的前驱版本仍不小于目标值时，恢复原键会破坏版本顺序。
            if (prev_it->first.oid == op->oid && prev_it->first.version >= PRIV(op)->real_version)
            {
                // Original version is still invalid
                // All subsequent writes to the same object must be canceled too
                printf("Tried to write %jx:%jx v%ju after delete (old version v%ju), but already have v%ju\n",
                    op->oid.inode, op->oid.stripe, PRIV(op)->real_version, op->version, prev_it->first.version);
                // 用版本冲突结束当前请求，并取消依赖这次重建的后续写。
                cancel_all_writes(op, dirty_it, -EEXIST);
                return 2;
            }
        }
        // 冲突检查通过后恢复外部版本，后续日志和回调都使用这个值。
        op->version = PRIV(op)->real_version;
        // 清除临时标记，资源不足再次出队时无需重复换键。
        PRIV(op)->real_version = 0;
        // 暂存脏项及其动态数据所有权，移除旧键时不释放这些内容。
        dirty_entry e = dirty_it->second;
        dirty_db.erase(dirty_it);
        // 用真实版本重新插入有序索引，并保存新迭代器供本轮提交使用。
        dirty_it = dirty_db.emplace((obj_ver_id){
            .oid = op->oid,
            .version = op->version,
        }, e).first;
    }
    // 写深度达到上限时暂不占用更多数据块、日志位置或提交槽。
    if (write_iodepth >= max_write_iodepth)
    {
        return 0;
    }
    // 大写重定向到新数据块，旧块在后续稳定刷回前仍可服务旧版本。
    if ((dirty_it->second.state & BS_ST_TYPE_MASK) == BS_ST_BIG_WRITE)
    {
        // 用当前日志游标模拟后续占用，不在容量检查时实际推进写指针。
        blockstore_journal_check_t space_check(this);
        // 为积压大写和本次大写估算条目空间，另为需要稳定确认的版本预留整扇区。
        if (!space_check.check_available(op, unsynced_big_write_count + 1,
            sizeof(journal_entry_big_write) + dsk.clean_dyn_size,
            (unstable_writes.size()+unstable_unsynced+((dirty_it->second.state & BS_ST_INSTANT) ? 0 : 1))*journal.block_size))
        {
            // 刷回器已无可推进的工作时，继续等待日志空间不会解除阻塞。
            if (space_check.give_up)
            {
                // 尚未分配新块，以可重试错误取消当前版本及其后继写。
                cancel_all_writes(op, dirty_it, -EAGAIN);
                return 2;
            }
            // 容量或扇区缓冲仍可能释放，保留请求等待检查器设置的条件满足。
            return 0;
        }
        // Big (redirect) write
        // 分配器返回数据块编号，取得提交槽后才将该块标为占用。
        uint64_t loc = data_alloc->find_free();
        // 最大整数表示当前找不到可用数据块。
        if (loc == UINT64_MAX)
        {
            // no space
            // 已稳定的大写或删除尚待刷回时，旧块仍有机会被回收。
            if (big_to_flush > 0)
            {
                // hope that some space will be available after flush
                // 主动请求刷回和裁剪，让等待空闲块的操作有机会继续。
                flusher->request_trim();
                // check_wait 在出现空块或可刷回的大写耗尽时解除等待并释放回收请求。
                PRIV(op)->wait_for = WAIT_FREE;
                return 0;
            }
            // 没有可期待的块回收时，向上游返回数据区空间耗尽。
            cancel_all_writes(op, dirty_it, -ENOSPC);
            return 2;
        }
        // 元数据常驻内存时，可在覆盖数据前核对空闲块对应的磁盘元数据槽。
        if (inmemory_meta)
        {
            // Check once more that metadata entry is zeroed (the reverse means a bug or corruption)
            // 用每个元数据块容纳的条目数，将数据块号换算为元数据块字节偏移。
            uint64_t sector = (loc / (dsk.meta_block_size / dsk.clean_entry_size)) * dsk.meta_block_size;
            // 余数给出块内条目下标，再乘条目大小定位具体记录。
            uint64_t pos = (loc % (dsk.meta_block_size / dsk.clean_entry_size));
            clean_disk_entry *entry = (clean_disk_entry*)((uint8_t*)metadata_buffer + sector + pos*dsk.clean_entry_size);
            // 空闲块若仍记录对象或版本，分配器与元数据不一致，禁止继续覆盖。
            if (entry->oid.inode || entry->oid.stripe || entry->version)
            {
                printf(
                    "Fatal error (metadata corruption or bug): tried to write object %jx:%jx v%ju"
                    " over a non-zero metadata entry %ju with %jx:%jx v%ju\n", op->oid.inode,
                    op->oid.stripe, op->version, loc, entry->oid.inode, entry->oid.stripe, entry->version
                );
                // 这种冲突无法按普通空间不足重试，直接终止进程。
                exit(1);
            }
        }
        // 先取得数据写提交槽，失败时宏设置 WAIT_SQE 并让请求留队。
        BS_SUBMIT_GET_SQE(sqe, data);
        // 从准备数据写到最终应答期间占用一个写深度名额。
        write_iodepth++;
        // 脏项保存数据区内的块首字节偏移，实际设备基址在准备 I/O 时再加。
        dirty_it->second.location = loc * dsk.data_block_size;
        // 保留大写类型和 INSTANT 位，切到已准备提交、读路径仍不可选的阶段。
        dirty_it->second.state = (dirty_it->second.state & ~BS_ST_WORKFLOW_MASK) | BS_ST_SUBMITTED;
#ifdef BLOCKSTORE_DEBUG
        printf(
            "Allocate block %ju for %jx:%jx v%ju\n",
            loc, op->oid.inode, op->oid.stripe, op->version
        );
#endif
        // 在分配位图中占住新块，避免后续请求再次选中它。
        data_alloc->set(loc, true);
        // 请求起点在位图粒度内的余数，就是新块首段需要补零的字节数。
        uint64_t stripe_offset = (op->offset % dsk.bitmap_granularity);
        // 请求结束位置的余数用于判断末段是否需要补到下一个粒度边界。
        uint64_t stripe_end = (op->offset + op->len) % dsk.bitmap_granularity;
        // Zero fill up to dsk.bitmap_granularity
        // 向量最多由前置零、用户数据和后置零三段组成。
        int vcnt = 0;
        // 起点未对齐时，先写零覆盖首个有效位图单元中未提供的前缀。
        if (stripe_offset)
        {
            PRIV(op)->iov_zerofill[vcnt++] = (struct iovec){ zero_object, (size_t)stripe_offset };
        }
        // 用户缓冲区作为中间段直接参与异步写，完成前仍需保持有效。
        PRIV(op)->iov_zerofill[vcnt++] = (struct iovec){ op->buf, op->len };
        // 尾端未对齐时，把余数换算成到下一边界的补零长度。
        if (stripe_end)
        {
            stripe_end = dsk.bitmap_granularity - stripe_end;
            // 追加零缓冲区，避免末个有效单元暴露新块中的旧内容。
            PRIV(op)->iov_zerofill[vcnt++] = (struct iovec){ zero_object, (size_t)stripe_end };
        }
        // 完成回调检查包含两侧补零的实际写入总字节数。
        data->iov.iov_len = op->len + stripe_offset + stripe_end; // to check it in the callback
        // 数据写完成后由通用回调扣减待完成数并推进写状态。
        data->callback = [this, op](ring_data_t *data) { handle_write_event(data, op); };
        // 从块首加请求偏移再减去前置补零量，得到向量首字节在数据区的位置。
        const uint64_t write_offset = (loc * dsk.data_block_size) + op->offset - stripe_offset;
        // 校验补齐后的整个向量仍位于已配置的数据区内。
        assert(write_offset+op->len+stripe_offset+stripe_end <= dsk.block_count*dsk.data_block_size);
        // 加上数据设备区域基址准备一次向量写，实际提交由外层循环统一完成。
        io_uring_prep_writev(sqe, dsk.data_fd, PRIV(op)->iov_zerofill, vcnt, dsk.data_offset + write_offset);
        // 这一阶段只等待新数据块写完，立即提交模式的日志写稍后另行安排。
        PRIV(op)->pending_ops = 1;
        // 普通写还需单独确认稳定性，先记入尚未同步的不稳定版本数。
        if (!(dirty_it->second.state & BS_ST_INSTANT))
        {
            unstable_unsynced++;
        }
        // 只有 IMMEDIATE_ALL 在本次大写过程中补日志，其余模式留给后续同步。
        if (immediate_commit != IMMEDIATE_ALL)
        {
            // Increase the counter, but don't save into unsynced_writes yet (can't sync until the write is finished)
            // 先占未来大写日志条目的预算，数据写完后才把版本交给公共同步队列。
            unsynced_big_write_count++;
            // 数据完成后从 3 进入 4，直接登记为已写、待同步。
            PRIV(op)->op_state = 3;
        }
        else
        {
            // 数据完成后从 1 进入 2，再为新数据块追加大写日志。
            PRIV(op)->op_state = 1;
        }
    }
    else /* if ((dirty_it->second.state & BS_ST_TYPE_MASK) == BS_ST_SMALL_WRITE) */
    {
        // Small (journaled) write
        // First check if the journal has sufficient space
        // 小写日志条目还需容纳外部位图及本次覆盖范围的校验值。
        uint64_t dyn_size = dsk.dirty_dyn_size(op->offset, op->len);
        // 两次容量试算共用一个游标，第二次从预留大写条目之后继续。
        blockstore_journal_check_t space_check(this);
        // 先为尚未记日志的大写留位，再计算小写条目、载荷和后续稳定记录的总需求。
        if (unsynced_big_write_count &&
            !space_check.check_available(op, unsynced_big_write_count,
                sizeof(journal_entry_big_write) + dsk.clean_dyn_size, 0)
            || !space_check.check_available(op, 1,
                sizeof(journal_entry_small_write) + dyn_size,
                op->len + (unstable_writes.size()+unstable_unsynced+((dirty_it->second.state & BS_ST_INSTANT) ? 0 : 1))*journal.block_size))
        {
            // 无法通过刷回腾出空间时，放弃本次小写并将错误传播给后继写。
            if (space_check.give_up)
            {
                // 返回可重试错误，当前请求已在取消路径中完成。
                cancel_all_writes(op, dirty_it, -EAGAIN);
                return 2;
            }
            // 尚可等待日志回收或扇区缓冲释放，本轮不推进实际日志游标。
            return 0;
        }
        // There is sufficient space. Check SQE(s)
        // 预检可能需要的扇区写和非空载荷写槽位，避免推进日志后才发现提交槽不足。
        BS_SUBMIT_CHECK_SQES(
            // Write current journal sector only if it's dirty and full, or in the immediate_commit mode
            (immediate_commit != IMMEDIATE_NONE ||
                !journal.entry_fits(sizeof(journal_entry_small_write) + dyn_size) ? 1 : 0) +
            (op->len > 0 ? 1 : 0)
        );
        // 小写即使分成多个日志 I/O，也只占一个请求级写深度名额。
        write_iodepth++;
        // Got SQEs. Prepare previous journal sector write if required
        // 延迟提交时若条目已放不下且旧扇区仍脏，先安排旧扇区写出。
        if (immediate_commit == IMMEDIATE_NONE &&
            !journal.entry_fits(sizeof(journal_entry_small_write) + dyn_size) &&
            journal.sector_info[journal.cur_sector].dirty)
        {
            // 将旧扇区写计入本请求的待完成项，随后才能切换日志扇区。
            prepare_journal_sector_write(journal.cur_sector, op);
        }
        // Then pre-fill journal entry
        // 必要时切换扇区，按稳定写标志选择回放类型并预填前一条目的校验值。
        journal_entry_small_write *je = (journal_entry_small_write*)prefill_single_journal_entry(
            journal, op->opcode == BS_OP_WRITE_STABLE ? JE_SMALL_WRITE_INSTANT : JE_SMALL_WRITE,
            sizeof(journal_entry_small_write) + dyn_size
        );
        // 记录条目所在扇区的日志相对字节偏移，载荷位置稍后单独分配。
        auto jsec = dirty_it->second.journal_sector = journal.sector_info[journal.cur_sector].offset;
        // 分别检查未回绕和已回绕的环形区间，条目必须位于已占用范围内。
        if (!(journal.next_free >= journal.used_start
            ? (jsec >= journal.used_start && jsec < journal.next_free)
            : (jsec >= journal.used_start || jsec < journal.next_free)))
        {
            printf(
                "BUG: journal offset %08jx is used by %jx:%jx v%ju (%ju refs) BUT used_start=%jx next_free=%jx\n",
                dirty_it->second.journal_sector, dirty_it->first.oid.inode, dirty_it->first.oid.stripe, dirty_it->first.version,
                journal.used_sectors[journal.sector_info[journal.cur_sector].offset],
                journal.used_start, journal.next_free
            );
            // 引用落到日志有效区间之外会破坏裁剪边界，立即中止。
            abort();
        }
        // 为该脏版本增加扇区引用，直到刷回、回滚或删除清理时才撤销。
        journal.used_sectors[journal.sector_info[journal.cur_sector].offset]++;
#ifdef BLOCKSTORE_DEBUG
        printf(
            "journal offset %08jx is used by %jx:%jx v%ju (%ju refs)\n",
            dirty_it->second.journal_sector, dirty_it->first.oid.inode, dirty_it->first.oid.stripe, dirty_it->first.version,
            journal.used_sectors[journal.sector_info[journal.cur_sector].offset]
        );
#endif
        // Figure out where data will be
        // 尾部放不下连续载荷时整体回绕到首个数据扇区，跳过日志头。
        auto next_next_free = (journal.next_free + op->len) <= journal.len ? journal.next_free : dsk.journal_block_size;
        // 零长度覆盖不占载荷空间，无需查询是否与在用日志扇区重叠。
        if (op->len > 0)
        {
            // 找出候选载荷起点及其之后最早仍被引用的日志扇区。
            auto journal_used_it = journal.used_sectors.lower_bound(next_next_free);
            // 若该扇区起点落在载荷半开区间内，写入将覆盖仍需回放的记录。
            if (journal_used_it != journal.used_sectors.end() &&
                journal_used_it->first < next_next_free + op->len)
            {
                printf(
                    "BUG: Attempt to overwrite used offset (%jx, %ju refs) of the journal with the object %jx:%jx v%ju: data at %jx, len %x!"
                    " Journal used_start=%08jx (%ju refs), next_free=%08jx, dirty_start=%08jx\n",
                    journal_used_it->first, journal_used_it->second, op->oid.inode, op->oid.stripe, op->version, next_next_free, op->len,
                    journal.used_start, journal.used_sectors[journal.used_start], journal.next_free, journal.dirty_start
                );
                // 检测到实际覆盖风险时终止进程，不继续使用失真的空间账目。
                exit(1);
            }
        }
        // double check that next_free doesn't cross used_start from the left
        // 验证选定的载荷起点没有从环的空闲一侧越过最早在用位置。
        assert(journal.next_free >= journal.used_start && next_next_free >= journal.next_free || next_next_free < journal.used_start);
        // 先把游标定位到实际载荷起点，条目和设备写都引用这个位置。
        journal.next_free = next_next_free;
        // 写入对象及版本键，回放时据此把增量归到正确的对象版本。
        je->oid = op->oid;
        je->version = op->version;
        // 记录载荷覆盖的对象内字节范围，供读取和刷回时拼接增量。
        je->offset = op->offset;
        je->len = op->len;
        // data_offset 指向日志区内的载荷字节位置，与对象内偏移分开保存。
        je->data_offset = journal.next_free;
        // 未使用分块校验时保存整段载荷的 CRC，启用分块校验时该字段置零。
        je->crc32_data = dsk.csum_block_size ? 0 : crc32c(0, op->buf, op->len);
        // 把位图和校验值紧接在固定头之后写入日志，外置引用计数不入盘。
        memcpy((void*)(je+1), (alloc_dyn_data
            ? (uint8_t*)dirty_it->second.dyn_data+sizeof(int) : (uint8_t*)&dirty_it->second.dyn_data), dyn_size);
        // 全部条目内容填好后计算条目 CRC，包含其后附加的动态信息。
        je->crc32 = je_crc32((journal_entry*)je);
        // 保存本条校验值，下一条预填时将它作为前驱校验值。
        journal.crc32_last = je->crc32;
        // With immediate_commit=none we normally leave the sector to be written out by a later
        // sync. But if it is already queued for writing in this same batch, our entry goes to
        // the disk with that write anyway - so join it instead of leaving the sector dirty,
        // otherwise the next operation to write the sector out would queue a second write of
        // it while the first one is still in flight. It costs no extra I/O: the write is
        // already prepared, so prepare_journal_sector_write() only subscribes us to it
        // 立即提交或本批已安排该扇区写时，本请求都必须等待相应的日志提交顺序。
        if (immediate_commit != IMMEDIATE_NONE || journal.sector_info[journal.cur_sector].submit_id)
        {
            // 首次安排会准备扇区写，同批追加则复用已有写并登记新的等待者。
            prepare_journal_sector_write(journal.cur_sector, op);
        }
        // 只有非空小写才另行提交载荷，版本递增请求可以只留下日志条目。
        if (op->len > 0)
        {
            // Prepare journal data write
            // 内存日志模式还要维护按日志偏移寻址的载荷副本，供后续读和刷回使用。
            if (journal.inmemory)
            {
                // Copy data
                // 将用户数据复制到刚分配的日志范围，设备写仍使用原请求缓冲区。
                memcpy((uint8_t*)journal.buffer + journal.next_free, op->buf, op->len);
            }
            // 从预检过的提交空间取得独立的日志载荷写槽。
            BS_SUBMIT_GET_SQE(sqe2, data2);
            // 向量同时保存载荷地址和回调要核对的预期写入长度。
            data2->iov = (struct iovec){ op->buf, op->len };
            // 给载荷写分配独立递增序号，使其与扇区写共用一条完成顺序。
            ++journal.submit_id;
            // 零保留给尚未安排提交的状态，序号不能溢出回零。
            assert(journal.submit_id != 0); // check overflow
            // Make subsequent journal writes wait for our data write
            // 登记尚未完成的载荷写，后续日志即使先返回也不能越过它通知上游。
            journal.flushing_ops.emplace(journal.submit_id, (pending_journaling_t){
                // 设备完成后先清除此标志，再按提交顺序释放连续完成的请求。
                .pending = 1,
                // 负槽号表示独立载荷写，不负责减少任何扇区缓冲的 flush_count。
                .sector = -1,
                // 保存请求指针，按序完成时扣减这笔写的 pending_ops。
                .op = op,
            });
            // 按值捕获本次序号，异步返回时全局提交序号可能已继续增长。
            data2->callback = [this, flush_id = journal.submit_id](ring_data_t *data) { handle_journal_write(data, flush_id); };
            // 确认载荷不覆盖日志头且整段不超出日志设备区域。
            assert(journal.next_free > 0);
            assert(journal.next_free+op->len <= dsk.journal_len);
            // 加上日志区设备基址，将用户数据写到条目记录的相对位置。
            io_uring_prep_writev(sqe2, dsk.journal_fd, &data2->iov, 1, journal.offset + journal.next_free);
            // 除可能已有的扇区写外，本请求还须等待这次载荷写按序完成。
            PRIV(op)->pending_ops++;
        }
        else
        {
            // Zero-length overwrite. Allowed to bump object version in EC placement groups without actually writing data
        }
        // 小写的 location 指向日志载荷，读路径据写类型区别于大写的数据块位置。
        dirty_it->second.location = journal.next_free;
        // 条目和必要的设备写均已准备，完成记账之前该版本仍不可供读。
        dirty_it->second.state = (dirty_it->second.state & ~BS_ST_WORKFLOW_MASK) | BS_ST_SUBMITTED;
        // 按实际载荷长度推进空闲位置，零长度覆盖不消耗额外数据空间。
        next_next_free = journal.next_free + op->len;
        // 恰好写到环尾时，下次分配从日志头之后开始。
        if (next_next_free >= journal.len)
            next_next_free = dsk.journal_block_size;
        // double check that next_free doesn't cross used_start from the left
        // 回绕后的新游标同样不能越过 used_start 覆盖尚未回收的日志。
        assert(journal.next_free >= journal.used_start && next_next_free >= journal.next_free || next_next_free < journal.used_start);
        // 发布载荷末端作为下一次日志分配的起点。
        journal.next_free = next_next_free;
        // 普通小写在同步前也占用不稳定版本预算，稳定写无需另留这份预算。
        if (!(dirty_it->second.state & BS_ST_INSTANT))
        {
            unstable_unsynced++;
        }
        // 若没有扇区写也没有载荷写，不能等待一个不会到来的设备回调。
        if (!PRIV(op)->pending_ops)
        {
            // 直接进入完成记账阶段，延迟提交的条目仍可能只在开放扇区中。
            PRIV(op)->op_state = 4;
            return continue_write(op);
        }
        else
        {
            // 仍有日志 I/O 时停在状态 3，最后一项按序完成后推进至 4。
            PRIV(op)->op_state = 3;
        }
    }
    // 返回 1 保留请求，外层循环统一提交已准备的 I/O 并等待唤醒。
    return 1;
}

// 按写请求的恢复阶段补大写日志、更新版本可见性，并在必要的限速等待后应答。
int blockstore_impl_t::continue_write(blockstore_op_t *op)
{
    // 私有阶段跟踪请求执行进度，与脏表中供读写共同判断的版本状态分开。
    int op_state = PRIV(op)->op_state;
    // 状态 2 表示立即提交的大写已完成数据写，下一步记录数据块映射。
    if (op_state == 2)
        goto resume_2;
    // 状态 4 表示本次所需 I/O 已完成或无需提交，可以更新脏版本状态。
    else if (op_state == 4)
        goto resume_4;
    // 状态 6 只剩最终应答，不能再次执行版本记账或启动限速。
    else if (op_state == 6)
        goto resume_6;
    else
    {
        // In progress
        // 等待设备或定时器的阶段保持在队列中，由相应回调推进。
        return 1;
    }
resume_2:
    // Only for the immediate_commit mode: prepare and submit big_write journal entry
    {
        // 数据写已返回，重新定位脏项以取得本次重定向写实际占用的新块。
        auto dirty_it = dirty_db.find((obj_ver_id){
            .oid = op->oid,
            .version = op->version,
        });
        // 数据写和日志写之间必须保留该版本的块映射。
        assert(dirty_it != dirty_db.end());
        // 依据实际覆盖范围确定大写条目所需的位图和校验字节数。
        uint64_t dyn_size = dsk.dirty_dyn_size(op->offset, op->len);
        // 异步数据写期间其他请求可能已消耗日志空间，必须按最新游标重新试算。
        blockstore_journal_check_t space_check(this);
        // 检查一条大写映射及后续稳定操作的空间，不再把数据载荷写入日志。
        if (!space_check.check_available(op, 1, sizeof(journal_entry_big_write) + dyn_size,
            (unstable_writes.size()+unstable_unsynced+((dirty_it->second.state & BS_ST_INSTANT) ? 0 : 1))*journal.block_size))
        {
            // 日志无法继续腾出空间时，回滚此前已经分配的数据块和请求计数。
            if (space_check.give_up)
            {
                // 按数据区字节位置检查该块是否还被在途读取持有。
                auto uo_it = used_clean_objects.find(dirty_it->second.location);
                // 有读引用时只标记待释放，避免立即复用仍被读取的块。
                if (uo_it != used_clean_objects.end())
                    uo_it->second.was_freed = true;
                else
                    // 没有读引用时将字节位置换回块号，直接归还分配器。
                    data_alloc->set(dirty_it->second.location / dsk.data_block_size, false);
                // 普通大写在首阶段增加了不稳定版本预算，失败时须配对撤销。
                if (!(dirty_it->second.state & BS_ST_INSTANT))
                {
                    unstable_unsynced--;
                    // 校验失败补偿没有重复扣除同一笔预算。
                    assert(unstable_unsynced >= 0);
                    // 预留量减少后，唤醒正在等待日志空间的其他请求。
                    wakeup_wait_journal();
                }
                // 仅非全部立即提交模式会在首阶段增加待记日志的大写计数。
                if (immediate_commit != IMMEDIATE_ALL)
                    unsynced_big_write_count--;
                // 取消路径不会经过正常应答阶段，须在这里归还写深度名额。
                write_iodepth--;
                // 新数据没有可回放的映射，以可重试错误结束这次写及其后继。
                cancel_all_writes(op, dirty_it, -EAGAIN);
                return 2;
            }
            // 仍能等待日志资源时保留新数据块，重入状态 2 时只重试日志阶段。
            return 0;
        }
        // 大写数据已经写完，本阶段只需为日志扇区写预留一个提交槽。
        BS_SUBMIT_CHECK_SQES(1);
        // 按普通写或稳定写生成对应的大写日志头，回放据此决定是否尝试直接稳定。
        journal_entry_big_write *je = (journal_entry_big_write*)prefill_single_journal_entry(
            journal, op->opcode == BS_OP_WRITE_STABLE ? JE_BIG_WRITE_INSTANT : JE_BIG_WRITE,
            sizeof(journal_entry_big_write) + dyn_size
        );
        // 将实际选中的日志扇区偏移记入脏项，供刷回和引用清理使用。
        auto jsec = dirty_it->second.journal_sector = journal.sector_info[journal.cur_sector].offset;
        // 按日志是否跨过环尾，验证映射条目确实位于当前已分配区间。
        if (!(journal.next_free >= journal.used_start
            ? (jsec >= journal.used_start && jsec < journal.next_free)
            : (jsec >= journal.used_start || jsec < journal.next_free)))
        {
            printf(
                "BUG: journal offset %08jx is used by %jx:%jx v%ju (%ju refs) BUT used_start=%jx next_free=%jx\n",
                dirty_it->second.journal_sector, dirty_it->first.oid.inode, dirty_it->first.oid.stripe, dirty_it->first.version,
                journal.used_sectors[journal.sector_info[journal.cur_sector].offset],
                journal.used_start, journal.next_free
            );
            // 映射若位于有效日志之外，继续确认可能留下无法回放的数据块。
            abort();
        }
        // 在版本被清理前保留映射所在扇区，禁止裁剪越过它。
        journal.used_sectors[journal.sector_info[journal.cur_sector].offset]++;
#ifdef BLOCKSTORE_DEBUG
        printf(
            "journal offset %08jx is used by %jx:%jx v%ju (%ju refs)\n",
            journal.sector_info[journal.cur_sector].offset, op->oid.inode, op->oid.stripe, op->version,
            journal.used_sectors[journal.sector_info[journal.cur_sector].offset]
        );
#endif
        // 日志中的对象和版本标识这次新建的数据块映射。
        je->oid = op->oid;
        je->version = op->version;
        // 保存用户实际写入的字节范围，排除向量写时附加的对齐补零。
        je->offset = op->offset;
        je->len = op->len;
        // 记录数据区相对块首位置，恢复时据此重建映射，无需从日志复制整块。
        je->location = dirty_it->second.location;
        // 将该版本的位图和分块校验值写在条目尾部，跳过内存引用计数。
        memcpy((void*)(je+1), (alloc_dyn_data
            ? (uint8_t*)dirty_it->second.dyn_data+sizeof(int) : (uint8_t*)&dirty_it->second.dyn_data), dyn_size);
        // 完成映射及动态信息后计算条目校验，并将其接入日志校验链。
        je->crc32 = je_crc32((journal_entry*)je);
        journal.crc32_last = je->crc32;
        // 安排或加入当前扇区写，先等映射日志按序完成再发布新版本。
        prepare_journal_sector_write(journal.cur_sector, op);
        // 状态 3 等待日志回调，pending_ops 归零后才会恢复到状态 4。
        PRIV(op)->op_state = 3;
        return 1;
    }
resume_4:
    // Switch object state
    {
        // 按最终版本键重新取得脏项，在统一完成阶段登记大写、小写或删除。
        auto dirty_it = dirty_db.find((obj_ver_id){
            .oid = op->oid,
            .version = op->version,
        });
        // 完成回调只推进请求阶段，负责版本可见性的脏项此时必须仍在。
        assert(dirty_it != dirty_db.end());
#ifdef BLOCKSTORE_DEBUG
        printf("Ack write %jx:%jx v%ju = state 0x%x\n", op->oid.inode, op->oid.stripe, op->version, dirty_it->second.state);
#endif
        // 按实际脏项类型区分数据块写与日志写，部分写新对象也属于大写。
        bool is_big = (dirty_it->second.state & BS_ST_TYPE_MASK) == BS_ST_BIG_WRITE;
        // 大写仅在 all 模式立即同步，小写和删除在 small 或 all 模式立即同步。
        bool imm = is_big ? (immediate_commit == IMMEDIATE_ALL) : (immediate_commit != IMMEDIATE_NONE);
        // 删除与带 INSTANT 位的稳定写都可在同步后尝试直接稳定。
        bool is_instant = IS_INSTANT(dirty_it->second.state);
        // 立即提交的版本不经过后续 ack_sync，在这里登记同步后的版本上界。
        if (imm)
        {
            // 按对象合并待稳定版本，较晚返回的低版本不能覆盖已记录的高版本。
            auto & unstab = unstable_writes[op->oid];
            unstab = unstab < op->version ? op->version : unstab;
            // 普通写已从尚未同步阶段转入按对象跟踪的待稳定阶段。
            if (!is_instant)
            {
                // 退还提交时占用的未同步计数，避免同一版本被重复预留空间。
                unstable_unsynced--;
                assert(unstable_unsynced >= 0);
                // 通知日志等待者按变化后的预留量重新试算。
                wakeup_wait_journal();
            }
        }
        // 保留类型与稳定标志，切到 SYNCED 或 WRITTEN 后目标版本才可被读路径选中。
        dirty_it->second.state = (dirty_it->second.state & ~BS_ST_WORKFLOW_MASK)
            | (imm ? BS_ST_SYNCED : BS_ST_WRITTEN);
        // 只有已同步的删除或稳定写才在这里尝试推进稳定状态。
        if (imm && is_instant)
        {
            // Deletions and 'instant' operations are treated as immediately stable
            // mark_stable 会检查同对象前驱，仍有未同步前项时会推迟稳定刷回。
            mark_stable(dirty_it->first);
        }
        // 延迟提交只确认本次写已完成，后续同步还需接管该对象版本。
        if (!imm)
        {
            // 按是否还需补写数据块映射，把版本交给不同的同步数组。
            if (is_big)
            {
                // Remember big write as unsynced
                // 大写此时已有数据块，continue_sync 将在数据同步阶段之后补写映射日志。
                unsynced_big_writes.push_back((obj_ver_id){
                    .oid = op->oid,
                    .version = op->version,
                });
            }
            else
            {
                // Remember small write as unsynced
                // 小写和删除已生成日志条目，后续同步负责写出剩余脏扇区并确认。
                unsynced_small_writes.push_back((obj_ver_id){
                    .oid = op->oid,
                    .version = op->version,
                });
            }
        }
        // 接管旧写的删除已完成自身记账，后续同步可以重新观察到应覆盖的版本。
        if (PRIV(op)->forgot_unsynced)
        {
            // We're in the unsynced lists ourselves now, so a sync may proceed again
            // 清除本请求的接管标志并解除一次全局同步阻挡。
            PRIV(op)->forgot_unsynced = false;
            unsynced_forgotten--;
        }
        // 立即提交的大写不会经过 ack_sync，需要自行解除依赖它的后续版本。
        if (imm && (dirty_it->second.state & BS_ST_TYPE_MASK) == BS_ST_BIG_WRITE)
        {
            // Unblock small writes and the next big write (erase_dirty() makes big writes over a
            // deletion wait too). The ones after the next big write wait for that one
            // 从本次大写的下一个版本开始，不改动刚完成的基底。
            dirty_it++;
            // 在同对象范围内依次检查，最多放行到下一次大写为止。
            while (dirty_it != dirty_db.end() && dirty_it->first.oid == op->oid)
            {
                // 只解除等待大写的版本，仍在等待删除刷回的请求保持原状态。
                if ((dirty_it->second.state & BS_ST_WORKFLOW_MASK) == BS_ST_WAIT_BIG)
                {
                    // 切回可出队阶段，具体日志或数据写由提交循环另行安排。
                    dirty_it->second.state = (dirty_it->second.state & ~BS_ST_WORKFLOW_MASK) | BS_ST_IN_FLIGHT;
                }
                // 下一次大写之后的增量依赖新的基底，不能由本次完成一并放行。
                if (IS_BIG_WRITE(dirty_it->second.state))
                {
                    break;
                }
                dirty_it++;
            }
        }
        // Apply throttling to not fill the journal too fast for the SSD+HDD case
        // 启用限速时对非大写计算应答延迟，此时版本状态和同步队列已经更新。
        if (!is_big && throttle_small_writes)
        {
            // Apply throttling
            timespec tv_end;
            // 取当前实时时钟，与请求保存的起始时间使用相同时钟来源。
            clock_gettime(CLOCK_REALTIME, &tv_end);
            // 将秒差和纳秒差折算为微秒，已耗费的时间无需再次等待。
            uint64_t exec_us =
                (tv_end.tv_sec - PRIV(op)->tv_begin.tv_sec)*1000000 +
                (tv_end.tv_nsec - PRIV(op)->tv_begin.tv_nsec)/1000;
            // Compare with target execution time
            // 100% free -> target time = 0
            // 0% free -> target time = iodepth/parallelism * (iops + size/bw) / write per second
            // 以最早仍被引用的日志位置估算可回收后的空间，而非只看已写回的日志头。
            uint64_t used_start = journal.get_trim_pos();
            // 按写游标与回收位置的相对顺序计算空闲字节，跨环尾时扣除日志首块。
            uint64_t journal_free_space = journal.next_free < used_start
                ? (used_start - journal.next_free)
                : (journal.len - journal.next_free + used_start - journal.block_size);
            // 将目标 IOPS 的单次成本和按 MiB/s 折算的传输时间相加，超出目标并发时按比例放大。
            uint64_t ref_us =
                (write_iodepth <= throttle_target_parallelism ? 100 : 100*write_iodepth/throttle_target_parallelism)
                * (1000000/throttle_target_iops + op->len*1000000/throttle_target_mbs/1024/1024)
                / 100;
            // 按日志空闲比例减小目标耗时，剩余空间越少，保留的延迟越长。
            ref_us -= ref_us * journal_free_space / journal.len;
            // 只有目标耗时超过已用时间与阈值之和时才创建定时器。
            if (ref_us > exec_us + throttle_threshold_us)
            {
                // Pause reply
                // 先写入等待阶段，以兼容定时器注册时就触发回调的情况。
                PRIV(op)->op_state = 5;
                // Remember that the timer can in theory be called right here
                // 按目标与实际耗时的微秒差设置一次性定时器，等待期间保留请求。
                tfd->set_timer_us(ref_us-exec_us, false, [this, op](int timer_id)
                {
                    // 从 5 推进至 6，下一次调度直接完成应答，不重复记账。
                    PRIV(op)->op_state++;
                    // 唤醒提交循环消费已到期的请求，定时器本身不调用上游回调。
                    ringloop->wakeup();
                });
                // 延迟应答期间请求仍在队列中，也继续占用写深度。
                return 1;
            }
        }
    }
resume_6:
    // Acknowledge write
    // 返回用户请求的字节数，补零和日志头不计入结果，删除成功返回零。
    op->retval = op->len;
    // 在外部回调可能再次入队之前，先归还本次写占用的深度名额。
    write_iodepth--;
    // 销毁私有状态并把请求交回调用者，此后不能再访问请求内容。
    FINISH_OP(op);
    // 告知提交循环从队列移除已应答的请求。
    return 2;
}

// 汇总数据写及同步类 I/O 的完成结果，最后一项完成时推进所属操作的状态机。
void blockstore_impl_t::handle_write_event(ring_data_t *data, blockstore_op_t *op)
{
    // 记录本轮收到设备完成事件，供主循环判断队列是否停滞。
    live = true;
    // 数据写必须返回完整向量长度，复用此回调的同步操作则预期返回零。
    if (data->res != data->iov.iov_len)
    {
        // FIXME: our state becomes corrupted after a write error. maybe do something better than just die
        // 设备报错或短写时无法按正常路径确认已修改的状态，直接终止进程。
        disk_error_abort("data write", data->res, data->iov.iov_len);
    }
    // 每个成功完成的 I/O 只扣除一次，其他在途项仍持有本阶段。
    PRIV(op)->pending_ops--;
    // 计数下溢意味着回调次数与本阶段登记的 I/O 数不一致。
    assert(PRIV(op)->pending_ops >= 0);
    // 只有最后一项完成才能释放扇区等待并通知状态机继续。
    if (PRIV(op)->pending_ops == 0)
    {
        // 检查本请求关联的扇区是否已经可以封口并推进刷回边界。
        release_journal_sectors(op);
        // 将等待阶段推进到对应恢复点，具体业务结果留给下一轮调度处理。
        PRIV(op)->op_state++;
        // 唤醒事件循环重新扫描队列，设备完成本身尚未向调用者应答。
        ringloop->wakeup();
    }
}

// 将日志已写边界推进到指定缓冲槽对应扇区之后，允许刷回器重新检查候选版本。
void blockstore_impl_t::mark_not_dirty(int journal_sector)
{
    // 入参是从零开始的缓冲槽下标，候选边界则是日志区内的下一扇区字节偏移。
    uint64_t new_ds = journal.sector_info[journal_sector].offset + journal.block_size;
    // 越过日志末尾时回到首个可用扇区，跳过存放日志头的首块。
    if (new_ds >= journal.len)
    {
        new_ds = journal.block_size;
    }
    // 以 used_start 为环形顺序起点，把回绕位置展开后比较，避免较旧完成事件倒退边界。
    if ((journal.dirty_start + (journal.dirty_start >= journal.used_start ? 0 : journal.len)) <
        (new_ds + (new_ds >= journal.used_start ? 0 : journal.len)))
    {
        // 这里只更新写出边界，真正可复用的起点仍由日志裁剪流程推进。
        journal.dirty_start = new_ds;
        // 唤醒因日志尚未写出而暂停的刷回任务。
        flusher->wakeup_on_journal_written();
    }
}

// 请求本阶段完成后逐槽检查关联扇区，封闭已写完且没有新修改的扇区。
void blockstore_impl_t::release_journal_sectors(blockstore_op_t *op)
{
    // Release flushed journal sectors
    // 两个端点都用槽号加一编码，零表示本阶段没有登记扇区写。
    if (PRIV(op)->min_flushed_journal_sector > 0 &&
        PRIV(op)->max_flushed_journal_sector > 0)
    {
        // 从本请求最先关联的缓冲槽开始，保留从一开始的编号便于回绕。
        uint64_t s = PRIV(op)->min_flushed_journal_sector;
        // 按缓冲环顺序检查首尾均包含的整个范围，允许终点编号小于起点。
        while (1)
        {
            // 仍有新追加内容或其他在途扇区写时，不能宣告该槽已经写完。
            if (!journal.sector_info[s-1].dirty && journal.sector_info[s-1].flush_count == 0)
            {
                // 若完成的是当前追加槽，先禁止后续条目继续写入这个扇区。
                if (s == (1+journal.cur_sector))
                {
                    // Forcibly move to the next sector and move dirty position
                    // FIXME: This is the target behaviour, ok, but it seems to duplicate no_same_sector_overwrites...
                    // 将扇区内游标置到末端，迫使下一条日志另选扇区。
                    journal.in_sector_pos = journal.block_size;
                }
                // We know for sure that we won't write into this sector anymore
                // 转回从零开始的槽下标，尝试推进已写边界，保留脏版本的日志引用。
                mark_not_dirty(s-1);
            }
            // 末槽已经检查完毕时停止，单槽请求也只处理一次。
            if (s == PRIV(op)->max_flushed_journal_sector)
                break;
            // 跨过最后一个缓冲槽时回到编号 1，零始终留作无记录标记。
            s = 1 + s % journal.sector_count;
        }
        // 清空本阶段登记的范围，防止后续 I/O 完成时重复检查已复用的槽。
        PRIV(op)->min_flushed_journal_sector = PRIV(op)->max_flushed_journal_sector = 0;
    }
}

// 删除出队时先协调前序版本，再追加删除条目并复用写请求的完成流程。
int blockstore_impl_t::dequeue_del(blockstore_op_t *op)
{
    // 已经准备过删除日志的请求只恢复执行，避免重入时重复追加删除记录。
    if (PRIV(op)->op_state)
    {
        return continue_write(op);
    }
    // 以入队时确定的对象和版本找到本次删除在脏表中的位置。
    auto dirty_it = dirty_db.find((obj_ver_id){
        .oid = op->oid,
        .version = op->version,
    });
    // 删除的脏项必须存在，它也是向前检查可撤销版本的右端点。
    assert(dirty_it != dirty_db.end());
    // 先消除旧大写在删除之后补日志的风险，并保留已由同步接管的版本。
    if (!forget_unstable_before_delete(op, dirty_it))
    {
        // A preceding write is still running, retry when it finishes
        // 前序写仍在执行或大写同步尚未完成时，留队等待下一轮重查。
        return 0;
    }
    // 按移除旧写后的最新预算检查日志，删除本身没有独立数据载荷。
    blockstore_journal_check_t space_check(this);
    // 为一个删除条目和现有待稳定版本保留空间，删除无需新增普通写的稳定预算。
    if (!space_check.check_available(op, 1, sizeof(journal_entry_del), (unstable_writes.size()+unstable_unsynced)*journal.block_size))
    {
        // 若刷回无法再推进，不能无限等待日志空间。
        if (space_check.give_up)
        {
            // 取消删除并解除它可能持有的同步阻挡，将可重试错误交回上游。
            cancel_all_writes(op, dirty_it, -EAGAIN);
            return 2;
        }
        // 资源仍可能释放时保留删除请求，已接管旧写的标志跨本次等待保留。
        return 0;
    }
    // Write current journal sector only if it's dirty and full, or in the immediate_commit mode.
    // 立即提交或当前扇区容不下删除条目时预检一个扇区写槽，无需载荷写槽。
    BS_SUBMIT_CHECK_SQES(
        (immediate_commit != IMMEDIATE_NONE ||
            !journal.entry_fits(sizeof(journal_entry_del)) ? 1 : 0)
    );
    // 删除也受写深度限制，达到上限时不改动日志内容。
    if (write_iodepth >= max_write_iodepth)
    {
        return 0;
    }
    // 资源检查通过后占用一个写深度名额，最终由统一应答路径归还。
    write_iodepth++;
    // Prepare journal sector write
    // 延迟提交模式下若旧扇区仍脏且容不下删除条目，切换前先安排它写出。
    if (immediate_commit == IMMEDIATE_NONE &&
        !journal.entry_fits(sizeof(journal_entry_del)) &&
        journal.sector_info[journal.cur_sector].dirty)
    {
        // 将旧扇区写纳入本次删除的等待范围，避免先确认后面的删除。
        prepare_journal_sector_write(journal.cur_sector, op);
    }
    // Pre-fill journal entry
    // 分配固定大小的 JE_DELETE 条目，必要时换扇区并接上前一条目的校验链。
    journal_entry_del *je = (journal_entry_del*)prefill_single_journal_entry(
        journal, JE_DELETE, sizeof(struct journal_entry_del)
    );
    // 脏删除记录保存条目所在扇区的相对字节偏移，供刷回时检查写出边界。
    dirty_it->second.journal_sector = journal.sector_info[journal.cur_sector].offset;
    // 增加扇区引用，删除尚未刷回时不能让裁剪越过它。
    journal.used_sectors[journal.sector_info[journal.cur_sector].offset]++;
#ifdef BLOCKSTORE_DEBUG
    printf(
        "journal offset %08jx is used by %jx:%jx v%ju (%ju refs)\n",
        dirty_it->second.journal_sector, dirty_it->first.oid.inode, dirty_it->first.oid.stripe, dirty_it->first.version,
        journal.used_sectors[journal.sector_info[journal.cur_sector].offset]
    );
#endif
    // 回放根据对象和删除版本判断哪些旧数据映射需要清理。
    je->oid = op->oid;
    je->version = op->version;
    // 对填完的删除条目计算校验值，并留给下一条日志记录前驱关系。
    je->crc32 = je_crc32((journal_entry*)je);
    journal.crc32_last = je->crc32;
    // 将删除置于已准备提交阶段，读路径在完成记账前仍跳过它。
    dirty_it->second.state = BS_ST_DELETE | BS_ST_SUBMITTED;
    // Join a sector write which is already queued in this same batch, see dequeue_write()
    // 立即提交时写出当前扇区，延迟提交时若同批已有扇区写也必须加入等待。
    if (immediate_commit != IMMEDIATE_NONE || journal.sector_info[journal.cur_sector].submit_id)
    {
        // 安排或复用扇区 I/O，并登记本次删除需要等待的日志提交顺序。
        prepare_journal_sector_write(journal.cur_sector, op);
    }
    // 没有旧扇区写或当前扇区写需要等待时，删除可在日志仍缓存在内存时完成记账。
    if (!PRIV(op)->pending_ops)
    {
        // 直接进入状态 4，由统一完成流程登记待同步删除并解除同步阻挡。
        PRIV(op)->op_state = 4;
        return continue_write(op);
    }
    else
    {
        // 有待完成扇区写时停在状态 3，按序释放最后一项后再进入状态 4。
        PRIV(op)->op_state = 3;
    }
    // 删除仍在执行，提交循环保留请求直到完成阶段返回可移除状态。
    return 1;
}

} // namespace v1
