// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "impl.h"
#include "internal.h"

namespace v1 {

// Stabilize small write:
// 1) Copy data from the journal to the data device
// 2) Increase version on the metadata device and sync it
// 3) Advance clean_db entry's version, clear previous journal entries
//
// This makes 1 4K small write+sync look like:
// 512b+4K (journal) + sync + 512b (journal) + sync + 4K (data) [+ sync?] + 512b (metadata) + sync.
// WA = 2.375. It's not the best, SSD FTL-like redirect-write could probably be lower
// even with defragmentation. But it's fixed and it's still better than in Ceph. :)
// except for HDD-only clusters, because each write results in 3 seeks.

// Stabilize big write:
// 1) Copy metadata from the journal to the metadata device
// 2) Move dirty_db entry to clean_db and clear previous journal entries
//
// This makes 1 128K big write+sync look like:
// 128K (data) + sync + 512b (journal) + sync + 512b (journal) + sync + 512b (metadata) + sync.
// WA = 1.012. Very good :)

// Stabilize delete:
// 1) Remove metadata entry and sync it
// 2) Remove dirty_db entry and clear previous journal entries
// We have 2 problems here:
// - In the cluster environment, we must store the "tombstones" of deleted objects until
//   all replicas (not just quorum) agrees about their deletion. That is, "stabilize" is
//   not possible for deletes in degraded placement groups
// - With simple "fixed" metadata tables we can't just clear the metadata entry of the latest
//   object version. We must clear all previous entries, too.
// FIXME Fix both problems - probably, by switching from "fixed" metadata tables to "dynamic"

// AND We must do it in batches, for the sake of reduced fsync call count
// AND We must know what we stabilize. Basic workflow is like:
// 1) primary OSD receives sync request
// 2) it submits syncs to blockstore and peers
// 3) after everyone acks sync it acks sync to the client
// 4) after a while it takes his synced object list and sends stabilize requests
//    to peers and to its own blockstore, thus freeing the old version

// 拆分稳定化或回滚请求时，用临时数组分别保存本轮可执行和需要延期的版本。
struct ver_vector_t
{
    // 空指针表示尚未分配筛选数组，可执行部分暂时沿用原请求缓冲区。
    obj_ver_id *items = NULL;
    // alloc 是容量，size 是已有条目数，两者都按对象版本计数。
    uint64_t alloc = 0, size = 0;
};

// 首次需要筛选时，把当前条目之前全部可执行的版本复制到独立数组。
static void init_versions(ver_vector_t & vec, obj_ver_id *start, obj_ver_id *end, uint64_t len)
{
    // 后续再遇到跳过或延期的版本时，继续使用已经筛好的数组。
    if (!vec.items)
    {
        // 按原请求总条目数预留容量，足以容纳后面所有可执行版本。
        vec.alloc = len;
        // 将版本个数换算成字节数，为拆分后的请求单独持有这份列表。
        vec.items = (obj_ver_id*)malloc_or_die(sizeof(obj_ver_id) * vec.alloc);
        // 复制从起始位置到当前条目之前的前缀，不包含触发筛选的条目。
        for (auto sv = start; sv < end; sv++)
        {
            // 保持原有顺序，并把下一个空位移到刚复制的版本之后。
            vec.items[vec.size++] = *sv;
        }
    }
}

// 将一个对象版本追加到本轮可执行列表或延期列表。
static void append_version(ver_vector_t & vec, obj_ver_id ov)
{
    // 首次追加或已有容量用尽时，先为新版本腾出位置。
    if (vec.size >= vec.alloc)
    {
        // 延期列表从四个条目起步，之后按两倍容量增长。
        vec.alloc = !vec.alloc ? 4 : vec.alloc*2;
        // 扩容后保存新的数组地址，已有版本仍按原顺序保留。
        vec.items = (obj_ver_id*)realloc_or_die(vec.items, sizeof(obj_ver_id) * vec.alloc);
    }
    // 复制对象和版本号，延期请求无需借用原数组中的单个元素。
    vec.items[vec.size++] = ov;
}

// Move the unsynced versions of <ov.oid> which the operation has to sync first from <check>
// into <to>. Stabilization needs the versions up to <ov.version> synced, and a rollback needs
// the versions above it - those are the ones it discards, and a rollback can only be journaled
// after they reach the journal themselves
// 从全局未同步列表取出本次操作依赖的版本，同时就地保留其余条目。
static bool check_unsynced(std::vector<obj_ver_id> & check, obj_ver_id ov, std::vector<obj_ver_id> & to, int *count, bool above)
{
    // 单独记录是否见过精确目标，回滚选取的范围并不包含目标本身。
    bool found = false;
    // j 扫描原列表，k 指向保留条目下一个可写的位置。
    int j = 0, k = 0;
    // 每轮消费一个原条目，直到所有对象的待同步版本都已检查。
    while (j < check.size())
    {
        // 精确命中要求对象标识与版本号同时相同。
        if (check[j] == ov)
            found = true;
        // 回滚只取目标以上待丢弃的版本，稳定化取目标及其所有较早版本。
        if (check[j].oid == ov.oid && (above ? check[j].version > ov.version : check[j].version <= ov.version))
        {
            // 将命中的版本交给本请求，跳过它在全局列表中的原位置。
            to.push_back(check[j++]);
            // 只有大写列表传入预留计数指针，小写无需调整。
            if (count)
                // 本次选择性同步已经接管这一条大写的日志空间需求。
                (*count)--;
        }
        else
            // 其余版本按原顺序向前压紧，供别的同步继续选取。
            check[k++] = check[j++];
    }
    // 截去已移交条目留下的尾部副本。
    check.resize(k);
    // 返回精确目标是否出现，实际选出的范围由输出向量体现。
    return found;
}

// 为已选出的版本启动独立同步，当场结束时通过输出参数交回结果。
blockstore_op_t* blockstore_impl_t::selective_sync(blockstore_op_t *op, int *retval)
{
    // Create a sync operation, insert into the end of the queue
    // And move ourselves into the end too!
    // Rather hacky but that's what we need...
    // 子请求需要独立保存跨事件循环的同步阶段和版本列表。
    blockstore_op_t *sync_op = new blockstore_op_t;
    // 后续排队时沿用普通 SYNC 的状态机。
    sync_op->opcode = BS_OP_SYNC;
    // 同步范围由私有向量提供，不借用稳定化请求的版本数组。
    sync_op->buf = NULL;
    // 保存首次推进中可能同步触发的完成结果。
    int sync_retval = 0;
    // 此临时回调引用栈变量，若操作未完成必须在本函数返回前替换。
    sync_op->callback = [&sync_retval](blockstore_op_t *sync_op)
    {
        // 在删除子请求前取出成功或空间不足的错误码。
        sync_retval = sync_op->retval;
        // 当场完成的同步不会进入提交队列，由临时回调释放。
        delete sync_op;
    };
    // 构造私有向量并清零阶段、等待原因和在途计数。
    init_op(sync_op);
    // The selected versions were already removed from unsynced_*_writes by
    // check_unsynced(). Give them to sync_op directly so that the remaining
    // unsynced versions stay in the global lists. Handing them over via the
    // global lists and restoring them with unconditional swaps loses them if
    // continue_sync() immediately restores them and returns -EAGAIN.
    // 把已从全局扣除的大写直接交给子请求，避免再次接管其他对象。
    PRIV(sync_op)->sync_big_writes.swap(PRIV(op)->sync_big_writes);
    // 同步移交选中的小写和删除，未选版本继续留在全局列表。
    PRIV(sync_op)->sync_small_writes.swap(PRIV(op)->sync_small_writes);
    // 先推进一次，既可能排入设备操作，也可能立即完成并删除子请求。
    int sync_res = continue_sync(sync_op);
    // 返回零或一都表示子请求尚需后续调度，仍由这里持有。
    if (sync_res != 2)
    {
        // Put SYNC into the queue if it's not finished yet
        // 换掉引用本地结果的回调，等待拆分器接入统一完成计数。
        sync_op->callback = [](blockstore_op_t *sync_op)
        {
            // 若沿用此回调，完成时由子请求自行释放。
            delete sync_op;
        };
        // 保留首次推进后的状态入队，事件循环将从等待点继续。
        submit_queue.push_back(sync_op);
        // 返回仍存活的子请求，供调用方替换完成回调。
        return sync_op;
    }
    // Sync is immediately completed
    // 子请求已被临时回调删除，只能读取此前保存的结果。
    *retval = sync_retval;
    // 空指针表示没有异步同步分支需要加入完成计数。
    return NULL;
}

// Returns: 2 = stop processing and dequeue, 0 = stop processing and do not dequeue, 1 = proceed with op itself
// 按调用方给出的版本判定规则拆分稳定化或回滚，并汇合各路完成通知。
int blockstore_impl_t::split_stab_op(blockstore_op_t *op, std::function<int(obj_ver_id v)> decider)
{
    // 首次遇到需要同步的版本时才开始收集选择性同步列表。
    bool add_sync = false;
    // good_vers 保存本轮可执行项，bad_vers 保存需要重新判定的延期项。
    ver_vector_t good_vers, bad_vers;
    // 直接遍历调用者提供的对象版本数组。
    obj_ver_id* v;
    // todo 单独统计可执行项，全部可执行时无需分配筛选数组。
    int i, todo = 0;
    // 此处 len 是对象版本个数，每轮判定一个目标及其依赖。
    for (i = 0, v = (obj_ver_id*)op->buf; i < op->len; i++, v++)
    {
        // 稳定化检查目标及前驱，回滚检查目标以上将被丢弃的版本。
        int action = decider(*v);
        // 任一目标不合法就终止整次分类，先撤销此前对全局列表的移交。
        if (action < 0)
        {
            // Rollback changes
            // 逐个归还本轮已经选走、尚未交给同步子请求的大写。
            for (auto & ov: PRIV(op)->sync_big_writes)
            {
                // 让后续普通或选择性同步仍能找到这一大写版本。
                unsynced_big_writes.push_back(ov);
                // 补回选取该版本时扣除的大写预留计数。
                unsynced_big_write_count++;
            }
            // 小写和删除同样需要归还，但没有独立的大写预留计数。
            for (auto & ov: PRIV(op)->sync_small_writes)
            {
                // 将尚未完成同步的日志版本重新登记到全局列表。
                unsynced_small_writes.push_back(ov);
            }
            // 尚未创建子请求，两个临时数组仍由当前分类过程负责释放。
            free(good_vers.items);
            good_vers.items = NULL;
            free(bad_vers.items);
            bad_vers.items = NULL;
            // Error
            // 原样传递判定器给出的对象缺失或回滚冲突等错误。
            op->retval = action;
            // 版本和临时内存已处理完毕，可以通知原请求调用者。
            FINISH_OP(op);
            // 本次请求以错误结束，不再提交任何稳定化或回滚记录。
            return 2;
        }
        // 目标已经满足要求，只从本轮待写日志的列表中剔除它。
        else if (action == STAB_SPLIT_DONE)
        {
            // Already done
            // 首次剔除时保留之前可执行的前缀，当前目标无需延期。
            init_versions(good_vers, (obj_ver_id*)op->buf, v, op->len);
        }
        // 依赖的写仍在进行，暂时不能为这个目标生成最终记录。
        else if (action == STAB_SPLIT_WAIT)
        {
            // Already in progress, we just have to wait until it finishes
            // 把已就绪的前缀与当前等待项分开，允许前缀先执行。
            init_versions(good_vers, (obj_ver_id*)op->buf, v, op->len);
            // 保存原目标，待写完成后重新检查它的完整版本链。
            append_version(bad_vers, *v);
        }
        // 依赖版本已经写完但尚未同步，需要先取得其日志同步结果。
        else if (action == STAB_SPLIT_SYNC)
        {
            // Needs a SYNC, we have to send a SYNC if not already in progress
            //
            // If the object is not present in unsynced_(big|small)_writes then
            // it's currently being synced. If it's present then we can initiate
            // its sync ourselves.
            // 从可执行列表中排除这个仍需同步的目标。
            init_versions(good_vers, (obj_ver_id*)op->buf, v, op->len);
            // 延期的是原稳定化或回滚目标，可能依赖多个待同步版本。
            append_version(bad_vers, *v);
            // 本轮首次收集时清空暂存区，后续目标继续往同一批追加。
            if (!add_sync)
            {
                // 初始化本轮将交给同步子请求的两类版本集合。
                PRIV(op)->sync_big_writes.clear();
                PRIV(op)->sync_small_writes.clear();
                // 标记已开始收集，稍后还要确认是否实际选到任何版本。
                add_sync = true;
            }
            // 回滚选择严格高于目标的版本，稳定化选择不高于目标的版本。
            bool above = op->opcode == BS_OP_ROLLBACK;
            // 取出同对象范围内的小写和删除，无需传入大写计数。
            check_unsynced(unsynced_small_writes, *v, PRIV(op)->sync_small_writes, NULL, above);
            // 取出相同范围内的大写，并同步扣除这些条目的全局预留计数。
            check_unsynced(unsynced_big_writes, *v, PRIV(op)->sync_big_writes, &unsynced_big_write_count, above);
        }
        else /* if (action == STAB_SPLIT_TODO) */
        {
            // 已经进入筛选模式时，后续就绪项必须显式加入可执行数组。
            if (good_vers.items)
            {
                // If we're selecting versions then append it
                // Main idea is that 99% of the time all versions passed to BS_OP_STABLE are synced
                // And we don't want to select/allocate anything in that optimistic case
                // 只复制本轮确实需要写稳定化或回滚记录的目标。
                append_version(good_vers, *v);
            }
            // 无论是否分配了数组，都要记下原请求是否还有本轮工作。
            todo++;
        }
    }
    // In a pessimistic scenario, an operation may be split into 3:
    // - Stabilize synced entries
    // - Sync unsynced entries
    // - Continue for unsynced entries after sync
    // 若依赖已被其他同步接管，两个列表都为空，此时不能误发一次全局同步。
    add_sync = add_sync && (PRIV(op)->sync_big_writes.size() || PRIV(op)->sync_small_writes.size());
    // 没有可执行项也没有延期项，说明所有目标都已满足要求。
    if (!todo && !bad_vers.size)
    {
        // Already stable
        // 释放为过滤已完成目标而建立的临时数组。
        free(good_vers.items);
        free(bad_vers.items);
        // 重复提交已完成的目标也按成功应答。
        op->retval = 0;
        // 无需生成新的日志记录，直接调用原完成回调。
        FINISH_OP(op);
        // 所有目标均已结束，移除原队列项。
        return 2;
    }
    // 为后面可能拆出的多个完成分支初始化原请求结果。
    op->retval = 0;
    // 当前没有可执行目标，也没有能由本请求发起的同步，只能等待已有工作。
    if (!todo && !add_sync)
    {
        // Only wait for inflight writes or current in-progress syncs.
        // The operation is retried from scratch, so the version vectors go with it
        // 下一轮将从原缓冲区重新分类，本轮两份临时列表不再需要。
        free(good_vers.items);
        free(bad_vers.items);
        // 保留原请求和原回调，等待依赖变化后重试。
        return 0;
    }
    // 分别跟踪可能异步完成的同步子请求和延期业务子请求。
    blockstore_op_t *sync_op = NULL, *split_stab_op = NULL;
    // 只有实际移交到私有列表的版本才需要新建选择性同步。
    if (add_sync)
    {
        // Initiate a selective sync for PRIV(op)->sync_(big|small)_writes
        // 接收首次推进就结束的同步结果，异步结果稍后通过汇合回调取得。
        int sync_retval = 0;
        // 先发起依赖同步，让后面入队的延期目标能够观察到同步进度。
        sync_op = selective_sync(op, &sync_retval);
        // 没有存活的同步请求且结果非零，说明同步已当场失败。
        if (!sync_op && sync_retval)
        {
            // The immediate sync couldn't do its job (-EAGAIN), and its versions
            // are already back in unsynced_(big|small)_writes. Retry the whole
            // operation later instead of losing them and waiting forever.
            // 同步路径已归还版本，此处只需释放尚未交给其他分支的筛选数组。
            free(good_vers.items);
            free(bad_vers.items);
            // 将同步失败传给原请求，避免留下无人推进的延期目标。
            op->retval = sync_retval;
            // 立即通知上层本次操作需要重新发起。
            FINISH_OP(op);
            // 原请求已完成，当前可执行部分也不再继续提交。
            return 2;
        }
    }
    // 尚有等待写入或同步的目标时，为它们建立可独立重试的队列项。
    if (bad_vers.size)
    {
        // Split part of the request into a separate operation
        // 延期部分需要自己的私有状态，不能复用正在推进的原请求。
        split_stab_op = new blockstore_op_t;
        // 保留稳定化或回滚语义，下一次出队仍使用对应判定器。
        split_stab_op->opcode = op->opcode;
        // 子请求借用延期数组，统一完成时才释放其存储。
        split_stab_op->buf = (uint8_t*)bad_vers.items;
        // 子请求只遍历延期目标，长度以对象版本条目计。
        split_stab_op->len = bad_vers.size;
        // 从零状态开始重新判断版本关系，避免继承原请求的提交阶段。
        init_op(split_stab_op);
        // 排到队尾，给依赖的写和同步留下继续推进的机会。
        submit_queue.push_back(split_stab_op);
    }
    // 有子请求或替换过版本数组时，需要统一管理资源和最终回调。
    if (sync_op || split_stab_op || good_vers.items)
    {
        // 保存调用者传入的缓冲区地址，汇合结束时交还原指针。
        uint8_t *orig_buf = op->buf;
        // 已筛选出独立数组时，原请求只负责其中当前可执行的目标。
        if (good_vers.items)
        {
            // 后续日志编码直接读取筛选后的对象版本数组。
            op->buf = (uint8_t*)good_vers.items;
            // 收窄本轮遍历长度，防止把延期项或已完成项再写入日志。
            op->len = good_vers.size;
        }
        // Make a wrapped callback
        // 多个异步回调共享一个剩余计数，存储必须跨越当前函数调用。
        int *split_op_counter = (int*)malloc_or_die(sizeof(int));
        // 只计算仍存活的同步、延期请求以及确有本轮工作的原请求。
        *split_op_counter = (sync_op ? 1 : 0) + (split_stab_op ? 1 : 0) + (todo ? 1 : 0);
        // 捕获原回调、原缓冲区和两份临时数组，由最后完成的一路统一收尾。
        auto cb = [op, good_items = good_vers.items,
            bad_items = bad_vers.items, split_op_counter,
            orig_buf, real_cb = op->callback](blockstore_op_t *split_op)
        {
            // 当前分支有错误时，把错误码写回共享的原请求结果。
            if (split_op->retval != 0)
                op->retval = split_op->retval;
            // 每个实际结束的分支只交回一次完成名额。
            (*split_op_counter)--;
            // 计数变负意味着某个分支重复完成或初始计数漏项。
            assert((*split_op_counter) >= 0);
            // 只有额外分配的子请求由包装回调删除，原请求仍要交还调用者。
            if (op != split_op)
                delete split_op;
            // 所有分支结束后，才可释放仍被其他分支借用的数组。
            if (!*split_op_counter)
            {
                // 同时回收本轮可执行数组和延期数组。
                free(good_items);
                free(bad_items);
                // 最后一个回调已经取得收尾权，共享计数不再被访问。
                free(split_op_counter);
                // 恢复调用者原来的缓冲区指针，避免把已释放的筛选数组交回去。
                op->buf = orig_buf;
                // 只向上游通知一次，调用者此后可以释放原请求。
                real_cb(op);
            }
        };
        // 仍在运行的选择性同步也必须参与最终完成计数。
        if (sync_op)
        {
            // 替换临时释放回调，使同步结果能够传回原请求。
            sync_op->callback = cb;
        }
        // 延期部分即使再次拆分，最终也只向本层交回一次完成通知。
        if (split_stab_op)
        {
            // 将延期请求最终结果接入同一个汇合点。
            split_stab_op->callback = cb;
        }
        // 原请求的可执行部分完成时也通过包装回调参与计数。
        op->callback = cb;
    }
    // 全部工作都已转交子请求时，原队列项没有自己的日志阶段。
    if (!todo)
    {
        // All work is postponed
        // 原回调已由子请求捕获，清空此处避免原请求再贡献一次完成通知。
        op->callback = NULL;
        // 只移除队列项，上游仍须等子请求全部结束。
        return 2;
    }
    // 让调用方继续为本轮就绪目标准备稳定化或回滚日志。
    return 1;
}

// 判定各目标版本能否稳定，并为已同步且仍需确认的部分写入稳定记录。
int blockstore_impl_t::dequeue_stable(blockstore_op_t *op)
{
    // 非零状态表示已经进入日志提交阶段，重入时不能再次拆分或编码。
    if (PRIV(op)->op_state)
    {
        // 从日志写或日志同步的完成点继续推进。
        return continue_stable(op);
    }
    // 逐个检查目标及同对象前驱，让已就绪的对象先行稳定化。
    int r = split_stab_op(op, [this](obj_ver_id ov)
    {
        // 先按对象和精确版本号查找仍由日志维护的脏记录。
        auto dirty_it = dirty_db.find(ov);
        // 脏表中找不到目标时，它可能已经被后台刷入干净元数据。
        if (dirty_it == dirty_db.end())
        {
            // 根据对象标识选取保存其持久元数据的分片。
            auto & clean_db = clean_db_shard(ov.oid);
            // 干净表按对象保存当前版本，无需精确匹配历史版本。
            auto clean_it = clean_db.find(ov.oid);
            // 对象不存在或干净版本仍低于目标时，无法证明目标已经稳定。
            if (clean_it == clean_db.end() || clean_it->second.version < ov.version)
            {
                // No such object version
                printf("Error: %jx:%jx v%ju not found while stabilizing\n", ov.oid.inode, ov.oid.stripe, ov.version);
                // 把版本缺失交给拆分器，撤销此前已选取的同步项。
                return -ENOENT;
            }
            else
            {
                // Already stable
                // 干净版本已经达到或超过目标，重复稳定化可以直接跳过。
                return STAB_SPLIT_DONE;
            }
        }
        // 目标仍在脏表但已标记稳定，可能只是在等待后台刷写。
        else if (IS_STABLE(dirty_it->second.state))
        {
            // Already stable
            // 无需为同一稳定版本重复追加日志。
            return STAB_SPLIT_DONE;
        }
        // 从目标向旧版本回查，确保稳定边界以内没有遗漏未完成的写。
        while (true)
        {
            // 等待前驱、正在写入或已提交未完成的版本都还不能进入同步批次。
            if (IS_IN_FLIGHT(dirty_it->second.state))
            {
                // Object write is still in progress. Wait until the write request completes
                // 延期整个目标，待依赖写完成后重新检查。
                return STAB_SPLIT_WAIT;
            }
            // 写已完成但未跨过同步阶段，必须先补齐当前对象的同步依赖。
            else if (!IS_SYNCED(dirty_it->second.state))
            {
                // Object not synced yet - sync it
                // In previous versions we returned EBUSY here and required
                // the caller (OSD) to issue a global sync first. But a global sync
                // waits for all writes in the queue including inflight writes. And
                // inflight writes may themselves be blocked by unstable writes being
                // still present in the journal and not flushed away from it.
                // So we must sync specific objects here.
                //
                // Even more, we have to process "stabilize" request in parts. That is,
                // we must stabilize all objects which are already synced. Otherwise
                // they may block objects which are NOT synced yet.
                // 让拆分器只接管目标及以前的未同步版本，其他对象仍可先稳定。
                return STAB_SPLIT_SYNC;
            }
            // 遇到已经稳定的历史边界，运行期无需继续检查更早的版本。
            else if (IS_STABLE(dirty_it->second.state))
            {
                break;
            }
            // Check previous versions too
            // 已到脏表首项，不能再向前移动迭代器。
            if (dirty_it == dirty_db.begin())
            {
                break;
            }
            // 当前版本已经同步，继续检查紧邻的较早版本。
            dirty_it--;
            // 前一条属于别的对象，当前对象的依赖检查到此结束。
            if (dirty_it->first.oid != ov.oid)
            {
                break;
            }
        }
        // 目标及其相关前驱都已满足同步要求，可以写稳定化记录。
        return STAB_SPLIT_TODO;
    });
    // 只有拆分器返回一时，原请求还持有本轮需要提交的版本。
    if (r != 1)
    {
        // 保留等待或移除队列项的决定，避免对空批次写日志。
        return r;
    }
    // Check journal space
    // 从当前日志游标预估本轮稳定记录占用的扇区和内存缓冲。
    blockstore_journal_check_t space_check(this);
    // 每个目标只追加一个定长 JE_STABLE，记录后面没有数据载荷。
    if (!space_check.check_available(op, op->len, sizeof(journal_entry_stable), 0))
    {
        // 日志没有空间且后台无法继续回收时，把重试决定交还上层。
        if (space_check.give_up)
        {
            // 当前部分尚未写入稳定记录，报告可重试的资源错误。
            op->retval = -EAGAIN;
            // 若此前拆分过请求，此处只结算当前分支。
            FINISH_OP(op);
            // 当前队列项已以错误结束。
            return 2;
        }
        // 等日志空间或扇区缓冲可用后重新检查，当前不追加任何记录。
        return 0;
    }
    // There is sufficient space. Check SQEs
    // 确认整批扇区所需的提交槽都可用，再开始改动日志缓冲。
    BS_SUBMIT_CHECK_SQES(space_check.sectors_to_write);
    // Prepare and submit journal entries
    // 统计实际登记的扇区写依赖，用来核对空间预估。
    int s = 0;
    // 拆分后这里指向本轮可执行数组，未拆分时仍指向原缓冲区。
    auto v = (obj_ver_id*)op->buf;
    // 按条目数遍历目标，每个对象版本生成一条独立稳定记录。
    for (int i = 0; i < op->len; i++, v++)
    {
        // 当前扇区容不下下一条记录且仍有脏内容时，先安排旧扇区写出。
        if (!journal.entry_fits(sizeof(journal_entry_stable)) &&
            journal.sector_info[journal.cur_sector].dirty)
        {
            // 登记本请求对该扇区写完成的依赖，再由预填函数切换扇区。
            prepare_journal_sector_write(journal.cur_sector, op);
            // 将刚结束的扇区计入本批实际写依赖。
            s++;
        }
        // 为 JE_STABLE 分配连续空间并填入公共头和上一条记录的校验值。
        journal_entry_stable *je = (journal_entry_stable*)
            prefill_single_journal_entry(journal, JE_STABLE, sizeof(journal_entry_stable));
        // 回放依靠对象标识和版本上界恢复该对象的稳定范围。
        je->oid = v->oid;
        je->version = v->version;
        // 对包含目标键的完整稳定记录计算校验值。
        je->crc32 = je_crc32((journal_entry*)je);
        // 把本条校验值接入后续日志记录的前驱校验链。
        journal.crc32_last = je->crc32;
    }
    // 最后一条记录以后不再触发换扇区，需显式登记尾扇区写。
    prepare_journal_sector_write(journal.cur_sector, op);
    // 把尾扇区加入实际写依赖总数。
    s++;
    // 编码过程跨过的扇区数应与空间检查器的预测一致。
    assert(s == space_check.sectors_to_write);
    // 状态一表示等待日志写，最后一个有序完成事件会把它推进到二。
    PRIV(op)->op_state = 1;
    // 请求继续留队，此时尚未把目标标记为稳定。
    return 1;
}

// 从稳定记录写完成或日志设备同步完成处恢复，最后更新脏表并应答。
int blockstore_impl_t::continue_stable(blockstore_op_t *op)
{
    // 状态二表示本请求依赖的日志写已按提交顺序全部完成。
    if (PRIV(op)->op_state == 2)
        goto resume_2;
    // 状态四表示日志设备同步已完成，可以直接更新内存中的稳定边界。
    else if (PRIV(op)->op_state == 4)
        goto resume_4;
    else
        // 状态一或三仍有设备操作在途，等待回调推进状态。
        return 1;
resume_2:
    // 启用日志同步时还需等待 DATASYNC，禁用时直接落到稳定标记阶段。
    if (!disable_journal_fsync)
    {
        // 取不到提交槽时停在状态二，重试无需再次写稳定记录。
        BS_SUBMIT_GET_SQE(sqe, data);
        // 对保存 JE_STABLE 的日志文件准备数据同步请求。
        io_uring_prep_fsync(sqe, dsk.journal_fd, IORING_FSYNC_DATASYNC);
        // 同步操作不返回数据字节，通用完成回调据此检查零返回值。
        data->iov = { 0 };
        // 回调检查设备结果，成功后将状态从三推进到四并唤醒事件循环。
        data->callback = [this, op](ring_data_t *data) { handle_write_event(data, op); };
        // 日志写已结束，本次同步无需再次释放先前的扇区范围。
        PRIV(op)->min_flushed_journal_sector = PRIV(op)->max_flushed_journal_sector = 0;
        // 仅等待这一次日志同步完成。
        PRIV(op)->pending_ops = 1;
        // 记录同步在途，避免重新出队时重复提交。
        PRIV(op)->op_state = 3;
        // 保留请求，待设备结果返回后再修改稳定状态。
        return 1;
    }
resume_4:
    // Mark dirty_db entries as stable, acknowledge op completion
    // 使用本路请求的版本数组，逐项应用已经写入日志的稳定边界。
    obj_ver_id* v;
    int i;
    // 每轮按数组中的对象和版本上界推进对应历史记录。
    for (i = 0, v = (obj_ver_id*)op->buf; i < op->len; i++, v++)
    {
        // Mark all dirty_db entries up to op->version as stable
#ifdef BLOCKSTORE_DEBUG
        printf("Stabilize %jx:%jx v%ju\n", v->oid.inode, v->oid.stripe, v->version);
#endif
        // 运行期采用默认清理策略，标记稳定并交给后台刷写器。
        mark_stable(*v);
    }
    // Acknowledge op
    // 本路稳定化已经处理完，无需等待后台把所有数据迁出日志。
    op->retval = 0;
    // 调用原回调或拆分汇合回调，后者可能仍在等待其他分支。
    FINISH_OP(op);
    // 当前稳定化队列项已结束，可以移除。
    return 2;
}

// 推进对象的稳定版本边界、更新空间记账，并在日志回放时清除被覆盖的旧脏记录。
void blockstore_impl_t::mark_stable(obj_ver_id v, bool forget_dirty)
{
    // 按对象版本精确定位上界，后续倒序遍历只针对同一对象。
    auto dirty_it = dirty_db.find(v);
    // 目标仍在脏表时才需要更新版本和刷写队列，表外目标仍会检查未稳定索引。
    if (dirty_it != dirty_db.end())
    {
        // 即时写和删除可能乱序完成，先确认没有更早的未同步版本。
        if (IS_INSTANT(dirty_it->second.state))
        {
            // 'Instant' (non-EC) operations may complete and try to become stable out of order. Prevent it.
            // 使用独立迭代器检查前驱，保留目标位置供随后向后扩展。
            auto back_it = dirty_it;
            // 从目标逐步回查到脏表起点或当前对象的第一条记录。
            while (back_it != dirty_db.begin())
            {
                // 先退到上一个版本，当前目标由调用路径负责同步。
                back_it--;
                // 已越过对象边界，更早的记录与本次稳定化无关。
                if (back_it->first.oid != v.oid)
                {
                    break;
                }
                // 任一前驱尚未同步都可能使即时版本越过日志中的缺口。
                if (!IS_SYNCED(back_it->second.state))
                {
                    // There are preceding unsynced versions, can't flush <v>
                    // 暂不记账或排入刷写队列，待较早版本同步后再尝试。
                    return;
                }
            }
            // 前驱已齐备，再向高版本扩展到同对象连续已同步的末端。
            while (true)
            {
                // 逐项探查目标之后可能已经先完成同步的记录。
                dirty_it++;
                // 到达表尾、换对象或遇到未同步版本时，稳定边界不能继续前移。
                if (dirty_it == dirty_db.end() || dirty_it->first.oid != v.oid ||
                    !IS_SYNCED(dirty_it->second.state))
                {
                    // 退回最后一条符合条件的记录，从这里开始倒序标记。
                    dirty_it--;
                    break;
                }
                // 扩展只要求后继已同步，随后刷写和索引清理都采用新的版本上界。
                v.version = dirty_it->first.version;
            }
        }
        // 以表尾表示尚未找到覆盖旧历史的大写或删除边界。
        auto erase_end = dirty_db.end();
        // 从稳定上界向旧版本遍历，逐条补齐状态转换和空间记账。
        while (1)
        {
            // 保存转换前的稳定状态，运行期据此判断能否提前停止。
            bool was_stable = IS_STABLE(dirty_it->second.state);
            // 仅对恰处于已同步阶段的版本执行一次稳定化记账。
            if ((dirty_it->second.state & BS_ST_WORKFLOW_MASK) == BS_ST_SYNCED)
            {
                // 替换工作流位，保留大写、小写、删除和即时标志。
                dirty_it->second.state = (dirty_it->second.state & ~BS_ST_WORKFLOW_MASK) | BS_ST_STABLE;
                // Allocations and deletions are counted when they're stabilized
                // FIXME: Count-on-stabilize logic is actually really strange, reconsider it
                // 大写可能新建对象，也可能只是替换旧数据块，需先判断此前是否存在。
                if (IS_BIG_WRITE(dirty_it->second.state))
                {
                    // 负一表示尚无前态证据，零和一分别表示此前不存在或存在。
                    int exists = -1;
                    // 脏表首项没有前驱，其他位置先检查紧邻的历史版本。
                    if (dirty_it != dirty_db.begin())
                    {
                        // 复制迭代器查看前态，保留当前大写供后面记账。
                        auto prev_it = dirty_it;
                        prev_it--;
                        // 只有同对象的直接前驱才能说明本次写入以前的存在状态。
                        if (prev_it->first.oid == v.oid)
                        {
                            // 前一版本是删除时本次相当于重建，否则属于覆盖已有对象。
                            exists = IS_DELETE(prev_it->second.state) ? 0 : 1;
                        }
                    }
                    // 没有同对象的脏前驱时，回到干净元数据判断旧对象是否存在。
                    if (exists == -1)
                    {
                        // 选取该对象所属的干净表分片。
                        auto & clean_db = clean_db_shard(v.oid);
                        // 查找此前已刷入元数据设备的对象记录。
                        auto clean_it = clean_db.find(v.oid);
                        // 干净表中已有记录就按覆盖计算，避免重复增加对象用量。
                        exists = clean_it != clean_db.end() ? 1 : 0;
                    }
                    // 只有从不存在变为存在才新增一个逻辑数据块的用量。
                    if (!exists)
                    {
                        // 默认按完整 inode 标识归集该对象的字节用量。
                        uint64_t space_id = dirty_it->first.oid.inode;
                        // 从 inode 高位提取池号，判断该池是否关闭逐 inode 统计。
                        if (no_inode_stats.find(dirty_it->first.oid.inode >> (64-POOL_ID_BITS)) != no_inode_stats.end())
                            // 清掉池内编号，仅保留池号作为汇总键。
                            space_id = space_id & ~(((uint64_t)1 << (64-POOL_ID_BITS)) - 1);
                        // 空间统计按完整数据块的字节数增加，与本次写入长度无关。
                        inode_space_stats[space_id] += dsk.data_block_size;
                        // 全局已用量按块计数，新建对象增加一块。
                        used_blocks++;
                    }
                    // 新建和覆盖都需要后台处理其稳定大写，分别计入待刷写数量。
                    big_to_flush++;
                }
                // 删除首次稳定时撤销对象占用的一个逻辑数据块。
                else if (IS_DELETE(dirty_it->second.state))
                {
                    // 采用与大写新增用量相同的 inode 统计键。
                    uint64_t space_id = dirty_it->first.oid.inode;
                    // 若所在池关闭逐 inode 统计，删除也必须从池级总量扣减。
                    if (no_inode_stats.find(dirty_it->first.oid.inode >> (64-POOL_ID_BITS)) != no_inode_stats.end())
                        // 屏蔽池内编号，定位该池共用的空间统计项。
                        space_id = space_id & ~(((uint64_t)1 << (64-POOL_ID_BITS)) - 1);
                    // 取得当前统计键对应的已用字节数。
                    auto & sp = inode_space_stats[space_id];
                    // 扣除一块以后仍有剩余用量时，保留该统计项。
                    if (sp > dsk.data_block_size)
                        // 按数据块字节数扣减，和对象建立时的增加量一致。
                        sp -= dsk.data_block_size;
                    else
                        // 剩余用量不足或恰好一块时直接移除键，避免无符号下溢。
                        inode_space_stats.erase(space_id);
                    // 全局已用逻辑块数随稳定删除减少一块。
                    used_blocks--;
                    // 删除还需后台清理持久元数据，计入待刷写数量。
                    big_to_flush++;
                }
            }
            // 若遍历到仍在等待或写入中的版本，说明稳定化前置条件被破坏。
            else if (IS_IN_FLIGHT(dirty_it->second.state))
            {
                // mark_stable should never be called for in-flight or submitted writes
                printf(
                    "BUG: Attempt to mark_stable object %jx:%jx v%ju state of which is %x\n",
                    dirty_it->first.oid.inode, dirty_it->first.oid.stripe, dirty_it->first.version,
                    dirty_it->second.state
                );
                // 此处无法安全跳过在途版本，直接终止进程。
                exit(1);
            }
            // 回放时只记录从新到旧遇到的首个大写或删除，作为旧记录清理的排他上界。
            if (forget_dirty && (IS_BIG_WRITE(dirty_it->second.state) ||
                IS_DELETE(dirty_it->second.state)) && erase_end == dirty_db.end())
            {
                // Big write overrides all previous dirty entries
                // 保留这条覆盖记录本身，它以前的同对象脏版本才可被淘汰。
                erase_end = dirty_it;
            }
            // Stopping at an already stable entry is only correct when we aren't erasing anything:
            // everything below a big write or a deletion is dead and has to be erased even if it
            // was stabilized earlier. Entries are stabilized one by one during the journal replay,
            // so a small write in between used to hide an older big write from this walk forever,
            // leaving its data block claimed by an entry which isn't current any more.
            // <forget_dirty> is only set by the journal replay, so the walk stays short at runtime
            // 运行期遇到原本已稳定的记录即可停止，回放清理模式则继续走到历史起点。
            if (!forget_dirty && was_stable || dirty_it == dirty_db.begin())
            {
                break;
            }
            // 继续检查前一版本，回放时还要找到待清理区间的起点。
            dirty_it--;
            // 跨到其他对象后停止，不能把相邻对象的记录纳入清理范围。
            if (dirty_it->first.oid != v.oid)
            {
                // 回到当前对象最早的脏记录，作为半开清理区间的起点。
                dirty_it++;
                break;
            }
        }
        // 按对象合并待刷写的最高版本，实际迁移数据和裁剪日志由后台完成。
        flusher->enqueue_flush(v);
        // 回放发现覆盖边界后，才需要立即清理已失效的旧脏记录。
        if (erase_end != dirty_db.end())
        {
            // Erase only after marking previous entries stable to not skip used_blocks++
            // 清除旧大写前先查当前干净元数据，保护仍被它引用的块。
            auto & clean_db = clean_db_shard(v.oid);
            // 按对象查找仍有效的干净数据位置。
            auto clean_it = clean_db.find(v.oid);
            // 没有干净记录时用最大无符号值表示没有需要额外保留的位置。
            uint64_t clean_loc = clean_it != clean_db.end()
                ? clean_it->second.location : UINT64_MAX;
            // 清理起点至覆盖边界之前的记录，释放失效数据块并解除日志扇区引用。
            erase_dirty(dirty_it, erase_end, clean_loc);
        }
    }
    // 即使精确脏记录已被移除，仍要检查该对象登记的未稳定版本。
    auto unstab_it = unstable_writes.find(v.oid);
    // 只有本次稳定上界覆盖登记版本时才可删除索引，保留更新的未稳定写。
    if (unstab_it != unstable_writes.end() &&
        unstab_it->second <= v.version)
    {
        // 解除该对象在未稳定集合中的登记，减少后续日志空间预留需求。
        unstable_writes.erase(unstab_it);
        // 推进日志等待计数并唤醒事件循环，让受阻请求重新检查空间。
        wakeup_wait_journal();
    }
}

} // namespace v1
