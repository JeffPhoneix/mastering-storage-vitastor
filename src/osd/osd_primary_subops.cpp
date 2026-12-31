// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "osd_primary.h"

// 通过内部主同步请求提交积累的写入，并按需再同步清理旧副本产生的删除。
void osd_t::autosync()
{
    // 全部立即提交时无需自动同步，已有自动同步在途时也不重复创建。
    if (immediate_commit != IMMEDIATE_ALL && !autosync_op)
    {
        // 旧副本清理可能要求连续两轮同步，普通定时同步没有这笔轮次预算。
        if (autosync_copies_to_delete > 0)
        {
            // 启动时就扣掉本轮，回调即使收到错误也不会自动补回。
            autosync_copies_to_delete--;
        }
        // 保存唯一在途的自动同步请求，直到完成回调解除占用。
        autosync_op = new osd_op_t();
        // 把本机发起的同步交给接收请求的执行路径。
        autosync_op->op_type = OSD_OP_IN;
        // 内部请求没有网络客户端，完成时直接通知下面的回调。
        autosync_op->client_id = SELF_CLIENT;
        // 构造主同步请求，让同步状态机统一取得脏 OSD 和未稳定版本的快照。
        autosync_op->req = (osd_any_op_t){
            .sync = {
                .header = {
                    .magic = SECONDARY_OSD_OP_MAGIC,
                    .id = 1,
                    .opcode = OSD_OP_SYNC,
                },
            },
        };
        // 主同步收尾后由此回调回收请求，并检查是否还要覆盖后续删除。
        autosync_op->callback = [this](osd_op_t *op)
        {
            // 同步失败只在这里告警，脏集合的恢复由主同步状态机负责。
            if (op->reply.hdr.retval < 0)
            {
                printf("Warning: automatic sync resulted in an error: %jd (%s)\n", -op->reply.hdr.retval, strerror(-op->reply.hdr.retval));
            }
            // finish_op 已释放请求私有状态，内部调用方接手销毁请求本身。
            delete autosync_op;
            // 先解除在途标记，后面的递归调用才能启动下一轮。
            autosync_op = NULL;
            // 首轮同步后执行的旧副本删除可能仍需一次同步。
            if (autosync_copies_to_delete > 0)
            {
                // Trigger the second "copies_to_delete" autosync
                // 重走自动同步入口，重新检查提交模式和在途请求。
                autosync();
            }
        };
        // 交给正常请求分派器，已有主同步执行时由同步队列串行安排。
        exec_op(autosync_op);
    }
}

// 结束一笔 OSD 请求，释放其执行状态后向内部调用方或网络客户端交付结果。
void osd_t::finish_op(osd_op_t *cur_op, int retval)
{
    // 与 exec_op 接收请求时的计数配对，发送回复不再占用执行中的名额。
    inflight_ops--;
    // 仅对主读、主写和删除按 inode 汇总次数、耗时和请求字节数。
    if (cur_op->req.hdr.opcode == OSD_OP_READ ||
        cur_op->req.hdr.opcode == OSD_OP_WRITE ||
        cur_op->req.hdr.opcode == OSD_OP_DELETE)
    {
        // Track inode statistics
        // 上游可能已经截取执行结束时间，保留该时间以免重复计入后续收尾耗时。
        if (!cur_op->tv_end.tv_sec)
        {
            // 尚无结束时间时，以进入收尾阶段的当前时刻为准。
            clock_gettime(CLOCK_REALTIME, &cur_op->tv_end);
        }
        // 将秒差和纳秒差统一折算为微秒，供 inode 延迟累计使用。
        uint64_t usec = (
            (cur_op->tv_end.tv_sec - cur_op->tv_begin.tv_sec)*1000000 +
            (cur_op->tv_end.tv_nsec - cur_op->tv_begin.tv_nsec)/1000
        );
        // 将协议操作码转换到 inode 统计中各自的读、写、删除槽位。
        int inode_st_op = cur_op->req.hdr.opcode == OSD_OP_DELETE
            ? INODE_STATS_DELETE
            : (cur_op->req.hdr.opcode == OSD_OP_READ ? INODE_STATS_READ : INODE_STATS_WRITE);
        // 次数和执行耗时按完成的请求累计，失败请求也经过这里。
        inode_stats[cur_op->req.rw.inode].op_count[inode_st_op]++;
        inode_stats[cur_op->req.rw.inode].op_sum[inode_st_op] += usec;
        // 删除覆盖整个逻辑对象，不能用删除报文的数据长度估算工作量。
        if (cur_op->req.hdr.opcode == OSD_OP_DELETE)
        {
            // 早期拒绝的请求可能还没有可用于计算对象大小的私有状态。
            if (cur_op->op_data)
            {
                // 每个数据角色贡献一个块，无 PG 时按单块计，不重复统计校验块和副本。
                inode_stats[cur_op->req.rw.inode].op_bytes[inode_st_op] += (cur_op->op_data->pg
                    ? cur_op->op_data->pg->pg_data_size : 1) * bs_block_size;
            }
        }
        else
            // 读写按客户端请求的字节数累计，避免把内部补读和副本流量算进去。
            inode_stats[cur_op->req.rw.inode].op_bytes[inode_st_op] += cur_op->req.rw.len;
    }
    // 只有已经创建主请求上下文的路径才拥有下面这些待释放资源。
    if (cur_op->op_data)
    {
        // 单 PG 请求持有的在途引用由这里归还，跨 PG 同步另行逐个归还。
        if (cur_op->op_data->pg)
        {
            auto & pg = *cur_op->op_data->pg;
            // Before rm_inflight(): it may reset the PG and free its state_dict
            // 放下对象状态引用并清空指针，避免 PG 重置后再访问旧状态字典。
            deref_object_state(pg, &cur_op->op_data->object_state, true);
            // 减少 PG 在途数，最后一笔请求退出可能立即推进停用或重新配对。
            rm_inflight(pg);
        }
        // The machine may leave the finished subop array behind - it's the last
        // chance, the op_data blob goes away right here
        // 回收最后一批已完成的子操作，后面已没有下一轮投递来替它清理。
        free_op_subops(cur_op->op_data);
        // 释放主状态机的私有内存，回复数据仍由请求对象持有。
        free(cur_op->op_data);
        // 标明执行上下文已销毁，满足请求析构时对 op_data 的检查。
        cur_op->op_data = NULL;
    }
    // 补齐回复头并回显原请求编号与操作码，便于对端匹配在途请求。
    cur_op->reply.hdr.magic = SECONDARY_OSD_REPLY_MAGIC;
    cur_op->reply.hdr.id = cur_op->req.hdr.id;
    cur_op->reply.hdr.opcode = cur_op->req.hdr.opcode;
    // 交付上层确定的字节数、成功状态或负错误码。
    cur_op->reply.hdr.retval = retval;
    // 本机内部请求按回调交付，外部请求仍需经过网络发送队列。
    if (cur_op->client_id == SELF_CLIENT)
    {
        // Do not include internal primary writes (recovery/rebalance) into client op statistics
        // 内部恢复和再平衡写另有统计，跳过普通客户端写延迟计量。
        if (cur_op->req.hdr.opcode != OSD_OP_WRITE)
        {
            // 内部请求不经过回复发送入口，在此补记其执行耗时。
            msgr.measure_exec(cur_op);
        }
        // Copy lambda to be unaffected by `delete op`
        // 复制回调后再调用，允许回调直接删除包含原回调的请求对象。
        std::function<void(osd_op_t*)>(cur_op->callback)(cur_op);
    }
    else
    {
        // FIXME add separate magic number for primary ops
        // 由消息层接管回复发送和失效连接上的取消，返回时对端未必已收到。
        msgr.outbox_push(cur_op);
    }
}

// 根据角色位置和本轮读改写计划确定子请求总数，再向选中的 OSD 投递。
void osd_t::submit_primary_subops(int submit_type, uint64_t op_version, const osd_num_t* osd_set, osd_op_t *cur_op)
{
    // 只有写阶段需要所有非空角色参与，普通读和写前补读都按读计划选择目标。
    bool wr = submit_type == SUBMIT_WRITE;
    // 同一主请求跨轮次保留条带计划，并用这份上下文收集本轮结果。
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 上一批结果已由调用状态机消费，先释放数组再为新阶段分配。
    free_op_subops(op_data);
    // 各角色的读取范围由上游拆分请求或计算补读计划时填好。
    osd_rmw_stripe_t *stripes = op_data->stripes;
    // 无 PG 的本地读沿用单副本布局，副本池的各位置共用一份条带数据。
    bool rep = !op_data->pg || op_data->pg->scheme == POOL_SCHEME_REPLICATED;
    // Allocate subops
    // 分别记录要等待的请求数和单目标读取候选角色，负下标表示尚未选中。
    int n_subops = 0, zero_read = -1;
    // 遍历整个角色集合，包含校验角色，无 PG 时只有一个本地位置。
    for (int role = 0; role < (op_data->pg ? op_data->pg->pg_size : 1); role++)
    {
        // 先记首个非空位置，后续发现本机位置时改为优先从本机读取。
        if (osd_set[role] == this->osd_num || osd_set[role] != 0 && zero_read == -1)
            zero_read = role;
        // 空位置不计数，写覆盖所有已有位置，非副本读只计有数据或位图需求的角色。
        if (osd_set[role] != 0 && (wr || !rep && stripes[role].read_end != 0))
            n_subops++;
    }
    // 副本读只选一个目标，读改写没有补读范围时也要查一次实际版本。
    if (zero_read >= 0 && !n_subops && (submit_type == SUBMIT_RMW_READ || rep))
        // 为选中的单次读取预留一个完成名额，具体数据长度仍由条带决定。
        n_subops = 1;
    else
        // 已有角色读取计划或无需补查版本，取消额外的单目标选择。
        zero_read = -1;
    // 本轮实际版本由成功回执重新建立，不能沿用写前读到的旧版本。
    op_data->fact_ver = 0;
    // 清空上一批的成功、失败、断连计数和汇总错误。
    op_data->done = op_data->errors = op_data->drops = op_data->errcode = 0;
    // 先公布本轮应收总数，完成回调据此判断能否恢复主状态机。
    op_data->n_subops = n_subops;
    // 没有可投递目标时不会有回调，调用方必须直接走错误分支。
    if (!n_subops)
    {
        // 用一次 I/O 失败表示本轮无法执行，同时保留零在途数。
        op_data->errcode = -EIO;
        op_data->errors = 1;
        return;
    }
    // 由主请求持有连续数组，保证每个异步回调都能找到自己的子操作。
    op_data->subops = new osd_op_t[n_subops];
    // 从数组首项填入当前 inode 的任务，传下读版本上限或待写版本。
    int sent = submit_primary_subop_batch(submit_type, op_data->oid.inode, op_version, op_data->stripes, osd_set, cur_op, 0, zero_read);
    // 预估数必须等于实际投递数，否则状态机可能提前唤醒或一直等待。
    assert(sent == n_subops);
}

// 从指定数组下标追加一个 inode 的角色请求，返回本批占用的槽位数。
int osd_t::submit_primary_subop_batch(int submit_type, inode_t inode, uint64_t op_version,
    osd_rmw_stripe_t *stripes, const osd_num_t* osd_set, osd_op_t *cur_op, int subop_idx, int zero_read)
{
    // 按池布局决定是共享第零条带，还是为每个数据和校验角色单独取条带。
    bool rep = !cur_op->op_data->pg || cur_op->op_data->pg->scheme == POOL_SCHEME_REPLICATED;
    // 链式读和读改写补读都使用读缓冲，只有写阶段选用写缓冲。
    bool wr = submit_type == SUBMIT_WRITE;
    // 链式读的多个 inode 共用主请求预分配的子操作数组。
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 从前面各批已占用的位置之后开始填，避免覆盖尚在途的请求。
    int i = subop_idx;
    // 逐个角色复核投递条件，角色编号与实际数组下标可能因空位置而不同。
    for (int role = 0; role < (op_data->pg ? op_data->pg->pg_size : 1); role++)
    {
        // We always submit zero-length writes to all replicas, even if the stripe is not modified
        // 写即使没有数据也推进版本，读只选有计划的非副本角色或指定的单读角色。
        if (!(wr || !rep && stripes[role].read_end != 0 || zero_read == role))
        {
            continue;
        }
        // 由本轮传入的位置表寻址，补读旧位置与写入新位置可以不同。
        osd_num_t role_osd_num = osd_set[role];
        // 副本保存相同的第零块，纠删码对象通过角色号区分各块。
        int stripe_num = rep ? 0 : role;
        // 使用调用者给出的条带起点，链式读时它属于当前快照层。
        osd_rmw_stripe_t *si = stripes + stripe_num;
        // OSD 编号零表示该角色没有持有者，不为它创建等待项。
        if (role_osd_num != 0)
        {
            // 写入本次目标和对象角色，供单次投递构造本地或远端地址。
            si->osd_num = role_osd_num;
            si->role = stripe_num;
            // 持久存在的条带允许回调写回缺失和读写失败标记。
            submit_primary_subop(cur_op, &op_data->subops[i], si, wr, inode, op_version, true);
            // 只有实际建立的子请求占用连续数组中的下一个位置。
            i++;
        }
        else
        {
            // 清除无持有者条带的目标编号，避免留下此前选择的位置。
            si->osd_num = 0;
        }
    }
    // 只返回新增数量，链式读调用方据此累加下一层的起始下标。
    return i-subop_idx;
}

// 将一个角色的字节范围、版本和位图封装为本地块存储操作或远端副本请求。
void osd_t::submit_primary_subop(osd_op_t *cur_op, osd_op_t *subop,
    osd_rmw_stripe_t *si, bool wr, inode_t inode, uint64_t op_version, bool save_si)
{
    // 读写各自使用块内半开区间，结束偏移减起始偏移得到数据字节数。
    uint32_t subop_len = wr
        ? si->write_end - si->write_start
        : si->read_end - si->read_start;
    // 读结束位置的最大值是只取位图的约定，不能当作实际数据边界。
    if (!wr && si->read_end == UINT32_MAX)
    {
        // 保留版本和位图查询，但不要求块存储或网络传回数据正文。
        subop_len = 0;
    }
    // 重新投递时清除旧失败标记，本轮回执会重新判定该角色是否出错。
    si->read_error = false;
    // 读可单独索取位图，写只有实际修改数据时才携带位图。
    if (!wr || subop_len)
    {
        // 借用条带的位图缓冲，长度按一个块的外部位图字节数填写。
        subop->bitmap = si->bmp_buf;
        subop->bitmap_len = clean_entry_bitmap_size;
    }
    else
    {
        // 零长度写只推进版本，不附带会改变块分配信息的位图。
        subop->bitmap = 0;
        subop->bitmap_len = 0;
    }
    // 写前临时版本查询传入栈上条带，只有生命周期覆盖回调的条带才能保存。
    if (save_si)
    {
        // Using rmw_buf to pass pointer to stripes. Dirty but works
        // 暂借 rmw_buf 指向条带，完成时必须清空以免析构误释放。
        subop->rmw_buf = si;
    }
    // 本机持有的角色直接交给块存储，其他位置通过副本协议访问。
    if (si->osd_num == this->osd_num)
    {
        // 从本地入队前开始计时，使块存储排队时间计入子操作耗时。
        clock_gettime(CLOCK_REALTIME, &subop->tv_begin);
        // 本地路径借用 op_type 保存父请求地址，块存储回调据此恢复上下文。
        subop->op_type = (uint64_t)cur_op; // also dirty
        // 保留实际持有者编号，部分副本写成功时还要按 OSD 核对结果。
        subop->osd_num = this->osd_num;
        // 单独分配块存储请求，直到完成回调复制完结果才销毁。
        subop->bs_op = new blockstore_op_t((blockstore_op_t){
            // 副本写直接标记稳定，纠删码写留待整批确认后稳定化，读统一走块读取。
            .opcode = (uint64_t)(wr ? (cur_op->op_data->pg->scheme == POOL_SCHEME_REPLICATED ? BS_OP_WRITE_STABLE : BS_OP_WRITE) : BS_OP_READ),
            // 捕获对应子操作，块存储完成时把本地结果转成统一回执。
            .callback = [subop, this](blockstore_op_t *bs_subop)
            {
                // 在推进父状态机前保留实际版本、字节数和本地统计。
                handle_primary_bs_subop(subop);
            },
            { {
                // 使用本批 inode 和主对象条带基址，链式读可访问不同快照层。
                .oid = (object_id){
                    .inode = inode,
                    // 将角色号写入条带基址的低位，定位该对象的具体分块。
                    .stripe = cur_op->op_data->oid.stripe | si->role,
                },
                // 写入指定版本，读取时零选最新稳定版、最大值选最新版，其余作为上限。
                .version = op_version,
                // 偏移和长度均以分块内字节计，零长度仍可查询或推进版本。
                .offset = wr ? si->write_start : si->read_start,
                .len = subop_len,
            } },
            // 写从计划缓冲取数据，读直接填入后续重建或应答使用的缓冲。
            .buf = (uint8_t*)(wr ? si->write_buf : si->read_buf),
            // 将前面选择的外部位图缓冲一并交给块存储。
            .bitmap = (uint8_t*)subop->bitmap,
        });
#ifdef OSD_DEBUG
        printf(
            "Submit %s to local: %jx:%jx v%ju %u-%u bmp %08x\n", wr ? "write" : "read",
            inode, cur_op->op_data->oid.stripe | si->role, op_version,
            subop->bs_op->offset, subop->bs_op->len, *(uint32_t*)si->bmp_buf
        );
#endif
        // 这里只提交本地任务，校验失败也由块存储通过回调交付。
        bs->enqueue_op(subop->bs_op);
    }
    else
    {
        // 标为出站请求，消息层会分配请求编号并追踪对应回复。
        subop->op_type = OSD_OP_OUT;
        // 远端执行的是单块副本操作，避免再次进入主请求的拆分流程。
        subop->req.sec_rw = (osd_op_sec_rw_t){
            .header = {
                .magic = SECONDARY_OSD_OP_MAGIC,
                // 与本地路径保持相同的版本稳定语义，副本写免去后续稳定化。
                .opcode = (uint64_t)(wr ? (cur_op->op_data->pg->scheme == POOL_SCHEME_REPLICATED ? OSD_OP_SEC_WRITE_STABLE : OSD_OP_SEC_WRITE) : OSD_OP_SEC_READ),
            },
            // 用当前快照层 inode 和带角色号的条带地址定位远端分块。
            .oid = {
                .inode = inode,
                .stripe = cur_op->op_data->oid.stripe | si->role,
            },
            // 传递同一读版本约束或写入版本，便于各角色返回后核对。
            .version = op_version,
            // 协议偏移和数据长度沿用分块内的字节范围。
            .offset = wr ? si->write_start : si->read_start,
            .len = subop_len,
            // 位图字节数单列在属性长度中，不计入读写成功应返回的数据长度。
            .attr_len = !wr || subop_len ? clean_entry_bitmap_size : 0,
            // 内部非巡检请求带恢复标记，供对端区分恢复流量。
            .flags = cur_op->client_id == SELF_CLIENT && cur_op->req.hdr.opcode != OSD_OP_SCRUB ? OSD_OP_RECOVERY_RELATED : 0,
        };
#ifdef OSD_DEBUG
        printf(
            "Submit %s to osd %ju: %jx:%jx v%ju %u-%u bmp %08x\n", wr ? "write" : "read", si->osd_num,
            inode, cur_op->op_data->oid.stripe | si->role, op_version,
            subop->req.sec_rw.offset, subop->req.sec_rw.len, *(uint32_t*)si->bmp_buf
        );
#endif
        // 写请求提供待发送的数据段，读请求则预先指定回复数据的落点。
        if (wr)
        {
            // 零长度写保留请求头即可，无需引用写缓冲。
            if (si->write_end > si->write_start)
            {
                // 将写计划中的有效字节直接挂到发送向量，避免复制整条带。
                subop->iov.push_back(si->write_buf, si->write_end - si->write_start);
            }
        }
        else
        {
            // 只读位图或查询版本时没有需要接收的数据正文。
            if (subop_len > 0)
            {
                // 让消息层把读回的分块数据直接填进条带缓冲。
                subop->iov.push_back(si->read_buf, subop_len);
            }
        }
        // 在查连接前安装回调，使正常回复和投递失败都能找到父请求。
        subop->callback = [cur_op, this](osd_op_t *subop)
        {
            // 交给统一完成入口检查返回长度、版本和本批剩余数。
            handle_primary_subop(subop, cur_op);
        };
        // 目标缺少连接时也由回调记一次失败，此处不再重复计数。
        submit_to_osd(subop, si->osd_num);
    }
}

// 尝试通过已有同伴连接发送请求，未找到连接时以断管错误通知调用方。
bool osd_t::submit_to_osd(osd_op_t *subop, osd_num_t osd_num)
{
    // 先保存逻辑目标编号，即使没有连接也可按目标核对本次结果。
    subop->osd_num = osd_num;
    // OSD 正在析构时事件循环可能不再执行待办，不能依赖延后回调。
    if (in_destruction)
    {
        // Teardown: never open connections or queue work on a dying OSD.  The
        // immediate queue is dropped with the ringloop, so complete synchronously;
        // callers own and free the op on false
        // 清除连接身份并填入断管错误，表示本次没有交给网络层。
        subop->client_id = 0;
        subop->reply.hdr.retval = -EPIPE;
        // 立即调用回调副本，回调可能释放子操作，之后不能再解引用它。
        std::function<void(osd_op_t*)>(subop->callback)(subop);
        // 告知调用方这次没有通过连接投递。
        return false;
    }
    // 仅查当前已登记的 OSD 连接，本函数不负责建立新连接。
    auto peer_it = msgr.osd_peers.find(osd_num);
    // 命中同伴时使用该连接当前的客户端编号进行路由。
    if (peer_it != msgr.osd_peers.end())
    {
        // 保存连接编号，后续异常回执可据此停止对应连接。
        subop->client_id = peer_it->second->client_id;
        // 消息层负责登记在途请求、尝试发送，连接已失效时也可能直接取消。
        msgr.outbox_push(subop);
    }
    else
    {
        // Fail it immediately
        // 无连接可用时用零编号避免错误处理再次尝试断开同伴。
        subop->client_id = 0;
        // 合成与连接中断相同的失败结果，让父状态机按统一规则收尾。
        subop->reply.hdr.retval = -EPIPE;
        // 延到事件循环执行回调，给调用者留出完成整批投递和设置等待状态的机会。
        ringloop->set_immediate([subop]() { std::function<void(osd_op_t*)>(subop->callback)(subop); });
        // 返回失败时回调仍待执行，子操作必须保留到回调取用。
        return false;
    }
    // 这里只表示找到了发送路径，操作结果仍由回复或取消回调确定。
    return true;
}

// 按块存储操作码直接索引副本协议操作码，使本地完成和远端回复共用统计与判定规则。
static uint64_t bs_op_to_osd_op[] = {
    // 块存储操作码从一开始，保留第零项使数组下标与操作码一致。
    0,
    OSD_OP_SEC_READ,            // BS_OP_READ = 1
    OSD_OP_SEC_WRITE,           // BS_OP_WRITE = 2
    OSD_OP_SEC_WRITE_STABLE,    // BS_OP_WRITE_STABLE = 3
    OSD_OP_SEC_SYNC,            // BS_OP_SYNC = 4
    OSD_OP_SEC_STABILIZE,       // BS_OP_STABLE = 5
    OSD_OP_SEC_DELETE,          // BS_OP_DELETE = 6
    OSD_OP_SEC_LIST,            // BS_OP_LIST = 7
    OSD_OP_SEC_ROLLBACK,        // BS_OP_ROLLBACK = 8
    OSD_OP_SEC_TOMBSTONE,       // BS_OP_TOMBSTONE = 9
};

// 将已完成的本地块存储操作转换为副本回执，释放底层请求后再通知主状态机。
void osd_t::handle_primary_bs_subop(osd_op_t *subop)
{
    // 本地投递时把父请求地址存进了 op_type，此时取回所属状态机。
    osd_op_t *cur_op = (osd_op_t*)subop->op_type;
    // 底层请求仍持有完成结果，销毁前要复制统一回收路径需要的字段。
    blockstore_op_t *bs_op = subop->bs_op;
    // 本机发起且非巡检的操作沿用恢复统计和恢复限速规则。
    bool recovery_related = cur_op->client_id == SELF_CLIENT && cur_op->req.hdr.opcode != OSD_OP_SCRUB;
    // 在可选的恢复延迟之前计量块存储耗时，避免将主动等待算作设备执行时间。
    add_bs_subop_stats(subop, recovery_related);
    // 转换成本地操作对应的副本协议码，后续按同一套预期返回值检查。
    subop->req.hdr.opcode = bs_op_to_osd_op[bs_op->opcode];
    // 保留块存储实际返回的字节数、零状态或负错误码。
    subop->reply.hdr.retval = bs_op->retval;
    // 只有读写类回执需要按请求长度判断成功并参与跨角色版本检查。
    if (bs_op->opcode == BS_OP_READ || bs_op->opcode == BS_OP_WRITE || bs_op->opcode == BS_OP_WRITE_STABLE)
    {
        // 补齐分块标识和块存储完成时的版本，供上层核对具体副本。
        subop->req.sec_rw.oid = bs_op->oid;
        subop->req.sec_rw.version = bs_op->version;
        // 记录预期数据字节数，以便识别短读或短写。
        subop->req.sec_rw.len = bs_op->len;
        // 将底层实际读写版本放入与远端回复相同的字段。
        subop->reply.sec_rw.version = bs_op->version;
    }
    // 已复制所有后续需要的结果，立即释放本地块存储请求。
    delete bs_op;
    // 清除已释放的底层指针，子操作数组析构时会检查该字段。
    subop->bs_op = NULL;
    // 标为本地完成，统一错误路径不会对本地块存储执行网络断连。
    subop->client_id = SELF_CLIENT;
    // 仅在恢复相关操作配置了非零等待时间时延后父请求的推进。
    if (recovery_related && recovery_target_sleep_us)
    {
        // 注册一次性微秒定时器，等待期间父请求和子操作仍需保留。
        tfd->set_timer_us(recovery_target_sleep_us, false, [=](int timer_id)
        {
            // 定时器到期才把这份已经完成的本地结果计入本批。
            handle_primary_subop(subop, cur_op);
        });
    }
    else
    {
        // 无需限速时直接汇合，最后一份结果可能在此恢复并结束父请求。
        handle_primary_subop(subop, cur_op);
    }
}

// 将绕过网络的本地块存储操作计入同类副本请求统计。
void osd_t::add_bs_subop_stats(osd_op_t *subop, bool recovery_related)
{
    // Include local blockstore ops in statistics
    // 使用协议操作码选择统计槽位，保持本地与远端分类一致。
    uint64_t opcode = bs_op_to_osd_op[subop->bs_op->opcode];
    // 单独记录本地操作结束时间，避免覆盖主请求自身的计时。
    timespec tv_end;
    clock_gettime(CLOCK_REALTIME, &tv_end);
    // 只对读写统计数据字节，稳定化等操作的 len 可能表示版本项数。
    uint64_t len = (opcode == OSD_OP_SEC_READ || opcode == OSD_OP_SEC_WRITE || opcode == OSD_OP_SEC_WRITE_STABLE)
        ? subop->bs_op->len : 0;
    // 从提交到回调的时间间隔进入所有副本操作的公共统计。
    msgr.inc_op_stats(msgr.stats, opcode, subop->tv_begin, tv_end, len);
    // 恢复相关流量还需要单独汇总，便于区分后台恢复与其他请求。
    if (recovery_related)
    {
        // It is OSD_OP_RECOVERY_RELATED
        // 用同一段耗时和字节数更新恢复统计，避免重复取时产生偏差。
        msgr.inc_op_stats(msgr.recovery_stats, opcode, subop->tv_begin, tv_end, len);
    }
}

// 汇合本地和远端子操作，核对长度与版本，收齐本轮结果后恢复对应的主请求。
void osd_t::handle_primary_subop(osd_op_t *subop, osd_op_t *cur_op)
{
    // 析构期间取消回调仍可能到达，此时其他子操作和 PG 状态已不能按正常流程访问。
    if (in_destruction)
    {
        // The OSD is being destroyed (a crash or shutdown cancelled this subop).
        // Leave the whole op graph alone: some subops are still in flight in the
        // blockstore, the primary state machine must not run on internals that are
        // already half-gone, and all of this memory is going away with the OSD
        // 跳过计数和状态机唤醒，避免在销毁过程中重新发起请求。
        return;
    }
    // 用子操作类型解释返回值，父请求类型只在整批结束后决定下一跳。
    uint64_t opcode = subop->req.hdr.opcode;
    // 用局部返回值做缺失和版本归一化，保留子操作原始返回值供后续逐副本检查。
    int retval = subop->reply.hdr.retval;
    // 为不同副本协议计算成功时应返回的数值。
    int expected;
    // 普通读写和稳定写都必须完整返回请求的数据字节数。
    if (opcode == OSD_OP_SEC_READ || opcode == OSD_OP_SEC_WRITE || opcode == OSD_OP_SEC_WRITE_STABLE)
        expected = subop->req.sec_rw.len;
    // 批量位图查询的请求和回复每一项占用的字节数不同。
    else if (opcode == OSD_OP_SEC_READ_BMP)
        // 先按对象版本记录大小求项数，每项回复包含八字节版本和一份位图。
        expected = subop->req.sec_read_bmp.len / sizeof(obj_ver_id) * (8 + clean_entry_bitmap_size);
    else
        // 同步、稳定化、回滚以及删除类操作成功时返回零。
        expected = 0;
    // 同一批子操作共享版本、错误优先级和完成计数。
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 读到墓碑说明删除有版本记录，按已知的空内容处理。
    if (retval == -ENODATA && opcode == OSD_OP_SEC_READ)
    {
        // A recorded absence (tombstone): the store record proves it, so zeros
        // are the truth and never an error. The reply keeps the recorded
        // version, so a recreation is written above the recorded deletion
        // 将已记录的缺失按完整读取计入成功，同时保留墓碑回复中的版本。
        retval = expected;
        // 仅在投递时保留了条带指针的情况下回填数据和缺失标记。
        if (subop->rmw_buf)
        {
            // 纯版本或位图查询没有数据区，跳过清零。
            if (expected > 0)
                // 按本次请求的字节数补零，让读改写使用删除后的空内容。
                memset(((osd_rmw_stripe_t*)subop->rmw_buf)->read_buf, 0, expected);
            // 仍记录分块不存在，供后续重建或巡检区分实际读到的数据。
            ((osd_rmw_stripe_t*)subop->rmw_buf)->not_exists = true;
        }
    }
    // 普通缺失没有墓碑版本证明，是否可接受由当前读取阶段决定。
    if (retval == -ENOENT && opcode == OSD_OP_SEC_READ)
    {
        // 1) ENOENT is not an error for clean object reads from 1 replica
        // 2) ENOENT is not an error for clean EC object reads if all replicas return ENOENT
        //    (i.e. ENOENT is not an error, but fact_ver mismatch is)
        // 3) ENOENT is not an error for scrub reads
        // 4) In all other cases ENOENT is an error!
        // 上层明确允许缺失时才把未找到的对象作为空对象读取。
        if (op_data->flags & OP_DATA_ENOENT_OK)
        {
            // 按请求长度记为成功，使空对象也能完成本轮读取。
            retval = expected;
            // 有实际数据需求且保留了条带地址时才可写入零数据。
            if (expected > 0 && subop->rmw_buf)
                memset(((osd_rmw_stripe_t*)subop->rmw_buf)->read_buf, 0, expected);
            // 无记录的缺失以版本零参与后面的版本比较。
            subop->reply.sec_rw.version = 0;
        }
        else
            // 预期存在的分块消失时转为 I/O 错误，交给上层检查竞争删除或损坏。
            retval = -EIO;
        // 无论本次缺失是否被接受，都给可追踪的条带保留缺失事实。
        if (subop->rmw_buf)
            ((osd_rmw_stripe_t*)subop->rmw_buf)->not_exists = true;
    }
    // 读只标记 I/O 或校验错误，普通分块写则将任何长度不符的结果记作失败。
    if (opcode == OSD_OP_SEC_READ && (retval == -EIO || retval == -EDOM) ||
        opcode == OSD_OP_SEC_WRITE && retval != expected)
    {
        // We'll retry reads from other replica(s) on EIO/EDOM and mark object as corrupted
        // And we'll mark write as failed
        // 临时版本查询没有可回写的条带，不能在回调中访问原栈变量。
        if (subop->rmw_buf)
            // 读重试据此识别故障位置，纠删码部分写回滚据此排除写失败的角色。
            ((osd_rmw_stripe_t*)subop->rmw_buf)->read_error = true;
    }
    // 只有按长度判定成功的读写结果才有资格更新本批实际版本。
    if (retval == expected && (opcode == OSD_OP_SEC_READ || opcode == OSD_OP_SEC_WRITE || opcode == OSD_OP_SEC_WRITE_STABLE))
    {
        // 读取对端或本地块存储实际返回的版本，不能拿请求的版本上限代替。
        uint64_t version = subop->reply.sec_rw.version;
#ifdef OSD_DEBUG
        if (subop->client_id == SELF_CLIENT)
            printf("subop %s %jx:%jx from local: version = %ju\n", osd_op_names[opcode],
                subop->req.sec_rw.oid.inode, subop->req.sec_rw.oid.stripe, version);
        else if (msgr.clients.find(subop->client_id) != msgr.clients.end())
            printf("subop %s %jx:%jx from osd %ju: version = %ju\n", osd_op_names[opcode],
                subop->req.sec_rw.oid.inode, subop->req.sec_rw.oid.stripe, msgr.clients.at(subop->client_id)->osd_num, version);
        else
            printf("subop %s %jx:%jx from client %ju: version = %ju\n", osd_op_names[opcode],
                subop->req.sec_rw.oid.inode, subop->req.sec_rw.oid.stripe, subop->client_id, version);
#endif
        // 链式读可能同时访问不同 inode 的版本，调用方可关闭整批版本一致性检查。
        if (!(op_data->flags & OP_DATA_SKIP_VER_CHECK))
        {
            // 已有成功回执后才比较版本，允许缺失时只拒绝两个不同的非零版本。
            if (op_data->fact_ver != version && op_data->done > 0 &&
                (version != 0 && op_data->fact_ver != 0 || !(op_data->flags & OP_DATA_ENOENT_OK)))
            {
                fprintf(
                    stderr, "different fact_versions returned from %s %jx:%jx subops for a %s op: %ju vs %ju\n",
                    osd_op_names[opcode], subop->req.sec_rw.oid.inode, subop->req.sec_rw.oid.stripe,
                    osd_op_names[cur_op->req.hdr.opcode], version, op_data->fact_ver
                );
                // 即使数据长度正确，版本冲突也要让本次结果进入失败汇总。
                retval = -ERANGE;
            }
            else
                // 首次成功或版本差异被允许时以当前回复更新实际版本，零版本也会写入。
                op_data->fact_ver = version;
        }
    }
    // 归一化后仍与预期不符的结果，包括短读写和版本冲突，统一按失败处理。
    if (retval != expected)
    {
        int64_t peer_osd = (msgr.clients.find(subop->client_id) != msgr.clients.end()
            ? msgr.clients.at(subop->client_id)->osd_num : 0);
        if (opcode == OSD_OP_SEC_READ || opcode == OSD_OP_SEC_WRITE || opcode == OSD_OP_SEC_WRITE_STABLE)
        {
            printf("%s subop to %jx:%jx v%ju failed ", osd_op_names[opcode],
                subop->req.sec_rw.oid.inode, subop->req.sec_rw.oid.stripe, subop->req.sec_rw.version);
            if (subop->client_id && peer_osd > 0)
                printf("on osd %ju: retval = %d (expected %d)\n", peer_osd, retval, expected);
            else if (subop->client_id)
                printf("on client %ju: retval = %d (expected %d)\n", subop->client_id, retval, expected);
            else
                printf("locally: retval = %d (expected %d)\n", retval, expected);
        }
        else if (opcode == OSD_OP_SEC_DELETE || opcode == OSD_OP_SEC_TOMBSTONE)
        {
            printf(
                "%s subop to %jx:%jx v%ju failed on osd %jd: retval = %d (expected %d)\n",
                opcode == OSD_OP_SEC_TOMBSTONE ? "tombstone" : "delete",
                subop->req.sec_del.oid.inode, subop->req.sec_del.oid.stripe, subop->req.sec_del.version,
                peer_osd, retval, expected
            );
        }
        else
        {
            printf(
                "%s subop failed on osd %ju: retval = %d (expected %d)\n",
                osd_op_names[opcode], peer_osd, retval, expected
            );
        }
        // 失败路径也要解除对条带的借用，稍后销毁子操作时不能释放父请求的内存。
        subop->rmw_buf = NULL;
        // Error priority: ENOSPC > others > EIO > EDOM > EPIPE > EAGAIN
        // 实际按 ERR_PRIO 宏比较，已有错误同级时保留先到者，EIO 和 EDOM 均高于 ENOSPC。
        if (op_data->errcode == 0 || ERR_PRIO(retval) > ERR_PRIO(op_data->errcode))
        {
            // 保留当前优先级最高的结果供状态机决定重试、补偿或向上返回。
            op_data->errcode = retval;
        }
        // 只对有连接的意外错误尝试断连，校验、版本冲突和暂时不可用可在上层处理。
        // 写空间不足、读 I/O 错误和同步遇到断管也分别豁免断连。
        if (subop->client_id && retval != -EDOM && retval != -ERANGE && retval != -EAGAIN &&
            (retval != -ENOSPC || opcode != OSD_OP_SEC_WRITE && opcode != OSD_OP_SEC_WRITE_STABLE) &&
            (retval != -EIO || opcode != OSD_OP_SEC_READ) &&
            // A pre-ack record sync that hit a dead peer (EPIPE) is normal: the
            // member is already gone, its copy of the record dies with its cache
            (retval != -EPIPE || opcode != OSD_OP_SEC_SYNC))
        {
            // Drop connection on unexpected errors
            // 停止该连接可能取消同伴上的其他在途请求，并重入当前完成路径。
            msgr.stop_client(subop->client_id);
            // 记录本批已走断连处理，写状态机据此跳过原位置集合上的部分写补偿。
            op_data->drops++;
        }
        // 稳定化或回滚失败且未走断连分支时，主动安排相关 PG 重新配对。
        else if (opcode == OSD_OP_SEC_STABILIZE || opcode == OSD_OP_SEC_ROLLBACK)
        {
            // STABILIZE/ROLLBACK should never fail, but if they do, we repeer the PGs
            // 这两类操作都把完整对象版本列表保存在唯一的数据向量中。
            assert(subop->iov.count == 1);
            // 从借用的版本列表取回受影响对象，不能只凭目标 OSD 推断所属 PG。
            obj_ver_id *vers = (obj_ver_id*)subop->iov.buf[0].iov_base;
            // 向量长度按字节存储，除以单条记录大小得到对象版本项数。
            size_t n = subop->iov.buf[0].iov_len/sizeof(obj_ver_id);
            // 按池号和 PG 号去重，避免一批对象为同一 PG 重复发起配对。
            robin_hood::unordered_flat_set<pool_pg_num_t> to_repeer;
            // 同一目标的稳定化列表可能跨越多个 PG，逐项找出全部受影响位置。
            for (size_t i = 0; i < n; i++)
            {
                // 从 inode 提取池号，再按对象地址计算池内 PG 编号。
                to_repeer.insert((pool_pg_num_t){
                    .pool_id = INODE_POOL(vers[i].oid.inode),
                    .pg_num = map_to_pg(vers[i].oid),
                });
            }
            // 把去重后的编号集合移入延后任务，回调不再依赖即将释放的版本列表。
            ringloop->set_immediate([this, to_repeer = std::move(to_repeer)]()
            {
                // 事件循环稍后逐个检查失败批次涉及的 PG。
                for (auto & ppg: to_repeer)
                {
                    // 延后期间 PG 可能已被移除或更换状态，必须按编号重新查找。
                    auto pg_it = pgs.find(ppg);
                    // 只对仍存在且处于活动状态的 PG 重新发起配对。
                    if (pg_it != pgs.end() && (pg_it->second.state & PG_ACTIVE))
                    {
                        // 通过重新核对副本状态恢复未能确认的稳定化或回滚结果。
                        repeer_pg(pg_it->second);
                    }
                }
            });
        }
        // Increase op_data->errors after stop_client to prevent >= n_subops running twice
        // 等断连引发的嵌套回调退出后再计本次失败，避免两个回调都认为自己收齐了结果。
        op_data->errors++;
    }
    else
    {
        // 成功后也解除条带借用，父状态机仍可继续使用其中的数据。
        subop->rmw_buf = NULL;
        // 长度与所需版本检查均已通过，计入本批成功数。
        op_data->done++;
    }
    // 成功和失败都占一个完成名额，必须等整批结束才能决定部分成功的补偿方式。
    if ((op_data->errors + op_data->done) >= op_data->n_subops)
    {
        // The subop array belongs to the calling machine - it frees it on the
        // next submit or at finish_op
        // 从等待状态推进到结果处理状态，保留数组供调用方逐个检查副本回执。
        op_data->st++;
        // 用父请求操作码选择恢复入口，同一种副本读可能服务于读、写或删除。
        if (cur_op->req.hdr.opcode == OSD_OP_READ)
        {
            // 读状态机决定重建缺失数据、切换读取目标或组织客户端回复。
            continue_primary_read(cur_op);
        }
        // 写请求可能刚完成补读、写入、稳定化、回滚或旧副本清理。
        else if (cur_op->req.hdr.opcode == OSD_OP_WRITE)
        {
            // 按推进后的状态消费本轮结果，必要时继续下一批写或补偿。
            continue_primary_write(cur_op);
        }
        // 主同步按阶段等待脏 OSD、未稳定版本和旧副本删除。
        else if (cur_op->req.hdr.opcode == OSD_OP_SYNC)
        {
            // 同步状态机决定继续稳定化、恢复失败快照或完成同步。
            continue_primary_sync(cur_op);
        }
        // 删除请求也可能先发读取来确定实际版本。
        else if (cur_op->req.hdr.opcode == OSD_OP_DELETE)
        {
            // 回到删除流程检查版本或汇总删除和墓碑写入的结果。
            continue_primary_del(cur_op);
        }
        // 巡检需要收齐各位置的结果，才能比较分块并判断是否可修复。
        else if (cur_op->req.hdr.opcode == OSD_OP_SCRUB)
        {
            // 将本批读取或清理结果交回巡检状态机。
            continue_primary_scrub(cur_op);
        }
        else
        {
            // 未知父操作没有合法的恢复入口，直接暴露状态机分派错误。
            throw std::runtime_error("BUG: unknown opcode");
        }
    }
}

// 判断目标 OSD 是否仍在副本集合中，清理旧副本时不要求它保留原位置。
bool contains_osd(osd_num_t *osd_set, uint64_t size, osd_num_t osd_num)
{
    // size 表示位置个数，逐个比较 OSD 编号而不比较角色下标。
    for (uint64_t i = 0; i < size; i++)
    {
        // 任一位置仍持有该副本，就不能仅因其下标变化而删除它。
        if (osd_set[i] == osd_num)
        {
            return true;
        }
    }
    // 扫完整个集合仍未命中，调用方可将该旧位置列为清理候选。
    return false;
}

// 为同步快照中的本机和已连接脏 OSD 分别提交一次同步，只等待实际投递的目标。
void osd_t::submit_primary_sync_subops(osd_op_t *cur_op)
{
    // 本轮使用主同步开始时截取的脏成员列表，后续新写由新的脏集合跟踪。
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 释放前一阶段的子操作数组，保留同步快照本身。
    free_op_subops(op_data);
    // 脏 OSD 数是分配容量上限，缺少连接的成员稍后会被跳过。
    int n_osds = op_data->dirty_osd_count;
    // 独立统计本轮同步的成功、失败和汇总错误。
    op_data->done = op_data->errors = op_data->errcode = 0;
    // 先按候选成员数设置等待上限，遍历结束再改为实际投递数。
    op_data->n_subops = n_osds;
    // 快照没有待同步成员时无需异步等待，调用方可直接检查稳定化列表。
    if (op_data->n_subops <= 0)
    {
        return;
    }
    // 按候选数一次分配，跳过离线目标时复用尚未填入的槽位。
    osd_op_t *subops = new osd_op_t[n_osds];
    // 将数组所有权交给父请求，供下一阶段或最终收尾统一释放。
    op_data->subops = subops;
    // 暂存同伴查找结果，发送时直接使用已命中的连接。
    robin_hood::unordered_flat_map<osd_num_t, osd_client_t*>::iterator peer_it;
    // 单独维护实际投递数，避免把未连接的候选成员算入完成门槛。
    int subop_idx = 0;
    // 逐个处理快照中的脏成员，每个可达成员只需一条同步请求。
    for (int i = 0; i < n_osds; i++)
    {
        // 从快照中取得逻辑 OSD 编号，决定走本地还是网络路径。
        osd_num_t sync_osd = op_data->dirty_osds[i];
        // 按已发数量取下一个槽位，离线成员不会在数组中留下空洞。
        osd_op_t *subop = &subops[subop_idx];
        // 本机脏数据直接由本地块存储同步，无需同伴连接。
        if (sync_osd == this->osd_num)
        {
            // 记录本机同步开始时间，完成时按副本同步操作统计延迟。
            clock_gettime(CLOCK_REALTIME, &subop->tv_begin);
            // 保存主同步请求地址，让本地回调能找到这批等待者。
            subop->op_type = (uint64_t)cur_op;
            // BS_OP_SYNC 覆盖本地已完成的待同步写入，无需逐对象列出版本。
            subop->bs_op = new blockstore_op_t({
                .opcode = BS_OP_SYNC,
                // 绑定当前同步槽位，收到块存储完成通知后再计入本轮。
                .callback = [subop, this](blockstore_op_t *bs_subop)
                {
                    // 将本机同步结果转换为预期返回零的副本回执。
                    handle_primary_bs_subop(subop);
                },
            });
            // 提交本机同步，实际结果由块存储回调提供。
            bs->enqueue_op(subop->bs_op);
            // 本机已经占用一个待完成名额。
            subop_idx++;
        }
        // 远端只同步现有连接上的成员，查不到连接时直接跳过且不合成失败回执。
        else if ((peer_it = msgr.osd_peers.find(sync_osd)) != msgr.osd_peers.end())
        {
            // 标记出站方向，使消息层登记这条待回复的同步请求。
            subop->op_type = OSD_OP_OUT;
            // 同时记录目标 OSD 和当前连接编号，分别用于识别成员与路由发送。
            subop->osd_num = sync_osd;
            subop->client_id = peer_it->second->client_id;
            // 发给同伴的是副本同步请求，只要求它同步自己的块存储。
            subop->req = (osd_any_op_t){ .sec_sync = {
                .header = {
                    .magic = SECONDARY_OSD_OP_MAGIC,
                    .opcode = OSD_OP_SEC_SYNC,
                },
                // 内部非巡检的同步沿用恢复相关标记。
                .flags = cur_op->client_id == SELF_CLIENT && cur_op->req.hdr.opcode != OSD_OP_SCRUB ? OSD_OP_RECOVERY_RELATED : 0,
            } };
            // 回复或连接取消时都由同一个回调通知主同步请求。
            subop->callback = [cur_op, this](osd_op_t *subop)
            {
                // 汇总该成员的同步结果，只有收齐后才决定能否稳定化。
                handle_primary_subop(subop, cur_op);
            };
            // 已取得有效同伴条目，直接交消息层发送并追踪回复。
            msgr.outbox_push(subop);
            // 只有实际交给消息层的远端同步才增加等待数。
            subop_idx++;
        }
    }
    // 用实际请求数替换快照成员数，避免等待已跳过的离线成员。
    op_data->n_subops = subop_idx;
    // 所有候选都被跳过时没有回调可负责推进，调用方会直接继续。
    if (subop_idx <= 0)
    {
        // 回收从未使用的预分配数组，保持零在途状态。
        free_op_subops(op_data);
    }
}

// 按目标 OSD 分组提交对象版本列表，让已写入的纠删码版本进入稳定状态。
void osd_t::submit_primary_stab_subops(osd_op_t *cur_op)
{
    // 版本列表可能来自主同步快照，也可能由立即提交的写请求临时构造。
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 前一轮写入或同步结果已消费，释放旧数组再等待稳定化回执。
    free_op_subops(op_data);
    // 每个分组描述一段连续的对象版本记录，等待数按分组而非对象数计算。
    int n_osds = op_data->unstable_write_osds->size();
    // 从零开始汇总稳定化结果，避免沿用上一批的成功数和错误码。
    op_data->done = op_data->errors = op_data->errcode = 0;
    // 所有分组都要给出结果，远端暂时无连接也会产生失败回调。
    op_data->n_subops = n_osds;
    // 没有版本分组时不会产生回调，调用者可同步进入收尾阶段。
    if (op_data->n_subops <= 0)
    {
        return;
    }
    // 为每个目标分组分配一个子操作，数组下标与分组下标对应。
    osd_op_t *subops = new osd_op_t[n_osds];
    // 主请求持有子操作数组，版本列表由创建它的写或同步状态机另行释放。
    op_data->subops = subops;
    // 逐组提交版本，组内多个对象共用一次稳定化操作。
    for (int i = 0; i < n_osds; i++)
    {
        // start 是版本数组的元素下标，len 是本组 obj_ver_id 的项数。
        auto & stab_osd = (*(op_data->unstable_write_osds))[i];
        // 本机分组直接交块存储，远端分组需要按协议序列化长度。
        if (stab_osd.osd_num == this->osd_num)
        {
            // 记录本地稳定化的开始时刻，供完成回调累计耗时。
            clock_gettime(CLOCK_REALTIME, &subops[i].tv_begin);
            // 保存所属主请求，使同一回调既能恢复主写也能恢复主同步。
            subops[i].op_type = (uint64_t)cur_op;
            // 本地也保留一个按字节计长的版本向量，失败时据此找出需要重新配对的 PG。
            subops[i].iov.push_back(op_data->unstable_writes + stab_osd.start, stab_osd.len * sizeof(obj_ver_id));
            // 创建本地稳定化操作，将本组指定的对象版本标为稳定。
            subops[i].bs_op = new blockstore_op_t((blockstore_op_t){
                .opcode = BS_OP_STABLE,
                // 按值捕获当前数组元素的地址，避免异步回调依赖已变化的循环下标。
                .callback = [subop = &subops[i], this](blockstore_op_t *bs_subop)
                {
                    // 统一转换本地稳定化结果，失败时仍可通过向量取得对象列表。
                    handle_primary_bs_subop(subop);
                },
                {
                    // 块存储接口的 len 按版本记录项数填写。
                    .len = (uint32_t)stab_osd.len,
                },
                // 直接借用本组首条记录的地址，父请求必须保留列表直到整批完成。
                .buf = (uint8_t*)(op_data->unstable_writes + stab_osd.start),
            });
            // 将本组版本交给本地块存储，等待稳定化完成通知。
            bs->enqueue_op(subops[i].bs_op);
        }
        else
        {
            // 远端分组需要由消息层登记请求编号和回调。
            subops[i].op_type = OSD_OP_OUT;
            // 构造副本稳定化报文，操作范围由随后挂入的版本列表限定。
            subops[i].req = (osd_any_op_t){ .sec_stab = {
                .header = {
                    .magic = SECONDARY_OSD_OP_MAGIC,
                    .opcode = OSD_OP_SEC_STABILIZE,
                },
                // 网络协议的 len 使用字节数，需将版本项数乘以单项大小。
                .len = (uint64_t)stab_osd.len * sizeof(obj_ver_id),
                // 内部非巡检请求向目标端声明恢复相关流量。
                .flags = cur_op->client_id == SELF_CLIENT && cur_op->req.hdr.opcode != OSD_OP_SCRUB ? OSD_OP_RECOVERY_RELATED : 0,
            } };
            // 发送向量与报文长度指向同一段版本记录，失败恢复也会读取这段内容。
            subops[i].iov.push_back(op_data->unstable_writes + stab_osd.start, stab_osd.len * sizeof(obj_ver_id));
            // 绑定父请求，让远端稳定化的完成与投递失败走相同汇合路径。
            subops[i].callback = [cur_op, this](osd_op_t *subop)
            {
                // 按零返回值检查本组是否成功，并累计整批稳定化结果。
                handle_primary_subop(subop, cur_op);
            };
            // 向分组指定的 OSD 投递，缺少连接时仍由断管回调结束该组。
            submit_to_osd(&subops[i], stab_osd.osd_num);
        }
    }
}

// 纠删码写部分成功后，要求仍可达且未记录写失败的角色撤销超过版本上限的更新。
void osd_t::submit_primary_rollback_subops(osd_op_t *cur_op, const osd_num_t* osd_set)
{
    // 原写请求保留目标版本、失败原因和逐角色标记，供本轮补偿使用。
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 写入回执已收齐，回滚所需的失败标记仍保存在独立的条带数组中。
    free_op_subops(op_data);
    // 普通分块写失败时完成入口会设置该角色的 read_error。
    osd_rmw_stripe_t *stripes = op_data->stripes;
    // 副本池部分写由上层标记落后副本，不进入逐角色版本回滚。
    assert(op_data->pg->scheme != POOL_SCHEME_REPLICATED);
    // Allocate subops
    // 先统计可补偿的角色数，以便每个目标分配一条版本记录和一个回调槽位。
    int n_subops = 0;
    // 检查本次写入集合的全部数据和校验角色。
    for (int role = 0; role < op_data->pg->pg_size; role++)
    {
        // 跳过空位置、已标记失败的写以及当前没有同伴连接的远端角色。
        if (osd_set[role] != 0 && !stripes[role].read_error &&
            (osd_set[role] == this->osd_num || msgr.osd_peers.find(osd_set[role]) != msgr.osd_peers.end()))
        {
            // 每个符合条件的分块对应一条独立回滚请求。
            n_subops++;
        }
    }
    // 回滚等待数只包含可实际补偿的目标。
    op_data->n_subops = n_subops;
    // 重新统计回滚完成数，但保留原写错误码供最终应答和后续优先级比较。
    op_data->done = op_data->errors = 0;
    // 没有符合条件的角色时直接返回，写状态机无需等待回滚回调。
    if (!op_data->n_subops)
    {
        return;
    }
    // 数组仅容纳通过筛选的角色，不能直接使用可能有空洞的角色号作下标。
    op_data->subops = new osd_op_t[n_subops];
    // 单独保存每次回滚的对象及版本上限，写状态机在回滚阶段结束后释放。
    op_data->unstable_writes = new obj_ver_id[n_subops];
    // i 同时索引紧凑的子操作数组和版本数组。
    int i = 0;
    // 再按角色顺序构造实际请求，保留原角色号用于分块寻址。
    for (int role = 0; role < op_data->pg->pg_size; role++)
    {
        // 使用与计数阶段一致的可达性和失败条件，避免给已失败的写额外发回滚。
        if (osd_set[role] != 0 && !stripes[role].read_error &&
            (osd_set[role] == this->osd_num || msgr.osd_peers.find(osd_set[role]) != msgr.osd_peers.end()))
        {
            // 当前槽位与接下来填入的版本记录一一对应。
            osd_op_t *subop = &op_data->subops[i];
            // 为每个待撤销的分块构造一项对象版本限制。
            op_data->unstable_writes[i] = (obj_ver_id){
                .oid = {
                    .inode = op_data->oid.inode,
                    // 以原始角色号定位分块，不能使用压缩后的请求下标。
                    .stripe = op_data->oid.stripe | role,
                },
                // 保留本次目标版本以下的更新，跨 epoch 分配时这个上限可能高于原实际版本。
                .version = op_data->target_ver-1,
            };
            // 本机直接执行版本回退，其他角色由对应 OSD 执行。
            if (osd_set[role] == this->osd_num)
            {
                // 从提交前开始记录本地回滚耗时。
                clock_gettime(CLOCK_REALTIME, &subop->tv_begin);
                // 保存父写请求地址，回滚完成后仍需返回原写状态机。
                subop->op_type = (uint64_t)cur_op;
                // 即使本地调用也保留版本向量，回滚失败时据此确定需重新配对的 PG。
                subop->iov.push_back(op_data->unstable_writes + i, sizeof(obj_ver_id));
                // 构造只作用于当前分块的块存储回滚操作。
                subop->bs_op = new blockstore_op_t((blockstore_op_t){
                    .opcode = BS_OP_ROLLBACK,
                    // 捕获当前分块对应的子操作，异步完成时不再依赖循环变量。
                    .callback = [subop, this](blockstore_op_t *bs_subop)
                    {
                        // 经本地完成入口转换状态，交给整批回滚的统一计数。
                        handle_primary_bs_subop(subop);
                    },
                    {
                        // 块存储按记录项数读取列表，此次仅包含一个分块。
                        .len = 1,
                    },
                    // 借用当前槽位对应的对象版本记录，直到回滚回调结束。
                    .buf = (uint8_t*)(op_data->unstable_writes + i),
                });
#ifdef OSD_DEBUG
                printf(
                    "Submit rollback to local: %jx:%jx v%ju\n",
                    op_data->oid.inode, op_data->oid.stripe | role, op_data->target_ver-1
                );
#endif
                // 将本机回滚交给块存储，原写仍需等待补偿结果。
                bs->enqueue_op(subop->bs_op);
            }
            else
            {
                // 远端回滚由消息层跟踪请求和同伴回复。
                subop->op_type = OSD_OP_OUT;
                // 回滚与稳定化共用版本列表报文布局，由操作码区分执行方向。
                subop->req = (osd_any_op_t){ .sec_stab = {
                    .header = {
                        .magic = SECONDARY_OSD_OP_MAGIC,
                        .opcode = OSD_OP_SEC_ROLLBACK,
                    },
                    // 网络长度按字节计算，本次正文正好是一条对象版本记录。
                    .len = sizeof(obj_ver_id),
                } };
                // 挂入当前分块的版本上限，作为远端回滚正文和失败定位依据。
                subop->iov.push_back(op_data->unstable_writes + i, sizeof(obj_ver_id));
                // 预先绑定父写请求，连接失效时也能收到该角色的失败结果。
                subop->callback = [cur_op, this](osd_op_t *subop)
                {
                    // 汇总远端回滚结果，必要时触发断连或安排 PG 重新配对。
                    handle_primary_subop(subop, cur_op);
                };
#ifdef OSD_DEBUG
                printf(
                    "Submit rollback to osd %ju: %jx:%jx v%ju\n", osd_set[role],
                    op_data->oid.inode, op_data->oid.stripe | role, op_data->target_ver-1
                );
#endif
                // 向本次写入集合中该角色的实际持有者发送回滚。
                submit_to_osd(subop, osd_set[role]);
            }
            // 只有通过筛选的角色才同时消耗一条版本记录和一个子操作槽位。
            i++;
        }
    }
}

// 在队首仍属于本次失败请求时取消同对象整段队列，避免误伤重新配对后的请求。
void osd_t::pg_cancel_write_queue(pg_t & pg, osd_op_t *first_op, object_id oid, int retval)
{
    // 按对象定位有序队列的首项，另留一个迭代器寻找同键区间终点。
    auto st_it = pg.write_queue.lower_bound(oid), it = st_it;
    // 队列已空、键不同或队首请求身份改变时，当前请求无权取消这段队列。
    if (it == pg.write_queue.end() || it->first != oid || it->second != first_op)
    {
        // Write queue doesn't match the first operation.
        // first_op is a leftover operation from the previous peering of the same PG.
        // 只结束传入的旧请求，保留当前 PG 中已有的其他等待者。
        finish_op(first_op, retval);
        // 旧请求完成后不得继续使用先前取得的队列迭代器。
        return;
    }
    // 临时保存待取消请求的指针，便于移除队列项之后再触发完成回调。
    std::vector<osd_op_t*> cancel_ops;
    // 连续收集同一对象的队首和等待者，遇到下一个对象就停止。
    while (it != pg.write_queue.end() && it->first == oid)
    {
        // 按原队列顺序保留请求，暂不调用可能重入队列的 finish_op。
        cancel_ops.push_back(it->second);
        // 退出循环时该位置正好是待删除半开区间的末端。
        it++;
    }
    // 仅对已收集到请求的同键区间执行整段摘除。
    if (st_it != it)
    {
        // First erase them and then run finish_op() for the sake of reenterability
        // Calling finish_op() on a live iterator previously triggered a bug where some
        // of the OSDs were looping infinitely if you stopped all of OSDs with kill -INT during recovery
        // 先从 PG 队列移除全部旧项，回调重入时就不会再看到正在取消的请求。
        pg.write_queue.erase(st_it, it);
        // 遍历独立快照，即使完成回调改变原队列也不会破坏本轮遍历。
        for (auto op: cancel_ops)
        {
            // 逐笔交付相同的取消错误，并归还各自持有的对象和 PG 引用。
            finish_op(op, retval);
        }
    }
}

// Continue the next queued operation of an object. The queue holds writes and
// deletes, reads that hit a raw ENOENT from an op racing them, and internal
// tombstone cleanups, so the drained operation has to be dispatched by its opcode
// 同对象的前序操作或刷新结束后，按新队首的真实操作码恢复其状态机。
void osd_t::pg_continue_queued_op(osd_op_t *next_op)
{
    // 读取与删除竞争而遇到缺失时，也可能排在对象写队列里等待重试。
    if (next_op->req.hdr.opcode == OSD_OP_READ)
        // 前序操作已经退出，重新选择当前可读位置和版本。
        continue_primary_read(next_op);
    // 普通写获得队首后才能为该对象准备本轮读改写。
    else if (next_op->req.hdr.opcode == OSD_OP_WRITE)
        // 从等待状态继续写入，避免重复创建主请求和再次入队。
        continue_primary_write(next_op);
    // 内部墓碑清理与写删除共用对象队列，但持有独立的清理进度。
    else if (next_op->req.hdr.opcode == OSD_OP_TOMB_CLEANUP)
        // 交回墓碑清理流程，继续核对并清除已记录的删除。
        continue_primary_forget(next_op);
    else
        // 队列约定中剩余的类型是主删除，继续其版本判断和副本删除流程。
        continue_primary_del(next_op);
}
