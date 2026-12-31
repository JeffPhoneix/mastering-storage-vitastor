// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "osd_primary.h"
#include "allocator.h"

// 驱动同池快照链读取，先找出各层覆盖范围，再把分层数据拼成一次读回复。
void osd_t::continue_chained_read(osd_op_t *cur_op)
{
    // 主读入口已把链顺序、条带范围和跨回调状态保存在本次请求中。
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 获准在本地副本读取时可能没有主 PG，此时只访问本机。
    auto pg = op_data->pg;
    // 位图批次仍处于等待阶段，重入时不能重新发起同一批查询。
    if (op_data->st == 1)
        goto resume_1;
    // 位图完成回调已推进状态，接下来检查错误并补齐缺失位图。
    else if (op_data->st == 2)
        goto resume_2;
    // 数据读尚在等待，保留已分配的分层缓冲。
    else if (op_data->st == 3)
        goto resume_3;
    // 数据子操作全部记账后直接检查本轮结果。
    else if (op_data->st == 4)
        goto resume_4;
    // 成功组装回复前不向客户端声明任何有效位图字节。
    cur_op->reply.rw.bitmap_len = 0;
    // 零字节请求仍要查完整条带的覆盖情况。
    if (cur_op->req.rw.len == 0)
    {
        // len=0 => bitmap read
        // 只给数据角色设置查询范围，校验角色由缺片恢复逻辑按需加入。
        for (int role = 0; role < (pg ? pg->pg_data_size : 1); role++)
        {
            // 从角色起点查询，用特殊结束值表示只取位图。
            op_data->stripes[role].read_start = 0;
            // 非零结束值让缺片检查也能识别这次位图需求。
            op_data->stripes[role].read_end = UINT32_MAX;
        }
    }
    else
    {
        // 普通数据读只需考虑请求实际触及的数据角色。
        for (int role = 0; role < (pg ? pg->pg_data_size : 1); role++)
        {
            // 沿用入口拆出的角色内字节区间，供位图阶段判断缺片影响。
            op_data->stripes[role].read_start = op_data->stripes[role].req_start;
            // 结束位置不包含在区间内，零值表示该角色没有请求范围。
            op_data->stripes[role].read_end = op_data->stripes[role].req_end;
        }
    }
resume_1:
resume_2:
    // Read bitmaps
    // 状态 1 和 2 留给位图阶段，只有返回零才能使用各层位图。
    if (read_bitmaps(cur_op, pg, 1) != 0)
        // 等待远端回调或请求已失败完成，两种情况都不能继续访问读计划。
        return;
    // Prepare & submit reads
    // 由覆盖关系裁剪每层范围，无法取得所需分片时下层会直接结束请求。
    if (submit_chained_read_requests(pg, cur_op) != 0)
        return;
    // 纯位图读和全链空洞都可能没有任何数据子操作。
    if (op_data->n_subops > 0)
    {
        // Wait for reads
        // 最后一个数据子操作记账后会把状态从 3 推进到 4。
        op_data->st = 3;
resume_3:
        // 交回事件循环，直到整批成功和失败的数量之和达到预期。
        return;
    }
resume_4:
    // FIXME: Check fact_ver mismatch here too
    // 任一数据子操作失败都不能把本轮部分结果交给客户端。
    if (op_data->errors > 0)
    {
        // 等待期间 PG 可能停止，此时读失败不能作为副本损坏的依据。
        if (pg && !(pg->state & PG_ACTIVE))
            // 改报连接或归属失效，让调用方重新选择读路径。
            op_data->errcode = -EPIPE; // the PG stopped: don't judge the copies, as in continue_primary_read()
        // 只有具备 PG 状态的 I/O 或校验错误才在本机检查副本并重试。
        if (pg && (op_data->errcode == -EIO || op_data->errcode == -EDOM))
        {
            // Handle corrupted reads and retry...
            // 释放角色描述前先用其中的错误标志和实际来源核对各层。
            check_corrupted_chained(pg, cur_op);
            // 新一轮可能改读其他角色，丢弃整批旧数据。
            free(cur_op->buf);
            // 下次分配数据区前要求请求不再持有旧缓冲。
            cur_op->buf = NULL;
            // 计划、角色描述和临时位图在同一块内存中。
            free(op_data->chain_reads);
            // 清除已失效的计划指针，避免后续收尾重复释放。
            op_data->chain_reads = NULL;
            // FIXME: We can in theory retry only specific parts instead of the whole operation
            // 让位图函数按首次进入处理，保留入口确定的请求范围与父链。
            op_data->st = 0;
            // 从整链位图重新选层，不能沿用失败前的覆盖关系。
            goto resume_1;
        }
        else
        {
            // 不在此处重试的错误只需先释放链读专用计划。
            free(op_data->chain_reads);
            // 其余请求资源交给公共完成路径回收。
            op_data->chain_reads = NULL;
            // 将汇总出的错误写入回复并结束主操作的在途记账。
            finish_op(cur_op, op_data->errcode);
            // 完成回调可能已经释放请求，不能再组装成功回复。
            return;
        }
    }
    // 先恢复缺片并生成位图和数据向量，此时仍需要分层计划。
    send_chained_read_results(pg, cur_op);
    // 成功返回值只计请求数据字节，位图另计，纯位图读返回零。
    finish_op(cur_op, cur_op->req.rw.len);
}

// 收齐各层位图，返回零允许继续，正值表示等待，负值表示已按错误完成。
int osd_t::read_bitmaps(osd_op_t *cur_op, pg_t *pg, int base_state)
{
    // 位图子操作与后续数据读共用主操作的阶段和完成计数。
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 已提交的批次只检查等待条件，避免重复建立请求表。
    if (op_data->st == base_state)
        goto resume_0;
    // 最后一个远端回调已推进阶段，直接汇总位图结果。
    else if (op_data->st == base_state+1)
        goto resume_1;
    // 新一轮查询必须从位图等待状态之前进入。
    assert(op_data->st < base_state);
    // 本地副本读或状态恰为活动的复制池可直接查本机，其余情况按对象选来源。
    if (!pg || pg->state == PG_ACTIVE && pg->scheme == POOL_SCHEME_REPLICATED)
    {
        // Happy path for clean replicated PGs (all bitmaps are available locally)
        osd_primary_op_data_t *op_data = cur_op->op_data;
        // 回复版本取请求镜像自身，父层版本不参与覆盖。
        uint64_t version = 0;
        // 从请求镜像到同池祖先逐层查询同一逻辑条带。
        for (int chain_num = 0; chain_num < op_data->chain_size; chain_num++)
        {
            // 切换 inode 即可定位另一层，条带基址保持不变。
            object_id cur_oid = { .inode = op_data->read_chain[chain_num], .stripe = op_data->oid.stripe };
            // Read bitmap synchronously from the local database
            // 以最大版本为上限读取本层位图，仅第零层接收实际版本。
            bs->read_bitmap(
                cur_oid, UINT64_MAX, (uint8_t*)op_data->snapshot_bitmaps + chain_num*clean_entry_bitmap_size,
                !chain_num ? &version : NULL
            );
        }
        // 即使最终数据由父层提供，回复仍携带请求镜像的版本。
        cur_op->reply.rw.version = version;
    }
    else
    {
        // 先为每层找到足够的位图来源，再按目标 OSD 批量提交。
        if (submit_bitmap_subops(cur_op, pg) < 0)
        {
            // Failure
            // 无副本或不足以恢复所需分片时按读失败结束。
            finish_op(cur_op, -EIO);
            // 通知上层请求已结束，不能再进入数据规划。
            return -1;
        }
resume_0:
        // 本地组已同步处理，只有远端组需要等待回调。
        if (op_data->n_subops > 0)
        {
            // Wait for subops
            // 公共完成处理在所有组返回后将该状态加一。
            op_data->st = base_state;
            // 保留主请求及尚未回填的位图槽位。
            return 1;
        }
resume_1:
        // 任一远端组失败都会使覆盖判断缺少可靠输入。
        if (op_data->errors > 0)
        {
            // Failure
            // 位图阶段直接上报汇总错误，不进入数据读的损坏重试分支。
            finish_op(cur_op, op_data->errcode);
            return -1;
        }
        // 复制池已从一个副本取得整份位图，编码池还可能需要恢复分片。
        if (pg->scheme != POOL_SCHEME_REPLICATED)
        {
            // 每层对象各有自己的缺失角色，必须分别恢复。
            for (int chain_num = 0; chain_num < op_data->chain_size; chain_num++)
            {
                // Check if we need to reconstruct any bitmaps
                // 在本层全部数据和校验角色中寻找首个缺失标志。
                for (int i = 0; i < pg->pg_size; i++)
                {
                    // 发现缺片后一次准备整层描述，供重建函数同时查看所有来源。
                    if (op_data->missing_flags[chain_num*pg->pg_size + i])
                    {
                        // 临时角色表只借用原始位图槽，恢复结果直接写回该层。
                        osd_rmw_stripe_t local_stripes[pg->pg_size];
                        // 从角色零重新遍历，把可用输入和缺失输出一起交给解码器。
                        for (i = 0; i < pg->pg_size; i++)
                        {
                            // 其余字段清零，本阶段没有实际数据缓冲。
                            local_stripes[i] = (osd_rmw_stripe_t){
                                // 按层号和角色号定位固定字节数的位图。
                                .bmp_buf = (uint8_t*)op_data->snapshot_bitmaps + (chain_num*pg->pg_size + i)*clean_entry_bitmap_size,
                                // 起止同为 1 使数据长度为零，同时保留非零的读取标记。
                                .read_start = 1,
                                .read_end = 1,
                                // 缺失角色由其余分片提供恢复输入。
                                .missing = op_data->missing_flags[chain_num*pg->pg_size + i] && true,
                            };
                        }
                        // 单校验异或池用其他角色的位图还原缺片。
                        if (pg->scheme == POOL_SCHEME_XOR)
                        {
                            // 位图按每个角色的实际字节宽度参与异或。
                            reconstruct_stripes_xor(local_stripes, pg->pg_size, clean_entry_bitmap_size);
                        }
                        // 通用纠删码需要区分角色总数和数据角色数。
                        else if (pg->scheme == POOL_SCHEME_EC)
                        {
                            // 按该池的编码布局恢复缺失数据角色的位图。
                            reconstruct_stripes_ec(local_stripes, pg->pg_size, pg->pg_data_size, clean_entry_bitmap_size);
                        }
                        // 一次重建已覆盖本层缺失角色，继续检查下一层。
                        break;
                    }
                }
            }
        }
    }
    // 所需位图已经就绪，可以计算哪些层真正贡献数据。
    return 0;
}

// 为各层选择位图来源和版本，把待查对象按目标 OSD 排成连续分组。
int osd_t::collect_bitmap_requests(osd_op_t *cur_op, pg_t *pg, std::vector<bitmap_request_t> & bitmap_requests)
{
    // 无 PG 的本地副本读已由同步路径处理。
    assert(pg);
    // 请求表中的输出指针都指向主操作持有的分层位图区。
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 同一条带在不同镜像层可能有不同版本限制和读目标。
    for (int chain_num = 0; chain_num < op_data->chain_size; chain_num++)
    {
        // 用当前层 inode 和统一条带基址查询整个对象的状态。
        object_id cur_oid = { .inode = op_data->read_chain[chain_num], .stripe = op_data->oid.stripe };
        // 并发更新期间 PG 可能为该对象保留指定的可读版本。
        auto vo_it = pg->ver_override.find(cur_oid);
        // 未指定覆盖版本时允许读取最新版本。
        uint64_t target_version = vo_it != pg->ver_override.end() ? vo_it->second : UINT64_MAX;
        // 取得对象专用读集合或 PG 当前集合，并保存这一层的状态指针。
        osd_num_t* cur_set = get_object_osd_set(*pg, cur_oid, &op_data->chain_states[chain_num]);
        // 只有存在对象状态且明确记录删除时，才跳过本层位图查询。
        if (op_data->chain_states[chain_num] &&
            op_data->chain_states[chain_num]->state & OBJ_TOMB)
        {
            // A recorded absence is empty at every role by definition: the chain
            // walk simply passes over the element, no bitmap has to be asked
            continue;
        }
        // 复制池每份副本都包含完整位图，只需挑一个读目标。
        if (pg->scheme == POOL_SCHEME_REPLICATED)
        {
            // OSD 编号零表示尚无可读副本。
            osd_num_t read_target = 0;
            // 即使已有远端候选，也继续查找本机副本。
            for (int i = 0; i < pg->pg_size; i++)
            {
                // 首个非零目标兜底，本机一旦出现就替换远端候选。
                if (cur_set[i] == this->osd_num || cur_set[i] != 0 && read_target == 0)
                {
                    // Select local or any other available OSD for reading
                    // 保存实际 OSD 编号，后面据此合并跨层请求。
                    read_target = cur_set[i];
                }
            }
            // 未记录删除却没有可读副本，不能把未知内容当成空洞。
            if (!read_target)
            {
                // No copy left (incomplete object): fail the read as a plain read does
                // 让上层终止整次位图收集并返回 I/O 错误。
                return -1;
            }
            // 复制对象每层只占一个位图槽，记录回填位置供同步或远端读取使用。
            bitmap_requests.push_back((bitmap_request_t){
                .osd_num = read_target,
                .oid = cur_oid,
                // 位图查询遵守本层对象的可读版本上限。
                .version = target_version,
                // 复制副本共用逻辑角色零，无需再按副本号偏移。
                .bmp_buf = (uint8_t*)op_data->snapshot_bitmaps + chain_num*clean_entry_bitmap_size,
            });
        }
        else
        {
            // 编码池为本层单独计算需要额外读取的角色。
            osd_rmw_stripe_t local_stripes[pg->pg_size];
            // 复制初始范围，防止某层缺片扩读污染其他层的需求。
            memcpy(local_stripes, op_data->stripes, sizeof(osd_rmw_stripe_t) * pg->pg_size);
            // 所需数据角色缺失时向可用角色扩读，来源不足则无法恢复。
            if (extend_missing_stripes(local_stripes, cur_set, pg->pg_data_size, pg->pg_size) < 0)
            {
                // 放弃未提交的整份计划，避免用残缺位图选层。
                return -1;
            }
            // 未遇到所需缺片时不用额外凑齐解码所需的角色数。
            int need_at_least = 0;
            // 记录本层所有角色的可用性，并判断是否需要解码。
            for (int i = 0; i < pg->pg_size; i++)
            {
                // 目标为零说明该角色没有可直接读取的来源。
                if (cur_set[i] == 0)
                {
                    // 只有落在读取范围内的缺片才要求补足恢复输入。
                    if (local_stripes[i].read_end != 0)
                    {
                        // We need this part of the bitmap, but it's unavailable
                        // 至少取得与数据角色数相同的可用分片。
                        need_at_least = pg->pg_data_size;
                    }
                    // 回包后按相同的层号和角色号找到待恢复的位图槽。
                    op_data->missing_flags[chain_num*pg->pg_size + i] = 1;
                }
                else
                {
                    // 本轮已能读取该角色，覆盖此前可能留下的缺失标志。
                    op_data->missing_flags[chain_num*pg->pg_size + i] = 0;
                }
            }
            // 只统计实际加入请求表的可用角色。
            int found = 0;
            // 遍历数据及校验角色，兼顾请求自身范围和恢复所需数量。
            for (int i = 0; i < pg->pg_size; i++)
            {
                // 有目标且本来就要读，或尚未凑齐恢复输入时才发起查询。
                if (cur_set[i] != 0 && (local_stripes[i].read_end != 0 || found < need_at_least))
                {
                    // Read part of the bitmap
                    // 每个选中的分片单独记录对象号和位图回填地址。
                    bitmap_requests.push_back((bitmap_request_t){
                        .osd_num = cur_set[i],
                        .oid = {
                            .inode = cur_oid.inode,
                            // 条带基址的低位携带编码角色号，定位实际存储分片。
                            .stripe = cur_oid.stripe | i,
                        },
                        .version = target_version,
                        // 先跨过前面各层的全部角色，再定位本层第 i 份位图。
                        .bmp_buf = (uint8_t*)op_data->snapshot_bitmaps + (chain_num*pg->pg_size + i)*clean_entry_bitmap_size,
                    });
                    // 已选来源也计入恢复门槛，避免再读无关角色。
                    found++;
                }
            }
            // Already checked by extend_missing_stripes, so it's fine to use assert
            // 规划结果必须满足先前扩读检查所确认的最小来源数。
            assert(found >= need_at_least);
        }
    }
    // 比较器先按 OSD 再按对象排序，使同一节点的查询可以一次发送。
    std::sort(bitmap_requests.begin(), bitmap_requests.end());
    // 所有层均已规划完成，即使全是墓碑也允许返回空表。
    return 0;
}

// 本机位图同步回填，远端按 OSD 合批，并让最后一个回调回收共享请求表。
int osd_t::submit_bitmap_subops(osd_op_t *cur_op, pg_t *pg)
{
    // 分组查询依赖 PG 提供每层的版本限制和读集合。
    assert(pg);
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 回调需要按原顺序找到输出槽，请求表必须跨越本函数的返回点。
    std::vector<bitmap_request_t> *bitmap_requests = new std::vector<bitmap_request_t>();
    // 先完成所有层的来源检查，防止部分提交后才发现无法恢复。
    if (collect_bitmap_requests(cur_op, pg, *bitmap_requests) < 0)
    {
        // 此时还没有回调持有请求表，可直接销毁已收集的条目。
        delete bitmap_requests;
        // 由位图状态机统一把规划失败转换成主请求错误。
        return -1;
    }
    // 重试时先销毁上一批已结束的子操作对象。
    free_op_subops(op_data);
    // 下面按远端节点数重新计算等待目标。
    op_data->n_subops = 0;
    // 在有序请求表中只统计每个远端分组的最后一项。
    for (int i = 0; i < bitmap_requests->size(); i++)
    {
        // 表尾或下一项换节点表示本组结束，本机组不需要异步槽位。
        if ((i == bitmap_requests->size()-1 || (*bitmap_requests)[i+1].osd_num != (*bitmap_requests)[i].osd_num) &&
            (*bitmap_requests)[i].osd_num != this->osd_num)
        {
            // 同一远端的多层、多角色查询只产生一次完成通知。
            op_data->n_subops++;
        }
    }
    // 有远端批次才创建回调计数和子操作数组。
    if (op_data->n_subops > 0)
    {
        // 清除上一批的成功与失败数量，重新等待本批全部回包。
        op_data->done = op_data->errors = 0;
        // 每个远端分组独占一个请求对象，直到该批完成后统一释放。
        op_data->subops = new osd_op_t[op_data->n_subops];
    }
    // prev 是当前组首项，i 探测组尾，subop_idx 只随远端提交递增。
    for (int i = 0, subop_idx = 0, prev = 0; i < bitmap_requests->size(); i++)
    {
        // 看到组尾再一次处理闭区间内的全部对象。
        if (i == bitmap_requests->size()-1 || (*bitmap_requests)[i+1].osd_num != (*bitmap_requests)[i].osd_num)
        {
            // 组内所有查询共享这个目标 OSD。
            osd_num_t subop_osd_num = (*bitmap_requests)[i].osd_num;
            // 本机目标直接访问块存储，无需构造网络子操作。
            if (subop_osd_num == this->osd_num)
            {
                // Read bitmap synchronously from the local database
                // 本机组若没有请求 inode 的条目，局部版本保持为零。
                uint64_t version = 0;
                // 逐项使用收集阶段确定的对象、版本上限和输出位置。
                for (int j = prev; j <= i; j++)
                {
                    // 仅请求镜像本身可更新回复版本，父层只提供覆盖位图。
                    bs->read_bitmap(
                        (*bitmap_requests)[j].oid, (*bitmap_requests)[j].version, (*bitmap_requests)[j].bmp_buf,
                        (*bitmap_requests)[j].oid.inode == cur_op->req.rw.inode ? &version : NULL
                    );
                }
                // 先写入本机组所得版本，后续请求镜像的远端回包也可更新它。
                cur_op->reply.rw.version = version;
            }
            else
            {
                // Send to a remote OSD
                // 取本组专属子操作，回包时仍可根据请求长度核对条目数。
                osd_op_t *subop = op_data->subops+subop_idx;
                // 标为出站操作，让消息层发送请求头和对象版本数组。
                subop->op_type = OSD_OP_OUT;
                // FIXME: Use the pre-allocated buffer
                // 新子操作不能带有旧批次的收发缓冲。
                assert(!subop->buf);
                // 闭区间包含两端，每项发送一个对象号和目标版本。
                subop->buf = malloc_or_die(sizeof(obj_ver_id)*(i+1-prev));
                // 使用副本批量位图协议，将同一节点的查询装入一条消息。
                subop->req = (osd_any_op_t){
                    .sec_read_bmp = {
                        .header = {
                            .magic = SECONDARY_OSD_OP_MAGIC,
                        // 对端按此操作码逐项验证 PG 锁并读取位图。
                            .opcode = OSD_OP_SEC_READ_BMP,
                        },
                    // 协议长度以请求数组字节数表示，回复每项的宽度另算。
                        .len = sizeof(obj_ver_id)*(i+1-prev),
                    }
                };
                // 把发送缓冲视为连续的对象版本记录。
                obj_ver_id *ov = (obj_ver_id*)subop->buf;
                // 按请求表顺序编码，对端按同一顺序返回位图。
                for (int j = prev; j <= i; j++, ov++)
                {
                    // 对象号已包含镜像层及编码分片角色。
                    ov->oid = (*bitmap_requests)[j].oid;
                    // 每项单独携带版本上限，允许同一批查询不同层的可读版本。
                    ov->version = (*bitmap_requests)[j].version;
                }
                // 按值保存组首尾，回包乱序时仍能回填各自对应的槽位。
                subop->callback = [cur_op, bitmap_requests, prev, i, this](osd_op_t *subop)
                {
                    // 从原请求字节数反推出这批应返回多少个对象。
                    int requested_count = subop->req.sec_read_bmp.len / sizeof(obj_ver_id);
                    // 只有每项的八字节版本和整份位图全部到齐才解析。
                    if (subop->reply.hdr.retval == requested_count * (8 + clean_entry_bitmap_size))
                    {
                        // 跳过第一项版本，将游标指向第一份位图。
                        void *cur_buf = (uint8_t*)subop->buf + 8;
                        // 逐项拆出本远端负责的位图，恢复原来的层和角色布局。
                        for (int j = prev; j <= i; j++)
                        {
                            // 复制到主请求的长期缓冲，使子操作回收后仍能选层。
                            memcpy((*bitmap_requests)[j].bmp_buf, cur_buf, clean_entry_bitmap_size);
                            // 父镜像的版本不能作为本次请求镜像的回复版本。
                            if ((*bitmap_requests)[j].oid.inode == cur_op->req.rw.inode)
                            {
                                // 位图前的八字节就是该对象实际读到的版本。
                                memcpy(&cur_op->reply.rw.version, (uint8_t*)cur_buf-8, 8);
                            }
                            // 越过当前位图和下一项版本，定位下一份位图。
                            cur_buf = (uint8_t*)cur_buf + 8 + clean_entry_bitmap_size;
                        }
                    }
                    // 公共处理尚未给当前回调记账，预加一次判断是否为最后一批。
                    if ((cur_op->op_data->errors + cur_op->op_data->done + 1) >= cur_op->op_data->n_subops)
                    {
                        // 其余组已用完回填地址，在状态机可能重入前销毁共享表。
                        delete bitmap_requests;
                    }
                    // 统一核对回复长度并累计成功或失败，最后一批会续跑主读。
                    handle_primary_subop(subop, cur_op);
                };
                // 将批次交给目标节点，缺少连接时也由失败回调完成记账。
                submit_to_osd(subop, subop_osd_num);
                // 下一个远端组使用新的子操作槽位。
                subop_idx++;
            }
            // 刚处理完的组尾之后就是下一组首项。
            prev = i+1;
        }
    }
    // 全部本地读取或请求表为空时没有远端回调负责释放。
    if (!op_data->n_subops)
    {
        // 同步回填已经结束，立即回收请求表。
        delete bitmap_requests;
    }
    // 提交成功后由调用方根据远端批次数决定是否挂起。
    return 0;
}

// 从子层向父层合并覆盖位图，为每个有新贡献的层保留至多一个连续读区间。
std::vector<osd_chain_read_t> osd_t::collect_chained_read_requests(osd_op_t *cur_op)
{
    // 原始分层位图保留到组装回复，以便逐粒度确定最终来源。
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 计划只收录需要数据的层，数组下标未必等于原链层号。
    std::vector<osd_chain_read_t> chain_reads;
    // 复制层只存一份位图，编码层的跨度还包括校验角色。
    int stripe_count = (!op_data->pg || op_data->pg->scheme == POOL_SCHEME_REPLICATED ? 1 : op_data->pg->pg_size);
    // 每次重新规划前清空合并位图，从尚无任何层覆盖开始。
    memset(op_data->stripes[0].bmp_buf, 0, stripe_count * clean_entry_bitmap_size);
    // 已置位的位置由更靠近请求镜像的层提供，父层无需重复贡献。
    uint8_t *global_bitmap = (uint8_t*)op_data->stripes[0].bmp_buf;
    // We always use at most 1 read request per layer
    // 先访问第零层，随后逐个向父层补齐仍为空洞的位置。
    for (int chain_pos = 0; chain_pos < op_data->chain_size; chain_pos++)
    {
        // 按完整角色跨度跳到本层，数据角色的位图连续排列在前。
        uint8_t *part_bitmap = ((uint8_t*)op_data->snapshot_bitmaps) + chain_pos*stripe_count*clean_entry_bitmap_size;
        // 将请求字节偏移换成条带内位号，纯位图查询从零开始。
        int start = !cur_op->req.rw.len ? 0 : (cur_op->req.rw.offset - op_data->oid.stripe)/bs_bitmap_granularity;
        // 结束位不包含在范围内，纯位图查询覆盖所有数据角色并排除校验角色。
        int end = !cur_op->req.rw.len ? (op_data->pg ? op_data->pg->pg_data_size : 1) * clean_entry_bitmap_size*8 : start + cur_op->req.rw.len/bs_bitmap_granularity;
        // Skip unneeded part in the beginning
        // 前端已被子层覆盖或本层未写入时，向右寻找首个新增覆盖位。
        while (start < end && (
            ((global_bitmap[start>>3] >> (start&7)) & 1) ||
            !((part_bitmap[start>>3] >> (start&7)) & 1)))
        {
            // 每次略过一个位图粒度，直到命中或区间耗尽。
            start++;
        }
        // Skip unneeded part in the end
        // 从最后一个有效位反向裁剪，直到本层确实需要提供末端数据。
        while (start < end && (
            ((global_bitmap[(end-1)>>3] >> ((end-1)&7)) & 1) ||
            !((part_bitmap[(end-1)>>3] >> ((end-1)&7)) & 1)))
        {
            // 收缩右侧开区间边界，保留中间可能被其他层覆盖的部分。
            end--;
        }
        // 两端相遇说明本层没有新增覆盖，不生成读计划。
        if (start < end)
        {
            // Copy (OR) bits in between
            // 合并时另设游标，保留起止位号用于计算数据范围。
            int cur = start;
            // 起点未按八位对齐时先逐位处理首字节。
            for (; cur < end && (cur & 0x7); cur++)
            {
                // 只并入当前位，避免把裁剪范围之外的位带入回复。
                global_bitmap[cur>>3] = global_bitmap[cur>>3] | (part_bitmap[cur>>3] & (1 << (cur&7)));
            }
            // 剩余区间至少还有八位时按整字节合并。
            for (; cur <= end-8; cur += 8)
            {
                // 保留较新层的置位，同时补上本层已写入的位置。
                global_bitmap[cur>>3] = global_bitmap[cur>>3] | part_bitmap[cur>>3];
            }
            // 末尾不足一字节的部分仍需逐位限制范围。
            for (; cur < end; cur++)
            {
                // 合并尾部有效位，后续父层会据此跳过已有来源的位置。
                global_bitmap[cur>>3] = global_bitmap[cur>>3] | (part_bitmap[cur>>3] & (1 << (cur&7)));
            }
            // Add request
            // 纯位图查询到此已有结果，不需要再读取任何数据。
            if (cur_op->req.rw.len)
            {
                // 同层首尾贡献之间合成一次读，中间多读的数据在组装时按来源筛掉。
                chain_reads.push_back((osd_chain_read_t){
                    // 保留原链层号，以便从紧凑计划反查状态和角色缓冲。
                    .chain_pos = chain_pos,
                    // 数据子操作要访问实际贡献这一段的镜像。
                    .inode = op_data->read_chain[chain_pos],
                    // 起点换算为相对条带基址的字节偏移。
                    .offset = start*bs_bitmap_granularity,
                    // 读长度包含首尾之间的所有粒度，包括中间空洞。
                    .len = (end-start)*bs_bitmap_granularity,
                });
            }
        }
    }
    // 合并位图已留在主请求中，返回值只描述待取的数据范围。
    return chain_reads;
}

// 把各层逻辑范围拆成角色读，预留重建空间后一次提交整条链的数据子操作。
int osd_t::submit_chained_read_requests(pg_t *pg, osd_op_t *cur_op)
{
    // Decide which parts of which objects we need to read based on bitmaps
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 先按子层优先规则找出需要取数的层，同时生成客户端所需的合并位图。
    auto chain_reads = collect_chained_read_requests(cur_op);
    // 每层复制对象只需一个逻辑角色，编码对象要保留全部分片位置。
    int stripe_count = (!pg || pg->scheme == POOL_SCHEME_REPLICATED ? 1 : pg->pg_size);
    // 保存实际读取层数，回调后据此找到计划末尾和角色表起点。
    op_data->chain_read_count = chain_reads.size();
    // 一次清零分配紧凑计划、全链角色表和每个角色的临时位图。
    op_data->chain_reads = (osd_chain_read_t*)calloc_or_die(
        1, sizeof(osd_chain_read_t) * chain_reads.size()
        // FIXME: Allocate only <chain_reads.size()> instead of <chain_size> stripes
        // (but it's slightly harder to handle in send_chained_read_results())
        // 角色表按原链号寻址，即使某层未参与读取也保留其位置。
        + sizeof(osd_rmw_stripe_t) * stripe_count * op_data->chain_size
        // 数据读返回的位图另存，避免改变已经确定的层覆盖关系。
        + clean_entry_bitmap_size * stripe_count * op_data->chain_size
    );
    // 越过实际计划条目后就是按层排列的角色描述区。
    osd_rmw_stripe_t *chain_stripes = (osd_rmw_stripe_t*)(
        (uint8_t*)op_data->chain_reads + sizeof(osd_chain_read_t) * op_data->chain_read_count
    );
    // Temporary buffer to not overwrite the original bitmaps used for chain construction
    // 再跨过整条链的角色描述区，得到临时位图的起始地址。
    uint8_t *current_bitmaps = (uint8_t*)chain_stripes +
        sizeof(osd_rmw_stripe_t) * stripe_count * op_data->chain_size;
    // Now process each subrequest as a separate read, including reconstruction if needed
    // Prepare reads
    // 只统计能向真实 OSD 提交的读操作，缺失输出不占回调槽。
    int n_subops = 0;
    // 数据区按字节累计，既要容纳读入内容，也要容纳重建结果。
    uint64_t read_buffer_size = 0;
    // 第一遍逐层拆分范围并核算资源，全部可读后才开始提交。
    for (int cri = 0; cri < chain_reads.size(); cri++)
    {
        // 将局部向量中的计划复制到主操作，供异步完成后使用。
        op_data->chain_reads[cri] = chain_reads[cri];
        // 当前层对象独立查询读集合，不能沿用请求镜像的副本状态。
        object_id cur_oid = { .inode = chain_reads[cri].inode, .stripe = op_data->oid.stripe };
        // FIXME: maybe introduce split_read_stripes to shorten these lines and to remove read_start=req_start
        // 以原链号定位本层角色表，跳过没有数据贡献的层也不会错位。
        osd_rmw_stripe_t *stripes = chain_stripes + chain_reads[cri].chain_pos*stripe_count;
        // 按块大小把条带内字节范围切成各数据角色自己的请求区间。
        split_stripes(pg ? pg->pg_data_size : 1, bs_block_size, chain_reads[cri].offset, chain_reads[cri].len, stripes);
        // 单逻辑角色没有请求范围时既不计子操作也不分配数据段。
        if ((!pg || pg->scheme == POOL_SCHEME_REPLICATED) && !stripes[0].req_end)
        {
            continue;
        }
        // 先以各数据角色的原始需求作为读取范围，随后按缺片情况扩展。
        for (int role = 0; role < (pg ? pg->pg_data_size : 1); role++)
        {
            // 读取起点以角色自身的块首为基准。
            stripes[role].read_start = stripes[role].req_start;
            // 未触及的角色结束位置为零，除非后面需要它参与恢复。
            stripes[role].read_end = stripes[role].req_end;
        }
        // Take the state on every attempt: check_corrupted_chained() compares it with the current one
        // 每次尝试都保存当时的对象状态，失败后可识别并发更新造成的变化。
        osd_num_t *cur_set = pg
            ? get_object_osd_set(*pg, cur_oid, &op_data->chain_states[chain_reads[cri].chain_pos])
            : &this->osd_num;
        // PG 带有额外状态时不能假定每个对象都能按当前布局完整读取。
        if (pg && pg->state != PG_ACTIVE)
        {
            // 编码池可通过扩展其他角色的范围来恢复缺失数据。
            if (pg->scheme != POOL_SCHEME_REPLICATED)
            {
                // 若凑不齐恢复所需的可用分片，本层无法提供请求内容。
                if (extend_missing_stripes(stripes, cur_set, pg->pg_data_size, pg->pg_size) < 0)
                {
                    // 尚未提交数据读，可以直接丢弃各层计划及临时位图。
                    free(op_data->chain_reads);
                    // 使主请求不再引用已经释放的角色表。
                    op_data->chain_reads = NULL;
                    // 恢复来源不足按不可完成的读请求上报。
                    finish_op(cur_op, -EIO);
                    // 阻止上层继续等待子操作或组装数据。
                    return -1;
                }
                // 完成阶段逐层调用重建函数，由角色缺失标志决定实际恢复范围。
                op_data->flags |= OP_DATA_DEGRADED;
            }
            else
            {
                // 复制池只检查此次计划对应层的对象状态。
                auto cur_state = op_data->chain_states[chain_reads[cri].chain_pos];
                // 明确标为不完整的复制对象不能用其他链层的数据冒充。
                if (cur_state && (cur_state->state & OBJ_INCOMPLETE))
                {
                    // 在尚未发出任何数据读时撤销整条链的计划。
                    free(op_data->chain_reads);
                    // 清理计划指针后再交给公共完成路径。
                    op_data->chain_reads = NULL;
                    // 本层没有可用的完整副本，向请求方返回 I/O 错误。
                    finish_op(cur_op, -EIO);
                    // 主操作已经结束，无需进入提交阶段。
                    return -1;
                }
            }
        }
        // 本地读或复制池每个有效层只向一个副本取数。
        if (!pg || pg->scheme == POOL_SCHEME_REPLICATED)
        {
            // 为本层唯一的数据读预留一次完成通知。
            n_subops++;
            // 仅为该层裁剪后的连续字节区间预留数据空间。
            read_buffer_size += stripes[0].read_end - stripes[0].read_start;
        }
        else
        {
            // 编码池把扩读的校验角色和缺失数据角色一并纳入空间计算。
            for (int role = 0; role < pg->pg_size; role++)
            {
                // 有读取需求且存在目标 OSD 的角色才会真正发出子操作。
                if (stripes[role].read_end > 0 && cur_set[role] != 0)
                    n_subops++;
                // 缺失角色虽无法发读，也要给解码输出留出相同范围的空间。
                if (stripes[role].read_end > 0)
                    // 按角色内实际读取区间累计字节，包含为恢复扩大的部分。
                    read_buffer_size += stripes[role].read_end - stripes[role].read_start;
            }
        }
    }
    // 重试路径应已释放旧数据区，不能直接覆盖其所有权指针。
    assert(!cur_op->buf);
    // 用主请求持有对齐的数据区，保证回复向量在计划释放后仍可引用。
    cur_op->buf = memalign_or_die(MEM_ALIGNMENT, read_buffer_size);
    // 游标指向尚未分配给任何角色的首字节。
    void *cur_buf = cur_op->buf;
    // 第二遍按与容量统计相同的层和角色顺序切分数据区。
    for (int cri = 0; cri < chain_reads.size(); cri++)
    {
        // 沿用第一遍规划的角色范围和缺失状态。
        osd_rmw_stripe_t *stripes = chain_stripes + chain_reads[cri].chain_pos*stripe_count;
        // 遍历所有可能参与读入或重建的角色。
        for (int role = 0; role < stripe_count; role++)
        {
            // 不参与本轮读取的角色不占用数据缓冲。
            if (stripes[role].read_end > 0)
            {
                // 缓冲首字节对应角色内的 read_start，组装时需扣除该偏移。
                stripes[role].read_buf = cur_buf;
                // 每个角色单独接收随数据返回的位图，不覆盖选层时的原始位图。
                stripes[role].bmp_buf = current_bitmaps + (chain_reads[cri].chain_pos*stripe_count + role)*clean_entry_bitmap_size;
                // 跳过本角色的完整读取长度，下一角色从紧邻位置开始。
                cur_buf = (uint8_t*)cur_buf + stripes[role].read_end - stripes[role].read_start;
            }
        }
    }
    // Submit all reads
    // 不同镜像层可有不同版本，关闭公共子操作间的统一版本比较。
    op_data->flags |= OP_DATA_SKIP_VER_CHECK;
    // 位图回调已全部结束，现在可以回收其子操作数组。
    free_op_subops(op_data);
    // 数据阶段单独累计完成数，不能混入位图批次的结果。
    op_data->done = op_data->errors = 0;
    // 提交前公布整批目标数量，回调据此判断何时恢复主读。
    op_data->n_subops = n_subops;
    // 纯位图读或没有任何层贡献数据时无需创建读子操作。
    if (!n_subops)
    {
        // 上层会直接组装位图或全零数据，不必等待回调。
        return 0;
    }
    // 为所有层需要实际发送的读分配一份连续子操作数组。
    op_data->subops = new osd_op_t[n_subops];
    // 已提交数量同时是下一层可用的首个数组下标。
    int cur_subops = 0;
    // 最后一遍按层提交，每层使用自己的目标版本和读集合。
    for (int cri = 0; cri < chain_reads.size(); cri++)
    {
        // 取回已经绑定数据缓冲与临时位图的角色描述。
        osd_rmw_stripe_t *stripes = chain_stripes + chain_reads[cri].chain_pos*stripe_count;
        // 与第一遍计数保持一致，跳过没有请求范围的单角色层。
        if ((!pg || pg->scheme == POOL_SCHEME_REPLICATED) && !stripes[0].req_end)
        {
            continue;
        }
        // 版本覆盖表按层对象查询，键中使用未附加角色号的条带基址。
        object_id cur_oid = { .inode = chain_reads[cri].inode, .stripe = op_data->oid.stripe };
        // 默认读取版本上限为最大值，本地无 PG 时直接沿用。
        uint64_t target_ver = UINT64_MAX;
        // 有 PG 才能检查并发更新期间保存的可读版本。
        if (pg)
        {
            // 提交数据前重新查询当前层的版本限制。
            auto vo_it = pg->ver_override.find(cur_oid);
            // 存在指定版本时限制读取上限，否则仍取最新版本。
            target_ver = vo_it != pg->ver_override.end() ? vo_it->second : UINT64_MAX;
        }
        // 使用本轮规划时保存的对象状态选择实际读目标。
        auto cur_state = op_data->chain_states[chain_reads[cri].chain_pos];
        // 无 PG 时读本机，带额外状态且有对象记录时用专用读集合，否则用 PG 当前集合。
        osd_num_t *cur_set = (!pg ? &this->osd_num : (pg->state != PG_ACTIVE && cur_state ? cur_state->read_target.data() : pg->cur_set.data()));
        // 负值表示尚未指定单副本读取位置，编码池按各角色范围提交。
        int zero_read = -1;
        // 复制对象只读逻辑角色零，但需要决定实际访问哪个副本槽位。
        if (!pg || pg->scheme == POOL_SCHEME_REPLICATED)
        {
            // 扫描副本集合，查找可以优先使用的本机位置。
            for (int role = 0; role < (pg ? pg->pg_size : 1); role++)
                // 先采用首个槽位，此处未过滤零目标，遇到本机时再替换。
                if (cur_set[role] == this->osd_num || zero_read == -1)
                    // 保存集合下标，批量提交函数再取出对应 OSD 编号。
                    zero_read = role;
        }
        // 从已用槽位之后提交本层读，把实际发出的子操作数累计给下一层。
        cur_subops += submit_primary_subop_batch(SUBMIT_READ, chain_reads[cri].inode, target_ver, stripes, cur_set, cur_op, cur_subops, zero_read);
    }
    // 回调等待数必须与最终发出的读一致，否则无法正确判断整批完成。
    assert(cur_subops == n_subops);
    // 这里只表示提交阶段结束，数据是否到齐由主读状态机判断。
    return 0;
}

// 按层核对读错误与对象缺失，排除并发删除后再更新对应副本的损坏状态。
void osd_t::check_corrupted_chained(pg_t *pg, osd_op_t *cur_op)
{
    // 判断并发写入和更新对象状态都需要仍由本机管理的 PG。
    assert(pg);
    // 本轮计划保留了各层实际读取的 OSD 和完成时写回的错误标志。
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 复制层检查一个逻辑角色，编码层还需检查参与恢复的其他分片。
    int stripe_count = (pg->scheme == POOL_SCHEME_REPLICATED ? 1 : pg->pg_size);
    // 按实际计划条数越过紧凑数组，定位按原链号存放的角色表。
    osd_rmw_stripe_t *chain_stripes = (osd_rmw_stripe_t*)(
        (uint8_t*)op_data->chain_reads + sizeof(osd_chain_read_t) * op_data->chain_read_count
    );
    // 只复查本轮实际计划读取的层，逐层独立判断是否需要标坏。
    for (int cri = 0; cri < op_data->chain_read_count; cri++)
    {
        // 写队列和对象状态按当前层的完整对象号查询。
        object_id cur_oid = { .inode = op_data->chain_reads[cri].inode, .stripe = op_data->oid.stripe };
        // 用原链位置找到这层的读结果，不能按紧凑计划下标直接寻址。
        osd_rmw_stripe_t *stripes = chain_stripes + op_data->chain_reads[cri].chain_pos*stripe_count;
        // 分别记录是否有读错误、是否有缺失，以及有范围的角色是否全都缺失。
        bool corrupted = false, enoent = false, all_enoent = true;
        // 检查本层全部角色，区分局部缺失和整个对象消失。
        for (int i = 0; i < stripe_count; i++)
        {
            // 公共回调把 I/O 或校验失败记录在对应角色上。
            if (stripes[i].read_error)
                // 任一角色报错都需要进一步判断本层能否标坏。
                corrupted = true;
            // 缺失标志还可能来自带版本的删除记录，需要结合读错误判断。
            if (stripes[i].not_exists)
                // 本层存在缺失报告，后续需排查并发删除。
                enoent = true;
            // 未安排读取的角色不能用来否定其余角色全部缺失。
            else if (stripes[i].read_end)
                // 有读取范围却未报告缺失，不能再按整层消失处理。
                all_enoent = false;
        }
        // 只有读失败与缺失同时出现时，才需要判断是否应抑制损坏标记。
        if (corrupted && enoent)
        {
            // As in continue_primary_read(): ENOENT while a write or delete runs on the object,
            // or from every part read of a clean object, means it was deleted under the read,
            // not that a copy is lost. Don't mark it; the retry reads the bitmaps again
            // 另取当前状态，保留提交时的旧状态供稍后比较。
            pg_osd_set_state_t *cur_state = NULL;
            // 异步读取期间对象可能已被其他请求删除或改变布局。
            get_object_osd_set(*pg, cur_oid, &cur_state);
            // 写队列仍有该对象，或全部报告缺失且当前无特殊状态时，暂不判坏。
            if (pg->write_queue.find(cur_oid) != pg->write_queue.end() || all_enoent && !cur_state)
                // 保留整笔重试机会，让新的位图反映并发操作后的覆盖情况。
                corrupted = false;
        }
        // 排除可解释的缺失后，仍有错误才修改 PG 中的对象记录。
        if (corrupted)
        {
            // 传入提交时的状态和实际读角色，状态已变化时下层跳过旧判断，且不接管状态引用。
            mark_object_corrupted(*pg, cur_oid, op_data->chain_states[op_data->chain_reads[cri].chain_pos], stripes, false);
        }
    }
}

// 恢复缺失数据，按每个粒度的最近有效层串接回复，并可附带来源层号。
void osd_t::send_chained_read_results(pg_t *pg, osd_op_t *cur_op)
{
    // 数据子操作已经汇总成功，仍可使用原始位图和每层的角色缓冲。
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 层间跨度包含编码校验角色，复制对象则只有一个逻辑角色。
    int stripe_count = (!pg || pg->scheme == POOL_SCHEME_REPLICATED ? 1 : pg->pg_size);
    // 跳过紧凑读计划，从后面的全链角色表取得数据地址。
    osd_rmw_stripe_t *chain_stripes = (osd_rmw_stripe_t*)(
        (uint8_t*)op_data->chain_reads + sizeof(osd_chain_read_t) * op_data->chain_read_count
    );
    // Reconstruct parts if needed
    // 只有规划时进入编码池降级路径才需要尝试恢复数据。
    if (op_data->flags & OP_DATA_DEGRADED)
    {
        // 各层编码相互独立，逐层使用本轮读到的角色恢复缺片。
        for (int cri = 0; cri < op_data->chain_read_count; cri++)
        {
            // Reconstruct missing stripes
            // 按原链号选取本层数据输入、临时位图和预留的恢复输出。
            osd_rmw_stripe_t *stripes = chain_stripes + op_data->chain_reads[cri].chain_pos*stripe_count;
            // 异或池从其他角色还原标为缺失且有读取范围的分片。
            if (pg->scheme == POOL_SCHEME_XOR)
            {
                // 重建结果写入预留缓冲，稍后可像普通读结果一样引用。
                reconstruct_stripes_xor(stripes, pg->pg_size, clean_entry_bitmap_size);
            }
            // 通用纠删码根据数据角色数选择解码输入。
            else if (pg->scheme == POOL_SCHEME_EC)
            {
                // 按本池的角色总数、数据角色数和位图宽度恢复本层缺片。
                reconstruct_stripes_ec(stripes, pg->pg_size, pg->pg_data_size, clean_entry_bitmap_size);
            }
        }
    }
    // Send bitmap
    // 回复引用主请求持有的合并位图，释放分层计划不会使它失效。
    cur_op->bitmap = op_data->stripes[0].bmp_buf;
    // 只向客户端返回数据角色的位图字节，校验角色不占逻辑地址空间。
    cur_op->reply.rw.bitmap_len = (pg ? pg->pg_data_size : 1) * clean_entry_bitmap_size;
    // 根据完整链长确定每个来源层号需要一、二或四个字节。
    size_t key_index_bytes = osd_op_rw_t::chain_info_bytes(op_data->chain_size);
    // 客户端显式要求来源信息时才把层号数组计入回复位图区。
    if (cur_op->req.rw.flags & OSD_OP_RETURN_CHAIN)
    {
        // 每个请求粒度附一个层号，零长度查询不增加来源字节。
        cur_op->reply.rw.bitmap_len += key_index_bytes * (cur_op->req.rw.len / bs_bitmap_granularity);
    }
    // And finally compose the result
    // 仅累计已加入回复向量的数据字节，位图和层号不计入读长度。
    uint64_t sent = 0;
    // 分别保留待输出段的来源层号和当前粒度查到的层号。
    uint32_t prev_pos = 0, pos = 0;
    // 先按空洞初始化，首个有效粒度会建立实际来源段。
    bool prev_set = false;
    // 将绝对字节偏移折算为当前条带内的首个位号。
    uint32_t start = (uint32_t)((cur_op->req.rw.offset - op_data->oid.stripe) / bs_bitmap_granularity);
    // prev 始终指向当前尚未输出的连续段起点。
    uint32_t prev = start;
    // 以位图粒度计算请求的右侧开区间边界。
    uint32_t end = prev + (uint32_t)(cur_op->req.rw.len/bs_bitmap_granularity);
    // 从请求起点开始逐位确定最新有效来源。
    uint32_t cur = prev;
    // 额外访问一次结束位置，用它结算最后一段而不再读取位图。
    while (cur <= end)
    {
        // 默认当前粒度是空洞，只有某层置位才能改变这一判断。
        bool has_bit = false;
        // 结束哨兵没有对应数据，不能访问其位图或来源数组。
        if (cur < end)
        {
            // 从请求镜像逐层向父镜像查找，首个置位的层拥有最终数据。
            for (pos = 0; pos < (uint32_t)op_data->chain_size; pos++)
            {
                // 先按全层跨度定位位图，再以条带内位号选取字节和位。
                has_bit = (((uint8_t*)op_data->snapshot_bitmaps)[pos*stripe_count*clean_entry_bitmap_size + cur/8] >> (cur%8)) & 1;
                // 命中后父层的同一位置已被覆盖，无需继续查找。
                if (has_bit)
                {
                    // 入口分配了来源数组时，为客户端记录该粒度对应的层号。
                    if (op_data->chain_info)
                    {
                        // 来源数组从请求首粒度开始编号，不能直接使用条带内位号。
                        uint32_t rel_cur = cur - start;
                        // 至多 256 层时零起算的来源号可装入一个字节。
                        if (key_index_bytes == 1)
                            // 将最近有效层写入当前请求粒度对应的单字节槽。
                            ((uint8_t*)op_data->chain_info)[rel_cur] = pos;
                        // 更长但不超过 65536 层的链使用双字节索引。
                        else if (key_index_bytes == 2)
                            // 按双字节步长写入，保持与客户端解析宽度一致。
                            ((uint16_t*)op_data->chain_info)[rel_cur] = pos;
                        else
                            // 超过双字节可表示的层数时保留完整的四字节层号。
                            ((uint32_t*)op_data->chain_info)[rel_cur] = pos;
                    }
                    // 当前位的来源已经确定，保留 pos 供连续段比较。
                    break;
                }
            }
        }
        // 空洞状态或来源层切换时输出上一段，到达末尾也必须结算。
        if (has_bit != prev_set || pos != prev_pos || cur == end)
        {
            // 首位切换和零长度查询可能形成空段，不向回复添加空向量。
            if (cur > prev)
            {
                // Send buffer in parts to avoid copying
                // 整条链都未覆盖上一段时，用共享零缓冲补齐逻辑读长度。
                if (!prev_set)
                {
                    // 空洞超出零缓冲容量时反复引用整块，直到余量可以一次容纳。
                    while ((cur-prev) > zero_buffer_size/bs_bitmap_granularity)
                    {
                        // 共用同一段零数据，避免为长空洞另行分配内存。
                        cur_op->iov.push_back(zero_buffer, zero_buffer_size);
                        // 按整块零缓冲的字节数增加已组装长度。
                        sent += zero_buffer_size;
                        // 段游标以位为单位，推进前将零缓冲字节数换算成粒度数。
                        prev += zero_buffer_size/bs_bitmap_granularity;
                    }
                    // 最后一段只引用剩余空洞所需的零字节。
                    cur_op->iov.push_back(zero_buffer, (cur-prev)*bs_bitmap_granularity);
                    // 计入空洞尾段，使全零读也能按请求长度完成。
                    sent += (cur-prev)*bs_bitmap_granularity;
                }
                else
                {
                    // 使用上一段的来源层，当前位可能已经切换到另一层。
                    osd_rmw_stripe_t *stripes = chain_stripes + prev_pos*stripe_count;
                    // 同一层的连续段可能跨越多个数据角色，逐块添加向量。
                    while (cur > prev)
                    {
                        // 将段起点换成条带内字节位置，再按块大小确定数据角色。
                        uint32_t role = prev*bs_bitmap_granularity/bs_block_size;
                        // 扣除前面角色占用的字节，得到当前块内起点。
                        uint32_t role_start = prev*bs_bitmap_granularity - role*bs_block_size;
                        // 暂以整段终点计算块内结束位置，跨块时还需裁剪。
                        uint32_t role_end = cur*bs_bitmap_granularity - role*bs_block_size;
                        // 角色缓冲各自独立，单个向量不能越过当前块尾。
                        if (role_end > bs_block_size)
                            // 本次只输出到块末，剩余部分在下一轮选择新角色。
                            role_end = bs_block_size;
                        // 位图选中的角色必须已有读入或重建完成的数据区。
                        assert(stripes[role].read_buf);
                        // 最终输出范围必须完全落在此前为该角色规划的读区间内。
                        assert(role_start >= stripes[role].read_start && role_end <= stripes[role].read_end);
                        // 从实际读取起点计算缓冲内偏移，只引用属于这一层的有效字节。
                        cur_op->iov.push_back(
                            (uint8_t*)stripes[role].read_buf + (role_start - stripes[role].read_start),
                            role_end - role_start
                        );
                        // 将本角色实际加入向量的字节数计入数据回复长度。
                        sent += role_end - role_start;
                        // 按刚输出的粒度数推进，跨块时下一轮从新角色起点继续。
                        prev += (role_end - role_start)/bs_bitmap_granularity;
                    }
                }
            }
            // 旧段已经结算，当前位成为下一段的起点。
            prev = cur;
            // 记住新段来源，后续同层粒度可合并为一段。
            prev_pos = pos;
            // 保留新段是否有数据，以便结算时选择读缓冲或零缓冲。
            prev_set = has_bit;
        }
        // 每轮前进一个位图粒度，越过结束哨兵后退出。
        cur++;
    }
    // 数据段与补零段之和必须恰好覆盖客户端请求的全部字节。
    assert(sent == cur_op->req.rw.len);
    // 回复向量已直接引用主请求数据区或共享零缓冲，可以释放分层计划。
    free(op_data->chain_reads);
    // 清除计划指针，实际数据和回复位图继续由主请求持有。
    op_data->chain_reads = NULL;
}
