// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "osd_primary.h"
#include "allocator.h"

// read: read directly or read paired stripe(s), reconstruct, return
// write: read paired stripe(s), reconstruct, modify, calculate parity, write
//
// nuance: take care to read the same version from paired stripes!
// to do so, we remember "last readable" version until a write request completes
// and we postpone other write requests to the same stripe until completion of previous ones
//
// sync: sync peers, get unstable versions, stabilize them

// 为主操作定位对象和 PG，校验请求后建立跨回调使用的上下文，失败时已结束请求。
bool osd_t::prepare_primary_rw(osd_op_t *cur_op)
{
    // PG number is calculated from the offset
    // Our EC scheme stores data in fixed chunks equal to (K*block size)
    // K = (pg_size-parity_chunks) in case of EC/XOR, or 1 for replicated pools
    // 从镜像编号中取出池号，后续条带布局和路由都以这个池为准。
    pool_id_t pool_id = INODE_POOL(cur_op->req.rw.inode);
    // Note: We read pool config here, so we must NOT change it when PGs are active
    // 使用状态客户端已经加载的池配置解释请求中的逻辑偏移。
    auto pool_cfg_it = st_cli->pool_config.find(pool_id);
    // 本机还不知道该池的布局，无法把请求分配给正确的 PG。
    if (pool_cfg_it == st_cli->pool_config.end())
    {
        // Pool config is not loaded yet
        // 让客户端稍后重新定位，调用者收到 false 后不得再次完成请求。
        finish_op(cur_op, -EPIPE);
        return false;
    }
    auto & pool_cfg = pool_cfg_it->second;
    // 多副本保存同一份数据，纠删池只有扣除校验块后的角色贡献逻辑容量。
    uint64_t pg_data_size = (pool_cfg.scheme == POOL_SCHEME_REPLICATED ? 1 : pool_cfg.pg_size-pool_cfg.parity_chunks);
    // 一个对象覆盖的逻辑字节数等于每块字节数乘数据角色数。
    uint64_t pg_block_size = bs_block_size * pg_data_size;
    // 用镜像编号和整条带起点组成对象键，供版本表和写队列共同索引。
    object_id oid = {
        .inode = cur_op->req.rw.inode,
        // oid.stripe = starting offset of the parity stripe
        // 将请求的绝对字节偏移向下对齐到所在条带的开头。
        .stripe = (cur_op->req.rw.offset/pg_block_size)*pg_block_size,
    };
    // 路由只采用已生效的 PG 数，避免提前使用尚未应用的布局。
    auto pg_count = pool_cfg.applied_pg_count;
    // PG 数为零时映射尚不可用，也不能直接做取模运算。
    if (!pg_count)
    {
        // Pool config is not loaded yet
        // 以可重试的路由错误结束，不为这次请求占用 PG。
        finish_op(cur_op, -EPIPE);
        return false;
    }
    // 按已生效的 PG 条带跨度分组并轮转分配，协议中的 PG 编号从 1 开始。
    pg_num_t pg_num = (oid.stripe/pool_cfg.applied_pg_stripe_size) % pg_count + 1; // like map_to_pg()
    // 同一 PG 编号可出现在不同池中，必须用池号和 PG 号联合查找。
    auto pg_it = pgs.find({ .pool_id = pool_id, .pg_num = pg_num });
    // 本地没有该 PG 或它已离线时，仍需判断是否允许直接读取本地副本。
    if (pg_it == pgs.end() || pg_it->second.state == PG_OFFLINE)
    {
        // Check for a local replicated read from secondary OSD
        // 只有复制池的读请求可以借助本机保存的 PG 锁状态通过这道检查。
        auto lock_it = cur_op->req.hdr.opcode == OSD_OP_READ && pool_cfg.scheme == POOL_SCHEME_REPLICATED
            ? pg_locks.find({ .pool_id = pool_id, .pg_num = pg_num })
            : pg_locks.end();
        // 锁记录必须恰为活动状态，最多额外带有掉线成员可能遗留副本的标志。
        if (lock_it == pg_locks.end() || lock_it->second.state != PG_ACTIVE && lock_it->second.state != (PG_ACTIVE|PG_LEFT_ON_DEAD))
        {
            // FIXME: Change EPIPE to something else
            // 缺少允许本地读取的状态依据时退回客户端重新选择目标。
            finish_op(cur_op, -EPIPE);
            return false;
        }
    }
    // 已有且未离线的 PG 必须包含活动位，不能借用上面的副本读例外。
    else if (!(pg_it->second.state & PG_ACTIVE))
    {
        // This OSD is not primary for this PG or the PG is inactive
        // FIXME: Allow reads from PGs degraded under pg_minsize, but don't allow writes
        // 尚未恢复服务的 PG 不接收本次主操作。
        finish_op(cur_op, -EPIPE);
        return false;
    }
    // Check against the stripe start: offset+len and stripe+pg_block_size can
    // both wrap around for offsets near UINT64_MAX
    // 转成条带内字节偏移，后面用剩余容量检查长度以避免绝对地址相加溢出。
    uint64_t rel_offset = cur_op->req.rw.offset - oid.stripe;
    // 请求必须落在一个对象内，起点和长度都须为位图粒度的整数倍。
    if (rel_offset >= pg_block_size || cur_op->req.rw.len > pg_block_size - rel_offset ||
        (cur_op->req.rw.offset % bs_bitmap_granularity) != 0 ||
        (cur_op->req.rw.len % bs_bitmap_granularity) != 0)
    {
        // 跨条带或未对齐的请求不能按当前布局拆分。
        finish_op(cur_op, -EINVAL);
        return false;
    }
    // 开启权限控制后只检查外部连接，本机内部发起的操作跳过握手身份检查。
    if (use_perms && cur_op->client_id != SELF_CLIENT)
    {
        // 取出该连接握手时确认的对端类别和用户信息。
        osd_client_t *cl = msgr.clients.at(cur_op->client_id);
        // 其他 OSD 的身份只允许相应的节点间操作，不能借此发起主操作。
        if (cl->hs_result.peer_is_osd)
        {
            // OSDs are not allowed to execute "primary" operations
            // 在访问镜像前拒绝不符合主操作身份要求的连接。
            finish_op(cur_op, -EPERM);
            return false;
        }
        // 管理员免查镜像权限，普通用户必须有身份记录，除读以外均按写权限检查。
        if (!cl->hs_result.peer_is_admin &&
            (!cl->user_info || !st_cli->check_image_perm(cl->user_info, cur_op->req.rw.inode, (cur_op->req.hdr.opcode != OSD_OP_READ))))
        {
            // 权限不足时不再读取父链或分配数据缓冲。
            finish_op(cur_op, -EPERM);
            return false;
        }
    }
    // 巡检自行安排分片，复制池共用一个数据描述符，纠删池为每个角色留一个。
    int stripe_count = (cur_op->req.hdr.opcode == OSD_OP_SCRUB ? 0 :
        (pool_cfg.scheme == POOL_SCHEME_REPLICATED ? 1 : pg_it->second.pg_size));
    // 初值零表示走普通读，找到同池父项后才把起始镜像也计入层数。
    int chain_size = 0;
    // 来源层号是附加回复数据，未请求时不占用位图后的空间。
    int chain_info_len = 0;
    // 只有携带非零元数据修订号的读请求才尝试由 OSD 合并同池快照。
    if (cur_op->req.hdr.opcode == OSD_OP_READ && cur_op->req.rw.meta_revision > 0)
    {
        // Chained read
        // FIXME: Introduce an explicit opcode for chained reads
        // 从客户端当前读取的镜像开始查找父链。
        auto inode_it = st_cli->inode_config.find(cur_op->req.rw.inode);
        // 起始镜像不存在或修订号不同都意味着无法按客户端看到的元数据解释父链。
        if (inode_it == st_cli->inode_config.end() ||
            inode_it->second.mod_revision != cur_op->req.rw.meta_revision)
        {
            // Client view of the metadata differs from OSD's view
            // Operation can't be completed correctly, client should retry later
            // An inode the OSD has never heard of is the same situation, and the read
            // arrives from the network, so it cannot be assumed to name a known one
            // 结束这次读取，等客户端重试时重新核对元数据。
            finish_op(cur_op, -EPIPE);
            return false;
        }
        // Find parents from the same pool. Optimized reads only work within pools
        // 逐层统计同池父项，遇到未知配置、链尾或跨池边界就停止向上查找。
        while (inode_it != st_cli->inode_config.end() &&
            inode_it->second.parent_id &&
            INODE_POOL(inode_it->second.parent_id) == pool_cfg.id)
        {
            // Check for loops - FIXME check it in etcd_state_client
            // 直接回到起点、自指或遍历长度超过现有配置规模等情况均按异常父链拒绝。
            if (inode_it->second.parent_id == cur_op->req.rw.inode ||
                inode_it->second.parent_id == inode_it->second.num ||
                chain_size > st_cli->inode_config.size() ||
                chain_size > UINT32_MAX)
            {
                printf("Inode %ju from pool %u has too many parents, returning EINVAL in response to read\n",
                    INODE_NO_POOL(cur_op->req.rw.inode), INODE_POOL(cur_op->req.rw.inode));
                // 父链结构异常时返回参数错误，避免继续沿环路计数。
                finish_op(cur_op, -EINVAL);
                return false;
            }
            // 先计入已知的父编号，即使下次查不到它的配置也保留这一层。
            chain_size++;
            // 查找父镜像的配置，以判断它是否还有同池父层。
            inode_it = st_cli->inode_config.find(inode_it->second.parent_id);
        }
        // 没有同池父项时保持零层，后面直接按单对象读取。
        if (chain_size)
        {
            // Add the original inode
            // 把请求镜像放在第零层，最终层数包含它和所有已计数的父项。
            chain_size++;
            // 请求返回来源时，每个位图粒度保存一个按链长选择宽度的层号。
            chain_info_len = (cur_op->req.rw.flags & OSD_OP_RETURN_CHAIN
                ? osd_op_rw_t::chain_info_bytes(chain_size) * (cur_op->req.rw.len / bs_bitmap_granularity)
                : 0);
        }
    }
    // 没有本地 PG 时不能解引用查找结果，复制读也无需逐角色缺失表。
    uint64_t carve_pg_size = pg_it == pgs.end() ? 0 : pg_it->second.pg_size;
    // 将主操作、角色描述符和逐层临时数据放入同一块清零内存，完成时统一释放。
    osd_primary_op_data_t *op_data = (osd_primary_op_data_t*)calloc_or_die(
        // Allocate:
        // - op_data
        1, sizeof(osd_primary_op_data_t) +
        // - stripes
        stripe_count * sizeof(osd_rmw_stripe_t) +
        // 每层都要保存镜像编号、对象状态和各角色的位图，纠删池另存缺失标志。
        chain_size * (
            // - copy of the chain
            sizeof(inode_t) +
            // - object states for every chain item
            sizeof(void*) +
            // - bitmap buffers for chained read
            stripe_count * clean_entry_bitmap_size +
            // - 'missing' flags for chained reads
            (pool_cfg.scheme == POOL_SCHEME_REPLICATED ? 0 : carve_pg_size)
        )
    );
    // 从固定上下文末尾开始依次划分变长数组。
    void *data_buf = (uint8_t*)op_data + sizeof(osd_primary_op_data_t);
    // 记住按生效布局算出的 PG 编号，供后续阶段定位请求。
    op_data->pg_num = pg_num;
    // 查不到 PG 的本地副本读保留空指针，已有条目则沿用该条目。
    op_data->pg = pg_it == pgs.end() ? NULL : &pg_it->second;
    // 保存不带角色位的对象键，提交分片时再附加具体角色。
    op_data->oid = oid;
    // 第一段变长空间交给条带拆分和后续读写规划共用。
    op_data->stripes = (osd_rmw_stripe_t*)data_buf;
    // 后续按描述符数量遍历，复制池不会按副本数重复划分数据。
    op_data->stripe_count = stripe_count;
    // 只有实际分配了来源索引的读请求才会改写这个指针。
    op_data->chain_info = NULL;
    // 跳过角色数组，剩余空间按快照层数划分。
    data_buf = (uint8_t*)data_buf + sizeof(osd_rmw_stripe_t) * stripe_count;
    // 将上下文挂到原请求上，异步回调重入时复用本次准备结果。
    cur_op->op_data = op_data;
    // 巡检另行选择要检查的副本，不在这里拆分客户端数据区间。
    if (cur_op->req.hdr.opcode != OSD_OP_SCRUB)
    {
        // 按单块字节数把条带内请求拆成各数据角色的起止区间。
        split_stripes(pg_data_size, bs_block_size, (uint32_t)(cur_op->req.rw.offset - oid.stripe), cur_op->req.rw.len, op_data->stripes);
        // Resulting bitmaps have to survive op_data and be freed with the op itself
        // 首次准备应当尚未绑定回复位图，避免覆盖已有缓冲的所有权。
        assert(!cur_op->bitmap_buf);
        // 回复位图和来源层号随原请求保留到发送结束，不能放进提前释放的上下文。
        cur_op->bitmap_buf = (uint8_t*)calloc_or_die(1, clean_entry_bitmap_size*stripe_count + chain_info_len);
        uint8_t *buf = cur_op->bitmap_buf;
        // 按角色顺序安排位图，使所有数据角色的位图可以连续发送。
        for (int i = 0; i < stripe_count; i++)
        {
            // 分片读和重建直接写入该角色对应的位图区域。
            op_data->stripes[i].bmp_buf = buf;
            // 每个角色占用一份完整块位图，偏移按字节推进。
            buf += clean_entry_bitmap_size;
            // 最后一个数据角色之后紧接来源表，校验角色的位图排在表后。
            if (i == pg_data_size-1 && chain_info_len)
            {
                // 结果拼接时通过这个地址写入每个请求粒度所属的层号。
                op_data->chain_info = buf;
                // 跳过整张来源表，防止后续校验位图覆盖回复内容。
                buf += chain_info_len;
            }
        }
    }
    // 读状态机以这个层数决定是否转交快照链处理。
    op_data->chain_size = chain_size;
    // 只有同池父链存在时才使用角色数组后的逐层临时区。
    if (chain_size > 0)
    {
        // 保存本次读取采用的镜像编号序列，后续回调按层号访问。
        op_data->read_chain = (inode_t*)data_buf;
        data_buf = (uint8_t*)data_buf + sizeof(inode_t) * chain_size;
        // 每层独立记录对象所在的状态集合，同一偏移在不同镜像上可能有不同位置。
        op_data->chain_states = (pg_osd_set_state_t**)data_buf;
        data_buf = (uint8_t*)data_buf + sizeof(pg_osd_set_state_t*) * chain_size;
        // 按层再按角色存原始位图，供选择来源时与合并后的回复位图区分。
        op_data->snapshot_bitmaps = data_buf;
        // 每层有一整组角色位图，跨过全部层后才是缺失标志区。
        data_buf = (uint8_t*)data_buf + chain_size * stripe_count * clean_entry_bitmap_size;
        // 纠删链读用每层每角色一个字节标明哪些位图需要重建。
        op_data->missing_flags = (uint8_t*)data_buf;
        // 复制池没有独立校验角色，因此这段空间长度为零。
        data_buf = (uint8_t*)data_buf + chain_size * (pool_cfg.scheme == POOL_SCHEME_REPLICATED ? 0 : pg_it->second.pg_size);
        // Copy chain
        // 来源索引从零开始，越靠前的层对重叠数据拥有越高优先级。
        int chain_num = 0;
        // 先记录用户正在读取的镜像，查找有效数据时优先检查它。
        op_data->read_chain[chain_num] = cur_op->req.rw.inode;
        // 起始层的对象位置留待收集位图请求时确定。
        op_data->chain_states[chain_num] = NULL;
        chain_num++;
        // 从起点重新沿父指针走一遍，把第一遍计数的链实际写入数组。
        auto inode_it = st_cli->inode_config.find(cur_op->req.rw.inode);
        // 只复制仍在本池且不回到请求镜像的父编号，跨池部分由客户端接续。
        while (inode_it != st_cli->inode_config.end() && inode_it->second.parent_id &&
            INODE_POOL(inode_it->second.parent_id) == pool_cfg.id &&
            // Check for loops
            inode_it->second.parent_id != cur_op->req.rw.inode)
        {
            // 将当前父编号放入下一层，保持从子镜像到祖先的读取顺序。
            op_data->read_chain[chain_num] = inode_it->second.parent_id;
            // 各层分别查对象状态，不能沿用子镜像的读目标。
            op_data->chain_states[chain_num] = NULL;
            // 父配置缺失时，已写入的父编号仍保留，下一轮停止遍历。
            inode_it = st_cli->inode_config.find(inode_it->second.parent_id);
            chain_num++;
        }
    }
    // 只有持有本地 PG 条目的请求才参与该 PG 的在途计数。
    if (op_data->pg)
    {
        // 在异步工作开始前占用 PG，最终由 finish_op 对应调用 rm_inflight。
        op_data->pg->inflight++;
    }
    // 准备成功后调用者可以提交子请求，此时尚未读取数据。
    return true;
}

// 查出对象当前可选的读取位置，同时交回对应的共享状态，引用由调用者按需持有。
osd_num_t* osd_t::get_object_osd_set(pg_t &pg, object_id &oid, pg_osd_set_state_t **object_state)
{
    // PG 没有这些特殊对象分类时，直接使用当前成员集合即可。
    if (!(pg.state & (PG_HAS_INCOMPLETE | PG_HAS_DEGRADED | PG_HAS_MISPLACED | PG_HAS_INCONSISTENT | PG_HAS_TOMB)))
    {
        // 空状态表示无需借用对象专属的位置表。
        *object_state = NULL;
        // 返回 PG 自身持有的成员数组，调用者无需复制或释放它。
        return pg.cur_set.data();
    }
    // 先查副本内容存在分歧的对象，取其单独计算的候选位置。
    auto st_it = pg.inconsistent_objects.find(oid);
    // 命中后把状态和读目标一起交回，供读完成时核对状态是否已变化。
    if (st_it != pg.inconsistent_objects.end())
    {
        *object_state = st_it->second;
        // 读取候选来自状态条目的筛选结果，不能直接遍历全部已知位置。
        return st_it->second->read_target.data();
    }
    // 不完整对象可能缺少足够的恢复角色，调用者还需判断请求能否满足。
    st_it = pg.incomplete_objects.find(oid);
    // 保留不完整状态，让复制读能在提交前直接报错。
    if (st_it != pg.incomplete_objects.end())
    {
        *object_state = st_it->second;
        // 纠删读仍可依据这张位置表判断所需数据角色是否可用。
        return st_it->second->read_target.data();
    }
    // 降级对象的实际可用位置可能少于 PG 当前成员。
    st_it = pg.degraded_objects.find(oid);
    // 命中降级记录时沿用已筛选的位置，避免选择缺失的副本。
    if (st_it != pg.degraded_objects.end())
    {
        *object_state = st_it->second;
        return st_it->second->read_target.data();
    }
    // 错位对象仍可能需要从目标集合之外的旧位置读取。
    st_it = pg.misplaced_objects.find(oid);
    // 用对象的实际位置覆盖 PG 默认布局，直到迁移收尾。
    if (st_it != pg.misplaced_objects.end())
    {
        *object_state = st_it->second;
        return st_it->second->read_target.data();
    }
    // 最后检查已登记删除的对象，读取方据此把该层视为空。
    st_it = pg.tomb_objects.find(oid);
    // 将墓碑状态一并返回，避免读取方把残留副本当作有效数据。
    if (st_it != pg.tomb_objects.end())
    {
        *object_state = st_it->second;
        return st_it->second->read_target.data();
    }
    // PG 虽有异常对象，但当前对象未命中任何索引，恢复默认读目标。
    *object_state = NULL;
    return pg.cur_set.data();
}

// Finish a read and continue the operation queued behind it. A read that hit a
// raw ENOENT from a racing write/delete joins the write_queue and keeps its
// entry as the queue head while it retries, so its finish must drain the queue
// the same way a write or a delete does
// 收尾普通读，并在它曾排队重试且已成为队首时交接同对象的下一项操作。
void osd_t::finish_read_op(osd_op_t *cur_op, int64_t retval)
{
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 普通直读通常没有后继，只有实际移除队首时才记录接班请求。
    osd_op_t *next_op = NULL;
    // 无本地 PG 的副本读没有可操作的对象写队列。
    if (op_data && op_data->pg)
    {
        // 写队列按对象键分组，查出此对象当前排在最前面的操作。
        auto next_it = op_data->pg->write_queue.find(op_data->oid);
        // 只有当前读取确实占据队首时才可出队，不能移除并发的写或删除。
        if (next_it != op_data->pg->write_queue.end() && next_it->second == cur_op)
        {
            // 删除当前项的同时保留指向后继的迭代器。
            op_data->pg->write_queue.erase(next_it++);
            // 后继仍属于相同对象才需要由本次完成事件唤醒。
            if (next_it != op_data->pg->write_queue.end() && next_it->first == op_data->oid)
                // 在释放当前操作上下文之前保存后继请求指针。
                next_op = next_it->second;
        }
    }
    // 先释放当前读持有的状态和 PG 引用，再回调本机请求或排入网络发送队列。
    finish_op(cur_op, retval);
    // 没有同对象后继时，本次读取的队列责任到此结束。
    if (next_op)
        // 按后继操作码恢复读、写、删除或墓碑清理各自的状态机。
        pg_continue_queued_op(next_op);
}

// 从首次读取、子请求完成或对象队列唤醒处继续，最终组装数据、位图和版本。
void osd_t::continue_primary_read(osd_op_t *cur_op)
{
    // 仅首次进入时准备请求，准备失败已经应答，异步重入则沿用原有上下文。
    if (!cur_op->op_data && !prepare_primary_rw(cur_op))
    {
        return;
    }
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 没有本地 PG 条目的复制读仍可从本机块存储取数。
    pg_t *pg = op_data->pg;
    // 有同池父层时让链读状态机解释阶段号，避免与普通读的恢复点混用。
    if (op_data->chain_size)
    {
        // 先按层读取位图，再从每个粒度最靠近子镜像的有效层拼出结果。
        continue_chained_read(cur_op);
        return;
    }
    // 阶段 1 检查是否仍需等待已提交的读批次。
    if (op_data->st == 1)
        goto resume_1;
    // 最后一个子请求把阶段推进到 2，此时可以汇总结果。
    else if (op_data->st == 2)
        goto resume_2;
    // 阶段 3 表示先前遇到并发修改，轮到本读后重新规划所有角色。
    else if (op_data->st == 3)
        goto resume_3;
resume_0:
    // 每次重新发起读取都先撤销上次尝试准备的回复长度。
    cur_op->reply.rw.bitmap_len = 0;
    {
        // OP_DATA_DEGRADED may be left from a previous degraded attempt, and
        // OP_DATA_ENOENT_OK is decided again below from the current object state
        // 当前目标集合可能已经变化，需重新决定是否重建以及能否容忍缺失。
        op_data->flags &= ~(uint32_t)(OP_DATA_DEGRADED | OP_DATA_ENOENT_OK);
        // Counters of the previous attempt must not leak into the retry verdict
        // 清除上一批完成数、失败数、断连数和错误码，防止旧结果触发本轮收尾。
        op_data->done = op_data->errors = op_data->drops = op_data->errcode = 0;
        // 本轮实际版本仍待子请求返回，不能沿用失败批次的版本。
        op_data->fact_ver = 0;
        // 零字节请求仍要返回整个对象的数据位图。
        if (cur_op->req.rw.len == 0)
        {
            // len=0 => bitmap read
            // 逐个请求数据角色的位图，无本地 PG 时只需一个复制角色。
            for (int role = 0; role < (pg ? pg->pg_data_size : 1); role++)
            {
                // 位图查询从块首发起，不依赖原请求落在块内的具体位置。
                op_data->stripes[role].read_start = 0;
                // 用特殊终点保留该角色的读任务，提交时会转换为零字节数据读。
                op_data->stripes[role].read_end = UINT32_MAX;
            }
        }
        else
        {
            // 普通数据读先按客户端需要的范围规划，缺片时再扩大辅助读区间。
            for (int role = 0; role < (pg ? pg->pg_data_size : 1); role++)
            {
                // 复制每个角色内的字节起点，原始请求区间留给最后裁剪回复。
                op_data->stripes[role].read_start = op_data->stripes[role].req_start;
                // 终点为零的角色没有直接请求的数据。
                op_data->stripes[role].read_end = op_data->stripes[role].req_end;
            }
        }
        // Determine version
        // 持有 PG 时才能查询并发写留下的可读版本和对象专属位置。
        if (pg)
        {
            // 查找正在更新的对象是否暂时限定了各角色可读取的版本。
            auto vo_it = pg->ver_override.find(op_data->oid);
            // 有覆盖记录就按指定版本读，否则用最大值请求最新可读版本。
            op_data->target_ver = vo_it != pg->ver_override.end() ? vo_it->second : UINT64_MAX;
            // The state entry may be unregistered and freed while our legs are
            // in flight (a cleanup or recovery completing), so pin it
            // 保留上轮持有的状态指针，只有目标发生变化才需要转移引用。
            pg_osd_set_state_t *old_state = op_data->object_state;
            // 每轮按对象当前分类重新选择读位置，恢复或清理可能已经改变副本布局。
            op_data->prev_set = get_object_osd_set(*pg, op_data->oid, &op_data->object_state);
            // 同一状态重复重试时复用已有引用，避免每轮增加一次计数。
            if (op_data->object_state != old_state)
            {
                // 上轮借用了专属位置表时先解除对旧状态的占用。
                if (old_state)
                    // 旧状态若已无对象且无其他使用者，可在此从字典回收。
                    deref_object_state(*pg, &old_state, true);
                // 使用 PG 默认集合时没有额外的对象状态需要保留。
                if (op_data->object_state)
                    // 让异步读期间即使对象被移出分类索引，读目标数组仍然存活。
                    op_data->object_state->ref_count++;
            }
        }
        else
        {
            // 无 PG 的本地复制读没有版本覆盖表，直接请求最新版本。
            op_data->target_ver = UINT64_MAX;
            // 将本机编号作为唯一读目标传给公共子请求提交逻辑。
            op_data->prev_set = &this->osd_num;
        }
        // 未登记特殊状态的对象可能从未写过，允许底层报告不存在。
        if (!op_data->object_state)
        {
            // 子请求处理器据此把原始缺失转换成零数据和零版本。
            op_data->flags |= OP_DATA_ENOENT_OK;
        }
        // 已登记墓碑足以说明对象逻辑上为空，无须向可能残留旧数据的位置发读。
        if (op_data->object_state && (op_data->object_state->state & OBJ_TOMB))
        {
            // Tombstone - reply with zeros
            // 进入零填充分支前不能仍持有上一轮的读缓冲。
            assert(!cur_op->buf);
            // 只为实际请求的数据范围留空间，纯位图查询不分配分片数据段。
            cur_op->buf = alloc_read_buffer(op_data->stripes, pg ? pg->pg_data_size : 1, 0);
            // 逐角色填充本次需要返回的数据，跳过未请求的区域。
            for (int role = 0; role < op_data->stripe_count; role++)
            {
                osd_rmw_stripe_t *st = &op_data->stripes[role];
                // 只有已分配且长度为正的数据段才能写零。
                if (st->read_buf && st->read_start < st->read_end)
                    // 按角色内的实际字节长度生成删除后的读取结果。
                    memset(st->read_buf, 0, st->read_end - st->read_start);
            }
            // 此处直接命中 PG 墓碑，内部实际版本和对外读版本都置零。
            op_data->fact_ver = 0;
            cur_op->reply.rw.version = 0;
            // 回复只包含数据角色的位图，校验角色不会发送给客户端。
            cur_op->reply.rw.bitmap_len = (pg ? pg->pg_data_size : 1) * clean_entry_bitmap_size;
            // 从第一份数据位图开始提供连续的位图区域。
            cur_op->bitmap = op_data->stripes[0].bmp_buf;
            // 把已填零的请求区间挂到发送向量，长度仍等于客户端请求的字节数。
            cur_op->iov.push_back(cur_op->buf, cur_op->req.rw.len);
            // 墓碑命中按成功读取收尾，同时交接可能等待的同对象操作。
            finish_read_op(cur_op, cur_op->req.rw.len);
            return;
        }
        // 本地副本读、纯活动 PG 和复制池无需先扩大纠删恢复范围。
        else if (!pg || pg->state == PG_ACTIVE || pg->scheme == POOL_SCHEME_REPLICATED)
        {
            // Fast happy-path
            // 复制对象已标为不完整时没有足够的可用副本，不能把它当成空洞。
            if (pg && pg->scheme == POOL_SCHEME_REPLICATED &&
                op_data->object_state && (op_data->object_state->state & OBJ_INCOMPLETE))
            {
                // 在分配读缓冲和下发子请求之前报告数据不可读。
                finish_read_op(cur_op, -EIO);
                return;
            }
            assert(!cur_op->buf);
            // 各数据角色按请求顺序共用连续缓冲，成功后可以整段发送。
            cur_op->buf = alloc_read_buffer(op_data->stripes, pg ? pg->pg_data_size : 1, 0);
            // 携带本轮版本和位置提交读取，公共逻辑还会为复制读选择一个可用目标。
            submit_primary_subops(SUBMIT_RMW_READ, op_data->target_ver, op_data->prev_set, cur_op);
        }
        else
        {
            // 请求涉及缺失数据角色时扩读其他角色，凑不够数据角色数就无法重建。
            if (extend_missing_stripes(op_data->stripes, op_data->prev_set, pg->pg_data_size, pg->pg_size) < 0)
            {
                // 恢复所需分片不足，立即结束本次读并释放队首。
                finish_read_op(cur_op, -EIO);
                return;
            }
            // Submit reads
            // 标记本轮需要经过重建和区间裁剪路径，避免发出辅助读取的数据。
            op_data->flags |= OP_DATA_DEGRADED;
            assert(!cur_op->buf);
            // 按全部角色安排缓冲，为校验分片和待恢复的数据分片留出位置。
            cur_op->buf = alloc_read_buffer(op_data->stripes, pg->pg_size, 0);
            // 按扩展后的范围读取可用分片，所有角色沿用同一个目标版本。
            submit_primary_subops(SUBMIT_RMW_READ, op_data->target_ver, op_data->prev_set, cur_op);
        }
    }
resume_1:
    // 有已提交的子请求就等待整批回调，没有可用目标时直接检查提交阶段留下的错误。
    if (op_data->n_subops > 0)
    {
        // 保存等待阶段，最后一个子请求收齐时将其递增到结果处理阶段。
        op_data->st = 1;
        return;
    }
resume_2:
    // 批次中只要有失败，就先判断能否重新选择副本，不能发送部分成功的数据。
    if (op_data->errors > 0)
    {
        // 读期间 PG 已停止时旧位置表不再可靠，不能据此判断副本损坏。
        if (pg && !(pg->state & PG_ACTIVE))
        {
            // The PG stopped under the read: peering rebuilds the object states, so
            // don't judge the copies by the stale ones. The client repeats the read
            // 把重新定位交给客户端，避免在失效的 PG 上继续重试。
            finish_read_op(cur_op, -EPIPE);
            return;
        }
        // 仅有 PG 且出现读介质或校验错误时才尝试排队或调整对象位置。
        if (pg && (op_data->errcode == -EIO || op_data->errcode == -EDOM))
        {
            // A raw -ENOENT behind the -EIO means a copy was removed while the read
            // was in flight - a delete or a cleanup beat it. A read racing a delete
            // legally sees both "before" and "after", so this is not corruption: join
            // the write_queue behind the running write/delete to this object and
            // retry when it's done. The queue holds the in-flight head operation, so
            // a queue entry that isn't this read is exactly "an op is running here"
            // 汇总错误码可能已经变成 EIO，仍要从角色记录辨认底层缺失。
            int enoent = 0;
            // 检查每个角色是否带有不存在标志，找到一处即可判断是否要等待并发操作。
            for (int role = 0; role < op_data->stripe_count; role++)
            {
                // 该角色的读结果表明数据不存在，可能与并发删除有关。
                if (op_data->stripes[role].not_exists)
                {
                    enoent = 1;
                    break;
                }
            }
            // 查同一对象是否已有正在执行的队首操作。
            auto wq_it = pg->write_queue.find(op_data->oid);
            // 缺失与另一项队首操作同时出现时才排队，已经轮到本读时不能再排到自己后面。
            if (enoent && wq_it != pg->write_queue.end() && wq_it->second != cur_op)
            {
                // 丢弃此次不完整的读数据，等待期间保留请求上下文和原始区间。
                free(cur_op->buf);
                // 清空缓冲指针，下一次读取可以重新分配。
                cur_op->buf = NULL;
                // Retry in resume_3 after waiting
                // 被前序操作唤醒后先清理旧分片状态，再重新选择版本和位置。
                op_data->st = 3;
                // 把本读排到同对象现有操作之后，暂不向客户端应答。
                pg->write_queue.emplace(op_data->oid, cur_op);
                return;
            }
            // I/O or checksum error. We hold the state pinned, so the swap may
            // transfer the pin to the new state directly
            // 保留更新前的状态身份，用它判断本轮处理是否找到了新的读取条件。
            pg_osd_set_state_t *prev_state = op_data->object_state;
            // 根据各角色实际读取的 OSD 和错误更新位置，并把当前引用转给新状态。
            op_data->object_state = mark_object_corrupted(*pg, op_data->oid, op_data->object_state, op_data->stripes, true);
            // 只有状态发生替换才重新发读，避免在同一位置集合上反复失败。
            if (op_data->object_state != prev_state)
            {
                // 新位置可能需要不同的辅助读范围，旧缓冲不能直接沿用。
                free(cur_op->buf);
                cur_op->buf = NULL;
                // Retry
                // 无须等待队列，直接从角色清理阶段重试。
                goto resume_3;
            }
        }
        // 无可用恢复分支或对象状态未变时，把本批次选出的错误返回给上游。
        finish_read_op(cur_op, op_data->errcode);
        return;
    }
    // 回复使用子请求实际读到的版本，不能把请求最新版本的哨兵值发回去。
    cur_op->reply.rw.version = op_data->fact_ver;
    // 位图长度按数据角色数乘单块位图字节数计算。
    cur_op->reply.rw.bitmap_len = (pg ? pg->pg_data_size : 1) * clean_entry_bitmap_size;
    // 回复引用请求自有缓冲中的第一份位图，释放操作上下文不会使其失效。
    cur_op->bitmap = op_data->stripes[0].bmp_buf;
    // 经过扩读规划的请求需要先恢复缺片，再从较大的读取范围裁出原请求。
    if (op_data->flags & OP_DATA_DEGRADED)
    {
        // Reconstruct missing stripes
        osd_rmw_stripe_t *stripes = op_data->stripes;
        // 单校验异或布局使用对应的恢复算法。
        if (pg->scheme == POOL_SCHEME_XOR)
        {
            // 由其余角色恢复缺失片及其位图。
            reconstruct_stripes_xor(stripes, pg->pg_size, clean_entry_bitmap_size);
        }
        // 通用纠删布局还要提供数据角色数以确定解码参数。
        else if (pg->scheme == POOL_SCHEME_EC)
        {
            // 按当前 PG 的编码宽度和数据宽度重建所需分片。
            reconstruct_stripes_ec(stripes, pg->pg_size, pg->pg_data_size, clean_entry_bitmap_size);
        }
        // 按逻辑角色顺序组织发送向量，使客户端收到的字节顺序与原请求一致。
        for (int role = 0; role < pg->pg_size; role++)
        {
            // 只发送原请求覆盖的角色，辅助读取的校验块和其他数据块留在本机。
            if (stripes[role].req_end != 0)
            {
                // Send buffer in parts to avoid copying
                // 从扩读缓冲中跳过请求前的字节，按原始起止位置截取有效片段。
                cur_op->iov.push_back(
                    (uint8_t*)stripes[role].read_buf + (stripes[role].req_start - stripes[role].read_start),
                    stripes[role].req_end - stripes[role].req_start
                );
            }
        }
    }
    else
    {
        // 未扩读时各角色数据已连续排列，可直接发送请求长度的整段缓冲。
        cur_op->iov.push_back(cur_op->buf, cur_op->req.rw.len);
    }
    // 数据向量和位图均已就绪，以成功读取的字节数完成并推进对象队列。
    finish_read_op(cur_op, cur_op->req.rw.len);
    return;
resume_3:
    // Reset stripes except req_start/req_end, bmp_buf and roles (from prepare_primary_rw)
    // 排队唤醒和更换副本共用此处，逐角色清理上轮尝试产生的临时信息。
    for (int role = 0; role < op_data->stripe_count; role++)
    {
        osd_rmw_stripe_t *st = &op_data->stripes[role];
        // 上轮数据缓冲已经释放，不能保留指向其中的分片地址。
        st->read_buf = st->write_buf = NULL;
        // 撤销扩读和临时写区间，保留准备阶段拆出的原始请求范围。
        st->read_start = st->read_end = st->write_start = st->write_end = 0;
        // 下一轮应按新的位置和返回值重新判断缺片、读错和不存在。
        st->missing = st->read_error = st->not_exists = false;
    }
    // 回到读取规划入口，重新查询版本覆盖和对象状态。
    goto resume_0;
}

// 在对象状态仍与调用者观察的一致时修改位置集合，并按需转移异步操作持有的引用。
pg_osd_set_state_t *osd_t::mark_object(pg_t & pg, object_id oid, pg_osd_set_state_t *prev_object_state, bool ref,
    std::function<int(pg_osd_set_t & new_set)> calc_set)
{
    pg_osd_set_state_t *object_state = NULL;
    // 重新查出对象的当前状态，核对异步读写期间是否已有其他操作完成更新。
    get_object_osd_set(pg, oid, &object_state);
    // 旧状态已被替换时跳过本次标记，避免用过时的读写结果覆盖新布局。
    if (prev_object_state != object_state)
    {
        // Object state changed in between by a parallel I/O operation, skip marking as failed
        // 只有调用者持有状态引用时才需要把它迁移到当前条目。
        if (ref)
        {
            // 释放调用者原来持有的旧位置集合。
            deref_object_state(pg, &prev_object_state, ref);
            // 对象若已恢复默认布局，就没有新状态需要继续占用。
            if (object_state)
                // 保留新状态直到调用方结束或再次更换目标。
                object_state->ref_count++;
        }
        // 返回新观察到的状态，让调用方决定是否按它重试。
        return object_state;
    }
    // 在独立副本上计算位置变化，避免就地修改其他对象共享的字典键。
    pg_osd_set_t new_set;
    // 已有专属状态时以完整位置记录为基础，保留过期和损坏等标志。
    if (object_state)
    {
        // 复制所有已知位置，读目标数组可能已经过滤掉部分副本。
        new_set = object_state->osd_set;
    }
    else
    {
        // 普通对象没有独立记录，从 PG 当前成员构造可供标记的位置集合。
        for (int i = 0; i < pg.cur_set.size(); i++)
        {
            // 编号零表示该槽位没有 OSD，不能计作已有副本。
            if (!pg.cur_set[i])
            {
                // A hole in cur_set is an absent OSD, not a copy: counting it as one
                // would mask degradation and leave a corrupted object in no state map
                continue;
            }
            // 为每个实际存在的成员建立一条角色与节点的对应关系。
            new_set.push_back((pg_obj_loc_t){
                // 所有复制位置都保存角色零，纠删角色由成员数组下标确定。
                .role = (pg.scheme == POOL_SCHEME_REPLICATED ? 0 : (uint64_t)i),
                .osd_num = pg.cur_set[i],
            });
        }
    }
    // 让读错误、部分写或巡检各自的规则计算位置变更数量。
    int changes = calc_set(new_set);
    // 未发现新变化时保留原条目和引用，避免无意义地重建状态。
    if (!changes)
    {
        // No chunks newly marked as corrupted - object is already marked or moved
        return object_state;
    }
    // 保存移除旧分类前的 PG 标志，稍后只报告完整替换产生的净变化。
    int old_pg_state = pg.state;
    // 保留旧条目的地址，直到新条目确定后再判断能否回收。
    pg_osd_set_state_t *old_state = object_state;
    // 普通对象没有旧分类索引需要解除。
    if (object_state)
    {
        // 暂不报告中间状态，先从旧分类解绑并调整计数。
        remove_object_from_state(oid, &object_state, pg, false);
    }
    // Insert object into the new state and retry
    // 按修改后的完整位置集合重新分类，必要时触发 PG 状态上报和恢复。
    object_state = add_object_to_set(pg, oid, new_set, old_pg_state, 2);
    // NULL means the object became clean
    // 调用方要求持有引用且对象仍有特殊状态时，先占用新条目。
    if (ref && object_state)
    {
        // 保证调用方取得的新位置表可以跨越下一次异步等待。
        object_state->ref_count++;
    }
    // Free the old state only now: callers detect the swap by comparing pointers,
    // and a new state allocated at the freed address would look like no change
    // 新状态分配完再释放旧状态，防止地址复用让调用者误判状态没有变化。
    deref_object_state(pg, &old_state, ref);
    // 空指针表示已恢复默认布局，非空指针指向重新分类后的共享状态。
    return object_state;
}

// 按实际读到的角色和节点修正副本位置，区分已不存在、读取损坏和重新读成功。
pg_osd_set_state_t *osd_t::mark_object_corrupted(pg_t & pg, object_id oid,
    pg_osd_set_state_t *prev_object_state, osd_rmw_stripe_t *stripes, bool ref)
{
    // 由公共更新逻辑核对原状态，再把本轮各分片的读取结果应用到位置副本。
    return mark_object(pg, oid, prev_object_state, ref, [stripes](pg_osd_set_t & new_set)
    {
        // Mark object chunk(s) as corrupted
        // 只有位置或错误标志确实改变时才要求重新分类。
        int changes = 0;
        // 逐个检查已知副本，同一角色可能在多个 OSD 上留下位置。
        for (auto chunk_it = new_set.begin(); chunk_it != new_set.end(); )
        {
            auto & chunk = *chunk_it;
            // 只评价该角色本轮真正访问的节点，不能连带标记未读取的其他副本。
            if (stripes[chunk.role].osd_num == chunk.osd_num)
            {
                // 已确认不存在的位置应从候选集合移除，优先于一般读错标记。
                if (stripes[chunk.role].not_exists)
                {
                    changes++;
                    // 去掉本次未找到的那份副本，让后续按剩余位置重新计算可用性。
                    new_set.erase(chunk_it, chunk_it+1);
                    continue;
                }
                // 本轮读错且位置尚非单独的损坏状态时，记录这次失败。
                if (stripes[chunk.role].read_error && chunk.loc_bad != LOC_CORRUPTED)
                {
                    changes++;
                    // 将该位置归为损坏，重算读取目标时会优先避开它。
                    chunk.loc_bad = LOC_CORRUPTED;
                }
                // 只有实际参与读取、没有缺片且没有读错的位置才能解除既有损坏标志。
                else if (!stripes[chunk.role].read_error &&
                    stripes[chunk.role].read_end > 0 && !stripes[chunk.role].missing &&
                    (chunk.loc_bad & LOC_CORRUPTED))
                {
                    changes++;
                    // 清除损坏位时保留该位置可能仍有的其他状态。
                    chunk.loc_bad &= ~LOC_CORRUPTED;
                }
            }
            // 未删除的位置检查完毕后继续查看下一份副本。
            chunk_it++;
        }
        // 交回变化数量，零表示公共逻辑可以沿用原状态。
        return changes;
    });
}

// Mark the object as partially updated (probably due to a ENOSPC)
// 复制写部分成功后按每个节点的返回长度标出新旧副本，供后续读取和恢复选择。
pg_osd_set_state_t *osd_t::mark_partial_write(pg_t & pg, osd_op_t *cur_op)
{
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // 写状态机持有对象引用，位置集合替换时一并转移到新状态。
    return mark_object(pg, op_data->oid, op_data->object_state, true, [&](pg_osd_set_t & new_set)
    {
        // Mark object chunk(s) as outdated
        int changes = 0;
        // 复制池共用角色零，用其实际写入字节数判断是否覆盖了整个块。
        bool full = op_data->stripes[0].write_end - op_data->stripes[0].write_start == bs_block_size;
        // 全块覆盖可同时消除损坏和分歧，局部写成功只能消除过期标记。
        uint32_t cured = full ? LOC_OUTDATED|LOC_CORRUPTED|LOC_INCONSISTENT : LOC_OUTDATED;
        // 先核对旧集合中的每个位置是否收到了本次新版本。
        for (auto & chunk: new_set)
        {
            // 没有匹配的成功回复时该位置不能被视为已更新。
            bool success = false;
            // 在刚完成的写批次中按 OSD 编号查找对应结果。
            for (int i = 0; i < op_data->n_subops; i++)
            {
                // 目标节点吻合且返回值恰好等于请求字节数才算完整写入。
                if (op_data->subops[i].osd_num == chunk.osd_num &&
                    op_data->subops[i].reply.hdr.retval == op_data->subops[i].req.sec_rw.len)
                {
                    // 找到成功写入的节点后，无须再检查其他子请求。
                    success = true;
                    break;
                }
            }
            // 未成功更新且尚未标为过期的旧位置不能继续供应新版本。
            if (!success && !(chunk.loc_bad & LOC_OUTDATED))
            {
                changes++;
                // 以过期状态记录该副本仍落后于本次成功的副本。
                chunk.loc_bad = LOC_OUTDATED;
            }
            // 写成功时只清除本次覆盖范围足以修复的标志。
            else if (success && (chunk.loc_bad & cured))
            {
                changes++;
                // 局部覆盖后保留未被证明已经修复的损坏或不一致信息。
                chunk.loc_bad &= ~cured;
            }
        }
        // Add OSDs which took the new version, but weren't in the set (new locations of a misplaced object)
        // 再从成功子请求反查位置集合，以补入迁移期间写到的新节点。
        for (int i = 0; i < op_data->n_subops; i++)
        {
            // 写错或短写的节点不能作为本次新增的有效副本。
            if (op_data->subops[i].reply.hdr.retval != op_data->subops[i].req.sec_rw.len)
            {
                continue;
            }
            bool found = false;
            // 检查这个成功节点是否已在旧位置集合中处理过。
            for (auto & chunk: new_set)
            {
                // 复制池各副本角色相同，按节点编号即可判定位置重复。
                if (chunk.osd_num == op_data->subops[i].osd_num)
                {
                    found = true;
                    break;
                }
            }
            // 只有首次出现在成功回复中的新位置才需要补入集合。
            if (!found)
            {
                changes++;
                // 新位置已经写入目标版本，按无错误标志的角色零副本登记。
                new_set.push_back((pg_obj_loc_t){
                    .role = 0,
                    .osd_num = op_data->subops[i].osd_num,
                    .loc_bad = 0,
                });
            }
        }
        // 由位置变化总数决定是否重新分类并更新恢复任务。
        return changes;
    });
}

// 从对象实际位置推导可读性和冗余状态，更新 PG 标志并登记需要特殊处理的对象。
pg_osd_set_state_t* osd_t::add_object_to_set(pg_t & pg, const object_id oid, const pg_osd_set_t & osd_set,
    uint64_t old_pg_state, int log_at_level)
{
    // Object state will be calculated from <osd_set>
    // 分开统计不同角色和物理副本，避免把同一纠删角色的多份拷贝当成多份恢复输入。
    uint64_t has_roles = 0, n_roles = 0, n_copies = 0, n_invalid = 0, n_outdated = 0,
        n_misplaced = 0, n_corrupted = 0, n_inconsistent = 0;
    // 逐位置排除非法和过期记录，再统计损坏、可用角色及位置偏差。
    for (auto & chunk: osd_set)
    {
        // 复制池只允许角色零，纠删角色必须落在当前 PG 宽度之内。
        if (chunk.role >= (pg.scheme == POOL_SCHEME_REPLICATED ? 1 : pg.pg_size))
        {
            // 非法角色单独计入不一致判据，不参与可读角色计数。
            n_invalid++;
        }
        // 落后于目标版本的位置不能作为当前版本的恢复来源。
        else if (chunk.loc_bad & LOC_OUTDATED)
        {
            // 即使已有足够副本，残留旧版本也会影响后面的错位分类。
            n_outdated++;
        }
        else
        {
            // 内容分歧独立计数，同一位置还可能同时带有损坏标志。
            if (chunk.loc_bad & LOC_INCONSISTENT)
            {
                n_inconsistent++;
            }
            // 损坏副本计入物理副本总数，但不贡献可用的数据角色。
            if (chunk.loc_bad & LOC_CORRUPTED)
            {
                n_corrupted++;
            }
            // 复制池只需一份未损坏的当前副本即可提供唯一的数据角色。
            else if (pg.scheme == POOL_SCHEME_REPLICATED)
            {
                // 多份复制数据仍只对应一个独立角色。
                n_roles = 1;
                int i;
                // 复制副本不绑定具体槽位，在当前成员中找到该节点即可。
                for (i = 0; i < pg.cur_set.size() && pg.cur_set[i] != chunk.osd_num; i++) {}
                // 遍历到末尾仍未找到，说明有效副本位于当前布局之外。
                if (i == pg.cur_set.size())
                {
                    n_misplaced++;
                }
            }
            else
            {
                // 纠删池按角色位图去重，同一角色的额外拷贝不会增加可恢复的数据量。
                if (!(has_roles & ((uint64_t)1 << chunk.role)))
                {
                    // 第一次遇到这个可用角色才增加独立角色数。
                    n_roles++;
                    // 记住该角色已经出现，供后续位置去重。
                    has_roles |= ((uint64_t)1 << chunk.role);
                }
                // 纠删分片必须位于本角色指定的节点，落在其他成员上仍算错位。
                if (pg.cur_set[chunk.role] != chunk.osd_num)
                {
                    n_misplaced++;
                }
            }
            // 当前版本且角色有效的位置都计入副本总数，复制池稍后再扣除损坏份数。
            n_copies++;
        }
    }
    // 对象分类和 PG 汇总标志分别生成，零对象状态表示沿用默认布局。
    uint64_t obj_state = 0;
    int pg_state_bits = 0;
    // 损坏可以与其他分类同时存在，先独立维护其对象计数。
    if (n_corrupted > 0)
    {
        // 同一对象即使有多个损坏位置，在本机也只增加一个损坏对象。
        this->corrupted_objects++;
        // PG 单独计数，以便最后一个损坏对象移除时清掉汇总标志。
        pg.corrupted_count++;
        // 在对象上保留损坏信息，后续解绑时据此回退对应计数。
        obj_state |= OBJ_CORRUPTED;
        // 将本对象的损坏情况汇入 PG 对外报告的状态。
        pg_state_bits |= PG_HAS_CORRUPTED;
    }
    // 非法角色或内容分歧优先归为不一致，不再按副本数量选择其他主分类。
    if (n_invalid > 0 || n_inconsistent > 0)
    {
        // 本机按对象累计需要判定副本一致性的记录。
        this->inconsistent_objects++;
        // 登记时将据此把对象放入不一致索引。
        obj_state |= OBJ_INCONSISTENT;
        // 让 PG 的读目标查询知道可能需要检查不一致对象。
        pg_state_bits |= PG_HAS_INCONSISTENT;
    }
    // 独立可用角色少于数据角色数时，无法保证恢复整个对象。
    else if (n_roles < pg.pg_data_size)
    {
        // 将未达到完整读取门槛的对象计入本机不完整统计。
        this->incomplete_objects++;
        // 读路径可凭该分类识别没有完整数据来源的对象。
        obj_state |= OBJ_INCOMPLETE;
        // 标明 PG 内存在未达到恢复门槛的对象。
        pg_state_bits |= PG_HAS_INCOMPLETE;
    }
    // 能恢复但冗余少于当前 PG 成员数时判为降级，复制池数好副本，纠删池数独立角色。
    else if ((pg.scheme == POOL_SCHEME_REPLICATED ? (n_copies - n_corrupted) : n_roles) < pg.pg_cursize)
    {
        // 本机恢复调度据此掌握仍需补足冗余的对象数量。
        this->degraded_objects++;
        // 让该对象进入降级索引，后续读取使用实际可用位置。
        obj_state |= OBJ_DEGRADED;
        // PG 降级标志的变化会在下面触发恢复扫描。
        pg_state_bits |= PG_HAS_DEGRADED;
    }
    // 冗余已足但仍有位置偏差或过期副本时，归入需要迁移清理的对象。
    else if (n_misplaced > 0 || n_outdated > 0)
    {
        // 将待纠正布局的对象计入本机错位统计。
        this->misplaced_objects++;
        // 保留实际位置集合，供后续迁移和旧副本清理使用。
        obj_state |= OBJ_MISPLACED;
        // PG 汇总位让后台恢复能够发现这些错位对象。
        pg_state_bits |= PG_HAS_MISPLACED;
    }
    if (this->log_level >= log_at_level)
    {
        printf("Marking object %jx:%jx ", oid.inode, oid.stripe);
        for (int i = 0, j = 0; i < object_state_bit_count; i++)
        {
            if ((obj_state & object_state_bits[i]) || object_state_bits[i] == 0 && obj_state == 0)
            {
                printf((j++) ? "+%s" : "%s", object_state_names[i]);
            }
        }
        if (pg.scheme == POOL_SCHEME_REPLICATED)
        {
            printf(": %ju copies available", n_copies);
        }
        else
        {
            printf(": %ju parts / %ju copies available", n_roles, n_copies);
        }
        if (n_invalid > 0)
        {
            printf(", %ju invalid", n_invalid);
        }
        if (n_outdated > 0)
        {
            printf(", %ju outdated", n_outdated);
        }
        if (n_misplaced > 0)
        {
            printf(", %ju misplaced", n_misplaced);
        }
        if (n_corrupted > 0)
        {
            printf(", %ju corrupted", n_corrupted);
        }
        if (n_inconsistent > 0)
        {
            printf(", %ju inconsistent", n_inconsistent);
        }
        printf("\n");
    }
    // 合并本对象产生的分类标志，保留 PG 上其他对象和运行阶段已有的状态。
    pg.state |= pg_state_bits;
    // 与替换旧条目前的状态比较，只有最终汇总结果变化才需要对外报告。
    if (pg.state != old_pg_state)
    {
        // 将新的 PG 状态交给集群状态上报路径。
        report_pg_state(pg);
        // 仅降级或错位标志发生变化时，才在这里重新调度后台恢复。
        if ((pg.state & (PG_HAS_DEGRADED | PG_HAS_MISPLACED)) !=
            (old_pg_state & (PG_HAS_DEGRADED | PG_HAS_MISPLACED)))
        {
            // 让事件循环后续进入对象恢复流程。
            peering_state = peering_state | OSD_RECOVERING;
            // 降级标志切换时需要从头检查优先恢复的降级对象。
            if ((pg.state & PG_HAS_DEGRADED) != (old_pg_state & PG_HAS_DEGRADED))
            {
                // Restart recovery from degraded objects
                // 重置恢复类别的选择进度，重新从降级任务开始。
                recovery_pick = 0;
                // 清掉上次扫描停留的 PG，避免漏过先前已扫描的组。
                recovery_last_pg[OSD_REC_DEGRADED] = {};
                // 同时清掉组内对象游标，让新出现的较小对象键也能被扫描。
                recovery_last_oid[OSD_REC_DEGRADED] = {};
            }
            // 唤醒事件循环执行后续恢复工作，此处尚未修复任何副本。
            ringloop->wakeup();
        }
    }
    // 未产生任何特殊分类时对象已能使用 PG 默认位置。
    if (!obj_state)
    {
        // Object is clean
        // 返回空状态，调用者不需要为普通对象持有字典引用。
        return NULL;
    }
    // Insert object into the new state and retry
    // 按完整位置集合复用或创建共享条目，同时建立对象分类索引和读取目标。
    return pg.add_object_to_state(oid, obj_state, osd_set);
}

// Decrement pg_osd_set_state_t's object_count and change PG state accordingly
// 将对象从原分类解绑，返回 PG 汇总标志是否改变，调用者可选择延后上报。
bool osd_t::remove_object_from_state(object_id & oid, pg_osd_set_state_t **object_state, pg_t & pg,
    bool report)
{
    // 默认布局下没有对象专属条目可移除，PG 标志也无需调整。
    if (!*object_state)
    {
        return false;
    }
    pg_osd_set_state_t *recheck_state = NULL;
    // 再查当前对象映射，防止异步操作拿着旧引用删除后来建立的状态。
    get_object_osd_set(pg, oid, &recheck_state);
    // 状态已经更换时只更新调用者的引用，不动当前对象的分类和计数。
    if (recheck_state != *object_state)
    {
        // 新映射仍指向专属状态时，先为调用者占用它。
        if (recheck_state)
            recheck_state->ref_count++;
        // 放掉旧引用，旧条目没有其他使用者时可立即回收。
        deref_object_state(pg, object_state, true);
        // 把调用者保存的指针更新为最新映射，普通对象对应空指针。
        *object_state = recheck_state;
        // 此次没有实际解绑新状态，因此不报告 PG 标志变化。
        return false;
    }
    // 单独记录 PG 汇总位是否变化，移除一个对象并不一定会清除分类位。
    bool changed = false;
    // 多张索引共用一个对象计数，解绑时最多扣减一次。
    bool erased = false;
    // 对每张分类表执行相同的身份核验、解绑和最后一项清理规则。
    auto unlink_map = [&](btree::btree_map<object_id, pg_osd_set_state_t*> & m,
        uint64_t *osd_counter, uint64_t pg_bit, bool misplaced_cond)
    {
        // 在当前分类中按完整对象键查找登记项。
        auto it = m.find(oid);
        // 未登记或已改指其他状态时不能扣减这张表的计数。
        if (it == m.end() || it->second != *object_state)
        {
            return;
        }
        // 先解除对象到共享条目的映射，后续查询不再从该分类找到它。
        m.erase(it);
        // 每移除一项就同步扣减本机对应分类的对象总数。
        (*osd_counter)--;
        // 第一次命中才减少共享条目所代表的对象数。
        if (!erased)
            (*object_state)->object_count--;
        // 记住本对象的共享计数已经扣过，后续分类不能重复扣减。
        erased = true;
        // 分类表为空时可清汇总位，但仍有待同步删除的旧副本时必须保留错位位。
        if (!m.size() && !(misplaced_cond && pg.copies_to_delete_after_sync.size()))
        {
            // 只撤销当前分类在 PG 上的标志，不影响其他异常类型。
            pg.state = pg.state & ~pg_bit;
            // 记录这次汇总状态变化，供自动同步和上报分支使用。
            changed = true;
        }
    };
    // 损坏是可叠加的独立标志，需要在主分类解绑之外单独维护。
    if ((*object_state)->state & OBJ_CORRUPTED)
    {
        // 撤销当前对象对本机损坏对象总数的贡献。
        this->corrupted_objects--;
        // 同时扣减当前 PG 内仍带损坏标志的对象数。
        pg.corrupted_count--;
        // 最后一个损坏对象离开后才能撤销 PG 的损坏标志。
        if (!pg.corrupted_count)
        {
            // 后续状态报告不再把该 PG 标为含有损坏对象。
            pg.state = pg.state & ~PG_HAS_CORRUPTED;
            changed = true;
        }
    }
    // 墓碑离开分类时还要撤销该对象尚未同步的删除记录。
    if ((*object_state)->state & OBJ_TOMB)
    {
        // Object is not a tombstone anymore so we don't care about its unsynced delete
        // 避免后续同步继续按已经失效的墓碑处理这个对象。
        pg.unsynced_deletes.erase(oid);
    }
    // 依次核对各个主分类，只有仍指向原状态的索引才会被删除。
    unlink_map(pg.inconsistent_objects, &inconsistent_objects, PG_HAS_INCONSISTENT, false);
    // 移除不完整记录后检查 PG 是否还有无法恢复完整数据的对象。
    unlink_map(pg.incomplete_objects, &incomplete_objects, PG_HAS_INCOMPLETE, false);
    // 降级索引清空时撤销相应的 PG 恢复标志。
    unlink_map(pg.degraded_objects, &degraded_objects, PG_HAS_DEGRADED, false);
    // 错位分类额外检查同步后待删的副本，清理完成前仍需保留汇总位。
    unlink_map(pg.misplaced_objects, &misplaced_objects, PG_HAS_MISPLACED, true);
    // 墓碑索引和本机墓碑计数随删除状态一起撤销。
    unlink_map(pg.tomb_objects, &tombstone_objects, PG_HAS_TOMB, false);
    // 要求被移除的状态至少带有一种可索引的主分类，单有损坏位也过不了此检查。
    if (!((*object_state)->state & (OBJ_INCONSISTENT | OBJ_INCOMPLETE | OBJ_DEGRADED | OBJ_MISPLACED | OBJ_TOMB)))
    {
        // 状态不符合分类约束时抛出内部错误，不能继续按正常解绑收尾。
        throw std::runtime_error("BUG: Invalid object state: "+std::to_string((*object_state)->state));
    }
    // 通过分类检查但未命中任何索引时，仍需补扣共享条目中的对象份额。
    if (!erased)
    {
        // The entry is not registered in any map (a corrupted-only object):
        // it still occupied a slot in the shared state entry
        (*object_state)->object_count--;
    }
    // 汇总状态变化且并非全部立即提交时，安排额外同步以覆盖旧副本清理。
    if (changed && immediate_commit != IMMEDIATE_ALL)
    {
        // Trigger double automatic sync after changing PG state when we're running with fsyncs.
        // First autosync commits all written objects and applies copies_to_delete_after_sync;
        // Second autosync commits all deletions run by the first sync.
        // Without it, rebalancing in a cluster without load may result in some small amount of
        // garbage left on "extra" OSDs of the PG, because last deletions are not synced at all.
        // FIXME: 1000% correct way is to switch PG state only after copies_to_delete_after_sync.
        // But it's much more complicated.
        // 把待同步计数推到触发阈值，即使没有新写入也能启动同步。
        unstable_write_count += autosync_writes;
        // 第一轮提交写入并执行待删副本清理，第二轮再提交这些删除。
        autosync_copies_to_delete = 2;
    }
    // 需要立即上报且 PG 标志确有变化时才发布，状态替换过程可延后到重新分类。
    if (changed && report)
    {
        // 通知集群当前 PG 已经撤销相应的对象分类标志。
        report_pg_state(pg);
    }
    // 返回的是 PG 汇总状态变化，不能据此判断是否曾删除单个索引项。
    return changed;
}

// 按需释放调用者的状态引用，只有对象和在途操作都不再使用时才回收共享条目。
void osd_t::deref_object_state(pg_t & pg, pg_osd_set_state_t **object_state, bool deref)
{
    // 先保存条目地址，清空调用者指针后仍要检查字典是否可以回收。
    pg_osd_set_state_t *st = *object_state;
    // 默认对象或已释放的引用没有额外计数需要处理。
    if (st)
    {
        // 持有引用的调用者才扣减引用数，其他调用者只检查可回收条件。
        if (deref)
        {
            // The pin goes away with the pointer, so a repeated deref is a no-op
            // 解除一次异步操作对共享位置集合的占用。
            st->ref_count--;
            // 同步清空调用者的指针，重复释放时不会再次扣减。
            *object_state = NULL;
        }
        // 既没有对象映射到这里，也没有在途操作借用读目标时才可销毁。
        if (!st->object_count && !st->ref_count)
        {
            // 共享字典以完整位置集合为键，删除后条目内的读目标数组随之失效。
            pg.state_dict.erase(st->osd_set);
            // 即使本次只检查回收条件，也不能向调用者留下失效地址。
            *object_state = NULL;
        }
    }
}

// A SYNC counts every entry of its stabilize snapshot so that deletes of those objects
// wait while it's in flight; counts are removed when it finishes. Entries are keyed by
// object with role bits stripped, so a count is just bumped per entry and released per
// entry over the same array
// 逐条登记同步快照中的待稳定版本，使同一对象的删除等到稳定化操作退出。
void osd_t::add_stabilize_refs(obj_ver_id *unstable_writes, int count)
{
    // count 按版本记录条数计算，同一对象的不同角色和副本分别占一次引用。
    for (int i = 0; i < count; i++)
    {
        // 用逻辑对象键累计在途稳定化记录，删除请求也用这个键查询。
        stabilize_refs[(object_id){
            .inode = unstable_writes[i].oid.inode,
            // 去掉分片角色位，让整对象删除能够等待所有角色的稳定化。
            .stripe = unstable_writes[i].oid.stripe & ~STRIPE_MASK,
        }].refs++;
    }
}

// 同步收尾时按原快照逐条释放引用，把不再受稳定化阻挡的删除移入待唤醒队列。
void osd_t::remove_stabilize_refs(obj_ver_id *unstable_writes, int count)
{
    // 按同步快照的原始条目遍历，保证多副本和多角色的计数逐项抵消。
    for (int i = 0; i < count; i++)
    {
        // 复用登记时的镜像编号和去角色条带键查找等待关系。
        auto it = stabilize_refs.find((object_id){
            .inode = unstable_writes[i].oid.inode,
            .stripe = unstable_writes[i].oid.stripe & ~STRIPE_MASK,
        });
        // 每条待释放记录都必须已有对应登记，缺失表示引用配对出错。
        assert(it != stabilize_refs.end());
        // 同一对象还有其他稳定化条目时继续阻挡删除，最后一条释放才可唤醒。
        if (--it->second.refs == 0)
        {
            // 只有删除实际在这里等待过，才需要安排后续恢复执行。
            if (it->second.waiting_op)
                // 先记录待唤醒操作，等当前同步请求完成并出队后再继续删除。
                delete_wakeups.push_back(it->second.waiting_op);
            // 最后一个引用已解除，后续删除不再受这份同步快照影响。
            stabilize_refs.erase(it);
        }
    }
}

// Version allocation with epoch support for writes and tombstones
// 为写入或墓碑分配高于已读版本和删除版本下限的新版本，必要时推进 PG 纪元。
void osd_t::alloc_write_ver(pg_t & pg, osd_primary_op_data_t *op_data)
{
    // 单独保存实际读到的旧版本，后面计算版本下限时不改写这份记录。
    op_data->orig_ver = op_data->fact_ver;
    // 先以读出的版本作为分配新版本的基准。
    uint64_t eff_ver = op_data->fact_ver;
    // 查找该对象尚需遵守的删除版本下限，防止重建对象时复用旧版本。
    auto dwm = pg.del_version.find(op_data->oid);
    // 只有删除记录比实际读到的版本更新时才提高分配基准。
    if (dwm != pg.del_version.end() && dwm->second.ver > eff_ver)
        eff_ver = dwm->second.ver;
    // 比较版本高位中的纪元，判断对象是否还停留在较早的 PG 纪元。
    if ((eff_ver >> (64-PG_EPOCH_BITS)) < pg.epoch)
    {
        // 进入当前纪元时从低位序号 1 开始分配。
        op_data->target_ver = ((uint64_t)pg.epoch << (64-PG_EPOCH_BITS)) | 1;
    }
    else
    {
        // 低位序号已全部用尽时，下一次加一将向纪元位进位。
        if ((eff_ver & (((uint64_t)1 << (64-PG_EPOCH_BITS)) - 1)) == (((uint64_t)1 << (64-PG_EPOCH_BITS)) - 1))
        {
            // 纪元位也已用尽时不能再安全分配递增版本。
            assert(pg.epoch != (((uint64_t)1 << PG_EPOCH_BITS)-1));
            // 更新 PG 纪元，使后续上报流程能够发现这次进位。
            pg.epoch++;
        }
        // 在有效基准上直接加一，低位溢出时版本高位随之递增。
        op_data->target_ver = eff_ver + 1;
    }
}

// Publish a bumped epoch; true means the op must park on PG_EPOCH_WAIT_STATE
// 发起尚未上报的纪元更新，并返回调用者是否仍需等待集群确认。
bool osd_t::report_epoch(pg_t & pg)
{
    // 本地纪元超过已确认值时，使用新纪元的操作还不能直接继续。
    if (pg.epoch > pg.reported_epoch)
    {
        // 只有当前纪元比已发起上报的值更大时才提交新一轮更新。
        if (pg.epoch > pg.reporting_epoch)
        {
            // FIXME: We don't have to report all changed PG states here
            // 把池号和 PG 号放入待上报集合，交给批量状态发布流程。
            this->pg_state_dirty.insert({ .pool_id = pg.pool_id, .pg_num = pg.pg_num });
            // PG 除活动位外还有其他状态时，需要把当前实际成员集合纳入历史。
            if (pg.state != PG_ACTIVE)
            {
                // Check that current OSD set is in history and/or add it there
                // 历史记录按实际存在的 OSD 编号集合比较。
                std::vector<osd_num_t> history_set;
                // 收集当前布局中仍有节点的槽位。
                for (auto peer_osd: pg.cur_set)
                    // 空槽位没有对应的存储节点，不能作为历史成员。
                    if (peer_osd != 0)
                        history_set.push_back(peer_osd);
                // 按节点编号排序，使相同成员的不同排列得到同一份历史键。
                std::sort(history_set.begin(), history_set.end());
                // 在有序历史中定位当前成员集合或它应当插入的位置。
                auto it = std::lower_bound(pg.target_history.begin(), pg.target_history.end(), history_set);
                // 历史中没有相同成员集合时才追加记录，避免重复发布。
                if (it == pg.target_history.end() || *it != history_set)
                {
                    // 保持历史集合有序，供后续二分查找复用。
                    pg.target_history.insert(it, history_set);
                    // Like in peering: otherwise the PG reconciling loop sees the old history and stops the PG
                    // 同步更新本机配置视图，避免 PG 核对流程因仍看到旧历史而停止该组。
                    st_cli->pool_config[pg.pool_id].pg_config[pg.pg_num].target_history = pg.target_history;
                }
            }
            // 记住本轮准备发布的纪元，其他等待者不必为同一纪元重复发起上报。
            pg.reporting_epoch = pg.epoch;
            // 标明历史需要随本次 PG 状态一起提交。
            pg.history_changed = true;
            // 发起状态发布，确认结果由 PG 历史变更回调接收。
            report_pg_states();
        }
        // 发布后重新比较已确认纪元，仍然落后时调用方必须保留等待状态。
        return pg.epoch > pg.reported_epoch;
    }
    // 当前纪元已被确认，调用者可继续后续的 PG 活动状态检查。
    return false;
}
