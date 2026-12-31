// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "json11/json11.hpp"

#include "osd.h"

#ifdef WITH_RDMA
#include "msgr_rdma.h"
#endif
#include "openssl_util.h"

// 把本地存储结果转换为副本协议应答，也收拢入队前被拒绝的请求。
void osd_t::secondary_op_callback(osd_op_t *op)
{
    // 读、普通写和稳定写共用版本字段，出错时也保留存储层给出的版本。
    if (op->req.hdr.opcode == OSD_OP_SEC_READ ||
        op->req.hdr.opcode == OSD_OP_SEC_WRITE ||
        op->req.hdr.opcode == OSD_OP_SEC_WRITE_STABLE)
    {
        // 主端据此核对分片版本，读到墓碑时还能得知删除发生在哪一版。
        op->reply.sec_rw.version = op->bs_op->version;
    }
    // 普通删除和写墓碑使用删除应答布局。
    else if (op->req.hdr.opcode == OSD_OP_SEC_DELETE ||
        op->req.hdr.opcode == OSD_OP_SEC_TOMBSTONE)
    {
        // 回传存储层处理后的版本，兼容由存储层分配版本的请求。
        op->reply.sec_del.version = op->bs_op->version;
    }
    // 读应答把位图长度写入头部，数据段另由发送向量描述。
    if (op->req.hdr.opcode == OSD_OP_SEC_READ)
    {
        // 零字节读也可能查询版本和位图，因此成功条件包含零。
        if (op->bs_op->retval >= 0)
            // 发送端按本机完整对象位图的字节数读取 op->bitmap。
            op->reply.sec_rw.attr_len = clean_entry_bitmap_size;
        else
            // 读失败时不让对端继续等待位图载荷。
            op->reply.sec_rw.attr_len = 0;
        // 只有实际读到数据才附加数据段，长度以返回字节数为准。
        if (op->bs_op->retval > 0)
            // 发送向量直接引用请求持有的读缓冲区，回调结束后仍要保留它。
            op->iov.push_back(op->buf, op->bs_op->retval);
    }
    // 列表结果由对象版本数组和区分各段的计数组成。
    else if (op->req.hdr.opcode == OSD_OP_SEC_LIST)
    {
        // allocated by blockstore
        // 将结果数组交给外层请求持有，发送结束后由其析构函数释放。
        op->buf = op->bs_op->buf;
        // 空列表和负错误码都没有可发送的数组元素。
        if (op->bs_op->retval > 0)
        {
            // LIST 的返回值按条计数，发送向量需要换算成字节数。
            op->iov.push_back(op->buf, op->bs_op->retval * sizeof(obj_ver_id));
        }
        // 存储层复用 version 返回数组开头的稳定版本条数。
        op->reply.sec_list.stable_count = op->bs_op->version;
        // 尾部墓碑条数与稳定前缀一起界定中间的未稳定版本区间。
        op->reply.sec_list.tombstone_count = op->bs_op->tombstone_count;
    }
    // 先保存应答值，后续定时器可能在存储操作对象销毁后才触发。
    int retval = op->bs_op->retval;
    // 协议应答所需字段已转移完毕，可以释放本次存储操作。
    delete op->bs_op;
    // 外层请求析构时要求已经解除对存储操作的引用。
    op->bs_op = NULL;
    // 仅带恢复标记且启用限速的稳定化请求延后应答，失败结果也走此分支。
    if (op->is_recovery_related() && recovery_target_sleep_us &&
        op->req.hdr.opcode == OSD_OP_SEC_STABILIZE)
    {
        // Apply pause AFTER commit. Do not apply pause to SYNC at all
        // 若尚未记录完成时间，先固定统计终点，避免把应答等待计入执行耗时。
        if (!op->tv_end.tv_sec)
        {
            // 发送层统计时会沿用这里记录的结束时间。
            clock_gettime(CLOCK_REALTIME, &op->tv_end);
        }
        // 以微秒设置一次性定时器，等待期间外层请求仍占用在途名额。
        tfd->set_timer_us(recovery_target_sleep_us, false, [this, op, retval](int timer_id)
        {
            // 到期后沿用已保存的结果完成请求，无需再次提交稳定化。
            finish_op(op, retval);
        });
    }
    else
    {
        // 其余结果立即交给统一完成路径，网络应答随后由发送队列送出。
        finish_op(op, retval);
    }
}

// 按恢复请求的操作类型选择执行前等待或直接进入副本执行路径。
void osd_t::exec_secondary(osd_op_t *op)
{
    // 恢复读、两类恢复写和恢复删除可在提交前限速，稳定化留到回调后，同步不等待。
    if (op->is_recovery_related() && recovery_target_sleep_us &&
        op->req.hdr.opcode != OSD_OP_SEC_STABILIZE && op->req.hdr.opcode != OSD_OP_SEC_SYNC)
    {
        // Apply pause BEFORE write/delete
        // 一次性定时器只保留请求，等待期间尚未创建存储操作。
        tfd->set_timer_us(recovery_target_sleep_us, false, [this, op](int timer_id)
        {
            // 重新记录执行起点，使前置等待不计入副本执行时延。
            clock_gettime(CLOCK_REALTIME, &op->tv_begin);
            // 到期后重新查找连接，再按当时的权限和 PG 状态决定能否执行。
            exec_secondary_real(op);
        });
    }
    else
    {
        // 无前置等待时保留入口记录的开始时间并直接分派。
        exec_secondary_real(op);
    }
}

// 根据对象所属池和 PG 判断请求方能否操作此副本，查询过程中不创建锁记录。
bool osd_t::sec_check_pg_lock(osd_num_t primary_osd, const object_id &oid, uint32_t flags)
{
    // 从对象 inode 的池号位确定应使用哪套分片配置。
    pool_id_t pool_id = INODE_POOL(oid.inode);
    // 先查本机已加载的池配置，后续锁豁免也依赖池状态有效。
    auto pool_cfg_it = st_cli->pool_config.find(pool_id);
    // 即使请求明确忽略 PG 锁，未知池仍不能放行。
    if (pool_cfg_it == st_cli->pool_config.end())
    {
        return false;
    }
    // 以下按同一池配置判断重分片进度、存储方案和本地读策略。
    auto & pool_cfg = pool_cfg_it->second;
    // 重分片期间拒绝依赖当前对象归属的操作，调用方据此返回 -EPIPE。
    if (pool_cfg.reshard_state)
    {
        return false;
    }
    // 全局关闭验锁或本次显式忽略锁时，池检查通过即可执行。
    if (!enable_pg_locks || (flags & OSD_OP_IGNORE_PG_LOCK))
    {
        return true;
    }
    // 仅为本地化读启用锁时，非复制池及只从主端读取的复制池都免验锁。
    if (pg_locks_localize_only && (pool_cfg.scheme != POOL_SCHEME_REPLICATED || pool_cfg.local_reads == POOL_LOCAL_READ_PRIMARY))
    {
        return true;
    }
    // 按已应用的条带跨度和 PG 数映射对象，组合池号与从 1 开始的 PG 号。
    auto ppg = (pool_pg_num_t){ .pool_id = pool_id, .pg_num = map_to_pg(oid) };
    // 先查本机作为主端管理的 PG，排除与远端主端争用同一 PG 的情况。
    auto pg_it = pgs.find(ppg);
    // 本机 PG 只要尚未离线就拒绝远端操作，包括尚未进入活跃状态的阶段。
    if (pg_it != pgs.end() && pg_it->second.state != PG_OFFLINE)
    {
        return false;
    }
    // 本机没有非离线主 PG 时，再查该副本登记的远端持锁者。
    auto lock_it = pg_locks.find(ppg);
    // 必须存在记录且主 OSD 号相同，这里不以锁内的 PG 状态决定准入。
    return lock_it != pg_locks.end() && lock_it->second.primary_osd == primary_osd;
}

// 核实连接和权限，将副本报文分派给专用处理器或转换为本地存储操作。
void osd_t::exec_secondary_real(osd_op_t *cur_op)
{
    // 用请求保存的连接编号重新定位对端，避免跨限速等待复用旧连接指针。
    auto cl_it = msgr.clients.find(cur_op->client_id);
    // 连接已消失时直接结束本次分派，不创建存储操作也不排队应答。
    if (cl_it == msgr.clients.end())
    {
        // The client is already disconnected - may happen in a timer from exec_secondary()
        return;
    }
    // 后续分别使用握手认证结果和连接上登记的 OSD 号。
    osd_client_t *cl = cl_it->second;
    // 启用权限控制后，未被握手认定为 OSD 的对端需要单独授权。
    if (use_perms && !cl->hs_result.peer_is_osd)
    {
        // Non-OSDs are not allowed to execute "secondary" operations except LIST
        // 默认拒绝，只有下面通过检查的列表请求可以继续。
        bool allowed = false;
        // 非 OSD 的管理员也只能从这里获得列表权限。
        if (cur_op->req.hdr.opcode == OSD_OP_SEC_LIST)
        {
            // 管理员列举对象时不受单个 inode 范围限制。
            if (cl->hs_result.peer_is_admin)
            {
                // Admin is allowed to execute arbitrary listings
                allowed = true;
            }
            // 普通用户必须有身份信息，且起止 inode 相同并且非零。
            else if (cl->user_info && cur_op->req.sec_list.min_inode &&
                cur_op->req.sec_list.min_inode == cur_op->req.sec_list.max_inode)
            {
                // Clients are only allowed to execute listings for readable inodes
                // 最后的 false 请求检查读权限，列举对象无需写权限。
                allowed = st_cli->check_image_perm(cl->user_info, cur_op->req.sec_list.min_inode, false);
            }
        }
        // 在区分主端列表和本地列表之前统一拦截未授权请求。
        if (!allowed)
        {
            // 此时尚未分配 bs_op，直接以权限错误结束请求。
            finish_op(cur_op, -EPERM);
            return;
        }
    }
    // 指定主端视图的列表还需校验主 PG 和查询范围，不能直接列出本地副本。
    if (cur_op->req.hdr.opcode == OSD_OP_SEC_LIST &&
        (cur_op->req.sec_list.flags & OSD_LIST_PRIMARY))
    {
        // 由主端列表状态机接管应答，本路径不再创建第二个存储请求。
        continue_primary_list(cur_op);
        return;
    }
    // 批量位图查询逐项读取元数据，返回格式与普通数据读不同。
    if (cur_op->req.hdr.opcode == OSD_OP_SEC_READ_BMP)
    {
        // 专用处理器负责替换输入缓冲区并按结果总字节数完成请求。
        exec_sec_read_bmp(cur_op);
        return;
    }
    // PG 加解锁只改变本机的主端登记表。
    else if (cur_op->req.hdr.opcode == OSD_OP_SEC_LOCK)
    {
        // 锁冲突时由专用处理器同时返回错误码和当前主端编号。
        exec_sec_lock(cur_op);
        return;
    }
    // 外层请求持有存储操作对象，正常完成和入队前拒绝都由同一回调释放。
    cur_op->bs_op = new blockstore_op_t();
    // 捕获原始网络请求，使存储完成时能填回对应的应答头和数据段。
    cur_op->bs_op->callback = [this, cur_op](blockstore_op_t* bs_op) { secondary_op_callback(cur_op); };
    // 将网络操作码转换为存储层操作码，读请求由存储层按目标版本选取数据。
    cur_op->bs_op->opcode = (cur_op->req.hdr.opcode == OSD_OP_SEC_READ ? BS_OP_READ
        // 普通写保留后续按版本稳定化或回滚的可能。
        : (cur_op->req.hdr.opcode == OSD_OP_SEC_WRITE ? BS_OP_WRITE
        // 稳定写生成无需另行标稳的版本，介质同步仍取决于提交策略。
        : (cur_op->req.hdr.opcode == OSD_OP_SEC_WRITE_STABLE ? BS_OP_WRITE_STABLE
        // SYNC 要求同步此前的修改，无需附带单个对象或版本数组。
        : (cur_op->req.hdr.opcode == OSD_OP_SEC_SYNC ? BS_OP_SYNC
        // STABILIZE 将各对象截至指定版本的写入标为稳定。
        : (cur_op->req.hdr.opcode == OSD_OP_SEC_STABILIZE ? BS_OP_STABLE
        // ROLLBACK 要求各对象退回数组中指定的稳定版本。
        : (cur_op->req.hdr.opcode == OSD_OP_SEC_ROLLBACK ? BS_OP_ROLLBACK
        // 普通删除可在旧版本回收后从索引中消失。
        : (cur_op->req.hdr.opcode == OSD_OP_SEC_DELETE ? BS_OP_DELETE
        // 墓碑保留带版本的删除记录，供后续读和 PG 对等检查识别。
        : (cur_op->req.hdr.opcode == OSD_OP_SEC_TOMBSTONE ? BS_OP_TOMBSTONE
        // 未要求主端视图的 LIST 直接查询本机存储索引。
        : (cur_op->req.hdr.opcode == OSD_OP_SEC_LIST ? BS_OP_LIST
        // 未匹配的操作码落到无效值，由存储层入队校验拒绝。
        : -1)))))))));
    // 三种数据操作共用对象、版本、字节范围和外部位图字段。
    if (cur_op->req.hdr.opcode == OSD_OP_SEC_READ ||
        cur_op->req.hdr.opcode == OSD_OP_SEC_WRITE ||
        cur_op->req.hdr.opcode == OSD_OP_SEC_WRITE_STABLE)
    {
        // 按连接登记的主 OSD 号、目标对象和本次标志核实副本访问资格。
        if (!sec_check_pg_lock(cl->in_osd_num, cur_op->req.sec_rw.oid, cur_op->req.sec_rw.flags))
        {
            // 池状态或主端归属不符时，以 -EPIPE 通知对端本次操作未提交。
            cur_op->bs_op->retval = -EPIPE;
            // 复用完成回调释放已分配的 bs_op，并为失败读清除位图长度。
            secondary_op_callback(cur_op);
            return;
        }
        // 写载荷已由接收层准备，只有读请求需要在这里分配输出空间。
        if (cur_op->req.hdr.opcode == OSD_OP_SEC_READ)
        {
            // Allocate memory for the read operation
            // 按完整位图字节数判断请求内嵌空间是否足够。
            if (clean_entry_bitmap_size > sizeof(unsigned))
                // 大位图另行分配，rmw_buf 保留供请求析构时释放的地址。
                cur_op->bitmap = cur_op->rmw_buf = malloc_or_die(clean_entry_bitmap_size);
            else
                // 小位图直接借用请求内嵌字段，避免单独分配和释放。
                cur_op->bitmap = &cur_op->bmp_data;
            // 零长度读可只取版本和位图，不需要数据缓冲区。
            if (cur_op->req.sec_rw.len > 0)
                // 按请求字节数申请满足底层 I/O 对齐要求的读缓冲区。
                cur_op->buf = memalign_or_die(MEM_ALIGNMENT, cur_op->req.sec_rw.len);
        }
        // 保留主端传来的完整对象标识，包括条带中编码的分片角色。
        cur_op->bs_op->oid = cur_op->req.sec_rw.oid;
        // 读版本零选最近稳定版，最大值选最新版，其余为版本上限，写版本零由存储层分配。
        cur_op->bs_op->version = cur_op->req.sec_rw.version;
        // 偏移从本地对象起点按字节计算，主端已完成条带拆分。
        cur_op->bs_op->offset = cur_op->req.sec_rw.offset;
        // 保留零长度语义，写请求可以只推进版本。
        cur_op->bs_op->len = cur_op->req.sec_rw.len;
        // 存储层直接读写外层请求的缓冲区，直至回调前都需保持有效。
        cur_op->bs_op->buf = (uint8_t*)cur_op->buf;
        // 请求中的属性长度决定是否让存储层读出或写入外部位图。
        if (cur_op->req.sec_rw.attr_len)
            // 读时传入刚准备的输出区，写时传入接收层填好的位图。
            cur_op->bs_op->bitmap = (uint8_t*)cur_op->bitmap;
        else
            // 未携带属性时不向存储层提供位图指针。
            cur_op->bs_op->bitmap = NULL;
#ifdef OSD_STUB
        cur_op->bs_op->retval = cur_op->bs_op->len;
#endif
    }
    // 普通删除和墓碑共用请求字段，具体删除语义由已选定的操作码区分。
    else if (cur_op->req.hdr.opcode == OSD_OP_SEC_DELETE ||
        cur_op->req.hdr.opcode == OSD_OP_SEC_TOMBSTONE)
    {
        // 删除也必须核实目标 PG 的主端归属，避免旧主端修改当前副本。
        if (!sec_check_pg_lock(cl->in_osd_num, cur_op->req.sec_del.oid, cur_op->req.sec_del.flags))
        {
            // 验锁失败时保留本地对象原状，并向主端报告 -EPIPE。
            cur_op->bs_op->retval = -EPIPE;
            // 走删除应答的公共收尾路径，不再把操作交给存储层。
            secondary_op_callback(cur_op);
            return;
        }
        // 删除作用于整个本地分片，无需传递字节区间。
        cur_op->bs_op->oid = cur_op->req.sec_del.oid;
        // 普通删除以非零版本保护更新的对象，墓碑则用该版本记录删除。
        cur_op->bs_op->version = cur_op->req.sec_del.version;
#ifdef OSD_STUB
        cur_op->bs_op->retval = 0;
#endif
    }
    // 稳定化和回滚都以对象与目标版本组成的数组为输入。
    else if (cur_op->req.hdr.opcode == OSD_OP_SEC_STABILIZE ||
        cur_op->req.hdr.opcode == OSD_OP_SEC_ROLLBACK)
    {
        // 协议长度以字节计，存储层 len 只计完整的 obj_ver_id 条目。
        cur_op->bs_op->len = cur_op->req.sec_stab.len/sizeof(obj_ver_id);
        // 直接借用请求接收区，整批操作完成前由外层请求持有。
        cur_op->bs_op->buf = (uint8_t*)cur_op->buf;
#ifdef OSD_STUB
        cur_op->bs_op->retval = 0;
#endif
        // 同一批对象可能属于不同 PG，必须逐项通过检查才能整批入队。
        for (int i = 0; i < cur_op->bs_op->len; i++)
        {
            // 用当前条目的对象标识定位 PG，整批共用请求方和锁检查标志。
            if (!sec_check_pg_lock(cl->in_osd_num, ((obj_ver_id*)cur_op->buf)[i].oid, cur_op->req.sec_stab.flags))
            {
                // 任一对象不允许访问就拒绝整批，先前通过检查的条目也尚未执行。
                cur_op->bs_op->retval = -EPIPE;
                // 将失败交给公共回调，恢复稳定化仍适用应答前等待规则。
                secondary_op_callback(cur_op);
                return;
            }
        }
    }
    // 到达这里的是查询本地存储索引的列表请求。
    else if (cur_op->req.hdr.opcode == OSD_OP_SEC_LIST)
    {
        // 此处仅拦截高于请求所报 PG 总数的编号，其他参数还由存储层检查。
        if (cur_op->req.sec_list.pg_count < cur_op->req.sec_list.list_pg)
        {
            // requested pg number is greater than total pg count
            printf("Invalid LIST request: pg count %u < pg number %u\n", cur_op->req.sec_list.pg_count, cur_op->req.sec_list.list_pg);
            // PG 编号越界属于请求参数错误，无需扫描索引。
            cur_op->bs_op->retval = -EINVAL;
            // 按空载荷的列表错误应答收尾并释放存储操作。
            secondary_op_callback(cur_op);
            return;
        }
        // 从查询下界提取池号，作为检查池配置和重分片状态的依据。
        auto pool_id = INODE_POOL(cur_op->req.sec_list.min_inode);
        // 列表无需持有主端锁，但池号必须非零、配置已加载且没有重分片。
        if (!pool_id || !sec_check_pg_lock(0, (object_id){ .inode = cur_op->req.sec_list.min_inode }, OSD_OP_IGNORE_PG_LOCK))
        {
            // Check resharding state of the pool
            // 当前无法按该池的分片布局列举对象，向发起端报告 -EPIPE。
            cur_op->bs_op->retval = -EPIPE;
            // 在访问索引前结束请求，不返回部分列表。
            secondary_op_callback(cur_op);
            return;
        }
        // 传入按字节计的 PG 条带跨度，供存储层匹配索引分片布局。
        cur_op->bs_op->pg_alignment = cur_op->req.sec_list.pg_stripe_size;
        // 保留请求方使用的 PG 总数，存储层还会核对实际分片配置。
        cur_op->bs_op->pg_count = cur_op->req.sec_list.pg_count;
        // 协议中的正常 PG 编号从 1 开始，存储接口使用从 0 开始的下标。
        cur_op->bs_op->pg_number = cur_op->req.sec_list.list_pg - 1;
        // 用起始 inode 和条带位置共同确定对象查询下界。
        cur_op->bs_op->min_oid.inode = cur_op->req.sec_list.min_inode;
        cur_op->bs_op->min_oid.stripe = cur_op->req.sec_list.min_stripe;
        // 先传递结束 inode，再决定是否需要补齐其条带上界。
        cur_op->bs_op->max_oid.inode = cur_op->req.sec_list.max_inode;
        // 只有指定结束 inode 时才解释请求中的结束条带。
        if (cur_op->req.sec_list.max_inode)
        {
            // 结束条带为零时扩展至该 inode 的最大条带值。
            cur_op->bs_op->max_oid.stripe = cur_op->req.sec_list.max_stripe
                ? cur_op->req.sec_list.max_stripe : UINT64_MAX;
        }
        // 限制稳定条目数会连带截断其后的未稳定版本和墓碑，零表示不设此限制。
        cur_op->bs_op->list_stable_limit = cur_op->req.sec_list.stable_limit;
#ifdef OSD_STUB
        cur_op->bs_op->retval = 0;
        cur_op->bs_op->buf = NULL;
#endif
    }
#ifdef OSD_STUB
    secondary_op_callback(cur_op);
#else
    // 生产路径把操作交给存储层，后续校验失败或执行完成都经已绑定的回调应答。
    bs->enqueue_op(cur_op->bs_op);
#endif
}

// 按请求顺序批量读取对象版本与位图，将固定宽度的结果槽连续返回。
void osd_t::exec_sec_read_bmp(osd_op_t *cur_op)
{
    // 使用当前连接登记的主 OSD 号逐项核对 PG 锁。
    auto cl = msgr.clients.at(cur_op->client_id);
    // 输入长度以字节计，整数除法得到可查询的完整对象版本对数。
    int n = cur_op->req.sec_read_bmp.len / sizeof(obj_ver_id);
    // 没有完整条目时跳过分配和读取，末尾直接返回零字节。
    if (n > 0)
    {
        // 输入数组仍由请求持有，每项给出要查询的对象和目标版本。
        obj_ver_id *ov = (obj_ver_id*)cur_op->buf;
        // 每个结果槽由 8 字节实际版本和一份完整对象位图组成。
        void *reply_buf = malloc_or_die(n * (8 + clean_entry_bitmap_size));
        // 单独推进写入位置，保留数组首地址以便失败释放或成功交接。
        void *cur_buf = reply_buf;
        // 输入第 i 项对应输出第 i 槽，主端依赖相同顺序定位分片。
        for (int i = 0; i < n; i++)
        {
            // 每个对象都按自己的 PG 验锁，前一项通过不能代表后续对象。
            if (!sec_check_pg_lock(cl->in_osd_num, ov[i].oid, cur_op->req.sec_read_bmp.flags))
            {
                // 中途拒绝时丢弃已经填好的结果，原输入区仍归请求所有。
                free(reply_buf);
                // 整批返回 -EPIPE，避免主端把不完整的结果当成完整数组。
                finish_op(cur_op, -EPIPE);
                return;
            }
            // An absent chain (never written, swept or under a tombstone) has no
            // dirty ranges: answer an empty bitmap. Zero the slot first - read_bitmap
            // leaves it untouched when it answers ENOENT/ENODATA
            // 同时初始化版本和位图，为没有可读数据的条目提供空结果。
            memset(cur_buf, 0, 8 + clean_entry_bitmap_size);
            // 同步查询把版本写在槽首、位图写在其后，单项错误码不外传，墓碑仍可带回版本。
            bs->read_bitmap(ov[i].oid, ov[i].version, (uint8_t*)cur_buf + sizeof(uint64_t), (uint64_t*)cur_buf);
            // 跨过本项的版本和位图，下一轮从紧邻的结果槽开始写。
            cur_buf = (uint8_t*)cur_buf + (8 + clean_entry_bitmap_size);
        }
        // 全部查询完成后才释放输入数组，此后不再访问其中的对象标识。
        free(cur_op->buf);
        // 以结果数组替换请求载荷，发送端直接从 buf 取出批量位图应答。
        cur_op->buf = reply_buf;
    }
    // 主端按同一槽宽核对总字节数，不能把查询项数直接作为返回值。
    finish_op(cur_op, n * (8 + clean_entry_bitmap_size));
}

// Lock/Unlock PG
// 维护副本上的 PG 主端登记，允许原持有者刷新状态或解除登记。
void osd_t::exec_sec_lock(osd_op_t *cur_op)
{
    // 默认没有需要报告的冲突主端，只有占用冲突才填入具体 OSD 号。
    cur_op->reply.sec_lock.cur_primary = 0;
    // 锁的申请者来自连接登记，锁报文本身只指定目标 PG 和动作。
    auto cl = msgr.clients.at(cur_op->client_id);
    // 要求非零对端号、明确的加锁或解锁动作，并在缩窄类型前检查池号及 PG 号。
    if (!cl->in_osd_num ||
        cur_op->req.sec_lock.flags != OSD_SEC_LOCK_PG &&
        cur_op->req.sec_lock.flags != OSD_SEC_UNLOCK_PG ||
        cur_op->req.sec_lock.pool_id > ((uint64_t)1<<POOL_ID_BITS) ||
        !cur_op->req.sec_lock.pg_num ||
        cur_op->req.sec_lock.pg_num > UINT32_MAX)
    {
        // 不接受零 PG 号或超过规定边界的编号，参数错误不改变锁表。
        finish_op(cur_op, -EINVAL);
        return;
    }
    // 以池号和 PG 号组成唯一键，不同池中相同的 PG 编号各自登记。
    auto ppg = (pool_pg_num_t){ .pool_id = (pool_id_t)cur_op->req.sec_lock.pool_id, .pg_num = (pg_num_t)cur_op->req.sec_lock.pg_num };
    // 在本机加载的池配置中确认请求指定的 PG 是否存在。
    auto pool_cfg_it = st_cli->pool_config.find(ppg.pool_id);
    // 池配置缺失或编号超过实际 PG 总数时，加锁和解锁都不能继续。
    if (pool_cfg_it == st_cli->pool_config.end() ||
        pool_cfg_it->second.real_pg_count < cur_op->req.sec_lock.pg_num)
    {
        // 返回 -ENOENT 供主端识别配置尚不可用的情况并安排重试。
        finish_op(cur_op, -ENOENT);
        return;
    }
    // 查找已有登记，后续据持有者区分冲突、刷新和有效解锁。
    auto lock_it = pg_locks.find(ppg);
    // 加锁既可首次登记，也可由同一主端更新已登记的 PG 状态。
    if (cur_op->req.sec_lock.flags == OSD_SEC_LOCK_PG)
    {
        // 另一主端持有的记录不能被本次申请覆盖。
        if (lock_it != pg_locks.end() && lock_it->second.primary_osd != cl->in_osd_num)
        {
            // 向申请者指出当前持锁的远端 OSD。
            cur_op->reply.sec_lock.cur_primary = lock_it->second.primary_osd;
            // 保留原有登记，以忙错误结束本次竞争。
            finish_op(cur_op, -EBUSY);
            return;
        }
        // 即便没有其他远端持锁，也要排查本机是否正在管理该主 PG。
        auto primary_pg_it = pgs.find(ppg);
        // 只有本机没有该 PG 或它已经离线时，才允许登记远端主端。
        if (primary_pg_it != pgs.end() && primary_pg_it->second.state != PG_OFFLINE)
        {
            // 本机主 PG 尚未离线，冲突方应报告为本机 OSD。
            cur_op->reply.sec_lock.cur_primary = this->osd_num;
            // 拒绝本次加锁，等待主端后续重新申请。
            finish_op(cur_op, -EBUSY);
            return;
        }
        if (log_level > 3)
        {
            printf("Lock PG %u/%u for OSD %ju\n", ppg.pool_id, ppg.pg_num, cl->in_osd_num);
        }
        // 两类冲突都排除后，新增登记或整体刷新原持有者的记录。
        pg_locks[ppg] = (osd_pg_lock_t){
            // 后续副本数据请求以这个主端号核对访问资格。
            .primary_osd = cl->in_osd_num,
            // 保存主端通告的 PG 状态，供本机判断能否承接复制池本地读。
            .state = cur_op->req.sec_lock.pg_state,
        };
    }
    // 解锁只对请求者自己的记录生效，迟到的解锁不能移除其他主端的锁。
    else if (lock_it != pg_locks.end() && lock_it->second.primary_osd == cl->in_osd_num)
    {
        if (log_level > 3)
        {
            printf("Unlock PG %u/%u by OSD %ju\n", ppg.pool_id, ppg.pg_num, cl->in_osd_num);
        }
        // 删除登记后，要求验锁的后续请求必须等主端重新登记。
        pg_locks.erase(lock_it);
    }
    // 加锁成功、有效解锁以及未命中自身记录的解锁均返回零。
    finish_op(cur_op, 0);
}

// 处理连接建立时的配置交换，登记对端信息并协商后续副本通信能力。
void osd_t::exec_show_config(osd_op_t *cur_op)
{
    // 接收 JSON 解析器的错误信息，本路径没有单独按解析错误提前返回。
    std::string json_err;
    // 有载荷时解析接收层补好结束符的字符串，无载荷时使用空 JSON 值。
    json11::Json req_json = cur_op->req.show_conf.json_len > 0
        ? json11::Json::parse(std::string((char *)cur_op->buf), json_err)
        : json11::Json();
    // 读取对端声明的 OSD 号，未提供时取零，区别于握手认证结果。
    auto peer_osd_num = req_json["osd_num"].uint64_value();
    // 后续协商结果只应用于发起本次配置交换的连接。
    auto cl = msgr.clients.at(cur_op->client_id);
    // 副本验锁和断连清锁都以连接上登记的入站 OSD 号为依据。
    cl->in_osd_num = peer_osd_num;
    // 对端声明支持顺序检查时，启用后续入站请求编号校验。
    if (req_json["features"]["check_sequencing"].bool_value())
    {
        // 接收消息头时将请求编号与该连接预期的下一个编号比较。
        cl->check_sequencing = true;
    }
    // 通告 PG 锁协议支持，并按实际存储后端报告能否保留版本化墓碑。
    auto features = json11::Json::object{ { "pg_locks", true }, { "tombstones", bs->supports_tombstones() } };
    // 本机启用协议校验后才协商连接模式并检查最低要求。
    if (msgr.use_proto_checksums)
    {
        // 取对端请求的校验模式，缺失时按零处理。
        auto peer_csums = req_json["features"]["proto_checksums"].uint64_value();
        // 接受全报文或载荷校验，GCM 模式还要求该连接已启用 GCM。
        if (peer_csums == MSGR_CSUM_FULL || peer_csums == MSGR_CSUM_PAYLOAD ||
            cl->gcm_enabled && peer_csums == MSGR_CSUM_GCM)
        {
            // 双方都指定 GCM 时为该连接选择 GCM 模式。
            if (msgr.use_proto_checksums == MSGR_CSUM_GCM && peer_csums == MSGR_CSUM_GCM)
                // NEG 标志让发送端等当前应答和排队消息发完后再切换模式。
                cl->proto_csum_status = MSGR_CSUM_GCM|MSGR_CSUM_NEG;
            // 只有双方都要求全报文校验时才把消息头也纳入普通校验。
            else if (msgr.use_proto_checksums == MSGR_CSUM_FULL && peer_csums == MSGR_CSUM_FULL)
                // 先登记待启用的全报文模式，保持握手应答使用当前格式。
                cl->proto_csum_status = MSGR_CSUM_FULL|MSGR_CSUM_NEG;
            else
                // 其他已接受的组合退到载荷校验，同样等待握手发送完成。
                cl->proto_csum_status = MSGR_CSUM_PAYLOAD|MSGR_CSUM_NEG;
            // 回报本机配置的校验能力，让对端据双方配置选择连接模式。
            features["proto_checksums"] = msgr.use_proto_checksums;
        }
        // 最低要求直接比较对端声明的数值，未进入上方协商分支时也会检查。
        if (peer_csums < msgr.force_proto_checksums)
        {
            fprintf(stderr, "Error: Client %ju use_proto_checksums security level is lower than force_proto_checksums\n", cl->client_id);
            // 声明值低于强制要求时关闭连接，不再构造配置应答。
            msgr.stop_client(cl->client_id);
            return;
        }
    }
    // Expose sensitive configuration values so peers can check them
    // 将本机协议、存储布局和服务能力放入同一份握手应答。
    json11::Json::object wire_config = json11::Json::object {
        // 对端用返回的 OSD 号核对连接目标。
        { "osd_num", osd_num },
        // 协议版本供连接发起方判断报文格式是否兼容。
        { "protocol_version", OSD_PROTOCOL_VERSION },
        // 本地对象块大小以字节计，参与对端存储布局一致性检查。
        { "block_size", (uint64_t)bs_block_size },
        // 位图每一位覆盖的字节数也决定副本读写的对齐粒度。
        { "bitmap_granularity", (uint64_t)bs_bitmap_granularity },
        // 分别报告本机是否承担主端职责、是否挂接存储后端以及是否只读。
        { "primary_enabled", run_primary },
        { "blockstore_enabled", bs ? true : false },
        { "readonly", readonly },
        // 将即时提交策略编码为协议字符串，供对端检查提交保证是否满足要求。
        { "immediate_commit", (immediate_commit == IMMEDIATE_ALL ? "all" :
            (immediate_commit == IMMEDIATE_SMALL ? "small" : "none")) },
        // 将多次快速请求的双倍超时预算从毫秒向上取整到秒，再加上报告间隔。
        { "lease_timeout", etcd_report_interval+(st_cli->max_etcd_attempts*(2*st_cli->etcd_quick_timeout)+999)/1000 },
        // 一并返回前面汇总的锁、墓碑和可协商的协议校验能力。
        { "features", features },
    };
#ifdef WITH_RDMA
    // 编译进 RDMA 支持后，还需确认消息层当前确实启用了它。
    if (msgr.is_rdma_enabled())
    {
        // Indicate that RDMA is enabled
        // 即使对端没有发起连接升级，也向其通告本机的 RDMA 能力。
        wire_config["rdma_enabled"] = true;
        // 仅在对端提供字符串形式的连接地址时尝试建立 RDMA 通道。
        if (req_json["connect_rdma"].is_string())
        {
            // Peer is trying to connect using RDMA, try to satisfy him
            // 将当前连接、远端地址和最大消息字节数交给消息层协商。
            json11::Json data = msgr.connect_rdma(cur_op->client_id, req_json["connect_rdma"].string_value(), req_json["rdma_max_msg"].uint64_value());
            // 未取得连接参数时保留原配置应答，不附加 RDMA 连接字段。
            if (!data.is_null())
            {
                // 逐项合并消息层返回的连接参数，供发起方完成通道建立。
                for (auto & kv: data.object_items())
                    wire_config[kv.first] = kv.second;
            }
        }
    }
#endif
    // 协商所需字段已取完，复用请求缓冲区指针前先释放原始 JSON 载荷。
    if (cur_op->buf)
        free(cur_op->buf);
    // 所有可选连接参数合并后再序列化，确定最终应答长度。
    std::string cfg_str = json11::Json(wire_config).dump();
    // 协议应答额外包含一个字符串结束字节，由外层请求持有这块内存。
    cur_op->buf = malloc_or_die(cfg_str.size()+1);
    // 连同末尾零字节复制到独立缓冲区，避免异步发送引用局部字符串。
    memcpy(cur_op->buf, cfg_str.c_str(), cfg_str.size()+1);
    // 将完整配置串挂入发送向量，供消息层随应答头发出。
    cur_op->iov.push_back(cur_op->buf, cfg_str.size()+1);
    // 返回值与实际发送长度一致，对端解析 JSON 时会扣除最后一个结束字节。
    finish_op(cur_op, cfg_str.size()+1);
}
