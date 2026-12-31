// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include <queue>
#include "osd_primary.h"

// 保存一张异常对象表的待归并区间及调用者指定的状态条件。
struct unclean_list_t
{
    // it 指向下一个待输出对象，end 指向查询范围之外的首项。
    btree::btree_map<object_id, pg_osd_set_state_t*>::iterator it, end;
    // 掩码和期望值记录筛选意图，当前 scan_lists 没有读取这两个字段。
    uint64_t state_mask, state;
};

// 暂存 DESCRIBE 按物理位置展开的连续回复数组。
struct desc_item_list_t
{
    // alloc 为已分配容量，size 为已填项数，两者都以位置记录为单位。
    int alloc, size;
    // 扩容时地址可能改变，归并结束后由主请求接管这块内存。
    osd_reply_describe_item_t *items;
};

// 从一张按对象键排序的状态表截取请求范围，登记为一路归并输入。
static void include_list(std::vector<unclean_list_t> & lists,
    btree::btree_map<object_id, pg_osd_set_state_t*> & from,
    osd_op_describe_t & desc, uint64_t state_mask, uint64_t state)
{
    // 将最小 inode 和字节偏移组成下界，两个分量全零表示不设下界。
    auto min_oid = (object_id){ .inode = desc.min_inode, .stripe = desc.min_offset };
    // 上界也按完整对象键比较，可跨 inode 限定查询范围。
    auto max_oid = (object_id){ .inode = desc.max_inode, .stripe = desc.max_offset };
    // 两端都指定且上界早于下界时，本表没有可归并的有效区间。
    if (min_oid != object_id{} && max_oid != object_id{} && max_oid < min_oid)
    {
        return;
    }
    // 从第一个不小于下界的对象开始，未指定时取表首。
    auto it = min_oid != object_id{} ? from.lower_bound(min_oid) : from.begin();
    // 结束迭代器指向首个大于上界的对象，使等于上界的键也能输出。
    auto end_it = max_oid != object_id{} ? from.upper_bound(max_oid) : from.end();
    // 只保存迭代器和状态条件，归并时再展开各对象的实际位置。
    lists.push_back((unclean_list_t){
        .it = it,
        .end = end_it,
        .state_mask = state_mask,
        .state = state,
    });
}

// 堆中每个节点代表一路输入当前最小的未输出对象。
struct obj_list_t
{
    // 对象键决定多张状态表之间的输出顺序。
    object_id oid;
    // 保存来源在 lists 中的下标，弹出后只推进这一张表。
    int list_id;
};

// 反转对象键的比较方向，让默认优先队列先弹出最小对象。
static inline bool operator < (const obj_list_t & a, const obj_list_t & b)
{
    // 只比较对象键，相同键不会按来源下标进一步排序或去重。
    return b.oid < a.oid;
}

// 按对象键归并多张异常表，把每个对象的全部位置连续写入回复。
static void scan_lists(std::vector<unclean_list_t> & lists, uint64_t limit, desc_item_list_t & res)
{
    // 过大的显式限额收紧到 1048576 项，零仍表示不限项数。
    if (limit > 1048576)
    {
        limit = 1048576;
    }
    // 堆中只需保留每路当前的对象键，无需先复制所有对象。
    std::priority_queue<obj_list_t> min;
    // 逐路检查查询区间，用各自的首个对象初始化归并堆。
    for (int i = 0; i < lists.size(); i++)
    {
        // 空区间没有可解引用的首项，也无需参与后续归并。
        if (lists[i].it != lists[i].end)
        {
            // 同时压入最小键和来源下标，取出时可直接找到对应迭代器。
            min.push((obj_list_t){ .oid = lists[i].it->first, .list_id = i });
        }
    }
    // 只在对象之间检查位置项数，最后一个对象的全部位置可能使结果超过限额。
    while (min.size() && (!limit || res.size < limit))
    {
        // 取出全局最小对象所属的输入表，再从堆中移走旧表头。
        auto i = min.top().list_id;
        min.pop();
        // 直接展开当前对象的全部位置，此处没有按保存的状态掩码再次过滤。
        for (auto & chunk: lists[i].it->second->osd_set)
        {
            // 写下一条位置记录前检查容量，一个对象可能需要多次扩容。
            if (res.size >= res.alloc)
            {
                // 首次预留 128 项，耗尽后容量翻倍。
                res.alloc = !res.alloc ? 128 : (res.alloc*2);
                // 将容量换算为字节数，并保存重新分配后可能改变的地址。
                res.items = (osd_reply_describe_item_t*)realloc_or_die(res.items, res.alloc * sizeof(osd_reply_describe_item_t));
            }
            // 每个物理位置独占一项，写入后递增的是位置数而非对象数。
            res.items[res.size++] = (osd_reply_describe_item_t){
                // 同一对象的各项共用状态表中的 inode 和逻辑条带起点。
                .inode   = lists[i].it->first.inode,
                .stripe  = lists[i].it->first.stripe,
                // 角色另存为协议字段，便于区分同一条带的数据块和校验块。
                .role    = (uint32_t)chunk.role,
                // 保留该位置的异常位和所在 OSD，供查询方定位具体副本。
                .loc_bad = chunk.loc_bad,
                .osd_num = chunk.osd_num,
            };
        }
        // 当前对象的所有位置已经输出，只推进它所属的输入表。
        lists[i].it++;
        // 尚未越过区间末尾才将这一路重新放回堆中。
        if (lists[i].it != lists[i].end)
        {
            // 让该表下一个对象与其他表当前的最小键重新竞争输出顺序。
            min.push((obj_list_t){ .oid = lists[i].it->first, .list_id = i });
        }
    }
}

// Describe unclean objects
// 从本机 PG 的异常对象索引生成逐位置描述，供查询和修复请求使用。
void osd_t::continue_primary_describe(osd_op_t *cur_op)
{
    // 开启权限检查时先验证连接身份，再读取跨对象的异常信息。
    if (use_perms)
    {
        // 使用该请求所属连接在握手阶段确认的对端身份。
        osd_client_t *cl = msgr.clients.at(cur_op->client_id);
        // OSD 身份不能执行主端描述请求，即使还带有管理员标志。
        if (cl->hs_result.peer_is_osd)
        {
            // OSDs are not allowed to execute "primary" operations
            // 在接触 PG 状态表之前以权限错误结束请求。
            finish_op(cur_op, -EPERM);
            return;
        }
        // 普通客户端还必须具有管理员身份才能查看位置明细。
        if (!cl->hs_result.peer_is_admin)
        {
            // 未获授权时不生成任何描述结果。
            finish_op(cur_op, -EPERM);
            return;
        }
    }
    // 直接使用请求中的状态位、PG 范围、对象边界和返回限额。
    auto & desc = cur_op->req.describe;
    // 状态掩码为零表示请求所有类别，展开为全一后统一按位选表。
    if (!desc.object_state)
        desc.object_state = ~desc.object_state;
    // 收集所有选中 PG 的有序区间，最后进行一次跨表归并。
    std::vector<unclean_list_t> lists;
    // 默认覆盖本机全部 PG，单独给出 PG 号不会缩小这个范围。
    auto pg_first = pgs.begin();
    auto pg_last = pgs.end();
    // 同时给出池号和 PG 号时，只检查这个精确分区。
    if (desc.pool_id && desc.pg_num)
    {
        // 以池号和 PG 号组成联合键，查不到时起点就是表尾。
        pg_first = pgs.find((pool_pg_num_t){ .pool_id = desc.pool_id, .pg_num = desc.pg_num });
        // 命中时只取一个元素，未命中时形成空区间并正常返回零项。
        pg_last = pg_first != pgs.end() ? std::next(pg_first) : pgs.end();
    }
    // 只指定池号时，利用联合键排序截取该池的所有 PG。
    else if (desc.pool_id)
    {
        // 从本池第一个 PG 开始，到下一池的首个可能键之前为止。
        pg_first = pgs.lower_bound((pool_pg_num_t){ .pool_id = desc.pool_id });
        pg_last = pgs.lower_bound((pool_pg_num_t){ .pool_id = desc.pool_id+1 });
    }
    // 逐个 PG 选择异常表，同一张表在本轮只需登记一次。
    for (auto pg_it = pg_first; pg_it != pg_last; pg_it++)
    {
        auto & pg = pg_it->second;
        // 不一致对象有独立索引，按请求位直接加入。
        if (desc.object_state & OBJ_INCONSISTENT)
            // 不一致表按对象键截取，无附加损坏位条件。
            include_list(lists, pg.inconsistent_objects, desc, 0, 0);
        // 损坏可附着在多种异常类别上，需要从这些类别的索引收集候选。
        if (desc.object_state & OBJ_CORRUPTED)
        {
            // 若已要求全部不完整对象，后面会统一加入该表。
            if (!(desc.object_state & OBJ_INCOMPLETE))
                // 为额外纳入的不完整表记录只选损坏对象的条件。
                include_list(lists, pg.incomplete_objects, desc, OBJ_CORRUPTED, OBJ_CORRUPTED);
            // 显式要求降级类别时跳过这里，避免同一降级表重复归并。
            if (!(desc.object_state & OBJ_DEGRADED))
                // 单独请求损坏类别时也把降级表列为候选来源。
                include_list(lists, pg.degraded_objects, desc, OBJ_CORRUPTED, OBJ_CORRUPTED);
            // 错位类别同样只在尚未显式选择时补充。
            if (!(desc.object_state & OBJ_MISPLACED))
                // 记录错位表中期望匹配的损坏位，实际归并仍遍历整个键区间。
                include_list(lists, pg.misplaced_objects, desc, OBJ_CORRUPTED, OBJ_CORRUPTED);
        }
        // 未请求损坏类别时为后续表记录排除条件，当前扫描器尚未应用该条件。
        uint64_t skip_corrupted = !(desc.object_state & OBJ_CORRUPTED) ? OBJ_CORRUPTED : 0;
        // 按请求位加入可用分片不足的对象索引。
        if (desc.object_state & OBJ_INCOMPLETE)
            // 对不完整表应用相同的对象键范围，期望掩码命中值为零。
            include_list(lists, pg.incomplete_objects, desc, skip_corrupted, 0);
        // 请求降级位置明细时加入本 PG 的降级对象表。
        if (desc.object_state & OBJ_DEGRADED)
            // 将降级区间加入公共归并输入，与其他 PG 一起排序。
            include_list(lists, pg.degraded_objects, desc, skip_corrupted, 0);
        // 请求错位对象时也要输出其实际存放位置。
        if (desc.object_state & OBJ_MISPLACED)
            // 登记错位表的有效区间，保留请求对应的损坏筛选条件。
            include_list(lists, pg.misplaced_objects, desc, skip_corrupted, 0);
    }
    // 从零容量和空指针开始，空结果无需分配回复体。
    desc_item_list_t res = {};
    // 归并全部已选区间，按位置项数检查请求限额。
    scan_lists(lists, desc.limit, res);
    // 确认请求尚未持有其他缓冲区，随后接管结果数组。
    assert(!cur_op->buf);
    // 让请求负责释放数组，发送期间各向量仍可引用其内容。
    cur_op->buf = res.items;
    // 协议头另报有效负载字节数，客户端据此校验位置记录数量。
    cur_op->reply.describe.result_bytes = res.size * sizeof(osd_reply_describe_item_t);
    // 空结果只需要回复头，不追加空的数据向量。
    if (res.items)
        // 仅发送已填入的记录，不传输扩容产生的剩余空间。
        cur_op->iov.push_back(res.items, res.size * sizeof(osd_reply_describe_item_t));
    // 返回值是物理位置记录数，同一逻辑对象可能贡献多条记录。
    finish_op(cur_op, res.size);
}

// 把指定范围内的异常对象键补入主端清单，由有序集合统一去重。
static void add_primary_list(btree::btree_map<object_id, pg_osd_set_state_t*> & list, osd_op_sec_list_t & req, std::set<object_id> & oids)
{
    // 初始范围覆盖整张表，随后按请求给出的 inode 边界收窄。
    auto begin_it = list.begin();
    auto end_it = list.end();
    // 给出起始 inode 时，包含该 inode 上恰好位于最小条带的对象。
    if (req.min_inode)
        // 用完整对象键定位首个符合下界的状态记录。
        begin_it = list.lower_bound((object_id){ .inode = req.min_inode, .stripe = req.min_stripe });
    // 给出终止 inode 时，以它的最后一个允许条带作为闭区间上界。
    if (req.max_inode)
        // 最大条带为零表示覆盖到该 inode 末尾，upper_bound 保留上界自身。
        end_it = list.upper_bound((object_id){ .inode = req.max_inode, .stripe = (req.max_stripe ? req.max_stripe : UINT64_MAX) });
    // 依次补入区间中的对象，无需展开其所有副本位置。
    for (auto list_it = begin_it; list_it != end_it; list_it++)
        // 只用对象键去重，已由本地块存储列出的键不会重复出现。
        oids.insert(list_it->first);
}

// 为单个 PG 合并本地版本清单和主端异常索引，返回指定 inode 的对象键。
void osd_t::continue_primary_list(osd_op_t *cur_op)
{
    // 从起始 inode 高位解析池号，后续以该池当前布局校验请求。
    auto pool_cfg_it = st_cli->pool_config.find(INODE_POOL(cur_op->req.sec_list.min_inode));
    // Validate the request
    // 要求指定非零 PG 和池号，起止键属于同一 inode，条带范围有效且不分页。
    if (!cur_op->req.sec_list.list_pg ||
        !INODE_POOL(cur_op->req.sec_list.min_inode) ||
        INODE_NO_POOL(cur_op->req.sec_list.min_inode) != INODE_NO_POOL(cur_op->req.sec_list.max_inode) ||
        INODE_POOL(cur_op->req.sec_list.max_inode) != INODE_POOL(cur_op->req.sec_list.min_inode) ||
        (cur_op->req.sec_list.max_stripe && cur_op->req.sec_list.min_stripe > cur_op->req.sec_list.max_stripe) ||
        cur_op->req.sec_list.stable_limit ||
        pool_cfg_it == st_cli->pool_config.end() ||
        (cur_op->req.sec_list.pg_stripe_size != 0 && cur_op->req.sec_list.pg_stripe_size != pool_cfg_it->second.pg_stripe_size) ||
        (cur_op->req.sec_list.pg_count != 0 && cur_op->req.sec_list.pg_count != pool_cfg_it->second.real_pg_count))
    {
        // 池不存在或请求携带的非零映射参数与当前配置不符也返回参数错误。
        finish_op(cur_op, -EINVAL);
        return;
    }
    // 在本机管理的 PG 表中检查请求指向的池和分区。
    auto pg_it = pgs.find({ .pool_id = INODE_POOL(cur_op->req.sec_list.min_inode), .pg_num = cur_op->req.sec_list.list_pg });
    // 本机已没有该 PG 时不能提供主端合并清单。
    if (pg_it == pgs.end())
    {
        // Not primary
        // 用可重试的断管错误通知客户端重新确定列举目标。
        finish_op(cur_op, -EPIPE);
        return;
    }
    // 在主请求上挂接块存储列举操作，回调完成后再补充异常对象。
    cur_op->bs_op = new blockstore_op_t();
    // 先取本地对象版本，暂不使用 PG 状态表替代实际存储清单。
    cur_op->bs_op->opcode = BS_OP_LIST;
    // 使用池配置中的条带字节步长与实际 PG 数筛选本地条目。
    cur_op->bs_op->pg_alignment = pool_cfg_it->second.pg_stripe_size;
    cur_op->bs_op->pg_count = pool_cfg_it->second.real_pg_count;
    // 将协议中从一开始的 PG 号换成块存储使用的零基下标。
    cur_op->bs_op->pg_number = cur_op->req.sec_list.list_pg - 1;
    // 把请求起始 inode 与条带偏移原样交给块存储作为包含式下界。
    cur_op->bs_op->min_oid.inode = cur_op->req.sec_list.min_inode;
    cur_op->bs_op->min_oid.stripe = cur_op->req.sec_list.min_stripe;
    // 已验证两端指向同一 inode，限制列举不能越到下一镜像。
    cur_op->bs_op->max_oid.inode = cur_op->req.sec_list.max_inode;
    // 最大条带显式为 UINT64_MAX 时保留描述符初值，其他值在下方换算。
    if (cur_op->req.sec_list.max_inode && cur_op->req.sec_list.max_stripe != UINT64_MAX)
    {
        // 请求用零表示没有条带上限，转换为该 inode 的最大条带键。
        cur_op->bs_op->max_oid.stripe = cur_op->req.sec_list.max_stripe
            ? cur_op->req.sec_list.max_stripe : UINT64_MAX;
    }
    // 本地列举异步完成后，才可以合并结果并再次确认 PG 归属。
    cur_op->bs_op->callback = [this, cur_op](blockstore_op_t* bs_op)
    {
        // 块存储列举失败时不返回仅由异常索引拼出的部分清单。
        if (bs_op->retval < 0)
        {
            // 先保存负错误码，随即释放块存储操作并清除主请求中的指针。
            auto retval = bs_op->retval;
            delete bs_op;
            cur_op->bs_op = NULL;
            // 将原始列举错误交回客户端，结束这次异步请求。
            finish_op(cur_op, retval);
            return;
        }
        // Move into a set
        // 有序集合以完整对象键去重，同一键的多个版本只保留一项。
        std::set<object_id> oids;
        // 块存储返回的是对象与版本对，合并过程只取其中的对象键。
        obj_ver_id *rbuf = (obj_ver_id*)bs_op->buf;
        // 返回值按条目计数，末尾还包含单独统计的墓碑。
        uint64_t total_count = bs_op->retval;
        // Tombstones mean "absent here" - don't count them as existing objects.
        // Objects that still have stale copies on other OSDs will be re-added via
        // the state dict below.
        // 遍历稳定和不稳定数据项，在尾部删除记录之前停止。
        for (uint64_t i = 0; i < total_count - bs_op->tombstone_count; i++)
        {
            // 复制原始对象键，角色位由上游客户端在聚合时统一去除。
            oids.insert(rbuf[i].oid);
        }
        // 集合已经保存所需的键，块存储的原始版本数组可以释放。
        if (bs_op->buf)
        {
            // 释放旧数组并清空指针，最终回复会使用独立分配的连续内存。
            free(bs_op->buf);
            bs_op->buf = NULL;
        }
        // 本地阶段结束，销毁描述符并解除主请求对它的关联。
        delete bs_op;
        cur_op->bs_op = NULL;
        // Check if still primary
        // 等待块存储期间 PG 可能已移交，不能沿用提交前的迭代器。
        auto pg_it = pgs.find({ .pool_id = INODE_POOL(cur_op->req.sec_list.min_inode), .pg_num = cur_op->req.sec_list.list_pg });
        // 回调时本机若已找不到该 PG，就放弃刚取得的本地清单。
        if (pg_it == pgs.end())
        {
            // 返回可重试错误，让客户端重新向当前主端列举。
            finish_op(cur_op, -EPIPE);
            return;
        }
        // Add unclean objects which may be not present on the primary OSD
        // 从重新查到的 PG 读取当前异常索引，补上本机可能没有的数据。
        auto & pg = pg_it->second;
        // 内容尚有争议的对象仍需出现在待处理对象清单中。
        add_primary_list(pg.inconsistent_objects, cur_op->req.sec_list, oids);
        // 补入现存分片不足的对象，即使主端本地没有可读分片。
        add_primary_list(pg.incomplete_objects, cur_op->req.sec_list, oids);
        // 补入当前副本或分片缺少的降级对象。
        add_primary_list(pg.degraded_objects, cur_op->req.sec_list, oids);
        // 补入实际位置偏离目标布局的对象，重复的键由集合消除。
        add_primary_list(pg.misplaced_objects, cur_op->req.sec_list, oids);
        // Generate the result
        // 空集合只回复计数和标志，无需分配数据体。
        if (oids.size())
        {
            // 按去重后的键数精确分配协议要求的对象版本对数组。
            rbuf = (obj_ver_id*)malloc_or_die(sizeof(obj_ver_id) * oids.size());
            // 从首个回复槽开始，按有序集合的遍历顺序填充。
            uint64_t i = 0;
            // 每个不同的原始对象键输出一次，保留集合中的排序。
            for (auto oid: oids)
            {
                // 主端清单只报告对象键，未显式指定的版本字段初始化为零。
                rbuf[i++] = (obj_ver_id){ .oid = oid };
            }
            // 将回复数组交给主请求持有，保证异步发送期间内存仍然有效。
            cur_op->buf = rbuf;
            // 发送向量使用数组实际字节数，协议中的返回值则按项计。
            cur_op->iov.push_back(rbuf, sizeof(obj_ver_id) * oids.size());
        }
        // 合并后的键全部计入稳定区，客户端不会把它们解释为额外的不稳定版本。
        cur_op->reply.sec_list.stable_count = oids.size();
        // 回显主端合并标志，客户端据此确认无需退回逐成员列举。
        cur_op->reply.sec_list.flags = OSD_LIST_PRIMARY;
        // 以去重后的键数完成请求，空清单也会正常返回零项。
        finish_op(cur_op, oids.size());
    };
    // 提交本地列举后由回调负责所有成功和失败应答。
    bs->enqueue_op(cur_op->bs_op);
}
