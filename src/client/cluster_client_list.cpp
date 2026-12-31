// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#include <algorithm>
#include "assert.h"
#include "pg_states.h"
#include "cluster_client.h"

// 新建的 PG 尚未检查主节点和连接，首次调度从这里开始。
#define LIST_PG_INIT 0
// PG 暂不可用，按客户端配置限制等待激活的时间。
#define LIST_PG_WAIT_ACTIVE 1
// 已有节点地址但连接尚未齐备，等待连接或集群状态事件。
#define LIST_PG_WAIT_CONNECT 2
// 上一轮出现可恢复错误，到达退避截止时刻后才能重发。
#define LIST_PG_WAIT_RETRY 3
// 本轮请求已经发出，后续扫描不能重复提交。
#define LIST_PG_SENT 4
// 该 PG 的结果已进入交付阶段，不再参与调度。
#define LIST_PG_DONE 5

// 每个 PG 都要回指整次 inode 枚举，共用限额和回调。
struct inode_list_t;

// 单个节点的应答通过所属 PG 汇总到同一批对象。
struct inode_list_pg_t;

// 为本轮每个目标 OSD 保存一份异步回调所需的定位信息。
struct inode_list_osd_t
{
    // 应答到达后在这个 PG 上累计错误、对象和未完成数。
    inode_list_pg_t *pg = NULL;
    // 通过节点号从消息层查找本次发送使用的连接。
    osd_num_t osd_num = 0;
};

// 同一个 PG 的多份节点应答收齐后才能决定交付还是重试。
struct inode_list_pg_t
{
    // 所属枚举任务提供池、inode、范围和剩余 PG 计数。
    inode_list_t *lst = NULL;
    // 零表示本轮尚无错误，多节点失败时保留优先级较高的负错误码。
    int errcode = 0;
    // 池内 PG 从 1 编号，零留给整次枚举的错误通知。
    pg_num_t pg_num = 0;
    // 记录本轮准备发送时集群状态公布的主 OSD。
    osd_num_t cur_primary = 0;
    // 初值对应 LIST_PG_INIT，后续由调度和应答共同推进。
    int state = 0;
    // 统计本轮尚未返回的节点请求，最后一份应答负责释放 PG 名额。
    int inflight_ops = 0;
    // 保存等待激活或失败退避的实时时钟绝对截止点。
    timespec wait_until = {};
    // 回调持有元素地址，必须等本轮请求全部结束后才能重建。
    std::vector<inode_list_osd_t> list_osds;

    // 任一节点报告不稳定数据版本就置位，仍将这些对象纳入结果。
    bool has_unstable = false;
    // 按去掉分片编号的对象标识合并多个版本及多个节点的结果。
    std::set<object_id> objects;
    // 记录回退枚举时因缺少状态而跳过的非主节点。
    std::vector<osd_num_t> inactive_osds;
};

// 一次 inode 枚举跨越池内所有 PG，逐个交付结果并共享并行上限。
struct inode_list_t
{
    // 保存创建该任务的客户端指针，任务本身不拥有客户端。
    cluster_client_t *cli = NULL;
    // 从 inode 提取的池号用于每轮重新查找布局。
    pool_id_t pool_id = 0;
    // 请求的两端 inode 都限定为这个带池号的对象空间。
    inode_t inode = 0;
    // 字节下界已向下对齐至连续映射到同一 PG 的区间起点。
    uint64_t min_offset = 0;
    // 字节上界按调用方传值发送，协议以零表示不限制上界。
    uint64_t max_offset = 0;
    // 限制同时已发请求的 PG 数，一个 PG 可联系多个节点。
    int max_parallel_pgs = 16;

    // 一旦发现主节点不支持主枚举，后续发送改用原始列表协议。
    bool fallback = false;
    // 只统计至少有一个节点请求在途的 PG，等待连接时不占名额。
    int inflight_pgs = 0;
    // 预留按 OSD 计数的容器，本文件实际按 PG 总数限流。
    std::map<osd_num_t, int> inflight_per_osd;
    // 成功和最终失败都计入完成数，供回调计算剩余 PG 数。
    int done_pgs = 0;
    // 标记该任务是否已在调度栈上，防止嵌套扫描重复推进。
    int onstack = 0;
    // 持有当前布局下逐个分配的 PG 状态，重建或结束时逐一释放。
    std::vector<inode_list_pg_t*> pgs;
    // 保存建立 PG 数组时的实际分组数，用来识别映射变化。
    pg_num_t real_pg_count = 0;
    // 逐 PG 交付状态、剩余数、编号及可移走的对象集合，剩余零表示结束。
    std::function<void(int status, int pgs_left, pg_num_t pg_num, std::set<object_id>&& objects)> callback;
};

// 按给定字节范围启动单个 inode 的全池枚举，入口校验失败也通过回调通知。
void cluster_client_t::list_inode(inode_t inode, uint64_t min_offset, uint64_t max_offset, int max_parallel_pgs, std::function<void(
    int status, int pgs_left, pg_num_t pg_num, std::set<object_id>&& objects)> pg_callback)
{
    // 首次枚举也需要消息层具备连接和发送能力。
    init_msgr();
    // inode 高位决定用于解释条带偏移和 PG 编号的池。
    pool_id_t pool_id = INODE_POOL(inode);
    // 从集群状态取得当前布局，后续重调度还会重新核对。
    auto pool_it = st_cli->pool_config.find(pool_id);
    // 池号为零或找不到池配置时无法构造有效的分组请求。
    if (!pool_id || pool_it == st_cli->pool_config.end())
    {
        if (log_level > 0)
            fprintf(stderr, "Pool %u does not exist\n", pool_id);
        // 此时尚未创建任务，用零号 PG 和零剩余数同步报告参数错误。
        pg_callback(-EINVAL, 0, 0, std::set<object_id>());
        return;
    }
    // 这里使用连续映射到同一 PG 的字节跨度，可能覆盖多个对象。
    auto pg_stripe_size = pool_it->second.pg_stripe_size;
    // 起点落在区间中间时向前扩展，精确范围由删除等调用方再筛选。
    if (min_offset)
        min_offset = (min_offset/pg_stripe_size) * pg_stripe_size;
    // 将跨越多次消息应答的状态放在独立任务中。
    inode_list_t *lst = new inode_list_t();
    // 关联发起客户端，并保存重新查询池配置所需的标识。
    lst->cli = this;
    lst->pool_id = pool_id;
    // 固定本次枚举的 inode，避免把同池其他镜像的对象混进来。
    lst->inode = inode;
    // 全部 PG 共用已对齐的起点以及调用方原始终点。
    lst->min_offset = min_offset;
    lst->max_offset = max_offset;
    // 留存回调供后续各 PG 独立交付，调用顺序由完成时机决定。
    lst->callback = pg_callback;
    // 非正参数使用默认的 16 个并行 PG，避免零额度阻塞调度。
    lst->max_parallel_pgs = max_parallel_pgs <= 0 ? 16 : max_parallel_pgs;
    // 先登记到客户端任务表，连接和定时事件才能找到它。
    lists.push_back(lst);
    // 立即尝试首批请求，若同步结束，任务可能在返回前已释放。
    continue_listing(lst);
}

// 推进一个任务并检查是否可以回收，返回假表示任务指针已经失效。
bool cluster_client_t::continue_listing(inode_list_t *lst)
{
    // 外层仍在遍历该任务时，由外层负责完成检查和内存回收。
    if (lst->onstack > 0)
    {
        return true;
    }
    // 进入可能同步触发用户回调的区域前先建立重入标记。
    lst->onstack++;
    // 只有当前布局可用且无需等待旧请求时才能扫描 PG。
    if (restart_listing(lst))
    {
        // 按数组顺序尝试尚可推进的 PG，在途数达到限额就等应答腾位。
        for (int i = 0; i < lst->pgs.size() && lst->inflight_pgs < lst->max_parallel_pgs; i++)
        {
            // 每个 PG 根据自己的等待截止点和发送状态决定是否启动。
            retry_start_pg_listing(lst->pgs[i]);
        }
    }
    // 即使布局检查失败也要回收已经清空 PG 数组的终止任务。
    if (check_finish_listing(lst))
    {
        // Do not change lst->onstack because it's already freed
        return false;
    }
    // 仍有未完成的 PG，允许后续事件再次进入调度。
    lst->onstack--;
    return true;
}

// 核对枚举使用的分组布局，在尚未交付结果时允许按新布局重建。
bool cluster_client_t::restart_listing(inode_list_t* lst)
{
    // 重新查池，不能跨越异步等待一直沿用入口时的配置。
    auto pool_it = st_cli->pool_config.find(lst->pool_id);
    // We want listing to be consistent. To achieve it we should:
    // 1) retry listing of each PG if its state changes
    // 2) abort listing if PG count changes during listing
    // 3) ideally, only talk to the primary OSD - this will be done separately
    // So first we add all PGs without checking their state
    // 首次建立、池失效和实际 PG 数变化都需要先检查旧任务能否撤下。
    if (pool_it == st_cli->pool_config.end() || !pool_it->second.real_pg_count ||
        lst->real_pg_count != pool_it->second.real_pg_count)
    {
        // 检查所有旧 PG，任何尚未返回的回调都可能持有其内部元素地址。
        for (auto pg: lst->pgs)
        {
            // 仍有节点应答未到时保留整套旧状态，暂不派发新请求。
            if (pg->inflight_ops > 0)
            {
                // Wait until all in-progress listings complete or fail
                return false;
            }
        }
        // 已无节点引用旧 PG，此时逐个销毁旧布局的状态。
        for (auto pg: lst->pgs)
        {
            delete pg;
        }
        if (log_level > 0 && lst->real_pg_count)
        {
            fprintf(stderr, "PG count in pool %u changed during listing\n", lst->pool_id);
        }
        // 清除失效指针，也使后续任务级错误能够通过空数组完成回收。
        lst->pgs.clear();
        // 池消失或没有实际 PG 时，不存在可以单独返回结果的分组。
        if (pool_it == st_cli->pool_config.end() || !pool_it->second.real_pg_count)
        {
            // Unknown pool or no PGs: there is nothing to list, and no PG to call back from
            // 用任务级错误结束本轮，禁止继续访问已经清空的数组。
            lst->callback(-EINVAL, 0, 0, std::set<object_id>());
            return false;
        }
        // 已交付过旧布局的结果，直接重建可能让调用方混用两套映射。
        else if (lst->done_pgs)
        {
            // PG count changed during listing, it should fail
            // 通知调用方整次枚举需要重试，客户端不会撤回先前的回调。
            lst->callback(-EAGAIN, 0, 0, std::set<object_id>());
            return false;
        }
        else
        {
            // 尚无结果交付，记录新分组数作为下一次布局核对的基准。
            lst->real_pg_count = pool_it->second.real_pg_count;
            // 为池中每个合法 PG 编号建项，暂时不活跃的组也不能漏掉。
            for (pg_num_t pg_num = 1; pg_num <= lst->real_pg_count; pg_num++)
            {
                // 独立分配可让节点回调稳定地回指所属 PG。
                inode_list_pg_t *pg = new inode_list_pg_t();
                // 建立任务归属，后续据此取得范围、回调及并发计数。
                pg->lst = lst;
                // 保存协议使用的一基编号，数组下标则从零开始。
                pg->pg_num = pg_num;
                // 将初始状态交给外层调度统一判断是否能够发送。
                lst->pgs.push_back(pg);
            }
        }
    }
    // 当前数组与池布局相符，可以继续按并行额度派发。
    return true;
}

// 尝试启动一个 PG，区分失败退避、等待激活和等待连接三种恢复条件。
void cluster_client_t::retry_start_pg_listing(inode_list_pg_t *pg)
{
    // 在途请求等应答，已经交付的 PG 则永久跳过。
    if (pg->state == LIST_PG_SENT || pg->state == LIST_PG_DONE)
    {
        return;
    }
    // 集群状态通知也可能提前唤醒调度，不能由此绕过失败退避。
    if (pg->state == LIST_PG_WAIT_RETRY)
    {
        // Check if the timeout expired
        timespec tv;
        // 用与记录截止点相同的实时时钟比较秒和纳秒。
        clock_gettime(CLOCK_REALTIME, &tv);
        // 严格早于截止点才继续等待，相等时已经允许重试。
        if (tv.tv_sec < pg->wait_until.tv_sec ||
            tv.tv_sec == pg->wait_until.tv_sec && tv.tv_nsec < pg->wait_until.tv_nsec)
        {
            // Ensure that the retry timer is set
            // 将剩余时间折成毫秒，交给所有枚举共享的定时器。
            set_list_retry_timeout(pg->wait_until.tv_sec*1000 - tv.tv_sec*1000 +
                (pg->wait_until.tv_nsec - tv.tv_nsec)/1000000, pg->wait_until);
            return;
        }
    }
    // 每次尝试都重新选择目标并核对连接，避免沿用失败轮次的节点集合。
    int new_st = start_pg_listing(pg);
    // 已发送或已有地址正在连接时，后续由消息和状态事件推进。
    if (new_st == LIST_PG_SENT || new_st == LIST_PG_WAIT_CONNECT)
    {
        // sent => wait for completion
        // not connected, but OSD state exists => wait for PG or OSD state change infinitely
        // 记录实际返回的阶段，等待连接不会在这里启动激活超时。
        pg->state = new_st;
        return;
    }
    // 仅在进入等待激活的第一轮设置截止点，重复扫描不能不断延长等待。
    if (new_st == LIST_PG_WAIT_ACTIVE && pg->state != LIST_PG_WAIT_ACTIVE)
    {
        // 配置为零表示不等待不可用的 PG。
        if (!client_wait_up_timeout)
        {
            fprintf(stderr, "PG %u/%u is inactive, skipping listing\n", pg->lst->pool_id, pg->pg_num);
            // 将不可用报告为断连错误，清掉之前尝试留下的目标和局部结果。
            pg->errcode = -EPIPE;
            pg->list_osds.clear();
            pg->objects.clear();
            // 禁止再按普通断连退避，否则零等待配置仍会反复重试。
            finish_list_pg(pg, false);
            return;
        }
        // 标记已开始等待，下一次仍不可用时只核对原截止点。
        pg->state = new_st;
        // 从本次发现不可用的时刻起，按配置秒数计算等待上限。
        clock_gettime(CLOCK_REALTIME, &pg->wait_until);
        pg->wait_until.tv_sec += client_wait_up_timeout;
        if (log_level > 1)
        {
            fprintf(stderr, "Waiting for PG %u/%u to become active for %d seconds\n", pg->lst->pool_id, pg->pg_num, client_wait_up_timeout);
        }
        // 定时器接口收毫秒，保留绝对时间供其他 PG 比较先后。
        set_list_retry_timeout(client_wait_up_timeout*1000, pg->wait_until);
        return;
    }
    // 能落到此处的应是再次尝试后仍未激活的 PG。
    assert(pg->state == LIST_PG_WAIT_ACTIVE);
    // Check if the timeout expired
    timespec tv;
    // 重新取当前时间，区分状态事件提前唤醒和真正超时。
    clock_gettime(CLOCK_REALTIME, &tv);
    // 已达到截止点且刚才仍无法启动，结束该 PG 的等待。
    if (tv.tv_sec > pg->wait_until.tv_sec ||
        tv.tv_sec == pg->wait_until.tv_sec && tv.tv_nsec >= pg->wait_until.tv_nsec)
    {
        fprintf(stderr, "Failed to wait for PG %u/%u to become active, skipping listing\n", pg->lst->pool_id, pg->pg_num);
        // 超时结果不携带旧轮次的节点列表或部分对象。
        pg->errcode = -EPIPE;
        pg->list_osds.clear();
        pg->objects.clear();
        // 将超时作为最终错误交付，其他 PG 仍可继续。
        finish_list_pg(pg, false);
    }
    else
    {
        // Ensure that the retry timer is set: it may have fired for another PG
        // 只补设原截止点之前的剩余毫秒数，不重新给满等待时间。
        set_list_retry_timeout(pg->wait_until.tv_sec*1000 - tv.tv_sec*1000 +
            (pg->wait_until.tv_nsec - tv.tv_nsec)/1000000, pg->wait_until);
    }
}

// 所有枚举共用一个一次性定时器，优先唤醒截止时间最早的等待者。
void cluster_client_t::set_list_retry_timeout(int ms, timespec new_time)
{
    // 尚无预约或新截止点更早时才替换，较晚的请求留待下轮扫描。
    if (!list_retry_time.tv_sec || list_retry_time.tv_sec > new_time.tv_sec ||
        list_retry_time.tv_sec == new_time.tv_sec && list_retry_time.tv_nsec > new_time.tv_nsec)
    {
        // 记住绝对截止点，让不同 PG 提交的相对延迟可以比较。
        list_retry_time = new_time;
        // 已有有效定时器时先撤销它，避免旧预约再次唤醒。
        if (list_retry_timeout_id >= 0)
        {
            // 取消的只是客户端共享闹钟，各 PG 的截止点仍各自保留。
            tfd->clear_timer(list_retry_timeout_id);
        }
        // 按指定毫秒延迟只触发一次，回调会重新计算下一次预约。
        list_retry_timeout_id = tfd->set_timer(ms, false, [this](int timer_id)
        {
            // 先清除已触发的编号和时间，允许扫描途中立即注册新定时器。
            list_retry_timeout_id = -1;
            list_retry_time = {};
            // 唤醒全部枚举，各 PG 自行判断自己的等待是否已经结束。
            continue_lists();
        });
    }
}

// 按最新 PG 状态确定本轮目标，所有目标均已连接后才成批发送。
int cluster_client_t::start_pg_listing(inode_list_pg_t *pg)
{
    // 从任务保存的池号重新取得当前节点布局。
    auto pool_it = st_cli->pool_config.find(pg->lst->pool_id);
    // 缺少池配置时无法选择主节点，将不可用状态交给外层计时。
    if (pool_it == st_cli->pool_config.end())
    {
        return LIST_PG_WAIT_ACTIVE;
    }
    auto & pool_cfg = pool_it->second;
    // 用协议中的 PG 编号定位该组当前配置和运行状态。
    auto pg_it = pool_cfg.pg_config.find(pg->pg_num);
    // 调度前应已核对分组数，否则相同编号可能对应另一批对象。
    assert(pg->lst->real_pg_count == pool_cfg.real_pg_count);
    // 缺配置、暂停、无主或未激活均不能发送，带其他状态位的活跃组仍可继续。
    if (pg_it == pool_cfg.pg_config.end() ||
        pg_it->second.pause ||
        !pg_it->second.cur_primary ||
        !(pg_it->second.cur_state & PG_ACTIVE))
    {
        // PG is (temporarily?) unavailable
        return LIST_PG_WAIT_ACTIVE;
    }
    // 本轮重新判断节点可达性，先丢弃旧轮次记录的缺席节点。
    pg->inactive_osds.clear();
    // 用集合合并多种来源的节点号，避免向同一 OSD 重复请求。
    std::set<osd_num_t> all_peers;
    // 只有主枚举已降级且活跃组还带其他状态位，才需要逐节点收集。
    if (pg_it->second.cur_state != PG_ACTIVE && pg->lst->fallback)
    {
        // Not clean and OSDs don't support listing from primary
        // 当前目标成员可能持有已经迁移到新布局的对象。
        for (osd_num_t pg_osd: pg_it->second.target_set)
            all_peers.insert(pg_osd);
        // 补上 PG 记录的其他已知成员，覆盖目标集合之外的副本。
        for (osd_num_t pg_osd: pg_it->second.all_peers)
            all_peers.insert(pg_osd);
        // 逐代展开历史目标集合，纳入可能仍保留旧副本的节点。
        for (auto & hist_item: pg_it->second.target_history)
            for (auto pg_osd: hist_item)
                all_peers.insert(pg_osd);
        // The current primary may be missing from target_set/history if /pg/config
        // was updated while /pg/state still reports the old primary
        // 配置与运行状态更新不同步时也必须联系当前公布的主节点。
        all_peers.insert(pg_it->second.cur_primary);
        // Remove zero OSD number
        // 零只代表空成员位置，不能作为连接目标。
        all_peers.erase(0);
        // Remove unconnectable peers except cur_primary
        // 逐个检查候选者，删除元素时同步推进迭代器。
        for (auto peer_it = all_peers.begin(); peer_it != all_peers.end(); )
        {
            // 缺少状态的非主节点可跳过，主节点必须保留给后面的连接检查。
            if (*peer_it != pg_it->second.cur_primary &&
                st_cli->peer_states[*peer_it].is_null())
            {
                // 记录本轮未覆盖的节点，再从实际发送集合移除。
                pg->inactive_osds.push_back(*peer_it);
                all_peers.erase(peer_it++);
            }
            else
                peer_it++;
        }
    }
    else
    {
        // Clean
        // 支持主枚举时由主节点汇总，纯活跃组即使回退也只查主节点。
        all_peers.insert(pg_it->second.cur_primary);
    }
    // Check that we're connected to all PG OSDs
    // 任何一个目标尚未连接都会推迟整批发送。
    bool conn = true;
    // 一轮扫描可为多个缺连接的 OSD 同时发起连接。
    for (osd_num_t peer_osd: all_peers)
    {
        // 已接入消息层的节点直接复用连接。
        if (msgr->osd_peers.find(peer_osd) == msgr->osd_peers.end())
        {
            // Initiate connection
            // 没有状态就没有可用连接信息，转回有超时限制的激活等待。
            if (st_cli->peer_states[peer_osd].is_null())
            {
                return LIST_PG_WAIT_ACTIVE;
            }
            // 交由消息层异步建立连接，连接成功事件会重新扫描枚举。
            msgr->connect_peer(peer_osd, st_cli->peer_states[peer_osd]);
            // 发起连接尚不代表可以发送，本轮仍需等待。
            conn = false;
        }
    }
    // 连接未齐时不向已就绪的部分节点提前发送。
    if (!conn)
    {
        return LIST_PG_WAIT_CONNECT;
    }
    // Send all listings at once as the simplest way to guarantee that we connect
    // to the exact same OSDs that are listed in PG state
    // 新一轮可以正式开始，旧错误不再参加本轮优先级比较。
    pg->errcode = 0;
    // 清除旧请求上下文、不稳定标记和部分结果，避免跨轮混合。
    pg->list_osds.clear();
    pg->has_unstable = false;
    pg->objects.clear();
    // 保存本轮选取目标时看到的主节点号。
    pg->cur_primary = pg_it->second.cur_primary;
    // 先完整填充向量，避免随后扩容使应答捕获的元素地址失效。
    for (osd_num_t peer_osd: all_peers)
    {
        // 每个请求上下文同时记录目标节点和回收结果的 PG。
        pg->list_osds.push_back((inode_list_osd_t){
            .pg = pg,
            .osd_num = peer_osd,
        });
    }
    // 目标集合固定后，逐节点提交同一 PG 的枚举请求。
    for (auto & list_osd: pg->list_osds)
    {
        // 传递向量元素地址，供异步应答直接找到本轮状态。
        send_list(&list_osd);
    }
    // 已经提交给消息层，完成与否由各节点应答决定。
    return LIST_PG_SENT;
}

// 构造一个节点的列表请求，在应答中合并对象并推动所属 PG 收尾。
void cluster_client_t::send_list(inode_list_osd_t *cur_list)
{
    // 同一 PG 只有首个节点请求占用新的并行名额。
    if (!cur_list->pg->inflight_ops)
        cur_list->pg->lst->inflight_pgs++;
    // 每个节点各记一笔，最后一笔返回前不能交付该 PG。
    cur_list->pg->inflight_ops++;
    // 取出服务端按条带重算 PG 归属所需的池参数。
    auto & pool_cfg = st_cli->pool_config[cur_list->pg->lst->pool_id];
    // 为这次网络往返单独分配操作，应答消费完缓冲区后释放。
    osd_op_t *op = new osd_op_t();
    // 标为出站操作，让消息层按请求方向发送。
    op->op_type = OSD_OP_OUT;
    // Already checked that it exists above, but anyway
    // 将目标 OSD 号解析为已有连接的客户端编号。
    op->client_id = msgr->osd_peers.at(cur_list->osd_num)->client_id;
    // 主枚举和原始枚举共用 SEC_LIST 报文，通过标志选择语义。
    op->req = (osd_any_op_t){
        .sec_list = {
            .header = {
                .magic = SECONDARY_OSD_OP_MAGIC,
                .opcode = OSD_OP_SEC_LIST,
            },
            // 本次只枚举一个 PG，编号与实际分组总数共同确定映射。
            .list_pg = cur_list->pg->pg_num,
            .pg_count = (pg_num_t)pool_cfg.real_pg_count,
            // 传入连续映射区间的字节长度，使服务端按同一粒度筛选。
            .pg_stripe_size = pool_cfg.pg_stripe_size,
            // inode 上下界相同，将结果限制在调用方指定的镜像。
            .min_inode = cur_list->pg->lst->inode,
            .max_inode = cur_list->pg->lst->inode,
            // 条带上下界按字节传递，零上界沿用协议的无限制约定。
            .min_stripe = cur_list->pg->lst->min_offset,
            .max_stripe = cur_list->pg->lst->max_offset,
            // 默认要求主节点汇总，检测到旧节点后改取各节点原始列表。
            .flags = (uint64_t)(cur_list->pg->lst->fallback ? 0 : OSD_LIST_PRIMARY),
        },
    };
    // 捕获节点上下文，异步返回时仍能把结果归入原 PG。
    op->callback = [this, cur_list](osd_op_t *op)
    {
        // 负返回值是请求错误，不能当作缓冲区内的版本条数。
        if (op->reply.hdr.retval < 0)
        {
            fprintf(stderr, "Failed to get PG %u/%u object list from OSD %ju (retval=%jd), skipping\n",
                cur_list->pg->lst->pool_id, cur_list->pg->pg_num, cur_list->osd_num, op->reply.hdr.retval);
            // 首次失败直接记录，后续仅用更高优先级的错误覆盖。
            if (!cur_list->pg->errcode ||
                ERR_PRIO(op->reply.hdr.retval) > ERR_PRIO(cur_list->pg->errcode))
            {
                // 最终保留的错误决定整个 PG 是否还能退避重试。
                cur_list->pg->errcode = op->reply.hdr.retval;
            }
        }
        // 请求了主枚举却未收到相应标志，不能把这份原始列表当作完整结果。
        else if ((op->req.sec_list.flags & OSD_LIST_PRIMARY) &&
            !(op->reply.sec_list.flags & OSD_LIST_PRIMARY))
        {
            // OSD is old and doesn't support listing from primary
            if (log_level > 0)
            {
                fprintf(
                    stderr, "[PG %u/%u] Primary OSD doesn't support consistent listings, falling back to listings from all peers\n",
                    cur_list->pg->lst->pool_id, cur_list->pg->pg_num
                );
            }
            // 将降级选择保存在整次任务中，后续新发出的 PG 也使用它。
            cur_list->pg->lst->fallback = true;
            // 已有错误时保留其语义，避免兼容性重试掩盖其他失败。
            if (!cur_list->pg->errcode)
            {
                // 借用可重试的断连错误，让当前 PG 下轮按降级方式重新选点。
                cur_list->pg->errcode = -EPIPE;
            }
        }
        else
        {
            // A raw listing from a peer ends with its tombstones. A tombstone means
            // "absent" - the client must not see it as an object, and it's not an
            // unstable version either. The primary listing already filters them out
            // and reports tombstone_count = 0
            // 成功返回值计量对象版本条数，不能直接作为字节长度使用。
            uint64_t total_count = op->reply.hdr.retval;
            // 尾部删除标记另计，旧协议未报告时该计数为零。
            uint64_t tomb_count = op->reply.sec_list.tombstone_count;
            // 只遍历墓碑之前的数据区，异常计数也不能让无符号减法回绕。
            uint64_t data_count = total_count > tomb_count ? total_count - tomb_count : 0;
            // 从数据版本数扣除稳定前缀，剩下的才是不稳定版本。
            uint64_t n_unstable = data_count > op->reply.sec_list.stable_count
                ? data_count - op->reply.sec_list.stable_count : 0;
            // 有未稳定版本时保留提示信息，仍继续收集对应对象。
            if (n_unstable > 0)
            {
                // Unstable objects, if present, mean that someone still writes into the inode. Warn the user about it.
                cur_list->pg->has_unstable = true;
                fprintf(
                    stderr, "[PG %u/%u] Inode still has %ju unstable object versions out of total %ju - is it still open?\n",
                    cur_list->pg->lst->pool_id, cur_list->pg->pg_num, n_unstable, op->reply.hdr.retval
                );
            }
            if (log_level > 0)
            {
                fprintf(
                    stderr, "[PG %u/%u] Got inode object list from OSD %ju: %jd object versions\n",
                    cur_list->pg->lst->pool_id, cur_list->pg->pg_num, cur_list->osd_num, op->reply.hdr.retval
                );
            }
            // 遍历稳定和不稳定数据版本，跳过报文尾部的所有墓碑。
            for (uint64_t i = 0; i < data_count; i++)
            {
                // 只复制对象标识，版本号不参与上层删除和合并的定位。
                object_id oid = ((obj_ver_id*)op->buf)[i].oid;
                // 清除条带低位的分片编号，使同一逻辑条带的各片归为一项。
                oid.stripe = oid.stripe & ~STRIPE_MASK;
                // 集合同时消除重复版本及不同节点返回的重复对象。
                cur_list->pg->objects.insert(oid);
            }
        }
        // 对象标识已经复制完，可以释放网络操作及其应答缓冲。
        delete op;
        // 成功、报错及不支持主枚举都必须结清本次节点请求。
        cur_list->pg->inflight_ops--;
        // 最后一个节点返回才归还该 PG 占用的并行额度。
        if (!cur_list->pg->inflight_ops)
            cur_list->pg->lst->inflight_pgs--;
        // 网络应答路径允许对可恢复错误重试，其他节点未返回时只等待。
        finish_list_pg(cur_list->pg, true);
        // 重新扫描任务以补发等待中的 PG，全部完成时可在这里回收任务。
        continue_listing(cur_list->pg->lst);
    };
    // 将操作交给消息层排队，实际结果只能由上面的应答回调确认。
    msgr->outbox_push(op);
}

// 在一个 PG 的节点请求全部结束后，选择延迟重试或向上层交付一次结果。
void cluster_client_t::finish_list_pg(inode_list_pg_t *pg, bool retry_epipe)
{
    // 从 PG 找到共享的完成计数和调用方回调。
    auto lst = pg->lst;
    // 还有节点在途时，已收到的对象和错误都只是部分结果。
    if (pg->inflight_ops == 0)
    {
        // 仅允许重试的路径对断连或暂时不可用退避，激活超时直接结束。
        if ((pg->errcode == -EPIPE || pg->errcode == -EAGAIN) && retry_epipe)
        {
            // Retry listing after <client_retry_interval> ms on EPIPE
            // 退避期间不增加完成数，也不交付这一轮的部分对象。
            pg->state = LIST_PG_WAIT_RETRY;
            // 以收齐本轮应答的时刻为基准计算下一次可发送时间。
            clock_gettime(CLOCK_REALTIME, &pg->wait_until);
            // 将毫秒间隔换算为纳秒，加到当前时间的小数部分。
            pg->wait_until.tv_nsec += client_retry_interval*1000000;
            // 满十亿纳秒向秒位进位，再将纳秒字段归一化。
            pg->wait_until.tv_sec += (pg->wait_until.tv_nsec / 1000000000);
            pg->wait_until.tv_nsec = (pg->wait_until.tv_nsec % 1000000000);
            // 预约共享定时器，届时会按最新布局重新检查发送条件。
            set_list_retry_timeout(client_retry_interval, pg->wait_until);
            return;
        }
        // 先计入本次最终结果，确保回调看到的剩余数已排除当前 PG。
        lst->done_pgs++;
        // 通知调用方前标为完成，嵌套调度不会再次派发该组。
        pg->state = LIST_PG_DONE;
        // 错误时也可能带有部分节点的对象，调用方需同时判断状态和剩余数。
        lst->callback(pg->errcode, lst->pgs.size()-lst->done_pgs, pg->pg_num, std::move(pg->objects));
        // 回调返回后释放未被移走的对象以及本轮缺席节点记录。
        pg->objects.clear();
        pg->inactive_osds.clear();
    }
}

// 连接、集群状态或共享定时器变化时，重新检查所有已登记的枚举。
void cluster_client_t::continue_lists()
{
    // 从尾部向前遍历，当前任务结束并移除自身时不跳过前面的任务。
    for (int i = lists.size()-1; i >= 0; i--)
    {
        // 每个任务独立判断并行额度、等待期限和布局是否仍有效。
        continue_listing(lists[i]);
    }
}

// 判断任务是否已无待交付的 PG，并在返回真之前释放全部所属状态。
bool cluster_client_t::check_finish_listing(inode_list_t *lst)
{
    // 正常完成和任务级错误清空数组后都满足此条件。
    if (lst->done_pgs >= lst->pgs.size())
    {
        // 逐个销毁独立分配的 PG，连同节点上下文和剩余集合一起释放。
        for (auto pg: lst->pgs)
        {
            delete pg;
        }
        // 清除已经失效的 PG 指针，随后解除客户端对任务的登记。
        lst->pgs.clear();
        // 按任务地址查找，允许同一个 inode 同时存在多次枚举。
        for (int i = 0; i < lists.size(); i++)
        {
            // 仅移除当前完成的任务，保留其他枚举的恢复入口。
            if (lists[i] == lst)
            {
                // 先从活动表摘除，防止后续事件再取到即将释放的指针。
                lists.erase(lists.begin()+i, lists.begin()+i+1);
                break;
            }
        }
        // 释放任务及其回调，调用方收到真后不能再访问任务字段。
        delete lst;
        return true;
    }
    // 仍有 PG 等待或在途，保留任务供后续事件继续推进。
    return false;
}
