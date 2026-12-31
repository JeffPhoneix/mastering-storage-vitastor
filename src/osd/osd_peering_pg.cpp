// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include <unordered_map>
#include "osd_peering_pg.h"

// 将一条版本记录连同来源和清单类别交给跨节点归并器。
struct obj_ver_role
{
    // 保留条带低位的分片角色，按逻辑对象分组时再屏蔽它。
    object_id oid;
    // 同一逻辑对象按版本号从高到低检查，优先考虑较新的写入。
    uint64_t version;
    // 记录返回此条目的节点，用于核对布局并定向修正版本。
    osd_num_t osd_num;
    // 稳定记录可单独使一个版本入选，墓碑也按稳定记录处理。
    bool is_stable: 1;
    // 同版本出现删除标记时，分类阶段要把对应数据副本视为过期。
    bool is_tomb: 1;
};

// 定义所有清单共用的遍历顺序，使同对象同版本的各角色连续出现。
inline bool operator < (const obj_ver_role & a, const obj_ver_role & b)
{
    // ORDER BY inode ASC, stripe & ~STRIPE_MASK ASC, version DESC, role ASC, osd_num ASC
    // 先按 inode 分开不同对象空间。
    return a.oid.inode < b.oid.inode || a.oid.inode == b.oid.inode && (
        // 去掉角色位后比较条带，让同一条带的各分片进入同一组。
        (a.oid.stripe & ~STRIPE_MASK) < (b.oid.stripe & ~STRIPE_MASK) ||
        (a.oid.stripe & ~STRIPE_MASK) == (b.oid.stripe & ~STRIPE_MASK) && (
            // 版本降序使首个满足条件的版本就是本轮目标。
            a.version > b.version ||
            a.version == b.version && (
                // 同版本恢复完整条带比较，从而按低位角色排列。
                a.oid.stripe < b.oid.stripe ||
                // 同一角色存在多份时再按节点编号确定次序。
                a.oid.stripe == b.oid.stripe && a.osd_num < b.osd_num
            )
        )
    );
}

// A sorted run of one OSD's object list
// 借用一段已经有序且类别一致的 LIST 缓冲区，逐条推进游标。
struct obj_ver_run_t
{
    // cur 指向下一条待取记录，end 指向本段最后一条之后。
    obj_ver_id *cur, *end;
    // 整段来自同一节点，无需给缓冲区内每条记录另存来源。
    osd_num_t osd_num;
    // 两个标志由所在清单区间决定，分别表示稳定和墓碑。
    bool is_stable, is_tomb;

    // 查看当前段首而不移动游标，供堆比较和取出记录共用。
    obj_ver_role head() const
    {
        // 把原始对象版本与所在段的节点、稳定性和删除标记组合起来。
        return { .oid = cur->oid, .version = cur->version, .osd_num = osd_num, .is_stable = is_stable, .is_tomb = is_tomb };
    }
};

// Merges object lists in the walk order: copying and sorting millions of versions takes seconds
// 通过多路归并依次产出对象版本，避免把所有节点的清单复制到一张大表。
struct obj_ver_merge_t
{
    // 持有各有序段的游标，原始记录仍归协商上下文所有。
    std::vector<obj_ver_run_t> runs;
    // 堆只保留尚有记录的段指针，堆顶给出下一条应处理的记录。
    std::vector<obj_ver_run_t*> heap;

    // 反向比较段首，使标准堆优先弹出遍历顺序中最靠前的段。
    static bool run_after(const obj_ver_run_t *a, const obj_ver_run_t *b)
    {
        // 若乙段首应先处理，甲段在堆中的优先级就更低。
        return b->head() < a->head();
    }

    // 登记一个节点的一类清单，n 是该区间的记录数，空区间不产生段。
    void add(osd_num_t osd_num, obj_ver_id *buf, uint64_t n, bool is_stable, bool is_tomb)
    {
        // Same OSD in a run, so osd_num doesn't take part in the order
        // 检测逆序和必要时重排都沿用跨节点归并的对象版本顺序。
        auto less = [](const obj_ver_id & a, const obj_ver_id & b)
        {
            // 两条记录来源相同，只需填入含角色的对象编号和版本。
            return (obj_ver_role){ .oid = a.oid, .version = a.version } < (obj_ver_role){ .oid = b.oid, .version = b.version };
        };
        // 记住此前已登记的段数，回退排序时只撤销本次新增的段。
        size_t first = runs.size();
        // 第一段从当前清单区间的首条记录开始。
        uint64_t start = 0;
        // 逐对检查相邻记录，最后让游标走到区间末端以封闭尾段。
        for (uint64_t i = 1; i <= n; i++)
        {
            // 遇到逆序就从当前记录另起一段，到末端时短路避免越界读取。
            if (i == n || less(buf[i], buf[i-1]))
            {
                // 本次已登记 16 段又要新增一段时，改为整体排序该区间。
                if (runs.size()-first >= 16)
                {
                    // Not a few sorted runs (the new store lists objects unordered): sort it
                    // 先移除指向本区间的旧分段，保留其他节点和类别的段。
                    runs.resize(first);
                    // 在原缓冲区内重排这一类记录，不跨越稳定性或墓碑边界。
                    std::sort(buf, buf+n, less);
                    // 将重排后的全部记录作为一个有序段参与归并。
                    runs.push_back({ .cur = buf, .end = buf+n, .osd_num = osd_num, .is_stable = is_stable, .is_tomb = is_tomb });
                    // 整个区间已登记，不能再按原游标重复切段。
                    return;
                }
                // 登记从 start 到 i 之前的有序记录，沿用本区间的来源标志。
                runs.push_back({ .cur = buf+start, .end = buf+i, .osd_num = osd_num, .is_stable = is_stable, .is_tomb = is_tomb });
                // 逆序处的当前记录留给下一段，避免漏掉段首。
                start = i;
            }
        }
    }

    // 全部清单登记完毕后再建堆，避免段向量扩容使堆中指针失效。
    void start()
    {
        // 清除旧的段指针，按当前段集合重新建立归并顺序。
        heap.clear();
        // 每个有序段只用一个游标参与段首竞争。
        for (auto & run: runs)
            // 保存段本身的地址，使取出记录时能直接推进对应游标。
            heap.push_back(&run);
        // 按段首的对象和版本顺序建立优先堆。
        std::make_heap(heap.begin(), heap.end(), run_after);
    }

    // 向调用者交付下一条完整记录，所有段都耗尽后才返回假。
    bool next(obj_ver_role & ov)
    {
        // 堆空表示没有剩余版本，调用者此时还要结算最后一个对象。
        if (!heap.size())
            return false;
        // 把优先级最高的段移到末尾，前面的段仍维持堆序。
        std::pop_heap(heap.begin(), heap.end(), run_after);
        // 取回刚移出的段，以便只推进这一份清单。
        auto run = heap.back();
        // 游标移动前复制当前记录及来源，供对象分类器保存。
        ov = run->head();
        // 标记这一条已消费，下一次比较使用新的段首。
        run->cur++;
        // 段内仍有记录时按新段首重新参与归并。
        if (run->cur < run->end)
            // 仅把末尾更新过的段重新插入已有堆。
            std::push_heap(heap.begin(), heap.end(), run_after);
        else
            // 耗尽的段直接移除，避免后续比较解引用尾后指针。
            heap.pop_back();
        // 即使刚取出最后一条，本次仍成功向调用者交付了记录。
        return true;
    }
};

// 汇总一个节点上一种分片的版本边界，供生成局部修正动作。
struct obj_piece_ver_t
{
    // 此位置实际出现的最高版本，可能高于最终选定版本。
    uint64_t max_ver = 0;
    // 此位置的最高稳定版本，零表示未见稳定记录。
    uint64_t stable_ver = 0;
    // 不超过目标的最高本地版本，零表示回滚时没有可保留版本。
    uint64_t max_target = 0;
};

// 在一次 PG 清单扫描中复用对象缓冲区和候选版本的统计信息。
struct pg_obj_state_check_t
{
    // 分类结果、版本限制和后续修正动作写回正在协商的 PG。
    pg_t *pg;
    // 复制池按持有节点核对副本，其他方案按分片角色核对。
    bool replicated = false;
    // 按统一次序读取本轮所有节点的三类清单。
    obj_ver_merge_t merge;
    // Versions of the current object
    // 只暂存当前逻辑对象的各版本和位置，结算后复用容量。
    std::vector<obj_ver_role> list;
    // 当前正在统计的记录下标，循环结束时指向对象区间末端。
    int list_pos;
    // 前一对界定整个对象，后一对界定候选或选中版本，结束下标均不包含在内。
    int obj_start = 0, obj_end = 0, ver_start = 0, ver_end = 0;
    // 去掉分片角色后的对象键，供异常索引和版本限制共用。
    object_id oid = { 0 };
    // 归并后首条记录的版本，用于识别目标之上仍有残留写入的对象。
    uint64_t max_ver = 0;
    // 正在累计角色和稳定记录的候选版本号。
    uint64_t last_ver = 0;
    // 首个满足选择条件的版本，零表示还未找到可采用的版本。
    uint64_t target_ver = 0;
    // 按候选版本累计记录数、角色位图、不同角色数、稳定数和位置不符数。
    uint64_t n_copies = 0, has_roles = 0, n_roles = 0, n_stable = 0, n_mismatched = 0;
    // 跨版本保留未稳定记录数和选定目标前检查出的非法角色数。
    uint64_t n_unstable = 0, n_invalid = 0;
    // 目标版本中只要有一条墓碑，就沿删除标记路径分类。
    bool target_tomb = false;
    // 构造异常对象的完整位置集合，包括后续必须清理的旧副本。
    pg_osd_set_t osd_set;
    // 沿用调用者的日志级别，不参与版本选择和分类。
    int log_level;

    // 遍历归并结果并在所有对象结算后决定 PG 能否激活。
    void walk();
    // 对已经收齐记录的单个对象执行完整的选版和分类流程。
    void check_object();
    // 用首条记录确定逻辑对象和最高版本，清空上一对象的统计。
    void start_object();
    // 逐条核对候选版本，跨版本时决定是否锁定上一候选。
    void handle_version();
    // 结算末尾候选，安排版本修正并登记对象实际布局。
    void finish_object();
};

// 从各节点清单重新计算对象数量和 PG 状态，最后统一判断激活条件。
void pg_obj_state_check_t::walk()
{
    // 本轮重新累计无需异常布局索引的对象。
    pg->clean_count = 0;
    // 清除上一轮总数，避免重新协商时重复计入对象。
    pg->total_count = 0;
    // 清空原阶段位，接下来由各对象累积本轮异常标志。
    pg->state = 0;
    // 暂存归并器交付的一条带来源记录。
    obj_ver_role ov;
    // 所有清单已登记完毕，现在可以固定各段地址并建堆。
    merge.start();
    // 按对象连续、版本降序的次序收集记录，直到所有段耗尽。
    while (merge.next(ov))
    {
        // inode 或去角色条带变化才算换对象，同一条带的其他角色仍归本组。
        if (list.size() && (list[0].oid.inode != ov.oid.inode ||
            (list[0].oid.stripe & ~STRIPE_MASK) != (ov.oid.stripe & ~STRIPE_MASK)))
        {
            // 先结算并清空上一对象，避免把新对象首条记录混入旧组。
            check_object();
        }
        // 保存当前版本及其节点信息，供选版后再次按位置汇总。
        list.push_back(ov);
    }
    // 最后一个对象没有下一组触发边界，空清单则无需结算。
    if (list.size())
    {
        // 补做末组检查，使最后一个对象同样参与 PG 状态判断。
        check_object();
    }
    // 任一对象发现非法角色就不能按当前池布局提供服务。
    if (pg->state & PG_HAS_INVALID)
    {
        // Stop PGs with "invalid" objects
        // 用不完整和非法标志覆盖已累计的其他状态，禁止进入活跃阶段。
        pg->state = PG_INCOMPLETE | PG_HAS_INVALID;
        // 跳过后面的激活逻辑，清单释放仍由外层负责。
        return;
    }
    // 上游已检查最小成员数，这里只判断当前目标是否达到配置宽度。
    if (pg->pg_cursize < pg->pg_size)
    {
        // Activate as degraded
        // Current OSD set will be added into target_history on first write
        // 即使现有对象都齐全，写集合缺员也要标记整组降级。
        pg->state |= PG_DEGRADED;
    }
    // 保留对象异常位并激活 PG，后续才能调度版本修正和恢复。
    pg->state |= PG_ACTIVE;
    // 潜在持有者还包括历史节点，当前写集合齐全也可能有人失联。
    if (pg->cur_peers.size() < pg->all_peers.size())
    {
        // 标明离线节点可能仍有残留数据，恢复调度据此暂缓墓碑清理。
        pg->state |= PG_LEFT_ON_DEAD;
    }
}

// 处理一个逻辑对象的全部版本，完成后释放本组记录供下一对象复用。
void pg_obj_state_check_t::check_object()
{
    // 每个对象都从暂存向量的第一条记录开始检查。
    list_pos = 0;
    // 先取最高版本并初始化候选统计，再消费首条记录。
    start_object();
    // 选定目标后仍扫描剩余记录，以统计旧版本中的未稳定写入。
    for (; list_pos < list.size(); list_pos++)
    {
        // 在版本交界处结算上一候选，并按需累计当前记录。
        handle_version();
    }
    // 全部记录已到齐，可以确定回滚边界和异常对象所属索引。
    finish_object();
    // 分类已复制所需位置，清空记录但保留向量容量。
    list.clear();
}

// 从降序清单的首条记录建立当前对象的候选版本和统计起点。
void pg_obj_state_check_t::start_object()
{
    // 记住整个对象的起点，后续汇总修正动作时还要回看较新版本。
    obj_start = list_pos;
    // 屏蔽角色位，让同一条带的所有分片共享一个对象索引键。
    oid = { .inode = list[list_pos].oid.inode, .stripe = list[list_pos].oid.stripe & ~STRIPE_MASK };
    // 首条记录既是最高观测版本，也是第一个待核对的候选。
    last_ver = max_ver = list[list_pos].version;
    // 清除上一对象的决定，当前最高版本仍须满足入选条件。
    target_ver = 0;
    // 首个候选从对象首条开始，换版本后再移动起点。
    ver_start = list_pos;
    // 新对象尚未看到任何角色、稳定副本或位置偏差。
    has_roles = n_copies = n_roles = n_stable = n_mismatched = 0;
    // 这两个计数仅在换对象时清零，换候选版本时继续保留。
    n_unstable = n_invalid = 0;
}

// 在候选版本结束时判断能否采用它，并核对尚未选定目标的记录。
void pg_obj_state_check_t::handle_version()
{
    // A version becomes target if it's stable (possibly acked) or unstable but recoverable.
    // A higher threshold than the history check (pg_data_size) would let a peering without
    // some holders roll back a version already stabilized on them; holders of unstable
    // target versions go to the history, so such a peering doesn't activate instead
    // 换版本时检查上一组，有稳定记录或不同分片角色已够重建即可入选。
    if (!target_ver && last_ver != list[list_pos].version && (n_stable > 0 || n_roles >= pg->pg_data_size))
    {
        // 归并顺序由新到旧，首次满足条件后不再用更旧版本替换。
        target_ver = last_ver;
        // 当前记录已属于下一版本，恰好是目标区间的尾后位置。
        ver_end = list_pos;
    }
    // 目标一旦确定就冻结其角色和布局统计，后续旧记录只参与全对象检查。
    if (!target_ver)
    {
        // 上一版本未达门槛时，改从当前这组较旧记录重新选版。
        if (last_ver != list[list_pos].version)
        {
            // 保存新候选的首条位置，供选中后枚举持有者。
            ver_start = list_pos;
            // 不同版本的角色不能拼在一起凑够恢复门槛。
            has_roles = n_copies = n_roles = n_stable = n_mismatched = 0;
            // 更新候选版本，后续同版本记录继续累加到这一组。
            last_ver = list[list_pos].version;
        }
        // 从条带低位取出分片角色，随后校验其能否作为布局下标。
        unsigned replica = (list[list_pos].oid.stripe & STRIPE_MASK);
        // 记录候选版本出现的份数，复制池用它与当前目标数量比较。
        n_copies++;
        // 复制对象只允许角色零，任何方案的角色都不能达到或超过配置宽度。
        if (replicated && replica > 0 || replica >= pg->pg_size)
        {
            printf("Object %jx:%jx has invalid chunk number: %u > %ju\n", list[list_pos].oid.inode,
                list[list_pos].oid.stripe, replica, replicated ? 0 : pg->pg_size);
            // 保留非法记录计数且跳过角色访问，结算时阻止整个 PG 激活。
            n_invalid++;
        }
        else
        {
            // 只有角色合法的稳定数据或墓碑才能作为稳定版本证据。
            if (list[list_pos].is_stable)
            {
                // 一条稳定记录就足以保留该版本，能否重建在分类时另判。
                n_stable++;
            }
            // 复制副本彼此可替代，只检查持有者是否属于当前写集合。
            if (replicated)
            {
                int i;
                // 逐槽查找实际节点，找到任一匹配位置即可停止。
                for (i = 0; i < pg->cur_set.size(); i++)
                {
                    // 清单来源仍是当前目标之一，这份复制数据没有放错节点。
                    if (pg->cur_set[i] == list[list_pos].osd_num)
                    {
                        break;
                    }
                }
                // 走完整个写集合仍未命中，说明副本留在集合之外。
                if (i == pg->cur_set.size())
                {
                    // 累计错位副本，待完整性检查通过后再判断是否需要迁移。
                    n_mismatched++;
                }
            }
            // 纠删码必须同时核对角色归属和不同角色的可用数量。
            else
            {
                // 节点即使在写集合中，也须与该分片指定的角色槽一致。
                if (pg->cur_set[replica] != list[list_pos].osd_num)
                {
                    // 错位分片仍可参与重建，另记其后续迁移需求。
                    n_mismatched++;
                }
                // 同一角色落在多个节点也只能贡献一份独立的重建信息。
                if (!(has_roles & ((uint64_t)1 << replica)))
                {
                    // 标记本候选已见过此角色，后续重复副本不再增加角色数。
                    has_roles = has_roles | ((uint64_t)1 << replica);
                    // 只有纠删码分支累计不同角色，复制池不能靠未稳定副本数入选。
                    n_roles++;
                }
            }
        }
    }
    // 未稳定记录可能位于目标之上或之下，选定版本后也不能停止统计。
    if (!list[list_pos].is_stable)
    {
        // 只要出现过未稳定写入，结算时就需要逐位置检查版本边界。
        n_unstable++;
    }
}

// 将选版结果转换为逐位置修正动作、对象分类及 PG 汇总状态。
void pg_obj_state_check_t::finish_object()
{
    // 最后一组没有下一版本触发检查，沿用相同的稳定或可重建条件。
    if (!target_ver && (n_stable > 0 || n_roles >= pg->pg_data_size))
    {
        // Stable (possibly acked) or recoverable unstable - see handle_version()
        // 之前未选中更高版本时，才采用末尾候选。
        target_ver = last_ver;
        // 此时游标已走完对象，末尾候选的结束位置与对象末端相同。
        ver_end = list_pos;
    }
    // 保存全对象的尾后下标，后续还要检查目标之外的版本。
    obj_end = list_pos;
    // 清除上一对象的删除结论，只依据当前目标版本判断。
    target_tomb = false;
    // 没有目标时版本区间尚未确定，不能据此识别墓碑。
    if (target_ver)
    {
        // 只查选中版本，较旧删除标记不能覆盖后来的重建数据。
        for (int i = ver_start; i < ver_end; i++)
        {
            // 同版本数据与墓碑并存时，以存在删除标记为准。
            if (list[i].is_tomb)
            {
                // 标记整个目标版本为删除状态，后面单独收集过期数据位置。
                target_tomb = true;
                // 已有一条墓碑即可确定删除语义，无需继续寻找其他墓碑。
                break;
            }
        }
    }
    // Remember the decision
    // 从无布局异常开始分类，版本修正需求由独立的动作表记录。
    uint64_t state = 0;
    // 选版期间出现非法角色时，不能再用当前方案解释这些位置。
    if (n_invalid > 0)
    {
        // It's not allowed to change the replication scheme for a pool other than by recreating it
        // So we must bring the PG offline
        // 本对象按不完整处理，下面直接退出，不写入常规异常索引。
        state = OBJ_INCOMPLETE;
        // 将非法角色上报到 PG，整轮扫描结束后统一拒绝激活。
        pg->state |= PG_HAS_INVALID;
        // 虽然无法按现有布局分类，仍将此逻辑对象计入总数。
        pg->total_count++;
        // 不为非法布局生成回滚、稳定化或读取位置。
        return;
    }
    // 存在未稳定记录时才需要扫描各位置的版本差异。
    if (n_unstable > 0)
    {
        // 提醒调度器检查版本修正队列，实际动作可能在逐位置核对后为空。
        pg->state |= PG_HAS_UNCLEAN;
        // 同一角色在不同节点上的稳定进度可能不同，按具体位置分别汇总。
        std::unordered_map<obj_piece_id_t, obj_piece_ver_t> pieces;
        // 记录是否有动作会把目标版本变为稳定，以决定是否补充持有者历史。
        bool stabilize_target = false;
        // 从最高版本扫到最低版本，覆盖被跳过的新写入和仍可保留的旧版本。
        for (int i = obj_start; i < obj_end; i++)
        {
            // 以含角色的分片编号和来源节点取得该位置独立的版本边界。
            auto & pcs = pieces[(obj_piece_id_t){ .oid = list[i].oid, .osd_num = list[i].osd_num }];
            // 记录按版本递减，第一次遇到该位置就得到其最高版本。
            if (!pcs.max_ver)
            {
                // 保存本地最高版本，用于判断是否写到了目标之上。
                pcs.max_ver = list[i].version;
            }
            // 仅采纳该位置遇到的第一条稳定记录，后续稳定版本只会更旧。
            if (list[i].is_stable && !pcs.stable_ver)
            {
                // 该位置已经稳定到这里，后续只需考虑更高的保留版本。
                pcs.stable_ver = list[i].version;
            }
            // 跳过高于目标的版本，寻找本地实际存在的最高可保留版本。
            if (list[i].version <= target_ver && !pcs.max_target)
            {
                // 节点未持有目标时，这个回滚边界可以低于目标版本。
                pcs.max_target = list[i].version;
            }
        }
        // 每个分片位置独立决定是否回滚、是否还需稳定保留版本。
        for (auto pp: pieces)
        {
            // 接下来只比较这一位置的三个版本边界。
            auto & pcs = pp.second;
            // 最高版本已经稳定的位置无需在这里安排修正。
            if (pcs.stable_ver < pcs.max_ver)
            {
                // 为该分片和节点取得同一条待办记录，允许同时登记两类动作。
                auto & act = pg->flush_actions[pp.first];
                // osd_set doesn't include rollback/stable states, so don't include them in the state code either
                // 本地最高版本越过协商目标，必须撤销多出来的未稳定写入。
                if (pcs.max_ver > target_ver)
                {
                    // 请求组批时将此位置加入回滚清单。
                    act.rollback = true;
                    // 回滚到实际存在的可保留版本，无可保留版本时上限为零。
                    act.rollback_to = pcs.max_target;
                }
                // 比较稳定进度与修正后留下的最高版本，避免稳定即将撤销的数据。
                if (pcs.stable_ver < (pcs.max_ver > target_ver ? pcs.max_target : pcs.max_ver))
                {
                    // 保留的数据尚未稳定，另向该节点提交稳定化请求。
                    act.make_stable = true;
                    // 需要回滚时稳定至回滚边界，否则稳定至本地最高版本。
                    act.stable_to = pcs.max_ver > target_ver ? pcs.max_target : pcs.max_ver;
                    // 任一位置要稳定到目标版本，就保留补记历史的决定。
                    stabilize_target = stabilize_target || act.stable_to == target_ver;
                }
            }
        }
        // 目标版本将分节点逐步稳定，后续协商必须能检查这组持有者。
        if (stabilize_target)
        {
            // The flush stabilizes the target version one OSD at a time. Put the OSDs holding
            // it into the history, so that a peering without some of them doesn't roll it back
            // 收集目标的所有持有节点，包括本轮无需再稳定的节点。
            std::vector<osd_num_t> holders;
            // 只遍历目标版本的记录，排除仅有其他版本的节点。
            for (int i = ver_start; i < ver_end; i++)
            {
                // 历史检查按节点可达性计数，这里提取节点而非分片编号。
                holders.push_back(list[i].osd_num);
            }
            // 排序后相同节点相邻，也能与有序历史集合直接比较。
            std::sort(holders.begin(), holders.end());
            // 一个节点持有多个角色时只能在历史集合中出现一次。
            holders.erase(std::unique(holders.begin(), holders.end()), holders.end());
            // 在已有历史中查找这组持有者应处的位置。
            auto it = std::lower_bound(pg->target_history.begin(), pg->target_history.end(), holders);
            // 只有完全相同的持有者集合尚未登记时才扩充历史。
            if (it == pg->target_history.end() || *it != holders)
            {
                // 按序插入，调用者会同步历史缓存并在版本修正前安排上报。
                pg->target_history.insert(it, holders);
            }
        }
    }
    // 没有可采用的版本时，前面仍可能已经安排了回滚到零的动作。
    if (!target_ver)
    {
        // 不把这些未成立的写入计入对象总数，也不建立常规布局索引。
        return;
    }
    // 稳定的纠删码数据即使缺片也可入选，角色不足恢复门槛时归为不完整。
    if (!target_tomb && !replicated && n_roles < pg->pg_data_size)
    {
        if (log_level > 1)
        {
            printf("Object is incomplete: %jx:%jx version=%ju/%ju\n", oid.inode, oid.stripe, target_ver, max_ver);
        }
        // 保留该版本的实际位置，不能用较旧但完整的版本替代它。
        state = OBJ_INCOMPLETE;
        // 标记组内存在不完整对象，区别于整个 PG 无法激活。
        pg->state = pg->state | PG_HAS_INCOMPLETE;
    }
    // 非墓碑数据可恢复但少于在线目标数时降级，复制看份数，纠删码看角色数。
    else if (!target_tomb && (replicated ? n_copies : n_roles) < pg->pg_cursize)
    {
        if (log_level > 1)
        {
            printf("Object is degraded: %jx:%jx version=%ju/%ju\n", oid.inode, oid.stripe, target_ver, max_ver);
        }
        // 先归入补副本或补片队列，即使同时错位也优先处理缺失。
        state = OBJ_DEGRADED;
        // 让恢复调度器知道本组存在需要补齐的对象。
        pg->state = pg->state | PG_HAS_DEGRADED;
    }
    // 未归入不完整或降级时，再检查目标版本是否位于错误节点。
    else if (n_mismatched > 0)
    {
        if (log_level > 2)
        {
            printf("Object is misplaced: %jx:%jx version=%ju/%ju\n", oid.inode, oid.stripe, target_ver, max_ver);
        }
        // 记录布局偏差，供后续迁移或墓碑清理识别。
        state |= OBJ_MISPLACED;
        // 汇总本组的错位状态，供调度器和状态上报使用。
        pg->state = pg->state | PG_HAS_MISPLACED;
    }
    // 删除标记可与错位同时存在，但不按数据副本缺少来降级。
    if (target_tomb)
    {
        // 保留此前已判定的错位位，并让读路径识别对象已经删除。
        state |= OBJ_TOMB;
        // 即使没有其他布局异常，也需要安排后续墓碑清理。
        pg->state = pg->state | PG_HAS_TOMB;
    }
    if (log_level > 1 && (state & (OBJ_INCOMPLETE | OBJ_DEGRADED)) ||
        log_level > 2 && (state & OBJ_MISPLACED))
    {
        for (int i = obj_start; i < obj_end; i++)
        {
            printf("v%ju present on: osd %ju, role %jd%s\n", list[i].version, list[i].osd_num,
                (list[i].oid.stripe & STRIPE_MASK),
                list[i].is_tomb ? " (tombstone)" : (list[i].is_stable ? " (stable)" : ""));
        }
    }
    // 到这里已有目标版本，数据对象和墓碑都按一个逻辑对象计数。
    pg->total_count++;
    // 墓碑与同版本残留数据必须分开登记，避免把旧数据当作有效目标。
    if (target_tomb)
    {
        // 丢弃上一对象的临时位置，先重建删除标记所在集合。
        osd_set.clear();
        // 第一遍只收集目标版本上的墓碑持有者。
        for (int i = ver_start; i < ver_end; i++)
        {
            // 跳过同版本数据，留给下一遍登记为过期副本。
            if (list[i].is_tomb)
            {
                // Data copies at the tombstone version don't count as target copies
                // 保存墓碑的角色和节点，并以 LOC_TOMB 区别于实际数据。
                osd_set.push_back((pg_obj_loc_t){
                    .role = (list[i].oid.stripe & STRIPE_MASK),
                    .osd_num = list[i].osd_num,
                    .loc_bad = target_tomb ? (uint32_t)LOC_TOMB : 0,
                });
            }
        }
        // 第二遍查找版本号与删除标记相同、内容却仍为数据的记录。
        for (int i = ver_start; i < ver_end; i++)
        {
            // 墓碑已在前一遍登记，此处仅补充需要清除的数据位置。
            if (!list[i].is_tomb)
            {
                // Data copies at the tombstone version count as outdated
                // 保留实际节点和角色供清理，过期标志阻止它进入读目标。
                osd_set.push_back((pg_obj_loc_t){
                    .role = (list[i].oid.stripe & STRIPE_MASK),
                    .osd_num = list[i].osd_num,
                    .loc_bad = LOC_OUTDATED,
                });
                // 没有优先级更高的缺片分类时，将残留数据计为错位。
                if (!(state & (OBJ_INCOMPLETE | OBJ_DEGRADED)))
                {
                    // 墓碑仍为主分类，同时记录存在多余的数据副本。
                    state |= OBJ_MISPLACED;
                    // 把同版本残留数据造成的错位汇总到 PG。
                    pg->state = pg->state | PG_HAS_MISPLACED;
                }
            }
        }
    }
    // 普通数据只有布局异常或目标之后还有旧版本时才需要构造位置集合。
    else if (state != 0 || ver_end < obj_end)
    {
        // 从空集合开始登记本对象的目标版本位置。
        osd_set.clear();
        // 先放入所有有效目标位置，为后续识别独立的旧副本提供依据。
        for (int i = ver_start; i < ver_end; i++)
        {
            // 此分支目标是数据，保留角色和实际持有者且不标过期。
            osd_set.push_back((pg_obj_loc_t){
                .role = (list[i].oid.stripe & STRIPE_MASK),
                .osd_num = list[i].osd_num,
                .loc_bad = target_tomb ? (uint32_t)LOC_TOMB : 0,
            });
        }
    }
    // 目标区间后面仍有更旧版本时，检查是否还有未登记的物理位置。
    if (ver_end < obj_end)
    {
        // The state lists every OSD with any version of the object, each role on an OSD once.
        // Older pieces on their target OSDs are listed too: if the target version is lost, they're all that is left
        // 从目标版本之后开始，较新的未入选写入由前面的回滚计划处理。
        for (int i = ver_end; i < obj_end; i++)
        {
            int j;
            // 对照已收集的目标和旧位置，避免同一分片位置重复登记。
            for (j = 0; j < osd_set.size(); j++)
            {
                // Only the same role at the same OSD subsumes this copy: an older
                // version of the same piece on the same OSD is behind the target.
                // The same OSD holding this piece at another role is a stale copy
                // it must not be forgotten - deletes and cleanup have to reach it
                // 节点和角色必须同时匹配，同一节点的另一角色仍需独立清理。
                if (osd_set[j].osd_num == list[i].osd_num &&
                    osd_set[j].role == (list[i].oid.stripe & STRIPE_MASK))
                {
                    // 已知位置足以覆盖这条旧记录，不再新增副本位置。
                    break;
                }
            }
            // 未找到相同节点与角色，说明这里还有一份独立的旧副本。
            if (j >= osd_set.size())
            {
                // 将旧位置标为过期，保留删除路径所需信息并排除正常读取。
                osd_set.push_back((pg_obj_loc_t){
                    .role = (list[i].oid.stripe & STRIPE_MASK),
                    .osd_num = list[i].osd_num,
                    .loc_bad = LOC_OUTDATED,
                });
                // 已有不完整或降级分类时保留原优先级，不另改作错位对象。
                if (!(state & (OBJ_INCOMPLETE | OBJ_DEGRADED)))
                {
                    // 即使目标位置全部正确，额外的旧副本也需要后续清理。
                    state |= OBJ_MISPLACED;
                    // 通知 PG 的异常汇总，本组仍有多余位置。
                    pg->state = pg->state | PG_HAS_MISPLACED;
                }
            }
        }
    }
    // 仍有高于目标的版本时，直接读取最新版本可能看到待回滚的写入。
    if (target_ver < max_ver)
    {
        // 按逻辑对象固定读版本，成功完成对应修正批次后再解除限制。
        pg->ver_override[oid] = target_ver;
    }
    // 布局没有异常即可按正常对象计数，版本修正仍可独立等待执行。
    if (state == 0)
    {
        // 正常对象沿用当前写集合，不占用异常布局字典条目。
        pg->clean_count++;
    }
    else
    {
        // 将异常对象关联到共享布局，让读写和后台恢复可按对象查找。
        pg->add_object_to_state(oid, state, osd_set);
    }
}

// 按实际位置复用读目标和状态，再把对象登记到优先级最高的异常索引。
pg_osd_set_state_t* pg_t::add_object_to_state(const object_id oid, const uint64_t state, const pg_osd_set_t & osd_set)
{
    // 字典键是完整位置向量，查找时也会比较位置标志及条目顺序。
    auto it = state_dict.find(osd_set);
    // 首次遇到这种布局才需要计算候选读节点。
    if (it == state_dict.end())
    {
        // 复制方案保存候选节点列表，纠删码方案保存按角色排列的节点表。
        std::vector<osd_num_t> read_target;
        // 单独记录是否选到实际位置，补零后的向量长度不能表示可读性。
        bool found = false;
        // 第一轮同时排除过期和损坏位置，其他标志由对象状态路径解释。
        uint32_t bad_mask = (LOC_OUTDATED | LOC_CORRUPTED);
retry:
        // 复制池没有固定的数据角色，符合条件的副本依次进入候选列表。
        if (scheme == POOL_SCHEME_REPLICATED)
        {
            // 遍历全部实际位置，包括当前写集合之外仍可使用的副本。
            for (auto & o: osd_set)
            {
                // 当前过滤条件未排除此位置时才允许将其列为候选。
                if (!(o.loc_bad & bad_mask))
                {
                    // 复制数据可互换，按位置顺序追加节点即可。
                    read_target.push_back(o.osd_num);
                    // 已找到候选，后面无需放宽损坏位置的过滤条件。
                    found = true;
                }
            }
            // 下游按配置宽度访问数组，候选不足时需要补足空槽。
            if (read_target.size() < pg_size)
            {
                // FIXME: This is because we then use .data() and assume it's at least <pg_size> long
                // 新增槽位初始化为零，不把缺失副本伪装成可用节点。
                read_target.resize(pg_size);
            }
        }
        // 纠删码必须保持角色下标，缺失角色不能由其他分片顺移填补。
        else
        {
            // 预留全部角色槽，未找到对应节点的角色保持为零。
            read_target.resize(pg_size);
            // 逐一检查各角色的实际位置，按角色写入读目标。
            for (auto & o: osd_set)
            {
                // 被当前掩码排除的分片不参与读目标选择。
                if (!(o.loc_bad & bad_mask))
                {
                    // 同一角色有多个合格位置时，后遇到的节点覆盖前一个。
                    read_target[o.role] = o.osd_num;
                    // 任一角色有候选就结束放宽过滤的判断，无需等到角色齐全。
                    found = true;
                }
            }
        }
        // 仅在首轮一个候选都没有时尝试损坏副本，缺少部分角色不会触发重试。
        if (!found && (bad_mask & LOC_CORRUPTED))
        {
            // Allow to try reading corrupted copies in rare cases when the object is corrupted on all OSDs
            // 第二轮仍禁止旧版本进入读目标，只放宽对损坏标志的限制。
            bad_mask = LOC_OUTDATED;
            // 清除首轮补出的零槽，复制方案重试时从头追加。
            read_target.clear();
            // 新掩码已移除损坏位，即使仍找不到候选也不会再次重试。
            goto retry;
        }
        // 将过滤得到的读目标和未过滤的完整布局一并存入共享字典。
        state_dict[osd_set] = {
            // 读路径直接使用这份候选数组，无需每次重扫位置标志。
            .read_target = read_target,
            // 完整布局留给删除、修复及状态释放时的字典查找。
            .osd_set = osd_set,
            // 首次建项时保存该布局对应的对象状态位。
            .state = state,
            // 当前对象是这份布局的首个使用者，在途引用另行计数。
            .object_count = 1,
        };
        // 重新取得新建条目的迭代器，供对象索引保存其值地址。
        it = state_dict.find(osd_set);
    }
    else
    {
        // 相同位置向量复用原状态，只增加关联对象数。
        it->second.object_count++;
    }
    // 多个状态位同时存在时优先索引墓碑，避免残留错位数据被当成活对象。
    if (state & OBJ_TOMB)
    {
        // 读路径和删除清理都可按逻辑对象找到墓碑布局。
        tomb_objects[oid] = &it->second;
        // 运行时删除也可直接调用本方法，因此这里同步设置 PG 墓碑位。
        this->state |= PG_HAS_TOMB;
    }
    // 非墓碑对象若副本内容不一致，优先保留冲突分类。
    else if (state & OBJ_INCONSISTENT)
    {
        // 让后续读取和校验能找到存在分歧的实际位置。
        inconsistent_objects[oid] = &it->second;
    }
    // 无法重建的对象单独索引，不能当作普通缺副本对象补写。
    else if (state & OBJ_INCOMPLETE)
    {
        // 保存不完整对象仍能找到的分片布局。
        incomplete_objects[oid] = &it->second;
    }
    // 对可恢复但份数不足的对象，补齐数据优先于迁移错位副本。
    else if (state & OBJ_DEGRADED)
    {
        // 恢复调度器从这个索引挑选需要补副本或补片的对象。
        degraded_objects[oid] = &it->second;
    }
    // 未命中更高优先级分类时，才把对象交给错位迁移路径。
    else if (state & OBJ_MISPLACED)
    {
        // 登记实际布局，供后台重平衡定位旧节点和目标节点。
        misplaced_objects[oid] = &it->second;
    }
    // 返回字典持有的状态地址，调用者跨异步阶段使用时另行增加引用。
    return &it->second;
}

// FIXME: Write at least some tests for this function
// 收齐节点清单后同步计算 PG 的版本、对象布局和后续修正计划。
void pg_t::calc_object_states(int log_level)
{
    // 本次扫描独享归并游标和单对象暂存区，计算结束后自动销毁。
    pg_obj_state_check_t st;
    // 将调用者指定的输出级别传给对象检查器。
    st.log_level = log_level;
    // 检查器直接向当前 PG 写入异常索引、历史和待办动作。
    st.pg = this;
    // 预先区分复制与纠删码，后续逐条检查时采用对应的角色规则。
    st.replicated = (this->scheme == POOL_SCHEME_REPLICATED);
    // 借用已收齐的协商结果，全部归并完成后由本方法释放。
    auto ps = peering_state;
    // Epoch must never go back: base it on the last epoch persisted in etcd, not on 0.
    // Bumped epochs are reported to etcd before any write with a higher version starts,
    // so a recreated object can never allocate versions below its own history
    // 已上报纪元是下限，即使当前清单为空也不能回到更早的纪元。
    epoch = reported_epoch;
    // 逐节点核对清单长度和版本纪元，再登记各自的有序区间。
    for (auto & it: ps->list_results)
    {
        // 以返回的版本条目总数确定当前缓冲区的分段边界。
        auto n = it.second.total_count;
        // 稳定前缀最多覆盖整个清单，避免计算剩余长度时下溢。
        auto nstab = std::min(it.second.stable_count, n);
        // 墓碑尾段只能占用稳定前缀之后的剩余条目。
        auto ntomb = std::min(it.second.tombstone_count, n-nstab);
        // 各归并段直接引用这块内存，扫描结束前不能释放。
        obj_ver_id *buf = it.second.buf;
        // 所有清单条目都参与纪元计算，包括未入选写入和墓碑。
        for (uint64_t i = 0; i < n; i++)
        {
            // 右移去掉纪元内的版本低位，仅比较版本高位携带的纪元。
            if ((buf[i].version >> (64-PG_EPOCH_BITS)) > epoch)
            {
                // 看到更高纪元就提高本轮起点，后续节点只能继续提高它。
                epoch = (buf[i].version >> (64-PG_EPOCH_BITS));
            }
        }
        // LIST returns [stable][unstable][tombstones]
        // 将开头的稳定数据登记为可直接支持选版的普通记录。
        st.merge.add(it.first, buf, nstab, true, false);
        // 中间剩余条目为未稳定写入，后续需检查可恢复性及修正动作。
        st.merge.add(it.first, buf+nstab, n-nstab-ntomb, false, false);
        // 末尾墓碑同时带稳定和删除标志，参与选版且保留删除语义。
        st.merge.add(it.first, buf+n-ntomb, ntomb, true, true);
    }
    // Walk over merged lists and check object states
    // 归并所有节点的版本并完成对象分类，此时尚未发出修正请求。
    st.walk();
    // 归并器不会再读取清单，逐节点回收由 LIST 回调移交的缓冲区。
    for (auto & it: ps->list_results)
    {
        // 分类和动作表已保存所需字段，可以释放原始版本数组。
        free(it.second.buf);
        // 清除已释放的地址，避免结果记录继续指向失效内存。
        it.second.buf = NULL;
    }
    // 本轮结果已全部消费，移除节点到清单的映射。
    ps->list_results.clear();
    // 只有状态恰为纯活跃时沿用纪元，附带异常位或无法激活都会进入此分支。
    if (this->state != PG_ACTIVE)
    {
        // 递增前断言纪元尚未用尽版本高位可表示的范围。
        assert(epoch != (((uint64_t)1 << PG_EPOCH_BITS)-1));
        // 划出新纪元，后续写入或版本修正需按上报进度决定是否等待。
        epoch++;
    }
    if (log_level > 0)
    {
        std::string osd_set_desc;
        for (auto & osd_num: target_set)
        {
            osd_set_desc += (osd_set_desc == "" ? "" : ", ")+std::to_string(osd_num);
        }
        printf(
            "[PG %u/%u] %ju clean objects on target OSD set %s\n",
            pool_id, pg_num, clean_count, osd_set_desc.c_str()
        );
        for (auto & stp: state_dict)
        {
            osd_set_desc = "";
            for (auto & loc: stp.first)
            {
                osd_set_desc += (osd_set_desc == "" ? "" : ", ")+
                    std::to_string(loc.osd_num)+
                    (st.replicated ? "" : "("+std::to_string(loc.role)+")")+
                    (loc.loc_bad & LOC_OUTDATED ? "(old)" : "")+
                    (loc.loc_bad & LOC_TOMB ? "(tomb)" : "")+
                    (loc.loc_bad & LOC_CORRUPTED ? "(corrupted)" : "")+
                    (loc.loc_bad & LOC_INCONSISTENT ? "(inconsistent)" : "");
            }
            printf("[PG %u/%u] %ju objects on OSD set %s\n", pool_id, pg_num, stp.second.object_count, osd_set_desc.c_str());
        }
    }
    // 收齐清单并完成分类后，销毁这轮协商的临时上下文。
    delete ps;
    // 清除 PG 上的协商指针，版本修正和数据恢复仍由外层继续调度。
    peering_state = NULL;
}

void pg_t::print_state()
{
    printf(
        "[PG %u/%u] is %s%s%s%s%s%s%s%s%s%s%s%s%s%s%s%s%s%s (%ju objects)\n", pool_id, pg_num,
        (state & PG_STARTING) ? "starting" : "",
        (state & PG_OFFLINE) ? "offline" : "",
        (state & PG_PEERING) ? "peering" : "",
        (state & PG_INCOMPLETE) ? "incomplete" : "",
        (state & PG_ACTIVE) ? "active" : "",
        (state & PG_REPEERING) ? "repeering" : "",
        (state & PG_STOPPING) ? "stopping" : "",
        (state & PG_DEGRADED) ? " + degraded" : "",
        (state & PG_HAS_INCONSISTENT) ? " + has_inconsistent" : "",
        (state & PG_HAS_CORRUPTED) ? " + has_corrupted" : "",
        (state & PG_HAS_INCOMPLETE) ? " + has_incomplete" : "",
        (state & PG_HAS_DEGRADED) ? " + has_degraded" : "",
        (state & PG_HAS_MISPLACED) ? " + has_misplaced" : "",
        (state & PG_HAS_UNCLEAN) ? " + has_unclean" : "",
        (state & PG_HAS_INVALID) ? " + has_invalid" : "",
        (state & PG_HAS_TOMB) ? " + has_tomb" : "",
        (state & PG_LEFT_ON_DEAD) ? " + left_on_dead" : "",
        (state & PG_SCRUBBING) ? " + scrubbing" : "",
        total_count
    );
}

// 判断 PG 是否已排空全部请求和对端锁，可以完成停组。
bool pg_t::can_stop()
{
    // 在途请求、锁协调、已记录的对端锁或待完成批次任一存在都须继续等待。
    return inflight == 0 && inflight_locks == 0 && !lock_peers.size() && !flush_batch;
}

// 判断能否重新收集清单，现有对端锁可留给新一轮协调。
bool pg_t::can_repeer()
{
    // 请求排空且没有版本修正批次即可重协商，等待纪元上报的批次也会阻塞。
    return inflight == 0 && !flush_batch;
}
