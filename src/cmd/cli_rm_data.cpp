// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "cli.h"
#include "cluster_client.h"

// 预留按 PG 枚举对象的阶段编号，当前推进逻辑使用回调和计数判断。
#define RM_LISTING 1
// 预留对象删除阶段编号，当前按清单游标推进。
#define RM_REMOVING 2
// 预留 PG 结束阶段编号，整次任务另用 100 表示终态。
#define RM_END 3

// 保存一个 PG 枚举返回的对象集合及其异步删除进度。
struct rm_pg_t
{
    // 记住清单所属的 PG，超时和残留检查都按此编号归类。
    pg_num_t pg_num;
    // 接管枚举回调给出的去重对象集合，直到该组请求全部收尾。
    std::set<object_id> objects;
    // 指向下一个待筛选对象，已提交的对象不会再由此游标发送。
    std::set<object_id>::iterator obj_pos;
    // 本组回调次数由后一个计数累计，前一个总数字段在此实现中未使用。
    uint64_t obj_count = 0, obj_done = 0;
    // 预留的组内阶段字段，实际回收条件由游标、在途数和同步标记决定。
    int state = 0;
    // 统计本组尚未回调的删除和同步请求，非零时不能释放清单。
    int in_flight = 0;
    // 表示无需同步或同步回调已经结束，同步失败另计错误。
    bool synced = false;
};

// 协调一个 inode 的分组枚举、对象删除、同步与最终错误汇总。
struct rm_inode_t
{
    // 待清理的完整镜像编号，高位包含存储池编号。
    uint64_t inode = 0;
    // 从最终 inode 编号提取的池号，用来查找布局和 PG 状态。
    pool_id_t pool_id = 0;
    // 以字节为单位的条带起始位置下界，包含该位置。
    uint64_t min_offset = 0;
    // 以字节为单位的排他上界，零表示不限制末端。
    uint64_t max_offset = 0;
    // 只允许忽略离线 OSD 可能残留数据这一项失败条件。
    bool down_ok = false;

    // 借用命令上下文中的客户端、并发限制和事件循环。
    cli_tool_t *parent = NULL;
    // 预留枚举任务指针，当前枚举由集群客户端持有。
    inode_list_t *lister = NULL;
    // 持有尚未回收的 PG 清单，枚举和删除可交错进行。
    std::vector<rm_pg_t*> lists;
    // 汇集应答报告或回退检查推断可能留有数据的离线 OSD。
    std::set<osd_num_t> inactive_osds;
    // 记录列举失败或等待上线超时的 PG，最终必须报清理不完整。
    std::set<pg_num_t> inactive_pgs;
    // 记录删除应答不能完整报告离线残留的 PG，收尾时补查成员。
    std::set<pg_num_t> fallback_pgs;
    // 分别累计区间内对象数、删除回调数及上次显示的千分比。
    uint64_t total_count = 0, total_done = 0, total_prev_pct = 0;
    // 最后一次枚举回调报告剩余 PG 数为零后置真。
    bool lists_done = false;
    // 初值取实际 PG 数，之后以枚举回调给出的剩余数为准。
    int pgs_to_list = 0;
    // 零表示尚未枚举，一表示持续推进，100 表示已有最终结果。
    int state = 0;
    // 累计删除和同步请求的失败次数，不含单独记录的枚举错误。
    int error_count = 0;
    // 防止提交请求时同步回调重入并修改正在遍历的清单。
    bool in_continue = false;

    // 供外层取得本次清理的错误码和对象、节点统计。
    cli_result_t result;

    // 校验存储池并启动逐 PG 枚举，每批结果可立即进入清理。
    void start_delete()
    {
        // 按最终池号获取当前实际分组数和布局。
        auto pool_it = parent->cli->st_cli->pool_config.find(pool_id);
        // 池配置不存在时无法枚举镜像对象。
        if (pool_it == parent->cli->st_cli->pool_config.end())
        {
            // 将不存在的池作为无效参数返回。
            result = (cli_result_t){ .err = EINVAL, .text = "Pool does not exist" };
            // 直接结束，避免等待不会发生的枚举回调。
            state = 100;
            return;
        }
        // 先记下实际 PG 总数，首个枚举回调会更新剩余数。
        pgs_to_list = pool_it->second.real_pg_count;
        // 按字节范围发起枚举，用命令并行参数限制同时列举的 PG 数。
        parent->cli->list_inode(inode, min_offset, max_offset, parent->parallel_osds, [this](
            int errcode, int pgs_left, pg_num_t pg_num, std::set<object_id>&& objects)
        {
            // 该组列举失败时没有可依赖的对象清单。
            if (errcode)
            {
                // 按 PG 去重记录失败，仍允许其他组继续清理。
                inactive_pgs.insert(pg_num);
            }
            else
            {
                // 为成功返回的 PG 分配独立清单，供后续回调引用。
                rm_pg_t *rm = new rm_pg_t();
                // 保存本次回调对应的 PG 编号。
                rm->pg_num = pg_num;
                // 转移对象集合所有权，避免回调返回后清单失效。
                rm->objects = std::move(objects);
                // 该组尚未收到任何删除完成通知。
                rm->obj_done = 0;
                // 空清单或客户端确认立即提交时无需再发末尾同步。
                rm->synced = !rm->objects.size() || parent->cli->get_immediate_commit(inode);
                // 上下界都为零时整份清单都属于删除范围。
                if (min_offset == 0 && max_offset == 0)
                {
                    // 整层删除直接按去重后的集合大小累计总数。
                    total_count += rm->objects.size();
                }
                else
                {
                    // 指定范围时逐个检查条带起点，排除枚举对齐带入的对象。
                    for (object_id oid: rm->objects)
                    {
                        // 只统计起点不小于下界且严格小于非零上界的对象。
                        if (oid.stripe >= min_offset && (!max_offset || oid.stripe < max_offset))
                        {
                            // 此计数决定最终应收到多少次删除回调。
                            total_count++;
                        }
                    }
                }
                // 从有序集合首项开始筛选和提交。
                rm->obj_pos = rm->objects.begin();
                // 把本组移交给统一调度器，直至删除及必要同步完成。
                lists.push_back(rm);
            }
            // 无论本组成功与否，都按客户端报告更新剩余枚举数。
            pgs_to_list = pgs_left;
            // 剩余数为零表示后续不再等待新的 PG 清单。
            lists_done = !pgs_to_list;
            // 尝试立即消费新清单，或在最后一组失败时汇总结果。
            continue_delete();
        });
    }

    // 在单个 PG 的并发额度内补发删除，排空后按需发起同步。
    void send_ops(rm_pg_t *cur_list)
    {
        // 本组仍有空闲请求槽且游标没有走完时持续取对象。
        while (cur_list->in_flight < parent->iodepth && cur_list->obj_pos != cur_list->objects.end())
        {
            // 发送前再次按条带起始字节执行与计数相同的范围筛选。
            if (cur_list->obj_pos->stripe >= min_offset && (!max_offset || cur_list->obj_pos->stripe < max_offset))
            {
                // 给每个对象独立分配请求，生命周期延续到完成回调。
                cluster_op_t *op = new cluster_op_t;
                // 使用对象删除操作，交由集群客户端路由到负责该条带的 PG。
                op->opcode = OSD_OP_DELETE;
                // 按清单记录的完整 inode 编号定位镜像。
                op->inode = cur_list->obj_pos->inode;
                // 以条带起始字节偏移定位待删除对象。
                op->offset = cur_list->obj_pos->stripe;
                // 删除请求不附带写入数据，长度置零。
                op->len = 0;
                // 清理允许操作只读层，同时限制等待 PG 恢复上线的时间。
                op->flags = OSD_OP_IGNORE_READONLY | OSD_OP_WAIT_UP_TIMEOUT;
                // 回调持有本组清单，释放请求前先归集其结果。
                op->callback = [this, cur_list](cluster_op_t *op)
                {
                    // 归还一个组内请求槽，后续可以继续补发。
                    cur_list->in_flight--;
                    // 负返回值表示此次对象删除失败。
                    if (op->retval < 0)
                    {
                        fprintf(stderr, "Failed to remove object %jx:%jx from PG %u (retval=%d)\n",
                            op->inode, op->offset, cur_list->pg_num, op->retval);
                        // 失败计入最终错误，即使本次回调也会增加完成计数。
                        error_count++;
                        // 等待 PG 上线超时后，不再逐个对象重复等待该组。
                        if (op->retval == -ETIMEDOUT)
                        {
                            // The PG did not come up in time: don't wait for it again for each of its objects
                            // 将超时组列为清理不完整的 PG。
                            inactive_pgs.insert(cur_list->pg_num);
                            // 直接跳过本组尚未发送的对象，已发请求仍需等回调。
                            cur_list->obj_pos = cur_list->objects.end();
                        }
                    }
                    else
                    {
                        // 成功应答若不能完整报告离线节点残留，需要补查该组成员。
                        if (!op->support_left_on_dead())
                            // 按组登记回退检查，避免每个对象都重复扫描成员。
                            fallback_pgs.insert(cur_list->pg_num);
                        // 逐个收集删除应答中可能仍持有数据的离线节点。
                        for (auto inactive_osd: op->get_left_on_dead())
                            // 同一 OSD 影响多个对象时只保留一份编号。
                            inactive_osds.insert(inactive_osd);
                    }
                    // 应答字段已经读取完毕，释放这笔对象请求。
                    delete op;
                    // 本组按回调次数计进度，失败的请求也算已返回。
                    cur_list->obj_done++;
                    // 全局完成数同样包含失败，不能单独用来判断删除成功。
                    total_done++;
                    // 利用刚释放的额度继续发送，或推进本组同步和回收。
                    continue_delete();
                };
                // 提交前先占用请求槽，兼容执行期间立即回调。
                cur_list->in_flight++;
                // 先把游标移到下一项，防止回调重入时重复提交当前对象。
                cur_list->obj_pos++;
                // 将请求交给客户端，实际完成由安装的回调通知。
                parent->cli->execute(op);
            }
            else
            {
                // 范围外对象只推进游标，不生成删除请求或完成计数。
                cur_list->obj_pos++;
            }
        }
        // 游标到尾且在途请求全部返回后，才为尚需同步的清单发请求。
        if (cur_list->in_flight == 0 && cur_list->obj_pos == cur_list->objects.end() &&
            !cur_list->synced)
        {
            // 同步使用独立请求，生命周期与删除请求分开。
            cluster_op_t *op = new cluster_op_t;
            // 要求客户端同步此前尚未提交的变更。
            op->opcode = OSD_OP_SYNC;
            // 由同步回调决定何时允许回收这一组清单。
            op->callback = [this, cur_list](cluster_op_t *op)
            {
                // 解除同步请求对本组清单的占用。
                cur_list->in_flight--;
                // 标记同步步骤已结束，即使失败也不在本轮重复发送。
                cur_list->synced = true;
                // 同步返回负值时不能把此前删除视为全部成功。
                if (op->retval < 0)
                {
                    fprintf(stderr, "Failed to sync after deletion (retval=%d)\n", op->retval);
                    // 同步失败与删除失败一起进入最终错误判定。
                    error_count++;
                }
                // 同步应答处理完毕后释放请求。
                delete op;
                // 重新检查能否释放本组并完成整次清理。
                continue_delete();
            };
            // 先标记同步在途，防止重复发送或过早回收。
            cur_list->in_flight++;
            // 提交同步请求，等待客户端回调报告结果。
            parent->cli->execute(op);
        }
    }

    // 统一消费枚举、删除和同步回调，清单全部排空后生成一次结果。
    void continue_delete()
    {
        // 要求先列举时必须等所有 PG 返回，才能发出第一笔删除。
        if (parent->list_first && !lists_done)
        {
            return;
        }
        // 若外层正在扫描清单，嵌套回调只更新计数并交还控制。
        if (in_continue)
        {
            return;
        }
        // 在遍历和回收清单期间禁止同一任务递归进入。
        in_continue = true;
        // 逐组检查能否回收，否则按各自剩余额度补发请求。
        for (int i = 0; i < lists.size(); i++)
        {
            // 只有没有在途请求、游标到尾且同步步骤结束才能释放组状态。
            if (!lists[i]->in_flight && lists[i]->obj_pos == lists[i]->objects.end() &&
                lists[i]->synced)
            {
                // 所有引用该清单的请求都已返回，可以释放集合及游标。
                delete lists[i];
                // 从活跃列表移除已经释放的指针。
                lists.erase(lists.begin()+i, lists.begin()+i+1);
                // 抵消循环自增，使移到当前位置的下一组仍会被检查。
                i--;
            }
            else
            {
                // 清单尚未收尾时继续发送删除或末尾同步。
                send_ops(lists[i]);
            }
        }
        if (parent->progress && total_count > 0 && total_done*1000/total_count != total_prev_pct)
        {
            fprintf(stderr, parent->color
                ? "\rRemoved %ju/%ju objects, %u more PGs to list..."
                : "Removed %ju/%ju objects, %u more PGs to list...\n", total_done, total_count, pgs_to_list);
            total_prev_pct = total_done*1000/total_count;
        }
        // 必须同时满足枚举结束和清单全部回收，才可判断整体结果。
        if (lists_done && !lists.size())
        {
            if (parent->progress && total_count > 0)
            {
                fprintf(stderr, "\n");
            }
            // 存在不能报告离线残留的 PG 时，按配置补做保守检查。
            if (fallback_pgs.size())
            {
                if (!parent->json_output)
                {
                    fprintf(stderr, "Warning: some OSDs don't indicate left_on_dead PG OSDs"
                        " in delete replies, falling back to simpler checks\n");
                }
                // 重新取得当前池配置，用于查询相关 PG 的成员历史。
                auto pool_it = parent->cli->st_cli->pool_config.find(pool_id);
                // 池已不在缓存时跳过基于成员配置的推断。
                if (pool_it != parent->cli->st_cli->pool_config.end())
                {
                    // 用集合合并多个 PG 的当前和历史节点编号。
                    std::set<osd_num_t> all_peers;
                    // 只遍历应答能力不足的组，避免扩大回退检查范围。
                    for (auto pg_num: fallback_pgs)
                    {
                        // 在当前池的分组配置中查找该 PG。
                        auto pg_it = pool_it->second.pg_config.find(pg_num);
                        // 只有仍有分组配置时才能收集其可能存放过数据的节点。
                        if (pg_it != pool_it->second.pg_config.end())
                        {
                            // 先纳入当前目标布局中的 OSD。
                            for (osd_num_t pg_osd: pg_it->second.target_set)
                                all_peers.insert(pg_osd);
                            // 再纳入该组记录的全部已知成员。
                            for (osd_num_t pg_osd: pg_it->second.all_peers)
                                all_peers.insert(pg_osd);
                            // 逐版检查历史布局，覆盖迁移前可能留下对象的节点。
                            for (auto & hist_item: pg_it->second.target_history)
                                // 把这一版目标集合中的每个节点纳入检查。
                                for (auto pg_osd: hist_item)
                                    all_peers.insert(pg_osd);
                        }
                    }
                    // 移除表示空槽的零号，避免误报不存在的节点。
                    all_peers.erase(0);
                    // 对去重后的候选节点逐个检查当前在线状态。
                    for (auto peer_osd: all_peers)
                    {
                        // 缓存没有该节点的状态时按离线处理。
                        if (parent->cli->st_cli->peer_states[peer_osd].is_null())
                            // 把推断出的节点并入应答直接报告的残留风险集合。
                            inactive_osds.insert(peer_osd);
                    }
                }
            }
            if (inactive_osds.size() && !parent->json_output)
            {
                fprintf(stderr, "Some data may remain after delete on OSDs which are currently down: ");
                int i = 0;
                for (auto osd_num: inactive_osds)
                {
                    fprintf(stderr, (i++) ? ", %ju" : "%ju", osd_num);
                }
                fprintf(stderr, "\n");
            }
            if (inactive_pgs.size() && !parent->json_output)
            {
                fprintf(stderr, "Failed to list some PGs, deletion is not complete: PG ");
                int i = 0;
                for (auto pg_num: inactive_pgs)
                {
                    fprintf(stderr, (i++) > 0 ? ", %u" : "%u", pg_num);
                }
                fprintf(stderr, "\n");
            }
            if (error_count > 0 && !parent->json_output)
            {
                fprintf(stderr, "Failed to delete %u objects from active OSD(s).\n", error_count);
            }
            // 将不可用 PG 集合转换成结果中的编号数组。
            json11::Json::array inactive_pgs_json;
            // 按集合顺序导出每个失败或超时的 PG。
            for (auto pg_num: inactive_pgs)
            {
                // 统一使用无符号整数保存 PG 编号。
                inactive_pgs_json.push_back((uint64_t)pg_num);
            }
            // 无论命令成功还是失败，都返回相同结构的清理统计。
            json11::Json data = json11::Json::object {
                // 这里返回删除回调总数，其中包含返回错误的对象。
                { "removed_objects", total_done },
                // 总数只覆盖成功枚举且满足偏移条件的对象。
                { "total_objects", total_count },
                // 错误次数同时包括对象删除和末尾同步失败。
                { "error_count", error_count },
                // 返回可能留有对象的离线节点编号，供后续排查清理。
                { "inactive_osds", json11::Json::array(inactive_osds.begin(), inactive_osds.end()) },
                // 另列未能完整处理的 PG，不能由允许离线选项豁免。
                { "inactive_pgs", inactive_pgs_json },
            };
            // 清单已排空，标记任务可在本次结果生成后回收。
            state = 100;
            // 回调数不足、存在不可用 PG 或请求错误均失败，只有离线 OSD 可被选项容忍。
            if (total_done < total_count || inactive_pgs.size() > 0 || error_count > 0 ||
                inactive_osds.size() > 0 && !down_ok)
            {
                // Error
                // 保留部分完成统计，便于调用者判断哪些数据可能尚在。
                result = (cli_result_t){
                    // 以资源忙报告清理不完整，阻止上层按全量成功继续处理。
                    .err = EBUSY,
                    .text = "Failed: some blocks were not removed",
                    .data = data,
                };
            }
            else
            {
                if (parent->progress && inactive_osds.size() > 0 && down_ok)
                {
                    fprintf(
                        stderr, "Warning: --down-ok is set and some OSDs are down.\n"
                        "Pool:%u,ID:%ju inode data may not have been fully removed.\n"
                        "Use `vitastor-cli rm-data --pool %u --inode %ju` if you encounter it in listings.\n",
                        pool_id, INODE_NO_POOL(inode), pool_id, INODE_NO_POOL(inode)
                    );
                }
                // 没有阻断性错误时返回成功，允许离线时仍带回风险节点。
                result = (cli_result_t){
                    .text = "Done, inode "+std::to_string(INODE_NO_POOL(inode))+" from pool "+
                        std::to_string(pool_id)+" removed",
                    // 成功结果也保留对象数和离线情况。
                    .data = data,
                };
            }
            // Wakeup callers (otherwise they wake up only on next loop())
            // 结果准备完毕后唤醒轮询方，避免等到下一次无关事件。
            parent->ringloop->wakeup();
        }
        // 本轮遍历结束，允许后续回调再次推进清理。
        in_continue = false;
    }

    // 向外层公开任务是否已生成最终结果。
    bool is_done()
    {
        // 成功和失败都以 100 结束，错误码另从结果读取。
        return state == 100;
    }

    // 首次进入启动枚举，后续轮询只推进已有清单。
    void loop()
    {
        // 枚举已经启动时直接恢复调度，避免重复列举。
        if (state == 1)
            goto resume_1;
        // 终态不再发送请求或重算结果。
        if (state == 100)
            return;
        // 显式池号和 inode 高位都未提供池号时拒绝清理。
        if (!pool_id)
        {
            // 报告缺失存储池参数，区别于指定的池不存在。
            result = (cli_result_t){ .err = EINVAL, .text = "Pool is not specified" };
            // 在任何对象请求发出前结束。
            state = 100;
            return;
        }
        // 启动按 PG 枚举，回调可能在此调用返回前执行。
        start_delete();
        // 若参数检查失败或同步回调已收尾，保留终态。
        if (state == 100)
            return;
        // 标明已经发起枚举，后续从清单调度处恢复。
        state = 1;
    resume_1:
        // 消费当前可用清单并检查是否全部完成。
        continue_delete();
    }
};

// 解析镜像编号与字节范围，返回一次对象清理的轮询入口。
std::function<bool(cli_result_t &)> cli_tool_t::start_rm_data(json11::Json cfg)
{
    // 分配在多个 PG 回调之间共享的清理任务。
    auto remover = new rm_inode_t();
    // 关联本次命令的客户端、并发配置和事件循环。
    remover->parent = this;
    // 接收池内编号或已经包含池号的完整 inode 编号。
    remover->inode = cfg["inode"].uint64_value();
    // 读取可单独指定的数字池号。
    remover->pool_id = cfg["pool"].uint64_value();
    // 显式非零池号优先于传入 inode 自带的池号。
    if (remover->pool_id)
    {
        // 保留池内编号低位，再用指定池号覆盖编号高位。
        remover->inode = (remover->inode & (((uint64_t)1 << (64-POOL_ID_BITS)) - 1)) | (((uint64_t)remover->pool_id) << (64-POOL_ID_BITS));
    }
    // 保存调用者对离线 OSD 残留的容忍选择。
    remover->down_ok = cfg["down_ok"].bool_value();
    // 从重组后的编号重新取池号，兼容只传完整编号的调用者。
    remover->pool_id = INODE_POOL(remover->inode);
    // 集中记录两个偏移参数是否通过零值格式检查。
    bool min_max_ok = true;
    // 未提供下界时沿用从零开始的默认范围。
    if (!cfg["min_offset"].is_null())
    {
        // 按无符号字节偏移读取最小条带起点。
        remover->min_offset = cfg["min_offset"].uint64_value();
        // 转换成零时仅接受字符串表示恰好为零的参数。
        if (!remover->min_offset && cfg["min_offset"].as_string() != "0")
            // 保留下界解析失败标志，稍后统一返回参数错误。
            min_max_ok = false;
    }
    // 未提供上界时保留零，表示一直清理到末尾。
    if (!cfg["max_offset"].is_null())
    {
        // 读取不包含在删除区间内的上界字节偏移。
        remover->max_offset = cfg["max_offset"].uint64_value();
        // 拒绝转换后为零但文本不是零的上界，避免意外放开范围。
        if (!remover->max_offset && cfg["max_offset"].as_string() != "0")
            // 上界无效时同样禁止启动枚举。
            min_max_ok = false;
    }
    // 任一偏移格式无效都改为返回立即结束的错误回调。
    if (!min_max_ok)
    {
        // 这个早退闭包没有捕获先前分配的清理任务。
        return [](cli_result_t & result)
        {
            // 向上层报告偏移参数无效，不接触镜像对象。
            result = (cli_result_t){ .err = EINVAL, .text = "Invalid min_offset or max_offset" };
            // 首次轮询就交回错误，不等待异步事件。
            return true;
        };
    }
    // 正常路径由闭包保留任务，直到所有分组完成。
    return [remover](cli_result_t & result)
    {
        // 首次启动枚举或继续处理回调留下的清单。
        remover->loop();
        // 只有终态才允许取走结果和释放任务。
        if (remover->is_done())
        {
            // 先复制统计及错误，保留给镜像删除或缩容调用方。
            result = remover->result;
            // 回收任务，之后不能再次调用这个闭包。
            delete remover;
            // 通知调用者清理已经结束，是否成功另查错误码。
            return true;
        }
        // 仍有枚举、删除或同步工作时请求下轮继续轮询。
        return false;
    };
}
