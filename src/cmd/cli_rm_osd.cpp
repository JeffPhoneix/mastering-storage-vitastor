// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include <ctype.h>
#include "cli.h"
#include "cluster_client.h"
#include "str_util.h"
#include "json_util.h"
#include "epoll_manager.h"

#include <algorithm>

// Delete OSD metadata from etcd
// 一次批量移除先评估池风险，再清理 OSD 元数据、PG 布局和逐组历史。
struct rm_osd_t
{
    // 借用命令上下文访问集群缓存、事务回包和延迟重试定时器。
    cli_tool_t *parent;

    // 四个开关依次控制只预演、放行普通警告、允许数据丢失和忽略在线警告。
    bool dry_run, force_warning, force_dataloss, allow_up;
    // 历史更新冲突后的等待间隔以毫秒计，也会加到首次监视器等待时间中。
    uint64_t etcd_tx_retry_ms = 500;
    // 历史事务累计比较失败达到此次数就停止自动重试。
    uint64_t etcd_tx_retries = 10000;
    // 保留调用者给出的编号顺序和重复项，用于构造删除请求及返回结果。
    std::vector<osd_num_t> osd_ids;

    // 4 等待读布局，1 等待删除，2 等待定时器，3 等待历史写回，100 结束。
    int state = 0;
    // 保存风险评估、部分完成后的错误或最终删除清单。
    cli_result_t result;

    // 去重后的编号集合供在线检查、成员计数和历史清理反复查询。
    std::set<osd_num_t> to_remove;
    // 保存在线缓存中仍可找到的目标，即使允许在线移除也会记录。
    std::vector<osd_num_t> still_up;
    // 每个受影响的池保留编号、名称和按优先级选出的一个影响类别。
    json11::Json::array pool_effects;
    // 每个受影响的 PG 对应一条历史写入及一条修订号比较。
    json11::Json::array history_updates, history_checks;
    // 分别保存清零目标槽位后的当前布局和最近一次干净布局。
    json11::Json new_pgs, new_clean_pgs;
    // 两份布局各自保留读取时的修改修订号，用于构造各自的检查项。
    uint64_t new_pgs_mod_rev, new_clean_pgs_mod_rev;
    // 仅累计历史事务的比较冲突，首次发起时尚未消耗次数。
    uint64_t cur_retry = 0;
    // 本轮提交历史前的等待毫秒数，零表示可以立即提交。
    uint64_t retry_wait = 0;
    // 汇总所有目标的普通风险和数据丢失风险，后者需要单独授权。
    bool is_warning, is_dataloss;

    // 只有预检结束、失败退出或历史清理完成后才能释放整个请求。
    bool is_done()
    {
        return state == 100;
    }

    // 按预检、布局读写和历史清理三个阶段推进一次批量移除。
    void loop()
    {
        // 元数据删除事务已发出，恢复时直接检查其回包。
        if (state == 1)
            goto resume_1;
        // 历史批次已经组装，继续等待或消费定时器唤醒。
        else if (state == 2)
            goto resume_2;
        // 历史事务发出后先检查结果，避免重复构造和提交。
        else if (state == 3)
            goto resume_3;
        // 已请求两份布局时跳过预检，等待读取结果。
        else if (state == 4)
            goto resume_4;
        // 没有目标编号时以 EINVAL 结束，预演也必须指定目标。
        if (!osd_ids.size())
        {
            result = (cli_result_t){ .err = EINVAL, .text = "OSD numbers are not specified" };
            state = 100;
            return;
        }
        // 在任何写入前校验整批输入并建立成员查询集合。
        for (auto osd_id: osd_ids)
        {
            // 零在 PG 中表示空槽，不能作为待删除的 OSD 编号。
            if (!osd_id)
            {
                result = (cli_result_t){ .err = EINVAL, .text = "OSD number can't be zero" };
                state = 100;
                return;
            }
            // 风险评估只关心编号是否命中，重复输入不应重复统计同一节点。
            to_remove.insert(osd_id);
        }
        // 由接下来的在线检查和各池扫描逐步累积风险。
        is_warning = is_dataloss = false;
        // Check if OSDs are still up
        // 对每个不同的目标查看状态客户端维护的在线表。
        for (auto osd_id: to_remove)
        {
            // 状态客户端只将状态为 up 的节点保留在 peer_states 中。
            if (parent->cli->st_cli->peer_states.find(osd_id) != parent->cli->st_cli->peer_states.end())
            {
                // 允许在线移除时不因此告警，后续仍需独立检查池风险。
                is_warning = !allow_up;
                // 记录命中的编号，供未放行时解释哪些节点仍在线。
                still_up.push_back(osd_id);
            }
        }
        // Check if OSDs are still used in data distribution
        // 逐池扫描当前分布及历史分布，评估同时移除整批目标的后果。
        for (auto & pp: parent->cli->st_cli->pool_config)
        {
            // Will OSD deletion make pool incomplete / down / degraded?
            // 当前池各 PG 的不可恢复、低于服务门槛和成员减少三类风险分别累积。
            bool pool_incomplete = false, pool_down = false, pool_degraded = false;
            // 历史集合的风险单独记录，便于区分部分对象与整个 PG 的影响。
            bool hist_incomplete = false, hist_degraded = false;
            // 取当前池的编码方案、最小服务成员数和 PG 缓存。
            auto & pool_cfg = pp.second;
            // 复制池保留一份即可恢复，纠删码池至少需要总分片数减去校验分片数。
            uint64_t pg_data_size = (pool_cfg.scheme == POOL_SCHEME_REPLICATED ? 1 : pool_cfg.pg_size-pool_cfg.parity_chunks);
            // 每个 PG 独立计算剩余成员，再把发现的风险并入池级标记。
            for (auto & pgp: pool_cfg.pg_config)
            {
                // 从同一 PG 取当前目标集合和可能仍保存旧对象的历史集合。
                auto & pg_cfg = pgp.second;
                // 分别统计当前非空槽位和其中即将被清空的槽位。
                int pg_cursize = 0, pg_rm = 0;
                // 按目标槽逐项计数，此处依据分布记录而非实时在线数量。
                for (auto pg_osd: pg_cfg.target_set)
                {
                    // 原本为空的槽位不提供可用成员，也不计为本次损失。
                    if (pg_osd != 0)
                    {
                        // 先计入移除前的成员数，再判断这一槽是否会消失。
                        pg_cursize++;
                        // 命中任一待删编号就从预计剩余成员中扣除这一槽。
                        if (to_remove.find(pg_osd) != to_remove.end())
                            pg_rm++;
                    }
                }
                // 逐套检查旧分布，当前目标足够并不代表旧对象也能恢复。
                for (auto & hist_item: pg_cfg.target_history)
                {
                    // 每套历史分布独立计算，不能把不同历史中的成员相加。
                    int hist_size = 0, hist_rm = 0;
                    // 扫描这套历史内的所有旧槽位，找出本次移除造成的缺口。
                    for (auto & old_osd: hist_item)
                    {
                        // 忽略已经清空的历史槽，避免高估剩余分片数。
                        if (old_osd != 0)
                        {
                            // 以非零成员数作为这套旧分布的移除前规模。
                            hist_size++;
                            // 只扣除同时出现在删除集合中的历史成员。
                            if (to_remove.find(old_osd) != to_remove.end())
                                hist_rm++;
                        }
                    }
                    // 没有命中目标的历史集合不产生本次操作的新增风险。
                    if (hist_rm > 0)
                    {
                        // 旧分布损失成员时至少存在对象降级风险。
                        hist_degraded = true;
                        // 旧集合被整套删空时直接按池中存在不完整 PG 记录。
                        if (hist_size-hist_rm == 0)
                            pool_incomplete = true;
                        // 还有成员但不足以恢复时，单独标记历史对象不完整。
                        else if (hist_size-hist_rm < pg_data_size)
                            hist_incomplete = true;
                    }
                }
                // 当前目标集合只有损失成员时才进入本次风险判断。
                if (pg_rm > 0)
                {
                    // 即使剩余成员仍能服务，当前分布也已经减少了冗余。
                    pool_degraded = true;
                    // 剩余槽数低于数据恢复门槛时标记整个 PG 不完整。
                    if (pg_cursize-pg_rm < pg_data_size)
                        pool_incomplete = true;
                    // 数据仍可恢复但达不到池的最小服务数时标记离线风险。
                    else if (pg_cursize-pg_rm < pool_cfg.pg_minsize)
                        pool_down = true;
                }
            }
            // 只为受影响的池生成一项结果，无变化的池不进入警告列表。
            if (pool_incomplete || pool_down || pool_degraded || hist_incomplete || hist_degraded)
            {
                // 将池标识和最高优先级的影响一起交给预演及错误结果。
                pool_effects.push_back(json11::Json::object {
                    { "pool_id", (uint64_t)pool_cfg.id },
                    { "pool_name", pool_cfg.name },
                    // 先报两类不完整风险，再依次选择离线、当前降级和历史降级。
                    { "effect", (pool_incomplete
                        ? "incomplete"
                        : (hist_incomplete
                            ? "has_incomplete"
                            : (pool_down
                                ? "offline"
                                : (pool_degraded
                                    ? "degraded"
                                    : (hist_degraded ? "has_degraded" : "?")
                                )
                            )
                        )
                    ) },
                });
                // 任一池受到影响都需要放行普通警告。
                is_warning = true;
                // 当前或历史数据不足以恢复时，仅提供 force 仍不能继续。
                if (pool_incomplete || hist_incomplete)
                    is_dataloss = true;
            }
        }
        // 先保留原始编号和池影响，后续预检退出或成功时会替换这份数据。
        result.data = json11::Json::object {
            { "osd_ids", osd_ids },
            { "pool_errors", pool_effects },
        };
        // 有风险或要求预演时先汇总评估结果，再决定是否允许写入。
        if (is_dataloss || is_warning || dry_run)
        {
            std::string error;
            for (auto & e: pool_effects)
            {
                error += "Pool "+e["pool_name"].string_value()+" (ID "+e["pool_id"].as_string()+") will have "+(
                    e["effect"] == "has_incomplete"
                        ? std::string("INCOMPLETE objects (DATA LOSS)")
                        : (e["effect"] == "incomplete"
                            ? std::string("INCOMPLETE PGs (DATA LOSS)")
                            : (e["effect"] == "has_degraded"
                                ? std::string("DEGRADED objects")
                                : strtoupper(e["effect"].string_value())+" PGs"))
                )+" after deleting OSD(s).\n";
            }
            // 在线目标只有在未指定 allow_up 时才加入警告说明。
            if (still_up.size() && !allow_up)
                error += (still_up.size() == 1 ? "OSD " : "OSDs ") + implode(", ", still_up) +
                    (still_up.size() == 1 ? " is" : " are") + " still up. Use `vitastor-disk purge` to delete " +
                    (still_up.size() == 1 ? "it" : "them") + ".\n";
            // 实际删除遇到未授权的数据丢失风险时优先提示更严格的限制。
            if (is_dataloss && !force_dataloss && !dry_run)
                error += "OSDs not deleted. Please move data to other OSDs or bypass this check with --allow-data-loss if you know what you are doing.\n";
            // 未触发上一项限制时再指出尚未放行的普通警告。
            else if (is_warning && !force_warning && !dry_run)
                error += "OSDs not deleted. Please move data to other OSDs or bypass this check with --force if you know what you are doing.\n";
            // 仅当预演未发现任一风险时才给出无损评估。
            else if (!is_dataloss && !is_warning && dry_run)
                error += "OSDs can be deleted without data loss.\n";
            // 即使已获强制放行，也保留风险说明供最终结果使用。
            result.text = error;
            // 预演总在写入前结束，实际请求则要求对应级别的风险均获放行。
            if (dry_run || is_dataloss && !force_dataloss || is_warning && !force_warning)
            {
                // 未放行的风险使预演也返回 EBUSY，其余预演返回零。
                result.err = is_dataloss && !force_dataloss || is_warning && !force_warning ? EBUSY : 0;
                // 预检退出时只交回池影响数组，在线提示保留在文本中。
                result.data = json11::Json::object{ { "pool_effects", pool_effects } };
                state = 100;
                return;
            }
        }
        // 通过预检后同批读取当前布局和最近的干净布局，准备同步清除目标槽位。
        parent->etcd_txn(json11::Json::object { { "success", json11::Json::array {
            json11::Json::object {
                // 第一项读取监视器发布的当前 PG 分布。
                { "request_range", json11::Json::object {
                    { "key", base64_encode(
                        parent->cli->st_cli->etcd_prefix+"/pg/config"
                    ) },
                } },
            },
            json11::Json::object {
                // 第二项读取保留的干净布局，避免其中继续引用待删编号。
                { "request_range", json11::Json::object {
                    { "key", base64_encode(
                        parent->cli->st_cli->etcd_prefix+"/history/last_clean_pgs"
                    ) },
                } },
            },
        } } });
    resume_4:
        // 标记正在等布局读取，恢复时不再次执行风险扫描。
        state = 4;
        // 两份布局尚未返回时不能构造清理事务。
        if (parent->waiting > 0)
            return;
        // 获取布局失败就停止，此时尚未提交任何元数据删除。
        if (parent->etcd_err.err)
        {
            result = parent->etcd_err;
            state = 100;
            return;
        }
        {
            // 解码当前布局键，同时取得与这一版内容对应的修订号。
            auto kv = parent->cli->st_cli->parse_etcd_kv(parent->etcd_result["responses"][0]["response_range"]["kvs"][0]);
            // 在当前布局副本中将待删 OSD 所占的槽位置零。
            new_pgs = remove_osds_from_pgs(kv);
            // 在复用键值变量前保存当前布局的比较依据。
            new_pgs_mod_rev = kv.mod_revision;
            // 从第二项响应提取干净布局自己的内容及版本。
            kv = parent->cli->st_cli->parse_etcd_kv(parent->etcd_result["responses"][1]["response_range"]["kvs"][0]);
            // 对干净布局执行相同的按槽清理，缺失时仍保留空值。
            new_clean_pgs = remove_osds_from_pgs(kv);
            // 干净布局的修订号与当前布局分别记录。
            new_clean_pgs_mod_rev = kv.mod_revision;
        }
        // Remove keys from etcd
        {
            // 分开收集实际写操作和两份布局各自的版本检查项。
            json11::Json::array rm_items, rm_checks;
            // 按原始编号列表展开删除键，此处没有使用预检时的去重集合。
            for (auto osd_id: osd_ids)
            {
                // 移除该节点单独配置的权重、标签和其他覆盖项。
                rm_items.push_back("/config/osd/"+std::to_string(osd_id));
                // 清除统计键也会移除分号流程使用的占位记录。
                rm_items.push_back("/osd/stats/"+std::to_string(osd_id));
                // 删除状态键，使监听者能够撤下该节点的在线记录。
                rm_items.push_back("/osd/state/"+std::to_string(osd_id));
                // 清理按此 OSD 汇总的各镜像统计。
                rm_items.push_back("/osd/inodestats/"+std::to_string(osd_id));
                // 一并移除该 OSD 保存的空间统计。
                rm_items.push_back("/osd/space/"+std::to_string(osd_id));
            }
            // 将每个相对路径原位转换为只删除一个键的 etcd 请求。
            for (int i = 0; i < rm_items.size(); i++)
            {
                // 补上当前集群前缀并编码键名，避免扩大为目录范围删除。
                rm_items[i] = json11::Json::object {
                    { "request_delete_range", json11::Json::object {
                        { "key", base64_encode(
                            parent->cli->st_cli->etcd_prefix+rm_items[i].string_value()
                        ) },
                    } },
                };
            }
            // 当前布局有值才回写，读取不到时不创建新的布局键。
            if (!new_pgs.is_null())
            {
                // 写入和检查共用同一个编码后的当前布局键。
                auto pgs_key = base64_encode(parent->cli->st_cli->etcd_prefix+"/pg/config");
                // 将清理后的整份当前布局并入元数据删除事务。
                rm_items.push_back(json11::Json::object {
                    { "request_put", json11::Json::object {
                        { "key", pgs_key },
                        { "value", base64_encode(new_pgs.dump()) },
                    } },
                });
                // 为当前布局构造 MOD 小于原修订号加一的检查项。
                rm_checks.push_back(json11::Json::object {
                    { "target", "MOD" },
                    { "key", pgs_key },
                    { "result", "LESS" },
                    { "mod_revision", new_pgs_mod_rev+1 },
                });
            }
            // 干净布局独立判断是否存在，缺失时跳过对应写入和检查。
            if (!new_clean_pgs.is_null())
            {
                // 复用干净布局键名，使这项检查对应自己的写回目标。
                auto pgs_key = base64_encode(parent->cli->st_cli->etcd_prefix+"/history/last_clean_pgs");
                // 写回清零后的干净布局，保留其余池和槽位。
                rm_items.push_back(json11::Json::object {
                    { "request_put", json11::Json::object {
                        { "key", pgs_key },
                        { "value", base64_encode(new_clean_pgs.dump()) },
                    } },
                });
                // 干净布局使用自身读取到的修订号作为检查上界的依据。
                rm_checks.push_back(json11::Json::object {
                    { "target", "MOD" },
                    { "key", pgs_key },
                    { "result", "LESS" },
                    { "mod_revision", new_clean_pgs_mod_rev+1 },
                });
            }
            // 此处检查数组使用 checks 字段，与后续历史事务使用的 compare 字段不同。
            parent->etcd_txn(json11::Json::object { { "success", rm_items }, { "checks", rm_checks } });
        }
    resume_1:
        // 记录删除事务的等待位置，避免重新读取和提交布局。
        state = 1;
        // 等待元数据事务回包，随后才决定历史更新是否需要延迟。
        if (parent->waiting > 0)
            return;
        // 通信失败时直接结束，当前流程不再尝试历史清理。
        if (parent->etcd_err.err)
        {
            result = parent->etcd_err;
            state = 100;
            return;
        }
        // Remove old OSD from PG all_peers to prevent left_on_dead and from
        // target_history to prevent INCOMPLETE if --allow-data-loss is specified
        // 这里直接遍历响应中的删除数量，没有先按 succeeded 分流。
        for (auto & rsp: parent->etcd_result["responses"].array_items())
        {
            // 只有实际删掉至少一个键才安排首次等待，单纯布局写回不会触发。
            if (rsp["response_delete_range"]["deleted"].uint64_value() > 0)
            {
                // Wait for mon_change_timeout before updating PG history, or the monitor's change will likely interfere with ours
                // 取监视器响应集群变化的等待毫秒数，给可能的历史改写留出时间。
                retry_wait = parent->cli->config["mon_change_timeout"].uint64_value();
                // 未配置或取到零时使用一秒作为监视器等待时间。
                if (!retry_wait)
                    retry_wait = 1000;
                // 再加一次事务重试间隔，多项删除响应会从配置值重新计算。
                retry_wait += etcd_tx_retry_ms;
            }
        }
        // 之后只重试逐 PG 历史更新，不再重复前面的元数据删除。
        while (1)
        {
    resume_2:
            // 传入恢复状态 2，返回 false 表示定时等待尚未结束。
            if (!remove_osds_from_history(2))
                return;
    resume_3:
            // 历史批次已发出或无需写入，转到统一的结果检查阶段。
            state = 3;
            // 构造函数返回成功并不代表事务已应答，仍要等待回调。
            if (parent->waiting > 0)
                return;
            // 历史通信失败直接返回，之前可能已经删除的元数据不会回滚。
            if (parent->etcd_err.err)
            {
                result = parent->etcd_err;
                state = 100;
                return;
            }
            // 历史比较通过或没有历史需要改动时结束清理循环。
            if (parent->etcd_result["succeeded"].bool_value())
                break;
            // 每次比较失败先累计一次，达到上限就不再组装下一批。
            if ((++cur_retry) >= etcd_tx_retries)
            {
                // 返回 EAGAIN 提醒调用者稍后重试，部分 PG 可能仍引用已删节点。
                result.err = EAGAIN;
                result.text += "Failed to remove OSDs from PG history due to update conflicts."
                    " Some PGs may remain left_on_dead or incomplete. Please retry later\n";
                state = 100;
                return;
            }
            // 后续冲突只等待重试间隔，不再叠加首次监视器等待时间。
            retry_wait = etcd_tx_retry_ms;
            // Rebuild the history updates from the unchanged cache and wait
            // retry_wait before retrying the transaction
            // 避开状态 2 的定时器恢复入口，使下一轮先从缓存重建历史批次。
            state = 1;
        }
        std::string ids = "";
        for (auto osd_id: osd_ids)
        {
            ids += (ids.size() ? ", " : "")+std::to_string(osd_id);
        }
        ids = (osd_ids.size() > 1 ? "OSDs " : "OSD ")+ids+(osd_ids.size() > 1 ? " are" : " is")+" removed from etcd";
        // 历史阶段结束后才进入成功终态，命令不等待实际数据重建。
        state = 100;
        // 强制放行时仍将先前的风险说明附在删除结果之后。
        result.text = (result.text != "" ? ids+"\n"+result.text : ids);
        // 返回请求中的编号清单，不按每个键实际删除的数量筛选。
        result.data = json11::Json::object {
            {"deleted_osds", osd_ids},
        };
        // 以零错误码交付已完成的元数据清理结果。
        result.err = 0;
    }

    // 在布局副本里清空目标槽位，保留其余成员的顺序和分片位置。
    json11::Json remove_osds_from_pgs(const etcd_kv_t & kv)
    {
        // 缺失布局保持为 null，调用者据此跳过整键写回。
        if (kv.value.is_null())
        {
            return kv.value;
        }
        // 按原有池键重新组织布局中的 items 映射。
        json11::Json::object new_pgs;
        // 逐池复制分布，目标编号可能同时出现在多个池中。
        for (auto & pp: kv.value["items"].object_items())
        {
            // 只有对象形式的池条目才按 PG 映射展开。
            if (pp.second.is_object())
            {
                // 为当前池单独收集改写后的各个 PG。
                json11::Json::object new_pool;
                // 沿用每个 PG 的原键，只替换其中的成员数组。
                for (auto & pgp: pp.second.object_items())
                {
                    // 每个 PG 都从空数组开始按原顺序填回全部槽位。
                    json11::Json::array osd_set;
                    // 逐个位置处理成员，避免删除元素导致后续分片错位。
                    for (auto & osd_json: pgp.second["osd_set"].array_items())
                    {
                        // 将槽位内容按数值编号与待删集合匹配。
                        uint64_t osd_num = osd_json.uint64_value();
                        // 原空槽和命中的编号统一写零，其余槽位保留原始值。
                        osd_set.push_back(osd_num == 0 || to_remove.find(osd_num) != to_remove.end() ? json11::Json(0) : osd_json);
                    }
                    // 复制整条 PG 配置，保留成员数组之外的字段。
                    json11::Json::object new_pg = pgp.second.object_items();
                    // 用等长的新数组替换旧分布，不在这里指定替补 OSD。
                    new_pg["osd_set"] = osd_set;
                    // 将改写后的 PG 放回当前池的原编号下。
                    new_pool[pgp.first] = new_pg;
                }
                // 一个池的 PG 全部收集完后再写入新的池映射。
                new_pgs[pp.first] = new_pool;
            }
            else
                // 非对象条目无法按 PG 遍历，直接保留原内容。
                new_pgs[pp.first] = pp.second;
        }
        // 复制顶层对象以保留 items 之外的布局信息。
        auto res = kv.value.object_items();
        // 仅替换重建的池映射，返回值由调用者并入写事务。
        res["items"] = new_pgs;
        return res;
    }

    // 组装逐 PG 的历史变更，返回真表示已提交或无需提交，事务结果由外层检查。
    bool remove_osds_from_history(int base_state)
    {
        // 从定时器等待点恢复时复用已经组装的批次，避免再次安排延迟。
        if (state == base_state+0)
            goto resume_0;
        // 新一轮尝试先丢弃上次构造的写请求。
        history_updates.clear();
        // 同时清空旧修订号条件，确保检查与新批次逐项对应。
        history_checks.clear();
        // 每次重新组装都遍历状态客户端当前缓存的所有池。
        for (auto & pp: parent->cli->st_cli->pool_config)
        {
            // 使用池配置中的编号定位该池的历史键。
            auto & pool_cfg = pp.second;
            // 按 PG 判断是否还留有本批待删节点的引用。
            for (auto & pgp: pool_cfg.pg_config)
            {
                // 只有成员列表或历史分布实际命中时才需要写回这个 PG。
                bool update_pg_history = false;
                // PG 编号与池编号共同构成历史键的路径。
                auto pg_num = pgp.first;
                // 从同一缓存条目取得成员、历史、代次及下次巡检信息。
                auto & pg_cfg = pgp.second;
                // Build new history in locals so retries don't see an already
                // mutated shared pool_config cache
                // 在副本上删去旧成员，使事务冲突时仍能从共享缓存重做。
                auto all_peers = pg_cfg.all_peers;
                // 历史集合也独立复制，清零槽位不会提前改变缓存视图。
                auto target_history = pg_cfg.target_history;
                // 逐项清理曾参与此 PG 的节点列表，允许直接移除成员。
                for (int i = 0; i < all_peers.size(); i++)
                {
                    // 只删除本批指定的节点，其他历史参与者仍需保留。
                    if (to_remove.find(all_peers[i]) != to_remove.end())
                    {
                        // 即使旧分布没有引用，单独改变参与者列表也要写回。
                        update_pg_history = true;
                        // 参与者列表没有分片槽位语义，可以直接收缩数组。
                        all_peers.erase(all_peers.begin()+i, all_peers.begin()+i+1);
                        // 删除后后一项移到当前位置，回退下标防止漏查。
                        i--;
                    }
                }
                // 逐套重写旧分布，仍有成员的集合必须保留原槽位顺序。
                for (int i = 0; i < target_history.size(); i++)
                {
                    // 统计这一套原有成员数和本轮清除量，判断是否整套删空。
                    int hist_size = 0, hist_rm = 0;
                    // 按引用遍历副本中的槽位，命中时可直接在原位置写零。
                    for (auto & old_osd: target_history[i])
                    {
                        // 原有空槽不参与本轮清除量和成员总数的计算。
                        if (old_osd != 0)
                        {
                            // 在修改槽位之前计入原有非空成员数。
                            hist_size++;
                            // 仅命中待删编号的历史槽位需要清空。
                            if (to_remove.find(old_osd) != to_remove.end())
                            {
                                // 记录本次实际清掉的成员，供稍后判断整套是否为空。
                                hist_rm++;
                                // 使用空槽标记，保持其他历史分片的位置不变。
                                old_osd = 0;
                            }
                        }
                    }
                    // 本次没有命中的集合保持原样，即使它原来就全为空槽。
                    if (hist_rm > 0)
                    {
                        // 本轮清掉最后一个成员后不再保留这套全空历史。
                        if (hist_size-hist_rm == 0)
                        {
                            // 从历史列表移除整套集合，其他集合内部的槽位不受影响。
                            target_history.erase(target_history.begin()+i, target_history.begin()+i+1);
                            // 下一套集合已经前移，下一轮仍需检查当前下标。
                            i--;
                        }
                        // 部分清零和整套移除都需要更新该 PG 的历史键。
                        update_pg_history = true;
                    }
                }
                // 跳过未变化的 PG，减少事务中的写入和比较数量。
                if (update_pg_history)
                {
                    // 用集群前缀、池号和 PG 号定位唯一的历史记录。
                    std::string history_key = base64_encode(
                        parent->cli->st_cli->etcd_prefix+"/pg/history/"+
                        std::to_string(pool_cfg.id)+"/"+std::to_string(pg_num)
                    );
                    // 沿用缓存中的代次，以清理后的参与者和旧分布重建历史对象。
                    auto hist = json11::Json::object {
                        { "epoch", pg_cfg.epoch },
                        { "all_peers", all_peers },
                        { "osd_sets", target_history },
                    };
                    // 已安排下次巡检时保留原值，零值不写入历史对象。
                    if (pg_cfg.next_scrub)
                        hist["next_scrub"] = pg_cfg.next_scrub;
                    // 将整条历史编码后加入本轮批量写入。
                    history_updates.push_back(json11::Json::object {
                        { "request_put", json11::Json::object {
                            { "key", history_key },
                            { "value", base64_encode(json11::Json(hist).dump()) },
                        } },
                    });
                    // 同一历史键也加入比较列表，防止覆盖超出当前监听进度的新修改。
                    history_checks.push_back(json11::Json::object {
                        { "target", "MOD" },
                        { "key", history_key },
                        { "result", "LESS" },
                        // 严格小于监听修订号加一，允许修订号等于当前监听进度。
                        { "mod_revision", parent->cli->st_cli->etcd_watch_revision_pg+1 },
                    });
                }
            }
        }
        // 只有存在实际历史改动才需要安排等待或发送事务。
        if (history_updates.size())
        {
            // 首次删除后的避让和比较冲突后的退避共用这个毫秒延迟。
            if (retry_wait)
            {
                // 注册定时器前先占用等待计数，阻止轮询器提前提交当前批次。
                parent->waiting++;
                // 安排一次性定时器，等待期间保留已构造的历史更新及比较条件。
                parent->epmgr->tfd->set_timer(retry_wait, false, [this](int timer_id)
                {
                    // 到期后先解除本次等待，再通知事件循环继续提交。
                    parent->waiting--;
                    // 唤醒轮询器从保存的恢复点继续，不在定时器里直接写入。
                    parent->ringloop->wakeup();
                });
    resume_0:
                // 外层传入的状态 2 对应本批历史的定时器等待点。
                state = base_state+0;
                // 等待计数尚未归零时返回 false，让外层保留这个恢复位置。
                if (parent->waiting > 0)
                    return false;
            }
            // 等待结束后提交原先组装的批次，任一历史比较失败都交由外层重建。
            parent->etcd_txn(json11::Json::object {
                { "success", history_updates },
                { "compare", history_checks },
            });
        }
        else
            // 无历史变化时合成成功结果，避免外层误读上一笔事务的响应。
            parent->etcd_result = json11::Json::object{ { "succeeded", true } };
        // 允许外层进入状态 3，实际发出了事务时仍需等待回调。
        return true;
    }
};

// 从 rm-osd 参数建立批量移除动作，固定风险授权和历史重试策略。
std::function<bool(cli_result_t &)> cli_tool_t::start_rm_osd(json11::Json cfg)
{
    // 让风险评估、布局副本和历史批次在多次异步等待之间持续有效。
    auto rm_osd = new rm_osd_t();
    // 共享当前命令的集群视图、事件循环和定时器管理器。
    rm_osd->parent = this;
    // 预演只计算影响并返回，不进入布局读取和删除阶段。
    rm_osd->dry_run = cfg["dry_run"].bool_value();
    // 允许在线节点通过在线检查，池级风险仍按各自门槛判断。
    rm_osd->allow_up = cfg["allow_up"].bool_value();
    // 只有显式允许数据丢失才能放行不完整风险。
    rm_osd->force_dataloss = cfg["allow_data_loss"].bool_value();
    // 数据丢失授权同时涵盖普通警告，普通 force 不反向授予数据丢失权限。
    rm_osd->force_warning = rm_osd->force_dataloss || cfg["force"].bool_value();
    // 只有显式配置才覆盖默认冲突次数上限，零也会被保留。
    if (!cfg["etcd_tx_retries"].is_null())
        rm_osd->etcd_tx_retries = cfg["etcd_tx_retries"].uint64_value();
    // 未指定间隔时沿用默认的 500 毫秒。
    if (!cfg["etcd_tx_retry_ms"].is_null())
    {
        // 将传入值按毫秒用于首次附加等待和后续冲突重试。
        rm_osd->etcd_tx_retry_ms = cfg["etcd_tx_retry_ms"].uint64_value();
        // 显式指定的间隔至少为 100 毫秒，零也会提高到这个下限。
        if (rm_osd->etcd_tx_retry_ms < 100)
            rm_osd->etcd_tx_retry_ms = 100;
    }
    // 单个数字或数字字符串统一转换为只有一个元素的目标列表。
    if (cfg["osd_id"].is_number() || cfg["osd_id"].is_string())
        rm_osd->osd_ids.push_back(cfg["osd_id"].uint64_value());
    else
    {
        // 命令行分派传来编号数组时按输入顺序逐项提取。
        for (auto & id: cfg["osd_id"].array_items())
            // 这里暂不去重，空列表及零编号由首次执行统一拒绝。
            rm_osd->osd_ids.push_back(id.uint64_value());
    }
    // 由轮询闭包持有移除对象，直到预检退出或全部异步阶段结束。
    return [rm_osd](cli_result_t & result)
    {
        // 根据当前恢复点推进预检、元数据事务或历史重试。
        rm_osd->loop();
        // 只有操作进入终态后才能取走结果并释放定时器曾引用的对象。
        if (rm_osd->is_done())
        {
            result = rm_osd->result;
            delete rm_osd;
            // 通知轮询器注销本动作，后续由完成回调消费结果。
            return true;
        }
        // 等待事务或定时器时继续保留整批移除的上下文。
        return false;
    };
}
