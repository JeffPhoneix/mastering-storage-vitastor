// Copyright (c) MIND Software LLC, 2023 (info@mindsw.io)
// I accept Vitastor CLA: see CLA-en.md for details
// Copyright (c) Vitaliy Filippov, 2024
// License: VNPL-1.1 (see README.md for details)

#include <ctype.h>
#include "cli.h"
#include "cli_pool_cfg.h"
#include "cluster_client.h"
#include "epoll_manager.h"
#include "pg_states.h"
#include "str_util.h"
#include "json_util.h"

// 保存一次建池请求跨越多次 etcd 回调和激活检查所需的状态。
struct pool_creator_t
{
    // 借用发起命令的工具实例访问集群缓存、事务结果和事件循环。
    cli_tool_t *parent;
    // 初始为命令参数，校验和自动推断后成为待写入的新池配置。
    json11::Json cfg;

    // 强制创建跳过 OSD 可用性预检，仍检查参数和名称。
    bool force = false;
    // 独立决定收到写事务回复后是否继续观察 PG 激活。
    bool wait = false;

    // 缓存筛选 OSD 时采用的数据块大小和位图粒度，单位均为字节。
    uint64_t block_size = 0, bitmap_granularity = 0;
    // 保存池要求的最低立即提交等级，供能力比较和失败说明使用。
    uint32_t immediate_commit = 0;

    // 零表示首次进入，其他阶段号记录异步恢复位置，100 表示命令结束。
    int state = 0;
    // 暂存错误或候选池配置，终态时交给外层命令回调。
    cli_result_t result;

    // 激活检查单独记账，定时器回调与下一轮命令循环共享这些值。
    struct {
        // 最多安排五次观察，包含第一次定时检查。
        uint32_t retries = 5;
        // 两次观察之间的毫秒数，读取监视器变更等待配置后确定。
        uint32_t interval = 0;
        // 未要求等待或本轮检查满足所有激活条件时置为真。
        bool passed = false;
    } create_check;

    // 空池表从编号 1 开始，扫描已有池后向最大编号之后推进。
    uint64_t new_id = 1;
    // 记录读取整张池表时的修改修订号，用于约束稍后的条件写。
    uint64_t new_pools_mod_rev;
    // 保存节点父子关系和候选 OSD 编号列表，跨标签查询阶段继续筛选。
    json11::Json state_node_tree;
    // 保存包含新池的整表候选值，重名时暂存错误字符串。
    json11::Json new_pools;
    // 按 OSD 编号索引未过期的统计，供拓扑构造和能力筛选复用。
    std::map<osd_num_t, json11::Json> osd_stats;

    // 只有统一终态允许外层取走结果并释放创建对象。
    bool is_done() { return state == 100; }

    // 从上次让出事件循环的位置继续，推进到下一个异步等待点或终态。
    void loop()
    {
        // 参数和本地重名检查已完成，从是否执行拓扑预检处继续。
        if (state == 1)
            goto resume_1;
        // 拓扑与统计请求已经发出，恢复时先等同一批响应。
        else if (state == 2)
            goto resume_2;
        // 标签配置查询已排队，保留原候选顺序以便匹配响应。
        else if (state == 3)
            goto resume_3;
        // 预检已结束或被跳过，可以读取待更新的池表。
        else if (state == 5)
            goto resume_5;
        // 等待池表读取完成，避免重复发起相同查询。
        else if (state == 6)
            goto resume_6;
        // 条件写已发出，恢复后消费该事务的通信结果。
        else if (state == 7)
            goto resume_7;
        // 继续激活检查，定时器唤醒后不再重复写入池表。
        else if (state == 8)
            goto resume_8;

        // Validate pool parameters
        {
            // 复制出可修改的参数表，供共享校验器展开简写和清理命令选项。
            auto new_cfg = cfg.object_items();
            // 空旧配置选择建池分支，全局块大小和位图粒度用于校验缺省布局。
            result.text = validate_pool_config(new_cfg, json11::Json(), parent->cli->st_cli->global_block_size,
                parent->cli->st_cli->global_bitmap_granularity, force);
            // 后续名称检查、筛选和写入都使用这份规范化结果。
            cfg = new_cfg;
        }
        // 非空文本是首个参数错误，此时尚未发起建池事务。
        if (result.text != "")
        {
            // 将校验失败报告为无效参数，保留校验器提供的原因。
            result.err = EINVAL;
            // 交由外层完成回调收走错误，停止后续集群查询。
            state = 100;
            return;
        }

        // Validate pool name
        // 先扫描状态客户端已有的池配置，尽早发现本地可见的重名。
        for (auto & pp: parent->cli->st_cli->pool_config)
        {
            // 这里按名称比较，强制创建也不能跳过。
            if (pp.second.name == cfg["name"].string_value())
            {
                // 缓存命中同名池时返回 EAGAIN，稍后直接读池表发现重名则使用 EEXIST。
                result = (cli_result_t){
                    .err = EAGAIN,
                    .text = "Pool "+cfg["name"].string_value()+" already exists",
                };
                // 名称冲突无需再收集 OSD 统计。
                state = 100;
                return;
            }
        }

        // 本地检查通过，进入决定是否验证放置条件的阶段。
        state = 1;
resume_1:
        // If not forced, check that we have enough osds for pg_size
        // 只有普通创建才检查候选设备、推断池参数并估算故障域数量。
        if (!force)
        {
            // Get node_placement configuration from etcd and OSD stats
            // 同一事务按固定次序读取显式拓扑和全部 OSD 统计。
            parent->etcd_txn(json11::Json::object {
                { "success", json11::Json::array {
                    json11::Json::object {
                        { "request_range", json11::Json::object {
                            // 第一项提供人工配置的节点层级和父节点。
                            { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/config/node_placement") },
                        } },
                    },
                    json11::Json::object {
                        { "request_range", json11::Json::object {
                            // 第二项从统计目录前缀起读取各 OSD 的上报记录。
                            { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/osd/stats/") },
                            // 用斜杠的下一个字符构造排他上界，限定在该前缀内。
                            { "range_end", base64_encode(parent->cli->st_cli->etcd_prefix+"/osd/stats0") },
                        } },
                    },
                } },
            });

            // 记住查询已经提交，重入时从等待响应处开始。
            state = 2;
resume_2:
            // 事务回调尚未结清等待计数时，不能读取共享响应槽。
            if (parent->waiting > 0)
                return;
            // 拓扑或统计读取出现通信错误时停止预检。
            if (parent->etcd_err.err)
            {
                // 原样传递事务封装保存的错误码和原因。
                result = parent->etcd_err;
                // 本轮没有可用的拓扑快照，不能继续发出写请求。
                state = 100;
                return;
            }

            // Get state_node_tree based on node_placement and osd stats
            {
                // 解码第一项响应中的节点配置，缺失时后续可从统计补出主机关系。
                auto node_placement_kv = parent->cli->st_cli->parse_etcd_kv(parent->etcd_result["responses"][0]["response_range"]["kvs"][0]);
                timespec tv_now;
                // 取实时时钟与 OSD 上报的时间戳比较，下面按整秒判断。
                clock_gettime(CLOCK_REALTIME, &tv_now);
                // osd_out_time 给出上次统计还能作为候选依据的秒数。
                uint64_t osd_out_time = parent->cli->config["osd_out_time"].uint64_value();
                // 未配置或配置为零时采用默认过期窗口。
                if (!osd_out_time)
                    // 默认保留最近十分钟内上报的统计。
                    osd_out_time = 600;
                // 用这次范围查询重建索引，避免保留快照外的记录。
                osd_stats.clear();
                // 解析第二项范围响应的键后缀，按有效 OSD 编号逐条接收统计。
                parent->iterate_kvs_1(parent->etcd_result["responses"][1]["response_range"]["kvs"], "/osd/stats/", [&](uint64_t cur_osd, json11::Json value)
                {
                    // 上报秒数加容忍窗口仍不早于当前秒就保留，边界相等也有效。
                    if ((uint64_t)value["time"].number_value()+osd_out_time >= tv_now.tv_sec)
                        // 按编号保存新鲜统计，后续直接查找其主机和块格式。
                        osd_stats[cur_osd] = value;
                });
                // 合并显式放置关系与有效统计，得到候选编号及其祖先节点。
                state_node_tree = get_state_node_tree(node_placement_kv.value.object_items(), osd_stats);
            }

            // Skip tag checks, if pool has none
            // 只有非空的 OSD 准入标签数组才需要额外读取逐盘配置。
            if (cfg["osd_tags"].array_items().size())
            {
                // Get osd configs (for tags) of osds in state_node_tree
                {
                    // 收集同一批事务里的逐盘查询，数组下标对应候选位置。
                    json11::Json::array osd_configs;
                    // 依照节点树中的编号顺序构造请求，响应也按此顺序消费。
                    for (auto osd_num: state_node_tree["osds"].array_items())
                    {
                        // 每个候选占一个查询位置，便于没有配置时仍保持对应关系。
                        osd_configs.push_back(json11::Json::object {
                            { "request_range", json11::Json::object {
                                // 标签来自该 OSD 的配置键，统计记录不承担标签匹配。
                                { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/config/osd/"+osd_num.as_string()) },
                            } }
                        });
                    }
                    // 一次提交所有候选的配置查询，原节点树保存在创建对象中。
                    parent->etcd_txn(json11::Json::object{ { "success", osd_configs } });
                }

                // 下次唤醒从标签响应处继续，避免重新读取统计。
                state = 3;
resume_3:
                // 批量查询未完成时先让出事件循环。
                if (parent->waiting > 0)
                    return;
                // 标签查询出错时无法确认哪些设备符合池要求。
                if (parent->etcd_err.err)
                {
                    // 将通信失败交给命令调用者，不把它误报为设备数量不足。
                    result = parent->etcd_err;
                    // 在写池表之前终止本次创建。
                    state = 100;
                    return;
                }

                // Filter out osds from state_node_tree based on pool/osd tags
                {
                    // 此处保存按请求顺序解码出的配置值。
                    std::vector<json11::Json> osd_configs;
                    // 每个范围响应对应一个候选 OSD。
                    for (auto & ocr: parent->etcd_result["responses"].array_items())
                    {
                        // 单键查询只取第一条记录，缺失记录解码为空值。
                        auto kv = parent->cli->st_cli->parse_etcd_kv(ocr["response_range"]["kvs"][0]);
                        // 空配置也占据原下标，防止后续标签错配到别的设备。
                        osd_configs.push_back(kv.value);
                    }
                    // 只保留同时具备全部池标签的 OSD，收窄后续推断样本。
                    state_node_tree = filter_state_node_tree_by_tags(state_node_tree, osd_configs);
                }
            }

            // Filter osds from state_node_tree based on pool parameters and osd stats
            {
                // 单独收集通过标签筛选的统计，不让其他设备影响缺省参数。
                std::vector<json11::Json> filtered_osd_stats;
                // 无标签时遍历全部候选，有标签时仅遍历匹配的编号。
                for (auto & osd_num: state_node_tree["osds"].array_items())
                {
                    // 将节点树中的编号转回数值以查找对应统计。
                    auto st_it = osd_stats.find(osd_num.uint64_value());
                    // 仅使用确实存在的统计，避免凭空生成空记录。
                    if (st_it != osd_stats.end())
                    {
                        // 收入本轮自动选择块格式和提交策略的样本。
                        filtered_osd_stats.push_back(st_it->second);
                    }
                }
                // 先按样本一致性补齐池级缺省项，再用最终要求筛选设备。
                guess_block_size(filtered_osd_stats);
                // 剔除已报告的块格式不匹配或提交能力低于池要求的候选。
                state_node_tree = filter_state_node_tree_by_stats(state_node_tree, osd_stats);
            }

            // Check that pg_size <= max_pg_size
            {
                // 未指定故障域时按主机隔离，同一主机上的多盘只贡献一个域。
                auto failure_domain = cfg["failure_domain"].string_value() == ""
                    ? "host" : cfg["failure_domain"].string_value();
                // 沿候选父链统计不同的目标层节点，以此估计可放置的 PG 宽度。
                uint64_t max_pg_size = get_max_pg_size(state_node_tree, failure_domain, cfg["root_node"].string_value());

                // 预检要求能放下完整 PG，仅满足 pg_minsize 仍会失败。
                if (cfg["pg_size"].uint64_value() > max_pg_size)
                {
                    std::string pool_err = "Not enough matching OSDs to create pool."
                        " Change parameters or add --force to create a degraded pool."
                        "\n\nAt least "+std::to_string(cfg["pg_size"].uint64_value())+
                        " (pg_size="+std::to_string(cfg["pg_size"].uint64_value())+") OSDs should have:"
                        "\n- block_size "+format_size(block_size, false, true)+
                        "\n- bitmap_granularity "+format_size(bitmap_granularity, false, true);
                    if (immediate_commit == IMMEDIATE_ALL)
                        pool_err += "\n- immediate_commit all";
                    else if (immediate_commit == IMMEDIATE_SMALL)
                        pool_err += "\n- immediate_commit all or small";
                    if (cfg["osd_tags"].array_items().size())
                        pool_err += "\n- '"+implode("', '", cfg["osd_tags"])+(cfg["osd_tags"].array_items().size() > 1 ? "' tags" : "' tag");
                    if (failure_domain != "osd")
                        pool_err += "\n- different parent '"+failure_domain+"' nodes";
                    // 用 EBUSY 表示当前匹配的故障域不足，附上本次筛选条件。
                    result = (cli_result_t){
                        .err = EBUSY,
                        .text = pool_err,
                    };
                    // 预检未通过，尚未修改集群池表。
                    state = 100;
                    return;
                }
            }
        }
        // Create pool
        // 普通预检通过与强制跳过预检的路径在这里汇合。
        state = 5;
resume_5:
        // Get pools from etcd
        // 直接读取 etcd 中的整张池表，取得分配编号和条件写所需的同一份快照。
        parent->etcd_txn(json11::Json::object {
            { "success", json11::Json::array {
                json11::Json::object {
                    { "request_range", json11::Json::object {
                        // 所有池共享一个配置键，新增池也要保留其中的其他条目。
                        { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/config/pools") },
                    } }
                },
            } },
        });
        // 保存读请求已在途的阶段，恢复后只消费一次响应。
        state = 6;
resume_6:
        // 等事务回调填好池表响应后再选择新编号。
        if (parent->waiting > 0)
            return;
        // 读取池表失败时不能把未知表内容当成空池表。
        if (parent->etcd_err.err)
        {
            // 保留底层通信失败原因，交给上层返回。
            result = parent->etcd_err;
            // 没有可用于比较的快照，结束本次创建。
            state = 100;
            return;
        }
        {
            // Add new pool
            // 从同一条键值记录解出池表内容和该键的修改修订号。
            auto kv = parent->cli->st_cli->parse_etcd_kv(parent->etcd_result["responses"][0]["response_range"]["kvs"][0]);
            // 再查一次重名并选取新编号，先在本地构造整表候选值。
            new_pools = create_pool(kv);
            // 辅助函数以字符串表示重名错误，成功时才返回对象。
            if (new_pools.is_string())
            {
                // 直接读取的池表已含同名条目，返回 EEXIST 和冲突编号。
                result = (cli_result_t){ .err = EEXIST, .text = new_pools.string_value() };
                // 放弃本次候选，避免覆盖已有同名池。
                state = 100;
                return;
            }
            // 用构造候选表时所见的修订号限制下一次整表写入。
            new_pools_mod_rev = kv.mod_revision;
        }
        // Update pools in etcd
        // 将修订比较和整表替换合并为一个 etcd 条件事务。
        parent->etcd_txn(json11::Json::object {
            { "compare", json11::Json::array {
                json11::Json::object {
                    // 比较池表键的最后修改修订号，其他键的更新不直接参与判断。
                    { "target", "MOD" },
                    { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/config/pools") },
                    // 要求当前修订号小于所读值加一，阻止覆盖读取后出现的更高修订。
                    { "result", "LESS" },
                    { "mod_revision", new_pools_mod_rev+1 },
                }
            } },
            // 只有比较成立时 etcd 才执行下面的整表替换。
            { "success", json11::Json::array {
                json11::Json::object {
                    { "request_put", json11::Json::object {
                        { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/config/pools") },
                        // 将包含原有条目和新池的 JSON 整体编码为该键的新值。
                        { "value", base64_encode(new_pools.dump()) },
                    } },
                },
            } },
        });
        // 写请求已经发出，等待回调期间不能再次提交。
        state = 7;
resume_7:
        // 等待计数归零后才读取事务封装保存的错误。
        if (parent->waiting > 0)
            return;
        // 此处只检查通信错误，未检查事务的 succeeded，比较失败也会继续。
        if (parent->etcd_err.err)
        {
            // 通信失败原样返回，本状态机不据此重新读取或补写池表。
            result = parent->etcd_err;
            // 收到错误即结束，不再安排激活观察。
            state = 100;
            return;
        }

        // Perform final create-check
        // 取监视器变更等待时间作为每次观察本地 PG 状态的毫秒间隔。
        create_check.interval = parent->cli->config["mon_change_timeout"].uint64_value();
        // 缺省或零间隔时使用固定的等待时间。
        if (!create_check.interval)
            // 默认每隔一秒检查一次。
            create_check.interval = 1000;

        // 后续定时器唤醒都从这里恢复，保留剩余检查次数。
        state = 8;
resume_8:
        // 已有一次检查在等待触发时，不再叠加新的定时器。
        if (parent->waiting > 0)
            return;

        // Unless forced, check that pool was created and is active
        // 实际开关是 wait，强制创建也可以要求等待激活。
        if (!wait)
        {
            // 未要求等待时直接走成功分支，不核实本地是否已经看到新池。
            create_check.passed = true;
        }
        // 要求等待且仍有检查额度时，先等一个间隔再查看缓存。
        else if (create_check.retries)
        {
            // 每安排一次观察消耗一次额度，即使届时还看不到该池。
            create_check.retries--;
            // 把即将捕获创建对象的定时器计入在途等待，阻止命令提前结束。
            parent->waiting++;
            // 注册一次性定时器，是否再等一轮由下一次进入状态 8 决定。
            parent->epmgr->tfd->set_timer(create_check.interval, false, [this](int timer_id)
            {
                // 按候选编号查本地缓存，尚未收到池配置时保持未通过。
                if (parent->cli->st_cli->pool_config.find(new_id) != parent->cli->st_cli->pool_config.end())
                {
                    // 读取监视更新后的实际 PG 数和各组当前状态。
                    auto & pool_cfg = parent->cli->st_cli->pool_config[new_id];
                    // 至少要有一个实际配置的 PG，这里没有比较目标 pg_count。
                    create_check.passed = pool_cfg.real_pg_count > 0;
                    // 检查缓存中的全部 PG，任何一组未激活都否决本轮结果。
                    for (auto pg_it = pool_cfg.pg_config.begin(); pg_it != pool_cfg.pg_config.end(); pg_it++)
                    {
                        // 仅要求状态包含 ACTIVE 位，允许同时带有其他状态位。
                        if (!(pg_it->second.cur_state & PG_ACTIVE))
                        {
                            // 覆盖刚才根据实际组数得到的初步判断。
                            create_check.passed = false;
                            // 已发现未激活组，无需继续扫描本轮剩余 PG。
                            break;
                        }
                    }
                    // 实际组数为正且所有已记录组都已激活时可以提前收尾。
                    if (create_check.passed)
                        // 清空剩余额度，让下次循环直接返回结果。
                        create_check.retries = 0;
                }
                // 无论是否看到新池，都要结清本次定时等待。
                parent->waiting--;
                // 唤醒命令消费者，由它决定再次计时还是交付最终结果。
                parent->ringloop->wakeup();
            });
            // 定时器持有当前对象，先返回事件循环等待回调。
            return;
        }

        // 检查次数耗尽仍未通过时只报告观察失败，不撤销可能已生效的池配置。
        if (!create_check.passed)
        {
            // 以 EAGAIN 提醒调用者重新核对集群状态，程序不会自动重发建池请求。
            result = (cli_result_t){
                .err = EAGAIN,
                .text = "Pool "+cfg["name"].string_value()+" was created, but failed to become active."
                    " This may indicate that cluster state has changed while the pool was being created."
                    " Please check the current state and adjust the pool configuration if necessary.",
            };
        }
        else
        {
            // 未要求等待或已通过激活检查时生成命令成功结果。
            result = (cli_result_t){
                .err = 0,
                .text = "Pool "+cfg["name"].string_value()+" created",
                // 返回本地候选表中的新池条目，未从 etcd 回读确认其内容。
                .data = new_pools[std::to_string(new_id)],
            };
        }
        // 结果已经完整，允许外层闭包复制结果并释放创建对象。
        state = 100;
    }

    // Returns a JSON object of form {"nodes": {...}, "osds": [...]} that
    // contains: all nodes (osds, hosts, ...) based on node_placement config
    // and current osd stats.
    // 在显式拓扑副本上补齐统计中仍有效的 OSD 和主机，生成可逐层回溯的候选集合。
    json11::Json get_state_node_tree(json11::Json::object node_placement, std::map<osd_num_t, json11::Json> & osd_stats)
    {
        // Erase non-existing osd nodes from node_placement
        // 遍历配置节点，删除失去统计依据的数字节点并保留其余层级。
        for (auto np_it = node_placement.begin(); np_it != node_placement.end();)
        {
            // Numeric nodes are osds
            // 仅将能完整解析为正整数的节点名视为 OSD 编号。
            osd_num_t osd_num = stoull_full(np_it->first);

            // If node is osd and its stats do not exist, erase it
            // 显式配置中有编号但本轮没有有效统计的 OSD 不参与预检。
            if (osd_num > 0 && osd_stats.find(osd_num) == osd_stats.end())
                // 删除当前节点前先移到下一项，避免继续使用失效迭代器。
                node_placement.erase(np_it++);
            else
                // 普通层级节点和仍有统计的 OSD 保留在拓扑副本中。
                np_it++;
        }

        // List of osds
        // 另存候选叶节点的字符串编号，后续按这个顺序查询标签。
        std::vector<std::string> existing_osds;

        // Record osds and add missing osds/hosts to np
        // 以有效统计为候选来源，补入尚未显式登记的设备。
        for (auto & ps: osd_stats)
        {
            // 将数字编号转换为节点表和配置路径共用的十进制键。
            std::string osd_num = std::to_string(ps.first);

            // Record osd
            // 每个统计条目只向候选列表加入一个编号。
            existing_osds.push_back(osd_num);

            // Add host if necessary
            // 用 OSD 自报主机作为未配置父节点时的默认归属。
            std::string osd_host = ps.second["host"].as_string();
            // 已有主机可能带有机架等上层关系，只补缺失的主机。
            if (node_placement.find(osd_host) == node_placement.end())
            {
                // 补出 host 层节点，使默认故障域统计能找到该主机。
                node_placement[osd_host] = json11::Json::object {
                    { "level", "host" }
                };
            }

            // Add osd
            // 重建叶节点，只保留向上查找所需的父节点和层级。
            node_placement[osd_num] = json11::Json::object {
                // 优先沿用显式父节点，未指定时才挂到统计上报的主机。
                { "parent", node_placement[osd_num]["parent"].is_null() ? osd_host : node_placement[osd_num]["parent"] },
                { "level", "osd" },
            };
        }

        // 同时返回有序候选列表和按名称查找的完整节点表。
        return json11::Json::object { { "osds", existing_osds }, { "nodes", node_placement } };
    }

    // Returns new state_node_tree based on given state_node_tree with osds
    // filtered out by tags in given osd_configs and current pool config.
    // Requires: state_node_tree["osds"] must match osd_configs 1-1
    // 按逐盘查询的原始顺序匹配池标签，同时更新候选列表和节点表。
    json11::Json filter_state_node_tree_by_tags(const json11::Json & state_node_tree, std::vector<json11::Json> & osd_configs)
    {
        // 复用发起请求时的候选顺序，以响应下标取回设备编号。
        auto & osds = state_node_tree["osds"].array_items();

        // Accepted state_node_tree nodes
        // 复制拓扑后只删除被拒绝的叶节点，保留上层关系供后续回溯。
        auto accepted_nodes = state_node_tree["nodes"].object_items();

        // List of accepted osds
        // 按原顺序收集通过全部标签要求的编号。
        std::vector<std::string> accepted_osds;

        // 每个响应位置与原候选列表的同一下标配对。
        for (size_t i = 0; i < osd_configs.size(); i++)
        {
            // 取出本盘配置对象，缺失配置会表现为空字段集合。
            auto & oc = osd_configs[i].object_items();

            // Get osd number
            // 使用原编号定位要保留或移除的节点。
            auto osd_num = osds[i].as_string();

            // We need tags in config to check against pool tags
            // 本分支由非空池标签触发，未声明 tags 的 OSD 无法满足要求。
            if (oc.find("tags") == oc.end())
            {
                // Exclude osd from state_node_tree nodes
                // 从拓扑副本移除没有标签依据的设备。
                accepted_nodes.erase(osd_num);
                // 缺少标签字段时直接检查下一台设备。
                continue;
            }
            else
            {
                // If all pool tags are in osd tags, accept osd
                // 以设备标签为可用集合，逐项验证池要求的标签是否都在其中。
                if (all_in_tags(osd_configs[i]["tags"], cfg["osd_tags"]))
                {
                    // 匹配成功的设备继续参与块格式推断和故障域计数。
                    accepted_osds.push_back(osd_num);
                }
                // Otherwise, exclude osd
                else
                {
                    // Exclude osd from state_node_tree nodes
                    // 少任一所需标签都要从节点表排除该 OSD。
                    accepted_nodes.erase(osd_num);
                }
            }
        }

        // 将缩小后的候选列表与同步删减的拓扑交给能力筛选。
        return json11::Json::object { { "osds", accepted_osds }, { "nodes", accepted_nodes } };
    }

    // Autodetect block size for the pool if not specified
    // 分别从候选统计推断未指定的块大小、位图粒度和立即提交策略。
    void guess_block_size(std::vector<json11::Json> & osd_stats)
    {
        // 暂存需要覆盖全局默认值的池级属性，最后一次合入配置。
        json11::Json::object upd;
        // 用户已给出块大小时不允许统计推断覆盖它。
        if (!cfg["block_size"].uint64_value())
        {
            // 零表示还没有选定非零块大小，最大 32 位值表示报告不一致。
            uint64_t osd_bs = 0;
            // 遍历通过标签筛选的候选，比较它们上报的数据块字节数。
            for (auto & os: osd_stats)
            {
                // 未上报数据块大小的记录不参与一致性判断。
                if (!os["data_block_size"].is_null())
                {
                    // 尚无基准时采用当前设备的报告值。
                    if (osd_bs == 0)
                        osd_bs = os["data_block_size"].uint64_value();
                    // 后续报告与基准不同就不能据此选出统一格式。
                    else if (osd_bs != os["data_block_size"].uint64_value())
                        // 标记块大小冲突，阻止自动写入该属性。
                        osd_bs = UINT32_MAX;
                }
            }
            // 仅当有一致的非零报告且与全局块大小不同时才需要池级覆盖。
            if (osd_bs && osd_bs != UINT32_MAX && osd_bs != parent->cli->st_cli->global_block_size)
            {
                fprintf(stderr, "Auto-selecting block_size=%s because all pool OSDs use it\n", format_size(osd_bs, false, true).c_str());
                // 把推断出的字节数纳入待写池配置。
                upd["block_size"] = osd_bs;
            }
        }
        // 位图粒度独立推断，即使块大小已指定也可补齐。
        if (!cfg["bitmap_granularity"].uint64_value())
        {
            // 从尚无粒度基准开始，后续用冲突标记区分不一致的报告。
            uint64_t osd_bg = 0;
            // 对同一批候选比较每个位图单元覆盖的字节数。
            for (auto & os: osd_stats)
            {
                // 缺少粒度字段的设备不为本轮推断提供依据。
                if (!os["bitmap_granularity"].is_null())
                {
                    // 以第一个取得的非零粒度作为后续比较基准。
                    if (osd_bg == 0)
                        osd_bg = os["bitmap_granularity"].uint64_value();
                    // 不同粒度无法共同决定一个池级默认值。
                    else if (osd_bg != os["bitmap_granularity"].uint64_value())
                        // 记录粒度冲突，使后续筛选改用全局值。
                        osd_bg = UINT32_MAX;
                }
            }
            // 只有一致且区别于全局值的有效粒度需要显式写入。
            if (osd_bg && osd_bg != UINT32_MAX && osd_bg != parent->cli->st_cli->global_bitmap_granularity)
            {
                fprintf(stderr, "Auto-selecting bitmap_granularity=%s because all pool OSDs use it\n", format_size(osd_bg, false, true).c_str());
                // 保存候选设备共同报告的位图粒度。
                upd["bitmap_granularity"] = osd_bg;
            }
        }
        // 未配置立即提交策略时才尝试从设备能力推断。
        if (cfg["immediate_commit"].is_null())
        {
            // none 的合法枚举值是零，因此用最大 32 位值表示尚无样本。
            uint32_t osd_imm = UINT32_MAX;
            // 逐台比较设备报告的立即提交等级。
            for (auto & os: osd_stats)
            {
                // 只比较实际提供了提交策略的统计。
                if (!os["immediate_commit"].is_null())
                {
                    // 将策略名转为有序等级，未知名称按最低的 none 处理。
                    uint32_t imm = etcd_state_client_t::parse_immediate_commit(os["immediate_commit"].string_value(), IMMEDIATE_NONE);
                    // 第一份有效字段建立比较基准，零等级也能作为基准。
                    if (osd_imm == UINT32_MAX)
                        osd_imm = imm;
                    // 报告等级不同则无法推断统一的提交要求。
                    else if (osd_imm != imm)
                        // 用次大值标记冲突，与尚未取得样本的最大值区分。
                        osd_imm = UINT32_MAX-1;
                }
            }
            // 排除无样本和冲突标记，且仅覆盖与全局策略不同的一致报告。
            if (osd_imm < UINT32_MAX-1 && osd_imm != parent->cli->st_cli->global_immediate_commit)
            {
                // 将内部等级还原成池表接受的策略名称。
                const char *imm_str = osd_imm == IMMEDIATE_NONE ? "none" : (osd_imm == IMMEDIATE_ALL ? "all" : "small");
                fprintf(stderr, "Auto-selecting immediate_commit=%s because all pool OSDs use it\n", imm_str);
                // 将推断出的立即提交策略并入本次更新集合。
                upd["immediate_commit"] = imm_str;
            }
        }
        // 没有需要覆盖的全局默认项时保持原配置不变。
        if (upd.size())
        {
            // 在可修改副本上保留名称、编码和放置等已校验字段。
            json11::Json::object cfg_obj = cfg.object_items();
            // 只合入本轮能够独立推断出的属性。
            for (auto & kv: upd)
            {
                // 用推断结果补足原先缺省的池级字段。
                cfg_obj[kv.first] = kv.second;
            }
            // 替换创建对象中的候选配置，让设备筛选和池表写入使用同一份值。
            cfg = cfg_obj;
        }
    }

    // Returns new state_node_tree based on given state_node_tree with osds
    // filtered out by stats parameters (block_size, bitmap_granularity) in
    // given osd_stats and current pool config.
    // Requires: state_node_tree["osds"] must match osd_stats 1-1
    // 用池的有效块格式和最低提交等级筛掉已报告不兼容能力的设备。
    json11::Json filter_state_node_tree_by_stats(const json11::Json & state_node_tree, std::map<osd_num_t, json11::Json> & osd_stats)
    {
        // Accepted state_node_tree nodes
        // 从标签筛选后的拓扑复制节点表，保留候选的祖先关系。
        auto accepted_nodes = state_node_tree["nodes"].object_items();

        // List of accepted osds
        // 仅将具有统计且未发现能力冲突的编号送入故障域计算。
        json11::Json::array accepted_osds;

        // 优先使用显式或自动推断的块大小，缺省时取集群全局字节数。
        block_size = cfg["block_size"].uint64_value()
            ? cfg["block_size"].uint64_value()
            : parent->cli->st_cli->global_block_size;
        // 按同样优先级确定每个位图单元覆盖的字节数。
        bitmap_granularity = cfg["bitmap_granularity"].uint64_value()
            ? cfg["bitmap_granularity"].uint64_value()
            : parent->cli->st_cli->global_bitmap_granularity;
        // 池级策略转成最低能力等级，未指定时继承全局要求。
        immediate_commit = cfg["immediate_commit"].is_string()
            ? etcd_state_client_t::parse_immediate_commit(cfg["immediate_commit"].string_value(), IMMEDIATE_ALL)
            : parent->cli->st_cli->global_immediate_commit;

        // 只检查上一轮留下的候选，避免重新引入标签不合格的设备。
        for (auto osd_num_json: state_node_tree["osds"].array_items())
        {
            // 将字符串节点编号转换成统计索引使用的数值键。
            auto osd_num = osd_num_json.uint64_value();
            // 从原统计快照查找这台设备的格式和提交能力。
            auto os_it = osd_stats.find(osd_num);
            // 找不到整条统计时，该设备不能进入最终候选列表。
            if (os_it == osd_stats.end())
            {
                // 跳过该编号，不修改已经复制的节点表。
                continue;
            }
            // 复用同一条统计检查三项相互独立的池要求。
            auto & os = os_it->second;
            // 已上报的块大小和粒度须相等，提交等级须不低于池要求，缺失单项不触发排除。
            if (!os["data_block_size"].is_null() && os["data_block_size"] != block_size ||
                !os["bitmap_granularity"].is_null() && os["bitmap_granularity"] != bitmap_granularity ||
                !os["immediate_commit"].is_null() &&
                etcd_state_client_t::parse_immediate_commit(os["immediate_commit"].string_value(), IMMEDIATE_NONE) < immediate_commit)
            {
                // 任一能力冲突都从拓扑副本中移除该叶节点。
                accepted_nodes.erase(osd_num_json.as_string());
            }
            else
            {
                // 没有发现不兼容项，保留原字符串编号供父链查找。
                accepted_osds.push_back(osd_num_json);
            }
        }

        // 返回最终候选及其拓扑，下一步按故障域去重计数。
        return json11::Json::object { { "osds", accepted_osds }, { "nodes", accepted_nodes } };
    }

    // Returns maximum pg_size possible for given node_tree and failure_domain, starting at parent_node
    // 从每个候选叶节点向上寻找指定层级，以不同节点数估算可放置的 PG 宽度。
    uint64_t get_max_pg_size(json11::Json state_node_tree, const std::string & level, const std::string & root_node)
    {
        // 按故障域节点名去重，共享同一祖先的设备只贡献一次。
        std::set<std::string> level_seen;
        // 每台候选设备最多为目标层贡献一个节点。
        for (auto & osd: state_node_tree["osds"].array_items())
        {
            // find OSD parent at <level>, but stop at <root_node>
            // 从设备自身开始，因此故障域选 osd 时可以直接命中。
            auto cur_id = osd.string_value();
            // 从节点表读取当前层级和指向上级的名称。
            auto cur = state_node_tree["nodes"][cur_id];
            // 找不到下一层节点时结束该路径，未命中的设备不增加计数。
            while (!cur.is_null())
            {
                // 先判断层级再判断根边界，命中时无需证明该路径经过指定根。
                if (cur["level"] == level)
                {
                    // 同一故障域下的多个候选在集合中合并为一个位置。
                    level_seen.insert(cur_id);
                    // 已找到这台设备最近的目标层节点，停止向上查找。
                    break;
                }
                // 当前节点到达指定根且层级仍不匹配时，不再越过该根。
                if (cur_id == root_node)
                    break;
                // 沿配置或主机统计建立的父指针上移一层。
                cur_id = cur["parent"].string_value();
                // 查找新的祖先节点，缺失时下一轮退出。
                cur = state_node_tree["nodes"][cur_id];
            }
        }
        // 返回不同故障域的数量，供调用者与完整 pg_size 比较。
        return level_seen.size();
    }

    // 在读取到的池表副本中分配编号并插入新池，重名则改为返回错误文本。
    json11::Json create_pool(const etcd_kv_t & kv)
    {
        // 扫描同一快照中的所有池，同时确定编号上界并复查名称。
        for (auto & p: kv.value.object_items())
        {
            // ID
            // 池表以十进制字符串为键，先解析成数字再比较大小。
            uint64_t pool_id = stoull_full(p.first);
            // 候选编号始终取已扫描编号加一的最大值，不主动填补中间空号。
            new_id = std::max(pool_id+1, new_id);
            // Name
            // 直接读取的表可能比本地缓存更新，因此仍须防止同名创建。
            if (p.second["name"].string_value() == cfg["name"].string_value())
            {
                // 返回包含冲突编号的字符串，调用者据此停止条件写。
                return "Pool with name \""+cfg["name"].string_value()+"\" already exists (ID "+std::to_string(pool_id)+")";
            }
        }
        // 拷贝全部已有条目，准备以整表替换共享配置键。
        auto res = kv.value.object_items();
        // 用新编号的十进制字符串关联已经规范化的池配置。
        res[std::to_string(new_id)] = cfg;
        // 返回尚未提交的候选表，实际写入由外层事务完成。
        return res;
    }

    // Checks whether tags2 tags are all in tags1 tags
    // 检查设备标签 tags1 是否包含池要求的每一个 tags2 标签。
    bool all_in_tags(json11::Json tags1, json11::Json tags2)
    {
        // 池要求以单值传入时也按一个待匹配项处理。
        if (!tags2.is_array())
        {
            // 将单个要求包装成数组，沿用下面的逐项检查。
            tags2 = json11::Json::array{ tags2.string_value() };
        }
        // 兼容设备配置只提供一个标签字符串的写法。
        if (!tags1.is_array())
        {
            // 单个设备标签作为一个完整值参与相等比较。
            tags1 = json11::Json::array{ tags1.string_value() };
        }
        // 外层逐个核对池的必需标签，设备额外拥有的标签不影响结果。
        for (auto & tag2: tags2.array_items())
        {
            // 每个新要求都必须独立找到匹配项。
            bool found = false;
            // 在设备的全部标签中查找当前要求。
            for (auto & tag1: tags1.array_items())
            {
                // 按 JSON 值完全相等判断，未做前缀或模糊匹配。
                if (tag1 == tag2)
                {
                    // 标记当前要求已满足，搜索下一项时会重新初始化。
                    found = true;
                    // 一个匹配就足够，无需再扫描该设备的剩余标签。
                    break;
                }
            }
            // 扫完设备标签仍未命中时，整个包含关系已经不成立。
            if (!found)
            {
                // 通知上层从候选集合排除该设备。
                return false;
            }
        }
        // 所有必需标签均已找到，允许该设备进入下一轮筛选。
        return true;
    }
};

// 为建池命令创建跨事件循环保存的执行对象，返回可重复推进的完成回调。
std::function<bool(cli_result_t &)> cli_tool_t::start_pool_create(json11::Json cfg)
{
    // 创建对象要跨越事务与定时器回调存活，直到外层取走最终结果。
    auto pool_creator = new pool_creator_t();
    // 关联当前命令工具，后续通过它访问已就绪的客户端和事件循环。
    pool_creator->parent = this;
    // 保存完整输入，首次推进时再结合集群全局参数进行校验。
    pool_creator->cfg = cfg;
    // 在校验器清除命令选项前另存是否跳过 OSD 预检。
    pool_creator->force = cfg["force"].bool_value();
    // 单独保存是否等待激活，避免该开关随池配置清理而丢失。
    pool_creator->wait = cfg["wait"].bool_value();
    // 闭包持有同一个创建对象，供命令消费者在每次唤醒后调用。
    return [pool_creator](cli_result_t & result)
    {
        // 推进到下一个等待点，期间可能同步发现错误或完成最后一次检查。
        pool_creator->loop();
        // 仅在状态机到达终态时交付结果并结束消费。
        if (pool_creator->is_done())
        {
            // 先把结果复制到调用者持有的槽位，使其不依赖创建对象的寿命。
            result = pool_creator->result;
            // 已完成的创建对象不再需要接收事务或检查回调。
            delete pool_creator;
            // 通知 loop_and_wait 注销消费者并调用命令完成回调。
            return true;
        }
        // 尚有异步步骤未完成，保留对象等待下一轮推进。
        return false;
    };
}
