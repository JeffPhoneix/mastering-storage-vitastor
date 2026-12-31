// Copyright (c) MIND Software LLC, 2023 (info@mindsw.io)
// I accept Vitastor CLA: see CLA-en.md for details
// Copyright (c) Vitaliy Filippov, 2024
// License: VNPL-1.1 (see README.md for details)

#include <ctype.h>
#include "cli.h"
#include "cluster_client.h"
#include "str_util.h"
#include "json_util.h"

// 保存一次删池请求的目标、预检结果和条件写进度，直到配置变更结束。
struct pool_remover_t
{
    // 借用命令工具访问本地池和镜像缓存，并通过它收发 etcd 事务。
    cli_tool_t *parent;

    // Required parameters (id/name)

    // 零表示尚无有效池号，名称解析成功后固定此编号用于后续每轮删除。
    pool_id_t pool_id = 0;
    // 输入名称用于查找，按编号请求时改存带编号的提示文本。
    std::string pool_name;

    // Force removal
    // 强制删除跳过镜像和快照预检，仍须确认池并通过条件写。
    bool force;

    // 0 执行本地预检，1 发起读取，2 等待读取，3 等待写入，100 表示结束。
    int state = 0;
    // 保存拒绝删除的原因、通信错误或删除成功标志，供完成回调取走。
    cli_result_t result;

    // Is pool valid?
    // 记录名称或编号是否命中本地池表，实际删除还要核对 etcd 中的键。
    bool pool_valid = false;

    // Updated pools
    // 保存剔除目标池后的完整配置，供本轮条件写使用。
    json11::Json new_pools;

    // Expected pools mod revision
    // 记录本轮池表键的修改修订号，防止用旧副本覆盖其他池的新配置。
    uint64_t pools_mod_rev;

    // 删除成功或遇到终止错误后，外层才可释放请求并交付结果。
    bool is_done() { return state == 100; }

    // 先在本地确认目标和镜像占用，再循环读取池表并按版本提交删除。
    void loop()
    {
        // 已通过本地检查时可直接从读取池表的入口继续。
        if (state == 1)
            goto resume_1;
        // 已发出读取请求时只检查完成情况，避免重复读取。
        else if (state == 2)
            goto resume_2;
        // 已发出条件写时直接等待写结果，不重复执行本地预检。
        else if (state == 3)
            goto resume_3;

        // Pool name (or id) required
        // 编号和名称都不可用时无法确定要移除哪一个配置项。
        if (!pool_id && pool_name == "")
        {
            // 删除入口将缺少目标视为参数错误，直接返回 EINVAL。
            result = (cli_result_t){ .err = EINVAL, .text = "Pool name or id must be given" };
            // 参数错误是终态，不进入本地查找和远端事务。
            state = 100;
            return;
        }

        // Validate pool name/id

        // Get pool id by name (if name given)
        // 有名称时先从客户端缓存解析池号，后续删除只使用解析出的编号。
        if (pool_name != "")
        {
            // 本地池表按编号组织，逐项读取池名以找到对应编号。
            for (auto & ic: parent->cli->st_cli->pool_config)
            {
                // 只接受名称完全匹配的首个缓存项。
                if (ic.second.name == pool_name)
                {
                    // 固定目标池号，镜像筛选和冲突重试都沿用该值。
                    pool_id = ic.first;
                    // 标记本地查找成功并停止遍历，后续不再按名称解析。
                    pool_valid = 1;
                    break;
                }
            }
        }
        // Otherwise, check if given pool id is valid
        else
        {
            // Set pool name from id (for easier logging)
            // 按编号删除时构造统一的目标描述，供失败和成功结果使用。
            pool_name = "id " + std::to_string(pool_id);

            // Look-up pool id in pool_config
            // 此处仅检查缓存中是否有该编号，没有额外检查条目的 exists 标志。
            if (parent->cli->st_cli->pool_config.find(pool_id) != parent->cli->st_cli->pool_config.end())
            {
                // 编号命中后允许继续检查本池的镜像和快照。
                pool_valid = 1;
            }
        }

        // Need a valid pool to proceed
        // 两种查找方式都依赖本地缓存，即使强制删除也不能绕过目标确认。
        if (!pool_valid)
        {
            // 本地未命中就报告 ENOENT，不再向 etcd 查询池表。
            result = (cli_result_t){ .err = ENOENT, .text = "Pool "+pool_name+" does not exist" };
            // 将目标查找失败交给外层收尾。
            state = 100;
            return;
        }

        // Unless forced, check if pool has associated Images/Snapshots
        // 普通删除先检查镜像和快照，强制模式只略过检查，不代为清除它们。
        if (!force)
        {
            // 收集所有关联名称，用同一份清单判断是否拒绝并说明占用来源。
            std::string images;

            // 扫描本地 inode 配置中的镜像和快照，以便一次列出全部命中项。
            for (auto & ic: parent->cli->st_cli->inode_config)
            {
                // 已确定非零池号时，从 inode 编号提取所属池号并略过其他池。
                if (pool_id && INODE_POOL(ic.second.num) != pool_id)
                {
                    continue;
                }
                // 把命中项的名称追加到拒绝清单，首个名称前不加分隔符。
                images += ((images != "") ? ", " : "") + ic.second.name;
            }

            // 是否拒绝取决于拼出的名称串是否非空，没有单独统计 inode 数量。
            if (images != "")
            {
                // 用 ENOTEMPTY 和关联名称清单说明当前池为何不能删除。
                result = (cli_result_t){
                    .err = ENOTEMPTY,
                    .text =
                        "Pool "+pool_name+" cannot be removed as it still has the following "
                        "images/snapshots associated with it: "+images
                };
                // 在任何池表写入之前结束请求，保留现有配置。
                state = 100;
                return;
            }
        }

        // Proceed to deleting the pool
        // 本地预检已通过，接下来只在远端池表的读写阶段之间切换。
        state = 1;
        // 每轮基于最新池表重做删除，版本冲突不会重新检查本地镜像或池名。
        do
        {
resume_1:
            // Get pools from etcd
            // 读取所有池共享的配置键，取得本轮删除所需的内容与版本。
            parent->etcd_txn(json11::Json::object {
                { "success", json11::Json::array {
                    json11::Json::object {
                        { "request_range", json11::Json::object {
                            // 使用当前集群前缀限定池表，并按 etcd 接口要求编码键名。
                            { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/config/pools") },
                        } }
                    },
                } },
            });
            // 标记读取已发出，下次调用从检查读回包处恢复。
            state = 2;
resume_2:
            // 在途计数尚未归零时先返回，等待回调保存本轮读取结果。
            if (parent->waiting > 0)
                return;
            // 读取通信失败时没有可信的配置副本，不能继续删除。
            if (parent->etcd_err.err)
            {
                // 传递事务层记录的通信错误及原因。
                result = parent->etcd_err;
                // 读错误直接结束请求，不走写入比较失败的重试路径。
                state = 100;
                return;
            }
            {
                // Parse received pools from etcd
                // 解析首个范围结果中的键值，取出整张池表及其修改修订号。
                auto kv = parent->cli->st_cli->parse_etcd_kv(parent->etcd_result["responses"][0]["response_range"]["kvs"][0]);

                // Remove pool
                // 在本轮池表的可修改副本上删除，保留所有其他编号的配置。
                auto p = kv.value.object_items();
                // 必须恰好移除一个编号键，缓存命中过也可能在重读时发现目标已消失。
                if (p.erase(std::to_string(pool_id)) != 1)
                {
                    // 远端表中没有目标键时返回 ENOENT，不把他人已完成的删除算作本次成功。
                    result = (cli_result_t){
                        .err = ENOENT,
                        .text = "Failed to erase pool "+pool_name+" from: "+kv.value.string_value()
                    };
                    // 停止本轮删除，避免把没有目标项的副本再次写回。
                    state = 100;
                    return;
                }

                // Record updated pools
                // 保存删除后的整表，即使删去最后一个池也仍准备写入空对象。
                new_pools = p;

                // Expected pools mod revision
                // 将候选表与同次读取的键修订号配对，供后面的比较使用。
                pools_mod_rev = kv.mod_revision;
            }
            // Update pools in etcd
            // 由 etcd 原子地比较版本并决定是否用删池后的整表替换旧值。
            parent->etcd_txn(json11::Json::object {
                { "compare", json11::Json::array {
                    json11::Json::object {
                        // 比较对象是共享池表键的修改修订号，镜像缓存不在事务条件内。
                        { "target", "MOD" },
                        { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/config/pools") },
                        // 当前修订号必须小于读取值加一，较新的池表会使本轮写入落空。
                        { "result", "LESS" },
                        { "mod_revision", pools_mod_rev+1 },
                    }
                } },
                // 只有比较通过才提交替换，避免删除目标时丢掉其他池的并发修改。
                { "success", json11::Json::array {
                    json11::Json::object {
                        // 删除的是池表中的一项，因此仍向共享键写入剩余配置。
                        { "request_put", json11::Json::object {
                            { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/config/pools") },
                            // 将剩余池组成的 JSON 序列化并编码为事务的新值。
                            { "value", base64_encode(new_pools.dump()) },
                        } },
                    },
                } },
            });
            // 写请求已发出，保留当前候选表直到收到事务结果。
            state = 3;
resume_3:
            // 等待写事务回调更新在途计数和结果，不能提前宣告删除成功。
            if (parent->waiting > 0)
                return;
            // 通信失败无法确认写入结果，不能直接按比较失败处理。
            if (parent->etcd_err.err)
            {
                // 将写事务的通信错误交回调用者。
                result = parent->etcd_err;
                // 结束本层循环，避免在结果不确定时继续按同一编号删除。
                state = 100;
                return;
            }
        // 比较未通过就重读整表并重新移除原池号，只有比较成功才跳出循环。
        } while (!parent->etcd_result["succeeded"].bool_value());

        // Successfully deleted pool
        // 池表更新成功即可应答，停止 PG 和清理统计由监视器另行推进。
        result = (cli_result_t){
            .err = 0,
            .text = "Pool "+pool_name+" deleted",
            // 结构化结果只确认本次配置删除成功，不返回剩余池表。
            .data = json11::Json::object{
                {"ok", true},
            },
        };
        // 最终结果已就绪，允许外层结束轮询并回收请求。
        state = 100;
    }
};

// 从命令或接口参数创建删池任务，返回可在客户端就绪后反复调用的推进函数。
std::function<bool(cli_result_t &)> cli_tool_t::start_pool_rm(json11::Json cfg)
{
    // 为跨越多轮异步读写的删除操作分配独立状态，终态时由闭包释放。
    auto pool_remover = new pool_remover_t();
    // 绑定当前命令的集群缓存和事务回调上下文。
    pool_remover->parent = this;

    // 优先解析统一的 pool 参数，未提供时才使用分开的编号和名称字段。
    if (!cfg["pool"].is_null())
    {
        // 先尝试从统一参数取得非零编号，以便直接查本地池表。
        pool_remover->pool_id = cfg["pool"].uint64_value();
        // 已有编号时清空名称，否则保留目标文本供缓存按名称匹配。
        pool_remover->pool_name = pool_remover->pool_id ? "" : cfg["pool"].as_string();
    }
    else
    {
        // 分开传参时从 pool_id 取得待删编号。
        pool_remover->pool_id = cfg["pool_id"].uint64_value();
        // 仅在编号为零时使用 pool_name，避免名称覆盖已指定的编号。
        pool_remover->pool_name = pool_remover->pool_id ? "" : cfg["pool_name"].as_string();
    }

    // 除布尔真值外也识别字符串 true、yes 和 1，以决定是否跳过镜像预检。
    pool_remover->force = json_is_true(cfg["force"]);

    // 捕获删除对象，使事件循环每次唤醒都能沿用同一目标和事务进度。
    return [pool_remover](cli_result_t & result)
    {
        // 推进预检或尚未完成的池表事务，遇到异步等待时暂时返回。
        pool_remover->loop();
        // 仅在删除成功或确认无法继续时交出最终结果。
        if (pool_remover->is_done())
        {
            // 先复制成功标志或错误信息，使结果不依赖即将释放的请求对象。
            result = pool_remover->result;
            // 后续无需再读写池表，释放本次请求和候选配置。
            delete pool_remover;
            // 通知事件循环注销消费者并调用命令行或 HTTP 完成回调。
            return true;
        }
        // 请求仍在等待事务完成，保留删除对象供下一轮轮询使用。
        return false;
    };
}
