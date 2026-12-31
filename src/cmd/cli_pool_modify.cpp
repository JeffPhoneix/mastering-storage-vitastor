// Copyright (c) MIND Software LLC, 2023 (info@mindsw.io)
// I accept Vitastor CLA: see CLA-en.md for details
// Copyright (c) Vitaliy Filippov, 2024
// License: VNPL-1.1 (see README.md for details)

#include <ctype.h>
#include "cli.h"
#include "cli_pool_cfg.h"
#include "cluster_client.h"
#include "str_util.h"

// 保存一次资源池修改的输入、读写进度和待提交配置，供事件循环反复推进。
struct pool_changer_t
{
    // 借用发起命令的工具对象访问集群缓存、事务回包和在途计数。
    cli_tool_t *parent;

    // Required parameters (id/name)
    // 非零池号用于定位池表键和镜像范围，按名称查找时由匹配项补齐。
    pool_id_t pool_id = 0;
    // 非空时按旧名称查找，按编号查到时也会在这里保存编号文本。
    std::string pool_name;
    // 保留调用者提供的修改参数，重读池表后仍可从原始要求重新合并。
    json11::Json::object cfg;
    // 校验器在此副本中规范化字段，并从旧池配置补齐未指定的参数。
    json11::Json::object new_cfg;
    // 强制模式放宽已有池的布局变更限制，并跳过应用用途的镜像检查。
    bool force = false;

    // 保存本轮从池表选出的旧配置，空值表示尚未匹配目标。
    json11::Json old_cfg;

    // 初值 0 解析参数，1 等待读池表，2 等待条件写，100 表示已收尾。
    int state = 0;
    // 暂存校验错误、事务错误或成功写入的单池配置，完成时交给调用者。
    cli_result_t result;

    // Updated pools
    // 保存替换目标项后的整张池表，写入成功后也从中提取返回值。
    json11::Json new_pools;

    // Expected pools mod revision
    // 记录生成候选池表时所读键的修改修订号，供写事务检测并发更新。
    uint64_t pools_mod_rev;

    // 成功和不可继续的错误都允许外层取走结果并释放修改对象。
    bool is_done() { return state == 100; }

    // 依次读取池表、合并并校验目标配置，再尝试按修订号写回整表。
    void loop()
    {
        // 已发出读取请求时直接检查回包，避免再次提交读取。
        if (state == 1)
            goto resume_1;
        // 已发出写事务时从等待写结果处恢复，保留本轮候选配置。
        else if (state == 2)
            goto resume_2;
        // 优先使用命令分派传入的统一目标参数，只有它为空才读取分开的字段。
        if (!cfg["pool"].is_null())
        {
            // 先尝试取得池号，非零值将直接用作池表的数字键。
            pool_id = cfg["pool"].uint64_value();
            // 无有效编号时保留字符串作为旧池名，避免与待设置的新名称混用。
            pool_name = pool_id ? "" : cfg["pool"].string_value();
        }
        else
        {
            // 未提供统一目标时从 id 取得待修改池的编号。
            pool_id = cfg["id"].uint64_value();
            // 只有编号为零时才用 old_name 定位，name 留给改名操作。
            pool_name = pool_id ? "" : cfg["old_name"].string_value();
        }
        // 编号为零且旧名称为空时没有可查找的目标。
        if (!pool_id && pool_name == "")
        {
            // 修改入口将缺少目标报告为 ENOENT，此时尚未访问 etcd。
            result = (cli_result_t){ .err = ENOENT, .text = "Pool ID or name is required to modify it" };
            // 标记参数错误为最终结果，阻止外层继续轮询。
            state = 100;
            return;
        }
// 首次读取和写冲突后的重读共用此入口，重试沿用当前池号和名称。
resume_0:
        // Get pools from etcd
        // 通过无比较条件的事务取得池表内容和对应的修改修订号。
        parent->etcd_txn(json11::Json::object {
            { "success", json11::Json::array {
                json11::Json::object {
                    { "request_range", json11::Json::object {
                        // 所有池共用集群前缀下的一个配置键，按 etcd 接口要求编码键名。
                        { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/config/pools") },
                    } }
                },
            } },
        });
        // 记录读请求已发出，下次唤醒时从读取完成检查继续。
        state = 1;
resume_1:
        // 事务回调尚未减少在途计数时先让出事件循环，不能消费旧回包。
        if (parent->waiting > 0)
            return;
        // 读取通信失败时无法确定旧配置和版本，停止本次修改。
        if (parent->etcd_err.err)
        {
            // 将事务回调记录的错误码和原因原样交给命令调用者。
            result = parent->etcd_err;
            // 读取错误不进入后面的版本冲突重试。
            state = 100;
            return;
        }
        {
            // Parse received pools from etcd
            // 解码唯一范围请求的首个键值，同时取得池表 JSON 和该键的修改修订号。
            auto kv = parent->cli->st_cli->parse_etcd_kv(parent->etcd_result["responses"][0]["response_range"]["kvs"][0]);

            // Get pool by name or ID
            // 丢弃上一轮匹配结果，避免目标已经消失时仍用旧配置更新。
            old_cfg = json11::Json();
            // 只要名称非空就按名称查找，包括上轮按编号查找后留下的编号文本。
            if (pool_name != "")
            {
                // 池表以编号为键，按名称定位需要逐项检查配置中的名称字段。
                for (auto & pce: kv.value.object_items())
                {
                    // 只接受与当前查找名称完全相同的配置。
                    if (pce.second["name"] == pool_name)
                    {
                        // 从匹配项的键还原池号，后续镜像检查和替换均使用它。
                        pool_id = stoull_full(pce.first);
                        // 保存命中的配置作为合并基础，找到首项后停止遍历。
                        old_cfg = pce.second;
                        break;
                    }
                }
            }
            else
            {
                // 将编号转为池表键并存入名称字段，写冲突重读时该字段仍非空。
                pool_name = std::to_string(pool_id);
                // 首次按编号定位可直接取对应配置，无需遍历所有池名。
                old_cfg = kv.value[pool_name];
            }
            // 名称未命中、编号键缺失或配置不是对象时都不能合并修改。
            if (!old_cfg.is_object())
            {
                // 将无法取得有效旧配置报告为目标池不存在。
                result = (cli_result_t){ .err = ENOENT, .text = "Pool "+pool_name+" does not exist" };
                // 终止本次请求，避免把修改操作变成新增池。
                state = 100;
                return;
            }

            // Update pool
            // 每轮从原始参数重建候选配置，避免带入上次合并得到的旧字段。
            new_cfg = cfg;
            // 原地合并旧配置并校验变更，缺省块大小和位图粒度取集群的字节值。
            result.text = validate_pool_config(new_cfg, old_cfg, parent->cli->st_cli->global_block_size,
                parent->cli->st_cli->global_bitmap_granularity, force);
            // 校验器以非空原因说明拒绝本次变更，空串才允许继续。
            if (result.text != "")
            {
                // 保留校验器给出的具体原因，并将配置错误归为 EINVAL。
                result.err = EINVAL;
                // 参数不合法时结束轮询，不发送写事务。
                state = 100;
                return;
            }
            // 仅在合并后的名称发生变化时检查新名称是否已被占用。
            if (new_cfg["name"] != old_cfg["name"])
            {
                // 在生成候选配置所用的同一份池表中逐项检查名称冲突。
                for (auto & pce: kv.value.object_items())
                {
                    // 任一现有池使用新名称都会使这次改名失败。
                    if (pce.second["name"] == new_cfg["name"])
                    {
                        // 返回 EEXIST 并指出占用名称的池号，便于调用者另选名称。
                        result = (cli_result_t){
                            .err = EEXIST,
                            .text = "Pool with name \""+new_cfg["name"].string_value()+"\" already exists (ID "+pce.first+")",
                        };
                        // 名称冲突属于业务错误，不能靠重发当前写事务解决。
                        state = 100;
                        return;
                    }
                }
            }
            // 非强制模式检查合并后仍带应用用途的池，即使用途是从旧配置继承的。
            if (new_cfg.find("used_for_app") != new_cfg.end() && !force)
            {
                // Check that pool doesn't have images
                // 从池内编号零构造下界，在有序镜像缓存中定位本池可能出现的首项。
                auto img_it = parent->cli->st_cli->inode_config.lower_bound(INODE_WITH_POOL(pool_id, 0));
                // 仅当首项属于本池且名称恰好等于 fs: 后的元数据镜像名时才允许跳过。
                if (img_it != parent->cli->st_cli->inode_config.end() &&
                    INODE_POOL(img_it->first) == pool_id &&
                    new_cfg["used_for_app"].string_value().substr(0, 3) == "fs:" &&
                    img_it->second.name == new_cfg["used_for_app"].string_value().substr(3))
                {
                    // Only allow metadata image to exist in the FS pool
                    // 只豁免这一张元数据镜像，下一项仍须接受同池检查。
                    img_it++;
                }
                // 相同池号的镜像连续排列，当前位置仍在本池就说明存在不允许的镜像。
                if (img_it != parent->cli->st_cli->inode_config.end() && INODE_POOL(img_it->first) == pool_id)
                {
                    // 此处用 ENOENT 报告镜像占用，并要求先清除冲突镜像。
                    result = (cli_result_t){ .err = ENOENT, .text = "Pool "+pool_name+" has block images, delete them before using it for VitastorFS, S3 or another app" };
                    // 保留原池用途并结束请求，不继续构造写事务。
                    state = 100;
                    return;
                }
            }

            // Update pool
            // 复制本轮读取的整张池表，使其他池的配置随目标项一并保留。
            auto pls = kv.value.object_items();
            // 改名也沿用原池号，只替换该编号下的配置对象。
            pls[std::to_string(pool_id)] = new_cfg;
            // 将候选整表保存在请求对象中，跨越异步写入等待期。
            new_pools = pls;

            // Expected pools mod revision
            // 写入条件必须取自生成这份候选表的同一次读取。
            pools_mod_rev = kv.mod_revision;
        }
        // Update pools in etcd
        // 让 etcd 在同一事务中比较池表版本并决定是否写入，避免覆盖较新的整表。
        parent->etcd_txn(json11::Json::object {
            { "compare", json11::Json::array {
                json11::Json::object {
                    // 比较共享配置键的最后修改修订号，其他池的写入也会影响本次比较。
                    { "target", "MOD" },
                    { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/config/pools") },
                    // 当前修订号小于读取值加一才通过，任何更高修订号都会阻止写入。
                    { "result", "LESS" },
                    { "mod_revision", pools_mod_rev+1 },
                }
            } },
            // 仅在版本比较成立时执行写入，比较失败则保持现有池表。
            { "success", json11::Json::array {
                json11::Json::object {
                    { "request_put", json11::Json::object {
                        { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/config/pools") },
                        // 将包含所有池的 JSON 序列化并编码为该键的新值。
                        { "value", base64_encode(new_pools.dump()) },
                    } },
                },
            } },
        });
        // 写事务已经提交给客户端，仍需等待回包确认比较结果。
        state = 2;
resume_2:
        // 在途请求未完成时保留候选表，等待事务回调唤醒。
        if (parent->waiting > 0)
            return;
        // 通信出错时无法凭回包判断条件写是否生效，优先交回错误。
        if (parent->etcd_err.err)
        {
            // 沿用事务层记录的错误信息，不把通信异常当成版本冲突。
            result = parent->etcd_err;
            // 本层停止重试，交由调用者处理写入结果不确定的情况。
            state = 100;
            return;
        }
        // 通信成功仍须检查事务比较结果，未通过时本轮候选表没有写入。
        if (!parent->etcd_result["succeeded"].bool_value())
        {
            // CAS failure - retry
            fprintf(stderr, "Warning: pool configuration was modified in the meantime by someone else\n");
            // 重读最新池表并重新匹配、合并和校验，跳过最初的参数解析。
            goto resume_0;
        }
        // Successfully updated pool
        // 配置事务成功即可应答，无需等待监视器调整 PG 布局。
        result = (cli_result_t){
            .err = 0,
            .text = "Pool "+pool_name+" updated",
            // 只向调用者返回本次写入的目标池配置，省去其他池的内容。
            .data = new_pools[std::to_string(pool_id)],
        };
        // 成功结果已齐备，允许外层结束本次轮询。
        state = 100;
    }
};

// 为命令行或 HTTP 调用创建资源池修改任务，返回由事件循环驱动的完成检查函数。
std::function<bool(cli_result_t &)> cli_tool_t::start_pool_modify(json11::Json cfg)
{
    // 请求对象需要跨越读写两次异步等待，完成后由下方闭包释放。
    auto pool_changer = new pool_changer_t();
    // 绑定本次命令的事务通道，稍后由客户端就绪回调启动轮询。
    pool_changer->parent = this;
    // 复制参数对象，确保每次版本冲突后都能重新应用调用者的修改。
    pool_changer->cfg = cfg.object_items();
    // 修改入口直接读取布尔值，供布局校验和镜像占用检查共用。
    pool_changer->force = cfg["force"].bool_value();
    // 捕获同一个修改对象，使多次轮询能从上次暂停的阶段继续。
    return [pool_changer](cli_result_t & result)
    {
        // 推进到下一次异步等待、业务错误或写入成功。
        pool_changer->loop();
        // 只有进入终态后才能交出结果并销毁保存进度的对象。
        if (pool_changer->is_done())
        {
            // 在释放请求之前复制返回数据或错误，供完成回调读取。
            result = pool_changer->result;
            // 请求已无后续处理，释放其持有的参数和池表副本。
            delete pool_changer;
            // 通知事件循环注销消费者，并将最终结果送往命令或 HTTP 应答。
            return true;
        }
        // 尚在等待读写回包，保留对象和消费者供下一次唤醒使用。
        return false;
    };
}
