// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "cli.h"
#include "cluster_client.h"
#include "str_util.h"
#include "json_util.h"
#include "http_client.h"

// Reweight OSD, change tags or set noout flag
// 保存单个 OSD 的修改意图，以及从读取旧配置到条件写回所需的状态。
struct osd_changer_t
{
    // 借用命令上下文访问集群前缀和两次事务的回包。
    cli_tool_t *parent;

    // 同一编号用于查统计和读写配置，零表示没有有效目标。
    osd_num_t osd_num = 0;
    // 区分保留现有标签和显式提交空标签列表。
    bool set_tags = false;
    // 提交的标签整体替换旧列表，空列表用于移除标签配置。
    std::vector<std::string> new_tags;
    // 只有显式指定权重时才改动原配置中的比例。
    bool set_reweight = false;
    // 权重是容量的无量纲乘数，默认值 1 表示按完整容量计算。
    double new_reweight = 1;
    // 区分未指定 noout 和明确要求关闭它。
    bool set_noout = false;
    // 保存按真假解析的选项，非零时要求监视器保留离线 OSD 的分布资格。
    double new_noout = false;
    // 允许在缺少有效统计对象时预设配置，仍需通过写入比较。
    bool force = false;

    // 从原配置复制全部字段，只覆盖本次明确要求修改的部分。
    json11::Json::object osd_cfg;
    // 记录配置键的修改修订号，零值走尚未创建的比较分支。
    uint64_t osd_cfg_mod_rev = 0;
    // 分别保存写入前提和条件成立时执行的删除或覆盖请求。
    json11::Json::array compare, success;

    // 1 等待读取，2 等待写回，100 表示命令已结束。
    int state = 0;
    // 此成员在当前修改流程中未使用，实际轮询闭包由启动函数返回。
    std::function<bool(cli_result_t &)> cb;
    // 保存校验错误、事务错误或最终合并出的配置。
    cli_result_t result;

    // 向外层区分等待事务与已经可以取走结果的状态。
    bool is_done()
    {
        return state == 100;
    }

    // 先核对目标并读取旧配置，再按读取时的修订条件写回修改。
    void loop()
    {
        // 已发出联合读取时直接等待统计和配置返回。
        if (state == 1)
            goto resume_1;
        // 写事务发出后只消费其结果，避免重复追加比较和写操作。
        else if (state == 2)
            goto resume_2;
        // 零编号无法指定有效 OSD，在访问 etcd 前返回 EINVAL。
        if (!osd_num)
        {
            result = (cli_result_t){ .err = EINVAL, .text = "OSD number is missing" };
            state = 100;
            return;
        }
        // 三项均未指定时拒绝无意义的读写，单独提供 force 也不能更新。
        if (!set_tags && !set_reweight && !set_noout)
        {
            result = (cli_result_t){ .err = EINVAL, .text = "Nothing to update" };
            state = 100;
            return;
        }
        // 允许以零权重退出分布，但负比例无效。
        if (set_reweight && new_reweight < 0)
        {
            result = (cli_result_t){ .err = EINVAL, .text = "Reweight can't be negative" };
            state = 100;
            return;
        }
        // 权重最多取完整容量的 1 倍，超出时直接返回参数错误。
        if (set_reweight && new_reweight > 1)
        {
            result = (cli_result_t){ .err = EINVAL, .text = "Reweight can't be larger than 1" };
            state = 100;
            return;
        }
        // 在同一读事务中取得存在性依据和待合并的单节点配置。
        parent->etcd_txn(json11::Json::object {
            { "success", json11::Json::array {
                json11::Json::object {
                    // 第一项查统计键，已分号的空占位对象也能通过后面的检查。
                    { "request_range", json11::Json::object {
                        { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/osd/stats/"+std::to_string(osd_num)) },
                    } },
                },
                json11::Json::object {
                    // 第二项读取配置内容和修订号，供条件写回使用。
                    { "request_range", json11::Json::object {
                        { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/config/osd/"+std::to_string(osd_num)) },
                    } },
                },
            } },
        });
        // 保存读阶段恢复点，下一次轮询无需重复校验和查询。
        state = 1;
resume_1:
        // 等到回调填入两项读取结果再判断目标是否存在。
        if (parent->waiting > 0)
            return;
        // 读取出错时不能把空响应当作缺失配置继续写入。
        if (parent->etcd_err.err)
        {
            result = parent->etcd_err;
            state = 100;
            return;
        }
        {
            // 解码第一项的统计值，此处不检查 OSD 是否在线。
            auto osd_stats = parent->cli->st_cli->parse_etcd_kv(parent->etcd_result["responses"][0]["response_range"]["kvs"][0]).value;
            // 没有对象形式的统计值且未强制设置时，以 ENOENT 结束。
            if (!osd_stats.is_object() && !force)
            {
                result = (cli_result_t){ .err = ENOENT, .text = "OSD "+std::to_string(osd_num)+" does not exist. Use --force to set configuration anyway" };
                state = 100;
                return;
            }
            // 解码第二项配置，使原值和用于比较的修订号来自同一次读取。
            auto kv = parent->cli->st_cli->parse_etcd_kv(parent->etcd_result["responses"][1]["response_range"]["kvs"][0]);
            // 只记录配置键的修订号，统计上报不会参与写回比较。
            osd_cfg_mod_rev = kv.mod_revision;
            // 以旧对象为底稿，缺失配置时从空对象开始。
            osd_cfg = kv.value.object_items();
            // 未指定权重时保留旧值，即使请求对象的默认比例为 1。
            if (set_reweight)
            {
                // 非默认比例需要显式保存，包括使权重归零的请求。
                if (new_reweight != 1)
                    osd_cfg["reweight"] = new_reweight;
                else
                    // 恢复完整权重时删除覆盖项，让监视器使用默认比例。
                    osd_cfg.erase("reweight");
            }
            // 只有提供标签参数才替换原有的放置标签。
            if (set_tags)
            {
                // 非空列表整体写回，旧标签不会自动并入。
                if (new_tags.size())
                    osd_cfg["tags"] = new_tags;
                else
                    // 显式空列表清除配置中的标签字段。
                    osd_cfg.erase("tags");
            }
            // 省略 noout 时保持原有离线保留策略。
            if (set_noout)
            {
                // 开启时写入 JSON 布尔值，供监视器判断离线节点能否保留。
                if (new_noout)
                    osd_cfg["noout"] = true;
                else
                    // 关闭时移除标记，恢复默认的离线判断。
                    osd_cfg.erase("noout");
            }
            // 读到已有配置时用其修改修订号限制写回。
            if (osd_cfg_mod_rev)
            {
                // 只拒绝更新的修订号，读后键被删除也可能通过这个小于比较。
                compare.push_back(json11::Json::object {
                    { "target", "MOD" },
                    { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/config/osd/"+std::to_string(osd_num)) },
                    { "result", "LESS" },
                    { "mod_revision", osd_cfg_mod_rev+1 },
                });
            }
            else
            {
                // 原来没有配置时要求版本仍为零，避免覆盖并发创建的键。
                compare.push_back(json11::Json::object {
                    { "target", "VERSION" },
                    { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/config/osd/"+std::to_string(osd_num)) },
                    { "version", 0 },
                });
            }
            // 清除最后一个覆盖项后直接删除整键，避免保留空配置。
            if (!osd_cfg.size())
            {
                // 删除范围只有当前编号的配置键，不影响统计和在线状态。
                success.push_back(json11::Json::object {
                    { "request_delete_range", json11::Json::object {
                        { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/config/osd/"+std::to_string(osd_num)) },
                    } },
                });
            }
            else
            {
                // 有字段留下时写回完整对象，包括本次未触及的配置。
                success.push_back(json11::Json::object {
                    { "request_put", json11::Json::object {
                        { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/config/osd/"+std::to_string(osd_num)) },
                        { "value", base64_encode(json11::Json(osd_cfg).dump()) },
                    } },
                });
            }
        }
        // 将前面选定的比较条件与唯一的写操作一起交给 etcd。
        parent->etcd_txn(json11::Json::object {
            { "compare", compare },
            { "success", success },
        });
        // 从这里开始只等待条件写事务的应答。
        state = 2;
resume_2:
        // 提交请求后仍需等回调更新比较结果。
        if (parent->waiting > 0)
            return;
        // 写入通信错误直接上报，不能按普通版本冲突处理。
        if (parent->etcd_err.err)
        {
            result = parent->etcd_err;
            state = 100;
            return;
        }
        // 比较未通过时返回 EAGAIN，由调用者重新读取并发修改后的配置。
        if (!parent->etcd_result["succeeded"].bool_value())
        {
            result = (cli_result_t){ .err = EAGAIN, .text = "OSD "+std::to_string(osd_num)+" configuration was modified by someone else, please repeat your request" };
            state = 100;
            return;
        }
        // 写事务成功后返回合并结果，删除整键时返回空对象。
        result = (cli_result_t){
            .err = 0,
            .text = "OSD "+std::to_string(osd_num)+" configuration modified",
            .data = osd_cfg,
        };
        // 配置事务已确认，命令不再等待监视器重新计算分布。
        state = 100;
    }
};

// 将 modify-osd 参数转换为可区分省略、设置和清除的修改请求。
std::function<bool(cli_result_t &)> cli_tool_t::start_modify_osd(json11::Json cfg)
{
    // 为两次异步事务分配同一个修改上下文。
    auto changer = new osd_changer_t();
    // 让修改动作使用发起命令的客户端和回包缓冲。
    changer->parent = this;
    // 读取命令分派层传入的目标编号，零值留给首次轮询拒绝。
    changer->osd_num = cfg["osd_num"].uint64_value();
    // 非空值表示调用者明确提供了标签选项。
    if (!cfg["tags"].is_null())
    {
        // 在解析内容前标记更新，使空字符串也能清除旧标签。
        changer->set_tags = true;
        // 命令行用逗号分隔标签，空字符串保留空列表。
        if (cfg["tags"].is_string())
        {
            // 有内容时按逗号拆分，剔除两端空白和空项。
            if (cfg["tags"].string_value() != "")
                changer->new_tags = explode(",", cfg["tags"].string_value(), true);
        }
        // 数组输入逐项转换为字符串，其他非空类型不会填入标签。
        else if (cfg["tags"].is_array())
        {
            // 保留数组给出的顺序，每项作为一个完整标签。
            for (auto item: cfg["tags"].array_items())
                changer->new_tags.push_back(item.as_string());
        }
    }
    // 通过是否为 null 判断用户有没有指定权重，零也是有效输入。
    if (!cfg["reweight"].is_null())
    {
        changer->set_reweight = true;
        // 保存数值比例，范围检查在发起读事务之前完成。
        changer->new_reweight = cfg["reweight"].number_value();
    }
    // 显式 false 也要触发更新，才能撤销已有 noout。
    if (!cfg["noout"].is_null())
    {
        changer->set_noout = true;
        // 字符串 true、yes、1 均表示开启，其余字符串表示关闭。
        changer->new_noout = json_is_true(cfg["noout"]);
    }
    // 将强制选项留给统计对象存在性检查。
    changer->force = cfg["force"].bool_value();
    // 轮询闭包持有合并中的配置，跨越读取和写回两次等待。
    return [changer](cli_result_t & result)
    {
        // 根据恢复位置继续校验、合并或确认写入。
        changer->loop();
        // 只有最终结果就绪才能复制给轮询器并销毁修改上下文。
        if (changer->is_done())
        {
            result = changer->result;
            delete changer;
            // 通知轮询器注销动作并调用命令完成回调。
            return true;
        }
        // 任一事务尚未返回时保留当前修改请求。
        return false;
    };
}
