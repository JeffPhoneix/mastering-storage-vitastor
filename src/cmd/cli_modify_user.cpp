// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "cli.h"
#include "cluster_client.h"
#include "str_util.h"

// Create/update/delete a user
// 一次用户变更保留原始组设置和最近读到的配置，供比较冲突后重新合并。
struct cli_modify_user_t
{
    // 借用命令客户端读取用户键并提交条件事务。
    cli_tool_t *parent;

    // 用户名直接构成配置键后缀，也用于补充返回对象。
    std::string user_name;
    // null 保留旧组，空数组清空组，其余数组整体替换组成员关系。
    json11::Json groups;
    // 删除命令置位后使用同一套版本检查删除用户键。
    bool del = false;

    // 1 等待初读，2 等待条件事务，100 表示可交付结果。
    int state = 0;
    // 分别保存命令错误码、文本及 JSON 数据。
    cli_result_t result;
    // 保存初读或上一次比较失败时返回的用户值和修改修订号。
    etcd_kv_t kv;
    // 每次尝试都从最近的用户配置重建待写对象。
    json11::Json::object new_cfg;

    // 仅在请求结束后允许启动闭包取走结果并释放对象。
    bool is_done()
    {
        return state == 100;
    }

    // 校验组参数后按用户键的当前版本执行创建、覆盖或删除。
    void loop()
    {
        // 初读已提交时跳过参数转换，直接等待原用户配置。
        if (state == 1)
            goto resume_1;
        // 已发出条件事务时从循环内部恢复，先判断本轮是否成功。
        else if (state == 2)
            goto resume_2;
        // 命令行组名字符串需要转换成用户配置使用的数组。
        if (groups.is_string())
        {
            // 空串明确清空所有组，非空串按逗号拆分并去掉空白和空项。
            groups = groups == "" ? std::vector<std::string>() : explode(",", groups.string_value(), true);
        }
        // 已提供数组时保留原始内容，只核对元素类型。
        else if (groups.is_array())
        {
            // 逐项核对组名，避免把混合类型数组写入配置。
            for (auto & gr: groups.array_items())
            {
                // 任意非字符串成员都会使整次请求在读键前以 EINVAL 结束。
                if (!gr.is_string())
                {
                    result = (cli_result_t){ .err = EINVAL, .text = "Group names must be strings" };
                    state = 100;
                    return;
                }
            }
        }
        // 除字符串和数组外只允许 null 表示不修改组，删除请求也经过此校验。
        else if (!groups.is_null())
        {
            result = (cli_result_t){ .err = EINVAL, .text = "Group names must be strings" };
            state = 100;
            return;
        }
        // 空用户名无法定位具体用户，拒绝对用户目录前缀发起操作。
        if (user_name == "")
        {
            result = (cli_result_t){ .err = EINVAL, .text = "User name must not be empty" };
            state = 100;
            return;
        }
        // 先精确读取用户键，取得合并底稿和首次比较所需的修订号。
        parent->etcd_txn(json11::Json::object {
            { "success", json11::Json::array { json11::Json::object {
                { "request_range", json11::Json::object {
                    { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/config/user/"+user_name) },
                } },
            } } }
        });
        // 保存初读恢复位置，等待客户端回调交付当前值。
        state = 1;
resume_1:
        // 初读尚未完成时避免将空响应误判为新用户。
        if (parent->waiting > 0)
            return;
        // 读请求失败直接交回通信错误，不进入创建或删除流程。
        if (parent->etcd_err.err)
        {
            result = parent->etcd_err;
            state = 100;
            return;
        }
        // 未查到键时解析得到零修订号，后续据此区分创建和更新。
        kv = parent->cli->st_cli->parse_etcd_kv(parent->etcd_result["responses"][0]["response_range"]["kvs"][0]);
        // 比较冲突时利用失败分支读到的新版本重试，此处没有次数上限。
        while (true)
        {
            // 每轮重新复制当前对象，保留其他请求已写入的非组字段。
            new_cfg = kv.value.object_items();
            // 删除时发现用户已不存在就记录 ENOENT，冲突重读后也会再次判断。
            if (!kv.mod_revision && del)
            {
                result = (cli_result_t){ .err = ENOENT, .text = "User "+user_name+" does not exist" };
                state = 100;
                // 此处仅跳出重试循环，后面的统一收尾仍会重写文本和数据。
                break;
            }
            // 只有明确提供组参数才覆盖原组，空数组同样会写入。
            if (!groups.is_null())
                new_cfg["groups"] = groups;
            // 把版本比较、目标变更和冲突时的重读放在同一次事务中。
            parent->etcd_txn(json11::Json::object {
                { "compare", json11::Json::array { json11::Json::object {
                    { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/config/user/"+user_name) },
                    // 已有用户要求修改修订号相等，新用户要求键版本仍为零。
                    { "target", kv.mod_revision ? "MOD" : "VERSION" },
                    { kv.mod_revision ? "mod_revision" : "version", kv.mod_revision },
                } } },
                { "success", json11::Json::array {
                    // 删除只指定用户键，创建或更新则写入本轮合并的完整对象。
                    del ? json11::Json::object { { "request_delete_range", json11::Json::object {
                        { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/config/user/"+user_name) },
                    } } } : json11::Json::object { { "request_put", json11::Json::object {
                        { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/config/user/"+user_name) },
                        // 此时尚未添加用于返回的 name，用户名由键后缀标识。
                        { "value", base64_encode(json11::Json(new_cfg).dump()) }
                    } } },
                } },
                // 比较失败时读取同一个用户键，为下一轮合并提供最新底稿。
                { "failure", json11::Json::array { json11::Json::object {
                    { "request_range", json11::Json::object {
                        { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/config/user/"+user_name) },
                    } },
                } } },
            });
            // 再次进入动作时从本轮条件事务的完成检查继续。
            state = 2;
resume_2:
            // 等回调填好响应后才能区分写入成功和版本冲突。
            if (parent->waiting > 0)
                return;
            // 通信失败时没有可靠的新版本可供合并，直接返回底层错误。
            if (parent->etcd_err.err)
            {
                result = parent->etcd_err;
                state = 100;
                return;
            }
            // 事务确认变更已执行后结束重试。
            if (parent->etcd_result["succeeded"].bool_value())
                break;
            // 比较未通过就取出失败分支的读取结果，下一轮重新判断键是否存在。
            kv = parent->cli->st_cli->parse_etcd_kv(parent->etcd_result["responses"][0]["response_range"]["kvs"][0]);
        }
        // 成功和删除缺失用户两条路径都会进入这里，已有错误码不会被清零。
        state = 100;
        // 统一按操作类型生成文本，因此缺失用户的错误说明也会被覆盖。
        result.text = del ? "User "+user_name+" removed" : "User "+user_name+" modified";
        // 仅为返回对象补上键中的用户名，不再向 etcd 写入。
        new_cfg["name"] = user_name;
        // 删除路径固定返回 ok=true，即使前面已记录 ENOENT 也保留这一数据。
        result.data = del ? json11::Json::object{ { "ok", true } } : new_cfg;
    }
};

// 为修改和删除用户两个入口构造共用的异步动作。
std::function<bool(cli_result_t &)> cli_tool_t::start_modify_user(json11::Json cfg)
{
    // 让用户配置和比较版本跨越多次事务回调。
    auto creator = new cli_modify_user_t();
    // 使用当前命令的等待计数和集群配置前缀。
    creator->parent = this;
    // 从分派层传入的 name 确定唯一的用户键。
    creator->user_name = cfg["name"].string_value();
    // 保留参数原始类型，首次执行时再区分省略、字符串和数组。
    creator->groups = cfg["groups"];
    // 删除别名由分派层设置 remove，普通修改默认走写入分支。
    creator->del = cfg["remove"].bool_value();
    // 闭包持有用户请求，版本冲突后仍使用同一份修改意图。
    return [creator](cli_result_t & result)
    {
        // 推进初读或继续处理本轮条件事务。
        creator->loop();
        // 进入终态后先交出完整结果，再销毁保存当前用户版本的对象。
        if (creator->is_done())
        {
            result = creator->result;
            delete creator;
            // 结束轮询，调用者仍需读取结果中的错误码。
            return true;
        }
        // 事务仍在等待时保留请求，供下一次唤醒继续使用。
        return false;
    };
}
