// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include <unistd.h>
#include "str_util.h"
#include "cluster_client.h"
#include "cli.h"

// 根据请求身份和读写方向判断当前镜像是否允许访问。
bool cli_tool_t::check_image_perm(const inode_config_t & cfg, bool write)
{
    // !user = not http mode
    // 未绑定用户、管理员或镜像所有者直接通过，未启用权限控制的 HTTP 请求也可能没有用户。
    return !user || is_admin || (user->name == cfg.owner ||
        // 镜像明确配置了所有者组且请求用户属于该组时，读写均允许。
        cfg.owner_group != "" && user->groups.find(cfg.owner_group) != user->groups.end() ||
        // 读者组仅在请求读权限时生效，空组名不能授予权限。
        !write && cfg.reader_group != "" && user->groups.find(cfg.reader_group) != user->groups.end());
}

// 从镜像配置提取可交付给创建、修改等命令调用者的结构化结果。
json11::Json::object cli_tool_t::format_image(const inode_config_t & cfg)
{
    // 完整 inode 的高位包含池号，用它查找对应的池配置。
    auto pool_it = cli->st_cli->pool_config.find(INODE_POOL(cfg.num));
    // 池配置可能暂时不可用，此时仍能根据 inode 返回数字标识。
    bool good_pool = pool_it != cli->st_cli->pool_config.end();
    // 先收集镜像本身的标识、容量和状态，再补充可选的权限及父层信息。
    auto img = json11::Json::object {
        { "name", cfg.name },
        // 容量以字节返回，保留配置中的实际大小。
        { "size", cfg.size },
        // 完整标识可直接用于客户端的 inode 配置索引。
        { "inode_id", cfg.num },
        // 去除池号位后得到该池内部使用的 inode 编号。
        { "inode_num", INODE_NO_POOL(cfg.num) },
        // 单独给出池号，便于调用者与池内编号组合使用。
        { "pool_id", (uint64_t)INODE_POOL(cfg.num) },
        { "pool_name", good_pool ? pool_it->second.name : "? (ID:"+std::to_string(INODE_POOL(cfg.num))+")" },
        // 分别保留只读和删除标记，调用者可以区分这两种镜像状态。
        { "readonly", cfg.readonly },
        { "deleted", cfg.deleted },
    };
    // 仅在配置指定所有者时返回该身份，未设置时省略字段。
    if (cfg.owner != "")
    {
        img["owner"] = cfg.owner;
    }
    // 非空的所有者组参与镜像读写权限判断。
    if (cfg.owner_group != "")
    {
        img["owner_group"] = cfg.owner_group;
    }
    // 将只授予读取权限的组与所有者组分开返回。
    if (cfg.reader_group != "")
    {
        img["reader_group"] = cfg.reader_group;
    }
    // 配置了密钥时只报告加密状态及允许公开的外部密钥标识。
    if (!cfg.enc_key.empty())
    {
        // 以布尔值表示镜像启用了加密，不把密钥内容加入结果。
        img["encrypted"] = true;
        // Only show Vault key IDs
        // 仅带 Vault 前缀的引用可以作为密钥标识交给调用者。
        if (cfg.enc_key.substr(0, strlen(VAULT_KEY_PREFIX)) == VAULT_KEY_PREFIX)
            img["enc_key_id"] = cfg.enc_key;
    }
    // 父层标识为零时没有父子关系，结果中省略全部父层字段。
    if (cfg.parent_id)
    {
        // 父层可能位于其他池，必须用完整 inode 标识查找。
        auto parent_it = cli->st_cli->inode_config.find(cfg.parent_id);
        // 只有本地配置仍包含父层时才能读取其名称。
        if (parent_it != cli->st_cli->inode_config.end())
        {
            img["parent_name"] = parent_it->second.name;
        }
        else
        {
            img["parent_name"] = "Pool:"+std::to_string(INODE_POOL(cfg.parent_id))+",ID:"+std::to_string(INODE_NO_POOL(cfg.parent_id));
        }
        // 即使未找到父层配置，也保留子层记录的完整父标识。
        img["parent_inode_id"] = cfg.parent_id;
        // 从父标识本身拆出池内编号，避免误用子层的编号。
        img["parent_inode_num"] = INODE_NO_POOL(cfg.parent_id);
        // 跨池克隆的父池号可能与当前镜像所属池不同。
        img["parent_pool_id"] = (uint64_t)INODE_POOL(cfg.parent_id);
    }
    // 返回独立的结果对象，调用者可以直接放入 cli_result_t 的 data。
    return img;
}

// 在层数据合并后有条件地改写当前层的父引用，零值新父表示解除关联。
void cli_tool_t::change_parent(inode_t cur, inode_t old_parent, inode_t new_parent, cli_result_t *result)
{
    // 从客户端缓存取得当前层的完整配置及本次条件写入所依据的修订号。
    auto cur_cfg_it = cli->st_cli->inode_config.find(cur);
    // 当前层已从缓存消失时，无法构造保留其余属性的配置更新。
    if (cur_cfg_it == cli->st_cli->inode_config.end())
    {
        char buf[128];
        snprintf(buf, 128, "Inode 0x%jx disappeared", cur);
        // 通过调用方提供的结果对象同步报告 EIO。
        *result = (cli_result_t){ .err = EIO, .text = buf };
        // 此时尚未增加等待计数，也没有异步回调需要等待。
        return;
    }
    // 在副本上修改父引用，条件写入成功前不改动共享配置缓存。
    inode_config_t new_cfg = cur_cfg_it->second;
    // 保留发起操作时的层名，回调时原缓存条目可能已经变化。
    std::string cur_name = new_cfg.name;
    // 将完整 inode 拆成池号和池内编号，构造并编码当前层的 etcd 配置键。
    std::string cur_cfg_key = base64_encode(cli->st_cli->etcd_prefix+
        "/config/inode/"+std::to_string(INODE_POOL(cur))+
        "/"+std::to_string(INODE_NO_POOL(cur)));
    // 用新父的完整标识替换副本中的引用，传零即可去掉父层。
    new_cfg.parent_id = new_parent;
    // 序列化时跨池父层另带 parent_pool，父标识为零则省略父层字段。
    json11::Json::object cur_cfg_json = cli->st_cli->serialize_inode_cfg(&new_cfg);
    // 提交前登记在途事务，调用方据此保留状态对象和结果存储。
    waiting++;
    // 先加入当前层的版本条件，非零旧父还需追加一项比较。
    json11::Json::array cmp = json11::Json::array {
        json11::Json::object {
            // 比较键的最后修改修订号，检测读取缓存后出现的更新。
            { "target", "MOD" },
            { "key", cur_cfg_key },
            // 使用严格小于配合修订号加一，排除比缓存版本更新的配置。
            { "result", "LESS" },
            { "mod_revision", new_cfg.mod_revision+1 },
        },
    };
    // 只有调用方传入非零旧父标识时，才将旧父配置纳入同一事务的版本检查。
    if (old_parent)
    {
        // 旧父可能跨池，按其自身的池号和池内编号构造比较键。
        std::string parent_cfg_key = base64_encode(cli->st_cli->etcd_prefix+
            "/config/inode/"+std::to_string(INODE_POOL(old_parent))+
            "/"+std::to_string(INODE_NO_POOL(old_parent)));
        // 这里直接按键取旧父配置，依赖上层在调用前已确认该条目存在。
        auto & parent_cfg = cli->st_cli->inode_config.at(old_parent);
        // 让当前层与旧父的判断共同约束写入，此处没有追加新父的版本条件。
        cmp.push_back(json11::Json::object {
            { "target", "MOD" },
            { "key", parent_cfg_key },
            { "result", "LESS" },
            // 旧父出现更高的修改修订号时，本次重挂不能按原计划写入。
            { "mod_revision", parent_cfg.mod_revision+1 },
        });
    }
    // 直接提交带专用结果回调的事务，避免借用通用事务的响应槽。
    cli->st_cli->etcd_txn_slow(json11::Json::object {
        // etcd 在同一事务内检查已收集的各项版本条件。
        { "compare", cmp },
        // 只有所有比较通过才执行下面的配置覆盖，失败分支没有写操作。
        { "success", json11::Json::array {
            json11::Json::object {
                // 只更新当前层的配置键，旧父和新父本身不在这里改写。
                { "request_put", json11::Json::object {
                    { "key", cur_cfg_key },
                    // 将修改后的完整配置转成 JSON 文本，再按 etcd 接口要求编码。
                    { "value", base64_encode(json11::Json(cur_cfg_json).dump()) },
                } }
            },
        } },
    // 回调按值保留层标识和原名，结果指针指向仍在等待的上层动作。
    }, [this, result, new_parent, cur, cur_name](std::string err, json11::Json res)
    {
        // 请求返回错误时无法据响应确认事务结果，优先报告通信失败。
        if (err != "")
        {
            // 将底层错误附在 EIO 结果中，本层不自行重做数据合并。
            *result = (cli_result_t){ .err = EIO, .text = "Error changing parent of "+cur_name+": "+err };
        }
        // 收到正常响应仍需检查比较结果，条件未通过时不会执行成功分支。
        else if (!res["succeeded"].bool_value())
        {
            // 用 EAGAIN 告知上层应重新核对配置，已经合并的数据不会在这里回滚。
            *result = (cli_result_t){ .err = EAGAIN, .text = "Image "+cur_name+" was modified during change" };
        }
        // 事务成功且新父非零时，本次操作将当前层重挂到了指定父层。
        else if (new_parent)
        {
            // 应答时重新查找新父名称，避免持有提交事务前的缓存迭代器。
            auto new_parent_it = cli->st_cli->inode_config.find(new_parent);
            // 缓存中缺少新父名称不改变已经收到的事务成功结果。
            std::string new_parent_name = new_parent_it != cli->st_cli->inode_config.end()
                ? new_parent_it->second.name : "<unknown>";
            // 将成功重挂的结果交给调用方，未显式指定的错误码置零。
            *result = (cli_result_t){
                .text = "Parent of layer "+cur_name+" (inode "+std::to_string(INODE_NO_POOL(cur))+
                    " in pool "+std::to_string(INODE_POOL(cur))+") changed to "+new_parent_name+
                    " (inode "+std::to_string(INODE_NO_POOL(new_parent))+" in pool "+std::to_string(INODE_POOL(new_parent))+")",
            };
        }
        // 条件写入成功且新父为零，当前层已解除父引用。
        else
        {
            // 向展平或删除动作返回脱离父层的成功结果。
            *result = (cli_result_t){
                .text = "Parent of layer "+cur_name+" (inode "+std::to_string(INODE_NO_POOL(cur))+
                    " in pool "+std::to_string(INODE_POOL(cur))+") detached",
            };
        }
        // 所有回调分支先写好结果，再撤销提交前登记的等待项。
        waiting--;
        // 请求事件环重新推进上层动作，由它检查剩余等待项和本次错误码。
        ringloop->wakeup();
    });
}

// 提交通用管理事务，将通信状态和原始响应留给命令状态机判读。
void cli_tool_t::etcd_txn(json11::Json txn)
{
    // 在请求可能触发回调前计入等待数，防止动作提前进入响应处理阶段。
    waiting++;
    // 使用慢请求超时与尝试次数配置，底层处理请求错误后的重试。
    cli->st_cli->etcd_txn_slow(txn, [this](std::string err, json11::Json res)
    {
        // 底层交回最终响应后，本次事务不再占用等待项。
        waiting--;
        // 这里判断的是请求错误，事务比较未通过仍可能收到正常响应。
        if (err != "")
            // 将底层错误统一包装成管理动作可直接转交的 EIO。
            etcd_err = (cli_result_t){ .err = EIO, .text = "Error communicating with etcd: "+err };
        // 本次通信正常时清除前一笔事务可能留下的错误。
        else
            etcd_err = (cli_result_t){ .err = 0 };
        // 覆盖共享响应槽，调用动作还要自行读取 succeeded 和各子请求结果。
        etcd_result = res;
        // 等计数、错误和响应均已更新后，再请求事件环推进命令。
        ringloop->wakeup();
    });
}

// 在当前客户端的镜像配置缓存中按完整名称寻找一个匹配层。
inode_config_t* cli_tool_t::get_inode_cfg(const std::string & name)
{
    // 缓存以 inode 标识为键，逐项检查配置中保存的名称。
    for (auto & ic: cli->st_cli->inode_config)
    {
        // 只接受名称完全相同的条目，不对快照名做拆分或模式匹配。
        if (ic.second.name == name)
        {
            // 返回首个匹配条目的借用指针，跨异步阶段需要重新查找或保存副本。
            return &ic.second;
        }
    }
    // 缓存中没有同名层，由合并、展平或删除动作决定如何报告缺失。
    return NULL;
}

// 读取命令行和 HTTP 请求共用的并发操作参数。
void cli_tool_t::parse_api_opts(json11::Json::object & cfg)
{
    // 按操作数读取队列深度，删除动作据此限制每份对象列表的在途请求。
    iodepth = cfg["iodepth"].uint64_value();
    // 未指定或解析为零时恢复默认深度，避免在途上限为零。
    if (!iodepth)
        // 默认允许每个受该深度约束的队列并发推进 32 个操作。
        iodepth = 32;
    // 单独读取并行度，列举对象和合并数据时会使用该值。
    parallel_osds = cfg["parallel_osds"].uint64_value();
    // 请求未提供有效的非零并行度时使用默认值。
    if (!parallel_osds)
        // 默认并行度为 4，合并动作还会将它与队列深度相乘。
        parallel_osds = 4;
}

// 统一命令行选项的键名，并将跨命令复用的设置写入执行上下文。
void cli_tool_t::parse_config(json11::Json::object & cfg)
{
    // 遍历原地修改的配置表，删除旧键与保留现有键分别推进迭代器。
    for (auto kv_it = cfg.begin(); kv_it != cfg.end();)
    {
        // Translate all options with - to _
        // 仅重写带连字符的键，选项值和位置参数内容保持原样。
        if (kv_it->first.find("-") != std::string::npos)
        {
            // 将全部连字符换成下划线，若规范化后的键已存在则覆盖其值。
            cfg[str_replace(kv_it->first, "-", "_")] = kv_it->second;
            // 先取得下一项再删除旧键，避免继续使用已失效的迭代器。
            cfg.erase(kv_it++);
        }
        // 键名已经符合后续动作的读取方式，直接移到下一项。
        else
            kv_it++;
    }
    if (cfg.find("no_color") != cfg.end())
        color = !cfg["no_color"].bool_value();
    else if (cfg.find("color") != cfg.end())
        color = cfg["color"].bool_value();
    else
        color = isatty(1);
    // 保存结构化结果开关，供动作和命令行结果消费者共同使用。
    json_output = cfg["json"].bool_value();
    log_level = cfg["log_level"].int64_value();
    // 将命令行进度选项的非零值转换为动作使用的布尔开关。
    progress = cfg["progress"].uint64_value() ? true : false;
    // wait_list 非零时，删除动作要等各 PG 的对象列表全部返回。
    list_first = cfg["wait_list"].uint64_value() ? true : false;
    // 键名规范化后再读取并行度，使 parallel-osds 也能被识别。
    parse_api_opts(cfg);
}

// 为一次异步命令保存跨事件轮次使用的消费者、结果和两类回调。
struct cli_result_looper_t
{
    // 内嵌消费者注册到事件环，释放整个对象前必须先注销。
    ring_consumer_t consumer;
    // 各轮推进共用这份结果，完成通知结束后随 looper 释放。
    cli_result_t result;
    // 推进函数返回假表示还需等待，返回真表示结果已经可以交付。
    std::function<bool(cli_result_t &)> loop_cb;
    // 完成函数接收最终结果的只读引用，由命令行或嵌入方决定如何消费。
    std::function<void(const cli_result_t &)> complete_cb;
};

// 在客户端就绪后注册命令消费者，由外部事件环持续驱动到动作结束。
void cli_tool_t::loop_and_wait(std::function<bool(cli_result_t &)> loop_cb, std::function<void(const cli_result_t &)> complete_cb)
{
    // 等待就绪和后续推进都可能跨越本次调用，单独分配状态对象。
    auto *looper = new cli_result_looper_t();
    // 保存推进函数，使动作捕获的状态能在后续事件轮次继续使用。
    looper->loop_cb = loop_cb;
    // 保留调用方提供的最终通知，直到动作明确报告结束。
    looper->complete_cb = complete_cb;
    // 将一次动作推进封装成事件环每轮可调用的消费者函数。
    looper->consumer.loop = [this, looper]()
    {
        // 由动作自身检查等待项和阶段状态，返回值决定是否交付结果。
        bool done = looper->loop_cb(looper->result);
        // 成功和失败都可以结束动作，具体结果由 result 中的错误码区分。
        if (done)
        {
            // 先从事件环移除消费者，避免完成通知后再次推进已结束的动作。
            ringloop->unregister_consumer(&looper->consumer);
            // 释放 looper 持有的推进函数，后续只需交付已经生成的结果。
            looper->loop_cb = NULL;
            // 此处调用方可以复制结果并销毁工具上下文，返回后不再访问该上下文。
            looper->complete_cb(looper->result);
            // 完成通知已经返回，现在可以释放内嵌消费者、结果和回调。
            delete looper;
            // 结束本轮，不能再经过下方依赖工具上下文的提交路径。
            return;
        }
        // 动作尚未完成，送出本轮准备的请求并保留消费者等待后续事件。
        ringloop->submit();
    };
    // 客户端已就绪时立即调用，否则排队等待通知，初始化中止也满足其就绪判据。
    cli->on_ready([this, looper]()
    {
        // 收到客户端通知后才将命令加入事件环的消费者列表。
        ringloop->register_consumer(&looper->consumer);
        // 设置事件环再次遍历的标志，让新注册的动作获得推进机会。
        ringloop->wakeup();
    });
}

// 从 etcd 范围查询结果中提取单段编号，逐项交给 OSD 或池配置消费者。
void cli_tool_t::iterate_kvs_1(json11::Json kvs, const std::string & prefix, std::function<void(uint64_t, json11::Json)> cb)
{
    // 只有池统计前缀使用池编号上限，其余单段编号按 OSD 编号处理。
    bool is_pool = prefix == "/pool/stats/";
    // 按响应顺序遍历各键，单个编号不合法时仍继续检查后续条目。
    for (auto & kv_item: kvs.array_items())
    {
        // 解码 etcd 返回的键和值，分配 OSD 时只需要其中的键。
        auto kv = cli->st_cli->parse_etcd_kv(kv_item);
        // 每个键重新读取编号，零值不能作为有效的池号或 OSD 号。
        uint64_t num = 0;
        // 额外接收一个字符，用转换项数检测编号后是否还有多余内容。
        char null_byte = 0;
        // OSD or pool number
        // 按集群前缀与查询前缀的总长度截取后缀，依赖调用方给出对应范围的键。
        int scanned = sscanf(kv.key.substr(cli->st_cli->etcd_prefix.size() + prefix.size()).c_str(), "%ju%c", &num, &null_byte);
        // 仅接受恰好读出一个非零编号的键，池号还必须小于 POOL_ID_MAX。
        if (scanned != 1 || !num || is_pool && num >= POOL_ID_MAX)
        {
            fprintf(stderr, "Invalid key in etcd: %s\n", kv.key.c_str());
            // 跳过无效编号，避免它进入已占用 OSD 集合或池统计索引。
            continue;
        }
        // 将校验后的编号和解码值交给调用方，本函数不保存跨项状态。
        cb(num, kv.value);
    }
}

// 拆分以池号和池内编号组成的键，按查询类别校验并交付各条记录。
void cli_tool_t::iterate_kvs_2(json11::Json kvs, const std::string & prefix, std::function<void(pool_id_t pool_id, uint64_t num, json11::Json)> cb)
{
    // 镜像配置和镜像统计使用池内 inode 编号，其他前缀按 PG 编号校验。
    bool is_inode = prefix == "/config/inode/" || prefix == "/inode/stats/";
    // 逐项解析范围查询返回的双段键，各条记录独立决定是否进入回调。
    for (auto & kv_item: kvs.array_items())
    {
        // 先还原实际键名和 JSON 值，再从键后缀提取两个编号。
        auto kv = cli->st_cli->parse_etcd_kv(kv_item);
        // 第一段是所属池号，解析后必须非零。
        pool_id_t pool_id = 0;
        // 第二段保存池内 inode 或 PG 编号，后续按前缀选取范围限制。
        uint64_t num = 0;
        // 额外字符转换用于识别第二个编号之后的多余后缀。
        char null_byte = 0;
        // pool+pg or pool+inode
        // 跳过集群和查询前缀后，按斜杠分隔的两个十进制编号读取。
        int scanned = sscanf(kv.key.substr(cli->st_cli->etcd_prefix.size() + prefix.size()).c_str(),
            "%u/%ju%c", &pool_id, &num, &null_byte);
        // 要求恰好两项且池号非零，池内 inode 不得携带池号位，PG 编号须小于 UINT32_MAX。
        if (scanned != 2 || !pool_id || is_inode && INODE_POOL(num) || !is_inode && num >= UINT32_MAX)
        {
            fprintf(stderr, "Invalid key in etcd: %s\n", kv.key.c_str());
            // 不向消费者交付格式或取值不合要求的记录，继续解析下一项。
            continue;
        }
        // 分开传递池号和第二段编号，此处没有额外排除第二段为零的记录。
        cb(pool_id, num, kv.value);
    }
}
