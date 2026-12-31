// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "cli.h"
#include "cluster_client.h"
#include "str_util.h"
#include "json_util.h"

// Rename, resize image (and purge extra data on shrink) or change its readonly status
// 一次镜像修改跨越可选的数据清理、配置事务和逐个快照改名三个阶段。
struct image_changer_t
{
    // 借用命令上下文执行权限检查、子动作和 etcd 请求。
    cli_tool_t *parent;

    // 原名称用于查找待修改的 inode，也用于识别同名前缀的快照。
    std::string image_name;
    // 非空目标名会触发配置改名和名称索引切换。
    std::string new_name;
    // 目标逻辑容量以字节计，默认零值通常表示不调整容量。
    uint64_t new_size = 0;
    // force_size 允许零值和非对齐容量，inc_size 只接受超过当前容量的目标。
    bool force_size = false, inc_size = false;
    // 前两项分别请求只读和可写，force 用于确认子层风险及密钥变更。
    bool set_readonly = false, set_readwrite = false, force = false;
    // 分开记录是否修改删除标记及其目标值，使显式解除删除标记成为可能。
    bool set_deleted = false, new_deleted = false;
    // 字符串形式的密钥参数即代表变更请求，包含显式清空的情况。
    bool set_key = false;
    // 新密钥文本只写入配置，本流程不负责重新加密已有数据。
    std::string enc_key;
    // 保留 JSON 类型以区分权限字段未提供和明确传入空字符串。
    json11::Json new_owner, new_owner_group, new_reader_group;
    // 尾部清理时允许存在未活动的 OSD，其他删除错误仍会阻止修改。
    bool down_ok = false;
    // 改名时是否把原名称加 @ 前缀匹配到的快照也逐个改名。
    bool with_snapshots = false;
    // interval between fsyncs
    // 向清理子命令传递的同步间隔参数，当前 start_rm_data 未读取该字段。
    int fsync_interval = 128;

    // 目标的完整 inode 编号包含池号，零表示尚未找到原名称。
    uint64_t inode_num = 0;
    // 缓存配置的独立副本保留原修订号，提交前的属性修改只作用于此副本。
    inode_config_t cfg;
    // 分别积累事务比较条件和全部条件通过后执行的写入操作。
    json11::Json::array checks, success;
    // 本地扫描发现直接子层后，用此标志限制缩容和恢复可写。
    bool has_children = false;
    // 主镜像改名前收集的快照旧名称，主事务完成后依次消费。
    std::vector<std::string> snaps;
    // 当前快照在列表中的下标，异步等待期间保持不变。
    size_t snap_i = 0;

    // 状态1等待清理，2等待配置事务，3等待快照改名，100表示整笔操作结束。
    int state = 0;
    // 保存当前清理或快照改名子动作，返回 false 时下一轮继续调用它。
    std::function<bool(cli_result_t &)> cb;
    // 既接收子动作的完成结果，也承载最终交给上游的错误和镜像属性。
    cli_result_t result;

    // 判断整个修改请求是否结束，主事务成功后还可能有快照改名待办。
    bool is_done()
    {
        // 仅终态允许外层复制结果并释放修改对象。
        return state == 100;
    }

    // 按校验、可选尾部清理、条件写入和快照改名的顺序推进请求。
    void loop()
    {
        // 已启动尾部清理时继续轮询原子动作，避免重新发起删除。
        if (state == 1)
            goto resume_1;
        // 已提交配置事务时直接读取响应，不再追加比较条件或写入项。
        else if (state == 2)
            goto resume_2;
        // 主镜像已提交时回到当前快照的等待点，不能重复修改主镜像。
        else if (state == 3)
            goto resume_3;
        // 缺少原名称就无法定位修改对象，直接返回参数错误。
        if (image_name == "")
        {
            result = (cli_result_t){ .err = EINVAL, .text = "Image name is missing" };
            state = 100;
            return;
        }
        // 非零目标容量默认必须按4096字节对齐，强制容量模式允许例外。
        if (new_size != 0 && (new_size % 4096) && !force_size)
        {
            result = (cli_result_t){ .err = EINVAL, .text = "Image size should be a multiple of 4096" };
            state = 100;
            return;
        }
        // 按完整 inode 编号遍历本地配置，查找原名称并顺带检查途中的重名项。
        for (auto & ic: parent->cli->st_cli->inode_config)
        {
            // 一旦命中原名称就停止扫描，排在后面的目标名冲突由事务检查。
            if (ic.second.name == image_name)
            {
                // 记录不随改名变化的完整编号，供子层判断和配置键构造使用。
                inode_num = ic.first;
                // 复制原配置及其版本，避免事务尚未成功就修改共享缓存。
                cfg = ic.second;
                break;
            }
            // 若先遇到已占用的目标名称，立即返回 EEXIST。
            if (new_name != "" && ic.second.name == new_name)
            {
                result = (cli_result_t){ .err = EEXIST, .text = "Image "+new_name+" already exists" };
                state = 100;
                return;
            }
        }
        // 遍历结束仍无原编号时返回 ENOENT，不创建缺失的镜像。
        if (!inode_num)
        {
            result = (cli_result_t){ .err = ENOENT, .text = "Image "+image_name+" does not exist" };
            state = 100;
            return;
        }
        // 所有属性变更都要求写权限，仅属于只读组的用户不能通过。
        if (!parent->check_image_perm(cfg, true))
        {
            result = (cli_result_t){ .err = EACCES, .text = "Image permission denied" };
            state = 100;
            return;
        }
        // 再遍历一次查找直接依赖此层的子层，子层名称无需与父层相似。
        for (auto & ic: parent->cli->st_cli->inode_config)
        {
            // 使用完整父编号比较，避免把其他池中的同号 inode 当成父层。
            if (ic.second.parent_id == inode_num)
            {
                // 只需要知道是否存在子层，命中一个就足以触发后续保护。
                has_children = true;
                break;
            }
        }
        // 逐项确认读写状态、删除标记、容量、名称和权限都无需变化。
        // 仅扩容时忽略不增大的目标，显式设置密钥则始终进入后续校验。
        if ((!set_readwrite || !cfg.readonly) &&
            (!set_readonly || cfg.readonly) &&
            (!set_deleted || cfg.deleted == new_deleted) &&
            (!new_size && !force_size || cfg.size == new_size || cfg.size >= new_size && inc_size) &&
            (new_name == "" || new_name == image_name) &&
            (!new_owner.is_string() || new_owner.string_value() == cfg.owner) &&
            (!new_owner_group.is_string() || new_owner_group.string_value() == cfg.owner_group) &&
            (!new_reader_group.is_string() || new_reader_group.string_value() == cfg.reader_group) &&
            !set_key)
        {
            // 无变化请求直接返回当前属性，不清理数据也不写入 etcd。
            result = (cli_result_t){ .err = 0, .text = "No change", .data = parent->format_image(cfg) };
            state = 100;
            return;
        }
        // 只有实际更换基础名并要求携带快照时，才准备批量改名列表。
        if (with_snapshots && new_name != "" && new_name != image_name)
        {
            // 在修改主镜像前遍历所有名称，同时排查目标前缀和收集源快照。
            for (auto & ic: parent->cli->st_cli->inode_config)
            {
                // 目标名下已有任何快照就拒绝整次改名，即使后缀与源快照不同。
                if (ic.second.name.rfind(new_name+"@", 0) == 0)
                {
                    result = (cli_result_t){ .err = EEXIST, .text = "Image "+ic.second.name+" already exists" };
                    state = 100;
                    return;
                }
                // 以原名称加 @ 为前缀筛选快照，这里按名字归类而非追踪父链。
                if (ic.second.name.rfind(image_name+"@", 0) == 0)
                    // 保存完整旧名，稍后截取包含 @ 的后缀拼到新名称上。
                    snaps.push_back(ic.second.name);
            }
        }
        // 非零目标或 force_size 才触发容量处理，inc_size 会跳过相等和缩小的目标。
        if ((new_size != 0 || force_size) && (cfg.size < new_size || !inc_size))
        {
            // 等容量且另有属性要改时也可能进入清理分支，只有真正扩容才直接略过。
            if (cfg.size >= new_size)
            {
                // Check confirmation when trimming an image with children
                // 子层可能仍依赖父层尾部的数据，未强制确认时拒绝清理。
                if (has_children && !force)
                {
                    result = (cli_result_t){ .err = EINVAL, .text = "Image "+image_name+" has children. Refusing to shrink it without --force" };
                    state = 100;
                    return;
                }
                // Shrink the image first
                // 在更新逻辑容量之前启动尾部对象删除，后续元数据失败不会撤销已完成的删除。
                cb = parent->start_rm_data(json11::Json::object {
                    // 清理入口分别接收池内编号和池号，再组装完整 inode。
                    { "inode", INODE_NO_POOL(inode_num) },
                    { "pool", (uint64_t)INODE_POOL(inode_num) },
                    { "fsync_interval", fsync_interval },
                    // 将目标字节数向上取整到4096字节，清理起始偏移不小于该值的对象。
                    { "min_offset", ((new_size+4095)/4096)*4096 },
                    // 把未活动 OSD 的容忍策略交给清理动作判断。
                    { "down_ok", down_ok },
                });
resume_1:
                // 每轮推进同一清理动作，返回完成后才能读取删除结果。
                while (!cb(result))
                {
                    // 删除或同步仍在进行，保存恢复点并让出事件循环。
                    state = 1;
                    return;
                }
                // 清理动作已经结束，移除持有其内部对象指针的回调。
                cb = NULL;
                // 部分对象可能已被删除，出错时原样返回子结果并跳过配置写入。
                if (result.err)
                {
                    state = 100;
                    return;
                }
            }
            // 扩容或清理成功后才更新副本中的精确字节数，不采用向上取整后的清理边界。
            cfg.size = new_size;
        }
        // 请求只读时先在待提交配置中禁止普通写入。
        if (set_readonly)
        {
            cfg.readonly = true;
        }
        // 可写请求后执行，两个标记同时给出时以此分支设置的值为准。
        if (set_readwrite)
        {
            // 目前只清除副本的只读位，子层风险检查通过后才有机会提交。
            cfg.readonly = false;
            // Check confirmation when making an image with children read-write
            // 已有子层时恢复父层可写可能改变子层读到的数据，默认拒绝。
            if (has_children && !force)
            {
                result = (cli_result_t){ .err = EINVAL, .text = "Image "+image_name+" has children. Refusing to make it read-write without --force" };
                state = 100;
                return;
            }
        }
        // 只有明确提供 deleted 才更新标记，传入假值可解除删除状态。
        if (set_deleted)
        {
            cfg.deleted = new_deleted;
        }
        // 先修改配置副本中的名称，稍后还要在同一事务切换名称索引。
        if (new_name != "")
        {
            cfg.name = new_name;
        }
        // 只有字符串才覆盖属主，空字符串会清除原属主。
        if (new_owner.is_string())
        {
            cfg.owner = new_owner.string_value();
        }
        // 所属组可单独修改或清空，未传时保留原有读写组。
        if (new_owner_group.is_string())
        {
            cfg.owner_group = new_owner_group.string_value();
        }
        // 只读组独立更新，不改变属主和所属组。
        if (new_reader_group.is_string())
        {
            cfg.reader_group = new_reader_group.string_value();
        }
        // 仅在显式传入密钥字符串时检查变更条件，未传则沿用旧值。
        if (set_key)
        {
            // 修改或清空密钥都需要 force，即使传入值与旧密钥相同。
            if (!force)
            {
                result = (cli_result_t){ .err = EINVAL, .text = "Changing image encryption key is only allowed with --force" };
                state = 100;
                return;
            }
            // 允许清空和 Vault 引用，其余值须为128个十六进制字符，此处不生成随机密钥。
            if (enc_key != "" &&
                enc_key.substr(0, strlen(VAULT_KEY_PREFIX)) != VAULT_KEY_PREFIX &&
                (!ishexstr(enc_key) || enc_key.size() != 128))
            {
                result = (cli_result_t){ .err = EINVAL, .text = "Encryption key is not a 512-bit hex string and not \"\"" };
                state = 100;
                return;
            }
            // 只替换配置中的密钥字段，后续事务不包含已有数据的重写操作。
            cfg.enc_key = enc_key;
        }
        {
            // 用原 inode 的池号和池内编号定位配置键，改名不改变这个键。
            std::string cur_cfg_key = base64_encode(parent->cli->st_cli->etcd_prefix+
                "/config/inode/"+std::to_string(INODE_POOL(inode_num))+
                "/"+std::to_string(INODE_NO_POOL(inode_num)));
            // 要求配置修订号小于缓存版本加1，拒绝更新版本，但未另行要求键存在。
            checks.push_back(json11::Json::object {
                { "target", "MOD" },
                { "key", cur_cfg_key },
                { "result", "LESS" },
                { "mod_revision", cfg.mod_revision+1 },
            });
            // 比较通过后把包含所有待改属性的配置副本写回原键。
            success.push_back(json11::Json::object {
                { "request_put", json11::Json::object {
                    { "key", cur_cfg_key },
                    // 将完整配置序列化为 JSON 并按 etcd 接口要求编码。
                    { "value", base64_encode(json11::Json(
                        parent->cli->st_cli->serialize_inode_cfg(&cfg)
                    ).dump()) },
                } }
            });
        }
        // 只要目标名称非空就追加索引操作，即使本次还同时修改其他属性。
        if (new_name != "")
        {
            // 旧索引使用请求开始时的名称，不能使用已经改名的配置副本。
            std::string old_idx_key = base64_encode(
                parent->cli->st_cli->etcd_prefix+"/index/image/"+image_name
            );
            // 新索引按目标名称构造，稍后用版本零检查该名称是否空闲。
            std::string new_idx_key = base64_encode(
                parent->cli->st_cli->etcd_prefix+"/index/image/"+new_name
            );
            // 旧索引不能比读取的配置版本更新，避免删除后来才建立的映射。
            checks.push_back(json11::Json::object {
                { "target", "MOD" },
                { "key", old_idx_key },
                { "result", "LESS" },
                { "mod_revision", cfg.mod_revision+1 },
            });
            // 新索引必须尚不存在，补足本地查重提前结束及并发创建留下的空隙。
            checks.push_back(json11::Json::object {
                { "target", "VERSION" },
                { "version", 0 },
                { "key", new_idx_key },
            });
            // 比较全部通过时移除旧名称映射，与配置更新和新映射一同提交。
            success.push_back(json11::Json::object {
                { "request_delete_range", json11::Json::object {
                    { "key", old_idx_key },
                } }
            });
            // 将目标名称映射到原池和原编号，改名无需搬迁镜像对象。
            success.push_back(json11::Json::object {
                { "request_put", json11::Json::object {
                    { "key", new_idx_key },
                    { "value", base64_encode(json11::Json(json11::Json::object{
                        { "id", INODE_NO_POOL(inode_num) },
                        { "pool_id", (uint64_t)INODE_POOL(inode_num) },
                    }).dump()) },
                } }
            });
        }
        // 一次提交本镜像的全部比较和写入，前面的数据清理及后续快照改名不在其中。
        parent->etcd_txn(json11::Json::object {
            { "compare", checks },
            { "success", success },
        });
        // 标记条件事务已发出，重入时只能等待和消费响应。
        state = 2;
resume_2:
        // 回调尚未写入本次结果时交还控制权，不提前发布配置副本。
        if (parent->waiting > 0)
            return;
        // 通信失败时沿用命令上下文中的错误，跳过本地缓存更新和快照改名。
        if (parent->etcd_err.err)
        {
            result = parent->etcd_err;
            state = 100;
            return;
        }
        // 任一比较不通过都交回 EAGAIN，由调用方决定是否基于新配置重试。
        if (!parent->etcd_result["succeeded"].bool_value())
        {
            result = (cli_result_t){ .err = EAGAIN, .text = "Image "+image_name+" was modified by someone else, please repeat your request" };
            state = 100;
            return;
        }
        // Save into inode_config for library users to be able to take it from there immediately
        // 以事务响应头中的修订号替换副本的旧版本，供下一次修改比较。
        cfg.mod_revision = parent->etcd_result["header"]["revision"].uint64_value();
        // 改名成功后先移除旧名称缓存，避免旧名继续解析到这个编号。
        if (new_name != "")
        {
            parent->cli->st_cli->inode_by_name.erase(image_name);
        }
        // 发布已提交的配置和新名称映射，并通知本地同名观察者。
        parent->cli->st_cli->insert_inode_config(cfg);
        // 主镜像已提交，按保存的下标串行改快照名，每个快照独立提交。
        for (; snap_i < snaps.size(); snap_i++)
        {
            // 子动作只传原快照名和目标名，不继承主镜像的容量或权限变更。
            cb = parent->start_modify(json11::Json::object {
                { "image", snaps[snap_i] },
                // 保留从 @ 开始的全部后缀，仅替换基础镜像名。
                { "rename", new_name+snaps[snap_i].substr(image_name.size()) },
            });
resume_3:
            // 当前快照动作完成前不增加下标，也不启动下一个快照事务。
            while (!cb(result))
            {
                // 保存快照等待点，下次从当前子动作继续而非再次修改主镜像。
                state = 3;
                return;
            }
            // 子动作已交付结果，清除回调后再判断是否继续处理下一项。
            cb = NULL;
            // 首个失败快照会中止后续改名，已经提交的主镜像和前序快照保持新名。
            if (result.err)
            {
                // 保留子动作错误码，在错误文本中说明已完成的主改名和失败的快照。
                result.text = "Image "+image_name+" is renamed to "+new_name+", but its snapshot "+snaps[snap_i]+" is not: "+result.text;
                state = 100;
                return;
            }
        }
        // 全部附带操作成功后，用主镜像结果覆盖最后一个子动作的结果。
        result = (cli_result_t){
            .err = 0,
            .text = "Image "+image_name+" modified",
            .data = parent->format_image(cfg)
        };
        // 主镜像和选中的快照均已处理完毕，允许外层交付最终结果。
        state = 100;
    }
};

// 把镜像修改参数保存为可重入动作，供命令、NFS 和快照子操作共用。
std::function<bool(cli_result_t &)> cli_tool_t::start_modify(json11::Json cfg)
{
    // 为单个修改请求分配独立状态，跨越清理和多个事务的等待期。
    auto changer = new image_changer_t();
    // 借用发起者的客户端和事务上下文，子动作也通过它启动。
    changer->parent = this;
    // 原名称用于定位当前配置，目标名称为空时不切换索引。
    changer->image_name = cfg["image"].string_value();
    changer->new_name = cfg["rename"].string_value();
    // 未提供 resize 时保留默认零值，后续还会结合 force_size 判断是否调整。
    if (!cfg["resize"].is_null())
    {
        bool ok = false;
        // 将容量参数解析为字节，单独记录语法是否有效以允许合法零值。
        changer->new_size = parse_size(cfg["resize"].as_string(), &ok);
        // 容量语法错误时不启动修改流程，首次轮询直接交付 EINVAL。
        if (!ok)
        {
            // 释放尚未进入事件循环的对象，错误动作只需保留原始容量文本。
            delete changer;
            return [size = cfg["resize"].as_string()](cli_result_t & result)
            {
                result = (cli_result_t){ .err = EINVAL, .text = "Invalid syntax for size: "+size };
                return true;
            };
        }
    }
    // 允许任意字节容量，包括 NFS 设置文件大小时传入的零值。
    changer->force_size = cfg["force_size"].bool_value();
    // NFS 写入扩容使用此标志，避免较小的旧请求反过来截短镜像。
    changer->inc_size = cfg["inc_size"].bool_value();
    // 子层保护和密钥变更使用独立的强制确认，不随 force_size 自动放宽。
    changer->force = cfg["force"].bool_value();
    // 分别保存只读和可写请求，实际执行时先处理只读再处理可写。
    changer->set_readonly = cfg["readonly"].bool_value();
    changer->set_readwrite = cfg["readwrite"].bool_value();
    // 先记录删除标记是否提供，避免把缺省参数解释成解除删除。
    changer->set_deleted = !cfg["deleted"].is_null();
    // 将调用方提供的真假表示转换成配置中的布尔标记。
    changer->new_deleted = json_is_true(cfg["deleted"]);
    // 保存供尾部清理调用传递的同步间隔选项。
    changer->fsync_interval = cfg["fsync_interval"].uint64_value();
    // 同时保留密钥文本与字符串类型判断，明确传空才会请求清空密钥。
    changer->enc_key = cfg["enc_key"].string_value();
    changer->set_key = cfg["enc_key"].is_string();
    // 间隔缺省或为零时恢复传给清理子命令的默认值128。
    if (!changer->fsync_interval)
        changer->fsync_interval = 128;
    // 允许清理子动作按调用方选择容忍未活动的 OSD。
    changer->down_ok = cfg["down_ok"].bool_value();
    // 只有显式要求携带快照时，主镜像改名才会派生快照子动作。
    changer->with_snapshots = cfg["with_snapshots"].bool_value();
    // 保留三个权限参数的原始 JSON 值，后续只应用字符串形式的更新。
    changer->new_owner = cfg["owner"];
    changer->new_owner_group = cfg["owner_group"];
    changer->new_reader_group = cfg["reader_group"];
    // FIXME Check that the image doesn't have children when shrinking
    // 返回持有修改对象的动作，由事件循环或外层改名流程反复调用。
    return [changer](cli_result_t & result)
    {
        // 从当前状态推进到下一个异步等待点或整笔修改的终态。
        changer->loop();
        // 主事务返回后若仍有快照待处理，此处继续保留修改对象。
        if (changer->is_done())
        {
            // 在释放状态对象前复制最终结果，包括子动作留下的部分失败信息。
            result = changer->result;
            delete changer;
            // 完成信号要求调用方停止轮询，捕获的对象已经释放。
            return true;
        }
        // 尚未完成时保留恢复位置和当前子动作，等待下一轮调度。
        return false;
    };
}
