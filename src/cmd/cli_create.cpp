// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include <openssl/rand.h>

#include <ctype.h>
#include "cli.h"
#include "http_client.h"
#include "cluster_client.h"
#include "str_util.h"

// Create an image, snapshot or clone
//
// Snapshot creation performs a etcd transaction which:
// - Checks that the image exists
// - Checks that the snapshot doesn't exist
// - Renames the inode to a new name with snapshot (say, testimg -> testimg@0)
// - Sets the readonly flag for the old inode
// - Creates a new inode with the same name pointing to the old inode as parent
// - Adjusts /index/image/*
//
// The same algorithm can be easily implemented in any other language or even via etcdctl,
// however we have it here for completeness
// 一次创建请求跨多轮事件循环保留选池、取号和条件写入所需的状态。
struct image_creator_t
{
    // 借用命令上下文访问集群配置、当前用户和最近一次事务结果。
    cli_tool_t *parent;

    // 新可写层所在的池，零表示还要从池名、唯一池或源层推定。
    pool_id_t new_pool_id = 0;
    // 输入时用于按名选池，快照成功后改为实际目标池的名称。
    std::string new_pool_name;
    // 基础镜像名用于建立索引，快照后缀和克隆父层名分别选择两种派生方式。
    std::string image_name, new_snap, new_parent;
    // 只把调用方提供的对象型元数据写入新可写层。
    json11::Json new_meta;
    // 新层的逻辑容量以字节计，克隆时零值会先尝试继承父层容量。
    uint64_t size = 0;
    // 允许使用应用专用池或从已标记删除的层派生，仍须通过权限检查。
    bool force = false;
    // 允许零容量和未按4096字节对齐的显式容量。
    bool force_size = false;
    // 保存新层使用的十六进制密钥、Vault 引用或显式空值。
    std::string enc_key;
    // 区分未传密钥和明确传空，只有前者能在创建快照时继承旧层密钥。
    bool set_key = false;
    // 非空的属主、所属组和只读组分别覆盖新层对应的权限字段。
    std::string new_owner, new_owner_group, new_reader_group;

    // 快照保留在旧层所在的池，新可写层可以另选目标池。
    pool_id_t old_pool_id = 0;
    // 克隆父层的完整 inode 编号包含池号，零表示尚未匹配父层。
    inode_t new_parent_id = 0;
    // 新旧编号都只含池内部分，构造完整 inode 时分别配上对应池号。
    inode_t new_id = 0, old_id = 0;
    // 分别记录目标池最大编号键和源镜像名称索引的修改修订号。
    uint64_t max_id_mod_rev = 0, idx_mod_rev = 0;
    // 克隆提交时用此修订号确认父配置仍是检查权限时看到的版本。
    uint64_t new_parent_mod_rev = 0;
    // 暂存快照前的源配置，旧层改名时保留其原有父链和属性。
    inode_config_t cur_cfg;
    // 每轮尝试重建新可写层配置，事务成功后再放入客户端缓存。
    inode_config_t new_cfg;

    // 零从参数校验开始，中间值标识不同请求的等待点，100表示已有最终结果。
    int state = 0;
    // 跨异步阶段保留错误或成功数据，完成时由外层动作复制给调用方。
    cli_result_t result;

    // 让调度动作区分暂时让出事件循环和整笔创建已经结束。
    bool is_done()
    {
        // 成功和不可继续的错误都会进入同一终态。
        return state == 100;
    }

    // 首次调用解析基础名和目标池，后续调用回到已选定的创建流程。
    void loop()
    {
        // 使用状态客户端当前的池配置校验编号并解析名称。
        auto & pools = parent->cli->st_cli->pool_config;
        // 已进入子流程时保留此前选定的池和异步等待位置。
        if (state >= 1)
            goto resume_1;
        // 空名称无法建立镜像索引，直接以参数错误结束。
        if (image_name == "")
        {
            // FIXME: EINVAL -> specific codes for every error
            result = (cli_result_t){ .err = EINVAL, .text = "Image name is missing" };
            state = 100;
            return;
        }
        // 基础名不能含快照分隔符，快照后缀由独立参数提供。
        if (image_name.find('@') != std::string::npos)
        {
            result = (cli_result_t){ .err = EINVAL, .text = "Image name can't contain @ character" };
            state = 100;
            return;
        }
        // 非零池编号优先于池名，指定了不存在的编号也不回退到其他池。
        if (new_pool_id)
        {
            // 先确认池配置存在，后面才能读取应用占用信息。
            auto pool_it = pools.find(new_pool_id);
            // 当前配置找不到该池时返回 ENOENT，尚未分配 inode。
            if (pool_it == pools.end())
            {
                result = (cli_result_t){ .err = ENOENT, .text = "Pool "+std::to_string(new_pool_id)+" does not exist" };
                state = 100;
                return;
            }
        }
        // 只有未得到池编号时才尝试按名称解析。
        else if (new_pool_name != "")
        {
            // 遍历按编号组织的池表，找到首个同名池后停止。
            for (auto & ic: pools)
            {
                // 仅接受完整名称匹配，避免把相似池名当成目标。
                if (ic.second.name == new_pool_name)
                {
                    // 后续配置键和最大编号键都用池表中的编号构造。
                    new_pool_id = ic.first;
                    break;
                }
            }
            // 显式池名未命中时报告缺失，不能悄悄继承父层所在池。
            if (!new_pool_id)
            {
                result = (cli_result_t){ .err = ENOENT, .text = "Pool "+new_pool_name+" does not exist" };
                state = 100;
                return;
            }
        }
        // 未指定池且集群只有一个池时可以直接选定，多池时留待派生流程判断。
        else if (pools.size() == 1)
        {
            new_pool_id = pools.begin()->first;
        }
        // 这里只检查此时已经选定的池，应用专用池需要显式强制确认。
        if (new_pool_id && !pools.at(new_pool_id).used_for_app.empty() && !force)
        {
            result = (cli_result_t){
                .err = EINVAL,
                .text = "Pool "+pools.at(new_pool_id).name+
                    " is used for application "+pools.at(new_pool_id).used_for_app+
                    ". Use --force if you really know what you are doing",
            };
            state = 100;
            return;
        }
        // 标记公共校验已完成，让子流程自行记录下一次恢复位置。
        state = 1;
    resume_1:
        // 没有快照后缀时，独立镜像和指定父层的克隆共用创建路径。
        if (new_snap == "")
            // 为基础名申请新 inode，必要时把它接到已有父层。
            create_image();
        else
            // 将原 inode 留作只读快照，再为基础名建立新的可写层。
            create_snapshot();
    }

    // 检查当前用户能否在目标池创建镜像，拒绝时同时写好终态结果。
    bool check_pool_permission()
    {
        // !user == not http mode
        // 没有用户上下文的调用和管理员调用跳过创建组限制。
        if (!parent->user || parent->is_admin)
        {
            return true;
        }
        // 按最终选定的池号查询创建组，包括从父层继承的池。
        auto pool_it = parent->cli->st_cli->pool_config.find(new_pool_id);
        // 普通用户遇到池缺失、未配置创建组或不属于该组时一律拒绝。
        if (pool_it == parent->cli->st_cli->pool_config.end() ||
            (pool_it->second.creator_group == "" || parent->user->groups.find(pool_it->second.creator_group) == parent->user->groups.end()))
        {
            // 以 EACCES 结束整笔请求，调用者无需再提交取号事务。
            result = (cli_result_t){ .err = EACCES, .text = "Pool image create permission denied" };
            state = 100;
            return false;
        }
        // 创建组匹配后仍要由具体流程检查源镜像的访问权限。
        return true;
    }

    // 创建独立镜像或克隆，遇到可恢复的编号竞争时重新取号。
    void create_image()
    {
        // 状态2继续接收池内最大编号，避免重复扫描父层。
        if (state == 2)
            goto resume_2;
        // 状态3只消费上次条件写入的响应，不能再次提交同一轮写入。
        else if (state == 3)
            goto resume_3;
        // 一次遍历同时检查目标重名和定位父层，找到父层后仍须继续查重。
        for (auto & ic: parent->cli->st_cli->inode_config)
        {
            // 本地已有同名配置就返回 EEXIST，后续事务还会检查并发占名。
            if (ic.second.name == image_name)
            {
                result = (cli_result_t){ .err = EEXIST, .text = "Image "+image_name+" already exists" };
                state = 100;
                return;
            }
            // 命中父层名称后保存建链所需的身份、版本和缺省属性。
            if (ic.second.name == new_parent)
            {
                // 保留带池号的完整父编号，支持子层与父层分属不同池。
                new_parent_id = ic.second.num;
                // 取号期间父配置可能变化，提交时须重新比较这个修订号。
                new_parent_mod_rev = ic.second.mod_revision;
                // 未选定目标池时沿用父层所在池，显式选池则保留原值。
                if (!new_pool_id)
                {
                    new_pool_id = INODE_POOL(ic.second.num);
                }
                // 这里按容量值判断，即使允许零容量也会先继承父层大小。
                if (!size)
                {
                    size = ic.second.size;
                }
                // 已标记删除的父层默认不再接受新子层，强制请求可继续。
                if (ic.second.deleted && !force)
                {
                    result = (cli_result_t){ .err = ENOENT, .text = "Layer "+ic.second.name+
                        " is deleted and doesn't accept new children" };
                    state = 100;
                    return;
                }
            }
        }
        // 指定了父名却找不到对应编号时，不能退化为独立镜像。
        if (new_parent != "" && !new_parent_id)
        {
            result = (cli_result_t){ .err = ENOENT, .text = "Parent image "+new_parent+" not found" };
            state = 100;
            return;
        }
        // 经过显式选池、唯一池和父层继承仍无结果时缺少取号范围。
        if (!new_pool_id)
        {
            result = (cli_result_t){ .err = EINVAL, .text = "Pool name or ID is missing" };
            state = 100;
            return;
        }
        // 在实际写入新层的池上检查创建权限，失败结果由检查函数设置。
        if (!check_pool_permission())
        {
            return;
        }
        // 克隆还需要读取父层数据，只有池创建权限并不足够。
        if (new_parent_id)
        {
            // 用保存的完整编号重新定位父配置，取得属主和组信息。
            auto parent_it = parent->cli->st_cli->inode_config.find(new_parent_id);
            // 区分真实配置和缺失记录，避免解引用表尾迭代器。
            bool parent_exists = parent_it != parent->cli->st_cli->inode_config.end();
            // 缺少配置时只给备用对象填入父编号，不凭空补授属主或组权限。
            inode_config_t empty_cfg;
            empty_cfg.num = new_parent_id;
            // false 请求读权限，因此父层的只读组成员也可通过此检查。
            if (!parent->check_image_perm(parent_exists ? parent_it->second : empty_cfg, false))
            {
                result = (cli_result_t){ .err = EACCES, .text = "Parent image permission denied" };
                state = 100;
                return;
            }
        }
        // 继承后容量仍为零时，只有明确允许零容量的请求才能继续。
        if (!size && !force_size)
        {
            result = (cli_result_t){ .err = EINVAL, .text = "Image size is missing" };
            state = 100;
            return;
        }
        // 每轮先读取最大编号再尝试占用，未被判定为终止错误的比较失败会重来。
        do
        {
            // 先发只读事务，取得候选编号的依据及其修改修订号。
            parent->etcd_txn(json11::Json::object {
                { "success", json11::Json::array { get_next_id() } }
            });
            // 保存取号等待点，让重入直接检查这次读取是否结束。
            state = 2;
resume_2:
            // 回调尚未收齐时交还控制权，不能读取上一笔事务留下的响应。
            if (parent->waiting > 0)
                return;
            // 取号通信失败时透传错误，不能把缺少响应当成空池。
            if (parent->etcd_err.err)
            {
                result = parent->etcd_err;
                state = 100;
                return;
            }
            // 综合最大编号键与本地已有 inode，选出本轮池内编号。
            extract_next_id(parent->etcd_result["responses"][0]);
            // 将新配置、名称索引和最大编号作为一次条件事务提交。
            attempt_create();
            // 切换到写入等待点，此时尚不能向调用方报告创建成功。
            state = 3;
resume_3:
            // 等待条件事务回调填好成功标志或失败分支的查询结果。
            if (parent->waiting > 0)
                return;
            // 通信错误直接交回上游，此处不按普通比较冲突重新取号。
            if (parent->etcd_err.err)
            {
                result = parent->etcd_err;
                state = 100;
                return;
            }
            // 比较失败时按失败分支的读取顺序区分占名、父层变化和编号竞争。
            if (!parent->etcd_result["succeeded"].bool_value())
            {
                // 第一项读到目标名称索引说明名称已被占用，换编号也无法解决。
                if (parent->etcd_result["responses"][0]["response_range"]["kvs"].array_items().size() > 0)
                {
                    result = (cli_result_t){ .err = EEXIST, .text = "Image "+image_name+" already exists" };
                    state = 100;
                    return;
                }
                // 只有克隆事务在失败分支中追加了第二项父配置查询。
                if (new_parent_id)
                {
                    // 解码本次比较失败时看到的父配置及其修订号。
                    auto kv = parent->cli->st_cli->parse_etcd_kv(parent->etcd_result["responses"][1]["response_range"]["kvs"][0]);
                    // 父配置缺失或版本推进时返回 EAGAIN，让上游重新确认父层。
                    if (kv.value.is_null() || kv.mod_revision > new_parent_mod_rev)
                    {
                        result = (cli_result_t){ .err = EAGAIN, .text = "Parent image "+kv.value["name"].string_value()+" modified during creation" };
                        state = 100;
                        return;
                    }
                }
            }
        // 未发现占名或父层失效时继续取号，只有比较全部通过才退出循环。
        } while (!parent->etcd_result["succeeded"].bool_value());
        // Save into inode_config for library users to be able to take it from there immediately
        // 用成功事务的修订号标记新配置，供后续修改进行版本比较。
        new_cfg.mod_revision = parent->etcd_result["header"]["revision"].uint64_value();
        // 立即更新本地编号表、名称表和同名观察者，无需等待远端变更通知。
        parent->cli->st_cli->insert_inode_config(new_cfg);
        // 从已提交的新配置生成调用方可消费的镜像属性。
        auto img = parent->format_image(new_cfg);
        result = (cli_result_t){
            .err = 0,
            .text = "Image "+image_name+" created",
            .data = img,
        };
        // 成功数据和本地缓存均已就绪，外层动作可以交付结果并释放对象。
        state = 100;
    }

    // 通过一次条件写入把旧层固定成快照，并让原名称指向新的可写子层。
    void create_snapshot()
    {
        // 状态2交回源镜像详情流程，继续等待基础名索引。
        if (state == 2)
            goto resume_2;
        // 状态3继续读取索引所指的旧 inode 配置。
        else if (state == 3)
            goto resume_3;
        // 状态4表示源层已通过权限检查，正在等待新层所在池的最大编号。
        else if (state == 4)
            goto resume_4;
        // 状态5直接检查本轮快照事务的提交结果。
        else if (state == 5)
            goto resume_5;
        // FIXME: take all info from etcd requests, not mixed with st_cli->inode_config
        // 提交前先在本地配置中查找完整快照名，尽早发现同名层。
        for (auto & ic: parent->cli->st_cli->inode_config)
        {
            // 只有基础名和后缀拼出的完整名称相同才判为快照已存在。
            if (ic.second.name == image_name+"@"+new_snap)
            {
                result = (cli_result_t){ .err = EEXIST, .text = "Snapshot "+image_name+"@"+new_snap+" already exists" };
                state = 100;
                return;
            }
        }
        // 快照的新可写层必须以当前镜像为父层，不能另行指定克隆来源。
        if (new_parent != "")
        {
            result = (cli_result_t){ .err = EINVAL, .text = "Parent can't be specified for snapshots" };
            state = 100;
            return;
        }
        // 每次未占名的比较冲突都重新查源层，防止沿用已被替换的基础名映射。
        do
        {
            // In addition to next_id, get: cur_cfg, old_id, old_pool_id, size, idx_mod_rev
resume_2:
resume_3:
            // 分阶段取得旧层配置、池内编号、容量和基础名索引修订号。
            get_image_details();
            // 详情查询仍在等待或已因错误结束时，不能继续提交取号请求。
            if (parent->waiting > 0 || state == 100)
                return;
            // 索引和本地回退查询均未给出旧编号时，报告源镜像不存在。
            if (!old_id)
            {
                result = (cli_result_t){ .err = ENOENT, .text = "Image "+image_name+" does not exist" };
                state = 100;
                return;
            }
            // 旧层将被改名并设为只读，因此要求源镜像写权限。
            if (!parent->check_image_perm(cur_cfg, true))
            {
                result = (cli_result_t){ .err = EACCES, .text = "Image permission denied" };
                state = 100;
                return;
            }
            // 尚未确定新可写层的目标池时，沿用刚读到的旧层池号。
            if (!new_pool_id)
            {
                // Create snapshot in the same pool by default
                new_pool_id = old_pool_id;
            }
            // Verify pool permissions if the pool is different from the original
            // 同池只依赖源镜像写权限，跨池还必须能在目标池创建镜像。
            if (new_pool_id != old_pool_id && !check_pool_permission())
            {
                return;
            }
            // 新可写层从目标池取号，旧快照继续使用原池中的原编号。
            parent->etcd_txn(json11::Json::object {
                { "success", json11::Json::array { get_next_id() } }
            });
            // 标记已发出最大编号查询，重入时无需再次读取源配置。
            state = 4;
resume_4:
            // 取号回调尚未完成时保留源层信息，等待事件循环再次调度。
            if (parent->waiting > 0)
                return;
            // 最大编号查询出错时终止，不能默认从编号1开始尝试。
            if (parent->etcd_err.err)
            {
                result = parent->etcd_err;
                state = 100;
                return;
            }
            // 从目标池的查询响应推导可写子层的候选编号和比较版本。
            extract_next_id(parent->etcd_result["responses"][0]);
            // 把旧层只读化、两条名称映射及新层配置放进同一事务。
            attempt_create();
            // 记录快照写入已经发出，下一轮从响应检查处恢复。
            state = 5;
resume_5:
            // 在事务回调到达前，旧层和新层都不能按成功结果发布到本地。
            if (parent->waiting > 0)
                return;
            // 传输失败时交回通信错误，不能从缺失的成功标志判断名称冲突。
            if (parent->etcd_err.err)
            {
                result = parent->etcd_err;
                state = 100;
                return;
            }
            // 比较失败且回读到快照索引时返回 EEXIST，避免反复争用同一个名称。
            if (!parent->etcd_result["succeeded"].bool_value() &&
                parent->etcd_result["responses"][0]["response_range"]["kvs"].array_items().size() > 0)
            {
                result = (cli_result_t){ .err = EEXIST, .text = "Snapshot "+image_name+"@"+new_snap+" already exists" };
                state = 100;
                return;
            }
        // 目标快照名仍空闲时重新读取源镜像和最大编号，再构造下一轮事务。
        } while (!parent->etcd_result["succeeded"].bool_value());
        // Save into inode_config for library users to be able to take it from there immediately
        // 新可写层采用本次快照事务返回的修订号。
        new_cfg.mod_revision = parent->etcd_result["header"]["revision"].uint64_value();
        // 此处只主动插入新可写层，旧层改名后的缓存更新依赖其他通知路径。
        parent->cli->st_cli->insert_inode_config(new_cfg);
        {
            // 按最终池号补齐返回信息，池配置已经消失时保留空池名。
            auto new_pool_it = parent->cli->st_cli->pool_config.find(new_pool_id);
            new_pool_name = new_pool_it != parent->cli->st_cli->pool_config.end() ? new_pool_it->second.name : "";
        }
        // 结果以新可写层为主体，另用父层字段标明刚生成的只读快照。
        result = (cli_result_t){
            .err = 0,
            .text = "Snapshot "+image_name+"@"+new_snap+" created",
            .data = json11::Json::object {
                { "inode_id", INODE_WITH_POOL(new_pool_id, new_id) },
                { "inode_num", new_id },
                { "name", image_name },
                { "pool_id", (uint64_t)new_pool_id },
                { "pool_name", new_pool_name },
                { "parent_name", image_name+"@"+new_snap },
                { "parent_inode_id", INODE_WITH_POOL(old_pool_id, old_id) },
                { "parent_inode_num", old_id },
                { "parent_pool_id", (uint64_t)old_pool_id },
                { "size", size },
            }
        };
        // 事务成功且返回信息已组装完毕，通知外层结束快照动作。
        state = 100;
    }

    // 构造读取目标池最大编号的单键请求，实际提交由两种创建流程负责。
    json11::Json::object get_next_id()
    {
        // 取号按池隔离，构造索引键前必须已经确定非零池号。
        assert(new_pool_id);
        // 只读取最大编号及版本，真正占用编号要等后续条件写入。
        return json11::Json::object {
            { "request_range", json11::Json::object {
                { "key", base64_encode(
                    parent->cli->st_cli->etcd_prefix+"/index/maxid/"+std::to_string(new_pool_id)
                ) },
            } },
        };
    }

    // 从一次范围查询的响应选取候选编号，并保存最大编号键的比较依据。
    void extract_next_id(json11::Json response)
    {
        // 每轮先按最大编号键缺失处理，池内首个可用候选编号为1。
        new_id = 1;
        // 零修订号要求提交时该键仍未出现，不能沿用前一轮版本。
        max_id_mod_rev = 0;
        // 只有查询确实返回键值时才使用持久化的最大编号。
        if (response["response_range"]["kvs"].array_items().size() > 0)
        {
            // 解码 etcd 的键值和修改修订号，供取号与提交分别使用。
            auto kv = parent->cli->st_cli->parse_etcd_kv(response["response_range"]["kvs"][0]);
            // 去除可能携带的池号位，再取池内最大编号的后继。
            new_id = 1+INODE_NO_POOL(kv.value.uint64_value());
            // 即使候选编号随后被本地记录抬高，也要比较实际读到的键版本。
            max_id_mod_rev = kv.mod_revision;
        }
        // Also check existing inodes - for the case when some inodes are created without changing /index/maxid
        // 在按完整编号排序的表中定位下一池起点，其前一项可能是本池最大 inode。
        auto ino_it = parent->cli->st_cli->inode_config.lower_bound(INODE_WITH_POOL(new_pool_id+1, 0));
        // 只有边界之前存在记录时才能回退一个迭代器。
        if (ino_it != parent->cli->st_cli->inode_config.begin())
        {
            // 取严格小于下一池起点的最后一条配置。
            ino_it--;
            // 仅当该项确属目标池且超过取号依据时，才把候选值提高到它之后。
            if (INODE_POOL(ino_it->first) == new_pool_id && new_id < 1+INODE_NO_POOL(ino_it->first))
                new_id = 1+INODE_NO_POOL(ino_it->first);
        }
    }

    // 分两次查询解析基础名和旧层配置，缺少名称索引时兼容本地已有记录。
    void get_image_details()
    {
        // 名称查询已经发出时直接检查第一笔响应。
        if (state == 2)
            goto resume_2;
        // 旧层配置查询已经发出时保留此前解析出的池号和索引版本。
        else if (state == 3)
            goto resume_3;
        // 先按基础名读取索引，确定当前可写层对应的池号和池内编号。
        parent->etcd_txn(json11::Json::object { { "success", json11::Json::array {
            json11::Json::object {
                { "request_range", json11::Json::object {
                    { "key", base64_encode(
                        parent->cli->st_cli->etcd_prefix+"/index/image/"+image_name
                    ) },
                } },
            },
        } } });
        // 把状态2留给名称索引查询，外层快照流程也据此恢复。
        state = 2;
resume_2:
        // 名称索引尚未返回时不清空上一轮记录，也不触发本地回退。
        if (parent->waiting > 0)
            return;
        // 查询失败和索引缺失含义不同，只有成功的空查询才允许回退。
        if (parent->etcd_err.err)
        {
            result = parent->etcd_err;
            state = 100;
            return;
        }
        // 重新查找前清除旧身份，避免重试时误用上一次命中的源层。
        old_id = 0;
        old_pool_id = 0;
        // 若只能从本地找到源层，提交时要求基础名索引仍然不存在。
        idx_mod_rev = 0;
        // 名称索引为空时，尝试从已加载的 inode 配置中恢复源层信息。
        if (parent->etcd_result["responses"][0]["response_range"]["kvs"].array_items().size() == 0)
        {
            // 按配置中的名称逐项查找，命中第一条源镜像后停止。
            for (auto & ic: parent->cli->st_cli->inode_config)
            {
                // 只取基础名完全匹配的配置，不能把已有快照当作当前层。
                if (ic.second.name == image_name)
                {
                    // 将本地表键拆成池内编号和池号，供后续构造旧配置路径。
                    old_id = INODE_NO_POOL(ic.first);
                    old_pool_id = INODE_POOL(ic.first);
                    // 保留旧配置及其修订号，新可写层沿用旧层的字节容量。
                    cur_cfg = ic.second;
                    size = ic.second.size;
                    break;
                }
            }
        }
        // 索引存在时以其记录的身份为准，随后单独查询对应配置。
        else
        {
            // FIXME: Parse kvs in etcd_state_client automatically
            {
                // 取出名称映射中的编号、池号及该映射自身的修改版本。
                auto kv = parent->cli->st_cli->parse_etcd_kv(parent->etcd_result["responses"][0]["response_range"]["kvs"][0]);
                // 索引中的 id 只取池内部分，池号从独立字段读取。
                old_id = INODE_NO_POOL(kv.value["id"].uint64_value());
                old_pool_id = (pool_id_t)kv.value["pool_id"].uint64_value();
                // 保存名称索引版本，防止两次读取之间基础名已改指其他层。
                idx_mod_rev = kv.mod_revision;
                // 零编号、零池号或越界池号都不能用于定位有效的旧层配置。
                if (!old_id || !old_pool_id || old_pool_id >= POOL_ID_MAX)
                {
                    result = (cli_result_t){ .err = ENOENT, .text = "Invalid pool or inode ID in etcd key "+kv.key };
                    state = 100;
                    return;
                }
            }
            // 使用索引给出的池号和编号读取完整配置，取得权限及旧层版本。
            parent->etcd_txn(json11::Json::object {
                { "success", json11::Json::array {
                    json11::Json::object {
                        { "request_range", json11::Json::object {
                            { "key", base64_encode(
                                parent->cli->st_cli->etcd_prefix+"/config/inode/"+
                                std::to_string(old_pool_id)+"/"+std::to_string(old_id)
                            ) },
                        } },
                    },
                } },
            });
            // 状态3专门等待旧配置，防止重入时重新查询名称索引。
            state = 3;
resume_3:
            // 第二笔读取未完成时保留第一笔取得的名称映射。
            if (parent->waiting > 0)
                return;
            // 配置读取通信失败时直接结束，不能拿本地旧版本继续提交。
            if (parent->etcd_err.err)
            {
                result = parent->etcd_err;
                state = 100;
                return;
            }
            {
                // 直接解码第一项配置响应，此处没有单独检查返回列表是否为空。
                auto kv = parent->cli->st_cli->parse_etcd_kv(parent->etcd_result["responses"][0]["response_range"]["kvs"][0]);
                // 用完整 inode 编号和键修订号还原旧层属性及其父链。
                cur_cfg = parent->cli->st_cli->deserialize_inode_cfg(INODE_WITH_POOL(old_pool_id, old_id), kv.value, kv.mod_revision);
                // 快照后的新可写层保持旧层原有的逻辑容量。
                size = cur_cfg.size;
            }
        }
        // 无论配置来自缓存还是 etcd，默认都拒绝从已删除层继续派生。
        if (cur_cfg.deleted && !force)
        {
            result = (cli_result_t){ .err = ENOENT, .text = "Layer "+cur_cfg.name+
                " is deleted and doesn't accept new children" };
            state = 100;
            return;
        }
    }

    // 组装本轮创建的比较条件、成功写入和冲突回读，统一交给 etcd 执行。
    void attempt_create()
    {
        // 每次取号后重建配置，避免把前一轮候选编号带入新的事务。
        new_cfg = (inode_config_t){
            // 新层使用目标池与本轮候选编号组合出的完整身份。
            .num = INODE_WITH_POOL(new_pool_id, new_id),
            .name = image_name,
            .size = size,
            // 快照后指向旧层，克隆指向指定父层，独立镜像的父编号为零。
            .parent_id = (new_snap != "" ? INODE_WITH_POOL(old_pool_id, old_id) : new_parent_id),
            // 基础名始终对应新可写层，附加元数据取自本次请求。
            .readonly = false,
            .meta = new_meta,
        };
        // 显式密钥优先，包括用空字符串阻止新层继承旧密钥的情况。
        if (set_key)
        {
            new_cfg.enc_key = enc_key;
        }
        // 仅快照切换可写层时默认沿用旧密钥，普通克隆不走此分支。
        else if (new_snap != "")
        {
            new_cfg.enc_key = cur_cfg.enc_key;
        }
        // 新层的默认属主来自状态客户端当前用户名，而非复制旧层属主。
        new_cfg.owner = parent->cli->st_cli->get_username();
        // 调用方给出非空属主时覆盖默认用户名。
        if (!new_owner.empty())
        {
            new_cfg.owner = new_owner;
        }
        // 非空所属组授予该组成员镜像读写权限。
        if (!new_owner_group.empty())
        {
            new_cfg.owner_group = new_owner_group;
        }
        // 单独记录只读组，使其成员能通过读权限检查。
        if (!new_reader_group.empty())
        {
            new_cfg.reader_group = new_reader_group;
        }
        // 以下条件必须同时成立，才允许把候选编号和名称写成正式映射。
        json11::Json::array checks = json11::Json::array {
            // 要求新 inode 配置键不存在，防止最大编号滞后时覆写已有层。
            json11::Json::object {
                { "target", "VERSION" },
                { "version", 0 },
                { "key", base64_encode(
                    parent->cli->st_cli->etcd_prefix+"/config/inode/"+
                    std::to_string(new_pool_id)+"/"+std::to_string(new_id)
                ) },
            },
            // 普通创建占用基础名，快照创建只要求带后缀的新名称尚未占用。
            json11::Json::object {
                { "target", "VERSION" },
                { "version", 0 },
                { "key", base64_encode(
                    parent->cli->st_cli->etcd_prefix+"/index/image/"+image_name+
                    (new_snap != "" ? "@"+new_snap : "")
                ) },
            },
            // 最大编号键必须保持取号时的版本，其他创建者抢先推进就重新竞争。
            json11::Json::object {
                { "target", "MOD" },
                { "mod_revision", max_id_mod_rev },
                { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/index/maxid/"+std::to_string(new_pool_id)) },
            },
        };
        // 将新配置、基础名映射和池内最大编号放入同一成功分支。
        json11::Json::array success = json11::Json::array {
            // 先按目标池号和池内编号构造新可写层的配置键。
            json11::Json::object {
                { "request_put", json11::Json::object {
                    { "key", base64_encode(
                        parent->cli->st_cli->etcd_prefix+"/config/inode/"+
                        std::to_string(new_pool_id)+"/"+std::to_string(new_id)
                    ) },
                    // 序列化时拆分跨池父编号，再把配置 JSON 编码为 etcd 的值。
                    { "value", base64_encode(
                        json11::Json(parent->cli->st_cli->serialize_inode_cfg(&new_cfg)).dump()
                    ) },
                } },
            },
            // 基础名指向新层，即使创建的是快照也要切换这条映射。
            json11::Json::object {
                { "request_put", json11::Json::object {
                    { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/index/image/"+image_name) },
                    { "value", base64_encode(json11::Json(json11::Json::object{
                        { "id", new_id },
                        { "pool_id", (uint64_t)new_pool_id },
                    }).dump()) },
                } },
            },
            // 同步推进目标池的最大编号，供下一次创建选择后继编号。
            json11::Json::object {
                { "request_put", json11::Json::object {
                    { "key", base64_encode(
                        parent->cli->st_cli->etcd_prefix+"/index/maxid/"+
                        std::to_string(new_pool_id)
                    ) },
                    { "value", base64_encode(std::to_string(new_id)) }
                } },
            },
        };
        // 比较失败时先读目标名称，调用方依靠响应第零项识别重名。
        json11::Json::array failure = json11::Json::array {
            json11::Json::object {
                { "request_range", json11::Json::object {
                    { "key", base64_encode(
                        parent->cli->st_cli->etcd_prefix+"/index/image/"+
                        image_name+(new_snap != "" ? "@"+new_snap : "")
                    ) },
                } },
            },
        };
        // 快照还要保护原映射和旧层配置，并补写只读层及其名称索引。
        if (new_snap != "")
        {
            // 复制完整旧配置，保留原编号、父链、容量和访问属性。
            inode_config_t snap_cfg = cur_cfg;
            // 将旧层改成带后缀的快照名，并禁止继续按普通可写层使用。
            snap_cfg.name = image_name+"@"+new_snap;
            snap_cfg.readonly = true;
            // 旧配置版本必须与读取时完全相同，防止覆盖并发属性修改。
            checks.push_back(json11::Json::object {
                { "target", "MOD" },
                { "mod_revision", cur_cfg.mod_revision },
                { "key", base64_encode(
                    parent->cli->st_cli->etcd_prefix+"/config/inode/"+
                    std::to_string(old_pool_id)+"/"+std::to_string(old_id)
                ) },
            });
            // 基础名映射也要保持原版本，避免把其他请求刚切换的新层替换掉。
            checks.push_back(json11::Json::object {
                { "target", "MOD" },
                { "mod_revision", idx_mod_rev },
                { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/index/image/"+image_name) }
            });
            // 在旧池的原配置键上写入改名后的只读配置，数据仍归原 inode。
            success.push_back(json11::Json::object {
                { "request_put", json11::Json::object {
                    { "key", base64_encode(
                        parent->cli->st_cli->etcd_prefix+"/config/inode/"+
                        std::to_string(old_pool_id)+"/"+std::to_string(old_id)
                    ) },
                    { "value", base64_encode(
                        json11::Json(parent->cli->st_cli->serialize_inode_cfg(&snap_cfg)).dump()
                    ) },
                } },
            });
            // 让快照全名指回旧池和旧编号，与基础名指向的新层区分开。
            success.push_back(json11::Json::object {
                { "request_put", json11::Json::object {
                    { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/index/image/"+image_name+"@"+new_snap) },
                    { "value", base64_encode(json11::Json(json11::Json::object{
                        { "id", old_id },
                        { "pool_id", (uint64_t)old_pool_id },
                    }).dump()) },
                } },
            });
        }
        // 普通克隆只需保护父配置，不会改名或修改父层的只读标记。
        else if (new_parent_id)
        {
            // 从完整父编号拆出父池和池内编号，不能假定父子同池。
            auto new_parent_key = base64_encode(
                parent->cli->st_cli->etcd_prefix+"/config/inode/"+
                std::to_string(INODE_POOL(new_parent_id))+"/"+std::to_string(INODE_NO_POOL(new_parent_id))
            );
            // 父层版本必须与本地查找时一致，才允许建立新的父子关系。
            checks.push_back(json11::Json::object {
                { "target", "MOD" },
                { "mod_revision", new_parent_mod_rev },
                { "key", new_parent_key },
            });
            // 冲突时把父配置作为第二项返回，供创建流程决定是否交回 EAGAIN。
            failure.push_back(json11::Json::object {
                { "request_range", json11::Json::object {
                    { "key", new_parent_key },
                } },
            });
        }
        // 提交后由对应创建流程等待回调，再按成功标志解释写入或回读结果。
        parent->etcd_txn(json11::Json::object {
            { "compare", checks },
            { "success", success },
            { "failure", failure },
        });
    }
};

// 将创建参数转换为可反复调度的动作，参数错误也通过同一结果接口交付。
std::function<bool(cli_result_t &)> cli_tool_t::start_create(json11::Json cfg)
{
    // 在堆上保存跨回调状态，正常路径由返回的动作在终态释放。
    auto image_creator = new image_creator_t();
    // 关联发起命令的上下文，实际访问集群配置要等动作开始运行。
    image_creator->parent = this;
    // 基础名与快照后缀分开保存，后续分别构造两个名称索引。
    image_creator->image_name = cfg["image"].string_value();
    // 通用 pool 参数优先，分别尝试取得数值编号和字符串名称。
    if (!cfg["pool"].is_null())
    {
        image_creator->new_pool_id = cfg["pool"].uint64_value();
        image_creator->new_pool_name = cfg["pool"].string_value();
    }
    // 没有通用参数时兼容调用方分别提供的池编号和池名称。
    else
    {
        image_creator->new_pool_id = cfg["pool_id"].uint64_value();
        image_creator->new_pool_name = cfg["pool_name"].string_value();
    }
    // 应用占用和删除标记的强制确认与容量限制的豁免独立生效。
    image_creator->force = cfg["force"].bool_value();
    image_creator->force_size = cfg["force_size"].bool_value();
    // 只接受对象形式的镜像元数据，其他类型不会写入新配置。
    if (cfg["image_meta"].is_object())
    {
        image_creator->new_meta = cfg["image_meta"];
    }
    // 非空快照后缀选择旧层改名和建立可写子层的流程。
    if (cfg["snapshot"].string_value() != "")
    {
        image_creator->new_snap = cfg["snapshot"].string_value();
    }
    // 非空 JSON 参数表示明确指定密钥，空字符串同样会阻止默认继承。
    if (!cfg["enc_key"].is_null())
    {
        // 先记录参数存在性，再解析实际密钥内容。
        image_creator->set_key = true;
        image_creator->enc_key = cfg["enc_key"].string_value();
        // random 请求在创建动作启动前生成一次密钥，事务重试沿用同一份。
        if (image_creator->enc_key == "random")
        {
            // 512位密钥占64字节，转成十六进制后占128个字符。
            uint8_t newkey[64];
            // 从随机源填充密钥缓冲区，此处未检查随机生成函数的返回值。
            RAND_bytes(newkey, 64);
            // 将二进制密钥转换为配置序列化所用的十六进制文本。
            image_creator->enc_key = tohexstr(newkey, 64);
        }
        // 空值和 Vault 引用直接接受，其余输入必须是128个十六进制字符。
        else if (image_creator->enc_key != "" &&
            image_creator->enc_key.substr(0, strlen(VAULT_KEY_PREFIX)) != VAULT_KEY_PREFIX &&
            (!ishexstr(image_creator->enc_key) || image_creator->enc_key.size() != 128))
        {
            // 密钥格式错误时释放未启动的请求，让调用方首次轮询即得到 EINVAL。
            delete image_creator;
            return [](cli_result_t & result)
            {
                result = (cli_result_t){ .err = EINVAL, .text = "Encryption key is not a 512-bit hex string, not \"\" and not \"random\"" };
                return true;
            };
        }
    }
    // 分别保存新层的属主、可写组和只读组，空值留给创建阶段采用默认值。
    image_creator->new_owner = cfg["owner"].string_value();
    image_creator->new_owner_group = cfg["owner_group"].string_value();
    image_creator->new_reader_group = cfg["reader_group"].string_value();
    // 这里保存父层名称，待客户端就绪后再从配置中解析完整编号。
    image_creator->new_parent = cfg["parent"].string_value();
    // 仅对明确传入的容量做语法与对齐检查，缺省值可由父层提供。
    if (!cfg["size"].is_null())
    {
        bool ok;
        // 把数值或带单位的容量文本转换为字节，另用成功标志区分合法零值。
        image_creator->size = parse_size(cfg["size"].as_string(), &ok);
        // 语法错误直接返回报错动作，此分支没有释放先前分配的创建对象。
        if (!ok)
        {
            return [size = cfg["size"].string_value()](cli_result_t & result)
            {
                result = (cli_result_t){ .err = EINVAL, .text = "Invalid syntax for size: "+size };
                return true;
            };
        }
        // 默认要求显式容量是4096字节的整数倍，force_size 可放宽此限制。
        if ((image_creator->size % 4096) && !cfg["force_size"].bool_value())
        {
            // 对齐检查失败后无需启动集群操作，释放对象并返回参数错误。
            delete image_creator;
            return [](cli_result_t & result)
            {
                result = (cli_result_t){ .err = EINVAL, .text = "Size should be a multiple of 4096" };
                return true;
            };
        }
        // 快照始终继承源镜像容量，即使 force_size 生效也不接受显式大小。
        if (image_creator->new_snap != "")
        {
            // 参数组合不合法时立即释放创建对象，错误动作只保留固定结果。
            delete image_creator;
            return [](cli_result_t & result)
            {
                result = (cli_result_t){ .err = EINVAL, .text = "Size can't be specified for snapshots" };
                return true;
            };
        }
    }
    // 捕获创建对象，让调用方在每次事件循环中推进同一笔请求。
    return [image_creator](cli_result_t & result)
    {
        // 首次执行公共校验，后续从上一次取号或事务等待点恢复。
        image_creator->loop();
        // 仅在成功或终止错误已经确定时交付结果。
        if (image_creator->is_done())
        {
            // 先把结果复制给调用方，再销毁承载异步状态的对象。
            result = image_creator->result;
            delete image_creator;
            // 返回完成信号后，调度器不能再调用持有该指针的动作。
            return true;
        }
        // 仍有响应待处理，保留对象供后续轮询。
        return false;
    };
}
