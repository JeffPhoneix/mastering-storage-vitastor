// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// NFS proxy over VitastorKV database - RENAME

#include <sys/time.h>

#include "nfs_proxy.h"
#include "nfs_kv.h"
#include "cli.h"

// 一次重命名同时保存两端原映射，供条件改名、清理旧目标和修改父引用使用。
struct nfs_kv_rename_state
{
    // 发起改名的连接提供键值库、权限配置和数据清理入口。
    nfs_client_t *self = NULL;
    // 保存认证身份和最终 RENAME 回复所在的 RPC。
    rpc_op_t *rop = NULL;
    // params:
    // 两个父目录的 inode 编号相异时，移动目录还要修改父引用。
    uint64_t old_dir_ino = 0, new_dir_ino = 0;
    // 源名字和目标名字分别与各自父目录组成待操作的键。
    std::string old_name, new_name;
    // state:
    // 首读允许使用缓存，比较冲突后关闭缓存再读相应阶段。
    bool allow_cache = true;
    // 分别保存源和原目标的目录项、属性原文，比较时逐字核对。
    std::string old_direntry_text, old_ientry_text, new_direntry_text, new_ientry_text;
    // 解析后的两组对象用于识别目录、清理被覆盖对象和更新移动目录。
    json11::Json old_direntry, old_ientry, new_direntry, new_ientry;
    // 原目标为目录时，用其自身编号构造子项键前缀。
    std::string new_dir_prefix;
    // 持有目标目录的枚举游标，取得首个结果后立即关闭。
    void *list_handle = NULL;
    // 标记本轮读取时目标名是否已被占用，决定写入条件和覆盖后清理。
    bool new_exists = false;
    // 删除原目标 inode 前记录是否需要单独清理它的普通文件数据。
    bool rm_dest_data = false;
    // res 跨阶段传递最近一次结果，本实现未使用 res2。
    int res = 0, res2 = 0;
    // 完成函数把最终结果转换为协议回复，并释放整次改名状态。
    std::function<void(int)> cb;
};

// 先写目标名再摘源名，随后按原目标和移动对象的类型分别收尾。
static void nfs_kv_continue_rename(nfs_kv_rename_state *st, int state)
{
    // Algorithm (non-atomic of course):
    // 1) Read source direntry
    // 2) Read destination direntry
    // 3) If destination exists:
    // 3.1) Check file/folder compatibility (EISDIR/ENOTDIR)
    // 3.2) Check if destination is empty if it's a folder
    // 4) If not:
    // 4.1) Check that the destination directory is actually a directory
    // 5) Overwrite destination direntry, restart from beginning if CAS failure
    // 6) Delete source direntry, restart from beginning if CAS failure
    // 7) If the moved direntry was a regular file:
    // 7.1) Read inode
    // 7.2) Delete inode if its link count <= 1
    // 7.3) Delete inode data if its link count <= 1 and it's a regular non-shared file
    // 7.4) Reduce link count by 1 if it's > 1
    // 8) If the moved direntry is a directory:
    // 8.1) Change parent_ino reference in its inode
    // 初次进入时从源目录项开始确定要移动的对象。
    if (state == 0)      {}
    // 源目录项读取完成，准备解析原映射。
    else if (state == 1) goto resume_1;
    // 目标查询已返回，区分新建名字与覆盖已有名字。
    else if (state == 2) goto resume_2;
    // 目标目录枚举已取得首个结果，检查能否覆盖。
    else if (state == 3) goto resume_3;
    // 目标父目录的类型和可选权限检查已经结束。
    else if (state == 4) goto resume_4;
    // 目标名写入已返回，成功后才可删除源名。
    else if (state == 5) goto resume_5;
    // 源名删除已返回，决定重读两端还是清理原目标。
    else if (state == 6) goto resume_6;
    // 根据被覆盖 inode 的属性选择减链接数或删除。
    else if (state == 7) goto resume_7;
    // 原目标属性变更完成，检查冲突和数据回收条件。
    else if (state == 8) goto resume_8;
    // 原目标独占数据的清理任务已给出结果。
    else if (state == 9) goto resume_9;
    // 从读取被移动目录的 inode 开始修正父引用。
    else if (state == 10) goto resume_10;
    // 被移动目录的属性已读回，可以构造新的父引用。
    else if (state == 11) goto resume_11;
    // 父引用写入已经返回，检查是否需要重读属性。
    else if (state == 12) goto resume_12;
    // 源父目录权限检查完成后才进入目标写入。
    else if (state == 13) goto resume_13;
    else
    {
        fprintf(stderr, "BUG: invalid state in nfs_kv_continue_rename()");
        // 未知恢复点无法判定哪些键已修改，终止进程。
        abort();
    }
resume_0:
    // Read the old direntry
    // 用旧父目录和旧名取得要搬到目标键的完整目录项。
    st->self->parent->db->get(kv_direntry_key(st->old_dir_ino, st->old_name), [=](int res, const std::string & value)
    {
        // 源读取错误需要在解析前直接报告。
        st->res = res;
        // 同一份原文既作为目标新值，也作为删除源名的比较依据。
        st->old_direntry_text = value;
        // 离开读取回调前把结果交给源目录项检查阶段。
        nfs_kv_continue_rename(st, 1);
    }, st->allow_cache);
    return;
resume_1:
    // 找不到源名也属于失败，不能继续创建目标映射。
    if (st->res < 0)
    {
        // 移出完成函数，避免释放状态时销毁正在调用的函数对象。
        auto cb = std::move(st->cb);
        // 将源键查询错误原样交回 RPC 完成函数。
        cb(st->res);
        return;
    }
    {
        std::string err;
        // 从源目录项提取对象编号和目录标记，原文仍保留用于写入。
        st->old_direntry = json11::Json::parse(st->old_direntry_text, err);
        // 源映射损坏时不能将无法解释的内容复制到目标。
        if (err != "")
        {
            fprintf(stderr, "Invalid JSON in direntry %s = %s: %s\n",
                kv_direntry_key(st->old_dir_ino, st->old_name).c_str(),
                st->old_direntry_text.c_str(), err.c_str());
            auto cb = std::move(st->cb);
            // 将目录项格式损坏作为存储读取错误返回。
            cb(-EIO);
            return;
        }
    }
    // Read the new direntry
    // 在覆盖之前取得目标旧值，以便检查类型并保留原对象的编号。
    st->self->parent->db->get(kv_direntry_key(st->new_dir_ino, st->new_name), [=](int res, const std::string & value)
    {
        // 此次查询允许目标缺失，稍后单独判断该结果。
        st->res = res;
        // 保存覆盖前的目标原文，写入时据此检测并发替换。
        st->new_direntry_text = value;
        // 等目标读取返回后再选择覆盖或创建路径。
        nfs_kv_continue_rename(st, 2);
    }, st->allow_cache);
    return;
resume_2:
    // 只有明确缺失才可按空闲名字处理，其他读取错误直接结束。
    if (st->res < 0 && st->res != -ENOENT)
    {
        auto cb = std::move(st->cb);
        // 目标状态不明时保留两端现状并上报查询错误。
        cb(st->res);
        return;
    }
    // 已有目标才需要解析被覆盖对象的类型和编号。
    if (st->res == 0)
    {
        std::string err;
        // 解析的是覆盖前的目标映射，后续清理仍按这份编号执行。
        st->new_direntry = json11::Json::parse(st->new_direntry_text, err);
        // 目标原文损坏时无法可靠判断覆盖条件。
        if (err != "")
        {
            fprintf(stderr, "Invalid JSON in direntry %s = %s: %s\n",
                kv_direntry_key(st->new_dir_ino, st->new_name).c_str(),
                st->new_direntry_text.c_str(), err.c_str());
            auto cb = std::move(st->cb);
            // 在任何目录项写入之前以 I/O 错误结束。
            cb(-EIO);
            return;
        }
    }
    // 每轮重读都重新确定目标是否存在，后续操作会覆盖 res。
    st->new_exists = st->res == 0;
    // 名字已占用时必须先验证两端类型和目标目录内容。
    if (st->new_exists)
    {
        // Check file/folder compatibility (EISDIR/ENOTDIR)
        // 只比较两端是否为目录，非目录之间不再细分文件类型。
        if ((st->old_direntry["type"] == "dir") != (st->new_direntry["type"] == "dir"))
        {
            auto cb = std::move(st->cb);
            // 本实现以目标类型选错误码，目标是目录返回 ENOTDIR，反之返回 EISDIR。
            cb((st->new_direntry["type"] == "dir") ? -ENOTDIR : -EISDIR);
            return;
        }
        // 两端都是目录时，只允许覆盖没有子项的目标。
        if (st->new_direntry["type"] == "dir")
        {
            // Check that the destination directory is empty
            // 用目标对象自身编号生成子项前缀，不能用目标父目录编号。
            st->new_dir_prefix = kv_direntry_key(st->new_direntry["ino"].uint64_value(), "");
            // 将枚举范围限定在该目录前缀及其结束边界之间。
            st->list_handle = st->self->parent->db->list_start(st->new_dir_prefix, kv_prefix_end(st->new_dir_prefix));
            // 只取一个结果即可判断是否发现子项，无需遍历整个目录。
            st->self->parent->db->list_next(st->list_handle, [st](int res, const std::string & key, const std::string & value)
            {
                // 此处仅使用枚举状态，不读取子项内容。
                st->res = res;
                // 首次枚举返回后转去关闭游标并判断目录是否为空。
                nfs_kv_continue_rename(st, 3);
            });
            return;
resume_3:
            // 无论找到子项还是枚举失败，都先释放游标。
            st->self->parent->db->list_close(st->list_handle);
            // 仅枚举结束的 ENOENT 允许覆盖，其他错误也走非空分支。
            if (st->res != -ENOENT)
            {
                auto cb = std::move(st->cb);
                // 对发现子项和无法确认目录为空两种情况统一回复非空。
                cb(-ENOTEMPTY);
                return;
            }
        }
    }
    // 新建名字必须核实目标父目录，覆盖已有名字时仅在启用权限检查后核实。
    if (!st->new_exists || st->self->parent->enforce_perms)
    {
        // Check that the new directory is actually a directory
        // 读取承接新名字的父目录属性，区别于刚才探测的目标对象。
        kv_read_inode(st->self->parent, st->new_dir_ino, [st](int res, const std::string & value, json11::Json attrs)
        {
            // 保留读取错误，父句柄指向非目录时返回 ENOTDIR。
            st->res = (res != 0 ? res : (attrs["type"].string_value() != "dir" ? -ENOTDIR :
                // 启用权限控制时还要能修改目标父目录。
                (st->self->parent->enforce_perms && !kv_is_accessible(st->rop->auth_sys, attrs, ACCESS3_MODIFY) ? -EACCES : 0)));
            // 完成目标父目录检查后再决定是否检查源父目录。
            nfs_kv_continue_rename(st, 4);
        });
        return;
resume_4:
        // 目标父目录不可用时尚未写入新名字。
        if (st->res < 0)
        {
            auto cb = std::move(st->cb);
            // 直接返回父目录读取、类型或权限错误。
            cb(st->res);
            return;
        }
    }
    // 只有启用权限检查才额外读取源父目录。
    if (st->self->parent->enforce_perms)
    {
        // Check that the old directory is accessible
        // 摘除旧名字需要验证其所在目录的修改权。
        kv_read_inode(st->self->parent, st->old_dir_ino, [st](int res, const std::string & value, json11::Json attrs)
        {
            // 先检查源父目录读取结果和目录类型。
            st->res = (res != 0 ? res : (attrs["type"].string_value() != "dir" ? -ENOTDIR :
                // 以调用者身份检查 MODIFY，拒绝时返回 EACCES。
                (!kv_is_accessible(st->rop->auth_sys, attrs, ACCESS3_MODIFY) ? -EACCES : 0)));
            // 回到专门的源目录检查点，避免重复读取目标目录。
            nfs_kv_continue_rename(st, 13);
        });
        return;
resume_13:
        // 源父目录检查失败时不改变任一名字。
        if (st->res < 0)
        {
            auto cb = std::move(st->cb);
            // 将源父目录检查错误交由协议层映射。
            cb(st->res);
            return;
        }
    }
    // Write the new direntry
    // 把源目录项原文写到目标键，成功到删除源键之间两名可能同时可见。
    st->self->parent->db->set(kv_direntry_key(st->new_dir_ino, st->new_name), st->old_direntry_text, [st](int res)
    {
        // 记录目标写入结果，此时还不能认定改名已经完成。
        st->res = res;
        // 由写入完成回调决定重试还是摘除旧名。
        nfs_kv_continue_rename(st, 5);
    }, [st](int res, const std::string & old_value)
    {
        // 原目标存在时核对旧值，原目标缺失时要求比较时仍然缺失。
        return st->new_exists ? (old_value == st->new_direntry_text) : (res == -ENOENT);
    });
    return;
resume_5:
    // 目标在检查后发生变化，需要重新判断覆盖条件。
    if (st->res == -EAGAIN)
    {
        // CAS failure
        // 禁止接下来的两端查询沿用可能已过期的缓存。
        st->allow_cache = false;
        // 从源键重新读取，连同目标类型和权限一起复核。
        goto resume_0;
    }
    // 目标写入的其他错误不触发摘除源名。
    if (st->res < 0)
    {
        auto cb = std::move(st->cb);
        // 将写入失败交回请求完成函数。
        cb(st->res);
        return;
    }
    // Delete the old direntry
    // 目标写入成功后才按原父目录和名字删除源映射。
    st->self->parent->db->del(kv_direntry_key(st->old_dir_ino, st->old_name), [st](int res)
    {
        // 单独保存源键删除结果，目标写入已经发生。
        st->res = res;
        // 等摘名操作完成才处理被覆盖对象的引用。
        nfs_kv_continue_rename(st, 6);
    }, [=](int res, const std::string & old_value)
    {
        // 比较时要求源键存在且原文未变，防止删除后来替换的映射。
        return res == 0 && old_value == st->old_direntry_text;
    });
    return;
resume_6:
    // 源名竞争发生在目标写入之后，此处没有撤销目标写入。
    if (st->res == -EAGAIN)
    {
        // CAS failure
        // 两端都改为重新查询，避免按旧快照继续删除。
        st->allow_cache = false;
        // 带着已发生的目标写入从头判断当前两端映射。
        goto resume_0;
    }
    // 源删除的其他错误直接结束，不能据此认为目标仍是原值。
    if (st->res < 0)
    {
        auto cb = std::move(st->cb);
        // 返回摘名错误，不进入原目标 inode 清理阶段。
        cb(st->res);
        return;
    }
    // 两个名字处理结束，原目标 inode 的首次查询重新允许缓存。
    st->allow_cache = true;
resume_7again:
    // 只有被覆盖的非目录对象进入链接计数和数据清理路径。
    if (st->new_exists && st->new_direntry["type"].string_value() != "dir")
    {
        // (Maybe) delete old destination file data
        // 按覆盖前保存的编号读取原目标，当前目标名已指向源对象。
        kv_read_inode(st->self->parent, st->new_direntry["ino"].uint64_value(), [st](int res, const std::string & value, json11::Json attrs)
        {
            // 保留属性读取结果，失败时跳过本轮 inode 修改。
            st->res = res;
            // 保留原目标属性原文，更新和删除都用它检测竞争。
            st->new_ientry_text = value;
            // 从解析属性判断剩余链接和数据是否独占。
            st->new_ientry = attrs;
            // 读取完成后再决定如何撤去原目标的一次引用。
            nfs_kv_continue_rename(st, 7);
        }, st->allow_cache);
        return;
resume_7:
        // 只在读取成功时修改原目标，失败结果保留到后续收尾。
        if (st->res == 0)
        {
            // (5) Reduce inode refcount by 1 or delete inode
            // 还有其他名字引用原目标时，保留 inode 并减少一次引用。
            if (st->new_ientry["nlink"].uint64_value() > 1)
            {
                // 复制当前属性，避免丢失与改名无关的字段。
                auto copy = st->new_ientry.object_items();
                // 被覆盖的目标名不再引用原对象，链接数减一。
                copy["nlink"] = st->new_ientry["nlink"].uint64_value()-1;
                // 记录原目标链接关系变化的时间。
                copy["ctime"] = nfstime_now_str();
                // 元数据已变更，移除创建时保存的验证值。
                copy.erase("verf");
                // 对原目标 inode 条件写回减计数后的整份属性。
                st->self->parent->kvfs->write_inode(st->new_direntry["ino"].uint64_value(), copy, false, [st](int res)
                {
                    // 将减计数结果送入与删除 inode 共用的完成阶段。
                    st->res = res;
                    nfs_kv_continue_rename(st, 8);
                }, [st](int res, const std::string & old_value)
                {
                    // 属性文本变化时拒绝覆盖，以免丢掉并发链接更新。
                    return old_value == st->new_ientry_text;
                });
            }
            // 计数不超过一时，按原目标已失去最后一个名字处理。
            else
            {
                // 本轮准备删除 inode 时，仅为独占数据的普通文件设置清理标志。
                st->rm_dest_data = kv_map_type(st->new_ientry["type"].string_value()) == NF3REG
                    // 共享卷还容纳其他文件，不能按整个 inode 清除。
                    && !st->new_ientry["shared_ino"].uint64_value();
                // 先条件删除属性键，等待结果后再决定数据清理。
                st->self->parent->db->del(kv_inode_key(st->new_direntry["ino"].uint64_value()), [st](int res)
                {
                    // 保存原目标属性键的删除结果，供统一冲突检查使用。
                    st->res = res;
                    nfs_kv_continue_rename(st, 8);
                }, [st](int res, const std::string & old_value)
                {
                    // 删除前再次核对原文，避免删掉已增加链接的属性。
                    return old_value == st->new_ientry_text;
                });
            }
            // 两种属性操作都由各自的完成回调恢复执行。
            return;
resume_8:
            // 原目标属性发生竞争时只重试其清理，不重新搬动名字。
            if (st->res == -EAGAIN)
            {
                // CAS failure - re-read inode
                // 绕过缓存获取新的链接数和共享状态。
                st->allow_cache = false;
                // 回到原目标读取点，保留已完成的两次目录项操作。
                goto resume_7again;
            }
            // 其他属性错误阻止继续删除数据，名字变更不回滚。
            if (st->res < 0)
            {
                auto cb = std::move(st->cb);
                // 将原目标清理失败作为本次改名结果返回。
                cb(st->res);
                return;
            }
            // Delete inode data if required
            // 按保存的标志决定是否清数据，冲突重试转入减计数时未显式清除此标志。
            if (st->rm_dest_data)
            {
                // 将原目标的数据删除任务交给事件循环，等待任务给出最终结果。
                st->self->parent->cmd->loop_and_wait(st->self->parent->cmd->start_rm_data(json11::Json::object {
                    // 清理接口的 inode 参数只接收去掉池号的对象编号。
                    { "inode", INODE_NO_POOL(st->new_direntry["ino"].uint64_value()) },
                    // 单独传递原目标所属的存储池编号。
                    { "pool", (uint64_t)INODE_POOL(st->new_direntry["ino"].uint64_value()) },
                }), [st](const cli_result_t & r)
                {
                    // 任意非零任务错误都会记录，随后仍按原值交给状态机。
                    if (r.err)
                    {
                        fprintf(stderr, "Failed to remove inode %jx data: %s (code %d)\n",
                            st->new_direntry["ino"].uint64_value(), r.text.c_str(), r.err);
                    }
                    // 保留清理接口的错误码符号，不在这里转换为负值。
                    st->res = r.err;
                    // 任务回调触发后才允许进入改名收尾。
                    nfs_kv_continue_rename(st, 9);
                });
                return;
resume_9:
                // 这里只有负错误码提前返回，正错误码会继续传到末尾判断。
                if (st->res < 0)
                {
                    auto cb = std::move(st->cb);
                    // 数据清理失败时已完成的目录项修改保持原状。
                    cb(st->res);
                    return;
                }
            }
        }
    }
    // 仅跨父目录移动目录时需要改写其 inode 中的父目录编号。
    if (st->old_direntry["type"].string_value() == "dir" && st->new_dir_ino != st->old_dir_ino)
    {
        // Change parent_ino in old ientry
        // 新阶段首次读取移动目录属性时允许使用缓存。
        st->allow_cache = true;
resume_10:
        // 沿源目录项保存的对象编号读取移动后的目录本身。
        kv_read_inode(st->self->parent, st->old_direntry["ino"].uint64_value(), [st](int res, const std::string & value, json11::Json ientry)
        {
            // 记录移动目录的读取结果，失败时不能构造父引用更新。
            st->res = res;
            // 留下本轮属性原文，防止父引用写回覆盖其他并发修改。
            st->old_ientry_text = value;
            // 保留目录现有字段作为下一次写回的基础。
            st->old_ientry = ientry;
            // 返回属性检查阶段后再修改父目录编号。
            nfs_kv_continue_rename(st, 11);
        }, st->allow_cache);
        return;
resume_11:
        // 移动目录属性读取失败时，名字已搬动但父引用尚未修正。
        if (st->res < 0)
        {
            auto cb = std::move(st->cb);
            // 返回读取错误，不尝试恢复两端旧名字。
            cb(st->res);
            return;
        }
        {
            // 复制最新目录属性，保留与移动无关的元数据。
            auto ientry_new = st->old_ientry.object_items();
            // 将目录向上查找时使用的父引用改为目标父目录。
            ientry_new["parent_ino"] = st->new_dir_ino;
            // 刷新被移动目录自身的元数据变更时间。
            ientry_new["ctime"] = nfstime_now_str();
            // 父关系变化后删除原创建验证值。
            ientry_new.erase("verf");
            // 条件写回被移动目录的属性键，目录自身的编号不变。
            st->self->parent->kvfs->write_inode(st->old_direntry["ino"].uint64_value(), ientry_new, false, [st](int res)
            {
                // 保存父引用写入结果，供最后一次冲突判断使用。
                st->res = res;
                nfs_kv_continue_rename(st, 12);
            }, [st](int res, const std::string & old_value)
            {
                // 当前属性仍与本轮读取原文一致才允许更新父引用。
                return old_value == st->old_ientry_text;
            });
        }
        // 父引用写回完成之前不能按改名成功收尾。
        return;
resume_12:
        // 目录属性冲突只需重新构造父引用更新。
        if (st->res == -EAGAIN)
        {
            // CAS failure - try again
            // 下一次读取绕过冲突前的目录属性缓存。
            st->allow_cache = false;
            // 从移动目录的 inode 重读点继续，不重复覆盖目标。
            goto resume_10;
        }
        // 父引用的其他写入错误直接结束请求。
        if (st->res < 0)
        {
            auto cb = std::move(st->cb);
            // 即使名字已经改变，仍向调用者报告父引用写回失败。
            cb(st->res);
            return;
        }
    }
    // 只有最终状态为零才登记两端父目录的时间变更。
    if (!st->res)
    {
        // 旧父目录少了一个名字，等待批量刷新时间。
        st->self->parent->kvfs->touch_queue.insert(st->old_dir_ino);
        // 新父目录新增或替换了名字，同目录改名由集合自动去重。
        st->self->parent->kvfs->touch_queue.insert(st->new_dir_ino);
    }
    // 取出回调后允许它释放保存各阶段快照的状态对象。
    auto cb = std::move(st->cb);
    // 最终结果也可能来自原目标读取或数据清理，按原值交回协议层。
    cb(st->res);
}

// 从 NFSv3 RENAME 的两组目录句柄和名字建立一次改名请求。
int kv_nfs3_rename_proc(void *opaque, rpc_op_t *rop)
{
    // 分配可跨越两端查询、条件写入和清理回调的状态。
    auto st = new nfs_kv_rename_state;
    // 由连接取得当前代理和文件系统配置。
    st->self = (nfs_client_t*)opaque;
    // 保存原 RPC 供权限检查与异步回复引用。
    st->rop = rop;
    // 使用 RPC 层已经解码的来源和去向参数。
    RENAME3args *args = (RENAME3args*)rop->request;
    // 解析待摘除名字所在的父目录编号。
    st->old_dir_ino = kv_fh_inode(args->from.dir);
    // 解析新名字所在的父目录编号，供跨目录判断使用。
    st->new_dir_ino = kv_fh_inode(args->to.dir);
    // 保存源名字，发生比较冲突时还要按它重读。
    st->old_name = args->from.name;
    // 保存目标名字，后续读取和写入必须指向同一键。
    st->new_name = args->to.name;
    if (st->self->parent->trace)
        fprintf(stderr, "[%d] RENAME %ju/%s -> %ju/%s\n", st->self->nfs_fd, st->old_dir_ino, st->old_name.c_str(), st->new_dir_ino, st->new_name.c_str());
    // 任一父目录编号无效或任一名字为空都立即拒绝。
    if (!st->old_dir_ino || !st->new_dir_ino || st->old_name == "" || st->new_name == "")
    {
        RENAME3res *reply = (RENAME3res*)rop->reply;
        // 以协议参数错误结束，不访问目录项。
        *reply = (RENAME3res){ .status = NFS3ERR_INVAL };
        // 先交付错误回复，再释放尚未启动的改名状态。
        rpc_queue_reply(rop);
        delete st;
        // 同步完成，无需继续引用此次输入。
        return 0;
    }
    // 父目录和名字都相同就直接成功，这条路径不查询源名是否存在。
    if (st->old_dir_ino == st->new_dir_ino && st->old_name == st->new_name)
    {
        RENAME3res *reply = (RENAME3res*)rop->reply;
        // 相同路径跳过目录项改写和父目录时间更新。
        *reply = (RENAME3res){ .status = NFS3_OK };
        // 将无需改名的成功回复交给 RPC 发送路径。
        rpc_queue_reply(st->rop);
        // 没有后续键值回调，立即释放临时状态。
        delete st;
        return 0;
    }
    // 为真正进入异步改名的请求安装统一完成函数。
    st->cb = [st](int res)
    {
        RENAME3res *reply = (RENAME3res*)st->rop->reply;
        // 将各阶段传回的零值或正负错误码映射为 NFS 状态。
        *reply = (RENAME3res){ .status = vitastor_nfs_map_err(res) };
        // 编码并排队回复，无需等待父目录时间批量写回。
        rpc_queue_reply(st->rop);
        // 释放两端原文、解析属性和本次改名的其他临时数据。
        delete st;
    };
    // 从读取源目录项开始执行非原子的改名步骤。
    nfs_kv_continue_rename(st, 0);
    // 告知 RPC 分派层继续保留输入缓冲引用。
    return 1;
}
