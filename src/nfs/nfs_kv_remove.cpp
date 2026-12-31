// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// NFS proxy over VitastorKV database - REMOVE, RMDIR

#include <sys/time.h>

#include "nfs_proxy.h"
#include "nfs_kv.h"
#include "cli.h"

// REMOVE 和 RMDIR 共用删除状态，保留原映射供条件摘名和非空目录恢复使用。
struct kv_del_state
{
    // 发起请求的连接提供键值库、文件系统统计和数据清理接口。
    nfs_client_t *self = NULL;
    // 原 RPC 提供调用者身份和对应操作的回复缓冲。
    rpc_op_t *rop = NULL;
    // 要摘除的名字所在父目录的 inode 编号。
    uint64_t dir_ino = 0;
    // 保存目录内的名字，删除和可能的恢复都定位同一目录项。
    std::string filename;
    // 目录项引用的对象编号，清零后摘名结束即跳过 inode 清理。
    uint64_t ino = 0;
    // RMDIR 探测首个子项期间持有的枚举游标。
    void *list_handle = NULL;
    // 前两个字符串用于核对子项前缀，后两个保留目录项和属性的原始值。
    std::string prefix, list_key, direntry_text, ientry_text;
    // 目录项给出对象编号，inode 属性决定类型、链接数和存储方式。
    json11::Json direntry, ientry;
    // 保存属性映射出的 NFS 文件类型，未知类型为负一。
    int type = 0;
    // 默认执行 REMOVE，RMDIR 入口置位后只接受目录并检查子项。
    bool is_rmdir = false;
    // 本实现未读写此标志，是否删除数据由类型、链接数和共享编号决定。
    bool rm_data = false;
    // 目录项比较冲突后关闭缓存，重新确认名字指向的对象。
    bool allow_cache = true;
    // res 保存当前主结果，res2 单独保存恢复目录项的结果。
    int res = 0, res2 = 0;
    // 由各入口提供对应的协议回复函数，执行时一并释放删除状态。
    std::function<void(int)> cb;
};

// 先按条件摘除名字，再检查目录内容、调整链接数并按存储方式清理数据。
static void nfs_kv_continue_delete(kv_del_state *st, int state)
{
    // Overall algorithm:
    // 1) Get inode attributes and check that it's not a directory (REMOVE)
    // 2) Get inode attributes and check that it is a directory (RMDIR)
    // 3) Delete direntry with CAS
    // 4) Check that the directory didn't contain files (RMDIR) and restore it if it did
    // 5) Reduce inode refcount by 1 or delete inode
    // 6) If regular file and inode is deleted: delete data
    // 初次请求从父目录下查找目标名字开始。
    if (state == 0)      {}
    // 目录项已经读回，准备解析目标编号。
    else if (state == 1) goto resume_1;
    // inode 查询结束后处理缺失、类型和权限。
    else if (state == 2) goto resume_2;
    // 摘名完成后决定重试、探测子项或清理 inode。
    else if (state == 3) goto resume_3;
    // 首个枚举结果已返回，判断被摘名的目录是否为空。
    else if (state == 4) goto resume_4;
    // 恢复原名的尝试已结束，按原枚举结果报告失败。
    else if (state == 5) goto resume_5;
    // 减少链接数和删除属性键共用这个完成点。
    else if (state == 6) goto resume_6;
    // 独占文件数据的清理任务已完成，可以回复调用者。
    else if (state == 7) goto resume_7;
    // 父目录权限检查结束后再决定是否摘名。
    else if (state == 8) goto resume_8;
    else
    {
        fprintf(stderr, "BUG: invalid state in nfs_kv_continue_delete()");
        // 无法判断未知阶段对应的修改进度，终止进程。
        abort();
    }
resume_0:
    // 根据父目录编号和名字读取当前映射，冲突重试时重新定位对象。
    st->self->parent->db->get(kv_direntry_key(st->dir_ino, st->filename), [st](int res, const std::string & value)
    {
        // 保存查名结果，区分名字不存在与后续 inode 缺失。
        st->res = res;
        // 目录项原文同时用于删除比较和非空目录恢复。
        st->direntry_text = value;
        // 查询回调把本轮映射交给解析阶段。
        nfs_kv_continue_delete(st, 1);
    }, st->allow_cache);
    return;
resume_1:
    // 初次查名失败即返回，名字缺失也不继续查询属性。
    if (st->res < 0)
    {
        // 移出完成函数，允许它在调用期间销毁删除状态。
        auto cb = std::move(st->cb);
        // 将目录项读取错误传回对应的 REMOVE 或 RMDIR 入口。
        cb(st->res);
        return;
    }
    {
        std::string err;
        // 解析目录项以取得名字实际引用的 inode 编号。
        st->direntry = json11::Json::parse(st->direntry_text, err);
        // 解析失败只记录异常，仍会用现有 ino 查询属性，重试时它可能来自前一轮。
        if (err != "")
        {
            fprintf(stderr, "Invalid JSON in direntry %s = %s: %s, deleting\n",
                kv_direntry_key(st->dir_ino, st->filename).c_str(), st->direntry_text.c_str(), err.c_str());
            // Just delete direntry and skip inode
        }
        else
        {
            // 解析成功才用本轮目录项里的编号替换当前目标。
            st->ino = st->direntry["ino"].uint64_value();
        }
    }
    // Get inode
    // 直接读取属性键，保留缺失和损坏两种情况各自的删除策略。
    st->self->parent->db->get(kv_inode_key(st->ino), [st](int res, const std::string & value)
    {
        // 记录属性键读取结果，缺失的引用允许进入后续检查。
        st->res = res;
        // 保存原始属性文本，稍后减计数或删除时据此比较。
        st->ientry_text = value;
        // 属性读取结束后才判断删除请求是否匹配对象类型。
        nfs_kv_continue_delete(st, 2);
    }, st->allow_cache);
    return;
resume_2:
    // 属性读取失败时先区分悬空引用和真正的读取故障。
    if (st->res < 0)
    {
        // inode 键缺失时仍尝试处理遗留的目录项。
        if (st->res == -ENOENT)
        {
            // Just delete direntry and skip inode
            fprintf(stderr, "direntry %s references a non-existing inode %ju, deleting\n",
                kv_direntry_key(st->dir_ino, st->filename).c_str(), st->ino);
            // 标记没有可清理的 inode，后面仍须通过类型和权限检查。
            st->ino = 0;
        }
        // 其他错误无法确认对象状态，保留目录项不动。
        else
        {
            fprintf(stderr, "error reading inode %s: %s (code %d)\n",
                kv_inode_key(st->ino).c_str(), strerror(-st->res), st->res);
            auto cb = std::move(st->cb);
            // 把无法读取 inode 的原因交给协议回复函数。
            cb(st->res);
            return;
        }
    }
    else
    {
        std::string err;
        // 解析完整属性以确定文件类型、所有者和剩余链接数。
        st->ientry = json11::Json::parse(st->ientry_text, err);
        // 属性格式异常只告警，后续空类型会按普通文件映射。
        if (err != "")
        {
            fprintf(stderr, "Invalid JSON in inode %s = %s: %s, treating as a regular file\n",
                kv_inode_key(st->ino).c_str(), st->ientry_text.c_str(), err.c_str());
        }
    }
    // (1-2) Check type
    // 用 inode 属性判定类型，空类型映射为普通文件，未知类型映射为负一。
    st->type = kv_map_type(st->ientry["type"].string_value());
    // 拒绝未知类型，也拒绝用 REMOVE 删目录或用 RMDIR 删非目录。
    if (st->type == -1 || st->is_rmdir != (st->type == NF3DIR))
    {
        auto cb = std::move(st->cb);
        // 错误码由请求种类决定，RMDIR 报非目录，REMOVE 报是目录。
        cb(st->is_rmdir ? -ENOTDIR : -EISDIR);
        return;
    }
    // 未启用权限控制时跳过额外的父目录属性查询。
    if (st->self->parent->enforce_perms)
    {
        // Check directory permission
        // 读取父目录属性，删除名字的权限在其所在目录上判断。
        kv_read_inode(st->self->parent, st->dir_ino, [st](int res, const std::string & value, json11::Json attrs)
        {
            // 父目录读取失败优先返回，非目录句柄也不能用于摘名。
            st->res = (res != 0 ? res : (attrs["type"].string_value() != "dir" ? -ENOTDIR :
                (st->self->parent->enforce_perms && (
                    // 常规 DELETE 检查未通过时才需要判断下面的所有者例外。
                    !kv_is_accessible(st->rop->auth_sys, attrs, ACCESS3_DELETE) &&
                    // 例外要求父目录设置粘滞位且调用者拥有被删除的对象。
                    (!(attrs["mode"].uint64_value() & 01000 /* directory sticky bit */) ||
                        st->ientry["uid"].uint64_value() != st->rop->auth_sys.uid)
                ) ? -EACCES : 0)));
            // 权限结论准备好后恢复到删除目录项之前。
            nfs_kv_continue_delete(st, 8);
        }, st->allow_cache);
        return;
resume_8:
        // 父目录检查失败时尚未摘除名字。
        if (st->res < 0)
        {
            auto cb = std::move(st->cb);
            // 保留检查产生的读取、类型或访问错误。
            cb(st->res);
            return;
        }
    }
    // (3) Delete direntry with CAS
    // 先尝试删除名字映射，目录是否为空要到摘名之后才检查。
    st->self->parent->db->del(kv_direntry_key(st->dir_ino, st->filename), [st](int res)
    {
        // 保存目录项删除结果，后续据此判断是否重新查名。
        st->res = res;
        // 删除回调返回后才可以继续清理对应对象。
        nfs_kv_continue_delete(st, 3);
    }, [st](int res, const std::string & value)
    {
        // 比较当前目录项原文，防止摘除查询之后被替换的映射。
        return value == st->direntry_text;
    });
    return;
resume_3:
    // 名字指向发生竞争时，原先的类型和权限判断也需要重新执行。
    if (st->res == -EAGAIN)
    {
        // CAS failure, restart from the beginning
        // 关闭目录项、目标属性和父目录查询使用的缓存。
        st->allow_cache = false;
        // 回到查名阶段，按当前映射重新确定要删除的对象。
        goto resume_0;
    }
    // 摘名时的 ENOENT 允许继续，其他负错误码停止清理。
    else if (st->res < 0 && st->res != -ENOENT)
    {
        fprintf(stderr, "failed to remove direntry %s: %s (code %d)\n",
            kv_direntry_key(st->dir_ino, st->filename).c_str(), strerror(-st->res), st->res);
        auto cb = std::move(st->cb);
        // 目录项删除失败时不再减少 inode 的链接数。
        cb(st->res);
        return;
    }
    // 编号为零表示无需再处理属性键或文件数据。
    if (!st->ino)
    {
        // direntry contained invalid JSON and was deleted, finish
        auto cb = std::move(st->cb);
        // 仅清理名字的路径直接成功，不经过末尾的父目录时间登记。
        cb(0);
        return;
    }
    // 仅 RMDIR 在摘名之后探测该目录下是否还留有子项。
    if (st->is_rmdir)
    {
        // (4) Check if the directory actually is not empty
        // 用被删目录自身的 inode 编号限定子项键的枚举区间。
        st->list_handle = st->self->parent->db->list_start(kv_direntry_key(st->ino, ""), kv_prefix_end(kv_direntry_key(st->ino, "")));
        // 只请求首个键，发现一个子项就足以拒绝删除目录。
        st->self->parent->db->list_next(st->list_handle, [st](int res, const std::string & key, const std::string & value)
        {
            // 保留枚举状态，若要恢复原名还需据此选择最终错误。
            st->res = res;
            // 复制返回键，关闭游标后仍可检查它是否属于该目录。
            st->list_key = key;
            // 不再取下一项，先释放这次枚举的资源。
            st->self->parent->db->list_close(st->list_handle);
            // 由首项结果决定继续删除还是还原名字。
            nfs_kv_continue_delete(st, 4);
        });
        return;
resume_4:
        // 重新构造目录前缀，核对枚举返回键的归属。
        st->prefix = kv_direntry_key(st->ino, "");
        // 枚举结束，或成功取得的键已超出本目录前缀，都按空目录处理。
        if (st->res == -ENOENT || (st->res >= 0 &&
            // 比前缀短或开头不匹配的键不属于该目录。
            (st->list_key.size() < st->prefix.size() || st->list_key.substr(0, st->prefix.size()) != st->prefix)))
        {
            // OK, directory is empty
        }
        // 发现子项或枚举出错时，先尝试把已经摘掉的名字放回去。
        else
        {
            // Not OK, restore direntry
            // 写回摘名前保存的原始目录项，保留原 inode 引用。
            st->self->parent->db->set(kv_direntry_key(st->dir_ino, st->filename), st->direntry_text, [st](int res)
            {
                // 恢复结果另存，不能覆盖引发恢复的枚举结果。
                st->res2 = res;
                // 等恢复尝试完成后再向客户端报告删除失败。
                nfs_kv_continue_delete(st, 5);
            }, [](int res, const std::string & value)
            {
                // 只有原名仍然空闲才允许恢复，避免覆盖并发创建的对象。
                return res == -ENOENT;
            });
            return;
resume_5:
            // 恢复失败可能使目录失去名字，此处只告警，不再次覆盖。
            if (st->res2 < 0)
            {
                fprintf(stderr, "failed to restore direntry %s (%s): %s (code %d)",
                    kv_direntry_key(st->dir_ino, st->filename).c_str(), st->direntry_text.c_str(), strerror(-st->res2), st->res2);
                fprintf(stderr, " - inode %ju may be left as garbage\n", st->ino);
            }
            // 单独记录枚举本身的错误，区别于正常找到子项。
            if (st->res < 0)
            {
                fprintf(stderr, "failed to list entries from %s: %s (code %d)\n",
                    kv_direntry_key(st->ino, "").c_str(), strerror(-st->res), st->res);
            }
            auto cb = std::move(st->cb);
            // 优先返回枚举错误，确实发现子项则返回目录非空。
            cb(st->res < 0 ? st->res : -ENOTEMPTY);
            return;
        }
    }
    // (5) Reduce inode refcount by 1 or delete inode
    // 还有其他名字引用该对象时只减链接数，保留属性和数据。
    if (st->ientry["nlink"].uint64_value() > 1)
    {
        // 从刚读到的属性复制一份待写值，保持其他字段不变。
        auto copy = st->ientry.object_items();
        // 扣除刚摘除的这一个名称引用。
        copy["nlink"] = st->ientry["nlink"].uint64_value()-1;
        // 更新链接关系发生变化的时间。
        copy["ctime"] = nfstime_now_str();
        // 条件写回减计数后的 inode 属性，避免覆盖并发更新。
        st->self->parent->kvfs->write_inode(st->ino, copy, false, [st](int res)
        {
            // 保存减计数结果，与删除属性键共用后续错误判断。
            st->res = res;
            nfs_kv_continue_delete(st, 6);
        }, [st](int res, const std::string & old_value)
        {
            // 只有旧属性文本与读取快照一致才能覆盖。
            return old_value == st->ientry_text;
        });
    }
    // 链接数缺失、为零或为一时按最后一个名字被移除处理。
    else
    {
        // 在删除属性键之前撤销队列中尚未执行的本对象时间更新。
        st->self->parent->kvfs->touch_queue.erase(st->ino);
        // 先条件删除 inode 属性，数据清理要等删除结果返回。
        st->self->parent->db->del(kv_inode_key(st->ino), [st](int res)
        {
            // 记录属性删除结果，失败时不能继续清除独占数据。
            st->res = res;
            nfs_kv_continue_delete(st, 6);
        }, [st](int res, const std::string & old_value)
        {
            // 用读取原文检测新链接或其他并发属性变化。
            return old_value == st->ientry_text;
        });
    }
    // 等减计数或删属性的回调恢复到同一个完成点。
    return;
resume_6:
    // 属性操作报错即结束，本次请求不再尝试清理文件数据。
    if (st->res < 0)
    {
        // Assume EAGAIN is OK, maybe someone created a hard link in the meantime
        auto cb = std::move(st->cb);
        // 此阶段把比较冲突视为成功，不重读计数，也不进入父目录时间登记。
        cb(st->res == -EAGAIN ? 0 : st->res);
        return;
    }
    // (6) If regular file and inode is deleted: delete data
    // 仅普通文件或零类型且原链接数不超过一时，继续处理文件占用的数据。
    if ((!st->type || st->type == NF3REG) && st->ientry["nlink"].uint64_value() <= 1)
    {
        // 没有共享 inode 编号时，文件数据由本对象独占。
        if (!st->ientry["shared_ino"].uint64_value())
        {
            // Remove data
            // 将独占数据删除任务注册到事件循环，完成后再回复客户端。
            st->self->parent->cmd->loop_and_wait(st->self->parent->cmd->start_rm_data(json11::Json::object {
                // 从完整 inode 中取出池内编号传给清理接口。
                { "inode", INODE_NO_POOL(st->ino) },
                // 存储池编号单独传递，定位本次要清理的数据。
                { "pool", (uint64_t)INODE_POOL(st->ino) },
            }), [st](const cli_result_t & r)
            {
                // 清理任务的非零结果会记录并继续向上返回。
                if (r.err)
                {
                    fprintf(stderr, "Failed to remove inode %jx data: %s (code %d)\n",
                        st->ino, r.text.c_str(), r.err);
                }
                // 保留任务返回的原始错误码，交由协议层统一映射。
                st->res = r.err;
                // 清理任务结束后才进入独占文件的回复路径。
                nfs_kv_continue_delete(st, 7);
            });
            return;
resume_7:
            // 数据清理成功才将父目录加入时间更新队列。
            if (!st->res)
            {
                // 后续批处理负责写回父目录的修改时间和变更时间。
                st->self->parent->kvfs->touch_queue.insert(st->dir_ino);
            }
            // 取出完成函数后即可在回调中释放本次删除状态。
            auto cb = std::move(st->cb);
            // 即使名字和属性已经删除，数据清理错误仍会返回客户端。
            cb(st->res);
            return;
        }
        // 共享卷内还有其他文件，不能对整个卷执行数据删除。
        else
        {
            // Record removed part of the shared inode as obsolete in statistics
            // 按共享卷编号累加失效的分配字节数，后续批量写入卷的 removed 统计。
            st->self->parent->kvfs->volume_removed[st->ientry["shared_ino"].uint64_value()] += st->ientry["shared_alloc"].uint64_value();
        }
    }
    // 无须等待独占数据清理的路径在这里统一登记目录变化。
    if (!st->res)
    {
        // 将父目录编号加入去重集合，时间写回独立于本次回复。
        st->self->parent->kvfs->touch_queue.insert(st->dir_ino);
    }
    // 移出最后的完成函数，调用后删除状态不再可用。
    auto cb = std::move(st->cb);
    // 减计数、空目录删除或共享空间记账路径至此按成功结束。
    cb(0);
}

// 接收 NFSv3 REMOVE，按父目录和名字启动非目录对象的删除。
int kv_nfs3_remove_proc(void *opaque, rpc_op_t *rop)
{
    // 保留默认的非目录删除模式，供共用状态机检查对象类型。
    kv_del_state *st = new kv_del_state;
    // 从分派时传入的连接取得当前键值文件系统。
    st->self = (nfs_client_t*)opaque;
    // 保存认证上下文及异步回复需要的原 RPC。
    st->rop = rop;
    // 预取 REMOVE 回复缓冲，供无效句柄路径直接应答。
    REMOVE3res *reply = (REMOVE3res*)rop->reply;
    // 从已解码的 object 参数取得父目录句柄和名字。
    REMOVE3args *args = (REMOVE3args*)rop->request;
    // 解析的是父目录编号，目标 inode 需从目录项中再查。
    st->dir_ino = kv_fh_inode(args->object.dir);
    // 保存待摘除的名字，供后续查找和条件删除使用。
    st->filename = args->object.name;
    if (st->self->parent->trace)
        fprintf(stderr, "[%d] REMOVE %ju/%s\n", st->self->nfs_fd, st->dir_ino, st->filename.c_str());
    // 入口只拒绝无法解析的父目录编号，未另行判空文件名。
    if (!st->dir_ino)
    {
        // 无有效父目录时直接返回 NFS 参数错误。
        *reply = (REMOVE3res){ .status = NFS3ERR_INVAL };
        // 参数错误回复排队后无需保留删除状态。
        rpc_queue_reply(rop);
        delete st;
        // 同步拒绝，无需让 RPC 层继续保留输入引用。
        return 0;
    }
    // 为共用删除流程安装 REMOVE 专用的最终回复函数。
    st->cb = [st](int res)
    {
        *((REMOVE3res*)st->rop->reply) = (REMOVE3res){
            // 将键值操作或数据清理的结果转换为 NFSv3 状态。
            .status = vitastor_nfs_map_err(res),
        };
        // 编码并交付 REMOVE 回复，网络发送由 RPC 层完成。
        rpc_queue_reply(st->rop);
        // 所有需要等待的删除回调已经结束，释放本次状态。
        delete st;
    };
    // 从读取目录项开始，后续类型检查会拒绝目录。
    nfs_kv_continue_delete(st, 0);
    // 告知分派层异步请求仍引用原输入缓冲。
    return 1;
}

// 接收 NFSv3 RMDIR，在共用删除流程中启用目录类型检查和空目录探测。
int kv_nfs3_rmdir_proc(void *opaque, rpc_op_t *rop)
{
    // 为可能跨越摘名、枚举和恢复的目录删除分配状态。
    kv_del_state *st = new kv_del_state;
    // 保留当前连接以访问目录所在的键值库。
    st->self = (nfs_client_t*)opaque;
    // 后续权限检查和 RMDIR 回复使用同一 RPC 上下文。
    st->rop = rop;
    // 解码后的 object 给出待删除目录所在的位置。
    RMDIR3args *args = (RMDIR3args*)rop->request;
    // 取得 RMDIR 的回复缓冲，供同步错误路径使用。
    RMDIR3res *reply = (RMDIR3res*)rop->reply;
    // 父目录编号定位待摘除的名字，子目录编号稍后从映射中取得。
    st->dir_ino = kv_fh_inode(args->object.dir);
    // 保存子目录名字，若发现非空还要按原名恢复。
    st->filename = args->object.name;
    // 切换到目录模式，要求对象为目录并在摘名后探测子项。
    st->is_rmdir = true;
    if (st->self->parent->trace)
        fprintf(stderr, "[%d] RMDIR %ju/%s\n", st->self->nfs_fd, st->dir_ino, st->filename.c_str());
    // 仅父目录编号为零时在入口拒绝，名字留给键值查找。
    if (!st->dir_ino)
    {
        // 无法定位父目录时以无效参数状态应答。
        *reply = (RMDIR3res){ .status = NFS3ERR_INVAL };
        // 把错误回复交给发送路径，不启动目录枚举。
        rpc_queue_reply(rop);
        // 此时没有在途回调，可以立即回收删除状态。
        delete st;
        // 同步错误路径不再持有输入缓冲引用。
        return 0;
    }
    // 共用状态机完成后由此函数生成 RMDIR 专用回复。
    st->cb = [st](int res)
    {
        *((RMDIR3res*)st->rop->reply) = (RMDIR3res){
            // 将目录非空、枚举错误或成功结果映射到协议状态。
            .status = vitastor_nfs_map_err(res),
        };
        // 排队发送 RMDIR 结果，恢复分支也在尝试结束后走到这里。
        rpc_queue_reply(st->rop);
        // 回复已经编码，释放保存的原目录项和枚举结果。
        delete st;
    };
    // 从查找待删除目录的名字开始执行目录模式的状态机。
    nfs_kv_continue_delete(st, 0);
    // 请求转入异步处理，通知 RPC 层保留输入引用。
    return 1;
}
