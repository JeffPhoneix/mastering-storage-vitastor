// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// NFS proxy over VitastorKV database - CREATE, MKDIR, SYMLINK, MKNOD

#include <sys/time.h>

#include "str_util.h"
#include "nfs_proxy.h"
#include "nfs_kv.h"

// 为创建对象或共享数据卷分配带池编号的 inode，结果通过回调交付。
void allocate_new_id(nfs_proxy_t *proxy, pool_id_t pool_id, std::function<void(int res, uint64_t new_id)> cb)
{
    // 按池维护独立的预留区间和可复用编号。
    auto & idgen = proxy->kvfs->idgen[pool_id];
    // 优先使用此前清理成功后归还的编号。
    if (idgen.unallocated_ids.size())
    {
        // 从回收表末尾取出一个不含池位的编号。
        auto new_id = idgen.unallocated_ids.back();
        // 先移出回收表，避免回调重入时再次分配同一编号。
        idgen.unallocated_ids.pop_back();
        // 补齐池位后立即通知调用者分配成功。
        cb(0, INODE_WITH_POOL(pool_id, new_id));
        // 已取得回收编号，无需消耗预留区间。
        return;
    }
    // 下一编号未越过已预留的闭区间上界时可直接发放。
    else if (idgen.next_id <= idgen.allocated_id)
    {
        // 先推进游标，为后续请求保留新的起点。
        idgen.next_id++;
        // 将刚刚越过的编号与池号组合后交给调用者。
        cb(0, INODE_WITH_POOL(pool_id, idgen.next_id-1));
        // 本次分配无需访问数据库。
        return;
    }
    // FIXME: Maybe allow FS and block volumes to cohabitate in the same pool, but with different ID ranges
    // 池内编号已占满除池位以外的全部位宽时停止扩展。
    else if (idgen.next_id >= ((uint64_t)1 << (64-POOL_ID_BITS)))
    {
        // 以空间耗尽和无效编号结束分配。
        cb(-ENOSPC, 0);
        return;
    }
    // 读取该池的持久化编号上界，零号池使用不带后缀的键。
    proxy->db->get((pool_id ? "id"+std::to_string(pool_id) : "id"), [=](int res, const std::string & prev_str)
    {
        // 异步读取返回后重新取得该池的分配状态。
        auto & idgen = proxy->kvfs->idgen[pool_id];
        // 允许首次分配时计数键缺失，其他读取错误直接上报。
        if (res < 0 && res != -ENOENT)
        {
            // 读取失败时不向调用者发放编号。
            cb(res, 0);
            return;
        }
        // 把计数键的十进制文本转换为已预留的最大编号。
        uint64_t prev_val = stoull_full(prev_str);
        // 检查数据库中的上界是否已超出池内编号位宽。
        if (prev_val >= ((uint64_t)1 << (64-POOL_ID_BITS)))
        {
            // 拒绝继续从越界的计数值分配编号。
            cb(-ENOSPC, 0);
            return;
        }
        // 计数值低于本池保留范围时抬高分配起点。
        if (prev_val < idgen.min_id)
        {
            // 后续从最低保留值的下一号开始发放。
            prev_val = idgen.min_id;
        }
        // 按配置的 inode 个数计算本批预留上界。
        uint64_t new_val = prev_val + proxy->kvfs->id_alloc_batch_size;
        // 检查本批上界是否达到文件系统的编号限制。
        if (new_val >= proxy->kvfs->fs_inode_count)
        {
            // 将写回的预留上界截到文件系统允许的最大值。
            new_val = proxy->kvfs->fs_inode_count;
        }
        // 零号池首次建立计数键时同时初始化格式版本。
        if (!pool_id && res == -ENOENT)
        {
            // 单独提交版本写入，分配流程不等待其结果。
            proxy->db->set("version", "1", [](int){});
        }
        // 条件更新计数键，成功后才能使用本批编号。
        proxy->db->set((pool_id ? "id"+std::to_string(pool_id) : "id"), std::to_string(new_val), [=](int res)
        {
            // 比较失败说明本次预留未生效。
            if (res == -EAGAIN)
            {
                // CAS failure - retry
                // 重新检查本地余量并按最新计数值申请编号。
                allocate_new_id(proxy, pool_id, cb);
            }
            // 其他写入失败不进入编号竞争重试。
            else if (res < 0)
            {
                // 把预留失败及零编号传回上层。
                cb(res, 0);
            }
            else
            {
                // 更新成功后把本批剩余编号留在对应池的本地状态中。
                auto & idgen = proxy->kvfs->idgen[pool_id];
                // 首号交给当前请求，下一次从第二号开始分配。
                idgen.next_id = prev_val+2;
                // 记录本批可发放的最后一个编号。
                idgen.allocated_id = new_val;
                // 将预留区间的首号加上池位交给当前请求。
                cb(0, INODE_WITH_POOL(pool_id, prev_val+1));
            }
        // 比较回调持有计算本批上界时使用的旧计数值。
        }, [prev_val](int res, const std::string & value)
        {
            // FIXME: Allow to modify value from CAS callback? ("update" query)
            // 计数键缺失或当前值仍等于预期旧值时才允许写入。
            return res < 0 || stoull_full(value) == prev_val;
        });
    });
}

// 一次创建请求跨越权限检查、编号分配和两次键写入的共享状态。
struct kv_create_state
{
    // 保留发起请求的客户端，用于访问代理和文件系统。
    nfs_client_t *self = NULL;
    // 保留原始 RPC 操作以读取身份并构造最终应答。
    rpc_op_t *rop = NULL;
    // 仅独占创建需要比较重复请求的校验值。
    bool exclusive = false;
    // 保存客户端提供的八字节创建校验值。
    uint64_t verf = 0;
    // 父目录编号决定新名字所在的目录键空间。
    uint64_t dir_ino = 0;
    // 保存本次要加入父目录的单个名称。
    std::string filename;
    // state
    // 记录最近一次异步操作的结果，负值表示失败。
    int res = 0;
    // 普通文件使用默认数据池，其他类型使用零号池。
    pool_id_t pool_id = 0;
    // 保存新分配的完整编号，重放成功时可替换为已有编号。
    uint64_t new_id = 0;
    // 各创建入口先在可修改的对象中收集属性。
    json11::Json::object attrobj;
    // 保存补齐默认值后的属性，供写入和成功应答共用。
    json11::Json attrs;
    // 保存序列化后的目录项，供异步条件写使用。
    std::string direntry_text;
    // 非零表示发现校验值匹配的已有目录项编号。
    uint64_t dup_ino = 0;
    // 由具体 RPC 入口绑定对应的应答类型和状态清理逻辑。
    std::function<void(int res)> cb;
};

// 按异步完成阶段恢复创建流程，先建 inode 再发布名字。
static void kv_continue_create(kv_create_state *st, int state)
{
    // 首次进入时执行名称校验和属性初始化。
    if (state == 0)      {}
    // 编号竞争后可从分配阶段重新开始。
    else if (state == 1) goto resume_1;
    // 分配回调已交付编号和结果，继续判断能否写属性。
    else if (state == 2) goto resume_2;
    // 属性写入完成后判断是否可以发布目录项。
    else if (state == 3) goto resume_3;
    // 目录项条件写完成后决定是否需要撤销新 inode。
    else if (state == 4) goto resume_4;
    // 重复 inode 删除完成后决定能否归还编号。
    else if (state == 5) goto resume_5;
    // 父目录属性检查完成后继续创建或返回拒绝原因。
    else if (state == 6) goto resume_6;
    if (st->self->parent->trace)
        fprintf(stderr, "[%d] CREATE %ju/%s ATTRS %s\n", st->self->nfs_fd, st->dir_ino, st->filename.c_str(), json11::Json(st->attrobj).dump().c_str());
    // 拒绝无效父句柄、空名字及包含路径分隔符的名字。
    if (!st->dir_ino || st->filename == "" || st->filename.find("/") != std::string::npos)
    {
        // 移出完成回调，避免回调释放状态后继续访问其成员。
        auto cb = std::move(st->cb);
        // 名称无效时直接返回参数错误，不分配编号。
        cb(-EINVAL);
        return;
    }
    // 以服务器当前时间记录新对象的属性变更时间。
    st->attrobj["ctime"] = nfstime_now_str();
    // 仅在请求未提供修改时间时补默认值。
    if (st->attrobj.find("mtime") == st->attrobj.end())
        // 让初始修改时间与本次创建时间一致。
        st->attrobj["mtime"] = st->attrobj["ctime"];
    // 认证用户非零且请求未指定属主时采用调用者身份。
    if (st->rop->auth_sys.uid && st->attrobj.find("uid") == st->attrobj.end())
        // 将认证用户编号保存到 inode 属性。
        st->attrobj["uid"] = (uint64_t)st->rop->auth_sys.uid;
    // 认证组非零且请求未指定属组时采用调用者主组。
    if (st->rop->auth_sys.gid && st->attrobj.find("gid") == st->attrobj.end())
        // 将认证组编号保存到 inode 属性。
        st->attrobj["gid"] = (uint64_t)st->rop->auth_sys.gid;
    // 将已补齐的属性移入后续写入和应答共用的 JSON 值。
    st->attrs = std::move(st->attrobj);
    // 启用权限强制检查时才预先读取父目录。
    if (st->self->parent->enforce_perms)
    {
        // Check that the directory is actually a directory and is accessible
        // 允许使用旧缓存读取父目录属性以检查类型和修改权限。
        kv_read_inode(st->self->parent, st->dir_ino, [st](int res, const std::string & value, json11::Json attrs)
        {
            // 保留读取错误，读取成功却不是目录时返回非目录错误。
            st->res = res == 0 ? (attrs["type"].string_value() == "dir"
                // 使用 RPC 身份检查父目录修改权限，拒绝时返回访问错误。
                ? (kv_is_accessible(st->rop->auth_sys, attrs, ACCESS3_MODIFY) ? 0 : -EACCES) : -ENOTDIR) : res;
            // 把父目录检查结果交给第六阶段处理。
            kv_continue_create(st, 6);
        }, true/*allow_cache*/);
        // 等待读取回调恢复，避免提前申请编号。
        return;
resume_6:
        // 父目录读取、类型或权限检查失败均终止创建。
        if (st->res < 0)
        {
            // 取出对应创建操作的完成回调。
            auto cb = std::move(st->cb);
            // 向客户端传递父目录检查失败的具体原因。
            cb(st->res);
            return;
        }
    }
resume_1:
    // Generate inode ID
    // Directories and special files don't need pool
    // 依据 inode 类型决定编号是否携带数据池信息。
    st->pool_id = kv_map_type(st->attrs["type"].string_value()) == NF3REG
        // 普通文件的编号关联代理配置的默认数据池。
        ? st->self->parent->default_pool_id
        // 目录、链接和特殊节点从零号池取得编号。
        : 0;
    // 申请新编号，分配器可能直接回调也可能等待数据库。
    allocate_new_id(st->self->parent, st->pool_id, [st](int res, uint64_t new_id)
    {
        // 保存分配结果供恢复阶段检查。
        st->res = res;
        // 保留本次候选编号，随后用它构造 inode 键。
        st->new_id = new_id;
        // 从分配完成点继续执行，避免重复初始化属性。
        kv_continue_create(st, 2);
    });
    // 编号分配完成前不提交 inode 写入。
    return;
resume_2:
    // 分配失败时尚无新 inode 需要撤销。
    if (st->res < 0)
    {
        // 移出最终回调以便安全释放创建状态。
        auto cb = std::move(st->cb);
        // 将编号耗尽或数据库错误交给应答层。
        cb(st->res);
        return;
    }
    // 按候选编号条件写入完整属性，目录项尚未发布。
    st->self->parent->kvfs->write_inode(st->new_id, st->attrs, false, [st](int res)
    {
        // 记录属性写入是否成功或遇到已有编号。
        st->res = res;
        // 恢复到 inode 写入结果检查阶段。
        kv_continue_create(st, 3);
    }, [](int res, const std::string & value)
    {
        // 只有原 inode 键不存在时才允许创建，防止覆盖已有对象。
        return res == -ENOENT;
    });
    // 等待条件写完成后再决定是否建立名字映射。
    return;
resume_3:
    // 条件比较失败表示候选编号已被占用。
    if (st->res == -EAGAIN)
    {
        // Inode ID generator failure - retry
        // 保留本次属性并重新分配编号。
        goto resume_1;
    }
    // 其他 inode 写入错误不能通过更换编号解决。
    if (st->res < 0)
    {
        // 取出最终回调结束尚未发布名字的请求。
        auto cb = std::move(st->cb);
        // 向应答层传递属性写入错误。
        cb(st->res);
        return;
    }
    {
        // 用新 inode 编号构造名字指向对象的最小目录项。
        auto direntry = json11::Json::object{ { "ino", st->new_id } };
        // 只有目录需要在目录项中额外标识类型。
        if (st->attrs["type"].string_value() == "dir")
        {
            // 记录目录标记，便于后续目录操作识别子目录。
            direntry["type"] = "dir";
        }
        // 将目录项复制为 JSON 文本，此处未写入独占校验值。
        st->direntry_text = json11::Json(direntry).dump().c_str();
    }
    // Set direntry
    // 清空重复请求命中的编号，等待比较回调判定。
    st->dup_ino = 0;
    // 按父目录编号和名字条件写入映射，成功后可按名查到对象。
    st->self->parent->db->set(kv_direntry_key(st->dir_ino, st->filename), st->direntry_text, [st](int res)
    {
        // 保留发布名字的结果供冲突处理。
        st->res = res;
        // 恢复到目录项写入完成点。
        kv_continue_create(st, 4);
    }, [st](int res, const std::string & value)
    {
        // CAS compare - check that the key doesn't exist
        // 键已存在时检查旧值是否可解析及是否属于重复请求。
        if (res == 0)
        {
            // 单独保存旧目录项的 JSON 解析错误。
            std::string err;
            // 解析当前映射以取得已有编号和可能存在的校验值。
            auto direntry = json11::Json::parse(value, err);
            // 损坏的目录项允许由本次新映射覆盖。
            if (err != "")
            {
                fprintf(stderr, "Invalid JSON in direntry %s = %s: %s, overwriting\n",
                    kv_direntry_key(st->dir_ino, st->filename).c_str(), value.c_str(), err.c_str());
                // 比较回调返回允许写入，替换无法解析的旧值。
                return true;
            }
            // 独占请求仅比较目录项中的校验值，缺失时读取为零。
            if (st->exclusive && direntry["verf"].uint64_value() == st->verf)
            {
                // 记住匹配的旧编号，清理新对象后可用它应答。
                st->dup_ino = direntry["ino"].uint64_value();
                // 保留原目录项，通过条件写失败进入重复对象清理。
                return false;
            }
            // 有效的同名目录项拒绝覆盖，即使创建模式为非独占。
            return false;
        }
        // 没有读到已有目录项时允许发布新映射。
        return true;
    });
    // 等待目录项写入结果，不能先报告创建成功。
    return;
resume_4:
    // 只有目录项条件冲突才进入新 inode 的补偿删除。
    if (st->res == -EAGAIN)
    {
        // Direntry already exists
        // 删除已写入但未取得该名字的新 inode 键。
        st->self->parent->db->del(kv_inode_key(st->new_id), [st](int res)
        {
            // 保存删除结果，决定候选编号是否还能复用。
            st->res = res;
            // 从清理完成点恢复，避免再次删除。
            kv_continue_create(st, 5);
        });
        // 等删除结束后再决定最终返回的编号和状态。
        return;
resume_5:
        // 清理失败时保留未回收的编号，仍继续判定名字冲突结果。
        if (st->res < 0)
        {
            fprintf(stderr, "failed to delete duplicate inode %ju left from create %s (code %d)\n", st->new_id, strerror(-st->res), st->res);
        }
        else
        {
            // 从完整编号提取所属池，定位该池的回收表。
            auto & idgen = st->self->parent->kvfs->idgen[INODE_POOL(st->new_id)];
            // 删除成功后只归还池内编号，下一次分配时重新补池位。
            idgen.unallocated_ids.push_back(INODE_NO_POOL(st->new_id));
        }
        // 存在匹配的旧编号时将本次冲突视为独占请求重放。
        if (st->dup_ino)
        {
            // Successfully created by the previous "exclusive" request
            // 成功应答改用原对象编号，属性仍来自本次请求。
            st->new_id = st->dup_ino;
        }
        // 用重放判定结果覆盖删除结果，普通同名冲突返回已存在。
        st->res = st->dup_ino ? 0 : -EEXIST;
    }
    // 新建成功和识别出的成功重放都会安排父目录更新时间。
    if (!st->res)
    {
        // 将父目录加入去重队列，时间更新由后续批处理完成。
        st->self->parent->kvfs->touch_queue.insert(st->dir_ino);
    }
    // 移出应答回调，调用后创建状态可能已被释放。
    auto cb = std::move(st->cb);
    // 交付最终结果，其他目录项写入错误也从这里返回。
    cb(st->res);
}

// 把请求明确设置的通用属性转成 inode 使用的 JSON 字段。
static void kv_create_setattr(json11::Json::object & attrobj, sattr3 & sattr)
{
    // 仅接受带设置标志的权限模式。
    if (sattr.mode.set_it)
        // 保留客户端指定的权限位，包括显式零值。
        attrobj["mode"] = (uint64_t)sattr.mode.mode;
    // 检查请求是否指定文件属主。
    if (sattr.uid.set_it)
        // 保存显式属主，后续不再用认证身份补齐。
        attrobj["uid"] = (uint64_t)sattr.uid.uid;
    // 检查请求是否指定文件属组。
    if (sattr.gid.set_it)
        // 保存显式属组，后续不再用认证组补齐。
        attrobj["gid"] = (uint64_t)sattr.gid.gid;
    // 访问时间设置标志非零时读取请求中的时间字段。
    if (sattr.atime.set_it)
        // 将秒和纳秒转换为文件系统使用的时间文本。
        attrobj["atime"] = nfstime_to_str(sattr.atime.atime);
    // 修改时间设置标志非零时采用请求中的时间字段。
    if (sattr.mtime.set_it)
        // 保存修改时间文本，避免初始化阶段用创建时间替代。
        attrobj["mtime"] = nfstime_to_str(sattr.mtime.mtime);
}

// 按具体创建操作的应答结构统一转换结果并结束请求。
template<class T, class Tok> static void kv_create_reply(kv_create_state *st, int res)
{
    // 将 RPC 预留的应答空间解释为当前操作的结果类型。
    T *reply = (T*)st->rop->reply;
    // 负结果只需返回对应的 NFS 错误状态。
    if (res < 0)
    {
        // 将内部错误号转换为客户端可识别的协议状态。
        *reply = (T){ .status = vitastor_nfs_map_err(-res) };
    }
    else
    {
        // 成功时同时返回新对象的句柄和属性。
        *reply = (T){
            .status = NFS3_OK,
            .resok = (Tok){
                .obj = {
                    // 指明应答包含可用于后续操作的对象句柄。
                    .handle_follows = 1,
                    // 把最终编号编码为句柄并复制到本次 XDR 上下文。
                    .handle = xdr_copy_string(st->rop->xdrs, kv_fh(st->new_id)),
                },
                .obj_attributes = {
                    // 通知解码方后面附有完整对象属性。
                    .attributes_follow = 1,
                    // 用最终编号及本次保存的属性构造 NFS 文件属性。
                    .attributes = get_kv_attributes(st->self->parent, st->new_id, st->attrs),
                },
            },
        };
    }
    // 先编码应答并提交发送，再释放创建状态。
    rpc_queue_reply(st->rop);
    // 释放跨阶段保存的名字、属性和回调状态。
    delete st;
}

// 接收普通文件创建请求，按创建模式准备属性或校验值。
int kv_nfs3_create_proc(void *opaque, rpc_op_t *rop)
{
    // 为这一笔创建分配可跨异步回调存活的状态。
    kv_create_state *st = new kv_create_state;
    // 保存分派表传入的客户端连接。
    st->self = (nfs_client_t*)opaque;
    // 保留创建请求及其应答缓冲区。
    st->rop = rop;
    // 按普通文件创建参数解释已解码的请求。
    auto args = (CREATE3args*)rop->request;
    // 记录是否需要在名字冲突时识别独占请求重放。
    st->exclusive = args->how.mode == NFS_EXCLUSIVE;
    // 仅独占模式读取八字节校验值，其他模式使用零。
    st->verf = st->exclusive ? *(uint64_t*)&args->how.verf : 0;
    // 从目标位置的父目录句柄取得编号。
    st->dir_ino = kv_fh_inode(args->where.dir);
    // 复制新文件的名字供后续构造目录键。
    st->filename = args->where.name;
    // 独占模式携带校验值而非通常的初始属性。
    if (args->how.mode == NFS_EXCLUSIVE)
    {
        // 把校验值写入 inode 属性，目录项构造处没有复制该字段。
        st->attrobj["verf"] = *(uint64_t*)&args->how.verf;
    }
    // 非检查和受保护模式都从各自的属性分支取初值。
    else if (args->how.mode == NFS_UNCHECKED || args->how.mode == NFS_GUARDED)
    {
        // 根据创建模式选择请求联合体中的有效属性成员。
        auto & sattr = args->how.mode == NFS_GUARDED ? args->how.g_obj_attributes : args->how.obj_attributes;
        // 提取权限、属主、属组及时间属性。
        kv_create_setattr(st->attrobj, sattr);
        // 客户端显式指定长度时另行记录普通文件大小。
        if (sattr.size.set_it)
        {
            // 保存以字节计的初始逻辑长度。
            st->attrobj["size"] = (uint64_t)sattr.size.size;
            // 标记尚无已写入的数据，即使逻辑长度非零。
            st->attrobj["empty"] = true;
        }
    }
    // 绑定普通文件创建的成功结构和错误应答。
    st->cb = [st](int res) { kv_create_reply<CREATE3res, CREATE3resok>(st, res); };
    // 从初始阶段进入共用创建流程。
    kv_continue_create(st, 0);
    // 通知 RPC 分派层保留请求缓冲区引用。
    return 1;
}

// 接收建目录请求，并为新目录记录向上查找所需的父编号。
int kv_nfs3_mkdir_proc(void *opaque, rpc_op_t *rop)
{
    // 为目录创建保留独立的异步状态。
    kv_create_state *st = new kv_create_state;
    // 关联请求所在的客户端及其代理。
    st->self = (nfs_client_t*)opaque;
    // 保存原始操作供权限检查和应答使用。
    st->rop = rop;
    // 读取建目录请求中的目标位置及初始属性。
    auto args = (MKDIR3args*)rop->request;
    // 解析新目录所在的父目录编号。
    st->dir_ino = kv_fh_inode(args->where.dir);
    // 保留新目录名以构造父目录下的键。
    st->filename = args->where.name;
    // 标明对象为目录，使分配器选择零号池。
    st->attrobj["type"] = "dir";
    // 保存父编号，供查找和枚举父目录项时使用。
    st->attrobj["parent_ino"] = st->dir_ino;
    // 合并建目录请求指定的通用属性。
    kv_create_setattr(st->attrobj, args->attributes);
    // 绑定建目录专用的应答结构。
    st->cb = [st](int res) { kv_create_reply<MKDIR3res, MKDIR3resok>(st, res); };
    // 交给共用流程分配编号并建立父子映射。
    kv_continue_create(st, 0);
    // 要求分派层保留异步请求引用。
    return 1;
}

// 接收符号链接创建请求，将目标路径保存在链接自身的属性中。
int kv_nfs3_symlink_proc(void *opaque, rpc_op_t *rop)
{
    // 分配跨越链接创建各阶段的状态。
    kv_create_state *st = new kv_create_state;
    // 保留客户端以访问对应文件系统。
    st->self = (nfs_client_t*)opaque;
    // 保留原始 RPC 操作用于最终应答。
    st->rop = rop;
    // 读取链接所在位置、目标路径和链接属性。
    auto args = (SYMLINK3args*)rop->request;
    // 解析存放链接的目录编号。
    st->dir_ino = kv_fh_inode(args->where.dir);
    // 复制链接自身的名字作为目录键后缀。
    st->filename = args->where.name;
    // 标记链接类型，使读取链接时可以核验对象类型。
    st->attrobj["type"] = "link";
    // 原样保存目标路径，创建时不查找目标对象。
    st->attrobj["symlink"] = (std::string)args->symlink.symlink_data;
    // 提取链接自身的权限和时间等属性。
    kv_create_setattr(st->attrobj, args->symlink.symlink_attributes);
    // 绑定符号链接创建对应的应答结构。
    st->cb = [st](int res) { kv_create_reply<SYMLINK3res, SYMLINK3resok>(st, res); };
    // 进入共用创建流程写入链接属性及名字映射。
    kv_continue_create(st, 0);
    // 要求分派层保留异步请求引用。
    return 1;
}

// 接收特殊节点创建请求，按节点类型解析设备号或通用属性。
int kv_nfs3_mknod_proc(void *opaque, rpc_op_t *rop)
{
    // 为特殊节点创建分配独立状态。
    kv_create_state *st = new kv_create_state;
    // 保存发起创建的客户端连接。
    st->self = (nfs_client_t*)opaque;
    // 保留请求身份和应答空间。
    st->rop = rop;
    // 按特殊节点创建参数读取类型联合体。
    auto args = (MKNOD3args*)rop->request;
    // 解析特殊节点所在的父目录编号。
    st->dir_ino = kv_fh_inode(args->where.dir);
    // 保存待创建的节点名称。
    st->filename = args->where.name;
    // 字符设备和块设备都需要记录主次设备号。
    if (args->what.type == NF3CHR || args->what.type == NF3BLK)
    {
        // 把协议设备类型转换为 inode 中的类型文本。
        st->attrobj["type"] = (args->what.type == NF3CHR ? "chr" : "blk");
        // 将设备描述的第一部分保存为主设备号。
        st->attrobj["major"] = (uint64_t)args->what.chr_device.spec.specdata1;
        // 将设备描述的第二部分保存为次设备号。
        st->attrobj["minor"] = (uint64_t)args->what.chr_device.spec.specdata2;
        // 从设备参数中提取通用文件属性。
        kv_create_setattr(st->attrobj, args->what.chr_device.dev_attributes);
    }
    // 套接字和命名管道只需要类型及通用属性。
    else if (args->what.type == NF3SOCK || args->what.type == NF3FIFO)
    {
        // 区分套接字和命名管道的持久化类型。
        st->attrobj["type"] = (args->what.type == NF3SOCK ? "sock" : "fifo");
        // 从共用的非设备属性成员提取权限和时间。
        kv_create_setattr(st->attrobj, args->what.sock_attributes);
    }
    // 其他类型不由特殊节点创建入口处理。
    else
    {
        // 直接返回参数无效，不进入编号分配。
        *(MKNOD3res*)rop->reply = (MKNOD3res){ .status = NFS3ERR_INVAL };
        // 将拒绝应答交给 RPC 发送层。
        rpc_queue_reply(rop);
        // 释放尚未交给异步流程的创建状态。
        delete st;
        // 同步拒绝后无需保留请求缓冲区引用。
        return 0;
    }
    // 为支持的节点类型绑定特殊节点创建应答。
    st->cb = [st](int res) { kv_create_reply<MKNOD3res, MKNOD3resok>(st, res); };
    // 进入共用流程创建属性键和目录项。
    kv_continue_create(st, 0);
    // 通知分派层保留异步请求引用。
    return 1;
}
