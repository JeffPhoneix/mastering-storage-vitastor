// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// NFS proxy over VitastorKV database - SETATTR

#include <sys/time.h>

#include "nfs_proxy.h"
#include "nfs_kv.h"
#include "cli.h"

// 跨读取、比较写入和可选尾部清理保存一次属性修改的状态。
struct nfs_kv_setattr_state
{
    // 保留请求所属连接，以访问代理和文件系统状态。
    nfs_client_t *self = NULL;
    // 保留 RPC 请求、认证身份和将要填写的回复缓冲区。
    rpc_op_t *rop = NULL;
    // 保存从客户端句柄解析出的完整对象编号。
    uint64_t ino = 0;
    // 记录更新前和请求指定的字节长度，实际缩短判断直接读取属性集合。
    uint64_t old_size = 0, new_size = 0;
    // 保存客户端要求匹配的状态变更时间，空串表示未指定守卫。
    std::string expected_ctime;
    // 只收集请求明确设置的字段，冲突重读后仍可重新应用。
    json11::Json::object set_attrs;
    // 分别保存当前异步操作结果和比较阶段观察到的旧键状态。
    int res = 0, cas_res = 0;
    // 保留读取时的完整 JSON 原文，供后续逐字节比较。
    std::string ientry_text;
    // 保存本轮读取的属性快照，用于校验和判断原数据布局。
    json11::Json ientry;
    // 在旧属性副本上合并请求，供写回和成功回复共同使用。
    json11::Json::object new_attrs;
    // 最终回调负责生成协议结果、排队发送并释放请求状态。
    std::function<void(int)> cb;
};

// 按异步完成阶段推进属性修改，比较冲突时回到读取阶段。
static void nfs_kv_continue_setattr(nfs_kv_setattr_state *st, int state)
{
    // FIXME: NFS client does a lot of setattr calls, so maybe process them asynchronously
    // 首次进入时执行一次待刷新队列清理。
    if (state == 0)      {}
    // 属性读取完成后恢复权限、类型和时间守卫检查。
    else if (state == 1) goto resume_1;
    // 比较写完成后恢复冲突处理和缩短判断。
    else if (state == 2) goto resume_2;
    // 尾部数据清理结束后直接进入最终通知。
    else if (state == 3) goto resume_3;
    // 未知恢复位置不能对应任何已提交的异步操作。
    else
    {
        fprintf(stderr, "BUG: invalid state in nfs_kv_continue_setattr()");
        // 终止进程以免从错误阶段继续修改元数据。
        abort();
    }
    // 移除尚未提交的延迟时间更新，避免其随后覆盖显式设置的时间。
    st->self->parent->kvfs->touch_queue.erase(st->ino);
// 比较冲突从这里重读，不重复移除后来入队的时间更新。
resume_0:
    // 默认禁用缓存，读取用于校验和比较写入的最新属性。
    kv_read_inode(st->self->parent, st->ino, [st](int res, const std::string & value, json11::Json attrs)
    {
        // 保存读取结果，恢复后先判断是否可继续。
        st->res = res;
        // 复制数据库返回的原文，避免回调结束后引用失效。
        st->ientry_text = value;
        // 保存解析后的属性，用于权限判断和合并修改。
        st->ientry = attrs;
        // 读取结果已齐备，从第一处恢复点继续。
        nfs_kv_continue_setattr(st, 1);
    });
    // 让后续步骤由读取回调驱动，当前调用不再向下执行。
    return;
// 读取完成后依次检查错误、权限、文件类型和时间条件。
resume_1:
    // 读取失败时没有可靠的旧值可供条件更新。
    if (st->res < 0)
    {
        // 先移出完成函数，因为回调会释放整个请求状态。
        auto cb = std::move(st->cb);
        // 直接交回读取错误，不发起写入。
        cb(st->res);
        // 完成回调后不得再访问已释放的状态。
        return;
    }
    // 启用权限约束时要求当前身份对旧属性具有修改权限。
    if (st->self->parent->enforce_perms && !kv_is_accessible(st->rop->auth_sys, st->ientry, ACCESS3_MODIFY))
    {
        // 取走最终通知函数，准备结束未获授权的请求。
        auto cb = std::move(st->cb);
        // 以访问被拒绝结束，此前尚未写回属性。
        cb(-EACCES);
        // 拒绝后跳过其余守卫和数据操作。
        return;
    }
    // 显式设置长度只允许普通文件或省略类型的普通文件记录。
    if (st->ientry["type"].string_value() != "file" &&
        st->ientry["type"].string_value() != "" &&
        st->set_attrs.find("size") != st->set_attrs.end())
    {
        // 非普通对象请求改长度时直接进入失败收尾。
        auto cb = std::move(st->cb);
        // 报告参数无效，其他请求字段也不再应用。
        cb(-EINVAL);
        // 避免继续为目录或特殊节点写入文件长度。
        return;
    }
    // 客户端提供了时间守卫时才比较旧属性的变更时间。
    if (st->expected_ctime != "")
    {
        // 旧记录缺少状态变更时间时改用内容修改时间。
        auto actual_ctime = (st->ientry["ctime"].is_null() ? st->ientry["mtime"] : st->ientry["ctime"]);
        // 按保存的时间值比较，任一差异都阻止本轮写入。
        if (actual_ctime != st->expected_ctime)
        {
            // 将守卫失败结果直接交给最终回复函数。
            auto cb = std::move(st->cb);
            // 这里传出正值协议错误码，最终回调仅对负值走失败分支。
            cb(NFS3ERR_NOT_SYNC);
            // 守卫不匹配时停止，尚未生成或写入本轮新属性。
            return;
        }
    }
    // Now we can update it
    // 从本轮旧属性重新复制，保留请求未指定的字段。
    st->new_attrs = st->ientry.object_items();
    // 记录修改前的文件字节长度。
    st->old_size = st->ientry["size"].uint64_value();
    // 逐项应用入口收集的显式修改，冲突重试也重新执行这一步。
    for (auto & kv: st->set_attrs)
    {
        // 长度字段需要额外保存请求的数值。
        if (kv.first == "size")
        {
            // 读取客户端要求的新字节长度，包括显式截断到零。
            st->new_size = kv.second.uint64_value();
        }
        // 用请求值覆盖同名旧字段，其他属性保持原样。
        st->new_attrs[kv.first] = kv.second;
    }
    // 属性变更后移除原独占创建校验值。
    st->new_attrs.erase("verf");
    // 每次尝试写回都用服务器实时时钟更新状态变更时间。
    st->new_attrs["ctime"] = nfstime_now_str();
    // 提交带旧值比较的完整属性替换，成功时允许保留读取缓存。
    st->self->parent->kvfs->write_inode(st->ino, st->new_attrs, false, [st](int res)
    {
        // 记录数据库最终状态，稍后结合比较结果区分冲突和删除。
        st->res = res;
        // 写入回调从第二处恢复点继续判断是否需要清理数据。
        nfs_kv_continue_setattr(st, 2);
    // 比较函数在数据库准备替换旧值时核实当前键状态。
    }, [st](int res, const std::string & cas_value)
    {
        // 旧键存在或根键尚未建立时，还必须与读取时的原文完全一致。
        if ((res == 0 || res == -ENOENT && st->ino == KV_ROOT_INODE) && cas_value == st->ientry_text)
        {
            // 允许提交前清除本次状态中留存的比较错误。
            st->cas_res = 0;
            // 通知数据库可以用候选属性替换当前值。
            return true;
        }
        // 比较未通过时保存旧键查询结果，以区分键缺失和内容变化。
        st->cas_res = res;
        // 拒绝覆盖当前值，数据库会把比较失败交回完成函数。
        return false;
    });
    // 等待比较写完成，不提前清理文件数据。
    return;
// 先解释比较阶段的键状态，再处理数据库返回值。
resume_2:
    // 比较时原键已不存在且未获根目录例外时不再重建。
    if (st->cas_res == -ENOENT)
    {
        // 覆盖一般比较冲突结果，向上报告对象不存在。
        st->res = -ENOENT;
    }
    // 旧值发生并发变化时数据库返回可重试错误。
    if (st->res == -EAGAIN)
    {
        // Retry
        // 重读并重新校验权限、守卫和字段，避免覆盖别人刚提交的修改。
        goto resume_0;
    }
    // 其余负结果表示元数据写入未成功。
    if (st->res < 0)
    {
        fprintf(stderr, "Failed to update inode %ju: %s (code %d)\n", st->ino, strerror(-st->res), st->res);
        // 移出完成函数以便安全释放本次请求状态。
        auto cb = std::move(st->cb);
        // 把最终写入错误交给协议回复路径。
        cb(st->res);
        // 元数据失败后不执行尾部数据删除。
        return;
    }
    // 只有明确设置了更小长度且旧文件未使用共享卷时才清理尾部。
    if (!st->set_attrs["size"].is_null() &&
        st->ientry["size"].uint64_value() > st->set_attrs["size"].uint64_value() &&
        !st->ientry["shared_ino"].uint64_value())
    {
        // Delete extra data when downsizing
        // 元数据已写成，再启动数据对象删除并等待其完成回调。
        st->self->parent->cmd->loop_and_wait(st->self->parent->cmd->start_rm_data(json11::Json::object {
            // 拆出池内编号，作为删除操作的目标对象。
            { "inode", INODE_NO_POOL(st->ino) },
            // 单独传入池号，定位存放该文件数据的池。
            { "pool", (uint64_t)INODE_POOL(st->ino) },
            // 以新文件长度作为条带起始偏移的字节下界。
            { "min_offset", st->set_attrs["size"].uint64_value() },
        // 删除操作结束后通过命令结果恢复当前请求。
        }), [st](const cli_result_t & r)
        {
            // 清理失败时属性已经改变，这里只记录错误而未回滚。
            if (r.err)
            {
                fprintf(stderr, "Failed to truncate inode %ju: %s (code %d)\n",
                    st->ino, r.text.c_str(), r.err);
            }
            // 原样保存清理结果，正值错误也会进入最终回调的非负分支。
            st->res = r.err;
            // 从第三处恢复点交付清理结果，不再重复删除。
            nfs_kv_continue_setattr(st, 3);
        });
        // 让清理回调负责结束请求，避免提前或重复回复。
        return;
    }
// 无需清理的请求和已完成清理的请求在此汇合。
resume_3:
    // 先取走完成函数，使其执行期间可以释放原状态。
    auto cb = std::move(st->cb);
    // 向最终回复函数交付最后一个阶段的结果。
    cb(st->res);
}

// 解码需要修改的字段并为一次 SETATTR 建立异步状态。
int kv_nfs3_setattr_proc(void *opaque, rpc_op_t *rop)
{
    // 分配跨回调存活的状态，最终由回复路径释放。
    nfs_kv_setattr_state *st = new nfs_kv_setattr_state;
    // 记录过程表绑定的客户端连接。
    st->self = (nfs_client_t*)opaque;
    // 保存 RPC 操作对象以便回调访问认证信息和回复区。
    st->rop = rop;
    // 取得已解码的文件句柄、时间守卫和候选属性。
    auto args = (SETATTR3args*)rop->request;
    // 取得即时参数错误也能使用的回复缓冲区。
    auto reply = (SETATTR3res*)rop->reply;
    // 复制对象句柄供格式检查和编号解析。
    std::string fh = args->object;
    // 入口只检查句柄标记，解析后得到零编号会由读取函数拒绝。
    if (!kv_fh_valid(fh))
    {
        // 无法识别的句柄直接返回参数无效。
        *reply = (SETATTR3res){ .status = NFS3ERR_INVAL };
        // 同步构造并排队发送错误回复。
        rpc_queue_reply(rop);
        // 尚未启动状态机，立即释放刚分配的请求状态。
        delete st;
        // 告诉 RPC 层无需为该请求保留接收缓冲引用。
        return 0;
    }
    // 将已认可的句柄解析为后续读写使用的完整编号。
    st->ino = kv_fh_inode(fh);
    // 仅在客户端启用条件检查时保存预期变更时间。
    if (args->guard.check)
        // 将协议时间转为与数据库属性相同的十进制文本。
        st->expected_ctime = nfstime_to_str(args->guard.obj_ctime);
    // 检查长度设置标志，区分未修改和要求截断到零。
    if (args->new_attributes.size.set_it)
        // 保存请求指定的新文件字节长度。
        st->set_attrs["size"] = args->new_attributes.size.size;
    // 仅在权限字段被显式设置时覆盖旧模式。
    if (args->new_attributes.mode.set_it)
        // 把权限位作为无符号整数写入待合并属性。
        st->set_attrs["mode"] = (uint64_t)args->new_attributes.mode.mode;
    // 请求指定所有者时才修改用户编号。
    if (args->new_attributes.uid.set_it)
        // 保存新的所有者编号，未指定的字段稍后从旧值继承。
        st->set_attrs["uid"] = (uint64_t)args->new_attributes.uid.uid;
    // 请求指定所属组时才修改组编号。
    if (args->new_attributes.gid.set_it)
        // 把目标组编号保存为 JSON 整数。
        st->set_attrs["gid"] = (uint64_t)args->new_attributes.gid.gid;
    // 访问时间要求使用服务器时间时在请求入口取时。
    if (args->new_attributes.atime.set_it == SET_TO_SERVER_TIME)
        // 保存本次访问时间快照，后续冲突重试复用它。
        st->set_attrs["atime"] = nfstime_now_str();
    // 客户端显式给出访问时间时改用请求中的值。
    else if (args->new_attributes.atime.set_it == SET_TO_CLIENT_TIME)
        // 将指定访问时间编码成数据库时间文本。
        st->set_attrs["atime"] = nfstime_to_str(args->new_attributes.atime.atime);
    // 修改时间可独立选择服务器当前时间。
    if (args->new_attributes.mtime.set_it == SET_TO_SERVER_TIME)
        // 在开始异步读写前固定本次请求的修改时间。
        st->set_attrs["mtime"] = nfstime_now_str();
    // 客户端指定修改时间时保留其秒和纳秒信息。
    else if (args->new_attributes.mtime.set_it == SET_TO_CLIENT_TIME)
        // 转换为统一的时间文本，未要求修改时不增加该字段。
        st->set_attrs["mtime"] = nfstime_to_str(args->new_attributes.mtime.mtime);
    if (st->self->parent->trace)
        fprintf(stderr, "[%d] SETATTR %ju ATTRS %s\n", st->self->nfs_fd, st->ino, json11::Json(st->set_attrs).dump().c_str());
    // 安装统一完成回调，负责把状态机结果转成一次 RPC 回复。
    st->cb = [st](int res)
    {
        // 从仍由 RPC 层持有的操作对象取得结果区。
        auto reply = (SETATTR3res*)st->rop->reply;
        // 仅负值会按错误处理，正值协议错误或命令错误都会落入成功分支。
        if (res < 0)
        {
            // 失败时只构造带状态码的 SETATTR 结果。
            *reply = (SETATTR3res){
                // 把负系统错误转换成客户端可识别的 NFS 状态。
                .status = vitastor_nfs_map_err(res),
            };
        }
        // 所有非负结果均在这里构造成功回复。
        else
        {
            // 使用本次合并出的属性生成写后状态。
            *reply = (SETATTR3res){
                // 明确将协议状态设置为成功。
                .status = NFS3_OK,
                // 选择 SETATTR 成功结果结构。
                .resok = (SETATTR3resok){
                    // 填充弱缓存一致性信息，未提供修改前的快照。
                    .obj_wcc = (wcc_data){
                        // 仅附带操作后的对象属性。
                        .after = (post_op_attr){
                            // 通知编码器后续携带完整属性。
                            .attributes_follow = 1,
                            // 从候选属性生成回包字段，此处没有重新向数据库读取确认。
                            .attributes = get_kv_attributes(st->self->parent, st->ino, st->new_attrs),
                        },
                    },
                },
            };
        }
        // 先编码并排队发送回复，发送完成由 RPC 层另行跟踪。
        rpc_queue_reply(st->rop);
        // 回复已交给 RPC 层，释放本次属性修改的私有状态。
        delete st;
    };
    // 从初始阶段启动读取、比较写入和可选尾部清理。
    nfs_kv_continue_setattr(st, 0);
    // 通知 RPC 层保留请求缓冲引用，供后续阶段和回复使用。
    return 1;
}
