// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// NFS proxy over VitastorKV database - LINK

#include <sys/time.h>

#include "nfs_proxy.h"
#include "nfs_kv.h"

// 一次硬链接请求跨越目录项创建、源属性更新和失败补偿三个阶段。
struct nfs_kv_link_state
{
    // 通过发起请求的连接访问代理的键值库和文件系统状态。
    nfs_client_t *self = NULL;
    // 保留原 RPC 的认证身份和回复缓冲，供异步完成时使用。
    rpc_op_t *rop = NULL;
    // 新旧名字共同引用的源 inode 编号。
    uint64_t ino = 0;
    // 新名字所在的父目录编号，决定目录项键的前缀。
    uint64_t dir_ino = 0;
    // 从 LINK 参数复制的新名字，与父目录编号共同定位目录项。
    std::string filename;
    // 保存新目录项的序列化值，补偿删除时据此辨认原写入内容。
    std::string direntry_text;
    // 源 inode 的读取原文，条件写入时用它检测并发修改。
    std::string ientry_text;
    // 先保存读出的属性，再保存增加链接数后用于写回和应答的属性。
    json11::Json ientry;
    // 置位表示新名字已经写入，重试只需刷新源 inode。
    bool retrying = false;
    // 尚未返回的属性读取次数，最后一个回调负责推进请求。
    int wait = 0;
    // res 保存主操作结果，res2 依次承接父目录检查、旧值查询和补偿结果。
    int res = 0, res2 = 0;
    // 接收零或负错误码的完成函数负责排队回复并释放请求状态。
    std::function<void(int)> cb;
};

// 按回调给出的阶段号继续创建硬链接，分开提交名字和链接计数。
static void nfs_kv_continue_link(nfs_kv_link_state *st, int state)
{
    // 1) Read the source inode
    // 2) If it's a directory - fail with -EISDIR
    // 3) Create the new direntry with the same inode reference
    // 4) Update the inode entry with refcount++
    // 5) Retry update if CAS failed but the inode exists
    // 6) Otherwise fail and remove the new direntry
    // Yeah we may leave a bad direntry if we crash
    // But the other option is to possibly leave an inode with too big refcount
    // 初次进入从读取源对象和目标父目录开始。
    if (state == 0)      {}
    // 本轮属性读取都已返回，可以合并检查结果。
    else if (state == 1) goto resume_1;
    // 新名字写入结束后再决定能否增加链接数。
    else if (state == 2) goto resume_2;
    // 根据源属性写入结果选择完成、重读或补偿。
    else if (state == 3) goto resume_3;
    // 补偿删除已经结束，仍以源属性写入错误应答。
    else if (state == 4) goto resume_4;
    else
    {
        fprintf(stderr, "BUG: invalid state in nfs_kv_continue_link()");
        // 未知阶段没有对应的回调结果，终止进程以免继续改写元数据。
        abort();
    }
resume_0:
    // Check that the source inode exists and is not a directory
    // 先设好等待次数，首次等两项，重试只等源 inode。
    st->wait = st->retrying ? 1 : 2;
    // 清掉上一轮比较结果，重试时没有父目录回调来覆盖它。
    st->res2 = 0;
    // 读取源属性及其原文，既要验证对象，也要为条件写入准备依据。
    kv_read_inode(st->self->parent, st->ino, [st](int res, const std::string & value, json11::Json attrs)
    {
        // 优先保留读取错误，读取成功也禁止为目录创建硬链接。
        st->res = (res != 0 ? res : (attrs["type"].string_value() == "dir" ? -EISDIR :
            // 启用权限检查时，调用者还须能读取源对象。
            (st->self->parent->enforce_perms && !kv_is_accessible(st->rop->auth_sys, attrs, ACCESS3_READ) ? -EACCES : 0)));
        // 后续比较使用数据库原文，避免重新序列化改变比较内容。
        st->ientry_text = value;
        // 用本轮读到的属性计算新的链接数。
        st->ientry = attrs;
        // 源读取最后完成或本轮只读源时，由这里汇合。
        if (!--st->wait)
            nfs_kv_continue_link(st, 1);
    });
    // 只有创建新名字前需要检查它所在的目录。
    if (!st->retrying)
    {
        // Check that the new directory exists
        // 独立读取目标父目录，允许它与源属性读取先后任意完成。
        kv_read_inode(st->self->parent, st->dir_ino, [st](int res, const std::string & value, json11::Json attrs)
        {
            // 父对象必须读取得到且类型为目录，否则不能在其下添加名字。
            st->res2 = (res != 0 ? res : (attrs["type"].string_value() != "dir" ? -ENOTDIR :
                // 开启权限检查时，用本次 RPC 的身份验证目录修改权。
                (st->self->parent->enforce_perms && !kv_is_accessible(st->rop->auth_sys, attrs, ACCESS3_MODIFY) ? -EACCES : 0)));
            // 若源读取已经结束，由父目录回调继续处理两项结果。
            if (!--st->wait)
                nfs_kv_continue_link(st, 1);
        });
    }
    // 后续工作交给把等待次数减至零的回调。
    return;
resume_1:
    // 任一检查失败即结束，重读源失败也从这里返回，不进入写入补偿。
    if (st->res < 0 || st->res2 < 0)
    {
        // 先移出完成函数，因为调用它会销毁持有它的状态对象。
        auto cb = std::move(st->cb);
        // 两项同时失败时优先报告源对象错误。
        cb(st->res < 0 ? st->res : st->res2);
        return;
    }
    // Write the new direntry
    // 链接数冲突后的重试沿用已经创建的名字。
    if (!st->retrying)
    {
        // 新目录项只存源 inode 编号，文件属性与数据继续共用。
        st->direntry_text = json11::Json(json11::Json::object{ { "ino", st->ino } }).dump();
        // 按目标父目录和名字提交条件写入，此时尚未增加链接数。
        st->self->parent->db->set(kv_direntry_key(st->dir_ino, st->filename),
            st->direntry_text, [st](int res)
        {
            // 保存目录项写入结果，交给第二阶段检查。
            st->res = res;
            nfs_kv_continue_link(st, 2);
        }, [](int res, const std::string & old_value)
        {
            // 比较回调只接受键不存在，避免覆盖其他名字映射。
            return res == -ENOENT;
        });
        // 等目录项写入回调后才修改源属性。
        return;
resume_2:
        // 建名失败直接上报，包括比较被拒产生的重试错误。
        if (st->res < 0)
        {
            auto cb = std::move(st->cb);
            // 源链接数尚未改动，无需执行减计数补偿。
            cb(st->res);
            return;
        }
    }
    // Increase inode refcount
    {
        // 复制整份属性，只改硬链接相关字段。
        auto new_ientry = st->ientry.object_items();
        // 取已有名称引用数，缺失字段读作零。
        auto nlink = new_ientry["nlink"].uint64_value();
        // 零代表隐含的一个已有名字，加上新名字后应记为两个。
        new_ientry["nlink"] = nlink ? nlink+1 : 2;
        // 链接数量改变需要刷新元数据变更时间。
        new_ientry["ctime"] = nfstime_now_str();
        // 保留拟写属性，成功回复可直接据此生成文件属性。
        st->ientry = new_ientry;
    }
    // 条件写回同一 inode，第三个参数为假时 RDMA 路径可缓存成功写入的属性。
    st->self->parent->kvfs->write_inode(st->ino, st->ientry, false, [st](int res)
    {
        // 写入完成码与比较时观察到的键状态分别保存。
        st->res = res;
        // 直到写回完成才判断是否需要重新计数或撤销名字。
        nfs_kv_continue_link(st, 3);
    }, [st](int res, const std::string & old_value)
    {
        // 记下比较时源键是否存在，以区分删除和内容变化。
        st->res2 = res;
        // 只允许在源属性仍与本轮读取原文一致时覆盖。
        return res == 0 && old_value == st->ientry_text;
    });
    return;
resume_3:
    // 比较时已找不到源键，不能把它当作普通的属性竞争重试。
    if (st->res2 == -ENOENT)
    {
        // 将比较失败具体化为源对象消失，转入撤销新名字的分支。
        st->res = -ENOENT;
    }
    // 源属性发生竞争时需要按最新链接数重新计算。
    if (st->res == -EAGAIN)
    {
        // Re-read inode and retry
        // 标记目录项已经写过，下一轮跳过父目录读取和建名。
        st->retrying = true;
        // 从源属性读取重新开始，不复用刚才算出的计数。
        goto resume_0;
    }
    // 无法继续写回引用数时，尝试撤销已经可见的新名字。
    if (st->res < 0)
    {
        // Maybe inode was deleted in the meantime, delete our direntry
        // 对新目录项发起条件删除，保留主错误供最终回复使用。
        st->self->parent->db->del(kv_direntry_key(st->dir_ino, st->filename), [st](int res)
        {
            // 补偿结果单独记录，避免遮蔽源属性写入失败。
            st->res2 = res;
            // 等撤销操作返回后再结束本次请求。
            nfs_kv_continue_link(st, 4);
        }, [st](int res, const std::string & old_value)
        {
            // 当前值仍是刚写入的内容才允许删除，避免摘掉已替换的名字。
            return res == 0 && old_value == st->direntry_text;
        });
        return;
resume_4:
        // 比较冲突不再追删，其他补偿错误只告警。
        if (st->res2 < 0 && st->res2 != -EAGAIN)
        {
            fprintf(stderr, "Warning: failed to delete new linked direntry %ju/%s: %s (code %d)\n",
                st->dir_ino, st->filename.c_str(), strerror(-st->res2), st->res2);
        }
    }
    // 只有创建名字和增加引用数都成功才登记目录变更。
    if (!st->res)
    {
        // 由后续批处理刷新父目录时间，本次回复不等待它。
        st->self->parent->kvfs->touch_queue.insert(st->dir_ino);
    }
    // 移出最终回调，使它能在执行期间安全释放请求状态。
    auto cb = std::move(st->cb);
    // 将主操作结果交回 LINK 的协议回复函数。
    cb(st->res);
}

// 接收 NFSv3 LINK，用已有文件句柄和目标目录下的新名字启动硬链接请求。
int kv_nfs3_link_proc(void *opaque, rpc_op_t *rop)
{
    // 为跨越多次键值回调的请求分配独立状态。
    auto st = new nfs_kv_link_state;
    // 注册过程传入的连接可找到当前代理和键值库。
    st->self = (nfs_client_t*)opaque;
    // 异步检查和回复都要使用同一份 RPC 上下文。
    st->rop = rop;
    // 从已经解码的 LINK 参数分别取得源句柄和目标名字。
    LINK3args *args = (LINK3args*)rop->request;
    // 将已有文件句柄还原为新目录项要引用的编号。
    st->ino = kv_fh_inode(args->file);
    // 目标目录句柄决定新目录项写入哪个键空间。
    st->dir_ino = kv_fh_inode(args->link.dir);
    // 复制目标名字供后续写入和可能的补偿删除共用。
    st->filename = args->link.name;
    if (st->self->parent->trace)
        fprintf(stderr, "[%d] LINK %ju -> %ju/%s\n", st->self->nfs_fd, st->ino, st->dir_ino, st->filename.c_str());
    // 任一句柄未解析出编号或新名字为空时，不发起键值访问。
    if (!st->ino || !st->dir_ino || st->filename == "")
    {
        LINK3res *reply = (LINK3res*)rop->reply;
        // 参数错误直接以 NFS 的无效参数状态应答。
        *reply = (LINK3res){ .status = NFS3ERR_INVAL };
        // 交给 RPC 发送路径后即可释放本次 LINK 状态。
        rpc_queue_reply(rop);
        delete st;
        // 同步拒绝没有后续回调，不再引用输入缓冲。
        return 0;
    }
    // 所有异步终点都由此函数构造一次回复并回收状态。
    st->cb = [st](int res)
    {
        LINK3res *reply = (LINK3res*)st->rop->reply;
        // 失败回复仅携带映射后的协议状态。
        if (res < 0)
        {
            // 把内部负错误码转换为 NFSv3 客户端可识别的状态。
            *reply = (LINK3res){ .status = vitastor_nfs_map_err(res) };
        }
        else
        {
            // 成功时附带已经增加链接数的源文件属性。
            *reply = (LINK3res){
                .status = NFS3_OK,
                .resok = (LINK3resok){
                    .file_attributes = (post_op_attr){
                        // 指示客户端继续解码操作后的文件属性。
                        .attributes_follow = 1,
                        // 从写回的属性生成 NFS 文件标识、链接数和时间等字段。
                        .attributes = get_kv_attributes(st->self->parent, st->ino, st->ientry),
                    },
                },
            };
        }
        // 编码并排队回复，实际网络发送由 RPC 层推进。
        rpc_queue_reply(st->rop);
        // 回复所需属性已复制，释放本次硬链接的临时状态。
        delete st;
    };
    // 从首次源对象和父目录检查启动状态机。
    nfs_kv_continue_link(st, 0);
    // 通知 RPC 分派层该请求仍引用输入缓冲。
    return 1;
}
