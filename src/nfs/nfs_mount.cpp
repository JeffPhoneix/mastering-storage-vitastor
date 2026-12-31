// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// NFS proxy - common NULL, ACCESS, COMMIT, DUMP, EXPORT, MNT, UMNT, UMNTALL

#include <sys/time.h>

#include "nfs_proxy.h"
#include "proto/nfs.h"

// 将集群操作和文件操作返回的 errno 统一转换为 NFSv3 状态码。
nfsstat3 vitastor_nfs_map_err(int err)
{
    // 调用方既可能传入负的操作返回值，也可能已将错误转成正数。
    if (err < 0)
    {
        // 统一使用正的 errno 与下方系统错误常量比较。
        err = -err;
    }
    // 参数无效时让客户端区分请求错误与后端读写故障。
    return (err == EINVAL ? NFS3ERR_INVAL
        // 名称查找失败时告知客户端目标不存在。
        : (err == ENOENT ? NFS3ERR_NOENT
        // 将访问被拒绝保留为权限错误。
        : (err == EACCES ? NFS3ERR_ACCES
        // 空间耗尽时让写入方得到明确的容量错误。
        : (err == ENOSPC ? NFS3ERR_NOSPC
        // 创建时名称已被占用，向客户端返回目标已存在。
        : (err == EEXIST ? NFS3ERR_EXIST
        // 要求普通文件的操作遇到了目录。
        : (err == EISDIR ? NFS3ERR_ISDIR
        // 需要目录的路径分量实际指向非目录对象。
        : (err == ENOTDIR ? NFS3ERR_NOTDIR
        // 删除非空目录失败时保留目录仍有子项这一原因。
        : (err == ENOTEMPTY ? NFS3ERR_NOTEMPTY
        // EIO 和其余未单列的非零错误都归入 I/O 故障，只有零表示成功。
        : (err == EIO ? NFS3ERR_IO : (err ? NFS3ERR_IO : NFS3_OK))))))))));
}

// NFSv3 和 MOUNTv3 共用这个无参数过程探测服务是否可达。
int nfs3_null_proc(void *opaque, rpc_op_t *rop)
{
    // 过程表未指定响应体编码器，只需排队发送 RPC 应答头。
    rpc_queue_reply(rop);
    // 探测请求无需保留接收缓冲区引用。
    return 0;
}

// 将客户端的 COMMIT 请求交给代理共享的集群客户端执行同步。
int nfs3_commit_proc(void *opaque, rpc_op_t *rop)
{
    // 从过程表传入的连接取得集群客户端和本次服务实例的写校验值。
    nfs_client_t *self = (nfs_client_t*)opaque;
    //COMMIT3args *args = (COMMIT3args*)rop->request;
    // 同步可能跨多轮 OSD 应答，操作对象由终态回调释放。
    cluster_op_t *op = new cluster_op_t;
    // fsync. we don't know how to fsync a single inode, so just fsync everything
    // 同步范围由集群客户端跟踪的脏写决定，不按请求的文件、偏移和长度裁剪。
    op->opcode = OSD_OP_SYNC;
    // 保留连接和原 RPC，等集群客户端结束同步或给出最终错误后再应答。
    op->callback = [self, rop](cluster_op_t *op)
    {
        // 使用原请求分配的响应区，让分发层按 COMMIT 的格式编码结果。
        COMMIT3res *reply = (COMMIT3res*)rop->reply;
        // 将同步的最终返回值写入协议状态，决定编码成功分支还是失败分支。
        *reply = (COMMIT3res){ .status = vitastor_nfs_map_err(op->retval) };
        // 填入与 WRITE 相同的 8 字节实例标识，只有成功分支会把它发给客户端。
        *(uint64_t*)reply->resok.verf = self->parent->server_id;
        // 返回值已复制到 RPC 响应区，集群操作对象可以释放。
        delete op;
        // 在同步回调内编码并排队，传输层随后负责发送和回收 RPC。
        rpc_queue_reply(rop);
    };
    // 提交前已装好回调，集群客户端没有脏 OSD 时也能直接完成。
    self->parent->cli->execute(op);
    // 通知分发层保留本次接收缓冲区引用，直到回复发送完毕。
    return 1;
}

// MNT 对已解码的目录请求统一发放代理根句柄，不按请求路径选择导出。
int mount3_mnt_proc(void *opaque, rpc_op_t *rop)
{
    nfs_client_t *self = (nfs_client_t*)opaque;
    //nfs_dirpath *args = (nfs_dirpath*)rop->request;
    if (self->parent->trace)
        fprintf(stderr, "[%d] MNT\n", self->nfs_fd);
    // 从本次 RPC 的响应区填写挂载状态、根句柄和认证方式列表。
    nfs_mountres3 *reply = (nfs_mountres3*)rop->reply;
    // 向挂载方公布的唯一认证方式是 RPC_AUTH_NONE。
    u_int flavor = RPC_AUTH_NONE;
    // 返回挂载成功，使 XDR 编码器继续输出挂载信息。
    reply->fhs_status = MNT3_OK;
    // 将固定根句柄 R 复制到请求所属的 XDR 内存，供后续根目录查询使用。
    reply->mountinfo.fhandle = xdr_copy_string(rop->xdrs, NFS_ROOT_HANDLE);
    // 认证方式数组按元素计数，此处只携带一个无符号整数。
    reply->mountinfo.auth_flavors.auth_flavors_len = 1;
    // 按整数的完整字节数复制认证值，避免响应数组指向栈上的局部变量。
    reply->mountinfo.auth_flavors.auth_flavors_val = (u_int*)xdr_copy_string(rop->xdrs, (char*)&flavor, sizeof(u_int)).data;
    // 将挂载结果交给 MOUNTv3 响应编码器并排队发送。
    rpc_queue_reply(rop);
    // 回复所需数据均由 XDR 持有，接收缓冲区无需额外引用。
    return 0;
}

// DUMP 构造一条固定的本地挂载记录，未跟踪各客户端实际执行过的 MNT。
int mount3_dump_proc(void *opaque, rpc_op_t *rop)
{
    // 通过发起查询的连接读取代理配置的导出根路径。
    nfs_client_t *self = (nfs_client_t*)opaque;
    if (self->parent->trace)
        fprintf(stderr, "[%d] DUMP\n", self->nfs_fd);
    // 挂载列表的响应区存放链表头指针。
    nfs_mountlist *reply = (nfs_mountlist*)rop->reply;
    // 为唯一的主机与目录组合分配一个挂载节点。
    *reply = (struct nfs_mountbody*)malloc_or_die(sizeof(struct nfs_mountbody));
    // 将节点登记到本次 XDR 上下文，随回复资源一起回收。
    xdr_add_malloc(rop->xdrs, *reply);
    // 主机字段固定为回环地址，不取当前连接的对端地址。
    (*reply)->ml_hostname = xdr_copy_string(rop->xdrs, "127.0.0.1");
    // 目录字段使用代理的 export_root，与 EXPORT 公布的路径一致。
    (*reply)->ml_directory = xdr_copy_string(rop->xdrs, self->parent->export_root);
    // 空后继标明挂载列表只有这一条记录。
    (*reply)->ml_next = NULL;
    // 将单节点挂载列表编码后交给传输层。
    rpc_queue_reply(rop);
    // 列表没有引用请求内容，允许接收端复用输入空间。
    return 0;
}

// UMNT 只确认指定目录的卸载通知，代理没有按目录维护的挂载记录要删除。
int mount3_umnt_proc(void *opaque, rpc_op_t *rop)
{
    //nfs_client_t *self = (nfs_client_t*)opaque;
    //nfs_dirpath *arg = (nfs_dirpath*)rop->request;
    // do nothing
    // 返回无响应体的确认，后续 DUMP 仍会构造固定记录。
    rpc_queue_reply(rop);
    // 卸载路径不再使用，无需保留接收缓冲区。
    return 0;
}

// UMNTALL 确认全部卸载通知，不改变代理的导出配置。
int mount3_umntall_proc(void *opaque, rpc_op_t *rop)
{
    // do nothing
    // 无需遍历挂载表，直接排队发送空应答。
    rpc_queue_reply(rop);
    // 该通知没有需要跨回调保留的请求数据。
    return 0;
}

// EXPORT 公布代理配置的单个导出目录及其组名列表。
int mount3_export_proc(void *opaque, rpc_op_t *rop)
{
    // 从连接所属的代理取得对外公布的导出路径。
    nfs_client_t *self = (nfs_client_t*)opaque;
    // 响应区保存导出链表的首节点地址。
    nfs_exports *reply = (nfs_exports*)rop->reply;
    // 将导出节点和唯一的组节点连续分配，整块内存只需回收一次。
    *reply = (struct nfs_exportnode*)calloc_or_die(1, sizeof(struct nfs_exportnode) + sizeof(struct nfs_groupnode));
    // 只登记分配块的起始地址，组节点随导出节点一起释放。
    xdr_add_malloc(rop->xdrs, *reply);
    // 复制 nfspath 对应的导出根路径，未配置时代理使用根目录 /。
    (*reply)->ex_dir = xdr_copy_string(rop->xdrs, self->parent->export_root);
    // 跳过一个完整的导出节点，定位紧随其后的组节点。
    (*reply)->ex_groups = (struct nfs_groupnode*)((*reply)+1);
    // 公布回环地址作为组名，MNT 处理函数并未据此筛选请求。
    (*reply)->ex_groups->gr_name = xdr_copy_string(rop->xdrs, "127.0.0.1");
    // 当前导出目录只公布一个组。
    (*reply)->ex_groups->gr_next = NULL;
    // 导出链表到此结束，没有第二个目录。
    (*reply)->ex_next = NULL;
    // 交由 XDR 依次编码导出目录和嵌套的组列表。
    rpc_queue_reply(rop);
    // 响应节点独立于输入缓冲区，分发层无需保留输入引用。
    return 0;
}
