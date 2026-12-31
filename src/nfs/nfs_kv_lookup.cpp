// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// NFS proxy over VitastorKV database - LOOKUP, READLINK

#include <sys/time.h>

#include "nfs_proxy.h"
#include "nfs_kv.h"

// 将目录句柄和单个名字解析为目标对象句柄及属性。
int kv_nfs3_lookup_proc(void *opaque, rpc_op_t *rop)
{
    // 从分派上下文取出客户端，以访问代理和键值数据库。
    nfs_client_t *self = (nfs_client_t*)opaque;
    // 读取查找请求中的目录句柄及名字。
    LOOKUP3args *args = (LOOKUP3args*)rop->request;
    // 取得本次 RPC 预留的查找应答空间。
    LOOKUP3res *reply = (LOOKUP3res*)rop->reply;
    // 将目录句柄解码为用于构造目录键的 inode 编号。
    inode_t dir_ino = kv_fh_inode(args->what.dir);
    // 复制名称，供特殊名称分流和异步查询使用。
    std::string filename = args->what.name;
    if (self->parent->trace)
        fprintf(stderr, "[%d] LOOKUP %ju/%s\n", self->nfs_fd, dir_ino, filename.c_str());
    // 拒绝无法解析的目录编号或空名字。
    if (!dir_ino || filename == "")
    {
        // 在访问数据库前直接返回无效参数。
        *reply = (LOOKUP3res){ .status = NFS3ERR_INVAL };
        // 编码并提交参数错误应答。
        rpc_queue_reply(rop);
        // 同步结束，无需额外保留请求缓冲区。
        return 0;
    }
    // 当前目录名称直接指向输入句柄本身。
    if (filename == ".")
    {
        // 读取当前目录的 inode 属性，无需查找同名目录项。
        kv_read_inode(self->parent, dir_ino, [=](int res, const std::string & value, json11::Json ientry)
        {
            // 当前目录读取失败时无法构造正常属性。
            if (res < 0)
            {
                // 将 inode 读取错误映射为查找状态。
                *reply = (LOOKUP3res){ .status = vitastor_nfs_map_err(-res) };
                // 提交错误应答并结束当前回调。
                rpc_queue_reply(rop);
                return;
            }
            // 读取成功后以当前目录作为查找结果。
            *reply = (LOOKUP3res){
                .status = NFS3_OK,
                .resok = (LOOKUP3resok){
                    // 把当前目录编号重新编码为应答拥有的句柄。
                    .object = xdr_copy_string(rop->xdrs, kv_fh(dir_ino)),
                    .obj_attributes = {
                        // 声明应答附带当前对象属性。
                        .attributes_follow = 1,
                        // 将当前目录的 JSON 属性转换为 NFS 属性。
                        .attributes = get_kv_attributes(self->parent, dir_ino, ientry),
                    },
                },
            };
            // 当前目录句柄和属性备齐后提交应答。
            rpc_queue_reply(rop);
        });
        // 向分派层声明请求需要跨读取回调保留。
        return 1;
    }
    // 父目录名称通过当前目录保存的父编号解析。
    if (filename == "..")
    {
        // 先读取当前目录属性，取得创建时保存的父子关系。
        kv_read_inode(self->parent, dir_ino, [=](int res, const std::string & value, json11::Json ientry)
        {
            // 当前目录读取失败时不再尝试读取父目录。
            if (res < 0)
            {
                // 把第一次 inode 读取失败转换为协议错误。
                *reply = (LOOKUP3res){ .status = vitastor_nfs_map_err(-res) };
                // 提交错误应答并退出父目录查找。
                rpc_queue_reply(rop);
                return;
            }
            // 提取父编号，字段缺失时得到零。
            uint64_t parent_ino = ientry["parent_ino"].uint64_value();
            // 非零父编号表示需要再读取一个对象。
            if (parent_ino)
            {
                // 按父编号读取父目录自身的属性。
                kv_read_inode(self->parent, parent_ino, [=](int res, const std::string & value, json11::Json parent_ientry)
                {
                    // 已记录父编号但父对象读取失败时直接报错。
                    if (res < 0)
                    {
                        // 保留父 inode 读取失败对应的协议状态。
                        *reply = (LOOKUP3res){ .status = vitastor_nfs_map_err(-res) };
                        // 提交父目录读取错误，避免回退成当前目录。
                        rpc_queue_reply(rop);
                        return;
                    }
                    // 父目录读取成功后使用父对象构造完整结果。
                    *reply = (LOOKUP3res){
                        .status = NFS3_OK,
                        .resok = (LOOKUP3resok){
                            // 返回父目录句柄，供客户端继续向上遍历。
                            .object = xdr_copy_string(rop->xdrs, kv_fh(parent_ino)),
                            .obj_attributes = {
                                // 指明父目录属性随句柄一同返回。
                                .attributes_follow = 1,
                                // 使用父编号及父对象的属性生成结果。
                                .attributes = get_kv_attributes(self->parent, parent_ino, parent_ientry),
                            },
                        },
                    };
                    // 第二次读取完成后提交父目录查找应答。
                    rpc_queue_reply(rop);
                });
            }
            // 没有父编号时让向上查找停留在当前目录。
            else
            {
                // 复用已读到的当前目录信息构造成功应答。
                *reply = (LOOKUP3res){
                    .status = NFS3_OK,
                    .resok = (LOOKUP3resok){
                        // 返回当前目录句柄，避免产生零编号句柄。
                        .object = xdr_copy_string(rop->xdrs, kv_fh(dir_ino)),
                        .obj_attributes = {
                            // 同时返回已取得的当前目录属性。
                            .attributes_follow = 1,
                            // 以当前编号转换属性，使句柄和文件编号一致。
                            .attributes = get_kv_attributes(self->parent, dir_ino, ientry),
                        },
                    },
                };
                // 无需第二次数据库读取即可提交应答。
                rpc_queue_reply(rop);
            }
        });
        // 保留请求引用，直到父目录查找回调完成。
        return 1;
    }
    // 普通名字先按父编号和文件名读取目录项映射。
    self->parent->db->get(kv_direntry_key(dir_ino, filename), [=](int res, const std::string & value)
    {
        // 名字不存在或目录键读取失败时不再查询目标属性。
        if (res < 0)
        {
            // 把目录项读取错误转换成 NFS 状态。
            *reply = (LOOKUP3res){ .status = vitastor_nfs_map_err(-res) };
            // 提交按名查询失败的应答。
            rpc_queue_reply(rop);
            return;
        }
        // 保存目录项解析错误，以区分坏数据和键不存在。
        std::string err;
        // 解析目录项 JSON，准备从中提取目标编号。
        auto direntry = json11::Json::parse(value, err);
        // 目录项内容无法解析时不能继续按编号查找。
        if (err != "")
        {
            fprintf(stderr, "Invalid JSON in direntry %s = %s: %s\n", kv_direntry_key(dir_ino, filename).c_str(), value.c_str(), err.c_str());
            // 将损坏的目录项报告为输入输出错误。
            *reply = (LOOKUP3res){ .status = NFS3ERR_IO };
            // 提交损坏目录项的错误应答。
            rpc_queue_reply(rop);
            return;
        }
        // 从名字映射中取出目标对象的完整 inode 编号。
        uint64_t ino = direntry["ino"].uint64_value();
        // 再按目标编号读取独立存储的属性记录。
        kv_read_inode(self->parent, ino, [=](int res, const std::string & value, json11::Json ientry)
        {
            // 目录项存在而目标 inode 缺失时走占位属性分支。
            if (res == -ENOENT)
            {
                // 即使缺少属性记录，此分支仍将查找标为成功。
                *reply = (LOOKUP3res){
                    .status = NFS3_OK,
                    .resok = (LOOKUP3resok){
                        // 使用目录项保存的编号生成目标句柄。
                        .object = xdr_copy_string(rop->xdrs, kv_fh(ino)),
                        .obj_attributes = {
                            // 向客户端声明下面附有一组占位属性。
                            .attributes_follow = 1,
                            // 直接构造最小属性，未从数据库恢复实际文件信息。
                            .attributes = (fattr3){
                                // 用零类型表示这里没有取得实际对象类型。
                                .type = (ftype3)0,
                                // 占位权限固定为所有用户可读写。
                                .mode = 0666,
                                // 占位链接数固定为一。
                                .nlink = 1,
                                // 文件系统标识仍取自当前代理。
                                .fsid = self->parent->fsid,
                                // 文件编号沿用目录项中的目标编号。
                                .fileid = ino,
                            },
                        },
                    },
                };
                // 提交占位结果，不再执行后面的目标权限检查。
                rpc_queue_reply(rop);
                return;
            }
            // 其他目标 inode 读取错误仍按失败处理。
            else if (res < 0)
            {
                // 错误映射函数可直接接收负的内部错误号。
                *reply = (LOOKUP3res){ .status = vitastor_nfs_map_err(res) };
                // 提交目标属性读取失败的应答。
                rpc_queue_reply(rop);
                return;
            }
            // 启用权限检查且目标不是符号链接时，检查目标对象的查找权限。
            else if (self->parent->enforce_perms && ientry["type"] != "link" &&
                !kv_is_accessible(rop->auth_sys, ientry, ACCESS3_LOOKUP))
            {
                // 当前身份无权查找目标时返回访问被拒绝。
                *reply = (LOOKUP3res){ .status = NFS3ERR_ACCES };
                // 提交权限错误，不向客户端交付目标句柄。
                rpc_queue_reply(rop);
                return;
            }
            // 目标属性有效且通过适用的权限检查后构造成功结果。
            *reply = (LOOKUP3res){
                .status = NFS3_OK,
                .resok = (LOOKUP3resok){
                    // 将目标编号编码为后续文件操作可用的句柄。
                    .object = xdr_copy_string(rop->xdrs, kv_fh(ino)),
                    .obj_attributes = {
                        // 指明应答包含实际读取到的目标属性。
                        .attributes_follow = 1,
                        // 用目标编号及其 JSON 记录生成 NFS 文件属性。
                        .attributes = get_kv_attributes(self->parent, ino, ientry),
                    },
                },
            };
            // 目录项和目标属性均处理完成后提交应答。
            rpc_queue_reply(rop);
        });
    });
    // 普通名字查找需要跨两次读取保留原请求引用。
    return 1;
}

// 按符号链接句柄读取创建时保存的目标路径。
int kv_nfs3_readlink_proc(void *opaque, rpc_op_t *rop)
{
    // 取得客户端以访问 inode 数据及传输缓冲区。
    nfs_client_t *self = (nfs_client_t*)opaque;
    // 读取客户端提供的符号链接句柄。
    READLINK3args *args = (READLINK3args*)rop->request;
    if (self->parent->trace)
        fprintf(stderr, "[%d] READLINK %ju\n", self->nfs_fd, kv_fh_inode(args->symlink));
    // 取得读取链接操作的应答空间。
    READLINK3res *reply = (READLINK3res*)rop->reply;
    // 拒绝格式检查未通过的句柄以及根目录专用句柄。
    if (!kv_fh_valid(args->symlink) || args->symlink == NFS_ROOT_HANDLE)
    {
        // Invalid filehandle or trying to read symlink from root entry
        // 无效链接句柄直接返回参数错误。
        *reply = (READLINK3res){ .status = NFS3ERR_INVAL };
        // 提交拒绝应答，不发出 inode 查询。
        rpc_queue_reply(rop);
        // 同步拒绝后无需保留请求引用。
        return 0;
    }
    // 解码链接编号并读取其属性，不沿目标路径继续查找。
    kv_read_inode(self->parent, kv_fh_inode(args->symlink), [=](int res, const std::string & value, json11::Json attrs)
    {
        // 属性读取失败时无法取得目标路径。
        if (res < 0)
        {
            // 将 inode 读取错误映射到读取链接应答。
            *reply = (READLINK3res){ .status = vitastor_nfs_map_err(-res) };
        }
        // 句柄对应的对象必须明确标记为符号链接。
        else if (attrs["type"] != "link")
        {
            // 普通文件和目录等其他对象返回参数无效。
            *reply = (READLINK3res){ .status = NFS3ERR_INVAL };
        }
        else
        {
            // 从链接属性中取出原样保存的目标字符串。
            std::string link_target = attrs["symlink"].string_value();
            // 按目标字节数额外预留一个终止字节，缓冲区由本次 RPC 管理。
            char *cp = (char*)self->malloc_or_rdma(rop, link_target.size()+1);
            // 复制路径内容，使其在局部字符串销毁后仍可发送。
            memcpy(cp, link_target.data(), link_target.size());
            // 在实际路径末尾补零，便于按字符串使用。
            cp[link_target.size()] = 0;
            // 将已复制的目标路径装入成功应答。
            *reply = (READLINK3res){
                .status = NFS3_OK,
                .resok = (READLINK3resok){
                    // 协议长度只计算路径字节，不包含额外的终止零。
                    .data = (xdr_string_t){ link_target.size(), cp },
                },
            };
        }
        // 读取失败、类型错误和正常结果统一在这里提交应答。
        rpc_queue_reply(rop);
    });
    // 通知分派层保留请求引用供读取回调使用。
    return 1;
}
