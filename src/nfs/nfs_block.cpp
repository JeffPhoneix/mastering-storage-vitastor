// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// NFS proxy over Vitastor block images
// Presents all images as files
// Keeps image/file list in memory and is thus unsuitable for a large number of files

#include <sys/time.h>

#include "str_util.h"

#include "nfs_proxy.h"
#include "nfs_common.h"
#include "nfs_block.h"
#include "proto/nfs.h"
#include "cli.h"

// 按 XDR 的四字节边界估算变长字段编码后的占用。
static unsigned len_pad4(unsigned len)
{
    // 长度已对齐时保持原值，否则补齐最后一个四字节单元。
    return len + (len&3 ? 4-(len&3) : 0);
}

// 把父目录句柄和单个目录项名还原为镜像命令使用的完整名称。
static std::string get_inode_name(nfs_client_t *self, diropargs3 & what)
{
    // Get name
    // 从请求取出父目录句柄，作为目录反查表的键。
    std::string dirhash = what.dir;
    // 空目录名表示从导出根开始拼接。
    std::string dir;
    // 挂载根使用专用句柄，只有下级目录需要反查路径。
    if (dirhash != NFS_ROOT_HANDLE)
    {
        // 在代理共享的目录索引中查找已知父目录。
        auto dir_it = self->parent->blockfs->dir_by_hash.find(dirhash);
        // 命中后才能使用包含导出前缀的目录全名。
        if (dir_it != self->parent->blockfs->dir_by_hash.end())
            // 保留父路径，避免下级名称重复添加导出前缀。
            dir = dir_it->second;
        else
            // 无法解析父句柄时返回空串，由各过程选择错误状态。
            return "";
    }
    // 取出客户端相对于父目录给出的名称。
    std::string name = what.name;
    // 下级目录追加分隔符和子名，根目录直接使用规范化前缀。
    return (dir.size()
        ? dir+"/"+name
        : self->parent->blockfs->name_prefix+name);
}

// 将内存中的虚拟目录记录转换为 NFS 目录属性。
static fattr3 get_dir_attributes(nfs_client_t *self, std::string dir)
{
    // 调用方须确保目录表中已有该路径，根目录以空串为键。
    auto & dinf = self->parent->blockfs->dir_info.at(dir);
    // 目录没有独立镜像，固定属性与内存记录组合成应答。
    return (fattr3){
        // 向客户端标记该对象可作为目录遍历。
        .type = NF3DIR,
        // 目录权限固定为所有者可写、其他用户可读和进入。
        .mode = 0755,
        // 固定报告一个链接，不按子目录数量累加。
        .nlink = 1,
        // 目录所有者和所属组均使用零号身份。
        .uid = 0,
        .gid = 0,
        // 目录逻辑长度和已用空间均固定报告为 4096 字节。
        .size = 4096,
        .used = 4096,
        // 虚拟目录不携带设备编号。
        .rdev = (specdata3){ 0 },
        // 同一代理导出的对象共用文件系统标识。
        .fsid = self->parent->fsid,
        // 目录文件号取自代理分配的内存编号。
        .fileid = dinf.id,
        // 访问、修改和状态变更时间均取目录记录的同一时间戳。
        .atime = (nfstime3){ .seconds = (u_int)dinf.mtime.tv_sec, .nseconds = (u_int)dinf.mtime.tv_nsec },
        .mtime = (nfstime3){ .seconds = (u_int)dinf.mtime.tv_sec, .nseconds = (u_int)dinf.mtime.tv_nsec },
        .ctime = (nfstime3){ .seconds = (u_int)dinf.mtime.tv_sec, .nseconds = (u_int)dinf.mtime.tv_nsec },
    };
}

// 把镜像配置及可用的空间统计转换为普通文件属性。
static fattr3 get_file_attributes(nfs_client_t *self, inode_t inode_num)
{
    // 按完整镜像编号取得逻辑长度，调用前需已有配置。
    auto & inode_cfg = self->parent->cli->st_cli->inode_config.at(inode_num);
    // 尚无镜像统计时把已用字节数报告为零。
    uint64_t used = 0;
    // 按镜像编号查找代理订阅的空间统计。
    auto st_it = self->parent->inode_stats.find(inode_num);
    // 只有统计已到达时才估算镜像占用。
    if (st_it != self->parent->inode_stats.end())
    {
        // 先取包含存储冗余开销的原始已用字节数。
        used = st_it->second["raw_used"].uint64_value();
        // 从镜像编号提取池号，查找该池的空间换算比例。
        auto pst_it = self->parent->pool_stats.find(INODE_POOL(inode_num));
        // 缺少池统计时沿用原始占用值。
        if (pst_it != self->parent->pool_stats.end())
        {
            // 除以原始空间与可用空间之比，折算为可用空间口径。
            used /= pst_it->second["raw_to_usable"].number_value();
        }
    }
    // 组合镜像身份、逻辑长度和估算占用供查询及目录枚举使用。
    return (fattr3){
        // 每个镜像对外表现为普通文件。
        .type = NF3REG,
        // 文件固定报告所有者可写、其他用户只读。
        .mode = 0644,
        // 镜像按单链接文件呈现。
        .nlink = 1,
        // 文件所有者和所属组均固定为零。
        .uid = 0,
        .gid = 0,
        // 逻辑文件长度直接采用镜像配置中的字节数。
        .size = inode_cfg.size,
        // 已用空间独立于逻辑长度，取前面计算的统计值。
        .used = used,
        .rdev = (specdata3){ 0 },
        // 把代理文件系统标识和镜像编号配成文件身份。
        .fsid = self->parent->fsid,
        // 使用完整镜像编号作为客户端可见的文件号。
        .fileid = inode_num,
        //.atime = (nfstime3){ .seconds = now.tv_sec, .nseconds = now.tv_nsec },
        //.mtime = (nfstime3){ .seconds = now.tv_sec, .nseconds = now.tv_nsec },
        //.ctime = (nfstime3){ .seconds = now.tv_sec, .nseconds = now.tv_nsec },
    };
}

// 按对象句柄区分虚拟目录和镜像，返回对应的 GETATTR 属性。
static int block_nfs3_getattr_proc(void *opaque, rpc_op_t *rop)
{
    // 从过程表传入的连接取得代理共享索引。
    nfs_client_t *self = (nfs_client_t*)opaque;
    // 读取待查询的对象句柄。
    GETATTR3args *args = (GETATTR3args*)rop->request;
    // 使用本次 RPC 预留的属性应答区。
    GETATTR3res *reply = (GETATTR3res*)rop->reply;
    // 先按非目录处理，只有根句柄或目录索引命中时才切换。
    bool is_dir = false;
    // 同一份句柄可依次用于目录和镜像反查。
    std::string dirhash = args->object;
    // 空路径对应初始化时创建的根目录记录。
    std::string dir;
    // 挂载根无需查哈希即可识别为目录。
    if (args->object == NFS_ROOT_HANDLE)
        is_dir = true;
    else
    {
        // 普通句柄先尝试匹配虚拟目录。
        auto dir_it = self->parent->blockfs->dir_by_hash.find(dirhash);
        // 命中目录时保留全名供属性查询。
        if (dir_it != self->parent->blockfs->dir_by_hash.end())
        {
            // 选择目录属性分支，跳过镜像查找。
            is_dir = true;
            // 取出目录表使用的完整路径键。
            dir = dir_it->second;
        }
    }
    // 根目录和下级目录共用目录属性生成流程。
    if (is_dir)
    {
        // Directory info
        // 为已识别的目录构造成功应答。
        *reply = (GETATTR3res){
            .status = NFS3_OK,
            .resok = (GETATTR3resok){
                // 按目录路径读取内存编号和时间戳。
                .obj_attributes = get_dir_attributes(self, dir),
            },
        };
    }
    else
    {
        // 以零表示尚未解析出有效镜像编号。
        uint64_t inode_num = 0;
        // 从文件句柄反查完整镜像编号。
        auto inode_num_it = self->parent->blockfs->inode_by_hash.find(dirhash);
        // 仅在索引命中时采用其编号。
        if (inode_num_it != self->parent->blockfs->inode_by_hash.end())
            inode_num = inode_num_it->second;
        // 再查当前配置，防止仅凭句柄索引返回失效镜像。
        auto inode_it = self->parent->cli->st_cli->inode_config.find(inode_num);
        // 编号非零且镜像配置仍存在时才返回文件属性。
        if (inode_num && inode_it != self->parent->cli->st_cli->inode_config.end())
        {
            // File info
            // 复用刚查到的配置读取文件长度。
            auto & inode_cfg = inode_it->second;
            // 此处单独组装 GETATTR 的普通文件结果。
            *reply = (GETATTR3res){
                .status = NFS3_OK,
                .resok = (GETATTR3resok){
                    .obj_attributes = {
                        // 镜像在属性查询中表现为普通文件。
                        .type = NF3REG,
                        // 固定返回所有者读写、组和其他用户只读的权限。
                        .mode = 0644,
                        .nlink = 1,
                        .uid = 0,
                        .gid = 0,
                        // 用镜像配置长度填入逻辑字节数。
                        .size = inode_cfg.size,
                        // 此过程也用逻辑长度报告占用，与按统计计算的属性路径不同。
                        .used = inode_cfg.size,
                        .rdev = (specdata3){ 0 },
                        // 文件系统标识取自当前代理。
                        .fsid = self->parent->fsid,
                        // 文件号取配置表中实际命中的镜像编号。
                        .fileid = inode_it->first,
                        //.atime = (nfstime3){ .seconds = now.tv_sec, .nseconds = now.tv_nsec },
                        //.mtime = (nfstime3){ .seconds = now.tv_sec, .nseconds = now.tv_nsec },
                        //.ctime = (nfstime3){ .seconds = now.tv_sec, .nseconds = now.tv_nsec },
                    },
                },
            };
        }
        else
        {
            // File not exists
            // 句柄未映射或镜像配置已消失时返回对象不存在。
            *reply = (GETATTR3res){ .status = NFS3ERR_NOENT };
        }
    }
    // 将目录、文件或错误结果统一交给 RPC 层编码。
    rpc_queue_reply(rop);
    // 本过程无需继续引用接收缓冲。
    return 0;
}

// 处理属性修改，仅将文件长度变化下发给镜像管理命令。
static int block_nfs3_setattr_proc(void *opaque, rpc_op_t *rop)
{
    // 从连接访问镜像索引和异步命令执行器。
    nfs_client_t *self = (nfs_client_t*)opaque;
    // 读取目标句柄及各属性是否需要修改的标记。
    SETATTR3args *args = (SETATTR3args*)rop->request;
    // 取得本次属性修改的应答区。
    SETATTR3res *reply = (SETATTR3res*)rop->reply;
    // 把目标句柄转换为文件索引键。
    std::string handle = args->object;
    // 先判断目标是否映射到块镜像。
    auto ino_it = self->parent->blockfs->inode_by_hash.find(handle);
    // 文件索引未命中时还要区分目录和未知对象。
    if (ino_it == self->parent->blockfs->inode_by_hash.end())
    {
        // 根句柄或已登记的目录句柄都按目录处理。
        if (handle == NFS_ROOT_HANDLE || self->parent->blockfs->dir_by_hash.find(handle) != self->parent->blockfs->dir_by_hash.end())
        {
            // 目录不接受客户端指定的新文件长度。
            if (args->new_attributes.size.set_it)
            {
                // 对目录截断或扩展请求返回对象为目录。
                *reply = (SETATTR3res){ .status = NFS3ERR_ISDIR };
            }
            else
            {
                // Silently ignore mode, uid, gid, atime, mtime changes
                // 只修改其他目录属性时回成功，内存属性保持不变。
                *reply = (SETATTR3res){ .status = NFS3_OK };
            }
        }
        else
        {
            // 既非镜像也非已知目录时返回对象不存在。
            *reply = (SETATTR3res){ .status = NFS3ERR_NOENT };
        }
        // 非文件路径在此直接提交应答。
        rpc_queue_reply(rop);
        // 不启动镜像命令，也不保留请求缓冲引用。
        return 0;
    }
    // 只有显式设置长度才需要修改镜像元数据。
    if (args->new_attributes.size.set_it)
    {
        // 按句柄对应的编号查出命令所需的镜像全名。
        auto & inode_cfg = self->parent->cli->st_cli->inode_config.at(ino_it->second);
        // 让事件循环推进镜像修改，在命令结束后回复。
        self->parent->cmd->loop_and_wait(self->parent->cmd->start_modify(json11::Json::object {
            // 按当前镜像名称定位修改目标。
            { "image", inode_cfg.name },
            // 把客户端给出的绝对文件长度以字节传入。
            { "resize", (uint64_t)args->new_attributes.size.size },
            // 允许零长度及未按 4096 字节对齐的文件长度。
            { "force_size", true },
        }), [rop](const cli_result_t & r)
        {
            // 命令完成后从原 RPC 取回应答区。
            SETATTR3res *reply = (SETATTR3res*)rop->reply;
            // 将镜像修改的错误码转换为 NFS 状态。
            *reply = (SETATTR3res){ .status = vitastor_nfs_map_err(r.err) };
            // 待命令给出最终结果后才排队发送。
            rpc_queue_reply(rop);
        });
        // 通知分派层保留异步请求的接收缓冲引用。
        return 1;
    }
    // Silently ignore mode, uid, gid, atime, mtime changes
    // 没有长度变更时直接确认，其他属性不写入镜像。
    *reply = (SETATTR3res){ .status = NFS3_OK };
    // 即时提交忽略属性修改后的成功应答。
    rpc_queue_reply(rop);
    // 同步路径无需保留接收缓冲。
    return 0;
}

// 按父目录和子名查找镜像或虚拟目录并返回可复用句柄。
static int block_nfs3_lookup_proc(void *opaque, rpc_op_t *rop)
{
    // 通过当前连接访问代理的镜像配置与目录表。
    nfs_client_t *self = (nfs_client_t*)opaque;
    // 取出父目录句柄和待查名称。
    LOOKUP3args *args = (LOOKUP3args*)rop->request;
    // 取得可同时承载对象句柄及属性的应答区。
    LOOKUP3res *reply = (LOOKUP3res*)rop->reply;
    // 先将相对名称还原为导出范围内的全名。
    std::string full_name = get_inode_name(self, args->what);
    // 仅在父目录能解析且全名非空时查找对象。
    if (full_name != "")
    {
        // 用完整名称生成与变更回调相同的固定格式句柄。
        std::string fh = "S"+base64_encode(sha256(full_name));
        // 遍历镜像配置，优先查找同名普通文件。
        for (auto & ic: self->parent->cli->st_cli->inode_config)
        {
            // 要求镜像全名完全相等，避免将路径前缀当成文件。
            if (ic.second.name == full_name)
            {
                // 找到镜像后构造成功结果，不再查同名目录。
                *reply = (LOOKUP3res){
                    .status = NFS3_OK,
                    .resok = (LOOKUP3resok){
                        // 复制句柄到本次 XDR 上下文，使其独立于局部字符串。
                        .object = xdr_copy_string(rop->xdrs, fh),
                        .obj_attributes = {
                            // 标明句柄后还附带对象属性。
                            .attributes_follow = 1,
                            // 按命中的镜像编号读取逻辑长度和空间统计。
                            .attributes = get_file_attributes(self, ic.first),
                        },
                    },
                };
                // 文件命中后立即编码并排队发送。
                rpc_queue_reply(rop);
                // 结束查找，避免再次生成目录应答。
                return 0;
            }
        }
        // 所有镜像均未命中时再按全名查虚拟目录。
        auto dir_it = self->parent->blockfs->dir_info.find(full_name);
        // 目录记录存在时可以返回相同命名规则生成的句柄。
        if (dir_it != self->parent->blockfs->dir_info.end())
        {
            // 为命中的虚拟目录组装成功结果。
            *reply = (LOOKUP3res){
                .status = NFS3_OK,
                .resok = (LOOKUP3resok){
                    // 将目录句柄复制到请求所属的编码上下文。
                    .object = xdr_copy_string(rop->xdrs, fh),
                    .obj_attributes = {
                        // 告知客户端本次查询同时提供目录属性。
                        .attributes_follow = 1,
                        // 使用目录记录中的文件号和时间戳。
                        .attributes = get_dir_attributes(self, full_name),
                    },
                },
            };
            // 提交目录查询结果并结束搜索。
            rpc_queue_reply(rop);
            return 0;
        }
    }
    // 父目录无法解析或两类对象均未命中时返回不存在。
    *reply = (LOOKUP3res){ .status = NFS3ERR_NOENT };
    // 将查找失败状态交给 RPC 层。
    rpc_queue_reply(rop);
    return 0;
}

// 对 ACCESS 查询原样确认客户端请求的访问位。
static int block_nfs3_access_proc(void *opaque, rpc_op_t *rop)
{
    //nfs_client_t *self = (nfs_client_t*)opaque;
    // 读取客户端希望检查的权限掩码。
    ACCESS3args *args = (ACCESS3args*)rop->request;
    ACCESS3res *reply = (ACCESS3res*)rop->reply;
    // 此处直接返回成功，不查镜像属性或用户身份。
    *reply = (ACCESS3res){
        .status = NFS3_OK,
        .resok = (ACCESS3resok){
            // 应答只包含本次请求列出的访问位。
            .access = args->access,
        },
    };
    // 同步发送权限查询结果。
    rpc_queue_reply(rop);
    return 0;
}

// 块镜像命名空间没有可供 READLINK 读取的链接目标。
static int block_nfs3_readlink_proc(void *opaque, rpc_op_t *rop)
{
    //nfs_client_t *self = (nfs_client_t*)opaque;
    //READLINK3args *args = (READLINK3args*)rop->request;
    // 按 READLINK 的结果类型填写协议错误。
    READLINK3res *reply = (READLINK3res*)rop->reply;
    // Not supported yet
    // 明确返回不支持读取符号链接。
    *reply = (READLINK3res){ .status = NFS3ERR_NOTSUPP };
    // 直接排队回错，无需访问镜像数据。
    rpc_queue_reply(rop);
    return 0;
}

// 将 NFS 字节范围扩成对齐的集群读，再从缓冲中截取请求区间。
static int block_nfs3_read_proc(void *opaque, rpc_op_t *rop)
{
    // 取出负责分配传输缓冲并提交集群操作的连接。
    nfs_client_t *self = (nfs_client_t*)opaque;
    // 读取文件句柄、起始字节偏移和请求字节数。
    READ3args *args = (READ3args*)rop->request;
    // 保留应答区以便预置数据视图。
    READ3res *reply = (READ3res*)rop->reply;
    // 用客户端文件句柄定位块镜像。
    std::string handle = args->file;
    // 从共享句柄索引查询镜像编号。
    auto ino_it = self->parent->blockfs->inode_by_hash.find(handle);
    // 没有镜像映射时不能发起块读。
    if (ino_it == self->parent->blockfs->inode_by_hash.end())
    {
        // 将无效文件目标报告为不存在。
        *reply = (READ3res){ .status = NFS3ERR_NOENT };
        // 在分配读缓冲前直接回错。
        rpc_queue_reply(rop);
        return 0;
    }
    // 按客户端声明的字节数检查 128 MiB 请求上限。
    if (args->count > MAX_REQUEST_SIZE)
    {
        // 超限读请求按参数无效拒绝。
        *reply = (READ3res){ .status = NFS3ERR_INVAL };
        // 不向集群提交超限范围。
        rpc_queue_reply(rop);
        return 0;
    }
    // 先以全局位图粒度作为字节对齐单位。
    uint64_t alignment = self->parent->cli->st_cli->global_bitmap_granularity;
    // 从镜像编号提取池号，查找该池的独立配置。
    auto pool_cfg = self->parent->cli->st_cli->pool_config.find(INODE_POOL(ino_it->second));
    // 池配置可用时优先使用池级粒度。
    if (pool_cfg != self->parent->cli->st_cli->pool_config.end())
    {
        // 后续起止位置均按该池位图粒度取整。
        alignment = pool_cfg->second.bitmap_granularity;
    }
    // 把起点向下移到包含首个请求字节的粒度边界。
    uint64_t aligned_offset = args->offset - (args->offset % alignment);
    // 先计算请求结束位置的下一字节偏移。
    uint64_t aligned_count = args->offset + args->count;
    // 末端不在边界上时还需覆盖最后一个完整粒度。
    if (aligned_count % alignment)
        // 向上补到下一对齐边界。
        aligned_count = aligned_count + alignment - (aligned_count % alignment);
    // 用对齐末端减去起点，得到实际集群读取字节数。
    aligned_count -= aligned_offset;
    // 为完整对齐区间分配普通或 RDMA 传输缓冲。
    void *buf = self->malloc_or_rdma(rop, aligned_count);
    // 创建独立集群操作，完成回调负责释放。
    cluster_op_t *op = new cluster_op_t;
    // 指定读取镜像数据。
    op->opcode = OSD_OP_READ;
    // 使用句柄解析出的完整镜像编号。
    op->inode = ino_it->second;
    // 集群读从向下对齐的字节偏移开始。
    op->offset = aligned_offset;
    // 读取长度包含请求两端可能多读的字节。
    op->len = aligned_count;
    // 把完整缓冲作为集群读的接收区。
    op->iov.push_back(buf, aligned_count);
    // 先准备成功应答，读失败时由回调覆盖。
    *reply = (READ3res){ .status = NFS3_OK };
    // 应答数据指针跳过多读的前缀，直接引用请求首字节。
    reply->resok.data.data = (char*)buf + args->offset - aligned_offset;
    // 只暴露客户端要求的字节数，排除对齐填充。
    reply->resok.data.size = args->count;
    // 让集群读回调决定最终状态并提交原 RPC。
    op->callback = [rop](cluster_op_t *op)
    {
        // 重新取得预置了数据指针和长度的读应答。
        READ3res *reply = (READ3res*)rop->reply;
        // 按完整对齐长度检查结果，短读也进入错误转换分支。
        if (op->retval != op->len)
        {
            // 把集群返回值取反后交给通用错误映射函数。
            *reply = (READ3res){ .status = vitastor_nfs_map_err(-op->retval) };
        }
        else
        {
            // 从原请求找回连接以判断是否采用 RDMA。
            nfs_client_t *self = (nfs_client_t*)rop->client;
            // 沿用提交前已设置的数据区间。
            auto & reply_ok = reply->resok;
            // reply_ok.data.data is already set above
            // 报告请求区间长度，不把多读字节计入结果。
            reply_ok.count = reply_ok.data.size;
            // 此处固定清除文件结束标志，未按镜像长度裁剪。
            reply_ok.eof = 0;
            // RDMA 应答额外携带文件属性以兼容客户端的数据布局。
            if (self->rdma_conn)
            {
                // FIXME Linux NFS RDMA transport has a bug - when the reply
                // doesn't contain post_op_attr, the data gets offsetted by
                // 84 bytes (size of attributes)...
                // So we have to fill it with RDMA. :-(
                // 在数据前补齐操作后的文件属性结构。
                reply_ok.file_attributes = (post_op_attr){
                    // 标记属性有效，让编码器写出完整属性。
                    .attributes_follow = 1,
                    // 按实际读取的镜像编号生成属性。
                    .attributes = get_file_attributes(self, op->inode),
                };
            }
        }
        // 结果确定后由传输层编码并排队发送。
        rpc_queue_reply(rop);
        // 只释放集群操作，读缓冲仍由 RPC 传输路径持有。
        delete op;
    };
    // 提交对齐读，数据可用性由完成回调判定。
    self->parent->cli->execute(op);
    // 要求分派层为异步读保留接收缓冲引用。
    return 1;
}

// 写入入口分别传入逻辑文件末端和实际块写范围，交由此函数协调扩容。
static void nfs_resize_write(nfs_client_t *self, rpc_op_t *rop, uint64_t inode, uint64_t new_size, uint64_t offset, uint64_t count, void *buf);

// 把 NFS 写转换为直接块写或先读后改的对齐写。
static int block_nfs3_write_proc(void *opaque, rpc_op_t *rop)
{
    // 取得共享镜像索引、集群客户端及命令执行器。
    nfs_client_t *self = (nfs_client_t*)opaque;
    // 读取目标、字节范围、稳定性要求和请求数据。
    WRITE3args *args = (WRITE3args*)rop->request;
    // 预留写入结果，后续回调可改写状态。
    WRITE3res *reply = (WRITE3res*)rop->reply;
    // 将目标文件句柄转换为查表键。
    std::string handle = args->file;
    // 按句柄解析要写入的镜像编号。
    auto ino_it = self->parent->blockfs->inode_by_hash.find(handle);
    // 未映射到镜像时拒绝写入。
    if (ino_it == self->parent->blockfs->inode_by_hash.end())
    {
        // 向客户端报告目标不存在。
        *reply = (WRITE3res){ .status = NFS3ERR_NOENT };
        // 直接回错，不进入预读或扩容。
        rpc_queue_reply(rop);
        return 0;
    }
    // 在按载荷截短前先检查声明长度是否超过 128 MiB。
    if (args->count > MAX_REQUEST_SIZE)
    {
        // 超限请求返回参数无效。
        *reply = (WRITE3res){ .status = NFS3ERR_INVAL };
        // 拒绝请求后不分配对齐缓冲。
        rpc_queue_reply(rop);
        return 0;
    }
    // 实际覆盖长度取声明字节数和载荷字节数中的较小值。
    uint64_t count = args->count > args->data.size ? args->data.size : args->count;
    // 默认按全局位图粒度判断写入对齐。
    uint64_t alignment = self->parent->cli->st_cli->global_bitmap_granularity;
    // 查找目标镜像所在存储池的粒度配置。
    auto pool_cfg = self->parent->cli->st_cli->pool_config.find(INODE_POOL(ino_it->second));
    // 池配置存在时覆盖全局默认值。
    if (pool_cfg != self->parent->cli->st_cli->pool_config.end())
    {
        // 用池级字节粒度判断是否需要预读。
        alignment = pool_cfg->second.bitmap_granularity;
    }
    // Pre-fill reply
    // 先填入拟返回的写入结果，失败时再覆盖。
    *reply = (WRITE3res){
        .status = NFS3_OK,
        .resok = (WRITE3resok){
            //.file_wcc = ...,
            // 只报告客户端提供且实际采用的数据字节数。
            .count = (unsigned)count,
        },
    };
    // 起点或实际长度任一未对齐，都先读取包含原数据的完整区间。
    if ((args->offset % alignment) != 0 || (count % alignment) != 0)
    {
        // Unaligned write, requires read-modify-write
        // 把预读起点下移到首个受影响粒度的边界。
        uint64_t aligned_offset = args->offset - (args->offset % alignment);
        // 预读末端使用声明长度，可能大于按载荷截短后的写入末端。
        uint64_t aligned_count = args->offset + args->count;
        // 若末端落在粒度内部，需要保留其后的原数据。
        if (aligned_count % alignment)
            // 把预读末端向上取整到粒度边界。
            aligned_count = aligned_count + alignment - (aligned_count % alignment);
        // 计算整段预读及后续写回共用的字节长度。
        aligned_count -= aligned_offset;
        // 分配用于保留原字节并合并新数据的缓冲。
        void *buf = malloc_or_die(aligned_count);
        // 把缓冲登记到 XDR 上下文，跨预读和写回阶段保留。
        xdr_add_malloc(rop->xdrs, buf);
        // Read
        // 为读改写的预读阶段创建集群操作。
        cluster_op_t *op = new cluster_op_t;
        // 先取回原内容，避免直接覆盖请求外的字节。
        op->opcode = OSD_OP_READ;
        // 预读与后续写回针对同一镜像。
        op->inode = ino_it->second;
        // 从向下取整后的起点读取。
        op->offset = aligned_offset;
        // 预读长度覆盖完整对齐区间。
        op->len = aligned_count;
        // 让集群把原数据写入待合并缓冲。
        op->iov.push_back(buf, aligned_count);
        // 保留连接、原请求及截短后的有效长度供预读回调使用。
        op->callback = [self, rop, count](cluster_op_t *op)
        {
            // 未读满对齐区间时不能用该缓冲覆盖镜像。
            if (op->retval != op->len)
            {
                // 预读失败仍要通过原 WRITE 应答报告。
                WRITE3res *reply = (WRITE3res*)rop->reply;
                // 用预读结果转换出的状态替换预填成功值。
                *reply = (WRITE3res){ .status = vitastor_nfs_map_err(-op->retval) };
                // 先提交失败应答，后续不再发起数据写。
                rpc_queue_reply(rop);
                // 释放本次预读操作，缓冲由 XDR 管理。
                delete op;
                // 立即结束，跳过数据合并和扩容。
                return;
            }
            // 取回刚填满的整段原数据。
            void *buf = op->iov.buf[0].iov_base;
            // 从保留的请求中取得原始偏移和数据指针。
            WRITE3args *args = (WRITE3args*)rop->request;
            // 只覆盖客户端提供的有效字节，保留前后未改部分。
            memcpy((uint8_t*)buf + args->offset - op->offset, args->data.data, count);
            // 用有效写入末端决定文件长度，用完整预读区间执行写回。
            nfs_resize_write(self, rop, op->inode, args->offset+count, op->offset, op->len, buf);
            // 后续写操作已取得缓冲指针，可以释放预读描述符。
            delete op;
        };
        // 提交预读，待回调合并数据后再写。
        self->parent->cli->execute(op);
    }
    else
    {
        // 对齐写直接借用请求载荷，逻辑末端为起点加有效长度。
        nfs_resize_write(self, rop, ino_it->second, args->offset+count, args->offset, count, args->data.data);
    }
    // 两条写路径均由后续回调应答，保留请求缓冲。
    return 1;
}

// 汇总写入结果，并按客户端的稳定性要求决定是否追加同步。
static void complete_extend_write(nfs_client_t *self, rpc_op_t *rop, inode_t inode, int res)
{
    // 从原请求取回客户端指定的稳定性级别。
    WRITE3args *args = (WRITE3args*)rop->request;
    // 沿用预填了有效写入字节数的应答。
    WRITE3res *reply = (WRITE3res*)rop->reply;
    // 仅负结果在此被视为写入或扩容错误。
    if (res < 0)
    {
        // 把负错误码转换为 NFS 状态并覆盖成功结果。
        *reply = (WRITE3res){ .status = vitastor_nfs_map_err(res) };
        // 发生错误时直接回包，不再追加同步。
        rpc_queue_reply(rop);
        // 终止本次写的稳定性处理。
        return;
    }
    // 查询该镜像的写入能否立即提交，启用客户端写回时为否。
    bool imm = self->parent->cli->get_immediate_commit(inode);
    // 要求稳定或能够立即提交时报告文件级稳定，否则报告未稳定。
    reply->resok.committed = args->stable != UNSTABLE || imm ? FILE_SYNC : UNSTABLE;
    // 写入当前服务实例标识，供客户端与后续 COMMIT 验证值比对。
    *(uint64_t*)reply->resok.verf = self->parent->server_id;
    // 客户端要求稳定且当前写不能立即提交时，必须等待额外同步。
    if (args->stable != UNSTABLE && !imm)
    {
        // Client requested a stable write. Add an fsync
        // 单独创建同步操作，原写应答暂不发送。
        auto op = new cluster_op_t;
        // 提交集群客户端级同步，此处没有指定单个镜像范围。
        op->opcode = OSD_OP_SYNC;
        // 由同步完成回调决定是否保留预填的稳定写结果。
        op->callback = [rop](cluster_op_t *op)
        {
            // 同步只有返回零才按成功处理。
            if (op->retval != 0)
            {
                // 同步失败时取回原 WRITE 应答。
                WRITE3res *reply = (WRITE3res*)rop->reply;
                // 用同步错误替换原先准备的成功状态。
                *reply = (WRITE3res){ .status = vitastor_nfs_map_err(-op->retval) };
            }
            // 同步结果已取出，释放同步操作。
            delete op;
            // 同步结束后再将最终写应答交给传输层。
            rpc_queue_reply(rop);
        };
        // 启动同步并把应答时机留给回调。
        self->parent->cli->execute(op);
    }
    else
    {
        // 允许未稳定写或已立即提交时，无需再等同步。
        rpc_queue_reply(rop);
    }
}

// 把一次扩容结果分发给同一镜像中目标长度已被覆盖的写请求。
static void complete_extend_inode(nfs_client_t *self, uint64_t inode, uint64_t new_size, int err)
{
    // 从该镜像目标长度最小的等待项开始扫描。
    auto ext_it = self->parent->blockfs->extend_writes.lower_bound((extend_size_t){ .inode = inode, .new_size = 0 });
    // 仅遍历当前镜像且所需字节数不超过本轮目标的连续记录。
    while (ext_it != self->parent->blockfs->extend_writes.end() &&
        ext_it->first.inode == inode &&
        ext_it->first.new_size <= new_size)
    {
        // 把扩容命令结果原样记入等待项，未在此转换错误符号。
        ext_it->second.resize_res = err;
        // 数据写已返回成功或负错误时，两路结果可在此汇合。
        if (ext_it->second.write_res <= 0)
        {
            // 优先报告数据写错误，否则把扩容结果交给写完成函数。
            complete_extend_write(self, ext_it->second.rop, inode, ext_it->second.write_res < 0
                ? ext_it->second.write_res : ext_it->second.resize_res);
            // 删除已交给完成路径的记录，并保留下一个迭代位置。
            self->parent->blockfs->extend_writes.erase(ext_it++);
        }
        else
            // 数据写仍在进行时留下记录，等待其回调收尾。
            ext_it++;
    }
}

// 为同一镜像串行推进扩容，合并等待期间出现的更大目标。
static void extend_inode(nfs_client_t *self, uint64_t inode, uint64_t new_size)
{
    // Send an extend request
    // 取得或创建该镜像共享的扩容进度。
    auto & ext = self->parent->blockfs->extends[inode];
    // 先登记当前目标字节数，使后续并发写能识别在途扩容。
    ext.cur_extend = new_size;
    // 每次尝试前重查镜像配置，读取最新名称和长度。
    auto inode_it = self->parent->cli->st_cli->inode_config.find(inode);
    // 只有配置仍在且长度不足时才发修改命令。
    if (inode_it != self->parent->cli->st_cli->inode_config.end() &&
        inode_it->second.size < new_size)
    {
        // 异步修改镜像元数据，不阻塞并行提交的数据写。
        self->parent->cmd->loop_and_wait(self->parent->cmd->start_modify(json11::Json::object {
            // FIXME: Resizing by ID is probably more correct
            // 按本次查到的镜像名称定位扩容对象。
            { "image", inode_it->second.name },
            // 传入写入要求的绝对文件长度，单位为字节。
            { "resize", new_size },
            // 只允许增大长度，避免较小目标缩回已扩大的镜像。
            { "inc_size", true },
            // 允许写入末端落在非 4096 字节边界。
            { "force_size", true },
        }), [=](const cli_result_t & r)
        {
            // 命令返回后重新读取共享进度，纳入等待期间登记的目标。
            auto & ext = self->parent->blockfs->extends[inode];
            if (r.err)
            {
                fprintf(stderr, "Error extending inode %ju to %ju bytes: %s\n", inode, new_size, r.text.c_str());
            }
            // 遇到可重试冲突或更大的待扩长度时继续推进，暂不分发结果。
            if (r.err == EAGAIN || ext.next_extend > ext.cur_extend)
            {
                // Multiple concurrent resize requests received, try to repeat
                // 取当前目标和后续目标中的较大值重新核对配置并尝试扩容。
                extend_inode(self, inode, ext.next_extend > ext.cur_extend ? ext.next_extend : ext.cur_extend);
                // 把等待项留给下一轮，避免本轮提前应答。
                return;
            }
            // 本轮不再续发时清零两个目标，允许后续写启动新扩容。
            ext.cur_extend = ext.next_extend = 0;
            // 将命令错误码原样分发给本轮覆盖的请求。
            complete_extend_inode(self, inode, new_size, r.err);
        });
    }
    else
    {
        // 配置缺失或长度已足时按扩容成功通知等待项，此处未清当前目标。
        complete_extend_inode(self, inode, new_size, 0);
    }
}

// 提交实际字节范围的数据写，并用等待项迭代器判断是否还需等扩容。
static void nfs_do_write(nfs_client_t *self, std::multimap<extend_size_t, extend_write_t>::iterator ewr_it,
    rpc_op_t *rop, uint64_t inode, uint64_t offset, uint64_t count, void *buf)
{
    // 为本次数据写创建独立集群操作。
    cluster_op_t *op = new cluster_op_t;
    // 指定向块镜像写入数据。
    op->opcode = OSD_OP_WRITE;
    // 使用前面由文件句柄解析出的镜像编号。
    op->inode = inode;
    // 起点是实际块写偏移，读改写时可能早于请求偏移。
    op->offset = offset;
    // 按实际写回字节数提交，可能包含保留的原数据。
    op->len = count;
    // 挂接请求载荷或已经合并的对齐缓冲。
    op->iov.push_back(buf, count);
    // 回调保留对应等待项，以便与扩容结果汇合。
    op->callback = [self, ewr_it, rop](cluster_op_t *op)
    {
        // 释放操作前保存后续稳定性判断所需的镜像编号。
        auto inode = op->inode;
        // 保留负错误，写入长度不符转为范围错误，完整写入记为零。
        int write_res = op->retval < 0 ? op->retval : (op->retval != op->len ? -ERANGE : 0);
        // 数据写已结束，释放集群操作描述符。
        delete op;
        // 尾迭代器表示此次写没有登记扩容等待项。
        if (ewr_it == self->parent->blockfs->extend_writes.end())
        {
            // 无需扩容时直接处理写错误或稳定性要求。
            complete_extend_write(self, rop, inode, write_res);
        }
        else
        {
            // 先记下数据写结果，使稍后到达的扩容回调能完成该请求。
            ewr_it->second.write_res = write_res;
            // 仅当扩容结果非正时才在写回调中收尾，正值仍按等待处理。
            if (ewr_it->second.resize_res <= 0)
            {
                // 数据写失败优先回错，否则采用已记录的扩容结果。
                complete_extend_write(self, rop, inode, write_res < 0 ? write_res : ewr_it->second.resize_res);
                // 完成路径接手后移除这笔写的等待记录。
                self->parent->blockfs->extend_writes.erase(ewr_it);
            }
        }
    };
    // 把准备好的写操作交给集群客户端执行。
    self->parent->cli->execute(op);
}

// 比较逻辑写入末端与镜像长度，决定是否同时发起扩容和数据写。
static void nfs_resize_write(nfs_client_t *self, rpc_op_t *rop, uint64_t inode, uint64_t new_size, uint64_t offset, uint64_t count, void *buf)
{
    // Check if we have to resize the inode during write
    // 读取当前镜像配置，判断写入是否越过文件末端。
    auto inode_it = self->parent->cli->st_cli->inode_config.find(inode);
    // 配置存在且目标长度更大时才登记两路完成状态。
    if (inode_it != self->parent->cli->st_cli->inode_config.end() &&
        inode_it->second.size < new_size)
    {
        // 以镜像编号和目标长度插入独立等待项，允许相同目标有多笔写。
        auto ewr_it = self->parent->blockfs->extend_writes.emplace((extend_size_t){
            // 按镜像编号分组，便于一次扩容唤醒多笔请求。
            .inode = inode,
            // 用逻辑文件末端排序，不把对齐写回的填充算进文件长度。
            .new_size = new_size,
        }, (extend_write_t){
            // 保存原 RPC，便于最后到达的回调找到应答。
            .rop = rop,
            // 将扩容标为尚未完成。
            .resize_res = 1,
            // 将数据写也标为尚未完成。
            .write_res = 1,
        });
        // 同一镜像的并发写共用扩容进度。
        auto & ext = self->parent->blockfs->extends[inode];
        // 已有正的当前目标时将本次请求并入在途扩容。
        if (ext.cur_extend > 0)
        {
            // Already resizing, just wait
            // 只在新请求需要更大长度时提高后续目标。
            if (ext.next_extend < new_size)
                // 保存等待期间出现的最大文件末端。
                ext.next_extend = new_size;
        }
        else
        {
            // 没有在途扩容时由本次写启动首轮修改。
            extend_inode(self, inode, new_size);
        }
        // 不等待扩容结束，携带等待项并行提交数据写。
        nfs_do_write(self, ewr_it, rop, inode, offset, count, buf);
    }
    else
    {
        // 长度已足或配置未找到时只发数据写，用尾迭代器标记无需汇合。
        nfs_do_write(self, self->parent->blockfs->extend_writes.end(), rop, inode, offset, count, buf);
    }
}

// 将 NFS 创建普通文件请求转换为默认池中的镜像创建命令。
static int block_nfs3_create_proc(void *opaque, rpc_op_t *rop)
{
    // 取得代理的默认池、命令执行器和镜像索引。
    nfs_client_t *self = (nfs_client_t*)opaque;
    // 读取创建位置、创建模式和初始属性。
    CREATE3args *args = (CREATE3args*)rop->request;
    // 取得用于立即回错的创建应答区。
    CREATE3res *reply = (CREATE3res*)rop->reply;
    // 将父目录句柄和新文件名拼成镜像全名。
    std::string full_name = get_inode_name(self, args->where);
    // 无法得到有效全名时不启动创建。
    if (full_name == "")
    {
        // 向客户端报告父路径不存在。
        *reply = (CREATE3res){ .status = NFS3ERR_NOENT };
        // 同步提交创建失败结果。
        rpc_queue_reply(rop);
        return 0;
    }
    // Run create command
    // 在事件循环中推进镜像创建，命令完成后再生成句柄。
    self->parent->cmd->loop_and_wait(self->parent->cmd->start_create(json11::Json::object {
        // 以导出前缀下的完整名称创建镜像。
        { "image", full_name },
        // 新文件使用代理配置的默认存储池。
        { "pool", self->parent->default_pool },
        // 独占创建或未指定长度时从零字节开始，否则采用请求长度。
        { "size", args->how.mode == NFS_EXCLUSIVE || !args->how.obj_attributes.size.set_it ? 0 : args->how.obj_attributes.size.size },
        // 允许创建空镜像和长度未按 4096 字节对齐的镜像。
        { "force_size", true },
    }), [self, rop, full_name](const cli_result_t & r)
    {
        if (r.err)
            fprintf(stderr, "create(%s) failed: %s (code %d)\n", full_name.c_str(), r.text.c_str(), r.err);
        // 回调从原请求取得创建结果区。
        CREATE3res *reply = (CREATE3res*)rop->reply;
        // 先映射命令状态，失败时不再查询新镜像。
        *reply = (CREATE3res){ .status = vitastor_nfs_map_err(r.err) };
        // 只有创建成功才返回对象句柄和文件属性。
        if (!r.err)
        {
            // 按完整名称取新镜像编号，此处依赖名称索引已经更新。
            auto inode_num = self->parent->cli->st_cli->inode_by_name.at(full_name);
            // 组装创建成功后客户端可直接使用的对象信息。
            reply->resok = (CREATE3resok){
                .obj = {
                    // 标明返回了新文件句柄。
                    .handle_follows = 1,
                    // 按镜像全名生成句柄并复制到 RPC 编码上下文。
                    .handle = xdr_copy_string(rop->xdrs, "S"+base64_encode(sha256(full_name))),
                },
                .obj_attributes = {
                    // 标明应答附有新文件属性。
                    .attributes_follow = 1,
                    // 用新镜像编号取得逻辑长度及空间统计。
                    .attributes = get_file_attributes(self, inode_num),
                },
                // 父目录弱缓存一致性信息中不提供创建前后的属性。
                .dir_wcc = {
                    .before = {
                        .attributes_follow = 0,
                    },
                    .after = {
                        .attributes_follow = 0,
                    },
                },
            };
        }
        // 统一发送创建结果，失败时仅返回映射后的状态。
        rpc_queue_reply(rop);
    });
    // 保留请求缓冲引用，等创建命令回调。
    return 1;
}

// 在代理内存中登记一个空目录，不创建对应块镜像。
static int block_nfs3_mkdir_proc(void *opaque, rpc_op_t *rop)
{
    // 通过连接取得共享目录表和镜像名称索引。
    nfs_client_t *self = (nfs_client_t*)opaque;
    // 读取父目录句柄及新目录名。
    MKDIR3args *args = (MKDIR3args*)rop->request;
    MKDIR3res *reply = (MKDIR3res*)rop->reply;
    // 先还原拟创建目录的完整路径。
    std::string full_name = get_inode_name(self, args->where);
    // 空路径表示无法定位创建位置。
    if (full_name == "")
    {
        // 父目录无法解析时返回不存在。
        *reply = (MKDIR3res){ .status = NFS3ERR_NOENT };
        // 立即应答，跳过所有目录表修改。
        rpc_queue_reply(rop);
        return 0;
    }
    // 先检查该路径是否已被普通文件占用。
    auto inode_it = self->parent->cli->st_cli->inode_by_name.find(full_name);
    // 同名镜像存在时拒绝建立目录。
    if (inode_it != self->parent->cli->st_cli->inode_by_name.end())
    {
        // 将文件与目录的名称冲突报告为已存在。
        *reply = (MKDIR3res){ .status = NFS3ERR_EXIST };
        // 发生冲突时不分配目录编号。
        rpc_queue_reply(rop);
        return 0;
    }
    // 继续检查内存目录表中是否已有同名记录。
    auto dir_id_it = self->parent->blockfs->dir_info.find(full_name);
    // 重复创建目录也走名称冲突路径。
    if (dir_id_it != self->parent->blockfs->dir_info.end())
    {
        // 保留原目录编号及属性并返回已存在。
        *reply = (MKDIR3res){ .status = NFS3ERR_EXIST };
        // 直接提交重复创建的错误应答。
        rpc_queue_reply(rop);
        return 0;
    }
    // FIXME: Persist empty directories in some etcd keys, like /vitastor/dir/...
    // 把空目录加入当前代理的目录表，尚无持久化记录。
    self->parent->blockfs->dir_info[full_name] = (nfs_dir_t){
        // 分配本次代理运行期间递增的目录文件号。
        .id = self->parent->blockfs->next_dir_id++,
        // 初始修订为零，时间字段随聚合初始化置零。
        .mod_rev = 0,
    };
    // 同时登记路径句柄，使后续请求能反查新目录。
    self->parent->blockfs->dir_by_hash["S"+base64_encode(sha256(full_name))] = full_name;
    // 目录索引就绪后构造成功结果。
    *reply = (MKDIR3res){
        .status = NFS3_OK,
        .resok = (MKDIR3resok){
            .obj = {
                // 告知客户端创建结果中包含目录句柄。
                .handle_follows = 1,
                // 复制与反查表键一致的目录句柄。
                .handle = xdr_copy_string(rop->xdrs, "S"+base64_encode(sha256(full_name))),
            },
            .obj_attributes = {
                // 标明新目录的属性随应答返回。
                .attributes_follow = 1,
                // 从刚创建的内存记录生成属性。
                .attributes = get_dir_attributes(self, full_name),
            },
            //.dir_wcc = ...
        },
    };
    // 同步编码并排队发送新目录信息。
    rpc_queue_reply(rop);
    return 0;
}

// 块镜像映射不提供创建符号链接的操作。
static int block_nfs3_symlink_proc(void *opaque, rpc_op_t *rop)
{
//    nfs_client_t *self = (nfs_client_t*)opaque;
//    SYMLINK3args *args = (SYMLINK3args*)rop->request;
    // 使用符号链接过程对应的结果区。
    SYMLINK3res *reply = (SYMLINK3res*)rop->reply;
    // Not supported yet
    // 返回不支持，不在镜像或目录表中建立条目。
    *reply = (SYMLINK3res){ .status = NFS3ERR_NOTSUPP };
    // 直接发送符号链接创建失败结果。
    rpc_queue_reply(rop);
    return 0;
}

// 块镜像映射不提供设备等特殊节点的创建操作。
static int block_nfs3_mknod_proc(void *opaque, rpc_op_t *rop)
{
//    nfs_client_t *self = (nfs_client_t*)opaque;
//    MKNOD3args *args = (MKNOD3args*)rop->request;
    // 取得特殊节点创建过程的应答区。
    MKNOD3res *reply = (MKNOD3res*)rop->reply;
    // Not supported yet
    // 按协议返回不支持创建特殊节点。
    *reply = (MKNOD3res){ .status = NFS3ERR_NOTSUPP };
    // 同步回错，不调用镜像创建命令。
    rpc_queue_reply(rop);
    return 0;
}

// 把删除普通文件转换为按完整名称删除镜像。
static int block_nfs3_remove_proc(void *opaque, rpc_op_t *rop)
{
    // 取得负责执行镜像删除命令的代理连接。
    nfs_client_t *self = (nfs_client_t*)opaque;
    REMOVE3res *reply = (REMOVE3res*)rop->reply;
    // 从请求读取父目录及待删除的文件名。
    REMOVE3args *args = (REMOVE3args*)rop->request;
    // 解析镜像管理命令所需的完整名称。
    std::string full_name = get_inode_name(self, args->object);
    // 父目录解析失败时不能确定删除目标。
    if (full_name == "")
    {
        // 以对象不存在结束删除请求。
        *reply = (REMOVE3res){ .status = NFS3ERR_NOENT };
        // 直接回错，避免将空名称交给删除命令。
        rpc_queue_reply(rop);
        return 0;
    }
    // Run rm command
    // 异步推进镜像删除，最终状态由命令回调给出。
    self->parent->cmd->loop_and_wait(self->parent->cmd->start_rm(json11::Json::object {
        // 把解析出的全名作为删除起点。
        { "from", full_name },
    }), [rop](const cli_result_t & r)
    {
        // 命令结束后回到原 REMOVE 应答区。
        REMOVE3res *reply = (REMOVE3res*)rop->reply;
        // 把删除结果映射为 NFS 状态。
        *reply = (REMOVE3res){ .status = vitastor_nfs_map_err(r.err) };
        // 只有命令成功才初始化成功分支。
        if (!r.err)
        {
            // 此处不提供删除前后的父目录属性。
            reply->resok = (REMOVE3resok){
                //.dir_wcc = ...
            };
        }
        // 把删除成功或失败结果交给 RPC 层发送。
        rpc_queue_reply(rop);
    });
    // 命令尚在推进，保留原请求的缓冲引用。
    return 1;
}

// 检查目录下是否仍有镜像，再从内存中撤销目录映射。
static int block_nfs3_rmdir_proc(void *opaque, rpc_op_t *rop)
{
    // 取得当前代理维护的目录和镜像视图。
    nfs_client_t *self = (nfs_client_t*)opaque;
    // 读取待删除目录所在位置。
    RMDIR3args *args = (RMDIR3args*)rop->request;
    RMDIR3res *reply = (RMDIR3res*)rop->reply;
    // 把相对目录名解析为完整路径。
    std::string full_name = get_inode_name(self, args->object);
    // 无法得到有效路径时按非法参数处理。
    if (full_name == "")
    {
        // 此过程对空路径返回参数无效。
        *reply = (RMDIR3res){ .status = NFS3ERR_INVAL };
        // 路径无效时直接回错，不修改索引。
        rpc_queue_reply(rop);
        return 0;
    }
    // 在目录表中确认目标目录存在。
    auto dir_it = self->parent->blockfs->dir_info.find(full_name);
    // 没有对应记录时不能执行目录删除。
    if (dir_it == self->parent->blockfs->dir_info.end())
    {
        // 向客户端报告目录不存在。
        *reply = (RMDIR3res){ .status = NFS3ERR_NOENT };
        // 立即发送查找失败结果。
        rpc_queue_reply(rop);
        return 0;
    }
    // 追加斜杠限定子树边界，避免匹配名称相近的其他目录。
    std::string prefix = full_name+"/";
    // 遍历镜像配置检查整个目标子树。
    for (auto & ic: self->parent->cli->st_cli->inode_config)
    {
        // 任一镜像全名具有该目录前缀即判定目录非空。
        if (prefix != "" && ic.second.name.substr(0, prefix.size()) == prefix)
        {
            // 保留目录映射并返回目录非空。
            *reply = (RMDIR3res){ .status = NFS3ERR_NOTEMPTY };
            // 首次找到后代镜像即可回错，无需继续扫描。
            rpc_queue_reply(rop);
            return 0;
        }
    }
    // 未找到后代镜像后撤销目录句柄，此处未单独检查空子目录。
    self->parent->blockfs->dir_by_hash.erase("S"+base64_encode(sha256(full_name)));
    // 移除目标路径对应的内存属性记录。
    self->parent->blockfs->dir_info.erase(dir_it);
    // 两份目录索引更新后标记删除成功。
    *reply = (RMDIR3res){ .status = NFS3_OK };
    // 同步发送目录删除结果。
    rpc_queue_reply(rop);
    return 0;
}

// 保存一次目录改名跨多个镜像修改回调所需的进度。
struct nfs_dir_rename_state
{
    // 原连接提供共享目录表和镜像命令执行器。
    nfs_client_t *self;
    // 所有子项共用这笔原始改名请求，最终只提交其应答。
    rpc_op_t *rop;
    // 源和目标均为带导出前缀的目录全名。
    std::string old_name, new_name;
    // 保存本轮扫描发现且尚未取出改名的镜像全名。
    std::vector<std::string> items;
};

// 逐个替换后代镜像的目录前缀，旧前缀清空后迁移目录记录。
static int continue_dir_rename(nfs_dir_rename_state *rename_st)
{
    // 从跨回调状态恢复发起请求的连接。
    nfs_client_t *self = rename_st->self;
    // 首次进入或一批任务耗尽时重新检查旧目录。
    if (!rename_st->items.size())
    {
        // 给源路径补斜杠，只选择该目录下的镜像。
        std::string old_prefix = rename_st->old_name+"/";
        // 遍历当前镜像配置，收集仍使用旧前缀的名称。
        for (auto & ic: self->parent->cli->st_cli->inode_config)
        {
            // 仅收集完整路径位于源目录子树内的镜像。
            if (ic.second.name.substr(0, old_prefix.size()) == old_prefix)
                // 保存名称副本，后续命令逐个取出。
                rename_st->items.push_back(ic.second.name);
        }
    }
    // 重新扫描仍无待改镜像时，进入目录本身的收尾阶段。
    if (!rename_st->items.size())
    {
        // old dir
        // 先复制原目录编号、修订和时间，供目标目录沿用。
        auto old_info = self->parent->blockfs->dir_info.at(rename_st->old_name);
        // 撤销源路径对应的属性记录。
        self->parent->blockfs->dir_info.erase(rename_st->old_name);
        // 同时删除按旧路径计算出的目录句柄。
        self->parent->blockfs->dir_by_hash.erase("S"+base64_encode(sha256(rename_st->old_name)));
        // new dir
        // 把源目录属性写到目标路径，保留原目录编号。
        self->parent->blockfs->dir_info[rename_st->new_name] = old_info;
        // 用目标全名生成新的目录句柄反查项。
        self->parent->blockfs->dir_by_hash["S"+base64_encode(sha256(rename_st->new_name))] = rename_st->new_name;
        // 全部镜像处理结束后才填写原始改名应答。
        RENAME3res *reply = (RENAME3res*)rename_st->rop->reply;
        // 目录迁移成功，未附带两侧父目录的缓存属性。
        *reply = (RENAME3res){
            .status = NFS3_OK,
            .resok = {
                //.fromdir_wcc = ...
                //.todir_wcc = ...
            },
        };
        // 将这笔目录改名的最终结果提交给 RPC 层。
        rpc_queue_reply(rename_st->rop);
        // 已无后续镜像命令需要该状态，释放进度对象。
        delete rename_st;
        // 本次调用未再启动异步操作。
        return 0;
    }
    // 从本轮列表末尾取出下一个待改镜像。
    std::string item = rename_st->items.back();
    // 先移出待办列表，再把名称交给异步命令。
    rename_st->items.pop_back();
    // 每轮只启动一个镜像改名，完成后再推进下一项。
    self->parent->cmd->loop_and_wait(self->parent->cmd->start_modify(json11::Json::object {
        // 用扫描时保存的原镜像全名定位对象。
        { "image", item },
        // 仅替换源目录前缀，保留后面的斜杠、子目录和文件名。
        { "rename", rename_st->new_name + item.substr(rename_st->old_name.size()) },
    }), [rename_st](const cli_result_t & r)
    {
        // 任一镜像改名失败即停止，不回滚此前成功的改名。
        if (r.err)
        {
            // 通过共享状态找到原目录改名请求的结果区。
            RENAME3res *reply = (RENAME3res*)rename_st->rop->reply;
            // 把本次镜像修改错误转换成目录改名状态。
            *reply = (RENAME3res){ .status = vitastor_nfs_map_err(r.err) };
            // 向客户端发送失败结果，不再启动剩余任务。
            rpc_queue_reply(rename_st->rop);
            // 失败后释放进度对象及未处理名称列表。
            delete rename_st;
        }
        else
        {
            // 当前镜像成功后继续处理下一项，列表耗尽时重新扫描。
            continue_dir_rename(rename_st);
        }
    });
    // 已有镜像命令在途，原请求仍由回调使用。
    return 1;
}

// 单文件改名可直接调用此入口，也可在目标删除回调中调用。
static void nfs_do_rename(nfs_client_t *self, rpc_op_t *rop, std::string old_name, std::string new_name);

// 根据源和目标的对象类型选择目录批量改名或单镜像改名。
static int block_nfs3_rename_proc(void *opaque, rpc_op_t *rop)
{
    // 取得当前连接共享的目录视图和镜像配置。
    nfs_client_t *self = (nfs_client_t*)opaque;
    // 读取源、目标各自的父目录句柄与名称。
    RENAME3args *args = (RENAME3args*)rop->request;
    // 把源位置解析成原对象全名。
    std::string old_name = get_inode_name(self, args->from);
    // 独立解析目标位置，允许跨目录移动。
    std::string new_name = get_inode_name(self, args->to);
    // 任一端路径无法还原时停止改名。
    if (old_name == "" || new_name == "")
    {
        RENAME3res *reply = (RENAME3res*)rop->reply;
        // 将路径解析失败报告为对象不存在。
        *reply = (RENAME3res){ .status = NFS3ERR_NOENT };
        // 直接回错，避免对不完整路径执行删除。
        rpc_queue_reply(rop);
        return 0;
    }
    // 检查源路径是否登记为虚拟目录。
    bool old_is_dir = self->parent->blockfs->dir_info.find(old_name) != self->parent->blockfs->dir_info.end();
    // 检查目标是否已有目录，供文件覆盖判断使用。
    bool new_is_dir = self->parent->blockfs->dir_info.find(new_name) != self->parent->blockfs->dir_info.end();
    // 分别记录源、目标是否有同名镜像。
    bool old_is_file = false, new_is_file = false;
    // 一次扫描同时查找源文件和目标文件。
    for (auto & ic: self->parent->cli->st_cli->inode_config)
    {
        // 当前镜像匹配目标时标记目标文件已存在。
        if (ic.second.name == new_name)
            new_is_file = true;
        // 当前镜像匹配源时标记源文件可供改名。
        if (ic.second.name == old_name)
            old_is_file = true;
        // 两个文件均已找到时可以提前结束扫描。
        if (new_is_file && old_is_file)
            break;
    }
    // 源和目标全名相同且对象确实存在时直接成功。
    if (old_name == new_name && (old_is_dir || old_is_file))
    {
        // Renaming an entry to itself is a no-op, don't remove it before renaming
        RENAME3res *reply = (RENAME3res*)rop->reply;
        // 同名操作无需改动镜像或删除目标。
        *reply = (RENAME3res){ .status = NFS3_OK };
        // 返回空的成功附加信息。
        reply->resok = (RENAME3resok){};
        // 立即提交同名改名结果。
        rpc_queue_reply(rop);
        return 0;
    }
    // 源是目录时优先走整棵镜像子树的迁移流程。
    if (old_is_dir)
    {
        // Check that destination is not a file
        // 目录不能覆盖一个已经存在的普通文件。
        if (new_is_file)
        {
            RENAME3res *reply = (RENAME3res*)rop->reply;
            // 按目标不是目录返回类型冲突。
            *reply = (RENAME3res){ .status = NFS3ERR_NOTDIR };
            // 在迁移任何镜像之前提交错误。
            rpc_queue_reply(rop);
            return 0;
        }
        // Rename all images with this prefix
        // 为多轮镜像命令分配可跨回调存活的改名状态。
        nfs_dir_rename_state *rename_st = new nfs_dir_rename_state();
        // 保存后续命令使用的连接。
        rename_st->self = self;
        // 保留原 RPC 以便最终统一应答。
        rename_st->rop = rop;
        // 记录扫描和截取后缀使用的源目录名。
        rename_st->old_name = old_name;
        // 记录每次拼接新镜像名所用的目标前缀。
        rename_st->new_name = new_name;
        // 启动目录迁移，并向分派层传回是否仍需持有请求。
        return continue_dir_rename(rename_st);
    }
    // 排除目录后，源路径还必须命中镜像。
    if (!old_is_file)
    {
        RENAME3res *reply = (RENAME3res*)rop->reply;
        // 源文件不存在时不能继续覆盖目标。
        *reply = (RENAME3res){ .status = NFS3ERR_NOENT };
        // 直接发送源对象缺失错误。
        rpc_queue_reply(rop);
        return 0;
    }
    // 普通文件不能替换已登记的目录。
    if (new_is_dir)
    {
        RENAME3res *reply = (RENAME3res*)rop->reply;
        // 以目标是目录的错误结束文件改名。
        *reply = (RENAME3res){ .status = NFS3ERR_ISDIR };
        // 不删除目标目录，也不启动改名命令。
        rpc_queue_reply(rop);
        return 0;
    }
    // 目标已有普通文件时先发起目标删除。
    if (new_is_file)
    {
        // Rename over an existing file - remove old file
        // 先异步删除同名目标，再尝试将源镜像移到该名称。
        self->parent->cmd->loop_and_wait(self->parent->cmd->start_rm(json11::Json::object {
            // 删除命令使用目标全名，保留源镜像待改名。
            { "from", new_name },
        }), [self, rop, old_name, new_name](const cli_result_t & r)
        {
            // 删除回调未检查删除结果，仍会继续尝试源文件改名。
            nfs_do_rename(self, rop, old_name, new_name);
        });
    }
    else
    {
        // 没有目标文件需要清理时直接执行改名。
        nfs_do_rename(self, rop, old_name, new_name);
    }
    // 两种文件改名路线均由异步回调完成应答。
    return 1;
}

// 执行单个镜像的名称修改，并将命令结果返回原 RENAME 请求。
static void nfs_do_rename(nfs_client_t *self, rpc_op_t *rop, std::string old_name, std::string new_name)
{
    // Run modify/rename command
    // 通过事件循环推进镜像元数据修改。
    self->parent->cmd->loop_and_wait(self->parent->cmd->start_modify(json11::Json::object {
        // 以原全名指定待修改镜像。
        { "image", old_name },
        // 将目标全名作为新的镜像名称。
        { "rename", new_name },
    }), [rop](const cli_result_t & r)
    {
        // 回调取得原请求的改名应答区。
        RENAME3res *reply = (RENAME3res*)rop->reply;
        // 以修改命令的最终错误码决定 NFS 状态。
        *reply = (RENAME3res){ .status = vitastor_nfs_map_err(r.err) };
        // 命令成功时才填写成功分支。
        if (!r.err)
        {
            // 成功结果未携带源和目标父目录的缓存属性。
            reply->resok = (RENAME3resok){
                //.fromdir_wcc = ...
                //.todir_wcc = ...
            };
        }
        // 将单镜像改名的最终结果排队发送。
        rpc_queue_reply(rop);
    });
}

// 每个镜像按单一名称映射，此处不建立硬链接。
static int block_nfs3_link_proc(void *opaque, rpc_op_t *rop)
{
    //nfs_client_t *self = (nfs_client_t*)opaque;
    //LINK3args *args = (LINK3args*)rop->request;
    // 使用硬链接过程的专用应答结构。
    LINK3res *reply = (LINK3res*)rop->reply;
    // We don't support hard links
    // 向客户端明确返回不支持硬链接。
    *reply = (LINK3res){ NFS3ERR_NOTSUPP };
    // 同步提交错误，不改动名称索引。
    rpc_queue_reply(rop);
    return 0;
}

// 为目录枚举项填入文件号，并按增强枚举要求补齐属性和句柄。
static void fill_dir_entry(nfs_client_t *self, rpc_op_t *rop,
    std::map<std::string, nfs_dir_t>::iterator dir_id_it, struct entryplus3 *entry, bool is_plus)
{
    // 找不到对应目录记录时不能提取其编号和属性。
    if (dir_id_it == self->parent->blockfs->dir_info.end())
    {
        // 保留调用方已建条目的原值，直接返回。
        return;
    }
    // 普通和增强目录项均使用代理分配的目录文件号。
    entry->fileid = dir_id_it->second.id;
    // 只有 READDIRPLUS 才需要额外的属性和句柄。
    if (is_plus)
    {
        // 为增强目录项构造操作后的属性字段。
        entry->name_attributes = (post_op_attr){
            // 标明本项携带完整目录属性。
            .attributes_follow = 1,
            // 按目录全名取得虚拟目录的属性。
            .attributes = get_dir_attributes(self, dir_id_it->first),
        };
        // 为客户端后续直接访问该目录准备句柄。
        entry->name_handle = (post_op_fh3){
            // 标记句柄存在，使编码器输出其内容。
            .handle_follows = 1,
            // 对目录全名计算句柄并复制到本次 XDR 上下文。
            .handle = xdr_copy_string(rop->xdrs, "S"+base64_encode(sha256(dir_id_it->first))),
        };
    }
}

// 共用目录枚举流程，按过程类型决定是否附带属性和句柄。
static void block_nfs3_readdir_common(void *opaque, rpc_op_t *rop, bool is_plus)
{
    // 通过请求连接读取代理的镜像和目录索引。
    nfs_client_t *self = (nfs_client_t*)opaque;
    // 为普通 READDIR 准备转换后的增强参数容器。
    READDIRPLUS3args plus_args;
    // 统一用增强参数结构读取目录、续读位置和字节预算。
    READDIRPLUS3args *args = NULL;
    // 增强请求已具备所需字段，可直接使用原参数。
    if (is_plus)
        args = ((READDIRPLUS3args*)rop->request);
    else
    {
        // 普通请求借用栈上临时结构适配公共流程。
        args = &plus_args;
        // 按普通枚举请求布局读取输入。
        READDIR3args *in_args = ((READDIR3args*)rop->request);
        // 保留客户端指定的目录句柄。
        args->dir = in_args->dir;
        // 沿用上一次枚举返回的条目序号。
        args->cookie = in_args->cookie;
        // 复制八字节续读验证值，后续流程未比较该值。
        *((uint64_t*)args->cookieverf) = *((uint64_t*)in_args->cookieverf);
        // 为普通请求填入目录预算占位值，后续截断只用总预算。
        args->dircount = 512;
        // 把普通请求的字节上限转换为公共的应答总预算。
        args->maxcount = in_args->count;
    }
    // 取出待枚举目录的句柄。
    std::string dirhash = args->dir;
    // 默认使用根目录的空路径。
    std::string dir;
    // 只有非根句柄才需要反查目录全名。
    if (dirhash != NFS_ROOT_HANDLE)
    {
        // 在目录句柄表中查找实际路径。
        auto dir_it = self->parent->blockfs->dir_by_hash.find(dirhash);
        // 命中时切换到对应目录，未命中时仍沿用空路径。
        if (dir_it != self->parent->blockfs->dir_by_hash.end())
            dir = dir_it->second;
    }
    // 下级目录以自身全名加斜杠筛选，根目录以导出前缀筛选。
    std::string prefix = dir.size() ? dir+"/" : self->parent->blockfs->name_prefix;
    // 用按名称排序的映射合并文件、目录和特殊条目。
    std::map<std::string, struct entryplus3> entries;
    // 遍历镜像配置，从完整镜像名提取本层文件。
    for (auto & ic: self->parent->cli->st_cli->inode_config)
    {
        // 取得当前镜像的名称和编号对应配置。
        auto & inode_cfg = ic.second;
        // 指定前缀时排除不在本目录范围内的镜像。
        if (prefix != "" && inode_cfg.name.substr(0, prefix.size()) != prefix)
            continue;
        // 去掉当前目录前缀，得到相对名称。
        std::string subname = inode_cfg.name.substr(prefix.size());
        // 从相对名称起点开始寻找有效字符。
        int p = 0;
        // 跳过前缀之后多余的连续斜杠。
        while (p < subname.size() && subname[p] == '/')
            p++;
        // 只有确实跳过分隔符时才截取剩余名称。
        if (p > 0)
            subname = subname.substr(p);
        // 剩余名称为空时没有可返回的子项。
        if (subname.size() == 0)
            continue;
        // 重新从首字符扫描下一层路径分隔符。
        p = 0;
        // 查找首个斜杠，区分直属文件和更深层镜像。
        while (p < subname.size() && subname[p] != '/')
            p++;
        // 名称中没有其他分隔符时才作为本层文件列出。
        if (p >= subname.size())
        {
            // fileid will change when the user creates snapshots
            // however, we hope that clients tolerate it well
            // Linux does, even though it complains about "fileid changed" in dmesg
            // 用实际镜像编号填入该名称对应的文件号。
            entries[subname].fileid = ic.first;
            // 增强枚举为每个直属镜像附加属性和可访问句柄。
            if (is_plus)
            {
                // 构造当前文件的附带属性。
                entries[subname].name_attributes = (post_op_attr){
                    // 告知编码器输出文件属性正文。
                    .attributes_follow = 1,
                    // 根据镜像编号读取逻辑长度及空间占用。
                    .attributes = get_file_attributes(self, ic.first),
                };
                // 为增强枚举生成文件句柄。
                entries[subname].name_handle = (post_op_fh3){
                    // 标明该文件的句柄可用。
                    .handle_follows = 1,
                    // 使用镜像全名计算句柄，避免不同目录的同名文件混淆。
                    .handle = xdr_copy_string(rop->xdrs, "S"+base64_encode(sha256(inode_cfg.name))),
                };
            }
        }
        else
        {
            // skip directories, they will be added from blockfs->dir_info
        }
    }
    // Add directories from blockfs->dir_info
    // 从目录有序表中第一个不小于当前前缀的位置开始扫描。
    for (auto dir_id_it = self->parent->blockfs->dir_info.lower_bound(prefix);
        dir_id_it != self->parent->blockfs->dir_info.end(); dir_id_it++)
    {
        // 进入其他前缀后不会再遇到本目录子项，停止扫描。
        if (prefix != "" && dir_id_it->first.substr(0, prefix.size()) != prefix)
            break;
        // 跳过目录自身和相对路径中仍含斜杠的深层目录。
        if (dir_id_it->first.size() == prefix.size() ||
            dir_id_it->first.find("/", prefix.size()) != std::string::npos)
            continue;
        // 截去父路径，只向客户端展示直属目录名。
        std::string subname = dir_id_it->first.substr(prefix.size());
        // for directories, fileid changes when the user restarts proxy
        // 合入目录编号，增强模式下同时附加目录属性和句柄。
        fill_dir_entry(self, rop, dir_id_it, &entries[subname], is_plus);
    }
    // Add . and ..
    // FIXME: . and .. must come first, but here .- may be inserted between them
    {
        // 按当前目录路径查找自身的记录。
        auto dir_id_it = self->parent->blockfs->dir_info.find(dir);
        // 把当前目录登记为点号条目，参与统一排序。
        fill_dir_entry(self, rop, dir_id_it, &entries["."], is_plus);
        // 寻找当前完整路径中最后一个分隔符。
        auto sl = dir.rfind("/");
        // 只有路径带分隔符时才尝试添加双点父目录项。
        if (sl != std::string::npos)
        {
            // 截取最后一个分隔符之前的路径查找父目录。
            auto dir_id_it = self->parent->blockfs->dir_info.find(dir.substr(0, sl));
            // 按查到的父目录记录填充双点条目。
            fill_dir_entry(self, rop, dir_id_it, &entries[".."], is_plus);
        }
    }
    // Offset results by the continuation cookie (equal to index in the listing)
    // 枚举序号从一开始，零表示客户端从头读取。
    uint64_t idx = 1;
    // 保存上一条保留的记录，用于构造 XDR 链表。
    void *prev = NULL;
    // 按名称顺序遍历合并后的条目，同时应用续读位置。
    for (auto it = entries.begin(); it != entries.end();)
    {
        // 序号不超过客户端已读位置时跳过该条目。
        if (args->cookie > 0 && idx <= args->cookie)
            // 删除已读条目并将迭代器移到下一项。
            entries.erase(it++);
        else
        {
            // 取得本次应答需要保留的目录项。
            entryplus3 *entry = &it->second;
            // First fields of entry3 and entryplus3 are the same: fileid, name, cookie
            // 将局部映射中的名称复制到请求的 XDR 存储区。
            entry->name = xdr_copy_string(rop->xdrs, it->first);
            // 把原排序位置作为客户端下次续读的序号。
            entry->cookie = idx;
            // 从第二个保留项开始连接前一项与当前项。
            if (prev)
            {
                // 普通和增强条目的后继指针位置不同，必须按实际编码布局连接。
                if (is_plus)
                    // 增强枚举通过增强结构的后继字段串联。
                    ((entryplus3*)prev)->nextentry = entry;
                else
                    // 普通枚举改用普通结构的后继字段。
                    ((entry3*)prev)->nextentry = (entry3*)entry;
            }
            // 保存当前条目，供下一轮补上后继指针。
            prev = entry;
            // 保留项不删除，显式推进到下一个名称。
            it++;
        }
        // 无论跳过还是保留，都按原排序递增序号。
        idx++;
    }
    // Now limit results based on maximum reply size
    // Sadly we have to calculate reply size by hand
    // reply without entries is 4+4+(dir_attributes ? sizeof(fattr3) : 0)+8+4 bytes
    // 先为不含目录项的应答预估 20 字节固定开销。
    int reply_size = 20;
    // 连固定开销都超过总预算时无法生成正常目录页。
    if (reply_size > args->maxcount)
    {
        // Error, too small max reply size
        // 按调用的过程类型选择对应的错误应答布局。
        if (is_plus)
        {
            READDIRPLUS3res *reply = (READDIRPLUS3res*)rop->reply;
            // 增强枚举返回应答空间过小。
            *reply = (READDIRPLUS3res){ .status = NFS3ERR_TOOSMALL };
            // 编码增强枚举错误后结束本次请求。
            rpc_queue_reply(rop);
        }
        else
        {
            READDIR3res *reply = (READDIR3res*)rop->reply;
            // 普通枚举同样报告预算不足。
            *reply = (READDIR3res){ .status = NFS3ERR_TOOSMALL };
            // 按普通目录应答布局发送错误。
            rpc_queue_reply(rop);
        }
        // 固定部分无法容纳时跳过逐项估算。
        return;
    }
    // 1 entry3 is (8+4+(filename_len+3)/4*4+8) bytes
    // 1 entryplus3 is (8+4+(filename_len+3)/4*4+8
    //   + 4+(name_attributes ? (sizeof(fattr3) = 84) : 0)
    //   + 4+(name_handle ? 4+(handle_len+3)/4*4 : 0)) bytes
    // 先假定剩余条目都能放入本页。
    bool eof = true;
    // 依照已连接的名称顺序逐项累加预计编码长度。
    for (auto it = entries.begin(); it != entries.end(); it++)
    {
        // 累加固定字段和四字节对齐的名称，增强模式再计入属性及句柄。
        reply_size += 20+len_pad4(it->first.size())+(is_plus
            ? 8+88+len_pad4(it->second.name_handle.handle.size) : 0);
        // 加入当前项后超过客户端总预算时截断本页。
        if (reply_size > args->maxcount)
        {
            // Stop
            // 从首个放不下的条目起删除余下所有项。
            entries.erase(it, entries.end());
            // 即使首项就放不下，也以未到末尾标记本次截断。
            eof = false;
            // 截断后无需再估算后续条目。
            break;
        }
    }
    // 只有本页还留有条目时才需要修正链尾。
    if (entries.end() != entries.begin())
    {
        // 从有序映射的尾后位置定位最后一个保留项。
        auto last_it = entries.end();
        // 回退一项取得本页实际链尾。
        last_it--;
        // 根据应答类型选择需要清空的后继字段。
        if (is_plus)
            // 断开增强链表与已裁掉条目的连接。
            ((entryplus3*)&last_it->second)->nextentry = NULL;
        else
        {
            // 按普通目录项布局访问最后一条记录。
            entry3* e = ((entry3*)&last_it->second);
            // 清空普通链尾，避免编码器继续访问已删除项。
            e->nextentry = NULL;
        }
    }
    // Send reply
    // 按原始过程选择增强或普通目录结果结构。
    if (is_plus)
    {
        // 取得 READDIRPLUS 专用的应答区。
        READDIRPLUS3res *reply = (READDIRPLUS3res*)rop->reply;
        // 预算校验通过后初始化成功结果。
        *reply = { .status = NFS3_OK };
        // 将当前目录记录的修订号作为八字节续读验证值返回。
        *(uint64_t*)(reply->resok.cookieverf) = self->parent->blockfs->dir_info.at(dir).mod_rev;
        // 增强链表从首个保留项开始，空页使用空指针。
        reply->resok.reply.entries = entries.size() ? &entries.begin()->second : NULL;
        // 向客户端说明本页是否已覆盖全部剩余项。
        reply->resok.reply.eof = eof;
    }
    else
    {
        // 普通枚举使用 READDIR 的结果布局。
        READDIR3res *reply = (READDIR3res*)rop->reply;
        // 初始化普通目录查询的成功状态。
        *reply = { .status = NFS3_OK };
        // 普通枚举也以目录修订号提供续读验证值。
        *(uint64_t*)(reply->resok.cookieverf) = self->parent->blockfs->dir_info.at(dir).mod_rev;
        // 把首项按普通结构解释，空页不提供链表。
        reply->resok.reply.entries = entries.size() ? (entry3*)&entries.begin()->second : NULL;
        // 传回按总预算截断后得到的目录结束标志。
        reply->resok.reply.eof = eof;
    }
    // 在局部目录项映射销毁前调用 RPC 层完成 XDR 编码并排队。
    rpc_queue_reply(rop);
}

// 普通目录枚举只返回名称、文件号和续读位置。
static int block_nfs3_readdir_proc(void *opaque, rpc_op_t *rop)
{
    // 关闭增强字段，复用目录合并、分页和应答流程。
    block_nfs3_readdir_common(opaque, rop, false);
    // 公共流程已提交应答，无需保留接收缓冲。
    return 0;
}

// 增强目录枚举额外返回每项的属性和句柄。
static int block_nfs3_readdirplus_proc(void *opaque, rpc_op_t *rop)
{
    // 启用增强布局，按包含附加字段的预算生成目录页。
    block_nfs3_readdir_common(opaque, rop, true);
    // 目录结果已在公共流程中编码，无异步枚举任务。
    return 0;
}

// 在镜像元数据加载前初始化导出根，并接入镜像变更通知。
void block_fs_state_t::init(nfs_proxy_t *proxy, json11::Json cfg)
{
    // 从配置读取要映射为挂载根的镜像名称前缀。
    name_prefix = cfg["subdir"].string_value();
    {
        // 从原始前缀末端开始确定有效范围。
        int e = name_prefix.size();
        // 剥去末尾所有斜杠，稍后统一补分隔符。
        while (e > 0 && name_prefix[e-1] == '/')
            e--;
        // 从字符串开头寻找前缀的第一个有效字符。
        int s = 0;
        // 跳过开头的斜杠，同时避免越过已缩短的末端。
        while (s < e && name_prefix[s] == '/')
            s++;
        // 截取去掉首尾斜杠的导出路径。
        name_prefix = name_prefix.substr(s, e-s);
        // 空前缀表示直接导出镜像名称空间。
        if (name_prefix.size())
            // 非空前缀只补一个末尾斜杠，限定匹配的目录边界。
            name_prefix += "/";
    }
    // We need inode name hashes for NFS handles to remain stateless and <= 64 bytes long
    // 根目录始终以空路径登记，与配置的镜像前缀分开。
    dir_info[""] = (nfs_dir_t){
        // 保留一号作为挂载根的目录文件号。
        .id = 1,
        // 根目录修订从零开始，随后由镜像变更推进。
        .mod_rev = 0,
    };
    // 以初始化时的实时时钟设置根目录时间。
    clock_gettime(CLOCK_REALTIME, &dir_info[""].mtime);
    // 保存已有回调并安装索引维护逻辑，让元数据加载和后续变更共用入口。
    proxy->cli->st_cli->on_inode_change_hook = [this, proxy, old_hook = proxy->cli->st_cli->on_inode_change_hook](inode_t changed_inode, bool removed)
    {
        // 若客户端原本已有镜像变更处理器，先保留其通知。
        if (old_hook)
            // 将同一镜像编号和删除标志转交原回调。
            old_hook(changed_inode, removed);
        // 从配置表取出变更镜像，删除通知发生在配置被擦除之前。
        auto inode_cfg_it = proxy->cli->st_cli->inode_config.find(changed_inode);
        // 没有可读配置时无法取得所属路径和修订号。
        if (inode_cfg_it == proxy->cli->st_cli->inode_config.end())
        {
            // 本次变更不再更新目录或文件句柄索引。
            return;
        }
        // 借用当前配置读取镜像名称和元数据修订。
        auto & inode_cfg = inode_cfg_it->second;
        // 保存镜像全名，用于导出过滤和计算句柄。
        std::string full_name = inode_cfg.name;
        // 配置了子目录时只接收全名以该目录前缀开头的镜像。
        if (proxy->blockfs->name_prefix != "" && full_name.substr(0, proxy->blockfs->name_prefix.size()) != proxy->blockfs->name_prefix)
        {
            // 范围外变更直接退出，不进入后续旧句柄清理。
            return;
        }
        // Calculate directory modification time and revision (used as "cookie verifier")
        // 为本次变更涉及的所有目录准备同一个时间戳。
        timespec now;
        // 取代理接收变更时的实时时钟。
        clock_gettime(CLOCK_REALTIME, &now);
        // 根目录保留已见镜像修订号的最大值，供枚举返回验证值。
        dir_info[""].mod_rev = dir_info[""].mod_rev < inode_cfg.mod_revision ? inode_cfg.mod_revision : dir_info[""].mod_rev;
        // 每次范围内通知都刷新根目录修改时间。
        dir_info[""].mtime = now;
        // 从导出前缀之后寻找首个分隔符，避免重复建立导出根路径。
        int pos = full_name.find('/', proxy->blockfs->name_prefix.size());
        // 沿完整镜像名逐级遍历其祖先目录。
        while (pos >= 0)
        {
            // 截取当前分隔符之前的完整目录名。
            std::string dir = full_name.substr(0, pos);
            // 查找或创建该级目录的内存属性记录。
            auto & dinf = dir_info[dir];
            // 尚无目录编号时才分配，已知路径沿用原编号。
            if (!dinf.id)
                // 从代理共享计数器领取下一个目录文件号。
                dinf.id = next_dir_id++;
            // 每级目录都保留其后代镜像通知中的最大修订号。
            dinf.mod_rev = dinf.mod_rev < inode_cfg.mod_revision ? inode_cfg.mod_revision : dinf.mod_rev;
            // 将本次变更时间写入当前祖先目录。
            dinf.mtime = now;
            // 登记目录全名对应的句柄，供后续路径解析。
            dir_by_hash["S"+base64_encode(sha256(dir))] = dir;
            // 继续查找下一级分隔符，直到进入镜像文件名。
            pos = full_name.find('/', pos+1);
        }
        // Alter inode_by_hash
        // 删除通知需要撤销文件句柄，祖先目录记录仍然保留。
        if (removed)
        {
            // 按镜像编号查找先前登记的文件句柄。
            auto ino_it = hash_by_inode.find(changed_inode);
            // 只有已有反向记录时才能定位待删除的正向键。
            if (ino_it != hash_by_inode.end())
            {
                // 先撤销句柄到镜像编号的映射。
                inode_by_hash.erase(ino_it->second);
                // 再移除镜像编号对应的旧句柄记录。
                hash_by_inode.erase(ino_it);
            }
        }
        else
        {
            // 新增或修改时根据当前完整镜像名计算文件句柄。
            std::string hash = "S"+base64_encode(sha256(full_name));
            // 查找同一编号以前使用的句柄，以识别名称变化。
            auto hbi_it = hash_by_inode.find(changed_inode);
            // 已有句柄且新旧不同才需要撤销旧名称映射。
            if (hbi_it != hash_by_inode.end() && hbi_it->second != hash)
            {
                // inode had a different name, remove old hash=>inode pointer
                // 删除旧句柄的正向记录，避免旧名称继续指向该镜像。
                inode_by_hash.erase(hbi_it->second);
            }
            // 写入当前句柄对应的镜像编号，供读写和属性查询反查。
            inode_by_hash[hash] = changed_inode;
            // 保存编号到当前句柄的反向映射，供以后改名或删除清理。
            hash_by_inode[changed_inode] = hash;
        }
    };
}

// 为块映射模式的每条连接注册 NFSv3 和挂载协议过程。
void nfs_block_procs(nfs_client_t *self)
{
    // 每项绑定程序号、版本、过程号、处理函数、编解码布局及当前连接。
    struct rpc_service_proc_t pt[] = {
        // 空调用复用公共应答，无需业务参数和结果编码器。
        {NFS_PROGRAM, NFS_V3, NFS3_NULL,          nfs3_null_proc,              NULL,                            0,                        NULL,                           0,                       self},
        // 将对象属性查询交给块映射的句柄解析流程。
        {NFS_PROGRAM, NFS_V3, NFS3_GETATTR,       block_nfs3_getattr_proc,     (xdrproc_t)xdr_GETATTR3args,     sizeof(GETATTR3args),     (xdrproc_t)xdr_GETATTR3res,     sizeof(GETATTR3res),     self},
        // 将文件长度设置交给镜像修改流程。
        {NFS_PROGRAM, NFS_V3, NFS3_SETATTR,       block_nfs3_setattr_proc,     (xdrproc_t)xdr_SETATTR3args,     sizeof(SETATTR3args),     (xdrproc_t)xdr_SETATTR3res,     sizeof(SETATTR3res),     self},
        // 按父目录和名称查找文件或目录句柄。
        {NFS_PROGRAM, NFS_V3, NFS3_LOOKUP,        block_nfs3_lookup_proc,      (xdrproc_t)xdr_LOOKUP3args,      sizeof(LOOKUP3args),      (xdrproc_t)xdr_LOOKUP3res,      sizeof(LOOKUP3res),      self},
        // 注册访问位查询，按请求掩码返回结果。
        {NFS_PROGRAM, NFS_V3, NFS3_ACCESS,        block_nfs3_access_proc,      (xdrproc_t)xdr_ACCESS3args,      sizeof(ACCESS3args),      (xdrproc_t)xdr_ACCESS3res,      sizeof(ACCESS3res),      self},
        // 让读链接请求取得明确的不支持状态。
        {NFS_PROGRAM, NFS_V3, NFS3_READLINK,      block_nfs3_readlink_proc,    (xdrproc_t)xdr_READLINK3args,    sizeof(READLINK3args),    (xdrproc_t)xdr_READLINK3res,    sizeof(READLINK3res),    self},
        // 将文件读路由到对齐读取和应答切片流程。
        {NFS_PROGRAM, NFS_V3, NFS3_READ,          block_nfs3_read_proc,        (xdrproc_t)xdr_READ3args,        sizeof(READ3args),        (xdrproc_t)xdr_READ3res,        sizeof(READ3res),        self},
        // 将文件写路由到读改写、扩容及稳定性处理流程。
        {NFS_PROGRAM, NFS_V3, NFS3_WRITE,         block_nfs3_write_proc,       (xdrproc_t)xdr_WRITE3args,       sizeof(WRITE3args),       (xdrproc_t)xdr_WRITE3res,       sizeof(WRITE3res),       self},
        // 普通文件创建对应默认池中的镜像创建。
        {NFS_PROGRAM, NFS_V3, NFS3_CREATE,        block_nfs3_create_proc,      (xdrproc_t)xdr_CREATE3args,      sizeof(CREATE3args),      (xdrproc_t)xdr_CREATE3res,      sizeof(CREATE3res),      self},
        // 新建目录由内存目录索引处理。
        {NFS_PROGRAM, NFS_V3, NFS3_MKDIR,         block_nfs3_mkdir_proc,       (xdrproc_t)xdr_MKDIR3args,       sizeof(MKDIR3args),       (xdrproc_t)xdr_MKDIR3res,       sizeof(MKDIR3res),       self},
        // 符号链接创建由专用过程返回不支持。
        {NFS_PROGRAM, NFS_V3, NFS3_SYMLINK,       block_nfs3_symlink_proc,     (xdrproc_t)xdr_SYMLINK3args,     sizeof(SYMLINK3args),     (xdrproc_t)xdr_SYMLINK3res,     sizeof(SYMLINK3res),     self},
        // 特殊节点创建由专用过程返回不支持。
        {NFS_PROGRAM, NFS_V3, NFS3_MKNOD,         block_nfs3_mknod_proc,       (xdrproc_t)xdr_MKNOD3args,       sizeof(MKNOD3args),       (xdrproc_t)xdr_MKNOD3res,       sizeof(MKNOD3res),       self},
        // 普通文件删除交给镜像删除命令。
        {NFS_PROGRAM, NFS_V3, NFS3_REMOVE,        block_nfs3_remove_proc,      (xdrproc_t)xdr_REMOVE3args,      sizeof(REMOVE3args),      (xdrproc_t)xdr_REMOVE3res,      sizeof(REMOVE3res),      self},
        // 目录删除先检查后代镜像，再撤销目录记录。
        {NFS_PROGRAM, NFS_V3, NFS3_RMDIR,         block_nfs3_rmdir_proc,       (xdrproc_t)xdr_RMDIR3args,       sizeof(RMDIR3args),       (xdrproc_t)xdr_RMDIR3res,       sizeof(RMDIR3res),       self},
        // 改名过程按对象类型选择单镜像修改或目录前缀迁移。
        {NFS_PROGRAM, NFS_V3, NFS3_RENAME,        block_nfs3_rename_proc,      (xdrproc_t)xdr_RENAME3args,      sizeof(RENAME3args),      (xdrproc_t)xdr_RENAME3res,      sizeof(RENAME3res),      self},
        // 硬链接请求由专用过程返回不支持。
        {NFS_PROGRAM, NFS_V3, NFS3_LINK,          block_nfs3_link_proc,        (xdrproc_t)xdr_LINK3args,        sizeof(LINK3args),        (xdrproc_t)xdr_LINK3res,        sizeof(LINK3res),        self},
        // 普通枚举使用仅包含基本目录项的编解码布局。
        {NFS_PROGRAM, NFS_V3, NFS3_READDIR,       block_nfs3_readdir_proc,     (xdrproc_t)xdr_READDIR3args,     sizeof(READDIR3args),     (xdrproc_t)xdr_READDIR3res,     sizeof(READDIR3res),     self},
        // 增强枚举使用带属性和句柄的目录项布局。
        {NFS_PROGRAM, NFS_V3, NFS3_READDIRPLUS,   block_nfs3_readdirplus_proc, (xdrproc_t)xdr_READDIRPLUS3args, sizeof(READDIRPLUS3args), (xdrproc_t)xdr_READDIRPLUS3res, sizeof(READDIRPLUS3res), self},
        // 文件系统容量查询复用公共统计过程。
        {NFS_PROGRAM, NFS_V3, NFS3_FSSTAT,        nfs3_fsstat_proc,            (xdrproc_t)xdr_FSSTAT3args,      sizeof(FSSTAT3args),      (xdrproc_t)xdr_FSSTAT3res,      sizeof(FSSTAT3res),      self},
        // 文件系统传输能力查询复用公共信息过程。
        {NFS_PROGRAM, NFS_V3, NFS3_FSINFO,        nfs3_fsinfo_proc,            (xdrproc_t)xdr_FSINFO3args,      sizeof(FSINFO3args),      (xdrproc_t)xdr_FSINFO3res,      sizeof(FSINFO3res),      self},
        // 路径及名称限制查询交给公共路径配置过程。
        {NFS_PROGRAM, NFS_V3, NFS3_PATHCONF,      nfs3_pathconf_proc,          (xdrproc_t)xdr_PATHCONF3args,    sizeof(PATHCONF3args),    (xdrproc_t)xdr_PATHCONF3res,    sizeof(PATHCONF3res),    self},
        // 未稳定写的后续提交交给公共同步过程并返回服务实例验证值。
        {NFS_PROGRAM, NFS_V3, NFS3_COMMIT,        nfs3_commit_proc,            (xdrproc_t)xdr_COMMIT3args,      sizeof(COMMIT3args),      (xdrproc_t)xdr_COMMIT3res,      sizeof(COMMIT3res),      self},
        // 挂载协议的空调用复用同一个无参数应答入口。
        {MOUNT_PROGRAM, MOUNT_V3, MOUNT3_NULL,    nfs3_null_proc,              NULL,                            0,                        NULL,                         0,                         self},
        // 挂载请求由公共过程返回后续路径解析使用的根句柄。
        {MOUNT_PROGRAM, MOUNT_V3, MOUNT3_MNT,     mount3_mnt_proc,             (xdrproc_t)xdr_nfs_dirpath,      sizeof(nfs_dirpath),      (xdrproc_t)xdr_nfs_mountres3, sizeof(nfs_mountres3),     self},
        // 挂载列表查询使用挂载协议的列表编码器。
        {MOUNT_PROGRAM, MOUNT_V3, MOUNT3_DUMP,    mount3_dump_proc,            NULL,                            0,                        (xdrproc_t)xdr_nfs_mountlist, sizeof(nfs_mountlist),     self},
        // 单路径卸载只解码目录路径，无业务结果正文。
        {MOUNT_PROGRAM, MOUNT_V3, MOUNT3_UMNT,    mount3_umnt_proc,            (xdrproc_t)xdr_nfs_dirpath,      sizeof(nfs_dirpath),      NULL,                         0,                         self},
        // 全部卸载过程不需要路径参数或业务结果正文。
        {MOUNT_PROGRAM, MOUNT_V3, MOUNT3_UMNTALL, mount3_umntall_proc,         NULL,                            0,                        NULL,                         0,                         self},
        // 导出查询通过公共过程返回可挂载的导出列表。
        {MOUNT_PROGRAM, MOUNT_V3, MOUNT3_EXPORT,  mount3_export_proc,          NULL,                            0,                        (xdrproc_t)xdr_nfs_exports,   sizeof(nfs_exports),       self},
    };
    // 逐项遍历本连接需要支持的全部过程描述。
    for (int i = 0; i < sizeof(pt)/sizeof(pt[0]); i++)
    {
        // 将描述复制到连接分派表，供收到 RPC 时按程序、版本和过程查找。
        self->proc_table.insert(pt[i]);
    }
}
