// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// NFS proxy over VitastorKV database - GETATTR

#include <sys/time.h>

#include "nfs_proxy.h"
#include "nfs_kv.h"

// Attributes are always stored in the inode
// 读取 inode 原始值和解析后的属性，让查询和条件更新共用同一快照。
void kv_read_inode(nfs_proxy_t *proxy, uint64_t ino,
    std::function<void(int res, const std::string & value, json11::Json ientry)> cb,
    bool allow_cache)
{
    // 编号零不对应可查询的文件对象。
    if (!ino)
    {
        // Zero value can not exist
        // 直接回调不存在错误，原始值和属性均为空。
        cb(-ENOENT, "", json11::Json());
        // 无效编号不再提交数据库读取。
        return;
    }
    // 从完整编号生成包含池号的属性键。
    auto key = kv_inode_key(ino);
    // 按调用者的缓存选择发起读取，结果在回调中统一解析。
    proxy->db->get(key, [=](int res, const std::string & value)
    {
        // 只有根目录的属性键缺失才允许合成默认目录。
        if (ino == KV_ROOT_INODE && res == -ENOENT)
        {
            // Allow root inode to not exist
            // 以成功状态返回空原文和目录类型，后续比较写可识别尚未建键的根。
            cb(0, "", json11::Json(json11::Json::object{ { "type", "dir" } }));
            // 虚拟根已经交给调用者，无需再解析数据库返回值。
            return;
        }
        // 其他负结果保留数据库返回的具体错误。
        if (res < 0)
        {
            // 普通键缺失属于可预期结果，仅对其他读取错误记录诊断。
            if (res != -ENOENT)
                fprintf(stderr, "Error reading inode %s: %s (code %d)\n", kv_inode_key(ino).c_str(), strerror(-res), res);
            // 读取失败时不给调用方提供可用于更新的旧属性。
            cb(res, "", json11::Json());
            // 避免把读取错误继续当作 JSON 格式错误处理。
            return;
        }
        // 接收解析器对无效元数据的错误描述。
        std::string err;
        // 将数据库原文转换成供字段读取的 JSON 对象。
        auto attrs = json11::Json::parse(value, err);
        // 解析器报告错误时该记录不能作为有效属性使用。
        if (err != "")
        {
            fprintf(stderr, "Invalid JSON in inode %s = %s: %s\n", kv_inode_key(ino).c_str(), value.c_str(), err.c_str());
            // 将元数据格式损坏映射为输入输出错误。
            res = -EIO;
        }
        // 连同原始值交回结果，修改方可用它检查并发变化。
        cb(res, value, attrs);
    // 由数据库按本次读取要求决定是否允许缓存结果。
    }, allow_cache);
}

// 处理 NFSv3 属性查询，先验证句柄再读取并转换 inode。
int kv_nfs3_getattr_proc(void *opaque, rpc_op_t *rop)
{
    // 从过程表绑定的上下文取得当前客户端及所属代理。
    nfs_client_t *self = (nfs_client_t*)opaque;
    // 使用 RPC 层已解码的属性查询参数。
    GETATTR3args *args = (GETATTR3args*)rop->request;
    // 在本次 RPC 分配的结果区内构造回复。
    GETATTR3res *reply = (GETATTR3res*)rop->reply;
    // 复制客户端提供的对象句柄供验证和解析。
    std::string fh = args->object;
    // 把根句柄或普通句柄转换成完整对象编号。
    auto ino = kv_fh_inode(fh);
    if (self->parent->trace)
        fprintf(stderr, "[%d] GETATTR %ju\n", self->nfs_fd, ino);
    // 句柄标记无效或未解出非零编号时拒绝查询。
    if (!kv_fh_valid(fh) || !ino)
    {
        // 用参数无效状态回复，避免以零编号查库。
        *reply = (GETATTR3res){ .status = NFS3ERR_INVAL };
        // 立即编码并将错误回复交给发送队列。
        rpc_queue_reply(rop);
        // 同步拒绝后无需继续引用本次接收缓冲区。
        return 0;
    }
    // 默认不允许缓存，读取目标属性后再决定权限和回复内容。
    kv_read_inode(self->parent, ino, [=](int res, const std::string & value, json11::Json attrs)
    {
        if (self->parent->trace)
            fprintf(stderr, "[%d] GETATTR %ju -> %s\n", self->nfs_fd, ino, value.c_str());
        // 仅在读取成功且代理启用权限检查时核对请求者的读权限。
        if (res == 0 && self->parent->enforce_perms &&
            !kv_is_accessible(rop->auth_sys, attrs, ACCESS3_READ))
        {
            // 读权限不足时把成功读取转为访问被拒绝。
            res = -EACCES;
        }
        // 数据库读取、解析和权限错误共用失败回复路径。
        if (res < 0)
        {
            // 把负结果转换为 NFS 状态，失败回复不附带对象属性。
            *reply = (GETATTR3res){ .status = vitastor_nfs_map_err(-res) };
        }
        // 读取和必要的权限检查都通过后才返回属性。
        else
        {
            // 在成功结果中构造协议要求的对象属性。
            *reply = (GETATTR3res){
                // 标明此次属性查询成功。
                .status = NFS3_OK,
                // 选择 GETATTR 的成功结果分支。
                .resok = (GETATTR3resok){
                    // 补入文件系统标识、文件号及缺省属性后交给编码器。
                    .obj_attributes = get_kv_attributes(self->parent, ino, attrs),
                },
            };
        }
        // 两种结果都在读取回调内完成编码和排队。
        rpc_queue_reply(rop);
    });
    // 通知 RPC 层保留请求缓冲引用，发送完成另行回收。
    return 1;
}

// 汇总请求身份可获得的操作位，供 ACCESS 回复使用。
uint32_t kv_get_access(const authsys_parms & auth_sys, const json11::Json & attrs)
{
    // 权限缺失时目录采用 0755，其他对象采用 0644。
    uint32_t mode = attrs["mode"].is_null() ? (attrs["type"] == "dir" ? 0755 : 0644) : attrs["mode"].uint64_value();
    // 读取对象所有者编号，用于匹配请求用户。
    uint32_t uid = attrs["uid"].uint64_value();
    // 读取对象组编号，稍后与主组和附加组比对。
    uint32_t gid = attrs["gid"].uint64_value();
    // 从没有任何授权位开始累加。
    uint32_t access = 0;
    // 请求用户编号零走全部操作放行路径。
    if (!auth_sys.uid)
    {
        // 直接返回读、查找、修改、扩展、删除和执行六项权限。
        return (ACCESS3_READ|ACCESS3_LOOKUP|ACCESS3_MODIFY|ACCESS3_EXTEND|ACCESS3_DELETE|ACCESS3_EXECUTE);
    }
    // 请求者是所有者时先加入所有者权限。
    if (uid == auth_sys.uid)
    {
        // 所有者读位同时授予读取和名称查找。
        access |= ((mode & (1 << 8)) ? ACCESS3_READ|ACCESS3_LOOKUP : 0);
        // 所有者写位对应修改、扩展和删除。
        access |= ((mode & (1 << 7)) ? ACCESS3_MODIFY|ACCESS3_EXTEND|ACCESS3_DELETE : 0);
        // 所有者执行位单独授予执行操作。
        access |= ((mode & (1 << 6)) ? ACCESS3_EXECUTE : 0);
    }
    // 遍历请求身份携带的附加组，检查是否包含对象所属组。
    for (uint32_t i = 0; i < auth_sys.gids.gids_len; i++)
    {
        // 命中附加组时可沿用后面的主组权限分支。
        if (gid == auth_sys.gids.gids_val[i])
            // 将局部组号替换为请求主组号以表示已经匹配。
            gid = auth_sys.gid;
    }
    // 主组直接匹配或附加组匹配时都加入组权限。
    if (gid == auth_sys.gid)
    {
        // 组读位追加读取和查找能力。
        access |= ((mode & (1 << 5)) ? ACCESS3_READ|ACCESS3_LOOKUP : 0);
        // 组写位追加修改、扩展和删除能力。
        access |= ((mode & (1 << 4)) ? ACCESS3_MODIFY|ACCESS3_EXTEND|ACCESS3_DELETE : 0);
        // 组执行位追加执行能力。
        access |= ((mode & (1 << 3)) ? ACCESS3_EXECUTE : 0);
    }
    // 无论是否匹配所有者或组，都继续合并其他用户的读位。
    access |= ((mode & (1 << 2)) ? ACCESS3_READ|ACCESS3_LOOKUP : 0);
    // 其他用户写位也能为当前身份增加三类写操作。
    access |= ((mode & (1 << 1)) ? ACCESS3_MODIFY|ACCESS3_EXTEND|ACCESS3_DELETE : 0);
    // 最后合并其他用户的执行位。
    access |= ((mode & (1 << 0)) ? ACCESS3_EXECUTE : 0);
    // 返回各适用权限组的并集，由调用者判断与请求是否相交。
    return access;
}

// 针对单项 NFS 操作检查身份是否能命中任一适用权限位。
bool kv_is_accessible(const authsys_parms & auth_sys, const json11::Json & attrs, uint32_t access)
{
    // 使用与属性返回及权限汇总一致的缺省权限。
    uint32_t mode = attrs["mode"].is_null() ? (attrs["type"] == "dir" ? 0755 : 0644) : attrs["mode"].uint64_value();
    // 用户编号零无需检查模式位。
    if (!auth_sys.uid)
        // 直接允许该操作。
        return true;
    // 执行对应最低位，修改、扩展和删除对应写位，其余按读位检查。
    uint32_t mask = 1 << (access == ACCESS3_EXECUTE ? 0
        : (access == ACCESS3_MODIFY || access == ACCESS3_EXTEND || access == ACCESS3_DELETE ? 1 : 2));
    // 先检查其他用户权限，命中时不必再匹配身份。
    if (mode & mask)
        // 公共权限已经足以允许本次操作。
        return true;
    // 读取所有者编号，准备核对拥有者专属权限。
    uint32_t uid = attrs["uid"].uint64_value();
    // 将目标权限位左移六位，并同时要求请求用户是所有者。
    if ((mode & (mask << 6)) && (uint32_t)uid == auth_sys.uid)
        // 所有者权限满足后立即放行。
        return true;
    // 只有组权限包含目标位时才值得检查组成员资格。
    if ((mode & (mask << 3)))
    {
        // 读取对象所属组，供主组和附加组共同匹配。
        uint32_t gid = attrs["gid"].uint64_value();
        // 先检查请求者的主组是否匹配。
        if (gid == auth_sys.gid)
            // 主组拥有目标操作权限时直接放行。
            return true;
        // 主组未命中时再逐个检查附加组。
        for (uint32_t i = 0; i < auth_sys.gids.gids_len; i++)
            // 任一附加组与对象所属组一致即可使用组权限。
            if (gid == auth_sys.gids.gids_val[i])
                // 匹配成功后不再遍历剩余组号。
                return true;
    }
    // 公共权限、所有者权限和组权限均未命中时拒绝。
    return false;
}

// 响应客户端的访问能力探测，根据对象属性计算可用操作。
int kv_nfs3_access_proc(void *opaque, rpc_op_t *rop)
{
    // 从注册上下文取得当前连接，用于访问后端数据库。
    nfs_client_t *self = (nfs_client_t*)opaque;
    // 取出待检查的对象句柄和请求操作掩码。
    ACCESS3args *args = (ACCESS3args*)rop->request;
    // 取得 RPC 为 ACCESS 结果预留的存储区。
    ACCESS3res *reply = (ACCESS3res*)rop->reply;
    // 复制目标句柄供格式检查。
    std::string fh = args->object;
    // 解出包含池号的对象编号。
    auto ino = kv_fh_inode(fh);
    if (self->parent->trace)
        fprintf(stderr, "[%d] ACCESS %ju\n", self->nfs_fd, ino);
    // 无法识别句柄或编号为零时不能执行权限探测。
    if (!kv_fh_valid(fh) || !ino)
    {
        // 将无效对象标识报告为参数错误。
        *reply = (ACCESS3res){ .status = NFS3ERR_INVAL };
        // 直接排队发送错误回复。
        rpc_queue_reply(rop);
        // 此路径没有后续读取，不保留接收缓冲引用。
        return 0;
    }
    // 读取目标属性后计算权限，此过程不依赖强制权限检查开关。
    kv_read_inode(self->parent, ino, [=](int res, const std::string & value, json11::Json attrs)
    {
        if (self->parent->trace)
            fprintf(stderr, "[%d] ACCESS %ju -> %s\n", self->nfs_fd, ino, value.c_str());
        // 任何负读取结果均进入特殊失败处理，包括解析错误。
        if (res < 0)
        {
            // Broken inode (non-existing), allow only root access
            // 请求用户编号为零时即使属性读取失败也允许请求的操作。
            if (!rop->auth_sys.uid)
            {
                // 为该身份构造不依赖对象属性的成功回复。
                *reply = (ACCESS3res){
                    // 覆盖读取错误，对客户端报告访问探测成功。
                    .status = NFS3_OK,
                    .resok = (ACCESS3resok){
                        // 无法计算实际权限时原样返回客户端要求的操作位。
                        .access = args->access,
                    },
                };
            }
            // 非零用户不能绕过属性读取失败。
            else
            {
                // 保留后端错误对应的协议状态。
                *reply = (ACCESS3res){ .status = vitastor_nfs_map_err(-res) };
            }
        }
        // 属性可用时按请求身份计算允许的全部操作。
        else
        {
            // 合并所有者、组和其他用户权限，得到实际操作掩码。
            uint32_t actual = kv_get_access(rop->auth_sys, attrs);
            // 请求位与实际权限只要有一位相交就进入成功分支。
            if (args->access & actual)
            {
                // 在成功结果中携带服务端计算出的操作集合。
                *reply = (ACCESS3res){
                    // 部分请求位获准也会返回成功状态。
                    .status = NFS3_OK,
                    .resok = (ACCESS3resok){
                        // 返回完整实际掩码，未将其裁剪到客户端请求范围。
                        .access = actual,
                    },
                };
            }
            // 请求掩码为空或所有请求位均未获准时拒绝。
            else
            {
                // 构造不含成功权限集合的失败结果。
                *reply = (ACCESS3res){
                    // 向客户端报告访问被拒绝。
                    .status = NFS3ERR_ACCES,
                };
            }
        }
        // 在属性回调末尾统一编码并排队发送结果。
        rpc_queue_reply(rop);
    });
    // 保留 RPC 请求缓冲引用，供异步回调读取身份和请求掩码。
    return 1;
}
