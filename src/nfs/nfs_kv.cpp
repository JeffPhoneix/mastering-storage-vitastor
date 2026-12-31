// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// NFS proxy over VitastorKV database - common functions

#include <sys/time.h>

#include "str_util.h"
#include "nfs_proxy.h"
#include "nfs_common.h"
#include "nfs_kv.h"

// 把元数据中的十进制时间字符串还原为 NFS 的秒和纳秒。
nfstime3 nfstime_from_str(const std::string & s)
{
    // 分别保存整数秒和不足一秒的部分。
    nfstime3 t;
    // 以小数点位置确定秒字段的结束处。
    auto p = s.find(".");
    // 带小数的时间需要按实际位数换算纳秒。
    if (p != std::string::npos)
    {
        // 用十进制解析小数点前的整秒。
        t.seconds = stoull_full(s.substr(0, p), 10);
        // 先把小数数字读入纳秒字段，再调整数量级。
        t.nseconds = stoull_full(s.substr(p+1), 10);
        // 保留小数位数，前导零也影响时间精度。
        p = s.size()-p-1;
        // 不足九位时逐位补足到纳秒精度。
        for (; p < 9; p++)
            // 每补一位就把当前数值放大十倍。
            t.nseconds *= 10;
        // 超过九位时逐位舍去末尾精度。
        for (; p > 9; p--)
            // 整数除法直接截去最低位。
            t.nseconds /= 10;
    }
    // 没有小数点时整个字符串表示秒数。
    else
    {
        // 按十进制读取完整的整秒值。
        t.seconds = stoull_full(s, 10);
        // 整秒时间的纳秒部分为零。
        t.nseconds = 0;
    }
    // 交给属性转换和时间比较路径使用。
    return t;
}

// 把系统时间编码成可存入属性 JSON 的紧凑十进制字符串。
static std::string timespec_to_str(timespec t)
{
    // 为整秒、小数点和纳秒数字预留临时空间。
    char buf[64];
    // 纳秒先固定写成九位，保留小数部分的前导零。
    snprintf(buf, sizeof(buf), "%ju.%09ju", t.tv_sec, t.tv_nsec);
    // 从格式化结果末尾查找可省略的数字。
    int l = strlen(buf);
    // 只要末尾仍是零就缩短有效小数部分。
    while (l > 0 && buf[l-1] == '0')
        // 退回一位但暂不改写缓冲区。
        l--;
    // 全部小数位被去掉时还要去掉小数点。
    if (l > 0 && buf[l-1] == '.')
        // 让整秒值最终只保留整数部分。
        l--;
    // 在裁剪后的边界终止字符串。
    buf[l] = 0;
    // 返回独立字符串供异步元数据操作持有。
    return buf;
}

// 将客户端提供的 NFS 时间转换为数据库统一格式。
std::string nfstime_to_str(nfstime3 t)
{
    // 把秒和纳秒分别交给通用时间编码器。
    return timespec_to_str((timespec){ .tv_sec = t.seconds, .tv_nsec = t.nseconds });
}

// 生成服务器当前时间对应的属性值。
std::string nfstime_now_str()
{
    // 暂存系统时钟返回的秒与纳秒。
    timespec t;
    // 使用实时时钟，使属性时间采用日历时间基准。
    clock_gettime(CLOCK_REALTIME, &t);
    // 与客户端指定的时间共用相同的字符串格式。
    return timespec_to_str(t);
}

// 把 inode 中的类型名称转换为 NFSv3 文件类型。
int kv_map_type(const std::string & type)
{
    // 空类型和显式普通文件类型都按常规文件返回。
    return (type == "" || type == "file" ? NF3REG :
        // 目录类型决定目录属性的默认权限和大小。
        (type == "dir" ? NF3DIR :
        // 块设备需要在属性中携带设备号。
        (type == "blk" ? NF3BLK :
        // 字符设备也通过设备号描述目标。
        (type == "chr" ? NF3CHR :
        // 符号链接交由客户端按链接类型解释。
        (type == "link" ? NF3LNK :
        // 套接字保留其独立的文件类型。
        (type == "sock" ? NF3SOCK :
        // 命名管道映射为 FIFO，其他未知名称返回负一。
        (type == "fifo" ? NF3FIFO : -1)))))));
}

// 以 inode 的 JSON 属性和代理文件系统标识组装 NFS 属性。
fattr3 get_kv_attributes(nfs_proxy_t *proxy, uint64_t ino, json11::Json attrs)
{
    // 先转换类型，后续默认值和设备字段都依赖它。
    auto type = kv_map_type(attrs["type"].string_value());
    // 读取权限位，稍后单独区分缺失字段和显式零权限。
    auto mode = attrs["mode"].uint64_value();
    // 取得硬链接计数，零值在回包时补为一。
    auto nlink = attrs["nlink"].uint64_value();
    // 先解析修改时间，供缺失的其他时间字段回退使用。
    nfstime3 mtime = nfstime_from_str(attrs["mtime"].string_value());
    // 未单独保存访问时间时沿用修改时间。
    nfstime3 atime = attrs["atime"].is_null() ? mtime : nfstime_from_str(attrs["atime"].string_value());
    // 未单独保存状态变更时间时也沿用修改时间。
    nfstime3 ctime = attrs["ctime"].is_null() ? mtime : nfstime_from_str(attrs["ctime"].string_value());
    // In theory we could store the binary structure itself, but JSON is simpler :-)
    // 把元数据字段逐项装入协议规定的属性结构。
    return (fattr3){
        // 仅对零类型补普通文件类型，其他映射值直接转换。
        .type = (type == 0 ? NF3REG : (ftype3)type),
        // 缺省目录权限为 0755，其他对象为 0644，显式零值仍保留。
        .mode = (attrs["mode"].is_null() ? (type == NF3DIR ? 0755 : 0644) : (uint32_t)mode),
        // 未记录链接数的对象至少向客户端报告一个链接。
        .nlink = (nlink == 0 ? 1 : (uint32_t)nlink),
        // 按协议的三十二位宽度返回所有者编号。
        .uid = (uint32_t)attrs["uid"].uint64_value(),
        // 按协议的三十二位宽度返回所属组编号。
        .gid = (uint32_t)attrs["gid"].uint64_value(),
        // 目录固定报告 4096 字节，其他对象使用逻辑长度。
        .size = (type == NF3DIR ? 4096 : attrs["size"].uint64_value()),
        // FIXME Counting actual used file size would require reworking statistics
        // 当前用报告的逻辑大小近似已占用字节数。
        .used = (type == NF3DIR ? 4096 : attrs["size"].uint64_value()),
        // 只有块设备和字符设备需要填入主次设备号。
        .rdev = (type == NF3BLK || type == NF3CHR
            // 将两个设备编号分别收窄到协议字段宽度。
            ? (specdata3){ (uint32_t)attrs["major"].uint64_value(), (uint32_t)attrs["minor"].uint64_value() }
            // 普通对象的设备描述保持全零。
            : (specdata3){}),
        // 同一导出文件系统的对象共用代理提供的标识。
        .fsid = proxy->fsid,
        // 用完整 inode 编号作为客户端识别对象的文件号。
        .fileid = ino,
        // 返回解析或回退得到的访问时间。
        .atime = atime,
        // 返回文件内容的修改时间。
        .mtime = mtime,
        // 返回属性状态最后变更的时间。
        .ctime = ctime,
    };
}

// 把父目录编号和文件名组合成可直接查找的目录项键。
std::string kv_direntry_key(uint64_t dir_ino, const std::string & filename)
{
    // encode as: d <length> <hex dir_ino> / <filename>
    // 临时缓冲区只需容纳目录前缀，文件名随后拼接。
    char key[24] = { 0 };
    // 先写十六进制目录编号，在第二个字符预留长度位置。
    snprintf(key, sizeof(key), "d-%jx/", dir_ino);
    // 扣除类型、长度占位和分隔符，得到目录编号的位数。
    int n = strnlen(key, sizeof(key)-1) - 3;
    // 一至九位的编号长度可直接用数字字符表示。
    if (n < 10)
        // 把位数写回占位位置，使同长度编号按十六进制排列。
        key[1] = '0'+n;
    // 编号达到十位后改用字母表示长度。
    else
        // 从大写字母 A 开始编码十及以上的位数。
        key[1] = 'A'+(n-10);
    // 追加原文件名，传入空名时得到整个目录的扫描前缀。
    return (char*)key + filename;
}

// 计算前缀扫描的排他上界，供目录和 inode 索引遍历使用。
std::string kv_prefix_end(const std::string & prefix)
{
    // 复制前缀，在副本上执行字节进位。
    std::string end = prefix;
    // 末尾的最大字节无法继续增加，逐个移除后向前进位。
    while (end.size() && (uint8_t)end.back() == 0xff)
        // 缩短上界，避免保留已进位的尾部字节。
        end.pop_back();
    // 仍有字节时才能构造有限的后继前缀。
    if (end.size())
        // 最后一个可增加的字节加一，越过所有同前缀键。
        end.back()++;
    // 空前缀或全为最大字节时返回空串。
    return end;
}

// 从扫描得到的目录项键中提取客户端可见的名称。
std::string kv_direntry_filename(const std::string & key)
{
    // decode as: d <length> <hex dir_ino> / <filename>
    // 查找目录编号与文件名之间的第一个分隔符。
    auto pos = key.find("/");
    // 找到分隔符才按目录项格式拆分。
    if (pos != std::string::npos)
        // 只保留分隔符之后的名称部分。
        return key.substr(pos+1);
    // 没有分隔符时原样返回输入键。
    return key;
}

// 为普通 inode 属性和共享卷索引生成带池号的键。
std::string kv_inode_prefix_key(uint64_t ino, const char *prefix)
{
    // 在调用者指定的前缀外预留编号和长度标记空间。
    int max = 32+strlen(prefix);
    // 暂存池号与池内编号的十六进制文本。
    char key[max];
    // 先拼接索引前缀和从完整编号提取的池号。
    snprintf(key, max, "%s%x", prefix, INODE_POOL(ino));
    // 记住池号结束位置，用于插入长度标记。
    int n = strnlen(key, max-1);
    // 跳过标记位置再写不含池号的 inode 编号。
    snprintf(key+n+1, max-n-1, "%jx", INODE_NO_POOL(ino));
    // 计算池内编号实际占用的十六进制位数。
    int m = strnlen(key+n+1, max-n-2);
    // 从 G 起偏移编码位数，使标记可与十六进制数字区分。
    key[n] = 'G'+m;
    // 返回由索引类别、池号、长度标记和池内编号组成的键。
    return std::string(key);
}

// 为属性读写选择普通 inode 索引。
std::string kv_inode_key(uint64_t ino)
{
    // 使用单字符前缀生成与共享卷索引分离的属性键。
    return kv_inode_prefix_key(ino, "i");
}

// 从指定前缀之后解出池号和池内编号，失败以零表示。
uint64_t kv_key_inode(const std::string & key, int prefix_len)
{
    // 键长不足以跳过指定前缀时无法读取编号。
    if (key.size() < prefix_len)
        // 用无效编号结束本次解析。
        return 0;
    // 暂存前缀后面的十六进制池号。
    uint32_t pool_id = 0;
    // 接收池号与池内编号之间的长度字符。
    char len_plus_g = 0;
    // 先独立保存池内编号，便于检查是否越过池位边界。
    uint64_t inode_id = 0;
    // 额外尝试读取一个字符，用来发现编号后的多余内容。
    char null_byte = 0;
    // 依次扫描池号、分隔字符和编号，未复核标记所表示的位数。
    int scanned = sscanf(key.c_str()+prefix_len, "%x%c%jx%c", &pool_id, &len_plus_g, &inode_id, &null_byte);
    // 要求正好读出三项，编号非零且没有占用池号位。
    if (scanned != 3 || !inode_id || INODE_POOL(inode_id) != 0)
        // 格式异常或池内编号越界时通知遍历方跳过该键。
        return 0;
    // 把已解析的池号重新合入完整 inode 编号。
    return INODE_WITH_POOL(pool_id, inode_id);
}

// 把完整 inode 编号编码成可交给 NFS 客户端的文件句柄。
std::string kv_fh(uint64_t ino)
{
    // 为句柄标记和十六进制编号预留空间。
    char key[32] = { 0 };
    // 使用 S 标记后接完整编号，保留其中的池号。
    snprintf(key, sizeof(key), "S%jx", ino);
    // 向查找和目录枚举路径返回句柄字符串。
    return key;
}

// 将挂载根句柄或普通文件句柄解析为内部编号。
uint64_t kv_fh_inode(const std::string & fh)
{
    // 挂载协议返回的根句柄采用单独的识别规则。
    if (fh == NFS_ROOT_HANDLE)
    {
        // 根目录固定对应编号一。
        return 1;
    }
    // 普通句柄需以 S 开头才尝试读取编号。
    else if (fh[0] == 'S')
    {
        // 解析失败时保留无效编号零。
        uint64_t ino = 0;
        // 从标记后读取十六进制数，此处未检查是否耗尽整个字符串。
        int r = sscanf(fh.c_str()+1, "%jx", &ino);
        // 成功读出一个数即可返回解析结果。
        if (r == 1)
            // 由上层决定是否再拒绝编号零。
            return ino;
    }
    // 未识别句柄或无法解析数字时返回零。
    return 0;
}

// 快速检查句柄标记，调用者仍需判断解出的编号。
bool kv_fh_valid(const std::string & fh)
{
    // 认可挂载根句柄和 S 前缀，不在这里校验后续数字。
    return fh == NFS_ROOT_HANDLE || fh[0] == 'S';
}

// 为使用键值文件系统的连接注册 NFSv3 和挂载过程。
void nfs_kv_procs(nfs_client_t *self)
{
    // 每项绑定程序号、版本、过程号、编解码器、缓冲大小和连接上下文。
    struct rpc_service_proc_t pt[] = {
        // 空调用只需应答，无需解码业务参数。
        {NFS_PROGRAM, NFS_V3, NFS3_NULL,        nfs3_null_proc,           NULL,                            0,                        NULL,                           0,                       self},
        // 属性查询由键值后端读取 inode 后组装回复。
        {NFS_PROGRAM, NFS_V3, NFS3_GETATTR,     kv_nfs3_getattr_proc,     (xdrproc_t)xdr_GETATTR3args,     sizeof(GETATTR3args),     (xdrproc_t)xdr_GETATTR3res,     sizeof(GETATTR3res),     self},
        // 属性修改进入带条件写入和缩短清理的状态机。
        {NFS_PROGRAM, NFS_V3, NFS3_SETATTR,     kv_nfs3_setattr_proc,     (xdrproc_t)xdr_SETATTR3args,     sizeof(SETATTR3args),     (xdrproc_t)xdr_SETATTR3res,     sizeof(SETATTR3res),     self},
        // 名称查找先解析目录项，再查询目标 inode。
        {NFS_PROGRAM, NFS_V3, NFS3_LOOKUP,      kv_nfs3_lookup_proc,      (xdrproc_t)xdr_LOOKUP3args,      sizeof(LOOKUP3args),      (xdrproc_t)xdr_LOOKUP3res,      sizeof(LOOKUP3res),      self},
        // 权限查询使用请求携带的身份和属性中的权限位。
        {NFS_PROGRAM, NFS_V3, NFS3_ACCESS,      kv_nfs3_access_proc,      (xdrproc_t)xdr_ACCESS3args,      sizeof(ACCESS3args),      (xdrproc_t)xdr_ACCESS3res,      sizeof(ACCESS3res),      self},
        // 读取符号链接时返回其记录的目标路径。
        {NFS_PROGRAM, NFS_V3, NFS3_READLINK,    kv_nfs3_readlink_proc,    (xdrproc_t)xdr_READLINK3args,    sizeof(READLINK3args),    (xdrproc_t)xdr_READLINK3res,    sizeof(READLINK3res),    self},
        // 数据读取按文件布局选择独占或共享存储位置。
        {NFS_PROGRAM, NFS_V3, NFS3_READ,        kv_nfs3_read_proc,        (xdrproc_t)xdr_READ3args,        sizeof(READ3args),        (xdrproc_t)xdr_READ3res,        sizeof(READ3res),        self},
        // 数据写入还负责维护长度和共享空间映射。
        {NFS_PROGRAM, NFS_V3, NFS3_WRITE,       kv_nfs3_write_proc,       (xdrproc_t)xdr_WRITE3args,       sizeof(WRITE3args),       (xdrproc_t)xdr_WRITE3res,       sizeof(WRITE3res),       self},
        // 普通文件创建需要分配编号并建立目录项。
        {NFS_PROGRAM, NFS_V3, NFS3_CREATE,      kv_nfs3_create_proc,      (xdrproc_t)xdr_CREATE3args,      sizeof(CREATE3args),      (xdrproc_t)xdr_CREATE3res,      sizeof(CREATE3res),      self},
        // 目录创建使用目录专用请求和回复结构。
        {NFS_PROGRAM, NFS_V3, NFS3_MKDIR,       kv_nfs3_mkdir_proc,       (xdrproc_t)xdr_MKDIR3args,       sizeof(MKDIR3args),       (xdrproc_t)xdr_MKDIR3res,       sizeof(MKDIR3res),       self},
        // 符号链接创建需要保存客户端指定的目标。
        {NFS_PROGRAM, NFS_V3, NFS3_SYMLINK,     kv_nfs3_symlink_proc,     (xdrproc_t)xdr_SYMLINK3args,     sizeof(SYMLINK3args),     (xdrproc_t)xdr_SYMLINK3res,     sizeof(SYMLINK3res),     self},
        // 特殊节点创建携带文件类型及可能的设备号。
        {NFS_PROGRAM, NFS_V3, NFS3_MKNOD,       kv_nfs3_mknod_proc,       (xdrproc_t)xdr_MKNOD3args,       sizeof(MKNOD3args),       (xdrproc_t)xdr_MKNOD3res,       sizeof(MKNOD3res),       self},
        // 文件删除交给键值后端维护目录项和链接计数。
        {NFS_PROGRAM, NFS_V3, NFS3_REMOVE,      kv_nfs3_remove_proc,      (xdrproc_t)xdr_REMOVE3args,      sizeof(REMOVE3args),      (xdrproc_t)xdr_REMOVE3res,      sizeof(REMOVE3res),      self},
        // 目录删除还需检查目标目录是否为空。
        {NFS_PROGRAM, NFS_V3, NFS3_RMDIR,       kv_nfs3_rmdir_proc,       (xdrproc_t)xdr_RMDIR3args,       sizeof(RMDIR3args),       (xdrproc_t)xdr_RMDIR3res,       sizeof(RMDIR3res),       self},
        // 重命名需要同时识别源目录项和目标目录项。
        {NFS_PROGRAM, NFS_V3, NFS3_RENAME,      kv_nfs3_rename_proc,      (xdrproc_t)xdr_RENAME3args,      sizeof(RENAME3args),      (xdrproc_t)xdr_RENAME3res,      sizeof(RENAME3res),      self},
        // 硬链接为已有 inode 建立另一条名称映射。
        {NFS_PROGRAM, NFS_V3, NFS3_LINK,        kv_nfs3_link_proc,        (xdrproc_t)xdr_LINK3args,        sizeof(LINK3args),        (xdrproc_t)xdr_LINK3res,        sizeof(LINK3res),        self},
        // 普通目录枚举返回名称及续读位置。
        {NFS_PROGRAM, NFS_V3, NFS3_READDIR,     kv_nfs3_readdir_proc,     (xdrproc_t)xdr_READDIR3args,     sizeof(READDIR3args),     (xdrproc_t)xdr_READDIR3res,     sizeof(READDIR3res),     self},
        // 增强目录枚举还可补齐各项的句柄和属性。
        {NFS_PROGRAM, NFS_V3, NFS3_READDIRPLUS, kv_nfs3_readdirplus_proc, (xdrproc_t)xdr_READDIRPLUS3args, sizeof(READDIRPLUS3args), (xdrproc_t)xdr_READDIRPLUS3res, sizeof(READDIRPLUS3res), self},
        // 空间统计复用代理的文件系统统计过程。
        {NFS_PROGRAM, NFS_V3, NFS3_FSSTAT,      nfs3_fsstat_proc,         (xdrproc_t)xdr_FSSTAT3args,      sizeof(FSSTAT3args),      (xdrproc_t)xdr_FSSTAT3res,      sizeof(FSSTAT3res),      self},
        // 文件系统能力查询使用通用协议实现。
        {NFS_PROGRAM, NFS_V3, NFS3_FSINFO,      nfs3_fsinfo_proc,         (xdrproc_t)xdr_FSINFO3args,      sizeof(FSINFO3args),      (xdrproc_t)xdr_FSINFO3res,      sizeof(FSINFO3res),      self},
        // 路径限制查询复用通用应答过程。
        {NFS_PROGRAM, NFS_V3, NFS3_PATHCONF,    nfs3_pathconf_proc,       (xdrproc_t)xdr_PATHCONF3args,    sizeof(PATHCONF3args),    (xdrproc_t)xdr_PATHCONF3res,    sizeof(PATHCONF3res),    self},
        // 提交请求交给通用同步过程等待集群操作完成。
        {NFS_PROGRAM, NFS_V3, NFS3_COMMIT,      nfs3_commit_proc,         (xdrproc_t)xdr_COMMIT3args,      sizeof(COMMIT3args),      (xdrproc_t)xdr_COMMIT3res,      sizeof(COMMIT3res),      self},
        // 挂载协议的空调用与 NFS 空调用共用处理器。
        {MOUNT_PROGRAM, MOUNT_V3, MOUNT3_NULL,    nfs3_null_proc,         NULL,                            0,                        NULL,                         0,                         self},
        // 挂载请求通过导出路径取得根句柄。
        {MOUNT_PROGRAM, MOUNT_V3, MOUNT3_MNT,     mount3_mnt_proc,        (xdrproc_t)xdr_nfs_dirpath,      sizeof(nfs_dirpath),      (xdrproc_t)xdr_nfs_mountres3, sizeof(nfs_mountres3),     self},
        // 挂载列表查询只需提供结果编码器。
        {MOUNT_PROGRAM, MOUNT_V3, MOUNT3_DUMP,    mount3_dump_proc,       NULL,                            0,                        (xdrproc_t)xdr_nfs_mountlist, sizeof(nfs_mountlist),     self},
        // 单路径卸载需要解码客户端提供的路径。
        {MOUNT_PROGRAM, MOUNT_V3, MOUNT3_UMNT,    mount3_umnt_proc,       (xdrproc_t)xdr_nfs_dirpath,      sizeof(nfs_dirpath),      NULL,                         0,                         self},
        // 全部卸载无需请求和结果数据结构。
        {MOUNT_PROGRAM, MOUNT_V3, MOUNT3_UMNTALL, mount3_umntall_proc,    NULL,                            0,                        NULL,                         0,                         self},
        // 导出查询通过挂载协议返回可用导出列表。
        {MOUNT_PROGRAM, MOUNT_V3, MOUNT3_EXPORT,  mount3_export_proc,     NULL,                            0,                        (xdrproc_t)xdr_nfs_exports,   sizeof(nfs_exports),       self},
    };
    // 遍历所有过程描述，建立当前连接自己的分派表。
    for (int i = 0; i < sizeof(pt)/sizeof(pt[0]); i++)
    {
        // 插入过程描述副本，供后续按程序、版本和过程号查找。
        self->proc_table.insert(pt[i]);
    }
}

// 在集群配置可用后定位元数据镜像并初始化文件系统运行状态。
void kv_fs_state_t::init(nfs_proxy_t *proxy, json11::Json cfg)
{
    // 保存代理入口，供数据库操作和定时回调访问集群资源。
    this->proxy = proxy;
    // 从默认数据池取得条带大小、对齐粒度和用途标记。
    auto & pool_cfg = proxy->cli->st_cli->pool_config.at(proxy->default_pool_id);
    // 优先把文件系统配置解释为完整的元数据镜像编号。
    fs_kv_inode = cfg["fs"].uint64_value();
    // 非零编号走直接指定镜像的路径。
    if (fs_kv_inode)
    {
        // 数字形式必须已经包含所属池号。
        if (!INODE_POOL(fs_kv_inode))
        {
            fprintf(stderr, "FS metadata inode number must include pool\n");
            // 缺少池号无法唯一定位镜像，终止启动。
            exit(1);
        }
    }
    // 没有得到非零编号时改按镜像名称查找。
    else
    {
        // 遍历集群客户端已经加载的镜像配置。
        for (auto & ic: proxy->cli->st_cli->inode_config)
        {
            // 仅接受与文件系统配置完全同名的镜像。
            if (ic.second.name == cfg["fs"].string_value())
            {
                // 采用配置表中的完整镜像编号。
                fs_kv_inode = ic.first;
                // 找到首个匹配项后停止扫描。
                break;
            }
        }
        // 名称未解析到镜像时不能打开元数据索引。
        if (!fs_kv_inode)
        {
            fprintf(stderr, "FS metadata image \"%s\" does not exist\n", cfg["fs"].string_value().c_str());
            // 终止初始化，避免以无效编号继续服务。
            exit(1);
        }
    }
    // 仅在配置表能找到元数据镜像时核对默认池用途。
    if (proxy->cli->st_cli->inode_config.find(fs_kv_inode) != proxy->cli->st_cli->inode_config.end())
    {
        // 取出元数据镜像名称，组成该文件系统的用途标识。
        auto & name = proxy->cli->st_cli->inode_config.at(fs_kv_inode).name;
        // 默认池的用途必须与当前文件系统名称一致。
        if (pool_cfg.used_for_app != "fs:"+name)
        {
            fprintf(stderr, "Please mark pool as used for this file system with `vitastor-cli modify-pool --used-for-app fs:%s %s`\n",
                name.c_str(), pool_cfg.name.c_str());
            // 用途不匹配时拒绝继续分配文件数据编号。
            exit(1);
        }
    }
    // 定位下一池的起始位置，向前寻找默认池已有的最大镜像号。
    auto img_it = proxy->cli->st_cli->inode_config.lower_bound(INODE_WITH_POOL(proxy->default_pool_id+1, 0));
    // 只有下界之前存在元素时才能回退迭代器。
    if (img_it != proxy->cli->st_cli->inode_config.begin())
    {
        // 检查排在下一池起点之前的最后一个镜像。
        img_it--;
        // 候选项还须不在表首且确实属于默认池。
        if (img_it != proxy->cli->st_cli->inode_config.begin() && INODE_POOL(img_it->first) == proxy->default_pool_id)
        {
            // 用已有镜像的池内编号加一抬高后续批量分配的基准。
            idgen[proxy->default_pool_id].min_id = INODE_NO_POOL(img_it->first) + 1;
        }
    }
    // 读取增强目录枚举同时查询属性的数量限制。
    readdir_getattr_parallel = cfg["readdir_getattr_parallel"].uint64_value();
    // 缺失或零值采用默认并发数。
    if (!readdir_getattr_parallel)
        // 默认最多并行发起八个属性查询。
        readdir_getattr_parallel = 8;
    // 显式配置的目录续读缓存上限允许为零。
    if (!cfg["max_open_readdir"].is_null())
    {
        // allow 0 for tests
        // 按配置限制保留的活跃目录扫描记录数。
        max_open_readdir = cfg["max_open_readdir"].uint64_value();
    }
    // 未设置上限时采用默认缓存规模。
    else
        // 默认保留一千条活跃扫描记录。
        max_open_readdir = 1000;
    // 读取每次向数据库预留的池内编号数量。
    id_alloc_batch_size = cfg["id_alloc_batch_size"].uint64_value();
    // 批量大小为零时无法推进分配边界。
    if (!id_alloc_batch_size)
        // 默认一次预留两百个编号。
        id_alloc_batch_size = 200;
    // 读取后台属性刷新周期，单位为毫秒。
    touch_interval = cfg["touch_interval"].uint64_value();
    // 未配置或设为零时采用默认周期。
    if (!touch_interval)
        // 默认每秒运行一次后台刷新。
        touch_interval = 1000; // ms
    // 非零周期低于一百毫秒时提升到下限。
    else if (touch_interval < 100)
        // 限制定时器最高触发频率。
        touch_interval = 100;
    // 把共享卷失效空间统计间隔折算为基础刷新周期数。
    volume_stats_interval_mul = cfg["volume_stats_interval"].uint64_value() / touch_interval;
    // 整除结果为零时仍需保留一次触发机会。
    if (!volume_stats_interval_mul)
        // 默认每轮刷新都汇总失效空间。
        volume_stats_interval_mul = 1;
    // 把共享卷活跃时间更新间隔换算为定时器轮数。
    volume_touch_interval_mul = cfg["volume_touch_interval"].uint64_value() / touch_interval;
    // 未配置或折算不足一轮时采用默认倍数。
    if (!volume_touch_interval_mul)
        // 默认每三十个基础周期更新共享卷活跃信息。
        volume_touch_interval_mul = 30;
    // 读取共享卷停止追加后参与整理的等待秒数。
    volume_untouched_sec = cfg["volume_untouched"].uint64_value();
    // 零值采用默认闲置时长。
    if (!volume_untouched_sec)
        // 默认要求共享卷闲置一天。
        volume_untouched_sec = 86400;
    // 过短的闲置阈值会被提升到一分钟。
    if (volume_untouched_sec < 60)
        // 以六十秒作为最小闲置时间。
        volume_untouched_sec = 60;
    // 读取触发共享卷整理的失效空间百分比，缺省为一半。
    defrag_percent = cfg["defrag_percent"].is_null() ? 50 : cfg["defrag_percent"].uint64_value();
    // 该字段为无符号数，负值判断不会成立。
    if (defrag_percent < 0)
        // 此分支意在将负百分比归零。
        defrag_percent = 0;
    // 百分比超过一百时限制在完整卷大小以内。
    if (defrag_percent > 100)
        // 将整理阈值封顶为百分之百。
        defrag_percent = 100;
    // 设置一次整理扫描读取的条带块数，缺省为十六。
    defrag_block_count = cfg["defrag_block_count"].is_null() ? 16 : cfg["defrag_block_count"].uint64_value();
    // 读取批次至少需要容纳一个条带块。
    if (defrag_block_count < 1)
        // 零块配置修正为一块。
        defrag_block_count = 1;
    // 限制单次扫描申请的块数上界。
    if (defrag_block_count > 1048576)
        // 扫描批次最多使用一百零四万八千五百七十六块。
        defrag_block_count = 1048576;
    // 设置整理过程中可同时在途的检查或迁移数量。
    defrag_iodepth = cfg["defrag_iodepth"].is_null() ? 16 : cfg["defrag_iodepth"].uint64_value();
    // 并发深度为零会使整理无法发起检查。
    if (defrag_iodepth < 1)
        // 至少允许一个整理任务推进。
        defrag_iodepth = 1;
    // 限制整理并发深度的最大配置值。
    if (defrag_iodepth > 1048576)
        // 将并发上限截到一百零四万八千五百七十六。
        defrag_iodepth = 1048576;
    // 以默认池的条带字节数作为文件数据块大小。
    pool_block_size = pool_cfg.pg_stripe_size;
    // 以位图粒度作为读写对齐所需的字节数。
    pool_alignment = pool_cfg.bitmap_granularity;
    // Open DB and wait
    // 保存数据库打开回调返回的状态码。
    int open_res = 0;
    // 单独记录回调是否到达，区分等待中和成功返回零。
    bool open_done = false;
    // 让元数据数据库复用代理已经启动的集群客户端。
    proxy->db = new vitastorkv_dbw_t(proxy->cli);
    // 准备数据库打开接口要求的字符串配置表。
    std::map<std::string, std::string> kv_cfg;
    // 逐项传递代理收到的配置。
    for (auto & kv: cfg.object_items())
    {
        // 将每个配置值转成数据库接口接收的文本形式。
        kv_cfg[kv.first] = kv.second.as_string();
    }
    // Open K/V DB
    // 在指定镜像上异步打开键值索引，回调引用当前栈上的等待状态。
    proxy->db->open(fs_kv_inode, kv_cfg, [&](int res)
    {
        // 标记本次打开操作已经回调。
        open_done = true;
        // 保存实际结果，供事件循环退出后检查。
        open_res = res;
    });
    // 在初始化返回前持续驱动打开请求直至回调到达。
    while (!open_done)
    {
        // 执行已经就绪的集群和数据库事件。
        proxy->ringloop->loop();
        // 本轮事件可能已经完成数据库打开。
        if (open_done)
            // 完成后直接退出，避免再等待无关事件。
            break;
        // 尚未完成时等待下一批可处理事件。
        proxy->ringloop->wait();
    }
    // 负结果表示数据库未能正常打开。
    if (open_res < 0)
    {
        fprintf(stderr, "Failed to open key/value filesystem metadata index: %s (code %d)\n",
            strerror(-open_res), open_res);
        // 缺少可用的元数据索引时终止启动。
        exit(1);
    }
    // Proceed
    // 扣除池号位后计算可用的最大池内编号。
    fs_inode_count = ((uint64_t)1 << (64-POOL_ID_BITS)) - 1;
    // 默认以一个条带块的字节数作为共享存储阈值。
    shared_inode_threshold = pool_block_size;
    // 显式配置可以覆盖默认值，包括把阈值设为零。
    if (!cfg["shared_inode_threshold"].is_null())
    {
        // 后续读写按该字节阈值判断是否考虑共享布局。
        shared_inode_threshold = cfg["shared_inode_threshold"].uint64_value();
    }
    // 准备至少一兆字节且不小于一个条带的补零缓冲区。
    zero_block.resize(pool_block_size < 1048576 ? 1048576 : pool_block_size);
    // 另备同等大小的缓冲区接收对齐读取中无需保留的字节。
    scrap_block.resize(pool_block_size < 1048576 ? 1048576 : pool_block_size);
    // 注册周期定时器，后续由事件循环触发批量属性更新。
    touch_timer_id = proxy->epmgr->tfd->set_timer(touch_interval, true, [this](int){ touch_inodes(); });
}

// 释放文件系统状态前撤销引用当前对象的周期回调。
kv_fs_state_t::~kv_fs_state_t()
{
    // 仅在代理存在且定时器已注册时执行注销。
    if (proxy && touch_timer_id >= 0)
    {
        // 从代理的定时器管理器移除后台刷新任务。
        proxy->epmgr->tfd->clear_timer(touch_timer_id);
        // 将句柄恢复为未注册状态。
        touch_timer_id = -1;
    }
}

// 按完整 inode 键提交属性替换，允许调用方提供旧值比较条件。
void kv_fs_state_t::write_inode(inode_t ino, json11::Json value, bool hack_cache, std::function<void(int)> cb, std::function<bool(int, const std::string &)> cas_cb)
{
    // 没有 RDMA 上下文时直接使用数据库写入回调。
    if (!proxy->rdma_context)
    {
        // 序列化新属性并把完成通知和比较函数原样交给数据库。
        proxy->db->set(kv_inode_key(ino), value.dump(), cb, cas_cb);
        // 该路径无需维护额外的读取属性缓存。
        return;
    }
    // FIXME Linux NFS RDMA transport has a bug - it corrupts the data (by offsetting it 84 bytes)
    // when the READ reply doesn't contain post_op_attr. So we have to fill post_op_attr with RDMA. :-(
    // So we at least cache it to not repeat K/V requests every read.
    // 提交写入前移除该 inode 的旧属性，避免继续命中旧副本。
    read_hack_cache.erase(ino);
    // 在数据库完成回调中决定是否保留本次写入的属性。
    proxy->db->set(kv_inode_key(ino), value.dump(), [=](int res)
    {
        // 调用方要求失效或写入未成功时都不能保留候选属性。
        if (hack_cache || res != 0)
            // 再次清除写入期间可能被其他读取填回的缓存。
            read_hack_cache.erase(ino);
        // 成功且未要求失效时允许读取路径复用新属性。
        else
            // 按完整 inode 编号缓存本次成功写入的 JSON。
            read_hack_cache[ino] = value;
        // 先完成缓存调整，再把数据库结果交给上层。
        cb(res);
    }, cas_cb);
}

// 对最新 inode 属性应用修改函数，并通过比较写防止覆盖并发更新。
void kv_fs_state_t::update_inode(inode_t ino, bool allow_cache, std::function<void(json11::Json::object &)> change, std::function<void(int)> cb)
{
    // FIXME: Use "update" query
    // 同时取得可解析的属性和用于逐字节比较的原始值。
    kv_read_inode(proxy, ino, [=](int res, const std::string & value, json11::Json attrs)
    {
        // 读取成功后才允许生成待写的新属性。
        if (!res)
        {
            // 开始修改前使读取路径持有的属性副本失效。
            read_hack_cache.erase(ino);
            // 复制对象字段，保留本次修改未涉及的元数据。
            auto ientry = attrs.object_items();
            // 让调用者在副本上实施本轮修改，冲突重试时会重新执行。
            change(ientry);
            // 为比较回调和完成回调共享一次写入的键存在状态。
            bool *found = new bool;
            // 未执行比较前先按键仍存在处理。
            *found = true;
            // 把修改后的对象封装成可序列化的 JSON 值。
            json11::Json ientry_json(ientry);
            // 向同一属性键提交带旧值比较的替换请求。
            proxy->db->set(kv_inode_key(ino), ientry_json.dump(), [=](int res)
            {
                // 完成时清除写入期间重新出现的缓存副本。
                read_hack_cache.erase(ino);
                // 比较阶段未找到原键时应停止更新该对象。
                if (!*found)
                    // 将比较失败改报键不存在，避免重试时重新创建已删对象。
                    res = -ENOENT;
                // 完成回调已取走比较结果，释放本轮共享标记。
                delete found;
                // 键仍存在但旧值已变化时需要重新合并。
                if (res == -EAGAIN)
                    // 关闭缓存重读属性，再把同一修改函数应用到新版本。
                    update_inode(ino, false, change, cb);
                // 没有重试且调用方提供了完成函数时才通知结果。
                else if (cb)
                    // 将最终写入结果或键缺失错误交还调用方。
                    cb(res);
            // 比较回调保留首次读取的原文和本轮键存在标记。
            }, [value, found](int res, const std::string & old_value)
            {
                // 记录比较时数据库是否仍能找到目标键。
                *found = res == 0;
                // 只有键存在且原文完全一致时才允许替换。
                return res == 0 && old_value == value;
            });
        }
        // 首次读取失败时跳过写入，检查是否需要上报错误。
        else if (cb)
        {
            // 把读取失败直接交给调用者，不在此处循环重试。
            cb(res);
        }
    // 首次读取是否允许使用数据库缓存由调用方指定。
    }, allow_cache);
}

// 定时刷新文件时间、共享卷失效空间和当前追加位置。
void kv_fs_state_t::touch_inodes()
{
    // Clear RDMA read fattr3 "hack" cache every second
    // 每次定时触发都清空读取属性缓存，实际间隔由配置决定。
    read_hack_cache.clear();
    // 取走本轮待更新时间的编号集合，后续新请求可进入下一批。
    std::set<inode_t> q = std::move(touch_queue);
    // 对每个去重后的 inode 独立发起异步更新。
    for (auto ino: q)
    {
        // 允许首次读取命中缓存，比较冲突仍由更新函数重读。
        update_inode(ino, true, [](json11::Json::object & ientry)
        {
            // 用同一次取时结果更新内容修改时间和状态变更时间。
            ientry["mtime"] = ientry["ctime"] = nfstime_now_str();
            // 修改后移除独占创建使用的校验值。
            ientry.erase("verf");
        // 本轮不等待单个时间更新，也未注册最终失败回调。
        }, NULL);
    }
    // 累计到统计周期后才提交共享卷失效字节增量。
    if (++volume_stats_ctr >= volume_stats_interval_mul)
    {
        // 当前轮已经触发汇总，重新开始计数。
        volume_stats_ctr = 0;
        // 移出累计增量，使新发生的失效空间留给后续批次。
        auto shr = std::move(volume_removed);
        // 逐卷处理已经汇总的失效字节数。
        for (auto & sp: shr)
        {
            // 按值保存该卷增量，保证异步重读时仍能使用同一数值。
            update_inode(sp.first, true, [removed = sp.second](json11::Json::object & ientry)
            {
                // 在最新已记录的失效字节数上累加本轮增量。
                ientry["removed"] = ientry["removed"].uint64_value() + removed;
            // 未设置最终回调，失败时这里不会把增量重新放回队列。
            }, NULL);
        }
    }
    // 用递增前的计数判断周期，只有存在当前共享卷时才更新。
    if (!((volume_touch_ctr++) % volume_touch_interval_mul) && cur_shared_inode)
    {
        // 已触发本轮更新，从一开始计算下一周期。
        volume_touch_ctr = 1;
        // 捕获此刻的追加偏移，异步更新期间后续分配不会改变该快照。
        update_inode(cur_shared_inode, true, [size = cur_shared_offset](json11::Json::object & ientry)
        {
            // 记录共享卷最近一次保持活跃的服务器时间。
            ientry["opentime"] = nfstime_now_str();
            // 用捕获的追加末端作为共享卷已分配范围的字节长度。
            ientry["size"] = size;
        // 提交后不等待该卷更新完成，定时任务可以结束。
        }, NULL);
    }
}
