// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// NFS proxy over Vitastor block images - header
// Presents all images as files
// Keeps image/file list in memory and is thus unsuitable for a large number of files

#pragma once

// 记录由镜像路径推导或由创建目录请求登记的虚拟目录属性。
struct nfs_dir_t
{
    // 代理运行期间分配的目录文件号，根目录固定为一。
    uint64_t id;
    // 保存目录已见的最大镜像配置修订号，枚举时用作续读验证值。
    uint64_t mod_rev;
    // 记录代理更新目录的实时时间，目录的三种 NFS 时间均从这里取得。
    timespec mtime;
};

// 用镜像编号和逻辑写入末端组成扩容等待队列的排序键。
struct extend_size_t
{
    // 完整镜像编号用于把同一文件的扩容请求排在一起。
    inode_t inode;
    // 本次写要求的最小文件长度，单位为字节，不含对齐填充。
    uint64_t new_size;
};

// 为扩容等待表定义顺序，使一次扩容能顺次找到覆盖范围内的写。
inline bool operator < (const extend_size_t &a, const extend_size_t &b)
{
    // 先按镜像编号分组，同一镜像内再按所需文件长度升序排列。
    return a.inode < b.inode || a.inode == b.inode && a.new_size < b.new_size;
}

// 为一笔越过文件末端的写保存原请求及扩容、数据写两路进度。
struct extend_write_t
{
    // 最后完成的一路通过该指针取得原 WRITE 请求和预填应答。
    rpc_op_t *rop;
    // 两项初始均为一，回调按非正值判断完成，扩容命令的错误码在写入时未取反。
    int resize_res, write_res; // 1 = started, 0 = completed OK, -errno = completed with error
};

// 合并同一镜像在一轮扩容期间收到的后续长度要求。
struct extend_inode_t
{
    // 分别记录当前目标和等待期间的最大后续目标，单位为字节，零表示未登记目标。
    uint64_t cur_extend = 0, next_extend = 0;
};

// 由代理持有并供各连接共享的块镜像命名空间及在途扩容状态。
struct block_fs_state_t
{
    // 导出根对应的镜像名前缀，非空时以一个斜杠结尾。
    std::string name_prefix;

    // filehandle = "S"+base64(sha256(full name with prefix)) or "roothandle" for mount root)
    // 根目录占用一号，其他目录从二号起按创建顺序领取编号。
    uint64_t next_dir_id = 2;
    // filehandle => dir with name_prefix
    // 按目录句柄反查含导出前缀的完整路径，挂载根另用专用句柄识别。
    std::map<std::string, std::string> dir_by_hash;
    // dir with name_prefix => dir info
    // 按完整路径保存目录属性并支持有序前缀枚举，空串对应挂载根。
    std::map<std::string, nfs_dir_t> dir_info;
    // filehandle => inode ID
    // 读写和属性过程由文件句柄反查当前镜像编号。
    std::map<std::string, inode_t> inode_by_hash;
    // inode ID => filehandle
    // 镜像改名或删除时按编号取回旧句柄，以便撤销旧的正向映射。
    std::map<inode_t, std::string> hash_by_inode;

    // inode extend requests in progress
    // 按镜像编号共用扩容进度，后来的写可提高下一轮目标。
    std::map<inode_t, extend_inode_t> extends;
    // 按镜像和所需长度保存每笔等待写，允许多笔请求具有相同目标。
    std::multimap<extend_size_t, extend_write_t> extend_writes;

    // 在加载镜像元数据前建立根目录并接入配置变更回调。
    void init(nfs_proxy_t *proxy, json11::Json cfg);
};

// 把正负两种错误码统一转换为 NFS 状态，零为成功，未知错误归为输入输出错误。
nfsstat3 vitastor_nfs_map_err(int err);
