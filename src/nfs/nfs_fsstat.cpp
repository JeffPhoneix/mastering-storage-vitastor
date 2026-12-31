// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// NFS proxy - common FSSTAT, FSINFO, PATHCONF

#include <sys/time.h>

#include "nfs_proxy.h"
#include "nfs_kv.h"

// Get file system statistics
// FSSTAT 从默认池的统计缓存估算文件系统容量，不依据请求句柄另选存储池。
int nfs3_fsstat_proc(void *opaque, rpc_op_t *rop)
{
    // 通过当前连接访问代理共享的默认池编号和统计快照。
    nfs_client_t *self = (nfs_client_t*)opaque;
    //FSSTAT3args *args = (FSSTAT3args*)rop->request;
    if (self->parent->trace)
        fprintf(stderr, "[%d] FSSTAT\n", self->nfs_fd);
    // 使用分发层为本次容量查询预留的 FSSTAT 响应区。
    FSSTAT3res *reply = (FSSTAT3res*)rop->reply;
    // 总量与空闲量都以字节计，缓存尚无该池记录时保留零值。
    uint64_t tbytes = 0, fbytes = 0;
    // 按启动时选定的池号查找由 etcd 初始读取和变更通知维护的统计。
    auto pst_it = self->parent->pool_stats.find(self->parent->default_pool_id);
    // 仅在池记录存在时折算容量，缺项不会触发现场查询或错误响应。
    if (pst_it != self->parent->pool_stats.end())
    {
        // 读取尚未扣除副本或纠删码开销的原始总容量。
        auto ttb = pst_it->second["total_raw_tb"].number_value();
        // 在原始容量单位下先减去已用量，得到待折算的空闲空间。
        auto ftb = (pst_it->second["total_raw_tb"].number_value() - pst_it->second["used_raw_tb"].number_value());
        // 总量除以原始容量与可用容量之比，再按每 TiB 为 2^40 字节换算，依赖比值非零。
        tbytes = ttb / pst_it->second["raw_to_usable"].number_value() * ((uint64_t)1<<40);
        // 空闲量按同一比例换算为整数字节，此处未对负差值另作修正。
        fbytes = ftb / pst_it->second["raw_to_usable"].number_value() * ((uint64_t)1<<40);
    }
    // 将容量估算与固定文件数量一起填入协议成功分支。
    *reply = (FSSTAT3res){
        // 即使默认池统计尚未到达，也以成功状态返回当前零值。
        .status = NFS3_OK,
        .resok = (FSSTAT3resok){
            .obj_attributes = {
                // 本次只报告文件系统统计，不附带被查询对象的属性。
                .attributes_follow = 0,
                //.attributes = get_root_attributes(self),
            },
            // 报告折算后的逻辑总字节数。
            .tbytes = tbytes, // total bytes
            // 从原始剩余空间估算整个文件系统的空闲字节数。
            .fbytes = fbytes, // free bytes
            // 当前用户可用量直接取全部空闲量，没有额外扣除用户配额。
            .abytes = fbytes, // available bytes
            // 按池号占用的位数给出固定文件总数，POOL_ID_BITS 为 16 时是 2^47。
            .tfiles = (size3)1 << (63-POOL_ID_BITS), // maximum total files
            // 空闲文件数沿用固定总数，没有从中减去已有文件。
            .ffiles = (size3)1 << (63-POOL_ID_BITS), // free files
            // 当前用户可创建的文件数也使用同一固定值。
            .afiles = (size3)1 << (63-POOL_ID_BITS), // available files
            // 统计不变时间设为零秒，不承诺当前容量在随后一段时间内保持不变。
            .invarsec = 0,
        },
    };
    // 直接编码缓存计算出的统计，不等待下一次池状态更新。
    rpc_queue_reply(rop);
    // 容量查询已完成，无需跨回调保留请求缓冲区。
    return 0;
}

// FSINFO 仅向使用挂载根句柄的请求公布传输参数与文件系统能力。
int nfs3_fsinfo_proc(void *opaque, rpc_op_t *rop)
{
    nfs_client_t *self = (nfs_client_t*)opaque;
    // 取出客户端用来查询文件系统能力的 fsroot 句柄。
    FSINFO3args *args = (FSINFO3args*)rop->request;
    // 成功参数和失败状态共用本次 FSINFO 响应区。
    FSINFO3res *reply = (FSINFO3res*)rop->reply;
    if (self->parent->trace)
        fprintf(stderr, "[%d] FSINFO %s\n", self->nfs_fd, std::string(args->fsroot).c_str());
    // 逐字节核对 MNT 返回的根句柄 R，普通文件或子目录句柄不会通过。
    if (args->fsroot != NFS_ROOT_HANDLE)
    {
        // 非根句柄返回参数无效，跳过所有传输能力字段。
        *reply = (FSINFO3res){ .status = NFS3ERR_INVAL };
    }
    // 根句柄匹配后直接公布代理的固定能力，无需访问后端对象。
    else
    {
        // Fill info
        // 通过局部假值表达不附加对象属性，兼容下方所述的旧编译器。
        bool_t x = FALSE;
        // 将读写协商参数、文件大小上限和特性标志组合成一次响应。
        *reply = (FSINFO3res){
            // 成功状态使编码器输出完整的 FSINFO 能力结构。
            .status = NFS3_OK,
            .resok = (FSINFO3resok){
                .obj_attributes = {
                    // Without at least one reference to a non-constant value (local variable or something else),
                    // with gcc 8 we get "internal compiler error: side-effects element in no-side-effects CONSTRUCTOR" here
                    // FIXME: get rid of this after raising compiler requirement
                    // 省略根目录属性，客户端只会收到后续能力字段。
                    .attributes_follow = x,
                    //.attributes = get_root_attributes(self),
                },
                // 向客户端公布单次 READ 最大传输量为 128 MiB。
                .rtmax = 128*1024*1024,
                // 建议读取量与公布的单次上限相同。
                .rtpref = 128*1024*1024,
                // 建议客户端按 4096 字节的倍数组织读取。
                .rtmult = 4096,
                // 单次 WRITE 公布的最大传输量同样为 128 MiB。
                .wtmax = 128*1024*1024,
                // 推荐写入量取完整的单次写入上限。
                .wtpref = 128*1024*1024,
                // 建议写入长度采用 4096 字节的倍数。
                .wtmult = 4096,
                // 目录读取的建议传输量为 128 字节，该值不表示目录项个数。
                .dtpref = 128,
                // 向客户端报告的最大文件长度为 2^63−1 字节。
                .maxfilesize = 0x7fffffffffffffff,
                // 秒和纳秒字段共同表示文件时间戳的最小变化粒度。
                .time_delta = {
                    // 时间粒度取整整一秒，没有附加的纳秒部分。
                    .seconds = 1,
                    .nseconds = 0,
                },
                // 公布符号链接支持，并声明文件系统内各对象的路径配置一致。
                .properties = FSF3_SYMLINK | FSF3_HOMOGENEOUS,
            },
        };
    }
    // 根句柄成功结果和非根句柄错误都在这里按状态编码并排队。
    rpc_queue_reply(rop);
    // 能力参数已写入响应区，无需保留输入句柄的存储空间。
    return 0;
}

// PATHCONF 以挂载根句柄为入口，公布名称、链接和属主变更方面的约定。
int nfs3_pathconf_proc(void *opaque, rpc_op_t *rop)
{
    nfs_client_t *self = (nfs_client_t*)opaque;
    // 读取客户端指定的对象句柄，作为是否返回路径配置的依据。
    PATHCONF3args *args = (PATHCONF3args*)rop->request;
    // 使用本次 PATHCONF 的响应区承载状态及可选的路径属性。
    PATHCONF3res *reply = (PATHCONF3res*)rop->reply;
    if (self->parent->trace)
        fprintf(stderr, "[%d] PATHCONF %s\n", self->nfs_fd, std::string(args->object).c_str());
    // 与 FSINFO 一样只接受固定根句柄 R，不解析其他对象的后端映射。
    if (args->object != NFS_ROOT_HANDLE)
    {
        // 句柄不匹配时回报参数无效，不输出名称与权限约定。
        *reply = (PATHCONF3res){ .status = NFS3ERR_INVAL };
    }
    // 根句柄通过检查后返回整套固定路径约定。
    else
    {
        // Fill info
        // 用局部假值关闭属性输出，同时避开下方记录的旧编译器问题。
        bool_t x = FALSE;
        // 一次填入客户端解释路径分量及名称比较规则所需的字段。
        *reply = (PATHCONF3res){
            // 选择 PATHCONF 成功分支，使后续配置参与编码。
            .status = NFS3_OK,
            .resok = (PATHCONF3resok){
                .obj_attributes = {
                    // Without at least one reference to a non-constant value (local variable or something else),
                    // with gcc 8 we get "internal compiler error: side-effects element in no-side-effects CONSTRUCTOR" here
                    // FIXME: get rid of this after raising compiler requirement
                    // 本次不附加根目录属性，避免为查询路径规则再获取对象信息。
                    .attributes_follow = x,
                    //.attributes = get_root_attributes(self),
                },
                // 向客户端报告的最大硬链接数固定为零。
                .linkmax = 0,
                // 单个路径分量的名称长度上限为 255 字节。
                .name_max = 255,
                // 声明超长名称应报错，不能静默截短后继续使用。
                .no_trunc = TRUE,
                // 对外报告未启用受限的属主变更语义。
                .chown_restricted = FALSE,
                // 名称比较区分大小写，大小写不同的拼写可以区分。
                .case_insensitive = FALSE,
                // 保存名称时保留调用方给出的原始大小写。
                .case_preserving = TRUE,
            },
        };
    }
    // 将路径配置或句柄错误交给同一个 PATHCONF 响应编码器。
    rpc_queue_reply(rop);
    // 处理结束后无需继续引用请求中的对象句柄。
    return 0;
}
