// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// NFS proxy over VitastorKV database - READ

#include <sys/time.h>

#include "nfs_proxy.h"
#include "nfs_kv.h"

// 每个 READ 请求用一份状态串联属性查询、数据读取、位置重查和最终回复。
struct nfs_kv_read_state
{
    // 原连接提供认证之外的传输上下文，并通向文件系统和集群客户端。
    nfs_client_t *self = NULL;
    // 保留原 RPC，供权限检查、缓冲登记和回复编码使用。
    rpc_op_t *rop = NULL;
    // 首次允许使用 KV 缓存，旧位置读到别的记录后改为直接查库。
    bool allow_cache = true;
    // 文件句柄中的逻辑 inode 也是核对共享记录归属的依据。
    inode_t ino = 0;
    // 文件内起点和请求长度均以字节计，共享读取会将长度裁到文件末尾。
    uint64_t offset = 0, size = 0;
    // 收到零或负错误码后组装回复并销毁本次读取状态。
    std::function<void(int)> cb;
    // state
    // 在续执行点接收属性查询状态或集群读取结果，负值表示失败。
    int res = 0;
    // 默认不报告文件结束，共享路径在起点到达末尾或请求越界时置位。
    int eof = 0;
    // 已解析的 inode 属性决定文件类型、访问权限、逻辑大小和共享位置。
    json11::Json ientry;
    // 保留上次查询的原始键值，重查时据此判断元数据是否发生变化。
    std::string ientry_text;
    // 独立 inode 读取使用按池粒度扩展后的字节长度和起点。
    uint64_t aligned_size = 0, aligned_offset = 0;
    // 保存分配时的缓冲首址，失败或重试时必须用该地址解除 RPC 登记。
    uint8_t *aligned_buf = NULL;
    // 当前提交给集群的读操作由它自己的完成回调释放。
    cluster_op_t *op = NULL;
    // 回复从缓冲内部的请求起点取数，跳过共享头或对齐前缀。
    uint8_t *buf = NULL;
    // 记录共享头失配次数，非零时启用重复元数据检查。
    int retry = 0;
};

// 向下取池对齐边界，让底层读区间覆盖请求的首字节。
#define align_down(size) ((size) & ~(st->self->parent->kvfs->pool_alignment-1))
// 向上取池对齐边界，将请求末端所在的不足一粒度部分也纳入读取。
#define align_up(size) (((size) + st->self->parent->kvfs->pool_alignment-1) & ~(st->self->parent->kvfs->pool_alignment-1))

// 依照回调给出的恢复点选择共享卷或独立 inode，并把读取结果交回原 RPC。
static void nfs_kv_continue_read(nfs_kv_read_state *st, int state)
{
    // 首次进入从文件偏移判断是否需要查找共享映射。
    if (state == 0)      {}
    // 共享候选文件的属性已返回，接着验证类型和位置。
    else if (state == 1) goto resume_1;
    // 共享卷数据已返回，接着检查记录头是否仍指向目标文件。
    else if (state == 2) goto resume_2;
    // 独立 inode 的读操作已结束，接着处理缓冲和回复。
    else if (state == 3) goto resume_3;
    // 为 RDMA 或鉴权补查的属性已返回，接着验证并缓存。
    else if (state == 4) goto resume_4;
    else
    {
        fprintf(stderr, "BUG: invalid state in nfs_kv_continue_read()");
        // 未定义的内部恢复点无法确定下一步，直接终止进程。
        abort();
    }
resume_0:
    // 只用起点加记录头与阈值比较，读请求跨过阈值也可能从共享文件开始。
    if (st->offset + sizeof(shared_file_header_t) < st->self->parent->kvfs->shared_inode_threshold)
    {
        // 查询文件 inode 的原值和解析属性，首次及失配重查共用这条路径。
        kv_read_inode(st->self->parent, st->ino, [st](int res, const std::string & value, json11::Json attrs)
        {
            // 先保存查询结果，避免将查库失败误判成映射没有变化。
            st->res = res;
            // 旧头失配后若成功查到完全相同的键值，继续按原映射读取仍无新依据。
            if (st->retry > 0 && !res && st->ientry_text == value)
            {
                fprintf(stderr, "Error: inode 0x%jx didn't change after retry - file data is lost?\n", st->ino);
                // 把无法解释的记录归属冲突作为数据读取错误上报。
                st->res = -EIO;
            }
            // 本轮原值成为下一次头失配时的比较基准。
            st->ientry_text = value;
            // 后续寻址使用本次返回的属性，允许文件已改用其他位置。
            st->ientry = attrs;
            // 从属性校验处继续，避免再次发起同一轮查询。
            nfs_kv_continue_read(st, 1);
        }, st->allow_cache);
        return;
resume_1:
        // 属性查询失败或目标不是普通文件时，不能按文件数据布局继续读取。
        if (st->res < 0 || kv_map_type(st->ientry["type"].string_value()) != NF3REG)
        {
            // 完成回调会删除状态，先把回调本身移到局部变量。
            auto cb = std::move(st->cb);
            // 保留实际查询错误，只有类型不合要求才返回参数错误。
            cb(st->res < 0 ? st->res : -EINVAL);
            return;
        }
        // 启用权限约束时，用请求携带的身份核对当前 inode 的读权限。
        if (st->self->parent->enforce_perms && !kv_is_accessible(st->rop->auth_sys, st->ientry, ACCESS3_READ))
        {
            auto cb = std::move(st->cb);
            // 拒绝请求后不访问共享卷或文件数据。
            cb(-EACCES);
            return;
        }
        // 只有元数据给出非零共享卷号才按记录头寻址，否则落到独立读取。
        if (st->ientry["shared_ino"].uint64_value() != 0)
        {
            // 起点已到或越过逻辑末尾时无需读取卷内记录。
            if (st->offset >= st->ientry["size"].uint64_value())
            {
                // 用零字节和 EOF 组合表示已无文件数据可返回。
                st->size = 0;
                st->eof = 1;
                auto cb = std::move(st->cb);
                // 文件末尾的空读按成功回复。
                cb(0);
                return;
            }
            // 为本次共享记录读取单独分配操作，重试时会重新构造。
            st->op = new cluster_op_t;
            {
                st->op->opcode = OSD_OP_READ;
                // 集群实际读取的是承载多个小文件的共享卷。
                st->op->inode = st->ientry["shared_ino"].uint64_value();
                // Always read including header to react if the file was possibly moved away
                // shared_offset 指向卷内记录头，不能直接加请求偏移后起读。
                auto read_offset = st->ientry["shared_offset"].uint64_value();
                // 将卷内记录头向前扩展到池允许的读取边界。
                st->op->offset = align_down(read_offset);
                // 头部不在对齐边界时，先接住记录之前的无关字节。
                if (st->op->offset < read_offset)
                {
                    // 把前缀导向废弃缓冲，使有效缓冲的第一个字节正好是记录头。
                    st->op->iov.push_back(st->self->parent->kvfs->scrap_block.data(),
                        read_offset-st->op->offset);
                }
                // 为校验记录头，需要从文件开头一直读取到请求结束位置。
                auto read_size = st->offset+st->size;
                // 只有请求终点严格越过文件大小才在此标记 EOF。
                if (read_size > st->ientry["size"].uint64_value())
                {
                    st->eof = 1;
                    // 回复长度只包括请求起点之后仍属于该文件的字节。
                    st->size = st->ientry["size"].uint64_value()-st->offset;
                    // 连同请求前缀读取时，文件内容最多取到逻辑末端。
                    read_size = st->ientry["size"].uint64_value();
                }
                // 将记录头计入有效接收区，供完成后验证魔数和文件编号。
                read_size += sizeof(shared_file_header_t);
                // 再次分配前，上一轮失配读取的缓冲必须已经释放。
                assert(!st->aligned_buf);
                // 按连接类型为头和文件前缀分配普通内存或 RDMA 内存，并登记到 RPC。
                st->aligned_buf = (uint8_t*)st->self->malloc_or_rdma(st->rop, read_size);
                // 回复视图跳过记录头和请求起点之前的文件内容。
                st->buf = st->aligned_buf + sizeof(shared_file_header_t) + st->offset;
                // 将需要保留的记录区接在可选的废弃前缀之后。
                st->op->iov.push_back(st->aligned_buf, read_size);
                // 以卷内绝对终点向上对齐，得到包含首尾补齐区的总读取字节数。
                st->op->len = align_up(read_offset+read_size) - st->op->offset;
                // 对齐后的终点超出有效记录区时还需接收尾部字节。
                if (read_offset+read_size < st->op->offset+st->op->len)
                {
                    // 尾部补齐数据同样放进废弃缓冲，避免写过有效区末端。
                    st->op->iov.push_back(st->self->parent->kvfs->scrap_block.data(),
                        st->op->offset+st->op->len - (read_offset+read_size));
                }
            }
            // 待读取结束后再验证共享记录，提交时还不能判断文件是否迁移。
            st->op->callback = [st](cluster_op_t *op)
            {
                // 足量读取归为零，其余结果原样保留，恢复处仅将负值视为失败。
                st->res = op->retval == op->len ? 0 : op->retval;
                // 结果已转存，释放读操作后仍由 RPC 保留接收缓冲。
                delete op;
                // 回到共享读取完成点，统一处理错误或检查记录归属。
                nfs_kv_continue_read(st, 2);
            };
            // 提交分段接收的卷读取，后续进度由操作回调驱动。
            st->self->parent->cli->execute(st->op);
            return;
resume_2:
            // 集群返回负错误时不能把缓冲解释为共享文件头。
            if (st->res < 0)
            {
                // 错误回复不携带文件内容，立即解除登记并释放接收区。
                st->self->free_or_rdma(st->rop, st->aligned_buf);
                st->aligned_buf = NULL;
                auto cb = std::move(st->cb);
                // 直接透传读取错误，只有头失配才走映射重查。
                cb(st->res);
                return;
            }
            // 对齐前缀已由其他向量接收，此处首址就是预期的记录头。
            auto hdr = ((shared_file_header_t*)st->aligned_buf);
            // 魔数不符或记录属于别的文件，都不能将后续字节交给当前请求。
            if (hdr->magic != SHARED_FILE_MAGIC_V1 || hdr->inode != st->ino)
            {
                // Got unrelated data - retry from the beginning
                fprintf(stderr, "Warning: got unrelated data for inode 0x%jx from shared inode"
                    " 0x%jx offset 0x%jx: probably a read/write conflict, retrying\n",
                    st->ino, st->ientry["shared_ino"].uint64_value(), st->ientry["shared_offset"].uint64_value());
                // 标记本次位置已失效，让下一轮查询检查原始键值是否改变。
                st->retry++;
                // 放弃这次读取的数据，防止旧缓冲被下一轮回复复用。
                st->self->free_or_rdma(st->rop, st->aligned_buf);
                st->aligned_buf = NULL;
                // 强制后续查询绕过 KV 缓存以观察可能已经发布的新映射。
                st->allow_cache = false;
                // 重新选择存储位置，沿用当前请求状态中已经裁剪的长度和 EOF。
                goto resume_0;
            }
            auto cb = std::move(st->cb);
            // 记录归属吻合后，才允许回复引用有效缓冲中的请求片段。
            cb(0);
            return;
        }
    }
    // 超出共享候选范围时，只有 RDMA 回复或权限检查需要先取得文件属性。
    else if (st->self->rdma_conn || st->self->parent->enforce_perms)
    {
        // Take ientry from read_hack_cache for RDMA connections or for the permission check
        {
            // 按逻辑 inode 查询代理维护的读属性缓存，避免每次都访问 KV。
            auto rh_it = st->self->parent->kvfs->read_hack_cache.find(st->ino);
            // 命中时直接复用属性，跳过下方的补查和类型验证。
            if (rh_it != st->self->parent->kvfs->read_hack_cache.end())
            {
                st->ientry = rh_it->second;
            }
        }
        // 缓存没有可用属性时必须等 KV 查询完成才能鉴权或构造 RDMA 属性。
        if (st->ientry.is_null())
        {
            // 此处只为独立读取补齐属性，无需保存原始文本用于共享头重试。
            kv_read_inode(st->self->parent, st->ino, [st](int res, const std::string & value, json11::Json attrs)
            {
                // 同时保存查询状态和属性，恢复时先判断结果再决定是否缓存。
                st->res = res;
                st->ientry = attrs;
                // 从补查后的类型检查继续，避开已经执行过的缓存查找。
                nfs_kv_continue_read(st, 4);
            }, st->allow_cache);
            return;
resume_4:
            // 查询失败或类型不是普通文件时，不把这份属性放入读缓存。
            if (st->res < 0 || kv_map_type(st->ientry["type"].string_value()) != NF3REG)
            {
                auto cb = std::move(st->cb);
                // 优先回传查询错误，类型不匹配则按无效参数结束。
                cb(st->res < 0 ? st->res : -EINVAL);
                return;
            }
            // 缓存通过类型校验的属性，后续请求仍用各自身份判断权限。
            st->self->parent->kvfs->read_hack_cache[st->ino] = st->ientry;
        }
        // 无论属性来自缓存还是补查，启用鉴权时都要核对本次请求的读权限。
        if (st->self->parent->enforce_perms && !kv_is_accessible(st->rop->auth_sys, st->ientry, ACCESS3_READ))
        {
            auto cb = std::move(st->cb);
            // 权限不足时在提交独立 inode 读取前返回拒绝访问。
            cb(-EACCES);
            return;
        }
    }
    // 独立文件以逻辑偏移直接寻址，读起点向下对齐到池粒度。
    st->aligned_offset = align_down(st->offset);
    // 从对齐后的起点覆盖到向上对齐的请求终点，此路径不按属性大小裁剪。
    st->aligned_size = align_up(st->offset+st->size) - st->aligned_offset;
    // 若由共享头重查切换到独立读取，旧接收区应已释放。
    assert(!st->aligned_buf);
    // 为整个对齐区间登记一个可供 RPC 回复继续引用的接收缓冲。
    st->aligned_buf = (uint8_t*)st->self->malloc_or_rdma(st->rop, st->aligned_size);
    // 从接收区跳过向前补齐的字节，定位客户端要求的第一个字节。
    st->buf = st->aligned_buf + st->offset - st->aligned_offset;
    // 构造直接访问文件自身数据的集群读操作。
    st->op = new cluster_op_t;
    st->op->opcode = OSD_OP_READ;
    // 独立存储使用文件句柄解析出的 inode，无须转换为共享卷号。
    st->op->inode = st->ino;
    // 向集群提交扩展后的字节区间，回复仍使用原请求视图。
    st->op->offset = st->aligned_offset;
    st->op->len = st->aligned_size;
    // 首尾补齐和实际数据一起接收到同一块内存。
    st->op->iov.push_back(st->aligned_buf, st->aligned_size);
    // 独立文件没有记录头，完成后只需依据读取结果收尾。
    st->op->callback = [st](cluster_op_t *op)
    {
        // 保存原始返回值后释放集群操作，接收区仍登记在 RPC 上。
        st->res = op->retval;
        delete op;
        // 恢复独立读取的完成分支，避免再次提交同一区间。
        nfs_kv_continue_read(st, 3);
    };
    // 向集群发出读取并交由完成回调继续本次请求。
    st->self->parent->cli->execute(st->op);
    return;
resume_3:
    // 只有负返回值进入失败清理，非负结果继续使用已有回复长度。
    if (st->res < 0)
    {
        // 读取失败时从 RPC 移除接收区并按连接类型释放。
        st->self->free_or_rdma(st->rop, st->aligned_buf);
        st->aligned_buf = NULL;
    }
    // 将完成函数移出即将被它销毁的请求状态。
    auto cb = std::move(st->cb);
    // 负错误原样交给协议层，非负读取结果统一转换为成功状态。
    cb(st->res < 0 ? st->res : 0);
    return;
}

// 接收 NFSv3 READ，验证句柄及长度，并在读取完成后将回复交给 RPC 层。
int kv_nfs3_read_proc(void *opaque, rpc_op_t *rop)
{
    // 从已解码的请求取得文件句柄、文件内偏移和所需字节数。
    READ3args *args = (READ3args*)rop->request;
    // 入口校验失败时直接使用 RPC 预留的结果区回复。
    READ3res *reply = (READ3res*)rop->reply;
    // 将 NFS 文件句柄还原为查询元数据和定位数据所需的 inode 编号。
    auto ino = kv_fh_inode(args->file);
    // 请求超过 128 MiB 或句柄无法解析出非零编号时，不分配读取状态。
    if (args->count > MAX_REQUEST_SIZE || !ino)
    {
        // 两种入口校验失败均向客户端报告无效参数。
        *reply = (READ3res){ .status = NFS3ERR_INVAL };
        // 立即编码并排入错误回复，后面没有异步读取需要等待。
        rpc_queue_reply(rop);
        // 告知 RPC 分派器本处理函数无需继续引用请求缓冲。
        return 0;
    }
    // 让跨越多个异步回调的读取上下文存活到最终回复入队。
    auto st = new nfs_kv_read_state;
    // 保存发起请求的连接和 RPC，完成时仍需选择原连接的传输方式。
    st->self = (nfs_client_t*)opaque;
    st->rop = rop;
    // 保存文件编号及逻辑字节区间，后续对齐不会改变请求起点。
    st->ino = ino;
    st->offset = args->offset;
    st->size = args->count;
    // 将所有读取终态汇入同一回复函数，统一交接数据并回收状态。
    st->cb = [st](int res)
    {
        // 从保留的 RPC 重新取得本次 READ 的结果区。
        READ3res *reply = (READ3res*)st->rop->reply;
        // 将内部完成码转换成客户端识别的 NFS 状态并初始化结果。
        *reply = (READ3res){ .status = vitastor_nfs_map_err(res) };
        // 失败回复不引用已经释放的接收缓冲。
        if (res == 0)
        {
            // 数据字段直接引用请求片段，避免复制头部和对齐填充。
            reply->resok.data.data = (char*)st->buf;
            // XDR 数据长度和 READ 返回计数都使用同一有效字节数。
            reply->resok.data.size = st->size;
            reply->resok.count = st->size;
            // 透传读取阶段作出的文件末尾判断。
            reply->resok.eof = st->eof;
            // RDMA 成功回复还需携带文件属性，维持接收端预期的数据位置。
            if (st->self->rdma_conn)
            {
                // FIXME Linux NFS RDMA transport has a bug - when the reply
                // doesn't contain post_op_attr, the data gets offsetted by
                // 84 bytes (size of attributes)...
                // So we have to fill it with RDMA. :-(
                // 明确标记后置属性存在，让编码器写出完整属性结构。
                reply->resok.file_attributes = (post_op_attr){
                    .attributes_follow = 1,
                    // 用逻辑文件编号和已取得的属性生成 NFS 属性，不暴露共享卷身份。
                    .attributes = get_kv_attributes(st->self->parent, st->ino, st->ientry),
                };
            }
        }
        // 将回复编码并交给连接发送路径，数据缓冲随 RPC 继续存活。
        rpc_queue_reply(st->rop);
        // 回复已不依赖读取状态，实际网络发送可以稍后完成。
        delete st;
    };
    if (st->self->parent->trace)
        fprintf(stderr, "[%d] READ %ju %ju+%ju\n", st->self->nfs_fd, st->ino, st->offset, st->size);
    // 从初始状态开始选择映射和读取方式。
    nfs_kv_continue_read(st, 0);
    // 让分派器标记此 RPC 引用了请求缓冲，供后续完成路径使用。
    return 1;
}
