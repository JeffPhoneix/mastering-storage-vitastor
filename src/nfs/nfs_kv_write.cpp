// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// NFS proxy over VitastorKV database - WRITE

#include <sys/time.h>

#include "nfs_proxy.h"
#include "nfs_kv.h"

// FIXME: Implement fsck for vitastor-fs and for vitastor-kv

// 一笔客户端写入或后台迁移共用此状态，跨异步回调保留数据和元数据快照。
struct nfs_kv_write_state
{
    // 通过代理访问集群客户端、键值数据库和文件系统共享状态。
    nfs_proxy_t *proxy = NULL;
    // 保留客户端请求以检查身份并填写回复，后台迁移没有对应的 RPC。
    rpc_op_t *rop = NULL;
    // 记录文件句柄或共享记录头指向的逻辑文件编号。
    uint64_t ino = 0;
    // 分别保存文件内起始字节偏移和实际要写入的字节数。
    uint64_t offset = 0, size = 0;
    // 标记调用者是否要求稳定写入，供同步判断和回复使用。
    bool stable = false;
    // 借用请求中的数据缓冲区，后台迁移没有新增数据。
    uint8_t *buf = NULL;
    // 非零时指定整理任务希望迁出的共享卷编号。
    uint64_t force_move_from_inode = 0; // force move from this shared inode ID
    // 用共享记录头的字节偏移进一步核对待迁移的位置。
    uint64_t force_move_from_offset = 0;
    // 终结回调接收零或负错误码，并负责释放本次请求状态。
    std::function<void(int res)> cb;
    // state
    // 普通写首次允许读取缓存，发现共享头不符后改为直接重读。
    bool allow_cache = true;
    // 主结果保存当前阶段状态，辅助结果区分条件更新失败的具体原因。
    int res = 0, res2 = 0;
    // 统计尚未完成的写分片，拆分期间还会额外占用一个计数。
    int waiting = 0;
    // 保留读到的原始属性文本，供后续条件写逐字比较。
    std::string ientry_text;
    // 保存解析后的文件属性，决定存储位置及需要保留的旧数据。
    json11::Json ientry;
    // 目标文件长度取原长度和本次写入末端的较大值，单位为字节。
    uint64_t new_size = 0;
    // 预留对齐长度字段，本文件实际使用各写入阶段的局部长度。
    uint64_t aligned_size = 0;
    // 暂存从共享卷读出的旧文件正文，由写入状态负责释放。
    uint8_t *aligned_buf = NULL;
    // 记录旧正文缓冲区的字节容量，拼接数据前据此核对边界。
    uint64_t aligned_buf_size = 0;
    // 累计共享头不匹配后的重读次数，用于识别映射未变化的情况。
    int retry = 0;
    // new shared parameters
    // 记录新共享卷编号、记录头字节位置和包含记录头的预留字节数。
    uint64_t shared_inode = 0, shared_offset = 0, shared_alloc = 0;
    // 保存查询逻辑文件所得的即时提交策略，供后续同步和回复判断。
    bool was_immediate = false;
    // 两个槽位分别保存首尾未对齐区间的读改写上下文。
    nfs_rmw_t rmw[2];
    // 读旧记录时接收共享头，写新记录时保存供向量引用的头部。
    shared_file_header_t shdr;
    // 指向按逻辑文件编号合并的扩容状态，等待期间由引用计数保留。
    kv_inode_extend_t *ext = NULL;

    // 请求终结时回收仍由状态持有的旧正文缓冲区。
    ~nfs_kv_write_state()
    {
        // 仅在前面的写入或错误路径尚未释放缓冲区时清理。
        if (aligned_buf)
        {
            // 释放为了迁移或拼接旧内容而分配的内存。
            free(aligned_buf);
            // 清除已释放的缓冲区地址。
            aligned_buf = NULL;
        }
    }
};

// 按存储池对齐粒度向下取整，得到覆盖目标字节的起点。
#define align_down(size) ((size) & ~(st->proxy->kvfs->pool_alignment-1))
// 按存储池对齐粒度向上取整，得到覆盖目标区间的末端。
#define align_up(size) (((size) + st->proxy->kvfs->pool_alignment-1) & ~(st->proxy->kvfs->pool_alignment-1))

// 异步操作完成后携带恢复编号回到同一写入状态机。
static void nfs_kv_continue_write(nfs_kv_write_state *st, int state);

// 从当前共享卷末尾划出容纳文件头和新正文的空间。
static void allocate_shared_space(nfs_kv_write_state *st)
{
    // 读取当前卷的追加位置和池对齐粒度。
    auto kvfs = st->proxy->kvfs;
    // 把本次分配绑定到当前共享卷，供后续写入和映射更新使用。
    st->shared_inode = kvfs->cur_shared_inode;
    // 头部加正文不足三个对齐单元时，按整条记录计算占用。
    if (st->new_size < 3*kvfs->pool_alignment - sizeof(shared_file_header_t))
    {
        // Allocate as is, without alignment if file is smaller than 3*4kb - 24
        // 小记录从当前追加位置直接放置共享头。
        st->shared_offset = kvfs->cur_shared_offset;
        // 将头部与正文合计长度向上取整，尾部留作填充。
        st->shared_alloc = align_up(sizeof(shared_file_header_t) + st->new_size);
    }
    // 较大记录优先让正文起点落在对齐边界上。
    else
    {
        // Try to skip some space to store data aligned
        // 先对齐预期正文起点，再向前留出共享头的字节数。
        st->shared_offset = align_up(kvfs->cur_shared_offset + sizeof(shared_file_header_t)) - sizeof(shared_file_header_t);
        // 预留完整头部及向上取整后的正文空间。
        st->shared_alloc = sizeof(shared_file_header_t) + align_up(st->new_size);
    }
    // 推进全局追加位置，使下一笔分配避开本次预留区间。
    st->proxy->kvfs->cur_shared_offset = st->shared_offset + st->shared_alloc;
}

// 共享卷创建结束后，将同一创建结果分发给排队的写请求。
static void finish_allocate_shared(nfs_proxy_t *proxy, int res)
{
    // 使用局部队列保存本轮等待者，允许恢复时出现新的分配请求。
    std::vector<shared_alloc_queue_t> waiting;
    // 先移走原队列，避免回调重入时改动正在遍历的容器。
    waiting.swap(proxy->kvfs->allocating_shared);
    // 依次为每个等待者分配空间或传递创建错误。
    for (auto & w: waiting)
    {
        // 取回入队时保存的单笔写入状态。
        auto st = w.st;
        // 将共享卷创建结果交给该请求的恢复分支。
        st->res = res;
        // 只有两个共享卷登记步骤成功后才为排队请求划分空间。
        if (res == 0)
        {
            // 按每笔请求的目标文件长度依次推进追加位置。
            allocate_shared_space(st);
        }
        // 恢复入队时指定的阶段，由各请求分别处理成功或失败。
        nfs_kv_continue_write(w.st, w.state);
    }
}

// 复用当前共享卷，缺少卷时让首个等待者负责申请和登记。
static void allocate_shared_inode(nfs_kv_write_state *st, int state)
{
    // 当前卷编号为零表示需要发起或等待共享卷创建。
    if (st->proxy->kvfs->cur_shared_inode == 0)
    {
        // 同时保存请求和恢复编号，创建完成后从原阶段继续。
        st->proxy->kvfs->allocating_shared.push_back({ st, state });
        // 已有请求负责申请编号时，后来者只需等待统一通知。
        if (st->proxy->kvfs->allocating_shared.size() > 1)
        {
            // 避免为同一批等待请求重复发起编号分配。
            return;
        }
        // 从默认存储池申请可用于共享卷的新 inode 编号。
        allocate_new_id(st->proxy, st->proxy->default_pool_id, [st](int res, uint64_t new_id)
        {
            // 编号申请失败时还没有可登记的共享卷。
            if (res < 0)
            {
                // 把编号分配错误交给本轮全部等待者。
                finish_allocate_shared(st->proxy, res);
                // 停止创建，避免用无效编号写入数据库。
                return;
            }
            // 先将新编号设为当前卷，后续登记失败时再撤销。
            st->proxy->kvfs->cur_shared_inode = new_id;
            // 重置当前卷的定期属性刷新计数。
            st->proxy->kvfs->volume_touch_ctr = 0;
            // 新卷从零字节处开始追加记录。
            st->proxy->kvfs->cur_shared_offset = 0;
            // 先向 inode 键写入共享卷类型，完成后再建共享卷索引。
            st->proxy->db->set(
                // 以新编号生成属性键，并将类型标记为共享卷。
                kv_inode_key(new_id), json11::Json(json11::Json::object{ { "type", "shared" } }).dump(),
                // 根据属性键的条件写结果决定是否继续登记索引。
                [st](int res)
                {
                    // 属性登记失败时不能继续使用这个新卷。
                    if (res < 0)
                    {
                        // 清空当前卷编号，使后续申请能够重新开始。
                        st->proxy->kvfs->cur_shared_inode = 0;
                        // 让已排队请求收到属性登记错误。
                        finish_allocate_shared(st->proxy, res);
                    }
                    // 属性已经建立后再登记供共享卷扫描使用的索引键。
                    else
                    {
                        // 向数据库写入以共享卷为前缀的独立索引项。
                        st->proxy->db->set(
                            // 按当前共享卷编号构造可枚举的索引键。
                            kv_inode_prefix_key(st->proxy->kvfs->cur_shared_inode, "shared"),
                            // 索引仅需占位值，写入回调负责结束本轮分配。
                            "{}", [st](int res)
                            {
                                // 索引写失败时撤销当前卷选择，已写的属性键在这里没有删除。
                                if (res < 0)
                                    // 使下一次分配重新申请共享卷。
                                    st->proxy->kvfs->cur_shared_inode = 0;
                                // 无论登记结果如何，都通知已排队的请求。
                                finish_allocate_shared(st->proxy, res);
                            }
                        );
                    }
                },
                // 创建属性前检查数据库中的旧键状态，防止覆盖已有 inode。
                [](int res, const std::string & old_value)
                {
                    // 只接受键不存在的结果，其他情况拒绝本次创建。
                    return res == -ENOENT;
                }
            );
        });
    }
    // 已有当前卷时直接从其追加位置划出空间。
    else
    {
        // 清除上一阶段结果，表示本次复用无需等待建卷。
        st->res = 0;
        // 按当前请求的目标长度计算记录位置和容量。
        allocate_shared_space(st);
        // 直接恢复调用者给出的阶段，此路径可能同步完成。
        nfs_kv_continue_write(st, state);
    }
}

// 提交一段集群写入，调用者负责准备数据向量，最后一个分片完成后续行。
static void nfs_do_write(uint64_t ino, uint64_t offset, uint64_t size, std::function<void(cluster_op_t *op)> prepare, nfs_kv_write_state *st, int state)
{
    // 为该段写入独立分配操作对象，由完成回调回收。
    auto op = new cluster_op_t;
    // 指定集群操作为数据写入。
    op->opcode = OSD_OP_WRITE;
    // 目标可能是共享卷，也可能是逻辑文件自己的 inode。
    op->inode = ino;
    // 传递目标 inode 内的实际字节偏移。
    op->offset = offset;
    // 写入长度包含调用者安排的共享头或对齐填充。
    op->len = size;
    // 提交前同步组装该段使用的数据向量。
    prepare(op);
    // 先计入在途操作，避免回调先于计数登记发生。
    st->waiting++;
    // 回调保留写入状态和本轮全部分片完成后的恢复编号。
    op->callback = [st, state](cluster_op_t *op)
    {
        // 只有返回字节数等于请求长度才算完整写入。
        if (op->retval != op->len)
        {
            // 将非负短写转成输入输出错误，负错误码按原值保留。
            st->res = op->retval >= 0 ? -EIO : op->retval;
        }
        // 集群已返回结果，可以释放本段的操作对象。
        delete op;
        // 每个完成的写分片只注销一次在途计数。
        st->waiting--;
        // 其他分片或拆分过程尚未结束时不能推进状态机。
        if (!st->waiting)
        {
            // 由最后一个完成者处理本轮汇总结果。
            nfs_kv_continue_write(st, state);
        }
    };
    // 将操作交给集群客户端，实际完成由回调通知。
    st->proxy->cli->execute(op);
}

// 解除共享前，将旧正文从文件起点写回独立 inode。
static void nfs_do_unshare_write(nfs_kv_write_state *st, int state)
{
    // 只复制旧文件的逻辑长度，本次新增内容稍后另写。
    uint64_t size = st->ientry["size"].uint64_value();
    // 将复制长度补齐到存储池要求的写入粒度。
    uint64_t aligned_size = align_up(size);
    // 以独立文件编号为目标，从零偏移提交旧正文。
    nfs_do_write(st->ino, 0, aligned_size, [&](cluster_op_t *op)
    {
        // 确认共享读取缓冲区足以提供整份旧文件。
        assert(size <= st->aligned_buf_size);
        // 正文直接引用已读入的内存，保留到写回完成。
        op->iov.push_back(st->aligned_buf, size);
        // 旧长度未对齐时还需提供尾部填充。
        if (aligned_size > size)
            // 用公共零块补齐最后一个写入单元。
            op->iov.push_back(st->proxy->kvfs->zero_block.data(), aligned_size-size);
    }, st, state);
}

// 对不足一个对齐单元的修改先读旧内容，再按版本条件写回。
void nfs_do_rmw(nfs_rmw_t *rmw)
{
    // 从读改写上下文取出负责提交操作的代理。
    auto parent = rmw->parent;
    // 以池位图粒度确定每次读回和写回的字节数。
    auto align = parent->kvfs->pool_alignment;
    // 两个待替换片段合计必须小于一个完整对齐单元。
    assert(rmw->size1+rmw->size2 < align);
    // 要求修改区间位于同一池数据块内，才能使用同一块版本。
    assert((rmw->offset/parent->kvfs->pool_block_size) == ((rmw->offset+rmw->size1+rmw->size2-1)/parent->kvfs->pool_block_size));
    // 首次读取分配旧数据缓存，发生版本冲突时复用它。
    if (!rmw->part_buf)
    {
        // 保留整个对齐单元，以便拼回未修改的首尾字节。
        rmw->part_buf = (uint8_t*)malloc_or_die(align);
    }
    // 为本轮取得旧数据和版本创建读取操作。
    auto op = new cluster_op_t;
    // 先读出需要部分覆盖的存储单元。
    op->opcode = OSD_OP_READ;
    // 读取与后续条件写相同的目标 inode。
    op->inode = rmw->ino;
    // 将修改起点向下对齐，覆盖需要保留的前缀。
    op->offset = rmw->offset & ~(align-1);
    // 读取一个完整对齐单元，包含修改区间之外的数据。
    op->len = align;
    // 把读取结果直接送入读改写上下文的临时缓存。
    op->iov.push_back(rmw->part_buf, op->len);
    // 读取完成后从旧内容和新片段组装条件写。
    op->callback = [rmw](cluster_op_t *rd_op)
    {
        // 未读满整个单元时不能安全保留原有字节。
        if (rd_op->retval != rd_op->len)
        {
            // 读取失败后不再需要本轮旧数据。
            free(rmw->part_buf);
            // 清空缓存指针，避免终结后继续使用失效地址。
            rmw->part_buf = NULL;
            // 短读归为输入输出错误，底层负错误码原样上报。
            rmw->res = rd_op->retval >= 0 ? -EIO : rd_op->retval;
            // 移出终结回调，调用后所属写入状态可能已被释放。
            auto cb = std::move(rmw->cb);
            // 将读取失败交给分片汇总逻辑，无需再发写操作。
            cb(rmw);
        }
        // 读取完整后才能使用返回的版本并保留未覆盖内容。
        else
        {
            // 取回代理，供池块比较及条件写提交使用。
            auto parent = rmw->parent;
            // 尚未由另一端预定版本时，以本次读取结果确定写版本。
            if (!rmw->version)
            {
                // 要求写入使用读取版本的下一版，以检测其间发生的修改。
                rmw->version = rd_op->version+1;
                // 首尾读改写落在同一池块时，两次写入共享块版本序列。
                if (rmw->other && rmw->other->offset/parent->kvfs->pool_block_size == rmw->offset/parent->kvfs->pool_block_size)
                {
                    // Same block... RMWs should be sequential
                    // 给另一端预留再下一版，避免两端都要求同一个写版本。
                    rmw->other->version = rmw->version+1;
                }
            }
            // 按池对齐粒度拆出本次操作需要保留的前后区间。
            auto align = parent->kvfs->pool_alignment;
            // 修改起点不对齐时，要保留本单元开头的旧字节。
            bool is_begin = (rmw->offset % align);
            // 修改末端不对齐时，要保留本单元结尾的旧字节。
            bool is_end = ((rmw->offset+rmw->size1+rmw->size2) % align);
            // 另建写操作，读取对象仍由当前回调负责释放。
            auto op = new cluster_op_t;
            // 将拼好的完整单元写回集群。
            op->opcode = OSD_OP_WRITE;
            // 保持读写使用相同的目标文件或共享卷。
            op->inode = rmw->ino;
            // 写回位置与此前读取的对齐起点一致。
            op->offset = rmw->offset & ~(align-1);
            // 写回完整单元，未修改部分由旧数据向量补足。
            op->len = align;
            // 携带预期写版本，让集群识别并发更新。
            op->version = rmw->version;
            // 修改起点之前存在旧前缀时先放入向量。
            if (is_begin)
            {
                // 从旧缓存起点保留到修改区间开始处。
                op->iov.push_back(rmw->part_buf, rmw->offset % align);
            }
            // 第一段新内容可能是请求数据，也可能是共享头。
            if (rmw->buf1)
            {
                // 将第一段新内容按其实际字节数插入。
                op->iov.push_back(rmw->buf1, rmw->size1);
            }
            // 存在第二段时紧接第一段放入，支持共享头后追加正文。
            if (rmw->buf2)
            {
                // 引用第二段的新数据和对应长度。
                op->iov.push_back(rmw->buf2, rmw->size2);
            }
            // 末端尚有未覆盖字节时继续使用读出的旧内容。
            if (is_end)
            {
                // 跳过旧前缀和两段替换数据，将剩余旧尾部接回。
                op->iov.push_back(rmw->part_buf + (rmw->offset % align) + rmw->size1 + rmw->size2, align - (rmw->offset % align) - rmw->size1 - rmw->size2);
            }
            // 条件写完成后决定重读重试或结束这一端的读改写。
            op->callback = [rmw](cluster_op_t *op)
            {
                // 集群以中断错误表示预期版本未能匹配。
                if (op->retval == -EINTR)
                {
                    // CAS failure - retry
                    // 撤销旧版本要求，让下一次读取重新确定写版本。
                    rmw->version = 0;
                    // 复用临时缓存重新读改写，暂不通知分片完成。
                    nfs_do_rmw(rmw);
                }
                // 除版本冲突外，其余结果均结束本次读改写。
                else
                {
                    // 写操作已经消费完旧前后缀，可以释放临时缓存。
                    free(rmw->part_buf);
                    // 移除已释放的临时缓存引用。
                    rmw->part_buf = NULL;
                    // 核对条件写实际完成的字节数。
                    if (op->retval != op->len)
                        // 把短写折算为输入输出错误，保留底层负错误。
                        rmw->res = (op->retval >= 0 ? -EIO : op->retval);
                    else
                        // 完整写回后将该分片标记为成功。
                        rmw->res = 0;
                    // 在通知父请求之前取走一次性完成回调。
                    auto cb = std::move(rmw->cb);
                    // 由父请求汇总本端结果并更新在途计数。
                    cb(rmw);
                }
                // 重试或终结后都要释放本轮写操作对象。
                delete op;
            };
            // 提交带版本的整单元写入，等待集群返回冲突或完成结果。
            parent->cli->execute(op);
        }
        // 读取结果已被使用，释放本轮读取对象。
        delete rd_op;
    };
    // 发起读取，旧数据和版本将由读取回调消费。
    parent->cli->execute(op);
}

// 读取共享记录的头部与完整旧正文，供迁移或解除共享使用。
static void nfs_do_shared_read(nfs_kv_write_state *st, int state)
{
    // 按 inode 记录的逻辑长度读取正文，不把预留空间当作文件内容。
    uint64_t data_size = st->ientry["size"].uint64_value();
    // 空文件没有旧正文需要搬运。
    if (!data_size)
    {
        // 直接返回调用方指定的后续阶段。
        nfs_kv_continue_write(st, state);
        return;
    }
    // 要求上一次共享读取的缓冲区已经清理。
    assert(!st->aligned_buf);
    // 仅为有效正文分配内存，头部和对齐填充分开接收。
    st->aligned_buf = (uint8_t*)malloc_or_die(data_size);
    // 保存有效容量，供后续向量拼接核对。
    st->aligned_buf_size = data_size;
    // 从属性快照取得旧共享记录头在卷内的字节位置。
    uint64_t shared_offset = st->ientry["shared_offset"].uint64_value();
    // 创建读取共享记录的集群操作。
    auto op = new cluster_op_t;
    // 指定读取旧数据及记录头。
    op->opcode = OSD_OP_READ;
    // 读取目标使用旧映射指向的共享卷编号。
    op->inode = st->ientry["shared_ino"].uint64_value();
    // 向下对齐头部位置，以满足集群读取粒度。
    op->offset = align_down(shared_offset);
    // Allow unaligned shared reads
    // 计算读取起点到实际记录头之间多出的字节数。
    auto pre = shared_offset-align_down(shared_offset);
    // 头部未对齐时需要接收记录之前的无关数据。
    if (pre > 0)
    {
        // 将额外前缀送入公共废弃缓冲区。
        op->iov.push_back(st->proxy->kvfs->scrap_block.data(), pre);
    }
    // 把共享头单独读入状态，稍后核对格式和文件身份。
    op->iov.push_back(&st->shdr, sizeof(shared_file_header_t));
    // 确认目标正文长度不超过已分配空间。
    assert(data_size <= st->aligned_buf_size);
    // 把完整旧正文直接读入后续写操作引用的缓冲区。
    op->iov.push_back(st->aligned_buf, data_size);
    // 先计算头部和正文之后的绝对字节位置。
    auto post = (shared_offset+sizeof(shared_file_header_t)+data_size);
    // 求出补至下一对齐边界所需的额外读取长度。
    post = align_up(post) - post;
    // 正文末端未对齐时还要接收尾部多读的字节。
    if (post > 0)
    {
        // 尾部填充同样送入废弃缓冲区，不混入旧正文。
        op->iov.push_back(st->proxy->kvfs->scrap_block.data(), post);
    }
    // 读取总长度包括前缀、记录头、有效正文和尾部填充。
    op->len = pre+sizeof(shared_file_header_t)+data_size+post;
    // 回调先核对读取结果，再确认该共享记录仍属于目标文件。
    op->callback = [st, state](cluster_op_t *op)
    {
        // 完整读取记成功，正数短读转为输入输出错误，其他返回值沿用原值。
        st->res = op->retval == op->len ? 0 : (op->retval > 0 ? -EIO : op->retval);
        // 读取对象已完成，头部和正文仍由写入状态保存。
        delete op;
        // 读取失败时放弃旧正文，交回原阶段处理错误。
        if (st->res < 0)
        {
            // 释放不能用于迁移的旧数据。
            free(st->aligned_buf);
            // 允许后续清理或重读识别缓冲区已释放。
            st->aligned_buf = NULL;
            // 带着负错误码恢复调用者指定的阶段。
            nfs_kv_continue_write(st, state);
            return;
        }
        // 格式标记或逻辑文件编号不符，说明当前记录不能作为该文件的旧数据。
        if (st->shdr.magic != SHARED_FILE_MAGIC_V1 || st->shdr.inode != st->ino)
        {
            // Got unrelated data - retry from the beginning
            fprintf(stderr, "Warning: got unrelated data for inode 0x%jx from shared inode"
                " 0x%jx offset 0x%jx: probably a read/write conflict, retrying\n",
                st->ino, st->ientry["shared_ino"].uint64_value(), st->ientry["shared_offset"].uint64_value());
            // 记下发生过映射不符，重读时检查元数据是否真的变化。
            st->retry++;
            // 关闭缓存读取，防止再次使用过期的共享位置。
            st->allow_cache = false;
            // 丢弃身份校验失败的正文。
            free(st->aligned_buf);
            // 清空旧地址，为重新读取共享记录做准备。
            st->aligned_buf = NULL;
            // 回到写入入口，重新获取 inode 并选择存储路径。
            nfs_kv_continue_write(st, 0);
        }
        // 共享头与目标一致时才允许后续阶段使用旧正文。
        else
        {
            // 恢复搬迁或解除共享的后续步骤。
            nfs_kv_continue_write(st, state);
        }
    };
    // 向集群提交包含分散接收向量的共享读取。
    st->proxy->cli->execute(op);
}

// 为需要稳定提交的写入追加集群同步操作。
static void nfs_do_fsync(nfs_kv_write_state *st, int state)
{
    // Client requested a stable write. Add an fsync
    // 同步使用独立操作对象，不再携带本次写入的数据向量。
    auto op = new cluster_op_t;
    // 请求集群客户端同步此前的写入。
    op->opcode = OSD_OP_SYNC;
    // 等待同步结果后再决定是否更新元数据或应答。
    op->callback = [st, state](cluster_op_t *op)
    {
        // 让同步的返回值成为后续阶段检查的结果。
        st->res = op->retval;
        // 同步操作结束后释放其描述对象。
        delete op;
        // 回到调用方指定的同步完成阶段。
        nfs_kv_continue_write(st, state);
    };
    // 提交同步请求，返回时尚不能据此判定同步成功。
    st->proxy->cli->execute(op);
}

// 判断重定向写是否需要读取旧正文，并在读取完成后检查结果。
static bool nfs_do_shared_readmodify(nfs_kv_write_state *st, int base_state, int state)
{
    // 仅接受开始检查或恢复读取所对应的阶段编号。
    assert(state <= base_state);
    // 尚未到读取恢复点时先判断是否存在必须保留的旧数据。
    if (state < base_state)       goto resume_0;
    // 从共享读取回调返回时跳过重复发起读取的判断。
    else if (state == base_state) goto resume_1;
resume_0:
    // 只有已有非空共享记录且新写未覆盖整个目标范围时才读旧内容。
    if (st->ientry["shared_ino"].uint64_value() != 0 &&
        // 原长度为零时没有需要保留的正文。
        st->ientry["size"].uint64_value() != 0 &&
        // 写入起点之前或写入末端之后仍有文件内容需要补齐。
        (st->offset > 0 || (st->offset+st->size) < st->new_size))
    {
        // Read old data if shared non-empty and not fully overwritten
        // 读取原共享记录，完成后回到指定的读取恢复点。
        nfs_do_shared_read(st, base_state);
        // 通知外层暂停，避免旧正文尚未就绪便提交新记录。
        return false;
resume_1:
        // 共享读取失败时直接结束整笔写请求。
        if (st->res < 0)
        {
            // 先移出最终回调，避免释放状态后再次取用。
            auto cb = std::move(st->cb);
            // 将读取错误传回客户端或整理任务。
            cb(st->res);
            // 阻止外层在失败后继续拼接和写入。
            return false;
        }
    }
    // 无需旧数据或读取已成功，可以开始写入新共享记录。
    return true;
}

// 向写入向量追加指定字节数的零，复用已有零块。
static void add_zero(cluster_op_t *op, uint64_t count, std::vector<uint8_t> & zero_buf)
{
    // 需要填充的区间超过零块容量时分多段引用同一缓冲区。
    while (count > zero_buf.size())
    {
        // 本轮先提供一个完整零块。
        op->iov.push_back(zero_buf.data(), zero_buf.size());
        // 扣除已安排的字节数，继续处理剩余空洞。
        count -= zero_buf.size();
    }
    // 最后只剩一个零块以内的区间时按实际长度追加。
    if (count > 0)
    {
        // 仅引用所需的零字节，避免越过目标区间。
        op->iov.push_back(zero_buf.data(), count);
        // 标明本次填零需求已经全部安排。
        count = 0;
    }
}

// 把共享头、保留的旧正文、写入数据及填充拼成一次重定向写。
static void nfs_do_shared_write(nfs_kv_write_state *st, int state)
{
    // 构造新记录的持久化头部，供读取和整理时识别。
    st->shdr = {
        // 写入第一版共享记录格式标记。
        .magic = SHARED_FILE_MAGIC_V1,
        // 在共享头记录逻辑文件编号，用于核对映射归属。
        .inode = st->ino,
        // 保存整条记录占用的字节数，供扫描时定位下一条记录。
        .alloc = st->shared_alloc,
    };
    // 当前分配方式允许覆盖记录两侧的对齐空隙。
    bool unaligned_is_free = true;
    // 写入起点先取实际共享头的卷内位置。
    uint64_t write_offset = st->shared_offset;
    // 有效写入范围包括共享头和目标文件全部正文。
    uint64_t write_size = sizeof(shared_file_header_t) + st->new_size;
    // 先以记录起点作为物理写起点，随后按对齐要求调整。
    uint64_t aligned_offset = write_offset;
    // 物理写长度初值只包含有效记录。
    uint64_t aligned_size = write_size;
    // 两侧空隙可用时通过填零扩大物理写入范围。
    if (unaligned_is_free)
    {
        // Zero pad if "unaligned but aligned"
        // 把物理写起点向前扩展到对齐边界。
        aligned_offset = align_down(write_offset);
        // 将有效记录末端向上对齐，再计算完整物理写长度。
        aligned_size = align_up(write_offset+write_size) - aligned_offset;
    }
    // FIXME: Do RMW if unaligned_is_free == false i.e. if we want tighter packing
    // 判断原映射是否存在可供拼接的非空共享正文。
    bool has_old = st->ientry["shared_ino"].uint64_value() != 0 &&
        st->ientry["size"].uint64_value() != 0;
    // 向新分配的共享位置提交整条记录，以下向量按物理顺序排列。
    nfs_do_write(st->shared_inode, aligned_offset, aligned_size, [&](cluster_op_t *op)
    {
        // 共享头之前存在可覆盖的对齐空隙时先补前缀。
        if (unaligned_is_free && aligned_offset < write_offset)
        {
            // zero padding
            // 用零填满物理写起点到共享头之间的空隙。
            op->iov.push_back(st->proxy->kvfs->zero_block.data(), write_offset-aligned_offset);
        }
        // header
        // 记录头放在正文之前，位置与新映射中的偏移一致。
        op->iov.push_back(&st->shdr, sizeof(shared_file_header_t));
        // 客户端从非零文件偏移写入时需要构造此前的正文。
        if (st->offset > 0)
        {
            // 有旧共享数据时优先保留未被覆盖的前缀。
            if (has_old)
            {
                // old data
                // 旧正文缓冲区应当对应属性快照中的完整原长度。
                assert(st->ientry["size"].uint64_value() == st->aligned_buf_size);
                // 写入起点越过原文件末尾时，中间存在需要补零的空洞。
                if (st->offset > st->ientry["size"].uint64_value())
                {
                    // 旧文件有内容时先拼入完整旧正文。
                    if (st->ientry["size"].uint64_value() > 0)
                        // 从旧缓冲区引用原文件的全部有效字节。
                        op->iov.push_back(st->aligned_buf, st->ientry["size"].uint64_value());
                    // 在旧末端与新写起点之间补零。
                    add_zero(op, st->offset - st->ientry["size"].uint64_value(), st->proxy->kvfs->zero_block);
                }
                // 写入起点仍在旧文件内时只需保留起点之前的部分。
                else
                    // 按文件偏移截取旧正文前缀。
                    op->iov.push_back(st->aligned_buf, st->offset);
            }
            // 没有可用的旧共享正文时，前缀全部视作零。
            else
                // 补齐从文件起点到本次写入位置的空洞。
                add_zero(op, st->offset, st->proxy->kvfs->zero_block);
        }
        // new data
        // 后台迁移可能没有新增数据，此时跳过请求缓冲区。
        if (st->size > 0)
        {
            // 将客户端实际提供的新字节接在已构造的前缀之后。
            op->iov.push_back(st->buf, st->size);
        }
        // 新写末端尚未到达目标文件末尾时还要构造尾部。
        if (st->offset+st->size < st->new_size)
        {
            // 原文件有共享正文时从旧缓冲区恢复未覆盖部分。
            if (has_old)
            {
                // old data
                // 确认尾部拼接所依据的原长度与读取容量一致。
                assert(st->ientry["size"].uint64_value() == st->aligned_buf_size);
                // 目标末端在旧正文范围内时，剩余部分可全部从旧数据取得。
                if (st->new_size <= st->aligned_buf_size)
                    // 跳过已经覆盖的区间，引用旧正文直到目标末端。
                    op->iov.push_back(st->aligned_buf+st->offset+st->size, st->new_size-(st->offset+st->size));
                // 目标超过旧长度但写入末端仍在旧正文内时分两段补尾。
                else if (st->offset+st->size < st->aligned_buf_size)
                {
                    // 先接回写入末端至原文件末端之间的旧字节。
                    op->iov.push_back(st->aligned_buf+st->offset+st->size, st->aligned_buf_size-(st->offset+st->size));
                    // 再将超出原长度的目标区间填零。
                    add_zero(op, st->new_size - st->aligned_buf_size, st->proxy->kvfs->zero_block);
                }
                // 新写末端已经越过旧正文时没有可保留的旧尾部。
                else
                    // 把新写末端至目标长度之间的剩余字节补零。
                    add_zero(op, st->new_size-(st->offset+st->size), st->proxy->kvfs->zero_block);
            }
            // 缺少旧共享正文时进入纯填零分支。
            else
                // 此分支实际按写入起始偏移追加零字节。
                add_zero(op, st->offset, st->proxy->kvfs->zero_block);
        }
        // 物理写的对齐末端超出有效记录时还需补齐尾部。
        if (unaligned_is_free && (aligned_size+aligned_offset) > (write_size+write_offset))
        {
            // zero padding
            // 用零块覆盖记录末端到物理写末端的差额。
            op->iov.push_back(st->proxy->kvfs->zero_block.data(), aligned_size+aligned_offset - (write_size+write_offset));
        }
    }, st, state);
}

// 将实际写区间拆为首尾部分单元和中间整单元，汇总完成后再继续。
static void nfs_do_align_write(nfs_kv_write_state *st, uint64_t ino, uint64_t offset, uint64_t shared_alloc, int state)
{
    // 以存储池要求的最小对齐粒度划分本次写入。
    auto alignment = st->proxy->kvfs->pool_alignment;
    // 先保存物理写入的右开末端，调整首部时保持末端不变。
    uint64_t end = (offset+st->size);
    // 先假定全部请求数据都可直接写入。
    uint8_t *good_buf = st->buf;
    // 记录中间整段在目标 inode 中的起始字节位置。
    uint64_t good_offset = offset;
    // 后续逐步从可直接写入的长度中扣除首尾分片。
    uint64_t good_size = st->size;
    // 标记直接写入的对齐段前是否还要携带共享头。
    bool begin_shdr = false;
    // 拆分期间先占一个计数，防止同步回调过早结束父请求。
    st->waiting++;
    // 清空两端第一段数据指针，避免重试时误认旧分片仍有效。
    st->rmw[0].buf1 = st->rmw[1].buf1 = NULL;
    // 清空第二段引用，重新判断各端需要拼入的数据。
    st->rmw[0].buf2 = st->rmw[1].buf2 = NULL;
    // 为首尾读改写生成共享同一完成规则的回调。
    auto make_rmw_cb = [st, state]()
    {
        // 每个分片结束时将自己的结果并入父请求。
        return [st, state](nfs_rmw_t *rmw)
        {
            // 分片失败时记录负错误，成功的分片不抹去已有错误。
            st->res = rmw->res < 0 ? rmw->res : st->res;
            // 本端读改写彻底结束后注销一次在途计数。
            st->waiting--;
            // 只有拆分和所有其他分片都结束后才能继续。
            if (!st->waiting)
            {
                // 由最后完成的读改写恢复调用者指定的阶段。
                nfs_kv_continue_write(st, state);
            }
        };
    };
    // 实际起点未对齐时先确定首个单元如何保留旧内容。
    if (offset % alignment)
    {
        // 共享文件从头写且前方恰好只有共享头时，可连头一起对齐写入。
        if (shared_alloc && st->offset == 0 && (offset % alignment) == sizeof(shared_file_header_t))
        {
            // RMW can be skipped at shared beginning
            // 重建现有共享记录头，使其能与新正文一同提交。
            st->shdr = {
                // 保持共享记录格式标记不变。
                .magic = SHARED_FILE_MAGIC_V1,
                // 保留该记录所属的逻辑文件编号。
                .inode = st->ino,
                // 原地写继续使用当前记录的预留容量。
                .alloc = shared_alloc,
            };
            // 通知后面的向量构造逻辑在正文之前附带共享头。
            begin_shdr = true;
            // 将整段写起点移到共享头开头。
            good_offset -= sizeof(shared_file_header_t);
            // 同步调整区间起点，供后面判断首尾是否处在同一单元。
            offset -= sizeof(shared_file_header_t);
        }
        // 不能连头覆盖时必须读回首单元以保留旧前缀。
        else
        {
            // Requires read-modify-write in the beginning
            // 计算从未对齐起点到下一个对齐边界的字节数。
            auto s = (alignment - (offset % alignment));
            // 请求跨过首个边界时，剩余部分仍可能直接写入。
            if (good_size > s)
            {
                // 将中间段数据指针移过首端需要读改写的字节。
                good_buf += s;
                // 将中间段物理起点推进到对齐边界。
                good_offset += s;
                // 从中间段扣除已交给首端的长度。
                good_size -= s;
            }
            // 请求完全落在首个残缺单元内时没有中间整段。
            else
                // 禁止再从同一请求缓冲区提交直接写入。
                good_size = 0;
            // 首端替换长度不能超过客户端实际提供的字节数。
            s = s > st->size ? st->size : s;
            // 用第一个槽位描述首端部分覆盖。
            st->rmw[0] = (nfs_rmw_t){
                // 首端复用本次请求的代理提交读写。
                .parent = st->proxy,
                // 首端目标沿用传入的共享卷或独立文件编号。
                .ino = ino,
                // 保留未对齐的实际修改起点，供读改写计算旧前缀。
                .offset = offset,
                // 第一段引用请求缓冲区起始位置。
                .buf1 = st->buf,
                // 只替换首单元中真正属于本次请求的字节。
                .size1 = s,
                // 首端完成后通过统一回调汇总结果。
                .cb = make_rmw_cb(),
            };
            // 发起首端读取之前先登记这一个在途分片。
            st->waiting++;
            // 读取首单元并按版本合并新内容。
            nfs_do_rmw(&st->rmw[0]);
        }
    }
    // 末端未对齐时检查是否还需要一个独立的尾端读改写。
    if ((end % alignment) &&
        // 跨单元或从单元边界开始才处理尾端，避免重复覆盖已交给首端的区间。
        ((end-1)/alignment > offset/alignment || offset == ((end-1) & ~(alignment-1))))
    {
        // Requires read-modify-write in the end
        // 确认逻辑写入末端没有超过本轮计算出的目标文件长度。
        assert(st->offset+st->size <= st->new_size);
        // 共享头与全部新正文同处一个残缺单元时合并为一次读改写。
        if ((end-1)/alignment == offset/alignment && begin_shdr)
        {
            // end is at the same moment the beginning with a shared header
            // 此时调整后的起点应已对齐，且正文尚未被其他分片截走。
            assert(!(offset % alignment) && good_size == st->size);
            // 用尾端槽位保存共享头和新正文这两段替换数据。
            st->rmw[1] = (nfs_rmw_t){
                // 通过同一代理读取并写回这个共享单元。
                .parent = st->proxy,
                // 该读改写直接作用于共享卷。
                .ino = ino,
                // 从调整后的共享头位置开始替换。
                .offset = offset,
                // 第一段使用重建的共享头。
                .buf1 = (uint8_t*)&st->shdr,
                // 头部替换长度取完整记录头大小。
                .size1 = sizeof(shared_file_header_t),
                // 第二段紧接客户端提供的新正文。
                .buf2 = st->buf,
                // 整个请求正文都由这一次读改写负责。
                .size2 = st->size,
                // 完成后按一个分片通知父请求。
                .cb = make_rmw_cb(),
            };
            // 全部正文已交给尾端，取消中间直接写入。
            good_size = 0;
            // 共享头也已包含在尾端，不再另外发送。
            begin_shdr = false;
        }
        // 其余情况只需处理末尾不足一个对齐单元的数据。
        else
        {
            // 取物理写末端在最后一个单元内的字节数。
            auto s = (end % alignment);
            // 中间段比尾端长时仍有数据可以直接写入。
            if (good_size > s)
                // 从直接写长度中扣除尾端残余部分。
                good_size -= s;
            else
                // 剩余数据全部交给尾端时不再提交中间写入。
                good_size = 0;
            // 初始化最后一个对齐单元的部分覆盖上下文。
            st->rmw[1] = (nfs_rmw_t){
                // 沿用父请求所持有的代理。
                .parent = st->proxy,
                // 尾端与中间段使用同一目标 inode。
                .ino = ino,
                // 从最后一个对齐单元的起点开始替换。
                .offset = end - s,
                // 从请求缓冲区末尾向前取出尾端数据。
                .buf2 = st->buf + st->size - s,
                // 只替换尾单元中属于新写入的字节。
                .size2 = s,
                // 尾端结束后同样参与父请求的完成计数。
                .cb = make_rmw_cb(),
            };
        }
        // 首端已建立读改写时，为两端建立版本协调关系。
        if (st->rmw[0].buf1)
        {
            // 让首端读取回调能够为同块的尾端预留写版本。
            st->rmw[0].other = &st->rmw[1];
            // 让尾端先读完时也能反向安排首端版本。
            st->rmw[1].other = &st->rmw[0];
        }
        // 提交尾端前先将其计入待完成分片。
        st->waiting++;
        // 发起尾端读改写以保留未覆盖的旧尾部。
        nfs_do_rmw(&st->rmw[1]);
    }
    // 若仍需在直接写入前附加共享头，必须还有对应的正文段。
    assert(!begin_shdr || good_size > 0);
    // 只有扣除首尾后仍有正文，才发起中间段写入。
    if (good_size > 0)
    {
        // Normal write
        // 从对齐起点写入中间正文，必要时把共享头长度计入操作。
        nfs_do_write(ino, good_offset, (begin_shdr ? sizeof(shared_file_header_t) : 0)+good_size, [&](cluster_op_t *op)
        {
            // 首部已通过重建共享头对齐时先追加头部。
            if (begin_shdr)
                // 把共享头置于中间正文向量之前。
                op->iov.push_back(&st->shdr, sizeof(shared_file_header_t));
            // 引用扣除首尾分片后剩余的连续请求数据。
            op->iov.push_back(good_buf, good_size);
        }, st, state);
    }
    // 所有分片均已安排，释放拆分阶段额外占用的计数。
    st->waiting--;
    // 若分片已同步完成或没有待处理操作，可在此直接恢复。
    if (!st->waiting)
    {
        // 否则由最后一个异步分片负责恢复写入状态机。
        nfs_kv_continue_write(st, state);
    }
}

// 构造独立文件扩容时写回的属性，长度使用本轮合并目标。
static json11::Json new_normal_ientry(nfs_kv_write_state *st)
{
    // 复制原属性，保留与存储布局无关的文件信息。
    auto ni = st->ientry.object_items();
    // 已有实际写入后清除仅预设长度的空文件标记。
    ni.erase("empty");
    // 独立文件不再需要共享卷编号。
    ni.erase("shared_ino");
    // 删除共享记录头的旧位置。
    ni.erase("shared_offset");
    // 删除原共享记录预留空间的长度。
    ni.erase("shared_alloc");
    // 独立存储不再沿用共享记录的逻辑版本。
    ni.erase("shared_ver");
    // 以当前正在提交的合并扩容长度更新文件大小。
    ni["size"] = st->ext->cur_extend;
    // 同一次内容变化同时刷新状态变更时间和修改时间。
    ni["ctime"] = ni["mtime"] = nfstime_now_str();
    // 内容已变化，清除创建时留下的验证值。
    ni.erase("verf");
    // 返回待条件写入数据库的新属性对象。
    return ni;
}

// 构造重定向写完成后的属性，将逻辑文件指向新共享记录。
static json11::Json new_moved_ientry(nfs_kv_write_state *st)
{
    // 从原文件属性副本开始替换存储映射。
    auto ni = st->ientry.object_items();
    // 新记录已有正文布局，撤销空文件标记。
    ni.erase("empty");
    // 记录新分配的共享卷编号。
    ni["shared_ino"] = st->shared_inode;
    // 保存新记录头在共享卷中的字节偏移。
    ni["shared_offset"] = st->shared_offset;
    // 保存整条记录的预留长度，供后续判断能否原地写入。
    ni["shared_alloc"] = st->shared_alloc;
    // 新位置不继承旧共享记录的修改版本。
    ni.erase("shared_ver");
    // 文件大小只计正文的逻辑字节数。
    ni["size"] = st->new_size;
    // 重定向写同时更新文件修改时间和状态变更时间。
    ni["ctime"] = ni["mtime"] = nfstime_now_str();
    // 移除不再适用于当前内容的创建验证值。
    ni.erase("verf");
    // 将新共享映射交给 inode 条件写。
    return ni;
}

// 为原地共享写生成新属性，保留当前位置并推进共享版本。
static json11::Json new_shared_ientry(nfs_kv_write_state *st)
{
    // 复制现有属性以沿用共享卷、偏移和预留容量。
    auto ni = st->ientry.object_items();
    // 写入后去掉空文件标记。
    ni.erase("empty");
    // 原地写也可能在预留容量内延长文件。
    ni["size"] = st->new_size;
    // 把本次写入时间同时记为修改和状态变更时间。
    ni["ctime"] = ni["mtime"] = nfstime_now_str();
    // 即使长度不变也递增共享版本，让并发映射更新能检测到变化。
    ni["shared_ver"] = ni["shared_ver"].uint64_value()+1;
    // 清除旧的创建验证值。
    ni.erase("verf");
    // 返回需要与原属性文本比较后写入的新对象。
    return ni;
}

// 生成解除共享时的属性，先保留原文件长度，新增数据随后写入。
static json11::Json new_unshared_ientry(nfs_kv_write_state *st)
{
    // 复制原属性，避免改动状态中仍需用于统计的旧映射。
    auto ni = st->ientry.object_items();
    // 解除共享后移除空文件标志。
    ni.erase("empty");
    // 删除共享卷引用，使后续读取转向文件自身。
    ni.erase("shared_ino");
    // 移除旧共享记录的字节位置。
    ni.erase("shared_offset");
    // 移除已不再使用的共享容量字段。
    ni.erase("shared_alloc");
    // 删除仅适用于共享记录的版本号。
    ni.erase("shared_ver");
    // 将存储布局变化记入文件时间属性。
    ni["ctime"] = ni["mtime"] = nfstime_now_str();
    // 清除旧的创建验证值。
    ni.erase("verf");
    // 返回准备发布的独立文件属性。
    return ni;
}

// 按文件合并扩容请求，用条件写提交长度并在完成后唤醒等待者。
static void nfs_kv_extend_inode(nfs_kv_write_state *st, int state, int base_state)
{
    // 从数据库回调恢复时直接进入结果归并阶段。
    if (state == base_state+1)
        // 避免为已经完成的扩容重复提交属性。
        goto resume_1;
    // 将累计的最大待扩长度冻结为本轮正在提交的目标。
    st->ext->cur_extend = st->ext->next_extend;
    // 清空下一轮目标，让新到的请求独立累计需求。
    st->ext->next_extend = 0;
    // 默认将条件拒绝视为需要重新读取属性的冲突。
    st->res2 = -EAGAIN;
    // 提交独立文件属性并使相关读缓存失效，比较回调决定是否允许覆盖。
    st->proxy->kvfs->write_inode(st->ino, new_normal_ientry(st), true, [st, base_state](int res)
    {
        // 保留数据库的实际返回值，稍后结合比较结果解释。
        st->res = res;
        // 以基准编号的下一阶段恢复扩容收尾。
        nfs_kv_continue_write(st, base_state+1);
    // 在数据库条件写时核对当前值与本次读取的属性快照。
    }, [st](int res, const std::string & old_value)
    {
        // 目标键读取不成功时不能据此覆盖 inode。
        if (res != 0)
        {
            // 拒绝此次条件写，交由结果阶段处理。
            return false;
        }
        // 数据库原文与快照完全相同时可直接接受更新。
        if (old_value == st->ientry_text)
        {
            // 允许本轮合并长度和新时间属性写入。
            return true;
        }
        // 原文不同，需要解析当前值以区分长度变化与其他修改。
        std::string err;
        // 把数据库当前 JSON 转成可逐字段核对的属性集合。
        auto ientry = json11::Json::parse(old_value, err).object_items();
        // 当前值解析失败时不能按普通并发扩容继续。
        if (err != "")
        {
            fprintf(stderr, "Invalid JSON in inode %ju = %s: %s\n", st->ino, old_value.c_str(), err.c_str());
            // 记下属性格式错误，防止将其当作可反复重试的冲突。
            st->res2 = -EINVAL;
            // 拒绝覆盖无法解析的属性。
            return false;
        }
        // 仅在字段数量一致时继续判断是否只有长度发生变化。
        else if (ientry.size() == st->ientry.object_items().size())
        {
            // 逐项核对旧快照中的属性，寻找长度以外的变动。
            for (auto & kv: st->ientry.object_items())
            {
                // 若权限、时间或布局等其他字段不同，必须重新读取文件状态。
                if (kv.first != "size" && ientry[kv.first] != kv.second)
                {
                    // Something except size changed
                    // 拒绝用旧快照生成的属性覆盖并发修改。
                    return false;
                }
            }
            // OK, only size changed
            // 当前数据库长度已满足本请求时无需再次更新。
            if (ientry["size"] >= st->new_size)
            {
                // Already extended
                // 记录本次请求可以按成功结束。
                st->res2 = 0;
                // 拒绝实际写入，随后将条件冲突改判为成功。
                return false;
            }
            // size is different but can still be extended, other parameters don't differ
            // 仅长度不同且尚未达到本请求目标时允许继续扩容。
            return true;
        }
        // 属性集合发生增删时拒绝覆盖并保留重试结果。
        return false;
    });
    // 等待数据库回调，再更新本轮扩容和等待队列。
    return;
resume_1:
    // 条件写返回重试错误时，需要结合比较回调留下的原因判断。
    if (st->res == -EAGAIN)
    {
        // EAGAIN may be OK in fact (see above)
        // 区分已满足长度、属性无效和真正需要重读的冲突。
        st->res = st->res2;
    }
    // 只有本轮被解释为成功时才推进已完成长度。
    if (st->res == 0)
    {
        // 将本轮合并目标记为已完成，供等待者检查是否还需扩容。
        st->ext->done_extend = st->ext->cur_extend;
    }
    // 清除在途扩容标记，让等待者有机会发起下一轮。
    st->ext->cur_extend = 0;
    // Wake up other extenders anyway
    // 先移出本轮等待队列，允许回调重入时重新登记等待。
    auto waiters = std::move(st->ext->waiters);
    // 无论扩容成功还是失败，都逐个恢复已挂起的请求。
    for (auto & cb: waiters)
    {
        // 等待者将重新检查当前在途目标及已完成长度。
        cb();
    }
}

// Packing small files into "shared inodes". Insane algorithm...
// Write:
// - If (offset+size <= threshold):
//   - Read inode from cache
//   - If inode does not exist - stop with -ENOENT
//   - If inode is not a regular file - stop with -EINVAL
//   - If it's empty (size == 0 || empty == true):
//     - If preset size is larger than threshold:
//       - Write data into non-shared inode
//       - In parallel: clear empty flag
//         - If CAS failure: re-read inode and restart
//     - Otherwise:
//       - Allocate/take a shared inode
//       - Allocate space in its end
//       - Write data into shared inode
//         - If CAS failure: allocate another shared inode and retry
//       - Write shared inode reference, set size
//         - If CAS failure: free allocated shared space, re-read inode and restart
//   - If it's not empty:
//     - If non-shared:
//       - Write data into non-shared inode
//       - In parallel: check if data fits into inode size and extend if it doesn't
//         - If CAS failure: re-read inode and retry to extend the size
//     - If shared:
//       - If data doesn't fit into the same shared inode:
//         - Allocate space in a new shared inode
//         - Read whole file from shared inode
//         - Write data into the new shared inode
//           - If CAS failure: allocate another shared inode and retry
//         - Update inode metadata (set new size and new shared inode)
//           - If CAS failure: free allocated shared space, re-read inode and restart
//       - If it fits:
//         - Update shared inode data in-place
//         - Update inode entry in any case to block parallel non-shared writes
//           - If CAS failure: re-read inode and restart
// - Otherwise:
//   - Read inode
//     - If not a regular file - stop with -EINVAL
//     - If shared:
//       - Read whole file from shared inode
//       - Write data into non-shared inode
//         - If CAS failure (block should not exist): restart
//       - Update inode metadata (make non-shared, update size)
//         - If CAS failure: restart
//       - Zero out the shared inode header
//   - Write data into non-shared inode
//   - Check if size fits
//     - Extend if it doesn't
// Read:
// - If (offset+size <= threshold):
//   - Read inode from cache
//   - If empty: return zeroes
//   - If shared:
//     - Read the whole file from shared inode, or at least data and shared inode header
//     - If the file header in data doesn't match: re-read inode and restart
//   - If non-shared:
//     - Read data from non-shared inode
// - Otherwise:
//   - Read data from non-shared inode

// 按恢复编号推进写入，串联属性读取、布局选择、数据写入及最终应答。
static void nfs_kv_continue_write(nfs_kv_write_state *st, int state)
{
    // 新请求和需要重新读取映射的请求从零号阶段进入。
    if (state == 0)      {}
    // 取得 inode 属性后恢复类型、权限和布局判断。
    else if (state == 1) goto resume_1;
    // 共享空间分配结束后检查结果。
    else if (state == 2) goto resume_2;
    // 取回需要保留的共享正文后继续拼接新记录。
    else if (state == 3) goto resume_3;
    // 新共享记录写入完成后准备切换映射。
    else if (state == 4) goto resume_4;
    // 新共享映射条件更新完成后决定重试或应答。
    else if (state == 5) goto resume_5;
    // 共享原地写的全部分片完成后检查是否需要同步。
    else if (state == 7) goto resume_7;
    // 共享写同步结束后检查结果并更新共享版本。
    else if (state == 8) goto resume_8;
    // 共享原地写属性提交结束后处理条件冲突。
    else if (state == 9) goto resume_9;
    // 解除共享所需的旧正文已读回。
    else if (state == 10) goto resume_10;
    // 复制旧正文到独立文件的操作已经返回。
    else if (state == 11) goto resume_11;
    // 解除共享的属性更新已返回。
    else if (state == 12) goto resume_12;
    // 独立文件的数据写入分片已经全部返回。
    else if (state == 13) goto resume_13;
    // 独立写同步结束后进入长度和时间属性处理。
    else if (state == 14) goto resume_14;
    // 扩容等待者被唤醒后重新检查合并状态。
    else if (state == 15) goto resume_15;
    // 本请求发起的扩容条件写已完成，进入扩容收尾。
    else if (state == 16) goto resume_16;
    // 没有对应恢复点的编号表示内部状态流转异常。
    else
    {
        fprintf(stderr, "BUG: invalid state in nfs_kv_continue_write()");
        // 无法确定安全的后续阶段时终止进程。
        abort();
    }
resume_0:
    // 普通零长度写直接成功，带来源的整理请求仍需要核对映射。
    if (!st->size && !st->force_move_from_inode)
    {
        // 移出最终回调，允许它在调用中释放请求状态。
        auto cb = std::move(st->cb);
        // 无需读取 inode 或提交数据便完成这笔零长度写。
        cb(0);
        return;
    }
    // 按逻辑文件编号读取属性原文和解析结果，供布局决策与条件写共同使用。
    kv_read_inode(st->proxy, st->ino, [st](int res, const std::string & value, json11::Json attrs)
    {
        // 保存读取结果，交给统一的属性检查阶段。
        st->res = res;
        // 共享头曾不匹配且重读成功却得到相同原文时，重试未找到新映射。
        if (st->retry > 0 && !res && st->ientry_text == value)
        {
            fprintf(stderr, "Error: inode 0x%jx didn't change after retry - file data is lost?\n", st->ino);
            // 将持续不匹配报告为输入输出错误，避免沿相同映射不断读取。
            st->res = -EIO;
        }
        // 保存本轮属性原文，供后续条件写精确比较。
        st->ientry_text = value;
        // 保存解析后的属性，以读取文件类型、长度及共享位置。
        st->ientry = attrs;
        // 读取回调完成后进入文件属性检查。
        nfs_kv_continue_write(st, 1);
    // 将当前缓存策略传给数据库读取，整理和异常重读会关闭缓存。
    }, st->allow_cache);
    // 等待属性回调，避免使用尚未取得的文件快照。
    return;
resume_1:
    // 属性读取失败或目标并非普通文件时停止写入。
    if (st->res < 0 || kv_map_type(st->ientry["type"].string_value()) != NF3REG)
    {
        // 取出本请求的最终结果接收者。
        auto cb = std::move(st->cb);
        // 保留读取错误，类型不符则返回参数无效。
        cb(st->res == 0 ? -EINVAL : st->res);
        return;
    }
    // 仅对启用权限检查的客户端请求核验修改权限，内部整理没有 RPC 身份。
    if (st->rop && st->proxy->enforce_perms && !kv_is_accessible(st->rop->auth_sys, st->ientry, ACCESS3_MODIFY))
    {
        // 权限拒绝时直接进入最终回调。
        auto cb = std::move(st->cb);
        // 向调用者报告访问被拒绝，不提交任何数据。
        cb(-EACCES);
        return;
    }
    // 查询逻辑文件的即时提交策略，决定后续是否追加同步。
    st->was_immediate = st->proxy->cli->get_immediate_commit(st->ino);
    // 先以原文件逻辑长度作为写入后的目标长度。
    st->new_size = st->ientry["size"].uint64_value();
    // 只有写入末端超过旧长度时才需要增大文件。
    if (st->new_size < st->offset + st->size)
    {
        // 以本次写入的右开末端作为新的逻辑字节长度。
        st->new_size = st->offset + st->size;
    }
    // 写入末端加共享头严格小于阈值时才尝试共享布局。
    if (st->offset + st->size + sizeof(shared_file_header_t) < st->proxy->kvfs->shared_inode_threshold)
    {
        // 以下任一条件成立就为文件重新选择共享位置。
        if (// Zero size, should be allocated to handle write
            // 原文件长度为零时还需检查是否已有共享记录。
            st->ientry["size"].uint64_value() == 0 &&
            // 尚无共享映射的零长度文件可以首次分配共享空间。
            st->ientry["shared_ino"].uint64_value() == 0 &&
            // 首次分配要求本次写入确实覆盖非空范围。
            st->offset+st->size > 0 ||
            // Empty with non-zero size, fits shared inode threshold
            // 仅预设了长度的空文件还要检查整个预设范围能否容纳。
            st->ientry["empty"].bool_value() &&
            // 预设长度连同共享头也必须严格小于共享阈值。
            (st->ientry["size"].uint64_value() + sizeof(shared_file_header_t)) < st->proxy->kvfs->shared_inode_threshold ||
            // Shared, does not fit currently allocated shared inode space
            // 已有共享位置时按当前预留容量判断能否容纳新数据。
            st->ientry["shared_ino"].uint64_value() != 0 &&
            // 现有记录连头部和写入末端都装不下时需要换位置。
            st->ientry["shared_alloc"].uint64_value() < sizeof(shared_file_header_t)+st->offset+st->size ||
            // Shared, requested to be moved away forcibly by defrag
            // 后台整理要求迁移时还必须核实来源仍然有效。
            st->force_move_from_inode != 0 &&
            // 当前映射必须仍指向整理任务指定的共享卷。
            st->ientry["shared_ino"].uint64_value() == st->force_move_from_inode &&
            // 记录头偏移也一致时才按该来源强制迁移。
            st->ientry["shared_offset"].uint64_value() == st->force_move_from_offset)
        {
            // Inode requires moving into a larger place (redirect-write)
            // 申请能容纳目标正文的新共享区间，完成后进入第二阶段。
            allocate_shared_inode(st, 2);
            // 在获得卷编号和记录位置之前暂停后续写入。
            return;
resume_2:
            // 共享卷创建或空间申请失败时不能提交新记录。
            if (st->res < 0)
            {
                // 取走回调以终结本次分配失败的请求。
                auto cb = std::move(st->cb);
                // 将共享分配错误返回给上层。
                cb(st->res);
                return;
            }
resume_3:
            // 决定是否需要取回旧正文，恢复时同时检查读取结果。
            if (!nfs_do_shared_readmodify(st, 3, state))
            {
                // 读取尚在进行或已通过错误回调结束，此处都不能继续写入。
                return;
            }
            // 拼接整条新共享记录并提交，完成后再发布新映射。
            nfs_do_shared_write(st, 4);
            // 保持旧正文和共享头有效，直至集群写入返回。
            return;
resume_4:
            // 新记录写入已返回，旧正文不再被写向量引用。
            if (st->aligned_buf)
            {
                // 释放搬迁期间保留的旧文件内容。
                free(st->aligned_buf);
                // 避免最终析构再次释放同一缓冲区。
                st->aligned_buf = NULL;
            }
            // 新记录写入失败时保留数据库中的原映射。
            if (st->res < 0)
            {
                // 取出最终回调，结束本轮重定向写。
                auto cb = std::move(st->cb);
                // 向调用者传递数据写入错误。
                cb(st->res);
                return;
            }
            // 新数据写完后直接条件提交新共享位置、容量和文件长度。
            st->proxy->kvfs->write_inode(st->ino, new_moved_ientry(st), true, [st](int res)
            {
                // 保存映射发布结果，供第五阶段判断是否需要重试。
                st->res = res;
                // 恢复到新共享映射的完成分支。
                nfs_kv_continue_write(st, 5);
            // 发布前核对旧映射仍是本轮读取的版本。
            }, [st](int res, const std::string & old_value)
            {
                // 只有键存在且原始属性文本完全相同时才允许切换记录。
                return res == 0 && old_value == st->ientry_text;
            });
            // 等待映射更新结果，数据写完本身尚未结束此请求。
            return;
resume_5:
            // 新记录已写出但映射提交未成功，需要区分冲突和其他错误。
            if (st->res < 0)
            {
                // 保留本次映射提交错误以决定重试或应答。
                st->res2 = st->res;
                // 旧属性被其他操作修改时重新选择文件布局。
                if (st->res2 == -EAGAIN)
                {
                    // 从属性读取阶段重启，此处没有显式回收刚写入的新区间。
                    goto resume_0;
                }
                // 其他数据库错误直接结束请求。
                else
                {
                    // 取回本次写入的最终回调。
                    auto cb = std::move(st->cb);
                    // 将映射发布错误送回上层。
                    cb(st->res2);
                    return;
                }
            }
            // 新记录映射已经提交，取出成功回调。
            auto cb = std::move(st->cb);
            // 重定向路径在此完成，本分支没有另发显式同步操作。
            cb(0);
            return;
        }
        // 无需重新分配且已有共享映射时，对非空写入原地更新。
        else if (st->ientry["shared_ino"].uint64_value() != 0 && st->size > 0)
        {
            // Non-empty, shared, can be updated in-place
            // 以旧共享卷为目标，按物理位置拆分对齐写和边界读改写。
            nfs_do_align_write(st, st->ientry["shared_ino"].uint64_value(),
                // 实际数据位置等于记录头偏移加头部长度再加文件内偏移。
                st->ientry["shared_offset"].uint64_value() + sizeof(shared_file_header_t) + st->offset,
                // 传入现有记录容量，以便需要时重建共享头。
                st->ientry["shared_alloc"].uint64_value(), 7);
            // 等待所有原地写入分片完成。
            return;
resume_7:
            // 数据写成功、请求稳定提交且未启用即时提交时才追加同步。
            if (st->res == 0 && st->stable && !st->was_immediate)
            {
                // 提交集群同步，完成后进入共享属性更新阶段。
                nfs_do_fsync(st, 8);
                // 同步尚未返回时不能提前发布共享版本。
                return;
            }
resume_8:
            // 原地数据写入或追加同步失败时停止属性更新。
            if (st->res < 0)
            {
                // 取出负责向客户端或整理任务返回结果的回调。
                auto cb = std::move(st->cb);
                // 传递当前阶段的负错误码。
                cb(st->res);
                return;
            }
            // We always have to change inode entry on shared writes
            // 共享原地写即使不扩容也更新属性和共享版本，使并发修改可被识别。
            st->proxy->kvfs->write_inode(st->ino, new_shared_ientry(st), true, [st](int res)
            {
                // 保存共享属性条件写的完成结果。
                st->res = res;
                // 进入第九阶段决定是否重新读取并重做。
                nfs_kv_continue_write(st, 9);
            // 在数据库更新前检查原地写所依据的属性是否仍有效。
            }, [st](int res, const std::string & old_value)
            {
                // 只有旧键存在且原文匹配时才允许发布新共享版本。
                return res == 0 && old_value == st->ientry_text;
            });
            // 等待数据库确认，不能仅凭数据分片完成便应答。
            return;
resume_9:
            // 属性发生竞争时，先前的原地数据写入可能已经完成。
            if (st->res == -EAGAIN)
            {
                // 重新读取 inode 并按最新映射选择写入路径。
                goto resume_0;
            }
            // 无须重试时取出本请求的终结回调。
            auto cb = std::move(st->cb);
            // 把共享属性更新的成功或错误结果交还上层。
            cb(st->res);
            return;
        }
        // Fall through for non-shared
    }
    // 未进入迁移分支的零长度请求不再执行独立文件写入。
    if (!st->size)
    {
        // 取出整理请求的完成回调。
        auto cb = std::move(st->cb);
        // 按成功结束本轮检查，不额外写入数据。
        cb(0);
        return;
    }
    // Unshare?
    // 转向独立写之前，若旧属性仍指向共享卷则先解除共享。
    if (st->ientry["shared_ino"].uint64_value() != 0)
    {
        // 原文件非空时必须先将共享正文复制到独立 inode。
        if (st->ientry["size"].uint64_value() != 0)
        {
            // 读回旧共享头及全部正文，完成后进入第十阶段。
            nfs_do_shared_read(st, 10);
            // 等待共享记录校验完成再决定是否复制。
            return;
resume_10:
            // 旧内容读取失败时无法安全切换存储位置。
            if (st->res < 0)
            {
                // 取出最终回调以结束解除共享流程。
                auto cb = std::move(st->cb);
                // 将旧正文读取错误交给调用者。
                cb(st->res);
                return;
            }
            // 将旧正文从零偏移写入独立文件，末端按池粒度补零。
            nfs_do_unshare_write(st, 11);
            // 复制完成前保持共享映射和旧正文缓冲区有效。
            return;
resume_11:
            // 独立文件复制已返回，可以清理旧共享正文。
            if (st->aligned_buf)
            {
                // 释放复制操作引用的旧数据。
                free(st->aligned_buf);
                // 清除缓冲区地址，防止后续终结时重复释放。
                st->aligned_buf = NULL;
            }
            // 复制失败时不能移除仍指向原数据的共享映射。
            if (st->res < 0)
            {
                // 取出终结回调，停止后续布局切换。
                auto cb = std::move(st->cb);
                // 返回旧正文写回独立文件时的错误。
                cb(st->res);
                return;
            }
        }
        // 复制成功或原文件为空时，条件删除属性中的共享映射。
        st->proxy->kvfs->write_inode(st->ino, new_unshared_ientry(st), true, [st](int res)
        {
            // 保存解除共享的数据库提交结果。
            st->res = res;
            // 转入第十二阶段检查映射是否成功切换。
            nfs_kv_continue_write(st, 12);
        // 以原共享属性为比较基准，防止覆盖并发搬迁或写入。
        }, [st](int res, const std::string & old_value)
        {
            // 仅当当前键存在且内容仍等于旧快照时允许解除共享。
            return res == 0 && old_value == st->ientry_text;
        });
        // 等待映射切换完成，再向独立文件提交客户端的新数据。
        return;
resume_12:
        // 解除共享遇到属性竞争时，已复制的独立数据不会在此撤销。
        if (st->res == -EAGAIN)
        {
            // Restart
            // 重新读取最新映射，判断是否仍需要复制和解除共享。
            goto resume_0;
        }
        // 其他提交错误直接返回，不再处理本次新增数据。
        if (st->res < 0)
        {
            // 取出本请求的最终结果回调。
            auto cb = std::move(st->cb);
            // 报告解除共享属性提交失败。
            cb(st->res);
            return;
        }
        // Record removed part of the shared inode as obsolete in statistics
        // 按旧共享卷累计废弃的预留字节数，供定时任务更新统计。
        st->proxy->kvfs->volume_removed[st->ientry["shared_ino"].uint64_value()] += st->ientry["shared_alloc"].uint64_value();
        // 重新生成解除共享后的属性文本供扩容比较，解析快照仍保留旧映射。
        st->ientry_text = new_unshared_ientry(st).dump();
    }
    // Non-shared write
    // 使用文件自身编号和逻辑字节偏移写入新数据，零容量参数表示独立布局。
    nfs_do_align_write(st, st->ino, st->offset, 0, 13);
    // 等待中间直接写和两端读改写全部结束。
    return;
resume_13:
    // 独立数据写成功且要求稳定提交时，非即时提交模式还需同步。
    if (st->res == 0 && st->stable && !st->was_immediate)
    {
        // 提交集群同步，完成后进入文件属性处理阶段。
        nfs_do_fsync(st, 14);
        // 同步完成之前不开始扩容或应答。
        return;
    }
resume_14:
    // 独立数据写入或同步失败时不继续提交新长度。
    if (st->res < 0)
    {
        // 取出负责最终应答的回调。
        auto cb = std::move(st->cb);
        // 返回实际写入或同步错误。
        cb(st->res);
        return;
    }
    // 空文件首次落数据、文件增长或刚解除共享时，需要更新独立文件属性。
    if (st->ientry["empty"].bool_value() ||
        // 原长度不足以覆盖新写入末端时必须发布新长度。
        st->ientry["size"].uint64_value() < st->new_size ||
        // 旧快照仍带共享编号时也进入属性更新流程。
        st->ientry["shared_ino"].uint64_value() != 0)
    {
        // 按逻辑文件编号取得或创建本代理内共享的扩容状态。
        st->ext = &st->proxy->kvfs->extends[st->ino];
        // 每笔参与扩容的请求持有一个引用，恢复等待时不重复增加。
        st->ext->refcnt++;
resume_15:
        // 被唤醒后重新比较本请求长度和下一轮待扩容目标。
        if (st->ext->next_extend < st->new_size)
        {
            // Aggregate inode extension requests
            // 将较大的文件长度纳入后续合并提交。
            st->ext->next_extend = st->new_size;
        }
        // 已有扩容条件写在途时，当前请求先等待其完成。
        if (st->ext->cur_extend > 0)
        {
            // Wait for current extend which is already in progress
            // 登记从第十五阶段恢复的回调，唤醒后重新检查合并结果。
            st->ext->waiters.push_back([st](){ nfs_kv_continue_write(st, 15); });
            // 保留当前扩容引用，避免等待期间状态被移除。
            return;
        }
        // 已完成的扩容长度尚未覆盖本请求时，需要发起新一轮提交。
        if (st->ext->done_extend < st->new_size)
        {
            // 冻结累计目标并提交一次 inode 条件更新。
            nfs_kv_extend_inode(st, 15, 15);
            // 等待第十六阶段接收数据库结果。
            return;
resume_16:
            // 归并扩容结果、清除在途标记并唤醒其他等待请求。
            nfs_kv_extend_inode(st, 16, 15);
        }
        // 本请求不再使用扩容状态，释放其持有的引用。
        st->ext->refcnt--;
        // 核对每个参与者只释放一次扩容引用。
        assert(st->ext->refcnt >= 0);
        // 没有其他在途或等待请求时才能移除按文件保存的扩容状态。
        if (st->ext->refcnt == 0)
        {
            // 删除该文件的合并记录，后续扩容从新状态开始。
            st->proxy->kvfs->extends.erase(st->ino);
        }
    }
    // 已有独立数据且长度未变化时无需立即提交属性。
    else
    {
        // 将文件编号放入去重队列，由定时任务稍后更新时间和验证值。
        st->proxy->kvfs->touch_queue.insert(st->ino);
    }
    // 扩容比较仍判定为真实冲突时，必须重新取得文件属性。
    if (st->res == -EAGAIN)
    {
        // Restart
        // 释放本轮扩容引用后从入口重试整笔写入。
        goto resume_0;
    }
    // 没有需要重试的冲突时移出最终完成回调。
    auto cb = std::move(st->cb);
    // 交还最终结果，回调可能立即释放写入状态。
    cb(st->res);
}

// 接收 NFSv3 写请求，校验参数并把异步结果转换成协议回复。
int kv_nfs3_write_proc(void *opaque, rpc_op_t *rop)
{
    // 为该 RPC 创建跨集群操作和数据库回调存活的写入状态。
    nfs_kv_write_state *st = new nfs_kv_write_state;
    // 从过程分派传入的上下文取得当前 NFS 客户端。
    nfs_client_t *self = (nfs_client_t*)opaque;
    // 关联该连接所属的代理和文件系统状态。
    st->proxy = ((nfs_client_t*)opaque)->parent;
    // 保存 RPC 对象，后续权限判断与回复编码都依赖它。
    st->rop = rop;
    // 从解码后的请求中取得文件句柄、偏移、长度及正文。
    WRITE3args *args = (WRITE3args*)rop->request;
    // 取得对应的回复存储区，供参数错误时立即填写。
    WRITE3res *reply = (WRITE3res*)rop->reply;
    // 由文件句柄解析逻辑 inode 编号。
    st->ino = kv_fh_inode(args->file);
    // 按客户端给出的文件内字节偏移定位写入起点。
    st->offset = args->offset;
    // 取声明长度与实际数据长度的较小值，避免读过请求缓冲区。
    st->size = (args->count > args->data.size ? args->data.size : args->count);
    if (st->proxy->trace)
        fprintf(stderr, "[%d] WRITE %ju %ju+%ju\n", self->nfs_fd, st->ino, st->offset, st->size);
    // 拒绝无效文件编号及有效长度超过 128 MiB 上限的请求。
    if (!st->ino || st->size > MAX_REQUEST_SIZE)
    {
        // 将参数校验失败转换为 NFS 参数无效状态。
        *reply = (WRITE3res){ .status = NFS3ERR_INVAL };
        // 直接排队发送错误回复，无需进入数据写入流程。
        rpc_queue_reply(rop);
        // 此路径没有后续异步回调，立即释放写入状态。
        delete st;
        // 以同步处理完成的返回值结束过程分派。
        return 0;
    }
    // 借用解码后的请求正文，等写入终结再交还 RPC。
    st->buf = (uint8_t*)args->data.data;
    // 两种稳定写入请求都要求稳定完成，仅不稳定模式例外。
    st->stable = (args->stable != UNSTABLE);
    // 安装统一终结回调，负责生成协议结果并销毁写入状态。
    st->cb = [st](int res)
    {
        // 从保留的 RPC 对象重新取得回复存储区。
        WRITE3res *reply = (WRITE3res*)st->rop->reply;
        // 将内部成功值或负错误码转换为 NFSv3 状态。
        *reply = (WRITE3res){ .status = vitastor_nfs_map_err(res) };
        // 只有成功回复才填写写入字节数、提交等级和验证值。
        if (res == 0)
        {
            // 报告实际采用的有效请求长度，排除共享头及物理填充。
            reply->resok.count = (unsigned)st->size;
            // 请求稳定写入或查询到即时提交时回复文件同步，否则回复不稳定。
            reply->resok.committed = st->stable || st->was_immediate ? FILE_SYNC : UNSTABLE;
            // 以服务器实例编号填充写验证值，供客户端辨别服务器实例变化。
            *(uint64_t*)reply->resok.verf = st->proxy->server_id;
        }
        // 将已填写的回复交给 RPC 编码和发送队列。
        rpc_queue_reply(st->rop);
        // 回复已交出，释放本次写入状态及残留的临时正文。
        delete st;
    };
    // 从零号阶段开始处理，零长度等路径可能在调用内完成。
    nfs_kv_continue_write(st, 0);
    // 向过程分派返回已接管请求的标志，最终结果由回调提供。
    return 1;
}

// 为共享卷整理发起不带新增正文的迁移，并回报结果及是否取得新共享位置。
void nfs_move_inode_from(nfs_proxy_t *proxy, uint64_t ino, uint64_t shared_ino, uint64_t shared_offset, std::function<void(int res, bool moved)> cb)
{
    // 后台迁移复用普通写入状态机，但没有客户端 RPC。
    nfs_kv_write_state *st = new nfs_kv_write_state;
    // 关联执行本轮整理的文件系统代理。
    st->proxy = proxy;
    // 以扫描到的共享记录头中的逻辑文件编号为迁移目标。
    st->ino = ino;
    // 迁移从文件起点处理，不指定局部覆盖偏移。
    st->offset = 0;
    // 新增字节数为零，使重定向流程保留原文件内容。
    st->size = 0;
    // 记录待迁出的共享卷，供读取最新属性后核对。
    st->force_move_from_inode = shared_ino;
    // 同时记录旧共享头的位置，避免误迁同卷其他位置的记录。
    st->force_move_from_offset = shared_offset;
    // 迁移没有客户端提供的新数据缓冲区。
    st->buf = NULL;
    // 将内部迁移标记为要求稳定提交的请求。
    st->stable = true;
    // 整理时绕过属性缓存，按数据库中的映射判断记录是否仍在使用。
    st->allow_cache = false;
    // 将通用写入结果转换成整理任务需要的双参数通知。
    st->cb = [cb, st](int res)
    {
        // 把结果码和是否已取得新共享卷编号分别交给整理方判断。
        cb(res, st->shared_inode != 0);
        // 整理回调返回后释放迁移状态及剩余临时数据。
        delete st;
    };
    // 从入口重新读取文件属性，零长度请求因带有迁移来源而继续执行。
    nfs_kv_continue_write(st, 0);
}
