// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// Efficient XDR implementation almost compatible with rpcgen (see run-rpcgen.sh)

// XDR in a nutshell:
//
// int: big endian 32bit
// unsigned: BE 32bit
// enum: BE 32bit
// bool: BE 32bit 0/1
// hyper: BE 64bit
// unsigned hyper: BE 64bit
// float: BE float
// double: BE double
// quadruple: BE long double
// opaque[n] (fixed-length): bytes, padded to !(n%4)
// opaque (variable-length): BE 32bit length, then n bytes, padded to !(n%4)
// string: same as opaque
// array<T>[n] (fixed-length): n items of type T
// vector<T> (variable-length): BE 32bit length, then n items of type T
// struct: components in the same order as specified
// union: BE 32bit variant id, then variant of the union
// void: nothing (empty, 0 byte data)
// optional (XDR T*): BE 32bit 1/0, then T or nothing
// linked list: sequence of optional entries
//
// RPC over TCP:
//
// BE 32bit length, then rpc_msg, then the procedure message itself
//
// RPC over RDMA:
// RFC 8166 - Remote Direct Memory Access Transport for Remote Procedure Call Version 1
// RFC 8267 - Network File System (NFS) Upper-Layer Binding to RPC-over-RDMA Version 1
// RFC 8797 - Remote Direct Memory Access - Connection Manager (RDMA-CM) Private Data for RPC-over-RDMA Version 1
// message is received in an RDMA Receive operation
// message: list of read chunks, list of write chunks, optional reply write chunk, then actual RPC body if present
// read chunk: BE 32bit position, BE 32bit registered memory key, BE 32bit length, BE 64bit offset
// write chunk: BE 32bit registered memory key, BE 32bit length, BE 64bit offset
// in reality for NFS 3.0: only 1 read chunk in write3 and symlink3, only 1 write chunk in read3 and readlink3
// read chunk is read by the server using RDMA Read from the client memory after receiving RPC request
// write chunk is pushed by the server using RDMA Write to the client memory before sending RPC reply
// connection is established using RDMA-CM at default port 20049

#pragma once

#undef NDEBUG
#include <assert.h>

#include "xdr_impl.h"

#include <string.h>
#include <endian.h>
#include <vector>

#include "malloc_or_die.h"

#define FALSE 0
#define TRUE 1
#define XDR_ENCODE 0
#define XDR_DECODE 1
#define BYTES_PER_XDR_UNIT 4
#define IXDR_PUT_U_LONG(a, b)
#define IXDR_GET_U_LONG(a) 0
#define IXDR_PUT_BOOL(a, b)
#define IXDR_GET_BOOL(a) 0
#define XDR_INLINE(xdrs, len) NULL

// 解码一层可选链表时暂存连续节点和待回填的链接信息。
struct xdr_linked_list_t
{
    // 用节点编解码函数识别当前链表的同类型后继。
    xdrproc_t fn;
    // entry_size 是单个本机节点的字节数，size 和 cap 分别按节点计数和计容量。
    unsigned entry_size, size, cap;
    // 连续节点区的当前基址，扩容后可能改变，链接要等地址稳定再回填。
    void *base;
    // has_next 保存后继存在标记，link_offset 供逐节点定位链接字段。
    unsigned has_next, link_offset;
};

// 一条 RPC 的协议函数共享输入游标、暂存分配、外部块和分段输出。
struct XDR
{
    // 由入口设置读写方向，使协议字段函数能同时服务请求解码和回复编码。
    int x_op;
    // 默认走普通报文布局，RDMA 收包入口显式打开块传输规则。
    bool rdma = false;
    // 传输层关联的单个注册缓冲，可承载拉取的请求正文或待读出的回复数据。
    void *rdma_chunk = NULL;
    // 输入块的实际总字节数，用来核对字段长度及可能的对齐填充。
    size_t rdma_chunk_size = 0;
    // 解码成功取走外部正文后置位，阻止第二个字段重复消费同一块。
    bool rdma_chunk_used = false;

    // For decoding:
    // 指向当前输入窗口中下一个尚未解码的字节。
    uint8_t *buf = NULL;
    // 从游标起可读取的剩余字节数，字段连同填充一起扣减。
    unsigned avail = 0;
    // 保存重置时需要逐一释放的普通分配，包括数组和回复副本。
    std::vector<void*> allocs;
    // 栈顶对应正在解析的链表，嵌套不同类型的节点时另开一层。
    std::vector<xdr_linked_list_t> in_linked_list;

    // For encoding:
    // 连续保存长度字、标量、短正文和填充，外部大段数据无需复制进来。
    std::vector<uint8_t> cur_out;
    // 已登记到发送向量的内部字节终点，后续新增段从此偏移开始。
    unsigned last_end = 0;
    // 按线上顺序交错保存内部片段占位项和直接指向外部正文的向量。
    std::vector<iovec> buf_list;
};

// 计算字段正文连同四字节对齐填充共占多少字节。
uint64_t inline len_pad4(uint32_t len)
{
    // 先扩展到 64 位再加三并清掉低两位，避免接近 32 位上限时回绕。
    return ((uint64_t)len + 3) & ~(uint64_t)3;
}

// 按协议已知的固定字节数传递不透明字段，报文中无需另写长度字。
inline int xdr_opaque(XDR *xdrs, void *data, uint32_t len)
{
    // 无符号长度为零时既没有正文也没有填充。
    if (len <= 0)
    {
        // 空字段直接成功，不访问数据指针或推进游标。
        return 1;
    }
    // 解码时目标结构已提供固定大小的存放空间。
    if (xdrs->x_op == XDR_DECODE)
    {
        // 读取边界必须覆盖正文末尾的对齐字节。
        uint64_t padded = len_pad4(len);
        // 即使正文本身齐全，缺少应有填充也不能定位下一字段。
        if ((uint64_t)xdrs->avail < padded)
            // 保持当前游标不变并向上层报告截断。
            return 0;
        // 只复制有效正文，协议填充不属于目标字段。
        memcpy(data, xdrs->buf, len);
        // 跳过对齐后的整个字段，让下一次读取落在单元边界。
        xdrs->buf += padded;
        // 同步扣除已经越过的正文字节和填充字节。
        xdrs->avail -= (unsigned)padded;
    }
    else
    {
        // 记下追加前的输出长度，作为固定字段的起始偏移。
        unsigned old = xdrs->cur_out.size();
        // 已对齐时无需补齐，否则还需一到三个字节。
        uint32_t pad = (len & 3) ? (4 - (len & 3)) : 0;
        // 一次扩出正文和填充所需的内部空间。
        xdrs->cur_out.resize(old + len + pad);
        // 从原输出末尾开始复制调用方提供的固定长度内容。
        memcpy(xdrs->cur_out.data()+old, data, len);
        // 未对齐时循环会从 old 开始清零，写入位置与刚复制的正文起点重合。
        for (uint32_t i = 0; i < pad; i++)
            xdrs->cur_out[old+i] = 0;
    }
    // 固定长度字段的读写路径已结束。
    return 1;
}

// 编解码带长度前缀的变长正文，按字段标记和传输模式选择内联或外部数据。
inline int xdr_bytes(XDR *xdrs, xdr_string_t *data, uint32_t maxlen, bool rdma_chunk = false)
{
    // 解码先验证长度，再决定正文应从当前输入还是已取回的块中取得。
    if (xdrs->x_op == XDR_DECODE)
    {
        // 至少要有一个完整的 32 位长度字才可读取字段。
        if (xdrs->avail < 4)
            // 长度前缀截断，尚未消耗输入。
            return 0;
        // 将大端前缀还原为不含对齐填充的正文有效字节数。
        uint32_t len = be32toh(*((uint32_t*)xdrs->buf));
        // 在选择正文来源之前核对该协议字段允许的最大字节数。
        if (len > maxlen)
            // 超出上限时拒绝交出数据视图。
            return 0;
        // 仅当字段允许分块、连接启用 RDMA 且块已就绪时才绕过内联正文。
        if (rdma_chunk && xdrs->rdma && xdrs->rdma_chunk)
        {
            // Take (only a single) RDMA chunk from xdrs->rdma_chunk while decoding
            // 这份上下文只能给一个字段提供外部输入块。
            if (xdrs->rdma_chunk_used)
                // 再次请求同一块时报告解码失败。
                return 0;
            // Chunk total must match the XDR opaque length (possibly padded to 4 bytes)
            // 算出包含可选尾部填充的另一种合法块长度。
            uint64_t padded_len = len_pad4(len);
            // 实际拉取的总字节数必须恰好等于正文长度或其对齐长度。
            if (xdrs->rdma_chunk_size != len && xdrs->rdma_chunk_size != padded_len)
                // 块大小与前缀不符时不向业务层暴露这段内存。
                return 0;
            // 核对通过后占用这一块，后续字段不能重复取用。
            xdrs->rdma_chunk_used = true;
            // 直接借用传输层已拉取的正文，省去再次复制。
            data->data = (char*)xdrs->rdma_chunk;
            // 即使外部块含填充，业务层也只看到前缀声明的长度。
            data->size = len;
            // 正文在外部块中，内联游标只越过长度字。
            xdrs->buf += 4;
            // 输入窗口只扣除刚读取的四字节前缀。
            xdrs->avail -= 4;
            // 外部视图已就绪，跳过下面的内联正文检查。
            return 1;
        }
        // 没有关联外部块时，即使字段允许 RDMA 也按内联布局取数。
        uint64_t padded = len_pad4(len);
        // 用 64 位总长把四字节前缀和已补齐的正文一起计入。
        uint64_t total = 4 + padded;
        // 必须确认全部正文和填充都落在剩余输入窗口内。
        if ((uint64_t)xdrs->avail < total)
            // 字段不完整时不推进游标，交给调用方构造参数错误。
            return 0;
        // 视图长度排除前缀和对齐字节。
        data->size = len;
        // 直接引用前缀后的接收内存，异步使用期间必须保持原缓冲有效。
        data->data = (char*)(xdrs->buf+4);
        // 跨过完整内联字段，定位下一协议成员。
        xdrs->buf += total;
        // 通过边界检查后，总长可安全从剩余字节数中扣除。
        xdrs->avail -= (unsigned)total;
    }
    else
    {
        // Always encode RDMA chunks as separate iovecs
        // 普通正文小于 128 字节才内联复制，启用 RDMA 的候选字段始终单独成段。
        if (data->size < XDR_COPY_LENGTH && (!rdma_chunk || !xdrs->rdma))
        {
            // 以已有输出末尾作为新长度字的起点。
            unsigned old = xdrs->cur_out.size();
            // 为四字节长度和短正文一次预留连续空间。
            xdrs->cur_out.resize(old + 4+data->size);
            // 长度字使用大端序，只记录有效正文大小。
            *(uint32_t*)(xdrs->cur_out.data() + old) = htobe32(data->size);
            // 空字段只需写零长度，允许正文地址为空。
            if (data->size)
                // 把短正文紧接在长度字后，后续发送直接使用内部副本。
                memcpy(xdrs->cur_out.data()+old+4, data->data, data->size);
        }
        else
        {
            // 大正文或 RDMA 候选块只把长度前缀追加到内部缓冲。
            unsigned old = xdrs->cur_out.size();
            // 给即将封尾的内部片段增加一个长度单元。
            xdrs->cur_out.resize(old + 4);
            // 外部正文的有效长度仍要写进协议消息。
            *(uint32_t*)(xdrs->cur_out.data() + old) = htobe32(data->size);
            // 先登记截至长度字的内部片段，等全部编码结束再回填可能变化的基址。
            xdrs->buf_list.push_back((iovec){
                .iov_base = 0,
                .iov_len = xdrs->cur_out.size() - xdrs->last_end,
            });
            // 将切分点移到长度字之后，下一段内部输出从这里重新计长。
            xdrs->last_end = xdrs->cur_out.size();
            // 正文作为独立向量借用原地址，直到传输层消费完成前都要保留它。
            xdrs->buf_list.push_back((iovec)
            {
                .iov_base = (void*)data->data,
                .iov_len = data->size,
            });
        }
        // 普通正文即使单独成段也要补齐，RDMA 候选块在该模式下跳过填充。
        if ((data->size & 3) && (!rdma_chunk || !xdrs->rdma))
        {
            // No padding for RDMA chunks
            // 根据有效长度的低两位算出距下一单元还差几个字节。
            int pad = 4-(data->size & 3);
            // 填充写到内部输出末尾，外部正文的长度和内容保持不变。
            unsigned old = xdrs->cur_out.size();
            // 在下一字段写入前留出全部对齐空间。
            xdrs->cur_out.resize(old+pad);
            // 逐字节补零，单独成段的正文之后也会按向量顺序发送这些字节。
            for (int i = 0; i < pad; i++)
                xdrs->cur_out[old+i] = 0;
        }
    }
    // 已完成内联视图解析或输出布局，实际传输由调用方安排。
    return 1;
}

// XDR 字符串沿用变长字节串布局，线上长度不包括本地终止符。
inline int xdr_string(XDR *xdrs, xdr_string_t *data, uint32_t maxlen, bool rdma_chunk = false)
{
    // 将字段上限和是否允许外部块一并传递，并保留底层返回值。
    return xdr_bytes(xdrs, data, maxlen, rdma_chunk);
}

// 读写一个大端 32 位单元，供计数、枚举和布尔字段共用。
inline int xdr_u_int(XDR *xdrs, void *data)
{
    // 输入方向从当前报文游标取值。
    if (xdrs->x_op == XDR_DECODE)
    {
        // 剩余不足四字节时无法还原完整数值。
        if (xdrs->avail < 4)
            // 保留游标并通知上层该标量被截断。
            return 0;
        // 将线上大端值转换为本机字节序后写入协议结构。
        *((uint32_t*)data) = be32toh(*((uint32_t*)xdrs->buf));
        // 游标越过一个完整的 XDR 单元。
        xdrs->buf += 4;
        // 从输入余额中扣掉本次读取的四个字节。
        xdrs->avail -= 4;
    }
    else
    {
        // 记下追加位置，扩容后按偏移重新取得写入地址。
        unsigned old = xdrs->cur_out.size();
        // 在内部输出中给该标量留出四字节空间。
        xdrs->cur_out.resize(old + 4);
        // 将本机整数转为大端后写入新分配的单元。
        *(uint32_t*)(xdrs->cur_out.data() + old) = htobe32(*(uint32_t*)data);
    }
    // 一个完整的 32 位字段已经读出或追加。
    return 1;
}

// 为显式声明为 uint32_t 的协议字段提供统一入口。
inline int xdr_uint32_t(XDR *xdrs, void *data)
{
    // 复用无符号单元的字节序转换和截断检查。
    return xdr_u_int(xdrs, data);
}

// 按 32 位单元传递枚举判别值，具体分支由协议结构选择。
inline int xdr_enum(XDR *xdrs, void *data)
{
    // 此层只读写数值，不检查它是否属于某个枚举的已知取值。
    return xdr_u_int(xdrs, data);
}

// 按协议单元宽度处理布尔字段，例如读回复的文件结束标志。
inline int xdr_bool(XDR *xdrs, void *data)
{
    // 直接沿用整数路径，解码时没有额外限制输入只能取零或一。
    return xdr_u_int(xdrs, data);
}

// 读写文件偏移等 64 位字段，线上占两个连续的 XDR 单元。
inline int xdr_uint64_t(XDR *xdrs, void *data)
{
    // 从输入读取时必须一次取得完整的高低两部分。
    if (xdrs->x_op == XDR_DECODE)
    {
        // 少于八字节表明该 64 位字段被截断。
        if (xdrs->avail < 8)
            // 在改动目标值和游标之前报告失败。
            return 0;
        // 按完整 64 位大端值转换，保留文件偏移的全部高位。
        *((uint64_t*)data) = be64toh(*((uint64_t*)xdrs->buf));
        // 从下一字段的首字节继续读取。
        xdrs->buf += 8;
        // 余额同步减少两个协议单元。
        xdrs->avail -= 8;
    }
    else
    {
        // 以当前输出长度记录宽整数的起点。
        unsigned old = xdrs->cur_out.size();
        // 为完整的 64 位编码扩出八个连续字节。
        xdrs->cur_out.resize(old + 8);
        // 将本机宽整数转换为高字节在前的线上格式。
        *(uint64_t*)(xdrs->cur_out.data() + old) = htobe64(*(uint64_t*)data);
    }
    // 两个单元的读写均已完成。
    return 1;
}

// Parse inconvenient shitty linked lists as arrays
// 用存在标记表示可选对象，解码同类型链表时先收集连续节点再恢复指针。
inline int xdr_pointer(XDR *xdrs, char **data, unsigned entry_size, xdrproc_t entry_fn)
{
    // 解码根据存在标记区分空指针、链表首节点和同类型后继。
    if (xdrs->x_op == XDR_DECODE)
    {
        // 空指针本身也必须有完整的四字节存在标记。
        if (xdrs->avail < 4)
            // 标记缺失时无法判断后面是否还有对象。
            return 0;
        // 将大端标记读成本机数值，非零表示后面跟着节点。
        uint32_t has_next = be32toh(*((uint32_t*)xdrs->buf));
        // 越过存在标记，让节点解码器从正文开始读取。
        xdrs->buf += 4;
        // 同步扣除标记占用的输入字节。
        xdrs->avail -= 4;
        // 先按空链接初始化，链尾无需再写入后继指针。
        *data = NULL;
        // 栈空或节点函数与栈顶不同，说明需要独立解析一层可选对象。
        if (!xdrs->in_linked_list.size() ||
            xdrs->in_linked_list.back().fn != entry_fn)
        {
            // 只有存在首节点才分配节点区，空对象保留刚写入的空指针。
            if (has_next)
            {
                // 初始空间容纳两个节点，后续按需成倍扩展。
                unsigned cap = 2;
                // 按本机节点大小分配连续存储，线上每个节点的长度可不同。
                void *base = malloc_or_die(entry_size * cap);
                // 首节点先计入大小，压栈后其链接字段可回传是否还有后继。
                xdrs->in_linked_list.push_back((xdr_linked_list_t){
                    .fn = entry_fn,
                    .entry_size = entry_size,
                    .size = 1,
                    .cap = cap,
                    .base = base,
                    .has_next = 0,
                    .link_offset = 0,
                });
                // 暂时交出首节点地址，若后续扩容移动内存还要更新它。
                *data = (char*)base;
                // 解码首节点内容，遇到同类型 next 时由内层调用登记后继信息。
                if (!entry_fn(xdrs, base))
                    // 首节点解码失败直接返回，此时节点区尚未加入统一回收表。
                    return 0;
                // 首节点回调结束后重新取得当前层状态，继续消费同一链表。
                auto & ll = xdrs->in_linked_list.back();
                // 每轮解析一个由前一节点标记存在的后继，直到遇到空链接。
                while (ll.has_next)
                {
                    // 清掉刚消费的标记，由本轮节点的链接字段决定是否继续。
                    ll.has_next = 0;
                    // 已有节点占满连续区域时，须先扩容才能写入下一节点。
                    if (ll.size >= ll.cap)
                    {
                        // 容量按节点数翻倍，减少长链表反复重新分配的次数。
                        ll.cap *= 2;
                        // 更新可能移动的基址，节点间指针留到全部扩容结束后再建立。
                        ll.base = realloc_or_die(ll.base, ll.entry_size * ll.cap);
                    }
                    // 用已收集节点数计算空槽字节偏移，将下一节点解到该槽。
                    if (!entry_fn(xdrs, (uint8_t*)ll.base + ll.entry_size*ll.size))
                        // 后继解码失败则中止整条链，跳过后续链接回填和登记。
                        return 0;
                    // 只有节点解码成功才将其计入已收集的数量。
                    ll.size++;
                }
                // 地址稳定后依次连接相邻节点，最后一个节点保留空链接。
                for (unsigned i = 0; i < ll.size-1; i++)
                {
                    // 从当前节点基址定位链接字段，把下一节点的最终地址写进去。
                    *(void**)((uint8_t*)ll.base + i*ll.entry_size + ll.link_offset) =
                        (uint8_t*)ll.base + (i+1)*ll.entry_size;
                }
                // 用最终基址覆盖最初交出的指针，反映扩容可能造成的搬移。
                *data = (char*)ll.base;
                // 整条链只登记一次连续分配，重置时无需逐节点释放。
                xdrs->allocs.push_back(ll.base);
                // 当前链表已经组装完毕，恢复外层对象的解码状态。
                xdrs->in_linked_list.pop_back();
            }
        }
        else
        {
            // 递归遇到相同的节点函数时，将链接信息交回正在收集节点的外层。
            auto & ll = xdrs->in_linked_list.back();
            // 外层循环依据刚读出的标记决定是否再解一个节点。
            xdrs->in_linked_list.back().has_next = has_next;
            // 从链接地址减去数组基址和当前计数对应的字节跨度，记录回填偏移。
            xdrs->in_linked_list.back().link_offset = (uint8_t*)data - (uint8_t*)ll.base - ll.entry_size*ll.size;
        }
    }
    else
    {
        // 编码可选对象时先记下存在标记的写入位置。
        unsigned old = xdrs->cur_out.size();
        // 无论指针是否为空都要输出一个完整标记。
        xdrs->cur_out.resize(old + 4);
        // 只传递大端零或一，进程内指针地址不会进入报文。
        *(uint32_t*)(xdrs->cur_out.data() + old) = htobe32(*data ? 1 : 0);
        // 空链接在标记处结束，非空对象还需编码它的字段。
        if (*data)
            // 节点函数可继续编码后继，这里未检查其返回值。
            entry_fn(xdrs, *data);
    }
    // 未经提前失败返回的路径统一报告成功，包括只读取空标记的情况。
    return 1;
}

// 处理带元素个数前缀的变长数组，按本机元素步长定位对象并逐个调用协议函数。
inline int xdr_array(XDR *xdrs, char **data, uint32_t* len, uint32_t maxlen, uint32_t entry_size, xdrproc_t fn)
{
    // 解码先从报文取得元素数量，再为本机表示分配空间。
    if (xdrs->x_op == XDR_DECODE)
    {
        // 数组即使为空也必须包含一个完整的计数字。
        if (xdrs->avail < 4)
            // 计数前缀截断时不能确定应读取多少个元素。
            return 0;
        // 把大端元素个数写入目标结构，后续循环和调用方共用这个计数。
        *len = be32toh(*((uint32_t*)xdrs->buf));
        // maxlen 限制元素个数，例如 AUTH_SYS 的附属组最多为 16 个。
        if (*len > maxlen)
            // 超过协议上限时拒绝分配，计数字仍在当前输入位置。
            return 0;
        // 计数合法后将游标移到首元素的线上表示。
        xdrs->buf += 4;
        // 扣除计数前缀，其余字节由各元素解码器分别消费。
        xdrs->avail -= 4;
        // 按非零本机元素大小反推可容纳的最大个数，避免 32 位分配乘积回绕。
        if (*len > UINT32_MAX/entry_size)
            // 所需字节数超出范围时退出，此时计数前缀已经消耗。
            return 0;
        // 用元素步长乘以个数分配连续目标区，供上层按数组下标访问。
        *data = (char*)malloc_or_die(entry_size * (*len));
        // 按声明的元素个数逐槽解码，零长度数组跳过循环。
        for (uint32_t i = 0; i < *len; i++)
            // 元素函数自行推进输入游标，此处不会因其返回零而停止。
            fn(xdrs, *data + entry_size*i);
        // 将整个数组的原始地址交给上下文统一释放。
        xdrs->allocs.push_back(*data);
    }
    else
    {
        // 输出数组时先定位元素计数前缀。
        unsigned old = xdrs->cur_out.size();
        // 为数组计数预留一个 32 位协议单元。
        xdrs->cur_out.resize(old + 4);
        // 在线上写入大端元素个数，接收方据此决定解码次数。
        *(uint32_t*)(xdrs->cur_out.data() + old) = htobe32(*len);
        // 沿本机连续数组逐项取值，保持原有元素顺序。
        for (uint32_t i = 0; i < *len; i++)
            // 由元素函数决定实际编码长度，当前循环未传播其失败返回值。
            fn(xdrs, *data + entry_size*i);
    }
    // 数组层通过自身检查后返回成功，无法据此确认每个元素回调都成功。
    return 1;
}
