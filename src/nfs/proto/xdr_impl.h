// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// Efficient XDR implementation almost compatible with rpcgen (see run-rpcgen.sh)

#pragma once

#include <sys/uio.h>
#include <stdint.h>
#include <stddef.h>
#include <string>

// 普通变长字段小于 128 字节时复制进内部输出，达到阈值就单独引用正文。
#define XDR_COPY_LENGTH 128

// 用地址和显式长度表示 XDR 字符串或二进制正文，视图本身不负责释放。
struct xdr_string_t
{
    // 有效正文的字节数，不包含长度字、对齐填充或额外终止符。
    size_t size;
    // 可指向输入报文、注册块或独立副本，解码所得地址未必以零结尾。
    char *data;

    // 需要独立保存文件句柄等内容时，按视图长度构造拥有数据的字符串。
    operator std::string()
    {
        // 显式传入字节数，避免越过报文字段找终止符。
        return std::string(data, size);
    }

    // 与以零结尾的文本比较，要求双方内容和长度都一致。
    bool operator == (const char *str)
    {
        // 空指针没有可比较的文本，即使当前字段长度为零也不匹配。
        if (!str)
            return false;
        int i;
        // 只遍历视图声明的有效字节，不读取其后的报文字段。
        for (i = 0; i < size; i++)
            // 右侧文本提前结束或当前字节不同即可判定不等。
            if (!str[i] || str[i] != data[i])
                return false;
        // 视图已耗尽时右侧仍有字符，说明只匹配了较长文本的前缀。
        if (str[i])
            return false;
        // 全部字节一致且右侧恰在边界结束。
        return true;
    }

    // 不等比较沿用相同的空指针和长度判定。
    bool operator != (const char *str)
    {
        // 直接取反完整相等条件，保持两种比较结果互补。
        return !(*this == str);
    }
};

// 协议中的无符号整数字段按 32 位交给编解码器。
typedef uint32_t u_int;
// 枚举的线上判别值占一个 32 位 XDR 单元。
typedef uint32_t enum_t;
// 布尔字段也占完整的 32 位单元，供协议结构和编解码函数共用。
typedef uint32_t bool_t;
// 公开接口仅传递上下文指针，具体游标和容器布局留在内联实现中。
struct XDR;
// 同一协议回调按上下文方向读取或写入 data，返回零表示该回调报告失败。
typedef int (*xdrproc_t)(XDR *xdrs, void *data);

// Create an empty XDR object
// 创建可独立承载一条 RPC 的空上下文，供代理在池空时补充。
XDR* xdr_create();

// Destroy the XDR object
// 在所有借用数据的操作结束后永久销毁上下文及其托管分配。
void xdr_destroy(XDR* xdrs);

// Free resources from any previous xdr_decode/xdr_encode calls
// 释放登记的普通内存并清空编解码状态，保留对象供下一条消息复用。
void xdr_reset(XDR *xdrs);

// Mark XDR as used for RDMA
// 启用 RDMA 字段规则，实际外部块由传输层另行关联。
void xdr_set_rdma(XDR *xdrs);

// Set (single) RDMA chunk buffer and its size for this xdr before decoding an RDMA message
// 输入块须提供总字节数，输出缓冲可省略长度，传空地址解除当前关联。
void xdr_set_rdma_chunk(XDR *xdrs, void *chunk, size_t chunk_size = 0);

// Get the current RDMA chunk buffer
// 查询注册缓冲基址供传输层回收，无关联时返回空指针。
void* xdr_get_rdma_chunk(XDR *xdrs);

// Try to decode <size> bytes from buffer <buf> using <fn>
// Result may contain memory allocations that will be valid until the next call to xdr_{reset,destroy,decode,encode}
// 从指定的 size 字节窗口解一个对象，后续参数可沿剩余游标继续读取。
int xdr_decode(XDR *xdrs, void *buf, unsigned size, xdrproc_t fn, void *data);

// Try to encode <data> using <fn>
// May be mixed with xdr_decode
// May be called multiple times to encode multiple parts of the same message
// 把 data 追加到当前消息，调用方应检查协议回调返回值并在最后统一收尾。
int xdr_encode(XDR *xdrs, xdrproc_t fn, void *data);

// Get current size of encoded data in <xdrs>
// 统计所有已编码段及未切分尾部的字节数，不要求先生成发送向量。
size_t xdr_encode_get_size(XDR *xdrs);

// Get the result of previous xdr_encodes as a list of <struct iovec>'s
// in <iov_list> (start) and <iov_count> (count).
// The resulting iov_list is valid until the next call to xdr_{reset,destroy}.
// It may contain references to the original data, so original data must not
// be freed until the result is fully processed (sent).
// 返回上下文持有的向量表及段数，使用期间应保持内部输出和外部正文有效。
void xdr_encode_finish(XDR *xdrs, iovec **iov_list, unsigned *iov_count);

// Remember an allocated buffer to free it later on xdr_reset() or xdr_destroy()
// 登记可由 free 释放的原始地址，交由上下文在重置时回收。
void xdr_add_malloc(XDR *xdrs, void *buf);

// Remove an allocated buffer from XDR
// 撤销首条匹配的托管记录，调用方仍须自行释放对应内存。
void xdr_del_malloc(XDR *xdrs, void *buf);

// 复制完整字符串并保留内部零字节，副本随上下文回收。
xdr_string_t xdr_copy_string(XDR *xdrs, const std::string & str);

// 复制到首个终止符之前，适用于以零结尾的文本。
xdr_string_t xdr_copy_string(XDR *xdrs, const char *str);

// 复制指定的 len 个字节并额外补零，返回的协议长度仍为 len。
xdr_string_t xdr_copy_string(XDR *xdrs, const char *str, size_t len);

void xdr_dump_encoded(XDR *xdrs);
