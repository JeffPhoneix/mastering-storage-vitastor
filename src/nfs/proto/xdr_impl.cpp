// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// Efficient XDR implementation almost compatible with rpcgen (see run-rpcgen.sh)

#include "xdr_impl_inline.h"

// 代理的空闲池没有可用对象时，为本次 RPC 创建独立编解码上下文。
XDR* xdr_create()
{
    // 由成员初值建立空缓冲，首次编解码调用再指定处理方向。
    return new XDR;
}

// 永久销毁上下文时同时回收它代管的请求内存。
void xdr_destroy(XDR* xdrs)
{
    // 先逐块释放登记过的裸指针，容器析构本身不会释放这些指向的内存。
    xdr_reset(xdrs);
    // 最后销毁对象及各向量保留的容量。
    delete xdrs;
}

// RDMA 收包入口在解析传输头之前为本次调用启用块传输规则。
void xdr_set_rdma(XDR *xdrs)
{
    // 只有协议编解码器另行标为候选块的字段才采用特殊布局。
    xdrs->rdma = true;
}

// 记录本次调用使用的单个注册缓冲，也允许传入空指针解除关联。
void xdr_set_rdma_chunk(XDR *xdrs, void *chunk, size_t chunk_size)
{
    // 已有关联时只允许清空，避免直接覆盖仍待传输层回收的地址。
    assert(!xdrs->rdma_chunk || !chunk);
    // 保存注册内存的地址，释放仍由 RDMA 分配器负责。
    xdrs->rdma_chunk = chunk;
    // 输入块按字节记下实际总长供解码核对，解除关联时把长度一并清零。
    xdrs->rdma_chunk_size = chunk ? chunk_size : 0;
}

// 供 RDMA 操作收尾时找回尚未释放的注册缓冲。
void* xdr_get_rdma_chunk(XDR *xdrs)
{
    // 取地址不会解除关联，释放方还需显式清空该记录。
    return xdrs->rdma_chunk;
}

// 在调用结束归还对象池或重新编写传输头前，清除上一轮的输入和输出状态。
void xdr_reset(XDR *xdrs)
{
    // 遍历仍由上下文代管的普通分配，提前撤销登记的缓冲不会再次进入这里。
    for (auto buf: xdrs->allocs)
    {
        // 释放解码数组、复制的字符串或登记过的普通回复缓冲。
        free(buf);
    }
    // 输入窗口借用接收方的内存，重置只丢弃游标。
    xdrs->buf = NULL;
    // 下次取出对象时默认按普通内联消息处理。
    xdrs->rdma = false;
    // 清除外部块关联，注册内存须由传输层另行回收。
    xdrs->rdma_chunk = NULL;
    // 防止下一个请求沿用旧块的字节数。
    xdrs->rdma_chunk_size = 0;
    // 允许下一个请求的候选字段消费自己的输入块。
    xdrs->rdma_chunk_used = false;
    // 在下次设置输入窗口前不再有可读字节。
    xdrs->avail = 0;
    // 移除已释放地址，保留登记表容量供后续请求复用。
    xdrs->allocs.resize(0);
    // 丢弃链表解码栈，避免下一条消息被当成旧链表的后继。
    xdrs->in_linked_list.resize(0);
    // 清空内部编码内容，同时保留可复用的存储容量。
    xdrs->cur_out.resize(0);
    // 下一段内部输出从缓冲起点开始计长。
    xdrs->last_end = 0;
    // 所有旧发送段及其借用地址随这一轮输出失效。
    xdrs->buf_list.resize(0);
}

// 为一段独立输入设置读取窗口，再让指定的协议函数按字段填入目标结构。
int xdr_decode(XDR *xdrs, void *buf, unsigned size, xdrproc_t fn, void *data)
{
    // 同一套协议函数据此选择从报文读取字段。
    xdrs->x_op = XDR_DECODE;
    // 从调用方指定的首字节开始读，重新解凭据时也会替换原游标。
    xdrs->buf = (uint8_t*)buf;
    // 每个字段只能消耗这个窗口内尚余的字节。
    xdrs->avail = size;
    // 返回协议函数的成败，成功后剩余输入可继续交给过程参数解码器。
    return fn(xdrs, data);
}

// 在已有输出之后追加一个协议对象，允许先写 RPC 头再写过程结果。
int xdr_encode(XDR *xdrs, xdrproc_t fn, void *data)
{
    // 切换到写入方向，同时保留此前编码的字节和分段记录。
    xdrs->x_op = XDR_ENCODE;
    // 将字段编码器的返回值交给调用方，发送向量稍后统一整理。
    return fn(xdrs, data);
}

// 在不固定输出地址的情况下统计当前编码字节数，供 RDMA 估算报文大小。
size_t xdr_encode_get_size(XDR *xdrs)
{
    // 从零累计，空上下文的编码长度为零。
    size_t len = 0;
    // 已切出的内部片段和直接借用的外部正文都占用传输字节。
    for (auto & buf: xdrs->buf_list)
    {
        // 此时内部段地址可能尚未回填，长度已经确定。
        len += buf.iov_len;
    }
    // 最后一次切段之后可能又写入了字段或对齐填充。
    if (xdrs->last_end < xdrs->cur_out.size())
    {
        // 只补计尚未进入向量表的尾部，避免重复计算先前的内部段。
        len += xdrs->cur_out.size() - xdrs->last_end;
    }
    // 返回全部编码段的字节总数。
    return len;
}

// 全部字段写完后固定内部片段地址，向传输层交出有序的散布发送向量。
void xdr_encode_finish(XDR *xdrs, iovec **iov_list, unsigned *iov_count)
{
    // 若还有未登记的输出尾部，需把它放在最后一个外部数据段之后。
    if (xdrs->last_end < xdrs->cur_out.size())
    {
        // 先用空地址标识内部片段，长度只覆盖上次切分以来追加的字节。
        xdrs->buf_list.push_back((iovec){
            .iov_base = 0,
            .iov_len = xdrs->cur_out.size() - xdrs->last_end,
        });
        // 记录内部输出已全部入表，避免再次收尾时重复追加同一段。
        xdrs->last_end = xdrs->cur_out.size();
    }
    // 等向量扩容结束再取当前基址，早先保存的地址可能已经失效。
    uint8_t *cur_buf = xdrs->cur_out.data();
    // 按报文顺序回填内部地址，外部正文保留调用方提供的地址。
    for (auto & buf: xdrs->buf_list)
    {
        // 空基址是内部段占位标记，外部段不消耗内部缓冲空间。
        if (!buf.iov_base)
        {
            // 当前游标对应这个内部片段的第一个字节。
            buf.iov_base = cur_buf;
            // 按该片段的长度推进，定位下一段内部数据。
            cur_buf += buf.iov_len;
        }
    }
    // 返回上下文持有的向量表，使用期间要保持表和底层数据有效。
    *iov_list = xdrs->buf_list.data();
    // 返回向量条数，发送端按每条的 iov_len 计算实际字节数。
    *iov_count = xdrs->buf_list.size();
}

void xdr_dump_encoded(XDR *xdrs)
{
    for (auto & buf: xdrs->buf_list)
    {
        for (int i = 0; i < buf.iov_len; i++)
           printf("%02x", ((uint8_t*)buf.iov_base)[i]);
    }
    printf("\n");
}

// 把需要跨回调存活的普通堆缓冲交给当前 XDR 统一回收。
void xdr_add_malloc(XDR *xdrs, void *buf)
{
    // 登记原始分配地址，重置时将对每条记录调用一次 free。
    xdrs->allocs.push_back(buf);
}

// 调用方准备自行释放缓冲时，先从上下文的回收清单中撤销登记。
void xdr_del_malloc(XDR *xdrs, void *buf)
{
    // 按分配地址逐项查找，未登记的地址不会改变清单。
    for (int i = 0; i < xdrs->allocs.size(); i++)
    {
        // 必须匹配原始指针，指向同一分配内部的切片不会命中。
        if (xdrs->allocs[i] == buf)
        {
            // 这里只删除回收记录，实际释放由调用方执行。
            xdrs->allocs.erase(xdrs->allocs.begin()+i);
            // 找到第一条匹配记录后结束搜索。
            break;
        }
    }
}

// 将临时字符串复制到能随 RPC 回复继续存活的独立缓冲。
xdr_string_t xdr_copy_string(XDR *xdrs, const std::string & str)
{
    // 为本地字符串终止符额外预留一个字节。
    char *cp = (char*)malloc_or_die(str.size()+1);
    // 按显式长度复制，字符串内部的零字节也属于正文。
    memcpy(cp, str.data(), str.size());
    // 在正文之后补零，供需要终止符的本地访问使用。
    cp[str.size()] = 0;
    // 将副本登记到本次请求，源字符串析构后回复仍能引用副本。
    xdr_add_malloc(xdrs, cp);
    // 对外报告原始字节数，编码时不发送额外的终止符。
    return (xdr_string_t){ str.size(), cp };
}

// 为以零结尾的文本推导正文长度后复用定长复制路径。
xdr_string_t xdr_copy_string(XDR *xdrs, const char *str)
{
    // 首个零字节界定文本末尾，含嵌入零的内容应由调用方明确给出长度。
    return xdr_copy_string(xdrs, str, strlen(str));
}

// 从给定地址复制指定字节数，无需源数据自带终止符。
xdr_string_t xdr_copy_string(XDR *xdrs, const char *str, size_t len)
{
    // 除有效区间外再分配一个本地终止字节。
    char *cp = (char*)malloc_or_die(len+1);
    // 严格复制调用方提供的范围，避免向后搜索字符串末尾。
    memcpy(cp, str, len);
    // 在副本末端补零，不改变协议字段的有效长度。
    cp[len] = 0;
    // 副本由上下文在请求收尾时释放。
    xdr_add_malloc(xdrs, cp);
    // 返回显式长度与副本地址，供回复结构直接保存。
    return (xdr_string_t){ len, cp };
}
