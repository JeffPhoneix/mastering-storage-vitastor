#pragma once

#include "rpc.h"
#include "rpc_rdma.h"

// 先声明单次调用对象，让各服务共用同一种处理回调。
struct rpc_op_t;

// Handler should return 1 if the request is processed asynchronously
// and requires the incoming message to not be freed until processing ends,
// 0 otherwise.
// opaque 来自过程表，返回非零表示调用方还要保留承载请求的接收缓冲。
typedef int (*rpc_handler_t)(void *opaque, rpc_op_t *rop);

// 将一个 RPC 过程的分派键、编解码方法和本机对象布局登记在同一表项中。
struct rpc_service_proc_t
{
    // 程序号区分 NFS、挂载和端口映射等服务。
    uint32_t prog;
    // 服务版本决定该程序采用哪套参数和回复格式。
    uint32_t vers;
    // 过程号在指定程序和版本内选出具体操作。
    uint32_t proc;
    // 参数和凭据解码通过后，由此回调执行服务操作并安排应答。
    rpc_handler_t handler_fn;
    // 从 RPC 头之后继续解码请求，无参数过程允许留空。
    xdrproc_t req_fn;
    // 请求结构占用的本机字节数也决定后面回复区的起点。
    uint32_t req_size;
    // 分派成功后交给操作对象，空指针表示无需编码过程结果。
    xdrproc_t resp_fn;
    // 为处理函数填写的回复结构预留这些字节，变长数据另行保存。
    uint32_t resp_size;
    // 原样传给处理函数的服务上下文，例如注册过程表的 NFS 客户端对象。
    void *opaque;
};

// 让有序过程表既能精确查找调用，也能按程序号定位版本范围。
inline bool operator < (const rpc_service_proc_t & a, const rpc_service_proc_t & b)
{
    // 依次比较程序、版本和过程号，回调地址与结构大小不参与键的判等。
    return a.prog < b.prog || a.prog == b.prog && (a.vers < b.vers || a.vers == b.vers && a.proc < b.proc);
}

// RDMA 调用还要随请求保存传输头及其中的块描述。
struct rdma_msg;

// 一次 RPC 从接收、业务回调到回复发送收尾共用这份状态。
struct rpc_op_t
{
    // 常规分派保存所属 nfs_client_t，回复排队时据此选择连接和传输方式。
    void *client;
    // 指向接收分配的基址，回收时用它定位缓冲，即使消息从中间开始。
    void *buffer;
    // 请求沿此上下文解码，回复也借用其中的分配记录和输出向量。
    XDR *xdrs;
    // 仅在凭据类型为 AUTH_SYS 时从凭据正文解析用户和组信息。
    authsys_parms auth_sys;
    // 输入头提供分派参数，输出头沿用请求事务号并携带 RPC 接受或拒绝状态。
    rpc_msg in_msg, out_msg;
    // RDMA 收包时复制的传输头，后续读块和写回复都要查询其中的段列表。
    rdma_msg in_rdma_msg;
    // 非零时传输头改用 RDMA_ERROR，报告版本或块描述错误。
    rpc_rdma_errcode rdma_error;
    // 命中过程表后紧接操作对象分配的参数区，由请求解码器填写。
    void *request;
    // 参数区之后的结果区由业务处理函数或其异步回调填写。
    void *reply;
    // 有过程结果时在 RPC 回复头之后调用，参数解码失败时保持为空。
    xdrproc_t reply_fn;
    // TCP 首段借用此大端记录标记，最高位标识末片，其余位给出正文总字节数。
    uint32_t reply_marker;
    // TCP 回复发完时据此判断是否需要扣回先前保留的接收缓冲引用。
    bool referenced;
};

// 编码已填写的回复并交给传输队列，发送路径仍需持有操作对象和数据缓冲。
void rpc_queue_reply(rpc_op_t *rop);
