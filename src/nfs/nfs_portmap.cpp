// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// Portmap service for NFS proxy

#include <netinet/in.h>
#include <string.h>

#include "proto/portmap.h"
#include "proto/xdr_impl_inline.h"

#include "malloc_or_die.h"
#include "nfs_portmap.h"
#include "sha256.h"
#include "str_util.h"

/*
 * The NULL procedure. All protocols/versions must provide a NULL procedure
 * as index 0.
 * It is used by clients, and rpcinfo, to "ping" a service and verify that
 * the service is available and that it does support the indicated version.
 */
// V2 和 V3 的零号过程共用此入口，仅确认所请求的服务版本可达。
static int pmap2_null_proc(struct rpc_context *rpc, rpc_op_t *rop)
{
    // 探活无需查询登记表，直接排队发送无过程响应体的 RPC 回复。
    rpc_queue_reply(rop);
    // 探活不占用后续接收缓冲区引用。
    return 0;
}

/*
 * v2 GETPORT.
 * This is the lookup function for portmapper version 2.
 * A client provides program, version and protocol (tcp or udp)
 * and portmapper returns which port that service is available on,
 * (or 0 if no such program is registered.)
 */
// V2 GETPORT 从代理登记表中查找程序、版本和传输协议对应的数值端口。
static int pmap2_getport_proc(portmap_service_t *self, rpc_op_t *rop)
{
    // 读取已解码的查询条件，请求自带的端口字段不参与查找。
    PMAP2GETPORTargs *args = (PMAP2GETPORTargs *)rop->request;
    // V2 的响应体只有一个由 XDR 编码的无符号端口值。
    uint32_t *reply = (uint32_t *)rop->reply;
    // 在有序登记表中找到首个不小于查询键的候选项，随后还要核对是否匹配。
    auto it = self->reg_ports.lower_bound((portmap_id_t){
        // 程序号区分端口映射、NFS 和挂载服务。
        .prog = args->prog,
        // 同一程序的不同 RPC 版本分别登记。
        .vers = args->vers,
        // 只有 IPPROTO_UDP 选择 UDP，其余协议号均按 TCP 键查找。
        .udp = args->prot == IPPROTO_UDP,
        // V2 查询从该传输协议的 IPv4 项开始定位。
        .ipv6 = false,
    });
    // 排除表尾和相邻键，但未复核地址族，只有同键 IPv6 项时也可能命中。
    if (it != self->reg_ports.end() &&
        it->prog == args->prog && it->vers == args->vers &&
        it->udp == (args->prot == IPPROTO_UDP))
    {
        // 命中后直接返回登记端口，网络字节序转换由 XDR 完成。
        *reply = it->port;
    }
    else
    {
        // V2 用端口零表示没有匹配的服务，RPC 本身仍可成功完成。
        *reply = 0;
    }
    // 无论命中与否，都按相同的整数响应格式排队。
    rpc_queue_reply(rop);
    // 查询结果已写入响应区，接收端可释放输入引用。
    return 0;
}

/*
 * v2 DUMP.
 * This RPC returns a list of all endpoints that are registered with
 * portmapper.
 */
// V2 DUMP 将登记表中可用 IPv4 表示的端点整理为协议链表。
static int pmap2_dump_proc(portmap_service_t *self, rpc_op_t *rop)
{
    // 按全部登记项数预留连续节点，过滤 IPv6 后实际使用量可能更少。
    pmap2_mapping_list *list = (pmap2_mapping_list*)malloc_or_die(sizeof(pmap2_mapping_list) * self->reg_ports.size());
    // 让本次 XDR 上下文在回复资源回收时释放整块节点数组。
    xdr_add_malloc(rop->xdrs, list);
    // 获取用于交付链表首地址的 V2 响应区。
    PMAP2DUMPres *reply = (PMAP2DUMPres *)rop->reply;
    // i 只统计已经写入的 IPv4 节点，同时指向下一个空位。
    int i = 0;
    // 按登记键顺序扫描所有端点，逐项决定是否放入 V2 列表。
    for (auto it = self->reg_ports.begin(); it != self->reg_ports.end(); it++)
    {
        // V2 记录没有地址族字段，跳过 IPv6 项且不消耗输出槽位。
        if (it->ipv6)
            continue;
        // 将保留的映射紧密写入数组，避免链表中出现未初始化的空洞。
        list[i] = {
            .map = {
                // 保留程序号和版本号，客户端可据此区分同端口上的不同服务。
                .prog = it->prog,
                .vers = it->vers,
                // 将内部传输标志还原为 V2 使用的 IP 协议号。
                .prot = it->udp ? IPPROTO_UDP : IPPROTO_TCP,
                // 返回此服务登记的数值端口。
                .port = it->port,
            },
            // 先连接下一个数组位置，遍历结束后再截断最后一个有效节点。
            .next = list+i+1,
        };
        // 只有实际输出一条映射才推进节点下标。
        i++;
    }
    // 用实际输出数封尾，这里依赖启动时至少登记一个 IPv4 端点。
    list[i-1].next = NULL;
    // Send reply
    // 让响应编码器从连续数组的第一个节点开始遍历。
    reply->list = list;
    // 将筛选后的映射链表编码并排队发送。
    rpc_queue_reply(rop);
    // 节点由 XDR 管理，无需保留请求缓冲区。
    return 0;
}

/*
 * v3 GETADDR.
 * This is the lookup function for portmapper version 3.
 */
// V3 GETADDR 根据网络标识查找端点，返回登记的地址字符串。
static int pmap3_getaddr_proc(portmap_service_t *self, rpc_op_t *rop)
{
    // 取出目标程序、版本及 netid，地址和所有者字段不参与匹配。
    PMAP3GETADDRargs *args = (PMAP3GETADDRargs *)rop->request;
    // V3 查询的响应区只需承载一个地址字符串。
    PMAP3GETADDRres *reply = (PMAP3GETADDRres *)rop->reply;
    // 按登记表比较器需要的四个字段构造查找键。
    portmap_id_t ref = (portmap_id_t){
        // 用目标程序号和版本号限定要发现的 RPC 服务。
        .prog = args->prog,
        .vers = args->vers,
        // 只有 udp 和 udp6 选择数据报传输。
        .udp = args->netid == "udp" || args->netid == "udp6",
        // 只有 tcp6 和 udp6 选择 IPv6，未知标识的两个标志都为假。
        .ipv6 = args->netid == "tcp6" || args->netid == "udp6",
    };
    // 定位排序上第一个可能匹配的端点，缺项时可能落到后一个服务。
    auto it = self->reg_ports.lower_bound(ref);
    // 候选项必须存在，且程序、版本、传输协议和地址族全部一致。
    if (it != self->reg_ports.end() &&
        it->prog == ref.prog && it->vers == ref.vers &&
        it->udp == ref.udp && it->ipv6 == ref.ipv6)
    {
        // 原样复制启动时登记的地址，由本次 XDR 上下文持有副本。
        reply->addr = xdr_copy_string(rop->xdrs, it->addr);
    }
    else
    {
        // 未找到端点时以零长度地址应答，避免返回相邻登记项。
        reply->addr = {};
    }
    // 匹配地址和空地址都通过 V3 的字符串编码器返回。
    rpc_queue_reply(rop);
    // 地址已独立存放，无需继续引用请求中的 netid。
    return 0;
}

/*
 * v3 DUMP.
 * This RPC returns a list of all endpoints that are registered with
 * portmapper.
 */
// V3 枚举使用 udp 表示 IPv4 数据报端点。
static std::string netid_udp = "udp";
// IPv6 数据报端点使用带地址族后缀的 udp6。
static std::string netid_udp6 = "udp6";
// 代理启动时默认登记的 IPv4 流式端点使用 tcp。
static std::string netid_tcp = "tcp";
// IPv6 流式端点使用 tcp6，与 GETADDR 的识别规则对应。
static std::string netid_tcp6 = "tcp6";
// V3 DUMP 为每个登记端点输出网络标识、地址和所有者。
static int pmap3_dump_proc(portmap_service_t *self, rpc_op_t *rop)
{
    // 获取承载 V3 映射链表头的响应区。
    PMAP3DUMPres *reply = (PMAP3DUMPres *)rop->reply;
    // V3 能表示两种地址族，按登记项数为每项分配一个连续节点。
    pmap3_mapping_list *list = (pmap3_mapping_list*)malloc_or_die(sizeof(pmap3_mapping_list) * self->reg_ports.size());
    // 将节点数组交给本次 XDR 上下文统一释放。
    xdr_add_malloc(rop->xdrs, list);
    // i 指向当前要填充的节点，遍历完成后等于输出项数。
    int i = 0;
    // 按集合顺序逐项转换，IPv4 和 IPv6 记录都保留。
    for (auto it = self->reg_ports.begin(); it != self->reg_ports.end(); it++)
    {
        // 在同一节点内组合服务标识、地址信息及后继指针。
        list[i] = (pmap3_mapping_list){
            .map = (pmap3_mapping){
                // 程序号和版本号标识这条网络映射对应的 RPC 服务。
                .prog  = it->prog,
                .vers  = it->vers,
                // 先按地址族、再按传输协议选择 netid，并复制到回复所属的 XDR 内存。
                .netid = xdr_copy_string(rop->xdrs, it->ipv6
                    ? (it->udp ? netid_udp6 : netid_tcp6)
                    : (it->udp ? netid_udp : netid_tcp)),
                // 直接使用登记的地址文本，不在枚举时重新拼接端口。
                .addr  = xdr_copy_string(rop->xdrs, it->addr), // 0.0.0.0.port
                // 将服务登记时提供的所有者名称一并交给查询方。
                .owner = xdr_copy_string(rop->xdrs, it->owner),
            },
            // 暂时指向数组的下一项，最后一项会在循环后断开。
            .next = list+i+1,
        };
        // 每个登记项对应一个输出节点，推进到下一个空位。
        i++;
    }
    // 将最后一项的后继置空，依赖代理在服务请求前已填充登记表。
    list[i-1].next = NULL;
    // 将首节点交给 V3 DUMP 的链表编码器。
    reply->list = list;
    // 完整映射表已经就绪，编码后排队发送。
    rpc_queue_reply(rop);
    // 回复节点及字符串由 XDR 持有，无需保留输入引用。
    return 0;
}

// 为代理建立两版端口映射过程表，实际监听端点由 run_server 另行登记。
portmap_service_t::portmap_service_t()
{
    // 每项绑定程序、版本、过程、处理函数、编解码器和作为回调上下文的服务对象。
    struct rpc_service_proc_t pt[] = {
        // V2 探活没有请求参数和过程响应体。
        {PMAP_PROGRAM, PMAP_V2, PMAP2_NULL, (rpc_handler_t)pmap2_null_proc, NULL, 0, NULL, 0, this},
        // V2 GETPORT 解码映射查询，响应区按单个无符号整数分配。
        {PMAP_PROGRAM, PMAP_V2, PMAP2_GETPORT, (rpc_handler_t)pmap2_getport_proc, (xdrproc_t)xdr_PMAP2GETPORTargs, sizeof(PMAP2GETPORTargs), (xdrproc_t)xdr_u_int, sizeof(u_int), this},
        // V2 DUMP 无需参数，使用 IPv4 映射列表编码器。
        {PMAP_PROGRAM, PMAP_V2, PMAP2_DUMP, (rpc_handler_t)pmap2_dump_proc, NULL, 0, (xdrproc_t)xdr_PMAP2DUMPres, sizeof(PMAP2DUMPres), this},
        // V3 零号过程复用 V2 的空应答处理函数。
        {PMAP_PROGRAM, PMAP_V3, PMAP3_NULL, (rpc_handler_t)pmap2_null_proc, NULL, 0, NULL, 0, this},
        // V3 GETADDR 解码带 netid 的查询，以 XDR 字符串返回地址。
        {PMAP_PROGRAM, PMAP_V3, PMAP3_GETADDR, (rpc_handler_t)pmap3_getaddr_proc, (xdrproc_t)xdr_PMAP3GETADDRargs, sizeof(PMAP3GETADDRargs), (xdrproc_t)xdr_string, sizeof(xdr_string_t), this},
        // V3 DUMP 使用能携带网络标识、地址和所有者的列表格式。
        {PMAP_PROGRAM, PMAP_V3, PMAP3_DUMP, (rpc_handler_t)pmap3_dump_proc, NULL, 0, (xdrproc_t)xdr_PMAP3DUMPres, sizeof(PMAP3DUMPres), this},
    };
    // 逐项复制两版过程描述，供代理后续创建的各个连接复用。
    for (int i = 0; i < sizeof(pt)/sizeof(pt[0]); i++)
    {
        // 将描述保存到服务成员中，使局部数组退出作用域后仍可注册过程。
        proc_table.push_back(pt[i]);
    }
}

// 为块后端的完整名称计算二进制摘要，调用方再编码成以 S 开头的文件句柄。
std::string sha256(const std::string & str)
{
    // 用可携带零字节的字符串保存原始摘要。
    std::string hash;
    // 为 SHA-256 的 256 位输出预留完整的 32 字节写入空间。
    hash.resize(32);
    // 每次名称转换使用独立的摘要计算状态。
    SHA256_CTX ctx;
    // 在输入本次名称前初始化摘要上下文。
    sha256_init(&ctx);
    // 按字符串实际字节数输入完整名称，不额外计入结尾的空字符。
    sha256_update(&ctx, (uint8_t*)str.data(), str.size());
    // 结束摘要计算并直接写入已分配的字符串存储区。
    sha256_final(&ctx, (uint8_t*)hash.data());
    // 返回原始摘要，供句柄生成和反向索引维护使用相同的编码输入。
    return hash;
}
