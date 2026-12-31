// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// Portmap service for NFS proxy

#pragma once

#include <string>
#include <set>
#include <vector>

#include "proto/rpc_impl.h"

// 一条 RPC 端点登记同时包含四项查找键和查询命中后返回的服务信息。
struct portmap_id_t
{
    // prog 标识 RPC 程序，vers 区分同一程序提供的协议版本。
    unsigned prog, vers;
    // 真表示 UDP，假表示 TCP，代理启动时的登记项默认使用 TCP。
    bool udp;
    // 真表示 IPv6，假表示 IPv4，V2 枚举只保留后者。
    bool ipv6;
    // V2 查询和枚举返回的数值端口，GETPORT 另以零表示未找到。
    unsigned port;
    // V3 枚举向客户端公布的服务所有者名称，不参与查找。
    std::string owner;
    // V3 GETADDR 和 DUMP 原样返回的端点地址文本，由启动代码组装。
    std::string addr;
};

// 代理持有一个端口映射服务，所有连接通过各自的过程表访问同一批登记项。
class portmap_service_t
{
public:
    // run_server 填入端点，查询按四项键定位，枚举按同一顺序遍历。
    std::set<portmap_id_t> reg_ports;
    // 保存两版端口映射的处理函数与 XDR 描述，创建连接时合入其 RPC 分发表。
    std::vector<rpc_service_proc_t> proc_table;
    // 构造时准备六个发现过程，监听端口确定后再填充登记集合。
    portmap_service_t();
};

// 集合只按程序、版本、传输协议和地址族区分端点，端口或所有者不同也不会形成新键。
inline bool operator < (const portmap_id_t &a, const portmap_id_t &b)
{
    // 先按程序号排序，同一程序内再按版本号排序。
    return a.prog < b.prog || a.prog == b.prog && a.vers < b.vers ||
        // 程序和版本相同时，TCP 的假值排在 UDP 的真值之前。
        a.prog == b.prog && a.vers == b.vers && a.udp < b.udp ||
        // 前三项相同时 IPv4 在前，使从 IPv4 键开始的查找优先取得该地址族。
        a.prog == b.prog && a.vers == b.vers && a.udp == b.udp && a.ipv6 < b.ipv6;
}

// 返回输入全部字节的 32 字节原始摘要，块后端负责后续 Base64 编码和句柄前缀。
std::string sha256(const std::string & str);
