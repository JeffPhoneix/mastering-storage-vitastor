// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#include <stdio.h>
#include <stdlib.h>
#include "msgr_rdma.h"
#include "messenger.h"
#include "crc32c.h"

// 未指定路径 MTU 时，把端口当前的 MTU 枚举换算成配置使用的字节数。
static uint32_t ibv_mtu_to_bytes(ibv_mtu mtu)
{
    // 设备报告的五档 MTU 分别对应下列单包字节上限。
    switch (mtu)
    {
        case IBV_MTU_256:  return 256;
        case IBV_MTU_512:  return 512;
        case IBV_MTU_1024: return 1024;
        case IBV_MTU_2048: return 2048;
        case IBV_MTU_4096: return 4096;
    }
    // 遇到未列出的枚举值时沿用 4096 字节的回退值。
    return 4096;
}

// Per-connection flow label for IPv6 RoCE, symmetric in the QPN pair so that both
// directions of a connection hash onto the same ECMP link.  RFC 6437 reserves 0,
// 0x7ff and 0x800-0xfff; the value goes into the IPv6 header in network order
// 从两端队列对编号派生交换方向后仍相同的 20 位流标签。
static uint32_t derive_flow_label(uint32_t lqpn, uint32_t rqpn)
{
    // 先按本端在前、对端在后的顺序连续计算两个编号的校验值。
    uint32_t c1 = crc32c(crc32c(0, &lqpn, sizeof(lqpn)), &rqpn, sizeof(rqpn));
    // 再交换编号顺序计算一次，让连接另一端得到相同的一对结果。
    uint32_t c2 = crc32c(crc32c(0, &rqpn, sizeof(rqpn)), &lqpn, sizeof(lqpn));
    // 异或消除两次计算的顺序差异，只保留流标签可容纳的低 20 位。
    uint32_t label = (c1 ^ c2) & 0xfffff;
    // 将落在 0 到 0xfff 的结果整体上移一个 0x1000 区间。
    return label <= 0xfff ? label + 0x1000 : label;
}

// 将上下文保存的路径字节上限转换为修改 QP 所需的 MTU 枚举。
static ibv_mtu bytes_to_ibv_mtu(uint32_t mtu)
{
    // 只接受恰好匹配设备档位的字节数，不在相邻档位间取整。
    switch (mtu)
    {
        case 256:  return IBV_MTU_256;
        case 512:  return IBV_MTU_512;
        case 1024: return IBV_MTU_1024;
        case 2048: return IBV_MTU_2048;
        case 4096: return IBV_MTU_4096;
    }
    // 非标准字节数也会选用 4096 档，调用方不会在这里收到配置错误。
    return IBV_MTU_4096;
}

// 将普通 RDMA 端点编码为 SHOW_CONFIG 双方都能解析的地址串。
std::string msgr_rdma_address_t::to_string()
{
    // 为三个数值字段、完整的 128 位 GID、分隔符和结束符留出空间。
    char msg[sizeof "0000:00000000:00000000:00000000000000000000000000000000"];
    // 依次写出 LID、QPN、PSN，再按网络字节顺序拼接 GID 的两个半部。
    sprintf(
        msg, "%04x:%06x:%06x:%016jx%016jx", lid, qpn, psn,
        htobe64(((uint64_t*)&gid)[0]), htobe64(((uint64_t*)&gid)[1])
    );
    // 将栈上的地址文本复制给构造握手 JSON 的调用者。
    return std::string(msg);
}

// 从对端配置文本还原建立 QP 所需的地址和起始包序号。
bool msgr_rdma_address_t::from_string(const char *str, msgr_rdma_address_t *dest)
{
    // 将目标 GID 分成两个 64 位写入位置，对应地址串最后的两段数字。
    uint64_t* gid = (uint64_t*)&dest->gid;
    // 前三个字段由冒号分隔，连续的 GID 数字按每段最多 16 位十六进制读取。
    int scanned = sscanf(
        str, "%hx:%x:%x:%16jx%16jx", &dest->lid, &dest->qpn, &dest->psn, gid, gid+1
    );
    // 在判断扫描结果前就转换两个半部，解析不完整时调用者不能使用目标地址。
    gid[0] = be64toh(gid[0]);
    gid[1] = be64toh(gid[1]);
    // 只检查五个数值是否都已赋值，未要求输入串恰好在最后一个数字结束。
    return scanned == 5;
}

// 按已取得的资源逐项清理，初始化中途失败也走同一析构路径。
msgr_rdma_context_t::~msgr_rdma_context_t()
{
    // 先销毁依附于完成通道的共享队列。
    if (cq)
        ibv_destroy_cq(cq);
    // 队列不再产生通知后释放完成通道。
    if (channel)
        ibv_destroy_comp_channel(channel);
    // 归还由本上下文分配、供连接和注册内存共用的保护域。
    if (pd)
        ibv_dealloc_pd(pd);
    // 只关闭普通路径自行打开的设备，CM 借出的句柄仍归外部管理。
    if (context && !is_cm)
        ibv_close_device(context);
}

// 连接成员析构时释放整块收发内存，并撤销已建立的设备注册。
msgr_rdma_buf_t::~msgr_rdma_buf_t()
{
    // 注册失败路径可能已经释放并清空内存指针。
    if (buf)
    {
        // 各槽只是整块内存中的偏移，只释放一次基址。
        free(buf);
        buf = NULL;
    }
    // 只有成功取得注册句柄的缓冲区才需要注销。
    if (mr)
    {
        // 撤销该区域在保护域中的注册及其本地访问键。
        ibv_dereg_mr(mr);
        mr = NULL;
    }
}

// 结束连接时归还完成队列预算，并按 QP 的创建方式释放端点。
msgr_rdma_connection_t::~msgr_rdma_connection_t()
{
    // 归还建连时预留的最大收发深度，无须按当前在途数量重新计算。
    ctx->reserve_cqe(-max_send-max_recv);
#ifdef WITH_RDMACM
    // 即使编入 CM 支持，普通握手创建的 QP 仍直接由 verbs 销毁。
    if (qp && !cmid)
        ibv_destroy_qp(qp);
    // 持有 CM 标识时由连接管理器负责解除 QP 与标识的关联。
    if (cmid)
    {
        // 对应建立 CM 连接时增加的已连接引用计数。
        ctx->cm_refs--;
        // 标识仍挂有队列对时先销毁队列对，再释放标识。
        if (cmid->qp)
            rdma_destroy_qp(cmid);
        // 归还这条连接独有的 CM 标识。
        rdma_destroy_id(cmid);
    }
#else
    // 未编入 CM 时，只需释放已经创建成功的普通 QP。
    if (qp)
        ibv_destroy_qp(qp);
#endif
    // 清空发送环容量，实际内存和注册句柄由成员析构回收。
    send_out_size = 0;
}

#ifdef IBV_ADVISE_MR_ADVICE_PREFETCH_NO_FAULT
// 识别以 IPv4 映射形式存入 GID 的地址，供后续选择网段匹配方式。
static bool is_ipv4_gid(ibv_gid_entry *gidx)
{
    // 检查前 96 位的映射前缀，最后四个字节留给 IPv4 地址。
    return (((uint64_t*)gidx->gid.raw)[0] == 0 &&
        ((uint32_t*)gidx->gid.raw)[2] == 0xffff0000);
}

// 返回该 RoCE 地址首个命中的 OSD 网段下标，无匹配时返回负值。
static int match_gid(ibv_gid_entry *gidx, const addr_mask_t *networks, int nnet)
{
    // 自动匹配只考虑 RoCEv1 或 RoCEv2，两个半部均为零的空地址也要跳过。
    if (gidx->gid_type != IBV_GID_TYPE_ROCE_V1 &&
        gidx->gid_type != IBV_GID_TYPE_ROCE_V2 ||
        ((uint64_t*)gidx->gid.raw)[0] == 0 &&
        ((uint64_t*)gidx->gid.raw)[1] == 0)
    {
        return -1;
    }
    // IPv4 映射地址只取 GID 末尾四字节参与 IPv4 前缀比较。
    if (is_ipv4_gid(gidx))
    {
        // 按配置顺序检查网段，首个同地址族且前缀相符的条目胜出。
        for (int i = 0; i < nnet; i++)
        {
            // 按掩码位数比较映射地址中的 IPv4 部分。
            if (networks[i].family == AF_INET && cidr_match(*(in_addr*)(gidx->gid.raw+12), networks[i].ipv4, networks[i].bits))
                return i;
        }
    }
    // 其余候选按完整的 128 位 IPv6 地址处理。
    else
    {
        // 遍历配置的网段，忽略不能用于 IPv6 地址的条目。
        for (int i = 0; i < nnet; i++)
        {
            // 用网段指定的前缀长度比较整个 GID。
            if (networks[i].family == AF_INET6 && cidr6_match(*(in6_addr*)gidx->gid.raw, networks[i].ipv6, networks[i].bits))
                return i;
        }
    }
    // 没有命中网段时，端口扫描还可继续尝试其他 GID。
    return -1;
}

static void log_rdma_dev_port_gid(ibv_device *dev, int ib_port, int gid_index, int mtu, ibv_gid_entry & gidx)
{
    bool is4 = ((uint64_t*)gidx.gid.raw)[0] == 0 && ((uint32_t*)gidx.gid.raw)[2] == 0xffff0000;
    char buf[256];
    inet_ntop(is4 ? AF_INET : AF_INET6, is4 ? gidx.gid.raw+12 : gidx.gid.raw, buf, sizeof(buf));
    fprintf(
        stderr, "Selected RDMA device %s port %d GID %d - ROCEv%d IPv%d %s, MTU %d\n",
        ibv_get_device_name(dev), ib_port, gid_index,
        gidx.gid_type == IBV_GID_TYPE_ROCE_V2 ? 2 : 1, is4 ? 4 : 6, buf, mtu
    );
}

// 为一个端口选择匹配网段的 GID，同时返回表项内容和对应网段下标。
static int match_port_gid(const std::vector<addr_mask_t> & osd_network_masks, ibv_context *context,
    int port_num, int gid_count, int log_level, ibv_gid_entry *best_gidx, int *net_num)
{
    // Try to find a port with matching address
    // 负下标表示尚未取得可供建连的候选地址。
    int best_gid_idx = -1, res = 0;
    // 逐项扫描端口的 GID 表，保留当前最佳候选供后续条目比较。
    for (int k = 0; k < gid_count; k++)
    {
        ibv_gid_entry gidx;
        // 扩展查询同时取得地址和 RoCE 版本，以便选择同一端口上的候选。
        if ((res = ibv_query_gid_ex(context, port_num, k, &gidx, 0)) != 0)
        {
            // 除 ENODATA 外的查询错误只淘汰当前下标，后续条目仍有机会入选。
            if (res != ENODATA)
            {
                fprintf(stderr, "Couldn't read RDMA device %s GID index %d: %s\n", ibv_get_device_name(context->device), k, strerror(res));
                continue;
            }
            else
                // 本实现遇到 ENODATA 就结束整个端口的扫描。
                break;
        }
        // 返回非负网段下标才允许该 GID 参加版本优先级比较。
        if ((res = match_gid(&gidx, osd_network_masks.data(), osd_network_masks.size())) >= 0)
        {
            // Prefer RoCEv2
            // 首个命中直接入选，此后只有 v2 可以替换已有的非 v2 候选。
            if (best_gid_idx < 0 || best_gidx->gid_type != IBV_GID_TYPE_ROCE_V2 && gidx.gid_type == IBV_GID_TYPE_ROCE_V2)
            {
                // 同步保存表下标、地址内容和命中网段，避免三者来自不同候选。
                best_gid_idx = k;
                *best_gidx = gidx;
                *net_num = res;
            }
        }
    }
    // 只有返回非负下标时，调用者才读取两个输出参数。
    return best_gid_idx;
}
#endif

// 枚举普通 RDMA 路径可用的端口，为每个入选端口建立独立上下文。
std::vector<msgr_rdma_context_t*> msgr_rdma_context_t::create_all(const std::vector<addr_mask_t> & osd_network_masks,
    const char *sel_dev_name, int sel_port_num, int sel_gid_index, uint32_t sel_mtu, int log_level)
{
    int res;
    // 只收集完成全部初始化的上下文，交给消息层注册事件处理器。
    std::vector<msgr_rdma_context_t*> ret;
    // 保留设备库返回的原始列表，后面即使缩小扫描范围也能正确释放。
    ibv_device **raw_dev_list = NULL;
    // 当前扫描视图可以指向全部设备，也可以只指向单设备列表。
    ibv_device **dev_list = NULL;
    // 第二个空指针作为单设备列表的结束标志。
    ibv_device *single_list[2] = {};
    // 记录通过活动状态和索引检查的端口数，决定是否允许单端口重扫。
    int up_ports = 0;
    // 只有候选端口恰好一个时，保存的端口号才用于重扫。
    int single_port_num = 0;

    // 首轮默认遍历设备库列出的全部设备。
    raw_dev_list = dev_list = ibv_get_device_list(NULL);
    // 枚举失败和列表为空都无法建立上下文，最终向消息层返回空列表。
    if (!dev_list || !*dev_list)
    {
        if (!dev_list && (errno == -ENOSYS || errno == ENOSYS))
        {
            if (log_level > 0)
                fprintf(stderr, "No RDMA devices found (RDMA device list returned ENOSYS)\n");
        }
        else if (!dev_list)
            fprintf(stderr, "Failed to get RDMA device list: %s\n", strerror(errno));
        else if (log_level > 0)
            fprintf(stderr, "No RDMA devices found\n");
        // 即使列表没有设备，也要释放设备库可能返回的列表对象。
        goto cleanup;
    }

    // 指定设备名后只允许使用该设备，找不到时不改选其他设备。
    if (sel_dev_name)
    {
        int i;
        // 逐个比较设备库给出的名称，遇到首个完全匹配的名称即停止。
        for (i = 0; dev_list[i]; ++i)
            if (!strcmp(ibv_get_device_name(dev_list[i]), sel_dev_name))
                break;
        // 到达列表末尾仍未命中，直接结束本次 RDMA 初始化。
        if (!dev_list[i])
        {
            fprintf(stderr, "RDMA device %s not found\n", sel_dev_name);
            goto cleanup;
        }
        // 将后续枚举限制在匹配设备上，同时保留原列表的释放地址。
        single_list[0] = dev_list[i];
        dev_list = single_list;
    }

retry:
    // 每台设备用临时句柄探测端口，成功建立的上下文另持独立句柄。
    for (int i = 0; dev_list[i]; ++i)
    {
        auto dev = dev_list[i];
        // 打开当前设备以查询物理端口数量和各端口的地址表。
        ibv_context *context = ibv_open_device(dev);
        // 打开失败时没有临时句柄需要关闭，可以直接尝试下一台设备。
        if (!context)
        {
            fprintf(stderr, "Couldn't get RDMA context for %s\n", ibv_get_device_name(dev));
            continue;
        }
        ibv_device_attr attr;
        // 查不到设备能力就无法确定合法的物理端口范围。
        if ((res = ibv_query_device(context, &attr)) != 0)
        {
            fprintf(stderr, "Couldn't query RDMA device %s for its features: %s\n", ibv_get_device_name(dev), strerror(res));
            // 关闭当前探测句柄后继续枚举其他设备。
            goto cleanup_dev;
        }
        // 非零端口号表示明确指定，超出该设备端口数时跳过整台设备。
        if (sel_port_num && sel_port_num > attr.phys_port_cnt)
        {
            fprintf(stderr, "RDMA device %s port %d does not exist\n", ibv_get_device_name(dev), sel_port_num);
            goto cleanup_dev;
        }
        // 指定端口时只检查一次，否则从物理端口 1 遍历到最后一个。
        for (int port_num = (sel_port_num ? sel_port_num : 1); port_num <= (sel_port_num ? sel_port_num : attr.phys_port_cnt); port_num++)
        {
            ibv_port_attr portinfo;
            // 读取链路状态、活动 MTU 和 GID 表长度，查询失败只跳过当前端口。
            if ((res = ibv_query_port(context, port_num, &portinfo)) != 0)
            {
                fprintf(stderr, "Couldn't get RDMA device %s port %d info: %s\n", ibv_get_device_name(dev), port_num, strerror(res));
                continue;
            }
            // 未进入活动状态的端口不参与地址选择和单端口重扫计数。
            if (portinfo.state != IBV_PORT_ACTIVE)
            {
                continue;
            }
            // 显式索引必须落在表内，负值留给后面的自动选择路径。
            if (sel_gid_index >= (int)portinfo.gid_tbl_len)
            {
                fprintf(stderr, "RDMA device %s port %d GID %d does not exist\n", ibv_get_device_name(dev), port_num, sel_gid_index);
                continue;
            }
            // 在匹配网段之前计数，因此地址未命中的活动端口也会计入。
            up_ports++;
            // 保存当前的设备和端口组合，供唯一候选重扫时复用。
            single_port_num = port_num;
            single_list[0] = dev;
            // 配置非零时直接使用指定字节数，否则采用端口的活动 MTU。
            uint32_t port_mtu = sel_mtu ? sel_mtu : ibv_mtu_to_bytes(portinfo.active_mtu);
#ifdef IBV_ADVISE_MR_ADVICE_PREFETCH_NO_FAULT
            // 支持扩展 GID 查询且未指定索引时，按 OSD 网段自动选址。
            if (sel_gid_index < 0)
            {
                ibv_gid_entry best_gidx;
                int net_num = 0;
                // 同时取得优选 GID 的表下标和它命中的配置网段。
                int best_gid_idx = match_port_gid(osd_network_masks, context, port_num, portinfo.gid_tbl_len, log_level, &best_gidx, &net_num);
                // 当前端口没有匹配地址时不建立上下文，也不直接改用索引零。
                if (best_gid_idx >= 0)
                {
                    if (log_level > 0)
                        log_rdma_dev_port_gid(dev, port_num, best_gid_idx, port_mtu, best_gidx);
                    // 用选中的地址表项为该端口分配长期使用的设备资源。
                    auto ctx = msgr_rdma_context_t::create(dev, portinfo, port_num, best_gid_idx, port_mtu, log_level);
                    // 初始化失败的端口不加入消息层可选的上下文列表。
                    if (ctx)
                    {
                        // 保存匹配网段，使后续建连能根据 TCP 对端地址选择该端口。
                        ctx->net_mask = osd_network_masks[net_num];
                        // 将已附带路由范围的上下文交给调用者管理。
                        ret.push_back(ctx);
                    }
                }
            }
            else
#endif
            {
                // 显式索引直接使用，未编入扩展选址时负索引回退到表项零。
                int best_gid_idx = sel_gid_index >= 0 ? sel_gid_index : 0;
#ifdef IBV_ADVISE_MR_ADVICE_PREFETCH_NO_FAULT
                if (log_level > 0)
                {
                    ibv_gid_entry gidx;
                    ibv_query_gid_ex(context, port_num, best_gid_idx, &gidx, 0);
                    log_rdma_dev_port_gid(dev, port_num, best_gid_idx, port_mtu, gidx);
                }
#endif
                // 直接选择的 GID 不附加自动匹配网段，由建连时的上下文选择逻辑兜底。
                auto ctx = msgr_rdma_context_t::create(dev, portinfo, port_num, best_gid_idx, port_mtu, log_level);
                // 只保留成功打开设备并建好完成队列的端口。
                if (ctx)
                    ret.push_back(ctx);
            }
        }
cleanup_dev:
        // 释放枚举用的临时设备句柄，不影响已创建上下文持有的句柄。
        ibv_close_device(context);
    }

    // 首轮没有结果且只有一个合格端口时，允许从全设备列表缩小到该端口再试。
    if (!ret.size() && up_ports == 1 && dev_list != single_list)
    {
        // Auto-select the only available device/port if there is only one
        // 单设备视图也充当已重试标记，避免失败后反复进入此分支。
        dev_list = single_list;
        // 固定唯一端口重新扫描，原来的 GID 索引和网段条件仍然生效。
        sel_port_num = single_port_num;
        goto retry;
    }

cleanup:
    // 只将设备库分配的原列表交还给它，单设备视图位于栈上。
    if (raw_dev_list)
        ibv_free_device_list(raw_dev_list);
    // 空结果由普通消息层按仅使用 TCP 的路径继续初始化。
    return ret;
}

// 为普通 RDMA 端口建立可由多条连接共用的设备和完成通知资源。
msgr_rdma_context_t *msgr_rdma_context_t::create(ibv_device *dev, ibv_port_attr & portinfo, int ib_port, int gid_index, uint32_t mtu, int log_level)
{
    // 先建立可析构的空对象，后续每取得一项资源就登记到对象中。
    msgr_rdma_context_t *ctx = new msgr_rdma_context_t();
    // 重新打开设备，使此上下文在枚举阶段结束后仍能独立使用。
    ibv_context *context = ibv_open_device(dev);
    // 设备无法打开时放弃该端口，调用者仍可保留其他成功的上下文。
    if (!context)
    {
        fprintf(stderr, "Couldn't get RDMA context for %s\n", ibv_get_device_name(dev));
        goto cleanup;
    }

    // 保存路径 MTU 的字节值，直到设置 QP 路径时才转换为枚举。
    ctx->mtu = mtu;
    // 从这里开始，后续失败由上下文析构函数关闭设备句柄。
    ctx->context = context;
    // 固定本上下文使用的端口及其探测时取得的属性。
    ctx->ib_port = ib_port;
    ctx->portinfo = portinfo;
    // 提取普通握手需要向对端公布的本地子网地址。
    ctx->my_lid = ctx->portinfo.lid;
    // 非以太网链路缺少本地 LID 时不能按此路径建立连接。
    if (ctx->portinfo.link_layer != IBV_LINK_LAYER_ETHERNET && !ctx->my_lid)
    {
        fprintf(stderr, "RDMA device %s must have local LID because it's not Ethernet, but LID is zero\n", ibv_get_device_name(dev));
        goto cleanup;
    }
    // 保留源地址表下标，配置全局路由头时仍需引用它。
    ctx->gid_index = gid_index;
    // 读取握手要发送的实际 GID，读取失败则撤销本端口的初始化。
    if (ibv_query_gid(ctx->context, ib_port, gid_index, &ctx->my_gid))
    {
        fprintf(stderr, "Couldn't read RDMA device %s GID index %d\n", ibv_get_device_name(dev), gid_index);
        goto cleanup;
    }

    // 为此上下文下的队列对和注册缓冲区分配共同的保护域。
    ctx->pd = ibv_alloc_pd(ctx->context);
    // 没有保护域就无法继续创建 QP 或注册收发内存。
    if (!ctx->pd)
    {
        fprintf(stderr, "Couldn't allocate RDMA protection domain\n");
        goto cleanup;
    }

    // 缓存扩展设备能力，供每次创建连接时裁剪散布段上限。
    if (ibv_query_device_ex(ctx->context, NULL, &ctx->attrx))
    {
        fprintf(stderr, "Couldn't query RDMA device for its features\n");
        goto cleanup;
    }

    // 创建可由消息层事件循环监听的完成通知通道。
    ctx->channel = ibv_create_comp_channel(ctx->context);
    // 通知通道不可用时不发布只有设备句柄的半成品上下文。
    if (!ctx->channel)
    {
        fprintf(stderr, "Couldn't create RDMA completion channel\n");
        goto cleanup;
    }

    // 先按 4096 个完成项分配队列，连接增多时再按预留需求扩容。
    ctx->max_cqe = 4096;
    // 将共享 CQ 绑定到刚创建的通道，收发完成都从这里唤醒事件循环。
    ctx->cq = ibv_create_cq(ctx->context, ctx->max_cqe, NULL, ctx->channel, 0);
    // CQ 创建失败时连同已取得的通知通道和保护域一起回收。
    if (!ctx->cq)
    {
        fprintf(stderr, "Couldn't create RDMA completion queue\n");
        goto cleanup;
    }

    // 资源齐备后才允许消息层注册通道并创建连接。
    return ctx;

cleanup:
    // 统一析构已初始化的成员，向端口枚举者返回失败。
    delete ctx;
    return NULL;
}

// 按连接可能同时产生的最大完成项数申请或归还共享 CQ 容量。
bool msgr_rdma_context_t::reserve_cqe(int n)
{
    // 先计算变更后的总预留量，扩容失败时原账仍然有效。
    int new_used_max_cqe = this->used_max_cqe + n;
    // 只有总需求超过现有容量才调整硬件队列，归还额度不触发缩容。
    if (new_used_max_cqe > this->max_cqe)
    {
        // Resize CQ
        // Mellanox ConnectX-4 supports up to 4194303 CQEs, so it's fine to put everything into a single CQ
        // 从当前容量开始估算足以容纳全部连接的目标大小。
        int new_max_cqe = this->max_cqe;
        // 一次申请可能跨越多个容量档位，持续翻倍直到覆盖新需求。
        while (new_used_max_cqe > new_max_cqe)
        {
            new_max_cqe *= 2;
        }
        // 向设备提交最终容量，失败时拒绝本次预留并保留原有容量记录。
        if (ibv_resize_cq(this->cq, new_max_cqe) != 0)
        {
            fprintf(stderr, "Couldn't resize RDMA completion queue to %d entries\n", new_max_cqe);
            return false;
        }
        // 设备接受扩容后再公布新的可用完成项上限。
        this->max_cqe = new_max_cqe;
    }
    // 容量已经足够，提交本次连接申请或释放后的总预留数。
    this->used_max_cqe = new_used_max_cqe;
    return true;
}

// 普通握手先创建可靠连接型 QP 并进入 INIT，等待交换对端地址。
msgr_rdma_connection_t *msgr_rdma_connection_t::create(msgr_rdma_context_t *ctx, uint32_t max_send,
    uint32_t max_recv, uint32_t max_sge, uint32_t max_msg)
{
    // 收发共用一个 CQ，必须先为两个方向的最大在途请求数预留空间。
    if (!ctx->reserve_cqe(max_send+max_recv))
        // 预留失败时尚未创建连接对象，也没有额度需要归还。
        return NULL;

    // 从此处开始由连接对象接管已预留的完成项额度。
    msgr_rdma_connection_t *conn = new msgr_rdma_connection_t;

    // 单个工作请求的散布段数不能超过设备公布的能力。
    max_sge = max_sge > ctx->attrx.orig_attr.max_sge ? ctx->attrx.orig_attr.max_sge : max_sge;

    // 记录共享资源的归属，后续投递和销毁都要回到此上下文。
    conn->ctx = ctx;
    // 保存两个方向的队列深度，既约束投递也用于析构时归还额度。
    conn->max_send = max_send;
    conn->max_recv = max_recv;
    // 保存裁剪后的散布段上限和本次握手采用的消息字节上限。
    conn->max_sge = max_sge;
    conn->max_msg = max_msg;

    // 组装创建 QP 的队列归属、工作请求容量和传输类型。
    ibv_qp_init_attr init_attr = {
        // 发送和接收完成进入同一 CQ，之后按完成操作码分流。
        .send_cq = ctx->cq,
        .recv_cq = ctx->cq,
        // 分别申请收发队列深度，并为两个方向请求相同的散布段能力。
        .cap     = {
            .max_send_wr  = max_send,
            .max_recv_wr  = max_recv,
            .max_send_sge = max_sge,
            .max_recv_sge = max_sge,
        },
        // 选用可靠连接传输，每个 QP 对应一个已经交换地址的对端。
        .qp_type = IBV_QPT_RC,
    };
    // 在收发内存将使用的保护域中创建本连接的队列对。
    conn->qp = ibv_create_qp(ctx->pd, &init_attr);
    // 硬件拒绝创建时还没有可供对端使用的 QP 编号。
    if (!conn->qp)
    {
        fprintf(stderr, "Couldn't create RDMA queue pair\n");
        // 析构空 QP 的连接对象，退回已经占用的 CQ 预算。
        delete conn;
        return NULL;
    }

    // 将端口的本地地址复制到本次握手要公布的端点中。
    conn->addr.lid = ctx->my_lid;
    conn->addr.gid = ctx->my_gid;
    // 使用设备实际分配的 QP 编号，供远端设置目的队列。
    conn->addr.qpn = conn->qp->qp_num;
    // 随机选择低 24 位作为本端开始发送时使用的包序号。
    conn->addr.psn = lrand48() & 0xffffff;

    // INIT 阶段只配置本地端口、分区和访问权限，还不依赖远端地址。
    ibv_qp_attr attr = {
        .qp_state        = IBV_QPS_INIT,
        // 当前通过 SEND 和预投接收传输数据，不在这里开放远端内存访问。
        .qp_access_flags = 0,
        // 使用分区键表的第零项，并绑定到上下文选择的物理端口。
        .pkey_index      = 0,
        .port_num        = ctx->ib_port,
    };

    int r = 0;
    // 只提交 INIT 所需字段，成功后才能继续配置对端路径。
    if ((r = ibv_modify_qp(conn->qp, &attr, IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT | IBV_QP_ACCESS_FLAGS)) != 0)
    {
        fprintf(stderr, "Failed to switch RDMA queue pair to INIT state: %s (code %d)\n", strerror(r), r);
        // 状态转换失败时同时销毁已创建的 QP 并归还预留容量。
        delete conn;
        return NULL;
    }

    // 此时可以交换本地地址，真正收发还要等 connect 完成。
    return conn;
}

// 利用握手取得的远端参数，将普通 QP 从 INIT 依次推进到 RTR 和 RTS。
int msgr_rdma_connection_t::connect(msgr_rdma_address_t *dest)
{
    auto conn = this;
    // Flow label only makes sense with an IPv6 GID: an IPv4-mapped GID
    // (::ffff:a.b.c.d) produces IPv4 packets which have no flow label field
    // 默认不设置流标签，只有通过下方地址和配置判断才派生非零值。
    uint32_t flow_label = 0;
    // 要求启用流标签、目的 GID 非零，并排除代码识别出的 IPv4 映射地址。
    if (conn->ctx->set_flow_label && (dest->gid.global.subnet_prefix ||
        (dest->gid.global.interface_id & 0xffffffff00000000ULL) != 0x0000ffff00000000ULL) &&
        (dest->gid.global.subnet_prefix || dest->gid.global.interface_id))
    {
        // 用双方 QPN 共同确定本连接的标签，使交换两端编号不改变结果。
        flow_label = derive_flow_label(conn->addr.qpn, dest->qpn);
    }
    // 两次状态转换共用属性对象，由各自的字段掩码决定实际提交哪些设置。
    ibv_qp_attr attr = {
        // 先让队列对能够接收来自指定远端的包。
        .qp_state       = IBV_QPS_RTR,
        // 路径 MTU 限制单包大小，与缓冲区的消息字节上限分别配置。
        .path_mtu       = bytes_to_ibv_mtu(conn->ctx->mtu),
        // 接收队列从对端公布的发送起始序号开始期待数据。
        .rq_psn         = dest->psn,
        // 本地发送起始序号留到进入 RTS 时提交。
        .sq_psn         = conn->addr.psn,
        // 将这条可靠连接绑定到对端握手公布的 QP。
        .dest_qp_num    = dest->qpn,
        // 地址向量同时描述全局路由和本地链路的转发参数。
        .ah_attr        = {
            .grh        = {
                // 全局路由使用远端 GID 作为目的地址。
                .dgid = dest->gid,
                // 按这里的字段布局左移八位，再转换为网络字节序。
                .flow_label = htonl(flow_label << 8),
                // 源地址从本地端口已选定的 GID 表项取得。
                .sgid_index = conn->ctx->gid_index,
                // 全局路由的跳数上限固定为 64。
                .hop_limit = 64, // FIXME can it vary?
                // 将消息层配置的流量类别带入全局路由头。
                .traffic_class = conn->ctx->traffic_class,
            },
            // 本地链路使用对端 LID 和本端配置的服务级别。
            .dlid       = dest->lid,
            .sl         = conn->ctx->sl,
            // 不额外选择源路径位。
            .src_path_bits = 0,
            // 目的 GID 任一半部非零就启用全局地址向量。
            .is_global  = (uint8_t)(dest->gid.global.subnet_prefix || dest->gid.global.interface_id ? 1 : 0),
            // 从创建该 QP 时绑定的物理端口发出数据。
            .port_num   = conn->ctx->ib_port,
        },
        // 分别把本端发起和响应读或原子操作的并发资源设为一个。
        .max_rd_atomic  = 1,
        .max_dest_rd_atomic = 1,
        // Timeout and min_rnr_timer actual values seem to be 4.096us*2^(timeout+1)
        // 接收方暂时没有可用接收请求时，使用这里的 RNR 定时器编码。
        .min_rnr_timer  = 1,
        // 配置可靠传输的确认超时编码和常规重试计数。
        .timeout        = 14,
        .retry_cnt      = 7,
        // 接收方未就绪时使用独立的 RNR 重试配置。
        .rnr_retry      = 7,
    };
    // FIXME No idea if ibv_modify_qp is a blocking operation or not. No idea if it has a timeout and what it is.
    int r;
    // 首次修改提交接收路径、远端 QPN、接收起始序号及响应端资源。
    if ((r = ibv_modify_qp(conn->qp, &attr, IBV_QP_STATE | IBV_QP_AV | IBV_QP_PATH_MTU |
        IBV_QP_DEST_QPN | IBV_QP_RQ_PSN | IBV_QP_MAX_DEST_RD_ATOMIC | IBV_QP_MIN_RNR_TIMER)) != 0)
    {
        fprintf(stderr, "Failed to switch RDMA queue pair to RTR (ready-to-receive) state: %s (code %d)\n", strerror(r), r);
        // 未能进入 RTR 时立即返回负错误码，不再尝试启用发送。
        return -r;
    }
    // 接收路径就绪后再申请进入可发送状态。
    attr.qp_state = IBV_QPS_RTS;
    // 第二次修改提交本地发送序号、超时、两类重试和发起端资源。
    if ((r = ibv_modify_qp(conn->qp, &attr, IBV_QP_STATE | IBV_QP_TIMEOUT |
        IBV_QP_RETRY_CNT | IBV_QP_RNR_RETRY | IBV_QP_SQ_PSN | IBV_QP_MAX_QP_RD_ATOMIC)) != 0)
    {
        fprintf(stderr, "Failed to switch RDMA queue pair to RTS (ready-to-send) state: %s (code %d)\n", strerror(r), r);
        // RTS 失败也交由握手调用者销毁连接，不能把仅可接收的 QP 当成成功。
        return -r;
    }
    // QP 已可双向传输，消息层仍需按握手顺序切换状态并预投接收。
    return 0;
}

// 服务端处理配置请求中的 RDMA 升级提议，成功时返回应写入配置应答的字段。
json11::Json osd_messenger_t::connect_rdma(uint64_t client_id, std::string rdma_address, uint64_t client_max_msg)
{
    // Try to connect to the peer using RDMA
    msgr_rdma_address_t addr;
    // 只有完整解析出对端地址后才尝试为现有客户端建立队列对。
    if (msgr_rdma_address_t::from_string(rdma_address.c_str(), &addr))
    {
        // 对端提出的单消息字节上限超过本地能力时，以本地上限为准。
        if (client_max_msg > rdma_max_msg)
        {
            client_max_msg = rdma_max_msg;
        }
        // 配置请求来自已登记的客户端，沿用其编号和 TCP 对端地址。
        auto cl = clients.at(client_id);
        // 根据对端所在网段选择能服务这条连接的本地 RDMA 上下文。
        msgr_rdma_context_t *selected_ctx = choose_rdma_context(cl);
        // 没有可选端口时不改动客户端状态，配置应答继续经 TCP 返回。
        if (!selected_ctx)
        {
            if (log_level > 0)
                fprintf(stderr, "No RDMA context for peer %ju, using only TCP\n", client_id);
            // 空 JSON 表示服务端不在应答中追加 RDMA 地址。
            return json11::Json();
        }
        // 按本端队列深度和双方较小的消息上限创建处于 INIT 的 QP。
        msgr_rdma_connection_t *rdma_conn = msgr_rdma_connection_t::create(selected_ctx, rdma_max_send, rdma_max_recv, rdma_max_sge, client_max_msg);
        // 只有创建成功的临时连接才能继续配置远端路径。
        if (rdma_conn)
        {
            // 使用请求中的地址依次启用接收和发送。
            int r = rdma_conn->connect(&addr);
            // 任一状态转换失败都不能向对端公布本地 QP。
            if (r != 0)
            {
                // 临时连接尚未交给客户端，直接销毁并退回 CQ 额度。
                delete rdma_conn;
                fprintf(
                    stderr, "Failed to connect RDMA queue pair to %s (client %ju)\n",
                    addr.to_string().c_str(), client_id
                );
            }
            else
            {
                // Remember connection, but switch to RDMA only after sending the configuration response
                // 队列对已就绪，将其交给原客户端持有以跨过配置应答发送阶段。
                cl->rdma_conn = rdma_conn;
                // 暂留在升级中，等 TCP 发送完成且软件写队列清空后再切到 RDMA。
                cl->peer_state = PEER_RDMA_CONNECTING;
                // 调用者把本地地址和协商后的字节上限合并进 SHOW_CONFIG 应答。
                return json11::Json::object{
                    {"rdma_address", rdma_conn->addr.to_string()},
                    {"rdma_max_msg", rdma_conn->max_msg},
                };
            }
        }
    }
    // 地址不完整、创建失败或连接失败都不追加升级字段。
    return json11::Json();
}

// 将一次发送投递到客户端的 QP，只有设备接受请求后才计入在途数量。
static int try_send_rdma_wr(osd_client_t *cl, ibv_sge *sge, int op_sge)
{
    // 留出设备返回首个未能投递的工作请求的位置。
    ibv_send_wr *bad_wr = NULL;
    ibv_send_wr wr = {
        // 共享 CQ 通过客户端编号将完成项分派回原连接。
        .wr_id = cl->client_id,
        // 描述本次发送使用的已注册内存段和实际段数。
        .sg_list = sge,
        .num_sge = op_sge,
        // 使用双端 SEND，由对端预先投递的接收请求承接消息。
        .opcode = IBV_WR_SEND,
        // 每次发送都要求完成通知，发送环依靠逐条完成来回收空间。
        .send_flags = IBV_SEND_SIGNALED,
    };
    // 投递成功只表示设备接受了请求，缓冲区仍可能正在被读取。
    int err = ibv_post_send(cl->rdma_conn->qp, &wr, &bad_wr);
    // 直接向上层传递设备的投递错误，不能增加在途数量。
    if (err)
        return err;
    // 即使返回码为零，只要报告了未投递的请求也按 I/O 错误处理。
    if (bad_wr)
        return EIO;
    // 占用一个发送名额，直到事件处理器收到对应的成功完成项。
    cl->rdma_conn->cur_send++;
    return 0;
}

// 尽量把待发协议字节复制到注册环并投递，空间或队列受限时等待发送完成再续发。
bool osd_messenger_t::try_send_rdma(osd_client_t *cl)
{
    // 取出已进入 RDMA 传输路径的连接及其独立收发状态。
    auto rc = cl->rdma_conn;
    // 首次尝试发送时才为这条连接分配并注册发送环。
    if (!rc->send_out_size)
    {
        // Allocate send ring buffer, if not yet
        // 按单消息字节上限乘以消息层配置的发送深度计算整环容量。
        rc->send_out_size = rc->max_msg*rdma_max_send;
        // 分配连续内存，使每次发送可以直接引用环内一段连续区间。
        rc->send_out.buf = (uint8_t*)malloc_or_die(rc->send_out_size);
        // 为整环取得本地访问键，网卡发送时只需读取这些副本。
        rc->send_out.mr = ibv_reg_mr(rc->ctx->pd, rc->send_out.buf, rc->send_out_size, 0);
        // 注册失败无法构造有效的散布段，撤销本次分配。
        if (!rc->send_out.mr)
        {
            // 恢复未分配状态并清空指针，避免析构再次释放这块内存。
            rc->send_out_size = 0;
            free(rc->send_out.buf);
            rc->send_out.buf = NULL;
            // 将注册失败交给消息层致命错误处理器，若钩子返回则报告发送失败。
            fatal_error(EIO, std::string("Failed to register RDMA memory region: ")+strerror(errno)+" (code "+std::to_string(errno)+")");
            return false;
        }
    }
    // Copy data into the buffer and send it
    uint8_t *dst = NULL;
    int dst_len = 0;
    // 首轮允许尝试复制，后续只有上一轮确实取得数据才继续。
    int copied = 1;
    // 环未满、仍有数据且发送深度未用尽时，每轮最多投递一条连续消息。
    while (!rc->send_out_full && copied > 0 && rc->cur_send < rc->max_send)
    {
        // 从上次写入结束的位置开始放置本轮协议字节。
        dst = (uint8_t*)rc->send_out.buf + rc->send_out_pos;
        // 写游标在回收游标之后时最多写到环尾，绕回后只能写到回收游标之前。
        dst_len = (rc->send_out_pos >= rc->send_done_pos
            ? rc->send_out_size-rc->send_out_pos
            : rc->send_done_pos-rc->send_out_pos);
        // 即使连续空闲区更大，也不能超过对端一个接收槽能容纳的字节数。
        if (dst_len > rc->max_msg)
            dst_len = rc->max_msg;
        // 记下本轮复制前的引用队尾，投递后只解除这次新增的发送引用。
        uint64_t send_free_from = cl->next_send_free + cl->send_free.size();
        // 按协议写入握手或操作数据，可合并多条操作，也可只复制当前操作的一部分。
        copied = copy_ops_to(cl, dst, dst_len);
        // 协议写入出错时不能把已经生成的片段继续交给网卡。
        if (cl->io_error)
        {
            // 停止该客户端并立即返回，连接和发送环可能已在停止过程中释放。
            stop_client(cl->client_id);
            return false;
        }
        // 没有可发送字节时不投递空请求，下一次循环检查会结束本轮发送。
        if (copied > 0)
        {
            // 只按本次实际复制量占用环空间，保留未使用的连续尾部。
            rc->send_out_pos += copied;
            // 本次复制恰好到达环尾时，下一次写入从基址开始。
            if (rc->send_out_pos == rc->send_out_size)
                rc->send_out_pos = 0;
            // 每轮复制都受连续区间限制，因此回绕后写游标必须落在环内。
            assert(rc->send_out_pos < rc->send_out_size);
            // 非空写入后两个游标重合表示所有可用字节已被占用。
            if (rc->send_out_pos == rc->send_done_pos)
                rc->send_out_full = true;
            // 用一个散布段描述刚复制的连续区间，无需引用原操作的分散缓冲区。
            ibv_sge sge = {
                // 即使写游标已经回绕，本次发送仍从复制前保存的地址开始。
                .addr = (uintptr_t)dst,
                // 只发送实际复制的字节，不能把剩余空闲区一并发出。
                .length = (uint32_t)copied,
                // 使用覆盖整个发送环的注册键授权网卡读取该区间。
                .lkey = rc->send_out.mr->lkey,
            };
            // 投递这一个连续段，并要求后续产生可用于回收的完成项。
            int err = try_send_rdma_wr(cl, &sge, 1);
            // 此时复制和游标推进已经发生，投递失败走致命错误路径，不在此重放。
            if (err)
            {
                fatal_error(EIO, std::string("RDMA send failed: ")+strerror(err)+" (code "+std::to_string(err)+")");
                return false;
            }
            // 成功投递后按顺序登记长度，发送完成项本身不提供可用的字节数。
            rc->send_sizes.push_back(copied);
            // 网卡只访问环内副本，可立即解除本批源对象引用，环空间仍须等待完成。
            cl->unref_send_free(send_free_from, cl->next_send_free + cl->send_free.size()); // unref at once - everything is already copied
        }
    }
    // 正常暂停也返回成功，待发操作可能仍在等待环空间或发送名额。
    return true;
}

// 将一个已注册的接收槽交给网卡，供初始化预投和完成后的补投共用。
static int try_recv_rdma_wr(osd_client_t *cl, void *buf)
{
    // 每次接收只使用一个连续槽，地址由调用者按投递顺序指定。
    ibv_sge sge = {
        .addr = (uintptr_t)buf,
        // 槽容量取单消息字节上限，实际收到的长度由完成项给出。
        .length = (uint32_t)cl->rdma_conn->max_msg,
        // 所有槽共用整块接收区注册时取得的本地访问键。
        .lkey = cl->rdma_conn->recv_buf.mr->lkey,
    };
    // 用于接收设备指出的首个投递失败请求。
    ibv_recv_wr *bad_wr = NULL;
    ibv_recv_wr wr = {
        // 完成项仅携带客户端编号，具体接收槽靠连接中的顺序游标定位。
        .wr_id = cl->client_id,
        // 本次只向接收队列提供一个可写的连续内存段。
        .sg_list = &sge,
        .num_sge = 1,
    };
    // 将空槽预先放入接收队列，等待对端的 SEND 到达。
    int err = ibv_post_recv(cl->rdma_conn->qp, &wr, &bad_wr);
    // 设备报告错误时原样返回，不能将未投递的槽计入接收深度。
    if (err)
        return err;
    // 返回码为零但仍指出坏请求时，向调用者报告 I/O 错误。
    if (bad_wr)
        return EIO;
    // 只有设备接受这个槽后，才增加等待接收完成的请求数。
    cl->rdma_conn->cur_recv++;
    return 0;
}

// 切换到 RDMA 后一次性注册接收区，并按固定顺序填满接收队列。
bool osd_messenger_t::init_recv_rdma(osd_client_t *cl)
{
    auto rc = cl->rdma_conn;
    // 同一连接只能初始化一次，否则旧槽仍可能被网卡使用。
    assert(!rc->recv_buf.buf);
    // 为每个预投请求分配一个能够容纳最大消息的连续槽。
    rc->recv_buf.buf = (uint8_t*)malloc_or_die(rc->max_msg * rc->max_recv);
    // 注册整块接收区并允许本地写入，使网卡能把收到的消息放进槽内。
    rc->recv_buf.mr = ibv_reg_mr(rc->ctx->pd, rc->recv_buf.buf, rc->max_msg * rc->max_recv, IBV_ACCESS_LOCAL_WRITE);
    // 没有注册键就不能投递任何接收请求。
    if (!rc->recv_buf.mr)
    {
        // 释放尚未投递的内存并清空指针，避免析构重复释放。
        free(rc->recv_buf.buf);
        rc->recv_buf.buf = NULL;
        // 将注册失败交给致命错误处理器，若处理器返回则终止初始化。
        fatal_error(EIO, std::string("Failed to register RDMA memory region: ")+strerror(errno)+" (code "+std::to_string(errno)+")");
        return false;
    }
    // 按槽下标从零开始逐个预投，使初始完成顺序与地址数组一致。
    for (uint32_t i = 0; i < rc->max_recv; i++)
    {
        // 相邻接收槽相隔 max_msg 字节，彼此不共享可写区间。
        uint8_t *b = rc->recv_buf.buf + i*rc->max_msg;
        // 记录槽首地址，完成处理器随后可按环形下标找到收到的数据。
        rc->recv_buffers.push_back(b);
        // 把当前槽交给 QP，成功后由投递函数增加在途接收数。
        int err = try_recv_rdma_wr(cl, b);
        // 首次预投失败时前面的槽可能已经在队列中，此处不逐个撤回。
        if (err)
        {
            // 报告致命接收错误并停止继续预投剩余槽。
            fatal_error(EIO, std::string("RDMA receive failed: ")+strerror(err)+" (code "+std::to_string(err)+")");
            return false;
        }
    }
    // 全部接收请求已被设备接受，消息内容还要等待后续完成项。
    return true;
}

#define RDMA_EVENTS_AT_ONCE 32

// 初始化或通道可读时订阅下一次通知，批量消费共享 CQ 并分派组装完的操作。
void osd_messenger_t::handle_rdma_events(msgr_rdma_context_t *rdma_context)
{
    // Request next notification
    ibv_cq *ev_cq;
    void *ev_ctx;
    // FIXME: This is inefficient as it calls read()...
    // 非阻塞通道在首次调用时可能没有事件，仍要继续订阅并轮询队列。
    if (ibv_get_cq_event(rdma_context->channel, &ev_cq, &ev_ctx) == 0)
    {
        // 只确认刚取到的一个通道事件，一次通知可能对应多条工作完成项。
        ibv_ack_cq_events(rdma_context->cq, 1);
    }
    // 先重新订阅再排空 CQ，使轮询期间到达的新完成也有机会触发通知。
    if (ibv_req_notify_cq(rdma_context->cq, 0) != 0)
    {
        // 无法继续接收唤醒时报告致命错误，结束本次事件处理。
        fatal_error(EIO, "Failed to request RDMA completion notification");
        return;
    }
    // 用固定大小的临时数组接收一批完成记录，每批最多 32 条。
    ibv_wc wc[RDMA_EVENTS_AT_ONCE];
    int event_count;
    // 至少轮询一次，只要上一批取到了记录就继续读取。
    do
    {
        // 从共享队列取出实际完成记录，返回非正数时本轮不再遍历。
        event_count = ibv_poll_cq(rdma_context->cq, RDMA_EVENTS_AT_ONCE, wc);
        // 按取出顺序逐条处理，不同客户端的收发完成可能交错出现。
        for (int i = 0; i < event_count; i++)
        {
            // 投递时写入的 wr_id 是客户端编号，不能作为单个协议请求的 ID。
            uint64_t client_id = wc[i].wr_id;
            // 本路径投递 SEND 和接收请求，成功完成后按操作码区分两个方向。
            bool is_send = wc[i].opcode == IBV_WC_SEND;
            // 每条完成都重新查客户端表，前一条错误可能已经销毁了同一连接。
            auto cl_it = clients.find(client_id);
            // 已从客户端表移除的连接无需再消费迟到的完成项。
            if (cl_it == clients.end())
            {
                continue;
            }
            osd_client_t *cl = cl_it->second;
            // 停止中的客户端可能因其他引用仍留在表内，但其 RDMA 资源已不可用。
            if (cl->peer_state == PEER_STOPPED)
            {
                continue;
            }
            // 通过仍有效的客户端找到本次完成对应的收发环和在途计数。
            auto rc = cl->rdma_conn;
            // 任一方向的工作请求失败都停止整条连接，不按成功路径回收或补投。
            if (wc[i].status != IBV_WC_SUCCESS)
            {
                fprintf(stderr, "RDMA work request failed for client %ju", client_id);
                if (cl->osd_num)
                {
                    fprintf(stderr, " (OSD %ju)", cl->osd_num);
                }
                fprintf(stderr, " with status: %s, stopping client\n", ibv_wc_status_str(wc[i].status));
                // 停止流程会销毁 QP，随后只能继续处理下一条完成记录。
                stop_client(client_id);
                continue;
            }
            // 非发送的正常完成对应预投接收槽，需要先消费内容再交还给设备。
            if (!is_send)
            {
                // 这条接收请求已经完成，补投成功后才恢复原有接收深度。
                rc->cur_recv--;
                // 按接收顺序定位槽，只把实际到达的字节交给可跨消息组包的协议读取器。
                if (!handle_read_buffer(cl, rc->recv_buffers[rc->next_recv_buf], wc[i].byte_len))
                {
                    // 读取失败可能已经停止客户端，不能再访问原连接或重新投递该槽。
                    continue;
                }
                // 协议层用完槽内数据后尝试补投，此处没有检查补投错误码。
                try_recv_rdma_wr(cl, rc->recv_buffers[rc->next_recv_buf]);
                // 无论补投结果如何都移到下一槽，到达地址数组末尾时绕回零。
                rc->next_recv_buf = (rc->next_recv_buf+1) % rc->recv_buffers.size();
            }
            else
            {
                // 正常发送完成释放一个在途名额，后面可以继续填充发送队列。
                rc->cur_send--;
                // byte_len is not filled for send operations
                // 按本连接的投递顺序取回最早尚未回收的发送长度。
                uint64_t sent_size = rc->send_sizes.front();
                // 每条成功发送完成只消费一条长度记录。
                rc->send_sizes.pop_front();
                // 推进回收边界，网卡已用完的这段环内副本可以覆盖。
                rc->send_done_pos += sent_size;
                // 每次投递都包含非空数据，因此回收一条后环必有空闲字节。
                rc->send_out_full = false;
                // 单条发送不会跨过环尾，回收位置恰好到末端时归零。
                if (rc->send_done_pos == rc->send_out_size)
                    rc->send_done_pos = 0;
                // 检查投递长度队列与环游标仍然一致，回收位置不能越界。
                assert(rc->send_done_pos < rc->send_out_size);
                // 校验协商待生效且当前操作和待写队列均为空时切换，无须等待在途数归零。
                if ((cl->proto_csum_status & MSGR_CSUM_NEG) && !cl->write_op && !cl->write_ops.size())
                {
                    // Checksums negotiated, enable
                    // 只清除协商过渡位，保留双方已经选定的校验模式。
                    cl->proto_csum_status = cl->proto_csum_status & (~MSGR_CSUM_NEG);
                }
                // 利用刚释放的环空间和发送名额续发，协议请求仍须等对端应答才完成。
                try_send_rdma(cl);
            }
        }
    // 空队列和负轮询结果都会结束循环，这里没有单独上报负返回值。
    } while (event_count > 0);
    // 批量轮询结束后再执行仍有效的入站请求，或调用已组装完整的应答回调。
    handle_immediate_ops();
}

// 停止客户端时先解除仍属于此连接的 CM 映射，再销毁连接资源。
void osd_messenger_t::destroy_rdma_conn(msgr_rdma_connection_t *rdma_conn)
{
    // 只有持有 CM 标识的连接才需要从 CM 事件查找表中摘除。
    if (rdma_conn->cmid)
    {
        // 按连接管理器提供的标识查找当前关联的客户端。
        auto rdma_it = rdmacm_connections.find(rdma_conn->cmid);
        // 同时核对映射仍存在且客户端仍持有这个连接，避免误删其他关联。
        if (rdma_it != rdmacm_connections.end() && rdma_it->second->rdma_conn == rdma_conn)
        {
            // 在释放 CM 标识前移除事件分派入口。
            rdmacm_connections.erase(rdma_it);
        }
    }
    // 触发连接析构，归还 CQ 额度、销毁队列对并回收收发注册区。
    delete rdma_conn;
}
