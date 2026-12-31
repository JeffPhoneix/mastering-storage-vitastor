// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#pragma once
#ifdef WITH_RDMACM
#include <rdma/rdma_cma.h>
#endif
#include <infiniband/verbs.h>
#include <string>
#include <vector>
#include <deque>
#include "addr_util.h"

// 预声明消息层的操作类型，地址和队列描述无需展开操作内容。
struct osd_op_t;

// 普通 RDMA 握手通过配置请求和应答交换建立可靠连接所需的端点参数。
struct msgr_rdma_address_t
{
    // 全局地址用于填写对端地址向量，两个半部均为零时不启用全局路由。
    ibv_gid gid;
    // 本地子网地址交给对端填写目的 LID，以太网端口允许为零。
    uint16_t lid;
    // 队列对编号让对端把消息送到本连接的 QP。
    uint32_t qpn;
    // 本端发送的起始包序号也是对端接收时应期待的首个序号。
    uint32_t psn;

    // 将本地端点编码为配置消息中的十六进制地址串。
    std::string to_string();
    // 向调用者提供的地址对象写入解析结果，只有返回真时才能用于建连。
    static bool from_string(const char *str, msgr_rdma_address_t *dest);
};

// 同一上下文的连接共用保护域、完成通道和完成队列。
struct msgr_rdma_context_t
{
    // 普通路径拥有设备句柄，CM 路径借用连接管理器提供的句柄。
    ibv_context *context = NULL;
    // 缓存设备能力，创建队列对时据此限制每个工作请求的散布段数。
    ibv_device_attr_ex attrx;
    // 队列对与收发内存注册在同一保护域中，才能使用相应的本地访问键。
    ibv_pd *pd = NULL;
    // 消息层监听该通道的非阻塞文件描述符以获知完成通知。
    ibv_comp_channel *channel = NULL;
    // 共享队列同时收集多个连接的发送和接收完成项。
    ibv_cq *cq = NULL;
    // 保存普通路径选中端口的属性，供链路类型和本地地址检查使用。
    ibv_port_attr portinfo;
    // 普通 QP 初始化和地址向量使用同一个物理端口号。
    uint8_t ib_port;
    // 全局路由头通过此表下标选取本端源 GID。
    uint8_t gid_index;
    // 从端口属性取得的 LID，复制到各连接的握手地址中。
    uint16_t my_lid;
    // 从选定端口的 GID 表读出的本端全局地址。
    ibv_gid my_gid;
    // 普通连接的路径 MTU 以字节保存，设置 QP 时再转成设备枚举值。
    uint32_t mtu;
    // 当前按完成项个数记账的队列容量，扩容成功后才更新。
    int max_cqe = 0;
    // 已预留的最大收发请求数之和，独立于当前实际积压的完成项数。
    int used_max_cqe = 0;
    // 自动选址时记录命中的网段，地址族为零时可作为未限定网段的候选。
    addr_mask_t net_mask = {};
    // CM 提供的设备上下文由外部管理，析构时跳过关闭设备。
    bool is_cm = false;
    // 统计已封装的 CM 连接，尚在建连中的对象未计入。
    int cm_refs = 0;
    // 分别配置全局路由头的流量类别和地址向量的服务级别。
    uint8_t traffic_class = 0, sl = 0;
    // 开启后，符合地址条件的连接按两端 QPN 派生流标签。
    bool set_flow_label = false;

    // 按设备、端口和网段筛选可用上下文，空列表让普通连接保留 TCP。
    static std::vector<msgr_rdma_context_t*> create_all(const std::vector<addr_mask_t> & osd_network_masks,
        const char *sel_dev_name, int sel_port_num, int sel_gid_index, uint32_t sel_mtu, int log_level);
    // 为已选中的端口和 GID 独立打开设备，失败时释放已取得的资源。
    static msgr_rdma_context_t *create(ibv_device *dev, ibv_port_attr & portinfo,
        int ib_port, int gid_index, uint32_t mtu, int log_level);
    // 为 CM 提供的设备句柄建立消息层自己的保护域和完成队列。
    static msgr_rdma_context_t* create_cm(ibv_context *ctx);
    // 正数申请完成项额度，负数归还额度，扩容失败时保留原账。
    bool reserve_cqe(int n);

    // 连接退出后回收共享资源，并按设备句柄的归属决定是否关闭它。
    ~msgr_rdma_context_t();
};

// 把一块收发内存及其在设备上的注册记录交给同一对象管理。
struct msgr_rdma_buf_t
{
    // 指向整块连续内存的起点，收发分段只借用其中的区间。
    uint8_t *buf = NULL;
    // 注册成功后由此取得工作请求访问本地内存所需的 lkey。
    ibv_mr *mr = NULL;

    // 分别检查内存和注册句柄，兼容只完成部分初始化的缓冲区。
    ~msgr_rdma_buf_t();
};

// 每条可靠连接独立记录 QP、预投接收槽和等待发送完成的环形缓冲区。
struct msgr_rdma_connection_t
{
    // 借用消息层持有的上下文，销毁连接时还要向它归还完成项额度。
    msgr_rdma_context_t *ctx = NULL;
    // 本连接的收发工作请求都投递到这个队列对。
    ibv_qp *qp = NULL;
#ifdef WITH_RDMACM
    // 非空表示由 CM 管理此 QP，销毁时还需解除连接标识的映射。
    rdma_cm_id *cmid = NULL;
#endif
    // 普通握手发给对端的本地地址，包含创建 QP 后才确定的编号。
    msgr_rdma_address_t addr;
    // 依次限制在途发送数、预投接收数及单个工作请求的散布段数。
    int max_send = 0, max_recv = 0, max_sge = 0;
    // 单条 RDMA 消息最多携带的字节数，同时决定每个接收槽的跨度。
    uint64_t max_msg = 0;

    // 成功投递后增加对应计数，消费正常完成项时减去一个。
    int cur_send = 0, cur_recv = 0;
    // 当前复制发送路径使用下方的环形缓冲区游标，未用这两个位置推进。
    int send_pos = 0, send_buf_pos = 0;
    // 下一条接收完成项对应的槽下标，按预投顺序循环前进。
    int next_recv_buf = 0;
    // 按投递顺序保存各接收槽的首地址，槽内存归 recv_buf 所有。
    std::vector<uint8_t*> recv_buffers;
    // 所有接收槽共用这块允许网卡写入的注册内存。
    msgr_rdma_buf_t recv_buf;
    // 按发送投递顺序保存实际字节数，完成时从队首取回回收长度。
    std::deque<uint64_t> send_sizes;
    // 网卡从注册环读取已复制的数据，源操作可以先解除发送引用。
    msgr_rdma_buf_t send_out;
    // 分别是下一次写入位置、已完成区间的末端及整环容量，单位均为字节。
    size_t send_out_pos = 0, send_done_pos = 0, send_out_size = 0;
    // 写入位置追上回收位置时置满，用来区分游标相等时的满环和空环。
    bool send_out_full = false;

    // 归还共享队列额度并销毁 QP，随后由成员析构回收注册区。
    ~msgr_rdma_connection_t();
    // 普通建连先创建处于 INIT 的 QP，成功后即可向对端公布本地地址。
    static msgr_rdma_connection_t *create(msgr_rdma_context_t *ctx, uint32_t max_send, uint32_t max_recv, uint32_t max_sge, uint32_t max_msg);
    // 用对端地址依次进入可接收和可发送状态，成功返回零，失败返回负错误码。
    int connect(msgr_rdma_address_t *dest);
};
