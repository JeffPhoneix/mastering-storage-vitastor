// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

// Simplified C client library for QEMU, fio and other external drivers

#ifndef VITASTOR_QEMU_PROXY_H
#define VITASTOR_QEMU_PROXY_H

// C API wrapper version
#define VITASTOR_C_API_VERSION 6

#ifndef POOL_ID_BITS
#define POOL_ID_BITS 16
#endif

#ifndef IMMEDIATE_NONE
#define IMMEDIATE_NONE 0
#define IMMEDIATE_SMALL 1
#define IMMEDIATE_ALL 2
#endif

#include <stdint.h>
#include <sys/uio.h>

#pragma GCC visibility push(default)

#ifdef __cplusplus
extern "C" {
#endif

// C 调用方只持有客户端指针，具体连接和事件后端由实现管理。
struct vitastor_c;
// 各创建入口返回同一种不透明句柄，统一交由 vitastor_c_destroy 释放。
typedef struct vitastor_c vitastor_c;

// 读完成时回传原上下文、字节数或负错误及对象版本，跨条带读不提供统一版本。
typedef void VitastorReadHandler(void *opaque, long retval, uint64_t version);
// 通用完成槽按入口承载读写以外的状态、写入结果或转换为 long 的监视指针。
typedef void VitastorIOHandler(void *opaque, long retval);
// 致命错误回调接收底层错误码，错误文本只在回调期间借用。
typedef void VitastorErrorHandler(void *opaque, int retval, const char *errstr);
// 非负结果表示有效位数，接收方接管位图并负责释放，失败时位图为空。
typedef void VitastorReadBitmapHandler(void *opaque, long retval, uint8_t *bitmap);

// QEMU
// 宿主在描述符就绪时将注册的上下文原样交回对应读写入口。
typedef void IOHandler(void *opaque);
// is_external and poll_fn are not required, but are here for compatibility
// 宿主按 fd 更新监听及 opaque，读写入口都为空时撤销监听。
typedef void QEMUSetFDHandler(void *ctx, int fd, int is_external, IOHandler *fd_read, IOHandler *fd_write, void *poll_fn, void *opaque);

// 创建由宿主直接监听各 fd 的客户端，aio_context 随每次监听变更传回。
vitastor_c *vitastor_c_create_qemu(QEMUSetFDHandler *aio_set_fd_handler, void *aio_context,
    const char *config_path, const char *etcd_host, const char *etcd_prefix,
    int use_rdma, const char *rdma_device, int rdma_port_num, int rdma_gid_index, int rdma_mtu, int log_level);
// 在宿主 fd 监听之外启用 io_uring，环构造抛出标准异常时返回空指针。
vitastor_c *vitastor_c_create_qemu_uring(QEMUSetFDHandler *aio_set_fd_handler, void *aio_context,
    const char *config_path, const char *etcd_host, const char *etcd_prefix,
    int use_rdma, const char *rdma_device, int rdma_port_num, int rdma_gid_index, int rdma_mtu, int log_level);
// 使用固定配置参数和内部事件管理器创建环客户端，调用方负责继续驱动环。
vitastor_c *vitastor_c_create_uring(const char *config_path, const char *etcd_host, const char *etcd_prefix,
    int use_rdma, const char *rdma_device, int rdma_port_num, int rdma_gid_index, int rdma_mtu, int log_level);
// 按键值交替传入 options_len 个字符串，版本探测项须提供可写的预填充缓冲。
vitastor_c *vitastor_c_create_uring_json(const char **options, int options_len);
// 用成对字符串选项创建纯 epoll 客户端，重复键取最后一个完整值。
vitastor_c *vitastor_c_create_epoll_json(const char **options, int options_len);
// 扩展可借用内部 cluster_client_t 指针，其有效期受外层句柄限制。
void* vitastor_c_get_internal_client(vitastor_c *client);
// 释放客户端和事件资源，销毁期间仍可能收到排队请求的取消通知。
void vitastor_c_destroy(vitastor_c *client);
// 返回非零表示 PG 已加载或客户端已中止，启动结果还需检查失败状态。
int vitastor_c_is_ready(vitastor_c *client);
// 失败时通过有效的 errstr 输出可用 free 释放的副本，分配失败则输出空指针。
int vitastor_c_is_failed(vitastor_c *client, char **errstr);
// 替换客户端致命错误钩子，调用方应让 opaque 在钩子有效期间保持可用。
void vitastor_c_on_fatal_error(vitastor_c *client, VitastorErrorHandler cb, void *opaque);
// 登记启动通知，可能立即回调，固定返回的零不能用来判定配置加载成功。
void vitastor_c_on_ready(vitastor_c *client, VitastorIOHandler cb, void *opaque);
// 获取环持有的完成通知 fd，失败返回负值，无环时返回 -EINVAL。
int vitastor_c_uring_register_eventfd(vitastor_c *client);
// 仅用于环客户端，阻塞推进启动过程直至就绪或中止。
void vitastor_c_uring_wait_ready(vitastor_c *client);
// 在环客户端上分派当前事件，可能在调用期间执行多个完成回调。
void vitastor_c_uring_handle_events(vitastor_c *client);
// 等待环完成事件，返回后仍需调用事件处理入口分派回调。
void vitastor_c_uring_wait_events(vitastor_c *client);
// 查询环是否请求再次运行，返回零仍可能有等待外部应答的请求。
int vitastor_c_uring_has_work(vitastor_c *client);
// 仅纯 epoll 后端提供可供宿主监听的 fd，其他模式返回 -1。
int vitastor_c_epoll_get_fd(vitastor_c *client);
// 分派内建 epoll 事件，超时按毫秒计，零为立即轮询，负值为无限等待。
void vitastor_c_epoll_handle_events(vitastor_c *client, int timeout);
// 从 inode 的字节偏移读取 len 字节，iovcnt 个目标段的内存须保持可写至回调。
void vitastor_c_read(vitastor_c *client, uint64_t inode, uint64_t offset, uint64_t len,
    struct iovec *iov, int iovcnt, VitastorReadHandler cb, void *opaque);
// 按字节范围提交写入，源数据须保持到回调，非零 check_version 只适用于单条带条件写。
void vitastor_c_write(vitastor_c *client, uint64_t inode, uint64_t offset, uint64_t len, uint64_t check_version,
    struct iovec *iov, int iovcnt, VitastorIOHandler cb, void *opaque);
// 按偏移和长度定位待删对象，非零版本要求单条带条件删除。
void vitastor_c_delete(vitastor_c *client, uint64_t inode, uint64_t offset, uint64_t len, uint64_t check_version,
    VitastorIOHandler cb, void *opaque);
// 查询数据字节范围的分配位图，with_parents 非零时合并父链覆盖情况。
void vitastor_c_read_bitmap(vitastor_c *client, uint64_t inode, uint64_t offset, uint64_t len,
    int with_parents, VitastorReadBitmapHandler cb, void *opaque);
// 同步该客户端跟踪的待提交写入，回调以零报告成功或以负值报告失败。
void vitastor_c_sync(vitastor_c *client, VitastorIOHandler cb, void *opaque);
// 按名称取得监视句柄并通知一次，之后可通过句柄读取更新后的配置。
void vitastor_c_watch_inode(vitastor_c *client, char *image, VitastorIOHandler cb, void *opaque);
// 首次回调交付句柄，随后同名配置更新可再次通知，首次回调中不能关闭句柄。
void vitastor_c_watch_image(vitastor_c *client, char *image, VitastorIOHandler cb, void *opaque);
// 将监视交还给创建它的客户端，关闭后句柄及其属性访问均失效。
void vitastor_c_close_watch(vitastor_c *client, void *handle);
// 读取监视中的镜像逻辑容量，单位为字节。
uint64_t vitastor_c_inode_get_size(void *handle);
// 获取含池号的当前 inode 编号，零表示监视尚未解析到有效镜像。
uint64_t vitastor_c_inode_get_num(void *handle);
// 返回配置中的直接父镜像编号，零表示未设置父镜像。
uint64_t vitastor_c_inode_get_parent_id(void *handle);
// 导出由调用方用 free 释放的 JSON 文本，元数据为空时返回空指针。
char* vitastor_c_inode_get_meta(void *handle);
// 返回镜像配置的 etcd 修改修订号，不能将它用作数据对象的条件写版本。
uint64_t vitastor_c_inode_get_mod_revision(void *handle);
// 返回池中一个逻辑条带的数据字节数，排除副本和校验冗余，缺池返回零。
uint32_t vitastor_c_inode_get_block_size(vitastor_c *client, uint64_t inode_num);
// 返回每个位图位覆盖的数据字节数，池配置不存在时返回零。
uint32_t vitastor_c_inode_get_bitmap_granularity(vitastor_c *client, uint64_t inode_num);
// 查询监视记录中的镜像只读标志，非零表示镜像配置禁止写入。
int vitastor_c_inode_get_readonly(void *handle);
// Returns IMMEDIATE_ALL, IMMEDIATE_SMALL or IMMEDIATE_NONE
// 按 inode 所属池读取即时提交策略，缺池时返回与 IMMEDIATE_NONE 相同的零。
uint32_t vitastor_c_inode_get_immediate_commit(vitastor_c *client, uint64_t inode_num);

#ifdef __cplusplus
}
#endif

#pragma GCC visibility pop

#endif
