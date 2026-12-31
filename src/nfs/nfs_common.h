// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// NFS proxy - common functions

#pragma once

#include "proto/nfs.h"

// 为当前连接注册把镜像作为文件访问的 NFS 与挂载过程。
void nfs_block_procs(nfs_client_t *self);
// 为当前连接注册通过 KV 元数据访问目录和文件的过程。
void nfs_kv_procs(nfs_client_t *self);
// 根据默认池统计返回总量和可用字节数，缺少统计时容量保持为零。
int nfs3_fsstat_proc(void *opaque, rpc_op_t *rop);
// 校验根句柄并返回读写大小、传输粒度和文件系统能力。
int nfs3_fsinfo_proc(void *opaque, rpc_op_t *rop);
// 仅接受根句柄查询，返回名称长度及大小写等路径规则。
int nfs3_pathconf_proc(void *opaque, rpc_op_t *rop);
// 无需业务参数或结果体，直接排入空过程的 RPC 回复。
int nfs3_null_proc(void *opaque, rpc_op_t *rop);
// 向集群客户端提交全局同步，回调映射错误并返回服务实例校验值。
int nfs3_commit_proc(void *opaque, rpc_op_t *rop);
// 向挂载请求返回固定根句柄和支持的认证方式。
int mount3_mnt_proc(void *opaque, rpc_op_t *rop);
// 构造包含本机回环地址及导出路径的单项挂载列表。
int mount3_dump_proc(void *opaque, rpc_op_t *rop);
// 确认指定目录的卸载通知，不在此处关闭代理连接。
int mount3_umnt_proc(void *opaque, rpc_op_t *rop);
// 对全部卸载通知直接应答，不维护逐客户端挂载清单。
int mount3_umntall_proc(void *opaque, rpc_op_t *rop);
// 返回代理配置的导出目录和本机回环地址对应的组信息。
int mount3_export_proc(void *opaque, rpc_op_t *rop);
