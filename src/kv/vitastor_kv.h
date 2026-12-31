// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// Vitastor shared key/value database
// Parallel optimistic B-Tree O:-)

#pragma once

#include <stdint.h>
#include <sys/uio.h>

#include <string>
#include <map>
#include <functional>

#define VITASTOR_KV_API_VERSION 1

// 外部集群客户端负责实际块读写，生命周期由调用者管理。
class cluster_client_t;

// 内部数据库保存树节点缓存、版本、分配进度和等待队列。
struct kv_db_t;

// 对外提供共享索引的异步读写、条件更新和有序遍历接口。
struct __attribute__((visibility("default"))) vitastorkv_dbw_t
{
    // cli = vitastor_c_get_internal_client(client)
    // 借用现有集群客户端建立数据库状态，随后还需打开索引 inode。
    vitastorkv_dbw_t(cluster_client_t *cli);
    // 释放内部状态前应结束在途请求并关闭仍持有的遍历句柄。
    ~vitastorkv_dbw_t();

    // 绑定索引 inode 并探测分配边界，回调以零表示打开成功。
    void open(uint64_t inode_id, std::map<std::string, std::string> cfg, std::function<void(int)> cb);
    // 在节点大小已确定后调整缓存预算、淘汰和分配参数。
    void set_config(std::map<std::string, std::string> cfg);
    // 拒绝后续新操作，已登记操作结算完毕后调用关闭通知。
    void close(std::function<void()> cb);
    void rescue(std::function<void(int res, const std::string & key, const std::string & value)> cb);

    // 返回以字节计的分配尾部估计，包含预留空间。
    uint64_t get_size();

    // 按键读取，缺键返回负错误码，允许旧缓存时可省去叶块版本复查。
    void get(const std::string & key, std::function<void(int res, const std::string & value)> cb,
        bool allow_old_cached = false);
    // 插入或覆盖记录，可选比较函数按旧值或缺键状态拒绝实际更新。
    void set(const std::string & key, const std::string & value, std::function<void(int res)> cb,
        std::function<bool(int res, const std::string & value)> cas_compare = NULL);
    // 删除已有键前可比较旧值，已有叶块内缺键时直接成功。
    void del(const std::string & key, std::function<void(int res)> cb,
        std::function<bool(int res, const std::string & value)> cas_compare = NULL);

    // 创建从指定键开始且没有上界的遍历，失败返回空句柄。
    void* list_start(const std::string & start);
    // list keys >= start and < end (all keys >= start if end is empty)
    // 创建包含起点且排除非空终点的遍历，首次取项由调用者发起。
    void* list_start(const std::string & start, const std::string & end);
    // 每次请求一项，空回调沿用上次接收者，负缺键码表示遍历结束。
    void list_next(void *handle, std::function<void(int res, const std::string & key, const std::string & value)> cb);
    // 取项回调中可关闭句柄，自然遍历结束后也需调用此接口释放。
    void list_close(void *handle);

    // 包装对象拥有内部数据库实例，全部公开操作共享其缓存和版本状态。
    kv_db_t *db;
};
