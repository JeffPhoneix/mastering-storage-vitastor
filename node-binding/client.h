// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#ifndef NODE_VITASTOR_CLIENT_H
#define NODE_VITASTOR_CLIENT_H

#include <nan.h>
#include <vitastor_c.h>
#include <vitastor_kv.h>

// 前置声明跨异步调用保存参数、数据视图和回调的请求对象。
class NodeVitastorRequest;

// 把原生集群客户端及事件通知接入 JS 对象生命周期。
class NodeVitastor: public Nan::ObjectWrap
{
public:
    // constructor({ ...config })
    // 接收配置对象，建立客户端和 libuv 监听，失败时同步抛错。
    static NAN_METHOD(Create);
    // read(pool_id, inode, offset, length, callback(err, buffer, version))
    // 按池内编号和字节区间读取，完整成功时交付缓冲区与大整数版本。
    static NAN_METHOD(Read);
    // write(pool_id, inode, offset, buf: Buffer | Buffer[], { version }?, callback(err))
    // 接受单段或多段数据，写入完成前保留原始视图。
    static NAN_METHOD(Write);
    // delete(pool_id, inode, offset, length, { version }?, callback(err))
    // 删除指定字节范围并可附加版本条件。
    static NAN_METHOD(Delete);
    // sync(callback(err))
    // 等待客户端级同步结果并通过单个状态参数通知。
    static NAN_METHOD(Sync);
    // read_bitmap(pool_id, inode, offset, length, with_parents, callback(err, bitmap_buffer))
    // 按字节区间查询分配情况，可选择合并父镜像位图。
    static NAN_METHOD(ReadBitmap);
    // on_ready(callback(err))
    // 客户端就绪时实际调用无参通知函数。
    static NAN_METHOD(OnReady);
    // get_min_io_size(pool_id)
    // 同步返回目标池位图粒度对应的最小 I/O 字节数。
    static NAN_METHOD(GetMinIoSize);
    // get_max_atomic_write_size(pool_id)
    // 同步返回目标池单个数据块覆盖的字节数。
    static NAN_METHOD(GetMaxAtomicWriteSize);
    // get_immediate_commit(pool_id)
    // 返回可与模块立即提交常量比较的池策略。
    static NAN_METHOD(GetImmediateCommit);
//    // destroy()
//    static NAN_METHOD(Destroy);

    // 停止事件监听后释放底层 C 客户端。
    ~NodeVitastor();

private:
    // 持有实际提交集群请求的 C 客户端，创建前为空。
    vitastor_c *c = NULL;
    // 记录 io_uring 通知描述符，负值表示尚未注册。
    int eventfd = -1;
    // 持有接入默认 libuv 循环的监听器，关闭后清空。
    uv_poll_t *poll_watcher = NULL;

    // 只由创建入口分配包装器，资源初始化另行执行。
    NodeVitastor();

    // 收到可读通知后通过监听器找回客户端并推进事件处理。
    static void on_io_readable(uv_poll_t* handle, int status, int revents);
    // 核对读取长度，按结果释放读内存或交给 Node Buffer。
    static void on_read_finish(void *opaque, long retval, uint64_t version);
    // 就绪后通知 JS 并解除等待期间的客户端引用。
    static void on_ready_finish(void *opaque, long retval);
    // 统一检查写、删、同步的返回值并释放请求。
    static void on_write_finish(void *opaque, long retval);
    // 将位图有效位数换算为缓冲区字节数后交付。
    static void on_read_bitmap_finish(void *opaque, long retval, uint8_t *bitmap);

    // 从指定参数位置读取字节区间并分配单段读目标。
    NodeVitastorRequest* get_read_request(const Nan::FunctionCallbackInfo<v8::Value> & info, int argpos);
    // 解析写选项和数据向量，逐项保留原始写视图。
    NodeVitastorRequest* get_write_request(const Nan::FunctionCallbackInfo<v8::Value> & info, int argpos);
    // 解析删除区间和版本条件，失败时返回空请求。
    NodeVitastorRequest* get_delete_request(const Nan::FunctionCallbackInfo<v8::Value> & info, int argpos);

    // 允许镜像共用客户端的参数解析、底层句柄和完成函数。
    friend class NodeVitastorImage;
    // 允许数据库借用客户端内部的集群连接。
    friend class NodeVitastorKV;
    // 允许游标通过父数据库访问共享客户端的事件接口。
    friend class NodeVitastorKVListing;
};

// 将镜像名监听、首次初始化等待队列和块操作绑定为一个实例。
class NodeVitastorImage: public Nan::ObjectWrap
{
public:
    // constructor(node_vitastor, name)
    // 依附已有客户端按名称启动监听，创建返回时监听可能仍未建立。
    static NAN_METHOD(Create);
    // read(offset, length, callback(err, buffer, version))
    // 等待目标编号可用后按字节范围读取镜像。
    static NAN_METHOD(Read);
    // write(offset, buf: Buffer | Buffer[], { version }?, callback(err))
    // 允许在监听建立前保存写数据及版本条件。
    static NAN_METHOD(Write);
    // delete(offset, length, { version }?, callback(err))
    // 按监听指向的镜像执行区间删除。
    static NAN_METHOD(Delete);
    // sync(callback(err))
    // 全部立即提交时可直接通知完成，否则提交客户端同步。
    static NAN_METHOD(Sync);
    // read_bitmap(offset, length, with_parents, callback(err, bitmap_buffer))
    // 读取镜像分配位图，并可选择包含父链。
    static NAN_METHOD(ReadBitmap);
    // get_info(callback({ num, name, size, parent_id?, readonly?, meta?, mod_revision, block_size, bitmap_granularity, immediate_commit }))
    // 通过单个对象交付池号、池内编号、容量及镜像配置。
    static NAN_METHOD(GetInfo);

    // 关闭名称监听并解除对所属客户端的引用。
    ~NodeVitastorImage();

private:
    // 保存执行镜像操作的客户端，镜像存活期间为其增加引用。
    NodeVitastor *cli = NULL;
    // 持有创建 inode 监听所使用的镜像名称。
    std::string name;
    // 首次监听回调填入的句柄，空值使新请求进入等待队列。
    void *watch = NULL;
    // 按到达顺序暂存监听建立前收到的完整请求。
    std::vector<NodeVitastorRequest*> on_init;
    // 预留父对象的持久句柄，当前实现实际通过客户端引用计数保活。
    Nan::Persistent<v8::Object> cliObj;

    // 接收首次监听指针，派发积压请求后解除镜像初始化引用。
    static void on_watch_start(void *opaque, long retval);
    // 根据操作码读取当前 inode，提交 I/O 或直接返回镜像状态。
    void exec_request(NodeVitastorRequest *req);
    // 检查监听是否已建立，选择保存请求或立即派发。
    void exec_or_wait(NodeVitastorRequest *req);
};

// 把共享集群连接上的键值数据库包装成 JS 实例。
class NodeVitastorKV: public Nan::ObjectWrap
{
public:
    // constructor(node_vitastor)
    // 借用已有客户端创建数据库接口，具体 inode 在打开时指定。
    static NAN_METHOD(Create);
    // open(pool_id, inode_num, { ...config }, callback(err))
    // 按池号和编号打开数据库，完成时报告空值或整数错误码。
    static NAN_METHOD(Open);
    // set_config({ ...config })
    // 将调用者传入的配置项同步更新到数据库。
    static NAN_METHOD(SetConfig);
    // close(callback())
    // 数据库关闭完成后以无参回调通知调用者。
    static NAN_METHOD(Close);
    // get_size()
    // 返回数据库下一空闲位置，超出安全整数范围时使用大整数。
    static NAN_METHOD(GetSize);
    // get(key, callback(err, value))
    // 按常规校验策略读取字符串键对应的值。
    static NAN_METHOD(Get);
    // get_cached(key, callback(err, value))
    // 允许底层使用旧缓存，应由调用者判断是否接受旧值。
    static NAN_METHOD(GetCached);
    // set(key, value, callback(err), cas_compare(old_value)?)
    // 写入字符串键值，可另传同步判断旧值的比较函数。
    static NAN_METHOD(Set);
    // del(key, callback(err), cas_compare(old_value)?)
    // 删除键前可通过比较函数决定是否允许修改。
    static NAN_METHOD(Del);
    // list(start_key?)
    // 创建遍历对象，当前实现从第二个实参读取可选起始键。
    static NAN_METHOD(List);

    // 释放数据库包装器后归还共享客户端引用。
    ~NodeVitastorKV();

    // 持久保存原生模块注册的游标构造函数，供列表方法实例化。
    static Nan::Persistent<v8::Function> listing_class;

private:
    // 持有数据库借用的集群客户端，数据库析构时解除引用。
    NodeVitastor *cli = NULL;
    // 指向本实例拥有的键值数据库包装器，初始尚未分配。
    vitastorkv_dbw_t *dbw = NULL;

    // 共用键转换和结果回调，布尔参数控制是否允许旧缓存。
    static void get_impl(const Nan::FunctionCallbackInfo<v8::Value> & info, bool allow_cache);

    // 允许遍历对象调用数据库内部的游标接口及客户端。
    friend class NodeVitastorKVListing;
};

// 把底层有状态的键遍历句柄和可复用 JS 回调绑定在一起。
class NodeVitastorKVListing: public Nan::ObjectWrap
{
public:
    // constructor(node_vitastor_kv, start_key?)
    // 以父数据库和可选字符串起点创建遍历，未打开时句柄可能为空。
    static NAN_METHOD(Create);
    // next(callback(err, key, value)?)
    // 推进一个键值对，可传新函数替换此前保存的回调。
    static NAN_METHOD(Next);
    // close()
    // 关闭底层遍历并清理当前保存的回调。
    static NAN_METHOD(Close);

    // 补做尚未完成的游标清理并解除父数据库引用。
    ~NodeVitastorKVListing();

private:
    // 指向拥有遍历状态的数据库，游标存活期间持有其引用。
    NodeVitastorKV *kv = NULL;
    // 保存底层遍历位置，未能创建或关闭后为空。
    void *handle = NULL;
    // 保存下次可复用的迭代请求，执行回调期间暂时移出。
    NodeVitastorRequest *iter = NULL;
};

#endif
