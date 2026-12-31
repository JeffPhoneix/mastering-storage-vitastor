// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "addon.h"

// Initialize the node addon
// Node 加载原生模块时在导出对象上建立客户端及其派生操作入口。
NAN_MODULE_INIT(InitAddon)
{
    // vitastor.Client

    // 把 JS 创建客户端的动作交给负责接入事件循环的原生构造函数。
    v8::Local<v8::FunctionTemplate> tpl = Nan::New<v8::FunctionTemplate>(NodeVitastor::Create);
    // 为客户端实例设置可识别的构造类名。
    tpl->SetClassName(Nan::New("Client").ToLocalChecked());
    // 给每个客户端实例预留一个槽位保存原生包装对象指针。
    tpl->InstanceTemplate()->SetInternalFieldCount(1);

    // 按池号和 inode 读取指定字节区间并回传数据与版本。
    Nan::SetPrototypeMethod(tpl, "read", NodeVitastor::Read);
    // 接受单个或多个写缓冲区及可选版本条件。
    Nan::SetPrototypeMethod(tpl, "write", NodeVitastor::Write);
    // 将指定字节区间的删除请求交给客户端。
    Nan::SetPrototypeMethod(tpl, "delete", NodeVitastor::Delete);
    // 提供等待客户端同步结果的回调入口。
    Nan::SetPrototypeMethod(tpl, "sync", NodeVitastor::Sync);
    // 查询区间分配位图并允许调用者选择是否包含父镜像。
    Nan::SetPrototypeMethod(tpl, "read_bitmap", NodeVitastor::ReadBitmap);
    // 允许 JS 在客户端初始化完成后继续提交业务请求。
    Nan::SetPrototypeMethod(tpl, "on_ready", NodeVitastor::OnReady);
    // 按池查询位图粒度对应的最小 I/O 字节数。
    Nan::SetPrototypeMethod(tpl, "get_min_io_size", NodeVitastor::GetMinIoSize);
    // 按池查询单次原子写对应的数据块字节数。
    Nan::SetPrototypeMethod(tpl, "get_max_atomic_write_size", NodeVitastor::GetMaxAtomicWriteSize);
    // 让调用者查询池对写入立即提交的要求。
    Nan::SetPrototypeMethod(tpl, "get_immediate_commit", NodeVitastor::GetImmediateCommit);
    //Nan::SetPrototypeMethod(tpl, "destroy", NodeVitastor::Destroy);

    // 把配置完成的客户端构造函数发布到模块导出对象。
    Nan::Set(target, Nan::New("Client").ToLocalChecked(), Nan::GetFunction(tpl).ToLocalChecked());

    // vitastor.Image (opened image)

    // 通过已有客户端和镜像名创建带 inode 监听的包装对象。
    tpl = Nan::New<v8::FunctionTemplate>(NodeVitastorImage::Create);
    // 为按名称访问的镜像实例设置类名。
    tpl->SetClassName(Nan::New("Image").ToLocalChecked());
    // 预留原生镜像指针槽，供各方法找回监听状态。
    tpl->InstanceTemplate()->SetInternalFieldCount(1);

    // 读取时从镜像监听中取得目标 inode，省去显式池号。
    Nan::SetPrototypeMethod(tpl, "read", NodeVitastorImage::Read);
    // 允许在名称监听建立前先交入写请求。
    Nan::SetPrototypeMethod(tpl, "write", NodeVitastorImage::Write);
    // 按当前镜像指向的 inode 删除指定区间。
    Nan::SetPrototypeMethod(tpl, "delete", NodeVitastorImage::Delete);
    // 由镜像所属池的立即提交策略决定是否发起同步。
    Nan::SetPrototypeMethod(tpl, "sync", NodeVitastorImage::Sync);
    // 向 JS 提供从监听和池配置组合出的镜像信息。
    Nan::SetPrototypeMethod(tpl, "get_info", NodeVitastorImage::GetInfo);
    // 按镜像当前身份查询分配位图。
    Nan::SetPrototypeMethod(tpl, "read_bitmap", NodeVitastorImage::ReadBitmap);

    // 导出可复用同一客户端的镜像构造函数。
    Nan::Set(target, Nan::New("Image").ToLocalChecked(), Nan::GetFunction(tpl).ToLocalChecked());

    // vitastor.KV

    // 用已有客户端的内部集群连接构造键值数据库包装器。
    tpl = Nan::New<v8::FunctionTemplate>(NodeVitastorKV::Create);
    // 区分键值数据库实例与块设备客户端实例。
    tpl->SetClassName(Nan::New("KV").ToLocalChecked());
    // 为原生数据库包装器保留一个实例指针槽。
    tpl->InstanceTemplate()->SetInternalFieldCount(1);

    // 把数据库绑定到指定池和 inode 并异步报告打开结果。
    Nan::SetPrototypeMethod(tpl, "open", NodeVitastorKV::Open);
    // 允许在已有数据库包装器上更新配置。
    Nan::SetPrototypeMethod(tpl, "set_config", NodeVitastorKV::SetConfig);
    // 提供等待数据库关闭完成的通知入口。
    Nan::SetPrototypeMethod(tpl, "close", NodeVitastorKV::Close);
    // 同步返回数据库记录的下一空闲字节位置。
    Nan::SetPrototypeMethod(tpl, "get_size", NodeVitastorKV::GetSize);
    // 提供普通键查询入口。
    Nan::SetPrototypeMethod(tpl, "get", NodeVitastorKV::Get);
    // 允许读取已有旧缓存以减少重新校验。
    Nan::SetPrototypeMethod(tpl, "get_cached", NodeVitastorKV::GetCached);
    // 注册支持可选旧值比较的键值写入入口。
    Nan::SetPrototypeMethod(tpl, "set", NodeVitastorKV::Set);
    // 注册支持可选旧值比较的键删除入口。
    Nan::SetPrototypeMethod(tpl, "del", NodeVitastorKV::Del);
    // 为按键顺序遍历创建独立游标。
    Nan::SetPrototypeMethod(tpl, "list", NodeVitastorKV::List);

    // 公开键值数据库构造函数供 JS 创建实例。
    Nan::Set(target, Nan::New("KV").ToLocalChecked(), Nan::GetFunction(tpl).ToLocalChecked());

    // 导出负的不存在错误码，枚举结束也使用该值。
    Nan::Set(target, Nan::New("ENOENT").ToLocalChecked(), Nan::New<v8::Int32>(-ENOENT));
    // 让 JS 识别底层读写失败。
    Nan::Set(target, Nan::New("EIO").ToLocalChecked(), Nan::New<v8::Int32>(-EIO));
    // 让调用者识别无效参数或失效游标。
    Nan::Set(target, Nan::New("EINVAL").ToLocalChecked(), Nan::New<v8::Int32>(-EINVAL));
    // 暴露只读目标拒绝修改时的错误码。
    Nan::Set(target, Nan::New("EROFS").ToLocalChecked(), Nan::New<v8::Int32>(-EROFS));
    // 暴露存储空间不足时的错误码。
    Nan::Set(target, Nan::New("ENOSPC").ToLocalChecked(), Nan::New<v8::Int32>(-ENOSPC));
    // 保留操作被中断时的负错误码。
    Nan::Set(target, Nan::New("EINTR").ToLocalChecked(), Nan::New<v8::Int32>(-EINTR));
    // 让数据库调用者识别块内容或结构异常。
    Nan::Set(target, Nan::New("EILSEQ").ToLocalChecked(), Nan::New<v8::Int32>(-EILSEQ));
    // 暴露数据库遇到非有效数据块时使用的错误码。
    Nan::Set(target, Nan::New("ENOTBLK").ToLocalChecked(), Nan::New<v8::Int32>(-ENOTBLK));
    // 让调用者识别底层尚未实现的操作。
    Nan::Set(target, Nan::New("ENOSYS").ToLocalChecked(), Nan::New<v8::Int32>(-ENOSYS));
    // 暴露条件更新冲突等需要重新判断的结果。
    Nan::Set(target, Nan::New("EAGAIN").ToLocalChecked(), Nan::New<v8::Int32>(-EAGAIN));

    // 导出不要求立即提交的策略值。
    Nan::Set(target, Nan::New("IMMEDIATE_NONE").ToLocalChecked(), Nan::New<v8::Int32>(IMMEDIATE_NONE));
    // 导出仅对小写入立即提交的策略值。
    Nan::Set(target, Nan::New("IMMEDIATE_SMALL").ToLocalChecked(), Nan::New<v8::Int32>(IMMEDIATE_SMALL));
    // 导出全部写入立即提交的策略值，镜像同步据此走快速路径。
    Nan::Set(target, Nan::New("IMMEDIATE_ALL").ToLocalChecked(), Nan::New<v8::Int32>(IMMEDIATE_ALL));

    // Listing handle

    // 创建携带数据库和遍历起点的游标构造模板。
    tpl = Nan::New<v8::FunctionTemplate>(NodeVitastorKVListing::Create);
    // 为返回给 JS 的游标实例设置类名。
    tpl->SetClassName(Nan::New("KVListing").ToLocalChecked());
    // 预留指针槽以便后续调用找回游标和回调。
    tpl->InstanceTemplate()->SetInternalFieldCount(1);

    // 每次推进游标并按完成结果交付一个键值对。
    Nan::SetPrototypeMethod(tpl, "next", NodeVitastorKVListing::Next);
    // 允许调用者显式释放遍历句柄和保存的回调。
    Nan::SetPrototypeMethod(tpl, "close", NodeVitastorKVListing::Close);

    // 把游标构造函数公开给模块使用者。
    Nan::Set(target, Nan::New("KVListing").ToLocalChecked(), Nan::GetFunction(tpl).ToLocalChecked());

    // 持久保存构造函数，供数据库的列表方法在初始化结束后创建实例。
    NodeVitastorKV::listing_class.Reset(Nan::GetFunction(tpl).ToLocalChecked());
}

// 把模块名称与初始化入口关联，供 Node 加载原生扩展。
NODE_MODULE(addon, (void*)InitAddon)
