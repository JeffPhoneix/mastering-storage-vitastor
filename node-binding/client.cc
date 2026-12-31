// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "addon.h"

#include <deque>

// 标记待派发请求需要读取数据和版本。
#define NODE_VITASTOR_READ 1
// 标记待派发请求携带写入数据段。
#define NODE_VITASTOR_WRITE 2
// 标记只需提交删除区间和版本条件的请求。
#define NODE_VITASTOR_DELETE 3
// 标记按池提交策略决定是否同步的请求。
#define NODE_VITASTOR_SYNC 4
// 标记需要查询分配位图的请求。
#define NODE_VITASTOR_READ_BITMAP 5
// 标记只读取镜像监听信息的请求。
#define NODE_VITASTOR_GET_INFO 6

// 仅在依赖头未提供 inode 编解码宏时补充本地定义。
#ifndef INODE_POOL
// 从完整 inode 的高位提取所属池号。
#define INODE_POOL(inode) (uint32_t)((inode) >> (64 - POOL_ID_BITS))
// 屏蔽池号高位以取得池内 inode 编号。
#define INODE_NO_POOL(inode) (uint64_t)((inode) & (((uint64_t)1 << (64-POOL_ID_BITS)) - 1))
// 先去掉原编号的池位，再写入指定池号。
#define INODE_WITH_POOL(pool_id, inode) (((uint64_t)(pool_id) << (64-POOL_ID_BITS)) | INODE_NO_POOL(inode))
#endif

// 用一个 NAN 异步资源串起请求参数、缓冲区寿命和 JS 完成回调。
class NodeVitastorRequest: public Nan::AsyncResource
{
public:
    // 为每次请求建立独立的异步回调上下文。
    NodeVitastorRequest(NodeVitastor *cli, const v8::Local<v8::Function> & cb): Nan::AsyncResource("NodeVitastorRequest")
    {
        // 记录完成时需要解除引用的客户端。
        this->cli = cli;
        // 持久保存 JS 函数，使其在当前调用栈退出后仍可调用。
        callback.Reset(cb);
    }
    // 请求结束或参数校验失败时统一撤销持久引用。
    ~NodeVitastorRequest()
    {
        // 释放完成函数的持久句柄。
        callback.Reset();
        // 解除单段写入对原缓冲区的引用。
        buffer_ref.Reset();
        // 逐个清理数组写入时已经保存的视图引用。
        for (auto & ref: buffer_refs)
            // 允许对应视图在没有其他引用后被回收。
            ref.Reset();
    }

    // 单段读写描述符保存数据起始地址和字节长度。
    iovec iov;
    // 多段写入按 JS 数组顺序保存各段地址与长度。
    std::vector<iovec> iov_list;
    // 指向提交请求的客户端，引用计数由提交和完成路径配对维护。
    NodeVitastor *cli = NULL;
    // 镜像入口在排队前记录所属镜像指针。
    NodeVitastorImage *img = NULL;
    // 镜像派发器按操作码选择提交方式，初始零值尚未指定操作。
    int op = 0;
    // 偏移和长度以字节计，版本零值表示未指定版本条件。
    uint64_t offset = 0, len = 0, version = 0;
    // 位图查询默认只看当前镜像，置真后查询父链。
    bool with_parents = false;
    // 保留最终交付结果的 JS 函数。
    Nan::Persistent<v8::Function> callback;
    // 单段写入期间持有提供数据地址的 JS 视图。
    Nan::Persistent<v8::Value> buffer_ref;
    // Root each element of a Buffer[] write: the JS array itself is mutable
    // 逐项保留原始视图，调用者替换数组元素也不会撤掉这些引用。
    std::deque<Nan::Persistent<v8::Value>> buffer_refs;
};

// 统一把 JS 传入的编号、字节位置和版本转换为无符号 64 位整数。
static uint64_t get_ui64(const v8::Local<v8::Value> & val)
{
    // 大整数走 V8 的整数接口以绕开浮点数精度限制。
    if (val->IsBigInt())
        // 直接取大整数的低 64 位，此处未检查是否无损。
        return val->ToBigInt(Nan::GetCurrentContext()).ToLocalChecked()->Uint64Value();
    // 其他值先按有符号整数转换，再作为无符号结果返回。
    return Nan::To<int64_t>(val).FromJust();
}

// 在保存异步回调前确认参数可调用。
static bool check_callback(const v8::Local<v8::Value> & val)
{
    // 缺失或非函数参数都不能作为完成通知入口。
    if (!val->IsFunction())
    {
        // 同步向 JS 报告回调类型错误。
        Nan::ThrowError("callback must be a function");
        // 阻止调用者继续创建或提交请求。
        return false;
    }
    // 通过检查后才可把值作为函数持久保存。
    return true;
}

//////////////////////////////////////////////////
// NodeVitastor
//////////////////////////////////////////////////

// 先建立空的原生包装对象，具体客户端资源由创建入口填充。
NodeVitastor::NodeVitastor(): Nan::ObjectWrap()
{
    TRACE("NodeVitastor: constructor");
}

// 销毁客户端时先解除事件监听，再释放 C 层资源。
NodeVitastor::~NodeVitastor()
{
    TRACE("NodeVitastor: destructor");
    // 只有已保存的监听器才需要走 libuv 关闭流程。
    if (poll_watcher)
    {
        // 停止接收可能再次访问客户端的可读通知。
        uv_poll_stop(poll_watcher);
        // 将监听器交给 libuv 异步关闭。
        uv_close((uv_handle_t*)poll_watcher, [](uv_handle_t *handle)
        {
            // 等关闭回调到达后再释放监听器内存。
            delete (uv_poll_t*)handle;
        });
        // 清空已移交关闭的监听器指针。
        poll_watcher = NULL;
    }
    // 释放 C 客户端及其拥有的底层资源。
    vitastor_c_destroy(c);
    // 清除失效的客户端地址。
    c = NULL;
}

// 从 JS 配置建立 io_uring 客户端并接入默认 libuv 事件循环。
NAN_METHOD(NodeVitastor::Create)
{
    TRACE("NodeVitastor::Create");
    // 要求首个参数存在且为可以枚举属性的对象。
    if (info.Length() < 1 || !info[0]->IsObject())
    {
        // 配置无效时同步抛错，不分配客户端资源。
        Nan::ThrowError("Client({ ...config }) expects a configuration object");
        return;
    }
    // 取得待转换的 JS 配置对象。
    v8::Local<v8::Object> jsParams = info[0].As<v8::Object>();
    // 只枚举配置对象自身的属性名称。
    v8::Local<v8::Array> keys = Nan::GetOwnPropertyNames(jsParams).ToLocalChecked();
    // 用字符串容器保留传给 C 接口的键和值。
    std::vector<std::string> cfg;
    // 逐项展开配置，使每个键后面紧跟对应值。
    for (uint32_t i = 0; i < keys->Length(); i++)
    {
        // 取出本轮要转换的配置名。
        auto key = Nan::Get(keys, i).ToLocalChecked();
        // 按 UTF-8 保存配置键。
        cfg.push_back(std::string(*Nan::Utf8String(key)));
        // 读取对应属性并把值转换为 UTF-8 字符串。
        cfg.push_back(std::string(*Nan::Utf8String(Nan::Get(jsParams, key).ToLocalChecked())));
    }

    // 为 C 接口准备与字符串总数相同的指针数组。
    const char **c_cfg = new const char*[cfg.size()];
    // 等字符串容器填充完毕后再依次取得内部地址。
    for (size_t i = 0; i < cfg.size(); i++)
    {
        // 指针借用配置字符串的存储，创建调用期间保持有效。
        c_cfg[i] = cfg[i].c_str();
    }
    // 分配尚未绑定 JS 实例的客户端包装器。
    NodeVitastor* cli = new NodeVitastor();
    // 按字符串总数传入交替键值对并创建 io_uring 客户端。
    cli->c = vitastor_c_create_uring_json(c_cfg, cfg.size());
    // 创建调用返回后即可释放临时指针数组。
    delete[] c_cfg;
    // 空句柄表示底层客户端初始化未成功。
    if (!cli->c)
    {
        // 销毁尚未发布给 JS 的包装器。
        delete cli;
        // 向构造调用者报告 io_uring 初始化失败。
        Nan::ThrowError("failed to initialize io_uring (old kernel or insufficient ulimit -l?)");
        return;
    }

    // 让 io_uring 通过 eventfd 向外部事件循环发出通知。
    int res = vitastor_c_uring_register_eventfd(cli->c);
    // 注册返回非负描述符时才可以建立 libuv 监听。
    if (res >= 0)
    {
        // 保存事件描述符供轮询初始化使用。
        cli->eventfd = res;
        // 为跨事件循环调用的监听器分配独立存储。
        cli->poll_watcher = new uv_poll_t();
        // 把客户端地址留给可读回调恢复调用上下文。
        cli->poll_watcher->data = cli;
        // 在默认循环上把监听器关联到 io_uring 的事件描述符。
        res = uv_poll_init(uv_default_loop(), cli->poll_watcher, cli->eventfd);
        // 只有监听器初始化成功后才能开始监听。
        if (res >= 0)
        {
            // 订阅可读通知，由回调驱动底层事件处理。
            res = uv_poll_start(cli->poll_watcher, UV_READABLE, on_io_readable);
            // 启动失败时监听器已经初始化，必须经 libuv 关闭。
            if (res < 0)
            {
                // 异步关闭启动失败的监听器，避免提前回收其存储。
                uv_close((uv_handle_t*)cli->poll_watcher, [](uv_handle_t *handle)
                {
                    // 关闭完成后释放已初始化的监听器。
                    delete (uv_poll_t*)handle;
                });
                // 让后续客户端析构跳过已安排关闭的监听器。
                cli->poll_watcher = NULL;
            }
        }
        // 初始化失败的监听器没有进入正常启动流程。
        else
        {
            // 直接回收未初始化成功的监听器存储。
            delete cli->poll_watcher;
            // 防止统一失败清理再次操作该地址。
            cli->poll_watcher = NULL;
        }
        // 仅在监听启动成功时主动推进首轮事件。
        if (res >= 0)
            // 模拟一次可读通知，使初始化工作无需等待下一次唤醒。
            on_io_readable(cli->poll_watcher, 0, UV_READABLE);
    }
    // 描述符注册、监听初始化或启动失败都汇入这里。
    if (res < 0)
    {
        ERRORF("NodeVitastor: failed to create and register io_uring eventfd in libuv: %s", strerror(-res));
        // 释放已创建但无法接入事件循环的 C 客户端。
        vitastor_c_destroy(cli->c);
        // 避免包装器析构时再次销毁同一客户端。
        cli->c = NULL;
        // 回收尚未交给 JS 的原生对象。
        delete cli;
        // 让 JS 构造调用同步获知事件接入失败。
        Nan::ThrowError("failed to create and register io_uring eventfd");
        return;
    }

    // 监听就绪后才把原生客户端关联到 JS 实例。
    cli->Wrap(info.This());
    // 返回可提交请求的客户端对象，集群就绪另由回调通知。
    info.GetReturnValue().Set(info.This());
}

// 接收 libuv 通知并把执行权交还客户端事件循环。
void NodeVitastor::on_io_readable(uv_poll_t* handle, int status, int revents)
{
    TRACEF("NodeVitastor::on_io_readable status/revents %d %d", status, revents);
    // 只按可读标志推进事件，状态参数未单独转成业务错误。
    if (revents & UV_READABLE)
    {
        // 从监听器附带的数据恢复客户端包装器。
        NodeVitastor* self = (NodeVitastor*)handle->data;
        // 运行一轮底层事件处理，期间可能触发多个请求完成回调。
        vitastor_c_uring_handle_events(self->c);
    }
}

// 按不同入口给出的参数起点构造单段读请求。
NodeVitastorRequest* NodeVitastor::get_read_request(const Nan::FunctionCallbackInfo<v8::Value> & info, int argpos)
{
    // 偏移和长度之后必须提供接收读结果的函数。
    if (!check_callback(info[argpos+2]))
        // 回调校验已抛出异常，调用方无需再提交读取。
        return NULL;
    // 取得读区间起始字节位置。
    uint64_t offset = get_ui64(info[argpos+0]);
    // 取得预期返回的字节总数。
    uint64_t len = get_ui64(info[argpos+1]);
    // 为底层直接填充读取结果分配连续内存。
    uint8_t *buf = (uint8_t*)malloc(len);
    // 没有得到可用内存时不能建立读描述符。
    if (!buf)
    {
        // 向 JS 同步报告分配失败。
        Nan::ThrowError("failed to allocate memory");
        // 返回空请求，使上层跳过引用计数和提交。
        return NULL;
    }

    // 保留读完成回调并关联发起读取的客户端。
    auto req = new NodeVitastorRequest(this, info[argpos+2].As<v8::Function>());

    // 保存目标偏移供直接提交或镜像延后派发。
    req->offset = offset;
    // 记录预期字节数供完成时校验。
    req->len = len;
    // 把分配的内存作为唯一的读目标段。
    req->iov = { .iov_base = buf, .iov_len = len };

    // 把请求所有权交给提交者，读内存在完成路径处理。
    return req;
}

// read(pool, inode, offset, length, callback(err, buffer, version))
// 按显式池号和 inode 提交一次异步读取。
NAN_METHOD(NodeVitastor::Read)
{
    TRACE("NodeVitastor::Read");
    // 至少需要池号、编号、偏移、长度及完成函数。
    if (info.Length() < 5)
    {
        // 缺少参数时直接报错，避免分配无处交付的读缓冲区。
        Nan::ThrowError("Not enough arguments to read(pool, inode, offset, length, callback(err, buffer, version))");
        return;
    }

    // 从 JS 接收者取得实际执行读取的原生客户端。
    NodeVitastor* self = Nan::ObjectWrap::Unwrap<NodeVitastor>(info.This());

    // 取出将放入完整 inode 高位的池号。
    uint64_t pool = get_ui64(info[0]);
    // 取出调用者提供的池内编号。
    uint64_t inode = get_ui64(info[1]);

    // 跳过池号和编号，从第三个参数开始解析读区间。
    auto req = self->get_read_request(info, 2);
    // 校验或分配失败时保留已有异常并停止提交。
    if (!req)
        return;

    // 让客户端在读回调结束前保持存活。
    self->Ref();
    // 把池号高位与传入编号直接按位合并，提交单段读取并带回请求指针。
    vitastor_c_read(self->c, ((pool << (64-POOL_ID_BITS)) | inode), req->offset, req->len, &req->iov, 1, on_read_finish, req);
// 未声明版本或 API 低于 5 时需要额外推进事件。
#if !defined VITASTOR_C_API_VERSION || VITASTOR_C_API_VERSION < 5
    // 驱动旧版接口刚交入的读操作。
    vitastor_c_uring_handle_events(self->c);
#endif
}

// 解析可选版本和单段或多段写数据，并保存异步期间需要的视图。
NodeVitastorRequest* NodeVitastor::get_write_request(const Nan::FunctionCallbackInfo<v8::Value> & info, int argpos)
{
    // 写入位置按字节计算。
    uint64_t offset = get_ui64(info[argpos+0]);
    // 先保存数据参数，后续移动参数起点只为定位回调。
    const auto & bufarg = info[argpos+1];
    // 没有版本选项时默认提交零版本条件。
    uint64_t version = 0;
    // 只有非函数对象才占用可选配置位置，直接传回调时不移动下标。
    if (!info[argpos+2].IsEmpty() &&
        !info[argpos+2]->IsFunction() &&
        info[argpos+2]->IsObject())
    {
        // 构造读取版本条件所需的属性名。
        auto key = Nan::New<v8::String>("version").ToLocalChecked();
        // 把回调前的对象当作写选项。
        auto params = info[argpos+2].As<v8::Object>();
        // 取得调用者提供的版本属性值。
        auto versionObj = Nan::Get(params, key).ToLocalChecked();
        // 检查的是 V8 句柄是否为空，未另外判断属性值是否为 undefined。
        if (!versionObj.IsEmpty())
            // 把版本条件转换为底层使用的 64 位值。
            version = get_ui64(versionObj);
        // 跳过选项对象，使后续下标指向真正的完成函数。
        argpos++;
    }

    // 在持有任何写缓冲区前检查完成函数。
    if (!check_callback(info[argpos+2]))
        // 无有效回调时不创建写请求。
        return NULL;
    // 让请求保存最终通知函数，独立于原始参数列表。
    auto req = new NodeVitastorRequest(this, info[argpos+2].As<v8::Function>());

    // 记录目标字节偏移供稍后提交。
    req->offset = offset;
    // 把可选版本交给底层执行条件写。
    req->version = version;

    // 数组参数按分散数据段处理，不拼接为新缓冲区。
    if (bufarg->IsArray())
    {
        // 取得可按下标遍历的 JS 数组。
        auto buffers = bufarg.As<v8::Array>();
        // 多段写入的总字节数从零开始累计。
        req->len = 0;
        // 按调用者给出的顺序逐段构建写入向量。
        for (uint32_t i = 0; i < buffers->Length(); i++)
        {
            // 取得当前数组元素，后续持久引用直接指向该元素。
            auto buffer_obj = Nan::Get(buffers, i).ToLocalChecked();
            // 每个元素都必须是数组缓冲区视图。
            if (!buffer_obj->IsArrayBufferView())
            {
                // 释放请求及此前已保留的所有合法元素引用。
                delete req;
                // 同步报告数组中存在不能作为写数据的元素。
                Nan::ThrowError("write buffer array must contain only Buffers");
                // 拒绝提交仅解析成功的前半段数据。
                return NULL;
            }
            // 为当前视图单独创建持久句柄。
            req->buffer_refs.emplace_back();
            // 即使原数组随后被清空，底层借用的数据地址仍有对象持有。
            req->buffer_refs.back().Reset(buffer_obj);
            // 借用当前视图的数据起始地址，不复制内容。
            char *buf = node::Buffer::Data(buffer_obj);
            // 取得本段实际占用的字节数。
            uint64_t len = node::Buffer::Length(buffer_obj);
            // 按原顺序把地址和长度追加到写入向量。
            req->iov_list.push_back({ .iov_base = buf, .iov_len = len });
            // 把本段长度计入完成时需核对的总字节数。
            req->len += len;
        }
    }
    // 非数组参数走单段写入路径。
    else
    {
        // 单段数据同样必须是数组缓冲区视图。
        if (!bufarg->IsArrayBufferView())
        {
            // 撤销已经保存的异步回调。
            delete req;
            // 同步报告写数据类型不符合要求。
            Nan::ThrowError("write buffer must be a Buffer or an array of Buffers");
            // 不向底层传递无效数据地址。
            return NULL;
        }
        // 持有单个视图直到写请求结束。
        req->buffer_ref.Reset(bufarg);
        // 直接借用视图对应的写入地址。
        char *buf = node::Buffer::Data(bufarg);
        // 按视图长度确定本次写入字节数。
        uint64_t len = node::Buffer::Length(bufarg);
        // 填充单段写入描述符供 C 接口读取。
        req->iov = { .iov_base = buf, .iov_len = len };
        // 保存与描述符一致的预期完成长度。
        req->len = len;
    }

    // 返回已经持有数据视图和回调的写请求。
    return req;
}

// write(pool, inode, offset, buf: Buffer | Buffer[], { version }?, callback(err))
// 直接向指定池和 inode 发出带可选版本的写入。
NAN_METHOD(NodeVitastor::Write)
{
    TRACE("NodeVitastor::Write");
    // 最低参数数目按省略版本选项的形式检查。
    if (info.Length() < 5)
    {
        // 参数不足时在取得数据地址前同步抛错。
        Nan::ThrowError("Not enough arguments to write(pool, inode, offset, buf: Buffer | Buffer[], { version }?, callback(err))");
        return;
    }

    // 找回负责接收写入的原生客户端。
    NodeVitastor* self = Nan::ObjectWrap::Unwrap<NodeVitastor>(info.This());

    // 读取完整 inode 的池号部分。
    uint64_t pool = get_ui64(info[0]);
    // 读取将与池号直接合并的编号。
    uint64_t inode = get_ui64(info[1]);

    // 从第三个参数解析偏移、数据、可选版本和完成函数。
    auto req = self->get_write_request(info, 2);
    // 数据或回调无效时停止，不增加客户端引用。
    if (!req)
        return;

    // 在交出写缓冲区地址前保留客户端。
    self->Ref();
    // 提交目标、字节范围和版本条件，完成结果交给共用写回调。
    vitastor_c_write(self->c, ((pool << (64-POOL_ID_BITS)) | inode), req->offset, req->len, req->version,
        // 有向量项时传数组首地址，否则选用单段描述符，空数组也落入后者。
        req->iov_list.size() ? req->iov_list.data() : &req->iov,
        // 向量非空时传实际段数，否则按一段提交。
        req->iov_list.size() ? req->iov_list.size() : 1,
        // 让完成函数取得保存所有写视图的原请求。
        on_write_finish, req);
// 旧版 C API 提交后需要绑定层主动推进。
#if !defined VITASTOR_C_API_VERSION || VITASTOR_C_API_VERSION < 5
    // 使旧接口的写请求进入底层事件处理。
    vitastor_c_uring_handle_events(self->c);
#endif
}

// 为客户端与镜像入口统一解析删除范围和版本条件。
NodeVitastorRequest* NodeVitastor::get_delete_request(const Nan::FunctionCallbackInfo<v8::Value> & info, int argpos)
{
    // 取得需要删除的起始字节位置。
    uint64_t offset = get_ui64(info[argpos+0]);
    // 记录需要删除的区间字节数。
    uint64_t len = get_ui64(info[argpos+1]);
    // 省略版本时按零条件提交。
    uint64_t version = 0;
    // 只有回调前出现非函数对象时才解析删除选项。
    if (!info[argpos+2].IsEmpty() &&
        !info[argpos+2]->IsFunction() &&
        info[argpos+2]->IsObject())
    {
        // 准备读取删除的版本约束。
        auto key = Nan::New<v8::String>("version").ToLocalChecked();
        // 取得位于区间参数之后的选项对象。
        auto params = info[argpos+2].As<v8::Object>();
        // 从选项读取版本属性。
        auto versionObj = Nan::Get(params, key).ToLocalChecked();
        // 仅检查返回句柄是否为空，未单独验证属性存在。
        if (!versionObj.IsEmpty())
            // 把删除版本转换为底层整数。
            version = get_ui64(versionObj);
        // 把回调下标移过可选配置。
        argpos++;
    }

    // 确认最终参数可以接收删除结果。
    if (!check_callback(info[argpos+2]))
        // 回调无效时由上层直接结束。
        return NULL;
    // 创建只携带范围、版本和回调的删除请求。
    auto req = new NodeVitastorRequest(this, info[argpos+2].As<v8::Function>());

    // 保留删除起点以支持等待镜像初始化。
    req->offset = offset;
    // 保存删除长度供完成路径比较。
    req->len = len;
    // 让底层按传入版本执行删除。
    req->version = version;

    // 返回已解析的区间请求，无需准备数据缓冲区。
    return req;
}

// delete(pool, inode, offset, length, { version }?, callback(err))
// 对明确指定的 inode 发起异步区间删除。
NAN_METHOD(NodeVitastor::Delete)
{
    TRACE("NodeVitastor::Delete");
    // 允许省略版本选项，但仍需完整区间和回调。
    if (info.Length() < 5)
    {
        // 缺少必需参数时拒绝发起删除。
        Nan::ThrowError("Not enough arguments to delete(pool, inode, offset, length, { version }?, callback(err))");
        return;
    }

    // 取得提交删除操作的客户端。
    NodeVitastor* self = Nan::ObjectWrap::Unwrap<NodeVitastor>(info.This());

    // 读取目标池号。
    uint64_t pool = get_ui64(info[0]);
    // 读取目标池内编号。
    uint64_t inode = get_ui64(info[1]);

    // 跳过目标身份后解析删除范围与可选版本。
    auto req = self->get_delete_request(info, 2);
    // 请求解析失败时不提交部分参数。
    if (!req)
        return;

    // 保留客户端直至删除完成通知返回。
    self->Ref();
    // 将完整 inode、字节区间和版本条件交给 C 层。
    vitastor_c_delete(self->c, ((pool << (64-POOL_ID_BITS)) | inode), req->offset, req->len, req->version,
        // 删除与写入共用返回长度检查和引用释放路径。
        on_write_finish, req);
// 旧版接口需要额外驱动本次删除。
#if !defined VITASTOR_C_API_VERSION || VITASTOR_C_API_VERSION < 5
    // 推进旧客户端的事件循环使删除开始执行。
    vitastor_c_uring_handle_events(self->c);
#endif
}

// sync(callback(err))
// 提交客户端级同步请求并等待底层完成通知。
NAN_METHOD(NodeVitastor::Sync)
{
    TRACE("NodeVitastor::Sync");
    // 同步没有数据参数，但必须提供完成函数。
    if (info.Length() < 1)
    {
        // 缺少通知入口时同步抛错。
        Nan::ThrowError("Not enough arguments to sync(callback(err))");
        return;
    }
    // 拒绝不能调用的同步完成参数。
    if (!check_callback(info[0]))
        return;

    // 取得需要同步的原生客户端。
    NodeVitastor* self = Nan::ObjectWrap::Unwrap<NodeVitastor>(info.This());

    // 用默认零长度请求承接同步结果。
    auto req = new NodeVitastorRequest(self, info[0].As<v8::Function>());

    // 在同步完成前保持客户端存活。
    self->Ref();
    // 将同步交给底层并复用写完成函数处理零返回值。
    vitastor_c_sync(self->c, on_write_finish, req);
// 仅兼容旧版接口时额外推进同步。
#if !defined VITASTOR_C_API_VERSION || VITASTOR_C_API_VERSION < 5
    // 运行旧客户端事件循环以启动同步工作。
    vitastor_c_uring_handle_events(self->c);
#endif
}

// read_bitmap(pool, inode, offset, length, with_parents, callback(err, bitmap_buffer))
// 查询目标字节区间的分配位图，可选合并父链信息。
NAN_METHOD(NodeVitastor::ReadBitmap)
{
    TRACE("NodeVitastor::ReadBitmap");
    // 位图入口还要求明确给出父链开关和回调。
    if (info.Length() < 6)
    {
        // 参数不足时不发起位图查询。
        Nan::ThrowError("Not enough arguments to read_bitmap(pool, inode, offset, length, with_parents, callback(err, bitmap_buffer))");
        return;
    }
    // 第六个参数必须能接收位图或错误。
    if (!check_callback(info[5]))
        return;

    // 找回持有目标池配置的客户端。
    NodeVitastor* self = Nan::ObjectWrap::Unwrap<NodeVitastor>(info.This());

    // 读取目标池号用于组装完整编号。
    uint64_t pool = get_ui64(info[0]);
    // 读取查询位图的池内 inode 编号。
    uint64_t inode = get_ui64(info[1]);
    // 位图覆盖范围从该字节偏移开始。
    uint64_t offset = get_ui64(info[2]);
    // 查询长度仍按数据字节计，结果另按位数换算。
    uint64_t len = get_ui64(info[3]);
    // 真值让 C 层选择包含父链的位图操作。
    bool with_parents = Nan::To<bool>(info[4]).FromJust();

    // 保存位图交付函数，结果内存由底层产生。
    auto req = new NodeVitastorRequest(self, info[5].As<v8::Function>());
    // 持有客户端直至位图回调处理完毕。
    self->Ref();
    // 提交完整 inode、字节范围和父链选择，并传递请求上下文。
    vitastor_c_read_bitmap(self->c, ((pool << (64-POOL_ID_BITS)) | inode), offset, len, with_parents, on_read_bitmap_finish, req);
// 旧版 C API 需要绑定层额外推动查询。
#if !defined VITASTOR_C_API_VERSION || VITASTOR_C_API_VERSION < 5
    // 推进事件循环以处理已提交的位图请求。
    vitastor_c_uring_handle_events(self->c);
#endif
}

// 把底层返回值转换为 JS 回调的单个状态参数。
static void on_error(NodeVitastorRequest *req, Nan::Callback & nanCallback, long retval)
{
    // Legal errors: EINVAL, EIO, EROFS, ENOSPC, EINTR, ENOENT
    // 错误路径只交付状态，不附带数据或版本。
    v8::Local<v8::Value> args[1];
    // 返回值为零时按成功状态编码。
    if (!retval)
        // 即使因长度不符进入这里，零值仍会转成 null。
        args[0] = Nan::Null();
    // 其他返回值保留其数值和符号。
    else
        // 把负错误码或非零异常长度转换成 JS 有符号整数。
        args[0] = Nan::New<v8::Int32>((int32_t)retval);
    // 在原请求的异步上下文中通知调用者。
    nanCallback.Call(1, args, req);
}

// on_ready(callback(err))
// 把客户端就绪通知桥接到 JS 回调。
NAN_METHOD(NodeVitastor::OnReady)
{
    TRACE("NodeVitastor::OnReady");
    // 必须提供接收初始化完成信号的参数。
    if (info.Length() < 1)
    {
        // 缺少回调时不登记就绪等待。
        Nan::ThrowError("Not enough arguments to on_ready(callback(err))");
        return;
    }
    // 确保提供的就绪通知入口可调用。
    if (!check_callback(info[0]))
        return;
    // 取得需要等待初始化的客户端。
    NodeVitastor* self = Nan::ObjectWrap::Unwrap<NodeVitastor>(info.This());
    // 保存等待期间仍需存在的 JS 函数。
    auto req = new NodeVitastorRequest(self, info[0].As<v8::Function>());
    // 防止客户端在就绪通知之前被回收。
    self->Ref();
    // 向 C 层登记一次就绪回调并带上原始请求。
    vitastor_c_on_ready(self->c, on_ready_finish, req);
// 旧版接口登记后需主动推进初始化。
#if !defined VITASTOR_C_API_VERSION || VITASTOR_C_API_VERSION < 5
    // 让旧版客户端处理当前可执行的就绪工作。
    vitastor_c_uring_handle_events(self->c);
#endif
}

// 客户端报告就绪后调用 JS 并回收等待请求。
void NodeVitastor::on_ready_finish(void *opaque, long retval)
{
    TRACE("NodeVitastor::on_ready_finish");
    // 从 C 层原样带回的指针恢复等待上下文。
    auto req = (NodeVitastorRequest*)opaque;
    // 保留待解除引用的客户端地址。
    auto self = req->cli;
    // 限定本次就绪通知创建的 V8 局部句柄寿命。
    Nan::HandleScope scope;
    // 从持久句柄恢复调用者的就绪函数。
    Nan::Callback nanCallback(Nan::New(req->callback));
    // 实际以零个参数通知就绪，未向 JS 转发返回值。
    nanCallback.Call(0, NULL, req);
    // 就绪函数返回后解除登记时增加的引用。
    self->Unref();
    // 销毁一次性等待请求和回调句柄。
    delete req;
}

// get_min_io_size(pool_id)
// 从目标池的位图粒度取得最小 I/O 字节数。
NAN_METHOD(NodeVitastor::GetMinIoSize)
{
    TRACE("NodeVitastor::GetMinIoSize");
    // 没有池号就无法定位粒度配置。
    if (info.Length() < 1)
    {
        // 缺少池号时同步报告调用错误。
        Nan::ThrowError("Not enough arguments to get_min_io_size(pool_id)");
        return;
    }
    // 取得保存集群池配置的客户端。
    NodeVitastor* self = Nan::ObjectWrap::Unwrap<NodeVitastor>(info.This());
    // 把 JS 池号转换为用于编码 inode 的整数。
    uint64_t pool = get_ui64(info[0]);
    // 用池内编号一构造查询标识，池配置不存在时底层返回零。
    info.GetReturnValue().Set(Nan::New<v8::Number>(vitastor_c_inode_get_bitmap_granularity(self->c, INODE_WITH_POOL(pool, 1))));
}

// get_max_atomic_write_size(pool_id)
// 查询池内一次原子写可覆盖的数据块字节数。
NAN_METHOD(NodeVitastor::GetMaxAtomicWriteSize)
{
    TRACE("NodeVitastor::GetMaxAtomicWriteSize");
    // 要求调用者指出目标池。
    if (info.Length() < 1)
    {
        // 池号缺失时不查询块大小。
        Nan::ThrowError("Not enough arguments to get_max_atomic_write_size(pool_id)");
        return;
    }
    // 找回访问池布局配置的客户端。
    NodeVitastor* self = Nan::ObjectWrap::Unwrap<NodeVitastor>(info.This());
    // 读取待查询的池编号。
    uint64_t pool = get_ui64(info[0]);
    // 用合成 inode 查询数据块大小，纠删码池会计入数据分片数。
    info.GetReturnValue().Set(Nan::New<v8::Number>(vitastor_c_inode_get_block_size(self->c, INODE_WITH_POOL(pool, 1))));
}

// get_immediate_commit(pool_id)
// 向 JS 同步返回指定池的立即提交策略。
NAN_METHOD(NodeVitastor::GetImmediateCommit)
{
    TRACE("NodeVitastor::GetImmediateCommit");
    // 缺少池编号时无法确定目标策略。
    if (info.Length() < 1)
    {
        // 同步抛出缺少查询参数的异常。
        Nan::ThrowError("Not enough arguments to get_immediate_commit(pool_id)");
        return;
    }
    // 取得维护池配置的客户端。
    NodeVitastor* self = Nan::ObjectWrap::Unwrap<NodeVitastor>(info.This());
    // 解析需要查询的池号。
    uint64_t pool = get_ui64(info[0]);
    // 按合成 inode 查找池策略，底层找不到池时也返回零。
    info.GetReturnValue().Set(Nan::New<v8::Number>(vitastor_c_inode_get_immediate_commit(self->c, INODE_WITH_POOL(pool, 1))));
}

// 把底层读取结果分成不存在、读取异常和完整数据三条路径。
void NodeVitastor::on_read_finish(void *opaque, long retval, uint64_t version)
{
    TRACE("NodeVitastor::on_read_finish");
    // 为读完成期间生成的 JS 值建立局部句柄作用域。
    Nan::HandleScope scope;
    // 取回包含原始读地址和期望长度的请求。
    NodeVitastorRequest *req = (NodeVitastorRequest *)opaque;
    // 恢复负责接收读取结果的 JS 函数。
    Nan::Callback nanCallback(Nan::New(req->callback));
    // 目标不存在采用单独的无结果约定。
    if (retval == -ENOENT)
    {
        // 没有数据交给 JS 时直接释放原生读内存。
        free(req->iov.iov_base);
        // 以无参回调表示不存在，不传负错误码。
        nanCallback.Call(0, NULL, req);
    }
    // 其他负值或返回字节数与请求不符时均不交付数据。
    else if (retval < 0 || (uint64_t)retval != req->len)
    {
        // 释放不能作为完整读取结果移交的缓冲区。
        free(req->iov.iov_base);
        // 按原返回值通知调用者，此处不补读剩余字节。
        on_error(req, nanCallback, retval);
    }
    // 只有完整读取才把数据和版本一起交付。
    else
    {
        // 按错误、数据、版本的顺序准备三个参数。
        v8::Local<v8::Value> args[3];
        // 首参数为空表示读取成功。
        args[0] = Nan::Null();
        // 把原生读内存交给 Node Buffer 管理，后续不再手动释放。
        args[1] = Nan::NewBuffer((char*)req->iov.iov_base, req->iov.iov_len).ToLocalChecked();
        // 使用无符号大整数保留完整的 64 位版本。
        args[2] = v8::BigInt::NewFromUnsigned(v8::Isolate::GetCurrent(), version);
        // 在原请求上下文中交付数据和版本。
        nanCallback.Call(3, args, req);
    }
    // 所有读取分支通知结束后都解除客户端引用。
    req->cli->Unref();
    // 释放请求本身及其持久回调。
    delete req;
}

// 统一收尾写入、删除和同步操作。
void NodeVitastor::on_write_finish(void *opaque, long retval)
{
    TRACE("NodeVitastor::on_write_finish");
    // 限制完成通知中临时 JS 句柄的生命周期。
    Nan::HandleScope scope;
    // 恢复提交时保存的预期字节数和客户端。
    NodeVitastorRequest *req = (NodeVitastorRequest *)opaque;
    // 取出等待本次修改结果的 JS 函数。
    Nan::Callback nanCallback(Nan::New(req->callback));
    // 写删要求返回请求长度，同步请求的默认长度为零。
    if (retval < 0 || (uint64_t)retval != req->len)
    {
        // 负值或异常长度交给共用状态转换函数，不在此重试。
        on_error(req, nanCallback, retval);
    }
    // 返回长度匹配时只报告成功状态。
    else
    {
        // 写类操作无需交回数据缓冲区。
        v8::Local<v8::Value> args[1];
        // 用 null 表示本次操作成功。
        args[0] = Nan::Null();
        // 先通知 JS，再解除持有写数据的请求引用。
        nanCallback.Call(1, args, req);
    }
    // 与提交前的客户端引用配对释放。
    req->cli->Unref();
    // 删除请求并释放单段或多段写视图的持久引用。
    delete req;
}

// 把底层返回的位数和位图地址转换为 JS 可用的结果。
void NodeVitastor::on_read_bitmap_finish(void *opaque, long retval, uint8_t *bitmap)
{
    TRACE("NodeVitastor::on_read_bitmap_finish");
    // 为位图结果建立临时 JS 句柄作用域。
    Nan::HandleScope scope;
    // 恢复保存位图回调和客户端的请求。
    NodeVitastorRequest *req = (NodeVitastorRequest *)opaque;
    // 取出调用者登记的位图完成函数。
    Nan::Callback nanCallback(Nan::New(req->callback));
    // 目标不存在时遵循与普通读取相同的无结果约定。
    if (retval == -ENOENT)
        // 无参通知调用者，不构造位图缓冲区。
        nanCallback.Call(0, NULL, req);
    // 其余负值表示位图读取失败。
    else if (retval < 0)
        // 将负错误码作为唯一参数回传。
        on_error(req, nanCallback, retval);
    // 非负返回值表示底层交出的有效位数。
    else
    {
        // 成功时分别交付错误占位和位图数据。
        v8::Local<v8::Value> args[2];
        // 用 null 标记位图查询成功。
        args[0] = Nan::Null();
        // 将有效位数向上取整为字节数，并让 Node 接管位图内存。
        args[1] = Nan::NewBuffer((char*)bitmap, (retval+7)/8).ToLocalChecked();
        // 向 JS 交付可直接读取的位图缓冲区。
        nanCallback.Call(2, args, req);
    }
    // 各结果分支结束后释放客户端引用。
    req->cli->Unref();
    // 回收位图请求及保存的回调。
    delete req;
}

//NAN_METHOD(NodeVitastor::Destroy)
//{
//    TRACE("NodeVitastor::Destroy");
//}

//////////////////////////////////////////////////
// NodeVitastorImage
//////////////////////////////////////////////////

// 基于已有客户端和镜像名启动 inode 监听。
NAN_METHOD(NodeVitastorImage::Create)
{
    TRACE("NodeVitastorImage::Create");
    // 镜像创建至少需要所属客户端和名称。
    if (info.Length() < 2)
    {
        // 缺少参数时不建立监听。
        Nan::ThrowError("Not enough arguments to Image(client, name)");
        return;
    }
    // 这里只检查首参是对象且名称是字符串。
    if (!info[0]->IsObject() || !info[1]->IsString())
    {
        // 参数类型不符时在解包前同步报错。
        Nan::ThrowError("Image(client, name) expects a Client and a string name");
        return;
    }

    // 取得作为镜像父对象传入的 JS 客户端。
    v8::Local<v8::Object> parent = info[0].As<v8::Object>();
    // 复制 UTF-8 镜像名供原生监听使用。
    std::string name = std::string(*Nan::Utf8String(info[1].As<v8::String>()));
    // 取出负责维护镜像监听的客户端。
    NodeVitastor *cli = Nan::ObjectWrap::Unwrap<NodeVitastor>(parent);

    // 创建尚无监听句柄的镜像包装器。
    NodeVitastorImage *img = new NodeVitastorImage();
    // 先绑定 JS 实例，后续才能为初始化增加引用。
    img->Wrap(info.This());

    // 保存镜像请求和析构都需要访问的客户端。
    img->cli = cli;
    // 让镜像对象持有用于监听的名称。
    img->name = name;

    // 监听建立前保留镜像，避免等待队列随对象销毁。
    img->Ref();
    // 镜像整个存活期间都需要底层客户端。
    cli->Ref();
    // 待客户端就绪后按名称建立监听，完成时带回镜像对象。
    vitastor_c_watch_inode(cli->c, (char*)img->name.c_str(), on_watch_start, img);
// 旧版接口需要额外推动监听初始化。
#if !defined VITASTOR_C_API_VERSION || VITASTOR_C_API_VERSION < 5
    // 运行一轮旧客户端事件处理。
    vitastor_c_uring_handle_events(cli->c);
#endif

    // 先交回镜像实例，监听未建立时业务请求可以排队。
    info.GetReturnValue().Set(info.This());
}

// 释放镜像监听后再撤销对客户端的长期引用。
NodeVitastorImage::~NodeVitastorImage()
{
    // 仅对已取得的监听句柄执行关闭。
    if (watch)
    {
        // 从客户端状态管理器移除本镜像的监听。
        vitastor_c_close_watch(cli->c, watch);
        // 标记句柄已失效，避免继续访问。
        watch = NULL;
    }
    // 与镜像创建时持有的客户端引用配对。
    cli->Unref();
}

// read(offset, length, callback(err, buffer, version))
// 通过镜像名称当前对应的 inode 提交读取。
NAN_METHOD(NodeVitastorImage::Read)
{
    TRACE("NodeVitastorImage::Read");
    // 镜像已提供目标身份，调用者只需给出区间和回调。
    if (info.Length() < 3)
    {
        // 缺少读区间或通知入口时同步抛错。
        Nan::ThrowError("Not enough arguments to read(offset, length, callback(err, buffer, version))");
        return;
    }

    // 取得持有初始化状态的镜像对象。
    NodeVitastorImage* img = Nan::ObjectWrap::Unwrap<NodeVitastorImage>(info.This());

    // 从首参解析偏移和长度并提前分配读缓冲区。
    auto req = img->cli->get_read_request(info, 0);
    // 回调或分配失败时不进入镜像等待队列。
    if (!req)
        return;
    // 记录这次读取所属的镜像。
    req->img = img;
    // 告诉统一派发器该请求需要返回数据和版本。
    req->op = NODE_VITASTOR_READ;

    // 监听已建立就读取，否则保留请求等待初始化。
    img->exec_or_wait(req);
}

// write(offset, buf: Buffer | Buffer[], { version }?, callback(err))
// 封装镜像写入，使数据视图能跨越名称监听的等待期。
NAN_METHOD(NodeVitastorImage::Write)
{
    TRACE("NodeVitastorImage::Write");
    // 至少需要偏移、数据和最终回调。
    if (info.Length() < 3)
    {
        // 参数不足时不建立写请求。
        Nan::ThrowError("Not enough arguments to write(offset, buf: Buffer | Buffer[], { version }?, callback(err))");
        return;
    }

    // 取回提供目标 inode 和客户端的镜像。
    NodeVitastorImage* img = Nan::ObjectWrap::Unwrap<NodeVitastorImage>(info.This());

    // 从首参解析写入参数，同时持有每个数据视图。
    auto req = img->cli->get_write_request(info, 0);
    // 遇到无效数据或回调时禁止排队。
    if (!req)
        return;
    // 把写请求关联到当前镜像。
    req->img = img;
    // 选择稍后执行的带版本写入分支。
    req->op = NODE_VITASTOR_WRITE;

    // 由监听状态决定立即提交还是等待目标编号。
    img->exec_or_wait(req);
}

// delete(offset, length, { version }?, callback(err))
// 按镜像身份请求删除给定字节范围。
NAN_METHOD(NodeVitastorImage::Delete)
{
    TRACE("NodeVitastorImage::Delete");
    // 删除至少需要起点、长度和完成函数。
    if (info.Length() < 3)
    {
        // 缺少必要参数时不登记删除操作。
        Nan::ThrowError("Not enough arguments to delete(offset, length, { version }?, callback(err))");
        return;
    }

    // 取得用于查找当前 inode 的镜像。
    NodeVitastorImage* img = Nan::ObjectWrap::Unwrap<NodeVitastorImage>(info.This());

    // 直接从首参解析区间和可选版本。
    auto req = img->cli->get_delete_request(info, 0);
    // 删除参数无效时保留已有异常并结束。
    if (!req)
        return;
    // 记录删除所属镜像。
    req->img = img;
    // 让派发器选择不带数据段的删除操作。
    req->op = NODE_VITASTOR_DELETE;

    // 等监听能提供目标编号后再提交删除。
    img->exec_or_wait(req);
}

// sync(callback(err))
// 请求按镜像当前所属池的策略完成同步。
NAN_METHOD(NodeVitastorImage::Sync)
{
    TRACE("NodeVitastorImage::Sync");
    // 同步需要一个接收完成信号的函数。
    if (info.Length() < 1)
    {
        // 缺少回调时不创建同步请求。
        Nan::ThrowError("Not enough arguments to sync(callback(err))");
        return;
    }
    // 阻止把非函数保存为同步通知入口。
    if (!check_callback(info[0]))
        return;

    // 取出用于确定提交策略的镜像。
    NodeVitastorImage* img = Nan::ObjectWrap::Unwrap<NodeVitastorImage>(info.This());

    // 建立预期返回长度为零的请求。
    auto req = new NodeVitastorRequest(img->cli, info[0].As<v8::Function>());
    // 关联需要查询池策略的镜像。
    req->img = img;
    // 把同步与普通写入区分开以便选择快速路径。
    req->op = NODE_VITASTOR_SYNC;

    // 等待镜像身份可用后再判断是否需要实际同步。
    img->exec_or_wait(req);
}

// read_bitmap(offset, length, with_parents, callback(err, bitmap_buffer))
// 查询当前镜像及可选父链的分配位图。
NAN_METHOD(NodeVitastorImage::ReadBitmap)
{
    TRACE("NodeVitastorImage::ReadBitmap");
    // 要求给出字节区间、父链开关和回调。
    if (info.Length() < 4)
    {
        // 参数缺失时不发起镜像位图查询。
        Nan::ThrowError("Not enough arguments to read_bitmap(offset, length, with_parents, callback(err, bitmap_buffer))");
        return;
    }
    // 检查第四个参数能否接收位图结果。
    if (!check_callback(info[3]))
        return;

    // 取得持有镜像监听的包装对象。
    NodeVitastorImage* img = Nan::ObjectWrap::Unwrap<NodeVitastorImage>(info.This());

    // 读取位图覆盖的起始字节偏移。
    uint64_t offset = get_ui64(info[0]);
    // 读取需要覆盖的数据字节数。
    uint64_t len = get_ui64(info[1]);
    // 把第三个参数转换为是否合并父链的开关。
    bool with_parents = Nan::To<bool>(info[2]).FromJust();

    // 保存位图完成通知和底层客户端。
    auto req = new NodeVitastorRequest(img->cli, info[3].As<v8::Function>());
    // 记录位图查询所属的镜像。
    req->img = img;
    // 指定派发时使用位图读取接口。
    req->op = NODE_VITASTOR_READ_BITMAP;
    // 保留等待期间不能丢失的查询起点。
    req->offset = offset;
    // 保留数据范围长度，结果位数由底层计算。
    req->len = len;
    // 将父链选择带到延迟提交阶段。
    req->with_parents = with_parents;

    // 监听建立后再读取当前镜像的分配状态。
    img->exec_or_wait(req);
}

// get_info(callback({ num, name, size, parent_id?, readonly?, meta?, mod_revision, block_size, bitmap_granularity, immediate_commit }))
// 请求从镜像监听和池配置取得当前元数据。
NAN_METHOD(NodeVitastorImage::GetInfo)
{
    TRACE("NodeVitastorImage::GetInfo");
    // 信息查询只需要一个接收结果对象的回调。
    if (info.Length() < 1)
    {
        // 没有结果接收者时同步终止查询。
        Nan::ThrowError("Not enough arguments to get_info(callback({ num, name, size, parent_id?, readonly?, meta?, mod_revision, block_size, bitmap_granularity, immediate_commit }))");
        return;
    }
    // 确认信息接收者确实是函数。
    if (!check_callback(info[0]))
        return;

    // 取回需要读取监听状态的镜像。
    NodeVitastorImage* img = Nan::ObjectWrap::Unwrap<NodeVitastorImage>(info.This());

    // 保留初始化后用于返回信息的回调。
    auto req = new NodeVitastorRequest(img->cli, info[0].As<v8::Function>());
    // 记录目标镜像供统一派发。
    req->img = img;
    // 标记为元数据查询，无需提交块读取。
    req->op = NODE_VITASTOR_GET_INFO;

    // 监听已经可用时可以在当前调用中交付信息。
    img->exec_or_wait(req);
}

// 按监听句柄是否存在决定请求的首次执行时间。
void NodeVitastorImage::exec_or_wait(NodeVitastorRequest *req)
{
    // 尚未取得监听句柄时无法读取当前镜像编号。
    if (!watch)
    {
        // Need to wait for initialisation
        // 按到达顺序保存完整请求及其中的缓冲区和回调引用。
        on_init.push_back(req);
    }
    // 监听已经建立时无需加入初始化队列。
    else
    {
        // 直接交给操作分发器，部分操作可在此同步完成。
        exec_request(req);
    }
}

// 在镜像监听可用后按操作类型取得当前目标并执行请求。
void NodeVitastorImage::exec_request(NodeVitastorRequest *req)
{
    // 读请求需要把结果填入预先分配的单段缓冲区。
    if (req->op == NODE_VITASTOR_READ)
    {
        // 派发时读取监听中的完整编号，避免排队时提前固定目标。
        uint64_t ino = vitastor_c_inode_get_num(watch);
        // 为这笔在途读取另行持有客户端。
        cli->Ref();
        // 把镜像读取交给 C 层并复用客户端的数据和版本回调。
        vitastor_c_read(cli->c, ino, req->offset, req->len, &req->iov, 1, NodeVitastor::on_read_finish, req);
// 旧版读取接口提交后还需主动处理事件。
#if !defined VITASTOR_C_API_VERSION || VITASTOR_C_API_VERSION < 5
        // 推进该镜像读请求所在的客户端循环。
        vitastor_c_uring_handle_events(cli->c);
#endif
    }
    // 写请求需要传递版本和仍由请求持有的数据视图。
    else if (req->op == NODE_VITASTOR_WRITE)
    {
        // 从当前监听取得写入目标编号。
        uint64_t ino = vitastor_c_inode_get_num(watch);
        // 让写完成回调有独立的客户端引用可释放。
        cli->Ref();
        // 向当前 inode 提交保存的字节范围和版本条件。
        vitastor_c_write(cli->c, ino, req->offset, req->len, req->version,
            // 有多段数据时使用向量，否则传单段描述符。
            req->iov_list.size() ? req->iov_list.data() : &req->iov,
            // 把描述符数量与选中的地址形式配对。
            req->iov_list.size() ? req->iov_list.size() : 1,
            // 复用写完成路径校验长度并释放写视图。
            NodeVitastor::on_write_finish, req);
// 旧版写接口需要额外推进一次事件。
#if !defined VITASTOR_C_API_VERSION || VITASTOR_C_API_VERSION < 5
        // 驱动镜像写入进入底层处理。
        vitastor_c_uring_handle_events(cli->c);
#endif
    }
    // 删除请求只有范围和版本约束，不需要写数据。
    else if (req->op == NODE_VITASTOR_DELETE)
    {
        // 读取实际派发时的镜像编号。
        uint64_t ino = vitastor_c_inode_get_num(watch);
        // 在删除结果交付前持有客户端。
        cli->Ref();
        // 提交删除区间并把可选版本条件传给底层。
        vitastor_c_delete(cli->c, ino, req->offset, req->len, req->version,
            // 使用写完成函数统一处理删除结果。
            NodeVitastor::on_write_finish, req);
// 旧版删除接口需要绑定层推动事件处理。
#if !defined VITASTOR_C_API_VERSION || VITASTOR_C_API_VERSION < 5
        // 运行该客户端的事件循环以继续删除。
        vitastor_c_uring_handle_events(cli->c);
#endif
    }
    // 镜像同步要先判断所属池是否已经要求全部立即提交。
    else if (req->op == NODE_VITASTOR_SYNC)
    {
        // 从监听取出用于定位池的 inode。
        uint64_t ino = vitastor_c_inode_get_num(watch);
        // 读取该池当前的立即提交策略。
        uint32_t imm = vitastor_c_inode_get_immediate_commit(cli->c, ino);
        // 两条同步路径都会进入写完成函数，先统一增加引用。
        cli->Ref();
        // 只要并非全部立即提交，就仍需请求客户端同步。
        if (imm != IMMEDIATE_ALL)
        {
            // 提交客户端级同步，等待底层给出最终状态。
            vitastor_c_sync(cli->c, NodeVitastor::on_write_finish, req);
// 旧版 API 需要显式推进同步。
#if !defined VITASTOR_C_API_VERSION || VITASTOR_C_API_VERSION < 5
            // 驱动尚未完成的客户端同步操作。
            vitastor_c_uring_handle_events(cli->c);
#endif
        }
        // 全部立即提交的池无需额外发出同步请求。
        else
        {
            // 直接以零返回值完成，在当前栈通知 JS 并释放请求。
            NodeVitastor::on_write_finish(req, 0);
        }
    }
    // 位图操作需要把原始字节范围转换为底层分配查询。
    else if (req->op == NODE_VITASTOR_READ_BITMAP)
    {
        // 依据当前监听选择查询的完整 inode。
        uint64_t ino = vitastor_c_inode_get_num(watch);
        // 持有客户端直至位图移交完成。
        cli->Ref();
        // 连同父链选择提交查询，结果由共用位图回调接管。
        vitastor_c_read_bitmap(cli->c, ino, req->offset, req->len, req->with_parents, NodeVitastor::on_read_bitmap_finish, req);
// 仅旧版接口需在提交后额外推进。
#if !defined VITASTOR_C_API_VERSION || VITASTOR_C_API_VERSION < 5
        // 推进镜像位图请求的底层事件处理。
        vitastor_c_uring_handle_events(cli->c);
#endif
    }
    // 信息请求直接读取现有监听和配置，不发送块 I/O。
    else if (req->op == NODE_VITASTOR_GET_INFO)
    {
        // 取出镜像逻辑大小，单位为字节。
        uint64_t size = vitastor_c_inode_get_size(watch);
        // 取出同时包含池号和池内编号的 inode。
        uint64_t num = vitastor_c_inode_get_num(watch);
        // 根据所属池布局计算数据块字节数。
        uint32_t block_size = vitastor_c_inode_get_block_size(cli->c, num);
        // 取得一个位图位代表的数据字节数。
        uint32_t bitmap_granularity = vitastor_c_inode_get_bitmap_granularity(cli->c, num);
        // 从监听配置读取镜像是否只读。
        int readonly = vitastor_c_inode_get_readonly(watch);
        // 查询镜像所在池的立即提交策略。
        uint32_t immediate_commit = vitastor_c_inode_get_immediate_commit(cli->c, num);
        // 取得完整的父镜像编号，零表示没有父镜像。
        uint64_t parent_id = vitastor_c_inode_get_parent_id(watch);
        // 读取可空的元数据 JSON 字符串，C 接口在有值时返回副本。
        char *meta = vitastor_c_inode_get_meta(watch);
        // 取得镜像配置的修改修订号。
        uint64_t mod_revision = vitastor_c_inode_get_mod_revision(watch);

        // 为构造信息对象和回调参数建立局部句柄作用域。
        Nan::HandleScope scope;

        // 创建将作为唯一回调参数的结果对象。
        v8::Local<v8::Object> res = Nan::New<v8::Object>();
        // 从 inode 高位拆出池号作为独立属性。
        Nan::Set(res, Nan::New<v8::String>("pool_id").ToLocalChecked(), Nan::New<v8::Number>(INODE_POOL(num)));
        // 去除池号高位后输出池内编号。
        Nan::Set(res, Nan::New<v8::String>("inode_num").ToLocalChecked(), Nan::New<v8::Number>(INODE_NO_POOL(num)));
        // 以二的五十三次方为界选择不会丢失整数精度的表示。
        if (size < ((uint64_t)1<<53))
            // 安全范围内的字节大小以 JS 数值返回。
            Nan::Set(res, Nan::New<v8::String>("size").ToLocalChecked(), Nan::New<v8::Number>(size));
        // 较大镜像的字节大小需要完整整数精度。
        else
            // 用无符号大整数交付大容量镜像的大小。
            Nan::Set(res, Nan::New<v8::String>("size").ToLocalChecked(), v8::BigInt::NewFromUnsigned(v8::Isolate::GetCurrent(), size));
        // 仅在父编号非零时添加父镜像身份字段。
        if (parent_id)
        {
            // 从父编号中单独提取父池号。
            Nan::Set(res, Nan::New<v8::String>("parent_pool_id").ToLocalChecked(), Nan::New<v8::Number>(INODE_POOL(parent_id)));
            // 输出去掉父池号的父镜像编号。
            Nan::Set(res, Nan::New<v8::String>("parent_inode_num").ToLocalChecked(), Nan::New<v8::Number>(INODE_NO_POOL(parent_id)));
        }
        // 把原生只读标志转换为 JS 布尔值。
        Nan::Set(res, Nan::New<v8::String>("readonly").ToLocalChecked(), Nan::New((bool)readonly));
        // 只有 C 层提供了元数据才添加对应属性。
        if (meta)
        {
            // 准备把序列化的元数据还原为 JS 值。
            Nan::JSON nanJSON;
            // 解析元数据 JSON 并将解析结果写入信息对象。
            Nan::Set(res, Nan::New<v8::String>("meta").ToLocalChecked(), nanJSON.Parse(Nan::New<v8::String>(meta).ToLocalChecked()).ToLocalChecked());
        }
        // 修订号也按 JS 安全整数上界选择表示形式。
        if (mod_revision < ((uint64_t)1<<53))
            // 较小修订号直接作为数值交付。
            Nan::Set(res, Nan::New<v8::String>("mod_revision").ToLocalChecked(), Nan::New<v8::Number>(mod_revision));
        // 超出安全整数范围时改用大整数。
        else
            // 保持完整的无符号修订号以供调用者比较。
            Nan::Set(res, Nan::New<v8::String>("mod_revision").ToLocalChecked(), v8::BigInt::NewFromUnsigned(v8::Isolate::GetCurrent(), mod_revision));
        // 公开单个数据块可覆盖的字节数。
        Nan::Set(res, Nan::New<v8::String>("block_size").ToLocalChecked(), Nan::New(block_size));
        // 公开位图粒度，供调用者把位位置换算为字节范围。
        Nan::Set(res, Nan::New<v8::String>("bitmap_granularity").ToLocalChecked(), Nan::New(bitmap_granularity));
        // 把池策略值交给 JS 与模块导出的常量比较。
        Nan::Set(res, Nan::New<v8::String>("immediate_commit").ToLocalChecked(), Nan::New(immediate_commit));

        // 恢复本次镜像信息查询的完成函数。
        Nan::Callback nanCallback(Nan::New(req->callback));
        // 信息查询只传一个参数，不使用错误优先的参数布局。
        v8::Local<v8::Value> args[1];
        // 将组合出的镜像状态作为唯一结果。
        args[0] = res;
        // 直接通知调用者，不等待额外的存储操作。
        nanCallback.Call(1, args, req);

        // 本分支没有单独增加客户端引用，交付后只删除请求。
        delete req;
    }
}

// 接收首次名称监听句柄并启动此前积压的镜像请求。
void NodeVitastorImage::on_watch_start(void *opaque, long retval)
{
    // 恢复创建监听时传入的镜像包装器。
    NodeVitastorImage *img = (NodeVitastorImage *)opaque;
    {
        // 此回调的整数载荷实际承载监听指针，先发布给后续请求。
        img->watch = (void*)retval;
        // 移出原等待队列，使派发期间的新调用看到已初始化状态。
        auto on_init = std::move(img->on_init);
        // 按此前入队顺序逐个取出请求，完成顺序由各操作决定。
        for (auto req: on_init)
        {
            // 按具体操作提交到底层或直接交付信息。
            img->exec_request(req);
        }
    }
    // 等待请求全部派发后撤销初始化期间对镜像的保活引用。
    img->Unref();
}

//////////////////////////////////////////////////
// NodeVitastorKV
//////////////////////////////////////////////////

// 保存模块初始化时登记的游标构造函数，供后续列表调用复用。
Nan::Persistent<v8::Function> NodeVitastorKV::listing_class;

// constructor(node_vitastor)
// 从已有块客户端取得内部集群连接并创建数据库包装器。
NAN_METHOD(NodeVitastorKV::Create)
{
    TRACE("NodeVitastorKV::Create");
    // 键值数据库必须依附一个客户端实例。
    if (info.Length() < 1)
    {
        // 缺少父客户端时拒绝构造。
        Nan::ThrowError("Not enough arguments to new KV(client)");
        return;
    }
    // 解包前检查首参是否为对象，此处没有验证具体类名。
    if (!info[0]->IsObject())
    {
        // 首参类型不符时同步抛出构造异常。
        Nan::ThrowError("KV(client) expects a Client");
        return;
    }

    // 取得作为数据库父对象传入的 JS 实例。
    v8::Local<v8::Object> parent = info[0].As<v8::Object>();
    // 从实例内部槽找回块客户端。
    NodeVitastor *cli = Nan::ObjectWrap::Unwrap<NodeVitastor>(parent);

    // 分配独立的键值数据库包装对象。
    NodeVitastorKV *kv = new NodeVitastorKV();
    // 记录共享集群连接所属的客户端。
    kv->cli = cli;
    {
        // 借用内部集群客户端创建数据库接口，不另建事件循环。
        kv->dbw = new vitastorkv_dbw_t((cluster_client_t*)vitastor_c_get_internal_client(cli->c));
    }

    // 把原生数据库包装器绑定到 JS 实例。
    kv->Wrap(info.This());
    // 让共享的客户端至少存活到数据库包装器析构。
    cli->Ref();
    // 返回尚需通过打开操作指定 inode 的数据库对象。
    info.GetReturnValue().Set(info.This());
}

// 先销毁数据库接口，再撤销对共享客户端的引用。
NodeVitastorKV::~NodeVitastorKV()
{
    // 释放当前包装器拥有的数据库对象。
    delete dbw;
    // 允许不再被其他操作使用的客户端被回收。
    cli->Unref();
}

// open(pool_id, inode_num, { ...config }, callback(err))
// 把数据库异步打开到指定池和 inode，并传入数据库配置。
NAN_METHOD(NodeVitastorKV::Open)
{
    TRACE("NodeVitastorKV::Open");
    // 打开操作要求目标身份、配置和结果回调全部到位。
    if (info.Length() < 4)
    {
        // 任何必需参数缺失都不进入数据库打开流程。
        Nan::ThrowError("Not enough arguments to open(pool_id, inode_num, { ...config }, callback(err))");
        return;
    }
    // 确认第四个参数能接收打开状态。
    if (!check_callback(info[3]))
        return;

    // 取得要初始化的数据库包装器。
    NodeVitastorKV* kv = Nan::ObjectWrap::Unwrap<NodeVitastorKV>(info.This());

    // 先屏蔽编号原有的池位，再拼入调用者指定的池号。
    uint64_t inode_id = INODE_WITH_POOL(get_ui64(info[0]), get_ui64(info[1]));

    // 把第三个参数作为数据库配置对象读取。
    v8::Local<v8::Object> jsParams = info[2].As<v8::Object>();
    // 获取需要传给数据库的自有属性名。
    v8::Local<v8::Array> keys = Nan::GetOwnPropertyNames(jsParams).ToLocalChecked();
    // 按数据库接口要求组织字符串键值映射。
    std::map<std::string, std::string> cfg;
    // 逐个读取 JS 配置项并复制到原生映射。
    for (uint32_t i = 0; i < keys->Length(); i++)
    {
        // 取出本轮配置键。
        auto key = Nan::Get(keys, i).ToLocalChecked();
        // 将键和对应属性值都转为 UTF-8 字符串。
        cfg[std::string(*Nan::Utf8String(key))] = std::string(*Nan::Utf8String(Nan::Get(jsParams, key).ToLocalChecked()));
    }

    // 保存打开完成后需要调用的 JS 函数。
    auto req = new NodeVitastorRequest(kv->cli, info[3].As<v8::Function>());

    // 保证打开操作完成前数据库对象仍有效。
    kv->Ref();
    // 把目标与配置交给数据库，由捕获的请求接收最终状态。
    kv->dbw->open(inode_id, cfg, [kv, req](int res)
    {
        // 为数据库打开结果创建临时 JS 句柄作用域。
        Nan::HandleScope scope;
        // 恢复最初传入的完成函数。
        Nan::Callback nanCallback(Nan::New(req->callback));
        // 打开只交付一个状态参数。
        v8::Local<v8::Value> args[1];
        // 成功映射为 null，失败保留数据库返回的整数码。
        args[0] = !res ? v8::Local<v8::Value>(Nan::Null()) : v8::Local<v8::Value>(Nan::New<v8::Int32>(res));
        // 在打开请求的异步上下文通知 JS。
        nanCallback.Call(1, args, req);
        // 释放打开请求和持久回调。
        delete req;
        // 撤销打开期间额外持有的数据库引用。
        kv->Unref();
    });
// 兼容需要绑定层主动推进的旧版接口。
#if !defined VITASTOR_C_API_VERSION || VITASTOR_C_API_VERSION < 5
    // 通过共享客户端驱动数据库打开产生的底层操作。
    vitastor_c_uring_handle_events(kv->cli->c);
#endif
}

// close(callback(err))
// 等待数据库关闭后再通知 JS。
NAN_METHOD(NodeVitastorKV::Close)
{
    TRACE("NodeVitastorKV::Close");
    // 关闭操作需要一个完成通知入口。
    if (info.Length() < 1)
    {
        // 缺少通知函数时不启动数据库关闭。
        Nan::ThrowError("Not enough arguments to close(callback(err))");
        return;
    }
    // 确认关闭回调可以调用。
    if (!check_callback(info[0]))
        return;

    // 找回要关闭的数据库包装器。
    NodeVitastorKV* kv = Nan::ObjectWrap::Unwrap<NodeVitastorKV>(info.This());

    // 为关闭通知保存函数和共享客户端上下文。
    auto req = new NodeVitastorRequest(kv->cli, info[0].As<v8::Function>());

    // 数据库完成关闭前不能回收包装器。
    kv->Ref();
    // 委托数据库处理关闭，完成后执行捕获的通知函数。
    kv->dbw->close([kv, req]()
    {
        // 限制关闭回调中临时句柄的存活范围。
        Nan::HandleScope scope;
        // 从请求中恢复 JS 关闭函数。
        Nan::Callback nanCallback(Nan::New(req->callback));
        // 实际以无参调用表示关闭完成。
        nanCallback.Call(0, NULL, req);
        // 关闭通知结束后删除一次性请求。
        delete req;
        // 解除关闭期间额外持有的数据库引用。
        kv->Unref();
    });
// 旧接口需要绑定层推动关闭相关事件。
#if !defined VITASTOR_C_API_VERSION || VITASTOR_C_API_VERSION < 5
    // 驱动共享客户端处理关闭期间尚待完成的工作。
    vitastor_c_uring_handle_events(kv->cli->c);
#endif
}

// set_config({ ...config })
// 将新的 JS 配置同步交给现有数据库包装器。
NAN_METHOD(NodeVitastorKV::SetConfig)
{
    TRACE("NodeVitastorKV::SetConfig");
    // 至少需要一个包含配置项的参数。
    if (info.Length() < 1)
    {
        // 未传配置时不修改数据库状态。
        Nan::ThrowError("Not enough arguments to set_config({ ...config })");
        return;
    }

    // 取得接收新配置的数据库实例。
    NodeVitastorKV* kv = Nan::ObjectWrap::Unwrap<NodeVitastorKV>(info.This());

    // 把首参作为待枚举的配置对象。
    v8::Local<v8::Object> jsParams = info[0].As<v8::Object>();
    // 取得对象自身的配置项名称。
    v8::Local<v8::Array> keys = Nan::GetOwnPropertyNames(jsParams).ToLocalChecked();
    // 构造数据库可直接接收的字符串映射。
    std::map<std::string, std::string> cfg;
    // 遍历本次传入的每个配置项。
    for (uint32_t i = 0; i < keys->Length(); i++)
    {
        // 按下标读取当前属性名。
        auto key = Nan::Get(keys, i).ToLocalChecked();
        // 复制该属性的 UTF-8 名称和值。
        cfg[std::string(*Nan::Utf8String(key))] = std::string(*Nan::Utf8String(Nan::Get(jsParams, key).ToLocalChecked()));
    }

    // 提交配置更新，此入口没有异步完成回调。
    kv->dbw->set_config(cfg);
}

// get_size()
// 同步查询数据库记录的下一空闲字节位置。
NAN_METHOD(NodeVitastorKV::GetSize)
{
    TRACE("NodeVitastorKV::GetSize");

    // 取回保存数据库分配状态的包装器。
    NodeVitastorKV* kv = Nan::ObjectWrap::Unwrap<NodeVitastorKV>(info.This());

    // 底层返回下一空闲位置，并非键值条目数量。
    auto size = kv->dbw->get_size();
    // 按二的五十三次方划分普通数值和大整数返回路径。
    info.GetReturnValue().Set((size < ((uint64_t)1<<53))
        // 安全整数范围内直接返回 JS 数值。
        ? v8::Local<v8::Value>(Nan::New<v8::Number>(size))
        // 超过安全范围时保留完整的 64 位位置。
        : v8::Local<v8::Value>(v8::BigInt::NewFromUnsigned(info.GetIsolate(), size)));
}

// 普通查询和允许旧缓存的查询共用键转换及完成处理。
void NodeVitastorKV::get_impl(const Nan::FunctionCallbackInfo<v8::Value> & info, bool allow_cache)
{
    // 第二个参数必须能接收查询状态和值。
    if (!check_callback(info[1]))
        return;
    // 取得要查询的数据库对象。
    NodeVitastorKV* kv = Nan::ObjectWrap::Unwrap<NodeVitastorKV>(info.This());

    // FIXME: Handle Buffer too
    // 把字符串键复制为原生 UTF-8 字符串。
    std::string key(*Nan::Utf8String(info[0].As<v8::String>()));

    // 保留异步查询返回时要调用的函数。
    auto req = new NodeVitastorRequest(kv->cli, info[1].As<v8::Function>());

    // 防止数据库在查找过程中被回收。
    kv->Ref();
    // 按给定缓存策略查找键，并从完成函数取得状态和值。
    kv->dbw->get(key, [kv, req](int res, const std::string & value)
    {
        // 为查询结果建立局部 JS 句柄作用域。
        Nan::HandleScope scope;
        // 恢复请求保存的结果接收函数。
        Nan::Callback nanCallback(Nan::New(req->callback));
        // 按错误和值两个位置准备查询结果。
        v8::Local<v8::Value> args[2];
        // 成功时首参为 null，失败时传原始整数错误码。
        args[0] = !res ? v8::Local<v8::Value>(Nan::Null()) : v8::Local<v8::Value>(Nan::New<v8::Int32>(res));
        // 只在查询成功时交付字符串值，失败时值位置为 null。
        args[1] = !res ? v8::Local<v8::Value>(Nan::New<v8::String>(value).ToLocalChecked()) : v8::Local<v8::Value>(Nan::Null());
        // 将查询结果一次性交给 JS。
        nanCallback.Call(2, args, req);
        // 释放查询上下文及其函数引用。
        delete req;
        // 解除本次查询对数据库的保活引用。
        kv->Unref();
    // 把是否允许读取旧缓存传给底层查询实现。
    }, allow_cache);
// 旧版接口提交查询后还需要主动驱动事件。
#if !defined VITASTOR_C_API_VERSION || VITASTOR_C_API_VERSION < 5
    // 让共享客户端推进数据库查找产生的读请求。
    vitastor_c_uring_handle_events(kv->cli->c);
#endif
}

// get(key, callback(err, value))
// 提供不允许直接使用旧缓存的普通键查询。
NAN_METHOD(NodeVitastorKV::Get)
{
    TRACE("NodeVitastorKV::Get");
    // 必须同时传入查询键和结果函数。
    if (info.Length() < 2)
    {
        // 参数不足时不启动查询。
        Nan::ThrowError("Not enough arguments to get(key, callback(err, value))");
        return;
    }
    // 关闭旧缓存许可并复用统一查询流程。
    get_impl(info, false);
}

// get_cached(key, callback(err, value))
// 为允许读取旧缓存的调用者提供查询入口。
NAN_METHOD(NodeVitastorKV::GetCached)
{
    TRACE("NodeVitastorKV::GetCached");
    // 缓存查询同样需要键及完成函数。
    if (info.Length() < 2)
    {
        // 缺少查询参数时同步报错。
        Nan::ThrowError("Not enough arguments to get_cached(key, callback(err, value))");
        return;
    }
    // 允许底层选择旧缓存结果，不保证一定命中缓存。
    get_impl(info, true);
}

// 把 JS 旧值比较函数适配为数据库所需的同步布尔判断。
static std::function<bool(int, const std::string &)> make_cas_callback(NodeVitastorRequest *cas_req)
{
    // 捕获独立的比较请求，供数据库执行条件更新时调用。
    return [cas_req](int res, const std::string & value)
    {
        // 限定每次比较使用的临时 V8 句柄。
        Nan::HandleScope scope;
        // 从持久引用恢复旧值比较函数。
        Nan::Callback nanCallback(Nan::New(cas_req->callback));
        // 比较函数只接收一个旧值参数。
        v8::Local<v8::Value> args[1];
        // 旧值存在时传字符串，状态非零时传 null。
        args[0] = !res ? v8::Local<v8::Value>(Nan::New<v8::String>(value).ToLocalChecked()) : v8::Local<v8::Value>(Nan::Null());
        // 同步调用 JS 并取得决定是否允许修改的返回值。
        Nan::MaybeLocal<v8::Value> ret = nanCallback.Call(1, args, cas_req);
        // 调用未产生可用返回句柄时不能认可本次修改。
        if (ret.IsEmpty())
            // 以比较失败拒绝继续更新。
            return false;
        // 把 JS 返回值按布尔规则转换为数据库的比较结论。
        return Nan::To<bool>(ret.ToLocalChecked()).FromJust();
    };
}

// set(key, value, callback(err), cas_compare(old_value)?)
// 写入字符串键值，可由单独的旧值比较函数限制更新。
NAN_METHOD(NodeVitastorKV::Set)
{
    TRACE("NodeVitastorKV::Set");
    // 键、值和最终完成函数都是必需参数。
    if (info.Length() < 3)
    {
        // 缺少必需参数时不进入写入流程。
        Nan::ThrowError("Not enough arguments to set(key, value, callback(err), cas_compare(old_value)?)");
        return;
    }
    // 检查第三个参数是最终写入通知函数。
    if (!check_callback(info[2]))
        return;

    // 取得要执行条件更新的数据库。
    NodeVitastorKV* kv = Nan::ObjectWrap::Unwrap<NodeVitastorKV>(info.This());

    // FIXME: Handle Buffer too
    // 复制待写入的字符串键。
    std::string key(*Nan::Utf8String(info[0].As<v8::String>()));
    // 复制需要保存的字符串值。
    std::string value(*Nan::Utf8String(info[1].As<v8::String>()));

    // 先保存最终完成函数，默认不创建旧值比较请求。
    NodeVitastorRequest *req = new NodeVitastorRequest(kv->cli, info[2].As<v8::Function>()), *cas_req = NULL;

    // 空比较函数表示本次写入没有附加 JS 判断。
    std::function<bool(int, const std::string &)> cas_cb;
    // 第四个参数存在且为对象时启用比较路径，这里未单独验证函数类型。
    if (info.Length() > 3 && info[3]->IsObject())
    {
        // 单独持有比较函数，避免与最终完成函数混用。
        cas_req = new NodeVitastorRequest(kv->cli, info[3].As<v8::Function>());
        // 把比较函数转成底层可以同步调用的布尔判断。
        cas_cb = make_cas_callback(cas_req);
    }

    // 写入及可能的旧值比较完成前保留数据库。
    kv->Ref();
    // 提交键值和比较条件，最终结果由完成函数统一交付。
    kv->dbw->set(key, value, [kv, req, cas_req](int res)
    {
        // 为写入结果创建局部句柄作用域。
        Nan::HandleScope scope;
        // 恢复最终通知函数，而非旧值比较函数。
        Nan::Callback nanCallback(Nan::New(req->callback));
        // 写入完成只返回一个状态参数。
        v8::Local<v8::Value> args[1];
        // 成功传 null，比较冲突等失败保留数据库错误码。
        args[0] = !res ? v8::Local<v8::Value>(Nan::Null()) : v8::Local<v8::Value>(Nan::New<v8::Int32>(res));
        // 通知 JS 本次写入的最终结果。
        nanCallback.Call(1, args, req);
        // 回收写入完成请求。
        delete req;
        // 只有启用条件比较时才存在额外请求。
        if (cas_req)
            // 数据库操作结束后释放可能被多次使用的比较函数。
            delete cas_req;
        // 撤销在途键值写入对数据库的引用。
        kv->Unref();
    // 把可选比较函数作为独立参数交给数据库。
    }, cas_cb);
// 旧版接口需要显式推动写入相关事件。
#if !defined VITASTOR_C_API_VERSION || VITASTOR_C_API_VERSION < 5
    // 经共享客户端推进本次键值更新。
    vitastor_c_uring_handle_events(kv->cli->c);
#endif
}

// del(key, callback(err), cas_compare(old_value)?)
// 按键删除记录，并可要求旧值通过 JS 比较。
NAN_METHOD(NodeVitastorKV::Del)
{
    TRACE("NodeVitastorKV::Del");
    // 删除至少需要键和最终回调。
    if (info.Length() < 2)
    {
        // 参数不足时不提交删除。
        Nan::ThrowError("Not enough arguments to del(key, callback(err), cas_compare(old_value)?)");
        return;
    }
    // 第二个参数必须是删除完成函数。
    if (!check_callback(info[1]))
        return;

    // 找回执行删除的数据库包装器。
    NodeVitastorKV* kv = Nan::ObjectWrap::Unwrap<NodeVitastorKV>(info.This());

    // FIXME: Handle Buffer too
    // 把要删除的键复制为原生字符串。
    std::string key(*Nan::Utf8String(info[0].As<v8::String>()));

    // 建立最终通知请求，比较上下文默认留空。
    NodeVitastorRequest *req = new NodeVitastorRequest(kv->cli, info[1].As<v8::Function>()), *cas_req = NULL;

    // 默认不附加旧值比较条件。
    std::function<bool(int, const std::string &)> cas_cb;
    // 第三个参数存在且为对象时按比较函数处理。
    if (info.Length() > 2 && info[2]->IsObject())
    {
        // 独立保存删除前需要调用的旧值比较函数。
        cas_req = new NodeVitastorRequest(kv->cli, info[2].As<v8::Function>());
        // 将其适配成数据库可同步使用的判断函数。
        cas_cb = make_cas_callback(cas_req);
    }

    // 让数据库在条件判断和删除期间保持存活。
    kv->Ref();
    // 提交键及可选比较条件，等待最终删除状态。
    kv->dbw->del(key, [kv, req, cas_req](int res)
    {
        // 限定删除完成时的临时 JS 句柄范围。
        Nan::HandleScope scope;
        // 取回删除结果接收函数。
        Nan::Callback nanCallback(Nan::New(req->callback));
        // 删除结果只需要一个状态位置。
        v8::Local<v8::Value> args[1];
        // 成功返回 null，失败传递底层整数状态。
        args[0] = !res ? v8::Local<v8::Value>(Nan::Null()) : v8::Local<v8::Value>(Nan::New<v8::Int32>(res));
        // 在删除请求的异步上下文中通知调用者。
        nanCallback.Call(1, args, req);
        // 释放本次删除的完成请求。
        delete req;
        // 检查是否为该次删除额外创建了比较请求。
        if (cas_req)
            // 删除结束后撤销对旧值比较函数的引用。
            delete cas_req;
        // 解除在途删除持有的数据库引用。
        kv->Unref();
    // 将可选比较条件传给底层删除接口。
    }, cas_cb);
// 旧版 API 需要显式处理删除产生的事件。
#if !defined VITASTOR_C_API_VERSION || VITASTOR_C_API_VERSION < 5
    // 通过数据库所属客户端推进删除。
    vitastor_c_uring_handle_events(kv->cli->c);
#endif
}

// list(start_key?)
// 用模块初始化时保存的构造函数创建数据库遍历对象。
NAN_METHOD(NodeVitastorKV::List)
{
    TRACE("NodeVitastorKV::List");

    // 把持久保存的游标构造函数恢复为当前局部句柄。
    v8::Local<v8::Function> cons = Nan::New(listing_class);
    // 为父数据库和可选起始键预留两个构造参数。
    v8::Local<v8::Value> args[2];
    // 始终把调用列表方法的数据库作为首个构造参数。
    args[0] = info.This();
    // 默认只向游标构造函数传数据库。
    int narg = 1;
    // 实际只检查列表方法的第二个实参，单独传首个字符串不会转发。
    if (info.Length() > 1 && info[1]->IsString())
    {
        // 把第二个实参作为游标起始键。
        args[1] = info[1];
        // 通知构造调用同时传入父数据库和起始键。
        narg = 2;
    }
    // 实例化独立游标并直接返回给 JS。
    info.GetReturnValue().Set(Nan::NewInstance(cons, narg, args).ToLocalChecked());
}

/*NAN_METHOD(NodeVitastorKV::Destroy)
{
    TRACE("NodeVitastorKV::Destroy");
    NodeVitastorKV* kv = Nan::ObjectWrap::Unwrap<NodeVitastorKV>(info.This());
    if (!kv->dead)
        kv->Unref();
}*/

//////////////////////////////////////////////////
// NodeVitastorKVListing
//////////////////////////////////////////////////

// constructor(node_vitastor_kv, start_key?)
// 为指定数据库建立有状态的按键遍历句柄。
NAN_METHOD(NodeVitastorKVListing::Create)
{
    TRACE("NodeVitastorKVListing::Create");
    // 首参必须存在且为对象，才会尝试解包父数据库。
    if (info.Length() < 1 || !info[0]->IsObject())
    {
        // 没有可用父对象时同步报告构造错误。
        Nan::ThrowError("KVListing(client) expects a KV");
        return;
    }

    // 读取游标所依附的数据库实例。
    v8::Local<v8::Object> parent = info[0].As<v8::Object>();
    // 取回用于创建和关闭遍历的原生数据库。
    NodeVitastorKV *kv = Nan::ObjectWrap::Unwrap<NodeVitastorKV>(parent);

    // 未提供起始键时默认从空字符串开始查找。
    std::string start_key;
    // FIXME: Handle Buffer too
    // 只有第二个构造参数为字符串时才覆盖默认起点。
    if (info.Length() > 1 && info[1]->IsString())
    {
        // 复制起始键，后续查找从大于等于该键的位置开始。
        start_key = std::string(*Nan::Utf8String(info[1].As<v8::String>()));
    }

    // 为本次遍历分配独立的游标包装器。
    NodeVitastorKVListing *list = new NodeVitastorKVListing();
    // 记录负责推进和关闭游标的数据库。
    list->kv = kv;
    // 底层在数据库未打开或正在关闭时可能返回空句柄。
    list->handle = list->kv->dbw->list_start(start_key);

    // 把游标状态关联到新的 JS 实例。
    list->Wrap(info.This());
    // 在游标对象存活期间保留父数据库。
    kv->Ref();
    // 返回遍历对象，调用者随后通过下一项方法取得数据。
    info.GetReturnValue().Set(info.This());
}

// 游标析构时补做尚未显式完成的关闭和回调释放。
NodeVitastorKVListing::~NodeVitastorKVListing()
{
    // 已显式关闭的游标无需再次关闭底层句柄。
    if (handle)
    {
        // 通知数据库结束这次遍历。
        kv->dbw->list_close(handle);
        // 清除已关闭的原生句柄。
        handle = NULL;
    }
    // 若仍有可复用的迭代回调，则一并回收。
    if (iter)
    {
        // 销毁保存迭代函数的请求对象。
        delete iter;
        // 清空已释放的回调位置。
        iter = NULL;
    }
    // 最后解除游标创建时对父数据库的保活引用。
    kv->Unref();
}

// next(callback(err, key, value)?)
// 推进一项遍历，可替换结果函数或沿用此前保存的函数。
NAN_METHOD(NodeVitastorKVListing::Next)
{
    TRACE("NodeVitastorKVListing::Next");

    // 取出当前游标、父数据库和可复用回调。
    NodeVitastorKVListing* list = Nan::ObjectWrap::Unwrap<NodeVitastorKVListing>(info.This());

    // 传入参数表示调用者要设置新的迭代回调。
    if (info.Length() > 0)
    {
        // 新函数无效时保留已有回调并停止推进。
        if (!check_callback(info[0]))
            return;
        // 替换前检查是否已有保存的回调请求。
        if (list->iter)
        {
            // 释放旧函数的持久引用，后续结果改用新函数。
            delete list->iter;
        }
        // 保存新回调以及所属客户端的异步上下文。
        list->iter = new NodeVitastorRequest(list->kv->cli, info[0].As<v8::Function>());
    }
    // 空句柄可能来自显式关闭，也可能来自创建遍历失败。
    if (!list->handle)
    {
        // Already closed
        // 有结果接收者时才报告游标不可用。
        if (list->iter)
        {
            // 先取出本次要通知的请求。
            auto req = list->iter;
            // 调用 JS 前腾空回调位置，允许重入时安装新函数。
            list->iter = NULL;
            // 恢复用于报告失效游标的回调。
            Nan::Callback nanCallback(Nan::New(req->callback));
            // 失效路径只返回一个错误参数。
            v8::Local<v8::Value> args[1];
            // 以负的无效参数错误码标识无法继续遍历。
            args[0] = Nan::New<v8::Int32>(-EINVAL);
            // 在当前调用中直接通知游标错误。
            nanCallback.Call(1, args, req);
            // 失效路径不再保留本次回调供复用。
            delete req;
        }
        // 没有可用句柄时绝不调用底层推进接口。
        return;
    }

    // 为即将发生的遍历回调额外保留父数据库。
    list->kv->Ref();
    // 请求底层返回下一项，完成函数通过游标指针访问当前回调。
    list->kv->dbw->list_next(list->handle, [list](int res, const std::string & key, const std::string & value)
    {
        // 完成时取出当时保存在游标上的迭代请求。
        auto req = list->iter;
        // 先移走旧回调，便于 JS 重入时登记替代函数。
        list->iter = NULL;
        // 为本次键值交付建立临时句柄作用域。
        Nan::HandleScope scope;
        // 没有登记回调时仍可推进游标，但不向 JS 交付该项。
        if (req)
        {
            // 恢复本次使用的 JS 迭代函数。
            Nan::Callback nanCallback(Nan::New(req->callback));
            // 准备状态、键和值三个返回位置。
            v8::Local<v8::Value> args[3];
            // 状态直接使用整数，成功为零，遍历结束可为负的不存在错误码。
            args[0] = Nan::New<v8::Int32>(res);
            // 成功时返回当前字符串键，失败时键位置为 null。
            args[1] = !res ? v8::Local<v8::Value>(Nan::New<v8::String>(key).ToLocalChecked()) : v8::Local<v8::Value>(Nan::Null());
            // 成功时返回当前字符串值，失败时值位置为 null。
            args[2] = !res ? v8::Local<v8::Value>(Nan::New<v8::String>(value).ToLocalChecked()) : v8::Local<v8::Value>(Nan::Null());
            // 交付本项期间调用者可能再次推进或更换回调。
            nanCallback.Call(3, args, req);
            // 回调返回后检查重入调用是否已经安装新的请求。
            if (list->iter)
                // 已有替代函数时销毁刚执行完的旧请求。
                delete req;
            // 没有新请求时保留旧函数供下次无参推进复用。
            else
                // 将刚使用的请求重新放回游标的回调位置。
                list->iter = req;
        }
        // 本次结果处理完毕后解除对父数据库的额外引用。
        list->kv->Unref();
    });
// 旧版接口需要绑定层推动遍历产生的事件。
#if !defined VITASTOR_C_API_VERSION || VITASTOR_C_API_VERSION < 5
    // 经父数据库所属的客户端推进下一项查询。
    vitastor_c_uring_handle_events(list->kv->cli->c);
#endif
}

// close()
// 显式结束遍历并解除游标保存的结果函数。
NAN_METHOD(NodeVitastorKVListing::Close)
{
    TRACE("NodeVitastorKVListing::Close");

    // 从 JS 接收者恢复待关闭的游标对象。
    NodeVitastorKVListing* list = Nan::ObjectWrap::Unwrap<NodeVitastorKVListing>(info.This());

    // 只有仍持有底层句柄时才发送关闭请求。
    if (list->handle)
    {
        // 让数据库释放或安排释放当前遍历状态。
        list->kv->dbw->list_close(list->handle);
        // 立即清空句柄，使后续推进识别已关闭状态。
        list->handle = NULL;
    }
    // 检查是否仍有可复用的 JS 迭代请求。
    if (list->iter)
    {
        // 释放当前保存的迭代函数及其异步上下文。
        delete list->iter;
        // 清空回调位置，重复关闭时不会再次删除同一请求。
        list->iter = NULL;
    }
}
