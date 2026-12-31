// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#pragma once

#ifndef _LARGEFILE64_SOURCE
#define _LARGEFILE64_SOURCE
#endif

#undef NDEBUG
#include <assert.h>
#include <string.h>
#include <liburing.h>

#include <string>
#include <functional>
#include <vector>
#include <map>
#include <mutex>

// OSD 和客户端默认按 1024 个提交项申请环，实际容量由初始化结果给出。
#define RINGLOOP_DEFAULT_SIZE 1024

// 每个已领用的提交项通过 user_data 关联一份跨完成通知保留的上下文。
struct ring_data_t
{
    // 单段读写可把缓冲区地址和字节长度直接放在上下文中。
    struct iovec iov; // for single-entry read/write operations
    // 保存本次完成项的结果，负值表示错误，非负值的含义取决于操作。
    int res;
    // 同一请求已经收到过带 MORE 的通知时，后续回调可据此识别前次结果。
    bool prev: 1;
    // 本次通知之后仍有完成项时，发送方要继续保留相关资源。
    bool more: 1;
    // 由提交方填写，末次通知传入的是只在本次调用期间有效的栈上副本。
    std::function<void(ring_data_t*)> callback;
};

// 常驻消费者在完成项分发后推进各自的请求队列。
struct ring_consumer_t
{
    // 注册者提供每轮入口，并负责让该对象在注册期间保持有效。
    std::function<void(void)> loop;
};

// 块存储和消息层通过同一接口申请提交项、调度消费者并接收完成通知。
class __attribute__((visibility("default"))) ring_loop_i
{
public:
    // 允许持有接口指针的调用方析构具体事件环。
    virtual ~ring_loop_i() = default;
    // 注册借用的消费者指针，后续轮次会调用其 loop。
    virtual void register_consumer(ring_consumer_t *consumer) = 0;
    // 消费者销毁前应撤销注册，避免后续轮次再访问它。
    virtual void unregister_consumer(ring_consumer_t *consumer) = 0;
    // 为外部事件循环取得完成通知描述符，失败返回负错误码。
    virtual int register_eventfd() = 0;
    // 领用带上下文的提交项，返回空指针时调用方需推迟准备请求。
    virtual io_uring_sqe* get_sqe() = 0;
    // 把回调排到消费者执行后的阶段，避免在当前调用栈直接执行。
    virtual void set_immediate(const std::function<void()> & cb) = 0;
    // 交出已准备的提交项，具体操作结果随后由完成回调接收。
    virtual int submit() = 0;
    // 等待完成队列出现可取项，实际分发留给 loop。
    virtual int wait() = 0;
    // 为准备一批操作的调用方估算提交项与上下文共同允许的余量。
    virtual unsigned space_left() = 0;
    // 查询是否请求再跑消费者，不能据此统计内核在途请求。
    virtual bool has_work() = 0;
    // 消息层据此决定能否进一步按配置选择零拷贝发送。
    virtual bool has_sendmsg_zc() = 0;
    // 分发已到达的完成结果，再推进注册的消费者。
    virtual void loop() = 0;
    // 请求继续调度消费者，调用方不能依赖它中断阻塞等待。
    virtual void wakeup() = 0;
    // 在尝试准备一组提交项之前记录队尾位置。
    virtual unsigned save() = 0;
    // 放弃保存位置之后尚未提交的一组操作，不能用来取消在途请求。
    virtual void restore(unsigned sqe_tail) = 0;
};

// 用 io_uring 驱动完成队列，并以固定数量的上下文限制在途操作。
class __attribute__((visibility("default"))) ring_loop_t: public ring_loop_i
{
    // 前一队列接收新任务，后一队列隔离当前正在执行的一批回调。
    std::vector<std::function<void()>> immediate_queue, immediate_queue2;
    // 按注册顺序保存外部消费者，环不负责销毁这些对象。
    std::vector<ring_consumer_t*> consumers;
    // 初始化后保持槽位地址稳定，内核完成项通过该地址找回请求。
    std::vector<ring_data_t> ring_datas;
    // 栈尾给出下一个可领用的上下文下标，末次完成或回退时归还。
    std::vector<int> free_ring_data;
    // 多线程模式下协调领用与完成回收，业务回调在解锁后执行。
    std::mutex mu;
    // 构造时决定领用和回收路径是否使用互斥锁。
    bool mt;
    // 外层正在分发时拒绝嵌套进入同一个事件环。
    bool in_loop;
    // 消费者轮次开始时清零，轮内 wakeup 会要求再遍历一轮。
    bool loop_again;
    // 提交队列和完成队列共用这一份 liburing 环状态。
    struct io_uring ring;
    // 外部轮询器可监听此完成通知 fd，负值表示尚未注册。
    int ring_eventfd = -1;
    // 只有探测到 SENDMSG_ZC 操作码才开放零拷贝能力。
    bool support_zc = false;
public:
    // qd 按提交项计数，两个开关分别启用局部互斥和 128 字节提交项。
    ring_loop_t(int qd, bool multithreaded = false, bool sqe128 = false);
    // 释放环和通知描述符，析构过程不再调度业务完成回调。
    ~ring_loop_t();
    // 重复注册同一指针会把它移到消费者队尾。
    void register_consumer(ring_consumer_t *consumer);
    // 按对象地址移除消费者，未注册时保持队列不变。
    void unregister_consumer(ring_consumer_t *consumer);
    // 首次注册完成通知后主动检查一次环，后续调用复用同一 fd。
    int register_eventfd();

    // 返回的 SQE 已绑定 ring_data_t，调用方负责填写操作和回调。
    io_uring_sqe* get_sqe();
    // 保存回调副本，供消费者返回后的批次执行。
    inline void set_immediate(const std::function<void()> & cb)
    {
        // 执行中的批次已经换出，新加入的任务进入下一批。
        immediate_queue.push_back(cb);
        // 若本轮最后一批又排入任务，请求再遍历消费者。
        wakeup();
    }
    // 将当前积累的 SQE 一并交给内核。
    inline int submit()
    {
        // 原样返回提交数量或负错误码，读写结果另从 CQE 取得。
        return io_uring_submit(&ring);
    }
    // 主循环无事可做时在这里等待完成通知。
    inline int wait()
    {
        struct io_uring_cqe *cqe;
        // 仅等待并取得指针，保留该完成项供下一次 loop 消费。
        return io_uring_wait_cqe(&ring, &cqe);
    }
    // 同时考虑内核尚未取走的提交项和仍被请求占用的上下文。
    unsigned space_left();
    // 向外部驱动者暴露继续调度请求。
    inline bool has_work()
    {
        // 此处只读轮次标志，不探测完成队列。
        return loop_again;
    }
    // 返回构造期间缓存的发送能力，避免逐次发送时探测。
    inline bool has_sendmsg_zc()
    {
        // 探测不可用时保留默认的普通发送路径。
        return support_zc;
    }

    // 同一次调用先收割完成项，再按请求重复运行消费者。
    void loop();
    // 只设置下一轮标志，不向完成通知 fd 写入数据。
    void wakeup();

    // 保存未提交队列的逻辑尾计数，供当前批次失败时回退。
    unsigned save();
    // 归还这段提交项绑定的上下文，再恢复保存的队尾。
    void restore(unsigned sqe_tail);
};
