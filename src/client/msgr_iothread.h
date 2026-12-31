// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#include <mutex>
#include <condition_variable>
#include <thread>

#include "ringloop.h"

// 将一次网络提交的描述和完成回调打包，跨过调用者栈帧的生命周期。
struct iothread_sqe_t
{
    // 保存收发参数的副本，其中的消息头指针仍指向连接侧存储。
    io_uring_sqe sqe;
    // 暂存从调用者移入的完成数据，取队后再移入工作环的槽位。
    ring_data_t data;
};

// 将网络提交交给独立线程，通过主循环监听工作环并分发完成回调。
class msgr_iothread_t
{
protected:
    // 工作线程从此环取槽并提交，主线程从同一环收取完成项。
    ring_loop_t ring;
    // 借用消息器的主环，首次登记后用于反复续订完成通知。
    ring_loop_i *outer_loop = NULL;
    // 当前外层轮询的回调槽，未登记或本次轮询完成后为空。
    ring_data_t *outer_loop_data = NULL;
    // 工作环注册的事件描述符，初始负值表示尚无可监听的通知通道。
    int eventfd = -1;
    // 停止请求一旦置位，工作线程不再取队，外层回调不再续订。
    bool stopped = false;
    // 串行化生产者追加、工作线程搬取以及停止路径对等待条件的修改。
    std::mutex mu;
    // 队列从空变为非空或收到停止请求时，唤醒等待中的工作线程。
    std::condition_variable cond;
    // 按入队顺序保存尚未搬进工作环的请求，槽位不足时保留剩余项。
    std::vector<iothread_sqe_t> queue;
    // 执行提交循环的线程，由首次停止调用负责等待其退出。
    std::thread thread;

    // 分批取得工作环槽位并提交收发，完成回调由外层环驱动。
    void run();
public:

    // 创建多线程工作环、启动提交线程并注册完成事件描述符。
    msgr_iothread_t();
    // 释放成员前停止线程并解除待完成轮询对本对象的引用。
    ~msgr_iothread_t();

    // 调用者通过 user_data 提供可移出的回调数据，消息缓冲须另行保持有效。
    void add_sqe(io_uring_sqe & sqe);
    // 请求退出并等待提交线程结束，不承诺排空尚未提交的队列。
    void stop();
    // 将完成通知绑定到指定主环，后续续订必须继续使用该环。
    void add_to_ringloop(ring_loop_i *outer_loop);
};
