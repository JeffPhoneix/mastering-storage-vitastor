// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#include <stdexcept>
#include <sys/poll.h>
#include <unistd.h>

#include "messenger.h"
#include "msgr_iothread.h"

// 为一组网络连接建立独立的提交环和工作线程，完成通知仍接回主循环。
msgr_iothread_t::msgr_iothread_t():
    // 使用默认队列深度并启用多线程保护，提交和回收槽位发生在不同线程。
    ring(RINGLOOP_DEFAULT_SIZE, true),
    // 成员初始化时就启动提交线程，尚无任务时它会等待队列通知。
    thread(&msgr_iothread_t::run, this)
{
    // 将工作环的完成事件汇集到一个可由外层环监听的描述符。
    eventfd = ring.register_eventfd();
    // 注册失败返回负错误码，此时无法通过外层环驱动完成回调。
    if (eventfd < 0)
    {
        // 将负值转回错误号，报告创建完成通知通道失败的原因。
        throw std::runtime_error(std::string("failed to register eventfd: ") + strerror(-eventfd));
    }
}

// 销毁工作环的成员之前，先结束使用该环的提交线程。
msgr_iothread_t::~msgr_iothread_t()
{
    // 显式停止过的实例也可进入析构，停止标志会挡住重复回收。
    stop();
}

// 接收收发路径在栈上准备的提交项，把完成回调一并交给工作线程。
void msgr_iothread_t::add_sqe(io_uring_sqe & sqe)
{
    // 与工作线程搬取队首共用一把锁，避免追加时队列扩容使取项位置失效。
    mu.lock();
    // 复制提交描述并移入栈上回调数据，消息头及其指向的缓冲仍由连接侧维持。
    queue.push_back((iothread_sqe_t){ .sqe = sqe, .data = std::move(*(ring_data_t*)sqe.user_data) });
    // 只有从空队列变为一项时，才需要唤醒可能正在等待的提交线程。
    if (queue.size() == 1)
    {
        // 通知等待者有新收发请求，实际取项要等生产者释放队列锁。
        cond.notify_all();
    }
    // 入队和是否唤醒的判断都已完成，允许工作线程取走这一批。
    mu.unlock();
}

// 停止继续取队，解除外层轮询对本对象的回调依赖并等待线程退出。
void msgr_iothread_t::stop()
{
    // 与工作线程检查等待条件互斥，避免它错过停止通知后继续睡眠。
    mu.lock();
    // 首次停止已接管描述符和线程，后续调用不再重复关闭或等待。
    if (stopped)
    {
        // 早退前归还队列锁，让尚在退出过程中的工作线程可以重新取锁。
        mu.unlock();
        return;
    }
    // 先发布退出条件，工作线程下次取锁时即使队列非空也会返回。
    stopped = true;
    // 外层环还挂有轮询时，其回调原本捕获了即将被销毁的对象。
    if (outer_loop_data)
    {
        // 将该槽改为空回调，使迟到的轮询完成不再通过 this 访问工作环。
        outer_loop_data->callback = [](ring_data_t*){};
    }
    // 空队列上的等待者也必须醒来检查停止标志。
    cond.notify_all();
    // 关闭用于向外层环传递完成通知的描述符。
    close(eventfd);
    // 等待线程结束前先解锁，否则被唤醒的线程无法重新取锁退出。
    mu.unlock();
    // 等到提交线程返回，这里没有逐项等待网络请求完成。
    thread.join();
}

// 在主循环登记一次工作环可读通知，每次完成后由回调续订。
void msgr_iothread_t::add_to_ringloop(ring_loop_i *outer_loop)
{
    // 首次绑定后只允许在同一个外层环重新布置轮询。
    assert(!this->outer_loop || this->outer_loop == outer_loop);
    // 从外层环领取监听槽，网络收发本身使用工作环的槽位。
    io_uring_sqe *sqe = outer_loop->get_sqe();
    // 此处要求立即取得槽位，没有像工作队列那样保留待重试项。
    assert(sqe != NULL);
    // 保存外层环，供本轮通知完成后继续监听。
    this->outer_loop = outer_loop;
    // 记录这次轮询的回调槽，停止时可替换仍在等待的回调。
    this->outer_loop_data = ((ring_data_t*)sqe->user_data);
    // 工作环产生完成事件后，eventfd 可读会触发外层环的轮询完成。
    io_uring_prep_poll_add(sqe, eventfd, POLLIN);
    // 由外层环执行此回调，使后续收发结果在主线程分发。
    outer_loop_data->callback = [this](ring_data_t *data)
    {
        // 负值表示轮询自身失败，不能把它当作某次收发的字节数。
        if (data->res < 0)
        {
            // 将轮询错误抛给外层调用者，本次不再续订监听。
            throw std::runtime_error(std::string("eventfd poll failed: ") + strerror(-data->res));
        }
        // 本次轮询已经完成，旧槽位可能已由外层环回收。
        outer_loop_data = NULL;
        // 已请求停止时既不重新监听，也不再进入工作环分发完成事件。
        if (stopped)
        {
            return;
        }
        // 先准备下一次轮询，再处理当前积累的完成项。
        add_to_ringloop(this->outer_loop);
        // 读取事件计数、消费工作环的完成项并调用对应的收发回调。
        ring.loop();
    };
}

// 工作线程按队列顺序把收发请求搬进自己的环，回调留给主循环执行。
void msgr_iothread_t::run()
{
    // 每轮尽量装满可用提交槽，未搬完的请求留到下一轮。
    while (true)
    {
        {
            // 在同一临界区检查停止条件并搬取队列，避免与生产者追加交错。
            std::unique_lock<std::mutex> lk(mu);
            // 仅在仍允许运行且没有待提交项时等待，醒来后重新核对两个条件。
            while (!stopped && !queue.size())
                // 等待期间放开队列锁，允许入队或停止路径改变条件并通知。
                cond.wait(lk);
            // 停止优先于取队，尚未搬入环的条目不会在这里继续提交。
            if (stopped)
                return;
            // 记录已经转交给工作环的连续队首项数。
            int i = 0;
            // 逐项申请工作环槽位，保持同一队列中的提交顺序。
            for (; i < queue.size(); i++)
            {
                // 工作环为新提交项配套分配可存放完成回调的数据槽。
                io_uring_sqe *sqe = ring.get_sqe();
                // 暂无空槽时停止搬取，当前项及后续项仍在队列中。
                if (!sqe)
                    break;
                // 先记住工作环分配的地址，整份复制提交描述会覆盖这个字段。
                ring_data_t *data = ((ring_data_t*)sqe->user_data);
                // 将回调及其捕获的连接信息移入工作环管理的长期槽位。
                *data = std::move(queue[i].data);
                // 沿用收发路径准备好的描述符、消息头地址及调用标志。
                *sqe = queue[i].sqe;
                // 用工作环槽位替换原先指向调用者栈内数据的地址。
                sqe->user_data = (uint64_t)data;
            }
            // 仅移除已经搬入环的前 i 项，取槽失败时保留未交接的尾部。
            queue.erase(queue.begin(), queue.begin()+i);
        }
        // We only want to offload sendmsg/recvmsg. Callbacks will be called in main thread
        // 队列锁已释放，提交期间主线程仍可追加请求；完成结果另由外层轮询取得。
        ring.submit();
    }
}

// 消息器初始化时在已有主环且配置线程数为正的条件下建立提交线程。
void osd_messenger_t::init_iothreads()
{
    // 每个配置名额对应一个工作环，收发路径随后按连接描述符取余选取。
    for (int i = 0; i < iothread_count; i++)
    {
        // 构造时启动线程并注册该工作环的完成通知。
        auto iot = new msgr_iothread_t();
        // 保存实例，供收发分配请求及消息器析构时统一回收。
        iothreads.push_back(iot);
        // 把这个工作环的完成事件接到消息器共用的主环。
        iot->add_to_ringloop(ringloop);
    }
}

// 消息器析构清理连接后，逐个停止并释放提交线程。
void osd_messenger_t::destroy_iothreads()
{
    // 未启用独立提交线程时没有工作环需要回收。
    if (iothreads.size())
    {
        // 遍历创建时登记的实例，每个实例都持有独立的线程和通知描述符。
        for (auto iot: iothreads)
        {
            // 析构会先停止取队并等待该线程退出，再销毁工作环。
            delete iot;
        }
        // 去掉已释放的指针，后续不再按旧线程数量选择提交目标。
        iothreads.clear();
    }
}
