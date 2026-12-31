// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#include <sys/epoll.h>
#include <sys/poll.h>
#include <poll.h>
#include <unistd.h>
#include <stdexcept>

#include "epoll_manager.h"

// 单次最多取出 64 个就绪事件，取满时继续非阻塞读取下一批。
#define MAX_EPOLL_EVENTS 64

// 建立 fd 汇总入口和定时服务，并按需接入 io_uring。
epoll_manager_t::epoll_manager_t(ring_loop_t *ringloop)
{
    // 保存可选的外部环，后续补挂与析构都依赖这个对象。
    this->ringloop = ringloop;
    // 首次监听尚未尝试，暂时没有因缺槽而推迟的任务。
    this->pending = false;

    // 创建一个 epoll 实例，套接字和计时器共用它汇报就绪状态。
    epoll_fd = epoll_create(1);
    // 无法建立汇总入口时停止构造，后续 fd 无处注册。
    if (epoll_fd < 0)
    {
        throw std::runtime_error(std::string("epoll_create: ") + strerror(errno));
    }

    // 将注册和撤销操作转回本管理器，使 timerfd 也走统一的事件派发路径。
    tfd = new timerfd_manager_t([this](int fd, bool wr, std::function<void(int, int)> handler) { set_fd_handler(fd, wr, handler); });

    // 无环模式留给外部调用 handle_events，有环模式主动建立监听。
    if (ringloop)
    {
        // 在消费者阶段给此前未能分配 SQE 的监听一次重试机会。
        consumer.loop = [this]()
        {
            // 已有监听时无需重复提交，避免同一来源被反复挂起。
            if (pending)
                // 重新申请槽位，成功后再提取积压的就绪事件。
                handle_uring_event();
        };
        // 先注册重试入口，让首次申请失败也有后续调度路径。
        ringloop->register_consumer(&consumer);
        // 不等下一轮消费者遍历，立即尝试提交第一次监听。
        handle_uring_event();
    }
}

// 按依赖顺序撤销消费者、定时服务和 epoll 描述符。
epoll_manager_t::~epoll_manager_t()
{
    // 只有接入事件环的实例才注册过补挂消费者。
    if (ringloop)
    {
        // 停止消费者阶段的重试，此调用本身不会取消已提交的 poll。
        ringloop->unregister_consumer(&consumer);
    }
    // 定时器析构需要回调本对象注销 fd，此时 epoll 必须仍然有效。
    if (tfd)
    {
        // 让计时器管理器自行撤销监听并关闭 timerfd。
        delete tfd;
        // 清空已释放的定时服务指针。
        tfd = NULL;
    }
    // 最后释放汇总描述符，其他业务 fd 仍由各自持有方管理。
    close(epoll_fd);
}

// 暴露供外层轮询的 epoll 描述符，不转移关闭责任。
int epoll_manager_t::get_fd()
{
    // 返回汇总入口，具体就绪来源要由 handle_events 取出。
    return epoll_fd;
}

// 同步维护内核监听集合与按 fd 索引的业务回调表。
void epoll_manager_t::set_fd_handler(int fd, bool wr, std::function<void(int, int)> handler)
{
    // 非空回调要求建立或更新监听，空回调走下方删除分支。
    if (handler != NULL)
    {
        // 根据本地表是否已有该 fd 决定修改旧监听还是新增。
        bool exists = epoll_handlers.find(fd) != epoll_handlers.end();
        epoll_event ev;
        // 让 epoll 返回原 fd，派发时再查当前生效的回调。
        ev.data.fd = fd;
        // 默认边沿触发读和对端半关闭通知，调用方要求时再监听可写。
        ev.events = (wr ? EPOLLOUT : 0) | EPOLLIN | EPOLLRDHUP | EPOLLET;
        // 先更新内核兴趣集合，成功后才替换本地回调。
        if (epoll_ctl(epoll_fd, exists ? EPOLL_CTL_MOD : EPOLL_CTL_ADD, fd, &ev) < 0)
        {
            // 内核找不到对应注册项时清理本地旧记录，本次不改走新增。
            if (errno == ENOENT)
            {
                // The FD is probably already closed
                // 尝试移除残留监听，忽略此次清理的返回值。
                epoll_ctl(epoll_fd, EPOLL_CTL_DEL, fd, NULL);
                // 去掉失配的回调，防止后续按旧记录继续派发。
                epoll_handlers.erase(fd);
                // 此次注册到此结束，不安排初始就绪检查。
                return;
            }
            // 其他控制错误向调用方抛出，尚未写入新回调。
            throw std::runtime_error(std::string("epoll_ctl: ") + strerror(errno));
        }
        // 后续内核事件和延迟补发都从表中取得这份处理器。
        epoll_handlers[fd] = handler;
        // We use edge-triggered epoll so it may miss events which already happened
        // on the FD at the moment of adding it to epoll. So check for these with poll()
        // 用相同的读、写和半关闭兴趣集探测注册时已经存在的就绪状态。
        struct pollfd initpoll = { .fd = fd, .events = (short)((wr ? POLLOUT : 0) | POLLIN | POLLRDHUP) };
        // 超时为零，只检查此刻的状态，注册过程不等待新事件。
        int r = poll(&initpoll, 1, 0);
        // 探测失败时内核监听和本地回调都已更新，此处不回滚。
        if (r < 0)
            throw std::runtime_error(std::string("poll: ") + strerror(errno));
        // 已有就绪报告才安排补发，返回零时等后续边沿通知。
        if (r > 0)
        {
            // 只把可写、可读和对端半关闭位映射为 epoll 掩码。
            auto events = ((initpoll.revents & POLLOUT) ? EPOLLOUT : 0) |
                ((initpoll.revents & POLLIN) ? EPOLLIN : 0) |
                ((initpoll.revents & POLLRDHUP) ? EPOLLRDHUP : 0);
            // 用一次性 1 微秒定时任务延后交付快照，避免在注册栈内调用处理器。
            tfd->set_timer_us(1, false, [this, fd, events](int)
            {
                // 延后期间监听可能被替换或撤销，因此按 fd 重新查表。
                auto cb_it = epoll_handlers.find(fd);
                // 已注销的 fd 跳过补发，仍有记录时使用当前处理器。
                if (cb_it != epoll_handlers.end())
                {
                    auto & cb = cb_it->second;
                    // 传入注册时捕获的事件位，此处不会再次探测当前就绪状态。
                    cb(fd, events);
                }
            });
        }
    }
    // 空回调表示撤销监听，调用方仍负责关闭业务 fd。
    else
    {
        // 删除时允许内核记录已经消失，其他错误会阻止下方清表。
        if (epoll_ctl(epoll_fd, EPOLL_CTL_DEL, fd, NULL) < 0 && errno != ENOENT)
        {
            // 保留本地记录并向调用方报告未能撤销监听的原因。
            throw std::runtime_error(std::string("epoll_ctl: ") + strerror(errno));
        }
        // 清除派发入口，之后取到该 fd 的旧事件时将查不到处理器。
        epoll_handlers.erase(fd);
    }
}

// 为 epoll 汇总 fd 续挂一次性可读监听，然后处理已积累的事件。
void epoll_manager_t::handle_uring_event()
{
    // 下一次可读通知需要独立的提交项和完成上下文。
    io_uring_sqe *sqe = ringloop->get_sqe();
    // 没有槽位时暂不取走边沿事件，等监听可以续挂后再派发。
    if (!sqe)
    {
        // Don't handle epoll events until we manage to post the next event handler
        // otherwise we'll fall out of sync with EPOLLET
        // 记录尚未挂上监听，供已注册的消费者识别重试任务。
        pending = true;
        // 请求环继续调度消费者，让补挂路径再次检查可用槽位。
        ringloop->wakeup();
        // 保持事件留在 epoll 中，本次不进入 handle_events。
        return;
    }
    // 已领到槽位，消费者暂时无需再发起补挂。
    pending = false;
    // 复用环为此 SQE 绑定的上下文保存续挂回调。
    ring_data_t *data = ((ring_data_t*)sqe->user_data);
    // 环只监听 epoll 汇总入口可读，具体哪个业务 fd 就绪由 epoll 给出。
    io_uring_prep_poll_add(sqe, epoll_fd, POLLIN);
    // 单次 poll 完成后从回调进入下一次监听周期。
    data->callback = [this](ring_data_t *data)
    {
        // 除取消外的负结果视为监听失败，取消结果仍继续走续挂路径。
        if (data->res < 0 && data->res != -ECANCELED)
        {
            // 用完成项中的负错误码报告失败，本分支不会继续挂监听。
            throw std::runtime_error(std::string("epoll failed: ") + strerror(-data->res));
        }
        // 再申请下一份监听上下文，成功后才读取这一轮就绪事件。
        handle_uring_event();
    };
    // 先发起提交再取事件，此处没有检查提交数量或负错误码。
    ringloop->submit();
    // 立即提取当前就绪项，等待未来事件的工作留给环上的 poll。
    handle_events(0);
}

// 按批读取 epoll 就绪集合，将每项交给派发时仍注册的回调。
void epoll_manager_t::handle_events(int timeout)
{
    int nfds;
    // 每次系统调用最多填入这一批事件，满批时复用同一数组。
    epoll_event events[MAX_EPOLL_EVENTS];
    // 至少尝试读取一次，只有取满整批才继续检查剩余事件。
    do
    {
        // 首次按调用方给出的毫秒数等待，负返回值不会进入下方派发循环。
        nfds = epoll_wait(epoll_fd, events, MAX_EPOLL_EVENTS, timeout);
        // 后续批次只取已经就绪的事件，避免重复等待同一超时时间。
        timeout = 0;
        // 只遍历本次实际返回的条目，超时或出错时没有回调可执行。
        for (int i = 0; i < nfds; i++)
        {
            // 前面的回调可能改变其他 fd 的注册状态，每次派发前重新查表。
            auto cb_it = epoll_handlers.find(events[i].data.fd);
            // 同批中已被注销的事件直接跳过。
            if (cb_it != epoll_handlers.end())
            {
                auto & cb = cb_it->second;
                // 把内核返回的完整事件掩码交给当前 fd 的处理器。
                cb(events[i].data.fd, events[i].events);
            }
        }
    // 满批意味着可能还有未取出的事件，短批、超时或错误都结束本次处理。
    } while (nfds == MAX_EPOLL_EVENTS);
}
