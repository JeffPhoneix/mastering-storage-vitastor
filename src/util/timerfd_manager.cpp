// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#undef NDEBUG
#include <assert.h>
#include <unistd.h>
#include <errno.h>
#include <string.h>
#include <sys/timerfd.h>
#include <sys/poll.h>
#include <sys/epoll.h>
#include <string>
#include <stdexcept>
#include "timerfd_manager.h"

// 根据是否提供 fd 注册入口选择内核唤醒或手动推进时间。
timerfd_manager_t::timerfd_manager_t(std::function<void(int, bool, std::function<void(int, int)>)> set_fd_handler)
{
    // 保存注册入口，析构时还要通过它撤销捕获本对象的回调。
    this->set_fd_handler = set_fd_handler;
    // 当前没有逻辑任务，也没有安排到期等待。
    wait_state = 0;
    // FIXME: Use timerfd_interval based directly on io_uring
    // 没有外部监听服务时保持 timerfd 为 -1，改用 cur 计时。
    if (set_fd_handler)
    {
        // 用单调时钟衡量间隔，非阻塞读取避免过期的就绪通知卡住事件循环。
        timerfd = timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK);
        // 已选择真实计时模式，创建失败时直接报告错误。
        if (timerfd < 0)
        {
            throw std::runtime_error(std::string("timerfd_create: ") + strerror(errno));
        }
        // 只订阅可读通知，所有逻辑任务通过同一个 timerfd 唤醒。
        set_fd_handler(timerfd, false, [this](int fd, int events)
        {
            // 收到事件后实际读取到期计数，再决定是否触发选中任务。
            handle_readable();
        });
    }
}

// 在管理器失效前移除指向自身的事件处理器并释放内核资源。
timerfd_manager_t::~timerfd_manager_t()
{
    // 手动计时模式没有注册 fd，无需向外部事件循环注销。
    if (timerfd >= 0)
    {
        // 先删除处理器，防止后续事件再通过旧 fd 进入本对象。
        set_fd_handler(timerfd, false, NULL);
        // 监听撤销后关闭所有逻辑任务共用的内核定时器。
        close(timerfd);
    }
}

// 从原定时刻推进一个周期，回调耗时不会直接平移后续期限。
void timerfd_manager_t::inc_timer(timerfd_timer_t & t)
{
    // 微秒间隔中的整秒部分先累加到目标秒数。
    t.next.tv_sec += t.micros/1000000;
    // 不足一秒的微秒余量乘 1000 后并入纳秒字段。
    t.next.tv_nsec += (t.micros%1000000)*1000;
    // 原有纳秒与本次余量相加可能跨过一秒边界。
    if (t.next.tv_nsec >= 1000000000)
    {
        // 向秒字段进一位，同时只在纳秒字段保留不足一秒的余数。
        t.next.tv_sec++;
        t.next.tv_nsec -= 1000000000;
    }
}

// 为按毫秒配置超时的业务方提供统一的注册入口。
int timerfd_manager_t::set_timer(uint64_t millis, bool repeat, std::function<void(int)> callback)
{
    // 每毫秒换算成 1000 微秒，沿用重复标志、回调和返回的任务编号。
    return set_timer_us(millis*1000, repeat, callback);
}

// 按当前时钟建立逻辑任务，并重新安排所有任务中最近的一次唤醒。
int timerfd_manager_t::set_timer_us(uint64_t micros, bool repeat, std::function<void(int)> callback)
{
    // 先分配独立编号，后续即使向量重排也可按此编号取消任务。
    int timer_id = id++;
    timespec start;
    // 新任务的起点必须与之后判断到期使用同一时间来源。
    if (timerfd >= 0)
    {
        // 真实计时模式使用与 timerfd 一致的单调时钟。
        clock_gettime(CLOCK_MONOTONIC, &start);
    }
    else
    {
        // 手动模式在当前累计时间上安排新任务，不读取系统时钟。
        start = cur;
    }
    // 把任务状态和回调副本保存在向量中，待触发或显式取消。
    timers.push_back({
        .id = timer_id,
        // 保存原始微秒间隔，首次和后续周期都按此值推进。
        .micros = micros,
        .start = start,
        // 先以注册时刻作为基准，入表后再累加首次等待间隔。
        .next = start,
        // 到期时据此决定保留任务还是在回调前删除。
        .repeat = repeat,
        .callback = callback,
    });
    // 将新任务的 next 从起点推进到首次应触发的绝对时刻。
    inc_timer(timers[timers.size()-1]);
    // 新任务可能比原来的最近项更早，重选时禁止同步调用业务回调。
    set_nearest(false);
    // 调用方保存该编号，稍后可取消任务或与回调参数核对。
    return timer_id;
}

// 按稳定编号移除逻辑任务，并修正删除造成的最近项下标变化。
void timerfd_manager_t::clear_timer(int timer_id)
{
    // 任务按插入顺序存放，逐项查找，未命中时不更改现有等待。
    for (int i = 0; i < timers.size(); i++)
    {
        // 匹配调用方持有的编号，不能直接把编号当作向量位置。
        if (timers[i].id == timer_id)
        {
            // 移除该任务和表内回调，其后的元素会向前移动一格。
            timers.erase(timers.begin()+i, timers.begin()+i+1);
            // 删除的恰好是当前选中项时，旧等待目标已经失效。
            if (nearest == i)
            {
                // 先撤销下标，避免误把前移到此处的任务当成原来的最近项。
                nearest = -1;
                // 清除旧目标对应的等待标志，后续由重选结果更新。
                wait_state = wait_state & ~1;
            }
            // 删除位置位于最近项之前时，最近任务本身依然存在。
            else if (nearest > i)
            {
                // 跟随向量前移调整下标，使其继续指向同一任务。
                nearest--;
            }
            // 按剩余任务重新安排等待，取消操作本身不内联触发其他任务。
            set_nearest(false);
            // 目标编号已经移除，无需继续扫描后面的任务。
            break;
        }
    }
}

// 选出最近的绝对期限，按调用场景补发到期任务或安排下一次相对等待。
void timerfd_manager_t::set_nearest(bool trigger_inline)
{
    // 内联回调可能增删任务，已有外层重选流程时不再递归扫描。
    if (onstack > 0)
    {
        // Prevent re-entry
        // 表的改动已经生效，外层回调返回后会从头选取。
        return;
    }
    // 在扫描和内联触发期间保持重入标记，跨多次补发沿用同一层。
    onstack++;
again:
    // 初次进入和每次内联回调返回后都重新检查任务表是否已空。
    if (!timers.size())
    {
        // 空表没有可供下一次可读通知触发的目标。
        nearest = -1;
        // 全零的首次到期时间用于解除已有的内核计时。
        itimerspec exp = {};
        // 只有真实计时模式需要停掉内核等待，手动模式直接更新本地状态。
        if (timerfd >= 0 && timerfd_settime(timerfd, 0, &exp, NULL))
        {
            // 停表失败时最近项已清空，异常会中断后续状态更新。
            throw std::runtime_error(std::string("timerfd_settime: ") + strerror(errno));
        }
        // 没有待触发任务时清除等待低位。
        wait_state = wait_state & ~1;
    }
    else
    {
        // 非空表先以首项为候选，后面只接受更早的期限。
        nearest = 0;
        // 从第二项开始扫描所有任务，每轮保留目前最早的下标。
        for (int i = 1; i < timers.size(); i++)
        {
            // 先比较秒，同秒再比较纳秒，期限相同则保留向量中靠前的任务。
            if (timers[i].next.tv_sec < timers[nearest].next.tv_sec ||
                timers[i].next.tv_sec == timers[nearest].next.tv_sec &&
                timers[i].next.tv_nsec < timers[nearest].next.tv_nsec)
            {
                // 后续比较和最终编程都改用更早的这项。
                nearest = i;
            }
        }
        timespec now;
        // 选定目标后重新取当前时间，把扫描和此前回调耗时计入到期判断。
        if (timerfd >= 0)
        {
            // 与注册时使用同一单调时钟，便于直接相减。
            clock_gettime(CLOCK_MONOTONIC, &now);
        }
        else
        {
            // 手动模式只承认 tick 已经累积的时间。
            now = cur;
        }
        // 从最近任务的绝对期限构造下一次内核等待参数。
        itimerspec exp = {
            // 内核只安排一次唤醒，逻辑周期由任务表自行推进。
            .it_interval = { 0 },
            // 复制目标时刻，下面换算相对时间时保留表内的原定期限。
            .it_value = timers[nearest].next,
        };
        // 分别减去当前秒和纳秒，得到距最早期限的剩余时间。
        exp.it_value.tv_sec -= now.tv_sec;
        exp.it_value.tv_nsec -= now.tv_nsec;
        // 纳秒差为负时从秒字段借一秒，再判断总时间是否已经到期。
        if (exp.it_value.tv_nsec < 0)
        {
            // 把借出的一秒换成十亿纳秒，保持总时间差不变。
            exp.it_value.tv_sec--;
            exp.it_value.tv_nsec += 1000000000;
        }
        // 剩余时间为零也算到期，不能把零值直接交给内核作为立即唤醒。
        if (exp.it_value.tv_sec < 0 || exp.it_value.tv_sec == 0 && exp.it_value.tv_nsec <= 0)
        {
            // It already happened - set minimal timeout
            // 可读事件和手动推进允许立即补发，注册与取消路径则推迟执行。
            if (trigger_inline)
            {
                // 先消费当前最早的一次到期，回调期间任务表可能继续变化。
                trigger_nearest();
                // 从更新后的任务表重新选取，落后多个周期时可能连续补发。
                goto again;
            }
            // 禁止内联时用 1 纳秒代替零延迟，避免真实 timerfd 被解除。
            exp.it_value = { .tv_sec = 0, .tv_nsec = 1 };
        }
        // 真实模式按相对时间安排单次唤醒，手动模式保留目标等待下一次 tick。
        if (timerfd >= 0 && timerfd_settime(timerfd, 0, &exp, NULL))
        {
            // 设置失败直接抛出异常，已经计算的最近项和任务表不会自动回滚。
            throw std::runtime_error(std::string("timerfd_settime: ") + strerror(errno));
        }
        // 记录当前有等待目标，手动模式同样设置这一低位。
        wait_state = wait_state | 1;
    }
    // 正常完成重选后释放重入标记，允许下次独立调整期限。
    onstack--;
}

// 处理一次 timerfd 就绪通知，再按实际期限补发其余到期任务。
void timerfd_manager_t::handle_readable()
{
    // 内核用一个 64 位计数报告自上次读取以来的到期次数。
    uint64_t n;
    // 一次读取 8 字节以消费通知，后续按逻辑期限决定补发数量。
    size_t res = read(timerfd, &n, 8);
    // 只有读到完整计数且仍有选中任务时才直接触发一次。
    if (res == 8 && nearest >= 0)
    {
        // 先交付此前选定的最近任务，不按内核计数重复调用同一个回调。
        trigger_nearest();
    }
    // 本次通知处理结束，清除旧等待记录。
    wait_state = 0;
    // 即使读取失败或选中项已取消，也重查期限并允许当场补发。
    set_nearest(true);
}

// 在业务回调可修改任务表之前，先完成本次到期的状态转换。
void timerfd_manager_t::trigger_nearest()
{
    // 保存稳定编号，后面删除向量元素后仍能通知原任务。
    int nearest_id = timers[nearest].id;
    // 复制回调，避免删除任务或回调内修改向量使当前调用目标失效。
    auto cb = timers[nearest].callback;
    // 重复任务保留在表中，一次性任务在通知前退出。
    if (timers[nearest].repeat)
    {
        // 从上次期限前移一个周期，若仍落后于当前时间，外层可继续补发。
        inc_timer(timers[nearest]);
    }
    else
    {
        // 一次性任务已经消费，回调期间再次重选也不会重复命中它。
        timers.erase(timers.begin()+nearest, timers.begin()+nearest+1);
    }
    // 原目标已经推进或删除，旧下标不再代表下一次最早期限。
    nearest = -1;
    // 用保存的编号通知业务方，重复任务可在这里取消自己的后续周期。
    cb(nearest_id);
}

// 在没有内核定时器时累计外部给出的时间增量，并同步派发到期任务。
void timerfd_manager_t::tick(timespec passed)
{
    // 手动时间只能用于未创建 timerfd 的实例，避免混用两套时钟。
    assert(timerfd == -1);
    // 将经过的整秒和纳秒分别加入当前累计时刻。
    cur.tv_sec += passed.tv_sec;
    cur.tv_nsec += passed.tv_nsec;
    // 纳秒累计跨过的完整秒数并入秒字段。
    cur.tv_sec += (cur.tv_nsec / 1000000000);
    // 只保留不足一秒的纳秒余量，便于与绝对期限逐字段比较。
    cur.tv_nsec = (cur.tv_nsec % 1000000000);
    // 按推进后的时间连续触发到期任务，直到表为空或最早期限仍在未来。
    set_nearest(true);
}
