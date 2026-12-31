// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#pragma once

#include <time.h>
#include <vector>
#include <functional>

// 每个逻辑定时任务独立保存期限和回调，所有任务共用一个内核计时入口。
struct timerfd_timer_t
{
    // 注册时分配的任务编号，取消和到期通知都使用它。
    int id;
    // 首次等待和后续重复使用同一个微秒间隔。
    uint64_t micros;
    // start 保留注册时刻，next 保存同一时钟下下一次应触发的绝对时刻。
    timespec start, next;
    // 为真时到期后推进一个周期，为假时回调前移除任务。
    bool repeat;
    // 到期时传入任务编号，回调可以据此取消后续周期。
    std::function<void(int)> callback;
};

// 在多个逻辑期限中选取最早项，支持真实 timerfd 和外部推进时间两种方式。
class __attribute__((visibility("default"))) timerfd_manager_t
{
    // 低位记录是否安排了等待，真正的到期选择依据 nearest 和任务期限。
    int wait_state = 0;
    // 非负时由内核定时器唤醒，保持 -1 时依靠 tick 推进。
    int timerfd = -1;
    // 最早任务在向量中的下标，-1 表示当前没有选中的任务。
    int nearest = -1;
    // 从 1 开始分配任务编号，向量元素移动不会改变已发出的编号。
    int id = 1;
    // 标记 set_nearest 正在执行，内联回调增删任务时由外层统一重选。
    int onstack = 0;
    // 保存所有尚未取消或消费完的任务，选取时按期限扫描。
    std::vector<timerfd_timer_t> timers;
    // 无内核计时器时从零开始累计外部传入的时间增量。
    timespec cur = {};

    // 在原定期限上累加一次微秒间隔并规范化纳秒字段。
    void inc_timer(timerfd_timer_t & t);
    // 重选最早期限，trigger_inline 决定是否当场执行已经到期的任务。
    void set_nearest(bool trigger_inline);
    // 更新选中任务的存续状态后，把编号交给它的回调。
    void trigger_nearest();
    // 消费 timerfd 的到期计数，再检查是否还有需要补发的任务。
    void handle_readable();
public:
    // 外部提供的 fd 注册入口，第二个参数选择写监听，空回调表示注销。
    std::function<void(int, bool, std::function<void(int, int)>)> set_fd_handler;

    // 提供注册函数时接入真实时钟，传空函数时由调用方显式推进时间。
    timerfd_manager_t(std::function<void(int, bool, std::function<void(int, int)>)> set_fd_handler);
    // 在关闭 timerfd 前撤销其回调，未触发任务随管理器一起释放。
    ~timerfd_manager_t();
    // 按毫秒注册一次性或周期任务，返回可用于取消的编号。
    int set_timer(uint64_t millis, bool repeat, std::function<void(int)> callback);
    // 按微秒注册任务，重复任务需用能让下一期限前移的间隔。
    int set_timer_us(uint64_t micros, bool repeat, std::function<void(int)> callback);
    // 按任务编号取消将来的触发，编号不存在时不改变调度。
    void clear_timer(int timer_id);
    // 仅供无 timerfd 模式使用，passed 给出经过的秒数和纳秒数。
    void tick(timespec passed);
};
