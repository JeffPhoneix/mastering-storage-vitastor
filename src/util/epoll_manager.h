// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#pragma once

#include <map>

#include "ringloop.h"
#include "timerfd_manager.h"

// 将多路 fd 就绪事件汇集到一个 epoll 实例，可接入环或由外部直接驱动。
class __attribute__((visibility("default"))) epoll_manager_t
{
    // 管理器持有的汇总描述符，任一受监视来源就绪时可供轮询。
    int epoll_fd;
    // 缺少 SQE 时标记下一次监听尚待提交，供消费者重试。
    bool pending;
    // 常驻环中的补挂入口，仅在 pending 置位时尝试恢复监听。
    ring_consumer_t consumer;
    // 借用外部事件环，空指针表示由调用方直接驱动 epoll。
    ring_loop_t *ringloop;
    // 以被监视的 fd 为键，回调接收该 fd 和本次就绪事件掩码。
    std::map<int, std::function<void(int, int)>> epoll_handlers;

    // 先尝试续挂环上的单次监听，再提取当前已就绪的事件。
    void handle_uring_event();
public:
    // 两种驱动方式都创建计时器管理器，只有传入环时才自动挂起监听。
    epoll_manager_t(ring_loop_t *ringloop);
    // 撤销补挂消费者并让计时器在 epoll 关闭前完成注销。
    ~epoll_manager_t();
    // 外部轮询器可借用汇总 fd，收到通知后调用 handle_events。
    int get_fd();
    // 非空回调用于新增或更新监听，wr 额外要求写就绪，空回调用于撤销。
    void set_fd_handler(int fd, bool wr, std::function<void(int, int)> handler);
    // 首批最多等待 timeout 毫秒，零表示立即返回，负值允许持续等待。
    void handle_events(int timeout);

    // 由本管理器创建和销毁，供 OSD、消息层及块存储共享定时服务。
    timerfd_manager_t *tfd;
};
