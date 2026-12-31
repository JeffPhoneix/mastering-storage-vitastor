// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#pragma once

// States are not stored on disk. Instead, they're deduced from the journal

// 低位类型一表示局部覆盖，数据载荷写入日志区。
#define BS_ST_SMALL_WRITE 0x01
// 低位类型二表示重定向写，数据位于新分配的主区块。
#define BS_ST_BIG_WRITE 0x02
// 低位类型三表示删除版本，读取命中后不能回退到旧数据。
#define BS_ST_DELETE 0x03

// 等待前序删除刷回，避免重建对象时旧版本仍占据基准位置。
#define BS_ST_WAIT_DEL 0x10
// 局部覆盖依赖此前大写完成同步，解除依赖后才能追加日志。
#define BS_ST_WAIT_BIG 0x20
// 脏版本已经登记并可尝试出队，此时读路径仍跳过它。
#define BS_ST_IN_FLIGHT 0x30
// 写入已经进入提交阶段，设备结果尚未满足写完成条件。
#define BS_ST_SUBMITTED 0x40
// 写入已完成并可参与读取，延迟提交模式仍需后续同步。
#define BS_ST_WRITTEN 0x50
// 版本已满足同步要求，普通写还需稳定化才能进入稳定阶段。
#define BS_ST_SYNCED 0x60
// 版本已经稳定，可由刷写器按依赖关系合并回主区。
#define BS_ST_STABLE 0x70

// 稳定写附带此位，表示同步完成后可直接尝试稳定化。
#define BS_ST_INSTANT 0x100

// 取状态字最低四位区分小写、大写和删除。
#define BS_ST_TYPE_MASK 0x0F
// 取中间四位判断当前处理阶段，不受写入类型和附加标记影响。
#define BS_ST_WORKFLOW_MASK 0xF0
// 等待依赖、尚未提交和已提交未写完都算在途，读路径需跳过。
#define IS_IN_FLIGHT(st) (((st) & 0xF0) <= BS_ST_SUBMITTED)
// 仅流程位达到稳定阶段时才视为已经稳定。
#define IS_STABLE(st) (((st) & 0xF0) == BS_ST_STABLE)
// 已同步及已稳定两个阶段都满足同步前提。
#define IS_SYNCED(st) (((st) & 0xF0) >= BS_ST_SYNCED)
// 判断数据载荷是否来自日志中的局部覆盖记录。
#define IS_JOURNAL(st) (((st) & 0x0F) == BS_ST_SMALL_WRITE)
// 识别使用独立数据块的重定向写。
#define IS_BIG_WRITE(st) (((st) & 0x0F) == BS_ST_BIG_WRITE)
// 识别删除版本，以便读取、列举和空间记账分别处理对象消失。
#define IS_DELETE(st) (((st) & 0x0F) == BS_ST_DELETE)
// 删除天然走即时稳定语义，其他写入由附加标记决定。
#define IS_INSTANT(st) (((st) & BS_ST_TYPE_MASK) == BS_ST_DELETE || ((st) & BS_ST_INSTANT))

// 预检整批所需提交槽，不足时记下数量并返回零让外层撤回本次准备。
#define BS_SUBMIT_CHECK_SQES(n) \
    if (ringloop->space_left() < (n))\
    {\
        /* Pause until there are more requests available */\
        PRIV(op)->wait_detail = (n);\
        PRIV(op)->wait_for = WAIT_SQE;\
        return 0;\
    }

// 申请提交槽并取得与它绑定的完成上下文，供设置向量和回调。
#define BS_SUBMIT_GET_SQE(sqe, data) \
    BS_SUBMIT_GET_ONLY_SQE(sqe); \
    struct ring_data_t *data = ((ring_data_t*)sqe->user_data)

// 声明并申请一个提交槽，失败时登记等待一个槽并保留请求。
#define BS_SUBMIT_GET_ONLY_SQE(sqe) \
    struct io_uring_sqe *sqe = get_sqe();\
    if (!sqe)\
    {\
        /* Pause until there are more requests available */\
        PRIV(op)->wait_detail = 1;\
        PRIV(op)->wait_for = WAIT_SQE;\
        return 0;\
    }

// 向已有变量填入申请到的提交槽，空槽不足时按单槽需求暂停。
#define BS_SUBMIT_GET_SQE_DECL(sqe) \
    sqe = get_sqe();\
    if (!sqe)\
    {\
        /* Pause until there are more requests available */\
        PRIV(op)->wait_detail = 1;\
        PRIV(op)->wait_for = WAIT_SQE;\
        return 0;\
    }

// 将请求内固定存储解释为旧格式私有状态，生命周期由原位构造和析构控制。
#define PRIV(op) ((blockstore_op_private_t*)(op)->private_data)
// 先析构私有状态再调用回调副本，允许回调立刻删除请求。
#define FINISH_OP(op) PRIV(op)->~blockstore_op_private_t(); std::function<void (blockstore_op_t*)>(op->callback)(op)

// Suspend operation until there are more free SQEs
// 暂停到事件环空槽数达到请求保存的数量，外层同时停止继续扫描。
#define WAIT_SQE 1
// Suspend operation until there are <wait_detail> bytes of free space in the journal on disk
// 实际保存的是日志唤醒计数快照，计数变化后才重新预检所需字节。
#define WAIT_JOURNAL 3
// Suspend operation until the next journal sector buffer is free
// 等待下一日志缓冲槽既无在途写也无尚未提交的修改。
#define WAIT_JOURNAL_BUFFER 4
// Suspend operation until there is some free space on the data device
// 数据区无空块时等待刷回，回收来源耗尽后也要重新尝试并报告结果。
#define WAIT_FREE 5

// 读向量的数据取自日志载荷，直接读盘时须保护对应日志扇区。
#define COPY_BUF_JOURNAL 1
// 向量从数据区读取主区块或重定向写的数据。
#define COPY_BUF_DATA 2
// 该区间没有有效数据，向调用者提供零字节内容。
#define COPY_BUF_ZERO 4
// 校验补读的辅助向量，不作为按对象偏移排序的普通数据段。
#define COPY_BUF_CSUM_FILL 8
// 实际读取与其他区间合并，完成时从共享读取结果取回所需部分。
#define COPY_BUF_COALESCED 16
// 辅助缓冲装的是元数据块，供完成阶段定位位图和校验值。
#define COPY_BUF_META_BLOCK 32
// 标明大写校验信息来自日志记录，实际数据仍读取数据区。
#define COPY_BUF_JOURNALED_BIG 64

// 该版本已满足操作目标，拆分时无需再发起设备工作。
#define STAB_SPLIT_DONE 1
// 版本仍有前序工作在途，保留到条件满足后再处理。
#define STAB_SPLIT_WAIT 2
// 版本写完但需要先同步，拆入独立的选择性同步批次。
#define STAB_SPLIT_SYNC 3
// 版本已满足执行前提，留在当前稳定化或回滚待办中。
#define STAB_SPLIT_TODO 4
