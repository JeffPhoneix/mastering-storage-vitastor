// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#pragma once

// 一次操作需要多个提交项时先检查总量，不足就记住所需个数并返回 0 供主循环重试。
#define BS_SUBMIT_CHECK_SQES(n) \
    if (ringloop->space_left() < (n))\
    {\
        /* Pause until there are more requests available */\
        PRIV(op)->wait_detail = (n);\
        PRIV(op)->wait_for = WAIT_SQE;\
        return 0;\
    }

// 取得提交项后同时取出关联的回调数据，供调用点填写 I/O 向量和完成函数。
#define BS_SUBMIT_GET_SQE(sqe, data) \
    BS_SUBMIT_GET_ONLY_SQE(sqe); \
    struct ring_data_t *data = ((ring_data_t*)sqe->user_data)

// 声明并申请单个 SQE，失败时记录等待一个槽位并从当前操作返回 0。
#define BS_SUBMIT_GET_ONLY_SQE(sqe) \
    struct io_uring_sqe *sqe = get_sqe();\
    if (!sqe)\
    {\
        /* Pause until there are more requests available */\
        PRIV(op)->wait_detail = 1;\
        PRIV(op)->wait_for = WAIT_SQE;\
        return 0;\
    }

// 复用调用方已经声明的 SQE 变量，申请失败同样交由主循环回退本次尝试。
#define BS_SUBMIT_GET_SQE_DECL(sqe) \
    sqe = get_sqe();\
    if (!sqe)\
    {\
        /* Pause until there are more requests available */\
        PRIV(op)->wait_detail = 1;\
        PRIV(op)->wait_for = WAIT_SQE;\
        return 0;\
    }

// 将请求内嵌的私有存储解释为堆引擎状态，生命周期由 init_op 和完成路径管理。
#define PRIV(op) ((blockstore_op_private_t*)(op)->private_data)
// 先析构内嵌私有状态，再用回调副本交还请求，调用方可在回调中释放请求本身。
#define FINISH_OP(op) PRIV(op)->~blockstore_op_private_t(); std::function<void (blockstore_op_t*)>(op->callback)(op)

// Suspend operation until there are more free SQEs
// wait_detail 为重试所需的提交项数，仍不足时主循环停止扫描后续请求。
#define WAIT_SQE 1
// Suspend operation until there are <wait_detail> bytes of free space in the journal on disk
// 堆格式实际记录暂停时的压实计数，只有累计次数严格增加才重试空间分配。
#define WAIT_COMPACTION 2
// Suspend operation until LSN <wait_detail> becomes durable
// wait_detail 为前序记录的目标 LSN，已同步边界达到它即可重新尝试放置。
#define WAIT_META_FSYNC 3

// In non-immediate_commit setups bs_heap may require us to write into the same block as the
// previous object's entry block. EAGAIN is returned if it's impossible, in that case we
// request an fsync and fsync lifts the placement restriction entirely.
// 堆以正 EAGAIN 表示暂时无法放置新条目，登记前序 LSN 并请求刷写器推进同步后重试。
#define BS_SUBMIT_CHECK_PLACEMENT(res, prev_lsn) \
    if ((res) == EAGAIN)\
    {\
        PRIV(op)->wait_for = WAIT_META_FSYNC;\
        PRIV(op)->wait_detail = (prev_lsn);\
        flusher->request_fsync();\
        return 0;\
    }

// 片段来自小写日志区，启用内存日志时可直接从副本复制。
#define COPY_BUF_JOURNAL    0x01
// 片段来自数据区，读盘时使用数据设备及其区域偏移。
#define COPY_BUF_DATA       0x02
// 该逻辑区间没有有效数据，直接补零而无需提交磁盘读。
#define COPY_BUF_ZERO       0x04
// 压实为补齐不完整校验块追加的辅助片段，不参与普通读向量的有序空洞查找。
#define COPY_BUF_CSUM_FILL  0x08
// 片段复用前一段已覆盖的读缓冲，无须再次发盘或单独释放内存。
#define COPY_BUF_COALESCED  0x10
// 实际读取范围扩展到了校验块边界，向调用方只复制所需的字节区间。
#define COPY_BUF_PADDED     0x20
// 此片段的旧校验值可能已不适用，验证阶段跳过该片段。
#define COPY_BUF_SKIP_CSUM  0x40

// 系统头未提供原子写标志时补充其数值，供符合条件的意图写设置请求标志。
#ifndef RWF_ATOMIC
#define RWF_ATOMIC 0x40
#endif

// 系统头未定义按次数据同步写标志时提供兼容定义。
#ifndef RWF_DSYNC
#define RWF_DSYNC 0x02
#endif
