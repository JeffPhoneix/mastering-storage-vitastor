// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#include <stdlib.h>
#include <unistd.h>

#include <stdexcept>

#include <sys/eventfd.h>

#include "ringloop.h"

// 建立提交环和配套上下文池，并探测消息发送可用的内核能力。
ring_loop_t::ring_loop_t(int qd, bool multithreaded, bool sqe128)
{
    // 领用和归还上下文时按构造选项决定是否加锁。
    mt = multithreaded;
    // 从默认建环参数开始，只增加调用方要求的布局选项。
    io_uring_params params = {};
    // 使用扩展提交项的调用方需要按 128 字节布局建立整个环。
    if (sqe128)
    {
        // 后续回退定位 SQE 时也要遵循这里选择的步长。
        params.flags = IORING_SETUP_SQE128;
    }
    // qd 是请求的队列深度，成功后从环中读取实际分配容量。
    int ret = io_uring_queue_init_params(qd, &ring, &params);
    // 建环失败时尚无可用队列，立即终止构造。
    if (ret < 0)
    {
        // liburing 直接返回负错误码，取反后转换为错误说明。
        throw std::runtime_error(std::string("io_uring_queue_init: ") + strerror(-ret));
    }
    // 按实际 SQ 容量一次分配上下文，后续 user_data 保存其中的地址。
    ring_datas.resize(*ring.sq.kring_entries);
    // 初始时没有在途请求，所有上下文都可供领用。
    free_ring_data.resize(*ring.sq.kring_entries);
    // 逐槽建立空闲下标表，领用时从表尾弹出。
    for (int i = 0; i < free_ring_data.size(); i++)
    {
        // 用数组下标关联空闲记录与固定存储中的上下文。
        free_ring_data[i] = i;
    }
    // 允许第一次进入完成分发流程。
    in_loop = false;
    // 查询内核支持的操作码，供消息层选择发送方式。
    auto probe = io_uring_get_probe();
    // 拿不到探测表时保持 support_zc 为假，建环仍可成功。
    if (probe)
    {
        // 缓存零拷贝发送操作码是否可用，具体发送还要核对业务配置。
        support_zc = io_uring_opcode_supported(probe, IORING_OP_SENDMSG_ZC);
        // 只保留能力判断，用完即释放探测表。
        io_uring_free_probe(probe);
    }
    // 将此环的等待配置为不计入 I/O 等待。
    io_uring_set_iowait(&ring, false);
}

// 拆除内核队列并清理供外部监听的通知描述符。
ring_loop_t::~ring_loop_t()
{
    // 退出环并释放队列映射，此处不再逐项调用业务回调。
    io_uring_queue_exit(&ring);
    // 这里按非零判断，初值 -1 也会进入，而有效描述符 0 会被跳过。
    if (ring_eventfd)
    {
        // 关闭管理器保存的通知 fd，未检查关闭结果。
        close(ring_eventfd);
    }
}

// 每个消费者指针只保留一份注册记录。
void ring_loop_t::register_consumer(ring_consumer_t *consumer)
{
    // 先移除可能存在的旧位置，防止同一对象被重复调度。
    unregister_consumer(consumer);
    // 新注册或重新注册的消费者排在现有消费者之后。
    consumers.push_back(consumer);
}

// 请求当前调度流程继续运行，不发起内核唤醒操作。
void ring_loop_t::wakeup()
{
    // 同一轮的多次请求合并为一次继续遍历。
    loop_again = true;
}

// 撤销消费者的调度资格，对象仍由注册方持有。
void ring_loop_t::unregister_consumer(ring_consumer_t *consumer)
{
    // 依次查找注册指针，找不到时无需改动列表。
    for (int i = 0; i < consumers.size(); i++)
    {
        // 以对象地址区分消费者，即使两个对象使用相同回调也分别注册。
        if (consumers[i] == consumer)
        {
            // 删除后后续元素前移，正在遍历列表的调用方会看到新布局。
            consumers.erase(consumers.begin()+i, consumers.begin()+i+1);
            // 注册时已去重，找到一项即可结束。
            break;
        }
    }
}

// 同时领用一个 SQE 和一份持续到末次完成的请求上下文。
io_uring_sqe* ring_loop_t::get_sqe()
{
    // 多线程模式把检查空闲表、取 SQE 和占用下标放在同一临界区。
    if (mt)
        mu.lock();
    // 即使内核已经取走 SQE，尚未完成的请求也可能占满上下文。
    if (!free_ring_data.size())
    {
        // 失败返回前释放领用锁，让完成路径可以归还槽位。
        if (mt)
            mu.unlock();
        // 调用方据此暂缓操作，尚未消耗新的提交项。
        return NULL;
    }
    // 从本地提交队尾取得可填写的条目，此时尚未提交给内核。
    struct io_uring_sqe* sqe = io_uring_get_sqe(&ring);
    // 实现要求有空闲上下文时也能取到 SQE，否则触发断言。
    assert(sqe);
    // 清除复用条目中上一次操作的字段，再写入本次关联。
    *sqe = { 0 };
    // 内核回传 user_data 后可直接定位这次操作的回调和缓冲区。
    io_uring_sqe_set_data(sqe, ring_datas.data() + free_ring_data.back());
    // 从空闲表摘除刚绑定的下标，避免其他请求重复领用。
    free_ring_data.pop_back();
    // 槽位归属已确定，具体操作的填写在锁外进行。
    if (mt)
        mu.unlock();
    // 由调用方补齐操作、设置回调并决定何时提交。
    return sqe;
}

// 先分发当前可取的完成项，再让注册消费者推进各自的状态机。
void ring_loop_t::loop()
{
    // 回调若再次进入同一个环，留给外层继续消费当前队列。
    if (in_loop)
    {
        return;
    }
    // 整个完成分发和消费者遍历期间都拒绝嵌套进入。
    in_loop = true;
    // 只有注册了外部完成通知时才需要清理累计计数。
    if (ring_eventfd >= 0)
    {
        // Reset eventfd counter
        uint64_t ctr = 0;
        // 非阻塞读取 8 字节通知计数，实际请求结果仍逐条从 CQ 取得。
        int r = read(ring_eventfd, &ctr, 8);
        // 暂无计数或读取被中断时直接继续，其他读错也不阻断完成分发。
        if (r < 0 && errno != EAGAIN && errno != EINTR)
        {
            fprintf(stderr, "Error resetting eventfd: %s\n", strerror(errno));
        }
    }
    struct io_uring_cqe *cqe;
    // 非阻塞逐项查看完成队列，取不到下一项时转入消费者阶段。
    while (!io_uring_peek_cqe(&ring, &cqe))
    {
        // 多线程模式下与 get_sqe 协调，归还下标前先取出本次所需数据。
        if (mt)
            mu.lock();
        // 取回领用 SQE 时绑定的上下文，同一请求的后续通知仍指向这里。
        struct ring_data_t *d = (struct ring_data_t*)cqe->user_data;
        // MORE 表明本次结果之后还有通知，原上下文暂时不能复用。
        if (cqe->flags & IORING_CQE_F_MORE)
        {
            // There will be a second notification
            // 下标仍由当前请求独占，先解锁再允许业务回调申请其他槽位。
            if (mt)
                mu.unlock();
            // 将本次完成结果交给发送等业务路径判断进度。
            d->res = cqe->res;
            // 回调据此保留仍需等后续通知的缓冲区和连接引用。
            d->more = true;
            // 有接收方时直接使用仍在池中占用的上下文。
            if (d->callback)
                d->callback(d);
            // 本次回调结束后才标记已有前次通知，供下一次回调区分阶段。
            d->prev = true;
            // MORE 只描述刚分发的完成项，下次按新的 CQE 重新判断。
            d->more = false;
        }
        // 没有 MORE 且存在回调时，先保存末次通知需要的数据再归还槽位。
        else if (d->callback)
        {
            // First free ring_data item, then call the callback
            // so it has at least 1 free slot for the next event
            // which is required for EPOLLET to function properly
            // 栈上副本隔离旧请求与回调期间可能立即复用的池中槽位。
            struct ring_data_t dl;
            // 复制单段缓冲区描述，底层数据仍由业务方管理。
            dl.iov = d->iov;
            // 末次结果直接取自当前 CQE，可能与前次发送结果不同。
            dl.res = cqe->res;
            // 通知接收方这次之后不再等待该请求的完成项。
            dl.more = false;
            // 保留是否已有通知的信息，让零拷贝发送方识别释放阶段。
            dl.prev = d->prev;
            // 移出回调及其捕获对象，池中上下文不再持有旧回调。
            dl.callback.swap(d->callback);
            // 清除跨通知标志，下一位使用者从首次完成状态开始。
            d->prev = d->more = false;
            // 在通知业务前归还下标，使 epoll 回调有机会立即续挂监听。
            free_ring_data.push_back(d - ring_datas.data());
            // 释放与领用方共用的锁，回调内再次 get_sqe 不会自锁。
            if (mt)
                mu.unlock();
            // 同步调用移出的回调，接收方不能在返回后保留这个栈地址。
            dl.callback(&dl);
        }
        // 末次完成缺少回调时没有业务接收方，仍需回收上下文。
        else
        {
            fprintf(stderr, "Warning: empty callback in SQE\n");
            // 将无回调请求占用的下标重新放回空闲表。
            free_ring_data.push_back(d - ring_datas.data());
            // 该分支也在更新空闲表之后结束临界区。
            if (mt)
                mu.unlock();
        }
        // 当前通知分发结束后推进 CQ，带 MORE 的请求仍保留其上下文。
        io_uring_cqe_seen(&ring, cqe);
    }
    // 即使没有新完成项也跑一轮消费者，让待提交操作有机会推进。
    do
    {
        // 清掉此前的调度请求，只用本轮中新产生的请求决定是否再跑。
        loop_again = false;
        // 按当前列表下标推进，每次判断都重新读取消费者数量。
        for (int i = 0; i < consumers.size(); i++)
        {
            // 消费者可在这里重试缺槽的监听、推进存储请求或提交网络操作。
            consumers[i]->loop();
            // 每个消费者返回后检查延后任务，没有消费者时不会进入此处。
            if (immediate_queue.size())
            {
                // 换出待执行批次，回调中新排入的任务不会改动当前遍历对象。
                immediate_queue2.swap(immediate_queue);
                // 依次执行换出时已经排队的任务，新增任务留到后续批次。
                for (auto & cb: immediate_queue2)
                    cb();
                // 释放已执行回调持有的捕获对象，清空容器供下次交换。
                immediate_queue2.clear();
            }
        }
    // 本轮有人调用 wakeup 时只重复消费者阶段，不回到前面的 CQ 扫描。
    } while (loop_again);
    // 正常退出调度后允许外部再次进入。
    in_loop = false;
}

// 为块存储尝试准备一组操作记录可回退的位置。
unsigned ring_loop_t::save()
{
    // 保存逻辑尾计数而非取模后的数组位置，便于跨环尾计算新增项数。
    return ring.sq.sqe_tail;
}

// 撤回保存位置之后尚未提交的 SQE，并归还它们绑定的上下文。
void ring_loop_t::restore(unsigned sqe_tail)
{
    // 取得普通或扩展 SQE 的数组步长，定位时按此移位。
    unsigned shift = io_uring_sqe_shift(&ring);
    // sqe_tail is a wrapping 32-bit counter, so use the modulo difference
    // 无符号减法保留尾计数回绕以后这批新领用的项数。
    unsigned count = ring.sq.sqe_tail - sqe_tail;
    // 保存点到当前队尾的距离不能超过一整圈提交队列。
    assert(count <= ring.sq.ring_entries);
    // 仅遍历本批追加的条目，保存点以前的提交准备保持原样。
    for (unsigned i = 0; i < count; i++)
    {
        // 从保存点向后逐项恢复逻辑位置。
        unsigned pos = sqe_tail + i;
        // 掩码定位环内条目，再从 user_data 地址反推出应归还的池下标。
        free_ring_data.push_back(((ring_data_t*)ring.sq.sqes[(pos & *ring.sq.kring_mask) << shift].user_data) - ring_datas.data());
    }
    // 全部下标归还后截断本地提交队尾，后续提交不再包含这批操作。
    ring.sq.sqe_tail = sqe_tail;
}

// 估算下一批操作可用的提交空间，同时考虑尚未释放的上下文。
unsigned ring_loop_t::space_left()
{
    // 从提交队列读取内核消费进度和本地准备进度。
    struct io_uring_sq *sq = &ring.sq;
    // 以获取语义读取内核发布的队头，判断已有多少条目被取走。
    unsigned int head = io_uring_smp_load_acquire(sq->khead);
    // 计算再领用一项后的尾计数，余量公式会预扣这一项。
    unsigned int next = sq->sqe_tail + 1;
    // 用总容量减去预扣后的占用量，得到按提交队列计算的剩余值。
    int left = *sq->kring_entries - (next - head);
    // 内核取走条目后请求仍可能在途，此时上下文数量会先成为限制。
    if (left > (int)free_ring_data.size())
    {
        // return min(sqes left, ring_datas left)
        // 每个新请求都要绑定一份上下文，最多只能再领用这些槽位。
        return free_ring_data.size();
    }
    // 另一条路径直接按无符号返回类型交出队列余量，未单独截断负值。
    return left;
}

// 为外部事件循环建立可轮询的 io_uring 完成通知入口。
int ring_loop_t::register_eventfd()
{
    // 已经注册时复用现有 fd，避免重复绑定同一个环。
    if (ring_eventfd >= 0)
    {
        return ring_eventfd;
    }
    // 从零计数开始，清理通知时不阻塞，执行新程序时自动关闭。
    ring_eventfd = eventfd(0, EFD_CLOEXEC|EFD_NONBLOCK);
    // 创建失败时尚未向环注册任何通知资源。
    if (ring_eventfd < 0)
    {
        // 把系统调用的 errno 转换为接口约定的负错误码。
        return -errno;
    }
    // 让内核在环产生完成通知时更新这个 eventfd。
    int r = io_uring_register_eventfd(&ring, ring_eventfd);
    // 注册失败时新建的描述符仍由当前对象负责清理。
    if (r < 0)
    {
        // 释放没有成功绑定到环的通知资源。
        close(ring_eventfd);
        // 恢复未注册状态，允许调用方稍后重新申请。
        ring_eventfd = -1;
        // 保留 liburing 给出的注册失败原因。
        return r;
    }
    // Loop once to prevent skipping events happened before eventfd was registered
    // 主动补查注册前就已进入 CQ 的结果，它们可能没有对应的 fd 通知。
    loop();
    // 将已绑定的描述符交给外层监听，所有权仍留在环中。
    return ring_eventfd;
}
