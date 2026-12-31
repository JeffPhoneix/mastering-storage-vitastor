// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#pragma once

// 描述一次堆元数据分段读写，完成后由启动循环消费并归还槽位。
struct blockstore_init_meta_buf
{
    // 指向启动临时内存中本槽负责的一半，随整片内存一起释放。
    uint8_t *buf = NULL;
    // 本次传输的有效字节数，最后一段可能小于槽容量。
    uint64_t size = 0;
    // 相对元数据区起点的字节偏移，包含前面的超级块。
    uint64_t offset = 0;
    // 0 可复用，1 等待读取或清空写入完成，2 等待启动循环消费。
    int state = 0;
};

// 堆给出的异步复查读请求，由实现文件保存读区间和校验回调。
struct blockstore_recheck_io_t;

// 在块存储对外就绪前，跨事件循环恢复堆索引并按需写回修正结果。
class blockstore_init_meta
{
    // 借用创建本初始化器的块存储实例，访问其设备、堆和事件循环。
    blockstore_impl_t *bs;
    // 0 从读头开始，非零值指定下一轮应继续检查的等待点。
    int wait_state = 0;
    // 已排队且尚未收到完成回调的纠正块写入数，用于限制并行度。
    int wait_count = 0;
    // 读到整块全零的超级块时置位，只读模式也按空堆恢复。
    bool zero_on_init = false;
    // 新头开始安排写入时即置位，写后再次同步时据此跳过重复写头。
    bool header_written = false;
    // 持有两个元数据槽共用的对齐内存，纠正写入全部结束后释放。
    void *metadata_buffer = NULL;
    // 两槽交替使用，允许排入下一段后再解析上一段。
    blockstore_init_meta_buf bufs[2] = {};
    // 由公共完成回调扣减的操作数，复查读和纠正块写入另行跟踪。
    int submitted = 0;
    // 当前准备的 io_uring 提交项，填好设备和区间后交给事件循环。
    struct io_uring_sqe *sqe;
    // 当前提交项关联的传输向量与完成回调，完成时由事件循环传回。
    struct ring_data_t *data;
    // 预读缓冲区时记录下一段字节位置，随后改作元数据正文起点。
    uint64_t md_offset = 0;
    // 下一次正文读写相对元数据区的字节偏移，排队时向前推进。
    uint64_t next_offset = 0;
    // 无槽操作报错时使用的偏移，本实现未随缓冲区预读进度更新它。
    uint64_t last_read_offset = 0;
    // 累计各段解析出的条目数，尚未扣除复查时淘汰的记录。
    uint64_t entries_loaded = 0;
    // 堆移交的待修正元数据块号，从超级块之后的第一个块按零编号。
    std::vector<uint32_t> recheck_mod;
    // 暂存尚未装入提交项的复查读请求，排队后由完成回调接管。
    std::vector<blockstore_recheck_io_t*> recheck_ios;
    // i 保留纠正块回写进度，等待提交空间后从原下标继续；本实现未使用 j。
    int i = 0, j = 0;
    // 此处仅声明分块处理接口，当前启动循环直接交给堆的 load_blocks 解析。
    bool handle_meta_block(uint8_t *buf, uint64_t count, uint64_t done_cnt);
    // 核对传输结果并唤醒启动循环，槽号为负时只记完成数，不改变槽状态。
    void handle_event(ring_data_t *data, int buf_num, const char *op);
public:
    // 绑定已打开设备并创建堆的实例，实际读取由首次调用 loop 发起。
    blockstore_init_meta(blockstore_impl_t *bs);
    // 返回 1 时调用者须保留初始化器继续推进，返回 0 后可销毁并进入启动收尾。
    int loop();
};
