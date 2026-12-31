// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#pragma once

// 一个元数据槽从接收正文到解析、必要时回写，期间始终保留原始区间。
struct blockstore_init_meta_buf
{
    // 指向常驻元数据中的对应区间，或临时双缓冲中的一半。
    uint8_t *buf = NULL;
    // 本批实际传输的字节数，最后一批可能小于缓冲容量。
    uint64_t size = 0;
    // 相对元数据区起点的字节偏移，包含前面的头块。
    uint64_t offset = 0;
    // 零表示可复用，读完还要等解析，回写完才直接归零。
    int state = 0;
};

// 在日志回放前恢复干净对象索引、数据块占用和空间统计。
class blockstore_init_meta
{
    // 借用启动中的块存储实例，把恢复结果直接写入其运行时索引。
    blockstore_impl_t *bs;
    // 保存上次让出事件循环的位置，零表示尚未提交头块读取。
    int wait_state = 0;
    // 头块全零时置位，正文请求随后改为写入零块。
    bool zero_on_init = false;
    // 已安排写头后再次经过同步阶段时，跳过重复写头。
    bool header_written = false;
    // 常驻模式借用宿主缓冲，否则由读取器分配和释放两批正文空间。
    void *metadata_buffer = NULL;
    // 单独保留一整块头部，供格式校验或首次初始化写回。
    blockstore_meta_header_v2_t *hdr = NULL;
    // 两个槽允许下一批传输与上一批解析交叠。
    blockstore_init_meta_buf bufs[2] = {};
    // 尚未由完成回调结算的元数据读、写及同步请求数。
    int submitted = 0;
    // 当前准备提交的 io_uring 请求槽。
    struct io_uring_sqe *sqe;
    // 请求槽关联的传输范围和回调，完成时据此核对返回长度。
    struct ring_data_t *data;
    // 正文相对元数据区的起始字节，扣除此值才能换算数据块号。
    uint64_t md_offset = 0;
    // 扫描时是下一批字节偏移，补清旧条目时改存正文块号。
    uint64_t next_offset = 0;
    // 不关联双缓冲槽的请求失败时，用此相对字节位置定位。
    uint64_t last_read_offset = 0;
    // 累计被索引采纳的条目次数，同一对象换成较新版本也计入。
    uint64_t entries_loaded = 0;
    // 每个元数据块可容纳的完整条目数，块尾余量不跨块使用。
    unsigned entries_per_block = 0;
    // 补清时用半开区间 [i,j) 保存同一元数据块内的待清项。
    int i = 0, j = 0;
    // 保存后续需要重新读块清零的全局数据块号。
    std::vector<uint64_t> entries_to_zero;
    // 从全局第 done_cnt 个槽起解析至多 count 项，返回当前缓冲是否需回写。
    bool handle_meta_block(uint8_t *buf, uint64_t count, uint64_t done_cnt);
    // 核对完成长度并推进指定槽，负槽号用于头块、补清和同步。
    void handle_event(ring_data_t *data, int buf_num, const char *op);
public:
    // 绑定已打开设备并建好分配器的宿主，首次调用 loop 才发起读取。
    blockstore_init_meta(blockstore_impl_t *bs);
    // 返回 1 时保留读取器等待续跑，返回 0 后宿主可转入日志回放。
    int loop();
};

// 已完成读取的日志窗口，跨窗口校验结束前必须保留其内容。
struct bs_init_journal_done
{
    // 常驻模式指向日志镜像，临时模式在窗口消费完后单独释放。
    void *buf;
    // 窗口相对日志区的起始字节和已读字节数。
    uint64_t pos, len;
};

// 沿环形日志恢复脏版本及扇区引用，并确定重启后的追加位置。
class blockstore_init_journal
{
    // 借用宿主的干净索引、脏版本表、分配器和刷盘队列。
    blockstore_impl_t *bs;
    // 分别保存续跑阶段、普通回调待完成数和队首窗口的解析结果。
    int wait_state = 0, wait_count = 0, handle_res = 0;
    // 已通过解析的日志条数，包含已被干净版本覆盖的记录。
    uint64_t entries_loaded = 0;
    // 上一条有效记录的 CRC，回放结束后交给后续追加者续链。
    uint32_t crc32_last = 0;
    // 接受首条记录后才有可核对的前驱 CRC。
    bool started = false;
    // 解析器为记录块和小写载荷推算的下一可用日志字节位置。
    uint64_t next_free;
    // 按读取顺序保留已完成的窗口，队首记录可能依赖后续窗口。
    std::vector<bs_init_journal_done> done;
    // 暂存指向已占用数据块的大写版本，待整段回放后复查。
    std::vector<obj_ver_id> double_allocs;
    // 借用各窗口中与本次小写载荷相交的字节片段供连续校验。
    std::vector<iovec> small_write_data;
    // 下次预读相对日志区的字节偏移，由读取完成回调推进。
    uint64_t journal_pos = 0;
    // 缺少载荷时记下记录头的日志字节位置，零表示无需续读。
    uint64_t continue_pos = 0;
    // 指向已清除损坏尾部的整块，修复写完成前由已读窗口持有。
    void *init_write_buf = NULL;
    // 修复块相对日志区的字节偏移，零号块留给日志头。
    uint64_t init_write_sector = 0;
    // 预读到过物理末尾后置位，绕回时只读到原回放起点。
    bool wrapped = false;
    // 先承载日志头，正文阶段非空表示还有一次预读未交给 done。
    void *submitted_buf;
    // 为当前日志读、修复写或设备同步准备的提交槽。
    struct io_uring_sqe *sqe;
    // 提交槽携带的完成上下文，保存期望字节数及对应回调。
    struct ring_data_t *data;
    // 借用首块中的起始记录，释放临时头缓冲前须取出回放起点。
    journal_entry_start *je_start;
    // 头块读写、尾部修复和同步共用此回调，正文预读另走窗口队列。
    std::function<void(ring_data_t*)> simple_callback;
    // 解析从 done_pos 开始的 len 字节，0 表示结束，1 可移除窗口，2 需补读。
    int handle_journal_part(void *buf, uint64_t done_pos, uint64_t len);
    // 把完整预读结果交给解析队列，并更新环形读取位置。
    void handle_event(ring_data_t *data);
    // 从给定末项向前清掉同对象脏历史，并撤销旧刷盘任务。
    void erase_dirty_object(blockstore_dirty_db_t::iterator dirty_it);
public:
    // 在干净索引恢复后绑定宿主，准备日志起点及公共完成回调。
    blockstore_init_journal(blockstore_impl_t* bs);
    // 返回 1 时仍需事件循环续跑，返回 0 时宿主可销毁回放器。
    int loop();
};
