// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#pragma once

// 空间检查借用旧格式存储实例，以便读取日志状态并申请后台回收。
class blockstore_impl_t;

// 描述一个内存槽当前映射的日志扇区及其从追加到写完成的状态。
struct journal_sector_info_t
{
    // 当前映射扇区相对日志区起点的字节偏移，零偏移留给起始块。
    uint64_t offset;
    // 已准备且尚未收到完成回调的扇区写引用数，非零时不能重用槽内存。
    uint64_t flush_count;
    // 主循环提交后置位，映射到新扇区时清零，用于限制继续追加。
    bool written;
    // 有新记录尚未纳入扇区写，排写或加入同批写后即可清零。
    bool dirty;
    // 本批已准备的扇区写序号，零表示当前批次没有可共享的写。
    uint64_t submit_id;
};

// 表示一个请求对某个日志写序号的依赖，同一序号可以有多个等待者。
struct pending_journaling_t
{
    // 一表示写回调尚未到达，零表示已完成但可能仍在等待前序写。
    int pending;
    // 实际排写者保存从零开始的槽号，共享等待者和载荷写用负一。
    int sector;
    // 顺序释放此项时递减该请求的 pending_ops，最后一项负责推进状态。
    blockstore_op_t *op;
};

// 维护旧格式日志的磁盘环、追加缓冲、异步写顺序及回放所需的扇区引用。
struct journal_t
{
    // 此描述符初值为无效值，实际日志写请求使用设备配置中的 journal_fd。
    int fd = -1;
    // 开启后按日志区偏移访问整段内存镜像，否则只缓存当前写入的扇区。
    bool inmemory = false;
    // 启动时要求刷空日志，刷写器据此主动申请回收并在刷空后退出。
    bool flush_journal = false;
    // 整段日志镜像的基址，记录和小写载荷都按日志区相对偏移定位。
    void *buffer = NULL;

    // 每个日志扇区的字节数，也是记录扇区分配和整块写出的单位。
    uint64_t block_size = 0;
    // offset 是日志区在设备上的起始字节偏移，len 是含起始块的区域字节数。
    uint64_t offset, len;
    // Next free block offset
    // 下一次分配记录扇区或小写载荷的位置，回绕时跳过首块。
    uint64_t next_free = 0;
    // First occupied block offset
    // 当前回放起点的相对字节偏移，回收时须先更新磁盘起始块才能推进。
    uint64_t used_start = 0;
    // End of the last block not used for writing anymore
    // 划分已停止追加和仍可能写入的日志区间，刷写器据此避开未封闭的记录。
    uint64_t dirty_start = 0;
    // 最近一条完整记录的 CRC，回放结束后继承并写入下一条记录的前序字段。
    uint32_t crc32_last = 0;

    // Current sector(s) used for writing
    // 不保留整段镜像时使用的连续缓冲区，每个槽占一个日志块。
    void *sector_buf = NULL;
    // 按内存槽号索引的映射和写入状态，两种缓冲模式都使用该数组。
    journal_sector_info_t *sector_info = NULL;
    // 内存槽环的容量，独立于磁盘日志区可容纳的块数。
    uint64_t sector_count = 0;
    // 开启后已提交过的扇区即使写已完成也不能再次追加。
    bool no_same_sector_overwrites = false;
    // 当前追加记录所用的内存槽下标，从零开始并按槽数回绕。
    int cur_sector = 0;
    // 当前扇区已占用的字节数，设为整块大小可强制下次换扇区。
    int in_sector_pos = 0;
    // 收集本批已准备写出的槽号，主循环提交后逐槽更新状态并清空。
    std::vector<int> submitting_sectors;
    // 按全局写序号排列请求依赖，同号共享完成结果，跨号按连续完成顺序释放。
    std::multimap<uint64_t, pending_journaling_t> flushing_ops;
    // 扇区写和载荷写共用的最新序号，零保留给尚未排写的状态。
    uint64_t submit_id = 0;

    // Used sector map
    // May use ~ 80 MB per 1 GB of used journal space in the worst case
    // 以日志扇区相对字节偏移为键，累计脏版本及在途读取仍持有的引用数。
    std::map<uint64_t, uint64_t> used_sectors;

    // 释放日志拥有的镜像、独立扇区缓冲和槽状态数组。
    ~journal_t();
    // 此处仅声明回收接口，生产回收流程由刷写协程的 trim_journal 执行。
    bool trim();
    // 返回按环形顺序可推进到的回放起点，调用本身不修改已生效的边界。
    uint64_t get_trim_pos();
    void dump_diagnostics();
    // 判断指定字节数的完整记录能否追加到当前扇区，供预填和换槽前检查。
    inline bool entry_fits(int size)
    {
        // Never append to a sector which is still being written: re-submitting it is probably UB
        // 剩余空间不足就换扇区，已提交的扇区还须允许覆写且没有在途写。
        return !(block_size - in_sector_pos < size ||
            sector_info[cur_sector].written &&
                (no_same_sector_overwrites || sector_info[cur_sector].flush_count > 0));
    }
};

// 在实际分配前模拟一批记录的布局，连续调用可累计不同大小记录的空间需求。
struct blockstore_journal_check_t
{
    // 借用发起操作的存储实例，读取真实日志边界和后台回收进度。
    blockstore_impl_t *bs;
    // 依次保存试排后的空闲字节偏移、内存槽下标和槽内已用字节数。
    uint64_t next_pos, next_sector, next_in_pos;
    // 累计所需扇区写次数，并用首个容纳记录的槽号检测批次绕回自身。
    int sectors_to_write, first_sector;
    // 为真时仍可向区尾分配，为假时必须在占用起点之前保留安全间隔。
    bool right_dir; // writing to the end or the beginning of the ring buffer
    // 空间不足且后台无法推进时置位，调用者据此结束本次操作并报告可重试错误。
    bool give_up;

    // 从当前追加位置初始化试排游标，不占用实际日志空间。
    blockstore_journal_check_t(blockstore_impl_t *bs);
    // 按条数、单条字节数及额外字节预算预检，返回零时检查请求等待原因和 give_up。
    int check_available(blockstore_op_t *op, int required, int size, int data_after);
};

// 预检通过且旧脏扇区已按需排写后，取得指定类型和总长度的记录供原地填写。
journal_entry* prefill_single_journal_entry(journal_t & journal, uint16_t type, uint32_t size);
