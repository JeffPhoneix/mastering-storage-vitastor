// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#pragma once

#include "cluster_client.h"
#include "small_vector.h"

// 已提交或已由本地数据覆盖的片跳过发送循环，避免重复投递。
#define PART_SENT 1
// 本片已满足请求，普通重试保留它并只补发其他片。
#define PART_DONE 2
// 回包不符合预期或等待上线超时时标记该片出错。
#define PART_ERROR 4
// 重新投递仍未完成的片，若暂时发不出去则按短间隔再次尝试。
#define PART_RETRY 8
// 分片已装配真实网络操作，读完成后才可从其应答区合并位图。
#define PART_VALID 16
// 数据已复制进写回缓存，等待合并连续区间后首次发送。
#define CACHE_DIRTY 1
// 整批写删已经确认，仍须保留副本等待同步或断连重放。
#define CACHE_WRITTEN 2
// 本轮同步开始时圈定的已写区间，成功后清理，失败则恢复为已写状态。
#define CACHE_FLUSHING 3
// 区间已归入一次发送或重放批次，尚未收到整笔成功确认。
#define CACHE_REPEATING 4
// 标记内部刷写或自动同步，避免普通写回路径再次缓存，并调整摘队回调顺序。
#define OP_FLUSH_BUFFER 0x02
// 所属池对全部写入立即提交，成功分片无须再加入待同步 OSD 集合。
#define OP_IMMEDIATE_COMMIT 0x04

// 首次引用或错误等待期结束后，允许把该密钥加入加载队列。
#define VAULT_KEY_NOT_LOADED 0
// 密钥已排队或正在请求，后续使用者等待同一次加载。
#define VAULT_KEY_LOADING 1
// 密钥响应已通过校验，构造 inode 加密链时可以读取缓存文本。
#define VAULT_KEY_LOADED 2
// 登录或取密钥失败，后续查询根据加载时间判断是否允许重试。
#define VAULT_KEY_ERROR 3

// 描述一个连续缓存区间，其 inode 和起始字节位置保存在外层映射键中。
struct cluster_buffer_t
{
    // 指向本段数据起点，拆分后可指向原分配区内部，空指针表示删除。
    uint8_t *buf;
    // 本段覆盖的字节数，即使没有数据载荷的删除也用它确定覆盖范围。
    uint64_t len;
    // 区分待写回、发送中、已写待同步和本轮同步中的区间。
    int state;
    // 当前发送批次的编号，回包只更新仍匹配此编号的区间。
    uint64_t flush_id;
    // 指向与数据一起分配的引用计数，拆分段和在途刷写共同持有，归零时释放。
    uint64_t *refcnt;
    // Funny thing is that a buffer may be CACHE_REPEATING or even CACHE_DIRTY
    // which means it's NOT written yet and have written_to_osd at the same time,
    // because it may be left from the PREVIOUS write attempt which we MUST remember
    // to correctly handle OSD failure retries.
    // 保存各次写入曾命中的 OSD，覆盖旧段时继承这些目标以便断连后定位重放范围。
    small_vector_t<osd_num_t, 4> written_to_osd;
};

// 用有序映射迭代器定位缓存区间，便于回看覆盖起点的前段并向两侧合并。
typedef std::map<object_id, cluster_buffer_t>::iterator dirty_buf_it_t;

// 管理提前应答的写回数据及未同步副本，在覆盖、断连和同步之间维护区间归属。
class writeback_cache_t
{
public:
    // 统计仍为 DIRTY 的数据字节，删除区间不占用这项额度。
    uint64_t writeback_bytes = 0;
    // 统计连续同类待刷区间合并后的笔数，可小于候选队列的元素数。
    int writeback_queue_size = 0;
    // 已创建且尚未完成回调的刷写和重放请求数，用于限制新写入。
    int writebacks_active = 0;
    // 每次新建发送批次前递增，为缓存和对应请求分配相同编号。
    uint64_t last_flush_id = 0;
    // 指回拥有该缓存的客户端，刷写回调据此识别客户端中止。
    cluster_client_t *parent = NULL;

    // 按 inode 和字节起点排序保存缓存段，重叠写入会裁剪或拆分旧段。
    std::map<object_id, cluster_buffer_t> dirty_buffers;
    // 活动刷写达到上限时暂存新写删及不能越过它们的同步，空位释放后依次重提。
    std::vector<cluster_op_t*> writeback_overflow;
    // 记录待刷候选位置，覆盖和合并可使旧位置失效，发送前须重新查表。
    std::vector<object_id> writeback_queue;
    // 每个批次保留它引用的全部数据分配，缓存被新写覆盖后在途缓冲区仍有效。
    std::multimap<uint64_t, uint64_t*> flushed_buffers; // flush_id => refcnt

    // 遍历现存数据段释放各自引用，最后一个引用负责回收共享分配。
    ~writeback_cache_t();
    // 判断指定 inode 的字节范围是否与任一缓存段相交，包括发送中和待同步的段。
    bool has_dirty(uint64_t inode, uint64_t offset, uint64_t len);
    // 查找覆盖给定偏移或位于其后的首个同 inode 区间，不存在时返回末尾。
    dirty_buf_it_t find_dirty(uint64_t inode, uint64_t offset);
    // 检查左邻是否为同 inode、同写删类型且首尾相接的待刷段。
    bool is_left_merged(dirty_buf_it_t dirty_it);
    // 检查右邻能否与当前段组成一笔连续回写，用于修正待刷笔数。
    bool is_right_merged(dirty_buf_it_t dirty_it);
    // 将写入数据或删除范围并入缓存，按传入状态和批次替换重叠部分并保留旧目标。
    void copy_write(cluster_op_t *op, int state, uint64_t new_flush_id = 0);
    // 连接断开时找出曾写到该 OSD 的缓存段，按连续范围重发并返回重放批数。
    int repeat_ops_for(cluster_client_t *cli, osd_num_t peer_osd);
    // 从候选队列合并并发出至多 count 笔回写，零表示处理本次队列中的全部候选。
    void start_writebacks(cluster_client_t *cli, int count);
    // 按每个位对应的字节粒度补入当前层缓存数据和位图，返回是否命中未覆盖范围。
    bool read_from_cache(cluster_op_t *op, uint32_t bitmap_granularity);
    // 将左闭右开的迭代器区间组成内部请求，首次回写正常入队，故障重放插到队首。
    void flush_buffers(cluster_client_t *cli, dirty_buf_it_t from_it, dirty_buf_it_t to_it);
    // 全部分片成功后，将仍属于该批次的发送中区间转为已写待同步。
    void mark_flush_written(uint64_t inode, uint64_t offset, uint64_t len, uint64_t flush_id);
    // 每片成功时给匹配批次和字节范围的缓存段登记目标 OSD，重复目标只记一次。
    void mark_flush_written_to(uint64_t inode, uint64_t offset, uint64_t len, uint64_t flush_id, osd_num_t osd_num);
    // 立即提交的刷写完成后仅删除仍匹配该批次的区间，保留后来覆盖的数据。
    void delete_flush(uint64_t inode, uint64_t offset, uint64_t len, uint64_t flush_id);
    // 同步发出前把当前已写段转为同步中，划定本次可清理的范围。
    void fsync_start();
    // 同步失败时将仍在同步中的段恢复为已写，留给下一轮同步。
    void fsync_error();
    // 同步成功后移除仍在本轮同步中的段，并释放它们持有的数据引用。
    void fsync_ok();
};
