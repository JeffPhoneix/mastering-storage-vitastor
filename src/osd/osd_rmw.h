// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#pragma once

#include <stdint.h>
#include <vector>
#include "object_id.h"

// 描述参与校验计算的一段连续数据，允许旧读和新写共用同一组片段。
struct buf_len_t
{
    // 借用请求体、读缓冲区或校验输出中的片段起点。
    void *buf;
    // 片段的有效字节数决定编码时何处切换到下一段。
    uint64_t len;
};

// 保存一个分片从请求拆分、旧内容读取到重建和写出的全部计划。
struct osd_rmw_stripe_t
{
    // 读区接收旧内容或恢复结果，写区可借用请求体，也可改指向合成后的整块。
    void *read_buf, *write_buf;
    // 单独保存该分片的位图，恢复和编码时按完整位图计算。
    void *bmp_buf;
    // 客户请求落在本块内的半开字节区间，未命中时保留零值。
    uint32_t req_start, req_end;
    // read_end=UINT32_MAX means to only read bitmap, but not data
    // 旧读或重建所需的块内范围，终点为零表示本轮没有读需求。
    uint32_t read_start, read_end;
    // 实际写出的块内半开区间，迁移时可能从局部请求扩大到整块。
    uint32_t write_start, write_end;
    // 当前子操作对应的 OSD 编号，零表示该位置没有可用目标。
    osd_num_t osd_num;
    // 编码中的角色编号，巡检时多个物理副本可以具有相同角色。
    int role;
    // 标记需要从其他角色恢复的缺片，巡检也用它暂记未匹配的副本。
    bool missing: 1;
    // 记录读或校验失败，写失败时也用于排除不应回滚的分片。
    bool read_error: 1;
    // 保留分片不存在或已删除的事实，供重试和巡检区分普通读错误。
    bool not_exists: 1;
};

// Here pg_minsize is the number of data chunks, not the minimum number of alive OSDs for the PG to operate

// 将对象内起点和字节长度拆到已清零的数据角色数组，校验角色不接收请求片段。
void split_stripes(uint64_t pg_minsize, uint32_t bs_block_size, uint32_t start, uint32_t len, osd_rmw_stripe_t *stripes);

// 用其余角色的旧内容恢复单个 XOR 缺片，支持只恢复位图。
void reconstruct_stripes_xor(osd_rmw_stripe_t *stripes, int pg_size, uint32_t bitmap_size);

// 为缺失的数据角色补齐恢复来源，成功返回零，来源不足返回负值。
int extend_missing_stripes(osd_rmw_stripe_t *stripes, osd_num_t *osd_set, int pg_minsize, int pg_size);

// 为各读区分配一块连续内存，前置保留 add_size 字节并由调用者释放基址。
void* alloc_read_buffer(osd_rmw_stripe_t *stripes, int read_pg_size, uint64_t add_size);

// zero_missing: roles absent from read_osd_set are provable zeroes (a recorded
// deletion under the head), not incomplete data - never refuse for them
// 规划旧读、重建和校验输出，返回请求持有的工作区，无法补齐所需旧内容时返回空指针。
void* calc_rmw(void *request_buf, osd_rmw_stripe_t *stripes, osd_num_t *read_osd_set,
    uint64_t pg_size, uint64_t pg_minsize, uint64_t pg_cursize, osd_num_t *write_osd_set,
    uint64_t chunk_size, uint32_t bitmap_size, int zero_missing = 0);

// 旧读完成后合并修改并生成 XOR 校验数据和位图，更新各角色的实际写区。
void calc_rmw_parity_xor(osd_rmw_stripe_t *stripes, int pg_size, osd_num_t *read_osd_set, osd_num_t *write_osd_set,
    uint32_t chunk_size, uint32_t bitmap_size);

// 按总角色数和数据角色数管理共享编码矩阵，启用时取引用，停用时归还。
void use_ec(int pg_size, int pg_minsize, bool use);

// 使用已初始化的纠删码矩阵恢复读计划中缺失的数据角色及其位图。
void reconstruct_stripes_ec(osd_rmw_stripe_t *stripes, int pg_size, int pg_minsize, uint32_t bitmap_size);

// 从旧读结果和请求体生成各可写校验角色的新内容，供主写状态机提交。
void calc_rmw_parity_ec(osd_rmw_stripe_t *stripes, int pg_size, int pg_minsize,
    osd_num_t *read_osd_set, osd_num_t *write_osd_set, uint32_t chunk_size, uint32_t bitmap_size);

// 在巡检读回的物理条目中查找相容集合，返回原数组下标，空集合交由上游判为不一致。
std::vector<int> ec_find_good(osd_rmw_stripe_t *stripes, int stripe_count, int pg_size, int pg_minsize, bool is_xor,
    uint32_t chunk_size, uint32_t bitmap_size, uint64_t max_bruteforce, bool find_best);
