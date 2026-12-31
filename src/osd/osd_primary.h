// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#pragma once

#include "osd.h"
#include "osd_rmw.h"

// 链读已按层规划读取范围，按这些范围提交数据子请求。
#define SUBMIT_READ 0
// 普通读和读改写的预读共用此模式，必要时发零长度读以取得版本或位图。
#define SUBMIT_RMW_READ 1
// 按写入范围向目标成员提交新版本，未改动的角色也可收到零长度写。
#define SUBMIT_WRITE 2

// Special (ugly) state extracted here ONLY BECAUSE operations in this state
// have to be woken up from the etcd callback (they are waiting for the PG epoch bump)
// 写入或墓碑等待 PG 纪元确认时使用的阶段号，历史变更回调据此寻找待唤醒操作。
#define PG_EPOCH_WAIT_STATE 10

// 本轮按降级布局规划了读取，返回前须走缺片重建和请求区间裁剪流程。
#define OP_DATA_DEGRADED 1
// 允许读子请求把原始不存在结果转换为零数据和零版本。
#define OP_DATA_ENOENT_OK 2
// 链读的一批子请求可来自不同镜像，跳过公共处理器对整批实际版本的比较。
#define OP_DATA_SKIP_VER_CHECK 4

// 描述同步快照中属于同一 OSD 的连续版本记录，供稳定化提交和失败回填使用。
struct unstable_osd_num_t
{
    // 这一段待稳定版本应发往的存储节点编号。
    osd_num_t osd_num;
    // start 是版本数组的起始下标，len 是连续记录条数，两者都以元素为单位。
    int start, len;
};

// 墓碑清理通过指针关联后台恢复任务，此处只需声明任务类型。
struct osd_recovery_op_t;
// 主操作跨子请求回调和队列等待保留的上下文，最终由 finish_op 统一回收。
struct osd_primary_op_data_t
{
    // 零表示初始阶段，后续值由各操作状态机解释，整批子请求收齐时通常递增。
    int st = 0;
    // 根据池内条带映射得到的 PG 编号，有效编号从 1 开始。
    pg_num_t pg_num = 0;
    // 镜像编号与逻辑条带起始字节组成的对象键，具体分片角色在提交时附加。
    object_id oid = {};
    // 读时指定目标版本或用 UINT64_MAX 请求最新版本，写时保存已分配的新版本。
    uint64_t target_ver = 0;
    // orig_ver 保留分配新版本前的实读值，fact_ver 汇集当前批次实际返回的版本。
    uint64_t orig_ver = 0, fact_ver = 0;
    // 依次记录批次总数、成功数、失败数、主动断连数和选出的错误码，成功与失败合计决定何时续办。
    int n_subops = 0, done = 0, errors = 0, drops = 0, errcode = 0;
    // 控制是否按降级布局重建、容忍不存在或跳过批次版本比较。
    uint64_t flags = 0;
    // 条带描述符个数，常规复制读写为一个，纠删读写包含数据和校验角色。
    int stripe_count = 0;
    // 按角色保存请求范围、实际读写范围及缓冲地址，普通读写的数组紧跟上下文分配。
    osd_rmw_stripe_t *stripes = NULL;
    // 指向本次操作占用的 PG，本机没有对应 PG 条目的复制读可为空。
    pg_t *pg = NULL;
    // 当前批次的子请求数组，完成后仍可检查各节点回复，下一批提交或最终收尾时释放。
    osd_op_t *subops = NULL;
    // 本轮选定的原数据位置，可能借用 PG 成员数组、对象读目标或本机编号。
    osd_num_t *prev_set = NULL;
    // 对象的共享位置状态，空值表示使用默认布局，持有引用时可跨异步阶段访问。
    pg_osd_set_state_t *object_state = NULL;
    // osd_recovery_op_t pointer for OSD_OP_TOMB_CLEANUP
    // 内部清理请求借此将墓碑处理结果交回对应的恢复任务。
    osd_recovery_op_t *recovery_op = NULL;

    // 同步、快照链读和巡检按操作类型复用这段存储，不能同时解释为多种上下文。
    union
    {
        // 同步阶段保存从全局待处理集合中取出的快照，失败时据此恢复待办记录。
        struct
        {
            // for sync. oops, requires freeing
            // 按节点划分待稳定版本数组的连续区间，向量在同步收尾时单独删除。
            std::vector<unstable_osd_num_t> *unstable_write_osds;
            // delete floors armed not later than this were covered by this sync
            // 截取同步开始时的删除序号上限，成功后只解除不晚于该序号的删除版本下限。
            uint64_t del_seq_snapshot;
            // 保存本轮涉及的池和 PG 编号，也是同步临时缓冲的起始地址，零 PG 号表示空位。
            pool_pg_num_t *dirty_pgs;
            // PG 数组的槽位数，遍历时还要跳过已失效的空位。
            int dirty_pg_count;
            // 本轮需要执行同步的节点编号数组，与 PG 快照共用一块临时内存。
            osd_num_t *dirty_osds;
            // 节点数组的元素数，决定同步请求的目标范围。
            int dirty_osd_count;
            // 保存待稳定或回滚的对象版本记录，同步时按节点区间索引并逐条持有稳定化引用。
            obj_ver_id *unstable_writes;
            // 记录新副本同步成功后才可删除的旧位置、对象和版本。
            obj_ver_osd_t *copies_to_delete;
            // 已复制到本轮快照中的待删副本条数，供批量删除使用。
            int copies_to_delete_count;
        };
        // 链读先保存逐层位图和位置，再按实际命中的层生成数据请求。
        struct
        {
            // for read_bitmaps
            // 按层号和角色号排列的原始位图，拼接回复时据此查找每个粒度的首个有效层。
            void *snapshot_bitmaps;
            // 从请求镜像向同池父镜像排列的编号数组，下标零代表最上层。
            inode_t *read_chain;
            // 与镜像数组同下标的对象状态指针，供各层选读目标和核对读错时使用。
            pg_osd_set_state_t **chain_states;
            // 纠删池按层号乘 PG 宽度再加角色号索引，每字节标明对应位图是否缺失。
            uint8_t *missing_flags;
            // 同池链的总层数包含请求镜像，没有同池父项时为零并走普通读。
            int chain_size;
            // 位图筛选后的逐层读取计划，后面紧跟按整条链分配的角色描述符和临时位图。
            osd_chain_read_t *chain_reads;
            // 实际需要读取数据的层级请求数，可能少于链长，也可能为零。
            int chain_read_count;
            // 可选的来源层号表位于回复数据位图之后，每个请求粒度占 1、2 或 4 字节。
            void *chain_info;
        };
        // 巡检找不到目标版本时，保留剩余分片以便补查各自的实际版本。
        struct
        {
            // for scrub: parts left when no part of the target version is found
            // 逐项保存待补查的节点、分片对象和返回版本，巡检完成补查后释放。
            obj_ver_osd_t *scrub_parts;
            // 剩余分片数组中有效记录的数量，限定补查和版本比较的范围。
            int scrub_part_count;
        };
    };
};

// 在上一批子请求已结束且调用方用完回复后回收数组，供重提或最终完成复用。
static inline void free_op_subops(osd_primary_op_data_t *op_data)
{
    // 尚未提交过批次或已经回收时无需再次释放。
    if (op_data->subops)
    {
        // 逐项析构由主操作持有的子请求，再释放整批数组。
        delete[] op_data->subops;
        // 清空所有权指针，避免下一次提交或 finish_op 重复释放。
        op_data->subops = NULL;
    }
}

// 在给定元素数的节点数组中查找指定 OSD，供复制写和删除判断旧副本是否仍属于目标集合。
bool contains_osd(osd_num_t *osd_set, uint64_t size, osd_num_t osd_num);
