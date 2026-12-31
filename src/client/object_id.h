// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#pragma once

#include <stdint.h>
#include <functional>

// 复制池的各副本保存相同数据，逻辑条带只含一个数据块。
#define POOL_SCHEME_REPLICATED 1
// XOR 池用异或生成校验块，寻址时要区分数据块和校验块角色。
#define POOL_SCHEME_XOR 2
// EC 池按总角色数减去校验块数计算每条带的数据块数。
#define POOL_SCHEME_EC 3
// 配置解析只接受大于零且严格小于该上界的池号。
#define POOL_ID_MAX 0x10000
// 完整 inode 的高 16 位留给池号，余下 48 位标识池内映像。
#define POOL_ID_BITS 16
// 客户端和 OSD 都先从完整 inode 提取池号，再查该池的条带与 PG 配置。
#define INODE_POOL(inode) (pool_id_t)((inode) >> (64 - POOL_ID_BITS))
// 屏蔽高位池号，取得可与池内元数据编号比较的部分。
#define INODE_NO_POOL(inode) (inode_t)((inode) & (((uint64_t)1 << (64-POOL_ID_BITS)) - 1))
// 先清除原有池号再写入指定池，使已有高位不会混入新的对象地址。
#define INODE_WITH_POOL(pool_id, inode) (((inode_t)(pool_id) << (64-POOL_ID_BITS)) | INODE_NO_POOL(inode))

// 网络读写和块存储对象键都使用含池号的完整映像编号。
typedef uint64_t inode_t;

// Pool ID is 16 bits long
// 内存中的池号使用 32 位容器，编码进 inode 时只保留规定的位宽。
typedef uint32_t pool_id_t;

// OSD 编号用于查找对端连接，PG 成员表中的零值表示该位置没有节点。
typedef uint64_t osd_num_t;
// 池内 PG 从 1 编号，条带映射取余后还要加一。
typedef uint32_t pg_num_t;

// 主节点的 PG 表和副本的锁表都要用池号与组号共同定位。
struct pool_pg_num_t
{
    // 同样的组号可出现在多个池中，先限定配置所属的池。
    pool_id_t pool_id;
    // 保存按该池映射参数算出的组号，不能直接当作从零开始的数组下标。
    pg_num_t pg_num;
};

// 16 bytes per object/stripe id
// stripe = (start of the parity stripe + peer role)
// i.e. for example (256KB + one of 0,1,2)
// 紧凑的对象键同时用于副本请求和块存储索引，版本由外层另行指定。
struct __attribute__((__packed__)) object_id
{
    // 用完整 inode 区分不同池或不同映像中偏移相同的对象。
    inode_t inode;
    // 主请求取逻辑条带起始字节偏移，分发到具体分块时再并入低位角色号。
    uint64_t stripe;
};

// 比较具体分块身份，调用者若要按逻辑条带归组须先清掉角色位。
inline bool operator == (const object_id & a, const object_id & b)
{
    // 映像和含角色的条带值都相同才命中同一个对象键。
    return a.inode == b.inode && a.stripe == b.stripe;
}

// 供遍历者判断是否已经离开当前对象。
inline bool operator != (const object_id & a, const object_id & b)
{
    // 即便属于同一映像，换到另一条带或另一角色也要分开处理。
    return a.inode != b.inode || a.stripe != b.stripe;
}

// 有序索引把同一映像的对象放在一起，便于按偏移范围扫描。
inline bool operator < (const object_id & a, const object_id & b)
{
    // 先按完整 inode 排序，只有映像相同时才比较条带及其角色。
    return a.inode < b.inode || a.inode == b.inode && a.stripe < b.stripe;
}

// 56 = 24 + 32 bytes per dirty entry in memory (obj_ver_id => dirty_entry)
// 把对象和版本打包成脏记录键，也作为列举、稳定化和回滚的数组元素。
struct __attribute__((__packed__)) obj_ver_id
{
    // 标识要查询或改变版本状态的具体分块。
    object_id oid;
    // 同一分块可有多个待处理版本，批量操作逐项携带目标版本号。
    uint64_t version;
};

// 判断两条记录是否指向同一对象的同一次版本。
inline bool operator == (const obj_ver_id & a, const obj_ver_id & b)
{
    // 复用对象键比较后再核对版本，避免把新旧记录合并。
    return a.oid == b.oid && a.version == b.version;
}

// 脏记录有序表依靠此顺序连续查找一个对象的历史版本。
inline bool operator < (const obj_ver_id & a, const obj_ver_id & b)
{
    // 先确定对象顺序，同一对象内再按版本号从小到大排列。
    return a.oid < b.oid || a.oid == b.oid && a.version < b.version;
}

// 让有序 PG 表能从指定池的起点连续遍历该池各组。
inline bool operator < (const pool_pg_num_t & a, const pool_pg_num_t & b)
{
    // 不同池按池号排列，同池才按组号排列。
    return a.pool_id < b.pool_id || a.pool_id == b.pool_id && a.pg_num < b.pg_num;
}

// 查询 PG 或锁记录时以完整的池组组合判等。
inline bool operator == (const pool_pg_num_t & a, const pool_pg_num_t & b)
{
    // 两个维度均匹配才可复用同一组的状态。
    return a.pool_id == b.pool_id && a.pg_num == b.pg_num;
}

// 判断两次映射是否指向不同的放置组。
inline bool operator != (const pool_pg_num_t & a, const pool_pg_num_t & b)
{
    // 跨池时即使组号未变，也已经切换了 PG。
    return a.pool_id != b.pool_id || a.pg_num != b.pg_num;
}

namespace std
{
    // 为按对象跟踪未稳定写入等内存表提供散列键。
    template<> struct hash<object_id>
    {
        // 散列只决定容器查找位置，网络路由另按池配置计算 PG。
        inline size_t operator()(const object_id &s) const
        {
            // 每个对象从同一初值开始，散列结果不依赖遍历顺序。
            size_t seed = 0;
            // Copy-pasted from spp::hash_combine()
            // 先混入含池号的 inode，区分不同映像的同一偏移。
            seed ^= (s.inode + 0xc6a4a7935bd1e995 + (seed << 6) + (seed >> 2));
            // 再混入完整条带值，让同一条带的不同角色也参与散列。
            seed ^= (s.stripe + 0xc6a4a7935bd1e995 + (seed << 6) + (seed >> 2));
            // 容器仍通过对象判等确认散列碰撞时的实际身份。
            return seed;
        }
    };

    // 为需要同时区分对象和版本的无序容器定义键的散列规则。
    template<> struct hash<obj_ver_id>
    {
        // 按版本键的三个组成部分依次累积散列值。
        inline size_t operator()(const obj_ver_id &s) const
        {
            // 从固定初值开始，使相等的版本键得到相同结果。
            size_t seed = 0;
            // Copy-pasted from spp::hash_combine()
            // 首先纳入目标映像及其所属池。
            seed ^= (s.oid.inode + 0xc6a4a7935bd1e995 + (seed << 6) + (seed >> 2));
            // 接着纳入条带起点和分块角色，确定具体对象。
            seed ^= (s.oid.stripe + 0xc6a4a7935bd1e995 + (seed << 6) + (seed >> 2));
            // 最后纳入版本号，避免同一对象的历史版本只按对象地址散列。
            seed ^= (s.version + 0xc6a4a7935bd1e995 + (seed << 6) + (seed >> 2));
            // 返回供容器选桶的组合值，原版本号仍保存在键中。
            return seed;
        }
    };

    // 为跨池保存 PG 记录的无序容器提供组合键散列。
    template<> struct hash<pool_pg_num_t>
    {
        // 散列覆盖与 PG 判等相同的两个编号。
        inline size_t operator()(const pool_pg_num_t &s) const
        {
            // 每次查找从相同初值重新组合池号和组号。
            size_t seed = 0;
            // 先引入池号，避免只依赖各池重复使用的组号。
            seed ^= ((size_t)s.pool_id + 0xc6a4a7935bd1e995 + (seed << 6) + (seed >> 2));
            // 在池号结果上继续混入池内 PG 编号。
            seed ^= ((size_t)s.pg_num + 0xc6a4a7935bd1e995 + (seed << 6) + (seed >> 2));
            // 将组合结果交给容器，发生碰撞时仍比较完整池组键。
            return seed;
        }
    };
}
