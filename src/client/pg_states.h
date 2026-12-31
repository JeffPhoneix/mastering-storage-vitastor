// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#pragma once

#pragma GCC visibility push(default)

// Placement group states
// STARTING -> [acquire lock] -> PEERING -> INCOMPLETE|ACTIVE
// ACTIVE -> REPEERING -> PEERING
// ACTIVE -> STOPPING -> OFFLINE -> [release lock]
// Exactly one of these:
// 新主节点准备登记 PG 归属，尚未取得进入对账阶段所需的条件。
#define PG_STARTING (1<<0)
// 收集各成员的对象版本清单，决定可用版本和待执行的修复动作。
#define PG_PEERING (1<<1)
// 成员或历史集合不足以确认可服务状态，或发现非法角色，整组不能接受正常读写。
#define PG_INCOMPLETE (1<<2)
// 客户端以此位判断 PG 能否接收普通请求，附加异常位仍可能限制就近读。
#define PG_ACTIVE (1<<3)
// 成员变化后先退出活动阶段，等在途工作满足重对账条件再重新收集版本。
#define PG_REPEERING (1<<4)
// 停止接收该组的新工作，待已有请求及相关收尾结束后转入离线。
#define PG_STOPPING (1<<5)
// 本机已不以该组主节点身份服务，副本本地读仍须单独检查 PG 锁。
#define PG_OFFLINE (1<<6)
// Plus any of these:
// 当前可用成员数少于配置组大小，满足激活条件时仍可降级服务。
#define PG_DEGRADED (1<<7)
// 组中存在无法凑齐重建所需分块的对象，其他对象仍可能正常访问。
#define PG_HAS_INCOMPLETE (1<<8)
// 有对象的有效副本或角色数低于当前成员数，需要补齐缺失位置。
#define PG_HAS_DEGRADED (1<<9)
// 有对象的实际存放位置偏离当前目标集合，恢复流程需迁移或清理旧位置。
#define PG_HAS_MISPLACED (1<<10)
// 对账发现未稳定版本，相关对象写入可能要等稳定化或回滚动作完成。
#define PG_HAS_UNCLEAN (1<<11)
// 复制对象出现非零角色或角色越过组大小时置位，对账会阻止整组激活。
#define PG_HAS_INVALID (1<<12)
// 组内至少有对象位置被判为损坏，选择读取来源时需考虑其可用性。
#define PG_HAS_CORRUPTED (1<<13)
// 组内存在内容不一致且无法可靠选出正确副本的对象。
#define PG_HAS_INCONSISTENT (1<<14)
// 仍有历史成员未参与本轮对账，删除和墓碑清理必须考虑其残留数据。
#define PG_LEFT_ON_DEAD (1<<15)
// 标记该组正在执行数据巡检，可与活动阶段同时存在。
#define PG_SCRUBBING (1<<16)
// 有对象的目标版本为墓碑，后台清理据此查找待处理的删除记录。
#define PG_HAS_TOMB (1<<17)

// Lower bits that represent object role (EC 0/1/2... or always 0 with replication)
// 12 bits is a safe default that doesn't depend on pg_stripe_size or pg_block_size
// 取低 12 位得到分块角色，清除这些位后可把同一逻辑条带的各角色归到一起。
#define STRIPE_MASK ((uint64_t)4096 - 1)

// OSD object states
// 目标版本仍可恢复，但在当前成员集合中缺少应有的副本或角色。
#define OBJ_DEGRADED 0x02
// 可用数据角色不足以重建该对象，不能按普通降级对象继续读取。
#define OBJ_INCOMPLETE 0x04
// 对象仍有分块留在目标集合之外，或分块角色与目标节点不匹配。
#define OBJ_MISPLACED 0x08
// OBJ_CORRUPTED is always set with one of OBJ_INCOMPLETE/OBJ_DEGRADED/OBJ_MISPLACED
// 对象含已定位的损坏位置，具体受影响的节点和角色由位置表记录。
#define OBJ_CORRUPTED 0x10
// OBJ_INCONSISTENT is when its replicas don't match, but it's unclear which one is correct
// OBJ_INCONSISTENT may be set with CORRUPTED, but never with other states
// 多份数据互不一致且无法判定正确来源，不能凭副本数量直接选择修复内容。
#define OBJ_INCONSISTENT 0x20
// OBJ_TOMB is an object marked as deleted with a tombstone in the target version
// 目标版本明确表示对象已删除，对账时不能用更早的数据版本填补该对象。
#define OBJ_TOMB 0x40
// 预留给待稳定化的对象状态，实际对账动作由单独的版本清单记录。
#define OBJ_NEEDS_STABLE 0x10000
// 预留给待回滚的对象状态，具体回退版本由回滚请求逐项携带。
#define OBJ_NEEDS_ROLLBACK 0x20000

// 发布和解析 PG 状态时按表取掩码，不能假定数组下标就是位号。
extern const int pg_state_bits[];
// 与掩码表逐项对应，名称是 OSD 和客户端经 etcd 交换的状态值。
extern const char *pg_state_names[];
// 同时限定名称查找和状态展开的范围，遍历完仍未命中表示未知状态词。
extern const int pg_state_bit_count;

extern const int object_state_bits[];
extern const char *object_state_names[];
extern const int object_state_bit_count;

#pragma GCC visibility pop
