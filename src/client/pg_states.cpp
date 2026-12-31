// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#include "pg_states.h"

// OSD 发布状态和客户端解析状态都以此为两张对应表的遍历边界。
const int pg_state_bit_count = 18;

// 表中下标用于配对状态名称，位掩码顺序并不等于位号顺序。
const int pg_state_bits[18] = {
    // 前七项对应组的主阶段，状态迁移时替换原阶段。
    PG_STARTING,
    PG_PEERING,
    PG_INCOMPLETE,
    PG_ACTIVE,
    PG_REPEERING,
    PG_STOPPING,
    PG_OFFLINE,
    // 从这里开始的附加位可与主阶段组合，发布时逐个展开已置位的状态。
    PG_DEGRADED,
    // 此处先列不一致和损坏，解析时须按同一位置取名称，不能按位号推算。
    PG_HAS_INCONSISTENT,
    PG_HAS_CORRUPTED,
    PG_HAS_INCOMPLETE,
    PG_HAS_DEGRADED,
    PG_HAS_MISPLACED,
    PG_HAS_UNCLEAN,
    PG_HAS_INVALID,
    PG_LEFT_ON_DEAD,
    PG_SCRUBBING,
    // 目标版本含删除记录时也要把该状态传递给控制面。
    PG_HAS_TOMB,
};

// 这些名称写入 etcd 的 PG 状态数组，客户端逐项匹配并合并对应掩码。
const char *pg_state_names[18] = {
    "starting",
    "peering",
    "incomplete",
    "active",
    "repeering",
    "stopping",
    "offline",
    "degraded",
    "has_inconsistent",
    "has_corrupted",
    "has_incomplete",
    "has_degraded",
    "has_misplaced",
    "has_unclean",
    "has_invalid",
    "left_on_dead",
    "scrubbing",
    "has_tomb",
};

const int object_state_bit_count = 9;

const int object_state_bits[9] = {
    OBJ_DEGRADED,
    OBJ_INCOMPLETE,
    OBJ_MISPLACED,
    OBJ_CORRUPTED,
    OBJ_INCONSISTENT,
    OBJ_TOMB,
    OBJ_NEEDS_STABLE,
    OBJ_NEEDS_ROLLBACK,
    0,
};

const char *object_state_names[9] = {
    "degraded",
    "incomplete",
    "misplaced",
    "corrupted",
    "inconsistent",
    "tomb",
    "needs_stable",
    "needs_rollback",
    "clean",
};
