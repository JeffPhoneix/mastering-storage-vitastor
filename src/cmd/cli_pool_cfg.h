// Copyright (c) Vitaliy Filippov, 2024
// License: VNPL-1.1 (see README.md for details)

#pragma once

#include "json11/json11.hpp"
#include <stdint.h>

// 原地规范化并校验池配置，创建时传空旧值，返回空串才可继续使用候选配置。
std::string validate_pool_config(json11::Json::object & new_cfg, json11::Json old_cfg,
    uint64_t global_block_size, uint64_t global_bitmap_granularity, bool force);
