// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#pragma once

#include <string>
#include <stdint.h>

// 借用已打开的描述符，将字节容量写入 size，可选回填文件建议块大小或设备逻辑扇区字节数，失败时抛出异常。
void check_size(int fd, uint64_t *size, uint64_t *sectsize, const std::string & name);
