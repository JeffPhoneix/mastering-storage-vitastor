#pragma once

#include <stdint.h>

// https://software.intel.com/sites/landingpage/IntrinsicsGuide/
// unsigned int _mm_crc32_u16 (unsigned int crc, unsigned short v)
// unsigned int _mm_crc32_u32 (unsigned int crc, unsigned int v)
// unsigned __int64 _mm_crc32_u64 (unsigned __int64 crc, unsigned __int64 v)
// unsigned int _mm_crc32_u8 (unsigned int crc, unsigned char v)

#pragma GCC visibility push(default)

#ifdef __cplusplus
extern "C" {
#endif
// 从已有 CRC 续算 buf 中的 len 个字节，独立校验块通常从零开始。
uint32_t crc32c(uint32_t crc, const void *buf, size_t len);
// 按左侧零字节、有效数据、右侧零字节的顺序续算，允许以空数据表示纯零缺口。
uint32_t crc32c_pad(uint32_t prev_crc, const void *buf, size_t len, size_t left_pad, size_t right_pad);
// 与补零接口共用调用签名，小写入忽略两端缺口，只将 len 个实际数据字节计入校验。
uint32_t crc32c_nopad(uint32_t prev_crc, const void *buf, size_t len, size_t left_pad, size_t right_pad);
// CRC 和 XXH3 分批读取这块共享的 4096 字节全零缓冲，调用方应保持其内容不变。
extern uint8_t zero_page[4096];
#ifdef __cplusplus
};
#endif

#pragma GCC visibility pop
