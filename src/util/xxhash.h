// 7.5k LOC header is not a header
// This is a real header for xxhash3

#pragma once

#include <stdint.h>
#include <stddef.h>

#if defined(__cplusplus) && !defined(XXH_NO_EXTERNC_GUARD)
extern "C" {
#endif

#if !defined(XXH_INLINE_ALL) && !defined(XXH_PRIVATE_API)
#  if defined(_WIN32) && defined(_MSC_VER) && (defined(XXH_IMPORT) || defined(XXH_EXPORT))
#    ifdef XXH_EXPORT
#      define XXH_PUBLIC_API __declspec(dllexport)
#    elif XXH_IMPORT
#      define XXH_PUBLIC_API __declspec(dllimport)
#    endif
#  else
#    define XXH_PUBLIC_API   /* do nothing */
#  endif
#endif

#ifdef __has_attribute
# define XXH_HAS_ATTRIBUTE(x) __has_attribute(x)
#else
# define XXH_HAS_ATTRIBUTE(x) 0
#endif

#if XXH_HAS_ATTRIBUTE(noescape)
# define XXH_NOESCAPE __attribute__((__noescape__))
#else
# define XXH_NOESCAPE
#endif

// 消息收发双方按此字节数定位密钥与 IV 之后供 XXH3 使用的附加材料。
#define XXH_SECRET_DEFAULT_SIZE 192

// 流式接口通过状态码报告初始化、更新或释放操作的结果。
typedef enum {
    // 零表示本次状态操作成功，可以继续使用相应的计算结果。
    XXH_OK = 0,
    // 状态指针为空或自定义材料不满足重置要求时可返回此错误。
    XXH_ERROR
} XXH_errorcode;
// 消息校验保留完整的 64 位摘要，块存储的 XXH3_32 格式只取低 32 位。
typedef uint64_t XXH64_hash_t;
// 为分派接口保留由两个 64 位部分组成的完整 128 位结果布局。
typedef struct {
    // 保存摘要数值的低 64 位。
    XXH64_hash_t low64;   /*!< `value & 0xFFFFFFFFFFFFFFFF` */
    // 保存摘要数值的高 64 位，与低位共同表示完整结果。
    XXH64_hash_t high64;  /*!< `value >> 64` */
} XXH128_hash_t;

// 对连续的 length 个字节一次计算默认摘要，块存储可直接用它校验完整缓冲。
XXH64_hash_t XXH3_64bits(const void* input, size_t length);
// 同一计算入口在此补充纯函数属性，结果依赖输入内容且调用不修改外部状态。
__attribute__((__pure__)) XXH64_hash_t XXH3_64bits( const void* input, size_t length);
// 用指定的 64 位种子计算整段数据，复算时需使用相同种子和字节范围。
__attribute__((__pure__)) XXH64_hash_t XXH3_64bits_withSeed( const void* input, size_t length, XXH64_hash_t seed);
// 一次性计算时分别以字节给出数据和自定义材料的长度，材料至少需要 136 字节。
__attribute__((__pure__)) XXH64_hash_t XXH3_64bits_withSecret( const void* data, size_t len, const void* secret, size_t secretSize);
// 不透明状态保存分段计算进度，连接的收发方向各自持有一份。
typedef struct XXH3_state_s XXH3_state_t;
// 为流式计算分配状态，失败返回空指针，成功后须先重置再输入首段数据。
__attribute__((__malloc__)) XXH3_state_t* XXH3_createState(void);
// 归还创建接口分配的状态，连接析构或整批块校验结束后不再使用该指针。
XXH_errorcode XXH3_freeState(XXH3_state_t* statePtr);
// 将计算进度复制到独立且不重叠的目标状态，外部材料仍由原提供者保管。
void XXH3_copyState( XXH3_state_t* dst_state, const XXH3_state_t* src_state);
// 以默认参数开始新消息或新校验块，复用状态分配并清除上一次的累计进度。
XXH_errorcode XXH3_64bits_reset( XXH3_state_t* statePtr);
// 按给定种子重新开始分段计算，种子为零时沿用默认重置路径。
XXH_errorcode XXH3_64bits_reset_withSeed( XXH3_state_t* statePtr, XXH64_hash_t seed);
// 重置时借用至少 136 字节的外部材料，调用方须在本轮计算期间保持其地址和内容有效。
XXH_errorcode XXH3_64bits_reset_withSecret( XXH3_state_t* statePtr, const void* secret, size_t secretSize);
// 按消息或块内顺序追加本段实际处理的字节，分次收发时保留此前累计的进度。
XXH_errorcode XXH3_64bits_update ( XXH3_state_t* statePtr, const void* input, size_t length);
// 读取当前累计数据的 64 位摘要，状态仍可继续更新，下一轮计算需另行重置。
__attribute__((__pure__)) XXH64_hash_t XXH3_64bits_digest ( const XXH3_state_t* statePtr);

#if defined (__cplusplus) && !defined(XXH_NO_EXTERNC_GUARD)
} /* extern "C" */
#endif
