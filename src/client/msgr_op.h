// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#pragma once

#include <memory>

#include <sys/uio.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <stdlib.h>

#include "osd_ops.h"

// 入站操作由本端接收并执行，发送的是该操作的回复。
#define OSD_OP_IN 0
// 外发操作由本端发起，等待对端回复或本地取消回调。
#define OSD_OP_OUT 1

// 每个向量对象先内置 16 个片段描述符，短列表无需额外分配数组。
#define OSD_OP_INLINE_BUF_COUNT 16

// 每个 AES-256-XTS 键占 64 字节，供 inode 键链分配和定位使用。
#define AES_256_XTS_KEY_SIZE 64

// Kind of a vector with small-list-optimisation
// 用一组内存片段描述操作数据，维护消费位置而不接管各片段的内容。
struct osd_op_buf_list_t
{
    // 三者均以描述符个数计，依次为已登记总数、数组容量和已完整消费的前缀长度。
    int count = 0, alloc = OSD_OP_INLINE_BUF_COUNT, done = 0;
    // 当前描述符数组的起点，构造后指向内联区，扩容后可改指堆内存。
    iovec *buf = NULL;
    // 短列表直接使用对象内的槽位，析构时无需单独释放。
    iovec inline_buf[OSD_OP_INLINE_BUF_COUNT];

    // 创建空列表，初始容量由内置描述符数组提供。
    inline osd_op_buf_list_t()
    {
        // 首次追加可直接写入本对象的内联存储。
        buf = inline_buf;
    }

    // 复制描述符列表，底层数据仍与源列表共享，消费下标从零开始。
    inline osd_op_buf_list_t(const osd_op_buf_list_t & other)
    {
        // 让副本先使用自己的内联区，避免引用源对象内部的描述符数组。
        buf = inline_buf;
        // 按源列表的全部登记项追加，必要时为副本单独扩容。
        append(other);
    }

    // 用另一列表的描述符替换当前内容，保留本对象已经分配的容量。
    inline osd_op_buf_list_t & operator = (const osd_op_buf_list_t & other)
    {
        // 先清空当前计数和进度，因此同一对象自赋值也会清空源计数。
        reset();
        // 从源数组起点复制地址与长度，源数据本身不随赋值复制。
        append(other);
        // 返回已更新的列表，使赋值表达式仍引用目标对象。
        return *this;
    }

    // 析构只回收为描述符扩容的数组，片段数据仍由各自所有者管理。
    inline ~osd_op_buf_list_t()
    {
        // 排除空指针和内置数组，只有独立分配的描述符存储可交给 free。
        if (buf && buf != inline_buf)
        {
            // 一次归还整块描述符数组，不逐项释放 iov_base。
            free(buf);
        }
    }

    // 丢弃全部片段和消费进度，保留当前数组供下一批描述符使用。
    inline void reset()
    {
        // 下一次追加从数组首槽重新登记。
        count = 0;
        // 新列表没有已经消费的前缀。
        done = 0;
    }

    // 取得尚未完全消费的首个描述符，调用者应结合剩余项数使用。
    inline iovec* get_iovec()
    {
        // 跳过已完整消费的片段，部分消费的首项已由 eat 原地调整。
        return buf + done;
    }

    // 返回剩余描述符个数，片段字节长度由各自的 iov_len 给出。
    inline int get_size()
    {
        // 扣除整段消费的前缀，尚有剩余字节的片段仍计为一项。
        return count - done;
    }

    // 追加另一列表从下标零到 count 之前的全部描述符，保留当前消费位置。
    inline void append(const osd_op_buf_list_t & other)
    {
        // 按两份列表的登记总数检查容量，已消费的前缀仍占用原槽位。
        if (count+other.count > alloc)
        {
            // 仍在内联区时必须先分配堆数组，不能对对象内部地址直接扩容。
            if (buf == inline_buf)
            {
                // 记下原内联容量，迁移时按这个槽位数复制旧数组。
                int old = alloc;
                // 把合并所需槽位数向上取整到 16 的倍数。
                alloc = (((count+other.count+15)/16)*16);
                // 按描述符大小将容量换算为分配字节数。
                buf = (iovec*)malloc(sizeof(iovec) * alloc);
                // 分配失败时无法容纳整批描述符，当前接口没有错误返回通道。
                if (!buf)
                {
                    fprintf(stderr, "Failed to allocate %u bytes\n", (int)sizeof(iovec) * alloc);
                    // 终止进程，避免继续往空数组写入片段。
                    exit(1);
                }
                // 将内联数组迁到堆上，片段指向的数据仍留在原处。
                memcpy(buf, inline_buf, sizeof(iovec) * old);
            }
            // 已经使用堆数组时可以直接扩大现有分配。
            else
            {
                // 一次算足整批追加后的容量，按 16 项对齐。
                alloc = (((count+other.count+15)/16)*16);
                // 保留旧描述符并更新可能因扩容而变化的数组地址。
                buf = (iovec*)realloc(buf, sizeof(iovec) * alloc);
                // 扩容失败后无法继续保存待追加的描述符。
                if (!buf)
                {
                    fprintf(stderr, "Failed to allocate %u bytes\n", (int)sizeof(iovec) * alloc);
                    // 直接结束进程，调用方不会收到部分追加成功的结果。
                    exit(1);
                }
            }
        }
        // 从源下标零逐项复制，源列表的 done 不会缩小本次追加范围。
        for (int i = 0; i < other.count; i++)
        {
            // 复制一个地址和字节长度到目标尾部，再推进登记项数。
            buf[count++] = other.buf[i];
        }
    }

    // 登记一段起始地址为 nbuf、长度为 len 字节的操作数据。
    inline void push_back(void *nbuf, size_t len)
    {
        // 已登记项填满数组时，必须先为新片段腾出描述符槽位。
        if (count >= alloc)
        {
            // 首次超出内联容量时将既有描述符搬到独立数组。
            if (buf == inline_buf)
            {
                // 保存旧容量，供后面完整迁移已满的内联数组。
                int old = alloc;
                // 默认 16 个内联槽用尽后，首次单项扩容得到 17 个槽。
                alloc = ((alloc/16)*16 + 1);
                // 为原有片段和即将追加的新片段分配描述符存储。
                buf = (iovec*)malloc(sizeof(iovec) * alloc);
                // 没有取得堆数组时无法安全写入超出内联容量的下一项。
                if (!buf)
                {
                    fprintf(stderr, "Failed to allocate %u bytes\n", (int)sizeof(iovec) * alloc);
                    // 分配失败直接退出，不向调用者返回缺少片段的列表。
                    exit(1);
                }
                // 迁移原有描述符，保留每个片段的地址和当前长度。
                memcpy(buf, inline_buf, sizeof(iovec)*old);
            }
            // 后续单项追加用尽堆数组时，继续在原分配基础上扩展。
            else
            {
                // 容量小于 16 时补到 16，否则在当前容量上增加 16 个槽。
                alloc = alloc < 16 ? 16 : (alloc+16);
                // 重新取得足够大的数组，旧描述符由重新分配操作保留。
                buf = (iovec*)realloc(buf, sizeof(iovec) * alloc);
                // 新数组不可用时不能继续向原容量以外追加。
                if (!buf)
                {
                    fprintf(stderr, "Failed to allocate %u bytes\n", (int)sizeof(iovec) * alloc);
                    // 扩容错误在这里终止进程，没有上层重试分支。
                    exit(1);
                }
            }
        }
        // 把数据地址和字节数写入尾槽并增加项数，底层数据无需在此复制。
        buf[count++] = { .iov_base = nbuf, .iov_len = len };
    }

    // 按实际完成的字节数推进列表，允许一次跨过多个完整片段。
    inline void eat(int result)
    {
        // 只在仍有正数字节待扣且还有片段时继续，零值和负值不改变进度。
        while (result > 0 && done < count)
        {
            // 直接引用首个未完成描述符，便于短传输后原地调整剩余范围。
            iovec & iov = buf[done];
            // 本次完成量覆盖整个片段时，等长也视为完整消费。
            if (iov.iov_len <= result)
            {
                // 扣掉当前片段的字节数，余量继续用于后面的片段。
                result -= iov.iov_len;
                // 完整消费一项，下一轮从后一个描述符开始。
                done++;
            }
            // 完成量只覆盖当前片段的前部，仍需保留这一项。
            else
            {
                // 从片段长度中扣除已完成字节，留下待传输长度。
                iov.iov_len -= result;
                // 按字节移动起点，使下次传输从未完成的位置继续。
                iov.iov_base = (uint8_t*)iov.iov_base + result;
                // 本次完成量已全部用完，后续描述符保持原样。
                break;
            }
        }
    }
};

// 本地执行阶段关联的块存储请求，消息操作仅在执行期间保存其指针。
struct blockstore_op_t;

// 主 OSD 执行阶段使用的状态，包含子操作和条带等上下文。
struct osd_primary_op_data_t;

// 为数据读写提供当前 inode 及其父链的密钥和位图解释参数。
struct osd_op_enc_t
{
    // Keys may contain more information in the future, like encryption algorithm and key ID
    // In this case, key_chain will become inode_key_t* with inode_key_t also being a structure
    // Currently all keys are required to be 512 bit (64 byte) long, for AES-256-XTS
    // Raw pointers are convenient for messenger code; external users may use shared_ptr aliasing
    // to implement complex freeing of osd_op_enc_t along with their external inode cache info
    // 下标零对应当前 inode，后续项对应父链，未配置密钥的层可为空。
    uint8_t** key_chain = NULL;
    // 链中的层数包含无密钥层，读取时用于解释每个数据块的来源下标。
    size_t chain_size = 0;
    // 从回复位图起点到链来源信息的字节偏移，要求返回来源链时用于定位。
    uint32_t read_chain_bitmap_pos = 0;
    // 位图每一位覆盖的数据字节数，也用作分块加解密的粒度。
    uint32_t bitmap_granularity = 0;
};

// 一笔入站请求或外发请求的共享状态，贯穿协议收发、OSD 执行和结果通知。
struct __attribute__((visibility("default"))) osd_op_t
{
    // 记录实时时钟的秒与纳秒分量，结束秒为零时执行统计会补取结束时刻。
    timespec tv_begin = { 0 }, tv_end = { 0 };
    // 默认按入站请求处理，主动发起的请求须标为外发以登记回复和取消回调。
    uint64_t op_type = OSD_OP_IN;
    // 消息器用此 ID 查找连接，零值未绑定有效连接，内部操作另用 SELF_CLIENT。
    uint64_t client_id = 0;
    // 子操作记录目标 OSD 编号，本地执行时也可填入本机编号。
    osd_num_t osd_num = 0;
    // 原请求的协议联合体，公共头携带操作码和连接内请求编号。
    osd_any_op_t req;
    // 承载正常回复或本地合成的失败回复，回调据其中的 retval 判断结果。
    osd_any_reply_t reply;
    // 指向尚未收尾的块存储操作，执行完成路径须在本对象析构前解除关联。
    blockstore_op_t *bs_op = NULL;
    // 操作持有的主体数据分配块，仍非空时由析构函数释放。
    void *buf = NULL;
    // bitmap, bitmap_len, bmp_data are only meaningful for reads
    // 位图或属性数据的访问地址，可指向外部缓冲、内嵌存储或独立分配区。
    void *bitmap = NULL;
    // 预期回复位图的字节数，接收成功回复时用于核对协议声明的长度。
    uint32_t bitmap_len = 0;
    // 小块属性数据可直接放进这个机器字，避免另行分配位图缓冲。
    size_t bmp_data = 0;
    // 保存操作自行分配的位图整块内存起点，析构时据此统一释放。
    uint8_t *bitmap_buf = NULL;
    // 用于读改写或接收暂存，子操作若临时借用条带地址须在析构前清空。
    void *rmw_buf = NULL;
    // 共享本次数据加解密所需的键链上下文，使异步收发期间相关信息仍可访问。
    std::shared_ptr<osd_op_enc_t> enc;
    // 保存网络消息的 64 位校验值，收齐后按协商的校验范围比对摘要。
    uint64_t csum = 0; // network layer checksum
    // 主操作执行期间关联的 PG 和子操作状态，由执行层完成路径清理。
    osd_primary_op_data_t* op_data = NULL;
    // 外发回复、断连取消或内部操作完成时通知持有者，回调可能释放当前操作。
    std::function<void(osd_op_t*)> callback;

    // 描述本次收发的数据片段，片段内容的生命周期由操作或外部调用者维持。
    osd_op_buf_list_t iov;

    // 要求执行层状态已解除关联，随后回收操作仍持有的数据分配块。
    ~osd_op_t();
    // 连接不可用时向有回调的外发请求交付 -EPIPE，其余操作直接销毁。
    void cancel();

    // 判断受支持的二级操作是否携带恢复标志，供限速和分类统计使用。
    bool is_recovery_related();
    // 声明返回 64 位数据校验值的接口，当前收发路径直接使用分段摘要状态。
    uint64_t calc_data_checksum();
};
