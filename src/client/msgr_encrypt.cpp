// Copyright (c) Vitaliy Filippov, 2026+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#undef NDEBUG
#include <assert.h>

#ifdef WITH_ISAL_CRYPTO
#include <isa-l_crypto/isal_crypto_api.h>
#endif

#include "str_util.h"
#include "etcd_state_client.h"
#include "messenger.h"
#include "msgr_encrypt.h"
#include "http_client.h"
#include "openssl_util.h"

#include <openssl/ssl.h>
#include <openssl/err.h>

// 创建写侧分块加密器，OpenSSL 后端先选定算法，稍后再装入请求密钥。
op_aes_xts_encrypt_t::op_aes_xts_encrypt_t()
{
#ifndef WITH_ISAL_CRYPTO
    // 为后续整块加密申请可重复初始化的 EVP 上下文。
    if (!(ctx = EVP_CIPHER_CTX_new()))
    {
        ERR_print_errors_fp(stderr);
        // 缺少加密上下文时无法继续构造写侧对象，直接终止进程。
        abort();
    }
    // 请求关闭填充，收发两端按等长的数据块推进。
    EVP_CIPHER_CTX_set_padding(ctx, 0);
    // 此时只选择 AES-256-XTS，密钥和块 IV 分别在后续两个阶段设置。
    if (EVP_EncryptInit_ex(ctx, EVP_aes_256_xts(), NULL, NULL, NULL) != 1)
    {
        ERR_print_errors_fp(stderr);
        // 算法初始化失败时不允许退回明文发送。
        abort();
    }
#endif
}

// 回收写侧对象拥有的后端上下文和分块缓冲区。
op_aes_xts_encrypt_t::~op_aes_xts_encrypt_t()
{
    // 若仍有密文等待输出，销毁对象会丢失这个块的尾部。
    assert(!encrypted);
#ifndef WITH_ISAL_CRYPTO
    // 释放构造时创建的 EVP 加密上下文。
    EVP_CIPHER_CTX_free(ctx);
#endif
    // 整块直出可能从未申请临时空间，只回收实际分配的块。
    if (tmp)
        free(tmp);
}

// 为新写操作重置分块进度，允许复用上一笔请求留下的同尺寸缓冲区。
void op_aes_xts_encrypt_t::start(osd_client_t *cl, uint8_t *key, uint64_t start_offset, size_t block_size)
{
    // 上一笔请求必须已经交完暂存密文才能重新绑定对象。
    assert(!encrypted);
    // 切换到本次发送连接，后续 GCM 更新从该连接取状态。
    this->cl = cl;
    // 保存镜像内的请求起点，逐块计算 IV 时再叠加相对偏移。
    this->start_offset = start_offset;
    // 保留操作提供的密钥指针，ISA-L 在每次整块变换时读取它。
    this->key = key;
    // 使用本次操作的位图粒度作为 XTS 数据块长度。
    this->block_size = block_size;
    // 新请求尚未消费明文，也没有等待输出的密文片段。
    this->offset = 0;
    this->encrypted = false;
    this->tmp_pos = 0;
    // 对象池可能跨不同块大小的请求复用，只保留容量恰好匹配的临时块。
    if (tmp && tmp_size != block_size)
    {
        // 释放旧块并清空容量记录，直到遇到分片时才重新申请。
        free(tmp);
        tmp = NULL;
        tmp_size = 0;
    }
#ifndef WITH_ISAL_CRYPTO
    // 沿用构造时选择的算法，为本次写操作换入整条 XTS 密钥。
    if (EVP_EncryptInit_ex(ctx, NULL, NULL, key, NULL) != 1)
    {
        ERR_print_errors_fp(stderr);
        // 密钥装载失败后不能沿用上次请求的加密状态。
        abort();
    }
#endif
}

// 将当前一个完整数据块加密到指定位置，块内分片由外层先拼齐。
void op_aes_xts_encrypt_t::encrypt_block(uint8_t *in, uint8_t *out)
{
    // 先将 16 字节 IV 全部清零，未写入偏移的部分保持为零。
    uint8_t iv[16] = { 0 };
    // 去掉请求内已拼入的块内字节数，再加上请求起点得到块首字节偏移。
    *((uint64_t*)iv) = start_offset + offset - offset%block_size;
#ifdef WITH_ISAL_CRYPTO
    // 按 ISA-L 的参数顺序传入密钥后半段和前半段，一次变换整块。
    int r = isal_aes_xts_enc_256(key+32, key, iv, block_size, in, out);
    // 此处仅允许成功码和两半密钥相同的返回码通过断言。
    assert(r == 0 || r == ISAL_CRYPTO_ERR_XTS_SAME_KEYS);
#else
    // 保留本次请求的密钥，只为当前块更新 IV。
    if (EVP_EncryptInit_ex(ctx, NULL, NULL, NULL, iv) != 1)
    {
        ERR_print_errors_fp(stderr);
        // 块位置初始化失败时不能继续使用上一块的 IV。
        abort();
    }
    // 接收 EVP 实际写出的字节数，供外层等长记账前核对。
    int actual_out = 0;
    // 整块交给 EVP，避免把同一 XTS 数据单元拆成多次变换。
    if (EVP_EncryptUpdate(ctx, out, &actual_out, in, block_size) != 1)
    {
        ERR_print_errors_fp(stderr);
        // 变换失败时终止进程，不能把未完成的输出交给发送层。
        abort();
    }
    // 后续按整块推进输出位置，要求本次已经产生全部密文。
    assert(actual_out == block_size);
#endif
}

// 将已经过 XTS 的片段放入发送缓冲区，按载荷协商结果决定是否再做 GCM。
static inline void copy_or_gcm(osd_client_t *cl, uint8_t *out, uint8_t *in, size_t n)
{
    // 只有载荷模式恰为 GCM 才更新传输密码状态，其余模式直接复制这 n 字节。
    if (cl->proto_csum_status != MSGR_CSUM_GCM)
        memcpy(out, in, n);
    else
    {
#ifdef WITH_ISAL_CRYPTO
        // 用本端预计算密钥续接当前消息的发送上下文，片段间不重置 IV。
        int r = isal_aes_gcm_enc_256_update(&cl->my_key_isal, cl->enc_ctx, out, in, n);
        // ISA-L 更新失败时不能把该片段记作已加密。
        assert(!r);
#else
        // 记录 OpenSSL 为当前片段实际产生的传输密文字节数。
        int actual_out;
        // 在连接已有的 GCM 消息上追加片段，消息标签由发送器收尾时生成。
        if (EVP_EncryptUpdate(cl->enc_ctx, out, &actual_out, in, n) != 1)
        {
            fprintf(stderr, "EncryptUpdate error: ");
            ERR_print_errors_fp(stderr);
            // 当前消息的传输加密状态已无法继续，直接终止进程。
            abort();
        }
        // 调用者按 n 字节推进，要求 GCM 更新没有滞留输出。
        assert(actual_out == n);
#endif
    }
}

// 在一次更新中处理当前块或其剩余输出，分别报告明文消费量和密文交付量。
void op_aes_xts_encrypt_t::update(uint8_t *in, size_t max_in, uint8_t *out, size_t max_out, size_t & done_in, size_t & done_out)
{
    // Fucking AES-XTS implementations (all of them) don't have streaming support,
    // crafting IV to resume encryption is slow, so we have to accumulate a full block
    // and encrypt it at once :-(
    // And then we have to support consuming it in parts because it's simpler for the
    // higher layers.
    // 先交完上次已加密的块，本轮无需再次读取输入。
    if (encrypted)
    {
        // Copy accumulated and encrypted output
        // 待交付的密文必须仍保存在对象自有的临时块中。
        assert(tmp);
        // 即使输出缓冲区更大，也只取本块尚未交付的部分。
        if (max_out > block_size - tmp_pos)
            max_out = block_size - tmp_pos;
        // 从上次停下的位置继续复制或执行传输加密，避免重复更新 GCM。
        copy_or_gcm(cl, out, tmp + tmp_pos, max_out);
        // 对外报告新增密文字节，同时记住临时块内部的下一处读取位置。
        done_out += max_out;
        tmp_pos += max_out;
        // 只有整块密文全部交付后，外层才可以离开当前输入段。
        if (tmp_pos >= block_size)
        {
            // 解除待输出状态，让下一轮可以装入新的明文块。
            encrypted = false;
            // 补记首次短输出时暂扣的最后一个输入字节。
            done_in += 1;
        }
    }
    // 当前输入不足以补齐一块，只积攒明文，不产生密文。
    else if (max_in < block_size - offset%block_size)
    {
        // Just accumulate input
        // 首次遇到跨输入段的块时才需要持有拼接空间。
        if (!tmp)
        {
            // 预留一个完整数据块，并保存容量供下次绑定请求时检查。
            tmp = (uint8_t*)malloc_or_die(block_size);
            tmp_size = block_size;
        }
        // 追加到当前块已经收集的明文后面，保留前一片段的内容。
        memcpy(tmp + offset%block_size, in, max_in);
        // 本段已全部复制，可以推进外层输入游标和内部相对偏移。
        done_in += max_in;
        offset += max_in;
    }
    // 输入足够完成一块，但输出放不下整块，必须保留尚未交付的密文。
    else if (max_out < block_size)
    {
        // Accumulate and encrypt input in <tmp>, then copy part of it to <out>
        // 即使输入连续，短输出也需要临时块保存变换结果。
        if (!tmp)
        {
            // 分配可原地加密的整块空间并登记其字节容量。
            tmp = (uint8_t*)malloc_or_die(block_size);
            tmp_size = block_size;
        }
        // 本轮只取补齐当前块所需的明文字节，下一块留给后续更新。
        max_in = block_size - offset%block_size;
        // 把缺少的尾部拼到现有块内偏移处。
        memcpy(tmp + offset%block_size, in, max_in);
        // 一次原地完成 XTS 加密，后续分次输出无需重新变换。
        encrypt_block(tmp, tmp);
        // 标记临时块已变成待交付密文，禁止下一轮覆盖它。
        encrypted = true;
        // 仅把当前输出窗口容得下的前缀送入传输层。
        copy_or_gcm(cl, out, tmp, max_out);
        // 下次从这个密文字节位置继续输出。
        tmp_pos = max_out;
        // 暂扣一个输入字节，使外层在明文已装完时仍能再次进入更新循环。
        done_in += max_in-1;
        // 内部已经处理完整块，计算下一块 IV 时必须计入暂扣的字节。
        offset += max_in;
        // 对外只报告已经写入输出窗口的密文字节数。
        done_out += max_out;
    }
    // 当前位于块首且输入输出都能容纳整块，可绕过临时缓冲区。
    else if (!(offset%block_size))
    {
        // Full block - simplest case
        // 直接从调用者的明文缓冲区加密到发送位置。
        encrypt_block(in, out);
        // 载荷还需 GCM 时，在刚写好的 XTS 密文上原地追加传输加密。
        if (cl->proto_csum_status == MSGR_CSUM_GCM)
            copy_or_gcm(cl, out, out, block_size);
        // 整块直出没有滞留数据，外层输入、内部位置和输出同步推进。
        done_in += block_size;
        offset += block_size;
        done_out += block_size;
    }
    // 前一片段已留下部分明文，本次输入足以补齐且输出能容纳整块。
    else
    {
        // Accumulate input and encrypt directly to <output>
        // 块内偏移非零时，先前收集的明文必须仍在临时块中。
        assert(tmp);
        // 只消费补齐当前块所需的字节，保留后续块的输入。
        max_in = block_size - offset%block_size;
        // 把本次明文接到上次暂存的前缀之后。
        memcpy(tmp + offset%block_size, in, max_in);
        // 从拼齐的临时块直接加密到发送缓冲区，省去一次密文复制。
        encrypt_block(tmp, out);
        // 仅当载荷协商为 GCM 时，才继续加密刚生成的 XTS 密文。
        if (cl->proto_csum_status == MSGR_CSUM_GCM)
            // 在输出位置原地完成整块传输加密，续接当前消息的 GCM 状态。
            copy_or_gcm(cl, out, out, block_size);
        // 前缀已在之前的调用中记账，本次只报告新补入的明文字节。
        done_in += max_in;
        // 内部偏移推进到下一块起点，供下一次计算块位置。
        offset += max_in;
        // 虽然本次只补入部分明文，实际交付的是一个完整密文块。
        done_out += block_size;
    }
}

// 为只持有加密器前置声明的断连清理和消息器析构路径提供销毁入口。
void destroy_aes_xts_encrypt(op_aes_xts_encrypt_t *encrypt_ctx)
{
    // 调用加密器析构函数，释放其自有的密码上下文和临时块。
    delete encrypt_ctx;
}

// 创建可跨读请求复用的解密器，先准备算法所需的后端状态。
op_aes_xts_decrypt_t::op_aes_xts_decrypt_t()
{
#ifndef WITH_ISAL_CRYPTO
    // OpenSSL 后端需要独立的 EVP 上下文保存当前 XTS 解密参数。
    if (!(ctx = EVP_CIPHER_CTX_new()))
    {
        ERR_print_errors_fp(stderr);
        // 无法分配解密上下文时终止进程，避免继续构造不可用的对象。
        abort();
    }
    // 请求关闭填充，使解密后的块长度与输入长度一致。
    EVP_CIPHER_CTX_set_padding(ctx, 0);
    // 先选定 AES-256-XTS，具体密钥由读请求及其块来源决定。
    if (EVP_DecryptInit_ex(ctx, EVP_aes_256_xts(), NULL, NULL, NULL) != 1)
    {
        ERR_print_errors_fp(stderr);
        // 解密算法初始化失败时终止进程，不能将密文直接当作读取结果。
        abort();
    }
#endif
}

// 销毁读侧分块解密器，并释放长期保留的临时空间。
op_aes_xts_decrypt_t::~op_aes_xts_decrypt_t()
{
    // 仍有解密结果等待交付时不能销毁对象，否则会丢失明文尾部。
    assert(!decrypted);
#ifndef WITH_ISAL_CRYPTO
    // 释放由该解密器持有的 OpenSSL 上下文。
    EVP_CIPHER_CTX_free(ctx);
#endif
    // 只有发生过分片拼接或中间结果暂存时才需要释放临时块。
    if (tmp)
        free(tmp);
}

// 为一笔读回复绑定来源密钥链和块位置，重新开始统计输入输出进度。
void op_aes_xts_decrypt_t::start(osd_client_t *cl, uint8_t **key_chain, size_t chain_size, void *key_indexes, uint64_t start_offset, size_t block_size)
{
    // 复用解密器前要求上一笔操作的暂存明文已经排空。
    assert(!decrypted);
    // 借用本次接收连接，后续从中取得载荷模式和传输解密状态。
    this->cl = cl;
    // 记录请求在镜像中的起始字节偏移，逐块还原写入时使用的位置。
    this->start_offset = start_offset;
    // 借用操作提供的密钥数组，后续按块来源选择其中一项。
    this->key_chain = key_chain;
    // 保存链中可选来源的数量，供下标解析和越界检查使用。
    this->chain_size = chain_size;
    // 保存回复位图内的来源下标表指针，单项链可以不提供此表。
    this->key_indexes = key_indexes;
    // 按协议规定的链长计算每个来源下标占用的字节数。
    this->key_index_bytes = osd_op_rw_t::chain_info_bytes(chain_size);
    // 多项链必须提供逐块来源信息，否则无法确定当前块应使用哪把密钥。
    assert(chain_size <= 1 || key_indexes != NULL);
    // 以本次操作的位图粒度划分 XTS 数据块。
    this->block_size = block_size;
    // 从请求内第零个字节开始，首块对应来源表的第一项。
    this->offset = 0;
    // 清除上一次输出停留的位置，新请求尚未交付任何暂存明文。
    this->tmp_pos = 0;
    // 重新绑定时检查旧临时块容量是否适合本次读取粒度。
    if (tmp && tmp_size != block_size)
    {
        // 释放尺寸不匹配的缓冲区，后续需要拼块时再按新尺寸分配。
        free(tmp);
        // 清除失效地址，避免下一次更新继续使用已释放的空间。
        tmp = NULL;
        // 旧缓冲区已不存在，将记录的可用容量同步清零。
        tmp_size = 0;
    }
#ifndef WITH_ISAL_CRYPTO
    // 单项链且密钥非空时提前装入 EVP，多项链留到逐块选定来源后再装入。
    if (chain_size == 1 && key_chain[0] && EVP_DecryptInit_ex(ctx, NULL, NULL, key_chain[0], NULL) != 1)
    {
        ERR_print_errors_fp(stderr);
        // 固定密钥装载失败时终止进程，避免沿用旧请求的解密参数。
        abort();
    }
#endif
}

// 根据当前块在回复中的序号选择来源密钥，恢复一个完整数据块。
void op_aes_xts_decrypt_t::decrypt_block(uint8_t *in, uint8_t *out)
{
    // 先将密钥置空，随后由来源链决定该块是否需要 XTS 解密。
    uint8_t *key = NULL;
    // 多个来源可能采用不同密钥，必须查阅 OSD 返回的逐块下标。
    if (chain_size > 1)
    {
        // 用请求内字节偏移除以块大小得到表项序号，按协议宽度读取下标。
        uint32_t key_index = key_index_bytes == 1
            // 链长不超过 256 且存在多个来源时，每块用一个字节标识来源。
            ? ((uint8_t*)key_indexes)[offset/block_size]
            // 一个字节无法表示全部来源时，继续区分两字节和四字节下标。
            : (key_index_bytes == 2
                // 链长不超过 65536 时，按两字节表项读取当前块的来源。
                ? ((uint16_t*)key_indexes)[offset/block_size]
                // 更长的链使用四字节下标，其他宽度不属于协议约定。
                : (key_index_bytes == 4
                    // 按四字节表项取出大规模来源链中的索引。
                    ? ((uint32_t*)key_indexes)[offset/block_size]
                    // 无法识别下标宽度时给出最大无符号值，交给后续范围断言检查。
                    : UINT32_MAX));
        // 使用回复提供的下标访问密钥数组前，要求它落在本次链长以内。
        assert(key_index < chain_size);
        // 取出实际提供当前块数据的来源所对应的密钥。
        key = key_chain[key_index];
    }
    // 只有一个来源时无需逐块解析位图中的链信息。
    else
    {
        // 直接采用首项，允许该项为空以表示无需解密的来源。
        key = key_chain[0];
    }
    // 所选来源没有配置 XTS 密钥，当前块内容可以原样交付。
    if (!key)
    {
        // 输入输出共用同一地址时数据已经就位，无需再次复制。
        if (in != out)
            // 地址不同时复制整块，保持输出长度与加密来源的处理方式一致。
            memcpy(out, in, block_size);
        // 跳过后续 IV 设置和密码变换，保留该来源的原始内容。
        return;
    }
    // 先将 16 字节 IV 清零，使偏移字段之外的部分与写入端一致。
    uint8_t iv[16] = { 0 };
    // 将请求内偏移向下对齐到块首，再加上请求起点还原该块的字节位置。
    *((uint64_t*)iv) = start_offset + offset - offset%block_size;
#ifdef WITH_ISAL_CRYPTO
    // 按 ISA-L 接口顺序传入 64 字节密钥的后半段和前半段，解密完整数据块。
    int r = isal_aes_xts_dec_256(key+32, key, iv, block_size, in, out);
    // 此处的断言仅接受成功码或两半密钥相同的返回码。
    assert(r == 0 || r == ISAL_CRYPTO_ERR_XTS_SAME_KEYS);
#else
    // 单项链沿用预装密钥，多项链换入当前来源密钥，两者都更新块 IV。
    if (EVP_DecryptInit_ex(ctx, NULL, NULL, chain_size == 1 ? NULL : key, iv) != 1)
    {
        ERR_print_errors_fp(stderr);
        // 无法设置当前块的解密参数时终止进程，避免使用上一块的状态。
        abort();
    }
    // 记录 EVP 实际生成的明文字节数，便于核对整块输出。
    int actual_out = 0;
    // 把完整的 XTS 数据单元一次交给 OpenSSL 解密。
    if (EVP_DecryptUpdate(ctx, out, &actual_out, in, block_size) != 1)
    {
        ERR_print_errors_fp(stderr);
        // 解密调用失败时终止进程，不能把不完整的结果交给读取方。
        abort();
    }
    // 外层按整块推进明文位置，要求本次已输出全部块内容。
    assert(actual_out == block_size);
#endif
}

// 对当前消息的 n 字节载荷执行传输层解密，完整标签由接收器在消息末尾验证。
static inline void gcm_dec(osd_client_t *cl, uint8_t *out, uint8_t *in, size_t n)
{
#ifdef WITH_ISAL_CRYPTO
    // 使用对端方向的预计算密钥和当前接收上下文续接 GCM 解密。
    int r = isal_aes_gcm_dec_256_update(&cl->peer_key_isal, cl->dec_ctx, out, in, n);
    // ISA-L 分段更新必须成功后才能继续处理这一段数据。
    assert(!r);
#else
    // 保存 OpenSSL 实际写出的字节数，检查分段变换是否保持等长。
    int actual_out;
    // 沿用当前消息的接收上下文，将输入片段还原为传输加密前的数据。
    if (EVP_DecryptUpdate(cl->dec_ctx, out, &actual_out, in, n) != 1)
    {
        fprintf(stderr, "DecryptUpdate error: ");
        ERR_print_errors_fp(stderr);
        // GCM 更新调用失败时直接终止进程，此处没有分段重试路径。
        abort();
    }
    // 后续 XTS 处理按原输入长度取数，因此要求本次完整输出 n 字节。
    assert(actual_out == n);
#endif
}

// out may be NULL, in this case all input is still decrypted to calculate checksums,
// but part of it is skipped and not copied to out
// 按可用输入和输出空间推进一次解密，分别累计密文消费量与明文推进量。
void op_aes_xts_decrypt_t::update(uint8_t *in, size_t max_in, uint8_t *out, size_t max_out, size_t & done_in, size_t & done_out)
{
    // Fucking AES-XTS implementations (all of them) don't have streaming support,
    // crafting IV to resume decryption is slow, so we have to accumulate a full block
    // and decrypt it at once :-(
    // And then we have to support consuming it in parts because clients sometimes need
    // fragmented output.
    // 上次已经解开整块时，优先交付剩余明文，不再重复读取密文。
    if (decrypted)
    {
        // Copy accumulated and decrypted output
        // 待输出状态要求临时块中仍保存完整的解密结果。
        assert(tmp);
        // 输出窗口超过当前块余量时，将本次推进长度限制在块尾。
        if (max_out > block_size - tmp_pos)
            // 只交付尚未处理的明文字节，下一块留给新的更新调用。
            max_out = block_size - tmp_pos;
        // 调用者提供输出地址时才实际写入，空地址表示跳过这段结果。
        if (out)
            // 从此前已经交付的位置继续复制，避免重复覆盖前一片段。
            memcpy(out, tmp + tmp_pos, max_out);
        // 无论复制还是跳过，都向外层报告相同的逻辑明文长度。
        done_out += max_out;
        // 记录临时块内新的输出位置，下一次从该字节继续。
        tmp_pos += max_out;
        // 只有这一块的明文全部交付或跳过，才能结束暂存输出阶段。
        if (tmp_pos >= block_size)
        {
            // 解除待输出状态，允许下一轮用临时空间收集新的密文。
            decrypted = false;
            // 补记首次分段输出时保留的一个输入字节，让外层结束当前输入段。
            done_in += 1;
        }
    }
    // 现有密文不足以补齐当前块时，只收集输入并等待后续片段。
    else if (max_in < block_size - offset%block_size)
    {
        // Just accumulate input
        // 第一次遇到跨接收缓冲区的数据块时才需要分配拼接空间。
        if (!tmp)
        {
            // 申请一整个 XTS 块，以便后续片段按块内偏移继续填充。
            tmp = (uint8_t*)malloc_or_die(block_size);
            // 记录临时空间的字节容量，供对象复用时判断是否需要更换。
            tmp_size = block_size;
        }
        // 将本次全部密文接到先前暂存的部分之后，暂不进行解密。
        memcpy(tmp + offset%block_size, in, max_in);
        // 输入已经复制到自有空间，外层可以消费这一段接收缓冲区。
        done_in += max_in;
        // 内部偏移同步前进，以便下次找到正确的块内拼接位置。
        offset += max_in;
    }
    // 输出不足一块或调用者要求跳过写回时，先在临时块中完成解密。
    else if (max_out < block_size || !out)
    {
        // Accumulate and decrypt input in <tmp>, then copy part of it to <out>
        // 即使密文连续，也需要临时空间保留未交付的明文或承接跳过的结果。
        if (!tmp)
        {
            // 准备能够原地完成两层解密的整块缓冲区。
            tmp = (uint8_t*)malloc_or_die(block_size);
            // 登记新分配的容量，后续同尺寸请求可以复用这块空间。
            tmp_size = block_size;
        }
        // 只取补齐当前数据块所需的输入字节，保留后面的密文。
        max_in = block_size - offset%block_size;
        // 将缺少的密文尾部填入临时块，凑齐本次变换的数据单元。
        memcpy(tmp + offset%block_size, in, max_in);
        // 载荷协商为 GCM 时，必须先解除传输层加密才能解释存储块内容。
        if (cl->proto_csum_status == MSGR_CSUM_GCM)
            // 在临时块中原地解开传输层，保留结果供来源密钥选择和 XTS 解密使用。
            gcm_dec(cl, tmp, tmp, block_size);
        // 依据当前块来源原地解密，即使调用者跳过写回也会执行这一步。
        decrypt_block(tmp, tmp);
        // 将临时块标记为已解密，后续更新从中继续推进输出。
        decrypted = true;
        // 只有存在实际目标地址时才复制当前输出片段。
        if (out)
            // 先交付当前输出窗口指定的明文前缀。
            memcpy(out, tmp, max_out);
        // 以本次输出长度记录块内进度，空输出路径同样直接使用该长度。
        tmp_pos = max_out;
        // 暂扣最后一个输入字节，使外层仍可进入下一轮排空暂存明文。
        done_in += max_in-1;
        // 内部已经解开整块，计算下一块来源和 IV 时须计入全部新输入。
        offset += max_in;
        // 向调用者报告本次写回或跳过的逻辑明文字节数。
        done_out += max_out;
    }
    // 请求内偏移位于块首且两侧空间充足，可以直接处理一个连续完整块。
    else if (!(offset%block_size))
    {
        // Full block - simplest case
        // 启用载荷 GCM 时，先把传输解密结果放入中间缓冲区。
        if (cl->proto_csum_status == MSGR_CSUM_GCM)
        {
            // 首次需要传输层中间结果时才为当前解密器申请临时块。
            if (!tmp)
            {
                // 分配一个完整块，避免在解除传输加密时覆盖输入缓冲区。
                tmp = (uint8_t*)malloc_or_die(block_size);
                // 保存中间缓冲区容量，便于下一笔请求复用或更换。
                tmp_size = block_size;
            }
            // 将线上密文解到临时块，得到可按来源进一步处理的数据。
            gcm_dec(cl, tmp, in, block_size);
            // 有明文接收地址时才将中间结果交给 XTS 解密器。
            if (out)
                // 选取当前来源的密钥，直接将块内容恢复到调用者的输出地址。
                decrypt_block(tmp, out);
        }
        // 载荷未采用 GCM 时，无需经过传输解密的中间缓冲区。
        else
            // 直接从输入块恢复明文，所选来源没有密钥时原样交付。
            decrypt_block(in, out);
        // 当前更新完整消费一个连续密文块，无需保留输入字节。
        done_in += block_size;
        // 内部偏移移至下一块，后续查表和 IV 计算使用新的块序号。
        offset += block_size;
        // 输出窗口已接收完整数据块，按块大小增加明文进度。
        done_out += block_size;
    }
    // 先前已经收集部分密文，本次可以补齐并把整块明文直接交给输出方。
    else
    {
        // Accumulate input and decrypt directly to <output>
        // 当前位于块中间，先前收到的密文前缀必须仍在临时块中。
        assert(tmp);
        // 确定当前块距离填满还缺多少字节，避免提前消费下一块。
        max_in = block_size - offset%block_size;
        // 把新收到的尾部接到已有密文前缀之后。
        memcpy(tmp + offset%block_size, in, max_in);
        // 该路径直接交付整块结果，要求调用者提供有效的输出地址。
        assert(out);
        // 只有协商了载荷 GCM 时才对拼齐的块先做传输解密。
        if (cl->proto_csum_status == MSGR_CSUM_GCM)
            // 在临时块中去除传输层加密，继续沿用本条消息的 GCM 状态。
            gcm_dec(cl, tmp, tmp, block_size);
        // 将拼齐的块按来源密钥解密到最终输出位置。
        decrypt_block(tmp, out);
        // 本次只消费补入的尾部，已暂存的前缀不重复计入。
        done_in += max_in;
        // 内部位置越过补齐的部分，下一轮从新的块首开始。
        offset += max_in;
        // 本次交付包含先前暂存前缀在内的整块明文。
        done_out += block_size;
    }
}

// 为断连清理和消息器析构提供释放读侧解密器的统一入口。
void destroy_aes_xts_decrypt(op_aes_xts_decrypt_t *decrypt_ctx)
{
    // 通过析构函数回收解密器自有资源，操作提供的密钥链仍归原持有者。
    delete decrypt_ctx;
}

// 将当前写操作的一段明文分块加密到发送缓冲区，并分别维护两侧进度。
void osd_messenger_t::op_encrypted_copy_buf(osd_client_t *cl, uint8_t *enc_buf, size_t enc_len, uint8_t *plain, size_t plain_len, size_t & done_plain, size_t & done_enc)
{
    // 每笔写操作首次处理 XTS 载荷时才取得上下文，后续片段沿用原有进度。
    if (!cl->xts_enc_ctx)
    {
        // 优先使用池中的空闲加密器，减少重复创建密码上下文的开销。
        if (encrypt_xts_pool.size())
        {
            // 把池尾对象交给当前连接，供这笔写操作跨片段使用。
            cl->xts_enc_ctx = encrypt_xts_pool.back();
            // 从空闲池移除已借出的对象，避免另一笔操作同时取得它。
            encrypt_xts_pool.pop_back();
        }
        // 没有空闲加密器时为本次写操作创建新实例。
        else
            // 新建对象先准备后端算法，随后再绑定本次写请求的参数。
            cl->xts_enc_ctx = new op_aes_xts_encrypt_t();
        // 写入统一使用密钥链首项，进入 XTS 路径要求该密钥存在。
        assert(cl->write_op->enc->key_chain[0]);
        // 以首项密钥、请求起始字节偏移和位图粒度初始化本次分块加密。
        cl->xts_enc_ctx->start(cl, cl->write_op->enc->key_chain[0], cl->write_op->req.rw.offset, cl->write_op->enc->bitmap_granularity);
    }
    // 保存本次调用前的密文位置，稍后只对新增输出计算校验值。
    size_t old_out = done_enc;
    // 当前明文段仍有待消费字节且发送缓冲区还有空间时，逐轮推进分块变换。
    while (done_plain < plain_len && done_enc < enc_len)
    {
        // 每轮从零累计新消费的明文字节，排空暂存密文时该值可能为零。
        size_t done_in = 0;
        // 单独记录本轮产生的密文字节，收集不足一块的输入时可能没有输出。
        size_t done_out = 0;
        // 传入两侧尚未处理的地址及剩余字节数，让加密器决定拼块还是排空输出。
        cl->xts_enc_ctx->update(plain+done_plain, plain_len-done_plain, enc_buf+done_enc, enc_len-done_enc, done_in, done_out);
        // 按实际交付的密文长度推进发送缓冲区游标。
        done_enc += done_out;
        // 整笔写操作的恢复位置按已确认消费的明文计算，保留短输出时暂扣的字节。
        cl->write_op_pos += done_in;
        // 同步推进当前明文段的局部游标，供发送器判断该段是否已经写完。
        done_plain += done_in;
    }
    // 只有启用了写侧校验且本次确实产生新密文时才追加摘要。
    if (cl->write_csum_state && done_enc > old_out)
        // 校验本次新增的发送字节，避免把此前生成的缓冲区前缀重复计入。
        XXH3_64bits_update(cl->write_csum_state, enc_buf+old_out, done_enc-old_out);
}

// 从接收缓冲区解开读回复载荷，分别追踪线上密文和目标明文的位置。
void osd_messenger_t::op_decrypted_copy_buf(osd_client_t *cl, uint8_t *enc_buf, size_t enc_len, uint8_t *plain, size_t plain_len, size_t & done_plain, size_t & done_enc)
{
    // 首次处理载荷时绑定读操作的密钥链，后续片段保留已收集的块内容。
    op_decrypt_start(cl);
    // 记住调用前的接收游标，以便只校验本次新消费的输入。
    size_t old_in = done_enc;
    // 目标明文段尚未完成且接收缓冲区仍有输入时，继续逐块或分片解密。
    while (done_plain < plain_len && done_enc < enc_len)
    {
        // 本轮密文消费量独立记账，可能只收集输入而尚未输出明文。
        size_t done_in = 0;
        // 本轮明文推进量包含实际复制的字节和调用者要求跳过的字节。
        size_t done_out = 0;
        // plain == NULL means skip output
        // 将两侧剩余范围交给解密器，跳过输出时保留空指针并传入逻辑长度。
        cl->xts_dec_ctx->update(enc_buf+done_enc, enc_len-done_enc, plain ? plain+done_plain : NULL, plain_len-done_plain, done_in, done_out);
        // 按解密器确认消费的密文字节推进当前接收缓冲区。
        done_enc += done_in;
        // 整条回复的读取位置按已经交付或跳过的明文字节推进。
        cl->read_op_pos += done_out;
        // 另记载荷已消费的密文长度，切换到直接接收时据此定位输入起点。
        cl->read_op_inline_decrypt_in += done_in;
        // 更新当前明文段的局部进度，供读取器判断该段是否已经完成。
        done_plain += done_out;
    }
    // 只有接收端存在校验状态且本次消耗了新密文时才更新摘要。
    if (cl->read_csum_state && done_enc > old_in)
        // 将刚消费的原始接收字节纳入校验，避免重复计算已经处理的前缀。
        XXH3_64bits_update(cl->read_csum_state, enc_buf+old_in, done_enc-old_in);
}

// 为当前读回复按需取得解密器，并绑定请求参数与回复中的来源信息。
void osd_messenger_t::op_decrypt_start(osd_client_t* cl)
{
    // 同一笔读跨多个缓冲区时保留已有上下文，避免丢失半块输入或待交付明文。
    if (!cl->xts_dec_ctx)
    {
        // 存在空闲解密器时，优先复用对象及其保留的临时空间。
        if (decrypt_xts_pool.size())
        {
            // 将池尾解密器交给当前连接的读操作。
            cl->xts_dec_ctx = decrypt_xts_pool.back();
            // 从空闲池删除已借出的指针，使该对象只服务当前操作。
            decrypt_xts_pool.pop_back();
        }
        // 池为空时需要新建一个独立的分块解密器。
        else
            // 构造解密器所需的后端状态，随后再装入本次读取参数。
            cl->xts_dec_ctx = new op_aes_xts_decrypt_t();
        // 借用当前操作保存的加密描述，取得密钥链和位图布局。
        auto & enc = cl->read_op->enc;
        // 这条按来源解密的路径只接受普通读请求对应的回复。
        assert(cl->read_op->req.hdr.opcode == OSD_OP_READ);
        // 绑定密钥链及其项数，按读请求的起始偏移和位图粒度划分数据块。
        cl->xts_dec_ctx->start(cl, enc->key_chain, enc->chain_size,
            // 仅在请求要求返回来源链时，以位图首地址加字节偏移定位下标表。
            (cl->read_op->req.rw.flags & OSD_OP_RETURN_CHAIN) ? (uint8_t*)cl->read_op->bitmap + enc->read_chain_bitmap_pos : 0,
            // 使用原读请求的镜像字节偏移和每块字节数，复原写入时的块位置。
            cl->read_op->req.rw.offset, enc->bitmap_granularity);
    }
}

// 直接接收到操作向量中的密文收齐后，从此前保存的输入输出位置继续原地解密。
void osd_messenger_t::op_decrypt_inline(osd_client_t* cl)
{
    // 复用缓冲接收阶段留下的解密进度，若此前没有处理载荷则在此初始化。
    op_decrypt_start(cl);
    // 取得当前读操作，它的同一组向量同时承载接收密文和最终明文。
    osd_op_t *op = cl->read_op;
    // 从已经消费的载荷密文字节数开始定位，跳过此前交给解密器的输入。
    size_t from_in = cl->read_op_inline_decrypt_in;
    // 输入向量下标从首段开始，随后按累计密文进度寻找起点。
    int i = 0;
    // 逐段扣除已完全消费的输入长度，恰好落在段尾时转到下一段。
    while (i < op->iov.count && from_in >= op->iov.buf[i].iov_len)
    {
        // 将累计密文偏移换算为越过当前段后的剩余偏移。
        from_in -= op->iov.buf[i].iov_len;
        // 继续检查下一段，直到找到尚未处理的密文字节。
        i++;
    }
    // 从保存的消息位置扣除固定包头和回复位图，得到载荷内的明文输出偏移。
    size_t from_out = cl->read_op_inline_decrypt_pos - OSD_PACKET_SIZE - op->reply.rw.bitmap_len;
    // 输出向量单独定位，因为拼块和分段交付可能使明文进度落后于密文进度。
    int j = 0;
    // 跳过已经完整交付的输出段，定位第一处尚待填充的明文位置。
    while (j < op->iov.count && from_out >= op->iov.buf[j].iov_len)
    {
        // 扣除当前输出段的长度，把剩余偏移传给下一段。
        from_out -= op->iov.buf[j].iov_len;
        // 向后查找仍有可写空间的输出向量。
        j++;
    }
    // 只要输入和输出都还有向量，就以各自当前段的剩余范围继续解密。
    while (i < op->iov.count && j < op->iov.count)
    {
        // 从输入段的局部偏移取得尚未消费的密文地址。
        uint8_t *in = (uint8_t*)op->iov.buf[i].iov_base + from_in;
        // 本轮最多读取当前输入段剩余的字节，跨段部分交由解密器暂存。
        size_t in_len = op->iov.buf[i].iov_len - from_in;
        // 按独立的输出游标定位下一处明文写入地址。
        uint8_t *out = (uint8_t*)op->iov.buf[j].iov_base + from_out;
        // 限制本轮写入长度，避免一次解密结果越过当前输出段。
        size_t out_len = op->iov.buf[j].iov_len - from_out;
        // 重新统计本轮确认消费的输入长度，供输入游标独立推进。
        size_t done_in = 0;
        // 重新统计本轮实际交付的明文长度，供输出游标独立推进。
        size_t done_out = 0;
        // 让分块解密器在两个向量窗口之间拼接输入或排空结果。
        cl->xts_dec_ctx->update(in, in_len, out, out_len, done_in, done_out);
        // 当前输入段已经耗尽时，切换到下一段读取剩余密文。
        if (done_in >= in_len)
        {
            // 越过已消费的输入向量。
            i++;
            // 新输入段从首字节开始，不沿用上一段的局部偏移。
            from_in = 0;
        }
        // 输入段还有剩余时保留当前向量，下一次从未消费的位置继续。
        else
            // 只按实际消费量推进输入位置，不能用明文输出量代替。
            from_in += done_in;
        // 当前输出段已经填满时，后续明文需要写入下一段。
        if (done_out >= out_len)
        {
            // 切换到下一条尚未填充的输出向量。
            j++;
            // 清零局部输出偏移，使下一段从首字节接收结果。
            from_out = 0;
        }
        // 输出段尚未填满时，继续在本段接收后续解密结果。
        else
            // 按本次交付的明文字节推进写入位置，允许它与输入位置不同步。
            from_out += done_out;
    }
    // 循环结束时要求全部输出向量已经填完，防止输入先耗尽而留下未解密结果。
    assert(j >= op->iov.count);
}

// 读回复处理完毕后释放连接占用的 XTS 解密器，供其他请求复用。
void osd_messenger_t::op_decrypt_free(osd_client_t* cl)
{
    // 未经过 XTS 解密的操作没有借出对象，可以直接结束回收。
    if (cl->xts_dec_ctx)
    {
        // 只有池中现有对象数已经严格超过阈值时才销毁本次归还的实例。
        if (decrypt_xts_pool.size() > max_cipher_pool_size)
            // 直接释放多余的解密器及其保留的临时块。
            delete cl->xts_dec_ctx;
        // 池中数量等于阈值时仍会接收本次归还的对象。
        else
            // 把解密器放回空闲池，下一笔读通过重新绑定参数复用它。
            decrypt_xts_pool.push_back(cl->xts_dec_ctx);
        // 连接不再持有该解密器，下一笔读需要重新取得上下文。
        cl->xts_dec_ctx = NULL;
    }
}

// 发送器完成消息编码后归还写侧 XTS 上下文，此时尚不能据此判断对端已应答。
void osd_messenger_t::op_encrypt_free(osd_client_t* cl)
{
    // 只有本次发送实际使用了 XTS 加密器才需要回收。
    if (cl->xts_enc_ctx)
    {
        // 按归还前的空闲对象数量判断，严格超过阈值才销毁当前加密器。
        if (encrypt_xts_pool.size() > max_cipher_pool_size)
            // 释放超出保留需求的实例，同时回收其临时密文空间。
            delete cl->xts_enc_ctx;
        // 尚未超过阈值时保留对象，包括池中数量恰好等于阈值的情况。
        else
            // 将完成当前请求的加密器放回池中，等待下一笔写操作重新绑定。
            encrypt_xts_pool.push_back(cl->xts_enc_ctx);
        // 清除连接上的借用指针，防止下一笔操作跳过初始化。
        cl->xts_enc_ctx = NULL;
    }
}

// 首次握手后派生双向传输材料，后续允许发送端和接收端分别请求轮换。
bool osd_messenger_t::derive_aes_keys(osd_client_t *cl, bool update_my, bool update_peer)
{
    // 连接尚未缓存共享秘密时，才需要从当前握手对象提取结果。
    if (!cl->hs_result.shared_secret.size())
    {
        // 将握手结果保存在连接上，供握手对象释放后的密钥轮换继续使用。
        cl->hs_result = cl->hs->get_result();
        // 上层注册了握手通知时，在首次取得结果后交给它检查连接信息。
        if (handshake_hook)
        {
            // 此时握手结果已经可见，两个方向的传输密钥尚待下面的派生步骤完成。
            handshake_hook(cl);
        }
    }
    // 先复制两个方向原有的完整材料，避免调整或写入新缓冲区时破坏本轮派生所需的盐。
    std::vector<uint8_t> old_my = cl->my_key, old_peer = cl->peer_key;
    // Both keys include AES key and iv + xxhash3 secret
    // 每个方向预留 32 字节 AES 密钥、12 字节 IV 和协议约定长度的 XXH3 秘密。
    const auto len = AES_256_GCM_KEY_SIZE + AES_256_GCM_IV_SIZE + XXH_SECRET_DEFAULT_SIZE;
    // 为本端发送方向准备固定长度的派生结果缓冲区。
    cl->my_key.resize(len);
    // 为对端发送方向准备同样长度的材料，供本端接收时使用。
    cl->peer_key.resize(len);
    // 累计两次派生的成功状态，前一次失败时后续调用会被短路。
    bool ok = true;
    // 明确请求更新发送密钥或此前尚无发送材料时，才派生本端方向。
    if (update_my || !old_my.size())
    {
        // 以握手共享秘密为输入派生发送材料，失败状态会保留到函数返回。
        ok = ok && hs_ctx->derive_kdf(cl->hs_result.shared_secret.data(), cl->hs_result.shared_secret.size(),
            // 首次派生使用空盐，轮换时使用上一轮完整的本端材料作为盐。
            old_my.size() ? old_my.data() : NULL, old_my.size(),
            // 入站连接以服务器身份发送，主动连接以客户端身份发送，标签必须与对端接收方向一致。
            cl->is_incoming ? "server key" : "client key", cl->my_key.data(), len);
#ifdef WITH_ISAL_CRYPTO
        // 仅在发送材料派生成功后才更新 ISA-L 使用的预计算结果。
        if (ok)
            // 将新发送密钥展开到连接的发送侧状态，供后续消息初始化 GCM。
            isal_aes_gcm_pre_256(cl->my_key.data(), &cl->my_key_isal);
#endif
        // 进入发送方向更新分支就重置消息计数，即使派生失败也不会恢复旧计数。
        cl->my_iv_ctr = 0;
    }
    // 明确请求更新接收密钥或此前尚无对端材料时，才进入接收方向派生。
    if (update_peer || !old_peer.size())
    {
        // 发送方向此前失败时跳过这次派生，否则使用同一握手共享秘密生成接收材料。
        ok = ok && hs_ctx->derive_kdf(cl->hs_result.shared_secret.data(), cl->hs_result.shared_secret.size(),
            // 接收方向独立使用旧对端材料作为轮换盐，首次派生时盐为空。
            old_peer.size() ? old_peer.data() : NULL, old_peer.size(),
            // 主动连接接收服务器发送的消息，入站连接接收客户端发送的消息，因此使用相反的角色标签。
            !cl->is_incoming ? "server key" : "client key", cl->peer_key.data(), len);
#ifdef WITH_ISAL_CRYPTO
        // 只有累计派生结果成功时才为接收方向准备 ISA-L 密钥状态。
        if (ok)
            // 展开新对端密钥，供接收器初始化后续消息的 GCM 上下文。
            isal_aes_gcm_pre_256(cl->peer_key.data(), &cl->peer_key_isal);
#endif
        // 重置接收方向消息计数，此赋值也会在派生失败或被短路时执行。
        cl->peer_iv_ctr = 0;
    }
    // 将派生结果交给调用者，初次失败由接收路径断连，轮换路径则断言成功。
    return ok;
}

// 在消息器初始化阶段检查传输加密配置，并为各连接准备共享握手上下文。
void osd_messenger_t::init_tls()
{
    // 任一证书、私钥或信任链配置非空就检查整套参数，全部为空时跳过初始化。
    if (!client_cert.empty() || !client_key.empty() || !osd_ca.empty() || !client_ca.empty() || !admin_ca.empty())
    {
        // 各角色都需要本端证书、私钥和 OSD 信任链，OSD 还必须配置客户端信任链。
        if (client_cert.empty() || client_key.empty() || osd_ca.empty() || osd_num && client_ca.empty())
        {
            // 按本端是否具有 OSD 编号区分缺失配置时需要报告的参数集合。
            if (osd_num)
                // OSD 配置不完整时通过致命错误入口报告无效参数及所需的四项配置。
                fatal_error(EINVAL, "Vitastor transport encryption requires osd_cert, osd_pkey, osd_ca, client_ca options for OSDs");
            // 普通客户端无需额外配置客户端信任链，按客户端要求报告缺失项。
            else
                // 将证书、私钥或 OSD 信任链不完整的错误交给上层钩子或默认退出路径。
                fatal_error(EINVAL, "Vitastor transport encryption requires cert, pkey and osd_ca options");
        }
        // 必需参数齐备后才能进入共享握手环境的初始化阶段。
        else
        {
#ifndef __MOCK__
            // 先标记消息器启用 GCM，握手上下文初始化失败时会撤销此标记。
            gcm_enabled = true;
            // 创建消息器共享的握手上下文，后续每条连接从这里创建独立握手对象。
            hs_ctx = msgr_handshake_ctx_i::create_ctx();
            // 装入本端身份材料和各类信任链，检查底层握手环境是否初始化成功。
            if (!hs_ctx->init(client_cert, client_key, osd_ca, client_ca, admin_ca))
            {
                // 初始化失败时关闭消息器的 GCM 标记，避免后续连接使用未就绪的环境。
                gcm_enabled = false;
                // 携带握手上下文给出的具体错误报告配置失败，由致命错误入口决定后续处置。
                fatal_error(EINVAL, hs_ctx->get_error());
            }
#endif
        }
    }
}

// 在 TCP 或 RDMA-CM 连接建立后启动该连接的握手，返回值只反映这里检查到的发送失败。
bool osd_messenger_t::init_tls_client(osd_client_t *cl)
{
    // 消息器未启用传输加密时，无需为这条连接分配握手状态。
    if (gcm_enabled)
    {
        // 让该连接后续收发进入握手及 GCM 路径，载荷保护模式仍需另行协商。
        cl->gcm_enabled = true;
        // 从共享上下文创建该连接专用的握手对象，保存本次交互的进度。
        cl->hs = hs_ctx->create();
        // 入站连接按服务器角色初始化，主动端准备首包，此处未检查初始化函数的布尔返回值。
        cl->hs->init(cl->is_incoming);
        // 握手对象已经产生待发送字节时才唤醒发送路径，否则等待对端输入。
        if (cl->hs->out_size())
        {
            // 按连接类型尝试发送或唤醒事件循环，无法继续发送时把失败传给建连调用者。
            if (!wakeup_send(cl))
            {
                // 通知建连路径停止当前后续步骤，由相应入口处理连接失败。
                return false;
            }
        }
    }
    // 未启用加密、暂时无数据可发或发送唤醒成功都会返回真，握手可能仍在进行。
    return true;
}

// 消息器析构时清理两个方向的空闲 GCM 上下文以及共享握手环境。
void osd_messenger_t::destroy_tls()
{
#ifdef WITH_ISAL_CRYPTO
    // 逐个取出发送池中由 ISA-L 后端使用的空闲消息上下文。
    for (isal_gcm_context_data *ctx: encrypt_gcm_pool)
    {
        // 按普通内存分配方式释放该发送上下文占用的空间。
        free(ctx);
    }
    // 遍历接收池中已归还的 ISA-L 上下文，独立清理接收侧资源。
    for (isal_gcm_context_data *ctx: decrypt_gcm_pool)
    {
        // 释放当前空闲接收上下文，消息器销毁后不再复用它。
        free(ctx);
    }
#else
    // OpenSSL 后端逐个清理发送池中保留的 EVP 密码上下文。
    for (EVP_CIPHER_CTX *ctx: encrypt_gcm_pool)
    {
        // 由 OpenSSL 的释放接口一并回收发送上下文内部持有的资源。
        EVP_CIPHER_CTX_free(ctx);
    }
    // 逐个取出接收池中已结束消息验证的空闲 EVP 上下文。
    for (EVP_CIPHER_CTX *ctx: decrypt_gcm_pool)
    {
        // 通过 EVP 接口释放接收上下文及其后端状态。
        EVP_CIPHER_CTX_free(ctx);
    }
#endif
    // 只有曾经创建共享握手上下文时才需要执行最后的握手资源清理。
    if (hs_ctx)
    {
        // 销毁消息器持有的共享握手环境，结束其对证书和派生资源的持有。
        delete hs_ctx;
        // 清除已释放的共享上下文指针，避免继续引用失效对象。
        hs_ctx = NULL;
    }
}
