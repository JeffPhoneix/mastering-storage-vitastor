// Copyright (c) Vitaliy Filippov, 2026+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#include <stdint.h>

#ifdef WITH_ISAL_CRYPTO
#include <isa-l_crypto/aes_xts.h>
#endif

#include "../util/xxh_x86dispatch.h"
#include <openssl/conf.h>
#include <openssl/evp.h>
#include <openssl/err.h>

// 分块变换借用连接上的传输加密状态，连接的完整定义由消息器提供。
struct osd_client_t;

// 为一笔写请求跨多个输入片段拼出 XTS 块，再按发送缓冲区余量交付密文。
class op_aes_xts_encrypt_t
{
#ifndef WITH_ISAL_CRYPTO
    // OpenSSL 后端复用此加密上下文，每个块重新设置 IV。
    EVP_CIPHER_CTX *ctx = NULL;
#endif
    // 借用当前发送连接，按协商结果决定是否继续做 GCM 加密。
    osd_client_t *cl = NULL;
    // 请求在镜像中的起始字节偏移，用作各块 IV 的基准。
    uint64_t start_offset = 0;
    // 借用写操作密钥链首项，当前 XTS 密钥占 64 字节。
    uint8_t *key = NULL;
    // 已装入分块变换的明文字节数，暂存密文未排空时可领先外层消费计数。
    size_t offset = 0;
    // 每次 XTS 变换覆盖的字节数，取自操作的位图粒度。
    size_t block_size = 0;
    // 按需分配一块空间，先拼接明文，也可原地保存待分次输出的密文。
    uint8_t *tmp = NULL;
    // 已分配临时块的容量，复用对象时据此判断是否需要重新分配。
    size_t tmp_size = 0;
    // 暂存密文中已经交给发送缓冲区的字节数。
    size_t tmp_pos = 0;
    // 为真时先排空已加密的临时块，不能再装入下一块明文。
    bool encrypted = false;

    // 按当前块首位置一次加密整块，允许输入和输出共用临时块。
    void encrypt_block(uint8_t *in, uint8_t *out);

public:
    // 准备可跨请求复用的 XTS 加密器，密钥在 start 时绑定。
    op_aes_xts_encrypt_t();
    // 销毁前要求已交完暂存密文，并释放自有的密码上下文和临时块。
    ~op_aes_xts_encrypt_t();

    // 绑定连接、写密钥、请求起点和块大小，从请求首字节开始计数。
    void start(osd_client_t *cl, uint8_t *key, uint64_t start_offset, size_t block_size);
    // 在两侧字节上限内推进一次，分别累加已消费明文和已交付密文的长度。
    void update(uint8_t *in, size_t max_in, uint8_t *out, size_t max_out, size_t & done_in, size_t & done_out);
};

// 供断连清理和消息器析构在只持有加密器指针时销毁实例。
void destroy_aes_xts_encrypt(op_aes_xts_encrypt_t *encrypt_ctx);

// 为一笔读回复按来源选择 XTS 密钥，并把整块解密结果分发到各个输出片段。
class op_aes_xts_decrypt_t
{
#ifndef WITH_ISAL_CRYPTO
    // OpenSSL 解密上下文可复用单项链的密钥，多项链则逐块换入对应密钥。
    EVP_CIPHER_CTX *ctx = NULL;
#endif
    // 借用接收连接，必要时先用其 GCM 上下文解开传输层。
    osd_client_t *cl = NULL;
    // 读请求的起始字节偏移，必须与写入相同位置时构造 IV 的基准一致。
    uint64_t start_offset = 0;
    // 借用操作提供的来源密钥数组，某项为空表示该来源的块无需 XTS 解密。
    uint8_t **key_chain = NULL;
    // 密钥链的项数，决定是否逐块查表以及合法下标的上界。
    size_t chain_size = 0;
    // 指向回复位图中按请求内块序号排列的来源下标，单项链无需此表。
    void *key_indexes = NULL;
    // 每个链下标占用的字节数，按链长选择 0、1、2 或 4。
    int key_index_bytes = 0;
    // 已装入解密器的密文字节数，用来确定当前块序号和块内拼接位置。
    size_t offset = 0;
    // 一个来源下标对应的 XTS 块字节数，取自位图粒度。
    size_t block_size = 0;
    // 临时块既能收集分散的密文，也能保存传输层解密结果或待交付明文。
    uint8_t *tmp = NULL;
    // 临时块实际分配的字节数，供下一笔读检查能否沿用。
    size_t tmp_size = 0;
    // 已从暂存明文交付或跳过的字节数，下一次从这里继续。
    size_t tmp_pos = 0;
    // 为真表示当前临时块已经解密，下一次更新只需推进输出。
    bool decrypted = false;

    // 为当前整块选择来源密钥，解密或直接交付无需变换的数据。
    void decrypt_block(uint8_t *in, uint8_t *out);

public:
    // 创建解密器，具体读取哪条密钥链由本次操作决定。
    op_aes_xts_decrypt_t();
    // 要求暂存明文已排空，只释放解密器自有资源。
    ~op_aes_xts_decrypt_t();

    // 按读请求初始化分块位置，多项密钥链必须同时提供逐块来源下标。
    void start(osd_client_t *cl, uint8_t **key_chain, size_t chain_size, void *key_indexes, uint64_t start_offset, size_t block_size);
    // 分别累计密文消费量和明文推进量，输出指针为空时跳过实际写回。
    void update(uint8_t *in, size_t max_in, uint8_t *out, size_t max_out, size_t & done_in, size_t & done_out);
};

// 供断连清理和消息器析构释放不再入池的解密器。
void destroy_aes_xts_decrypt(op_aes_xts_decrypt_t *decrypt_ctx);
