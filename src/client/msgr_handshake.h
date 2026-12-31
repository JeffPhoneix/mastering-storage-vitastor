// Copyright (c) Vitaliy Filippov, 2026+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#pragma once

#include <stdint.h>

#include <string>
#include <vector>

#include <openssl/types.h>

#define AES_256_GCM_KEY_SIZE 32
#define AES_256_GCM_IV_SIZE 12
#define AES_256_GCM_MAX_IV_CTR ((uint64_t)1 << 32)

// TLS 1.3-like handshake

// 1. Client->server: EC public key
// 2. Server->client: EC public key, encrypted certificate and digital signature of the handshake
// 3. Client->server: encrypted certificate and digital signature of the handshake

// 将已验证的对端身份和业务密钥派生所需的共享秘密交给连接。
struct msgr_handshake_result_t
{
    // 成功取结果时增加一次证书引用，由连接析构时释放。
    X509 *peer_cert = NULL;
    // 对端证书通过 OSD CA 的签发检查后置为真。
    bool peer_is_osd = false;
    // 接入方配置管理员 CA 并确认其签发了对端证书时置为真。
    bool peer_is_admin = false;
    // 保存本连接的 ECDH 结果副本，供首次派生业务密钥和后续换钥使用。
    std::vector<uint8_t> shared_secret;
};

// 每条加密连接各持有一个握手对象，由消息器驱动收包和取走待发数据。
class msgr_handshake_i
{
public:
    // Workflow: create -> init -> handle_msg -> get_result/get_error -> destruct
    // 允许消息器通过接口指针释放连接独占的握手资源。
    virtual ~msgr_handshake_i() = default;
    // 接入方传真并等待首包，发起方传假并准备首包，初始化失败返回假。
    virtual bool init(bool server_mode) = 0;
    // 返回本批输入消耗的字节数，已缓冲的半包也计入，负值表示握手失败。
    virtual ssize_t handle(uint8_t* in_buf, size_t in_size) = 0;
    // 仅表示本端已完成身份验证和组包，调用者还要检查剩余输出。
    virtual bool done() = 0;
    // 借用待发区首地址，消费或移交前由握手对象持有。
    virtual uint8_t *get_out() = 0;
    // 返回仍需交给发送路径的握手字节数。
    virtual size_t out_size() = 0;
    // 调用者复制出 n 字节后消费对应前缀，保留尚未复制的尾部。
    virtual void eat_out(size_t n) = 0;
    // 发送队列接管整块输出后解除握手对象的所有权，此调用不释放内存。
    virtual void reset_out() = 0;
    // 完成前返回空结果，完成后每次调用都会为返回的证书增加引用。
    virtual msgr_handshake_result_t get_result() = 0;
    // 供接收路径在关闭失败连接前读取本次握手的错误原因。
    virtual std::string get_error() = 0;
};

// 同一消息器的多条连接共用本端凭据、信任库和密钥派生配置。
class msgr_handshake_ctx_i
{
public:
    // 创建尚未加载凭据的上下文，由消息器负责销毁。
    static msgr_handshake_ctx_i* create_ctx();
    // 结束加密服务时通过接口指针释放共享的 OpenSSL 资源。
    virtual ~msgr_handshake_ctx_i() = default;
    // 为一条连接创建借用当前上下文的握手对象，随后还需指定连接方向。
    virtual msgr_handshake_i* create() = 0;
    // 从 PEM 文本或路径载入本端证书、私钥和各角色 CA，失败原因由 get_error 提供。
    virtual bool init(const std::string & pem_cert, const std::string & pem_key,
        const std::string & pem_osd_ca, const std::string & pem_client_ca, const std::string & pem_admin_ca) = 0;
    // 返回共享配置加载失败的原因，供消息器报告初始化错误。
    virtual std::string get_error() = 0;
    // 按用途标签和可选盐派生 outsize 字节，各长度均以字节计，空盐传空指针和零。
    virtual bool derive_kdf(const uint8_t* insecret, size_t insecret_len,
        const uint8_t* salt, size_t salt_len, const char *label, uint8_t *outsecret, size_t outsize) = 0;
};
