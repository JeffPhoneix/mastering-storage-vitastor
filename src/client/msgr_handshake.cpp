// Copyright (c) Vitaliy Filippov, 2026+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#undef NDEBUG
#include <assert.h>
#include <stdint.h>
#include <string.h>

#include <string>
#include <vector>
#include <memory>

#include <openssl/conf.h>
#include <openssl/evp.h>
#include <openssl/obj_mac.h>
#include <openssl/ec.h>
#include <openssl/kdf.h>
#include <openssl/bio.h>
#include <openssl/pem.h>
#include <openssl/err.h>

#include "msgr_handshake.h"
#include "malloc_or_die.h"
#include "openssl_util.h"
#include "str_util.h"

#define AES_256_GCM_KEY_SIZE 32
#define AES_256_GCM_IV_SIZE 12

// TLS 1.3-like handshake

// 1. Client->server: EC public key
// 2. Server->client: EC public key, encrypted certificate and digital signature of the handshake
// 3. Client->server: encrypted certificate and digital signature of the handshake

// "vitaECDH" interleaved
#define MSGR_HS_MAGIC 0x4861447443694576l
#define MSGR_HS_MAX_LEN 131072

#define MSGR_HS_SERVER_INIT 0
#define MSGR_HS_CLIENT_INIT 1
#define MSGR_HS_SERVER_REPLY 2
#define MSGR_HS_CLIENT_REPLY 3
#define MSGR_HS_DONE 100
#define MSGR_HS_ERROR 101

// 三种握手消息共用紧凑的 16 字节头，收包方据此判定当前帧边界和阶段。
struct __attribute__((__packed__)) msgr_handshake_hdr_t
{
    // 包含头部在内的整帧字节数，接收时要求有正文且总长小于 128 KiB。
    uint32_t msg_len;
    // 固定标识用于在解释正文前识别 Vitastor 握手帧。
    uint64_t magic;
    // 标明首包、服务端回复或客户端末包，也是双方签名记录的一部分。
    uint32_t type;
};

// 集中持有消息器的长期身份和算法参数，临时密钥由各连接单独生成。
class msgr_handshake_ctx_t: public msgr_handshake_ctx_i
{
    // 允许单连接握手直接借用证书、私钥、曲线参数和信任库。
    friend class msgr_handshake_t;

    // 初始化时用此上下文生成各连接共用的椭圆曲线参数。
    EVP_PKEY_CTX *pctx = NULL;
    // 只保存曲线参数，连接据此建立自己的密钥生成上下文。
    EVP_PKEY *params = NULL;
    // 汇集已配置的各类 CA，供对端证书链验证使用。
    X509_STORE *ca = NULL;
    // 必需的 OSD CA 还用于单独判定对端是否具备 OSD 身份。
    X509 *osd_ca = NULL;
    // 配置后将客户端 CA 加入信任库，未配置时保持为空。
    X509 *client_ca = NULL;
    // 接入方仅在该 CA 存在时检查对端的管理员身份。
    X509 *admin_ca = NULL;
    // 保留原始 PEM 字节，使发送内容和纳入签名的证书内容一致。
    std::string my_cert_pem;
    // 持有解析后的本端证书，供提取公钥。
    X509 *my_cert = NULL;
    // 借用本端证书内的公钥，生命周期随证书结束。
    EVP_PKEY *my_pubkey = NULL;
    // 签名和验签共用 SHA-384 摘要算法描述。
    const EVP_MD *md = NULL;
    // 用本端长期私钥签署每条连接各自的握手记录。
    EVP_PKEY *my_privkey = NULL;
    // 握手和业务换钥复用此 HKDF 上下文，每轮派生前重置参数。
    EVP_KDF_CTX* kdf_ctx = NULL;
    // 保存共享配置加载失败的原因，供 init_tls 读取。
    std::string error;

    // 拼接失败步骤和 OpenSSL 错误，并向初始化调用者返回假。
    bool on_error(const std::string & prefix);

public:
    // 回收已成功创建的资源，兼顾初始化中途退出的情况。
    ~msgr_handshake_ctx_t();
    // 为新连接分配独立的握手状态和收发缓冲。
    msgr_handshake_i* create() override;
    // 装载身份凭据和信任根，再准备曲线及密钥派生参数。
    bool init(const std::string & pem_cert, const std::string & pem_key,
        const std::string & pem_osd_ca, const std::string & pem_client_ca, const std::string & pem_admin_ca) override;
    // 向消息器返回共享上下文的错误文本。
    std::string get_error() override;
    // 由调用者指定用途、盐和输出长度，供两个方向分别派生密钥材料。
    bool derive_kdf(const uint8_t* insecret, size_t insecret_len,
        const uint8_t* salt, size_t salt_len, const char *label, uint8_t *outsecret, size_t outsize) override;
};

// 维护一条连接的三步握手，网络收发和连接关闭由消息器负责。
class msgr_handshake_t: public msgr_handshake_i
{
    // 借用创建本对象的共享上下文，握手期间须保持有效。
    msgr_handshake_ctx_t *ctx = NULL;
    // 接入方为真，决定验证对端证书时采用的用途和角色要求。
    bool is_server = false;

    // 按协议次序累积签名原文，双方从各自收发的字段重建相同记录。
    std::vector<uint8_t> full_handshake;
    // 留存跨多次接收的当前握手帧，完整解析后再清空。
    std::vector<uint8_t> in_buf;
    // 持有待发握手数据，整块交给发送队列后解除引用。
    uint8_t *out_buf = NULL;
    // 记录待发区中尚未被发送路径取走的字节数。
    size_t out_buf_size = 0;
    // 保存本连接的协议、证书或加解密错误。
    std::string error;

    // 当前阶段决定下一帧的合法类型，初始化后接入方从零值开始等待首包。
    int state = 0;

    // 本连接新生成的临时 EC 密钥对，用于交换公钥和计算共享秘密。
    EVP_PKEY *ec_key = NULL;
    // 持有从回复中解析的对端证书，验证成功后还要用其公钥验签。
    X509 *peer_cert = NULL;
    // 记录对端证书是否由配置的 OSD CA 签发。
    bool peer_is_osd = false;
    // 接入方确认管理员 CA 签发后才设置此标记。
    bool peer_is_admin = false;
    // 保存 ECDH 结果，完成握手后继续交给业务密钥派生路径。
    std::vector<uint8_t> shared_secret;
    // 两个方向各保存 32 字节密钥和 12 字节 IV，分别用于发送和接收握手回复。
    std::vector<uint8_t> hs_key, peer_hs_key;

    // 指向接收向量内的帧头，向量追加数据后需要重新定位。
    msgr_handshake_hdr_t *cur_hdr = NULL;
    // 指向当前正文中下一个待解析字段的起点。
    uint8_t *cur_buf = NULL;
    // 当前游标之后可读的字节数，解密成功后不再包含认证标签。
    size_t cur_left = 0;

    // 保存加密库报错并将当前连接的握手标为失败。
    bool on_error(const std::string & prefix);
    // 结合本端临时密钥和已解析的对端公钥生成共享秘密。
    bool derive_shared_secret(EVP_PKEY *peer_ec_key);
    // 从收到的公钥编码派生本端发送和对端发送所用的两组握手材料。
    bool derive_hs_keys(const uint8_t *encoded_peer_key, size_t encoded_key_len);
    // 将本端对当前累计记录的签名追加到输出向量。
    bool sign(std::vector<uint8_t> & out);
    // 用对端证书公钥核对收到的签名与本地记录。
    bool verify(const uint8_t *signature, size_t signature_len);
    // 加密回复中的证书和签名，目标区还需容纳 16 字节标签。
    bool encrypt(const uint8_t* src, size_t len, uint8_t* dest);
    // 验证尾部标签并解密，成功时把长度改为明文字节数。
    bool decrypt(const uint8_t* src, size_t & len, uint8_t* dest);
    // 发起方构造仅含临时公钥的第一帧。
    bool make_client_init();
    // 接入方组装明文公钥和加密的身份凭据。
    bool make_server_reply();
    // 发起方验证服务器后生成自己的加密身份证明。
    bool make_client_reply();
    // 从收到的 PEM 验证证书链并按签发 CA 判定角色。
    bool verify_peer(const uint8_t *peer_cert_pem, size_t peer_cert_len);
    // 按预期消息类型拼帧，负值表示错误，零表示仍缺数据。
    ssize_t start_msg(uint8_t* src, size_t len, uint32_t expected_type);
    // 读取带四字节长度前缀的字段，返回接收区内的借用指针。
    bool read_with_len(const uint8_t* & dst, uint32_t & dst_len);
    // 接入方从首包公钥派生密钥并建立签名记录。
    bool handle_client_init();
    // 发起方读出服务器公钥，再核实服务器的证书和签名。
    bool handle_server_reply();
    // 接入方使用首包阶段派生的密钥验证客户端末包。
    bool handle_client_reply();
    // 两种回复共用验证流程，只有服务器回复额外提供公钥字段。
    bool handle_peer_cert(const uint8_t *key, uint32_t key_len);
    // 标记本端完成并丢弃临时握手记录，保留结果及待发数据。
    void complete();

public:
    // Workflow: create -> init -> handle -> get_result/get_error -> destruct
    // 绑定共享配置，等消息器传入连接方向后再开始握手。
    msgr_handshake_t(msgr_handshake_ctx_t *ctx): ctx(ctx) {}
    // 释放尚未移交的输出、对端证书引用和本端临时密钥。
    ~msgr_handshake_t();
    // 按接入或发起方向确定第一步需要收包还是组包。
    bool init(bool server_mode) override;
    // 消费本批网络输入并尝试推进一个握手阶段。
    ssize_t handle(uint8_t* in_buf, size_t in_size) override;
    // 供接收路径判断是否可提取身份和共享秘密。
    bool done() override;
    // 供发送路径借用当前待发区。
    uint8_t *get_out() override;
    // 供消息器决定是否需要唤醒发送。
    size_t out_size() override;
    // 分批拷贝输出时移除已取走的前缀。
    void eat_out(size_t n) override;
    // 整块输出交给发送队列后清除本对象的持有记录。
    void reset_out() override;
    // 返回可在握手对象销毁后继续使用的连接结果。
    msgr_handshake_result_t get_result() override;
    // 返回本连接最后记录的握手错误。
    std::string get_error() override;
};

// 消息器启用传输加密时先创建共享上下文，随后再加载配置。
msgr_handshake_ctx_i* msgr_handshake_ctx_i::create_ctx()
{
    return new msgr_handshake_ctx_t();
}

// 每次建连都分配新状态机，仅复用当前上下文中的长期配置。
msgr_handshake_i* msgr_handshake_ctx_t::create()
{
    return new msgr_handshake_t(this);
}

// 在接受加密连接前准备本端身份、证书信任库及密钥交换所需的算法。
bool msgr_handshake_ctx_t::init(const std::string & pem_cert, const std::string & pem_key,
    const std::string & pem_osd_ca, const std::string & pem_client_ca, const std::string & pem_admin_ca)
{
    // 以五个连字符开头的配置直接作为 PEM 文本使用。
    if (pem_cert.substr(0, 5) == "-----")
        // 保留配置中的原始字节，后续发包和签名都使用这份内容。
        my_cert_pem = pem_cert;
    else
    {
        // 其余配置按文件路径读取，避免每条连接重复访问证书文件。
        my_cert_pem = read_file(pem_cert);
        // 未读到任何证书内容时直接报告文件加载失败。
        if (my_cert_pem.empty())
        {
            error = "Failed to load certificate file";
            return false;
        }
    }
    {
        // 让 OpenSSL 直接从已保存的 PEM 字节读取本端证书。
        BIO *bio = BIO_new_mem_buf(my_cert_pem.data(), my_cert_pem.size());
        // 内存输入流创建失败时无法继续解析凭据。
        if (!bio)
            return on_error("BIO_new_mem_buf: ");
        // 解析出独立的 X509 对象，供初始化阶段检查公钥。
        my_cert = PEM_read_bio_X509(bio, NULL, 0, NULL);
        // 无论解析是否成功，读取 PEM 的临时输入流都可释放。
        BIO_free(bio);
        // PEM 无法解析为证书时将库错误传回消息器。
        if (!my_cert)
            return on_error("Failed to load certificate: ");
    }
    // 确认证书能提供公钥，取得的借用指针无需单独释放。
    if (!(my_pubkey = X509_get0_pubkey(my_cert)))
        return on_error("X509_get0_pubkey: ");
    // 双方签署和验证握手记录都依赖 SHA-384，算法不可用则停止初始化。
    if (!(md = EVP_get_digestbynid(NID_sha384)))
        return on_error("EVP_get_digestbynid SHA384: ");
    // 从 PEM 或文件载入签名私钥，读取失败时不能生成身份证明。
    if (!(my_privkey = openssl_load_key(pem_key)))
        return on_error("Failed to load private key: ");
    // 为所有已配置的角色准备共同的证书验证库。
    if (!(ca = X509_STORE_new()))
        return on_error("X509_STORE_CTX_new: ");
    // 必须能解析 OSD CA，发起方还要据此确认服务器角色。
    if (!(osd_ca = openssl_load_cert(pem_osd_ca)))
        return on_error("Failed to load OSD CA certificate: ");
    // 将 OSD CA 加入信任库，加入失败时不能继续启用传输加密。
    if (X509_STORE_add_cert(ca, osd_ca) <= 0)
        return on_error("X509_STORE_add_cert OSD CA: ");
    // 未提供客户端 CA 时跳过，提供后却无法解析则报告配置错误。
    if (!pem_client_ca.empty() && !(client_ca = openssl_load_cert(pem_client_ca)))
        return on_error("Failed to load client CA certificate: ");
    // 让接入方能够验证由客户端 CA 签发的证书链。
    if (client_ca && X509_STORE_add_cert(ca, client_ca) <= 0)
        return on_error("X509_STORE_add_cert client CA: ");
    // 管理员 CA 可省略，已配置时必须成功载入。
    if (!pem_admin_ca.empty() && !(admin_ca = openssl_load_cert(pem_admin_ca)))
        return on_error("Failed to load admin CA certificate: ");
    // 将管理员 CA 纳入验链范围，角色判定仍在单连接验证时进行。
    if (admin_ca && X509_STORE_add_cert(ca, admin_ca) <= 0)
        return on_error("X509_STORE_add_cert admin CA: ");
    // 创建 EC 参数生成上下文，为后续每条连接生成临时密钥做准备。
    if (!(pctx = EVP_PKEY_CTX_new_id(EVP_PKEY_EC, NULL)))
        return on_error("EVP_PKEY_CTX_new_id: ");
    // 先切换到参数生成模式，再指定双方使用的曲线。
    if (EVP_PKEY_paramgen_init(pctx) <= 0)
        return on_error("EVP_PKEY_paramgen_init: ");
    // 固定使用 secp384r1，密钥交换阶段据此预期 48 字节共享秘密。
    if (EVP_PKEY_CTX_set_ec_paramgen_curve_nid(pctx, /*NID_X9_62_prime256v1*/NID_secp384r1) <= 0)
        return on_error("EVP_PKEY_CTX_set_ec_paramgen_curve_nid: ");
    // 保存曲线参数供各连接复用，生成失败则无法启动握手。
    if (EVP_PKEY_paramgen(pctx, &params) <= 0)
        return on_error("EVP_PKEY_paramgen: ");
    // 从 OpenSSL 获取握手和业务密钥派生都要使用的 HKDF 实现。
    EVP_KDF *kdf = EVP_KDF_fetch(NULL, "hkdf", NULL);
    // 当前加密库无法提供 HKDF 时向上层报告初始化失败。
    if (!kdf)
        return on_error("EVP_KDF_fetch: ");
    // 将算法绑定到可反复设置输入参数的派生上下文。
    kdf_ctx = EVP_KDF_CTX_new(kdf);
    // 创建上下文后释放本次查找算法持有的引用。
    EVP_KDF_free(kdf);
    // 只有派生上下文也就绪后，消息器才能使用这套配置。
    if (!kdf_ctx)
        return on_error("EVP_KDF_CTX_new: ");
    return true;
}

// 供 init_tls 在共享配置初始化失败时取得具体原因。
std::string msgr_handshake_ctx_t::get_error()
{
    return error;
}

// 按实际取得的资源逐项回收，也适用于初始化只完成了一部分的上下文。
msgr_handshake_ctx_t::~msgr_handshake_ctx_t()
{
    // 释放生成曲线参数时使用的操作上下文。
    if (pctx)
        EVP_PKEY_CTX_free(pctx);
    // 所有借用者结束后释放共享的曲线参数对象。
    if (params)
        EVP_PKEY_free(params);
    // 先释放信任库及其持有的证书引用。
    if (ca)
        X509_STORE_free(ca);
    // 再释放加载 OSD CA 时由本对象取得的引用。
    if (osd_ca)
        X509_free(osd_ca);
    // 仅在已加载客户端 CA 时归还其独立引用。
    if (client_ca)
        X509_free(client_ca);
    // 管理员 CA 未配置时没有对应的证书需要释放。
    if (admin_ca)
        X509_free(admin_ca);
    // 公钥由证书持有，清除借用指针即可。
    my_pubkey = NULL;
    // 释放本端证书及其内部公钥。
    if (my_cert)
        X509_free(my_cert);
    // 本端签名私钥是独立加载的对象，需要单独释放。
    if (my_privkey)
        EVP_PKEY_free(my_privkey);
    // 结束握手和业务密钥派生共用的 HKDF 上下文。
    if (kdf_ctx)
        EVP_KDF_CTX_free(kdf_ctx);
}

// 将失败步骤和取出的 OpenSSL 错误合并，直接作为初始化失败返回。
bool msgr_handshake_ctx_t::on_error(const std::string & prefix)
{
    error = prefix+ERR_error_string(ERR_get_error(), NULL);
    return false;
}

// 用共享秘密、方向标签和可选盐生成调用者指定长度的密钥材料。
bool msgr_handshake_ctx_t::derive_kdf(const uint8_t* insecret, size_t insecret_len,
    const uint8_t* salt, size_t salt_len, const char *label, uint8_t *outsecret, size_t outsize)
{
    // Some OpenSSL versions (for example 3.0.13, 3.3.3, 3.5.0) ignore empty salt,
    // so without reset the salt from the previous call (key rotation) would be used
    // 清除上一轮参数，避免空盐派生沿用之前换钥时的盐。
    EVP_KDF_CTX_reset(kdf_ctx);
    // 为摘要、输入秘密、用途、盐和结束标记各留一个参数位置。
    OSSL_PARAM params[5];
    int n = 0;
    // 指定 HKDF 使用 SHA-384，与握手双方的派生约定一致。
    params[n++] = OSSL_PARAM_construct_utf8_string("digest", (char*)"sha384", (size_t)7);
    // 按给定字节数传入共享秘密，保留其中可能出现的零字节。
    params[n++] = OSSL_PARAM_construct_octet_string("key", (void*)insecret, insecret_len);
    // 用途标签连同末尾零字节一起参与派生，区分方向和握手、业务阶段。
    params[n++] = OSSL_PARAM_construct_octet_string("info", (void*)label, strlen(label)+1);
    // 首次派生传零长度盐，换钥时由调用者提供旧方向的密钥材料。
    params[n++] = OSSL_PARAM_construct_octet_string("salt", (salt ? (void*)salt : (void*)""), salt_len);
    // 用结束标记界定 OpenSSL 遍历的参数列表。
    params[n++] = OSSL_PARAM_construct_end();
    // 核对本轮参数数量没有超过固定数组容量。
    assert(n <= sizeof(params)/sizeof(OSSL_PARAM));
    // 参数设置失败时不再尝试派生，由当前握手或业务调用方决定如何退出。
    if (EVP_KDF_CTX_set_params(kdf_ctx, params) <= 0)
        return false;
    // 直接写入调用者提供的输出区，派生失败时返回假。
    if (EVP_KDF_derive(kdf_ctx, outsecret, outsize, NULL) <= 0)
        return false;
    return true;
}

// 连接握手结束或中断时，仅回收仍由本对象持有的资源。
msgr_handshake_t::~msgr_handshake_t()
{
    // 整块移交给发送队列的输出已经置空，剩余缓冲由此处释放。
    if (out_buf)
        free(out_buf);
    // 归还握手对象自己的证书引用，已取出的结果仍持有另一份引用。
    if (peer_cert)
        X509_free(peer_cert);
    // 本连接的临时密钥对不跨连接复用。
    if (ec_key)
        EVP_PKEY_free(ec_key);
}

// 记录本连接的加密库错误，并阻止状态机继续处理后续握手帧。
bool msgr_handshake_t::on_error(const std::string & prefix)
{
    // 保留失败操作名称，便于接收路径区分出错阶段。
    error = prefix+ERR_error_string(ERR_get_error(), NULL);
    // 进入错误态后再次调用 handle 仍会返回负值。
    state = MSGR_HS_ERROR;
    return false;
}

// 为新连接生成独立的临时密钥对，并按连接方向安排首次收发。
bool msgr_handshake_t::init(bool server_mode)
{
    // 借用共享曲线参数创建本次密钥生成上下文，离开函数时自动释放。
    std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)> kctx(EVP_PKEY_CTX_new(ctx->params, NULL), EVP_PKEY_CTX_free);
    // 上下文不可用时无法为该连接生成密钥。
    if (!kctx)
        return on_error("EVP_PKEY_CTX_new with EC params: ");
    // 启用密钥生成操作，失败时记录本连接的错误状态。
    if (EVP_PKEY_keygen_init(kctx.get()) <= 0)
        return on_error("EVP_PKEY_keygen_init: ");
    // 将新密钥对保存在连接内，后续只把公钥编码放入握手帧。
    if (EVP_PKEY_keygen(kctx.get(), &ec_key) <= 0)
        return on_error("EVP_PKEY_keygen: ");
    // 只有主动连接方需要立即产生输出，接入方先等对端公钥。
    if (!server_mode)
    {
        // Send initial message - only the EC public key
        // 首包构造失败时保留组包函数记录的错误，不进入等待回复阶段。
        if (!make_client_init())
            return false;
    }
    // 保存方向供后续选择对端证书用途。
    this->is_server = server_mode;
    // 接入方等客户端首包，发起方等服务器回复。
    this->state = server_mode ? MSGR_HS_SERVER_INIT : MSGR_HS_CLIENT_INIT;
    return true;
}

// 把原始字节接到向量尾部，供拼接签名记录和回复明文使用。
static void copy_to(std::vector<uint8_t> & buf, const void* src, uint32_t len)
{
    // 记下追加位置，扩容后再取新的数据地址。
    size_t old_size = buf.size();
    // 保留此前记录并为本字段增加 len 字节。
    buf.resize(buf.size() + len);
    // 从原末尾开始复制，保持各字段的协议顺序。
    memcpy(buf.data() + old_size, src, len);
}

// 在已分配足够空间的发送区连续写入字段，并更新调用者的写游标。
static void copy_to_raw(uint8_t* & buf, const void* src, size_t len)
{
    memcpy(buf, src, len);
    // 下次写入从刚写完的字段之后开始。
    buf += len;
}

// 为变长字段添加四字节长度，使签名原文和加密正文都能界定字段边界。
static void copy_to_with_len(std::vector<uint8_t> & buf, const void* src, uint32_t len)
{
    // 前缀只记录字段内容的字节数，不包含前缀本身。
    copy_to(buf, &len, sizeof(len));
    // 紧跟长度写入未经转换的字段内容。
    copy_to(buf, src, len);
}

// 用本端临时密钥和对端公钥完成本连接的 ECDH 计算。
bool msgr_handshake_t::derive_shared_secret(EVP_PKEY *peer_ec_key)
{
    EVP_PKEY_CTX *dh_ctx = NULL;
    // 以本端临时密钥建立派生上下文，创建失败时记录握手错误。
    if (!(dh_ctx = EVP_PKEY_CTX_new(ec_key, NULL)))
        return on_error("EVP_PKEY_CTX_new for ECDH: ");
    // 初始化派生操作，返回零时释放已建立的上下文并退出。
    if (!EVP_PKEY_derive_init(dh_ctx))
    {
        EVP_PKEY_CTX_free(dh_ctx);
        return on_error("EVP_PKEY_derive_init: ");
    }
    // 绑定本次收到的对端公钥，设置返回零时终止此次交换。
    if (!EVP_PKEY_derive_set_peer(dh_ctx, peer_ec_key))
    {
        EVP_PKEY_CTX_free(dh_ctx);
        return on_error("EVP_PKEY_derive_set_peer: ");
    }
    size_t len = 0;
    // 先传空输出查询所需字节数，查询返回零时不能继续分配结果区。
    if (!EVP_PKEY_derive(dh_ctx, NULL, &len))
    {
        EVP_PKEY_CTX_free(dh_ctx);
        return on_error("EVP_PKEY_derive get length: ");
    }
    // 按库报告的长度在本连接内保留共享秘密。
    shared_secret.resize(len);
    // 当前固定曲线对应的共享秘密应为 48 字节。
    assert(len == 48);
    // 第二次调用实际写入结果，返回零时释放临时上下文并标记失败。
    if (!EVP_PKEY_derive(dh_ctx, shared_secret.data(), &len))
    {
        EVP_PKEY_CTX_free(dh_ctx);
        return on_error("EVP_PKEY_derive: ");
    }
    // 核实实际写入长度与先前查询得到的长度相符。
    assert(len == shared_secret.size());
    // 后续 HKDF 只使用本次报告的有效结果字节。
    shared_secret.resize(len);
    // 共享秘密已经独立保存在向量中，可以结束此次 ECDH 操作。
    EVP_PKEY_CTX_free(dh_ctx);
    return true;
}

// 解析对端临时公钥，计算共享秘密，再按当前角色划分收发握手密钥。
bool msgr_handshake_t::derive_hs_keys(const uint8_t *encoded_peer_key, size_t encoded_key_len)
{
    // 临时公钥对象只在本次导入和派生过程中使用，退出时自动归还。
    std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> peer_ec_key(EVP_PKEY_new(), EVP_PKEY_free);
    // 无法创建密钥对象时停止解释本帧。
    if (!peer_ec_key)
        return on_error("EVP_PKEY_new: ");
    // 收到的是公钥编码，先从本端密钥复制双方约定的曲线参数。
    if (EVP_PKEY_copy_parameters(peer_ec_key.get(), ec_key) <= 0)
        return on_error("EVP_PKEY_copy_parameters: ");
    // 按收到的字节长度导入公钥，无法导入时报告对端握手公钥无效。
    if (EVP_PKEY_set1_encoded_public_key(peer_ec_key.get(), encoded_peer_key, encoded_key_len) <= 0)
        return on_error("Invalid handshake peer key: ");
    // 只有 ECDH 成功后才可继续派生两个方向的握手材料。
    if (!derive_shared_secret(peer_ec_key.get()))
        return false;
    // 本端发送区依次容纳 AES-256 密钥和 GCM 初始向量。
    hs_key.resize(AES_256_GCM_KEY_SIZE + AES_256_GCM_IV_SIZE);
    // 对端发送方向使用同样的布局，供本端解密。
    peer_hs_key.resize(AES_256_GCM_KEY_SIZE + AES_256_GCM_IV_SIZE);
    // 接入方用服务器标签，发起方用客户端标签，首次派生不带盐。
    if (!ctx->derive_kdf(shared_secret.data(), shared_secret.size(),
        NULL, 0, (state == MSGR_HS_SERVER_INIT ? "server hs key" : "client hs key"),
        hs_key.data(), hs_key.size()))
        return on_error("derive_kdf: ");
    // 对端方向交换标签，使本端接收材料对应另一端的发送材料。
    if (!ctx->derive_kdf(shared_secret.data(), shared_secret.size(),
        NULL, 0, (state != MSGR_HS_SERVER_INIT ? "server hs key" : "client hs key"),
        peer_hs_key.data(), peer_hs_key.size()))
        return on_error("derive_kdf: ");
    return true;
}

// 用本端证书对应的私钥签署截至本次回复的完整握手记录。
bool msgr_handshake_t::sign(std::vector<uint8_t> & out)
{
    // 为这一份签名单独建立摘要上下文，失败退出时也会自动释放。
    std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> md_ctx(EVP_MD_CTX_new(), EVP_MD_CTX_free);
    // 无法建立摘要上下文时不能生成本端身份证明。
    if (!md_ctx)
        return on_error("EVP_MD_CTX_create: ");
    // 选择共享配置中的摘要算法和长期签名私钥。
    if (EVP_DigestSignInit(md_ctx.get(), NULL, ctx->md, NULL, ctx->my_privkey) <= 0)
        return on_error("EVP_DigestSignInit: ");
    // 让签名覆盖双方累计的协议字段，包括本次加入的原始证书。
    if (EVP_DigestSignUpdate(md_ctx.get(), full_handshake.data(), full_handshake.size()) <= 0)
        return on_error("EVP_DigestSignUpdate: ");
    size_t siglen = 0;
    // 先查询签名所需的缓冲容量，避免假定不同签名算法输出等长。
    if (EVP_DigestSignFinal(md_ctx.get(), NULL, &siglen) <= 0)
        return on_error("EVP_DigestSignFinal get length: ");
    // 记住已有内容的末尾，签名从这里追加。
    size_t oldsize = out.size();
    // 为 OpenSSL 返回的最大签名长度预留空间。
    out.resize(oldsize + siglen);
    // 写入实际签名并取得有效字节数，失败时不能继续构造回复。
    if (EVP_DigestSignFinal(md_ctx.get(), out.data() + oldsize, &siglen) <= 0)
        return on_error("EVP_DigestSignFinal: ");
    // 去掉未使用的预留空间，后续长度前缀只包含实际签名。
    out.resize(oldsize + siglen);
    return true;
}

// 用已通过证书检查的公钥验证对端是否签署了相同的握手记录。
bool msgr_handshake_t::verify(const uint8_t *signature, size_t signature_len)
{
    // 每次验签从新的摘要上下文开始，避免沿用其他记录的摘要状态。
    std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> md_ctx(EVP_MD_CTX_new(), EVP_MD_CTX_free);
    // 验签上下文创建失败时结束本连接的握手。
    if (!md_ctx)
        return on_error("EVP_MD_CTX_create: ");
    // 从对端证书借用身份公钥，按约定的 SHA-384 初始化验签。
    if (EVP_DigestVerifyInit(md_ctx.get(), NULL, ctx->md, NULL, X509_get0_pubkey(peer_cert)) <= 0)
        return on_error("EVP_DigestVerifyInit: ");
    // 输入本端按协议字段重建的原文，使验证覆盖先前交换的公钥。
    if (EVP_DigestVerifyUpdate(md_ctx.get(), full_handshake.data(), full_handshake.size()) <= 0)
        return on_error("EVP_DigestVerifyUpdate: ");
    // 最终验签只有正值表示通过，签名不符或验证出错都终止握手。
    if (EVP_DigestVerifyFinal(md_ctx.get(), signature, signature_len) <= 0)
    {
        // Clear errors of the invalid signature, otherwise the next on_error() would report them
        // 清掉此次验签留下的错误，避免之后的库调用误报旧原因。
        ERR_clear_error();
        // 统一向接收路径报告握手签名验证失败。
        error = "Handshake signature verification failed";
        // 即使证书链已验证，也不能在签名失败后交付握手结果。
        state = MSGR_HS_ERROR;
        return false;
    }
    return true;
}

// 用本端握手密钥加密证书和签名，并在密文后附加 GCM 认证标签。
bool msgr_handshake_t::encrypt(const uint8_t* src, size_t len, uint8_t* dest)
{
    // 为这一次回复建立独立的加密操作上下文。
    std::unique_ptr<EVP_CIPHER_CTX, decltype(&EVP_CIPHER_CTX_free)> enc_ctx(EVP_CIPHER_CTX_new(), EVP_CIPHER_CTX_free);
    // 无法建立加密上下文时停止组包。
    if (!enc_ctx)
        return on_error("EVP_CIPHER_CTX_new: ");
    // 取发送材料的前 32 字节作密钥，随后 12 字节作 IV。
    if (EVP_EncryptInit_ex(enc_ctx.get(), EVP_aes_256_gcm(), NULL, hs_key.data(), hs_key.data() + AES_256_GCM_KEY_SIZE) <= 0)
        return on_error("EVP_EncryptInit AES-256-GCM: ");
    int actual_out;
    // 仅加密正文的 len 字节，调用者可让明文和密文共用同一缓冲。
    if (EVP_EncryptUpdate(enc_ctx.get(), dest, &actual_out, src, len) <= 0)
        return on_error("EVP_EncryptUpdate: ");
    // 后续按明文长度定位标签，因此要求密文与明文等长。
    assert(actual_out == len);
    // 完成本次加密后才能提取对应的认证标签。
    if (EVP_EncryptFinal_ex(enc_ctx.get(), NULL, &actual_out) <= 0)
        return on_error("EVP_EncryptFinal: ");
    // 把 16 字节标签写入调用者预留的密文尾部。
    if (EVP_CIPHER_CTX_ctrl(enc_ctx.get(), EVP_CTRL_GCM_GET_TAG, 16, dest+len) <= 0)
        return on_error("EVP_CTRL_GCM_GET_TAG: ");
    // 成功产出标签后递增发送 IV 起始处的 64 位计数。
    (*(uint64_t*)(hs_key.data() + AES_256_GCM_KEY_SIZE))++; // change IV
    return true;
}

// 按对端发送方向解密回复，只有标签验证通过后调用者才可解析明文。
bool msgr_handshake_t::decrypt(const uint8_t *src, size_t & len, uint8_t* dest)
{
    // 除 16 字节标签外必须还有密文，否则无法携带证书和签名。
    if (len <= 16) // only tag?!
    {
        // 将可用正文长度归零，并向上层报告此帧无法解密。
        len = 0;
        error = "Handshake decryption failed";
        // 短帧属于协议错误，不能按等待后续分片处理。
        state = MSGR_HS_ERROR;
        return false;
    }
    // 为收到的这份回复创建解密上下文，退出时自动释放。
    std::unique_ptr<EVP_CIPHER_CTX, decltype(&EVP_CIPHER_CTX_free)> dec_ctx(EVP_CIPHER_CTX_new(), EVP_CIPHER_CTX_free);
    // 无法建立解密操作时保留 OpenSSL 报错。
    if (!dec_ctx)
        return on_error("EVP_CIPHER_CTX_new: ");
    // 使用对端方向的密钥和 IV，与其加密时的材料相对应。
    if (EVP_DecryptInit_ex(dec_ctx.get(), EVP_aes_256_gcm(), NULL, peer_hs_key.data(), peer_hs_key.data() + AES_256_GCM_KEY_SIZE) <= 0)
        return on_error("EVP_DecryptInit AES-256-GCM: ");
    int actual_out;
    // 从传入的总长度扣除标签，剩余部分才是需要解密的密文字节。
    len -= 16;
    // 先恢复正文，最终认证通过之前调用者不能使用这段输出。
    if (EVP_DecryptUpdate(dec_ctx.get(), dest, &actual_out, src, len) <= 0)
        return on_error("EVP_DecryptUpdate: ");
    // 原地解析依赖解密前后的正文长度一致。
    assert(actual_out == len);
    // 将密文末尾的 16 字节作为本次最终验证的预期标签。
    if (EVP_CIPHER_CTX_ctrl(dec_ctx.get(), EVP_CTRL_GCM_SET_TAG, 16, (void*)(src+len)) <= 0)
        return on_error("EVP_CTRL_GCM_SET_TAG: ");
    // 标签验证失败时拒绝刚解出的内容，停止证书解析。
    if (EVP_DecryptFinal_ex(dec_ctx.get(), NULL, &actual_out) <= 0)
    {
        error = "Handshake decryption failed";
        // 进入失败态，接收路径将关闭这条连接。
        state = MSGR_HS_ERROR;
        return false;
    }
    // 仅在认证成功后推进对端方向的 IV 计数。
    (*(uint64_t*)(peer_hs_key.data() + AES_256_GCM_KEY_SIZE))++; // change IV
    return true;
}

// 发起方将临时公钥封装为首包，同时建立双方后续签名记录的起点。
bool msgr_handshake_t::make_client_init()
{
    uint8_t *key = NULL;
    // 导出本连接的公钥编码，返回值是 OpenSSL 分配的编码字节数。
    size_t key_len = EVP_PKEY_get1_encoded_public_key(ec_key, &key);
    // 导出失败时没有可供对端计算共享秘密的首包正文。
    if (!key_len)
        return on_error("EVP_PKEY_get1_encoded_public_key: ");
    // 保存已有输出的末尾，首包从该偏移开始追加。
    const size_t old_out_size = out_buf_size;
    // 首包正文只有公钥，长度由整帧长度减去固定头得到。
    out_buf_size += key_len + sizeof(msgr_handshake_hdr_t);
    // 一次扩容容纳新帧，后续写指针都从扩容后的地址取得。
    out_buf = (uint8_t*)realloc_or_die(out_buf, out_buf_size);
    // 跳过尚未移交的旧输出，定位当前消息起点。
    uint8_t *buf = out_buf + old_out_size;
    // 直接在发送区填写紧凑帧头。
    msgr_handshake_hdr_t *hdr = (msgr_handshake_hdr_t *)buf;
    // 报告的是当前帧含头长度，不包括发送区中已有的数据。
    hdr->msg_len = key_len + sizeof(msgr_handshake_hdr_t);
    // 写入接收方识别握手协议所需的固定标识。
    hdr->magic = MSGR_HS_MAGIC;
    // 接入方在初始阶段只接受这一消息类型。
    hdr->type = MSGR_HS_CLIENT_INIT;
    // 线上首包紧跟帧头写入公钥，不额外发送字段长度。
    memcpy(buf + sizeof(msgr_handshake_hdr_t), key, key_len);
    // 签名记录从消息类型开始，不复制整个网络帧头。
    copy_to(full_handshake, &hdr->type, sizeof(hdr->type));
    // 签名原文中的公钥另带四字节长度，与接入方重建的格式一致。
    copy_to_with_len(full_handshake, key, key_len);
    // 输出区和签名记录都已复制公钥，可以归还导出缓冲。
    OPENSSL_free(key);
    return true;
}

// 接入方回复临时公钥，并用握手密钥保护本端证书和对累计记录的签名。
bool msgr_handshake_t::make_server_reply()
{
    uint8_t *key = NULL;
    // 导出服务器临时公钥，发起方需要先读到它才能解密后续字段。
    size_t key_len = EVP_PKEY_get1_encoded_public_key(ec_key, &key);
    // 没有可发送的公钥时本次服务器回复无法成立。
    if (!key_len)
        return on_error("EVP_PKEY_get1_encoded_public_key: ");
    // Append type, key and raw certificate to signed data and sign it
    // 先确定回复类型，等签名和密文长度确定后再填写总长。
    msgr_handshake_hdr_t hdr = { .magic = MSGR_HS_MAGIC, .type = MSGR_HS_SERVER_REPLY };
    // 在客户端首包记录后追加服务器回复类型。
    copy_to(full_handshake, &hdr.type, sizeof(hdr.type));
    // 把服务器公钥及长度一并纳入本端签名。
    copy_to_with_len(full_handshake, key, key_len);
    // 对原始 PEM 字节签名，接收方可从解密内容重建相同原文。
    copy_to_with_len(full_handshake, ctx->my_cert_pem.data(), ctx->my_cert_pem.size());
    std::vector<uint8_t> signature;
    // 使用长期私钥签署包含两端临时公钥的累计记录。
    if (!sign(signature))
    {
        // 签名失败时释放已导出的公钥，保持发送区不追加本帧。
        OPENSSL_free(key);
        return false;
    }
    // Encrypt certificate and signature
    std::vector<uint8_t> encrypt_data;
    // 加密正文先放带长度的本端证书，供对端取得验签公钥。
    copy_to_with_len(encrypt_data, ctx->my_cert_pem.data(), ctx->my_cert_pem.size());
    // 签名作为第二个变长字段，接收方在验链后读取。
    copy_to_with_len(encrypt_data, signature.data(), signature.size());
    // 在明文末尾预留 GCM 生成的 16 字节认证标签。
    encrypt_data.resize(encrypt_data.size()+16);
    // 原地加密证书和签名，预留的标签区不计入明文长度。
    if (!encrypt(encrypt_data.data(), encrypt_data.size()-16, encrypt_data.data()))
    {
        // 加密失败时归还公钥编码，避免发出未受保护的回复。
        OPENSSL_free(key);
        return false;
    }
    // Construct message
    // 总长包括帧头、四字节公钥长度、公钥、密文和标签。
    hdr.msg_len = sizeof(msgr_handshake_hdr_t) + 4 + key_len + encrypt_data.size();
    // 将整帧计入待发字节数并扩展发送区。
    out_buf = (uint8_t*)realloc_or_die(out_buf, (out_buf_size += hdr.msg_len));
    // 从新增空间的起点开始依次写入协议字段。
    uint8_t *cur = out_buf + out_buf_size - hdr.msg_len;
    // 先写已确定总长和消息类型的帧头。
    copy_to_raw(cur, &hdr, sizeof(hdr));
    // 在线上用四字节长度界定明文公钥和后续密文的分界。
    copy_to_raw(cur, &key_len, 4);
    // 公钥保持明文，使对端能先派生握手解密材料。
    copy_to_raw(cur, key, key_len);
    // 紧随公钥写入密文及其认证标签。
    copy_to_raw(cur, encrypt_data.data(), encrypt_data.size());
    // 公钥已复制到最终帧，释放 OpenSSL 的临时编码。
    OPENSSL_free(key);
    return true;
}

// 发起方通过服务器验证后构造第三帧，向接入方证明自己的身份。
bool msgr_handshake_t::make_client_reply()
{
    // Append type and raw certificate to signed data and sign it
    // 标明客户端末包，此帧无需再次携带首包已交换的公钥。
    msgr_handshake_hdr_t hdr = { .magic = MSGR_HS_MAGIC, .type = MSGR_HS_CLIENT_REPLY };
    // 在已验过的服务器回复记录后追加末包类型。
    copy_to(full_handshake, &hdr.type, sizeof(hdr.type));
    // 追加本端证书及其长度，完成客户端待签名的原文。
    copy_to_with_len(full_handshake, ctx->my_cert_pem.data(), ctx->my_cert_pem.size());
    std::vector<uint8_t> signature;
    // 签名失败时不能向接入方发送末包，也不能标记本端完成。
    if (!sign(signature))
        return false;
    // Encrypt certificate and signature
    std::vector<uint8_t> encrypt_data;
    // 将客户端证书作为加密正文的第一个变长字段。
    copy_to_with_len(encrypt_data, ctx->my_cert_pem.data(), ctx->my_cert_pem.size());
    // 在证书后附上本端对累计记录的签名。
    copy_to_with_len(encrypt_data, signature.data(), signature.size());
    // 给密文尾部增加 16 字节标签空间。
    encrypt_data.resize(encrypt_data.size()+16);
    // 只加密两个变长字段，失败时不把本帧加入待发区。
    if (!encrypt(encrypt_data.data(), encrypt_data.size()-16, encrypt_data.data()))
        return false;
    // Construct message
    // 末包帧头之后直接是密文和标签，无明文公钥字段。
    hdr.msg_len = sizeof(msgr_handshake_hdr_t) + encrypt_data.size();
    // 在已有待发内容之后为完整末包扩容。
    out_buf = (uint8_t*)realloc_or_die(out_buf, (out_buf_size += hdr.msg_len));
    // 由新的总长度反推本帧的起始写入位置。
    uint8_t *cur = out_buf + out_buf_size - hdr.msg_len;
    // 先写入接入方等待的客户端回复头。
    copy_to_raw(cur, &hdr, sizeof(hdr));
    // 复制加密身份证明后，末包仍需由消息器实际发送。
    copy_to_raw(cur, encrypt_data.data(), encrypt_data.size());
    return true;
}

// 验证对端证书的信任链和用途，再根据签发 CA 判定其连接角色。
bool msgr_handshake_t::verify_peer(const uint8_t *peer_cert_pem, size_t peer_cert_len)
{
    // 限定输入流只读取当前证书字段，后面的签名另行解析。
    BIO *bio = BIO_new_mem_buf(peer_cert_pem, peer_cert_len);
    // 输入流创建失败时无法从回复提取对端身份。
    if (!bio)
        return on_error("BIO_new_mem_buf: ");
    // 将 PEM 解析为本连接持有的证书，后续验链和验签共用。
    peer_cert = PEM_read_bio_X509(bio, NULL, 0, NULL);
    // 证书读取结束后立即释放临时输入流。
    BIO_free(bio);
    // 证书格式无效时直接进入错误态，无需再尝试验链。
    if (!peer_cert)
    {
        error = "Invalid peer certificate";
        state = MSGR_HS_ERROR;
        return false;
    }
    // 为当前对端单独建立验链上下文，信任库仍由消息器共享。
    std::unique_ptr<X509_STORE_CTX, decltype(&X509_STORE_CTX_free)> ca_ctx(X509_STORE_CTX_new(), X509_STORE_CTX_free);
    // 无法创建验证上下文时停止认证。
    if (!ca_ctx)
        return on_error("X509_STORE_CTX_new: ");
    // 用配置的信任库验证这张对端证书，此处没有另传中间证书栈。
    if (X509_STORE_CTX_init(ca_ctx.get(), ctx->ca, peer_cert, NULL) <= 0)
        return on_error("X509_STORE_CTX_init: ");
    // Maybe use X509_VERIFY_PARAM_set_auth_level(X509_STORE_CTX_get0_param(ca_ctx.get()), 2) ?
    // 接入方按客户端用途验证，发起方按服务器用途验证。
    X509_STORE_CTX_set_default(ca_ctx.get(), is_server ? "ssl_client" : "ssl_server");
    // 验链未通过时不再依据签发者判断角色。
    if (X509_verify_cert(ca_ctx.get()) <= 0)
    {
        error = "Peer certificate verification failed: ";
        // 从验链上下文提取具体失败原因，随连接错误交给接收路径。
        error += X509_verify_cert_error_string(X509_STORE_CTX_get_error(ca_ctx.get()));
        // 将认证失败固定为本次握手的终止状态。
        state = MSGR_HS_ERROR;
        return false;
    }
    // 取证书签发者名称的哈希，供各角色 CA 先做名称匹配。
    auto peer_hash = X509_issuer_name_hash(peer_cert);
    // 签发者名称匹配且 OSD CA 公钥能验证证书签名，才标记为 OSD。
    peer_is_osd = (peer_hash == X509_subject_name_hash(ctx->osd_ca) &&
        X509_verify(peer_cert, X509_get0_pubkey(ctx->osd_ca)) > 0);
    // 仅接入方需要识别管理员，未配置对应 CA 时保持默认假值。
    if (is_server && ctx->admin_ca)
    {
        // 管理员身份同样需要名称匹配并通过该 CA 的证书签名验证。
        peer_is_admin = (peer_hash == X509_subject_name_hash(ctx->admin_ca) &&
            X509_verify(peer_cert, X509_get0_pubkey(ctx->admin_ca)) > 0);
    }
    // 发起方只允许连接 OSD，其他受信任角色也不能充当目标服务器。
    if (!is_server && !peer_is_osd)
    {
        error = "Peer is not an OSD";
        // 角色不符合要求时停止握手，不向该对端生成客户端末包。
        state = MSGR_HS_ERROR;
        return false;
    }
    return true;
}

// 从本批输入补齐握手帧，校验固定头后为正文解析建立游标。
ssize_t msgr_handshake_t::start_msg(uint8_t* src, size_t len, uint32_t expected_type)
{
    // 保存本批原始长度，收齐帧后据剩余量计算此次消费字节数。
    size_t orig_len = len;
    // 用头长减去已缓存字节数计算补头量，此处没有单独区分已缓存部分正文的情况。
    size_t to_buffer = (len < sizeof(msgr_handshake_hdr_t)-in_buf.size()
        ? len : sizeof(msgr_handshake_hdr_t)-in_buf.size());
    // 将本次选取的输入追加到此前留存的接收区。
    in_buf.insert(in_buf.end(), src, src+to_buffer);
    // 扣除已复制的字节，后续再从剩余输入补正文。
    len -= to_buffer;
    // 让源指针指向本批尚未复制的部分。
    src += to_buffer;
    // 固定头尚不完整时保留缓存，等待下次接收再解释长度字段。
    if (in_buf.size() < sizeof(msgr_handshake_hdr_t))
        return 0;
    // 头部已齐，从接收向量当前地址读取帧元数据。
    cur_hdr = (msgr_handshake_hdr_t *)in_buf.data();
    // 拒绝魔数或阶段不符、没有正文以及总长达到或超过 128 KiB 的帧。
    if (cur_hdr->magic != MSGR_HS_MAGIC ||
        cur_hdr->type != expected_type ||
        cur_hdr->msg_len <= sizeof(msgr_handshake_hdr_t) ||
        cur_hdr->msg_len >= MSGR_HS_MAX_LEN)
    {
        // 将非法帧头与正常的半包等待区分开，供消息器报告协议错误。
        error = "Invalid handshake packet magic, type or size";
        // 帧头已经不符合协议，后续输入无法补救本次握手。
        state = MSGR_HS_ERROR;
        return -1;
    }
    // 根据帧头声明的总长和缓存量计算还需从本批输入追加多少字节。
    to_buffer = (len < cur_hdr->msg_len-in_buf.size()
        ? len : cur_hdr->msg_len-in_buf.size());
    // 将本轮可用的正文接到已缓存部分之后。
    in_buf.insert(in_buf.end(), src, src+to_buffer);
    // 追加可能使向量重新分配，必须重新取得帧头地址。
    cur_hdr = (msgr_handshake_hdr_t *)in_buf.data();
    // 从本批未消费量中扣除刚追加的正文。
    len -= to_buffer;
    src += to_buffer;
    // 未达到声明长度时继续保留整段缓存，不提前解析部分正文。
    if (in_buf.size() < cur_hdr->msg_len)
        return 0;
    // 字段解析只按帧头声明的正文长度计数，排除固定头。
    cur_left = cur_hdr->msg_len - sizeof(msgr_handshake_hdr_t);
    // 将读游标放在头部之后的第一个正文字节。
    cur_buf = in_buf.data() + sizeof(msgr_handshake_hdr_t);
    // 只报告本次调用取走的字节数，不把此前缓存的分片重复计入。
    return orig_len - len;
}

// 从当前正文借出一个带长度的字段，并同步推进游标和剩余字节数。
bool msgr_handshake_t::read_with_len(const uint8_t* & dst, uint32_t & dst_len)
{
    // 整帧已经到齐，连四字节长度都没有说明字段布局无效。
    if (cur_left < 4)
    {
        error = "Handshake packet too short";
        // 缺少长度前缀属于终止错误，不能继续读取下一个字段。
        state = MSGR_HS_ERROR;
        return false;
    }
    // 读取发送方写入的 32 位字段内容长度。
    dst_len = *(uint32_t*)cur_buf;
    // 越过长度前缀，让游标对准字段内容。
    cur_buf += 4;
    // 先扣掉前缀自身，再判断其声明的内容能否放入剩余正文。
    cur_left -= 4;
    // 声明长度超过剩余量时拒绝该字段，避免把帧外数据交给解析器。
    if (cur_left < dst_len)
    {
        error = "Handshake packet too short";
        // 字段被截断时使整个握手失败。
        state = MSGR_HS_ERROR;
        return false;
    }
    // 直接返回接收区内的字段地址，清空接收向量前必须使用完毕。
    dst = cur_buf;
    // 下一次读取从当前字段结尾开始。
    cur_buf += dst_len;
    // 后续字段只能使用当前字段之后剩余的字节。
    cur_left -= dst_len;
    return true;
}

// 接入方从首包取得发起方公钥，并重建双方签名记录的第一段。
bool msgr_handshake_t::handle_client_init()
{
    // Derive shared secret and handshake keys
    // 首包没有独立的公钥长度前缀，全部正文都按公钥编码导入。
    if (!derive_hs_keys(cur_buf, cur_left))
        return false;
    // Add type and key to full_handshake
    // 密钥交换成功后先记录首包类型，与发起方的写入次序一致。
    copy_to(full_handshake, &cur_hdr->type, sizeof(cur_hdr->type));
    // 为线上裸公钥补上长度，恢复发起方用于签名的字段格式。
    copy_to_with_len(full_handshake, cur_buf, cur_left);
    // 首包内容已进入密钥和签名记录，腾出接收区等待客户端末包。
    in_buf.clear();
    return true;
}

// Decrypt and check peer certificate
// 共用两种回复的身份验证流程，服务器回复还需把明文公钥纳入验签记录。
bool msgr_handshake_t::handle_peer_cert(const uint8_t *key, uint32_t key_len)
{
    // 原地解密剩余正文并验证标签，成功后 cur_left 只计明文字节。
    if (!decrypt(cur_buf, cur_left, cur_buf))
        return false;
    const uint8_t *peer_cert_pem = NULL;
    uint32_t peer_cert_len = 0;
    // 先从明文借出证书字段，长度无效时停止解析。
    if (!read_with_len(peer_cert_pem, peer_cert_len))
        return false;
    // Parse and verify certificate
    // 先确认信任链及对端角色，再使用证书中的公钥验证握手签名。
    if (!verify_peer(peer_cert_pem, peer_cert_len))
        return false;
    // Verify signature
    // 按发送方的签名顺序追加当前回复类型。
    copy_to(full_handshake, &cur_hdr->type, sizeof(cur_hdr->type));
    // 只有第二帧带服务器公钥，客户端末包不会重复加入首包公钥。
    if (key)
        // 将先前从明文区读出的服务器公钥及长度恢复到签名记录。
        copy_to_with_len(full_handshake, key, key_len);
    // 直接追加收到的 PEM 字节，避免重新编码改变待验签原文。
    copy_to_with_len(full_handshake, peer_cert_pem, peer_cert_len);
    const uint8_t *signature = NULL;
    uint32_t signature_len = 0;
    // 从证书之后读取独立的签名字段，签名自身不计入累计原文。
    if (!read_with_len(signature, signature_len))
        return false;
    // 只有对端签名与本地重建的握手记录吻合才允许推进状态。
    if (!verify(signature, signature_len))
        return false;
    return true;
}

// 发起方先用服务器公钥取得解密材料，再验证服务器的身份证明。
bool msgr_handshake_t::handle_server_reply()
{
    // Derive shared secret and handshake keys
    const uint8_t *key = NULL;
    uint32_t key_len = 0;
    // 第二帧先读带长度的明文公钥，读完后游标指向密文。
    if (!read_with_len(key, key_len))
        return false;
    // 导入服务器公钥并生成两个方向的握手密钥，失败则不能解密。
    if (!derive_hs_keys(key, key_len))
        return false;
    // Decrypt and check peer certificate
    // 将服务器公钥一并交给验签流程，以重建第二帧的完整签名原文。
    if (!handle_peer_cert(key, key_len))
        return false;
    // 证书和签名均已验证，不再需要接收区中的公钥及明文。
    in_buf.clear();
    return true;
}

// 接入方使用首包阶段得到的握手材料验证第三帧。
bool msgr_handshake_t::handle_client_reply()
{
    // Decrypt and check peer certificate
    // 末包从密文开始，传空公钥表示本轮签名记录只追加类型和证书。
    if (!handle_peer_cert(NULL, 0))
        return false;
    // 已完成客户端身份验证，释放当前帧占用的逻辑接收空间。
    in_buf.clear();
    return true;
}

// 结束本端握手计算，保留连接结果以及可能尚未交给发送路径的末包。
void msgr_handshake_t::complete()
{
    // 从此 done 返回真，消息器可以提取结果并派生业务密钥。
    state = MSGR_HS_DONE;
    // 本端无需再加密握手回复，清空发送方向的临时材料。
    hs_key.clear();
    // 对端最后一份身份证明已验证，接收方向的握手材料也不再使用。
    peer_hs_key.clear();
    // 双方在本端所需的签名操作已经结束，无需再保留累计原文。
    full_handshake.clear();
}

// 根据当前阶段处理一帧，向消息器返回本批已消费的字节数或失败码。
ssize_t msgr_handshake_t::handle(uint8_t* in_buf, size_t in_size)
{
    // 接入方尚未回复，只能从客户端首包开始交换公钥。
    if (state == MSGR_HS_SERVER_INIT)
    {
        // 按客户端首包类型收集并校验输入。
        ssize_t r = start_msg(in_buf, in_size, MSGR_HS_CLIENT_INIT);
        // 帧头不合法时直接把错误交给接收路径关闭连接。
        if (r < 0)
            return r;
        // 半包已复制到内部缓存，向调用者报告本批输入全部被接收。
        if (r == 0)
            return in_size;
        // 无法从发起方公钥派生密钥时不生成服务器回复。
        if (!handle_client_init())
            return -1;
        // Send encrypted & signed response
        // 将服务器公钥和加密身份证明放入待发区，失败时终止握手。
        if (!make_server_reply())
            return -1;
        // 回复已组装，接下来等待客户端提交证书和签名。
        state = MSGR_HS_SERVER_REPLY;
        // 返回首包在本批输入中消耗的字节数，实际发送由消息器安排。
        return r;
    }
    // 发起方已经准备首包，当前等待服务器的公钥和身份证明。
    else if (state == MSGR_HS_CLIENT_INIT)
    {
        // 仅接受服务器回复类型，先收齐整帧再验证身份。
        ssize_t r = start_msg(in_buf, in_size, MSGR_HS_SERVER_REPLY);
        // 非法回复头直接结束此次握手。
        if (r < 0)
            return r;
        // 回复尚未收齐时保留已缓存内容，调用者无需重送本批数据。
        if (r == 0)
            return in_size;
        // 密钥交换、解密、OSD 身份或签名任一检查失败都拒绝继续。
        if (!handle_server_reply())
            return -1;
        // Verification passed, send certificate to the server
        // 服务器通过验证后才生成客户端末包，组包失败不能进入完成态。
        if (!make_client_reply())
            return -1;
        // Finished!
        // 末包已留在待发区，此时本端即可完成，无需等待网络发送完成。
        complete();
        // 向接收路径报告本次服务器回复占用的输入字节数。
        return r;
    }
    // 接入方已准备服务器回复，仍须等待客户端证明其身份。
    else if (state == MSGR_HS_SERVER_REPLY)
    {
        // 只按客户端末包类型拼接并检查最后一帧。
        ssize_t r = start_msg(in_buf, in_size, MSGR_HS_CLIENT_REPLY);
        // 末包帧头不合法时拒绝进入业务数据阶段。
        if (r < 0)
            return r;
        // 末包分片已暂存，等待下一批数据补齐。
        if (r == 0)
            return in_size;
        // 必须完成解密、证书验证和验签，任一步失败都返回负值。
        if (!handle_client_reply())
            return -1;
        // Verification passed
        // Finished!
        // 接入方验证末包后即可交付结果，协议没有第四帧确认。
        complete();
        // 交回本次消耗量，消息器可将剩余输入转交业务解密路径。
        return r;
    }
    // 本端已经完成时不再把新输入当作握手帧消费。
    else if (state == MSGR_HS_DONE)
    {
        return 0;
    }
    // 已知失败态保留原始错误，只有无法识别的状态才补写状态值。
    else if (state != MSGR_HS_ERROR)
    {
        error = "Unexpected handshake state: "+std::to_string(state);
    }
    // 已失败或状态异常都通知调用者停止这次握手。
    return -1;
}

// 只检查本端状态机是否完成，待发区是否清空由消息器另行判断。
bool msgr_handshake_t::done()
{
    return (state == MSGR_HS_DONE);
}

// 返回当前待发区首地址，调用本身不转移所有权。
uint8_t *msgr_handshake_t::get_out()
{
    return out_buf;
}

// 返回发送路径仍需取走的握手字节数。
size_t msgr_handshake_t::out_size()
{
    return out_buf_size;
}

// 发送路径已经复制出 n 字节，按实际剩余量回收或压紧待发区。
void msgr_handshake_t::eat_out(size_t n)
{
    // 消费量覆盖全部待发内容时不再保留缓冲。
    if (n >= out_buf_size)
    {
        // 调用者已取得数据副本，原握手缓冲可以释放。
        free(out_buf);
        // 解除对已释放内存的引用，避免析构时再次释放。
        out_buf = NULL;
        // 标明此时没有尚待复制的握手数据。
        out_buf_size = 0;
    }
    else
    {
        // 只复制出部分内容时，将可能重叠的未发尾部移到缓冲起点。
        memmove(out_buf, out_buf + n, out_buf_size - n);
        // 下次发送只暴露尚未取走的字节。
        out_buf_size -= n;
    }
}

// 发送队列已登记整块缓冲的释放责任，握手对象仅清除自身记录。
void msgr_handshake_t::reset_out()
{
    // 保留底层内存供发送队列继续使用，析构时不再回收它。
    out_buf = NULL;
    // 整块数据已移交，握手对象不应再次提供这段输出。
    out_buf_size = 0;
}

// 将完成后的身份信息和共享秘密交给连接，供消息器派生业务密钥。
msgr_handshake_result_t msgr_handshake_t::get_result()
{
    // 未完成或已失败时只返回默认空结果，避免暴露尚未验签的身份。
    if (state != MSGR_HS_DONE)
        return msgr_handshake_result_t{};
    // 为结果单独增持证书，使其在握手对象销毁后依然有效。
    X509_up_ref(peer_cert);
    // 复制角色标记和共享秘密，连接随后可独立完成权限识别和业务换钥。
    return msgr_handshake_result_t{
        .peer_cert = peer_cert,
        .peer_is_osd = peer_is_osd,
        .peer_is_admin = peer_is_admin,
        .shared_secret = shared_secret,
    };
}

// 接收路径在停止失败连接前读取此处保存的握手错误。
std::string msgr_handshake_t::get_error()
{
    return error;
}
