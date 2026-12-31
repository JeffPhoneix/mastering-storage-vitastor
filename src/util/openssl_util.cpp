// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#include "openssl_util.h"
#include "str_util.h"

#include <openssl/ssl.h>

// 从文件或内联 PEM 解码一张证书，返回值由调用者持有。
X509 *openssl_load_cert(const std::string & file_or_pem)
{
    // 文件内容要一直保留到借用其字节的内存 BIO 释放为止。
    std::string pem;
    BIO *bio = NULL;
    // 只检查开头五个连字符，其他输入一律按文件路径解释。
    if (file_or_pem.substr(0, 5) != "-----")
    {
        // 文件读取失败时得到空串，后续解码无法取得证书。
        pem = read_file(file_or_pem);
        // 按文件实际字节数创建只读输入，避免依赖字符串结束符。
        bio = BIO_new_mem_buf(pem.data(), pem.size());
    }
    else
        // 内联证书直接借用调用者的字符串，无需再次读取文件。
        bio = BIO_new_mem_buf(file_or_pem.data(), file_or_pem.size());
    // 输入 BIO 创建失败时没有可供 PEM 解码器读取的数据源。
    if (!bio)
        return NULL;
    // 只读取一张 X509 证书，未继续遍历可能存在的证书链。
    X509 *x509 = PEM_read_bio_X509(bio, NULL, 0, NULL);
    // 解码无论成功与否都归还 BIO，原始字符串仍由其持有者管理。
    BIO_free(bio);
    // 成功交出独立证书引用，解析失败则把空指针传给上层。
    return x509;
}

// 将本地身份所需的 PEM 私钥解码为可交给握手上下文的密钥对象。
EVP_PKEY *openssl_load_key(const std::string & file_or_pem)
{
    // 用局部字符串保存从文件读出的私钥，覆盖整个解码过程。
    std::string pem;
    BIO *bio = NULL;
    // 不带 PEM 起始标记的参数作为私钥文件名使用。
    if (file_or_pem.substr(0, 5) != "-----")
    {
        // 读取私钥文件，失败返回的空内容仍会进入统一解码路径。
        pem = read_file(file_or_pem);
        // 让内存 BIO 借用文件内容，长度按字节传入。
        bio = BIO_new_mem_buf(pem.data(), pem.size());
    }
    else
        // 已提供内联私钥时直接从参数的字节区读取。
        bio = BIO_new_mem_buf(file_or_pem.data(), file_or_pem.size());
    // 无法构造输入流时用空指针通知握手初始化方。
    if (!bio)
        return NULL;
    // 交给 OpenSSL 识别私钥格式，这里未传入自定义口令回调。
    EVP_PKEY *pkey = PEM_read_bio_PrivateKey(bio, NULL, NULL, NULL);
    // 解码返回后即可释放输入流，密钥对象拥有独立生命周期。
    BIO_free(bio);
    // 调用者通过空指针识别失败，成功后负责释放私钥引用。
    return pkey;
}

// 尝试向已有 TLS 上下文的信任库追加一张 CA 证书。
bool openssl_ctx_add_ca(SSL_CTX *ssl_ctx, const std::string & file_or_pem)
{
    // 先把文件或内联内容解析成可加入证书库的 X509 对象。
    X509 *cert = openssl_load_cert(file_or_pem);
    // 返回标志只记录证书是否解析成功。
    bool ok = !!cert;
    // 未取得证书时跳过证书库操作，保持失败结果。
    if (cert)
    {
        // 借用上下文已有的证书库，保留其中原有的信任条目。
        X509_STORE *store = SSL_CTX_get_cert_store(ssl_ctx);
        // 此处没有检查入库返回值，添加失败也不会改变已记录的结果。
        X509_STORE_add_cert(store, cert);
        // 释放本次加载取得的引用，成功入库的证书由库另持引用。
        X509_free(cert);
    }
    return ok;
}

// 根据 CA 参数选择内联证书、默认验证路径或指定的证书文件。
bool openssl_ctx_use_ca(SSL_CTX *ssl_ctx, const std::string & file_or_pem)
{
    // 以五个连字符开头的内容走单张 PEM 证书解析路径。
    if (file_or_pem.substr(0, 5) == "-----")
    {
        // 沿用追加接口的结果，只能据此判断内联证书是否解码成功。
        return openssl_ctx_add_ca(ssl_ctx, file_or_pem);
    }
    // 空串启用默认验证路径，非空路径作为 CA 文件传入且不指定目录。
    return file_or_pem.empty()
        ? !!SSL_CTX_set_default_verify_paths(ssl_ctx)
        : !!SSL_CTX_load_verify_locations(ssl_ctx, file_or_pem.c_str(), NULL);
}

// 从已有证书复制主体的首个通用名，供上层识别用户或记录身份。
std::string openssl_get_cn(X509 *x509)
{
    // 借用证书主体名称，调用者须提供有效的证书对象。
    X509_NAME* subj = X509_get_subject_name(x509);
    // 从主体字段起点查找第一个 commonName，未找到时返回负一。
    int pos = X509_NAME_get_index_by_NID(subj, NID_commonName, -1);
    // 只有找到对应字段后才能按下标读取名称条目。
    if (pos != -1)
    {
        // 从主体名称中借用命中的条目，不单独释放它。
        X509_NAME_ENTRY* cn = X509_NAME_get_entry(subj, pos);
        // 取得条目保存的 ASN.1 字符串，以便同时读取数据和长度。
        ASN1_STRING* str = X509_NAME_ENTRY_get_data(cn);
        // 按编码中的字节长度复制，结果不依赖证书寿命或末尾空字符。
        return std::string((const char*)ASN1_STRING_get0_data(str), ASN1_STRING_length(str));
    }
    // 主体没有通用名时返回空串，不再查找其他名称字段。
    return "";
}

// 为 TLS 上下文安装本地证书，同时向调用者提供证书主体通用名。
bool openssl_ctx_use_cert(SSL_CTX *ssl_ctx, const std::string & file_or_pem, std::string & common_name)
{
    // 先解码出本地证书，让名称提取与上下文安装使用同一对象。
    X509 *cert = openssl_load_cert(file_or_pem);
    // 解析失败时维持失败状态，并保留调用者原来的通用名。
    bool ok = false;
    // 取得有效证书后才尝试更新身份信息。
    if (cert)
    {
        // 通用名先于证书安装写出，后续安装失败也不会撤销这次赋值。
        common_name = openssl_get_cn(cert);
        // 以上下文是否接受证书决定此次配置结果。
        ok = SSL_CTX_use_certificate(ssl_ctx, cert);
        // 安装成功后上下文另持引用，失败时也要释放本地加载的引用。
        X509_free(cert);
    }
    // HTTP 初始化方据此决定是否继续安装配套私钥。
    return ok;
}

// 为已有 TLS 上下文配置本地私钥，向初始化方报告安装结果。
bool openssl_ctx_use_key(SSL_CTX *ssl_ctx, const std::string & file_or_pem)
{
    // 从私钥参数获得临时密钥引用，供上下文接收。
    EVP_PKEY *pkey = openssl_load_key(file_or_pem);
    // 未能解码私钥时直接沿用失败结果。
    bool ok = false;
    // 只有成功加载密钥才调用上下文安装接口。
    if (pkey)
    {
        // 保留 OpenSSL 对本次私钥安装的判定，供上层决定是否放弃上下文。
        ok = SSL_CTX_use_PrivateKey(ssl_ctx, pkey);
        // 无论上下文是否接受私钥，都释放加载时取得的临时引用。
        EVP_PKEY_free(pkey);
    }
    // 返回成功只表示私钥已配置，连接握手仍须另行推进。
    return ok;
}

// 检查内存 BIO 是否仍有待取数据，查询本身不消费任何字节。
bool openssl_bio_nonempty(BIO *bio)
{
    // SSL_ERROR_WANT_WRITE is absolutely non-informative with memory BIO, it basically never happens
    // So we have to check memory BIO for outstanding data
    // 接收 BIO 内部缓冲区的借用指针，本函数无需复制或释放数据。
    char *bio_buf = NULL;
    // 读取当前可取的字节数，避免仅凭握手返回码推测缓冲区状态。
    size_t bio_sz = BIO_get_mem_data(bio, &bio_buf);
    // 非零只说明内存中还有数据，无法据此判断网络发送是否完成。
    return bio_sz > 0;
}
