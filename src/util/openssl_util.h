// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#pragma once

#include <string>

#include <openssl/types.h>

// 从路径或内联 PEM 读取一张证书，失败返回空指针，成功后由调用者用 X509_free 释放。
X509 *openssl_load_cert(const std::string & file_or_pem);
// 加载 PEM 私钥，失败返回空指针，成功取得的引用由调用者用 EVP_PKEY_free 释放。
EVP_PKEY *openssl_load_key(const std::string & file_or_pem);
// 尝试追加一张 CA，返回值只反映证书解析结果，未核实入库结果。
bool openssl_ctx_add_ca(SSL_CTX *ssl_ctx, const std::string & file_or_pem);
// 空参数使用默认验证路径，其他参数按内联 CA 或证书文件处理。
bool openssl_ctx_use_ca(SSL_CTX *ssl_ctx, const std::string & file_or_pem);
// 从有效证书复制首个主体通用名，字段缺失时返回空串。
std::string openssl_get_cn(X509 *x509);
// 安装本地证书，解析成功即可写出通用名，安装是否成功须查看返回值。
bool openssl_ctx_use_cert(SSL_CTX *ssl_ctx, const std::string & file_or_pem, std::string & common_name);
// 向调用者持有的 TLS 上下文安装私钥，解析或安装失败均返回假。
bool openssl_ctx_use_key(SSL_CTX *ssl_ctx, const std::string & file_or_pem);
// 查询内存 BIO 是否有未取出的字节，保持缓冲区内容不变。
bool openssl_bio_nonempty(BIO *bio);
