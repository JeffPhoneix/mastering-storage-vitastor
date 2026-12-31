#pragma once

#include <netinet/in.h>
#include <sys/socket.h>
#include <string>
#include <vector>

// 保存一个按地址族解释的网络前缀，供接口枚举和对端选址复用。
struct addr_mask_t
{
    // AF_INET 或 AF_INET6 决定匹配时读取哪个地址字段。
    sa_family_t family;
    // IPv4 条件使用网络字节序的 32 位地址。
    in_addr ipv4;
    // IPv6 条件保存完整的 128 位地址，匹配时只比较前缀。
    in6_addr ipv6;
    // 从地址最高位开始参与比较的位数，取值上限由地址族决定。
    uint8_t bits;
};

#pragma GCC visibility push(default)

// 解析数字地址，开启端口解析时可用文本端口覆盖默认值，成功才使用输出。
bool string_to_addr(std::string str, bool parse_port, int default_port, struct sockaddr_storage *addr);
// 返回带端口的端点文本，IPv6 地址用方括号包围，转换失败抛异常。
std::string addr_to_string(const sockaddr_storage &addr);
// 解析带可选前缀长度的网段，成功后才写入结果结构。
bool cidr_parse(std::string mask, addr_mask_t *result);
// 比较 IPv4 地址的前零到 32 位，直接传入零位时全部匹配。
bool cidr_match(const in_addr &address, const in_addr &network, uint8_t bits);
// 按零到 128 位的前缀长度判断 IPv6 地址是否落在网段内。
bool cidr6_match(const in6_addr &address, const in6_addr &network, uint8_t bits);
// 要求套接字地址与网段同族且前缀相同，不比较端口。
bool cidr_sockaddr_match(const sockaddr_storage &addr, const addr_mask_t &mask);
// 默认枚举运行中的非回环 IPv4 地址，有掩码时保留匹配任一网段的地址。
std::vector<std::string> getifaddr_list(const std::vector<addr_mask_t> & masks = std::vector<addr_mask_t>(), bool include_v6 = false);
// 返回由调用者关闭的监听描述符，可选输出实际端口，关键系统调用失败时抛异常。
int create_and_bind_socket(std::string bind_address, int bind_port, int listen_backlog, int *listening_port);
// 返回本机主机名字符串，接口不单独报告系统调用错误。
std::string gethostname_str();

#pragma GCC visibility pop
