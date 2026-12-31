#include <sys/socket.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <net/if.h>
#include <sys/types.h>
#include <ifaddrs.h>
#include <string.h>
#include <stdio.h>

#include <stdexcept>
#include <set>

#include "addr_util.h"

// 把数字 IP 和端口写入调用者的地址结构，域名解析留给上层。
bool string_to_addr(std::string str, bool parse_port, int default_port, struct sockaddr_storage *addr)
{
    // HTTP 地址可以自带端口，监听和对端连接则可单独传入端口。
    if (parse_port)
    {
        // 从末尾找分隔符，保留前面可能属于 IPv6 的冒号。
        int p = str.rfind(':');
        // 方括号内的冒号不拆分，裸 IPv6 在此模式下也可能被拆出末段。
        if (p != std::string::npos && (str[0] != '[' || p > 0 && str[p-1] == ']')) // "[ipv6]" which contains ':'
        {
            char null_byte = 0;
            // 用整数覆盖默认端口，再尝试读取一个字符以发现多余后缀。
            int scanned = sscanf(str.c_str()+p+1, "%d%c", &default_port, &null_byte);
            // 缺少整数、有尾随字符或端口超过 65535 都失败，这里未排除负数。
            if (scanned != 1 || default_port >= 0x10000)
                return false;
            // 去掉已消费的端口，让地址转换函数只看到主机部分。
            str = str.substr(0, p);
        }
    }
    // 先尝试把点分十进制地址直接写入 IPv4 地址字段。
    if (inet_pton(AF_INET, str.c_str(), &((struct sockaddr_in*)addr)->sin_addr) == 1)
    {
        // 标明结构布局，后续创建套接字时沿用这个地址族。
        addr->ss_family = AF_INET;
        // 将选定端口按网络字节序写入 IPv4 端点。
        ((struct sockaddr_in*)addr)->sin_port = htons(default_port);
        return true;
    }
    // IPv6 文本转换要求去掉成对的外围方括号。
    if (str.length() >= 2 && str[0] == '[' && str[str.length()-1] == ']')
        str = str.substr(1, str.length()-2);
    // IPv4 未命中时再尝试解析完整的 128 位地址。
    if (inet_pton(AF_INET6, str.c_str(), &((struct sockaddr_in6*)addr)->sin6_addr) == 1)
    {
        // 让使用者按 IPv6 布局读取刚写入的地址。
        addr->ss_family = AF_INET6;
        // 未拆出显式端口时仍使用调用者给出的默认端口。
        ((struct sockaddr_in6*)addr)->sin6_port = htons(default_port);
        return true;
    }
    // 两种数字地址都无法识别，调用者可据此转入域名解析或拒绝连接。
    return false;
}

// 将套接字端点还原为可同时携带 IP 和端口的文本。
std::string addr_to_string(const sockaddr_storage &addr)
{
    char peer_str[256];
    bool ok = false;
    int port;
    // 地址族决定从哪种套接字结构中取出地址和端口。
    if (addr.ss_family == AF_INET)
    {
        // 只转换 IPv4 地址字节，端口另行拼接。
        ok = !!inet_ntop(AF_INET, &((sockaddr_in*)&addr)->sin_addr, peer_str, 256);
        // 把网络序端口还原为可直接输出的整数。
        port = ntohs(((sockaddr_in*)&addr)->sin_port);
    }
    // IPv6 使用独立的 16 字节地址字段。
    else if (addr.ss_family == AF_INET6)
    {
        // 先取得不带方括号的 IPv6 文本。
        ok = !!inet_ntop(AF_INET6, &((sockaddr_in6*)&addr)->sin6_addr, peer_str, 256);
        // 从 IPv6 结构取回主机字节序的端口号。
        port = ntohs(((sockaddr_in6*)&addr)->sin6_port);
    }
    else
        // 未知地址族无法确定字段布局，直接向调用者报告异常。
        throw std::runtime_error("Unknown address family "+std::to_string(addr.ss_family));
    // 转换失败时不能把缓冲区内容交给地址解析回调。
    if (!ok)
        throw std::runtime_error(std::string("inet_ntop: ") + strerror(errno));
    // 用方括号界定 IPv6 地址，使最后的端口分隔符不与地址混淆。
    return (addr.ss_family == AF_INET6 ? "[" : "")+std::string(peer_str)+
        (addr.ss_family == AF_INET6 ? "]:" : ":")+std::to_string(port);
}

// 根据 IPv4 前缀位数判断候选地址是否属于指定网段。
bool cidr_match(const in_addr &addr, const in_addr &net, uint8_t bits)
{
    // 直接传入零位前缀时没有需要比较的位，所有 IPv4 地址都匹配。
    if (bits == 0)
    {
        // C99 6.5.7 (3): u32 << 32 is undefined behaviour
        return true;
    }
    // 将高位掩码转成网络序，只要异或差异都落在主机位就匹配。
    return !((addr.s_addr ^ net.s_addr) & htonl(0xFFFFFFFFu << (32 - bits)));
}

// 分段比较 IPv6 前缀，允许网段边界落在一个 32 位字内部。
bool cidr6_match(const in6_addr &address, const in6_addr &network, uint8_t bits)
{
    // 两个地址都按原有网络字节序分成四个字，便于逐段比较。
    const uint32_t *a = address.s6_addr32;
    const uint32_t *n = network.s6_addr32;
    int bits_whole, bits_incomplete;
    // 每满 32 位就能直接比较四个字节。
    bits_whole = bits >> 5;         // number of whole u32
    // 剩余的零到 31 位决定是否还要检查下一个字。
    bits_incomplete = bits & 0x1F;  // number of bits in incomplete u32
    // 完整前缀段有任一字节不同即可排除该地址。
    if (bits_whole && memcmp(a, n, bits_whole << 2))
        return false;
    // 前缀恰好按字对齐时跳过尾段，尤其不能在 /128 后再取一个字。
    if (bits_incomplete)
    {
        // 仅保留尾段中属于网络前缀的高位，并与地址字节序对齐。
        uint32_t mask = htonl((0xFFFFFFFFu) << (32 - bits_incomplete));
        // 掩码覆盖的任一位不同，说明两个地址分属不同网段。
        if ((a[bits_whole] ^ n[bits_whole]) & mask)
            return false;
    }
    // 整段和余位均未发现差异，零位前缀也从这里返回匹配。
    return true;
}

// 用网段筛选套接字地址，端口不参与对端网络选择。
bool cidr_sockaddr_match(const sockaddr_storage &addr, const addr_mask_t &mask)
{
    // 先排除不同地址族，再按对应布局取出 IP 和同族前缀。
    return mask.family == addr.ss_family && (mask.family == AF_INET
        ? cidr_match(((sockaddr_in*)&addr)->sin_addr, mask.ipv4, mask.bits)
        : cidr6_match(((sockaddr_in6*)&addr)->sin6_addr, mask.ipv6, mask.bits));
}

// 把配置中的数字地址及可选前缀解析为可重复使用的网段条件。
bool cidr_parse(std::string mask, addr_mask_t *result)
{
    // 用超出两种地址宽度的值表示尚未指定前缀，保留显式零值。
    unsigned bits = 255;
    // 斜杠前是网络地址，后面按位数解释。
    int p = mask.find('/');
    // 没有斜杠时要等地址族确定后才能补全前缀长度。
    if (p != std::string::npos)
    {
        char null_byte = 0;
        // 前缀必须能单独读成一个无符号数，且不能超过 IPv6 的 128 位。
        if (sscanf(mask.c_str()+p+1, "%u%c", &bits, &null_byte) != 1 || bits > 128)
            return false;
        // 剥离长度后再让 inet_pton 判断地址族。
        mask = mask.substr(0, p);
    }
    in_addr ipv4;
    in6_addr ipv6;
    // 先在临时变量中验证 IPv4，避免向调用者交付无效网段。
    if (inet_pton(AF_INET, mask.c_str(), &ipv4) == 1)
    {
        // 单独配置 IPv4 地址时默认精确匹配全部 32 位。
        if (bits == 255)
            bits = 32;
        // 通过公共上限检查的前缀仍可能超出 IPv4 的地址宽度。
        if (bits > 32)
            return false;
        // 此处还会把显式 IPv4 /0 写成 /32，传给匹配器后只匹配该地址。
        *result = (addr_mask_t){ .family = AF_INET, .ipv4 = ipv4, .bits = (uint8_t)(bits ? bits : 32) };
        return true;
    }
    // 点分地址解析失败后再尝试 IPv6，前缀上限已在拆分时检查。
    else if (inet_pton(AF_INET6, mask.c_str(), &ipv6) == 1)
    {
        // 省略 IPv6 前缀时按完整的 128 位地址匹配。
        if (bits == 255)
            bits = 128;
        // IPv6 保留显式 /0，匹配器会接受任意同族地址。
        *result = (addr_mask_t){ .family = AF_INET6, .ipv6 = ipv6, .bits = (uint8_t)bits };
        return true;
    }
    // 两种地址格式都不成立，配置解析方据此报告无效掩码。
    return false;
}

// 从本机接口选出可用于绑定或公布的 IP，返回去重后的纯地址文本。
std::vector<std::string> getifaddr_list(const std::vector<addr_mask_t> & masks, bool include_v6)
{
    // 枚举接口前先检查所有网段，确定是否需要考虑 IPv6。
    for (auto & mask: masks)
    {
        // 任何一个 IPv6 条件都需要让对应接口进入后续筛选。
        if (mask.family == AF_INET6)
        {
            // Auto-enable IPv6 addresses
            include_v6 = true;
        }
    }
    // 同一地址可能出现在多个接口记录中，按文本只保留一份。
    std::set<std::string> addresses;
    ifaddrs *list, *ifa;
    // 获取本次枚举使用的接口链表，失败时无法区分哪些地址可用。
    if (getifaddrs(&list) == -1)
    {
        // 把系统枚举错误与正常枚举却没有匹配地址区分开。
        throw std::runtime_error(std::string("getifaddrs: ") + strerror(errno));
    }
    // 每轮检查一条地址记录，同一接口的多个地址分别参与筛选。
    for (ifa = list; ifa != NULL; ifa = ifa->ifa_next)
    {
        // 没有关联地址的记录无法读取地址族，直接跳过。
        if (!ifa->ifa_addr)
        {
            continue;
        }
        // 后续按地址族选择允许的协议和地址字段。
        int family = ifa->ifa_addr->sa_family;
        // 只接受已启用且正在运行的 IP 接口，IPv6 还需显式或由掩码开启。
        if ((family == AF_INET || family == AF_INET6 && include_v6) &&
            // Do not skip loopback addresses if the address filter is specified
            (ifa->ifa_flags & (IFF_UP | IFF_RUNNING | (masks.size() ? 0 : IFF_LOOPBACK))) == (IFF_UP | IFF_RUNNING))
        {
            void *addr_ptr;
            // 匹配和文本转换都只需要地址字节，不读取套接字端口。
            if (family == AF_INET)
            {
                // 借用当前接口记录中的四字节 IPv4 地址。
                addr_ptr = &((sockaddr_in *)ifa->ifa_addr)->sin_addr;
            }
            else
            {
                // 其余已通过地址族筛选的记录按 IPv6 布局取值。
                addr_ptr = &((sockaddr_in6 *)ifa->ifa_addr)->sin6_addr;
            }
            // 未配置网段时，符合接口条件的地址可以直接加入结果。
            if (masks.size() > 0)
            {
                int i;
                // 逐个尝试允许的网段，首个命中就足以保留当前地址。
                for (i = 0; i < masks.size(); i++)
                {
                    // 只与同族掩码比较，按该网段的前缀长度忽略主机位。
                    if (masks[i].family == family && (family == AF_INET
                        ? cidr_match(*(in_addr*)addr_ptr, masks[i].ipv4, masks[i].bits)
                        : cidr6_match(*(in6_addr*)addr_ptr, masks[i].ipv6, masks[i].bits)))
                    {
                        // 保留命中下标，让循环后的判断识别成功匹配。
                        break;
                    }
                }
                // 下标走到末尾说明所有网段都未命中，改查下一条记录。
                if (i >= masks.size())
                {
                    continue;
                }
            }
            // 按较长的 IPv6 文本预留空间，两种地址共用缓冲区。
            char addr[INET6_ADDRSTRLEN];
            // 把筛选后的二进制地址转换为无需端口的配置文本。
            if (!inet_ntop(family, addr_ptr, addr, INET6_ADDRSTRLEN))
            {
                // 转换失败直接抛出，当前路径不会经过函数末尾的链表释放。
                throw std::runtime_error(std::string("inet_ntop: ") + strerror(errno));
            }
            // 复制地址文本，使结果不再依赖当前接口记录和局部缓冲区。
            addresses.insert(std::string(addr));
        }
    }
    // 所有候选地址都已复制，归还系统分配的接口链表。
    freeifaddrs(list);
    // 按集合的文本排序返回，未命中任何地址时返回空向量。
    return std::vector<std::string>(addresses.begin(), addresses.end());
}

// 创建 TCP 监听端点，成功后由调用者接管描述符并注册事件。
int create_and_bind_socket(std::string bind_address, int bind_port, int listen_backlog, int *listening_port)
{
    sockaddr_storage addr;
    // 绑定端口由独立参数指定，保留裸 IPv6 地址中的全部冒号。
    if (!string_to_addr(bind_address, 0, bind_port, &addr))
    {
        // 地址无效时尚未分配描述符，直接拒绝此次绑定。
        throw std::runtime_error("bind address "+bind_address+" is not valid");
    }

    // 使用解析得到的地址族创建流式套接字。
    int listen_fd = socket(addr.ss_family, SOCK_STREAM, 0);
    // 创建失败时没有可移交的监听资源。
    if (listen_fd < 0)
    {
        throw std::runtime_error(std::string("socket: ") + strerror(errno));
    }
    int enable = 1;
    // 绑定前尝试开启本地地址复用，设置失败也会继续尝试绑定。
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &enable, sizeof(enable));

    // 占用指定的本地地址和端口，端口为零时由内核选择。
    if (bind(listen_fd, (sockaddr*)&addr, sizeof(addr)) < 0)
    {
        // 绑定失败时描述符仍归本函数所有，先关闭再抛异常。
        close(listen_fd);
        throw std::runtime_error(std::string("bind: ") + strerror(errno));
    }
    // 只有调用者需要回填端口时才处理输出参数。
    if (listening_port)
    {
        // 请求自动分配时，实际端口要在绑定成功后向内核查询。
        if (bind_port == 0)
        {
            // 先提供地址缓冲区容量，内核再写回实际结构长度。
            socklen_t len = sizeof(addr);
            // 从已绑定的套接字取回本地端点，供后续地址复用同一端口。
            if (getsockname(listen_fd, (sockaddr *)&addr, &len) == -1)
            {
                // 无法取得调用者需要的端口时，放弃已经绑定的套接字。
                close(listen_fd);
                throw std::runtime_error(std::string("getsockname: ") + strerror(errno));
            }
            // 两种地址布局的端口字段偏移相同，回填前转为主机字节序。
            *listening_port = ntohs(((sockaddr_in*)&addr)->sin_port);
        }
        else
        {
            // 固定端口无需查询内核，直接回填传入值。
            *listening_port = bind_port;
        }
    }

    // 开始接受连接排队，未指定队列长度时传入 128。
    if (listen(listen_fd, listen_backlog ? listen_backlog : 128) < 0)
    {
        // 监听失败仍要关闭套接字，此前回填的端口不会撤销。
        close(listen_fd);
        throw std::runtime_error(std::string("listen: ") + strerror(errno));
    }

    // 到这里才有可交给事件循环的监听描述符，非阻塞模式由上层设置。
    return listen_fd;
}

// 获取本机名称，供 OSD 上报和客户端未配置主机名时使用。
std::string gethostname_str()
{
    std::string hostname;
    // 先给系统调用提供 1024 字节的可写空间。
    hostname.resize(1024);
    // 仅在名称过长时重试，其他错误不会通过额外状态返回。
    while (gethostname((char*)hostname.data(), hostname.size()) < 0 && errno == ENAMETOOLONG)
        // 每轮再增加 1024 字节，下一次调用使用新的缓冲区长度。
        hostname.resize(hostname.size()+1024);
    // 在已分配范围内寻找结束符，去掉名称之后的预留空间。
    hostname.resize(strnlen(hostname.data(), hostname.size()));
    return hostname;
}
