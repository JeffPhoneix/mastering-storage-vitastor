// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#undef NDEBUG
#include <assert.h>
#include <errno.h>
#include <string.h>
#include <stdarg.h>
#include <unistd.h>
#include <time.h>
#include <fcntl.h>
#include <dirent.h>
#include "str_util.h"

// 将 etcd 键或序列化后的值按字节编码成标准 Base64 文本。
std::string base64_encode(const std::string &in)
{
    // 输出独立保存，输入中包含零字节也可按长度继续编码。
    std::string out;
    // 用低位累积还没取完的输入比特。
    unsigned val = 0;
    // 计数等于待编码位数减六，初始还缺六位才能输出首字符。
    int valb = -6;
    // 按无符号字节读取，避免高位为一的输入发生符号扩展。
    for (unsigned char c: in)
    {
        // 把新字节接到上轮剩余比特之后。
        val = (val << 8) + c;
        // 每个输入字节为编码器补入八位。
        valb += 8;
        // 只要还够六位，就继续从较早读入的部分取出一组。
        while (valb >= 0)
        {
            // 截取六位作为标准 Base64 字母表的下标。
            out.push_back("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"[(val>>valb) & 0x3F]);
            // 扣除本次输出消费的六位，余位留给下一组。
            valb -= 6;
        }
    }
    // 输入结束时若还有不足六位的尾数，需要再生成一个字符。
    if (valb > -6)
        // 将剩余比特移到这一组的高位，低位补零后查表。
        out.push_back("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"[((val<<8)>>(valb+8)) & 0x3F]);
    // 用等号将末组补齐到四个字符的整数倍。
    while (out.size() % 4)
        out.push_back('=');
    // 返回编码文本，实际写入 etcd 仍由调用方提交事务。
    return out;
}

// 解码反查表以输入字节为下标，初始化后用负一标记字母表之外的字符。
static int T[256] = { 0 };

// 从 etcd 返回的 Base64 文本中还原键名或待解析的值。
std::string base64_decode(const std::string &in)
{
    // 只累积已经凑成完整八位的输出字节。
    std::string out;
    // 零字节不在字母表中，借它的初始零值判断反查表是否尚未填充。
    if (T[0] == 0)
    {
        // 先把所有可能的输入字节标为解码终止符。
        for (int i = 0; i < 256; i++)
            T[i] = -1;
        // 仅为标准字母表中的 64 个字符登记对应的六位值。
        for (int i = 0; i < 64; i++)
            T[(unsigned char)("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"[i])] = i;
    }
    // 保留前一个字符尚未组成完整字节的低位。
    unsigned val = 0;
    // 计数等于可用位数减八，负数表示仍需补入比特。
    int valb = -8;
    // 逐个按无符号字符查表，覆盖全部 256 个下标。
    for (unsigned char c: in)
    {
        // 填充等号、空白和非法字符都会结束解码。
        if (T[c] == -1)
            // 已还原的前缀继续保留，不再检查后面的文本。
            break;
        // 在上轮余位之后拼入当前字符代表的六位。
        val = (val<<6) + T[c];
        // 更新距离输出下一个字节还差多少位。
        valb += 6;
        // 新增六位后至多能再凑出一个完整字节。
        if (valb >= 0)
        {
            // 取出最早凑齐的八位，原样写入结果字符串。
            out.push_back(char((val >> valb) & 0xFF));
            // 扣掉已输出的八位，后续字符继续补齐余位。
            valb -= 8;
        }
    }
    // 不足一字节的尾位被丢弃，值的 JSON 合法性由上层另行检查。
    return out;
}

std::string strtoupper(const std::string & in)
{
    std::string s = in;
    for (int i = 0; i < s.length(); i++)
    {
        s[i] = toupper(s[i]);
    }
    return s;
}

// 为 HTTP 头名和需要忽略大小写的协议值生成统一的小写副本。
std::string strtolower(const std::string & in)
{
    // 保留原始报文，转换只作用于复制出来的字段。
    std::string s = in;
    // 按字节遍历字段，不改变各字符在协议文本中的位置。
    for (int i = 0; i < s.length(); i++)
    {
        // 将当前字节转成小写，使后续可用固定小写键查找。
        s[i] = tolower(s[i]);
    }
    return s;
}

std::string trim(const std::string & in, const char *rm_chars)
{
    int begin = in.find_first_not_of(rm_chars);
    if (begin == -1)
        return "";
    int end = in.find_last_not_of(rm_chars);
    return in.substr(begin, end+1-begin);
}

// 用非重叠替换统一配置键，例如把 NFS 参数名中的连字符改为下划线。
std::string str_replace(const std::string & in, const std::string & needle, const std::string & replacement)
{
    // 拼接原文片段和替换文本，避免再次搜索新插入的内容。
    std::string res;
    // pos 指向尚未复制的原文起点，p2 保存下一处匹配位置。
    int pos = 0, p2;
    // 每轮从上次匹配末尾继续查找，查找串必须非空才能推进。
    while ((p2 = in.find(needle, pos)) >= 0)
    {
        // 保留本次匹配之前未被替换的原文。
        res += in.substr(pos, p2-pos);
        // 只用替换文本占据本次命中的位置。
        res += replacement;
        // 按原查找串长度跳过命中区间，与替换文本长短无关。
        pos = p2 + needle.size();
    }
    // 游标未移动说明没有找到需要替换的片段。
    if (!pos)
    {
        return in;
    }
    // 最后一次匹配后的原文尚未加入结果，在返回时补齐。
    return res + in.substr(pos);
}

// 对配置整数和协议长度执行整串转换，拒绝只解析出数字前缀的结果。
uint64_t stoull_full(const std::string & str, int base)
{
    // 先拒绝空串、前导空白和负号，避免底层转换跳过空白或接受负数。
    if (!str.length() || isspace(str[0]) || str[0] == '-')
    {
        // 调用方收到与数值零相同的返回值。
        return 0;
    }
    // 用结束指针检查转换是否覆盖了输入的全部字节。
    char *end = NULL;
    // 清除之前调用留下的错误，避免把旧的范围错误算到本次数值上。
    errno = 0;
    // base 为零时按前缀识别进制，显式传入十进制时按十进制读取。
    uint64_t r = strtoull(str.c_str(), &end, base);
    // 超出范围或还有未消费的字符都算失败，包括末尾空白和内嵌零字节。
    if (errno == ERANGE || end != str.c_str()+str.length())
    {
        // 不向调用者交付溢出后的饱和值或部分转换结果。
        return 0;
    }
    // 完整转换的整数可继续用于单位换算或长度判断。
    return r;
}

// 将块大小、设备偏移等容量配置统一换算为无符号字节数。
uint64_t parse_size(std::string size_str, bool *ok)
{
    // 缺失或空配置没有可检查的末尾单位。
    if (!size_str.length())
    {
        // 只有调用者提供状态指针时才单独报告解析失败。
        if (ok)
            *ok = false;
        // 未请求状态的调用方可按该配置项的零值规则处理。
        return 0;
    }
    // 没有容量后缀时，整数本身就是字节数。
    uint64_t mul = 1;
    // 只检查最后一个字符，容量单位不区分大小写。
    char type_char = tolower(size_str[size_str.length()-1]);
    // 仅识别单字母后缀，其他字符留给整串整数解析器检查。
    if (type_char == 'k' || type_char == 'm' || type_char == 'g' || type_char == 't')
    {
        // K 按 1024 字节换算。
        if (type_char == 'k')
            mul = (uint64_t)1<<10;
        // M 按 1024 的二次幂换算。
        else if (type_char == 'm')
            mul = (uint64_t)1<<20;
        // G 按 1024 的三次幂换算。
        else if (type_char == 'g')
            mul = (uint64_t)1<<30;
        // 剩余的 T 需要 64 位乘数来表示 2 的 40 次幂。
        else /*if (type_char == 't')*/
            mul = (uint64_t)1<<40;
        // 去掉已识别的单位，只把前面的数字部分送去转换。
        size_str = size_str.substr(0, size_str.length()-1);
    }
    // 只有单位而没有数字时不能当成零容量。
    if (!size_str.length())
    {
        // 有状态输出时明确标记缺少数字。
        if (ok)
            *ok = false;
        return 0;
    }
    // 自动识别整数进制，残留的单位字符或小数点会使转换返回零。
    uint64_t num = stoull_full(size_str, 0);
    // 乘之前检查可容纳的最大整数，避免换算后回绕成较小的字节数。
    bool overflow = mul != 1 && num > UINT64_MAX / mul;
    // 超出 64 位范围时返回零，否则按对应的二进制单位换算。
    uint64_t size = overflow ? 0 : num * mul;
    // 请求状态时还需区分有效的零容量和转换失败。
    if (ok)
        // 结果为零时只接受去掉后缀后恰为 0 的文本，00 等写法不算成功。
        *ok = !overflow && !(size == 0 && size_str != "0" && (size_str != "" || mul != 1));
    // 具体字段是否允许零、是否对齐，由块存储等调用方继续判断。
    return size;
}

static uint64_t size_thresh[] = { (uint64_t)1024*1024*1024*1024, (uint64_t)1024*1024*1024, (uint64_t)1024*1024, 1024, 0 };
static uint64_t size_thresh_d[] = { (uint64_t)1000000000000, (uint64_t)1000000000, (uint64_t)1000000, (uint64_t)1000, 0 };
static const int size_thresh_n = sizeof(size_thresh)/sizeof(size_thresh[0]);
static const char *size_unit = "TGMKB";
static const char *size_unit_ns = "TGMk ";

std::string format_size(uint64_t size, bool nobytes, bool nospace)
{
    uint64_t *thr = (nobytes ? size_thresh_d : size_thresh);
    char buf[256];
    for (int i = 0; i < size_thresh_n; i++)
    {
        if (size >= thr[i] || i >= size_thresh_n-1)
        {
            double value = thr[i] ? (double)size/thr[i] : size;
            int l = snprintf(buf, sizeof(buf), "%.1f", value);
            assert(l < sizeof(buf)-2);
            if (buf[l-1] == '0')
                l -= 2;
            if (i == size_thresh_n-1 && nobytes)
                buf[l] = 0;
            else if (nospace)
            {
                buf[l] = size_unit_ns[i];
                buf[l+1] = 0;
            }
            else
            {
                buf[l] = ' ';
                buf[l+1] = size_unit[i];
                buf[l+2] = 0;
            }
            break;
        }
    }
    return std::string(buf);
}

void print_help(const char *help_text, std::string exe_name, std::string cmd, bool all)
{
    if (cmd == "" && all)
    {
        fwrite(help_text, strlen(help_text), 1, stdout);
        exit(0);
    }
    std::string filtered_text = "";
    const char *head_end = strstr(help_text, "COMMANDS:\n");
    if (head_end)
    {
        filtered_text += std::string(help_text, head_end-help_text);
        head_end += strlen("COMMANDS:\n");
    }
    const char *next_line = head_end ? head_end : help_text;
    if (cmd != "")
    {
        const char *cmd_start = NULL;
        bool matched = false, started = true, found = false;
        while ((next_line = strchr(next_line, '\n')))
        {
            next_line++;
            if (*next_line && !strncmp(next_line, exe_name.c_str(), exe_name.size()))
            {
                if (started)
                {
                    if (cmd_start && matched)
                        filtered_text += std::string(cmd_start, next_line-cmd_start);
                    cmd_start = next_line;
                    matched = started = false;
                }
                const char *var_start = next_line+exe_name.size()+1;
                const char *var_end = var_start;
                while (*var_end && !isspace(*var_end))
                    var_end++;
                if (("|"+std::string(var_start, var_end-var_start)+"|").find("|"+cmd+"|") != std::string::npos)
                    found = matched = true;
            }
            else if (*next_line && isspace(*next_line))
                started = true;
            else if (cmd_start && matched)
            {
                filtered_text += std::string(cmd_start, next_line-cmd_start);
                matched = started = false;
            }
        }
        while (filtered_text.size() > 1 &&
            filtered_text[filtered_text.size()-1] == '\n' &&
            filtered_text[filtered_text.size()-2] == '\n')
        {
            filtered_text.resize(filtered_text.size()-1);
        }
        if (!found)
        {
            filtered_text = "Unknown command: "+cmd+". Use "+exe_name+" --help for usage\n";
        }
    }
    else
    {
        filtered_text += "COMMANDS:\n\n";
        while ((next_line = strchr(next_line, '\n')))
        {
            next_line++;
            if (*next_line && !strncmp(next_line, exe_name.c_str(), exe_name.size()))
            {
                const char *line_end = strchr(next_line, '\n');
                line_end = line_end ? line_end : next_line+strlen(next_line);
                filtered_text += "  "+(line_end ? std::string(next_line, line_end-next_line) : std::string(next_line));
                filtered_text += "\n";
            }
            else if (*next_line && !isspace(next_line[0]))
            {
                filtered_text += "\n"+std::string(next_line);
                break;
            }
        }
    }
    fwrite(filtered_text.data(), filtered_text.size(), 1, stdout);
    exit(0);
}

// 把池级或全局巡检间隔等配置统一换算为秒，供上层计算到期时间。
uint64_t parse_time(std::string time_str, bool *ok)
{
    // 空配置没有可解析的时间间隔，也不能读取末字符。
    if (!time_str.length())
    {
        // 若调用者需要区分缺失值和合法零秒，则标记失败。
        if (ok)
            *ok = false;
        // 巡检配置的调用方会对零值应用各自的回退规则。
        return 0;
    }
    // 无单位的整数以秒为单位。
    uint64_t mul = 1;
    // 先归一化末字符以识别单位，原字符串仍保留月份所需的大小写。
    char type_char = tolower(time_str[time_str.length()-1]);
    // 只剥离一个受支持的末尾字母，不支持组合时间单位。
    if (type_char == 's' || type_char == 'm' || type_char == 'h' || type_char == 'd' || type_char == 'y')
    {
        // 显式秒后缀不改变输入整数。
        if (type_char == 's')
            mul = 1;
        // 必须先检查原字符是否为大写 M，月份固定按 30 天计算。
        else if (time_str[time_str.length()-1] == 'M')
            mul = 30*86400;
        // 排除大写 M 后，小写 m 表示 60 秒。
        else if (type_char == 'm')
            mul = 60;
        // 每小时折合 3600 秒。
        else if (type_char == 'h')
            mul = 3600;
        // 每天固定按 86400 秒计算。
        else if (type_char == 'd')
            mul = 86400;
        // 年按 365 天折算，不依据具体日历日期调整。
        else /*if (type_char == 'y')*/
            mul = 86400*365;
        // 去掉已处理的时间后缀，保留原始数字文本供后续校验。
        time_str = time_str.substr(0, time_str.length()-1);
    }
    // 单独的单位字母缺少间隔数值。
    if (!time_str.length())
    {
        // 通过可选状态指针区分缺少数字和显式零秒。
        if (ok)
            *ok = false;
        return 0;
    }
    // 整串转换剩余文本，例如 2ms 去掉 s 后仍有 m，因而解析为零。
    uint64_t num = stoull_full(time_str, 0);
    // 在换算前检查秒数是否会超过无符号 64 位上限。
    bool overflow = mul != 1 && num > UINT64_MAX / mul;
    // 溢出时不执行乘法，避免回绕产生错误的短间隔。
    uint64_t ts = overflow ? 0 : num * mul;
    // 仅在调用者请求状态时检查零值对应的原始数字写法。
    if (ok)
        // 换算不能溢出，零结果还要求数字部分恰为单个 0。
        *ok = !overflow && !(ts == 0 && time_str != "0" && (time_str != "" || mul != 1));
    // 返回相对间隔的秒数，调度器注册毫秒定时器时才另做换算。
    return ts;
}

// 同步读完借用的文件描述符，返回截止到 EOF 或读取错误时取得的字节。
std::string read_all_fd(int fd)
{
    // 分开记录有效内容长度和当前可写空间的总字节数。
    int res_size = 0, res_alloc = 0;
    // 直接把后续读入的数据追加到结果字符串的可写区。
    std::string res;
    // 单次短读仍可能有后续内容，持续读取直到明确终止。
    while (1)
    {
        // 已读内容填满当前范围时才扩展下一次读取的空间。
        if (res_size >= res_alloc)
            // 首次准备 1024 字节，以后每次加倍并保留已读前缀。
            res.resize((res_alloc = (res_alloc ? res_alloc*2 : 1024)));
        // 从有效内容末尾继续读，最多写入尚未使用的空间。
        int r = read(fd, (char*)res.data()+res_size, res_alloc-res_size);
        // 只有实际取得数据时才推进有效长度。
        if (r > 0)
            // 按本次返回的真实字节数推进，短读不会留下空洞。
            res_size += r;
        // EOF 或其他错误结束读取，EAGAIN 和 EINTR 则在原位置立即重试。
        else if (!r || errno != EAGAIN && errno != EINTR)
            break;
    }
    // 去掉预留但未写入的尾部，保留错误发生前已读出的内容。
    res.resize(res_size);
    // 不关闭借来的描述符，也不额外返回读取终止原因。
    return res;
}

// 为证书等文件配置提供按路径读取的入口，并负责关闭本次打开的描述符。
std::string read_file(std::string file, bool allow_enoent)
{
    std::string res;
    // 只读打开目标文件，不创建缺失的配置文件。
    int fd = open(file.c_str(), O_RDONLY);
    // 打开失败时跳过读取，读取结果为空时也进入同一失败分支。
    if (fd < 0 || (res = read_all_fd(fd)) == "")
    {
        // 关闭描述符前保存 errno，空文件读到 EOF 时它未必代表本次错误。
        int err = errno;
        // 只有成功打开过文件才需要在空结果路径释放描述符。
        if (fd >= 0)
            close(fd);
        // 允许文件缺失只抑制 ENOENT 的提示，不改变返回值。
        if (!allow_enoent || err != ENOENT)
            fprintf(stderr, "Failed to read %s: %s (code %d)\n", file.c_str(), strerror(err), err);
        // 握手初始化据此识别没有取得证书内容的情况。
        return "";
    }
    // 内容已复制到字符串，交给调用者之前即可关闭文件。
    close(fd);
    // 非空结果仍可能是出错前的部分内容，后续由 PEM 等解析器检查。
    return res;
}

int write_file(const std::string & file, const std::string & data)
{
    int fd = open(file.c_str(), O_WRONLY|O_CREAT|O_TRUNC, 0666);
    if (fd < 0)
    {
        return -errno;
    }
    size_t done = 0;
    while (done < data.size())
    {
        ssize_t r = write(fd, data.data()+done, data.size()-done);
        if (r < 0)
        {
            if (errno != EINTR && errno != EAGAIN)
            {
                int e = errno;
                close(fd);
                return -e;
            }
            continue;
        }
        done += (size_t)r;
    }
    close(fd);
    return 0;
}

std::pair<std::vector<std::string>, int> readdir_list(const std::string & dirname)
{
    std::vector<std::string> files;
    DIR *dir = opendir(dirname.c_str());
    if (!dir)
    {
        return std::make_pair(files, errno);
    }
    dirent *de = readdir(dir);
    while (de)
    {
        if (strcmp(de->d_name, ".") != 0 && strcmp(de->d_name, "..") != 0)
        {
            files.push_back(de->d_name);
        }
        de = readdir(dir);
    }
    closedir(dir);
    return std::make_pair(files, 0);
}

std::string str_repeat(const std::string & str, int times)
{
    std::string r;
    for (int i = 0; i < times; i++)
        r += str;
    return r;
}

size_t utf8_length(const std::string & s)
{
    size_t len = 0;
    for (size_t i = 0; i < s.size(); i++)
        len += (s[i] & 0xC0) != 0x80;
    return len;
}

size_t utf8_length(const char *s)
{
    size_t len = 0;
    for (; *s; s++)
        len += (*s & 0xC0) != 0x80;
    return len;
}

// 按指定分隔串提取配置项或 URI 参数，调用者需保证分隔串非空。
std::vector<std::string> explode(const std::string & sep, const std::string & value, bool trim)
{
    // 结果按原文顺序保存，便于后续合并重复参数。
    std::vector<std::string> res;
    // 记录下一段在原字符串中的起始字节位置。
    size_t prev = 0;
    // 仅在仍有输入时开始下一段，末尾分隔符不会额外产生空项。
    while (prev < value.size())
    {
        // 启用裁剪时跳过本段开头的空白，保留内部空白。
        while (trim && prev < value.size() && isspace(value[prev]))
            prev++;
        // 从本段起点查找下一处完整分隔串。
        size_t pos = value.find(sep, prev);
        // 没有后续分隔符时，剩余原文全部属于最后一段。
        if (pos == std::string::npos)
            pos = value.size();
        // 在削去尾部空白前保存下一段起点，避免改变分隔符所在位置。
        size_t next = pos+sep.size();
        // 只向前收缩本段末尾，不能越过已经确定的起点。
        while (trim && pos > prev && isspace(value[pos-1]))
            pos--;
        // 裁剪模式丢弃空段，关闭裁剪时保留开头或连续分隔符产生的空段。
        if (!trim || pos > prev)
            // 截取半开区间内的内容，不把分隔串带入参数。
            res.push_back(value.substr(prev, pos-prev));
        // 即使当前段被略过，也要跨过整个分隔串继续扫描。
        prev = next;
    }
    return res;
}

std::string scan_escaped(const std::string & cmd, size_t & pos, bool allow_unquoted)
{
    return scan_escaped(cmd.data(), cmd.size(), pos, allow_unquoted);
}

// extract possibly single- or double-quoted part of string with escape characters
std::string scan_escaped(const char *cmd, size_t size, size_t & pos, bool allow_unquoted)
{
    auto orig = pos;
    while (pos < size && is_white(cmd[pos]))
        pos++;
    if (pos >= size)
    {
        pos = orig;
        return "";
    }
    if (cmd[pos] != '"' && cmd[pos] != '\'')
    {
        if (!allow_unquoted)
        {
            pos = orig;
            return "";
        }
        auto pos2 = pos;
        while (pos2 < size && !is_white(cmd[pos2]))
            pos2++;
        auto key = std::string(cmd+pos, pos2-pos);
        pos = pos2;
        return key;
    }
    char quot = cmd[pos];
    pos++;
    std::string key;
    while (true)
    {
        auto pos2 = pos;
        while (pos2 < size && cmd[pos2] != '\\' && cmd[pos2] != quot)
            pos2++;
        if (pos2 >= size || pos2 == size-1 && cmd[pos2] == '\\')
        {
            // Unfinished string literal
            pos = orig;
            return "";
        }
        if (pos2 > pos)
            key += std::string(cmd+pos, pos2-pos);
        pos = pos2;
        if (cmd[pos] == quot)
        {
            pos++;
            break;
        }
        else /* if (cmd[pos] == '\\') */
        {
            key += cmd[++pos];
            pos++;
        }
    }
    return key;
}

std::string auto_addslashes(const std::string & str, const char *toescape)
{
    auto pos = str.find_first_of(toescape);
    if (pos == std::string::npos)
        return str;
    return addslashes(str, toescape);
}

std::string addslashes(const std::string & str, const char *toescape)
{
    std::string res = "\"";
    auto pos = 0;
    while (pos < str.size())
    {
        auto pos2 = str.find_first_of(toescape, pos);
        if (pos2 == std::string::npos)
            return res + str.substr(pos) + "\"";
        res += str.substr(pos, pos2-pos)+"\\"+str[pos2];
        pos = pos2+1;
    }
    return res+"\"";
}

std::string realpath_str(std::string path, bool nofail)
{
    char *p = realpath((char*)path.c_str(), NULL);
    if (!p)
    {
        fprintf(stderr, "Failed to resolve %s: %s\n", path.c_str(), strerror(errno));
        return nofail ? path : "";
    }
    std::string rp(p);
    free(p);
    return rp;
}

std::string strprintf(const char *fmt, ...)
{
    va_list ap;
    va_start(ap, fmt);
    va_list ap2;
    va_copy(ap2, ap);
    int len = vsnprintf(NULL, 0, fmt, ap);
    va_end(ap);
    std::string result(len, '\0');
    vsnprintf(&result[0], len + 1, fmt, ap2);
    va_end(ap2);
    return result;
}

std::string format_datetime(uint64_t unixtime)
{
    char buf[128];
    time_t ut = (time_t)unixtime;
    tm lt;
    localtime_r(&ut, &lt);
    int len = strftime(buf, 128, "%Y-%m-%d %H:%M:%S", &lt);
    return std::string(buf, len);
}

// 检查已读回的元数据超级块或 KV 数据块是否仍全为零。
bool is_zero(void *buf, size_t size)
{
    // 用字节偏移统一记录整字检查和尾部检查的进度。
    size_t i = 0;
    // 剩余范围足够容纳八字节时按 64 位整字读取。
    while (i+8 <= size)
    {
        // 任意一位非零就可以排除整块为空的情况。
        if (*(uint64_t*)((uint8_t*)buf + i))
            // 立即让调用者转入已有数据的处理路径。
            return false;
        // 越过已确认全零的八个字节。
        i += 8;
    }
    // 对不足八字节的尾部逐字节检查，避免读取指定范围之外的数据。
    while (i < size)
    {
        // 尾部出现非零字节同样不能按空块处理。
        if (*((uint8_t*)buf + i))
            return false;
        // 当前字节为零，继续检查尚未覆盖的尾部。
        i++;
    }
    // 全部指定字节均为零，长度为零时也会走到这里。
    return true;
}

bool memcheck(uint8_t *buf, uint8_t byte, size_t len)
{
    for (size_t i = 0; i < len; i++)
        if (buf[i] != byte)
            return false;
    return true;
}

// 将单个十六进制字符还原为半字节，非法字符的返回值由调用场景指定。
static uint8_t fromhexchar(char h, uint8_t def)
{
    // 小写字母依次对应十进制的 10 到 15。
    if (h >= 'a' && h <= 'f')
        return h-'a'+10;
    // 大写字母与相应的小写字母使用相同数值。
    else if (h >= 'A' && h <= 'F')
        return h-'A'+10;
    // 数字字符直接按与字符 0 的距离取值。
    else if (h >= '0' && h <= '9')
        return h-'0';
    // URI 解码传零作为替代值，字节串解码传 16 标记无效输入。
    return def;
}

// 对已拆分的查询参数名或参数值逐字节执行 URL 解码。
std::string urldecode(const std::string & orig)
{
    // 按原始字节数定位百分号后的两个十六进制字符。
    size_t len = orig.size();
    std::string res;
    // 解码后的文本不会比原文更长，按输入长度预留结果空间。
    res.reserve(len);
    // 普通字符每轮消费一个字节，百分号转义会额外跳过两个字符。
    for (size_t i = 0; i < len; i++)
    {
        // 查询串中的加号按空格解释。
        if (orig[i] == '+')
            res.push_back(' ');
        // 用末尾两位的余量判断百分号转义，长度仅为一时无符号减法会回绕。
        else if (orig[i] == '%' && i < len-2)
        {
            // 高低半字节合成一个输出字节，非法十六进制位按零代入。
            res.push_back(fromhexchar(orig[i+1], 0)*16 + fromhexchar(orig[i+2], 0));
            // 两个编码字符已被消费，下一轮从转义序列之后开始。
            i += 2;
        }
        else
            // 未进入转义分支的字符按原字节保留。
            res.push_back(orig[i]);
    }
    // 返回解码后的键或值，重复键由查询参数解析器统一归并。
    return res;
}

// 在目标缓冲区容量内逐对解码十六进制文本，遇到非法字符保留已写前缀。
size_t fromhexstr(const char *from, size_t from_len, uint8_t *to, size_t to_len)
{
    // 两个输入字符才能组成一个字节，输出上限不能超过完整字符对数。
    if (to_len > from_len/2)
        // 整数除法舍去孤立的末尾字符，避免读取不完整的字符对。
        to_len = from_len/2;
    // i 同时表示下一个输出位置和已经成功写入的字节数。
    size_t i = 0;
    // 每轮消费两个字符，直到输入字符对或输出容量用尽。
    while (i < to_len)
    {
        // 首字符给出高四位，用超出半字节范围的 16 表示非法字符。
        uint8_t x = fromhexchar(from[2*i], 16);
        // 次字符给出低四位，沿用相同的错误标记。
        uint8_t y = fromhexchar(from[2*i+1], 16);
        // 任一半字节无效时停止，不向当前输出位置写入残缺字节。
        if (x == 16 || y == 16)
            break;
        // 将高四位左移后合入低四位，按输入顺序写入目标区。
        to[i] = x*16 + y;
        // 只有完整字节写入后才增加成功计数。
        i++;
    }
    // 返回实际写入量，调用者可据此识别短输入或提前终止。
    return i;
}

// 为 inode 缓存等持有字符串的调用者提供按目标字节容量解码的入口。
size_t fromhexstr(const std::string & from, size_t bytes, uint8_t *to)
{
    // 分别传入原文字符数和目标字节数，复用同一套边界检查。
    return fromhexstr(from.data(), from.size(), to, bytes);
}

// 将二进制配置材料转换为小写十六进制文本，供镜像配置保存。
std::string tohexstr(const uint8_t *from, size_t bytes)
{
    std::string res;
    // 每个字节固定占两个字符，零值字节也保留完整宽度。
    res.resize(bytes*2);
    // 依次展开输入字节，保持与解码器一致的字节顺序。
    for (size_t i = 0; i < bytes; i++)
    {
        // 取高四位作为这一对字符中的第一位。
        uint8_t x = from[i] / 16;
        // 取低四位作为第二位。
        uint8_t y = from[i] % 16;
        // 高位用数字或小写 a 到 f 表示。
        res[2*i] = (x < 10 ? '0' : 'a'-10) + x;
        // 低位紧随高位写入，保留每个字节的两位边界。
        res[2*i+1] = (y < 10 ? '0' : 'a'-10) + y;
    }
    return res;
}

// 在加载 inode 或 Vault 配置时检查十六进制文本能否按完整字节解码。
bool ishexstr(const std::string & str)
{
    // 奇数个字符会留下无法配对的半字节。
    if (str.size() % 2)
        return false;
    // 校验整段文本，避免只确认可解码的前缀。
    for (auto & c: str)
    {
        // 每个字符都必须属于十进制数字或大小写十六进制字母。
        if ((c < '0' || c > '9') &&
            (c < 'a' || c > 'f') &&
            (c < 'A' || c > 'F'))
            // 出现分隔符、空白或其他非法字符时立即拒绝。
            return false;
    }
    // 空串也满足配对和字符条件，密钥长度及非空要求由上层检查。
    return true;
}
