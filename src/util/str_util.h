// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#pragma once
#include <stdint.h>
#include <string>
#include <vector>

#define is_white(a) ((a) == ' ' || (a) == '\t' || (a) == '\r' || (a) == '\n')

#pragma GCC visibility push(default)

// 把原始字节编码成带标准填充的 Base64 文本，供 etcd 等接口传输。
std::string base64_encode(const std::string &in);
// 返回首个表外字符之前能还原的完整字节，不单独报告格式错误。
std::string base64_decode(const std::string &in);
// 将可带 K、M、G、T 后缀的整数换算为字节，传入 ok 可区分合法零和失败。
uint64_t parse_size(std::string size_str, bool *ok = NULL);
std::string strtoupper(const std::string & in);
// 返回逐字节转小写的副本，供 HTTP 头名和协议标记比较。
std::string strtolower(const std::string & in);
std::string trim(const std::string & in, const char *rm_chars = " \n\r\t");
// 从左到右替换互不重叠的匹配项，调用者需提供非空查找串。
std::string str_replace(const std::string & in, const std::string & needle, const std::string & replacement);
// 按指定进制解析整个无符号整数文本，默认自动识别进制，失败返回零。
uint64_t stoull_full(const std::string & str, int base = 0);
std::string format_size(uint64_t size, bool nobytes = false, bool nospace = false);
void print_help(const char *help_text, std::string exe_name, std::string cmd, bool all);
// 将整数时间间隔换算成秒，m 表示分钟，M 表示固定 30 天，可用 ok 检查结果。
uint64_t parse_time(std::string time_str, bool *ok = NULL);
// 从当前偏移读到文件末尾或不可重试的错误，描述符仍由调用者关闭。
std::string read_all_fd(int fd);
// 按路径读取文件并关闭描述符，allow_enoent 仅抑制文件不存在时的报错。
std::string read_file(std::string file, bool allow_enoent = false);
int write_file(const std::string & file, const std::string & data);
std::pair<std::vector<std::string>, int> readdir_list(const std::string & dirname);
std::string str_repeat(const std::string & str, int times);
size_t utf8_length(const std::string & s);
size_t utf8_length(const char *s);
// 按非空分隔串拆分配置，trim 开启时去掉各段首尾空白并略过空段。
std::vector<std::string> explode(const std::string & sep, const std::string & value, bool trim);
std::string scan_escaped(const char *cmd, size_t size, size_t & pos, bool allow_unquoted = true);
std::string scan_escaped(const std::string & cmd, size_t & pos, bool allow_unquoted = true);
std::string auto_addslashes(const std::string & str, const char *toescape = "\\\"");
std::string addslashes(const std::string & str, const char *toescape = "\\\"");
std::string realpath_str(std::string path, bool nofail = true);
std::string strprintf(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
std::string format_datetime(uint64_t unixtime);
// 检查调用者提供的 size 个字节是否全部为零，不修改缓冲区。
bool is_zero(void *buf, size_t size);
bool memcheck(uint8_t *buf, uint8_t byte, size_t len);
// 解码查询参数中的加号和百分号转义，返回还原后的字节串。
std::string urldecode(const std::string & orig);
// 在输入字符数和输出字节容量限制内解码十六进制，返回实际写入的字节数。
size_t fromhexstr(const char *from, size_t from_len, uint8_t *to, size_t to_len);
// 从字符串开头解码至多 bytes 个字节，调用者负责提供目标缓冲区。
size_t fromhexstr(const std::string & from, size_t bytes, uint8_t *to);
// 把每个输入字节展开成两个小写十六进制字符，保留前导零。
std::string tohexstr(const uint8_t *from, size_t bytes);
// 检查字符能否两两组成十六进制字节，业务所需的固定长度须另行检查。
bool ishexstr(const std::string & str);

#pragma GCC visibility pop
