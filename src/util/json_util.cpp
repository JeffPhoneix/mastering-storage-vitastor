// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#include "str_util.h"
#include "json_util.h"

// 把合并后的 JSON 配置转换为块存储构造和重载配置所需的字符串表。
std::map<std::string, std::string> json_to_string_map(const json11::Json::object & config)
{
    // 单独构造块存储配置，保留 OSD 原配置中各项的 JSON 类型。
    std::map<std::string, std::string> bs;
    // 逐项保留原键名，按值的类型选择传给下层的文本。
    for (auto kv: config)
    {
        // 带单位的容量和设备路径等字符串必须保留原文。
        if (kv.second.is_string())
            // 直接取字符串内容，避免 JSON 引号进入下层解析器。
            bs[kv.first] = kv.second.string_value();
        // null 表示此项没有可传递的值，不生成字面量 null。
        else if (!kv.second.is_null())
            // 数字、布尔值和复合值都用 JSON 序列化结果作为配置文本。
            bs[kv.first] = kv.second.dump();
    }
    // 将单位换算和取值范围检查留给各配置项的消费者。
    return bs;
}

// 为 readonly、auto_scrub 等开关识别显式开启的配置值。
bool json_is_true(const json11::Json & val)
{
    // 字符串配置走独立的文本匹配路径。
    if (val.is_string())
        // 逐字匹配，不会先去空白或统一大小写。
        return val == "true" || val == "yes" || val == "1";
    // 其他类型沿用 json11 的布尔取值规则。
    return val.bool_value();
}

// 识别明确关闭的配置，让 run_primary 等选项在未指定时仍可默认开启。
bool json_is_false(const json11::Json & val)
{
    // 字符串只有命中关闭写法时才算显式关闭。
    if (val.is_string())
        // 空串和未识别的文本都不会命中这三个精确值。
        return val.string_value() == "false" || val.string_value() == "no" || val.string_value() == "0";
    // JSON 数字单独比较，避免依赖跨类型的布尔转换。
    if (val.is_number())
        // 仅数值零表示关闭。
        return val.number_value() == 0;
    // 原生布尔值可以直接判断是否为假。
    if (val.is_bool())
        return !val.bool_value();
    // 缺失值、null、对象和数组均不构成显式关闭。
    return false;
}

std::string implode(const std::string & sep, json11::Json array)
{
    if (array.is_number() || array.is_bool() || array.is_string())
    {
        return array.as_string();
    }
    std::string res;
    bool first = true;
    for (auto & item: array.array_items())
    {
        res += (first ? item.as_string() : sep+item.as_string());
        first = false;
    }
    return res;
}

// 把同名查询参数累积到目标字段，首次出现时保留单值类型。
static void json_array_add(json11::Json & to, json11::Json item)
{
    // 新键通过对象下标取得的初始值为 null。
    if (to.is_null())
        // 单次赋值直接保存字符串或裸参数对应的布尔真。
        to = item;
    // 已有多个值时继续沿用原数组的顺序。
    else if (to.is_array())
    {
        // 复制已有数组，取得可追加元素的本地容器。
        auto a = to.array_items();
        // 后出现的同名参数排在已有值之后。
        a.push_back(item);
        // 将扩展后的数组写回调用者持有的配置项。
        to = a;
    }
    // 第二次遇到同一个键时，需要把原单值提升为数组。
    else
    {
        // 先保留第一次传入的值及其原始类型。
        json11::Json::array a = {to};
        // 把第二个值追加到原值之后，允许字符串和布尔值并存。
        a.push_back(item);
        // 用双元素数组替换原字段，供后续重复参数继续追加。
        to = a;
    }
}

// 将 HTTP 控制请求的查询参数转换为命令处理器使用的 JSON 配置。
json11::Json::object parse_uri_params(const std::string & params)
{
    // 以解码后的参数名为键归并本次请求的所有取值。
    json11::Json::object obj;
    // 在解码前按 & 分段并去掉空段，避免把编码后的 & 当成分隔符。
    auto list = explode("&", params, true);
    // 保持查询串的先后顺序，使重复参数的数组顺序可预测。
    for (auto & param: list)
    {
        // 只取首个等号作为边界，后续等号仍属于参数值。
        auto pos = param.find("=");
        // 有等号时即使右侧为空，也按字符串赋值。
        if (pos != std::string::npos)
            // 分别解码键和值，再按解码后的键合并重复参数。
            json_array_add(obj[urldecode(param.substr(0, pos))], urldecode(param.substr(pos+1)));
        else
            // 没有等号的参数作为已开启的布尔开关传入。
            json_array_add(obj[urldecode(param)], true);
    }
    // 返回参数对象，由请求处理器补入命令名并启动对应操作。
    return obj;
}
