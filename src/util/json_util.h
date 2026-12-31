// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#pragma once

#include <map>
#include <string>

#include "json11/json11.hpp"

#pragma GCC visibility push(default)

// 将 OSD 配置交给只接受字符串键值的块存储，省略值为 null 的项。
std::map<std::string, std::string> json_to_string_map(const json11::Json::object & config);
// 判断配置是否开启，字符串只接受 true、yes 和 1 三种写法。
bool json_is_true(const json11::Json & val);
// 判断配置是否明确关闭，便于默认开启的选项区分未指定和关闭。
bool json_is_false(const json11::Json & val);
std::string implode(const std::string & sep, json11::Json array);
// 从不含问号的查询串生成配置对象，重复键按出现顺序保存为数组。
json11::Json::object parse_uri_params(const std::string & params);

#pragma GCC visibility pop
