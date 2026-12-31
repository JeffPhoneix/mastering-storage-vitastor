// Copyright (c) Vitaliy Filippov, 2024
// License: VNPL-1.1 (see README.md for details)

#include "cli_pool_cfg.h"
#include "etcd_state_client.h"
#include "str_util.h"

// 把建池参数或改池增量整理成完整配置，遇到首个不合法条件就返回原因。
std::string validate_pool_config(json11::Json::object & new_cfg, json11::Json old_cfg,
    uint64_t global_block_size, uint64_t global_bitmap_granularity, bool force)
{
    // short option names
    // 短选项 count 指定池内 PG 总数，同时给出长选项时以短选项为准。
    if (new_cfg.find("count") != new_cfg.end())
    {
        // 后续校验和池表统一使用 pg_count。
        new_cfg["pg_count"] = new_cfg["count"];
        // 删除别名，避免把命令行拼法写入池表。
        new_cfg.erase("count");
    }
    // size 表示每个 PG 的成员数，先展开以便识别与 ec 的冲突。
    if (new_cfg.find("size") != new_cfg.end())
    {
        // 复制池以此表示副本数，编码池以此表示数据片与校验片总数。
        new_cfg["pg_size"] = new_cfg["size"];
        // 只保留统一的宽度字段。
        new_cfg.erase("size");
    }

    // --ec shortcut
    // ec 简写同时决定编码方案、总宽度和校验片数。
    if (new_cfg.find("ec") != new_cfg.end())
    {
        // 三个派生字段中只要另给了一个，就无法唯一确定采用哪组参数。
        if (new_cfg.find("scheme") != new_cfg.end() ||
            new_cfg.find("pg_size") != new_cfg.end() ||
            new_cfg.find("parity_chunks") != new_cfg.end())
        {
            // 在覆盖显式参数前拒绝混用两种写法。
            return "--ec can't be used with --pg_size, --parity_chunks or --scheme";
        }
        // pg_size = N+K
        // parity_chunks = K
        // 分别接收每条带的数据片数 N 和校验片数 K。
        uint64_t data_chunks = 0, parity_chunks = 0;
        // 留一个字符接收第二个数字后的多余内容。
        char null_byte = 0;
        // 完整的 N+K 应仅匹配两个数字，若还有尾字符则会匹配第三项。
        int ret = sscanf(new_cfg["ec"].string_value().c_str(), "%ju+%ju%c", &data_chunks, &parity_chunks, &null_byte);
        // 数据片或校验片为零也不能构成这里要求的 EC 布局。
        if (ret != 2 || !data_chunks || !parity_chunks)
        {
            return "--ec should be <N>+<K> format (<N>, <K> - numbers)";
        }
        // 展开成功后去掉仅供命令行使用的组合字段。
        new_cfg.erase("ec");
        // 指定 EC 以便后续按可变校验片数校验。
        new_cfg["scheme"] = "ec";
        // 放置时数据片和校验片各占一个成员位置。
        new_cfg["pg_size"] = data_chunks+parity_chunks;
        // 单独保留 K，后续从总宽度扣除它即可得到数据片数。
        new_cfg["parity_chunks"] = parity_chunks;
    }

    // 未取得非空方案名时，先补齐计算默认最小成员数所需的方案。
    if (new_cfg["scheme"].string_value() == "")
    {
        // Default scheme
        // 新池默认采用复制，已有池沿用原方案。
        new_cfg["scheme"] = old_cfg.is_null() ? "replicated" : old_cfg["scheme"];
    }
    // 未显式指定下限时，仅创建新池或本次给出宽度才重新计算。
    if (new_cfg.find("pg_minsize") == new_cfg.end() && (old_cfg.is_null() || new_cfg.find("pg_size") != new_cfg.end()))
    {
        // Default pg_minsize
        // 复制池的最小成员数直接取决于副本总数。
        if (new_cfg["scheme"] == "replicated")
        {
            // pg_minsize = (N+K > 2) ? 2 : 1
            // 三副本及以上默认至少保留两个成员，更小的池允许只剩一个。
            new_cfg["pg_minsize"] = new_cfg["pg_size"].uint64_value() > 2 ? 2 : 1;
        }
        else // ec or xor
        {
            // pg_minsize = (K > 1) ? N + 1 : N
            // 按当前输入扣除校验片，多于一片校验时再留一片余量，此时尚未合并旧配置。
            new_cfg["pg_minsize"] = new_cfg["pg_size"].uint64_value() - new_cfg["parity_chunks"].uint64_value() +
                (new_cfg["parity_chunks"].uint64_value() > 1 ? 1 : 0);
        }
    }

    // Check integer values and unknown keys
    // 逐项转换本次输入，删除不属于池配置的选项时由分支自行推进迭代器。
    for (auto kv_it = new_cfg.begin(); kv_it != new_cfg.end(); )
    {
        // 用字段名选择数值、容量、文本或放置规则的解析方式。
        auto & key = kv_it->first;
        // 直接改写候选对象中的值，后续合并保留转换结果。
        auto & value = kv_it->second;
        // PG 各类计数和候选组合上限都以无符号整数保存。
        if (key == "pg_size" || key == "parity_chunks" || key == "pg_minsize" ||
            key == "pg_count" || key == "max_osd_combinations")
        {
            // 数值转整数后必须相等，字符串转出零时只接受字面值 0。
            if (value.is_number() && value.uint64_value() != value.number_value() ||
                value.is_string() && !value.uint64_value() && value.string_value() != "0")
            {
                // 指明出错的计数字段，避免把转换失败当作缺省值。
                return key+" must be a non-negative integer";
            }
            // 将命令行数字文本转成池表中的 JSON 数字。
            value = value.uint64_value();
        }
        // 数据块、位图粒度和 PG 条带大小统一按字节处理。
        else if (key == "block_size" || key == "bitmap_granularity" || key == "pg_stripe_size")
        {
            // 文本交给容量解析器展开单位，数值直接作为字节数。
            uint64_t sz = value.is_string() ? parse_size(value.string_value()) : value.uint64_value();
            // 显式容量为零或解析失败都不允许退回全局默认值。
            if (!sz)
            {
                return key+" must be an integer with or without size suffix (K/M/G/T)";
            }
            // 保存展开后的字节数，供布局比较和整除检查使用。
            value = sz;
        }
        // 名称、策略和应用标识等保留文本形式，具体取值在合并后再检查。
        else if (key == "name" || key == "scheme" || key == "immediate_commit" ||
            key == "failure_domain" || key == "root_node" || key == "scrub_interval" || key == "used_for_app" ||
            key == "used_for_fs" || key == "raw_placement" || key == "local_reads" || key == "creator_group")
        {
            // 拒绝把数字或对象隐式当成池名、层级或策略名称。
            if (!value.is_string())
            {
                return key+" must be a string";
            }
        }
        // 每个放置层级对应一条描述各 PG 成员位置的规则。
        else if (key == "level_placement")
        {
            // level=rule, level=rule, ...
            // 已经是对象的规则留给后面的逐层检查，其余输入先展开。
            if (!value.is_object())
            {
                // 除空值外，简写规则只能由字符串提供。
                if (!value.is_null() && !value.is_string())
                {
                    return key+" must be a string";
                }
                // 以层级名为键汇总本次给出的放置规则。
                json11::Json::object obj;
                // 按逗号拆出各层规则，去掉两端空白和空项。
                for (auto & item: explode(",", value.string_value(), true))
                {
                    // 从单项中分离层级名称与成员位置规则。
                    auto pair = explode("=", item, true);
                    // 拆分后必须恰有两个非空部分才可组成映射。
                    if (pair.size() != 2)
                    {
                        return "--level_placement must be <level>=<rule>[,<level>=<rule>...], but it is "+value.string_value();
                    }
                    // 同一层级重复出现时由后面的规则覆盖前面的规则。
                    obj[pair[0]] = pair[1];
                }
                // empty value = remove the rules; null keeps the old ones from being merged back
                // 空规则暂存为 null，使旧配置合并时仍能识别显式清除请求。
                value = obj.size() ? json11::Json(obj) : json11::Json();
            }
        }
        // OSD 准入标签和主副本偏好标签共用列表写法。
        else if (key == "osd_tags" || key == "primary_affinity_tags")
        {
            // 只展开文本输入，已传入的数组保持原样。
            if (value.is_string())
            {
                // 将逗号分隔的标签整理成供后续逐项匹配的数组。
                value = explode(",", value.string_value(), true);
            }
        }
        else
        {
            // Unknown parameter
            // 丢弃本次输入中的未知键，包括已由调用者另存的命令控制选项。
            new_cfg.erase(kv_it++);
            // 删除时已经移到下一项，跳过循环末尾的再次递增。
            continue;
        }
        // 当前字段保留在配置中，继续检查下一个输入键。
        kv_it++;
    }

    // Merge with the old config
    // 修改池时以旧配置补齐增量，创建时没有可继承的字段。
    if (!old_cfg.is_null())
    {
        // 遍历旧池的全部属性，连同本次未识别但原本存在的字段一起考虑。
        for (auto & kv: old_cfg.object_items())
        {
            // 只看键是否存在，显式 null 也能阻止旧值回填。
            if (new_cfg.find(kv.first) == new_cfg.end())
            {
                // 保留本次没有指定或重新推导的旧属性。
                new_cfg[kv.first] = kv.second;
            }
        }
    }

    // Check after merging
    // 这里只给方案名恰为 ec 的池保留可配置的校验片数。
    if (new_cfg["scheme"] != "ec")
    {
        // 清除其他方案可能从输入或旧配置带来的校验片字段。
        new_cfg.erase("parity_chunks");
    }
    // 空应用名表示取消当前应用标记。
    if (new_cfg.find("used_for_app") != new_cfg.end() && new_cfg["used_for_app"].string_value() == "")
    {
        // 去掉空标记，使后续能够识别仍存在的旧文件系统字段。
        new_cfg.erase("used_for_app");
    }
    // 仅在没有通用应用标识时转换旧版文件系统用途。
    if (new_cfg.find("used_for_app") == new_cfg.end() && new_cfg.find("used_for_fs") != new_cfg.end())
    {
        // 用 fs 前缀标明文件系统类型，后缀保留原文件系统名称。
        new_cfg["used_for_app"] = "fs:"+new_cfg["used_for_fs"].string_value();
        // 完成迁移后移除旧字段，避免重复表达同一用途。
        new_cfg.erase("used_for_fs");
    }
    // 指定从主副本读取等价于取消其他本地读策略。
    if (new_cfg.find("local_reads") != new_cfg.end() && new_cfg["local_reads"].string_value() == "primary")
    {
        // 省略默认策略，让后续读取者按主副本方式处理。
        new_cfg.erase("local_reads");
    }
    // 旧字段已合并完毕，此时可以落实清除分层规则的请求。
    if (new_cfg.find("level_placement") != new_cfg.end() && new_cfg["level_placement"].is_null())
    {
        // 删除暂时阻止旧规则回填的空值标记。
        new_cfg.erase("level_placement");
    }

    // Prevent autovivification of object keys. Now we don't modify the config, we just check it
    // 用只读 JSON 视图检查可选键，避免查询缺失字段时给待写对象补入 null。
    json11::Json cfg = new_cfg;

    // Validate changes
    // 仅非强制修改需要与旧布局逐项比较，后面的基础取值检查始终执行。
    if (!old_cfg.is_null() && !force)
    {
        // 已有数据按原方案编码，直接替换方案会改变数据解释方式。
        if (old_cfg["scheme"] != cfg["scheme"])
        {
            // 拒绝未经强制确认的编码方案变更。
            return "Changing scheme for an existing pool will lead to data loss. Use --force to proceed";
        }
        // 将旧方案名称解析成枚举，区分可调副本数和受限的数据片布局。
        auto old_scheme = etcd_state_client_t::parse_scheme(old_cfg["scheme"].string_value());
        // EC 允许总宽度随校验片数变化，但必须保留原数据片数。
        if (old_scheme == POOL_SCHEME_EC)
        {
            // 原条带的数据片数等于旧宽度减去旧校验片数。
            uint64_t old_data_chunks = old_cfg["pg_size"].uint64_value() - old_cfg["parity_chunks"].uint64_value();
            // 用合并后的宽度与校验片数计算候选数据布局。
            uint64_t new_data_chunks = cfg["pg_size"].uint64_value() - cfg["parity_chunks"].uint64_value();
            // 两者不同意味着已有条带的数据分片方式会改变。
            if (old_data_chunks != new_data_chunks)
            {
                return "Changing EC data chunk count for an existing pool will lead to data loss. Use --force to proceed";
            }
        }
        // 排除 EC 和复制方案后，按固定一片校验的 XOR 布局检查。
        else if (old_scheme != POOL_SCHEME_REPLICATED)
        {
            // XOR 的总宽度一旦改变，数据片数也随之改变。
            if (old_cfg["pg_size"].uint64_value() != cfg["pg_size"].uint64_value())
            {
                return "Changing XOR data chunk count for an existing pool will lead to data loss. Use --force to proceed";
            }
        }
        // 直接比较新旧配置字段，块格式或提交要求变化可能使已有 OSD 无法组成完整 PG。
        if (old_cfg["block_size"] != cfg["block_size"] ||
            old_cfg["bitmap_granularity"] != cfg["bitmap_granularity"] ||
            old_cfg["immediate_commit"] != cfg["immediate_commit"])
        {
            // 未显式强制时阻止这种可能造成 PG 不完整的修改。
            return "Changing block_size, bitmap_granularity or immediate_commit"
                " for an existing pool will lead to incomplete PGs. Use --force to proceed";
        }
        // 条带大小参与数据定位，普通修改不能改变旧数据对应的布局。
        if (old_cfg["pg_stripe_size"] != cfg["pg_stripe_size"])
        {
            return "Changing pg_stripe_size for an existing pool will lead to data loss. Use --force to proceed";
        }
    }

    // Validate values
    // 合并后仍无名称就无法按名称识别该池。
    if (cfg["name"].string_value() == "")
    {
        return "Non-empty pool name is required";
    }

    // scheme
    // 复用状态客户端的方案解析器，使宽度检查按相同枚举分支执行。
    auto scheme = etcd_state_client_t::parse_scheme(cfg["scheme"].string_value());
    // 解析器返回零表示没有对应的池方案。
    if (!scheme)
    {
        return "Scheme must be one of \"replicated\", \"ec\" or \"xor\"";
    }

    // pg_size
    // 取每个 PG 的总成员数作为放置规则和最小成员数的共同上限。
    auto pg_size = cfg["pg_size"].uint64_value();
    // 缺少宽度或宽度为零时无法安排任何成员。
    if (!pg_size)
    {
        return "Non-zero PG size is required";
    }
    // EC 和 XOR 至少要容纳两片数据与一片校验。
    if (scheme != POOL_SCHEME_REPLICATED && pg_size < 3)
    {
        return "PG size can't be smaller than 3 for EC/XOR pools";
    }
    // same limit as in etcd_state_client.cpp and mon/pool_config.js
    // 拒绝超过状态客户端和监视器共同支持的 64 个成员。
    if (pg_size > 64)
    {
        return "PG size can't be greater than 64";
    }

    // PG rules
    // 只对保留下来的分层规则检查逐成员约束。
    if (!cfg["level_placement"].is_null())
    {
        // 每个层级都必须覆盖整个 PG，不能只描述部分成员。
        for (auto & lr: cfg["level_placement"].object_items())
        {
            // 当前层的规则长度单独计数，不与其他层累加。
            int len = 0;
            // 数组写法以一个元素表示一个成员位置。
            if (lr.second.is_array())
            {
                // 逐个检查位置标识，避免嵌套结构进入放置计算。
                for (auto & lri: lr.second.array_items())
                {
                    // 位置标识只接受字符串或数字。
                    if (!lri.is_string() && !lri.is_number())
                    {
                        return "--level_placement contains an array with non-scalar value: "+lri.dump();
                    }
                }
                // 数组中的位置数直接由元素个数给出。
                len = lr.second.array_items().size();
            }
            // 非数组规则只允许使用紧凑字符串。
            else if (!lr.second.is_string())
            {
                return "--level_placement contains a non-array and non-string value: "+lr.second.dump();
            }
            else
            {
                // 字符串写法按字节数计长，多字节字符会占多个位置。
                len = lr.second.string_value().size();
            }
            // 每层位置数都必须与展开后的 PG 总宽度完全一致。
            if (len != pg_size)
            {
                return "values in --level_placement should be exactly pg_size ("+std::to_string(pg_size)+") long";
            }
        }
    }

    // parity_chunks
    // XOR 固定使用一片校验，复制池不进入后面的数据片下限判断。
    uint64_t parity_chunks = 1;
    // EC 需要从池配置读取可变的校验片数。
    if (scheme == POOL_SCHEME_EC)
    {
        // 取出 K，供数据片数量和最小成员数检查共用。
        parity_chunks = cfg["parity_chunks"].uint64_value();
        // 未给出有效校验片数的 EC 池无法按该方案编码。
        if (!parity_chunks)
        {
            return "Non-zero parity_chunks is required";
        }
        // 校验片最多占总宽度减二，至少留下两片数据。
        if (parity_chunks > pg_size-2)
        {
            return "parity_chunks can't be greater than "+std::to_string(pg_size-2)+" (PG size - 2)";
        }
    }

    // pg_minsize
    // 读取显式指定、默认推导或从旧池继承的最低成员数。
    auto pg_minsize = cfg["pg_minsize"].uint64_value();
    // 最低成员数不能为零。
    if (!pg_minsize)
    {
        return "Non-zero pg_minsize is required";
    }
    // 下限超过总宽度时，即使所有成员到齐也无法满足要求。
    else if (pg_minsize > pg_size)
    {
        return "pg_minsize can't be greater than "+std::to_string(pg_size)+" (PG size)";
    }
    // EC 和 XOR 至少需要与数据片数相等的成员才能恢复条带内容。
    else if (scheme != POOL_SCHEME_REPLICATED && pg_minsize < pg_size-parity_chunks)
    {
        return "pg_minsize can't be smaller than "+std::to_string(pg_size-parity_chunks)+
            " (pg_size - parity_chunks) for XOR/EC pool";
    }

    // pg_count
    // 池必须有正数个 PG，单组的成员宽度不能替代组数。
    if (!cfg["pg_count"].uint64_value())
    {
        return "Non-zero pg_count is required";
    }

    // max_osd_combinations
    // 显式限制放置候选组合数时，至少保留 100 种候选的额度。
    if (!cfg["max_osd_combinations"].is_null() && cfg["max_osd_combinations"].uint64_value() < 100)
    {
        return "max_osd_combinations must be at least 100, but it is "+cfg["max_osd_combinations"].as_string();
    }

    // block_size
    // 先取池级数据块字节数，缺省时稍后采用全局值。
    auto block_size = cfg["block_size"].uint64_value();
    // 显式块大小必须是支持范围内的二次幂。
    if (!cfg["block_size"].is_null() && ((block_size & (block_size-1)) ||
        block_size < MIN_DATA_BLOCK_SIZE || block_size > MAX_DATA_BLOCK_SIZE))
    {
        return "block_size must be a power of two between "+std::to_string(MIN_DATA_BLOCK_SIZE)+
            " and "+std::to_string(MAX_DATA_BLOCK_SIZE)+", but it is "+std::to_string(block_size);
    }
    // 仅为下面的整除检查补全有效块大小，不把全局默认值写入池表。
    block_size = (block_size ? block_size : global_block_size);

    // bitmap_granularity
    // 位图粒度表示每个位覆盖的数据字节数。
    auto bitmap_granularity = cfg["bitmap_granularity"].uint64_value();
    // 显式粒度必须非零并按 512 字节对齐。
    if (!cfg["bitmap_granularity"].is_null() && (!bitmap_granularity || (bitmap_granularity % 512)))
    {
        return "bitmap_granularity must be a multiple of 512, but it is "+std::to_string(bitmap_granularity);
    }
    // 池未指定粒度时，使用调用者提供的全局粒度检查块布局。
    bitmap_granularity = (bitmap_granularity ? bitmap_granularity : global_bitmap_granularity);
    // 一个数据块必须恰好划分为整数个这样的位图单元。
    if (block_size % bitmap_granularity)
    {
        return "bitmap_granularity must divide data block size ("+std::to_string(block_size)+"), but it is "+std::to_string(bitmap_granularity);
    }

    // immediate_commit
    // 用无效枚举作解析失败标记，区分未知策略和合法的 none。
    if (!cfg["immediate_commit"].is_null() && etcd_state_client_t::parse_immediate_commit(cfg["immediate_commit"].string_value(), UINT32_MAX) == UINT32_MAX)
    {
        return "immediate_commit must be one of \"all\", \"small\", or \"none\", but it is "+cfg["immediate_commit"].as_string();
    }

    // scrub_interval
    // 仅在配置了巡检周期时检查时间表达式。
    if (!cfg["scrub_interval"].is_null())
    {
        bool ok;
        // 借助时间解析器验证格式，池表仍保留带单位的原始文本。
        parse_time(cfg["scrub_interval"].string_value(), &ok);
        // 根据解析状态报告错误，避免把合法的零时长与格式错误混淆。
        if (!ok)
        {
            return "scrub_interval must be a time interval (number + unit s/m/h/d/M/y), but it is "+cfg["scrub_interval"].as_string();
        }
    }

    // local_reads
    // 有本地读策略时同时检查名称和编码方案是否支持。
    if (!cfg["local_reads"].is_null())
    {
        // 取出合并后的策略名，空串表示不启用其他读副本选择。
        auto lr = cfg["local_reads"].string_value();
        // 除默认读取外，只识别最近副本和随机副本两种选择方式。
        if (lr != "" && lr != "primary" && lr != "nearest" && lr != "random")
        {
            return "local_reads must be '', 'primary', 'nearest' or 'random', but it is "+cfg["local_reads"].string_value();
        }
        // 只有复制池允许从最近或随机副本读取，EC 和 XOR 均受此限制。
        if (lr != "" && lr != "primary" && scheme != POOL_SCHEME_REPLICATED)
        {
            return "EC pools don't support localized reads, please clear local_reads or set it to 'primary'";
        }
    }

    // 空错误串通知调用者可以继续使用已原地整理的配置。
    return "";
}
