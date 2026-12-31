// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include <ctype.h>
#include "cli.h"
#include "cluster_client.h"
#include "str_util.h"

#include <algorithm>

// Safely allocate an OSD number
// 一次分号请求跨多轮事务保留候选编号，直到占位成功或通信失败。
struct alloc_osd_t
{
    // 借用命令上下文提交事务并读取回调保存的响应。
    cli_tool_t *parent;

    // OSD 编号从 1 开始，冲突后再根据统计键选择下一候选。
    uint64_t new_id = 1;

    // 0 发起首次尝试，1 等待占位结果，100 交回结果。
    int state = 0;
    // 保存成功取得的编号或底层事务错误，供外层闭包取走。
    cli_result_t result;

    // 只有进入终态后，调用者才能释放这次分号请求。
    bool is_done()
    {
        return state == 100;
    }

    // 用统计键是否存在决定能否占用编号，冲突时利用同一事务返回的键重新选号。
    void loop()
    {
        // 已提交过占位事务时直接检查回包，避免重复发起同一轮请求。
        if (state == 1)
            goto resume_1;
        // 每轮只争取一个编号，选出空位后仍需重新比较才能确认归属。
        do
        {
            // 将检查和占位放入同一事务，避免并发申请者同时领到同一编号。
            parent->etcd_txn(json11::Json::object {
                { "compare", json11::Json::array {
                    json11::Json::object {
                        // 候选统计键的版本为零才允许创建，已有空对象也算占用。
                        { "target", "VERSION" },
                        { "version", 0 },
                        { "key", base64_encode(
                            parent->cli->st_cli->etcd_prefix+"/osd/stats/"+std::to_string(new_id)
                        ) },
                    },
                } },
                // 比较通过才写入与候选编号对应的统计键。
                { "success", json11::Json::array {
                    json11::Json::object {
                        { "request_put", json11::Json::object {
                            { "key", base64_encode(
                                parent->cli->st_cli->etcd_prefix+"/osd/stats/"+std::to_string(new_id)
                            ) },
                            // 空对象先占住编号，实际容量和在线状态由后续上报提供。
                            { "value", base64_encode("{}") },
                        } },
                    },
                } },
                // 编号已占用时，直接在失败分支取回整个统计目录的键。
                { "failure", json11::Json::array {
                    json11::Json::object {
                        { "request_range", json11::Json::object {
                            // 以 stats0 为不含的上界，使范围覆盖 stats/ 下的所有编号。
                            { "key", base64_encode(parent->cli->st_cli->etcd_prefix+"/osd/stats/") },
                            { "range_end", base64_encode(parent->cli->st_cli->etcd_prefix+"/osd/stats0") },
                            // 选号只依赖键名，省去每个 OSD 的统计内容。
                            { "keys_only", true },
                        } },
                    },
                } },
            });
        resume_1:
            // 先记住回包处理位置，再把执行权交还事件循环。
            state = 1;
            // 事务回调尚未更新共享响应时不能判断是否占位成功。
            if (parent->waiting > 0)
                return;
            // 通信出错时无法据此判断编号冲突，直接将错误交回调用者。
            if (parent->etcd_err.err)
            {
                result = parent->etcd_err;
                state = 100;
                return;
            }
            // 只有比较失败的响应才带有可供重新选号的范围查询结果。
            if (!parent->etcd_result["succeeded"].bool_value())
            {
                // 每次冲突都按本轮返回的键重建已占用编号表。
                std::vector<osd_num_t> used;
                // 从统计键后缀解析非零编号，跳过无法按编号解释的键。
                parent->iterate_kvs_1(parent->etcd_result["responses"][0]["response_range"]["kvs"], "/osd/stats/", [&](uint64_t cur_osd, json11::Json value)
                {
                    // 即使统计内容尚为空，占位键对应的编号也要计入。
                    used.push_back(cur_osd);
                });
                // 按数值排序，避免键名字典序把 10 排在 2 前面。
                std::sort(used.begin(), used.end());
                // 这里依赖冲突查询至少返回一个有效编号，正整数互异时最大值等于数量说明没有空洞。
                if (used[used.size()-1] == used.size())
                {
                    // 已用编号连续时尝试紧接末尾的编号。
                    new_id = used.size()+1;
                }
                else
                {
                    // 以首项为连续段起点，右边界初始放在数组末尾之后。
                    int s = 0, e = used.size();
                    // 将连续编号段与出现缺口的区间缩到相邻边界。
                    while (e > s+1)
                    {
                        // 中点下标从零计数，对应的连续编号应比下标大一。
                        int c = (s+e)/2;
                        // 中点仍与连续序列相符时向右找，否则把缺口限制在左侧。
                        if (used[c] == c+1)
                            s = c;
                        else
                            e = c;
                    }
                    // 取右边界前一个已用编号的后继，再交给事务验证。
                    new_id = used[e-1]+1;
                }
            }
        // 即使别的申请者抢先占用了新候选，也会按新响应继续选号。
        } while (!parent->etcd_result["succeeded"].bool_value());
        // 走到这里已经收到占位成功的事务应答。
        state = 100;
        // 同一编号分别提供给文本输出和需要数值的 JSON 调用者。
        result = (cli_result_t){
            .text = std::to_string(new_id),
            .data = json11::Json(new_id),
        };
    }
};

// 为 alloc-osd 创建可由事件循环反复推进的分号动作。
std::function<bool(cli_result_t &)> cli_tool_t::start_alloc_osd(json11::Json cfg)
{
    // 让候选编号和恢复位置在启动函数返回后继续存活。
    auto alloc_osd = new alloc_osd_t();
    // 后续事务共用当前命令的客户端和等待计数。
    alloc_osd->parent = this;
    // 闭包持有这次申请，直至能向轮询器交付最终结果。
    return [alloc_osd](cli_result_t & result)
    {
        // 首次调用尝试编号 1，后续调用从事务等待点继续。
        alloc_osd->loop();
        // 占位成功和通信失败都要先取出结果再释放申请对象。
        if (alloc_osd->is_done())
        {
            result = alloc_osd->result;
            delete alloc_osd;
            // 通知轮询器停止调用已释放对象对应的闭包。
            return true;
        }
        // 保留候选和状态，等待事务回调唤醒下一轮。
        return false;
    };
}
