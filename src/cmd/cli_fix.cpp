// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "cli_fix.h"
#include "cluster_client.h"
#include "pg_states.h"
#include "str_util.h"
#include "json_util.h"

// 一次 fix 命令共用这份状态，逐个查询异常对象、删除指定位置并复查。
struct cli_fix_t
{
    // 保存清除角色位后的对象标识，派发前去重，随后供异步回调按引用访问。
    std::vector<object_id> objects;
    // 指定要删除的分片角色编号，默认 -1 允许匹配任意角色。
    int part = -1;
    // 下一次取对象的下标，已跳过和仍在等待应答的对象都已计入。
    int processed_count = 0;
    // 只允许删除用户点名的 OSD 上的副本，集合同时消除重复编号。
    std::set<osd_num_t> bad_osds;
    // 置真时放宽位置的不一致标志要求，仍要核对 OSD 和分片角色。
    bool no_check = false;

    // 借用发起命令的工具对象访问集群客户端、并发额度和输出选项。
    cli_tool_t *parent = NULL;
    // 0 表示尚未解析参数，1 表示可继续派发，100 表示结果可交回。
    int state = 0;

    // 在创建动作闭包时保留配置，等客户端就绪后再解析。
    json11::Json options;
    // 汇总命令错误码、说明和可选的成功删除记录。
    cli_result_t result;
    // JSON 模式按删除应答到达的顺序收集成功位置。
    json11::Json::array fix_result;
    // 任一对象无法派发或某阶段失败便保留此标记，其他对象仍可继续。
    bool incomplete = false;

    // 告诉动作闭包何时可以取走结果并释放任务。
    bool is_done()
    {
        // 参数校验失败和异步请求全部收尾都能进入终态。
        return state == 100;
    }

    // 按客户端当前掌握的节点状态预查目标，无需在这里建立连接。
    bool is_osd_up(osd_num_t osd_num)
    {
        // 查询集群状态客户端维护的 OSD 状态表。
        auto & peer_states = parent->cli->st_cli->peer_states;
        // 按节点编号查找，避免为未知 OSD 创建空记录。
        auto peer_it = peer_states.find(osd_num);
        // 缺少记录或记录为空都按离线处理，有记录也不能保证后续请求成功。
        return peer_it != peer_states.end() && !peer_it->second.is_null();
    }

    // 将标准输入或命令行里的对象列表解析成可按 PG 路由的对象标识。
    void parse_objects_str(std::string str)
    {
        // 去掉首尾空白，避免前导空格影响 JSON 数组识别。
        str = trim(str);
        // 以左方括号开头时把整段输入作为 JSON 数组解析。
        if (str[0] == '[')
        {
            std::string json_err;
            // 一次解析整份列表，以便区分 JSON 语法错误和单个对象字段错误。
            json11::Json list = json11::Json::parse(str, json_err);
            // 语法错误只报告这份输入，不再回退到文本扫描。
            if (json_err != "")
                fprintf(stderr, "Invalid JSON object list input: %s\n", json_err.c_str());
            else
                // 复用数组输入的逐项校验和角色位清理规则。
                parse_object_list(list);
        }
        // 普通文本允许在多组 inode 与偏移之间使用不同分隔符。
        else
        {
            // 用同一段字符缓冲区把数值转换的结束指针换算为扫描下标。
            const char *s = str.c_str();
            // 两次数值转换都通过此指针返回第一个未消费的字符。
            char *e = NULL;
            // 扫描范围按输入字节数限定，不把字符串末尾的零字符当作内容。
            int len = str.size();
            // 每轮先填 inode，再填去掉角色编号的条带偏移。
            object_id oid;
            // 从上次转换停下的位置继续寻找下一组对象编号。
            for (int p = 0; p < len; p++)
            {
                // 只有数字能开始一个候选 inode，其他字符逐个略过。
                if (isdigit(s[p]))
                {
                    // 保留候选项起点，格式不合要求时可指出原始片段。
                    int p0 = p;
                    // 基数为零时按前缀识别进制，保留 inode 高位中的池编号。
                    oid.inode = strtoull(s+p, &e, 0);
                    // 跳过已经转换的 inode，开始查找偏移分隔符。
                    p = e-s;
                    // 遇到冒号、下一段数字或输入末尾就停止寻找分隔符。
                    while (p < len && !isdigit(s[p]) && s[p] != ':')
                        p++;
                    // 没找到冒号时不能把下一段数字直接当作本对象的偏移。
                    if (s[p] != ':')
                    {
                        fprintf(stderr, "Invalid object ID in input: %s\n", std::string(s+p0, p-p0).c_str());
                        // 放弃当前候选项，保留此前已收集的对象。
                        continue;
                    }
                    // 越过冒号后再寻找条带偏移的起始数字。
                    p++;
                    // 略过非数字字符，直到读到偏移或耗尽输入。
                    while (p < len && !isdigit(s[p]))
                        p++;
                    // 清除偏移低 12 位中的角色编号，若已到末尾则转换得到零偏移。
                    oid.stripe = strtoull(s+p, &e, 0) & ~STRIPE_MASK;
                    // 将外层扫描位置推进到偏移数值之后。
                    p = e-s;
                    // 仅排除零 inode，条带从字节零开始也可以入选。
                    if (oid.inode)
                        // 先收集对象，等全部输入解析完再统一去重。
                        objects.push_back(oid);
                    else
                        fprintf(stderr, "Invalid object ID in input: %s\n", std::string(s+p0, p-p0).c_str());
                }
            }
        }
    }

    // 从 JSON 数组提取对象身份，单项无效时继续读取其他项。
    void parse_object_list(json11::Json list)
    {
        // 每个数组元素独立提供 inode 和 stripe 两个字段。
        for (auto & obj: list.array_items())
        {
            // 构造与文本输入相同的对象键，后续查询按整个条带进行。
            object_id oid = (object_id){
                // 按字符串完整转换带池编号的 inode，转换失败会得到零。
                .inode = stoull_full(obj["inode"].string_value(), 0),
                // 去掉分片角色位，偏移转换失败与显式零偏移在这里不再区分。
                .stripe = stoull_full(obj["stripe"].string_value(), 0) & ~STRIPE_MASK,
            };
            // 只以非零 inode 决定是否接受该项，错误项不会中止整批解析。
            if (oid.inode)
                // 留下规范化的对象标识供后续排序和 PG 定位。
                objects.push_back(oid);
            else
                fprintf(stderr, "Invalid JSON object ID in input: %s, bad or missing \"inode\" field\n", obj.dump().c_str());
        }
    }

    // 确定对象来源、允许删除的节点以及位置筛选条件。
    void parse_options(json11::Json cfg)
    {
        json11::Json object_list;
        // 只有未提供对象列表或显式传入空值时才读取标准输入。
        if (cfg["objects"].is_null())
            // 读完文件描述符 0 的内容，再判断是文本列表还是 JSON 数组。
            parse_objects_str(read_all_fd(0));
        // 字符串选项沿用标准输入的两种格式。
        else if (cfg["objects"].is_string())
            // 直接解析选项内容，不再等待标准输入。
            parse_objects_str(cfg["objects"].string_value());
        else
            // 已经结构化的输入直接取数组元素，避免重复解析 JSON 文本。
            parse_object_list(cfg["objects"].array_items());
        // 将数字、字符串列表或数组提供的目标 OSD 编号逐个取出。
        for (auto osd_num: parse_uint64_list(cfg["bad_osds"]))
            // 同一节点只需预查一次，后续也按集合判断删除权限范围。
            bad_osds.insert(osd_num);
        // 仅显式关闭 check 才允许删除未标记为不一致的位置。
        no_check = json_is_false(cfg["check"]);
        // 未指定数字或字符串形式的 part 时保留不限角色的默认值。
        if (cfg["part"].is_number() || cfg["part"].is_string())
            // 取出要匹配的角色编号，实际筛选时直接与主节点返回的 role 比较。
            part = cfg["part"].uint64_value();
    }

    // 首次进入时校验整批请求，随后由事件循环和操作回调共同推进对象队列。
    void loop()
    {
        // 已开始派发时沿用原有对象向量和进度，避免重读输入或移动回调引用的元素。
        if (state == 1)
            goto resume_1;
        // 回调可能已经完成汇总，外层再次轮询时直接保留终态。
        if (state == 100)
            return;
        // 客户端就绪后首次进入，解析本次命令保存的配置。
        parse_options(options);
        // 输入为空或全部对象都被解析器丢弃时没有可查询的目标。
        if (!objects.size())
        {
            // 将缺少有效对象报告为参数错误，此时尚未请求任何 OSD。
            result = (cli_result_t){ .err = EINVAL, .text = "Object list is not specified" };
            // 允许动作闭包立即取回错误，后续轮询不再尝试读入对象。
            state = 100;
            return;
        }
        // 必须明确给出允许删除副本的 OSD，不能仅凭异常标志选节点。
        if (!bad_osds.size())
        {
            // 目标集合为空时返回 EINVAL，不向集群发送请求。
            result = (cli_result_t){ .err = EINVAL, .text = "OSDs are not specified" };
            // 结束本次命令，避免空集合被当成无匹配的成功结果。
            state = 100;
            return;
        }
        {
            // 收集所有当前不可用的删除目标，便于一次报告完整名单。
            std::string down_osds;
            // 在任何对象开始修改前逐个检查用户指定的 OSD。
            for (auto osd_num: bad_osds)
            {
                // 状态表中缺少有效记录的节点会阻止整批请求启动。
                if (!is_osd_up(osd_num))
                    down_osds += (down_osds == "" ? "" : ", ")+std::to_string(osd_num);
            }
            // 即使其余节点在线，只要一个删除目标离线也不部分启动。
            if (down_osds != "")
            {
                // 用 EAGAIN 提示调用者等目标恢复后重新发起命令。
                result = (cli_result_t){ .err = EAGAIN, .text = "Bad OSD(s) "+down_osds+" are down, can't remove object copies from them" };
                // 本任务不会自行等待节点上线或重试。
                state = 100;
                return;
            }
        }
        // 将相同 inode 和条带偏移合并，避免同一对象并发执行多轮删除。
        remove_duplicates(objects);
        // 准备发送直达指定 OSD 的原始协议请求。
        parent->cli->init_msgr();
    resume_1:
        // 在发出任何请求前标明可续跑，使回调重入时跳过初始化。
        state = 1;
        // 每轮取一个尚未派发的对象，额度用尽时由后续回调接续。
        while (processed_count < objects.size())
        {
            // 按在途对象数限制并发，一个对象派生的多次删除共占一个名额。
            if (parent->waiting >= parent->iodepth*parent->parallel_osds)
            {
                // 暂停前不推进下标，下次仍从这个待处理对象开始。
                return;
            }
            // 先推进取用进度，即使定位失败或回调重入也不会重复领取该对象。
            auto & obj = objects[processed_count++];
            // 从 inode 高 16 位提取池编号，查找该池的条带和 PG 配置。
            auto pool_cfg_it = parent->cli->st_cli->pool_config.find(INODE_POOL(obj.inode));
            // 缺少池配置时无法把对象偏移映射到负责它的 PG。
            if (pool_cfg_it == parent->cli->st_cli->pool_config.end())
            {
                fprintf(stderr, "Object %jx:%jx is from unknown pool\n", obj.inode, obj.stripe);
                // 记下整批未完全成功，保留其他池中对象的处理机会。
                incomplete = true;
                // 该对象还未占用在途名额，直接取下一项。
                continue;
            }
            // 使用同一份池配置计算 PG 编号并查找其当前主节点。
            auto & pool_cfg = pool_cfg_it->second;
            // 将字节偏移换成 PG 条带序号，按实际 PG 数取余后转成从 1 开始的编号。
            pg_num_t pg_num = (obj.stripe/pool_cfg.pg_stripe_size) % pool_cfg.real_pg_count + 1; // like map_to_pg()
            // 在池内查询映射所得 PG 的当前状态。
            auto pg_it = pool_cfg.pg_config.find(pg_num);
            // PG 必须存在、已选出当前主节点且带有活跃标志，才可查询异常位置。
            if (pg_it == pool_cfg.pg_config.end() ||
                !pg_it->second.cur_primary || !(pg_it->second.cur_state & PG_ACTIVE))
            {
                fprintf(
                    stderr, "Object %jx:%jx is from PG %u/%u which is not currently active\n",
                    obj.inode, obj.stripe, pool_cfg_it->first, pg_num
                );
                // 跳过当前不可服务的 PG，并把缺失的修复计入最终错误。
                incomplete = true;
                continue;
            }
            // 保存本次查询选中的主 OSD 编号，删除后的复查仍发给它。
            osd_num_t primary_osd = pg_it->second.cur_primary;
            // PG 报告活跃后还要确认主节点在客户端状态表中有有效记录。
            if (!is_osd_up(primary_osd))
            {
                // Requests to an OSD which is down are never answered
                fprintf(
                    stderr, "Object %jx:%jx is from PG %u/%u whose primary OSD %ju is down\n",
                    obj.inode, obj.stripe, pool_cfg_it->first, pg_num, primary_osd
                );
                // 主节点离线只跳过受影响的对象，其他 PG 仍可继续派发。
                incomplete = true;
                continue;
            }
            // Describe -> Remove some copies -> Scrub again
            // 为当前对象单独分配位置查询请求，由查询回调负责释放。
            osd_op_t *op = new osd_op_t;
            // 未指定对象状态掩码，主节点会从各类异常对象表查找匹配位置。
            op->req = (osd_any_op_t){
                .describe = {
                    .header = {
                        .magic = SECONDARY_OSD_OP_MAGIC,
                        // 向主节点查询各分片所在的 OSD、角色和异常标志。
                        .opcode = OSD_OP_DESCRIBE,
                    },
                    // 查询下界使用带池编号的 inode 和去掉角色位的字节偏移。
                    .min_inode = obj.inode,
                    .min_offset = obj.stripe,
                    // 上界与下界相同，将闭区间限制在这一个对象。
                    .max_inode = obj.inode,
                    .max_offset = obj.stripe,
                },
            };
            // 固定查询时的主节点编号，并借用任务向量中不再移动的对象。
            op->callback = [this, primary_osd, &obj](osd_op_t *op)
            {
                // 返回值是位置条数，负值或总字节数与条数不符时都不能读取结果数组。
                if (op->reply.hdr.retval < 0 || op->reply.describe.result_bytes != op->reply.hdr.retval * sizeof(osd_reply_describe_item_t))
                {
                    fprintf(stderr, "Failed to describe objects on OSD %ju (retval=%jd)\n", primary_osd, op->reply.hdr.retval);
                    // 查询失败时不推测副本所在位置，也不发删除。
                    incomplete = true;
                    // 该对象在查询阶段结束，归还派发前占用的名额。
                    parent->waiting--;
                    // 趁额度已释放继续派发，或在全部完成时汇总结果。
                    loop();
                }
                else
                {
                    // 按已核对的协议条目布局读取查询请求持有的返回缓冲区。
                    osd_reply_describe_item_t *items = (osd_reply_describe_item_t *)op->buf;
                    // 为此对象的所有删除回调分配共享计数，生命周期可超过查询回调。
                    int *rm_count = (int*)malloc_or_die(sizeof(int));
                    // 枚举期间先占一份计数，防止立即完成的删除提前释放计数器。
                    *rm_count = 1; // just in case if anything gets called instantly
                    // 逐个检查主节点报告的位置，同一对象可以命中多个节点或角色。
                    for (int i = 0; i < op->reply.hdr.retval; i++)
                    {
                        // 默认只选带不一致标志的位置，关闭检查也只能选返回列表中的位置。
                        if (((items[i].loc_bad & LOC_INCONSISTENT) || no_check) &&
                            // 即使位置有异常，也必须属于用户明确指定的目标 OSD。
                            bad_osds.find(items[i].osd_num) != bad_osds.end() &&
                            // 指定 part 后只删同编号角色，避免误删同一节点上的其他分片。
                            (part == -1 || items[i].role == part))
                        {
                            // Remove
                            // 复制实际持有该位置的 OSD 编号，查询缓冲区释放后回调仍需使用。
                            osd_num_t rm_osd_num = items[i].osd_num;
                            // 每个命中的位置独立提交删除并接收应答。
                            osd_op_t *rm_op = new osd_op_t;
                            // 直接构造目标 OSD 的本地对象删除请求。
                            rm_op->req = (osd_any_op_t){
                                .sec_del = {
                                    .header = {
                                        .magic = SECONDARY_OSD_OP_MAGIC,
                                        // 选择副本级删除操作，只作用于接收请求的节点。
                                        .opcode = OSD_OP_SEC_DELETE,
                                    },
                                    .oid = {
                                        // 沿用查询限定的 inode，保持删除对象所属的池和镜像不变。
                                        .inode = op->req.describe.min_inode,
                                        // 将返回的角色编号并入条带偏移低位，定位节点上的具体分片。
                                        .stripe = op->req.describe.min_offset | items[i].role,
                                    },
                                    // 不指定删除版本上限，块存储不会按传入版本跳过较新的对象。
                                    .version = 0,
                                    // 请求跳过主节点持锁核对，目标端仍会检查权限、池存在性和重分片状态。
                                    .flags = OSD_OP_IGNORE_PG_LOCK,
                                },
                            };
                            // 各删除回调共享本对象的计数，并保留原主节点供最后一次应答触发复查。
                            rm_op->callback = [this, primary_osd, rm_osd_num, rm_count, &obj](osd_op_t *rm_op)
                            {
                                // 成功和失败都算收到一次应答，先扣除该位置的在途计数。
                                (*rm_count)--;
                                // 目标 OSD 拒绝或未能完成删除时，不把此位置列入成功记录。
                                if (rm_op->reply.hdr.retval < 0)
                                {
                                    // 保留失败标记，其他位置已完成的删除不会回滚。
                                    incomplete = true;
                                    fprintf(
                                        stderr, "Failed to remove object %jx:%jx from OSD %ju (retval=%jd)\n",
                                        rm_op->req.sec_del.oid.inode, rm_op->req.sec_del.oid.stripe,
                                        rm_osd_num, rm_op->reply.hdr.retval
                                    );
                                }
                                // JSON 模式只收集非负删除应答，此时尚未确认复查结果。
                                else if (parent->json_output)
                                {
                                    // 将本地对象键拆回条带字节偏移和角色编号，连同目标节点保存。
                                    fix_result.push_back(json11::Json::object {
                                        { "inode", (uint64_t)rm_op->req.sec_del.oid.inode },
                                        { "stripe", (uint64_t)rm_op->req.sec_del.oid.stripe & ~STRIPE_MASK },
                                        { "part", (uint64_t)rm_op->req.sec_del.oid.stripe & STRIPE_MASK },
                                        { "osd_num", (uint64_t)rm_osd_num },
                                    });
                                }
                                else
                                {
                                    printf(
                                        "Removed %jx:%jx (part %ju) from OSD %ju\n",
                                        rm_op->req.sec_del.oid.inode, rm_op->req.sec_del.oid.stripe & ~STRIPE_MASK,
                                        rm_op->req.sec_del.oid.stripe & STRIPE_MASK, rm_osd_num
                                    );
                                }
                                // 已取完本次删除的结果，后续汇合只依赖共享计数和捕获的对象信息。
                                delete rm_op;
                                // 只有枚举已结束且最后一个删除回调归零时才复查，删除失败也参与汇合。
                                if (!(*rm_count))
                                {
                                    // Scrub
                                    // 所有删除回调都已扣账，复查阶段不再需要共享计数。
                                    free(rm_count);
                                    // 为整个对象创建一次复查请求，沿用查询阶段占用的在途名额。
                                    osd_op_t *scrub_op = new osd_op_t;
                                    // 使用读写请求中的对象定位字段描述复查范围。
                                    scrub_op->req = (osd_any_op_t){
                                        .rw = {
                                            .header = {
                                                .magic = SECONDARY_OSD_OP_MAGIC,
                                                // 让主节点重新检查各位置并按检查结果更新对象状态。
                                                .opcode = OSD_OP_SCRUB,
                                            },
                                            // 按原对象的 inode 和条带起始偏移复查，不带刚删除的角色位。
                                            .inode = obj.inode,
                                            .offset = obj.stripe,
                                            // 复查按对象定位，无需指定普通读写的数据长度。
                                            .len = 0,
                                        },
                                    };
                                    // 收到主节点的复查应答后才结束该对象的异步处理。
                                    scrub_op->callback = [this, primary_osd, &obj](osd_op_t *scrub_op)
                                    {
                                        // 复查发现对象不存在可以接受，其他负返回值才新增失败记录。
                                        if (scrub_op->reply.hdr.retval < 0 && scrub_op->reply.hdr.retval != -ENOENT)
                                        {
                                            // 已成功的删除记录仍保留，整批结果同时反映复查失败。
                                            incomplete = true;
                                            fprintf(
                                                stderr, "Failed to scrub %jx:%jx on OSD %ju (retval=%jd)\n",
                                                obj.inode, obj.stripe, primary_osd, scrub_op->reply.hdr.retval
                                            );
                                        }
                                        // 应答已判定，释放本对象最后一项请求。
                                        delete scrub_op;
                                        // 归还从查询开始一直保留到复查结束的对象名额。
                                        parent->waiting--;
                                        // 继续取待处理对象，或在最后一个名额归还后结束任务。
                                        loop();
                                    };
                                    // 复查发往查询时选定的主 OSD，这里不重新解析 PG 路由。
                                    parent->cli->execute_raw(primary_osd, scrub_op);
                                }
                            };
                            // 先登记这次删除，再交给客户端，确保回调能扣除对应计数。
                            (*rm_count)++;
                            // 向持有待删分片的节点提交请求，连接尚未建立时由客户端暂存。
                            parent->cli->execute_raw(rm_osd_num, rm_op);
                        }
                    }
                    // 所有位置已经枚举完毕，撤销最初为枚举过程保留的计数。
                    (*rm_count)--;
                    // 此处归零表示没有待回调的删除，包括无匹配或全部立即完成，直接收尾而不发复查。
                    if (!*rm_count)
                    {
                        // 后面不会再有删除回调访问这份计数。
                        free(rm_count);
                        // 当前对象无需再等应答，释放一次对象级并发额度。
                        parent->waiting--;
                        // 立即尝试补充请求，空查询结果本身不算失败。
                        loop();
                    }
                }
                // 删除请求已复制所需字段，此时可连同位置数组一起释放查询请求。
                delete op;
            };
            // 在提交查询前占用一个对象名额，派生的删除和复查沿用这份计数。
            parent->waiting++;
            // 向当前主 OSD 查询异常位置，提交后由应答回调决定是否需要删除。
            parent->cli->execute_raw(primary_osd, op);
        }
        // 对象全部取出后仍可能有查询、删除或复查尚未结束。
        if (parent->waiting > 0)
        {
            // 保留任务及其对象向量，等在途回调归还最后一个名额。
            return;
        }
        // 所有应答都已汇合，此后不会再向成功记录数组追加位置。
        if (parent->json_output)
        {
            // 即使整批部分失败，也把已成功的删除回执交给 JSON 调用者。
            result.data = fix_result;
        }
        // 任一对象被跳过或请求失败都会影响整批退出状态。
        if (incomplete)
        {
            // 将派发后的各类失败统一汇总为 EIO，具体原因已在对应阶段报告。
            result.err = EIO;
            result.text = "Some objects were not fixed, see the messages above";
        }
        // 标记命令结果已就绪，后续副本重建进度不在本任务的等待范围内。
        state = 100;
    }
};

// 为 fix 命令创建可反复轮询的动作，终态时一次性交回结果并释放任务。
std::function<bool(cli_result_t &)> cli_tool_t::start_fix(json11::Json cfg)
{
    // 让任务跨越多轮事件循环存活，供查询、删除和复查回调共同访问。
    auto fixer = new cli_fix_t();
    // 关联命令所属的工具实例，运行时从中取得就绪的集群客户端。
    fixer->parent = this;
    // 保存本次参数，延迟到首次执行动作时再读对象列表。
    fixer->options = cfg;
    // 返回给 loop_and_wait 的闭包持有任务指针，返回真后不会再次被轮询。
    return [fixer](cli_result_t & result)
    {
        // 首轮做参数预查，后续轮询尝试补充请求或确认异步收尾。
        fixer->loop();
        // 只有进入终态才允许调用者取得结果并停止轮询。
        if (fixer->is_done())
        {
            // 先复制结果，确保释放任务后调用者仍能读取错误和成功记录。
            result = fixer->result;
            // 前置失败未发请求，正常收尾也已等完在途对象，可以释放任务。
            delete fixer;
            // 通知事件循环注销该动作并调用完成通知。
            return true;
        }
        // 保持消费者和任务存活，等待后续事件推进未完请求。
        return false;
    };
}
