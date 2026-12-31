// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

// Common CLI tool header

#pragma once

#include "json11/json11.hpp"
#include "object_id.h"
#include "ringloop.h"
#include <functional>
#include <set>

// 按 inode 列举并删除对象的异步状态由该结构保存。
struct rm_inode_t;
// 层合并动作在多轮读写之间保存合并范围及在途操作。
struct snap_merger_t;
// 展平动作串联祖先数据合并和目标层解除父引用两个阶段。
struct snap_flattener_t;
// 删除层链时由该状态对象协调子层重挂和源层清理。
struct snap_remover_t;

// 管理动作通过事件管理器使用文件描述符通知和定时器。
class epoll_manager_t;
// 集群客户端同时提供数据操作和集群配置访问入口。
class cluster_client_t;
// 镜像配置记录包含层标识、父子关系、权限和配置修订号。
struct inode_config_t;

// 分派错误和异步动作完成都通过这份结果传给命令行或库调用者。
struct cli_result_t
{
    // 零表示成功，非零错误码用于命令退出状态或上层协议的错误映射。
    int err;
    // 保存动作给出的成功说明或失败原因，供调用方解释本次结果。
    std::string text;
    // 可选的结构化结果，批量操作失败时也可能包含已经完成的部分。
    json11::Json data;
};

// HTTP 请求通过用户记录取得身份名称与所属组集合。
struct user_info_t;

// 管理命令共用的执行上下文，连接动作状态、集群客户端和完成通知。
class cli_tool_t
{
public:
    // iodepth 限制并发操作数，parallel_osds 控制并行度，合并动作取两者乘积作为在途上限。
    uint64_t iodepth = 32, parallel_osds = 4;
    // 开启后，长时间运行的删除或合并动作可以报告阶段进度。
    bool progress = false;
    // 为真时，删除数据要等全部 PG 列举结束后才开始消费对象列表。
    bool list_first = false;
    // 请求结构化结果，HTTP 请求上下文也会启用该选项。
    bool json_output = false;
    // 从命令配置读取的日志级别，供动作决定是否记录额外细节。
    int log_level = 0;
    // 区分独立命令行与嵌入式调用，影响动作能否直接向终端输出。
    bool is_command_line = false;
    bool color = false;

    // 权限控制启用时持有请求用户，空指针会跳过本层镜像权限判断。
    std::shared_ptr<user_info_t> user; // for http mode
    // HTTP 入口根据证书来源设置管理员标志，管理员无需逐镜像匹配所属组。
    bool is_admin = false;

    // 管理动作向此事件环注册消费者，异步响应到达后请求再次推进。
    ring_loop_t *ringloop = NULL;
    // 提供与事件环关联的定时器，供建池等待和延迟重试等阶段使用。
    epoll_manager_t *epmgr = NULL;
    // 命令行创建并销毁客户端，HTTP 请求借用服务器已有的客户端。
    cluster_client_t *cli = NULL;

    // 记录此上下文尚未结束的异步工作数，归零后由具体动作判断下一阶段。
    int waiting = 0;
    // 通用事务回调写入通信错误，条件比较是否通过还要检查响应正文。
    cli_result_t etcd_err;
    // 保存最近一次通用事务响应，后续回调会覆盖该槽，未按请求编号分隔。
    json11::Json etcd_result;

    // 原地规范化命令行选项名，并提取工具级开关及并行度。
    void parse_config(json11::Json::object & cfg);
    // 从请求配置读取并行度，缺失或为零时采用工具默认值。
    void parse_api_opts(json11::Json::object & cfg);
    json11::Json parse_tags(std::string tags);

    // 将镜像配置转换成创建和修改动作可返回的结构化结果，避免暴露普通密钥。
    json11::Json::object format_image(const inode_config_t & cfg);
    // 按配置修订号有条件地重挂当前层，新父为零时脱离，结果存储须保留到回调结束。
    void change_parent(inode_t cur, inode_t old_parent, inode_t new_parent, cli_result_t *result);
    // 按完整名称查找缓存中的镜像配置，返回借用指针，未命中返回空指针。
    inode_config_t* get_inode_cfg(const std::string & name);

    // 按当前身份判断镜像访问权，write 为真时读者组权限不足。
    bool check_image_perm(const inode_config_t & cfg, bool write);

    // 授予对象删除状态机访问工具内部成员的权限。
    friend struct rm_inode_t;
    // 允许合并状态机直接使用工具上下文协调跨层读写。
    friend struct snap_merger_t;
    // 允许展平状态机在合并完成后通过工具上下文调整父层。
    friend struct snap_flattener_t;
    // 允许层删除状态机通过工具上下文串联重挂和清理操作。
    friend struct snap_remover_t;

    // 分派成功时返回推进函数，分派失败时写入 result 并返回空函数。
    std::function<bool(cli_result_t &)> start(json11::Json::object cfg, cli_result_t & result);
    // 构造通过条件写入预留 OSD 编号的动作，编号已占用时重新选取。
    std::function<bool(cli_result_t &)> start_alloc_osd(json11::Json);
    std::function<bool(cli_result_t &)> start_cpubench(json11::Json);
    // 构造镜像或快照创建动作，由 snapshot 字段选择相应流程。
    std::function<bool(cli_result_t &)> start_create(json11::Json);
    // 构造文件、管道或集群镜像之间的数据复制动作。
    std::function<bool(cli_result_t &)> start_dd(json11::Json);
    std::function<bool(cli_result_t &)> start_describe(json11::Json);
    // 构造按对象和故障 OSD 选择待移除副本或分片的修复动作。
    std::function<bool(cli_result_t &)> start_fix(json11::Json);
    // 将祖先数据合入目标层，复查版本后再尝试解除父层引用。
    std::function<bool(cli_result_t &)> start_flatten(json11::Json);
    std::function<bool(cli_result_t &)> start_ls(json11::Json);
    std::function<bool(cli_result_t &)> start_raw_ls(json11::Json cfg);
    // 构造层间数据合并动作，交由调用者决定后续是否调整元数据。
    std::function<bool(cli_result_t &)> start_merge(json11::Json);
    // 构造镜像属性变更动作，缩容时还可能需要清除超出新容量的数据。
    std::function<bool(cli_result_t &)> start_modify(json11::Json);
    // 按 OSD 编号更新请求中指定的权重、标签或 noout 属性。
    std::function<bool(cli_result_t &)> start_modify_osd(json11::Json);
    // 构造用户配置变更动作，remove 为真时删除对应用户。
    std::function<bool(cli_result_t &)> start_modify_user(json11::Json);
    std::function<bool(cli_result_t &)> start_osd_tree(json11::Json);
    std::function<bool(cli_result_t &)> start_pg_list(json11::Json);
    // 构造建池动作，wait 决定配置写入后是否继续检查 PG 活跃状态。
    std::function<bool(cli_result_t &)> start_pool_create(json11::Json);
    // 按现有池标识构造配置修改动作，允许另给新池名。
    std::function<bool(cli_result_t &)> start_pool_modify(json11::Json);
    // 构造从池配置中移除指定池的动作，删除前检查池内镜像。
    std::function<bool(cli_result_t &)> start_pool_rm(json11::Json);
    std::function<bool(cli_result_t &)> start_pool_ls(json11::Json);
    // 删除指定起止层及其间的层，按需合并数据并重挂保留的子层。
    std::function<bool(cli_result_t &)> start_rm(json11::Json);
    // 仅清除 inode 指定字节范围内的对象数据，保留镜像元数据。
    std::function<bool(cli_result_t &)> start_rm_data(json11::Json);
    // 检查移除指定 OSD 的影响，并按试运行或实际删除模式推进。
    std::function<bool(cli_result_t &)> start_rm_osd(json11::Json);
    // 按完整名称或通配模式选择镜像，分链调用删除动作并累积结果。
    std::function<bool(cli_result_t &)> start_rm_wildcard(json11::Json);
    // 构造 HTTP 服务动作，将收到的管理请求转交给独立的命令上下文。
    std::function<bool(cli_result_t &)> start_serve(json11::Json);
    std::function<bool(cli_result_t &)> start_status(json11::Json);
    std::function<bool(cli_result_t &)> start_user_ls(json11::Json);

    // Should be called like loop_and_wait(start_status(), <completion callback>)
    // 客户端就绪后反复调用推进函数，返回真才通知完成，结果引用仅供回调期间使用。
    void loop_and_wait(std::function<bool(cli_result_t &)> loop_cb, std::function<void(const cli_result_t &)> complete_cb);

    // 提交通用 etcd 事务，回调更新等待计数、通信状态和响应后唤醒事件环。
    void etcd_txn(json11::Json txn);

    // 遍历指定前缀下的单编号键，将通过校验的 OSD 或池编号及值交给回调。
    void iterate_kvs_1(json11::Json kvs, const std::string & prefix, std::function<void(uint64_t num, json11::Json)> cb);
    // 从双编号键提取池号及池内 inode 或 PG 编号，逐项交给调用者。
    void iterate_kvs_2(json11::Json kvs, const std::string & prefix, std::function<void(pool_id_t pool_id, uint64_t num, json11::Json)> cb);
};

std::string print_table(json11::Json items, json11::Json header, bool use_esc);

size_t print_detail_title_len(json11::Json item, std::vector<std::pair<std::string, std::string>> names, size_t prev_len);
std::string print_detail(json11::Json item, std::vector<std::pair<std::string, std::string>> names, size_t title_len, bool use_esc);

std::string format_lat(uint64_t lat);

std::string format_q(double depth);

// 批量删除按模式选取镜像时，用星号、问号和转义字符匹配完整名称。
bool stupid_glob(const std::string str, const std::string glob);
