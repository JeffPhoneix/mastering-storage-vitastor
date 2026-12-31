// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// NFS proxy over VitastorKV database - header

#pragma once

#include "proto/nfs.h"

// 根目录固定占用编号一，即使数据库尚无对应属性键也能访问。
#define KV_ROOT_INODE 1
// 共享文件头使用固定标记识别第一版布局。
#define SHARED_FILE_MAGIC_V1 0x711A5158A6EDF17E

// 共享空间分配队列只保存写请求指针，具体状态由写入实现定义。
struct nfs_kv_write_state;

// 把目录编号和一次枚举的校验值组合成扫描标识。
struct list_verf_t
{
    // 目录编号限定扫描对象，校验值区分同一目录的不同枚举。
    uint64_t dir_ino, cookieverf;
};

// 用目录、枚举校验值和续读位置共同定位一条游标记录。
struct list_cookie_t
{
    // 前两项标识扫描，最后一项是客户端回传的目录位置编号。
    uint64_t dir_ino, cookieverf, cookie;
};

// 为有序游标表提供按目录和扫描批次分组的比较规则。
inline bool operator < (const list_cookie_t & a, const list_cookie_t & b)
{
    // 先按目录编号排序，同目录的游标才继续比较。
    return a.dir_ino < b.dir_ino || a.dir_ino == b.dir_ino &&
        // 同一目录先按校验值分组，再按位置递增以支持范围删除。
        (a.cookieverf < b.cookieverf || a.cookieverf == b.cookieverf && a.cookie < b.cookie);
};

// 保存恢复目录扫描所需的名称信息。
struct list_cookie_val_t
{
    // 保存上次返回的文件名，续读时拼回目录前缀并跳过该项。
    std::string key;
};

// 记录等待共享卷创建完成的写操作及其恢复位置。
struct shared_alloc_queue_t
{
    // 写请求在排队期间保留自己的数据和分配状态。
    nfs_kv_write_state *st;
    // 共享卷申请完成后由写状态机从此阶段继续。
    int state;
};

// 合并同一 inode 上并发写请求提出的长度扩展。
struct kv_inode_extend_t
{
    // 统计仍引用扩容状态的写请求，归零后可移除表项。
    int refcnt = 0;
    // 按字节记录本轮目标、下一轮最大目标和已完成的扩展长度。
    uint64_t cur_extend = 0, next_extend = 0, done_extend = 0;
    // 正在扩容时挂起其他写请求，完成后唤醒它们重新检查长度。
    std::vector<std::function<void()>> waiters;
};

// 管理一个池内已经预留、可发放和可回收的编号。
struct kv_idgen_t
{
    // 下一个候选编号不超过已预留的闭区间上界时可直接发放。
    uint64_t next_id = 1, allocated_id = 0;
    // 向数据库申请新号段前使用的最低计数基准。
    uint64_t min_id = 1;
    // 尚未用于成功创建的池内编号优先从末尾取回。
    std::vector<uint64_t> unallocated_ids;
};

// 由 NFS 代理持有，集中保存键值文件系统的配置和跨请求状态。
struct kv_fs_state_t
{
    // 借助所属代理访问数据库、集群客户端和事件循环。
    nfs_proxy_t *proxy = NULL;
    // 周期刷新任务的句柄，负一表示尚未注册或已经撤销。
    int touch_timer_id = -1;

    // 承载键值元数据的镜像完整编号，包含池号。
    uint64_t fs_kv_inode = 0;
    // 池内 inode 编号的最大可分配值，用于限制批量预留。
    uint64_t fs_inode_count = 0;
    // 分别限制目录属性查询并发数和单次预留的编号数量。
    int readdir_getattr_parallel = 8, id_alloc_batch_size = 200;
    // 活跃目录扫描记录的保留上限，超过后从队首清理。
    uint64_t max_open_readdir = 1000;
    // 默认池单个条带块的字节数，供数据布局和跨块判断使用。
    uint64_t pool_block_size = 0;
    // 默认池位图粒度对应的字节对齐要求。
    uint64_t pool_alignment = 0;
    // 判断是否考虑共享存储的字节阈值，写入判断还计入文件头。
    uint64_t shared_inode_threshold = 0;
    // 后台属性刷新定时器的毫秒周期。
    uint64_t touch_interval = 1000;
    // 每隔多少次基础刷新汇总共享卷的失效空间。
    uint64_t volume_stats_interval_mul = 1;
    // 每隔多少次基础刷新记录当前共享卷的活跃时间和长度。
    uint64_t volume_touch_interval_mul = 30;
    // 共享卷参与整理前要求的闲置秒数。
    uint64_t volume_untouched_sec = 86400;
    // 失效字节达到卷大小的指定百分比后才满足占比条件。
    uint64_t defrag_percent = 50;
    // 共享卷整理每批读取的条带块数。
    uint64_t defrag_block_count = 16;
    // 限制整理期间同时在途的文件检查或迁移数量。
    uint64_t defrag_iodepth = 16;
    // 预留仅检查模式标志，整理入口另有独立参数。
    bool dry_run = false;

    // 把目录扫描位置映射到名称，避免续读时总从目录起点重扫。
    std::map<list_cookie_t, list_cookie_val_t> list_cookies;
    // 按入队次序保留扫描边界，用于限制游标缓存规模。
    std::deque<list_cookie_t> active_lists;
    // 按池隔离号段和回收编号，分配时再拼入池号。
    std::map<pool_id_t, kv_idgen_t> idgen;
    // 共享卷尚在申请时集中挂起写请求，完成后逐个分配空间。
    std::vector<shared_alloc_queue_t> allocating_shared;
    // 当前追加卷编号及下一个可分配字节位置，编号零表示没有当前卷。
    uint64_t cur_shared_inode = 0, cur_shared_offset = 0;
    // 按完整 inode 编号组织并发扩容状态。
    std::map<inode_t, kv_inode_extend_t> extends;
    // 去重收集需要延迟更新修改时间和状态变更时间的对象。
    std::set<inode_t> touch_queue;
    // 按共享卷累计已失效但尚未汇总到元数据的分配字节数。
    std::map<inode_t, uint64_t> volume_removed;
    // 按 inode 暂存读取所需的 JSON 属性，定时刷新时整体清空。
    std::map<inode_t, json11::Json> read_hack_cache;
    // 已过去的基础刷新轮数，达到统计倍数后归零。
    uint64_t volume_stats_ctr = 0;
    // 共享卷活跃信息的触发计数，新卷建立时从零开始。
    uint64_t volume_touch_ctr = 0;

    // 供写入补洞和对齐填充复用的全零字节区。
    std::vector<uint8_t> zero_block;
    // 接收对齐读取中不需要返回给客户端的前后缀数据。
    std::vector<uint8_t> scrap_block;

    // 根据代理配置打开元数据数据库并启动周期刷新。
    void init(nfs_proxy_t *proxy, json11::Json cfg);
    // 取走待更新集合并异步提交各项时间和空间统计。
    void touch_inodes();
    // 读取后应用修改函数，旧值冲突时禁用缓存重试，允许省略完成回调。
    void update_inode(inode_t ino, bool allow_cache, std::function<void(json11::Json::object &)> change, std::function<void(int)> cb);
    // 升级已有元数据索引结构，完成后通过回调报告结果。
    void upgrade_db(std::function<void(int)> cb);
    // 按配置遍历共享卷并筛选需要整理的对象。
    void defrag_all(json11::Json cfg, std::function<void(int)> cb);
    // 检查或整理指定卷，回调交回状态、实际字节数、闲置字节数和最大变更时间。
    void defrag_volume(inode_t ino, bool no_rm, bool dry_run, std::function<void(int, uint64_t, uint64_t, uint64_t)> cb);
    // 带可选旧值比较写入属性，启用 RDMA 时由缓存标志决定成功后是否失效。
    void write_inode(inode_t ino, json11::Json value, bool hack_cache, std::function<void(int)> cb, std::function<bool(int, const std::string &)> cas_cb);
    // 销毁文件系统状态前撤销周期刷新定时器。
    ~kv_fs_state_t();
};

// 共享卷内每个文件分配区的头部，用于核对归属和定位下一段。
struct shared_file_header_t
{
    // 识别该分配区是否具有受支持的共享文件头格式。
    uint64_t magic = 0;
    // 记录拥有这段数据的完整文件编号。
    uint64_t inode = 0;
    // 记录本次占用的总字节数，扫描时据此推进到下一段。
    uint64_t alloc = 0;
};

// 保存非对齐边界写入所需的旧数据、替换片段和版本。
struct nfs_rmw_t
{
    // 通过代理取得对齐参数和执行数据操作的集群客户端。
    nfs_proxy_t *parent = NULL;
    // 本次读改写实际访问的存储对象编号。
    uint64_t ino = 0;
    // 待替换数据在目标对象中的起始字节偏移。
    uint64_t offset = 0;
    // 第一段替换数据的来源，可用于共享文件头或文件内容。
    uint8_t *buf1 = NULL;
    // 第一段参与替换的字节数。
    uint64_t size1 = 0;
    // 可选的第二段数据，紧接第一段写入。
    uint8_t *buf2 = NULL;
    // 第二段参与替换的字节数，未使用时为零。
    uint64_t size2 = 0;
    // 暂存读出的对齐单元，保留更新区间外的旧字节。
    uint8_t *part_buf = NULL;
    // 条件写入使用的目标版本，零表示需根据读取版本重新计算。
    uint64_t version = 0;
    // 关联另一端的读改写，同一条带内可安排相邻写入版本。
    nfs_rmw_t *other = NULL;
    // 读改写结束后将状态指针交回发起方检查结果。
    std::function<void(nfs_rmw_t *)> cb;
    // 保存最终结果，成功为零，短读写或存储错误以负值表示。
    int res = 0;
};

// 把正负两种形式的系统错误号转换成 NFSv3 状态。
nfsstat3 vitastor_nfs_map_err(int err);
// 将属性时间文本解析为协议的整秒和纳秒字段。
nfstime3 nfstime_from_str(const std::string & s);
// 把客户端指定的时间编码为元数据使用的十进制文本。
std::string nfstime_to_str(nfstime3 t);
// 读取服务器实时时钟并返回同格式的时间文本。
std::string nfstime_now_str();
// 把元数据类型名转换为协议类型，未知类型返回负一。
int kv_map_type(const std::string & type);
// 结合代理的文件系统标识、对象编号和属性生成完整协议属性。
fattr3 get_kv_attributes(nfs_proxy_t *proxy, uint64_t ino, json11::Json attrs);
// 根据父目录编号和名称生成目录项键，空名称可用于前缀扫描。
std::string kv_direntry_key(uint64_t dir_ino, const std::string & filename);
// 从目录项键中取出分隔符后的文件名。
std::string kv_direntry_filename(const std::string & key);
// The first key after all keys starting with prefix, to stop a listing at the end of the prefix
// 计算按字节排序的扫描上界，无法进位时返回空串。
std::string kv_prefix_end(const std::string & prefix);
// 用调用方提供的索引前缀编码池号和池内编号。
std::string kv_inode_prefix_key(uint64_t ino, const char *prefix);
// 生成普通 inode 的属性键，供数据库读写和比较更新使用。
std::string kv_inode_key(uint64_t ino);
// 跳过指定字节数的前缀再解析完整编号，默认跳过一个字符。
uint64_t kv_key_inode(const std::string & key, int prefix_len = 1);
// 为完整 inode 编号生成可返回给客户端的句柄。
std::string kv_fh(uint64_t ino);
// 解析普通句柄或挂载根句柄，无法解析时返回零。
uint64_t kv_fh_inode(const std::string & fh);
// 只检查根句柄或普通句柄标记，不能替代编号有效性检查。
bool kv_fh_valid(const std::string & fh);
// 优先复用回收编号和本地号段，必要时向数据库申请新号段并回调。
void allocate_new_id(nfs_proxy_t *proxy, pool_id_t pool_id, std::function<void(int res, uint64_t new_id)> cb);
// 读取指定 inode，回调同时得到状态、原始文本和解析属性，默认不允许缓存。
void kv_read_inode(nfs_proxy_t *proxy, uint64_t ino,
    std::function<void(int res, const std::string & value, json11::Json ientry)> cb,
    bool allow_cache = false);
// 声明共享空间大小的对齐接口，当前写入实现另行计算分配尺寸。
uint64_t align_shared_size(nfs_client_t *self, uint64_t size);
// 对未覆盖整个对齐单元的写入执行带版本检查的读改写。
void nfs_do_rmw(nfs_rmw_t *rmw);
// 尝试迁移仍指向指定共享卷和字节偏移的文件，回调报告结果与迁移标志。
void nfs_move_inode_from(nfs_proxy_t *proxy, uint64_t ino, uint64_t shared_ino,
    uint64_t shared_offset, std::function<void(int res, bool moved)> cb);
// 根据请求身份和对象权限位汇总可执行的 NFS 操作掩码。
uint32_t kv_get_access(const authsys_parms & auth_sys, const json11::Json & attrs);
// 检查指定操作对应的权限位是否被请求身份满足。
bool kv_is_accessible(const authsys_parms & auth_sys, const json11::Json & attrs, uint32_t access);

// 按请求身份查询对象允许的访问操作。
int kv_nfs3_access_proc(void *opaque, rpc_op_t *rop);
// 根据文件句柄返回目标 inode 的协议属性。
int kv_nfs3_getattr_proc(void *opaque, rpc_op_t *rop);
// 按请求指定字段更新属性，并在需要时清理独占文件尾部数据。
int kv_nfs3_setattr_proc(void *opaque, rpc_op_t *rop);
// 按父目录句柄和名称查找目标句柄及属性。
int kv_nfs3_lookup_proc(void *opaque, rpc_op_t *rop);
// 读取符号链接 inode 中保存的目标路径。
int kv_nfs3_readlink_proc(void *opaque, rpc_op_t *rop);
// 从文件映射指向的存储位置读取指定字节区间。
int kv_nfs3_read_proc(void *opaque, rpc_op_t *rop);
// 提交数据写入并协调共享空间分配及文件长度更新。
int kv_nfs3_write_proc(void *opaque, rpc_op_t *rop);
// 在目标目录下创建普通文件并返回创建结果。
int kv_nfs3_create_proc(void *opaque, rpc_op_t *rop);
// 创建目录及其对应的父目录名称映射。
int kv_nfs3_mkdir_proc(void *opaque, rpc_op_t *rop);
// 创建保存链接目标的符号链接对象。
int kv_nfs3_symlink_proc(void *opaque, rpc_op_t *rop);
// 根据请求类型创建特殊文件节点。
int kv_nfs3_mknod_proc(void *opaque, rpc_op_t *rop);
// 删除非目录名称映射并维护目标对象的剩余引用。
int kv_nfs3_remove_proc(void *opaque, rpc_op_t *rop);
// 检查目录为空后执行目录删除。
int kv_nfs3_rmdir_proc(void *opaque, rpc_op_t *rop);
// 在源目录和目标目录之间调整名称映射。
int kv_nfs3_rename_proc(void *opaque, rpc_op_t *rop);
// 为已有对象增加硬链接并维护链接数。
int kv_nfs3_link_proc(void *opaque, rpc_op_t *rop);
// 按目录游标分页返回名称和文件编号。
int kv_nfs3_readdir_proc(void *opaque, rpc_op_t *rop);
// 在目录枚举结果中补充对象句柄及可取得的属性。
int kv_nfs3_readdirplus_proc(void *opaque, rpc_op_t *rop);
