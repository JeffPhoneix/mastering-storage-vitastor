// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// Vitastor shared key/value database
// Parallel optimistic B-Tree :-)

#define _XOPEN_SOURCE
#include <limits.h>

#include <netinet/tcp.h>
#include <sys/epoll.h>
#include <unistd.h>
#include <fcntl.h>
//#include <signal.h>

#include "cluster_client.h"
#include "str_util.h"
#include "vitastor_kv.h"

// 0x VITASTOR OPTBTREE
#define KV_BLOCK_MAGIC 0x761A5106097B18EE
#define KV_BLOCK_MAX_ITEMS 1048576
#define KV_INDEX_MAX_SIZE (uint64_t)1024*1024*1024*1024

#define KV_GET_CACHED 1
#define KV_GET 2
#define KV_SET 3
#define KV_DEL 4
#define KV_LIST 5

#define KV_INT 1
#define KV_INT_SPLIT 2
#define KV_LEAF 3
#define KV_LEAF_SPLIT 4
#define KV_EMPTY 5

#define KV_RECHECK_NONE 0
#define KV_RECHECK_LEAF 1
#define KV_RECHECK_ALL  2
#define KV_RECHECK_WAIT 3

#define KV_CH_ADD 1
#define KV_CH_DEL 2
// UPD=ADD|DEL
#define KV_CH_UPD 3
#define KV_CH_SPLIT 4
#define KV_CH_CLEAR_RIGHT 8

#define LEVEL_BITS 8
#define NO_LEVEL_MASK (((uint64_t)1 << (64-LEVEL_BITS)) - 1)

#define BLK_NOCHANGE 0
#define BLK_RELOADED 1
#define BLK_UPDATING 2

// 固定块头紧贴变长数据，读写双方按同一字节布局定位首个边界。
struct __attribute__((__packed__)) kv_stored_block_t
{
    // 用魔数区分索引块、未写入空间和其他内容。
    uint64_t magic;
    // 保存整个键值块的字节数，打开时的块长必须与之相符。
    uint32_t block_size;
    // 标明内部节点、叶节点、待补父索引的分裂节点或已清空块。
    uint32_t type; // KV_*
    // 只计后面的键值对，边界和临时右链不占记录数。
    uint64_t items; // number of items
    // root/int nodes: { delimiter_len, delimiter..., 8, <block_offset> }[]
    // leaf nodes: { key_len, key..., value_len, value... }[]
    // 变长区先存键范围，再按节点类型存右链和记录。
    uint8_t data[0];
};

// 缓存节点同时保存已读内容和待写变更，写回结果决定是否合并。
struct kv_block_t
{
    // level of the block. root block has level equal to -db->base_block_level
    // 相对层号与数据库层级基准相加后用于分层淘汰。
    int level;
    // usage flag. set to db->usage_counter when block is used
    // 记录最近访问所属的使用周期，本周期访问过的块暂不淘汰。
    int usage;
    // current data size, to estimate whether the block can fit more items
    // 按编码后的字节数估算下一条记录能否放进块内。
    uint32_t data_size;
    // 节点类型决定值按用户数据还是子块地址解释。
    uint32_t type;
    // 节点在索引 inode 内的起始字节偏移，零表示根。
    uint64_t offset;
    // block only contains keys in [key_ge, key_lt). I.e. key_ge <= key < key_lt.
    // 键范围包含下界且排除上界，空上界表示没有右端限制。
    std::string key_ge, key_lt;
    // KV_INT_SPLIT/KV_LEAF_SPLIT nodes also contain one reference to another block
    // with keys in [right_half, key_lt)
    // This is required for CAS to guarantee consistency during split
    // 父索引尚未补齐时，以此分隔键决定是否横向访问右块。
    std::string right_half;
    // 分隔键及其后的记录可从这个字节偏移继续查找。
    uint64_t right_half_block;
    // non-leaf nodes: ( MIN_BOUND_i => BLOCK_i )[]
    // leaf nodes: ( KEY_i => VALUE_i )[]
    // FIXME: use flat map?
    // 按键排序，内部节点将子树下界映射到八字节地址，叶节点保存用户值。
    std::map<std::string, std::string> data;

    // set during update
    // 在途修改持有节点期间禁止淘汰，计数归零后唤醒等待者。
    int updating = 0;
    // 发现所属 inode 块有更新版本时，仍被修改者持有的缓存只能先标失效。
    bool invalidated = false;
    // 组合记录增删、分裂和撤除右链等尚未提交的动作。
    int change_type;
    // 暂存目标键和新值，编码写缓冲时才与原记录合并。
    std::string change_key, change_value;
    // 本次分裂拟写入左块的右半区下界。
    std::string change_rh;
    // 右块写成后取得的最终偏移，重选位置时可能改变。
    uint64_t change_rh_block;

    // 按当前边界、右链和全部记录重新计算编码长度。
    void set_data_size();
    // 计算一对键值连同两个长度前缀占用的字节数。
    static int kv_size(const std::string & key, const std::string & value);
    // 解析完整节点，允许空块只影响提示，空块仍返回专用错误。
    int parse(uint64_t offset, uint8_t *data, int size, bool allow_empty = false);
    // 把已提交记录与暂存修改编码到指定容量的写缓冲。
    bool serialize(uint8_t *data, int size);
    // 写回成功后把暂存动作落实到缓存节点。
    void apply_change();
    // 放弃修改并清理暂存字段，保留原有记录。
    void cancel_change();
    void dump(int base_level);
};

// 重新统计节点实际占用，为后续插入和分裂提供容量依据。
void kv_block_t::set_data_size()
{
    // 块头之外，两端边界各需要四字节长度和字符串正文。
    data_size = sizeof(kv_stored_block_t) + 4*2 + key_ge.size() + key_lt.size();
    // 只有带临时右链的节点才需要额外编码分隔键和地址。
    if (this->type == KV_INT_SPLIT || this->type == KV_LEAF_SPLIT)
        // 右链由四字节长度、分隔键正文和八字节偏移组成。
        data_size += 4 + right_half.size() + 8;
    // 逐条累计编码长度，内部索引项也按键值对计费。
    for (auto & kv: data)
        // 把当前记录的两个长度字段和正文一起计入。
        data_size += kv_size(kv.first, kv.second);
}

// 统一记录长度的算法，避免容量判断遗漏编码开销。
int kv_block_t::kv_size(const std::string & key, const std::string & value)
{
    // 键和值分别带一个四字节长度，正文按实际字节数计算。
    return 4*2 + key.size() + value.size();
}

// 同一 inode 块已有版本写时，保存稍后继续提交的节点和回调。
struct kv_continue_write_t
{
    // 待写节点由缓存持有，修改期间不能被淘汰。
    kv_block_t *blk;
    // 前序写失败时直接通知该等待者，成功时交给下一次写。
    std::function<void(int)> cb;
};

// 跟踪一个 inode 块内尚可顺序分配的键值块位置。
struct kv_alloc_block_t
{
    // 指向下一个候选字节偏移，最大无符号值表示槽位未绑定。
    uint64_t offset;
    // 新块写尚未返回时，暂不从该槽继续分配。
    bool writing;
    // 首块写成功后才允许后续分配复用该 inode 块。
    bool confirmed;
};

// 一个打开的索引共享节点缓存、版本记录、分配位置和等待队列。
struct kv_db_t
{
    // 借用外部集群客户端提交读写，数据库不负责销毁客户端。
    cluster_client_t *cli = NULL;

    // config. maybe should be moved to a separate structure
    // 索引所在的 inode，零也用作未打开标记。
    inode_t inode_id = 0;
    // 下一片待分配空间的字节起点，同时作为索引大小估计。
    uint64_t next_free = 0;
    // 单个树节点的固定字节数，也是一次普通块读写的长度。
    uint32_t kv_block_size = 0;
    // 共享同一版本的 inode 数据范围大小，单位为字节。
    uint32_t ino_block_size = 0;
    // 缓存预算以字节配置，再换算为可保留的节点数。
    uint64_t memory_limit = 128*1024*1024;
    // 累计启动多少次操作后进入新的访问周期。
    uint64_t evict_unused_age = 1000;
    // 单次淘汰扫描允许遇到多少个不可删除的节点，零表示不限制。
    uint64_t evict_max_misses = 10;
    // 每个非根层最多从多少个随机位置尝试回收。
    uint64_t evict_attempts_per_level = 3;
    // 分配槽的目标数量，并行占用时允许临时超出。
    uint64_t max_allocate_blocks = 4;
    uint64_t log_level = 1;

    // state
    // 累计本周期启动的操作数，到达阈值后推进使用周期。
    uint64_t evict_unused_counter = 0;
    // 按预算除以节点大小得到的缓存块数阈值。
    uint64_t cache_max_blocks = 0;
    // 把各节点的相对层号转换成淘汰索引使用的层号。
    int base_block_level = 0;
    // 访问节点时写入的周期编号，用于区分近期使用和较老节点。
    int usage_counter = 1;
    // 从上次选中的槽开始查找可复用分配位置。
    int allocating_block_pos = 0;
    // 保存多个 inode 块的分配进度，使不同位置可以并行写入。
    std::vector<kv_alloc_block_t> allocating_blocks;
    // 高位存层号、低位存键值块编号，支持按层选择淘汰对象。
    std::set<uint64_t> block_levels;
    // 按 inode 内字节偏移查找缓存节点，也能顺序扫描同一版本范围。
    std::map<uint64_t, kv_block_t> block_cache;
    // 按 inode 块编号记录已知版本，零表示尚未观察到已写版本。
    std::map<uint64_t, uint64_t> known_versions;
    // 记录各 inode 块正在提交的目标版本，非零时其他写先排队。
    std::map<uint64_t, uint64_t> new_versions;
    // 按 inode 块编号排队，串行提交共享一个版本号的不同节点。
    std::multimap<uint64_t, kv_continue_write_t> continue_write;
    // 按键值块字节偏移排队，等待同一缓存节点结束修改。
    std::multimap<uint64_t, std::function<void()>> continue_update;

    // 等待关闭期间拒绝新操作，已有操作继续完成。
    bool closing = false;
    // 统计已启动且尚未结束的操作，未结束的遍历也占用计数。
    int active_ops = 0;
    // 最后一个活动操作退出时继续执行的关闭通知。
    std::function<void()> on_close;

    // 从已确认的分配范围或索引尾部取得一个节点偏移。
    uint64_t alloc_block();
    // 放弃指定偏移所在范围的后续分配。
    void clear_allocation_block(uint64_t offset);
    // 首块写成功后确认该范围可以继续分配。
    void confirm_allocation_block(uint64_t offset);
    // 清除对应分配槽的新块写入标记。
    void stop_writing_new(uint64_t offset);

    // 校验池布局并异步探测索引尾部，完成后通知打开结果。
    void open(inode_t inode_id, json11::Json cfg, std::function<void(int)> cb);
    // 按当前节点大小更新缓存预算和分配策略。
    void set_config(json11::Json cfg);
    // 活动操作清零后释放打开状态并通知调用者。
    void close(std::function<void()> cb);
    void rescue(std::function<void(int res, const std::string & key, const std::string & value)> cb);

    // 以 inode 块编号为搜索边界，回调返回估算的字节长度。
    void find_size(uint64_t min, uint64_t max, int phase, std::function<void(int, uint64_t)> cb);
    // 取出指定节点的一名等待者继续执行。
    void run_continue_update(uint64_t offset);
    // 释放一次修改占用，最后一次释放负责唤醒等待者。
    void stop_updating(kv_block_t *blk);
};

// 保存查树时经过的节点及其当时版本，回写父节点前据此复查。
struct kv_path_t
{
    // 路径中这一层的节点字节偏移。
    uint64_t offset;
    // 记录查找时所属 inode 块的版本，失效节点记零。
    uint64_t version;
};

// 一次点查、修改或范围遍历跨异步回调保留的执行状态。
struct kv_op_t
{
    // 操作借用数据库的缓存、版本表和集群客户端。
    kv_db_t *db;
    // 区分普通读、允许旧缓存的读、写入、删除和遍历。
    int opcode;
    // 保存请求键值，遍历时也承载最近一次交付的记录。
    std::string key, value;
    // for list: stop before the first key >= list_end, unless list_end is empty
    // 遍历遇到该键或更大的键立即结束，空串表示不限上界。
    std::string list_end;
    // 由完成路径填写，外层回调据此区分记录、结束和失败。
    int res;
    // 标明当前仍在执行取下一项的调用栈，防止同步回调递归。
    bool in_next = false;
    // 把回调内再次取项的请求留给外层循环执行。
    bool next_retry_pending = false;
    // 回调内要求关闭时延迟释放，避免外层循环访问已销毁对象。
    bool next_close_pending = false;
    // 标明操作已结算，析构时不能重复扣减活动数。
    bool done = false;
    // 将操作内部结果交给公开接口，遍历时可多次调用。
    std::function<void(kv_op_t *)> callback;
    // 业务比较函数根据旧值或缺键结果决定是否允许变更。
    std::function<bool(int res, const std::string & value)> cas_cb;

    // 登记一次活动操作并按操作码启动对应路径。
    void exec();
    // 从当前游标继续查找一项，允许结果回调同步请求下一项。
    void next(); // for list
    // 释放遍历句柄，必要时等当前取项调用栈退出。
    void close(); // for list_close
    // 提前关闭未完成的遍历时补做活动数结算。
    ~kv_op_t();
protected:
    // 控制复用缓存、核验叶块、核验全路径或等待修改结束。
    int recheck_policy = KV_RECHECK_LEAF;
    // 避免重复启动同一操作并重复登记活动数。
    bool started = false;
    // 下一次访问的节点字节偏移，初始从根开始。
    uint64_t cur_block = 0;
    // 保存上一跳指示的子树范围，用于识别分裂是否已补入父节点。
    std::string prev_key_ge, prev_key_lt;
    // 当前节点相对层号，横向访问右块时保持不变。
    int cur_level = 0;
    // 修改时用来逐层回写父索引，遍历时用来回溯。
    std::vector<kv_path_t> path;
    // 累计沿途重载和修改状态，用于判断范围异常是否值得重试。
    int updating_on_path = 0;
    // 记录未观察到路径变化时已经重查的次数。
    int retry = 0;
    // 交付一项后跳过相同键，切换到新范围时重新包含下界。
    bool skip_equal = false;

    // 先结算操作，再通知结果并检查等待中的关闭请求。
    void finish(int res);
    // 沿索引查找单键，抵达叶块后按完整键匹配。
    void get();
    // 校验当前范围并决定下探、横移、重查或交给分裂恢复。
    int handle_block(int res, int refresh, bool stop_on_split);

    // 校验记录大小并从根重新建立修改路径。
    void update();
    // 查找待修改叶块，遇到空根或未完成分裂时切换处理路径。
    void update_find();
    // 仅为空索引在零偏移建立第一片叶块。
    void create_root();
    // 把分裂节点已有的右链补进父索引后重新查树。
    void resume_split();
    // 修改指定路径层的记录，空间不足时递归向父层传播分裂。
    void update_block(int path_pos, bool is_delete, const std::string & key, const std::string & value, std::function<void(int)> cb);

    // 解释遍历读块结果，继续定位或进入叶内取项。
    void next_handle_block(int res, int refresh);
    // 按当前下界取一项，必要时沿右链或父路径换块。
    void next_get();
    // 回溯到仍包含下一候选键的祖先节点。
    void next_go_up();
};

// 从块内读取带长度前缀的二进制字符串，用负游标表示越界。
static std::string read_string(uint8_t *data, int size, int *pos)
{
    // 剩余字节连长度字段都放不下时禁止读取。
    if (*pos+4 > size)
    {
        // 错误由游标传递，返回空串本身也可能是合法数据。
        *pos = -1;
        return "";
    }
    // 先取四字节正文长度，再定位到正文首字节。
    uint32_t len = *(uint32_t*)(data+*pos);
    *pos += sizeof(uint32_t);
    // 长度超过块内剩余空间时拒绝构造字符串。
    if (len > size-*pos)
    {
        // 让上层区分截断数据与合法的零长度字段。
        *pos = -1;
        return "";
    }
    // 按明确长度复制正文，键值中可以包含零字节。
    std::string key((char*)data+*pos, len);
    // 游标移到下一个字段的长度前缀。
    *pos += len;
    return key;
}

// 把一个固定大小的磁盘块解析为带键范围的缓存节点。
int kv_block_t::parse(uint64_t offset, uint8_t *data, int size, bool allow_empty)
{
    // 从缓冲起点读取紧凑块头，后续游标相对该起点计算。
    kv_stored_block_t *blk = (kv_stored_block_t *)data;
    // 未写入的零魔数和显式清空标记都表示没有可用节点。
    if (blk->magic == 0 || blk->type == KV_EMPTY)
    {
        // empty block
        // 允许遇到空块时省略提示，返回值仍由调用方解释。
        if (!allow_empty)
            fprintf(stderr, "K/V: Block %ju is %s\n", offset, blk->magic == 0 ? "empty" : "cleared");
        // 交给上层按根、非根和操作类型区分空库与异常引用。
        return -ENOTBLK;
    }
    // 魔数、块长、类型或记录数不合法时不能继续解释变长区。
    if (blk->magic != KV_BLOCK_MAGIC || blk->block_size != size ||
        !blk->type || blk->type > KV_EMPTY || blk->items > KV_BLOCK_MAX_ITEMS)
    {
        // invalid block
        fprintf(stderr, "K/V: Invalid block %ju magic, size, type or item count\n", offset);
        // 格式损坏与尚未建树的空块分别报告。
        return -EILSEQ;
    }
    // 解析目标应是新建或已重置的节点，避免混入旧记录。
    assert(!this->type);
    // 先保留节点类型，后面据此决定是否读取临时右链。
    this->type = blk->type;
    // 跳过固定块头，从第一段范围字符串开始解码。
    int pos = blk->data - data;
    // 读取本节点可接收的最小键。
    this->key_ge = read_string(data, size, &pos);
    // 下界被截断时无法验证查找路径。
    if (pos < 0)
    {
        fprintf(stderr, "K/V: Invalid block %ju left bound\n", offset);
        // 拒绝把缺少下界的节点放入有效缓存。
        return -EILSEQ;
    }
    // 读取排他的右端边界，零长度允许范围向右无限延伸。
    this->key_lt = read_string(data, size, &pos);
    // 上界越界意味着后续字段起点也不可靠。
    if (pos < 0)
    {
        fprintf(stderr, "K/V: Invalid block %ju right bound\n", offset);
        // 将损坏的范围信息报告给读块回调。
        return -EILSEQ;
    }
    // 分裂类型在普通边界之后还保存通往右半区的入口。
    if (this->type == KV_INT_SPLIT || this->type == KV_LEAF_SPLIT)
    {
        // 读取判定是否切换到右块的分隔键。
        this->right_half = read_string(data, size, &pos);
        // 缺少完整分隔键时无法决定记录所属半区。
        if (pos < 0)
        {
            fprintf(stderr, "K/V: Invalid block %ju split bound\n", offset);
            // 终止解析，避免沿错误的分隔位置访问其他节点。
            return -EILSEQ;
        }
        // 确认还能读取完整的八字节右块地址。
        if (pos+8 > size)
        {
            fprintf(stderr, "K/V: Invalid block %ju split block ref\n", offset);
            // 右链地址被截断时不能继续查树。
            return -EILSEQ;
        }
        // 恢复右半区在索引 inode 中的字节偏移。
        this->right_half_block = *(uint64_t*)(data+pos);
        // 越过右链地址后才是第一条记录。
        pos += 8;
    }
    // 按块头计数逐对解码，尾部填充不参与解析。
    for (int i = 0; i < blk->items; i++)
    {
        // 读取叶键或内部节点的子树下界。
        auto key = read_string(data, size, &pos);
        // 键越界时停止，不能再推算对应值的位置。
        if (pos < 0)
        {
            fprintf(stderr, "K/V: Invalid block %ju key %d\n", offset, i);
            // 将不完整的键报告为块格式错误。
            return -EILSEQ;
        }
        // 值按二进制串保存，内部节点的地址长度在下探时检查。
        auto value = read_string(data, size, &pos);
        // 值被截断时不能把半条记录加入节点。
        if (pos < 0)
        {
            fprintf(stderr, "K/V: Invalid block %ju value %d\n", offset, i);
            // 让上层丢弃已经部分解析的缓存项。
            return -EILSEQ;
        }
        // 按键恢复有序映射，相同键再次出现时以后读到的值为准。
        this->data[key] = value;
    }
    // 以最后一个字段的结束位置记录实际编码字节数。
    this->data_size = pos;
    // 所有字段成功解码后才绑定节点所在的索引偏移。
    this->offset = offset;
    // 通知读块路径可以登记层级并使用该节点。
    return 0;
}

// 将一个字符串连同四字节长度写入有限的块缓冲。
static bool write_string(uint8_t *data, int size, int *pos, const std::string & s)
{
    // 先检查整个字段能否放入，避免只写出长度前缀。
    if (*pos+s.size()+4 > size)
        // 容量不足由节点编码层统一处理。
        return false;
    // 保存正文的字节数，读取时无需寻找终止符。
    *(uint32_t*)(data+*pos) = s.size();
    // 留出长度字段后再复制二进制正文。
    *pos += 4;
    // 按原始长度写入，子块地址中的零字节也会保留。
    memcpy(data+*pos, s.data(), s.size());
    // 更新下一字段的写入位置。
    *pos += s.size();
    return true;
}

// 用暂存变更构造完整块镜像，提交前不改动原有映射。
bool kv_block_t::serialize(uint8_t *buf, int size)
{
    // 复用写缓冲起始位置存放固定块头。
    kv_stored_block_t *blk = (kv_stored_block_t *)buf;
    // 写入识别索引块所需的魔数。
    blk->magic = KV_BLOCK_MAGIC;
    // 记录整个缓冲的块长，读取时据此校验配置。
    blk->block_size = size;
    // 父索引已经接管右半区时，写出的左块不再带临时右链。
    if ((change_type & KV_CH_CLEAR_RIGHT))
    {
        // 分裂叶块撤链后恢复普通叶块类型。
        if (type == KV_LEAF_SPLIT)
            blk->type = KV_LEAF;
        // 分裂内部节点也要恢复普通子树索引格式。
        else if (type == KV_INT_SPLIT)
            blk->type = KV_INT;
        else
            // 当前类型没有右链时保留原类型。
            blk->type = type;
    }
    // 新分裂需要在左块镜像中标明可沿右链继续查找。
    else if ((change_type & KV_CH_SPLIT))
    {
        // 叶节点分裂后仍按用户键值解释记录。
        if (type == KV_LEAF)
            blk->type = KV_LEAF_SPLIT;
        // 内部节点分裂后仍按下界和子块地址解释记录。
        else if (type == KV_INT)
            blk->type = KV_INT_SPLIT;
        else
            // 原本已带分裂标记的节点沿用其类型。
            blk->type = type;
    }
    else
        // 普通记录修改不改变节点格式。
        blk->type = type;
    // 从块头末端开始依次编码节点范围。
    int pos = blk->data - buf;
    // 下界必须完整写入，否则整块编码失败。
    if (!write_string(buf, size, &pos, key_ge))
        return false;
    // 撤链时把原分隔键变成左块排他上界，否则保留旧上界。
    if (!write_string(buf, size, &pos, (change_type & KV_CH_CLEAR_RIGHT) ? right_half : key_lt))
        return false;
    // 根据将要写出的类型决定是否包含右链字段。
    if (blk->type == KV_LEAF_SPLIT || blk->type == KV_INT_SPLIT)
    {
        // 新分裂采用暂存分隔键，已有右链则沿用原分隔键。
        if (!write_string(buf, size, &pos, (change_type & KV_CH_SPLIT) ? change_rh : right_half))
            return false;
        // 写入右块偏移前检查剩余八字节空间。
        if (pos+8 > size)
            return false;
        // 地址与所选分隔键配对，使用新分配或原有的右块位置。
        *(uint64_t*)(buf+pos) = (change_type & KV_CH_SPLIT) ? change_rh_block : right_half_block;
        // 记录区从右块地址之后开始。
        pos += 8;
    }
    // 存在增删动作时定位首个不小于目标键的旧项。
    auto old_it = (change_type & KV_CH_UPD) ? data.lower_bound(change_key) : data.end();
    // 分裂时只编码分隔键之前的记录，右侧已另写新块。
    auto end_it = (change_type & KV_CH_SPLIT) ? data.lower_bound(change_rh) : data.end();
    // 按实际编码成功的键值对重建块头计数。
    blk->items = 0;
    // 顺序扫描保留区间，同时把暂存的单键变更并入镜像。
    for (auto kv_it = data.begin(); kv_it != end_it; kv_it++)
    {
        // 删除或替换只跳过精确匹配的旧键，不能误删后继键。
        if (!(change_type & KV_CH_DEL) || kv_it != old_it || old_it->first != change_key)
        {
            // 保留项的键和值都必须完整写入。
            if (!write_string(buf, size, &pos, kv_it->first) ||
                !write_string(buf, size, &pos, kv_it->second))
                // 任一字段超出容量便放弃整块镜像。
                return false;
            // 完整保留一对键值后才增加记录数。
            blk->items++;
        }
        // 遍历到目标位置时加入新记录，替换操作也走这条路径。
        if ((change_type & KV_CH_ADD) && kv_it == old_it)
        {
            // 写入暂存键值，原缓存仍保持写前内容。
            if (!write_string(buf, size, &pos, change_key) ||
                !write_string(buf, size, &pos, change_value))
                // 新记录无法容纳时向写块调用者报告编码失败。
                return false;
            // 新记录也占用块头中的一个计数。
            blk->items++;
        }
    }
    // 插入点恰在保留区间末端时，循环内没有机会写入新项。
    if ((change_type & KV_CH_ADD) && end_it == old_it)
    {
        // 补写末尾新增项，也覆盖原节点没有记录的情况。
        if (!write_string(buf, size, &pos, change_key) ||
            !write_string(buf, size, &pos, change_value))
            return false;
        // 把循环外补写的记录计入块头。
        blk->items++;
    }
    // 有效内容没有填满定长块时需要处理剩余区域。
    if (pos < size)
    {
        // 清零尾部，避免把缓冲中无关的旧字节一并写出。
        memset(buf+pos, 0, size-pos);
    }
    // 完整镜像已经就绪，尚需等待集群写回结果。
    return true;
}

// 块写成功后把同一组变更应用到内存映射并结清暂存状态。
void kv_block_t::apply_change()
{
    // 只有纯删除在这里移除记录，替换留给新增分支统一计算。
    if ((change_type & KV_CH_UPD) == KV_CH_DEL)
    {
        // 定位写回时已从镜像排除的旧记录。
        auto kv_it = data.find(change_key);
        // 纯删除在暂存之前应已确认目标存在。
        assert(kv_it != data.end());
        // 先扣除旧键值及长度字段所占的字节数。
        data_size -= kv_block_t::kv_size(kv_it->first, kv_it->second);
        // 从有序映射移除记录，使后续查找看不到它。
        data.erase(kv_it);
    }
    // 新增和替换都需要把新值放入缓存。
    if ((change_type & KV_CH_ADD))
    {
        // 查明是否需要从容量统计中扣除旧值。
        auto kv_it = data.find(change_key);
        // 替换已有键时不能把新旧两份长度同时计入。
        if (kv_it != data.end())
            // 减去完整旧记录的编码开销。
            data_size -= kv_block_t::kv_size(kv_it->first, kv_it->second);
        // 再按新键值长度补回实际占用。
        data_size += kv_block_t::kv_size(change_key, change_value);
        // 让缓存记录与已提交镜像中的新值一致。
        data[change_key] = change_value;
    }
    // 只有原节点确实带右链时才执行撤链和范围收缩。
    if ((change_type & KV_CH_CLEAR_RIGHT) && (type == KV_INT_SPLIT || type == KV_LEAF_SPLIT))
    {
        // 恢复与原节点角色对应的普通类型。
        type = (type == KV_LEAF_SPLIT ? KV_LEAF : KV_INT);
        // 把临时分隔键固定为左半区的新上界。
        key_lt = right_half;
        // 分隔信息已转入范围字段，清空临时键和地址。
        right_half = "";
        right_half_block = 0;
        // 撤链同时改变边界长度，需要重新计算整个节点大小。
        set_data_size();
    }
    // 普通节点首次分裂时把右半区从本地映射转移出去。
    else if ((change_type & KV_CH_SPLIT) && (type == KV_INT || type == KV_LEAF))
    {
        // 保留节点角色并标记父索引仍可通过此块找到右半区。
        type = (type == KV_LEAF ? KV_LEAF_SPLIT : KV_INT_SPLIT);
        // 发布本次分裂选定的分隔键。
        right_half = change_rh;
        // 缓存最终写成的右块偏移，供查找和分裂恢复使用。
        right_half_block = change_rh_block;
        // 移除从分隔键开始的所有记录，避免左右两块重复保存。
        data.erase(data.lower_bound(change_rh), data.end());
        // 按剩余记录和新增右链重新统计容量。
        set_data_size();
    }
    // 本轮变更已经结算，下一次修改可重新组合动作。
    change_type = 0;
    // 释放暂存的键、值和分隔键内容。
    change_key = change_value = change_rh = "";
    // 清除不再属于下一次修改的右块地址。
    change_rh_block = 0;
}

// 写失败时只丢弃暂存动作，不把候选值写进原映射。
void kv_block_t::cancel_change()
{
    // 先清零动作位，使后续收尾跳过所有实际数据修改。
    change_type = 0;
    // 复用提交路径末尾的暂存字段清理。
    apply_change();
}

static const char *block_type_names[] = {
    "unknown",
    "int",
    "int_split",
    "leaf",
    "leaf_split",
    "empty",
};

static void dump_str(const std::string & str)
{
    size_t pos = 0;
    fwrite("\"", 1, 1, stdout);
    while (true)
    {
        auto pos2 = str.find('"', pos);
        if (pos2 == std::string::npos)
        {
            fwrite(str.data()+pos, str.size()-pos, 1, stdout);
            break;
        }
        else
        {
            fwrite(str.data()+pos, pos2-pos, 1, stdout);
            fwrite("\\\"", 2, 1, stdout);
            pos = pos2+1;
        }
    }
    fwrite("\"", 1, 1, stdout);
}

void kv_block_t::dump(int base_level)
{
    printf(
        "{\n    \"block\": %ju,\n    \"level\": %d,\n    \"type\": \"%s\",\n    \"range\": [",
        offset, base_level+level,
        type < sizeof(block_type_names)/sizeof(block_type_names[0]) ? block_type_names[type] : "unknown"
    );
    dump_str(key_ge);
    printf(", ");
    dump_str(key_lt);
    printf("],\n");
    if (type == KV_INT_SPLIT || type == KV_LEAF_SPLIT)
    {
        printf("    \"right_half\": { ");
        dump_str(right_half);
        printf(": %ju },\n", right_half_block);
    }
    printf("    \"data\": {\n");
    for (auto & kv: data)
    {
        printf("        ");
        dump_str(kv.first);
        printf(": ");
        if (type == KV_LEAF || type == KV_LEAF_SPLIT || kv.second.size() != 8)
            dump_str(kv.second);
        else
            printf("%ju", *(uint64_t*)kv.second.c_str());
        printf(",\n");
    }
    printf("    }\n}\n");
}

// 根据索引所属池确定节点布局，再异步探测可分配空间。
void kv_db_t::open(inode_t inode_id, json11::Json cfg, std::function<void(int)> cb)
{
    // 已有索引绑定或缓存尚存时拒绝重复打开。
    if (block_cache.size() > 0 || this->inode_id)
    {
        // 直接回报参数错误，不覆盖当前数据库状态。
        cb(-EINVAL);
        return;
    }
    // 从 inode 编号提取池号，以实际池配置确定版本覆盖范围。
    auto pool_it = cli->st_cli->pool_config.find(INODE_POOL(inode_id));
    // 客户端缺少目标池配置时无法计算节点对齐要求。
    if (pool_it == cli->st_cli->pool_config.end())
    {
        // 在绑定 inode 之前报告打开失败。
        cb(-EINVAL);
        return;
    }
    // 后续块长和数据分片数都取自同一个池配置。
    auto & pool_cfg = pool_it->second;
    // 副本池只算一份数据，纠删码池排除校验分片。
    uint32_t pg_data_size = (pool_cfg.scheme == POOL_SCHEME_REPLICATED ? 1 : pool_cfg.pg_size-pool_cfg.parity_chunks);
    // 读取调用者指定的单节点字节数。
    uint64_t kv_block_size = cfg["kv_block_size"].uint64_value();
    // 未配置或配置为零时使用默认节点大小。
    if (!kv_block_size)
        // 默认每个键值块占四千零九十六字节。
        kv_block_size = 4096;
    // 节点必须整分一个 inode 数据块，且不能小于位图粒度。
    if ((pool_cfg.data_block_size*pg_data_size) % kv_block_size ||
        kv_block_size < pool_cfg.bitmap_granularity)
    {
        // 布局不满足要求时拒绝打开，避免一次节点写跨版本范围。
        cb(-EINVAL);
        return;
    }
    // 校验通过后绑定后续读写使用的索引 inode。
    this->inode_id = inode_id;
    // 单分片数据块大小乘数据分片数得到版本覆盖的字节数。
    this->ino_block_size = pool_cfg.data_block_size * pg_data_size;
    // 固定本次打开期间读写和解析采用的节点长度。
    this->kv_block_size = kv_block_size;
    // 探测完成前先把分配起点置零。
    this->next_free = 0;
    // 节点大小确定后才能把内存预算换算为块数。
    set_config(cfg);
    // Find index size with binary search
    // 从零号 inode 块开始扩大搜索范围，再二分定位索引尾部。
    find_size(0, 0, 1, [=](int res, uint64_t size)
    {
        // 探测读失败时撤销本次打开建立的关键状态。
        if (res < 0)
        {
            // 清除绑定，让后续操作识别数据库尚未打开。
            this->inode_id = 0;
            // 失效的节点长度不能继续用于读写。
            this->kv_block_size = 0;
        }
        // 把回调返回的字节边界作为下一次尾部分配起点。
        this->next_free = size;
        // 探测结束后才向打开者交付结果。
        cb(res);
    });
}

struct kv_rescue_t
{
    kv_db_t *db = NULL;
    uint64_t size = 0;
    uint64_t pos = 0;
    uint64_t cur_size = 0;
    uint64_t cur_offset = 0;
    int state = 0;
    kv_block_t blk;
    std::vector<uint8_t> buf;
    std::function<void(int res, const std::string & key, const std::string & value)> cb;

    void finish(int retval)
    {
        auto cb = std::move(this->cb);
        cb(retval, "", "");
        delete this;
    }

    void send_read()
    {
        if (pos >= size)
        {
            finish(-ENOENT);
            return;
        }
        if (!buf.size())
        {
            buf.resize(1048576);
        }
        cluster_op_t *op = new cluster_op_t;
        op->opcode = OSD_OP_READ;
        op->inode = db->inode_id;
        op->offset = pos;
        cur_size = op->len = pos+buf.size() < size ? buf.size() : size-pos;
        op->iov.push_back(buf.data(), cur_size);
        op->callback = [=](cluster_op_t *op)
        {
            if (op->retval != op->len)
            {
                // error
                int retval = op->retval;
                delete op;
                finish(retval >= 0 ? -EIO : retval);
                return;
            }
            state = 2;
            cur_offset = 0;
            run();
            delete op;
        };
        state = 1;
        db->cli->execute(op);
    }

    void parse_block()
    {
        if (cur_offset < cur_size)
        {
            blk = {};
            int err = blk.parse(pos+cur_offset, buf.data()+cur_offset, db->kv_block_size, true);
            if (err != 0)
            {
            }
            else if (blk.type == KV_LEAF || blk.type == KV_LEAF_SPLIT)
            {
                for (auto it = blk.data.begin(); it != blk.data.end(); it++)
                {
                    cb(0, it->first, it->second);
                }
            }
            cur_offset += db->kv_block_size;
        }
        else
        {
            pos += cur_size;
            state = 0;
        }
    }

    void run()
    {
        while (true)
        {
            if (state == 0)
            {
                send_read();
                return;
            }
            else if (state == 1)
            {
                return;
            }
            else if (state == 2)
            {
                parse_block();
            }
        }
    }
};

void kv_db_t::rescue(std::function<void(int res, const std::string & key, const std::string & value)> cb)
{
    if (!inode_id || closing)
    {
        cb(-EINVAL, "", "");
        return;
    }
    find_size(0, 0, 1, [=](int res, uint64_t size)
    {
        if (res < 0)
        {
            cb(res, "", "");
            return;
        }
        kv_rescue_t *st = new kv_rescue_t();
        st->db = this;
        st->size = size;
        st->cb = cb;
        st->run();
    });
}

// 重新计算缓存淘汰和空间分配参数，节点布局保持不变。
void kv_db_t::set_config(json11::Json cfg)
{
    // 缓存字节预算缺省为一百二十八兆字节，显式零值会保留。
    this->memory_limit = cfg["kv_memory_limit"].is_null() ? 128*1024*1024 : cfg["kv_memory_limit"].uint64_value();
    // 未指定时单次扫描最多容忍十次无法淘汰的访问。
    this->evict_max_misses = cfg["kv_evict_max_misses"].is_null() ? 10 : cfg["kv_evict_max_misses"].uint64_value();
    // 默认每层从三个随机位置尝试回收节点。
    this->evict_attempts_per_level = cfg["kv_evict_attempts_per_level"].is_null() ? 3 : cfg["kv_evict_attempts_per_level"].uint64_value();
    // 默认每启动一千次操作推进一次访问周期。
    this->evict_unused_age = cfg["kv_evict_unused_age"].is_null() ? 1000 : cfg["kv_evict_unused_age"].uint64_value();
    // 用固定节点长度折算块数，余下不足一块的预算舍去。
    this->cache_max_blocks = this->memory_limit / this->kv_block_size;
    // 分配槽配置为零时回到默认四个槽。
    this->max_allocate_blocks = cfg["kv_allocate_blocks"].uint64_value() ? cfg["kv_allocate_blocks"].uint64_value() : 4;
    this->log_level = !cfg["kv_log_level"].is_null() ? cfg["kv_log_level"].uint64_value() : 1;
}

// 等待活动操作退出后解除索引绑定并清理主要缓存。
void kv_db_t::close(std::function<void()> cb)
{
    // 没有尚待结算的操作时可以立即完成关闭。
    if (active_ops <= 0)
    {
        // 结束等待关闭状态，清除已保存的通知函数。
        closing = false;
        on_close = NULL;
        // 撤销索引绑定，使新请求不能继续访问旧 inode。
        inode_id = 0;
        // 清空尾部估计和本次打开所用的两种块长。
        next_free = 0;
        kv_block_size = 0;
        ino_block_size = 0;
        // 释放按偏移保存的节点及其键值内容。
        block_cache.clear();
        // 下次打开时重新获取 inode 块版本。
        known_versions.clear();
        // 上述状态清理完成后通知关闭者。
        cb();
    }
    else
    {
        // 仍有操作在途时只阻止新请求进入。
        closing = true;
        // 把关闭通知留给最后一个结算活动数的操作。
        on_close = cb;
    }
}

// 优先从已确认且暂时空闲的范围分配，否则向索引尾部扩展。
uint64_t kv_db_t::alloc_block()
{
    // select from at least <max_allocate_blocks> allocation blocks
    // 配置提高后先补足目标数量的分配槽。
    while (allocating_blocks.size() < max_allocate_blocks)
    {
        // 新槽尚未指向任何 inode 块。
        allocating_blocks.push_back({ .offset = UINT64_MAX });
    }
    // 记录本轮是否找到了可直接续分配的范围。
    bool found = false;
    // 从当前槽出发环形检查每个候选槽，最多查一圈。
    for (int i = 0; i < allocating_blocks.size(); i++)
    {
        // 取模让搜索从数组末端绕回起点。
        int next = (allocating_block_pos+i) % allocating_blocks.size();
        // 当前槽须有有效偏移，候选槽还须已确认且没有新块写在途。
        if (allocating_blocks[allocating_block_pos].offset != UINT64_MAX &&
            allocating_blocks[next].confirmed && !allocating_blocks[next].writing)
        {
            // 保留选中位置，后续分配从这里继续寻找。
            allocating_block_pos = next;
            // 找到可复用范围后停止扫描。
            found = true;
            break;
        }
    }
    // 没有合适的旧范围时允许临时增加并行分配槽。
    if (!found)
    {
        // Allow to allocate more new blocks in parallel than <max_allocate_blocks>
        // 新增未绑定槽，避免等待其他范围完成首写。
        allocating_blocks.push_back({ .offset = UINT64_MAX });
        // 本次分配转到刚追加的槽位。
        allocating_block_pos = allocating_blocks.size()-1;
    }
    // 未绑定槽需要先选定一整个新的 inode 块。
    if (allocating_blocks[allocating_block_pos].offset == UINT64_MAX)
    {
        // allocate new blocks in the end
        // 从已知版本表的最高块号向低处寻找已使用范围。
        auto known_max = known_versions.end();
        // 跳过仅探测到零版本的尾部位置。
        while (known_max != known_versions.begin())
        {
            // 每轮回退到前一个已知 inode 块。
            known_max--;
            // try v0 and only v0 of a new inode block
            // 遇到非零版本即可确定一个不能再作为新范围的块。
            if (known_max->second != 0)
            {
                // 把该块之后的首字节作为尾部起点的下限。
                auto probably_unused = (known_max->first+1)*ino_block_size;
                // 仅在已知使用范围超出当前估计时向前推进。
                if (next_free < probably_unused)
                    // 避免重新分配已经观察到写入的 inode 块。
                    next_free = probably_unused;
                break;
            }
        }
        // 新范围从当前尾部开始，首写完成前尚未确认归属。
        allocating_blocks[allocating_block_pos] = {
            .offset = next_free,
            .writing = false,
            .confirmed = false,
        };
        // 为该槽预留完整版本范围，其他新槽从下一范围取得空间。
        next_free += ino_block_size;
    }
    // 保存本次返回的节点起点，再推进槽内游标。
    auto pos = allocating_blocks[allocating_block_pos].offset;
    // 节点写返回之前暂停从这个槽继续领块。
    allocating_blocks[allocating_block_pos].writing = true;
    // 一个节点占用固定字节数，下一次从其末尾接续。
    allocating_blocks[allocating_block_pos].offset += kv_block_size;
    // 游标抵达下一个 inode 块边界说明此范围已分完。
    if (!(allocating_blocks[allocating_block_pos].offset % ino_block_size))
    {
        // Allow to reconfigure <max_allocate_blocks> online
        // 槽数超过当前目标时借范围耗尽的机会缩减。
        if (allocating_blocks.size() > max_allocate_blocks)
        {
            // 移除已用尽的槽，保留其他槽的分配进度。
            allocating_blocks.erase(allocating_blocks.begin()+allocating_block_pos, allocating_blocks.begin()+allocating_block_pos+1);
            // 删除槽后修正下次搜索起点，避免越过数组末端。
            allocating_block_pos = allocating_block_pos % allocating_blocks.size();
        }
        else
            // 仍需保留槽位时把它恢复成未绑定状态。
            allocating_blocks[allocating_block_pos].offset = UINT64_MAX;
    }
    // 新偏移不应覆盖缓存中仍存在的节点。
    assert(block_cache.find(pos) == block_cache.end());
    // 返回本次分得的字节偏移，实际写入由调用者发起。
    return pos;
}

// 首写冲突或分配失败后放弃同一版本范围的剩余空间。
void kv_db_t::clear_allocation_block(uint64_t offset)
{
    // 检查所有槽位，找出仍位于目标 inode 块的游标。
    for (int i = 0; i < allocating_blocks.size(); i++)
    {
        // 用整除后的块号匹配，目标节点与下一分配位置可以不同。
        if (allocating_blocks[i].offset/ino_block_size == offset/ino_block_size)
        {
            // 将匹配槽置为未绑定，后续不能沿原游标续分配。
            allocating_blocks[i].offset = UINT64_MAX;
        }
    }
}

// 首个节点写成后确认该 inode 块可以继续分配。
void kv_db_t::confirm_allocation_block(uint64_t offset)
{
    // 逐槽寻找当前仍覆盖已写节点的分配范围。
    for (int i = 0; i < allocating_blocks.size(); i++)
    {
        // 仅确认与成功写入位置共享版本的范围。
        if (allocating_blocks[i].offset/ino_block_size == offset/ino_block_size)
        {
            // 后续领块还需同时满足没有新写在途。
            allocating_blocks[i].confirmed = true;
        }
    }
}

// 新节点写返回后释放分配槽的写入占用。
void kv_db_t::stop_writing_new(uint64_t offset)
{
    // 遍历槽位寻找尚未耗尽的对应范围。
    for (int i = 0; i < allocating_blocks.size(); i++)
    {
        // 按 inode 块号匹配原写入位置和已推进的槽内游标。
        if (allocating_blocks[i].offset/ino_block_size == offset/ino_block_size)
        {
            // 解除在途标记，能否复用仍由确认状态决定。
            allocating_blocks[i].writing = false;
        }
    }
}

// Find approximate index size
// Phase 1: try 2^i-1 for i=0,1,2,... * ino_block_size
// Phase 2: binary search between 2^(N-1)-1 and 2^N-1 * ino_block_size
// 按版本是否为零估算索引尾部，搜索边界使用 inode 块编号。
void kv_db_t::find_size(uint64_t min, uint64_t max, int phase, std::function<void(int, uint64_t)> cb)
{
    // 上下界只差一块时搜索结束，零号块为空也会进入该结束条件。
    if (min == max-1)
    {
        // 将上界块号换算成字节偏移交给打开或扫描路径。
        cb(0, max*ino_block_size);
        return;
    }
    // 扩大搜索范围时检查上限，避免一直向更高块号探测。
    if (phase == 1 && min >= KV_INDEX_MAX_SIZE)
    {
        // 超过探测限制时报告索引过大且不返回可用长度。
        cb(-EFBIG, 0);
        return;
    }
    // 每次探测分配一个独立的异步读请求。
    cluster_op_t *op = new cluster_op_t;
    // 通过读取取得对应 inode 块的版本，无需解析记录。
    op->opcode = OSD_OP_READ;
    // 所有探测都针对正在打开的索引 inode。
    op->inode = inode_id;
    // 扩张阶段读当前候选，二分阶段读上下界中点。
    op->offset = (phase == 1 ? min : (min+max)/2) * ino_block_size;
    // 每个版本范围只读取起始处一个键值块。
    op->len = kv_block_size;
    // 为本次探测保留接收缓冲直到读回调。
    op->iov.push_back(malloc_or_die(op->len), op->len);
    // 读完成后依据版本决定继续扩大范围还是缩小区间。
    op->callback = [=](cluster_op_t *op)
    {
        // 负错误和非完整读取都不能用于判断空间是否已占用。
        if (op->retval != op->len)
        {
            // error
            // 探测失败时先释放接收缓冲。
            free(op->iov.buf[0].iov_base);
            // 短读转成输入输出错误，负错误原样交回并停止搜索。
            cb(op->retval >= 0 ? -EIO : op->retval, 0);
            return;
        }
        // 按版本覆盖范围记录探测结果，后续分配和写入可复用。
        known_versions[op->offset / ino_block_size] = op->version;
        // 非零版本表示该处已发生过写入。
        if (op->version != 0)
        {
            // 尚未找到空闲上界时继续向远处探测。
            if (phase == 1)
                // 下一探测块号依次取零、一、三、七等位置。
                find_size((min+1)*2 - 1, 0, 1, cb);
            else
                // 二分中点已有版本，保留右侧区间继续找尾部。
                find_size((min+max)/2, max, 2, cb);
        }
        else
        {
            // 扩张时首次读到零版本便转入二分阶段。
            if (phase == 1)
                // 以上次探测位置和当前空位置作为搜索边界。
                find_size((min+1)/2 - 1, min, 2, cb);
            else
                // 二分中点为空时收紧上界，继续检查左侧区间。
                find_size(min, (min+max)/2, 2, cb);
        }
        // 下一轮已取得独立参数，本轮读缓冲可以释放。
        free(op->iov.buf[0].iov_base);
        // 正常探测分支结束后销毁本轮集群请求。
        delete op;
    };
    // 提交读请求，索引长度要等递归探测收敛后才能确定。
    cli->execute(op);
}

// 按节点偏移一次唤醒一个等待修改结束的操作。
void kv_db_t::run_continue_update(uint64_t offset)
{
    // 只寻找等待当前键值块的回调。
    auto b_it = continue_update.find(offset);
    // 没有等待者时无需继续传递唤醒。
    if (b_it != continue_update.end())
    {
        // 先复制回调，移除队列元素后仍可调用。
        auto cb = b_it->second;
        // 先出队再执行，防止回调重入时重复取到自己。
        continue_update.erase(b_it);
        // 等待者醒来后自行重新核对节点和版本。
        cb();
    }
}

// 结束节点的一次修改占用，最后离开的修改者负责唤醒。
void kv_db_t::stop_updating(kv_block_t *blk)
{
    // 释放前应仍持有一次修改计数。
    assert(blk->updating > 0);
    // 扣除本轮持有的节点占用。
    blk->updating--;
    // 仍有修改者时不能把节点交给下一名等待者。
    if (!blk->updating)
        // 按节点字节偏移唤醒一个待续操作。
        run_continue_update(blk->offset);
}

// 缓存节点移除或换位置前同步删除分层索引。
static void del_block_level(kv_db_t *db, kv_block_t *blk)
{
    // 按层号和节点编号还原登记键，避免淘汰扫描命中旧地址。
    db->block_levels.erase((((uint64_t)(db->base_block_level+blk->level) & 0xFFFF) << (64-LEVEL_BITS)) | (blk->offset/db->kv_block_size));
}

// 为新载入或新分配的节点建立分层淘汰入口。
static void add_block_level(kv_db_t *db, kv_block_t *blk)
{
    // 把层号编码在高位，同一层内按节点编号排序。
    db->block_levels.insert((((uint64_t)(db->base_block_level+blk->level) & 0xFFFF) << (64-LEVEL_BITS)) | (blk->offset/db->kv_block_size));
}

// 观察到更高版本时使共享该版本范围的旧缓存失效。
static void invalidate(kv_db_t *db, uint64_t offset, uint64_t version)
{
    // 相同或更旧的读结果不应撤销已经掌握的新状态。
    if (db->known_versions[offset/db->ino_block_size] < version)
    {
        // 先前视为空闲的范围现在已有版本，原分配判断不再可靠。
        if (db->known_versions[offset/db->ino_block_size] == 0)
        {
            // 停止从该范围继续领取新节点。
            db->clear_allocation_block(offset);
        }
        // 从目标 inode 块的首字节开始查找缓存节点。
        auto b_it = db->block_cache.lower_bound(offset/db->ino_block_size * db->ino_block_size);
        // 依偏移顺序扫描，遇到下一个版本范围便停止。
        while (b_it != db->block_cache.end() && b_it->first/db->ino_block_size == offset/db->ino_block_size)
        {
            // 正在修改的节点仍被异步回调引用，不能直接销毁。
            if (b_it->second.updating > 0)
            {
                // do not forget blocks during modification
                // but we have to remember the fact that they're not valid anymore
                // because otherwise, if we keep `updating` flag more than just during
                // the write_block() operation, we may end up modifying an outdated
                // version of the block in memory
                // 保留对象但标记内容过期，后续写入会据此拒绝旧镜像。
                b_it->second.invalidated = true;
                // 跳过仍被占用的节点，继续检查同范围其他缓存。
                b_it++;
            }
            else
            {
                // 未被修改者持有的旧节点可以立即移除。
                auto blk = &b_it->second;
                // 先清除分层索引，避免保留失效的淘汰入口。
                del_block_level(db, blk);
                // 删除缓存时让扫描位置前进到下一个节点。
                db->block_cache.erase(b_it++);
            }
        }
        // 同范围旧缓存处理完毕后公布较新的已知版本。
        db->known_versions[offset/db->ino_block_size] = version;
    }
}

// 从分层索引末端取得缓存中最大的层号。
static uint64_t get_max_level(kv_db_t *db)
{
    auto el_it = db->block_levels.end();
    // 没有任何层级记录时无需启动向上淘汰。
    if (el_it == db->block_levels.begin())
    {
        // 返回零使淘汰循环跳过根层。
        return 0;
    }
    // 有序集合末项携带当前最大的层号。
    el_it--;
    // 移去低位节点编号，只保留层级信息。
    return (*el_it >> (64-LEVEL_BITS));
}

// 缓存超过预算时优先从深层抽样淘汰较早使用的空闲节点。
static void try_evict(kv_db_t *db)
{
    // Evict blocks from cache based on memory limit and block level
    // 预算不超过十块时禁用此轮淘汰，未超预算也直接返回。
    if (db->cache_max_blocks <= 10 || db->block_cache.size() <= db->cache_max_blocks)
    {
        return;
    }
    // 由最深缓存层向上扫描，零号根层不参与。
    for (uint64_t evict_level = get_max_level(db); evict_level > 0; evict_level--)
    {
        // Do <evict_attempts_per_level> eviction attempts at random block positions per each block level
        // 每层限制随机起点次数，避免一次回收长期占用执行路径。
        for (int attempt = 0; attempt < db->evict_attempts_per_level; attempt++)
        {
            // 定位该层可能出现的第一个节点。
            auto start_it = db->block_levels.lower_bound(evict_level << (64-LEVEL_BITS));
            // 下一层起点作为当前层的排他结束位置。
            auto end_it = db->block_levels.lower_bound((evict_level+1) << (64-LEVEL_BITS));
            // 空层没有候选项，跳过本次抽样。
            if (start_it == end_it)
                continue;
            // 回退到本层实际存在的最后一个节点。
            end_it--;
            // 仅有一个节点时跳过，避免按零跨度取随机位置。
            if (start_it == end_it)
                continue;
            // 在首尾编号之间选一个随机起点。
            auto random_pos = *start_it + (lrand48() % (*end_it - *start_it));
            // 从不小于随机位置的首个实际节点开始扫描。
            auto random_it = db->block_levels.lower_bound(random_pos);
            // 单独累计本次抽样未能淘汰的次数。
            int misses = 0;
            // 标记是否已绕回层首，防止一轮重复扫描。
            bool wrapped = false;
            // 只在缓存仍超额且未达到失败次数限制时继续回收。
            while (db->block_cache.size() > db->cache_max_blocks &&
                (db->evict_max_misses <= 0 || misses < db->evict_max_misses))
            {
                // 走到集合末尾或下一层时需要回到本层开头。
                if (random_it == db->block_levels.end() || (*random_it >> (64-LEVEL_BITS)) > evict_level)
                {
                    // 已经绕回一次后再次越界便结束本次尝试。
                    if (wrapped)
                        break;
                    // 重新定位本层首项，之前的删除可能改变起点。
                    random_it = db->block_levels.lower_bound(evict_level << (64-LEVEL_BITS));
                    // 后续扫描到原随机起点时应当停止。
                    wrapped = true;
                }
                // 绕回后已经覆盖起点之前的全部候选。
                else if (wrapped && *random_it >= random_pos)
                    break;
                // 去掉层号并乘节点大小，恢复缓存使用的字节偏移。
                auto b_it = db->block_cache.find((*random_it & NO_LEVEL_MASK) * db->kv_block_size);
                auto blk = &b_it->second;
                // 只删除没有修改占用且本访问周期未使用的缓存节点。
                if (b_it != db->block_cache.end() && !blk->updating && blk->usage < db->usage_counter)
                {
                    // 释放选中节点的键值数据。
                    db->block_cache.erase(b_it);
                    // 同步移除层级入口并继续查看后继节点。
                    db->block_levels.erase(random_it++);
                }
                else
                {
                    // 遇到活跃或近期访问节点时保留它并向后查找。
                    random_it++;
                    // 本次未能释放空间，计入抽样失败上限。
                    misses++;
                }
            }
            // 已回到预算以内时不再访问更高层。
            if (db->block_cache.size() <= db->cache_max_blocks)
            {
                return;
            }
        }
    }
}

// 按复查策略取得缓存节点，必要时先查版本再重读完整块。
static void get_block(kv_db_t *db, uint64_t offset, int cur_level, int recheck_policy, std::function<void(int, int)> cb)
{
    // 通过索引内字节偏移寻找现有节点。
    auto b_it = db->block_cache.find(offset);
    // 允许复用未失效缓存、仅复查叶时的非普通叶，或正在修改的节点。
    if (b_it != db->block_cache.end() && (recheck_policy == KV_RECHECK_NONE && !b_it->second.invalidated ||
        recheck_policy == KV_RECHECK_LEAF && b_it->second.type != KV_LEAF && !b_it->second.invalidated ||
        b_it->second.updating > 0))
    {
        // 缓存命中后还要判断此次访问是否必须等待修改完成。
        auto blk = &b_it->second;
        // 等待策略遇到在途修改时不能直接把当前内容交给查找者。
        if (blk->updating > 0 && recheck_policy == KV_RECHECK_WAIT)
        {
            // Wait until block update stops
            // 按节点偏移挂起此次读取，保存唤醒所需的独立地址。
            db->continue_update.emplace(blk->offset, [=, blk_offset = blk->offset]()
            {
                // 重新进入读块流程，复查等待期间可能改变的缓存状态。
                get_block(db, offset, cur_level, recheck_policy, cb);
                // 本次读取重新启动后再转交同一节点的下一名等待者。
                db->run_continue_update(blk_offset);
            });
            // 挂起期间不提交额外集群读，也不提前通知结果。
            return;
        }
        // Block already in cache, we can proceed
        // 本次复用使节点进入当前访问周期。
        blk->usage = db->usage_counter;
        // 快速命中统一返回修改标志，范围冲突时据此选择等待重查。
        cb(0, BLK_UPDATING);
        return;
    }
    // 缓存不能直接使用时创建独立读请求。
    cluster_op_t *op = new cluster_op_t;
    // 读取节点内容或仅请求该位置的版本。
    op->opcode = OSD_OP_READ;
    // 读请求绑定当前数据库所在的 inode。
    op->inode = db->inode_id;
    // 按传入的节点起始字节偏移定位。
    op->offset = offset;
    // 已有有效且未修改的缓存时只需检查共享版本。
    if (b_it != db->block_cache.end() && !b_it->second.invalidated && !b_it->second.updating)
    {
        // just recheck version - it's cheaper than re-reading the block
        // 零长度读取省去传输节点正文。
        op->len = 0;
    }
    else
    {
        // 缺失或失效的节点需要读回完整定长内容。
        op->len = db->kv_block_size;
        // 接收缓冲一直保留到本次集群读完成。
        op->iov.push_back(malloc_or_die(op->len), op->len);
    }
    // 读完成时重新检查缓存，期间可能已经有其他操作写回。
    op->callback = [=](cluster_op_t *op)
    {
        // 实际读取长度不符时不能继续解析或认可缓存。
        if (op->retval != op->len)
        {
            // error
            // 只有完整块读取才分配了正文缓冲。
            if (op->len)
                free(op->iov.buf[0].iov_base);
            // 短读转为输入输出错误，失败不宣称节点已经刷新。
            cb(op->retval >= 0 ? -EIO : op->retval, BLK_NOCHANGE);
            // 错误已经交付，释放集群读请求。
            delete op;
            return;
        }
        // 先按返回版本清理同一 inode 块内的陈旧节点。
        invalidate(db, op->offset, op->version);
        // 失效处理可能删除原缓存项，必须按偏移重新查找。
        auto blk_it = db->block_cache.find(op->offset);
        // 缓存版本不早于读结果且仍有效，或节点正被修改时保留现有对象。
        if (blk_it != db->block_cache.end() &&
            // read may start BEFORE update and end AFTER update, in this case known will be > returned version
            (db->known_versions[op->offset/db->ino_block_size] >= op->version && !blk_it->second.invalidated || blk_it->second.updating > 0))
        {
            // 使用回调时刻的缓存节点，避免旧读覆盖更新后的内容。
            auto blk = &db->block_cache.at(op->offset);
            // 读请求发出后才开始的修改也要遵守等待策略。
            if (blk->updating > 0 && recheck_policy == KV_RECHECK_WAIT)
            {
                // Wait until block update stops
                // 挂起前先释放这次不再采用的读回数据。
                if (op->len)
                    free(op->iov.buf[0].iov_base);
                // 重试会创建自己的请求，本次请求可提前销毁。
                delete op;
                // 将等待读取登记到当前节点的修改完成队列。
                db->continue_update.emplace(blk->offset, [=, blk_offset = blk->offset]()
                {
                    // 醒来后重新检查版本和完整块是否仍可用。
                    get_block(db, offset, cur_level, recheck_policy, cb);
                    // 继续传递该偏移上的等待通知。
                    db->run_continue_update(blk_offset);
                });
                return;
            }
            // 保留的缓存节点记为本周期已访问。
            blk->usage = db->usage_counter;
            // 区分仍有修改在途与版本核验后内容未变两种结果。
            cb(0, blk->updating > 0 ? BLK_UPDATING : BLK_NOCHANGE);
        }
        else
        {
            // 仅查版本后缓存已不可用，必须再取一次节点正文。
            if (!op->len)
            {
                // Version check failed, re-read block
                // 不再使用本次零长度探测请求。
                delete op;
                // 重新走读块分支，让缺失或失效状态触发完整读取。
                get_block(db, offset, cur_level, recheck_policy, cb);
                return;
            }
            // 为实际读回的节点取得可填充的缓存位置。
            auto blk = &db->block_cache[op->offset];
            // 若旧对象还在，先清掉旧层级和残留字段。
            if (blk_it != db->block_cache.end())
            {
                // 旧层级可能不同，重建前先撤销其索引。
                del_block_level(db, blk);
                // 清空旧记录和暂存动作，满足解析器对新节点的要求。
                *blk = {};
            }
            // 按固定块长解码，根偏移允许出现尚未初始化的空内容。
            int err = blk->parse(op->offset, (uint8_t*)op->iov.buf[0].iov_base, op->len, op->offset == 0);
            // 解析成功后才把新节点登记为可用缓存。
            if (err == 0)
            {
                // 采用此次查树到达的相对层号。
                blk->level = cur_level;
                // 新载入节点在当前周期内免于普通淘汰。
                blk->usage = db->usage_counter;
                // 将新节点加入按层检索的淘汰集合。
                add_block_level(db, blk);
                // 告知查找者本层刚刚重载，供范围冲突时判断重试。
                cb(0, BLK_RELOADED);
            }
            else
            {
                // 解析失败不能留下部分填充的节点。
                db->block_cache.erase(op->offset);
                // 把空块或格式错误交给当前操作按场景解释。
                cb(err, BLK_NOCHANGE);
            }
            // 完整块加载路径结束后尝试回收超预算缓存。
            try_evict(db);
        }
        // 仅有正文的读请求需要释放接收缓冲。
        if (op->len)
            free(op->iov.buf[0].iov_base);
        // 本轮读取及回调处理完毕，释放请求对象。
        delete op;
    };
    // 把读取交给共享集群客户端，结果从上面的回调返回。
    db->cli->execute(op);
}

// 首次执行时登记活动数并选择查找、更新或遍历入口。
void kv_op_t::exec()
{
    // 同一请求再次启动时不重复计数或派发。
    if (started)
        return;
    // 标记操作已经进入生命周期，析构时据此判断是否需要结算。
    started = true;
    // 先计入活动操作，使随后的早退也能统一走完成路径。
    db->active_ops++;
    // 未打开或正在关闭的数据库不再接收新请求。
    if (!db->inode_id || db->closing)
    {
        // 通过统一结算路径返回参数错误。
        finish(-EINVAL);
        return;
    }
    // 每启动一次操作推进访问计数，达到配置阈值便换周期。
    if (++db->evict_unused_counter >= db->evict_unused_age)
    {
        // 新周期从零次已启动操作重新累计。
        db->evict_unused_counter = 0;
        // 旧周期未再次访问的节点随后可成为淘汰候选。
        db->usage_counter++;
    }
    // 根层相对编号由当前数据库层级基准换算。
    cur_level = -db->base_block_level;
    // 遍历需要保留祖先路径，以便读完叶块后回溯。
    if (opcode == KV_LIST)
    {
        // 清除旧路径并把零偏移根作为第一个入口。
        path.clear();
        path.push_back((kv_path_t){ .offset = 0 });
    }
    // 普通点查初始复查叶块，其他操作先允许复用已有缓存。
    recheck_policy = (opcode == KV_GET ? KV_RECHECK_LEAF : KV_RECHECK_NONE);
    // 两类点查共用下探逻辑，仅缓存复查要求不同。
    if (opcode == KV_GET || opcode == KV_GET_CACHED)
        // 从当前根位置开始按键查找。
        get();
    // 写入和删除都先建立带版本的查找路径。
    else if (opcode == KV_SET || opcode == KV_DEL)
        // 进入可处理分裂及版本冲突的更新流程。
        update();
    // 遍历启动只准备状态，调用者请求下一项时才取块。
    else if (opcode == KV_LIST)
    {
        // Do nothing, next() does everything
    }
    else
        // 未知操作码通过完成回调报告未实现。
        finish(-ENOSYS);
}

// 操作提前销毁时补结算尚未由完成路径扣除的活动数。
kv_op_t::~kv_op_t()
{
    // 只处理已启动且没有结束的操作，避免完成后重复扣减。
    if (started && !done)
    {
        // 先记录已结束，再让数据库看到活动数变化。
        done = true;
        // 提前关闭遍历也会释放它持有的活动名额。
        db->active_ops--;
        // 如果正在等待关闭且这是最后一个操作，可以继续清理。
        if (!db->active_ops && db->closing)
            // 使用先前保存的通知函数完成数据库关闭。
            db->close(db->on_close);
    }
}

// 统一交付最终状态，兼顾回调可能立即销毁当前操作的情况。
void kv_op_t::finish(int res)
{
    // 先保存数据库指针，结果回调之后不能再依赖操作对象。
    auto db = this->db;
    // 公开接口从操作中读取最终返回码。
    this->res = res;
    // 标记已结算，避免回调删除对象时析构函数再次扣数。
    this->done = true;
    // 先扣活动数，使回调内发起的关闭看到最新状态。
    db->active_ops--;
    // 复制回调再调用，允许包装层在通知过程中释放本操作。
    (std::function<void(kv_op_t *)>(callback))(this);
    // 用户回调可能启动新操作，返回后再次检查关闭条件。
    if (!db->active_ops && db->closing)
        // 没有剩余活动操作时交付延迟的关闭通知。
        db->close(db->on_close);
}

// 逐层查找目标键，直到取得叶内值或确认失败。
void kv_op_t::get()
{
    // 按当前偏移、相对层号和复查策略取得一个节点。
    get_block(db, cur_block, cur_level, recheck_policy, [=](int res, int refresh)
    {
        // 点查允许直接跟随临时右链，无需先修复父索引。
        res = handle_block(res, refresh, false);
        // 下探、横移和重新查根都通过再次取块继续。
        if (res == -EAGAIN)
        {
            // 使用路由判断已更新的位置发起下一步查找。
            get();
        }
        // 空块需要按是否位于根偏移区分含义。
        else if (res == -ENOTBLK)
        {
            // 非根位置已有索引指向它，空内容说明引用异常。
            if (cur_block != 0)
            {
                fprintf(stderr, "K/V: Hit empty block %ju while searching\n", cur_block);
                // 把指向空子块的路径报告为格式错误。
                finish(-EILSEQ);
            }
            else
                // 空根表示尚无任何记录，点查返回键不存在。
                finish(-ENOENT);
        }
        // 其他读取或路由错误无需继续查找。
        else if (res < 0)
        {
            // 将原错误传回点查调用者。
            finish(res);
        }
        else
        {
            // 路由成功意味着当前缓存项是可查找的叶节点。
            auto blk = &db->block_cache.at(cur_block);
            // 叶内按完整键匹配，不能以相邻下界代替。
            auto kv_it = blk->data.find(key);
            // 范围正确但没有该条记录时返回缺键。
            if (kv_it == blk->data.end())
            {
                // 让调用者区分查无此键与底层读失败。
                finish(-ENOENT);
            }
            else
            {
                // 命中记录后准备成功结果。
                this->res = 0;
                // 先复制值到操作对象，回调无需继续持有缓存迭代器。
                this->value = kv_it->second;
                // 通过公开读回调交付已保存的值。
                finish(0);
            }
        }
    });
}

// 核验当前节点覆盖范围，并为点查、修改和遍历选择下一跳。
int kv_op_t::handle_block(int res, int refresh, bool stop_on_split)
{
    // 读取失败时缓存中未必存在当前节点。
    if (res < 0)
    {
        // 保留原错误交由具体操作解释。
        return res;
    }
    // 累积沿途刷新标志，范围不符时据此判断是否遇到并发变化。
    this->updating_on_path = this->updating_on_path | refresh;
    // 读块成功后以当前位置取得实际路由数据。
    auto blk = &db->block_cache.at(cur_block);
    // 修改和遍历需要保留路径版本，单键读无需回溯。
    if (opcode != KV_GET && opcode != KV_GET_CACHED)
    {
        // Track the whole path and versions of all blocks during update
        // and recheck parent blocks if their versions change. This is required
        // because we have to handle parallel splits of parent blocks correctly
        // 当前节点应已在下探前登记到路径末端。
        assert(path.size() > 0);
        // 记录当前版本，已失效对象记零以便写前识别。
        path[path.size()-1].version = blk->invalidated ? 0 : db->known_versions[cur_block/db->ino_block_size];
    }
    // 键落在下界之前或达到非空上界时，当前路径已无法定位它。
    if (key < blk->key_ge || blk->key_lt.size() && key >= blk->key_lt)
    {
        // We got an unrelated block - recheck the whole chain from the beginning
        // May happen during split:
        // 1) Initially parent P points to block A, A contains [a, b)
        // 2) New block B = [c, b)
        // 3) P = ->A + ->B
        // 4) A = [a, c)
        // We may read P on step (1), get a link to A, and read A on step (4).
        // It will miss data from [c, b).
        // Retry once. If we don't see any updates after retrying - fail with EILSEQ.
        // 已重查且本轮沿途未观察到变化时，将重复越界视为异常。
        bool fatal = !this->updating_on_path && this->retry > 0;
        if (fatal || db->log_level > 0)
        {
            fprintf(stderr, "K/V: %sgot unrelated block %ju: key=%s range=[%s, %s) from=[%s, %s)\n",
                fatal ? "Error: " : "Warning: read/update collision: ",
                cur_block, key.c_str(), blk->key_ge.c_str(), blk->key_lt.c_str(), prev_key_ge.c_str(), prev_key_lt.c_str());
            if (fatal)
            {
                blk->dump(db->base_block_level);
            }
        }
        // 下一轮默认核验整个路径，避免继续复用错误的父节点。
        this->recheck_policy = KV_RECHECK_ALL;
        // 遇到重载或修改标志时允许重新建立判断依据。
        if (this->updating_on_path)
        {
            // 沿途出现修改标志时，下一轮应等待相关节点结束修改。
            if (this->updating_on_path & BLK_UPDATING)
            {
                // Wait for "updating" blocks on next run
                // 采用等待策略，减少反复读到正在变化的节点。
                this->recheck_policy = KV_RECHECK_WAIT;
            }
            // 新一轮重新累计路径变化，不沿用本轮标志。
            this->updating_on_path = 0;
            // 观察到变化时重置无变化重查次数。
            this->retry = 0;
        }
        // 没有变化且已经重查过一次，继续查找不能解释范围错误。
        else if (this->retry > 0)
        {
            // 终止此次操作并向调用者报告不一致的索引路径。
            return -EILSEQ;
        }
        else
        {
            // 首次无变化越界时为下一轮重新收集刷新状态。
            this->updating_on_path = 0;
            // 记下已经使用一次无变化重查机会。
            this->retry++;
        }
        // 舍弃旧父节点给出的范围，避免影响从根重新判断。
        prev_key_ge = prev_key_lt = "";
        // 按最新层级基准重新确定根层。
        cur_level = -db->base_block_level;
        // 从固定零偏移重新查树。
        cur_block = 0;
        // 保留路径的操作还要丢弃原有祖先和版本。
        if (opcode != KV_GET && opcode != KV_GET_CACHED)
        {
            // 移除已经证明不适用的路径。
            path.clear();
            // 重新登记根节点，后续回调再填入版本。
            path.push_back((kv_path_t){ .offset = 0 });
        }
        // 通知对应操作从新的当前位置继续取块。
        return -EAGAIN;
    }
    // 修改遇到分裂节点且父范围仍覆盖右半区时，先补父索引。
    if (stop_on_split && (blk->type == KV_LEAF_SPLIT || blk->type == KV_INT_SPLIT) &&
        (prev_key_lt == "" || prev_key_lt > blk->right_half))
    {
        // 用专门返回值把未完成分裂交给更新恢复路径。
        return -ECHILD;
    }
    // 目标位于右半区时可借临时右链横向移动。
    else if ((blk->type == KV_INT_SPLIT || blk->type == KV_LEAF_SPLIT) && key >= blk->right_half)
    {
        // 切换到右块的最终字节偏移，不增加树深度。
        cur_block = blk->right_half_block;
        // 修改和遍历还需让路径末项指向横移后的节点。
        if (opcode != KV_GET && opcode != KV_GET_CACHED)
        {
            assert(path.size() > 0);
            // 同层替换末项地址，保留其余祖先路径。
            path[path.size()-1].offset = cur_block;
            // 右块尚未读取，不能沿用左块的版本。
            path[path.size()-1].version = 0;
        }
        // 右半区从分隔键开始，继承原节点的排他上界。
        prev_key_ge = blk->right_half;
        prev_key_lt = blk->key_lt;
        // 要求调用者继续读取右半区。
        return -EAGAIN;
    }
    // 已经位于可容纳目标键的叶块时无需再下探。
    else if (blk->type == KV_LEAF || blk->type == KV_LEAF_SPLIT)
    {
        // 返回成功，让具体操作执行叶内查找或变更。
        return 0;
    }
    else
    {
        // 寻找首个大于目标键的下界，其前一项才是负责的子树。
        auto child_it = blk->data.upper_bound(key);
        // 若连第一项下界都大于目标键，就没有合法子树可选。
        if (child_it == blk->data.begin())
        {
            fprintf(stderr, "K/V: Internal block %ju misses boundary for %s\n", cur_block, key.c_str());
            // 缺少覆盖目标的索引项时报告格式错误。
            return -EILSEQ;
        }
        // 后继下界限定子树右端，末项则取分隔键或本节点上界。
        auto m = child_it == blk->data.end()
            ? (blk->type == KV_LEAF_SPLIT || blk->type == KV_INT_SPLIT
                ? blk->right_half : blk->key_lt) : child_it->first;
        // 退到不大于目标键的最大下界，等于边界的键归入该子树。
        child_it--;
        // 内部项必须恰好保存一个八字节子块偏移。
        if (child_it->second.size() != sizeof(uint64_t))
        {
            fprintf(stderr, "K/V: Internal block %ju reference is not 8 byte long\n", cur_block);
            blk->dump(db->base_block_level);
            // 拒绝把长度错误的值解释成子节点地址。
            return -EILSEQ;
        }
        // Track left and right boundaries which have led us to cur_block
        // 保留本次路由采用的下界供下一层校验。
        prev_key_ge = child_it->first;
        // 记录父节点给出的上界，用于判断子块分裂是否已经登记。
        prev_key_lt = m;
        // 真正下探一层时才递增相对层号。
        cur_level++;
        // 从内部项的二进制值恢复子块字节偏移。
        cur_block = *((uint64_t*)child_it->second.data());
        // 有回溯需求的操作要把新子节点追加到路径。
        if (opcode != KV_GET && opcode != KV_GET_CACHED)
        {
            // 先记录地址，待下一次读取成功再记录版本。
            path.push_back((kv_path_t){ .offset = cur_block });
        }
        // 当前仅完成路由，调用者需要继续取得子节点。
        return -EAGAIN;
    }
    return 0;
}

// 按已有记录的编码字节量选取近半分界，叶节点可缩短分隔键。
static std::string find_splitter(kv_db_t *db, kv_block_t *blk)
{
    // 从当前节点总占用开始估算左半区剩余大小。
    uint32_t new_size = blk->data_size;
    // 从最大键一端向前寻找右半区首项。
    auto d_it = blk->data.end();
    // 左侧估计仍超过半块时逐条移出尾部记录。
    while (d_it != blk->data.begin() && new_size > db->kv_block_size/2)
    {
        // 把前一条记录纳入候选右半区。
        d_it--;
        // 按实际编码长度扣减，长值对分隔位置影响更大。
        new_size -= kv_block_t::kv_size(d_it->first, d_it->second);
    }
    // 分界两侧都应保留至少一条原记录。
    assert(d_it != blk->data.begin() && d_it != blk->data.end());
    // 内部节点的分界必须保留右侧第一项原有的子树下界。
    if (blk->type != KV_LEAF && blk->type != KV_LEAF_SPLIT)
    {
        // 直接返回右半区首个完整索引键。
        return d_it->first;
    }
    // 叶块用左右相邻键确定足以区分两侧的前缀。
    auto prev_it = std::prev(d_it);
    int i = 0;
    // 逐字节寻找左右键的最长公共前缀。
    while (i < d_it->first.size() && i < prev_it->first.size() && d_it->first[i] == prev_it->first[i])
    {
        // 相同部分继续延长，直到遇到差异或较短键结束。
        i++;
    }
    // 保留右键到首个不同字节，使分隔键大于左侧末键。
    auto separator = i < d_it->first.size() ? d_it->first.substr(0, i+1) : d_it->first;
    // 将分隔键同时用于拆分记录和建立父索引。
    return separator;
}

// 按 inode 块版本串行写出节点，统一处理等待者和写回结果。
static void write_block(kv_db_t *db, kv_block_t *blk, std::function<void(int)> cb)
{
    // 节点在等待或准备期间已失效时不能提交旧内容。
    if (blk->invalidated)
    {
        // Cancel all writes into the same inode block
        // 查找所有共享这一版本范围的排队写请求。
        auto b_it = db->continue_write.find(blk->offset/db->ino_block_size);
        // 仅取消同一 inode 块的写，其他范围继续独立提交。
        while (b_it != db->continue_write.end() && b_it->first == blk->offset/db->ino_block_size)
        {
            // 保留等待者的回调，随后可安全从队列删除。
            auto cont = b_it->second;
            // 先出队再回调，避免重试重入时再次取消同一项。
            db->continue_write.erase(b_it++);
            // 以中断结果通知排队者重新确认写入依据。
            cont.cb(-EINTR);
        }
        // 当前写也没有提交，由上层选择重新查树或换位置。
        cb(-EINTR);
        return;
    }
    // 按 inode 块编号取得本地在途目标版本。
    auto & new_version = db->new_versions[blk->offset/db->ino_block_size];
    // 已有非零目标版本时，另一节点也不能同时按旧版本提交。
    if (new_version != 0)
    {
        // Wait if block is being modified
        // 保存节点和完成回调，等待前序写更新已知版本。
        db->continue_write.emplace(blk->offset/db->ino_block_size, (kv_continue_write_t){ .blk = blk, .cb = cb });
        // 排队后停止本轮提交，避免生成重复目标版本。
        return;
    }
    // 用已知版本加一作为本次条件写要求的目标版本。
    new_version = 1+db->known_versions[blk->offset/db->ino_block_size];
    // 为即将提交的完整节点镜像创建集群请求。
    auto op = new cluster_op_t;
    // 按写操作提交，非零版本会进入客户端条件写路径。
    op->opcode = OSD_OP_WRITE;
    // 目标是当前数据库绑定的索引 inode。
    op->inode = db->inode_id;
    // 写入范围从该键值节点的字节偏移开始。
    op->offset = blk->offset;
    // 把本地预留的目标版本传给集群客户端。
    op->version = new_version;
    // 即使只改一个值也写出完整定长节点。
    op->len = db->kv_block_size;
    // 单独分配写缓冲，使缓存中的旧记录可保留到回调。
    op->iov.push_back(malloc_or_die(op->len), op->len);
    // 把暂存动作和原记录合成镜像，容量判断失准会在此暴露。
    if (!blk->serialize((uint8_t*)op->iov.buf[0].iov_base, op->len))
    {
        blk->dump(db->base_block_level);
        uint64_t old_size = blk->data_size;
        blk->set_data_size();
        fprintf(stderr, "K/V: block %ju (ptr=%jx) grew too large: tracked %ju, but real is %u bytes\n",
            blk->offset, (uint64_t)blk, old_size, blk->data_size);
        // 编码超出固定块长被视为内部不变量破坏，直接终止进程。
        abort();
        return;
    }
    // 集群写返回后先释放版本占用，再处理同范围等待请求。
    op->callback = [db, blk, cb](cluster_op_t *op)
    {
        // 移除在途目标，允许后续写按更新后的版本重新提交。
        db->new_versions.erase(blk->offset/db->ino_block_size);
        // 集群请求已经结束，可以释放整块编码缓冲。
        free(op->iov.buf[0].iov_base);
        // 完整写返回成功，正数短写转成输入输出错误，其他值沿用返回码。
        int res = op->retval == op->len ? 0 : (op->retval > 0 ? -EIO : op->retval);
        // 成功路径更新版本后方可启动同一范围的下一笔写。
        if (res == 0)
        {
            // 本节点已按此次提交结果恢复有效状态。
            blk->invalidated = false;
            // 将本次写版本作为同一 inode 块后续条件写的依据。
            db->known_versions[blk->offset/db->ino_block_size] = op->version;
            // 寻找共享该版本范围的下一名等待者。
            auto b_it = db->continue_write.find(blk->offset/db->ino_block_size);
            // 有排队写时只启动其中一笔，维持范围内串行提交。
            if (b_it != db->continue_write.end())
            {
                // 取出待写节点及其原始完成回调。
                auto cont = b_it->second;
                // 移除等待记录后再进入可能同步完成的写路径。
                db->continue_write.erase(b_it++);
                // 下一笔写重新检查失效标志并根据新版本生成请求。
                write_block(db, cont.blk, cont.cb);
            }
        }
        else
        {
            // Cancel all writes into the same inode block
            // 写失败时查找依赖同一版本序列的排队操作。
            auto b_it = db->continue_write.find(blk->offset/db->ino_block_size);
            // 逐一结束本范围内的等待写，避免继续使用未确认的版本。
            while (b_it != db->continue_write.end() && b_it->first == blk->offset/db->ino_block_size)
            {
                // 复制待通知对象以便安全移出队列。
                auto cont = b_it->second;
                // 先移除当前等待记录，再把错误交给对应调用者。
                db->continue_write.erase(b_it++);
                // 等待者收到同一失败原因，自行决定是否重试。
                cont.cb(res);
            }
        }
        // 集群请求不再使用，释放后再交付本节点结果。
        delete op;
        // 上层根据写结果提交缓存变更、丢弃节点或重新定位。
        cb(res);
    };
    // 向集群客户端提交条件写，函数返回不代表节点已经写成。
    db->cli->execute(op);
}

// 为分裂的一侧建立独立缓存节点，同时合入属于该侧的新记录。
static kv_block_t *create_new_block(kv_db_t *db, kv_block_t *old_blk, const std::string & separator,
    const std::string & added_key, const std::string & added_value, bool right)
{
    // 先从分配器取得新节点的候选字节位置。
    auto new_offset = db->alloc_block();
    // 在缓存中创建由后续异步写持有的节点对象。
    auto blk = &db->block_cache[new_offset];
    // 新节点记为当前周期使用，避免刚建立便被淘汰。
    blk->usage = db->usage_counter;
    // 左右两半位于原节点所在的同一层。
    blk->level = old_blk->level;
    // 新节点保留叶或内部角色，初始不携带旧临时右链。
    blk->type = old_blk->type == KV_LEAF_SPLIT || old_blk->type == KV_LEAF ? KV_LEAF : KV_INT;
    // 绑定本轮分配所得的候选地址。
    blk->offset = new_offset;
    // 新节点在写入和建立引用期间保持修改占用。
    blk->updating++;
    // 右半区从分隔键开始，左半区继承原下界。
    blk->key_ge = right ? separator : old_blk->key_ge;
    // 左半区到分隔键为止，右半区继承原上界。
    blk->key_lt = right ? old_blk->key_lt : separator;
    // 按分隔键截取原记录，等于分隔键的项归右侧。
    blk->data.insert(right ? old_blk->data.lower_bound(separator) : old_blk->data.begin(),
        right ? old_blk->data.end() : old_blk->data.lower_bound(separator));
    // 只有包含目标键的那一半才合入当前写入。
    if ((added_key >= separator) == right)
        // 在新映射中插入或覆盖目标值。
        blk->data[added_key] = added_value;
    // 根据新的范围和记录集合计算真实编码大小。
    blk->set_data_size();
    // 登记节点层级，失败或换址时再同步撤销。
    add_block_level(db, blk);
    // 把仍处于更新状态的节点交给新块写入路径。
    return blk;
}

// 新块写可能因地址冲突迁移，回调返回最终节点指针。
static void write_new_block(kv_db_t *db, kv_block_t *blk, std::function<void(int, kv_block_t *)> cb);

// 候选位置已被占用时迁移新块内容并重新尝试条件写。
static void place_again(kv_db_t *db, kv_block_t *blk, std::function<void(int, kv_block_t *)> cb)
{
    // 保存原缓存键，换址后不再使用旧节点指针。
    auto old_offset = blk->offset;
    // 为同一组待写记录重新申请空闲位置。
    auto new_offset = db->alloc_block();
    // 迁移前先撤销原地址对应的层级索引。
    del_block_level(db, blk);
    // 交换缓存对象，把数据、边界和修改占用一起移到新位置。
    std::swap(db->block_cache[new_offset], db->block_cache[old_offset]);
    // 删除旧偏移对应的占位项。
    db->block_cache.erase(old_offset);
    // 后续回调必须持有新地址下的缓存对象。
    auto new_blk = &db->block_cache[new_offset];
    // 同步修改节点内部记录的字节偏移。
    new_blk->offset = new_offset;
    // 旧位置的失效标志不能沿用到新分配位置。
    new_blk->invalidated = false;
    // 按新地址重建层级索引。
    add_block_level(db, new_blk);
    // 从新位置继续写入，保留最初的完成通知。
    write_new_block(db, new_blk, cb);
}

// 写入尚未被树引用的新节点，发生版本冲突时判断能否原地重试。
static void write_new_block(kv_db_t *db, kv_block_t *blk, std::function<void(int, kv_block_t *)> cb)
{
    // 先使用普通条件写路径，复用版本串行和错误传播规则。
    write_block(db, blk, [=](int res)
    {
        // 每次写返回都先释放分配槽的新写占用。
        db->stop_writing_new(blk->offset);
        // 中断可能来自版本冲突，需要重新确认候选位置是否可用。
        if (res == -EINTR)
        {
            // CAS failure => re-read, then, if not zero, find position again and retry
            // 若冲突发生在 inode 块首个节点，则放弃争用整个范围。
            if (!(blk->offset % db->ino_block_size))
            {
                // Any failed write of the first block within an inode block
                // means that someone else is already allocating blocks in it,
                // so we HAVE to move to the next inode block immediately
                // 撤销该范围的后续分配资格。
                db->clear_allocation_block(blk->offset);
                // 把候选节点换到其他位置重新写入。
                place_again(db, blk, cb);
                // 迁移路径负责最终通知，当前回调不能重复完成。
                return;
            }
            // On the other hand, if the block is already "ours", then live parts
            // of it may change and we MAY recheck if the block is still zero on CAS failure
            // 非首节点可能仅因同范围其他记录更新而发生版本变化。
            cluster_op_t *op = new cluster_op_t;
            // 重新读取实际候选位置，判断其内容是否仍全零。
            op->opcode = OSD_OP_READ;
            // 复查与刚才条件写相同的索引 inode。
            op->inode = db->inode_id;
            // 精确读回发生冲突的节点起点。
            op->offset = blk->offset;
            // 检查整个键值块，不能只看块头。
            op->len = db->kv_block_size;
            // 为全零检测准备独立的完整读缓冲。
            op->iov.push_back(malloc_or_die(op->len), op->len);
            // 读回后依据内容选择原地重写、换址或结束失败。
            op->callback = [=](cluster_op_t *op)
            {
                // 无法完整读取时不能证明此处仍可分配。
                if (op->retval != op->len)
                {
                    // Read error => free the new unreferenced block and die
                    // 先移除尚未建立树引用的新节点层级记录。
                    del_block_level(db, blk);
                    // 从缓存丢弃无法继续使用的候选节点。
                    db->block_cache.erase(blk->offset);
                    // 短读转为输入输出错误，回调以空指针表示没有可用新块。
                    cb(op->retval >= 0 ? -EIO : op->retval, NULL);
                    // 失败通知后释放用于复查的读缓冲和请求。
                    free(op->iov.buf[0].iov_base);
                    delete op;
                    return;
                }
                // 用读到的版本使同范围陈旧缓存失效。
                invalidate(db, op->offset, op->version);
                // 整块仍为零时，版本变化可能来自该范围内的其他节点。
                if (is_zero(op->iov.buf[0].iov_base, db->kv_block_size))
                {
                    // OK, block is still empty, but the version apparently changed
                    // 确认当前位置仍空后解除此次版本刷新造成的失效标记。
                    blk->invalidated = false;
                    // 沿用原偏移，按最新已知版本重新提交新节点。
                    write_new_block(db, blk, cb);
                }
                else
                {
                    // Block is already occupied => place again
                    // 读到非零内容说明不能覆盖当前位置，换址后再写。
                    place_again(db, blk, cb);
                }
                // 重试路径已经接管节点，释放本次复查的临时资源。
                free(op->iov.buf[0].iov_base);
                delete op;
            };
            // 异步复查候选块，原写请求的完成通知继续等待。
            db->cli->execute(op);
        }
        // 其他写错误不走位置冲突恢复。
        else if (res != 0)
        {
            // Other failure => free the new unreferenced block and die
            // 放弃发生写错误的分配范围。
            db->clear_allocation_block(blk->offset);
            // 撤销尚未成功写入的新节点层级入口。
            del_block_level(db, blk);
            // 该节点还没有建立树引用，可以从缓存删除。
            db->block_cache.erase(blk->offset);
            // 向分裂调用者交付错误和空节点指针。
            cb(res > 0 ? -EIO : res, NULL);
        }
        else
        {
            // OK
            // 只有范围首个节点写成功才需要确认分配资格。
            if (!(blk->offset % db->ino_block_size))
            {
                // A successful first write into a new allocation block
                // confirms that it's now "locked" by us
                // 允许后续分配复用该 inode 块的剩余空间。
                db->confirm_allocation_block(blk->offset);
            }
            // 交回最终写成的节点，父级引用必须使用此时的地址。
            cb(0, blk);
        }
    });
}

// 把未被引用的候选节点写成显式空块，保留可识别的块头。
static void clear_block(kv_db_t *db, kv_block_t *blk, uint64_t version, std::function<void(int)> cb)
{
    // 清理写独立发起，不依赖已从缓存释放的节点对象。
    cluster_op_t *op = new cluster_op_t;
    // 使用整块覆盖写清除旧记录。
    op->opcode = OSD_OP_WRITE;
    // 清理目标仍是当前索引 inode。
    op->inode = db->inode_id;
    // 先保存将要移除的节点地址。
    op->offset = blk->offset;
    // 采用调用方给出的版本，分裂补偿路径传零。
    op->version = version;
    // 覆盖一个完整键值节点，避免残留部分旧记录。
    op->len = db->kv_block_size;
    // 为清理镜像分配独立缓冲。
    op->iov.push_back(malloc_or_die(op->len), op->len);
    // 先清除全部正文和记录计数。
    memset(op->iov.buf[0].iov_base, 0, op->len);
    // 在清零后的缓冲起点重新构造可识别块头。
    kv_stored_block_t *sb = (kv_stored_block_t *)op->iov.buf[0].iov_base;
    // Write non-zero data to not get mistaken when finding index size with binary search
    // 保留非零魔数，使已清理节点区别于从未写入的空间。
    sb->magic = KV_BLOCK_MAGIC;
    // 写明当前节点长度，保持块头布局一致。
    sb->block_size = db->kv_block_size;
    // 显式空块由解析器返回空节点结果。
    sb->type = KV_EMPTY;
    // 清理完成仅需交付结果，不再访问原缓存节点。
    op->callback = [cb](cluster_op_t *op)
    {
        // 写回后释放空块镜像。
        free(op->iov.buf[0].iov_base);
        // 清理要求完整写入，任何非负短写都报告输入输出错误。
        auto res = op->retval == op->len ? 0 : (op->retval >= 0 ? -EIO : op->retval);
        // 释放集群请求后再进入补偿流程的下一步。
        delete op;
        // 通知调用者清理结果，由其决定继续清理还是重试原操作。
        cb(res);
    };
    // 清理提交前先从层级索引撤下该节点。
    del_block_level(db, blk);
    // 删除未被树引用的缓存内容，回调只依赖独立写请求。
    db->block_cache.erase(blk->offset);
    // 提交空块覆盖，是否写成以回调为准。
    db->cli->execute(op);
}

// 检查单条记录大小并从根建立本轮修改路径。
void kv_op_t::update()
{
    // 写入记录连同两个长度字段不能超过扣除块头后容量的四分之一。
    if (opcode == KV_SET && kv_block_t::kv_size(key, value) > (db->kv_block_size-sizeof(kv_stored_block_t)) / 4)
    {
        // New item is too large for this B-Tree
        // 记录过大时直接拒绝，避免进入无法满足的分裂过程。
        finish(-EINVAL);
        return;
    }
    // 重试时丢弃上一轮父节点留下的范围。
    prev_key_ge = prev_key_lt = "";
    // 按当前层级基准重新定位根层。
    cur_level = -db->base_block_level;
    // 所有修改都从零偏移根重新查起。
    cur_block = 0;
    // 旧路径可能已因并发分裂失效，不能继续按原版本回写。
    path.clear();
    // 先登记根偏移，读取后再记录它的版本。
    path.push_back((kv_path_t){ .offset = 0 });
    // The beginning is (almost) the same as in get(). First we find path to the item
    // 启动查找，定位叶块前也可能需要补齐父索引。
    update_find();
}

// 沿树为更新定位目标，区分继续下探、空库建根和分裂恢复。
void kv_op_t::update_find()
{
    // 按当前策略取块，回调携带沿途版本刷新情况。
    get_block(db, cur_block, cur_level, recheck_policy, [=](int res, int refresh)
    {
        // 更新路径要求在未补父索引的分裂节点处停下。
        res = handle_block(res, refresh, true);
        // 路由已选出下一位置或要求重查时继续定位。
        if (res == -EAGAIN)
        {
            // 复用当前请求状态继续寻找目标叶块。
            update_find();
        }
        // 未写入或已清空的节点需要按请求类型处理。
        else if (res == -ENOTBLK)
        {
            // 写入允许尝试为空索引创建第一个根节点。
            if (opcode == KV_SET)
            {
                // Check CAS callback
                // 向业务比较函数报告原键不存在，允许它否决首次插入。
                if (cas_cb && !cas_cb(-ENOENT, ""))
                    // 比较拒绝时把冲突交给上层，尚未分配根节点。
                    finish(-EAGAIN);
                else
                    // 通过比较后再由建根路径核实确实是空库。
                    create_root();
            }
            // 删除请求遇到空根时没有任何可删除记录。
            else if (cur_block == 0)
                // 直接报告键不存在，与已有叶块内缺键的删除结果不同。
                finish(-ENOENT);
            // 删除遇到非根空块时这里只有错误提示，未调用完成函数。
            else
                fprintf(stderr, "K/V: Hit empty block %ju while searching\n", cur_block);
        }
        // 父索引尚未覆盖分裂右半区时先恢复树结构。
        else if (res == -ECHILD)
        {
            // 用临时右链补写父索引，再重新执行原修改。
            resume_split();
        }
        // 其余读取和路由错误无法通过下探解决。
        else if (res < 0)
        {
            // 保留底层失败原因结束本次操作。
            finish(res);
        }
        else
        {
            // 在路径末端应用用户增删，内部父索引更新另由分裂路径触发。
            update_block(path.size()-1, opcode == KV_DEL, key, value, [=](int res)
            {
                // 叶块及所需父索引更新交回结果后统一结算请求。
                finish(res);
            });
        }
    });
}

// 空索引首次写入时在零偏移创建仅含目标记录的根叶块。
void kv_op_t::create_root()
{
    // if the block does not exist (is empty) - it should be the root block.
    // in this case we just create a new root leaf block.
    // if a referenced non-root block is empty, we just return an error.
    // 只有当前地址和尾部估计均为零时才允许创建新根。
    if (cur_block != 0 || db->next_free != 0)
    {
        fprintf(stderr, "K/V: create_root called with non-empty DB (cur_block=%ju)\n", cur_block);
        // 索引已有空间或空块来自非根引用时报告结构异常。
        finish(-EILSEQ);
        return;
    }
    // 通过统一分配器领取第一块及其所属版本范围。
    auto new_offset = db->alloc_block();
    // 保存分配后的尾部位置，冲突时只回退未再推进的游标。
    auto new_next = db->next_free;
    // 新树的第一个节点必须位于固定根偏移。
    assert(new_offset == 0);
    // 在零偏移建立可被后续请求定位的缓存对象。
    auto blk = &db->block_cache[0];
    // 新根记为本周期刚访问。
    blk->usage = db->usage_counter;
    // 根据层级基准把它定位在根层。
    blk->level = -db->base_block_level;
    // 只有一条记录时根自身就是叶节点。
    blk->type = KV_LEAF;
    // 绑定分配器返回的根地址。
    blk->offset = new_offset;
    // 把首次写入的键值作为根叶块的初始内容。
    blk->data[key] = value;
    // 计算首条记录及空边界的编码长度。
    blk->set_data_size();
    // 登记根节点的层级信息。
    add_block_level(db, blk);
    // 写回前占用节点，防止其他更新同时修改该缓存对象。
    blk->updating++;
    // 按已知版本提交首个根镜像，可能与其他建根者发生冲突。
    write_block(db, blk, [=](int res)
    {
        // 条件写中断时撤销本地建根尝试并重新查树。
        if (res == -EINTR)
        {
            // 放弃此次建根使用的分配范围。
            db->clear_allocation_block(blk->offset);
            // 只有尾部仍等于本次预留后的值才可以回退。
            if (db->next_free == new_next)
            {
                // When retrying create_root, reset the position
                // 让下一轮在确认空库后仍可从零偏移分配。
                db->next_free = 0;
            }
            // 删除缓存前保留唤醒等待者所需的地址。
            auto blk_offset = blk->offset;
            // 从层级索引撤下未确认的根。
            del_block_level(db, blk);
            // 丢弃本地候选根，下一次查找重新取得实际内容。
            db->block_cache.erase(blk_offset);
            // 让原本等待根修改的操作重新检查缓存。
            db->run_continue_update(blk_offset);
            // 从头执行原更新，可能转为修改其他客户端已建立的根。
            update();
        }
        else
        {
            // 非中断返回都会清除首写占用，包括其他写错误。
            db->stop_writing_new(blk->offset);
            // 此分支按现有实现确认分配范围，未另行判断返回码是否为零。
            db->confirm_allocation_block(blk->offset);
            // 释放根节点的修改占用并唤醒等待者。
            db->stop_updating(blk);
            // 将原写入返回码交给用户，非中断错误仍按失败报告。
            finish(res);
        }
    });
}

// 发现父节点尚未登记右半区时，利用已有右链补全分裂。
void kv_op_t::resume_split()
{
    // We hit a block which we started to split, but didn't finish splitting
    // Generally it shouldn't happen, but it MAY happen if a K/V client dies
    // Also we may hit such blocks during concurrent updates
    // In these cases we want to finish the split and retry update from the beginning
    // 路径只有根时没有可接收右侧引用的父节点。
    if (path.size() == 1)
    {
        // It shouldn't be the root block because we don't split it via INT_SPLIT/LEAF_SPLIT
        fprintf(stderr, "K/V: resume_split at root item (cur_block=%ju)\n", cur_block);
        // 根不采用临时右链分裂协议，遇到这种状态报告结构错误。
        finish(-EILSEQ);
        return;
    }
    // 从分裂节点读取已写入的右侧分隔键及地址。
    auto blk = &db->block_cache.at(cur_block);
    // 在倒数第二层插入右半区下界和八字节子块偏移。
    update_block(
        path.size()-2, false, blk->right_half,
        std::string((char*)&blk->right_half_block, sizeof(blk->right_half_block)),
        [=](int res)
        {
            // 补父索引失败时原修改尚不能继续。
            if (res < 0)
            {
                // 把恢复失败交给调用者，保留树中已存在的右链。
                finish(res);
                return;
            }
            // 父索引更新成功后重新查根，避免沿用旧路径版本。
            update();
        }
    );
}

// 按路径版本修改一个节点，空间不足时先写子块再向上发布索引。
void kv_op_t::update_block(int path_pos, bool is_delete, const std::string & key,
    const std::string & value, std::function<void(int)> cb)
{
    // 通过保存的路径偏移重新查找节点，不能假设此前缓存仍在。
    auto blk_it = db->block_cache.find(path[path_pos].offset);
    // 节点在异步等待期间可能已被淘汰或失效移除。
    if (blk_it == db->block_cache.end())
    {
        // Block is not in cache anymore, recheck
        // 当前操作离开该偏移前先转交下一名等待者。
        db->run_continue_update(path[path_pos].offset);
        // 缓存缺失时从根重新确定目标及其祖先版本。
        update();
        return;
    }
    // 取得本次准备修改的缓存对象。
    auto blk = &blk_it->second;
    // 取出查树时记录的版本，稍后与当前版本对比。
    auto block_ver = path[path_pos].version;
    // 同一节点已有修改者时暂不构造第二份变更。
    if (blk->updating)
    {
        // Wait if block is being modified
        // 按节点偏移排队，醒来后重新执行缓存和版本检查。
        db->continue_update.emplace(blk->offset, [=]() { update_block(path_pos, is_delete, key, value, cb); });
        // 等待期间不修改节点，也不提交集群写。
        return;
    }
    // 共享版本已变或节点被标记失效时，原路径不能作为写入依据。
    if (db->known_versions[blk->offset/db->ino_block_size] != block_ver || blk->invalidated)
    {
        // Recheck if block was modified in the meantime
        // 放弃本轮写前把等待机会传给同一偏移的其他请求。
        db->run_continue_update(blk->offset);
        // 重新查树，重新确认记录和父子关系。
        update();
        return;
    }
    // 旧记录不存在时无需从预计占用中扣除空间。
    uint32_t rm_size = 0;
    // 在当前叶块或内部节点精确查找准备变更的键。
    auto d_it = blk->data.find(key);
    // 记录存在时先判断是否可以省去本次整块写。
    if (d_it != blk->data.end())
    {
        // 写入与现值完全相同会直接成功，也不会调用后面的比较函数。
        if (!is_delete && d_it->second == value)
        {
            // Nothing to do
            // 没有实际变更，立即唤醒下一名节点等待者。
            db->run_continue_update(blk->offset);
            // 按成功完成，无需推进存储版本。
            cb(0);
            return;
        }
        // 记录旧项编码长度，替换时按新旧长度差估算容量。
        rm_size = kv_block_t::kv_size(d_it->first, d_it->second);
    }
    // 在已找到的节点内删除不存在的键按无操作成功处理。
    else if (is_delete)
    {
        // Nothing to do
        // 无需占用节点，继续唤醒可能排队的更新。
        db->run_continue_update(blk->offset);
        // 缺键删除直接成功并跳过业务比较。
        cb(0);
        return;
    }
    // 仅实际修改路径末项时调用业务比较，传入已有值或缺键状态。
    if (cas_cb && path_pos == path.size()-1 && !cas_cb(d_it != blk->data.end() ? 0 : -ENOENT, d_it != blk->data.end() ? d_it->second : ""))
    {
        // CAS failure
        // 比较失败没有改变数据，可直接交给下一名等待者。
        db->run_continue_update(blk->offset);
        // 向上层报告比较冲突，由业务决定是否重新读取并重算。
        cb(-EAGAIN);
        return;
    }
    // This condition means this is a block split during previous updates
    // Its parent is already updated because prev_key_lt <= blk->right_half
    // That means we can safely remove the "split reference"
    // 进入新一轮修改前，节点不应残留上一轮暂存动作。
    assert(!blk->change_type);
    // 带右链的节点在下一次写回时可能需要收缩为普通左块。
    if (blk->type == KV_LEAF_SPLIT || blk->type == KV_INT_SPLIT)
    {
        // 父范围已止于分隔键之前或正在回写祖先时，安排移除旧右链。
        if (prev_key_lt != "" && prev_key_lt <= blk->right_half ||
            // We can't check it for sure for parent blocks because we don't track their prev_key_lt/ge
            path_pos < path.size()-1)
            // 先暂存撤链动作，后面可与本次记录变更一起编码。
            blk->change_type = KV_CH_CLEAR_RIGHT;
        else
        {
            blk->dump(0);
            // Should not happen - we should have resumed the split
            fprintf(stderr, "K/V: attempt to write into block %ju instead of resuming the split (got here from %s..%s)\n",
                blk->offset, prev_key_ge.c_str(), prev_key_lt.c_str());
            // 本应先恢复分裂却进入直接修改路径时终止，避免破坏索引。
            abort();
        }
    }
    // 从这里开始持有节点修改占用，直到写回或失败清理。
    blk->updating++;
    // 删除可直接写，新增或替换后的估算大小严格小于块长才免分裂。
    if (is_delete || (blk->data_size + kv_block_t::kv_size(key, value) - rm_size) < db->kv_block_size)
    {
        // New item fits.
        // No need to split the block => just modify and write it
        // 待修改键若属于临时右半区，不能继续改写当前左块。
        if ((blk->type == KV_LEAF_SPLIT || blk->type == KV_INT_SPLIT) && key >= blk->right_half)
        {
            fprintf(stderr, "K/V: attempt to modify %s in unrelated split block %ju [%s..%s..%s)\n",
                key.c_str(), blk->offset, blk->key_ge.c_str(), blk->right_half.c_str(), blk->key_lt.c_str());
            blk->dump(db->base_block_level);
            // 该路由违反分裂范围约束，直接终止以免写错节点。
            abort();
        }
        // 删除仅需记录要排除的键，不需要暂存新值。
        if (is_delete)
        {
            // 保留可能已有的撤链动作并叠加删除标志。
            blk->change_type |= KV_CH_DEL;
            // 序列化时据此跳过精确匹配的旧记录。
            blk->change_key = key;
        }
        else
        {
            // 已有键按替换编码，缺键按新增编码，两者均可同时撤链。
            blk->change_type |= (d_it != blk->data.end() ? KV_CH_UPD : KV_CH_ADD);
            // 保存待写键，原有映射暂时不变。
            blk->change_key = key;
            // 复制新值供异步编码和成功后的缓存更新使用。
            blk->change_value = value;
        }
        // 提交合入暂存动作的完整节点，回调决定如何处理原缓存。
        write_block(db, blk, [=](int res)
        {
            // 写失败后不能让下一名修改者继续使用本次候选内容。
            if (res < 0)
            {
                // 撤销增删和撤链等暂存动作。
                blk->cancel_change();
                // 缓存删除后仍需凭原偏移唤醒等待者。
                auto blk_offset = blk->offset;
                // 先撤销该节点的分层淘汰记录。
                del_block_level(db, blk);
                // 丢弃写入依据可能过期的缓存，后续需重新读取。
                db->block_cache.erase(blk_offset);
                // 唤醒同节点等待者，让它重新检查路径。
                db->run_continue_update(blk_offset);
            }
            else
            {
                // 写成功后才把暂存值、删除或边界变化合入已有映射。
                blk->apply_change();
                // 缓存完成更新后释放修改占用。
                db->stop_updating(blk);
            }
            // 中断交由本层重查处理，不把本次冲突直接交给业务。
            if (res == -EINTR)
            {
                // 从根重新定位并再次执行必要的业务比较。
                update();
            }
            else
            {
                // FIXME We may want to merge blocks at some point, in that case we should:
                // - read both merged blocks
                // - add "merged into XX" reference to the second block and write it out
                // - add entries from the second block to the first one and write it out
                // - remove the reference from the parent block to the second block
                // - zero out the second block
                // 成功或其他错误沿当前更新回调返回，删除不会触发节点合并。
                cb(res);
            }
        });
        return;
    }
    // New item doesn't fit. The most interesting case.
    // Write the right half into a new block
    // 普通写无法容纳时按原记录的字节分布选择分隔键。
    auto separator = find_splitter(db, blk);
    // 先构造右半区，若目标键落在右侧则同时写入新值。
    auto orig_right_blk = create_new_block(db, blk, separator, key, value, true);
    // 先让右块独立写成，后续引用使用回调返回的最终地址。
    write_new_block(db, orig_right_blk, [=](int res, kv_block_t *right_blk)
    {
        // 右块尚未写成时原节点不需要发布任何分裂信息。
        if (res < 0)
        {
            // 撤销原节点上可能暂存的旧右链清理动作。
            blk->cancel_change();
            // 解除原节点占用，其他请求可继续尝试更新。
            db->stop_updating(blk);
            // 把新块写失败交给当前更新调用者。
            cb(res);
            return;
        }
        // 原节点位于零偏移时必须保留根地址，左右半区都另分配。
        if (!blk->offset)
        {
            // Split the root block
            // Write the left half into a new block
            // 从原根构造左半区，并合入落在分隔键之前的目标记录。
            auto orig_left_blk = create_new_block(db, blk, separator, key, value, false);
            // 等左块也写成后才能建立指向两个子块的新根。
            write_new_block(db, orig_left_blk, [=](int res, kv_block_t *left_blk)
            {
                // 左块写失败时不能发布只有右侧可用的新根。
                if (res < 0)
                {
                    // FIXME: clear_block left_blk
                    // 保持原根现有内容，取消尚未提交的变化。
                    blk->cancel_change();
                    // 释放已写右块的修改占用，此分支未发起右块清理写。
                    db->stop_updating(right_blk);
                    // 原根继续保留，解除其修改占用。
                    db->stop_updating(blk);
                    // 向调用者返回左半区写入失败。
                    cb(res);
                    return;
                }
                // Write references to halves into the new root block
                // 另建候选根，条件写成功前保留零偏移处的原缓存对象。
                auto new_root = new kv_block_t;
                // 新根仍覆盖索引固定入口零偏移。
                new_root->offset = 0;
                // 候选根采用当前访问周期。
                new_root->usage = db->usage_counter;
                // 根现在负责把键范围路由到两个子树。
                new_root->type = KV_INT;
                // 新根相对层号比原根小一层，原节点层号可供两个子块沿用。
                new_root->level = blk->level-1;
                // 候选根直接保存完整索引项，无需额外暂存记录变更。
                new_root->change_type = 0;
                // 重新建立只包含两条子树引用的根映射。
                new_root->data.clear();
                // 空下界指向左块，覆盖分隔键之前的所有键。
                new_root->data[""] = std::string((char*)&left_blk->offset, sizeof(left_blk->offset));
                // 用分隔键指向右块，等于该键的查找进入右侧。
                new_root->data[separator] = std::string((char*)&right_blk->offset, sizeof(right_blk->offset));
                // 按两条二进制地址记录计算新根编码长度。
                new_root->set_data_size();
                // 新根写入和替换完成前保持修改占用。
                new_root->updating++;
                // 构造子块期间原根可能已经被更新版本判为失效。
                if (blk->invalidated)
                {
                    // 把失效状态传给候选根，使条件写路径拒绝过期替换。
                    new_root->invalidated = true;
                }
                // 向零偏移提交新根，成功后两块才经根索引可达。
                write_block(db, new_root, [=](int write_res)
                {
                    // 根替换失败时撤下旧缓存，并尝试清理尚未被根引用的子块。
                    if (write_res < 0)
                    {
                        // 保留零偏移供清理缓存及唤醒等待者。
                        auto blk_offset = blk->offset;
                        // 撤销旧根在分层索引中的登记。
                        del_block_level(db, blk);
                        // 丢弃旧根缓存，让后续请求重新获取当前根。
                        db->block_cache.erase(blk_offset);
                        // 已无可继续占用的旧根，唤醒等待它的更新。
                        db->run_continue_update(blk_offset);
                        // 先以零版本清理未被引用的左块，并保留原偏移供失败提示。
                        clear_block(db, left_blk, 0, [=, left_offset = left_blk->offset](int res)
                        {
                            if (res < 0)
                                fprintf(stderr, "Failed to clear unreferenced block %ju: %s (code %d)\n", left_offset, strerror(-res), res);
                            // 无论左块清理是否成功，都继续清理右块。
                            clear_block(db, right_blk, 0, [=, right_offset = right_blk->offset](int res)
                            {
                                if (res < 0)
                                    fprintf(stderr, "Failed to clear unreferenced block %ju: %s (code %d)\n", right_offset, strerror(-res), res);
                                // CAS failure - zero garbage left_blk and right_blk and retry from the beginning
                                // 是否重试取决于原根写结果，清理写的错误不替换它。
                                if (write_res == -EINTR)
                                    // 根条件写中断时从头查树重试。
                                    update();
                                else
                                    // 其他根写错误在两次清理回调后交还调用者。
                                    cb(write_res);
                            });
                        });
                    }
                    else
                    {
                        // 新根写成后与零偏移缓存互换，临时对象此后保存旧根。
                        std::swap(db->block_cache[0], *new_root);
                        // 这里使用交换后临时对象中旧根的层号设置层级基准。
                        db->base_block_level = -new_root->level;
                        // 左块已有根索引指向，可以结束构造占用。
                        db->stop_updating(left_blk);
                        // 右块也已成为新根可达的子节点。
                        db->stop_updating(right_blk);
                        // 最后释放零偏移新根并唤醒等待根更新的操作。
                        db->stop_updating(&db->block_cache[0]);
                        // 新根和两侧缓存就绪后报告此次分裂成功。
                        cb(0);
                    }
                    // 释放临时根对象，成功时其中持有被换出的旧根内容。
                    delete new_root;
                });
            });
        }
        else
        {
            // 非零偏移节点必须在路径中拥有可回写的父层。
            if (path_pos == 0)
            {
                // Block number zero should always be the root block
                fprintf(stderr, "K/V: root block is not 0, but %ju\n", cur_block);
                // 路径首项却不是根时无法建立父引用，返回结构错误。
                cb(-EILSEQ);
                return;
            }
            // Split a non-root block
            // 非根节点原地保留左半区，用新分裂动作取代旧撤链标志。
            blk->change_type = (blk->change_type & ~KV_CH_CLEAR_RIGHT) | KV_CH_SPLIT;
            // 暂存右半区的下界供左块镜像编码。
            blk->change_rh = separator;
            // 指向已经写成的右块，采用可能经过重选的实际偏移。
            blk->change_rh_block = right_blk->offset;
            // 只有目标键位于左侧才需要再把这次修改编码到原块。
            if (key < separator)
            {
                // 区分左侧已有键替换与新键插入，并保留分裂标志。
                blk->change_type |= (blk->data.find(key) != blk->data.end() ? KV_CH_UPD : KV_CH_ADD);
                // 保存左块需要合入的目标键。
                blk->change_key = key;
                // 保存左侧新值，右侧记录已经由新块承载。
                blk->change_value = value;
            }
            // 原地写出左侧记录和临时右链，使旧父路由仍能找到右半区。
            write_block(db, blk, [=](int write_res)
            {
                // 左块写失败时右块尚未通过本次分裂建立引用。
                if (write_res < 0)
                {
                    // 撤销左块暂存的分隔键、地址和记录修改。
                    blk->cancel_change();
                    // 保存左块地址，删除缓存后仍需唤醒等待者。
                    auto blk_offset = blk->offset;
                    // 清除左块原有层级记录。
                    del_block_level(db, blk);
                    // 撤下可能过期的原节点，避免后续继续按旧内容写入。
                    db->block_cache.erase(blk_offset);
                    // 让等待该左块的操作重新检查实际路径。
                    db->run_continue_update(blk_offset);
                    // 尝试把未被引用的右块写成空块，然后再决定原操作结果。
                    clear_block(db, right_blk, 0, [=, right_offset = right_blk->offset](int res)
                    {
                        if (res < 0)
                            fprintf(stderr, "Failed to clear unreferenced block %ju: %s (code %d)\n", right_offset, strerror(-res), res);
                        // CAS failure - zero garbage right_blk and retry from the beginning
                        // 根据左块写回结果判断是否需要恢复，清理失败仅作提示。
                        if (write_res == -EINTR)
                            // 条件写中断时重新查找完整路径。
                            update();
                        else
                            // 其他写失败沿用左块原错误，不以清理结果覆盖。
                            cb(write_res);
                    });
                }
                else
                {
                    // 左块写成后在缓存落实右链并移除已转往右侧的记录。
                    blk->apply_change();
                    // 释放原节点占用，后续查找已可沿右链访问新块。
                    db->stop_updating(blk);
                    // 右块已经有左侧引用，即使补父索引失败也不能再清空。
                    db->stop_updating(right_blk);
                    // Add a reference to the parent block
                    // Do not cleanup anything on failure because stored right_blk is already referenced
                    // 向上一层插入分隔键和右块地址，父块空间不足时可继续分裂。
                    update_block(
                        path_pos-1, false, separator,
                        std::string((char*)&right_blk->offset, sizeof(right_blk->offset)),
                        cb
                    );
                }
            });
        }
    });
}

// 驱动范围遍历的一次取项，并把同步回调中的再次取项改为循环。
void kv_op_t::next()
{
    // 非遍历、尚未启动或已经结束的操作不再读取节点。
    if (opcode != KV_LIST || !started || done)
    {
        return;
    }
    // 当前取项调用栈尚未退出时不能递归进入同一流程。
    if (in_next)
    {
        // list_next() has a reenterable callback - it usually calls list_next() again.
        // to prevent long recursion when blocks are already in cache, we prevent reentry
        // and just retry our get_block() multiple times. :-)
        // also it's logically incorrect to do two next() calls in parallel, before the
        // callback of the first one fires. so we prevent it too.
        // 关闭请求优先于回调发出的下一项请求。
        if (!next_close_pending)
            // 只记下一次待续动作，由外层循环统一执行。
            next_retry_pending = true;
        // 立即返回当前回调，避免缓存连续命中时递归增长。
        return;
    }
    // 进入同步取项区间，期间的关闭要延迟到退出后。
    in_next = true;
    // 每轮尝试定位一项，回调同步要求继续时再执行下一轮。
    do
    {
        // 先消费上轮留下的继续标志，本轮回调可再次设置。
        next_retry_pending = false;
        // 按当前游标所在节点和复查策略发起读取。
        get_block(db, cur_block, cur_level, recheck_policy, [=](int res, int refresh)
        {
            // 将读结果和刷新状态交给遍历专用路由。
            next_handle_block(res, refresh);
        });
    // 仅当同步回调又请求下一步时立即循环。
    } while (next_retry_pending);
    // 离开本次取项调用栈的受保护区间。
    in_next = false;
    // 若回调中已要求关闭，现在可以释放遍历对象。
    if (next_close_pending)
    {
        // 析构会为尚未自然结束的遍历补做活动数结算。
        delete this;
    }
}

// 把通用路由返回值转换为遍历继续、结束或取项动作。
void kv_op_t::next_handle_block(int res, int refresh)
{
    // 遍历可以沿临时右链读取，无需修改父索引。
    res = handle_block(res, refresh, false);
    // 路由已转向子节点、右块或根时继续取块。
    if (res == -EAGAIN)
    {
        // 复用防重入入口，缓存命中时由外层循环接续。
        next();
    }
    // 空节点可能代表空库，也可能是父索引指向了无效位置。
    else if (res == -ENOTBLK)
    {
        // 零偏移为空意味着没有可列出的记录。
        if (cur_block == 0)
            // 使用缺键返回码通知调用者遍历结束。
            finish(-ENOENT);
        else
        {
            fprintf(stderr, "K/V: Hit empty block %ju while searching\n", cur_block);
            // 非根空块属于异常引用，不能当成正常遍历结束。
            finish(-EILSEQ);
        }
    }
    // 其他读取和范围错误按失败结束此次遍历。
    else if (res < 0)
    {
        // 交付实际错误并释放遍历的活动计数。
        finish(res);
    }
    else
    {
        // OK, leaf block found
        // 到达叶块后允许后续同块取项复用缓存。
        recheck_policy = KV_RECHECK_NONE;
        // 按当前游标下界选择本次返回的记录。
        next_get();
    }
}

// 从当前叶块取一个符合范围的键，耗尽后寻找后继叶块。
void kv_op_t::next_get()
{
    // 访问已由路由确认的当前叶节点。
    auto blk = &db->block_cache.at(cur_block);
    // 从首个不小于游标键的记录开始，初始下界可以命中。
    auto kv_it = blk->data.lower_bound(key);
    // 上次已经交付同一个键时才额外跳过该项。
    if (skip_equal && kv_it != blk->data.end() && kv_it->first == key)
    {
        // 游标对应记录仍存在时前进一项，避免重复交付。
        kv_it++;
    }
    // 本叶仍有候选记录时先核对调用者指定的排他上界。
    if (kv_it != blk->data.end())
    {
        // 候选键达到或超过非空结束键时已超出遍历范围。
        if (list_end != "" && kv_it->first >= list_end)
        {
            // End of the listing range
            // 正常结束使用缺键状态，不交付越界记录。
            finish(-ENOENT);
            return;
        }
        // Send this item
        // 只允许叶节点作为用户键值的来源。
        assert(blk->type == KV_LEAF || blk->type == KV_LEAF_SPLIT);
        // 当前回调代表成功取得一条记录，遍历尚未结束。
        this->res = 0;
        // 把已交付的键保存为下一次搜索的游标。
        this->key = kv_it->first;
        // 复制当前值，避免回调依赖缓存迭代器的有效期。
        this->value = kv_it->second;
        // 先标记跳过已交付键，再允许回调同步请求下一项。
        skip_equal = true;
        // 复制回调后交付单条记录，句柄仍由调用者继续持有。
        (std::function<void(kv_op_t *)>(callback))(this);
    }
    // Find next block
    // 左叶已耗尽且有临时右链时可直接横移到右半区。
    else if (blk->type == KV_LEAF_SPLIT)
    {
        // 右半区下界已超出请求范围时无需再读取右块。
        if (list_end != "" && blk->right_half >= list_end)
        {
            // The right half is beyond the listing range
            // 返回正常结束，避免额外的跨块访问。
            finish(-ENOENT);
            return;
        }
        // Left half finished, go to the right
        // 换块后恢复叶块版本复查要求。
        recheck_policy = KV_RECHECK_LEAF;
        // 用分隔键作为右半区的起始查找键。
        key = blk->right_half;
        // 分隔键尚未交付，右块中与其相等的记录应当保留。
        skip_equal = false;
        // 保存横移后范围的包含下界。
        prev_key_ge = blk->right_half;
        // 右块沿用原分裂叶的排他上界。
        prev_key_lt = blk->key_lt;
        // 同层替换路径末项和当前偏移，无需向下增加层数。
        path[path.size()-1].offset = cur_block = blk->right_half_block;
        // 继续读取右半区并定位第一条可交付记录。
        next();
    }
    else
    {
        // 没有右链可走时回溯祖先寻找后继子树。
        next_go_up();
    }
}

// 沿保存的路径向上寻找仍覆盖下一候选键的祖先。
void kv_op_t::next_go_up()
{
    // 从刚耗尽的节点取得用于推进游标的右端范围。
    auto blk = &db->block_cache.at(cur_block);
    // 逐层弹出已耗尽的子树，找到可继续定位的祖先便停止。
    while (true)
    {
        // 当前范围没有右界或路径已到根时，树中没有更右的子树。
        if (blk->key_lt == "" || path.size() <= 1)
        {
            // End of the listing
            // 向调用者发出遍历结束信号。
            finish(-ENOENT);
            return;
        }
        // 只在当前上界更大时推进游标，避免并发变化使查找倒退。
        if (blk->key_lt != "" && blk->key_lt > key)
        {
            // Block can be updated and key_lt may be lower. Don't rewind it
            // 旧块的排他上界可作为下一块的包含下界。
            key = blk->key_lt;
        }
        // 新的查找起点已达到用户上界时无需再回溯或读取。
        if (list_end != "" && key >= list_end)
        {
            // Next keys are beyond the listing range, don't read the next block
            // 以范围耗尽状态结束遍历。
            finish(-ENOENT);
            return;
        }
        // 下一范围的起始键还没有交付，允许匹配相等记录。
        skip_equal = false;
        // 移除已经耗尽的路径末项。
        path.pop_back();
        // 回到上一层时同步减少相对深度。
        cur_level--;
        // 将父节点偏移设为当前查找位置。
        cur_block = path[path.size()-1].offset;
        // 下一次下探到普通叶块时需要重新核验版本。
        recheck_policy = KV_RECHECK_LEAF;
        // Check if we can resume listing from the next key
        // 检查父节点是否仍可从缓存直接取得。
        auto pb_it = db->block_cache.find(cur_block);
        // 父节点已淘汰时无法继续依赖原来的祖先链。
        if (pb_it == db->block_cache.end())
        {
            // Block is absent in cache, recheck from the beginning
            // 丢弃旧的父子范围信息，保留已推进的搜索键。
            prev_key_ge = prev_key_lt = "";
            // 根据目前的根层基准重新开始定位。
            cur_level = -db->base_block_level;
            // 从索引固定的零偏移入口重新取块。
            cur_block = 0;
            // 清除不再可靠的旧祖先路径。
            path.clear();
            // 以根节点作为新的回溯起点。
            path.push_back((kv_path_t){ .offset = 0 });
            // 按现有游标重新查树，避免从列表初始键重复枚举。
            next();
            return;
        }
        // 父节点仍存在时直接检查它的覆盖范围。
        blk = &pb_it->second;
        // Go down if block did not end
        // 祖先没有上界或候选键仍小于上界时，可以从此层重新下探。
        if (blk->key_lt == "" || key < blk->key_lt)
        {
            // 将当前祖先的范围作为后续路由上下文。
            prev_key_ge = blk->key_ge;
            // 保存祖先排他上界，供横移和范围检查使用。
            prev_key_lt = blk->key_lt;
            // 复用现有缓存执行路由，不额外报告一次节点重载。
            next_handle_block(0, false);
            // 已把控制交给下探路径，本轮停止向上回溯。
            return;
        }
    }
}

// 关闭遍历句柄，避免在同步取项回调中销毁仍在使用的对象。
void kv_op_t::close()
{
    // 取项入口仍在执行时不能立即释放自身。
    if (in_next)
    {
        // 由外层取项循环退出后执行实际销毁。
        next_close_pending = true;
        // 撤销尚未执行的下一项请求，关闭优先。
        next_retry_pending = false;
    }
    else
        // 不在取项调用栈内时直接销毁句柄并按需结算活动数。
        delete this;
}

// 建立数据库内部状态并借用调用者提供的集群客户端。
vitastorkv_dbw_t::vitastorkv_dbw_t(cluster_client_t *cli)
{
    // 每个包装对象拥有独立的索引缓存和在途状态。
    db = new kv_db_t();
    // 将外部客户端交给内部读写路径使用。
    db->cli = cli;
}

// 包装对象析构时释放内部数据库，调用者应先结束异步访问。
vitastorkv_dbw_t::~vitastorkv_dbw_t()
{
    // 销毁自有数据库状态，外部集群客户端仍归原调用者所有。
    delete db;
}

// 把公开接口的 inode、配置和打开通知转交内部数据库。
void vitastorkv_dbw_t::open(uint64_t inode_id, std::map<std::string, std::string> cfg, std::function<void(int)> cb)
{
    // 实际完成时机由池布局校验及异步尾部探测决定。
    db->open(inode_id, cfg, cb);
}

// 为已确定节点大小的数据库重新配置缓存与分配参数。
void vitastorkv_dbw_t::set_config(std::map<std::string, std::string> cfg)
{
    // 沿用内部配置换算规则更新运行参数。
    db->set_config(cfg);
}

// 提供索引当前估算的尾部位置，单位为字节。
uint64_t vitastorkv_dbw_t::get_size()
{
    // 返回分配游标，包含已预留但尚未填满的空间。
    return db->next_free;
}

// 请求异步关闭索引，允许已有操作完成后再通知。
void vitastorkv_dbw_t::close(std::function<void()> cb)
{
    // 由内部活动计数决定立即关闭还是保存回调。
    db->close(cb);
}

void vitastorkv_dbw_t::rescue(std::function<void(int res, const std::string & key, const std::string & value)> cb)
{
    db->rescue(cb);
}

// 为一次单键查找建立操作对象，并按调用者选择缓存策略。
void vitastorkv_dbw_t::get(const std::string & key, std::function<void(int res, const std::string & value)> cb, bool cached)
{
    // 操作对象跨读块回调保存搜索进度和结果。
    auto *op = new kv_op_t;
    // 绑定本次查找所共享的数据库缓存与客户端。
    op->db = db;
    // 允许旧缓存时选择缓存读，否则从普通叶块复查策略开始。
    op->opcode = cached ? KV_GET_CACHED : KV_GET;
    // 复制请求键，异步查找不依赖调用方原字符串。
    op->key = key;
    // 把内部操作完成通知转换为返回码和值。
    op->callback = [cb](kv_op_t *op)
    {
        // 值引用来自操作对象，需要长期使用时由调用者复制。
        cb(op->res, op->value);
        // 用户回调返回后释放单次点查对象。
        delete op;
    };
    // 启动查找，缓存命中时可能在本次调用内完成。
    op->exec();
}

// 为插入或替换保存目标记录、可选比较函数和最终通知。
void vitastorkv_dbw_t::set(const std::string & key, const std::string & value, std::function<void(int res)> cb,
    std::function<bool(int res, const std::string & value)> cas_compare)
{
    // 独立操作对象承载异步写入及冲突重试状态。
    auto *op = new kv_op_t;
    // 写入使用当前数据库的版本表和分配器。
    op->db = db;
    // 选择可创建空根并在容量不足时分裂的写路径。
    op->opcode = KV_SET;
    // 保存待写键供重查路径重复定位。
    op->key = key;
    // 复制目标值，条件写重试时仍使用本次请求内容。
    op->value = value;
    // 调用者提供比较函数时才启用业务层条件判断。
    if (cas_compare)
    {
        // 保存比较函数，实际修改前根据原记录决定是否继续。
        op->cas_cb = cas_compare;
    }
    // 把内部操作的最终结果转交公开写接口。
    op->callback = [cb](kv_op_t *op)
    {
        // 通知调用者成功、比较冲突或其他写入错误。
        cb(op->res);
        // 通知返回后释放本次更新及其查找路径。
        delete op;
    };
    // 启动更新，内部版本冲突可在最终通知前重新查树。
    op->exec();
}

// 为按键删除保存可选旧值比较条件和完成通知。
void vitastorkv_dbw_t::del(const std::string & key, std::function<void(int res)> cb,
    std::function<bool(int res, const std::string & value)> cas_compare)
{
    // 删除操作跨异步查找及写回保留独立状态。
    auto *op = new kv_op_t;
    // 使用当前索引的缓存和版本序列。
    op->db = db;
    // 删除路径无需新值，已有叶块内缺键可直接成功。
    op->opcode = KV_DEL;
    // 保存待删除键供查找和必要的重试。
    op->key = key;
    // 仅在调用者要求时附加业务比较条件。
    if (cas_compare)
    {
        // 实际删除已有记录前用原值执行比较。
        op->cas_cb = cas_compare;
    }
    // 删除完成时只向公开接口交付状态码。
    op->callback = [cb](kv_op_t *op)
    {
        // 调用者据此决定继续业务处理还是重新读取。
        cb(op->res);
        // 完成通知返回后释放删除操作对象。
        delete op;
    };
    // 从根开始定位要删除的记录。
    op->exec();
}

// 只指定起点时创建没有右端限制的遍历。
void* vitastorkv_dbw_t::list_start(const std::string & start)
{
    // 以空结束键复用双边界遍历入口。
    return list_start(start, "");
}

// 创建包含起点、排除终点的有序遍历句柄。
void* vitastorkv_dbw_t::list_start(const std::string & start, const std::string & end)
{
    // 未打开或正在关闭时不能登记长期持有的遍历操作。
    if (!db->inode_id || db->closing)
        // 返回空句柄表示遍历未启动。
        return NULL;
    // 句柄本身是跨多次取项复用的操作对象。
    auto *op = new kv_op_t;
    // 保留数据库指针供后续取块和回溯使用。
    op->db = db;
    // 遍历启动阶段只登记路径和活动数。
    op->opcode = KV_LIST;
    // 首轮查找允许返回与起始键相等的记录。
    op->key = start;
    // 非空结束键限制随后所有取项的范围。
    op->list_end = end;
    // 先安装空回调，实际结果接收者由取项接口设置。
    op->callback = [](kv_op_t *){};
    // 初始化根路径并登记活动操作，此时尚未读取首项。
    op->exec();
    // 把操作对象作为不透明句柄交给调用者管理。
    return op;
}

// 在既有遍历句柄上取下一项，可替换或沿用结果接收函数。
void vitastorkv_dbw_t::list_next(void *handle, std::function<void(int res, const std::string & key, const std::string & value)> cb)
{
    // 恢复上次保留的游标、祖先路径和回调状态。
    kv_op_t *op = (kv_op_t*)handle;
    // 传入空回调时沿用前一次登记的结果处理函数。
    if (cb)
    {
        // 将内部操作对象转换为返回码、键和值三个公开参数。
        op->callback = [cb](kv_op_t *op)
        {
            // 成功时交付当前记录，结束或失败时调用者应先检查返回码。
            cb(op->res, op->key, op->value);
        };
    }
    // 推进一次遍历，同步回调中的继续请求由内部循环接管。
    op->next();
}

// 结束遍历并交还句柄持有的操作资源。
void vitastorkv_dbw_t::list_close(void *handle)
{
    // 取回仍由调用者持有的内部遍历对象。
    kv_op_t *op = (kv_op_t*)handle;
    // 由操作判断是否处于回调重入区间，选择立即或延迟销毁。
    op->close();
}
