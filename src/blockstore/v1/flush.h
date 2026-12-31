// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

// 描述对象内一个数据片段或为验证校验块而追加的辅助读取。
struct copy_buffer_t
{
    // 标识日志、旧数据、零洞、共享切片及校验补读等用途，决定读写和释放方式。
    int copy_flags = 0;
    // 依次保存对象内字节偏移、有效字节数和设备区域内的源字节偏移。
    uint64_t offset = 0, len = 0, disk_offset = 0;
    // 普通读用日志扇区偏移加一保存引用，零表示无需归还磁盘日志引用。
    uint64_t journal_sector = 0; // only for reads: sector+1 if used and !journal.inmemory, otherwise 0
    // 指向片段内容，可能拥有独立缓冲，也可能借用日志或补读缓冲的切片。
    void *buf = NULL;
    // 指向该片段起始校验块对应的校验数据，空值表示不能直接复用。
    uint8_t *csum_buf = NULL;
    // 指向动态位图和校验区的引用计数，未持有独立引用时为空。
    int *dyn_data = NULL;
};

// 记录多个刷盘协程共用的一块临时元数据及其读取进度。
struct meta_sector_t
{
    // 保存相对元数据条目区的扇区字节偏移和整块字节数。
    uint64_t offset = 0, len = 0;
    // 零表示内容尚未读好，读取者确认完成后置为可读状态。
    int state = 0;
    // 所有借用该扇区的协程共享同一块对齐缓冲。
    void *buf = NULL;
    // 每次取得扇区增加一次引用，最后归还者释放缓冲并移除映射。
    int usage_count = 0;
};

// 表示一次可由多个刷盘协程共享的设备同步。
struct flusher_sync_t
{
    // 真表示同步元数据设备，假表示同步数据设备。
    bool fsync_meta = false;
    // 记录已加入且尚未离开批次的协程数，归零后可删除批次。
    int ready_count = 0;
    // 零允许加入，一表示同步在途，二表示完成结果已发布。
    int state = 0;
};

// 保存一次元数据读改写所需的扇区、条目定位和共享读取责任。
struct flusher_meta_write_t
{
    // 扇区位置按字节计，条目位置是该元数据块内的槽位下标。
    uint64_t sector = 0, pos = 0;
    // 仅首次发起读的协程置位，由它负责发布共享块就绪状态。
    bool submitted = 0;
    // 指向常驻元数据或按需读取的共享整块缓冲。
    void *buf = NULL;
    // 非驻留模式下通过此迭代器检查就绪状态并归还扇区引用。
    std::map<uint64_t, meta_sector_t>::iterator it;
};

// 提前声明共享调度器，供每个协程保存所属刷盘器指针。
class journal_flusher_t;

// Journal flusher coroutine
// 一个协程跨事件环轮次保留一次对象刷盘或日志回收的执行现场。
class journal_flusher_co
{
    // 所属块存储提供设备布局、版本索引、分配器及事件环。
    blockstore_impl_t *bs = NULL;
    // 所属调度器管理同对象占用、共享扇区和同步批次。
    journal_flusher_t *flusher = NULL;
    // 依次保存恢复编号、普通在途请求数和独立日志读数，恢复编号为零表示无挂起阶段。
    int wait_state = 0, wait_count = 0, wait_journal_count = 0;
    // 当前取得的环提交槽，资源不足时按恢复编号重新申请。
    struct io_uring_sqe *sqe = NULL;
    // 提交槽关联的请求描述，承载读写向量和完成回调。
    struct ring_data_t *data = NULL;

    // 当前参与的同步批次，保留到本协程观察到完成并退出。
    std::list<flusher_sync_t>::iterator cur_sync;

    // 本轮实际刷出的对象及版本，回退历史后可能低于初始目标。
    obj_ver_id cur = {};
    // 分别记录逆序扫描位置、最早清理版本和本轮目标版本，后两端均包含在内。
    std::map<obj_ver_id, dirty_entry>::iterator dirty_it, dirty_start, dirty_end;
    // 指向该对象的占用记录，收尾时检查是否有人请求更高版本。
    std::map<object_id, uint64_t>::iterator repeat_it;
    // 依次处理普通读、日志读和写入或同步完成，分别扣减对应计数。
    std::function<void(ring_data_t*)> simple_callback_r, simple_callback_rj, simple_callback_w;

    // 允许当前协程在停止取队列时额外尝试一次强制回收。
    bool try_trim = false;
    // 依次表示忽略更早数据、最终结果为删除、存在有效写入。
    bool skip_copy = false, has_delete = false, has_writes = false;
    // 异常退出时归还本协程仍持有的片段缓冲和动态引用。
    ~journal_flusher_co();
    // 前部按对象偏移排列有效片段，尾部保存校验补读描述。
    std::vector<copy_buffer_t> v;
    // 跨提交槽等待保存当前数据复制片段的位置。
    std::vector<copy_buffer_t>::iterator it;
    // 跨轮保存补读及日志读取所用的向量下标。
    int i = 0;
    // 分别记录是否存在部分校验块，以及是否发现需预先清除的有效位。
    bool fill_incomplete = false, cleared_incomplete = false;
    // 按旧位图补齐校验块时需要额外读取的数据区间数。
    int read_to_fill_incomplete = 0;
    // 待复制日志片段数，也供读路径判断该位置是否正在被修改。
    int copy_count = 0;
    // 保存本轮基准位置和版本及先前干净位置和版本，位置为数据区字节偏移，未分配用最大值。
    uint64_t clean_loc = 0, clean_ver = 0, old_clean_loc = 0, old_clean_ver = 0;
    // 分别描述换址前需清除的旧条目和本轮需发布的目标条目。
    flusher_meta_write_t meta_old, meta_new;
    // 新大写提供数据基准时置位，要求从头建立内部位图。
    bool clean_init_bitmap = false;
    // 记录基准大写在对象内的字节起点和有效长度。
    uint64_t clean_bitmap_offset = 0, clean_bitmap_len = 0;
    // 借用基准大写的动态数据，初始化目标条目的块校验值。
    uint8_t *clean_init_dyn_ptr = NULL;
    // 指向目标条目固定头之后的内部位图，后面依次为外部位图和校验数据。
    uint8_t *new_clean_bitmap = NULL;
    // 按字节位置去重记录读取时发现的坏块，重算后翻转对应校验位。
    std::unordered_set<uint32_t> mangle_csum_blocks;

    // 跨日志头写入和同步保存候选回收起点，单位为日志内字节偏移。
    uint64_t new_trim_pos = 0;

    // 允许调度器绑定协程、检查恢复状态并指定强制回收任务。
    friend class journal_flusher_t;
    // 倒查稳定历史，确定复制计划、数据基准与本轮可清除的版本区间。
    void scan_dirty();
    // 按给定恢复编号安排旧数据补读和日志读取，返回成功仅表示已完成准备。
    bool read_dirty(int wait_base);
    // 取得目标元数据块，换址时同时准备旧位置所在块。
    bool modify_meta_do_reads(int wait_base);
    // 等普通请求完成并发布本协程的读取结果，再等待借用的扇区可读。
    bool wait_meta_reads(int wait_base);
    // 由数据区字节位置计算元数据槽位，填充调用者提供的读改写描述。
    bool modify_meta_read(uint64_t meta_loc, flusher_meta_write_t &wr, int wait_base);
    // 原地部分覆盖前按需清除旧有效位，写回并按配置同步临时校验状态。
    bool clear_incomplete_csum_block_bits(int wait_base);
    // 合成目标块校验数组，跳过覆盖时把日志片段视作零洞。
    void calc_block_checksums(uint32_t *new_data_csums, bool skip_overwrites);
    // 将目标版本的有效位、外部属性和校验写入元数据缓冲，删除时清零。
    void update_metadata_entry();
    // 准备整块元数据写，调用者负责等待返回并维护扇区占用。
    bool write_meta_block(flusher_meta_write_t & meta_block, int wait_base);
    // 按当前元数据修改结果更新或移除内存干净索引。
    void update_clean_db();
    // 回收换址或删除留下的数据块，仍有读者时登记延迟释放。
    void free_data_blocks();
    // 按布尔参数选择元数据或数据同步，直到共享批次完成或配置允许跳过。
    bool fsync_batch(bool fsync_meta, int wait_base);
    // 独占更新日志起始记录，完成所需同步后推进内存回收边界。
    bool trim_journal(int wait_base);
    // 正常写回完成后归还共享扇区、独立缓冲和动态数据引用。
    void free_buffers();
public:
    // 预先绑定三类完成回调，所属块存储由调度器随后设置。
    journal_flusher_co();
    // 从保存的阶段继续执行，暂缺提交槽或等待异步完成时返回假。
    bool loop();
};

// Journal flusher itself
// 协调旧格式稳定对象的后台刷盘、设备同步和环形日志空间回收。
class journal_flusher_t
{
    // 尚未解除的回收需求数，专门清空日志时启动即持有一份。
    int trim_wanted = 0;
    // 日志引用变化后置位，提示下次回收应重新计算边界。
    bool trim_possible = false;
    // 控制空闲协程是否继续从对象队列领取任务。
    bool dequeuing = false;
    // 依次记录配置的最低、最高并发数以及当前启用数和本轮目标数。
    int min_flusher_count = 0, max_flusher_count = 0, cur_flusher_count = 0, target_flusher_count = 0;
    // 普通积压达到这个队列项数才启动刷盘，强制请求可越过门槛。
    int flusher_start_threshold = 0;
    // 按最大并发预分配的协程数组，调度时只轮询已启用部分。
    journal_flusher_co *co = NULL;
    // 绑定拥有此刷盘器的块存储实例，供调度和设备操作使用。
    blockstore_impl_t *bs = NULL;
    // 允许协程直接维护共享队列、扇区占用和同步计数。
    friend class journal_flusher_co;

    // 累计周期回收判断的进度，独占回收尝试结束后归零。
    int journal_trim_counter = 0;
    // 同一时刻只允许一个协程改写日志起始块，等待设备期间保持置位。
    bool trimming = false;
    // 日志起始块写缓冲，内存日志借用首块，磁盘日志单独分配。
    void* journal_superblock = NULL;

    // 正在处理对象或强制回收的协程数，包含异步等待中的任务。
    int active_flushers = 0;
    // 当前参加各类同步批次且尚未退出的协程总数。
    int syncing_flushers = 0;
    // 保存可加入、在途和已完成但仍有等待者的设备同步批次。
    std::list<flusher_sync_t> syncs;
    // 按对象登记刷盘占用，值为结束后需重刷的最高版本，零表示暂无追加请求。
    std::map<object_id, uint64_t> sync_to_repeat;

    // 按元数据扇区字节偏移共享按需读取的缓冲和引用计数。
    std::map<uint64_t, meta_sector_t> meta_sectors;
    // 保存待调度的对象顺序，强制插队可能留下重复项。
    std::deque<object_id> flush_queue;
    // 按对象记录合并后的最高待刷版本，出队时取走对应记录。
    std::unordered_map<object_id, uint64_t> flush_versions;
    // 记录尚未完成整块写入的元数据扇区，避免多个协程重叠提交。
    std::unordered_set<uint64_t> inflight_meta_sectors;

    // 从同对象历史中回退到日志已可刷的版本，成功时同时改写目标和迭代器。
    bool try_find_older(std::map<obj_ver_id, dirty_entry>::iterator & dirty_end, obj_ver_id & cur);
    // 有限遍历其余队列项，命中时接手另一可刷对象并登记占用。
    bool try_find_other(std::map<obj_ver_id, dirty_entry>::iterator & dirty_end, obj_ver_id & cur);
    // 排除当前回收协程后判断是否仍有其他日志推进来源。
    bool may_advance_except_one();

public:
    // 按照块存储配置创建共享状态和固定容量的刷盘协程池。
    journal_flusher_t(blockstore_impl_t *bs);
    // 销毁协程池并释放刷盘器自有的日志首块缓冲。
    ~journal_flusher_t();
    // 由块存储主循环调用，按写入深度调整并发并推进后台工作。
    void loop();
    // 只要仍有未解除的回收需求就返回真。
    bool is_trim_wanted() { return trim_wanted; }
    // 日志空间不足时判断是否还有排队、在途或潜在回收工作可等待。
    bool may_advance();
    // 供停机检查判断是否还有活跃协程或仍在取队列。
    bool is_active();
    // 返回待调度的队列项数，不包括已经领取的对象。
    size_t get_queue_size();
    // 通知刷盘器日志引用发生变化，有等待者时立即唤醒检查。
    void mark_trim_possible();
    // 登记一份强制回收需求并启动取队列。
    void request_trim();
    // 等待者恢复执行或撤销时归还一份回收需求。
    void release_trim();
    // 日志脏区边界推进后，按积压和回收需求重启停下的队列。
    void wakeup_on_journal_written();
    // 按对象合并最高稳定版本，新对象从队尾等待刷盘。
    void enqueue_flush(obj_ver_id oid);
    // 优先安排对象，强制时无论原先是否排队都插到队首并唤醒。
    void unshift_flush(obj_ver_id oid, bool force);
    // 已有协程处理该对象时委托其补排更高版本，返回假则需调用者自行排队。
    bool requeue_after_flush(obj_ver_id ov);
    // 回放撤销对象时取消待刷目标并删除首个匹配队列项。
    void remove_flush(object_id oid);
    void dump_diagnostics();
    // 按数据区字节位置查询是否存在正在复制日志片段的协程。
    bool is_mutated(uint64_t clean_loc);
};
