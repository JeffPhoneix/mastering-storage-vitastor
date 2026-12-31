// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

// 描述对象的一段有效内容及其实际读取范围，供前台读和后台合并共用。
struct copy_buffer_t
{
    // 标明数据来源、是否补齐校验块、是否借用缓冲以及是否跳过校验。
    uint32_t copy_flags;
    // offset 和 len 是对象内有效字节范围，disk_loc 加 disk_offset 是区域内读起点，disk_len 是实际读取字节数。
    uint64_t offset, len, disk_loc, disk_offset, disk_len;
    // 可指向自有读缓冲、内存日志或另一读取项的子区间，释放时须区分归属。
    uint8_t *buf;
    // 来源堆条目提供校验数组和内部位图，纯填零或借用片段无需独立验算。
    heap_entry_t *wr;
};

struct meta_sector_t
{
    uint64_t offset, len;
    int state;
    void *buf;
    int usage_count;
};

struct flusher_meta_write_t
{
    uint64_t sector, pos;
    bool submitted;
    void *buf;
    std::map<uint64_t, meta_sector_t>::iterator it;
};

// 一组协程共享数据设备同步，先等全部成员写完，再等同步结果传给每个成员。
struct flusher_data_sync_t
{
    // 已加入且未中途放弃合并的协程数。
    int member_count = 0;
    // 已收齐数据写回调的成员数，首个成员就绪后停止接纳新成员。
    int ready_count = 0;
    // 已看到同步完成并离开批次的成员数，最后一个负责删除批次。
    int done_count = 0;
    // 已安排数据同步请求，其他到达的成员改等共享结果。
    bool sent = false;
    // 发起者收齐同步回调后置位，允许同批成员继续发布合并记录。
    bool done = false;
};

// 协程通过这个调度器共享对象占用表和设备同步状态。
class journal_flusher_t;

// Journal flusher coroutine
// 保存一次对象合并跨越多轮事件循环的现场，挂起期间仍可持有堆读者引用。
class journal_flusher_co
{
    // 借用所属块存储的堆、设备布局和异步提交队列。
    blockstore_impl_t *bs;
    // 回指拥有本协程的调度器，便于协调同一对象和共享同步批次。
    journal_flusher_t *flusher;
    // 协程数组下标，零号额外承担受压同步和周期性超级块更新。
    int co_id;
    // wait_state 为零时可取新任务，非零记录恢复位置，wait_count 统计本阶段未返回的 I/O。
    int wait_state, wait_count;
    // 当前取得的提交槽，取不到时保存恢复位置并让出事件循环。
    struct io_uring_sqe *sqe;
    // 提交槽关联的回调上下文，保存本次 I/O 的向量和完成函数。
    struct ring_data_t *data;
    // 启用校验时容纳一个数据块的校验项，先可用于打孔，再写入最终合并结果。
    uint8_t *new_csums = NULL;
    // 三份位图共用的分配起点，第一份记录合并后哪些粒度单元有数据。
    uint8_t *new_bmp = NULL;
    // 第三份位图暂时清除即将被覆盖的旧数据范围，供严格校验更新使用。
    uint8_t *punch_bmp = NULL;
    // 第二份位图保留选中版本的外部位图，随新大写记录一起发布。
    uint8_t *new_ext_bmp = NULL;

    // 读写回调分别核对预期长度并扣减等待数，零长度写回调也用于同步请求。
    std::function<void(ring_data_t*)> simple_callback_r, simple_callback_w;

    // 当前从合并队列取出的对象，也是登记在途合并和释放读者引用的键。
    object_id cur_oid;
    // 扫描时指向对象链头，异步读取和解除读者保护后按对象重新查找。
    heap_entry_t *cur_obj;
    // 扫描和更新超级块时取已同步水位，发起设备同步时暂存待确认的完成水位。
    uint64_t fsynced_lsn;
    // 记录可合并到的版本、复用的 LSN、基底条目及是否生成删除记录。
    heap_compact_t compact_info;
    // 原地合并的基底在数据区内的字节位置，删除路径用 UINT64_MAX 表示无基底。
    uint64_t clean_loc;
    // 堆返回的待写元数据块编号，用于排队和查询写回状态。
    uint32_t modified_block;
    // 已从较新写记录取得外部位图时，禁止旧版本或基底再次覆盖它。
    bool bitmap_copied;
    // 另一协程取到同一对象时置位，本轮成功后重新扫描该对象。
    bool should_repeat;

    // 前部按对象偏移排列有效片段，尾部可追加供部分校验块补读的整块缓冲。
    std::vector<copy_buffer_t> read_vec;
    // 按从新到旧保存可直接复制校验项的小写，应用时反向遍历。
    std::vector<heap_entry_t*> csum_copy;
    // 补读前记录首片段起点和末片段排他终点，单位为对象内字节，空向量时均为零。
    uint32_t overwrite_start, overwrite_end;
    // i 保留挂起时的片段下标，res 保留取队或修改堆条目的返回码。
    int i, res;
    // 有校验块只被部分覆盖而需要读取旧内容时置位。
    bool read_to_fill_incomplete;
    // 需独立从日志复制到数据区的片段数，决定是否加入数据同步批次。
    int copy_count;
    // 指向本协程加入的共享同步批次，挂起期间由调度器的链表保存。
    std::list<flusher_data_sync_t>::iterator cur_sync;

    // 调度器直接配置协程资源，并检查尾部协程能否退出调度范围。
    friend class journal_flusher_t;

    // 将缺口两端不足一个校验块的字节区间交给回调，允许回调推进插入位置。
    void iterate_checksum_holes(std::function<void(int & pos, uint32_t hole_start, uint32_t hole_end)> cb);
    // 为部分覆盖的校验块安排旧数据读取，并把缺失片段插回有序范围。
    void fill_partial_checksum_blocks();
    // 释放本轮自有缓冲，保留内存日志及借用片段指向的共享存储。
    void free_buffers();
    // 验证读入内容，返回 EBUSY 表示已备好打孔材料，ENOENT 或 EDOM 要求放弃合并。
    int check_and_punch_checksums();
    // 按合并后的有效位图及新旧片段重算受影响的大校验块。
    bool calc_block_checksums();
    // 排队写 modified_block，返回真表示该块已退出待写表。
    bool write_meta_block(int wait_base);
    // 读取尚未驻留内存的日志和数据片段，所有读回调结束后返回真。
    bool read_buffered(int wait_base);
    // 在开始复制前登记本协程，让同批同步等待本次数据写。
    void init_fsync_data();
    // 以 wait_base 区分恢复阶段，等本批写完并收到共享数据同步结果。
    bool fsync_data(int wait_base);
    // 在覆盖基底前按配置同步已写出的打孔元数据。
    bool fsync_meta(int wait_base);
    // 对需要同步的设备发起请求，完成后向堆确认提交前的完成水位。
    bool fsync_buffer(int wait_base);
    // 串行更新超级块中的已完成 LSN，等待带数据同步语义的写返回。
    bool trim_lsn(int wait_base);
public:
    // 建立可反复使用的读写回调，设备和工作缓冲由调度器随后绑定。
    journal_flusher_co();
    // 归还协程的校验、位图及尚未清理的读取缓冲。
    ~journal_flusher_co();
    // 从上次挂起处推进，返回假表示需要后续调度，队列无任务时返回真。
    bool loop();
};

// Journal flusher itself
// 统一调度堆格式的后台合并，协调前台空间等待、持久化等待和对象去重。
class journal_flusher_t
{
    // 等待回收或同步的请求引用总数，非零时允许低于队列启动阈值仍调度。
    int force_start = 0;
    // 其中明确等待前序 LSN 持久化的请求数，驱动零号协程同步。
    int force_fsync = 0;
    // 依次保存并发下限、数组容量、当前调度数及按写深度算出的目标数。
    int min_flusher_count = 0, max_flusher_count = 0, cur_flusher_count = 0, target_flusher_count = 0;
    // 按最大并发预建的协程数组，缩减调度范围时不销毁工作缓冲。
    journal_flusher_co *co;
    // 所属块存储负责驱动调度器并提交本轮准备好的异步请求。
    blockstore_impl_t *bs;
    // 允许各协程直接更新共享的在途对象表、活动计数和同步状态。
    friend class journal_flusher_co;

    // 对象到本轮合并 LSN 的映射，既防重复合并，也供意图写识别尚在发布的大写。
    robin_hood::unordered_flat_map<object_id, uint64_t> flushing;
    // 活动合并和额外同步阶段的计数，同一协程进入嵌套阶段时可重复计入。
    int active_flushers = 0;
    // 表头接收尚未开始就绪的新成员，旧批次保留到所有成员离开。
    std::list<flusher_data_sync_t> data_syncs;
    // 严格校验路径中仍在读取部分校验块的协程数，非零时推迟打孔元数据同步。
    int wanting_meta_fsync = 0;
    // 已有协程占用打孔元数据同步阶段，其他协程等待其释放。
    bool fsyncing_meta = false;
    // 后台设备同步进行中时非零，前台 do_sync 据此等待。
    int syncing_buffer = 0;
    // 从修改共享超级块到同步写回完成期间置位，避免并发写入顺序颠倒。
    bool trimming_lsn = false;

public:
    // 按块存储配置建立协程池和可复用的位图、校验工作区。
    journal_flusher_t(blockstore_impl_t *bs);
    // 销毁整个协程数组，由各协程归还自己的分配。
    ~journal_flusher_t();
    // 块存储每轮提交前调用，按当前负载推进可运行的协程。
    void loop();
    // 返回后台设备同步占用计数，非零时前台同步需稍后重查。
    int get_syncing_buffer();
    // 查询对象正在合并的 LSN，没有登记时返回零。
    uint64_t get_flushing_lsn(object_id oid);
    // 供安全停止检查判断是否仍有后台工作处于活动阶段。
    bool is_active();
    // 登记一个等待合并进度的请求，并唤醒事件循环。
    void request_trim();
    // 前台观察到合并计数增加后撤销对应的强制调度引用。
    void release_trim();
    // 前序条目尚未持久化而限制新条目放置时，请求后台推进同步。
    void request_fsync();
    // 前台确认目标 LSN 已同步后撤销同步和调度两项引用。
    void release_fsync();
    void dump_diagnostics();
};
