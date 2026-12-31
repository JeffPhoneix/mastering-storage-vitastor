// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// NFS proxy over VitastorKV database - defragmentation

#include <sys/time.h>

#include "nfs_proxy.h"
#include "nfs_common.h"
#include "nfs_kv.h"
#include "str_util.h"
#include "cli.h"

// 每个共享卷独立维护扫描游标、在途文件任务和本轮空间统计。
struct kv_fs_defrag_t
{
    // 借用代理访问集群数据、KV 元数据以及最终的卷删除命令。
    nfs_proxy_t *proxy = NULL;
    // 当前被扫描的共享卷编号包含池号，也是核对文件映射的来源卷。
    inode_t shared_ino = 0;
    // 试算只核对记录是否仍被引用，不搬迁文件或清除原卷。
    bool dry_run = false;
    // 即使实际搬迁完成，也可要求保留原卷的数据和索引。
    bool no_rm = false;
    // 未启用逐条跟踪时，此开关控制是否定期汇报扫描进度。
    bool progress = true;
    // 池位图中每一位覆盖的数据字节数，用于推算本批位图长度。
    uint64_t bitmap_granularity = 0;
    // 单批读取的字节数由池条带大小和配置的条带数决定。
    uint64_t buf_size = 0;
    // 单卷扫描复用这块接收区，逐文件回调另存所需的头字段。
    uint8_t *block_buf = NULL;

    // 上次进度输出的实时时钟值用于限制重复输出。
    timespec prev_progress = {};
    // 文件检查或搬迁报告的异常会阻止扫描继续派发新任务。
    int errcode = 0;
    // 标识已有批量读取在途，避免逐文件回调重复提交下一批。
    bool reading = false;
    // 当前批次位图没有置位时，扫描器将其视为卷的结束。
    bool empty = false;
    // 当前批次在共享卷内的绝对字节起点，初始从卷首扫描。
    uint64_t last_offset = 0;
    // 最后识别到的记录分配末端，作为本卷扫描得到的大小返回。
    uint64_t real_size = 0;
    // 下一处候选记录头相对当前批次起点的字节偏移。
    uint64_t buf_pos = 0;
    // 尚未回调的文件核对或搬迁数量，不包含批量读操作。
    uint64_t iodepth = 0;
    // 分别累计仍在使用或已搬迁的记录数，以及已失效的记录数。
    uint64_t num_moved = 0, num_unused = 0;
    // 两类记录都按头中的分配字节数统计，包含头部和分配填充。
    uint64_t bytes_moved = 0, bytes_unused = 0;
    // 试算读到的最大数值型 ctime，供全卷重算时作为打开时间估计值。
    uint64_t max_ctime = 0;
    // 标记扫描循环正在推进，防止同步完成的文件任务递归处理同一批。
    bool handling = false;
    // 向全卷遍历返回结果码、扫描末端字节数、无用字节数和最大变更时间。
    std::function<void(int, uint64_t, uint64_t, uint64_t)> cb;

    // 从卷内当前起点读取下一批数据和分配位图。
    void read();
    // 扫描已读批次，按并发上限派发文件任务并决定是否清卷。
    void handle_read();
    // 结束单卷任务，交回已累计的统计并释放扫描上下文。
    void finish(int retval);
};

// 单卷终态先释放接收区，再把结果通知遍历者并销毁自身。
void kv_fs_defrag_t::finish(int retval)
{
    // 移出完成函数，使其调用期间不依赖成员中的回调对象。
    auto cb = std::move(this->cb);
    // 结束本卷缓冲的使用，此处释放方式与入口的 malloc 分配方式不匹配。
    delete block_buf;
    block_buf = NULL;
    // 即使失败也交回当前统计，调用者须先检查结果码。
    cb(retval, real_size, bytes_unused, max_ctime);
    // 回调返回后单卷状态失效，后续不能再通过它推进扫描。
    delete this;
}

// 读取一批共享卷数据，依据返回位图决定扫描记录还是结束本卷。
void kv_fs_defrag_t::read()
{
    // 已记录文件任务错误时不再向集群发起新的批量读。
    if (errcode)
    {
        // 将此前记录的错误直接交给单卷完成路径。
        finish(errcode);
        return;
    }
    // 每批使用独立的集群操作，以便在完成后取出本批位图。
    auto op = new cluster_op_t;
    op->opcode = OSD_OP_READ;
    // 目标是待整理的原卷，按扫描游标读取一个固定大小的字节区间。
    op->inode = shared_ino;
    op->offset = last_offset;
    op->len = buf_size;
    // 将整批文件头和数据读入单卷复用缓冲。
    op->iov.push_back(block_buf, buf_size);
    // 提交前标记读取在途，逐文件回调此时不能另起一批。
    reading = true;
    // 完成回调持有扫描状态，先检查读取完整性再解释位图。
    op->callback = [this](cluster_op_t *op)
    {
        // 本批读已返回，后续扫描耗尽缓冲时可以提交下一批。
        reading = false;
        // 批量扫描必须取得整个区间，非负短读也无法可靠判断卷尾。
        if (op->retval != op->len)
        {
            fprintf(stderr, "Error reading 0x%jx bytes from volume 0x%jx at 0x%jx: %s (code %d)\n",
                op->len, shared_ino, op->offset, strerror(-op->retval), op->retval);
            // 非负异常长度转为 EIO，负错误原样结束，此分支没有等待逐文件任务。
            finish(op->retval >= 0 ? -EIO : op->retval);
        }
        else
        {
            // Check that any data was actually read or it's the last iteration
            // 每个分配粒度占一位，位数向上取整为需要检查的字节数。
            uint64_t bitmap_size = (op->len / bitmap_granularity + 7) / 8;
            // 从位图首字节开始检查整批是否存在已分配数据。
            uint64_t bitmap_pos = 0;
            // 先假定本批为空，发现任一置位后再取消卷尾判断。
            empty = true;
            // 每轮按八字节取位图，循环条件只检查读取起点是否仍在范围内。
            for (; bitmap_pos < bitmap_size; bitmap_pos += 8)
            {
                // 这组位中任一位为一，就需要继续检查本批的文件记录。
                if (*((uint64_t*)((uint8_t*)op->bitmap_buf + bitmap_pos)))
                    empty = false;
            }
            // 前一循环退出时游标已达到或越过位图长度，此处通常没有剩余字节。
            for (; bitmap_pos < bitmap_size; bitmap_pos++)
            {
                if (*((uint8_t*)((uint8_t*)op->bitmap_buf + bitmap_pos)))
                    empty = false;
            }
            // 批次起点已经更新，候选记录头从新缓冲首字节重新查找。
            buf_pos = 0;
            // 非空批次开始派发文件任务，空批次进入等待和收尾判断。
            handle_read();
        }
        // 位图检查结束后释放本批操作，卷数据保存在独立的扫描缓冲中。
        delete op;
    };
    // 提交集群读取，等待回调提供实际返回长度和位图。
    proxy->cli->execute(op);
}

// 以记录头为单位推进扫描，在文件任务完成后续扫、报错或清除原卷。
void kv_fs_defrag_t::handle_read()
{
    // 文件任务可能同步完成，外层循环仍在执行时由外层继续推进。
    if (handling)
    {
        return;
    }
    // 进入扫描临界区，直到本轮派发停止才允许回调重新驱动。
    handling = true;
    // 仅在批次非空、尚无错误、游标未耗尽且仍有并发名额时继续找头。
    while (!empty && !errcode && buf_pos < buf_size && iodepth < proxy->kvfs->defrag_iodepth)
    {
        // Next object header may be at any position after any number of zeroes
        // Commonly it's either in the beginning of a 4 KB sector or in the end of it
        // 候选位置命中共享头魔数时，后续字段给出文件编号和整段分配长度。
        if ((*(uint64_t*)(block_buf+buf_pos)) == SHARED_FILE_MAGIC_V1)
        {
            // 发起可能同步回调的文件任务前先占用一个并发名额。
            iodepth++;
            // 直接从扫描缓冲取头，当前路径未额外验证头长度和 alloc 范围。
            shared_file_header_t *hdr = (shared_file_header_t*)(block_buf+buf_pos);
            // 将批内位置换成卷内绝对字节偏移，供文件元数据核对。
            uint64_t shared_offset = last_offset + buf_pos;
            // 越过本记录完整分配区，避免把文件内容中的字节当成下一个头。
            buf_pos += hdr->alloc;
            // 按记录末端更新扫描大小，即使该记录稍后被判定为无用也计入跨度。
            real_size = shared_offset + hdr->alloc;
            // 按值保存编号、分配量和旧位置，下一批覆盖缓冲后仍能独立完成统计。
            auto move_cb = [this, ino = hdr->inode, alloc = hdr->alloc, shared_offset](int res, bool was_moved)
            {
                // 文件已经不存在可按失效记录处理，其他负错误必须停止后续派发。
                if (res < 0 && res != -ENOENT)
                {
                    fprintf(stderr, "Error checking/moving inode 0x%jx from volume 0x%jx offset 0x%jx: %s (code %d)\n",
                        ino, shared_ino, shared_offset, strerror(-res), res);
                    // 留下异常结果供扫描循环退出后统一收尾。
                    errcode = res;
                }
                else
                {
                    // 试算时该标志表示映射仍有效，实际整理时取自搬迁回调。
                    if (was_moved)
                    {
                        // 有效或已迁移记录按完整分配量计入使用字节和记录数。
                        bytes_moved += alloc;
                        num_moved++;
                    }
                    else
                    {
                        // 不再引用此位置的记录，其整段空间都计入可回收量。
                        bytes_unused += alloc;
                        num_unused++;
                    }
                    if (proxy->trace)
                    {
                        fprintf(
                            stderr, was_moved
                                ? (dry_run
                                    ? "In use inode 0x%jx (%ju bytes) in volume 0x%jx at offset 0x%jx\n"
                                    : "Moved inode 0x%jx (%ju bytes) in volume 0x%jx at offset 0x%jx\n")
                                : "Unused inode 0x%jx (%ju bytes) in volume 0x%jx at offset 0x%jx\n",
                            ino, alloc, shared_ino, shared_offset
                        );
                    }
                    else if (progress)
                    {
                        timespec now;
                        clock_gettime(CLOCK_REALTIME, &now);
                        if (now.tv_sec >= prev_progress.tv_sec+2)
                        {
                            prev_progress = now;
                            fprintf(stderr, "Processed %s, %s %s, unused %s\n", format_size(real_size).c_str(),
                                dry_run ? "in use" : "moved", format_size(bytes_moved).c_str(), format_size(bytes_unused).c_str());
                        }
                    }
                }
                // 无论成功、失效或出错，都先归还本文件占用的并发名额。
                iodepth--;
                // 释放名额后续扫，最后一个回调也可能触发错误收尾或清卷。
                handle_read();
            };
            // 试算通过读取文件元数据估计存活空间，不向新位置写文件。
            if (dry_run)
            {
                // 按头中的文件编号查询当前映射，此处使用默认的禁用缓存方式。
                kv_read_inode(proxy, hdr->inode, [=](int res, const std::string & value, json11::Json attrs)
                {
                    // 取属性中的数值型变更时间并截为整数，供后续闲置判断参考。
                    uint64_t ctime = (uint64_t)attrs["ctime"].number_value();
                    // 在判断旧位置是否仍有效之前，就把本次变更时间纳入最大值。
                    if (max_ctime < ctime)
                        max_ctime = ctime;
                    // 查询成功且卷号、头偏移都吻合，才能认定文件仍占用这段空间。
                    move_cb(res, !res && attrs["shared_ino"] == shared_ino && attrs["shared_offset"] == shared_offset);
                });
            }
            else
            {
                // 交给写路径核对原卷和偏移，并按当前映射决定是否重新分配文件。
                nfs_move_inode_from(proxy, hdr->inode, shared_ino, shared_offset, move_cb);
            }
        }
        else
        {
            // 未命中魔数时只前进八字节，继续寻找填充区之后的记录头。
            buf_pos += 8;
        }
    }
    // 本轮派发已停止，后续文件回调可以重新进入扫描器。
    handling = false;
    // 文件任务失败优先于卷尾判断，避免在搬迁出错后继续清卷。
    if (errcode)
    {
        // 还有逐文件任务持有扫描状态时，等待它们各自回调归还名额。
        if (iodepth)
        {
            // Wait for completion
            return;
        }
        // 逐文件任务已全部返回，向上层报告错误并保留原卷。
        finish(errcode);
    }
    // 首个没有分配置位的批次作为扫描终点，不再继续向后读卷。
    else if (empty)
    {
        // 即使已经发现卷尾，也必须等此前派发的文件任务全部完成。
        if (iodepth)
        {
            // Wait for completion
            return;
        }
        // Finish - now we can purge shared inode
        fprintf(
            stderr, dry_run
                ? "Estimated volume 0x%jx - in use %s (%ju files), unused %s (%ju files), last inode change time %s\n"
                : "Defragmented volume 0x%jx - moved %s (%ju files), unused %s (%ju files), last inode change time %s. Purging volume data\n",
            shared_ino, format_size(bytes_moved).c_str(), num_moved, format_size(bytes_unused).c_str(), num_unused, format_datetime(max_ctime).c_str()
        );
        // 试算和要求保留原卷的实际搬迁都跳过数据及元数据删除。
        if (dry_run || no_rm)
        {
            // 直接交付扫描结果，原卷和 shared 索引继续存在。
            finish(0);
        }
        else
        {
            // 先让命令循环异步清除卷数据，等待结果后才决定能否删除 KV 键。
            proxy->cmd->loop_and_wait(proxy->cmd->start_rm_data(json11::Json::object {
                // 删除命令分别接收池内 inode 编号和池号，不能重复编码池位。
                { "inode", INODE_NO_POOL(shared_ino) },
                { "pool", (uint64_t)INODE_POOL(shared_ino) },
                { "progress", (uint64_t)proxy->trace }
            }), [this](const cli_result_t & r)
            {
                // 数据删除命令返回非零错误时保留卷属性和索引。
                if (r.err)
                {
                    fprintf(stderr, "Failed to remove volume 0x%jx data: %s (code %d)\n",
                        shared_ino, r.text.c_str(), r.err);
                    // 将命令错误码原样传出，这里没有把正 errno 转为负数。
                    finish(r.err);
                }
                else
                {
                    // 卷数据删除成功后先删除保存共享卷属性的 inode 键。
                    proxy->db->del(kv_inode_key(shared_ino), [=](int res)
                    {
                        // 属性删除失败时不继续清理索引，数据删除已经完成。
                        if (res < 0)
                        {
                            fprintf(stderr, "Failed to remove volume key %s: %s (code %d)\n",
                                kv_inode_key(shared_ino).c_str(), strerror(-res), res);
                            // 将属性键删除错误交回遍历者，本路径不恢复已清除的数据。
                            finish(res);
                        }
                        else
                        {
                            // 卷属性已经移除，最后删除供后续整理枚举的 shared 索引键。
                            proxy->db->del(kv_inode_prefix_key(shared_ino, "shared"), [=](int res)
                            {
                                // 索引删除失败会留下指向已删除卷属性的残余键。
                                if (res < 0)
                                {
                                    fprintf(stderr, "Failed to remove volume key %s: %s (code %d)\n",
                                        kv_inode_prefix_key(shared_ino, "shared").c_str(), strerror(-res), res);
                                }
                                // 以最后一次索引删除的结果结束本卷，无论成功还是失败都通知上层。
                                finish(res);
                            });
                        }
                    });
                }
            });
        }
    }
    // 缓冲已扫完且没有批量读在途时即可续读，先前的文件任务仍可能未完成。
    else if (!reading && buf_pos >= buf_size)
    {
        // 按实际扫描跨度推进，末条记录跨过批尾时直接跳至其分配末端。
        last_offset += buf_pos;
        // 从新的绝对位置读取下一批，文件任务达到上限时由后续回调恢复扫描。
        read();
    }
}

// Linear read all object headers, check which of them are still alive, move them away
// 依据共享卷所在池配置一次单卷扫描，分别控制是否搬迁和是否删除原卷。
void kv_fs_state_t::defrag_volume(inode_t ino, bool no_rm, bool dry_run, std::function<void(int, uint64_t, uint64_t, uint64_t)> cb)
{
    // 共享卷编号自带池号，必须使用该池的条带大小和位图粒度。
    auto pool_it = proxy->cli->st_cli->pool_config.find(INODE_POOL(ino));
    // 找不到池配置就无法确定扫描布局，跳过该卷。
    if (pool_it == proxy->cli->st_cli->pool_config.end())
    {
        fprintf(stderr, "Volume 0x%jx references a non-existing pool with ID %u, skipping\n", ino, INODE_POOL(ino));
        // 用成功状态和全零统计通知调用者，此处没有实际读取或删除卷。
        cb(0, 0, 0, 0);
        return;
    }
    // 为本卷建立跨批次存活的扫描状态，最终由 finish 自行销毁。
    auto st = new kv_fs_defrag_t;
    // 保存代理和来源卷，供文件位置核对及最后清卷使用。
    st->proxy = proxy;
    st->shared_ino = ino;
    // 试算控制是否发起搬迁，保留选项单独控制搬迁后的原卷删除。
    st->dry_run = dry_run;
    st->no_rm = no_rm;
    // 将配置的每批条带数换算成一次集群读取的字节数。
    st->buf_size = pool_it->second.pg_stripe_size * defrag_block_count;
    // 一次分配整个批次的接收区，后续批量读取复用此内存。
    st->block_buf = (uint8_t*)malloc_or_die(st->buf_size);
    // 保存每个位对应的字节跨度，用于判断后续批次是否为空。
    st->bitmap_granularity = pool_it->second.bitmap_granularity;
    // 在首次提交前安装完成通知，允许读取立即返回结果。
    st->cb = cb;
    clock_gettime(CLOCK_REALTIME, &st->prev_progress);
    // 从零偏移开始，后续批次由读取及文件任务回调驱动。
    st->read();
}

// 全卷整理保留一个共享索引游标，逐卷完成属性查询、统计重算和整理。
struct kv_fs_defrag_all_t
{
    // 游标关闭后把最终结果交给命令入口，由入口结束事件循环。
    std::function<void(int)> cb;
    // 借用同一代理访问共享卷索引、卷属性和单卷整理服务。
    nfs_proxy_t *proxy = NULL;
    // 全局试算跳过实际搬迁，但仍可能更新统计或删除残留索引。
    bool dry_run = false;
    // 将保留原卷的要求传给每次实际整理。
    bool no_rm = false;
    // 强制逐卷重新扫描统计，即使卷属性已经保存大小和时间。
    bool recalc_stats = false;
    // 允许无打开时间或缺少非零大小、移除量的卷参与比例筛选。
    bool include_empty = false;

    // 整次遍历共用启动时刻，按其秒值判断各卷闲置时间。
    timespec now = {};
    // 持有 shared 前缀的 KV 枚举游标，跨越单卷异步任务保留位置。
    void *list_shared = NULL;
    // 当前索引键解出的含池号共享卷编号。
    uint64_t ino = 0;
    // 当前共享卷的 inode 属性，提供已有的空间和打开时间统计。
    json11::Json ientry;
    // 记录当前卷是否已试扫过，避免全局试算再次读取同一卷。
    bool recalc = false;
    // 卷大小以字节计，重算后采用最后一个已识别分配区的末端。
    uint64_t real_size = 0;
    // 已移除或经试扫确认不再使用的分配字节数，用于比对整理比例。
    uint64_t removed_size = 0;
    // 用于判断闲置的时间秒值，重算时取试扫得到的最大文件变更时间。
    uint64_t opentime = 0;
    // 最近一次异步步骤交回的结果码，由对应恢复点决定是否终止遍历。
    int res = 0;

    // 初次调用建立游标，后续按回调传入的阶段编号恢复当前卷。
    void run(int);
};

// 串行消费共享卷索引，在每个异步步骤结束后恢复到对应的筛选或收尾位置。
void kv_fs_defrag_all_t::run(int st)
{
    // 索引枚举已返回一项或终止信号，先判定是否还有卷可处理。
    if (st == 1)
        goto resume_1;
    // 当前卷属性已返回，检查是否需要清理孤立索引。
    else if (st == 2)
        goto resume_2;
    // 残留索引删除回调已到，直接请求下一项。
    else if (st == 3)
        goto resume_3;
    // 统计试扫结束，决定是否将估算结果写回卷属性。
    else if (st == 4)
        goto resume_4;
    // 统计写回结束，继续用内存中的统计筛选本卷。
    else if (st == 5)
        goto resume_5;
    // 选中卷的整理已返回，检查是否还能继续枚举。
    else if (st == 6)
        goto resume_6;
    // 首次进入时固定本轮筛选使用的时间基准。
    clock_gettime(CLOCK_REALTIME, &now);
    // 将枚举范围限制在 shared 前缀到其字典序上界之间。
    list_shared = proxy->db->list_start("shared", kv_prefix_end("shared"));
    // 首次取项时注册回调，后续传空回调即可沿同一游标复用它。
    proxy->db->list_next(list_shared, [this](int res, const std::string & key, const std::string & value)
    {
        // 枚举过程中的其他负错误需要保留并终止本次整理。
        if (res < 0 && res != -ENOENT)
            this->res = res;
        // 游标耗尽或已经越出 shared 前缀都视为正常枚举结束。
        else if (res == -ENOENT || key.substr(0, 6) != "shared")
            this->res = -ENOENT;
        else
        {
            // 保留本次枚举状态，覆盖上一卷处理遗留的结果。
            this->res = res;
            // 跳过六字节 shared 前缀，从键名恢复共享卷编号。
            this->ino = kv_key_inode(key, 6);
        }
        // 回到取项完成点，由同一处区分正常结束和异常退出。
        run(1);
    });
    return;
    // 每一卷由游标回调重新进入，异步步骤提交后先返回，结束时跳出关闭游标。
    while (true)
    {
resume_1:
        // 没有可处理的索引项时停止枚举，保留真正的查询错误。
        if (res < 0)
        {
            // 只有表示枚举结束的 ENOENT 转成成功结果。
            if (res == -ENOENT)
                res = 0;
            break;
        }
        // 索引值不保存卷统计，需按编号另查 inode 属性键。
        kv_read_inode(proxy, ino, [this](int res, const std::string & value, json11::Json attrs)
        {
            // 保存查询状态和本卷属性，避免回调结束后依赖临时参数。
            this->res = res;
            this->ientry = attrs;
            // 从卷属性检查处继续，当前游标暂不前移。
            run(2);
        });
        return;
resume_2:
        // 仅对卷属性不存在的结果单独分流，其他查询错误没有在此直接退出。
        if (res == -ENOENT)
        {
            // This shared inode is already removed
            // 卷属性已经消失，尝试删除仍可被枚举到的 shared 索引。
            proxy->db->del(kv_inode_prefix_key(ino, "shared"), [this](int res)
            {
                // 此处不保存索引删除结果，失败也会继续枚举其他卷。
                run(3);
            });
            return;
resume_3:
            // 沿原游标取下一项，复用首次注册的枚举回调。
            proxy->db->list_next(list_shared, NULL);
            return;
        }
        // 以卷属性保存的大小作为计算无用空间比例的分母。
        real_size = ientry["size"].uint64_value();
        // 取累计移除字节数，后续与按比例计算的门槛比较。
        removed_size = ientry["removed"].uint64_value();
        // 通过数值接口取得最后打开时间，截为整数秒参与闲置判断。
        opentime = (uint64_t)ientry["opentime"].number_value();
        // 开始处理新卷时清除上一卷已经试扫的标记。
        recalc = false;
        // 大小和打开时间必须同时为零才自动重算，显式重算选项可直接触发。
        if (!real_size && !opentime || recalc_stats)
        {
            // Statistics are missing - recalculate statistics
            // 记录此次试扫，供下方判断全局试算是否还需要第二次扫描。
            recalc = true;
            fprintf(stderr, "Shared volume 0x%jx misses size and removal statistics, recalculating\n", ino);
            // 同时开启保留原卷和试算，只核对文件位置以重建统计。
            proxy->kvfs->defrag_volume(ino, true, true, [this](int res, uint64_t sz, uint64_t rm, uint64_t tm)
            {
                // 先保存扫描结果，失败时不将部分统计写入卷属性。
                this->res = res;
                // 用扫描末端和失效记录分配量替换原有的两项字节统计。
                this->real_size = sz;
                this->removed_size = rm;
                // 用扫描得到的最大文件变更时间估计卷最后活动时间。
                this->opentime = tm;
                // 回到统计重算完成点，检查结果后再写回。
                run(4);
            });
            return;
resume_4:
            // 试扫返回负错误时终止整次遍历，不继续依据不完整统计筛选。
            if (res < 0)
            {
                break;
            }
            // 允许首次读缓存并按旧值条件更新卷属性，全局试算也会进入此写回。
            proxy->kvfs->update_inode(ino, true, [this](json11::Json::object & ientry)
            {
                // 仅替换卷大小、无用字节数和打开时间，保留其他 inode 属性。
                ientry["size"] = real_size;
                ientry["removed"] = removed_size;
                ientry["opentime"] = opentime;
            }, [this](int res)
            {
                // 保存条件更新的最终结果，冲突重查由 update_inode 内部处理。
                this->res = res;
                // 写回完成后再进入本卷是否需要整理的判断。
                run(5);
            });
            return;
resume_5:
            // 写回失败只告警，当前卷仍使用刚算出的内存统计。
            if (res < 0)
            {
                fprintf(stderr, "Warning: Failed to update shared volume 0x%jx metadata: %s (code %d)\n", ino, strerror(-res), res);
            }
        }
        // 有打开时间的卷必须严格超过闲置期限，无时间的卷需显式允许纳入。
        if ((opentime && opentime < now.tv_sec - proxy->kvfs->volume_untouched_sec || !opentime && include_empty) &&
            // 默认还要求卷大小和移除量均非零，纳入空卷时放宽这一限制。
            (real_size && removed_size || include_empty) &&
            // 所有候选卷仍须达到按整数除法计算的无用字节门槛，等于门槛也入选。
            removed_size >= (real_size * proxy->kvfs->defrag_percent / 100))
        {
            // This volume needs defrag
            fprintf(
                stderr, "Shared volume 0x%jx requires defragmentation: last "
                "open-for-append time %s, size %s, removed %s\n",
                ino, format_datetime(opentime).c_str(), format_size(real_size).c_str(), format_size(removed_size).c_str()
            );
            // 只有已经试扫过且本轮仅需试算时，才可省去再次扫描。
            if (!recalc || !dry_run)
            {
                // 按用户指定的保留和试算选项处理入选卷，本阶段只消费结果码。
                proxy->kvfs->defrag_volume(ino, no_rm, dry_run, [this](int res, uint64_t, uint64_t, uint64_t)
                {
                    // 记录单卷完成结果，下一项必须等本卷处理返回后才能启动。
                    this->res = res;
                    // 从单卷结束点判断是否停止全卷遍历。
                    run(6);
                });
                return;
resume_6:
                // 此处只把负值视为失败，删除命令原样返回的正错误码不会触发退出。
                if (res < 0)
                {
                    break;
                }
            }
        }
        else
        {
            fprintf(
                stderr, "Shared volume 0x%jx does not require defragmentation: last "
                "open-for-append time %s, size %s, removed %s\n",
                ino, format_datetime(opentime).c_str(), format_size(real_size).c_str(), format_size(removed_size).c_str()
            );
        }
        // 本卷已完成或未达到筛选门槛，继续用原回调获取下一卷。
        proxy->db->list_next(list_shared, NULL);
        return;
    }
    // 枚举耗尽或遇到终止错误时释放 KV 游标，不再请求新项。
    proxy->db->list_close(list_shared);
    // 取出命令完成函数，准备结束整次共享卷遍历。
    auto cb = std::move(this->cb);
    // 将最终状态交给代理命令入口，入口据此收到完成通知。
    cb(res);
    // 当前卷已无待续步骤，释放全卷任务持有的状态。
    delete this;
}

// 从整理命令配置构造一次全卷遍历，将筛选和搬迁交给异步状态机。
void kv_fs_state_t::defrag_all(json11::Json cfg, std::function<void(int)> cb)
{
    // 为整次命令保留同一份配置、游标和逐卷统计。
    auto st = new kv_fs_defrag_all_t;
    // 绑定命令完成通知和代理，跨越所有卷的异步回调。
    st->cb = cb;
    st->proxy = proxy;
    // 试算模式只检查卷内记录的使用情况，跳过实际文件搬迁。
    st->dry_run = cfg["dry_run"].bool_value();
    // 保留选项允许文件迁出后仍留下原卷及其元数据。
    st->no_rm = cfg["no_rm"].bool_value();
    // 强制重算时，每卷都先执行一次不搬迁的扫描。
    st->recalc_stats = cfg["recalc_stats"].bool_value();
    // 将缺少时间或非零空间统计的卷也纳入候选判断。
    st->include_empty = cfg["include_empty"].bool_value();
    // 从初始阶段记录当前时间并打开共享卷索引游标。
    st->run(0);
}

// 升级入口从已有 inode 属性重建共享卷索引，使整理命令可以按前缀发现这些卷。
void kv_fs_state_t::upgrade_db(std::function<void(int)> cb)
{
    // In the future, FS metadata format upgrades should be added here
    // Currently we only do one thing: we create missing shared inode list keys ("sharedXXX")
    // 先读取数据库版本并保留原始值，结束时用它判断版本键是否被并发改写。
    proxy->db->get("version", [=](int res, const std::string & ver_value)
    {
        // 允许旧库没有版本键，其他读取错误无法确定升级条件。
        if (res < 0 && res != -ENOENT)
        {
            // 版本查询失败时直接通知命令入口，不开始扫描 inode。
            cb(res);
            return;
        }
        // 缺少版本键时保留空 JSON 值，后续进入索引补建路径。
        json11::Json ver;
        // 只有实际读到版本键时才解析其内容。
        if (res == 0)
        {
            std::string err;
            // 保留版本的 JSON 类型，以区分数字版本和对象形式的版本信息。
            ver = json11::Json::parse(ver_value, err);
            // 已存在但无法解析的版本不能按未升级数据库处理。
            if (err != "")
            {
                fprintf(stderr, "Invalid JSON in `version` key, value: %s, error: %s\n", ver_value.c_str(), err.c_str());
                // 将损坏的版本内容作为无效输入返回，避免继续改写索引。
                cb(-EINVAL);
                return;
            }
        }
        // 数值大于一或对象形式的版本直接跳过，数值一仍会重新扫描索引。
        if (ver.uint64_value() > 1 || ver.is_object())
        {
            // 对不适用本轮补建的版本直接报告完成。
            cb(0);
            return;
        }
        // Create missing shared inode index keys
        // 按 i 前缀遍历 inode 属性，寻找已经存在但可能缺少索引的共享卷。
        auto list_inodes = proxy->db->list_start("i", kv_prefix_end("i"));
        // 注册逐项解析回调，后续索引写入完成后再请求下一条。
        proxy->db->list_next(list_inodes, [=](int res, const std::string & key, const std::string & value)
        {
            // 枚举耗尽、离开 i 前缀或遇到 id 键时停止扫描，其他错误没有单独分支。
            if (res == -ENOENT || key.substr(0, 1) != "i" || key == "id")
            {
                // 在提交版本更新前关闭已经不再需要的 inode 游标。
                proxy->db->list_close(list_inodes);
                // 尝试把版本键写成数值一，写入条件由后面的旧值比较函数决定。
                proxy->db->set("version", "1", [=](int res)
                {
                    // 版本写入回调没有透传结果，即使写入失败也通知调用者成功。
                    cb(0);
                }, [=](int res, const std::string & value)
                {
                    // 版本键仍不存在或当前内容与最初读取的原值相同才允许覆盖。
                    return res == -ENOENT || ver_value == value;
                });
                return;
            }
            // 跳过单字节 i 前缀，从属性键恢复含池号的 inode 编号。
            uint64_t inode_id = kv_key_inode(key, 1);
            // 无法解析出有效编号时跳过该键，避免为错误编号创建索引。
            if (!inode_id)
            {
                fprintf(stderr, "Invalid inode key %s, skipping\n", key.c_str());
            }
            else
            {
                std::string err;
                // 解析 inode 属性，依靠类型字段识别承载小文件的共享卷。
                auto ientry = json11::Json::parse(value, err);
                // 损坏的属性无法判断卷类型，记录问题后继续枚举。
                if (err != "")
                {
                    fprintf(stderr, "Invalid JSON in key %s (inode %ju), skipping\n", key.c_str(), inode_id);
                }
                // 只有共享卷自身需要索引，引用共享卷的普通文件不在此建键。
                else if (ientry["type"] == "shared")
                {
                    // 用 shared 前缀编码卷号并写入空对象，整理时只需从键名取回编号。
                    proxy->db->set(kv_inode_prefix_key(inode_id, "shared"), "{}", [=](int res)
                    {
                        // 单项索引写入失败仅记录错误，不阻止后续卷的补建。
                        if (res < 0)
                        {
                            fprintf(stderr, "Error writing key %s: %s (code %d)\n",
                                kv_inode_prefix_key(inode_id, "shared").c_str(), strerror(-res), res);
                        }
                        // 等本项写入回调返回结果后再推进游标，避免同时发起多项补建。
                        proxy->db->list_next(list_inodes, NULL);
                    });
                    // 本项已由写入回调负责续扫，不能再从下方重复取项。
                    return;
                }
            }
            // 跳过无效键、坏属性和非共享卷后，直接复用原回调读取下一项。
            proxy->db->list_next(list_inodes, NULL);
        });
    });
}
