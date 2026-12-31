// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "str_util.h"
#include "impl.h"
#include "internal.h"

namespace v1 {

// 元数据槽依次经历空闲、等待读取、等待解析，必要时再等待回写。
#define INIT_META_EMPTY 0
#define INIT_META_READING 1
#define INIT_META_READ_DONE 2
#define INIT_META_WRITING 3

// 初始化必须取得提交槽及其完成上下文，队列已满时直接抛错。
#define GET_SQE() \
    sqe = bs->get_sqe();\
    if (!sqe)\
        throw std::runtime_error("io_uring is full during initialization");\
    data = ((ring_data_t*)sqe->user_data)

// 按 64 位字检查整个头块，只有全零才走空设备初始化。
static bool iszero(uint64_t *buf, int len)
{
    // len 是字数，发现任一非零字就交给格式校验分支。
    for (int i = 0; i < len; i++)
        if (buf[i] != 0)
            return false;
    // 扫完仍无非零内容，调用者可按空头块处理。
    return true;
}

// 元数据读取器借用宿主，设备和恢复出的索引均由宿主持有。
blockstore_init_meta::blockstore_init_meta(blockstore_impl_t *bs)
{
    this->bs = bs;
}

// 在完成回调中结算一次元数据请求，再通知主循环继续启动。
void blockstore_init_meta::handle_event(ring_data_t *data, int buf_num, const char *op)
{
    // 短读、短写和负错误都不能推进槽状态，同步请求则期望返回零。
    if (data->res != data->iov.iov_len)
    {
        // 双缓冲请求使用各自偏移，独立请求使用最近保存的操作位置。
        throw std::runtime_error(strprintf(
            "%s failed at offset %ju: got %s (code %d), but expected %zu",
            op, (buf_num >= 0 ? bufs[buf_num].offset : last_read_offset), strerror(-data->res),
            data->res, data->iov.iov_len
        ));
    }
    // 头块、补清和同步共用计数，但不占用正文槽。
    if (buf_num >= 0)
    {
        // 读入或初始化清零后都要交给解析器，修订回写后则直接释放槽。
        bufs[buf_num].state = (bufs[buf_num].state == INIT_META_READING
            ? INIT_META_READ_DONE
            : INIT_META_EMPTY);
    }
    // 先扣减在途数，再唤醒检查等待条件的主循环。
    submitted--;
    bs->ringloop->wakeup();
}

// 先确认盘上布局，再扫描正文、清除失效槽并完成首次初始化。
int blockstore_init_meta::loop()
{
    // 按上次等待点续跑，避免重复申请缓冲或提交同一请求。
    if (wait_state == 1)      goto resume_1;
    // 正文槽完成后继续安排下一批并消费已读内容。
    else if (wait_state == 2) goto resume_2;
    // 写头返回后还要经过一次可选的数据同步。
    else if (wait_state == 3) goto resume_3;
    // 写头前后的同步共用等待点，由 header_written 区分。
    else if (wait_state == 4) goto resume_4;
    // 补清旧槽时分别等待整块读回和修改后的整块写回。
    else if (wait_state == 5) goto resume_5;
    else if (wait_state == 6) goto resume_6;
    printf("Reading blockstore metadata\n");
    // 常驻模式直接填充宿主镜像，扫描结束后还要供运行期使用。
    if (bs->inmemory_meta)
        metadata_buffer = bs->metadata_buffer;
    else
        // 非常驻模式只保留两批对齐空间，交替用于传输和解析。
        metadata_buffer = memalign(MEM_ALIGNMENT, 2*bs->metadata_buf_size);
    // 没有正文缓冲就无法建立干净索引，立即终止本次初始化。
    if (!metadata_buffer)
        throw std::runtime_error("Failed to allocate metadata read buffer");
    // Read superblock
    // 头块独立分配，避免扫描正文时覆盖待校验或待写回的布局。
    hdr = (blockstore_meta_header_v2_t *)memalign_or_die(MEM_ALIGNMENT, bs->dsk.meta_block_size);
    // 为元数据区起点的一整块读取取得提交槽。
    GET_SQE();
    // 头块的相对偏移为零，出错时没有正文槽可供定位。
    last_read_offset = 0;
    data->iov = { hdr, (size_t)bs->dsk.meta_block_size };
    // 负槽号让回调只结算头块请求，不改变两个正文槽。
    data->callback = [this](ring_data_t *data) { handle_event(data, -1, "read metadata header"); };
    // meta_offset 是元数据区在设备上的绝对字节起点。
    io_uring_prep_readv(sqe, bs->dsk.meta_fd, &data->iov, 1, bs->dsk.meta_offset);
    // 提交后记录在途请求，直到回调确认整块读完才解释头部。
    bs->ringloop->submit();
    submitted++;
resume_1:
    // 首次提交和再次进入都检查计数，尚未完成就保留阶段 1。
    if (submitted > 0)
    {
        wait_state = 1;
        return 1;
    }
    // 将头块字节数换成 64 位字数，避免把局部全零误判为新盘。
    if (iszero((uint64_t*)hdr, bs->dsk.meta_block_size / sizeof(uint64_t)))
    {
        // 此处只区分提示信息，只读路径也会执行下面的置位。
        if (bs->readonly)
        {
            printf("Skipping metadata initialization because blockstore is readonly\n");
        }
        else
        {
            printf("Initializing metadata area\n");
        }
        // 正文扫描据此改发清零写，写头阶段另行检查只读配置。
        zero_on_init = true;
    }
    else
    {
        // 非空头必须满足保留字段、旧格式魔数及最低版本要求，否则退出。
        if (hdr->zero != 0 || hdr->magic != BLOCKSTORE_META_MAGIC_V1 || hdr->version < BLOCKSTORE_META_FORMAT_V1)
        {
            printf(
                "Metadata is corrupt or too old (pre-0.6.x).\n"
                " If this is a new OSD, please zero out the metadata area before starting it.\n"
                " If you need to upgrade from 0.5.x, convert metadata with vitastor-disk.\n"
            );
            exit(1);
        }
        // V2 头携带自身校验值，使用盘上布局前先验证其完整性。
        if (hdr->version == BLOCKSTORE_META_FORMAT_V2)
        {
            // 暂存原值并把校验字段置零，复现生成头校验时的输入。
            uint32_t csum = hdr->header_csum;
            hdr->header_csum = 0;
            // 只校验头结构本身，结果不符时不能继续推算正文位置。
            if (crc32c(0, hdr, sizeof(*hdr)) != csum)
            {
                printf("Metadata header is corrupt (checksum mismatch).\n");
                exit(1);
            }
            // 校验通过后还原内存中的原始头字段。
            hdr->header_csum = csum;
            // 启动时预选的格式与盘上 V2 不同，就按实际格式重算长度。
            if (bs->dsk.meta_format != BLOCKSTORE_META_FORMAT_V2)
            {
                bs->dsk.meta_format = BLOCKSTORE_META_FORMAT_V2;
                // 后续每块条目数依赖重新算出的 clean_entry_size。
                bs->dsk.calc_lengths();
            }
        }
        // V1 没有这些校验字段，按未启用数据校验解释旧头。
        else if (hdr->version == BLOCKSTORE_META_FORMAT_V1)
        {
            hdr->data_csum_type = 0;
            hdr->csum_block_size = 0;
            hdr->header_csum = 0;
            // Enable compatibility mode - entries without checksums
            // 格式或校验配置仍按新版设置时，切回无校验的旧条目布局。
            if (bs->dsk.meta_format != BLOCKSTORE_META_FORMAT_V1 ||
                bs->dsk.data_csum_type != 0 || bs->dsk.csum_block_size != 0)
            {
                // 同步修改运行时算法和粒度，防止把旧条目尾部当成校验数组。
                bs->dsk.data_csum_type = 0;
                bs->dsk.csum_block_size = 0;
                bs->dsk.meta_format = BLOCKSTORE_META_FORMAT_V1;
                // 重新计算旧格式的槽宽及所需元数据空间。
                bs->dsk.calc_lengths();
                printf("Warning: Starting with metadata in the old format without checksums, as stored on disk\n");
            }
        }
        // HEAP 需要另一套块存储实现，当前读取器不能继续解析。
        else if (hdr->version == BLOCKSTORE_META_FORMAT_HEAP)
        {
            printf(
                "OSD is started with meta_format %ju, but actual stored version is %ju on disk."
                " Please update the OSD superblock or startup options.\n",
                bs->dsk.meta_format, hdr->version
            );
            exit(1);
        }
        // 其余高于 V2 的版本也不能按当前已知结构读取。
        else if (hdr->version > BLOCKSTORE_META_FORMAT_V2)
        {
            printf(
                "Metadata format is too new for me (stored version is %ju, max supported %u).\n",
                hdr->version, BLOCKSTORE_META_FORMAT_V2
            );
            exit(1);
        }
        // 块大小、位图粒度及数据校验布局必须与运行配置逐项一致。
        if (hdr->meta_block_size != bs->dsk.meta_block_size ||
            hdr->data_block_size != bs->dsk.data_block_size ||
            hdr->bitmap_granularity != bs->dsk.bitmap_granularity ||
            hdr->data_csum_type != bs->dsk.data_csum_type ||
            hdr->csum_block_size != bs->dsk.csum_block_size)
        {
            printf(
                "Configuration stored in metadata superblock"
                " (meta_block_size=%u, data_block_size=%u, bitmap_granularity=%u, data_csum_type=%u, csum_block_size=%u)"
                " differs from OSD configuration (%ju/%ju/%u, %u/%u).\n",
                hdr->meta_block_size, hdr->data_block_size, hdr->bitmap_granularity,
                hdr->data_csum_type, hdr->csum_block_size,
                bs->dsk.meta_block_size, bs->dsk.data_block_size, bs->dsk.bitmap_granularity,
                bs->dsk.data_csum_type, bs->dsk.csum_block_size
            );
            // 布局不一致会改变槽位或数据范围，拒绝带错位索引启动。
            exit(1);
        }
    }
    // Skip superblock
    // 正文从第二块开始，保留起点用于把物理位置换算成条目序号。
    md_offset = bs->dsk.meta_block_size;
    // 第一批从正文起点发起，往后按每批实际字节数推进。
    next_offset = md_offset;
    // 条目不跨元数据块，整除后剩余的块尾空间不参与编号。
    entries_per_block = bs->dsk.meta_block_size / bs->dsk.clean_entry_size;
    // Read the rest of the metadata
resume_2:
    // 正文尚未扫完且已有请求都已返回时，才安排下一次传输。
    if (next_offset < bs->dsk.meta_area_size && submitted == 0)
    {
        // Submit one read
        // 从两个槽中找一个空闲槽，已读待解析的槽仍不能覆盖。
        for (int i = 0; i < 2; i++)
        {
            if (!bufs[i].state)
            {
                // 常驻镜像从正文零偏移开始，临时缓冲按槽号分成两半。
                bufs[i].buf = (uint8_t*)metadata_buffer + (bs->inmemory_meta
                    ? next_offset-md_offset
                    : i*bs->metadata_buf_size);
                // 先保存本批相对位置，回写和计算全局槽号都要使用它。
                bufs[i].offset = next_offset;
                // 尾批只覆盖元数据区剩余字节，避免越过区域末端。
                bufs[i].size = bs->dsk.meta_area_size-next_offset > bs->metadata_buf_size
                    ? bs->metadata_buf_size : bs->dsk.meta_area_size-next_offset;
                // 读盘与首次清零都走读完待解析的状态转换。
                bufs[i].state = INIT_META_READING;
                // 登记本批并预先推进提交位置，恢复执行时不会重复读取。
                submitted++;
                next_offset += bufs[i].size;
                // 用本槽的实际范围准备请求，完成长度须能用有符号结果表示。
                GET_SQE();
                assert(bufs[i].size <= 0x7fffffff);
                data->iov = { bufs[i].buf, (size_t)bufs[i].size };
                // 已有有效头部时从设备读回本批条目。
                if (!zero_on_init)
                {
                    // 按值捕获槽号，完成时能准确交还本次读取的缓冲。
                    data->callback = [this, i](ring_data_t *data) { handle_event(data, i, "read metadata"); };
                    // 将元数据区内偏移换成设备上的绝对读取位置。
                    io_uring_prep_readv(sqe, bs->dsk.meta_fd, &data->iov, 1, bs->dsk.meta_offset + bufs[i].offset);
                }
                else
                {
                    // Fill metadata with zeroes
                    // 全零头走此分支，清零写完成后同样将槽交给解析器。
                    data->callback = [this, i](ring_data_t *data) { handle_event(data, i, "clear metadata"); };
                    // 先清空内存再写整个区间，此处没有额外的只读判断。
                    memset(data->iov.iov_base, 0, data->iov.iov_len);
                    io_uring_prep_writev(sqe, bs->dsk.meta_fd, &data->iov, 1, bs->dsk.meta_offset + bufs[i].offset);
                }
                // 每轮只发一批，随即转去检查上一批是否可解析。
                bs->ringloop->submit();
                break;
            }
        }
    }
    // 遍历两个槽，只消费回调已标记为读完的批次。
    for (int i = 0; i < 2; i++)
    {
        if (bufs[i].state == INIT_META_READ_DONE)
        {
            // Handle result
            // 同一批任一块有就地修改，就保留整批回写需求。
            bool changed = false;
            // 按元数据块逐块解析，块内条目从各自块首重新排列。
            for (uint64_t sector = 0; sector < bufs[i].size; sector += bs->dsk.meta_block_size)
            {
                // handle <count> entries
                // 扣除头块后按正文块号乘每块容量，得到首项对应的数据块号。
                if (handle_meta_block(bufs[i].buf + sector, entries_per_block,
                    ((bufs[i].offset + sector - md_offset) / bs->dsk.meta_block_size) * entries_per_block))
                    changed = true;
            }
            // 只有可写且不保留完整镜像时，才立即回写修改过的临时批次。
            if (changed && !bs->inmemory_meta && !bs->readonly)
            {
                // write the modified buffer back
                // 为整批原位写回取得提交槽，保持其余条目内容不变。
                GET_SQE();
                assert(bufs[i].size <= 0x7fffffff);
                data->iov = { bufs[i].buf, (size_t)bufs[i].size };
                // 回写完成后由回调把此槽改为空闲。
                data->callback = [this, i](ring_data_t *data) { handle_event(data, i, "write metadata"); };
                // 使用读入时记录的偏移，下一批游标此时可能已经前移。
                io_uring_prep_writev(sqe, bs->dsk.meta_fd, &data->iov, 1, bs->dsk.meta_offset + bufs[i].offset);
                // 提交后继续占用槽并计入等待数，不能立即覆盖写缓冲。
                bs->ringloop->submit();
                bufs[i].state = INIT_META_WRITING;
                submitted++;
            }
            else
            {
                // 无须异步回写时，解析完成即可复用这个槽。
                bufs[i].state = 0;
            }
            // 让事件循环重新检查可用槽和剩余扫描范围。
            bs->ringloop->wakeup();
        }
    }
    // 正文读写尚未全部结算，先让出执行权，避免补清时复用在途缓冲。
    if (submitted > 0)
    {
        wait_state = 2;
        return 1;
    }
    // 非常驻可写模式需重新读回早先的块，清掉失效或校验失败的槽。
    if (entries_to_zero.size() && !bs->inmemory_meta && !bs->readonly)
    {
        // 按全局槽号排序，使同一元数据块只需一次读改写。
        std::sort(entries_to_zero.begin(), entries_to_zero.end());
        // we have to zero out additional entries
        // 每轮处理一组同块条目，i 在清零过程中推进到下一组。
        for (i = 0; i < entries_to_zero.size(); )
        {
            // 此阶段复用 next_offset 保存不含头块的正文块号。
            next_offset = entries_to_zero[i]/entries_per_block;
            // j 停在首个不同块的条目，跨异步等待保留本组边界。
            for (j = i; j < entries_to_zero.size() && entries_to_zero[j]/entries_per_block == next_offset; j++) {}
            // 先取回完整元数据块，保留同块内不应清除的对象。
            GET_SQE();
            // 加回一个头块，把正文块号换成元数据区内字节位置。
            last_read_offset = (1+next_offset)*bs->dsk.meta_block_size;
            data->iov = { metadata_buffer, (size_t)bs->dsk.meta_block_size };
            // 补清复用临时缓冲开头，无需变更正文槽状态。
            data->callback = [this](ring_data_t *data) { handle_event(data, -1, "read metadata"); };
            // 从设备上的原块位置读取，完成前不能动其中的任何槽。
            io_uring_prep_readv(sqe, bs->dsk.meta_fd, &data->iov, 1, bs->dsk.meta_offset + (1+next_offset)*bs->dsk.meta_block_size);
            // 登记补读请求，阶段 5 只等待本次读回。
            bs->ringloop->submit();
            submitted++;
resume_5:
            // 回调未确认整块读完时保留 i、j 和块号。
            if (submitted > 0)
            {
                wait_state = 5;
                return 1;
            }
            // 只清除本组列出的槽，跳过同块仍然有效的条目。
            for (; i < j; i++)
            {
                // 全局槽号取余得到块内序号，再按条目字节宽度定位。
                uint64_t pos = (entries_to_zero[i] % entries_per_block);
                memset((uint8_t*)metadata_buffer + pos*bs->dsk.clean_entry_size, 0, bs->dsk.clean_entry_size);
            }
            // 在原位置写回修订后的整块，避免覆盖相邻元数据块。
            GET_SQE();
            data->iov = { metadata_buffer, (size_t)bs->dsk.meta_block_size };
            // 此次回写也只结算公共计数，无需交给正文解析器。
            data->callback = [this](ring_data_t *data) { handle_event(data, -1, "write metadata"); };
            io_uring_prep_writev(sqe, bs->dsk.meta_fd, &data->iov, 1, bs->dsk.meta_offset + (1+next_offset)*bs->dsk.meta_block_size);
            // 保存写请求的在途状态，等待完成后才能读下一组。
            bs->ringloop->submit();
            submitted++;
resume_6:
            // 阶段 6 阻止下一次补读覆盖尚在写出的缓冲。
            if (submitted > 0)
            {
                wait_state = 6;
                return 1;
            }
        }
        // 全部补写完成，待清槽号不再参与启动。
        entries_to_zero.clear();
    }
    // metadata read finished
    printf("Metadata entries loaded: %ju, free blocks: %ju / %ju\n", entries_loaded, bs->data_alloc->get_free_count(), bs->dsk.block_count);
    // 只有全零头且允许写入时，才生成并提交新的元数据头。
    if (zero_on_init && !bs->readonly)
    {
do_fsync:
        // 启用同步时先确认清零正文，再在写头后重复同步一次。
        if (!bs->disable_meta_fsync)
        {
            // 对元数据文件描述符提交数据同步，等待设备完成通知。
            GET_SQE();
            io_uring_prep_fsync(sqe, bs->dsk.meta_fd, IORING_FSYNC_DATASYNC);
            // 同步没有传输范围，公共回调按预期结果零检查完成状态。
            last_read_offset = 0;
            data->iov = { 0 };
            data->callback = [this](ring_data_t *data) { handle_event(data, -1, "fsync metadata"); };
            // 先登记同步请求再提交，后续用同一计数判断能否继续。
            submitted++;
            bs->ringloop->submit();
resume_4:
            // 阶段 4 等待本轮同步，恢复后再决定是否还要写头。
            if (submitted > 0)
            {
                wait_state = 4;
                return 1;
            }
        }
        // 第二次经过这里时头已安排写出，直接进入缓冲清理。
        if (!header_written)
        {
            // 为头块写入取得提交槽，填入读取器识别旧格式所需的标识。
            GET_SQE();
            hdr->zero = 0;
            hdr->magic = BLOCKSTORE_META_MAGIC_V1;
            // 保存实际格式、两类块大小和位图粒度，供下次启动核对。
            hdr->version = bs->dsk.meta_format;
            hdr->meta_block_size = bs->dsk.meta_block_size;
            hdr->data_block_size = bs->dsk.data_block_size;
            hdr->bitmap_granularity = bs->dsk.bitmap_granularity;
            // 从 V2 起额外记录数据校验算法、分块粒度和头校验值。
            if (bs->dsk.meta_format >= BLOCKSTORE_META_FORMAT_V2)
            {
                hdr->data_csum_type = bs->dsk.data_csum_type;
                hdr->csum_block_size = bs->dsk.csum_block_size;
                // 计算头 CRC 时把校验字段本身视为零。
                hdr->header_csum = 0;
                hdr->header_csum = crc32c(0, hdr, sizeof(*hdr));
            }
            // 标记已经安排写头，实际完成仍由 submitted 和回调确认。
            header_written = true;
            last_read_offset = 0;
            // 写出完整头块，公共回调据此拒绝短写。
            data->iov = (struct iovec){ hdr, (size_t)bs->dsk.meta_block_size };
            data->callback = [this](ring_data_t *data) { handle_event(data, -1, "write metadata header"); };
            // 新头固定落在元数据区起点，正文从其后一块开始。
            io_uring_prep_writev(sqe, bs->dsk.meta_fd, &data->iov, 1, bs->dsk.meta_offset);
            // 提交后进入写头等待阶段，保留 hdr 供设备读取。
            bs->ringloop->submit();
            submitted++;
resume_3:
            // 写头尚未完成时不能执行后续同步或释放头缓冲。
            if (submitted > 0)
            {
                wait_state = 3;
                return 1;
            }
            // 写头完成后回到同步检查，已置位的标志阻止再次写头。
            goto do_fsync;
        }
    }
    // 只释放读取器自有的双缓冲，常驻镜像仍由宿主持有。
    if (!bs->inmemory_meta)
    {
        free(metadata_buffer);
        metadata_buffer = NULL;
    }
    // 所有头部请求均已结束，可以释放独立头块。
    free(hdr);
    hdr = NULL;
    // 通知宿主干净索引已建立，可以用它筛选日志中的旧版本。
    return 0;
}

// 解析一个元数据块，按对象保留最新有效位置并报告本块的回写需求。
bool blockstore_init_meta::handle_meta_block(uint8_t *buf, uint64_t entries_per_block, uint64_t done_cnt)
{
    // 延后补清的槽另有清单，此标记供调用者判断当前批次是否要回写。
    bool updated = false;
    uint64_t max_i = entries_per_block;
    // 首项已越过数据块总数时，整个元数据块都没有对应的数据。
    if (done_cnt > bs->dsk.block_count)
        return false;
    // 末块只解析实际存在的数据块，忽略为对齐保留的多余槽。
    if (max_i > bs->dsk.block_count-done_cnt)
        max_i = bs->dsk.block_count-done_cnt;
    // 逐槽扫描，done_cnt 加块内序号就是对应的全局数据块号。
    for (uint64_t i = 0; i < max_i; i++)
    {
        // 按盘上条目宽度跨过位图和可选校验数据。
        clean_disk_entry *entry = (clean_disk_entry*)(buf + i*bs->dsk.clean_entry_size);
        // inode 为零代表空槽，不占用数据块也不加入对象索引。
        if (entry->oid.inode > 0)
        {
            // V2 条目在末尾保存四字节 CRC，V1 跳过此项验证。
            if (bs->dsk.meta_format >= BLOCKSTORE_META_FORMAT_V2)
            {
                // Check entry crc32
                // 取出尾部校验值，计算范围只覆盖它之前的条目内容。
                uint32_t *entry_csum = (uint32_t*)((uint8_t*)entry + bs->dsk.clean_entry_size - 4);
                // 校验不符时不信任对象标识和版本，也不能据此占用数据块。
                if (*entry_csum != crc32c(0, entry, bs->dsk.clean_entry_size - 4))
                {
                    printf("Metadata entry %ju is corrupt (checksum mismatch: %08x vs %08x), skipping\n", done_cnt+i, *entry_csum, crc32c(0, entry, bs->dsk.clean_entry_size - 4));
                    // zero out the invalid entry, otherwise we'll hit "tried to overwrite non-zero metadata entry" later
                    // 常驻镜像可以直接清空坏槽，后续覆盖检查将看到空项。
                    if (bs->inmemory_meta)
                    {
                        memset(entry, 0, bs->dsk.clean_entry_size);
                    }
                    else
                    {
                        // 临时缓冲会被复用，留下全局槽号供后续分组补清。
                        entries_to_zero.push_back(done_cnt+i);
                    }
                    // 跳过坏槽的位图复制、索引构建和空间统计。
                    continue;
                }
            }
            // 不保留整份元数据时，单独缓存每个数据块的两份位图。
            if (!bs->inmemory_meta && bs->dsk.clean_entry_bitmap_size)
            {
                // 用全局块号定位连续的两份位图，供正文缓冲释放后查询。
                memcpy(bs->clean_bitmaps + (done_cnt+i) * 2 * bs->dsk.clean_entry_bitmap_size, &entry->bitmap, 2 * bs->dsk.clean_entry_bitmap_size);
            }
            // 由对象标识选择干净索引分片，检查是否已有其他物理副本。
            auto & clean_db = bs->clean_db_shard(entry->oid);
            auto clean_it = clean_db.find(entry->oid);
            // 首次发现或版本严格更新时采纳当前槽，同版本保留先读到的位置。
            if (clean_it == clean_db.end() || clean_it->second.version < entry->version)
            {
                // 更新已有对象时必须撤销前一个位置，避免两个块同时归属它。
                if (clean_it != clean_db.end())
                {
                    // free the previous block
                    // here we have to zero out the previous entry because otherwise we'll hit
                    // "tried to overwrite non-zero metadata entry" later
                    // 索引保存数据区字节位置，除以数据块大小得到旧槽号。
                    uint64_t old_clean_loc = clean_it->second.location / bs->dsk.data_block_size;
                    // 常驻镜像可直接访问先前扫过的任意正文块。
                    if (bs->inmemory_meta)
                    {
                        // 先算元数据块在镜像中的字节偏移，再算块内槽序号。
                        uint64_t sector = (old_clean_loc / entries_per_block) * bs->dsk.meta_block_size;
                        uint64_t pos = (old_clean_loc % entries_per_block);
                        // 从不含头块的镜像起点定位并清空旧条目。
                        clean_disk_entry *old_entry = (clean_disk_entry*)((uint8_t*)bs->metadata_buffer + sector + pos*bs->dsk.clean_entry_size);
                        memset(old_entry, 0, bs->dsk.clean_entry_size);
                    }
                    // 旧槽未早于当前块首项时，仍可在本次传入的块内修改。
                    else if (old_clean_loc >= done_cnt)
                    {
                        // 标记本批需要写回，随后按当前块起点定位旧槽。
                        updated = true;
                        uint64_t sector = ((old_clean_loc - done_cnt) / entries_per_block) * bs->dsk.meta_block_size;
                        uint64_t pos = (old_clean_loc % entries_per_block);
                        // 只清旧版本所在槽，保留当前较新版本及其余对象。
                        clean_disk_entry *old_entry = (clean_disk_entry*)(buf + sector + pos*bs->dsk.clean_entry_size);
                        memset(old_entry, 0, bs->dsk.clean_entry_size);
                    }
                    else
                    {
                        // 更早的块不在当前解析范围，记下旧数据块号安排补清。
                        entries_to_zero.push_back(clean_it->second.location / bs->dsk.data_block_size);
                    }
#ifdef BLOCKSTORE_DEBUG
                    printf("Free block %ju from %jx:%jx v%ju (new location is %ju)\n",
                        old_clean_loc,
                        clean_it->first.inode, clean_it->first.stripe, clean_it->second.version,
                        done_cnt+i);
#endif
                    // 将旧物理块归还分配器，对象总数在版本替换时保持不变。
                    bs->data_alloc->set(old_clean_loc, false);
                }
                else
                {
                    // 只有首次建立对象映射才增加 inode 占用字节和已用块数。
                    bs->inode_space_stats[entry->oid.inode] += bs->dsk.data_block_size;
                    bs->used_blocks++;
                }
                // 统计本次采纳的有效条目，包含替换旧位置的较新版本。
                entries_loaded++;
#ifdef BLOCKSTORE_DEBUG
                printf("Allocate block (clean entry) %ju: %jx:%jx v%ju\n", done_cnt+i, entry->oid.inode, entry->oid.stripe, entry->version);
#endif
                // 在分配图中占住当前块，防止日志恢复或新写入重复分配。
                bs->data_alloc->set(done_cnt+i, true);
                // 索引保存胜出的版本及数据区相对字节位置，供回放比较。
                clean_db[entry->oid] = (struct clean_entry){
                    .version = entry->version,
                    .location = (done_cnt+i) * bs->dsk.data_block_size,
                };
            }
            else
            {
                // here we also have to zero out the entry
                // 当前版本不高于已有映射，清除此重复槽并请求回写本批。
                updated = true;
                memset(entry, 0, bs->dsk.clean_entry_size);
#ifdef BLOCKSTORE_DEBUG
                printf("Old clean entry %ju: %jx:%jx v%ju\n", done_cnt+i, entry->oid.inode, entry->oid.stripe, entry->version);
#endif
            }
        }
    }
    // 调用者按批合并各块的修改标记，再决定是否需要设备写入。
    return updated;
}

// 为日志回放准备初始追加位置及不产生正文窗口的完成回调。
blockstore_init_journal::blockstore_init_journal(blockstore_impl_t *bs)
{
    // 借用已恢复干净索引的宿主，后续直接在其脏版本表上重建状态。
    this->bs = bs;
    // 零号块只放 JE_START，空日志的第一条记录从下一块开始。
    next_free = bs->journal.block_size;
    // 头块操作、修复写和同步只需核对结果并结算等待数。
    simple_callback = [this](ring_data_t *data1)
    {
        // 传输必须足长，同步必须返回零，异常完成不计作成功。
        if (data1->res != data1->iov.iov_len)
        {
            throw std::runtime_error(std::string("I/O operation failed while reading journal: ") + strerror(-data1->res));
        }
        // 最后一个成功回调将计数降到零，下一轮才能离开等待点。
        wait_count--;
    };
}

// 正文预读完成后把缓冲交给解析队列，并推进环形读取游标。
void blockstore_init_journal::handle_event(ring_data_t *data)
{
    // 不把短读当作日志尾，只有完整窗口才能参与记录及载荷校验。
    if (data->res != data->iov.iov_len)
    {
        throw std::runtime_error(strprintf(
            "read journal failed at offset %ju: got %s (code %d), but expected %zu",
            journal_pos, strerror(-data->res), data->res, data->iov.iov_len
        ));
    }
    // 在移动游标前保存窗口起点、地址和实际字节数。
    done.push_back({
        .buf = submitted_buf,
        .pos = journal_pos,
        .len = (uint64_t)data->res,
    });
    // 下一次预读紧接本次已完成范围，解析游标另由记录内容推进。
    journal_pos += data->res;
    // 到达物理末尾时绕过日志头，并限制下一轮不能越过原起点。
    if (journal_pos >= bs->journal.len)
    {
        // Continue from the beginning
        journal_pos = bs->journal.block_size;
        wrapped = true;
    }
    // 缓冲已经由 done 持有，清除此指针后才能提交下一次预读。
    submitted_buf = NULL;
}

// 读取日志头、按环形顺序回放记录，最后校验分配结果并同步恢复状态。
int blockstore_init_journal::loop()
{
    // 阶段 1 等待头块读取，不重新分配或覆盖首块缓冲。
    if (wait_state == 1)
        goto resume_1;
    // 阶段 2 等待正文预读把新窗口放入 done。
    else if (wait_state == 2)
        goto resume_2;
    // 阶段 3 已确定日志尾，只等待多发的一次预读结束。
    else if (wait_state == 3)
        goto resume_3;
    // 阶段 4 和 5 分别等待空日志初始化及损坏尾部修复后的同步。
    else if (wait_state == 4)
        goto resume_4;
    else if (wait_state == 5)
        goto resume_5;
    // 阶段 6 和 7 分别等待初始化写和修复写，完成后再判断是否同步。
    else if (wait_state == 6)
        goto resume_6;
    else if (wait_state == 7)
        goto resume_7;
    // 阶段 8 等待恢复结束时各文件描述符上的同步全部完成。
    else if (wait_state == 8)
        goto resume_8;
    printf("Reading blockstore journal\n");
    // 临时模式预留两块，遇到空日志时可一次写出头块和空首块。
    if (!bs->journal.inmemory)
        submitted_buf = memalign_or_die(MEM_ALIGNMENT, 2*bs->journal.block_size);
    else
        // 常驻模式直接使用宿主日志镜像的开头。
        submitted_buf = bs->journal.buffer;
    // Read first block of the journal
    // 首次只读日志头，取得回放起点后才能安排正文预读。
    sqe = bs->get_sqe();
    // 启动阶段未取得提交槽即抛错，此路径没有等待队列空间的分支。
    if (!sqe)
        throw std::runtime_error("io_uring is full while trying to read journal");
    // 从请求槽取出完成上下文，限定此次读取为一个日志块。
    data = ((ring_data_t*)sqe->user_data);
    data->iov = { submitted_buf, (size_t)bs->journal.block_size };
    // 头块由主循环直接解释，无需放入正文完成队列。
    data->callback = simple_callback;
    // 从日志区在设备上的起始字节读取 JE_START 所在块。
    io_uring_prep_readv(sqe, bs->dsk.journal_fd, &data->iov, 1, bs->journal.offset);
    // 提交后保留一次等待，回调确认完整读取后才允许解析。
    bs->ringloop->submit();
    wait_count = 1;
resume_1:
    // 头块尚在读取时返回 1，宿主会保留读取器再次调用。
    if (wait_count > 0)
    {
        wait_state = 1;
        return 1;
    }
    // 仅当整块全零时初始化空日志，非零内容必须通过格式检查。
    if (iszero((uint64_t*)submitted_buf, bs->journal.block_size / sizeof(uint64_t)))
    {
        // Journal is empty
        // FIXME handle this wrapping to journal_block_size better (maybe)
        // 已用区起点与追加位置重合，空环从头块之后开始。
        bs->journal.used_start = bs->journal.block_size;
        bs->journal.next_free = bs->journal.block_size;
        // Initialize journal "superblock" and the first block
        // 同时清空首个记录块，让下一次回放能在这里识别日志尾。
        memset(submitted_buf, 0, 2*bs->journal.block_size);
        // 新建 V2 起始记录，写明首个可用字节和当前数据校验布局。
        *((journal_entry_start*)submitted_buf) = {
            .crc32 = 0,
            .magic = JOURNAL_MAGIC,
            .type = JE_START,
            .size = sizeof(journal_entry_start),
            .reserved = 0,
            .journal_start = bs->journal.block_size,
            .version = JOURNAL_VERSION_V2,
            .data_csum_type = bs->dsk.data_csum_type,
            .csum_block_size = bs->dsk.csum_block_size,
        };
        // 所有头字段就绪后计算记录 CRC，供下次启动验证。
        ((journal_entry_start*)submitted_buf)->crc32 = je_crc32((journal_entry*)submitted_buf);
        // 只读时保留内存中的空日志边界，跳过初始化写和对应同步。
        if (bs->readonly)
        {
            printf("Skipping journal initialization because blockstore is readonly\n");
        }
        else
        {
            // Cool effect. Same operations result in journal replay.
            // FIXME: Randomize initial crc32. Track crc32 when trimming.
            printf("Resetting journal\n");
            // 一次申请覆盖两块的写请求，连同空首块一起重置日志。
            GET_SQE();
            data->iov = (struct iovec){ submitted_buf, (size_t)(2*bs->journal.block_size) };
            // 公共回调要求两块全部写完才结算本次请求。
            data->callback = simple_callback;
            // 从日志区起点写入，不能把头部写到正文追加位置。
            io_uring_prep_writev(sqe, bs->dsk.journal_fd, &data->iov, 1, bs->journal.offset);
            // 先登记待完成写，再提交给事件循环。
            wait_count++;
            bs->ringloop->submit();
        resume_6:
            // 阶段 6 等待写完成，防止同步请求先于初始化写结束。
            if (wait_count > 0)
            {
                wait_state = 6;
                return 1;
            }
            // 日志同步未禁用时，写完成后再请求持久化这两块。
            if (!bs->disable_journal_fsync)
            {
                // 为日志设备准备 DATASYNC，公共回调应收到零返回值。
                GET_SQE();
                io_uring_prep_fsync(sqe, bs->dsk.journal_fd, IORING_FSYNC_DATASYNC);
                data->iov = { 0 };
                data->callback = simple_callback;
                // 把同步也纳入等待数，提交成功本身还不能结束初始化。
                wait_count++;
                bs->ringloop->submit();
            }
        resume_4:
            // 没有启用同步时计数已为零，可直接越过此等待点。
            if (wait_count > 0)
            {
                wait_state = 4;
                return 1;
            }
        }
        // 空日志不再扫描正文，只释放读取器自有的临时两块空间。
        if (!bs->journal.inmemory)
        {
            free(submitted_buf);
        }
    }
    else
    {
        // First block always contains a single JE_START entry
        // 非空日志从首块借用 JE_START，取出布局及环形回放起点。
        je_start = (journal_entry_start*)submitted_buf;
        // 魔数、记录类型、CRC 和已知头长度必须全部符合要求。
        if (je_start->magic != JOURNAL_MAGIC ||
            je_start->type != JE_START ||
            je_crc32((journal_entry*)je_start) != je_start->crc32 ||
            je_start->size != JE_START_V0_SIZE && je_start->size != JE_START_V1_SIZE && je_start->size != JE_START_V2_SIZE)
        {
            // Entry is corrupt
            fprintf(stderr, "First entry of the journal is corrupt or unsupported\n");
            // 无法信任起始记录时直接退出，避免从错误位置重放。
            exit(1);
        }
        // 拒绝 V0，V1 只接受短头，V2 兼容短头及带校验字段的长头。
        if (je_start->size == JE_START_V0_SIZE ||
            (je_start->version != JOURNAL_VERSION_V1 || je_start->size != JE_START_V1_SIZE) &&
            (je_start->version != JOURNAL_VERSION_V2 || je_start->size != JE_START_V2_SIZE && je_start->size != JE_START_V1_SIZE))
        {
            fprintf(
                stderr, "The code only supports journal versions 2 and 1, but it is %ju on disk."
                    " Please use vitastor-disk to rewrite the journal\n",
                je_start->size == JE_START_V0_SIZE ? 0 : je_start->version
            );
            exit(1);
        }
        // V1 和使用旧长度的 V2 都没有可用的数据校验配置。
        if (je_start->version == JOURNAL_VERSION_V1 ||
            je_start->version == JOURNAL_VERSION_V2 && je_start->size == JE_START_V1_SIZE)
        {
            // 将缺失字段解释为关闭数据分块校验，再与实际配置比较。
            je_start->data_csum_type = 0;
            je_start->csum_block_size = 0;
        }
        // 算法或粒度不一致会改变写记录尾部的解释，必须拒绝启动。
        if (je_start->data_csum_type != bs->dsk.data_csum_type ||
            je_start->csum_block_size != bs->dsk.csum_block_size)
        {
            printf(
                "Configuration stored in journal superblock (data_csum_type=%u, csum_block_size=%u)"
                " differs from OSD configuration (%u/%u).\n",
                je_start->data_csum_type, je_start->csum_block_size,
                bs->dsk.data_csum_type, bs->dsk.csum_block_size
            );
            exit(1);
        }
        // 已用区起点、预读游标和解析游标都从盘上 journal_start 开始。
        next_free = journal_pos = bs->journal.used_start = je_start->journal_start;
        // 已复制所需头字段，临时头缓冲可释放，常驻镜像继续保留。
        if (!bs->journal.inmemory)
            free(submitted_buf);
        // 清除头部占用标志，允许首次正文预读并重新建立记录校验链。
        submitted_buf = NULL;
        crc32_last = 0;
        // Read journal
        // 每轮先尝试预读下一段，再按顺序解析已完成的窗口。
        while (1)
        {
        resume_2:
            // 同时只保留一次在途正文读取，等回调交还缓冲后再前进。
            if (submitted_buf)
            {
                wait_state = 2;
                return 1;
            }
            // 首次读到物理末尾，绕回后最多再读到原始回放起点。
            if (!wrapped || journal_pos < bs->journal.used_start)
            {
                // 给下一段预读取得请求槽，先按日志区末端计算上界。
                GET_SQE();
                uint64_t end = bs->journal.len;
                // 位于起点之前说明已绕回，禁止重复读取已扫描的区间。
                if (journal_pos < bs->journal.used_start)
                    end = bs->journal.used_start;
                // 临时模式为每个窗口分配独立空间，缺片时可同时保留多段。
                if (!bs->journal.inmemory)
                    submitted_buf = memalign_or_die(MEM_ALIGNMENT, JOURNAL_BUFFER_SIZE);
                else
                    // 常驻模式按日志区内偏移定位，窗口直接引用镜像。
                    submitted_buf = (uint8_t*)bs->journal.buffer + journal_pos;
                // 每次至多预读一个 4 MiB 窗口，并裁到当前连续区间末端。
                data->iov = {
                    submitted_buf,
                    (size_t)(end - journal_pos < JOURNAL_BUFFER_SIZE ? end - journal_pos : JOURNAL_BUFFER_SIZE),
                };
                // 正文回调负责入队和推进预读位置，不使用普通等待计数。
                data->callback = [this](ring_data_t *data1) { handle_event(data1); };
                // 将日志相对位置加上设备基址后提交，随后可并行解析前一段。
                io_uring_prep_readv(sqe, bs->dsk.journal_fd, &data->iov, 1, bs->journal.offset + journal_pos);
                bs->ringloop->submit();
            }
            // 始终从队首开始，后续窗口可能只是当前小写载荷的延续。
            while (done.size() > 0)
            {
                // 解析结果决定保留队首、释放队首，还是结束整个回放。
                handle_res = handle_journal_part(done[0].buf, done[0].pos, done[0].len);
                // 遇到日志尾后不再消费预读到的后续记录。
                if (handle_res == 0)
                {
                    // journal ended
                    // zero out corrupted entry, if required
                    // 只有解析器留下修复块且允许写入时，才把清零结果写回。
                    if (init_write_buf && !bs->readonly)
                    {
                        // 修复只能落在正文块，零偏移存放不可覆盖的日志头。
                        assert(init_write_sector > 0);
                        // 整块写回以保留损坏记录之前已经验证的有效前缀。
                        GET_SQE();
                        data->iov = { init_write_buf, (size_t)bs->journal.block_size };
                        // 由普通回调核对修复写长度，窗口在完成前仍由 done 持有。
                        data->callback = simple_callback;
                        // 使用损坏记录所在块的起点，不能用已经前移的预读位置。
                        io_uring_prep_writev(sqe, bs->dsk.journal_fd, &data->iov, 1, bs->journal.offset + init_write_sector);
                        // 单独登记修复写，可能同时还有正文预读在途。
                        wait_count++;
                        bs->ringloop->submit();
                    resume_7:
                        // 阶段 7 等到整块写完，再判断是否需要同步修复结果。
                        if (wait_count > 0)
                        {
                            wait_state = 7;
                            return 1;
                        }
                        // 启用日志同步时，修复写后还需等待设备的数据同步。
                        if (!bs->disable_journal_fsync)
                        {
                            // 同步没有载荷，将期望完成长度设为零。
                            GET_SQE();
                            data->iov = { 0 };
                            data->callback = simple_callback;
                            // 在日志文件描述符上提交同步并登记本次等待。
                            io_uring_prep_fsync(sqe, bs->dsk.journal_fd, IORING_FSYNC_DATASYNC);
                            wait_count++;
                            bs->ringloop->submit();
                        }
                    resume_5:
                        // 阶段 5 等同步成功后才进入预读收尾。
                        if (wait_count > 0)
                        {
                            wait_state = 5;
                            return 1;
                        }
                    }
                    // wait for the next read to complete, then stop
                resume_3:
                    // 已查到尾部也要等先前预读返回，避免回调访问已销毁的读取器。
                    if (submitted_buf)
                    {
                        wait_state = 3;
                        return 1;
                    }
                    // free buffers
                    // 临时模式释放所有剩余窗口，包含已越过有效日志尾的预读。
                    if (!bs->journal.inmemory)
                        for (auto & e: done)
                            free(e.buf);
                    // 常驻模式只移除窗口描述，底层日志镜像仍归宿主。
                    done.clear();
                    break;
                }
                // 返回 1 表示队首已经消费完，后续窗口可以独立继续。
                else if (handle_res == 1)
                {
                    // OK, remove it
                    // 仅临时窗口拥有独立分配的内存，移除前先释放它。
                    if (!bs->journal.inmemory)
                    {
                        free(done[0].buf);
                    }
                    // 弹出已消费窗口，下一轮解析新的队首。
                    done.erase(done.begin());
                }
                // 返回 2 表示载荷尚未收齐，保留记录所在窗口等预读补足。
                else if (handle_res == 2)
                {
                    // Need to wait for more reads
                    break;
                }
            }
            // 没有在途预读便退出扫描，否则回到阶段 2 等新窗口。
            if (!submitted_buf)
            {
                break;
            }
        }
    }
    // 后续稳定、删除或回滚可能已清掉冲突版本，回放结束后逐项复查。
    for (auto ov: double_allocs)
    {
        // 按对象和版本重新查找，扫描时保存的迭代器可能早已失效。
        auto dirty_it = bs->dirty_db.find(ov);
        // 仍是大写且位置仍为冲突哨兵时，无法为该版本确定唯一数据块。
        if (dirty_it != bs->dirty_db.end() &&
            IS_BIG_WRITE(dirty_it->second.state) &&
            dirty_it->second.location == UINT64_MAX)
        {
            printf("Fatal error (bug): %jx:%jx v%ju big_write journal_entry was allocated over another object\n",
                dirty_it->first.oid.inode, dirty_it->first.oid.stripe, dirty_it->first.version);
            // 未消解的重复分配会让两个对象共享块，拒绝进入运行阶段。
            exit(1);
        }
    }
    // 通知刷盘器可以重新计算回收边界，实际推进日志头由它完成。
    bs->flusher->mark_trim_possible();
    // 将新写入的脏区边界放到恢复出的追加点，区分已回放的记录。
    bs->journal.dirty_start = bs->journal.next_free;
    // 可写启动还要同步恢复时读到的状态，只读模式跳过这组请求。
    if (!bs->readonly)
    {
        // Everything we just read may still be sitting in the volatile write cache of the device:
        // the instance which wrote it is gone, so nothing is going to flush it any more, and a
        // sync would find nothing of its own to sync and report success while a power outage
        // could still take the recovered state away. Make it durable right here instead
        {
            // 先按数据、元数据及日志各自的开关确定同步需求。
            bool fsync_data = !bs->disable_data_fsync;
            bool fsync_meta = !bs->disable_meta_fsync;
            bool fsync_journal = !bs->disable_journal_fsync;
            // The same device may serve several roles - fsync each distinct one exactly once
            // 数据和元数据共用描述符时，任一角色需要同步就保留一次。
            if (bs->dsk.meta_fd == bs->dsk.data_fd)
                fsync_data = fsync_data || fsync_meta, fsync_meta = false;
            // 日志也共用数据描述符时继续合并，三者相同也只提交一次。
            if (bs->dsk.journal_fd == bs->dsk.data_fd)
                fsync_data = fsync_data || fsync_journal, fsync_journal = false;
            // 日志仅与元数据共用描述符时，将其同步需求归给元数据。
            else if (bs->dsk.journal_fd == bs->dsk.meta_fd)
                fsync_meta = fsync_meta || fsync_journal, fsync_journal = false;
            // 按三种设备角色准备请求，跳过已禁用或已合并的角色。
            for (int i = 0; i < 3; i++)
            {
                if (i == 0 ? !fsync_data : (i == 1 ? !fsync_meta : !fsync_journal))
                    continue;
                // 每个保留的描述符分配一个请求，统一按零返回值验收同步。
                GET_SQE();
                data->iov = { 0 };
                data->callback = simple_callback;
                // 对当前角色对应的文件描述符安排 DATASYNC。
                io_uring_prep_fsync(sqe, i == 0 ? bs->dsk.data_fd : (i == 1 ? bs->dsk.meta_fd : bs->dsk.journal_fd), IORING_FSYNC_DATASYNC);
                // 每个请求独立计数，先完成的设备不能替其他设备结束等待。
                wait_count++;
            }
            // 有实际同步需求时才把准备好的请求一起提交。
            if (wait_count > 0)
                bs->ringloop->submit();
        }
    resume_8:
        // 阶段 8 等最后一个同步回调结算，恢复执行时不再重复提交。
        if (wait_count > 0)
        {
            wait_state = 8;
            return 1;
        }
    }
    printf(
        "Journal entries loaded: %ju, free journal space: %ju bytes (%08jx..%08jx is used), free blocks: %ju / %ju\n",
        entries_loaded,
        (bs->journal.next_free >= bs->journal.used_start
            ? bs->journal.len-bs->journal.block_size - (bs->journal.next_free-bs->journal.used_start)
            : bs->journal.used_start - bs->journal.next_free),
        bs->journal.used_start, bs->journal.next_free,
        bs->data_alloc->get_free_count(), bs->dsk.block_count
    );
    // 交出最后一条有效记录的 CRC，后续追加从这条校验链继续。
    bs->journal.crc32_last = crc32_last;
    // 宿主现在可销毁回放器并进入启动后的丢弃或刷盘判断。
    return 0;
}

// 解析队首窗口中的日志记录，必要时借用后续窗口核对小写载荷。
int blockstore_init_journal::handle_journal_part(void *buf, uint64_t done_pos, uint64_t len)
{
    // proc_pos 是记录块在日志区内的字节位置，pos 是块内字节偏移。
    uint64_t proc_pos, pos;
    // 上轮缺载荷时从原记录重新开始，跳过已经完成的记录。
    if (continue_pos != 0)
    {
        // 将保存的绝对日志位置拆回块首与块内偏移。
        proc_pos = (continue_pos / bs->journal.block_size) * bs->journal.block_size;
        pos = continue_pos % bs->journal.block_size;
        // 消费续读标记并直接进入块内解析，避免重复预留记录块。
        continue_pos = 0;
        goto resume;
    }
    // 只处理起点落在当前窗口内的记录块，越出范围交给下一窗口。
    while (next_free >= done_pos && next_free < done_pos+len)
    {
        // 从候选块的首条记录开始，提前为整个记录块留出空间。
        proc_pos = next_free;
        pos = 0;
        // 小写载荷从记录块之后分配，后续记录会继续推进此游标。
        next_free += bs->journal.block_size;
        // 记录块恰好到达日志末尾时，从头块后的正文起点继续。
        if (next_free >= bs->journal.len)
        {
            next_free = bs->journal.block_size;
        }
    resume:
        // 同一记录块可紧排多条变长记录，按各自声明的大小前进。
        while (pos < bs->journal.block_size)
        {
            // 从日志区相对位置减去窗口起点，得到缓冲内的记录地址。
            auto buf_pos = proc_pos - done_pos + pos;
            journal_entry *je = (journal_entry*)((uint8_t*)buf + buf_pos);
            // 检查最小头长、魔数、窗口范围、记录 CRC 和类型，首条之后还要接上前驱 CRC。
            if ((bs->journal.block_size-pos) < 12 || je->size < 12 /*crc,magic,type,size*/ ||
                je->magic != JOURNAL_MAGIC || buf_pos+je->size > len || je_crc32(je) != je->crc32 ||
                je->type < JE_MIN || je->type > JE_MAX || started && je->crc32_prev != crc32_last)
            {
                // 块首没有有效记录就把该块认作日志尾，供下一次追加复用。
                if (pos == 0)
                {
                    // invalid entry in the beginning, this is definitely the end of the journal
                    // 对外公布当前块首，撤销进入本块时预先推进的空间。
                    bs->journal.next_free = proc_pos;
                    return 0;
                }
                else
                {
                    // allow partially filled sectors
                    // 已有有效前缀时允许块尾未填满，退出内层循环检查下一块。
                    break;
                }
            }
            // 普通和即时小写共用载荷定位与校验，入表后才区分稳定时机。
            if (je->type == JE_SMALL_WRITE || je->type == JE_SMALL_WRITE_INSTANT)
            {
#ifdef BLOCKSTORE_DEBUG
                printf(
                    "je_small_write%s oid=%jx:%jx ver=%ju offset=%u len=%u\n",
                    je->type == JE_SMALL_WRITE_INSTANT ? "_instant" : "",
                    je->small_write.oid.inode, je->small_write.oid.stripe, je->small_write.version,
                    je->small_write.offset, je->small_write.len
                );
#endif
                // oid, version, offset, len
                // 保留分配本条载荷前的游标，补读或截断时可撤销本次推进。
                uint64_t prev_free = next_free;
                // 尾部放不下完整载荷时整段移到环首，避免拆成两段物理区间。
                if (next_free + je->small_write.len > bs->journal.len)
                {
                    // data continues from the beginning of the journal
                    next_free = bs->journal.block_size;
                }
                // 记下载荷在日志区内的字节位置，再按实际写入长度占用空间。
                uint64_t location = next_free;
                next_free += je->small_write.len;
                // 载荷正好结束于物理末尾时，下一个可用位置跳过头块。
                if (next_free >= bs->journal.len)
                {
                    next_free = bs->journal.block_size;
                }
                // 按顺序推算的位置必须与记录中的 data_offset 一致。
                if (location != je->small_write.data_offset)
                {
                    char err[1024];
                    snprintf(err, 1024, "BUG: calculated journal data offset (%08jx) != stored journal data offset (%08jx)", location, je->small_write.data_offset);
                    // 两种定位结果冲突时抛错，不能把别的字节当成本条数据。
                    throw std::runtime_error(err);
                }
                // 清掉上条记录或上次尝试留下的片段，重新收集当前载荷。
                small_write_data.clear();
                // 载荷完整落在队首窗口时，直接引用这一段连续内存。
                if (location >= done_pos && location+je->small_write.len <= done_pos+len)
                {
                    // data is within this buffer
                    // 将日志地址换成窗口内指针，校验范围仅限本条写入长度。
                    small_write_data.push_back((iovec){
                        .iov_base = (uint8_t*)buf + location - done_pos,
                        .iov_len = je->small_write.len,
                    });
                }
                else
                {
                    // this case is even more interesting because we must carry data crc32 check to next buffer(s)
                    // 跨窗口时累计实际覆盖字节，先收齐再计算校验值。
                    uint64_t covered = 0;
                    // 按已完成的读取顺序寻找每个窗口与载荷的交集。
                    for (int i = 0; i < done.size(); i++)
                    {
                        // 两个半开字节区间必须真正重叠，端点相接不产生片段。
                        if (location+je->small_write.len > done[i].pos &&
                            location < done[i].pos+done[i].len)
                        {
                            // 以较早的终点和较晚的起点裁出当前窗口贡献的范围。
                            uint64_t part_end = (location+je->small_write.len < done[i].pos+done[i].len
                                ? location+je->small_write.len : done[i].pos+done[i].len);
                            uint64_t part_begin = (location < done[i].pos ? done[i].pos : location);
                            // 统计已覆盖长度，同时保留指向原窗口的片段以免复制载荷。
                            covered += part_end - part_begin;
                            small_write_data.push_back((iovec){
                                .iov_base = (uint8_t*)done[i].buf + part_begin - done[i].pos,
                                .iov_len = (size_t)(part_end - part_begin),
                            });
                        }
                    }
                    // 还有字节未读到时不能校验，也不能将此版本加入脏表。
                    if (covered < je->small_write.len)
                    {
                        // 保存记录头位置，下轮重试时从同一条小写开始。
                        continue_pos = proc_pos+pos;
                        // 回退载荷游标，避免再次进入时为同一条写重复分配。
                        next_free = prev_free;
                        // 通知外层保留队首及所有已收集窗口，等待更多预读。
                        return 2;
                    }
                }
                // 先按有效处理，长度检查或任一校验失败都会触发尾部截断。
                bool data_csum_valid = true;
                // 未配置分块校验时仍需核对小写记录自带的整段数据 CRC。
                if (!bs->dsk.csum_block_size)
                {
                    // 从零开始按片段顺序延续同一次 CRC 计算。
                    uint32_t data_crc32 = 0;
                    for (auto & sd: small_write_data)
                    {
                        // 将前一片的结果作为种子，使窗口边界不影响校验结果。
                        data_crc32 = crc32c(data_crc32, sd.iov_base, sd.iov_len);
                    }
                    // 与记录头保存的载荷 CRC 比较，失败后统一进入截断分支。
                    data_csum_valid = data_crc32 == je->small_write.crc32_data;
                    if (!data_csum_valid)
                    {
                        printf(
                            "Journal entry data is corrupt for small_write%s oid=%jx:%jx ver=%ju offset=%u len=%u - data crc32 %x != %x\n",
                            je->type == JE_SMALL_WRITE_INSTANT ? "_instant" : "",
                            je->small_write.oid.inode, je->small_write.oid.stripe, je->small_write.version,
                            je->small_write.offset, je->small_write.len,
                            data_crc32, je->small_write.crc32_data
                        );
                    }
                }
                // 启用分块校验时只为非空载荷计算覆盖范围，避免末字节下溢。
                else if (je->small_write.len > 0)
                {
                    // FIXME: deduplicate with disk_tool_journal.cpp
                    // like in enqueue_write()
                    // 按对象内首字节和最后一个实际写入字节求首尾校验块号。
                    uint32_t start = je->small_write.offset / bs->dsk.csum_block_size;
                    uint32_t end = (je->small_write.offset+je->small_write.len-1) / bs->dsk.csum_block_size;
                    // 校验类型低八位给出每块校验值的字节宽度。
                    uint32_t data_csum_size = (end-start+1) * (bs->dsk.data_csum_type & 0xFF);
                    // 记录应恰好容纳固定头、一份位图和所有覆盖块的校验值。
                    uint32_t required_size = sizeof(journal_entry_small_write) + bs->dsk.clean_entry_bitmap_size + data_csum_size;
                    // 声明长度不符时不能按预期位置读取后面的校验数组。
                    if (je->size != required_size)
                    {
                        printf(
                            "Journal entry data has invalid size for small_write%s oid=%jx:%jx ver=%ju offset=%u len=%u - should be %u bytes but is %u bytes\n",
                            je->type == JE_SMALL_WRITE_INSTANT ? "_instant" : "",
                            je->small_write.oid.inode, je->small_write.oid.stripe, je->small_write.version,
                            je->small_write.offset, je->small_write.len,
                            required_size, je->size
                        );
                        // 将布局不符也归入坏载荷收尾路径，停止接受这条记录。
                        data_csum_valid = false;
                    }
                    else
                    {
                        // 用片段下标和片内字节位置连续消费载荷，跨校验块保留进度。
                        int sd_num = 0;
                        size_t sd_pos = 0;
                        // 校验数组紧跟固定小写头和位图，每轮取一个块的 CRC。
                        uint32_t *block_csums = (uint32_t*)((uint8_t*)je + sizeof(journal_entry_small_write) + bs->dsk.clean_entry_bitmap_size);
                        // 遍历本条写触及的每个校验块，分别重置并核对 CRC。
                        for (uint32_t pos = start; pos <= end; pos++, block_csums++)
                        {
                            // 单块取整段长度，跨块时首尾只校验实际写入部分，中间取整块。
                            size_t block_left = (pos == start
                                ? (start == end
                                    ? je->small_write.len
                                    : bs->dsk.csum_block_size - je->small_write.offset%bs->dsk.csum_block_size)
                                : (pos < end
                                    ? bs->dsk.csum_block_size
                                    : (je->small_write.offset + je->small_write.len)%bs->dsk.csum_block_size));
                            // 跨块写恰好结束在边界时，末块余数为零实际表示写满一块。
                            if (pos > start && pos == end && block_left == 0)
                            {
                                // full last block
                                block_left = bs->dsk.csum_block_size;
                            }
                            // 每个校验块独立从零开始，片段用尽时在下一片继续。
                            uint32_t block_crc32 = 0;
                            // 按当前块还需校验的字节数逐段取数。
                            while (block_left > 0)
                            {
                                // 前面已确认载荷齐全，因此未消费完时必须还有对应片段。
                                assert(sd_num < small_write_data.size());
                                // 当前片段容纳本块全部剩余字节时，只消费所需部分。
                                if (small_write_data[sd_num].iov_len >= sd_pos+block_left)
                                {
                                    // 延续本块 CRC，并为下一校验块保留片内起点。
                                    block_crc32 = crc32c(block_crc32, (uint8_t*)small_write_data[sd_num].iov_base+sd_pos, block_left);
                                    sd_pos += block_left;
                                    break;
                                }
                                else
                                {
                                    // 本片不足以结束校验块，先计算片内余下的全部字节。
                                    block_crc32 = crc32c(block_crc32, (uint8_t*)small_write_data[sd_num].iov_base+sd_pos, small_write_data[sd_num].iov_len-sd_pos);
                                    // 扣掉已消费字节，再从下一片起点补齐同一个校验块。
                                    block_left -= (small_write_data[sd_num].iov_len-sd_pos);
                                    sd_pos = 0;
                                    sd_num++;
                                }
                            }
                            // 任一块 CRC 不符即判定整条小写无效。
                            if (block_crc32 != *block_csums)
                            {
                                printf(
                                    "Journal entry data is corrupt for small_write%s oid=%jx:%jx ver=%ju offset=%u len=%u data_offset=%jx - block %u crc32 %x != %x\n",
                                    je->type == JE_SMALL_WRITE_INSTANT ? "_instant" : "",
                                    je->small_write.oid.inode, je->small_write.oid.stripe, je->small_write.version,
                                    je->small_write.offset, je->small_write.len, (uint64_t)je->small_write.data_offset,
                                    pos, block_crc32, *block_csums
                                );
                                // 停止核对后续块，保留失败标志交给统一截断路径。
                                data_csum_valid = false;
                                break;
                            }
                        }
                    }
                }
                // 数据损坏时在这条记录之前结束回放，不向脏表发布该版本。
                if (!data_csum_valid)
                {
                    // journal entry is corrupt, stop here
                    // interesting thing is that we must clear the corrupt entry if we're not readonly,
                    // because we don't write next entries in the same journal block
                    // 在内存中从坏记录头清至本块末尾，保留此前有效的记录。
                    memset((uint8_t*)buf + proc_pos - done_pos + pos, 0, bs->journal.block_size - pos);
                    // If the corrupt entry was the first one in its block then clearing it
                    // empties the whole block, and an empty block is exactly what marks the
                    // end of the journal. Resuming after such a block would turn it into a
                    // permanent barrier: every later replay would stop at it again and
                    // discard everything written after it. So reuse the block instead.
                    // 块首损坏要复用整个空块，块中损坏则回到分配本条载荷前的位置。
                    bs->journal.next_free = pos == 0 ? proc_pos : prev_free;
                    // 留下整块缓冲和原始日志偏移，由外层决定是否写回修复。
                    init_write_buf = (uint8_t*)buf + proc_pos - done_pos;
                    init_write_sector = proc_pos;
                    // 返回日志结束信号，后续预读内容不再参与回放。
                    return 0;
                }
                // 先查同对象已落入干净索引的版本，避免重复应用旧小写。
                auto & clean_db = bs->clean_db_shard(je->small_write.oid);
                auto clean_it = clean_db.find(je->small_write.oid);
                // 没有干净副本或该写严格更新时，才重建对应脏版本。
                if (clean_it == clean_db.end() ||
                    clean_it->second.version < je->small_write.version)
                {
                    // 对象标识和版本共同作为脏表键，允许同一对象保留多次小写。
                    obj_ver_id ov = {
                        .oid = je->small_write.oid,
                        .version = je->small_write.version,
                    };
                    // 按对象内偏移和长度计算本次位图及分块校验所占字节。
                    uint64_t dyn_size = bs->dsk.dirty_dyn_size(je->small_write.offset, je->small_write.len);
                    void *dyn = NULL;
                    // 动态字段紧跟固定记录头，必须在窗口释放前复制出来。
                    void *dyn_from = (uint8_t*)je + sizeof(journal_entry_small_write);
                    // 宿主允许内联时直接把动态字节放入指针字段本身。
                    if (!bs->alloc_dyn_data)
                    {
                        // Bitmap without checksum is only 4 bytes for 128k objects, save it inline
                        // It can even contain 4 byte bitmap + 4 byte CRC32 for 4 kb writes :)
                        memcpy(&dyn, dyn_from, dyn_size);
                    }
                    else
                    {
                        // FIXME Using large blockstore objects will result in a lot of small
                        // allocations for entry bitmaps. This can only be fixed by using
                        // a patched map with dynamic entry size, but not the btree_map,
                        // because it doesn't keep iterators valid all the time.
                        // 独立分配时在内容前预留引用计数，初始由本条脏记录持有。
                        dyn = malloc_or_die(dyn_size+sizeof(int));
                        *((int*)dyn) = 1;
                        // 跳过引用计数复制位图和校验值，解除对预读窗口的依赖。
                        memcpy((uint8_t*)dyn+sizeof(int), dyn_from, dyn_size);
                    }
                    // 小写恢复为已同步状态，即时类型另带可立即稳定的标志。
                    bs->dirty_db.emplace(ov, (dirty_entry){
                        .state = (uint32_t)(BS_ST_SMALL_WRITE | BS_ST_SYNCED | (je->type == JE_SMALL_WRITE_INSTANT ? BS_ST_INSTANT : 0)),
                        .flags = 0,
                        // location 指向日志载荷，offset 和 len 描述对象内的覆盖区间。
                        .location = location,
                        .offset = je->small_write.offset,
                        .len = je->small_write.len,
                        // 另存记录块起点，释放脏版本时据此扣减日志引用。
                        .journal_sector = proc_pos,
                        .dyn_data = dyn,
                    });
                    // 为记录块增加一个引用，防止仍被脏版本使用的日志被回收。
                    bs->journal.used_sectors[proc_pos]++;
#ifdef BLOCKSTORE_DEBUG
                    printf(
                        "journal offset %08jx is used by %jx:%jx v%ju (%ju refs)\n",
                        proc_pos, ov.oid.inode, ov.oid.stripe, ov.version, bs->journal.used_sectors[proc_pos]
                    );
#endif
                    // 按对象保留最高未稳定版本，后续稳定或回滚会修正此值。
                    auto & unstab = bs->unstable_writes[ov.oid];
                    unstab = unstab < ov.version ? ov.version : unstab;
                    // 即时小写无需另等 JE_STABLE，入表和引用记账完成后即可稳定。
                    if (je->type == JE_SMALL_WRITE_INSTANT)
                    {
                        // 回放模式允许稳定过程清掉先前已被大写或删除覆盖的历史。
                        bs->mark_stable(ov, true);
                    }
                }
            }
            // 大写数据已放在数据区，回放恢复其物理位置及对应的日志引用。
            else if (je->type == JE_BIG_WRITE || je->type == JE_BIG_WRITE_INSTANT)
            {
#ifdef BLOCKSTORE_DEBUG
                printf(
                    "je_big_write%s oid=%jx:%jx ver=%ju loc=%ju\n",
                    je->type == JE_BIG_WRITE_INSTANT ? "_instant" : "",
                    je->big_write.oid.inode, je->big_write.oid.stripe, je->big_write.version, je->big_write.location / bs->dsk.data_block_size
                );
#endif
                // 找到该对象所有版本之后的位置，准备检查最近一次脏操作。
                auto dirty_it = bs->dirty_db.upper_bound((obj_ver_id){
                    .oid = je->big_write.oid,
                    .version = UINT64_MAX,
                });
                // 只有存在前驱时才能回退，前驱也可能属于另一个对象。
                if (dirty_it != bs->dirty_db.begin() && bs->dirty_db.size() > 0)
                {
                    dirty_it--;
                    // 同对象末项是版本不低于本次大写的删除时，允许删除后从较低版本重建。
                    if (dirty_it->first.oid == je->big_write.oid &&
                        dirty_it->first.version >= je->big_write.version &&
                        (dirty_it->second.state & BS_ST_TYPE_MASK) == BS_ST_DELETE)
                    {
                        // It is allowed to overwrite a deleted object with a
                        // version number smaller than deletion version number,
                        // because the presence of a BIG_WRITE entry means that
                        // its data and metadata are already flushed.
                        // We don't know if newer versions are flushed, but
                        // the previous delete definitely is.
                        // So we forget previous dirty entries, but retain the clean one.
                        // This feature is required for writes happening shortly
                        // after deletes.
                        // 清掉删除之前的脏历史及旧刷盘任务，保留干净索引供后续比较。
                        erase_dirty_object(dirty_it);
                    }
                }
                // 从对应分片查询已落盘版本，判断大写是否仍需恢复。
                auto & clean_db = bs->clean_db_shard(je->big_write.oid);
                auto clean_it = clean_db.find(je->big_write.oid);
                // 已有相同或更高干净版本时，跳过脏表插入和块分配。
                if (clean_it == clean_db.end() ||
                    clean_it->second.version < je->big_write.version)
                {
                    // oid, version, block
                    // 用对象和版本标识这次大写，后续冲突复查也使用同一键。
                    obj_ver_id ov = {
                        .oid = je->big_write.oid,
                        .version = je->big_write.version,
                    };
                    // 根据大写实际覆盖的对象范围计算动态字段长度。
                    uint64_t dyn_size = bs->dsk.dirty_dyn_size(je->big_write.offset, je->big_write.len);
                    void *dyn = NULL;
                    // 从大写固定头之后取出位图和可选的校验数组。
                    void *dyn_from = (uint8_t*)je + sizeof(journal_entry_big_write);
                    // 无需外部分配时把位图字节内联保存，避免持有日志缓冲地址。
                    if (!bs->alloc_dyn_data)
                    {
                        // Bitmap without checksum is only 4 bytes for 128k objects, save it inline
                        memcpy(&dyn, dyn_from, dyn_size);
                    }
                    else
                    {
                        // FIXME Using large blockstore objects will result in a lot of small
                        // allocations for entry bitmaps. This can only be fixed by using
                        // a patched map with dynamic entry size, but not the btree_map,
                        // because it doesn't keep iterators valid all the time.
                        // 为动态内容和引用计数分配独立空间，初始引用数为一。
                        dyn = malloc_or_die(dyn_size+sizeof(int));
                        *((int*)dyn) = 1;
                        // 拷贝到计数之后，预读窗口释放后仍可供读取或刷盘使用。
                        memcpy((uint8_t*)dyn+sizeof(int), dyn_from, dyn_size);
                    }
                    // 建立已同步大写并保留返回的迭代器，供接下来的位置冲突检查使用。
                    auto dirty_it = bs->dirty_db.emplace(ov, (dirty_entry){
                        .state = (uint32_t)(BS_ST_BIG_WRITE | BS_ST_SYNCED | (je->type == JE_BIG_WRITE_INSTANT ? BS_ST_INSTANT : 0)),
                        .flags = 0,
                        // 大写 location 是数据区字节位置，另存对象内偏移和长度。
                        .location = je->big_write.location,
                        .offset = je->big_write.offset,
                        .len = je->big_write.len,
                        // journal_sector 指向大写记录所在日志块，独立于其数据位置。
                        .journal_sector = proc_pos,
                        .dyn_data = dyn,
                    }).first;
                    // 将日志记录中的字节位置换算为数据块号，检查分配图是否已占用。
                    if (bs->data_alloc->get(je->big_write.location / bs->dsk.data_block_size))
                    {
                        // This is probably a big_write that's already flushed and freed, but it may
                        // also indicate a bug. So we remember such entries and recheck them afterwards.
                        // If it's not a bug they won't be present after reading the whole journal.
                        // 不让冲突版本持有别人的块，先用无效位置标识它。
                        dirty_it->second.location = UINT64_MAX;
                        // 保存版本键，等后续覆盖、删除或回滚有机会清除这条历史。
                        double_allocs.push_back(ov);
                    }
                    else
                    {
#ifdef BLOCKSTORE_DEBUG
                        printf(
                            "Allocate block (journal) %ju: %jx:%jx v%ju\n",
                            je->big_write.location / bs->dsk.data_block_size,
                            ov.oid.inode, ov.oid.stripe, ov.version
                        );
#endif
                        // 尚未占用时立即标记数据块，之后的记录不能再次认领。
                        bs->data_alloc->set(je->big_write.location / bs->dsk.data_block_size, true);
                    }
                    // 即使数据在日志之外，恢复出的脏版本仍需要保留其记录块。
                    bs->journal.used_sectors[proc_pos]++;
#ifdef BLOCKSTORE_DEBUG
                    printf(
                        "journal offset %08jx is used by %jx:%jx v%ju (%ju refs)\n",
                        proc_pos, ov.oid.inode, ov.oid.stripe, ov.version, bs->journal.used_sectors[proc_pos]
                    );
#endif
                    // 合并该对象的最高未稳定版本，避免较早版本覆盖较晚进度。
                    auto & unstab = bs->unstable_writes[ov.oid];
                    unstab = unstab < ov.version ? ov.version : unstab;
                    // 即时大写在恢复分配和引用后直接进入稳定流程。
                    if (je->type == JE_BIG_WRITE_INSTANT)
                    {
                        // 按回放规则稳定本次大写，使其覆盖的更早脏版本可以释放。
                        bs->mark_stable(ov, true);
                    }
                }
            }
            // 独立稳定记录为此前普通写提供稳定版本边界。
            else if (je->type == JE_STABLE)
            {
#ifdef BLOCKSTORE_DEBUG
                printf("je_stable oid=%jx:%jx ver=%ju\n", je->stable.oid.inode, je->stable.oid.stripe, je->stable.version);
#endif
                // oid, version
                // 从稳定记录取出目标对象和版本，供脏表精确查找。
                obj_ver_id ov = {
                    .oid = je->stable.oid,
                    .version = je->stable.version,
                };
                // 对命中的版本安排刷盘，并允许回收已被覆盖的旧脏历史。
                bs->mark_stable(ov, true);
            }
            // 回滚记录指定需要保留到的版本，撤销其后的可回滚写入。
            else if (je->type == JE_ROLLBACK)
            {
#ifdef BLOCKSTORE_DEBUG
                printf("je_rollback oid=%jx:%jx ver=%ju\n", je->rollback.oid.inode, je->rollback.oid.stripe, je->rollback.version);
#endif
                // rollback dirty writes of <oid> up to <version>
                // 使用记录给出的对象和版本作为回滚下界。
                obj_ver_id ov = {
                    .oid = je->rollback.oid,
                    .version = je->rollback.version,
                };
                // 从高版本向前移除未稳定记录，遇到稳定、在途或目标版本即停止。
                bs->mark_rolled_back(ov);
            }
            // 删除回放要判断是否还存在需要刷掉的旧干净副本。
            else if (je->type == JE_DELETE)
            {
#ifdef BLOCKSTORE_DEBUG
                printf("je_delete oid=%jx:%jx ver=%ju\n", je->del.oid.inode, je->del.oid.stripe, je->del.version);
#endif
                // 默认没有脏历史，只有找到同对象的最后一项才改变判断。
                bool dirty_exists = false;
                // 用最大版本定位对象范围末端，前驱可能就是最新脏版本。
                auto dirty_it = bs->dirty_db.upper_bound((obj_ver_id){
                    .oid = je->del.oid,
                    .version = UINT64_MAX,
                });
                // 有前驱时再回退并核对对象，防止误清相邻对象的历史。
                if (dirty_it != bs->dirty_db.begin())
                {
                    dirty_it--;
                    dirty_exists = dirty_it->first.oid == je->del.oid;
                }
                // 查询删除目标所在的干净索引分片。
                auto & clean_db = bs->clean_db_shard(je->del.oid);
                auto clean_it = clean_db.find(je->del.oid);
                // 只有版本严格低于删除版本的干净副本才算本次删除的前身。
                bool clean_exists = (clean_it != clean_db.end() &&
                    clean_it->second.version < je->del.version);
                // 没有更早的干净副本却留有脏记录时，撤销这些记录的刷盘需求。
                if (!clean_exists && dirty_exists)
                {
                    // Stabilize previous entries to fix inode_space_stats and used_blocks (FIXME - remove it)
                    // 使用最新脏版本做统计结算，不能用尚未插入的删除版本。
                    obj_ver_id ov = {
                        .oid = je->del.oid,
                        .version = dirty_it->first.version,
                    };
                    // 先按稳定路径补齐分配与删除统计，再清理这段对象历史。
                    bs->mark_stable(ov, true);
                    // Clean entry doesn't exist. This means that the delete is already flushed.
                    // So we must not flush this object anymore.
                    // 删除已无旧干净副本需要覆盖，移除残留脏版本及其刷盘任务。
                    erase_dirty_object(dirty_it);
                }
                // 前一分支已排除仅有脏历史的情况，此处仍有旧干净副本待删除。
                else if (clean_exists || dirty_exists)
                {
                    // oid, version
                    // 用删除自身的版本建立新键，保留它相对先前写入的顺序。
                    obj_ver_id ov = {
                        .oid = je->del.oid,
                        .version = je->del.version,
                    };
                    // 删除记录没有数据载荷，只需记录已同步状态和所在日志块。
                    bs->dirty_db.emplace(ov, (dirty_entry){
                        .state = (BS_ST_DELETE | BS_ST_SYNCED),
                        .flags = 0,
                        .location = 0,
                        .offset = 0,
                        .len = 0,
                        .journal_sector = proc_pos,
                    });
                    // 在稳定删除前先增加记录块引用，留给后续清理路径扣减。
                    bs->journal.used_sectors[proc_pos]++;
                    // Deletions are treated as immediately stable, because
                    // "2-phase commit" (write->stabilize) isn't sufficient for them anyway
                    // 删除立即稳定并排入刷盘队列，不等待额外的稳定记录。
                    bs->mark_stable(ov, true);
                }
                // Ignore delete if neither preceding dirty entries nor the clean one are present
            }
            // 即使业务版本已过期，有效记录仍属于校验链，下一条须核对前驱。
            started = true;
            // 按记录自身长度移动块内游标，载荷空间已由 next_free 单独计算。
            pos += je->size;
            // 只在完整处理记录后更新链尾及计数，补读重试不会重复计入。
            crc32_last = je->crc32;
            entries_loaded++;
        }
    }
    // 当前窗口可处理的记录已耗尽，将推算出的追加位置交给宿主。
    bs->journal.next_free = next_free;
    // 通知外层移除这个窗口，继续检查下一个已读区间。
    return 1;
}

// 清除给定末项及其之前的同对象脏历史，保留干净副本占用的块。
void blockstore_init_journal::erase_dirty_object(blockstore_dirty_db_t::iterator dirty_it)
{
    // 先保存对象标识，迭代器回退或删除后仍要用它撤销刷盘任务。
    auto oid = dirty_it->first.oid;
    // 末项为删除时空间已按删除结算，后面不能再扣一次。
    bool exists = !IS_DELETE(dirty_it->second.state);
    // 把给定末项的后一项保存为删除区间的开边界。
    auto dirty_end = dirty_it;
    dirty_end++;
    // 向前寻找该对象的首个脏版本，遇到表首或不同对象就停止。
    while (1)
    {
        // 已到表首时当前项就是区间起点，不能继续递减迭代器。
        if (dirty_it == bs->dirty_db.begin())
        {
            break;
        }
        // 检查前一个版本是否仍属于待清理对象。
        dirty_it--;
        // 跨到另一对象时退回本对象首项，避免把邻居纳入删除范围。
        if (dirty_it->first.oid != oid)
        {
            dirty_it++;
            break;
        }
    }
    // 查询干净副本的位置，脏历史清理不能释放它仍持有的数据块。
    auto & clean_db = bs->clean_db_shard(oid);
    auto clean_it = clean_db.find(oid);
    // 没有干净映射时用 UINT64_MAX 表示不存在需要保留的物理位置。
    uint64_t clean_loc = clean_it != clean_db.end()
        ? clean_it->second.location : UINT64_MAX;
    // 仅当末项代表存活对象且没有干净副本时，清理才使对象占用消失。
    if (exists && clean_loc == UINT64_MAX)
    {
        // 按 inode 找到以字节计的空间统计，本次撤销一个数据块。
        auto & sp = bs->inode_space_stats[oid.inode];
        // 尚有其他块时扣减一个块，否则直接删除该 inode 的统计项。
        if (sp > bs->dsk.data_block_size)
            sp -= bs->dsk.data_block_size;
        else
            bs->inode_space_stats.erase(oid.inode);
        // 与字节统计同步撤销一次已用对象块计数。
        bs->used_blocks--;
    }
    // 按半开区间释放脏项、动态字段和日志引用，跳过仍由干净副本使用的块。
    bs->erase_dirty(dirty_it, dirty_end, clean_loc);
    // Remove it from the flusher's queue, too
    // Otherwise it may end up referring to a small unstable write after reading the rest of the journal
    // 撤销旧刷盘版本和队列项，防止后续同对象的小写被旧任务误选。
    bs->flusher->remove_flush(oid);
}

} // namespace v1
