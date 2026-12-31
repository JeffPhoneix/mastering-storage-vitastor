// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include <stdexcept>
#include "blockstore_impl.h"
#include "blockstore_internal.h"
#include "str_util.h"
#include "crc32c.h"

// 槽内没有待处理的数据，可安排下一段元数据传输。
#define INIT_META_EMPTY 0
// 已占用槽位，等待已有盘的读取或新盘的空块写入完成。
#define INIT_META_READING 1
// 传输已经足额完成，启动循环仍须消费结果才能复用槽位。
#define INIT_META_READ_DONE 2

// 普通初始化操作必须立即取得提交项和关联数据，队列已满时直接抛出异常。
#define GET_SQE() \
    sqe = bs->get_sqe();\
    if (!sqe)\
        throw std::runtime_error("io_uring is full during initialization");\
    data = ((ring_data_t*)sqe->user_data)

// 把堆要求校验的一个磁盘区间保存到实际读完成为止。
struct blockstore_recheck_io_t
{
    // 真值从数据区读取意图写入，假值从日志缓冲区读取小写入。
    bool is_data;
    // 相对所选区域起点的字节偏移，准备读请求时再加设备内的区域基址。
    uint64_t offset;
    // 本次需要读回供堆校验的字节数，零长度完成通知不会创建请求。
    uint64_t len;
    // 取得提交项后分配的对齐读缓冲，堆回调返回后即可释放。
    uint8_t *buf;
    // 堆提供的校验入口，接收读回的数据并推进所属对象的复查进度。
    std::function<void(uint8_t *buf)> cb;

    // 保存读取位置并接管校验回调，等有提交空间时再占用读缓冲。
    blockstore_recheck_io_t(bool is_data, uint64_t offset, uint64_t len, std::function<void(uint8_t *buf)>&& cb):
        is_data(is_data), offset(offset), len(len), buf(NULL), cb(std::move(cb))
    {
    }
};

// 初始化器由块存储主循环持有，异步等待期间沿用同一个实例。
blockstore_init_meta::blockstore_init_meta(blockstore_impl_t *bs)
{
    // 后续所有恢复阶段共用调用方已打开的设备和已分配的堆。
    this->bs = bs;
}

// 统一接收超级块、缓冲区、元数据正文和同步操作的完成结果。
void blockstore_init_meta::handle_event(ring_data_t *data, int buf_num, const char *op)
{
    // 读写必须足额完成，同步操作的期望长度为零，负错误码也会进入失败分支。
    if (data->res != data->iov.iov_len)
    {
        // 按操作名和可用的相对偏移报告失败，保留未完成状态并中断恢复。
        throw std::runtime_error(strprintf(
            "%s failed at offset %ju: got %s (code %d), but expected %zu",
            op, (buf_num >= 0 ? bufs[buf_num].offset : last_read_offset), strerror(-data->res),
            data->res, data->iov.iov_len
        ));
    }
    // 只有正文读写携带槽号，读写超级块、预读缓冲区和同步都传入负值。
    if (buf_num >= 0)
    {
        // 在途槽转为待消费，其他状态回到空闲；空块写入也走在途槽路径。
        bufs[buf_num].state = (bufs[buf_num].state == INIT_META_READING
            ? INIT_META_READ_DONE
            : INIT_META_EMPTY);
    }
    // 先登记本次完成，使恢复点能据此判断是否还需等待。
    submitted--;
    // 请求事件循环再次调度块存储，让它消费刚完成的操作。
    bs->ringloop->wakeup();
}

// 从盘头恢复堆及其占用信息，等必要的修正写入和同步完成后才报告成功。
int blockstore_init_meta::loop()
{
    // 读头已发出，重新检查完成数，避免重复分配临时内存。
    if (wait_state == 1)      goto resume_1;
    // 新超级块已经安排写入，继续等待写完并判断是否还要同步。
    else if (wait_state == 2) goto resume_2;
    // 等当前缓冲区分段读完后再按已推进的偏移读取下一段。
    else if (wait_state == 3) goto resume_3;
    // 回到正文双槽循环，安排下一段并消费已完成的槽。
    else if (wait_state == 4) goto resume_4;
    // 正文同步和新头写后的同步共用这个完成检查点。
    else if (wait_state == 5) goto resume_5;
    // 堆还未发出复查结束通知，继续安排尚未提交的读取。
    else if (wait_state == 6) goto resume_6;
    // 堆已确认复查队列与在途读取均已清空，可以重建占用信息。
    else if (wait_state == 7) goto resume_7;
    // 上次因并行度或提交空间不足暂停，从尚未写出的块号继续。
    else if (wait_state == 8) goto resume_8;
    // 修改块都已排队，只需等待剩余写入完成。
    else if (wait_state == 9) goto resume_9;
    // 一次分配两段等大的对齐内存，分别供两个正文槽使用。
    metadata_buffer = memalign(MEM_ALIGNMENT, 2*bs->metadata_buf_size);
    // 没有可供设备传输的临时内存时，在发起首次读取前终止初始化。
    if (!metadata_buffer)
        throw std::runtime_error("Failed to allocate metadata read buffer");
    // Read metadata superblock
    // 为读取盘头取得提交项，先确定磁盘格式再解释后续元数据。
    GET_SQE();
    // 超级块从元数据区相对偏移零开始，供无槽操作报错使用。
    last_read_offset = 0;
    // 整个首块读入块存储长期持有的超级块内存，供校验或稍后写回。
    data->iov = { bs->meta_superblock, (size_t)bs->dsk.meta_block_size };
    // 读头不占正文槽，完成时只核对字节数并更新公共计数。
    data->callback = [this](ring_data_t *data) { handle_event(data, -1, "read metadata header"); };
    // 元数据区可能与其他区域共用设备，从配置的绝对字节偏移读取。
    io_uring_prep_readv(sqe, bs->dsk.meta_fd, &data->iov, 1, bs->dsk.meta_offset);
    // 把读头请求交给内核，真正的读取结果要等完成回调。
    bs->ringloop->submit();
    // 登记尚未收回的读头操作，禁止提前检查缓冲内容。
    submitted++;
resume_1:
    // 完成回调尚未扣减计数时不能判断超级块是否全零。
    if (submitted > 0)
    {
        // 保留读头等待点并把控制权交回块存储主循环。
        wait_state = 1;
        return 1;
    }
    // 只有整个元数据首块全零才走新盘初始化，非零内容必须通过旧头校验。
    if (is_zero((uint64_t*)bs->meta_superblock, bs->dsk.meta_block_size))
    {
        // 工厂已选择堆引擎，新盘写入的格式必须与该引擎一致。
        assert(bs->dsk.meta_format == BLOCKSTORE_META_FORMAT_HEAP);
        // 在刚读出的全零首块中原位构造第三版元数据头。
        blockstore_meta_header_v3_t *hdr = (blockstore_meta_header_v3_t *)bs->meta_superblock;
        // 固定首字段为零，供后续启动识别有效头部。
        hdr->zero = 0;
        // 写入各受支持格式共用的元数据魔数。
        hdr->magic = BLOCKSTORE_META_MAGIC_V1;
        // 记录堆格式版本，下次启动据此拒绝错误的引擎配置。
        hdr->version = bs->dsk.meta_format;
        // 保存元数据块的字节大小，用于划分超级块和正文块。
        hdr->meta_block_size = bs->dsk.meta_block_size;
        // 固定数据块大小，恢复时据此把数据块号换算为字节位置。
        hdr->data_block_size = bs->dsk.data_block_size;
        // 固定每个位图位覆盖的字节数，避免重启后误解条目布局。
        hdr->bitmap_granularity = bs->dsk.bitmap_granularity;
        // 空堆尚无已完成的写入序号，从零建立恢复边界。
        hdr->completed_lsn = 0;
        // 记录数据校验算法，重启时必须用相同方式解释已有校验值。
        hdr->data_csum_type = bs->dsk.data_csum_type;
        // 记录分块校验的字节粒度，供恢复时核对校验布局。
        hdr->csum_block_size = bs->dsk.csum_block_size;
        // 保存包含超级块在内的元数据区总字节数。
        hdr->meta_area_size = bs->dsk.meta_area_size;
        // 所有头字段确定后再生成头部 CRC32C，供下次启动验证。
        hdr->set_crc32c();
        // 只读与可写都先生成内存头，实际清空正文和写头由后续条件控制。
        if (bs->readonly)
        {
            printf("Skipping metadata initialization because blockstore is readonly\n");
        }
        else
        {
            printf("Initializing metadata area\n");
        }
        // 标记当前没有可加载的旧堆，后续跳过旧缓冲区预读和正文解析。
        zero_on_init = true;
    }
    // 首块已有内容，必须验证它能按当前堆配置安全解释。
    else
    {
        // 直接检查设备读回的头字段，校验成功后继续使用这份内存。
        blockstore_meta_header_v3_t *hdr = (blockstore_meta_header_v3_t *)bs->meta_superblock;
        // 零字段、魔数或最低版本不符合约定时，不能把已有内容当作空盘覆盖。
        if (hdr->zero != 0 || hdr->magic != BLOCKSTORE_META_MAGIC_V1 || hdr->version < BLOCKSTORE_META_FORMAT_V1)
        {
            printf(
                "Metadata is corrupt or too old (pre-0.6.x).\n"
                " If this is a new OSD, please zero out the metadata area before starting it.\n"
                " If you need to upgrade from 0.5.x, convert metadata with vitastor-disk.\n"
            );
            // 无法识别头部时退出，保留盘面供检查或转换。
            exit(1);
        }
        // 即使魔数合法，其他版本也不能用堆格式解析。
        if (hdr->version != BLOCKSTORE_META_FORMAT_HEAP)
        {
            printf(
                "OSD is started with meta_format 3, but actually stored format is %ju on disk."
                " Please update the OSD superblock or startup options.\n",
                hdr->version
            );
            // 引擎已由配置选定，版本冲突时退出，不在此处切换实现。
            exit(1);
        }
        // 两种块大小、位图粒度、校验算法与粒度、元数据区长度都须与盘头一致。
        if (hdr->meta_block_size != bs->dsk.meta_block_size ||
            hdr->data_block_size != bs->dsk.data_block_size ||
            hdr->bitmap_granularity != bs->dsk.bitmap_granularity ||
            hdr->data_csum_type != bs->dsk.data_csum_type ||
            hdr->csum_block_size != bs->dsk.csum_block_size ||
            hdr->meta_area_size != bs->dsk.meta_area_size)
        {
            printf(
                "Configuration stored in metadata superblock"
                " (meta_block_size=%u, data_block_size=%u, bitmap_granularity=%u, data_csum_type=%u, csum_block_size=%u, meta_area_size=%ju)"
                " differs from OSD configuration (%ju/%ju/%u, %u/%u, %ju).\n",
                hdr->meta_block_size, hdr->data_block_size, hdr->bitmap_granularity,
                hdr->data_csum_type, hdr->csum_block_size, hdr->meta_area_size,
                bs->dsk.meta_block_size, bs->dsk.data_block_size, bs->dsk.bitmap_granularity,
                bs->dsk.data_csum_type, bs->dsk.csum_block_size, bs->dsk.meta_area_size
            );
            // 布局不一致会改变条目解释或设备寻址，停止加载已有堆。
            exit(1);
        }
        // 暂存盘头携带的校验值，供重算完成后比较和还原。
        uint32_t csum = hdr->header_csum;
        // 计算时将校验字段自身置零，保持与生成头部校验值时一致。
        hdr->header_csum = 0;
        // 按头结构的实际长度计算 CRC32C，首块其余填充字节不参与。
        if (crc32c(0, hdr, sizeof(*hdr)) != csum)
        {
            printf("Metadata header is corrupt (checksum mismatch).\n");
            // 校验失败时不能信任盘头中的完成序号，终止恢复。
            exit(1);
        }
        // 恢复内存头中的原校验值，结束临时改写。
        hdr->header_csum = csum;
    }
    // 把盘头完成序号交给堆，同时抬高后续分配序号的下界，避免复用已完成序号。
    bs->heap->start_load(((blockstore_meta_header_v3_t *)bs->meta_superblock)->completed_lsn);
    // 已有堆启用内存日志时先装入缓冲数据，新盘没有旧小写入需要复查。
    if (bs->dsk.inmemory_journal && !zero_on_init)
    {
        // Read buffer area
        printf("Reading buffered data\n");
        // 此阶段从日志缓冲区的相对字节偏移零开始预读。
        md_offset = 0;
        // 每轮读完一段再继续，直到内存副本覆盖整个日志缓冲区。
        while (md_offset < bs->dsk.journal_len)
        {
            // 为下一段日志数据申请独立读请求，队列已满时抛出异常。
            GET_SQE();
            // 直接读到内存副本的对应位置，长度取剩余字节数与单段容量的较小值。
            data->iov = (iovec){
                bs->buffer_area + md_offset,
                (size_t)(bs->dsk.journal_len - md_offset < bs->metadata_buf_size ? bs->dsk.journal_len - md_offset : bs->metadata_buf_size),
            };
            // 预读使用长期缓冲区，无需通知正文槽状态变化。
            data->callback = [this](ring_data_t *data) { handle_event(data, -1, "read buffer area"); };
            // 将缓冲区相对位置加到日志区基址，得到设备上的实际读取位置。
            io_uring_prep_readv(sqe, bs->dsk.journal_fd, &data->iov, 1, bs->dsk.journal_offset + md_offset);
            // 按本段实际请求长度推进游标，恢复执行时从下一段开始。
            md_offset += data->iov.iov_len;
            // 先登记这段尚未完成的预读，再提交给事件循环。
            submitted++;
            // 发出读取，让完成回调检查实际返回字节数。
            bs->ringloop->submit();
resume_3:
            // 上一段还在读取时暂停，不能把已推进的游标视为数据已经就绪。
            if (submitted > 0)
            {
                // 下次从本段的完成检查继续，避免重新从日志区开头读取。
                wait_state = 3;
                return 1;
            }
        }
    }
    printf("Reading blockstore heap metadata\n");
    // Skip superblock
    // 将遍历位置切换到元数据区，首块已作为超级块单独处理。
    md_offset = bs->dsk.meta_block_size;
    // 第一段正文紧接超级块，后续按每次实际传输长度递增。
    next_offset = md_offset;
    // Read the rest of the metadata
resume_4:
    // 还有正文且没有在途传输时才排下一段；全零只读盘连清空写入也跳过。
    if (next_offset < bs->dsk.meta_area_size && submitted == 0 && (!zero_on_init || !bs->readonly))
    {
        // Submit one read
        // 在两个槽中寻找空位，保留上一段已经完成但尚未解析的数据。
        for (int i = 0; i < 2; i++)
        {
            // 只有空闲槽的内存才可交给新请求覆盖。
            if (!bufs[i].state)
            {
                // 按槽号切分连续内存，保证新传输与旧段解析使用不同地址。
                bufs[i].buf = (uint8_t*)metadata_buffer + i*bs->metadata_buf_size;
                // 固定本段相对元数据区的起点，供设备寻址和完成后解析使用。
                bufs[i].offset = next_offset;
                // 末段按元数据区剩余长度截短，避免越过配置边界。
                bufs[i].size = bs->dsk.meta_area_size-next_offset > bs->metadata_buf_size
                    ? bs->metadata_buf_size : bs->dsk.meta_area_size-next_offset;
                // 读旧块与写空块都先占用槽，完成回调统一转成待消费状态。
                bufs[i].state = INIT_META_READING;
                // 登记一个在途正文操作，下次调度前须等它完成。
                submitted++;
                // 下一段紧接本段末尾，当前段的位置仍保留在槽中。
                next_offset += bufs[i].size;
                // 为选定的槽取得提交项，这条路径无槽可用时抛出异常。
                GET_SQE();
                // 限制单次字节数，使成功结果能用有符号的完成值表示。
                assert(bufs[i].size <= 0x7fffffff);
                // 只传输当前槽的有效区间，尾段不使用整个缓冲容量。
                data->iov = { bufs[i].buf, (size_t)bufs[i].size };
                // 已有元数据必须先读回，交给堆逐块验证和建立索引。
                if (!zero_on_init)
                {
                    // 按值捕获槽号，异步完成时仍能找到本次读入的数据。
                    data->callback = [this, i](ring_data_t *data) { handle_event(data, i, "read metadata"); };
                    // 从元数据设备基址加本段相对偏移处读取正文。
                    io_uring_prep_readv(sqe, bs->dsk.meta_fd, &data->iov, 1, bs->dsk.meta_offset + bufs[i].offset);
                }
                // 新盘可写时直接构造空堆块，不把正文残留内容当作有效条目。
                else
                {
                    // Fill metadata with empty block pattern
                    // 清空写入也要足额完成，回调据槽号通知主循环回收内存。
                    data->callback = [this, i](ring_data_t *data) { handle_event(data, i, "clear metadata"); };
                    // 清除本段所有旧字节，随后按块补上堆所需的空闲标记。
                    memset(bufs[i].buf, 0, bufs[i].size);
                    // 每个元数据块独立描述自己的空闲空间，逐块从块首填入。
                    for (uint64_t o = 0; o < bufs[i].size; o += bs->dsk.meta_block_size)
                        // 从块内偏移零写入整块剩余长度和空闲类型，供下次扫描识别。
                        bs->heap->fill_block_empty_space(bufs[i].buf + o, 0);
                    // 将整段合法空块写到正文对应位置，此时尚未发布新超级块。
                    io_uring_prep_writev(sqe, bs->dsk.meta_fd, &data->iov, 1, bs->dsk.meta_offset + bufs[i].offset);
                }
                // 先提交下一段传输，使其可与下面的上一段解析重叠。
                bs->ringloop->submit();
                // 每轮最多新增一个正文传输，另一个槽留给结果消费。
                break;
            }
        }
    }
    // 遍历两槽收取已经完成的段，仍在传输的槽保持不动。
    for (int i = 0; i < 2; i++)
    {
        // 只有公共回调确认足额完成后，才能读取槽内容或重新分配该槽。
        if (bufs[i].state == INIT_META_READ_DONE)
        {
            // Handle result
            // 新盘写出的空块没有条目需要装载，只回收槽位。
            if (!zero_on_init)
            {
                // 单独接收本段成功装入的条目数，避免覆盖此前累计值。
                uint64_t loaded = 0;
                // 扣除超级块后按堆内字节偏移解析，按配置决定能否跳过损坏记录。
                int r = bs->heap->load_blocks(bufs[i].offset-bs->dsk.meta_block_size, bufs[i].size, bufs[i].buf, bs->skip_corrupted_meta_entries, loaded);
                // 堆未能按当前容错策略读完整段时，不允许使用部分建立的索引。
                if (r != 0)
                    // 解析错误直接结束进程，不能进入正常请求处理阶段。
                    exit(1);
                // 只累计成功解析的条目，后续复查仍可能移除未完成写入。
                entries_loaded += loaded;
            }
            // 堆已复制需要保留的记录，槽内原始字节可供下一段覆盖。
            bufs[i].state = 0;
            // 通知事件循环槽位已有变化，可继续推进启动任务。
            bs->ringloop->wakeup();
        }
    }
    // 刚排入的正文传输尚未完成时，不能结束整堆加载。
    if (submitted > 0)
    {
        // 保存双槽处理位置，下轮先检查能否排入下一段。
        wait_state = 4;
        return 1;
    }
    // metadata read/clear finished
    // 按对象归并此前推迟插入的记录，完整建立版本链后再判断哪些写入需要复查。
    bs->heap->finish_load();
    printf("Metadata entries loaded: %ju, rechecking unfinished writes and garbage entries\n", entries_loaded);
    // asynchronous recheck
resume_6:
    // 默认下轮继续复查，堆发出结束通知时会将恢复点改为 7。
    wait_state = 6;
    // 让堆按配置深度检查未完成写入，内存中无法验证的区间通过回调请求读取。
    bs->heap->recheck_small_writes([this](bool is_data, uint64_t offset, uint64_t len, std::function<void(uint8_t*)> cb)
    {
        // 堆用零长度通知复查队列已空且没有在途校验，无需创建磁盘请求。
        if (!len)
        {
            // 下轮直接进入占用重建，避免再启动一轮已经结束的复查。
            wait_state = 7;
            // 即使所有校验都在内存中完成，也要安排主循环继续收尾。
            bs->ringloop->wakeup();
            // 结束通知没有数据回调，不能把它放入待读队列。
            return;
        }
        // 保存堆指定的区域、相对字节区间和校验回调，等待取得提交空间。
        recheck_ios.push_back(new blockstore_recheck_io_t(is_data, offset, len, std::move(cb)));
    }, bs->meta_write_recheck_parallelism);
    // 逐个准备堆已要求的读取，提交队列暂满时留下未排入的请求。
    while (recheck_ios.size())
    {
        // 先查看队尾请求，确认能安排读取后才从向量移除。
        blockstore_recheck_io_t* rc = recheck_ios.back();
        // 复查阶段允许暂时取不到提交项，保留请求供下一轮重试。
        sqe = bs->get_sqe();
        // 队列已满时停止本轮排队，当前请求仍由 recheck_ios 持有。
        if (!sqe)
            break;
        // 只有取得提交项且请求尚无缓冲时，才为这次读取占用内存。
        if (!rc->buf)
            // 按堆要求的字节数分配对齐缓冲，保留到数据校验结束。
            rc->buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, rc->len);
        // 取得本次读请求关联的回调记录，后续完成事件会带回它的结果。
        data = ((ring_data_t*)sqe->user_data);
        // 将该请求独有的内存区间交给设备读取。
        data->iov = (iovec){ rc->buf, rc->len };
        // 完成回调接管请求对象，负责向堆交付数据并释放两层分配。
        data->callback = [rc](ring_data_t *data)
        {
            // 此处只将负返回值判为读取失败，非负短读也会继续交给堆校验。
            if (data->res < 0)
            {
                fprintf(stderr, "Buffer area read failed at offset %ju: %d\n", rc->offset, data->res);
                // 无法取得复查数据时退出，不能把设备错误当作校验不符来回滚。
                exit(1);
            }
            // 堆同步消费读缓冲，校验对应记录并按需回滚、重新排队或通知结束。
            rc->cb(rc->buf);
            // 堆回调返回后不再使用本次原始数据，释放对齐内存。
            free(rc->buf);
            // 本次读取已完成，销毁保存区间和回调的请求对象。
            delete rc;
        };
        // 按来源选择数据或日志设备，并将相对偏移加到同一区域的设备基址上。
        io_uring_prep_readv(sqe, (rc->is_data ? bs->dsk.data_fd : bs->dsk.journal_fd), &data->iov, 1,
            (rc->is_data ? bs->dsk.data_offset : bs->dsk.journal_offset) + rc->offset);
        // 提交项和回调均已准备好，移出待排队列表，实际读取仍待完成。
        recheck_ios.pop_back();
    }
    // 本段仅准备读提交项，交回共享事件循环，下一轮按堆回调选定的状态继续。
    return 1;
resume_7:
    // 复查结束后验证对象链并重建数据块和缓冲区占用，成功后堆才确定恢复序号。
    if (bs->heap->finish_recheck() != 0)
    {
        // 占用或对象链校验出错时停止启动，避免按不完整的空闲信息分配空间。
        exit(1);
    }
    // 取走解析或复查期间登记的修改块号，堆同时清空内部记录集合。
    recheck_mod = bs->heap->get_recheck_modified_blocks();
    // 只读实例保留恢复后的内存视图，但不能把修正结果写回设备。
    if (bs->readonly)
    {
        // 丢弃本次启动的回写清单，使下面的整块写入循环自然跳过。
        recheck_mod.clear();
        printf("Actual metadata entries: %ju\n", bs->heap->get_live_entries());
    }
    else
    {
        printf("Actual metadata entries: %ju, clearing garbage in %zu metadata blocks\n", bs->heap->get_live_entries(), recheck_mod.size());
    }
    // 按修改清单逐块重建盘面内容，用成员下标保存跨轮次的回写位置。
    for (i = 0; i < recheck_mod.size(); i++)
    {
resume_8:
        // 达到并行上限或取不到提交项时都暂停，当前块尚未开始排队。
        if (wait_count >= bs->meta_write_recheck_parallelism || !(sqe = bs->get_sqe()))
        {
            // 先提交已经准备好的写入，让完成回调逐步腾出并行名额。
            bs->ringloop->submit();
            // 下次重查同一块的提交条件，不重新初始化循环下标。
            wait_state = 8;
            return 1;
        }
        // 清单中的块号从堆正文首块开始编号，不包含超级块。
        uint32_t block_num = recheck_mod[i];
        // 块号加一越过超级块，乘块字节数后加元数据区基址得到设备偏移。
        uint64_t block_offset = bs->dsk.meta_offset + (uint64_t)(block_num+1) * bs->dsk.meta_block_size;
        // 取得该块写入独有的传输向量和完成回调存放位置。
        data = ((ring_data_t*)sqe->user_data);
        // 每个并行写入单独持有一块对齐内存，避免后续序列化覆盖在途内容。
        uint8_t *buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, bs->dsk.meta_block_size);
        // 由堆重新排列当前块的条目并填好尾部空闲区，生成完整盘面映像。
        bs->heap->get_meta_block(block_num, buf);
        // 修正时覆盖整个元数据块，包括删除记录后留下的空间。
        data->iov = { buf, bs->dsk.meta_block_size };
        // 按值保存本块缓冲和设备偏移，允许不同块按任意完成顺序回收。
        data->callback = [this, buf, block_offset](ring_data_t *data)
        {
            // 收到完成事件就归还一个并行名额，随后单独判定写入是否成功。
            wait_count--;
            // 设备不再访问这份块映像，即使写入失败也先释放内存。
            free(buf);
            // 纠正写入必须覆盖整块，短写与负错误码都不能当作成功。
            if (data->res != bs->dsk.meta_block_size)
            {
                // 带上出错块的设备字节偏移抛出异常，阻止恢复流程宣布就绪。
                throw std::runtime_error(
                    "write metadata failed at offset " + std::to_string(block_offset) + ": " + strerror(-data->res)
                );
            }
        };
        // 将重建后的整块排到原元数据位置，等待本批统一提交。
        io_uring_prep_writev(sqe, bs->dsk.meta_fd, &data->iov, 1, block_offset);
        // 从排队开始占用并行名额，直到对应完成回调扣减。
        wait_count++;
    }
resume_9:
    // 清单已遍历完仍可能有未提交或未完成的写入，必须等计数归零。
    if (wait_count > 0)
    {
        // 发出尚未提交的尾批写入，已在途的请求继续等待回调。
        bs->ringloop->submit();
        // 再次调度时只检查剩余写入，不重复生成块映像。
        wait_state = 9;
        return 1;
    }
    // 正文处理和纠正写入均已结束，释放两个槽共用的临时内存。
    free(metadata_buffer);
    // 清除已释放的基址，后续同步和写头只使用块存储持有的超级块。
    metadata_buffer = NULL;
do_fsync:
    // 可写且启用元数据同步时执行屏障，即使复查没有产生修改块也会进入。
    if (!bs->dsk.disable_meta_fsync && !bs->readonly)
    {
        // 为元数据设备同步取得提交项，首次同步覆盖正文，写头后可再次进入。
        GET_SQE();
        // 请求数据同步，等待此前提交到元数据设备的内容完成持久化。
        io_uring_prep_fsync(sqe, bs->dsk.meta_fd, IORING_FSYNC_DATASYNC);
        // 同步针对整个文件描述符，没有单独的正文槽偏移。
        last_read_offset = 0;
        // 同步成功返回零，用零长度让公共回调按同一规则检查结果。
        data->iov = { 0 };
        // 同步完成只更新公共计数，失败则由公共回调抛出异常。
        data->callback = [this](ring_data_t *data) { handle_event(data, -1, "fsync metadata"); };
        // 将本次同步计入待完成操作，防止提前写头或返回成功。
        submitted++;
        // 提交同步请求，等待设备通过完成事件确认结果。
        bs->ringloop->submit();
    resume_5:
        // 同步回调尚未执行时必须继续等待，提交本身不代表同步完成。
        if (submitted > 0)
        {
            // 记住同步等待点，下一轮不重复发出同一次同步。
            wait_state = 5;
            return 1;
        }
    }
    // 仅可写新盘需要发布新头，先让空块正文完成写入及配置要求的同步。
    if (zero_on_init && !header_written && !bs->readonly)
    {
        // 单独申请写头提交项，目标是此前保留的首个元数据块。
        GET_SQE();
        // 此标记表示已经安排写头，防止写后同步返回时再次排队，完成仍看计数。
        header_written = true;
        // 写头从元数据区相对偏移零开始，失败时按该位置报告。
        last_read_offset = 0;
        // 将包含新头及其校验值的整个首块作为写入内容。
        data->iov = (struct iovec){ bs->meta_superblock, (size_t)bs->dsk.meta_block_size };
        // 写头不占正文槽，公共回调负责确认整块写成并唤醒主循环。
        data->callback = [this](ring_data_t *data) { handle_event(data, -1, "write metadata header"); };
        // 把新头写到元数据区基址，使下次启动能按堆格式识别这片正文。
        io_uring_prep_writev(sqe, bs->dsk.meta_fd, &data->iov, 1, bs->dsk.meta_offset);
        // 此时才提交新超级块，正文初始化失败时不会走到这里。
        bs->ringloop->submit();
        // 登记等待中的写头操作，收到完整写入结果前不能结束初始化。
        submitted++;
    resume_2:
        // 写头回调尚未完成时暂停，写后同步必须排在它之后。
        if (submitted > 0)
        {
            // 保存写头等待点，再次进入时直接检查这次写入的结果。
            wait_state = 2;
            return 1;
        }
        // 启用元数据同步时，先前的正文同步不覆盖刚写入的超级块。
        if (!bs->dsk.disable_meta_fsync)
        {
            // 再同步一次新头，完成后由已置位的写头标记阻止重复写入。
            goto do_fsync;
        }
    }
    printf("Loading finished. Data used: %ju / %ju bytes (%s / %s)\n",
        bs->heap->get_data_used_space(), bs->dsk.block_count * bs->dsk.data_block_size,
        format_size(bs->heap->get_data_used_space()).c_str(),
        format_size(bs->dsk.block_count * bs->dsk.data_block_size).c_str());
    // 通知块存储主循环可以销毁初始化器，继续可选的启动清理并设置就绪状态。
    return 0;
}
