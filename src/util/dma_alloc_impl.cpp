// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// Simple & stupid freelist memory allocator (allocates buffers within regions)

#undef NDEBUG
#include <assert.h>
#include <stdio.h>
#include <errno.h>
#include <unistd.h>
#include <sys/mman.h>
#include "dma_alloc_impl.h"
#include "malloc_or_die.h"

#define HUGEPAGE_SIZE (2UL << 20)

// 确定区域扩容粒度、闲置额度和切分边界，实际内存留到首次申请时分配。
dma_allocator_t::dma_allocator_t(size_t region_size, size_t max_unused, size_t alignment)
{
    // 用系统报告的每页字节数确定区域首址和长度的对齐边界。
    this->page_size = (size_t)sysconf(_SC_PAGESIZE);
    // 非零对齐值必须是二次幂且不超过一页，后续才能用位掩码取整。
    if ((alignment & (alignment - 1)) || alignment > this->page_size)
    {
        fprintf(stderr, "DMA allocator alignment must be a power of 2 and not exceed page_size");
        // 不接受无法满足切分要求的配置，直接中止构造。
        abort();
    }
    // 未给出区域粒度时按 1 MiB 扩容。
    this->region_size = region_size ? region_size : 1048576;
    // 零值选择默认的 500 MiB 闲置额度，调用方可传入更小的非零预算。
    this->max_unused = max_unused ? max_unused : 500*1048576;
    // 零值在成员中按 8 字节保存，RDMA 后端显式传 1 允许按字节切分。
    this->alignment = alignment ? alignment : 8;
    // 整区边界至少要满足页对齐，即使片段只要求按字节对齐。
    size_t region_align = (alignment < page_size ? page_size : alignment);
    // 向上补齐区域粒度，使按其倍数扩出的区域也包含整数页。
    this->region_size = ((this->region_size + region_align-1) / region_align) * region_align;
    // 粒度须为 2 MiB 的整数倍且大页能整分为对齐单元，第二次求余使用原始参数，不能为零。
    this->try_hugepages = !(this->region_size % HUGEPAGE_SIZE) && !(HUGEPAGE_SIZE % alignment);
}

// 回收一个已完全闲置的注册区域，先撤销设备注册再释放底层内存。
void dma_allocator_t::destroy_region(dma_region_t *rgn)
{
    // 该区域即将退出缓存，从整区闲置总量中扣掉全部字节。
    freebuffers -= rgn->len;
    // 把原始注册范围和共享句柄交回后端，此时区域地址仍有效。
    dereg_mr(rgn->buf, rgn->len, rgn->handle);
    // 按最初取得内存的方式选择配对的释放接口。
    if (rgn->mapped)
        // 大页映射必须按整区地址和长度解除。
        munmap(rgn->buf, rgn->len);
    else
        // 页对齐堆内存交给全局 free，避免再次进入片段归还逻辑。
        ::free(rgn->buf);
    // 先从区域集合移除指针，避免集合继续引用即将删除的描述。
    regions.erase(rgn);
    // 底层内存已经释放，最后销毁单独分配的区域描述。
    delete rgn;
}

// 从最大空闲片段开始尝试释放整区，普通回收和析构清理共用这条路径。
void dma_allocator_t::free_unused_buffers(size_t max_unused, bool force)
{
    // 空闲集合按长度升序排列，从尾后位置准备反向遍历。
    auto free_it = freelist.end();
    // 集合为空时没有可检查的空闲项，仍在使用的区域由析构断言检查。
    if (free_it == freelist.begin())
        return;
    // 退到实际存在的最大空闲项，优先尝试一次释放更多字节。
    free_it--;
    // 每轮检查一个候选项，成功回收后才用剩余闲置字节数判断是否继续。
    do
    {
        // 用空闲项首址取回所属区域，才能比较片段长度与整区长度。
        auto frag_it = frags.find(free_it->buf);
        // 空闲集合中的每个地址都应当有对应的片段记录。
        assert(frag_it != frags.end());
        // 片段没有覆盖整区时，注销共享句柄会影响区内其他片段。
        if (frag_it->second.len != frag_it->second.rgn->len)
        {
            // 析构清理要求调用方已经归还所有片段。
            if (force)
            {
                fprintf(stderr, "BUG: Attempt to destroy DMA allocator while buffers are not freed yet\n");
                // 强制清理发现区域仍被拆分，立即暴露未归还的缓冲区。
                abort();
            }
            // 普通回收到此停止，不会跳过当前片段继续寻找更小的整区。
            break;
        }
        // 当前空闲片段覆盖整个区域，可以扣减闲置计数并注销释放。
        destroy_region(frag_it->second.rgn);
        // 区域描述已销毁，移除指向它的地址索引项。
        frags.erase(frag_it);
        // 到达首项后不能再向前移动迭代器。
        if (free_it == freelist.begin())
        {
            // 删除最后一个候选项并结束扫描。
            freelist.erase(free_it);
            break;
        }
        // 保留前一项作为下轮候选，再删除本轮已经释放的空闲项。
        freelist.erase(free_it--);
    // 剩余整区闲置字节数已降到额度以内时保留其余缓存。
    } while (freebuffers > max_unused);
}

// 派生类完成设备注销后，核对整区计数和三个索引是否都已清空。
dma_allocator_t::~dma_allocator_t()
{
    // 已释放的整区不能继续计入闲置额度。
    assert(!freebuffers);
    // 即使某个区域没有空闲片段，也不能带着它结束析构。
    assert(!regions.size());
    // 确认地址索引中没有残留的在用或空闲片段。
    assert(!frags.size());
    // 确认按长度查找的空闲集合也已清空。
    assert(!freelist.size());
}

// 为一次收发分配连续片段，按需返回可供设备访问的区域句柄和偏移。
void *dma_allocator_t::alloc(size_t size, void **handle, size_t *offset)
{
    // 按原始请求字节数查找能容纳它的最小空闲项，同长度项从低地址开始选。
    auto it = freelist.lower_bound((dma_free_t){ .len = size });
    // 将实际占用长度向上对齐，使从片段尾部切出的新首址仍满足对齐要求。
    size = (size + alignment - 1) & ~(alignment - 1);
    // 没有单个空闲片段能容纳请求时才扩充注册内存池。
    if (it == freelist.end())
    {
        // round size up to region_size
        // 大请求一次取得足够多个区域粒度，仍由一个注册句柄覆盖。
        size_t alloc_size = ((size + region_size - 1) / region_size) * region_size;
        // 单独保存区域元数据，后续切分出的片段都引用它。
        dma_region_t *r = new dma_region_t;
        // 只有构造时确认粒度满足大页条件，才尝试大页分配。
        if (try_hugepages)
        {
            // 申请可读写的私有匿名大页映射，并请求内核预填充页表。
            r->buf = mmap(NULL, alloc_size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_POPULATE | MAP_HUGETLB, -1, 0);
            // 仅在映射成功时记录来源，失败后仍可改用普通堆内存。
            if (r->buf != MAP_FAILED)
                // 回收这个区域时需要调用 munmap。
                r->mapped = true;
        }
        // 未启用大页或本次映射失败时，都走普通页对齐分配路径。
        if (!try_hugepages || r->buf == MAP_FAILED)
            // 以系统页大小对齐整区首址，堆分配失败会直接退出进程。
            r->buf = memalign_or_die(page_size, alloc_size);
        // 保存整区实际长度，后续注册和释放都使用这个范围。
        r->len = alloc_size;
        // 在切分前一次注册整个区域，后续复用片段无需逐次注册。
        r->handle = reg_mr(r->buf, r->len);
        // 注册完成后将区域纳入分配器的持有集合。
        regions.insert(r);
        // 新区域最初只有一个覆盖全部字节的空闲片段。
        frags[r->buf] = (dma_frag_t){ .rgn = r, .len = alloc_size, .is_free = true };
        // 把整区加入容量索引，并直接选中它供本次请求切分。
        it = freelist.insert((dma_free_t){ .len = alloc_size, .buf = r->buf }).first;
        // 暂按完全空闲的区域入账，下面统一扣除被选中整区的额度。
        freebuffers += alloc_size;
    }
    // 在删除空闲项之前保存其首址，切分时它仍是剩余前缀的起点。
    void *ptr = it->buf;
    // 取得地址索引中的实际片段，后续直接更新其长度或占用状态。
    auto & frag = frags.at(ptr);
    // 旧长度对应的空闲项不再可选，切分后只重新登记剩余部分。
    freelist.erase(it);
    // 核实选中的记录仍空闲，并能容纳向上对齐后的实际长度。
    assert(frag.len >= size && frag.is_free);
    // 从完整空闲区域首次切出片段时，整个区域便失去立即回收的条件。
    if (frag.len == frag.rgn->len)
    {
        // 扣除区域全部字节，即使这次只占用很小一段。
        freebuffers -= frag.rgn->len;
    }
    // 长度恰好匹配时保留原首址和片段记录，无需再拆分。
    if (frag.len == size)
    {
        // 将完整片段交给调用方，归还前不能再被选用。
        frag.is_free = false;
    }
    // 有剩余空间时保留低地址前缀，把高地址尾段交给调用方。
    else
    {
        // 以原首址和缩短后的长度重新登记空闲前缀。
        freelist.insert((dma_free_t){ .len = frag.len-size, .buf = ptr });
        // 同步缩短地址索引中的原片段，使它止于新片段的起点。
        frag.len -= size;
        // 跨过剩余前缀的字节数，得到实际返回的尾段首址。
        ptr = (uint8_t*)ptr + frag.len;
        // 新片段独立记录为在用，继续共享原区域的注册信息。
        frags[ptr] = (dma_frag_t){ .rgn = frag.rgn, .len = size, .is_free = false };
    }
    // 需要立即填写设备收发描述符的调用方可同时索取句柄。
    if (handle)
    {
        // 返回整区注册句柄，RDMA 调用方从中取得本地访问键 lkey。
        *handle = frag.rgn->handle;
    }
    // 仅在调用方提供输出位置时计算区域内偏移。
    if (offset)
    {
        // 用最终片段首址减去区域基址，得到以字节计的偏移。
        *offset = ((uint8_t*)ptr - (uint8_t*)frag.rgn->buf);
    }
    // 返回的首址也是后续归还时用于精确查找片段的键。
    return ptr;
}

// 归还调用方已用完的片段，尽量把同一区域内的连续空闲空间合起来。
void dma_allocator_t::free(void *buf)
{
    // 归还必须提供片段首址，不能像查询句柄那样传入片段内部地址。
    auto frag_it = frags.find(buf);
    // 找不到首址可能是原记录已被合并或释放，这里没有另查已存在记录的空闲标志。
    if (frag_it == frags.end())
    {
        fprintf(stderr, "BUG: Attempt to double-free DMA buffer fragment 0x%jx\n", (size_t)buf);
        // 无法确定所属区域时保留现有索引和闲置计数，停止本次归还。
        return;
    }
    // 从当前记录向两边寻找地址相邻的候选片段。
    auto prev_it = frag_it, next_it = frag_it;
    // 若当前片段已在首位，就让前驱停在原位表示没有左邻。
    if (frag_it != frags.begin())
        prev_it--;
    // 当前片段位于末尾时，后继会落在尾后位置。
    next_it++;
    // 左邻必须存在、空闲、属于同一注册区域，且末端恰好接到本片段首址。
    bool merge_back = prev_it != frag_it &&
        prev_it->second.is_free &&
        prev_it->second.rgn == frag_it->second.rgn &&
        (uint8_t*)prev_it->first+prev_it->second.len == frag_it->first;
    // 右邻也须空闲且同区，并从本片段结束后的第一个字节开始。
    bool merge_next = next_it != frags.end() &&
        next_it->second.is_free &&
        next_it->second.rgn == frag_it->second.rgn &&
        next_it->first == (uint8_t*)frag_it->first+frag_it->second.len;
    // 两侧都能合并时，以左邻首址作为三段合并后的起点。
    if (merge_back && merge_next)
    {
        // 地址索引中的左邻扩大到三段总长，此分支未把空闲集合中的左邻旧长度键换成新键。
        prev_it->second.len += frag_it->second.len + next_it->second.len;
        // 右邻已并入左邻，撤下它原先独立的空闲项。
        freelist.erase((dma_free_t){ .len = next_it->second.len, .buf = next_it->first });
        // 右邻首址现在落在合并片段内部，删除其地址记录。
        frags.erase(next_it);
        // 本次归还的首址也不再是独立片段的起点。
        frags.erase(frag_it);
        // 后续用保留下来的左邻检查是否已经合回整区。
        frag_it = prev_it;
    }
    // 只有左邻可合并时，原左邻的首址保持不变。
    else if (merge_back)
    {
        // 长度属于集合排序键，先按旧长度移除左邻的空闲项。
        freelist.erase((dma_free_t){ .len = prev_it->second.len, .buf = prev_it->first });
        // 将左邻的覆盖范围延长到本次归还片段的末端。
        prev_it->second.len += frag_it->second.len;
        // 合并后只保留低地址处的片段记录。
        frags.erase(frag_it);
        // 以合并后的新容量重新加入空闲集合，供更大的请求查找。
        freelist.insert((dma_free_t){ .len = prev_it->second.len, .buf = prev_it->first });
        // 当前记录已删除，整区检查改用左邻记录。
        frag_it = prev_it;
    }
    // 只有右邻可合并时，以本次归还的首址保留合并结果。
    else if (merge_next)
    {
        // 当前片段从在用转为空闲，成为合并后可分配的片段。
        frag_it->second.is_free = true;
        // 把右邻的全部字节并入当前片段。
        frag_it->second.len += next_it->second.len;
        // 撤下右邻的旧空闲项，避免同一段空间被再次选中。
        freelist.erase((dma_free_t){ .len = next_it->second.len, .buf = next_it->first });
        // 右邻首址已落入合并范围，删除独立地址记录。
        frags.erase(next_it);
        // 用当前首址和两段总长登记合并后的空闲空间。
        freelist.insert((dma_free_t){ .len = frag_it->second.len, .buf = frag_it->first });
    }
    // 两边都不能合并时，保留当前片段原有的首址和长度。
    else
    {
        // 标记为空闲，使后续归还相邻片段时可以与它合并。
        frag_it->second.is_free = true;
        // 将这块独立空间加入按长度查找的候选集合。
        freelist.insert((dma_free_t){ .len = frag_it->second.len, .buf = frag_it->first });
    }
    // 合并结果最多覆盖所属区域，长度越界说明片段记录已不一致。
    assert(frag_it->second.len <= frag_it->second.rgn->len);
    // 只有空闲片段覆盖整个注册区域，才可将其计入可回收容量。
    if (frag_it->second.len == frag_it->second.rgn->len)
    {
        // The whole buffer is freed
        // 整区重新闲置，一次计入全部区域字节。
        freebuffers += frag_it->second.rgn->len;
        // 恰好达到额度仍保留注册，只有严格超过额度才尝试回收。
        if (freebuffers > max_unused)
        {
            // 普通回收允许遇到部分闲置的区域时停止，剩余整区可留待复用。
            free_unused_buffers(max_unused, false);
        }
    }
}

// 根据收发向量中的任意区内地址查找共享注册句柄。
void* dma_allocator_t::get_handle(void *buf, size_t *offset)
{
    // 找到首址严格大于查询地址的第一项，它的前驱才可能覆盖该地址。
    auto frag_it = frags.upper_bound(buf);
    // 空索引或查询地址小于最小首址时不存在候选前驱。
    if (frag_it != frags.begin())
    {
        // 回到首址不超过查询地址的最后一个片段。
        frag_it--;
        // 片段右端不包含在内，这里只检查地址覆盖范围，不检查片段是否在用。
        if ((uint8_t*)frag_it->first + frag_it->second.len > buf)
        {
            // 调用方只需要注册句柄时可省略偏移输出。
            if (offset)
                // 从区域首址计算到查询地址的字节数，包含片段内部的偏移。
                *offset = (uint8_t*)buf - (uint8_t*)frag_it->second.rgn->buf;
            // 返回覆盖该地址的整区句柄，供调用方取得本地访问键。
            return frag_it->second.rgn->handle;
        }
    }
    fprintf(stderr, "BUG: Attempt to use an unknown DMA allocator buffer fragment 0x%zx\n", (size_t)buf);
    // 找不到覆盖该地址的片段，终止进程以免继续使用无效的注册信息。
    abort();
}
