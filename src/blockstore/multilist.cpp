// Variable-length O(1) disk space allocator
// Copyright (c) Vitaliy Filippov, 2025+
// License: VNPL-1.1 (see README.md for details)

#undef NDEBUG
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <set>
#include "multilist.h"

// 把整个缓冲区初始化为一个连续空闲段，后续按请求粒度数拆分。
multilist_alloc_t::multilist_alloc_t(uint32_t count, uint32_t maxn):
    count(count), maxn(maxn)
{
    // not-so-memory-efficient: 16 MB memory per 1 GB buffer space, but buffer spaces are small, so OK
    // 首尾要能分别记长且长度须能放入有符号字段，最大请求也不能超过总容量。
    assert(count > 1 && count < 0x80000000 && count >= maxn);
    // 每个粒度位置都留一个边界槽，初始为零的内部位置无需逐个标记。
    sizes.resize(count);
    // 段首的后继编码同时表示该段是否在空闲链中。
    nexts.resize(count); // nexts[i] = 0 -> area is used; nexts[i] = 1 -> no next; nexts[i] >= 2 -> next item
    // 前驱存位置加一，初始零值表示段前没有链表节点。
    prevs.resize(count);
    // 每种请求长度设置一个表头，达到或超过上限的长段共用最后一档。
    heads.resize(maxn); // heads[i] = 0 -> empty list; heads[i] >= 1 -> list head
    // 在第一个单元写入整段正长度，从段首即可算出右边界。
    sizes[0] = count;
    // 尾单元保存负长度，使右邻段释放时能够反向找到本段。
    sizes[count-1] = -count; // end
    // 初始空闲段没有后继，用 1 将链尾与已占用状态区分开。
    nexts[0] = 1;
    // 整段至少有 maxn 个单元，封顶档里填入位置零加一后的表头。
    heads[maxn-1] = 1;
#ifdef MULTILIST_TRACE
    print();
#endif
}

// 恢复占用时允许查询落在段内的任意位置，最终以所属段首的链状态为准。
bool multilist_alloc_t::is_free(uint32_t pos)
{
    // 查询位置必须落在分配器管理的粒度范围内。
    assert(pos < count);
    // 命中长段尾标记时，负长度已经给出了回到段首所需的距离。
    if (sizes[pos] < 0)
        // 尾位置也属于本段，因此回退长度减一格。
        pos += sizes[pos]+1;
    // 位于段内部时逐格向左找，遇到首个非零边界或位置零即停。
    while (pos > 0 && !sizes[pos])
        // 内部零槽自身没有有效的空闲链信息。
        pos--;
    // 段首后继非零即为空闲，链尾编码 1 也算空闲。
    return nexts[pos] > 0;
}

// 从足够容纳请求的最短长度档开始找候选，只查询而不摘链。
uint32_t multilist_alloc_t::find(uint32_t size)
{
    // 零长度写由上层跳过，不能用零计算长度减一的档号。
    assert(size > 0);
    // 封顶档只保证能满足不超过 maxn 的请求。
    assert(size <= maxn);
    // 逐档放宽可接受的段长，最后一档还容纳所有超长空闲段。
    for (uint32_t i = size-1; i < maxn; i++)
    {
        // 非零表头表示这一档至少有一段可供切分。
        if (heads[i])
        {
            // 解开表头的位置加一编码，返回零基粒度下标。
            return heads[i]-1;
        }
    }
    // 没有足够长的连续段，上层将此值转换为字节位置的失败标记。
    return UINT32_MAX;
}

void multilist_alloc_t::verify()
{
    std::set<uint32_t> reachable;
    for (int i = 0; i < maxn; i++)
    {
        uint32_t cur = heads[i];
        while (cur)
        {
            if (!nexts[cur-1])
            {
                fprintf(stderr, "ERROR: item %d from freelist %d is not free\n", cur-1, i);
                print();
                abort();
            }
            if (nexts[cur-1] >= count+2)
            {
                fprintf(stderr, "ERROR: next out of range at %d: %d\n", cur-1, nexts[cur-1]);
                print();
                abort();
            }
            if (!(i < maxn-1 ? sizes[cur-1] == i+1 : (sizes[cur-1] >= i+1)))
            {
                fprintf(stderr, "ERROR: item %d is in wrong freelist: expected size %d, but actual size is %d\n", cur-1, i+1, sizes[cur-1]);
                print();
                abort();
            }
            if (reachable.find(cur-1) != reachable.end())
            {
                fprintf(stderr, "ERROR: doubly-claimed item %d\n", cur-1);
                print();
                abort();
            }
            reachable.insert(cur-1);
            cur = nexts[cur-1]-1;
        }
    }
    for (int i = 0; i < count; )
    {
        if (sizes[i])
        {
            assert(i+sizes[i] <= count);
            if (sizes[i] > 1 && sizes[i+sizes[i]-1] != -sizes[i])
            {
                fprintf(stderr, "ERROR: start/end mismatch at %d: sizes[%d] should be %d, but is %d\n", i, i+sizes[i]-1, -sizes[i], sizes[i+sizes[i]-1]);
                print();
                abort();
            }
            for (int j = i+1; j < i+sizes[i]-1; j++)
            {
                if (sizes[j])
                {
                    fprintf(stderr, "ERROR: internal non-zero at %d: %d\n", j, sizes[j]);
                    print();
                    abort();
                }
            }
            if (nexts[i] && reachable.find(i) == reachable.end())
            {
                fprintf(stderr, "ERROR: %d is unreachable from heads\n", i);
                print();
                abort();
            }
            if (nexts[i] >= 2)
            {
                if (nexts[i] >= 2+count)
                {
                    fprintf(stderr, "ERROR: next out of range at %d: %d\n", i, nexts[i]);
                    print();
                    abort();
                }
                if (prevs[nexts[i]-2] != i+1)
                {
                    fprintf(stderr, "ERROR: prev[next] (%d) != this (%d) at %d", prevs[nexts[i]-2], i+1, i);
                    print();
                    abort();
                }
            }
            i += (sizes[i] > 1 ? sizes[i] : 1);
        }
        else
            i++;
    }
}

void multilist_alloc_t::print()
{
    printf("heads:");
    for (int i = 0; i < maxn; i++)
        if (heads[i])
            printf(" %u=%u", i, heads[i]);
    printf("\n");
    printf("sizes:");
    for (int i = 0; i < count; i++)
        if (sizes[i])
            printf(" %d=%d", i, sizes[i]);
    printf("\n");
    printf("prevs:");
    for (int i = 0; i < count; i++)
        if (prevs[i])
            printf(" %d=%d", i, prevs[i]);
    printf("\n");
    printf("nexts:");
    for (int i = 0; i < count; i++)
        if (nexts[i])
            printf(" %d=%d", i, nexts[i]);
    printf("\n");
    printf("items:");
    for (int i = 0; i < count; )
    {
        if (sizes[i])
        {
            printf(" %u=(s:%d,n:%u,p:%u)", i, sizes[i], nexts[i], prevs[i]);
            assert(i+sizes[i] <= count);
            i += (sizes[i] > 1 ? sizes[i] : 1);
        }
        else
            i++;
    }
    printf("\n");
}

// 从指定位置领用连续单元，既支持新写从段首取用，也支持恢复时从段内切出旧写。
bool multilist_alloc_t::use(uint32_t pos, uint32_t size)
{
    // 请求必须非空，且结束位置不能越过缓冲区。
    assert(pos+size <= count && size > 0);
    // 零值或负值说明起点在已有段的内部或末尾，需要保留左侧余段。
    if (sizes[pos] <= 0)
    {
        // 保留请求起点不动，另用 start 查找原空闲段首。
        uint32_t start = pos;
        // 请求恰从长段最后一格开始时可直接使用负长度。
        if (sizes[start] < 0)
            // 从包含在段内的末格回退到首格。
            start += sizes[start]+1;
        else
            // 起点在内部时跳过连续零槽，直到找到原段的长度字段。
            while (start > 0 && !sizes[start])
                // 逐格左移，不能把内部位置当成独立段摘链。
                start--;
        // 原段还要容纳起点之前的前缀，只比较请求长度会漏掉越过段尾的情况。
        if (sizes[start] < size+(pos-start))
            // 长度不足时尚未改动链表，调用者得到失败结果。
            return false;
        // 趁原始长度仍在，先从对应空闲档摘下整个段。
        use_full(start);
        // 保存原长，切分后仍需用它确定右侧余段的终点。
        uint32_t full = sizes[start];
        // 请求前一格成为左余段的尾部，记下该前缀的负长度。
        sizes[pos-1] = -pos+start;
        // 再写左余段首长，使仅剩一格时最终保留正值 1。
        sizes[start] = pos-start;
        // 重新按前缀长度挂回空闲链，供其他写使用。
        free(start);
        // 在请求的最后一格写入占用段尾标记。
        sizes[pos+size-1] = -size;
        // 最后写段首正长度，确保单格请求的首尾重合时仍能按首格释放。
        sizes[pos] = size;
        // 请求未延伸到原段末尾时才存在需要归还的右余段。
        if (pos+size < start+full)
        {
            // 原段末格仍是右边界，但其负长度须扣掉前缀和已占部分。
            sizes[start+full-1] = -(start+full-pos-size);
            // 请求结束后的第一格成为右余段首，并保存剩余单元数。
            sizes[pos+size] = start+full-pos-size;
            // 将后缀按新长度重新加入空闲索引。
            free(pos+size);
        }
    }
    else
    {
        // 请求已经从段首开始，直接比较整段长度即可判断是否放得下。
        if (sizes[pos] < size)
            // 段太短时原空闲链及边界全部保留。
            return false;
        // 整段先转为占用状态，恰好用尽时原首尾标记可直接沿用。
        use_full(pos);
        // 原段更长时，才需要从请求末端切出一个空闲后缀。
        if (sizes[pos] > size)
        {
            // 覆盖段首长度前保存原长，后面用它定位原段末格。
            uint32_t full = sizes[pos];
            // 给缩短后的占用段设置新的负长度尾标记。
            sizes[pos+size-1] = -size;
            // 段首改为实际请求长度，单格占用也以正长度表示。
            sizes[pos] = size;
            // 把原段尾标记改为剩余后缀的负长度。
            sizes[pos+full-1] = -full+size;
            // 在已占范围之后建立空闲后缀的新段首。
            sizes[pos+size] = full-size;
            // 后缀重新入档，下一次查找即可使用。
            free(pos+size);
        }
    }
#ifdef MULTILIST_TRACE
    print();
#endif
    // 请求段已脱离空闲链，所有非空余段均已重新登记。
    return true;
}

// 按原长度从空闲双向链中摘掉整段，保留边界供切分或邻段合并使用。
void multilist_alloc_t::use_full(uint32_t pos)
{
    // 摘链必须依据切分前的段长定位旧档。
    uint32_t prevsize = sizes[pos];
    // 此接口接收段首，段首应保存正长度。
    assert(prevsize > 0);
    // 后继为零表示段已占用，不能再次从空闲链摘除。
    assert(nexts[pos]);
    // 长段统一归入最后一档，其余段按长度减一定位。
    uint32_t pi = (prevsize < maxn ? prevsize : maxn)-1;
    // 当前段若是档首，除邻居指针外还要移动外部入口。
    if (heads[pi] == pos+1)
        // 后继编码减一转成表头编码，原链尾的 1 正好转为空表头 0。
        heads[pi] = nexts[pos]-1;
    // 非首节点有前驱，需要让前驱跨过当前段。
    if (prevs[pos])
        // 前驱位置按加一保存，其后继可直接沿用当前段的后继编码。
        nexts[prevs[pos]-1] = nexts[pos];
    // 只有编码至少为 2 才有实际后继节点要修复。
    if (nexts[pos] >= 2)
        // 后继位置按加二保存，解码后把反向链接改指原前驱。
        prevs[nexts[pos]-2] = prevs[pos];
    // 清掉旧前驱，防止再次入链时携带原档的关系。
    prevs[pos] = 0;
    // 以零后继标识该段已被领用或正等待重新切分。
    nexts[pos] = 0;
}

// 归还以 pos 开始的完整段，实际长度从段首边界读取。
void multilist_alloc_t::free(uint32_t pos)
{
    // 先合并可相接的空闲邻段，再按合并后的长度登记一次。
    do_free(pos);
#ifdef MULTILIST_TRACE
    print();
#endif
}

// 由物理首尾标记寻找左右邻段，由空闲链状态判断能否连成更长的连续空间。
void multilist_alloc_t::do_free(uint32_t pos)
{
    // 已经在空闲链中的段不能重复归还。
    assert(!nexts[pos]);
    // 以原占用段长度为起点，依次累加可以合并的左右邻段。
    uint32_t size = sizes[pos];
    // 释放位置应是带正长度的段首，不能从内部或尾部开始释放。
    assert(size > 0);
    // merge with previous?
    // 有左邻时从其尾标记反推段首，单格左邻需特判为退一格，再检查是否空闲。
    if (pos > 0 && nexts[pos+(sizes[pos-1] == 1 ? -1 : sizes[pos-1])] > 0)
    {
        // 合法左邻的末格要么为负长度，要么是首尾合一的单格标记。
        assert(sizes[pos-1] < 0 || sizes[pos-1] == 1);
        // 将两种尾标记统一换算成左邻实际占用的单元数。
        uint32_t prevsize = sizes[pos-1] < 0 ? -sizes[pos-1] : 1;
        // 原左邻的档位即将失效，先按它的旧长度摘链。
        use_full(pos-prevsize);
        // 当前段首即将成为合并段内部，清除旧正长度。
        sizes[pos] = 0;
        // 同时清除左邻的旧尾标记，避免段内查询误认边界。
        sizes[pos-1] = 0;
        // 合并长度增加左邻的完整跨度。
        size += prevsize;
        // 新段首移到左邻起点，右边界保持不变。
        pos -= prevsize;
        // 右端保存扩展后的负长度，方便将来从右侧反查。
        sizes[pos+size-1] = -size;
        // 在新起点登记合并后的正长度。
        sizes[pos] = size;
    }
    // merge with next?
    // 右边界尚未到达缓冲区末尾且下一段挂在空闲链上时继续合并。
    if (pos+size < count && nexts[pos+size] >= 1)
    {
        // 当前段结束位置正是右邻段首，可直接读出右邻长度。
        uint32_t nextsize = sizes[pos+size];
        // 在覆盖右邻边界前先将它从原长度档移除。
        use_full(pos+size);
        // 右邻原段首现在落在合并段内部。
        sizes[pos+size] = 0;
        // 原右边界也变成内部位置，不能继续保留尾标记。
        sizes[pos+size-1] = 0;
        // 向右扩展整个邻段，当前起点不再移动。
        size += nextsize;
        // 在扩展后的末格记录最终负长度。
        sizes[pos+size-1] = -size;
        // 更新合并段首长，使下一次切分能利用全部连续空间。
        sizes[pos] = size;
    }
    // 两侧合并结束后按最终长度选档，超过请求上限的段仍进封顶档。
    uint32_t ni = (size < maxn ? size : maxn)-1;
    // 将旧表头编码加一转为后继编码，空档会得到链尾标记 1。
    nexts[pos] = heads[ni]+1;
    // 归还段将成为新表头，因此没有前驱。
    prevs[pos] = 0;
    // 旧档非空时还需修复旧首节点的反向链接。
    if (heads[ni])
        // 旧表头和新前驱均使用位置加一的编码。
        prevs[heads[ni]-1] = pos+1;
    // 最后发布合并段为档首，下次查找可以直接取得它。
    heads[ni] = pos+1;
}

// 元数据块按可用程度分档，初始化时把所有块按编号串入同一档。
multilist_index_t::multilist_index_t(uint32_t count, uint32_t max_used, uint32_t init_used):
    count(count), max_used(max_used)
{
    // 初始档必须是有效下标，堆为尚未加载记录的空块传入档位 2。
    assert(init_used < max_used);
    // 对每个块保存同档后继，最大无符号值表示链尾。
    nexts.resize(count, UINT32_MAX);
    // 同档前驱用于已知块号时直接摘链，无需从表头搜索。
    prevs.resize(count, UINT32_MAX);
    // 各档暂为空，使用独立哨兵以保留合法块号零。
    heads.resize(max_used, UINT32_MAX);
    // 逐对连接相邻块，最后一个块没有更大的同档后继。
    for (size_t i = 0; i < count-1; i++)
    {
        // 初始查找沿递增块号向后遍历。
        nexts[i] = i+1;
        // 同时建立反向链接，以便后续将任意块迁出初始档。
        prevs[i+1] = i;
    }
    // 第零块是初始链首，没有前驱。
    prevs[0] = UINT32_MAX;
    // 最后一个块的后继明确标为终止哨兵。
    nexts[count-1] = UINT32_MAX;
    // 只有初始档拥有节点，入口直接保存零基块号。
    heads[init_used] = 0;
}

// 只取指定档的首块，是否继续尝试其他档由堆的选块策略决定。
uint32_t multilist_index_t::find(uint32_t wanted_used)
{
    // 档位是表头数组下标，必须小于建索引时给出的档数。
    assert(wanted_used < max_used);
    // 原样返回块号或空档标记 UINT32_MAX，不改变块的归属。
    return heads[wanted_used];
}

// 选近满块时沿同一档逐个检查剩余字节是否够放本次记录。
uint32_t multilist_index_t::next(uint32_t pos)
{
    // 返回下一块的零基编号，到达链尾时返回 UINT32_MAX。
    return nexts[pos];
}

// 堆在修改块状态前后分别计算档位，这里只负责将已知块号移到新档。
void multilist_index_t::change(uint32_t pos, uint32_t old_used, uint32_t new_used)
{
    // 字节数变化未跨过档位边界时无需重排链表。
    if (new_used == old_used)
        // 保留当前节点在该档中的遍历顺序。
        return;
    // 迁移双方都必须落在索引创建时分配的档位范围内。
    assert(old_used < max_used && new_used < max_used);
    // 当前块前方还有节点时，先接通旧链的正向链接。
    if (prevs[pos] != UINT32_MAX)
        // 原前驱直接指向原后继，移走链尾时也会正确继承终止标记。
        nexts[prevs[pos]] = nexts[pos];
    // 当前块后方还有节点时，需要同步接通反向链接。
    if (nexts[pos] != UINT32_MAX)
        // 原后继继承原前驱，移走链首时新首节点便没有前驱。
        prevs[nexts[pos]] = prevs[pos];
    // 迁出的是旧档首块时，外部查找入口也必须跟着移动。
    if (heads[old_used] == pos)
        // 唯一节点迁出后其后继哨兵自然把旧档置空。
        heads[old_used] = nexts[pos];
    // 当前块即将插到新档最前方，清除它原来的前驱。
    prevs[pos] = UINT32_MAX;
    // 新档已有首块时才需要建立从旧首块返回当前块的链接。
    if (heads[new_used] != UINT32_MAX)
        // 让原首块把迁入块记作自己的新前驱。
        prevs[heads[new_used]] = pos;
    // 迁入块的后继接到新档原表头，空档时直接成为链尾。
    nexts[pos] = heads[new_used];
    // 发布新的档首，后续按档查询即可选到迁入块。
    heads[new_used] = pos;
}

void multilist_index_t::print()
{
    printf("heads:");
    for (int i = 0; i < max_used; i++)
        if (heads[i] != UINT32_MAX)
            printf(" %u=%u", i, heads[i]);
    printf("\n");
    printf("prevs:");
    for (int i = 0; i < count; i++)
        if (prevs[i] != UINT32_MAX)
            printf(" %d=%d", i, prevs[i]);
    printf("\n");
    printf("nexts:");
    for (int i = 0; i < count; i++)
        if (nexts[i] != UINT32_MAX)
            printf(" %d=%d", i, nexts[i]);
    printf("\n");
}
