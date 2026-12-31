// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#undef NDEBUG
#include <assert.h>
#include <stdexcept>
#include <string.h>
extern "C" {
#include <reed_sol.h>
#include <jerasure.h>
#ifdef WITH_ISAL
#include <isa-l/erasure_code.h>
#endif
}
#include <map>
#include "allocator.h"
#include "xor.h"
#include "osd_rmw.h"
#include "malloc_or_die.h"

#define OSD_JERASURE_W 8

// 将恢复另一个角色所需的范围并入本角色，保留已有的数据读需求。
static inline void extend_read(uint32_t start, uint32_t end, osd_rmw_stripe_t & stripe)
{
    // 仅需位图时不能把特殊终点当成实际的数据长度。
    if (end == UINT32_MAX)
    {
        // UINT32_MAX means that the stripe only needs bitmap
        // 已安排的数据读取会同时带回位图，无需覆盖原有范围。
        if (!stripe.read_end)
        {
            // 以零起点和特殊终点表示只获取元数据的读计划。
            stripe.read_start = 0;
            stripe.read_end = UINT32_MAX;
        }
    }
    // 新增的数据需求可以把原来的纯位图读升级为普通读。
    else if (stripe.read_end == UINT32_MAX)
    {
        // 空需求不能取消此前已要求读取的位图。
        if (end > 0)
        {
            // 直接采用真实字节范围，避免把哨兵参与后续长度运算。
            stripe.read_start = start;
            stripe.read_end = end;
        }
    }
    // 首次安排普通读时，以本次需求初始化两端。
    else if (stripe.read_end == 0)
    {
        stripe.read_start = start;
        stripe.read_end = end;
    }
    else
    {
        // 多次恢复共用一个读区，右端扩展到最远的所需字节之后。
        if (stripe.read_end < end)
            stripe.read_end = end;
        // 左端取最早起点，使各恢复请求都能按偏移访问同一缓冲区。
        if (stripe.read_start > start)
            stripe.read_start = start;
    }
}

// 从校验所需范围扣除可直接取自请求体的边缘，剩余旧数据按连续区间读取。
static inline void cover_read(uint32_t start, uint32_t end, osd_rmw_stripe_t & stripe)
{
    // Subtract <to> write request from <from> request
    // 所需范围完全被新数据覆盖时，不必为计算校验读取旧数据。
    if (start >= stripe.req_start &&
        end <= stripe.req_end)
    {
        return;
    }
    // 新写覆盖所需范围的右端时，只保留写入起点之前的旧数据。
    if (start <= stripe.req_start &&
        end >= stripe.req_start &&
        end <= stripe.req_end)
    {
        end = stripe.req_start;
    }
    // 新写覆盖左端时，从请求终点之后继续读取旧数据。
    else if (start >= stripe.req_start &&
        start <= stripe.req_end &&
        end >= stripe.req_end)
    {
        start = stripe.req_end;
    }
    // 新写位于中间时两侧都需要旧数据，首次规划仍保留一个连续读区。
    if (stripe.read_end == 0)
    {
        stripe.read_start = start;
        stripe.read_end = end;
    }
    else
    {
        // 合并此前已有的读需求，不能截掉其右侧所需内容。
        if (stripe.read_end < end)
            stripe.read_end = end;
        // 取两个区间较早的起点作为读缓冲区的偏移基准。
        if (stripe.read_start > start)
            stripe.read_start = start;
    }
}

// 按数据块边界拆分对象内请求，生成每个命中角色的局部字节范围。
void split_stripes(uint64_t pg_minsize, uint32_t bs_block_size, uint32_t start, uint32_t end, osd_rmw_stripe_t *stripes)
{
    // 此处 end 仍是调用者传入的长度，零长请求无需选择任何数据片段。
    if (end == 0)
    {
        // Zero length request - offset doesn't matter
        return;
    }
    // 把长度转换成对象内的排他终点，后续按半开区间求交。
    end = start+end;
    // 只遍历数据角色，校验角色的写入范围由读改写计划另行确定。
    for (int role = 0; role < pg_minsize; role++)
    {
        // 两个区间仅在边界相接时没有共同字节，保留该角色原来的零值。
        if (start < (1+role)*bs_block_size && end > role*bs_block_size)
        {
            // 请求从前一块延伸过来时，本块从偏移零开始取数据。
            stripes[role].req_start = start < role*bs_block_size ? 0 : start-role*bs_block_size;
            // 跨过块尾的请求在本角色截断，后续字节由下一角色承接。
            stripes[role].req_end = end > (role+1)*bs_block_size ? bs_block_size : end-role*bs_block_size;
        }
    }
}

// 利用单校验条带全部角色异或为零的关系，恢复所需的缺片及位图。
void reconstruct_stripes_xor(osd_rmw_stripe_t *stripes, int pg_size, uint32_t bitmap_size)
{
    // 同时检查数据和校验位置，巡检重算也可能把校验位置标为缺失。
    for (int role = 0; role < pg_size; role++)
    {
        // 未安排读取的缺片无需恢复，也没有对应的数据输出空间。
        if (stripes[role].read_end != 0 && stripes[role].missing)
        {
            // Reconstruct missing stripe (XOR k+1)
            // 用 -2 表示尚无输入，非负值保存首个来源，-1 表示已有累积结果。
            int prev = -2;
            // 其余角色依次参与异或，调用方须先准备好覆盖目标范围的输入。
            for (int other = 0; other < pg_size; other++)
            {
                // 目标缓冲区尚未恢复，不能把它当作原始输入。
                if (other != role)
                {
                    // 先记住首个来源，等第二个来源到达后直接写出两者的异或值。
                    if (prev == -2)
                    {
                        prev = other;
                    }
                    // 首次合并无须预先清零或复制整个目标区。
                    else if (prev >= 0)
                    {
                        // 纯位图恢复没有数据缓冲区，必须跳过字节区间计算。
                        if (stripes[role].read_end != UINT32_MAX)
                        {
                            // 两个来源都必须从目标起点或更早位置开始，才能按差值寻址。
                            assert(stripes[role].read_start >= stripes[prev].read_start &&
                                stripes[role].read_start >= stripes[other].read_start);
                            // 分别扣除来源读区起点，把相同块内偏移的字节异或到缺片。
                            memxor(
                                (uint8_t*)stripes[prev].read_buf + (stripes[role].read_start - stripes[prev].read_start),
                                (uint8_t*)stripes[other].read_buf + (stripes[role].read_start - stripes[other].read_start),
                                stripes[role].read_buf, stripes[role].read_end - stripes[role].read_start
                            );
                        }
                        // 位图始终按整份长度参与恢复，不受局部数据范围限制。
                        memxor(stripes[prev].bmp_buf, stripes[other].bmp_buf, stripes[role].bmp_buf, bitmap_size);
                        // 后续来源改为与目标中已有的结果原地合并。
                        prev = -1;
                    }
                    else
                    {
                        // 追加来源时同样区分数据恢复和仅恢复位图两种需求。
                        if (stripes[role].read_end != UINT32_MAX)
                        {
                            // 防止来源起点晚于恢复起点而造成无符号偏移回绕。
                            assert(stripes[role].read_start >= stripes[other].read_start);
                            // 将本来源中对应的旧数据加入已经计算出的部分异或值。
                            memxor(
                                stripes[role].read_buf,
                                (uint8_t*)stripes[other].read_buf + (stripes[role].read_start - stripes[other].read_start),
                                stripes[role].read_buf, stripes[role].read_end - stripes[role].read_start
                            );
                        }
                        // 每个剩余角色的位图也必须恰好加入一次。
                        memxor(stripes[role].bmp_buf, stripes[other].bmp_buf, stripes[role].bmp_buf, bitmap_size);
                    }
                }
            }
        }
    }
}

// 用各角色的参与状态区分同一编码规格下可复用的解码矩阵。
struct reed_sol_erased_t
{
    // 按角色保存可读、待恢复或未参与的状态，缓存键指向表尾的持久副本。
    int *data;
    // 状态数组的元素个数等于该编码规格的总角色数。
    int size;
};

// 按角色状态逐项排序，使内容相同但地址不同的数组能命中同一缓存项。
inline bool operator < (const reed_sol_erased_t &a, const reed_sol_erased_t &b)
{
    // 同一规格的键长度相同，首个不同角色即可决定顺序。
    for (int i = 0; i < a.size && i < b.size; i++)
    {
        // 较小的状态值使当前键排在另一组读计划之前。
        if (a.data[i] < b.data[i])
            return true;
        // 首个差异已经决定逆序，无须继续检查后续角色。
        else if (a.data[i] > b.data[i])
            return false;
    }
    // 比较范围内状态一致时不再用指针地址区分键。
    return false;
}

// 汇集一个纠删码规格的基础编码矩阵和按读写角色组合派生的缓存。
struct reed_sol_matrix_t
{
    // 共享这一规格的使用引用归零后才能释放所有派生表。
    int refs = 0;
    // Jerasure 生成的校验系数也用于构造 ISA-L 的解码输入。
    int *je_data;
    // 启用 ISA-L 时保存展开后的编码表，否则保持空指针。
    uint8_t *isal_data;
    // 每个系数在 ISA-L 表中所占字节数，决定提取和跳过矩阵行的步长。
    int isal_item_size;
    // 32 bytes = 256/8 = max pg_size/8
    // 以缺失校验角色的位图为键，缓存只含可写校验行的紧凑编码表。
    std::map<std::array<uint8_t, 32>, void*> subdata;
    // 以全部角色的读状态为键，保存对应后端可直接使用的解码数据。
    std::map<reed_sol_erased_t, void*> decodings;
};

// 同一进程内按总角色数和数据角色数共享矩阵，避免每个 PG 重复建表。
static std::map<uint64_t, reed_sol_matrix_t> matrices;

// 随 PG 启用或退出某种编码规格取得或释放矩阵引用。
void use_ec(int pg_size, int pg_minsize, bool use)
{
    // 低 32 位存总角色数，高 32 位存数据角色数，区分不同冗余配置。
    uint64_t key = (uint64_t)pg_size | ((uint64_t)pg_minsize) << 32;
    // 优先复用其他 PG 已经初始化的同规格矩阵。
    auto rs_it = matrices.find(key);
    // 首个使用者负责构造基础矩阵及可选的加速表。
    if (rs_it == matrices.end())
    {
        // 没有对应缓存时，释放请求无需为此创建新条目。
        if (!use)
        {
            return;
        }
        // 生成每个校验角色相对于全部数据角色的有限域编码系数。
        int *matrix = reed_sol_vandermonde_coding_matrix(pg_minsize, pg_size-pg_minsize, OSD_JERASURE_W);
        // 非 ISA-L 构建只保存原始矩阵，不分配加速表。
        uint8_t *isal_table = NULL;
        // 先假定每个表项占八字节，再根据实际初始化结果判断布局。
        int item_size = 8;
#ifdef WITH_ISAL
        // 为每个校验系数准备一个字节，适配 ISA-L 的输入格式。
        uint8_t *isal_matrix = (uint8_t*)malloc_or_die(pg_minsize*(pg_size-pg_minsize));
        // 逐项转换所有校验行，保持与 Jerasure 相同的角色顺序。
        for (int i = 0; i < pg_minsize*(pg_size-pg_minsize); i++)
        {
            isal_matrix[i] = matrix[i];
        }
        // 按每项最多 32 字节清零分配，使未写入的尾部可用于识别表布局。
        isal_table = (uint8_t*)calloc_or_die(1, pg_minsize*(pg_size-pg_minsize)*32);
        // 将原始系数展开成后续编码调用直接读取的查找表。
        ec_init_tables(pg_minsize, pg_size-pg_minsize, isal_matrix, isal_table);
        // 展开表已独立保存，临时字节矩阵不再被后续调用引用。
        free(isal_matrix);
        // 检查八字节布局以外的区域，判断库是否实际写出了更宽的表项。
        for (int i = pg_minsize*(pg_size-pg_minsize)*8; i < pg_minsize*(pg_size-pg_minsize)*32; i++)
        {
            // 尾部出现非零内容时，后续切行按每个系数 32 字节计算。
            if (isal_table[i] != 0)
            {
                // ISA-L GF-NI version uses 8-byte table items
                item_size = 32;
                break;
            }
        }
        // Sanity check: rows should never consist of all zeroes
        // 按判定出的行宽准备全零参照，检查每个校验输出是否具有有效系数。
        uint8_t zero_row[pg_minsize*item_size];
        memset(zero_row, 0, pg_minsize*item_size);
        // 每一行对应一个校验角色，错误步长可能使某行落到未初始化区域。
        for (int i = 0; i < (pg_size-pg_minsize); i++)
        {
            // 全零行无法生成有效校验，直接终止以免继续写出错误内容。
            if (memcmp(isal_table + i*pg_minsize*item_size, zero_row, pg_minsize*item_size) == 0)
            {
                fprintf(stderr, "BUG or ISA-L incompatibility: EC tables shouldn't have all-zero rows\n");
                abort();
            }
        }
#endif
        // 将基础矩阵和已识别的表布局一起登记，派生缓存初始为空。
        matrices[key] = (reed_sol_matrix_t){
            .refs = 0,
            .je_data = matrix,
            .isal_data = isal_table,
            .isal_item_size = item_size,
        };
        // 重新取得新条目，和已有条目共用下面的引用记账。
        rs_it = matrices.find(key);
    }
    // 每次启用增加一个使用引用，每次停用归还一个引用。
    rs_it->second.refs += (!use ? -1 : 1);
    // 仍有其他 PG 使用时，基础矩阵和所有派生缓存都必须继续存活。
    if (rs_it->second.refs <= 0)
    {
        // 先回收各后端的基础编码数据。
        free(rs_it->second.je_data);
        // 只有启用了 ISA-L 的条目才持有独立的展开表。
        if (rs_it->second.isal_data)
            free(rs_it->second.isal_data);
        // 逐项回收因校验目标不齐而建立的编码子矩阵。
        for (auto sub_it = rs_it->second.subdata.begin(); sub_it != rs_it->second.subdata.end();)
        {
            // 删除映射前保留分配基址，容器只管理指针值。
            void *data = sub_it->second;
            rs_it->second.subdata.erase(sub_it++);
            free(data);
        }
        // 遍历不同缺片组合的解码缓存，连同内嵌的状态数组一起释放。
        for (auto dec_it = rs_it->second.decodings.begin(); dec_it != rs_it->second.decodings.end();)
        {
            void *data = dec_it->second;
            // 键中的状态指针借用该分配，先摘除键再释放内存。
            rs_it->second.decodings.erase(dec_it++);
            free(data);
        }
        // 清理完全部派生资源后移除规格条目，下次启用需重新建表。
        matrices.erase(rs_it);
    }
}

// 借用 PG 配置阶段已初始化的矩阵，编码和解码调用本身不增加引用。
static reed_sol_matrix_t* get_ec_matrix(int pg_size, int pg_minsize)
{
    // 使用与 use_ec 相同的规格键定位共享表。
    uint64_t key = (uint64_t)pg_size | ((uint64_t)pg_minsize) << 32;
    auto rs_it = matrices.find(key);
    // 找不到规格说明调用前没有有效的矩阵引用，不能继续计算校验。
    if (rs_it == matrices.end())
    {
        // 初始化缺失按程序状态异常上抛，区别于本次没有缺片可恢复。
        throw std::runtime_error("jerasure matrix not initialized");
    }
    return &rs_it->second;
}

// jerasure_matrix_decode() decodes all chunks at once and tries to reencode all missing coding chunks.
// we don't need it. also it makes an extra allocation of int *erased on every call and doesn't cache
// the decoding matrix.
// all these flaws are fixed in this function:
// 按本轮实际可用的来源和待恢复数据角色取得解码表，必要时构造并缓存。
static void* get_jerasure_decoding_matrix(osd_rmw_stripe_t *stripes, int pg_size, int pg_minsize, int *item_size)
{
    // 只统计需要输出的缺失数据行，校验行可在写出阶段重新编码。
    int edd = 0;
    // 临时状态数组既用于选取解码来源，也用于查找完全相同的读计划。
    int erased[pg_size];
    // we should distinguish stripes which are not at all and missing stripes
    // 逐角色区分未参与的 2、需要恢复的 1 和可作为输入的 0。
    for (int i = 0; i < pg_size; i++)
        erased[i] = (stripes[i].read_end == 0 ? 2 : (stripes[i].missing ? 1 : 0));
    // 纯位图需求也需要恢复数据角色对应的编码行。
    for (int i = 0; i < pg_minsize; i++)
        // 没有安排读取的缺失角色不占解码输出。
        if (stripes[i].read_end != 0 && stripes[i].missing)
            edd++;
    // 所需数据角色均已具备时直接返回空表，调用者跳过解码。
    if (edd == 0)
        return NULL;
    // 解码缓存归属于当前总角色数和数据角色数共同确定的矩阵。
    reed_sol_matrix_t *matrix = get_ec_matrix(pg_size, pg_minsize);
#ifdef WITH_ISAL
    // ISA-L 调用者需要实际表项宽度，才能定位每批恢复行的起点。
    if (item_size)
        *item_size = matrix->isal_item_size;
#endif
    // 用状态内容查表，读区起止偏移不改变同一组来源的解码系数。
    auto dec_it = matrix->decodings.find((reed_sol_erased_t){ .data = erased, .size = pg_size });
    // 仅为首次出现的参与组合生成后端专用解码数据。
    if (dec_it == matrix->decodings.end())
    {
#ifdef WITH_ISAL
        // 先用行计数器跟踪已经选入方阵的可用来源数。
        int smrow = 0;
        // 前半区存来源方阵，后半区接收其逆矩阵。
        uint8_t *submatrix = (uint8_t*)malloc_or_die(pg_minsize*pg_minsize*2);
        // 按角色顺序取前 k 个可用输入，恢复阶段必须按同一顺序排列指针。
        for (int i = 0; i < pg_size && smrow < pg_minsize; i++)
        {
            // 未读取的角色和待恢复角色都不能充当方阵的已知输入。
            if (!erased[i])
            {
                // 原始数据角色直接对应自身，因此用单位矩阵的相应行表示。
                if (i < pg_minsize)
                {
                    // 仅在该数据角色对应的列写入单位系数。
                    for (int j = 0; j < pg_minsize; j++)
                        submatrix[smrow*pg_minsize + j] = j == i;
                }
                else
                {
                    // 校验来源采用基础编码矩阵中扣除数据角色数后的对应行。
                    for (int j = 0; j < pg_minsize; j++)
                        submatrix[smrow*pg_minsize + j] = (uint8_t)matrix->je_data[(i-pg_minsize)*pg_minsize + j];
                }
                // 只有实际选入一个可用角色才推进方阵行号。
                smrow++;
            }
        }
        // 来源不足 k 个时连完整方阵都无法组成，释放临时区并上抛异常。
        if (smrow < pg_minsize)
        {
            free(submatrix);
            throw std::runtime_error("failed to make an invertible submatrix");
        }
        // 对选定来源的系数矩阵求逆，使每个原始数据角色可由这些来源表达。
        gf_invert_matrix(submatrix, submatrix + pg_minsize*pg_minsize, pg_minsize);
        // 复用计数器记录压紧后的恢复输出行数。
        smrow = 0;
        // 按数据角色顺序选取逆矩阵行，使其顺序与恢复目标数组一致。
        for (int i = 0; i < pg_minsize; i++)
        {
            // 只为确实要恢复的角色保留系数，不给未参与角色生成输出。
            if (erased[i] == 1)
            {
                // 将逆矩阵中的目标行复制回前半区，形成连续的解码系数表。
                memcpy(submatrix + pg_minsize*smrow, submatrix + (pg_minsize+i)*pg_minsize, pg_minsize);
                smrow++;
            }
        }
        // 一次分配容纳最大宽度的解码表及尾随的角色状态键。
        uint8_t *rectable = (uint8_t*)malloc_or_die(32*smrow*pg_minsize + pg_size*sizeof(int));
        // 将所需逆矩阵行展开成 ISA-L 可直接执行的恢复表。
        ec_init_tables(pg_minsize, smrow, submatrix, rectable);
        // 恢复表已经生成，来源方阵和逆矩阵不再需要保留。
        free(submatrix);
        // 状态键放在预留表区之后，避免缓存引用函数栈上的数组。
        int *erased_copy = (int*)(rectable + 32*smrow*pg_minsize);
        memcpy(erased_copy, erased, pg_size*sizeof(int));
        // 将状态副本与恢复表一起登记，生命周期由矩阵引用管理。
        matrix->decodings.emplace((reed_sol_erased_t){ .data = erased_copy, .size = pg_size }, rectable);
        return rectable;
#else
        // Jerasure 缓存依次存放 k 个输入编号、解码方阵和全部角色状态。
        int *dm_ids = (int*)malloc_or_die(sizeof(int)*(pg_minsize + pg_minsize*pg_minsize + pg_size));
        // 解码矩阵紧随来源编号，后续按目标角色索引其中一行。
        int *decoding_matrix = dm_ids + pg_minsize;
        // we always use row_k_ones=1 and w=8 (OSD_JERASURE_W)
        // 让 Jerasure 选出可用来源并生成对应的解码系数，负值表示建表失败。
        if (jerasure_make_decoding_matrix(pg_minsize, pg_size-pg_minsize, OSD_JERASURE_W, matrix->je_data, erased, decoding_matrix, dm_ids) < 0)
        {
            // 建表未成功，整块临时分配尚未交给缓存，须在抛异常前释放。
            free(dm_ids);
            throw std::runtime_error("jerasure_make_decoding_matrix() failed");
        }
        // 将键保存在方阵之后，使映射中的指针一直有效到缓存回收。
        int *erased_copy = dm_ids + pg_minsize + pg_minsize*pg_minsize;
        memcpy(erased_copy, erased, pg_size*sizeof(int));
        // 保存分配基址，调用者据此同时取得来源编号和解码矩阵。
        matrix->decodings.emplace((reed_sol_erased_t){ .data = erased_copy, .size = pg_size }, dm_ids);
        return dm_ids;
#endif
    }
    // 命中时直接借用已有解码数据，无需重新选源或求逆。
    return dec_it->second;
}

#ifndef WITH_ISAL
#define JERASURE_ALIGNMENT 16

// jerasure requires 16-byte alignment for SSE...
// FIXME: jerasure/gf-complete should probably be patched to automatically choose non-sse version for unaligned buffers
// 为 Jerasure 的位图编码适配未对齐的输入和输出地址。
static void jerasure_matrix_encode_unaligned(int k, int m, int w, int *matrix, char **data_ptrs, char **coding_ptrs, int size)
{
    bool unaligned = false;
    // 检查所有数据角色的起点，任何一个未对齐都需使用中转区。
    for (int i = 0; i < k; i++)
        if (((unsigned long)data_ptrs[i]) % JERASURE_ALIGNMENT)
            unaligned = true;
    // 校验缓冲区同样会被向量化指令访问，也要检查其地址。
    for (int i = 0; i < m; i++)
        if (((unsigned long)coding_ptrs[i]) % JERASURE_ALIGNMENT)
            unaligned = true;
    // 所有指针均满足对齐要求时直接在原缓冲区完成编码。
    if (!unaligned)
    {
        // 直接传入有效字节数，省去位图复制和临时分配。
        jerasure_matrix_encode(k, m, w, matrix, data_ptrs, coding_ptrs, size);
        return;
    }
    // 将每行步长向上取整到 16 字节，使后续各行起点也保持对齐。
    int aligned_size = ((size+JERASURE_ALIGNMENT-1)/JERASURE_ALIGNMENT)*JERASURE_ALIGNMENT;
    // 临时区同时容纳 k 个输入和 m 个输出的对齐槽位。
    int copy_size = aligned_size*(k+m);
    // 总量不超过 4096 字节时才尝试使用栈空间。
    char local_data[copy_size > 4096 ? 0 : copy_size];
    // 栈空间过大或实际地址未对齐时改用显式对齐的堆分配。
    char *data_copy = copy_size > 4096 || (unsigned long)local_data % JERASURE_ALIGNMENT
        ? (char*)memalign_or_die(JERASURE_ALIGNMENT, aligned_size*(k+m))
        : local_data;
    // 将数据指针排在前面，校验输出指针紧随其后。
    char *aligned_ptrs[k+m];
    // 逐个复制输入的有效字节，行尾对齐填充不参加编码。
    for (int i = 0; i < k; i++)
    {
        memcpy(data_copy + i*aligned_size, data_ptrs[i], size);
        aligned_ptrs[i] = data_copy + i*aligned_size;
    }
    // 输出由编码器覆盖，只需定位槽位，无须复制原始校验内容。
    for (int i = 0; i < m; i++)
        aligned_ptrs[k+i] = data_copy + (k+i)*aligned_size;
    // 在对齐的临时区计算校验，仍以原始长度限定每行有效数据。
    jerasure_matrix_encode(k, m, w, matrix, aligned_ptrs, aligned_ptrs+k, size);
    // 将各校验结果按原始长度送回调用者提供的位图区域。
    for (int i = 0; i < m; i++)
        memcpy(coding_ptrs[i], aligned_ptrs[k+i], size);
    // 仅释放先前选择的堆缓冲区，栈上的小块由函数返回时回收。
    if (copy_size > 4096 || (unsigned long)local_data % JERASURE_ALIGNMENT)
        free(data_copy);
}
#endif

#ifdef WITH_ISAL
// ISA-L 按相同的恢复区间合并输出行，随后用整张解码表恢复位图。
void reconstruct_stripes_ec(osd_rmw_stripe_t *stripes, int pg_size, int pg_minsize, uint32_t bitmap_size)
{
    int item_size = 0;
    // 同时取得当前缺片组合的解码表和各系数的实际字节宽度。
    uint8_t *dectable = (uint8_t*)get_jerasure_decoding_matrix(stripes, pg_size, pg_minsize, &item_size);
    // 没有待读的缺失数据角色时，数据和位图均无需解码。
    if (!dectable)
    {
        return;
    }
    // 前 k 个指针指向可用来源，后续位置存放本批恢复目标。
    uint8_t *data_ptrs[pg_size];
    // wanted_base 记录已越过的解码行数，wanted 记录当前批的输出数。
    int wanted_base = 0, wanted = 0;
    // 同一批的所有输出必须使用相同的块内起点和终点。
    uint64_t read_start = 0, read_end = 0;
    // 在范围变化或遍历结束时一次恢复已收集的连续解码行。
    auto recover_seq = [&]()
    {
        // 纯位图批次不访问数据指针，但仍需越过其对应的解码行。
        if (read_end != UINT32_MAX)
        {
            int orig = 0;
            // 以建表时相同的角色顺序收集前 k 个可用数据或校验来源。
            for (int other = 0; other < pg_size && orig < pg_minsize; other++)
            {
                // 排除未参与的角色和本轮需要从其他来源还原的角色。
                if (stripes[other].read_end != 0 && !stripes[other].missing)
                {
                    // 来源的读区必须覆盖本批的整个恢复区间。
                    assert(stripes[other].read_start <= read_start);
                    assert(stripes[other].read_end >= read_end);
                    // 用各来源自己的读起点换算出本批首字节的实际地址。
                    data_ptrs[orig++] = (uint8_t*)stripes[other].read_buf + (read_start - stripes[other].read_start);
                }
            }
            // 来源数须与解码表列数完全一致，缺列会使输出无效。
            assert(orig == pg_minsize);
            // 从本批首行开始应用解码系数，将结果直接写到各缺片的读区。
            ec_encode_data(
                read_end-read_start, pg_minsize, wanted, dectable + wanted_base*item_size*pg_minsize,
                data_ptrs, data_ptrs + pg_minsize
            );
        }
        // 包括纯位图批次在内，每个目标都占据解码表中的一行。
        wanted_base += wanted;
        // 清空本批计数，下一批从输出指针区的首位重新填入。
        wanted = 0;
    };
    // 只遍历原始数据行，缺失校验行由后续编码阶段生成。
    for (int role = 0; role < pg_minsize; role++)
    {
        // 仅把实际需要恢复的角色加入输出，保持与压紧后的解码行顺序一致。
        if (stripes[role].read_end != 0 && stripes[role].missing)
        {
            // 已有批次且本角色范围发生变化时，必须先完成上一批。
            if (read_end && (stripes[role].read_start != read_start ||
                stripes[role].read_end != read_end))
            {
                // 在覆盖范围变量前用旧范围提交本批同步解码。
                recover_seq();
            }
            // 记录当前批的公共区间，供下一角色比较和实际解码使用。
            read_start = stripes[role].read_start;
            read_end = stripes[role].read_end;
            // 输出区直接引用本角色预留的恢复空间，不另行复制结果。
            data_ptrs[pg_minsize + (wanted++)] = (uint8_t*)stripes[role].read_buf;
        }
    }
    // 最后一批没有后继角色触发范围切换，需要在循环外完成。
    if (wanted > 0)
    {
        // 处理剩余目标并将 wanted 归零，供位图阶段重新计数。
        recover_seq();
    }
    // Recover bitmaps
    // 位图长度按字节给出，长度为零时不需要准备位图指针。
    if (bitmap_size > 0)
    {
        // 所有位图长度相同，可以把不同数据区间的缺片合并为一批。
        for (int role = 0; role < pg_minsize; role++)
        {
            // 数据已恢复的角色仍保留 missing 标志，以便继续恢复其位图。
            if (stripes[role].read_end != 0 && stripes[role].missing)
            {
                // 依解码行顺序收集目标位图，也包含只请求位图的角色。
                data_ptrs[pg_minsize + (wanted++)] = (uint8_t*)stripes[role].bmp_buf;
            }
        }
        // 有目标位图时才重新收集来源并执行完整的位图解码。
        if (wanted > 0)
        {
            int orig = 0;
            // 重新选取建表时的前 k 个来源，这次不需要任何数据偏移。
            for (int other = 0; other < pg_size && orig < pg_minsize; other++)
            {
                // 已恢复的角色不能取代原始来源，否则会改变解码表的列含义。
                if (stripes[other].read_end != 0 && !stripes[other].missing)
                {
                    data_ptrs[orig++] = (uint8_t*)stripes[other].bmp_buf;
                }
            }
            // 从解码表首行起一次生成全部缺失数据角色的完整位图。
            ec_encode_data(
                bitmap_size, pg_minsize, wanted, dectable,
                data_ptrs, data_ptrs + pg_minsize
            );
        }
    }
}
#else
// Jerasure 逐个应用缺失数据角色对应的解码行，再单独恢复各自位图。
void reconstruct_stripes_ec(osd_rmw_stripe_t *stripes, int pg_size, int pg_minsize, uint32_t bitmap_size)
{
    // 取回缓存中的来源角色编号，后面紧接着对应的解码方阵。
    int *dm_ids = (int*)get_jerasure_decoding_matrix(stripes, pg_size, pg_minsize, NULL);
    // 没有需要重建的数据行时无需准备点积输入。
    if (!dm_ids)
    {
        return;
    }
    // 跳过 k 个来源编号，使行索引直接对应原始数据角色。
    int *decoding_matrix = dm_ids + pg_minsize;
    // 指针按原始角色排列，点积函数通过 dm_ids 选择真正参与的来源。
    std::vector<char*> data_ptrs(pg_size);
    // 记录是否有目标需要后续位图恢复，包含仅请求位图的情形。
    bool recovered = false;
    // 每个缺失数据角色可以有独立读范围，因此分别计算目标行。
    for (int role = 0; role < pg_minsize; role++)
    {
        // 只为有读需求的缺失数据角色构造恢复输出。
        if (stripes[role].read_end != 0 && stripes[role].missing)
        {
            recovered = true;
            // 仅当范围包含实际字节且终点不是位图哨兵时执行数据点积。
            if (stripes[role].read_end > stripes[role].read_start &&
                stripes[role].read_end != UINT32_MAX)
            {
                // 为当前目标重新定位各来源，适应不同目标的块内偏移。
                for (int other = 0; other < pg_size; other++)
                {
                    // 只有本轮读到的原始来源可供解码矩阵引用。
                    if (stripes[other].read_end != 0 && !stripes[other].missing)
                    {
                        // 检查来源的连续读区是否完整包含目标范围。
                        assert(stripes[other].read_start <= stripes[role].read_start);
                        assert(stripes[other].read_end >= stripes[role].read_end);
                        // 从来源缓冲区跳过目标起点之前的字节。
                        data_ptrs[other] = (char*)stripes[other].read_buf + (stripes[role].read_start - stripes[other].read_start);
                    }
                }
                // 当前角色的指针作为点积输出，直接接收重建数据。
                data_ptrs[role] = (char*)stripes[role].read_buf;
                // 选用目标行和缓存的来源编号，只恢复本角色请求的字节数。
                jerasure_matrix_dotprod(
                    pg_minsize, OSD_JERASURE_W, decoding_matrix+(role*pg_minsize), dm_ids, role,
                    &data_ptrs[0], &data_ptrs[pg_minsize], stripes[role].read_end - stripes[role].read_start
                );
            }
        }
    }
    // 只要存在恢复目标且启用了位图，就继续重建完整位图。
    if (recovered && bitmap_size > 0)
    {
        bool unaligned = false;
        // 逐角色收集输入和输出位图，同时检查向量化点积所需的地址对齐。
        for (int role = 0; role < pg_size; role++)
        {
            // 未计划读取的角色不参与本次位图恢复。
            if (stripes[role].read_end != 0)
            {
                data_ptrs[role] = (char*)stripes[role].bmp_buf;
                // 任意参与地址未按 16 字节对齐都需要统一使用中转区。
                if (((unsigned long)stripes[role].bmp_buf) % JERASURE_ALIGNMENT)
                    unaligned = true;
            }
        }
        // 全部地址已对齐时可直接把恢复结果写回原位图。
        if (!unaligned)
        {
            // 按数据角色逐行恢复，无需重算缺失的校验位图。
            for (int role = 0; role < pg_minsize; role++)
            {
                // 只覆盖缺失目标，保留已读来源的位图作为后续行的输入。
                if (stripes[role].read_end != 0 && stripes[role].missing)
                {
                    // 用与数据恢复相同的解码行处理 bitmap_size 个字节。
                    jerasure_matrix_dotprod(
                        pg_minsize, OSD_JERASURE_W, decoding_matrix+(role*pg_minsize), dm_ids, role,
                        &data_ptrs[0], &data_ptrs[pg_minsize], bitmap_size
                    );
                }
            }
        }
        else
        {
            // jerasure_matrix_dotprod requires 16-byte alignment for SSE...
            // 将每份位图的槽位步长补齐到 16 字节，保持所有角色地址对齐。
            int aligned_size = ((bitmap_size+JERASURE_ALIGNMENT-1)/JERASURE_ALIGNMENT)*JERASURE_ALIGNMENT;
            int copy_size = aligned_size*pg_size;
            // 分配按角色号直接索引的临时位图区，避免改变来源编号。
            char *data_copy = (char*)memalign_or_die(JERASURE_ALIGNMENT, copy_size);
            // 逐个把参与角色的位图指针改到对齐槽位并复制原内容。
            for (int role = 0; role < pg_size; role++)
            {
                // 仅为解码计划实际涉及的角色访问原始位图。
                if (stripes[role].read_end != 0)
                {
                    data_ptrs[role] = data_copy + role*aligned_size;
                    memcpy(data_ptrs[role], stripes[role].bmp_buf, bitmap_size);
                }
            }
            // 在对齐区逐行求出缺失位图，再分别送回请求持有的缓冲区。
            for (int role = 0; role < pg_minsize; role++)
            {
                // 已存在的来源位图无需重算或回拷。
                if (stripes[role].read_end != 0 && stripes[role].missing)
                {
                    // 对齐只改变每行存放位置，点积长度仍是有效位图字节数。
                    jerasure_matrix_dotprod(
                        pg_minsize, OSD_JERASURE_W, decoding_matrix+(role*pg_minsize), dm_ids, role,
                        &data_ptrs[0], &data_ptrs[pg_minsize], bitmap_size
                    );
                    // 只复制有效位图内容，不能把对齐填充写进相邻角色。
                    memcpy(stripes[role].bmp_buf, data_ptrs[role], bitmap_size);
                }
            }
            // 所有目标均已回拷，临时对齐区可以立即释放。
            free(data_copy);
        }
    }
}
#endif

// 为降级读中缺失的数据角色选取足够的其他来源，并扩展其读计划。
int extend_missing_stripes(osd_rmw_stripe_t *stripes, osd_num_t *osd_set, int pg_minsize, int pg_size)
{
    // 客户读取只要求原始数据角色，校验角色按恢复需要加入。
    for (int role = 0; role < pg_minsize; role++)
    {
        // 只有确实需要读取且来源位置为空的角色才触发恢复。
        if (stripes[role].read_end != 0 && osd_set[role] == 0)
        {
            // 保留目标读范围，后续分配的读区将由解码器填写。
            stripes[role].missing = true;
            // Stripe is missing. Extend read to other stripes.
            // We need at least pg_minsize stripes to recover the lost part.
            // FIXME: LRC EC and similar don't require to read all other stripes.
            // 每个缺片都要独立确认其所需范围有足够来源。
            int exist = 0;
            // 按角色顺序同时搜索数据和校验位置，与解码时的选源顺序对应。
            for (int j = 0; j < pg_size; j++)
            {
                // 空位置既不能发出读取，也不能计入可恢复来源数。
                if (osd_set[j] != 0)
                {
                    // 将缺片所需的字节范围或纯位图需求合入这个来源。
                    extend_read(stripes[role].read_start, stripes[role].read_end, stripes[j]);
                    exist++;
                    // 已找到 k 个来源即可停止，避免为了同一缺片扩大更多读区。
                    if (exist >= pg_minsize)
                    {
                        break;
                    }
                }
            }
            // 遍历完仍不足 k 个来源时，已生成的局部计划不能用于解码。
            if (exist < pg_minsize)
            {
                // Less than pg_minsize stripes are available for this object
                // 将无法恢复的结果交给主读或链式读状态机结束本轮读取。
                return -1;
            }
        }
    }
    // 所有需要恢复的范围都已安排来源，调用者可以按计划分配缓冲区。
    return 0;
}

// 用一次对齐分配承载额外前缀和全部实际读区，缺片的恢复输出也占一段。
void* alloc_read_buffer(osd_rmw_stripe_t *stripes, int read_pg_size, uint64_t add_size)
{
    // Calculate buffer size
    // 写路径用额外前缀存校验输出，普通读和巡检通常传入零。
    uint64_t buf_size = add_size;
    // 先按调用者指定的条目数累加容量，巡检条目数可超过角色数。
    for (int role = 0; role < read_pg_size; role++)
    {
        // 无读需求和只读位图都不占用数据空间，尤其不能把哨兵当长度。
        if (stripes[role].read_end != 0 &&
            stripes[role].read_end != UINT32_MAX)
        {
            // 每个普通读区只预留半开区间包含的实际字节数。
            buf_size += stripes[role].read_end - stripes[role].read_start;
        }
    }
    // Allocate buffer
    // 整块分配的基址交给主请求管理，各分片只借用内部地址。
    void *buf = memalign_or_die(MEM_ALIGNMENT, buf_size);
    // 跳过调用者保留的前缀，防止旧读覆盖校验输出。
    uint64_t buf_pos = add_size;
    // 再按相同顺序切分内存，使正常读的数据能够连续排列。
    for (int role = 0; role < read_pg_size; role++)
    {
        // 地址分配与容量统计必须使用相同条件，避免纯位图角色占用空间。
        if (stripes[role].read_end != 0 &&
            stripes[role].read_end != UINT32_MAX)
        {
            // 读指针对应本角色 read_start 所在字节，后续访问须扣除该起点。
            stripes[role].read_buf = (uint8_t*)buf + buf_pos;
            // 紧接当前有效区布置下一角色，保持各读区互不重叠。
            buf_pos += stripes[role].read_end - stripes[role].read_start;
        }
    }
    // 返回包含前缀的原始基址，调用者只需释放这一处分配。
    return buf;
}

// 为一次非复制池写入规划旧读、缺片恢复和校验输出，实际读写由主状态机提交。
void* calc_rmw(void *request_buf, osd_rmw_stripe_t *stripes, osd_num_t *read_osd_set,
    uint64_t pg_size, uint64_t pg_minsize, uint64_t pg_cursize, osd_num_t *write_osd_set,
    uint64_t chunk_size, uint32_t bitmap_size, int zero_missing)
{
    // Generic parity modification (read-modify-write) algorithm
    // Read -> Reconstruct missing chunks -> Calc parity chunks -> Write
    // Now we always read continuous ranges. This means that an update of the beginning
    // of one data stripe and the end of another will lead to a read of full paired stripes.
    // FIXME: (Maybe) read small individual ranges in that case instead.
    // 用空区间起步，在各数据角色的块内坐标上求公共校验范围。
    uint32_t start = 0, end = 0;
    // 检查每个数据角色被请求覆盖的部分，同时初始化其直接写区。
    for (int role = 0; role < pg_minsize; role++)
    {
        // 未命中的数据角色不扩大校验范围，仍可能在后面作为旧数据来源。
        if (stripes[role].req_end != 0)
        {
            // 首个命中角色确定左端，后续取所有块内请求的最小起点。
            start = !end || stripes[role].req_start < start ? stripes[role].req_start : start;
            // 最远的请求终点决定必须重新计算到哪个块内偏移。
            end = std::max(stripes[role].req_end, end);
            // 先按请求原有区间写出，迁移时再把合成后的数据改为整块写。
            stripes[role].write_start = stripes[role].req_start;
            stripes[role].write_end = stripes[role].req_end;
        }
    }
    // 只为本轮实际存在写目标的校验角色预留输出空间。
    int write_parity = 0;
    // 校验角色位于数据角色之后，各输出共享同一个块内计算范围。
    for (int role = pg_minsize; role < pg_size; role++)
    {
        // 目标位置为空时不计算也不分配该校验角色的写区。
        if (write_osd_set[role] != 0)
        {
            write_parity++;
            // 校验角色改写到新位置时，目标不能依赖原位置上未修改的字节。
            if (write_osd_set[role] != read_osd_set[role])
            {
                // 将公共校验范围扩大到整块，使新位置获得完整校验内容。
                start = 0;
                end = chunk_size;
                // 回头修正先前已按局部范围安排的校验写，保持输出长度一致。
                for (int r2 = pg_minsize; r2 < role; r2++)
                {
                    // 只更新此前有写目标的校验角色，空位置仍不安排写区。
                    if (write_osd_set[r2] != 0)
                    {
                        stripes[r2].write_start = start;
                        stripes[r2].write_end = end;
                    }
                }
            }
            // 当前及后续可写校验角色沿用已经扩大的公共范围。
            stripes[role].write_start = start;
            stripes[role].write_end = end;
        }
    }
    // 从公共校验范围推导每个数据角色还必须读取哪些旧内容。
    for (int role = 0; role < pg_minsize; role++)
    {
        // 没有校验输出时，无须为校验计算额外读取未修改的数据。
        if (write_parity)
        {
            // 优先使用请求体覆盖的字节，仅为其余部分安排连续旧读。
            cover_read(start, end, stripes[role]);
        }
        // 局部覆盖虽可不读旧数据，仍要保留未写部分原有的位图位。
        if (!stripes[role].read_end && (stripes[role].req_start != 0 || stripes[role].req_end > 0 && stripes[role].req_end != chunk_size))
        {
            // Read bitmaps even if we don't need data but it's not fully overwritten
            // And even if we don't write parity - we need to modify the bitmap and write it back
            // 特殊终点让下游发零长数据读，同时取得位图和版本。
            stripes[role].read_end = UINT32_MAX;
        }
    }
    // 旧来源与当前目标使用不同数组时，需要逐角色检查迁移并重数来源。
    if (write_osd_set != read_osd_set)
    {
        // 对象自己的旧来源可能不同于 PG 当前成员数，以下以旧集合为准。
        pg_cursize = 0;
        // Object is degraded/misplaced and will be moved to <write_osd_set>
        // 遍历所有角色统计来源，同时为换位置的数据角色补齐旧内容。
        for (int role = 0; role < pg_size; role++)
        {
            // 只有数据角色迁往有效新目标时，才需要在此准备完整数据块。
            if (role < pg_minsize && write_osd_set[role] != read_osd_set[role] && write_osd_set[role] != 0)
            {
                // We need to get data for any moved / recovered chunk
                // And we need a continuous write buffer so we'll only optimize
                // for the case when the whole chunk is ovewritten in the request
                // 请求已完整覆盖的块可以直接借用请求体，其他块必须备齐整块旧数据。
                if (stripes[role].req_start != 0 ||
                    stripes[role].req_end != chunk_size)
                {
                    // 用整块读取替换局部读或纯位图计划，供恢复后原地合并新内容。
                    stripes[role].read_start = 0;
                    stripes[role].read_end = chunk_size;
                    // Warning: We don't modify write_start/write_end here, we do it in calc_rmw_parity()
                }
            }
            // 来源计数包括旧校验角色，因其同样可以参与缺片恢复。
            if (read_osd_set[role] != 0)
            {
                pg_cursize++;
            }
        }
    }
    // Under zero_missing the absent roles hold recorded zeroes: the caller
    // zeroes and flags the rows itself, no reconstruction sources are needed
    // 普通缺片需要寻找恢复来源，已记录删除的对象由上游按已知零内容准备。
    if (pg_cursize < pg_size && !zero_missing)
    {
        // Some stripe(s) are missing, so we need to read parity
        // 对每个空来源保留缺失标记，再根据已生成的读计划判断是否需要重建。
        for (int role = 0; role < pg_size; role++)
        {
            // 旧集合中的零位置表示没有可直接读取该角色的 OSD。
            if (read_osd_set[role] == 0)
            {
                // 解码阶段据此把该角色排除在可用输入之外。
                stripes[role].missing = true;
                // 完整覆盖等情形无需旧内容，不能仅因角色缺失就拒绝写入。
                if (stripes[role].read_end != 0)
                {
                    // 为当前缺失范围单独计数，位图恢复也要求足够的来源。
                    int found = 0;
                    // 按角色顺序选取最多 k 个旧来源，与解码表选源保持一致。
                    for (int r2 = 0; r2 < pg_size && found < pg_minsize; r2++)
                    {
                        // Read the non-covered range of <role> from at least <minsize> other stripes to reconstruct it
                        // 只从有旧副本的位置取数，不能依赖尚待写出的新目标。
                        if (read_osd_set[r2] != 0)
                        {
                            // 将恢复要求并入已有读区，必要时把纯位图读升级为数据读。
                            extend_read(stripes[role].read_start, stripes[role].read_end, stripes[r2]);
                            found++;
                        }
                    }
                    // 所需旧内容无法从现有角色还原时，不能生成可信的新校验。
                    if (found < pg_minsize)
                    {
                        // Object is incomplete - refuse partial overwrite
                        // 在分配工作区和提交子操作之前报告失败，上游据此返回读写错误。
                        return NULL;
                    }
                }
            }
        }
    }
    // Allocate read buffers
    // 前缀按可写校验数乘共同区间长度预留，后面依次放旧读和缺片恢复结果。
    void *rmw_buf = alloc_read_buffer(stripes, pg_size, write_parity * (end - start));
    // Position write buffers
    // 两个游标分别跟踪校验输出前缀和客户端请求体内已使用的字节。
    uint64_t buf_pos = 0, in_pos = 0;
    // 按角色顺序绑定写指针，数据输入与校验输出来自不同的内存区域。
    for (int role = 0; role < pg_size; role++)
    {
        // 请求命中的角色直接借用请求体，无须提前拷入读改写工作区。
        if (stripes[role].req_end != 0)
        {
            stripes[role].write_buf = (uint8_t*)request_buf + in_pos;
            // 仅推进本角色实际接收的请求长度，不包含块内跳过的前缀。
            in_pos += stripes[role].req_end - stripes[role].req_start;
        }
        // 只有存在目标且计算范围非空的校验角色才占用输出前缀。
        else if (role >= pg_minsize && write_osd_set[role] != 0 && end != 0)
        {
            // 每个校验结果占一段连续空间，后续编码直接写到该位置。
            stripes[role].write_buf = (uint8_t*)rmw_buf + buf_pos;
            buf_pos += end - start;
        }
    }
    // 返回值只表示内存和读写计划已就绪，旧读尚待主写状态机发出。
    return rmw_buf;
}

// 在指定校验区间内按新写优先的规则拼出最多三段连续输入，避免复制整块。
static void get_old_new_buffers(osd_rmw_stripe_t & stripe, uint32_t wr_start, uint32_t wr_end, buf_len_t *bufs, int & nbufs)
{
    // 分别保存新写和旧读与目标范围相交后的起止偏移，零终点表示没有片段。
    uint32_t ns = 0, ne = 0, os = 0, oe = 0;
    // 新写与校验范围确有交集时，才把请求数据纳入编码输入。
    if (stripe.write_end > wr_start &&
        stripe.write_start < wr_end)
    {
        // 将新写两端裁到本次需要计算的范围以内。
        ns = std::max(stripe.write_start, wr_start);
        ne = std::min(stripe.write_end, wr_end);
    }
    // 检查旧读范围是否能够提供校验区间中的未修改字节。
    if (stripe.read_end > wr_start &&
        stripe.read_start < wr_end)
    {
        // 旧读可能因其他恢复需求而更宽，编码只取公共范围内的部分。
        os = std::max(stripe.read_start, wr_start);
        oe = std::min(stripe.read_end, wr_end);
    }
    // 没有旧段或新段排在最前时，先输出新数据并消除重叠旧字节。
    if (ne && (!oe || ns <= os))
    {
        // NEW or NEW->OLD
        // 按写区起点换算指针，使片段从实际参与编码的首个新字节开始。
        bufs[nbufs++] = { .buf = (uint8_t*)stripe.write_buf + ns - stripe.write_start, .len = ne-ns };
        // 已被请求覆盖的旧内容不能再次出现在校验输入中。
        if (os < ne)
            os = ne;
        // 仅在新段之后还有旧数据时追加尾段。
        if (oe > os)
        {
            // NEW->OLD
            // 旧段地址相对 read_start 定位，长度只包括未覆盖的后缀。
            bufs[nbufs++] = { .buf = (uint8_t*)stripe.read_buf + os - stripe.read_start, .len = oe-os };
        }
    }
    // 旧数据排在最前时，可能只有旧段，也可能在中间插入新段。
    else if (oe)
    {
        // OLD or OLD->NEW or OLD->NEW->OLD
        // 有新段时先在请求起点截断旧前缀，再接上新数据。
        if (ne)
        {
            // OLD->NEW or OLD->NEW->OLD
            // 首段保留新写开始之前的原有字节。
            bufs[nbufs++] = { .buf = (uint8_t*)stripe.read_buf + os - stripe.read_start, .len = ns-os };
            // 中段直接指向请求内容，覆盖旧读中相同位置的字节。
            bufs[nbufs++] = { .buf = (uint8_t*)stripe.write_buf + ns - stripe.write_start, .len = ne-ns };
            // 新写落在旧区间内部时，仍需第三段补齐旧后缀。
            if (oe > ne)
            {
                // OLD->NEW->OLD
                // 从新写的排他终点继续取旧数据，避免重复参与编码。
                bufs[nbufs++] = { .buf = (uint8_t*)stripe.read_buf + ne - stripe.read_start, .len = oe-ne };
            }
        }
        else
        {
            // OLD
            // 当前角色未提供新内容，整个有效范围均取自旧读结果。
            bufs[nbufs++] = { .buf = (uint8_t*)stripe.read_buf + os - stripe.read_start, .len = oe-os };
        }
    }
}

// 沿两组长度相同但分段边界可能不同的输入同步前进，输出连续异或结果。
static void xor_multiple_buffers(buf_len_t *xor1, int n1, buf_len_t *xor2, int n2, void *dest, uint32_t len)
{
    // 两侧都必须至少提供一个片段，才能定位首个公共计算区间。
    assert(n1 > 0 && n2 > 0);
    // 分别跟踪两侧当前片段的下标，因为两侧不一定同时换段。
    int i1 = 0, i2 = 0;
    // 在从零开始的输出坐标中记录两侧当前片段的边界。
    uint32_t start1 = 0, start2 = 0, end1 = xor1[0].len, end2 = xor2[0].len;
    uint32_t pos = 0;
    // 每轮消费到较早结束的片段边界，直到覆盖整个校验范围。
    while (pos < len)
    {
        // We know for sure that ranges overlap
        // 两个输入都连续可用的最大终点由较短的剩余片段决定。
        uint32_t end = std::min(end1, end2);
        // 分别换算当前片段内的偏移，将这一段异或值写入连续输出。
        memxor((uint8_t*)xor1[i1].buf + pos-start1, (uint8_t*)xor2[i2].buf + pos-start2, (uint8_t*)dest+pos, end-pos);
        // 已完成的字节不再参与下一轮计算。
        pos = end;
        // 第一组当前片段耗尽时才推进它自己的索引。
        if (pos >= end1)
        {
            i1++;
            // 第一组全部用完时，两侧应已同时到达最后一个片段的终点。
            if (i1 >= n1)
            {
                // 检查第二组当前段没有剩余字节，随后结束以免访问越界。
                assert(pos >= end2);
                return;
            }
            // 将第一组下一段接在旧终点之后，并累计新的全局终点。
            start1 = end1;
            end1 += xor1[i1].len;
        }
        // 第二组可以单独换段，也可能恰好与第一组同时换段。
        if (pos >= end2)
        {
            i2++;
            // 用第二组自己的片段长度更新边界，保持双方共享同一输出位置。
            start2 = end2;
            end2 += xor2[i2].len;
        }
    }
}

// 在旧内容恢复后确定公共校验范围、更新数据位图，并为迁移角色合成整块写区。
static void calc_rmw_parity_copy_mod(osd_rmw_stripe_t *stripes, int pg_size, int pg_minsize,
    osd_num_t *read_osd_set, osd_num_t *write_osd_set, uint32_t chunk_size, uint32_t bitmap_granularity,
    uint32_t &start, uint32_t &end)
{
    // 记录是否存在实际可写的校验角色，决定是否需要计算公共范围。
    bool required = false;
    // 先检查所有校验目标，任一位置改变都会影响整个编码批次。
    for (int role = pg_minsize; role < pg_size; role++)
    {
        // 只为非零目标考虑校验输出和迁移需要。
        if (write_osd_set[role] != 0)
        {
            // Whole parity chunk is needed when we move the object
            // 新位置没有可沿用的旧校验，结合调用者的零起点要求重算整块。
            if (write_osd_set[role] != read_osd_set[role])
                end = chunk_size;
            // 即使校验位置未改变，也需要覆盖本次请求影响的范围。
            required = true;
        }
    }
    // 有校验目标且尚未要求整块重算时，才从数据请求推导局部区间。
    if (required && end != chunk_size)
    {
        // start & end are required for calc_rmw_parity
        // 遍历原始请求范围，避免后面扩大迁移写区改变校验计算边界。
        for (int role = 0; role < pg_minsize; role++)
        {
            // 没有新请求的迁移数据块不应单独扩大局部校验区间。
            if (stripes[role].req_end != 0)
            {
                // 取命中角色的最小起点和最大终点，重现规划阶段的公共区间。
                start = !end || stripes[role].req_start < start ? stripes[role].req_start : start;
                end = std::max(stripes[role].req_end, end);
            }
        }
    }
    // Set bitmap bits accordingly
    // 位图粒度表示每一位覆盖的字节数，零值表示跳过位图置位。
    if (bitmap_granularity > 0)
    {
        // 在校验位图生成之前先更新每个数据角色的真实写入范围。
        for (int role = 0; role < pg_minsize; role++)
        {
            // 未修改的数据角色保留旧位图，即使本轮需要整块迁移。
            if (stripes[role].req_end != 0)
            {
                // 按请求起点和长度设置有效位，避免把迁移带来的整块写误记成全量新数据。
                bitmap_set(
                    stripes[role].bmp_buf, stripes[role].req_start,
                    stripes[role].req_end-stripes[role].req_start, bitmap_granularity
                );
            }
        }
    }
    // 来源和目标数组相同时没有额外的逐角色迁移合并工作。
    if (write_osd_set != read_osd_set)
    {
        // 检查每个数据角色是否需要把已恢复的旧块转换成新位置的完整写入。
        for (int role = 0; role < pg_minsize; role++)
        {
            // 位置改变、有写目标且请求没有完整覆盖时，才需要合成整块。
            if (write_osd_set[role] != read_osd_set[role] && write_osd_set[role] != 0 &&
                (stripes[role].req_start != 0 || stripes[role].req_end != chunk_size))
            {
                // Copy modified chunk into the read buffer to write it back
                // 纯迁移没有请求数据可以复制，直接沿用已读或恢复的整块内容。
                if (stripes[role].req_end > stripes[role].req_start)
                {
                    // 将请求字节放回整块旧数据的对应偏移，保留两侧未修改部分。
                    memcpy(
                        (uint8_t*)stripes[role].read_buf + stripes[role].req_start,
                        stripes[role].write_buf,
                        stripes[role].req_end - stripes[role].req_start
                    );
                }
                // 改用合成后的读缓冲区作为写源，后续子操作不再只发送请求片段。
                stripes[role].write_buf = stripes[role].read_buf;
                // 新位置必须接收从零到块尾的全部字节。
                stripes[role].write_start = 0;
                stripes[role].write_end = chunk_size;
            }
        }
    }
}

// 当迁移校验角色只生成了局部结果时，将其合回旧读区以供整块写出。
static void calc_rmw_parity_copy_parity(osd_rmw_stripe_t *stripes, int pg_size, int pg_minsize,
    osd_num_t *read_osd_set, osd_num_t *write_osd_set, uint32_t chunk_size, uint32_t start, uint32_t end)
{
    // 仅在集合不同且确有新校验数据时检查是否还需要拼接。
    if (write_osd_set != read_osd_set && end != 0)
    {
        // 这里只检查校验角色，数据角色已在编码前完成合并。
        for (int role = pg_minsize; role < pg_size; role++)
        {
            // 仅局部校验迁往有效新位置才需要回拷，通常迁移已在规划时扩大到整块。
            if (write_osd_set[role] != read_osd_set[role] && write_osd_set[role] != 0 && (start != 0 || end != chunk_size))
            {
                // Copy new parity into the read buffer to write it back
                // 按校验区间相对旧读起点的偏移覆盖旧校验，其余字节保持原值。
                memcpy(
                    (uint8_t*)stripes[role].read_buf + start - stripes[role].read_start,
                    stripes[role].write_buf,
                    end - start
                );
                // 后续写操作改用拼接后的完整校验块和整块范围。
                stripes[role].write_buf = stripes[role].read_buf;
                stripes[role].write_start = 0;
                stripes[role].write_end = chunk_size;
            }
        }
    }
#ifdef RMW_DEBUG
    printf("calc_rmw_parity:\n");
    for (int role = 0; role < pg_size; role++)
    {
        auto & s = stripes[role];
        printf(
            "Tr=%ju Tw=%ju Q=%x-%x R=%x-%x W=%x-%x Rb=%jx Wb=%jx\n",
            read_osd_set[role], write_osd_set[role],
            s.req_start, s.req_end,
            s.read_start, s.read_end,
            s.write_start, s.write_end,
            (uint64_t)s.read_buf,
            (uint64_t)s.write_buf
        );
    }
#endif
}

// 在旧读完成后恢复 XOR 缺片、合并请求，并计算单个校验角色的新内容。
void calc_rmw_parity_xor(osd_rmw_stripe_t *stripes, int pg_size, osd_num_t *read_osd_set, osd_num_t *write_osd_set,
    uint32_t chunk_size, uint32_t bitmap_size)
{
    // 将每块位图字节数换算成每位表示的数据字节数，未启用时避免除零。
    uint32_t bitmap_granularity = bitmap_size > 0 ? chunk_size / bitmap_size / 8 : 0;
    // 单校验布局的最后一个角色存放异或值，其余位置均为数据。
    int pg_minsize = pg_size-1;
    // 先用同一旧版本的来源恢复缺片，避免混入请求的新字节。
    reconstruct_stripes_xor(stripes, pg_size, bitmap_size);
    // 初始空范围允许公共准备逻辑区分无校验需求和整块重算。
    uint32_t start = 0, end = 0;
    // 恢复之后再更新位图和迁移写区，并取得本次应计算的校验范围。
    calc_rmw_parity_copy_mod(stripes, pg_size, pg_minsize, read_osd_set, write_osd_set, chunk_size, bitmap_granularity, start, end);
    // 校验角色有写目标且范围非空时才访问其输出缓冲区。
    if (write_osd_set[pg_minsize] != 0 && end != 0)
    {
        // Calculate new parity (XOR k+1)
        // 末位保存校验结果，prev 区分等待首个来源和已有累积结果两种阶段。
        int parity = pg_minsize, prev = -2;
        // 每个数据角色都贡献修改后的内容，不能只异或本次命中的角色。
        for (int other = 0; other < pg_minsize; other++)
        {
            // 先保存首个数据角色，等待下一角色一起初始化校验输出。
            if (prev == -2)
            {
                prev = other;
            }
            else
            {
                // 每轮重新收集两个输入的片段数，允许双方边界不同。
                int n1 = 0, n2 = 0;
                // 单个角色最多拆成旧前缀、新数据和旧后缀三段。
                buf_len_t xor1[3], xor2[3];
                // 已有部分校验时，将其作为连续的第一个输入继续累加。
                if (prev == -1)
                {
                    // 复用校验写区中的已有结果，避免为每个角色分配中间块。
                    xor1[n1++] = { .buf = stripes[parity].write_buf, .len = end-start };
                    // 位图按相同顺序原地异或，长度独立于本次数据修改范围。
                    memxor(stripes[parity].bmp_buf, stripes[other].bmp_buf, stripes[parity].bmp_buf, bitmap_size);
                }
                else
                {
                    // 第一对数据角色直接生成初始校验位图。
                    memxor(stripes[prev].bmp_buf, stripes[other].bmp_buf, stripes[parity].bmp_buf, bitmap_size);
                    // 从首个角色提取修改后的片段序列，作为首次异或的左侧输入。
                    get_old_new_buffers(stripes[prev], start, end, xor1, n1);
                    // 下一轮开始使用校验输出本身作为累积输入。
                    prev = -1;
                }
                // 当前角色按新写优先的顺序提供另一侧的完整计算范围。
                get_old_new_buffers(stripes[other], start, end, xor2, n2);
                // 跨越两侧不同的片段边界，将结果连续写到校验输出区。
                xor_multiple_buffers(xor1, n1, xor2, n2, stripes[parity].write_buf, end-start);
            }
        }
    }
    // 检查校验迁移是否仍需合回整块，随后由主写路径消费最终写区。
    calc_rmw_parity_copy_parity(stripes, pg_size, pg_minsize, read_osd_set, write_osd_set, chunk_size, start, end);
}

// 根据实际可写的校验角色选择编码行，分段生成纠删码校验数据及整份位图。
void calc_rmw_parity_ec(osd_rmw_stripe_t *stripes, int pg_size, int pg_minsize,
    osd_num_t *read_osd_set, osd_num_t *write_osd_set, uint32_t chunk_size, uint32_t bitmap_size)
{
    // 根据块和位图的字节数求出每一位覆盖的范围，未启用位图时取零。
    uint32_t bitmap_granularity = bitmap_size > 0 ? chunk_size / bitmap_size / 8 : 0;
    // 借用 PG 初始化时登记的编码矩阵，后续可能只选取其中部分校验行。
    reed_sol_matrix_t *matrix = get_ec_matrix(pg_size, pg_minsize);
    // 在任何新数据或位图覆盖旧内容之前，先解码需要的旧数据角色。
    reconstruct_stripes_ec(stripes, pg_size, pg_minsize, bitmap_size);
    uint32_t start = 0, end = 0;
    // 合并迁移数据、设置新写位图，并取得所有校验输出共享的块内范围。
    calc_rmw_parity_copy_mod(stripes, pg_size, pg_minsize, read_osd_set, write_osd_set, chunk_size, bitmap_granularity, start, end);
    // 空校验范围无需构造输入序列，数据角色的迁移准备仍已完成。
    if (end != 0)
    {
        // 统计真正需要输出的校验行数，避免给空位置生成无用结果。
        int write_parity = 0;
        // 先假定可写校验行构成原矩阵的连续前缀。
        bool is_seq = true;
        // 从末尾反向扫描，允许跳过尾部缺失行，但识别已选行之前的空洞。
        for (int i = pg_size-1; i >= pg_minsize; i--)
        {
            // 每个非零目标对应一个压紧后的校验输出指针。
            if (write_osd_set[i] != 0)
                write_parity++;
            // 已发现更靠后的可写角色时，当前空位会使原矩阵前缀与输出错位。
            else if (write_parity != 0)
                is_seq = false;
        }
        // 有实际校验目标时才准备矩阵、数据片段和编码器指针。
        if (write_parity > 0)
        {
            // First get the coding matrix or sub-matrix
            // 按编译后端选择展开的 ISA-L 表或 Jerasure 的整数系数矩阵。
            void *matrix_data =
#ifdef WITH_ISAL
                matrix->isal_data;
#else
                matrix->je_data;
#endif
            // 可写角色不是校验行前缀时，必须按实际输出顺序重新选行。
            if (!is_seq)
            {
                // We need a coding sub-matrix
                // 用固定宽度的缺失位图区分不同的校验输出组合。
                std::array<uint8_t, 32> missing_parity = {};
                // 将绝对角色编号换算成从首个校验角色开始的相对位号。
                for (int i = pg_minsize; i < pg_size; i++)
                {
                    // 没有目标的校验行置一，编码时将从矩阵和输出数组中同时剔除。
                    if (!write_osd_set[i])
                        missing_parity[(i-pg_minsize) >> 3] |= (1 << ((i-pg_minsize) & 0x7));
                }
                // 同一规格下缺失校验位置相同即可复用紧凑矩阵。
                auto sub_it = matrix->subdata.find(missing_parity);
                // 首次遇到该目标组合时才分配并复制所需的编码行。
                if (sub_it == matrix->subdata.end())
                {
                    // 每列的存储宽度取决于后端，ISA-L 还需要使用实际探测的表项宽度。
                    int item_size =
#ifdef WITH_ISAL
                        matrix->isal_item_size;
#else
                        sizeof(int);
#endif
                    // 每个可写角色保留完整的 k 列系数，未写出的角色不占空间。
                    void *subm = malloc_or_die(item_size * write_parity * pg_minsize);
                    // 原始行号随角色推进，紧凑行号只在真正复制一行后增加。
                    for (int i = pg_minsize, j = 0; i < pg_size; i++)
                    {
                        // 只复制存在写目标的校验行，保持与输出指针相同的顺序。
                        if (write_osd_set[i])
                        {
                            // 从原矩阵的相对校验行复制整行系数到下一个连续槽位。
                            memcpy((uint8_t*)subm + item_size*pg_minsize*j, (uint8_t*)matrix_data + item_size*pg_minsize*(i-pg_minsize), item_size*pg_minsize);
                            j++;
                        }
                    }
                    // 子矩阵归入共享缓存，随后由最后一个规格引用负责回收。
                    matrix->subdata[missing_parity] = subm;
                    // 本次数据和位图编码都改用刚选出的校验行。
                    matrix_data = subm;
                }
                else
                    // 缓存命中后直接使用相同输出组合的紧凑表。
                    matrix_data = sub_it->second;
            }
            // Calculate new coding chunks
            // 每个数据角色最多提供三段新旧内容，校验角色只需一个连续输出段。
            buf_len_t bufs[pg_size][3];
            // 分别记录各角色的有效片段数和下一次编码使用的片段下标。
            int nbuf[pg_size], curbuf[pg_size];
            // 各角色独立保存当前片段在块内的起点，用于换算公共游标。
            uint32_t positions[pg_size];
            // 编码器要求前 k 项是数据输入，后续紧排实际可写的校验输出。
            void *data_ptrs[pg_size];
            // 清空各角色的片段状态，未选中的校验位置不会获得有效指针。
            for (int i = 0; i < pg_size; i++)
            {
                data_ptrs[i] = NULL;
                nbuf[i] = 0;
                curbuf[i] = 0;
            }
            // 为每个数据角色建立覆盖共同校验区间的有序输入片段。
            for (int i = 0; i < pg_minsize; i++)
            {
                // 新写覆盖旧读的重叠部分，保留其前后仍需参与编码的旧字节。
                get_old_new_buffers(stripes[i], start, end, bufs[i], nbuf[i]);
                // 所有输入从相同块内偏移开始，后续可各自跨越不同片段边界。
                positions[i] = start;
            }
            // 按校验行顺序登记输出，确保与完整矩阵或子矩阵中的行一一对应。
            for (int i = pg_minsize; i < pg_size; i++)
            {
                // 无目标的角色既不参与分段，也不能占用编码器的输出指针。
                if (write_osd_set[i] != 0)
                {
                    // 校验输出已在工作区前缀连续分配，不需要像数据输入那样拼接。
                    bufs[i][nbuf[i]++] = { .buf = stripes[i].write_buf, .len = end-start };
                    positions[i] = start;
                }
            }
            // 公共游标指向所有角色尚未完成编码的第一个字节。
            uint32_t pos = start;
            // 每轮只处理所有参与角色都能连续访问的一段，直到公共范围结束。
            while (pos < end)
            {
                // 先以整体终点为上限，再用各角色最近的片段边界缩短本轮。
                uint32_t next_end = end;
                // i 保留角色编号，j 跳过缺失校验位置以生成紧凑的指针数组。
                for (int i = 0, j = 0; i < pg_size; i++)
                {
                    // 全部数据角色都必须参与，校验角色仅保留本轮实际写出的部分。
                    if (i < pg_minsize || write_osd_set[i] != 0)
                    {
                        // 检查当前角色仍有有效片段且已绑定真实缓冲区。
                        assert(curbuf[i] < nbuf[i]);
                        assert(bufs[i][curbuf[i]].buf);
                        // 将公共偏移换算成当前片段内的相对地址，供本轮编码使用。
                        data_ptrs[j++] = (uint8_t*)bufs[i][curbuf[i]].buf + pos-positions[i];
                        // 由片段起点和有效长度求出该角色可连续访问到的终点。
                        uint32_t this_end = bufs[i][curbuf[i]].len + positions[i];
                        // 任一角色先到边界都必须结束本轮，避免越过独立的内存片段。
                        if (next_end > this_end)
                            next_end = this_end;
                    }
                }
                // 每轮必须至少消费一个字节，零长片段会令公共游标无法推进。
                assert(next_end > pos);
                // 本轮指针已固定，提前为下一轮更新恰好耗尽的各角色片段。
                for (int i = 0; i < pg_size; i++)
                {
                    // 只推进已经加入编码指针数组的角色，跳过无输出的校验位置。
                    if (i < pg_minsize || write_osd_set[i] != 0)
                    {
                        uint32_t this_end = bufs[i][curbuf[i]].len + positions[i];
                        // 只有到达当前片段终点的角色才需要切换，其他角色继续复用原片段。
                        if (next_end >= this_end)
                        {
                            // 下一片段从当前终点开始，索引和起点必须一同推进。
                            positions[i] += bufs[i][curbuf[i]].len;
                            curbuf[i]++;
                        }
                    }
                }
#ifdef WITH_ISAL
                // ISA-L 使用选好的系数表，在本轮公共长度内直接生成各校验输出。
                ec_encode_data(
                    next_end-pos, pg_minsize, write_parity, (uint8_t*)matrix_data,
                    (uint8_t**)data_ptrs, (uint8_t**)data_ptrs+pg_minsize
                );
#else
                // Jerasure 对相同的输入和输出布局应用整数系数矩阵。
                jerasure_matrix_encode(
                    pg_minsize, write_parity, OSD_JERASURE_W, (int*)matrix_data,
                    (char**)data_ptrs, (char**)data_ptrs+pg_minsize, next_end-pos
                );
#endif
                // 同步编码返回后，本轮区间已经写入输出，可以继续下一段。
                pos = next_end;
            }
            // 数据编码完成后按相同角色顺序重建指针数组，改为处理完整位图。
            for (int i = 0, j = 0; i < pg_size; i++)
            {
                // 位图输入和输出必须使用与数据编码完全相同的矩阵列和行。
                if (i < pg_minsize || write_osd_set[i] != 0)
                    data_ptrs[j++] = stripes[i].bmp_buf;
            }
#ifdef WITH_ISAL
            // ISA-L 直接对每个角色的整份位图计算相应校验位图。
            ec_encode_data(
                bitmap_size, pg_minsize, write_parity, (uint8_t*)matrix_data,
                (uint8_t**)data_ptrs, (uint8_t**)data_ptrs+pg_minsize
            );
#else
            // 位图可能紧密排列而未对齐，通过中转封装满足 Jerasure 的地址要求。
            jerasure_matrix_encode_unaligned(
                pg_minsize, write_parity, OSD_JERASURE_W, (int*)matrix_data,
                (char**)data_ptrs, (char**)data_ptrs+pg_minsize, bitmap_size
            );
#endif
        }
    }
    // 最后检查局部校验迁移的拼接需要，返回时各写区供上游提交子操作。
    calc_rmw_parity_copy_parity(stripes, pg_size, pg_minsize, read_osd_set, write_osd_set, chunk_size, start, end);
}

// Generate subsets of k items each in {0..n-1}
// 初始化巡检所用的第一组 k 个递增来源下标。
static bool first_combination(int *subset, int k, int n)
{
    // 候选总数不足时不存在能够组成恢复输入的组合。
    if (k > n)
        return false;
    // 从最小的 k 个不同下标开始，后续按字典序枚举。
    for (int i = 0; i < k; i++)
        subset[i] = i;
    return true;
}

// 原地推进到下一组严格递增的来源下标，全部耗尽时返回假。
static bool next_combination(int *subset, int k, int n)
{
    // 从最右侧开始尝试增加下标，尽量保留当前组合的前缀。
    int pos = k-1;
    // 当前位不能再增大时向左进位，直到找到仍能容纳后缀的位置。
    while (true)
    {
        subset[pos]++;
        // 当前位置之后还要留出足够的不同下标，不能只检查是否达到 n。
        if (subset[pos] >= n-(k-1-pos))
        {
            // 最左位也无法继续增加，说明所有角色组合均已遍历。
            if (pos == 0)
                return false;
            // 向前一位进位，原有的右侧下标稍后统一重建。
            pos--;
        }
        else
            break;
    }
    // 把进位位置之后的下标恢复成最小合法连续序列，避免跳过组合。
    for (pos++; pos < k; pos++)
    {
        subset[pos] = subset[pos-1]+1;
    }
    return true;
}

// 估算从 n 个可用角色中取 k 个来源的组合数，供巡检限制枚举规模。
static uint64_t c_n_k(uint64_t n, uint64_t k)
{
    // 以乘积累积组合数，分子从 n 向下取，分母从 2 向上消去。
    uint64_t c = 1;
    uint64_t mul = n;
    uint64_t div = 2;
    // 分子只需乘到 k 加一，剩下的 k 阶乘已从公式中约去。
    while (mul > k)
    {
        // do some divisions on overflow
        // 下一次无符号乘法会回绕时，尝试提前除去尚未使用的分母因子。
        while ((c*mul)/mul != c && div <= (n-k))
        {
            // 每使用一个分母因子就推进除数，避免结尾再次扣除。
            c /= div;
            div++;
        }
        // divisions didn't help, return the overflown value
        // 提前约分仍无法容纳乘积时，以最大整数表示组合规模超出表示范围。
        if ((c*mul)/mul != c)
            return UINT64_MAX;
        // 当前乘法可表示后纳入分子，并移向下一个较小因子。
        c *= mul;
        mul--;
    }
    // 最后消去尚未使用的分母因子，得到用于阈值比较的计数。
    while (div <= (n-k))
    {
        c /= div;
        div++;
    }
    return c;
}

// 用候选的 k 个物理条目重建整个条带，再寻找能够独立印证它们的其他条目。
static std::vector<int> ec_check_combination(osd_rmw_stripe_t *stripes, int stripe_count,
    int *subset, int pg_size, int pg_minsize, bool is_xor,
    uint32_t chunk_size, uint32_t bitmap_size, std::vector<uint8_t>& tmp_buf)
{
    // 构造两个不同的虚拟位置集合，只借用读改写计算逻辑，不提交真实 I/O。
    osd_num_t fake_osd_set[pg_size], fake_osd_set_mod[pg_size];
    // 每个角色的新旧位置都设为不同的非零编号，以触发完整校验重算。
    for (int i = 0; i < pg_size; i++)
    {
        fake_osd_set[i] = i+1;
        fake_osd_set_mod[i] = i+2;
    }
    // 临时描述符按编码角色排列，与可能包含重复角色的巡检条目分开。
    osd_rmw_stripe_t brute_stripes[pg_size];
    // 清空上一候选可能涉及的请求范围和缺片状态，从空计划重新组装。
    memset(brute_stripes, 0, sizeof(osd_rmw_stripe_t)*pg_size);
    // 每个角色都按完整块检查，并在数据区之后安排独立的临时位图。
    for (int i = 0; i < pg_size; i++)
    {
        auto & bs = brute_stripes[i];
        // 巡检要比较整块内容，所有角色的恢复范围都从零延伸到块尾。
        bs.read_end = chunk_size;
        // 有位图时按角色切分暂存区，避免重新编码改写原巡检证据。
        if (bitmap_size)
            bs.bmp_buf = tmp_buf.data() + pg_size*chunk_size + i*bitmap_size;
    }
    // 将所选 k 个物理来源映射到各自的逻辑角色槽位。
    for (int i = 0; i < pg_minsize; i++)
    {
        // subset 保存原始巡检条目下标，不能直接当成编码角色号。
        auto & src = stripes[subset[i]];
        auto & bs = brute_stripes[src.role];
        // 复制来源位图，保留原始内容供候选重算完成后逐项比较。
        if (bitmap_size)
            memcpy(bs.bmp_buf, src.bmp_buf, bitmap_size);
        // 数据来源可以直接借用原始读区，校验输出随后另设临时空间。
        bs.write_buf = bs.read_buf = src.read_buf;
        // 临时槽位记录选中的原条目下标，实际编码角色由槽位位置确定。
        bs.role = subset[i];
    }
    // 为未选角色安排恢复空间，并隔离已选校验来源和重算输出。
    for (int i = 0; i < pg_size; i++)
    {
        auto & bs = brute_stripes[i];
        // 没有绑定来源的槽位必须由候选集合推导其完整内容。
        if (!bs.read_buf)
        {
            // missing chunks are recovered in read_bufs and write_bufs are used as source for parity
            // 标记缺失后，恢复逻辑不会把尚未填充的临时区当成已知来源。
            bs.missing = true;
            // 确认临时区包含该角色的整块槽位，避免恢复写出越界。
            assert(tmp_buf.size() >= (i+1)*chunk_size);
            // 恢复结果直接作为重算校验的输入，无需再复制一次。
            bs.read_buf = bs.write_buf = tmp_buf.data() + i*chunk_size;
        }
        // 已选校验角色既可能供解码读取，又会被重新编码，读写地址必须分开。
        else if (i >= pg_minsize)
        {
            // parity chunks are regenerated in their write_bufs, so use a temporary buffer
            assert(tmp_buf.size() >= (i+1)*chunk_size);
            // 将新校验写到临时槽位，保留原始校验数据以便核对。
            bs.write_buf = tmp_buf.data() + i*chunk_size;
        }
    }
    // 按实际池方案重建候选，保证比较使用与正常写入相同的编码规则。
    if (is_xor)
    {
        // XOR 候选只适用于恰有一个校验角色的布局。
        assert(pg_size == pg_minsize+1);
        // 借助虚拟迁移触发整块异或恢复与校验位图重算。
        calc_rmw_parity_xor(brute_stripes, pg_size, fake_osd_set, fake_osd_set_mod, chunk_size, bitmap_size);
    }
    else
    {
        // Mimic changed osd_set to force parity calculation
        // 用当前纠删码规格从候选来源恢复数据，再生成全部校验角色。
        calc_rmw_parity_ec(brute_stripes, pg_size, pg_minsize, fake_osd_set, fake_osd_set_mod, chunk_size, bitmap_size);
    }
    // 候选输入本身不能证明一致性，还需要至少一个其他条目与推导结果相符。
    bool matched_other = false;
    std::vector<int> good_set;
    // 逐个检查实际物理条目，使相同角色的多个副本也能分别得到结论。
    for (int i = 0; i < stripe_count; i++)
    {
        // 读失败或不存在的条目不具备可用于验证的完整内容。
        if (stripes[i].read_error || stripes[i].not_exists)
        {
            continue;
        }
        // 用实际角色号定位候选恢复出的内容，不能直接用物理条目下标定位。
        auto & bs = brute_stripes[stripes[i].role];
        // 非缺失槽位且读指针相同的条目是本次来源，只收录而不算额外印证。
        if (!bs.missing && bs.read_buf == stripes[i].read_buf)
        {
            // source chunk, mark OK
            good_set.push_back(i);
        }
        // 数据角色比较恢复读区，校验角色比较重算写区，启用位图时还须逐字节一致。
        else if (memcmp(stripes[i].role < pg_minsize ? bs.read_buf : bs.write_buf, stripes[i].read_buf, chunk_size) == 0 &&
            (!bitmap_size || memcmp(bs.bmp_buf, stripes[i].bmp_buf, bitmap_size) == 0))
        {
            // matching chunk, mark OK
            // 保存与候选相符的原始条目下标，供上游定位具体副本。
            good_set.push_back(i);
            // 已有来源之外的条目支持当前候选，同角色的其他副本也可满足此条件。
            matched_other = true;
        }
    }
    // 若只有选中的来源自身相符，清空结果以免将未经验证的集合当成正确答案。
    if (!matched_other)
    {
        good_set.clear();
    }
    return good_set;
}

// 统计候选集合覆盖的不同编码角色数，避免同一角色副本多就获得更高权重。
static int count_roles(osd_rmw_stripe_t *stripes, std::vector<int> & valid_chunks, int pg_size)
{
    // 每个逻辑角色只保留一个是否被匹配条目覆盖的标志。
    bool role_ok[pg_size];
    // 初始没有任何角色获得候选集合的支持。
    for (int i = 0; i < pg_size; i++)
    {
        role_ok[i] = false;
    }
    // 从原始条目下标取回角色号，重复副本只会重复设置同一个标志。
    for (int idx: valid_chunks)
    {
        role_ok[stripes[idx].role] = true;
    }
    int ok_count = 0;
    // 遍历角色标志而非物理副本列表，得到候选实际覆盖的角色数。
    for (int i = 0; i < pg_size; i++)
    {
        // 只有至少有一个匹配副本的角色才计入候选覆盖度。
        if (role_ok[i])
            ok_count++;
    }
    return ok_count;
}

// 从巡检结果中枚举可恢复的来源组合，返回具有一致性依据的物理条目下标。
std::vector<int> ec_find_good(osd_rmw_stripe_t *stripes, int stripe_count, int pg_size, int pg_minsize, bool is_xor,
    uint32_t chunk_size, uint32_t bitmap_size, uint64_t max_bruteforce, bool find_best)
{
    // 保存当前接受的条目集合，空集合也用于向巡检上游报告无法判定。
    std::vector<int> final_valid;
    // 比较候选时按不同角色数计分，避免重复副本放大同一份数据的影响。
    int final_roles = 0;
    // 每个角色保存内容不同的可用条目代表，供后面枚举同角色的分歧版本。
    std::vector<std::vector<int>> live_variants(pg_size);
    // 记录每条物理副本与哪个较早条目内容相同，减少重复来源组合。
    int eq_to[stripe_count];
    // 分别累计有可用内容的角色数和去重后的内容变体总数。
    int live_roles = 0, live_total = 0;
    // 尚未比较前每个条目都暂作为自己的等价类代表。
    for (int i = 0; i < stripe_count; i++)
    {
        eq_to[i] = i;
    }
    // 扫描所有物理副本，为每个逻辑角色建立可供恢复的内容候选。
    for (int i = 0; i < stripe_count; i++)
    {
        // 当前条目只有读取成功且确实存在时才能作为候选输入。
        if (!stripes[i].read_error && !stripes[i].not_exists)
        {
            // 该角色已经出现过可用内容时，再判断当前副本是否带来新的变体。
            if (live_variants[stripes[i].role].size() > 0)
            {
                // 与此前条目逐个比较，找到相同角色且内容相同的第一项即可停止。
                for (int j = 0; j < i; j++)
                {
                    // 同角色数据必须整块相同，存在位图时位图内容也必须相等。
                    if (stripes[j].role == stripes[i].role &&
                        memcmp(stripes[i].read_buf, stripes[j].read_buf, chunk_size) == 0 &&
                        (!bitmap_size || memcmp(stripes[i].bmp_buf, stripes[j].bmp_buf, bitmap_size) == 0))
                    {
                        // 沿用较早条目的代表下标，避免相同内容重复进入组合搜索。
                        eq_to[i] = eq_to[j];
                        break;
                    }
                }
            }
            else
            {
                // 首次获得该角色的可用内容时才增加独立角色数。
                live_roles++;
            }
            // 只有没有找到等价前项的条目才作为独立内容变体登记。
            if (eq_to[i] == i)
            {
                // 保存原数组下标，使后续重建和最终返回都能定位具体物理副本。
                live_variants[stripes[i].role].push_back(i);
                live_total++;
            }
        }
    }
    // 恰有 k 个角色却存在不同内容时，缺少额外角色帮助裁决分歧。
    if (live_roles == pg_minsize && live_total > pg_minsize)
    {
        // Nothing to validate and there are chunks with different data => object is inconsistent
        // 将无法判定的分歧交给上游按对象不一致处理。
        return std::vector<int>();
    }
    // 其余不超过 k 个可用角色的情况没有额外冗余可用于交叉验证。
    if (live_roles <= pg_minsize)
    {
        // Nothing to validate, just return all live chunks
        // 退化路径重新遍历原始条目，保留重复副本的下标。
        for (int i = 0; i < stripe_count; i++)
            // 此处只按 read_error 过滤，不单独排除带 not_exists 标记的条目。
            if (!stripes[i].read_error)
                final_valid.push_back(i);
        return final_valid;
    }
    // Try to locate errors using brute force if there isn't too many combinations
    // 阈值只限制不同角色的组合数量，同一组内部的内容变体仍会继续枚举。
    bool brute_force = c_n_k(live_roles, pg_minsize) <= max_bruteforce;
    // 分别保存角色组合、实际来源条目下标和每个所选角色当前使用的变体号。
    int combination[pg_minsize], subset[pg_minsize], subvar[pg_minsize];
    // To translate 0..live_roles into 0..pg_size
    // 将压紧后的可用角色序号映射回条带中的真实角色编号。
    int comb_to_subset[live_roles];
    // 按角色顺序填充映射，跳过没有可用内容的角色。
    for (int i = 0, r = 0; i < pg_size; i++)
    {
        // 每个具有至少一个变体的角色只在组合空间中占一个位置。
        if (live_variants[i].size() > 0)
            comb_to_subset[r++] = i;
    }
    // Select all combinations with items except the last one (== anything to compare)
    // 此时可用角色多于 k 个，从最靠前的 k 个角色开始尝试恢复。
    first_combination(combination, pg_minsize, live_roles);
    // 一次预留所有角色的整块数据和位图空间，供不同候选重复使用。
    std::vector<uint8_t> tmp_buf(pg_size*(chunk_size+bitmap_size));
    // 首个角色组合始终执行，是否继续枚举其他组合由搜索阈值决定。
    do
    {
        // Then loop over all subvariants (if some roles have multiple diverged variants of data)
        // 每换一组角色，都从这些角色各自的首个内容变体重新开始。
        for (int i = 0; i < pg_minsize; i++)
        {
            subvar[i] = 0;
        }
        // 逐一验证当前角色组合的全部变体搭配，直到所有位置都进位完毕。
        while (true)
        {
            // Transform combination[] + subvar[] into subset[]
            // 依次转换压紧角色号、真实角色号和变体号，得到实际来源条目。
            for (int i = 0; i < pg_minsize; i++)
            {
                subset[i] = live_variants[comb_to_subset[combination[i]]][subvar[i]];
            }
            // Check the combination
            // 由选出的 k 个来源重建整条带，再用其他物理副本核对数据和位图。
            auto valid_chunks = ec_check_combination(stripes, stripe_count, subset, pg_size, pg_minsize, is_xor, chunk_size, bitmap_size, tmp_buf);
            // The same set may be found from different points of view,
            // like 1 2 3 -> valid 4 5 and 1 3 4 -> valid 2 5
            // However, a set should never be a subset of another one
            // 只有得到额外条目印证的非空候选才参与最终集合的选择。
            if (valid_chunks.size() > 0)
            {
                // 按不同角色统计当前候选的覆盖度，供允许择优时比较。
                int valid_roles = count_roles(stripes, valid_chunks, pg_size);
                // 接受首个集合、相同集合，或在允许择优时覆盖严格更多角色的新集合。
                if (!final_valid.size() || final_valid == valid_chunks || find_best && valid_roles > final_roles)
                {
                    // 同步保存物理条目集合和角色覆盖数，作为下一候选的比较基准。
                    final_valid = valid_chunks;
                    final_roles = valid_roles;
                }
                // 不同集合未满足替换条件即视为歧义，即使新集合覆盖的角色更少也会退出。
                else
                {
                    // Ambiguity: we found multiple valid sets and don't know which one is correct
                    printf("Scrub found 2 different correct chunk subsets: OSD ");
                    for (int i = 0; i < final_valid.size(); i++)
                        printf(i > 0 ? ", %ju" : "%ju", stripes[final_valid[i]].osd_num);
                    printf(" and OSD ");
                    for (int i = 0; i < valid_chunks.size(); i++)
                        printf(i > 0 ? ", %ju" : "%ju", stripes[valid_chunks[i]].osd_num);
                    printf("\n");
                    // 放弃此前候选，避免上游根据有争议的结果标记具体坏副本。
                    final_valid.clear();
                    // 立即以空结果报告歧义，无须再尝试剩余组合。
                    return {};
                }
            }
            // Select next subvariant
            // 从第一个所选角色开始推进变体号，各位置的可选数量可以不同。
            int i = 0;
            // 当前角色的变体用完就归零并向下一角色进位。
            for (i = 0; i < pg_minsize; i++)
            {
                subvar[i]++;
                // 当前角色还有未尝试的变体时，保留其余高位并开始下一次验证。
                if (subvar[i] < live_variants[comb_to_subset[combination[i]]].size())
                    break;
                // 当前位已越界，下一次组合从该角色的首个变体重新开始。
                subvar[i] = 0;
            }
            // 进位越过全部 k 个角色说明本组变体已经穷尽。
            if (i >= pg_minsize)
                break;
        }
        // 角色组合数超出阈值时止于首组，不能把有限搜索当作全局唯一性证明。
        if (!brute_force)
        {
            // Do not attempt brute force if there are too many combinations because even
            // if we find it we won't be able to check that it's the only good one
            break;
        }
    // 在允许枚举时切换到下一组不同角色，直到所有合法组合耗尽。
    } while (next_combination(combination, pg_minsize, live_roles));
    // 将已接受的原始条目下标交还巡检，未找到相容集合时保持为空。
    return final_valid;
}
