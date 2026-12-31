// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#pragma once

#include "object_id.h"

// Magic numbers
// 主请求和副本请求共用此魔数，接收端据此进入请求解包路径。
#define SECONDARY_OSD_OP_MAGIC      0x2bd7b10325434553l
// 回复使用另一魔数，接收端随即按连接内编号查找已发送的请求。
#define SECONDARY_OSD_REPLY_MAGIC   0xbaa699b87b434553l
// Operation request / reply headers have fixed size after which comes data
// 收发双方先传完整的 128 字节头，再按操作类型传位图、数据或数组。
#define OSD_PACKET_SIZE             0x80
// Opcodes
// OSD 分派前检查操作码范围，零号不能作为有效请求。
#define OSD_OP_MIN                  1
// 主节点向保存目标分块的节点读取指定版本及其位图。
#define OSD_OP_SEC_READ             1
// 纠删码写入先产生可由后续稳定化或回滚处理的分块版本。
#define OSD_OP_SEC_WRITE            2
// 复制池的远端写走块存储的稳定写路径，稳定状态与同步落盘分别管理。
#define OSD_OP_SEC_WRITE_STABLE     3
// 请求对端同步本地块存储，供主节点汇合各成员的同步结果。
#define OSD_OP_SEC_SYNC             4
// 将批量指定的对象版本确认为稳定版本。
#define OSD_OP_SEC_STABILIZE        5
// 让对端按对象清单回退超出目标版本的未稳定写入。
#define OSD_OP_SEC_ROLLBACK         6
// 删除指定分块，清理旧位置时也使用此操作。
#define OSD_OP_SEC_DELETE           7
#define OSD_OP_TEST_SYNC_STAB_ALL   8
// 默认列举节点上的对象版本，设置主列表标志后改由主节点合并对象。
#define OSD_OP_SEC_LIST             9
// 建连后交换节点身份、协议版本和双方可用的传输特性。
#define OSD_OP_SHOW_CONFIG          10
// 客户端按映像偏移发起读取，位图专用读取也复用此操作码。
#define OSD_OP_READ                 11
// 由主节点协调单条带写入和所需的副本或校验块更新。
#define OSD_OP_WRITE                12
// 客户端向积累了未同步写入的主节点请求提交已完成的修改。
#define OSD_OP_SYNC                 13
// 主节点按条带处理删除，并根据池能力选择是否记录带版本的墓碑。
#define OSD_OP_DELETE               14
// 收到存活探测后直接回复零，无须访问块存储。
#define OSD_OP_PING                 15
// 批量取得多个对象版本的位图，避免逐个读取数据块。
#define OSD_OP_SEC_READ_BMP         16
// 由主节点核对条带各位置的数据，识别损坏或无法判定正确方的副本。
#define OSD_OP_SCRUB                17
#define OSD_OP_DESCRIBE             18
// 主节点通过此操作在对端登记或释放指定 PG 的归属。
#define OSD_OP_SEC_LOCK             19
// write a versioned tombstone (deleted-marker) on the secondary OSD
// 写入可参与版本比较的删除记录，避免旧副本重新上线后被当成有效数据。
#define OSD_OP_SEC_TOMBSTONE        20
// tombstone cleanup, internal op, never accepted from clients
// 清理引擎只允许本机内部请求进入该分支，外部请求返回 -EINVAL。
#define OSD_OP_TOMB_CLEANUP         21
// 操作码上界只限定分派范围，内部操作还要单独检查请求来源。
#define OSD_OP_MAX                  21
// 主读写删除和副本读写的长度上限为 64 MiB，另须满足粒度与条带约束。
#define OSD_RW_MAX                  64*1024*1024
// 连接配置应答携带该版本，对端检查不匹配时不能按当前布局继续通信。
#define OSD_PROTOCOL_VERSION        1

// 标识恢复产生的子操作，使对端可按恢复限速配置安排执行和应答。
#define OSD_OP_RECOVERY_RELATED     (uint32_t)1
// 跳过 PG 持有者核对，池不存在或正在重分片时仍会失败。
#define OSD_OP_IGNORE_PG_LOCK       (uint32_t)2
// 请求按位图粒度附带每块的快照来源序号，供客户端选择对应层的密钥。
#define OSD_OP_RETURN_CHAIN         (uint32_t)4

// Memory alignment for direct I/O (usually 512 bytes)
#ifndef DIRECT_IO_ALIGNMENT
#define DIRECT_IO_ALIGNMENT 512
#endif

// Constants for osd_reply_describe_item_t.loc_bad
// 该位置保存旧版本，构造当前版本的读取集合时应排除它。
#define LOC_OUTDATED 1
// 标识读错或校验发现的损坏位置，选取读取来源时优先避开。
#define LOC_CORRUPTED 2
// 副本内容互相矛盾且暂时无法判定哪一份正确。
#define LOC_INCONSISTENT 4
// A copy that is a versioned tombstone: recorded absence, not data
// 该位置保存的是目标版本的删除标记，清理时须与旧数据位置区分。
#define LOC_TOMB 8

// 请求主节点返回单个 PG 的去重对象清单，回复也用此位确认语义。
#define OSD_LIST_PRIMARY 1
// 告知客户端当前节点能够报告删除时未覆盖的离线成员。
#define OSD_DEL_SUPPORT_LEFT_ON_DEAD 1
// 本次删除可能在离线节点留下副本，客户端可读取头内附带的节点清单。
#define OSD_DEL_LEFT_ON_DEAD         2

// 申请或更新对端 PG 锁，其他主节点已占用时返回 -EBUSY。
#define OSD_SEC_LOCK_PG 1
// 只有请求节点与已登记的持有者相同才会移除锁记录。
#define OSD_SEC_UNLOCK_PG 2

// Error priority: others > EPERM > EIO > EDOM > ENOSPC > EPIPE > EAGAIN
// 多个分片失败时仅以更高优先级覆盖已有错误，零表示尚无错误，未列出的非零值优先。
#define ERR_PRIO(e) (((e) == -EPERM ? 6 : ((e) == -EIO ? 5 : ((e) == -EDOM ? 4 : ((e) == -ENOSPC ? 3 : ((e) == -EPIPE ? 2 : ((e) == -EAGAIN ? 1 : (!(e) ? 0 : 10))))))))

// common request and reply headers
// 所有请求共享这段紧凑前缀，接收端先读它再选择操作专用字段。
struct __attribute__((__packed__)) osd_op_header_t
{
    // magic & protocol version
    // 请求魔数决定报文方向，具体协议版本另在建连配置中核对。
    uint64_t magic;
    // operation id
    // 出站时按连接递增分配，启用顺序检查的对端会核对下一个编号。
    uint64_t id;
    // operation type
    // 决定固定头的解释方式、后续负载大小以及 OSD 的执行入口。
    uint64_t opcode;
};

// OSD 收尾时将结果和原请求标识写入公共回复前缀。
struct __attribute__((__packed__)) osd_reply_header_t
{
    // magic & protocol version
    // 接收端看到回复魔数后转向在途请求表，不再创建新的业务请求。
    uint64_t magic;
    // operation id
    // 回显原编号以取回原请求的缓冲区和回调，找不到对应项时终止收包。
    uint64_t id;
    // operation type
    // 回显请求类型，使接收端能按读、列举或配置交换等规则接收负载。
    uint64_t opcode;
    // return value
    // 负值传递错误，成功值依操作表示字节数、条目数或无负载的零。
    int64_t retval;
};

// read or write to the secondary OSD
// 主节点将逻辑条带拆成分块后，用这组字段请求远端块存储读写。
struct __attribute__((__packed__)) osd_op_sec_rw_t
{
    // 操作码区分读、普通写与稳定写，三者共用下方布局。
    osd_op_header_t header;
    // object
    // 发送方把分块角色并入条带起点，副本据此核对 PG 并查找本地对象。
    object_id oid;
    // read/write version (automatic or specific)
    // FIXME deny values close to UINT64_MAX
    // 直接传给块存储的读写版本，主节点可让同一次条带读取固定到相同版本。
    uint64_t version;
    // offset
    // 从该分块起点计算的字节偏移，不能直接填入映像内的全局偏移。
    uint32_t offset;
    // length
    // 仅计本次分块数据的字节数，零长度读取仍可取得位图。
    uint32_t len;
    // bitmap/attribute length - bitmap comes after header, but before data
    // 写请求先传这些字节的位图再传数据，非零时副本把位图交给块存储。
    uint32_t attr_len;
    // OSD_OP_RECOVERY_RELATED, OSD_OP_IGNORE_PG_LOCK
    // 传递恢复标记和验锁选项，副本在提交读写前核对该对象的访问条件。
    uint32_t flags;
};

// 副本完成块存储读写后，除结果长度外还返回实际命中的版本。
struct __attribute__((__packed__)) osd_reply_sec_rw_t
{
    // 主节点按子请求预期长度判断成功，失败值参与整批错误汇总。
    osd_reply_header_t header;
    // for reads and writes: assigned or read version number
    // 由块存储回调填入，主节点可据此核对各分块是否读到一致版本。
    uint64_t version;
    // for reads: bitmap/attribute length (just to double-check)
    // 成功读取时为实际位图字节数，失败时置零，接收端核对预留空间。
    uint32_t attr_len;
    // 显式保留四字节填充，避免把空余位置解释为位图内容。
    uint32_t pad0;
};

// delete object on the secondary OSD
// 普通删除和写墓碑共用对象与版本参数，分别映射到两种块存储操作。
struct __attribute__((__packed__)) osd_op_sec_del_t
{
    // 由操作码选择移除分块或保留带版本的删除标记。
    osd_op_header_t header;
    // object
    // 精确指定要删除的映像、条带和角色，也用于副本侧验锁。
    object_id oid;
    // delete version (automatic or specific)
    // 删除版本原样交给块存储，墓碑靠该版本与重新出现的旧数据比较。
    uint64_t version;
    // OSD_OP_RECOVERY_RELATED, OSD_OP_IGNORE_PG_LOCK
    // 恢复清理可携带恢复标记，验锁失败时不会提交删除。
    uint32_t flags;
    // 固定删除参数尾部的保留空间，不计入对象版本。
    uint32_t pad0;
};

// 远端删除和墓碑写入都从同一回复视图取得执行结果。
struct __attribute__((__packed__)) osd_reply_sec_del_t
{
    // 以公共返回值判断删除是否成功，再解释版本字段。
    osd_reply_header_t header;
    // 副本在释放块存储请求前复制其返回的删除版本。
    uint64_t version;
};

// sync to the secondary OSD
// 主节点要求指定成员同步其块存储，无须逐个列出对象。
struct __attribute__((__packed__)) osd_op_sec_sync_t
{
    // 公共头标识这一次节点级同步，供发起方汇总各节点应答。
    osd_op_header_t header;
    // OSD_OP_RECOVERY_RELATED, OSD_OP_IGNORE_PG_LOCK
    // 可携带恢复属性，副本同步分支不按单个对象执行 PG 验锁。
    uint32_t flags;
    // 显式留出同步标志后的四字节空位。
    uint32_t pad0;
};

// 节点级同步只回报执行状态，不附对象版本数组。
struct __attribute__((__packed__)) osd_reply_sec_sync_t
{
    // 块存储同步完成后回填结果，主节点还须等待其他参与成员。
    osd_reply_header_t header;
};

// stabilize or rollback objects on the secondary OSD
// 稳定化和回滚都在固定头之后携带一批对象及其目标版本。
struct __attribute__((__packed__)) osd_op_sec_stab_t
{
    // 操作码决定将清单中的版本确认为稳定还是回退到该版本。
    osd_op_header_t header;
    // obj_ver_id array length in bytes
    // 网络上传数组总字节数，副本除以单项大小后才得到块存储所需的项数。
    uint64_t len;
    // OSD_OP_RECOVERY_RELATED, OSD_OP_IGNORE_PG_LOCK
    // 同一组选项用于逐项验锁，任一对象不满足条件就以 -EPIPE 结束整批。
    uint32_t flags;
    // 清单放在完整固定头之后，此处仅为保留字段。
    uint32_t pad0;
};
// 回滚复用稳定化的数组布局，发送方只需切换操作码及目标版本。
typedef osd_op_sec_stab_t osd_op_sec_rollback_t;

// 批量稳定化统一返回整批状态，不逐项附回执行结果。
struct __attribute__((__packed__)) osd_reply_sec_stab_t
{
    // 恢复限速可能在提交完成后推迟这份应答，主节点须等回包再推进。
    osd_reply_header_t header;
};
// 回滚同样只通过公共回复头交付整批结果。
typedef osd_reply_sec_stab_t osd_reply_sec_rollback_t;

// bulk read bitmaps from a secondary OSD
// 通过对象版本数组批量查询位图，省去传输各对象的数据正文。
struct __attribute__((__packed__)) osd_op_sec_read_bmp_t
{
    // 以专用操作码区分批量位图查询与单个分块读取。
    osd_op_header_t header;
    // obj_ver_id array length in bytes
    // 请求字节数除以版本键大小得到查询项数，每项对应一个固定宽度的回复槽。
    uint64_t len;
    // OSD_OP_RECOVERY_RELATED, OSD_OP_IGNORE_PG_LOCK
    // 副本逐个核对对象所属 PG，失败时释放临时结果并返回 -EPIPE。
    uint32_t flags;
};

// 回复按原查询顺序排列，每项先放八字节版本号，再放一份对象位图。
struct __attribute__((__packed__)) osd_reply_sec_read_bmp_t
{
    // retval is payload length in bytes. payload is {version,bitmap}[]
    // 成功值是所有回复槽的总字节数，缺失对象的槽预先清零以表示无有效范围。
    osd_reply_header_t header;
};

// show configuration and remember peer information
// 建连时交换身份和可选能力，接收方据此记录对端编号及传输选项。
struct __attribute__((__packed__)) osd_op_show_config_t
{
    // 配置交换沿用普通请求编号，回复仍由原连接的回调接收。
    osd_op_header_t header;
    // JSON request length
    // 请求 JSON 按序列化后的字节数发送，零表示没有附加配置。
    uint64_t json_len;
};

// 对端返回协议版本、块大小和位图粒度等连接兼容性信息。
struct __attribute__((__packed__)) osd_reply_show_config_t
{
    // 成功值包含回复 JSON 末尾的空字符，发起方去掉该字节后解析。
    osd_reply_header_t header;
};

// list objects on replica
// 对账可直接列举副本版本，客户端也可请求主节点合并单组对象清单。
struct __attribute__((__packed__)) osd_op_sec_list_t
{
    // 两种列举方式共用 SEC_LIST 操作码，由下方标志选择执行路径。
    osd_op_header_t header;
    // placement group total number and total count
    // 前者为从一开始的目标组号，后者为映射总组数，转交块存储时组号减一。
    pg_num_t list_pg, pg_count;
    // size of an area that maps to one PG continuously
    // 指定连续映射到同一 PG 的字节跨度，主列表传非零值时须与池配置一致。
    uint64_t pg_stripe_size;
    // inode range (used to select pools)
    // 完整 inode 界定扫描范围，主列表要求上下界指向同一池内的同一映像。
    uint64_t min_inode, max_inode;
    // min/max oid stripe, added after inodes for backwards compatibility
    // also for backwards compatibility, max_stripe=UINT64_MAX means 0 and 0 means UINT64_MAX O_o
    // 与首尾 inode 拼成对象键边界，常规列表把零上界扩展到该映像末尾。
    uint64_t min_stripe, max_stripe;
    // max stable object count
    // 限制副本返回的稳定对象数，主节点合并列表要求此值为零。
    uint32_t stable_limit;
    // flags - OSD_LIST_PRIMARY or 0
    // for OSD_LIST_PRIMARY, only a single-PG listing is allowed
    // 设置主列表位后，改由主节点合并本地清单和可能只在其他成员上的异常对象。
    uint64_t flags;
};

// 回复用计数划分版本数组的不同区段，主列表则返回去重后的对象键。
struct __attribute__((__packed__)) osd_reply_sec_list_t
{
    // 成功值为数组元素总数，接收端乘以版本键大小并检查溢出后分配空间。
    osd_reply_header_t header;
    // stable object version count. header.retval = total object version count
    // FIXME: maybe change to the number of bytes in the reply...
    // 普通列表前面这些项已稳定，主列表把全部去重结果计入此数。
    uint64_t stable_count;
    // flags - OSD_LIST_PRIMARY or 0
    // 主节点置位以确认已执行合并，调用者据此识别返回清单的语义。
    uint64_t flags;
    // count of trailing tombstone entries in the reply list (new in tombstone support).
    // Reply layout is [stable][unstable][tombstones]: entries in
    // [retval-tombstone_count .. retval) are versioned tombstones. Old OSDs report 0.
    // 从总数减去此值即可找到尾部墓碑起点，避免把已删除对象当成现存数据。
    uint64_t tombstone_count;
};

// read, write or delete command for the primary OSD (must be within individual stripe)
// 客户端为每个逻辑条带构造一份主请求，OSD 再按本地池配置复算目标 PG。
struct __attribute__((__packed__)) osd_op_rw_t
{
    // 主读、写、删除共用此布局，位图读取也以主读操作发送。
    osd_op_header_t header;
    // inode
    // 指向本次实际读取或修改的映像，沿快照链继续读时可切换到父 inode。
    uint64_t inode;
    // offset
    // 映像内起始字节偏移，主节点向下对齐到逻辑条带后再计算分块范围。
    uint64_t offset;
    // length. 0 means to read all bitmaps of the specified range, but no data.
    // 数据字节数须按位图粒度对齐且不得跨条带，读请求填零时只取位图。
    uint32_t len;
    // flags
    // OSD_OP_RETURN_CHAIN for chained reads: return parent number in chain for each block
    // read_chain size comes after bitmap, takes 0 bytes / 1 byte / 2 byte / 4 byte per each block,
    // depending on the number of parent inodes (0 parents = 0 bytes, up to 255 parents = 1 byte, etc)
    // 加密快照读可要求返回每块的来源层，来源序号紧随位图一起传输。
    uint32_t flags;
    // inode metadata revision for chained reads
    // 读请求填非零修订号才进入同池链检查，元数据缺失或修订不符时返回 -EPIPE。
    uint64_t meta_revision;
    // object version for atomic "CAS" (compare-and-set) writes
    // writes and deletes fail with -EINTR if object version differs from (version-1)
    // 零关闭条件版本检查，非零时要求实际版本恰为请求值减一，否则返回 -EINTR。
    uint64_t version;

    // 根据含当前映像的总层数，统一计算收发双方每个来源序号占用的字节数。
    static inline size_t chain_info_bytes(size_t chain_size)
    {
        // 没有可选父层时，各块的来源无需额外标识。
        if (chain_size <= 1)
            // 位图后不再预留来源数组。
            return 0;
        // 层号从零开始，恰好 256 层时最大序号仍为 255。
        if (chain_size <= 256)
            // 每个请求块用一个字节记录来源层。
            return 1;
        // 超过单字节容量后，只要最大层号不超过 65535 就可用双字节。
        if (chain_size <= 65536)
            // 收发两端按每块两字节计算附加长度。
            return 2;
        // 更长的链使用四字节序号，避免截断高位。
        return 4;
    }
};

// 主读写回复把数据长度、附加位图长度和对象版本分开传递。
struct __attribute__((__packed__)) osd_reply_rw_t
{
    // 读写成功时返回本片数据字节数，客户端按原请求长度核对。
    osd_reply_header_t header;
    // for reads: bitmap length
    // 读数据之前的附加字节总数，要求来源序号时还包含逐块的链信息。
    uint32_t bitmap_len;
    // 显式填充使版本字段保持约定的报文偏移。
    uint32_t pad0;
    // for reads and writes: object version
    // 返回本条带的对象版本，客户端跨多个条带时不把其中一个版本当作整体版本。
    uint64_t version;
};

// 删除回复在固定头内报告离线节点可能残留的数据。
struct __attribute__((__packed__)) osd_reply_del_t
{
    // 删除执行结果与离线残留提示分开，成功也可能需要关注未覆盖的节点。
    osd_reply_header_t header;
    // OSD_DEL_SUPPORT_LEFT_ON_DEAD and/or OSD_DEL_LEFT_ON_DEAD or 0
    // 分别标识节点支持残留报告以及本次确实可能存在残留。
    uint32_t flags;
    // for deletes, if flags & OSD_DEL_LEFT_ON_DEAD:
    // count of OSDs from which the object could be not deleted
    // these come directly after this del_left_on_dead_list_size as uint32_t[]
    // FIXME it's kind of a hack and will be removed in the future, when Vitastor will
    // have 'atomic deletions', i.e. when it will be able to remember deleted objects
    // and complete deletions automatically after extra OSDs are started
    // 未启用墓碑时按头部剩余容量截取离线 OSD 编号，计数单位为 uint32_t 项。
    uint32_t left_on_dead_count;
};

// sync to the primary OSD. semantics:
// 1) any non-synced write may disappear on OSD restart. even if it's a CAS write.
// 2) sync only guarantees to commit completed writes, not in-progress ones.
// 3) sync is a no-op when immediate_commit is active.
// 客户端以单独的同步请求提交此前已完成的写入，仍在执行的写入不在保证范围内。
struct __attribute__((__packed__)) osd_op_sync_t
{
    // 同步范围由主节点跟踪的未提交状态决定，请求无须附带映像和偏移。
    osd_op_header_t header;
};

// 主节点完成本次同步流程后只返回状态，不传数据正文。
struct __attribute__((__packed__)) osd_reply_sync_t
{
    // 客户端以零为成功值，等待所有目标节点的结果再结束同步。
    osd_reply_header_t header;
};

// describe unclean object states in detail
struct __attribute__((__packed__)) osd_op_describe_t
{
    osd_op_header_t header;
    // state mask to filter objects by state (0 or 0xfff..ff = all objects)
    uint64_t object_state;
    // minimum inode and offset
    uint64_t min_inode, min_offset;
    // maximum inode and offset
    uint64_t max_inode, max_offset;
    // limit
    uint64_t limit;
    // pool and PG
    uint32_t pool_id;
    uint32_t pg_num;
};

struct __attribute__((__packed__)) osd_reply_describe_t
{
    osd_reply_header_t header;
    // size of the resulting <osd_reply_describe_item_t> array in bytes
    uint64_t result_bytes;
};

struct __attribute__((__packed__)) osd_reply_describe_item_t
{
    uint64_t inode;
    uint64_t stripe;
    uint32_t role;      // part number: 0 for replicas, 0..pg_size-1 for EC
    uint32_t loc_bad;   // LOC_OUTDATED / LOC_CORRUPTED / LOC_INCONSISTENT
    uint64_t osd_num;  // OSD number (wire)
};

// lock/unlock PG for use by a primary OSD
// 主节点向成员登记 PG 归属和状态，成员据此校验后续访问及本地读条件。
struct __attribute__((__packed__)) osd_op_sec_lock_t
{
    // 请求头标识锁操作，持有者身份取自连接上登记的对端 OSD 编号。
    osd_op_header_t header;
    // OSD_SEC_LOCK_PG or OSD_SEC_UNLOCK_PG
    // 只接受加锁或解锁两种值，其他取值由副本返回 -EINVAL。
    uint64_t flags;
    // Pool ID and PG number
    // 先按池号找到配置，未知池无法建立有效的 PG 锁。
    uint64_t pool_id;
    // 组号必须非零且能放入 pg_num_t，还须落在该池实际组数之内。
    uint64_t pg_num;
    // PG state as calculated by the primary OSD
    // 加锁成功时保存主节点给出的状态，本地复制读只接受两种允许的完整状态组合。
    uint64_t pg_state;
};

// 锁回复同时传递操作结果和发生归属冲突时的主节点编号。
struct __attribute__((__packed__)) osd_reply_sec_lock_t
{
    // 零表示本次操作正常结束，解锁未命中自己的记录时也不会删除他人的锁。
    osd_reply_header_t header;
    // 其他节点持锁或本机仍作为主节点时填入冲突方编号，并返回 -EBUSY。
    uint64_t cur_primary;
};

// FIXME it would be interesting to try to unify blockstore_op and osd_op formats
// 各类请求共享同一块固定头内存，先看公共操作码再访问对应视图。
union osd_any_op_t
{
    // 收包入口从这里识别方向、编号和操作类型。
    osd_op_header_t hdr;
    // 分块读写从此取得带角色的对象键及块内字节范围。
    osd_op_sec_rw_t sec_rw;
    // 分块删除与写墓碑共用目标对象和版本。
    osd_op_sec_del_t sec_del;
    // 节点级同步只需要公共头与同步选项。
    osd_op_sec_sync_t sec_sync;
    // 稳定化与回滚都由此取得跟随头部的版本数组长度。
    osd_op_sec_stab_t sec_stab;
    // 批量位图请求按这里的字节数读入对象版本清单。
    osd_op_sec_read_bmp_t sec_read_bmp;
    // 列举请求从这里读取 PG 映射参数、键范围和主列表选项。
    osd_op_sec_list_t sec_list;
    // 锁请求把池组键和主节点计算的状态交给副本。
    osd_op_sec_lock_t sec_lock;
    // 建连时按此视图确定还需接收多少配置 JSON。
    osd_op_show_config_t show_conf;
    // 主读写和删除从这里取得映像地址、链修订号与条件版本。
    osd_op_rw_t rw;
    // 主同步使用无额外负载的请求布局。
    osd_op_sync_t sync;
    osd_op_describe_t describe;
    // 收发器按整个字节数组传输固定头，后续变长内容另由缓冲区承接。
    uint8_t buf[OSD_PACKET_SIZE];
};

// 回复也共用固定长度存储，匹配到原请求后才把收到的头复制进来。
union osd_any_reply_t
{
    // 所有完成路径均从公共前缀读取编号、操作码和执行结果。
    osd_reply_header_t hdr;
    // 分块读取还需核对属性长度，读写都可返回实际版本。
    osd_reply_sec_rw_t sec_rw;
    // 副本删除和墓碑操作从此返回块存储给出的版本。
    osd_reply_sec_del_t sec_del;
    // 向主节点报告该成员的块存储同步结果。
    osd_reply_sec_sync_t sec_sync;
    // 稳定化和回滚在此交付整批版本操作的结果。
    osd_reply_sec_stab_t sec_stab;
    // 批量位图应答以公共返回值指定后续版本与位图的总字节数。
    osd_reply_sec_read_bmp_t sec_read_bmp;
    // 列举应答用稳定项和墓碑项计数解释后续数组。
    osd_reply_sec_list_t sec_list;
    // 锁冲突时通过此视图读取占用该组的节点。
    osd_reply_sec_lock_t sec_lock;
    // 配置交换按应答长度接收对端返回的 JSON。
    osd_reply_show_config_t show_conf;
    // 主读写从此取得位图长度和条带版本，条件更新失败也可回填实际版本。
    osd_reply_rw_t rw;
    // 主删除从此判断是否还应读取头内的离线节点编号。
    osd_reply_del_t del;
    // 主同步以公共返回值报告本节点的提交结果。
    osd_reply_sync_t sync;
    osd_reply_describe_t describe;
    // 接收端一次复制完整固定头，包括删除回复可能附带的节点编号。
    uint8_t buf[OSD_PACKET_SIZE];
};

extern const char* osd_op_names[];
