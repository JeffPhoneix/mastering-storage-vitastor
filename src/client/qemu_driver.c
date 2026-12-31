// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

// QEMU block driver

#ifdef VITASTOR_SOURCE_TREE
#define BUILD_DSO
#endif
#include "qemu/osdep.h"
#include "qemu/main-loop.h"
#if QEMU_VERSION_MAJOR >= 8
#include "block/block-io.h"
#endif
#include "block/block_int.h"
#include "qapi/error.h"
#include "qapi/qmp/qerror.h"
#include "qemu/error-report.h"
#include "qemu/module.h"
#include "qemu/option.h"

#if QEMU_VERSION_MAJOR >= 10
#include "qobject/qstring.h"
#include "qobject/qdict.h"
#include "qobject/qobject.h"
#include "qobject/qjson.h"
#elif QEMU_VERSION_MAJOR >= 3 || QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR >= 10
#include "qapi/qmp/qstring.h"
#include "qapi/qmp/qdict.h"
#include "qapi/qmp/qobject.h"
#include "qapi/qmp/qjson.h"
#else
#include "qapi/qmp/qstring.h"
#include "qapi/qmp/qint.h"
#include "qapi/qmp/qdict.h"
#include "qapi/qmp/qobject.h"
#include "qapi/qmp/qjson.h"
#define qdict_put_int(options, name, num_val) qdict_put_obj(options, name, QOBJECT(qint_from_int(num_val)))
#define qdict_put_str(options, name, value) qdict_put_obj(options, name, QOBJECT(qstring_from_str(value)))
#define qobject_unref QDECREF
#endif

// parse_uint_full()
#if QEMU_VERSION_MAJOR >= 3 || QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR >= 6
#include "qemu/cutils.h"
#else
#include "qemu-common.h"
#endif

#if QEMU_VERSION_MAJOR >= 10
#include "system/replay.h"
#elif QEMU_VERSION_MAJOR == 4 && QEMU_VERSION_MINOR >= 2 || QEMU_VERSION_MAJOR > 4
#include "sysemu/replay.h"
#else
#include "sysemu/sysemu.h"
#endif

#include "vitastor_c.h"

#ifdef VITASTOR_SOURCE_TREE
void __attribute__((visibility("default"))) qemu_module_dummy(void)
{
}

void __attribute__((visibility("default"))) DSO_STAMP_FUN(void)
{
}
#endif

// 提前声明旧版事件接管所需的单个描述符记录。
typedef struct VitastorFdData VitastorFdData;
// 让设备状态能够引用尚未完成的打开请求。
typedef struct VitastorRPC VitastorRPC;

#if QEMU_VERSION_MAJOR >= 4 && defined VITASTOR_C_API_VERSION && VITASTOR_C_API_VERSION >= 5
#define VITASTOR_ONLINE_RESIZE
#endif

// 每个 QEMU 块设备持有一份客户端、事件源和镜像状态。
typedef struct VitastorClient
{
    // 保存 C 接口创建的客户端句柄，供提交请求和推进事件共用。
    void *proxy;
    // io_uring eventfd, or the epoll descriptor of the client when io_uring isn't available
    // 非负值可交给 QEMU 监听，负值禁止再安排统一事件处理。
    int uring_eventfd;
    // 置位时统一事件入口转向客户端自己的 epoll。
    int use_epoll;
    // 置位表示提交后无需驱动再主动安排一次事件循环。
    int auto_loop;

    // 按名称打开时保存镜像监听句柄，后续从中读取当前编号和容量。
    void *watch;
    // 首次监听应答通过这个指针找到等待打开的栈上任务。
    VitastorRPC *open_task;
    // 标记容量通知已排队，连续变化可由同一次回调读取最新值。
    int bh_resize_scheduled;
    // 关闭开始后拒绝监听回调再安排容量通知。
    int closing;
    // 保留配置文件路径，供客户端初始化和重建设备名称使用。
    char *config_path;
    // 保存用户指定的 etcd 地址，交给客户端定位元数据服务。
    char *etcd_host;
    // 记录集群元数据在 etcd 中使用的键前缀。
    char *etcd_prefix;
    // 有名称时按监听结果定位镜像，无名称时使用固定编号。
    char *image;
    // 配置了文件映射路径时用它和镜像名构造设备文件名。
    char *file_mirror_path;
    // 非零时查询分配位图只看当前镜像，跳过父镜像。
    int skip_parents;
    // 编号模式下保存高位含池号的完整 inode 编号。
    uint64_t inode;
    // 显式池号非零时覆盖传入编号中的池号部分。
    uint64_t pool;
    // 缓存对块层可见的镜像字节容量。
    uint64_t size;
    // 保存打开标志与镜像只读属性的合并值，本文件写入口未检查它。
    long readonly;
    // 旧接口使用负一表示没有显式指定是否启用 RDMA。
    int use_rdma;
    // 保存旧版客户端建立 RDMA 连接时指定的设备名。
    char *rdma_device;
    // 记录 RDMA 设备端口号，未提供时取零。
    int rdma_port_num;
    // 记录 RDMA 地址表中的 GID 索引。
    int rdma_gid_index;
    // 保存传给旧接口的 RDMA 最大传输单元。
    int rdma_mtu;
    // 串行化同一客户端的请求提交、事件处理和部分监听状态变更。
    QemuMutex mutex;
    // 保存当前接收描述符事件和延迟回调的 QEMU 异步上下文。
    AioContext *ctx;
    // 旧接口保留各描述符的回调记录，迁移上下文时据此重新注册。
    VitastorFdData **fds;
    // 分别记录有效描述符数量和指针数组可容纳的条目数。
    int fd_count, fd_alloc;
    // 记录统一事件处理是否已经排队，供重复提交和关闭时检查。
    int bh_uring_scheduled;

    // 用镜像编号、起始字节和覆盖字节数标识最近一次位图查询。
    uint64_t last_bitmap_inode, last_bitmap_offset, last_bitmap_len;
    // 记录缓存位图中每一位代表的字节数。
    uint32_t last_bitmap_granularity;
    // 保存最近可复用的分配位图，空指针表示当前没有可用内容。
    uint8_t *last_bitmap;
} VitastorClient;

// 把旧版客户端的描述符回调包装成 QEMU 可调度的事件记录。
typedef struct VitastorFdData
{
    // 回调通过所属客户端取得互斥锁并安排后续事件。
    VitastorClient *cli;
    // 以系统描述符编号查找、替换或撤销监听。
    int fd;
    // 分别保存读写就绪时调用的原始处理函数，空值表示不监听该方向。
    IOHandler *fd_read, *fd_write;
    // 回调时原样交还客户端注册的上下文指针。
    void *opaque;
} VitastorFdData;

// 单次异步操作用这份任务跨越提交、协程挂起和结果交付。
typedef struct VitastorRPC
{
    // 通过块设备找到完成回调应投递到的异步上下文。
    BlockDriverState *bs;
    // 记录等待本次结果的协程，完成时只唤醒这个请求。
    Coroutine *co;
    // 读写任务保留调用方提供的分散缓冲区向量。
    QEMUIOVector *iov;
    // 按操作保存字节数、错误码、同步结果或监听句柄。
    long ret;
    // 延迟完成回调置位后，等待方才可离开循环并结束栈上任务。
    int complete;
    // 位图任务保存目标编号及实际扩大后的字节区间。
    uint64_t inode, offset, len;
    // 将位图下标与镜像字节位置互换时使用的每位字节数。
    uint32_t bitmap_granularity;
    // 保留本次查询返回的位图，缓存命中时直接引用设备缓存。
    uint8_t *bitmap;
#if QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR < 8
    // 旧版 QEMU 需要任务自行保存并删除完成回调对象。
    QEMUBH *bh;
#endif
} VitastorRPC;

#if QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR < 8
// 旧版事件调度用独立记录关联客户端与待释放的延迟回调。
typedef struct VitastorBH
{
    // 事件执行时通过此指针找回要推进的客户端。
    VitastorClient *cli;
    // 保存本次排队的回调对象，执行后由包装函数删除。
    QEMUBH *bh;
} VitastorBH;
#endif

// 读写、同步和位图请求共用协程任务初始化入口。
static void vitastor_co_init_task(BlockDriverState *bs, VitastorRPC *task);
// 接收通用返回值并把完成通知送回块设备上下文。
static void vitastor_co_generic_cb(void *opaque, long retval);
// 适配额外携带数据版本的读完成接口。
static void vitastor_co_read_cb(void *opaque, long retval, uint64_t version);
// 打开失败和正常关闭共用客户端清理入口。
static void vitastor_close(BlockDriverState *bs);

// 原地切出一个未转义分隔符之前的字段，并交回剩余字符串。
static char *qemu_vitastor_next_tok(char *src, char delim, char **p)
{
    char *end;
    // 默认没有下一段，只有找到分隔符才修改续读位置。
    *p = NULL;
    // 逐字符扫描当前字段，直到分隔符或字符串末尾。
    for (end = src; *end; ++end)
    {
        // 遇到未被转义的目标字符就结束本段。
        if (*end == delim)
            break;
        // 反斜杠后还有字符时跨过它，避免误把字面分隔符切开。
        if (*end == '\\' && end[1] != '\0')
            end++;
    }
    // 只有真正找到分隔符时才切断原字符串。
    if (*end == delim)
    {
        // 下一轮从分隔符之后开始解析。
        *p = end + 1;
        // 把分隔位置改成终止符，让当前字段可单独使用。
        *end = '\0';
    }
    // 返回原缓冲区中的字段首地址，无需另行释放。
    return src;
}

// 在原缓冲区移除转义前缀，保留被转义字符本身。
static void qemu_vitastor_unescape(char *src)
{
    char *p;
    // 读指针扫描原串，写指针连续填入还原后的字符。
    for (p = src; *src; ++src, ++p)
    {
        // 只跳过后面还有字符的反斜杠，保留末尾孤立的反斜杠。
        if (*src == '\\' && src[1] != '\0')
            src++;
        // 把本轮保留的字符写入压缩后的位置。
        *p = *src;
    }
    // 截断原串中因移除转义符而剩下的尾部。
    *p = '\0';
}

// vitastor[:key=value]*
// vitastor[:etcd_host=127.0.0.1]:inode=1:pool=1[:rdma_gid_index=3]
// vitastor:config_path=/etc/vitastor/vitastor.conf:image=testimg
// vitastor://?config_path=/etc/vitastor/vitastor.conf&image=testimg
// 把两种 Vitastor 文件名解析成块设备打开时消费的选项字典。
static void vitastor_parse_filename(const char *filename, QDict *options, Error **errp)
{
    const char *start;
    char *p, *buf;

    // 优先识别查询串形式并取出协议前缀之后的内容。
    int url_style = strstart(filename, "vitastor://?", &start);
    // 两种协议前缀都不匹配时拒绝继续解析。
    if (!url_style && !strstart(filename, "vitastor:", &start))
    {
        error_setg(errp, "File name must start with 'vitastor:'");
        // 前缀错误时尚未分配可修改的副本，可直接返回。
        return;
    }
    // 查询串用与号分隔选项，传统形式使用冒号。
    char delim = url_style ? '&' : ':';

    // 复制只读输入，后续切分和去转义会改写字符。
    buf = g_strdup(start);
    p = buf;

    // The following are all key/value pairs
    // 每轮取一对键值，最后一段把续读指针置空后结束。
    while (p)
    {
        int i;
        char *name, *value;
        // 先按未转义的等号划出选项名。
        name = qemu_vitastor_next_tok(p, '=', &p);
        // 缺少等号时无法取得值，转入统一清理。
        if (!p)
        {
            error_setg(errp, "conf option %s has no value", name);
            goto out;
        }
        // 逐字统一选项名，兼容文件名中的下划线写法。
        for (i = 0; i < strlen(name); i++)
            // 仅替换下划线，保留键名的其余字符。
            if (name[i] == '_')
                name[i] = '-';
        // 切分完成后再还原键名中的转义字符。
        qemu_vitastor_unescape(name);
        // 按当前文件名形式取值并记录下一对选项的起点。
        value = qemu_vitastor_next_tok(p, delim, &p);
        // 还原值中的字面冒号、与号或反斜杠。
        qemu_vitastor_unescape(value);
        // 列出的编号、容量和开关按无符号整数解析，其余值保留为字符串。
        if (!strcmp(name, "inode") ||
            !strcmp(name, "pool") ||
            !strcmp(name, "size") ||
            !strcmp(name, "skip-parents") ||
            !strcmp(name, "use-rdma") ||
            !strcmp(name, "rdma-port_num") ||
            !strcmp(name, "rdma-gid-index") ||
            !strcmp(name, "rdma-mtu"))
        {
#if QEMU_VERSION_MAJOR < 8 || QEMU_VERSION_MAJOR == 8 && QEMU_VERSION_MINOR < 1
            unsigned long long num_val;
            // 旧版解析接口按输入前缀识别进制，并要求整个值合法。
            if (parse_uint_full(value, &num_val, 0))
#else
            uint64_t num_val;
            // 新版接口把进制参数放在输出指针之前，仍要求完整解析。
            if (parse_uint_full(value, 0, &num_val))
#endif
            {
                error_setg(errp, "Illegal %s: %s", name, value);
                // 数值非法时停止消费后续选项并释放副本。
                goto out;
            }
            // 将通过校验的数字以整数类型写入字典。
            qdict_put_int(options, name, num_val);
        }
        else
        {
            // 字符串选项保留还原后的原值供打开阶段读取。
            qdict_put_str(options, name, value);
        }
    }
    // 没有镜像名时只能依靠编号、池和容量确定设备。
    if (!qdict_get_try_str(options, "image"))
    {
        // 编号缺失或为零时无法定位目标镜像。
        if (!qdict_get_try_int(options, "inode", 0))
        {
            error_setg(errp, "one of image (name) and inode (number) must be specified");
            goto out;
        }
        // 编号高位未包含池号时必须另给非零池号。
        if (!(qdict_get_try_int(options, "inode", 0) >> (64-POOL_ID_BITS)) &&
            !qdict_get_try_int(options, "pool", 0))
        {
            error_setg(errp, "pool number must be specified or included in the inode number");
            goto out;
        }
        // 编号模式没有名称监听提供容量，必须显式给出非零字节数。
        if (!qdict_get_try_int(options, "size", 0))
        {
            error_setg(errp, "size must be specified when inode number is used instead of image name");
            goto out;
        }
    }

out:
    // 成功和解析失败都在这里释放切分用的临时副本。
    g_free(buf);
    return;
}

#if defined VITASTOR_C_API_VERSION && VITASTOR_C_API_VERSION >= 2
// 统一承接描述符就绪和主动排队的客户端事件处理。
static void vitastor_uring_handler(void *opaque)
{
    VitastorClient *client = (VitastorClient*)opaque;
    // 阻止其他协程在本轮处理客户端事件时同时提交操作。
    qemu_mutex_lock(&client->mutex);
    // 本轮已开始执行，允许后续请求再安排事件处理。
    client->bh_uring_scheduled = 0;
#if VITASTOR_C_API_VERSION >= 3
    // 回退到 epoll 时不能调用依赖 io_uring 的处理入口。
    if (client->use_epoll)
        // 以零超时取出当前就绪事件，避免阻塞 QEMU 事件循环。
        vitastor_c_epoll_handle_events(client->proxy, 0);
    else
#endif
    // 推进环上的提交和完成，期间可能触发请求回调。
    vitastor_c_uring_handle_events(client->proxy);
    // 事件回调返回后再允许其他路径进入同一客户端。
    qemu_mutex_unlock(&client->mutex);
}

#if QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR < 8
// 旧版 QEMU 通过包装对象执行并回收一次延迟事件。
static void vitastor_bh_uring_handler(void *opaque)
{
    VitastorBH *vbh = opaque;
    // 把包装对象中的客户端交给旧版事件处理入口。
    vitastor_bh_handler(vbh->cli);
    // 本轮执行后删除手工创建的延迟回调。
    qemu_bh_delete(vbh->bh);
    // 释放仅为这一次调度分配的包装记录。
    free(vbh);
}
#endif

// 在客户端不会自行推进时合并同一设备上的事件调度。
static void vitastor_schedule_uring_handler(VitastorClient *client)
{
    void *opaque = client;
    // 描述符仍有效且没有同类回调排队时才提交新回调。
    if (client->uring_eventfd >= 0 && !client->bh_uring_scheduled)
    {
        // 先标记已排队，避免下一笔请求重复安排同一轮处理。
        client->bh_uring_scheduled = 1;
#if QEMU_VERSION_MAJOR > 4 || QEMU_VERSION_MAJOR == 4 && QEMU_VERSION_MINOR >= 2
        // 支持回放的版本将一次性事件交给设备所在上下文。
        replay_bh_schedule_oneshot_event(client->ctx, vitastor_uring_handler, opaque);
#elif QEMU_VERSION_MAJOR >= 3 || QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR >= 8
        // 较早版本直接在当前设备上下文排入一次性回调。
        aio_bh_schedule_oneshot(client->ctx, vitastor_uring_handler, opaque);
#else
        // 缺少一次性接口时显式分配回调及其客户端引用。
        VitastorBH *vbh = (VitastorBH*)malloc(sizeof(VitastorBH));
        // 让后续包装回调能找到发起调度的设备客户端。
        vbh->cli = client;
#if QEMU_VERSION_MAJOR >= 2
        // 旧版分支尝试从块设备取得创建回调所需的上下文。
        vbh->bh = aio_bh_new(bdrv_get_aio_context(task->bs), vitastor_bh_uring_handler, vbh);
#else
        // 更早的接口使用全局延迟回调对象。
        vbh->bh = qemu_bh_new(vitastor_bh_uring_handler, vbh);
#endif
        // 创建完成后把手工管理的回调加入执行队列。
        qemu_bh_schedule(vbh->bh);
#endif
    }
}
#else
// 没有统一事件接口的客户端依赖逐个描述符的就绪通知。
static void vitastor_schedule_uring_handler(VitastorClient *client)
{
}
#endif

#ifdef VITASTOR_ONLINE_RESIZE
// Notify the parents (i.e. the guest OS or, in case of qemu-storage-daemon with VDUSE,
// the Linux kernel) that the size of the image has changed.
// Runs in a coroutine because bdrv_co_parent_cb_resize() requires the graph read lock.
// 在协程中更新设备扇区总数并通知引用该设备的父节点。
static void coroutine_fn vitastor_co_resize(void *opaque)
{
    BlockDriverState *bs = (BlockDriverState*)opaque;
    VitastorClient *client = bs->opaque;
    // 把最新字节容量换算为完整扇区数，再向上层通知。
    bs->total_sectors = client->size / BDRV_SECTOR_SIZE;
#if QEMU_VERSION_MAJOR > 10 || QEMU_VERSION_MAJOR == 10 && QEMU_VERSION_MINOR >= 2
    {
        // 持有块图读锁，避免通知期间父子关系被并发改写。
        GRAPH_RDLOCK_GUARD();
        // 新版块层统一遍历父节点并分发容量变化。
        bdrv_co_parent_cb_resize(bs);
    }
#else
    BdrvChild *c;
#if QEMU_VERSION_MAJOR >= 8
    // 旧版手工遍历父节点时在受支持的版本内获取块图读锁。
    WITH_GRAPH_RDLOCK_GUARD() {
#endif
#if QEMU_VERSION_MAJOR >= 9
        // 遍历前检查当前执行路径已具备块图读取权限。
        assert_bdrv_graph_readable();
#endif
        // 逐一访问指向该设备的父边，让各使用者更新容量视图。
        QLIST_FOREACH(c, &bs->parents, next_parent) {
#if QEMU_VERSION_MAJOR >= 6
            // 只通知提供容量变化接口的父节点类型。
            if (c->klass->resize) {
                // 通过父边所属的类型回调传递本次变化。
                c->klass->resize(c);
            }
#else
            // 更早版本从父边角色中查找可选的容量回调。
            if (c->role->resize) {
                // 由旧版角色接口更新对应父节点。
                c->role->resize(c);
            }
#endif
        }
#if QEMU_VERSION_MAJOR >= 8
    }
#endif
#endif
    // 全部父节点通知结束后归还容量协程占用的在途计数。
    bdrv_dec_in_flight(bs);
}

// B/H handler - runs in the AioContext of the BlockDriverState, without client->mutex held
// 在块设备上下文重新读取监听容量，合并排队期间的多次变化。
static void vitastor_size_changed_bh(void *opaque)
{
    BlockDriverState *bs = (BlockDriverState*)opaque;
    VitastorClient *client = bs->opaque;
    uint64_t new_size = 0;
    // 与客户端监听回调互斥，读取当前句柄和调度标记。
    qemu_mutex_lock(&client->mutex);
    // 本轮已接手通知，允许之后的容量变化再次排队。
    client->bh_resize_scheduled = 0;
    // 监听仍存在时才能读取对应镜像的最新容量。
    if (client->watch)
        // 从监听配置获取当前字节数，避免沿用排队时的旧值。
        new_size = vitastor_c_inode_get_size(client->watch);
    // 进入 QEMU 块层之前释放客户端锁，避免重入客户端时死锁。
    qemu_mutex_unlock(&client->mutex);
    // 忽略零容量和未变化的容量，不启动通知协程。
    if (!new_size || new_size == client->size)
        return;
    // 先更新驱动缓存，让后续长度查询看到新容量。
    client->size = new_size;
    // 把即将进入的容量协程计入设备在途工作。
    bdrv_inc_in_flight(bs);
    // 在设备所属上下文启动协程，由它完成父节点通知和计数归还。
    aio_co_enter(bdrv_get_aio_context(bs), qemu_coroutine_create(vitastor_co_resize, bs));
}

// Called by the Vitastor client with client->mutex held - both as the reply to
// vitastor_c_watch_image() itself and every time the image is changed in etcd
// 区分首次监听应答与后续镜像元数据变化。
static void vitastor_watch_cb(void *opaque, long retval)
{
    BlockDriverState *bs = (BlockDriverState*)opaque;
    VitastorClient *client = bs->opaque;
    // 设备已进入关闭阶段时不再接收新的容量通知。
    if (client->closing)
        return;
    // 保存本次回调携带的监听句柄供后续查询。
    client->watch = (void*)retval;
    // 仍有打开任务等待时，本次回调负责完成首次元数据获取。
    if (client->open_task)
    {
        // The first call is the reply to vitastor_c_watch_image() itself
        // 先取出等待者，再解除设备对栈上打开任务的引用。
        VitastorRPC *task = client->open_task;
        // 后续监听变化不能再次完成同一打开任务。
        client->open_task = NULL;
        // 通过通用完成路径把监听句柄交给打开方。
        vitastor_co_generic_cb(task, retval);
    }
    // 只有容量确实变化且尚无通知排队时才安排延迟处理。
    else if (!client->bh_resize_scheduled && client->size != vitastor_c_inode_get_size(client->watch))
    {
        // The image is resized - notify the guest, but do it in a B/H because
        // we can't call into the block layer with client->mutex held
        // 在持锁回调中先占用调度标记，合并后续连续通知。
        client->bh_resize_scheduled = 1;
#if QEMU_VERSION_MAJOR > 4 || QEMU_VERSION_MAJOR == 4 && QEMU_VERSION_MINOR >= 2
        // 通过回放事件把块层通知移出客户端持锁回调。
        replay_bh_schedule_oneshot_event(client->ctx, vitastor_size_changed_bh, bs);
#else
        // 旧版本把同一容量处理函数排入设备异步上下文。
        aio_bh_schedule_oneshot(client->ctx, vitastor_size_changed_bh, bs);
#endif
    }
}
#endif

// 打开阶段按名称建立监听，或仅等待编号模式的客户端就绪。
static void coroutine_fn vitastor_co_get_metadata(VitastorRPC *task)
{
    BlockDriverState *bs = task->bs;
    VitastorClient *client = bs->opaque;
    // 记录实际运行元数据查询的协程，供首次应答唤醒。
    task->co = qemu_coroutine_self();

    // 注册监听和就绪回调时与客户端事件处理互斥。
    qemu_mutex_lock(&client->mutex);
    // 按名称打开需要从监听结果获取镜像编号和容量。
    if (client->image)
    {
        // Watch the image to be able to follow online size changes
        // 把首次应答与当前打开任务关联起来。
        client->open_task = task;
#ifdef VITASTOR_ONLINE_RESIZE
        // 支持在线扩容时让后续镜像变化也回到同一个设备。
        vitastor_c_watch_image(client->proxy, client->image, vitastor_watch_cb, bs);
#else
        // 旧接口只把取得的监听句柄交给本次打开任务。
        vitastor_c_watch_inode(client->proxy, client->image, vitastor_co_generic_cb, task);
#endif
    }
    else
        // 编号模式无需解析镜像名，只等待集群客户端可用。
        vitastor_c_on_ready(client->proxy, vitastor_co_generic_cb, task);
    // 客户端不会自动推进时需补一次主动调度。
    if (!client->auto_loop)
        // 促使刚注册的元数据请求进入事件处理。
        vitastor_schedule_uring_handler(client);
    // 等待前放开客户端锁，使事件入口能够取得锁并交付结果。
    qemu_mutex_unlock(&client->mutex);

    // 每次恢复都复查完成标记，避免提前离开栈上任务。
    while (!task->complete)
    {
        // 把执行权交给事件循环等待首次应答。
        qemu_coroutine_yield();
    }
}

// 把 QEMU 的可读通知转交给旧版客户端的原始读回调。
static void vitastor_aio_fd_read(void *fddv)
{
    VitastorFdData *fdd = (VitastorFdData*)fddv;
    // 与同一客户端的提交和其他描述符处理串行执行。
    qemu_mutex_lock(&fdd->cli->mutex);
    // 传回注册时保存的上下文，让客户端消费可读事件。
    fdd->fd_read(fdd->opaque);
    // 读回调可能产生新的待办操作，按需安排下一轮推进。
    vitastor_schedule_uring_handler(fdd->cli);
    // 原始读回调和调度状态更新完成后释放客户端锁。
    qemu_mutex_unlock(&fdd->cli->mutex);
}

// 把 QEMU 的可写通知转交给旧版客户端的原始写回调。
static void vitastor_aio_fd_write(void *fddv)
{
    VitastorFdData *fdd = (VitastorFdData*)fddv;
    // 避免写就绪处理与同一客户端的其他入口并行。
    qemu_mutex_lock(&fdd->cli->mutex);
    // 让客户端利用本次可写机会继续发送。
    fdd->fd_write(fdd->opaque);
    // 发送产生后续工作时合并安排事件处理。
    vitastor_schedule_uring_handler(fdd->cli);
    // 完成本轮发送和调度后允许其他请求进入。
    qemu_mutex_unlock(&fdd->cli->mutex);
}

// 统一适配不同 QEMU 版本的描述符监听参数。
static void universal_aio_set_fd_handler(AioContext *ctx, int fd, IOHandler *fd_read, IOHandler *fd_write, void *opaque)
{
    // 按读写回调注册事件，两者都为空时从指定上下文撤销监听。
    aio_set_fd_handler(ctx, fd,
#if QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR >= 5 || QEMU_VERSION_MAJOR >= 3 && (QEMU_VERSION_MAJOR < 8 || QEMU_VERSION_MAJOR == 8 && QEMU_VERSION_MINOR < 1)
        0 /*is_external*/,
#endif
        fd_read,
        fd_write,
#if QEMU_VERSION_MAJOR == 1 && QEMU_VERSION_MINOR <= 6 || QEMU_VERSION_MAJOR < 1
        NULL /*io_flush*/,
#endif
#if QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR >= 9 || QEMU_VERSION_MAJOR >= 3
        NULL /*io_poll*/,
#endif
#if QEMU_VERSION_MAJOR >= 7
        NULL /*io_poll_ready*/,
#endif
        opaque);
}

#if !defined VITASTOR_C_API_VERSION || VITASTOR_C_API_VERSION < 3
// 旧版客户端通过此入口增删描述符并更新 QEMU 监听。
static void vitastor_aio_set_fd_handler(void *vcli, int fd, int unused1, IOHandler *fd_read, IOHandler *fd_write, void *unused2, void *opaque)
{
    VitastorClient *client = (VitastorClient*)vcli;
    VitastorFdData *fdd = NULL;
    int i;
    // 扫描当前有效记录，按描述符编号查找已有注册。
    for (i = 0; i < client->fd_count; i++)
    {
        // 只替换或删除与本次编号匹配的记录。
        if (client->fds[i]->fd == fd)
        {
            // 任一方向仍需监听时复用已有记录。
            if (fd_read || fd_write)
            {
                // 保留原记录地址，更新 QEMU 回调将要访问的内容。
                fdd = client->fds[i];
                // 使用客户端最新提供的回调上下文。
                fdd->opaque = opaque;
                // 覆盖读处理函数，允许单独取消读监听。
                fdd->fd_read = fd_read;
                // 覆盖写处理函数，允许单独取消写监听。
                fdd->fd_write = fd_write;
            }
            else
            {
                // 两个方向都取消时把后续条目前移以填补空位。
                for (int j = i+1; j < client->fd_count; j++)
                    client->fds[j-1] = client->fds[j];
                // 缩短有效区间，迁移上下文时不再注册这个描述符。
                client->fd_count--;
            }
            // 找到对应描述符后结束查找，避免重复修改。
            break;
        }
    }
    // 有监听需求且没有复用记录时才建立新条目。
    if ((fd_read || fd_write) && !fdd)
    {
        // 独立分配回调记录，指针数组扩容时记录地址保持不变。
        fdd = (VitastorFdData*)malloc(sizeof(VitastorFdData));
        // 绑定客户端以便回调取得正确的互斥锁。
        fdd->cli = client;
        // 保留编号用于后续注销和跨上下文重新注册。
        fdd->fd = fd;
        // 保存本次注册需要转发的可读处理函数。
        fdd->fd_read = fd_read;
        // 保存本次注册需要转发的可写处理函数。
        fdd->fd_write = fd_write;
        // 把客户端回调参数与该描述符一起保存。
        fdd->opaque = opaque;
        // 有效条目已占满数组时先扩容再追加。
        if (client->fd_count >= client->fd_alloc)
        {
            // 已有容量按倍数增长，减少频繁扩展数组。
            client->fd_alloc = client->fd_alloc*2;
            // 首次分配或容量较小时至少保留十六个槽位。
            if (client->fd_alloc < 16)
                client->fd_alloc = 16;
            // 只调整指针数组，已交给 QEMU 的记录地址不变。
            client->fds = (VitastorFdData**)realloc(client->fds, sizeof(VitastorFdData*) * client->fd_alloc);
        }
        // 把新记录加入迁移时需要遍历的有效区间。
        client->fds[client->fd_count++] = fdd;
    }
    // 只为启用的方向注册带锁包装函数，全部关闭时撤销监听。
    universal_aio_set_fd_handler(
        client->ctx, fd, fd_read ? vitastor_aio_fd_read : NULL, fd_write ? vitastor_aio_fd_write : NULL, fdd
    );
}
#endif

#if defined VITASTOR_C_API_VERSION && VITASTOR_C_API_VERSION >= 2
// 以交替排列的键和值构造客户端初始化参数。
typedef struct str_array
{
    // 数组只借用字符串指针，字符串由各自的来源持有。
    const char **items;
    // 长度和容量均按指针个数计算，每对选项占两个位置。
    int len, alloc;
} str_array;

// 按需扩展参数数组并追加一个借用的字符串指针。
static void strarray_push(str_array *a, const char *str)
{
    // 没有空闲位置时才重新分配指针数组。
    if (a->len >= a->alloc)
    {
        // 首次预留四个位置，之后每次把容量翻倍。
        a->alloc = !a->alloc ? 4 : 2*a->alloc;
        // 按新的指针数量申请连续空间供 C 接口遍历。
        a->items = (const char**)realloc(a->items, a->alloc*sizeof(char*));
        // 分配失败时无法继续构造有效的客户端参数。
        if (!a->items)
        {
            fprintf(stderr, "bad alloc\n");
            // 此处直接终止进程，错误不会回到块设备打开方。
            abort();
        }
    }
    // 在当前尾部保存指针并推进有效长度。
    a->items[a->len++] = str;
}

// 只有键和值都存在时才向客户端传入完整选项。
static void strarray_push_kv(str_array *a, const char *key, const char *value)
{
    // 缺失的字符串选项不占位置，避免破坏后续键值配对。
    if (key && value)
    {
        // 先追加客户端识别的配置键。
        strarray_push(a, key);
        // 紧接着追加该键对应的字符串值。
        strarray_push(a, value);
    }
}

// 客户端完成参数读取后释放临时指针数组。
static void strarray_free(str_array *a)
{
    // 只释放数组本身，不释放借用的配置字符串。
    free(a->items);
    // 清除已释放的数组地址。
    a->items = NULL;
    // 重置有效长度和容量，恢复空数组状态。
    a->len = a->alloc = 0;
}
#endif

// 尝试从显式配置文件读取 QEMU 文件映射路径，失败不阻止打开。
static void check_config(VitastorClient *client)
{
    // 从六十四 KiB 开始读取，缓冲区增长上限为一 MiB。
    size_t bufsize = 64*1024, maxsize = 1024*1024, done = 0;
    ssize_t r = 0;
    char *data = NULL;
    QObject *obj = NULL;
    QDict *qd = NULL;
    // 以只读方式打开用户指定的客户端配置。
    int fd = open(client->config_path, O_RDONLY);
    // 文件无法打开时跳过映射路径探测。
    if (fd < 0)
    {
        fprintf(stderr, "vitastor: failed to read %s: %s\n", client->config_path, strerror(errno));
        return;
    }
    // 为配置内容分配可随读取进度扩展的缓冲区。
    data = (char*)malloc(bufsize);
    // 初始分配失败也要关闭已经打开的文件。
    if (!data)
    {
        fprintf(stderr, "vitastor: memory allocation failed\n");
        goto end_free;
    }
    // 循环追加配置内容，直到文件结束、读取失败或达到容量限制。
    while (1)
    {
        // 缓冲区已满时先扩容，避免用零长度读取判断文件结束。
        if (bufsize <= done)
        {
            // 已经用满最大缓冲区时放弃本次配置解析。
            if (bufsize >= maxsize)
            {
                fprintf(stderr, "vitastor: config file exceeds %zu bytes\n", maxsize);
                goto end_free;
            }
            // 按倍数扩容以容纳尚未读取的内容。
            bufsize *= 2;
            // 保留已读数据并为后续读取增加尾部空间。
            data = (char*)realloc(data, bufsize);
            // 扩容失败时结束探测并转入资源清理。
            if (!data)
            {
                fprintf(stderr, "vitastor: memory allocation failed\n");
                goto end_free;
            }
        }
        // 从已读末尾继续填充，短读不会覆盖前面的数据。
        r = read(fd, data+done, bufsize-done);
        // 读取失败时区分可立即重试的错误和其他错误。
        if (r < 0)
        {
            // 暂时不可读或被信号打断时保留进度重新读取。
            if (errno == EAGAIN || errno == EINTR)
                continue;
            fprintf(stderr, "vitastor: failed to read %s: %s\n", client->config_path, strerror(errno));
            // 其他读取错误结束循环，后续仍会尝试解析已读部分。
            break;
        }
        // 返回零表示文件内容已经读完。
        if (!r)
        {
            break;
        }
        // 累计本次实际读取的字节数，作为下一轮写入位置。
        done += r;
    }
    // 若有效内容恰好占满缓冲区，需另留字符串结束位置。
    if (done == bufsize)
    {
        // 额外申请一个字节存放终止符。
        data = (char*)realloc(data, ++bufsize);
        // 无法补齐终止符时不把缓冲区传给 JSON 解析器。
        if (!data)
        {
            fprintf(stderr, "vitastor: memory allocation failed\n");
            goto end_free;
        }
    }
    // 在实际内容末尾截断，避免解析未写入的内存。
    data[done] = 0;
    // 使用当前 QEMU 版本的 JSON 接口解析配置文本。
    obj = qobject_from_json(data
#if QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR >= 9 || QEMU_VERSION_MAJOR >= 3
        , NULL
#endif
    );
    // 只有顶层为字典时才能按名称查询映射选项。
    qd = qobject_to(QDict, obj);
    // 解析失败或顶层类型不匹配时保留原有路径状态。
    if (qd)
    {
        // 复制映射路径，使其在配置对象释放后仍可使用。
        client->file_mirror_path = g_strdup(qdict_get_try_str(qd, "qemu_file_mirror_path"));
    }
end_free:
    // 解析产生了对象时归还其引用。
    if (obj)
        qobject_unref(obj);
    // 释放读取配置时使用的临时字节缓冲区。
    if (data)
        free(data);
    // 所有已成功打开文件的退出路径在这里关闭描述符。
    close(fd);
}

// 打开成功后接管客户端致命错误，按进程级失败退出。
static void vitastor_err_exit(void *opaque, int retval, const char *errstr)
{
    // 致命错误直接结束进程，不走单笔请求的错误返回路径。
    exit(1);
}

// 为块设备建立客户端、接入事件循环并取得可用镜像容量。
static int vitastor_file_open(BlockDriverState *bs, QDict *options, int flags, Error **errp)
{
    // 栈上打开任务一直保留到元数据完成通知到达。
    VitastorRPC task;
    // 从块设备的私有区域取得本次打开要初始化的客户端。
    VitastorClient *client = bs->opaque;
    void *image = NULL;
    char *errstr = NULL;
    int ret = 0;
    // 在创建可能回调驱动的客户端之前初始化互斥锁。
    qemu_mutex_init(&client->mutex);
    // 复制配置路径，避免选项字典删除后失去字符串。
    client->config_path = g_strdup(qdict_get_try_str(options, "config-path"));
    // FIXME: Rename to etcd_address
    // 保存元数据服务地址供旧版接口和文件名重建使用。
    client->etcd_host = g_strdup(qdict_get_try_str(options, "etcd-host"));
    // 保留指定集群的元数据键前缀。
    client->etcd_prefix = g_strdup(qdict_get_try_str(options, "etcd-prefix"));
    // 默认查询父镜像，显式非零值才跳过父链。
    client->skip_parents = qdict_get_try_int(options, "skip-parents", 0);
    // 未给出 RDMA 开关时保留旧接口的默认选择。
    client->use_rdma = qdict_get_try_int(options, "use-rdma", -1);
    // 复制指定的 RDMA 设备名称供客户端初始化。
    client->rdma_device = g_strdup(qdict_get_try_str(options, "rdma-device"));
    // 按整数取出 RDMA 端口号，缺省为零。
    client->rdma_port_num = qdict_get_try_int(options, "rdma-port-num", 0);
    // 保存建立连接时选择的 GID 索引。
    client->rdma_gid_index = qdict_get_try_int(options, "rdma-gid-index", 0);
    // 读取用户指定的 RDMA 最大传输单元。
    client->rdma_mtu = qdict_get_try_int(options, "rdma-mtu", 0);
    // 在注册任何事件源前确定块设备所属的异步上下文。
    client->ctx = bdrv_get_aio_context(bs);
    // 只有显式给出非空配置路径时才探测文件映射选项。
    if (client->config_path && strlen(client->config_path))
    {
        // 提前保存后续重建文件名所需的可选映射路径。
        check_config(client);
    }
#if defined VITASTOR_C_API_VERSION && VITASTOR_C_API_VERSION >= 2
    // 用空数组收集新版客户端接受的字符串键值对。
    str_array opt = {};
    char version_buffer[32];
    // 用空格占满版本缓冲区，供 C 接口按字符串长度判断可写空间。
    memset(version_buffer, ' ', sizeof(version_buffer));
    // 保留末尾终止符，让版本探测能安全读取缓冲区长度。
    version_buffer[sizeof(version_buffer)-1] = '\0';
    // 把 QEMU 配置路径转换为客户端使用的键名。
    strarray_push_kv(&opt, "config_path", qdict_get_try_str(options, "config-path"));
    // 将前端的主机选项映射到客户端的 etcd 地址配置。
    strarray_push_kv(&opt, "etcd_address", qdict_get_try_str(options, "etcd-host"));
    // 把用户指定的元数据命名空间传给客户端。
    strarray_push_kv(&opt, "etcd_prefix", qdict_get_try_str(options, "etcd-prefix"));
    // 新版参数从字典取字符串，整数类型的开关不会由此加入数组。
    strarray_push_kv(&opt, "use_rdma", qdict_get_try_str(options, "use-rdma"));
    // 传递可选的 RDMA 设备名称。
    strarray_push_kv(&opt, "rdma_device", qdict_get_try_str(options, "rdma-device"));
    // 仅在端口选项能取为字符串时追加该参数。
    strarray_push_kv(&opt, "rdma_port_num", qdict_get_try_str(options, "rdma-port-num"));
    // 按字符串接口传入可选的 GID 索引。
    strarray_push_kv(&opt, "rdma_gid_index", qdict_get_try_str(options, "rdma-gid-index"));
    // 按字符串接口传入可选的最大传输单元。
    strarray_push_kv(&opt, "rdma_mtu", qdict_get_try_str(options, "rdma-mtu"));
    // 块设备要求绕过缓存时禁止客户端写回，否则允许按配置启用。
    strarray_push_kv(&opt, "client_writeback_allowed", (flags & BDRV_O_NOCACHE) ? "0" : "1");
#if defined VITASTOR_C_API_VERSION && VITASTOR_C_API_VERSION >= 6
    // 初始化阶段先禁止客户端自行退出，让打开方能够取得失败原因。
    strarray_push_kv(&opt, "client_exit_on_error", "0");
#endif
    // 把可写缓冲区作为特殊参数交给客户端回填库版本。
    strarray_push_kv(&opt, "__version_check_buffer", version_buffer);
    // 优先建立使用 io_uring 的客户端，数组长度按字符串个数传递。
    client->proxy = vitastor_c_create_uring_json(opt.items, opt.len);
    // 尚未核实库版本前默认由驱动补充事件调度。
    client->auto_loop = 0;
    // 成功创建环客户端后还需接通 QEMU 的完成通知。
    if (client->proxy)
    {
        // 申请可由 QEMU 监听的环事件描述符。
        client->uring_eventfd = vitastor_c_uring_register_eventfd(client->proxy);
        // 环已创建但通知描述符注册失败时不能继续使用该客户端。
        if (client->uring_eventfd < 0)
        {
            fprintf(stderr, "vitastor: failed to create io_uring eventfd: %s\n", strerror(errno));
            error_setg(errp, "failed to create io_uring eventfd");
            // 关闭部分初始化的设备，释放已经创建的客户端资源。
            vitastor_close(bs);
            // 此处直接返回不支持错误，不进入创建环失败的回退分支。
            return -EOPNOTSUPP;
        }
        // 监听可读事件，让 QEMU 在环有通知时推进客户端。
        universal_aio_set_fd_handler(client->ctx, client->uring_eventfd, vitastor_uring_handler, NULL, client);
        int vitastor_version[3] = { 0 };
        // 完整解析三个版本分量且主版本至少为二时才采用自动推进。
        if (sscanf(version_buffer, "%d.%d.%d", &vitastor_version[0], &vitastor_version[1], &vitastor_version[2]) == 3 &&
            vitastor_version[0] >= 2)
        {
            // 后续提交可省去驱动主动安排的事件回调。
            client->auto_loop = 1;
        }
    }
    // 环客户端创建失败后改用当前 C 接口支持的备用事件机制。
    else
    {
        // Writeback cache is unusable without io_uring because the client can't correctly flush on exit
        fprintf(stderr, "vitastor: failed to create io_uring: %s - I/O will be slower%s\n",
            strerror(errno), (flags & BDRV_O_NOCACHE ? "" : " and writeback cache will be disabled"));
#endif
#if defined VITASTOR_C_API_VERSION && VITASTOR_C_API_VERSION >= 3
        // The client handles its sockets in its own epoll, QEMU only polls the epoll descriptor
        // 追加禁用写回的同名选项，使回退客户端覆盖先前设置。
        strarray_push_kv(&opt, "client_writeback_allowed", "0");
        // 创建由客户端内部 epoll 统一管理套接字的实例。
        client->proxy = vitastor_c_create_epoll_json(opt.items, opt.len);
        // 统一就绪入口据此选择 epoll 分支。
        client->use_epoll = 1;
        // 回退客户端依靠自身事件机制，无需额外安排环回调。
        client->auto_loop = 1;
        // 取得聚合所有客户端事件的 epoll 描述符。
        client->uring_eventfd = vitastor_c_epoll_get_fd(client->proxy);
        // QEMU 只监听这个聚合描述符，再由客户端分发内部事件。
        universal_aio_set_fd_handler(client->ctx, client->uring_eventfd, vitastor_uring_handler, NULL, client);
#else
        // 旧接口没有统一事件描述符，禁止按环模式排队。
        client->uring_eventfd = -1;
        // 让旧版客户端通过驱动提供的注册函数逐个接入 QEMU。
        client->proxy = vitastor_c_create_qemu(
            vitastor_aio_set_fd_handler, client, client->config_path, client->etcd_host, client->etcd_prefix,
            client->use_rdma, client->rdma_device, client->rdma_port_num, client->rdma_gid_index, client->rdma_mtu, 0
        );
#endif
#if defined VITASTOR_C_API_VERSION && VITASTOR_C_API_VERSION >= 2
    }
    // 客户端已读取选项，释放临时键值指针数组。
    strarray_free(&opt);
#endif
    // 复制镜像名称供监听注册和整个设备生命周期使用。
    image = client->image = g_strdup(qdict_get_try_str(options, "image"));
    // 这里在读写打开标志存在时写入一，后续还会合并镜像属性。
    client->readonly = (flags & BDRV_O_RDWR) ? 1 : 0;
    // Get image metadata (size and readonly flag) or just wait until the client is ready
    // 清除完成标志，等待首次监听应答或客户端就绪通知。
    task.complete = 0;
    // 把打开任务绑定到块设备，以便完成时定位事件上下文。
    task.bs = bs;
    // 调用者已经在协程中时可以直接复用当前协程等待。
    if (qemu_in_coroutine())
    {
        // 在当前协程内发起元数据查询并等待完成。
        vitastor_co_get_metadata(&task);
    }
    else
    {
#if QEMU_VERSION_MAJOR >= 8
        // 新版非协程入口在设备异步上下文中启动元数据协程。
        aio_co_enter(bdrv_get_aio_context(bs), qemu_coroutine_create((void(*)(void*))vitastor_co_get_metadata, &task));
#elif QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR >= 9 || QEMU_VERSION_MAJOR >= 3
        // 中间版本通过块设备提供的协程入口启动查询。
        bdrv_coroutine_enter(bs, qemu_coroutine_create((void(*)(void*))vitastor_co_get_metadata, &task));
#else
        // 更早版本直接进入新建的元数据协程。
        qemu_coroutine_enter(qemu_coroutine_create((void(*)(void*))vitastor_co_get_metadata, &task));
#endif
        // 同步打开方持续驱动事件，直到延迟完成回调置位。
        BDRV_POLL_WHILE(bs, !task.complete);
    }
#if defined VITASTOR_C_API_VERSION && VITASTOR_C_API_VERSION >= 6
    // 就绪等待结束后另查初始化失败状态，避免把收到回调当成成功。
    if ((ret = vitastor_c_is_failed(client->proxy, &errstr)))
    {
        // 把客户端提供的初始化失败原因交给 QEMU。
        error_setg(errp, errstr);
        // 释放 C 接口为错误说明分配的字符串。
        free(errstr);
        // 初始化失败时撤销事件监听并销毁客户端。
        vitastor_close(bs);
        // 按块层约定把客户端错误码转换为负值。
        return -ret;
    }
    // 初始化成功后为运行期致命错误安装退出回调。
    vitastor_c_on_fatal_error(client->proxy, vitastor_err_exit, NULL);
#endif
    // 恢复打开时保留的名称指针，用它选择元数据来源。
    client->image = image;
    // 名称模式从首次监听应答提取镜像配置。
    if (client->image)
    {
        // 把通用任务返回值还原为可持续查询的监听句柄。
        client->watch = (void*)task.ret;
        // 将已有标志与监听返回的只读属性做逻辑或。
        client->readonly = client->readonly || vitastor_c_inode_get_readonly(client->watch);
        // 优先采用镜像元数据记录的字节容量。
        client->size = vitastor_c_inode_get_size(client->watch);
        // 监听存在但镜像编号为零时按镜像不存在处理。
        if (!vitastor_c_inode_get_num(client->watch))
        {
            error_setg(errp, "image does not exist");
            // 释放为不存在的镜像建立的客户端和监听资源。
            vitastor_close(bs);
            // 向打开方明确返回目标不存在。
            return -ENOENT;
        }
        // 监听没有提供非零容量时才尝试使用显式大小。
        if (!client->size)
        {
            // 读取备用字节容量，缺失时留零交给统一校验。
            client->size = qdict_get_try_int(options, "size", 0);
        }
    }
    else
    {
        // 编号模式没有需要持续跟踪的名称监听。
        client->watch = NULL;
        // 取得用户提供的原始镜像编号。
        client->inode = qdict_get_try_int(options, "inode", 0);
        // 读取可独立指定的池号，零表示保留编号高位。
        client->pool = qdict_get_try_int(options, "pool", 0);
        // 只有显式提供非零池号时才重组完整编号。
        if (client->pool)
        {
            // 保留编号低位，把显式池号写入预留的高位。
            client->inode = (client->inode & (((uint64_t)1 << (64-POOL_ID_BITS)) - 1)) | (client->pool << (64-POOL_ID_BITS));
        }
        // 编号模式直接以选项中的字节数作为容量。
        client->size = qdict_get_try_int(options, "size", 0);
        // 就绪回调返回零，此处将其作为空句柄交给关闭监听接口。
        vitastor_c_close_watch(client->proxy, (void*)task.ret);
    }
    // 两种定位方式最终都必须得到非零容量。
    if (!client->size)
    {
        error_setg(errp, "image size not specified");
        // 容量校验失败时走与正常关闭相同的清理路径。
        vitastor_close(bs);
        // 将无法确定设备大小报告为参数错误。
        return -EINVAL;
    }
    // 把镜像容量换算为 QEMU 记录的完整扇区数。
    bs->total_sectors = client->size / BDRV_SECTOR_SIZE;
#if QEMU_VERSION_MAJOR > 5 || QEMU_VERSION_MAJOR == 5 && QEMU_VERSION_MINOR >= 1
    /* When extending regular files, we get zeros from the OS */
    // 向支持该标志的块层声明截断接口可接收补零请求。
    bs->supported_truncate_flags = BDRV_REQ_ZERO_WRITE;
#endif
    //client->aio_context = bdrv_get_aio_context(bs);
    // 从选项字典移除已消费的 RDMA 配置，避免上层再次解析。
    qdict_del(options, "use-rdma");
    qdict_del(options, "rdma-mtu");
    qdict_del(options, "rdma-gid-index");
    qdict_del(options, "rdma-port-num");
    qdict_del(options, "rdma-device");
    // 清除已转存到客户端的配置路径和元数据连接选项。
    qdict_del(options, "config-path");
    qdict_del(options, "etcd-host");
    qdict_del(options, "etcd-prefix");
    // 移除已经用于定位镜像的名称、编号和池号。
    qdict_del(options, "image");
    qdict_del(options, "inode");
    qdict_del(options, "pool");
    // 容量和父链查询策略已经保存到设备私有状态。
    qdict_del(options, "size");
    qdict_del(options, "skip-parents");
    // 客户端可用且容量有效后才向块层报告打开成功。
    return 0;
}

// 关闭设备时先停止事件入口和排队工作，再释放客户端及缓存。
static void vitastor_close(BlockDriverState *bs)
{
    VitastorClient *client = bs->opaque;
#ifdef VITASTOR_ONLINE_RESIZE
    // Prevent scheduling of new size change B/H and wait for the scheduled one
    // 与监听回调互斥地切换到关闭状态。
    qemu_mutex_lock(&client->mutex);
    // 后续镜像变化不再创建新的容量通知。
    client->closing = 1;
    // 等待已排队通知前释放锁，让容量回调能够进入。
    qemu_mutex_unlock(&client->mutex);
    // 已有容量回调排队时不能立即丢弃监听句柄。
    if (client->bh_resize_scheduled)
    {
        // 驱动事件循环，直到容量回调清除排队标记。
        BDRV_POLL_WHILE(bs, client->bh_resize_scheduled);
    }
    // 断开设备对监听句柄的引用，后续不再读取镜像配置。
    client->watch = NULL;
#endif
    // 只有接入统一事件描述符的客户端需要撤销这条监听。
    if (client->uring_eventfd >= 0)
    {
        // clear the eventfd handler
        // 从当前上下文注销统一可读回调，切断新的就绪通知。
        universal_aio_set_fd_handler(client->ctx, client->uring_eventfd, NULL, NULL, NULL);
        int wait_bh = 0;
        // 与事件处理入口互斥地禁用后续调度并检查现有任务。
        qemu_mutex_lock(&client->mutex);
        // clear uring_eventfd itself to prevent future scheduling of new B/H
        // 负值使调度函数拒绝再次排入客户端事件。
        client->uring_eventfd = -1;
        // 在同一临界区记录是否还需要等待已排队的回调。
        wait_bh = client->bh_uring_scheduled;
        // 放锁后才能让待执行的事件处理函数取得客户端锁。
        qemu_mutex_unlock(&client->mutex);
        // 没有已排队事件时可以直接进入销毁阶段。
        if (wait_bh)
        {
            // wait until existing scheduled B/H is ran
            // 等待旧事件处理清除调度标记，再继续回收设备。
            BDRV_POLL_WHILE(bs, client->bh_uring_scheduled);
        }
    }
    // 销毁 C 客户端及其内部集群和事件管理对象。
    vitastor_c_destroy(client->proxy);
    // 旧版逐描述符模式可能还持有回调指针数组。
    if (client->fds)
    {
        // 释放设备维护的描述符索引数组。
        free(client->fds);
        // 清除数组地址，避免关闭后继续引用旧存储。
        client->fds = NULL;
        // 将有效条目数和已分配槽位数一并归零。
        client->fd_alloc = client->fd_count = 0;
    }
    // 客户端事件入口停用后销毁设备互斥锁。
    qemu_mutex_destroy(&client->mutex);
    // 归还打开时复制的客户端配置路径。
    if (client->config_path)
        g_free(client->config_path);
    // 释放设备持有的元数据服务地址副本。
    if (client->etcd_host)
        g_free(client->etcd_host);
    // 释放打开时保存的元数据键前缀。
    if (client->etcd_prefix)
        g_free(client->etcd_prefix);
    // 释放从配置文件额外读取的映射路径。
    if (client->file_mirror_path)
        g_free(client->file_mirror_path);
    // 归还为旧接口保留的 RDMA 设备名。
    if (client->rdma_device)
        g_free(client->rdma_device);
    // 释放建立镜像监听时复制的名称。
    if (client->image)
        g_free(client->image);
    // 设备不再接受块状态查询，归还最后一份位图。
    free(client->last_bitmap);
    // 清空缓存指针，避免继续引用已释放的位图。
    client->last_bitmap = NULL;
}

// Unregister all event sources from the current AioContext. Called by the
// block layer before bs is moved to a different AioContext (e.g. during live
// migration, drain, dataplane switching). The block layer guarantees that no
// requests are in flight at this point.
// 块层排空请求后，从旧异步上下文撤下设备事件源。
static void vitastor_detach_aio_context(BlockDriverState *bs)
{
    VitastorClient *client = bs->opaque;
    int i;
#if defined VITASTOR_C_API_VERSION && VITASTOR_C_API_VERSION >= 2
    // 统一描述符有效时先停止旧上下文接收新事件。
    if (client->uring_eventfd >= 0)
    {
        // 仅注销事件处理函数，保留描述符供新上下文接管。
        universal_aio_set_fd_handler(client->ctx, client->uring_eventfd, NULL, NULL, NULL);
        // Wait until any scheduled B/H is processed before switching contexts:
        // it would otherwise fire on the old context with stale state.
        // 此前主动安排的回调可能仍挂在旧上下文。
        if (client->bh_uring_scheduled)
        {
            // 等旧回调执行并清除标记后再允许上下文切换。
            BDRV_POLL_WHILE(bs, client->bh_uring_scheduled);
        }
    }
#endif
    // 逐个遍历旧接口保留的有效描述符记录。
    for (i = 0; i < client->fd_count; i++)
    {
        // 从旧上下文撤销监听，但保留原读写回调及参数。
        universal_aio_set_fd_handler(client->ctx, client->fds[i]->fd, NULL, NULL, NULL);
    }
}

// (Re-)register all event sources on the new AioContext.
// 块设备迁入新上下文后恢复原有的事件监听。
static void vitastor_attach_aio_context(BlockDriverState *bs, AioContext *new_ctx)
{
    VitastorClient *client = bs->opaque;
    int i;
    // 先更新设备所属上下文，使新调度都投向迁入位置。
    client->ctx = new_ctx;
#if defined VITASTOR_C_API_VERSION && VITASTOR_C_API_VERSION >= 2
    // 环或 epoll 描述符仍有效时恢复统一事件入口。
    if (client->uring_eventfd >= 0)
    {
        // 将原客户端的聚合可读通知注册到新上下文。
        universal_aio_set_fd_handler(new_ctx, client->uring_eventfd, vitastor_uring_handler, NULL, client);
    }
#endif
    // 旧接口逐条恢复迁移前启用的描述符。
    for (i = 0; i < client->fd_count; i++)
    {
        // 取回该描述符原来的读写方向和客户端回调参数。
        VitastorFdData *fdd = client->fds[i];
        // 按原先启用的方向重新挂接带锁包装函数。
        universal_aio_set_fd_handler(new_ctx, fdd->fd,
            fdd->fd_read ? vitastor_aio_fd_read : NULL,
            fdd->fd_write ? vitastor_aio_fd_write : NULL,
            fdd);
    }
}

#if QEMU_VERSION_MAJOR >= 3 || QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR >= 2
// 根据设备定位方式重建块层保存的准确文件名。
static void vitastor_refresh_filename(BlockDriverState *bs)
{
    VitastorClient *client = bs->opaque;
    size_t len = 0;
    int n = 0;
    // 有镜像名且配置了映射路径时优先采用文件路径形式。
    if (client->image && client->file_mirror_path)
    {
        len = snprintf(bs->exact_filename, sizeof(bs->exact_filename), "%s%s", client->file_mirror_path, client->image);
        // 文件映射已确定时不再附加集群连接参数。
        return;
    }
    len = snprintf(bs->exact_filename, sizeof(bs->exact_filename), "vitastor://");
    // 协议前缀未占满缓冲区时才继续追加镜像标识。
    if (len < sizeof(bs->exact_filename))
    {
        // 名称模式保留镜像名，编号模式需同时记录池号、编号和容量。
        if (client->image)
            len += snprintf(bs->exact_filename+len, sizeof(bs->exact_filename)-len, "%cimage=%s", (n++ ? '&' : '?'), client->image);
        else
            len += snprintf(bs->exact_filename+len, sizeof(bs->exact_filename)-len, "%cpool=%ju&inode=%ju&size=%ju", (n++ ? '&' : '?'), client->pool, client->inode, client->size);
    }
    // 有配置文件且仍有空间时保留配置来源。
    if (client->config_path && len < sizeof(bs->exact_filename))
        len += snprintf(bs->exact_filename+len, sizeof(bs->exact_filename)-len, "%cconfig_path=%s", (n++ ? '&' : '?'), client->config_path);
    // 显式指定了元数据地址时将其带入重建的文件名。
    if (client->etcd_host && len < sizeof(bs->exact_filename))
        len += snprintf(bs->exact_filename+len, sizeof(bs->exact_filename)-len, "%cetcd_host=%s", (n++ ? '&' : '?'), client->etcd_host);
    // 保留非空指针指向的元数据前缀，便于再次定位同一集群。
    if (client->etcd_prefix && len < sizeof(bs->exact_filename))
        len += snprintf(bs->exact_filename+len, sizeof(bs->exact_filename)-len, "%cetcd_prefix=%s", (n++ ? '&' : '?'), client->etcd_prefix);
}
#endif

// Return the image's pool bitmap granularity. Vitastor requires all I/O
// offsets and lengths to be aligned to it, so it has to be advertised to the
// block layer as request alignment and reported as the allocation granularity.
// 查询镜像所属池的位图粒度，作为块层对齐和分配信息的依据。
static uint32_t vitastor_get_bitmap_granularity(BlockDriverState *bs)
{
    VitastorClient *client = bs->opaque;
    uint32_t granularity = 0;
    // 客户端尚未建立时跳过池配置查询并使用默认粒度。
    if (client->proxy)
    {
        // 读取监听编号和池配置时与客户端元数据更新互斥。
        qemu_mutex_lock(&client->mutex);
        // 名称模式采用监听中的当前编号，编号模式直接使用固定值。
        uint64_t inode = client->watch ? vitastor_c_inode_get_num(client->watch) : client->inode;
        // 编号有效时才能从高位定位所属池。
        if (inode)
            // 从池配置取得位图每一位覆盖的字节数。
            granularity = vitastor_c_inode_get_bitmap_granularity(client->proxy, inode);
        // 读取完池参数后允许客户端继续处理元数据变化。
        qemu_mutex_unlock(&client->mutex);
    }
    // 无法取得非零粒度时按四千零九十六字节向块层报告。
    return granularity ? granularity : 4096;
}

#if QEMU_VERSION_MAJOR >= 3 || QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR > 2
// 向 QEMU 分别报告设备的物理块大小和逻辑扇区大小。
static int vitastor_probe_blocksizes(BlockDriverState *bs, BlockSizes *bsz)
{
    // 物理块至少为四 KiB，池分配粒度更大时采用池粒度。
    bsz->phys = MAX(vitastor_get_bitmap_granularity(bs), 4096);
    // 逻辑扇区固定为五百一十二字节。
    bsz->log = 512;
    return 0;
}
#endif

#if QEMU_VERSION_MAJOR >= 3 || QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR >= 12
// 创建选项入口只校验目标文件名，不向集群写入镜像元数据。
static int coroutine_fn vitastor_co_create_opts(
#if QEMU_VERSION_MAJOR >= 4
    BlockDriver *drv,
#endif
    const char *url, QemuOpts *opts, Error **errp)
{
    QDict *options;
    int ret;

    // 分配临时字典接收创建目标的解析结果。
    options = qdict_new();
    // 复用打开路径的协议和镜像定位校验。
    vitastor_parse_filename(url, options, errp);
    // 解析报告错误时结束创建并交还失败状态。
    if (*errp)
    {
        // 保留解析器给出的具体错误，函数返回通用失败值。
        ret = -1;
        goto out;
    }

    // inodes don't require creation in Vitastor. FIXME: They will when there will be some metadata

    // 目标参数合法即可成功返回，此处没有远端建卷操作。
    ret = 0;
out:
    // 无论校验成功与否都释放临时选项字典。
    qobject_unref(options);
    return ret;
}
#endif

#if QEMU_VERSION_MAJOR >= 3
// 截断入口只更新驱动缓存的字节容量，尚未修改远端镜像。
static int coroutine_fn vitastor_co_truncate(BlockDriverState *bs, int64_t offset,
#if QEMU_VERSION_MAJOR >= 4
    bool exact,
#endif
    PreallocMode prealloc,
#if QEMU_VERSION_MAJOR >= 5 && QEMU_VERSION_MINOR >= 1 || QEMU_VERSION_MAJOR > 5 || defined RHEL_BDRV_CO_TRUNCATE_FLAGS
    BdrvRequestFlags flags,
#endif
    Error **errp)
{
    VitastorClient *client = bs->opaque;

    // 仅支持不预分配的模式，其他模式不能继续调整容量。
    if (prealloc != PREALLOC_MODE_OFF)
    {
        error_setg(errp, "Unsupported preallocation mode '%s'", PreallocMode_str(prealloc));
        // 在修改缓存容量前向块层返回不支持错误。
        return -ENOTSUP;
    }

    // TODO: Resize inode to <offset> bytes
#if QEMU_VERSION_MAJOR >= 4
    // 要求精确大小时允许缩小，否则只在目标更大时扩展。
    client->size = exact || client->size < offset ? offset : client->size;
#else
    // 没有精确大小参数的旧接口直接采用请求的字节容量。
    client->size = offset;
#endif

    // 成功只表示本地容量已按当前接口语义更新。
    return 0;
}
#endif

// 向块层提供镜像的分配单位，供上层判断区间粒度。
static int vitastor_get_info(BlockDriverState *bs, BlockDriverInfo *bdi)
{
    // 用池位图的每位字节数作为块设备簇大小。
    bdi->cluster_size = vitastor_get_bitmap_granularity(bs);
    return 0;
}

// 从设备缓存返回当前可见的镜像字节长度。
static int64_t vitastor_getlength(BlockDriverState *bs)
{
    VitastorClient *client = bs->opaque;
    // 直接使用打开、容量通知或本地截断更新的值。
    return client->size;
}

#if QEMU_VERSION_MAJOR >= 3 || QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR > 0
// 按池位图粒度刷新请求范围和缓冲区的对齐要求。
static void vitastor_refresh_limits(BlockDriverState *bs, Error **errp)
#else
// 旧版限制刷新接口还需要返回整数状态。
static int vitastor_refresh_limits(BlockDriverState *bs)
#endif
{
    // 一次取得当前镜像粒度，供本轮各项对齐限制共用。
    uint32_t granularity = vitastor_get_bitmap_granularity(bs);
    // 要求块层提交的字节偏移和长度满足池粒度。
    bs->bl.request_alignment = granularity;
#if QEMU_VERSION_MAJOR >= 3 || QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR > 3
    // 支持最小内存对齐字段的版本同时约束缓冲区地址。
    bs->bl.min_mem_alignment = granularity;
#endif
    // 把同一粒度公布为首选内存对齐值。
    bs->bl.opt_mem_alignment = granularity;
#if QEMU_VERSION_MAJOR < 2 || QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR == 0
    // 旧版调用者通过零返回值确认限制刷新成功。
    return 0;
#endif
}

//static int64_t vitastor_get_allocated_file_size(BlockDriverState *bs)
//{
//    return 0;
//}

// Move the running coroutine to the BlockDriverState's home AioContext.
//
// The block-coroutine-wrapper generator sets poll_state.ctx to
// qemu_get_current_aio_context() in the sync wrappers (bdrv_flush(),
// bdrv_pread() etc.). When bdrv_flush_all() runs under BQL from outside the
// bs's iothread (e.g. on the migration thread inside do_vm_stop()), that is
// the main AioContext, not the iothread that actually owns the bs. The
// coroutine then runs on the wrong context while completions are delivered on
// the iothread, and racing aio_co_schedule() vs. qemu_aio_coroutine_enter()
// on the same coroutine triggers "Co-routine was already scheduled in
// aio_co_schedule" and aborts the process (observed during live migration).
//
// aio_co_reschedule_self() is a no-op when we are already on the target ctx.
#if QEMU_VERSION_MAJOR > 5 || QEMU_VERSION_MAJOR == 5 && QEMU_VERSION_MINOR >= 2
#define vitastor_co_pin_to_bs_ctx(bs) aio_co_reschedule_self(bdrv_get_aio_context(bs))
#else
#define vitastor_co_pin_to_bs_ctx(bs) ((void)0)
#endif

// 初始化本次请求的等待状态并绑定发起协程和块设备。
static void vitastor_co_init_task(BlockDriverState *bs, VitastorRPC *task)
{
    // 整体初始化使完成标记、返回值和可选指针从零开始。
    *task = (VitastorRPC) {
        // 记住需要在完成阶段恢复的当前协程。
        .co     = qemu_coroutine_self(),
        // 保留块设备以便异步回调找到正确的投递上下文。
        .bs     = bs,
    };
}

// 在 QEMU 延迟回调中发布完成状态并恢复等待协程。
static void vitastor_co_generic_bh_cb(void *opaque)
{
    VitastorRPC *task = opaque;
    // 先标记结果可用，再唤醒协程，避免恢复后继续等待。
    task->complete = 1;
    // 当前已经是目标协程时无需再次进入同一个协程。
    if (qemu_coroutine_self() != task->co)
    {
#if QEMU_VERSION_MAJOR >= 3 || QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR > 8
        // 通知异步调度器恢复等待该任务的协程。
        aio_co_wake(task->co);
#else
#if QEMU_VERSION_MAJOR == 2
        // 旧版回调对象由任务显式持有，在恢复协程前删除。
        qemu_bh_delete(task->bh);
#endif
        // 旧版接口直接重新进入挂起的请求协程。
        qemu_coroutine_enter(task->co, NULL);
        // 按旧接口释放本次异步等待占用的引用。
        qemu_aio_release(task);
#endif
    }
}

// 接收客户端返回值，把协程恢复延后到块设备事件上下文。
static void vitastor_co_generic_cb(void *opaque, long retval)
{
    VitastorRPC *task = opaque;
    // 先保存操作结果，此时等待方的完成标记尚未置位。
    task->ret = retval;
#if QEMU_VERSION_MAJOR > 4 || QEMU_VERSION_MAJOR == 4 && QEMU_VERSION_MINOR >= 2
    // 通过支持回放的单次事件把结果送到设备所属上下文。
    replay_bh_schedule_oneshot_event(bdrv_get_aio_context(task->bs), vitastor_co_generic_bh_cb, opaque);
#elif QEMU_VERSION_MAJOR >= 3 || QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR >= 8
    // 没有回放接口时直接排队一次性完成回调。
    aio_bh_schedule_oneshot(bdrv_get_aio_context(task->bs), vitastor_co_generic_bh_cb, opaque);
#elif QEMU_VERSION_MAJOR >= 2
    // 旧版 QEMU 为本次任务单独创建可删除的完成对象。
    task->bh = aio_bh_new(bdrv_get_aio_context(task->bs), vitastor_co_generic_bh_cb, opaque);
    // 将完成对象排队，避免在客户端回调栈内直接恢复请求。
    qemu_bh_schedule(task->bh);
#else
    // 更早版本通过全局事件接口创建完成回调。
    task->bh = qemu_bh_new(vitastor_co_generic_bh_cb, opaque);
    // 安排全局回调在后续事件循环中交付结果。
    qemu_bh_schedule(task->bh);
#endif
}

// 适配带版本号的读应答，块层只消费字节数或负错误码。
static void vitastor_co_read_cb(void *opaque, long retval, uint64_t version)
{
    // 忽略读版本，把返回值送入通用协程完成路径。
    vitastor_co_generic_cb(opaque, retval);
}

// 把 QEMU 的字节范围读请求提交给 Vitastor 并等待结果。
static int coroutine_fn vitastor_co_preadv(BlockDriverState *bs,
#if QEMU_VERSION_MAJOR >= 7 || QEMU_VERSION_MAJOR == 6 && QEMU_VERSION_MINOR >= 2
    int64_t offset, int64_t bytes, QEMUIOVector *iov, BdrvRequestFlags flags
#else
    uint64_t offset, uint64_t bytes, QEMUIOVector *iov, int flags
#endif
)
{
    VitastorClient *client = bs->opaque;
    VitastorRPC task;
    // 先迁到设备所属上下文，避免提交协程与完成事件跨线程竞争。
    vitastor_co_pin_to_bs_ctx(bs);
    // 准备本次读请求的栈上等待任务。
    vitastor_co_init_task(bs, &task);
    // 保留调用者的向量引用，读数据写入其各段缓冲区。
    task.iov = iov;

    // 提交前从监听取得当前镜像编号，固定编号模式无需查询。
    uint64_t inode = client->watch ? vitastor_c_inode_get_num(client->watch) : client->inode;
    // 在客户端锁内提交读取，避免与事件循环同时操作客户端。
    qemu_mutex_lock(&client->mutex);
    // 按字节偏移和长度提交各段地址及段数，回调携带本次任务。
    vitastor_c_read(client->proxy, inode, offset, bytes, iov->iov, iov->niov, vitastor_co_read_cb, &task);
    // 客户端未自行推进事件时由驱动补充调度。
    if (!client->auto_loop)
        // 安排处理刚提交的读请求及其后续完成事件。
        vitastor_schedule_uring_handler(client);
    // 让出协程前释放锁，使客户端事件处理能够执行。
    qemu_mutex_unlock(&client->mutex);

    // 只在完成回调已发布结果后结束等待。
    while (!task.complete)
    {
        // 挂起当前读协程，保留栈上任务和调用方缓冲区。
        qemu_coroutine_yield();
    }

    // 完整读取才返回成功，负错误原样传递，其余长度不符按输入输出错误处理。
    return task.ret == bytes ? 0 : (task.ret < 0 ? task.ret : -EIO);
}

// 把 QEMU 的字节范围写请求转交客户端并校验最终返回长度。
static int coroutine_fn vitastor_co_pwritev(BlockDriverState *bs,
#if QEMU_VERSION_MAJOR >= 7 || QEMU_VERSION_MAJOR == 6 && QEMU_VERSION_MINOR >= 2
    int64_t offset, int64_t bytes, QEMUIOVector *iov, BdrvRequestFlags flags
#else
    uint64_t offset, uint64_t bytes, QEMUIOVector *iov, int flags
#endif
)
{
    VitastorClient *client = bs->opaque;
    VitastorRPC task;
    // 让写入和对应完成通知在设备所属上下文衔接。
    vitastor_co_pin_to_bs_ctx(bs);
    // 为这笔写入记录等待协程并清除完成状态。
    vitastor_co_init_task(bs, &task);
    // 保留写入数据所在的调用方向量。
    task.iov = iov;

    // 写入可能改变分配状态，已有位图不能继续作为查询依据。
    if (client->last_bitmap)
    {
        // Invalidate last bitmap on write
        // 提交前释放前一次块状态查询缓存的位图。
        free(client->last_bitmap);
        // 即使后续写入失败也不会重新启用这份旧缓存。
        client->last_bitmap = NULL;
    }

    // 选择监听当前指向的镜像或显式指定的固定编号。
    uint64_t inode = client->watch ? vitastor_c_inode_get_num(client->watch) : client->inode;
    // 串行化写提交与客户端事件处理，锁不覆盖异步等待。
    qemu_mutex_lock(&client->mutex);
    // 传入字节区间和分散数据，版本参数为零表示不要求匹配旧版本。
    vitastor_c_write(client->proxy, inode, offset, bytes, 0, iov->iov, iov->niov, vitastor_co_generic_cb, &task);
    // 仅在客户端不自动推进时额外安排事件处理。
    if (!client->auto_loop)
        // 让事件循环继续推进这笔写入，重复调度由设备标记合并。
        vitastor_schedule_uring_handler(client);
    // 提交后立即解锁，让完成事件能够进入客户端。
    qemu_mutex_unlock(&client->mutex);

    // 等待写回调的延迟通知，提交返回本身不代表写入完成。
    while (!task.complete)
    {
        // 让出当前协程，同时保持写任务及向量在等待期间有效。
        qemu_coroutine_yield();
    }

    // 返回字节数须与请求一致，短写报错，客户端负错误直接上送。
    return task.ret == bytes ? 0 : (task.ret < 0 ? task.ret : -EIO);
}

#if defined VITASTOR_C_API_VERSION && VITASTOR_C_API_VERSION >= 1
#if QEMU_VERSION_MAJOR >= 2 || QEMU_VERSION_MAJOR == 1 && QEMU_VERSION_MINOR >= 7
// 接收客户端移交的位图并根据当前缓存区间决定是否复用。
static void vitastor_co_read_bitmap_cb(void *opaque, long retval, uint8_t *bitmap)
{
    VitastorRPC *task = opaque;
    VitastorClient *client = task->bs->opaque;
    // 保存位图读取结果，等待方据此区分有效位图和错误。
    task->ret = retval;
    // 读取失败时不接收位图，也不替换设备缓存。
    if (retval >= 0)
    {
        // 成功时先让本次任务持有返回内容，供恢复后扫描。
        task->bitmap = bitmap;
        // 只有镜像编号、起点和长度仍与当前缓存目标一致才更新共享缓存。
        if (client->last_bitmap_inode == task->inode &&
            client->last_bitmap_offset == task->offset &&
            client->last_bitmap_len == task->len)
        {
            // 替换前释放该缓存位置原有的位图内容。
            free(client->last_bitmap);
            // 设备缓存与本次任务引用同一份返回位图。
            client->last_bitmap = bitmap;
        }
    }
#if QEMU_VERSION_MAJOR > 4 || QEMU_VERSION_MAJOR == 4 && QEMU_VERSION_MINOR >= 2
    // 位图或错误准备好后通过回放事件通知等待协程。
    replay_bh_schedule_oneshot_event(bdrv_get_aio_context(task->bs), vitastor_co_generic_bh_cb, opaque);
#elif QEMU_VERSION_MAJOR >= 3 || QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR >= 8
    // 较早版本把位图完成通知排入块设备异步上下文。
    aio_bh_schedule_oneshot(bdrv_get_aio_context(task->bs), vitastor_co_generic_bh_cb, opaque);
#elif QEMU_VERSION_MAJOR >= 2
    // 缺少一次性接口时为位图任务创建独立完成对象。
    task->bh = aio_bh_new(bdrv_get_aio_context(task->bs), vitastor_co_generic_bh_cb, opaque);
    // 安排旧版完成对象在事件循环中置位并恢复等待者。
    qemu_bh_schedule(task->bh);
#else
    // 更早版本为本次位图结果创建全局延迟回调。
    task->bh = qemu_bh_new(vitastor_co_generic_bh_cb, opaque);
    // 将位图完成通知交给旧版全局事件队列。
    qemu_bh_schedule(task->bh);
#endif
}

// 按分配位图回答从指定字节位置开始的块状态及覆盖长度。
static int coroutine_fn vitastor_co_block_status(BlockDriverState *bs,
#if QEMU_VERSION_MAJOR > 10 || QEMU_VERSION_MAJOR == 10 && QEMU_VERSION_MINOR >= 1 || defined BDRV_WANT_PRECISE
    unsigned int mode,
#else
    bool want_zero,
#endif
    int64_t offset, int64_t bytes, int64_t *pnum, int64_t *map, BlockDriverState **file)
{
    // Allocated => return BDRV_BLOCK_DATA|BDRV_BLOCK_OFFSET_VALID
    // Not allocated => return 0
    // Error => return -errno
    // Set pnum to length of the extent, `*map` = `offset`, `*file` = `bs`
#if QEMU_VERSION_MAJOR > 10 || QEMU_VERSION_MAJOR == 10 && QEMU_VERSION_MINOR >= 1 || defined BDRV_WANT_PRECISE
    // 新版查询模式只有精确查询才逐段区分数据和空洞。
    int want_zero = (mode == BDRV_WANT_PRECISE);
#endif
    VitastorRPC task;
    VitastorClient *client = bs->opaque;
    // 在设备所属上下文访问缓存并等待可能产生的异步读取。
    vitastor_co_pin_to_bs_ctx(bs);
    // 先确定本次查询的镜像编号，防止复用其他镜像的位图。
    uint64_t inode = client->watch ? vitastor_c_inode_get_num(client->watch) : client->inode;
    // 默认尚未发现已分配数据，后续扫描决定返回标志。
    uint8_t bit = 0;
    // 精确查询只需缓存覆盖起始字节，粗略查询要求覆盖整个请求。
    if (client->last_bitmap && client->last_bitmap_inode == inode &&
        client->last_bitmap_offset <= offset &&
        client->last_bitmap_offset+client->last_bitmap_len >= (want_zero ? offset+1 : offset+bytes))
    {
        // Use the previously read bitmap
        // 命中时使用生成该位图时记录的每位字节数。
        task.bitmap_granularity = client->last_bitmap_granularity;
        // 用缓存起点计算请求在位图内的相对位置。
        task.offset = client->last_bitmap_offset;
        // 保留缓存完整长度，作为精确扫描的结束边界。
        task.len = client->last_bitmap_len;
        // 直接借用已有位图，跳过客户端查询和协程等待。
        task.bitmap = client->last_bitmap;
    }
    else
    {
        // Read bitmap from this position, rounding to full inode PG blocks
        // 读取池内一个完整数据条带的字节数，用于扩大位图查询范围。
        uint32_t block_size = vitastor_c_inode_get_block_size(client->proxy, inode);
        // 池配置尚不能给出块大小时无法安全计算对齐区间。
        if (!block_size)
            // 通知上层稍后重试，本次尚未提交位图读取。
            return -EAGAIN;
        // Init coroutine
        // 缓存未命中，需要初始化异步任务接收新位图。
        vitastor_co_init_task(bs, &task);
        // 丢弃旧缓存，接下来记录新查询对应的镜像和区间。
        free(client->last_bitmap);
        // 任务和设备同时记录目标编号，供回调判断缓存是否仍匹配。
        task.inode = client->last_bitmap_inode = inode;
        // 保存池位图粒度，后续用它在字节偏移和位下标之间换算。
        task.bitmap_granularity = client->last_bitmap_granularity = vitastor_c_inode_get_bitmap_granularity(client->proxy, inode);
        // 把查询起点向下对齐到完整数据块边界。
        task.offset = client->last_bitmap_offset = offset / block_size * block_size;
        // 把请求末端向上对齐，再减去已对齐起点得到实际查询长度。
        task.len = client->last_bitmap_len = (offset+bytes+block_size-1) / block_size * block_size - task.offset;
        // 新结果到达前把任务和设备位图都标为空，避免命中旧内容。
        task.bitmap = client->last_bitmap = NULL;
        // 持客户端锁提交位图读取，防止与事件处理并行进入。
        qemu_mutex_lock(&client->mutex);
        // 按扩大后的字节区间查询，未设置跳过父链时合并父镜像位图。
        vitastor_c_read_bitmap(client->proxy, task.inode, task.offset, task.len, !client->skip_parents, vitastor_co_read_bitmap_cb, &task);
        // 客户端未自动推进时需主动安排位图请求的事件处理。
        if (!client->auto_loop)
            // 把本次位图读取并入设备待执行的客户端事件。
            vitastor_schedule_uring_handler(client);
        // 释放提交锁后才能等待客户端回调交付位图。
        qemu_mutex_unlock(&client->mutex);
        // 每次恢复都检查本次位图任务是否已完成。
        while (!task.complete)
        {
            // 挂起查询协程，让客户端处理位图读取及完成通知。
            qemu_coroutine_yield();
        }
        // 负返回值表示没有可供扫描的有效位图。
        if (task.ret < 0)
        {
            // Error
            // 直接把客户端错误交给块层，跳过区间计算。
            return task.ret;
        }
    }
    // 精确查询只返回从起点开始分配状态一致的一段。
    if (want_zero)
    {
        // Get precise mapping with all holes
        // 把起点相对位图首字节的距离换成起始位下标。
        uint64_t bmp_pos = (offset-task.offset) / task.bitmap_granularity;
        // 按实际读取长度计算可供扫描的总位数。
        uint64_t bmp_len = task.len / task.bitmap_granularity;
        // 起始位本身已占一个粒度，从下一位开始寻找变化。
        uint64_t bmp_end = bmp_pos+1;
        // 按低位在前的顺序提取起点的分配状态。
        bit = (task.bitmap[bmp_pos >> 3] >> (bmp_pos & 0x7)) & 1;
        // 逐位向后比较，遇到状态变化或读到位图末尾就停止。
        while (bmp_end < bmp_len && ((task.bitmap[bmp_end >> 3] >> (bmp_end & 0x7)) & 1) == bit)
        {
            // 把相同分配状态的下一位纳入当前连续区间。
            bmp_end++;
        }
        // 把连续位数换算为字节长度，此处没有再裁到请求长度。
        *pnum = (bmp_end-bmp_pos) * task.bitmap_granularity;
    }
    else
    {
        // Get larger allocated extents, possibly with false positives
        // 粗略查询从请求起点对应的位开始汇总分配情况。
        uint64_t bmp_pos = (offset-task.offset) / task.bitmap_granularity;
        // 按请求末端计算扫描上界，只检查这次查询涉及的区间。
        uint64_t bmp_end = (offset+bytes-task.offset) / task.bitmap_granularity;
        // 遍历请求范围，只要有一位已分配就把整段视为有数据。
        while (bmp_pos < bmp_end)
        {
            // 当前位置按八位对齐且剩余至少八位时可以整字节合并。
            if (!(bmp_pos & 7) && bmp_end >= bmp_pos+8)
            {
                // 当前位图字节非零即表示这八个分配单位中存在数据。
                bit = bit || task.bitmap[bmp_pos >> 3];
                // 整字节处理后跨过刚检查的八个位。
                bmp_pos += 8;
            }
            else
            {
                // 首尾不足一个完整字节时只合并当前位置的分配位。
                bit = bit || ((task.bitmap[bmp_pos >> 3] >> (bmp_pos & 0x7)) & 1);
                // 单步推进到下一个待检查的分配单位。
                bmp_pos++;
            }
        }
        // 粗略模式统一返回请求的完整字节长度。
        *pnum = bytes;
    }
    // 仅在判定为数据区间时填写有效的底层映射。
    if (bit)
    {
        // 映射起点沿用请求在镜像内的原始字节偏移。
        *map = offset;
        // 告诉上层该区间直接由当前块设备提供。
        *file = bs;
    }
    // 有数据时同时标明映射偏移有效，空洞返回零标志。
    return (bit ? (BDRV_BLOCK_DATA|BDRV_BLOCK_OFFSET_VALID) : 0);
}
#endif
#if QEMU_VERSION_MAJOR == 1 && QEMU_VERSION_MINOR >= 7 || QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR < 12
// QEMU 1.7-2.11
// 为旧版按扇区查询块状态的接口适配字节区间实现。
static int64_t coroutine_fn vitastor_co_get_block_status(BlockDriverState *bs,
    int64_t sector_num, int nb_sectors, int *pnum, BlockDriverState **file)
{
    // 为字节接口预留映射偏移输出位置。
    int64_t map = 0;
    // 先按字节接收连续区间长度，错误时初值为零。
    int64_t pnumbytes = 0;
    // 把起始扇区和扇区数换成字节，选择精确查询路径。
    int r = vitastor_co_block_status(bs, 1, sector_num*BDRV_SECTOR_SIZE, nb_sectors*BDRV_SECTOR_SIZE, &pnumbytes, &map, &file);
    // 把字节区间长度换回旧版调用者要求的扇区数。
    *pnum = pnumbytes/BDRV_SECTOR_SIZE;
    // 将查询标志或负错误码直接交回旧版块层。
    return r;
}
#endif
#endif

#if !( QEMU_VERSION_MAJOR >= 3 || QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR >= 7 )
// 把旧版按扇区发起的向量读转入统一字节读路径。
static int coroutine_fn vitastor_co_readv(BlockDriverState *bs, int64_t sector_num, int nb_sectors, QEMUIOVector *iov)
{
    // 同时换算起始位置和请求长度，沿用原向量且不附加请求标志。
    return vitastor_co_preadv(bs, sector_num*BDRV_SECTOR_SIZE, nb_sectors*BDRV_SECTOR_SIZE, iov, 0);
}

// 把旧版按扇区发起的向量写转入统一字节写路径。
static int coroutine_fn vitastor_co_writev(BlockDriverState *bs, int64_t sector_num, int nb_sectors, QEMUIOVector *iov)
{
    // 将扇区范围换成字节后复用相同的写入和完成检查。
    return vitastor_co_pwritev(bs, sector_num*BDRV_SECTOR_SIZE, nb_sectors*BDRV_SECTOR_SIZE, iov, 0);
}
#endif

// 将块层刷新请求转换为客户端同步操作并等待最终状态。
static int coroutine_fn vitastor_co_flush(BlockDriverState *bs)
{
    VitastorClient *client = bs->opaque;
    VitastorRPC task;
    // 先切回设备所属上下文，避免迁移线程与完成线程争用同一协程。
    vitastor_co_pin_to_bs_ctx(bs);
    // 为同步操作建立独立任务，保存需要恢复的协程。
    vitastor_co_init_task(bs, &task);

    // 持锁将同步操作交给客户端，与读写提交和事件推进串行。
    qemu_mutex_lock(&client->mutex);
    // 请求客户端同步此前的脏写入，回调只交付同步状态。
    vitastor_c_sync(client->proxy, vitastor_co_generic_cb, &task);
    // 客户端不会自动推进时补充一次事件调度。
    if (!client->auto_loop)
        // 安排处理同步请求及其后续应答。
        vitastor_schedule_uring_handler(client);
    // 等待同步完成前释放客户端锁，让应答处理得以执行。
    qemu_mutex_unlock(&client->mutex);

    // 完成标记未置位时不能向块层结束本次刷新。
    while (!task.complete)
    {
        // 挂起刷新协程，等待同步结果经延迟回调发布。
        qemu_coroutine_yield();
    }

    // 同步返回的是状态码，直接交给块层，无需核对字节数。
    return task.ret;
}

#if QEMU_VERSION_MAJOR >= 3 || QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR > 0
// 为支持选项列表的 QEMU 版本声明创建时可接收的容量参数。
static QemuOptsList vitastor_create_opts = {
    .name = "vitastor-create-opts",
    // 初始化创建选项实例链表，供 QEMU 管理解析结果。
    .head = QTAILQ_HEAD_INITIALIZER(vitastor_create_opts.head),
    .desc = {
        {
            // 创建选项只声明虚拟磁盘容量这一项。
            .name = BLOCK_OPT_SIZE,
            // 让块层按容量类型解析输入值。
            .type = QEMU_OPT_SIZE,
            .help = "Virtual disk size"
        },
        { /* end of list */ }
    }
};
#else
// 旧版 QEMU 通过参数数组声明同一创建选项。
static QEMUOptionParameter vitastor_create_opts[] = {
    {
        // 旧接口同样使用标准块设备容量键。
        .name = BLOCK_OPT_SIZE,
        // 按旧版容量类型解释该参数。
        .type = OPT_SIZE,
        .help = "Virtual disk size"
    },
    { NULL }
};
#endif

#if QEMU_VERSION_MAJOR >= 4
// 列出会影响底层存储定位的强运行时选项，供块层识别。
static const char *vitastor_strong_runtime_opts[] = {
    // 镜像编号和池号共同确定按编号访问的目标。
    "inode",
    "pool",
    // 配置文件、元数据地址和键前缀共同影响所连接的集群。
    "config-path",
    "etcd-host",
    "etcd-prefix",

    NULL
};
#endif

// 通过块驱动回调表把 QEMU 的设备操作分派给 Vitastor 实现。
static BlockDriver bdrv_vitastor = {
    // 以 Vitastor 名称提供块格式入口。
    .format_name                    = "vitastor",
    // 让协议解析能够选择本驱动处理 Vitastor 地址。
    .protocol_name                  = "vitastor",

    // 每个块设备分配一份客户端私有状态。
    .instance_size                  = sizeof(VitastorClient),
    // 将文件名拆为后续打开回调消费的结构化选项。
    .bdrv_parse_filename            = vitastor_parse_filename,

    // 向块层声明设备具备零初始化语义。
    .bdrv_has_zero_init             = bdrv_has_zero_init_1,
#if QEMU_VERSION_MAJOR >= 8
    // 新版协程信息接口返回镜像分配粒度。
    .bdrv_co_get_info               = vitastor_get_info,
    // 新版长度接口读取设备缓存的字节容量。
    .bdrv_co_getlength              = vitastor_getlength,
#else
    // 旧版信息入口复用相同的池粒度查询。
    .bdrv_get_info                  = vitastor_get_info,
    // 旧版长度入口同样返回缓存容量。
    .bdrv_getlength                 = vitastor_getlength,
#endif
#if QEMU_VERSION_MAJOR >= 3 || QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR >= 2
    // 块层需要准确文件名时按当前镜像定位参数重建。
    .bdrv_refresh_filename          = vitastor_refresh_filename,
#endif
#if QEMU_VERSION_MAJOR >= 3 || QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR > 2
    // 向块层提供逻辑扇区与物理块大小。
    .bdrv_probe_blocksizes          = vitastor_probe_blocksizes,
#endif
    // 把池粒度落实为块层提交请求时使用的对齐限制。
    .bdrv_refresh_limits            = vitastor_refresh_limits,

    // FIXME: Implement it along with per-inode statistics
    //.bdrv_get_allocated_file_size   = vitastor_get_allocated_file_size,

#if QEMU_VERSION_MAJOR > 9 || QEMU_VERSION_MAJOR == 9 && QEMU_VERSION_MINOR > 0
    // 新版打开入口负责创建客户端并等待镜像元数据。
    .bdrv_open                      = vitastor_file_open,
#else
    // 旧版协议文件入口复用同一套设备初始化过程。
    .bdrv_file_open                 = vitastor_file_open,
#endif
    // 设备关闭时撤销事件源并回收客户端私有资源。
    .bdrv_close                     = vitastor_close,

    // Re-register fd handlers when the bs is moved to a different AioContext
    // (live migration, drain, iothread reassignment).
    // 切换异步上下文前注销旧监听并等待已排队的事件。
    .bdrv_detach_aio_context        = vitastor_detach_aio_context,
    // 切换完成后把保留的描述符重新注册到新上下文。
    .bdrv_attach_aio_context        = vitastor_attach_aio_context,

    // Option list for the create operation
#if QEMU_VERSION_MAJOR >= 3 || QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR > 0
    // 向新版创建入口提供容量选项列表。
    .create_opts                    = &vitastor_create_opts,
#else
    // 旧版块层从参数数组取得创建选项。
    .create_options                 = vitastor_create_opts,
#endif

    // For qmp_blockdev_create(), used by the qemu monitor / QAPI
    // Requires patching QAPI IDL, thus unimplemented
    //.bdrv_co_create                 = vitastor_co_create,

#if QEMU_VERSION_MAJOR >= 3 || QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR >= 12
    // For bdrv_create(), used by qemu-img
    // 为镜像工具的创建请求注册目标参数校验入口。
    .bdrv_co_create_opts            = vitastor_co_create_opts,
#endif

#if QEMU_VERSION_MAJOR >= 3
    // 将容量调整交给只更新本地大小的截断实现。
    .bdrv_co_truncate               = vitastor_co_truncate,
#endif

#if defined VITASTOR_C_API_VERSION && VITASTOR_C_API_VERSION >= 1
#if QEMU_VERSION_MAJOR >= 3 || QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR >= 12
    // For snapshot export
    // 快照导出可按字节范围查询镜像的数据和空洞分布。
    .bdrv_co_block_status           = vitastor_co_block_status,
#elif QEMU_VERSION_MAJOR == 1 && QEMU_VERSION_MINOR >= 7 || QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR < 12
    // 旧版块层通过扇区适配入口查询分配状态。
    .bdrv_co_get_block_status       = vitastor_co_get_block_status,
#endif
#endif

#if QEMU_VERSION_MAJOR >= 3 || QEMU_VERSION_MAJOR == 2 && QEMU_VERSION_MINOR >= 7
    // 按字节提交向量读，完成时检查实际读取长度。
    .bdrv_co_preadv                 = vitastor_co_preadv,
    // 按字节提交向量写，写前使已有分配位图失效。
    .bdrv_co_pwritev                = vitastor_co_pwritev,
#else
    // 旧版向量读先将扇区范围换算成字节。
    .bdrv_co_readv                  = vitastor_co_readv,
    // 旧版向量写经扇区适配后进入统一写入路径。
    .bdrv_co_writev                 = vitastor_co_writev,
#endif

    // 块层要求刷新到磁盘时等待客户端同步结果。
    .bdrv_co_flush_to_disk          = vitastor_co_flush,

#if QEMU_VERSION_MAJOR >= 4
    // 把决定存储定位的配置键列表交给块层。
    .strong_runtime_opts            = vitastor_strong_runtime_opts,
#endif
};

// 在 QEMU 块模块初始化阶段发布 Vitastor 驱动回调表。
static void vitastor_block_init(void)
{
    // 将协议名、设备私有状态大小和各操作入口注册到块层。
    bdrv_register(&bdrv_vitastor);
}

// 把驱动注册函数挂入 QEMU 的块模块初始化序列。
block_init(vitastor_block_init);
