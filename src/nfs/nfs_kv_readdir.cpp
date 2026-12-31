// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// NFS proxy over VitastorKV database - READDIR, READDIRPLUS

#include <sys/time.h>

#include "nfs_proxy.h"
#include "nfs_kv.h"

// 计算变长字段按 XDR 四字节对齐后占用的字节数。
static unsigned len_pad4(unsigned len)
{
    // 长度已有四字节对齐时不补齐，否则补到下一个边界。
    return len + (len&3 ? 4-(len&3) : 0);
}

// 保存一次目录分页请求的扫描位置、属性读取进度及应答条目。
struct nfs_kv_readdir_state
{
    // 保留客户端连接以访问数据库和文件系统配置。
    nfs_client_t *self = NULL;
    // 保留原 RPC 操作及编码字符串所需的 XDR 上下文。
    rpc_op_t *rop = NULL;
    // Request:
    // 区分只列名称的普通请求和附带句柄及属性的扩展请求。
    bool is_plus = false;
    // 客户端上次接收的条目位置，零表示从目录开头读取。
    uint64_t cookie = 0;
    // 八字节校验值用于区分同一目录的不同枚举记录。
    uint64_t cookieverf = 0;
    // 被枚举目录的 inode 编号，也是目录键前缀的一部分。
    uint64_t dir_ino = 0;
    // 本次应答允许使用的最大字节数。
    uint64_t maxcount = 0;
    // 结果就绪后由此回调选择协议结构并释放请求状态。
    std::function<void(int)> cb;
    // State:
    // 记录目录属性或最近一次列表读取的返回值。
    int res = 0;
    // 前缀限定目标目录，起始键用于恢复本页扫描。
    std::string prefix, start;
    // 数据库枚举句柄，扫描关闭后置空以通知属性回调。
    void *list_handle;
    // 父目录编号为零时父目录项指向当前目录。
    uint64_t parent_ino = 0;
    // 分别保存当前目录和父目录读取返回的原始属性文本。
    std::string ientry_text, parent_ientry_text;
    // 保存两级目录的解析结果，用于权限检查及特殊条目属性。
    json11::Json ientry, parent_ientry;
    // 暂存本轮列表回调交付的目录键和 JSON 值。
    std::string cur_key, cur_value;
    // 累计本页预估的 XDR 编码字节数。
    int reply_size = 0;
    // 恢复位置后还需跳过的数据库条目数。
    int to_skip = 0;
    // 下一条普通目录项将获得的续读位置。
    uint64_t cur_cookie = 0;
    // 记录开始扫描前是否存在匹配的续读缓存。
    bool list_active = false;
    // 分别记录在途属性读取数和下一条待提交属性读取的下标。
    int getattr_running = 0, getattr_cur = 0;
    // Result:
    // 标记本次扫描是否已到目录结尾。
    bool eof = false;
    //uint64_t cookieverf = 0; // same field
    // 统一保存扩展条目，普通应答在组链时按普通布局解释。
    std::vector<entryplus3> entries;
};

// 供列表和属性读取回调按阶段恢复同一笔枚举请求。
static void nfs_kv_continue_readdir(nfs_kv_readdir_state *st, int state);

// 在并发额度内为扩展目录项补取 inode 属性。
static void kv_getattr_next(nfs_kv_readdir_state *st)
{
    // 仅扩展请求在仍有待查条目且尚有并发余量时继续提交。
    while (st->is_plus && st->getattr_cur < st->entries.size() && st->getattr_running < st->self->parent->kvfs->readdir_getattr_parallel)
    {
        // 先领取条目下标并推进游标，防止回调重入时重复领取。
        auto idx = st->getattr_cur++;
        // 发起读取前记入在途数量，完成时再归还额度。
        st->getattr_running++;
        // 按文件编号查属性，回调用下标定位条目以适应数组扩容。
        kv_read_inode(st->self->parent, st->entries[idx].fileid, [st, idx](int res, const std::string & value, json11::Json ientry)
        {
            // 读取成功才填充属性，单项失败保留原来的无属性状态。
            if (res == 0)
            {
                // 把读取结果写回该名字对应的扩展条目。
                st->entries[idx].name_attributes = (post_op_attr){
                    // FIXME: maybe do not read parent attributes and leave them to a GETATTR?
                    // 标记这一条包含可由客户端解码的属性。
                    .attributes_follow = 1,
                    // 由条目编号和 inode 属性生成协议文件属性。
                    .attributes = get_kv_attributes(st->self->parent, st->entries[idx].fileid, ientry),
                };
            }
            // 无论读取是否成功都释放一个并发名额。
            st->getattr_running--;
            // 利用刚释放的名额继续提交尚未读取的条目。
            kv_getattr_next(st);
            // 列表已关闭且没有属性读取在途时才能恢复最终组链。
            if (st->getattr_running == 0 && !st->list_handle)
            {
                // 最后一个属性回调从第四阶段唤醒应答流程。
                nfs_kv_continue_readdir(st, 4);
            }
        });
    }
}

// 按目录、校验值和位置范围清理不再需要的续读映射。
static void erase_list_cookies(kv_fs_state_t *kvfs, uint64_t dir_ino, uint64_t cookieverf, uint64_t cookie, bool all)
{
    // 从该目录和校验值组合下的第一个位置开始删除。
    auto start_it = kvfs->list_cookies.lower_bound((list_cookie_t){ dir_ino, cookieverf, 0 });
    // 整组清理取下一校验值为上界，否则保留指定位置及其后记录。
    auto end_it = kvfs->list_cookies.lower_bound((list_cookie_t){ dir_ino, all ? cookieverf+1 : cookieverf, all ? 0 : cookie });
    // 删除左闭右开的区间，避免误删其他枚举的续读位置。
    kvfs->list_cookies.erase(start_it, end_it);
}

// 限制尚未读完的目录分页记录占用的缓存。
static void gc_active_lists(kv_fs_state_t *kvfs)
{
    // 只要队列长度超过配置上限就继续淘汰最早记录。
    while (kvfs->active_lists.size() > kvfs->max_open_readdir)
    {
        // 取出最早一页保存的目录、校验值和位置边界。
        auto lc = kvfs->active_lists.front();
        // 先移除队首记录，推进下一轮淘汰位置。
        kvfs->active_lists.pop_front();
        // 删除该记录边界之前的名字映射，保留较新的位置。
        erase_list_cookies(kvfs, lc.dir_ino, lc.cookieverf, lc.cookie, false);
    }
}

// 检查指定目录及校验值下是否还存有续读映射。
static bool is_list_active(kv_fs_state_t *kvfs, uint64_t dir_ino, uint64_t cookieverf)
{
    // 按有序组合键寻找该组可能出现的第一条记录。
    auto lc_it = kvfs->list_cookies.lower_bound((list_cookie_t){ dir_ino, cookieverf, 0 });
    // 候选记录必须同时匹配目录编号和校验值。
    return lc_it != kvfs->list_cookies.end() && lc_it->first.dir_ino == dir_ino && lc_it->first.cookieverf == cookieverf;
}

// 串联特殊条目构造、目录键扫描、属性补读和分页应答。
static void nfs_kv_continue_readdir(nfs_kv_readdir_state *st, int state)
{
    // 首次进入时先计算应答预算和特殊条目。
    if (state == 0)      {}
    // 当前目录读取完成后恢复权限检查。
    else if (state == 1) goto resume_1;
    // 父目录读取完成后继续构造向上遍历条目。
    else if (state == 2) goto resume_2;
    // 列表回调交付一个键值或结束状态后恢复扫描。
    else if (state == 3) goto resume_3;
    // 属性读取全部结束后恢复最终应答。
    else if (state == 4) goto resume_4;
    // 未定义的阶段无法定位合法恢复点。
    else
    {
        fprintf(stderr, "BUG: invalid state in nfs_kv_continue_readdir()");
        // 遇到非法恢复阶段直接终止进程。
        abort();
    }
    // Limit results based on maximum reply size
    // Sadly we have to calculate reply size by hand
    // reply without entries is 4+4+(dir_attributes ? sizeof(fattr3) : 0)+8+4 bytes
    // 先为不含目录属性和条目的应答计入二十字节。
    st->reply_size = 20;
    // 即使空应答也超过客户端预算时立即结束。
    if (st->reply_size > st->maxcount)
    {
        // Error, too small max reply size
        // 取出完成回调交付预算不足的结果。
        auto cb = std::move(st->cb);
        // 传入协议的空间过小错误，后续仍会经过通用错误映射。
        cb(-NFS3ERR_TOOSMALL);
        return;
    }
    // Add . and ..
    // 需要构造特殊条目或强制权限检查时才读取当前目录。
    if (st->cookie <= 1 || st->self->parent->enforce_perms)
    {
        // 按目录编号查询属性，供权限判断和父目录定位共用。
        kv_read_inode(st->self->parent, st->dir_ino, [st](int res, const std::string & value, json11::Json ientry)
        {
            // 记录当前目录读取是否成功。
            st->res = res;
            // 保留当前目录属性的原始文本。
            st->ientry_text = value;
            // 保存解析后的目录属性供恢复阶段使用。
            st->ientry = ientry;
            // 从当前目录读取完成点继续执行。
            nfs_kv_continue_readdir(st, 1);
        });
        // 等待读取结果，避免在权限判断前启动扫描。
        return;
resume_1:
        // 当前目录读取失败时终止整页枚举。
        if (st->res < 0)
        {
            // 取出最终回调以结束此次目录请求。
            auto cb = std::move(st->cb);
            // 把目录读取错误交给协议应答层。
            cb(st->res);
            return;
        }
        // 启用权限检查时使用 RPC 身份核验目录读取权限。
        if (st->self->parent->enforce_perms && !kv_is_accessible(st->rop->auth_sys, st->ientry, ACCESS3_READ))
        {
            // 权限不足时取出完成回调，不再扫描目录键。
            auto cb = std::move(st->cb);
            // 以访问被拒绝结束本页请求。
            cb(-EACCES);
            return;
        }
    }
    // 只有尚未越过前两个位置时才构造特殊目录项。
    if (st->cookie <= 1)
    {
        // 从零开始读取时先返回当前目录项。
        if (st->cookie == 0)
        {
            // 生成当前目录句柄，用于扩展应答和大小估算。
            auto fh = kv_fh(st->dir_ino);
            // 按名称填充长度估算当前目录项，扩展模式另计属性及句柄。
            auto entry_size = 24 + 4/*len_pad4(".")*/ + (st->is_plus ? 8 + 88 + len_pad4(fh.size()) : 0);
            // 首个条目都无法放入时不返回空的成功页。
            if (st->reply_size + entry_size > st->maxcount)
            {
                // 取出完成回调报告首项空间不足。
                auto cb = std::move(st->cb);
                // 以空间过小的内部结果结束请求。
                cb(-NFS3ERR_TOOSMALL);
                return;
            }
            // 零初始化当前目录条目，尚未连接后继节点。
            entryplus3 dot = {};
            // 把当前目录的特殊名字复制到应答上下文。
            dot.name = xdr_copy_string(st->rop->xdrs, ".");
            // 当前目录项的文件编号就是被枚举的目录编号。
            dot.fileid = st->dir_ino;
            // 将位置一留给当前目录项。
            dot.cookie = 1;
            // 复用已读属性，避免为当前目录另发查询。
            dot.name_attributes = (post_op_attr){
                // 声明当前目录项附有属性。
                .attributes_follow = 1,
                // 按当前目录编号转换其文件属性。
                .attributes = get_kv_attributes(st->self->parent, st->dir_ino, st->ientry),
            };
            // 准备当前目录项的扩展句柄。
            dot.name_handle = (post_op_fh3){
                // 标明该条目携带有效句柄。
                .handle_follows = 1,
                // 将当前目录句柄复制到本次请求的编码上下文。
                .handle = xdr_copy_string(st->rop->xdrs, fh),
            };
            // 把当前目录作为本页的第一条结果。
            st->entries.push_back(dot);
            // 将当前目录项计入本页字节预算。
            st->reply_size += entry_size;
        }
        // 读取当前目录记录中的父编号，缺失时得到零。
        st->parent_ino = st->ientry["parent_ino"].uint64_value();
        // 存在父编号时需要单独读取父目录属性。
        if (st->parent_ino)
        {
            // 按父编号查询父目录，准备构造向上遍历条目。
            kv_read_inode(st->self->parent, st->ientry["parent_ino"].uint64_value(), [st](int res, const std::string & value, json11::Json ientry)
            {
                // 记录父目录读取结果。
                st->res = res;
                // 保留父目录的原始属性文本。
                st->parent_ientry_text = value;
                // 保存父目录解析结果，避免错误使用当前目录属性。
                st->parent_ientry = ientry;
                // 从父目录查询完成点恢复。
                nfs_kv_continue_readdir(st, 2);
            });
            // 父目录读取结束前不能确定向上遍历条目的属性。
            return;
resume_2:
            // 父编号存在但读取失败时整页请求返回错误。
            if (st->res < 0)
            {
                // 取出应答回调结束当前枚举。
                auto cb = std::move(st->cb);
                // 传递父目录读取的错误结果。
                cb(st->res);
                return;
            }
        }
        // 没有父编号时让父目录项指回当前目录。
        uint64_t dotdot_ino = st->parent_ino ? st->parent_ino : st->dir_ino;
        // 根据实际选中的编号生成父目录项句柄。
        auto fh = kv_fh(dotdot_ino);
        // 估算父目录项的字节开销，扩展模式计入完整属性和句柄。
        auto entry_size = 24 + 4/*len_pad4("..")*/ + (st->is_plus ? 8 + 88 + len_pad4(fh.size()) : 0);
        // 父目录项无法放入时先返回本页已有内容。
        if (st->reply_size + entry_size > st->maxcount)
        {
            // 明确告知客户端目录尚未读完。
            st->eof = false;
            // 提前取出回调，此路径尚未启动数据库列表。
            auto cb = std::move(st->cb);
            // 以成功状态返回已容纳的条目，允许客户端继续请求。
            cb(0);
            return;
        }
        // 零初始化父目录条目及其可选字段。
        entryplus3 dotdot = {};
        // 复制向上遍历使用的特殊名称。
        dotdot.name = xdr_copy_string(st->rop->xdrs, "..");
        // 填入实际父编号或回退后的当前目录编号。
        dotdot.fileid = dotdot_ino;
        // 将位置二留给父目录项。
        dotdot.cookie = 2;
        // 为扩展模式准备父目录项的文件属性。
        dotdot.name_attributes = (post_op_attr){
            // FIXME: maybe do not read parent attributes and leave them to a GETATTR?
            // 指明父目录项包含属性。
            .attributes_follow = 1,
            // 按父目录项最终使用的编号构造属性。
            .attributes = get_kv_attributes(st->self->parent, dotdot_ino,
                // 有父编号时取父属性，否则复用当前目录属性。
                st->parent_ino ? st->parent_ientry : st->ientry),
        };
        // 准备父目录项的扩展句柄。
        dotdot.name_handle = (post_op_fh3){
            // 标明父目录项携带句柄。
            .handle_follows = 1,
            // 将选中的父目录句柄复制到应答上下文。
            .handle = xdr_copy_string(st->rop->xdrs, fh),
        };
        // 将父目录项追加到本页已有结果之后。
        st->entries.push_back(dotdot);
        // 累计父目录项占用的预估字节数。
        st->reply_size += entry_size;
    }
    // 用空名字构造当前目录下所有实际目录项共有的键前缀。
    st->prefix = kv_direntry_key(st->dir_ino, "");
    // 先假定能扫描到结尾，遇到应答预算限制再撤销。
    st->eof = true;
    // 默认从目录前缀本身开始有序扫描。
    st->start = st->prefix;
    // 查询请求携带的校验值是否仍有缓存记录。
    st->list_active = is_list_active(st->self->parent->kvfs, st->dir_ino, st->cookieverf);
    // 越过当前目录项后需要按客户端位置恢复普通条目扫描。
    if (st->cookie > 1)
    {
        // 用目录编号、校验值和上次位置精确查找已返回的名字。
        auto lc_it = st->self->parent->kvfs->list_cookies.find((list_cookie_t){ st->dir_ino, st->cookieverf, st->cookie });
        // 命中缓存时可以从上次返回的名字附近继续。
        if (lc_it != st->self->parent->kvfs->list_cookies.end())
        {
            // 把缓存中的文件名拼回完整目录键作为包含式起点。
            st->start = st->prefix+lc_it->second.key;
            // 跳过起点处的一条记录，避免再次返回上次的名字。
            st->to_skip = 1;
        }
        // 缓存缺失时保留目录前缀起点并按数量恢复位置。
        else
        {
            // 扣除两个特殊位置，得到从头扫描时要跳过的记录数。
            st->to_skip = st->cookie-2;
            // 生成新的八字节校验值，用于后续分页缓存。
            st->cookieverf = ((uint64_t)lrand48() | ((uint64_t)lrand48() << 31) | ((uint64_t)lrand48() << 62));
        }
        // 下一条返回位置从客户端已读位置加一开始。
        st->cur_cookie = st->cookie+1;
    }
    // 未进入普通目录项区域时从第一个实际名字开始扫描。
    else
    {
        // 首次扫描不跳过任何实际目录键。
        st->to_skip = 0;
        // 普通名字从位置三开始编号。
        st->cur_cookie = 3;
        // 为本次从头枚举生成新的续读校验值。
        st->cookieverf = ((uint64_t)lrand48() | ((uint64_t)lrand48() << 31) | ((uint64_t)lrand48() << 62));
    }
    // 属性补读游标越过已填好属性的特殊目录项。
    st->getattr_cur = st->entries.size();
    // 启动从恢复键到前缀上界的左闭右开扫描，此处假定数据库可用。
    st->list_handle = st->self->parent->db->list_start(st->start, kv_prefix_end(st->prefix));
    // 注册逐项回调并请求第一条目录键值。
    st->self->parent->db->list_next(st->list_handle, [=](int res, const std::string & key, const std::string & value)
    {
        // 保存本轮列表状态，区分正常记录、结束和读取错误。
        st->res = res;
        // 复制当前键，回调恢复后据此识别前缀和文件名。
        st->cur_key = key;
        // 复制当前目录项文本，供扫描阶段解析编号。
        st->cur_value = value;
        // 将本轮结果交给第三阶段消费。
        nfs_kv_continue_readdir(st, 3);
    });
    // 等待列表回调提供首个结果。
    return;
    // 只要扫描句柄仍有效，就继续逐项获取目录记录。
    while (st->list_handle)
    {
        // 沿用已注册的回调请求下一项，无需重新建立扫描。
        st->self->parent->db->list_next(st->list_handle, NULL);
        // 本轮暂停，由下一次列表回调恢复。
        return;
resume_3:
        // 除列表结束标记外的负值都表示扫描失败。
        if (st->res < 0 && st->res != -ENOENT)
        {
            // 发生读取错误时关闭数据库枚举资源。
            st->self->parent->db->list_close(st->list_handle);
            // 清空句柄，使在途属性回调知道不会再增加条目。
            st->list_handle = NULL;
            // 停止扫描，待属性读取结束后统一报告错误。
            break;
        }
        // 收到结束标记或键已离开目标目录前缀时结束本次遍历。
        if (st->res == -ENOENT || st->cur_key.size() < st->prefix.size() || st->cur_key.substr(0, st->prefix.size()) != st->prefix)
        {
            // 正常遇到范围末尾时释放数据库枚举句柄。
            st->self->parent->db->list_close(st->list_handle);
            // 标记扫描已经结束，允许最后的属性回调推动应答。
            st->list_handle = NULL;
            // 保留已到结尾的标记，进入结果收尾。
            break;
        }
        // 恢复位置尚未到达时只消耗记录，不加入应答。
        if (st->to_skip > 0)
        {
            // 每跳过一个数据库键就减少一次剩余跳过数。
            st->to_skip--;
            // 继续取下一项，跳过的记录不分配新位置。
            continue;
        }
        // 为本条目录项保留独立的解析错误信息。
        std::string err;
        // 解析目录项 JSON 以取得其指向的 inode 编号。
        auto direntry = json11::Json::parse(st->cur_value, err);
        // 损坏的目录项不使整页失败。
        if (err != "")
        {
            fprintf(stderr, "readdir: direntry %s contains invalid JSON: %s, skipping\n",
                st->cur_key.c_str(), st->cur_value.c_str());
            // 略过无法解析的映射，继续扫描后面的名字。
            continue;
        }
        // 从目录项中提取目标对象的完整编号。
        auto ino = direntry["ino"].uint64_value();
        // 去除目录键前缀，取得客户端应看到的名字。
        auto name = kv_direntry_filename(st->cur_key);
        if (st->self->parent->trace)
        {
            fprintf(stderr, "[%d] READDIR %ju %ju %s\n",
                st->self->nfs_fd, st->dir_ino, st->cur_cookie, name.c_str());
        }
        // 生成对象句柄，供扩展条目估算和编码使用。
        auto fh = kv_fh(ino);
        // 1 entry3 is (8+4+(filename_len+3)/4*4+8+4 nextentry) bytes
        // 1 entryplus3 is (8+4+(filename_len+3)/4*4+8+4
        //   + 4+(name_attributes ? (sizeof(fattr3) = 84) : 0)
        //   + 4+(name_handle ? 4+(handle_len+3)/4*4 : 0)) bytes
        // 按名称对齐长度和可选属性、句柄计算本项预计占用。
        auto entry_size = 24 + len_pad4(name.size()) + (st->is_plus ? 8 + 88 + len_pad4(fh.size()) : 0);
        // 加入本项会越过应答字节上限时停止本页扫描。
        if (st->reply_size + entry_size > st->maxcount)
        {
            // 本项尚未返回，通知客户端后面仍有目录内容。
            st->eof = false;
            // 达到本页预算后关闭本次数据库扫描。
            st->self->parent->db->list_close(st->list_handle);
            // 标记不再追加条目，剩余属性查询仍可继续。
            st->list_handle = NULL;
            // 跳到收尾阶段，本项不占用返回位置。
            break;
        }
        // 确认能够容纳后才累计本项字节开销。
        st->reply_size += entry_size;
        // 记录即将追加的条目下标。
        auto idx = st->entries.size();
        // 追加零初始化的扩展条目，属性读取失败时默认不携带属性。
        st->entries.push_back((entryplus3){});
        // 在数组扩容完成后取得新条目的地址。
        auto entry = &st->entries[idx];
        // 复制文件名到 RPC 上下文，避免引用临时字符串。
        entry->name = xdr_copy_string(st->rop->xdrs, name);
        // 把目录项的 inode 编号作为协议文件编号。
        entry->fileid = ino;
        // 分配当前续读位置并为下一条推进计数。
        entry->cookie = st->cur_cookie++;
        // 按目录、校验值和位置缓存名字，供下页恢复扫描。
        st->self->parent->kvfs->list_cookies[(list_cookie_t){ st->dir_ino, st->cookieverf, entry->cookie }] = { .key = name };
        // 仅扩展枚举需要逐项附加句柄及读取属性。
        if (st->is_plus)
        {
            // 为当前名字构造可选的文件句柄字段。
            entry->name_handle = (post_op_fh3){
                // 标记此条已有句柄，即使属性查询尚未完成。
                .handle_follows = 1,
                // 把对象句柄复制到编码上下文。
                .handle = xdr_copy_string(st->rop->xdrs, fh),
            };
            // 尝试利用剩余并发额度提交属性查询。
            kv_getattr_next(st);
        }
    }
resume_4:
    // 扫描结束后仍有属性读取在途时暂缓组链。
    while (st->getattr_running > 0)
    {
        // 由最后一个完成的属性回调再次进入收尾阶段。
        return;
    }
    // 列表结束标记按正常完成处理，其他负值返回扫描错误。
    if (st->res < 0 && st->res != -ENOENT)
    {
        // 移出应答回调，准备放弃本页结果。
        auto cb = std::move(st->cb);
        // 将列表错误交给协议层，不返回部分成功页。
        cb(st->res);
        return;
    }
    // 用前一条记录的地址逐步建立协议所需的单向链表。
    void *prev = NULL;
    // 数组不再扩容后，按返回顺序连接本页全部条目。
    for (int i = 0; i < st->entries.size(); i++)
    {
        // 取得当前条目的稳定地址作为前一条的后继。
        entryplus3 *entry = &st->entries[i];
        // 首条没有前驱，从第二条起才需要回填链指针。
        if (prev)
        {
            // 两种协议条目的后继指针在结构中的位置不同。
            if (st->is_plus)
                // 扩展模式把下一条地址写到扩展结构尾部。
                ((entryplus3*)prev)->nextentry = entry;
            else
                // 普通模式按普通结构布局写入后继指针。
                ((entry3*)prev)->nextentry = (entry3*)entry;
        }
        // 保留当前地址，供下一轮连接后继条目。
        prev = entry;
    }
    // Erase previous page or the whole list
    // 到达目录末尾时清整组缓存，否则仅清请求位置之前的映射。
    erase_list_cookies(st->self->parent->kvfs, st->dir_ino, st->cookieverf, st->cookie, st->eof);
    // 还有后续页时记录这一页的缓存淘汰边界。
    if (!st->eof)
    {
        // 将下一可分配位置作为本页记录的排他上界加入队尾。
        st->self->parent->kvfs->active_lists.push_back((list_cookie_t){ st->dir_ino, st->cookieverf, st->cur_cookie });
    }
    // 按最大开放枚举记录数回收过旧的续读映射。
    gc_active_lists(st->self->parent->kvfs);
    // Send reply
    // 结果链和缓存维护完成后移出应答回调。
    auto cb = std::move(st->cb);
    // 通知协议层本页成功，回调将编码结果并释放状态。
    cb(0);
}

// 把普通及扩展读取目录请求归一为同一套分页状态。
static void nfs3_readdir_common(void *opaque, rpc_op_t *rop, bool is_plus)
{
    // 为本页扫描及可能并发的属性读取分配共享状态。
    auto st = new nfs_kv_readdir_state;
    // 保存客户端，供后续访问代理配置和数据库。
    st->self = (nfs_client_t*)opaque;
    // 保存本次请求的输入、输出和编码上下文。
    st->rop = rop;
    // 记录入口选择的协议模式，决定条目预算和应答布局。
    st->is_plus = is_plus;
    // 扩展模式从包含两个大小限制的请求结构中读取参数。
    if (st->is_plus)
    {
        // 按扩展读取目录参数解释请求。
        READDIRPLUS3args *args = (READDIRPLUS3args*)rop->request;
        // 把目录句柄解析为数据库键所需的目录编号。
        st->dir_ino = kv_fh_inode(args->dir);
        // 保存客户端上次读到的续读位置。
        st->cookie = args->cookie;
        // 按八字节整数读取客户端回传的枚举校验值。
        st->cookieverf = *((uint64_t*)args->cookieverf);
        // 采用总应答字节上限，此处未单独使用目录信息上限。
        st->maxcount = args->maxcount;
    }
    // 普通模式从基础读取目录参数中取得分页条件。
    else
    {
        // 按普通读取目录参数解释请求。
        READDIR3args *args = ((READDIR3args*)rop->request);
        // 解析本次需要列举的目录编号。
        st->dir_ino = kv_fh_inode(args->dir);
        // 保存普通请求的起始续读位置。
        st->cookie = args->cookie;
        // 取出用于匹配本地名字缓存的八字节校验值。
        st->cookieverf = *((uint64_t*)args->cookieverf);
        // 将普通请求的字节计数作为本页应答预算。
        st->maxcount = args->count;
    }
    if (st->self->parent->trace)
        fprintf(stderr, "[%d] READDIR %ju VERF %jx OFFSET %ju LIMIT %ju\n", st->self->nfs_fd, st->dir_ino, st->cookieverf, st->cookie, st->maxcount);
    // 绑定最终回调，负责按协议模式打包结果和释放枚举状态。
    st->cb = [st](int res)
    {
        // 扩展模式按带属性和句柄的条目链返回。
        if (st->is_plus)
        {
            // 取得扩展目录应答的预留空间。
            READDIRPLUS3res *reply = (READDIRPLUS3res*)st->rop->reply;
            // 转换内部结果，未被映射表识别的非零错误归为输入输出错误。
            *reply = (READDIRPLUS3res){ .status = vitastor_nfs_map_err(res) };
            // 回传本页使用的校验值，供客户端下一次续读携带。
            *(uint64_t*)(reply->resok.cookieverf) = st->cookieverf;
            // 非空时交付扩展链表首地址，空页则使用空指针。
            reply->resok.reply.entries = st->entries.size() ? &st->entries[0] : NULL;
            // 回传是否已遍历到目录结尾。
            reply->resok.reply.eof = st->eof;
        }
        // 普通模式仅编码文件编号、名字、位置和后继指针。
        else
        {
            // 取得普通目录应答的预留空间。
            READDIR3res *reply = (READDIR3res*)st->rop->reply;
            // 用通用映射生成普通读取目录操作的协议状态。
            *reply = (READDIR3res){ .status = vitastor_nfs_map_err(res) };
            // 将本次枚举校验值交给普通读取目录客户端。
            *(uint64_t*)(reply->resok.cookieverf) = st->cookieverf;
            // 按普通条目布局提供链表首地址，空页不提供节点。
            reply->resok.reply.entries = st->entries.size() ? (entry3*)&st->entries[0] : NULL;
            // 指示客户端是否还需继续读取目录。
            reply->resok.reply.eof = st->eof;
        }
        // 在条目数组仍存活时完成 XDR 编码并安排发送。
        rpc_queue_reply(st->rop);
        // 编码完成后释放本页数组和跨回调保存的状态。
        delete st;
    };
    // 从初始阶段启动预算检查及目录读取。
    nfs_kv_continue_readdir(st, 0);
}

// 接收普通读取目录请求，返回不附加对象属性的条目链。
int kv_nfs3_readdir_proc(void *opaque, rpc_op_t *rop)
{
    // 关闭扩展模式，使用普通条目大小和应答布局。
    nfs3_readdir_common(opaque, rop, false);
    // 分派入口返回零，不额外增加输入缓冲区引用。
    return 0;
}

// 接收扩展读取目录请求，允许随名字返回句柄及属性。
int kv_nfs3_readdirplus_proc(void *opaque, rpc_op_t *rop)
{
    // 开启扩展模式并按并发限制补读每个对象的属性。
    nfs3_readdir_common(opaque, rop, true);
    // 分派入口返回零，实际应答由共用完成回调提交。
    return 0;
}
