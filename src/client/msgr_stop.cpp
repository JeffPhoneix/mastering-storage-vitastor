// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#undef NDEBUG
#include <assert.h>
#include <unistd.h>

#include "messenger.h"
#include "../util/xxh_x86dispatch.h"
#include <openssl/evp.h>
#include <openssl/pem.h>

// 取消仍在等待回复头的外发请求，先解除连接表对这些操作的跟踪。
void osd_client_t::cancel_ops()
{
    // 单独保存待通知的操作指针，回调可能释放操作或重入消息器。
    std::vector<osd_op_t*> cancel_ops;
    // 按当前未匹配回复的请求数一次备好快照位置。
    cancel_ops.resize(sent_ops.size());
    // 用连续下标保存按请求 ID 索引的各个操作。
    int i = 0;
    // 遍历尚在 sent_ops 中的请求，已经转交 read_op 的回复不在此列。
    for (auto p: sent_ops)
    {
        // 只保留操作指针，取消时可从请求头取回原始 ID。
        cancel_ops[i++] = p.second;
    }
    // 在首个回调执行前清空索引，避免重入时再次找到同一批请求。
    sent_ops.clear();
    // 逐个消费快照，调用后不再依赖当前操作仍然存活。
    for (auto op: cancel_ops)
    {
        // 有外发回调的请求收到断管错误，其余由取消路径直接销毁。
        op->cancel();
    }
}

// 连接失效时为可回调的外发请求合成失败回复，其他操作就地释放。
void osd_op_t::cancel()
{
    // 只有本端发起且留有结果接收者的操作才能沿正常回复接口报告失败。
    if (op_type == OSD_OP_OUT && callback)
    {
        // 使用协议回复标识，让上层按回复头读取本地合成的失败结果。
        reply.hdr.magic = SECONDARY_OSD_REPLY_MAGIC;
        // 沿用原请求编号，使失败结果与等待中的那笔请求对应。
        reply.hdr.id = req.hdr.id;
        // 保留原操作码，回调仍可按请求类型解释返回值。
        reply.hdr.opcode = req.hdr.opcode;
        // 用负的断管错误通知上层连接已失效，是否重试由上层决定。
        reply.hdr.retval = -EPIPE;
        // Copy lambda to be unaffected by `delete this`
        // 通过回调副本交还操作，回调即使释放本对象也不会销毁正在执行的副本。
        (std::function<void(osd_op_t*)>(callback))(this);
    }
    // 入站操作或没有回调的外发操作没有可接收失败回复的调用者。
    else
    {
        // This function is only called in stop_client(), so it's fine to destroy the operation
        // 此路径直接结束操作生命周期，调用方随后不能再解引用该指针。
        delete this;
    }
}

// Mark <from>..<to> in <send_free> as unreferenced, free if it's in the beginning
// 按绝对条目序号解除半开区间 [from, to) 的发送引用，仅从队首连续回收。
void osd_client_t::unref_send_free(uint64_t from, uint64_t to)
{
    // 完成通知携带的起止序号必须落在当前保留的发送记录范围内。
    assert(from >= next_send_free && to <= next_send_free + send_free.size());
    // 只有本批从当前队首开始，才可连同后续已完成批次一起移除。
    bool first = (from == next_send_free);
    // 减去已回收的条目总数，将绝对序号换成当前容器下标。
    auto it = send_free.begin() + (from - next_send_free);
    // 从本批首项走到结束序号之前，逐项解除当前发送对资源的占用。
    for (uint64_t i = from; i < to; i++, it++)
    {
        // 保留资源类型位，只清除仍被发送引用的标志。
        it->flags &= ~MSGR_SENDP_REF;
        // 乱序完成的后批暂留队中，等前面的引用解除后再释放资源。
        if (first)
        {
            // 入站请求的最后一段回复携带操作所有权，发送结束后可销毁。
            if (it->flags & MSGR_SENDP_IN)
                // 由操作析构函数一并回收它持有的回复数据。
                delete (osd_op_t*)it->buf;
            // 独立发送缓冲按内存块释放，外发请求及仅标记引用的片段不在此删除。
            else if (it->flags & MSGR_SENDP_BUF)
                // 归还发送时为复制或加密结果分配的内存。
                free(it->buf);
        }
    }
    // 队首解除引用后才有可能推进整条发送回收队列。
    if (first)
    {
        // 越过此前已经乱序完成的连续条目，遇到第一项仍在用的资源就停。
        while (it != send_free.end() && !(it->flags & MSGR_SENDP_REF))
        {
            // 补收此前因前批未完成而暂留的入站回复操作。
            if (it->flags & MSGR_SENDP_IN)
                // 现在更早的发送片段已解除引用，可以销毁整个入站操作。
                delete (osd_op_t*)it->buf;
            // 若条目拥有独立发送内存，则按原分配方式归还。
            else if (it->flags & MSGR_SENDP_BUF)
                // 释放先前只清除了引用标志的缓冲。
                free(it->buf);
            // 将这项也计入本次实际回收的绝对序号范围。
            to++;
            // 向后寻找下一项仍受发送保护的记录。
            it++;
        }
        // 按实际移除的条目数推进基准，使后续完成通知的绝对序号仍可定位。
        next_send_free += (to - from);
        // 擦除已回收的连续前缀，保留迭代器所指的首个在用条目及其后缀。
        send_free.erase(send_free.begin(), it);
    }
}

// force_delete means stop the client anyway, even if there are refs to it in the event loop.
// the flag should be used in the destructor.
// why? - because yes, we could close the FD first and let it fail all requests in the event loop,
// but in that case it can be quickly reopened and we can get old failed responses for the new FD.
// 按连接 ID 停止传输并通知上层，普通断连等在途引用退回后再销毁连接。
void osd_messenger_t::stop_client(uint64_t client_id, bool force_delete)
{
    // 从连接总表查找对象，已停止但仍有异步引用的连接也可能留在这里。
    auto it = clients.find(client_id);
    // 零号不对应有效连接，已移除的连接也无需再次清理。
    if (!client_id || it == clients.end())
    {
        return;
    }
    // 后续回调可能改变连接表，清理过程使用已取得的连接对象。
    osd_client_t *cl = it->second;
    // 已经进入停止状态时跳过网络关闭和上层通知，避免重复执行。
    if (cl->peer_state == PEER_STOPPED)
    {
        // 消息器析构要求强制删除时，不再等待遗留的事件循环引用。
        if (force_delete)
        {
            // 直接摘除此前因尚有引用而保留的停止连接。
            destroy_client(cl);
        }
        // 普通重复停止把最终销毁留给最后一个收发完成回调。
        return;
    }
    // 清除已接收请求的跟踪指针，已经交给执行层的操作仍由其完成路径收尾。
    cl->received_ops.clear();
    if (log_level > 0)
    {
        if (cl->osd_num)
        {
            fprintf(stderr, "[OSD %ju] Stopping client %ju (OSD peer %ju)\n", osd_num, client_id, cl->osd_num);
        }
        else if (cl->in_osd_num)
        {
            fprintf(stderr, "[OSD %ju] Stopping client %ju (incoming OSD peer %ju)\n", osd_num, client_id, cl->in_osd_num);
        }
        else
        {
            fprintf(stderr, "[OSD %ju] Stopping client %ju (regular client)\n", osd_num, client_id);
        }
    }
    // 若发送侧还挂着数据加密上下文，断连时将它从连接上卸下。
    if (cl->xts_enc_ctx)
    {
        // 加密池现有数量已经严格超过配置上限时才销毁当前实例。
        if (encrypt_xts_pool.size() > max_cipher_pool_size)
            // 超量实例不再留给下一次数据加密使用。
            destroy_aes_xts_encrypt(cl->xts_enc_ctx);
        else
            // 池大小等于上限时也走归还路径，供其他操作复用。
            encrypt_xts_pool.push_back(cl->xts_enc_ctx);
        // 实例已销毁或转交池管理，连接不再持有它。
        cl->xts_enc_ctx = NULL;
    }
    // 接收侧可能仍保存未完成解密所用的上下文，需独立归还。
    if (cl->xts_dec_ctx)
    {
        // 按解密池自己的现有数量判断是否已经超出上限。
        if (decrypt_xts_pool.size() > max_cipher_pool_size)
            // 解密池已超量时直接销毁该上下文。
            destroy_aes_xts_decrypt(cl->xts_dec_ctx);
        else
            // 尚未超过上限时交回解密池，避免下次重新创建。
            decrypt_xts_pool.push_back(cl->xts_dec_ctx);
        // 清除连接对已归还或已销毁解密实例的指针。
        cl->xts_dec_ctx = NULL;
    }
    // First set state to STOPPED so another stop_client() call doesn't try to free it again
    // 清理期间临时持有一次引用，防止上层回调触发普通完成路径提前销毁连接。
    cl->refs++;
    // 保存断连前的状态，稍后区分连接建立失败和已有对端掉线。
    int prev_state = cl->peer_state;
    // 在调用外部回调前标记停止，使重入的停止调用和新出队请求识别失效连接。
    cl->peer_state = PEER_STOPPED;
    // 有目标 OSD 编号的连接才可能占用出站对端映射。
    if (cl->osd_num)
    {
        // 查询这个 OSD 当前用于发送请求的连接。
        auto osd_it = osd_peers.find(cl->osd_num);
        // 只有映射仍指向本对象时才删除，避免误删同一 OSD 的替代连接。
        if (osd_it != osd_peers.end() && osd_it->second == cl)
        {
            // ...and forget OSD peer
            // 后续按 OSD 编号选路时不再取得这条停止连接。
            osd_peers.erase(osd_it);
        }
    }
    // 非负定时器编号表示连接建立阶段仍挂有超时任务。
    if (cl->connect_timeout_id >= 0)
    {
        // 取消连接超时回调，避免它在断连之后再次处理这次连接尝试。
        tfd->clear_timer(cl->connect_timeout_id);
        // 以负值标明该连接已没有待撤销的超时任务。
        cl->connect_timeout_id = -1;
    }
    // 仅对已识别来源 OSD 且安装了解锁回调的入站连接通知锁管理方。
    if (cl->in_osd_num && break_pg_locks)
    {
        // Break PG locks
        // 按入站对端的 OSD 编号解除其持有的 PG 锁。
        break_pg_locks(cl->in_osd_num);
    }
    // 出站对端尚在连接中时跳过重新配对，其他已有对端状态变化交给上层。
    if (cl->osd_num && prev_state != PEER_CONNECTING)
    {
        // Then repeer PGs because cancel_op() callbacks can try to perform
        // some actions and we need correct PG states to not do something silly
        // PEER_CONNECTING has neither 'just dropped the connection' nor 'just connected'
        // so do not repeer on it.
        // 先更新对端变化影响的状态，再让取消回调依据新状态决定后续动作。
        repeer_pgs(cl->osd_num);
    }
    // 仅在连接仍持有有效套接字时撤销监听并关闭传输。
    if (cl->peer_fd >= 0)
    {
        // 有外层提交环时，关闭前先提交其已经准备好的收发请求。
        if (ringloop)
        {
            // Flush unflushed send/recv requests, just in case
            // 提交外层环积压项，此调用不等待完成，也不直接搬取工作线程队列。
            ringloop->submit();
        }
        // 撤掉套接字事件处理器，停止通过就绪事件发起新收发。
        tfd->set_fd_handler(cl->peer_fd, false, NULL);
        // 在描述符可能被系统复用前移除旧连接的反向索引。
        clients_by_fd.erase(cl->peer_fd);
        // F*cking kernel behaviour:
        // - close(), even with SO_LINGER(1,0) doesn't wakeup pending sends/recvs in
        //   io_uring because they hold a reference to FD (but shutdown does)
        // - shutdown() alone doesn't wakeup zerocopy notifications (but close does!)
        // - close and shutdown leaves the socket object in time_wait to ack sent data
        // So, do SO_LINGER(1,0) + shutdown() + close() to drop the connection NOW!!!
        // 启用零秒等待的关闭策略，断连时不等待待发数据正常排空。
        linger lg = { .l_onoff = 1, .l_linger = 0 };
        // 在关闭套接字前设置立即中止连接的选项。
        setsockopt(cl->peer_fd, SOL_SOCKET, SO_LINGER, &lg, sizeof(lg));
        // 双向关闭以唤起仍持有套接字引用的异步收发。
        shutdown(cl->peer_fd, SHUT_RDWR);
        // 释放描述符并促使尚未返回的零拷贝释放通知结束等待。
        close(cl->peer_fd);
        // 标记套接字已关闭，连接对象仍可能等待异步引用归零。
        cl->peer_fd = -1;
    }
#ifdef WITH_RDMA
    // 启用 RDMA 时，即使没有有效套接字也要检查独立的传输连接。
    if (cl->rdma_conn)
    {
        // 将 RDMA 连接交给对应传输层执行销毁。
        destroy_rdma_conn(cl->rdma_conn);
        // 传输资源已交还，后续清理不再使用旧的 RDMA 指针。
        cl->rdma_conn = NULL;
    }
#endif
    // 上层通知和传输关闭已经结束，归还本次停止过程临时持有的引用。
    cl->refs--;
    // 普通路径需等引用耗尽，消息器强制析构时允许绕过这一条件。
    if (cl->refs <= 0 || force_delete)
    {
        // 从连接表移除并进入析构，未完成操作将在析构中统一收尾。
        destroy_client(cl);
    }
}

// 由停止路径或最后一次收发完成调用，先移除连接入口再运行析构回调。
void osd_messenger_t::destroy_client(osd_client_t *cl)
{
    // Find the item again because it can be invalidated at this point
    // 用稳定的连接 ID 重新定位并删除条目，避免沿用回调前取得的迭代器。
    clients.erase(cl->client_id);
    // 取消操作可能重入消息器，此时按 ID 已无法再次取得该连接。
    delete cl;
}

// 最终释放连接持有的收发状态，按操作所在阶段分别取消或销毁。
osd_client_t::~osd_client_t()
{
    // 归还连接接收网络字节时使用的输入缓冲。
    free(in_buf);
    // 后续取消回调执行前清除已释放的输入地址。
    in_buf = NULL;
    // 销毁连接对象之前，停止路径必须已经解除套接字所有权。
    assert(peer_fd < 0);
    // Then cancel all operations
    // Operations have to be canceled only after clearing all references to osd_client_t
    // because otherwise their buffers may be still present in io_uring asynchronous requests
    // 当前接收槽可能保留半个入站请求，也可能接管了已匹配回复头的外发请求。
    if (read_op)
    {
        // read_op may be an incoming op or a continued response for an outbound op
        // 按操作方向释放未收齐的请求，或向等待回复正文的调用者报告断管。
        read_op->cancel();
        // 取消可能已经释放操作，清空接收槽避免继续引用它。
        read_op = NULL;
    }
    // Delete unsent replies - before cancel_ops() because it may delete outbound operations.
    // 先检查正在编码但尚未全部交给发送队列的操作。
    if (write_op)
    {
        // 这里只拥有入站请求的回复，外发操作仍由等待回复的索引负责取消。
        if (write_op->op_type == OSD_OP_IN)
            // 断连后无法再发完这份回复，释放其操作及附属缓冲。
            delete write_op;
        // 无论操作归谁收尾，连接都不再保留当前发送位置。
        write_op = NULL;
    }
    // 检查还在排队、尚未进入当前发送槽的每个操作。
    for (auto op: write_ops)
    {
        // 仅回收排队的入站回复，避免提前删除后面需要通知的外发请求。
        if (op->op_type == OSD_OP_IN)
            // 这份回复从未交给发送完成队列，由等待队列直接销毁。
            delete op;
    }
    // 先清掉所有发送队列指针，再执行可能释放外发操作的回调。
    write_ops.clear();
    // Cancel outbound ops
    // 对仍登记在 sent_ops 的外发请求逐个交付取消结果。
    cancel_ops();
    // 从当前绝对队首到队尾解除全部发送引用，收回遗留回复和独立缓冲。
    unref_send_free(next_send_free, next_send_free + send_free.size());
    // 接收方向启用过分段校验时，连接可能还持有摘要计算状态。
    if (read_csum_state)
    {
        // 用 XXH3 的配套接口释放接收摘要状态。
        XXH3_freeState(read_csum_state);
        // 已结束接收校验，清除旧状态地址。
        read_csum_state = NULL;
    }
    // 发送端使用独立的摘要状态，不能随接收状态一并假定已释放。
    if (write_csum_state)
    {
        // 归还发送消息时跨片段累积摘要的状态。
        XXH3_freeState(write_csum_state);
        // 发送校验状态已释放，不再保留其指针。
        write_csum_state = NULL;
    }
    // 清理连接级发送加密上下文，它与此前归还池中的数据加密实例分开管理。
    if (enc_ctx)
    {
#ifdef WITH_ISAL_CRYPTO
        // ISA-L 后端的发送上下文按普通内存块释放。
        free(enc_ctx);
#else
        // OpenSSL 后端通过专用接口释放发送密码上下文及其内部资源。
        EVP_CIPHER_CTX_free(enc_ctx);
#endif
        // 两种后端清理完毕后统一清空发送上下文。
        enc_ctx = NULL;
    }
    // 接收解密上下文独立存在，需按编译时使用的后端释放。
    if (dec_ctx)
    {
#ifdef WITH_ISAL_CRYPTO
        // ISA-L 后端直接归还接收上下文占用的内存。
        free(dec_ctx);
#else
        // OpenSSL 后端由 EVP 接口销毁接收解密状态。
        EVP_CIPHER_CTX_free(dec_ctx);
#endif
        // 清除连接保存的解密上下文地址。
        dec_ctx = NULL;
    }
    // 断连可能发生在握手期间，仍存在的握手对象也需要回收。
    if (hs)
    {
        // 结束该连接尚未释放的握手对象生命周期。
        delete hs;
        // 握手对象已销毁，连接不再保留其地址。
        hs = NULL;
    }
    // 握手结果可能另持对端证书，即使握手对象已销毁也要独立检查。
    if (hs_result.peer_cert)
    {
        // 归还握手结果持有的 X509 证书引用。
        X509_free(hs_result.peer_cert);
        // 清空已归还的证书指针，结束连接身份信息的清理。
        hs_result.peer_cert = NULL;
    }
}
