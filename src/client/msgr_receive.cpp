// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#define _XOPEN_SOURCE
#include <limits.h>
#include "messenger.h"
#include "msgr_iothread.h"
#include "openssl_util.h"

#include <openssl/evp.h>
#include <openssl/err.h>

// 标记传输加密开启时需要交给 GCM 解密的协议字段。
#define RDR_GCM     1
// 标记主读回复中需要按卷的 XTS 设置解密的数据段。
#define RDR_XTS     2
// 读取该字段时不把它计入本条消息的 XXH3 摘要。
#define RDR_NO_CSUM 4

// 让同一套消息字段顺序既能消费已有输入，也能预排直接接收的目标。
class msgr_op_reader_t
{
public:
    // 按字节处理一个完整字段，返回 false 时调用方须停止枚举并检查连接错误状态。
    virtual bool read(uint8_t *dst, size_t dst_len, int flags = 0) = 0;
    // 所有字段遍历完后检查读取器专有的收尾条件，例如是否已验证认证标签。
    virtual bool finish() = 0;
};

// 从接收缓冲逐段复制消息，跨次输入时按连接保存的进度跳过已完成部分。
class copy_op_reader_t: public msgr_op_reader_t
{
protected:
    // 借用消息收发器提供的 XTS 解密和复制逻辑。
    osd_messenger_t* msgr;
    // 当前连接持有跨缓冲延续的操作、逻辑位置和摘要状态。
    osd_client_t* cl;
    // 从消息开头重走字段时还需跳过的字节数，进入未完成字段后即为段内偏移。
    size_t from;

    // 指向本次交给装配循环的输入起点，可连续包含多条消息。
    uint8_t *curbuf;
    // 本次输入实际可读的字节数。
    size_t bufsize;
    // 当前输入已消费的字节数，切换到下一条消息时继续累计。
    size_t done;

public:
    // 新输入从头消费，消息内的续读位置则取自上次保留的连接状态。
    copy_op_reader_t(osd_messenger_t* msgr, osd_client_t* cl, uint8_t *curbuf, size_t bufsize):
        msgr(msgr), cl(cl), from(cl->read_op_pos), curbuf(curbuf), bufsize(bufsize), done(0)
    {}

    // 开始装配下一条消息时只更新字段跳过量，保留输入游标。
    void reset()
    {
        from = cl->read_op_pos;
    }

    // 补齐一个目标字段，输入耗尽时把已完成的字节数留在连接上。
    bool read(uint8_t *dst, size_t dst_len, int flags = 0) override
    {
        // 之前已收完整段或该段为空时，无需再消费输入。
        if (from >= dst_len)
        {
            // 扣掉当前段，余下的跳过量交给下一字段。
            from -= dst_len;
            return true;
        }
        // 卷加密读数据的密文消耗和明文产出可能不同步。
        if (flags & RDR_XTS)
        {
            // 解密器分别推进目标偏移、输入游标和消息位置，并对消耗的密文计入摘要。
            msgr->op_decrypted_copy_buf(cl, curbuf, bufsize, dst, dst_len, from, done);
        }
        else
        {
            // 从目标字段还缺的字节数开始计算本次可取长度。
            size_t n = dst_len-from;
            // 当前缓冲不足时只取已有部分，剩余内容等下次接收。
            if (n > bufsize-done)
                n = bufsize-done;
            // 字段尚未填满而输入已经用尽，暂停本轮装配。
            if (!n)
                return false;
            // 仅在连接已有摘要状态且字段允许参与校验时累计新输入。
            if (cl->read_csum_state && !(flags & RDR_NO_CSUM))
            {
                // data may be skipped if dst == NULL but checksum is still calculated
                // 从输入游标起算，避免把前次接收的前缀重复计入摘要。
                XXH3_64bits_update(cl->read_csum_state, curbuf+done, n);
            }
            // Here, dst == NULL is allowed
            // 调用方放弃这段输出时省去复制，仍须越过线上对应字节。
            if (dst != NULL)
                memcpy(dst+from, curbuf+done, n);
            // 输入游标跨消息累计，连接位置只记录当前消息的进度。
            done += n;
            cl->read_op_pos += n;
            // 更新段内偏移，用它判断当前字段是否已经填满。
            from += n;
        }
        // 当前段仍有缺口时不能开始读取下一字段。
        if (from < dst_len)
            return false;
        // 后续字段从各自的首字节开始接收。
        from = 0;
        return true;
    }

    // 普通复制没有额外认证尾部，协议摘要由消息层另行比对。
    bool finish() override
    {
        return true;
    }

    // 供装配循环检查本次输入是否已经全部消费。
    size_t get_done()
    {
        return done;
    }
};

// 按字段选择传输解密方式，并在整条消息末尾验证 GCM 认证标签。
class gcm_op_reader_t: public msgr_op_reader_t
{
    // 从收发器借用解密上下文池、密钥派生和卷解密能力。
    osd_messenger_t* msgr;
    // 连接保存同一消息跨次接收所需的解密上下文及标签片段。
    osd_client_t* cl;
    // 重走协议字段时尚需越过的逻辑字节数。
    size_t from;

    // 本次传入的网络数据起点，包含尚待消费的字段和认证标签。
    uint8_t *curbuf;
    // 本次输入的有效字节数，限制解密和标签读取范围。
    size_t bufsize;
    // 已从当前输入取走的字节数，包含认证标签所占空间。
    size_t done;

public:
    // 续收半条消息时沿用连接进度，避免重新初始化正在使用的解密上下文。
    gcm_op_reader_t(osd_messenger_t* msgr, osd_client_t* cl, uint8_t *curbuf, size_t bufsize):
        msgr(msgr), cl(cl), from(cl->read_op_pos), curbuf(curbuf), bufsize(bufsize), done(0)
    {
    }

    // 为一条新消息准备接收方向的 GCM 上下文和本次使用的 IV。
    void reset()
    {
        // 重新对齐新消息的逻辑位置，输入仍从上一条消息结束处继续。
        from = cl->read_op_pos;
        // 连接尚未持有解密上下文时才向池中借用或新建。
        if (!cl->dec_ctx)
        {
            // 优先复用已完成前一条消息认证的空闲上下文。
            if (msgr->decrypt_gcm_pool.size())
            {
                // 将池尾上下文交给当前连接，并从空闲集合移除。
                cl->dec_ctx = msgr->decrypt_gcm_pool.back();
                msgr->decrypt_gcm_pool.pop_back();
            }
            else
            {
#ifdef WITH_ISAL_CRYPTO
                // ISA-L 后端为本条消息单独保存增量解密状态。
                cl->dec_ctx = (isal_gcm_context_data*)malloc_or_die(sizeof(isal_gcm_context_data));
#else
                // OpenSSL 后端先创建可反复装入密钥和 IV 的上下文。
                cl->dec_ctx = EVP_CIPHER_CTX_new();
                // 创建失败时没有可供后续初始化使用的上下文。
                assert(cl->dec_ctx);
                // 新上下文先选定 AES-256-GCM，具体接收密钥在下面装入。
                int r = EVP_DecryptInit_ex(cl->dec_ctx, EVP_aes_256_gcm(), NULL, NULL, NULL);
                // 本地算法初始化失败走进程终止路径，无法靠补收网络数据恢复。
                if (r != 1)
                {
                    fprintf(stderr, "DecryptInit error: ");
                    ERR_print_errors_fp(stderr);
                    abort();
                }
#endif
            }
        }
        // 接收方向已用尽本轮消息计数时，先换密钥再初始化下一条消息。
        if (cl->peer_iv_ctr >= AES_256_GCM_MAX_IV_CTR)
        {
            // Rotate key every 2^32 messages
            // 仅更新对端发送方向的材料，派生函数同时重置 peer_iv_ctr。
            bool ok = msgr->derive_aes_keys(cl, false, true);
            // 此处用断言要求轮换成功，未设置等待重试的连接状态。
            assert(ok);
        }
#ifdef WITH_ISAL_CRYPTO
        // ISA-L 使用已预处理的对端密钥和紧随密钥存放的 IV 开始本条消息。
        int r = isal_aes_gcm_init_256(&cl->peer_key_isal, cl->dec_ctx, cl->peer_key.data() + AES_256_GCM_KEY_SIZE, NULL, 0);
        // ISA-L 以零表示成功，初始化失败时终止进程。
        if (r != 0)
        {
            fprintf(stderr, "isal_aes_gcm_init_256 error %d\n", r);
            abort();
        }
#else
        // OpenSSL 复用已选算法，分别从对端材料取出密钥和当前 IV。
        int r = EVP_DecryptInit_ex(cl->dec_ctx, NULL, NULL, cl->peer_key.data(), cl->peer_key.data() + AES_256_GCM_KEY_SIZE);
        // OpenSSL 要求返回一才可继续接收，否则终止进程。
        if (r != 1)
        {
            fprintf(stderr, "DecryptInit error: ");
            ERR_print_errors_fp(stderr);
            abort();
        }
#endif
        // Increase IV
        // 本条消息已取得 IV，累计本轮密钥下启动的消息数。
        cl->peer_iv_ctr++;
        // 推进保存的 IV 计数字段，下一条消息初始化时使用新值。
        (*(uint64_t*)(cl->peer_key.data() + AES_256_GCM_KEY_SIZE))++;
    }

    // 按字段标志分别处理卷密文、传输密文和直接传输的数据。
    bool read(uint8_t *dst, size_t dst_len, int flags) override
    {
        // 跳过已经产出的字段，避免同一批字节再次进入解密上下文。
        if (from >= dst_len)
        {
            // Skip
            // 将剩余逻辑偏移换算到下一字段。
            from -= dst_len;
            return true;
        }
        // 当前输入已空时保留解密状态，等待下一批字节。
        if (done >= bufsize)
            return false;
        // 本轮处理量同时受字段缺口和输入剩余字节数限制。
        size_t n = dst_len-from;
        if (n > bufsize-done)
            n = bufsize-done;
        // 带 XTS 标志的读数据优先交由卷解密路径处理。
        if (flags & RDR_XTS)
        {
            // 由卷解密器按实际密文消耗和明文产出分别更新三个游标。
            msgr->op_decrypted_copy_buf(cl, curbuf, bufsize, dst, dst_len, from, done);
            // 下面共用的进度更新不能再次累计解密器已经记过的字节。
            n = 0;
        }
        // 需要传输解密的字段在当前消息的 GCM 上下文中连续处理。
        else if (flags & RDR_GCM)
        {
            // Here, dst == NULL is not allowed
            // 后续解密和摘要都要访问目标区，要求它有实际存储空间。
            assert(dst != NULL);
#ifdef WITH_ISAL_CRYPTO
            // ISA-L 直接把这一段解密结果写到目标尚未填充的位置。
            int r = isal_aes_gcm_dec_256_update(&cl->peer_key_isal, cl->dec_ctx, dst+from, curbuf+done, n);
            // 要求本次增量解密成功，整条消息的认证留到 finish。
            assert(!r);
#else
            // 记录 OpenSSL 本次实际输出的明文字节数。
            int actual_out;
            // 将本段密文追加到当前上下文，更新失败时终止进程。
            if (EVP_DecryptUpdate(cl->dec_ctx, dst+from, &actual_out, curbuf+done, n) != 1)
            {
                fprintf(stderr, "DecryptUpdate error: ");
                ERR_print_errors_fp(stderr);
                abort();
            }
            // 共用游标按输入长度前进，因此要求这次输出等长。
            assert(actual_out == n);
#endif
            // 该字段需要协议摘要时，取传输解密后的内容参与计算。
            if (cl->read_csum_state && !(flags & RDR_NO_CSUM))
            {
                // 只累计刚写入目标的明文区间。
                XXH3_64bits_update(cl->read_csum_state, dst+from, n);
            }
            // 越过已送入 GCM 上下文的输入字节。
            done += n;
        }
        else
        {
            // 不经传输解密的字段直接对输入字节做可选校验。
            if (cl->read_csum_state && !(flags & RDR_NO_CSUM))
            {
                // data may be skipped if dst == NULL but checksum is still calculated
                // 即使上层不保存这段内容，线上字节仍属于摘要覆盖范围。
                XXH3_64bits_update(cl->read_csum_state, curbuf+done, n);
            }
            // Here, dst == NULL is allowed
            // 仅给实际提供输出区域的字段复制数据。
            if (dst != NULL)
                memcpy(dst+from, curbuf+done, n);
            // 跳过输出也要消费对应的网络输入。
            done += n;
        }
        // 普通复制和 GCM 解密按等长字节推进消息位置及字段偏移。
        cl->read_op_pos += n;
        from += n;
        // 目标尚未填满时暂停，下一批输入仍从当前字段续接。
        if (from < dst_len)
        {
            return false;
        }
        // 当前段已齐，下一段无需跳过前缀。
        from = 0;
        return true;
    }

    // 收齐消息字段后再拼齐并核验 16 字节认证标签。
    bool finish() override
    {
        // 已缓存的标签前缀加上本次剩余输入仍不足一个完整标签。
        if (cl->dec_tag_size+bufsize-done < 16)
        {
            // Buffer part of the tag
            // 将剩余字节拼到连接保存的标签前缀之后。
            memcpy(cl->dec_tag+cl->dec_tag_size, curbuf+done, bufsize-done);
            // 记录下次还要补多少标签字节，并标记当前输入已用完。
            cl->dec_tag_size += bufsize-done;
            done = bufsize;
            // 缺少标签时保留上下文，不设置认证失败标志。
            return false;
        }
#ifdef WITH_ISAL_CRYPTO
        // 为 ISA-L 根据本条消息计算的本地标签留出空间。
        uint8_t calc_tag[16];
        // 结束增量解密并取出本地标签，随后再与线上标签比较。
        int r = isal_aes_gcm_dec_256_finalize(&cl->peer_key_isal, cl->dec_ctx, calc_tag, 16);
        // 先确认后端成功生成了可用于比较的标签。
        assert(r == 0);
        // 先前只收到部分标签时，需要在连接缓冲里拼成完整值。
        if (cl->dec_tag_size > 0)
        {
            // Tag is partially buffered, append to it and compare
            // 只补足缺失部分，后面的字节可能已属于下一条消息。
            memcpy(cl->dec_tag+cl->dec_tag_size, curbuf+done, 16-cl->dec_tag_size);
            // 本次输入只承担标签后缀的字节数。
            done += 16-cl->dec_tag_size;
            // 将完整标签相等转换为下面统一使用的成功值一。
            r = !memcmp(calc_tag, cl->dec_tag, 16);
        }
        else
        {
            // Compare the full tag directly from the source buffer
            // 标签全部位于当前输入时直接与本地计算结果比较。
            r = !memcmp(calc_tag, curbuf+done, 16);
            // 消费完整标签，但不把它算入消息字段位置。
            done += 16;
        }
#else
        int r;
        // OpenSSL 需要先装入对端提供的完整标签才能做最终认证。
        if (cl->dec_tag_size > 0)
        {
            // Tag is partially buffered, append to it and use it from there
            // 复用之前保存的标签前缀，只从本次输入补齐余量。
            memcpy(cl->dec_tag+cl->dec_tag_size, curbuf+done, 16-cl->dec_tag_size);
            // 把拼好的标签设置为当前解密上下文的预期值。
            r = EVP_CIPHER_CTX_ctrl(cl->dec_ctx, EVP_CTRL_GCM_SET_TAG, 16, cl->dec_tag);
            // 确认后端已接受标签，认证结果要等最终调用返回。
            assert(r == 1);
            // 跳过这次实际补入的标签后缀。
            done += 16-cl->dec_tag_size;
        }
        else
        {
            // Take full tag directly from the source buffer
            // 标签连续可用时直接从输入游标处交给 OpenSSL。
            r = EVP_CIPHER_CTX_ctrl(cl->dec_ctx, EVP_CTRL_GCM_SET_TAG, 16, curbuf+done);
            // 标签设置成功后才能越过这 16 个输入字节。
            assert(r == 1);
            done += 16;
        }
        int len = 0;
        // 由 OpenSSL 完成本条消息的认证，返回值决定能否交付。
        r = EVP_DecryptFinal_ex(cl->dec_ctx, NULL, &len);
        // 字段明文已全部输出，收尾阶段不应再产生数据。
        assert(len == 0);
#endif
        // 两种后端均以一表示认证通过，其他结果拒绝交付整条消息。
        if (r != 1)
        {
            fprintf(stderr, "Client %ju AES-GCM decryption failed\n", cl->client_id);
            // 让外层将此次失败识别为连接错误，区别于标签尚未收齐。
            cl->io_error = true;
            return false;
        }
        // 认证完成后仅在空闲池仍有容量时保留上下文。
        if (msgr->decrypt_gcm_pool.size() < msgr->max_cipher_pool_size)
            // 将不再属于当前消息的上下文交还收发器。
            msgr->decrypt_gcm_pool.push_back(cl->dec_ctx);
        else
        {
#ifdef WITH_ISAL_CRYPTO
            // 池已满时释放 ISA-L 使用的普通内存。
            free(cl->dec_ctx);
#else
            // OpenSSL 创建的上下文由对应接口销毁。
            EVP_CIPHER_CTX_free(cl->dec_ctx);
#endif
        }
        // 连接放弃已归还或销毁的上下文，下一条消息重新取得。
        cl->dec_ctx = NULL;
        // 清除标签前缀长度，避免把上一条消息的标签拼到下一条。
        cl->dec_tag_size = 0;
        return true;
    }

    // 返回包含认证标签在内的实际输入消耗量。
    size_t get_done()
    {
        return done;
    }
};

// 遍历尚未接收的字段，为 recvmsg 直接写入操作缓冲构造分散接收列表。
class get_op_reader_t: public msgr_op_reader_t
{
    // 将目标区段及其校验标志保存在连接上，供接收完成回调使用。
    osd_client_t* cl;
    // 已安排过的消息前缀长度，遍历到当前字段后换算为段内偏移。
    size_t from;
    // 标记本轮是否已从明文进度切换到 XTS 密文输入位置。
    bool mpos;

public:
    // 从连接记录的消息位置开始规划直收，必要时先补齐缺省输出区。
    get_op_reader_t(osd_messenger_t* msgr, osd_client_t* cl):
        cl(cl), from(cl->read_op_pos), mpos(false)
    {
        // 只有带实际数据的出站主读回复在这里检查被调用方跳过的区段。
        if (cl->read_op->op_type == OSD_OP_OUT &&
            cl->read_op->reply.hdr.opcode == OSD_OP_READ &&
            cl->read_op->reply.hdr.retval > 0)
        {
            // When we recvmsg directly into the operation without copying,
            // we need some place for all buffers, so we allocate temporary
            // buffers for all skipped parts
            // 给空目标安排临时落点，使内核能按原有字段顺序写满各段。
            alloc_temp_buffers(cl->read_op);
        }
    }

    // 用一块由操作持有的临时内存承接主读回复中无需保留的区段。
    void alloc_temp_buffers(osd_op_t *op)
    {
        // 首轮累计所有空目标对应的字节数。
        size_t total_skip = 0;
        // 扫描完整输出向量，原有有效目标不占临时空间。
        for (int j = 0; j < op->iov.count; j++)
        {
            // 空基址表示调用方只要求越过这段数据。
            if (!op->iov.buf[j].iov_base)
            {
                // 按该段在线上占用的长度预留空间。
                total_skip += op->iov.buf[j].iov_len;
            }
        }
        // 没有需要承接的字节时保留原有向量。
        if (!total_skip)
        {
            return;
        }
        // 确认操作的临时缓冲槽尚未被其他用途占用。
        assert(!op->rmw_buf);
        // 一次分配所有跳过区段所需的连续空间。
        op->rmw_buf = malloc_or_die(total_skip);
        // 第二轮把累计值改作临时缓冲内的分配偏移。
        total_skip = 0;
        // 依原向量顺序把各空目标映射到互不重叠的临时区间。
        for (int j = 0; j < op->iov.count; j++)
        {
            // 已有输出地址的段仍直接写往调用方的缓冲。
            if (!op->iov.buf[j].iov_base)
            {
                // 当前空段从临时区尚未分配的首字节开始。
                op->iov.buf[j].iov_base = (uint8_t*)op->rmw_buf + total_skip;
                // 为下一个空段越过本段占用的空间。
                total_skip += op->iov.buf[j].iov_len;
            }
        }
    }

    // 将一个字段未安排的后缀加入直收列表，此时尚未从套接字取得数据。
    bool read(uint8_t *dst, size_t dst_len, int flags) override
    {
        // 之前已覆盖整个字段时无需重复登记接收地址。
        if (from >= dst_len)
        {
            // Skip
            // 将跳过量继续传给后续字段。
            from -= dst_len;
            return true;
        }
        // 连接启用 GCM 且当前字段要求传输解密时，直收规划到此为止。
        if ((flags & RDR_GCM) && cl->gcm_enabled)
        {
            // Can't inplace read encrypted data
            return false;
        }
        // 达到系统单次向量数量上限时先接收已登记的部分。
        if (cl->recv_list.size() >= IOV_MAX)
        {
            return false;
        }
        // 首次遇到卷加密数据时把规划基准从明文产出切换为密文消耗。
        if ((flags & RDR_XTS) && cl->read_op->enc && !mpos)
        {
            // 同一次遍历的后续向量沿用换算后的进度。
            mpos = true;
            // 留下已产出明文的结束位置，供收齐后继续原地解密。
            cl->read_op_inline_decrypt_pos = cl->read_op_pos;
            // 在已消费密文前加上固定头和位图，得到消息内的接收位置。
            cl->read_op_pos = cl->read_op_inline_decrypt_in + OSD_PACKET_SIZE + cl->read_op->reply.rw.bitmap_len;
            // 数据目标的起始偏移按解密器已经取走的密文字节计算。
            from = cl->read_op_inline_decrypt_in;
        }
        // 只为字段剩余部分安排接收空间。
        size_t n = dst_len-from;
        // 把目标地址和长度交给稍后的 recvmsg 分散写入。
        cl->recv_list.push_back((iovec){ dst+from, n });
        // 同下标保留字段标志，完成时据此决定哪些区段参与摘要。
        cl->recv_flags.push_back(flags);
        // 预先推进已安排的消息位置，未实际收齐的部分仍留在 recv_list。
        cl->read_op_pos += n;
        // 下一字段从起始地址登记。
        from = 0;
        return true;
    }

    // 直收列表不负责消费 GCM 认证标签，启用 GCM 时不能据此确认收尾。
    bool finish() override
    {
        if (cl->gcm_enabled)
            return false;
        return true;
    }
};

// 为就绪的 TCP 连接安排接收，并在遍历结束后分发已经装配好的操作。
void osd_messenger_t::read_requests()
{
    // 按下标遍历就绪连接，同步接收回调追加的就绪项也可能在本轮处理。
    for (int i = 0; i < read_ready_clients.size(); i++)
    {
        // 队列只保存连接 ID，处理时重新查找当前连接对象。
        uint64_t client_id = read_ready_clients[i];
        auto cl_it = clients.find(client_id);
        // 跳过失效连接、已有接收在途的连接以及不处于 TCP 已连接状态的对端。
        if (cl_it == clients.end() || !cl_it->second || cl_it->second->read_msg.msg_iovlen ||
            cl_it->second->peer_state != PEER_CONNECTED)
        {
            continue;
        }
        // 后续接收描述和消息装配状态都挂在这条连接上。
        auto cl = cl_it->second;
        // 允许直收、头已解析且剩余长度至少有一个接收缓冲大时才尝试绕过中转复制。
        if (!rxbounce && cl->read_op && cl->read_op_pos >= OSD_PACKET_SIZE && cl->read_op_size-(cl->read_op_pos-OSD_PACKET_SIZE) >= receive_buffer_size)
        {
            // 复用协议字段遍历器收集可直接写入的目标地址。
            get_op_reader_t rdr(this, cl);
            // 规划可能因向量上限或加密字段提前停止，已登记的区段仍可使用。
            if (!op_read_from(cl, rdr))
            {
                // 只有连接已标记错误时才放弃本次接收并断开。
                if (cl->io_error)
                {
                    // 停止连接后对象可能被销毁，直接转到下一就绪项。
                    stop_client(cl->client_id);
                    continue;
                }
            }
        }
        // 没有可直收的目标时，先把网络字节接到连接的中转缓冲。
        if (!cl->recv_list.size())
        {
            // 完成回调也用此基址辨认中转接收路径。
            cl->read_iov.iov_base = cl->in_buf;
            // 单次中转接收最多填入配置的缓冲字节数。
            cl->read_iov.iov_len = receive_buffer_size;
            // 将唯一的中转向量挂入消息描述，并以非零向量数标记接收在途。
            cl->read_msg.msg_iov = &cl->read_iov;
            cl->read_msg.msg_iovlen = 1;
        }
        else
        {
            // 清空中转向量，使完成回调改按直收列表结算。
            cl->read_iov.iov_base = 0;
            cl->read_iov.iov_len = 0;
            // 把尚未收完的全部目标向量交给这次接收。
            cl->read_msg.msg_iov = cl->recv_list.data();
            cl->read_msg.msg_iovlen = cl->recv_list.size();
        }
        // 头部之外已安排的字节不能超过解析头部时算出的消息余长。
        assert(!cl->read_op || cl->read_op_pos < OSD_PACKET_SIZE || cl->read_op_size >= (cl->read_op_pos-OSD_PACKET_SIZE));
        // 在提交前持有连接引用，直到接收结果返回或提交准备失败。
        cl->refs++;
        // 异步模式先准备接收请求，实际字节数由完成回调提供。
        if (!use_sync_send_recv)
        {
            // 配置了 I/O 线程时按套接字描述符选线程，否则使用当前事件环。
            auto iothread = iothreads.size() ? iothreads[cl->peer_fd % iothreads.size()] : NULL;
            // 向工作线程移交前，先在本地构造提交项和回调数据。
            io_uring_sqe sqe_local;
            ring_data_t data_local;
            // 仅主环直接提交时需要在这里申请环上的空闲提交项。
            io_uring_sqe* sqe = (iothread ? &sqe_local : ringloop->get_sqe());
            // 工作线程路径先把本地提交项关联到临时回调数据。
            if (iothread)
            {
                sqe_local = { .user_data = (uint64_t)&data_local };
                data_local = {};
            }
            // 主环没有提交空间时，本次接收还未发出。
            if (!sqe)
            {
                // 撤销本次预留的引用和在途标记，允许稍后重新准备。
                cl->refs--;
                cl->read_msg.msg_iovlen = 0;
                // 仅移除已遍历的前缀，当前连接及其后的就绪项留到下轮。
                read_ready_clients.erase(read_ready_clients.begin(), read_ready_clients.begin() + i);
                return;
            }
            // 从提交项取得其完成时会返回的回调记录。
            ring_data_t* data = ((ring_data_t*)sqe->user_data);
            // 异步完成后把内核返回的字节数或负错误码交给统一收尾路径。
            data->callback = [this, cl](ring_data_t *data) { handle_read(data->res, cl); };
            // 直收时请求尽量填满已知目标，中转接收允许有数据就返回。
            io_uring_prep_recvmsg(sqe, cl->peer_fd, &cl->read_msg, cl->recv_list.size() ? MSG_WAITALL : 0);
            // 使用工作线程时还需把本地准备好的请求送入线程队列。
            if (iothread)
            {
                // add_sqe 复制提交项并移走回调数据，离开当前作用域后由线程继续处理。
                iothread->add_sqe(sqe_local);
            }
        }
        else
        {
            // 同步路径使用相同的目标向量和直收等待策略。
            int result = recvmsg(cl->peer_fd, &cl->read_msg, cl->recv_list.size() ? MSG_WAITALL : 0);
            // 将系统调用的失败结果换成与异步完成一致的负错误码。
            if (result < 0)
            {
                result = -errno;
            }
            // 同步取得结果后立即结算引用、接收进度和下一次就绪状态。
            handle_read(result, cl);
        }
    }
    // 本轮就绪项均已遍历，后续新的就绪通知再重新入队。
    read_ready_clients.clear();
    // 离开连接遍历后再执行请求或回调，避免业务代码干扰当前装配过程。
    handle_immediate_ops();
}

// 统一结算一次 TCP 接收，按实际返回量推进装配并决定是否继续读。
void osd_messenger_t::handle_read(int result, osd_client_t *cl)
{
    // 接收已有结果，释放提交前为它持有的连接引用。
    cl->refs--;
    // 连接已切到 RDMA 时不再用旧套接字的完成结果推进接收。
    if (cl->peer_state == PEER_RDMA)
    {
        return;
    }
    // 关闭期间返回的接收只参与引用收尾，不再解释输入内容。
    if (cl->peer_state == PEER_STOPPED)
    {
        // 最后一个在途引用释放后才可销毁连接及其接收缓冲。
        if (cl->refs <= 0)
        {
            // 从连接表移除对象，析构过程取消尚未完成的操作。
            destroy_client(cl);
        }
        return;
    }
    // 返回零表示对端关闭，负值中仅暂时无数据和被中断允许保留连接。
    if (result <= 0 && result != -EAGAIN && result != -EINTR)
    {
        // this is a client socket, so don't panic on error. just disconnect it
        if (result != 0)
        {
            fprintf(stderr, "Client %ju socket read error: %d (%s). Disconnecting client\n", cl->client_id, -result, strerror(-result));
        }
        // 停止此连接，后续只检查收发器的待分发队列。
        stop_client(cl->client_id);
out_wakeup:
        // 即使本次接收失败，之前装配完成的操作也可能仍在等待分发。
        if (ringloop && set_immediate_ops.size())
        {
            // 唤醒事件循环，让待执行的请求和回复回调有机会出队。
            ringloop->wakeup();
        }
        return;
    }
    // 先按未填满处理，只有实际覆盖整个接收目标时才主动续读。
    bool full_read = false;
    // 暂时错误没有可消费的输入，直接进入就绪计数结算。
    if (result > 0)
    {
        // 中转缓冲中的字节还需要解析头部并分配到各操作字段。
        if (cl->read_iov.iov_base == cl->in_buf)
        {
            // 中转缓冲被填满时，套接字中可能还有尚未读取的数据。
            full_read = result >= cl->read_iov.iov_len;
            // 仅提交实际收到的字节，装配失败后避免继续访问可能已释放的连接。
            if (!handle_read_buffer(cl, cl->in_buf, result))
            {
                goto out_wakeup;
            }
        }
        else
        {
            // Reset OSD ping state
            // 直收也证明对端仍有活动，清除等待探活回复的计时并重置空闲期限。
            cl->ping_time_remaining = 0;
            cl->idle_time_remaining = osd_idle_timeout;
            // Long data
            // 用 i 记录本次实际填满、稍后可从列表移除的向量数。
            size_t i = 0;
            // 逐段扣除已填满的长度，剩余返回量不足一段时转入短读处理。
            while (i < cl->recv_list.size() && result >= cl->recv_list[i].iov_len)
            {
                // 仅对非空且未排除校验的完整区段累计摘要。
                if (cl->read_csum_state && cl->recv_list[i].iov_len > 0 &&
                    !(cl->recv_flags[i] & RDR_NO_CSUM))
                {
                    // 直收数据已在最终目标内，直接从该地址更新 XXH3。
                    XXH3_64bits_update(cl->read_csum_state, cl->recv_list[i].iov_base, cl->recv_list[i].iov_len);
                }
                // 将返回字节数换算成下一向量还能分到的余量。
                result -= cl->recv_list[i].iov_len;
                i++;
            }
            // 列表仍有未填满的向量时，第一个未完成段可能已收到部分前缀。
            if (i < cl->recv_list.size())
            {
                // 只把本次实际写入的前缀计入摘要，未收到的尾部留待下次。
                if (result > 0 && cl->read_csum_state && !(cl->recv_flags[i] & RDR_NO_CSUM))
                    XXH3_64bits_update(cl->read_csum_state, cl->recv_list[i].iov_base, result);
                // 将下一次接收地址移到首个尚未写入的字节。
                cl->recv_list[i].iov_base = (char*)cl->recv_list[i].iov_base + result;
                // 缩短目标长度，防止续读覆盖已经收好的前缀。
                cl->recv_list[i].iov_len -= result;
            }
            else
            {
                // 当前直收批次已填满，整条消息是否完成还需检查逻辑长度。
                full_read = true;
            }
            // 移除已填满的向量，保留短读段及尚未开始的后续区段。
            cl->recv_list.erase(cl->recv_list.begin(), cl->recv_list.begin()+i);
            // 同步移除对应标志，维持向量和校验策略的下标关系。
            cl->recv_flags.erase(cl->recv_flags.begin(), cl->recv_flags.begin()+i);
            // 预排位置可能已到包尾，仍须等直收列表真正清空才能尝试交付。
            if (!cl->recv_list.size() && !handle_finished_op(cl))
            {
                // 完成检查标记了连接错误时，先解除在途标记再停止连接。
                if (cl->io_error)
                {
                    cl->read_msg.msg_iovlen = 0;
                    // 校验失败的消息不能进入业务队列。
                    stop_client(cl->client_id);
                }
                goto out_wakeup;
            }
        }
    }
    // 本次接收已结算，允许 read_requests 再为该连接安排接收。
    cl->read_msg.msg_iovlen = 0;
    // 暂时无数据、系统调用中断或短读都消耗一次已有的就绪通知。
    if (result == -EAGAIN || result == -EINTR || !full_read)
    {
        // 扣掉本次处理的通知，保留接收期间追加的通知。
        cl->read_ready--;
        // 还有未处理的就绪通知才重新排队，否则等待下一次可读事件。
        if (cl->read_ready > 0)
            read_ready_clients.push_back(cl->client_id);
    }
    else
    {
        // 填满接收目标后继续尝试读取，无需等待新的可读通知。
        read_ready_clients.push_back(cl->client_id);
    }
    // 正常收尾也要检查是否需要唤醒事件循环分发已完成操作。
    goto out_wakeup;
}

// 从装配完成队列取出操作，分别交给入站执行器和出站请求的原回调。
void osd_messenger_t::handle_immediate_ops()
{
    // 按入队顺序处理，直到当前收发器没有待分发的操作。
    while (set_immediate_ops.size())
    {
        // 在调用可能释放操作或重新进入收发器的业务代码前先将队首摘下。
        auto op = set_immediate_ops.front();
        set_immediate_ops.pop_front();
        // 入站请求仍需要一条有效连接承接后续执行和回复。
        if (op->op_type == OSD_OP_IN)
        {
            // 装配完成到出队之间连接可能已经关闭，按 ID 重新查表。
            auto cl_it = clients.find(op->client_id);
            // 连接仍存在且未停止时才将请求交给注册的执行器。
            if (cl_it != clients.end() && cl_it->second->peer_state != PEER_STOPPED)
                // OSD 在此进入 exec_op，继续做命令校验和具体业务分发。
                exec_op(op);
            else
                // 已失去连接的待执行请求直接释放，不再启动存储操作。
                delete op;
        }
        else
        {
            // Copy lambda to be unaffected by `delete op`
            // 出站请求已收到回复，调用独立保存的回调副本，允许回调释放原操作。
            std::function<void(osd_op_t*)>(op->callback)(op);
        }
    }
}

// 接收 TCP 中转缓冲或 RDMA 完成缓冲，先推进握手再选择消息读取器。
bool osd_messenger_t::handle_read_buffer(osd_client_t *cl, uint8_t *curbuf, size_t bufsize)
{
    // 启用传输加密的连接需要分别处理握手字节和后续消息字节。
    if (cl->gcm_enabled)
    {
        // 握手对象仍存在时，输入前缀先交给握手状态机。
        if (cl->hs)
        {
            // 返回值给出本次握手实际消费的字节数，负值表示失败。
            ssize_t done = cl->hs->handle(curbuf, bufsize);
            // 握手失败时停止连接，剩余输入不能当作 OSD 消息解析。
            if (done < 0)
            {
                fprintf(stderr, "Client %ju handshake failed: %s\n", cl->client_id, cl->hs->get_error().c_str());
                stop_client(cl->client_id);
                return false;
            }
            // 握手完成后同时派生收发两向材料，派生失败也必须终止连接。
            if (cl->hs->done() && !derive_aes_keys(cl, true, true))
            {
                stop_client(cl->client_id);
                return false;
            }
            // 越过握手已经消费的前缀，保留同批到达的剩余字节。
            curbuf += done;
            bufsize -= done;
            // 握手产生待发送内容时，需要启动连接的发送路径。
            if (cl->hs->out_size())
            {
                // 同步发送可能立即改变连接或握手状态，失败时停止使用当前输入。
                if (!wakeup_send(cl))
                {
                    return false;
                }
            }
            // 发送返回后重新检查握手对象，避免访问同步路径已经释放的对象。
            if (!cl->hs)
            {
                // Deleted by wakeup_send with use_sync_send_recv
            }
            // 握手已完成且没有待发内容时，接收侧可以结束握手阶段。
            else if (cl->hs->done() && !cl->hs->out_size())
            {
                // Delete hs when done and nothing to send
                // 释放握手对象并清空连接上的指针，后续消息直接走传输解密。
                delete cl->hs;
                cl->hs = NULL;
            }
            else
            {
                // 此处 bufsize 已扣除握手消耗量，剩余量大于 done 时按额外数据断开。
                if (done < bufsize)
                {
                    fprintf(stderr, "Client %ju extra data after handshake\n", cl->client_id);
                    stop_client(cl->client_id);
                    return false;
                }
                // 握手仍需推进或发送尚未结束，本轮不进入消息装配。
                return true;
            }
        }
        // 将握手后的剩余输入交由带认证标签检查的读取器。
        return handle_buffer_with<gcm_op_reader_t>(cl, curbuf, bufsize);
    }
    // 未启用传输加密时直接复制协议字段，卷解密仍由字段标志决定。
    return handle_buffer_with<copy_op_reader_t>(cl, curbuf, bufsize);
}

// 用选定的读取器连续拆出完整消息，把末尾未收齐的操作留在连接上。
template<typename T>
bool osd_messenger_t::handle_buffer_with(osd_client_t *cl, uint8_t *curbuf, size_t bufsize)
{
    // 每批输入只建一个读取器，消息切换时继续使用同一输入游标。
    T rdr(this, cl, curbuf, bufsize);
    // Reset OSD ping state
    // 收到输入后结束当前探活等待，并从配置的空闲期限重新计时。
    cl->ping_time_remaining = 0;
    cl->idle_time_remaining = osd_idle_timeout;
    // Compose operation(s) from the buffer
    // 一批输入可含多条消息，直到下一字段缺字节或出现连接错误才退出。
    while (true)
    {
        // 没有半包时才创建临时操作，已有操作继续使用先前的缓冲和位置。
        if (!cl->read_op)
        {
            // 先用新操作承接固定头，识别为回复后再换回原出站操作。
            cl->read_op = new osd_op_t;
            // 保存来源连接 ID，供延迟分发和发送回复时重新定位连接。
            cl->read_op->client_id = cl->client_id;
            // 在魔数尚未解析前统一按入站请求的头部布局接收。
            cl->read_op->op_type = OSD_OP_IN;
            // 新消息从头开始，头后的预期长度要等固定头收齐才能确定。
            cl->read_op_pos = 0;
            cl->read_op_size = 0;
            // 清零本条消息已经送入卷解密器的密文字节数。
            cl->read_op_inline_decrypt_in = 0;
            // 用无效位置表示尚未切换到需要收尾时原地解密的直收路径。
            cl->read_op_inline_decrypt_pos = (size_t)-1;
            // 重新对齐字段遍历位置，GCM 读取器还会准备新消息的解密状态。
            rdr.reset();
        }
        // 只在消息起点初始化 FULL 或 PAYLOAD 的摘要，续收时保留已有累积值。
        if (!cl->read_op_pos && (cl->proto_csum_status == MSGR_CSUM_FULL || cl->proto_csum_status == MSGR_CSUM_PAYLOAD))
        {
            // 首次需要协议摘要时创建连接级状态，后续消息重复使用。
            if (!cl->read_csum_state)
                cl->read_csum_state = XXH3_createState();
            // 对端材料长度包含密钥、IV 和完整 XXH3 秘密值时使用末尾的秘密值。
            if (cl->peer_key.size() == AES_256_GCM_KEY_SIZE + AES_256_GCM_IV_SIZE + XXH_SECRET_DEFAULT_SIZE)
                // 按接收方向协商出的秘密值为本条消息重置摘要。
                XXH3_64bits_reset_withSecret(cl->read_csum_state, cl->peer_key.data() + AES_256_GCM_KEY_SIZE + AES_256_GCM_IV_SIZE, XXH_SECRET_DEFAULT_SIZE);
            else
                // 没有上述完整材料时使用 XXH3 的默认初始化方式。
                XXH3_64bits_reset(cl->read_csum_state);
        }
        // 字段和读取器尾部都完成后才做消息级校验及入队，任一步未通过就停下。
        if (!op_read_from(cl, rdr) || !handle_finished_op(cl))
        {
            // 头部、认证或摘要出错时停止连接，不能把失败消息当作半包续读。
            if (cl->io_error)
            {
                // 关闭路径负责收回尚由连接持有的操作和解密资源。
                stop_client(cl->client_id);
                return false;
            }
            // 没有连接错误时保留当前装配状态，等待下一批网络数据。
            break;
        }
    }
    // 正常退出时本批输入应全部消费，包括已暂存的认证标签片段。
    assert(rdr.get_done() == bufsize);
    return true;
}

// 固定头收齐后按魔数识别请求或回复，并确定后续字段的接收目标。
bool osd_messenger_t::handle_hdr(osd_client_t *cl)
{
    // Note: the header is already checksummed by the reader in op_read_from(),
    // which passes RDR_NO_CSUM for it only in MSGR_CSUM_PAYLOAD mode
    // 回复头首先落在临时请求区，需按对端返回的 ID 找回原操作。
    if (cl->read_op->req.hdr.magic == SECONDARY_OSD_REPLY_MAGIC)
    {
        // 查询 outbox_push 在这条连接上登记的待回复操作。
        auto req_it = cl->sent_ops.find(cl->read_op->req.hdr.id);
        // 找不到对应请求时无法确定回复目标，将失败交给上层断开连接。
        if (req_it == cl->sent_ops.end())
        {
            // Command out of sync. Drop connection
            fprintf(stderr, "Client %ju command out of sync: id %ju\n", cl->client_id, cl->read_op->req.hdr.id);
            return false;
        }
        // 原出站操作保留了请求长度、调用方的输出向量和完成回调。
        osd_op_t *op = req_it->second;
        // 把已收齐的固定头移入原操作的回复区，保留原请求用于核对。
        memcpy(op->reply.buf, cl->read_op->req.buf, OSD_PACKET_SIZE);
        // 先验证回复长度并准备目标，失败时原操作仍在待回复表中。
        if (!allocate_reply_buffers(cl, op))
        {
            return false;
        }
        // 回复通过头部检查后从待回复表摘除，后续由 read_op 跟踪。
        cl->sent_ops.erase(req_it);
        // 临时头对象已经完成使命，替换为持有真实回调的原出站操作。
        delete cl->read_op;
        cl->read_op = op;
    }
    // 请求魔数表示由本端接收并执行，继续使用刚才的临时操作。
    else if (cl->read_op->req.hdr.magic == SECONDARY_OSD_OP_MAGIC)
    {
        // 仅在已开启序号检查时拒绝与下一预期 ID 不符的入站请求。
        if (cl->check_sequencing && cl->read_op->req.hdr.id != cl->read_op_id)
        {
            fprintf(stderr, "Warning: operation sequencing is broken on client %ju: expected num %ju, got %ju, stopping client\n", cl->client_id, cl->read_op_id, cl->read_op->req.hdr.id);
            return false;
        }
        // Track expected op_ids before check_sequencing to not break if a PING sneaks before SHOW_CONFIG reply
        // 协商检查前也跟踪下一序号，使提前到达的 PING 同样占用一个 ID。
        cl->read_op_id = cl->read_op->req.hdr.id + 1;
        // 根据请求操作码验证负载上限并安排接收空间，失败后不继续读正文。
        if (!allocate_op_buffers(cl))
        {
            return false;
        }
    }
    else
    {
        fprintf(stderr, "Received garbage: magic=%jx id=%ju opcode=%jx from client %ju\n", cl->read_op->req.hdr.magic, cl->read_op->req.hdr.id, cl->read_op->req.hdr.opcode, cl->client_id);
        // 未知魔数无法确定后续字段布局，交由调用方标记协议错误。
        return false;
    }
    return true;
}

// 验证入站请求声明的负载长度，准备字段缓冲并计算固定头后的接收字节数。
bool osd_messenger_t::allocate_op_buffers(osd_client_t *cl)
{
    // 头部已确认是请求，接下来为连接持有的当前操作安排正文。
    osd_op_t *cur_op = cl->read_op;
    // 默认操作只有固定头，下面按操作码追加负载及可选摘要长度。
    cl->read_op_size = 0;
    // 本端没有 OSD 编号时不接受对端发来的执行请求。
    if (!osd_num)
    {
        if (log_level > 1)
            fprintf(stderr, "Error: operation received from an OSD peer %ju, stopping\n", cl->client_id);
        return false;
    }
    // 普通副本写和稳定副本写共用先属性、后数据的消息布局。
    else if (cur_op->req.hdr.opcode == OSD_OP_SEC_WRITE ||
        cur_op->req.hdr.opcode == OSD_OP_SEC_WRITE_STABLE)
    {
        // 只有请求携带属性时才需要为副本位图安排空间。
        if (cur_op->req.sec_rw.attr_len > 0)
        {
            // 属性字节数不得超过本地单个干净条目的位图容量。
            if (cur_op->req.sec_rw.attr_len > clean_entry_bitmap_size)
            {
                if (log_level > 1)
                {
                    fprintf(stderr, "Error: peer %ju secondary write request attr_len too large (%u > %u bytes), stopping\n", cl->client_id,
                        cur_op->req.sec_rw.attr_len, clean_entry_bitmap_size);
                }
                return false;
            }
            // 协议允许但内嵌空间放不下的位图需要额外分配。
            else if (cur_op->req.sec_rw.attr_len > sizeof(cur_op->bmp_data))
                // 用 rmw_buf 持有分配结果，并让 bitmap 指向同一块属性空间。
                cur_op->bitmap = cur_op->rmw_buf = malloc_or_die(cur_op->req.sec_rw.attr_len);
            else
                // 小位图直接使用操作对象自带的存储。
                cur_op->bitmap = &cur_op->bmp_data;
        }
        // 无数据的副本写无需分配数据区，属性仍可独立存在。
        if (cur_op->req.sec_rw.len > 0)
        {
            // 副本写的数据长度以本地块存储的单块字节数为上限。
            if (cur_op->req.sec_rw.len > bs_block_size)
            {
                if (log_level > 1)
                {
                    fprintf(stderr, "Error: peer %ju secondary write request size too large (%u > %u bytes), stopping\n", cl->client_id,
                        cur_op->req.sec_rw.len, bs_block_size);
                }
                return false;
            }
            // 为后续存储写入准备按 MEM_ALIGNMENT 对齐的数据缓冲。
            cur_op->buf = memalign_or_die(MEM_ALIGNMENT, cur_op->req.sec_rw.len);
        }
        // 属性和写数据连续出现在头后，两段长度都计入预期负载。
        cl->read_op_size = cur_op->req.sec_rw.len + cur_op->req.sec_rw.attr_len;
    }
    // 稳定化和回滚都在头后携带对象版本列表。
    else if (cur_op->req.hdr.opcode == OSD_OP_SEC_STABILIZE ||
        cur_op->req.hdr.opcode == OSD_OP_SEC_ROLLBACK)
    {
        // 非空列表才需要单独分配接收空间。
        if (cur_op->req.sec_stab.len > 0)
        {
            // 以简单负载的字节上限约束对端声明的列表长度。
            if (cur_op->req.sec_stab.len > MAX_SIMPLE_PAYLOAD_SIZE)
            {
                if (log_level > 1)
                {
                    fprintf(stderr, "Error: peer %ju stabilize request size too large (%ju > %u bytes), stopping\n", cl->client_id,
                        cur_op->req.sec_stab.len, MAX_SIMPLE_PAYLOAD_SIZE);
                }
                return false;
            }
            // 为整段对象版本列表一次分配空间。
            cur_op->buf = malloc_or_die(cur_op->req.sec_stab.len);
        }
        // sec_stab.len 已是线上字节数，无需再乘单条记录大小。
        cl->read_op_size = cur_op->req.sec_stab.len;
    }
    // 批量查询副本位图时，入站正文列出要查询的对象版本。
    else if (cur_op->req.hdr.opcode == OSD_OP_SEC_READ_BMP)
    {
        // 查询列表为空时没有需接收的正文。
        if (cur_op->req.sec_read_bmp.len > 0)
        {
            // 在分配查询列表之前检查简单负载长度上限。
            if (cur_op->req.sec_read_bmp.len > MAX_SIMPLE_PAYLOAD_SIZE)
            {
                if (log_level > 1)
                {
                    fprintf(stderr, "Error: peer %ju sec_read_bmp request size too large (%ju > %u bytes), stopping\n", cl->client_id,
                        cur_op->req.sec_read_bmp.len, MAX_SIMPLE_PAYLOAD_SIZE);
                }
                return false;
            }
            // 按查询列表声明的字节数准备连续缓冲。
            cur_op->buf = malloc_or_die(cur_op->req.sec_read_bmp.len);
        }
        // 请求只接收查询列表，返回的版本和位图由回复路径另算。
        cl->read_op_size = cur_op->req.sec_read_bmp.len;
    }
    // 主写的固定头后直接跟随用户写入的数据。
    else if (cur_op->req.hdr.opcode == OSD_OP_WRITE)
    {
        // 零长度主写不为正文分配缓冲。
        if (cur_op->req.rw.len > 0)
        {
            // 主写按本端允许的最大写请求字节数检查。
            if (cur_op->req.rw.len > max_write_request_size)
            {
                if (log_level > 1)
                {
                    fprintf(stderr, "Error: peer %ju write request size too large (%u > %u bytes), stopping\n", cl->client_id,
                        cur_op->req.rw.len, max_write_request_size);
                }
                return false;
            }
            // 以存储 I/O 所需的内存对齐方式承接主写数据。
            cur_op->buf = memalign_or_die(MEM_ALIGNMENT, cur_op->req.rw.len);
        }
        // 主写负载长度直接取请求头里的写入字节数。
        cl->read_op_size = cur_op->req.rw.len;
    }
    // 配置协商请求可在头后附带对端的 JSON 参数。
    else if (cur_op->req.hdr.opcode == OSD_OP_SHOW_CONFIG)
    {
        // 未附带 JSON 时无需准备字符串空间。
        if (cur_op->req.show_conf.json_len > 0)
        {
            // 限制配置文本长度后再按对端给出的大小分配。
            if (cur_op->req.show_conf.json_len > MAX_SIMPLE_PAYLOAD_SIZE)
            {
                if (log_level > 1)
                {
                    fprintf(stderr, "Error: peer %ju show_config request length too large (%ju > %u bytes), stopping\n", cl->client_id,
                        cur_op->req.show_conf.json_len, MAX_SIMPLE_PAYLOAD_SIZE);
                }
                return false;
            }
            // 比线上 JSON 多留一个字节供本地字符串解析使用。
            cur_op->buf = malloc_or_die(cur_op->req.show_conf.json_len+1);
            // 在接收区末尾预置终止符，后续读取只覆盖前面的正文。
            ((uint8_t*)cur_op->buf)[cur_op->req.show_conf.json_len] = 0;
        }
        // 本地附加的终止符不占网络消息长度。
        cl->read_op_size = cur_op->req.show_conf.json_len;
    }
    // FULL 连纯头请求也带摘要，PAYLOAD 仅在确有正文时附带摘要。
    if (cl->proto_csum_status == MSGR_CSUM_FULL ||
        cl->read_op_size > 0 && cl->proto_csum_status == MSGR_CSUM_PAYLOAD)
    {
        // 将 64 位摘要的 8 个字节计入头后长度，GCM 标签另由读取器处理。
        cl->read_op_size += 8;
    }
    return true;
}

// 结合原出站请求与收到的回复头确定结果空间和头后应接收的字节数。
bool osd_messenger_t::allocate_reply_buffers(osd_client_t *cl, osd_op_t *op)
{
    // 先按无回复正文处理，只有带结果内容的操作才追加长度。
    cl->read_op_size = 0;
    // 主读和副本读都要复用发起请求时已准备好的位图与数据目标。
    if (op->reply.hdr.opcode == OSD_OP_SEC_READ || op->reply.hdr.opcode == OSD_OP_READ)
    {
        // Read data. In this case we assume that the buffer is preallocated by the caller (!)
        // 副本读取属性长度，主读取位图长度，两者单位均为字节。
        uint32_t bmp_len = (op->reply.hdr.opcode == OSD_OP_SEC_READ ? op->reply.sec_rw.attr_len : op->reply.rw.bitmap_len);
        // 对应原请求的读取长度决定成功时应返回多少数据。
        uint32_t expected_size = (op->reply.hdr.opcode == OSD_OP_SEC_READ ? op->req.sec_rw.len : op->req.rw.len);
        // 非负结果必须同时匹配预期数据长度和位图容量，负错误码跳过此检查。
        if (op->reply.hdr.retval >= 0 && (op->reply.hdr.retval != expected_size || bmp_len != op->bitmap_len))
        {
            // Check reply length to not overflow the buffer
            fprintf(stderr, "Error: peer %ju read reply has incorrect length: expected %u+%u, got %jd+%u, stopping\n",
                cl->client_id, expected_size, op->bitmap_len, op->reply.hdr.retval, bmp_len);
            return false;
        }
        // 非负结果即使没有数据也可以单独返回非空位图。
        if (op->reply.hdr.retval >= 0 && bmp_len > 0)
        {
            // 位图空间必须由发起读操作的一方预先提供。
            assert(op->bitmap);
            // 把先于读数据到达的位图计入接收长度。
            cl->read_op_size += bmp_len;
        }
        // 只有正返回值才表示后面还有实际读数据。
        if (op->reply.hdr.retval > 0)
        {
            // 要求调用方至少提供一个接收数据的向量。
            assert(op->iov.count > 0);
            // 将已核对过的读数据字节数追加到位图长度之后。
            cl->read_op_size += op->reply.hdr.retval;
        }
    }
    // 副本列表的正返回值表示对象版本记录条数。
    else if (op->reply.hdr.opcode == OSD_OP_SEC_LIST && op->reply.hdr.retval > 0)
    {
        // 列表结果使用单独分配的连续缓冲，要求没有预置数据向量。
        assert(!op->iov.count);
        // 把对象版本记录条数换算成线上字节数。
        cl->read_op_size = sizeof(obj_ver_id) * op->reply.hdr.retval;
        // 用记录大小反算条数，无法还原时拒绝使用溢出的长度。
        if (cl->read_op_size/sizeof(obj_ver_id) != op->reply.hdr.retval) // check for overflow
        {
            fprintf(stderr, "Error: peer %ju object list length is too large: %jx objects, stopping\n",
                cl->client_id, op->reply.hdr.retval);
            return false;
        }
        // 按通过换算检查的总字节数承接列表正文。
        op->buf = malloc_or_die(cl->read_op_size);
    }
    // 批量位图查询的正返回值直接表示结果字节数。
    else if (op->reply.hdr.opcode == OSD_OP_SEC_READ_BMP && op->reply.hdr.retval > 0)
    {
        // 批量结果统一放入 buf，要求没有预设分散接收目标。
        assert(!op->iov.count);
        // 由请求记录数推算结果长度，每项包含 8 字节版本号和一份位图。
        uint64_t expected_retval = (op->req.sec_read_bmp.len / sizeof(obj_ver_id) * (8 + clean_entry_bitmap_size));
        // 回复总长必须与原查询条数对应，否则不能按固定记录布局解析。
        if (op->reply.hdr.retval != expected_retval)
        {
            fprintf(stderr, "Error: peer %ju bitmap read reply has incorrect length: expected %jx, got %jx, stopping\n",
                cl->client_id, expected_retval, op->reply.hdr.retval);
            return false;
        }
        // 保存已核对的结果字节数，供装配和整包完成检查使用。
        cl->read_op_size = op->reply.hdr.retval;
        // 释放原查询列表占用的空间，把同一缓冲槽改用于回复结果。
        free(op->buf);
        op->buf = malloc_or_die(cl->read_op_size);
    }
    // 配置回复通过正返回值给出后续配置文本的字节数。
    else if (op->reply.hdr.opcode == OSD_OP_SHOW_CONFIG && op->reply.hdr.retval > 0)
    {
        // 将回复声明的文本长度作为本条消息的预期负载。
        cl->read_op_size = op->reply.hdr.retval;
        // 配置回复超过简单负载上限时拒绝继续分配和接收。
        if (cl->read_op_size > MAX_SIMPLE_PAYLOAD_SIZE)
        {
            fprintf(stderr, "Error: peer %ju show_config response length too large (%ju > %u bytes), stopping\n",
                cl->client_id, op->reply.hdr.retval, MAX_SIMPLE_PAYLOAD_SIZE);
            return false;
        }
        // 原配置请求内容已发送，释放后按回复长度重新分配。
        free(op->buf);
        op->buf = malloc_or_die(op->reply.hdr.retval);
    }
    // 描述操作用独立的 result_bytes 字段指明有多少结果数据。
    else if (op->reply.hdr.opcode == OSD_OP_DESCRIBE && op->reply.describe.result_bytes > 0)
    {
        // 以结果字节数作为消息长度，后续读取也使用同一字段。
        cl->read_op_size = op->reply.describe.result_bytes;
        // 用匹配结果大小的接收空间替换操作原来的缓冲。
        free(op->buf);
        op->buf = malloc_or_die(op->reply.describe.result_bytes);
    }
    // 回复与请求采用相同的摘要条件，PAYLOAD 下无正文的回复不带摘要。
    if (cl->proto_csum_status == MSGR_CSUM_FULL ||
        cl->read_op_size > 0 && cl->proto_csum_status == MSGR_CSUM_PAYLOAD)
    {
        // 为线上 64 位校验值再计入 8 字节。
        cl->read_op_size += 8;
    }
    return true;
}

// 依协议顺序遍历一条消息的头、正文和校验尾部，由读取器决定复制、解密或登记直收。
bool osd_messenger_t::op_read_from(osd_client_t *cl, msgr_op_reader_t & rdr)
{
    // 当前对象可能是临时入站头，也可能是已匹配到的原出站请求。
    osd_op_t *op = cl->read_op;
    // 进入本轮遍历时还未越过固定头，收齐后就必须解析一次。
    bool hdr = (cl->read_op_pos < OSD_PACKET_SIZE);
    // 未识别方向的头和已经识别的入站请求都从请求区开始遍历。
    if (hdr || op->op_type == OSD_OP_IN)
    {
        // 读取或跳过 128 字节固定头，仅 PAYLOAD 模式明确排除头部摘要。
        if (!rdr.read(op->req.buf, OSD_PACKET_SIZE, RDR_GCM | (cl->proto_csum_status == MSGR_CSUM_PAYLOAD ? RDR_NO_CSUM : 0)))
            return false;
        // 只有本轮刚补齐头部时才做匹配和分配，续读正文不重复执行。
        if (hdr)
        {
            // 按魔数识别方向并验证序号、请求归属和后续缓冲长度。
            if (!handle_hdr(cl))
            {
                // 头部解析失败属于协议错误，外层据此停止连接。
                cl->io_error = true;
                return false;
            }
            // 回复匹配成功后临时对象已被释放，必须重新取得当前操作。
            op = cl->read_op;
            // 头已在请求区读过，切到回复正文时不能再次消费这个头。
            if (op->op_type == OSD_OP_OUT)
                goto switched_type;
        }
        // 两种副本写都按属性在前、块数据在后的顺序装配。
        if (op->req.hdr.opcode == OSD_OP_SEC_WRITE ||
            op->req.hdr.opcode == OSD_OP_SEC_WRITE_STABLE)
        {
            // 先取完整属性位图，缺少属性字节时停在这里等待续收。
            if (!rdr.read((uint8_t*)op->bitmap, op->req.sec_rw.attr_len, RDR_GCM))
                return false;
            // 再接收副本写数据，仅协商为 GCM 模式时给数据段加上传输解密标志。
            if (!rdr.read((uint8_t*)op->buf, op->req.sec_rw.len, cl->proto_csum_status == MSGR_CSUM_GCM ? RDR_GCM : 0))
                return false;
        }
        // 稳定化和回滚的正文都是待处理的对象版本列表。
        else if (op->req.hdr.opcode == OSD_OP_SEC_STABILIZE ||
            op->req.hdr.opcode == OSD_OP_SEC_ROLLBACK)
        {
            // 按 sec_stab.len 指定的字节数接收整个列表，未齐时暂停。
            if (!rdr.read((uint8_t*)op->buf, op->req.sec_stab.len, RDR_GCM))
                return false;
        }
        // 批量位图请求的正文给出需要查询的对象版本。
        else if (op->req.hdr.opcode == OSD_OP_SEC_READ_BMP)
        {
            // 把查询列表读入头部解析时分配的连续缓冲。
            if (!rdr.read((uint8_t*)op->buf, op->req.sec_read_bmp.len, RDR_GCM))
                return false;
        }
        // 主写在固定头之后直接接收用户数据。
        else if (op->req.hdr.opcode == OSD_OP_WRITE)
        {
            // 按请求写入长度填充数据区，数据段的传输解密取决于协商模式。
            if (!rdr.read((uint8_t*)op->buf, op->req.rw.len, cl->proto_csum_status == MSGR_CSUM_GCM ? RDR_GCM : 0))
                return false;
        }
        // 配置协商请求可能附有说明对端能力的 JSON。
        else if (op->req.hdr.opcode == OSD_OP_SHOW_CONFIG)
        {
            // 只收线上声明的文本字节，保留分配时预置的本地终止符。
            if (!rdr.read((uint8_t*)op->buf, op->req.show_conf.json_len, RDR_GCM))
                return false;
        }
    }
    else
    {
        // 续收已匹配的回复时重走回复头，让读取器扣除已经处理的固定头长度。
        if (!rdr.read(op->reply.buf, OSD_PACKET_SIZE, RDR_GCM | (cl->proto_csum_status == MSGR_CSUM_PAYLOAD ? RDR_NO_CSUM : 0)))
            return false;
switched_type:
        // 新匹配和跨批续收的副本读回复都从这里依次处理属性与数据。
        if (op->reply.hdr.opcode == OSD_OP_SEC_READ)
        {
            // 属性字段是否存在由回复头的 attr_len 决定。
            if (op->reply.sec_rw.attr_len > 0)
            {
                // 先填满原操作提供的属性位图，再开始写入数据向量。
                if (!rdr.read((uint8_t*)op->bitmap, op->reply.sec_rw.attr_len, RDR_GCM))
                    return false;
            }
            // 零长度结果或负错误码都不继续接收副本读数据。
            if (op->reply.hdr.retval > 0)
            {
                // 按原请求提供的向量顺序逐段填入副本读结果。
                for (int i = 0; i < op->iov.count; i++)
                    // 每段按自身字节数接收，任一段未完成就暂停整个字段遍历。
                    if (!rdr.read((uint8_t*)op->iov.buf[i].iov_base, op->iov.buf[i].iov_len, (cl->proto_csum_status == MSGR_CSUM_GCM ? RDR_GCM : 0)))
                        return false;
            }
        }
        // 主读回复先携带可选位图，数据段还可能需要卷解密。
        else if (op->reply.hdr.opcode == OSD_OP_READ)
        {
            // 回复声明了非空位图时，先处理这一段元数据。
            if (op->reply.rw.bitmap_len > 0)
            {
                // 按 bitmap_len 写入原操作的位图目标，未收齐时不处理正文。
                if (!rdr.read((uint8_t*)op->bitmap, op->reply.rw.bitmap_len, RDR_GCM))
                    return false;
            }
            // 只有实际返回数据的主读才遍历调用方的数据向量。
            if (op->reply.hdr.retval > 0)
            {
                // 依次处理每个目标段，续读时由读取器跳过已覆盖的前缀。
                for (int i = 0; i < op->iov.count; i++)
                    // 根据卷加密设置和协议模式组合字段标志，交由具体读取器选择处理路径。
                    if (!rdr.read((uint8_t*)op->iov.buf[i].iov_base, op->iov.buf[i].iov_len, (op->enc ? RDR_XTS : 0) | (cl->proto_csum_status == MSGR_CSUM_GCM ? RDR_GCM : 0)))
                        return false;
            }
        }
        // 副本列表只有返回条数为正时才附带对象版本记录。
        else if (op->reply.hdr.opcode == OSD_OP_SEC_LIST && op->reply.hdr.retval > 0)
        {
            // 按记录条数乘单条大小接收，与分配结果缓冲时的换算一致。
            if (!rdr.read((uint8_t*)op->buf, sizeof(obj_ver_id) * op->reply.hdr.retval, RDR_GCM))
                return false;
        }
        // 批量位图和配置回复都用正返回值直接表示正文字节数。
        else if ((op->reply.hdr.opcode == OSD_OP_SEC_READ_BMP ||
            op->reply.hdr.opcode == OSD_OP_SHOW_CONFIG) && op->reply.hdr.retval > 0)
        {
            // 将指定长度的结果读入已为回复重新分配的缓冲。
            if (!rdr.read((uint8_t*)op->buf, op->reply.hdr.retval, RDR_GCM))
                return false;
        }
        // 描述回复是否有正文由 result_bytes 独立决定。
        else if (op->reply.hdr.opcode == OSD_OP_DESCRIBE && op->reply.describe.result_bytes > 0)
        {
            // 按描述结果的实际字节数填满目标，随后再处理公共尾部。
            if (!rdr.read((uint8_t*)op->buf, op->reply.describe.result_bytes, RDR_GCM))
                return false;
        }
    }
    // FULL 始终读取摘要，PAYLOAD 仅对分配阶段已记入非零长度的消息读取。
    if (cl->proto_csum_status == MSGR_CSUM_FULL ||
        cl->read_op_size > 0 && cl->proto_csum_status == MSGR_CSUM_PAYLOAD)
    {
        // 收取 8 字节对端摘要，允许传输解密但禁止把摘要自身再计入 XXH3。
        if (!rdr.read((uint8_t*)&op->csum, 8, RDR_GCM|RDR_NO_CSUM))
            return false;
    }
    // 字段都已处理后还要完成读取器收尾，GCM 路径在此收齐并验证标签。
    if (!rdr.finish())
        return false;
    // 逻辑位置应恰好覆盖固定头和已计算的头后长度，认证标签不计入其中。
    assert(cl->read_op_pos == cl->read_op_size+OSD_PACKET_SIZE);
    return true;
}

// 检查消息是否具备交付条件，通过后把当前操作移交给延迟分发队列。
bool osd_messenger_t::handle_finished_op(osd_client_t *cl)
{
    // 一批直收向量耗尽时可能仍未覆盖完整消息，例如本批受 IOV_MAX 限制。
    if (cl->read_op_pos < cl->read_op_size+OSD_PACKET_SIZE)
    {
        // 这里只表示本批没有错误，保留 read_op 等待后续字段。
        return true;
    }
    // 逻辑长度已满足要求，开始检查即将交付的当前操作。
    osd_op_t *op = cl->read_op;
    // 按与尾部读取一致的条件决定是否需要比对协议摘要。
    if (cl->proto_csum_status == MSGR_CSUM_FULL ||
        cl->read_op_size > 0 && cl->proto_csum_status == MSGR_CSUM_PAYLOAD)
    {
        // 汇总复制、解密或直收过程中逐段累计的 XXH3 状态。
        uint64_t real_csum = XXH3_64bits_digest(cl->read_csum_state);
        // 对端尾值与本地摘要不同，禁止将这条消息交给执行器或正常回调。
        if (op->csum != real_csum)
        {
            fprintf(stderr, "Client %ju checksum mismatch for received data: expected %016jx, got %016jx, disconnecting client\n",
                cl->client_id, op->csum, real_csum);
            // 标记连接错误，由当前接收路径负责停止连接和取消未完成操作。
            cl->io_error = true;
            return false;
        }
    }
    // 入站请求需要持续跟踪到 OSD 完成执行并把回复交给发送路径。
    if (op->op_type == OSD_OP_IN)
    {
        // Operation is ready
        // 先登记到连接的已收请求表，outbox_push 排队发送回复时再摘除。
        cl->received_ops.push_back(op);
    }
    else
    {
        // Inline decryption
        // 有效的明文续接位置说明读回复曾切换到 XTS 密文直收。
        if (cl->read_op_inline_decrypt_pos != (size_t)-1)
        {
            // 在协议摘要通过后补做原地卷解密，使完成回调看到解密后的读结果。
            op_decrypt_inline(cl);
            // 清除本条回复的待解密位置，避免重复处理。
            cl->read_op_inline_decrypt_pos = (size_t)-1;
        }
        // Measure subop (outbound op) latency
        timespec tv_end;
        clock_gettime(CLOCK_REALTIME, &tv_end);
        stats.subop_stat_count[op->req.hdr.opcode]++;
        if (!stats.subop_stat_count[op->req.hdr.opcode])
        {
            stats.subop_stat_count[op->req.hdr.opcode]++;
            stats.subop_stat_sum[op->req.hdr.opcode] = 0;
        }
        stats.subop_stat_sum[op->req.hdr.opcode] += (
            (tv_end.tv_sec - op->tv_begin.tv_sec)*1000000 +
            (tv_end.tv_nsec - op->tv_begin.tv_nsec)/1000
        );
    }
    // 当前操作不再使用卷解密上下文，将其归还池中或释放。
    op_decrypt_free(cl);
    // 入队只表示消息已装配完成，实际执行或回调由 handle_immediate_ops 发起。
    set_immediate_ops.push_back(op);
    // 连接腾出当前接收槽，同一输入缓冲中的下一条消息可以开始装配。
    cl->read_op = NULL;
    return true;
}
