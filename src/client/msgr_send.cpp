// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#define _XOPEN_SOURCE
#include <limits.h>
#include <sys/epoll.h>

#include "messenger.h"
#include "msgr_iothread.h"

#include <openssl/evp.h>
#include <openssl/err.h>

// 标记需要由启用传输加密的写入器交给 GCM 的协议片段。
#define WR_GCM     1
// 标记需要按卷密钥进行 XTS 加密的写数据，优先于传输加密分支。
#define WR_XTS     2
// 将此片段排除在 XXH3 累计范围外，用于仅校验载荷时的包头及摘要自身。
#define WR_NO_CSUM 4

// 套接字发送时按至少 4096 字节分配临时密文缓冲，大片段按实际需要扩容。
#define GCM_TMP_BUF_SIZE 4096

// How many times to retry sendmsg() in place before falling back to EPOLLOUT.
// Only used with use_sync_send_recv - io_uring waits for the socket by itself
#define MSGR_SEND_RETRIES 4

// 让协议组包代码以相同顺序向连续缓冲或套接字散布列表输出各个片段。
class msgr_op_writer_t
{
public:
    // 接收 src_len 字节的源片段，返回假时调用方须保留当前操作并检查连接错误。
    virtual bool write(uint8_t *src, size_t src_len, int flags = 0) = 0;
    // 补齐本条消息的尾部，只有返回真才能卸下当前操作。
    virtual bool finish() = 0;
};

// 未启用传输加密时，将消息分批复制到 RDMA 提供的连续发送空间。
class copy_op_writer_t: public msgr_op_writer_t
{
protected:
    // 借用消息器提供的卷加密功能，处理带 XTS 标记的写数据。
    osd_messenger_t* msgr;
    // 连接持有跨缓冲延续的操作进度、校验状态和加密上下文。
    osd_client_t* cl;
    // 重新遍历消息时还需跳过的源字节数，定位到当前片段后成为段内偏移。
    size_t from;

    // 指向本次由调用方提供的连续目标区域。
    uint8_t *curbuf;
    // 本次允许写入目标区域的总字节数。
    size_t bufsize;
    // 本批已经填入目标区域的字节数，可跨越多条操作。
    size_t done;

public:
    // 从连接恢复未完操作的源位置，新目标缓冲从首字节开始填充。
    copy_op_writer_t(osd_messenger_t* msgr, osd_client_t* cl, uint8_t *curbuf, size_t bufsize):
        msgr(msgr), cl(cl), from(cl->write_op_pos), curbuf(curbuf), bufsize(bufsize), done(0)
    {}

    // 切到下一条操作时重取源位置，保留本批已经占用的目标空间。
    void reset()
    {
        from = cl->write_op_pos;
    }

    // 在当前缓冲容量内消费一个协议片段，允许从上批中断处续写。
    bool write(uint8_t *src, size_t src_len, int flags = 0) override
    {
        // 先前批次已覆盖整个片段时，不再复制或重复累计校验。
        if (from >= src_len)
        {
            // 扣除本段长度，把剩余跳过量带到下一段。
            from -= src_len;
            return true;
        }
        // 卷加密可能暂存不足一个块的输入，源消耗量和密文产量分别计算。
        if (flags & WR_XTS)
        {
            // 由 XTS 写入过程推进 from、done 和连接进度，并对新生成的密文累计校验。
            msgr->op_encrypted_copy_buf(cl, curbuf, bufsize, src, src_len, from, done);
        }
        else
        {
            // 仅复制本片段尚未进入先前批次的后缀。
            size_t n = src_len-from;
            // 目标空间不足时，把本次复制截到缓冲末尾。
            if (n > bufsize-done)
                n = bufsize-done;
            // 已建立校验状态且本段允许参与时，只累计本轮实际复制的字节。
            if (cl->write_csum_state && !(flags & WR_NO_CSUM))
                XXH3_64bits_update(cl->write_csum_state, src+from, n);
            // 将源后缀紧接在本批已有输出之后。
            memcpy(curbuf+done, src+from, n);
            // 目标位置随本次实际输出前移。
            done += n;
            // 在连接上保存整条操作的累计源进度，供下一批恢复。
            cl->write_op_pos += n;
            // 另记本段已消费的位置，用来判断是否还剩源数据。
            from += n;
        }
        // 片段尚未写完时停止组包，不能提前写后续字段。
        if (from < src_len)
            return false;
        // 本段已经耗尽，下一段从头开始读。
        from = 0;
        return true;
    }

    // 普通复制路径没有额外认证标签，协议字段写完即可结束本条消息。
    bool finish() override
    {
        return true;
    }

    // 返回本批实际填充的字节数，供 RDMA 设置发送长度。
    size_t get_done()
    {
        return done;
    }
};

// 在连续发送缓冲中按片段加密，并允许一条消息的认证标签跨缓冲输出。
class gcm_op_writer_t: public msgr_op_writer_t
{
    // 消息器提供发送方向的 GCM 上下文池、密钥更新和卷加密入口。
    osd_messenger_t* msgr;
    // 连接保存当前消息的加密进度及尚未输出的认证标签。
    osd_client_t* cl;
    // 从消息开头重放字段时，按此字节数越过已经处理的输入。
    size_t from;

    // 借用本轮 RDMA 发送区域接收密文、直传数据和标签。
    uint8_t *curbuf;
    // 连续发送区域可用的字节上限。
    size_t bufsize;
    // 本轮实际产出的字节数，包含已经写出的认证标签。
    size_t done;

public:
    // 换用新目标缓冲时恢复源进度，未完消息继续使用连接上的加密上下文。
    gcm_op_writer_t(osd_messenger_t* msgr, osd_client_t* cl, uint8_t *curbuf, size_t bufsize):
        msgr(msgr), cl(cl), from(cl->write_op_pos), curbuf(curbuf), bufsize(bufsize), done(0)
    {
    }

    // 仅在开始新操作时初始化独立的 GCM 消息状态。
    void reset()
    {
        // 重新取得操作起点，保留本批前面消息的输出长度。
        from = cl->write_op_pos;
        // 为本条消息装入发送密钥和当前 IV。
        init_ctx(msgr, cl);
    }

    // 为连续缓冲和套接字两条发送路径共同准备一条消息的 GCM 上下文。
    static void init_ctx(osd_messenger_t* msgr, osd_client_t *cl)
    {
        // 连接尚无可用上下文时才从池中获取或新建。
        if (!cl->enc_ctx)
        {
            // 优先复用此前已完成消息归还的上下文。
            if (msgr->encrypt_gcm_pool.size())
            {
                // 将池尾对象交由当前连接使用。
                cl->enc_ctx = msgr->encrypt_gcm_pool.back();
                // 取出后从空闲池移除，其他连接不能再次领取。
                msgr->encrypt_gcm_pool.pop_back();
            }
            else
            {
#ifdef WITH_ISAL_CRYPTO
                // ISA-L 后端按上下文结构大小分配本次加密所需的工作区。
                cl->enc_ctx = (isal_gcm_context_data*)malloc_or_die(sizeof(isal_gcm_context_data));
#else
                // OpenSSL 后端先建立可重复初始化的 EVP 上下文。
                cl->enc_ctx = EVP_CIPHER_CTX_new();
                // 后续选择算法前要求上下文分配成功。
                assert(cl->enc_ctx);
                // 首次创建时指定 AES-256-GCM，消息密钥和 IV 在下方单独装入。
                int r = EVP_EncryptInit_ex(cl->enc_ctx, EVP_aes_256_gcm(), NULL, NULL, NULL);
                // EVP 选择算法失败时输出错误栈并终止进程，无法继续构造密文。
                if (r != 1)
                {
                    fprintf(stderr, "EncryptInit error: ");
                    ERR_print_errors_fp(stderr);
                    abort();
                }
#endif
            }
        }
        // 当前发送密钥的消息计数达到上限时，先更新密钥再初始化下一条消息。
        if (cl->my_iv_ctr >= AES_256_GCM_MAX_IV_CTR)
        {
            // Rotate key every 2^32 messages
            // 请求更新本端发送材料并重置发送计数，已有接收密钥保持不变。
            bool ok = msgr->derive_aes_keys(cl, true, false);
            // 此处要求密钥派生成功，没有返回到发送队列重试的分支。
            assert(ok);
        }
#ifdef WITH_ISAL_CRYPTO
        // 用预处理的发送密钥和紧随密钥存放的 IV 启动 ISA-L 消息，不附加额外认证数据。
        int r = isal_aes_gcm_init_256(&cl->my_key_isal, cl->enc_ctx, cl->my_key.data() + AES_256_GCM_KEY_SIZE, NULL, 0);
        // ISA-L 初始化返回非零即终止进程，避免继续使用未就绪的上下文。
        if (r != 0)
        {
            fprintf(stderr, "isal_aes_gcm_init_256 error %d\n", r);
            abort();
        }
#else
        // 沿用已选择的 EVP 算法，为当前消息重新装入发送密钥与 IV。
        int r = EVP_EncryptInit_ex(cl->enc_ctx, NULL, NULL, (uint8_t*)cl->my_key.data(), cl->my_key.data() + AES_256_GCM_KEY_SIZE);
        // OpenSSL 未返回成功值时打印错误并终止进程。
        if (r != 1)
        {
            fprintf(stderr, "EncryptInit error: ");
            ERR_print_errors_fp(stderr);
            abort();
        }
#endif
        // Increase IV
        // 当前消息已取得 IV，将它计入本轮发送密钥的使用次数。
        cl->my_iv_ctr++;
        // 递增密钥之后 IV 区域的首个 64 位值，留给下一条消息初始化。
        (*(uint64_t*)(cl->my_key.data() + AES_256_GCM_KEY_SIZE))++;
    }

    // 标签全部写出后归还本条消息使用的发送上下文。
    static void free_ctx(osd_messenger_t* msgr, osd_client_t *cl)
    {
        // 只在空闲池尚未达到容量限制时保留可复用对象。
        if (msgr->encrypt_gcm_pool.size() < msgr->max_cipher_pool_size)
            // 下一条消息领取时会重新装入自己的密钥和 IV。
            msgr->encrypt_gcm_pool.push_back(cl->enc_ctx);
        else
        {
#ifdef WITH_ISAL_CRYPTO
            // 池满时直接释放 ISA-L 工作区。
            free(cl->enc_ctx);
#else
            // EVP 对象需由对应的 OpenSSL 接口销毁。
            EVP_CIPHER_CTX_free(cl->enc_ctx);
#endif
        }
        // 清除连接上的借用指针，防止下条消息沿用已归还的上下文。
        cl->enc_ctx = NULL;
    }

    // 依据片段标记选择卷加密、传输加密或直接复制，并跟踪跨缓冲进度。
    bool write(uint8_t *src, size_t src_len, int flags) override
    {
        // 重放到已经输出的片段时跳过整段，避免重复加密。
        if (from >= src_len)
        {
            // 剩余跳过量继续用于定位后面的协议片段。
            from -= src_len;
            return true;
        }
        // 同时存在两种加密标记时，写数据先匹配 XTS 路径。
        if (flags & WR_XTS)
        {
            // 按实际消耗的明文和生成的密文分别更新源、目标及校验状态。
            msgr->op_encrypted_copy_buf(cl, curbuf, bufsize, src, src_len, from, done);
        }
        // 标记为 GCM 的片段加入当前消息的加密和认证过程。
        else if (flags & WR_GCM)
        {
            // 只处理此前批次未消费的源后缀。
            size_t n = src_len-from;
            // 本轮加密长度不能超过目标剩余字节数。
            if (n > bufsize-done)
                n = bufsize-done;
            // 没有可写空间时保留上下文，等待下一块发送缓冲。
            if (!n)
                return false;
#ifdef WITH_ISAL_CRYPTO
            // ISA-L 将本段密文直接生成到目标缓冲的空闲位置。
            int r = isal_aes_gcm_enc_256_update(&cl->my_key_isal, cl->enc_ctx, curbuf+done, src+from, n);
            // 要求后端成功消费此次提交的明文。
            assert(!r);
#else
            int actual_out;
            // EVP 持续处理同一消息的下一段输入，更新失败时终止进程。
            if (EVP_EncryptUpdate(cl->enc_ctx, curbuf+done, &actual_out, src+from, n) != 1)
            {
                fprintf(stderr, "EncryptUpdate error: ");
                ERR_print_errors_fp(stderr);
                abort();
            }
            // 下方按输入长度推进输出位置，要求 GCM 本次等长输出。
            assert(actual_out == n);
#endif
            // 协议摘要独立于 GCM 标签，允许校验的片段按加密前内容累计。
            if (cl->write_csum_state && !(flags & WR_NO_CSUM))
                XXH3_64bits_update(cl->write_csum_state, src+from, n);
            // 计入当前目标缓冲新增的密文字节。
            done += n;
            // 保存整条消息已经消费的输入量，换缓冲时据此跳过前缀。
            cl->write_op_pos += n;
            // 推进当前片段的源位置，检查是否还有未加密的后缀。
            from += n;
        }
        else
        {
            // 未要求加密的片段直接传送尚未消费的部分。
            size_t n = src_len-from;
            // 直传数据同样受本次连续缓冲容量限制。
            if (n > bufsize-done)
                n = bufsize-done;
            // 本轮已满时让调用方先投递现有输出。
            if (!n)
                return false;
            // 直传片段仍可能属于协议摘要的覆盖范围。
            if (cl->write_csum_state && !(flags & WR_NO_CSUM))
                XXH3_64bits_update(cl->write_csum_state, src+from, n);
            // 将直传数据接在已经生成的协议字段之后。
            memcpy(curbuf+done, src+from, n);
            // 记录本批新增的直传字节数。
            done += n;
            // 保留连接级进度，使下一批能定位到本段剩余部分。
            cl->write_op_pos += n;
            // 同步推进当前片段的读取位置。
            from += n;
        }
        // 只要本段尚有未消费输入，就暂停整条消息的后续输出。
        if (from < src_len)
            return false;
        // 进入下一个片段前清除本段偏移。
        from = 0;
        return true;
    }

    // 结束当前消息的 GCM 计算，将完整的 16 字节认证标签写到指定位置。
    static void write_tag_to(osd_messenger_t *msgr, osd_client_t *cl, uint8_t *dst)
    {
#ifdef WITH_ISAL_CRYPTO
        // ISA-L 在结束加密时直接把认证标签写入目标区域。
        int r = isal_aes_gcm_enc_256_finalize(&cl->my_key_isal, cl->enc_ctx, dst, 16);
        // 要求标签生成成功，调用方随后会按完整长度发送。
        assert(!r);
#else
        int actual_out = 0;
        // 先结束 EVP 的消息加密过程，之后才能读取最终标签。
        int r = EVP_EncryptFinal_ex(cl->enc_ctx, NULL, &actual_out);
        // 结束加密失败时终止进程，不能把缺少有效标签的消息交给对端。
        if (r != 1)
        {
            fprintf(stderr, "EncryptFinal error: ");
            ERR_print_errors_fp(stderr);
            abort();
        }
        // 所有密文都应已由前面的更新操作输出，此处没有额外密文空间。
        assert(actual_out == 0);
        // 从已结束的 EVP 上下文中提取协议约定长度的标签。
        r = EVP_CIPHER_CTX_ctrl(cl->enc_ctx, EVP_CTRL_GCM_GET_TAG, 16, dst);
        // 确认目标缓冲已取得认证标签。
        assert(r == 1);
#endif
    }

    // 将消息标签接到连续输出末尾，缓冲不足时下轮只续写剩余标签。
    bool finish() override
    {
        // Tag is 16 bytes
        // 正文恰好占满本批时暂不结束上下文，等待下一个目标缓冲。
        if (done >= bufsize)
            return false;
        // 余量装不下完整标签或上批已输出一部分时，使用连接保存的标签副本。
        if (bufsize-done < 16 || cl->enc_tag_size)
        {
            // No space for the full tag, but msgr_rdma expects us to always fill the whole buffer
            // 仅首次拆分时生成标签，续写时复用已完成的结果。
            if (!cl->enc_tag_size)
            {
                // 先把完整标签写到连接内，避免跨批再次结束同一加密上下文。
                write_tag_to(msgr, cl, cl->enc_tag);
                // 初始尚有全部 16 字节等待复制。
                cl->enc_tag_size = 16;
            }
            // 本批可用于标签的空间从正文结束处算起。
            size_t n = bufsize-done;
            // 最多复制尚未发送的标签后缀，剩余空间可留给下一条消息。
            if (n > cl->enc_tag_size)
                n = cl->enc_tag_size;
            // 用完整长度减去剩余长度定位到上一次中断的标签字节。
            memcpy(curbuf+done, cl->enc_tag+16-cl->enc_tag_size, n);
            // 标签计入本批输出，但不增加协议源字段的读取进度。
            done += n;
            // 将尚未输出的标签长度留在连接上供下批读取。
            cl->enc_tag_size -= n;
            // 标签没有写完前，当前操作仍占据队首。
            if (cl->enc_tag_size > 0)
                return false;
        }
        else
        {
            // The whole tag fits at once
            // 空间足够时直接在最终发送位置生成标签，省去中间复制。
            write_tag_to(msgr, cl, curbuf+done);
            // 为下一条消息越过刚写出的完整标签。
            done += 16;
        }
        // 两条路径都在标签全部进入发送缓冲后归还上下文。
        free_ctx(msgr, cl);
        return true;
    }

    // 返回本轮可投递的总字节数，包括本轮写出的标签片段。
    size_t get_done()
    {
        return done;
    }
};

// 为套接字收集 iovec，原始片段直接引用源内存，需要加密的片段另存密文。
class get_op_writer_t: public msgr_op_writer_t
{
    // 通过消息器获取加密上下文并执行卷数据转换。
    osd_messenger_t* msgr;
    // 连接持有本批散布列表、延迟回收记录和未完成的操作。
    osd_client_t* cl;
    // 从操作起点重新枚举字段时，需要越过的已消费字节数。
    size_t from;
    // 本写入器新加入散布列表的总字节数，既含直接引用也含临时输出。
    size_t done;
    // 本操作本轮为 XTS 输出预留的字节数，零表示首次遇到加密数据。
    size_t op_enc;
    // 当前临时密文缓冲的分配容量，单位为字节。
    size_t enc_size;
    // 当前临时缓冲已占用的字节数，也是下一段密文的写入偏移。
    size_t done_enc;
    // 当前可追加密文的内存由连接的 send_free 记录负责最终回收。
    uint8_t *enc_buf;

public:
    // 从连接恢复组包位置，套接字路径直接构造散布列表，无需外部连续目标。
    get_op_writer_t(osd_messenger_t* msgr, osd_client_t* cl, uint8_t*, size_t):
        msgr(msgr), cl(cl), from(cl->write_op_pos), done(0), op_enc(0), enc_size(0), done_enc(0), enc_buf(NULL)
    {
    }

    // 开始新消息时重置操作专属进度，同一批消息可共用临时缓冲的剩余空间。
    void reset()
    {
        // 下一条卷加密写需要根据自己的请求长度重新预留空间。
        op_enc = 0;
        // 从连接取得新操作的源起点。
        from = cl->write_op_pos;
        // 只有启用传输加密的连接才为每条消息准备认证上下文。
        if (cl->gcm_enabled)
        {
            // 与连续缓冲路径共用发送密钥轮换及 IV 推进规则。
            gcm_op_writer_t::init_ctx(msgr, cl);
        }
    }

    // 为即将产生的 n 字节密文或标签准备连续空间，旧缓冲继续供既有 iovec 引用。
    void extend_tmp(size_t n)
    {
        // 当前缓冲不存在或尾部余量不足时，另开一块内存。
        if (!enc_buf || done_enc + n > enc_size)
        {
            // 小片段共用至少 4096 字节的缓冲，大片段一次分配足够容量。
            enc_size = n < GCM_TMP_BUF_SIZE ? GCM_TMP_BUF_SIZE : n;
            // 单独分配新缓冲，避免移动已经放入发送列表的地址。
            enc_buf = (uint8_t*)malloc_or_die(enc_size);
            // 新缓冲从零偏移开始使用，本批总输出量仍保留。
            done_enc = 0;
            // 追加回收记录前检查绝对序号还有递增空间。
            assert(cl->send_free.size() < UINT64_MAX - cl->next_send_free);
            // 标为仍被发送引用的独立缓冲，待对应发送完成后按队列顺序释放。
            cl->send_free.push_back({ .buf = enc_buf, .flags = MSGR_SENDP_BUF|MSGR_SENDP_REF });
        }
    }

    // 将临时缓冲刚产生的 n 字节加入本批散布列表。
    void send_tmp(size_t n)
    {
        // 仅当末项起址与本次输出起址相同时，才沿用该项。
        if (cl->send_list.size() && cl->send_list.back().iov_base == (enc_buf + done_enc))
            // 在命中的末项上增加本轮输出长度。
            cl->send_list.back().iov_len += n;
        else
            // 其他情况新增一项，引用临时缓冲中本轮生成的区间。
            cl->send_list.push_back((iovec){ .iov_base = enc_buf + done_enc, .iov_len = n });
        // 把新片段计入整个写入器的输出字节数。
        done += n;
        // 后续密文从当前临时缓冲的下一空闲字节开始写。
        done_enc += n;
    }

    // 在系统允许的 iovec 数量内为一个协议片段生成发送描述。
    bool write(uint8_t *src, size_t src_len, int flags) override
    {
        // 上一批已经组装过的字段不能再次加入本批发送列表。
        if (from >= src_len)
        {
            // Skip
            // 将尚需跳过的字节数传递给后续片段。
            from -= src_len;
            return true;
        }
        // 常规片段最多使用 IOV_MAX 减一项，留出消息结束时追加标签的位置。
        if (cl->send_list.size() >= IOV_MAX-1)
        {
            // Make sure tag always fits
            // 保留当前操作和源进度，先提交已收集的散布列表。
            return false;
        }
        // 带卷加密信息的写数据走 XTS，即使同时设置了 GCM 标志也只进入这一分支。
        if (flags & WR_XTS)
        {
            // Allocate a temporary buffer and encrypt data to it
            // 本轮第一次遇到此操作的 XTS 数据时为后续分片一起预留输出空间。
            if (!op_enc)
            {
                // 此处按普通写请求的 rw.len 估算空间，要求操作码与该布局一致。
                assert(cl->write_op->req.hdr.opcode == OSD_OP_WRITE);
                // 从请求总长度扣除按 16 字节向下对齐的段内跳过量。
                op_enc = cl->write_op->req.rw.len - from + (from % 16);
                // 进入加密分支时必须仍有可供输出的空间需求。
                assert(op_enc > 0);
                // 确保预留区连续，供本操作后续 XTS 更新追加密文。
                extend_tmp(op_enc);
            }
            // 暂存原输出位置，调用后用差值确定本段实际生成的密文长度。
            size_t new_done = done_enc;
            // 消费本段明文，更新连接上的操作进度和新增密文对应的校验状态。
            msgr->op_encrypted_copy_buf(cl, enc_buf, enc_size, src, src_len, from, new_done);
            // 仅把本次真正产生的密文字节登记到散布列表。
            send_tmp(new_done-done_enc);
            // 预留容量应足以让本次调用消费整个源片段。
            assert(from == src_len);
        }
        // 协议片段要求 GCM 且连接已启用传输加密时，才生成独立密文。
        else if ((flags & WR_GCM) && cl->gcm_enabled)
        {
            // Allocate a temporary buffer and encrypt data to it
            // 跳过已组包前缀，仅为本段剩余字节准备输出。
            size_t n = src_len-from;
            // 预留足以一次容纳本段全部密文的连续空间。
            extend_tmp(n);
#ifdef WITH_ISAL_CRYPTO
            // ISA-L 将当前片段追加到本消息的加密流，输出写入临时缓冲。
            int r = isal_aes_gcm_enc_256_update(&cl->my_key_isal, cl->enc_ctx, enc_buf+done_enc, src+from, n);
            // 只有后端成功时才能把这段结果登记为待发数据。
            assert(!r);
#else
            int actual_out;
            // EVP 更新失败会终止进程，当前片段不会进入发送列表。
            if (EVP_EncryptUpdate(cl->enc_ctx, enc_buf+done_enc, &actual_out, src+from, n) != 1)
            {
                fprintf(stderr, "EncryptUpdate error: ");
                ERR_print_errors_fp(stderr);
                abort();
            }
            // 后续按 n 字节登记密文，要求本次加密没有延迟输出。
            assert(actual_out == n);
#endif
            // 未排除校验时，对传输加密之前的源字节更新协议摘要。
            if (cl->write_csum_state && !(flags & WR_NO_CSUM))
                XXH3_64bits_update(cl->write_csum_state, src+from, n);
            // 将临时密文地址交给 sendmsg 使用，并推进临时缓冲位置。
            send_tmp(n);
            // 记录整条操作已经进入发送列表的源字节数。
            cl->write_op_pos += n;
            // 推进本片段偏移以核对剩余输入。
            from += n;
            // 若本段尚未耗尽，保留当前位置并停止追加后续字段。
            if (from < src_len)
                return false;
            // 片段完成后清零局部偏移，下一段从首字节开始。
            from = 0;
            return true;
        }
        else
        {
            // 直接引用源内存时也要先将允许校验的剩余字节纳入摘要。
            if (cl->write_csum_state && !(flags & WR_NO_CSUM))
                XXH3_64bits_update(cl->write_csum_state, src+from, src_len-from);
            // 散布项直接指向源片段，操作及其数据在发送引用解除前仍需有效。
            cl->send_list.push_back((iovec){ src+from, src_len-from });
            // 本批输出量还包括这些没有经过临时缓冲的字节。
            done += src_len-from;
            // 记住本次直接引用的输入量，跨批时避免再次登记。
            cl->write_op_pos += src_len-from;
        }
        // 卷加密和直接引用路径都已消费完整片段，后续字段无需跳过。
        from = 0;
        return true;
    }

    // 结束套接字消息，在存在活动 GCM 上下文时追加完整标签。
    bool finish() override
    {
        // 没有启动传输加密的消息无需在协议摘要后附加认证标签。
        if (cl->enc_ctx)
        {
            // Tag is 16 bytes
            // 标签必须能一次放入临时缓冲，必要时另开一块。
            extend_tmp(16);
            // 在临时缓冲尾部生成当前消息的认证标签。
            gcm_op_writer_t::write_tag_to(msgr, cl, enc_buf + done_enc);
            // 将标签作为本条消息的最后一段登记到发送列表。
            send_tmp(16);
            // 标签已有独立存储，可以先归还加密上下文，缓冲仍等待发送完成。
            gcm_op_writer_t::free_ctx(msgr, cl);
        }
        return true;
    }

    // 返回本轮新增散布项所描述的总字节数。
    size_t get_done()
    {
        return done;
    }
};

// 将本端请求或对远端请求的回复交给指定连接，并立即尝试推进发送。
void osd_messenger_t::outbox_push(osd_op_t *cur_op)
{
    // 网络发送必须携带有效的连接编号，供下面按连接定位队列。
    assert(cur_op->client_id);
    // 重新按编号查找连接，操作执行期间原连接可能已经断开。
    auto cl_it = clients.find(cur_op->client_id);
    // 已移除或进入停止状态的连接不能再接收新的发送任务。
    if (cl_it == clients.end() || cl_it->second->peer_state == PEER_STOPPED)
    {
        // 带回调的外发请求以 -EPIPE 完成，其他操作由取消路径销毁。
        cur_op->cancel();
        return;
    }
    // 后续请求编号、等待回复记录和发送顺序都归属这条连接。
    osd_client_t *cl = cl_it->second;
    // 本端发起的请求需要新编号，并在接收回复时找回原操作。
    if (cur_op->op_type == OSD_OP_OUT)
    {
        // 从入发送队列前开始计时，接收完整回复时统计包含排队时间的延迟。
        clock_gettime(CLOCK_REALTIME, &cur_op->tv_begin);
        // 递增连接内发送序号并写入请求头，对端回复时原样带回。
        cur_op->req.hdr.id = ++cl->send_op_id;
        // 按刚分配的请求编号取得等待回复表中的槽位。
        auto & sent_op = cl->sent_ops[cur_op->req.hdr.id];
        // 同一连接上不能覆盖还在等待回复的旧请求。
        assert(!sent_op);
        // 在尝试发送前登记原操作，接收路径和断链取消路径都从这里找到它。
        sent_op = cur_op;
    }
    else
    {
        // Remove the operation from received op list
        // 回复沿用入站请求编号，转入发送阶段前确认它仍属于该连接。
        bool found = false;
        // 遍历已收齐并交给上层执行的操作，按对象地址找回本次完成项。
        for (auto it = cl->received_ops.begin(); it != cl->received_ops.end(); it++)
        {
            // 只移除当前回复对应的原始操作。
            if (*it == cur_op)
            {
                // 记下匹配结果，供循环结束后的归属检查使用。
                found = true;
                // 从执行中列表摘除，接下来由发送队列跟踪回复的生命周期。
                cl->received_ops.erase(it, it+1);
                // 删除后迭代器已经失效，找到唯一目标即可结束查找。
                break;
            }
        }
        // Can't be not found because client IDs are unique
        // 活跃连接上的网络回复必须对应此前登记过的入站操作。
        assert(found);
        // 在回复入队前统计请求执行耗时，后续发送等待不计入本次执行。
        measure_exec(cur_op);
    }
    // 请求和回复共用连接的先进先出队列，尚未组完的操作仍排在它们前面。
    cl->write_ops.push_back(cur_op);
#ifdef WITH_RDMA
    // 仅已切换到 RDMA 的连接使用注册发送缓冲。
    if (cl->peer_state == PEER_RDMA)
    {
        // 尝试复制并投递队列中的消息，发送资源不足时由 RDMA 完成事件续推。
        try_send_rdma(cl);
        return;
    }
#endif
    // 普通套接字及仍在协商 RDMA 的连接继续沿套接字路径发送。
    try_send(cl);
}

// 握手等路径产生新输出时，根据传输方式直接发送或唤醒事件循环。
bool osd_messenger_t::wakeup_send(osd_client_t *cl)
{
    // 已经使用 RDMA 时直接检查发送环和工作请求额度。
    if (cl->peer_state == PEER_RDMA)
    {
        // 将 RDMA 投递过程发现的失败返回给触发唤醒的调用方。
        return try_send_rdma(cl);
    }
    // 同步收发模式无需等待 io_uring 的批量提交阶段。
    if (use_sync_send_recv)
    {
        // FIXME: Batch send/recv without io_uring too.
        // 当场尝试发送，调用过程中可能完成并删除握手对象。
        return try_send(cl);
    }
    // 尚未登记写就绪时才入队，合并同一连接的多次唤醒。
    if (cl->write_state == 0)
    {
        // 标记该连接已有一次待处理的发送调度。
        cl->write_state = CL_WRITE_READY;
        // 仅保存连接编号，消费队列时再检查连接是否仍存在。
        write_ready_clients.push_back(cl->client_id);
    }
    // 使事件循环尽快进入 send_replies 检查待发连接。
    ringloop->wakeup();
    // 异步唤醒已安排，消息此时可能尚未组包。
    return true;
}

// 为套接字准备发送批次并尝试提交，返回真也可能只是等待在途操作或写就绪。
bool osd_messenger_t::try_send(osd_client_t *cl)
{
    // 已切换到 RDMA 的连接应由专用的发送路径接管。
    assert(cl->peer_state != PEER_RDMA);
restart:
    // 每轮重新确认连接仍能使用，停止状态或无有效描述符时不再提交。
    if (cl->peer_state == PEER_STOPPED || cl->peer_fd < 0)
    {
        return true;
    }
    // 上次发送尚未返回首个结果时，内核仍使用现有消息描述，不能改动散布列表。
    if (cl->write_msg.msg_iovlen > 0)
    {
        return true;
    }
    // 异步路径先确认事件循环有可用于提交的资源。
    if (!use_sync_send_recv)
    {
        // 暂无空位时先延后组包，避免生成无法马上提交的一批数据。
        if (!ringloop->space_left())
        {
            // 同一连接只需保留一条等待重试的就绪记录。
            if (cl->write_state == 0)
            {
                // 设置待调度标记，后续入队操作可复用这次唤醒。
                cl->write_state = CL_WRITE_READY;
                // 让 send_replies 在提交资源恢复后重新查找该连接。
                write_ready_clients.push_back(cl->client_id);
            }
            // 请求事件循环再处理一轮，当前操作还留在连接队列中。
            ringloop->wakeup();
            return true;
        }
    }
    // 同步发送已因背压暂停时，不向尚未发完的列表继续追加数据。
    else if (!cl->write_ready)
    {
        // Socket buffer is full, the unsent tail is still in send_list.
        // Do not copy more data into it, just wait for EPOLLOUT
        return true;
    }
    // 以回收队列尾部的绝对序号作为本次新增引用区间的起点。
    uint64_t send_free_from = cl->next_send_free + cl->send_free.size();
    // 握手仍在进行时，握手协议输出必须排在普通操作之前。
    if (cl->hs)
    {
        // Send handshake message
        // 已产生握手输出时才建立对应的散布项。
        if (cl->hs->out_size())
        {
            // 取得握手对象当前持有的输出缓冲，后续将转交发送队列。
            uint8_t *out = cl->hs->get_out();
            // 直接引用整段握手输出，避免再复制一份。
            cl->send_list.push_back((iovec){ .iov_base = out, .iov_len = cl->hs->out_size() });
            // 确认追加缓冲记录后回收序号仍可表示。
            assert(cl->send_free.size() < UINT64_MAX - cl->next_send_free);
            // 将缓冲登记为待释放对象，发送端解除引用前保持其地址有效。
            cl->send_free.push_back({ .buf = out, .flags = MSGR_SENDP_BUF|MSGR_SENDP_REF });
            // 清空握手对象的输出指针和长度，原内存已由发送回收队列接管。
            cl->hs->reset_out();
        }
        // 握手完成且所有输出均已转交时，允许在同一批后面追加业务消息。
        if (!cl->hs->out_size() && cl->hs->done())
        {
            // 握手输出已有独立的回收记录，可以销毁握手状态。
            delete cl->hs;
            // 让后续收发路径识别握手已经结束。
            cl->hs = NULL;
            // 保留已排入的握手字节，接着组装等待中的操作。
            goto copy_ops;
        }
    }
    else
    {
copy_ops:
        // 套接字写入器直接向连接的 send_list 追加片段，无需连续目标缓冲。
        copy_ops_to_with<get_op_writer_t>(cl, NULL, 0);
    }
    // 记录本次组包新增引用的结束序号，完成通知只解除所属区间。
    uint64_t send_free_to = cl->next_send_free + cl->send_free.size();
    // 组包期间连接已标记 I/O 错误时，禁止提交当前列表。
    if (cl->io_error)
    {
        // 进入统一断链清理流程，未完成请求随后由取消路径通知。
        stop_client(cl->client_id);
        return false;
    }
    // 握手可能仍在等对端输入，或已无待发操作，空列表无需系统调用。
    if (!cl->send_list.size())
    {
        return true;
    }
    // get_op_writer_t already guarantees that it's under IOV_MAX
    // 提交前核对散布项数没有超过系统单次发送上限。
    assert(cl->send_list.size() <= IOV_MAX);
    // 从当前完整列表重新计算期望发送长度，包含此前同步短写留下的尾部。
    cl->send_list_size = 0;
    // 逐项累加握手、协议字段、数据和消息尾部的实际字节数。
    for (auto & iov: cl->send_list)
    {
        // 完成回调据此区分整批成功与短写。
        cl->send_list_size += iov.iov_len;
    }
    // 异步模式为整批散布项准备一次 io_uring 发送。
    if (!use_sync_send_recv)
    {
        // 配置了 I/O 线程时按描述符取模选择线程，否则直接使用外层事件循环。
        auto iothread = iothreads.size() ? iothreads[cl->peer_fd % iothreads.size()] : NULL;
        // 线程转交路径先在栈上构造提交项及其回调数据。
        io_uring_sqe sqe_local;
        ring_data_t data_local;
        // 外层循环直接提供 SQE，独立线程则接收随后复制进队列的本地 SQE。
        io_uring_sqe* sqe = (iothread ? &sqe_local : ringloop->get_sqe());
        // 本地提交项需要自行建立与回调数据的关联。
        if (iothread)
        {
            // 将本地回调记录地址放入 user_data，供 add_sqe 移交其内容。
            sqe_local = { .user_data = (uint64_t)&data_local };
            // 从空白完成状态开始，避免携带前一次通知标记。
            data_local = {};
        }
        // 前面的空间检查通过后，此处要求已经取得提交项。
        assert(sqe);
        // 消息头直接指向连接保存的散布数组，直到首次发送结果返回。
        cl->write_msg.msg_iov = cl->send_list.data();
        // 记录本批散布项数，同时阻止重入发送时改动在途列表。
        cl->write_msg.msg_iovlen = cl->send_list.size();
        // 为此次异步发送持有连接引用，直到最后一次完成通知。
        cl->refs++;
        // 取得随 SQE 返回的完成记录，用来安装本批回调。
        ring_data_t* data = ((ring_data_t*)sqe->user_data);
        // 按值捕获本批回收区间，后续批次追加记录不会改变这两个边界。
        data->callback = [this, cl, send_free_from, send_free_to](ring_data_t *data)
        {
            // 将返回字节数或负错误码及前后通知标志交给统一完成处理。
            handle_send(data->res, data->prev, data->more, cl, send_free_from, send_free_to);
        };
        // 内核支持零拷贝且配置阈值非负时才允许选择零拷贝发送。
        bool use_zc = has_sendmsg_zc && min_zerocopy_send_size >= 0;
        // 正阈值按每个散布项的平均字节数判断，零阈值跳过大小筛选。
        if (use_zc && min_zerocopy_send_size > 0 &&
            cl->send_list_size/cl->write_msg.msg_iovlen < min_zerocopy_send_size)
        {
            // 平均片段过小时改用普通异步发送。
            use_zc = false;
        }
        // 零拷贝提交可能产生发送结果和缓冲可复用通知两次回调。
        if (use_zc)
        {
            // 准备带 MSG_WAITALL 的零拷贝发送，缓冲引用按完成标志延后解除。
            io_uring_prep_sendmsg_zc(sqe, cl->peer_fd, &cl->write_msg, MSG_WAITALL);
        }
        else
        {
            // 普通异步发送同样要求整批完成，短写由 handle_send 判为连接错误。
            io_uring_prep_sendmsg(sqe, cl->peer_fd, &cl->write_msg, MSG_WAITALL);
        }
        // 独立线程路径还要把本地准备好的提交项交给线程队列。
        if (iothread)
        {
            // 复制 SQE 并移交回调记录，离开本函数后无需保留栈上对象。
            iothread->add_sqe(sqe_local);
        }
    }
    else
    {
        // Try to first send with a busy loop, then postpone to the EPOLLOUT handler
        // 为当前同步批次设置最多四次就地发送机会。
        int send_retries = MSGR_SEND_RETRIES;
        // 每轮只尝试尚未送出的散布项，直到发完、断链或用尽尝试次数。
        while (cl->send_list.size())
        {
            // 短写可能删除头部散布项，每轮都重新获取剩余列表的首地址。
            cl->write_msg.msg_iov = cl->send_list.data();
            // 将本轮剩余项数交给 sendmsg。
            cl->write_msg.msg_iovlen = cl->send_list.size();
            // 同步路径也先持有连接引用，由统一完成处理配对归还。
            cl->refs++;
            // 立即发送当前尾部并抑制 SIGPIPE，让断链以返回错误进入清理流程。
            int result = sendmsg(cl->peer_fd, &cl->write_msg, MSG_NOSIGNAL);
            // 系统调用失败时把 errno 转换成与异步完成一致的负错误码。
            if (result < 0)
            {
                result = -errno;
            }
            // 同步调用只有一次结果，回收范围从队首算起以覆盖之前未发完的批次。
            if (!handle_send(result, false, false, cl, cl->next_send_free, send_free_to))
            {
                // 完成处理可能已经销毁连接，立即退出且不再读取其字段。
                return false;
            }
            // 仍有未发字节时消耗一次尝试额度，额度耗尽便交还事件循环。
            if (cl->send_list.size() && --send_retries <= 0)
            {
                // 暂停主动发送，保留散布列表，等待 EPOLLOUT 重新置为可写。
                cl->write_ready = false;
                return true;
            }
        }
        // 当前批次全部送出后再检查队列，继续组装被散布项上限截断的操作。
        goto restart;
    }
    // 异步提交项已准备好，实际发送结果由完成回调报告。
    return true;
}

// 向 RDMA 提供的 dst_len 字节连续区域填入握手或业务数据，返回实际输出长度。
size_t osd_messenger_t::copy_ops_to(osd_client_t *cl, uint8_t *dst, size_t dst_len)
{
    // 传输加密连接需要先输出握手消息，再按 GCM 格式组包。
    if (cl->gcm_enabled)
    {
        // 尚有握手对象时，普通操作必须等握手输出完成。
        if (cl->hs)
        {
            // Send handshake message
            // 本轮可能仅等待对方握手输入，因此允许返回零字节。
            size_t n = 0;
            // 有握手输出时先占用本轮目标缓冲的前缀。
            if (cl->hs->out_size())
            {
                // 握手消息可跨多次投递，每轮最多取目标区域能容纳的字节。
                n = cl->hs->out_size() < dst_len ? cl->hs->out_size() : dst_len;
                // 将握手数据复制到已注册的 RDMA 发送区域。
                memcpy(dst, cl->hs->get_out(), n);
                // 只消费已经复制的前缀，未复制部分留给下一轮。
                cl->hs->eat_out(n);
            }
            // 握手状态已完成且没有剩余输出时才可以接上业务消息。
            if (!cl->hs->out_size() && cl->hs->done())
            {
                // 最后的握手字节已有副本，可以清理握手对象。
                delete cl->hs;
                // 后续发送直接进入加密组包流程。
                cl->hs = NULL;
                // 在握手数据之后的余量中继续填入加密消息，合并计算本轮总长度。
                n += copy_ops_to_with<gcm_op_writer_t>(cl, dst+n, dst_len-n);
            }
            // 握手未结束时仅返回本轮已经复制的握手字节。
            return n;
        }
        // 握手已清理，整块目标缓冲都可用于 GCM 消息。
        return copy_ops_to_with<gcm_op_writer_t>(cl, dst, dst_len);
    }
    // 未启用传输加密时直接复制协议字段，卷加密仍由片段标记决定。
    return copy_ops_to_with<copy_op_writer_t>(cl, dst, dst_len);
}

// 共用同一套操作出队和续写规则，由写入器决定生成连续字节还是散布列表。
template<typename T>
size_t osd_messenger_t::copy_ops_to_with(osd_client_t *cl, uint8_t *dst, size_t dst_len)
{
    // 每批建立一个写入器，从连接恢复可能跨批的当前操作位置。
    T wr(this, cl, dst, dst_len);
    // 优先续写当前操作，再依次取出队首消息，直到资源不足或队列耗尽。
    while (cl->write_op || cl->write_ops.size())
    {
        // 只有没有未完操作时才开始新消息，续写时要保留原校验与加密状态。
        if (!cl->write_op)
        {
            // 重置消息级写入状态，保留本批已生成的输出。
            wr.reset();
            // 从等待队列取出一条操作，并建立该消息的协议校验状态。
            next_write_op(cl);
        }
        // 先保存操作指针，成功组包后 op_write_to 会清空连接上的当前指针。
        osd_op_t *op = cl->write_op;
        // 记录组包前的源位置，用于判断本批是否实际消费了此操作的输入。
        auto prev_pos = cl->write_op_pos;
        // 尝试依次输出全部字段及消息尾部，返回假时区分连接错误和容量不足。
        if (!op_write_to(cl, wr))
        {
            // 已标记 I/O 错误时报告零输出，调用方检查错误并停止连接。
            if (cl->io_error)
                return 0;
            // 源位置前移说明本批已经包含当前操作的一部分。
            if (cl->write_op_pos != prev_pos)
            {
                // part of the operation is already in the current send batch
                // 中间批次只登记引用，不赋予删除操作的标志，后续批次仍需继续读取。
                cl->send_free.push_back({ .buf = op, .flags = MSGR_SENDP_REF });
            }
            // 保留 write_op 和进度，下一批从此操作继续，不能让后面的消息越过它。
            break;
        }
        // 完整消息追加回收记录前检查绝对序号不会溢出。
        assert(cl->send_free.size() < UINT64_MAX - cl->next_send_free);
        // 末批标明操作方向，解除引用时可删除入站回复对象，外发请求仍需等待对端回复。
        cl->send_free.push_back({ .buf = op, .flags = (uint32_t)((op->op_type == OSD_OP_IN ? MSGR_SENDP_IN : MSGR_SENDP_OUT) | MSGR_SENDP_REF) });
    }
    // 将写入器本轮实际产出的字节数返回给传输层。
    return wr.get_done();
}

// 取出下一条待发送操作，并按当前协商模式重置该消息的 XXH3 状态。
void osd_messenger_t::next_write_op(osd_client_t *cl)
{
    // 将最早入队的操作设为当前组包对象，允许它跨越多个发送批次。
    cl->write_op = cl->write_ops.front();
    // 当前指针已接管该操作，从尚未开始的队列中移除。
    cl->write_ops.pop_front();
    // 仅已生效的整包或载荷校验模式需要 XXH3，仍带协商标志时不匹配。
    if (cl->proto_csum_status == MSGR_CSUM_FULL || cl->proto_csum_status == MSGR_CSUM_PAYLOAD)
    {
        // 连接第一次使用协议摘要时才分配状态，之后逐消息复用。
        if (!cl->write_csum_state)
            // 分配可跨多段输入持续累计的 XXH3 状态。
            cl->write_csum_state = XXH3_createState();
        // 发送密钥材料包含完整的密钥、IV 和摘要专用秘密时采用带秘密的校验。
        if (cl->my_key.size() == AES_256_GCM_KEY_SIZE + AES_256_GCM_IV_SIZE + XXH_SECRET_DEFAULT_SIZE)
            // 跳过 AES 密钥和 IV，以尾部的 XXH3 秘密重新开始本条消息。
            XXH3_64bits_reset_withSecret(cl->write_csum_state, cl->my_key.data() + AES_256_GCM_KEY_SIZE + AES_256_GCM_IV_SIZE, XXH_SECRET_DEFAULT_SIZE);
        else
            // 没有这段派生材料时使用 XXH3 的默认初始状态。
            XXH3_64bits_reset(cl->write_csum_state);
    }
}

// 在事件循环中消费待写连接编号，给暂缓的异步发送重新分配提交机会。
void osd_messenger_t::send_replies()
{
    // 按登记顺序检查连接，索引同时标识已经处理完的队列前缀。
    for (int i = 0; i < write_ready_clients.size(); i++)
    {
        // 取出稳定的连接编号，避免持有可能因断链而失效的对象指针。
        uint64_t client_id = write_ready_clients[i];
        // 在实际发送前重新确认连接仍在消息器中。
        auto cl_it = clients.find(client_id);
        // 已销毁或已经切换到 RDMA 的连接无需再走套接字调度。
        if (cl_it != clients.end() && cl_it->second->peer_state != PEER_RDMA)
        {
            // 提交空间耗尽时，当前连接和后续连接都要留待下一轮。
            if (!ringloop->space_left())
            {
                // 只删去索引 i 之前已经检查过的条目，保留当前项的就绪标记。
                write_ready_clients.erase(write_ready_clients.begin(), write_ready_clients.begin() + i);
                return;
            }
            // 在调用发送前清除登记标记，允许需要再次延后的连接重新入队。
            cl_it->second->write_state = 0;
            // 处理该连接积压的握手输出、未完操作和新入队消息。
            try_send(cl_it->second);
        }
    }
    // 全部条目均已检查，清空本轮的连接编号列表。
    write_ready_clients.clear();
}

// 同步短写后从散布列表中扣除已被套接字接受的 n 字节，留下可直接续发的尾部。
static void eat_send_list(osd_client_t *cl, size_t n)
{
    // 统计从列表开头起已经完整发送的散布项数。
    int i = 0;
    // 逐项比较剩余已发字节数，遇到只发送一部分的片段就停止。
    while (i < cl->send_list.size() && n >= cl->send_list[i].iov_len)
    {
        // 扣除整项后，n 表示还需从后面片段跳过的字节数。
        n -= cl->send_list[i].iov_len;
        // 将这项计入稍后统一删除的前缀。
        i++;
    }
    // 有完整发出的片段时一次移除这些描述，底层缓冲仍由回收队列管理。
    if (i > 0)
        cl->send_list.erase(cl->send_list.begin(), cl->send_list.begin()+i);
    // 列表尚有剩余时，残余已发字节只可能落在新的首项内。
    if (cl->send_list.size())
    {
        // 把首项起址移到第一个尚未被套接字接受的字节。
        cl->send_list[0].iov_base = (uint8_t*)cl->send_list[0].iov_base + n;
        // 同步缩短首项长度，下一次发送只覆盖其剩余后缀。
        cl->send_list[0].iov_len -= n;
    }
}

// 消费套接字发送结果或零拷贝释放通知，分别推进发送列表、连接引用及缓冲回收。
bool osd_messenger_t::handle_send(int result, bool prev, bool more, osd_client_t *cl, uint64_t free_from, uint64_t free_to)
{
    // 仅首次结果对应本次发送描述，后续释放通知到达时可能已有新批次在途。
    if (!prev)
    {
        // 允许下一次发送重新设置消息散布列表，原数据缓冲可能仍待释放通知。
        cl->write_msg.msg_iovlen = 0;
    }
    // 还有后续通知时继续持有连接，最后一次回调才归还引用。
    if (!more)
    {
        // 与提交发送前增加的连接引用配对。
        cl->refs--;
    }
    // 等待发送结果期间连接可能已被其他路径关闭，此时只处理生命周期收尾。
    if (cl->peer_state == PEER_STOPPED)
    {
        // 所有在途操作都已归还引用时，停止中的连接可以最终销毁。
        if (cl->refs <= 0)
        {
            // 从连接表移除对象并由析构过程取消请求、释放剩余发送资源。
            destroy_client(cl);
        }
        // FIXME: Return error codes instead of true/false (?)
        // 通知同步调用方停止遍历，连接对象可能已经不存在。
        return false;
    }
    // 暂时不可写和被信号中断保留当前数据，其余负结果视为连接失败。
    if (result < 0 && result != -EAGAIN && result != -EINTR)
    {
        // this is a client socket, so don't panic. just disconnect it
        fprintf(stderr, "Client %ju socket write error: %d (%s). Disconnecting client\n", cl->client_id, -result, strerror(-result));
        // 停止该连接，由统一清理路径处理待回复请求和未发数据。
        stop_client(cl->client_id);
        return false;
    }
    // 只有非负结果才能作为发送字节数或缓冲释放通知继续处理。
    if (result >= 0)
    {
        // 已收到过首个结果时，本次通知只负责释放旧批次的缓冲引用。
        if (prev)
        {
            // Second (zero-copy release) notification
            // 按提交时捕获的绝对序号区间解除引用，避免触及更新批次的发送列表。
            cl->unref_send_free(free_from, free_to);
            // 旧批次不再重复推进发送进度或协议状态。
            return true;
        }
        // 首次结果覆盖本批全部期望字节时，所有散布描述均已消费。
        if (cl->send_list_size <= result)
        {
            // 清空散布描述供下一批重用，底层数据是否可释放还取决于 more。
            cl->send_list.clear();
            // 当前批次已没有待补发的字节。
            cl->send_list_size = 0;
        }
        // 异步发送已要求 MSG_WAITALL，非负结果仍短于整批时按连接异常处理。
        else if (!use_sync_send_recv)
        {
            fprintf(stderr, "Client %ju socket write error: expected to send "
                "%zu bytes with MSG_WAITALL but sent %u. Disconnecting client\n", cl->client_id, cl->send_list_size, result);
            // 放弃在该字节流上续发残缺消息，转入断链清理。
            stop_client(cl->client_id);
            return false;
        }
        else
        {
            // Partially sent
            // 同步短写允许续发，先从散布列表中裁掉已经接受的前缀。
            eat_send_list(cl, result);
            // 将下次需要发送的总字节数缩减为剩余长度。
            cl->send_list_size -= result;
            // 返回同步重试循环，整批发完前保留回收记录和当前协议状态。
            return true;
        }
        // 整批已送出且没有后续通知时，发送端现在就可以解除缓冲引用。
        if (!more)
        {
            // 回收队列只从无引用的连续前缀释放对象，允许不同批次乱序收到通知。
            cl->unref_send_free(free_from, free_to);
        }
        // 协商回复已送出且没有尚待组装的消息时，才让新校验模式生效。
        if ((cl->proto_csum_status & MSGR_CSUM_NEG) && !cl->write_op && !cl->write_ops.size())
        {
            // Checksums negotiated, enable
            // 保留协商选定的模式位，去掉阻止新消息使用该模式的协商标志。
            cl->proto_csum_status = cl->proto_csum_status & (~MSGR_CSUM_NEG);
        }
#ifdef WITH_RDMA
        // RDMA 连接已准备好且套接字上的操作全部排空时，才切换后续传输方式。
        if (cl->rdma_conn && !cl->write_op && !cl->write_ops.size() && cl->peer_state == PEER_RDMA_CONNECTING)
        {
            // FIXME: Ignore pings during RDMA state transition
            if (log_level > 0)
            {
                fprintf(stderr, "Successfully connected with client %ju using RDMA\n", cl->client_id);
            }
            // 新入队的消息从此由 RDMA 发送路径接管。
            cl->peer_state = PEER_RDMA;
            // Add the initial receive request
            // 为切换后的连接预先投递接收请求，准备接收对端数据。
            init_recv_rdma(cl);
        }
#endif
    }
    // 异步路径还有未组完的操作、排队操作或握手输出时，安排下一轮发送。
    if ((cl->write_op || cl->write_ops.size() || cl->hs && cl->hs->out_size()) && !use_sync_send_recv)
    {
        // 避免把同一连接重复登记到待写队列。
        if (cl->write_state == 0)
        {
            // 标记该连接正在等待事件循环处理其余输出。
            cl->write_state = CL_WRITE_READY;
            // 以连接编号交给 send_replies，届时重新检查连接和提交空间。
            write_ready_clients.push_back(cl->client_id);
        }
        // 唤醒事件循环，继续处理首个发送结果之后积压的消息。
        ringloop->wakeup();
    }
    // 连接仍可继续使用，暂时错误和等待后续通知的情况也会到达这里。
    return true;
}

// 识别按协议控制字段方式传送的非空 iov，这类片段在启用传输加密时使用 GCM。
static inline bool op_has_data_for_ssl(osd_op_t *op)
{
    // 入站操作此时发送回复，外发操作此时发送请求，两者携带控制数据的操作码不同。
    return (op->op_type == OSD_OP_IN
        // 列表、配置和描述查询的回复可携带额外的结果数据。
        ? (op->req.hdr.opcode == OSD_OP_SEC_LIST ||
        op->req.hdr.opcode == OSD_OP_SHOW_CONFIG ||
        op->req.hdr.opcode == OSD_OP_DESCRIBE)
        // 稳定化、回滚和配置请求可带参数列表，两个方向都要求实际存在散布项。
        : (op->req.hdr.opcode == OSD_OP_SEC_STABILIZE ||
        op->req.hdr.opcode == OSD_OP_SEC_ROLLBACK ||
        op->req.hdr.opcode == OSD_OP_SHOW_CONFIG)) && op->iov.count > 0;
}

// 识别读回复和写请求中的数据片段，具体加密方式留给操作及连接配置决定。
static inline bool op_has_data_for_nonssl(osd_op_t *op)
{
    // 只有发送方向确实携带数据且 iov 非空时才进入数据体输出循环。
    return (op->op_type == OSD_OP_IN
        // 普通读和副本读在响应方向返回读取到的数据。
        ? (op->req.hdr.opcode == OSD_OP_READ ||
        op->req.hdr.opcode == OSD_OP_SEC_READ)
        // 普通写、副本写和稳定写在请求方向携带待写内容。
        : (op->req.hdr.opcode == OSD_OP_WRITE ||
        op->req.hdr.opcode == OSD_OP_SEC_WRITE ||
        op->req.hdr.opcode == OSD_OP_SEC_WRITE_STABLE)) && op->iov.count > 0;
}

// 按接收端解析顺序输出一条消息，任一片段未完成时保留当前操作供下一批续写。
bool osd_messenger_t::op_write_to(osd_client_t *cl, msgr_op_writer_t & wr)
{
    // 本轮只读取连接当前选中的操作，后续排队操作不能插入消息中间。
    osd_op_t *op = cl->write_op;
    // Header
    // 入站操作发回复头，外发操作发请求头，固定 128 字节，载荷校验模式跳过头部摘要。
    if (!wr.write((op->op_type == OSD_OP_IN ? op->reply.buf : op->req.buf), OSD_PACKET_SIZE,
        WR_GCM | (cl->proto_csum_status == MSGR_CSUM_PAYLOAD ? WR_NO_CSUM : 0)))
    {
        // 包头尚未写完时不能开始追加位图或数据。
        return false;
    }
    // Bitmap
    // 回复方向使用实际返回的属性长度、位图长度或成功结果长度。
    if (op->op_type == OSD_OP_IN)
    {
        // 副本读返回额外属性时，先于读数据发送对应的位图字节。
        if (op->req.hdr.opcode == OSD_OP_SEC_READ && op->reply.sec_rw.attr_len > 0)
        {
            // 按回复声明的 attr_len 输出属性，空间不足时从此片段续写。
            if (!wr.write((uint8_t*)op->bitmap, op->reply.sec_rw.attr_len, WR_GCM))
                return false;
        }
        // 批量读取副本位图时，仅正返回值表示有结果缓冲可发送。
        else if (op->req.hdr.opcode == OSD_OP_SEC_READ_BMP && op->reply.hdr.retval > 0)
        {
            // 此操作的 retval 直接给出结果缓冲字节数，按控制字段方式输出。
            if (!wr.write((uint8_t*)op->buf, (size_t)op->reply.hdr.retval, WR_GCM))
                return false;
        }
        // 普通读回复可能在数据前携带独立的位图或链信息。
        else if (op->req.hdr.opcode == OSD_OP_READ && op->reply.rw.bitmap_len > 0)
        {
            // 只发送回复头声明的 bitmap_len 字节，未完成时暂停后续数据输出。
            if (!wr.write((uint8_t*)op->bitmap, op->reply.rw.bitmap_len, WR_GCM))
                return false;
        }
    }
    // 本端发起请求时，附加字段的长度取自请求头。
    else if (op->op_type == OSD_OP_OUT)
    {
        // 副本写和稳定写在属性长度非零时，需要先传递对应位图。
        if ((op->req.hdr.opcode == OSD_OP_SEC_WRITE || op->req.hdr.opcode == OSD_OP_SEC_WRITE_STABLE) &&
            op->req.sec_rw.attr_len > 0)
        {
            // 按请求中的属性字节数输出位图，随后才是副本写数据。
            if (!wr.write((uint8_t*)op->bitmap, op->req.sec_rw.attr_len, WR_GCM))
                return false;
        }
        // 批量位图查询有非空请求体时，发送待查询对象的描述缓冲。
        else if (op->req.hdr.opcode == OSD_OP_SEC_READ_BMP && op->req.sec_read_bmp.len > 0)
        {
            // sec_read_bmp.len 指定请求缓冲的字节长度，不能改用回复的 retval。
            if (!wr.write((uint8_t*)op->buf, (size_t)op->req.sec_read_bmp.len, WR_GCM))
                return false;
        }
    }
    // Operation data
    // 控制类请求参数和查询结果按与包头相同的传输加密规则输出。
    if (op_has_data_for_ssl(op))
    {
        // 依次遍历控制数据的散布项，重入时由写入器跳过已经消费的前缀。
        for (int i = 0; i < cl->write_op->iov.count; i++)
        {
            // 引用原始散布项，保留调用方提供的数据顺序和字节边界。
            auto & iov = cl->write_op->iov.buf[i];
            // 将本项标为 GCM 片段，未写完则保留当前消息并停止本批组包。
            if (!wr.write((uint8_t*)iov.iov_base, iov.iov_len, WR_GCM))
                return false;
        }
    }
    // 读回复或写请求的数据体采用独立的卷加密和传输加密选择规则。
    else if (op_has_data_for_nonssl(op))
    {
        // 按原始顺序逐项输出读写数据，允许一条操作跨越多个发送批次。
        for (int i = 0; i < cl->write_op->iov.count; i++)
        {
            // 当前散布项的起址和长度界定此次交给写入器的数据。
            auto & iov = cl->write_op->iov.buf[i];
            // 有卷加密信息时设置 XTS，协商为 GCM 时另设传输标志，写入器优先匹配 XTS。
            if (!wr.write((uint8_t*)iov.iov_base, iov.iov_len, (op->enc ? WR_XTS : 0) | (cl->proto_csum_status == MSGR_CSUM_GCM ? WR_GCM : 0)))
                return false;
        }
    }
    // FULL 总是附加摘要，PAYLOAD 仅在已经消费的字节超过固定包头时附加。
    if (cl->proto_csum_status == MSGR_CSUM_FULL ||
        cl->proto_csum_status == MSGR_CSUM_PAYLOAD && cl->write_op_pos > OSD_PACKET_SIZE)
    {
        // 把当前消息累计的 64 位摘要存回操作对象，保证散布引用有稳定的存储位置。
        cl->write_op->csum = XXH3_64bits_digest(cl->write_csum_state);
        // 追加 8 字节摘要并禁止将其再次计入自身，启用 GCM 时仍对该字段加密。
        if (!wr.write((uint8_t*)&cl->write_op->csum, 8, WR_GCM|WR_NO_CSUM))
            return false;
    }
    // 让写入器补齐认证标签等尾部，跨缓冲未写完时仍保留当前操作。
    if (!wr.finish())
        return false;
    // 全部协议字段和尾部均已生成，此操作的 XTS 上下文可以归还或释放。
    op_encrypt_free(cl);
    // 解除当前组包对象，外层随后登记末批回收记录并可取下一条操作。
    cl->write_op = NULL;
    // 下一条消息从包头首字节开始，不能继承前一条的续写位置。
    cl->write_op_pos = 0;
    // 返回真只表示整条消息已完成组包，传输完成和对端回复由后续路径分别处理。
    return true;
}
