// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#undef NDEBUG
#include <assert.h>
#include <stdexcept>
#include "cluster_client_impl.h"
#include "str_util.h"

// 最后一个共享引用消失时，统一释放缓存条目持有的加密参数内存。
inode_cache_t::~inode_cache_t()
{
    // 无加密层或材料尚未就绪的条目可能从未分配这块内存。
    if (key_data)
    {
        // 密钥字节、分层指针和操作描述共用一个分配块，只释放首地址。
        free(key_data);
        // 块内的操作描述也随之失效，两个入口一并清空。
        key_data = NULL;
        op_enc = NULL;
    }
}

// 从客户端配置提取访问 Vault 的连接参数、请求期限及失败重试窗口。
void cluster_client_t::vault_parse_config()
{
    // 外部材料请求以此地址为起点，空地址会使相应 inode 检查失败。
    vault_url = config["vault_url"].string_value();
    // 优先读取专供 Vault 客户端认证使用的证书配置。
    vault_client_cert = config["vault_client_cert"].string_value();
    // 未单独指定证书时复用客户端通用证书。
    if (vault_client_cert.empty())
        vault_client_cert = config["cert"].string_value();
    // 单独解析 Vault 客户端私钥，允许它与通用连接使用不同配置。
    vault_client_key = config["vault_client_key"].string_value();
    // 私钥配置为空时回退到通用 pkey，独立于证书的回退判断。
    if (vault_client_key.empty())
        vault_client_key = config["pkey"].string_value();
    // 将服务端证书校验所用的 CA 配置传给后续 HTTP 上下文。
    vault_ca = config["vault_ca"].string_value();
    // 默认从该 API 路径读取外部材料，加载时再拼接具体标识。
    vault_secret_api_path = "/v1/secret/";
    // 只有字符串配置才覆盖默认路径，显式空字符串也会被接受。
    if (config["vault_secret_api_path"].is_string())
        vault_secret_api_path = config["vault_secret_api_path"].string_value();
    // 登录与读取请求共用以毫秒计的 HTTP 超时。
    vault_timeout_ms = config["vault_timeout_ms"].uint64_value();
    // 未设置或为零时采用 5000 毫秒，避免将零直接交给请求层。
    if (!vault_timeout_ms)
        vault_timeout_ms = 5000;
    // 按秒控制失败结果的复用时间，减少连续请求重复访问外部服务。
    vault_error_timeout_sec = config["vault_error_timeout_sec"].uint64_value();
    // 零值回退到 60 秒，后续查缓存时再判断是否已到重试时间。
    if (!vault_error_timeout_sec)
        vault_error_timeout_sec = 60;
    // 令牌租期按秒计算，预留一段提前重新登录的时间。
    vault_refresh_leeway_sec = config["vault_refresh_leeway_sec"].uint64_value();
    // 未指定提前量时取 60 秒，短租期另由令牌检查逻辑折算。
    if (!vault_refresh_leeway_sec)
        vault_refresh_leeway_sec = 60;
}

// FIXME: Rework client API by adding open/close and cache inode information in the "FD" (maybe)
// inode 更新和删除都可能改变后代的快照链，因此共用同一次依赖失效流程。
void cluster_client_t::on_change_inode_hook(uint64_t inode, bool removed)
{
    // 从发生变化的 inode 本身开始，随后追加依赖它的缓存条目。
    std::vector<inode_t> children = { inode };
    // 每轮重新读取队列长度，使刚找到的后代也能继续展开依赖。
    for (size_t i = 0; i < children.size(); i++)
    {
        // 反向索引按祖先和后代排序，从当前祖先的最小后代编号开始查。
        auto it = inode_cache_children.lower_bound(std::make_pair(children[i], (inode_t)0));
        // 只取第一项等于当前祖先的连续记录，遇到下一个祖先即停止。
        while (it != inode_cache_children.end() && it->first == children[i])
        {
            // 先收集后代编号，避免边遍历边删除使后续依赖无法查到。
            children.push_back(it->second);
            // 沿有序索引继续寻找依赖同一祖先的其他条目。
            it++;
        }
    }
    // 依赖展开结束后，再逐个清理受影响的缓存和反向索引。
    for (auto & inode: children)
    {
        // 同一后代可能经不同祖先重复出现，删除前重新查主表。
        auto it = inode_cache.find(inode);
        // 已移除的键直接略过，此处只检查键存在，未另判缓存指针是否为空。
        if (it != inode_cache.end())
        {
            // 临时持有旧条目，以便根据建缓存时记录的祖先集合解除关联。
            auto icache = it->second;
            // 所有祖先都登记过反向依赖，包括不在本池读取链中的祖先。
            for (auto & parent: icache->all_parents)
            {
                // 只删除指向当前后代的关系，保留同一祖先的其他使用者。
                inode_cache_children.erase(std::make_pair(parent, inode));
            }
            // 新请求将重新解析属性，已持有共享引用的在途操作仍可使用旧条目。
            inode_cache.erase(it);
        }
    }
}

// 为读写检查取得 inode 属性、快照依赖和分层加密参数，必要时返回等待或失败状态。
std::shared_ptr<inode_cache_t> cluster_client_t::inode_cache_get(inode_t ino)
{
    // 以包含池号的 inode 为键，区分不同池中编号相同的镜像。
    auto icache_it = inode_cache.find(ino);
    // 已登记的空指针也属于命中，表示此前未找到可用配置。
    if (icache_it != inode_cache.end())
    {
        // 只有带非零错误码和截止秒的有效条目，才需要判断失败缓存是否过期。
        if (icache_it->second &&
            icache_it->second->err_code &&
            icache_it->second->err_timeout.tv_sec)
        {
            timespec tv = {};
            // 与加载结果记录时间使用同一实时时钟。
            clock_gettime(CLOCK_REALTIME, &tv);
            // 截止秒之前复用原错误，到达该秒就允许重新构造缓存。
            if (icache_it->second->err_timeout.tv_sec > tv.tv_sec)
                return icache_it->second;
        }
        else
            // 正常条目、空条目和无期限的等待状态都由显式失效触发重查。
            return icache_it->second;
    }
    // Fill inode cache
    // 未命中或限时错误已过期，从集群状态重新读取本层属性。
    auto ino_it = st_cli->inode_config.find(ino);
    // 缺少 inode 配置时无法推导只读属性、父链和外部材料引用。
    if (ino_it == st_cli->inode_config.end())
    {
        // 保存空结果，调用方通过空指针识别没有可用属性条目。
        inode_cache[ino] = NULL;
        return NULL;
    }
    // 池配置决定同池链的位图布局和每一位覆盖的字节数。
    auto pool_it = st_cli->pool_config.find(INODE_POOL(ino));
    // 即使 inode 已出现，所属池配置缺失时也不能建立完整条目。
    if (pool_it == st_cli->pool_config.end())
    {
        // 同样缓存缺失结果，池配置变更钩子会清空缓存。
        inode_cache[ino] = NULL;
        return NULL;
    }
    // 保留起始层的配置引用，后面查祖先时会复用查找迭代器。
    auto & inode_cfg = ino_it->second;
    // 分层参数按起始 inode 所在池的块大小和粒度解释。
    auto & pool_cfg = pool_it->second;
    // 独立构造新条目，旧请求可以继续持有上一份共享对象。
    std::shared_ptr<inode_cache_t> icache = std::make_shared<inode_cache_t>();
    // 写删权限检查使用目标层自身的只读标志。
    icache->readonly = inode_cfg.readonly;
    // 链下标零固定指向本层，后续同池祖先按上溯顺序追加。
    icache->chain.push_back(ino);
    // 临时保存同池父层配置，下标比包含本层的 chain 少一位。
    std::vector<inode_config_t*> chain_cfg;
    // FIXME: Allow unencrypted read & write when all chain is encrypted with the same key
    // 先计入本层的非空引用，后续按有材料的层数分配实际字节区。
    int enc_key_count = !inode_cfg.enc_key.empty() ? 1 : 0;
    // 没有父层时链只含自身，无需建立祖先访问记录。
    if (inode_cfg.parent_id)
    {
        // Check for loops and cache the chain
        // 已访问集合跨池生效，避免沿环形快照关系无限上溯。
        robin_hood::unordered_flat_set<inode_t> seen;
        // 起始 inode 也算已访问，可识别直接或间接指回自身的父链。
        seen.insert(ino);
        // 从直接父层开始，零号父层表示已经到达链尾。
        uint64_t parent_id = inode_cfg.parent_id;
        // 每轮检查一层，直到无父层、缺配置或再次遇到已访问的 inode。
        while (parent_id)
        {
            // 再次遇到同一编号说明父链有环，不能继续追加相同层。
            if (seen.find(parent_id) != seen.end())
            {
                // 记录环供读路径返回参数错误，保留此前已解析的属性。
                icache->has_parent_loop = true;
                break;
            }
            // 在继续上溯前登记当前层，供下一轮检测重复。
            seen.insert(parent_id);
            // 即使跨池或暂缺配置，也要记下这层以便将来变更时失效。
            icache->all_parents.push_back(parent_id);
            // 查父层配置，后续既要检查材料引用，也要找它的父层。
            ino_it = st_cli->inode_config.find(parent_id);
            // 始终与起始 inode 的池比较，决定该层是否进入本池参数链。
            if (INODE_POOL(parent_id) == INODE_POOL(ino))
            {
                // 同池层按出现顺序占据一个槽，配置缺失也保留编号。
                icache->chain.push_back(parent_id);
                // 找不到配置时用空槽维持层号与后续指针表的一一对应。
                if (ino_it == st_cli->inode_config.end())
                    chain_cfg.push_back(NULL);
                else
                {
                    // 保存父层配置供两次遍历复用，避免按层重复查询。
                    chain_cfg.push_back(&ino_it->second);
                    // 只有非空引用才需要预留一份实际材料，明文层只占指针槽。
                    if (!ino_it->second.enc_key.empty())
                        enc_key_count++;
                }
            }
            // 只记录首个异池祖先，普通跨池续读从它重新选择池布局。
            else if (!icache->other_pool_parent_id)
                icache->other_pool_parent_id = parent_id;
            // 缺配置时已记下当前依赖，但无法再取得更高一层的编号。
            if (ino_it == st_cli->inode_config.end())
                break;
            // 跨池后仍继续上溯，以覆盖更远祖先的变更和循环依赖。
            parent_id = ino_it->second.parent_id;
        }
    }
    // Check external keys and wait for loading, if required
    // 本层及同池祖先均无材料引用时，跳过外部加载和参数分配。
    if (enc_key_count)
    {
        // 按本层、同池父层的顺序逐一检查，遇到等待项仍继续检查后续层。
        for (size_t i = 0; i <= chain_cfg.size(); i++)
        {
            // 下标零取起始配置，其余下标向前偏移一位访问父层配置。
            inode_config_t *cfg = !i ? &inode_cfg : chain_cfg[i-1];
            // 只对明确带 Vault 前缀的非空配置发起外部加载。
            if (cfg && cfg->enc_key.substr(0, strlen(VAULT_KEY_PREFIX)) == VAULT_KEY_PREFIX)
            {
                // 同一引用在不同 inode 间共享状态，首次查找会建立默认记录。
                auto & ik = vault_keys[cfg->enc_key];
                // 上次读取失败时先检查冷却期，避免每笔 I/O 都重复请求。
                if (ik.key_state == VAULT_KEY_ERROR)
                {
                    timespec tv = {};
                    // 读取当前秒数，与外部请求结束时保存的时间比较。
                    clock_gettime(CLOCK_REALTIME, &tv);
                    // 达到上次加载时间加失败窗口后，本次查找即可重新排队。
                    if (ik.load_time.tv_sec + vault_error_timeout_sec <= tv.tv_sec)
                        // 恢复到尚未加载状态，让下面的首次加载分支接手。
                        ik.key_state = VAULT_KEY_NOT_LOADED;
                }
                // 地址缺失或失败仍在有效期内时，本轮不能取得该层材料。
                if (vault_url.empty() || ik.key_state == VAULT_KEY_ERROR)
                {
                    // 缓存使用正错误码，读写检查会转换为负 EPERM 通知调用方。
                    icache->err_code = EPERM;
                    // 优先从实际加载完成的时刻计算失败窗口。
                    icache->err_timeout = ik.load_time;
                    // 未配置地址或没有加载时间时，改用本次发现失败的时刻。
                    if (vault_url.empty() || !icache->err_timeout.tv_sec)
                        clock_gettime(CLOCK_REALTIME, &icache->err_timeout);
                    // 保存可重新检查的绝对秒数，后续命中时无需重复计算。
                    icache->err_timeout.tv_sec += vault_error_timeout_sec;
                    // 任一层材料不可用都不能在本轮生成不完整的参数链。
                    enc_key_count = 0;
                }
                // 尚未请求过的引用由当前查找负责启动加载。
                else if (ik.key_state == VAULT_KEY_NOT_LOADED)
                {
                    // 先标记加载中，其他层或请求遇到同一引用时就不会重复排队。
                    ik.key_state = VAULT_KEY_LOADING;
                    // 将完整引用放入共享队列，实际请求路径由加载器拼接。
                    vault_key_load_queue.push_back(cfg->enc_key);
                    // 尝试推进串行加载，已有请求在途时由其回调继续取队。
                    vault_load_keys();
                    // 让读写检查暂存当前操作，等外部加载队列排空后重新检查。
                    icache->err_code = EAGAIN;
                    // 先不分配分层参数，恢复执行时再用完整材料构造。
                    enc_key_count = 0;
                }
                // 相同引用已有请求在途，当前操作共享其完成通知。
                else if (ik.key_state == VAULT_KEY_LOADING)
                {
                    // 保留等待状态并阻止本轮构造，无需再次提交外部请求。
                    icache->err_code = EAGAIN;
                    enc_key_count = 0;
                }
                else
                {
                    // 排除失败、未加载和加载中后，剩余状态必须已有可用材料。
                    assert(ik.key_state == VAULT_KEY_LOADED);
                }
            }
        }
    }
    // Generate encryption key chain, if applicable
    // 只有仍有加密层且前面的检查没有取消构造时，才分配整条链的参数。
    if (enc_key_count)
    {
        // 一次分配实际材料区、每层一个指针的索引区及操作描述，统一随条目释放。
        uint8_t *key_data = (uint8_t*)malloc_or_die(
            AES_256_XTS_KEY_SIZE * enc_key_count +
            sizeof(uint8_t*) * icache->chain.size() +
            sizeof(osd_op_enc_t)
        );
        // 指针表紧跟按加密层数计算的字节区，明文层同样占一个表项。
        uint8_t **keys = (uint8_t**)(key_data + AES_256_XTS_KEY_SIZE * enc_key_count);
        // 将操作描述放在整张指针表之后，避免另建独立生命周期。
        osd_op_enc_t *enc = (osd_op_enc_t*)((uint8_t*)keys + sizeof(uint8_t*)*icache->chain.size());
        // 以字节记录实际材料区的下一处空位，空槽不会推进这个位置。
        size_t key_pos = 0;
        // 再按相同层序填表，保证读取时的层编号能直接定位对应表项。
        for (size_t i = 0; i <= chain_cfg.size(); i++)
        {
            // 本层使用原配置，父层沿用上溯时保存的配置或空占位。
            inode_config_t *cfg = !i ? &inode_cfg : chain_cfg[i-1];
            // 只有存在配置且指定材料的层才消耗固定长度的存储。
            if (cfg && !cfg->enc_key.empty())
            {
                // 外部引用取已加载结果，内联配置直接使用本层的十六进制内容。
                const auto & key = cfg->enc_key.substr(0, strlen(VAULT_KEY_PREFIX)) == VAULT_KEY_PREFIX
                    ? vault_keys.at(cfg->enc_key).key
                    : cfg->enc_key;
                // 核对预先统计的层数仍足以容纳当前层。
                assert(key_pos < AES_256_XTS_KEY_SIZE * enc_key_count);
                // 每字节对应两个十六进制字符，长度必须匹配固定规格。
                assert(key.size() == 2*AES_256_XTS_KEY_SIZE);
                // 让当前层的表项指向实际字节区中的专属位置。
                keys[i] = key_data + key_pos;
                // 将已校验格式的配置转换为消息层使用的固定长度字节序列。
                fromhexstr(key, AES_256_XTS_KEY_SIZE, key_data + key_pos);
                // 仅在实际写入一层后推进字节位置，供下一加密层使用。
                key_pos += AES_256_XTS_KEY_SIZE;
            }
            else
                // 明文层或缺配置的父层保留空表项，不改变后续层编号。
                keys[i] = NULL;
        }
        // 将按层索引的指针表交给读写操作的加密描述。
        enc->key_chain = keys;
        // 链长包含本层和所有同池槽位，不能只取有材料的层数。
        enc->chain_size = icache->chain.size();
        // 普通位图每个粒度占一位，其字节长度就是后续读取层信息的起点。
        enc->read_chain_bitmap_pos = pool_cfg.data_block_size/pool_cfg.bitmap_granularity/8;
        // 保存位图每位覆盖的字节数，供消息层按数据位置查找所属层。
        enc->bitmap_granularity = pool_cfg.bitmap_granularity;
        // 缓存持有分配块首地址，析构时据此一次释放。
        icache->key_data = key_data;
        // 暴露块内描述，读写请求通过共享所有权保持其有效。
        icache->op_enc = enc;
    }
    // 正常、等待和限时失败条目都进入主表，后续请求据其状态决定去向。
    inode_cache[ino] = icache;
    // 为走到的每一层祖先登记依赖，异池祖先变化也会影响续读路径。
    for (auto & parent: icache->all_parents)
    {
        // 以祖先在前、当前 inode 在后的有序键支持按祖先批量查找。
        inode_cache_children.insert(std::make_pair(parent, ino));
    }
    // 调用方取得共享引用，可在检查权限和准备读写时继续使用该条目。
    return icache;
}

// 接收一次 Vault 读取结果，更新共享加载状态并在队列排空后恢复等待操作。
void cluster_client_t::vault_parse_secret(const std::string & key_id, const std::string & err, json11::Json data, int http_status)
{
    // 当前外部请求已结束，允许后面继续发起下一次加载。
    vault_loading = false;
    // 按发起请求时捕获的完整标识找到所有使用者共享的记录。
    auto & k = vault_keys[key_id];
    // 记录应答处理时刻，读取失败后从这里计算可重试时间。
    clock_gettime(CLOCK_REALTIME, &k.load_time);
    // HTTP 或响应解析已报告错误时，不再把响应内容当作有效材料。
    if (err != "")
    {
        // 让重新检查该引用的操作在失败窗口内看到访问失败。
        k.key_state = VAULT_KEY_ERROR;
        // 只有认证或授权被拒的错误应答才在此撤销本地令牌。
        if (http_status == 401 || http_status == 403)
        {
            // The token was rejected (revoked or expired earlier than our local estimate).
            // Drop it so the next retry logs in again instead of reusing a stale token.
            // 同时清除令牌内容和租期记录，使后续令牌检查重新走登录流程。
            vault_token.clear();
            vault_token_expire = {};
        }
        fprintf(stderr, "Vault %s%s%s request failed: %s\n", vault_url.c_str(),
            vault_secret_api_path.c_str(), key_id.c_str()+strlen(VAULT_KEY_PREFIX), err.c_str());
    }
    else
    {
        // 从成功响应的 data.key 读取预期的十六进制字符串。
        auto hexkey = data["data"]["key"].string_value();
        // 空值、非十六进制字符或长度不符都不能进入可用状态。
        if (hexkey.empty() || !ishexstr(hexkey) || hexkey.size() != 2*AES_256_XTS_KEY_SIZE)
        {
            // 响应格式错误同样进入失败缓存，等待后续到期重查。
            k.key_state = VAULT_KEY_ERROR;
            fprintf(stderr, "Vault /v1/secret/%s request failed: 'key' is empty or has invalid format\n", key_id.c_str());
        }
        else
        {
            // 校验通过后标记已加载，并保存内容供重建 inode 条目时使用。
            k.key_state = VAULT_KEY_LOADED;
            k.key = hexkey;
        }
    }
    // 等整批外部引用都有结果后再恢复操作，避免只加载了部分父层就执行。
    if (vault_key_load_queue.empty())
    {
        // 移出当前等待批次，使重新执行中产生的新等待能够另行入队。
        auto ops = std::move(key_wait_ops);
        // 先逐个清除等待操作对应的旧缓存，避免重查时仍命中 EAGAIN。
        for (cluster_op_t *op: ops)
            inode_cache.erase(op->inode);
        // 按原排队顺序恢复，包括停在早先写请求之后的同步操作。
        for (cluster_op_t *op: ops)
            // 重新走权限和材料检查，可能正常提交、失败回调或再次等待。
            execute_internal(op);
    }
    else
        // 还有引用待取时继续串行加载，本次成功或失败都不单独唤醒等待者。
        vault_load_keys();
}
