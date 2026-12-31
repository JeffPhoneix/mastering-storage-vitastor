// AntiEtcd authentication filter for Vitastor
// (c) Vitaliy Filippov, 2026
// License: Mozilla Public License 2.0 or Vitastor Network Public License 1.1

// Permissions are based on:
// 1. Users.
//    Stored in /vitastor/config/user/<username>.
//    Has 1 property:
//    - groups, a list of group names the user is included in.
// 2. Images.
//    Stored in /vitastor/config/inode/<pool>/<inode>. Has the following properties:
//    - owner (user name)
//    - owner_group (group name)
//    - reader_group
// 3. Certificates.
//    - osd_ca identifies OSDs.
//    - admin_ca (optional) identifies administrators.
//    - mon_ca (optional) identifies monitors.

// 用 Node 的 X.509 证书对象读取签发者信息，并用各角色 CA 的公钥验签。
const { X509Certificate } = require('node:crypto');

// 键名相对于集群前缀，列入表中即可读取和一般比较，值为真才授予静态写权限。
const static_perms = {
    // 用户记录没有可识别的角色时，回退到空权限表。
    invalid: {
        // 不开放任何单独的元数据键。
        keys: {},
        // 也不允许按目录前缀访问。
        prefixes: {},
    },
    // OSD 读取布局配置，并上报自己的运行状态及 PG 信息。
    osd: {
        // OSD 可读取 PG 分配结果，不能直接改写该配置。
        keys: { '/pg/config': false },
        // 配置目录只读，OSD 目录及列出的 PG 状态、历史和统计目录可写。
        prefixes: { '/config/': false, '/osd/': true, '/pg/state/': true, '/pg/history/': true, '/pgstats/': true },
    },
    // 监视器根据集群状态维护 PG 布局、选主信息和汇总统计。
    mon: {
        // 单独允许发布两种 PG 配置键、全局统计和最近一次干净的 PG 布局。
        keys: { '/pg/config': true, '/config/pgs': true, '/stats': true, '/history/last_clean_pgs': true },
        // 按目录划分监视器消费的原始状态和可以发布的计算结果。
        prefixes: {
            // 常规配置和 OSD 上报只读，监视器自身记录及 PG 历史可写。
            '/config/': false, '/osd/': false, '/mon/': true, '/pg/history/': true,
            // 允许更新新旧 PG 统计目录及镜像、存储池的汇总统计。
            '/pg/stats/': true, '/pgstats/': true, '/inode/stats/': true, '/pool/stats/': true,
            // PG 当前状态由 OSD 上报，监视器只读取。
            '/pg/state/': false,
        },
    },
    // 管理员也按明确列出的键和目录授权。
    admin: {
        // 单独开放 PG 配置、全局统计和最近干净布局的写入。
        keys: { '/pg/config': true, '/stats': true, '/history/last_clean_pgs': true },
        // 更具体的可写目录可与覆盖范围更大的只读目录同时存在。
        prefixes: {
            // 管理员可以修改配置、OSD 记录、镜像索引和 PG 历史。
            '/config/': true, '/osd/': true, '/index/': true, '/pg/history/': true,
            // 这些目录本身只授予读取和比较权限。
            '/mon/': false, '/pg/': false, '/pgstats/': false, '/inode/stats/': false, '/pool/stats/': false,
        },
    },
    // 普通客户端先获得定位数据所需的只读信息，镜像权限另按用户和组判断。
    client: {
        // 客户端需要全局参数、节点拓扑、池定义和 PG 分配结果。
        keys: { '/config/global': false, '/config/node_placement': false, '/config/pools': false, '/pg/config': false },
        // OSD、PG 状态和池内最大编号可读，更新最大编号另走事务检查。
        prefixes: { '/osd/state/': false, '/pg/state/': false, '/index/maxid/': false },
    },
};

// 独立 API 按角色和接口名授权，不使用元数据键的前缀规则。
const api_perms = {
    // OSD 可申请、撤销和续租在线记录所需的租约，也可查询服务状态。
    osd: { lease_grant: true, lease_revoke: true, lease_keepalive: true, maintenance_status: true },
    // 监视器可维护自身租约并查询服务状态。
    mon: { lease_grant: true, lease_revoke: true, lease_keepalive: true, maintenance_status: true },
    // 管理员在这组接口中只获准查询服务状态。
    admin: { maintenance_status: true },
    // 普通客户端同样没有租约管理权限。
    client: { maintenance_status: true },
};

// 为 AntiEtcd 提供连接角色识别、事务预检以及查询和订阅结果过滤。
class VitastorAuthFilter
{
    // 将权限判断绑定到当前 AntiEtcd 实例使用的配置和状态树。
    constructor(antietcd)
    {
        // 初始化证书时直接读取适配器传入的服务端和各角色 CA 配置。
        this.cfg = antietcd.cfg;
        // 保留实例以便扩充 TLS 信任列表并查阅当前元数据。
        this.antietcd = antietcd;
        // 收到完整键名后，按这个集群前缀截取权限表使用的相对路径。
        this.prefix = this.cfg.vitastor_prefix || '/vitastor';
        // 预先拆出状态树的路径分量，保留开头斜杠产生的空分量。
        this.prefix_parts = this.prefix.split('/');
    }

    // 异步加载角色 CA，全部已配置的证书加入信任列表后才完成初始化。
    async init()
    {
        // 服务端证书和密钥、客户端 CA、OSD CA 及客户端证书认证均为必需项。
        if (!this.cfg.cert || !this.cfg.key || !this.cfg.ca || !this.cfg.osd_ca || !this.cfg.client_cert_auth)
        {
            // 必需项缺失时直接拒绝初始化，避免继续建立不完整的角色映射。
            throw new Error('Authenticated Vitastor setups require enabled client_cert_auth, cert, key'+
                ' and separate ca (client CA), osd_ca and optionally admin_ca and mon_ca');
        }
        // 等待 AntiEtcd 读取 OSD CA，读取失败会中止后续证书加载。
        this.osd_ca = await this.antietcd.readPEM(this.cfg.osd_ca);
        // 缓存 OSD CA 的主体和公钥，供每次连接识别签发者。
        this.osd_ca_obj = new X509Certificate(this.osd_ca);
        // 将 OSD CA 的 PEM 加入服务端 TLS 信任列表。
        this.antietcd.tls.ca.push(this.osd_ca);
        // 仅在另配监视器 CA 时启用对应的证书角色识别。
        if (this.cfg.mon_ca)
        {
            // 等待读取监视器 CA，异常由初始化调用方接收。
            this.mon_ca = await this.antietcd.readPEM(this.cfg.mon_ca);
            // 保存监视器证书验签所需的 CA 对象。
            this.mon_ca_obj = new X509Certificate(this.mon_ca);
            // 让服务端也信任由该 CA 签发的监视器证书。
            this.antietcd.tls.ca.push(this.mon_ca);
        }
        // 管理员 CA 可省略，省略时不会通过该 CA 赋予管理员角色。
        if (this.cfg.admin_ca)
        {
            // 等待读取管理员 CA，此前加入的 CA 不在这里回滚。
            this.admin_ca = await this.antietcd.readPEM(this.cfg.admin_ca);
            // 缓存管理员 CA 的验签信息。
            this.admin_ca_obj = new X509Certificate(this.admin_ca);
            // 将最后一项可选 CA 加入当前实例的 TLS 信任列表。
            this.antietcd.tls.ca.push(this.admin_ca);
        }
    }

    // 根据对端证书为连接上下文设置首个匹配的特殊角色。
    init_context(context, socket)
    {
        // 从 TLS 套接字取得对端证书，后续判断直接使用其签发者和签名。
        let cert = socket.getPeerX509Certificate();
        // 优先核对 OSD CA 的主体名称，再用其公钥验证证书签名。
        if (cert.issuer == this.osd_ca_obj.subject && cert.verify(this.osd_ca_obj.publicKey))
        {
            // 后续请求可直接使用 OSD 静态权限，无需查用户记录。
            context.user_type = 'osd';
        }
        // 未匹配 OSD 时，才尝试已配置的监视器 CA。
        else if (this.mon_ca_obj && cert.issuer == this.mon_ca_obj.subject && cert.verify(this.mon_ca_obj.publicKey))
        {
            // 将连接标为监视器，供事务和独立 API 共用。
            context.user_type = 'mon';
        }
        // 最后核对管理员 CA，全部未命中时保留上下文原有身份信息。
        else if (this.admin_ca_obj && cert.issuer == this.admin_ca_obj.subject && cert.verify(this.admin_ca_obj.publicKey))
        {
            // 后续键权限检查按管理员表执行。
            context.user_type = 'admin';
        }
    }

    // 沿内存状态树定位完整路径，按需返回原节点或解码后的值。
    _get(path, decode)
    {
        // 从本实例当前持有的元数据根节点开始，不另发远程查询。
        let cur = this.antietcd.etctree.state;
        // 内部拼好的路径数组可直接使用，事务中的完整键名需按斜杠拆分。
        path = path instanceof Array ? path : path.split('/');
        // 每轮消耗一个路径分量，当前位置随之下移一级。
        for (const p of path)
        {
            // 路径尚未走完就遇到无子节点的记录，目标键不存在。
            if (!cur.children)
            {
                return null;
            }
            // 只进入本轮指定的子节点，避免把父目录的值当作目标值。
            cur = cur.children[p];
            // 子节点表中缺少该分量时，以空结果结束查找。
            if (!cur)
            {
                return null;
            }
        }
        // 用户、池和镜像权限检查只需要节点中的业务值。
        if (decode)
        {
            // 一并传入路径，方便定位内容无法解析的元数据。
            return this._decode(path, cur.value);
        }
        // 比较修改修订号时需要保留节点上的版本信息。
        return cur;
    }

    // 将元数据值解析为 JSON，解析异常时保留原始值供调用方判别。
    _decode(path, cur)
    {
        // 缺值或空字符串统一视作没有可解码的内容。
        if (!cur)
        {
            return null;
        }
        // 只有非空内容才进入 JSON 解析路径。
        if (cur)
        {
            try
            {
                // 解析成功后用业务对象或标量替换局部变量中的原始文本。
                cur = JSON.parse(cur);
            }
            // 解析失败只记录告警，赋值没有完成，原值仍可返回。
            catch (e)
            {
                console.warn('Invalid JSON in '+(path instanceof Array ? path.join('/') : path)+': '+e);
            }
        }
        // 调用方仍需检查返回值是否具备所需的字段和类型。
        return cur;
    }

    // 判断用户是否属于目标存储池指定的镜像创建组。
    _can_create_in_pool(pool_id, userInfo)
    {
        // 各池的创建组集中保存在当前集群的池配置对象中。
        const pool_cfg = this._get([ ...this.prefix_parts, 'config', 'pools' ], true);
        // 要求池表为非数组对象、池号存在且创建组命中用户的组成员表。
        return !!(pool_cfg && pool_cfg instanceof Object && !(pool_cfg instanceof Array) &&
            pool_cfg[pool_id] && pool_cfg[pool_id].creator_group && userInfo.groups &&
            userInfo.groups[pool_cfg[pool_id].creator_group]);
    }

    // userInfo: { name: string, perms: static_perms[type], groups: { [string]: true } }
    // 预检单个事务比较项，并把成功分支可使用的写入依据记到 checked。
    _check_compare(check, userInfo, checked)
    {
        // 先按完整键名检查所属集群，再匹配相对路径规则。
        let key = String(check.key);
        // 键名开头与配置前缀不符时拒绝比较。
        if (key.substr(0, this.prefix.length) !== this.prefix)
        {
            return false;
        }
        // 保留目录前的斜杠，使相对键与静态权限表一致。
        key = key.substr(this.prefix.length);
        // 客户端比较池内最大镜像编号时，先走专门检查，不能仅凭只读前缀放行。
        if (userInfo.type == 'client' && key.substr(0, 13) == '/index/maxid/')
        {
            // Explicit maxid handling for clients: the static prefix is read-only,
            // while compare+put must check creator_group and the CAS baseline
            // 最大编号按池独立维护，目录后的部分就是池标识。
            const pool_id = key.substr(13);
            // 不属于该池创建组的客户端不能通过比较申请新编号。
            if (!this._can_create_in_pool(pool_id, userInfo))
            {
                return false;
            }
            // 用数值池号区分各池的编号标记，后缀记录允许递增的旧值。
            const mark = 'I'+parseInt(pool_id)+'_';
            // VERSION 参数为零时按首次分配处理，实际比较留给事务执行方。
            if (check.target == 'VERSION' && check.version == 0)
            {
                // 以零为基数，后续最大编号写入只能匹配新值一。
                checked[mark+'0'] = true;
                return true;
            }
            // 除首次分配外，只接受以修改修订号为目标的比较。
            if (check.target != 'MOD')
            {
                return false;
            }
            // 从同一节点取得当前修订号和已分配的最大编号。
            const data = this._get(check.key);
            // 键缺失或没有修改修订号时，以零作为当前修订号。
            const cur_rev = data && data.mod_revision || 0;
            // 把已有编号转为标记使用的文本，缺值时从零开始。
            const cur_value = data && data.value != null ? ''+data.value : '0';
            // 请求携带的修订号已过时时，改写原比较项而不立即拒绝预检。
            if (cur_rev != check.mod_revision)
            {
                // Break check to trigger CAS failure
                // 用无符号 64 位最大值的十进制文本替换比较值，使通常的相等比较失配。
                check.mod_revision = '18446744073709551615'; // UINT64_MAX
            }
            // 即使修订号被改写，写入预检仍以当前树中的编号为递增基数。
            checked[mark+cur_value] = true;
            return true;
        }
        // 一般比较只要求键出现在权限表中，只读条目也可参与比较。
        if (key in userInfo.perms.keys)
        {
            return true;
        }
        // 精确键未命中时逐个检查角色可访问的目录。
        for (const pfx in userInfo.perms.prefixes)
        {
            // 命中任一目录即可比较其中的键，无需取得目录写权限。
            if (key.substr(0, pfx.length) == pfx)
            {
                return true;
            }
        }
        // 静态表未覆盖的镜像比较仅为普通客户端补充授权。
        if (userInfo.type == 'client')
        {
            // Image permissions
            // 镜像配置键分别支持申请创建和按现有修订号修改。
            if (key.substr(0, 14) == '/config/inode/')
            {
                // Allowed to check that a key does not exist
                // 以版本零为比较参数时，按创建新镜像的路径核对池权限。
                if (check.target == 'VERSION' && check.version == 0)
                {
                    // 从 inode 路径取出池号，创建组不匹配就拒绝整项比较。
                    if (!this._can_create_in_pool(key.substr(14).split('/')[0], userInfo))
                    {
                        return false;
                    }
                    // C 标记只关联本次比较的完整相对 inode 键。
                    checked['C'+key] = true;
                    return true;
                }
                // 修改已有镜像需要先核对请求看到的修改修订号。
                else if (check.target == 'MOD')
                {
                    // 查原节点，避免在解码镜像属性时丢掉修订号。
                    const data = this._get(check.key);
                    // 键不存在或版本已变化时，不能据此授予修改权限。
                    if (!data || data.mod_revision != check.mod_revision)
                    {
                        // Break check to trigger CAS failure
                        // 改写比较值后直接结束本项预检，不为该键生成 M 标记。
                        check.mod_revision = '18446744073709551615'; // UINT64_MAX
                        return true;
                    }
                    // 修订号一致后才使用这个版本的镜像所有权信息。
                    const inode = this._decode(check.key, data.value);
                    // 只有所有者本人或所属组成员能修改，仅读组成员不满足条件。
                    if (inode && (inode.owner_group && userInfo.groups[inode.owner_group] ||
                        inode.owner === userInfo.name))
                    {
                        // 将修改资格限定在已核对所有权的这个 inode 键。
                        checked['M'+key] = true;
                        return true;
                    }
                }
                // 其他比较目标或未命中所有权的请求不能通过镜像配置预检。
                return false;
            }
            // 名称索引的权限需区分新名称占用和已有映射修改。
            if (key.substr(0, 13) == '/index/image/')
            {
                // Allowed to check that a key does not exist
                // 版本参数为零时，允许把该名称作为待创建的索引键。
                if (check.target == 'VERSION' && check.version == 0)
                {
                    // 新名称与已有索引共用 M 标记，供成功分支写入同名键。
                    checked['M'+key] = true;
                    return true;
                }
                // 修改已有名称映射时，先验证索引自身的修改修订号。
                else if (check.target == 'MOD')
                {
                    // 读取当前名称映射及其版本，随后再查它指向的镜像。
                    let data = this._get(check.key);
                    // 索引缺失或已变化时不能沿旧映射判断所有权。
                    if (!data || data.mod_revision != check.mod_revision)
                    {
                        // Break check to trigger CAS failure
                        // 替换比较值并提前返回，本项不记录索引修改资格。
                        check.mod_revision = '18446744073709551615'; // UINT64_MAX
                        return true;
                    }
                    // 从索引值中解析目标池号和镜像编号。
                    data = this._decode(check.key, data.value);
                    // 没有映射内容就无法继续确认目标镜像的所有者。
                    if (data)
                    {
                        // 名称索引本身不提供所有权，需回查当前 inode 配置。
                        const inode = this._get([ ...this.prefix_parts, 'config', 'inode', data.pool_id, data.id ], true);
                        // 目标镜像的所有者或所属组成员可以变更这个名称映射。
                        if (inode && (inode.owner_group && userInfo.groups[inode.owner_group] ||
                            inode.owner === userInfo.name))
                        {
                            // 记录的是名称索引键的修改资格，不同时授权目标 inode。
                            checked['M'+key] = true;
                            return true;
                        }
                    }
                }
                // 缺少有效映射、所有权不符或比较类型不支持时拒绝。
                return false;
            }
        }
        // 未命中静态权限或客户端专项规则的比较项一律不通过。
        return false;
    }

    // 为范围查询的每个键值和订阅的每个事件判断当前用户能否看到它。
    _check_read(kv, userInfo)
    {
        // 查询结果和订阅事件统一按键名文本匹配权限。
        let key = String(kv.key);
        // 不向当前用户返回开头与集群前缀不符的键。
        if (key.substr(0, this.prefix.length) !== this.prefix)
        {
            return false;
        }
        // 去掉集群前缀后再与角色权限和用户记录路径比较。
        key = key.substr(this.prefix.length);
        // 精确键只要列在表中即可读取，包括值为 false 的只读条目。
        if (key in userInfo.perms.keys)
        {
            return true;
        }
        // 逐一检查当前角色可见的目录，命中后无需查镜像所有权。
        for (const pfx in userInfo.perms.prefixes)
        {
            // 目录的写权限标志不影响其下键值的可见性。
            if (key.substr(0, pfx.length) == pfx)
            {
                return true;
            }
        }
        // 普通客户端还可凭本人身份和镜像组关系读取静态表以外的记录。
        if (userInfo.type == 'client')
        {
            // Read own user record so clients can learn their groups
            // 只开放与上下文用户名完全一致的用户记录。
            if (key == '/config/user/' + userInfo.name)
            {
                return true;
            }
            // Image permissions
            // 镜像配置本身携带读组、所属组和所有者信息。
            if (key.substr(0, 14) == '/config/inode/')
            {
                // 直接解码本次返回或推送的值，按这份内容判断可见性。
                const inode = this._decode(kv.key, kv.value);
                // 命中读组、所属组或所有者本人任一条件即可看到镜像配置。
                if (inode && (inode.reader_group && userInfo.groups[inode.reader_group] ||
                    inode.owner_group && userInfo.groups[inode.owner_group] ||
                    inode.owner === userInfo.name))
                {
                    return true;
                }
                // 值缺失或没有匹配的身份时，从返回结果中移除此项。
                return false;
            }
            // 镜像名称是否可见取决于它指向的 inode。
            if (key.substr(0, 13) == '/index/image/')
            {
                // 从本次索引值提取目标镜像的定位信息。
                const data = this._decode(kv.key, kv.value);
                // 排除空值、普通标量和数组，只有对象形式的映射才继续查找。
                if (data && data instanceof Object && !(data instanceof Array))
                {
                    // 按映射中的池号和编号读取状态树里的当前镜像配置。
                    const inode = this._get([ ...this.prefix_parts, 'config', 'inode', data.pool_id, data.id ], true);
                    // 当前用户对目标镜像有读权限时才保留名称索引。
                    if (inode && (inode.reader_group && userInfo.groups[inode.reader_group] ||
                        inode.owner_group && userInfo.groups[inode.owner_group] ||
                        inode.owner === userInfo.name))
                    {
                        return true;
                    }
                }
                // 无法解析映射或无法确认目标可读时隐藏该名称。
                return false;
            }
            // 镜像统计沿用对应镜像的读权限。
            if (key.substr(0, 13) == '/inode/stats/')
            {
                // 统计键的末两级依次给出池号和镜像编号。
                const [ pool_id, id ] = key.substr(13).split('/');
                // 统计值不含授权依据，按键中的编号回查当前配置。
                const inode = this._get([ ...this.prefix_parts, 'config', 'inode', pool_id, id ], true);
                // 读组、所属组和所有者本人均可查看该镜像的统计。
                if (inode && (inode.reader_group && userInfo.groups[inode.reader_group] ||
                    inode.owner_group && userInfo.groups[inode.owner_group] ||
                    inode.owner === userInfo.name))
                {
                    return true;
                }
                // 找不到镜像或用户无权读取时滤掉统计项。
                return false;
            }
        }
        // 其余未获授权的键不进入查询结果或事件列表。
        return false;
    }

    // 检查单键写权限，客户端的特定写入还可使用同一事务积累的比较标记。
    _check_write(put, userInfo, checked)
    {
        // Put 与单键删除都先取完整键名，单键删除只提供 key。
        let key = String(put.key);
        // 集群前缀不匹配时，静态权限和事务标记均不能授权这次写入。
        if (key.substr(0, this.prefix.length) !== this.prefix)
        {
            return false;
        }
        // 相对键既用于静态表查找，也用于匹配比较阶段生成的标记。
        key = key.substr(this.prefix.length);
        // 精确键必须标为可写才能直接通过。
        if (userInfo.perms.keys[key])
        {
            return true;
        }
        // 继续寻找覆盖该键的可写目录，只读条目不会提前终止查找。
        for (const pfx in userInfo.perms.prefixes)
        {
            // 同时满足前缀匹配和写标志为真时授予目录写权限。
            if (userInfo.perms.prefixes[pfx] && key.substr(0, pfx.length) == pfx)
            {
                return true;
            }
        }
        // 只有拿到比较标记的客户端请求才能使用下面的条件写入规则。
        if (checked && userInfo.type == 'client')
        {
            // 把拟写编号减一，再按池号查找比较阶段记录的旧编号。
            if (key.substr(0, 13) == '/index/maxid/' &&
                checked['I'+parseInt(key.substr(13))+'_'+(put.value-1)])
            {
                // Allowed to increment maxid
                return true;
            }
            // M 标记按相对键精确匹配，可用于已授权的镜像配置或名称索引。
            if (checked['M'+key])
            {
                // Allowed to modify known images with CAS checks
                return true;
            }
            // 创建配置要求该 inode 键在比较阶段通过池创建组检查并取得 C 标记。
            if (key.substr(0, 14) == '/config/inode/' &&
                checked['C'+key])
            {
                // Allowed to create an image with CAS checks and with read access
                // to the parent image, if specified
                // 解析拟写入的新镜像配置，查看是否声明了父镜像。
                const data = this._decode(put.key, put.value);
                // 父编号为真时才查询父配置，这里直接访问解码结果的字段。
                if (data.parent_id)
                {
                    // 默认池号从原始 put.key 的第 14 个字符偏移处截取，此处仍包含集群前缀的影响。
                    const [ cur_pool_id ] = put.key.substr(14).split('/');
                    // 优先使用显式父池号，否则用上面截出的分量定位父 inode。
                    const inode = this._get([ ...this.prefix_parts, 'config', 'inode', data.parent_pool || cur_pool_id, data.parent_id ], true);
                    // 命中父镜像的读组、所属组或所有者时可提前放行。
                    if (inode && (inode.reader_group && userInfo.groups[inode.reader_group] ||
                        inode.owner_group && userInfo.groups[inode.owner_group] ||
                        inode.owner === userInfo.name))
                    {
                        return true;
                    }
                }
                // 已有 C 标记时，即使未找到父镜像或未命中其读权限，也会走到这里放行。
                return true;
            }
        }
        // 静态写权限和本次事务的条件写入规则均未命中。
        return false;
    }

    // 按子请求类型检查事务分支，兼容下划线和驼峰两种请求字段名。
    _check_req(req, userInfo, checked)
    {
        // 保存当前命中的子请求内容，供对应分支读取键和范围。
        let r;
        // 范围读取在请求阶段放行，返回时再逐项判断键值可见性。
        if ((r = (req.request_range || req.requestRange)))
        {
            // All range queries are allowed, but responses are filtered - it's simpler
        }
        // Put 要同时检查目标键和可能依赖比较标记的新值。
        else if ((r = (req.request_put || req.requestPut)))
        {
            // 写入未获授权时让外层拒绝整笔事务。
            if (!this._check_write(r, userInfo, checked))
                return false;
        }
        // 删除按端点形式区分单键和目录范围，两者使用不同的授权依据。
        else if ((r = (req.request_delete_range || req.requestDeleteRange)))
        {
            // 未提供结束键或结束键严格等于起始键时按单键检查。
            if (!r.range_end || r.range_end === r.key)
            {
                // 删除不传 checked，因此不能借用成功分支的镜像写入标记。
                if (!this._check_write({ key: r.key }, userInfo))
                    return false;
            }
            else
            {
                // All keys in range must satisfy prefix
                // 将结束键原地转为字符串，便于按长度和末字符检查范围形状。
                r.range_end = String(r.range_end);
                // 这里只要求两端等长、起点以斜杠结尾且终点以字符 0 结尾。
                if (r.key.length != r.range_end.length ||
                    r.key[r.key.length-1] != '/' ||
                    r.range_end[r.range_end.length-1] != '0')
                {
                    // 端点形式不符合目录范围约定时拒绝删除。
                    return false;
                }
                // 按集群前缀长度截取起点的相对路径，供目录权限表匹配。
                let key = r.key.substr(this.prefix.length);
                // 默认没有覆盖该起点的可写目录。
                let found = false;
                // 遍历角色的目录规则，单独可写的精确键不能授权范围删除。
                for (const pfx in userInfo.perms.prefixes)
                {
                    // 起点的相对路径必须落在某个标为可写的前缀下。
                    if (userInfo.perms.prefixes[pfx] && key.substr(0, pfx.length) == pfx)
                    {
                        // 找到首个可写前缀即可结束扫描。
                        found = true;
                        break;
                    }
                }
                // 扫完目录仍未获得写权限时拒绝该范围请求。
                if (!found)
                    return false;
            }
        }
        // 上述分支未拒绝就返回通过，未识别的子请求类型也会到达这里。
        return true;
    }

    // 将连接身份解析成本次检查使用的角色权限、用户名和组成员表。
    _get_user(context)
    {
        // 已标明的三种特殊角色直接取静态权限，无需访问用户配置。
        if (context.user_type === 'osd' || context.user_type === 'mon' || context.user_type === 'admin')
        {
            // 特殊角色的权限判断不依赖普通客户端的组成员表。
            return {
                // 特殊身份以角色名作为本次检查的名称。
                name: context.user_type,
                // 保留角色类型供独立 API 和事务分支选择规则。
                type: context.user_type,
                // 直接引用该角色的精确键和目录权限表。
                perms: static_perms[context.user_type],
            };
        }
        // 没有特殊角色也没有用户名时，无法建立可用身份。
        if (!context.username)
        {
            // 请求过滤器据此拒绝请求，结果过滤器据此清空可见条目。
            return null;
        }
        // 每次根据上下文用户名重新查当前用户配置，以取得角色和组列表。
        let userInfo = this._get([ ...this.prefix_parts, 'config', 'user', context.username ], true);
        // 缺失、标量或数组形式的记录都不能直接作为用户配置。
        if (!userInfo || !(userInfo instanceof Object) || (userInfo instanceof Array))
        {
            // 保留已有用户名的处理路径，后面会为无角色记录分配空权限表。
            userInfo = {};
        }
        // 按记录中的 type 选择权限，找不到对应条目时使用 invalid 表。
        userInfo.perms = static_perms[userInfo.type] || static_perms['invalid'];
        // 所有者比较采用连接上下文中的用户名，覆盖记录中可能存在的同名字段。
        userInfo.name = context.username;
        // 只有数组形式的组列表才会转换为成员关系。
        if (userInfo.groups instanceof Array)
        {
            // 逐个把组名记为真，后续可直接按创建组、所属组或读组查表。
            userInfo.groups = userInfo.groups.reduce((a, c) => { a[c] = true; return a; }, {});
        }
        else
        {
            // 组配置缺失或格式不符时，按没有组成员关系处理。
            userInfo.groups = {};
        }
        // 返回本次解析的身份，即使它只获得了空权限表。
        return userInfo;
    }

    // 依据角色与接口名判断租约和服务状态等独立 API 是否可调用。
    filter_api(context, api/*, data*/)
    {
        // 将连接上下文转换为当前有效的角色信息。
        const userInfo = this._get_user(context);
        // 无法解析身份时明确拒绝 API 请求。
        if (!userInfo)
        {
            return false;
        }
        // 角色和接口都在白名单内才返回真，未列出的项可能返回 undefined。
        return api_perms[userInfo.type] && api_perms[userInfo.type][api];
    }

    // 在执行前检查事务的比较项和两组候选操作，通过时交回原事务对象。
    filter_txn(context, txn)
    {
        // 同一笔事务的所有比较和请求共用这次解析出的身份。
        const userInfo = this._get_user(context);
        // 无身份时直接以 null 表示拒绝，不进入事务预检。
        if (!userInfo)
        {
            return null;
        }
        // 每笔事务独立积累编号递增、镜像创建和键修改标记。
        const checked = {};
        // 没有比较项时标记表保持为空，仍需检查后面的请求。
        if (txn.compare)
        {
            // 按顺序核对每个比较项，已通过的项可为后续写入留下依据。
            for (const check of txn.compare)
            {
                // 此调用可能改写比较修订号，任一项无权比较就拒绝整笔事务。
                if (!this._check_compare(check, userInfo, checked))
                    return null;
            }
        }
        // Special transactions:
        // 1. create image: create config/inode and index/image, increment index/maxid/<pool> (with CAS)
        // 2. create snapshot: same as create image but also rename previous to @snap
        // 预检比较成立时将执行的请求，此时尚未实际求出比较结果。
        if (txn.success)
        {
            // 成功组的每一项都可查阅同一份比较标记。
            for (const req of txn.success)
            {
                // 任何一项写入或删除未获授权都使整笔事务返回 null。
                if (!this._check_req(req, userInfo, checked))
                    return null;
            }
        }
        // 即使预期比较成功，也要提前检查失败分支中的操作。
        if (txn.failure)
        {
            // 逐项核对比较不成立时仍可能执行的请求。
            for (const req of txn.failure)
            {
                // 传入 null 禁用依赖比较成立的写入资格，任一项不通过即拒绝事务。
                if (!this._check_req(req, userInfo, null))
                    return null;
            }
        }
        // 返回可能已改写比较值的原事务，实际分支选择和执行由 AntiEtcd 完成。
        return txn;
    }

    // 在事务响应中原地筛选范围查询的键值列表，保留其他响应字段。
    filter_txn_response(context, txn, res)
    {
        // 没有子响应列表时无需解析身份或修改返回内容。
        if (!res.responses)
        {
            return;
        }
        // 返回结果前重新读取用户信息，不复用请求预检时的权限快照。
        const userInfo = this._get_user(context);
        // 当前已无法解析身份时，清空所有范围查询返回的键值。
        if (!userInfo)
        {
            // 一笔事务可能含多个范围查询，需逐个检查子响应。
            for (const resp of res.responses)
            {
                // 只改动含 kvs 的范围响应，跳过写入、删除等其他结果。
                if (resp.response_range && resp.response_range.kvs)
                {
                    // 以空数组替换原键值列表，不在这里重算响应计数。
                    resp.response_range.kvs = [];
                }
            }
            // 所有范围结果均已清空，无需再按键检查。
            return;
        }
        // 有身份时分别筛选每个范围结果，维持子响应原有顺序。
        for (const resp of res.responses)
        {
            // 仅对实际携带键值数组的范围查询应用读权限。
            if (resp.response_range && resp.response_range.kvs)
            {
                // 逐键调用读权限判断，用可见条目组成的新数组替换原列表。
                resp.response_range.kvs = resp.response_range.kvs.filter(kv => this._check_read(kv, userInfo));
            }
        }
    }

    // 在订阅消息交付前，根据当前用户权限原地筛选事件。
    filter_watch_message(context, msg)
    {
        // 创建确认、进度通知等不带事件列表的消息保持原样。
        if (!msg.result || !msg.result.events)
        {
            return;
        }
        // 长连接上的每批事件都重新解析身份，以反映用户配置变化。
        const userInfo = this._get_user(context);
        // 身份无法解析时保留消息外层，只移除其中的事件。
        if (!userInfo)
        {
            // 清空本批事件后直接返回，不在此处取消订阅。
            msg.result.events = [];
            return;
        }
        // 使用事件自身的 kv 执行与范围查询相同的读检查，保留可见事件的顺序。
        msg.result.events = msg.result.events.filter(ev => this._check_read(ev.kv, userInfo));
    }
}

// 适配器将此类注册为 AntiEtcd 的认证过滤器。
module.exports = VitastorAuthFilter;
