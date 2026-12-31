// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

// FIXME document all etcd keys and config variables in the form of JSON schema or similar
// parse_kv 遇到这些相对键的假值时保留空对象，后续代码仍可直接访问其字段。
const etcd_nonempty_keys = {
    // 清除在线全局配置后，监视器仍可合并文件和命令行配置。
    'config/global': 1,
    // 删除自定义节点层级后，放置树仍有可遍历的节点配置表。
    'config/node_placement': 1,
    // 池配置被清空时，用空表表示当前没有待遍历的池。
    'config/pools': 1,
    // 即使布局键被删，PG 重查仍可读取配置对象上的 hash。
    'pg/config': 1,
    // 干净布局记录消失后，布局生成器可从空对象检查是否还有历史条目。
    'history/last_clean_pgs': 1,
    // 集群汇总被清除时保留统计对象，供下一轮汇总使用。
    'stats': 1,
};
// 对去掉集群前缀和斜线的键匹配完整路径，值的 JSON 解析另由 parse_kv 完成。
const etcd_allow = new RegExp('^'+[
    // 全局配置以一个键整体更新，监视器收到后重新合并运行参数。
    'config/global',
    // 节点名称和父子关系放在同一份拓扑配置中。
    'config/node_placement',
    // 全部池共用一个配置键，池编号在值内部。
    'config/pools',
    // 单台 OSD 的配置按正十进制编号寻址，首位不能为零。
    'config/osd/[1-9]\\d*',
    // 保留旧布局入口，启动时可据此补齐缺失的新布局。
    'config/pgs', // old name
    // 用户名所在的后缀不限定为数字，也不限制斜线层数。
    'config/user/.*',
    // 当前 PG 布局和放置输入摘要共用此键。
    'pg/config',
    // 镜像配置依次以池编号和池内 inode 编号定位，两者均从正数开始。
    'config/inode/[1-9]\\d*/[1-9]\\d*',
    // OSD 在线记录按设备编号独立出现和消失。
    'osd/state/[1-9]\\d*',
    // 每台 OSD 单独上报容量、时间和操作计数。
    'osd/stats/[1-9]\\d*',
    // 路径末尾是上报者 OSD 编号，池和 inode 层级在值中。
    'osd/inodestats/[1-9]\\d*',
    // 各 OSD 的空间用量分别入树，汇总时再按池和镜像相加。
    'osd/space/[1-9]\\d*',
    // 同一集群前缀下的候选监视器竞争同一个主键。
    'mon/master',
    // 成员键以租约标识区分实例，允许数字和小写十六进制字母。
    'mon/member/[a-f0-9]+',
    // 每个 PG 的运行状态由池编号和 PG 编号共同定位。
    'pg/state/[1-9]\\d*/[1-9]\\d*',
    // 兼容旧统计路径，汇总时可与新路径下的同一 PG 合并。
    'pg/stats/[1-9]\\d*/[1-9]\\d*', // old name
    // 新统计路径仍按池和 PG 分层，汇总时同名条目优先采用这里的值。
    'pgstats/[1-9]\\d*/[1-9]\\d*',
    // 布局调整期间，各 PG 的历史成员记录可以独立更新。
    'pg/history/[1-9]\\d*/[1-9]\\d*',
    // 最近一次干净布局以整份快照保存，供后续重新放置参考。
    'history/last_clean_pgs',
    // 汇总统计要求池编号为正，末段 inode 编号允许零和前导零。
    'inode/stats/[1-9]\\d*/\\d+',
    // 每个池独立保存汇总容量和布局统计。
    'pool/stats/[1-9]\\d*',
    // 集群级统计只接受顶层键，不附加设备或池编号。
    'stats',
    // 镜像名作为索引后缀，可包含斜线等非数字字符。
    'index/image/.*',
    // 各池分别记录已分配的最大 inode 编号。
    'index/maxid/[1-9]\\d*',
// 在相邻候选之间补上结束和起始锚点，避免只匹配到合法路径的一部分。
].join('$|^')+'$');

// Mon 初始化和重载快照时分别深拷贝这棵空树，后续事件只修改各自的副本。
const etcd_tree = {
    // 配置分支保存期望设置，与设备和 PG 实际上报的状态分开。
    config: {
        /* global: {
            // WARNING: NOT ALL OF THESE ARE ACTUALLY CONFIGURABLE HERE
            // THIS IS JUST A POOR MAN'S CONFIG DOCUMENTATION
            // etcd connection
            config_path: "/etc/vitastor/vitastor.conf",
            etcd_prefix: "/vitastor",
            // etcd connection - configurable online
            etcd_address: "http://10.0.115.10:2379/v3",
            etcd_client_cert: "",
            etcd_client_key: "",
            osd_etcd_client_cert: "",
            osd_etcd_client_key: "",
            mon_etcd_client_cert: "",
            mon_etcd_client_key: "",
            etcd_ca: "",
            // mon
            etcd_mon_ttl: 5, // min: 1
            etcd_mon_timeout: 1000, // ms. min: 0
            etcd_mon_retries: 5, // min: 0
            mon_change_timeout: 1000, // ms. min: 100
            mon_retry_change_timeout: 50, // ms. min: 10
            mon_stats_timeout: 1000, // ms. min: 100
            osd_out_time: 600, // seconds. min: 0
            placement_levels: { datacenter: 1, rack: 2, host: 3, osd: 4, ... },
            use_old_pg_combinator: false,
            // Max allowed per-OSD load deviation (abs slots / rel ratio) to shortcut PG re-optimization
            pg_optimize_tolerance: { abs: 1.5, rel: 0.015 },
            sticky_primaries: false,
            primary_rebalance_time: 300, // seconds. 0 disables
            osd_backfillfull_ratio: 0.99,
            mon_metrics_path: '/prometheus',
            mon_healthcheck_path: '/healthcheck',
            // client and osd
            tcp_header_buffer_size: 65536,
            use_sync_send_recv: false,
            use_rdma: true,
            rdma_device: null, // for example, "rocep5s0f0"
            rdma_port_num: 1,
            rdma_gid_index: 0,
            rdma_mtu: 4096,
            rdma_max_sge: 128,
            rdma_max_send: 8,
            rdma_max_recv: 16,
            rdma_max_msg: 132096,
            block_size: 131072,
            disk_alignment: 4096,
            bitmap_granularity: 4096,
            immediate_commit: 'all', // 'none', 'all' or 'small'
            // client - configurable online
            client_max_dirty_bytes: 33554432,
            client_max_dirty_ops: 1024,
            client_enable_writeback: false,
            client_max_buffered_bytes: 33554432,
            client_max_buffered_ops: 1024,
            client_max_writeback_iodepth: 256,
            client_retry_interval: 50, // ms. min: 10
            client_eio_retry_interval: 1000, // ms
            client_retry_enospc: true,
            osd_nearfull_ratio: 0.95,
            // client and osd - configurable online
            log_level: 0,
            peer_connect_interval: 5, // seconds. min: 1
            peer_connect_timeout: 5, // seconds. min: 1
            osd_idle_timeout: 5, // seconds. min: 1
            osd_ping_timeout: 5, // seconds. min: 1
            max_etcd_attempts: 5,
            etcd_quick_timeout: 1000, // ms
            etcd_slow_timeout: 5000, // ms
            etcd_keepalive_timeout: 30, // seconds, default is max(30, etcd_report_interval*2)
            etcd_ws_keepalive_interval: 5, // seconds
            // osd
            etcd_report_interval: 5, // seconds
            etcd_stats_interval: 30, // seconds
            run_primary: true,
            osd_network: null, // "192.168.7.0/24" or an array of masks
            bind_address: "0.0.0.0",
            bind_port: 0,
            readonly: false,
            osd_memlock: false,
            // osd - configurable online
            autosync_interval: 5,
            autosync_writes: 128,
            client_queue_depth: 128, // unused
            recovery_queue_depth: 1,
            recovery_sleep_us: 0,
            recovery_tune_util_low: 0.1,
            recovery_tune_client_util_low: 0,
            recovery_tune_util_high: 1.0,
            recovery_tune_client_util_high: 0.5,
            recovery_tune_interval: 1,
            recovery_tune_agg_interval: 10, // 10 times recovery_tune_interval
            recovery_tune_sleep_min_us: 10, // 10 microseconds
            recovery_pg_switch: 128,
            recovery_sync_batch: 16,
            no_recovery: false,
            no_rebalance: false,
            print_stats_interval: 3,
            slow_log_interval: 10,
            inode_vanish_time: 60,
            auto_scrub: false,
            no_scrub: false,
            scrub_interval: '30d', // 1s/1m/1h/1d
            scrub_queue_depth: 1,
            scrub_sleep: 0, // milliseconds
            scrub_list_limit: 1000, // objects to list on one scrub iteration
            scrub_find_best: true,
            scrub_ec_max_bruteforce: 100, // maximum EC error locator brute-force iterators
            // blockstore - fixed in superblock
            block_size,
            disk_alignment,
            journal_block_size,
            meta_block_size,
            bitmap_granularity,
            journal_device,
            journal_offset,
            journal_size,
            disable_journal_fsync,
            data_device,
            data_offset,
            data_size,
            disable_data_fsync,
            meta_device,
            meta_offset,
            disable_meta_fsync,
            disable_device_lock,
            // blockstore - configurable offline
            inmemory_metadata,
            inmemory_journal,
            journal_sector_buffer_count,
            journal_no_same_sector_overwrites,
            // blockstore - configurable online
            max_write_iodepth,
            min_flusher_count: 1,
            max_flusher_count: 256,
            throttle_small_writes: false,
            throttle_target_iops: 100,
            throttle_target_mbs: 100,
            throttle_target_parallelism: 1,
            throttle_threshold_us: 50,
        }, */
        // 这里只存集群在线配置，文件和命令行覆盖项另在 Mon.config 中合并。
        global: {},
        /* node_placement: {
            host1: { level: 'host', parent: 'rack1' },
            ...
        }, */
        // 放置树按节点名查找其层级及父节点，把主机接入故障域。
        node_placement: {},
        /* pools: {
            <id>: {
                name: 'testpool',
                // 'ec' uses Reed-Solomon-Vandermonde codes, 'jerasure' is an alias for 'ec'
                scheme: 'replicated' | 'xor' | 'ec' | 'jerasure',
                pg_size: 3,
                pg_minsize: 2,
                // number of parity chunks, required for EC
                parity_chunks?: 1,
                pg_count: 100,
                // default is failure_domain=host
                failure_domain?: 'host',
                // additional failure domain rules; failure_domain=x is equivalent to x=123..N
                level_placement?: 'dc=112233 host=123456',
                raw_placement?: 'any, dc=1 host!=1, dc=1 host!=(1,2)',
                old_combinator: false,
                max_osd_combinations: 10000,
                // block_size, bitmap_granularity, immediate_commit must match all OSDs used in that pool
                block_size: 131072,
                bitmap_granularity: 4096,
                // 'all'/'small'/'none', same as in OSD options
                immediate_commit: 'all',
                pg_stripe_size: 0,
                root_node?: 'rack1',
                // restrict pool to OSDs having all of these tags
                osd_tags?: 'nvme' | [ 'nvme', ... ],
                // prefer to put primary on OSD with these tags
                primary_affinity_tags?: 'nvme' | [ 'nvme', ... ],
                // scrub interval
                scrub_interval?: '30d',
                // users allowed to create images in this pool
                creator_group?: '',
            },
            ...
        }, */
        // 按池编号保存规范化后的放置参数，整张表参与布局摘要计算。
        pools: {},
        // 按 OSD 编号保存权重、标签和暂不移出等放置覆盖项。
        osd: {
            /* <id>: { reweight?: 1, tags?: [ 'nvme', ... ], noout?: true }, ... */
        },
        /* inode: {
            <pool_id>: {
                <inode_t>: {
                    name: string,
                    size?: uint64_t, // bytes
                    parent_pool?: <pool_id>,
                    parent_id?: <inode_t>,
                    readonly?: boolean,
                    deleted?: boolean,
                    enc_key?: string,
                    owner?: string,
                    owner_group?: string,
                    reader_group?: string,
                }
            }
        }, */
        // 先按池再按 inode 查找镜像定义，统计汇总据此判断镜像是否仍有配置。
        inode: {},
        /* user: {
            <username>: {
                type: 'osd'|'mon'|'admin'|'client',
                groups: string[],
            },
        }, */
        // 用户配置分支容纳身份类型和所属组等记录。
        user: {},
    },
    // 同一 OSD 的在线记录、周期统计和空间明细通过设备编号关联。
    osd: {
        // 在线记录参与判断哪些 OSD 当前可被选作主设备。
        state: {
            /* <osd_num_t>: {
                state: "up",
                addresses: string[],
                host: string,
                port: uint16_t,
                primary_enabled: boolean,
                blockstore_enabled: boolean,
            }, */
        },
        // 放置树使用容量字节数和上报时间秒数判断设备权重及离线保留期限。
        stats: {
            /* <osd_num_t>: {
                time: number, // unix time
                data_block_size: uint64_t, // bytes
                bitmap_granularity: uint64_t, // bytes
                immediate_commit: "all"|"small"|"none",
                blockstore_ready: boolean,
                size: uint64_t, // bytes
                free: uint64_t, // bytes
                host: string,
                op_stats: {
                    <string>: { count: uint64_t, usec: uint64_t, bytes: uint64_t },
                },
                subop_stats: {
                    <string>: { count: uint64_t, usec: uint64_t },
                },
                recovery_stats: {
                    degraded: { count: uint64_t, bytes: uint64_t },
                    misplaced: { count: uint64_t, bytes: uint64_t },
                },
            }, */
        },
        // 最外层先按上报 OSD 分组，再从每份报告中读取各池各镜像的操作计数。
        inodestats: {
            /* <pool_id>: {
                <inode_t>: {
                    read: { count: uint64_t, usec: uint64_t, bytes: uint64_t },
                    write: { count: uint64_t, usec: uint64_t, bytes: uint64_t },
                    delete: { count: uint64_t, usec: uint64_t, bytes: uint64_t },
                },
            }, */
        },
        // 按 OSD、池、inode 三层记录原始占用字节数，供跨设备求和。
        space: {
            /* <osd_num_t>: {
                <pool_id>: {
                    <inode_t>: uint64_t, // bytes
                },
            }, */
        },
    },
    // 监视器成员登记和当前主监视器归属分别维护。
    mon: {
        // 选主写入地址、主机名及字符串形式的租约 ID，实际归属还由键绑定的租约约束。
        master: {
            /* ip: [ string ], id: uint64_t */
        },
        // 以租约 ID 索引各实例的通告，登记成员时尚未确定谁是主监视器。
        member: {
            /* <uint64_t>: { ip: [ string ] }, */
        },
    },
    // 将期望布局、运行状态和历史成员分开，便于分别接收监视器与 OSD 的更新。
    pg: {
        /* config: {
            hash: string,
            items: {
                <pool_id>: {
                    <pg_id>: {
                        osd_set: [ 1, 2, 3 ],
                        primary: 1,
                        pause: false,
                    }
                }
            }
        }, */
        // hash 标识放置输入，items 按池和 PG 保存目标 OSD 集合及主设备。
        config: {},
        // 按池和 PG 保存上报的主设备及状态集合，供判断布局是否已恢复干净。
        state: {
            /* <pool_id>: {
                <pg_id>: {
                    primary: osd_num_t,
                    state: ("starting"|"peering"|"incomplete"|"active"|"repeering"|"stopping"|"offline"|
                        "degraded"|"has_incomplete"|"has_degraded"|"has_misplaced"|"has_unclean"|
                        "has_invalid"|"has_inconsistent"|"has_corrupted"|"left_on_dead"|"scrubbing")[],
                }
            }, */
        },
        // 各 PG 的旧 OSD 集合与参与者随布局变化合并，提交冲突后还要重新读取。
        history: {
            /* <pool_id>: {
                <pg_id>: {
                    osd_sets: osd_num_t[][],
                    all_peers: osd_num_t[],
                    epoch: uint64_t,
                    next_scrub: uint64_t,
                },
            }, */
        },
    },
    // 从当前统计路径收集各池各 PG 的对象计数，旧路径数据另在 pg.stats 下。
    pgstats: {
        /* <pool_id>: {
            <pg_id>: {
                object_count: uint64_t,
                clean_count: uint64_t,
                misplaced_count: uint64_t,
                degraded_count: uint64_t,
                incomplete_count: uint64_t,
                write_osd_set: osd_num_t[],
            },
        }, */
    },
    // 镜像级汇总与各 OSD 分别上报的计数分开存放。
    inode: {
        // 按池和 inode 查询跨设备汇总的原始占用字节数及读写、删除指标。
        stats: {
            /* <pool_id>: {
                <inode_t>: {
                    raw_used: uint64_t, // raw used bytes on OSDs
                    read: { count: uint64_t, usec: uint64_t, bytes: uint64_t, bps: uint64_t, iops: uint64_t, lat: uint64_t },
                    write: { count: uint64_t, usec: uint64_t, bytes: uint64_t, bps: uint64_t, iops: uint64_t, lat: uint64_t },
                    delete: { count: uint64_t, usec: uint64_t, bytes: uint64_t, bps: uint64_t, iops: uint64_t, lat: uint64_t },
                },
            }, */
        },
    },
    // 池级结果按池编号维护，独立于决定放置方式的 config.pools。
    pool: {
        // 汇总时先累加原始字节数，再除以 1024 的四次方写入 used_raw_tb。
        stats: {
            /* <pool_id>: {
                used_raw_tb: float, // used raw space in the pool
                total_raw_tb: float, // maximum amount of space in the pool
                raw_to_usable: float, // raw to usable ratio
                space_efficiency: float, // 0..1
            } */
        },
    },
    // 顶层汇总保存集群操作、恢复和对象数量及字节数等统计。
    stats: {
        /* op_stats: {
            <string>: { count: uint64_t, usec: uint64_t, bytes: uint64_t, bps: uint64_t, iops: uint64_t, lat: uint64_t },
        },
        subop_stats: {
            <string>: { count: uint64_t, usec: uint64_t, iops: uint64_t, lat: uint64_t },
        },
        recovery_stats: {
            degraded: { count: uint64_t, bytes: uint64_t, bps: uint64_t, iops: uint64_t },
            misplaced: { count: uint64_t, bytes: uint64_t, bps: uint64_t, iops: uint64_t },
        },
        object_counts: {
            object: uint64_t,
            clean: uint64_t,
            misplaced: uint64_t,
            degraded: uint64_t,
            incomplete: uint64_t,
        },
        object_bytes: {
            total: uint64_t,
            clean: uint64_t,
            misplaced: uint64_t,
            degraded: uint64_t,
            incomplete: uint64_t,
        }, */
    },
    // 集群布局快照与单个 PG 的成员历史采用不同的保存粒度。
    history: {
        // 生成新布局时优先从该快照取出各池曾经干净的 OSD 集合。
        last_clean_pgs: {},
    },
    // 镜像索引提供按名字定位和按池查询编号上界两种入口。
    index: {
        // 镜像名对应的记录带有池编号和池内 inode 编号。
        image: {
            /* <name>: {
                id: uint64_t,
                pool_id: uint64_t,
            }, */
        },
        // 每个池单独保存编号上界，不能把它当成当前镜像数量。
        maxid: {
            /* <pool_id>: uint64_t, */
        },
    },
};

// 向监视器同时提供缺值保留规则、合法键模式和快照初始结构。
module.exports = {
    etcd_nonempty_keys,
    etcd_allow,
    etcd_tree,
};
