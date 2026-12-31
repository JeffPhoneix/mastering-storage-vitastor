// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

/**
 * CLI tool and also a library for administrative tasks
 */

#include <vector>
#include <algorithm>

#include "cli.h"
#include "epoll_manager.h"
#include "cluster_client.h"
#include "pg_states.h"
#include "str_util.h"

// 保留启动时的程序名，供无位置参数时识别旧版删除入口。
static const char *exe_name = NULL;

static const char* help_text =
    "Vitastor command-line tool " VITASTOR_VERSION "\n"
    "(c) Vitaliy Filippov, 2019+ (VNPL-1.1)\n"
    "\n"
    "COMMANDS:\n"
    "\n"
    "vitastor-cli status\n"
    "  Show cluster status\n"
    "\n"
    "vitastor-cli df\n"
    "  Show pool space statistics\n"
    "\n"
    "vitastor-cli ls [-l] [-p POOL] [--sort FIELD] [-r] [-n N] [<glob> ...]\n"
    "  List images (only matching <glob> patterns if passed).\n"
    "  --exact         Do not match glob patterns as names, select only exact name matches.\n"
    "  -p|--pool POOL  Filter images by pool ID or name\n"
    "  -l|--long       Also report allocated size and I/O statistics\n"
    "  --del           Also include delete operation statistics\n"
    "  --sort FIELD    Sort by specified field (name, size, used_size, <read|write|delete>_<iops|bps|lat|queue>)\n"
    "  -r|--reverse    Sort in descending order\n"
    "  -n|--count N    Only list first N items\n"
    "  --ids ID1,ID2   Only list images with specified full IDs\n"
    "  --tree          Show image snapshot/clone tree\n"
    "\n"
    "vitastor-cli create -s|--size SIZE [OPTIONS] <name>\n"
    "  Create an image. Options:\n"
    "  -s|--size SIZE      New image size in bytes or with a K/M/G/T unit suffix.\n"
    "  -p|--pool POOL      Specify pool for the new image (may be omitted if there is only 1 pool).\n"
    "  --parent PARENT     Create a copy-on-write image clone based on PARENT (or PARENT@SNAPSHOT).\n"
    "                      If parent is not a snapshot, it must be a read-only image.\n"
    "  --enc-key random    Generate a new random AES-256-XTS encryption key for the new image.\n"
    "  --enc-key HEX       Set a specified AES-256-XTS key (64 bytes in hex) for the new image.\n"
    "  --enc-key vault:ID  Use an encryption key from an external Vault secret with specified ID.\n"
    "  --owner username    Set owner (default is the current user from TLS certificate).\n"
    "  --owner_group name  Set owner group name.\n"
    "  --reader_group rdr  Set reader group name.\n"
    "\n"
    "vitastor-cli create --snapshot <snapshot> [OPTIONS] <image>\n"
    "vitastor-cli snap-create [OPTIONS] <image>@<snapshot>\n"
    "  Create a snapshot of image <image>. May be used live if only a single writer is active.\n"
    "  Options:\n"
    "  -p|--pool POOL    Move image to pool POOL, leaving the snapshot in the old pool.\n"
    "  --enc-key random  Change image encryption key to a new random AES-256-XTS key.\n"
    "  --enc-key KEY     Change image encryption key to a specified key, Vault key or to an empty key.\n"
    "                    By default, the image retains its old key when taking a snapshot.\n"
    "\n"
    "vitastor-cli modify <name> [--rename <new-name> [--with-snapshots]] [--resize <size>] [--readonly | --readwrite] [-f|--force] [--down-ok]\n"
    "  Rename, resize image or change its readonly status. Images with children can't be made read-write.\n"
    "  If the new size is smaller than the old size, extra data will be purged.\n"
    "  You should resize file system in the image, if present, before shrinking it.\n"
    "  --deleted 1|0       Set/clear 'deleted image' flag (set automatically during unfinished deletes).\n"
    "  -f|--force          Proceed with shrinking or setting readwrite flag even if the image has children.\n"
    "  --down-ok           Proceed with shrinking even if some data will be left on unavailable OSDs.\n"
    "  --with-snapshots    Also rename snapshots <name>@* to <new-name>@*, one by one after the image.\n"
    "                      Refuse to rename if any <new-name>@* already exists.\n"
    "  --enc-key HEX       Change image encryption key (allowed only with --force).\n"
    "  --owner username    Change image owner.\n"
    "  --owner_group name  Change image owner group name.\n"
    "  --reader_group rdr  Change image reader group name.\n"
    "\n"
    "vitastor-cli dd [iimg=<image> | if=<file>] [oimg=<image> | of=<file>] [bs=1M]\n"
    "    [count=N] [seek/oseek=N] [skip/iseek=M] [iodepth=N] [status=progress]\n"
    "    [conv=nocreat,noerror,nofsync,trunc,nosparse] [iflag=direct] [oflag=direct,append]\n"
    "  Copy data between Vitastor images, files and pipes.\n"
    "  Options can be specified in classic dd style (key=value) or like usual (--key value).\n"
    "  iimg=<image>   Copy from Vitastor image <image>\n"
    "  if=<file>      Copy from file <file>\n"
    "  oimg=<image>   Copy to Vitastor image <image>\n"
    "  opool=<pool>   Pool to create output image if it doesn't exist\n"
    "  of=<file>      Copy to file <file>\n"
    "  bs=1M          Set copy block size\n"
    "  count=N        Copy only N input blocks. If N ends in B it counts bytes, not blocks\n"
    "  seek/oseek=N   Skip N output blocks. If N ends in B it counts bytes, not blocks\n"
    "  skip/iseek=N   Skip N input blocks. If N ends in B it counts bytes, not blocks\n"
    "  iodepth=N      Send N reads or writes in parallel (default 4)\n"
    "  status=LEVEL   The LEVEL of information to print to stderr: none/noxfer/progress\n"
    "  size=N         Specify size for the created output file/image (defaults to input size)\n"
    "  iflag=direct   For input files only: use direct I/O\n"
    "  oflag=direct   For output files only: use direct I/O\n"
    "  oflag=append   For files only: append to output file\n"
    "  conv=nocreat   Do not create output file/image\n"
    "  conv=trunc     Truncate output file/image\n"
    "  conv=noerror   Continue copying after errors\n"
    "  conv=nofsync   Do not call fsync before finishing (default behaviour is fsync)\n"
    "  conv=nosparse  Write all output blocks including all-zero blocks\n"
    "\n"
    "vitastor-cli rm <from> [<to>]\n"
    "vitastor-cli rm (--exact|--matching) <glob> ...\n"
    "  Remove layer(s) and rebase all their children accordingly.\n"
    "  In the first form, remove <from> or layers between <from> and its child <to>.\n"
    "  In the second form, remove all images with exact or pattern-matched names.\n"
    "  --writers-stopped allows optimised removal in case of a single 'slim' read-write\n"
    "  child and 'fat' removed parent: the child is merged into parent and parent is renamed\n"
    "  to child in that case. In other cases parent layers are always merged into children.\n"
    "  --exact            Remove multiple images with given names.\n"
    "  --matching         Remove multiple images with names matching given glob patterns.\n"
    "  --writers-stopped  Allow renaming inodes over their read/write children.\n"
    "  --down-ok          Continue deletion/merging even if some data will be left on unavailable OSDs.\n"
    "\n"
    "vitastor-cli flatten <layer>\n"
    "  Flatten a layer, i.e. merge data and detach it from parents.\n"
    "\n"
    "vitastor-cli rm-data --pool <pool> --inode <inode> [--wait-list] [--min-offset <offset>]\n"
    "  Remove inode data without changing metadata.\n"
    "  --wait-list   Retrieve full objects listings before starting to remove objects.\n"
    "                Requires more memory, but allows to show correct removal progress.\n"
    "  --min-offset  Purge only data starting with specified offset.\n"
    "  --max-offset  Purge only data before specified offset.\n"
    "  --client_wait_up_timeout 16  Timeout for waiting until PGs are up in seconds.\n"
    "\n"
    "vitastor-cli merge-data <from> <to> [--target <target>]\n"
    "  Merge layer data without changing metadata. Merge <from>..<to> to <target>.\n"
    "  <to> must be a child of <from> and <target> may be one of the layers between\n"
    "  <from> and <to>, including <from> and <to>.\n"
    "\n"
    "vitastor-cli describe [OPTIONS]\n"
    "  Describe unclean object locations in the cluster. Options:\n"
    "  --osds <osds>\n"
    "      Only list objects from primary OSD(s) <osds>.\n"
    "  --object-state <states>\n"
    "      Only list objects in given state(s). State(s) may include:\n"
    "      degraded, misplaced, incomplete, corrupted, inconsistent.\n"
    "  --pool <pool name or number>\n"
    "      Only list objects in the given pool.\n"
    "  --pg <pg number>\n"
    "      Only list objects in the given PG of the pool.\n"
    "  --inode, --min-inode, --max-inode\n"
    "      Restrict listing to specific inode numbers.\n"
    "  --min-offset, --max-offset\n"
    "      Restrict listing to specific offsets inside inodes.\n"
    "\n"
    "vitastor-cli raw-ls --pool_id ID (--pg_num NUM|--offset NUM) [OPTIONS]\n"
    "  Find object(s) in the cluster using raw secondary listing operations. Options:\n"
    "  [--min_inode NUM] [--max_inode NUM] [--offset NUM] [--pg_num NUM] [--pg_count COUNT]\n"
    "  [--pg_stripe_size NUM] [--osds 1,2,3,...]\n"
    "  --pool_id (numeric pool ID) is required. --pg_num is required unless --offset is given,\n"
    "  in which case the PG is calculated from the offset. --pg_count, --pg_stripe_size and\n"
    "  --osds default to the pool configuration and are required if the pool does not exist.\n"
    "\n"
    "vitastor-cli fix [--objects <objects>] --bad-osds <osds> [--part <part>] [--check no]\n"
    "  Fix inconsistent objects in the cluster by deleting some copies.\n"
    "  --objects <objects>\n"
    "      Objects to fix, either in plain text or JSON format. If not specified,\n"
    "      object list will be read from STDIN in one of the same formats.\n"
    "      Plain text format: 0x<inode>:0x<stripe> <any delimiter> 0x<inode>:0x<stripe> ...\n"
    "      JSON format: [{\"inode\":\"0x...\",\"stripe\":\"0x...\"},...]\n"
    "  --bad-osds <osds>\n"
    "      Required. Remove inconsistent copies/parts of objects from these OSDs, effectively\n"
    "      marking them bad and allowing Vitastor to recover objects from other copies.\n"
    "  --part <number>\n"
    "      Only remove EC part <number> (from 0 to pg_size-1), required for extreme\n"
    "      edge cases where one OSD has multiple parts of a EC object.\n"
    "  --check no\n"
    "      Do not recheck that requested objects are actually inconsistent,\n"
    "      delete requested copies/parts anyway.\n"
    "\n"
    "vitastor-cli alloc-osd\n"
    "  Allocate a new OSD number and reserve it by creating empty /osd/stats/<n> key.\n"
    "\n"
    "vitastor-cli rm-osd [-f|--force] [--allow-data-loss] [--allow-up] [--dry-run] <osd_id> [osd_id...]\n"
    "  Remove metadata and configuration for specified OSD(s) from etcd.\n"
    "  Refuses to remove OSDs that are up or whose removal makes PGs degraded, offline or incomplete.\n"
    "  -f|--force         Remove OSDs even if they are up or PGs become degraded or offline.\n"
    "  --allow-data-loss  Remove OSDs even if PGs or objects become incomplete (DATA LOSS). Implies --force.\n"
    "  --allow-up         Remove OSDs even if they are up.\n"
    "  --dry-run          Only check if deletion is possible without data loss and\n"
    "                     redundancy degradation.\n"
    "\n"
    "vitastor-cli osd-tree [-l|--long]\n"
    "  Show current OSD tree, optionally with I/O statistics if -l is specified.\n"
    "\n"
    "vitastor-cli osds|ls-osds|ls-osd|osd-ls [-l|--long]\n"
    "  Show current OSDs as list, optionally with I/O statistics if -l is specified.\n"
    "\n"
    "vitastor-cli modify-osd [--tags tag1,tag2,...] [--reweight <number>] [--noout true/false] <osd_number>\n"
    "  Set OSD reweight, tags or noout flag.\n"
    "\n"
    "vitastor-cli pg-list|pg-ls|list-pg|ls-pg|ls-pgs|pgs [OPTIONS] [state1+state2] [^state3] [...]\n"
    "  List PGs with any of listed state filters (^ or ! in the beginning is negation). Options:\n"
    "    --pool <pool name or number>  Only list PGs of the given pool.\n"
    "    --min <min pg number>         Only list PGs with number >= min.\n"
    "    --max <max pg number>         Only list PGs with number <= max.\n"
    "    --osd 1,2,...                 Only list PGs with some data on specified OSD(s).\n"
    "  Examples:\n"
    "    vitastor-cli pg-list active+degraded\n"
    "    vitastor-cli pg-list ^active\n"
    "\n"
    "vitastor-cli create-pool|pool-create <name> (-s <pg_size>|--ec <N>+<K>) -n <pg_count> [OPTIONS]\n"
    "  Create a pool. Required parameters:\n"
    "    -s|--pg_size R   Number of replicas for replicated pools, from 1 to 64\n"
    "    --ec N+K         Number of data (N) and parity (K) chunks for erasure-coded pools, N+K from 3 to 64\n"
    "    -n|--pg_count N  PG count for the new pool (start with 10*<OSD count>/pg_size rounded to a power of 2)\n"
    "  Optional parameters:\n"
    "    --pg_minsize <number>         R or N+K minus number of failures to tolerate without downtime\n"
    "    --failure_domain host         Failure domain: host, osd or a level from placement_levels. Default: host\n"
    "    --root_node <node>            Put pool only on child OSDs of this placement tree node\n"
    "    --osd_tags <tag>[,<tag>]...   Put pool only on OSDs tagged with all specified tags\n"
    "    --block_size 128k             Put pool only on OSDs with this data block size\n"
    "    --bitmap_granularity 4k       Put pool only on OSDs with this logical sector size\n"
    "    --immediate_commit all        Put pool only on OSDs with this or larger immediate_commit (none < small < all)\n"
    "    --level_placement <rules>     Use additional failure domain rules (example: \"dc=112233\", \"\" to remove)\n"
    "    --raw_placement <rules>       Specify raw PG generation rules (see documentation for details)\n"
    "    --local_reads primary         Local read policy for replicated pools: primary, nearest or random\n"
    "    --primary_affinity_tags tags  Prefer to put primary copies on OSDs with all specified tags\n"
    "    --scrub_interval <time>       Enable regular scrubbing for this pool. Format: number + unit s/m/h/d/M/y\n"
    "    --used_for_app fs:<name>      Mark pool as used for VitastorFS with metadata in image <name>\n"
    "    --used_for_app s3:<name>      Mark pool as used for S3 location with name <name>\n"
    "    --pg_stripe_size <number>     Increase object grouping stripe\n"
    "    --max_osd_combinations 10000  Maximum number of random combinations for LP solver input\n"
    "    --creator_group <group>       User group allowed to create images in this pool.\n"
    "    --wait                        Wait for the new pool to come online\n"
    "    -f|--force                    Do not check that cluster has enough OSDs to create the pool\n"
    "  Examples:\n"
    "    vitastor-cli create-pool test_x4 -s 4 -n 32\n"
    "    vitastor-cli create-pool test_ec42 --ec 4+2 -n 32\n"
    "\n"
    "vitastor-cli modify-pool|pool-modify <id|name> [--name <new_name>] [PARAMETERS...]\n"
    "  Modify an existing pool. Modifiable parameters:\n"
    "    [-s|--pg_size <number>] [--pg_minsize <number>] [-n|--pg_count <count>]\n"
    "    [--failure_domain <level>] [--root_node <node>] [--osd_tags <tags>] [--used_for_app <type>:<name>]\n"
    "    [--max_osd_combinations <number>] [--primary_affinity_tags <tags>] [--scrub_interval <time>]\n"
    "    [--level_placement <rules>] [--raw_placement <rules>] [--creator_group <group>]\n"
    "  Non-modifiable parameters (changing them WILL lead to data loss):\n"
    "    [--block_size <size>] [--bitmap_granularity <size>]\n"
    "    [--immediate_commit <all|small|none>] [--pg_stripe_size <size>]\n"
    "  These, however, can still be modified with -f|--force.\n"
    "  See create-pool for parameter descriptions.\n"
    "  Renaming with --name fails if another pool already has the new name.\n"
    "  Examples:\n"
    "    vitastor-cli modify-pool pool_A --name pool_B\n"
    "    vitastor-cli modify-pool 2 --pg_size 4 -n 128\n"
    "\n"
    "vitastor-cli rm-pool|pool-rm [--force] <id|name>\n"
    "  Remove a pool. Refuses to remove pools with images without --force.\n"
    "\n"
    "vitastor-cli ls-pools|pool-ls|ls-pool|pools [-l] [--detail] [--sort FIELD] [-r] [-n N] [<glob> ...]\n"
    "  List pools (only matching <glob> patterns if passed).\n"
    "  -l|--long       Also report I/O statistics\n"
    "  --detail        Use list format (not table), show all details\n"
    "  --sort FIELD    Sort by specified field (see fields in --json output)\n"
    "  -r|--reverse    Sort in descending order\n"
    "  -n|--count N    Only list first N items\n"
    "\n"
    "vitastor-cli ls-users|user-ls|ls-user|list-users [<name> ...]\n"
    "  List users (only with specified names if passed).\n"
    "\n"
    "vitastor-cli modify-user|user-modify --type <type> --groups group1,group2,... <username>\n"
    "  Create or update user permissions. User names match CN of their certificates.\n"
    "  --type TYPE      Set user type: client or admin. Default is client.\n"
    "  --groups GROUPS  Set user's groups.\n"
    "\n"
    "vitastor-cli rm-user|remove-user|delete-user <username>\n"
    "  Remove a user.\n"
    "\n"
    "vitastor-cli cpubench [--json]\n"
    "  Run CPU crypto performance tests: AES-256-GCM, AES-256-XTS and xxhash3.\n"
    "\n"
    "vitastor-cli serve\n"
    "  Start HTTP server able to handle CLI commands over a REST API. Options:\n"
    "  --bind_address ADDR  Specify server IP address or addresses, separated by space. Default is 127.0.0.1.\n"
    "  --port 8080          Specify server port.\n"
    "  --api_cert FILE      Server TLS certificate.\n"
    "  --api_pkey FILE      Private key for --api_cert.\n"
    "  --cert FILE          Administrator or client certificate used by the server to access the cluster.\n"
    "  --pkey FILE          Private key for --cert.\n"
    "\n"
    "Use vitastor-cli --help <command> for command details or vitastor-cli --help --all for all details.\n"
    "\n"
    "GLOBAL OPTIONS:\n"
    "  --config_path FILE  Path to Vitastor configuration file\n"
    "  --etcd_address URL  Etcd connection address\n"
    "  --iodepth N         Send N operations in parallel to each OSD when possible (default 32)\n"
    "  --parallel_osds M   Work with M osds in parallel when possible (default 4)\n"
    "  --progress 1|0      Report progress (default 1)\n"
    "  --cas 1|0           Use CAS writes for flatten, merge, rm (default is decide automatically)\n"
    "  --color 1|0         Enable/disable colored output and CR symbols (default 1 if stdout is a terminal)\n"
    "  --json              JSON output\n"
;

// 将命令行拆成具名选项和有序的位置参数，供管理命令统一分派。
static json11::Json::object parse_args(int narg, const char *args[])
{
    // 选项按名称保存，重复指定同一键时后一次赋值生效。
    json11::Json::object cfg;
    // 首项留给命令名，后续位置参数由具体命令解释。
    json11::Json::array cmd;
    // 命令行默认报告进度，后续显式选项可以覆盖这个值。
    cfg["progress"] = "1";
    // 跳过程序名，带值选项会在本轮额外消费下一项。
    for (int i = 1; i < narg; i++)
    {
        // 这里只判断还有没有下一项，不检查它是否也以短横线开头。
        bool argHasValue = (i < narg-1);
        if (args[i][0] == '-' && args[i][1] == 'h' && args[i][2] == 0)
        {
            cfg["help"] = "1";
        }
        else if (args[i][0] == '-' && args[i][1] == 'l' && args[i][2] == 0)
        {
            cfg["long"] = "1";
        }
        // 池命令把短选项 -n 提供的数量解释为 PG 数。
        else if (args[i][0] == '-' && args[i][1] == 'n' && args[i][2] == 0)
        {
            // 缺少值时保留空串，让接收该选项的命令自行校验。
            cfg["count"] = argHasValue ? args[++i] : "";
        }
        // -p 可以指定池名或编号，具体允许哪种形式由命令决定。
        else if (args[i][0] == '-' && args[i][1] == 'p' && args[i][2] == 0)
        {
            // 消费池参数，避免它随后被当成镜像名等位置参数。
            cfg["pool"] = argHasValue ? args[++i] : "";
        }
        // -s 在镜像创建中表示容量，在池配置中对应 pg_size。
        else if (args[i][0] == '-' && args[i][1] == 's' && args[i][2] == 0)
        {
            // 保留原始字符串，镜像创建时还需解析容量单位后缀。
            cfg["size"] = argHasValue ? args[++i] : "";
        }
        else if (args[i][0] == '-' && args[i][1] == 'r' && args[i][2] == 0)
        {
            cfg["reverse"] = "1";
        }
        // 强制选项自身不带值，后面紧跟的操作对象仍需保留。
        else if (args[i][0] == '-' && args[i][1] == 'f' && args[i][2] == 0)
        {
            // 由各管理动作决定 force 可以放宽哪些检查。
            cfg["force"] = "1";
        }
        // 双短横线引出的长选项先按原名分类，再统一转换键名。
        else if (args[i][0] == '-' && args[i][1] == '-')
        {
            // 跳过两个前导字符，取得用于配置查找的选项名。
            const char *opt = args[i]+2;
            // 仅列出的开关不消费后续参数，带连字符的别名也要在这里识别。
            if (!strcmp(opt, "json") || !strcmp(opt, "wait") ||
                !strcmp(opt, "wait-list") || !strcmp(opt, "wait_list") ||
                !strcmp(opt, "long") || !strcmp(opt, "detail") || !strcmp(opt, "del") ||
                !strcmp(opt, "no-color") || !strcmp(opt, "no_color") ||
                !strcmp(opt, "readonly") || !strcmp(opt, "readwrite") ||
                !strcmp(opt, "force") || !strcmp(opt, "reverse") ||
                !strcmp(opt, "allow-data-loss") || !strcmp(opt, "allow_data_loss") ||
                !strcmp(opt, "allow-up") || !strcmp(opt, "allow_up") ||
                !strcmp(opt, "down-ok") || !strcmp(opt, "down_ok") ||
                !strcmp(opt, "with-snapshots") || !strcmp(opt, "with_snapshots") ||
                !strcmp(opt, "dry-run") || !strcmp(opt, "dry_run") ||
                !strcmp(opt, "help") || !strcmp(opt, "all") ||
                !strcmp(opt, "exact") || !strcmp(opt, "matching") || !strcmp(opt, "tree") ||
                !strcmp(opt, "writers-stopped") || !strcmp(opt, "writers_stopped"))
            {
                // 将出现过的开关记为真，下一轮继续读取命令或操作对象。
                cfg[opt] = "1";
            }
            // 其余长选项一律按带值参数读取，包括这里尚不认识的选项。
            else
            {
                // 取走下一项作为值，位于命令行末尾时写入空串。
                cfg[opt] = argHasValue ? args[++i] : "";
            }
        }
        // 未命中上述选项的参数按出现顺序交给命令分派器。
        else
        {
            // 保留各层名称的相对顺序，合并和删除都依赖起止位置。
            cmd.push_back(std::string(args[i]));
        }
    }
    // 只有用户没有给出任何位置参数时才尝试兼容旧程序名。
    if (!cmd.size())
    {
        // 启动路径可能含目录，后面只比较末尾的程序名。
        std::string exe(exe_name);
        // 先检查长度，再判断路径是否以 vitastor-rm 结尾。
        if (exe.size() >= 11 && exe.substr(exe.size()-11) == "vitastor-rm")
        {
            // 旧入口只删除 inode 数据，沿用已解析的池号和 inode 参数。
            cmd.push_back("rm-data");
        }
    }
    if (!cmd.size() || cfg["help"].bool_value())
    {
        print_help(help_text, "vitastor-cli", cmd.size() ? cmd[0].string_value() : "", cfg["all"].bool_value());
    }
    // 用同一个 command 数组承载命令名及其余位置参数。
    cfg["command"] = cmd;
    // 将尚未规范化的选项交给 run，随后再创建具体动作。
    return cfg;
}

// 根据命令构造可反复推进的动作，分派失败时直接填写结果并返回空函数。
std::function<bool(cli_result_t &)> cli_tool_t::start(json11::Json::object cfg, cli_result_t & result)
{
    // 复制位置参数数组，允许各分支去掉命令名或拆分镜像名称。
    json11::Json::array cmd = cfg["command"].array_items();
    // 只从本次分派的配置副本移除命令数组，保留调用方的原配置。
    cfg.erase("command");
    // 默认没有可执行动作，只有选中命令并完成构造后才交给事件环。
    std::function<bool(cli_result_t &)> action_cb;
    // 库调用者也可以直接传配置，访问首项前必须确认数组非空。
    if (!cmd.size())
    {
        // 缺失命令时同步报告不支持的操作，无需等待客户端就绪。
        result = { .err = EOPNOTSUPP, .text = "command is missing" };
    }
    else if (cmd[0] == "status")
    {
        // Show cluster status
        action_cb = start_status(cfg);
    }
    else if (cmd[0] == "df")
    {
        // Show pool space stats
        action_cb = start_pool_ls(cfg);
    }
    else if (cmd[0] == "ls")
    {
        // List images
        if (cmd.size() > 1)
        {
            cmd.erase(cmd.begin(), cmd.begin()+1);
            cfg["names"] = cmd;
        }
        action_cb = start_ls(cfg);
    }
    // 快照专用入口把镜像和快照合写在同一个位置参数中。
    else if (cmd[0] == "snap-create")
    {
        // Create snapshot
        // 未给名称时按空串校验，避免越过位置参数数组。
        std::string name = cmd.size() > 1 ? cmd[1].string_value() : "";
        // 以第一个 @ 为分界，后续内容整体作为快照名。
        int pos = name.find('@');
        // 缺少分隔符或分隔符后没有字符时，无法确定新快照名。
        if (pos == std::string::npos || pos == name.length()-1)
        {
            // 直接返回参数错误，不让空快照名落入普通镜像创建路径。
            result = (cli_result_t){ .err = EINVAL, .text = "Please specify new snapshot name after @" };
        }
        else
        {
            // 分隔符前的名称用于定位需要创建快照的镜像。
            cfg["image"] = name.substr(0, pos);
            // 去掉分隔符，以创建动作读取的独立字段传递快照名。
            cfg["snapshot"] = name.substr(pos + 1);
            // 与显式指定 snapshot 的 create 共用后续元数据事务。
            action_cb = start_create(cfg);
        }
    }
    // 普通创建入口也接受独立的 snapshot 选项。
    else if (cmd[0] == "create")
    {
        // Create image/snapshot
        // 没有位置参数时保留 API 请求已经提供的 image 字段。
        if (cmd.size() > 1)
        {
            // 命令行给出的镜像名优先于同名配置项。
            cfg["image"] = cmd[1];
        }
        // 由创建动作解析容量、父层和快照选项并推进条件写入。
        action_cb = start_create(cfg);
    }
    // 修改入口需要区分当前镜像名与可选的新名称。
    else if (cmd[0] == "modify")
    {
        // Modify image
        // 仅在给出位置参数时替换请求中的目标镜像。
        if (cmd.size() > 1)
        {
            // 用原名查找待修改配置，重命名目标仍由 rename 提供。
            cfg["image"] = cmd[1];
        }
        // 交给修改动作检查变更条件，并按需处理缩容涉及的数据。
        action_cb = start_modify(cfg);
    }
    // 按 inode 清除数据的入口不走镜像层关系调整流程。
    else if (cmd[0] == "rm-data")
    {
        // Delete inode data
        // 由删除动作解析池号、inode 和以字节计的偏移范围。
        action_cb = start_rm_data(cfg);
    }
    // 删除 OSD 元数据时可以在一次命令中给出多个编号。
    else if (cmd[0] == "rm-osd")
    {
        // Delete OSD metadata from etcd
        // 无位置参数时保留请求原有的单个编号或编号数组。
        if (cmd.size() > 1)
        {
            // 去掉命令名，避免将它也转换成待删除的 OSD 编号。
            cmd.erase(cmd.begin(), cmd.begin()+1);
            // 将其余全部位置参数交给删除动作统一检查。
            cfg["osd_id"] = cmd;
        }
        // 由动作评估移除影响，并根据 dry_run 决定是否写入变更。
        action_cb = start_rm_osd(cfg);
    }
    // 单独合并层数据时由调用者指定范围，可另外指定写入目标层。
    else if (cmd[0] == "merge-data")
    {
        // Merge layer data without affecting metadata
        // 命令行按父层到子层的顺序提供合并边界。
        if (cmd.size() > 1)
        {
            // 起始层也是未指定 target 时合并动作采用的目标层。
            cfg["from"] = cmd[1];
            // 第二个位置参数存在时才覆盖配置中的终止层。
            if (cmd.size() > 2)
                // 终止层用于沿父链核对待合并的范围。
                cfg["to"] = cmd[2];
        }
        // 构造数据合并动作，父子关系变更由更上层的命令负责。
        action_cb = start_merge(cfg);
    }
    // 展平需要先将祖先数据合入目标，再尝试解除父层引用。
    else if (cmd[0] == "flatten")
    {
        // Merge layer data without affecting metadata
        // API 可直接提供 image，命令行则从首个位置参数取目标层。
        if (cmd.size() > 1)
        {
            // 此层既是合并的写入目标，也是随后要脱离父链的镜像。
            cfg["image"] = cmd[1];
        }
        // 展平动作负责在合并结束后复查配置版本并调用 change_parent。
        action_cb = start_flatten(cfg);
    }
    // 数据复制入口还接受传统的键值对位置参数。
    else if (cmd[0] == "dd")
    {
        // Read or write to/from cluster
        // 按出现顺序扫描全部位置参数，后面的同名键覆盖前面的值。
        for (int i = 0; i < cmd.size(); i++)
        {
            // 取出当前参数的字符串形式，保留文件名和镜像名原文。
            auto arg = cmd[i].string_value();
            // 只在第一个等号处分割，值中仍可包含等号。
            ssize_t p = arg.find("=");
            // 没有等号的项不会写入配置，命令名本身也在此跳过。
            if (p != std::string::npos)
            {
                // 将位置参数转换为与长选项共用的配置键值。
                cfg[arg.substr(0, p)] = arg.substr(p+1);
            }
        }
        // 由复制动作解析输入输出端和块大小等传输参数。
        action_cb = start_dd(cfg);
    }
    // 删除镜像时先区分按名称集合选择与按父子链范围选择。
    else if (cmd[0] == "rm")
    {
        // Remove multiple snapshots and rebase their children
        // names 数组优先级最高，其中每项都按完整镜像名解释。
        if (cfg["names"].is_array())
        {
            // 批量删除动作统一从 globs 取得候选名称。
            cfg["globs"] = cfg["names"];
            // 去掉已转换的原始字段，避免继续传入后续子命令。
            cfg.erase("names");
            // 强制逐字比较，名称中的星号和问号也按普通字符匹配。
            cfg["exact"] = true;
            // 显式关闭模式选择，消除请求中可能同时给出的匹配标志。
            cfg["matching"] = false;
            // 复用批量删除流程，将选中的镜像组织成待删除的链。
            action_cb = start_rm_wildcard(cfg);
        }
        // matching 本身为数组时，其中保存的是 API 提供的匹配模式。
        else if (cfg["matching"].is_array())
        {
            // 在 matching 改成布尔值前先保存完整模式列表。
            cfg["globs"] = cfg["matching"];
            // 关闭全名比较，使批量删除动作调用通配符匹配器。
            cfg["exact"] = false;
            // 将数组形式的输入转换成表示选择方式的标志。
            cfg["matching"] = true;
            // 对匹配到的镜像分链删除并汇总各链的处理结果。
            action_cb = start_rm_wildcard(cfg);
        }
        // 命令行通过开关选择批量删除，实际名称或模式跟在命令名后。
        else if (cfg["exact"].bool_value() || cfg["matching"].bool_value())
        {
            // 排除首项 rm，避免把命令名当成一个待删除的镜像名。
            cmd.erase(cmd.begin(), cmd.begin()+1);
            // 保留所有候选项，交给批量动作遍历当前镜像配置。
            cfg["globs"] = cmd;
            // 具体比较方式取决于 exact，两个开关同时为真时采用全名比较。
            action_cb = start_rm_wildcard(cfg);
        }
        // 未启用集合选择时，位置参数描述同一父子链上的删除范围。
        else
        {
            // 缺少位置参数时沿用请求显式提供的 from 和 to。
            if (cmd.size() > 1)
            {
                // 从起始层开始确定需要移除的连续层。
                cfg["from"] = cmd[1];
                // 未给终止层且配置中也为空时，删除动作会将其补为起始层。
                if (cmd.size() > 2)
                    // 指定终止层后，删除动作还要验证它与起始层的父子关系。
                    cfg["to"] = cmd[2];
            }
            // 由单链删除动作合并必要数据、调整子层引用并清除源层。
            action_cb = start_rm(cfg);
        }
    }
    else if (cmd[0] == "describe")
    {
        // Describe unclean objects
        action_cb = start_describe(cfg);
    }
    else if (cmd[0] == "raw-ls")
    {
        // Run raw listings
        action_cb = start_raw_ls(cfg);
    }
    // 修复命令可能删除指定 OSD 上的不一致副本或分片。
    else if (cmd[0] == "fix")
    {
        // Fix inconsistent objects (by deleting some copies)
        // 将对象范围、故障 OSD 和复查选项交给修复动作核对。
        action_cb = start_fix(cfg);
    }
    // 新 OSD 需要先在集群元数据中占用一个编号。
    else if (cmd[0] == "alloc-osd")
    {
        // Allocate a new OSD number
        // 通过条件事务预留统计键，编号冲突时由分配动作另选编号。
        action_cb = start_alloc_osd(cfg);
    }
    else if (cmd[0] == "osd-tree")
    {
        // Print OSD tree
        cfg["as_tree"] = true;
        action_cb = start_osd_tree(cfg);
    }
    else if (cmd[0] == "osds" || cmd[0] == "ls-osds" || cmd[0] == "ls-osd" || cmd[0] == "osd-ls")
    {
        // Print OSD list
        action_cb = start_osd_tree(cfg);
    }
    // 单个 OSD 的配置变更使用 osd_num 定位目标。
    else if (cmd[0] == "modify-osd")
    {
        // Modify OSD configuration
        // 命令行给出编号时覆盖配置值，否则沿用 API 字段。
        if (cmd.size() > 1)
            // 保留编号原值，由修改动作转换成整数。
            cfg["osd_num"] = cmd[1];
        // 由修改动作区分未指定的属性与需要设置或清空的属性。
        action_cb = start_modify_osd(cfg);
    }
    else if (cmd[0] == "pg-list" || cmd[0] == "pg-ls" || cmd[0] == "list-pg" || cmd[0] == "ls-pg" || cmd[0] == "ls-pgs" || cmd[0] == "pgs")
    {
        // Modify OSD configuration
        if (cmd.size() > 1)
        {
            cmd.erase(cmd.begin(), cmd.begin()+1);
            cfg["pg_state"] = cmd;
        }
        action_cb = start_pg_list(cfg);
    }
    // 两种建池命令名共用同一套参数校验和配置写入流程。
    else if (cmd[0] == "create-pool" || cmd[0] == "pool-create")
    {
        // Create a new pool
        // 显式 name 优先，仅在它缺失或为空值时才采用位置参数。
        if (cmd.size() > 1 && cfg["name"].is_null())
        {
            // 将新池名称放入即将校验的池配置。
            cfg["name"] = cmd[1];
        }
        // 由建池动作写入池配置，指定 wait 时还会定时检查 PG 是否活跃。
        action_cb = start_pool_create(cfg);
    }
    // 修改池时需要分别保留现有池标识和可选的新池名。
    else if (cmd[0] == "modify-pool" || cmd[0] == "pool-modify")
    {
        // Modify existing pool
        // 命令行位置参数优先指定当前要修改的池。
        if (cmd.size() > 1)
        {
            // 将原池名或编号写入 pool，保留 name 供重命名使用。
            cfg["pool"] = cmd[1];
        }
        // 将新参数与原池配置的兼容性检查交给修改动作。
        action_cb = start_pool_modify(cfg);
    }
    // 删除池的两种命令别名都接受池名或编号。
    else if (cmd[0] == "rm-pool" || cmd[0] == "pool-rm")
    {
        // Remove existing pool
        // 只有提供了位置参数才替换请求原有的池标识。
        if (cmd.size() > 1)
        {
            // 删除动作使用 pool 查找要从配置中移除的条目。
            cfg["pool"] = cmd[1];
        }
        // 由删除动作检查池中镜像及强制选项，再决定能否修改池配置。
        action_cb = start_pool_rm(cfg);
    }
    else if (cmd[0] == "ls-pool" || cmd[0] == "pool-ls" || cmd[0] == "ls-pools" || cmd[0] == "pools")
    {
        // Show pool list
        cfg["show_recovery"] = 1;
        if (cmd.size() > 1)
        {
            cmd.erase(cmd.begin(), cmd.begin()+1);
            cfg["names"] = cmd;
        }
        action_cb = start_pool_ls(cfg);
    }
    else if (cmd[0] == "user-ls" || cmd[0] == "ls-user" || cmd[0] == "ls-users" || cmd[0] == "list-users")
    {
        // List users
        if (cmd.size() > 1)
        {
            cmd.erase(cmd.begin(), cmd.begin()+1);
            cfg["names"] = cmd;
        }
        action_cb = start_user_ls(cfg);
    }
    // 创建和更新用户都通过同一份用户配置完成。
    else if (cmd[0] == "modify-user" || cmd[0] == "user-modify")
    {
        // Create/update user
        // 位置参数存在时用它指定用户，否则保留 API 中的 name。
        if (cmd.size() > 1)
        {
            // 用户名用于构造对应的 etcd 用户配置键。
            cfg["name"] = cmd[1];
        }
        // 交给用户修改动作读取现有配置并处理并发写入冲突。
        action_cb = start_modify_user(cfg);
    }
    // 三种用户删除别名均复用用户配置修改动作。
    else if (cmd[0] == "rm-user" || cmd[0] == "remove-user" || cmd[0] == "delete-user")
    {
        // Remove user
        // 删除请求也允许直接通过配置中的 name 指定用户。
        if (cmd.size() > 1)
        {
            // 命令行给出的用户名确定要删除的配置键。
            cfg["name"] = cmd[1];
        }
        // 强制选择删除分支，避免把删除请求解释为更新用户属性。
        cfg["remove"] = true;
        // 修改动作读取 remove 后构造对应的用户删除事务。
        action_cb = start_modify_user(cfg);
    }
    // 服务入口将同一套管理动作提供给后续 HTTP 请求。
    else if (cmd[0] == "serve")
    {
        // Start HTTP server
        // 服务器动作持有外层工具对象，各请求另建上下文并借用其客户端。
        action_cb = start_serve(cfg);
    }
    else if (cmd[0] == "cpubench")
    {
        action_cb = start_cpubench(cfg);
    }
    // 所有已知命令及别名均未匹配时，不创建事件环动作。
    else
    {
        // 将无法识别的命令名写入同步错误，供调用者直接应答。
        result = { .err = EOPNOTSUPP, .text = "unknown command: "+cmd[0].string_value() };
    }
    // 非空函数仍可能在首次推进时报告参数错误，最终状态由动作给出。
    return action_cb;
}

// 用命令行自己的事件环驱动一个管理动作，并将最终错误码交还 main。
static int run(cli_tool_t *p, json11::Json::object cfg)
{
    // 同一个结果对象接收分派阶段的错误或异步完成时复制的结果。
    cli_result_t result = {};
    // 标明由独立命令行消费结果，供动作区分直接输出与库调用。
    p->is_command_line = true;
    // 先规范化配置键并读取并行度，动作和客户端随后使用这份配置。
    p->parse_config(cfg);
    // 此时客户端尚未创建，实际依赖集群状态的工作留到动作推进时执行。
    auto action_cb = p->start(cfg, result);
    // 同步分派失败时直接保留错误，跳过客户端创建和事件等待。
    if (action_cb != NULL)
    {
        // Create client
        // 为客户端保留完整配置，命令分派时对副本的改动不会带到这里。
        json11::Json cfg_j = cfg;
        // 创建本次命令独占的事件环，承载客户端和管理动作的回调。
        p->ringloop = new ring_loop_t(RINGLOOP_DEFAULT_SIZE);
        // 将文件描述符事件和定时器接入同一事件环。
        p->epmgr = new epoll_manager_t(p->ringloop);
        // 客户端借用事件环和定时器，后续销毁时需要先释放客户端。
        p->cli = cluster_client_t::create(p->ringloop, p->epmgr->tfd, cfg_j);
        // 安排客户端就绪后的动作推进，当前调用只负责注册完成通知。
        p->loop_and_wait(action_cb, [&](const cli_result_t & r)
        {
            // 完成回调返回后结果所属的 looper 会释放，先复制到外层。
            result = r;
            // 清空外层动作句柄，通知下面的等待循环命令已经结束。
            action_cb = NULL;
            // 完成分支不会再走消费者末尾的提交，在此送出剩余待提交项。
            p->ringloop->submit();
        });
        // Loop until it completes
        // 只要完成回调尚未清空句柄，就继续驱动客户端和命令。
        while (action_cb != NULL)
        {
            // 派发已完成的 I/O 和消费者回调，本轮内就可能交付最终结果。
            p->ringloop->loop();
            // 重新检查完成标志，避免命令已结束却继续阻塞等待事件。
            if (action_cb != NULL)
                // 动作仍有后续阶段时，等待下一批事件到达。
                p->ringloop->wait();
        }
        // Destroy the client
        // 在事件设施仍可用时等待客户端同步收尾，保留动作已经给出的结果。
        p->cli->flush();
        // 先销毁仍持有事件环和定时器引用的客户端。
        delete p->cli;
        // 客户端退出后再释放其使用的事件管理器。
        delete p->epmgr;
        // 最后释放底层事件环，结束本次命令的事件处理。
        delete p->ringloop;
        // 工具对象还要返回 main，清除其中已经失效的三个资源指针。
        p->cli = NULL;
        p->epmgr = NULL;
        p->ringloop = NULL;
    }
    // Print result
    fflush(stderr);
    fflush(stdout);
    if (p->json_output && !result.data.is_null())
    {
        printf("%s\n", result.data.dump().c_str());
    }
    else if (p->json_output && result.err)
    {
        printf("%s\n", json11::Json(json11::Json::object {
            { "error_code", result.err },
            { "error_text", result.text },
        }).dump().c_str());
    }
    else if (result.text != "")
    {
        fprintf(result.err ? stderr : stdout, result.text[result.text.size()-1] == '\n' ? "%s" : "%s\n", result.text.c_str());
    }
    // 即使结构化结果携带部分进度，也按原始错误码返回命令状态。
    return result.err;
}

// 独立命令行入口负责创建和释放一次管理操作的工具对象。
int main(int narg, const char *args[])
{
    setvbuf(stdout, NULL, _IONBF, 0);
    setvbuf(stderr, NULL, _IONBF, 0);
    // 参数解析可能依赖旧程序名选择默认命令，必须先保存启动名称。
    exe_name = args[0];
    // 本次执行使用独立的配置、等待计数和事务响应槽。
    cli_tool_t *p = new cli_tool_t();
    // 解析参数后同步驱动管理动作，直到分派失败或完成回调交付结果。
    int r = run(p, parse_args(narg, args));
    // run 已结束事件处理，工具对象不再被本次命令的回调使用。
    delete p;
    // 将管理动作的错误码作为进程返回值交给调用方。
    return r;
}
