# 12　两个管理员同时建同名镜像会怎样？

[上一篇](11-loop.md) · [目录](README.md) · [下一篇](13-devices.md)

[交接依据](architecture.md#arrows)　/　[A vitastor-cli 详图](images/role-A.svg)　/　[A1 镜像创建](architecture.md#layer-a1)　｜　相关角色　[etcd 契约](architecture.md#role-k)

[![Vitastor 系统定位 · vitastor-cli](images/loc-12.svg)](images/loc-12.svg)

把镜像名、镜像编号和可选的父镜像看成一组必须相互吻合的记录。两个进程可能同时读到同一空闲编号。只依靠进程内锁，另一个客户端仍可能抢先完成。

[![A1 镜像创建 · 事务失败后，名字键是否已有值](images/12.svg)](images/12.svg)

一次比较失败可能由不同的键引起。先看失败响应里第一项查到的名字键，再判断是否要核对父镜像版本。错误码由这些结果共同决定。

从[把请求发出和事务响应分开](../../src/cmd/cli_create.cpp#L300)进入。关键判断见[从失败分支取证](../../src/cmd/cli_create.cpp#L317)。

## 1　把请求发出和事务响应分开

**[把请求发出和事务响应分开 · cli_create.cpp L300–315](../../src/cmd/cli_create.cpp#L300)**

<a href="../../src/cmd/cli_create.cpp#L300">

```cpp
            extract_next_id(parent->etcd_result["responses"][0]);
            // 将新配置、名称索引和最大编号作为一次条件事务提交。
            attempt_create();
            // 切换到写入等待点，此时尚不能向调用方报告创建成功。
            state = 3;
resume_3:
            // 等待条件事务回调填好成功标志或失败分支的查询结果。
            if (parent->waiting > 0)
                return;
            // 通信错误直接交回上游，此处不按普通比较冲突重新取号。
            if (parent->etcd_err.err)
            {
                result = parent->etcd_err;
                state = 100;
                return;
            }
```

</a>

选出候选编号后发起操作，保存状态 3。回到此处时 waiting 仍为正就继续等待。通信错误有独立出口，不能把服务不可达当成一次可重算的编号冲突。

## 2　从失败分支取证

**[从失败分支取证 · cli_create.cpp L317–346](../../src/cmd/cli_create.cpp#L317)**

<a href="../../src/cmd/cli_create.cpp#L317">

```cpp
    if (!parent->etcd_result["succeeded"].bool_value())
    {
        // 第一项读到目标名称索引说明名称已被占用，换编号也无法解决。
        if (parent->etcd_result["responses"][0]["response_range"]["kvs"].array_items().size() > 0)
        {
            result = (cli_result_t){ .err = EEXIST, .text = "Image "+image_name+" already exists" };
            state = 100;
            return;
        }
        // 只有克隆事务在失败分支中追加了第二项父配置查询。
        if (new_parent_id)
        {
            // 解码本次比较失败时看到的父配置及其修订号。
            auto kv = parent->cli->st_cli->parse_etcd_kv(parent->etcd_result["responses"][1]["response_range"]["kvs"][0]);
            // 父配置缺失或版本推进时返回 EAGAIN，让上游重新确认父层。
            if (kv.value.is_null() || kv.mod_revision > new_parent_mod_rev)
            {
                result = (cli_result_t){ .err = EAGAIN, .text = "Parent image "+kv.value["name"].string_value()+" modified during creation" };
                state = 100;
                return;
            }
        }
    }
// 未发现占名或父层失效时继续取号，只有比较全部通过才退出循环。
} while (!parent->etcd_result["succeeded"].bool_value());
// Save into inode_config for library users to be able to take it from there immediately
// 用成功事务的修订号标记新配置，供后续修改进行版本比较。
new_cfg.mod_revision = parent->etcd_result["header"]["revision"].uint64_value();
// 立即更新本地编号表、名称表和同名观察者，无需等待远端变更通知。
parent->cli->st_cli->insert_inode_config(new_cfg);
```

</a>

名称键已经存在时直接返回冲突。若使用父镜像，还要核对它是否消失或已被修改。成功后才把响应头的修订号装入新配置并插入客户端视图，避免本地先承诺一个没有提交的名称。

**换一个条件推演**　让名称保持空闲，仅修改父镜像版本。比较事务也会失败，但第一份范围结果为空。若把所有失败统一翻译成重名，重试者就会忽略真正过期的父镜像信息。

对照[把请求发出和事务响应分开](../../src/cmd/cli_create.cpp#L300)，再回到[A1 镜像创建](architecture.md#layer-a1)。

## 回到调用现场

创建事务返回失败，是否一定是同名冲突？

先查返回的名称记录，再看父镜像是否变化。前者会返回 EEXIST，后者可能返回 EAGAIN。没有这些终止条件才有机会继续循环。

## 本章源码

- **065-资源池配置与创建**　[cli_pool_cfg.cpp](../../src/cmd/cli_pool_cfg.cpp#L9) · [cli_pool_cfg.h](../../src/cmd/cli_pool_cfg.h#L10) · [cli_pool_create.cpp](../../src/cmd/cli_pool_create.cpp#L16)
- **066-资源池变更和删除**　[cli_pool_modify.cpp](../../src/cmd/cli_pool_modify.cpp#L13) · [cli_pool_rm.cpp](../../src/cmd/cli_pool_rm.cpp#L13)
- **067-OSD和用户状态变更**　[cli_alloc_osd.cpp](../../src/cmd/cli_alloc_osd.cpp#L13) · [cli_modify_osd.cpp](../../src/cmd/cli_modify_osd.cpp#L12) · [cli_modify_user.cpp](../../src/cmd/cli_modify_user.cpp#L10) · [cli_rm_osd.cpp](../../src/cmd/cli_rm_osd.cpp#L15)
- **068-管理命令接入和异步完成**　[cli.cpp](../../src/cmd/cli.cpp#L18) · [cli.h](../../src/cmd/cli.h#L15) · [cli_common.cpp](../../src/cmd/cli_common.cpp#L10)
- **069-管理服务请求转发**　[cli_serve.cpp](../../src/cmd/cli_serve.cpp#L18)
- **070-镜像创建与属性修改**　[cli_create.cpp](../../src/cmd/cli_create.cpp#L25) · [cli_modify.cpp](../../src/cmd/cli_modify.cpp#L11)
- **071-快照合并与扁平化**　[cli_merge.cpp](../../src/cmd/cli_merge.cpp#L9) · [cli_flatten.cpp](../../src/cmd/cli_flatten.cpp#L10)
- **072-镜像删除与对象清理**　[cli_rm.cpp](../../src/cmd/cli_rm.cpp#L46) · [cli_rm_data.cpp](../../src/cmd/cli_rm_data.cpp#L8) · [cli_rm_wildcard.cpp](../../src/cmd/cli_rm_wildcard.cpp#L11)
- **073-副本修复**　[cli_fix.cpp](../../src/cmd/cli_fix.cpp#L11) · [cli_fix.h](../../src/cmd/cli_fix.h#L10)

**关联阅读**　[17　卷已经创建，为什么 Pod 还看不见？](17-csi.md)　·　[回到 vitastor-cli](architecture.md#role-a)

[上一篇](11-loop.md) · [目录](README.md) · [下一篇](13-devices.md)
