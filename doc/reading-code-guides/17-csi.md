# 17　卷已经创建，为什么 Pod 还看不见？

[上一篇](16-files.md) · [目录](README.md) · [返回总图](README.md)

[交接依据](architecture.md#arrows)　/　[I CSI 详图](images/role-I.svg)　/　[I1 服务接口](architecture.md#layer-i1)　｜　相关角色　[vitastor-cli](architecture.md#role-a)　·　[块设备前端](architecture.md#role-b)

[![Vitastor 系统定位 · CSI](images/loc-17.svg)](images/loc-17.svg)

控制器解决卷的身份和容量，节点端解决设备或文件系统如何呈现给工作负载。把同一卷的名称、暂存路径和 Pod 目标路径并排列出来，就能区分创建、暂存与发布失败。

[![I1 服务接口 · 原镜像能否覆盖申请容量](images/17.svg)](images/17.svg)

只讨论控制器已识别重名错误并成功查到旧镜像的情况。复用卷与节点挂载分属两个调用，即使复用成功，也要等节点发布后才能从目标路径访问。

从[重试创建时验证容量](../../csi/src/controllerserver.go#L323)进入。对照[把暂存点绑定给工作负载](../../csi/src/nodeserver.go#L1600)。

## 1　重试创建时验证容量

**[重试创建时验证容量 · controllerserver.go L323–351](../../csi/src/controllerserver.go#L323)**

<a href="../../csi/src/controllerserver.go#L323">

```go
_, err = invokeCLI(ctxVars, args)
// 创建失败后区分可回查的同名镜像与其他错误。
if (err != nil)
{
    // 仅当已存在提示出现在错误文本首字符之后才进入复用判断。
    if (strings.Index(err.Error(), "already exists") > 0)
    {
        // 按目标名称回查镜像，并要求至少返回一个条目。
        inodeCfg, err := invokeList(ctxVars, volName, true)
        // 回查失败时无法确认已有镜像是否满足容量要求。
        if (err != nil)
        {
            // 返回查询错误，保留后端已有镜像。
            return nil, err
        }
        // 只比较首条镜像的字节容量，未核对父快照或所属池。
        if (inodeCfg[0].Size < uint64(volSize))
        {
            // 同名镜像过小时拒绝复用，这里不会自动扩容。
            return nil, status.Error(codes.Internal, "image "+volName+" is already created, but size is less than expected")
        }
    }
    // 未识别为同名冲突的错误不尝试回查。
    else
    {
        // 将创建失败原因直接返回给 CSI 调用方。
        return nil, err
    }
}
```

</a>

代码对错误字符串中 already exists 的位置有明确判断，索引必须大于零。命中才走二次查询。查询失败、容量不足和其他错误各有返回路径，因此不能把任意创建失败都视作可重试成功。

**换一个条件推演**　申请 8 GiB，分别代入已有 4 GiB 和 8 GiB。后者只能越过容量检查。若暂存路径仍未就绪，就算控制器已返回卷标识，Pod 的目标目录也没有完成绑定。

对照[把暂存点绑定给工作负载](../../csi/src/nodeserver.go#L1600)，再回到[I1 服务接口](architecture.md#layer-i1)。

## 2　把暂存点绑定给工作负载

**[把暂存点绑定给工作负载 · nodeserver.go L1600–1613](../../csi/src/nodeserver.go#L1600)**

<a href="../../csi/src/nodeserver.go#L1600">

```go
execArgs := []string{"--bind", stagingTargetPath, targetPath}
// 按本次发布请求决定 Pod 侧是否需要只读挂载。
if (req.GetReadonly())
{
    // 把只读选项加到绑定操作，不改变其他 Pod 的发布参数。
    execArgs = append(execArgs, "-o", "ro")
}
// 构造本次绑定挂载命令，实际执行留到读取结果时。
cmd := exec.Command("mount", execArgs...)
// 让挂载工具的标准错误直接输出到节点插件的错误流。
cmd.Stderr = os.Stderr
klog.Infof("binding volume %v (%v) from %v to %v", volName, ctxVars["configPath"], stagingTargetPath, targetPath)
// 启动并等待绑定命令退出，收集标准输出作为失败时的补充信息。
out, err := cmd.Output()
```

</a>

节点把 stagingTargetPath 和 targetPath 作为两个独立的路径参数，按请求追加只读选项。真正执行挂载后仍须检查返回错误。排查时按控制器中的镜像记录、节点暂存点、目标挂载点依次核实。

## 回到调用现场

上一次创建成功但应答丢了，重新申请的容量更大，能否只凭同名就复用？

不能。此分支还会读取原镜像大小，已有容量小于请求值就明确返回错误。即使容量满足，也要另查节点是否成功完成挂载。

## 本章源码

- **089-CSI服务与卷控制**　[vitastor-csi.go](../../csi/vitastor-csi.go#L15) · [config.go](../../csi/src/config.go#L7) · [controllerserver.go](../../csi/src/controllerserver.go#L25) · [grpc.go](../../csi/src/grpc.go#L36) · [identityserver.go](../../csi/src/identityserver.go#L17) · [server.go](../../csi/src/server.go#L11)
- **090-CSI节点挂载与回收**　[nodeserver.go](../../csi/src/nodeserver.go#L34)
- **091-CSI命令参数与卷标识**　[utils.go](../../csi/src/utils.go#L28)

**关联阅读**　[13　块设备前端什么时候可以提交写入？](13-devices.md)　·　[回到 CSI](architecture.md#role-i)

[上一篇](16-files.md) · [目录](README.md) · [返回总图](README.md)
