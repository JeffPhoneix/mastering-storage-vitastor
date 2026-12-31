// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

package vitastor

import (
    "context"
    "encoding/json"
    "fmt"
    "strings"
    "os"
    "io/ioutil"

    "github.com/kubernetes-csi/csi-lib-utils/protosanitizer"
    "k8s.io/klog"

    "google.golang.org/grpc/codes"
    "google.golang.org/grpc/status"
    "google.golang.org/protobuf/types/known/timestamppb"

    "github.com/container-storage-interface/spec/lib/go/csi"
)

// 用二进制倍率将卷容量统一换算为字节。
const (
    // 每 KiB 包含 1024 字节。
    KB int64 = 1024
    // 创建卷时以一个 MiB 为容量对齐单位。
    MB int64 = 1024 * KB
    // 未指定容量范围时采用一个 GiB。
    GB int64 = 1024 * MB
    // 按相同倍率定义一个 TiB 的字节数。
    TB int64 = 1024 * GB
)

// 描述镜像索引中的卷编号与所属池，本文件的查询流程未使用该类型。
type InodeIndex struct
{
    // 保存索引记录中的镜像编号。
    Id uint64 `json:"id"`
    // 标明镜像编号所属的存储池。
    PoolId uint64 `json:"pool_id"`
}

// 接收镜像列表的 JSON 条目，供容量核对和快照响应使用。
type InodeConfig struct
{
    // 镜像全名包含前缀，快照条目还带有快照后缀。
    Name string `json:"name"`
    // 以字节记录镜像容量，未解出该字段时保留零值。
    Size uint64 `json:"size,omitempty"`
    // 记录父镜像所属池，当前控制器不据此检查来源。
    ParentPool uint64 `json:"parent_pool,omitempty"`
    // 记录父镜像编号，重复创建时未比较此字段。
    ParentId uint64 `json:"parent_id,omitempty"`
    // 记录镜像只读属性，当前快照应答未用它判断就绪。
    Readonly bool `json:"readonly,omitempty"`
    // 快照响应将此值作为时间戳秒数，缺失时为零。
    CreateTs uint64 `json:"create_ts,omitempty"`
}

// 承接 CSI 控制器请求，将卷和快照操作转换为后端调用。
type ControllerServer struct
{
    // 嵌入启动时创建的驱动，与身份及节点服务共享配置。
    *Driver
}

// NewControllerServer create new instance controller
// 为服务注册构造绑定到当前驱动的控制器。
func NewControllerServer(driver *Driver) *ControllerServer
{
    // 返回可直接注册到 gRPC 的控制器实例。
    return &ControllerServer{
        // 保留传入的驱动指针，避免复制启动配置。
        Driver: driver,
    }
}

// 从存储类参数或已有卷标识提取连接配置，并检查地址条目。
func GetConnectionParams(params map[string]string) (map[string]string, error)
{
    // 单独收集需要跨请求保留的配置，避免照搬全部输入参数。
    ctxVars := make(map[string]string)
    // 优先使用调用方指定的集群配置文件。
    configPath := params["configPath"]
    // 没有指定路径时采用驱动约定的默认位置。
    if (configPath == "")
    {
        // 后续控制器和节点操作都可按此路径重新读取集群配置。
        configPath = "/etc/vitastor/vitastor.conf"
    }
    // 把实际选定的路径保存在返回参数中。
    ctxVars["configPath"] = configPath
    // 非空文件系统标识会使后续请求进入共享目录路径。
    if (params["vitastorfs"] != "")
    {
        // 保留文件系统名称，供节点选择对应的 NFS 挂载。
        ctxVars["vitastorfs"] = params["vitastorfs"]
    }
    // 用动态字段接收地址字符串或数组等不同 JSON 类型。
    config := make(map[string]interface{})
    // 打开当前请求选定的配置文件检查集群地址。
    configFD, err := os.Open(configPath)
    // 文件不可访问时无法继续判断连接参数。
    if (err != nil)
    {
        // 将打开文件的原始错误交回调用者。
        return nil, err
    }
    // 后续无论校验成功还是提前返回都关闭配置文件。
    defer configFD.Close()
    // 读取文件内容，此处未单独处理读取错误。
    data, _ := ioutil.ReadAll(configFD)
    // 解码结果交给后面的地址检查，解析错误未直接返回。
    json.Unmarshal(data, &config)
    // Check etcd URL in the config, but do not use the explicit etcdUrl
    // parameter for CLI calls, otherwise users won't be able to later
    // change them - storage class parameters are saved in volume IDs
    // 临时收集地址条目，仅用于检查配置是否提供地址。
    var etcdUrl []string
    // 按地址字段的实际类型选择拆分或遍历方式。
    switch config["etcd_address"].(type)
    {
    // 单个字符串也可以承载逗号分隔的多个地址。
    case string:
        // 去除整个地址串首尾的空白。
        url := strings.TrimSpace(config["etcd_address"].(string))
        // 全为空白的字符串不产生地址条目。
        if (url != "")
        {
            // 按逗号拆分地址，未逐项检查空串或连通性。
            etcdUrl = strings.Split(url, ",")
        }
    // 已是字符串切片时直接使用现有条目。
    case []string:
        // 沿用切片中的地址，避免再次拆分。
        etcdUrl = config["etcd_address"].([]string)
    // 普通 JSON 数组会被解码为动态类型切片。
    case []interface{}:
        // 逐项筛选数组中可作为字符串读取的地址。
        for _, url := range config["etcd_address"].([]interface{})
        {
            // 尝试取得当前条目的字符串值。
            s, ok := url.(string)
            // 忽略非字符串元素，空字符串仍可进入列表。
            if (ok)
            {
                // 累积本轮识别出的地址供最终长度检查。
                etcdUrl = append(etcdUrl, s)
            }
        }
    }
    // 没有收集到任何地址条目时拒绝该配置。
    if (len(etcdUrl) == 0)
    {
        // 返回参数错误并指出缺少地址的配置文件。
        return nil, status.Error(codes.InvalidArgument, "etcd_address is missing in "+configPath)
    }
    // 只返回配置路径和可选文件系统名，后续调用重新读取地址。
    return ctxVars, nil
}

// 统一为镜像管理操作补充集群配置并取得命令输出。
func invokeCLI(ctxVars map[string]string, args []string) ([]byte, error)
{
    // 只有上下文携带非空路径时才覆盖工具的默认配置。
    if (ctxVars["configPath"] != "")
    {
        // 追加本次操作应读取的配置文件路径。
        args = append(args, "--config_path", ctxVars["configPath"])
    }
    // 同步等待管理工具退出，失败详情由系统调用封装成错误。
    stdout, _, err := system("/usr/bin/vitastor-cli", args...)
    // 将标准输出交给列表解析等调用方，同时保留执行错误。
    return stdout, err
}

// Create the volume
// 根据容量、访问方式和可选快照来源创建镜像或分配目录卷标识。
func (cs *ControllerServer) CreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error)
{
    klog.Infof("received controller create volume request %+v", protosanitizer.StripSecrets(req))
    // 先排除空请求，避免后续直接访问其参数。
    if (req == nil)
    {
        // 明确告知调用方必须提供创建请求。
        return nil, status.Errorf(codes.InvalidArgument, "request cannot be empty")
    }
    // 缺少卷名时无法形成可重复定位的后端名称。
    if (req.GetName() == "")
    {
        // 在读取集群配置前拒绝无名卷。
        return nil, status.Error(codes.InvalidArgument, "name is a required field")
    }
    // 取得调用方要求的访问类型及读写模式。
    volumeCapabilities := req.GetVolumeCapabilities()
    // 此处只检查能力切片是否为空指针。
    if (volumeCapabilities == nil)
    {
        // 缺失能力列表时返回参数错误。
        return nil, status.Error(codes.InvalidArgument, "volume capabilities is a required field")
    }

    // 从存储类提取配置路径和文件系统名称，并检查地址配置。
    ctxVars, err := GetConnectionParams(req.Parameters)
    // 连接参数不可用时还没有创建任何镜像。
    if (err != nil)
    {
        // 向上游保留配置文件或地址校验的错误。
        return nil, err
    }

    // 按是否使用 VitastorFS 选择允许的访问方式。
    err = cs.checkCaps(volumeCapabilities, ctxVars["vitastorfs"] != "")
    // 能力判断失败时停止分配后端资源。
    if (err != nil)
    {
        // 将不支持的访问要求直接反馈给创建方。
        return nil, err
    }

    // 从存储类取得目标池，两种卷路径都要求提供该值。
    pool := req.Parameters["poolId"]
    // 空池标识无法确定卷应使用的存储池。
    if (pool == "")
    {
        // 以参数错误指出存储类缺少池配置。
        return nil, status.Error(codes.InvalidArgument, "poolId is missing in storage class configuration")
    }
    // 读取追加到 CSI 卷名前面的命名空间前缀。
    volumePrefix := req.Parameters["volumePrefix"]
    // 新参数为空时兼容旧存储类的前缀字段。
    if (volumePrefix == "")
    {
        // Old name
        // 沿用历史配置中的卷名前缀。
        volumePrefix = req.Parameters["etcdVolumePrefix"]
    }
    // 拼出后端镜像名或共享文件系统中的子目录名。
    volName := volumePrefix + req.GetName()
    // 没有容量范围时将卷容量初始化为一个 GiB。
    volSize := 1 * GB
    // 只要提供容量范围，就按其中的必需字节数重新计算。
    if capRange := req.GetCapacityRange(); capRange != nil
    {
        // 正容量向上取整到 MiB，未使用容量上限，零请求仍为零。
        volSize = ((capRange.GetRequiredBytes() + MB - 1) / MB) * MB
    }

    // 共享文件系统卷在这里仅分配标识，建目录推迟到节点发布。
    if (ctxVars["vitastorfs"] != "")
    {
        // Nothing to create, subdirectories are created during mounting
        // FIXME: It would be cool to support quotas some day and set it here
        // 目录卷不能从快照恢复，即使快照标识为空也拒绝该来源。
        if (req.VolumeContentSource.GetSnapshot() != nil)
        {
            // 向调用方说明文件系统卷不支持快照。
            return nil, status.Error(codes.InvalidArgument, "VitastorFS doesn't support snapshots")
        }
        // 把带前缀的目录名写入节点随后解码的卷信息。
        ctxVars["name"] = volName
        // 一并保存共享文件系统使用的存储池。
        ctxVars["pool"] = pool
        // 将连接信息、目录名和池编码成可跨请求传递的卷标识。
        volumeIdJson, _ := json.Marshal(ctxVars)
        // 直接应答目录卷创建成功，此时尚未建立目录或配额。
        return &csi.CreateVolumeResponse{
            // 封装供后续节点请求引用的卷描述。
            Volume: &csi.Volume{
                // Ugly, but VolumeContext isn't passed to DeleteVolume :-(
                // 让仅携带卷标识的删除请求也能恢复文件系统参数。
                VolumeId: string(volumeIdJson),
                // 返回计算出的字节数，当前未按此数值限制目录空间。
                CapacityBytes: volSize,
            },
        }, nil
    }

    // 为普通镜像准备名称、字节容量和目标池。
    args := []string{ "create", volName, "-s", fmt.Sprintf("%v", volSize), "--pool", pool }

    // Support creation from snapshot
    // 默认不回报内容来源，仅在解出非空快照标识后设置。
    var src *csi.VolumeContentSource
    // 请求指定快照来源时尝试恢复父镜像名称。
    if (req.VolumeContentSource.GetSnapshot() != nil)
    {
        // 取出创建快照时返回的 JSON 标识。
        snapId := req.VolumeContentSource.GetSnapshot().GetSnapshotId()
        // 空快照标识不会追加父镜像参数。
        if (snapId != "")
        {
            // 为源卷名和快照名准备独立的解码结果。
            snapVars := make(map[string]string)
            // 解析来源标识，目标卷仍使用自身的集群配置。
            err := json.Unmarshal([]byte(snapId), &snapVars)
            // 无法解码时不能构造父快照名称。
            if (err != nil)
            {
                // 将来源标识格式错误作为内部错误返回。
                return nil, status.Error(codes.Internal, "volume ID not in JSON format")
            }
            // 用源镜像名和快照名拼出后端识别的父镜像。
            args = append(args, "--parent", snapVars["name"]+"@"+snapVars["snapshot"])
            // 构造与实际传给后端的快照来源对应的应答字段。
            src = &csi.VolumeContentSource{
                // 将内容来源标记为快照类型。
                Type: &csi.VolumeContentSource_Snapshot{
                    // 保留原始快照引用供上游关联恢复请求。
                    Snapshot: &csi.VolumeContentSource_SnapshotSource{
                        // 原样回传调用方给出的非空快照标识。
                        SnapshotId: snapId,
                    },
                },
            }
        }
    }

    // Create image using vitastor-cli
    // 同步提交镜像创建，等待管理工具报告执行结果。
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

    // 新建成功或已有容量足够后，将最终镜像名写入连接信息。
    ctxVars["name"] = volName
    // 把名称和配置路径编码成后续操作共用的卷标识。
    volumeIdJson, _ := json.Marshal(ctxVars)
    // 两种成功路径使用相同的创建应答。
    return &csi.CreateVolumeResponse{
        // 把可供节点定位的镜像及请求容量交给上游。
        Volume: &csi.Volume{
            // Ugly, but VolumeContext isn't passed to DeleteVolume :-(
            // 后续删除和节点暂存都从该标识恢复镜像信息。
            VolumeId: string(volumeIdJson),
            // 即使复用更大的镜像，也只回报本次计算的容量。
            CapacityBytes: volSize,
            // 只有实际追加父快照时才回传快照来源。
            ContentSource: src,
        },
    }, nil
}

// DeleteVolume deletes the given volume
// 根据卷标识恢复集群和卷名，再选择镜像删除或目录卷应答。
func (cs *ControllerServer) DeleteVolume(ctx context.Context, req *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error)
{
    klog.Infof("received controller delete volume request %+v", protosanitizer.StripSecrets(req))
    // 空请求无法提供待删除卷的标识。
    if (req == nil)
    {
        // 在解析卷标识前返回参数错误。
        return nil, status.Error(codes.InvalidArgument, "request cannot be empty")
    }

    // 准备接收创建阶段写入的卷信息。
    volVars := make(map[string]string)
    // 从删除请求唯一携带的卷标识恢复定位参数。
    err := json.Unmarshal([]byte(req.VolumeId), &volVars)
    // 标识解码失败时不能确定删除目标。
    if (err != nil)
    {
        // 以内部错误报告卷标识格式异常。
        return nil, status.Error(codes.Internal, "volume ID not in JSON format")
    }
    // 使用创建时保存的完整名称定位后端镜像。
    volName := volVars["name"]

    // 重新读取标识中的配置路径，确认集群地址仍有配置。
    ctxVars, err := GetConnectionParams(volVars)
    // 连接配置检查失败时不提交删除。
    if (err != nil)
    {
        // 保留配置检查的原始错误供上游处理。
        return nil, err
    }

    // 共享目录卷不进入镜像删除流程。
    if (ctxVars["vitastorfs"] != "")
    {
        // FIXME: Delete FS subdirectory
        // 当前直接报告成功，文件系统中的子目录仍会保留。
        return &csi.DeleteVolumeResponse{}, nil
    }

    // 按卷名同步请求后端删除镜像。
    _, err = invokeCLI(ctxVars, []string{ "rm", volName })
    // 管理工具失败时没有单独豁免目标不存在的错误。
    if (err != nil)
    {
        // 让调用方看到本次删除未获成功确认。
        return nil, err
    }

    // 仅在镜像删除调用成功后返回空的成功应答。
    return &csi.DeleteVolumeResponse{}, nil
}

// ControllerPublishVolume return Unimplemented error
// 控制器没有实现将卷附加到指定节点的操作。
func (cs *ControllerServer) ControllerPublishVolume(ctx context.Context, req *csi.ControllerPublishVolumeRequest) (*csi.ControllerPublishVolumeResponse, error)
{
    // 返回未实现状态，不在此建立设备映射。
    return nil, status.Error(codes.Unimplemented, "")
}

// ControllerUnpublishVolume return Unimplemented error
// 控制器没有实现从节点分离卷的操作。
func (cs *ControllerServer) ControllerUnpublishVolume(ctx context.Context, req *csi.ControllerUnpublishVolumeRequest) (*csi.ControllerUnpublishVolumeResponse, error)
{
    // 返回未实现状态，节点侧资源清理由节点接口承担。
    return nil, status.Error(codes.Unimplemented, "")
}

// ValidateVolumeCapabilities checks whether the volume capabilities requested are supported.
// 按卷标识选择访问规则，确认请求中的卷能力。
func (cs *ControllerServer) ValidateVolumeCapabilities(ctx context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error)
{
    klog.Infof("received controller validate volume capability request %+v", protosanitizer.StripSecrets(req))
    // 空请求无法提供目标卷和待验证能力。
    if (req == nil)
    {
        // 明确拒绝缺失的验证请求。
        return nil, status.Errorf(codes.InvalidArgument, "request is nil")
    }
    // 取出待确认访问方式的卷标识。
    volumeID := req.GetVolumeId()
    // 缺少标识时无法判断卷是否使用共享文件系统。
    if (volumeID == "")
    {
        // 将空卷标识作为参数错误反馈。
        return nil, status.Error(codes.InvalidArgument, "volumeId is nil")
    }
    // 为卷名、配置路径及可选文件系统名准备解码容器。
    volVars := make(map[string]string)
    // 恢复创建阶段写入标识的卷属性。
    err := json.Unmarshal([]byte(volumeID), &volVars)
    // 标识无法解析时不再判断访问模式。
    if (err != nil)
    {
        // 将卷标识格式异常报告为内部错误。
        return nil, status.Error(codes.Internal, "volume ID not in JSON format")
    }
    // 检查配置地址并取得决定访问规则的文件系统标识。
    ctxVars, err := GetConnectionParams(volVars)
    // 配置不可读取或缺少地址时无法继续确认。
    if (err != nil)
    {
        // 返回连接参数校验错误。
        return nil, err
    }

    // 取得需要回显给调用方的能力列表。
    volumeCapabilities := req.GetVolumeCapabilities()
    // 缺少列表时没有可确认的访问要求。
    if (volumeCapabilities == nil)
    {
        // 用参数错误指出能力列表缺失。
        return nil, status.Error(codes.InvalidArgument, "volumeCapabilities is nil")
    }

    // 复用创建卷时的访问规则，避免两个入口采用不同模式集合。
    err = cs.checkCaps(volumeCapabilities, ctxVars["vitastorfs"] != "")
    // 未通过访问判断时不构造确认结果。
    if (err != nil)
    {
        // 把具体的不支持原因交回上游。
        return nil, err
    }

    // 检查通过后返回确认信息，此处没有查询镜像是否存在。
    return &csi.ValidateVolumeCapabilitiesResponse{
        // 用确认字段表示控制器接受此次能力请求。
        Confirmed: &csi.ValidateVolumeCapabilitiesResponse_Confirmed{
            // 回显完整请求列表，包括未被单独逐项确认的模式。
            VolumeCapabilities: req.VolumeCapabilities,
        },
    }, nil
}

// 按后端类型和是否请求裸块设备判断整组访问能力。
func (cs *ControllerServer) checkCaps(volumeCapabilities []*csi.VolumeCapability, fs bool) error
{
    // 构建本次请求可匹配的访问模式集合。
    var volumeCapabilityAccessModes []*csi.VolumeCapability_AccessMode
    // 先逐项加入普通镜像挂载允许的基本模式。
    for _, mode := range []csi.VolumeCapability_AccessMode_Mode{
        // 允许单节点写入。
        csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
        // 允许单节点只读访问。
        csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY,
        // 允许多个节点同时只读访问。
        csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY,
        // 允许单节点上的单写入者模式。
        csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER,
        // 允许单节点上的多个写入者模式。
        csi.VolumeCapability_AccessMode_SINGLE_NODE_MULTI_WRITER,
    } {
        // 将当前枚举值包装成后续逐项比较的访问模式。
        volumeCapabilityAccessModes = append(volumeCapabilityAccessModes, &csi.VolumeCapability_AccessMode{Mode: mode})
    }
    // 先遍历请求寻找裸块能力，由它决定是否扩展可写模式。
    for _, capability := range volumeCapabilities
    {
        // 裸块请求绕过普通文件系统挂载的多节点写限制。
        if (capability.GetBlock() != nil)
        {
            // 共享目录卷无法交付裸块设备。
            if (fs)
            {
                // 一旦发现文件系统卷请求裸块，立即拒绝整组能力。
                return status.Errorf(codes.InvalidArgument, "%v not supported with FS-based volumes", capability)
            }
            // 普通镜像含裸块请求时再加入两种多节点写模式。
            for _, mode := range []csi.VolumeCapability_AccessMode_Mode{
                // 允许多节点访问且只有一个写入者。
                csi.VolumeCapability_AccessMode_MULTI_NODE_SINGLE_WRITER,
                // 允许多个节点同时写入裸块设备。
                csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER,
            } {
                // 把扩展模式加入整组请求共用的候选集合。
                volumeCapabilityAccessModes = append(volumeCapabilityAccessModes, &csi.VolumeCapability_AccessMode{Mode: mode})
            }
            // 找到首个裸块能力后无需重复扩展候选集合。
            break
        }
    }

    // 文件系统卷通过裸块排除检查后不再逐项比较访问模式。
    if (fs)
    {
        // All access modes including RWX are supported with FS-based volumes
        // 允许共享目录使用多节点读写等访问模式。
        return nil
    }

    // 初始没有任何模式命中，后续各轮共用这一结果。
    capabilitySupport := false
    // 遍历请求中的每项能力，寻找至少一个支持的访问模式。
    for _, capability := range volumeCapabilities
    {
        // 逐个试配当前请求与已建立的候选模式。
        for _, volumeCapabilityAccessMode := range volumeCapabilityAccessModes
        {
            // 直接读取请求的访问模式，要求能力及其模式对象均非空。
            if (volumeCapabilityAccessMode.Mode == capability.AccessMode.Mode)
            {
                // 任一匹配就记为支持，后续不匹配不会清除此标记。
                capabilitySupport = true
            }
        }
    }

    // 只有整组请求没有任何匹配时才拒绝。
    if (!capabilitySupport)
    {
        // 返回参数错误并附带未获支持的能力列表。
        return status.Errorf(codes.InvalidArgument, "%v not supported", volumeCapabilities)
    }

    // 已有至少一次匹配即接受整个非文件系统请求。
    return nil
}

// ListVolumes returns a list of volumes
// 列卷接口虽出现在能力声明中，当前没有查询实现。
func (cs *ControllerServer) ListVolumes(ctx context.Context, req *csi.ListVolumesRequest) (*csi.ListVolumesResponse, error)
{
    // 调用列卷接口会直接得到未实现状态。
    return nil, status.Error(codes.Unimplemented, "")
}

// GetCapacity returns the capacity of the storage pool
// 控制器尚未提供存储池可用容量查询。
func (cs *ControllerServer) GetCapacity(ctx context.Context, req *csi.GetCapacityRequest) (*csi.GetCapacityResponse, error)
{
    // 返回未实现状态，未向后端读取容量。
    return nil, status.Error(codes.Unimplemented, "")
}

// ControllerGetCapabilities returns the capabilities of the controller service.
// 向 CSI 调用方列出控制器声明支持的操作。
func (cs *ControllerServer) ControllerGetCapabilities(ctx context.Context, req *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error)
{
    // 用局部构造函数把每个操作枚举包装为协议能力对象。
    functionControllerServerCapabilities := func(cap csi.ControllerServiceCapability_RPC_Type) *csi.ControllerServiceCapability
    {
        // 为每个操作创建独立的控制器能力描述。
        return &csi.ControllerServiceCapability{
            // 选择能力联合类型中的远程调用分支。
            Type: &csi.ControllerServiceCapability_Rpc{
                // 装入本轮需要公布的具体操作。
                Rpc: &csi.ControllerServiceCapability_RPC{
                    // 保留传入的操作枚举供客户端识别。
                    Type: cap,
                },
            },
        }
    }

    // 收集最终要返回的控制器能力列表。
    var controllerServerCapabilities []*csi.ControllerServiceCapability
    // 按声明顺序转换各项能力，未声明卷克隆。
    for _, capability := range []csi.ControllerServiceCapability_RPC_Type{
        // 公布创建和删除卷的能力。
        csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
        // 此处声明支持列卷，但对应方法仍返回未实现。
        csi.ControllerServiceCapability_RPC_LIST_VOLUMES,
        // 公布控制器侧的卷扩容能力。
        csi.ControllerServiceCapability_RPC_EXPAND_VOLUME,
        // 公布创建和删除快照的能力，文件系统卷另有限制。
        csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT,
        // 公布按源卷查询快照的能力。
        csi.ControllerServiceCapability_RPC_LIST_SNAPSHOTS,
        // TODO: csi.ControllerServiceCapability_RPC_CLONE_VOLUME,
    } {
        // 转换当前枚举并追加到响应列表。
        controllerServerCapabilities = append(controllerServerCapabilities, functionControllerServerCapabilities(capability))
    }

    // 将组装完成的能力集合返回给查询方。
    return &csi.ControllerGetCapabilitiesResponse{
        // 调用方据此选择后续要发起的控制器请求。
        Capabilities: controllerServerCapabilities,
    }, nil
}

// 按名称或通配模式查询镜像，可要求结果至少包含一项。
func invokeList(ctxVars map[string]string, pattern string, expectExist bool) ([]InodeConfig, error)
{
    // 请求管理工具输出 JSON 列表供控制器解析。
    stat, err := invokeCLI(ctxVars, []string{ "ls", "--json", pattern })
    // 查询执行失败时不再尝试解码输出。
    if (err != nil)
    {
        // 将后端查询错误交给创建、快照或扩容流程。
        return nil, err
    }
    // 用镜像配置切片承接所有匹配条目。
    var inodeCfg []InodeConfig
    // 解出各条目的名称、字节容量和可用元数据。
    err = json.Unmarshal(stat, &inodeCfg)
    // 输出格式异常时无法可靠地检查镜像状态。
    if (err != nil)
    {
        // 将解码详情封装为内部错误，区分查询失败与结果异常。
        return nil, status.Error(codes.Internal, "Invalid JSON in vitastor-cli ls: "+err.Error())
    }
    // 强制要求存在时拒绝空列表，保护调用方随后读取首项。
    if (expectExist && len(inodeCfg) == 0)
    {
        // 报告未能找到预期镜像及本次查询模式。
        return nil, status.Error(codes.Internal, "Can't find expected image "+pattern+" via vitastor-cli ls")
    }
    // 允许快照枚举得到空列表，其他调用者可按约定读取首项。
    return inodeCfg, nil
}

// CreateSnapshot create snapshot of an existing PV
// 为已有镜像创建具名快照，回查成功后向上游报告就绪。
func (cs *ControllerServer) CreateSnapshot(ctx context.Context, req *csi.CreateSnapshotRequest) (*csi.CreateSnapshotResponse, error)
{
    klog.Infof("received controller create snapshot request %+v", protosanitizer.StripSecrets(req))
    // 空请求无法确定快照所属的卷。
    if (req == nil)
    {
        // 在访问源卷字段前返回参数错误。
        return nil, status.Errorf(codes.InvalidArgument, "request cannot be empty")
    }
    // 源卷标识和快照名称缺一不可。
    if (req.SourceVolumeId == "" || req.Name == "")
    {
        // 拒绝无法形成完整快照名称的请求。
        return nil, status.Error(codes.InvalidArgument, "source volume ID and snapshot name are required fields")
    }

    // snapshot name
    // 保留调用方指定的快照名用于创建和后续回查。
    snapName := req.Name

    // req.VolumeId is an ugly json string in our case :)
    // 准备从源卷标识恢复镜像及连接信息。
    ctxVars := make(map[string]string)
    // 直接解码源卷标识，后续调用沿用其中的配置路径。
    err := json.Unmarshal([]byte(req.SourceVolumeId), &ctxVars)
    // 无法解析源卷时不提交快照创建。
    if (err != nil)
    {
        // 将源卷标识格式异常作为内部错误返回。
        return nil, status.Error(codes.Internal, "volume ID not in JSON format")
    }

    // 检查源卷是否属于不支持快照的共享目录。
    if (ctxVars["vitastorfs"] != "")
    {
        // 拒绝为 VitastorFS 子目录创建镜像快照。
        return nil, status.Error(codes.InvalidArgument, "VitastorFS doesn't support snapshots")
    }

    // 取出源镜像全名，保留创建卷时添加的前缀。
    volName := ctxVars["name"]

    // Create image using vitastor-cli
    // 同步请求后端为源镜像创建指定名称的快照。
    _, err = invokeCLI(ctxVars, []string{ "create", "--snapshot", snapName, volName })
    // 只有错误文本中已存在提示的位置大于零时才允许继续回查。
    if (err != nil && strings.Index(err.Error(), "already exists") <= 0)
    {
        // 其他错误直接结束请求，不报告快照就绪。
        return nil, err
    }

    // Check created snapshot
    // 按镜像名和快照名联合查询，要求后端能列出该快照。
    inodeCfg, err := invokeList(ctxVars, volName+"@"+snapName, true)
    // 回查失败时快照可能已经创建，但尚不能返回其元数据。
    if (err != nil)
    {
        // 返回查询错误，不在此撤销已经完成的创建。
        return nil, err
    }

    // Use ugly JSON snapshot ID again, DeleteSnapshot doesn't have context :-(
    // 将快照名加入源卷参数，供后续删除和恢复使用。
    ctxVars["snapshot"] = snapName
    // 将源镜像、配置路径和快照名编码为独立快照标识。
    snapIdJson, _ := json.Marshal(ctxVars)
    // 回查取得条目后才构造成功应答。
    return &csi.CreateSnapshotResponse{
        // 依据首个匹配条目填写快照信息。
        Snapshot: &csi.Snapshot{
            // 将后端无符号字节容量转换为协议要求的有符号值。
            SizeBytes: int64(inodeCfg[0].Size),
            // 返回包含定位信息的快照标识。
            SnapshotId: string(snapIdJson),
            // 保留原始源卷标识，方便上游关联卷与快照。
            SourceVolumeId: req.SourceVolumeId,
            // 按秒填写创建时间，缺少时间字段时这里会得到零。
            CreationTime: &timestamppb.Timestamp{ Seconds: int64(inodeCfg[0].CreateTs) },
            // 查询到条目即标记可用，没有额外等待后台状态变化。
            ReadyToUse: true,
        },
    }, nil
}

// DeleteSnapshot delete provided snapshot of a PV
// 从快照标识恢复源镜像和快照名，再删除对应后端对象。
func (cs *ControllerServer) DeleteSnapshot(ctx context.Context, req *csi.DeleteSnapshotRequest) (*csi.DeleteSnapshotResponse, error)
{
    klog.Infof("received controller delete snapshot request %+v", protosanitizer.StripSecrets(req))
    // 空请求无法提供删除目标。
    if (req == nil)
    {
        // 拒绝缺失的快照删除请求。
        return nil, status.Errorf(codes.InvalidArgument, "request cannot be empty")
    }
    // 空快照标识不能定位源镜像及其快照。
    if (req.SnapshotId == "")
    {
        // 在解码前明确报告标识缺失。
        return nil, status.Error(codes.InvalidArgument, "snapshot ID is a required field")
    }

    // 为快照标识中携带的各项字符串参数分配容器。
    volVars := make(map[string]string)
    // 解出创建或枚举快照时保存的定位信息。
    err := json.Unmarshal([]byte(req.SnapshotId), &volVars)
    // 无效标识不能用于构造删除名称。
    if (err != nil)
    {
        // 返回快照标识格式错误，未对后端做改动。
        return nil, status.Error(codes.Internal, "snapshot ID not in JSON format")
    }
    // 取出快照所属镜像的完整名称。
    volName := volVars["name"]
    // 取出镜像名称之后的快照后缀。
    snapName := volVars["snapshot"]

    // 按标识中的配置路径重新校验集群连接参数。
    ctxVars, err := GetConnectionParams(volVars)
    // 配置错误时停止删除，避免使用无效的集群参数。
    if (err != nil)
    {
        // 直接传播连接配置检查的失败原因。
        return nil, err
    }

    // 共享目录卷没有可供该接口删除的镜像快照。
    if (ctxVars["vitastorfs"] != "")
    {
        // 以参数错误拒绝文件系统快照操作。
        return nil, status.Error(codes.InvalidArgument, "VitastorFS doesn't support snapshots")
    }

    // 拼出带快照后缀的对象名并等待删除完成。
    _, err = invokeCLI(ctxVars, []string{ "rm", volName+"@"+snapName })
    // 删除工具报告失败时不将其转换为成功。
    if (err != nil)
    {
        // 向调用方保留后端删除错误。
        return nil, err
    }

    // 管理工具成功退出后确认快照删除请求完成。
    return &csi.DeleteSnapshotResponse{}, nil
}

// ListSnapshots list the snapshots of a PV
// 按源卷名称枚举快照，并用快照名作为分页边界。
func (cs *ControllerServer) ListSnapshots(ctx context.Context, req *csi.ListSnapshotsRequest) (*csi.ListSnapshotsResponse, error)
{
    klog.Infof("received controller list snapshots request %+v", protosanitizer.StripSecrets(req))
    // 缺少请求时无法读取源卷和分页条件。
    if (req == nil)
    {
        // 提前返回参数错误。
        return nil, status.Error(codes.InvalidArgument, "request cannot be empty")
    }

    // 准备恢复源卷名称及生成快照标识所需的参数。
    volVars := make(map[string]string)
    // 直接解析源卷标识，未提供该标识时也会进入解码失败路径。
    err := json.Unmarshal([]byte(req.SourceVolumeId), &volVars)
    // 源卷标识不可解码时无法形成查询模式。
    if (err != nil)
    {
        // 以内部错误结束本次快照枚举。
        return nil, status.Error(codes.Internal, "volume ID not in JSON format")
    }
    // 取得快照名称共有的源镜像前缀。
    volName := volVars["name"]
    // 重新校验源卷配置并提取文件系统类型。
    ctxVars, err := GetConnectionParams(volVars)
    // 连接配置不可用时不发起列表查询。
    if (err != nil)
    {
        // 向上游传播配置读取或地址检查错误。
        return nil, err
    }

    // 文件系统卷不支持按镜像名称枚举快照。
    if (ctxVars["vitastorfs"] != "")
    {
        // 拒绝共享目录卷的快照查询。
        return nil, status.Error(codes.InvalidArgument, "VitastorFS doesn't support snapshots")
    }

    // 匹配源镜像后面的所有快照，允许没有匹配项。
    inodeCfg, err := invokeList(ctxVars, volName+"@*", false)
    // 查询或列表解码失败时不能生成有效分页结果。
    if (err != nil)
    {
        // 返回列表查询错误，避免误报为空列表。
        return nil, err
    }

    // 先建立空响应，没有结果时可直接返回。
    resp := &csi.ListSnapshotsResponse{}
    // 按管理工具返回的顺序处理快照，默认列表按名称排序。
    for _, ino := range inodeCfg
    {
        // 按源镜像名的字节长度再跳过分隔符，取得快照后缀。
        snapName := ino.Name[len(volName)+1:]
        // 有起始标记时跳过字典序更小的名称，等于标记的条目仍保留。
        if (len(req.StartingToken) > 0 && snapName < req.StartingToken)
        {
        }
        // 页大小为零表示不限条数，否则仅在当前页未满时追加。
        else if (req.MaxEntries == 0 || len(resp.Entries) < int(req.MaxEntries))
        {
            // 用本轮快照名覆盖临时参数中的上一条名称。
            volVars["snapshot"] = snapName
            // 立即编码当前条目的标识，后续循环修改参数不会改变已编码结果。
            snapIdJson, _ := json.Marshal(volVars)
            // 将当前快照追加到本页，累计条数用于下一轮容量判断。
            resp.Entries = append(resp.Entries, &csi.ListSnapshotsResponse_Entry{
                // 把镜像条目转换为 CSI 快照描述。
                Snapshot: &csi.Snapshot{
                    // 按字节返回当前快照容量。
                    SizeBytes: int64(ino.Size),
                    // 使用刚编码的独立标识供删除或恢复操作引用。
                    SnapshotId: string(snapIdJson),
                    // 每条快照都关联此次查询指定的源卷。
                    SourceVolumeId: req.SourceVolumeId,
                    // 将列表条目的创建时间按秒写入协议时间戳。
                    CreationTime: &timestamppb.Timestamp{ Seconds: int64(ino.CreateTs) },
                    // 对已列出的快照直接报告可用。
                    ReadyToUse: true,
                },
            })
        }
        // 当前页已满且发现下一条可返回的快照时进入分页收尾。
        else
        {
            // 把首个未返回的名称留给下一页作为包含式起点。
            resp.NextToken = snapName
            // 已有下一页起点，停止扫描剩余条目。
            break
        }
    }

    // 返回本页及可选续查标记，遍历结束时标记保持为空。
    return resp, nil
}

// ControllerExpandVolume increases the size of a volume
// 按目标字节数扩大镜像，并告知上游是否还需节点侧扩容。
func (cs *ControllerServer) ControllerExpandVolume(ctx context.Context, req *csi.ControllerExpandVolumeRequest) (*csi.ControllerExpandVolumeResponse, error)
{
    klog.Infof("received controller expand volume request %+v", protosanitizer.StripSecrets(req))
    // 空请求无法提供目标卷或期望容量。
    if (req == nil)
    {
        // 在读取扩容参数之前拒绝空请求。
        return nil, status.Error(codes.InvalidArgument, "request cannot be empty")
    }
    // 要求卷标识、容量范围和非零必需字节数，此处未排除负值。
    if (req.VolumeId == "" || req.CapacityRange == nil || req.CapacityRange.RequiredBytes == 0)
    {
        // 缺失任一必要字段时返回参数错误。
        return nil, status.Error(codes.InvalidArgument, "VolumeId, CapacityRange and RequiredBytes are required fields")
    }

    // 准备从卷标识恢复扩容目标及其连接信息。
    volVars := make(map[string]string)
    // 解码创建阶段返回的卷标识。
    err := json.Unmarshal([]byte(req.VolumeId), &volVars)
    // 标识格式异常时无法确定要修改的卷。
    if (err != nil)
    {
        // 返回内部错误，不向后端提交容量修改。
        return nil, status.Error(codes.Internal, "volume ID not in JSON format")
    }
    // 取得后端镜像名供修改前后两次查询使用。
    volName := volVars["name"]
    // 校验卷对应的配置文件，并区分共享目录与普通镜像。
    ctxVars, err := GetConnectionParams(volVars)
    // 配置不可用时无法继续读取现有容量。
    if (err != nil)
    {
        // 直接返回配置检查错误。
        return nil, err
    }

    // 共享目录卷目前没有可调整的后端配额。
    if (ctxVars["vitastorfs"] != "")
    {
        // Nothing to change
        // FIXME: Support quotas and change quota here
        // 直接构造扩容成功应答，不修改文件系统状态。
        return &csi.ControllerExpandVolumeResponse{
            // 原样回报请求的字节数，不做镜像对齐。
            CapacityBytes: req.CapacityRange.RequiredBytes,
            // 目录卷无需节点继续调整块设备或文件系统。
            NodeExpansionRequired: false,
        }, nil
    }

    // 先查询当前镜像容量，并要求结果中存在镜像。
    inodeCfg, err := invokeList(ctxVars, volName, true)
    // 无法读取原容量时不判断是否需要增长。
    if (err != nil)
    {
        // 将初次查询错误返回给扩容调用方。
        return nil, err
    }

    // 仅在目标为正且大于现有容量时修改，重复或缩小请求跳过写入。
    if (req.CapacityRange.RequiredBytes > 0 && inodeCfg[0].Size < uint64(req.CapacityRange.RequiredBytes))
    {
        // 将目标容量向上取整到 4096 字节的整数倍。
        sz := ((req.CapacityRange.RequiredBytes+4095)/4096)*4096
        // 要求后端只增大镜像，并以对齐后的字节数指定新容量。
        _, err := invokeCLI(ctxVars, []string{ "modify", "--inc_size", "1", "--resize", fmt.Sprintf("%d", sz), volName })
        // 容量修改失败时不能报告扩容成功。
        if (err != nil)
        {
            // 原样返回管理工具的修改错误。
            return nil, err
        }
        // 修改成功后重新查询，使用后端可见容量填写响应。
        inodeCfg, err = invokeList(ctxVars, volName, true)
        // 回查失败时容量可能已经改变，本次请求仍返回错误。
        if (err != nil)
        {
            // 不回滚已提交的扩容，后续重试会重新读取容量。
            return nil, err
        }
    }

    // 修改完成或无需增长时统一返回最近一次查询结果。
    return &csi.ControllerExpandVolumeResponse{
        // 以实际查询到的镜像字节数应答，可能大于请求值。
        CapacityBytes: int64(inodeCfg[0].Size),
        // 普通镜像即使跳过容量修改，也要求节点继续执行扩容阶段。
        NodeExpansionRequired: true,
    }, nil
}

// ControllerGetVolume get volume info
// 当前没有实现按卷标识返回单卷状态的控制器接口。
func (cs *ControllerServer) ControllerGetVolume(ctx context.Context, req *csi.ControllerGetVolumeRequest) (*csi.ControllerGetVolumeResponse, error)
{
    // 直接报告未实现，不发起镜像信息查询。
    return nil, status.Error(codes.Unimplemented, "")
}
