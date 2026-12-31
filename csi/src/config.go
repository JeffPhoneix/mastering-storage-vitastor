// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

package vitastor

// 集中定义身份服务对外公布的插件信息。
const (
    // 插件名称供 CSI 调用方识别 Vitastor 驱动。
    vitastorCSIDriverName    = "csi.vitastor.io"
    // 身份查询用此版本标识驱动实现。
    vitastorCSIDriverVersion = "3.2.3"
)

// Config struct fills the parameters of request or user input
// 保存进程启动时确定的监听地址和节点身份。
type Config struct
{
    // 服务启动时从此字段解析网络类型及监听位置。
    Endpoint string
    // 节点信息查询直接返回此标识，空值不会在这里补齐。
    NodeID   string
}

// NewConfig returns config struct to initialize new driver
// 为每次驱动初始化分配可独立填写的配置。
func NewConfig() *Config
{
    // 两个字段初始均为空，具体取值由入口解析。
    return &Config{}
}
