// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

package vitastor

import (
    "context"

    "github.com/kubernetes-csi/csi-lib-utils/protosanitizer"
    "k8s.io/klog"

    "github.com/container-storage-interface/spec/lib/go/csi"
)

// IdentityServer struct of Vitastor CSI driver with supported methods of CSI identity server spec.
// 实现插件身份、能力发现及可达性探测接口。
type IdentityServer struct
{
    // 与控制器和节点服务共用同一驱动实例。
    *Driver
}

// NewIdentityServer create new instance identity
// 为启动流程创建可注册的身份服务。
func NewIdentityServer(driver *Driver) *IdentityServer
{
    // 返回绑定到当前驱动的身份接口实现。
    return &IdentityServer{
        // 保存启动流程传入的驱动指针。
        Driver: driver,
    }
}

// GetPluginInfo returns metadata of the plugin
// 向 CSI 调用方提供识别插件所需的名称和实现版本。
func (is *IdentityServer) GetPluginInfo(ctx context.Context, req *csi.GetPluginInfoRequest) (*csi.GetPluginInfoResponse, error)
{
    klog.Infof("received identity plugin info request %+v", protosanitizer.StripSecrets(req))
    // 直接使用编译时定义的插件信息构造应答。
    return &csi.GetPluginInfoResponse{
        // 返回固定驱动名，供编排系统匹配存储插件。
        Name:          vitastorCSIDriverName,
        // 返回驱动实现版本，供调用方识别已部署版本。
        VendorVersion: vitastorCSIDriverVersion,
    }, nil
}

// GetPluginCapabilities returns available capabilities of the plugin
// 公布插件提供的服务种类和允许的扩容时机。
func (is *IdentityServer) GetPluginCapabilities(ctx context.Context, req *csi.GetPluginCapabilitiesRequest) (*csi.GetPluginCapabilitiesResponse, error)
{
    klog.Infof("received identity plugin capabilities request %+v", protosanitizer.StripSecrets(req))
    // 根据固定能力声明应答，无需查询具体卷或集群。
    return &csi.GetPluginCapabilitiesResponse{
        // 将服务能力和扩容能力作为两个独立条目返回。
        Capabilities: []*csi.PluginCapability{
            {
                // 第一项使用协议中的服务能力类型。
                Type: &csi.PluginCapability_Service_{
                    // 在服务描述中指定插件提供的接口类别。
                    Service: &csi.PluginCapability_Service{
                        // 告知调用方可以继续查询并调用控制器服务。
                        Type: csi.PluginCapability_Service_CONTROLLER_SERVICE,
                    },
                },
            },
            {
                // 第二项单独声明插件的卷扩容方式。
                Type: &csi.PluginCapability_VolumeExpansion_{
                    // 通过扩容描述向编排系统传递使用限制。
                    VolumeExpansion: &csi.PluginCapability_VolumeExpansion{
                        // 只声明离线扩容，未对外承诺在线扩容。
                        Type: csi.PluginCapability_VolumeExpansion_OFFLINE,
                    },
                },
            },
        },
    }, nil
}

// Probe returns the health and readiness of the plugin
// 响应插件探测请求，当前不检查集群配置或后端连接。
func (is *IdentityServer) Probe(ctx context.Context, req *csi.ProbeRequest) (*csi.ProbeResponse, error)
{
    // 返回成功的空应答，未显式设置就绪字段。
    return &csi.ProbeResponse{}, nil
}
