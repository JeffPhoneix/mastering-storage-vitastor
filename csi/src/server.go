// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

package vitastor

import (
    "k8s.io/klog"
)

// 作为 CSI 三类服务共用的驱动对象，持有进程启动配置。
type Driver struct
{
    // 嵌入配置指针，使启动流程和节点接口可直接读取对应字段。
    *Config
}

// NewDriver create new instance driver
// 用入口提供的配置创建驱动，监听器留到运行阶段建立。
func NewDriver(config *Config) (*Driver, error)
{
    // 没有配置对象时无法为服务提供启动参数。
    if (config == nil)
    {
        klog.Errorf("Vitastor CSI driver initialization failed")
        // 此分支同时返回空驱动和空错误，调用方仅检查错误无法识别它。
        return nil, nil
    }
    // 为本次进程启动创建共享驱动实例。
    driver := &Driver{
        // 保留原配置指针，不复制端点和节点标识。
        Config: config,
    }
    klog.Infof("Vitastor CSI driver initialized")
    // 将尚未开始监听的驱动交回进程入口。
    return driver, nil
}

// Start server
// 组装身份、控制器和节点服务，并保持主流程等待。
func (driver *Driver) Run()
{
    // 创建管理后台监听任务的服务对象。
    server := NewNonBlockingGRPCServer()
    // 将同一驱动传给三类服务，并在配置端点异步启动监听。
    server.Start(driver.Endpoint, NewIdentityServer(driver), NewControllerServer(driver), NewNodeServer(driver))
    // 阻塞主流程等待后台完成，当前服务实现未发出计数归零信号。
    server.Wait()
}
