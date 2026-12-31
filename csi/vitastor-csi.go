// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

package main

import (
    "flag"
    "fmt"
    "os"
    "k8s.io/klog"
    "vitastor.io/csi/src"
)

// 从进程启动参数组装驱动配置，再启动三类 CSI 服务。
func main()
{
    // 取得独立的空配置，供参数解析器直接写入。
    var config = vitastor.NewConfig()
    // 将监听端点参数绑定到驱动使用的地址字段。
    flag.StringVar(&config.Endpoint, "endpoint", "", "CSI endpoint")
    // 将节点参数绑定到节点信息查询所返回的标识。
    flag.StringVar(&config.NodeID, "node", "", "Node ID")
    // 先解析命令行，让显式传入的非空值优先。
    flag.Parse()
    // 命令行未给出有效端点时再查环境变量。
    if (config.Endpoint == "")
    {
        // 读取部署环境提供的 CSI 监听地址。
        config.Endpoint = os.Getenv("CSI_ENDPOINT")
    }
    // 节点标识为空时单独回退，不受端点来源影响。
    if (config.NodeID == "")
    {
        // 采用部署环境指定的节点标识。
        config.NodeID = os.Getenv("NODE_ID")
    }
    // 仅在端点和节点标识同时为空时拒绝启动。
    if (config.Endpoint == "" && config.NodeID == "")
    {
        fmt.Fprintf(os.Stderr, "Please set -endpoint and -node / CSI_ENDPOINT & NODE_ID env vars\n")
        // 以失败状态退出，避免继续构造空配置的服务。
        os.Exit(1)
    }
    // 将解析后的同一份配置交给驱动保存。
    drv, err := vitastor.NewDriver(config)
    // 构造器报告错误时终止启动流程。
    if (err != nil)
    {
        klog.Fatalln(err)
    }
    // 进入服务启动和等待流程，主函数在此保持运行。
    drv.Run()
}
