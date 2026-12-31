/*
Copyright 2017 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package vitastor

import (
    "fmt"
    "net"
    "os"
    "strings"
    "sync"

    "github.com/golang/glog"
    "golang.org/x/net/context"
    "google.golang.org/grpc"

    "github.com/container-storage-interface/spec/lib/go/csi"
    "github.com/kubernetes-csi/csi-lib-utils/protosanitizer"
)

// Defines Non blocking GRPC server interfaces
// 约定 CSI 服务的后台启动、等待和两种停止方式。
type NonBlockingGRPCServer interface {
    // Start services at the endpoint
    // 接收监听端点及三类服务实现，启动调用不等待监听就绪。
    Start(endpoint string, ids csi.IdentityServer, cs csi.ControllerServer, ns csi.NodeServer)
    // Waits for the service to stop
    // 调用方通过此入口等待后台服务的完成信号。
    Wait()
    // Stops the service gracefully
    // 请求停止接收新调用并等待在途调用结束。
    Stop()
    // Stops the service forcefully
    // 请求立即停止服务，不等待在途调用正常结束。
    ForceStop()
}

// 为驱动创建尚未启动的服务管理对象。
func NewNonBlockingGRPCServer() NonBlockingGRPCServer {
    // 初始等待计数为零，底层服务指针尚未赋值。
    return &nonBlockingGRPCServer{}
}

// NonBlocking server
// 保存后台监听任务的等待状态和可供停止的服务实例。
type nonBlockingGRPCServer struct {
    // 启动时增加任务计数，当前实现没有对应的完成计数。
    wg     sync.WaitGroup
    // 后台构造服务后才设置该指针，停止方法直接使用它。
    server *grpc.Server
}

// 为本次监听登记后台任务，再异步启动端点处理。
func (s *nonBlockingGRPCServer) Start(endpoint string, ids csi.IdentityServer, cs csi.ControllerServer, ns csi.NodeServer) {

    // 先增加计数，避免调用方紧接着等待时看到零任务。
    s.wg.Add(1)

    // 将监听、注册和接收请求交由独立协程执行。
    go s.serve(endpoint, ids, cs, ns)

    // 立即交还控制权，此时端点可能尚未绑定。
    return
}

// 让驱动主流程等待已登记的后台任务。
func (s *nonBlockingGRPCServer) Wait() {
    // 当前没有递减计数的路径，监听循环返回也不能解除等待。
    s.wg.Wait()
}

// 通过已构造的底层服务发起平滑停止。
func (s *nonBlockingGRPCServer) Stop() {
    // 等待在途调用结束，调用前需确保后台已设置服务指针。
    s.server.GracefulStop()
}

// 为需要立即中止服务的调用方提供强制停止入口。
func (s *nonBlockingGRPCServer) ForceStop() {
    // 直接停止底层服务，未在此更新等待计数。
    s.server.Stop()
}

// 在后台完成端点解析、监听和 CSI 服务注册。
func (s *nonBlockingGRPCServer) serve(endpoint string, ids csi.IdentityServer, cs csi.ControllerServer, ns csi.NodeServer) {

    // 将启动配置拆成网络类型及监听地址。
    proto, addr, err := ParseEndpoint(endpoint)
    // 非法端点会使后台启动失败并终止进程。
    if err != nil {
        glog.Fatal(err.Error())
    }

    // 仅小写 Unix 协议进入本地套接字路径处理。
    if proto == "unix" {
        // 在解析出的地址前补上根目录分隔符。
        addr = "/" + addr
        // 尝试清理旧套接字路径，仅忽略路径不存在的错误。
        if err := os.Remove(addr); err != nil && !os.IsNotExist(err) {
            glog.Fatalf("Failed to remove %s, error: %s", addr, err.Error())
        }
    }

    // 根据协议和地址建立实际接收连接的监听器。
    listener, err := net.Listen(proto, addr)
    // 绑定失败时终止进程，不继续注册服务。
    if err != nil {
        glog.Fatalf("Failed to listen: %v", err)
    }

    // 为该端点上的所有服务准备统一的服务器选项。
    opts := []grpc.ServerOption{
        // 将一元请求交给拦截器，再转发给具体 CSI 方法。
        grpc.UnaryInterceptor(logGRPC),
    }
    // 使用统一选项构造承载三类服务的 gRPC 实例。
    server := grpc.NewServer(opts...)
    // 保存服务指针，供平滑停止和强制停止使用。
    s.server = server

    // 只有提供身份实现时才开放插件信息及探测接口。
    if ids != nil {
        // 把身份查询请求路由到传入的身份服务。
        csi.RegisterIdentityServer(server, ids)
    }
    // 只有提供控制器实现时才开放卷和快照管理接口。
    if cs != nil {
        // 将卷创建、删除和扩容等请求交给控制器。
        csi.RegisterControllerServer(server, cs)
    }
    // 只有提供节点实现时才开放暂存和发布接口。
    if ns != nil {
        // 将设备映射和挂载等节点操作交给节点服务。
        csi.RegisterNodeServer(server, ns)
    }

    glog.Infof("Listening for connections on address: %#v", listener.Addr())

    // 进入请求接收循环，返回错误未处理，也没有通知等待组完成。
    server.Serve(listener)
}

// 检查端点格式并返回监听器需要的协议和地址。
func ParseEndpoint(ep string) (string, string, error) {
    // 忽略大小写检查协议前缀，只接受 Unix 和 TCP 两类端点。
    if strings.HasPrefix(strings.ToLower(ep), "unix://") || strings.HasPrefix(strings.ToLower(ep), "tcp://") {
        // 只在首个协议分隔符处切开，保留地址中的其余内容。
        s := strings.SplitN(ep, "://", 2)
        // 协议之后必须有非空监听地址。
        if s[1] != "" {
            // 返回原始协议大小写，前缀检查没有将结果规范化。
            return s[0], s[1], nil
        }
    }
    // 不支持的协议或空地址统一作为端点错误返回。
    return "", "", fmt.Errorf("Invalid endpoint: %v", ep)
}

// 拦截一元请求，并保持实际处理方法的应答和错误语义。
func logGRPC(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
    glog.V(3).Infof("GRPC call: %s", info.FullMethod)
    glog.V(5).Infof("GRPC request: %s", protosanitizer.StripSecrets(req))
    // 把原始上下文和请求交给已注册的 CSI 方法执行。
    resp, err := handler(ctx, req)
    if err != nil {
        glog.Errorf("GRPC error: %v", err)
    } else {
        glog.V(5).Infof("GRPC response: %s", protosanitizer.StripSecrets(resp))
    }
    // 将处理结果原样交还 gRPC，由框架完成请求应答。
    return resp, err
}
