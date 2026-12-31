// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

package vitastor

import (
    "context"
    "crypto/sha1"
    "encoding/hex"
    "encoding/json"
    "fmt"
    "os"
    "os/exec"
    "path/filepath"
    "regexp"
    "strconv"
    "strings"
    "sync"
    "syscall"
    "time"

    "google.golang.org/grpc/codes"
    "google.golang.org/grpc/status"
    "k8s.io/utils/mount"
    utilexec "k8s.io/utils/exec"

    "github.com/container-storage-interface/spec/lib/go/csi"
    "github.com/kubernetes-csi/csi-lib-utils/protosanitizer"
    "k8s.io/klog"
)

// NodeServer struct of Vitastor CSI driver with supported methods of CSI node server spec.
// 节点服务接收卷暂存、发布、回收和扩容请求，并维护本机映射的恢复状态。
type NodeServer struct
{
    // 共享驱动配置，节点信息接口从中取得节点标识。
    *Driver
    // 启动时选定块设备映射方式，后续挂载、回收和恢复沿用该选择。
    method          MountMethod
    // 保存设备和本地 NFS 服务的状态文件及进程号文件，目录名以斜杠结尾。
    stateDir        string
    // 存放各个 NFS 共享根挂载，卷子目录从这里绑定到 Pod。
    nfsStageDir     string
    // 通过同一挂载接口查询挂载表、建立挂载并清理挂载点。
    mounter         mount.Interface
    // 控制后台恢复检查的间隔，零值同时关闭启动时的恢复。
    restartInterval time.Duration
    // 保护资源占用表及条件变量的检查和更新，不跨整个挂载操作持有。
    mu              sync.Mutex
    // 让等待同一资源的请求释放互斥锁休眠，收到通知后重新竞争。
    cond            *sync.Cond
    // 按配置路径和资源类型区分镜像或文件系统，值为真表示本进程已有操作占用。
    volumeLocks     map[string]bool
}

// 记录用户态块设备后端的启动参数，供节点服务重启后恢复映射。
type DeviceState struct
{
    // 恢复后端时用原配置路径连接镜像所在集群。
    ConfigPath string `json:"configPath"`
    // 记录 VDUSE 导出在 vDPA 总线上的名字，UBLK 不填写此项。
    VdpaId     string `json:"vdpaId"`
    // 镜像名同时用于重启存储后端和构造块卷锁键。
    Image      string `json:"image"`
    // 保存 VDUSE 探测到的块设备路径，UBLK 通过状态文件名识别设备号。
    Blockdev   string `json:"blockdev"`
    // 恢复映射时重用原有只读属性，避免改变后端写入权限。
    Readonly   bool   `json:"readonly"`
    // 记录映射时使用的进程号文件路径，恢复检查另按设备标识推导路径。
    PidFile    string `json:"pidFile"`
}

// 保存本机 NFS 根挂载及其服务参数，让多个卷子目录共用同一个服务。
type NfsState struct
{
    // 标识提供此文件系统的集群配置，并参与文件系统锁键。
    ConfigPath string `json:"configPath"`
    // 指定网关导出的 VitastorFS 名称，同一文件系统的发布和回收共用锁。
    FsName     string `json:"fsName"`
    // 指定文件数据所在池，复用根挂载时必须与请求一致。
    Pool       string `json:"pool"`
    // 记录节点上的根挂载目录，供复用、恢复和卸载时查找。
    Path       string `json:"path"`
    // 保存网关实际监听的端口号，用于匹配活跃挂载并在原端口重启。
    Port       int    `json:"port"`
}

// NewNodeServer create new instance node
// 创建节点服务，在接受 RPC 前按配置恢复已有的用户态存储后端。
func NewNodeServer(driver *Driver) *NodeServer
{
    // 从运行环境取得节点保存映射状态的位置。
    stateDir := os.Getenv("STATE_DIR")
    // 未指定状态目录时使用驱动自己的运行时目录。
    if (stateDir == "")
    {
        // 将设备状态和进程号文件集中放在默认运行目录。
        stateDir = "/run/vitastor-csi"
    }
    // 后续直接拼接文件名，先检查目录分隔符是否齐全。
    if (stateDir[len(stateDir)-1] != '/')
    {
        // 补齐末尾斜杠，避免设备文件名与目录名连在一起。
        stateDir += "/"
    }
    // 允许部署方指定本机 NFS 根挂载的父目录。
    nfsStageDir := os.Getenv("NFS_STAGE_DIR")
    // 没有覆盖配置时采用 kubelet 插件目录下的默认位置。
    if (nfsStageDir == "")
    {
        // 让不同共享根按各自的哈希值分目录挂载。
        nfsStageDir = "/var/lib/kubelet/plugins/csi.vitastor.io/nfs"
    }
    // 将驱动配置、挂载工具和进程内资源占用表装入同一个服务实例。
    ns := &NodeServer{
        // 保留启动方传入的驱动，供节点 RPC 取得配置。
        Driver:      driver,
        // 优先探测 UBLK，再检查 VDUSE，均不可用时选择 NBD。
        method:      selectMountMethod(),
        // 为映射、恢复和回收统一保存状态目录。
        stateDir:    stateDir,
        // 为 NFS 发布与回收统一保存根挂载的父目录。
        nfsStageDir: nfsStageDir,
        // 使用系统默认挂载工具执行节点上的挂载操作。
        mounter:     mount.New(""),
        // 初始化空占用表，尚未登记的资源可以直接取得操作权。
        volumeLocks: make(map[string]bool),
    }
    // 条件变量与占用表共用互斥锁，使等待和重新检查衔接起来。
    ns.cond = sync.NewCond(&ns.mu)
    // 按带时间单位的时长解析后台恢复间隔。
    dur, err := time.ParseDuration(os.Getenv("RESTART_INTERVAL"))
    // 环境变量缺失或时长无法解析时回退到默认间隔。
    if (err != nil)
    {
        // 默认每隔十秒触发一次恢复检查。
        dur = 10 * time.Second
    }
    // 把解析结果交给启动判断和后台定时器共同使用。
    ns.restartInterval = dur
    // 仅零值关闭恢复，负时长也会进入后续定时器创建路径。
    if (ns.restartInterval != time.Duration(0))
    {
        // 节点采用 VDUSE 时先核对总线设备和已有状态。
        if (ns.method == MOUNT_VDUSE)
        {
            // 在启动后台循环前尝试恢复已失去存储进程的 VDUSE 设备。
            ns.restoreVduseDaemons()
        }
        else if (ns.method == MOUNT_UBLK)
        {
            // 选用 UBLK 时按已有设备号恢复后端，NBD 不走这两种恢复流程。
            ns.restoreUblkDaemons()
        }
        // 无论块设备使用哪种方式，都检查已有的本地 NFS 服务。
        ns.restoreNfsDaemons()
        // 首轮恢复完成后另起协程，后续检查不占用 RPC 启动路径。
        go ns.restarter()
    }
    // 把初始化后的节点服务交给驱动注册到 gRPC 服务端。
    return ns
}

// 按资源键串行化本进程内的卷操作，其他键仍可独立执行。
func (ns *NodeServer) lockVolume(lockId string)
{
    // 在同一临界区内检查占用状态并登记，防止两个请求同时取得同一资源。
    ns.mu.Lock()
    // 登记完成即释放互斥锁，实际业务期间由占用表保留操作权。
    defer ns.mu.Unlock()
    // 只要该键仍被占用就继续等待，其他资源的广播也可能唤醒当前请求。
    for (ns.volumeLocks[lockId])
    {
        // 等待期间释放互斥锁，让持有者可以清除占用，醒来后重新持锁检查。
        ns.cond.Wait()
    }
    // 在放开互斥锁之前标记资源已占用。
    ns.volumeLocks[lockId] = true
    // 通知等待者重新检查各自的键，本次取得的键仍处于占用状态。
    ns.cond.Broadcast()
}

// 结束一次资源操作，允许等待同一镜像或文件系统的请求继续。
func (ns *NodeServer) unlockVolume(lockId string)
{
    // 与取锁方共用互斥锁，避免删除记录时被并发检查或更新。
    ns.mu.Lock()
    // 完成占用表更新和广播后释放互斥锁。
    defer ns.mu.Unlock()
    // 移除占用记录，使下一位等待者能够取得该资源。
    delete(ns.volumeLocks, lockId)
    // 唤醒所有等待者，由各自的循环判断所需资源是否已释放。
    ns.cond.Broadcast()
}

// 按固定间隔检查用户态后端，尝试恢复仍有设备或挂载依赖的服务。
func (ns *NodeServer) restarter()
{
    // Restart dead storage daemons at regular intervals. Otherwise volume I/O
    // may hang and may even lead to a kernel panic if panic_on_hung_task is set.
    // 创建周期定时器，传入的恢复间隔必须为正。
    ticker := time.NewTicker(ns.restartInterval)
    // 恢复协程退出时停止定时器，循环本身没有主动退出分支。
    defer ticker.Stop()
    // 各轮恢复在同一协程中顺序执行，上一轮完成后再等待下一次触发。
    for
    {
        // 阻塞到定时器发出下一次检查信号。
        <-ticker.C
        // 根据节点启动时选定的映射方式决定要检查的块设备状态。
        if (ns.method == MOUNT_VDUSE)
        {
            // 重新比对 vDPA 总线、状态文件和存储进程。
            ns.restoreVduseDaemons()
        }
        else if (ns.method == MOUNT_UBLK)
        {
            // UBLK 节点按状态文件逐个检查原设备的用户态后端。
            ns.restoreUblkDaemons()
        }
        // 每轮都检查 NFS 子目录引用和服务存活情况。
        ns.restoreNfsDaemons()
    }
}

// 把 VDUSE 状态文件与总线快照相互核对，恢复后端并清理遗留设备。
func (ns *NodeServer) restoreVduseDaemons()
{
    // 状态目录不可用时无法区分丢失记录和未管理设备，跳过整轮恢复。
    if st, err := os.Stat(ns.stateDir); err != nil || !st.IsDir()
    {
        klog.Warningf("state dir %s is not available, skipping VDUSE recovery", ns.stateDir)
        // 暂不执行孤立设备清理，等待后续检查。
        return
    }
    // 只匹配驱动为 VDUSE 映射保存的 JSON 文件。
    pattern := ns.stateDir+"vitastor-vduse-*.json"
    // 取得本轮需要核对的状态文件路径。
    stateFiles, err := filepath.Glob(pattern)
    // 匹配模式出错仅记录错误，后续仍会查询总线。
    if (err != nil)
    {
        klog.Errorf("failed to list %s: %v", pattern, err)
    }
    // 准备接收 vDPA 工具返回的设备清单及其属性。
    devList := make(map[string]interface{})
    // example output: {"dev":{"test1":{"type":"block","mgmtdev":"vduse","vendor_id":0,"max_vqs":16,"max_vq_size":128}}}
    // 一次读取总线设备快照，供所有状态检查和孤立设备清理共用。
    devListJSON, _, err := system("/sbin/vdpa", "-j", "dev", "list")
    // 总线查询失败时不能把设备当作已经消失。
    if (err != nil)
    {
        // 放弃本轮核对，保留现有状态等待重试。
        return
    }
    // 将工具输出解析为可按设备名查询的对象。
    err = json.Unmarshal(devListJSON, &devList)
    // 确认设备清单位于预期的对象字段中。
    devs, ok := devList["dev"].(map[string]interface{})
    // 解析出错或清单结构不符时不依据该快照删除设备。
    if (err != nil || !ok)
    {
        klog.Errorf("/sbin/vdpa -j dev list returned bad JSON (error %v): %v", err, string(devListJSON))
        // 停止本轮恢复，避免把无效清单当成空总线。
        return
    }
    // 逐个检查已保存的映射，与同一份总线快照对照。
    for _, stateFile := range stateFiles
    {
        // 由单设备检查决定清理失效记录还是重启存储后端。
        ns.checkVduseState(stateFile, devs)
    }
    // 再从总线反查缺少状态记录且没有绑定磁盘的遗留设备。
    ns.cleanOrphanVduseDevices(devs)
}

// 核实一个 VDUSE 映射是否仍在总线上，并按原参数恢复失去的后端。
func (ns *NodeServer) checkVduseState(stateFile string, devs map[string]interface{})
{
    // Check if VDPA device is still added to the bus
    // 从状态文件名取得映射时生成的 vDPA 名称。
    vdpaId := filepath.Base(stateFile)
    // 去掉 JSON 扩展名，使名称能直接索引总线快照。
    vdpaId = vdpaId[0:len(vdpaId)-5]
    // 快照中没有该设备时，优先清理映射记录而不启动后端。
    if (devs[vdpaId] == nil)
    {
        // Unused, clean it up
        // 按总线标识清理遗留状态和进程，辅助函数会再次检查设备情况。
        unmapVduseById(ns.stateDir, vdpaId)
        // 该记录不再进入后续的存活检查。
        return
    }

    // Read state file
    // 读取原镜像和集群配置，确定本次恢复需要占用的资源。
    stateJSON, err := os.ReadFile(stateFile)
    // 文件可能已被回收路径删除，读取失败时跳过此项。
    if (err != nil)
    {
        klog.Warningf("error reading state file %v: %v", stateFile, err)
        // 保留其他设备的恢复机会，不中断整轮扫描。
        return
    }
    // 用块设备状态结构接收保存的后端参数。
    var state DeviceState
    // 解析镜像名、配置路径和原映射的读写属性。
    err = json.Unmarshal(stateJSON, &state)
    // 损坏的状态无法提供可信的恢复参数。
    if (err != nil)
    {
        klog.Warningf("state file %v contains invalid JSON (error %v): %v", stateFile, err, string(stateJSON))
        // 本轮不使用解析失败的记录启动存储进程。
        return
    }

    // Lock volume
    // 与该镜像的暂存、发布、扩容和回收操作互斥。
    ns.lockVolume(state.ConfigPath+":block:"+state.Image)
    // 后续任一分支退出都释放镜像占用。
    defer ns.unlockVolume(state.ConfigPath+":block:"+state.Image)

    // Recheck state file after locking
    // 等待期间卷可能已被回收，持锁后重新读取文件，仅检查是否仍可读。
    _, err = os.ReadFile(stateFile)
    // 状态文件已经不可读时放弃使用加锁前取得的参数。
    if (err != nil)
    {
        klog.Warningf("state file %v disappeared, skipping volume", stateFile)
        // 避免为刚被解绑的映射重新启动进程。
        return
    }

    // Check if the storage daemon is still active
    // 用状态目录和总线标识推导对应的进程号文件。
    pidFile := ns.stateDir + vdpaId + ".pid"
    // 默认后端不可确认存活，只有进程探测成功才改写。
    exists := false
    // 从进程号文件解析 PID 并取得进程句柄。
    proc, err := findByPidFile(pidFile)
    // 取得句柄后还需确认该 PID 当前可被探测。
    if (err == nil)
    {
        // 发送零号信号检查进程可达性，不要求进程退出。
        exists = proc.Signal(syscall.Signal(0)) == nil
    }
    // 进程号读取失败或信号探测失败时尝试恢复后端。
    if (!exists)
    {
        // Restart daemon
        klog.Warningf("restarting storage daemon for volume %v (VDPA ID %v)", state.Image, vdpaId)
        // 沿用原总线名、镜像、配置和读写属性重新创建 VDUSE 导出。
        err = startStorageDaemon(vdpaId, state.Image, pidFile, state.ConfigPath, state.Readonly)
        // 启动失败后区分镜像已消失和其他可能暂时存在的错误。
        if (err != nil)
        {
            klog.Warningf("failed to restart storage daemon for volume %v: %v", state.Image, err)
            // The image is gone (deleted while the daemon was down): retrying every check forever
            // only spams the log. Drop the state; the device itself is handled by unmapVduseById
            // (deleted if no disk is bound, otherwise left alone — deleting it would hang).
            // 仅当错误文本包含指定的不存在提示时放弃后续恢复。
            if (strings.Contains(err.Error(), "does not exist"))
            {
                klog.Errorf("image %v of VDPA device %v no longer exists: giving up on it", state.Image, vdpaId)
                // 清除恢复记录，已绑定磁盘且后端失活时辅助函数会保留总线设备。
                unmapVduseById(ns.stateDir, vdpaId)
            }
        }
    }
}

// cleanOrphanVduseDevices removes vitastor-vduse-* VDPA devices that have no state file and no
// bound block device: leftovers of attach attempts that failed before virtio-blk probed them
// (the daemon was killed first). Devices with a bound disk are only reported.
// 检查总线上没有可用状态记录的驱动设备，只尝试删除未绑定磁盘的项。
func (ns *NodeServer) cleanOrphanVduseDevices(devs map[string]interface{})
{
    // 逐个检查本轮总线快照中的设备名。
    for vdpaId := range devs
    {
        // 用驱动生成的名称前缀限定清理范围。
        if (!strings.HasPrefix(vdpaId, "vitastor-vduse-"))
        {
            // 跳过其他使用者创建的 vDPA 设备。
            continue
        }
        // 能够查到对应状态文件时仍交由正常恢复流程管理。
        if _, err := os.Stat(ns.stateDir + vdpaId + ".json"); err == nil
        {
            // 有状态记录的设备不参与孤立设备删除。
            continue
        }
        // 即使查不到状态记录，也要先检查内核是否已绑定块设备。
        if (vduseBlockDev(vdpaId) != "")
        {
            klog.Errorf("VDPA device %s has a bound block device but no state file: not touching it (deleting a device without a live daemon hangs the kernel)", vdpaId)
            // 保留已绑定磁盘的设备，避免后端失活时删除操作卡住内核。
            continue
        }
        klog.Warningf("removing orphan VDPA device %s (no state file, no block device)", vdpaId)
        // 尝试从总线移除无可查状态且无绑定磁盘的设备，失败后继续检查其他项。
        if _, _, err := system("/sbin/vdpa", "-j", "dev", "del", vdpaId); err != nil
        {
            klog.Errorf("failed to remove orphan VDPA device %s: %v", vdpaId, err)
        }
    }
}

// 枚举 UBLK 映射记录，按原设备编号检查是否需要恢复。
func (ns *NodeServer) restoreUblkDaemons()
{
    // 限定本轮只读取 UBLK 后端的状态文件。
    pattern := ns.stateDir+"vitastor-ublk-*.json"
    // 查找状态目录中所有符合命名约定的映射记录。
    stateFiles, err := filepath.Glob(pattern)
    // 路径模式匹配失败时记录错误，随后按实际取得的列表处理。
    if (err != nil)
    {
        klog.Errorf("failed to list %s: %v", pattern, err)
    }
    // 没有映射记录时无需启动设备恢复。
    if (len(stateFiles) == 0)
    {
        // 结束本轮 UBLK 检查。
        return
    }
    // 每个状态文件对应一个待检查的 UBLK 设备。
    for _, stateFile := range stateFiles
    {
        // 去掉状态目录和固定文件名前缀，留下设备号及扩展名。
        deviceNum := stateFile[len(ns.stateDir) + len("vitastor-ublk-") :]
        // 移除 JSON 后缀，得到构造原设备路径所需的编号。
        deviceNum = deviceNum[0:len(deviceNum)-5]
        // 逐个检查设备后端，单个设备失败不会阻止下一项。
        ns.checkUblkState(deviceNum)
    }
}

// 使用已有 UBLK 设备号恢复用户态进程，维持原设备路径。
func (ns *NodeServer) checkUblkState(deviceNum string)
{
    // Check if the ublk daemon is still active

    // Read state file
    // 按设备编号定位对应的持久化映射参数。
    stateFile := ns.stateDir + "vitastor-ublk-" + deviceNum + ".json"
    // 读取用于确定镜像锁键和恢复选项的记录。
    stateJSON, err := os.ReadFile(stateFile)
    // 读取失败时无法确定该设备对应的镜像。
    if (err != nil)
    {
        klog.Warningf("error reading state file %v: %v", stateFile, err)
        // 跳过当前设备，后续轮次可再次查找其状态。
        return
    }
    // 准备接收 UBLK 与 VDUSE 共用的块设备状态。
    var state DeviceState
    // 从 JSON 还原配置路径、镜像名和只读属性。
    err = json.Unmarshal(stateJSON, &state)
    // 解析失败时不能据此恢复设备。
    if (err != nil)
    {
        klog.Warningf("state file %v contains invalid JSON (error %v): %v", stateFile, err, string(stateJSON))
        // 保留原文件并结束当前设备的检查。
        return
    }

    // Lock volume
    // 按集群配置和镜像名与前台块卷操作互斥。
    ns.lockVolume(state.ConfigPath+":block:"+state.Image)
    // 不论进程已存活还是恢复失败，退出时都归还镜像操作权。
    defer ns.unlockVolume(state.ConfigPath+":block:"+state.Image)

    // Recheck state file after locking
    // 持锁后再次检查文件是否可读，防止等待期间映射已被回收。
    _, err = os.ReadFile(stateFile)
    // 复查失败时不再使用先前解析出的镜像参数。
    if (err != nil)
    {
        klog.Warningf("state file %v disappeared, skipping volume", stateFile)
        // 停止本次恢复，避免重新接管已被移除的设备。
        return
    }

    // Check if the vitastor-ublk process is still active
    // 用原设备号定位 UBLK 后端的进程号文件。
    pidFile := ns.stateDir + "vitastor-ublk-" + deviceNum + ".pid"
    // 先按进程未确认存活处理，等待探测结果。
    exists := false
    // 尝试从进程号记录取得后端进程句柄。
    proc, err := findByPidFile(pidFile)
    // 进程号有效时继续向操作系统确认进程是否可达。
    if (err == nil)
    {
        // 零号信号成功才视为后端仍在运行。
        exists = proc.Signal(syscall.Signal(0)) == nil
    }
    // 无法确认进程存活时才请求接管原设备。
    if (!exists)
    {
        // Restart daemon
        klog.Warningf("recovering UBLK device /dev/ublkb%v for volume %v", deviceNum, state.Image)
        // 传入原块设备路径触发恢复模式，沿用原镜像配置和只读属性。
        _, err = mapUblk(ns.stateDir, state.Image, state.ConfigPath, state.Readonly, "/dev/ublkb"+deviceNum)
        // 恢复失败只记录错误，后续能否重试取决于映射状态文件是否仍在。
        if (err != nil)
        {
            klog.Warningf("failed to recover ublk device for volume %v: %v", state.Image, err)
        }
    }
}

// 扫描本地 NFS 服务记录，恢复仍在使用的服务并回收闲置根挂载。
func (ns *NodeServer) restoreNfsDaemons()
{
    // 只匹配驱动按共享根标识保存的 NFS 状态文件。
    pattern := ns.stateDir+"vitastor-nfs-*.json"
    // 取得本轮待核实的 NFS 服务记录。
    stateFiles, err := filepath.Glob(pattern)
    // 匹配失败时记录错误，后续按返回的文件列表决定是否继续。
    if (err != nil)
    {
        klog.Errorf("failed to list %s: %v", pattern, err)
    }
    // 没有状态文件就没有可据以恢复的服务参数。
    if (len(stateFiles) == 0)
    {
        // 结束本轮 NFS 恢复。
        return
    }
    // Check all state files and try to restore active mounts
    // 按共享根逐项处理，避免将一个服务的引用用于其他服务。
    for _, stateFile := range stateFiles
    {
        // 检查此记录对应的挂载引用和本地服务进程。
        ns.checkNfsState(stateFile)
    }
}

// 读取 NFS 状态，由调用方决定文件不存在能否视为空状态。
func (ns *NodeServer) readNfsState(stateFile string, allowNotExists bool) (*NfsState, error)
{
    // 一次读取保存的服务参数、端口和根挂载位置。
    stateJSON, err := os.ReadFile(stateFile)
    // 先区分允许的文件缺失与其他读盘错误。
    if (err != nil)
    {
        // 仅在调用方允许且文件确实不存在时返回空状态。
        if (allowNotExists && os.IsNotExist(err))
        {
            // 用空对象和空错误表示可继续新建或无需再清理。
            return nil, nil
        }
        klog.Warningf("error reading state file %v: %v", stateFile, err)
        // 其余读取错误交给调用方，避免把不可读文件直接当作新服务。
        return nil, err
    }
    // 为反序列化准备一个独立的 NFS 状态对象。
    var state NfsState
    // 解析共享文件系统、池、挂载路径和端口。
    err = json.Unmarshal(stateJSON, &state)
    // 无效 JSON 不能用于重启进程或判定挂载归属。
    if (err != nil)
    {
        klog.Warningf("state file %v contains invalid JSON (error %v): %v", stateFile, err, string(stateJSON))
        // 将解析错误交回调用方，不返回部分解析的记录。
        return nil, err
    }
    // 返回完整解析的状态，供后续加锁、复用或回收。
    return &state, nil
}

// 按活跃子目录引用判断一个 NFS 服务应当重启还是回收。
func (ns *NodeServer) checkNfsState(stateFile string)
{
    // Read state file to determine the lock ID
    // 先要求状态文件存在，从中取得锁定共享文件系统所需的字段。
    state, err := ns.readNfsState(stateFile, false)
    // 无法读取初始状态时没有可靠的文件系统锁键。
    if (err != nil)
    {
        // 跳过此记录，继续检查其他共享根。
        return
    }
    // Lock FS
    // 锁键只包含配置路径和文件系统名，同一文件系统的不同池也会串行操作。
    lockId := state.ConfigPath+":fs:"+state.FsName
    // 等待同一文件系统的发布或解绑完成后再检查引用。
    ns.lockVolume(lockId)
    // 从复查状态到重启或清理结束始终保留文件系统操作权。
    defer ns.unlockVolume(lockId)
    // Recheck state and mounts under the lock: publish/unpublish may have changed
    // both while this recovery attempt was waiting for the lock.
    // 持锁后重新解析当前状态，允许等待过程中记录已被删除。
    state, err = ns.readNfsState(stateFile, true)
    // 复查出错或文件已消失时不再依据旧状态采取动作。
    if (err != nil || state == nil)
    {
        // 结束本次恢复并释放文件系统锁。
        return
    }
    // 从当前挂载命名空间取得按端口分组的卷子目录引用。
    activeNfs, err := ns.listActiveNFS()
    // 无法读取活跃引用时不能判定共享根已经闲置。
    if (err != nil)
    {
        // 保留服务和状态，等待下一轮重新检查。
        return
    }
    // 从状态文件的基本名推导同一服务的进程号文件。
    pidFile := ns.stateDir + filepath.Base(stateFile)
    // 将状态文件扩展名换成进程号文件扩展名。
    pidFile = pidFile[0:len(pidFile)-5] + ".pid"
    // 该监听端口没有卷子目录挂载时，进入闲置根回收流程。
    if (len(activeNfs[state.Port]) == 0)
    {
        // This is a stale state file. Remove the root staging mount before
        // stopping the daemon, otherwise a dead hidden NFS mount may remain.
        klog.Warningf("state file %v contains stale mount at port %d, removing it", stateFile, state.Port)
        // 查明状态中记录的路径是否仍挂着本地 NFS 根。
        mounted, merr := ns.isNfsRootMounted(state.Path)
        // 查询根挂载失败只记警告，后续仍会尝试停止服务。
        if (merr != nil)
        {
            klog.Warningf("failed to list mounts while removing stale NFS state %v: %v", stateFile, merr)
        }
        else if (mounted)
        {
            // 确认根仍挂载时先卸载并清理目录，再允许终止服务。
            err = mount.CleanupMountPoint(state.Path, ns.mounter, false)
            // 根卸载失败时仍可能存在依赖该服务的挂载。
            if (err != nil)
            {
                klog.Errorf("failed to unmount stale NFS mount %v: %v", state.Path, err)
                // 保留服务和状态，等待后续恢复检查再次清理。
                return
            }
        }
        // 无活跃子目录且未因卸载失败返回时，通知服务退出并删除记录。
        ns.stopNFS(stateFile, pidFile)
        // 闲置服务处理结束，不再进入重启分支。
        return
    }
    // Check PID file
    // 有卷仍在引用该端口时，先假定服务存活情况未知。
    exists := false
    // 读取本地 NFS 服务的进程号并查找进程。
    proc, err := findByPidFile(pidFile)
    // 取得进程句柄后进一步探测其可达性。
    if (err == nil)
    {
        // 零号信号成功表示该 PID 当前可被探测。
        exists = proc.Signal(syscall.Signal(0)) == nil
    }
    // 存在活跃挂载却无法确认服务存活时尝试恢复。
    if (!exists)
    {
        // 在原端口重启以服务已有挂载，失败由重启函数记录。
        ns.restartNFS(state, pidFile)
    }
}

// NodeStageVolume mounts the volume to a staging path on the node.
// 将镜像准备成节点暂存挂载，VitastorFS 的共享根留到发布阶段处理。
func (ns *NodeServer) NodeStageVolume(ctx context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error)
{
    klog.Infof("received node stage volume request %+v", protosanitizer.StripSecrets(req))

    // 准备接收控制器编码在卷标识中的字符串参数。
    ctxVars := make(map[string]string)
    // 还原镜像名、配置路径以及可能存在的共享文件系统信息。
    err := json.Unmarshal([]byte(req.VolumeId), &ctxVars)
    // 卷标识无法解码时不能选取正确的存储后端。
    if (err != nil)
    {
        // 以内部错误结束暂存，尚未创建本地映射。
        return nil, status.Error(codes.Internal, "volume ID not in JSON format")
    }
    // 检查配置文件和 etcd 地址，后续仍使用卷标识中的原始参数。
    _, err = GetConnectionParams(ctxVars)
    // 连接配置不可用时停止准备设备。
    if (err != nil)
    {
        // 把配置检查错误原样返回给节点调用方。
        return nil, err
    }
    // 取得控制器已经拼接好前缀的镜像名。
    volName := ctxVars["name"]

    // VitastorFS 卷通过发布阶段的共享 NFS 服务提供目录。
    if (ctxVars["vitastorfs"] != "")
    {
        // 直接确认暂存阶段完成，此时尚未创建卷子目录。
        return &csi.NodeStageVolumeResponse{}, nil
    }

    // 独占该集群配置下的镜像，防止重复映射或与回收交错。
    ns.lockVolume(ctxVars["configPath"]+":block:"+volName)
    // 所有成功和失败出口都释放镜像占用。
    defer ns.unlockVolume(ctxVars["configPath"]+":block:"+volName)

    // 取得 kubelet 为此卷指定的节点级暂存路径。
    targetPath := req.GetStagingTargetPath()
    // 裸块需要文件作为绑定目标，文件系统卷需要目录。
    isBlock := req.GetVolumeCapability().GetBlock() != nil

    // Check that it's not already mounted
    // 先检查暂存位置是否已有挂载，为重复请求避免再次映射。
    notmnt, err := mount.IsNotMountPoint(ns.mounter, targetPath)
    // 挂载检查成功时才能区分已挂载和已有空目标。
    if (err == nil)
    {
        // 检查结果为已挂载时沿用现有暂存点，不重新验证设备来源。
        if (!notmnt)
        {
            // NodeStageVolume must be idempotent (CSI spec): kubelet stages the volumes of running pods
            // again after its own restart and retries forever on error. kubelet gives every volume
            // its own staging path, so what is mounted here is the requested volume
            klog.Infof("target path %s is already mounted, nothing to do", targetPath)
            // 重复暂存请求直接成功，保留运行中工作负载的挂载。
            return &csi.NodeStageVolumeResponse{}, nil
        }
        // 准备检查尚未挂载的目标究竟是目录还是文件。
        var finfo os.FileInfo
        // 读取现有目标属性，判断是否符合本次卷访问类型。
        finfo, err = os.Stat(targetPath)
        // 路径属性获取失败时无法安全决定是否重建目标。
        if (err != nil)
        {
            klog.Errorf("failed to stat %s: %v", targetPath, err)
            // 直接返回属性查询错误，不继续映射设备。
            return nil, err
        }
        // 文件系统卷要求目录，裸块卷要求非目录目标，类型不符时重建。
        if (finfo.IsDir() != (!isBlock))
        {
            // 先移除类型错误的旧目标，不递归删除目录内容。
            err = os.Remove(targetPath)
            // 已有目标无法移除时不尝试覆盖它。
            if (err != nil)
            {
                klog.Errorf("failed to remove %s (to recreate it with correct type): %v", targetPath, err)
                // 保留删除失败的原因并终止暂存。
                return nil, err
            }
            // 将已删除的目标标记为不存在，复用下方的创建流程。
            err = os.ErrNotExist
        }
    }
    // 处理初次检查失败或旧目标被移除后的创建需求。
    if (err != nil)
    {
        // 只有目标不存在时才允许自动补建。
        if (os.IsNotExist(err))
        {
            // 裸块绑定挂载需要先准备一个文件路径。
            if (isBlock)
            {
                // 以读写方式创建权限为 0600 的占位文件，后续把设备绑定到这里。
                pathFile, err := os.OpenFile(targetPath, os.O_CREATE|os.O_RDWR, 0o600)
                // 文件创建失败时设备尚未映射，无需解除映射。
                if (err != nil)
                {
                    klog.Errorf("failed to create block device mount target %s with error: %v", targetPath, err)
                    // 返回创建错误，让调用方处理暂存路径问题。
                    return nil, err
                }
                // 绑定挂载只需要路径，创建后立即关闭文件描述符。
                err = pathFile.Close()
                // 关闭占位文件失败时不进入设备准备阶段。
                if (err != nil)
                {
                    klog.Errorf("failed to close %s with error: %v", targetPath, err)
                    // 将关闭失败交给暂存调用方。
                    return nil, err
                }
            }
            else
            {
                // 文件系统卷递归补齐暂存目录，创建权限受进程掩码约束。
                err := os.MkdirAll(targetPath, 0777)
                // 目录准备失败时停止后续格式化和挂载。
                if (err != nil)
                {
                    klog.Errorf("failed to create fs mount target %s with error: %v", targetPath, err)
                    // 返回目录创建错误，此时没有新增设备映射。
                    return nil, err
                }
            }
        }
        else
        {
            // 除路径不存在外的挂载检查错误直接返回。
            return nil, err
        }
    }

    // 保存后续挂载用的设备路径，以及 VDUSE 回退时需要的总线标识。
    var devicePath, vdpaId string
    // 按节点初始化时探测到的方式选择映射实现。
    if (ns.method == MOUNT_UBLK)
    {
        // 以可写方式新建 UBLK 映射，空恢复路径表示不接管旧设备。
        devicePath, err = mapUblk(ns.stateDir, volName, ctxVars["configPath"], false, "")
    }
    else if (ns.method == MOUNT_VDUSE)
    {
        // VDUSE 映射同时返回磁盘路径和总线名，后者用于失败回收。
        devicePath, vdpaId, err = mapVduse(ns.stateDir, volName, ctxVars, false)
    }
    else /* if (ns.method == MOUNT_NBD) */
    {
        // 其余节点通过 NBD 映射镜像，这里同样没有开启后端只读。
        devicePath, err = mapNbd(volName, ctxVars, false)
    }
    // 映射函数报错时尚未进入本函数的挂载回退区。
    if (err != nil)
    {
        // 直接传播映射错误，映射过程中产生的资源由对应辅助函数处理。
        return nil, err
    }

    // 组合系统挂载接口和命令执行器，用于识别磁盘格式及挂载设备。
    diskMounter := &mount.SafeFormatAndMount{Interface: ns.mounter, Exec: utilexec.New()}
    // 裸块访问保留磁盘原始内容，跳过文件系统探测和格式化。
    if (isBlock)
    {
        klog.Infof("bind-mounting %s to %s", devicePath, targetPath)
        // 把块设备直接绑定到暂存文件，等待挂载调用返回。
        err = diskMounter.Mount(devicePath, targetPath, "", []string{"bind"})
    }
    else
    {
        // Check existing format
        // 为文件系统卷保存操作前探测到的磁盘格式。
        var existingFormat string
        // 检查磁盘是否已有文件系统，决定能否执行首次格式化。
        existingFormat, err = diskMounter.GetDiskFormat(devicePath)
        // 磁盘探测失败时不能将其当成空盘。
        if (err != nil)
        {
            klog.Errorf("failed to get disk format for path %s, error: %v", err)
            // 转入映射回退流程，保留探测失败原因。
            goto unmap
        }

        // Format the device (ext4 or xfs)
        // 读取请求指定的文件系统类型，用于格式化、挂载和扩容分派。
        fsType := req.GetVolumeCapability().GetMount().GetFsType()
        // 以调用方提供的挂载选项为基础补充驱动所需选项。
        opt := req.GetVolumeCapability().GetMount().GetMountFlags()
        // 标记底层设备依赖网络存储。
        opt = append(opt, "_netdev")
        // 单节点或多节点只读访问模式都要求挂载只读，已有该选项时避免重复添加。
        if ((req.VolumeCapability.AccessMode.Mode == csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY ||
            req.VolumeCapability.AccessMode.Mode == csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY) &&
            !Contains(opt, "ro"))
        {
            // 把访问模式的只读要求落实到文件系统挂载参数。
            opt = append(opt, "ro")
        }
        // XFS 卷可能与其克隆具有相同的文件系统标识。
        if (fsType == "xfs")
        {
            // 允许挂载具有重复标识的 XFS 文件系统。
            opt = append(opt, "nouuid")
        }
        // 以最终挂载选项判断是否允许格式化和在线扩容。
        readOnly := Contains(opt, "ro")
        // 只有未探测到现有格式且允许写入时才执行专用格式化流程。
        if (existingFormat == "" && !readOnly)
        {
            // 按请求类型选择驱动专门配置的格式化参数。
            switch fsType
            {
                // 新建 ext4 时调整保留空间和初始化方式。
                case "ext4":
                    // 取消保留块比例，跳过预先丢弃并延迟初始化 inode 表与日志。
                    args := []string{"-m0", "-Enodiscard,lazy_itable_init=1,lazy_journal_init=1", devicePath}
                    // 等待 ext4 格式化结束，失败结果交给统一回退判断。
                    _, err = systemCombined("mkfs.ext4", args...)
                // 新建 XFS 时使用该文件系统自己的格式化工具。
                case "xfs":
                    // 创建 XFS 时跳过对整个底层设备的预先丢弃。
                    _, err = systemCombined("mkfs.xfs", "-K", devicePath)
            }
            // 专用格式化命令失败后不能继续挂载。
            if (err != nil)
            {
                // 解除本次映射并向上游保留格式化错误。
                goto unmap
            }
        }

        klog.Infof("formatting and mounting %s to %s with FS %s, options: %v", devicePath, targetPath, fsType, opt)
        // 交由挂载工具按最终选项处理磁盘格式并挂入暂存目录。
        err = diskMounter.FormatAndMount(devicePath, targetPath, fsType, opt)
        if (err == nil)
        {
            klog.Infof("successfully mounted %s to %s", devicePath, targetPath)
        }

        // Try to run online resize on mount.
        // FIXME: Implement online resize. It requires online resize support in vitastor-nbd.
        // 只有挂载成功且原先已有文件系统的可写卷才尝试在线扩容。
        if (err == nil && existingFormat != "" && !readOnly)
        {
            // 根据请求中的文件系统类型选择挂载后的扩容方式。
            switch (fsType)
            {
                // 已有 ext4 卷可在挂载后使用新增的设备空间。
                case "ext4":
                    // 对块设备执行 ext4 扩容，并保存命令结果。
                    _, err = systemCombined("resize2fs", devicePath)
                // 已有 XFS 卷进入对应的在线扩容分支。
                case "xfs":
                    // 此处向 XFS 扩容工具传设备路径，显式节点扩容接口使用挂载路径。
                    _, err = systemCombined("xfs_growfs", devicePath)
            }
        }
    }
    // 裸块绑定、文件系统挂载或挂载后的扩容任一步失败都会进入回退。
    if (err != nil)
    {
        klog.Errorf(
            "failed to mount device path (%s) to path (%s) for volume (%s) error: %s",
            devicePath, targetPath, volName, err,
        )
        // 直接转入解除映射流程，扩容失败时这里没有先卸载已成功的挂载。
        goto unmap
    }
    // 暂存挂载及所需扩容均未报错后，通知 kubelet 可以继续发布。
    return &csi.NodeStageVolumeResponse{}, nil

// 映射成功后的失败出口按原后端回收设备，保留触发回退的错误。
unmap:
    // 按创建映射时使用的方式选择对应的释放操作。
    if (ns.method == MOUNT_UBLK)
    {
        // 按设备路径解除 UBLK 映射并尝试清除状态和进程号记录。
        unmapUblk(ns.stateDir, devicePath)
    }
    else if (ns.method == MOUNT_VDUSE)
    {
        // 用映射时保存的总线名回收 VDUSE，无需再从磁盘路径反查。
        unmapVduseById(ns.stateDir, vdpaId)
    }
    else /* if (ns.method == MOUNT_NBD) */
    {
        // 按内核设备路径向 NBD 后端请求解除映射。
        unmapNbd(devicePath)
    }
    // 把原始暂存错误交回调用方，解除映射函数没有返回清理结果。
    return nil, err
}

// NodeUnstageVolume unstages the volume from the staging path
// 撤销节点级暂存挂载，根据卸载前的其他引用决定是否释放块设备。
func (ns *NodeServer) NodeUnstageVolume(ctx context.Context, req *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error)
{
    klog.Infof("received node unstage volume request %+v", protosanitizer.StripSecrets(req))

    // 准备从卷标识恢复回收时需要的资源键。
    ctxVars := make(map[string]string)
    // 解析控制器保存的卷名、配置路径和文件系统类型。
    err := json.Unmarshal([]byte(req.VolumeId), &ctxVars)
    // 卷标识损坏时无法与其他卷操作使用一致的锁键。
    if (err != nil)
    {
        // 以内部错误拒绝无法识别的暂存回收请求。
        return nil, status.Error(codes.Internal, "volume ID not in JSON format")
    }
    // 取出镜像名，供块卷回收与前台请求共用同一把锁。
    volName := ctxVars["name"]

    // VitastorFS 没有在暂存阶段建立独立的设备挂载。
    if (ctxVars["vitastorfs"] != "")
    {
        // 共享根由取消发布路径检查回收，当前阶段直接成功。
        return &csi.NodeUnstageVolumeResponse{}, nil
    }

    // 独占镜像，避免查询引用期间同一卷又被发布或恢复。
    ns.lockVolume(ctxVars["configPath"]+":block:"+volName)
    // 无论挂载是否存在，结束时都归还镜像操作权。
    defer ns.unlockVolume(ctxVars["configPath"]+":block:"+volName)

    // 取得本次要清理的节点暂存位置。
    targetPath := req.GetStagingTargetPath()
    // 在卸载前从挂载表解析设备来源，保留后续解除映射所需的路径。
    devicePath, err := GetDeviceNameFromMount(targetPath)
    // 设备来源查询失败时不继续删除挂载。
    if (err != nil)
    {
        // 辅助函数返回不存在错误时将其映射成 CSI 的未找到状态。
        if (os.IsNotExist(err))
        {
            // 告知调用方本次查询所需的目标不存在。
            return nil, status.Error(codes.NotFound, "Target path not found")
        }
        // 其他挂载表解析错误保持原样返回。
        return nil, err
    }
    // 挂载表中没有对应来源时按未挂载的暂存目标处理。
    if (devicePath == "")
    {
        // volume not mounted
        klog.Warningf("%s is not a mountpoint, deleting", targetPath)
        // 尝试删除遗留文件或空目录，删除结果不影响本次应答。
        os.Remove(targetPath)
        // 没有找到挂载时直接成功，不再尝试按镜像名解除映射。
        return &csi.NodeUnstageVolumeResponse{}, nil
    }

    // 在清理暂存点前取得同一挂载的其他引用快照。
    refList, err := ns.mounter.GetMountRefs(targetPath)
    // 无法确定其他使用者时停止回收。
    if (err != nil)
    {
        // 保留暂存点和设备映射，向调用方返回引用查询错误。
        return nil, err
    }
    // 仍有其他引用时只发出警告，接下来仍会卸载暂存点。
    if (len(refList) > 0)
    {
        klog.Warningf("%s is still referenced: %v", targetPath, refList)
    }

    // unmount
    // 卸载节点暂存点并清理目标路径，设备映射暂时保留。
    err = mount.CleanupMountPoint(targetPath, ns.mounter, false)
    // 挂载点清理失败时不继续断开底层设备。
    if (err != nil)
    {
        // 返回卸载错误，让后续请求有机会重新回收。
        return nil, err
    }

    // unmap device
    // 只有卸载前未发现其他引用时才请求解除底层映射。
    if (len(refList) == 0)
    {
        // 根据节点使用的块设备后端选择释放方式。
        if (ns.method == MOUNT_UBLK)
        {
            // 解除 UBLK 设备并按编号清理本地映射记录。
            unmapUblk(ns.stateDir, devicePath)
        }
        else if (ns.method == MOUNT_VDUSE)
        {
            // 从已解析的磁盘路径反查 VDUSE 总线标识，再清理设备和后端。
            unmapVduse(ns.stateDir, devicePath)
        }
        else /* if (ns.method == MOUNT_NBD) */
        {
            // 通过 NBD 设备路径请求断开镜像。
            unmapNbd(devicePath)
        }
    }

    // 暂存点已清理即可应答成功，有引用时设备保留，解除映射错误也不向上传递。
    return &csi.NodeUnstageVolumeResponse{}, nil
}

// 为一组可共享的 NFS 服务参数生成稳定的本地文件名标识。
func getNfsHash(ctxVars map[string]string) string
{
    // 将配置路径、文件系统名和池一起计算摘要，同池的不同卷名共享根挂载。
    sum := sha1.Sum([]byte(ctxVars["configPath"]+":fs:"+ctxVars["vitastorfs"]+":"+ctxVars["pool"]))
    // 把摘要编码成十六进制字符串，供状态文件和挂载目录共同使用。
    return hex.EncodeToString(sum[:])
}

// Mount or check if NFS is already mounted
// 在文件系统锁内取得可用的 NFS 根，优先复用或恢复已有挂载。
func (ns *NodeServer) mountNFS(ctxVars map[string]string) (string, error)
{
    // 按本次请求的集群、文件系统和池定位共享根。
    nfsHash := getNfsHash(ctxVars)
    // 用共享根标识找到保存网关参数的状态文件。
    stateFile := ns.stateDir+"vitastor-nfs-"+nfsHash+".json"
    // 为同一网关构造进程号文件路径，供探活和停止时使用。
    pidFile := ns.stateDir+"vitastor-nfs-"+nfsHash+".pid"
    // 在专用父目录下为该共享根确定唯一的挂载位置。
    mountPath := ns.nfsStageDir+"/"+nfsHash
    // 允许首次发布时没有状态文件，其他读取错误仍需返回。
    state, err := ns.readNfsState(stateFile, true)
    // 已有记录不可读或无法解析时不直接覆盖它。
    if (err != nil)
    {
        // 把状态读取错误交给发布路径处理。
        return "", err
    }
    // 发现旧记录后先核实真实挂载和服务，不能仅凭文件存在就复用。
    if (state != nil)
    {
        // 检查记录中的路径是否仍挂载本机导出的 NFS 根。
        mounted, merr := ns.isNfsRootMounted(state.Path)
        // 根挂载查询失败只记警告，返回的未挂载结果会阻止直接复用。
        if (merr != nil)
        {
            klog.Warningf("failed to list mounts while checking NFS state %v: %v", stateFile, merr)
        }
        // 池名和规范化路径都相同且根仍挂载时，才允许复用旧服务。
        if (state.Pool == ctxVars["pool"] &&
            filepath.Clean(state.Path) == filepath.Clean(mountPath) && mounted)
        {
            // 先通过进程号记录确认提供该挂载的本地服务仍可达。
            if (nfsDaemonAlive(pidFile))
            {
                // 已有服务可用时返回原根目录，避免为每个卷重复挂载。
                return state.Path, nil
            }
            // 根仍在但进程未确认存活时，优先在原端口重新启动服务。
            if (ns.restartNFS(state, pidFile) == nil)
            {
                // 重启命令成功后继续使用原有根挂载。
                return state.Path, nil
            }
        }
        // The state file may be left over from a crash between writing it and
        // mounting NFS, or the daemon/mount may be gone. Clean it up and remount
        // instead of trusting state.Path as an NFS mount.
        klog.Warningf("removing stale NFS state %v (path %v, port %d)", stateFile, state.Path, state.Port)
        // 旧记录不能复用且根仍挂载时，先清除该根挂载。
        if (mounted)
        {
            // 按旧记录中的实际路径卸载，避免遗留失去后端的挂载。
            err = mount.CleanupMountPoint(state.Path, ns.mounter, false)
            // 旧根卸载失败时不能在其上叠加新的挂载。
            if (err != nil)
            {
                klog.Errorf("failed to unmount stale NFS mount %v: %v", state.Path, err)
                // 保留旧服务记录并返回卸载失败原因。
                return "", err
            }
        }
        // 结束旧服务并清除其记录，为新网关准备同名状态文件。
        ns.stopNFS(stateFile, pidFile)
    }
    // 递归建立本次共享根所需的本地挂载目录。
    err = os.MkdirAll(mountPath, 0777)
    // 根目录无法准备时不启动新的网关。
    if (err != nil)
    {
        // 把目录创建错误返回给发布请求。
        return "", err
    }
    // Create a new mount
    // 先组装重启服务所需的固定参数，监听端口待启动后补入。
    state = &NfsState{
        // 保存本次请求使用的集群配置路径。
        ConfigPath: ctxVars["configPath"],
        // 指定网关要导出的 VitastorFS 名称。
        FsName:     ctxVars["vitastorfs"],
        // 保存供文件数据使用的池名。
        Pool:       ctxVars["pool"],
        // 记录计划使用的本机根挂载目录。
        Path:       mountPath,
    }
    klog.Infof("starting new NFS server for FS %v", state.FsName)
    // 启动本机 NFS 网关并收集标准输出，稍后从中提取实际端口。
    stdout, _, err := system(
        "/usr/bin/vitastor-nfs", "start",
        // 让网关写入该共享根专用的进程号文件。
        "--pidfile", pidFile,
        // 只在本机回环地址上提供 NFS 服务。
        "--bind", "127.0.0.1",
        // 首次启动由网关自动选择可用端口。
        "--port", "auto",
        // 通过卷标识指定的配置连接后端集群。
        "--config_path", state.ConfigPath,
        // 将指定的 VitastorFS 作为网关导出的文件系统。
        "--fs", state.FsName,
        // 把请求中的池传给网关作为文件数据池。
        "--pool", state.Pool,
        // 关闭端口映射服务注册，后续挂载直接指定端口。
        "--portmap", "0",
    )
    // 启动命令失败时尚未写入新的 NFS 状态。
    if (err != nil)
    {
        // 直接返回网关启动错误，不继续解析端口。
        return "", err
    }
    // 从启动输出提取端口数字，供挂载和恢复共同使用。
    match := regexp.MustCompile("Port: (\\d+)").FindStringSubmatch(string(stdout))
    // 启动输出未提供预期端口时无法建立明确的 NFS 连接。
    if (match == nil)
    {
        klog.Errorf("failed to find port in vitastor-nfs output: %v", string(stdout))
        // 尝试停止可能已启动的网关并删除对应记录。
        ns.stopNFS(stateFile, pidFile)
        // 向发布方说明无法从网关输出取得端口。
        return "", fmt.Errorf("failed to find port in vitastor-nfs output (bad vitastor-nfs version?)")
    }
    // 按十六位无符号范围解析端口，此处忽略转换错误。
    port, _ := strconv.ParseUint(match[1], 0, 16)
    // 把解析出的监听端口写入待保存的服务状态。
    state.Port = int(port)
    // Write state file
    // 将根目录、端口及后端参数序列化，供节点重启后读取。
    stateJSON, _ := json.Marshal(state)
    // 在实际挂载之前写入状态文件，新建文件权限为 0600。
    err = os.WriteFile(stateFile, stateJSON, 0600)
    // 状态写入失败后无法依靠该记录恢复网关。
    if (err != nil)
    {
        klog.Errorf("failed to write state file %v", stateFile)
        // 终止本次网关并清除可能只写入一部分的记录。
        ns.stopNFS(stateFile, pidFile)
        // 把状态文件写入错误传回发布路径。
        return "", err
    }
    // Mount NFS
    // 等待系统将本机网关导出的根挂载到共享目录。
    _, _, err = system(
        // 使用回环地址上的根导出作为 NFS 挂载源。
        "mount", "-t", "nfs", "127.0.0.1:/", state.Path,
        // 数据与挂载协议共用已取得的端口，并指定 NFSv3、软挂载、同步和无锁 TCP 选项。
        "-o", fmt.Sprintf("port=%d,mountport=%d,nfsvers=3,soft,sync,nolock,tcp", port, port),
    )
    // 网关已经启动且状态已经写入，根挂载失败时需要补偿清理。
    if (err != nil)
    {
        // 通知网关退出，同时移除进程号和状态文件。
        ns.stopNFS(stateFile, pidFile)
        // 将根挂载失败交回调用方，不能把普通目录当作共享根发布。
        return "", err
    }
    // 根挂载命令成功后才把路径交给发布流程创建卷子目录。
    return state.Path, nil
}

// Mount or check if NFS is already mounted
// 在发布失败或取消发布后检查共享根是否已无卷使用，再决定是否停服。
func (ns *NodeServer) checkStopNFS(ctxVars map[string]string)
{
    // 按与发布时相同的参数找回该共享服务的标识。
    nfsHash := getNfsHash(ctxVars)
    // 定位记录端口和服务参数的状态文件。
    stateFile := ns.stateDir+"vitastor-nfs-"+nfsHash+".json"
    // 定位停止服务需要读取的进程号文件。
    pidFile := ns.stateDir+"vitastor-nfs-"+nfsHash+".pid"
    // 按当前配置推导待卸载的根目录。
    mountPath := ns.nfsStageDir+"/"+nfsHash
    // 允许服务已被其他清理路径移除，读取失败也会得到空状态。
    state, err := ns.readNfsState(stateFile, true)
    // 此处只检查状态对象，文件缺失与读取失败都会跳过回收。
    if (state == nil)
    {
        // 没有可用端口记录时不尝试停止网关。
        return
    }
    // 重新读取当前挂载表，判断同端口是否还有其他卷子目录。
    activeNFS, err := ns.listActiveNFS()
    // 无法判断活跃挂载数量时保留共享服务。
    if (err != nil)
    {
        // 结束本次检查，避免误停仍被卷引用的网关。
        return
    }
    // 只要该服务端口下还有一个子目录挂载就继续提供共享根。
    if (len(activeNFS[state.Port]) > 0)
    {
        // 其他卷仍在使用，当前解绑不负责关闭网关。
        return
    }
    // All volume mounts are detached, unmount the root mount and kill the server
    // 最后一个卷引用消失后检查根目录是否仍是本地 NFS 挂载。
    mounted, merr := ns.isNfsRootMounted(mountPath)
    // 根挂载查询出错仅记录警告，后续仍将尝试停止网关。
    if (merr != nil)
    {
        klog.Warningf("failed to list mounts while stopping NFS state %v: %v", stateFile, merr)
    }
    else if (mounted)
    {
        // 确认根挂载存在时先卸载根目录，再释放服务进程。
        err = mount.CleanupMountPoint(mountPath, ns.mounter, false)
        // 根目录仍忙或卸载失败时不能继续执行停服步骤。
        if (err != nil)
        {
            klog.Errorf("failed to unmount %v: %v", mountPath, err)
            // 保留进程和状态，给后续检查留下重新清理的机会。
            return
        }
    }
    // 没有子目录引用且未因卸载失败返回时，尝试终止网关并删除记录。
    ns.stopNFS(stateFile, pidFile)
}

// 根据进程号文件判断本地 NFS 服务进程当前能否被探测。
func nfsDaemonAlive(pidFile string) bool
{
    // 从文件读取 PID 并取得对应进程句柄。
    proc, err := findByPidFile(pidFile)
    // 进程记录缺失、损坏或查找失败时无法确认服务存活。
    if (err != nil)
    {
        // 通知复用路径尝试恢复服务。
        return false
    }
    // 零号信号成功只表明该 PID 可达，不检查 NFS 请求能否完成。
    return proc.Signal(syscall.Signal(0)) == nil
}

// 用保存的网关参数在原端口重启服务，使已有挂载仍指向相同地址。
func (ns *NodeServer) restartNFS(state *NfsState, pidFile string) error
{
    klog.Warningf("restarting NFS server for FS %v at port %v", state.FsName, state.Port)
    // 同步等待网关启动命令返回，调用方据此决定能否继续复用。
    _, _, err := system(
        "/usr/bin/vitastor-nfs", "start",
        // 沿用原进程号文件，后续探测与回收仍从这里取得 PID。
        "--pidfile", pidFile,
        // 恢复后继续只监听节点本机的回环地址。
        "--bind", "127.0.0.1",
        // 固定使用状态文件中的端口，已有挂载无需重新选择连接端点。
        "--port", fmt.Sprintf("%d", state.Port),
        // 恢复原集群配置，保持导出所属的后端一致。
        "--config_path", state.ConfigPath,
        // 重新导出原 VitastorFS 文件系统。
        "--fs", state.FsName,
        // 继续使用记录中的文件数据池。
        "--pool", state.Pool,
        // 保持直接指定端口的连接方式，不注册端口映射服务。
        "--portmap", "0",
    )
    // 重启命令失败时记录对应的文件系统及原因。
    if (err != nil)
    {
        klog.Warningf("failed to restart NFS server for FS %v: %v", state.FsName, err)
    }
    // 返回启动结果，发布路径可据此决定是否拆除旧根后重建。
    return err
}

// 核实指定目录是否挂载了本机 NFS 根，供复用和清理共同判断。
func (ns *NodeServer) isNfsRootMounted(path string) (bool, error)
{
    // 取得当前挂载列表，逐项核对目录、来源和文件系统类型。
    mounts, err := ns.mounter.List()
    // 无法列出挂载时同时返回否定结果和查询错误。
    if (err != nil)
    {
        // 让调用方区分查询失败与成功确认未挂载。
        return false, err
    }
    // 先规范化待查路径，避免多余分隔符影响比较。
    cleanPath := filepath.Clean(path)
    // 逐个检查系统报告的挂载记录。
    for _, mnt := range mounts
    {
        // 路径必须相同，来源必须是回环地址的根导出，类型允许 NFS 或 NFSv4。
        if (filepath.Clean(mnt.Path) == cleanPath && mnt.Device == "127.0.0.1:/" &&
            (mnt.Type == "nfs" || mnt.Type == "nfs4"))
        {
            // 找到符合条件的根挂载即可结束查找，此处没有核对端口。
            return true, nil
        }
    }
    // 遍历完成仍未找到匹配记录，表示该路径没有预期的根挂载。
    return false, nil
}

// 请求本机 NFS 进程退出并清理状态，不等待进程实际终止。
func (ns *NodeServer) stopNFS(stateFile, pidFile string)
{
    // 按进程号文件找到网关并向其发送终止信号。
    err := killByPidFile(pidFile)
    // 发送失败只记录错误，后续仍尝试删除两个文件。
    if (err != nil)
    {
        klog.Errorf("failed to kill process with pid from %v: %v", pidFile, err)
    }
    // 移除进程号记录，忽略文件删除结果。
    os.Remove(pidFile)
    // 移除恢复记录，避免后续扫描继续按旧参数启动该服务。
    os.Remove(stateFile)
}

// 读取节点插件当前可见的挂载信息，生成按网关端口分组的卷引用。
func (ns *NodeServer) listActiveNFS() (map[int][]string, error)
{
    // 解析当前进程所在挂载命名空间的挂载明细。
    mounts, err := mount.ParseMountInfo("/proc/self/mountinfo")
    // 挂载信息不可读时不能生成可靠的活跃卷清单。
    if (err != nil)
    {
        klog.Errorf("failed to list mounts: %v", err)
        // 返回查询错误，让恢复或回收路径保留现有服务。
        return nil, err
    }
    // 将挂载快照交给筛选函数，排除共享根自身及其别名。
    return collectActiveNFS(mounts), nil
}

// 从挂载快照中找出本机 NFS 子目录，按监听端口归集挂载路径。
func collectActiveNFS(mounts []mount.MountInfo) map[int][]string
{
    // 每个端口对应一组仍引用该网关的挂载目标。
    activeNFS := make(map[int][]string)
    // 逐项检查挂载记录，兼容子目录位于来源或根字段中的情况。
    for _, mnt := range mounts
    {
        // Only count PVC subdirectory mounts, not the root staging mount. Newer
        // kernels expose the subdirectory in Source while older ones expose it
        // in Root. The staging mount may also be visible through several bind
        // aliases in the CSI container, so its mount point isn't a reliable
        // discriminator.
        // 排除非 NFS、本机回环导出之外的来源，以及来源和根都指向共享根的记录。
        if (mnt.FsType != "nfs" || !strings.HasPrefix(mnt.Source, "127.0.0.1:/") ||
            (mnt.Source == "127.0.0.1:/" && mnt.Root == "/"))
        {
            // 跳过不代表卷子目录的记录，避免根挂载自身阻止停服。
            continue
        }
        // NFS-specific options, including port, are per-superblock options.
        // 在每条候选挂载的超级块选项中寻找网关端口。
        for _, opt := range mnt.SuperOptions
        {
            // 只识别服务端口选项，避免把其他数值选项当作共享服务标识。
            if (strings.HasPrefix(opt, "port="))
            {
                // 按十进制解析十六位端口号，供状态文件反查使用。
                port64, err := strconv.ParseUint(opt[5:], 10, 16)
                // 端口格式正确且在允许范围内时才登记该挂载。
                if (err == nil)
                {
                    // 把当前挂载点追加到该端口的引用列表，保留同一网关的其他使用者。
                    activeNFS[int(port64)] = append(activeNFS[int(port64)], mnt.MountPoint)
                }
            }
        }
    }
    // 返回按端口汇总的活跃子目录，调用方据列表是否为空决定服务去留。
    return activeNFS
}

// NodePublishVolume mounts the volume mounted to the staging path to the target path
// 把节点暂存卷或共享文件系统中的卷子目录绑定到 Pod 指定的目标。
func (ns *NodeServer) NodePublishVolume(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error)
{
    klog.Infof("received node publish volume request %+v", protosanitizer.StripSecrets(req))

    // 准备接收发布所需的卷参数。
    ctxVars := make(map[string]string)
    // 从控制器返回的卷标识还原集群、卷名及共享文件系统信息。
    err := json.Unmarshal([]byte(req.VolumeId), &ctxVars)
    // 无法解析卷标识时不能确认绑定来源。
    if (err != nil)
    {
        // 以内部错误结束发布，尚未改动 Pod 挂载。
        return nil, status.Error(codes.Internal, "volume ID not in JSON format")
    }
    // 检查配置文件中的连接信息，保留卷标识内的原参数供后续使用。
    _, err = GetConnectionParams(ctxVars)
    // 配置检查失败时不访问暂存路径或启动 NFS 服务。
    if (err != nil)
    {
        // 将连接配置错误直接返回给发布调用方。
        return nil, err
    }
    // 获取包含控制器前缀的卷名，块卷用它加锁，共享卷用它定位子目录。
    volName := ctxVars["name"]

    // 共享卷的多个子目录可能依赖同一根挂载，需要按文件系统串行操作。
    if (ctxVars["vitastorfs"] != "")
    {
        // 按集群配置和文件系统名占用共享资源，防止发布与最后一次解绑交错。
        ns.lockVolume(ctxVars["configPath"]+":fs:"+ctxVars["vitastorfs"])
        // 直到绑定完成或失败清理结束才允许其他操作改变共享根。
        defer ns.unlockVolume(ctxVars["configPath"]+":fs:"+ctxVars["vitastorfs"])
    }
    else
    {
        // 块卷按镜像名加锁，防止绑定期间暂存设备被卸载。
        ns.lockVolume(ctxVars["configPath"]+":block:"+volName)
        // 发布的所有返回路径都会释放镜像操作权。
        defer ns.unlockVolume(ctxVars["configPath"]+":block:"+volName)
    }

    // 先取得 kubelet 传入的暂存来源，VitastorFS 稍后改用卷子目录。
    stagingTargetPath := req.GetStagingTargetPath()
    // 读取本次要提供给 Pod 的最终挂载路径。
    targetPath := req.GetTargetPath()
    // 依据裸块能力决定发布目标需要文件还是目录。
    isBlock := req.GetVolumeCapability().GetBlock() != nil

    // 只有镜像卷要求节点暂存阶段已经建立挂载。
    if (ctxVars["vitastorfs"] == "")
    {
        // Check that stagingTargetPath is mounted
        // 核实绑定来源确实是暂存挂载，防止把空目录发布给 Pod。
        notmnt, err := mount.IsNotMountPoint(ns.mounter, stagingTargetPath)
        // 暂存路径检查出错时无法确认底层卷已就绪。
        if (err != nil)
        {
            klog.Errorf("staging path %v is not mounted: %w", stagingTargetPath, err)
            // 将暂存路径和原始检查错误一并返回。
            return nil, fmt.Errorf("staging path %v is not mounted: %w", stagingTargetPath, err)
        }
        else if (notmnt)
        {
            klog.Errorf("staging path %v is not mounted", stagingTargetPath)
            // 检查成功但没有挂载时也拒绝发布，等待暂存阶段完成。
            return nil, fmt.Errorf("staging path %v is not mounted", stagingTargetPath)
        }
    }

    // Check that targetPath is not already mounted
    // 检查 Pod 目标是否已经挂载，区分首次发布和重复请求。
    notmnt, err := mount.IsNotMountPoint(ns.mounter, targetPath)
    // 目标检查失败时先判断是否只是尚未创建目标。
    if (err != nil)
    {
        // 目标不存在时允许按卷访问类型补建。
        if (os.IsNotExist(err))
        {
            // 裸块发布要先为绑定设备准备一个文件。
            if (isBlock)
            {
                // 以 0600 权限创建目标占位文件，避免直接把块设备绑定到目录。
                pathFile, err := os.OpenFile(targetPath, os.O_CREATE|os.O_RDWR, 0o600)
                // 创建失败时无法继续建立 Pod 绑定挂载。
                if (err != nil)
                {
                    klog.Errorf("failed to create block device mount target %s with error: %v", targetPath, err)
                    // 将占位文件创建错误返回给调用方。
                    return nil, err
                }
                // 关闭创建时取得的文件描述符，后续绑定只使用路径。
                err = pathFile.Close()
                // 文件关闭失败时暂不进行绑定。
                if (err != nil)
                {
                    klog.Errorf("failed to close %s with error: %v", targetPath, err)
                    // 返回关闭错误，保留已创建的占位路径。
                    return nil, err
                }
            }
            else
            {
                // 文件系统卷按目录方式补齐 Pod 挂载目标及其父目录。
                err := os.MkdirAll(targetPath, 0777)
                // 目录创建失败时不能建立文件系统绑定。
                if (err != nil)
                {
                    klog.Errorf("failed to create fs mount target %s with error: %v", targetPath, err)
                    // 把目标目录准备错误交给发布调用方。
                    return nil, err
                }
            }
        }
        else
        {
            // 目标检查的其他错误直接返回，不把未知状态当成路径缺失。
            return nil, err
        }
    }
    else if (!notmnt)
    {
        // Idempotent (CSI spec): the target path of the pod is already bind-mounted,
        // e.g. kubelet publishes the volume again after its own restart
        klog.Infof("target path %s is already mounted, nothing to do", targetPath)
        // 目标已挂载时直接确认发布完成，不再核对来源或重新施加只读选项。
        return &csi.NodePublishVolumeResponse{}, nil
    }

    // 共享文件系统卷在发布阶段才取得本地 NFS 根。
    if (ctxVars["vitastorfs"] != "")
    {
        // 尝试复用、恢复或新建对应集群、文件系统和池的共享根挂载。
        nfspath, err := ns.mountNFS(ctxVars)
        // 共享根准备失败时检查是否留下无人使用的网关。
        if (err != nil)
        {
            // 按活跃子目录引用决定是否清理，避免影响仍在使用共享根的其他卷。
            ns.checkStopNFS(ctxVars)
            // 保留根挂载失败的原始原因。
            return nil, err
        }
        // volName should include prefix
        // 将共享根与带前缀卷名拼成此卷实际的绑定来源。
        stagingTargetPath = nfspath+"/"+volName
        // 在已挂载的共享文件系统上创建卷子目录，已有目录可以继续使用。
        err = os.MkdirAll(stagingTargetPath, 0777)
        // 除已存在外的创建错误都阻止继续发布。
        if (err != nil && !os.IsExist(err))
        {
            // 创建子目录失败后尝试回收不再被其他卷引用的根挂载。
            ns.checkStopNFS(ctxVars)
            // 向调用方返回子目录创建错误。
            return nil, err
        }
    }

    // 把节点暂存路径或 NFS 卷子目录绑定到 Pod 的最终目标。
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
    // 绑定命令失败时目标尚不能作为成功发布的卷交付。
    if (err != nil)
    {
        // 只有共享文件系统卷在这里需要检查额外创建的网关。
        if (ctxVars["vitastorfs"] != "")
        {
            // 若没有其他子目录使用该网关，尝试卸载共享根并停服。
            ns.checkStopNFS(ctxVars)
        }
        // 返回绑定参数和捕获的标准输出，标准错误已另行输出。
        return nil, fmt.Errorf("Error running mount %v: %s", strings.Join(execArgs, " "), out)
    }

    // 绑定命令成功后向 kubelet 确认 Pod 目标已经发布。
    return &csi.NodePublishVolumeResponse{}, nil
}

// NodeUnpublishVolume unmounts the volume from the target path
// 撤销指定 Pod 的绑定挂载，共享卷在最后一个引用消失后尝试停服。
func (ns *NodeServer) NodeUnpublishVolume(ctx context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error)
{
    klog.Infof("received node unpublish volume request %+v", protosanitizer.StripSecrets(req))

    // 准备从卷标识中恢复取消发布需要的资源信息。
    ctxVars := make(map[string]string)
    // 解析卷名、集群配置和可选的 VitastorFS 参数。
    err := json.Unmarshal([]byte(req.VolumeId), &ctxVars)
    // 卷标识无法解析时不能确定应与哪些挂载操作互斥。
    if (err != nil)
    {
        // 返回内部错误，避免在资源归属不明时卸载目标。
        return nil, status.Error(codes.Internal, "volume ID not in JSON format")
    }
    // 获取块卷镜像名，供取消发布与暂存回收共用锁键。
    volName := ctxVars["name"]

    // VitastorFS 卷解绑可能改变整个共享根的使用状态。
    if (ctxVars["vitastorfs"] != "")
    {
        // 独占同一配置下的文件系统，直到完成卸载后的引用检查。
        ns.lockVolume(ctxVars["configPath"]+":fs:"+ctxVars["vitastorfs"])
        // 无论找到挂载与否，退出时都释放文件系统操作权。
        defer ns.unlockVolume(ctxVars["configPath"]+":fs:"+ctxVars["vitastorfs"])
    }
    else
    {
        // 镜像卷按配置路径和卷名串行解绑，避免与重新发布交错。
        ns.lockVolume(ctxVars["configPath"]+":block:"+volName)
        // 当前 Pod 的解绑处理结束后释放镜像占用。
        defer ns.unlockVolume(ctxVars["configPath"]+":block:"+volName)
    }

    // 只处理本次请求指定的 Pod 挂载目标。
    targetPath := req.GetTargetPath()
    // 从挂载表查找目标来源，以区分实际挂载和遗留占位路径。
    devicePath, err := GetDeviceNameFromMount(targetPath)
    // 查询失败时不擅自移除可能仍在使用的挂载点。
    if (err != nil)
    {
        // 将辅助函数返回的不存在错误转换成 CSI 未找到状态。
        if (os.IsNotExist(err))
        {
            // 向调用方报告此次查询所需的目标路径不存在。
            return nil, status.Error(codes.NotFound, "Target path not found")
        }
        // 其他挂载查询错误直接返回，等待后续重试。
        return nil, err
    }
    // 没有找到挂载来源时按已经解绑的目标处理。
    if (devicePath == "")
    {
        // volume not mounted
        klog.Warningf("%s is not a mountpoint, deleting", targetPath)
        // 尝试清除遗留文件或空目录，忽略删除结果。
        os.Remove(targetPath)
        // 直接确认取消发布完成，该早退路径不会检查 NFS 服务。
        return &csi.NodeUnpublishVolumeResponse{}, nil
    }

    // unmount
    // 卸载本次 Pod 的绑定挂载并清理目标，保留节点级块卷暂存点。
    err = mount.CleanupMountPoint(targetPath, ns.mounter, false)
    // 解绑失败时目标可能仍在使用共享根。
    if (err != nil)
    {
        // 返回清理错误，不继续触发共享服务回收。
        return nil, err
    }

    // 共享卷解绑成功后才检查网关是否仍被其他卷引用。
    if (ctxVars["vitastorfs"] != "")
    {
        // 按端口统计剩余子目录，在最后一个引用消失后尝试卸根并关闭网关。
        ns.checkStopNFS(ctxVars)
    }

    // Pod 挂载清理成功即可应答，共享根清理没有独立错误返回。
    return &csi.NodeUnpublishVolumeResponse{}, nil
}

// NodeGetVolumeStats returns volume capacity statistics available for the volume
// 保留 CSI 卷统计接口，当前节点服务没有实现容量统计。
func (ns *NodeServer) NodeGetVolumeStats(ctx context.Context, req *csi.NodeGetVolumeStatsRequest) (*csi.NodeGetVolumeStatsResponse, error)
{
    // 明确返回未实现状态，调用方不能把缺失统计解释为零容量。
    return nil, status.Error(codes.Unimplemented, "")
}

// NodeExpandVolume expands the block device and, for filesystem volumes, the filesystem on the node
// 等待节点设备反映控制器扩容结果，再按卷访问类型决定是否扩展文件系统。
func (ns *NodeServer) NodeExpandVolume(ctx context.Context, req *csi.NodeExpandVolumeRequest) (*csi.NodeExpandVolumeResponse, error)
{
    klog.Infof("received node expand volume request %+v", protosanitizer.StripSecrets(req))
    // 先拒绝空请求，避免后续读取不存在的卷信息。
    if (req == nil)
    {
        // 以参数错误提示调用方必须提供扩容请求。
        return nil, status.Error(codes.InvalidArgument, "request cannot be empty")
    }
    // 缺少卷标识时无法选择共享卷或块卷处理路径。
    if (req.VolumeId == "")
    {
        // 要求调用方提供待扩容卷的标识。
        return nil, status.Error(codes.InvalidArgument, "VolumeId is required")
    }

    // 准备接收定位镜像和识别共享文件系统所需的参数。
    ctxVars := make(map[string]string)
    // 从控制器提供的卷标识还原扩容目标。
    err := json.Unmarshal([]byte(req.VolumeId), &ctxVars)
    // 无法解析时不尝试按挂载路径直接执行扩容。
    if (err != nil)
    {
        // 返回卷标识格式错误，保持设备和文件系统不变。
        return nil, status.Error(codes.Internal, "volume ID not in JSON format")
    }
    // 取出镜像名，供块设备扩容期间独占对应卷。
    volName := ctxVars["name"]

    // VitastorFS 子目录当前没有可在节点调整的独立配额。
    if (ctxVars["vitastorfs"] != "")
    {
        // VitastorFS CSI volumes are NFS-backed and currently don't have per-volume quotas to resize here.
        // 直接回报请求中的容量字节数，不调整共享文件系统或实际配额。
        return &csi.NodeExpandVolumeResponse{CapacityBytes: req.GetCapacityRange().GetRequiredBytes()}, nil
    }

    // 独占镜像，避免等待容量变化或扩展文件系统时发生解绑和回收。
    ns.lockVolume(ctxVars["configPath"]+":block:"+volName)
    // 扩容成功、查询失败或等待超限时均释放镜像操作权。
    defer ns.unlockVolume(ctxVars["configPath"]+":block:"+volName)

    // 优先从节点级暂存路径解析底层块设备。
    targetPath := req.GetStagingTargetPath()
    // 没有提供暂存路径时改用调用方给出的卷路径。
    if (targetPath == "")
    {
        // 发布路径可能还隔着一层绑定挂载，后续需要进一步解析。
        targetPath = req.GetVolumePath()
    }
    // 两种路径都缺失时无法确定扩容工具应操作的对象。
    if (targetPath == "")
    {
        // 以参数错误说明至少需要提供一个挂载位置。
        return nil, status.Error(codes.InvalidArgument, "VolumePath or StagingTargetPath is required")
    }

    // 从挂载信息取得设备来源，并尝试还原裸块绑定的真实路径。
    devicePath, err := GetDeviceNameFromMount(targetPath)
    // 无法读取挂载来源时停止容量检查。
    if (err != nil)
    {
        // 将查询过程中报告的路径缺失转换为未找到状态。
        if (os.IsNotExist(err))
        {
            // 通知调用方当前无法找到扩容目标。
            return nil, status.Error(codes.NotFound, "Target path not found")
        }
        // 将其他挂载解析错误原样传回。
        return nil, err
    }
    // 来源为空表示当前挂载表中没有对应的目标。
    if (devicePath == "")
    {
        // 明确报告该位置不是挂载点，避免对普通目录执行扩容。
        return nil, status.Errorf(codes.NotFound, "%s is not a mountpoint", targetPath)
    }
    // 解析结果必须以斜杠起始，才能作为本机绝对路径继续处理。
    if (devicePath[0] != '/')
    {
        // 无法还原绝对设备路径时返回内部错误并带上原始来源。
        return nil, status.Errorf(codes.Internal, "failed to resolve device for %s: %s", targetPath, devicePath)
    }
    // 来源不在设备目录下时可能仍是中间绑定路径，再尝试解析一层。
    if (len(devicePath) < 5 || devicePath[0:5] != "/dev/")
    {
        // NodeExpandVolume may be called with the published target path. For block volumes it is
        // usually a bind mount of the staging target, so resolve one more mount layer if needed.
        // 单独保存第二次查询结果，以便查询失败时保留原路径。
        var realDevicePath string
        // 把第一次取得的来源当作挂载点继续查找底层设备。
        realDevicePath, err = GetDeviceNameFromMount(devicePath)
        // 仅在查询成功且找到非空来源时替换第一次的结果。
        if (err == nil && realDevicePath != "")
        {
            // 后续容量查询和设备级文件系统扩展使用进一步解析的路径。
            devicePath = realDevicePath
        }
    }

    // All newest Vitastor driver versions (nbd, ublk and vduse) support online resize.
    // So all we need to do is just wait a bit until the device is resized by the driver.
    // 读取调用方要求的最小容量，后续与内核报告的字节数比较。
    requiredBytes := req.GetCapacityRange().GetRequiredBytes()
    // 只有目标字节数为正时才等待设备容量更新。
    if (requiredBytes > 0)
    {
        // 限制最多读取三十次，实际耗时还包括每次设备查询。
        timeout := 30
        // 以零字节作为首次查询前的容量，后续保存最近一次读取值。
        var actualSize uint64
        // 单独保存本轮设备容量查询的错误结果。
        var err error
        // 尚未达到请求容量且仍有尝试次数时继续轮询。
        for i := 0; i < timeout && actualSize < uint64(requiredBytes); i++
        {
            // 通过块设备容量查询接口读取内核当前可见的字节数。
            actualSize, err = GetBlockDeviceSize(devicePath)
            // 设备打开或容量查询失败时不能把错误当作容量尚未更新。
            if (err != nil)
            {
                // 立即返回设备查询错误，不耗尽剩余轮询次数。
                return nil, err
            }
            // 每次成功读取后都等待一秒，即使本次已经达到目标也会等待。
            time.Sleep(1 * time.Second)
        }
        // 循环结束后以最后一次读取的容量判断是否达到要求。
        if (actualSize < uint64(requiredBytes))
        {
            // 等待次数耗尽仍不足时返回未找到状态，并报告目标和实测字节数。
            return nil, status.Errorf(codes.NotFound, "Failed to wait for online resize of %s to %v bytes: actual size is still %v after %v seconds",
                devicePath, requiredBytes, actualSize, timeout)
        }
    }

    // 依据请求是否声明裸块访问来决定是否还需扩展文件系统。
    isBlock := req.GetVolumeCapability().GetBlock() != nil
    // 裸块卷没有由驱动负责扩大的文件系统。
    if (isBlock)
    {
        // 按请求字节数确认节点扩容完成，不用设备实际容量覆盖响应。
        return &csi.NodeExpandVolumeResponse{CapacityBytes: requiredBytes}, nil
    }

    // 为未明确指定类型的文件系统卷准备磁盘格式探测工具。
    diskMounter := &mount.SafeFormatAndMount{Interface: ns.mounter, Exec: utilexec.New()}
    // 优先采用请求声明的文件系统类型选择扩容工具。
    fsType := req.GetVolumeCapability().GetMount().GetFsType()
    // 调用方没有提供类型时才检查磁盘上的实际格式。
    if (fsType == "")
    {
        // 从解析得到的设备路径探测文件系统类型。
        fsType, err = diskMounter.GetDiskFormat(devicePath)
        // 探测失败时无法可靠选择文件系统扩容方式。
        if (err != nil)
        {
            // 把格式探测错误返回给调用方，不尝试其他扩容工具。
            return nil, err
        }
    }

    // 按文件系统类型区分设备级扩容和挂载点级扩容。
    switch (fsType)
    {
        // ext4 扩容工具以底层块设备为操作对象。
        case "ext4":
            // 等待 ext4 文件系统利用设备新增空间，并保存执行结果。
            _, err = systemCombined("resize2fs", devicePath)
        // XFS 在线扩容使用已挂载的文件系统路径。
        case "xfs":
            // 将选定的暂存或发布路径交给 XFS 扩容工具并等待其完成。
            _, err = systemCombined("xfs_growfs", targetPath)
        // 其他文件系统类型没有对应的节点扩容实现。
        default:
            // 返回参数错误并指出无法扩展的文件系统类型。
            return nil, status.Errorf(codes.InvalidArgument, "unsupported filesystem for resize: %s", fsType)
    }
    // 设备容量已经可见也不代表文件系统扩容一定成功。
    if (err != nil)
    {
        // 将扩容工具的失败结果传回，保留后续重新扩展的机会。
        return nil, err
    }

    // 文件系统扩容命令成功后按请求字节数应答，未再次测量可用空间。
    return &csi.NodeExpandVolumeResponse{CapacityBytes: requiredBytes}, nil
}

// NodeGetCapabilities returns the supported capabilities of the node server
// 向编排方声明节点支持的可选 RPC，决定是否调用暂存和扩容流程。
func (ns *NodeServer) NodeGetCapabilities(ctx context.Context, req *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error)
{
    // 构造当前节点服务的能力响应。
    return &csi.NodeGetCapabilitiesResponse{
        // 只列出已经声明支持的节点操作，不包含卷统计能力。
        Capabilities: []*csi.NodeServiceCapability{
            &csi.NodeServiceCapability{
                Type: &csi.NodeServiceCapability_Rpc{
                    Rpc: &csi.NodeServiceCapability_RPC{
                        // 声明支持暂存与撤销暂存，使节点级挂载和 Pod 发布可以分阶段执行。
                        Type: csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME,
                    },
                },
            },
            &csi.NodeServiceCapability{
                Type: &csi.NodeServiceCapability_Rpc{
                    Rpc: &csi.NodeServiceCapability_RPC{
                        // 声明支持节点扩容，供控制器要求节点继续扩容时调用。
                        Type: csi.NodeServiceCapability_RPC_EXPAND_VOLUME,
                    },
                },
            },
        },
    }, nil
}

// NodeGetInfo returns NodeGetInfoResponse for CO.
// 向编排方返回该驱动实例所代表的节点身份。
func (ns *NodeServer) NodeGetInfo(ctx context.Context, req *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error)
{
    klog.Infof("received node get info request %+v", protosanitizer.StripSecrets(req))
    // 构造节点信息响应，当前仅提供节点标识。
    return &csi.NodeGetInfoResponse{
        // 从嵌入的驱动配置取得节点标识，供编排方关联卷与节点。
        NodeId: ns.NodeID,
    }, nil
}
