// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

package vitastor

import (
    "bytes"
    "errors"
    "encoding/json"
    "fmt"
    "os"
    "os/exec"
    "path/filepath"
    "strconv"
    "strings"
    "syscall"
    "time"

    "k8s.io/klog"
    "k8s.io/utils/mount"

    "google.golang.org/grpc/codes"
    "google.golang.org/grpc/status"
    "golang.org/x/sys/unix"
)

// MountMethod 记录节点启动时选定的块设备映射方式，供暂存、解除映射和恢复共用。
type MountMethod int

const (
    // 两种优先后端都未通过探测时使用 NBD，它也是该类型的零值。
    MOUNT_NBD   MountMethod = 0
    // 由 QEMU 导出 VDUSE 设备，再通过 VDPA 总线接入内核块设备层。
    MOUNT_VDUSE MountMethod = 1
    // 通过 vitastor-ublk 映射镜像，并按设备编号记录恢复信息。
    MOUNT_UBLK  MountMethod = 2
)

// Contains 供暂存流程判断挂载选项中是否已经有独立的只读标志。
func Contains(list []string, s string) bool
{
    // 逐项检查调用方传入和暂存阶段追加的挂载选项。
    for i := 0; i < len(list); i++
    {
        // 只接受整项相等，含有 ro 的其他字符串不会命中。
        if (list[i] == s)
        {
            // 首次命中即可决定是否补充只读选项或跳过格式化。
            return true
        }
    }
    // 空列表或遍历完仍未命中时，调用方还需结合访问模式决定是否补 ro。
    return false
}

// selectMountMethod 在节点初始化时选择映射后端，单卷映射失败不会重新走这轮探测。
func selectMountMethod() MountMethod
{
    // Check UBLK support (ublk_drv kernel module)
    // 优先检查 ublk_drv，模块可见或加载成功就不再探测 VDUSE。
    if (checkModule("ublk_drv"))
    {
        klog.Infof("UBLK support enabled successfully")
        // 节点后续按 UBLK 的设备编号管理映射和恢复记录。
        return MOUNT_UBLK
    }
    klog.Errorf(
        "Your host apparently has no UBLK support. UBLK support disabled."+
        " For UBLK you need at least Linux 6.0 and the ublk_drv kernel module.",
    )
    // Check VDUSE support (vdpa, vduse, virtio-vdpa kernel modules)
    // 任一必需模块或用户态工具探测失败都会取消 VDUSE 候选。
    vduse := true
    // 依次核实总线、用户态设备和 virtio 桥接所需的三个模块。
    for _, mod := range []string{"vdpa", "vduse", "virtio-vdpa"}
    {
        // 当前模块既不可见又加载失败时，剩余模块即使可用也不足以启用 VDUSE。
        if (!checkModule(mod))
        {
            // 标记模块条件不满足，使后续跳过 vdpa 工具探测。
            vduse = false
            // 不再尝试加载本次选择用不到的后续模块。
            break
        }
    }
    // Check that vdpa tool functions
    // 模块全部通过后，还要确认节点能实际执行 VDPA 设备查询。
    if (vduse)
    {
        // 使用后续设备管理所依赖的 vdpa 工具及 JSON 输出模式进行探测。
        c := exec.Command("/sbin/vdpa", "-j", "dev")
        c.Stderr = os.Stderr
        // 等待查询结束，只检查执行状态，不要求总线上已有设备。
        err := c.Run()
        // 无法启动工具或查询以失败状态退出时都不能选用 VDUSE。
        if (err != nil)
        {
            klog.Errorf("/sbin/vdpa -j dev failed: %v", err)
            // 即使内核模块齐备，管理命令失败也要退回 NBD。
            vduse = false
        }
    }
    // 只有内核模块与用户态查询都通过才采用 VDUSE。
    if (vduse)
    {
        klog.Infof("VDUSE support enabled successfully")
        // 节点将使用 QEMU 导出和 VDPA 总线登记来建立映射。
        return MOUNT_VDUSE
    }
    klog.Errorf(
        "Your host apparently has no VDUSE support. VDUSE support disabled, NBD will be used to map devices."+
        " For VDUSE you need at least Linux 5.15 and the following kernel modules: vdpa, virtio-vdpa, vduse.",
    )
    // 最后直接选择 NBD，此处没有提前验证 NBD 映射命令能否成功。
    return MOUNT_NBD
}

// checkModule 优先复用内核已公开的模块，查询失败时尝试按名称加载。
func checkModule(mod string) bool
{
    // 从当前节点可见的 sysfs 判断是否已有同名模块。
    _, err := os.Stat("/sys/module/"+mod)
    // 任意查询错误都会进入加载路径，包括权限等非缺失错误。
    if (err != nil)
    {
        // 模块尚未出现是正常探测结果，其他查询错误才额外记录。
        if (!errors.Is(err, os.ErrNotExist))
        {
            klog.Errorf("failed to check /sys/module/%s: %v", mod, err)
        }
        // 将模块名作为独立参数交给 modprobe，尝试补齐映射后端的依赖。
        c := exec.Command("/sbin/modprobe", mod)
        c.Stdout = os.Stderr
        c.Stderr = os.Stderr
        // 等待加载命令结束后再决定是否继续检查该后端。
        err := c.Run()
        // 加载命令失败会使选择逻辑放弃依赖该模块的后端。
        if (err != nil)
        {
            klog.Errorf("/sbin/modprobe %s failed: %v", mod, err)
            // 将探测失败交给上层选择下一种映射方式。
            return false
        }
    }
    // 已查到模块或加载命令成功即通过，不再复查 sysfs。
    return true
}

// mapNbd 将卷标识中的镜像名映射为节点设备路径，供暂存阶段挂载。
func mapNbd(volName string, ctxVars map[string]string, readonly bool) (string, error)
{
    // Map NBD device
    // FIXME: Check if already mapped
    // 把控制器生成的完整镜像名作为一个参数传递，保留卷名前缀。
    args := []string{
        "map", "--image", volName,
    }
    // 卷标识未提供配置路径时，让 NBD 工具自行选择配置。
    if (ctxVars["configPath"] != "")
    {
        // 指定创建镜像时所用的集群配置文件。
        args = append(args, "--config_path", ctxVars["configPath"])
    }
    // 这里控制设备映射的只读性，当前暂存调用传入 false。
    if (readonly)
    {
        // NBD 工具的只读参数需要显式携带值 1。
        args = append(args, "--readonly", "1")
    }
    // 等待映射命令返回，分开接收设备名和诊断输出。
    stdout, stderr, err := system("/usr/bin/vitastor-nbd", args...)
    // 去掉命令输出首尾的换行和空白，得到待挂载路径。
    dev := strings.TrimSpace(string(stdout))
    // system 执行失败时两路输出均为 nil，也会走到空设备名分支。
    if (dev == "")
    {
        // 此处重新构造缺少设备名的错误，原执行错误不会随返回值传出。
        return "", fmt.Errorf("vitastor-nbd did not return the name of NBD device. output: %s", stderr)
    }
    klog.Infof("Attached volume %s via NBD as %s", volName, dev)
    // 非空输出直接交给挂载方，这里没有检查路径前缀或设备是否可见。
    return dev, err
}

// unmapNbd 在暂存失败或解除暂存且无其他挂载引用时释放 NBD 映射。
func unmapNbd(devicePath string)
{
    // unmap NBD device
    // 按本机设备路径解除映射，等待命令结束并收集合并输出。
    unmapOut, unmapErr := exec.Command("/usr/bin/vitastor-nbd", "unmap", devicePath).CombinedOutput()
    // 解除失败仅记录，调用方不会收到清理错误。
    if (unmapErr != nil)
    {
        klog.Errorf("failed to unmap NBD device %s: %s, error: %v", devicePath, unmapOut, unmapErr)
    }
}

// findByPidFile 根据节点状态目录中的 PID 记录取得进程句柄，供探活或终止使用。
func findByPidFile(pidFile string) (*os.Process, error)
{
    // 读取守护进程写入的编号，避免要求当前 CSI 进程是它的父进程。
    pidBuf, err := os.ReadFile(pidFile)
    // 文件缺失或不可读时无法从这条记录定位进程。
    if (err != nil)
    {
        // 保留文件读取错误，让调用方决定是否恢复或放弃发信号。
        return nil, err
    }
    // 去除换行后按数字前缀识别进制，并以有符号 64 位范围解析 PID。
    pid, err := strconv.ParseInt(strings.TrimSpace(string(pidBuf)), 0, 64)
    // 空文件、无效数字或数值越界都不能提供可用的进程编号。
    if (err != nil)
    {
        // 解析失败时不使用部分解析出的数值查找进程。
        return nil, err
    }
    // 将文件中的编号转换为系统接口接收的 int，取得后续发信号所需的句柄。
    proc, err := os.FindProcess(int(pid))
    // 无法取得句柄时，调用方不能继续执行信号操作。
    if (err != nil)
    {
        // 向上保留进程查找错误，避免把失败当成已取得句柄。
        return nil, err
    }
    // Linux 上拿到句柄并不证明进程仍存活，探活方还需发送信号 0。
    return proc, nil
}

// killByPidFile 请求 PID 文件所指的进程退出，返回信号发送结果。
func killByPidFile(pidFile string) error
{
    klog.Infof("killing process with PID from file %s", pidFile)
    // 清理时重新读取 PID 文件，以其中记录的进程作为终止目标。
    proc, err := findByPidFile(pidFile)
    // 没有可用句柄时停止清理中的发信号步骤。
    if (err != nil)
    {
        // 文件读取、编号解析或进程查找的错误由各后端自行处置。
        return err
    }
    // SIGTERM 发送成功仅表示退出请求已发出，这里不等待守护进程结束。
    return proc.Signal(syscall.SIGTERM)
}

// startStorageDaemon 为新映射或原有 VDPA 设备启动同名的 QEMU 块导出。
func startStorageDaemon(vdpaId, volName, pidFile, configPath string, readonly bool) error
{
    // Start qemu-storage-daemon
    // 先构造 QEMU 块节点描述，随后由 VDUSE 导出引用这个节点。
    blockSpec := map[string]interface{}{
        // 导出参数中的 node-name 必须与这里的节点名一致。
        "node-name": "disk1",
        // 让 QEMU 通过 Vitastor 驱动访问后端镜像。
        "driver": "vitastor",
        // 新建时取卷标识中的名称，恢复时取状态文件保存的镜像名。
        "image": volName,
        // 在块节点层指定缓存策略，供同一镜像的导出使用。
        "cache": map[string]bool{
            // 请求直接访问后端，绕过宿主页缓存。
            "direct": true,
            // 保留刷新请求，使上层发出的 flush 能继续传向后端。
            "no-flush": false,
        },
        // 将丢弃请求按解除块分配的方式传给后端。
        "discard": "unmap",
    }
    // 仅在卷或恢复记录明确给出配置路径时覆盖驱动默认值。
    if (configPath != "")
    {
        // QEMU 块节点使用带连字符的 config-path 字段。
        blockSpec["config-path"] = configPath
    }
    // 将包含嵌套缓存选项的块节点编码为单个 JSON 参数。
    blockSpecJson, _ := json.Marshal(blockSpec)
    // 导出接口使用可写标志，普通暂存映射默认允许写入。
    writable := "true"
    // 调用方要求只读时，需要反转为导出端的禁止写入设置。
    if (readonly)
    {
        // 恢复只读映射时沿用原记录中的访问限制。
        writable = "false"
    }
    // 等待 QEMU 完成后台启动命令，设备在内核中的出现仍需另行确认。
    _, _, err := system(
        // 后台进程把 PID 写入指定文件，供定时恢复和卸载时定位。
        "/usr/bin/qemu-storage-daemon", "--daemonize", "--pidfile", pidFile, "--blockdev", string(blockSpecJson),
        // 导出 ID 和设备名共用 vdpaId，配置 16 个队列，每个队列大小为 128。
        "--export", "vduse-blk,id="+vdpaId+",node-name=disk1,name="+vdpaId+",num-queues=16,queue-size=128,writable="+writable,
    )
    // 新映射据此决定是否登记总线设备，恢复流程据此决定是否保留重试状态。
    return err
}

// vduseBlockDev returns the block device bound to a VDPA device (/dev/vdX), or "" if virtio-blk
// hasn't probed it (yet, or ever: a device whose backend died before negotiation has no disk).
// vduseBlockDev 从指定 VDPA 设备的 sysfs 子树推导首个绑定磁盘的节点路径。
func vduseBlockDev(vdpaId string) string
{
    // virtio 实例编号由内核分配，因此在该设备下匹配所有实例的块设备目录。
    matches, err := filepath.Glob("/sys/bus/vdpa/devices/"+vdpaId+"/virtio*/block/*")
    // 匹配出错或尚无磁盘条目时，都无法推导设备名。
    if (err != nil || len(matches) == 0)
    {
        // 空串让等待方继续轮询，也供清理方判断是否发现绑定磁盘。
        return ""
    }
    // 用首个条目的末级名称拼出 /dev 路径，此时尚未确认该节点可访问。
    return "/dev/"+filepath.Base(matches[0])
}

// waitVduseBlockDev polls for the block device: virtio-blk probes the device asynchronously after
// `vdpa dev add`, so checking once right away raced and failed (observed 2026-11-04).
// waitVduseBlockDev 等待 sysfs 磁盘条目与对应的设备节点都可见。
func waitVduseBlockDev(vdpaId string, timeout time.Duration) string
{
    // 以调用方给出的等待时长计算一次截止时间，重试不会延长期限。
    deadline := time.Now().Add(timeout)
    // 每轮重新观察异步探测结果，直到设备可查询或本轮检查后已过期。
    for
    {
        // 内核已经绑定磁盘时，才有候选路径可供下一步检查。
        if dev := vduseBlockDev(vdpaId); dev != ""
        {
            // sysfs 条目可能先于 /dev 节点出现，后者查询成功才结束等待。
            if _, err := os.Stat(dev); err == nil
            {
                // 交回当前可见的节点路径，供映射方写入恢复记录。
                return dev
            }
        }
        // 先检查设备再判断是否超过期限，因此最后一轮仍有机会返回路径。
        if (time.Now().After(deadline))
        {
            // 用空串通知映射方等待失败，进入已登记设备的回滚流程。
            return ""
        }
        // 两轮观察之间暂停 100 毫秒，给内核探测和设备节点创建留出时间。
        time.Sleep(100 * time.Millisecond)
    }
}

// vduseDevExists: the VDPA device is registered on the bus.
// vduseDevExists 只检查总线设备目录是否可查，不要求已绑定磁盘。
func vduseDevExists(vdpaId string) bool
{
    // 按 VDPA ID 查询总线登记，避免依赖已经消失的块设备节点。
    _, err := os.Stat("/sys/bus/vdpa/devices/"+vdpaId)
    // 任意查询错误都返回 false，清理方会跳过总线删除。
    return err == nil
}

// daemonAlive: the storage daemon from the pid file is running.
// daemonAlive 为删除已绑定磁盘的 VDPA 设备检查后端进程是否可探测。
func daemonAlive(pidFile string) bool
{
    // 从该导出对应的 PID 文件取得待探测的进程句柄。
    proc, err := findByPidFile(pidFile)
    // 只有句柄查找与信号 0 探测都成功才返回真，无法据此确认后端能完成 I/O。
    return err == nil && proc.Signal(syscall.Signal(0)) == nil
}

// mapVduse 建立镜像导出和总线设备，成功后同时交回挂载路径与回滚所需的 VDPA ID。
func mapVduse(stateDir string, volName string, ctxVars map[string]string, readonly bool) (string, string, error)
{
    // Generate state file
    // 在节点状态目录预建唯一文件，让本次映射拥有独立的设备名和恢复记录。
    stateFd, err := os.CreateTemp(stateDir, "vitastor-vduse-*.json")
    // 未取得唯一文件名时还没有启动后端，无需撤销总线设备。
    if (err != nil)
    {
        // 两个标识均留空，调用方不能继续挂载或按 ID 清理。
        return "", "", err
    }
    // 保留完整路径，设备就绪后再把映射参数写入同一文件。
    stateFile := stateFd.Name()
    // 释放预建文件的描述符，后续写入通过路径重新打开。
    stateFd.Close()
    // 去掉状态目录，使导出名称只包含本次分配的文件名。
    vdpaId := filepath.Base(stateFile)
    // 去掉五字节的 .json 后缀，便于恢复扫描从文件名反推出同一 ID。
    vdpaId = vdpaId[0:len(vdpaId)-5] // remove ".json"
    // PID 文件与状态文件共用主文件名，清理时只需知道 VDPA ID。
    pidFile := stateDir + vdpaId + ".pid"
    // Map VDUSE device via qemu-storage-daemon
    // 先让 QEMU 提供同名导出，再让内核通过 VDPA 总线接入它。
    err = startStorageDaemon(vdpaId, volName, pidFile, ctxVars["configPath"], readonly)
    // 只有启动命令成功才进入登记和清理分支，启动失败会留下预建的状态文件。
    if (err == nil)
    {
        // Add device to VDPA bus
        // 使用 vduse 管理设备把刚启动的同名导出登记到 VDPA 总线。
        _, _, err = system("/sbin/vdpa", "-j", "dev", "add", "name", vdpaId, "mgmtdev", "vduse")
        // 登记成功才等待磁盘并负责撤销登记，添加失败则直接清理后端。
        if (err == nil)
        {
            // Wait for the block device: virtio-blk probes asynchronously
            // 给异步磁盘探测和 /dev 节点创建设置 10 秒等待期限。
            blockdev := waitVduseBlockDev(vdpaId, 10*time.Second)
            // 到期仍未取得路径时不能把总线登记当作可挂载的设备交出去。
            if (blockdev == "")
            {
                // 保留等待失败作为主错误，随后先尝试从总线移除设备。
                err = errors.New("/sys/bus/vdpa/devices/"+vdpaId+"/virtio*/block/* is not found after 10s")
            }
            else
            {
                // Generate state file
                // 磁盘已可查询，将重建导出所需的参数和本次映射结果一起编码。
                stateJSON, _ := json.Marshal(&DeviceState{
                    // 恢复时用原配置路径选择集群，并与镜像名共同确定卷锁。
                    ConfigPath: ctxVars["configPath"],
                    // 记录本次导出与总线设备共用的标识。
                    VdpaId:     vdpaId,

                    // 保留带卷名前缀的镜像名，重启后端时重新打开同一镜像。
                    Image:      volName,
                    // 保存此次探测到的节点路径，区分本机磁盘与后端镜像。
                    Blockdev:   blockdev,
                    // 重启导出时按原只读标志重新计算 writable。
                    Readonly:   readonly,
                    // 保存启动命令使用的 PID 文件路径，与同名状态记录对应。
                    PidFile:    pidFile,
                })
                // 将恢复参数写回预建文件，写入失败时不能报告映射成功。
                err = os.WriteFile(stateFile, stateJSON, 0600)
                // 设备路径已出现且恢复记录写入成功，才允许暂存继续。
                if (err == nil)
                {
                    klog.Infof("Attached volume %s via VDUSE as %s (VDPA ID %s)", volName, blockdev, vdpaId)
                    // 挂载使用块设备路径，后续挂载失败可直接按 VDPA ID 回滚。
                    return blockdev, vdpaId, nil
                }
            }
            // Remove the device from the bus while the daemon is still alive: deleting a VDPA device
            // whose backend is gone hangs in the kernel (blk_mq_freeze_queue_wait) and takes the
            // netlink lock with it, so the daemon must be stopped only after `vdpa dev del`.
            // 等待或写状态失败后先尝试撤销总线登记，删除错误不覆盖原映射错误。
            if _, _, delErr := system("/sbin/vdpa", "-j", "dev", "del", vdpaId); delErr != nil
            {
                klog.Errorf("Failed to remove VDPA device %s after a failed attach: %v", vdpaId, delErr)
            }
        }
        // 登记失败或撤销尝试结束后，再请求已启动的 QEMU 后端退出。
        killErr := killByPidFile(pidFile)
        // 终止请求失败也继续删除本次映射文件，不改变主错误。
        if (killErr != nil)
        {
            klog.Errorf("Failed to kill started qemu-storage-daemon: %v", killErr)
        }
        // 尝试移除空白或写入不完整的状态，避免恢复扫描继续使用它。
        os.Remove(stateFile)
        // 清除本次导出的 PID 记录，此处没有等待进程实际退出。
        os.Remove(pidFile)
    }
    // 向暂存调用方返回最初失败的阶段，不交付部分建立的映射。
    return "", "", err
}

// unmapVduse 在解除暂存时由挂载来源反查 VDPA ID，再按 ID 清理导出。
func unmapVduse(stateDir, devicePath string)
{
    // 先检查长度和 /dev/v 前缀，避免把其他挂载来源当作 virtio 磁盘。
    if (len(devicePath) < 6 || devicePath[0:6] != "/dev/v")
    {
        klog.Errorf("%s does not start with /dev/v", devicePath)
        // 路径不符合预期时不尝试删除任何总线设备。
        return
    }
    // 去掉 /dev/ 后读取同名 sysfs 链接，从链接目标找出所属导出。
    vduseDev, err := os.Readlink("/sys/block/"+devicePath[5:])
    // 磁盘已消失或链接不可读时，无法仅凭设备名确定 VDPA ID。
    if (err != nil)
    {
        klog.Errorf("%s is not a symbolic link to VDUSE device (../devices/virtual/vduse/xxx): %v", devicePath, err)
        // 保留未能定位的映射状态，不按猜测的名称终止后端。
        return
    }
    // 在完整提取导出名称前，以空串表示尚未确定清理对象。
    vdpaId := ""
    // 仅从链接目标中的 vduse 目录定位设备名，磁盘前缀本身不足以识别后端。
    p := strings.Index(vduseDev, "/vduse/")
    // 找到目录边界后，紧随其后的路径段才可能是总线设备 ID。
    if (p >= 0)
    {
        // 跳过 /vduse/ 的七个字节，让候选设备名位于字符串开头。
        vduseDev = vduseDev[p+7:]
        // 查找下一层目录分隔符，排除后面的 virtio 和 block 路径。
        p = strings.Index(vduseDev, "/")
        // 必须找到名称的结束边界才接受这个路径段。
        if (p >= 0)
        {
            // 截取与映射时导出名称相对应的 VDPA ID。
            vdpaId = vduseDev[0:p]
        }
    }
    // 标记缺失、路径段为空或没有结束分隔符都会使反查失败。
    if (vdpaId == "")
    {
        klog.Errorf("%s is not a symbolic link to VDUSE device (../devices/virtual/vduse/xxx), but is %v", devicePath, vduseDev)
        // 没有明确 ID 就停止，避免以空名称构造状态文件路径。
        return
    }
    // 与暂存回滚共用按 ID 删除设备、清理状态和终止进程的流程。
    unmapVduseById(stateDir, vdpaId)
}

// unmapVduseById 根据总线登记、磁盘绑定和后端探活结果决定能否删除 VDPA 设备。
func unmapVduseById(stateDir, vdpaId string)
{
    // PID 文件查询和后续终止请求分别使用各自的错误结果。
    var err error
    // 从导出名称还原恢复扫描所查找的 JSON 文件。
    stateFile := stateDir + vdpaId + ".json"
    // 用同一名称定位后端 PID，以便删除设备前先判断进程是否可探测。
    pidFile := stateDir + vdpaId + ".pid"
    // 总线目录不可查时跳过删除命令，仍继续清理节点侧文件。
    if (!vduseDevExists(vdpaId))
    {
        klog.Errorf("VDPA device %s is not on the bus, cleaning up its state", vdpaId)
    }
    else if (vduseBlockDev(vdpaId) != "" && !daemonAlive(pidFile))
    {
        // 磁盘已绑定但后端无法探活时保留总线设备，避免内核等待无人处理的在途请求。
        // A disk is bound but nobody serves it: `vdpa dev del` would wait forever for in-flight
        // requests (observed 2026-11-04: D-state vdpa holding the genetlink lock, node needed a
        // reset). Leave the device alone, drop our state so nothing retries, and shout.
        klog.Errorf("VDPA device %s has a bound block device but its storage daemon is dead: not deleting it (would hang the kernel); drain it with a daemon on the same VDUSE name or reboot the node", vdpaId)
    }
    else
    {
        // 未发现绑定磁盘或后端可探测时先尝试删除设备，失败也继续清理状态。
        _, _, _ = system("/sbin/vdpa", "-j", "dev", "del", vdpaId)
    }
    // 各分支都尝试移除恢复记录，包括为避免阻塞而保留总线设备的情况。
    os.Remove(stateFile)
    // 在发送终止信号前检查是否仍有可供定位进程的 PID 文件。
    _, err = os.Stat(pidFile)
    // PID 文件已不存在时跳过发信号步骤，这一条件本身不能证明进程已退出。
    if (os.IsNotExist(err))
    {
        // ok, already killed
    }
    else if (err != nil)
    {
        klog.Errorf("Failed to stat %v: %v", pidFile, err)
        // 其他查询错误使 PID 状态不明，保留文件并停止后续清理。
        return
    }
    else
    {
        // PID 文件存在时，在总线删除决策完成后请求后端退出。
        err = killByPidFile(pidFile)
        // 信号发送失败只记录错误，不阻止移除 PID 文件。
        if (err != nil)
        {
            klog.Errorf("Failed to kill started qemu-storage-daemon: %v", err)
        }
        // 移除进程编号记录后返回，不等待后端确认退出。
        os.Remove(pidFile)
    }
}

// 新建与恢复 UBLK 映射共用这个可执行文件路径。
var ublkBinary = "/usr/bin/vitastor-ublk"

// mapUblk 为镜像新建设备或接管已有设备，并按实际返回的设备编号保存恢复参数。
func mapUblk(stateDir string, volName string, configPath string, readonly bool, recoverDev string) (string, error)
{
    // PID 路径会随新设备编号的确定而变化，失败清理始终使用当前值。
    pidFile := ""
    // 非空恢复路径来自状态扫描，表示要接管已有的内核设备。
    if (recoverDev != "")
    {
        // 先验证可安全截取的 /dev/ublkb 前缀，这里没有校验后缀是否为数字。
        if (len(recoverDev) < 10 || recoverDev[0:10] != "/dev/ublkb")
        {
            // 恢复目标不符合设备命名约定时，不启动映射命令。
            return "", fmt.Errorf("recover: %s does not start with /dev/ublkb", recoverDev)
        }
        // 恢复时设备编号已知，可直接沿用定时扫描所查找的 PID 文件名。
        pidFile = stateDir + "vitastor-ublk-" + recoverDev[10:] + ".pid"
    }
    else
    {
        // 新映射还没有设备编号，先在状态目录独占一个临时 PID 文件。
        pidFd, err := os.CreateTemp(stateDir, "vitastor-tmp-*.pid")
        // 无法预留 PID 文件时，后续将无法按记录定位新进程。
        if (err != nil)
        {
            // 映射尚未启动，直接把文件创建错误交给暂存方。
            return "", err
        }
        // 保留临时路径传给 UBLK 工具，等它报告设备编号后再改名。
        pidFile = pidFd.Name()
        // 关闭预建文件的描述符，工具将自行按路径写入 PID。
        pidFd.Close()
    }
    // 各失败出口共用此清理逻辑，闭包会看到重命名后的最新 PID 路径。
    cleanupPid := func()
    {
        // 只有文件可查且字节数大于零才尝试读 PID，空白占位文件无需发信号。
        if info, statErr := os.Stat(pidFile); statErr == nil && info.Size() > 0
        {
            // 尝试终止已写下 PID 的映射进程，失败也不覆盖触发清理的错误。
            if killErr := killByPidFile(pidFile); killErr != nil
            {
                klog.Errorf("Failed to kill started vitastor-ublk: %v", killErr)
            }
        }
        // 无论能否发送信号，都尝试移除当前 PID 记录。
        os.Remove(pidFile)
    }
    // Map device via vitastor-ublk
    // 新建与恢复都要指定后端镜像以及供节点探活的 PID 文件。
    args := []string{
        "map", "--image", volName, "--pidfile", pidFile,
    }
    // 配置路径为空时保留映射工具的默认集群配置。
    if (configPath != "")
    {
        // 把卷标识或恢复记录中的配置文件传给 UBLK 后端。
        args = append(args, "--config_path", configPath)
    }
    // 普通暂存传入 false，恢复调用则沿用原状态中的只读属性。
    if (readonly)
    {
        // UBLK 使用不带额外参数值的只读开关。
        args = append(args, "--readonly")
    }
    // 只有恢复已有设备时才限制工具接管指定的设备路径。
    if (recoverDev != "")
    {
        // 将原 /dev/ublkb 路径完整传入，供工具恢复现有映射。
        args = append(args, "--recover", recoverDev)
    }
    // 等待工具返回，用标准输出确定实际设备路径，保留错误输出供缺少路径时报错。
    stdout, stderr, err := system(ublkBinary, args...)
    // 执行失败可能发生在写入 PID 之后，因此仍需检查进程记录。
    if (err != nil)
    {
        // 尝试终止本次启动留下的进程并移除其 PID 文件。
        cleanupPid()
        // 将命令执行错误原样传回，尚未写入新的设备状态。
        return "", err
    }
    // 去掉输出首尾空白，以完整剩余文本作为候选设备路径。
    devicePath := strings.TrimSpace(string(stdout))
    // 即使命令退出成功，缺少路径也无法挂载或按编号保存状态。
    if (devicePath == "")
    {
        // 收回可能已经启动但没有交付设备名的后端进程记录。
        cleanupPid()
        // 将工具的错误输出附在缺少设备路径的错误中。
        return "", fmt.Errorf("vitastor-ublk did not return the name of the device. output: %s", stderr)
    }
    // 仅接受带预期前缀的输出，后续直接将其后缀用于节点状态文件名。
    if (len(devicePath) >= 10 && devicePath[0:10] == "/dev/ublkb")
    {
        // Generate state file
        // 去掉十字节设备前缀，以工具实际返回的后缀标识本次映射。
        devNum := devicePath[10:]
        // 构造恢复流程按设备编号查找的固定 PID 路径。
        pidNew := stateDir + "vitastor-ublk-" + devNum + ".pid"
        // 恢复到同一编号时文件名已匹配，新建映射通常需要改名。
        if (pidFile != pidNew)
        {
            // 将工具写入的 PID 文件移到与设备编号对应的位置。
            err := os.Rename(pidFile, pidNew)
            // 改名失败仅记日志，仍用旧路径写状态，而恢复扫描会按编号查找 PID。
            if (err != nil)
            {
                klog.Errorf("Failed to rename PID file %s to %s: %v", pidFile, pidNew, err)
            }
            else
            {
                // 仅在改名成功后更新路径，使状态记录和失败清理都指向新文件。
                pidFile = pidNew
            }
        }
        // JSON 文件名携带设备编号，恢复扫描可由此重建 /dev/ublkb 路径。
        stateFile := stateDir + "vitastor-ublk-" + devNum + ".json"
        // 编码恢复同一镜像所需的参数，设备编号由文件名提供。
        stateJSON, _ := json.Marshal(&DeviceState{
            // 恢复时用原配置连接集群，并参与构造同卷互斥键。
            ConfigPath: configPath,
            // 记录后端完整镜像名，供恢复命令重新打开。
            Image:      volName,
            // 保存设备级只读设置，避免恢复时改变访问方式。
            Readonly:   readonly,
            // 记录当前实际使用的 PID 路径，改名失败时这里仍是旧路径。
            PidFile:    pidFile,
        })
        // 写入设备恢复记录，新建文件时仅授予所有者读写权限。
        err = os.WriteFile(stateFile, stateJSON, 0600)
        // 工具返回了符合前缀的路径且状态写入成功，映射才向调用方交付。
        if (err == nil)
        {
            klog.Infof("Attached volume %s via UBLK as %s", volName, devicePath)
            // 暂存方继续挂载该路径，恢复方则只检查此次调用是否成功。
            return devicePath, nil
        }
        // 写入失败时尝试删除可能不完整的 JSON，随后再清理进程记录。
        os.Remove(stateFile)
    }
    else
    {
        // 非空输出不符合设备前缀时，保留实际文本说明为何拒绝该映射。
        err = fmt.Errorf("vitastor-ublk returned unexpected device path: %s", devicePath)
    }
    // 路径异常和状态写入失败都需按当前 PID 路径尝试终止后端。
    cleanupPid()
    // 不向调用方交付缺少有效恢复记录的设备路径。
    return "", err
}

// unmapUblk 按节点设备路径解除 UBLK 映射，并清理该编号对应的恢复文件。
func unmapUblk(stateDir, devicePath string)
{
    // 先验证设备前缀及长度，后续才能按固定偏移截取编号。
    if (len(devicePath) < 10 || devicePath[0:10] != "/dev/ublkb")
    {
        klog.Errorf("%s does not start with /dev/ublkb", devicePath)
        // 来源不符合 UBLK 命名时，不运行解除命令也不删除状态文件。
        return
    }
    // 等待工具按完整路径解除设备映射，合并输出供失败时定位原因。
    unmapOut, unmapErr := exec.Command("/usr/bin/vitastor-ublk", "unmap", devicePath).CombinedOutput()
    // 工具失败仍会继续删除恢复文件，调用方不会收到解除失败的返回值。
    if (unmapErr != nil)
    {
        klog.Errorf("failed to unmap UBLK device %s: %s, error: %v", devicePath, unmapOut, unmapErr)
    }
    // 先移除恢复扫描使用的 JSON，再移除进程编号记录。
    for _, ext := range []string{"json", "pid"}
    {
        // 两个文件都用设备路径去掉 /dev/ublkb 后的编号定位。
        fn := stateDir + "vitastor-ublk-" + devicePath[10:] + "." + ext
        // 逐个尝试删除，避免首个文件缺失就跳过另一个文件。
        err := os.Remove(fn)
        // 删除失败仅记录，循环仍会检查剩余扩展名。
        if (err != nil)
        {
            klog.Errorf("failed to remove %s: %v", fn, err)
        }
    }
}

// system 同步执行控制器和节点命令，成功时分开交付两路输出，失败时返回 gRPC 内部错误。
func system(program string, args ...string) ([]byte, []byte, error)
{
    klog.Infof("Running "+program+" "+strings.Join(args, " "))
    // 直接按参数数组启动程序，镜像名、配置路径和 JSON 各自保持原有参数边界。
    c := exec.Command(program, args...)
    // 为业务输出和诊断文本分别保留缓冲区，避免干扰设备名或 JSON 解析。
    var stdout, stderr bytes.Buffer
    // 把两路输出接到各自缓冲区，调用方可以单独消费标准输出。
    c.Stdout, c.Stderr = &stdout, &stderr
    // 等待本次命令结束，这里没有绑定 CSI 请求的取消信号。
    err := c.Run()
    // 启动失败和非零退出状态都按命令执行失败上报。
    if (err != nil)
    {
        // 依次提取标准输出和错误输出，供上层从错误文本识别镜像已存在等情况。
        stdoutStr, stderrStr := string(stdout.Bytes()), string(stderr.Bytes())
        klog.Errorf(program+" "+strings.Join(args, " ")+" failed: %s\nOutput:\n%s", err, stdoutStr+stderrStr)
        // 两路原始输出均返回 nil，命令文本和执行状态仅保留在 Internal 错误中。
        return nil, nil, status.Error(codes.Internal, stdoutStr+stderrStr+" (status "+err.Error()+")")
    }
    // 成功时保留原始字节，由各调用方解析设备路径、端口或查询结果。
    return stdout.Bytes(), stderr.Bytes(), nil
}

// systemCombined 为格式化和文件系统扩容命令收集合并输出，供失败时返回完整诊断。
func systemCombined(program string, args ...string) ([]byte, error)
{
    klog.Infof("Running "+program+" "+strings.Join(args, " "))
    // 将文件系统工具及选项逐项传给进程，设备路径保持为独立参数。
    c := exec.Command(program, args...)
    // 文件系统操作只需统一收集诊断信息，无需单独解析设备名。
    var out bytes.Buffer
    // 标准输出与错误输出共用缓冲区，使两路信息都进入同一份执行结果。
    c.Stdout, c.Stderr = &out, &out
    // 等待工具结束后，暂存方才能继续挂载，扩容方才能决定是否应答。
    err := c.Run()
    // 工具启动或执行失败时，当前格式化或扩容步骤不能按成功继续。
    if (err != nil)
    {
        // 提取已收集的两路文本，即使工具只向标准输出写错误也能保留原因。
        outStr := string(out.Bytes())
        klog.Errorf(program+" "+strings.Join(args, " ")+" failed: %s, status %s\n", outStr, err)
        // 将工具输出及执行状态作为 Internal 错误返回，不另交付成功结果。
        return nil, status.Error(codes.Internal, outStr+" (status "+err.Error()+")")
    }
    // 命令正常结束后返回合并输出，当前挂载和扩容调用主要检查错误值。
    return out.Bytes(), nil
}

// GetDeviceNameFromMount 从节点当前挂载表反查来源，供卸载及在线扩容定位设备。
func GetDeviceNameFromMount(mountPath string) (string, error)
{
    // Use /proc/self/mountinfo to correctly parse bind mounts for block device files
    // 读取当前进程可见的挂载记录，保留绑定挂载的来源、根路径和挂载点。
    mps, err := mount.ParseMountInfo("/proc/self/mountinfo")
    // 无法读取或解析挂载表时，不能把查询失败当作目标尚未挂载。
    if (err != nil)
    {
        // 向调用方传递挂载表错误，阻止后续依据空来源执行清理。
        return "", err
    }

    // 尝试展开传入路径中的符号链接，使其能与挂载表中的实际路径匹配。
    slTarget, err := filepath.EvalSymlinks(mountPath)
    // 链接解析失败不代表挂载表中一定没有原路径。
    if (err != nil)
    {
        // 回退到调用方给出的路径继续查表，不传播本次链接解析错误。
        slTarget = mountPath
    }

    // 默认空来源表示未匹配挂载点，卸载和扩容调用方对此采取不同处理。
    device := ""
    // 按挂载表顺序寻找目标，首个完全匹配的挂载点决定返回结果。
    for _, mp := range mps
    {
        // 只匹配目标本身，父目录的挂载记录不能证明此卷已经挂载。
        if (mp.MountPoint == slTarget)
        {
            // 先保留挂载来源，普通文件系统卷通常已能从这里取得设备路径。
            device = mp.Source
            // 来源不是绝对路径且挂载根是子路径时，尝试还原绑定挂载的设备文件。
            if (device[0] != '/' && mp.Root != "/")
            {
                // Handle {Source=udev Root=/vdb MountPoint=/var/lib/kubelet/tralaleylo/tralala}
                // 再查整张表，寻找同一来源暴露完整文件系统根目录的位置。
                for _, other := range mps
                {
                    // 来源相同且根为 / 才能用该挂载点作为子路径的基准。
                    if (other.Root == "/" && other.Source == mp.Source)
                    {
                        // 例如把根挂载点 /dev 与绑定记录的 /vdb 拼成 /dev/vdb。
                        device = other.MountPoint + mp.Root
                        // 使用首个合适的根挂载点，不再让后续同源记录覆盖结果。
                        break
                    }
                }
            }
            // 即使没有找到对应的根挂载，也保留原来源并结束目标查找。
            break
        }
    }

    // 没有匹配时返回空串和 nil，卸载方可幂等收尾，扩容方则报告未找到挂载点。
    return device, nil
}

// GetBlockDeviceSize 读取内核当前可见的块设备字节数，供节点扩容轮询对照请求容量。
func GetBlockDeviceSize(devicePath string) (uint64, error)
{
    // 打开从挂载表解析出的设备，以文件描述符查询本机驱动已公布的容量。
    file, err := os.Open(devicePath)
    // 设备尚不可打开或访问被拒时无法获得本轮容量。
    if (err != nil)
    {
        // 打开错误会让上层立即退出轮询，零值不作为一次有效容量参与比较。
        return 0, err
    }
    // 每次查询结束都关闭设备描述符，避免多轮扩容检查累积打开的设备。
    defer file.Close()

    // BLKGETSIZE64 returns the size in bytes as a uint64/int64
    // 从块设备驱动读取字节容量，直接与 CSI 的 RequiredBytes 比较，无需换算扇区。
    size, err := unix.IoctlGetInt(int(file.Fd()), unix.BLKGETSIZE64)
    // 查询失败与设备容量尚未增长分开处理，前者不会继续等待下一轮。
    if (err != nil)
    {
        // 补充失败的 ioctl 名称并保留底层错误，便于上层识别查询失败原因。
        return 0, fmt.Errorf("ioctl BLKGETSIZE64 failed: %w", err)
    }

    // 以无符号字节数交回本轮观测值，由扩容调用方判断是否已达到目标。
    return uint64(size), nil
}
