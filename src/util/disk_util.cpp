// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#include <sys/file.h>
#include <sys/ioctl.h>
#include <sys/stat.h>
#include <linux/fs.h>
#include <unistd.h>
#include <string.h>

#include <stdexcept>

#include "disk_util.h"

// 在设备打开后同步查询容量和 I/O 粒度，供块存储校验区间与对齐。
void check_size(int fd, uint64_t *size, uint64_t *sectsize, const std::string & name)
{
    // 块设备的逻辑扇区查询先写入整数，再转存到调用者的 64 位输出。
    int sect;
    // 保存已打开对象的类型，以及普通文件的长度与建议 I/O 块大小。
    struct stat st;
    // 直接查询传入的描述符，按实际打开的对象选择容量获取方式。
    if (fstat(fd, &st) < 0)
    {
        // 无法识别对象时带上设备用途抛错，阻止调用者继续计算布局。
        throw std::runtime_error("Failed to stat "+name);
    }
    // 普通文件的容量和建议 I/O 粒度都已由 fstat 提供。
    if (S_ISREG(st.st_mode))
    {
        // 以文件逻辑长度作为可寻址的字节容量。
        *size = st.st_size;
        // 仅在调用者提供第二个输出位置时回填对齐参考值。
        if (sectsize)
        {
            // 文件路径使用文件系统建议的 I/O 块大小，单位为字节。
            *sectsize = st.st_blksize;
        }
    }
    // 块设备的实际容量和逻辑扇区大小需要分别向内核查询。
    else if (S_ISBLK(st.st_mode))
    {
        // 先获取总字节数，失败即短路，避免继续查询扇区。
        if (ioctl(fd, BLKGETSIZE64, size) < 0 ||
            // 即使调用者不接收扇区大小，这次查询也必须成功。
            ioctl(fd, BLKSSZGET, &sect) < 0)
        {
            // 任一查询失败都抛出系统错误，第二项失败时容量可能已经写回。
            throw std::runtime_error("Failed to get "+name+" size or block size: "+strerror(errno));
        }
        // 两项查询都成功后，再决定是否输出逻辑扇区大小。
        if (sectsize)
        {
            // 以字节回填逻辑扇区大小，供上层检查块大小或对齐量的整除关系。
            *sectsize = sect;
        }
    }
    // 其他描述符类型没有这里支持的块存储容量查询方式。
    else
    {
        // 明确拒绝不支持的对象，避免使用缺失的容量参数初始化设备。
        throw std::runtime_error(name+" is neither a file nor a block device");
    }
}
