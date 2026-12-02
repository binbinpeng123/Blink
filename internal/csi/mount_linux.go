//go:build linux

package csi

import (
	"fmt"
	"os"
	"strings"
	"syscall"
)

// LinuxMounter 使用 mount(2)/umount(2)/statfs(2) 实现 CSI 挂载。
type LinuxMounter struct{}

// NewPlatformMounter 返回当前平台的 Mounter 实现。
func NewPlatformMounter() Mounter { return LinuxMounter{} }

func (LinuxMounter) Mount(source, target string) error {
	if err := os.MkdirAll(target, 0o750); err != nil {
		return statusf(codeInternal, "创建挂载点失败: %v", err)
	}
	if fi, err := os.Lstat(target); err != nil {
		return statusf(codeInternal, "检查挂载点失败: %v", err)
	} else if fi.Mode()&os.ModeSymlink != 0 {
		return statusf(codeInvalidArgument, "挂载点不能是符号链接: %s", target)
	}
	if mounted, err := isMountPoint(target); err != nil {
		return statusf(codeInternal, "读取 mountinfo 失败: %v", err)
	} else if mounted {
		// kubelet 在响应丢失后会重试 NodePublishVolume；已挂载即视为成功。
		return nil
	}

	if err := syscall.Mount(source, target, "", syscall.MS_BIND, ""); err != nil {
		return statusf(codeInternal, "bind mount 失败: %v", err)
	}
	// 缓存目录由所有 Pod 共享；即使 kubelet 传了 readonly，也要在挂载层强制只读。
	if err := syscall.Mount("", target, "", syscall.MS_BIND|syscall.MS_REMOUNT|syscall.MS_RDONLY, ""); err != nil {
		_ = syscall.Unmount(target, syscall.MNT_DETACH)
		return statusf(codeInternal, "只读重挂失败: %v", err)
	}
	return nil
}

func (LinuxMounter) Unmount(target string) error {
	err := syscall.Unmount(target, syscall.MNT_DETACH)
	if err == nil || err == syscall.EINVAL || err == syscall.ENOENT {
		return nil
	}
	return statusf(codeInternal, "umount 失败: %v", err)
}

func (LinuxMounter) Stats(path string) (total, used, available uint64, err error) {
	// CSI 规范要求：volume_path 未挂载时返回 NOT_FOUND，而不是对任意路径 statfs。
	mounted, err := isMountPoint(path)
	if err != nil {
		return 0, 0, 0, statusf(codeInternal, "读取 mountinfo 失败: %v", err)
	}
	if !mounted {
		return 0, 0, 0, statusf(codeNotFound, "路径不是挂载点: %s", path)
	}
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, 0, 0, statusf(codeInternal, "statfs 失败: %v", err)
	}
	bsize := uint64(st.Bsize)
	total = st.Blocks * bsize
	free := st.Bfree * bsize
	avail := st.Bavail * bsize
	if free > total {
		free = total
	}
	return total, total - free, avail, nil
}

// isMountPoint 读取 /proc/self/mountinfo，判断 target 是否已是挂载点。
// mountinfo 的挂载点字段经过八进制转义（空格等）。
func isMountPoint(target string) (bool, error) {
	data, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return false, err
	}
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 5 {
			continue
		}
		if unescapeMountInfo(fields[4]) == target {
			return true, nil
		}
	}
	return false, nil
}

func unescapeMountInfo(s string) string {
	if !strings.Contains(s, `\`) {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) {
			var v int
			if _, err := fmt.Sscanf(s[i+1:i+4], "%o", &v); err == nil {
				b.WriteByte(byte(v))
				i += 3
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}
