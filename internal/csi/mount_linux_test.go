//go:build linux

package csi

import (
	"syscall"
	"testing"
)

// CSI 规范：volume_path 不存在或不是挂载点时返回 NOT_FOUND，
// 不能对任意路径 statfs 成功。
func TestLinuxMounterStatsRejectsUnmountedPath(t *testing.T) {
	_, _, _, err := (LinuxMounter{}).Stats(t.TempDir())
	if err == nil {
		t.Fatal("未挂载路径应返回错误")
	}
	if code, _ := statusOf(err); code != codeNotFound {
		t.Fatalf("code = %d, err = %v", code, err)
	}
}

func TestLinuxMounterStatsReadsMount(t *testing.T) {
	// /proc 是 procfs，statfs 的 blocks 为 0，不能用于成功分支；
	// 挂一个 tmpfs 才能得到非零容量。无 mount 权限时跳过。
	dir := t.TempDir()
	if err := syscall.Mount("tmpfs", dir, "tmpfs", 0, ""); err != nil {
		t.Skipf("无法挂载 tmpfs: %v", err)
	}
	defer func() { _ = syscall.Unmount(dir, syscall.MNT_DETACH) }()
	total, used, available, err := (LinuxMounter{}).Stats(dir)
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if total == 0 || used > total || available > total {
		t.Fatalf("stats 异常: total=%d used=%d available=%d", total, used, available)
	}
}
