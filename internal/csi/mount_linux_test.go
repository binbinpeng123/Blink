//go:build linux

package csi

import "testing"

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
	// /proc 在 Linux 上必为挂载点，用于覆盖成功分支。
	total, used, available, err := (LinuxMounter{}).Stats("/proc")
	if err != nil {
		t.Skipf("无法对 /proc statfs: %v", err)
	}
	if total == 0 || used > total || available > total {
		t.Fatalf("stats 异常: total=%d used=%d available=%d", total, used, available)
	}
}
