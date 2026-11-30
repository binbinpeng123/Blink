package store

import (
	"errors"
	"fmt"
	"io/fs"
	"syscall"
	"testing"
)

// TestIgnoreUnsupportedDirSync 固定"只吞平台能力缺失"的边界。
//
// 目录 fsync 失败是写入/删除路径承诺的持久化证据（03 文档）：把 EIO、
// ENOSPC 这类真实故障当成"平台不支持"吞掉，客户端会拿到成功而数据没有
// 落盘。故障注入测试替换的是 FileSystem 接口，覆盖不到 osFS 内部的过滤，
// 因此这里直接对判定函数做表驱动测试。
func TestIgnoreUnsupportedDirSync(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want error
	}{
		{"nil", nil, nil},
		{"EINVAL", syscall.EINVAL, nil},
		{"ENOTSUP", syscall.ENOTSUP, nil},
		{"ENOSYS", syscall.ENOSYS, nil},
		{"包装后的 EINVAL", fmt.Errorf("sync dir: %w", syscall.EINVAL), nil},
		{"EIO", syscall.EIO, syscall.EIO},
		{"ENOSPC", syscall.ENOSPC, syscall.ENOSPC},
		{"包装后的 EIO", fmt.Errorf("sync dir: %w", syscall.EIO), syscall.EIO},
		{"ENOENT", fs.ErrNotExist, fs.ErrNotExist},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ignoreUnsupportedDirSync(tt.err)
			if tt.want == nil {
				if got != nil {
					t.Fatalf("期望忽略，实际返回 %v", got)
				}
				return
			}
			if !errors.Is(got, tt.want) {
				t.Fatalf("期望 %v，实际 %v", tt.want, got)
			}
		})
	}
}

// TestOSFSSyncDir 验证真实文件系统上的两条基本行为：
// 正常目录同步成功；目录不存在时错误不被平台过滤吞掉。
func TestOSFSSyncDir(t *testing.T) {
	fsys := OSFS()
	if err := fsys.SyncDir(t.TempDir()); err != nil {
		t.Fatalf("同步真实目录: %v", err)
	}
	if err := fsys.SyncDir(t.TempDir() + "/missing"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("目录不存在应返回 ENOENT，实际 %v", err)
	}
}
