//go:build unix

package csi

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
)

// lockDir 对缓存卷目录加跨进程排他锁，返回解锁函数。
// 同一节点上多个 Pod 挂载同一前缀时，同步只会串行执行一次。
func lockDir(dir string) (func(), error) {
	f, err := os.OpenFile(filepath.Join(dir, lockName), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	for {
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX)
		if !errors.Is(err, syscall.EINTR) {
			break
		}
	}
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}, nil
}
