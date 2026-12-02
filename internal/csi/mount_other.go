//go:build !linux

package csi

// UnsupportedMounter 在非 Linux 平台显式失败。
// CSI 挂载依赖 Linux 的 bind mount；开发机（Darwin）只用于单测注入假实现。
type UnsupportedMounter struct{}

// NewPlatformMounter 返回当前平台的 Mounter 实现。
func NewPlatformMounter() Mounter { return UnsupportedMounter{} }

func (UnsupportedMounter) Mount(_, _ string) error {
	return statusf(codeFailedPrecondition, "当前平台不支持 CSI bind mount，仅支持 Linux")
}

func (UnsupportedMounter) Unmount(string) error {
	return statusf(codeFailedPrecondition, "当前平台不支持 CSI umount，仅支持 Linux")
}

func (UnsupportedMounter) Stats(string) (uint64, uint64, uint64, error) {
	return 0, 0, 0, statusf(codeFailedPrecondition, "当前平台不支持 CSI statfs，仅支持 Linux")
}
