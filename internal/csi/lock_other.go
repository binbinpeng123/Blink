//go:build !unix

package csi

// lockDir 在非 Unix 平台退化为空实现；这些平台本身也不支持 CSI 挂载。
func lockDir(string) (func(), error) { return func() {}, nil }
