package csi

import (
	"fmt"
	"path/filepath"
	"strings"
)

// Mounter 抽象 bind mount 与容量查询，便于在非 Linux 上注入假实现做单测。
type Mounter interface {
	// Mount 把 source 只读地 bind mount 到 target。
	Mount(source, target string) error
	// Unmount 卸载 target；target 不是挂载点时视为成功。
	Unmount(target string) error
	// Stats 返回目标路径所在文件系统的字节容量。
	Stats(path string) (total, used, available uint64, err error)
}

// validateTarget 校验 kubelet 传入的目标路径。kubelet 保证路径规范，
// 这里仍做防御：必须是绝对路径、无 ".."、不是根目录。
func validateTarget(target string) error {
	if target == "" {
		return statusf(codeInvalidArgument, "target_path 不能为空")
	}
	if !filepath.IsAbs(target) {
		return statusf(codeInvalidArgument, "target_path 必须是绝对路径: %s", target)
	}
	clean := filepath.Clean(target)
	if clean != target {
		return statusf(codeInvalidArgument, "target_path 不是规范路径: %s", target)
	}
	if clean == "/" {
		return statusf(codeInvalidArgument, "target_path 不能是根目录")
	}
	for _, part := range strings.Split(clean, string(filepath.Separator)) {
		if part == ".." {
			return statusf(codeInvalidArgument, "target_path 含 '..': %s", target)
		}
	}
	return nil
}

// validateRelPath 校验对象 key 相对挂载根的安全路径。
// 空段、"."、".."、反斜杠与绝对路径一律拒绝，防止写出缓存根或覆盖符号链接。
func validateRelPath(rel string) error {
	if rel == "" {
		return fmt.Errorf("空路径")
	}
	if strings.HasPrefix(rel, "/") || strings.Contains(rel, "\\") || strings.ContainsRune(rel, 0) {
		return fmt.Errorf("非法路径 %q", rel)
	}
	if len(rel) > 4096 {
		return fmt.Errorf("路径过长")
	}
	for _, part := range strings.Split(rel, "/") {
		switch part {
		case "", ".", "..":
			return fmt.Errorf("非法路径段 %q", rel)
		}
	}
	return nil
}
