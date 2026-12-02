package csi

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"
)

// fakeMounter 记录挂载调用，避免测试依赖特权与真实文件系统挂载。
type fakeMounter struct {
	mu       sync.Mutex
	mounted  []string
	unmounts []string
	mountErr error
	stat     [3]uint64
	statErr  error
}

func (f *fakeMounter) Mount(source, target string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.mountErr != nil {
		return f.mountErr
	}
	f.mounted = append(f.mounted, source+"|"+target)
	return nil
}

func (f *fakeMounter) Unmount(target string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.unmounts = append(f.unmounts, target)
	return nil
}

func (f *fakeMounter) Stats(string) (uint64, uint64, uint64, error) {
	return f.stat[0], f.stat[1], f.stat[2], f.statErr
}

// --- 请求编码（仅供测试）---

func encodeStringMapField(e *encoder, num int, m map[string]string) {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		e.messageField(num, bytesMessage(func(x *encoder) {
			x.stringField(1, k)
			x.stringField(2, m[k])
		}))
	}
}

func encodeEmptyMessageField(e *encoder, num int) {
	e.tag(num, wireBytes)
	e.b = appendVarint(e.b, 0)
}

func encodePublishRequest(req *nodePublishVolumeRequest) []byte {
	return bytesMessage(func(e *encoder) {
		e.stringField(1, req.VolumeID)
		encodeStringMapField(e, 2, req.PublishContext)
		e.stringField(3, req.StagingTarget)
		e.stringField(4, req.TargetPath)
		if req.VolumeCapability != nil {
			e.messageField(5, bytesMessage(func(c *encoder) {
				if req.VolumeCapability.Block {
					encodeEmptyMessageField(c, 1)
				}
				if req.VolumeCapability.Mount != nil {
					c.messageField(2, bytesMessage(func(m *encoder) {
						m.stringField(1, req.VolumeCapability.Mount.FsType)
						for _, flag := range req.VolumeCapability.Mount.MountFlags {
							m.stringField(2, flag)
						}
					}))
				}
			}))
		}
		e.boolField(6, req.Readonly)
		encodeStringMapField(e, 7, req.Secrets)
		encodeStringMapField(e, 8, req.VolumeContext)
	})
}

func encodeUnpublishRequest(volumeID, target string) []byte {
	return bytesMessage(func(e *encoder) {
		e.stringField(1, volumeID)
		e.stringField(2, target)
	})
}

func encodeVolumeStatsRequest(volumeID, path string) []byte {
	return bytesMessage(func(e *encoder) {
		e.stringField(1, volumeID)
		e.stringField(2, path)
	})
}

func invoke(t *testing.T, client *http.Client, method string, req []byte) ([]byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return Invoke(ctx, client, method, req)
}

func mountCap() *volumeCapability {
	return &volumeCapability{Mount: &mountCapability{FsType: "ext4"}}
}

func TestNodePublishSuccessAndMount(t *testing.T) {
	srv, st := newTestS3(t)
	putObject(t, st, "llama/a.txt", "hello")
	putObject(t, st, "llama/sub/b.txt", "world")

	m := &fakeMounter{}
	cacheDir := t.TempDir()
	s := NewServer(Options{NodeID: "n1", CacheDir: cacheDir, Logger: quietLogger(), Mounter: m, Endpoint: "unix:///csi.sock"})
	_, client := startTestGRPC(t, s)

	target := filepath.Join(t.TempDir(), "mount")
	req := encodePublishRequest(&nodePublishVolumeRequest{
		VolumeID:         "vol-1",
		TargetPath:       target,
		VolumeCapability: mountCap(),
		Readonly:         true,
		Secrets:          map[string]string{"accessKeyID": testAK, "secretAccessKey": testSK},
		VolumeContext:    map[string]string{"endpoint": srv.URL, "bucket": "models", "prefix": "llama/"},
	})
	if _, err := invoke(t, client, "/csi.v1.Node/NodePublishVolume", req); err != nil {
		t.Fatal(err)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.mounted) != 1 {
		t.Fatalf("mounted = %v", m.mounted)
	}
	source, gotTarget, _ := splitOnce(m.mounted[0], "|")
	if gotTarget != target {
		t.Errorf("target = %q, want %q", gotTarget, target)
	}
	if !filepath.IsAbs(source) {
		t.Errorf("source 应为绝对路径: %q", source)
	}
	if _, err := os.Stat(filepath.Join(source, "a.txt")); err != nil {
		t.Errorf("缓存目录缺少对象: %v", err)
	}
	if _, err := os.Stat(filepath.Join(source, "sub/b.txt")); err != nil {
		t.Errorf("缓存目录缺少嵌套对象: %v", err)
	}
	if filepath.Dir(source) != cacheDir {
		t.Errorf("缓存目录应在 --cache-dir 下: %q", source)
	}
}

func splitOnce(s, sep string) (string, string, bool) {
	for i := 0; i+len(sep) <= len(s); i++ {
		if s[i:i+len(sep)] == sep {
			return s[:i], s[i+len(sep):], true
		}
	}
	return s, "", false
}

func TestNodePublishRejectsReadWrite(t *testing.T) {
	m := &fakeMounter{}
	s := NewServer(Options{NodeID: "n1", CacheDir: t.TempDir(), Logger: quietLogger(), Mounter: m})
	_, client := startTestGRPC(t, s)
	req := encodePublishRequest(&nodePublishVolumeRequest{
		VolumeID:         "vol-1",
		TargetPath:       filepath.Join(t.TempDir(), "mnt"),
		VolumeCapability: mountCap(),
		Readonly:         false,
	})
	_, err := invoke(t, client, "/csi.v1.Node/NodePublishVolume", req)
	requireStatus(t, err, codeFailedPrecondition)
	if len(m.mounted) != 0 {
		t.Error("拒绝的请求不应挂载")
	}
}

func TestNodePublishValidation(t *testing.T) {
	cases := []struct {
		name string
		req  *nodePublishVolumeRequest
		want int
	}{
		{
			name: "缺 volume_id",
			req:  &nodePublishVolumeRequest{TargetPath: "/tmp/mnt", VolumeCapability: mountCap(), Readonly: true},
			want: codeInvalidArgument,
		},
		{
			name: "相对 target",
			req:  &nodePublishVolumeRequest{VolumeID: "v", TargetPath: "mnt", VolumeCapability: mountCap(), Readonly: true},
			want: codeInvalidArgument,
		},
		{
			name: "target 含 ..",
			req:  &nodePublishVolumeRequest{VolumeID: "v", TargetPath: "/tmp/../mnt", VolumeCapability: mountCap(), Readonly: true},
			want: codeInvalidArgument,
		},
		{
			name: "缺 capability",
			req:  &nodePublishVolumeRequest{VolumeID: "v", TargetPath: "/tmp/mnt", Readonly: true},
			want: codeInvalidArgument,
		},
		{
			name: "block 卷",
			req: &nodePublishVolumeRequest{VolumeID: "v", TargetPath: "/tmp/mnt", Readonly: true,
				VolumeCapability: &volumeCapability{Block: true}},
			want: codeInvalidArgument,
		},
		{
			name: "缺凭据",
			req: &nodePublishVolumeRequest{VolumeID: "v", TargetPath: "/tmp/mnt", VolumeCapability: mountCap(), Readonly: true,
				VolumeContext: map[string]string{"endpoint": "http://127.0.0.1:1", "bucket": "models"}},
			want: codeInvalidArgument,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := NewServer(Options{NodeID: "n1", CacheDir: t.TempDir(), Logger: quietLogger(), Mounter: &fakeMounter{}})
			_, client := startTestGRPC(t, s)
			_, err := invoke(t, client, "/csi.v1.Node/NodePublishVolume", encodePublishRequest(c.req))
			requireStatus(t, err, c.want)
		})
	}
}

func TestNodePublishEnvCredentialFallback(t *testing.T) {
	srv, st := newTestS3(t)
	putObject(t, st, "llama/a.txt", "hello")
	m := &fakeMounter{}
	s := NewServer(Options{
		NodeID: "n1", CacheDir: t.TempDir(), Logger: quietLogger(), Mounter: m,
		EnvCredentials: Credentials{AccessKeyID: testAK, SecretAccessKey: testSK},
	})
	_, client := startTestGRPC(t, s)
	req := encodePublishRequest(&nodePublishVolumeRequest{
		VolumeID:         "vol-1",
		TargetPath:       filepath.Join(t.TempDir(), "mnt"),
		VolumeCapability: mountCap(),
		Readonly:         true,
		VolumeContext:    map[string]string{"endpoint": srv.URL, "bucket": "models", "prefix": "llama/"},
	})
	if _, err := invoke(t, client, "/csi.v1.Node/NodePublishVolume", req); err != nil {
		t.Fatal(err)
	}
	if len(m.mounted) != 1 {
		t.Fatalf("mounted = %v", m.mounted)
	}
}

func TestNodePublishAcceptsProtocGolden(t *testing.T) {
	// golden fixture 指向占位 endpoint，仅验证解析链路能走到凭据校验。
	s := NewServer(Options{NodeID: "n1", CacheDir: t.TempDir(), Logger: quietLogger(), Mounter: &fakeMounter{}})
	_, client := startTestGRPC(t, s)
	_, err := invoke(t, client, "/csi.v1.Node/NodePublishVolume", mustHex(t, goldenNodePublish))
	// fixture 里 target 位于 /var/lib/kubelet（可能不存在），但 mock mounter 不校验；
	// endpoint 为空 → INVALID_ARGUMENT。
	requireStatus(t, err, codeInvalidArgument)
}

func TestNodeUnpublishIdempotent(t *testing.T) {
	m := &fakeMounter{}
	s := NewServer(Options{NodeID: "n1", CacheDir: t.TempDir(), Logger: quietLogger(), Mounter: m})
	_, client := startTestGRPC(t, s)

	target := filepath.Join(t.TempDir(), "mnt")
	if err := os.WriteFile(target, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	req := encodeUnpublishRequest("vol-1", target)
	if _, err := invoke(t, client, "/csi.v1.Node/NodeUnpublishVolume", req); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(target); !os.IsNotExist(err) {
		t.Errorf("挂载点应被删除: %v", err)
	}
	// kubelet 可能重试：目标已不存在时应成功。
	if _, err := invoke(t, client, "/csi.v1.Node/NodeUnpublishVolume", req); err != nil {
		t.Fatalf("重复 Unpublish 应幂等: %v", err)
	}
	if len(m.unmounts) != 2 {
		t.Errorf("unmounts = %v", m.unmounts)
	}
}

func TestNodeGetVolumeStats(t *testing.T) {
	m := &fakeMounter{stat: [3]uint64{100, 40, 60}}
	s := NewServer(Options{NodeID: "n1", CacheDir: t.TempDir(), Logger: quietLogger(), Mounter: m})
	_, client := startTestGRPC(t, s)
	resp, err := invoke(t, client, "/csi.v1.Node/NodeGetVolumeStats", encodeVolumeStatsRequest("vol-1", "/var/lib/kubelet/pods/x/mount"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(resp, mustHex(t, "0a08083c106418282001")) {
		t.Fatalf("resp = %x", resp)
	}
}

func TestNodeGetVolumeStatsRequiresPath(t *testing.T) {
	s := NewServer(Options{NodeID: "n1", CacheDir: t.TempDir(), Logger: quietLogger(), Mounter: &fakeMounter{}})
	_, client := startTestGRPC(t, s)
	_, err := invoke(t, client, "/csi.v1.Node/NodeGetVolumeStats", encodeVolumeStatsRequest("vol-1", ""))
	requireStatus(t, err, codeInvalidArgument)
}

func TestRegistrationGetInfo(t *testing.T) {
	endpoint := "unix:///var/lib/kubelet/plugins/" + DriverName + "/csi.sock"
	s := NewServer(Options{NodeID: "n1", CacheDir: t.TempDir(), Logger: quietLogger(), Mounter: &fakeMounter{}, Endpoint: endpoint})
	_, client := startGRPCHandler(t, s.RegistrationHandler())
	resp, err := invoke(t, client, "/pluginregistration.v1.Registration/GetInfo", nil)
	if err != nil {
		t.Fatal(err)
	}
	info, err := decodePluginInfo(resp)
	if err != nil {
		t.Fatal(err)
	}
	if info.Type != "csi" || info.Name != DriverName || info.Endpoint != endpoint {
		t.Fatalf("info = %+v", info)
	}
	if len(info.SupportedVersions) != 1 || info.SupportedVersions[0] != "1.0.0" {
		t.Fatalf("versions = %v", info.SupportedVersions)
	}
}

func TestRegistrationNotify(t *testing.T) {
	s := NewServer(Options{NodeID: "n1", CacheDir: t.TempDir(), Logger: quietLogger(), Mounter: &fakeMounter{}})
	_, client := startGRPCHandler(t, s.RegistrationHandler())
	body := bytesMessage(func(e *encoder) {
		e.boolField(1, true)
	})
	if _, err := invoke(t, client, "/pluginregistration.v1.Registration/NotifyRegistrationStatus", body); err != nil {
		t.Fatal(err)
	}
}

func TestNodeGetInfoRequiresNodeID(t *testing.T) {
	s := NewServer(Options{CacheDir: t.TempDir(), Logger: quietLogger(), Mounter: &fakeMounter{}})
	_, client := startTestGRPC(t, s)
	_, err := invoke(t, client, "/csi.v1.Node/NodeGetInfo", nil)
	requireStatus(t, err, codeInternal)
}

func TestStatusOfMapsErrors(t *testing.T) {
	if code, _ := statusOf(context.Canceled); code != codeDeadlineExceeded {
		t.Errorf("canceled code = %d", code)
	}
	if code, _ := statusOf(errors.New("boom")); code != codeInternal {
		t.Errorf("unknown code = %d", code)
	}
	if code, _ := statusOf(nil); code != codeOK {
		t.Errorf("nil code = %d", code)
	}
}
