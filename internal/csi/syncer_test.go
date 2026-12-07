package csi

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/binbinpeng123/Blink/internal/authz"
	"github.com/binbinpeng123/Blink/internal/s3api"
	"github.com/binbinpeng123/Blink/internal/sigv4"
	"github.com/binbinpeng123/Blink/internal/store"
)

const (
	testAK = "AKIATEST"
	testSK = "top-secret"
)

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// newTestS3 用真实 store + s3api 起一个本地 S3 端点，验证 Presign 兼容性。
func newTestS3(t *testing.T) (*httptest.Server, *store.Store) {
	t.Helper()
	st, err := store.Open(store.Options{Root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateBucket("models"); err != nil {
		t.Fatal(err)
	}
	provider := sigv4.NewStaticProvider(sigv4.Credentials{AccessKeyID: testAK, SecretKey: testSK})
	h := s3api.New(s3api.Options{
		Logger:   quietLogger(),
		Region:   "us-east-1",
		Provider: provider,
		Store:    st,
		Policies: map[string]*authz.Policy{testAK: authz.AllowAll()},
	}).Handler()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv, st
}

func putObject(t *testing.T, st *store.Store, key, body string) {
	t.Helper()
	if _, err := st.PutObject("models", key, strings.NewReader(body), store.PutOptions{ExpectedSize: int64(len(body))}); err != nil {
		t.Fatalf("PutObject(%q): %v", key, err)
	}
}

func testSpec(t *testing.T, srv *httptest.Server) VolumeSpec {
	t.Helper()
	return VolumeSpec{
		Endpoint:    srv.URL,
		Bucket:      "models",
		Prefix:      "llama/",
		Region:      "us-east-1",
		Credentials: Credentials{AccessKeyID: testAK, SecretAccessKey: testSK},
	}
}

// metaDirFor 返回卷对应的元数据目录：锁与 manifest 都在卷目录之外。
func metaDirFor(cacheDir string, spec VolumeSpec) string {
	return filepath.Join(cacheDir, metaDirName, spec.cacheKey())
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestSyncDownloadsAndSkips(t *testing.T) {
	srv, st := newTestS3(t)
	putObject(t, st, "llama/a.txt", "hello")
	putObject(t, st, "llama/nested/b.bin", "world!")

	s := &Syncer{CacheDir: t.TempDir(), Logger: quietLogger()}
	spec := testSpec(t, srv)

	dir, stats, err := s.Sync(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Objects != 2 || stats.Downloaded != 2 || stats.Skipped != 0 || stats.Bytes != 11 {
		t.Fatalf("stats = %+v", stats)
	}
	if got := readFile(t, filepath.Join(dir, "a.txt")); got != "hello" {
		t.Errorf("a.txt = %q", got)
	}
	if got := readFile(t, filepath.Join(dir, "nested/b.bin")); got != "world!" {
		t.Errorf("b.bin = %q", got)
	}
	if _, err := os.Stat(filepath.Join(metaDirFor(s.CacheDir, spec), manifestName)); err != nil {
		t.Fatalf("manifest 未落盘: %v", err)
	}

	dir2, stats2, err := s.Sync(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	if dir2 != dir {
		t.Errorf("缓存目录不稳定: %q vs %q", dir2, dir)
	}
	if stats2.Objects != 2 || stats2.Skipped != 2 || stats2.Downloaded != 0 {
		t.Fatalf("第二次 sync stats = %+v", stats2)
	}
}

func TestSyncRedownloadsOnETagChange(t *testing.T) {
	srv, st := newTestS3(t)
	putObject(t, st, "llama/a.txt", "aaaa")

	s := &Syncer{CacheDir: t.TempDir(), Logger: quietLogger()}
	spec := testSpec(t, srv)
	dir, _, err := s.Sync(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}

	// 长度相同、内容不同：只能靠 ETag 判定失效。
	putObject(t, st, "llama/a.txt", "bbbb")
	_, stats, err := s.Sync(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Downloaded != 1 || stats.Skipped != 0 {
		t.Fatalf("stats = %+v", stats)
	}
	if got := readFile(t, filepath.Join(dir, "a.txt")); got != "bbbb" {
		t.Errorf("a.txt = %q", got)
	}
}

func TestSyncRejectsTraversalKey(t *testing.T) {
	srv, st := newTestS3(t)
	putObject(t, st, "llama/../escape.txt", "x")

	cacheDir := t.TempDir()
	s := &Syncer{CacheDir: cacheDir, Logger: quietLogger()}
	_, _, err := s.Sync(context.Background(), testSpec(t, srv))
	if err == nil {
		t.Fatal("应以 INVALID_ARGUMENT 拒绝路径穿越 key")
	}
	code, _ := statusOf(err)
	if code != codeInvalidArgument {
		t.Fatalf("code = %d, err = %v", code, err)
	}
	if _, statErr := os.Stat(filepath.Join(cacheDir, "escape.txt")); statErr == nil {
		t.Error("路径穿越文件被写出了缓存根")
	}
}

// cancellingTransport 在第二次对象 GET 时取消上下文，模拟 kubelet 超时/中断。
type cancellingTransport struct {
	base    http.RoundTripper
	cancel  context.CancelFunc
	mu      sync.Mutex
	objGETs int
	failAt  int
}

func (c *cancellingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Query().Get("list-type") == "" && strings.EqualFold(r.Method, http.MethodGet) {
		c.mu.Lock()
		c.objGETs++
		hit := c.objGETs == c.failAt
		c.mu.Unlock()
		if hit {
			c.cancel()
			return nil, context.Canceled
		}
	}
	return c.base.RoundTrip(r)
}

func TestSyncResumesAfterCancellation(t *testing.T) {
	srv, st := newTestS3(t)
	putObject(t, st, "llama/a.txt", "aaa")
	putObject(t, st, "llama/b.txt", "bbb")

	cacheDir := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := &Syncer{
		CacheDir:    cacheDir,
		Logger:      quietLogger(),
		Concurrency: 1, // 保证取消发生在固定的第二个对象上
		HTTPClient:  &http.Client{Transport: &cancellingTransport{base: http.DefaultTransport, cancel: cancel, failAt: 2}},
	}
	spec := testSpec(t, srv)
	if _, _, err := s.Sync(ctx, spec); err == nil {
		t.Fatal("取消应让 sync 失败")
	}

	// 重试：已完成的对象应从 manifest 跳过。
	_, stats, err := s.Sync(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Objects != 2 || stats.Skipped < 1 || stats.Downloaded < 1 {
		t.Fatalf("续传 stats = %+v", stats)
	}
}

func TestSyncRecoversFromCorruptManifest(t *testing.T) {
	srv, st := newTestS3(t)
	putObject(t, st, "llama/a.txt", "hello")

	s := &Syncer{CacheDir: t.TempDir(), Logger: quietLogger()}
	spec := testSpec(t, srv)
	_, _, err := s.Sync(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	metaDir := metaDirFor(s.CacheDir, spec)
	if err := os.WriteFile(filepath.Join(metaDir, manifestName), []byte("{not json"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, stats, err := s.Sync(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Downloaded != 1 {
		t.Fatalf("损坏 manifest 应触发重下: %+v", stats)
	}
	if _, err := os.Stat(filepath.Join(metaDir, manifestName+".bad")); err != nil {
		t.Errorf("损坏 manifest 未留证: %v", err)
	}
}

func TestSyncRejectsBadSpecWithoutNetwork(t *testing.T) {
	cases := map[string]VolumeSpec{
		"缺 endpoint":   {},
		"缺 bucket":     {Endpoint: "http://127.0.0.1:1"},
		"非法 bucket":    {Endpoint: "http://127.0.0.1:1", Bucket: "a/b", Credentials: Credentials{AccessKeyID: "a", SecretAccessKey: "b"}},
		"缺凭据":          {Endpoint: "http://127.0.0.1:1", Bucket: "b"},
		"非法 scheme":    {Endpoint: "ftp://127.0.0.1", Bucket: "b", Credentials: Credentials{AccessKeyID: "a", SecretAccessKey: "b"}},
		"endpoint 带路径": {Endpoint: "http://127.0.0.1/base", Bucket: "b", Credentials: Credentials{AccessKeyID: "a", SecretAccessKey: "b"}},
		"endpoint 带查询": {Endpoint: "http://127.0.0.1?x=1", Bucket: "b", Credentials: Credentials{AccessKeyID: "a", SecretAccessKey: "b"}},
	}
	s := &Syncer{CacheDir: t.TempDir(), Logger: quietLogger()}
	for name, spec := range cases {
		t.Run(name, func(t *testing.T) {
			if _, _, err := s.Sync(context.Background(), spec); err == nil {
				t.Fatal("应拒绝")
			} else if code, _ := statusOf(err); code != codeInvalidArgument {
				t.Fatalf("code = %d, err = %v", code, err)
			}
		})
	}
}

func TestSyncCacheLayoutIsPodReadable(t *testing.T) {
	srv, st := newTestS3(t)
	putObject(t, st, "llama/a.txt", "hello")
	putObject(t, st, "llama/nested/deep/b.bin", "world!")

	cacheDir := t.TempDir()
	s := &Syncer{CacheDir: cacheDir, Logger: quietLogger()}
	spec := testSpec(t, srv)
	dir, _, err := s.Sync(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}

	// 缓存卷必须能被非 root UID 的 Pod 遍历：目录 other 位需含 r+x。
	dirs := []string{dir, filepath.Join(dir, "nested"), filepath.Join(dir, "nested", "deep")}
	for _, p := range dirs {
		fi, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		if perm := fi.Mode().Perm(); perm&0o005 != 0o005 {
			t.Errorf("%s 权限 = %04o，other 缺少 r+x", p, perm)
		}
	}
	fi, err := os.Stat(filepath.Join(dir, "nested", "deep", "b.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if perm := fi.Mode().Perm(); perm&0o004 == 0 {
		t.Errorf("对象文件权限 = %04o，other 不可读", perm)
	}

	// 锁与 manifest 属于节点内部状态，不得出现在 Pod 的挂载视图里。
	for _, name := range []string{manifestName, lockName} {
		if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Errorf("卷目录内不应出现 %s（err=%v）", name, err)
		}
	}
	metaDir := metaDirFor(cacheDir, spec)
	for _, name := range []string{manifestName, lockName} {
		if _, err := os.Stat(filepath.Join(metaDir, name)); err != nil {
			t.Errorf("元数据目录缺少 %s: %v", name, err)
		}
	}
}

func TestSyncMigratesLegacyLayout(t *testing.T) {
	srv, st := newTestS3(t)
	putObject(t, st, "llama/a.txt", "hello")
	putObject(t, st, "llama/nested/b.bin", "world!")

	cacheDir := t.TempDir()
	s := &Syncer{CacheDir: cacheDir, Logger: quietLogger()}
	spec := testSpec(t, srv)
	dir, _, err := s.Sync(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}

	// 还原旧版布局：manifest 与 .lock 在卷目录内，目录 0750、文件受 umask 影响。
	metaDir := metaDirFor(cacheDir, spec)
	if err := os.Rename(filepath.Join(metaDir, manifestName), filepath.Join(dir, manifestName)); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(metaDir); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, lockName), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	nested := filepath.Join(dir, "nested")
	file := filepath.Join(nested, "b.bin")
	for p, mode := range map[string]os.FileMode{dir: 0o750, nested: 0o750, file: 0o600} {
		if err := os.Chmod(p, mode); err != nil {
			t.Fatal(err)
		}
	}

	_, stats, err := s.Sync(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Skipped != 2 || stats.Downloaded != 0 {
		t.Fatalf("manifest 应被迁移复用: %+v", stats)
	}
	if _, err := os.Stat(filepath.Join(dir, manifestName)); !os.IsNotExist(err) {
		t.Errorf("旧版 manifest 应被移出卷目录（err=%v）", err)
	}
	if _, err := os.Stat(filepath.Join(dir, lockName)); !os.IsNotExist(err) {
		t.Errorf("旧版 .lock 应被删除（err=%v）", err)
	}
	if _, err := os.Stat(filepath.Join(metaDir, manifestName)); err != nil {
		t.Errorf("manifest 未迁移到元数据目录: %v", err)
	}
	for p, want := range map[string]os.FileMode{dir: 0o755, nested: 0o755, file: 0o644} {
		fi, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		if perm := fi.Mode().Perm(); perm != want {
			t.Errorf("%s 权限 = %04o，期望 %04o", p, perm, want)
		}
	}
}

func TestMkdirAllReadable(t *testing.T) {
	base := t.TempDir()
	deep := filepath.Join(base, "a", "b")
	if err := os.MkdirAll(deep, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := mkdirAllReadable(base, deep); err != nil {
		t.Fatal(err)
	}
	// 已存在目录同样被修正为 0755，避免历史缓存或 umask 留下不可遍历目录。
	for _, p := range []string{filepath.Join(base, "a"), deep} {
		fi, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		if perm := fi.Mode().Perm(); perm != 0o755 {
			t.Errorf("%s 权限 = %04o，期望 0755", p, perm)
		}
	}

	if err := mkdirAllReadable(base, filepath.Join(base, "..", "escape")); err == nil {
		t.Fatal("应拒绝卷根之外的路径")
	}
}

// parallelProbe 统计并发对象 GET 数，并阻塞到达到预期并发度或超时。
type parallelProbe struct {
	base    http.RoundTripper
	limit   int
	release chan struct{}
	once    sync.Once
	mu      sync.Mutex
	cur     int
	max     int
}

func (p *parallelProbe) RoundTrip(r *http.Request) (*http.Response, error) {
	if !strings.EqualFold(r.Method, http.MethodGet) || r.URL.Query().Get("list-type") != "" {
		return p.base.RoundTrip(r)
	}
	p.mu.Lock()
	p.cur++
	if p.cur > p.max {
		p.max = p.cur
	}
	if p.cur >= p.limit {
		p.once.Do(func() { close(p.release) })
	}
	p.mu.Unlock()
	select {
	case <-p.release:
	case <-time.After(2 * time.Second):
	}
	p.mu.Lock()
	p.cur--
	p.mu.Unlock()
	return p.base.RoundTrip(r)
}

func (p *parallelProbe) peak() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.max
}

func TestSyncDownloadsConcurrently(t *testing.T) {
	srv, st := newTestS3(t)
	const objects = 16
	for i := 0; i < objects; i++ {
		putObject(t, st, "llama/"+strconv.Itoa(i)+".bin", strings.Repeat("x", i+1))
	}
	probe := &parallelProbe{base: http.DefaultTransport, limit: defaultSyncConcurrency, release: make(chan struct{})}
	s := &Syncer{CacheDir: t.TempDir(), Logger: quietLogger(), HTTPClient: &http.Client{Transport: probe}}

	dir, stats, err := s.Sync(context.Background(), testSpec(t, srv))
	if err != nil {
		t.Fatal(err)
	}
	if stats.Downloaded != objects {
		t.Fatalf("stats = %+v", stats)
	}
	// 并发下载必须真的重叠，且不超过上限。
	if got := probe.peak(); got < 2 || got > defaultSyncConcurrency {
		t.Fatalf("峰值并发 = %d，期望 [2,%d]", got, defaultSyncConcurrency)
	}
	for i := 0; i < objects; i++ {
		p := filepath.Join(dir, strconv.Itoa(i)+".bin")
		if got := readFile(t, p); got != strings.Repeat("x", i+1) {
			t.Errorf("%s 内容长度 = %d", p, len(got))
		}
	}
}

func TestSyncPrunesObjectsRemovedUpstream(t *testing.T) {
	srv, st := newTestS3(t)
	putObject(t, st, "llama/keep.txt", "keep")
	putObject(t, st, "llama/gone/deep.bin", "gone")

	s := &Syncer{CacheDir: t.TempDir(), Logger: quietLogger()}
	spec := testSpec(t, srv)
	dir, _, err := s.Sync(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.DeleteObject("models", "llama/gone/deep.bin"); err != nil {
		t.Fatal(err)
	}

	_, stats, err := s.Sync(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Objects != 1 || stats.Skipped != 1 || stats.Downloaded != 0 {
		t.Fatalf("stats = %+v", stats)
	}
	if _, err := os.Stat(filepath.Join(dir, "gone")); !os.IsNotExist(err) {
		t.Errorf("已删除对象的文件或空目录仍在: err=%v", err)
	}
	man := s.loadManifest(metaDirFor(s.CacheDir, spec))
	if _, ok := man.Objects["gone/deep.bin"]; ok {
		t.Error("manifest 仍保留已删除对象")
	}
	if _, ok := man.Objects["keep.txt"]; !ok {
		t.Error("manifest 丢失仍存在的对象")
	}
}

func TestRelativeKey(t *testing.T) {
	cases := []struct {
		key, prefix, want string
		ok                bool
	}{
		{"llama/a/b", "llama/", "a/b", true},
		{"llama/a", "llama", "a", true},
		{"llama/a", "llama/", "a", true},
		{"other/a", "llama/", "", false},
		{"llama/", "llama/", "", false},
		{"llama/../x", "llama/", "", false},
		{"llama//x", "llama/", "", false},
		{"llama/a/./b", "llama/", "", false},
	}
	for _, c := range cases {
		got, err := relativeKey(c.key, c.prefix)
		if c.ok {
			if err != nil || got != c.want {
				t.Errorf("relativeKey(%q,%q) = %q,%v; want %q", c.key, c.prefix, got, err, c.want)
			}
		} else if err == nil {
			t.Errorf("relativeKey(%q,%q) 应报错，得到 %q", c.key, c.prefix, got)
		}
	}
}

func TestCacheKeyDistinguishesCredentials(t *testing.T) {
	base := VolumeSpec{Endpoint: "http://s3", Bucket: "b", Prefix: "p/", Credentials: Credentials{AccessKeyID: "AK1"}}
	same := base
	otherCred := base
	otherCred.Credentials.AccessKeyID = "AK2"
	otherPrefix := base
	otherPrefix.Prefix = "q/"
	if base.cacheKey() != same.cacheKey() {
		t.Error("相同描述应共享缓存")
	}
	if base.cacheKey() == otherCred.cacheKey() || base.cacheKey() == otherPrefix.cacheKey() {
		t.Error("凭据或前缀不同不应共享缓存")
	}
	if len(base.cacheKey()) != 16 {
		t.Errorf("cacheKey 长度 = %d", len(base.cacheKey()))
	}
}
