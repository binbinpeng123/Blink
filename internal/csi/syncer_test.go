package csi

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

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
	if _, err := os.Stat(filepath.Join(dir, manifestName)); err != nil {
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
		CacheDir:   cacheDir,
		Logger:     quietLogger(),
		HTTPClient: &http.Client{Transport: &cancellingTransport{base: http.DefaultTransport, cancel: cancel, failAt: 2}},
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
	dir, _, err := s.Sync(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, manifestName), []byte("{not json"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, stats, err := s.Sync(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Downloaded != 1 {
		t.Fatalf("损坏 manifest 应触发重下: %+v", stats)
	}
	if _, err := os.Stat(filepath.Join(dir, manifestName+".bad")); err != nil {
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
