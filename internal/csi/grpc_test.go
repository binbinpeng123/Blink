package csi

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func startGRPCHandler(t *testing.T, h http.Handler) (string, *http.Client) {
	t.Helper()
	socket := shortSocketPath(t)
	httpSrv := NewHTTPServer(h)
	ln, err := ListenUnix(socket)
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = httpSrv.Serve(ln) }()
	t.Cleanup(func() { _ = httpSrv.Close() })
	return socket, UnixClient(socket)
}

// shortSocketPath 避免 unix socket 路径超过平台上限（darwin 104 字节）。
func shortSocketPath(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "blinkcsi")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return filepath.Join(dir, "csi.sock")
}

func startTestGRPC(t *testing.T, srv *Server) (string, *http.Client) {
	return startGRPCHandler(t, srv.Handler())
}

func testServer(t *testing.T, cacheDir string) *Server {
	t.Helper()
	return NewServer(Options{
		NodeID:   "edge-node-1",
		CacheDir: cacheDir,
		Logger:   quietLogger(),
		Mounter:  &fakeMounter{},
		Endpoint: "unix:///var/lib/kubelet/plugins/" + DriverName + "/csi.sock",
	})
}

func requireStatus(t *testing.T, err error, want int) {
	t.Helper()
	var se *statusError
	if !errors.As(err, &se) {
		t.Fatalf("应返回 statusError，得到 %v", err)
	}
	if se.Code != want {
		t.Fatalf("code = %d, want %d (%v)", se.Code, want, err)
	}
}

func TestGRPCNodeGetInfoRoundTrip(t *testing.T) {
	socket, client := startTestGRPC(t, testServer(t, t.TempDir()))
	_ = socket
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := Invoke(ctx, client, "/csi.v1.Node/NodeGetInfo", nil)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(resp, mustHex(t, goldenNodeGetInfo)) {
		t.Fatalf("resp = %x", resp)
	}
}

func TestGRPCUnknownMethodUnimplemented(t *testing.T) {
	_, client := startTestGRPC(t, testServer(t, t.TempDir()))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := Invoke(ctx, client, "/csi.v1.Node/NodeDance", nil)
	requireStatus(t, err, codeUnimplemented)
}

func TestGRPCTrailersOnlyError(t *testing.T) {
	_, client := startTestGRPC(t, testServer(t, t.TempDir()))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// 空 NodePublishVolumeRequest：应返回 INVALID_ARGUMENT，且消息可解码。
	_, err := Invoke(ctx, client, "/csi.v1.Node/NodePublishVolume", nil)
	requireStatus(t, err, codeInvalidArgument)
	if !strings.Contains(err.Error(), "volume_id") {
		t.Errorf("错误消息未透传: %v", err)
	}
}

func TestListenUnixDetectsLiveSocket(t *testing.T) {
	socket := shortSocketPath(t)
	ln, err := ListenUnix(socket)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if _, err := ListenUnix(socket); err == nil {
		t.Fatal("已被监听的 socket 不应被抢占")
	}
}

func TestListenUnixCleansStaleSocket(t *testing.T) {
	socket := shortSocketPath(t)
	ln, err := ListenUnix(socket)
	if err != nil {
		t.Fatal(err)
	}
	_ = ln.Close() // 留下 socket 文件但无人监听
	ln2, err := ListenUnix(socket)
	if err != nil {
		t.Fatalf("应清理残留 socket: %v", err)
	}
	_ = ln2.Close()
}

func TestServeHTTPRejectsNonHTTP2(t *testing.T) {
	s := NewService()
	req := httptest.NewRequest(http.MethodPost, "/csi.v1.Node/NodeGetInfo", strings.NewReader(""))
	req.ProtoMajor, req.ProtoMinor = 1, 1
	req.Header.Set("Content-Type", "application/grpc")
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	if rec.Code != http.StatusHTTPVersionNotSupported {
		t.Fatalf("code = %d", rec.Code)
	}
}

func TestServeHTTPRequestValidation(t *testing.T) {
	s := NewService()
	s.Handle("/x", func(context.Context, []byte) ([]byte, error) { return nil, nil })
	cases := []struct {
		name   string
		method string
		ctype  string
		body   string
		want   int
	}{
		{"非 POST", http.MethodGet, "application/grpc", "", http.StatusMethodNotAllowed},
		{"非 grpc content-type", http.MethodPost, "application/json", "", http.StatusUnsupportedMediaType},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			req := httptest.NewRequest(c.method, "/x", strings.NewReader(c.body))
			req.ProtoMajor = 2
			req.Header.Set("Content-Type", c.ctype)
			rec := httptest.NewRecorder()
			s.ServeHTTP(rec, req)
			if rec.Code != c.want {
				t.Fatalf("code = %d, want %d", rec.Code, c.want)
			}
		})
	}
}

func TestUnpackFrame(t *testing.T) {
	msg := []byte("hello")
	frame := packFrame(msg)
	got, err := unpackFrame(frame)
	if err != nil || !bytes.Equal(got, msg) {
		t.Fatalf("got %q, %v", got, err)
	}
	cases := map[string][]byte{
		"空":    nil,
		"帧头短":  {0, 0, 0},
		"压缩帧":  {1, 0, 0, 0, 0},
		"长度超出": {0, 0, 0, 0, 9, 'a'},
	}
	for name, b := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := unpackFrame(b); err == nil {
				t.Fatal("应报错")
			}
		})
	}
}

func TestParseGRPCTimeout(t *testing.T) {
	cases := []struct {
		in   string
		want time.Duration
		ok   bool
	}{
		{"120S", 120 * time.Second, true},
		{"500m", 500 * time.Millisecond, true},
		{"3H", 3 * time.Hour, true},
		{"10u", 10 * time.Microsecond, true},
		{"999999999999H", 24 * time.Hour, true},
		{"", 0, false},
		{"S", 0, false},
		{"-1S", 0, false},
		{"1x", 0, false},
		{"abcS", 0, false},
	}
	for _, c := range cases {
		got, ok := parseGRPCTimeout(c.in)
		if ok != c.ok || got != c.want {
			t.Errorf("parseGRPCTimeout(%q) = %v,%v; want %v,%v", c.in, got, ok, c.want, c.ok)
		}
	}
}

func TestPercentEncode(t *testing.T) {
	in := "只读 % 卷\n"
	enc := percentEncode(in)
	if strings.ContainsAny(enc, "\n") {
		t.Fatalf("编码后残留换行: %q", enc)
	}
	if got := percentDecode(enc); got != in {
		t.Fatalf("round trip = %q", got)
	}
}

func TestWriteStatusSetsTrailersOnly(t *testing.T) {
	rec := httptest.NewRecorder()
	writeStatus(rec, codePermissionDenied, "无权限")
	res := rec.Result()
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	if res.StatusCode != http.StatusOK || len(body) != 0 {
		t.Fatalf("status = %d, body = %q", res.StatusCode, body)
	}
	if got := res.Header.Get("Grpc-Status"); got != "7" {
		t.Fatalf("Grpc-Status = %q", got)
	}
	if got := percentDecode(res.Header.Get("Grpc-Message")); got != "无权限" {
		t.Fatalf("Grpc-Message = %q", got)
	}
}
