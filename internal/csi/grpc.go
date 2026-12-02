package csi

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// gRPC 状态码（https://github.com/grpc/grpc/blob/master/doc/statuscodes.md）。
const (
	codeOK                 = 0
	codeInvalidArgument    = 3
	codeDeadlineExceeded   = 4
	codeNotFound           = 5
	codePermissionDenied   = 7
	codeResourceExhausted  = 8
	codeFailedPrecondition = 9
	codeInternal           = 13
	codeUnavailable        = 14
	codeUnimplemented      = 12
)

// statusError 携带 gRPC 状态码，由 ServeHTTP 写入 trailer。
type statusError struct {
	Code int
	Msg  string
}

func (e *statusError) Error() string { return e.Msg }

func statusf(code int, format string, args ...any) error {
	return &statusError{Code: code, Msg: fmt.Sprintf(format, args...)}
}

// statusOf 把任意错误映射为 gRPC 状态码。业务错误应显式带 statusError；
// 上下文取消与未知错误在此兜底。
func statusOf(err error) (int, string) {
	if err == nil {
		return codeOK, ""
	}
	var se *statusError
	if errors.As(err, &se) {
		return se.Code, se.Msg
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return codeDeadlineExceeded, err.Error()
	case errors.Is(err, context.Canceled):
		return codeDeadlineExceeded, err.Error()
	default:
		return codeInternal, err.Error()
	}
}

type methodFunc func(ctx context.Context, req []byte) ([]byte, error)

// Service 是按完整路径注册的一元 gRPC 服务。
type Service struct {
	methods map[string]methodFunc
}

func NewService() *Service {
	return &Service{methods: make(map[string]methodFunc)}
}

// Handle 注册一个方法；path 形如 /csi.v1.Node/NodePublishVolume。
func (s *Service) Handle(path string, fn methodFunc) {
	s.methods[path] = fn
}

const maxRequestBody = 4 << 20 // 一元 CSI 请求不会超过该规模

// ServeHTTP 实现 h2c gRPC 的一元调用。
func (s *Service) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.ProtoMajor != 2 {
		http.Error(w, "csi: 需要 HTTP/2", http.StatusHTTPVersionNotSupported)
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "csi: 需要 POST", http.StatusMethodNotAllowed)
		return
	}
	if !strings.HasPrefix(r.Header.Get("Content-Type"), "application/grpc") {
		http.Error(w, "csi: 需要 application/grpc", http.StatusUnsupportedMediaType)
		return
	}

	ctx := r.Context()
	if d, ok := parseGRPCTimeout(r.Header.Get("grpc-timeout")); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, d)
		defer cancel()
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBody+1))
	if err != nil {
		writeStatus(w, codeInvalidArgument, "读取请求失败: "+err.Error())
		return
	}
	if len(body) > maxRequestBody {
		writeStatus(w, codeResourceExhausted, "请求过大")
		return
	}
	req, err := unpackFrame(body)
	if err != nil {
		writeStatus(w, codeInvalidArgument, err.Error())
		return
	}

	fn, ok := s.methods[r.URL.Path]
	if !ok {
		writeStatus(w, codeUnimplemented, "未实现的方法: "+r.URL.Path)
		return
	}

	resp, err := callMethod(ctx, fn, req)
	if err != nil {
		code, msg := statusOf(err)
		writeStatus(w, code, msg)
		return
	}
	writeMessage(w, resp)
}

func callMethod(ctx context.Context, fn methodFunc, req []byte) (resp []byte, err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = statusf(codeInternal, "内部错误: %v", rec)
		}
	}()
	return fn(ctx, req)
}

// unpackFrame 解析 gRPC 长度前缀帧，返回一元消息体。
func unpackFrame(b []byte) ([]byte, error) {
	if len(b) == 0 {
		return nil, statusf(codeInvalidArgument, "缺少 gRPC 帧")
	}
	if len(b) < 5 {
		return nil, statusf(codeInvalidArgument, "帧头不完整")
	}
	if b[0] != 0 {
		return nil, statusf(codeInvalidArgument, "不支持压缩的 gRPC 帧")
	}
	n := binary.BigEndian.Uint32(b[1:5])
	if uint64(n) > uint64(len(b)-5) {
		return nil, statusf(codeInvalidArgument, "帧长度超出请求体")
	}
	return b[5 : 5+n], nil
}

func packFrame(msg []byte) []byte {
	out := make([]byte, 5+len(msg))
	binary.BigEndian.PutUint32(out[1:5], uint32(len(msg)))
	copy(out[5:], msg)
	return out
}

// writeMessage 写入成功响应：一个未压缩帧 + OK trailer。
func writeMessage(w http.ResponseWriter, msg []byte) {
	h := w.Header()
	h.Set("Content-Type", "application/grpc")
	h.Set("Trailer", "Grpc-Status, Grpc-Message")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(packFrame(msg))
	h.Set("Grpc-Status", strconv.Itoa(codeOK))
	_ = http.NewResponseController(w).Flush()
}

// writeStatus 写入 Trailers-Only 错误响应。
func writeStatus(w http.ResponseWriter, code int, msg string) {
	h := w.Header()
	h.Set("Content-Type", "application/grpc")
	h.Set("Grpc-Status", strconv.Itoa(code))
	if msg != "" {
		h.Set("Grpc-Message", percentEncode(msg))
	}
	w.WriteHeader(http.StatusOK)
}

// percentEncode 按 gRPC 规范编码 grpc-message：仅保留可打印 ASCII，
// 其余字节（含空格、非 ASCII）做 %XX。
func percentEncode(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 0x20 && c <= 0x7e && c != '%' {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

func percentDecode(s string) string {
	if out, err := url.PathUnescape(s); err == nil {
		return out
	}
	return s
}

// parseGRPCTimeout 解析 grpc-timeout 头（如 "120S"、"500m"）。
// 无效值返回 false，交由上层忽略 —— 与 grpc-go 的宽松处理一致。
func parseGRPCTimeout(v string) (time.Duration, bool) {
	if len(v) < 2 {
		return 0, false
	}
	unit := v[len(v)-1]
	n, err := strconv.ParseInt(v[:len(v)-1], 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	var mul time.Duration
	switch unit {
	case 'H':
		mul = time.Hour
	case 'M':
		mul = time.Minute
	case 'S':
		mul = time.Second
	case 'm':
		mul = time.Millisecond
	case 'u':
		mul = time.Microsecond
	case 'n':
		mul = time.Nanosecond
	default:
		return 0, false
	}
	if n > int64(24*time.Hour/mul) {
		n = int64(24 * time.Hour / mul)
	}
	return time.Duration(n) * mul, true
}

// ListenUnix 创建 Unix socket 监听。残留 socket 会先探测：
// 能连上说明驱动仍在运行，直接报错而不是抢占。
func ListenUnix(path string) (net.Listener, error) {
	if err := os.MkdirAll(dirOf(path), 0o750); err != nil {
		return nil, fmt.Errorf("创建 socket 目录: %w", err)
	}
	if _, err := os.Stat(path); err == nil {
		conn, dialErr := net.DialTimeout("unix", path, 200*time.Millisecond)
		if dialErr == nil {
			_ = conn.Close()
			return nil, fmt.Errorf("socket 已被占用: %s", path)
		}
		if err := os.Remove(path); err != nil {
			return nil, fmt.Errorf("清理残留 socket: %w", err)
		}
	}
	ln, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	return ln, nil
}

func dirOf(path string) string {
	if i := strings.LastIndexByte(path, '/'); i > 0 {
		return path[:i]
	}
	return "."
}

// NewHTTPServer 返回只接受 h2c（明文 HTTP/2）的服务器。
func NewHTTPServer(handler http.Handler) *http.Server {
	var p http.Protocols
	p.SetUnencryptedHTTP2(true)
	return &http.Server{
		Handler:           handler,
		Protocols:         &p,
		ReadHeaderTimeout: 10 * time.Second,
	}
}

// UnixClient 返回通过指定 Unix socket 访问 h2c 的 HTTP 客户端。
func UnixClient(socket string) *http.Client {
	var p http.Protocols
	p.SetUnencryptedHTTP2(true)
	return &http.Client{
		Transport: &http.Transport{
			Protocols: &p,
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", socket)
			},
		},
	}
}

// Invoke 是测试与自检用的一元 gRPC 客户端。
func Invoke(ctx context.Context, c *http.Client, method string, req []byte) ([]byte, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://csi"+method, strings.NewReader(string(packFrame(req))))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/grpc")
	httpReq.Header.Set("TE", "trailers")

	resp, err := c.Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxRequestBody))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("csi: HTTP %d", resp.StatusCode)
	}
	codeStr := resp.Trailer.Get("Grpc-Status")
	msgStr := resp.Trailer.Get("Grpc-Message")
	if codeStr == "" {
		codeStr = resp.Header.Get("Grpc-Status")
		msgStr = resp.Header.Get("Grpc-Message")
	}
	code, _ := strconv.Atoi(codeStr)
	if code != codeOK {
		msg := percentDecode(msgStr)
		if msg == "" {
			msg = "gRPC 状态码 " + codeStr
		}
		return nil, &statusError{Code: code, Msg: msg}
	}
	if len(body) == 0 {
		return nil, nil
	}
	return unpackFrame(body)
}
