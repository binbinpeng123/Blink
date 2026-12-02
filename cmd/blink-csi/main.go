// Command blink-csi 是 Blink 的 CSI 节点驱动入口。
//
// 它在节点上监听两个 Unix socket：
//   - CSI socket（默认 /var/lib/kubelet/plugins/csi.blink.io/csi.sock）
//   - plugins_registry 注册 socket（由 kubelet 自动发现）
//
// 卷数据来自 S3 前缀的只读本地缓存，不提供写回。
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/binbinpeng123/Blink/internal/buildinfo"
	"github.com/binbinpeng123/Blink/internal/csi"
	"github.com/binbinpeng123/Blink/internal/logx"
)

const shutdownTimeout = 10 * time.Second

func main() {
	if err := run(os.Args[1:], os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "blink-csi: 启动失败: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string, stderr io.Writer) error {
	fs := flag.NewFlagSet("blink-csi", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		endpoint  = fs.String("endpoint", "unix:///var/lib/kubelet/plugins/"+csi.DriverName+"/csi.sock", "CSI Unix socket（unix:// 路径）")
		regDir    = fs.String("registration-dir", "/var/lib/kubelet/plugins_registry", "kubelet plugins_registry 目录")
		nodeID    = fs.String("node-id", "", "节点 ID，默认取 $BLINK_CSI_NODE_ID 或主机名")
		cacheDir  = fs.String("cache-dir", "/var/lib/blink-csi/cache", "本地缓存根目录")
		accessKey = fs.String("access-key", "", "兜底 S3 Access Key（优先使用卷 secrets）")
		secretKey = fs.String("secret-key", "", "兜底 S3 Secret Key（优先使用卷 secrets）")
		logLevel  = fs.String("log-level", "info", "日志级别：debug/info/warn/error")
	)
	fs.Usage = func() {
		fmt.Fprintf(stderr, "用法: blink-csi [选项]\n\n")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return err
	}

	socketPath, normalizedEndpoint, err := parseUnixEndpoint(*endpoint)
	if err != nil {
		return err
	}
	id := *nodeID
	if id == "" {
		id = os.Getenv("BLINK_CSI_NODE_ID")
	}
	if id == "" {
		host, err := os.Hostname()
		if err != nil || host == "" {
			return fmt.Errorf("无法确定 node-id，请设置 --node-id 或 BLINK_CSI_NODE_ID")
		}
		id = host
	}
	if *cacheDir == "" {
		return fmt.Errorf("--cache-dir 不能为空")
	}

	logger := logx.New(*logLevel, stderr)
	logger.Info("blink_csi_starting",
		slog.String("version", buildinfo.Version),
		slog.String("commit", buildinfo.Commit),
		slog.String("node_id", id),
		slog.String("endpoint", normalizedEndpoint),
		slog.String("cache_dir", *cacheDir),
	)

	server := csi.NewServer(csi.Options{
		NodeID:   id,
		CacheDir: *cacheDir,
		Logger:   logger,
		Endpoint: normalizedEndpoint,
		Mounter:  csi.NewPlatformMounter(),
		EnvCredentials: csi.Credentials{
			AccessKeyID:     firstNonEmpty(*accessKey, os.Getenv("BLINK_CSI_ACCESS_KEY")),
			SecretAccessKey: firstNonEmpty(*secretKey, os.Getenv("BLINK_CSI_SECRET_KEY")),
		},
	})

	csiSrv := csi.NewHTTPServer(server.Handler())
	regSrv := csi.NewHTTPServer(server.RegistrationHandler())
	regSocket := filepath.Join(*regDir, csi.DriverName+"-reg.sock")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	csiLn, err := csi.ListenUnix(socketPath)
	if err != nil {
		return fmt.Errorf("监听 CSI socket: %w", err)
	}
	regLn, err := csi.ListenUnix(regSocket)
	if err != nil {
		_ = csiLn.Close()
		return fmt.Errorf("监听注册 socket: %w", err)
	}

	errCh := make(chan error, 2)
	go serve(csiSrv, csiLn, errCh)
	go serve(regSrv, regLn, errCh)
	logger.Info("blink_csi_serving",
		slog.String("csi_socket", socketPath),
		slog.String("registration_socket", regSocket),
	)

	select {
	case <-ctx.Done():
		logger.Info("blink_csi_stopping")
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
			shutdown(csiSrv, regSrv)
			return err
		}
	}

	shutdown(csiSrv, regSrv)
	return nil
}

func serve(srv *http.Server, ln net.Listener, errCh chan<- error) {
	errCh <- srv.Serve(ln)
}

func shutdown(servers ...*http.Server) {
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	for _, srv := range servers {
		_ = srv.Shutdown(ctx)
	}
}

// parseUnixEndpoint 把 --endpoint 规范为 unix:// URL，并返回 socket 文件路径。
func parseUnixEndpoint(v string) (path, normalized string, err error) {
	const prefix = "unix://"
	switch {
	case strings.HasPrefix(v, prefix):
		path = strings.TrimPrefix(v, prefix)
	case strings.HasPrefix(v, "/"):
		path = v
	default:
		return "", "", fmt.Errorf("--endpoint 只支持 unix:// 绝对路径或绝对路径: %q", v)
	}
	if !filepath.IsAbs(path) {
		return "", "", fmt.Errorf("--endpoint 必须是绝对路径: %q", v)
	}
	if filepath.Clean(path) != path {
		return "", "", fmt.Errorf("--endpoint 不是规范路径: %q", v)
	}
	return path, prefix + path, nil
}

func firstNonEmpty(v ...string) string {
	for _, s := range v {
		if s != "" {
			return s
		}
	}
	return ""
}
