package csi

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/binbinpeng123/Blink/internal/buildinfo"
)

// DriverName 是 CSI 驱动名，与 CSIDriver 对象和注册套接字路径一致。
const DriverName = "csi.blink.io"

const defaultRegion = "us-east-1"

// Options 是驱动运行参数。
type Options struct {
	NodeID     string
	CacheDir   string
	Logger     *slog.Logger
	Mounter    Mounter
	HTTPClient *http.Client
	Now        func() time.Time
	// Endpoint 是 CSI socket 的 unix:// URL，注册服务原样返回给 kubelet。
	Endpoint string
	// EnvCredentials 是 secrets 缺失时的兜底凭据；两者必须同时提供。
	EnvCredentials Credentials
}

// Server 提供 CSI Identity/Node 服务与 plugins_registry 注册服务。
type Server struct {
	opts   Options
	syncer *Syncer
	csi    *Service
	reg    *Service
	log    *slog.Logger
}

func NewServer(opts Options) *Server {
	if opts.Mounter == nil {
		opts.Mounter = NewPlatformMounter()
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	s := &Server{
		opts: opts,
		log:  opts.Logger,
		syncer: &Syncer{
			CacheDir:   opts.CacheDir,
			HTTPClient: opts.HTTPClient,
			Logger:     opts.Logger,
			Now:        opts.Now,
		},
	}
	s.csi = NewService()
	s.csi.Handle("/csi.v1.Identity/GetPluginInfo", s.getPluginInfo)
	s.csi.Handle("/csi.v1.Identity/GetPluginCapabilities", emptyResponse)
	s.csi.Handle("/csi.v1.Identity/Probe", emptyResponse)
	s.csi.Handle("/csi.v1.Node/NodeGetInfo", s.nodeGetInfo)
	s.csi.Handle("/csi.v1.Node/NodeGetCapabilities", s.nodeGetCapabilities)
	s.csi.Handle("/csi.v1.Node/NodePublishVolume", s.nodePublishVolume)
	s.csi.Handle("/csi.v1.Node/NodeUnpublishVolume", s.nodeUnpublishVolume)
	s.csi.Handle("/csi.v1.Node/NodeGetVolumeStats", s.nodeGetVolumeStats)

	s.reg = NewService()
	s.reg.Handle("/pluginregistration.v1.Registration/GetInfo", s.registrationGetInfo)
	s.reg.Handle("/pluginregistration.v1.Registration/NotifyRegistrationStatus", s.registrationNotify)
	return s
}

// Handler 返回 CSI socket 的 HTTP handler（h2c gRPC）。
func (s *Server) Handler() http.Handler { return s.csi }

// RegistrationHandler 返回 plugins_registry socket 的 HTTP handler。
func (s *Server) RegistrationHandler() http.Handler { return s.reg }

func emptyResponse(context.Context, []byte) ([]byte, error) { return nil, nil }

func (s *Server) getPluginInfo(context.Context, []byte) ([]byte, error) {
	return encodeGetPluginInfoResponse(DriverName, buildinfo.Version), nil
}

func (s *Server) nodeGetInfo(context.Context, []byte) ([]byte, error) {
	if s.opts.NodeID == "" {
		return nil, statusf(codeInternal, "未配置 node_id")
	}
	return encodeNodeGetInfoResponse(s.opts.NodeID), nil
}

func (s *Server) nodeGetCapabilities(context.Context, []byte) ([]byte, error) {
	// 只声明 GET_VOLUME_STATS；不声明 STAGE_UNSTAGE，kubelet 会直接调用 NodePublishVolume。
	return encodeNodeGetCapabilitiesResponse(2), nil
}

func (s *Server) nodePublishVolume(ctx context.Context, body []byte) ([]byte, error) {
	req, err := decodeNodePublishVolumeRequest(body)
	if err != nil {
		return nil, statusf(codeInvalidArgument, "解析 NodePublishVolumeRequest 失败: %v", err)
	}
	if req.VolumeID == "" {
		return nil, statusf(codeInvalidArgument, "volume_id 不能为空")
	}
	if err := validateTarget(req.TargetPath); err != nil {
		return nil, err
	}
	if req.VolumeCapability == nil || req.VolumeCapability.Mount == nil {
		return nil, statusf(codeInvalidArgument, "只支持 mount 卷能力，且必须提供")
	}
	if req.VolumeCapability.Block {
		return nil, statusf(codeInvalidArgument, "不支持 block 卷")
	}
	if !req.Readonly {
		return nil, statusf(codeFailedPrecondition, "Blink CSI 卷只读，Pod 必须设置 readOnly: true")
	}

	spec, err := s.volumeSpec(req.VolumeContext, req.Secrets)
	if err != nil {
		return nil, err
	}
	dir, stats, err := s.syncer.Sync(ctx, spec)
	if err != nil {
		s.log.Error("csi_sync_failed",
			slog.String("volume_id", req.VolumeID),
			slog.String("bucket", spec.Bucket),
			slog.String("prefix", spec.Prefix),
			slog.String("error", err.Error()),
		)
		return nil, err
	}
	if err := s.opts.Mounter.Mount(dir, req.TargetPath); err != nil {
		return nil, err
	}
	s.log.Info("csi_volume_published",
		slog.String("volume_id", req.VolumeID),
		slog.String("bucket", spec.Bucket),
		slog.String("prefix", spec.Prefix),
		slog.String("target", req.TargetPath),
		slog.Int("objects", stats.Objects),
		slog.Int("downloaded", stats.Downloaded),
		slog.Int("skipped", stats.Skipped),
	)
	return nil, nil
}

func (s *Server) nodeUnpublishVolume(_ context.Context, body []byte) ([]byte, error) {
	req, err := decodeNodeUnpublishVolumeRequest(body)
	if err != nil {
		return nil, statusf(codeInvalidArgument, "解析 NodeUnpublishVolumeRequest 失败: %v", err)
	}
	if err := validateTarget(req.TargetPath); err != nil {
		return nil, err
	}
	if err := s.opts.Mounter.Unmount(req.TargetPath); err != nil {
		return nil, err
	}
	if err := os.Remove(req.TargetPath); err != nil && !os.IsNotExist(err) {
		return nil, statusf(codeInternal, "删除挂载点失败: %v", err)
	}
	s.log.Info("csi_volume_unpublished",
		slog.String("volume_id", req.VolumeID),
		slog.String("target", req.TargetPath),
	)
	return nil, nil
}

func (s *Server) nodeGetVolumeStats(_ context.Context, body []byte) ([]byte, error) {
	req, err := decodeNodeGetVolumeStatsRequest(body)
	if err != nil {
		return nil, statusf(codeInvalidArgument, "解析 NodeGetVolumeStatsRequest 失败: %v", err)
	}
	if req.VolumePath == "" {
		return nil, statusf(codeInvalidArgument, "volume_path 不能为空")
	}
	total, used, available, err := s.opts.Mounter.Stats(req.VolumePath)
	if err != nil {
		return nil, err
	}
	return encodeNodeGetVolumeStatsResponse(total, used, available), nil
}

// volumeSpec 合并 volumeContext 与 secrets，并应用环境变量兜底。
func (s *Server) volumeSpec(volumeContext, secrets map[string]string) (VolumeSpec, error) {
	spec := VolumeSpec{
		Endpoint: volumeContext["endpoint"],
		Bucket:   volumeContext["bucket"],
		Prefix:   volumeContext["prefix"],
		Region:   volumeContext["region"],
	}
	if spec.Region == "" {
		spec.Region = defaultRegion
	}
	spec.Credentials = Credentials{
		AccessKeyID:     secrets["accessKeyID"],
		SecretAccessKey: secrets["secretAccessKey"],
	}
	if spec.Credentials.AccessKeyID == "" {
		spec.Credentials.AccessKeyID = s.opts.EnvCredentials.AccessKeyID
	}
	if spec.Credentials.SecretAccessKey == "" {
		spec.Credentials.SecretAccessKey = s.opts.EnvCredentials.SecretAccessKey
	}
	return spec, spec.validate()
}

func (s *Server) registrationGetInfo(context.Context, []byte) ([]byte, error) {
	return encodePluginInfoResponse(&pluginInfo{
		Type:              "csi",
		Name:              DriverName,
		Endpoint:          s.opts.Endpoint,
		SupportedVersions: []string{"1.0.0"},
	}), nil
}

func (s *Server) registrationNotify(_ context.Context, body []byte) ([]byte, error) {
	st, err := decodeRegistrationStatus(body)
	if err != nil {
		return nil, statusf(codeInvalidArgument, "解析 RegistrationStatus 失败: %v", err)
	}
	if !st.PluginRegistered {
		s.log.Error("csi_registration_failed", slog.String("error", st.Error))
	} else {
		s.log.Info("csi_registered", slog.String("name", DriverName))
	}
	return nil, nil
}
