package csi

// 本文件只声明驱动实际读写的 CSI / 注册服务消息。
// 字段号来自 container-storage-interface/spec 与 kubelet 的
// pkg/apis/pluginregistration/v1/api.proto；golden 测试用 protoc 生成的
// 字节序锁定字段号，避免手写漂移。

type nodePublishVolumeRequest struct {
	VolumeID         string
	PublishContext   map[string]string
	StagingTarget    string
	TargetPath       string
	VolumeCapability *volumeCapability
	Readonly         bool
	Secrets          map[string]string
	VolumeContext    map[string]string
}

type volumeCapability struct {
	Block bool
	Mount *mountCapability
}

type mountCapability struct {
	FsType     string
	MountFlags []string
}

type nodeUnpublishVolumeRequest struct {
	VolumeID   string
	TargetPath string
}

type nodeGetVolumeStatsRequest struct {
	VolumeID   string
	VolumePath string
}

type pluginInfo struct {
	Type              string
	Name              string
	Endpoint          string
	SupportedVersions []string
}

type registrationStatus struct {
	PluginRegistered bool
	Error            string
}

func decodeNodePublishVolumeRequest(b []byte) (*nodePublishVolumeRequest, error) {
	req := &nodePublishVolumeRequest{}
	err := decodeFields(b, func(f field) error {
		var err error
		switch f.num {
		case 1:
			req.VolumeID = f.getString()
		case 2:
			req.PublishContext, err = mergeStringMap(req.PublishContext, f.raw)
		case 3:
			req.StagingTarget = f.getString()
		case 4:
			req.TargetPath = f.getString()
		case 5:
			req.VolumeCapability, err = decodeVolumeCapability(f.raw)
		case 6:
			req.Readonly = f.val != 0
		case 7:
			req.Secrets, err = mergeStringMap(req.Secrets, f.raw)
		case 8:
			req.VolumeContext, err = mergeStringMap(req.VolumeContext, f.raw)
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return req, nil
}

func decodeVolumeCapability(b []byte) (*volumeCapability, error) {
	vc := &volumeCapability{}
	err := decodeFields(b, func(f field) error {
		switch f.num {
		case 1:
			vc.Block = true
		case 2:
			m, err := decodeMountCapability(f.raw)
			if err != nil {
				return err
			}
			vc.Mount = m
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return vc, nil
}

func decodeMountCapability(b []byte) (*mountCapability, error) {
	m := &mountCapability{}
	err := decodeFields(b, func(f field) error {
		switch f.num {
		case 1:
			m.FsType = f.getString()
		case 2:
			m.MountFlags = append(m.MountFlags, f.getString())
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return m, nil
}

func decodeNodeUnpublishVolumeRequest(b []byte) (*nodeUnpublishVolumeRequest, error) {
	req := &nodeUnpublishVolumeRequest{}
	err := decodeFields(b, func(f field) error {
		switch f.num {
		case 1:
			req.VolumeID = f.getString()
		case 2:
			req.TargetPath = f.getString()
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return req, nil
}

func decodeNodeGetVolumeStatsRequest(b []byte) (*nodeGetVolumeStatsRequest, error) {
	req := &nodeGetVolumeStatsRequest{}
	err := decodeFields(b, func(f field) error {
		switch f.num {
		case 1:
			req.VolumeID = f.getString()
		case 2:
			req.VolumePath = f.getString()
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return req, nil
}

func decodePluginInfo(b []byte) (*pluginInfo, error) {
	info := &pluginInfo{}
	err := decodeFields(b, func(f field) error {
		switch f.num {
		case 1:
			info.Type = f.getString()
		case 2:
			info.Name = f.getString()
		case 3:
			info.Endpoint = f.getString()
		case 4:
			info.SupportedVersions = append(info.SupportedVersions, f.getString())
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return info, nil
}

func decodeRegistrationStatus(b []byte) (*registrationStatus, error) {
	st := &registrationStatus{}
	err := decodeFields(b, func(f field) error {
		switch f.num {
		case 1:
			st.PluginRegistered = f.val != 0
		case 2:
			st.Error = f.getString()
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return st, nil
}

// --- 响应编码 ---

func encodeGetPluginInfoResponse(name, version string) []byte {
	return bytesMessage(func(e *encoder) {
		e.stringField(1, name)
		e.stringField(2, version)
	})
}

func encodeNodeGetInfoResponse(nodeID string) []byte {
	return bytesMessage(func(e *encoder) {
		e.stringField(1, nodeID)
	})
}

func encodeNodeGetCapabilitiesResponse(types ...int) []byte {
	return bytesMessage(func(e *encoder) {
		for _, typ := range types {
			rpc := bytesMessage(func(inner *encoder) {
				inner.varintField(1, uint64(typ))
			})
			cap := bytesMessage(func(inner *encoder) {
				inner.messageField(1, rpc)
			})
			e.messageField(1, cap)
		}
	})
}

// volumeUsageUnitBytes 对应 VolumeUsage.Unit 的 BYTES。
const volumeUsageUnitBytes = 1

func encodeNodeGetVolumeStatsResponse(total, used, available uint64) []byte {
	usage := bytesMessage(func(e *encoder) {
		e.varintField(1, available)
		e.varintField(2, total)
		e.varintField(3, used)
		e.varintField(4, volumeUsageUnitBytes)
	})
	return bytesMessage(func(e *encoder) {
		e.messageField(1, usage)
	})
}

func encodePluginInfoResponse(info *pluginInfo) []byte {
	return bytesMessage(func(e *encoder) {
		e.stringField(1, info.Type)
		e.stringField(2, info.Name)
		e.stringField(3, info.Endpoint)
		for _, v := range info.SupportedVersions {
			e.stringField(4, v)
		}
	})
}
