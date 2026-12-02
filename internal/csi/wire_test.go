package csi

import (
	"bytes"
	"encoding/hex"
	"reflect"
	"testing"
)

// 以下十六进制由 protoc（libprotoc 25.1）按 CSI spec 编码生成，
// 用于锁定手写编解码的字段号与 wire 类型。
const (
	goldenNodePublish      = "0a05766f6c2d31223f2f7661722f6c69622f6b7562656c65742f706f64732f7569642f766f6c756d65732f6b756265726e657465732e696f7e6373692f6d6f64656c2f6d6f756e742a0c12060a04657874341a02080130013a170a0b6163636573734b657949441208414b4941544553543a1d0a0f7365637265744163636573734b6579120a746f702d73656372657442100a066275636b657412066d6f64656c7342100a0670726566697812066c6c616d612f"
	goldenNodePublishBlock = "0a05766f6c2d3122022f742a060a001a020805"
	goldenNodeGetInfo      = "0a0b656467652d6e6f64652d31"
	goldenNodeGetCaps      = "0a040a020802"
	goldenPluginInfo       = "0a03637369120c6373692e626c696e6b2e696f1a2e2f7661722f6c69622f6b7562656c65742f706c7567696e732f6373692e626c696e6b2e696f2f6373692e736f636b2205312e302e30"
)

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("fixture 不是合法十六进制: %v", err)
	}
	return b
}

func TestDecodeNodePublishVolumeRequestGolden(t *testing.T) {
	req, err := decodeNodePublishVolumeRequest(mustHex(t, goldenNodePublish))
	if err != nil {
		t.Fatal(err)
	}
	if req.VolumeID != "vol-1" {
		t.Errorf("volume_id = %q", req.VolumeID)
	}
	if req.TargetPath != "/var/lib/kubelet/pods/uid/volumes/kubernetes.io~csi/model/mount" {
		t.Errorf("target = %q", req.TargetPath)
	}
	if req.VolumeCapability == nil || req.VolumeCapability.Mount == nil {
		t.Fatalf("capability = %+v", req.VolumeCapability)
	}
	if req.VolumeCapability.Mount.FsType != "ext4" {
		t.Errorf("fs_type = %q", req.VolumeCapability.Mount.FsType)
	}
	if !req.Readonly {
		t.Error("readonly 应为 true")
	}
	wantSecrets := map[string]string{"accessKeyID": "AKIATEST", "secretAccessKey": "top-secret"}
	if !reflect.DeepEqual(req.Secrets, wantSecrets) {
		t.Errorf("secrets = %v", req.Secrets)
	}
	wantContext := map[string]string{"bucket": "models", "prefix": "llama/"}
	if !reflect.DeepEqual(req.VolumeContext, wantContext) {
		t.Errorf("volume_context = %v", req.VolumeContext)
	}
}

func TestDecodeNodePublishBlockGolden(t *testing.T) {
	req, err := decodeNodePublishVolumeRequest(mustHex(t, goldenNodePublishBlock))
	if err != nil {
		t.Fatal(err)
	}
	if req.VolumeCapability == nil || !req.VolumeCapability.Block {
		t.Fatalf("应识别为 block 卷: %+v", req.VolumeCapability)
	}
	if req.Readonly {
		t.Error("fixture 的 readonly 是 false")
	}
}

func TestDecodeSkipsUnknownFields(t *testing.T) {
	// 在合法消息末尾追加 field 99 / wire 2 与 field 100 / wire 0。
	extra := append([]byte{}, mustHex(t, goldenNodeGetInfo)...)
	extra = append(extra, 0xda, 0x06, 0x02, 'x', 'y') // 99<<3|2 = 794 = 0x31a -> varint da 06
	extra = append(extra, 0xa0, 0x06, 0x07)           // 100<<3|0 = 800 -> varint a0 06
	if _, err := decodePluginInfo(extra); err != nil {
		t.Fatalf("未知字段应被跳过: %v", err)
	}
}

func TestEncodeNodeGetInfoMatchesProtoc(t *testing.T) {
	got := encodeNodeGetInfoResponse("edge-node-1")
	if !bytes.Equal(got, mustHex(t, goldenNodeGetInfo)) {
		t.Fatalf("got %x", got)
	}
}

func TestEncodeNodeGetCapabilitiesMatchesProtoc(t *testing.T) {
	got := encodeNodeGetCapabilitiesResponse(2)
	if !bytes.Equal(got, mustHex(t, goldenNodeGetCaps)) {
		t.Fatalf("got %x", got)
	}
}

func TestEncodePluginInfoMatchesProtoc(t *testing.T) {
	got := encodePluginInfoResponse(&pluginInfo{
		Type:              "csi",
		Name:              "csi.blink.io",
		Endpoint:          "/var/lib/kubelet/plugins/csi.blink.io/csi.sock",
		SupportedVersions: []string{"1.0.0"},
	})
	if !bytes.Equal(got, mustHex(t, goldenPluginInfo)) {
		t.Fatalf("got %x", got)
	}
}

func TestDecodePluginInfoGolden(t *testing.T) {
	info, err := decodePluginInfo(mustHex(t, goldenPluginInfo))
	if err != nil {
		t.Fatal(err)
	}
	if info.Type != "csi" || info.Name != "csi.blink.io" {
		t.Errorf("info = %+v", info)
	}
	if !reflect.DeepEqual(info.SupportedVersions, []string{"1.0.0"}) {
		t.Errorf("versions = %v", info.SupportedVersions)
	}
}

func TestEncodeVolumeStats(t *testing.T) {
	got := encodeNodeGetVolumeStatsResponse(100, 40, 60)
	want := mustHex(t, "0a08083c106418282001")
	if !bytes.Equal(got, want) {
		t.Fatalf("got %x, want %x", got, want)
	}
}

func TestDecodeMalformed(t *testing.T) {
	for _, b := range [][]byte{
		{0x80},            // 截断的 varint
		{0x0a, 0x05, 'a'}, // 长度超出
		{0x0b},            // 不支持的 wire type 3
	} {
		if _, err := decodeNodePublishVolumeRequest(b); err == nil {
			t.Errorf("输入 %x 应报错", b)
		}
	}
}
