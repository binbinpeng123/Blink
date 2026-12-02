# Blink CSI 节点驱动部署

把 S3 前缀同步为节点本地只读缓存，再 bind mount 进 Pod。无 Controller、无动态
Provisioning、无写回；设计见 [`docs/design/csi-driver.md`](../../../docs/design/csi-driver.md)。

## 前置条件

| 项 | 要求 |
|---|---|
| Kubernetes | 支持 CSI 的版本（inline ephemeral 卷需 1.24+） |
| 节点 | Linux，kubelet 使用默认 `/var/lib/kubelet` 布局 |
| 镜像 | `blink:dev` 或自行构建的镜像，需已加载到所有节点 |
| 权限 | DaemonSet 需要 `privileged`（mount/remount 依赖 `CAP_SYS_ADMIN`） |
| 后端 | 可达的 Blink/S3 endpoint；HTTPS 时节点需有 CA（清单已挂宿主 `/etc/ssl/certs`） |

## 部署

```bash
# 1. 构建并分发镜像（kind / k3s 示例）
make image IMAGE=blink:dev
kind load docker-image blink:dev
# k3s: docker save blink:dev | sudo k3s ctr -n k8s.io images import -

# 2. 命名空间（若尚未创建）
kubectl apply -f deploy/k8s/namespace.yaml

# 3. CSIDriver + 节点 DaemonSet
kubectl apply -f deploy/k8s/csi/

# 4. 凭据与示例（先用真实值替换 secret 示例）
kubectl apply -f deploy/k8s/csi/examples/secret.example.yaml
kubectl apply -f deploy/k8s/csi/examples/ephemeral-pod.yaml

# 5. 验证
kubectl -n blink get pods -l app.kubernetes.io/name=blink-csi
kubectl -n blink logs -l app.kubernetes.io/name=blink-csi --tail=20
```

离线校验清单（不连集群、不创建对象）：

```bash
make k8s-csi-dry-run
```

## 卷属性

| 字段 | 位置 | 必填 | 说明 |
|---|---|---|---|
| `endpoint` | volumeAttributes | 是 | `http(s)://host[:port]`，不能带路径/查询串 |
| `bucket` | volumeAttributes | 是 | 桶名 |
| `prefix` | volumeAttributes | 否 | 对象前缀；为空表示整个桶 |
| `region` | volumeAttributes | 否 | SigV4 region，默认 `us-east-1` |
| `accessKeyID` | secrets | 是* | `nodePublishSecretRef` 或节点环境变量兜底 |
| `secretAccessKey` | secrets | 是* | 同上，两个键必须成对 |

\* 卷 secrets 优先；DaemonSet 的 `BLINK_CSI_ACCESS_KEY` / `BLINK_CSI_SECRET_KEY`
仅在 secrets 缺失时生效。

## 运行约束

- **只读**：NodePublishVolume 在 `readOnly=false` 时返回 `FAILED_PRECONDITION`；
  Pod 必须显式 `readOnly: true`（ephemeral 卷的 accessMode 不能代替该字段）。
- **首挂耗时与前缀大小成正比**：kubelet 的超时是 2 分钟；超时后重试会依据
  `.manifest.json` 跳过已下载对象继续同步，不会从头再来。
- **缓存不自动回收**：缓存在宿主 `/var/lib/blink-csi/cache/<key>`，同一
  endpoint+bucket+prefix+AK 共享；需要时手工清理（先停止使用该前缀的 Pod）。
- **无动态供给 / 快照 / 扩容**：`NodeStageVolume`、`NodeExpandVolume` 等未实现，
  调用方会收到 `UNIMPLEMENTED`。
- **凭据不落日志**：驱动只记录 bucket/prefix/target 等非敏感字段。

## 排障

```bash
# 驱动是否完成注册：kubelet 会写入 plugins_registry
ls -l /var/lib/kubelet/plugins_registry/ | grep blink
ls -l /var/lib/kubelet/plugins/csi.blink.io/

# 查看缓存与 manifest
ls -la /var/lib/blink-csi/cache/
cat /var/lib/blink-csi/cache/<key>/.manifest.json

# 节点文件系统上的 bind mount
grep blink-csi /proc/self/mountinfo
```

驱动日志为单行 JSON（`csi_sync_start` / `csi_sync_done` / `csi_volume_published` /
`csi_registration_failed`），可直接用 `jq` 过滤。

## 卸载

```bash
kubectl delete -f deploy/k8s/csi/examples/ephemeral-pod.yaml --ignore-not-found
kubectl delete -f deploy/k8s/csi/
# 确认没有 Pod 再使用该驱动后，再清理宿主缓存
```