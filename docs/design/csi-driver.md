# CSI 节点驱动设计（v0.6.0 切片）

> 状态：实现中。归属 [04 Kubernetes / K3s 部署设计](../reviews/04-kubernetes-deployment.md) 的节点侧挂载能力。
> 目标：让 K8s Pod 以 **inline ephemeral 卷**或**静态 PV** 的方式，把 Blink 中的一个 S3 前缀以只读目录挂进容器，用于模型权重、数据集等"挂载即用"的边端推理场景。

## 结论先行

1. **只做 Node 服务，不做 Controller**。不实现动态 Provisioning、快照、扩容、拓扑调度；静态 PV 与 inline ephemeral 都由 kubelet 直接调 NodePublishVolume。
2. **纯标准库**：`internal/csi` 自实现 h2c gRPC over Unix Domain Socket 与手写 protobuf，不引入 CSI/gRPC 依赖。
3. **单二进制自带注册**：`cmd/blink-csi` 同时提供 CSI socket 与 `plugins_registry` 注册 socket，不需要 `node-driver-registrar` sidecar。
4. **只读**：卷内容是从 S3 前缀同步到节点本地缓存的副本；Pod 侧 bind mount 为只读，不提供 FUSE/POSIX 写回。
5. **可恢复增量同步**：首次挂载同步大前缀可能超过 kubelet 的 2 分钟调用超时；缓存与 manifest 持久化，kubelet 重试时按 `size + ETag` 跳过已完成对象、断点续传，逐步收敛。

## 架构

```text
┌──────────────────────────── node ────────────────────────────┐
│ kubelet                                                      │
│   │ 1. 读 plugins_registry/csi.blink.io-reg.sock              │
│   │    GetInfo → endpoint                                     │
│   │ 2. NodePublishVolume(csi.sock)                            │
│   ▼                                                          │
│ blink-csi ──(presigned GET)──► Blink S3 endpoint              │
│   │                                                          │
│   ├─ 同步到 cache/<volumeKey>/（锁与 manifest 在 cache/.meta/）      │
│   └─ bind mount (ro) ──► /var/lib/kubelet/pods/.../mount      │
│                                                              │
│ 容器 ──► 只读目录（模型/数据集）                                │
└──────────────────────────────────────────────────────────────┘
```

| 组件 | 文件 | 职责 |
| --- | --- | --- |
| gRPC 传输 | `internal/csi/grpc.go` | h2c over UDS、帧编解码、Trailer 状态码 |
| protobuf | `internal/csi/wire.go` | varint/length-delimited 编解码，未知字段跳过 |
| Identity/Node | `internal/csi/server.go` | 方法路由、卷属性校验、调用同步器与 mounter |
| 注册服务 | `internal/csi/registration.go` | `pluginregistration.v1` 的 `GetInfo` / `NotifyRegistrationStatus` |
| 同步器 | `internal/csi/syncer.go` | ListObjectsV2 + GET、增量缓存、manifest、路径安全 |
| 挂载 | `internal/csi/mount_linux.go` | `mount(2)` bind + remount ro / `umount(2)` / `statfs` |
| 入口 | `cmd/blink-csi/main.go` | 参数、监听、两个 UDS、信号退出 |

## 能力矩阵

| CSI 能力 | 是否提供 | 说明 |
| --- | --- | --- |
| `CONTROLLER_SERVICE` | 否 | 无外部组件，node-only 驱动 |
| `VOLUME_ACCESSIBILITY_CONSTRAINTS` | 否 | 卷可在任意节点从同一 S3 前缀重建 |
| `STAGE_UNSTAGE_VOLUME` | 否 | 无 staging；kubelet 直接调用 NodePublishVolume |
| `GET_VOLUME_STATS` | 是 | `statfs` 目标路径，单位 BYTES |
| `EXPAND_VOLUME` | 否 | 容量来自 S3 前缀，无扩容语义 |
| `SINGLE_NODE_MULTI_WRITER` | 否 | 只读卷不涉及多写 |
| `VOLUME_MOUNT_GROUP` | 否 | 只读 bind mount，`fsGroup` 由 K8s 处理 |

`CSIDriver` 声明：`attachRequired: false`、`podInfoOnMount: false`、`volumeLifecycleModes: [Ephemeral, Persistent]`。

## 卷属性契约

inline ephemeral 的 `volumeAttributes` 与静态 PV 的 `csi.volumeAttributes` 共用同一套键；凭据只从 `secrets` 读取（inline）或 `nodePublishSecretRef`（静态 PV）。

| 键 | 位置 | 必填 | 说明 |
| --- | --- | --- | --- |
| `endpoint` | volumeAttributes | 是 | S3 端点，如 `http://blink.blink.svc:9000`；不得带路径 |
| `bucket` | volumeAttributes | 是 | 桶名 |
| `prefix` | volumeAttributes | 否 | 只同步该前缀；为空表示整桶。以 `/` 结尾时挂载根为该前缀之后 |
| `region` | volumeAttributes | 否 | 默认 `us-east-1` |
| `accessKeyID` | secrets | 是* | 环境变量 `BLINK_CSI_ACCESS_KEY` 可兜底 |
| `secretAccessKey` | secrets | 是* | 环境变量 `BLINK_CSI_SECRET_KEY` 可兜底 |

\* 两者必须同时提供；缺失或只给其一 → `INVALID_ARGUMENT`，不发起任何请求。

挂载结果中的相对路径 = 对象 key 去掉 `prefix` 后的部分。例如 `prefix=llama/`、key `llama/model.bin` → 挂载根下的 `model.bin`。

## 生命周期

```text
NodePublishVolume
  ├─ 校验 readonly=true（否则 FAILED_PRECONDITION）
  ├─ 校验 mount capability（block → INVALID_ARGUMENT）
  ├─ 计算 volumeKey = sha256(endpoint|bucket|prefix|accessKeyID)[:16]
  ├─ 取得进程内互斥 + <cacheDir>/.meta/<volumeKey>/.lock 文件锁
  ├─ 增量同步（默认 8 路并发；可被 ctx 取消；manifest 周期性落盘到 .meta/<volumeKey>/）
  ├─ 列表完整后清理远端已删除对象的缓存副本
  ├─ bind mount <cacheDir>/<volumeKey> → target，并 remount 只读
  └─ 返回 OK

NodeUnpublishVolume
  ├─ umount(target)（MNT_DETACH）
  ├─ 删除 target 目录
  └─ 保留缓存（下次挂载可复用）

NodeGetVolumeStats
  ├─ target 不是挂载点 → NOT_FOUND
  └─ statfs(target) → total/used/available（BYTES）
```

**为什么不在 NodeUnpublish 删除缓存**：多个 Pod 可能挂载同一前缀；缓存是节点级共享的只读副本。回收由运维显式清理 `cacheDir`（DaemonSet 的 hostPath）。

**超时与重试**：kubelet 对 NodePublishVolume 有硬超时（2 分钟）。同步超过该时限时，已完成对象保留在缓存与 manifest 中，kubelet 重试会跳过它们。首次挂载超大前缀（数十 GB）可能需要多轮重试；建议对模型目录预热（预先在节点执行同一镜像的 `blink-csi sync`? 首版不提供 CLI），或按子前缀拆分挂载。**这是设计取舍，不是已验证的集群行为。**

## 缓存布局与路径安全

```text
<cacheDir>/
  <volumeKey>/                 # 挂载给 Pod 的卷根，权限 0755
    <relpath>                  # 已下载对象，权限 0644
    .tmp-<sha256(relpath)>     # 下载中的临时文件，成功后 rename
  .meta/
    <volumeKey>/
      .lock                    # flock，串行化同卷同步
      .manifest.json           # relpath → {size, etag}
```

- **元数据隔离**：锁与 manifest 放在 `<cacheDir>/.meta/<volumeKey>/`，不在卷目录内，Pod 的挂载视图不会看到驱动内部文件。
- **升级兼容**：首次以新版本同步旧缓存时，卷目录内的旧 manifest 被迁入 `.meta`，历史目录/文件权限一次性修正为 `0755/0644`，已下载对象无需重下。
- **非 root 可读**：卷根与所有下级目录强制 `0755`、对象文件强制 `0644`，并以显式 `Chmod` 绕过进程 umask。Pod 使用任意 UID 均可遍历和读取；写权限不提供（挂载层只读）。
- **原子性**：先写 `.tmp-*`，`fsync` 后 rename 到目标，再 `fsync` 目录；崩溃只会留下 `.tmp-*` 孤儿，不会被 manifest 引用。
- **增量判定**：manifest 中 `size` 与 ETag 均一致才跳过；缺失或不一致则重新下载。manifest 每 64 个对象或 5 秒落盘一次，最后一次必须落盘。崩溃发生在落盘窗口内的对象会被重下，不影响正确性。
- **并发下载**：同一卷内默认 8 路并发 GET（`Syncer.Concurrency` 可覆盖），避免大量小分片串行下载把首挂拖过 kubelet 的 2 分钟超时。任一对象失败会取消同批剩余下载；manifest 仍由主 goroutine 串行更新，失败前已完成的 64 个对象按周期落盘。并发度上限用于避免打满边端磁盘与链路，**加速倍数未在 eMMC/SD/机械盘实测**。
- **镜像语义**：一轮列表完整成功后，缓存中不再出现在列表里的对象（远端已删除）连同其空父目录被清理，Pod 重新发布时看到的前缀与 S3 一致。列表中途失败不会触发清理。已挂载的 Pod 不会感知后续变更，直到下一次 `NodePublishVolume` 重新同步。
- **路径安全**：对象 key 按 `/` 切分后，任一段为空、`.`、`..`，或以 `/` 开头，直接拒绝该对象并让整个挂载失败（`INVALID_ARGUMENT`），避免 key 穿越缓存根或挂载点。
- **符号链接**：同步只创建普通文件与目录，不创建符号链接；下载后的目标路径不得是已存在的符号链接（`Lstat` 检查）。

## 错误码映射

| 场景 | gRPC code | 备注 |
| --- | --- | --- |
| 请求字段缺失 / 非法（含路径穿越） | `INVALID_ARGUMENT` (3) | 不重试 |
| `readonly` 不是 true；平台不支持挂载 | `FAILED_PRECONDITION` (9) | kubelet 报错终止 |
| S3 返回 404（桶/对象消失）；`NodeGetVolumeStats` 的路径未挂载 | `NOT_FOUND` (5) | 不重试 |
| S3 认证失败（401/403） | `PERMISSION_DENIED` (7) | 不重试 |
| S3 5xx / 网络错误 | `UNAVAILABLE` (14) | kubelet 重试 |
| 本地磁盘满 | `RESOURCE_EXHAUSTED` (8) | 需人工清理 |
| 上下文超时 | `DEADLINE_EXCEEDED` (4) | 已同步部分保留 |
| 方法未实现 | `UNIMPLEMENTED` (12) | 仅暴露已声明能力 |

## 部署

清单在 `deploy/k8s/csi/`：CSIDriver、DaemonSet、示例 Pod 与静态 PV/PVC。DaemonSet 要求 `privileged: true`、挂载 `/var/lib/kubelet/plugins`（`mountPropagation: Bidirectional`）与 `plugins_registry`，缓存目录用 hostPath `DirectoryOrCreate`。

```bash
kubectl create --dry-run=client -f deploy/k8s/csi/
```

**安全边界**：CSI 驱动是特权 DaemonSet，可影响节点文件系统；只能部署在受信任的集群。S3 凭据经 `Secret` 传给 kubelet 再传给驱动，不写入镜像或 ConfigMap。镜像为 `scratch`，**HTTPS endpoint 需要把宿主 CA 目录挂进容器**（见 DaemonSet 注释），否则 HTTPS 握手失败。

**非 root Pod 与 fsGroup**：卷内文件属主为 root（驱动以 root 运行），读权限由 `0755/0644` 提供，Pod 无需匹配属主。`fsGroup` 会触发 kubelet 对卷递归 chown，而卷是只读 bind mount，预期返回 `EROFS`；因此示例清单不设置 `fsGroup`。该限制来自挂载语义推断，**真实 kubelet 行为未验证**。

## 明确不支持

| 能力 | 原因 |
| --- | --- |
| 动态 Provisioning / Controller | 需 Controller 服务与存储类语义，首个版本不做 |
| 写回 S3 / FUSE / POSIX 语义 | 只读副本模型；写一致性、锁、元数据无法在首版保证 |
| 快照、克隆、扩容 | 无 Controller，卷由前缀定义 |
| 跨节点缓存共享 | 缓存为节点本地磁盘；每个节点独立同步 |
| 对象变更实时同步 | 同步只发生在挂载调用期间；已挂载卷不会感知 S3 后续变更。重新发布时会按最新列表镜像，删除远端已消失对象 |

## 验收状态（实现后回填，不得删除）

| 项 | 状态 |
| --- | --- |
| protobuf 与 protoc 生成 fixture 对齐 | 已通过（`wire_test.go`，libprotoc 25.1） |
| h2c gRPC over UDS 自建客户端往返 | 已通过（`grpc_test.go`） |
| 同步器对真实 `internal/s3api` + `internal/store` 端到端 | 已通过（`syncer_test.go`，Presign LIST/GET） |
| 增量跳过 / 中断续传 / 路径穿越 | 已通过（`TestSyncRedownloadsOnETagChange` / `TestSyncResumesAfterCancellation` / `TestSyncRejectsTraversalKey`） |
| 多对象并发下载且内容正确 | 已通过（`TestSyncDownloadsConcurrently`，本机与 linux/amd64 特权容器；仅验证并发发生与结果正确，**边端硬件加速倍数未实测**） |
| 远端删除后缓存镜像清理 | 已通过（`TestSyncPrunesObjectsRemovedUpstream`，本机与 linux/amd64 特权容器） |
| `GOOS=linux go build ./...` 交叉编译 | 已通过（linux/amd64） |
| CSI 清单客户端校验 | 已通过（`kubectl create --dry-run=client`，未创建对象） |
| 特权容器内完整挂载链路（Docker `--privileged`，真实 Linux 内核） | 已通过：publish/republish/unpublish、只读 EROFS、mountinfo `ro`、stats、并发第二 target、同尺寸与尺寸变化更新、缓存自愈、特殊 key、幂等 |
| 进程重启后 manifest 复用 | 已通过：重启后 `csi_sync_done skipped>0 downloaded` 仅变化对象 |
| 非 root 读取挂载卷 | 已通过（特权容器内以 `nobody` 读取对象与嵌套目录；非真实 Pod） |
| 未挂载路径 `NodeGetVolumeStats` | 已通过：返回 `NOT_FOUND`（`mount_linux_test.go` + 容器验证） |
| 卷目录不暴露 `.lock` / `.manifest.json` | 已通过（单测 + 容器内挂载视图检查） |
| 真实 K8s / K3s 上 kubelet 挂载 | **未执行**（无隔离集群） |
| 真实节点特权 bind mount（非容器） | **未执行**（开发机 Darwin，仅特权容器内验证） |
| `fsGroup` 与只读挂载的交互 | **未验证** |
| 大规模前缀首挂耗时与超时重试 | **未验证** |