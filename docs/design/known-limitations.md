# 已知限制

本文件记录 Blink 在开发过程中**刻意接受或无法验证**的限制。目的是避免把未验证的能力描述成已交付功能。每条限制都注明来源（设计决策或环境约束）与当前状态。

最后更新：2026-12-07

## 环境约束导致的未验证项

| 限制 | 来源 | 状态 |
| --- | --- | --- |
| **MinIO Client (`mc`) 互操作未测试** | 开发环境未安装 `mc`，且当前无法安装 | 未验证。05 文档要求的 `mc` 测试标记为待补充。**不得声称通过** |
| **真实掉电场景未测试** | macOS 无法可靠模拟掉电 | 未验证。已由故障注入覆盖"fsync 后 rename 前"关键窗口，并有 8 轮 SIGKILL 崩溃测试；**真实掉电行为未知，不得声称已测** |
| **SIGKILL 后留下 `.tmp-*` 孤儿文件** | 临时文件必须与目标同目录（跨目录 rename 会退化为复制） | 不影响正确性（孤儿文件永远不被引用）。已由周期 GC 回收：每轮清扫 `tmp/`、对象目录、分片上传目录与 CAS 前缀目录中超过 1 小时的 `.tmp-*`（实测 8 次 SIGKILL 留下 3 个）。**未做真实掉电验证** |
| **Kubernetes / K3s 实际部署未测试** | 开发环境无 `k3s`，当前 `kubectl` 上下文指向共享集群（不可用于实验） | 未验证。已完成 `kubectl apply --dry-run=client`、Podman 本地构建与容器冒烟（健康端点、S3 往返、重启后数据保留、`--read-only` + 256 MiB 限制下启动）；**安装、滚动升级、卸载与 `local-path` 绑定均未执行** |
| **镜像构建依赖可访问的基础镜像仓库** | 本机 Docker Hub 不可达（`registry-1.docker.io` 超时），Podman 虚拟机可访问镜像站 | 已用 `GO_IMAGE=docker.m.daocloud.io/library/golang:1.27-alpine` 构建成功；默认仍指向 `golang:1.27-alpine` |
| **真实硬件性能未测量** | 尚无目标边端设备 | 未验证。现有数字仅为本机回归基线 |
| **跨平台文件系统语义差异未验证** | 仅在 macOS/APFS 上开发 | 未验证。`F_FULLFSYNC` 语义与 Linux 不同，性能与崩溃行为可能不同 |
| **1 KiB PUT P50 < 2 ms、64 并发 1 MiB PUT > 300 MB/s 在本机不可达** | APFS `F_FULLFSYNC`：单次 write+fsync ≈ 4.0 ms、rename+dirsync ≈ 8.1 ms，一次 PUT 至少 2+2 次；设备层串行化使并发无法转化为吞吐 | 实测 14.0–18.4 ms 与 97–104 MB/s（09 文档）。**Linux/NVMe 是否可达未验证，不得外推，也不得因此下调 05 文档目标** |
| **16 MiB 对象写入受持久化等待与单流 MD5 约束** | ETag 必须在写 meta 前算出；MD5 链式依赖只能单流计算；每块 write/fsync + rename/dirsync 在设备层串行 | 切片 16 把块级 SHA-256/CRC32C 与 MD5 并行（不落盘微基准 308 → 413 MB/s）。切片 30 让 MD5 与块落盘重叠：本机「每块唯一、4 块全部真正落盘」的 16 MiB PUT 中位约 **70 → 57 ms**（231–245 → **267–304 MB/s**，≈1.2×，内存不变 4.29 MB/op；APFS fsync 方差大，以中位为准）。旧记录"`crypto/md5` 约 250 MB/s"已复测推翻（单独约 820 MB/s）。eMMC/SD/机械盘收益**未实测，不得外推**；更高吞吐需批量/异步 fsync 或硬件加速 MD5 |
| **签名分块（`STREAMING-AWS4-HMAC-SHA256-PAYLOAD[-TRAILER]`）未用真实客户端验证** | aws-cli 2.36.2 在 HTTPS 下实测只发送未签名流式载荷（`STREAMING-UNSIGNED-PAYLOAD-TRAILER`） | 签名分块已实现，覆盖两层测试：独立的签名向量单测（含 trailer 签名），以及 `internal/s3api/chunked_signed_test.go` 在包内**另写一套** SigV4 与块签名链的端到端用例（合法多块往返、trailer 校验和、篡改块/trailer/断链、长度不符、无签名链）。但**没有真实客户端走过该路径，不得声称互操作已验证**。未签名流式上传（PutObject 与 UploadPart）已用 aws-cli 实测通过 |
| **TLS 信任链已用本地 CA 验证，生产 CA 与轮换未验证** | 集成测试现场生成 ECDSA CA 与 leaf，客户端只信任该 CA（不再 `--no-verify-ssl`） | `test/integration/tls_test.go` 覆盖：信任链 S3 往返、未知 CA / 主机名不匹配 / TLS 1.1 / 明文访问的拒绝、证书私钥不匹配拒绝启动；`scripts/tls-smoke.sh` 用 aws-cli 经 `AWS_CA_BUNDLE` 完成读写与 Presigned 下载。**生产 CA、证书轮换与客户端证书（mTLS）未验证** |
| **模糊测试每次为有界时长，集群/EC/并发路径未覆盖** | 25 个 fuzz 目标是纯解析函数与盘上状态解析；另有 handler 级 `FuzzServeHTTP` 走完整中间件链、路由、handler 与临时存储（关闭鉴权，输入规模护栏：体 ≤1 KiB、路径/查询串 ≤512 B、头块 ≤1 KiB），以及 `FuzzServeHTTPAuth`（现场用测试凭据签发 Presigned URL，再按输入做六种篡改） | 2026-11-25 原有 19 个纯解析目标约 1 259 万次、handler 级有界运行约 220 万次执行；后续新增 `FuzzParsePostPolicy` 20 s 约 156 万次、`FuzzServeHTTPAuth` 20 s 约 7–8 万次（后者因 fuzzer 反复最小化新覆盖输入而执行速率偏低）、`FuzzDecodeUploadState` 30 s 约 515 万次、`FuzzDecodeBucketMeta` 30 s 约 525 万次、`FuzzDecodeStoredCORSConfiguration` 30 s 约 532 万次。handler 级首次运行即发现并修复三处缺陷，修复后 90 s 约 299 万次无失败；鉴权 fuzz 首次运行暴露的是 fuzz 装配代码的 `#` fragment 缺陷，已修复且产品代码未改动（05 文档）。集群/EC、TLS 与并发状态机**未做 fuzz**；并发状态机改由 `internal/store/mpu_concurrency_test.go` 的确定性用例覆盖（分片同号覆盖、Complete/Abort 互斥、UploadPart/Abort 互斥、ListParts 与在途上传），有界时长不构成完备性证明 |
| **CSI 并发同步的加速倍数未在边端硬件实测** | 目标边端设备（eMMC/SD/机械盘）尚不可用；单测只能证明并发确实发生、结果逐字节正确 | 未验证。并发上限 8 是保守默认，不是实测最优；**不得宣称首挂耗时改善倍数**，也不得据此放宽"大规模前缀首挂未验证"的结论 |

## 设计决策导致的限制

| 限制 | 原因 | 影响 |
| --- | --- | --- |
| **单机模式（默认）无复制、无容错** | v0.1.0 范围排除分布式；v0.2.0 增加集群模式但仍默认 `single` | 单机部署下磁盘故障即数据丢失。v0.2.0 起可通过 `BLINK_CLUSTER_MODE=cluster` 获得多副本/EC，见下文"分布式模式" |
| **纠删码默认关闭** | v0.1.0 不实现；v0.2.0 自研 GF(2^8) 柯西 RS，默认 `BLINK_EC_ENABLED=false` | 默认仍无空间效率优化；开启后需全集群同版本二进制，且滚动升级期间必须关闭 |
| **元数据为每对象 JSON 文件** | 换取可读性与可调试性 | **LIST 需读取全部元数据，对象数量大时延迟上升。这是当前主要性能风险。**切片 9 已落地分片并行扫描与部分字段解码，本机 10 万对象 LIST 从 17.8 s 降到 4.1 s（Apple M4/APFS，仅回归基线）；仍远未达到 05 文档 "< 500 ms" 的目标。创新 D（needle 打包）继续延后：2026-11-10 已补齐 10k 小对象写入基线（本机 P50 8.8 ms、115.7 objects/s），评估后本版本仍不实施，理由见 03 文档；创新 D0（≤4 KiB 内容内联）已落地，优化的是单对象 GET/PUT，不解决 LIST 的扫描成本 |
| **对象目录名为 key 的 SHA256** | 避免非法字符与路径攻击 | 无法通过目录名直接辨认对象，排查需读取 `meta.json` |
| **4 KiB 以下对象默认内联进 `meta.json`** | 边端大量小对象的 GET 受 CAS 打开/`Stat` 主导；内联后读取只剩切片写出，PUT 也少一次块文件提交 | `meta.json` 按 base64 膨胀 4/3，LIST 读放大随内联对象占比上升。1000 对象微基准 LIST +14%～18%，10 万对象与 eMMC/SD 写放大收益均未实测。`--inline-object-max-size`（或 `BLINK_INLINE_OBJECT_MAX_SIZE`）设为 `0` 可关闭；不得设为大于 `inline-threshold` |
| **内联对象的读取依赖 `layout` 字段** | 内容不在 CAS，旧版本按块表去 CAS 找 SHA-256 | 同内容曾以普通块写入并去重命中时，旧版本读到正确字节；否则返回 `ErrCorrupt`，**不会静默返回空对象**。`TestInlineOldVersionCompatibility` 覆盖两种结果。集群读路径同样按块哈希取数，遇到内联 meta 一并返回 `ErrCorrupt`；集群写路径不产生内联对象，把单机数据目录直接接入集群不在支持范围内 |
| **写入时校验、读取时默认不校验** | 零拷贝读与校验读原理冲突，优先保障模型加载吞吐 | 静默损坏由后台巡检或显式开启校验读发现。**可用状态**：`--verify-read` / `BLINK_VERIFY_READ` 已实现并接入启动参数（默认关闭，打开后逐块 CRC32C 校验，代价是失去 sendfile 零拷贝）；后台巡检已由 `--integrity-interval` / `BLINK_INTEGRITY_INTERVAL` 定时调度（默认 24h，`<=0` 禁用，**首轮延迟一个周期**，不在启动时执行），结果通过 `blink_scrub_last_*` 指标与 `scrub_*` 日志暴露，**仍无 HTTP 管理入口**。巡检为单流顺序读，一轮耗时与数据量成正比；EC 对象只校验本地存在分片，缺失分片不算损坏 |
| **零拷贝读依赖平台与 writer 包装** | `sendfile` 只在 Linux / FreeBSD / Solaris / macOS 可用；且 `io.Copy` 只有在目标 writer 透传 `io.ReaderFrom` 时才会走到它 | 切片 28 已让 `statusRecorder` 透传 `io.ReaderFrom`，darwin 本机 16 MiB 端到端 GET 实测 569–612 → 1237–1327 MB/s（回归基线，非对外承诺）。iOS 及其它平台自动退化为用户态拷贝，**不得宣称这些平台零拷贝生效**。Linux 已用开发机 Docker 的 Linux/amd64 容器（虚拟化 CPU、overlayfs）做同会话 A/B：16 MiB 端到端 GET 中位约 5969 → 8715 MB/s（约 1.46×），分配约 147 KB → 18.7 KB/op；**这是虚拟化环境的回归基线，真实 Linux/NVMe/eMMC 硬件仍未实测，不得外推为性能承诺**。若将来给 `ResponseWriter` 再加一层不透传 `ReaderFrom` 的包装，会静默退回慢路径——`TestGetObjectStreamsThroughReaderFrom` 用于锁住该契约 |
| **删除对象后空间不立即释放** | 内容寻址去重共享块 + GC 宽限期（默认 1 小时）+ 周期回收（默认 1 小时） | 删除后最坏约两个周期才释放；用户可能误以为删除未生效，需结合 `blink_disk_reclaimable_bytes` 与 `/readyz.reclaimable_bytes` 解释。该数值含宽限期内与在途写入的块 |
| **重复内容不重复占用磁盘** | 内容寻址的天然结果 | 空间释放语义不是"一对象一份空间"，与部分用户直觉不符 |
| **不支持 ACL、Tagging、Lifecycle、Versioning、Replication、Object Lock** | 首个版本范围外，显式返回 `501` | 依赖这些特性的客户端或脚本会失败（但错误明确） |
| **TTL bucket 仅单机生效，且清扫本身不删 CAS 块** | 集群写路径不经过本地 `Store.PutObject`，无法保证副本按同一策略过期，因此 `Validate` 在集群模式配置 TTL 时**显式报错**而不是静默不生效；清扫只删元数据目录，块交给每节点本地的 GC 在宽限期后回收 | 集群部署无法使用桶级自动过期。单机下对象到期后立即对 GET/HEAD/LIST/COPY 源/删桶不可见，但空间要等后台清扫（默认 `1m`）把元数据目录删掉，再由 GC（默认 1 小时一轮、1 小时宽限）真正释放 CAS 块。`ExpiresAt` 记录写入时的绝对时刻，修改 TTL 配置只影响新对象；回滚到旧二进制后过期停止生效、对象重新可见。过期判断依赖本机时钟，时钟回拨会推迟过期（不会提前删除） |
| **TTL 清扫是周期性全桶扫描** | 惰性过期保证正确性，清扫只负责回收；实现复用 LIST 的元数据读取路径 | 每个清扫周期都会读取所有配置了 TTL 的桶的全部 `meta.json`，I/O 成本与 LIST 同阶；大桶会周期性抬升读延迟尾部。`--ttl-sweep-interval`（或 `BLINK_TTL_SWEEP_INTERVAL`）设为 `<=0` 只禁用清扫，惰性过期仍生效 |
| **CopyObject 单次上限 5 GiB；更大对象须走 `UploadPartCopy`** | 与 S3 单次复制契约一致；分片复制在切片 11 实现，单分片上限同为 5 GiB | 源对象 > 5 GiB → `400 InvalidRequest`；客户端可用 `UploadPartCopy` 按 ≤5 GiB 区间复制。**aws-cli 2.36.2 的 `s3 cp s3://… s3://…` 默认 `--copy-props default` 会先调用 `GetObjectTagging`（本版本 `501`），因此大对象服务端复制必须加 `--copy-props none`** |
| **单机模式不能复制 EC 布局的源对象** | 单机路径复制只搬运元数据，无法保证目标节点上存在对应分片 | 返回 `501 NotImplemented`。集群模式走流式重写，不受此限制 |
| **集群 CopyObject 不是零拷贝** | 目标副本需按目标 key 的环位置重新分布，数据必须经协调者流式读一次、写一次 | 耗时与对象大小线性相关。**O(1) 元数据复制只对单机模式成立**，文档与响应均不得宣称集群复制零拷贝 |
| **CopyObject 的源条件检查与写入非原子** | 源条件（`x-amz-copy-source-if-*`）在读取源后求值，与随后的复制之间无全局锁；目标 `If-None-Match`（`*` 或单个 ETag）/ `If-Match` 则在目标 key 锁内判定 | 源在检查与复制之间被覆盖时复制到新版本（与 S3 语义一致：条件针对"观察到的源版本"）。集群模式下目标条件写是尽力而为，并发复制到同一目标时可能被同时满足；单机与单客户端顺序操作不受影响 |
| **集群条件写是尽力而为** | 写前 `probeMetas` 读 R 份元数据判定 `If-None-Match` / `If-Match`，probe 与 meta 提交之间无跨节点锁 | 两个协调者对同一 key 的并发条件写可能都成功，不提供线性化保证。`PutObject`、`CopyObject` 目标与 `CompleteMultipartUpload` 都适用该例外，语义一致 |
| **DeleteObjects 单次最多 1000 个对象** | 与 S3 契约一致，防止单请求占用过多 worker 与内存 | 超过 1000 或 XML 非法 → `400 MalformedXML`；更大批量需客户端分批 |
| **Range 不支持多区间** | 简化实现，S3 客户端极少使用 | 多区间请求返回 `501` |
| **POST Object 表单直传仅经自建客户端验证** | 表单签名由 `sigv4.SignPostPolicy` 生成；集成测试用真实二进制、真实 `multipart/form-data` 与 SigV4 POST policy 端到端验证 | 已覆盖 204/201/303、policy 过期、未覆盖字段、`content-length-range`、未实现能力字段 `501`。**真实浏览器表单与 aws-sdk-js 浏览器端未实测，不得声称互操作已验证**。不支持表单 `Content-MD5`（`400`）、SigV2（`501`）与 STS 临时凭据（`501`）；`success_action_redirect` 只校验 http(s) scheme，不校验主机 |
| **内核预读提示默认关闭，实测无收益** | 逐块顺序读的价值已由内核 readahead 启发式覆盖；`fadvise(WILLNEED)`/`F_RDADVISE` 在冷缓存顺序下载下反而更慢（5.21 ms → 5.47 ms，见 09 文档） | `--readahead` / `BLINK_READAHEAD` 可开启，但**不得宣称任何性能收益**；仅 Linux（amd64/arm64 等，32 位 ARM 为空实现）与 macOS 生效，其它平台为空操作。收益需在 eMMC/SD/机械盘上重新验证 |
| **分片下载（`partNumber=N`）只对分片上传对象生效** | 边界来自 Complete 时写入 `meta.json` 的 `parts`；`PutObject`/`CopyObject` 不产生该字段 | 非分片对象 `partNumber=1` 返回 `200` 整对象，`partNumber>1` → `416 InvalidPartNumber`；复制后的对象不保留源分片边界 |
| **启动时不做 CAS 全盘完整性扫描** | 保证启动代价与对象数量弱相关 | 已损坏但未被访问的块不会在启动时被发现；后台巡检会在下一个周期（默认 24h）发现它，长期不访问的数据因此最长有一个周期的发现延迟 |
| **TLS 默认不启用，安全体系尚未完成评审** | TLS 需显式配置证书/私钥；06 文档的认证、授权、凭据文件已实现（2026-11-08，待评审），但证书签发/轮换与生产密钥管理不在本版本范围 | 默认仍以 HTTP 启动；即使启用 TLS，也不得用于生产环境，须等待 06 评审通过并完成 07 发布评审 |
| **凭据文件为明文 JSON** | 不引入 KMS/Vault；安全边界交给文件权限（拒绝 `mode&0o077 != 0`）与 K8s Secret 挂载 | 文件一旦泄露即等价于泄露全部对应权限；不得提交到仓库，不得放在共享卷；轮换需重启进程 |
| **环境变量凭据始终为全权限** | 兼容 v0.4.0 单凭据启动方式 | 生产环境应只使用凭据文件；启动日志会在存在环境变量凭据时输出 `env_credential_full_access` 警告，但无法强制阻止 |
| **授权只支持"动作 + 桶 + key 前缀"** | 不实现 IAM policy JSON、显式 Deny、条件键、桶策略、对象归属 | 无法表达"只读某后缀"或"按时间/IP 限制"；`list`/`admin` 规则禁止带前缀，因此无法做到只允许列出某个前缀 |
| **`/metrics` 匿名可访问** | Prometheus 抓取器通常不带 SigV4；`/metrics` 加入免签白名单 | 任何能连上端口的人都可读取运行指标（不含 key、桶名、secret）；必须由 NetworkPolicy 或反向代理限制来源 |
| **审计日志只写 stderr，无外发、无内置轮转** | 保持零依赖，轮转交给 journald/容器 runtime/采集器 | 无法防篡改，进程退出后日志依赖宿主保留策略；SIEM 对接需自建采集链路 |
| **`MaxBucketCount` 配置字段未生效** | 集群模式的桶数量上限需与删除、并发创建、元数据一致性一起设计，单独实现会产生不一致的软上限 | 当前不限制桶数量；配置该字段不会产生任何效果 |
| **磁盘水位是节点级、且满盘归并为启发式** | 每个节点独立按本地 `statfs` 判定；协调者仅在存活副本 < W 且失败中含满盘时返回 507 | 各节点磁盘使用率差异大时，可能一部分节点先阻断；"满盘为主"的判定不等价于全集群容量耗尽 |
| **真实磁盘跨越水位与 ENOSPC 未做 e2e** | 本机压测约束总写入 ≤ 512 MiB，无法安全填盘 | 水位阻断/滞回/fail-open 由注入 `DiskSpace` 读数的单测覆盖；**不得声称已在真实磁盘上验证** |
| **CSI 缓存镜像清理只在重新发布时执行** | 同步只发生在 `NodePublishVolume`；已挂载的 bind mount 不会被后台改写 | 远端删除的对象在已挂载 Pod 中仍可见，直到 Pod 重建或卷重新发布；清理删除失败只记 WARN，不阻断挂载 |

## 分布式模式（v0.2.0）的已知限制

下表条目在 08 文档评审通过、对应切片的验收完成后逐项回填状态。在此之前，任何一条都**不得声称已验证**。

| 限制 | 原因 | 影响 |
| --- | --- | --- |
| **无自动再平衡与在线成员变更** | 静态成员表，无发现、无共识 | 扩缩容必须离线执行 `blink-admin rebalance`；运行中改 peers 不保证数据移动 |
| **无节点发现 / 无共识（Raft 等）** | 保持轻量，面向边端固定拓扑 | 成员表靠配置文件维护；配置漂移会导致请求落到不存在的节点 |
| **条件写为尽力而为** | 并发协调者下无全局串行化 | `If-None-Match`/`If-Match` 在跨节点并发时不严格等价于 AWS 的强串行化 |
| **失败写可能部分生效** | 写扇出后不足 W 就返回 5xx，但成功的副本已落盘 | 客户端重试必须幂等；与 S3 行为一致，但需在客户端侧注意 |
| **集群 LIST 成本约 O(节点数 × 对象数)** | 每节点扫本机 `meta.json` 后归并 | 不承诺 05 文档的单机 `<500ms`；节点数上限建议 12 |
| **内部端口为明文 HTTP** | 不引入 mTLS，降低边端证书运维负担 | 9100 只能部署在内网/同 namespace；跨不可信网络必须自行加隧道或反代 |
| **EC 丢失超过 m 个永久节点后无法重建** | 无自动换组重编码 | 需人工恢复节点或从备份重建；不得把 EC 当作无限容错 |
| **EC / 副本混合版本不兼容** | 旧二进制无法解释 `layout:"ec"` 的 meta | 集群升级必须同版本；滚动升级期间关闭 EC |
| **K8s 集群部署未实测** | 无隔离多节点开发集群；共享 ACK 集群只允许 `--dry-run=client` | headless DNS、`volumeClaimTemplates`、NetworkPolicy 均未在真实集群验证；仅本机多进程模拟 |
| **真实网络分区 / 跨主机时钟偏差未测** | 本机多进程模拟无法复现 | 分区下的行为（部分提交、tombstone 竞争）只有单测与代码审查支撑 |
| **块 GC 是每节点本地的** | 无跨节点引用表；每个节点只扫描本机 `meta.json` 与分片状态 | 删除后各节点独立回收本机 CAS；跨节点去重不存在，同一块仍按副本数各存一份。宽限期与本地 pin 只保护本进程写入，跨节点在途复制依赖宽限期 |

## 已确认的协议语义（2026-10-26）

以下两项曾标注为"待确认"，现按主流实现的行为定稿：

| 项 | 决定 | 依据 |
| --- | --- | --- |
| 满盘响应码 | `507 InsufficientStorage`，已由 HTTP 层测试端到端验证（写入 507、读取 200、删除 204、腾出空间后恢复） | MinIO 返回 `507 XMinioStorageFull`，Dell ECS/ObjectScale 返回 `507 InsufficientStorage`；AWS 的 `503 SlowDown` 表示**请求限流**（"Please reduce your request rate"），不是容量耗尽。507 仍是 5xx，SDK 退避重试仍生效，但错误码明确要求扩容或删除数据 |
| 满盘时 `/readyz` 行为 | 保持 `200`，仅暴露水位字段 | 主流健康检查不把容量耗尽等同于进程未就绪，容量应单独监控。若返回 `503`，Kubernetes 会摘除唯一实例，使"满盘仍可读可删"失效，用户失去自救途径 |

## 记录规则

- 任何新增限制必须在实现该功能时同步写入本文件。
- 限制被解除时，必须同时更新此处状态与对应的评审文档，并附验证证据。
- 不得因为"暂时做不到"而删除条目；应保留并注明原因。