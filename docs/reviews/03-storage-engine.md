# 本地存储引擎设计

评审状态：已允许开发
评审人：binbinpeng123
评审日期：2026-10-23
适用版本：v0.1.0（首个可用版本）

## 目标

为单节点边缘部署设计可恢复、可校验、适合大对象顺序读写的本地数据布局和访问路径，同时保留未来分布式扩展的接缝。

## 与主流方案的对比

| 方案 | 元数据组织 | 数据布局 | 校验 | 面向场景 | Blink 的取舍 |
| --- | --- | --- | --- | --- | --- |
| **MinIO** | 每对象元数据文件 | 纠删码分片 | 每对象 | 单二进制与分布式 | **借鉴**：单二进制、每对象元数据、Go 生态；**放弃**：纠删码（单节点收益小、复杂度高） |
| **SeaweedFS** | 中心 filer + volume 索引 | needle 追加打包 | volume 级 | 海量小文件 | **借鉴**：小对象打包思路（创新 D，仍未实施）；**放弃**：master/volume/filer 三层架构，对单节点过重 |
| **Garage** | 独立键值存储 | 固定大小块 | 块级 | 地理分布的小集群 | **借鉴**：块管理模型；**放弃**：为多节点复制设计，依赖外部存储引擎 |
| **Ceph RGW** | RADOS 对象 | 完整集群 | 多级 | 大规模统一存储 | **整体排除**：边端无法承载 |
| **versitygw / s3proxy** | 直接 POSIX 映射 | 原样文件 | 无 | 简单网关 | **借鉴**：协议层可直接映射；**放弃**其做法（无校验、无恢复、无 AI 场景优化）—— 这正是 Blink 要填补的空白 |

**结论**：Blink 采用"单二进制（MinIO 式）+ 块管理（Garage 式）+ 自研校验与恢复"，不引入外部键值引擎。**v0.2.0 起在同一二进制中加入多副本与可选纠删码**（见 08 文档）；单机模式仍是默认路径，存储格式与写读路径不变，EC 只作为大对象的一种额外布局。

## 数据布局

```text
<data-dir>/
  blink-meta.json                # 格式版本、node_id、创建时间
  buckets/
    <bucket>/
      bucket.json                # 创建时间
      cors.json                  # 桶级 CORS 配置（可选；与 bucket.json 分离）
      objects/
        <sha256(key) 前 2 位>/
          <sha256(key)>/
            meta.json            # 对象元数据（见下）
  cas/                           # 内容寻址块存储
    <sha256 前 2 位>/
      <sha256>                   # 只读、只增、不可变
  tmp/                           # 历史临时目录：当前写入不使用，启动时清空
  multipart/<uploadId>/          # 分片上传状态
```

### 设计取舍

**元数据使用 JSON，而非 WAL 或自定义二进制。** 理由：单节点规模下 JSON 完全够用；可读、可调试、易迁移（边界情况可直接 `cat` 排查）。**明确放弃 WAL + 快照**是为了避免追加结构的崩溃恢复复杂度。

**代价与风险（必须显式记录）**：对象目录名是 key 的 SHA256，因此 LIST 操作必须读取全部 `meta.json` 才能取得原始 key 并排序。**这是本设计最主要的性能风险**，100 万对象规模下 LIST 延迟需要实测。应对措施：切片 9 的分片并行扫描与 LIST 部分字段解码已使本机 10 万对象 LIST 从 17.8 s 降到 4.1 s（Apple M4/APFS，回归基线，非承诺）；小对象打包仍未实施，`BenchmarkList100kObjects` 继续作为回归对照。

**为什么目录名用 `sha256(key)` 而非原始 key**：避免非法字符、超长路径与路径遍历问题。代价是上述 LIST 开销 —— 这是刻意的取舍，不是疏忽。

**块采用内容寻址**：块文件名即其内容的 SHA256。这带来两个天然收益：

1. **完整性自校验**：读取时可验证块内容与文件名一致。
2. **跨桶、跨 key 天然去重**：同一模型分片被多次写入（不同 bucket、不同 key、或分片上传后重传）时，重复块不会被重复存储。

### meta.json 字段

| 字段 | 说明 |
| --- | --- |
| `version` | 元数据格式版本 |
| `key` | 原始对象 key |
| `size` | 对象字节数 |
| `etag` | 见 02 文档的 ETag 规则 |
| `content_type` | MIME 类型 |
| `modified` | 最后修改时间（UTC） |
| `user_meta` | `x-amz-meta-*` 键值对 |
| `cache_control` | 标准 HTTP 元数据：`Cache-Control` 原文 |
| `content_disposition` | 标准 HTTP 元数据：`Content-Disposition` 原文 |
| `content_encoding` | 标准 HTTP 元数据：解帧后的 `Content-Encoding`（不含 `aws-chunked`） |
| `content_language` | 标准 HTTP 元数据：`Content-Language` 原文 |
| `expires` | 标准 HTTP 元数据：`Expires` 原文（HTTP 日期文本，不解析） |
| `blocks` | 有序块描述列表（每条含块哈希、偏移、长度） |
| `checksum` | 对象级校验和（算法按客户端声明） |
| `node_id` | 写入节点（v0.2.0 起作为冲突决胜字段） |
| `obj_version` | 单调递增版本号；v0.2.0 起为 HLC `(physical_ms, counter)` |
| `deleted` | tombstone 标记（仅集群模式写入；单机仍是物理删除） |
| `layout` | `""`（默认副本/单机）或 `"ec"` |
| `ec` | EC 布局：`{k, m, group}`，仅在 `layout:"ec"` 时存在 |

`checksum` 与 `checksum_algorithm` 需同时记录，以便 `ChecksumMode: ENABLED` 时正确回传。

标准 HTTP 元数据在 `meta.json` 中与其它可选字段一样扁平存储，空值整体省略，因此**不提升 `format_version`**：旧二进制读到含这些字段的 `meta.json` 会忽略未知键，新二进制读到旧文件得到零值。分片上传的会话状态 `multipart/<uploadId>/upload.json` 使用同一组字段名，`Complete` 时把它们原样搬到对象元数据。

## 块策略

| 参数 | 取值 |
| --- | --- |
| 块大小 | 4 MiB |
| 小对象内联阈值 | 64 KiB |
| 校验算法 | 每块 CRC32C（硬件加速） |
| 块命名 | 内容 SHA256 |

- 小对象（≤ 64 KiB）仍按内容寻址存储，但不做额外分片。
- 大对象顺序切分为 4 MiB 块，逐块计算 CRC32C 并写入 CAS。
- 流式切块的临时缓冲按 `min(Content-Length, 块大小)` 分配，且小对象先按内联阈值分配、确认超阈值后才增长：1 KiB PUT 的内存分配从 4.2 MB 降到约 11 KB，1 MiB 从 4.2 MB 降到 1.13 MB，块边界不变（`StreamBlocksSized`，见 [09 文档](./09-edge-io-performance.md)）。
- 块级 SHA-256 与 CRC32C 在独立 goroutine 中计算，与整对象 MD5（ETag）重叠：MD5 是链式的、标准库又是纯 Go 实现，无法并行；把有硬件加速的 SHA-256/CRC32C 从 MD5 的关键路径上移走。仅当 `GOMAXPROCS > 1` 且块长 ≥256 KiB 时启用，小对象仍走原来的串行路径；回调返回前等待块级哈希完成，块缓冲的复用语义不变（见 [09 文档](./09-edge-io-performance.md)）。
- 客户端声明的对象级校验和（如 CRC64NVME、SHA256）独立于块级 CRC32C，两者同时记录。
- CRC64NVME 标准库只有 ISO/ECMA 两个预设，没有 NVME 多项式，需自备多项式常数。**注意**：标准库的 `hash/crc64` 并非只有逐字节实现，它本身就有 slicing-by-8；差别在于非内置多项式**每次调用都现建一张 16 KiB 表**，而对象级校验和是分块流式喂入的，这笔开销正好落在热路径。实测差别随分块大小变化：8 KiB 分块 +24%、32 KiB +6%、4 MiB 持平（Apple M4，仅作回归基线）。因此自维护表是"消除对喂入粒度的依赖"，不是"算法更快"——后者是常见误传，已在 `internal/checksum/` 中留下实测数据与更正记录。

## 写路径

原子写入序列，每一步都可被故障注入测试覆盖。

**实现刻意偏离早期评审稿的"先全量写 tmp/、再逐块提交 CAS"**：那样整个对象要落盘两次。实际做法是边切块边把每个块原子写入 CAS，对象只在 `meta.json` 被 rename 之后才可见：

```text
对每个块（默认 4 MiB）:
  1. 计算块 SHA-256（即块名）与 CRC32C，与整对象 MD5（ETag）重叠计算
  2. 查 cas/<xx>/<sha256>：存在 → 去重命中，pin 后直接引用，不写盘
  3. 未命中 → 写 cas/<xx>/<sha256>.tmp-<随机>（与目标同目录；跨目录 rename 会退化为复制）
  4. fsync 块文件 → rename 到 cas/<xx>/<sha256> → fsync 前缀目录
全部块就绪后:
  5. 刷新所引用块的 mtime（与 GC 清扫删除互斥）
  6. 写 meta.json.tmp-<随机> → fsync → rename 到 objects/<xx>/<sha256>/meta.json → fsync 对象目录
```

**关键保证**：对象可见性只由第 6 步的 `rename` 决定。崩溃在它之前 → 对象不存在（旧版本仍在）；在它之后 → 对象为完整新版本。块本身也是原子提交的，且块名就是内容哈希，CAS 里不会出现"名字对、内容半个"的块。**任何时刻都不会出现"对象存在但内容残缺"的状态。**

失败语义：任一步失败都会让整次 PUT 失败，已提交的块留在 CAS 成为孤儿——本次写入期间由 pin 保护，失败返回后按宽限期由 GC 回收。代价是孤儿块，不是半个对象。并发写同一内容时两个写者可能同时未命中、各自写临时文件后 rename 到同一路径：内容逐字节相同，后到覆盖先到，结果依然正确，因此 CAS 写入不加锁。

**收益**：16 MiB PUT 实际写入 16,777,977 B（≈1.0×，另含数百字节元数据）；内容重复的第二份对象只写元数据（753 B）。数据来自 `BenchmarkPutWriteBytes` 与 `BenchmarkDedupSecondCopyWriteBytes`（[05 文档](./05-test-and-benchmark.md)）。

`--fsync-policy` 可配置为 `always`（默认，每步 fsync）或 `meta`（仅元数据 fsync，吞吐更高、掉电窗口更大）。这是可靠性与吞吐的显式权衡，默认取可靠性。

**目录 fsync 的错误边界**：`osFS.SyncDir` 只忽略 `EINVAL` / `ENOTSUP`(`EOPNOTSUPP`) / `ENOSYS` —— 这三者表示"该文件系统不支持目录 fsync"这一平台限制，不代表数据有风险。其余错误（`EIO`、`ENOSPC` 等）一律向上传播，写入与删除据此返回失败；吞掉它们等于把"没有落盘"伪装成成功。故障注入测试替换的是 `FileSystem` 接口，覆盖不到这层过滤，因此由 `TestIgnoreUnsupportedDirSync` / `TestOSFSSyncDir` 直接固定边界。

## 删除路径

```text
1. 失效 metaCache 中的该 key
2. RemoveAll objects/<xx>/<sha256>
3. fsync 父目录 objects/<xx>
```

**关键保证**：目录项也是需要落盘的元数据。只做 `RemoveAll` 时，断电后对象目录可能重新出现，已返回 204 的删除会"复活"；因此第 3 步与 GC、CORS、DeleteBucket 删除后同步目录的约定一致。同步失败时删除返回错误（客户端重试幂等），而不是假装已持久化。TTL 清扫复用同一助手（`Store.removeObjectDir`），失败计入 `FailedObjects` 与 `Failures`。

对象从未存在时其哈希前缀目录可能根本不存在；此时同步返回 `ENOENT` 被忽略，删除仍然成功（幂等）。

## 读路径

- 大对象 GET 走 `sendfile` 零拷贝：定位偏移、声明 `Content-Length`、直接搬运数据，避免用户态缓冲区拷贝。
  前提是 HTTP 中间件的 writer 包装层**透传 `io.ReaderFrom`**——否则 `io.Copy` 只会看到
  "只有 `Write` 的 writer"，零拷贝分支永远不可达。切片 28 修复了 `statusRecorder`
  这一处（`internal/s3api/middleware.go`），16 MiB 端到端吞吐 569–612 → 1237–1327 MB/s
  （Apple M4/APFS 本机回环，详见 [09 文档](./09-edge-io-performance.md)）。
  `sendfile` 仅在 Linux / FreeBSD / Solaris / macOS 可达；其它平台自动退化为用户态拷贝。
- Range 请求在块边界内直接定位，不读取无关块。
- 对象元数据带**有界 LRU 缓存**（默认 4 MiB / 1024 条，单条 ≤128 KiB）；写、覆盖写、删除与副本元数据变更时同步更新或失效。缓存只服务 `OpenObject` 等点查路径，LIST 仍直接扫盘，不着色结果。命中后 1 KiB GET 从 113–159 µs 降到 55–58 µs（详见 [09 文档](./09-edge-io-performance.md)）。

### 真实张力：校验读 vs 零拷贝读

**验证读（逐块校验和）与零拷贝读（sendfile）在原理上互相冲突**：校验必须将数据读入用户态，零拷贝则刻意避开用户态。

面向边端真实负载取舍：

- **写入时**：全量校验（CRC32C + 客户端声明的校验和），确保落盘数据正确。
- **读取时**：默认**不**逐块校验，走零拷贝路径，保障模型加载吞吐。
- **后台**：独立的后台 goroutine 按周期（默认 24h，`--integrity-interval` / `BLINK_INTEGRITY_INTERVAL`）顺序巡检全部对象，以单流低优先级读盘重算 CRC32C，检出静默损坏并记录指标与日志。详见下文"后台完整性巡检"。
- **可选**：按 bucket 或全局配置启用"读取时校验"，用于对可靠性要求高于吞吐的场景。

两模式的性能差距必须由 `BenchmarkGetRangeSequential`（零拷贝）与开启校验后的对照数据量化，**不得只凭推断**。

**元数据结构校验**：`readObjectMetaAt`（`internal/store/meta.go`）在 JSON 解析后立刻校验与内容正确性相关的结构，不通过即 `ErrCorrupt`：

| 校验项 | 规则 |
| --- | --- |
| 块表 | 偏移从 0 连续、长度为正、总长等于 `size` 且累加不溢出 `int64`；非空对象必须有块表 |
| 分片边界 | 编号升序，各片长度之和等于 `size` 且累加不溢出 `int64` |
| 内联布局 | 内容长度、块表与 `size` 自洽 |
| 墓碑 | `size`、块表、分片都必须为空 |

校验放在所有消费方共用的入口，读取、复制、GC 与巡检都不会按"残缺块表"继续作业 —— 否则读路径会少写一段后正常返回，HTTP 层只表现为连接被截断。**边界**：`layout:"ec"` 的结构校验由集群入站（`validateReplicaMeta`）负责，单机读路径不重复校验（08 范围）；LIST 为吞吐只解码部分字段，不做结构校验（解析错误仍然报 `ErrCorrupt`）。

**溢出必须先于"相等"判定**：`next += b.Length` 这类累加在接近 `math.MaxInt64` 时会环绕，几个精心构造的块就能让总长"恰好"等于 `size`，从而通过等值检查。`validateBlockTable` 与 `validateParts` 因此在累加前显式拒绝溢出；`FuzzDecodeObjectMeta` 用 `math/big` 独立复算总长，专门守这条边界（05 文档）。

**读取上限**：元数据文件读取上限 32 MiB。实现多读 1 字节来区分"恰好等于上限"与"超过上限"，只有真的看到第 32 MiB+1 个字节才报 `ErrCorrupt` —— 按"缓冲用尽"判定的旧实现会把边界上的文件误杀成未分类错误。

解析内核 `decodeObjectMeta` 是纯函数，读路径与 fuzz 共用同一入口：任何"拒绝而不崩溃"的修复都同时覆盖生产路径与模糊测试。

**分片状态校验**：`PartState`（`multipart/<id>/parts/<n>.json`）与对象元数据同样不可信。`loadPartState` 与 GC 共用解析内核 `decodePartState`（JSON 解码 + `validatePartState`）：版本号、编号范围、`Size`、ETag 为 MD5 hex、块哈希合法且偏移从 0 连续、块总长等于 `Size` **且累加不溢出 `int64`**、`Deduped` 在块数范围内。溢出必须先于"相等"判定：4 个 2^62 的块能让总长绕回 0，偏移链与 `size=0` 按 int64 环绕后"恰好"自洽，伪造出指向 16 EiB 的分片状态（`FuzzDecodePartState` 用 `math/big` 独立复算来暴露这一类）。不通过即 `ErrCorrupt`，`ListParts` 与 `Complete` 都在源头失败。否则 `Complete` 会把自相矛盾的分片块表照单串接进对象元数据并返回 200，之后每次 GET 才由 `validateParts` 拒绝——错误被推迟到读路径。校验失败**不消耗会话**：状态文件修复后同一 uploadId 仍可完成。该函数同时服务集群入站（`PutPartState`）与 GC，三处口径一致。

**会话状态校验**：`UploadState`（`multipart/<id>/upload.json`）是 Complete 搬进对象元数据的源头，同样不可信。`loadUploadState` 与集群入站共用 `decodeUploadState`（JSON 解码 + 目录名与 `upload_id` 比对 + `validateUploadState`）：版本号、`upload_id` 格式、bucket/key 合法、`node_id` 非空、`initiated` 非零、checksum 算法已知且与类型组合合法（`FULL_OBJECT` 仅限支持该模式的算法）。不通过即 `ErrCorrupt`，`UploadPart`/`ListParts`/`Complete`/`Abort` 全部在源头失败；`ListMultipartUploads` 与 GC 跳过坏会话（前者不让一个坏文件吞掉整页，后者保留现场）。关键一条是 `initiated`：缺字段的零值时间会被启动清理当成"早该过期"直接删除，分片块随之成为孤儿——报损坏保留现场，比静默清除更接近可恢复。用户元数据 2 KB 上限仍由 HTTP 层在创建/复制入口执行，读路径不重复（它只影响响应回显，不影响块表与合并正确性）。

**桶元数据校验**：`bucketMeta`（`<bucket>/bucket.json`）字段少，但它是"这个目录是不是桶"的唯一凭证。`loadBucketMeta` 走纯函数 `decodeBucketMeta`（JSON 解码 + `name` 与目录名一致 + `created_at` 非零）：名字不符通常意味着文件被拷贝或目录被改名，零值时间会让 `ListBuckets` 输出 `0001-01-01`。不通过即 `ErrCorrupt`，`BucketCreatedAt`、对象写入等所有桶入口 fail-closed；`CreateBucket` 不会把坏元数据当"不存在"静默覆盖。与 `meta.json` 不同，启动自愈会重建结构不自洽的 `bucket.json`（崩溃恢复第 4 步），丢弃原始创建时间而保住桶内对象。未知字段继续接受：`bucketMeta` 以 JSON 向后兼容演进，旧版本不能因新字段把桶判成损坏。运行期坏元数据的桶在 `ListBuckets` 中被跳过，GC 仍按桶目录枚举（见 GC 一节）。

**CORS 配置校验**：`cors.json` 也要经过 `decodeCORSConfiguration`（JSON 解码 + `validateCORSShape`）。校验边界按"契约 vs 结构"划分：**S3 契约**（方法白名单、通配符数量、100 条上限、`MaxAgeSeconds` 非负）属于协议层 `internal/s3api`，存储层不重复——这些规则随协议前端演进，换个前端不该被存储层继承；**结构自洽**（至少一条规则、每条规则至少一个 `allowed_origins` 与一个 `allowed_methods`）由存储层兜底。后者不是形式主义：空配置或没有匹配维度的规则永远命中不了，读出来只会让浏览器预检持续 403，而 PUT/GET 仍然返回 200，故障完全静默。不通过即 `ErrCorrupt`，`GetBucketCORS` 及预检路径 fail-closed；`applyActualCORSHeaders` 对读错误选择**不给 CORS 头**而不是让业务请求失败（实际请求已经完成，浏览器自行拦截）。写路径 `PutBucketCORS` 用同一校验函数拒绝语义不自洽的入参（`ErrInvalidRequest`），保证"写进去的一定读得出来"。CORS 配置没有启动自愈：一个坏文件只影响跨域能力，不值得为它重建并丢弃用户配置，运维可通过 `DeleteBucketCORS` 或重新 PUT 修复。`cors.json` 的读取沿用 32 MiB 盘上文件上限（`maxMetaBytes`），不会因超大文件拖垮预检。

## 崩溃恢复

启动流程设计目标是**与已存对象数量弱相关**，不做全量数据扫描：

1. 读取并校验 `blink-meta.json`；若格式版本高于本二进制支持的版本，**拒绝启动**并给出明确错误（防止旧版本损坏新数据）。版本小于 1（含字段缺失解出的 0）同样拒绝：`{}` 与别的系统留下的同名 JSON 无法区分，放行会在错误的数据目录里创建 `buckets/`（`TestOpenRejectsInvalidFormatVersion`）。
2. 清空 `tmp/` —— 当前写入路径不落这个目录，清空只为回收历史版本残留。真正在用的临时文件与目标同目录（`*.tmp-<随机>`），由 GC 按后缀与年龄清扫。
3. 清扫未完成的分片上传（超过保留期的 `multipart/` 状态）。
4. 桶目录自愈：`bucket.json` 缺失或损坏时按最小元数据重建，而非让整个桶不可用。实现为 `Store.healBucketMetas`（`internal/store/store.go`）：只扫描 `buckets/` 下的合法桶名目录，不遍历对象；只重建"文件缺失、JSON 读不懂、结构不自洽（`decodeBucketMeta` 判定）"三种状态，权限或 IO 错误直接让启动失败，避免用空元数据静默覆盖；重建的 `CreatedAt` 取启动时钟。
5. 启动后台 GC 与完整性巡检（scrub）。**巡检首轮不在启动时触发**，而是在第一个周期之后开始：边端 Pod 滚动重启频繁，启动即全盘扫描会把每次重启后的前台读延迟打满。

**明确不做**：启动时不遍历 `cas/` 做完整性全盘校验（代价与对象数量成正比，违背"与规模弱相关"目标）。损坏在读取或 scrub 时才发现并上报。

**限制**：macOS 上无法可靠模拟掉电，因此"fsync 后 rename 前"这一关键窗口由故障注入测试覆盖；真实掉电场景**未测试**，记录在 `docs/design/known-limitations.md`。

## 并发与锁

| 场景 | 策略 |
| --- | --- |
| 同一 key 的并发写 | 对象级锁，最终以最后一次原子 `rename` 为准，读者不撕裂 |
| 不同 key 的并发写 | 完全并行，互不阻塞 |
| 读与写并发 | 无锁；依赖 `rename` 原子性与 CAS 不可变性 |
| 分片上传 | 各分片独立写入，`CompleteMultipartUpload` 时统一提交 |
| 同一桶的并发建/删 | 桶级读写锁（`bucketLocks`）：建/删持写锁，同名并发建桶只有一个成功，其余返回 `ErrBucketExists` |
| 桶删除与桶内写入 | 同一把桶级锁：`PutObject`/`CopyObject`/`CreateMultipartUpload`/`CompleteMultipartUpload`/`PutBucketCORS`/`DeleteObject` 持读锁，`DeleteBucket` 的判空 + `RemoveAll` 在写锁内完成，二者不会交错 |

桶级锁必须同时覆盖"建删之间"和"删除与写入之间"。只串行化建删时，并发的同名建桶会各自读到"不存在"后都返回成功；建桶与删桶交错还可能让建桶返回成功而桶已被删除。只保护建删而不让写路径参与时，`DeleteBucket` 的判空与 `RemoveAll` 之间可以插入一次 `PutObject`：写路径从桶元数据缓存读到"桶存在"，随后把 `objects/` 目录与 `meta.json` 重新建出来，留下没有 `bucket.json` 的孤儿桶 —— 同名重建后旧对象会"复活"。因此写路径在**入口**取读锁，并一直持有到元数据落盘，`DeleteBucket` 的写锁保证在途写入要么先完成（桶非空、删除被拒），要么在删除后看到桶不存在而失败。

锁顺序全包统一为：桶读锁 → 分片 `uploadId` 锁 → 对象 key 锁。删桶只取桶写锁，不参与后两者，因此不存在反向获取导致的死锁。`keyRWLocker` 与 `keyLocker` 一样按需创建、引用计数归零回收；读锁只被写路径持有，同一桶的多个 PUT 仍然并行。

条件删除（`DeleteObjectIf`）也在**入口**取桶读锁：读取当前元数据、判定 `If-Match`、删除对象目录必须在同一个 key 锁临界区内完成，否则"判定看到旧版本 → 覆盖写提交 → 删除删掉新版本"的丢失更新窗口无法闭合。桶读锁同时关闭删桶与同名重建交错时的 ABA 窗口：旧删除不会删掉新桶里的同名对象。

## 垃圾回收

**已实现**（`store.SweepGarbage`，单机与集群模式共用；集群下每个节点回收**本机** CAS）。一轮回收分两段：

1. **标记（无锁读）**：以本轮开始时刻为快照点，扫描全部桶的对象 `meta.json` 与全部未完成分片上传的 part 状态，收集被引用的块哈希。
   - 桶集合直接枚举 `buckets/` 下的合法桶名目录，**不复用 `ListBuckets`**：后者会跳过 `bucket.json` 缺失/损坏的桶（面向客户端的容错），GC 若沿用同一口径，这些桶对象引用的块会被当孤儿删除（`garbageBucketNames`）。
   - 对象按布局取引用：多副本取 `blocks[].hash`；EC 取 `blocks[].shards[].hash`（EC 整块哈希不一定存在于本地 CAS，只有分片是本地实际存储的块）。
   - 任一 `meta.json` / part 状态解析失败时**整轮放弃且不删任何块**（fail-closed）：损坏的元数据无法判断它引用了什么，宁可暂时不回收。
2. **清扫（逐块持写锁）**：遍历 `cas/`，候选条件为"未被引用且 mtime 早于 `快照点 - 宽限期`"。删除前在 `gcMu` 写锁内重新检查：
   - 该块没有在途写入的 pin；
   - 重新 `Stat` 且 mtime 仍未越过候选条件（写入方在提交元数据前会刷新块 mtime）；
   - 再次确认无引用后才 `Remove`。

**并发安全的三个机制**：

| 机制 | 作用 |
| --- | --- |
| 宽限期（默认 1 小时，`BLINK_GC_GRACE`） | 覆盖"块已落盘、元数据尚未提交"的窗口，以及集群远端提交块的延迟 |
| pin（`pending` 引用计数） | 本进程内 `putBlock` 成功后到元数据提交完成之间，该块不可被删 |
| 提交时 touch（`Chtimes`） | 元数据提交前刷新所引用块的 mtime，且提交与清扫删除互斥；标记阶段看到旧快照也不会误删 |

- **临时文件**：写入临时文件与目标同目录（`<目标>.tmp-<随机>`），崩溃或 SIGKILL 后成为孤儿；启动时清空历史 `tmp/` 目录，每轮 GC 清扫对象目录、分片上传目录、CAS 前缀目录与 `tmp/` 中超过 1 小时的孤儿（SIGKILL 遗留）。
- **分片上传残留**：启动时与每轮 GC 都执行过期会话清理（保留期 7 天）。
- **可回收空间**：通过 `blink_disk_reclaimable_bytes` 指标与 `/readyz` 的 `reclaimable_bytes` 字段暴露。该数值包含宽限期内与 pin 中的未引用块，因此会大于"本轮实际删除的字节"。
- **配置**：`BLINK_GC_INTERVAL`（默认 1 小时，`<=0` 禁用后台回收）与 `BLINK_GC_GRACE`（默认 1 小时，必须为正）。启动后立即跑一轮，随后按间隔运行。

**去重的语义边界**：同一内容被多个对象引用时，删除其中一个对象不会释放空间（其它对象仍引用该块）。这一点必须在文档中明确，避免用户误认为删除立即释放磁盘。

**集群边界**：GC 是**每节点本地**的。协调者写入的块在远端节点上由该节点自己的 GC 回收；删除对象只删除 `meta.json`（集群模式写墓碑），各节点在确认本地 meta 不再引用后回收块。跨节点去重仍不存在，因此同一块在各副本节点各存一份。

## 后台完整性巡检（scrub）

读取时校验只在对象被访问时发现损坏，长期不被读取的冷数据可能坏了很久都无人知晓。后台巡检主动把本节点上的对象逐个读一遍，把"静默损坏"转成可告警的指标与日志。

| 项 | 行为 |
| --- | --- |
| 触发 | 独立 goroutine，按 `--integrity-interval` / `BLINK_INTEGRITY_INTERVAL` 周期执行；默认 24h，`<=0` 禁用 |
| 首轮 | **延迟一个周期**，不在启动时立即执行（避免 Pod 滚动重启反复触发全盘扫描） |
| 顺序 | 逐对象、逐块顺序读取，天然把磁盘读带宽限制在单流水平，避免与前台读竞争 |
| 校验 | 只重算块级 CRC32C，不重算 SHA256；与读取时校验复用同一实现 |
| 缓存 | **绕过** `metaCache` 直接读盘，否则缓存会掩盖 `meta.json` 损坏与陈旧块表 |
| 列举 | 单次 `ListObjects` 取全桶（`ListObjects` 每页都会重扫整个桶，翻页会退化为 O(n²)） |
| 损坏 | 只计数并记录明细（最多 100 条），**不中断**整轮；其余对象继续检查 |
| 并发删除 | 巡检期间消失的对象/桶计入 `skipped`，不报警 |
| 错误 | 仅列举或读取元数据等系统错误让整轮失败；ctx 取消返回部分统计且**不发布**结果 |

**EC 边界**：EC 对象的 `Blocks[].Hash` 是逻辑整块哈希，本地 CAS 通常不存在；真实数据是分散在环上的分片。巡检只校验**本地存在**的分片，缺失分片交给集群反熵修复。否则每个非组员节点都会把同一批健康对象误报为损坏，告警立即失去意义。非 EC 的集群路径中，meta 只提交给拿到全部块的节点，因此本地应能整块校验。

**指标**（描述最近一轮，不是累计值）：

| 指标 | 含义 |
| --- | --- |
| `blink_scrub_last_scanned_objects` | 本轮完成校验的对象数（含损坏对象） |
| `blink_scrub_last_corrupt_objects` | 本轮检出损坏的对象数 |
| `blink_scrub_last_duration_seconds` | 本轮耗时 |
| `blink_scrub_last_completed_timestamp_seconds` | 本轮完成时刻；0 表示尚未完成过巡检 |

**日志**：`scrub_scheduled`（含首轮延迟）、`scrub_completed`（含耗时与计数）、`scrub_corrupt`（逐条损坏明细）、`scrub_failed`、`scrub_disabled`。

## 磁盘容量管理

| 参数 | 默认值 |
| --- | --- |
| 高水位 | 0.90 |
| 低水位 | 0.85 |

- 超过高水位：拒绝新的写入（PUT / 分片上传），返回 `507 InsufficientStorage`。
- **降至低水位以下才恢复接受写入**（滞回区间，避免在阈值附近抖动）。
- **满盘时读与删除必须仍然可用** —— 否则用户无法通过删除释放空间自救。
- 水位与可回收空间通过 `/readyz` 字段与 Prometheus 指标暴露。

**已确认（2026-10-26）**：满盘返回 `507 InsufficientStorage`，`/readyz` 保持 `200` 并暴露水位字段。依据是主流实现的行为：MinIO 与 Dell ECS/ObjectScale 均以 507 表示容量耗尽，AWS 的 `503 SlowDown` 仅表示请求限流；健康检查不把容量耗尽等同于进程未就绪。详见 `docs/design/known-limitations.md`。

## 创新点

以下创新项面向边端 AI 推理的真实负载。**所有未由基准数据支撑的收益均标注为待验证假设，不得作为性能承诺。**

| 创新 | 本版本 | 实现成本 | 验证方式 |
| --- | --- | --- | --- |
| **A. 内容寻址块 + 每块 CRC32C，跨桶/跨 key 天然去重** | ✅ 纳入 | 低（布局自带） | `BenchmarkDedupSecondCopy/1GiB` 断言写入字节数不增长 |
| **B. 分片上传完成时仅串接块表，不重写数据** | ✅ 纳入 | 中 | `BenchmarkCompleteMultipart20GB` 断言耗时与写入量不随对象增长 |
| **C. `sendfile` 零拷贝读路径** | ✅ 纳入（切片 28 修复中间件阻挡，端到端可达） | 低 | `BenchmarkHTTPGetObject`（真实 TCP）与 `BenchmarkGetRangeSequential` 前后对照 |
| **C'. 逐块内核预读提示（`fadvise(WILLNEED)` / `F_RDADVISE`）** | ⚠️ 已实现但默认关闭 | 低 | 冷缓存 A/B 实测无收益、顺序下载场景更慢（见下方「预读实测结论」） |
| **D0. 小对象内容内联进 `meta.json`** | ✅ 纳入（默认 ≤4 KiB，`0` 关闭） | 中 | `BenchmarkGetSmallInline`、`BenchmarkListSmallInline`、`BenchmarkPutSmallInline` 前后对照 |
| **D. 小对象打包为只读 segment（needle 思路）** | ⏸ 本版本不实施（基线已测，见下方评估） | 高 | `BenchmarkPutSmallObject10k`、`BenchmarkList100kObjects` 前后对照 |
| **E. 批量写与非标准 API** | ❌ 不做 | — | 保持"任意 S3 客户端可用"，不引入非标准接口 |
| **F. 预热 / pin 接口** | ❌ 不做 | — | 零拷贝与内核页缓存已使热点模型自然驻留 |
| **F'. TTL bucket（中间结果自动过期）** | ✅ 纳入（切片 18，2026-11-10，仅单机） | 低 | `TestBucketTTL*`、`TestSweepExpired*`、`TestCopyObjectUsesDestinationTTL`、`TestMultipartCompleteAppliesBucketTTL` |

**为什么创新 B 对边缘场景重要**：20 GiB 模型的分片上传若在完成时重写全部数据，在 eMMC/SD 卡上会产生数十 GiB 的额外写入（写放大），显著缩短介质寿命。仅串接块表可将完成操作的开销与对象大小解耦。

**开发纪律**：任何没有前后 benchmark 对照的优化一律回滚。创新 D 因实现成本高，在执行前单独做了基线评估（见后文）。创新 C' 是这条纪律的第一个实际用例：代码已写完，但独立冷缓存对照显示收益为零或为负，因此默认关闭而不是"先合进去再说"。

**预读实测结论（切片 27，2026-11-23）**：在 Linux 容器内用 `drop_caches` 逐次制造冷缓存，模拟"每次 Range 请求重新打开 CAS 块"的真实路径：

| 场景 | 不提示 | `WILLNEED(64 KiB)` | `WILLNEED(到块尾)` |
| --- | --- | --- | --- |
| 单次 64 KiB 冷读（32 次取中位） | 11.65 µs | 10.77 µs | 12.67 µs |
| 清缓存后顺序下载 64 MiB（1024 × 64 KiB，3 轮取中位） | **5.21 ms** | 5.47 ms | 7.54 ms |

单次冷读的差异落在噪声内，而真实负载——顺序下载整个对象——**不提示反而最快**。原因是内核的 readahead 启发式对"同一 slab 内顺序打开的块文件"已经在做预取，用户态再投递 `WILLNEED` 只会把同一批 I/O 重复排进队列；`WILLNEED(到块尾)` 更激进，预取与真实读争抢队列后明显变慢。`RWF_HIPRI`/`POSIX_FADV_SEQUENTIAL` 都不适用于本案（前者需要块设备支持轮询，后者是文件级且读完丢页，会伤害多个对象共享同一 CAS 块时的并发读）。

据此：预读保留为 `--readahead` / `BLINK_READAHEAD` 开关，**默认关闭**，仅作为慢盘/机械盘等未覆盖环境下的可选实验项。这不降低任何门槛——收益从未被证实，因此不上调任何性能预期。

### 创新 D0：小对象内容内联（2026-11-10 落地）

**动机**：边端 AI 负载里大量对象是 4 KiB 以下的配置、prompt 片段、推理结果与
清单。它们走 CAS 时，一次 GET 仍要打开/`Stat` 一个块文件，一次 PUT 要写块文件
再做一次持久化屏障；数据本身只有几 KiB，元数据与文件系统开销占了大头。

**做法**：

- `PutObject` 在 `0 < ExpectedSize <= InlineObjectMaxSize` 时先预读
  `ExpectedSize+1` 字节。长度恰好匹配 → 内容只做 MD5/对象校验和/块哈希计算，
  不写 CAS；长度不符 → `io.MultiReader(prefix, body)` 回退普通流式路径，保持
  原有 `ErrIncompleteBody` 语义。
- 内联对象在 `meta.json` 里新增 `inline_data` 字段（JSON 自动 base64），并保留
  **恰好一个** `BlockDesc`：`Offset=0`、`Length=Size`、`Hash` 为内容的 SHA-256、
  `CRC32C` 为内容的 Castagnoli 校验和。块表因此仍是"内容完整性凭据"的唯一来源，
  读取、巡检、副本校验共用同一套判断。
- 单次原子提交：内联对象只需 `writeFileAtomic(meta.json)` 一次；删除对象即随
  目录释放内容，不产生需要 GC 的 CAS 块。
- ETag 与对象级校验和复用 `StreamBlocksSized` 计算，保证同一份内容无论内联与否
  都得到完全相同的 ETag。
- 作用域仅限单机 `Store.PutObject`。集群写路径由 `cluster/write.go` 自行调用
  `StreamBlocksSized`，不经过该分支；EC 与分片上传也不产生内联对象。
  `clusterReader` 仍按块哈希向副本拉取，遇到内联 meta 会因 CAS 中不存在该块而
  返回 `ErrCorrupt`（响亮失败，不会静默返回空对象）——这是把单机数据目录直接
  接入集群的既有限制，不是本切片的支持范围。

**旧版本兼容**：旧二进制忽略 `layout` 字段，按块表去 CAS 找那个 SHA-256。

- 若同等内容曾以普通块写入并被去重命中，读到完全相同且正确的字节；
- 否则 `copyBlockSegment` 返回 `ErrCorrupt`，不会静默返回空对象。

因此不提升 `FormatVersion`（仍为 1）。这一行为由
`TestInlineOldVersionCompatibility` 覆盖。

**默认值与开关**：服务端默认 `4 KiB`（`--inline-object-max-size` /
`BLINK_INLINE_OBJECT_MAX_SIZE`，`0` 关闭），且不得超过 `inline-threshold`。
store 的 `Options` 零值关闭，避免影响直接调用方与既有测试。

**代价（如实记录）**：内联内容以 base64 存入 `meta.json`，文件按 4/3 膨胀；
LIST 必须读取每个对象的全部元数据，因此内联对象越多、内容越大，LIST 的单次
耗时越高。本机 1000 个 1 KiB 对象 LIST 从 16.1–16.3 ms 升至 18.2–19.1 ms
（+14%～17%），4 KiB 对象为 16.3–16.8 ms → 18.7–19.7 ms（+15%～18%）。收益
与代价的取舍、以及为什么仍默认开启，见 09 文档。

**回滚条件**：内联读写/复制/巡检/副本元数据任一致性测试失败，或内联对象的
ETag 与同一内容的普通对象不一致，或 LIST 回退超过 25%（以
`BenchmarkListSmallCAS` 与 `BenchmarkListSmallInline` 同机对照为准）。

### 创新 D：小对象打包基线评估（2026-11-10，未实施）

**本节回答"要不要做 D"，不实现 D。** 03 文档的开发纪律要求先有基线数据；
数据如下，结论是本版本继续搁置。

**方法**：`BenchmarkPutSmallObject10k`（`test/bench/small_object_bench_test.go`）
向空桶顺序写入 10,000 个内容互不相同的 1 KiB 对象，使用线上默认
`InlineObjectMaxSize=4 KiB`（即创新 D0 生效后的路径），计时包含完整
`PutObject`（两次 fsync + 两次目录同步），不预置文件、不关闭持久化。
LIST 一侧沿用已实现的 `BenchmarkList100kObjects`。

**实测**（2026-11-10，Apple M4 / APFS / Go 1.27.2，`-benchtime=1x`）：

| 指标 | 实测 |
| --- | --- |
| 10,000 × 1 KiB 写入总耗时 | 86.4 s |
| 聚合速率 | 115.7 objects/s |
| 单对象 P50 | 8.8 ms |
| 单对象 P95 / P99 | 10.9 ms / 13.0 ms |
| 单对象平均 | 8.6 ms |

同一分支上 `BenchmarkList100kObjects` 的既有基线为 3.90–4.27 s
（每对象 JSON + 全量扫描），仍远未达到 05 文档的 `< 500 ms` 目标。

**为什么本版本不做**：

1. **瓶颈不在对象数据布局，而在持久化屏障与元数据目录提交。** 1 KiB 对象
   的内容内联后已不写 CAS 块，P50 8.8 ms 主要来自 `meta.json` 原子写与
   目录同步。packing 若仍坚持"每个 PUT 都持久化"，就必须为 segment 追加
   做同等级别的屏障；只有改成"批量刷盘 + 允许丢失最近一批"才可能显著降本，
   那已经是持久性语义的变更，不能当作纯性能优化合入。
2. **LIST 的成本来自逐对象 `meta.json`，打包对象数据本身不消除它。**
   要同时改善 LIST，必须把索引也从每对象文件迁到聚合结构，等于重做元数据
   层（布局、恢复、校验、GC、集群副本一致性全部受影响），成本评估为"高"。
3. **D0 已经把最高频的读路径收益拿到。** 4 KiB 以下对象的 GET 不再打开
   CAS 块，1 KiB GET 延迟此前已下降约两个数量级；继续叠加 D 的边际收益
   不足以抵消其复杂度与崩溃恢复风险。

**重新评估的触发条件**（满足任一即重新立项）：

- 目标硬件（eMMC/SD 卡）上的小对象写入 P50 仍被固定开销主导，且
  `BenchmarkPutSmallObject10k` 显示单对象成本没有随硬件代数改善；
- 10 万对象 LIST 的 `< 500 ms` 目标成为发布阻塞项，且确认瓶颈在元数据
  文件数而非解码 CPU；
- 出现必须支持"每秒数万小对象写入"的明确产品需求。

届时仍需先给出 D 的前后 benchmark 对照，未达标即回滚。

### 创新 F'：TTL bucket（2026-11-10 落地，仅单机）

**动机**：边端 AI 负载有大量"中间结果"—— 模型分片、推理缓存、临时样本、
评测输出。它们的生命周期以分钟/小时计，但依赖客户端自觉删除：客户端崩溃、
任务被抢占或只是忘了清理，数据就会一直占着磁盘。桶级 TTL 把保留策略变成
服务端契约：写入时即确定过期时刻，客户端无需再发删除请求。

**做法**：

- 配置 `bucket=1h,bucket2=24h` 在 `store.Open` 时复制为只读 map。`PutObject`、
  `CopyObject`（按**目标桶**）与 MPU `CompleteMultipartUpload` 在写 `meta.json`
  时计算 `ExpiresAt`（绝对 Unix 秒，`0` 表示永不过期），与 `Modified` 取自
  同一时间点。COPY 从复制时刻起算、MPU 从 Complete 时刻起算，不从源对象
  复制过期时间 —— 写入才是新的保留契约起点。
- **惰性过期**：`OpenObject`、`ListObjects`、COPY 源校验、`DeleteBucket` 判空、
  `If-None-Match` 条件写都把已过期对象视为不存在。正确性不依赖后台任务：
  即使清扫从未运行，客户端也读不到、列不出、复制不走过期数据。
- **后台清扫**（`SweepExpired`，默认每 1 分钟）：`ScanReplicaEntries` 只提供
  候选；真正删除前在 key 锁下**绕过 `metaCache`** 重新读盘，只有磁盘上的
  当前版本仍然过期才删除其元数据目录，否则记为 skipped。这样不会误删扫描
  之后被覆盖写入的新版本。
- **只删元数据目录，不碰 CAS 块**：块可能被其他 key 去重引用，只能由 GC 在
  确认无引用后回收（与 `DeleteObject` 语义一致）。
- **集群模式显式拒绝**：集群写路径由 `cluster` 自行写入副本，不经过
  `Store.PutObject`，无法保证各副本按同一策略过期。`Validate` 在
  `BLINK_CLUSTER_MODE=cluster` 且配置了 TTL 时直接报错，而不是静默不生效。
- 可观测性：`blink_ttl_last_{expired,deleted,skipped,failed}_objects`、
  `blink_ttl_last_duration_seconds`、`blink_ttl_last_completed_timestamp_seconds`
  描述最近一轮清扫；`expired` 包含随后被并发覆盖的候选，`deleted + skipped`
  才等于实际处理数。

**旧版本兼容**：`ExpiresAt` 是 `meta.json` 的可选新增字段
（`json:"expires_at,omitempty"`），不提升 `FormatVersion`（仍为 1）。

- 新二进制读旧元数据：字段缺失 → `0`，按"永不过期"处理，行为与旧版本一致。
- 旧二进制读新元数据：忽略该字段，对象**不会**自动过期且始终可见。
  回滚到旧版本即等于停用 TTL；若需要继续执行保留策略，必须在回滚前
  清理或等待重新升级。

**默认值与开关**：默认不配置任何桶，零开销。`--bucket-ttl` /
`BLINK_BUCKET_TTL` 配置桶级时长；`--ttl-sweep-interval` /
`BLINK_TTL_SWEEP_INTERVAL` 配置清扫周期（默认 `1m`）。`<=0` **只禁用清扫**，
惰性过期仍然生效 —— 这是刻意保留的降级语义：正确性不受影响，只是空间
不会自动释放。

**代价（如实记录）**：

- 清扫每个周期都会完整扫描所有配置了 TTL 的桶，读取全部 `meta.json`，
  I/O 成本与 LIST 同阶。桶大、对象多时，周期性 I/O 会抬升读延迟尾部。
- 过期对象到清扫运行前仍占用元数据目录与块空间；**CAS 块只有在 GC 落地后
  才会释放**。因此本切片解决的是"不可见 + 元数据可回收"，不等于"磁盘立即
  回收"。
- 过期时刻使用主机时钟。集群模式已排除，单机下若系统时钟回拨，过期可能
  推迟（对象继续可见），不会提前删除未到期数据。

**回滚条件**：过期对象在任一读路径（GET/HEAD/LIST/COPY 源/条件写）仍然可见
或可被"复活"；清扫误删未过期对象；COPY 目标或 MPU Complete 的过期时刻起点
与本文档不符；集群模式配置 TTL 未被拒绝；或清扫在 ctx 取消后写入
`LastTTLSweep`（把未完成的一轮当成结论）。

## 分布式扩展点（v0.2.0 已落地）

**v0.1.0 的"预留接缝"大部分只停留在文档，代码中并不存在** —— v0.2.0 从零补齐了这一层，并把预留清单改写为已落地清单。完整设计见 [08 分布式存储设计](./08-distributed-storage.md)。

| 扩展点 | 位置 | 单机行为 | 集群行为 |
| --- | --- | --- | --- |
| `store.Backend` 接口 | `internal/store/backend.go` | `*store.Store` 直接实现，**零额外调用跳转** | `*cluster.Cluster` 实现，内部持有本地 `*store.Store` 作为"副本引擎" |
| `node_id` | `blink-meta.json` | 首次启动生成并持久化 | 由 `BLINK_NODE_ID` 提供，参与 LWW 决胜 |
| 放置 | `internal/cluster/ring.go` | 不参与 | 128 vnode 一致性哈希，`Replicas(key, N)` |
| 块读取 | 块读取路径 | 只读本地 CAS | 本地命中走 `sendfile`（需 writer 透传 `io.ReaderFrom`，见切片 28），未命中经内部接口流式拉取 |
| 元数据版本 | `meta.json` | `obj_version` 单调递增 | HLC `(physical_ms, counter)` + `node_id` 决胜 |
| 配置段 | `internal/config` | `BLINK_CLUSTER_MODE=single`（默认） | `cluster`，启动时强校验 peers/secret/quorum |

**单机模式的零开销要求**：不启动内部端口、不启动修复/反熵 goroutine、不建立任何 Peer 客户端、不改变存储格式与写读路径。接口抽取的性能回退必须 <3%（以 `BenchmarkGetRangeSequential`、`BenchmarkList100kObjects` 前后对照为准）。

**集群模式下的既有局限（沿用，不假装解决）**：

- **CAS 去重是每节点内的**：同一内容落到不同节点仍各存一份。副本数 N 本身已把空间放大 N 倍，这是 S3 级别的冗余代价，不是缺陷。
- **LIST 成本 ×N**：每节点都要扫本机 `meta.json`，集群 LIST 慢于单机（见 05 文档，不承诺 500ms）。
- **块 GC 是每节点本地的**：删除对象只删 meta（集群模式写 tombstone），各节点回收**本机** CAS 中不再被引用的块。跨节点去重不存在，同一内容在不同副本节点各存一份；回收后空间按节点独立释放。

**明确不做**：节点发现、在线成员变更、共识协议（Raft）、跨区域复制、EC 自动换组重编码。

## 验收要求

设计必须给出数据损坏、进程中断、磁盘满和重复写入时的行为；实现必须有恢复测试、并发读写测试和可观测的失败原因。

| 场景 | 要求行为 |
| --- | --- |
| 数据块损坏 | 读取或 scrub 时检出，返回明确错误并记录块哈希，不静默返回错误数据 |
| 进程中断 | 恢复后对象只可能"不存在"或"内容完整"，绝不残缺 |
| 磁盘满 | 写入返回 `507 InsufficientStorage`，临时文件被清理，读与删除仍可用 |
| 重复写入 | 相同内容不重复占用磁盘（去重），且元数据正确指向已存块 |
