package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"time"
)

// diskMeta 是 <data-dir>/blink-meta.json 的内容。
//
// 这个文件唯一的作用是回答"这块盘是什么格式、能不能被本二进制安全地读"。
// 它必须存在的另一个原因：用它区分"空目录"和"别人的目录" ——
// 如果启动时发现目录非空却没有 blink-meta.json，说明用户大概率指错了路径，
// 此时**拒绝启动**远比在里面创建 buckets/ 安全。
type diskMeta struct {
	FormatVersion int       `json:"format_version"`
	CreatedAt     time.Time `json:"created_at"`
	// NodeID 是这块盘的稳定标识。
	//
	// 单节点下它不参与任何判断，只是"留边端分布式入口"的最小一步：
	// 将来多节点共享或迁移数据时，对象 meta.json 里的 node_id 能让
	// 读者判断"这条记录出自哪个节点"，从而决定冲突由谁仲裁（04 文档）。
	// 生成一次后持久化；每次启动重新生成等于没写。
	NodeID string `json:"node_id"`
}

// bucketMeta 是 <bucket>/bucket.json 的内容。
//
// 字段刻意少：桶级配置（版本控制、生命周期、访问策略）本版本均不支持，
// 因此现在只有名字与创建时间；将来加字段时靠 json 的向后兼容自然演进。
type bucketMeta struct {
	Name      string    `json:"name"`
	CreatedAt time.Time `json:"created_at"`
}

// loadDiskMeta 读取磁盘格式版本；文件不存在时返回 (nil, nil)。
func (s *Store) loadDiskMeta() (*diskMeta, error) {
	data, err := readFile(s.fs, joinPath(s.root, metaFileName))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fsErr("读取", metaFileName, err)
	}
	var m diskMeta
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("%w: %s 不是合法 JSON: %v", ErrCorrupt, metaFileName, err)
	}
	return &m, nil
}

// initDiskMeta 首次初始化或校验磁盘格式版本。
func (s *Store) initDiskMeta() error {
	m, err := s.loadDiskMeta()
	if err != nil {
		return err
	}
	if m == nil {
		// 首次初始化：目录必须为空，否则拒绝 —— 见 diskMeta 的说明。
		entries, err := s.fs.ReadDir(s.root)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fsErr("读取目录", s.root, err)
		}
		if len(entries) > 0 {
			return fmt.Errorf("%w: 数据目录 %s 非空但缺少 %s，"+
				"请确认路径是否正确（或清空该目录后重试）",
				ErrCorrupt, s.root, metaFileName)
		}
		id := randHex(16)
		if err := s.writeFileAtomic(joinPath(s.root, metaFileName), mustJSON(diskMeta{
			FormatVersion: formatVersion,
			CreatedAt:     s.now(),
			NodeID:        id,
		})); err != nil {
			return err
		}
		s.nodeID = id
		return nil
	}
	if m.FormatVersion < 1 {
		// 0 等价于"字段缺失"（JSON 零值）：`{}` 或别的系统留下的同名
		// JSON 都会被解到这里。放行等于绕过"这块盘属于 Blink"的唯一凭据，
		// 随后在别人的目录上创建 buckets/ —— 正是 diskMeta 注释里要防的事。
		return fmt.Errorf("%w: %s 的格式版本 %d 无效：合法版本从 1 开始，"+
			"该文件可能来自其它系统或已损坏",
			ErrCorrupt, metaFileName, m.FormatVersion)
	}
	if m.FormatVersion > formatVersion {
		return fmt.Errorf("%w: 磁盘格式版本 %d 高于本二进制支持的 %d，"+
			"请升级 Blink 后再挂载该数据目录",
			ErrCorrupt, m.FormatVersion, formatVersion)
	}
	if m.NodeID == "" {
		// 早期版本写下的数据目录没有 node_id：补一个并落盘。
		// 不能"只放在内存里" —— 那样每次重启 node_id 都会变，
		// 历史对象与新对象的 node_id 分属两套取值，等于没写。
		m.NodeID = randHex(16)
		if err := s.writeFileAtomic(joinPath(s.root, metaFileName), mustJSON(m)); err != nil {
			return err
		}
	}
	s.nodeID = m.NodeID
	return nil
}

// loadBucketMeta 读取桶元数据，优先命中进程内缓存。
//
// 缓存的安全性来自两点：bucket.json 的唯一写入点是 CreateBucket，
// 唯一删除点是 DeleteBucket，两者都会同步更新缓存；且本进程独占数据目录
// （单节点单实例是 01 文档的部署前提），不存在"别的进程改了但缓存不知道"。
// 因此命中缓存的答案与读盘永远一致。
//
// 缓存未命中时先校验桶名：Cache 里只可能有不含控制字符的合法名字（写入点
// 都在 validateBucketName 之后），所以合法名字不受影响；而非法名字若直接
// 拼进路径去 open，会得到 EINVAL 这类 OS 错误，最终以 500 InternalError
// 暴露给客户端 —— 客户端拼错了 URL，不该被当成服务端故障。
//
// 返回的 *bucketMeta 与缓存共享，调用方只读。
func (s *Store) loadBucketMeta(bucket string) (*bucketMeta, error) {
	if m := s.cachedBucketMeta(bucket); m != nil {
		return m, nil
	}
	if err := validateBucketName(bucket); err != nil {
		return nil, err
	}
	data, err := readFile(s.fs, s.bucketMetaPath(bucket))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, ErrBucketNotFound
	}
	if err != nil {
		return nil, fsErr("读取桶元数据", bucket, err)
	}
	m, err := decodeBucketMeta(data, bucket)
	if err != nil {
		return nil, err
	}
	s.cacheBucketMeta(bucket, m)
	return m, nil
}

// decodeBucketMeta 解析并校验 bucket.json。
//
// 桶元数据同样是盘上不可信输入：name 与目录名不一致通常意味着文件被拷贝或
// 目录被改名，created_at 零值会让 ListBuckets 输出 0001-01-01。两者都不影响
// 对象数据，却会让桶的身份与时间线失去意义，统一报 ErrCorrupt。启动时
// healBucketMetas 会据此重建最小元数据（见该函数的注释）。
func decodeBucketMeta(data []byte, bucket string) (*bucketMeta, error) {
	var m bucketMeta
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("%w: 桶 %s 的 %s 不是合法 JSON: %v",
			ErrCorrupt, bucket, bucketMetaFileName, err)
	}
	if m.Name != bucket {
		return nil, fmt.Errorf("%w: 桶 %s 的 %s 记录的名字为 %q",
			ErrCorrupt, bucket, bucketMetaFileName, m.Name)
	}
	if m.CreatedAt.IsZero() {
		return nil, fmt.Errorf("%w: 桶 %s 的 %s 缺少 created_at",
			ErrCorrupt, bucket, bucketMetaFileName)
	}
	return &m, nil
}

// cachedBucketMeta 返回缓存中的桶元数据；未命中返回 nil。
func (s *Store) cachedBucketMeta(bucket string) *bucketMeta {
	s.bucketsMu.RLock()
	defer s.bucketsMu.RUnlock()
	return s.buckets[bucket]
}

// cacheBucketMeta 记录一条已确认存在的桶元数据。
func (s *Store) cacheBucketMeta(bucket string, m *bucketMeta) {
	s.bucketsMu.Lock()
	defer s.bucketsMu.Unlock()
	s.buckets[bucket] = m
}

// dropBucketMeta 让缓存失效，供 DeleteBucket 调用。
func (s *Store) dropBucketMeta(bucket string) {
	s.bucketsMu.Lock()
	defer s.bucketsMu.Unlock()
	delete(s.buckets, bucket)
}

// HTTPMeta 是 S3 的“标准 HTTP 元数据”：随对象持久化，并在 GET/HEAD
// 原样回传的 HTTP 头。与 x-amz-meta-* 用户元数据不同，这些头有协议语义
// （缓存策略、内容编码、浏览器行为），静默丢弃会让 CDN/浏览器与 AI
// 推理客户端拿到与上传时不一致的对象。
//
// 单独成类型是为了让 Put/Copy/MPU 各条路径只搬运一个结构体，
// 避免每加一个头都要在五处复制粘贴。
type HTTPMeta struct {
	CacheControl       string `json:"cache_control,omitempty"`
	ContentDisposition string `json:"content_disposition,omitempty"`
	ContentEncoding    string `json:"content_encoding,omitempty"`
	ContentLanguage    string `json:"content_language,omitempty"`
	// Expires 保留客户端给的 HTTP 日期文本，不解析成 time.Time：
	// 回传必须逐字节一致，且 S3 本身不对该值做语义解释（只做缓存提示）。
	Expires string `json:"expires,omitempty"`
}

// IsZero 报告是否所有标准 HTTP 元数据都为空。
//
// 部分写路径用它决定是否需要对“源对象元数据”做额外处理；空值时
// 序列化也会因此整体省略，不改变已有 meta.json 的体积。
func (m HTTPMeta) IsZero() bool { return m == HTTPMeta{} }

// ObjectMeta 是对象目录下 meta.json 的内容，即 03 文档的字段表。
//
// 导出类型是集群层的需要：副本之间搬运的就是这份结构，集群模块必须能
// 构造、比较并序列化它。单机路径的字段语义没有任何变化。
//
// 块描述**内嵌**在这个文件里，而不是单独的 blocks.bin：一次写入只有一个
// 文件被 rename，因此"对象可见"与"块表完整"必然同时成立。拆成两个文件
// 就需要两次 rename，中间任何一次崩溃都会留下"块表存在但指向一半的块"
// 或反之，恰好破坏 03 文档"任何时刻都不会出现对象存在但内容残缺"的保证。
//
// 代价是元数据随对象增大而增大：4 MiB 块下 1 TiB 对象约 26 万个块描述，
// 按本结构约 30 MB JSON —— 超过 readFile 的 32 MiB 上限，属于已知限制
// （见 known-limitations.md）。v1 的单次 PUT 上限是 5 GiB，约 1300 块、
// 约 150 KB，远在安全范围内。
type ObjectMeta struct {
	Version     int       `json:"version"`
	Key         string    `json:"key"`
	Size        int64     `json:"size"`
	ETag        string    `json:"etag"`
	ContentType string    `json:"content_type"`
	Modified    time.Time `json:"modified"`
	// ExpiresAt 是对象的绝对过期时刻（Unix 秒）；0 表示永不过期。
	//
	// 存绝对时间而不是"TTL 时长"：对象写入后过期时刻就是确定的，
	// 之后修改桶配置只影响新写入的对象，不会让已有对象提前或延后消失。
	// 由服务端按桶级 TTL 在写入时计算（见 ttl.go），不是客户端可设置的
	// 响应头 —— 本版本不实现 S3 Lifecycle API（02 文档）。
	//
	// 可选新增字段，不提升 format_version：旧二进制读到新 meta.json
	// 会忽略它，新二进制读到旧 meta.json 得到 0，按"永不过期"处理。
	ExpiresAt int64 `json:"expires_at,omitempty"`
	// UserMeta 原样保存 x-amz-meta-* 的值。
	UserMeta map[string]string `json:"user_meta,omitempty"`
	// HTTPMeta 保存 S3 的“标准 HTTP 元数据”（Cache-Control 等），
	// GET/HEAD 原样回传。字段为空时序列化会整体省略。
	//
	// 匿名内嵌让 JSON 保持扁平，旧二进制读到新 meta.json 会忽略这些
	// 未知字段，新二进制读到旧 meta.json 得到零值 —— 与其它可选字段
	// 一样不提升 format_version。
	HTTPMeta
	// Blocks 是**有序**块描述列表：顺序即对象内容的顺序。
	Blocks []BlockDesc `json:"blocks"`
	// Checksum 是客户端声明的对象级校验和（base64）；未声明时为空。
	// 它是 base64 文本而非二进制，因为回传时要逐字节还原客户端的值。
	Checksum string `json:"checksum,omitempty"`
	// ChecksumAlgorithm 必须与 Checksum 同时记录，否则 ChecksumMode
	// 无法知道这个值是哪种算法算出来的（03 文档）。
	ChecksumAlgorithm string `json:"checksum_algorithm,omitempty"`
	// ChecksumType 记录 FULL_OBJECT 还是 COMPOSITE（分片上传才可能非空）。
	//
	// 必须与 Checksum 一起回传：同名头在两种类型下的值格式不同
	// （COMPOSITE 带 "-N" 后缀），客户端要据此判断该用哪种方式复算。
	ChecksumType string `json:"checksum_type,omitempty"`
	// NodeID 是写入该版本的节点标识（见 diskMeta.NodeID）。
	NodeID string `json:"node_id"`
	// ObjVersion 是同一 key 的覆盖写计数，从 1 开始。
	//
	// 单节点下它只用于观测"这个 key 被覆盖过几次"，但它同时是
	// 分布式场景判断"哪份更新"的依据，因此 v1 就开始记录。
	ObjVersion uint64 `json:"obj_version"`
	// Deleted 标记这是一条删除墓碑（tombstone），而不是一个仍在的对象。
	//
	// 集群删除不能直接抹掉各节点的 meta：删除时不可达的节点恢复后会
	// 带着旧副本回来，"对象被删了又出现"是最难向用户解释的一类错误。
	// 墓碑保留 (ObjVersion, NodeID) 这组版本信息，任何比它旧的写回都会
	// 被 PutReplicaMeta 拒绝，因此旧副本无法复活。
	//
	// 墓碑只有版本，没有内容：Size=0、Blocks 为空、ETag/ContentType 为空。
	// 物理回收由后续切片的确定性 owner 在确认全副本不旧于墓碑后完成。
	Deleted bool `json:"deleted,omitempty"`
	// Layout 标记对象的数据布局："" 或 "replica" 为多副本，"ec" 为纠删码，
	// "inline" 表示内容直接内联在 InlineData 中。
	//
	// 空字符串是多副本的历史写法，必须继续接受：升级前写入的对象没有
	// 这个字段，读到它们不能报错。
	Layout string `json:"layout,omitempty"`
	// InlineData 是内联对象的完整内容，仅 Layout==LayoutInline 时非空。
	//
	// 为什么值得把数据放进元数据文件：块文件与 meta.json 各自需要一次
	// write+fsync+rename+dirsync，小对象的一半持久化成本花在"数据文件"
	// 上；合并后对象由一次 rename 提交，块文件那一次完全消失。
	// 代价是 meta.json 变大（base64 膨胀 4/3），LIST 读取量随之增加 ——
	// 默认上限刻意压到 4 KiB，见 docs/03 的基准与取舍说明。
	//
	// 内联对象仍然保留**恰好一个** BlockDesc（Hash 是内容的 SHA-256）。
	// 旧二进制不认识 "inline" 布局，会按块表去 CAS 找这个哈希：命中说明
	// 同等内容曾经以普通块写入过，读到的是完全相同的字节；未命中则明确
	// 返回 ErrCorrupt，而不是把空内容当成合法对象。因此不需要提升
	// format_version —— 失败是显式的，绝不会静默给出错误数据。
	InlineData []byte `json:"inline_data,omitempty"`
	// EC 仅在 Layout==LayoutEC 时非空，记录分片组与 (k,m) 参数。
	//
	// 同一对象的所有块共享同一个分片组：块是独立编码的，但落到哪
	// k+m 个节点由对象 key 的环位置一次决定，避免逐块重算放置。
	EC *ECLayout `json:"ec,omitempty"`
	// Parts 记录分片上传产生的分片边界，供 GetObject/HeadObject 的
	// `partNumber` 子资源定位。只有 CompleteMultipartUpload 写入的对象
	// 才有；PutObject 与 CopyObject 产生的对象为 nil。
	//
	// 偏移刻意不落盘，按 Size 的累计和推导：同一事实存两份，任何一次
	// 不一致都会让 partNumber 返回错误区间。
	Parts []PartDesc `json:"parts,omitempty"`

	// 说明：这是可选新增字段，不提升 format_version。旧二进制读到新
	// meta.json 会忽略未知字段，新二进制读到旧 meta.json 得到 nil，
	// 按"非分片对象"处理。
}

// PartDesc 是一个分片在对象内的长度描述（编号 + 长度）。
//
// 字段名刻意短：10000 个分片时每个约 30 字节 JSON，整体仍远低于
// 元数据 32 MiB 的读取上限。
type PartDesc struct {
	Number int   `json:"number"`
	Size   int64 `json:"size"`
	// Checksum 是该分片自身的校验和（base64），仅当会话声明了
	// ChecksumAlgorithm 时存在。GetObjectAttributes 的 ObjectParts 需要
	// 逐片回传；只存对象级校验和无法还原分片值（COMPOSITE 是二次哈希）。
	//
	// 可选新增字段，不提升 format_version：旧二进制忽略它，新二进制读到
	// 旧 meta.json 得到空串，按"该分片未记录校验和"处理。
	Checksum string `json:"checksum,omitempty"`
}

// 数据布局常量。
const (
	// LayoutReplica 是显式多副本布局；空字符串含义相同。
	LayoutReplica = "replica"
	// LayoutEC 是纠删码布局。
	LayoutEC = "ec"
	// LayoutInline 表示对象内容内联在 meta.json 中（见 InlineData）。
	LayoutInline = "inline"
)

// ECLayout 描述一个 EC 对象的分片组。
type ECLayout struct {
	K int `json:"k"`
	M int `json:"m"`
	// Group 是 shard 组：长度必须为 K+M，下标即 shard 序号。
	//
	// 下标固定意味着"第 i 片"由 meta 决定而非节点自报：同一块的所有
	// 分片长度相同，重建时按 present 标记取任意 K 片即可，但修复必须
	// 知道缺的是哪一片，因此组顺序是元数据的一部分。
	Group []string `json:"group"`
}

// objectMeta 是包内沿用的短名。用别名而不是第二个结构体：
// 两者必须是同一个类型，否则读写路径会在编译期就被迫区分两份定义。
type objectMeta = ObjectMeta

// BlockDesc 描述对象中的一个块。
//
// Hash 既是 CAS 的定位键，也是完整性凭据：读取时重算内容哈希与它比对，
// 就能发现"文件还在但内容变了"（03 文档的"完整性自校验"）。
type BlockDesc struct {
	Hash   string `json:"hash"`
	Offset int64  `json:"offset"`
	Length int64  `json:"length"`
	// CRC32C 是块内容的 Castagnoli 校验和，供后台 scrub 快速比对。
	//
	// 与 Hash 并存不是冗余：SHA256 用于"内容就是它宣称的东西"（安全性），
	// CRC32C 用于"盘上的位没翻转"（可廉价全量重算，有硬件指令）。
	CRC32C uint32 `json:"crc32c"`
	// Shards 仅 EC 布局下非空，长度必须为 K+M。
	//
	// 每个分片单独作为 CAS 块存放：Hash 是分片内容哈希，修复搬运与
	// 去重复用块层能力；BlockDesc.Hash 仍是整块哈希，用于重建后校验。
	Shards []ShardDesc `json:"shards,omitempty"`
}

// ShardDesc 描述 EC 块的一个分片。
type ShardDesc struct {
	Hash   string `json:"hash"`
	Length int64  `json:"length"`
	CRC32C uint32 `json:"crc32c"`
}

// loadObjectMeta 读取对象元数据；对象不存在时返回 ErrNoSuchKey。
//
// 调用方若需要区分"桶不存在"，必须先自己确认桶存在 —— 本函数只看
// 对象路径，桶缺失时同样会得到 fs.ErrNotExist，进而报 ErrNoSuchKey。
func (s *Store) loadObjectMeta(bucket, key string) (*objectMeta, error) {
	ck := metaCacheKey{bucket: bucket, key: key}
	if m, ok := s.metaCache.get(ck); ok {
		return m, nil
	}
	m, err := s.readObjectMetaAt(s.objectMetaPath(bucket, key))
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil, ErrNoSuchKey
	case err != nil:
		return nil, fsErr("读取对象元数据", key, err)
	}
	s.metaCache.put(ck, m)
	return m, nil
}

// readObjectMetaAt 按路径读取并解析对象元数据，不做"不存在 → ErrNoSuchKey"的
// 翻译：LIST 遍历时"meta 不见了"只是并发删除，不是客户端错误。
//
// 文件不存在时返回的错误满足 errors.Is(err, fs.ErrNotExist)，由调用方决定
// 语义；解析失败一律是 ErrCorrupt —— 损坏绝不回落成"不存在"。
func (s *Store) readObjectMetaAt(path string) (*objectMeta, error) {
	data, err := readFile(s.fs, path)
	if err != nil {
		return nil, err
	}
	return decodeObjectMeta(data, path)
}

// decodeObjectMeta 把 meta.json 的字节解析成结构自洽的元数据。
//
// 单独抽成纯函数是为了让模糊测试直接喂字节：盘上的 meta.json 同样不可信，
// 每个分支都必须"拒绝而不崩溃"，fuzz 能把 panic 从进程崩溃降级成一次失败。
//
// name 只用于错误信息（文件路径或 fuzz 标记），不参与判断。
func decodeObjectMeta(data []byte, name string) (*objectMeta, error) {
	var m objectMeta
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("%w: 对象元数据 %s 不是合法 JSON: %v", ErrCorrupt, name, err)
	}
	// 解析通过不代表结构自洽：块表被截断时 JSON 仍然合法，读路径却会按
	// 留下的块少写一段后"正常"返回，HTTP 层只表现为连接被截断。在入口
	// 拦住它，把静默短读变成可诊断的 ErrCorrupt（GC/巡检同样受益）。
	if err := validateLocalMeta(&m); err != nil {
		return nil, fmt.Errorf("%w: 对象元数据 %s 结构不自洽: %v", ErrCorrupt, name, err)
	}
	return &m, nil
}

// validateLocalMeta 校验本地盘上元数据与内容正确性相关的结构。
//
// 不要求 node_id、obj_version、ETag 等字段：它们影响集群冲突裁决与响应头，
// 不影响"块表指向哪里、读出多少字节"。GC 与巡检也走这个入口，缺字段不应
// 让整轮回收 fail-closed。
func validateLocalMeta(m *objectMeta) error {
	if m.Size < 0 {
		return fmt.Errorf("%w: 对象大小 %d 为负", ErrCorrupt, m.Size)
	}
	// 墓碑只有版本，没有内容；误带内容说明元数据被拼接或写坏。
	if m.Deleted {
		if m.Size != 0 || len(m.Blocks) != 0 || len(m.Parts) != 0 {
			return fmt.Errorf("%w: 删除墓碑不应携带内容（size=%d，blocks=%d，parts=%d）",
				ErrCorrupt, m.Size, len(m.Blocks), len(m.Parts))
		}
		return nil
	}
	if m.Layout == LayoutInline {
		if err := validateInlineMeta(m); err != nil {
			return err
		}
	}
	switch m.Layout {
	case "", LayoutReplica, LayoutInline:
		if err := validateBlockTable(m); err != nil {
			// 块哈希格式错误在局部是 ErrInvalidBlock（面向调用方参数的分类），
			// 但落盘元数据里出现它只可能是损坏。
			return fmt.Errorf("%w: %v", ErrCorrupt, err)
		}
		if err := validateParts(m); err != nil {
			return err
		}
		return validateECMeta(m)
	case LayoutEC:
		// EC 元数据只由集群写路径落盘，入站时已由 validateReplicaMeta
		// 完整校验；单机读路径不产生也不消费 EC 对象。这里不重复校验，
		// 避免把 08 的职责耦合进单机读路径（边界见 03 文档）。
		return nil
	default:
		return fmt.Errorf("%w: 未知数据布局 %q", ErrCorrupt, m.Layout)
	}
}

// mustJSON 序列化元数据。
//
// 元数据都是本包自己构造的简单结构，序列化不可能失败；
// 真要失败（例如含 NaN）也是编程错误，panic 好过返回一个"看起来成功"的空文件。
func mustJSON(v any) []byte {
	data, err := json.Marshal(v)
	if err != nil {
		panic("store: 元数据序列化失败: " + err.Error())
	}
	return data
}

// maxMetaBytes 是元数据文件的读取上限。32 MiB 远超任何合法元数据，
// 只用来拦住损坏盘上的超大文件，避免读完才发现异常。
const maxMetaBytes = 32 << 20

// readFile 是读取小文件的辅助函数（元数据都是小文件，一次性读入最简单）。
func readFile(fsys FileSystem, path string) ([]byte, error) {
	f, err := fsys.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	// 多读 1 字节用来区分"恰好等于上限"与"超过上限"：判定超限必须
	// 真的看到第 maxMetaBytes+1 个字节，否则边界上的文件会被误杀。
	out, err := io.ReadAll(io.LimitReader(f, maxMetaBytes+1))
	if err != nil {
		return nil, err
	}
	if len(out) > maxMetaBytes {
		return nil, fmt.Errorf("%w: 元数据文件 %s 超过 %d 字节上限", ErrCorrupt, path, maxMetaBytes)
	}
	return out, nil
}
