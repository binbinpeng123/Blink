package store

import (
	"errors"
	"fmt"
	"io/fs"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// Options 是打开存储的配置。
type Options struct {
	// Root 是数据目录。不存在时自动创建；非空但缺格式文件时拒绝打开。
	Root string
	// FsyncPolicy 为 "always"（默认）或 "meta"，见 fsyncPolicy。
	FsyncPolicy string
	// BlockSize 是大对象的切块大小，零值取 4 MiB。
	BlockSize int64
	// InlineThreshold 是小对象免分片阈值，零值取 64 KiB；
	// 显式赋 0 之外的负值视为禁用小对象快路径。
	InlineThreshold int64
	// InlineObjectMaxSize 是"内容内联"的对象大小上限，零值或负值关闭。
	//
	// 开启后，声明长度不超过该值且实际长度一致的对象，内容直接写进
	// meta.json，不再写 CAS 块文件：一次 rename 同时提交数据与元数据，
	// 省掉块文件的 write+fsync+rename+dirsync，也省掉一次 CAS 查找。
	// 上限必须不大于 InlineThreshold（最终也不大于 BlockSize），否则
	// 一个对象会跨越多个块，内联就失去"单块"这一前提。
	//
	// 零值关闭是刻意的：既有测试与直接使用 store 包的调用方行为不变；
	// 服务端由 config 显式设置默认值。
	InlineObjectMaxSize int64
	// BucketTTL 是按桶配置的对象存活时长；nil 或空表示不启用 TTL。
	//
	// 写入时换算成绝对过期时刻存进 meta.json（ExpiresAt）。读取、LIST、
	// COPY 源检查与删桶判空都把已过期的对象视为不存在；后台
	// SweepExpired 负责回收过期对象的元数据目录（CAS 块仍由 GC 回收）。
	//
	// 只对单机模式生效：集群写路径不经过 Store.PutObject，无法保证每个
	// 副本按同一策略过期，config 层在集群模式下显式拒绝该配置。
	BucketTTL map[string]time.Duration
	// Now 可注入时间源，便于测试断言 mtime；为零值时用 time.Now。
	Now func() time.Time
	// FS 可注入文件系统实现，用于故障注入测试；为零值时用真实文件系统。
	FS FileSystem
	// VerifyOnRead 开启读取时逐块校验（CRC32C）。
	//
	// 默认关闭：校验要把数据读进用户态，与 sendfile 零拷贝互斥，
	// 关闭时吞吐最高（见 03 文档"校验读 vs 零拷贝读"）。
	// 打开后只读路径多一次 CRC 计算，换"绝不把损坏数据发给客户端"。
	VerifyOnRead bool
	// Readahead 在读取 CAS 块前给内核一个预读提示（创新 C' 的尝试）。
	//
	// 这是纯提示：不支持的平台或包装层拿不到 fd 时静默跳过，读路径
	// 语义完全不变。零值关闭，服务端也默认关闭 —— 冷缓存实测里它没有
	// 收益、顺序下载反而更慢（docs/reviews/09），保留只为了能在慢盘上
	// 重新验证。
	Readahead bool
	// HighWatermark 是拒绝写入的已用率上限；<=0 表示禁用容量保护。
	HighWatermark float64
	// LowWatermark 是恢复接受的已用率下限，必须小于 HighWatermark。
	LowWatermark float64
	// DiskSpace 测量根目录所在文件系统的容量；nil 时用 syscall.Statfs。
	DiskSpace DiskSpace
	// GCGrace 是 CAS 块在"未被任何元数据引用"之后仍保留的时间。
	//
	// 必须为正：宽限期覆盖"块已落盘、引用它的 meta.json 尚未提交"的窗口，
	// 以及集群远端节点的提交延迟。零值取默认 1 小时，负值拒绝启动。
	GCGrace time.Duration
}

// Store 是对象存储引擎的入口。
//
// 并发模型：写路径按对象加锁（见 lock.go），元数据读取无锁 ——
// 因为所有元数据更新都是"整体替换"的原子改名，读者要么看到旧版本、
// 要么看到新版本，不可能看到中间态。
type Store struct {
	root  string
	fs    FileSystem
	fsync fsyncPolicy
	now   func() time.Time

	blockSize       int64
	inlineThreshold int64
	// inlineObjectMax 见 Options.InlineObjectMaxSize；0 表示关闭。
	inlineObjectMax int64
	// verifyOnRead 见 Options.VerifyOnRead。只读，不需要同步。
	verifyOnRead bool
	// readahead 见 Options.Readahead；只读，不需要同步。
	readahead bool
	// disk 是容量水位状态；为 nil 表示未启用容量保护。
	disk *diskState
	// nodeID 是这块盘的稳定标识，写进每个对象的 meta.json。
	//
	// 单节点场景下它看似多余，但留的是分布式入口：多节点共享/迁移数据时，
	// "这条元数据是哪个节点写的"决定了冲突解决由谁仲裁（04 文档）。
	// 生成后必须稳定 —— 每次启动重新生成会让历史对象的 node_id 失去意义。
	nodeID string
	// cleanupErr 记录启动时非致命清扫的失败，供前端日志/诊断读取。
	// 不让它阻塞 Open：见 Open 里的说明。
	cleanupErr error

	// buckets 缓存已确认存在的桶元数据，见 loadBucketMeta。
	//
	// 每个对象请求都要先回答"桶在不在"，而桶元数据只在建桶时写一次。
	// 不缓存的话，一次 Range 读要打开并解析两个 JSON 文件（bucket.json
	// + meta.json）才能碰到数据块 —— 桶那一份纯属重复劳动。
	//
	// 只缓存成功结果、不做负缓存：桶被删掉后每次请求仍会读盘，
	// 但删除桶是运维动作，频率低到不值得为它引入失效竞态。
	bucketsMu sync.RWMutex
	buckets   map[string]*bucketMeta

	// cors 缓存已加载的桶级 CORS 配置。
	//
	// 与 buckets 分开持锁：CORS 配置的读取频率比桶元数据低，但更新
	// （PutBucketCORS）是整份替换，独立缓存让更新不必等待所有桶元数据读者。
	// 缓存只保存成功加载的结果；未配置的桶每次仍读盘（负缓存需要额外的
	// 失效协议，而"桶没配 CORS"是常态，读一次 ENOENT 的代价可以接受）。
	corsMu sync.RWMutex
	cors   map[string]*CORSConfiguration

	// metaCache 缓存对象元数据，见 metacache.go。
	//
	// 与 buckets/cors 一样只缓存成功结果；所有写路径（PutObject、
	// CompleteMultipartUpload、PutReplicaMeta、Delete*）在元数据变化后
	// 立即更新或失效对应条目。
	metaCache *objectMetaCache

	// bucketTTL 是 Open 时复制进来的桶级 TTL，之后只读，无需加锁。
	bucketTTL map[string]time.Duration

	locks *keyLocker

	// bucketLocks 协调桶的生命周期与桶内写入：建/删桶持写锁，所有可能
	// 在桶目录下新建文件的写路径持读锁。没有它时，DeleteBucket 判空与
	// RemoveAll 之间的窗口可以插入一次 PutObject，后者重建桶目录，
	// 留下"无 bucket.json 却含对象"的孤儿目录 —— 同名重建后旧对象复活。
	bucketLocks *keyRWLocker

	// lastScrub 保存最近一轮成功完成的全量完整性巡检摘要，见 integrity.go。
	// 用 atomic.Pointer 而不是互斥锁：写方每 24 小时一次，读方是 /metrics
	// 抓取，二者都不值得为一次指针读去抢锁。
	lastScrub atomic.Pointer[ScrubStats]

	// lastTTLSweep 保存最近一轮成功完成的过期对象清扫摘要，见 ttl.go。
	// 与 lastScrub 同理：写方是低频后台任务，读方是 /metrics 抓取。
	lastTTLSweep atomic.Pointer[TTLSweepStats]

	// GC 状态，见 gc.go。
	//
	// gcMu 的读写顺序是并发正确性的核心：写路径持读锁 pin 块并刷新 mtime，
	// 清扫阶段持写锁删除，因此"pin 一个正在被检查的块"与"删除它"不会交错。
	gcMu sync.RWMutex
	// pending 记录本进程内已落盘但尚未被元数据引用的块（hash → 引用计数）。
	// 由 pendingMu 保护；gcMu 写锁下读取它，见 isPinned。
	pendingMu sync.Mutex
	pending   map[string]int
	// gcRunMu 防止后台 GC 与手工 SweepGarbage 并发执行（两轮标记会互相
	// 看不到对方的 pin，虽然宽限期兜底，但没必要冒这个风险）。
	gcRunMu sync.Mutex
	gcGrace time.Duration
	// reclaimable 是最近一轮扫描中"未被引用"的块字节数（含宽限期与 pin 中）。
	reclaimable atomic.Int64
}

// CleanupError 返回启动时清扫失败的详情（没有失败则为 nil）。
func (s *Store) CleanupError() error { return s.cleanupErr }

// 默认参数。与 config 的默认值保持一致，但存储层不依赖 config ——
// 它可能被别的协议前端复用，因此自带兜底。
const (
	defaultBlockSize       = 4 << 20 // 4 MiB
	defaultInlineThreshold = 64 << 10
)

// Open 打开或初始化数据目录。
func Open(opt Options) (*Store, error) {
	if strings.TrimSpace(opt.Root) == "" {
		return nil, errors.New("store: 必须指定数据目录")
	}
	fsys := opt.FS
	if fsys == nil {
		fsys = OSFS()
	}
	now := opt.Now
	if now == nil {
		now = time.Now
	}

	policy := fsyncAlways
	switch opt.FsyncPolicy {
	case "", "always":
		policy = fsyncAlways
	case "meta":
		policy = fsyncMeta
	default:
		return nil, fmt.Errorf("store: 未知的 fsync 策略 %q（可选 always / meta）", opt.FsyncPolicy)
	}

	blockSize := opt.BlockSize
	if blockSize <= 0 {
		blockSize = defaultBlockSize
	}
	inline := opt.InlineThreshold
	if inline == 0 {
		inline = defaultInlineThreshold
	}
	// 负值表示显式关闭小对象快路径（测试与极端内存受限场景用）。
	if inline < 0 {
		inline = 0
	}
	gcGrace := opt.GCGrace
	switch {
	case gcGrace < 0:
		return nil, fmt.Errorf("store: GC 宽限期 %v 不能为负", gcGrace)
	case gcGrace == 0:
		gcGrace = defaultGCGrace
	}

	if inline > blockSize {
		// 阈值越过块边界没有意义：一个块之内已经没有"再分片"可言。
		// 宁可拒绝启动，也不静默截断成 blockSize —— 那会让运维以为
		// 自己配的值生效了（与 fsync 策略的校验同一个理由）。
		return nil, fmt.Errorf("store: 内联阈值 %d 大于块大小 %d", inline, blockSize)
	}
	inlineObjectMax := opt.InlineObjectMaxSize
	if inlineObjectMax < 0 {
		inlineObjectMax = 0
	}
	if inlineObjectMax > inline {
		// 内容内联要求"一个对象恰好一个块"：上限越过阈值或块边界后，
		// 对象会被切成多个块，把多块内容塞进 meta 只会制造两套块语义。
		return nil, fmt.Errorf("store: 内联对象上限 %d 大于小对象阈值 %d",
			inlineObjectMax, inline)
	}

	// 复制一份 TTL 配置：调用方在 Open 之后修改自己的 map 不应改变
	// 运行中 Store 的行为（并发读写 map 还会直接 panic）。
	var bucketTTL map[string]time.Duration
	for bucket, ttl := range opt.BucketTTL {
		if err := validateBucketName(bucket); err != nil {
			return nil, fmt.Errorf("store: bucket-ttl 中的桶名 %q 非法: %w", bucket, err)
		}
		if ttl <= 0 {
			return nil, fmt.Errorf("store: bucket-ttl 中桶 %s 的时长 %v 必须为正数", bucket, ttl)
		}
		if bucketTTL == nil {
			bucketTTL = make(map[string]time.Duration, len(opt.BucketTTL))
		}
		bucketTTL[bucket] = ttl
	}

	s := &Store{
		root:            opt.Root,
		fs:              fsys,
		fsync:           policy,
		now:             now,
		blockSize:       blockSize,
		inlineThreshold: inline,
		inlineObjectMax: inlineObjectMax,
		bucketTTL:       bucketTTL,
		verifyOnRead:    opt.VerifyOnRead,
		readahead:       opt.Readahead,
		buckets:         make(map[string]*bucketMeta),
		cors:            make(map[string]*CORSConfiguration),
		metaCache:       newObjectMetaCache(defaultMetaCacheBytes, defaultMetaCacheEntries),
		locks:           newKeyLocker(),
		bucketLocks:     newKeyRWLocker(),
		pending:         make(map[string]int),
		gcGrace:         gcGrace,
	}

	// 水位只在启用时校验；high<=0 表示明确关闭容量保护。
	if opt.HighWatermark > 0 {
		if opt.HighWatermark > 1 {
			return nil, fmt.Errorf("store: 高水位 %v 必须落在 (0, 1] 区间", opt.HighWatermark)
		}
		if opt.LowWatermark <= 0 || opt.LowWatermark >= opt.HighWatermark {
			return nil, fmt.Errorf("store: 低水位 %v 必须落在 (0, %v) 区间",
				opt.LowWatermark, opt.HighWatermark)
		}
		s.initDisk(opt.HighWatermark, opt.LowWatermark, opt.DiskSpace)
	}

	if err := s.fs.MkdirAll(s.root, dirPerm); err != nil {
		return nil, fsErr("创建数据目录", s.root, err)
	}
	if err := s.initDiskMeta(); err != nil {
		return nil, err
	}
	for _, d := range []string{bucketsDirName, casDirName, tmpDirName, multipartDirName} {
		if err := s.fs.MkdirAll(joinPath(s.root, d), dirPerm); err != nil {
			return nil, fsErr("创建目录", d, err)
		}
	}
	// 启动清扫：上次运行中途失败的残留临时文件一律丢弃。
	if err := s.cleanTmp(); err != nil {
		return nil, fsErr("清理临时目录", tmpDirName, err)
	}
	// 再回收过期/残缺的分片上传。放在 cleanTmp 之后：清扫本身可能
	// 写临时文件，先收拾干净再动长期状态。
	//
	// 清扫失败只记录不阻塞启动：一块盘上"有些过期分片没删掉"不影响
	// 任何已有对象的正确性，而拒绝启动会让整个服务不可用。
	if err := s.cleanExpiredUploads(); err != nil {
		s.cleanupErr = err
	}
	// 崩溃恢复第 4 步：自愈必须在对外服务前完成。缺失/损坏的 bucket.json
	// 会让该桶从 ListBuckets 里消失，而 GC 标记阶段过去复用同一口径，
	// 会把桶内对象引用的块当孤儿回收。
	if err := s.healBucketMetas(); err != nil {
		return nil, err
	}
	return s, nil
}

// healBucketMetas 为缺失或损坏的 bucket.json 重建最小元数据。
//
// "损坏"包括结构不自洽（name 与目录名不符、created_at 零值）：重建会用目录名
// 与当前时间覆盖，原始创建时间随之丢失 —— 这是有意的取舍，坏掉的桶身份没有
// 保留价值，而桶内对象必须继续可读。
//
// 只读 buckets/ 目录与各桶的 bucket.json，不遍历对象，启动代价与桶数量
// 而非对象数量相关。目录名必须通过 S3 桶名校验：buckets/ 下出现的
// 意外目录不应被"治好"成一个可访问的桶。
func (s *Store) healBucketMetas() error {
	entries, err := s.fs.ReadDir(joinPath(s.root, bucketsDirName))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fsErr("读取 buckets 目录", bucketsDirName, err)
	}
	for _, e := range entries {
		if !e.IsDir() || validateBucketName(e.Name()) != nil {
			continue
		}
		_, err := s.loadBucketMeta(e.Name())
		if err == nil {
			continue
		}
		// 只重建"文件没了"与"内容读不懂"。权限/IO 错误重建成一份空元数据
		// 会把可诊断的故障变成静默覆盖。
		if !errors.Is(err, ErrBucketNotFound) && !errors.Is(err, ErrCorrupt) {
			return err
		}
		meta := bucketMeta{Name: e.Name(), CreatedAt: s.now().UTC()}
		if err := s.writeFileAtomic(s.bucketMetaPath(e.Name()), mustJSON(meta)); err != nil {
			return fsErr("重建桶元数据", e.Name(), err)
		}
		s.cacheBucketMeta(e.Name(), &meta)
	}
	return nil
}

// Root 返回数据目录。
func (s *Store) Root() string { return s.root }

// bucketNameRe 是 S3 bucket 命名规则。
//
// 3–63 字符，仅小写字母、数字、点、连字符，且必须字母或数字开头结尾。
// 点号合法但会让 TLS 通配符证书失效，这里仍接受 —— 与 AWS 一致。
var bucketNameRe = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)

// maxKeyBytes 是对象 key 的长度上限（UTF-8 字节）。
// 与 AWS 一致：1024 字节。
const maxKeyBytes = 1024

// ValidateBucketName 校验 bucket 名。
//
// 集群层在发起跨节点请求之前必须先做与单机相同的校验：非法名字不该被
// 广播到整个集群，也不该在远端被拒绝后才以 500 的形式暴露出来。
func ValidateBucketName(name string) error {
	return validateBucketName(name)
}

// validateBucketName 校验 bucket 名。
func validateBucketName(name string) error {
	if !bucketNameRe.MatchString(name) {
		return ErrInvalidBucketName
	}
	// 连续的点会与目录遍历语义混淆（".."), 显式拒绝。
	if strings.Contains(name, "..") {
		return ErrInvalidBucketName
	}
	// xn-- 是 IDNA 的 punycode 前缀：AWS 保留它给国际化域名，
	// 普通 bucket 不得使用，否则可能与域名混淆。
	if strings.HasPrefix(name, "xn--") {
		return ErrInvalidBucketName
	}
	// 形如 192.168.1.1 的名字是合法 DNS 但 AWS 禁止，
	// 因为它会让 bucket 名与主机名歧义。只拒绝真正的点分四段 IPv4：
	// "123"、"1.2.3" 这类纯数字名 AWS 是接受的。
	if isIPv4(name) {
		return ErrInvalidBucketName
	}
	return nil
}

// isIPv4 判断 s 是否是点分四段的 IPv4 字面量。
//
// 与 net.ParseIP 的宽松度一致：每段 0–255、不允许前导零（"01" 不是合法段，
// net.ParseIP 同样拒绝）。不用 net.ParseIP 是为了避免它对 IPv6 的接受度
// 与 bucket 名规则混淆。
func isIPv4(s string) bool {
	parts := strings.Split(s, ".")
	if len(parts) != 4 {
		return false
	}
	for _, p := range parts {
		if len(p) == 0 || len(p) > 3 {
			return false
		}
		if len(p) > 1 && p[0] == '0' {
			return false
		}
		n := 0
		for i := 0; i < len(p); i++ {
			if p[i] < '0' || p[i] > '9' {
				return false
			}
			n = n*10 + int(p[i]-'0')
		}
		if n > 255 {
			return false
		}
	}
	return true
}

// validateKey 校验对象 key。
func validateKey(key string) error {
	if key == "" {
		return ErrInvalidKey
	}
	if len(key) > maxKeyBytes {
		return ErrInvalidKey
	}
	// 非法 UTF-8 必须在入口拒绝：key 既进 JSON 元数据，又参与对象目录名的
	// 哈希。JSON 编码会把非法字节替换成 U+FFFD，读回时 key 与目录名不再
	// 互相印证，LIST 会把整个桶判成数据损坏（500）—— 一次非法写入污染
	// 整个桶的列举，代价远高于在写入口返回 400。
	if !utf8.ValidString(key) {
		return ErrInvalidKey
	}
	return nil
}

// CreateBucket 创建 bucket。
//
// 语义与 AWS 的差异：AWS 的 PUT bucket 在**自己已拥有**时返回
// 409 BucketAlreadyOwnedByYou，在**他人拥有**时返回 409 BucketAlreadyExists。
// 单节点单租户下没有"他人"，因此统一返回 ErrBucketExists，
// 由 s3api 映射为 BucketAlreadyOwnedByYou —— 这是 `aws s3 mb` 期望的结果。
func (s *Store) CreateBucket(name string) error {
	if err := validateBucketName(name); err != nil {
		return err
	}
	// 同一桶的生命周期操作（建/删）串行化，并与桶内写路径互斥。
	// 没有这把锁时，两个并发的同名建桶都会先读到"不存在"，随后各自
	// 建目录、写元数据并返回 200，违背 AWS "已拥有返回 409" 的契约；
	// 建桶与删桶交错还可能让建桶返回成功、桶却已被删除。
	//
	// 写锁而非互斥锁：它与写路径的读锁共用条目，删除桶必须等在途的
	// PutObject/COPY/MPU 落盘结束，否则一次并发写会在 RemoveAll 之后
	// 重建桶目录，制造无元数据的孤儿桶。粒度是单桶，不同桶互不阻塞。
	unlock := s.bucketLocks.Lock(name)
	defer unlock()

	if _, err := s.loadBucketMeta(name); err == nil {
		return ErrBucketExists
	} else if !errors.Is(err, ErrBucketNotFound) {
		return err
	}

	// 先建桶元数据，最后建目录会让"目录存在但元数据缺失"成为中间态。
	// 反过来则安全：目录不存在时任何对象操作都会得到 NoSuchBucket。
	if err := s.fs.MkdirAll(s.objectRoot(name), dirPerm); err != nil {
		return fsErr("创建桶目录", name, err)
	}
	meta := bucketMeta{Name: name, CreatedAt: s.now().UTC()}
	if err := s.writeFileAtomic(s.bucketMetaPath(name), mustJSON(meta)); err != nil {
		// 回滚目录，避免留下"空目录但无元数据"的残骸。
		_ = s.fs.RemoveAll(s.bucketDir(name))
		return fsErr("写入桶元数据", name, err)
	}
	s.cacheBucketMeta(name, &meta)
	return nil
}

// DeleteBucket 删除空 bucket。非空返回 ErrBucketNotEmpty。
func (s *Store) DeleteBucket(name string) error {
	// 与 CreateBucket 共用桶级写锁，并等待所有在途写入结束：
	// 否则判空与 RemoveAll 之间的窗口能让一次并发 PUT 在目录删除后
	// 把它重建出来，留下无 bucket.json 的孤儿桶（同名重建时旧对象复活）。
	unlock := s.bucketLocks.Lock(name)
	defer unlock()

	if _, err := s.loadBucketMeta(name); err != nil {
		return err
	}
	// 检查是否为空：objects/ 下不得有任何对象目录。
	empty, err := s.bucketIsEmpty(name)
	if err != nil {
		return err
	}
	if !empty {
		return ErrBucketNotEmpty
	}
	if err := s.fs.RemoveAll(s.bucketDir(name)); err != nil {
		return fsErr("删除桶", name, err)
	}
	// 目录已经消失，缓存必须立刻失效 —— 即使下面的 SyncDir 失败，
	// 桶的数据也已经不存在了，再让后续请求命中缓存会让"刚删掉的桶"
	// 继续接受写入。
	s.dropBucketMeta(name)
	s.dropBucketCORS(name)
	return s.fs.SyncDir(joinPath(s.root, bucketsDirName))
}

// BucketExists 报告 bucket 是否存在。
func (s *Store) BucketExists(name string) (bool, error) {
	if err := validateBucketName(name); err != nil {
		return false, err
	}
	_, err := s.loadBucketMeta(name)
	if errors.Is(err, ErrBucketNotFound) {
		return false, nil
	}
	return err == nil, err
}

// ListBuckets 返回全部 bucket 名，按字节序排序。
func (s *Store) ListBuckets() ([]string, error) {
	entries, err := s.fs.ReadDir(joinPath(s.root, bucketsDirName))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fsErr("读取 buckets 目录", bucketsDirName, err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		// 目录存在但元数据缺失 = 创建中途失败，跳过而非报错，
		// 否则一个半成品桶会让整个 ListBuckets 失败。
		if _, err := s.loadBucketMeta(e.Name()); err != nil {
			continue
		}
		names = append(names, e.Name())
	}
	sortStrings(names)
	return names, nil
}

// BucketCreatedAt 返回桶的创建时间，用于 ListBuckets 的 CreationDate。
func (s *Store) BucketCreatedAt(name string) (time.Time, error) {
	m, err := s.loadBucketMeta(name)
	if err != nil {
		return time.Time{}, err
	}
	return m.CreatedAt, nil
}

// objectRoot 返回桶内的 objects 目录；bucket 不存在时先建。
func (s *Store) objectRoot(bucket string) string {
	return joinPath(s.bucketDir(bucket), objectsDirName)
}

// BucketIsEmpty 报告桶在**逻辑上**是否为空（无对象、无进行中的分片上传）。
//
// 与 DeleteBucket 内部的判空唯一区别是它先校验 bucket 名与桶是否存在，
// 供集群层的 bucket-status 内部接口使用。
func (s *Store) BucketIsEmpty(bucket string) (bool, error) {
	if err := validateBucketName(bucket); err != nil {
		return false, err
	}
	if _, err := s.loadBucketMeta(bucket); err != nil {
		return false, err
	}
	return s.bucketIsEmpty(bucket)
}

// bucketIsEmpty 报告桶内是否既没有对象、也没有进行中的分片上传。
//
// 必须同时检查分片上传（02 文档）：只删掉对象就允许删桶，会让仍在
// 上传的客户端在 Complete 时撞上一个不存在的桶，而不是得到
// "桶非空"这个可理解的拒绝。
//
// 墓碑不算对象：集群删除留下的是"这个 key 已被删除"的记录，没有可
// 丢失的数据；删桶会连同墓碑目录一起移除，正是期望的结果。否则一个
// 清空过的桶将永远无法删除，直到后续切片的墓碑 GC 跑过为止。
// 目录在而 meta.json 不在则相反，按非空处理 —— 那是写入进行中的中间态，
// 保守拒绝删除比让一次并发 PUT 写进已删除的桶要好。
func (s *Store) bucketIsEmpty(bucket string) (bool, error) {
	root := s.objectRoot(bucket)
	prefixes, err := s.fs.ReadDir(root)
	if errors.Is(err, fs.ErrNotExist) {
		return true, nil
	}
	if err != nil {
		return false, fsErr("读取 objects 目录", bucket, err)
	}
	for _, p := range prefixes {
		if !p.IsDir() {
			continue
		}
		objs, err := s.fs.ReadDir(joinPath(root, p.Name()))
		if err != nil {
			return false, fsErr("读取对象目录", bucket, err)
		}
		for _, o := range objs {
			if !o.IsDir() {
				continue // 与 LIST 一致：只认 <shard>/<hash>/ 这一种结构
			}
			m, err := s.readReplicaEntryAt(joinPath(root, p.Name(), o.Name(), objectMetaFileName))
			if errors.Is(err, fs.ErrNotExist) {
				return false, nil
			}
			if err != nil {
				return false, err
			}
			// 墓碑与已过期对象都没有可丢失的数据：前者是集群删除的
			// 记录，后者在逻辑上已经不存在。删桶会连同它们一起移除，
			// 否则一个只剩过期对象的桶将永远无法删除。
			if !m.Deleted && !s.expiredAt(m.ExpiresAt) {
				return false, nil
			}
		}
	}
	has, err := s.bucketHasUploads(bucket)
	if err != nil {
		return false, err
	}
	if has {
		return false, nil
	}
	return true, nil
}
