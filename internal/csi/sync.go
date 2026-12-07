package csi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/binbinpeng123/Blink/internal/sigv4"
)

// Credentials 是访问 S3 的一组静态凭据。
type Credentials struct {
	AccessKeyID     string
	SecretAccessKey string
}

// VolumeSpec 是一次挂载的完整 S3 描述。
type VolumeSpec struct {
	Endpoint    string
	Bucket      string
	Prefix      string
	Region      string
	Credentials Credentials
}

// SyncStats 汇总一次增量同步的结果。
type SyncStats struct {
	Objects    int   // 列表中的对象总数（不含目录占位）
	Skipped    int   // 缓存命中
	Downloaded int   // 本次下载
	Bytes      int64 // 本次下载字节数
}

// Syncer 把 S3 前缀同步到节点本地缓存。
type Syncer struct {
	CacheDir   string
	HTTPClient *http.Client
	Logger     *slog.Logger
	Now        func() time.Time
	// Concurrency 是同时进行的对象下载数；<=0 时使用 defaultSyncConcurrency。
	Concurrency int
}

const (
	manifestName = ".manifest.json"
	lockName     = ".lock"
	metaDirName  = ".meta"
	flushEvery   = 64
	flushEveryD  = 5 * time.Second
	// defaultSyncConcurrency 限制单卷并发下载数。模型目录常由大量小分片组成，
	// 串行下载会让首挂远超 kubelet 的 2 分钟调用超时；上限避免把边端磁盘打满。
	defaultSyncConcurrency = 8
)

type manifestEntry struct {
	Size int64  `json:"size"`
	ETag string `json:"etag"`
}

type manifestFile struct {
	Version int                      `json:"version"`
	Objects map[string]manifestEntry `json:"objects"`
}

// Sync 执行增量同步并返回缓存卷目录。ctx 取消或超时前已完成的对象
// 会写入 manifest，kubelet 重试时据此跳过。
func (s *Syncer) Sync(ctx context.Context, spec VolumeSpec) (string, SyncStats, error) {
	var stats SyncStats
	if err := spec.validate(); err != nil {
		return "", stats, err
	}
	if s.CacheDir == "" {
		return "", stats, statusf(codeInternal, "未配置缓存目录")
	}
	key := spec.cacheKey()
	dir := filepath.Join(s.CacheDir, key)
	// 旧版缓存根为 0750 且元数据在卷内；据此判断是否需要一次性迁移。
	needNormalize := false
	if fi, err := os.Stat(dir); err == nil && fi.Mode().Perm() != 0o755 {
		needNormalize = true
	}
	// 0755：挂载卷由不同 UID 的 Pod 共享读取，目录必须可被非 root 遍历。
	// 数据本身是只读副本，节点上的可读性由该模式决定。
	// 显式 Chmod 以绕过进程 umask（守护进程可能继承 077）。
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", stats, statusf(codeResourceExhausted, "创建缓存目录失败: %v", err)
	}
	if err := os.Chmod(dir, 0o755); err != nil {
		return "", stats, statusf(codeResourceExhausted, "修正缓存目录权限失败: %v", err)
	}
	// 锁与 manifest 放在卷目录之外，避免它们出现在 Pod 的挂载视图里。
	metaDir := filepath.Join(s.CacheDir, metaDirName, key)
	if err := os.MkdirAll(metaDir, 0o755); err != nil {
		return "", stats, statusf(codeResourceExhausted, "创建元数据目录失败: %v", err)
	}

	unlockProcess := processLock(dir)
	defer unlockProcess()

	unlock, err := lockDir(metaDir)
	if err != nil {
		return "", stats, statusf(codeInternal, "锁定缓存目录失败: %v", err)
	}
	defer unlock()

	if migrated, err := migrateLegacyMeta(dir, metaDir); err != nil {
		return "", stats, statusf(codeResourceExhausted, "迁移旧版缓存元数据失败: %v", err)
	} else if migrated {
		needNormalize = true
	}
	if needNormalize {
		// 旧版缓存可能用了 0750 目录或受 umask 影响的文件权限，一次性修正。
		if err := ensureReadableTree(dir); err != nil {
			return "", stats, statusf(codeResourceExhausted, "修正缓存权限失败: %v", err)
		}
	}

	man := s.loadManifest(metaDir)
	dirty := false
	lastFlush := s.now()
	defer func() {
		if dirty {
			if err := man.save(metaDir); err != nil {
				s.log().Warn("csi_manifest_save_failed", slog.String("error", err.Error()))
			}
		}
	}()

	token := ""
	seenTokens := map[string]bool{}
	seen := map[string]bool{}
	for {
		if err := ctx.Err(); err != nil {
			return "", stats, err
		}
		page, err := s.listPage(ctx, spec, token)
		if err != nil {
			return "", stats, err
		}
		var tasks []downloadTask
		for _, obj := range page.Contents {
			if strings.HasSuffix(obj.Key, "/") {
				continue // 目录占位对象，目录由下载文件按需创建
			}
			rel, err := relativeKey(obj.Key, spec.Prefix)
			if err != nil {
				return "", stats, statusf(codeInvalidArgument, "对象 %q 路径不安全: %v", obj.Key, err)
			}
			seen[rel] = true
			stats.Objects++
			etag := normalizeETag(obj.ETag)
			if man.hit(dir, rel, obj.Size, etag) {
				stats.Skipped++
				continue
			}
			tasks = append(tasks, downloadTask{key: obj.Key, rel: rel, size: obj.Size, etag: etag})
		}
		if len(tasks) > 0 {
			batchCtx, cancelBatch := context.WithCancel(ctx)
			var firstErr error
			for res := range s.downloadBatch(batchCtx, spec, dir, tasks) {
				if res.err != nil {
					// 任一对象失败即取消同批剩余下载；优先保留非取消类错误。
					firstErr = preferSyncError(firstErr, res.err)
					cancelBatch()
					continue
				}
				stats.Downloaded++
				stats.Bytes += res.n
				if firstErr != nil {
					continue // 已失败，仅回收结果
				}
				man.Objects[res.task.rel] = manifestEntry{Size: res.task.size, ETag: res.task.etag}
				dirty = true
				if stats.Downloaded%flushEvery == 0 || s.now().Sub(lastFlush) >= flushEveryD {
					if err := man.save(metaDir); err != nil {
						firstErr = statusf(codeResourceExhausted, "写入 manifest 失败: %v", err)
						cancelBatch()
						continue
					}
					dirty = false
					lastFlush = s.now()
				}
			}
			cancelBatch()
			if firstErr == nil && ctx.Err() != nil {
				firstErr = ctx.Err()
			}
			if firstErr != nil {
				return "", stats, firstErr
			}
		}
		if !page.IsTruncated {
			break
		}
		if page.NextContinuationToken == "" || seenTokens[page.NextContinuationToken] {
			return "", stats, statusf(codeInternal, "ListObjectsV2 分页令牌异常")
		}
		seenTokens[page.NextContinuationToken] = true
		token = page.NextContinuationToken
	}

	// 列表完整成功后，缓存镜像与当前前缀对齐：删除远端已不存在的对象。
	if s.pruneStale(dir, man, seen) {
		dirty = true
	}

	if dirty {
		if err := man.save(metaDir); err != nil {
			return "", stats, statusf(codeResourceExhausted, "写入 manifest 失败: %v", err)
		}
	}
	s.log().Info("csi_sync_done",
		slog.String("bucket", spec.Bucket),
		slog.String("prefix", spec.Prefix),
		slog.Int("objects", stats.Objects),
		slog.Int("skipped", stats.Skipped),
		slog.Int("downloaded", stats.Downloaded),
		slog.Int64("bytes", stats.Bytes),
	)
	return dir, stats, nil
}

func (s *Syncer) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

type downloadTask struct {
	key  string
	rel  string
	size int64
	etag string
}

type downloadResult struct {
	task downloadTask
	n    int64
	err  error
}

func (s *Syncer) concurrency() int {
	if s.Concurrency > 0 {
		return s.Concurrency
	}
	return defaultSyncConcurrency
}

// downloadBatch 并发下载一组对象，结果按完成顺序返回。
// 调用方必须读完全部结果；ctx 取消后未开始的任务被丢弃。
func (s *Syncer) downloadBatch(ctx context.Context, spec VolumeSpec, dir string, tasks []downloadTask) <-chan downloadResult {
	workers := s.concurrency()
	if workers > len(tasks) {
		workers = len(tasks)
	}
	jobs := make(chan downloadTask)
	results := make(chan downloadResult)
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			for t := range jobs {
				if ctx.Err() != nil {
					return
				}
				n, err := s.download(ctx, spec, dir, t.key, t.rel, t.size)
				results <- downloadResult{task: t, n: n, err: err}
				if err != nil {
					return
				}
			}
		}()
	}
	go func() {
		defer close(jobs)
		for i := range tasks {
			select {
			case jobs <- tasks[i]:
			case <-ctx.Done():
				return
			}
		}
	}()
	go func() {
		wg.Wait()
		close(results)
	}()
	return results
}

// preferSyncError 在并发下载的多个错误中优先保留非取消类错误，
// 避免第一个被取消的兄弟任务掩盖真实失败原因。
func preferSyncError(cur, next error) error {
	if cur == nil {
		return next
	}
	if isContextError(cur) && !isContextError(next) {
		return next
	}
	return cur
}

func isContextError(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// pruneStale 删除本轮列表中已不存在的缓存对象，使卷镜像与 S3 前缀一致。
// 只在该轮列表完整成功后调用；删除失败只记日志，不阻断挂载。
// 返回是否修改了 manifest。
func (s *Syncer) pruneStale(dir string, man *manifestFile, seen map[string]bool) bool {
	pruned := false
	for rel := range man.Objects {
		if seen[rel] {
			continue
		}
		delete(man.Objects, rel)
		pruned = true
		path := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.Remove(path); err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				s.log().Warn("csi_prune_failed", slog.String("path", rel), slog.String("error", err.Error()))
			}
			continue
		}
		// 回收因此变空的父目录，避免 Pod 看到已删除前缀的空目录。
		for p := filepath.Dir(path); p != dir && strings.HasPrefix(p, dir+string(filepath.Separator)); p = filepath.Dir(p) {
			if err := os.Remove(p); err != nil {
				break
			}
		}
	}
	return pruned
}

func (s *Syncer) log() *slog.Logger {
	if s.Logger != nil {
		return s.Logger
	}
	return slog.Default()
}

func (s *Syncer) loadManifest(dir string) *manifestFile {
	m := &manifestFile{Version: 1, Objects: map[string]manifestEntry{}}
	data, err := os.ReadFile(filepath.Join(dir, manifestName))
	if err != nil {
		return m
	}
	if err := json.Unmarshal(data, m); err != nil || m.Objects == nil {
		// 损坏的 manifest 不应让卷永久无法挂载：改名留证后从空清单重来。
		_ = os.Rename(filepath.Join(dir, manifestName), filepath.Join(dir, manifestName+".bad"))
		s.log().Warn("csi_manifest_corrupt", slog.String("error", fmt.Sprint(err)))
		return &manifestFile{Version: 1, Objects: map[string]manifestEntry{}}
	}
	return m
}

func (m *manifestFile) hit(dir, rel string, size int64, etag string) bool {
	e, ok := m.Objects[rel]
	if !ok || e.Size != size {
		return false
	}
	if e.ETag != "" && etag != "" && e.ETag != etag {
		return false
	}
	fi, err := os.Lstat(filepath.Join(dir, filepath.FromSlash(rel)))
	return err == nil && fi.Mode().IsRegular() && fi.Size() == size
}

func (m *manifestFile) save(dir string) error {
	m.Version = 1
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	tmp := filepath.Join(dir, manifestName+".tmp")
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dir, manifestName)); err != nil {
		return err
	}
	return syncDir(dir)
}

// listPage 是 ListObjectsV2 响应中驱动需要的字段。
type listPage struct {
	IsTruncated           bool   `xml:"IsTruncated"`
	NextContinuationToken string `xml:"NextContinuationToken"`
	Contents              []struct {
		Key  string `xml:"Key"`
		Size int64  `xml:"Size"`
		ETag string `xml:"ETag"`
	} `xml:"Contents"`
}

func (s *Syncer) listPage(ctx context.Context, spec VolumeSpec, token string) (*listPage, error) {
	u := spec.baseURL()
	u.Path = "/" + spec.Bucket
	q := url.Values{}
	q.Set("list-type", "2")
	if spec.Prefix != "" {
		q.Set("prefix", spec.Prefix)
	}
	if token != "" {
		q.Set("continuation-token", token)
	}
	u.RawQuery = strings.ReplaceAll(q.Encode(), "+", "%20")

	signed, err := s.presign(spec, u)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, signed, nil)
	if err != nil {
		return nil, statusf(codeInternal, "构造列表请求失败: %v", err)
	}
	resp, err := s.client().Do(req)
	if err != nil {
		return nil, mapTransportError(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, responseError(resp, "列出对象")
	}
	var page listPage
	if err := xml.NewDecoder(resp.Body).Decode(&page); err != nil {
		return nil, statusf(codeUnavailable, "解析 ListObjectsV2 响应失败: %v", err)
	}
	return &page, nil
}

func (s *Syncer) download(ctx context.Context, spec VolumeSpec, dir, key, rel string, size int64) (int64, error) {
	dst := filepath.Join(dir, filepath.FromSlash(rel))
	if err := mkdirAllReadable(dir, filepath.Dir(dst)); err != nil {
		return 0, statusf(codeResourceExhausted, "创建目录失败: %v", err)
	}
	if fi, err := os.Lstat(dst); err == nil && fi.Mode()&os.ModeSymlink != 0 {
		return 0, statusf(codeInvalidArgument, "目标路径是符号链接: %s", rel)
	}

	u := spec.baseURL()
	u.Path = "/" + spec.Bucket + "/" + key
	signed, err := s.presign(spec, u)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, signed, nil)
	if err != nil {
		return 0, statusf(codeInternal, "构造下载请求失败: %v", err)
	}
	resp, err := s.client().Do(req)
	if err != nil {
		return 0, mapTransportError(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, responseError(resp, "下载对象 "+key)
	}

	sum := sha256.Sum256([]byte(rel))
	tmp := filepath.Join(filepath.Dir(dst), ".tmp-"+hex.EncodeToString(sum[:8]))
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return 0, statusf(codeResourceExhausted, "创建临时文件失败: %v", err)
	}
	cleanup := func() {
		_ = f.Close()
		_ = os.Remove(tmp)
	}
	if err := f.Chmod(0o644); err != nil {
		cleanup()
		return 0, statusf(codeResourceExhausted, "修正对象文件权限失败: %v", err)
	}
	reader := io.Reader(resp.Body)
	if size >= 0 {
		// 多读 1 字节即可发现服务端返回超出列表大小的内容。
		reader = io.LimitReader(resp.Body, size+1)
	}
	n, copyErr := io.Copy(f, reader)
	if copyErr != nil {
		cleanup()
		return 0, mapTransportError(copyErr)
	}
	if size >= 0 && n != size {
		cleanup()
		return 0, statusf(codeUnavailable, "对象 %s 大小不符：列表 %d，实际 %d", key, size, n)
	}
	if err := f.Sync(); err != nil {
		cleanup()
		return 0, statusf(codeResourceExhausted, "落盘失败: %v", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return 0, statusf(codeResourceExhausted, "关闭临时文件失败: %v", err)
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return 0, statusf(codeResourceExhausted, "提交对象文件失败: %v", err)
	}
	if err := syncDir(filepath.Dir(dst)); err != nil {
		return 0, statusf(codeResourceExhausted, "目录落盘失败: %v", err)
	}
	return n, nil
}

func (s *Syncer) presign(spec VolumeSpec, u *url.URL) (string, error) {
	req, err := http.NewRequest(http.MethodGet, u.String(), nil)
	if err != nil {
		return "", statusf(codeInvalidArgument, "非法 URL: %v", err)
	}
	signed, err := sigv4.Presign(req, sigv4.PresignOptions{
		Credentials: sigv4.Credentials{
			AccessKeyID: spec.Credentials.AccessKeyID,
			SecretKey:   spec.Credentials.SecretAccessKey,
		},
		Region:  spec.Region,
		Expires: 15 * time.Minute,
		Now:     s.Now,
	})
	if err != nil {
		return "", statusf(codeInvalidArgument, "签名请求失败: %v", err)
	}
	return signed, nil
}

func (s *Syncer) client() *http.Client {
	if s.HTTPClient != nil {
		return s.HTTPClient
	}
	return http.DefaultClient
}

func (spec VolumeSpec) validate() error {
	if spec.Endpoint == "" {
		return statusf(codeInvalidArgument, "卷属性缺少 endpoint")
	}
	if spec.Bucket == "" {
		return statusf(codeInvalidArgument, "卷属性缺少 bucket")
	}
	if err := validateBucket(spec.Bucket); err != nil {
		return err
	}
	if err := validateEndpoint(spec.Endpoint); err != nil {
		return err
	}
	if spec.Credentials.AccessKeyID == "" || spec.Credentials.SecretAccessKey == "" {
		return statusf(codeInvalidArgument, "缺少 S3 凭据（secrets.accessKeyID / secrets.secretAccessKey）")
	}
	return nil
}

func validateBucket(bucket string) error {
	if len(bucket) > 255 || strings.ContainsAny(bucket, "/\\\x00") {
		return statusf(codeInvalidArgument, "非法 bucket: %q", bucket)
	}
	switch bucket {
	case ".", "..":
		return statusf(codeInvalidArgument, "非法 bucket: %q", bucket)
	}
	return nil
}

func validateEndpoint(endpoint string) error {
	u, err := url.Parse(endpoint)
	if err != nil {
		return statusf(codeInvalidArgument, "endpoint 非法: %v", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return statusf(codeInvalidArgument, "endpoint 必须是 http 或 https: %q", endpoint)
	}
	if u.Host == "" {
		return statusf(codeInvalidArgument, "endpoint 缺少主机: %q", endpoint)
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return statusf(codeInvalidArgument, "endpoint 不能带查询串或片段")
	}
	if u.Path != "" && u.Path != "/" {
		return statusf(codeInvalidArgument, "endpoint 不能带路径")
	}
	return nil
}

func (spec VolumeSpec) baseURL() *url.URL {
	u, _ := url.Parse(spec.Endpoint) // validate 已保证可解析
	u.Path = ""
	u.RawQuery = ""
	return u
}

// cacheKey 只由连接身份与桶/前缀决定：同一节点上多个 Pod 挂载同一前缀
// 共享一份缓存；不同凭据（可能可见范围不同）不复用。
func (spec VolumeSpec) cacheKey() string {
	h := sha256.Sum256([]byte(spec.Endpoint + "\x00" + spec.Bucket + "\x00" + spec.Prefix + "\x00" + spec.Credentials.AccessKeyID))
	return hex.EncodeToString(h[:8])
}

func relativeKey(key, prefix string) (string, error) {
	rel := key
	if prefix != "" {
		if !strings.HasPrefix(key, prefix) {
			return "", fmt.Errorf("key 不以 prefix 开头")
		}
		rel = key[len(prefix):]
		if !strings.HasSuffix(prefix, "/") && strings.HasPrefix(rel, "/") {
			rel = rel[1:]
		}
	}
	if err := validateRelPath(rel); err != nil {
		return "", err
	}
	return rel, nil
}

func normalizeETag(s string) string {
	return strings.Trim(strings.TrimSpace(s), `"`)
}

func responseError(resp *http.Response, action string) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	detail := strings.TrimSpace(string(body))
	switch {
	case resp.StatusCode == http.StatusNotFound:
		return statusf(codeNotFound, "%s失败: 404 %s", action, detail)
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
		return statusf(codePermissionDenied, "%s失败: %d %s", action, resp.StatusCode, detail)
	case resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests:
		return statusf(codeUnavailable, "%s失败: %d %s", action, resp.StatusCode, detail)
	default:
		return statusf(codeInternal, "%s失败: %d %s", action, resp.StatusCode, detail)
	}
}

func mapTransportError(err error) error {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return err
	}
	return statusf(codeUnavailable, "请求 S3 失败: %v", err)
}

// syncDir 对目录 fsync，确保 rename 在崩溃后仍可见。
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// migrateLegacyMeta 把旧版放在卷目录内的 manifest 迁到元数据目录，并删除
// 会出现在 Pod 挂载视图中的内部文件；返回是否检测到旧版布局。
func migrateLegacyMeta(dir, metaDir string) (bool, error) {
	legacy := false
	legacyManifest := filepath.Join(dir, manifestName)
	if _, err := os.Lstat(legacyManifest); err == nil {
		legacy = true
		if _, err := os.Stat(filepath.Join(metaDir, manifestName)); errors.Is(err, os.ErrNotExist) {
			if err := os.Rename(legacyManifest, filepath.Join(metaDir, manifestName)); err != nil {
				return legacy, err
			}
		} else if err := os.Remove(legacyManifest); err != nil {
			return legacy, err
		}
	}
	for _, name := range []string{lockName, manifestName + ".bad", manifestName + ".tmp"} {
		p := filepath.Join(dir, name)
		if _, err := os.Lstat(p); err == nil {
			legacy = true
			if err := os.Remove(p); err != nil {
				return legacy, err
			}
		}
	}
	return legacy, nil
}

// ensureReadableTree 修正历史缓存的权限（旧版目录 0750、文件受 umask 影响），
// 保证非 root Pod 可读。已符合权限的节点不再执行，避免每次挂载遍历缓存。
func ensureReadableTree(root string) error {
	return filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		want := os.FileMode(0o644)
		if d.IsDir() {
			want = 0o755
		} else if !d.Type().IsRegular() {
			return nil
		}
		fi, err := d.Info()
		if err != nil {
			return err
		}
		if fi.Mode().Perm() == want {
			return nil
		}
		return os.Chmod(path, want)
	})
}

// mkdirAllReadable 创建卷内目录并强制 0755，绕过进程 umask。
// 从 path 逐级 Chmod 到卷根 base，保证深层目录也可被非 root Pod 遍历。
func mkdirAllReadable(base, path string) error {
	rel, err := filepath.Rel(base, path)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("目录 %q 不在卷根 %q 内", path, base)
	}
	if err := os.MkdirAll(path, 0o755); err != nil {
		return err
	}
	for p := path; ; p = filepath.Dir(p) {
		if err := os.Chmod(p, 0o755); err != nil {
			return err
		}
		if p == base {
			return nil
		}
	}
}

// 进程内按卷串行化；跨进程由 lockDir 的文件锁兜底。
var volumeLocks sync.Map // map[string]*sync.Mutex

func processLock(dir string) func() {
	v, _ := volumeLocks.LoadOrStore(dir, &sync.Mutex{})
	mu := v.(*sync.Mutex)
	mu.Lock()
	return mu.Unlock
}
