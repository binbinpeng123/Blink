package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
)

// CORSRule 是桶级 CORS 配置中的一条规则。
//
// 字段与 S3 的 XML 结构一一对应，但这里用 JSON 持久化：配置只在
// PUT/GET ?cors 两个端点上出现，JSON 的可读性更利于运维直接看盘。
//
// 校验分两层：**S3 契约**（方法白名单、通配符数量、100 条上限、
// MaxAgeSeconds 非负）属于协议层，由 internal/s3api 负责；存储层只做
// **结构自洽**兜底 —— 盘上文件同样是不可信输入，空规则或没有
// origin/method 的规则永远无法命中，读出来只会让 CORS 静默失效。
// 两层职责不重叠，因此不存在同一规则在两处漂移的问题。
type CORSRule struct {
	ID             string   `json:"id,omitempty"`
	AllowedOrigins []string `json:"allowed_origins"`
	AllowedMethods []string `json:"allowed_methods"`
	AllowedHeaders []string `json:"allowed_headers,omitempty"`
	ExposeHeaders  []string `json:"expose_headers,omitempty"`
	// MaxAgeSeconds 为 nil 表示未设置，响应中不应出现 Access-Control-Max-Age。
	MaxAgeSeconds *int `json:"max_age_seconds,omitempty"`
}

// CORSConfiguration 是 <bucket>/cors.json 的内容。
type CORSConfiguration struct {
	Rules []CORSRule `json:"rules"`
}

// PutBucketCORS 原子地替换桶的 CORS 配置。
//
// 整份替换而非合并：S3 的 PutBucketCors 语义就是"用请求体覆盖已有配置"，
// 合并会让客户端无法删除某条规则。
func (s *Store) PutBucketCORS(bucket string, cfg *CORSConfiguration) error {
	// 桶级读锁：cors.json 写在桶目录里，删除桶必须等这次写入结束，
	// 否则并入同一目录的配置会把已删除的桶目录重新建出来。
	unlock := s.bucketLocks.RLock(bucket)
	defer unlock()
	// 桶名与存在性先于配置形状：桶名来自 URL 路径，非法名字不得进入
	// 文件系统；桶不存在时"这份配置写去哪"才是首要问题。
	if _, err := s.loadBucketMeta(bucket); err != nil {
		return err
	}
	if cfg == nil {
		return fmt.Errorf("%w: CORS 配置为空", ErrInvalidRequest)
	}
	if err := validateCORSShape(cfg); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	// 深拷贝后再写入并缓存：调用方（s3api）可能在写完继续复用或修改
	// 这份结构，共享指针会让缓存内容与磁盘内容悄悄分叉。
	saved := cloneCORSConfiguration(cfg)
	if err := s.writeFileAtomic(s.bucketCORSPath(bucket), mustJSON(saved)); err != nil {
		return fsErr("写入 CORS 配置", bucket, err)
	}
	s.cacheBucketCORS(bucket, saved)
	return nil
}

// GetBucketCORS 返回桶的 CORS 配置。
//
// 桶不存在返回 ErrBucketNotFound；桶存在但未配置返回
// ErrNoSuchCORSConfiguration —— 两者在 S3 中是不同的错误码。
// 返回值与缓存共享，调用方只读。
func (s *Store) GetBucketCORS(bucket string) (*CORSConfiguration, error) {
	if _, err := s.loadBucketMeta(bucket); err != nil {
		return nil, err
	}
	if cfg := s.cachedBucketCORS(bucket); cfg != nil {
		return cfg, nil
	}
	data, err := readFile(s.fs, s.bucketCORSPath(bucket))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, ErrNoSuchCORSConfiguration
	}
	if err != nil {
		return nil, fsErr("读取 CORS 配置", bucket, err)
	}
	cfg, err := decodeCORSConfiguration(data, bucket)
	if err != nil {
		return nil, err
	}
	s.cacheBucketCORS(bucket, cfg)
	return cfg, nil
}

// decodeCORSConfiguration 解析并校验 cors.json。
//
// 读路径与 fuzz 共用同一个入口：任何让配置"读得出来却用不了"的状态
// （JSON 不可解析、没有规则、规则缺 origin/method）一律 ErrCorrupt，
// 而不是返回一份空配置让 CORS 静默失效。
func decodeCORSConfiguration(data []byte, bucket string) (*CORSConfiguration, error) {
	var cfg CORSConfiguration
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("%w: 桶 %s 的 %s 不是合法 JSON: %v",
			ErrCorrupt, bucket, bucketCORSFileName, err)
	}
	if err := validateCORSShape(&cfg); err != nil {
		return nil, fmt.Errorf("%w: 桶 %s 的 %s 结构不自洽: %v",
			ErrCorrupt, bucket, bucketCORSFileName, err)
	}
	return &cfg, nil
}

// validateCORSShape 只检查结构自洽，不重复协议层的 S3 契约。
//
// 空配置在 S3 里由 DeleteBucketCors 表达；一条规则没有 origin 或 method
// 则永远匹配不上，属于"文件写坏了"而不是"配置很严格"。这两种状态都会让
// 跨域能力静默消失，用户却看到 200，因此宁可报错让他去查盘。
func validateCORSShape(cfg *CORSConfiguration) error {
	if len(cfg.Rules) == 0 {
		return errors.New("至少要有一条规则（删除配置请用 DeleteBucketCORS）")
	}
	for i, r := range cfg.Rules {
		if len(r.AllowedOrigins) == 0 {
			return fmt.Errorf("第 %d 条规则缺少 allowed_origins", i+1)
		}
		if len(r.AllowedMethods) == 0 {
			return fmt.Errorf("第 %d 条规则缺少 allowed_methods", i+1)
		}
	}
	return nil
}

// DeleteBucketCORS 删除桶的 CORS 配置。
//
// 幂等：从未配置过也返回成功（S3 的 DeleteBucketCors 同样如此）。
// 桶不存在仍返回 ErrBucketNotFound —— 这一项不幂等，与 DeleteObject
// 对不存在桶的处理保持一致。
func (s *Store) DeleteBucketCORS(bucket string) error {
	if _, err := s.loadBucketMeta(bucket); err != nil {
		return err
	}
	if err := s.fs.Remove(s.bucketCORSPath(bucket)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fsErr("删除 CORS 配置", bucket, err)
	}
	// 先让缓存失效再 sync：即使 sync 失败，后续请求也不该继续命中
	// 一份已经不在磁盘上的配置。
	s.dropBucketCORS(bucket)
	return s.fs.SyncDir(s.bucketDir(bucket))
}

func (s *Store) cachedBucketCORS(bucket string) *CORSConfiguration {
	s.corsMu.RLock()
	defer s.corsMu.RUnlock()
	return s.cors[bucket]
}

func (s *Store) cacheBucketCORS(bucket string, cfg *CORSConfiguration) {
	s.corsMu.Lock()
	defer s.corsMu.Unlock()
	s.cors[bucket] = cfg
}

// dropBucketCORS 让缓存失效，供 DeleteBucketCORS 与 DeleteBucket 调用。
func (s *Store) dropBucketCORS(bucket string) {
	s.corsMu.Lock()
	defer s.corsMu.Unlock()
	delete(s.cors, bucket)
}

// cloneCORSConfiguration 深拷贝配置，切断调用方与缓存之间的共享切片。
func cloneCORSConfiguration(in *CORSConfiguration) *CORSConfiguration {
	out := &CORSConfiguration{Rules: make([]CORSRule, len(in.Rules))}
	for i, r := range in.Rules {
		out.Rules[i] = CORSRule{
			ID:             r.ID,
			AllowedOrigins: append([]string(nil), r.AllowedOrigins...),
			AllowedMethods: append([]string(nil), r.AllowedMethods...),
			AllowedHeaders: append([]string(nil), r.AllowedHeaders...),
			ExposeHeaders:  append([]string(nil), r.ExposeHeaders...),
		}
		if r.MaxAgeSeconds != nil {
			v := *r.MaxAgeSeconds
			out.Rules[i].MaxAgeSeconds = &v
		}
	}
	return out
}
