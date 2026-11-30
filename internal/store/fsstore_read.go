package store

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"
	"sort"

	"github.com/binbinpeng123/Blink/internal/checksum"
)

// ObjectReader 是一个已打开对象的只读视图。
//
// 打开时一次性读入并原子快照 meta.json，因此**后续的覆盖写不会影响**
// 这个读取器：它手里的块表指向的 CAS 块是不可变的，而覆盖写只会改变
// meta.json 的指向。这正是 02 文档"并发读者要么看到完整旧版本、要么看到
// 完整新版本"在实现层面的依据。
//
// 与之对应，读路径**不加 key 锁**：加锁只会让大对象的读取阻塞写入，
// 而上面说的不可变性已经保证了正确性。DeleteObject 也只删除元数据，
// 已打开的读取器仍能读完自己的块（块由 GC 回收）。
type ObjectReader struct {
	s    *Store
	meta *objectMeta
	info ObjectInfo
}

// OpenObject 打开对象并返回读取器；对象不存在时返回 ErrNoSuchKey，
// 桶不存在时返回 ErrBucketNotFound（与 PutObject 的区分方式一致）。
//
// 返回接口而非 *ObjectReader：集群后端会返回自己的读取器实现，
// 两种后端在 s3api 眼中是同一种东西。
func (s *Store) OpenObject(bucket, key string) (Reader, error) {
	if err := validateBucketName(bucket); err != nil {
		return nil, err
	}
	if err := validateKey(key); err != nil {
		return nil, err
	}
	// 先确认桶存在：否则桶没建会被下面的 loadObjectMeta 报成 NoSuchKey，
	// 客户端拿到的错误码就与"文件没传"混为一谈了。
	if _, err := s.loadBucketMeta(bucket); err != nil {
		return nil, err
	}
	m, err := s.loadObjectMeta(bucket, key)
	if err != nil {
		return nil, err
	}
	// 惰性过期：对象一旦到期，对客户端就是 NoSuchKey，即使后台清扫
	// 还没来得及删除磁盘上的目录。顺序在墓碑检查之前：墓碑本身不会
	// 设置 ExpiresAt，二者不会互相遮蔽。
	if s.expiredAt(m.ExpiresAt) {
		return nil, ErrNoSuchKey
	}
	return &ObjectReader{s: s, meta: m, info: objectInfoFromMeta(m)}, nil
}

// Info 返回对象的元数据快照，供协议层生成响应头。
func (r *ObjectReader) Info() ObjectInfo {
	return r.info
}

// objectInfoFromMeta 把磁盘格式转成对外结构。
//
// 两个结构刻意分开：objectMeta 是磁盘契约（字段名进 JSON、改动要兼容旧版本），
// ObjectInfo 是调用方契约（只含"响应需要什么"）。把两者绑在一起，
// 将来加一个纯内部字段就得连带改协议层。
func objectInfoFromMeta(m *objectMeta) ObjectInfo {
	return ObjectInfo{
		Key:               m.Key,
		Size:              m.Size,
		ETag:              m.ETag,
		Modified:          m.Modified,
		ContentType:       m.ContentType,
		UserMeta:          m.UserMeta,
		HTTPMeta:          m.HTTPMeta,
		Checksum:          m.Checksum,
		ChecksumAlgorithm: checksum.Algorithm(m.ChecksumAlgorithm),
		ChecksumType:      m.ChecksumType,
		BlockCount:        len(m.Blocks),
		Version:           m.ObjVersion,
		Parts:             PartBounds(m.Parts),
	}
}

// WriteRangeTo 把对象的 [offset, offset+length) 字节写入 w。
//
// 调用方必须先按 Info().Size 校验范围；本函数只做防御性检查，
// 越界返回 ErrCorrupt 而不是截断 —— 越界意味着调用方算错了，
// 静默少写会让 HTTP 层发出与 Content-Length 不符的响应。
//
// 整块读取走 io.Copy，这是"sendfile 零拷贝"（创新 C）的落点：
// CAS 块就是 *os.File，io.Copy 能沿 os.File.WriteTo → sendfile 直达
// 网络连接，不经过用户态缓冲。部分块必须先 seek 再定量拷贝，
// 这一步拿不到 sendfile，但只影响每个 Range 请求的首尾各一块。
func (r *ObjectReader) WriteRangeTo(w io.Writer, offset, length int64) error {
	if offset < 0 || length < 0 || offset > r.info.Size || length > r.info.Size-offset {
		return fmt.Errorf("%w: 读取范围 [%d,%d) 超出对象大小 %d",
			ErrCorrupt, offset, offset+length, r.info.Size)
	}
	if length == 0 {
		return nil
	}

	end := offset + length

	// 内联对象：内容就在 meta 快照里，直接切片写出，没有 CAS 打开/Stat
	// 与 sendfile 路径可走。范围校验已在上面完成，这里只防御元数据与
	// 内容不自洽的情况 —— 那必须是 ErrCorrupt，不能把短内容当合法对象。
	if r.meta.Layout == LayoutInline {
		if r.s.verifyOnRead {
			if err := verifyInlineContent(r.meta); err != nil {
				return err
			}
		} else if err := validateInlineMeta(r.meta); err != nil {
			return err
		}
		_, err := w.Write(r.meta.InlineData[offset:end])
		return err
	}

	// 块表按 Offset 升序（写路径按顺序追加），用二分找到第一个可能
	// 覆盖 offset 的块。对象可能有上万个块，线性扫描在 Range 请求上
	// 不值得。
	i := sort.Search(len(r.meta.Blocks), func(i int) bool {
		b := r.meta.Blocks[i]
		return b.Offset+b.Length > offset
	})

	for ; i < len(r.meta.Blocks); i++ {
		b := r.meta.Blocks[i]
		if b.Offset >= end {
			break
		}
		start := max(offset, b.Offset)
		stop := min(end, b.Offset+b.Length)
		if start >= stop {
			continue
		}
		if err := r.s.copyBlockSegment(w, b, start, stop); err != nil {
			return err
		}
	}
	return nil
}

// copyBlockSegment 把块 b 的 [start, stop) 字节写入 w。
//
// 每次打开都先 Stat 校验文件长度与块描述一致。这一步很便宜（每 4 MiB
// 一次 fstat），但能把"文件被截断/替换"从"客户端收到半个对象"变成
// 一个明确的 ErrCorrupt —— 前者在 HTTP 层表现为连接中断，几乎无法排查。
func (s *Store) copyBlockSegment(w io.Writer, b BlockDesc, start, stop int64) error {
	path := s.casPath(b.Hash)
	st, err := s.fs.Stat(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("%w: 块 %s 缺失（对象元数据仍引用它）", ErrCorrupt, b.Hash)
		}
		return fsErr("检查块", b.Hash, err)
	}
	if st.Size() != b.Length {
		return fmt.Errorf("%w: 块 %s 长度 %d，块表记录 %d",
			ErrCorrupt, b.Hash, st.Size(), b.Length)
	}

	f, err := s.fs.Open(path)
	if err != nil {
		return fsErr("打开块", b.Hash, err)
	}
	defer func() { _ = f.Close() }()

	rel := start - b.Offset
	n := stop - start

	// 顺序预读提示：在真正读取之前告诉内核本区间马上要用。
	//
	// 默认关闭，而且**不要指望它带来收益**：冷缓存实测显示内核的
	// readahead 启发式已经在为顺序块读预取，用户态再投递 WILLNEED
	// 只会增加一次系统调用与队列竞争，顺序下载场景反而更慢。保留
	// 这段代码与开关，只是为了在慢盘/机械盘上能重新验证，而不是
	// 因为它现在有效。数据见 docs/reviews/09。
	// 纯提示：不支持的平台、包装层拿不到 fd 时静默跳过。
	if s.readahead {
		if s.verifyOnRead {
			// 校验读要整块读入，预读范围就是整块。
			setReadahead(f, 0, b.Length)
		} else {
			setReadahead(f, rel, n)
		}
	}

	if s.verifyOnRead {
		// 校验读：整块读入并核对 CRC32C 后才写出任何字节。
		// 这一步刻意放在所有写操作之前 —— 先写后校验等于把损坏数据
		// 发给了客户端，HTTP 响应无法撤回。
		data, err := s.readBlockVerified(f, b)
		if err != nil {
			return err
		}
		if rel < 0 || n < 0 || rel+n > int64(len(data)) {
			return fmt.Errorf("%w: 块 %s 的区间 [%d,%d) 越界", ErrCorrupt, b.Hash, rel, rel+n)
		}
		_, err = w.Write(data[rel : rel+n])
		return err
	}
	if rel == 0 && n == b.Length {
		// 整块：保留 sendfile 路径。上面的 Stat 已保证文件长度恰好是
		// b.Length，因此 io.Copy 不会多读出一个字节。
		if _, err := io.Copy(w, f); err != nil {
			return err
		}
		return nil
	}

	// 部分块：先定位。FileSystem 接口没有 Seek（对象存储后端可能不支持
	// 随机读），因此按类型断言；不支持的实现退化为"丢弃 rel 字节"，
	// 语义相同，只是慢。
	if rel > 0 {
		if seeker, ok := f.(io.Seeker); ok {
			if _, err := seeker.Seek(rel, io.SeekStart); err != nil {
				return fsErr("定位块", b.Hash, err)
			}
		} else if _, err := io.CopyN(io.Discard, f, rel); err != nil {
			return fsErr("跳过块前缀", b.Hash, err)
		}
	}
	if _, err := io.CopyN(w, f, n); err != nil {
		return err
	}
	return nil
}

// DeleteObject 无条件删除对象当前版本的元数据，等价于
// DeleteObjectIf(..., DeleteOptions{})。
//
// 幂等：对象不存在也返回 nil（02 文档）。桶不存在则返回 ErrBucketNotFound ——
// 这一项刻意不幂等，因为"桶都没了"和"对象不在"对客户端是两种不同的状况，
// 前者通常意味着建桶步骤失败了。
//
// 只删除 meta.json 所在的目录，**不碰 CAS 块**：块可能被其他 key 去重引用
// （创新 A），而且是内容寻址的不可变文件，只能由 GC 在确认无引用后回收。
func (s *Store) DeleteObject(bucket, key string) error {
	return s.DeleteObjectIf(bucket, key, DeleteOptions{})
}

// DeleteObjectIf 删除对象，可选地要求当前 ETag 匹配（S3 条件删除）。
//
// 条件判定必须在 key 锁内完成，并且与删除 meta 目录处于同一个临界区：
// 检查与删除之间插入一次覆盖写，就会把新版本删掉 —— 这正是条件删除
// 要避免的"误删新版本"。
//
// 墓碑与已过期对象在逻辑上不存在：带 If-Match（`*` 或具体 ETag）时
// 一律 412，与条件写保持一致。
//
// 桶读锁同时关闭了一个 ABA 窗口：删除与"删桶 → 同名重建 → 新对象写入"
// 交错时，旧删除不得删掉新桶里的同名对象。锁序与其它写路径一致：
// 桶读锁 → key 锁。
func (s *Store) DeleteObjectIf(bucket, key string, opt DeleteOptions) error {
	if err := validateBucketName(bucket); err != nil {
		return err
	}
	if err := validateKey(key); err != nil {
		return err
	}

	unlockBucket := s.bucketLocks.RLock(bucket)
	defer unlockBucket()

	if _, err := s.loadBucketMeta(bucket); err != nil {
		return err
	}

	unlock := s.locks.Lock(bucket + "\x00" + key)
	defer unlock()

	// 无条件删除不值得多读一次 meta：批量删除是热路径，每 key 一次
	// 元数据读放大并不便宜，而零条件在 checkWriteConditions 里恒成立。
	if opt.IsConditional() {
		prev, err := s.loadObjectMeta(bucket, key)
		switch {
		case errors.Is(err, ErrNoSuchKey):
			prev = nil
		case err != nil:
			return err
		}
		if err := s.checkWriteConditions(prev, opt.conditions()); err != nil {
			return err
		}
	}

	// 先失效缓存再删盘：即便 RemoveAll 失败，后续读取也必须回到盘上
	// 确认，而不是继续返回一份内存里的旧元数据。
	s.metaCache.delete(metaCacheKey{bucket: bucket, key: key})

	return s.removeObjectDir(bucket, key, "删除对象")
}

// removeObjectDir 删除对象目录，并 fsync 父目录让删除在崩溃后仍然生效。
//
// 目录项本身也是需要落盘的数据：只做 RemoveAll 的话，断电后对象目录可能
// 重新出现，一个已经返回成功的删除就"复活"了。这与 GC、CORS、DeleteBucket
// 删除后同步目录的既有约定一致。
//
// 调用方必须已持有 key 锁并已失效 metaCache。父目录缺失不算错误：只有
// "这个哈希前缀下从未有过对象"时才会出现，此时删除本来就无事可做。
func (s *Store) removeObjectDir(bucket, key, op string) error {
	dir := s.objectDir(bucket, key)
	// RemoveAll 对不存在的路径返回 nil，正好就是"幂等删除"需要的语义。
	if err := s.fs.RemoveAll(dir); err != nil {
		return fsErr(op, key, err)
	}
	if err := s.fs.SyncDir(filepath.Dir(dir)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fsErr(op+"后同步目录", key, err)
	}
	return nil
}
