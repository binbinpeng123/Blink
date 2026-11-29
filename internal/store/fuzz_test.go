package store

import (
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"testing"

	"github.com/binbinpeng123/Blink/internal/checksum"
)

// 本文件是存储层"外部输入"解析的模糊测试基线。桶名来自 URL 路径，
// 分片文件名来自数据目录，bucket.json、CORS 配置、meta.json、分片状态与
// 分片上传会话的内容在磁盘损坏或人为改动后同样不可信 —— 七者都必须做到
// "拒绝而不崩溃"。
//
// 有界 fuzz：
//
//	go test -run=^$ -fuzz=^FuzzValidateBucketName$ -fuzztime=20s ./internal/store
//	go test -run=^$ -fuzz=^FuzzDecodeBucketMeta$ -fuzztime=20s ./internal/store
//	go test -run=^$ -fuzz=^FuzzDecodeStoredCORSConfiguration$ -fuzztime=20s ./internal/store
//	go test -run=^$ -fuzz=^FuzzDecodeObjectMeta$ -fuzztime=20s ./internal/store
//	go test -run=^$ -fuzz=^FuzzDecodePartState$ -fuzztime=20s ./internal/store
//	go test -run=^$ -fuzz=^FuzzParsePartFileName$ -fuzztime=20s ./internal/store
//	go test -run=^$ -fuzz=^FuzzDecodeUploadState$ -fuzztime=20s ./internal/store
func FuzzValidateBucketName(f *testing.F) {
	for _, name := range []string{
		"abc",
		"123",
		"1.2.3",
		"a-b",
		"a.b.c",
		"a.b-c.d",
		"xn--abc",
		"192.168.1.1",
		"0.0.0.0",
		"255.255.255.255",
		"256.1.1.1",
		"01.2.3.4",
		"1.2.3.4.5",
		"ab",
		"a",
		"",
		"..",
		"a..b",
		"a_b",
		"Aabc",
		"abc-",
		"-abc",
		"a.-b",
		strings.Repeat("a", 62),
		strings.Repeat("a", 63),
		strings.Repeat("a", 64),
		"a" + strings.Repeat(".", 61) + "b",
	} {
		f.Add(name)
	}

	f.Fuzz(func(t *testing.T, name string) {
		err := validateBucketName(name)
		want := bucketNameAcceptableByRules(name)
		if (err == nil) != want {
			t.Fatalf("校验结果与规则不符：name=%q err=%v want=%v", name, err, want)
		}
		if err != nil {
			if err != ErrInvalidBucketName {
				t.Fatalf("非法桶名应返回 ErrInvalidBucketName：name=%q err=%v", name, err)
			}
			return
		}
		if err := validateBucketName(name); err != nil {
			t.Fatalf("同一名字两次校验结果不同：name=%q err=%v", name, err)
		}
	})
}

// bucketNameAcceptableByRules 是按 AWS 桶名规则**独立**写的对照实现，
// 不复用被测代码里的正则或 isIPv4。差分对照的价值在于：
// 被测实现若被改松或改紧，这里会立刻以"与规则不符"失败。
func bucketNameAcceptableByRules(name string) bool {
	if len(name) < 3 || len(name) > 63 {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9':
		case c == '.', c == '-':
		default:
			return false
		}
	}
	if !isLowerAlnum(name[0]) || !isLowerAlnum(name[len(name)-1]) {
		return false
	}
	if strings.Contains(name, "..") {
		return false
	}
	if strings.HasPrefix(name, "xn--") {
		return false
	}
	return !dottedIPv4ByRules(name)
}

func isLowerAlnum(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= '0' && c <= '9'
}

func dottedIPv4ByRules(s string) bool {
	parts := strings.Split(s, ".")
	if len(parts) != 4 {
		return false
	}
	for _, p := range parts {
		if p == "" || len(p) > 3 || !allDecimalDigits(p) {
			return false
		}
		if len(p) > 1 && p[0] == '0' {
			return false
		}
		if n, err := strconv.Atoi(p); err != nil || n > 255 {
			return false
		}
	}
	return true
}

func allDecimalDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// FuzzDecodeObjectMeta 把任意字节当作 meta.json 喂给解析入口。
//
// 断言三条：
//  1. 不 panic —— 盘上损坏或被对手改写的元数据不能拖垮进程；
//  2. 失败必须是 ErrCorrupt —— 损坏绝不能降级成"正常"或未分类错误；
//  3. 成功必须真的自洽 —— 块表与分片总长用 math/big 独立复算，不复用
//     被测实现的 int64 累加，溢出伪造出的"总长恰好匹配"会立刻暴露。
func FuzzDecodeObjectMeta(f *testing.F) {
	const (
		hashA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		hashB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	)
	block := func(hash string, off, length int64) string {
		return fmt.Sprintf(`{"hash":%q,"offset":%d,"length":%d}`, hash, off, length)
	}
	valid := `{"version":1,"key":"obj","size":12,"etag":"etag","content_type":"text/plain","node_id":"n1","obj_version":1,"blocks":[` +
		block(hashA, 0, 8) + `,` + block(hashB, 8, 4) + `]}`
	for _, seed := range []string{
		valid,
		// 墓碑：只有版本，没有内容。
		`{"version":1,"key":"obj","deleted":true,"node_id":"n1","obj_version":2}`,
		// 墓碑误带内容。
		strings.Replace(valid, `"key":"obj"`, `"key":"obj","deleted":true`, 1),
		`{"size":-1}`,
		// 块表出现空洞。
		`{"size":12,"blocks":[` + block(hashA, 0, 8) + `,` + block(hashB, 9, 4) + `]}`,
		// 块表被截断：JSON 合法，但总长对不上。
		`{"size":12,"blocks":[` + block(hashA, 0, 8) + `]}`,
		// 溢出攻击：4 个 2^62 的块让 int64 累加绕回 0，恰好"等于" size=0。
		`{"size":0,"blocks":[` +
			block(hashA, 0, 1<<62) + `,` +
			block(hashA, 1<<62, 1<<62) + `,` +
			block(hashA, -(1<<63), 1<<62) + `,` +
			block(hashA, -(1<<63)+(1<<62), 1<<62) + `]}`,
		// 超出 int64 的 size。
		`{"size":9223372036854775808}`,
		// 合法内联对象："abc"，哈希为 SHA-256("abc")。
		`{"layout":"inline","size":3,"key":"obj","blocks":[{"hash":"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad","offset":0,"length":3}],"inline_data":"YWJj"}`,
		// EC 布局：单机校验按设计不复核（08 边界），解析成功本身合法。
		`{"layout":"ec","size":3,"blocks":[` + block(hashA, 0, 3) + `]}`,
		`{}`,
		`null`,
		`[]`,
		``,
		`{"blocks":null,"size":0}`,
	} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, data string) {
		m, err := decodeObjectMeta([]byte(data), "fuzz")
		if err != nil {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("解析失败必须归类为 ErrCorrupt：err=%v", err)
			}
			return
		}
		if err := checkDecodedMeta(m); err != nil {
			t.Fatalf("解析成功的元数据不自洽：%v（输入 %q）", err, data)
		}
		// 合法元数据序列化后必须仍能被接受，否则"写进去的读不回来"。
		if _, err := decodeObjectMeta(mustJSON(m), "fuzz-roundtrip"); err != nil {
			t.Fatalf("合法元数据重新序列化后被拒绝：%v", err)
		}
	})
}

// checkDecodedMeta 用 math/big 独立复算解析结果的结构约束。
//
// 与被测实现走不同的数值路径，才能发现"实现按 int64 环绕后自洽，
// 但按无界整数并不自洽"这一类溢出伪造。EC 布局除外：单机校验按设计
// 不解析 EC 元数据（08 边界），这里也不越权断言。
func checkDecodedMeta(m *ObjectMeta) error {
	if m.Size < 0 {
		return fmt.Errorf("size 为负：%d", m.Size)
	}
	if m.Deleted {
		if m.Size != 0 || len(m.Blocks) != 0 || len(m.Parts) != 0 {
			return fmt.Errorf("墓碑携带内容：size=%d blocks=%d parts=%d",
				m.Size, len(m.Blocks), len(m.Parts))
		}
		return nil
	}
	if m.Layout == LayoutEC {
		return nil
	}

	var cursor big.Int
	for i, b := range m.Blocks {
		if b.Length <= 0 {
			return fmt.Errorf("块 %d 长度 %d 非正", i, b.Length)
		}
		if big.NewInt(b.Offset).Cmp(&cursor) != 0 {
			return fmt.Errorf("块 %d 偏移 %d，期望 %s", i, b.Offset, cursor.String())
		}
		cursor.Add(&cursor, big.NewInt(b.Length))
	}
	if cursor.Cmp(big.NewInt(m.Size)) != 0 {
		return fmt.Errorf("块表总长 %s 与 size %d 不符", cursor.String(), m.Size)
	}
	if m.Size > 0 && len(m.Blocks) == 0 {
		return fmt.Errorf("非空对象没有块表")
	}

	var (
		partTotal big.Int
		last      int
	)
	for _, p := range m.Parts {
		if p.Number <= last {
			return fmt.Errorf("分片编号 %d 未严格递增", p.Number)
		}
		if p.Size < 0 {
			return fmt.Errorf("分片 %d 长度 %d 为负", p.Number, p.Size)
		}
		last = p.Number
		partTotal.Add(&partTotal, big.NewInt(p.Size))
	}
	if len(m.Parts) > 0 && partTotal.Cmp(big.NewInt(m.Size)) != 0 {
		return fmt.Errorf("分片总长 %s 与 size %d 不符", partTotal.String(), m.Size)
	}

	if m.Layout == LayoutInline {
		if m.Size <= 0 || len(m.Blocks) != 1 {
			return fmt.Errorf("内联对象 size=%d blocks=%d", m.Size, len(m.Blocks))
		}
		if int64(len(m.InlineData)) != m.Size {
			return fmt.Errorf("内联内容 %d 字节，声明 %d", len(m.InlineData), m.Size)
		}
	}
	return nil
}

// FuzzDecodePartState 把任意字节当作分片状态（part.json）喂给解析入口。
//
// 与 FuzzDecodeObjectMeta 的三条断言相同：不 panic、失败必须归类为
// ErrCorrupt、成功必须按 math/big 独立复算仍然自洽。分片状态的块表
// 偏移是"分片内偏移"，Complete 会把它们重排成对象的全局块表；这里
// 放过一张越界块表，损坏就会被推迟到对象读路径。
func FuzzDecodePartState(f *testing.F) {
	const (
		hashA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		hashB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
		etag  = "d41d8cd98f00b204e9800998ecf8427e" // MD5("")，只要求格式合法
	)
	block := func(hash string, off, length int64) string {
		return fmt.Sprintf(`{"hash":%q,"offset":%d,"length":%d}`, hash, off, length)
	}
	valid := fmt.Sprintf(`{"version":%d,"part_number":1,"etag":%q,"size":12,`+
		`"modified":"2026-11-28T00:00:00Z","blocks":[%s,%s]}`,
		formatVersion, etag, block(hashA, 0, 8), block(hashB, 8, 4))
	for _, seed := range []string{
		valid,
		// 0 字节分片：没有块表也合法（Complete 时才校验非末片大小）。
		fmt.Sprintf(`{"version":%d,"part_number":1,"etag":%q,"size":0}`, formatVersion, etag),
		// 块表被截断：JSON 合法，但总长对不上。
		fmt.Sprintf(`{"version":%d,"part_number":1,"etag":%q,"size":12,"blocks":[%s]}`,
			formatVersion, etag, block(hashA, 0, 8)),
		// 块表出现空洞。
		fmt.Sprintf(`{"version":%d,"part_number":1,"etag":%q,"size":12,"blocks":[%s,%s]}`,
			formatVersion, etag, block(hashA, 0, 8), block(hashB, 9, 4)),
		// 溢出攻击：4 个 2^62 的块让 int64 累加绕回 0，恰好"等于" size=0。
		fmt.Sprintf(`{"version":%d,"part_number":1,"etag":%q,"size":0,"blocks":[`+
			block(hashA, 0, 1<<62)+`,`+
			block(hashA, 1<<62, 1<<62)+`,`+
			block(hashA, -(1<<63), 1<<62)+`,`+
			block(hashA, -(1<<63)+(1<<62), 1<<62)+`]}`, formatVersion, etag),
		fmt.Sprintf(`{"version":%d,"part_number":1,"etag":%q,"size":-1}`, formatVersion, etag),
		// ETag 不是 MD5：后续 Complete 会把它当对象 ETag 沿用。
		fmt.Sprintf(`{"version":%d,"part_number":1,"etag":"not-an-md5","size":0}`, formatVersion),
		// deduped 超出块数：GC 引用集合会按它裁剪。
		fmt.Sprintf(`{"version":%d,"part_number":1,"etag":%q,"size":12,"deduped":3,"blocks":[%s,%s]}`,
			formatVersion, etag, block(hashA, 0, 8), block(hashB, 8, 4)),
		// 版本与编号越界。
		fmt.Sprintf(`{"version":%d,"part_number":1,"etag":%q,"size":0}`, formatVersion+1, etag),
		fmt.Sprintf(`{"version":%d,"part_number":0,"etag":%q,"size":0}`, formatVersion, etag),
		fmt.Sprintf(`{"version":%d,"part_number":10001,"etag":%q,"size":0}`, formatVersion, etag),
		`{}`,
		`null`,
		`[]`,
		``,
	} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, data string) {
		ps, err := decodePartState([]byte(data), "分片状态 fuzz")
		if err != nil {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("解析失败必须归类为 ErrCorrupt：err=%v", err)
			}
			return
		}
		if err := checkDecodedPartState(ps); err != nil {
			t.Fatalf("解析成功的分片状态不自洽：%v（输入 %q）", err, data)
		}
		// 合法状态序列化后必须仍能被接受，否则"写进去的读不回来"。
		if _, err := decodePartState(mustJSON(ps), "分片状态 fuzz-roundtrip"); err != nil {
			t.Fatalf("合法分片状态重新序列化后被拒绝：%v", err)
		}
	})
}

// checkDecodedPartState 用 math/big 独立复算分片状态的结构约束，
// 与被测实现的 int64 累加走不同的数值路径。
func checkDecodedPartState(ps *PartState) error {
	if ps.Version != formatVersion {
		return fmt.Errorf("版本 %d，期望 %d", ps.Version, formatVersion)
	}
	if ps.PartNumber < 1 || ps.PartNumber > maxPartNumber {
		return fmt.Errorf("分片编号 %d 越界", ps.PartNumber)
	}
	if ps.Size < 0 {
		return fmt.Errorf("size 为负：%d", ps.Size)
	}
	if raw, err := hex.DecodeString(ps.ETag); err != nil || len(raw) != md5.Size {
		return fmt.Errorf("etag %q 不是 MD5", ps.ETag)
	}
	if ps.Deduped < 0 || ps.Deduped > len(ps.Blocks) {
		return fmt.Errorf("deduped=%d 超出块数 %d", ps.Deduped, len(ps.Blocks))
	}

	var cursor big.Int
	for i, b := range ps.Blocks {
		if b.Length <= 0 {
			return fmt.Errorf("块 %d 长度 %d 非正", i, b.Length)
		}
		if big.NewInt(b.Offset).Cmp(&cursor) != 0 {
			return fmt.Errorf("块 %d 偏移 %d，期望 %s", i, b.Offset, cursor.String())
		}
		cursor.Add(&cursor, big.NewInt(b.Length))
	}
	if cursor.Cmp(big.NewInt(ps.Size)) != 0 {
		return fmt.Errorf("块表总长 %s 与 size %d 不符", cursor.String(), ps.Size)
	}
	return nil
}

// FuzzParsePartFileName 断言分片文件名的解析不越界，且编号可重写为
// 规范文件名后再次解析得到同一编号。
func FuzzParsePartFileName(f *testing.F) {
	for _, name := range []string{
		"1.json",
		"2.json",
		"10000.json",
		"10001.json",
		"0.json",
		"01.json",
		"00001.json",
		"99999.json",
		"123456.json",
		"1.json.bak",
		".json",
		"json",
		"abc.json",
		"1.JSON",
		" 1.json",
	} {
		f.Add(name)
	}

	f.Fuzz(func(t *testing.T, name string) {
		n, ok := parsePartFileName(name)
		if !ok {
			return
		}
		if n < 1 || n > maxPartNumber {
			t.Fatalf("解析出越界分片编号：name=%q → %d", name, n)
		}
		want, wantOK := parsePartFileName(strconv.Itoa(n) + multipartPartSuffixName)
		if !wantOK || want != n {
			t.Fatalf("分片编号不可逆：name=%q → %d，重写解析得到 (%d,%v)",
				name, n, want, wantOK)
		}
	})
}

// FuzzDecodeUploadState 把任意字节当作分片上传会话（upload.json）喂给
// 解析入口。断言与前两个盘上格式一致：不 panic、失败必须归类为
// ErrCorrupt、成功时字段必须自洽且序列化往返后仍被接受。
//
// 会话状态是 Complete 搬到对象元数据的"源头"：bucket/key 会再次拼进路径，
// 校验和算法决定分片如何合并，initiated 决定会话何时被回收。放过其中任何
// 一项，损坏都会以"凭空 404 / 静默删除 / Complete 报 BadDigest"的形式
// 出现在业务层，而不是在读取时响亮失败。
func FuzzDecodeUploadState(f *testing.F) {
	const (
		id     = "0123456789abcdef0123456789abcdef"
		nodeID = "node-a"
	)
	state := func(fields string) string { return "{" + fields + "}" }
	base := fmt.Sprintf(`"version":%d,"upload_id":%q,"bucket":"bkt","key":"k/model.bin",`+
		`"content_type":"application/octet-stream","initiated":"2026-11-29T00:00:00Z","node_id":%q`,
		formatVersion, id, nodeID)
	for _, seed := range []string{
		state(base),
		// 带校验和：合成分片与整体校验两种合法组合。
		state(base + `,"checksum_algorithm":"CRC32C","checksum_type":"COMPOSITE"`),
		state(base + `,"checksum_algorithm":"CRC64NVME","checksum_type":"FULL_OBJECT"`),
		state(base + `,"user_meta":{"owner":"ops"},"revision":3`),
		// 版本、编号、bucket/key、node_id、initiated 逐项损坏。
		state(fmt.Sprintf(`"version":%d,"upload_id":%q,"bucket":"bkt","key":"k",`+
			`"initiated":"2026-11-29T00:00:00Z","node_id":%q`, formatVersion+1, id, nodeID)),
		state(fmt.Sprintf(`"version":%d,"upload_id":%q,"bucket":"bkt","key":"k",`+
			`"initiated":"2026-11-29T00:00:00Z","node_id":%q`,
			formatVersion, "ffffffffffffffffffffffffffffffff", nodeID)),
		state(fmt.Sprintf(`"version":%d,"upload_id":%q,"bucket":"Bad_Bucket","key":"k",`+
			`"initiated":"2026-11-29T00:00:00Z","node_id":%q`, formatVersion, id, nodeID)),
		state(fmt.Sprintf(`"version":%d,"upload_id":%q,"bucket":"bkt","key":"",`+
			`"initiated":"2026-11-29T00:00:00Z","node_id":%q`, formatVersion, id, nodeID)),
		state(fmt.Sprintf(`"version":%d,"upload_id":%q,"bucket":"bkt","key":"k",`+
			`"initiated":"2026-11-29T00:00:00Z"`, formatVersion, id)),
		state(fmt.Sprintf(`"version":%d,"upload_id":%q,"bucket":"bkt","key":"k",`+
			`"node_id":%q`, formatVersion, id, nodeID)),
		// 校验和组合自相矛盾：未知算法、类型无算法、算法不支持整体校验、
		// 未知类型。这些都是创建期 normalizeChecksumType 不可能写出的状态。
		state(base + `,"checksum_algorithm":"XXH3","checksum_type":"COMPOSITE"`),
		state(base + `,"checksum_type":"COMPOSITE"`),
		state(base + `,"checksum_algorithm":"SHA256","checksum_type":"FULL_OBJECT"`),
		state(base + `,"checksum_algorithm":"CRC32C","checksum_type":"WEIRD"`),
		// upload_id 字段缺失（空串与目录名不符）。
		state(fmt.Sprintf(`"version":%d,"bucket":"bkt","key":"k",`+
			`"initiated":"2026-11-29T00:00:00Z","node_id":%q`, formatVersion, nodeID)),
		`{}`,
		`null`,
		`[]`,
		``,
	} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, data string) {
		st, err := decodeUploadState([]byte(data), id)
		if err != nil {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("解析失败必须归类为 ErrCorrupt：err=%v", err)
			}
			return
		}
		if err := checkDecodedUploadState(st, id); err != nil {
			t.Fatalf("解析成功的会话状态不自洽：%v（输入 %q）", err, data)
		}
		// 合法状态序列化后必须仍能被接受，否则"写进去的读不回来"。
		if _, err := decodeUploadState(mustJSON(st), id); err != nil {
			t.Fatalf("合法会话状态重新序列化后被拒绝：%v", err)
		}
	})
}

// checkDecodedUploadState 独立断言解析成功后的会话状态结构。
func checkDecodedUploadState(st *UploadState, uploadID string) error {
	if st.Version != formatVersion {
		return fmt.Errorf("版本 %d，期望 %d", st.Version, formatVersion)
	}
	if st.UploadID != uploadID {
		return fmt.Errorf("upload_id %q，期望 %q", st.UploadID, uploadID)
	}
	if st.Bucket == "" || st.Key == "" {
		return fmt.Errorf("bucket/key 为空：%q/%q", st.Bucket, st.Key)
	}
	if st.NodeID == "" {
		return fmt.Errorf("node_id 为空")
	}
	if st.Initiated.IsZero() {
		return fmt.Errorf("initiated 为零值")
	}
	if st.ChecksumAlgorithm == "" {
		if st.ChecksumType != "" {
			return fmt.Errorf("有 checksum 类型 %q 却没有算法", st.ChecksumType)
		}
		return nil
	}
	if _, ok := checksum.New(st.ChecksumAlgorithm); !ok {
		return fmt.Errorf("未知校验和算法 %q", st.ChecksumAlgorithm)
	}
	switch st.ChecksumType {
	case ChecksumTypeComposite:
	case ChecksumTypeFullObject:
		if !checksum.SupportsFullObject(st.ChecksumAlgorithm) {
			return fmt.Errorf("%s 不支持 FULL_OBJECT", st.ChecksumAlgorithm)
		}
	default:
		return fmt.Errorf("未知 checksum 类型 %q", st.ChecksumType)
	}
	return nil
}

// FuzzDecodeBucketMeta 把任意字节当作 bucket.json 喂给解析入口。
//
// 桶元数据只有两个字段，但它是"这个目录是不是桶"的唯一凭证：name 与目录名
// 不一致意味着文件被拷贝或目录被改名，created_at 零值会让 ListBuckets 把桶的
// 创建时间显示成 0001-01-01。损坏报 ErrCorrupt，启动时由 healBucketMetas 重建；
// 未知字段必须继续接受，否则以后加字段会让旧版本把所有桶判成损坏。
func FuzzDecodeBucketMeta(f *testing.F) {
	const bucket = "fuzz-bucket"
	for _, seed := range []string{
		`{"name":"fuzz-bucket","created_at":"2026-11-29T00:00:00Z"}`,
		// 合法的时间等价写法：带偏移、带纳秒。
		`{"name":"fuzz-bucket","created_at":"2026-11-29T08:00:00+08:00"}`,
		`{"name":"fuzz-bucket","created_at":"2026-11-29T00:00:00.123456789Z"}`,
		// 将来新增字段必须向后兼容（bucketMeta 的注释里承诺过）。
		`{"name":"fuzz-bucket","created_at":"2026-11-29T00:00:00Z","versioning":"off"}`,
		// 身份与时间线损坏。
		`{"name":"other-bucket","created_at":"2026-11-29T00:00:00Z"}`,
		`{"name":"","created_at":"2026-11-29T00:00:00Z"}`,
		`{"name":"fuzz-bucket","created_at":"0001-01-01T00:00:00Z"}`,
		`{"name":"fuzz-bucket"}`,
		`{"created_at":"2026-11-29T00:00:00Z"}`,
		`{}`,
		`null`,
		`[]`,
		``,
	} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, data string) {
		m, err := decodeBucketMeta([]byte(data), bucket)
		if err != nil {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("解析失败必须归类为 ErrCorrupt：err=%v", err)
			}
			return
		}
		if m.Name != bucket {
			t.Fatalf("解析成功但名字 %q 与目录名 %q 不符（输入 %q）", m.Name, bucket, data)
		}
		if m.CreatedAt.IsZero() {
			t.Fatalf("解析成功但 created_at 为零值（输入 %q）", data)
		}
		// 合法元数据序列化后必须仍能被接受，否则"写进去的读不回来"。
		again, err := decodeBucketMeta(mustJSON(m), bucket)
		if err != nil {
			t.Fatalf("合法桶元数据重新序列化后被拒绝：%v", err)
		}
		if again.Name != m.Name || !again.CreatedAt.Equal(m.CreatedAt) {
			t.Fatalf("往返后字段变化：%+v → %+v", m, again)
		}
	})
}

// FuzzDecodeStoredCORSConfiguration 把任意字节当作 <bucket>/cors.json 喂给解析入口。
//
// 协议层（s3api）已经执行 S3 契约校验；这里守的是存储层的底线：盘上文件
// 可能被外部进程改写或由旧版本写入，JSON 不可解析、空配置、规则缺
// origin/method 都必须在读取时拒绝，而不是返回一份"存在却永不匹配"的配置
// 让 CORS 静默失效。未知字段必须继续接受，保证配置格式可向后演进。
func FuzzDecodeStoredCORSConfiguration(f *testing.F) {
	const bucket = "fuzz-bucket"
	for _, seed := range []string{
		`{"rules":[{"allowed_origins":["*"],"allowed_methods":["GET"]}]}`,
		// 完整字段与可选的 max_age_seconds。
		`{"rules":[{"id":"r1","allowed_origins":["https://a.example","http://localhost:5173"],"allowed_methods":["GET","PUT"],"allowed_headers":["*"],"expose_headers":["ETag"],"max_age_seconds":3600}]}`,
		`{"rules":[{"allowed_origins":["*"],"allowed_methods":["GET"],"max_age_seconds":0}]}`,
		// 将来新增字段必须向后兼容。
		`{"rules":[{"allowed_origins":["*"],"allowed_methods":["GET"],"future_field":true}],"version":2}`,
		// 结构不自洽或不可解析。
		`{}`,
		`{"rules":[]}`,
		`{"rules":null}`,
		`{"rules":[null]}`,
		`{"rules":[{"allowed_methods":["GET"]}]}`,
		`{"rules":[{"allowed_origins":[],"allowed_methods":["GET"]}]}`,
		`{"rules":[{"allowed_origins":["*"],"allowed_methods":[]}]}`,
		`{"rules":"not-an-array"}`,
		`null`,
		`[]`,
		``,
	} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, data string) {
		cfg, err := decodeCORSConfiguration([]byte(data), bucket)
		if err != nil {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("解析失败必须归类为 ErrCorrupt：err=%v", err)
			}
			return
		}
		if len(cfg.Rules) == 0 {
			t.Fatalf("解析成功但没有规则（输入 %q）", data)
		}
		for i, r := range cfg.Rules {
			if len(r.AllowedOrigins) == 0 || len(r.AllowedMethods) == 0 {
				t.Fatalf("解析成功但第 %d 条规则缺 origin/method：%+v（输入 %q）", i+1, r, data)
			}
		}
		// 合法配置序列化后必须仍能被接受，否则"写进去的读不回来"。
		again, err := decodeCORSConfiguration(mustJSON(cfg), bucket)
		if err != nil {
			t.Fatalf("合法 CORS 配置重新序列化后被拒绝：%v", err)
		}
		if len(again.Rules) != len(cfg.Rules) {
			t.Fatalf("往返后规则数变化：%d → %d", len(cfg.Rules), len(again.Rules))
		}
	})
}
