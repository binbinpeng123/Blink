// Package csi 实现 Blink 的 CSI 节点驱动：把 S3 前缀同步为节点本地只读目录，
// 再通过 bind mount 挂进 Pod。
//
// 只依赖标准库：gRPC 传输、protobuf 编解码、注册服务都在本包内实现。
// 支持的 CSI 方法见 server.go；未声明的方法一律返回 UNIMPLEMENTED。
package csi

import (
	"errors"
	"fmt"
)

// protobuf wire type。CSI 只用到 varint 与 length-delimited，
// 其余类型出现在未知字段时按长度跳过。
const (
	wireVarint  = 0
	wireFixed64 = 1
	wireBytes   = 2
	wireFixed32 = 5
)

var errMalformed = errors.New("csi: 非法 protobuf 消息")

// field 是解码出的一个字段：num 是字段号，val 由 wire 类型决定，
// 对 length-delimited 与 varint 都保存在 val 中。
type field struct {
	num  int
	wire int
	val  uint64
	raw  []byte
}

// decodeFields 遍历消息，对每个字段调用 fn。未知字段由调用方忽略。
func decodeFields(b []byte, fn func(field) error) error {
	for len(b) > 0 {
		tag, n, err := readVarint(b)
		if err != nil {
			return err
		}
		if tag == 0 || tag>>3 == 0 {
			return errMalformed
		}
		b = b[n:]
		f := field{num: int(tag >> 3), wire: int(tag & 7)}
		switch f.wire {
		case wireVarint:
			v, n, err := readVarint(b)
			if err != nil {
				return err
			}
			f.val = v
			b = b[n:]
		case wireBytes:
			l, n, err := readVarint(b)
			if err != nil {
				return err
			}
			b = b[n:]
			if l > uint64(len(b)) {
				return errMalformed
			}
			f.raw = b[:l]
			b = b[l:]
		case wireFixed64:
			if len(b) < 8 {
				return errMalformed
			}
			b = b[8:]
		case wireFixed32:
			if len(b) < 4 {
				return errMalformed
			}
			b = b[4:]
		default:
			// group 类型（3/4）在 proto3 中已废弃，CSI 不会使用。
			return fmt.Errorf("%w: 不支持的 wire type %d", errMalformed, f.wire)
		}
		if err := fn(f); err != nil {
			return err
		}
	}
	return nil
}

func readVarint(b []byte) (uint64, int, error) {
	var v uint64
	for i := 0; i < len(b) && i < 10; i++ {
		c := b[i]
		v |= uint64(c&0x7f) << (7 * i)
		if c < 0x80 {
			return v, i + 1, nil
		}
	}
	return 0, 0, errMalformed
}

// encoder 是只追加的 protobuf 编码器。
type encoder struct{ b []byte }

func (e *encoder) tag(num, wire int) {
	e.b = appendVarint(e.b, uint64(num)<<3|uint64(wire))
}

func (e *encoder) varintField(num int, v uint64) {
	if v == 0 {
		return // proto3 不编码零值
	}
	e.tag(num, wireVarint)
	e.b = appendVarint(e.b, v)
}

func (e *encoder) boolField(num int, v bool) {
	if v {
		e.varintField(num, 1)
	}
}

func (e *encoder) bytesField(num int, data []byte) {
	if len(data) == 0 {
		return
	}
	e.tag(num, wireBytes)
	e.b = appendVarint(e.b, uint64(len(data)))
	e.b = append(e.b, data...)
}

func (e *encoder) messageField(num int, msg []byte) {
	e.bytesField(num, msg)
}

func (e *encoder) stringField(num int, s string) {
	e.bytesField(num, []byte(s))
}

// bytesMessage 把若干子字段编码为一条消息。
func bytesMessage(fn func(*encoder)) []byte {
	var e encoder
	fn(&e)
	return e.b
}

func appendVarint(b []byte, v uint64) []byte {
	for v >= 0x80 {
		b = append(b, byte(v)|0x80)
		v >>= 7
	}
	return append(b, byte(v))
}

// getString 返回 length-delimited 字段的 UTF-8 文本。
func (f field) getString() string { return string(f.raw) }

// stringMap 解析 protobuf map<string,string>：每个条目是 field 1=key、2=value。
func stringMap(raw []byte) (map[string]string, error) {
	var key, val string
	var seenKey bool
	err := decodeFields(raw, func(f field) error {
		if f.wire != wireBytes {
			return nil
		}
		switch f.num {
		case 1:
			key, seenKey = f.getString(), true
		case 2:
			val = f.getString()
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	m := make(map[string]string)
	if seenKey {
		m[key] = val
	}
	return m, nil
}

// mergeStringMap 把一个 map 条目并入 dst。protobuf 的 map 在 wire 上表现为
// 重复的 message 字段，每个条目只含一对 key/value，因此必须逐条合并。
func mergeStringMap(dst map[string]string, raw []byte) (map[string]string, error) {
	kv, err := stringMap(raw)
	if err != nil {
		return nil, err
	}
	if dst == nil {
		dst = make(map[string]string, len(kv))
	}
	for k, v := range kv {
		dst[k] = v
	}
	return dst, nil
}
