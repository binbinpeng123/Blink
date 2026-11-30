package store

import (
	"sort"
	"sync"
)

// keyLocker 按 key 提供互斥，避免不同对象互相阻塞。
//
// 为什么不用一把全局互斥锁：大对象写入可能持续数秒（GB 级模型权重），
// 全局锁会让所有其他对象的读写排队 —— 边端并发上传几个模型时直接退化成串行。
//
// 为什么不用固定的锁数组（striped locks）：锁数量固定时，
// 两个不同 key 仍会因哈希冲突而互相等待，且冲突概率随对象数上升。
// 这里改为**按需创建、引用计数归零即回收**，既无冲突也无泄漏。
type keyLocker struct {
	mu    sync.Mutex
	locks map[string]*lockEntry
}

type lockEntry struct {
	mu   sync.Mutex
	refs int
}

func newKeyLocker() *keyLocker {
	return &keyLocker{locks: make(map[string]*lockEntry)}
}

// Lock 获取 key 的锁并返回解锁函数。
func (l *keyLocker) Lock(key string) func() {
	l.mu.Lock()
	e, ok := l.locks[key]
	if !ok {
		e = &lockEntry{}
		l.locks[key] = e
	}
	e.refs++
	l.mu.Unlock()

	e.mu.Lock()

	return func() {
		e.mu.Unlock()

		l.mu.Lock()
		e.refs--
		if e.refs == 0 {
			// 引用计数归零：没人持有或等待，可以安全删除条目。
			// 必须在持有 l.mu 时判断并删除，否则可能与新来的 Lock 竞争。
			delete(l.locks, key)
		}
		l.mu.Unlock()
	}
}

// keyRWLocker 按 key 提供读写锁，用于桶级"生命周期 vs 写入"协调。
//
// 为什么单独一份而不是给 keyLocker 加模式：keyLocker 是互斥锁，
// 用它保护桶会让同一桶上的读写在写路径之间也互相阻塞 —— 边端并发上传
// 几个模型时直接退化成串行。这里读锁只被写路径持有，写锁只被建/删桶
// 持有，同桶的并发写仍然完全并行。
//
// 与 keyLocker 一样按需创建、引用计数归零即回收。注意 Go 的 RWMutex
// 不允许递归读锁（有写者在等时新读者会阻塞），因此各公开写方法只在
// 入口取一次读锁，内部不得再次获取同一桶的读锁。
type keyRWLocker struct {
	mu    sync.Mutex
	locks map[string]*rwLockEntry
}

type rwLockEntry struct {
	mu   sync.RWMutex
	refs int
}

func newKeyRWLocker() *keyRWLocker {
	return &keyRWLocker{locks: make(map[string]*rwLockEntry)}
}

// RLock 获取 key 的读锁并返回解锁函数。
func (l *keyRWLocker) RLock(key string) func() {
	e := l.acquire(key)
	e.mu.RLock()
	return func() {
		e.mu.RUnlock()
		l.release(key, e)
	}
}

// Lock 获取 key 的写锁并返回解锁函数。
func (l *keyRWLocker) Lock(key string) func() {
	e := l.acquire(key)
	e.mu.Lock()
	return func() {
		e.mu.Unlock()
		l.release(key, e)
	}
}

// acquire 取出或创建条目，并在**等待锁之前**完成引用计数，
// 这样 release 在条目仍被其他人持有或等待时不会误删。
func (l *keyRWLocker) acquire(key string) *rwLockEntry {
	l.mu.Lock()
	defer l.mu.Unlock()
	e, ok := l.locks[key]
	if !ok {
		e = &rwLockEntry{}
		l.locks[key] = e
	}
	e.refs++
	return e
}

func (l *keyRWLocker) release(key string, e *rwLockEntry) {
	l.mu.Lock()
	defer l.mu.Unlock()
	e.refs--
	if e.refs == 0 {
		delete(l.locks, key)
	}
}

// sortStrings 按字节序排序，供 LIST 使用。
//
// 用字节序而非字典序：S3 规定 LIST 结果按 key 的 UTF-8 字节序排列，
// 两者对 ASCII 一致，对非 ASCII 则可能不同（例如中文）。
// sort.Strings 恰好就是字节序比较，这里包一层以便集中说明该约定。
func sortStrings(s []string) { sort.Strings(s) }
