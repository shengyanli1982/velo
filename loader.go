package cache

import (
	"context"
	"errors"
)

// ErrNoLoader 是 Options.Loader 为 nil 时 GetOrLoad 返回的哨兵错误
// （I-3 裁决：运行时可恢复情况返回 error 而非 panic，docs/09 §1）。
var ErrNoLoader = errors.New("velo/cache: GetOrLoad requires Options.Loader")

// GetOrLoad 返回 key 的缓存值；未命中时经 Options.Loader 回源并写回。
// 相同 key 的并发回源经 singleflight 合并：Loader 恰好执行一次，owner
// 与全部 waiter 共享结果（docs/07 §5、docs/06 §3.1）。
//
// 语义细节：
//   - 命中直接返回：不经 singleflight，Loader 调用数为 0；
//   - Loader 成功：singleflight fn 内 c.Set 写回（DefaultTTL），全部
//     调用方拿到同一值；
//   - Loader 失败：每个调用方在收到 err 前各自同步触发一次 OnLoadError
//     （执行点位于全部锁之外，docs/08 HK-002），err 原样传播——不包装、
//     不吞没（docs/09 §2.2）；
//   - Loader panic 不做 recover：singleflight 将其包装后 re-panic 给全部
//     调用方（宿主责任，docs/07 §5），该情形不触发 OnLoadError；
//   - Loader 调用 runtime.Goexit（如测试中 t.Fatal 误入 loader）时，所有
//     共享该次加载的调用方 goroutine（owner 与全部 waiter）按 singleflight
//     语义一并终止：GetOrLoad 不返回值、不触发 OnLoadError
//     （P2-D 文档补充 · 实现期追认 2026-11-30）；
//   - Options.Loader 为 nil 时返回 ErrNoLoader。
//
// 键归约限制（L5 P2-7，文档化不改代码）：非 string/int/int64/uint64 的键
// 类型经 fmt.Sprint 归约为字符串后作为 singleflight 键，理论上不同键字符串
// 化相同时，其回源会被合并（waiter 拿到另一键的加载结果）。
func (c *Cache[K, V]) GetOrLoad(ctx context.Context, key K) (V, error) {
	var zero V
	if v, ok := c.Get(key); ok {
		return v, nil
	}
	if c.opts.loader == nil {
		return zero, ErrNoLoader
	}
	// keyString 仅在未命中回源（冷路径）上发生；Get 命中路径绝不转换
	// （docs/06 §5，NFR-8）。
	v, err, _ := c.group.Do(keyString(key), func() (any, error) {
		val, lerr := c.opts.loader(ctx, key)
		if lerr != nil {
			return nil, lerr
		}
		c.Set(key, val)
		c.stats.loadOK.Add(1) // 回源成功恰计 1 次（singleflight 合并的 waiter 不重复计数）
		return val, nil
	})
	if err != nil {
		// 回源失败按"收到 error 的调用方"计数（与 OnLoadError 的触发口径
		// 一致，docs/07 §5 时序图 C1/C2）。
		c.stats.loadErr.Add(1)
		// OnLoadError 同步回调：此刻 singleflight 已释放其内部互斥锁、
		// 任何分片锁都未持有（docs/08 HK-002“锁外”契约）。每个收到
		// error 的调用方各触发一次（docs/07 §5 时序图 C1/C2）。
		if c.opts.onLoadError != nil {
			c.invokeOnLoadError(key, err)
		}
		return zero, err
	}
	val, _ := v.(V)
	return val, nil
}

// invokeOnLoadError 以 recover 包裹调用 OnLoadError：回调 panic 不击穿
// 主流程、不向外传播（docs/08 §4 HK-002），事件以 Error 级别经 logr
// 记录一次，字段遵循 docs/08 §5 约定（key + recover 值）。
func (c *Cache[K, V]) invokeOnLoadError(key K, err error) {
	defer func() {
		if r := recover(); r != nil {
			c.opts.logger.Error(nil, "velo/cache: OnLoadError callback panic", "key", key, "error", r)
		}
	}()
	c.opts.onLoadError(key, err)
}
