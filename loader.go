package cache

import (
	"context"
	"errors"
)

// ErrNoLoader 是 Options.Loader 为 nil 时 GetOrLoad 返回的哨兵错误。
var ErrNoLoader = errors.New("velo/cache: GetOrLoad requires Options.Loader")

// GetOrLoad 返回 key 的缓存值；未命中时经 Options.Loader 回源并写回。
// 相同 key 的并发回源经 singleflight 合并：Loader 恰好执行一次，leader
// 与全部 waiter 共享结果。
//
// waiter ctx 独立：每个调用方（含 leader）对 singleflight 结果通道与自身
// ctx 做 select——任一调用方的取消/超时只影响自己；leader ctx 取消后
// Loader 仍执行到底（fn 由 leader 的 ctx 驱动），成功结果仍写回缓存
// （后续 Get 命中）。ctx 先到的调用方返回 (零值, ctx.Err())，不计
// loadErr、不触发 OnLoadError（取消是本调用方自己的决定，不是回源失败）。
// 设计限定：若 Loader honor ctx，leader ctx 取消会表现为 fn 返回该 err——
// 此加载失败仍经 singleflight 共享给全部留守 waiter（各计 loadErr、各触发
// OnLoadError）。「只影响自己」指不被他人的取消/超时阻塞拖住，而非 leader
// 取消诱发的加载失败不共享。
//
// 语义细节：
//   - 命中直接返回：不经 singleflight，Loader 调用数为 0；
//   - Loader 成功：singleflight fn 内 c.Set 写回（DefaultTTL），全部
//     仍等待结果的调用方拿到同一值；
//   - Loader 失败：每个收到 err 的调用方各自同步触发一次 OnLoadError
//     （触发于返回 err 之前、全部锁之外），err 原样传播——不包装、不吞没；
//     已按自身 ctx 提前离开的调用方不计数、不触发；
//   - Loader panic 不做 recover：singleflight 在分离 goroutine 中不可恢复
//     地重放 panic，整个进程以退出码 2 崩溃——调用方收不到结果、无法 recover；
//     该情形不触发 OnLoadError；
//   - Loader 调用 runtime.Goexit（如测试中 t.Fatal 误入 loader）时，仅
//     执行 Loader 的 singleflight 内部 goroutine 终止（键照常清理，后续
//     调用重新回源）；调用方收不到任何结果，按自身 ctx 继续：阻塞至
//     ctx 触发后返回 (零值, ctx.Err())；
//   - Options.Loader 为 nil 时返回 ErrNoLoader。
//
// 键归约限制：非 string/int/int64/uint64 的键类型经 fmt.Sprint 归约为
// 字符串后作为 singleflight 键，理论上不同键字符串化相同时，其回源会被合并
// （waiter 拿到另一键的加载结果）。
func (c *Cache[K, V]) GetOrLoad(ctx context.Context, key K) (V, error) {
	var zero V
	if v, ok := c.Get(key); ok {
		return v, nil
	}
	if c.opts.loader == nil {
		return zero, ErrNoLoader
	}
	// keyString 仅在未命中回源（冷路径）上发生；Get 命中路径绝不转换。
	ch := c.group.DoChan(keyString(key), func() (any, error) {
		val, lerr := c.opts.loader(ctx, key)
		if lerr != nil {
			return nil, lerr
		}
		c.Set(key, val)
		c.stats.loadOK.Add(1) // 回源成功恰计 1 次（singleflight 合并的 waiter 不重复计数）
		return val, nil
	})
	select {
	case r := <-ch:
		if r.Err != nil {
			// 回源失败按"收到 error 的调用方"计数（与 OnLoadError 的触发口径
			// 一致）。已提前经自身 ctx 离开的调用方不计数、不触发。
			c.stats.loadErr.Add(1)
			// OnLoadError 同步回调：此刻 velo 侧不持任何分片锁/notifyMu；
			// singleflight 内部互斥与回调锁面正交、不构成环。每个收到 error
			// 的调用方各触发一次。
			if c.opts.onLoadError != nil {
				c.invokeOnLoadError(key, r.Err)
			}
			return zero, r.Err
		}
		val, _ := r.Val.(V)
		return val, nil
	case <-ctx.Done():
		// 取消 ≠ 回源失败：不计 loadErr、不触发 OnLoadError。
		// Loader（leader ctx 驱动）继续执行到底，成功结果仍写回缓存；本
		// 调用方的缓冲结果通道无接收者时由 singleflight 送达后丢弃，无
		// goroutine 泄漏。
		return zero, ctx.Err()
	}
}

// invokeOnLoadError 以 recover 包裹调用 OnLoadError：回调 panic 不击穿
// 主流程、不向外传播，事件以 Error 级别经 logr 记录一次（key + recover 值）。
func (c *Cache[K, V]) invokeOnLoadError(key K, err error) {
	defer func() {
		if r := recover(); r != nil {
			c.opts.logger.Error(nil, "velo/cache: OnLoadError callback panic", "key", key, "error", r)
		}
	}()
	c.opts.onLoadError(key, err)
}
