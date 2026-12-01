// T9 · Stats 原子计数器与快照（docs/08 铁律：Stats atomic 计数器默认开启，
// 替代 onHit/onMiss 回调）。计数接线已由 T10 落地（生产路径各事件点 →
// counters.Add）；本文件只定义存储、快照类型与 Cache.Stats() 读取路径。

package cache

import "sync/atomic"

// statsCounters 是全局原子计数器组：仅保留锁外低频路径的计数器——
// loadOK/loadErr（GetOrLoad 回源路径，singleflight 去重后低频且不在
// 分片锁内）与 costPanics（CostFunc panic 的异常路径兜底计数）。写侧
// Add / 读侧 Load，全程无锁。
//
// C-5（ERC Wave 2 2026-12-01）：hits/misses/evictions 三计数器已下放
// per-shard（shard.hits/misses/evictions）——它们的 Add 全部位于分片锁
// 内（get 命中/未命中、accountRemoval 被逐计数），留在全局字段时 16 个
// 分片锁持有者对同一 cacheline 跨核并发 Add（RMW ping-pong，并发轮 CPU
// profile atomic.Add flat 7.6% 实证，perf 报告 C-5 观察项）。Stats() 改
// 为聚合 Σ shards[i].hits/misses/evictions（见其注释）。NFR 热路径开销
// ≤2ns/op 为单线程无争用口径。
type statsCounters struct {
	loadOK, loadErr, costPanics atomic.Int64
}

// Stats 是 Cache 计数器的不可变快照（docs/06 §4）。所有字段均为自构造
// 以来的累计值；快照按字段逐一原子读取，不保证跨字段的同一瞬间一致性
// （观测用途的 best-effort 语义）。
type Stats struct {
	// Hits 是 Get 命中的总次数。
	Hits int64
	// Misses 是 Get 未命中的总次数（含惰性过期按未命中处理，docs/06 §4）。
	Misses int64
	// Evictions 是所有原因被逐出的条目总数（docs/06 §4 口径）。
	Evictions int64
	// DroppedNotifications 是因通知队列满而丢弃的 OnRemoved 通知数
	// （docs/08 §3；未设置 OnRemoved 时恒为 0）。
	DroppedNotifications int64
	// LoadSuccesses 是 GetOrLoad 成功回源的总次数。
	LoadSuccesses int64
	// LoadErrors 是 GetOrLoad 回源失败的总次数。
	LoadErrors int64
	// CostFuncPanics 是 CostFunc panic 被 recover 的次数（回退 cost=1，
	// docs/08 HK-003）。
	CostFuncPanics int64
}

// Stats 返回当前计数器快照（docs/06 §4）。C-5（ERC Wave 2）：
// Hits/Misses/Evictions 为全部分片 per-shard 计数器求和（遍历 c.shards
// 逐一 Load 累加，顺序无要求）；其余字段读全局 statsCounters；
// DroppedNotifications 取自移除通知器的 dropped 计数，notifier 未构造
// （未设置 OnRemoved）时恒为 0。所有字段均为自构造以来的累计值；快照
// 按字段/分片逐一原子读取，不保证跨字段或跨分片的同一瞬间一致性
// （观测用途的 best-effort 语义——聚合不改变该语义，分片求和只是把
// 原先对全局字段的逐一读取换成对分片字段的逐一读取）。零堆分配
// （AllocsPerRun == 0，遍历 shards 切片无分配）。
func (c *Cache[K, V]) Stats() Stats {
	var dropped int64
	if c.notifier != nil {
		dropped = c.notifier.Dropped()
	}
	var st Stats
	st.DroppedNotifications = dropped
	st.LoadSuccesses = c.stats.loadOK.Load()
	st.LoadErrors = c.stats.loadErr.Load()
	st.CostFuncPanics = c.stats.costPanics.Load()
	for _, s := range c.shards {
		st.Hits += s.hits.Load()
		st.Misses += s.misses.Load()
		st.Evictions += s.evictions.Load()
	}
	return st
}
