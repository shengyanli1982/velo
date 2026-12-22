// Stats 原子计数器与快照：Stats 原子计数器默认开启，
// 替代 onHit/onMiss 回调。计数接线已由生产路径各事件点 →
// counters.Add 落地；本文件只定义存储、快照类型与 Cache.Stats() 读取路径。

package cache

import (
	"math"
	"sync/atomic"
	"time"
)

// statsCounters 是全局原子计数器组：仅保留锁外低频路径的计数器——
// loadOK/loadErr（GetOrLoad 回源路径，singleflight 去重后低频且不在
// 分片锁内）与 costPanics（CostFunc panic 的异常路径兜底计数）。写侧
// Add / 读侧 Load，全程无锁。
//
// hits/misses/evictions 三计数器已下放 per-shard（shard.hits/misses/evictions）
// ——它们的 Add 全部位于分片锁内（get 命中/未命中、accountRemoval 被逐计数），
// 留在全局字段时 16 个分片锁持有者对同一 cacheline 跨核并发 Add
// （RMW ping-pong，并发轮 CPU profile 实证 flat 7.6%）。
// Stats() 改为聚合 Σ shards[i].hits/misses/evictions（见其注释）。
// NFR 热路径开销 ≤2ns/op 为单线程无争用口径。
type statsCounters struct {
	loadOK, loadErr, costPanics atomic.Int64
}

// Stats 是 Cache 计数器的不可变快照。所有字段均为自构造以来的累计值
// （StaleRatio/AvgTTL 例外——瞬时 gauge 均值，见字段注释）；
// 快照按字段逐一原子读取，不保证跨字段的同一瞬间一致性
// （观测用途的 best-effort 语义）。
type Stats struct {
	// Hits 是 Get 命中的总次数。
	Hits int64
	// Misses 是 Get 未命中的总次数（含惰性过期按未命中处理）。
	Misses int64
	// Evictions 是所有原因被逐出的条目总数；
	// 兼容契约：旧口径与加法点不变，恒等于 Evicted + Expired。
	Evictions int64
	// Evicted 是被 W-TinyLFU 准入/预算执法/内存压力回收移除的条目数。
	Evicted int64
	// Expired 是 TTL 到期移除的条目数（惰性过期 + janitor 抽样）。
	Expired int64
	// Deleted 是显式 Delete 成功移除的条目数
	// （DeleteFunc 的移除同计于此——与 Delete 同语义；Clear 不计入）。
	Deleted int64
	// Replaced 是 Set/SetWithTTL 覆写（含哈希碰撞顶替）投递的旧值数
	// （与 OnRemoved(Replaced) 事件一一对应；不受 notifier 是否装配影响）。
	Replaced int64
	// DroppedNotifications 是因通知队列满而丢弃的 OnRemoved 通知数
	// （未设置 OnRemoved 时恒为 0）。
	DroppedNotifications int64
	// LoadSuccesses 是 GetOrLoad 成功回源的总次数。
	LoadSuccesses int64
	// LoadErrors 是 GetOrLoad 回源失败的总次数。
	LoadErrors int64
	// CostFuncPanics 是 CostFunc panic 被 recover 的次数（回退 cost=1）。
	CostFuncPanics int64
	// StaleRatio 是各分片 staleEMA 的算术平均（值域 [0,1]；越高说明
	// 过期/陈旧越密集）——staleEMA 为 janitor 上一抽样 pass 的汇总进度
	// 密度 p=(Σexpired+Σstale)/Σsampled 的 5% 权重 EMA。
	// 类型例外声明：既有计数字段均 int64，本字段按语义取自然类型
	// （float64），快照 best-effort 语义不变。
	StaleRatio float64
	// AvgTTL 是各分片 avgTTLEMA 的算术平均——avgTTLEMA 为抽样命中的
	// 未过期条目剩余 TTL 的 2% 权重 EMA（本 pass 无 live 样本则不更新、
	// 保留前值）；从未有 TTL 条目的分片贡献 0，全库无 TTL 时 AvgTTL==0
	// （「0 稀释」观测口径而非缺陷，不做加权平均）。
	AvgTTL time.Duration
}

// Stats 返回当前计数器快照。
// Hits/Misses/Evictions 为全部分片 per-shard 计数器求和（遍历 c.shards
// 逐一 Load 累加，顺序无要求）；Evicted/Expired/Deleted/Replaced 四字段
// 同款分片求和（同一循环，形态不变）；其余字段读全局 statsCounters；
// DroppedNotifications 取自移除通知器的 dropped 计数，notifier 未构造
// （未设置 OnRemoved）时恒为 0。所有计数字段均为自构造以来的累计值；
// 快照按字段/分片逐一原子读取，不保证跨字段或跨分片的同一瞬间一致性
// （观测用途的 best-effort 语义——聚合不改变该语义，分片求和只是把原先
// 对全局字段的逐一读取换成对分片字段的逐一读取）。
// StaleRatio/AvgTTL：同一循环内追加读取 per-shard EMA 原子字段
// （写侧分片锁内、读侧原子——Stats 禁止拿分片锁）并取算术平均；
// 两字段是瞬时 gauge 均值而非累计值。
// 零堆分配（AllocsPerRun == 0，遍历 shards 切片无分配，EMA 还原为
// Float64bits 标量运算）。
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
	var staleSum float64
	// ttlSum 与 staleSum 同款 float64 累加——int64 累加在两个分片各含
	// 饱和 TTL 条目（saturatingExpireAt 允许 expireAt=MaxInt64，
	// 剩余 TTL ≈ 7.5e18 ns）时 Σ 越过 MaxInt64（9.22e18）回绕为负
	// → AvgTTL 报告负值（回归测试 TestStatsAvgTTLSumDoesNotOverflowInt64）。
	// float64 加法饱和于 ~1.8e308 不回绕；标量累加形态不变，零分配纪律保持。
	var ttlSum float64
	for _, s := range c.shards {
		st.Hits += s.hits.Load()
		st.Misses += s.misses.Load()
		st.Evictions += s.evictions.Load()
		// 四个分因 Σ：O(shards) 与零分配形态不变。
		st.Evicted += s.evicted.Load()
		st.Expired += s.expired.Load()
		st.Deleted += s.deleted.Load()
		st.Replaced += s.replaced.Load()
		// per-shard EMA Σ：原子读、零锁。
		// 从未有 TTL 条目的分片两字段为零值 → 贡献 0（「0 稀释」口径：
		// 观测口径而非缺陷，不做加权平均）。
		staleSum += math.Float64frombits(s.staleEMA.Load())
		ttlSum += float64(s.avgTTLEMA.Load())
	}
	// 算术平均；分片数恒 ≥ 1（normalizeOptions 保证 2 的幂，0 归一为
	// nextPowerOfTwo(NumCPU)），无需除零防御。AvgTTL 均值 ≤ 单分片上界
	// （avgTTLEMA 的 EMA 凸组合性质保证 ≤ MaxInt64 量级，写回值恒在
	// int64 界内）→ float64→Duration 转换不触发实现定义的越界行为。
	n := float64(len(c.shards))
	st.StaleRatio = staleSum / n
	st.AvgTTL = time.Duration(ttlSum / n)
	return st
}
