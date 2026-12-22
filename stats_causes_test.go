// 分因计数与 Stats 聚合契约测试。
// 覆盖：恒等式 Evictions==Evicted+Expired、四类操作独占归属、碰撞
// 顶替计入 Replaced、Clear 不触四计数器、Stats 聚合零分配。
// StaleRatio/AvgTTL 的 EMA 行为与空缓存零值覆盖见 effort_test.go。

package cache

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// 恒等式：任意（无并发）操作序列后，Stats.Evictions == Evicted + Expired
// 严格成立（混合逐出/过期/删除/覆写，跨分片聚合口径）。
func TestEvictionsIdentityEvictedPlusExpired(t *testing.T) {
	c := New[string, string](Options[string, string]{
		Shards:  2,
		MaxCost: 8, // 每分片预算 4：制造预算逐出
	})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now

	checkIdentity := func(step string) {
		t.Helper()
		st := c.Stats()
		require.Equal(t, st.Evicted+st.Expired, st.Evictions,
			"%s: Evictions must equal Evicted + Expired", step)
	}

	checkIdentity("empty")
	for i := range 12 { // 预算逐出
		c.Set("k"+strconv.Itoa(i), "v")
		checkIdentity("budget sets")
	}
	for i := range 4 { // 覆写
		c.Set("k"+strconv.Itoa(i), "vv")
		checkIdentity("overwrites")
	}
	for i := range 3 { // 显式删除
		c.Delete("k" + strconv.Itoa(i))
		checkIdentity("deletes")
	}
	for i := range 4 { // TTL 条目：惰性过期 + janitor 抽样过期各半
		c.SetWithTTL("t"+strconv.Itoa(i), "v", time.Minute)
	}
	fc.Advance(2 * time.Minute)
	c.Get("t0")       // lazy expiry
	c.Get("t1")       // lazy expiry
	c.sampleExpired() // janitor sampling reclaims t2/t3
	checkIdentity("expiries")

	st := c.Stats()
	require.NotZero(t, st.Evicted, "setup must produce both causes, got %+v", st)
	require.NotZero(t, st.Expired, "setup must produce both causes, got %+v", st)
}

// 分因归属：每类操作只增自己的计数器——Delete → Deleted；覆写 → Replaced；
// 预算逐出 → Evicted；过期（惰性 + janitor）→ Expired。各计数器互不干扰。
func TestCauseCountersAttributePerOperation(t *testing.T) {
	// 场景 A：Delete / 覆写（无预算、无 TTL —— 隔离干扰）
	c := New[string, string](Options[string, string]{Shards: 1})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")

	const n = 5
	for i := range n {
		c.Set("k"+strconv.Itoa(i), "v")
	}
	before := c.Stats()
	for i := range 3 {
		c.Delete("k" + strconv.Itoa(i))
	}
	c.Delete("absent") // 不存在键：零计数
	after := c.Stats()
	require.Equal(t, int64(3), after.Deleted-before.Deleted, "Deleted delta")
	require.Equal(t, before.Evictions, after.Evictions, "Delete must not touch Evictions")
	require.Equal(t, before.Evicted, after.Evicted, "Delete must not touch Evicted")
	require.Equal(t, before.Expired, after.Expired, "Delete must not touch Expired")
	require.Equal(t, before.Replaced, after.Replaced, "Delete must not touch Replaced")

	before = after
	const m = 4
	for i := range m {
		c.Set("k3", "vv"+strconv.Itoa(i)) // 覆写同键 M 次
	}
	after = c.Stats()
	require.Equal(t, int64(m), after.Replaced-before.Replaced, "Replaced delta")
	require.Equal(t, before.Evictions, after.Evictions, "overwrite must not touch Evictions")
	require.Equal(t, before.Evicted, after.Evicted, "overwrite must not touch Evicted")
	require.Equal(t, before.Expired, after.Expired, "overwrite must not touch Expired")
	require.Equal(t, before.Deleted, after.Deleted, "overwrite must not touch Deleted")

	// 场景 B：预算逐出 → 仅 Evicted 增（增量恰等于 Evictions 增量）
	cb := New[string, string](Options[string, string]{Shards: 1, MaxCost: 4})
	defer cb.Close()
	require.True(t, cb.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	beforeB := cb.Stats()
	for i := range 8 {
		cb.Set("b"+strconv.Itoa(i), "v")
	}
	afterB := cb.Stats()
	require.NotZero(t, afterB.Evicted-beforeB.Evicted, "budget eviction must increment Evicted, got %+v", afterB)
	require.Equal(t, afterB.Evictions, afterB.Evicted, "Evicted must equal Evictions (only cause in this scenario)")
	require.Zero(t, afterB.Expired, "budget eviction touched other causes: %+v", afterB)
	require.Zero(t, afterB.Deleted, "budget eviction touched other causes: %+v", afterB)
	require.Zero(t, afterB.Replaced, "budget eviction touched other causes: %+v", afterB)

	// 场景 C：过期（惰性 + janitor 抽样）→ 仅 Expired 增
	cc := New[string, string](Options[string, string]{Shards: 1})
	defer cc.Close()
	require.True(t, cc.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	fc := newFakeClock(1_700_000_000_000_000_000)
	cc.now = fc.Now

	cc.SetWithTTL("lazy", "v", time.Minute)
	beforeC := cc.Stats()
	fc.Advance(2 * time.Minute)
	cc.Get("lazy") // 惰性过期
	afterC := cc.Stats()
	require.Equal(t, int64(1), afterC.Expired-beforeC.Expired, "lazy expiry Expired delta")
	require.Equal(t, beforeC.Evicted, afterC.Evicted, "lazy expiry must not touch Evicted")
	require.Equal(t, beforeC.Deleted, afterC.Deleted, "lazy expiry must not touch Deleted")
	require.Equal(t, beforeC.Replaced, afterC.Replaced, "lazy expiry must not touch Replaced")

	cc.SetWithTTL("swept", "v", time.Minute)
	beforeC = cc.Stats()
	fc.Advance(2 * time.Minute)
	cc.sampleExpired() // janitor 抽样过期
	afterC = cc.Stats()
	require.Equal(t, int64(1), afterC.Expired-beforeC.Expired, "janitor expiry Expired delta")
	require.Equal(t, beforeC.Evicted, afterC.Evicted, "janitor expiry must not touch Evicted")
	require.Equal(t, beforeC.Deleted, afterC.Deleted, "janitor expiry must not touch Deleted")
	require.Equal(t, beforeC.Replaced, afterC.Replaced, "janitor expiry must not touch Replaced")
	// 惰性过期计入 Misses 属既有口径；Expire/janitor 不计读计数
	require.Zero(t, afterC.Hits, "expiry paths must not count Hits")
}

// 碰撞顶替计入 Replaced：同哈希异键场景下，Set 覆盖占用者视为替换，
// 与真覆写同计数。
func TestCollisionReplacementCountsAsReplaced(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1})
	defer c.Close()
	s := c.shards[0]

	// 白盒注入：target 的哈希槽位被 "other" 占据
	target := "target"
	h := c.hashFn(target)
	s.items[h] = entry[string, string]{key: "other", value: "vv", idx: nilIdx, expireAt: 0, cost: 2}
	s.costSum = 2
	c.totalCost.Store(2)

	before := c.Stats()
	c.Set(target, "abc") // 碰撞顶替
	after := c.Stats()

	require.Equal(t, int64(1), after.Replaced-before.Replaced, "collision displacement counts as Replaced")
	require.Equal(t, before.Evictions, after.Evictions, "collision replacement must not touch Evictions")
	require.Equal(t, before.Evicted, after.Evicted, "collision replacement must not touch Evicted")
	require.Equal(t, before.Expired, after.Expired, "collision replacement must not touch Expired")
	require.Equal(t, before.Deleted, after.Deleted, "collision replacement must not touch Deleted")
	require.Equal(t, target, s.items[h].key, "occupant displaced")
}

// Clear 移除不计入任何 cause 字段：构造四类计数全部非零后 Clear，
// 四字段（含 Evictions/Hits/Misses）逐一不变，且数据面已清空。
func TestClearDoesNotTouchCauseCounters(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1, MaxCost: 20})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now

	// 先在预算充裕期确定性制造 Replaced/Deleted/Expired（无逐出干扰），
	// 最后用超预算写入洪水制造 Evicted（victim 选择依赖频率比较，
	// 只断言 >0 不钉具体值）。
	c.Set("ow", "v1")
	c.Set("ow", "v2") // Replaced
	c.Set("del", "v")
	c.Delete("del") // Deleted
	c.SetWithTTL("t", "v", time.Minute)
	fc.Advance(2 * time.Minute)
	c.Get("t") // Expired（惰性）
	for i := range 25 {
		c.Set("k"+strconv.Itoa(i), "v") // Evicted（预算/容量逐出）
	}

	before := c.Stats()
	require.NotZero(t, before.Evicted, "setup must make all four causes non-zero, got %+v", before)
	require.NotZero(t, before.Expired, "setup must make all four causes non-zero, got %+v", before)
	require.NotZero(t, before.Deleted, "setup must make all four causes non-zero, got %+v", before)
	require.NotZero(t, before.Replaced, "setup must make all four causes non-zero, got %+v", before)

	c.Clear()

	after := c.Stats()
	require.Equal(t, before.Evicted, after.Evicted, "Clear must not touch Evicted")
	require.Equal(t, before.Expired, after.Expired, "Clear must not touch Expired")
	require.Equal(t, before.Deleted, after.Deleted, "Clear must not touch Deleted")
	require.Equal(t, before.Replaced, after.Replaced, "Clear must not touch Replaced")
	require.Equal(t, before.Evictions, after.Evictions, "Clear must not touch legacy Evictions")
	require.Equal(t, before.Hits, after.Hits, "Clear must not touch legacy Hits")
	require.Equal(t, before.Misses, after.Misses, "Clear must not touch legacy Misses")
	require.Zero(t, c.Size(), "data plane emptied")
}

// Stats 聚合零分配（六字段全标量，聚合 O(shards) 无锁 Σ）；
// 白盒注入 per-shard 计数验证四个 Σ 的聚合正确。
func TestStatsAggregationZeroAllocsWithSixNewFields(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 2})
	defer c.Close()

	// 白盒注入：跨分片分布
	c.shards[0].evicted.Store(1)
	c.shards[1].evicted.Store(2)
	c.shards[0].expired.Store(3)
	c.shards[1].expired.Store(4)
	c.shards[0].deleted.Store(5)
	c.shards[1].deleted.Store(6)
	c.shards[0].replaced.Store(7)
	c.shards[1].replaced.Store(8)
	c.shards[0].evictions.Store(4) // 恒等式样本：1+3
	c.shards[1].evictions.Store(6) // 2+4

	var sink Stats
	assertNoAllocs(t, func() { sink = c.Stats() })

	require.Equal(t, int64(3), sink.Evicted, "aggregated Evicted")
	require.Equal(t, int64(7), sink.Expired, "aggregated Expired")
	require.Equal(t, int64(11), sink.Deleted, "aggregated Deleted")
	require.Equal(t, int64(15), sink.Replaced, "aggregated Replaced")
	require.Equal(t, sink.Evicted+sink.Expired, sink.Evictions, "identity broken in aggregation")
}

// Delete 命中"已过期未回收"条目 → 归类 Expired 而非 Deleted。
// 过期判定以惰性过期为单一判定源：同一逻辑状态（条目已过期、尚未被回收）
// 经 Delete 与经 DeleteFunc 均得 Expired，"存在"的删除语义口径为"存在且未过期"。
// 验收形态：SetWithTTL(1s) → 推进 2s → Delete → Expired=1 / Evictions=1 / Deleted=0。
func TestDeleteOnExpiredCountsAsExpiredNotDeleted(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now

	// —— Delete 公开入口：过期命中 → Expired/Evictions 各 +1、Deleted 零增 ——
	c.SetWithTTL("k1", "v", time.Second)
	before := c.Stats()
	fc.Advance(2 * time.Second)
	c.Delete("k1")
	after := c.Stats()
	require.Equal(t, int64(1), after.Expired-before.Expired,
		"Delete-on-expired must reclaim via the single source")
	require.Equal(t, int64(1), after.Evictions-before.Evictions,
		"Expired is an eviction cause")
	require.Equal(t, before.Deleted, after.Deleted,
		"an expired entry is logically absent — not an explicit deletion")
	require.Equal(t, before.Evicted, after.Evicted, "Delete-on-expired must not touch Evicted")
	require.Equal(t, before.Replaced, after.Replaced, "Delete-on-expired must not touch Replaced")
	// 记账闭环：条目已移除、totalCost 恰一次扣减（reclaim 锁内完成，
	// Delete 不得二次扣减）——与 Get 惰性过期路径完全对称。
	require.Zero(t, c.WeightedSize(), "totalCost decremented exactly once via reclaim")
	require.False(t, c.ContainsKey("k1"), "entry must be gone after Delete-on-expired")

	// —— 幂等：对已回收 key 再 Delete → no-op 零计数（既有"不存在是 no-op"契约）——
	c.Delete("k1")
	again := c.Stats()
	require.Equal(t, after.Deleted, again.Deleted, "second Delete on a reclaimed key must not touch Deleted")
	require.Equal(t, after.Expired, again.Expired, "second Delete on a reclaimed key must not touch Expired")
	require.Equal(t, after.Evictions, again.Evictions, "second Delete on a reclaimed key must not touch Evictions")

	// —— shard 级返回契约：del 命中过期条目 → (0, false)——记账已在
	// reclaim 内完成（含 totalCost 扣减），调用方据返回值不得二次扣减 ——
	c.SetWithTTL("k2", "v", time.Second)
	fc.Advance(2 * time.Second)
	s := c.shards[0]
	cost, ok := s.del("k2", c.hashFn("k2"), c.now)
	require.False(t, ok, "del on expired must report not-deleted")
	require.Zero(t, cost, "del on expired must return zero cost")
	require.Zero(t, c.WeightedSize(), "no double decrement after shard-level del-on-expired")

	// —— 惰性时钟纪律 + 常态路径对照：无 TTL 条目 Delete 零读钟；
	// 未过期 TTL 条目恰一次读钟（过期判定）且仍走 removeDeleted 原路径 ——
	c.Set("plain", "v")                  // defaultTTL=0 → expireAt=0
	c.SetWithTTL("live", "v", time.Hour) // 带 TTL 未过期
	beforePlain := c.Stats()
	reads := 0
	base := fc.Now()
	c.now = func() int64 { reads++; return base }
	c.Delete("plain")
	require.Zero(t, reads, "lazy clock: read only when expireAt!=0")
	c.Delete("live")
	require.Equal(t, 1, reads, "exactly one clock read for the expiry check")
	// plain（无 TTL）与 live（未过期）都必须走 removeDeleted 原路径 → Deleted +2。
	after3 := c.Stats()
	require.Equal(t, beforePlain.Deleted+2, after3.Deleted,
		"unexpired must go through removeDeleted")
}

// Set/SetWithTTL 覆写命中"已过期未回收"旧条目 → 归类 Expired 而非 Replaced。
// Redis 语义下 SET 命中逻辑过期键 = 惰性过期（Expired 记账）+ 新键插入（准入喂频）——
// 过期旧值不构成"被新值替换"，Replaced 语义限定于存活旧值的覆写（含碰撞顶替）。
func TestSetOnExpiredCountsAsExpiredNotReplaced(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now

	c.SetWithTTL("k", "old", time.Second)
	before := c.Stats()
	fc.Advance(2 * time.Second) // "k" 已过期未回收
	c.Set("k", "new")           // 覆写命中过期旧条目

	after := c.Stats()
	require.Equal(t, int64(1), after.Expired-before.Expired,
		"Set-on-expired must classify as Expired")
	require.Equal(t, before.Replaced, after.Replaced,
		"an expired old value is not a replacement")
	require.Equal(t, int64(1), after.Evictions-before.Evictions,
		"Expired is an eviction cause")
	require.Equal(t, before.Deleted, after.Deleted, "Set-on-expired must not touch Deleted")
	require.Equal(t, before.Evicted, after.Evicted, "Set-on-expired must not touch Evicted")
	require.Equal(t, after.Evicted+after.Expired, after.Evictions, "identity broken")
	// 新值按新 key 路径插入且可读；两层记账一致（旧 cost 在 reclaim 内恰
	// 一次扣减，新 cost 经 set 返回的 delta 同步——不得二次扣减/漏记）。
	v, ok := c.Get("k")
	require.True(t, ok, "new value must be readable")
	require.Equal(t, "new", v, "new value must be readable")
	require.Equal(t, int64(1), c.WeightedSize(), "old cost reclaimed once, new cost accounted")

	// 对照：存活旧值的覆写仍走 Replaced 原路径（既有语义零漂移）。
	before2 := c.Stats()
	c.Set("k", "newer")
	after2 := c.Stats()
	require.Equal(t, int64(1), after2.Replaced-before2.Replaced,
		"original semantics must not drift")
	require.Equal(t, before2.Expired, after2.Expired, "live overwrite must not touch Expired")
	require.Equal(t, before2.Evictions, after2.Evictions, "live overwrite must not touch Evictions")
}
