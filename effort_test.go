// janitor 自适应 effort、stale/avgTTL EMA 与 Stats 接线契约测试。
// 纪律：假时钟白盒注入沿用 newFakeClockCache（先 janitor.shutdown 建立
// happens-before 再覆写 c.now）；时间硬钳用「按读取次数推进」的可推进假
// 时钟覆盖（假时钟不推进时硬钳不触发属测试形态而非缺陷）；
// 全程无真实 sleep、无 -bench。

package cache

import (
	"math"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// effortTestT0 是本文件假时钟的统一 UnixNano 起点（仓库既有测试同款取值）。
const effortTestT0 = 1_700_000_000_000_000_000

// staleEMAOf 白盒读取分片 staleEMA（atomic.Uint64 存 Float64bits）。
func staleEMAOf(s *shard[string, string]) float64 {
	return math.Float64frombits(s.staleEMA.Load())
}

// effortOf 返回分片下一 pass 的 effort 取值（读该分片自身的 staleEMA
// 经 janitorEffort 映射，单一数据源）。
func effortOf(s *shard[string, string]) int {
	return janitorEffort(staleEMAOf(s))
}

// 高过期密度（>30%）负载连续 pass → effort 有机升至 4；
// 白盒钉住每轮样本数 80（单 pass 预算 = janitorMaxRounds×janitorSample×4 = 400）；
// 同规模（800 条）过期条目的滞留 pass 数相对固定 effort=1 基线下降（2 vs 8）。
func TestEffortRampsToFourUnderHighStaleDensity(t *testing.T) {
	c, fc := newFakeClockCache(t, effortTestT0)
	s := c.shards[0]

	// —— 段 A：高密度（>30%）持续负载，effort 有机爬升 ——
	// 每周期注入 100 条 1ms TTL 并推进 2ms（全部过期）；100 条 1h live
	// 填充使密度稳定在 ≥ 100/(200+滞留) > 30%（滞留在 effort 低位期累积，
	// 密度更高 → EMA 爬升更快）。
	const liveFill = 100
	for i := range liveFill {
		c.SetWithTTL("live-"+strconv.Itoa(i), "v", time.Hour)
	}
	const batch = 100
	ramped := false
	for cycle := range 60 {
		for i := range batch {
			c.SetWithTTL("exp-"+strconv.Itoa(cycle)+"-"+strconv.Itoa(i), "v", time.Millisecond)
		}
		fc.Advance(2 * time.Millisecond)
		c.sampleExpired()
		if effortOf(s) == 4 {
			ramped = true
			break
		}
	}
	require.True(t, ramped, "effort did not reach 4 within 60 high-density (>30%%) passes (staleEMA = %v)", staleEMAOf(s))

	// —— 段 B：白盒钉住每轮样本数 80（单 pass 预算 = 5 轮 × 80 = 400）——
	// 先排空残池：推进 2h 令 live 填充也过期，抽样清至空池。
	fc.Advance(2 * time.Hour)
	for i := 0; i < 20 && len(s.items) > 0; i++ {
		c.sampleExpired()
	}
	require.Empty(t, s.items, "drain failed: items must be 0 before the budget pin")
	const backlog = 500
	for i := range backlog {
		c.SetWithTTL("pin-"+strconv.Itoa(i), "v", time.Millisecond)
	}
	fc.Advance(2 * time.Millisecond)
	effort := effortOf(s)
	require.Equal(t, 4, effort, "precondition: effort before the budget pin")
	c.sampleExpired()
	// 同质全过期池：每轮恰清 sample 个 → 单 pass 恰清 5×80=400、剩 100。
	// effort≤3 时预算 ≤300 → 剩余 ≥200，本断言即钉住每轮样本数 80。
	want := backlog - janitorMaxRounds*janitorSample*effort
	require.Len(t, s.items, want, "items after one effort-4 pass over %d expired (per-round sample must be janitorSample×4 = 80)", backlog)
	require.Len(t, s.ttlIdx, want, "ttlIdx after the budget-pin pass (cleaned slots compacted in place)")

	// —— 段 C：滞留 pass 数对照（同规模 800 条过期：自适应 vs 固定 effort=1）——
	c.sampleExpired() // 清掉段 B 残留 100 条（effort 4 单 pass 足够）
	require.Empty(t, s.items, "residual drain failed: items must be 0 before the comparison")
	const scale = 800
	for i := range scale {
		c.SetWithTTL("adp-"+strconv.Itoa(i), "v", time.Millisecond)
	}
	fc.Advance(2 * time.Millisecond)
	adaptive := 0
	for adaptive < 30 && len(s.items) > 0 {
		c.sampleExpired()
		adaptive++
	}
	// 基线臂：独立缓存同规模同形态；每 pass 前将 staleEMA 清零强制
	// effort=1（白盒等价「固定 effort=1」，不修改任何包内常量）。
	c2, fc2 := newFakeClockCache(t, effortTestT0)
	s2 := c2.shards[0]
	for i := range scale {
		c2.SetWithTTL("base-"+strconv.Itoa(i), "v", time.Millisecond)
	}
	fc2.Advance(2 * time.Millisecond)
	baseline := 0
	for baseline < 30 && len(s2.items) > 0 {
		s2.staleEMA.Store(0) // 固定 effort=1 基线（每 pass 重取前都被清零）
		c2.sampleExpired()
		baseline++
	}
	require.Equal(t, 2, adaptive, "adaptive passes: 800 / (5×80)")
	require.Equal(t, 8, baseline, "baseline passes: 800 / (5×20)")
	require.Less(t, adaptive, baseline, "stale lingering passes must shrink vs the fixed effort=1 baseline")
}

// 密度 <10% 持续 pass → effort 回落至 1（EMA 收敛后）并保持。
func TestEffortFallsBackToOneAtLowDensity(t *testing.T) {
	c, fc := newFakeClockCache(t, effortTestT0)
	s := c.shards[0]

	// 低密度负载：500 条 live（1h）+ 20 条过期（1ms），过期条目均匀散布
	// （每 25 个槽位 1 条）——初始密度 20/520 ≈ 3.8% < 10%，且任意抽样
	// 窗口的局部密度同量级（无块状偏置）。
	const liveN, expiredN = 500, 20
	for i := range liveN {
		if i%(liveN/expiredN) == 0 {
			c.SetWithTTL("exp-"+strconv.Itoa(i/(liveN/expiredN)), "v", time.Millisecond)
		}
		c.SetWithTTL("live-"+strconv.Itoa(i), "v", time.Hour)
	}
	fc.Advance(2 * time.Millisecond) // 仅 20 条过期；500 条 live 存活

	// 白盒预置 staleEMA=0.5（等价高密度期后的有机取值）→ 起始 effort=4。
	s.staleEMA.Store(math.Float64bits(0.5))
	require.Equal(t, 4, effortOf(s), "precondition: effort at staleEMA=0.5")

	// 低密度持续 pass → EMA 衰减跌破 0.10 档位 → effort 回落 1。
	fell := false
	for range 100 {
		c.sampleExpired()
		if effortOf(s) == 1 {
			fell = true
			break
		}
	}
	require.True(t, fell, "effort did not fall back to 1 within 100 low-density (<10%%) passes (staleEMA = %v)", staleEMAOf(s))
	ema := staleEMAOf(s)
	require.Less(t, ema, 0.10, "staleEMA at effort 1 (effort step boundary)")

	// 排空残留过期条目（散布 20 条被抽样窗口逐次回收）；随后纯 live 池
	// p≡0 → EMA 严格单调衰减，为稳定性断言提供确定性前提。
	expiredLeft := func() bool {
		now := fc.Now()
		for _, e := range s.items {
			if e.expireAt != 0 && now >= e.expireAt {
				return true
			}
		}
		return false
	}
	for i := 0; i < 150 && expiredLeft(); i++ {
		c.sampleExpired()
	}
	require.False(t, expiredLeft(), "low-density expired stock never drained (sampling must eventually reclaim it)")
	for i := 0; i < 200 && effortOf(s) != 1; i++ {
		c.sampleExpired() // 纯 live 池：p≡0 → EMA 按 0.95 系数严格衰减 → 必回 1
	}
	// 稳定性：再 5 个 pass effort 恒 1（EMA 单调衰减不回弹）。
	for i := range 5 {
		c.sampleExpired()
		require.Equal(t, 1, effortOf(s), "stability pass %d: EMA must keep decaying on a pure-live pool", i)
	}
}

// 时间硬钳——可推进假时钟使首轮即超 25ms → 本 pass 立即结束、
// 剩余分片本 tick 跳过（条目/池/EMA 全零触碰）、下 tick 照常恢复。
// 脚本推进量 26ms = 钳值 + 1ms 余量；若上调钳值须同步调大推进量。
func TestPassAbortsOn25msHardClamp(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 2})
	t.Cleanup(c.Close)
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed before white-box clock injection")
	fc := newFakeClock(effortTestT0)
	c.now = fc.Now

	// 两分片各 30 条过期条目（同质池 → 每轮清理数确定）。
	keysFor := func(shardIdx, n int) []string {
		var keys []string
		for i := 0; len(keys) < n; i++ {
			k := "clamp-" + strconv.Itoa(shardIdx) + "-" + strconv.Itoa(i)
			if int(c.hashFn(k)&c.shardMask) == shardIdx {
				keys = append(keys, k)
			}
		}
		return keys
	}
	const perShard = 30
	for _, k := range keysFor(0, perShard) {
		c.SetWithTTL(k, "v", time.Millisecond)
	}
	for _, k := range keysFor(1, perShard) {
		c.SetWithTTL(k, "v", time.Millisecond)
	}
	fc.Advance(2 * time.Millisecond) // 全部过期
	s0, s1 := c.shards[0], c.shards[1]
	require.Len(t, s0.items, perShard, "fixture shard0 items")
	require.Len(t, s1.items, perShard, "fixture shard1 items")

	// 可推进假时钟（按读取次数脚本推进）：pass 首读 = 起点，其后恒返回
	// 起点+26ms —— 首次轮边界检查（每分片每轮结束）即超 25ms 硬钳。
	passStart := fc.Now()
	overClamp := passStart + int64(26*time.Millisecond)
	var reads atomic.Int64
	c.now = func() int64 {
		if reads.Add(1) == 1 {
			return passStart
		}
		return overClamp
	}

	c.sampleExpired() // tick 1：shard0 首轮结束触发硬钳 → 本 pass 立即结束

	// shard0：仅执行了第 1 轮——恰清 janitorSample(20) 条、剩 10
	//（若钳未生效，续轮会把 30 条全清）。
	require.Len(t, s0.items, perShard-janitorSample, "shard0 must stop at the first round boundary after the clamped pass")
	// shard1：本 tick 零访问（条目全留、池原样、EMA 从未更新）。
	require.Len(t, s1.items, perShard, "remaining shards skipped this tick: items untouched")
	require.Len(t, s1.ttlIdx, perShard, "remaining shards skipped this tick: ttlIdx untouched")
	require.Equal(t, uint64(0), s1.staleEMA.Load(), "shard1 staleEMA must stay zero — a skipped shard never samples")
	require.Equal(t, int64(0), s1.avgTTLEMA.Load(), "shard1 avgTTLEMA must stay zero — a skipped shard never samples")
	// shard0 的 EMA 照常更新：硬钳退出也是 pass 结束。
	require.Positive(t, staleEMAOf(s0), "shard0 staleEMA must absorb the clamped pass density (pass-end update fires on clamp exit too)")

	// tick 2 恢复：时钟不再推进（pass 内 Δ 恒 0）→ 硬钳不触发 → 双分片清完。
	c.sampleExpired()
	require.Empty(t, s0.items, "recovery tick: next tick proceeds as usual (shard0)")
	require.Empty(t, s1.items, "recovery tick: next tick proceeds as usual (shard1)")
	require.Empty(t, s0.ttlIdx, "recovery tick: ttlIdx drained (shard0)")
	require.Empty(t, s1.ttlIdx, "recovery tick: ttlIdx drained (shard1)")
}

// 50% 过期密度负载 → StaleRatio 收敛 0.5±0.05
// （进入容差带且连续 5 周期保持）；对照臂全部长 TTL 零过期 →
// 同等 pass 数后 StaleRatio < 0.05。
func TestStaleEMAConvergesToDensity(t *testing.T) {
	// —— 臂 A：50% 密度稳态负载 ——
	// 池 ≫ 单 pass 抽样预算（欠抽样区制）→ 每轮窗口都是新鲜 50% 混合、
	// 进度占比恒 >25% → 5 轮满额执行，p = 进度/检视 ≈ 密度，与 effort 无关
	//（消除「effort 升高 → 过采样 live → p 被稀释」的反馈失真）；
	// live:expired 交替放置消除窗口局部偏置。均衡点：注入 200/周期
	// = effort4 清理率 0.5×400 → 密度稳态 50%。
	c, fc := newFakeClockCache(t, effortTestT0)
	const pairs = 5000
	for i := range pairs {
		c.SetWithTTL("exp-"+strconv.Itoa(i), "v", time.Millisecond)
		c.SetWithTTL("live-"+strconv.Itoa(i), "v", time.Hour)
	}
	fc.Advance(2 * time.Millisecond)
	const inject = 200
	inBand, convergedAt := 0, -1
	var ratio float64
	for cycle := range 100 {
		for i := range inject {
			c.SetWithTTL("c"+strconv.Itoa(cycle)+"-"+strconv.Itoa(i), "v", time.Millisecond)
		}
		fc.Advance(2 * time.Millisecond)
		c.sampleExpired()
		ratio = c.Stats().StaleRatio
		if math.Abs(ratio-0.5) <= 0.05 {
			inBand++
			if inBand >= 5 {
				convergedAt = cycle
				break
			}
		} else {
			inBand = 0
		}
	}
	require.GreaterOrEqual(t, convergedAt, 0, "StaleRatio did not converge to 0.5±0.05 within 100 passes at 50%% density (last = %v)", ratio)

	// —— 臂 B：全部长 TTL 零过期对照（同等 pass 数）——
	c2, fc2 := newFakeClockCache(t, effortTestT0)
	for i := range 1000 {
		c2.SetWithTTL("l-"+strconv.Itoa(i), "v", time.Hour)
	}
	for range convergedAt + 1 {
		fc2.Advance(2 * time.Millisecond)
		c2.sampleExpired()
	}
	require.Less(t, c2.Stats().StaleRatio, 0.05, "zero-expiry control after %d passes", convergedAt+1)
}

// 固定 TTL=10s 的条目集新鲜写入后多次 pass → AvgTTL ∈ (0,10s]
// 且随时间推进递减。确定性构造：全部条目同刻写入同 TTL → 任意抽样窗口
// 的 remaining 相同 → EMA 轨迹无随机性（每 pass 检视 20 个 live 样本，
// 亏量系数 0.98^20 ≈ 0.668）。
func TestAvgTTLEMAWithinBoundsAndDecays(t *testing.T) {
	c, fc := newFakeClockCache(t, effortTestT0)
	const n = 100
	const ttl = 10 * time.Second
	for i := range n {
		c.SetWithTTL("k-"+strconv.Itoa(i), "v", ttl)
	}

	// 预热：时钟冻结多 pass → EMA 自下而上逼近 10s（凸组合恒 ≤ 10s；
	// 20 pass 后亏量 0.668^20 ≈ 3e-4 → > 9.99s，为递减断言留出确定余量）。
	for range 20 {
		c.sampleExpired()
	}
	a := c.Stats().AvgTTL
	require.Positive(t, a, "AvgTTL after warm-up must be in (0, 10s]")
	require.LessOrEqual(t, a, ttl, "AvgTTL after warm-up must be in (0, 10s]")

	// 时钟推进 → 剩余 TTL 缩短 → EMA 必须递减（9 + (a−9)×0.668 ≈ 9.67s）。
	fc.Advance(time.Second)
	c.sampleExpired()
	b := c.Stats().AvgTTL
	require.Positive(t, b, "AvgTTL at +1s must be in (0, 10s]")
	require.LessOrEqual(t, b, ttl, "AvgTTL at +1s must be in (0, 10s]")
	require.Less(t, b, a, "AvgTTL must decay as time advances")

	fc.Advance(time.Second)
	c.sampleExpired()
	d := c.Stats().AvgTTL
	require.Positive(t, d, "AvgTTL at +2s must be in (0, 10s]")
	require.LessOrEqual(t, d, ttl, "AvgTTL at +2s must be in (0, 10s]")
	require.Less(t, d, b, "AvgTTL must keep decaying")
}

// effort 映射与 Stats 读数消费同一份 per-shard EMA——白盒读 s.staleEMA/
// s.avgTTLEMA 与 Stats() 聚合值逐位一致；结构断言：shard 上恰一份 EMA
// 状态（两字段），Cache 上零份（禁止两套 EMA）。
func TestEffortAndStatsShareSingleEMASource(t *testing.T) {
	c, fc := newFakeClockCache(t, effortTestT0)
	s := c.shards[0]
	// 混合负载：50 过期 + 50 live 交替 → 单 pass 后两份 EMA 均非零。
	for i := range 50 {
		c.SetWithTTL("exp-"+strconv.Itoa(i), "v", time.Millisecond)
		c.SetWithTTL("live-"+strconv.Itoa(i), "v", time.Hour)
	}
	fc.Advance(2 * time.Millisecond)
	c.sampleExpired()

	stale := staleEMAOf(s)
	avg := s.avgTTLEMA.Load()
	require.Positive(t, stale, "both EMAs must absorb the mixed load (staleEMA)")
	require.Positive(t, avg, "both EMAs must absorb the mixed load (avgTTLEMA ns)")
	// 一致性：Shards:1 → 均值 = 值本身，Stats() 与白盒读数必须逐位一致。
	st := c.Stats()
	require.Equal(t, stale, st.StaleRatio, "single source required: Stats().StaleRatio must match the shard staleEMA")
	require.Equal(t, avg, int64(st.AvgTTL), "single source required: Stats().AvgTTL (ns) must match the shard avgTTLEMA")
	// effort 消费面：映射输入正是 Stats 读出的同一份 staleEMA。
	require.Equal(t, janitorEffort(stale), janitorEffort(st.StaleRatio), "effort mapping must consume the same staleEMA that Stats reports")
	// 结构断言：shard 上 EMA 字段恰两个（staleEMA + avgTTLEMA，声明序）。
	shardType := reflect.TypeOf(shard[string, string]{})
	var emaFields []string
	for i := range shardType.NumField() {
		if name := shardType.Field(i).Name; strings.Contains(name, "EMA") {
			emaFields = append(emaFields, name)
		}
	}
	require.Equal(t, []string{"staleEMA", "avgTTLEMA"}, emaFields, "one state, single source: shard EMA fields")
	// 结构断言：Cache 上零 EMA 状态（单一数据源只落 per-shard）。
	cacheType := reflect.TypeOf(Cache[string, string]{})
	for i := range cacheType.NumField() {
		name := cacheType.Field(i).Name
		require.False(t, strings.Contains(strings.ToLower(name), "ema"), "Cache must not hold EMA state (single source lives on shard): field %q", name)
	}
}

// 空缓存 StaleRatio==0 且 AvgTTL==0；Stats 在接线后保持零分配
// （空缓存与 EMA 满载两态均零分配）。
func TestStatsEMAFieldsZeroAllocsAndEmptyCacheZero(t *testing.T) {
	// 空缓存双零（任意分片数：全零 EMA 的算术平均仍为零）。
	c := New[string, string](Options[string, string]{Shards: 4})
	t.Cleanup(c.Close)
	st := c.Stats()
	require.Zero(t, st.StaleRatio, "empty cache: StaleRatio")
	require.Zero(t, st.AvgTTL, "empty cache: AvgTTL")
	var sink Stats
	assertNoAllocs(t, func() { sink = c.Stats() })

	// EMA 满载后零分配保持：接线只做原子读 + Float64bits 还原 + 标量均值。
	c2, fc := newFakeClockCache(t, effortTestT0)
	for i := range 30 {
		c2.SetWithTTL("exp-"+strconv.Itoa(i), "v", time.Millisecond)
		c2.SetWithTTL("live-"+strconv.Itoa(i), "v", time.Hour)
	}
	fc.Advance(2 * time.Millisecond)
	c2.sampleExpired()
	st2 := c2.Stats()
	require.Positive(t, st2.StaleRatio, "primed cache: wiring must be observable (StaleRatio)")
	require.Positive(t, st2.AvgTTL, "primed cache: wiring must be observable (AvgTTL)")
	assertNoAllocs(t, func() { sink = c2.Stats() })
	_ = sink
}
