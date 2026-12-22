package cache

import (
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// waitFor 轮询等待 cond 成立，超时返回 false。janitor 相关断言全部经由
// 轮询而非固定 sleep——避免慢机（-race 下 5-15× 减速）上的偶发失败。
func waitFor(cond func() bool, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(time.Millisecond)
	}
	return true
}

// TestNewJanitorRunsPeriodicallyUntilShutdown 验证 janitor 单 goroutine 的
// 核心生命周期：ticker 周期触发 run()；shutdown 后 run 计数冻结。
func TestNewJanitorRunsPeriodicallyUntilShutdown(t *testing.T) {
	var runs atomic.Int64
	j := newJanitor(time.Millisecond, func() { runs.Add(1) })

	require.True(t, waitFor(func() bool { return runs.Load() >= 2 }, 2*time.Second),
		"run count = %d after 2s of 1ms ticks, want >= 2", runs.Load())
	require.True(t, j.shutdown(time.Second),
		"shutdown must report true when the goroutine exits within the timeout")

	// shutdown 返回 true 意味着 doneCh 已关闭：goroutine 已退出，
	// run 计数必须冻结（stopCh 优先于 ticker 的双层 select 保证不再执行 run）。
	frozen := runs.Load()
	time.Sleep(20 * time.Millisecond)
	require.Equal(t, frozen, runs.Load(), "run count grew after shutdown, want frozen")
}

// TestJanitorShutdownIsIdempotent 验证 shutdown 幂等：重复调用不 panic
// （stopCh 采用缓冲发送而非 close，二次信号天然无效化），且均报告 true。
func TestJanitorShutdownIsIdempotent(t *testing.T) {
	j := newJanitor(time.Millisecond, func() {})
	for i := range 3 {
		require.True(t, j.shutdown(time.Second), "shutdown call #%d must report true", i+1)
	}
}

// TestJanitorShutdownTimeoutReportsFalse 验证超时路径：run() 阻塞未返回时
// shutdown 必须在 timeout 后报告 false（不永久阻塞）；run 释放后 goroutine
// 观察到停止信号退出，再次 shutdown 报告 true。
func TestJanitorShutdownTimeoutReportsFalse(t *testing.T) {
	started := make(chan struct{})
	block := make(chan struct{})
	var once sync.Once
	j := newJanitor(time.Millisecond, func() {
		once.Do(func() { close(started) })
		<-block
	})

	<-started // 确保 goroutine 已卡在 run() 内部
	require.False(t, j.shutdown(50*time.Millisecond),
		"shutdown must report false while run() is still blocked")

	close(block) // 释放 run() → 循环回到 select，stopCh 已有信号 → 退出
	require.True(t, j.shutdown(time.Second),
		"shutdown must report true once the blocked run() has been released")
}

// TestJanitorGoroutineExitsAfterShutdown 以 NumGoroutine 回落断言 goroutine
// 确实退出——退出证据必须可观测，不得只依赖 doneCh 关闭的时序假设。
func TestJanitorGoroutineExitsAfterShutdown(t *testing.T) {
	// base 于静默点捕获：`> base` spawn 断言是绝对计数比较，前一测试
	// shutdown 返回 true 后 runtime 计数摘除异步滞后——垂死残留计入基线
	// 会使断言在「残留摘除 + 本测试 janitor 已 spawn」时永不可达
	// （NumGoroutine == base）；手法见 goroutineBaseline。
	base := goroutineBaseline(t)
	j := newJanitor(time.Millisecond, func() {})

	require.True(t, waitFor(func() bool { return runtime.NumGoroutine() > base }, 2*time.Second),
		"janitor goroutine did not spawn: NumGoroutine = %d, base = %d",
		runtime.NumGoroutine(), base)
	require.True(t, j.shutdown(time.Second), "shutdown must report true")
	require.True(t, waitFor(func() bool { return runtime.NumGoroutine() <= base }, 2*time.Second),
		"NumGoroutine = %d after shutdown, want <= base %d",
		runtime.NumGoroutine(), base)
}

// newFakeClockCache 构造单分片、已注入假时钟且已停后台 janitor 的 Cache：
// sampleExpired 由测试白盒手动驱动，排除后台 tick 干扰。覆写 c.now 必须
// 在 shutdown 之后（建立 happens-before，避免 -race 报无同步读写）。
func newFakeClockCache(t *testing.T, start int64) (*Cache[string, string], *fakeClock) {
	t.Helper()
	c := New[string, string](Options[string, string]{Shards: 1})
	t.Cleanup(c.Close)
	require.True(t, c.janitor.shutdown(time.Second),
		"janitor shutdown must succeed before white-box clock injection")
	fc := newFakeClock(start)
	c.now = fc.Now
	return c, fc
}

// 白盒验证 sampleExpired 的抽样源是 ttlIdx 而非全表——构造 980 条无
// TTL + 20 条过期 TTL 条目，单次调用后：过期项全清（items/成本/下标），
// 无 TTL 项零触碰（逐项快照对照 + slab 节点身份/段位置不变）。
func TestSampleExpiredOnlySweepsTTLIndex(t *testing.T) {
	c, fc := newFakeClockCache(t, 1_700_000_000_000_000_000)
	s := c.shards[0]

	const plain, withTTL = 980, 20
	snapshot := make(map[uint64]entry[string, string], plain)
	for i := range plain {
		k := "plain-" + strconv.Itoa(i)
		c.Set(k, "v")
		h := c.hashFn(k)
		snapshot[h] = s.items[h]
	}
	for i := range withTTL {
		c.SetWithTTL("ttl-"+strconv.Itoa(i), "v", time.Minute)
	}
	// 仅带 TTL 的条目进入抽样源（禁止全量遍历 items 的结构保证）。
	require.Len(t, s.ttlIdx, withTTL, "only TTL entries may be indexed")

	fc.Advance(2 * time.Minute)
	c.sampleExpired()

	for i := range withTTL {
		require.NotContains(t, s.items, c.hashFn("ttl-"+strconv.Itoa(i)),
			"expired entry ttl-%d must be removed by sampling", i)
	}
	require.Empty(t, s.ttlIdx, "expired slots compacted in place")
	require.Equal(t, int64(plain), c.totalCost.Load(),
		"totalCost must only count the untouched plain entries")
	require.Equal(t, int64(plain), s.costSum,
		"costSum must only count the untouched plain entries")
	// 无 TTL 的 980 条零触碰：条目逐字段原样、节点 keyHash/段位置不变。
	for h, want := range snapshot {
		got, exists := s.items[h]
		require.True(t, exists, "plain entry (hash %x) must not be touched by TTL sampling", h)
		require.Equal(t, want, got, "plain entry must stay untouched (hash %x)", h)
		n := s.lists.slab[want.idx]
		require.Equal(t, h, n.keyHash, "plain node keyHash (hash %x)", h)
		require.Equal(t, segWindow, n.segment, "plain node segment (hash %x)", h)
	}
}

// 白盒验证：过期占比 > 25% 时同轮继续抽样——40 条（> janitorSample=20）
// 全过期条目必须在单次调用内全部清理（单轮最多 20 条，续轮机制是唯一路径）。
func TestSampleExpiredContinuesWhileAboveRatio(t *testing.T) {
	c, fc := newFakeClockCache(t, 1_700_000_000_000_000_000)
	s := c.shards[0]

	const total = 40
	for i := range total {
		c.SetWithTTL("k-"+strconv.Itoa(i), "v", time.Minute)
	}
	fc.Advance(2 * time.Minute)

	c.sampleExpired() // 单次调用：20+20 两轮

	require.Empty(t, s.items, ">25% expired must continue in-pass (cleared in one sampleExpired)")
	require.Empty(t, s.ttlIdx, "ttlIdx must be fully swept")
	require.Zero(t, c.totalCost.Load(), "totalCost after full sweep")
}

// 白盒验证：轮次内部封顶（janitorMaxRounds=5 × janitorSample=20 = 100）——
// 200 条全过期时单次调用恰清理 100 条即收手（防长尾阻塞分片锁），
// 剩余部分由下一次调用完成。
func TestSampleExpiredCapsRoundsPerPass(t *testing.T) {
	c, fc := newFakeClockCache(t, 1_700_000_000_000_000_000)
	s := c.shards[0]

	const total = 200
	for i := range total {
		c.SetWithTTL("k-"+strconv.Itoa(i), "v", time.Minute)
	}
	fc.Advance(2 * time.Minute)

	c.sampleExpired()
	require.Len(t, s.items, total-janitorMaxRounds*janitorSample, "capped pass must leave the remainder")
	require.Len(t, s.ttlIdx, total-janitorMaxRounds*janitorSample, "ttlIdx after capped pass")
	require.Equal(t, int64(total-janitorMaxRounds*janitorSample), c.totalCost.Load(),
		"totalCost after capped pass")

	c.sampleExpired() // 第二次调用清理剩余 100 条
	require.Empty(t, s.items, "after second pass")
	require.Empty(t, s.ttlIdx, "after second pass")
	require.Zero(t, c.totalCost.Load(), "totalCost after second pass")
}

// 白盒验证：陈旧下标 swap-remove 压实——两种生产形态：
// ① 条目已被 Delete（节点释放：segReleased 死亡标记+身份清零）；
// ② TTL 条目被无 TTL 的 Set 覆写（节点复用、expireAt 归零）。
// 压实只清下标，绝不触碰活条目本体。
func TestSampleExpiredCompactsStaleSlots(t *testing.T) {
	c, _ := newFakeClockCache(t, 1_700_000_000_000_000_000)
	s := c.shards[0]

	c.SetWithTTL("gone", "v", time.Hour)
	c.Delete("gone") // 释放节点，ttlIdx 遗留陈旧下标（del 不维护 ttlIdx）

	c.SetWithTTL("flip", "v1", time.Hour)
	c.Set("flip", "v2") // DefaultTTL=0 覆写：expireAt 归零 → 下标转为陈旧

	require.Len(t, s.ttlIdx, 2, "fixture: two stale slots")
	// 时钟未推进：无真过期项——本次调用只做陈旧压实。
	c.sampleExpired()

	require.Empty(t, s.ttlIdx, "released / expireAt==0 slots are stale and must be compacted")
	v, ok := c.Get("flip")
	require.True(t, ok, "compaction must not touch live entries")
	require.Equal(t, "v2", v, "Get(flip) after compaction")
	require.Equal(t, int64(1), c.totalCost.Load(), "only flip remains")
}

// maintenance 是 janitor tick 的统一入口，当前语义 =
// sketch 采样老化检查 + sampleExpired + memlimit 钩子。
func TestMaintenanceSweepsExpired(t *testing.T) {
	c, fc := newFakeClockCache(t, 1_700_000_000_000_000_000)
	c.SetWithTTL("k", "v", time.Minute)
	fc.Advance(2 * time.Minute)

	c.maintenance()

	require.NotContains(t, c.shards[0].items, c.hashFn("k"),
		"maintenance must sweep the expired entry via sampleExpired")
	require.Zero(t, c.totalCost.Load(), "totalCost after maintenance")
}

// reset 移交 janitor——maintenance（janitor tick 统一入口）在不持任何分片锁
// 时调用 sketch.maybeAge，记账越过阈值即在该 tick 执行一次老化。
func TestMaintenanceAgesSketchOutsideShardLocks(t *testing.T) {
	c, _ := newFakeClockCache(t, 1_700_000_000_000_000_000)
	// 白盒换装小规格 sketch（sampleSize=160）：c.sketch 与 shards[0].sk 同
	// 实例注入，与 newShard 的生产注入形态一致（Shards:1，无并发访问）。
	small := newSketch(64)
	c.sketch = small
	c.shards[0].sk = small

	// 192 个不同 key 的 Set ⇒ 3 次 bpWrapper flush ⇒ 合并记账 added=192 ≥ 160。
	for i := range 192 {
		c.Set(strconv.Itoa(i), "v")
	}
	require.Equal(t, 192, small.added, "after 192 sets (3 flushes), merged accounting per flush")
	require.False(t, doorkeeperZero(small), "doorkeeper must hold first-sight bits before aging")

	c.maintenance() // 等价一次 janitor tick：maybeAge 在分片锁外执行老化

	require.Zero(t, small.added, "maybeAge must reset at threshold")
	require.True(t, doorkeeperZero(small), "doorkeeper must be cleared by janitor-driven aging")
}

// 端到端：真实时钟 + 真实 ticker——从不调用 Get，过期条目必须被后台
// janitor 在数个 100ms tick 内清掉（验证 newJanitor 装配与 totalCost
// 扣减全链路）。
func TestJanitorCleansExpiredEntriesEndToEnd(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1})
	defer c.Close()
	c.SetWithTTL("short", "v", 30*time.Millisecond)
	s := c.shards[0]
	h := c.hashFn("short")

	require.True(t, waitFor(func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		_, exists := s.items[h]
		return !exists
	}, 3*time.Second), "janitor did not remove the expired entry within 3s (no Get was issued)")
	s.mu.Lock()
	costSum := s.costSum
	s.mu.Unlock()
	require.Zero(t, costSum, "costSum after janitor cleanup")
	require.Zero(t, c.totalCost.Load(), "janitor must decrement totalCost via owner")
}

// 回归验证：同 key TTL 刷新（覆写已存在且已带 TTL 的条目）不得再 append
// ttlIdx——存活条目的重复槽位被 ttlEntryAt 判 live=true，janitor 永不压实，
// 刷新速率超过压实速率即无界增长（会话/令牌续期是最常见负载）。修复后
// 覆写复用既有存活槽位，1 万次刷新后 len(ttlIdx) 有界 == 1。
func TestSetWithTTLRefreshKeepsTTLIdxBounded(t *testing.T) {
	c, fc := newFakeClockCache(t, 1_700_000_000_000_000_000)
	s := c.shards[0]

	const refreshes = 10_000
	for range refreshes {
		c.SetWithTTL("session", "token", time.Hour)
		fc.Advance(100 * time.Millisecond) // 刷新节奏：累计 1000s < TTL(1h)，条目全程存活
	}

	require.Len(t, s.ttlIdx, 1,
		"after %d same-key TTL refreshes, refresh must not append duplicate slots", refreshes)
	h := c.hashFn("session")
	require.Equal(t, s.items[h].idx, s.ttlIdx[0], "ttlIdx[0] must be the live entry's idx")
	// 刷新语义不变：条目存活、Get 命中最新值。
	v, ok := c.Get("session")
	require.True(t, ok, "refreshed entry must stay alive")
	require.Equal(t, "token", v, "Get must hit the latest value")
}

// set 覆写分支仅当「新 entry 有 TTL 且旧状态未被 ttlIdx 跟踪」才 append：
//   - 旧 TTL 存在 + 新 ttl>0  → 不追加（复用既有存活槽位）；
//   - 旧无 TTL   + 新 ttl>0  → 追加一次（旧状态无存活槽位，须登记）；
//   - 旧 TTL 存在 + 新 ttl<=0 → expireAt 归零、不追加；遗留槽位转陈旧
//     （ttlEntryAt 判 expireAt==0 不 live），由 janitor 既有压实路径回收。
func TestSetTTLOverwriteAppendMatrix(t *testing.T) {
	c, _ := newFakeClockCache(t, 1_700_000_000_000_000_000)
	s := c.shards[0]
	h2 := c.hashFn("k2")
	h3 := c.hashFn("k3")

	// 旧 TTL 存在 + 新 ttl>0 → 不追加。
	c.SetWithTTL("k2", "v1", time.Hour)
	c.SetWithTTL("k2", "v2", 2*time.Hour)
	require.Len(t, s.ttlIdx, 1,
		"ttl-refresh case: overwrite with TTL must reuse the existing live slot")
	require.Equal(t, s.items[h2].idx, s.ttlIdx[0], "ttl-refresh case: ttlIdx[0] must be the entry's idx")
	e := s.items[h2]
	require.Equal(t, "v2", e.value, "ttl-refresh case: value must be refreshed")
	require.NotZero(t, e.expireAt, "ttl-refresh case: entry must keep a live TTL")

	// 旧无 TTL + 新 ttl>0 → 追加一次。
	c.Set("k3", "v1") // DefaultTTL=0：无 TTL，不得进入抽样池
	require.Len(t, s.ttlIdx, 1, "plain-set fixture: ttl<=0 must not append")
	c.SetWithTTL("k3", "v2", time.Hour)
	require.Len(t, s.ttlIdx, 2, "first-ttl case: first TTL on an untracked entry must append once")
	require.Equal(t, s.items[h3].idx, s.ttlIdx[1], "first-ttl case: appended slot must be the entry's idx")

	// 旧 TTL 存在 + 新 ttl<=0 → expireAt 归零、不追加；槽位由 janitor 压实回收。
	c.Set("k2", "v3")
	require.Len(t, s.ttlIdx, 2, "ttl-clear case: ttl<=0 must not append")
	require.Zero(t, s.items[h2].expireAt, "ttl-clear case: ttl<=0 clears expiry")
	c.sampleExpired() // janitor 既有压实路径：expireAt==0 槽位判陈旧并 swap-remove
	require.Len(t, s.ttlIdx, 1,
		"ttl-clear case: stale k2 slot reclaimed, live k3 slot kept")
	require.Equal(t, s.items[h3].idx, s.ttlIdx[0], "ttl-clear case: surviving slot must be k3's idx")
}

// 回归验证：旧实现以 old.expireAt != 0 代理"已被 ttlIdx 跟踪"——正确口径
// 是"idx 已在 ttlIdx 池中"而非"当前带 TTL"。无 TTL 覆写（Set）使条目
// expireAt 归零、槽位 stale 但不从 ttlIdx 删除；再切回 TTL 时
// old.expireAt==0 → 判定"未跟踪" → 同一 idx 重复 append。修复后条目以
// 显式"在池"状态位跟踪槽位所有权——切回 TTL 时既有槽位复活，无需也不得
// 重复 append。
func TestSetSetWithTTLAlternationKeepsTTLIdxBounded(t *testing.T) {
	c, _ := newFakeClockCache(t, 1_700_000_000_000_000_000)
	s := c.shards[0]

	const rounds = 1_000
	for i := range rounds {
		c.Set("flip", strconv.Itoa(i))                   // 无 TTL（DefaultTTL=0）：expireAt 归零，槽位转 stale
		c.SetWithTTL("flip", strconv.Itoa(i), time.Hour) // 切回 TTL：不得重复 append
	}
	// 活 TTL 条目数恰为 1（"flip"），容忍 +1 slack（≤ live+1 口径）。
	require.LessOrEqual(t, len(s.ttlIdx), 2,
		"after %d alternating Set/SetWithTTL rounds, want <= 2 (live TTL entries + 1)", rounds)
	h := c.hashFn("flip")
	require.NotEmpty(t, s.ttlIdx, "the live flip entry must keep its slot")
	require.Equal(t, s.items[h].idx, s.ttlIdx[0], "ttlIdx[0] must be the live entry's idx")

	// 停摆恢复验证：抽样预算不被同 idx 重复槽耗尽——池中另一 TTL 条目
	// 过期后必须在单次抽样清理中被移除。
	c.SetWithTTL("probe", "v", time.Minute) // 短 TTL 探针（时钟不推进，此刻存活）
	c.sampleExpired()                       // flip 未过期：池保持 [flip, probe]
	require.Len(t, s.ttlIdx, 2, "with both entries alive")
	// 推进时钟使 probe 过期而 flip（TTL 1h）仍存活，然后手动驱动一轮抽样清理。
	c.now = func() int64 { return 1_700_000_000_000_000_000 + int64(2*time.Minute) }
	c.sampleExpired()
	require.NotContains(t, s.items, c.hashFn("probe"),
		"expired probe entry must be removed by a single sampleExpired pass (no cleanup stall)")
	require.Contains(t, s.items, h, "live flip entry must survive the sampleExpired pass")
	require.Len(t, s.ttlIdx, 1, "after sweeping the expired probe (flip only)")
}

// ---------- ttlIdx 无界增长修复回归 ----------

// 有界性回归：churn（SetWithTTL+Delete，delete 不维护 ttlIdx）× 多轮
// sampleExpired 下 len(ttlIdx) 必须有界——≤ live TTL 条目数 + 全量压实
// 阈值 slack。修复后续抽进度计入 stale 压实 + 越过阈值触发 O(n) 全量压实，
// 提供硬上界。
func TestTTLIdxBoundedUnderDeleteChurn(t *testing.T) {
	c, _ := newFakeClockCache(t, 1_700_000_000_000_000_000)
	s := c.shards[0]

	const (
		live         = 100 // 全程存活的长 TTL 条目：压实后抽样池的下界
		passes       = 100
		churnPerPass = 500
		threshold    = ttlIdxCompactThreshold // 全量压实阈值
		bound        = live + threshold + churnPerPass
	)
	for i := range live {
		c.SetWithTTL("live-"+strconv.Itoa(i), "v", time.Hour)
	}

	maxLen := 0
	for p := range passes {
		for i := range churnPerPass {
			k := "churn-" + strconv.Itoa(p) + "-" + strconv.Itoa(i)
			c.SetWithTTL(k, "v", time.Hour)
			c.Delete(k) // del 不维护 ttlIdx → 每对留下一个陈旧槽位
		}
		c.sampleExpired()
		if n := len(s.ttlIdx); n > maxLen {
			maxLen = n
		}
		require.LessOrEqual(t, len(s.ttlIdx), bound,
			"pass %d: ttlIdx must stay bounded under delete churn (live %d + threshold %d + churn %d)",
			p, live, threshold, churnPerPass)
	}
	// live 条目全部幸存且各保留恰一个槽位：压实/续抽不得误伤 live 槽。
	require.Len(t, s.items, live, "live entries must survive churn + compaction")
	require.GreaterOrEqual(t, len(s.ttlIdx), live, "every live TTL entry keeps its slot")
	t.Logf("ttlIdx under churn: max=%d final=%d (live=%d threshold=%d passes=%d churn/pass=%d)",
		maxLen, len(s.ttlIdx), live, threshold, passes, churnPerPass)
}

// LIFO free-list 节点复用使陈旧槽位被新 TTL 条目"复活"为 live 重复槽——
// 同 key SetWithTTL+Delete 循环恒复用同一 slab 下标，ttlIdx 积累大量同 idx
// 槽位且 ttlEntryAt 全部判 live，抽样压实对其完全无效。修复后 len(ttlIdx)
// 越过阈值触发全量压实，同 idx 重复槽去重保留一个。
func TestFullCompactionDedupsRevivedDuplicateSlots(t *testing.T) {
	c, _ := newFakeClockCache(t, 1_700_000_000_000_000_000)
	s := c.shards[0]

	const cycles = ttlIdxCompactThreshold + 1 // 每循环 set+delete 各一次 → 净增一个同 idx 槽位
	for range cycles {
		c.SetWithTTL("k", "v", time.Hour)
		c.Delete("k") // 节点释放入 free-list；下次 SetWithTTL LIFO 复用同一下标
	}
	c.SetWithTTL("k", "v", time.Hour) // 幸存条目：slab 中唯一 live 节点
	h := c.hashFn("k")
	liveIdx := s.items[h].idx
	require.Len(t, s.ttlIdx, cycles+1, "fixture: one append per set cycle")
	for _, idx := range s.ttlIdx {
		require.Equal(t, liveIdx, idx, "fixture: LIFO reuse must recycle the same node")
	}

	c.sampleExpired() // len(ttlIdx) > 阈值 → 全量压实（stale 丢弃 + 同 idx 去重）

	require.Len(t, s.ttlIdx, 1, "duplicate live slots must dedup to one")
	require.Equal(t, liveIdx, s.ttlIdx[0], "surviving slot must be the live entry's idx")
	// live 条目本体不受影响：Get 命中、两层成本记账不变。
	v, ok := c.Get("k")
	require.True(t, ok, "dedup must not touch the live entry")
	require.Equal(t, "v", v, "dedup must not touch the live entry")
	require.Equal(t, int64(1), c.totalCost.Load(), "totalCost")
}

// 并发回归：真实 janitor（100ms tick）与并发 SetWithTTL/Delete churn 交叠
// 运行——churn 停止后陈旧槽位必须经续抽持续收敛（stale 计入进度，压实上限
// 100/tick/shard），最终 len(ttlIdx) == len(items) == live 数。waitFor
// 轮询纪律：无固定长 sleep；OnRemoved 装配覆盖通知入队与 janitor 的并发
// 交叠（-race）。
func TestConcurrentChurnWithRealJanitorConverges(t *testing.T) {
	rl := &removalLog[string, string]{}
	c := New[string, string](Options[string, string]{Shards: 2, OnRemoved: rl.record})
	t.Cleanup(c.Close)

	const (
		live              = 20
		expiring          = 40 // 真实时钟 30ms TTL：过期后留给 janitor 清扫
		goroutines        = 2
		pairsPerGoroutine = 2400 // 共 4800 对 set+delete → 每分片 ~2400 陈旧槽
	)
	for i := range live {
		c.SetWithTTL("live-"+strconv.Itoa(i), "v", time.Hour)
	}
	for i := range expiring {
		c.SetWithTTL("exp-"+strconv.Itoa(i), "v", 30*time.Millisecond)
	}
	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := range pairsPerGoroutine {
				k := "churn-" + strconv.Itoa(g) + "-" + strconv.Itoa(i)
				c.SetWithTTL(k, "v", time.Hour)
				c.Delete(k)
			}
		}(g)
	}
	wg.Wait()

	// 收敛断言：items 只剩 live 条目、ttlIdx 收敛到 live 槽位一比一。
	// 修复后压实速率 100/tick/shard；修复前 20/tick/shard 导致超时失败。
	snapshot := func() (items, slots int) {
		for _, s := range c.shards {
			s.mu.Lock()
			items += len(s.items)
			slots += len(s.ttlIdx)
			s.mu.Unlock()
		}
		return items, slots
	}
	converged := waitFor(func() bool {
		items, slots := snapshot()
		return items == live && slots == live
	}, 8*time.Second)
	items, slots := snapshot()
	require.True(t, converged,
		"did not converge within 8s: items = %d, ttlIdx = %d, want %d/%d (stale slots must be reclaimed by janitor sampling)",
		items, slots, live, live)
}

// ---------- compactTTLIdx 摊销水位回归 ----------

// live TTL 条目 L > 阈值（16384）时，压实频率必须与增长率成比例（摊销水位），
// 而不是每 tick 一次锁内 O(L) 全扫。
//
// 观测手法（行为断言，不依赖水位字段落点）：L=30k 条 live TTL 条目 +
// 每 tick 白盒注入 dups 个同 idx live 重复槽（LIFO 复活产物形态，只有
// 全量压实会去重它们）——压实发生 ⇔ len(ttlIdx) 塌缩回 live 数：
//   - tick1：len = 31k 越过初始水位（= 阈值 16384）→ 首次全量压实，
//     len 回到 30k，水位升至 max(16384, 2×30k) = 60k；
//   - tick2..10：len = 31k..39k < 60k → 禁止再压实，len 随注入线性增长；
//   - 持续注入直到越过水位 → 增长驱动的下一次压实（len 塌回 30k）。
//
// live < 阈值场景行为不变：由既有有界性测试保持全绿钉住。
func TestCompactTTLIdxAmortizedWatermark(t *testing.T) {
	c, _ := newFakeClockCache(t, 1_700_000_000_000_000_000)
	s := c.shards[0]

	const (
		live = 30_000 // > ttlIdxCompactThreshold(16384)
		dups = 1_000  // 每 tick 注入的同 idx live 重复槽数（模拟 LIFO 复活增长）
	)
	for i := range live {
		c.SetWithTTL("k-"+strconv.Itoa(i), "v", time.Hour)
	}
	require.Len(t, s.ttlIdx, live, "fixture: one slot per live TTL entry")
	dup := s.ttlIdx[0] // 唯一 live 条目的槽位下标：重复槽与其同 idx，去重必保留首个
	inject := func() {
		for range dups {
			s.ttlIdx = append(s.ttlIdx, dup)
		}
	}

	// tick1：首次越线（初始水位 = 阈值）→ 全量压实，与旧行为一致。
	inject()
	c.sampleExpired()
	require.Len(t, s.ttlIdx, live,
		"tick1: first crossing of the initial watermark must compact + dedup")

	// tick2..10：len 低于摊销水位（2×live=60k）→ 每 tick 注入后 len 必须
	// 线性增长（压实不得发生）。
	for tick := 2; tick <= 10; tick++ {
		inject()
		c.sampleExpired()
		require.Len(t, s.ttlIdx, live+(tick-1)*dups,
			"tick%d: compaction must be amortized by the watermark (2x live), not fired every tick", tick)
	}

	// 增长驱动压实：持续注入直到 len 越过水位（~60k）→ 压实必须发生
	// （有界性保留：池不得无界增长），len 塌回去重后的 live 数。
	compactions := 0
	for tick := 11; tick <= 100; tick++ {
		inject()
		c.sampleExpired()
		if len(s.ttlIdx) == live {
			compactions++
			break
		}
		require.Len(t, s.ttlIdx, live+(tick-1)*dups,
			"tick%d: want either untouched %d or compacted %d",
			tick, live+(tick-1)*dups, live)
	}
	require.Equal(t, 1, compactions,
		"growth-driven compactions within 100 ticks, want exactly 1 (watermark crossing near 2x live; hard bound must hold)")

	// live 条目本体零触碰：压实只去重槽位，不删条目、不动记账。
	require.Len(t, s.items, live, "compaction must not touch live entries")
	require.Equal(t, int64(live), c.totalCost.Load(), "totalCost")
	v, ok := c.Get("k-0")
	require.True(t, ok, "Get(k-0) must hit")
	require.Equal(t, "v", v, "Get(k-0) value")
}

// ---------- janitor sweep panic 防护回归 ----------

// janitor panic 日志约定消息文本（断言按子串计数）。
const janitorPanicMsg = "velo/cache: janitor sweep panic"

// 回归验证：maintenance 内任一 panic 不得击穿 janitor goroutine——goroutine
// 死亡即 doneCh 关闭、TTL 压实/续抽/内存联动静默停摆且不可观测，且未防护
// 的 panic 会直接杀死宿主进程。契约：panic 被 recover + 每次恰记 1 条
// Error 日志（不熔断：库自身代码的 bug 应持续可见，与 consumer 对用户
// 回调的熔断语义区分），本轮 tick 的剩余工作被放弃，下一 tick 照常驱动。
//
// panic 注入 seam：c.now（sampleExpired 头部每 sweep 恰调用一次）——
// 复用它注入 panic 零新增生产代码。注入纪律沿用 newFakeClockCache：
// 先停 New 装配的 janitor，覆写 c.now 后由测试自建 1ms tick 的 newJanitor
// 驱动生产 maintenance。
func TestJanitorSweepPanicRecoveredAndKeepsSweeping(t *testing.T) {
	// 并发安全记录器：janitor goroutine 写日志、测试 goroutine 读计数。
	rec := newHookLogRecorder()
	c := New[string, string](Options[string, string]{Shards: 1, Logger: rec.logger()})
	t.Cleanup(c.Close)
	require.True(t, c.janitor.shutdown(time.Second),
		"janitor shutdown must succeed before white-box clock injection")

	// 预填一个 TTL 条目：panic 轮之后的 sweep 必须把它清理掉——"后续轮次
	// 仍执行压实"的可观测证据。
	base := c.now()
	c.SetWithTTL("k", "v", time.Minute)
	s := c.shards[0]
	h := c.hashFn("k")

	// seam 注入：前 2 次调用 panic（sampleExpired 每 sweep 恰调用一次 →
	// 恰 2 个 panic 轮 = 2 条 Error 日志），此后返回 base+2min。
	var clockCalls atomic.Int64
	c.now = func() int64 {
		if clockCalls.Add(1) <= 2 {
			panic("janitor sweep exploded")
		}
		return base + int64(2*time.Minute)
	}

	j := newJanitor(time.Millisecond, c.maintenance)
	defer j.shutdown(time.Second)

	// 断言①（goroutine 存活 + 继续工作）：两次 panic 轮之后，后续 sweep
	// 仍把过期条目移除。goroutine 被 panic 击穿时本断言永不成立。
	require.True(t, waitFor(func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		if _, exists := s.items[h]; exists {
			return false
		}
		return len(s.ttlIdx) == 0
	}, 3*time.Second),
		"janitor did not remove the expired entry after two panicking sweeps — sweep panics must not kill the janitor goroutine")
	// 断言②（可观测性）：每次 panic 恰记录 1 条 Error 日志（2 个 panic 轮
	// = 2 条；第 3 轮起时钟恢复正常不再 panic，日志数冻结在 2）。
	require.Equal(t, 2, rec.count(janitorPanicMsg),
		"panic Error logs: exactly one log per panicking sweep, no breaker")
}

// 回归验证：sampleTTL 分片锁内 panic 时，maintenance 的 defer recover 不得
// 把分片锁滞留。修复前 sampleExpired 的每分片临界区为非 defer 解锁——锁内
// panic 被 recover 吞掉后 s.mu 永不释放：该分片全部数据面操作永久挂起，且
// 下一 tick 对同一分片 Lock 永久阻塞（janitor 卡死比 goroutine 死亡更隐蔽）。
//
// seam 选择：sampleTTL 锁内唯一的时钟读点是轮边界硬钳检查 s.owner.now()
// ——第 2 次读钟恰落在锁内；分片须有至少 1 条 TTL 条目才会进入抽样轮。
// 断言①的 Get/Set 以 goroutine+超时守护——锁滞留会使二者永久阻塞。
func TestSampleExpiredInLockPanicDoesNotLingerShardLock(t *testing.T) {
	rec := newHookLogRecorder()
	c := New[string, string](Options[string, string]{Shards: 1, Logger: rec.logger()})
	t.Cleanup(c.Close)
	require.True(t, c.janitor.shutdown(time.Second),
		"janitor shutdown must succeed before white-box clock injection")
	fc := newFakeClock(effortTestT0)
	c.now = fc.Now
	// 1 条未过期 TTL 条目：保证 sampleTTL 至少执行完整 1 轮 → 轮边界锁内读钟。
	c.SetWithTTL("k", "v", time.Hour)

	// seam 注入：第 2 次读钟（sampleTTL 轮边界，分片锁内）panic；此后恢复
	// 假时钟正常返回。
	var clockCalls atomic.Int64
	c.now = func() int64 {
		if clockCalls.Add(1) == 2 {
			panic("sampleTTL exploded inside the shard lock")
		}
		return fc.Now()
	}

	c.maintenance() // panic 被 maintenance 的 defer recover 吸收

	// 前置断言（seam 确实触发）：恰 1 条 panic Error 日志——若时钟读点
	// 计数漂移导致 seam 未命中锁内，本测试将空洞通过，以此钉住注入有效性。
	require.Equal(t, 1, rec.count(janitorPanicMsg),
		"the seam must actually panic inside the shard lock")

	// 断言①（锁不滞留）：同分片 Get/Set 立即可用。
	done := make(chan struct{})
	go func() {
		defer close(done)
		// spawned goroutine：仅用 assert（require 的 FailNow 不得跨 goroutine）。
		_, ok := c.Get("k")
		assert.True(t, ok, "Get(k) must hit after the recovered in-lock panic")
		c.Set("k2", "v2")
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		require.FailNow(t, "shard lock lingered after an in-lock panic — Get/Set deadlocked (per-shard critical sections must defer-unlock)")
	}

	// 断言②（下一 tick 照常驱动）：时钟推进令 "k" 过期后，再跑一轮
	// maintenance 必须把它照常回收。
	fc.Advance(2 * time.Hour)
	c.maintenance()
	s := c.shards[0]
	h := c.hashFn("k")
	s.mu.Lock()
	_, exists := s.items[h]
	s.mu.Unlock()
	require.False(t, exists,
		"next tick must reclaim the expired entry as usual (contract: driven by the next tick)")
	require.Equal(t, 1, rec.count(janitorPanicMsg),
		"panic Error logs must stay at 1 (recovered clock must not panic again)")
}
