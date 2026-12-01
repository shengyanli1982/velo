package cache

import (
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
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
// 核心生命周期（CR-4）：ticker 周期触发 run()；shutdown 后 run 计数冻结。
func TestNewJanitorRunsPeriodicallyUntilShutdown(t *testing.T) {
	var runs atomic.Int64
	j := newJanitor(time.Millisecond, func() { runs.Add(1) })

	if !waitFor(func() bool { return runs.Load() >= 2 }, 2*time.Second) {
		t.Fatalf("run count = %d after 2s of 1ms ticks, want >= 2", runs.Load())
	}
	if !j.shutdown(time.Second) {
		t.Fatal("shutdown must report true when the goroutine exits within the timeout")
	}

	// shutdown 返回 true 意味着 doneCh 已关闭：goroutine 已退出，
	// run 计数必须冻结（stopCh 优先于 ticker 的双层 select 保证不再执行 run）。
	frozen := runs.Load()
	time.Sleep(20 * time.Millisecond)
	if n := runs.Load(); n != frozen {
		t.Fatalf("run count grew from %d to %d after shutdown, want frozen", frozen, n)
	}
}

// TestJanitorShutdownIsIdempotent 验证 shutdown 幂等：重复调用不 panic
// （stopCh 采用缓冲发送而非 close，二次信号天然无效化），且均报告 true。
func TestJanitorShutdownIsIdempotent(t *testing.T) {
	j := newJanitor(time.Millisecond, func() {})
	for i := range 3 {
		if !j.shutdown(time.Second) {
			t.Fatalf("shutdown call #%d must report true", i+1)
		}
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
	if j.shutdown(50 * time.Millisecond) {
		t.Fatal("shutdown must report false while run() is still blocked")
	}

	close(block) // 释放 run() → 循环回到 select，stopCh 已有信号 → 退出
	if !j.shutdown(time.Second) {
		t.Fatal("shutdown must report true once the blocked run() has been released")
	}
}

// TestJanitorGoroutineExitsAfterShutdown 以 NumGoroutine 回落断言 goroutine
// 确实退出（注入记忆：Close/drain 语义——退出证据必须可观测，不得只依赖
// doneCh 关闭的时序假设）。
func TestJanitorGoroutineExitsAfterShutdown(t *testing.T) {
	// base 于静默点捕获：`> base` spawn 断言是绝对计数比较，前一测试
	// shutdown 返回 true 后 runtime 计数摘除异步滞后——垂死残留计入基线
	// 会使断言在「残留摘除 + 本测试 janitor 已 spawn」时永不可达
	// （NumGoroutine == base）；手法与依据见 goroutineBaseline（hooks_test.go）。
	base := goroutineBaseline(t)
	j := newJanitor(time.Millisecond, func() {})

	if !waitFor(func() bool { return runtime.NumGoroutine() > base }, 2*time.Second) {
		t.Fatalf("janitor goroutine did not spawn: NumGoroutine = %d, base = %d",
			runtime.NumGoroutine(), base)
	}
	if !j.shutdown(time.Second) {
		t.Fatal("shutdown must report true")
	}
	if !waitFor(func() bool { return runtime.NumGoroutine() <= base }, 2*time.Second) {
		t.Fatalf("NumGoroutine = %d after shutdown, want <= base %d",
			runtime.NumGoroutine(), base)
	}
}

// newFakeClockCache 构造单分片、已注入假时钟且已停后台 janitor 的 Cache：
// sampleExpired 由测试白盒手动驱动，排除后台 tick 干扰。覆写 c.now 必须
// 在 shutdown 之后（建立 happens-before，避免 -race 报无同步读写）。
func newFakeClockCache(t *testing.T, start int64) (*Cache[string, string], *fakeClock) {
	t.Helper()
	c := New[string, string](Options[string, string]{Shards: 1})
	t.Cleanup(c.Close)
	if !c.janitor.shutdown(time.Second) {
		t.Fatal("janitor shutdown must succeed before white-box clock injection")
	}
	fc := newFakeClock(start)
	c.now = fc.Now
	return c, fc
}

// CR-4 白盒：sampleExpired 的抽样源是 ttlIdx 而非全表——构造 980 条无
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
	if len(s.ttlIdx) != withTTL {
		t.Fatalf("ttlIdx len = %d, want %d (only TTL entries may be indexed)", len(s.ttlIdx), withTTL)
	}

	fc.Advance(2 * time.Minute)
	c.sampleExpired()

	for i := range withTTL {
		if _, exists := s.items[c.hashFn("ttl-"+strconv.Itoa(i))]; exists {
			t.Fatalf("expired entry ttl-%d must be removed by sampling", i)
		}
	}
	if len(s.ttlIdx) != 0 {
		t.Fatalf("ttlIdx len = %d after sweep, want 0 (expired slots compacted in place)", len(s.ttlIdx))
	}
	if got := c.totalCost.Load(); got != plain {
		t.Fatalf("totalCost = %d, want %d", got, plain)
	}
	if s.costSum != int64(plain) {
		t.Fatalf("costSum = %d, want %d", s.costSum, plain)
	}
	// 无 TTL 的 980 条零触碰：条目逐字段原样、节点 keyHash/段位置不变。
	for h, want := range snapshot {
		got, exists := s.items[h]
		if !exists {
			t.Fatalf("plain entry (hash %x) must not be touched by TTL sampling", h)
		}
		if got != want {
			t.Fatalf("plain entry = %+v, want untouched %+v", got, want)
		}
		if n := s.lists.slab[want.idx]; n.keyHash != h || n.segment != segWindow {
			t.Fatalf("plain node = keyHash %d segment %d, want keyHash %d segWindow(%d)",
				n.keyHash, n.segment, h, segWindow)
		}
	}
}

// CR-4 白盒：过期占比 > 25% 时同轮继续抽样——40 条（> janitorSample=20）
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

	if len(s.items) != 0 {
		t.Fatalf("items len = %d after one sampleExpired, want 0 (>25%% expired must continue in-pass)", len(s.items))
	}
	if len(s.ttlIdx) != 0 {
		t.Fatalf("ttlIdx len = %d, want 0", len(s.ttlIdx))
	}
	if got := c.totalCost.Load(); got != 0 {
		t.Fatalf("totalCost = %d, want 0", got)
	}
}

// CR-4 白盒：轮次内部封顶（janitorMaxRounds=5 × janitorSample=20 = 100）——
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
	if len(s.items) != total-janitorMaxRounds*janitorSample {
		t.Fatalf("items len = %d after capped pass, want %d", len(s.items), total-janitorMaxRounds*janitorSample)
	}
	if want := total - janitorMaxRounds*janitorSample; len(s.ttlIdx) != want {
		t.Fatalf("ttlIdx len = %d, want %d", len(s.ttlIdx), want)
	}
	if got := c.totalCost.Load(); got != int64(total-janitorMaxRounds*janitorSample) {
		t.Fatalf("totalCost = %d, want %d", got, total-janitorMaxRounds*janitorSample)
	}

	c.sampleExpired() // 第二次调用清理剩余 100 条
	if len(s.items) != 0 || len(s.ttlIdx) != 0 {
		t.Fatalf("after second pass: items=%d ttlIdx=%d, want 0/0", len(s.items), len(s.ttlIdx))
	}
	if got := c.totalCost.Load(); got != 0 {
		t.Fatalf("totalCost = %d, want 0", got)
	}
}

// CR-4 白盒：陈旧下标 swap-remove 压实——两种生产形态：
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

	if len(s.ttlIdx) != 2 {
		t.Fatalf("fixture: ttlIdx len = %d, want 2 stale slots", len(s.ttlIdx))
	}
	// 时钟未推进：无真过期项——本次调用只做陈旧压实。
	c.sampleExpired()

	if len(s.ttlIdx) != 0 {
		t.Fatalf("ttlIdx len = %d after compaction, want 0 (released / expireAt==0 slots are stale)", len(s.ttlIdx))
	}
	if v, ok := c.Get("flip"); !ok || v != "v2" {
		t.Fatalf("Get(flip) = (%q, %v), want (v2, true) — compaction must not touch live entries", v, ok)
	}
	if got := c.totalCost.Load(); got != 1 {
		t.Fatalf("totalCost = %d, want 1 (only flip remains)", got)
	}
}

// CR-4 白盒：maintenance 是 janitor tick 的统一入口，当前语义 =
// sketch 采样老化检查（P1-1）+ sampleExpired + memlimit 钩子（T7 追加）。
func TestMaintenanceSweepsExpired(t *testing.T) {
	c, fc := newFakeClockCache(t, 1_700_000_000_000_000_000)
	c.SetWithTTL("k", "v", time.Minute)
	fc.Advance(2 * time.Minute)

	c.maintenance()

	if _, exists := c.shards[0].items[c.hashFn("k")]; exists {
		t.Fatal("maintenance must sweep the expired entry via sampleExpired")
	}
	if got := c.totalCost.Load(); got != 0 {
		t.Fatalf("totalCost = %d, want 0", got)
	}
}

// P1-1 裁决②（2026-11-30）：reset 移交 janitor——maintenance（janitor tick
// 统一入口）在不持任何分片锁时调用 sketch.maybeAge，记账越过阈值即在该
// tick 执行一次老化。修复前本测试 RED：旧代码 Set 路径逐 increment 内联
// 记账（首见不记账 → added 恒 0）且 maintenance 不含 aging 检查。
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
	if small.added != 192 {
		t.Fatalf("added = %d after 192 sets (3 flushes), want 192 (merged accounting per flush)", small.added)
	}
	if doorkeeperZero(small) {
		t.Fatal("doorkeeper must hold first-sight bits before aging")
	}

	c.maintenance() // 等价一次 janitor tick：maybeAge 在分片锁外执行老化

	if small.added != 0 {
		t.Fatalf("added = %d after maintenance, want 0 (maybeAge must reset at threshold)", small.added)
	}
	if !doorkeeperZero(small) {
		t.Fatal("doorkeeper not cleared by janitor-driven aging")
	}
}

// 端到端：真实时钟 + 真实 ticker——从不调用 Get，过期条目必须被后台
// janitor 在数个 100ms tick 内清掉（验证 New 的 newJanitor(janitorInterval,
// c.maintenance) 装配与 totalCost 扣减全链路）。
func TestJanitorCleansExpiredEntriesEndToEnd(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1})
	defer c.Close()
	c.SetWithTTL("short", "v", 30*time.Millisecond)
	s := c.shards[0]
	h := c.hashFn("short")

	if !waitFor(func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		_, exists := s.items[h]
		return !exists
	}, 3*time.Second) {
		t.Fatal("janitor did not remove the expired entry within 3s (no Get was issued)")
	}
	s.mu.Lock()
	costSum := s.costSum
	s.mu.Unlock()
	if costSum != 0 {
		t.Fatalf("costSum = %d after janitor cleanup, want 0", costSum)
	}
	if got := c.totalCost.Load(); got != 0 {
		t.Fatalf("totalCost = %d after janitor cleanup, want 0 (janitor must decrement via owner)", got)
	}
}

// P1-1 回归（L5 审查实证：2M 次同 key SetWithTTL → ttlIdx +8MB 且 janitor
// 零回收）：同 key TTL 刷新（覆写已存在且已带 TTL 的条目）不得再 append
// ttlIdx——存活条目的重复槽位被 ttlEntryAt 判 live=true，janitor 永不压实，
// 刷新速率超过压实速率即无界增长（会话/令牌续期是最常见负载）。修复后
// 覆写复用既有存活槽位（旧条目带 TTL 时该 idx 必然仍在 ttlIdx：live 槽位
// 不会被压实），1 万次刷新后 len(ttlIdx) 有界 == 1。
func TestSetWithTTLRefreshKeepsTTLIdxBounded(t *testing.T) {
	c, fc := newFakeClockCache(t, 1_700_000_000_000_000_000)
	s := c.shards[0]

	const refreshes = 10_000
	for range refreshes {
		c.SetWithTTL("session", "token", time.Hour)
		fc.Advance(100 * time.Millisecond) // 刷新节奏：累计 1000s < TTL(1h)，条目全程存活
	}

	if len(s.ttlIdx) != 1 {
		t.Fatalf("ttlIdx len = %d after %d same-key TTL refreshes, want 1 (refresh must not append duplicate slots)",
			len(s.ttlIdx), refreshes)
	}
	h := c.hashFn("session")
	if idx := s.ttlIdx[0]; idx != s.items[h].idx {
		t.Fatalf("ttlIdx[0] = %d, want the live entry's idx %d", idx, s.items[h].idx)
	}
	// 刷新语义不变：条目存活、Get 命中最新值。
	if v, ok := c.Get("session"); !ok || v != "token" {
		t.Fatalf("Get = (%q, %v), want (token, true)", v, ok)
	}
}

// P1-1 追加矩阵（L5 审查修复口径）：set 覆写分支仅当「新 entry 有 TTL 且
// 旧状态未被 ttlIdx 跟踪」才 append：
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
	if len(s.ttlIdx) != 1 {
		t.Fatalf("ttl-refresh case: ttlIdx len = %d, want 1 (overwrite with TTL must reuse the existing live slot)", len(s.ttlIdx))
	}
	if s.ttlIdx[0] != s.items[h2].idx {
		t.Fatalf("ttl-refresh case: ttlIdx[0] = %d, want the entry's idx %d", s.ttlIdx[0], s.items[h2].idx)
	}
	if e := s.items[h2]; e.value != "v2" || e.expireAt == 0 {
		t.Fatalf("ttl-refresh case: entry = %+v, want refreshed value with a live TTL", e)
	}

	// 旧无 TTL + 新 ttl>0 → 追加一次。
	c.Set("k3", "v1") // DefaultTTL=0：无 TTL，不得进入抽样池
	if len(s.ttlIdx) != 1 {
		t.Fatalf("plain-set fixture: ttlIdx len = %d, want 1 (ttl<=0 must not append)", len(s.ttlIdx))
	}
	c.SetWithTTL("k3", "v2", time.Hour)
	if len(s.ttlIdx) != 2 {
		t.Fatalf("first-ttl case: ttlIdx len = %d, want 2 (first TTL on an untracked entry must append once)", len(s.ttlIdx))
	}
	if s.ttlIdx[1] != s.items[h3].idx {
		t.Fatalf("first-ttl case: appended slot = %d, want the entry's idx %d", s.ttlIdx[1], s.items[h3].idx)
	}

	// 旧 TTL 存在 + 新 ttl<=0 → expireAt 归零、不追加；槽位由 janitor 压实回收。
	c.Set("k2", "v3")
	if len(s.ttlIdx) != 2 {
		t.Fatalf("ttl-clear case: ttlIdx len = %d, want 2 (ttl<=0 must not append)", len(s.ttlIdx))
	}
	if e := s.items[h2]; e.expireAt != 0 {
		t.Fatalf("ttl-clear case: entry expireAt = %d, want 0 (ttl<=0 clears expiry)", e.expireAt)
	}
	c.sampleExpired() // janitor 既有压实路径：expireAt==0 槽位判陈旧并 swap-remove
	if len(s.ttlIdx) != 1 {
		t.Fatalf("ttl-clear case: ttlIdx len = %d after compaction, want 1 (stale k2 slot reclaimed, live k3 slot kept)", len(s.ttlIdx))
	}
	if s.ttlIdx[0] != s.items[h3].idx {
		t.Fatalf("ttl-clear case: surviving slot = %d, want k3's idx %d", s.ttlIdx[0], s.items[h3].idx)
	}
}

// P1-1 R2 回归（评估报告 Wave1-P1-1，L5 实证：10000 轮交替 → ttlIdx
// len=10000）：旧实现以 old.expireAt != 0 代理"已被 ttlIdx 跟踪"——
// docs/06 §3 的正确口径是"idx 已在 ttlIdx 池中"而非"当前带 TTL"。无 TTL
// 覆写（Set）使条目 expireAt 归零、槽位 stale 但不从 ttlIdx 删除；再切回
// TTL 时 old.expireAt==0 → 判定"未跟踪" → 同一 idx 重复 append。重复槽
// 全部判 live（条目当前带 TTL），仅全量压实可去重；janitor 每轮 20 样本
// 全命中同一 idx，同分片其他 TTL 条目的主动清理停摆。修复后条目以显式
// "在池"状态位跟踪槽位所有权——切回 TTL 时既有槽位复活（ttlEntryAt 重
// 新判 live），无需也不得重复 append。
func TestSetSetWithTTLAlternationKeepsTTLIdxBounded(t *testing.T) {
	c, _ := newFakeClockCache(t, 1_700_000_000_000_000_000)
	s := c.shards[0]

	const rounds = 1_000
	for i := range rounds {
		c.Set("flip", strconv.Itoa(i))                   // 无 TTL（DefaultTTL=0）：expireAt 归零，槽位转 stale
		c.SetWithTTL("flip", strconv.Itoa(i), time.Hour) // 切回 TTL：不得重复 append
	}
	// 活 TTL 条目数恰为 1（"flip"），容忍 +1 slack（≤ live+1 口径）。
	if got := len(s.ttlIdx); got > 2 {
		t.Fatalf("ttlIdx len = %d after %d alternating Set/SetWithTTL rounds, want <= 2 (live TTL entries + 1)",
			got, rounds)
	}
	h := c.hashFn("flip")
	if len(s.ttlIdx) == 0 || s.ttlIdx[0] != s.items[h].idx {
		t.Fatalf("ttlIdx[0] = %d, want the live entry's idx %d", s.ttlIdx, s.items[h].idx)
	}

	// 停摆恢复（评估实证的核心危害）：抽样预算不被同 idx 重复槽耗尽——
	// 池中另一 TTL 条目过期后必须在单次抽样清理中被移除。
	c.SetWithTTL("probe", "v", time.Minute) // 短 TTL 探针（时钟不推进，此刻存活）
	c.sampleExpired()                       // flip 未过期：池保持 [flip, probe]
	if got := len(s.ttlIdx); got != 2 {
		t.Fatalf("ttlIdx len = %d with both entries alive, want 2", got)
	}
	// 用 Get 触发不了（惰性过期只删 probe 自己）——推进时钟使 probe 过期
	// 而 flip（TTL 1h）仍存活，然后手动驱动一轮抽样清理。
	c.now = func() int64 { return 1_700_000_000_000_000_000 + int64(2*time.Minute) }
	c.sampleExpired()
	if _, exists := s.items[c.hashFn("probe")]; exists {
		t.Fatal("expired probe entry must be removed by a single sampleExpired pass (no cleanup stall)")
	}
	if _, exists := s.items[h]; !exists {
		t.Fatal("live flip entry must survive the sampleExpired pass")
	}
	if got := len(s.ttlIdx); got != 1 {
		t.Fatalf("ttlIdx len = %d after sweeping the expired probe, want 1 (flip only)", got)
	}
}

// ---------- W2 · P1-A ttlIdx 无界增长修复回归（探针 A/C 同款） ----------

// P1-A 有界性回归（探针 C 同款负载）：churn（SetWithTTL+Delete，delete 依
// CR-4 不维护 ttlIdx）× 多轮 sampleExpired 下 len(ttlIdx) 必须有界——
// ≤ live TTL 条目数 + 全量压实阈值 slack。修复前行为（RED 基线）：续抽
// 进度只计 expired，stale 主导池每 pass 仅压实 ≤20 槽，ttlIdx 随 pass
// 线性增长（探针 C 实测净增 480/pass，100 pass 达 48,000）。修复后：
// (a) 续抽进度计入 stale 压实（上限 5轮×20=100/pass）+ (b) 越过阈值
// 触发 O(n) 全量压实（stale 丢弃 + 同 idx 去重），提供硬上界。
func TestTTLIdxBoundedUnderDeleteChurn(t *testing.T) {
	c, _ := newFakeClockCache(t, 1_700_000_000_000_000_000)
	s := c.shards[0]

	const (
		live         = 100 // 全程存活的长 TTL 条目：压实后抽样池的下界
		passes       = 100
		churnPerPass = 500
		threshold    = ttlIdxCompactThreshold // P1-A(b) 全量压实阈值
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
			c.Delete(k) // CR-4：del 不维护 ttlIdx → 每对留下一个陈旧槽位
		}
		c.sampleExpired()
		if n := len(s.ttlIdx); n > maxLen {
			maxLen = n
		}
		if len(s.ttlIdx) > bound {
			t.Fatalf("pass %d: ttlIdx len = %d, want <= %d (live %d + threshold %d + churn %d) — ttlIdx must stay bounded under delete churn",
				p, len(s.ttlIdx), bound, live, threshold, churnPerPass)
		}
	}
	// live 条目全部幸存且各保留恰一个槽位：压实/续抽不得误伤 live 槽。
	if len(s.items) != live {
		t.Fatalf("items len = %d, want %d (live entries must survive churn + compaction)", len(s.items), live)
	}
	if len(s.ttlIdx) < live {
		t.Fatalf("ttlIdx len = %d, want >= %d (every live TTL entry keeps its slot)", len(s.ttlIdx), live)
	}
	t.Logf("ttlIdx under churn: max=%d final=%d (live=%d threshold=%d passes=%d churn/pass=%d)",
		maxLen, len(s.ttlIdx), live, threshold, passes, churnPerPass)
}

// P1-A 机制③回归（探针 A 同款）：LIFO free-list 节点复用使陈旧槽位被新
// TTL 条目"复活"为 live 重复槽——同 key SetWithTTL+Delete 循环恒复用同一
// slab 下标，ttlIdx 积累大量同 idx 槽位且 ttlEntryAt 全部判 live（e.idx==idx），
// 抽样压实对其完全无效（探针 A 实测 5050 槽单 pass 压实 0 个）。修复后
// （P1-A(b)）：len(ttlIdx) 越过阈值触发全量压实，同 idx 重复槽去重保留一个。
func TestFullCompactionDedupsRevivedDuplicateSlots(t *testing.T) {
	c, _ := newFakeClockCache(t, 1_700_000_000_000_000)
	s := c.shards[0]

	const cycles = ttlIdxCompactThreshold + 1 // 每循环 set+delete 各一次 → 净增一个同 idx 槽位
	for range cycles {
		c.SetWithTTL("k", "v", time.Hour)
		c.Delete("k") // 节点释放入 free-list；下次 SetWithTTL LIFO 复用同一下标
	}
	c.SetWithTTL("k", "v", time.Hour) // 幸存条目：slab 中唯一 live 节点
	h := c.hashFn("k")
	liveIdx := s.items[h].idx
	if len(s.ttlIdx) != cycles+1 {
		t.Fatalf("fixture: ttlIdx len = %d, want %d (one append per set cycle)", len(s.ttlIdx), cycles+1)
	}
	for _, idx := range s.ttlIdx {
		if idx != liveIdx {
			t.Fatalf("fixture: slot idx = %d, want all %d (LIFO reuse must recycle the same node)", idx, liveIdx)
		}
	}

	c.sampleExpired() // len(ttlIdx) > 阈值 → 全量压实（stale 丢弃 + 同 idx 去重）

	if len(s.ttlIdx) != 1 {
		t.Fatalf("ttlIdx len = %d after full compaction, want 1 (duplicate live slots must dedup to one)", len(s.ttlIdx))
	}
	if s.ttlIdx[0] != liveIdx {
		t.Fatalf("surviving slot = %d, want the live entry's idx %d", s.ttlIdx[0], liveIdx)
	}
	// live 条目本体不受影响：Get 命中、两层成本记账不变。
	if v, ok := c.Get("k"); !ok || v != "v" {
		t.Fatalf("Get(k) = (%q, %v), want (v, true) — dedup must not touch the live entry", v, ok)
	}
	if got := c.totalCost.Load(); got != 1 {
		t.Fatalf("totalCost = %d, want 1", got)
	}
}

// P1-A 并发回归：真实 janitor（100ms tick）与并发 SetWithTTL/Delete churn
// 交叠运行——churn 停止后陈旧槽位必须经续抽持续收敛（P1-A(a)：stale 计入
// 进度，压实上限 100/tick/shard），最终 len(ttlIdx) == len(items) == live 数
// （live 条目各保留恰一个槽位；churn 键全部互异且恰 set+delete 一次，避免
// 同 key 复活重复槽干扰比值断言）。修复前（RED 基线）：stale 不计进度 →
// 压实封顶 20/tick/shard，同超时内无法收敛。waitFor 轮询纪律：无固定长
// sleep；OnRemoved 装配以覆盖通知入队与 janitor 的并发交叠（-race）。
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
	// 修复后压实速率 100/tick/shard → ~2400 槽需 ~24 tick（≈2.4s）；修复前
	// 20/tick/shard → ~120 tick（≈12s）> 8s 超时 → RED。
	snapshot := func() (items, slots int) {
		for _, s := range c.shards {
			s.mu.Lock()
			items += len(s.items)
			slots += len(s.ttlIdx)
			s.mu.Unlock()
		}
		return items, slots
	}
	if !waitFor(func() bool {
		items, slots := snapshot()
		return items == live && slots == live
	}, 8*time.Second) {
		items, slots := snapshot()
		t.Fatalf("did not converge within 8s: items = %d, ttlIdx = %d, want %d/%d (stale slots must be reclaimed by janitor sampling)",
			items, slots, live, live)
	}
}

// ---------- W10a · R2-P1-A compactTTLIdx 摊销水位回归（探针 R2/R2b 同款场景） ----------

// R2-P1-A 钉住：live TTL 条目 L > 阈值（16384）时，压实频率必须与增长率
// 成比例（摊销水位），而不是每 tick 一次锁内 O(L) 全扫（修复前探针实证
// L=100k → 每 tick 2.4ms、L=300k → 13ms，10Hz 永续，与 C-2"扫掠出锁"
// 目标自相矛盾）。
//
// 观测手法（行为断言，不依赖水位字段落点）：L=30k 条 live TTL 条目 +
// 每 tick 白盒注入 dups 个同 idx live 重复槽（LIFO 复活产物形态，只有
// 全量压实会去重它们）——压实发生 ⇔ len(ttlIdx) 塌缩回 live 数：
//   - tick1：len = 31k 越过初始水位（= 阈值 16384）→ 首次全量压实（与
//     旧行为一致），len 回到 30k，水位升至 max(16384, 2×30k) = 60k；
//   - tick2..10：len = 31k..39k < 60k → 禁止再压实，len 随注入线性增长
//     （修复前 RED：绝对阈值 31k > 16384 每 tick 压实 → len 恒 30k）；
//   - 持续注入直到越过水位 → 增长驱动的下一次压实（len 塌回 30k）。
//     全程 ~32 tick 仅 2 次压实（修复前 ~32 次，每 tick 一次）。
//
// live < 阈值场景行为不变：由既有 P1-A 测试（TestTTLIdxBoundedUnderDeleteChurn
// 等，L=100 远低于阈值，水位恒钳在 16384）保持全绿钉住。
func TestCompactTTLIdxAmortizedWatermark(t *testing.T) {
	c, _ := newFakeClockCache(t, 1_700_000_000_000_000_000)
	s := c.shards[0]

	const (
		live = 30_000 // > ttlIdxCompactThreshold(16384)：探针 R2 的退化带
		dups = 1_000  // 每 tick 注入的同 idx live 重复槽数（模拟 LIFO 复活增长）
	)
	for i := range live {
		c.SetWithTTL("k-"+strconv.Itoa(i), "v", time.Hour)
	}
	if len(s.ttlIdx) != live {
		t.Fatalf("fixture: ttlIdx len = %d, want %d (one slot per live TTL entry)", len(s.ttlIdx), live)
	}
	dup := s.ttlIdx[0] // 唯一 live 条目的槽位下标：重复槽与其同 idx，去重必保留首个
	inject := func() {
		for range dups {
			s.ttlIdx = append(s.ttlIdx, dup)
		}
	}

	// tick1：首次越线（初始水位 = 阈值）→ 全量压实，与旧行为一致。
	inject()
	c.sampleExpired()
	if len(s.ttlIdx) != live {
		t.Fatalf("tick1: ttlIdx len = %d, want %d (first crossing of the initial watermark must compact + dedup)",
			len(s.ttlIdx), live)
	}

	// tick2..10：len 低于摊销水位（2×live=60k）→ 每 tick 注入后 len 必须
	// 线性增长（压实不得发生）。修复前 RED：绝对阈值触发每 tick 压实，
	// len 恒塌回 live。
	for tick := 2; tick <= 10; tick++ {
		inject()
		c.sampleExpired()
		if want := live + (tick-1)*dups; len(s.ttlIdx) != want {
			t.Fatalf("tick%d: ttlIdx len = %d, want %d — compaction must be amortized by the watermark (2x live), not fired every tick",
				tick, len(s.ttlIdx), want)
		}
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
		if len(s.ttlIdx) != live+(tick-1)*dups {
			t.Fatalf("tick%d: ttlIdx len = %d, want either untouched %d or compacted %d",
				tick, len(s.ttlIdx), live+(tick-1)*dups, live)
		}
	}
	if compactions != 1 {
		t.Fatalf("growth-driven compactions = %d within 100 ticks, want exactly 1 (watermark crossing near 2x live; hard bound must hold)",
			compactions)
	}

	// live 条目本体零触碰：压实只去重槽位，不删条目、不动记账。
	if len(s.items) != live {
		t.Fatalf("items len = %d, want %d (compaction must not touch live entries)", len(s.items), live)
	}
	if got := c.totalCost.Load(); got != live {
		t.Fatalf("totalCost = %d, want %d", got, live)
	}
	if v, ok := c.Get("k-0"); !ok || v != "v" {
		t.Fatalf("Get(k-0) = (%q, %v), want (v, true)", v, ok)
	}
}

// ---------- R4 · P3-6 janitor sweep panic 防护回归（审计 2026-12-01） ----------

// R4-P3-6 约定的 logr 消息文本（断言按子串计数，同 hooks_test.go 的
// removedPanicMsg 手法）。
const janitorPanicMsg = "velo/cache: janitor sweep panic"

// R4-P3-6 回归：maintenance（janitor 每 tick 的 sweep 单元）内任一 panic
// 不得击穿 janitor goroutine——goroutine 死亡即 doneCh 关闭、TTL 压实/
// 续抽/内存联动静默停摆且不可观测（唯 Get 惰性过期兜底残留），且未防护
// 的 panic 会直接杀死宿主进程。契约：panic 被 recover + 每次恰记 1 条
// Error 日志（不熔断：库自身代码的 bug 应持续可见，与 consumer 对用户
// 回调的熔断语义区分），本轮 tick 的剩余工作被放弃，下一 tick 照常驱动。
//
// panic 注入 seam 评估结论：janitor 调用链（maintenance → maybeAge /
// sampleExpired / memPressureEvict）上唯一的既有 func 注入点是 c.now
// （sampleExpired 头部每 sweep 恰调用一次，全库 grep 确认链上无其他读点）
// ——复用它注入 panic 零新增生产代码（新增 sweepHook 字段须在 Cache 上
// 加仅供测试的 func 字段，违背最小实现）。注入纪律沿用 newFakeClockCache：
// 先停 New 装配的 janitor（doneCh 关闭建立 happens-before），覆写 c.now
// 后由测试自建 1ms tick 的 newJanitor 驱动生产 maintenance（go 语句在
// seam 写入之后，无数据竞争——与 TestNewJanitorRunsPeriodicallyUntil
// Shutdown 的自建 janitor 白盒形态同构）。
func TestJanitorSweepPanicRecoveredAndKeepsSweeping(t *testing.T) {
	// 并发安全记录器：janitor goroutine 写日志、测试 goroutine 读计数
	// （newCapturingLogger 非并发安全，不可用于异步场景）。
	rec := newHookLogRecorder()
	c := New[string, string](Options[string, string]{Shards: 1, Logger: rec.logger()})
	t.Cleanup(c.Close)
	if !c.janitor.shutdown(time.Second) {
		t.Fatal("janitor shutdown must succeed before white-box clock injection")
	}

	// 预填一个 TTL 条目：panic 轮之后的 sweep 必须把它清理掉——"后续轮次
	// 仍执行压实"的可观测证据。expireAt = 此刻真实 now + 1min；fake clock
	// 随后返回 base+2min 使其过期（margin 整整 1 分钟，ns 级取值差无关）。
	base := c.now()
	c.SetWithTTL("k", "v", time.Minute)
	s := c.shards[0]
	h := c.hashFn("k")

	// seam 注入：前 2 次调用 panic（sampleExpired 每 sweep 恰调用一次 →
	// 恰 2 个 panic 轮 = 2 条 Error 日志），此后返回 base+2min。计时窗内
	// 除测试自建 janitor 外无任何 c.now 读点（Set/Get/Close 均不再调用）。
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
	// 仍把过期条目移除（连同其 ttlIdx 槽位压实，两者同一分片锁临界区）。
	// goroutine 被 panic 击穿时本断言永不成立——且更早地，进程已被
	// unrecovered panic 杀死（RED 观察到的正是该宿主进程死亡形态，即
	// P3-6 的机理论证）。
	if !waitFor(func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		if _, exists := s.items[h]; exists {
			return false
		}
		return len(s.ttlIdx) == 0
	}, 3*time.Second) {
		t.Fatal("janitor did not remove the expired entry after two panicking sweeps — sweep panics must not kill the janitor goroutine (R4 P3-6)")
	}
	// 断言②（可观测性）：每次 panic 恰记录 1 条 Error 日志（2 个 panic 轮
	// = 2 条；第 3 轮起时钟恢复正常不再 panic，日志数冻结在 2）。
	if got := rec.count(janitorPanicMsg); got != 2 {
		t.Fatalf("panic Error logs = %d, want 2 (exactly one log per panicking sweep, no breaker)", got)
	}
}
