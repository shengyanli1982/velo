// sketch 组件测试（Task 4 / CR-3）。覆盖验收标准逐项：尺寸与内存包络、
// doorkeeper 门控、单调性与 15 饱和、4bit 打包隔离、10 万 key 精度、
// reset 减半与位图清空、采样老化自动触发、bpWrapper 批量语义，以及
// 两种并发形态（独立 bpWrapper 共享 sketch / 直接并发 increment）的
// -race 零告警。键序列由 mix64 确定性生成，全部断言可复现。

package cache

import (
	"fmt"
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

// mix64 是 splitmix64 finalizer：从小整数生成可复现、雪崩性良好的 keyHash。
// 测试自带夹具，不依赖生产哈希路径，保持组件级独立。
func mix64(x uint64) uint64 {
	z := x + 0x9E3779B97F4A7C15
	z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
	z = (z ^ (z >> 27)) * 0x94D049BB133111EB
	return z ^ (z >> 31)
}

// observe 模拟同一 key 被访问 times 次。
func observe(sk *sketch, keyHash uint64, times int) {
	for range times {
		sk.increment(keyHash)
	}
}

// doorkeeperHit 白盒读取 keyHash 的 doorkeeper 位。按契约公式独立重推导
// 下标（h1=低 32 位、h2=高 32 位、位图取第 4 个 KM 槽位），充当生产路径
// 之外的第二套 oracle。
func doorkeeperHit(sk *sketch, keyHash uint64) bool {
	h1 := keyHash & math.MaxUint32
	h2 := keyHash >> 32
	col := (h1 + 4*h2) & uint64(sk.mask)
	return sk.doorkeeper[col>>6]&(uint64(1)<<(col&63)) != 0
}

// cmsZero 报告 CMS 全部计数词是否为零。
func cmsZero(sk *sketch) bool {
	for _, w := range sk.cms {
		if w != 0 {
			return false
		}
	}
	return true
}

// doorkeeperZero 报告 doorkeeper 位图是否全零。
func doorkeeperZero(sk *sketch) bool {
	for _, w := range sk.doorkeeper {
		if w != 0 {
			return false
		}
	}
	return true
}

// 验收①：生产规格尺寸与内存包络——cms+doorkeeper 总字节 ≤ 2.5MB；结构
// 参数符合 CR-3 推导（mask=列数-1、sampleSize=10×len(cms)、added 归零）。
func TestSketchSizingAndMemory(t *testing.T) {
	sk := newSketch(sketchColumns)

	// 布局推导：4 行 × (列数/16 词每行) ⇒ 列数/4 词 = 2MB @ 1<<20 列。
	if want := sketchColumns / 4; len(sk.cms) != want {
		t.Errorf("len(cms) = %d, want %d", len(sk.cms), want)
	}
	// doorkeeper：每列 1 bit ⇒ 列数/64 词 = 128KB @ 1<<20 列。
	if want := sketchColumns / 64; len(sk.doorkeeper) != want {
		t.Errorf("len(doorkeeper) = %d, want %d", len(sk.doorkeeper), want)
	}
	total := (len(sk.cms) + len(sk.doorkeeper)) * 8
	const budget = 2_621_440 // 2.5MB 上限（验收标准）
	if total > budget {
		t.Errorf("cms+doorkeeper = %d bytes, exceeds budget %d", total, budget)
	}
	if sk.mask != sketchColumns-1 {
		t.Errorf("mask = %d, want %d", sk.mask, sketchColumns-1)
	}
	if want := 10 * len(sk.cms); sk.sampleSize != want {
		t.Errorf("sampleSize = %d, want %d (10 x len(cms))", sk.sampleSize, want)
	}
	if sk.added != 0 {
		t.Errorf("added = %d, want 0 on fresh sketch", sk.added)
	}
	t.Logf("footprint: cms=%dB doorkeeper=%dB total=%dB (budget %dB)",
		len(sk.cms)*8, len(sk.doorkeeper)*8, total, budget)

	// 列数向上取整到 2 的幂；最小 16 列（保证每行至少 1 个打包词）。
	if s := newSketch(1000); s.mask != 1023 {
		t.Errorf("newSketch(1000): mask = %d, want 1023", s.mask)
	}
	if s := newSketch(1024); s.mask != 1023 {
		t.Errorf("newSketch(1024): mask = %d, want 1023 (exact power of two)", s.mask)
	}
	if s := newSketch(1); s.mask != 15 || len(s.cms) != 4 || len(s.doorkeeper) != 1 {
		t.Errorf("newSketch(1): mask=%d len(cms)=%d len(doorkeeper)=%d, want 15/4/1 (minimum)",
			s.mask, len(s.cms), len(s.doorkeeper))
	}
	if s := newSketch(64); s.mask != 63 || s.sampleSize != 160 {
		t.Errorf("newSketch(64): mask=%d sampleSize=%d, want 63/160", s.mask, s.sampleSize)
	}
}

// 验收②：doorkeeper 门控——首见仅置位图位（estimate==0、CMS 零触碰、
// added 不记账），再见才产生首个 CMS 计数；从未见过的 key 恒为 0。
func TestSketchDoorkeeperGating(t *testing.T) {
	sk := newSketch(sketchColumns)
	h, unseen := mix64(1), mix64(2)

	if got := sk.estimate(h); got != 0 {
		t.Fatalf("estimate before any increment = %d, want 0", got)
	}

	sk.increment(h) // 首见
	if !doorkeeperHit(sk, h) {
		t.Fatal("doorkeeper bit not set after first increment")
	}
	if got := sk.estimate(h); got != 0 {
		t.Fatalf("estimate after 1st increment = %d, want 0 (first sight must not count)", got)
	}
	if sk.added != 0 {
		t.Fatalf("added = %d after first-sight increment, want 0 (doorkeeper-only path)", sk.added)
	}
	if !cmsZero(sk) {
		t.Fatal("first-sight increment leaked into CMS counters")
	}

	sk.increment(h) // 再见
	if got := sk.estimate(h); got != 1 {
		t.Fatalf("estimate after 2nd increment = %d, want 1", got)
	}
	// 重基线（P1-1 裁决② 2026-11-30）：increment 不再内联老化记账——记账
	// 合并到 bpWrapper flush 路径（见 TestSketchFlushAccountsOncePerBatch），
	// 直接 increment 后 added 恒保持 0。
	if sk.added != 0 {
		t.Fatalf("added = %d after second-sight increment, want 0 (increment must not account)", sk.added)
	}
	if got := sk.estimate(unseen); got != 0 {
		t.Fatalf("estimate of unseen key = %d, want 0 (no leakage from other keys)", got)
	}
}

// 验收③：频率单调 + 15 饱和——estimate 随观察次数单调不减，CMS 计数
// 精确递增到 15 后封顶，继续观察不再变化（4bit 计数器不溢出串位）。
func TestSketchMonotonicAndSaturating(t *testing.T) {
	sk := newSketch(sketchColumns)
	h := mix64(7)

	sk.increment(h) // 首见：仅置 doorkeeper 位
	prev := sk.estimate(h)
	if prev != 0 {
		t.Fatalf("estimate after first sight = %d, want 0", prev)
	}
	for i := 1; i <= 30; i++ {
		sk.increment(h)
		got := sk.estimate(h)
		if got < prev {
			t.Fatalf("estimate dropped from %d to %d at CMS increment %d", prev, got, i)
		}
		want := uint8(i)
		if want > 15 {
			want = 15
		}
		if got != want {
			t.Fatalf("after %d CMS increments: estimate = %d, want %d", i, got, want)
		}
		prev = got
	}
}

// 验收④：4bit 打包表驱动——keyHash < 16 时高 32 位为零，四行全部命中
// 同一列（col_r = h1 + r*0），每行唯一 uint64 词内的 16 个计数彼此独立：
// 目标 nibble 精确取值、其余 nibble 恒 0（无串扰），覆盖 0→1 与 15 饱和边界。
func TestSketchNibblePacking(t *testing.T) {
	tests := []struct {
		slot     uint64 // 列号 / nibble 位置（0..15）
		cmsCount int    // 期望 CMS 计数（不含首见）
	}{
		{slot: 0, cmsCount: 1},
		{slot: 1, cmsCount: 2},
		{slot: 5, cmsCount: 7},
		{slot: 14, cmsCount: 14},
		{slot: 15, cmsCount: 15}, // 饱和边界
		{slot: 7, cmsCount: 16},  // 饱和后继续递增 → 仍为 15
	}
	for _, tc := range tests {
		t.Run(fmt.Sprintf("slot%d_count%d", tc.slot, tc.cmsCount), func(t *testing.T) {
			sk := newSketch(16) // 16 列：每行恰好 1 词
			observe(sk, tc.slot, tc.cmsCount+1)

			wantNibble := uint64(min(tc.cmsCount, 15))
			wantWord := wantNibble << (4 * tc.slot)
			for r := range 4 {
				if got := sk.cms[r]; got != wantWord {
					t.Fatalf("row %d word = %#016x, want %#016x (nibble %d at slot %d, others zero)",
						r, got, wantWord, wantNibble, tc.slot)
				}
			}
			if got := sk.estimate(tc.slot); got != uint8(wantNibble) {
				t.Fatalf("estimate = %d, want %d", got, wantNibble)
			}
			// 其余槽位零污染（计数与位图两个维度都不允许外溢）。
			for other := uint64(0); other < 16; other++ {
				if other != tc.slot && sk.estimate(other) != 0 {
					t.Fatalf("slot %d leaked into slot %d", tc.slot, other)
				}
			}
		})
	}

	// 反向自检：16 个 nibble 全部写入计数 2，打包词必须恰为 0x2222…2——
	// 捕捉"移位方向反了 / nibble 顺序错位"这类单槽位用例发现不了的系统性错误。
	sk := newSketch(16)
	for slot := uint64(0); slot < 16; slot++ {
		observe(sk, slot, 3) // 首见置位 + 2 次 CMS 计数
	}
	const wantWord = uint64(0x2222222222222222)
	for r := range 4 {
		if sk.cms[r] != wantWord {
			t.Fatalf("row %d packed word = %#016x, want %#016x", r, sk.cms[r], wantWord)
		}
	}
	for slot := uint64(0); slot < 16; slot++ {
		if got := sk.estimate(slot); got != 2 {
			t.Fatalf("estimate(slot %d) = %d, want 2", slot, got)
		}
	}
}

// 验收⑤：规模精度——10 万 key、频次 f∈{1,3,15}（首见置位图，随后 f 次
// 进 CMS），断言 estimate ∈ [f, min(f+1,15)]：下界 = CMS 只高不低，
// 上界 = 碰撞噪声有界 +1。
func TestSketchAccuracy100KKeys(t *testing.T) {
	sk := newSketch(sketchColumns)
	freqs := [3]int{1, 3, 15}
	const keys = 100_000

	hashes := make([]uint64, keys)
	for i := range hashes {
		hashes[i] = mix64(uint64(i))
	}

	observations := 0
	for i, h := range hashes {
		f := freqs[i%3]
		observe(sk, h, f+1)
		observations += f + 1
	}
	if sk.added >= sk.sampleSize {
		t.Fatalf("aging reset fired mid-test (added=%d reached sampleSize=%d)", sk.added, sk.sampleSize)
	}

	violations := 0
	for i, h := range hashes {
		f := freqs[i%3]
		hi := min(f+1, 15)
		if est := int(sk.estimate(h)); est < f || est > hi {
			if violations < 5 {
				t.Errorf("key %d (f=%d): estimate = %d, want in [%d, %d]", i, f, est, f, hi)
			}
			violations++
		}
	}
	if violations > 0 {
		t.Fatalf("%d/%d keys outside [f, min(f+1,15)]", violations, keys)
	}
	t.Logf("accuracy: %d keys, %d observations, added=%d (sampleSize=%d)",
		keys, observations, sk.added, sk.sampleSize)
}

// 验收⑥a：reset 老化语义——CMS 计数向下减半（±1 容差）、doorkeeper
// 全量清零、added 归零；清空后"首见"语义重建（重观一次不动 CMS，
// estimate 直接读到减半值）。
func TestSketchResetHalvesAndClearsDoorkeeper(t *testing.T) {
	sk := newSketch(sketchColumns)
	counts := []int{1, 2, 3, 14, 15}
	hashes := make([]uint64, len(counts))
	for i, f := range counts {
		hashes[i] = mix64(uint64(1000 + i))
		observe(sk, hashes[i], f+1)
		if got := sk.estimate(hashes[i]); int(got) != f {
			t.Fatalf("pre-reset: estimate = %d, want %d", got, f)
		}
	}

	sk.reset()

	if !doorkeeperZero(sk) {
		t.Fatal("doorkeeper not fully cleared by reset")
	}
	if sk.added != 0 {
		t.Fatalf("added = %d after reset, want 0", sk.added)
	}
	for _, h := range hashes {
		if got := sk.estimate(h); got != 0 {
			t.Fatalf("estimate = %d right after reset, want 0 (doorkeeper miss)", got)
		}
	}

	// 重观 = 新一轮首见：仅置位图不进 CMS，estimate 应等于 floor(f/2)。
	for i, f := range counts {
		sk.increment(hashes[i])
		got := sk.estimate(hashes[i])
		if want := uint8(f / 2); got != want {
			t.Fatalf("after reset+re-observe: estimate = %d, want floor(%d/2) = %d", got, f, want)
		}
		if diff := float64(got) - float64(f)/2; diff < -1 || diff > 1 {
			t.Fatalf("halving deviates more than +-1: estimate=%d f=%d", got, f)
		}
	}
}

// 验收⑥b（重基线，P1-1 裁决② 2026-11-30）：数据路径永不老化——increment
// 无论累计多少 CMS 条目都不触发减半/清零，reset 仅由 janitor 的 maybeAge
// 执行（maybeAge 本体见 TestSketchMaybeAgeHalvesOncePerTick，janitor 接线见
// ttl_test.go TestMaintenanceAgesSketchOutsideShardLocks）。原
// TestSketchAgingTriggersAtSampleSize 依赖"increment 内联触发 reset"的旧
// 契约（第 161 次观察同步 reset），该触发点已按裁决移出数据路径，测试作废。
// 修复前本测试 RED：第 160 笔记账即内联 reset，k0 计数被减半清零。
func TestSketchDataPathNeverAges(t *testing.T) {
	sk := newSketch(16) // len(cms)=4 ⇒ sampleSize=40
	if sk.sampleSize != 40 {
		t.Fatalf("sampleSize = %d, want 40", sk.sampleSize)
	}

	// keyHash<16 ⇒ h2=0 ⇒ 四行与 doorkeeper 全部命中同一下标（零碰撞噪声，
	// 与 TestSketchNibblePacking 同构）。10 key × 6 次观察 = 50 个 CMS 条目
	// > sampleSize=40：旧契约下第 40 笔记账必然内联触发一次 reset（全部
	// nibble 减半 5→2、doorkeeper 清零）；新契约下数据路径全程不老化。
	const keys, perKey = 10, 6
	for k := range keys {
		observe(sk, uint64(k), perKey)
	}

	for k := range keys {
		if got := sk.estimate(uint64(k)); got != perKey-1 {
			t.Fatalf("key %d: estimate = %d, want %d (data path must never halve)", k, got, perKey-1)
		}
		if !doorkeeperHit(sk, uint64(k)) {
			t.Fatalf("key %d: doorkeeper bit cleared — data path must never reset", k)
		}
	}
	if sk.added != 0 {
		t.Fatalf("added = %d, want 0 (increment must not account; accounting lives in bpWrapper flush)", sk.added)
	}
}

// 验收⑥c（P1-1 裁决② 2026-11-30）：合并记账——bpWrapper 一次 flush
// （64 个 increment）只做一次 aging 记账（added += 64，无条件计入整批
// 重放样本，含首见），锁获取降 64×；部分缓冲（<64 未满）不 flush 不记账
// （漂移 ≤63/分片）。修复前本测试 RED：旧记账逐 increment 进行且只计
// doorkeeper 命中，16 key × 4 次观察的整批只记 48。
func TestSketchFlushAccountsOncePerBatch(t *testing.T) {
	sk := newSketch(sketchColumns)
	var bpw bpWrapper

	keys := make([]uint64, 16)
	for i := range keys {
		keys[i] = mix64(uint64(i))
	}

	// 部分缓冲：63 次 record 不触达 sketch，也不记账。
	for i := range 63 {
		bpw.record(keys[i%16], sk)
	}
	if sk.added != 0 {
		t.Fatalf("added = %d after 63 records (partial buffer), want 0", sk.added)
	}

	// 第 64 次触发整批 flush：记账恰一次，added += 64。
	bpw.record(keys[63%16], sk)
	if sk.added != 64 {
		t.Fatalf("added = %d after first flush, want 64 (one merged accounting per flush)", sk.added)
	}

	// 第二个整批：记账线性累加。
	for i := range 64 {
		bpw.record(keys[i%16], sk)
	}
	if sk.added != 128 {
		t.Fatalf("added = %d after second flush, want 128", sk.added)
	}

	// 再入部分缓冲：未 flush 不记账。
	for i := range 10 {
		bpw.record(keys[i%16], sk)
	}
	if sk.added != 128 {
		t.Fatalf("added = %d after partial buffer, want 128 (unflushed records must not account)", sk.added)
	}
}

// 验收⑥d（P1-1 裁决② 2026-11-30）：maybeAge 是唯一的老化执行入口——
// added ≥ sampleSize 时执行老化（锁内 added 归零 + 锁外 sweep 扫掠：CMS
// nibble 减半 + doorkeeper 清零；C-2 修复 2026-11-30，对外语义不变）；
// 未达阈值 no-op；每 tick 至多一次（不循环追补——
// 连续两次减半会过度清零），超出阈值的 excess 样本随 added=0 直接丢弃
// （老化节奏漂移 ≤100ms，可接受）。修复前本测试 RED：accountAdded/
// maybeAge 不存在（编译失败——功能缺失）。
func TestSketchMaybeAgeHalvesOncePerTick(t *testing.T) {
	sk := newSketch(64) // len(cms)=16 ⇒ sampleSize=160
	h := mix64(9)
	observe(sk, h, 5) // 首见置位 + 4 次 CMS 计数（偶数，减半无取整歧义）
	if got := sk.estimate(h); got != 4 {
		t.Fatalf("pre-aging estimate = %d, want 4", got)
	}

	// 未达阈值：no-op（added、位图、计数全部不动）。
	sk.accountAdded(sk.sampleSize - 1)
	sk.maybeAge()
	if sk.added != sk.sampleSize-1 {
		t.Fatalf("added = %d below threshold, want %d (maybeAge must be a no-op)", sk.added, sk.sampleSize-1)
	}
	if got := sk.estimate(h); got != 4 {
		t.Fatalf("estimate = %d below threshold, want 4 (no halving)", got)
	}
	if !doorkeeperHit(sk, h) {
		t.Fatal("doorkeeper bit cleared below threshold")
	}

	// 补齐到阈值：单次老化——每词恰为 (old>>1)&nibbleHalveMask（单线程下
	// CAS 循环一次成功，确定性），位图清零，added 归零。
	before := append([]uint64(nil), sk.cms...)
	sk.accountAdded(1)
	sk.maybeAge()
	if sk.added != 0 {
		t.Fatalf("added = %d after maybeAge at threshold, want 0", sk.added)
	}
	if !doorkeeperZero(sk) {
		t.Fatal("doorkeeper not cleared by maybeAge")
	}
	for i, old := range before {
		if want := (old >> 1) & nibbleHalveMask; sk.cms[i] != want {
			t.Fatalf("cms[%d] = %#016x after aging, want %#016x (halved exactly once)", i, sk.cms[i], want)
		}
	}
	if got := sk.estimate(h); got != 0 {
		t.Fatalf("estimate = %d right after aging, want 0 (doorkeeper miss)", got)
	}
	// 重观 = 新一轮首见：仅置位图不进 CMS，estimate 直接读到减半值 floor(4/2)。
	sk.increment(h)
	if got := sk.estimate(h); got != 2 {
		t.Fatalf("estimate after re-observe = %d, want 2 (floor(4/2))", got)
	}

	// 每 tick 至多一次：3×sampleSize 的 excess 也只执行一次减半并随
	// added=0 丢弃；紧随其后的再次 maybeAge（added=0 < 阈值）必须 no-op。
	sk.accountAdded(3 * sk.sampleSize)
	sk.maybeAge()
	if sk.added != 0 {
		t.Fatalf("added = %d after aging with 3x excess, want 0 (excess dropped, no catch-up loop)", sk.added)
	}
	after := append([]uint64(nil), sk.cms...)
	sk.maybeAge()
	for i := range after {
		if sk.cms[i] != after[i] {
			t.Fatalf("cms[%d] changed by a second maybeAge below threshold — at most one reset per tick", i)
		}
	}
}

// 验收⑥e（P1-1 裁决② 2026-11-30）：agingMu 降为 sketch 实例字段——两个
// 实例的老化状态与老化动作完全隔离：sk1 越阈老化不得触碰 sk2 的 added/
// cms/doorkeeper。修复前本测试 RED：accountAdded/maybeAge 不存在（编译
// 失败）；且包级 agingMu 使全部实例共享一把记账锁（跨实例锁争用耦合，
// profile：读路径 increment 的 35% 是 agingMu Lock/Unlock）。
func TestSketchInstanceIsolation(t *testing.T) {
	sk1, sk2 := newSketch(16), newSketch(16) // sampleSize=40 each
	h1, h2 := uint64(3), uint64(7)           // keyHash<16 ⇒ h2=0：零碰撞构造
	observe(sk1, h1, 5)
	observe(sk2, h2, 5)
	sk2CMS := append([]uint64(nil), sk2.cms...)

	// sk1 记账越阈并老化；sk2 必须无感。
	sk1.accountAdded(sk1.sampleSize)
	sk1.maybeAge()

	if sk1.added != 0 {
		t.Fatalf("sk1.added = %d after aging, want 0", sk1.added)
	}
	if !doorkeeperZero(sk1) {
		t.Fatal("sk1 doorkeeper not cleared by its own aging")
	}
	if got := sk1.estimate(h1); got != 0 {
		t.Fatalf("sk1 estimate = %d after aging, want 0 (doorkeeper cleared)", got)
	}
	if sk2.added != 0 {
		t.Fatalf("sk2.added = %d, want 0 (accounting must not leak across instances)", sk2.added)
	}
	if got := sk2.estimate(h2); got != 4 {
		t.Fatalf("sk2 estimate = %d, want 4 (sk1 aging must not touch sk2)", got)
	}
	if !doorkeeperHit(sk2, h2) {
		t.Fatal("sk2 doorkeeper bit cleared by sk1 aging — instance isolation violated")
	}
	for i := range sk2CMS {
		if sk2.cms[i] != sk2CMS[i] {
			t.Fatalf("sk2.cms[%d] = %#016x, want %#016x (untouched by sk1 aging)", i, sk2.cms[i], sk2CMS[i])
		}
	}

	// 反向对称：sk2 越阈老化同样不触碰已老化的 sk1。
	sk2.accountAdded(sk2.sampleSize)
	sk2.maybeAge()
	if sk2.added != 0 || !doorkeeperZero(sk2) {
		t.Fatalf("sk2 not aged: added=%d doorkeeperZero=%v, want 0/true", sk2.added, doorkeeperZero(sk2))
	}
	if got := sk1.estimate(h1); got != 0 {
		t.Fatalf("sk1 estimate = %d, want 0 (still cleared, untouched by sk2 aging)", got)
	}
	if sk1.added != 0 {
		t.Fatalf("sk1.added = %d, want 0 (sk2 accounting must not leak into sk1)", sk1.added)
	}
}

// 验收⑦：bpWrapper 批量语义——前 63 次 record 完全不触达 sketch
// （CMS 与 doorkeeper 保持全零），第 64 次触发整批落账：每 key 恰
// 4 次观察 ⇒ estimate 精确等于 3，n 归零；缓冲区可循环复用。
func TestSketchBpWrapperBuffersUntilFull(t *testing.T) {
	sk := newSketch(sketchColumns)
	var bpw bpWrapper

	keys := make([]uint64, 16)
	for i := range keys {
		keys[i] = mix64(uint64(i))
	}

	// 前 63 次：仅本地缓冲，全局 sketch 必须零变化。
	for i := range 63 {
		bpw.record(keys[i%16], sk)
	}
	if bpw.n != 63 {
		t.Fatalf("n = %d after 63 records, want 63", bpw.n)
	}
	if !cmsZero(sk) || !doorkeeperZero(sk) {
		t.Fatal("sketch touched before buffer is full (63 records must stay local)")
	}

	// 第 64 次：整批刷新。每 key 恰好 4 次观察（首见置位 + 3 次 CMS）。
	bpw.record(keys[63%16], sk)
	if bpw.n != 0 {
		t.Fatalf("n = %d after flush, want 0", bpw.n)
	}
	for i, h := range keys {
		if got := sk.estimate(h); got != 3 {
			t.Fatalf("key %d: estimate = %d after flush, want 3 (all 64 records must land)", i, got)
		}
	}

	// 缓冲复用：第二轮整批（新 key 集合，避免与首轮计数叠加）。
	fresh := make([]uint64, 16)
	for i := range fresh {
		fresh[i] = mix64(uint64(100 + i))
	}
	for i := range 64 {
		bpw.record(fresh[i%16], sk)
	}
	if bpw.n != 0 {
		t.Fatalf("n = %d after second full batch, want 0", bpw.n)
	}
	for i, h := range fresh {
		if got := sk.estimate(h); got != 3 {
			t.Fatalf("second batch key %d: estimate = %d, want 3", i, got)
		}
	}
}

// 验收⑧a：16 goroutine × 独立 bpWrapper × 共享 sketch —— -race 零告警。
// 每 goroutine 独占自己的 wrapper（模拟 per-shard 持有），仅共享全局
// sketch（原子数据面）。640 = 10 个整批，结束后 n 必须归零。
func TestSketchConcurrentBpWrappers(t *testing.T) {
	sk := newSketch(sketchColumns)
	const goroutines, records, keysPerGoroutine = 16, 640, 64

	wrappers := make([]bpWrapper, goroutines)
	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range records {
				h := mix64(uint64(g)*1_000_000 + uint64(i%keysPerGoroutine))
				wrappers[g].record(h, sk)
			}
		}()
	}
	wg.Wait()

	for g := range goroutines {
		if wrappers[g].n != 0 {
			t.Errorf("wrapper %d: n = %d after %d records (multiple of 64), want 0",
				g, wrappers[g].n, records)
		}
	}
	// 记账 sanity：added 不超过总回放量，且至少有一批成功落账。
	if sk.added < 1 || sk.added > goroutines*records {
		t.Fatalf("added = %d, want in [1, %d]", sk.added, goroutines*records)
	}
	t.Logf("concurrent bpWrapper: added=%d of %d replayed records", sk.added, goroutines*records)
}

// 验收⑧b：16 goroutine 直接并发 increment 同一 sketch（不经 bpWrapper
// 缓冲）—— race 零告警。热点 key 制造同一批词的持续 CAS 争用；争用下
// 允许放弃更新（近似性契约），故仅做区间断言。
func TestSketchConcurrentIncrement(t *testing.T) {
	sk := newSketch(sketchColumns)
	hot := mix64(42)
	const goroutines, perGoroutine, ownKeys = 16, 1000, 50

	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range perGoroutine {
				sk.increment(mix64(uint64(g)*1_000_000 + uint64(i%ownKeys)))
				if i%10 == 0 {
					sk.increment(hot)
				}
			}
		}()
	}
	wg.Wait()

	total := goroutines * (perGoroutine + perGoroutine/10)
	// 重基线（P1-1 裁决② 2026-11-30）：直接 increment 不再内联记账——
	// 记账仅发生在 bpWrapper flush 路径（accountAdded）。本测试保留其
	// 原有职责：并发数据面（atomic CAS）的 -race 覆盖与区间断言。
	if sk.added != 0 {
		t.Fatalf("added = %d, want 0 (direct increments must not account)", sk.added)
	}
	if got := sk.estimate(hot); got < 1 || got > 15 {
		t.Fatalf("hot key estimate = %d, want in [1, 15]", got)
	}
	t.Logf("concurrent increment: added=%d of %d increments (accounting moved to flush path), hot estimate=%d",
		sk.added, total, sk.estimate(hot))
}

// seedCMSWords 白盒播种：全部 cms 词写入同一已知 nibble 值、doorkeeper 全
// 置位（原子写，与生产数据面同构）。播种后仅扫掠/并发 increment 会改写
// cms，为"扫掠前沿"观测提供确定性基线。
func seedCMSWords(sk *sketch, word uint64) {
	for i := range sk.cms {
		atomic.StoreUint64(&sk.cms[i], word)
	}
	for i := range sk.doorkeeper {
		atomic.StoreUint64(&sk.doorkeeper[i], ^uint64(0))
	}
}

// waitSweepFront 自旋等待扫掠前沿越过 cms[0]（观测值 == 播种词减半结果）。
// 数据面原子读观测，非 sleep 竞态断言：播种后 cms[0] 仅被扫掠改写一次，
// 减半后的值稳定，观测到即意味着扫掠进行中（生产规格下剩余 ≈ 全扫掠时长
// ~0.6ms，为后续断言提供 5-6 个数量级的时序余量）。sweepDone 逃逸分支防
// 止病态调度下的死等。
func waitSweepFront(t *testing.T, sk *sketch, seedWord uint64, sweepDone <-chan struct{}) {
	t.Helper()
	want := (seedWord >> 1) & nibbleHalveMask
	for atomic.LoadUint64(&sk.cms[0]) != want {
		select {
		case <-sweepDone:
			t.Fatal("sweep finished before cms[0] front observation — in-sweep window not established")
		default:
			runtime.Gosched()
		}
	}
}

// 验收 C-2 b（修复 2026-11-30：扫掠移出 agingMu）：扫掠与数据路径并发
// 正确性。一个 goroutine 触发 maybeAge 扫掠（生产规格 sketch，扫掠时长
// 可观测），8 个 writer 在"扫掠进行中"窗口内并发 increment + accountAdded。
// 断言（-race 绿为前提）：
//   - 记账不丢：added 归零先于扫掠（锁内），窗口内全部 accountAdded 落入
//     新周期 ⇒ added == 精确总和；
//   - 数据面合法：扫掠 CAS × increment CAS × doorkeeper 置位/清零并发后，
//     每个 cms 词的 16 个 nibble 全部 ≤ counterMax（钉住 4bit 饱和/串位
//     不变量，防表示层回归）。
//
// 本测试是新旧锁结构下都必须成立的不变量护栏（RED 证据由验收 c 承担）。
func TestSketchSweepConcurrentWithIncrements(t *testing.T) {
	sk := newSketch(sketchColumns) // 生产规格：扫掠 ~262,144 词 CAS，窗口可观测
	const seedWord = uint64(0x4444444444444444)
	seedCMSWords(sk, seedWord)
	sk.accountAdded(sk.sampleSize) // 越阈：下一次 maybeAge 必触发扫掠

	const writers = 8
	const incrementsPerWriter = 2_000
	const accountCalls = 50 // 每 writer 50 次 accountAdded(bpEntries)
	wantAdded := writers * accountCalls * bpEntries

	sweepDone := make(chan struct{})
	go func() { // 模拟每 Cache 单 janitor：maybeAge 唯一且串行的调用方
		defer close(sweepDone)
		sk.maybeAge()
	}()

	// 扫掠前沿越过 cms[0] ⇒ added 归零已完成（归零先于扫掠）⇒ 此后所有
	// accountAdded 都落入新周期，总和可精确断言。
	waitSweepFront(t, sk, seedWord, sweepDone)

	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range incrementsPerWriter {
				sk.increment(mix64(uint64(w)*1_000_000 + uint64(i)))
			}
			for range accountCalls {
				sk.accountAdded(bpEntries)
			}
		}()
	}
	wg.Wait()
	<-sweepDone

	// wg.Wait + sweepDone 双同步后读取：added 恰为窗口内记账总和（无丢失、
	// 无重复、无第二重 reset）。
	if sk.added != wantAdded {
		t.Fatalf("added = %d after concurrent sweep, want %d (accounting during unlocked sweep must not be lost)", sk.added, wantAdded)
	}
	for i := range sk.cms {
		w := atomic.LoadUint64(&sk.cms[i])
		for nib := range 16 {
			if v := (w >> (4 * nib)) & 0xF; v > counterMax {
				t.Fatalf("cms[%d] nibble %d = %d, want <= %d (4bit saturation invariant broken)", i, nib, v, counterMax)
			}
		}
	}
	t.Logf("concurrent sweep: added=%d (exact), %d writers x (%d increments + %d accounts)",
		sk.added, writers, incrementsPerWriter, accountCalls)
}

// 验收 C-2 c（修复 2026-11-30）：accountAdded 不被扫掠阻塞的行为证据。
// 旧结构（扫掠全程持 agingMu，~0.6ms）下，数据路径的 accountAdded（持分片
// 锁调用）会阻塞等锁 → 停顿波传导全部繁忙分片；新结构锁只包 ns 级记账段。
//
// Oracle（确定性，非 sleep 竞态断言）：播种生产规格 sketch 并越阈，janitor
// goroutine 触发 maybeAge；主 goroutine 原子观测"扫掠前沿越过 cms[0]"（此刻
// 剩余 ≈ 全扫掠时长）后立即调用 accountAdded：
//   - 旧结构：accountAdded 必然阻塞到扫掠结束锁释放，返回时尾词必已减半
//     （sweep 在 Unlock 前完成）⇒ 尾词 oracle 确定性 RED；
//   - 新结构：accountAdded 立即完成，返回时尾词未被扫到（~588µs vs ns，
//     时序余量 5-6 个数量级）⇒ PASS。
//
// 延迟收益本身由 W9 mutex profile 裁决，本测试只钉住"不阻塞"结构语义。
func TestAccountAddedNotBlockedBySweep(t *testing.T) {
	sk := newSketch(sketchColumns)
	const seedWord = uint64(0x2222222222222222)
	seedCMSWords(sk, seedWord)
	sk.accountAdded(sk.sampleSize) // 越阈：下一次 maybeAge 必触发扫掠

	sweepDone := make(chan struct{})
	go func() {
		defer close(sweepDone)
		sk.maybeAge()
	}()
	waitSweepFront(t, sk, seedWord, sweepDone)

	// 核心断言点：扫掠进行中调用 accountAdded（旧结构在此阻塞 ~0.6ms）。
	sk.accountAdded(bpEntries)

	// 确定性 oracle：旧结构下扫掠在 agingMu 释放前完成全部词 ⇒ accountAdded
	// 返回时尾词必已减半。新结构下尾词应尚未被扫到。
	last := len(sk.cms) - 1
	if got := atomic.LoadUint64(&sk.cms[last]); got == (seedWord>>1)&nibbleHalveMask {
		t.Fatal("accountAdded returned only after the sweep finished the whole word range — it was blocked on agingMu during the sweep (C-2 regression)")
	}
	// 辅助 oracle：maybeAge 应仍在执行（扫掠未返回）。
	select {
	case <-sweepDone:
		t.Fatal("accountAdded returned only after maybeAge fully returned — blocked on agingMu (C-2 regression)")
	default:
	}

	// 记账不丢：added 归零先于扫掠，扫掠期间的新增记账归入下一周期。
	<-sweepDone
	if sk.added != bpEntries {
		t.Fatalf("added = %d after sweep, want %d (accounting during sweep must land in the next cycle)", sk.added, bpEntries)
	}
}
