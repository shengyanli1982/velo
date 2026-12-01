package cache

import (
	"fmt"
	"testing"
	"time"

	"github.com/cespare/xxhash/v2"
)

// newTestShard 构造一个接线完整的白盒 shard：裸 Cache 回指针（totalCost
// 原子可用）+ 真实 sketch（maintain 的 estimate 来源、bpWrapper 的刷新
// 目标）——与生产 New 的注入形态一致（sk = owner.sketch）。sketch 规格
// 1024 列（sampleSize=2560）；老化已移出数据路径（P1-1，实现期裁决
// 2026-11-30）——reset 仅由 janitor 的 maybeAge 触发，测试内的批量刷新
// 不会引发老化。
func newTestShard[K comparable, V any](hint int, evictCap uint32) (*Cache[K, V], *shard[K, V]) {
	c := &Cache[K, V]{}
	c.sketch = newSketch(1024)
	return c, newShard[K, V](c, hint, evictCap)
}

// fixedNow 把固定时间戳包装为 shard.get 所需的惰性时钟函数值（C1 签名
// 适配 2026-11-30）：仅在命中条目带 TTL 时被调用，语义与原 int64 直传
// 的白盒断言一致。
func fixedNow(v int64) func() int64 { return func() int64 { return v } }

func TestNewShardInitializesEmptyItems(t *testing.T) {
	s := newShard[string, string](&Cache[string, string]{}, 16, 0)
	if s.items == nil {
		t.Fatal("items map must be initialized")
	}
	if len(s.items) != 0 || s.costSum != 0 {
		t.Fatalf("new shard = %d items / costSum %d, want 0/0", len(s.items), s.costSum)
	}
}

// T3: newShard 必须创建淘汰链表（lists 恒非 nil），段容量按 1%/20%/80%
// 分派，全部哨兵显式初始化为 nilIdx（uint32 零值 0 是合法下标，不可混用）；
// ttlIdx 保持 nil 切片（T5 接线后按需 append）。
// T5: newShard 终态签名携带 owner（CR-1）——必须记录回指针并注入
// owner.sketch（全局频率 sketch，maintain 准入的 estimate 数据源）。
func TestNewShardInitializesEvictLists(t *testing.T) {
	c := &Cache[string, string]{}
	c.sketch = newSketch(16)
	s := newShard(c, 16, 10000)
	if s.lists == nil {
		t.Fatal("newShard must create evictLists")
	}
	if s.lists.winCap != 100 || s.lists.probCap != 2000 || s.lists.protCap != 8000 {
		t.Fatalf("segment caps = %d/%d/%d, want 100/2000/8000 (1%%/20%%/80%% of 10000)",
			s.lists.winCap, s.lists.probCap, s.lists.protCap)
	}
	if s.lists.freeHead != nilIdx || s.lists.winHead != nilIdx || s.lists.winTail != nilIdx ||
		s.lists.probHead != nilIdx || s.lists.probTail != nilIdx || s.lists.protHead != nilIdx || s.lists.protTail != nilIdx {
		t.Fatal("all heads/tails/freeHead must be nilIdx, not the zero value 0")
	}
	if s.ttlIdx != nil {
		t.Fatal("ttlIdx must start as a nil slice")
	}
	if s.owner != c {
		t.Fatal("newShard must record the owner back-pointer")
	}
	if s.sk != c.sketch || s.sk == nil {
		t.Fatal("newShard must inject owner.sketch as the shard frequency sketch")
	}
}

func TestShardSetGetDelRoundTrip(t *testing.T) {
	_, s := newTestShard[string, string](0, 0)
	h := xxhash.Sum64String("k")

	if delta := s.set("k", "v", h, 0, 3); delta != 3 {
		t.Fatalf("insert delta = %d, want 3", delta)
	}
	if v, ok := s.get("k", h, fixedNow(0)); !ok || v != "v" {
		t.Fatalf("get = (%q, %v), want (v, true)", v, ok)
	}
	if cost, ok := s.del("k", h); !ok || cost != 3 {
		t.Fatalf("del = (%d, %v), want (3, true)", cost, ok)
	}
	if _, ok := s.get("k", h, fixedNow(0)); ok {
		t.Fatal("get after del must miss")
	}
	if cost, ok := s.del("k", h); ok || cost != 0 {
		t.Fatalf("second del = (%d, %v), want (0, false)", cost, ok)
	}
	if s.costSum != 0 {
		t.Fatalf("costSum = %d, want 0", s.costSum)
	}
}

func TestShardSetOverwriteReturnsCostDelta(t *testing.T) {
	c := &Cache[string, int]{}
	c.sketch = newSketch(16)
	s := newShard(c, 0, 0)
	h := xxhash.Sum64String("k")

	s.set("k", 1, h, 0, 5)
	idx1 := s.items[h].idx
	delta := s.set("k", 2, h, 7, 3) // 覆写：value、expireAt 与 cost 均更新
	if delta != -2 {
		t.Fatalf("overwrite delta = %d, want -2", delta)
	}
	if s.costSum != 3 {
		t.Fatalf("costSum = %d, want 3", s.costSum)
	}
	e := s.items[h]
	if e.key != "k" || e.value != 2 || e.expireAt != 7 || e.cost != 3 {
		t.Fatalf("entry = %+v, want key=k value=2 expireAt=7 cost=3", e)
	}
	// T5 接线：覆写复用同一节点（idx 不再是 M1 的 nilIdx 哨兵且保持不变），
	// 新 expireAt>0 追加 ttlIdx（陈旧/重复下标容忍，CR-4）。
	if e.idx != idx1 {
		t.Fatalf("overwrite idx = %d, want reused %d", e.idx, idx1)
	}
	if len(s.ttlIdx) != 1 || s.ttlIdx[0] != idx1 {
		t.Fatalf("ttlIdx = %v, want [%d] (expireAt > 0 must append)", s.ttlIdx, idx1)
	}
}

func TestShardCollisionSemantics(t *testing.T) {
	_, s := newTestShard[string, string](0, 0)
	h := uint64(1234) // 模拟 64 位碰撞：两个键共用一个哈希

	s.set("a", "va", h, 0, 2)
	// D-1=B：对碰撞哈希执行 Set 会覆盖占用者。
	if delta := s.set("b", "vb", h, 0, 5); delta != 3 {
		t.Fatalf("collision delta = %d, want 3 (5 - 2)", delta)
	}
	if s.costSum != 5 {
		t.Fatalf("costSum = %d, want 5", s.costSum)
	}
	// 被顶替的键必须未命中（e.key != key），新键必须命中。
	if _, ok := s.get("a", h, fixedNow(0)); ok {
		t.Fatal("displaced key must miss after collision overwrite")
	}
	if v, ok := s.get("b", h, fixedNow(0)); !ok || v != "vb" {
		t.Fatalf("get(b) = (%q, %v), want (vb, true)", v, ok)
	}
	// 对被顶替键执行 Delete 不得触碰该槽位。
	if cost, ok := s.del("a", h); ok || cost != 0 {
		t.Fatalf("del(a) = (%d, %v), want (0, false)", cost, ok)
	}
	if cost, ok := s.del("b", h); !ok || cost != 5 {
		t.Fatalf("del(b) = (%d, %v), want (5, true)", cost, ok)
	}
	if len(s.items) != 0 || s.costSum != 0 {
		t.Fatalf("after del: %d items / costSum %d, want 0/0", len(s.items), s.costSum)
	}
}

func TestShardGetMissingHashMisses(t *testing.T) {
	_, s := newTestShard[string, string](0, 0)
	if _, ok := s.get("ghost", xxhash.Sum64String("ghost"), fixedNow(0)); ok {
		t.Fatal("get on empty shard must miss")
	}
}

// T5 接线：set 新 key 经 insertEntry 分配节点插入 window 头（entry.idx
// 有效、节点携带 keyHash）；覆写复用同一节点并重插 window 头；新
// expireAt>0 追加 ttlIdx（docs/07 §2 写路径）。
func TestShardSetWiresWindowInsertAndOverwriteReuse(t *testing.T) {
	_, s := newTestShard[string, string](0, 1<<10) // winCap=10，容纳多次写入
	h := xxhash.Sum64String("k")

	s.set("k", "v1", h, 0, 1)
	e := s.items[h]
	if e.idx == nilIdx || e.idx >= uint32(len(s.lists.slab)) {
		t.Fatalf("entry.idx = %d, want a valid slab index (wired set must insertEntry)", e.idx)
	}
	if n := s.lists.slab[e.idx]; n.keyHash != h || n.segment != segWindow {
		t.Fatalf("slab node = keyHash %d segment %d, want keyHash %d segment segWindow(%d)",
			n.keyHash, n.segment, h, segWindow)
	}
	if s.lists.winHead != e.idx {
		t.Fatalf("winHead = %d, want the new entry's idx %d", s.lists.winHead, e.idx)
	}

	// 另插一个 key 抢占 window 头，再覆写原 key：节点必须复用且回到头部。
	idx1 := e.idx
	h2 := xxhash.Sum64String("other")
	s.set("other", "o", h2, 0, 1)
	if s.lists.winHead == idx1 {
		t.Fatal("sanity: the second key must take over the window head")
	}
	s.set("k", "v2", h, 5, 1) // 覆写并带上 TTL
	if got := s.items[h].idx; got != idx1 {
		t.Fatalf("overwrite idx = %d, want reused %d", got, idx1)
	}
	if s.lists.winHead != idx1 {
		t.Fatalf("winHead = %d after overwrite, want re-inserted %d", s.lists.winHead, idx1)
	}
	if len(s.ttlIdx) != 1 || s.ttlIdx[0] != idx1 {
		t.Fatalf("ttlIdx = %v, want [%d] (overwrite with expireAt>0 must append)", s.ttlIdx, idx1)
	}
}

// T5 接线：get 命中必须经 bpWrapper 记录频率（攒满 64 批量重放全局
// sketch）并经 touchNode 维护 LRU/SLRU 位置（docs/07 §1 GH 分支）。
// L5 收敛修复后计数口径：set 新 key 插入喂频占据 record #1（插入喂频的
// 白盒断言见 TestShardSetWiresFrequencyRecording），命中路径行为不变——
// 本测试相应以 62 次命中推进到缓冲 63、第 63 次命中触发第 64 条冲刷。
func TestShardGetWiresFrequencyRecording(t *testing.T) {
	c, s := newTestShard[string, string](0, 1<<10)
	h := xxhash.Sum64String("hot")
	s.set("hot", "v", h, 0, 1) // 新 key 插入喂频：record #1（L5 收敛修复）
	if s.bpw.n != 1 {
		t.Fatalf("bpw.n = %d after new-key set, want 1 (insert feed occupies record #1)", s.bpw.n)
	}
	idx := s.items[h].idx

	// 前 62 次命中（record #2..#63）：只进 per-shard 缓冲，全局 sketch 零触碰（降争用来源）。
	for i := 0; i < bpEntries-2; i++ {
		if _, ok := s.get("hot", h, fixedNow(0)); !ok {
			t.Fatalf("get #%d must hit", i)
		}
	}
	if s.bpw.n != bpEntries-1 {
		t.Fatalf("bpw.n = %d, want %d (record must buffer each hit)", s.bpw.n, bpEntries-1)
	}
	if got := c.sketch.estimate(h); got != 0 {
		t.Fatalf("estimate = %d before flush, want 0 (sketch untouched)", got)
	}

	// 第 64 条记录（第 63 次命中）：批量冲刷 → doorkeeper 置位 + CMS 计数至饱和。
	if _, ok := s.get("hot", h, fixedNow(0)); !ok {
		t.Fatal("63rd get must hit")
	}
	if s.bpw.n != 0 {
		t.Fatalf("bpw.n = %d after a full batch, want 0 (flushed)", s.bpw.n)
	}
	if got := c.sketch.estimate(h); got != counterMax {
		t.Fatalf("estimate = %d after flush, want saturated %d", got, counterMax)
	}
	// touchNode：window 节点命中后重插头部（LRU 序维护）。
	if s.lists.winHead != idx || s.lists.slab[idx].segment != segWindow {
		t.Fatalf("window node must stay at head after hits: winHead=%d segment=%d",
			s.lists.winHead, s.lists.slab[idx].segment)
	}
}

// L5 收敛修复（Orchestrator 裁决 2026-11-28）：set 新 key 插入必须经
// bpWrapper 记录频率——对齐业界准入观察口径（Caffeine/Ristretto/otter 均在
// 写入/准入时 increment sketch），解候选频率自举死锁：频率观察原仅来自成员
// 命中，新候选在 window 短暂停留期内几乎拿不到命中（estimate≈0），main 满
// 后 1v1 平局即拒 → main 化石化。覆写既有 key 非准入事件，不喂频（nilIdx
// 哨兵补分配同属既有 key 覆写，同不喂）。白盒断言三段：
//   - 新 key Set 后缓冲计数 +1，冲刷前全局 sketch 零触碰；
//   - 覆写不喂频（缓冲满 63 时覆写不得触发第 64 条记录冲刷）；
//   - 攒满 64 批量重放：doorkeeper 置位 + CMS 计数至饱和。
func TestShardSetWiresFrequencyRecording(t *testing.T) {
	c, s := newTestShard[string, string](0, 1<<14) // winCap=163：Set/del 交替不触发准入
	h := xxhash.Sum64String("hot")

	// 前 62 轮「新 key 插入 + del」：每次 Set 都是新 key（del 已移除条目）
	// → record #i 进缓冲；del 路径不喂频。
	for i := range bpEntries - 2 {
		s.set("hot", "v", h, 0, 1)
		if s.bpw.n != uint8(i+1) {
			t.Fatalf("bpw.n = %d after new-key set #%d, want %d (insert must feed frequency)",
				s.bpw.n, i+1, i+1)
		}
		if _, ok := s.del("hot", h); !ok {
			t.Fatalf("del #%d must succeed", i)
		}
	}
	if got := c.sketch.estimate(h); got != 0 {
		t.Fatalf("estimate = %d before flush, want 0 (sketch untouched)", got)
	}

	// 第 63 条新 key 插入（不 del，留下条目供覆写阶段）：缓冲推进到 63。
	s.set("hot", "v-insert", h, 0, 1)
	if s.bpw.n != bpEntries-1 {
		t.Fatalf("bpw.n = %d after new-key set, want %d", s.bpw.n, bpEntries-1)
	}

	// 覆写非准入事件：缓冲已满 63，覆写若误喂频将立即触发第 64 条记录
	// 冲刷归零——断言必须响亮失败。
	s.set("hot", "v-overwrite", h, 0, 1)
	if s.bpw.n != bpEntries-1 {
		t.Fatalf("bpw.n = %d after overwrite, want unchanged %d (overwrite must not feed)",
			s.bpw.n, bpEntries-1)
	}
	if _, ok := s.del("hot", h); !ok {
		t.Fatal("del after overwrite must succeed")
	}

	// 第 64 条新 key 插入记录：批量冲刷 → h 被重放 64 次（首见置
	// doorkeeper，其余 63 次进 CMS → 4 行计数饱和于 counterMax）。
	s.set("hot", "v-final", h, 0, 1)
	if s.bpw.n != 0 {
		t.Fatalf("bpw.n = %d after a full batch, want 0 (flushed)", s.bpw.n)
	}
	if got := c.sketch.estimate(h); got != counterMax {
		t.Fatalf("estimate = %d after flush, want saturated %d", got, counterMax)
	}
}

// T5 接线：get 命中已过期条目触发惰性删除——removeAt 删条目+释放节点，
// costSum 与全局 totalCost 同步扣减，返回 (零值,false)（docs/07 §1 GE
// 分支）。契约：removeAt 不维护 ttlIdx——陈旧下标保留待 janitor 压实
// （CR-4，evict_test ⑨ 从链表侧钉住同一契约）。
func TestShardGetLazyExpiry(t *testing.T) {
	c, s := newTestShard[string, string](0, 1<<10)
	h := xxhash.Sum64String("k")
	s.set("k", "v", h, 100, 3) // expireAt=100（绝对 UnixNano 语义）
	c.totalCost.Store(3)       // 模拟调用方（Cache.SetWithTTL）已同步的增量
	idx := s.items[h].idx

	// now < expireAt：正常命中，不删除。
	if v, ok := s.get("k", h, fixedNow(99)); !ok || v != "v" {
		t.Fatalf("get before expiry = (%q, %v), want (v, true)", v, ok)
	}
	// now == expireAt：过期（判定为 now >= expireAt，docs/07 §1）。
	if v, ok := s.get("k", h, fixedNow(100)); ok || v != "" {
		t.Fatalf("get at expiry = (%q, %v), want (\"\", false)", v, ok)
	}
	if _, exists := s.items[h]; exists {
		t.Fatal("expired entry must be deleted from items")
	}
	if n := s.lists.slab[idx]; n.segment != segReleased || n.keyHash != 0 {
		t.Fatalf("expired node = segment %d keyHash %d, want segReleased death mark with cleared identity",
			n.segment, n.keyHash)
	}
	if s.costSum != 0 {
		t.Fatalf("costSum = %d, want 0", s.costSum)
	}
	if got := c.totalCost.Load(); got != 0 {
		t.Fatalf("owner totalCost = %d, want 0 (lazy expiry must decrement via owner)", got)
	}
	if len(s.ttlIdx) != 1 {
		t.Fatalf("ttlIdx len = %d, want 1 (removeAt must NOT maintain ttlIdx — CR-4 stale contract)",
			len(s.ttlIdx))
	}
	// 二次 Get：条目已删 → 普通未命中，不得重复扣减。
	if _, ok := s.get("k", h, fixedNow(200)); ok {
		t.Fatal("second get must miss")
	}
	if got := c.totalCost.Load(); got != 0 {
		t.Fatalf("totalCost = %d after second miss, want 0 (no double decrement)", got)
	}
}

// T5 接线：window 超容触发 maintain（estimate = s.sk.estimate，非 nil 的
// LRU 回退模式）。G2 修正后语义：main 未满直接准入、main 满才做 1v1——
// L5 收敛修复后 set 新 key 插入亦喂频，但本测试每 key 恰只有 1 次插入
// 观察（前 64 条记录批量冲刷仅置 doorkeeper 位、CMS 计数仍 0；其余滞留
// 缓冲未触达 sketch）→ estimate 恒 0 → main 满后平局（0:0）按 CR-2 冻结
// 语义拒绝候选（emit candidate）——emit 内 removeAt 删除条目并经 owner
// 扣减全局 totalCost。若 estimate 被误接为 nil（LRU 模式），填充期
// probation 会按 probCap=20 提前回压淘汰、候选 kb 也不会被拒绝，本测试
// 即失败——以此钉住 sketch 接线。
func TestShardSetMaintainEmitsAndSyncsOwnerTotalCost(t *testing.T) {
	c, s := newTestShard[string, string](0, 100) // winCap=1, probCap=20, protCap=80（main 满=100）
	ha := xxhash.Sum64String("ka")
	hb := xxhash.Sum64String("kb")
	hc := xxhash.Sum64String("kc")

	// 模拟调用方逐次同步 delta（Cache.SetWithTTL 的职责）。
	// 填充 99 键：main=98（fill-0..fill-97）、window=[fill-98]。
	for i := range 99 {
		k := fmt.Sprintf("fill-%d", i)
		c.totalCost.Add(s.set(k, "v", xxhash.Sum64String(k), 0, 1))
	}
	c.totalCost.Add(s.set("ka", "1", ha, 0, 1)) // 候选 fill-98：main 未满（98<100）→ 直接准入；window=[ka]
	c.totalCost.Add(s.set("kb", "2", hb, 0, 1)) // 候选 ka：main 未满（99<100）→ 直接准入；main=100 满；window=[kb]
	idxB := s.items[hb].idx
	c.totalCost.Add(s.set("kc", "3", hc, 0, 1)) // 候选 kb vs victim fill-0：main 满 → 1v1 平局 → 拒绝并 emit kb

	if _, exists := s.items[hb]; exists {
		t.Fatal("kb must be emitted (frequency tie rejects the candidate) and deleted from items")
	}
	if n := s.lists.slab[idxB]; n.segment != segReleased || n.keyHash != 0 {
		t.Fatalf("emitted node = segment %d keyHash %d, want segReleased death mark with cleared identity",
			n.segment, n.keyHash)
	}
	if _, exists := s.items[ha]; !exists {
		t.Fatal("ka must survive in probation (main-not-full direct admission)")
	}
	if _, exists := s.items[hc]; !exists {
		t.Fatal("kc must survive in window")
	}
	if seg := s.lists.slab[s.items[ha].idx].segment; seg != segProbation {
		t.Fatalf("ka segment = %d, want segProbation(%d)", seg, segProbation)
	}
	if seg := s.lists.slab[s.items[hc].idx].segment; seg != segWindow {
		t.Fatalf("kc segment = %d, want segWindow(%d)", seg, segWindow)
	}
	// 99 fill + ka/kb/kc = 102 键，emit kb（cost 1）→ 101。
	if s.costSum != 101 {
		t.Fatalf("costSum = %d, want 101 (emitted entry decremented)", s.costSum)
	}
	if got := c.totalCost.Load(); got != 101 {
		t.Fatalf("owner totalCost = %d, want 101 (emit must decrement via s.owner)", got)
	}
	// G2 修复核心观测项：main 填满至名义容量（旧语义下永远填不满）。
	if mainLen, mainCap := s.lists.probLen+s.lists.protLen, s.lists.probCap+s.lists.protCap; mainLen != mainCap {
		t.Fatalf("main members = %d, want full %d", mainLen, mainCap)
	}
}

// T5 接线：del 除删除 items/扣减 costSum 外，必须释放 slab 节点（死亡
// 标记+身份清零+入 free-list）——否则已删条目的节点永久泄漏在链表中；
// 再次 Set 经 alloc 的 LIFO free-list 复用同一槽位。
func TestShardDelReleasesNode(t *testing.T) {
	_, s := newTestShard[string, string](0, 1<<10)
	h := xxhash.Sum64String("k")
	s.set("k", "v", h, 0, 2)
	idx := s.items[h].idx

	if cost, ok := s.del("k", h); !ok || cost != 2 {
		t.Fatalf("del = (%d, %v), want (2, true)", cost, ok)
	}
	if n := s.lists.slab[idx]; n.segment != segReleased || n.keyHash != 0 {
		t.Fatalf("deleted node = segment %d keyHash %d, want segReleased death mark with cleared identity",
			n.segment, n.keyHash)
	}
	if s.lists.freeHead != idx {
		t.Fatalf("freeHead = %d, want the released idx %d", s.lists.freeHead, idx)
	}
	// free-list LIFO 复用：重新 Set 必须拿回同一槽位。
	s.set("k", "v2", h, 0, 1)
	if got := s.items[h].idx; got != idx {
		t.Fatalf("re-set idx = %d, want recycled %d", got, idx)
	}
}

// ===================== T8: maxCost 预算淘汰接线（CR-7，docs/07 §6） =====================

// newBudgetShard 构造接线了预算执法的白盒 shard：淘汰容量充足（1<<10 →
// 先除后乘 winCap=10/probCap=200/protCap=800），避免小容量形态先于预算
// 收敛条目从而掩盖预算行为——I-2 补裁决（2026-11-30）后生产段容量随
// deriveCapacity(budget) 折算，budget<100 的下限带内结构上限紧贴预算
// （[1,3] 带三段下限 1/1/1 → 结构上限 3；[4,99] 带 R2-P1-B 余量分配后
// 三段和 == budget），小容量下 maintain 准入会先于/同步于预算执法收敛
// 条目；精确条数语义由 cache_test.go TestNewSmallMaxCostCapacitySemantics
// 钉住。budget 与生产 New 的装配形态一致（P2-1 收敛后 onEvict 预存函数值
// 退役：enforceBudget 记账内联经 shard.accountRemoval，set 路径零函数值、
// 零新增分配）。
func newBudgetShard[K comparable, V any](budget int64) (*Cache[K, V], *shard[K, V]) {
	c, s := newTestShard[K, V](0, 1<<10)
	s.budget = budget
	return c, s
}

// TestBudgetEnforcedOnSetSingleShard 钉住核心验收（MaxCost=10/CostFunc=1/
// Shards=1 的白盒等价形态）：连续写 25 个 cost=1 的 key 后 len(items)<=10、
// costSum<=10、全局 totalCost 与 costSum 实时一致（accountRemoval 锁内扣减）。
//
// W8a 裁决 A 重基线（estimate 模式 victim 顺序变化，按新语义重写）：set 路径
// 的 enforceBudget 现走 budgetVictim 频率比较——本测试 sketch 全冷（25 条
// 喂频记录滞留 bpw 缓冲 <64 不刷，est≡0）→ 每轮平局拒绝 window 尾
// candidate。k00 在第 11 次 set 时经 maintain 窗口溢出已准入 probation
// （成为常驻 victim 位但受平局保护），其后每次 set 逐 window 尾次新键：
// 最终存活 = k00 + 最后写入的 k16..k24。修复前位置序逐 probTail → 存活为
// k15..k24 的滑动窗口语义（旧断言），已按新语义重基线。
func TestBudgetEnforcedOnSetSingleShard(t *testing.T) {
	c, s := newBudgetShard[string, string](10)
	for i := range 25 {
		k := fmt.Sprintf("k%02d", i)
		c.totalCost.Add(s.set(k, "v", xxhash.Sum64String(k), 0, 1))
	}
	if len(s.items) > 10 {
		t.Fatalf("len(items) = %d, want <= 10", len(s.items))
	}
	if s.costSum > 10 {
		t.Fatalf("costSum = %d, want <= 10", s.costSum)
	}
	if got := c.totalCost.Load(); got != s.costSum {
		t.Fatalf("totalCost = %d, want == costSum %d", got, s.costSum)
	}
	// cost=1 ⇒ 条数 == costSum；裁决 A 冷启动平局语义：k00（probation 常驻
	// victim 位）+ k16..k24（window 近期键）存活，k01..k15 被逐。
	if int64(len(s.items)) != s.costSum {
		t.Fatalf("len(items) = %d but costSum = %d, want equal (cost=1 per entry)",
			len(s.items), s.costSum)
	}
	for i := range 25 {
		k := fmt.Sprintf("k%02d", i)
		_, ok := s.items[xxhash.Sum64String(k)]
		survives := i == 0 || i >= 16
		if survives && !ok {
			t.Fatalf("key %s must survive (ruling A tie-reject: probation victim k00 + window residents k16..k24)", k)
		}
		if !survives && ok {
			t.Fatalf("stale key %s must be budget-evicted (tie rejects the window-tail candidate)", k)
		}
	}
}

// TestBudgetVictimOrder 钉住 enforceBudget 在 LRU 回退 seam（estimate=nil）
// 下的预算位置序（docs/07 §6；链表级挑选顺序已由 evict_test ⑦ 覆盖，此处
// 验证 shard 级删除闭环）：probation 尾 → protected 尾 → window 尾，段内
// 自 LRU 冷端向热端。W8a 裁决 A 重基线说明：estimate 模式下 victim 选择改
// 为频率比较（budgetVictim，语义由 TestEvictBudgetVictimFrequencySemantics /
// TestBudgetLRUSeamPositionalVsFrequency / cache_test.go 预算准入集群钉住），
// 本测试显式传 nil 走冻结的位置序回退开关（铁律 #8）——原断言序列不变。
func TestBudgetVictimOrder(t *testing.T) {
	c, s := newBudgetShard[string, string](0) // budget 字段不参与：本测试直接调 enforceBudget
	// 写 15 键（winCap=10）：k00..k04 溢出进 probation（prob 头→尾 = k04..k00）。
	for i := range 15 {
		k := fmt.Sprintf("k%02d", i)
		c.totalCost.Add(s.set(k, "v", xxhash.Sum64String(k), 0, 1))
	}
	// get 晋升 k00/k01 进 protected（prot 头→尾 = k01,k00）；probation 余 k04..k02。
	for _, k := range []string{"k00", "k01"} {
		if _, ok := s.get(k, xxhash.Sum64String(k), fixedNow(0)); !ok {
			t.Fatalf("setup: get(%s) must hit", k)
		}
	}
	if s.costSum != 15 {
		t.Fatalf("setup: costSum = %d, want 15", s.costSum)
	}

	// P2-1 收敛后 enforceBudget 不再接受 emit 注入（记账内联经
	// accountRemoval），顺序观测改为白盒 items 差分：预算逐档降 1，每档
	// 恰逐出一条，前后对照即得 victim 序列——钉住语义与原 emit 捕获等价。
	steps := []struct {
		budget int64
		want   string
	}{
		{14, "k02"}, {13, "k03"}, {12, "k04"}, // probation 尾 → 冷端先行
		{11, "k00"}, {10, "k01"}, // probation 空 → protected 尾
		{9, "k05"}, // main 空 → window 尾（最后消费，保护新条目）
	}
	alive := make(map[string]bool, 15)
	for i := range 15 {
		alive[fmt.Sprintf("k%02d", i)] = true
	}
	for _, st := range steps {
		s.enforceBudget(st.budget, nil) // LRU 回退 seam：位置序冻结语义
		var got string
		for k := range alive {
			if _, ok := s.items[xxhash.Sum64String(k)]; !ok {
				if got != "" {
					t.Fatalf("budget %d evicted more than one entry (%s and %s), want exactly one per step",
						st.budget, got, k)
				}
				got = k
			}
		}
		if got != st.want {
			t.Fatalf("budget %d evicted %q, want %q (order: probTail → protTail → winTail)",
				st.budget, got, st.want)
		}
		delete(alive, got)
		if s.costSum != st.budget {
			t.Fatalf("costSum = %d after budget %d, want %d", s.costSum, st.budget, st.budget)
		}
	}
	if s.costSum != 9 || len(s.items) != 9 {
		t.Fatalf("costSum = %d / items = %d, want 9/9", s.costSum, len(s.items))
	}
	for i := 6; i < 15; i++ { // window 余 k06..k14
		k := fmt.Sprintf("k%02d", i)
		if _, ok := s.items[xxhash.Sum64String(k)]; !ok {
			t.Fatalf("window key %s must survive", k)
		}
	}
}

// TestBudgetLRUSeamPositionalVsFrequency 钉住裁决 A 的 seam 分工（W8a）：
// 两个同构装载的白盒 shard 各走一条 seam——estimate==nil（LRU 回退，铁律
// #8 语义冻结）下 enforceBudget 行为与位置序完全一致（逐 probTail）；
// estimate 非 nil（生产 set 路径同源 seam s.sk.estimate）且全冷平局下改走
// 频率比较语义（拒绝 window 尾 candidate、victim 存活）。victim 身份的
// 差异证明回退开关真实存在、位置序语义未漂移、频率比较真实生效。
// 装载形态（15 键，winCap=10）：window = k05..k14（尾 k05）、probation =
// k04..k00（尾 k00）；15 条喂频记录滞留 bpw 缓冲（<64 不刷）→ est≡0 平局。
func TestBudgetLRUSeamPositionalVsFrequency(t *testing.T) {
	load := func(c *Cache[string, string], s *shard[string, string]) {
		for i := range 15 {
			k := fmt.Sprintf("k%02d", i)
			c.totalCost.Add(s.set(k, "v", xxhash.Sum64String(k), 0, 1))
		}
		if s.costSum != 15 {
			t.Fatalf("setup: costSum = %d, want 15", s.costSum)
		}
	}

	// nil seam → 位置序：逐 probTail k00，window 尾 k05 不受触碰。
	c1, s1 := newBudgetShard[string, string](0)
	load(c1, s1)
	s1.enforceBudget(14, nil)
	if _, ok := s1.items[xxhash.Sum64String("k00")]; ok {
		t.Fatal("nil seam (LRU fallback) must evict the positional probTail k00")
	}
	if _, ok := s1.items[xxhash.Sum64String("k05")]; !ok {
		t.Fatal("nil seam must not touch the window tail k05 (positional order frozen)")
	}

	// estimate seam（生产同源，全冷平局）→ 拒绝 window 尾 candidate k05，
	// victim k00 存活（与 maintain 1v1 平局语义一致）。
	c2, s2 := newBudgetShard[string, string](0)
	load(c2, s2)
	s2.enforceBudget(14, s2.sk.estimate)
	if _, ok := s2.items[xxhash.Sum64String("k05")]; ok {
		t.Fatal("estimate seam on an all-cold tie must reject the window-tail candidate k05")
	}
	if _, ok := s2.items[xxhash.Sum64String("k00")]; !ok {
		t.Fatal("estimate seam tie must spare the probation-tail victim k00")
	}

	for _, s := range []*shard[string, string]{s1, s2} {
		if s.costSum != 14 {
			t.Fatalf("costSum = %d, want 14 (exactly one eviction per seam)", s.costSum)
		}
		checkEvictInvariants(t, s.lists)
	}
}

// TestBudgetNilIdxBreakOnEmptyLists 钉住收敛护栏：victim=nilIdx（三段全空）
// 必须立即 break——即使 costSum 仍超预算（白盒强制的不一致状态），也不得
// 死循环或产生任何记账（P2-1 收敛后原"emit 不得被调"断言由零记账断言等价
// 承接：accountRemoval 根本不会被触达）。W8a 裁决 A 后 seam 参数化，本测试
// 走生产同源 estimate seam：winLen==0 → budgetVictim 位置序回退 → nilIdx →
// break，护栏语义与 seam 取值无关。
func TestBudgetNilIdxBreakOnEmptyLists(t *testing.T) {
	c, s := newBudgetShard[string, string](0)
	s.costSum = 5 // 强制不一致：链表全空但 costSum 超预算
	s.enforceBudget(3, s.sk.estimate)
	if s.costSum != 5 {
		t.Fatalf("costSum = %d, want unchanged 5 (no victim, no removal)", s.costSum)
	}
	if got := c.totalCost.Load(); got != 0 {
		t.Fatalf("totalCost = %d, want 0 (nilIdx victim must not trigger accounting)", got)
	}
	if got := c.Stats().Evictions; got != 0 {
		t.Fatalf("evictions = %d, want 0 (nilIdx victim must not count)", got)
	}
}

// TestBudgetZeroDisablesEnforcement 钉住 MaxCost 未设置（budget=0）时 set
// 尾部守卫短路：不执法、零 victim，条目与成本自由增长。
func TestBudgetZeroDisablesEnforcement(t *testing.T) {
	c, s := newBudgetShard[string, string](0)
	for i := range 25 {
		k := fmt.Sprintf("k%02d", i)
		c.totalCost.Add(s.set(k, "v", xxhash.Sum64String(k), 0, 1))
	}
	if len(s.items) != 25 || s.costSum != 25 {
		t.Fatalf("budget=0 must not enforce: %d items / costSum %d, want 25/25",
			len(s.items), s.costSum)
	}
	if got := c.totalCost.Load(); got != 25 {
		t.Fatalf("totalCost = %d, want 25 (zero evictions)", got)
	}
}

// TestBudgetLargeCostConverges 钉住大 cost 收敛（验收：单条 cost=预算 60%
// 连写不抖动；1s 超时护栏防死循环）：每次写入把 costSum 顶超预算即逐出
// 上一条，逐轮收敛；单条 cost 超预算 100% 时先逐旧条目、再逐自身，最终
// 链表全空由条件退出——无死循环。
func TestBudgetLargeCostConverges(t *testing.T) {
	c, s := newBudgetShard[string, string](10)
	done := make(chan struct{})
	go func() {
		defer close(done)
		// 单条 cost=6（预算 60%）：稳态恒为 1 条（6+6=12>10 → 逐旧）。
		for i := range 50 {
			k := fmt.Sprintf("big%02d", i)
			c.totalCost.Add(s.set(k, "v", xxhash.Sum64String(k), 0, 6))
		}
		// 单条 cost=15（超预算）：逐掉旧条目后自身仍超预算 → 逐自身 → 全空。
		c.totalCost.Add(s.set("huge", "v", xxhash.Sum64String("huge"), 0, 15))
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("budget enforcement did not converge within 1s (infinite loop?)")
	}
	if s.costSum != 0 || len(s.items) != 0 {
		t.Fatalf("costSum = %d / items = %d, want 0/0 (over-budget entry evicts down to empty)",
			s.costSum, len(s.items))
	}
	if got := c.totalCost.Load(); got != 0 {
		t.Fatalf("totalCost = %d, want 0", got)
	}
}

// TestBudgetNewAssemblesShardBudget 钉住 New 的 I-4 装配：每分片预算 =
// ceil(maxCost/shards)；MaxCost=0 → budget=0（set 尾部守卫短路，不执法）。
// P2-1 收敛重基线（2026-11-30）：原"onEvict 装配为预存函数值"断言随字段
// 退役移除——记账统一内联经 shard.accountRemoval，零分配纪律由
// BenchmarkSet（0 allocs/op）继续钉住。
func TestBudgetNewAssemblesShardBudget(t *testing.T) {
	cases := []struct {
		maxCost int64
		shards  int
		want    int64
	}{
		{maxCost: 40, shards: 4, want: 10}, // 整除
		{maxCost: 10, shards: 4, want: 3},  // 向上取整：ceil(10/4)=3
		{maxCost: 10, shards: 1, want: 10},
		{maxCost: 1, shards: 16, want: 1}, // 极小预算：每分片 1（宁超配不归零）
		{maxCost: 0, shards: 4, want: 0},  // 未设置：0 = 不执法
	}
	for _, tc := range cases {
		c := New[string, string](Options[string, string]{MaxCost: tc.maxCost, Shards: tc.shards})
		for i, s := range c.shards {
			if s.budget != tc.want {
				t.Fatalf("New(MaxCost=%d, Shards=%d).shards[%d].budget = %d, want %d",
					tc.maxCost, tc.shards, i, s.budget, tc.want)
			}
		}
		c.Close()
	}
}

// TestBudgetShardsEnforceIndependently 钉住 I-4 分片独立执法
// （Shards=4/MaxCost=40 → 每分片预算 10 的白盒等价形态）：单分片灌 20 key
// 被自身预算削到 <=10，其余分片的条目与成本分毫不动；全局 totalCost 恒等于
// 各分片 costSum 之和。
func TestBudgetShardsEnforceIndependently(t *testing.T) {
	c := &Cache[string, string]{}
	c.sketch = newSketch(1024)
	shards := make([]*shard[string, string], 4)
	for i := range shards {
		shards[i] = newShard(c, 0, 1<<10)
		shards[i].budget = 10 // New 装配值 ceil(40/4)=10 由 TestBudgetNewAssemblesShardBudget 钉住
	}
	// shard 1..3 各预置 5 键。
	for i := 1; i < 4; i++ {
		for j := range 5 {
			k := fmt.Sprintf("s%d-k%d", i, j)
			c.totalCost.Add(shards[i].set(k, "v", xxhash.Sum64String(k), 0, 1))
		}
	}
	// shard 0 灌 20 键：自身预算 10 执法。
	for i := range 20 {
		k := fmt.Sprintf("s0-k%02d", i)
		c.totalCost.Add(shards[0].set(k, "v", xxhash.Sum64String(k), 0, 1))
	}
	if len(shards[0].items) > 10 || shards[0].costSum > 10 {
		t.Fatalf("shard 0 = %d items / costSum %d, want <=10/<=10",
			len(shards[0].items), shards[0].costSum)
	}
	for i := 1; i < 4; i++ {
		if len(shards[i].items) != 5 || shards[i].costSum != 5 {
			t.Fatalf("shard %d = %d items / costSum %d, want 5/5 (other shards' enforcement must not interfere)",
				i, len(shards[i].items), shards[i].costSum)
		}
	}
	var sum int64
	for _, s := range shards {
		sum += s.costSum
	}
	if got := c.totalCost.Load(); got != sum {
		t.Fatalf("totalCost = %d, want sum of shard costSums %d", got, sum)
	}
}

// TestBudgetOverwriteDeltaNoDrift 钉住覆盖写（Replaced 分支）与预算执法的
// cost 差额记账一致性：多次覆写后 costSum/totalCost 不漂移；覆写把 costSum
// 顶超预算时触发执法，逐出最冷条目（window 尾）后两层记账仍相等。
func TestBudgetOverwriteDeltaNoDrift(t *testing.T) {
	c, s := newBudgetShard[string, string](10)
	h := xxhash.Sum64String("k")
	c.totalCost.Add(s.set("k", "v1", h, 0, 2))
	c.totalCost.Add(s.set("k", "v2", h, 0, 5)) // delta +3
	c.totalCost.Add(s.set("k", "v3", h, 0, 1)) // delta -4
	if s.costSum != 1 || c.totalCost.Load() != 1 || len(s.items) != 1 {
		t.Fatalf("after overwrites: costSum = %d / totalCost = %d / items = %d, want 1/1/1",
			s.costSum, c.totalCost.Load(), len(s.items))
	}

	// 覆写触发执法：k(cost1)+a(cost4)+b(cost4)=9；覆写 a 为 cost6 → delta+2 →
	// 11 > 10 → 逐 window 尾（最冷的 k）→ costSum=10，两层记账一致。
	ha, hb := xxhash.Sum64String("a"), xxhash.Sum64String("b")
	c.totalCost.Add(s.set("a", "va", ha, 0, 4))
	c.totalCost.Add(s.set("b", "vb", hb, 0, 4))
	c.totalCost.Add(s.set("a", "va2", ha, 0, 6))
	if s.costSum != 10 {
		t.Fatalf("costSum = %d, want 10 (overwrite delta + eviction converged)", s.costSum)
	}
	if got := c.totalCost.Load(); got != s.costSum {
		t.Fatalf("totalCost = %d, want == costSum %d", got, s.costSum)
	}
	if _, ok := s.items[h]; ok {
		t.Fatal("coldest entry k must be budget-evicted after the overwrite")
	}
	if e := s.items[ha]; e.value != "va2" || e.cost != 6 {
		t.Fatalf("overwritten entry = %+v, want value=va2 cost=6", e)
	}
	if _, ok := s.items[hb]; !ok {
		t.Fatal("entry b must survive")
	}
}

// TestBudgetCacheEndToEnd 经公开 API 钉住端到端预算执法。
// 字面验收形态（MaxCost=10/CostFunc=1/Shards=1 写 25 key）：I-2 补裁决后
// maxCost=10 的段容量取 R2-P1-B 余量分配（winCap/probCap/protCap =
// 1/1/8，三段和 == 预算 == 10；旧行为全 0 退化恰 1 条、第 1 轮下限修复后
// 恒 1/1/1 只收敛到 3 条），maintain 准入 + 预算执法把条目收敛到 10——
// 该断言钉住字面验收上界（预算执法的行为细节由上方充足容量的白盒测试钉住；
// 小容量收敛条数由 cache_test.go TestNewSmallMaxCostCapacitySemantics 钉住）。
// CostFunc=5/MaxCost=100 形态下预算执法真实触发：maintain 上限远高于预算
// 允许量，costSum 被削到 <=100。
func TestBudgetCacheEndToEnd(t *testing.T) {
	c := New[string, string](Options[string, string]{MaxCost: 10, Shards: 1})
	defer c.Close()
	for i := range 25 {
		c.Set(fmt.Sprintf("k%02d", i), "v")
	}
	s := c.shards[0]
	if len(s.items) > 10 || s.costSum > 10 {
		t.Fatalf("MaxCost=10: %d items / costSum %d, want <=10/<=10", len(s.items), s.costSum)
	}
	if got := c.totalCost.Load(); got != s.costSum {
		t.Fatalf("MaxCost=10: totalCost = %d, want == costSum %d", got, s.costSum)
	}

	big := New[string, int](Options[string, int]{
		MaxCost:  100,
		Shards:   1,
		CostFunc: func(string, int) int64 { return 5 }, // 单条 cost=5 → 预算仅容 20 条
	})
	defer big.Close()
	for i := range 60 {
		big.Set(fmt.Sprintf("x%02d", i), i)
	}
	bs := big.shards[0]
	if bs.costSum > 100 {
		t.Fatalf("MaxCost=100/cost=5: costSum = %d, want <= 100", bs.costSum)
	}
	if int64(len(bs.items))*5 != bs.costSum {
		t.Fatalf("MaxCost=100/cost=5: %d items with costSum %d, want costSum == items*5",
			len(bs.items), bs.costSum)
	}
	if got := big.totalCost.Load(); got != bs.costSum {
		t.Fatalf("MaxCost=100/cost=5: totalCost = %d, want == costSum %d", got, bs.costSum)
	}
}
