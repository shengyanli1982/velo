package cache

import (
	"fmt"
	"testing"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/stretchr/testify/require"
)

// newTestShard 构造接线完整的白盒 shard：裸 Cache 回指针（totalCost
// 原子可用）+ 真实 sketch（maintain 的 estimate 来源、bpWrapper 的刷新
// 目标）——与生产 New 的注入形态一致。sketch 规格 1024 列；老化由 janitor
// 触发，测试内的批量刷新不会引发老化。
func newTestShard[K comparable, V any](hint int, evictCap uint32) (*Cache[K, V], *shard[K, V]) {
	c := &Cache[K, V]{}
	c.sketch = newSketch(1024)
	return c, newShard[K, V](c, hint, evictCap)
}

// fixedNow 把固定时间戳包装为惰性时钟函数值：仅在命中条目带 TTL 时被调用。
func fixedNow(v int64) func() int64 { return func() int64 { return v } }

func TestNewShardInitializesEmptyItems(t *testing.T) {
	s := newShard[string, string](&Cache[string, string]{}, 16, 0)
	require.NotNil(t, s.items, "items map must be initialized")
	require.Empty(t, s.items, "new shard must start with 0 items")
	require.Zero(t, s.costSum, "new shard must start with costSum 0")
}

// newShard 必须创建淘汰链表（恒非 nil），段容量按 1%/20%/80% 分派，
// 全部哨兵显式初始化为 nilIdx；ttlIdx 保持 nil 切片，按需 append。
// newShard 必须记录 owner 回指针并注入 owner.sketch（全局频率 sketch）。
func TestNewShardInitializesEvictLists(t *testing.T) {
	c := &Cache[string, string]{}
	c.sketch = newSketch(16)
	s := newShard(c, 16, 10000)
	require.NotNil(t, s.lists, "newShard must create evictLists")
	require.Equal(t, uint32(100), s.lists.winCap, "winCap = 1% of 10000")
	require.Equal(t, uint32(2000), s.lists.probCap, "probCap = 20% of 10000")
	require.Equal(t, uint32(8000), s.lists.protCap, "protCap = 80% of 10000")
	const sentinels = "all heads/tails/freeHead must be nilIdx, not the zero value 0"
	require.Equal(t, nilIdx, s.lists.freeHead, sentinels)
	require.Equal(t, nilIdx, s.lists.winHead, sentinels)
	require.Equal(t, nilIdx, s.lists.winTail, sentinels)
	require.Equal(t, nilIdx, s.lists.probHead, sentinels)
	require.Equal(t, nilIdx, s.lists.probTail, sentinels)
	require.Equal(t, nilIdx, s.lists.protHead, sentinels)
	require.Equal(t, nilIdx, s.lists.protTail, sentinels)
	require.Nil(t, s.ttlIdx, "ttlIdx must start as a nil slice")
	require.Same(t, c, s.owner, "newShard must record the owner back-pointer")
	require.NotNil(t, s.sk, "newShard must inject owner.sketch as the shard frequency sketch")
	require.Same(t, c.sketch, s.sk, "shard frequency sketch must be the owner's sketch instance")
}

func TestShardSetGetDelRoundTrip(t *testing.T) {
	_, s := newTestShard[string, string](0, 0)
	h := xxhash.Sum64String("k")

	delta := s.set("k", "v", h, 0, 3, fixedNow(0))
	require.Equal(t, int64(3), delta, "insert delta")

	v, ok := s.get("k", h, fixedNow(0))
	require.True(t, ok, "get must hit")
	require.Equal(t, "v", v)

	cost, ok := s.del("k", h, fixedNow(0))
	require.True(t, ok, "del must hit")
	require.Equal(t, int64(3), cost, "del cost")

	_, ok = s.get("k", h, fixedNow(0))
	require.False(t, ok, "get after del must miss")

	cost, ok = s.del("k", h, fixedNow(0))
	require.False(t, ok, "second del must miss")
	require.Zero(t, cost, "second del cost")
	require.Zero(t, s.costSum, "costSum after full round trip")
}

func TestShardSetOverwriteReturnsCostDelta(t *testing.T) {
	c := &Cache[string, int]{}
	c.sketch = newSketch(16)
	s := newShard(c, 0, 0)
	h := xxhash.Sum64String("k")

	s.set("k", 1, h, 0, 5, fixedNow(0))
	idx1 := s.items[h].idx
	delta := s.set("k", 2, h, 7, 3, fixedNow(0)) // 覆写：value、expireAt 与 cost 均更新
	require.Equal(t, int64(-2), delta, "overwrite delta")
	require.Equal(t, int64(3), s.costSum)
	e := s.items[h]
	require.Equal(t, "k", e.key, "overwritten entry key")
	require.Equal(t, 2, e.value, "overwritten entry value")
	require.Equal(t, int64(7), e.expireAt, "overwritten entry expireAt")
	require.Equal(t, int64(3), e.cost, "overwritten entry cost")
	// 覆写复用同一节点（idx 保持不变），新 expireAt>0 追加 ttlIdx（陈旧/重复下标容忍）。
	require.Equal(t, idx1, e.idx, "overwrite must reuse the same node idx")
	require.Equal(t, []uint32{idx1}, s.ttlIdx, "expireAt > 0 must append")
}

func TestShardCollisionSemantics(t *testing.T) {
	_, s := newTestShard[string, string](0, 0)
	h := uint64(1234) // 模拟 64 位碰撞：两个键共用一个哈希

	s.set("a", "va", h, 0, 2, fixedNow(0))
	// 对碰撞哈希执行 Set 会覆盖占用者。
	delta := s.set("b", "vb", h, 0, 5, fixedNow(0))
	require.Equal(t, int64(3), delta, "collision delta (5 - 2)")
	require.Equal(t, int64(5), s.costSum)
	// 被顶替的键必须未命中，新键必须命中。
	_, ok := s.get("a", h, fixedNow(0))
	require.False(t, ok, "displaced key must miss after collision overwrite")
	vb, ok := s.get("b", h, fixedNow(0))
	require.True(t, ok, "new key must hit after collision overwrite")
	require.Equal(t, "vb", vb)
	// 对被顶替键执行 Delete 不得触碰该槽位。
	costA, ok := s.del("a", h, fixedNow(0))
	require.False(t, ok, "del on the displaced key must miss")
	require.Zero(t, costA, "del(a) cost")
	costB, ok := s.del("b", h, fixedNow(0))
	require.True(t, ok, "del(b) must hit")
	require.Equal(t, int64(5), costB, "del(b) cost")
	require.Empty(t, s.items, "after del")
	require.Zero(t, s.costSum, "after del")
}

func TestShardGetMissingHashMisses(t *testing.T) {
	_, s := newTestShard[string, string](0, 0)
	_, ok := s.get("ghost", xxhash.Sum64String("ghost"), fixedNow(0))
	require.False(t, ok, "get on empty shard must miss")
}

// set 新 key 经 insertEntry 分配节点插入 window 头（entry.idx 有效、
// 节点携带 keyHash）；覆写复用同一节点并重插 window 头；新 expireAt>0
// 追加 ttlIdx。
func TestShardSetWiresWindowInsertAndOverwriteReuse(t *testing.T) {
	_, s := newTestShard[string, string](0, 1<<10) // winCap=10，容纳多次写入
	h := xxhash.Sum64String("k")

	s.set("k", "v1", h, 0, 1, fixedNow(0))
	e := s.items[h]
	require.NotEqual(t, nilIdx, e.idx, "wired set must insertEntry (valid slab index)")
	require.Less(t, e.idx, uint32(len(s.lists.slab)), "entry.idx must be a valid slab index")
	n := s.lists.slab[e.idx]
	require.Equal(t, h, n.keyHash, "slab node keyHash")
	require.Equal(t, segWindow, n.segment, "slab node segment")
	require.Equal(t, e.idx, s.lists.winHead, "winHead must be the new entry's idx")

	// 另插一个 key 抢占 window 头，再覆写原 key：节点必须复用且回到头部。
	idx1 := e.idx
	h2 := xxhash.Sum64String("other")
	s.set("other", "o", h2, 0, 1, fixedNow(0))
	require.NotEqual(t, idx1, s.lists.winHead, "sanity: the second key must take over the window head")
	s.set("k", "v2", h, 5, 1, fixedNow(0)) // 覆写并带上 TTL
	require.Equal(t, idx1, s.items[h].idx, "overwrite must reuse the node idx")
	require.Equal(t, idx1, s.lists.winHead, "winHead must be re-inserted after overwrite")
	require.Equal(t, []uint32{idx1}, s.ttlIdx, "overwrite with expireAt>0 must append")
}

// get 命中必须经 bpWrapper 记录频率（攒满 64 批量重放全局 sketch）并经
// touchNode 维护 LRU/SLRU 位置。set 新 key 插入喂频占据 record #1，
// 本测试以 62 次命中推进到缓冲 63、第 63 次命中触发第 64 条冲刷。
func TestShardGetWiresFrequencyRecording(t *testing.T) {
	c, s := newTestShard[string, string](0, 1<<10)
	h := xxhash.Sum64String("hot")
	s.set("hot", "v", h, 0, 1, fixedNow(0)) // 新 key 插入喂频：record #1
	require.Equal(t, uint8(1), s.bpw.n, "insert feed occupies record #1")
	idx := s.items[h].idx

	// 前 62 次命中（record #2..#63）：只进 per-shard 缓冲，全局 sketch 零触碰。
	for i := 0; i < bpEntries-2; i++ {
		_, ok := s.get("hot", h, fixedNow(0))
		require.True(t, ok, "get #%d must hit", i)
	}
	require.Equal(t, uint8(bpEntries-1), s.bpw.n, "record must buffer each hit")
	require.Zero(t, c.sketch.estimate(h), "sketch untouched before flush")

	// 第 64 条记录（第 63 次命中）：批量冲刷 → doorkeeper 置位 + CMS 计数至饱和。
	_, ok := s.get("hot", h, fixedNow(0))
	require.True(t, ok, "63rd get must hit")
	require.Zero(t, s.bpw.n, "flushed after a full batch")
	require.Equal(t, uint8(counterMax), c.sketch.estimate(h), "estimate saturated after flush")
	// touchNode：window 节点命中后重插头部（LRU 序维护）。
	require.Equal(t, idx, s.lists.winHead, "window node must stay at head after hits")
	require.Equal(t, segWindow, s.lists.slab[idx].segment, "window node segment after hits")
}

// set 新 key 插入必须经 bpWrapper 记录频率——对齐业界准入观察口径（Caffeine/
// Ristretto/otter 均在写入/准入时 increment sketch），解候选频率自举死锁：
// 新候选在 window 短暂停留期内几乎拿不到命中（estimate≈0），main 满后 1v1
// 平局即拒 → main 化石化。覆写既有 key 非准入事件，不喂频。白盒断言三段：
//   - 新 key Set 后缓冲计数 +1，冲刷前全局 sketch 零触碰；
//   - 覆写不喂频（缓冲满 63 时覆写不得触发第 64 条记录冲刷）；
//   - 攒满 64 批量重放：doorkeeper 置位 + CMS 计数至饱和。
func TestShardSetWiresFrequencyRecording(t *testing.T) {
	c, s := newTestShard[string, string](0, 1<<14) // winCap=163：Set/del 交替不触发准入
	h := xxhash.Sum64String("hot")

	// 前 62 轮「新 key 插入 + del」：每次 Set 都是新 key（del 已移除条目）
	// → record #i 进缓冲；del 路径不喂频。
	for i := range bpEntries - 2 {
		s.set("hot", "v", h, 0, 1, fixedNow(0))
		require.Equal(t, uint8(i+1), s.bpw.n,
			"insert must feed frequency (new-key set #%d)", i+1)
		_, ok := s.del("hot", h, fixedNow(0))
		require.True(t, ok, "del #%d must succeed", i)
	}
	require.Zero(t, c.sketch.estimate(h), "sketch untouched before flush")

	// 第 63 条新 key 插入（不 del，留下条目供覆写阶段）：缓冲推进到 63。
	s.set("hot", "v-insert", h, 0, 1, fixedNow(0))
	require.Equal(t, uint8(bpEntries-1), s.bpw.n, "buffer after the 63rd new-key insert")

	// 覆写非准入事件：缓冲已满 63，覆写若误喂频将立即触发第 64 条记录
	// 冲刷归零——断言必须响亮失败。
	s.set("hot", "v-overwrite", h, 0, 1, fixedNow(0))
	require.Equal(t, uint8(bpEntries-1), s.bpw.n, "overwrite must not feed")
	_, ok := s.del("hot", h, fixedNow(0))
	require.True(t, ok, "del after overwrite must succeed")

	// 第 64 条新 key 插入记录：批量冲刷 → h 被重放 64 次（首见置
	// doorkeeper，其余 63 次进 CMS → 4 行计数饱和于 counterMax）。
	s.set("hot", "v-final", h, 0, 1, fixedNow(0))
	require.Zero(t, s.bpw.n, "flushed after a full batch")
	require.Equal(t, uint8(counterMax), c.sketch.estimate(h), "estimate saturated after flush")
}

// get 命中已过期条目触发惰性删除——removeAt 删条目+释放节点，costSum 与
// 全局 totalCost 同步扣减，返回 (零值,false)。removeAt 不维护 ttlIdx——
// 陈旧下标保留待 janitor 压实。
func TestShardGetLazyExpiry(t *testing.T) {
	c, s := newTestShard[string, string](0, 1<<10)
	h := xxhash.Sum64String("k")
	s.set("k", "v", h, 100, 3, fixedNow(0)) // expireAt=100（绝对 UnixNano 语义）
	c.totalCost.Store(3)                    // 模拟调用方（Cache.SetWithTTL）已同步的增量
	idx := s.items[h].idx

	// now < expireAt：正常命中，不删除。
	v, ok := s.get("k", h, fixedNow(99))
	require.True(t, ok, "get before expiry must hit")
	require.Equal(t, "v", v)
	// now == expireAt：过期（判定为 now >= expireAt）。
	v, ok = s.get("k", h, fixedNow(100))
	require.False(t, ok, "get at expiry must miss")
	require.Empty(t, v, `get at expiry must return ""`)
	require.NotContains(t, s.items, h, "expired entry must be deleted from items")
	n := s.lists.slab[idx]
	require.Equal(t, segReleased, n.segment, "expired node must carry the segReleased death mark")
	require.Zero(t, n.keyHash, "expired node identity must be cleared")
	require.Zero(t, s.costSum)
	require.Zero(t, c.totalCost.Load(), "lazy expiry must decrement via owner")
	require.Len(t, s.ttlIdx, 1, "removeAt must NOT maintain ttlIdx — stale contract")
	// 二次 Get：条目已删 → 普通未命中，不得重复扣减。
	_, ok = s.get("k", h, fixedNow(200))
	require.False(t, ok, "second get must miss")
	require.Zero(t, c.totalCost.Load(), "no double decrement after second miss")
}

// window 超容触发 maintain（estimate = s.sk.estimate）。main 未满直接准入、
// main 满做 1v1——set 新 key 插入亦喂频，但每 key 恰只有 1 次插入观察
// （前 64 条记录批量冲刷仅置 doorkeeper 位、CMS 计数仍 0）→ estimate 恒 0
// → main 满后平局（0:0）拒绝候选（emit candidate）——emit 内 removeAt
// 删除条目并经 owner 扣减全局 totalCost。若 estimate 被误接为 nil（LRU 模式），
// 填充期 probation 会按 probCap 提前回压淘汰、候选也不会被拒绝——以此钉住 sketch 接线。
func TestShardSetMaintainEmitsAndSyncsOwnerTotalCost(t *testing.T) {
	c, s := newTestShard[string, string](0, 100) // winCap=1, probCap=20, protCap=80（main 满=100）
	ha := xxhash.Sum64String("ka")
	hb := xxhash.Sum64String("kb")
	hc := xxhash.Sum64String("kc")

	// 模拟调用方逐次同步 delta（Cache.SetWithTTL 的职责）。
	// 填充 99 键：main=98（fill-0..fill-97）、window=[fill-98]。
	for i := range 99 {
		k := fmt.Sprintf("fill-%d", i)
		c.totalCost.Add(s.set(k, "v", xxhash.Sum64String(k), 0, 1, fixedNow(0)))
	}
	c.totalCost.Add(s.set("ka", "1", ha, 0, 1, fixedNow(0))) // 候选 fill-98：main 未满（98<100）→ 直接准入；window=[ka]
	c.totalCost.Add(s.set("kb", "2", hb, 0, 1, fixedNow(0))) // 候选 ka：main 未满（99<100）→ 直接准入；main=100 满；window=[kb]
	idxB := s.items[hb].idx
	c.totalCost.Add(s.set("kc", "3", hc, 0, 1, fixedNow(0))) // 候选 kb vs victim fill-0：main 满 → 1v1 平局 → 拒绝并 emit kb

	require.NotContains(t, s.items, hb,
		"kb must be emitted (frequency tie rejects the candidate) and deleted from items")
	n := s.lists.slab[idxB]
	require.Equal(t, segReleased, n.segment, "emitted node must carry the segReleased death mark")
	require.Zero(t, n.keyHash, "emitted node identity must be cleared")
	require.Contains(t, s.items, ha, "ka must survive in probation (main-not-full direct admission)")
	require.Contains(t, s.items, hc, "kc must survive in window")
	require.Equal(t, segProbation, s.lists.slab[s.items[ha].idx].segment, "ka segment")
	require.Equal(t, segWindow, s.lists.slab[s.items[hc].idx].segment, "kc segment")
	// 99 fill + ka/kb/kc = 102 键，emit kb（cost 1）→ 101。
	require.Equal(t, int64(101), s.costSum, "emitted entry decremented")
	require.Equal(t, s.costSum, c.totalCost.Load(), "emit must decrement via s.owner")
	// main 填满至名义容量。
	mainLen, mainCap := s.lists.probLen+s.lists.protLen, s.lists.probCap+s.lists.protCap
	require.Equal(t, mainCap, mainLen, "main members must fill to nominal capacity")
}

// del 除删除 items/扣减 costSum 外，必须释放 slab 节点（死亡标记+身份清零+
// 入 free-list）；再次 Set 经 alloc 的 LIFO free-list 复用同一槽位。
func TestShardDelReleasesNode(t *testing.T) {
	_, s := newTestShard[string, string](0, 1<<10)
	h := xxhash.Sum64String("k")
	s.set("k", "v", h, 0, 2, fixedNow(0))
	idx := s.items[h].idx

	cost, ok := s.del("k", h, fixedNow(0))
	require.True(t, ok, "del must hit")
	require.Equal(t, int64(2), cost, "del cost")
	n := s.lists.slab[idx]
	require.Equal(t, segReleased, n.segment, "deleted node must carry the segReleased death mark")
	require.Zero(t, n.keyHash, "deleted node identity must be cleared")
	require.Equal(t, idx, s.lists.freeHead, "freeHead must be the released idx")
	// free-list LIFO 复用：重新 Set 必须拿回同一槽位。
	s.set("k", "v2", h, 0, 1, fixedNow(0))
	require.Equal(t, idx, s.items[h].idx, "re-set must recycle the same idx")
}

// ===================== maxCost 预算淘汰接线 =====================

// newBudgetShard 构造接线了预算执法的白盒 shard：淘汰容量充足（1<<10 →
// winCap=10/probCap=200/protCap=800），避免小容量形态先于预算收敛条目从而
// 掩盖预算行为。budget 与生产 New 的装配形态一致（enforceBudget 记账内联
// 经 shard.accountRemoval，零新增分配）。
func newBudgetShard[K comparable, V any](budget int64) (*Cache[K, V], *shard[K, V]) {
	c, s := newTestShard[K, V](0, 1<<10)
	s.budget = budget
	return c, s
}

// TestBudgetEnforcedOnSetSingleShard 钉住核心验收（MaxCost=10/CostFunc=1/
// Shards=1 的白盒等价形态）：连续写 25 个 cost=1 的 key 后 len(items)<=10、
// costSum<=10、全局 totalCost 与 costSum 实时一致。
//
// estimate 模式 victim 顺序变化：set 路径的 enforceBudget 走 budgetVictim
// 频率比较——sketch 全冷（est≡0）→ 每轮平局拒绝 window 尾 candidate。
// k00 在第 11 次 set 时经 maintain 窗口溢出已准入 probation（成为常驻 victim
// 位但受平局保护），其后每次 set 逐 window 尾次新键：最终存活 = k00 + 最后
// 写入的 k16..k24。
func TestBudgetEnforcedOnSetSingleShard(t *testing.T) {
	c, s := newBudgetShard[string, string](10)
	for i := range 25 {
		k := fmt.Sprintf("k%02d", i)
		c.totalCost.Add(s.set(k, "v", xxhash.Sum64String(k), 0, 1, fixedNow(0)))
	}
	require.LessOrEqual(t, len(s.items), 10, "len(items) must respect MaxCost")
	require.LessOrEqual(t, s.costSum, int64(10), "costSum must respect MaxCost")
	require.Equal(t, s.costSum, c.totalCost.Load(), "totalCost must track costSum in real time")
	// cost=1 ⇒ 条数 == costSum；冷启动平局语义：k00（probation 常驻 victim 位）
	// + k16..k24（window 近期键）存活，k01..k15 被逐。
	require.Equal(t, s.costSum, int64(len(s.items)), "cost=1 per entry: len(items) == costSum")
	for i := range 25 {
		k := fmt.Sprintf("k%02d", i)
		_, ok := s.items[xxhash.Sum64String(k)]
		survives := i == 0 || i >= 16
		if survives {
			require.True(t, ok,
				"key %s must survive (tie-reject: probation victim k00 + window residents k16..k24)", k)
			continue
		}
		require.False(t, ok,
			"stale key %s must be budget-evicted (tie rejects the window-tail candidate)", k)
	}
}

// TestBudgetVictimOrder 钉住 enforceBudget 在 LRU 回退 seam（estimate=nil）
// 下的预算位置序：probation 尾 → protected 尾 → window 尾，段内自 LRU 冷端
// 向热端。estimate 模式下 victim 选择改为频率比较，本测试显式传 nil 走冻结的
// 位置序回退开关——原断言序列不变。
func TestBudgetVictimOrder(t *testing.T) {
	c, s := newBudgetShard[string, string](0) // budget 字段不参与：本测试直接调 enforceBudget
	// 写 15 键（winCap=10）：k00..k04 溢出进 probation（prob 头→尾 = k04..k00）。
	for i := range 15 {
		k := fmt.Sprintf("k%02d", i)
		c.totalCost.Add(s.set(k, "v", xxhash.Sum64String(k), 0, 1, fixedNow(0)))
	}
	// get 晋升 k00/k01 进 protected（prot 头→尾 = k01,k00）；probation 余 k04..k02。
	for _, k := range []string{"k00", "k01"} {
		_, ok := s.get(k, xxhash.Sum64String(k), fixedNow(0))
		require.True(t, ok, "setup: get(%s) must hit", k)
	}
	require.Equal(t, int64(15), s.costSum, "setup")

	// enforceBudget 记账内联经 accountRemoval，顺序观测改为白盒 items 差分：
	// 预算逐档降 1，每档恰逐出一条，前后对照即得 victim 序列。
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
				require.Empty(t, got,
					"budget %d evicted more than one entry (%s and %s), want exactly one per step",
					st.budget, got, k)
				got = k
			}
		}
		require.Equal(t, st.want, got,
			"budget %d victim (order: probTail → protTail → winTail)", st.budget)
		delete(alive, got)
		require.Equal(t, st.budget, s.costSum, "costSum after the budget step")
	}
	require.Equal(t, int64(9), s.costSum, "final costSum")
	require.Len(t, s.items, 9, "final items")
	for i := 6; i < 15; i++ { // window 余 k06..k14
		k := fmt.Sprintf("k%02d", i)
		require.Contains(t, s.items, xxhash.Sum64String(k), "window key %s must survive", k)
	}
}

// TestBudgetLRUSeamPositionalVsFrequency 钉住 seam 分工：两个同构装载的白盒
// shard 各走一条 seam——estimate==nil（LRU 回退）下 enforceBudget 行为与
// 位置序完全一致（逐 probTail）；estimate 非 nil 且全冷平局下改走频率比较
// 语义（拒绝 window 尾 candidate、victim 存活）。victim 身份的差异证明回退
// 开关真实存在、位置序语义未漂移、频率比较真实生效。
// 装载形态（15 键，winCap=10）：window = k05..k14（尾 k05）、probation =
// k04..k00（尾 k00）；15 条喂频记录滞留 bpw 缓冲（<64 不刷）→ est≡0 平局。
func TestBudgetLRUSeamPositionalVsFrequency(t *testing.T) {
	load := func(c *Cache[string, string], s *shard[string, string]) {
		for i := range 15 {
			k := fmt.Sprintf("k%02d", i)
			c.totalCost.Add(s.set(k, "v", xxhash.Sum64String(k), 0, 1, fixedNow(0)))
		}
		require.Equal(t, int64(15), s.costSum, "setup")
	}

	// nil seam → 位置序：逐 probTail k00，window 尾 k05 不受触碰。
	c1, s1 := newBudgetShard[string, string](0)
	load(c1, s1)
	s1.enforceBudget(14, nil)
	require.NotContains(t, s1.items, xxhash.Sum64String("k00"),
		"nil seam (LRU fallback) must evict the positional probTail k00")
	require.Contains(t, s1.items, xxhash.Sum64String("k05"),
		"nil seam must not touch the window tail k05 (positional order frozen)")

	// estimate seam（生产同源，全冷平局）→ 拒绝 window 尾 candidate k05，
	// victim k00 存活（与 maintain 1v1 平局语义一致）。
	c2, s2 := newBudgetShard[string, string](0)
	load(c2, s2)
	s2.enforceBudget(14, s2.sk.estimate)
	require.NotContains(t, s2.items, xxhash.Sum64String("k05"),
		"estimate seam on an all-cold tie must reject the window-tail candidate k05")
	require.Contains(t, s2.items, xxhash.Sum64String("k00"),
		"estimate seam tie must spare the probation-tail victim k00")

	for _, s := range []*shard[string, string]{s1, s2} {
		require.Equal(t, int64(14), s.costSum, "exactly one eviction per seam")
		checkEvictInvariants(t, s.lists)
	}
}

// TestBudgetNilIdxBreakOnEmptyLists 钉住收敛护栏：victim=nilIdx（三段全空）
// 必须立即 break——即使 costSum 仍超预算（白盒强制的不一致状态），也不得
// 死循环或产生任何记账。seam 参数化后本测试走生产同源 estimate seam：
// winLen==0 → budgetVictim 位置序回退 → nilIdx → break，护栏语义与 seam 取值无关。
func TestBudgetNilIdxBreakOnEmptyLists(t *testing.T) {
	c, s := newBudgetShard[string, string](0)
	s.costSum = 5 // 强制不一致：链表全空但 costSum 超预算
	s.enforceBudget(3, s.sk.estimate)
	require.Equal(t, int64(5), s.costSum, "no victim, no removal")
	require.Zero(t, c.totalCost.Load(), "nilIdx victim must not trigger accounting")
	require.Zero(t, c.Stats().Evictions, "nilIdx victim must not count")
}

// TestBudgetZeroDisablesEnforcement 钉住 MaxCost 未设置（budget=0）时 set
// 尾部守卫短路：不执法、零 victim，条目与成本自由增长。
func TestBudgetZeroDisablesEnforcement(t *testing.T) {
	c, s := newBudgetShard[string, string](0)
	for i := range 25 {
		k := fmt.Sprintf("k%02d", i)
		c.totalCost.Add(s.set(k, "v", xxhash.Sum64String(k), 0, 1, fixedNow(0)))
	}
	require.Len(t, s.items, 25, "budget=0 must not enforce")
	require.Equal(t, int64(25), s.costSum, "budget=0 must not enforce")
	require.Equal(t, int64(25), c.totalCost.Load(), "zero evictions")
}

// TestBudgetLargeCostConverges 钉住大 cost 收敛（单条 cost=预算 60% 连写不抖动；
// 1s 超时护栏防死循环）：每次写入把 costSum 顶超预算即逐出上一条，逐轮收敛；
// 单条 cost 超预算 100% 时先逐旧条目、再逐自身，最终链表全空由条件退出——无死循环。
func TestBudgetLargeCostConverges(t *testing.T) {
	c, s := newBudgetShard[string, string](10)
	done := make(chan struct{})
	go func() {
		defer close(done)
		// 单条 cost=6（预算 60%）：稳态恒为 1 条（6+6=12>10 → 逐旧）。
		for i := range 50 {
			k := fmt.Sprintf("big%02d", i)
			c.totalCost.Add(s.set(k, "v", xxhash.Sum64String(k), 0, 6, fixedNow(0)))
		}
		// 单条 cost=15（超预算）：逐掉旧条目后自身仍超预算 → 逐自身 → 全空。
		c.totalCost.Add(s.set("huge", "v", xxhash.Sum64String("huge"), 0, 15, fixedNow(0)))
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		require.FailNow(t, "budget enforcement did not converge within 1s (infinite loop?)")
	}
	require.Zero(t, s.costSum, "over-budget entry evicts down to empty")
	require.Empty(t, s.items, "over-budget entry evicts down to empty")
	require.Zero(t, c.totalCost.Load(), "totalCost after convergence")
}

// TestBudgetNewAssemblesShardBudget 钉住 New 的装配：每分片预算 =
// ceil(maxCost/shards)；MaxCost=0 → budget=0（set 尾部守卫短路，不执法）。
// 记账统一内联经 shard.accountRemoval，零分配纪律由 BenchmarkSet（0 allocs/op）钉住。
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
			require.Equal(t, tc.want, s.budget,
				"New(MaxCost=%d, Shards=%d).shards[%d].budget", tc.maxCost, tc.shards, i)
		}
		c.Close()
	}
}

// TestBudgetShardsEnforceIndependently 钉住分片独立执法（Shards=4/MaxCost=40 →
// 每分片预算 10 的白盒等价形态）：单分片灌 20 key 被自身预算削到 <=10，
// 其余分片的条目与成本分毫不动；全局 totalCost 恒等于各分片 costSum 之和。
func TestBudgetShardsEnforceIndependently(t *testing.T) {
	c := &Cache[string, string]{}
	c.sketch = newSketch(1024)
	shards := make([]*shard[string, string], 4)
	for i := range shards {
		shards[i] = newShard(c, 0, 1<<10)
		shards[i].budget = 10 // 装配值 ceil(40/4)=10 由 TestBudgetNewAssemblesShardBudget 钉住
	}
	// shard 1..3 各预置 5 键。
	for i := 1; i < 4; i++ {
		for j := range 5 {
			k := fmt.Sprintf("s%d-k%d", i, j)
			c.totalCost.Add(shards[i].set(k, "v", xxhash.Sum64String(k), 0, 1, fixedNow(0)))
		}
	}
	// shard 0 灌 20 键：自身预算 10 执法。
	for i := range 20 {
		k := fmt.Sprintf("s0-k%02d", i)
		c.totalCost.Add(shards[0].set(k, "v", xxhash.Sum64String(k), 0, 1, fixedNow(0)))
	}
	require.LessOrEqual(t, len(shards[0].items), 10, "shard 0 items must respect its own budget")
	require.LessOrEqual(t, shards[0].costSum, int64(10), "shard 0 costSum must respect its own budget")
	for i := 1; i < 4; i++ {
		require.Len(t, shards[i].items, 5,
			"shard %d: other shards' enforcement must not interfere", i)
		require.Equal(t, int64(5), shards[i].costSum,
			"shard %d: other shards' enforcement must not interfere", i)
	}
	var sum int64
	for _, s := range shards {
		sum += s.costSum
	}
	require.Equal(t, sum, c.totalCost.Load(), "totalCost must equal the sum of shard costSums")
}

// TestBudgetOverwriteDeltaNoDrift 钉住覆盖写与预算执法的 cost 差额记账一致性：
// 多次覆写后 costSum/totalCost 不漂移；覆写把 costSum 顶超预算时触发执法，
// 逐出最冷条目（window 尾）后两层记账仍相等。
func TestBudgetOverwriteDeltaNoDrift(t *testing.T) {
	c, s := newBudgetShard[string, string](10)
	h := xxhash.Sum64String("k")
	c.totalCost.Add(s.set("k", "v1", h, 0, 2, fixedNow(0)))
	c.totalCost.Add(s.set("k", "v2", h, 0, 5, fixedNow(0))) // delta +3
	c.totalCost.Add(s.set("k", "v3", h, 0, 1, fixedNow(0))) // delta -4
	require.Equal(t, int64(1), s.costSum, "after overwrites")
	require.Equal(t, int64(1), c.totalCost.Load(), "after overwrites")
	require.Len(t, s.items, 1, "after overwrites")

	// 覆写触发执法：k(cost1)+a(cost4)+b(cost4)=9；覆写 a 为 cost6 → delta+2 →
	// 11 > 10 → 逐 window 尾（最冷的 k）→ costSum=10，两层记账一致。
	ha, hb := xxhash.Sum64String("a"), xxhash.Sum64String("b")
	c.totalCost.Add(s.set("a", "va", ha, 0, 4, fixedNow(0)))
	c.totalCost.Add(s.set("b", "vb", hb, 0, 4, fixedNow(0)))
	c.totalCost.Add(s.set("a", "va2", ha, 0, 6, fixedNow(0)))
	require.Equal(t, int64(10), s.costSum, "overwrite delta + eviction converged")
	require.Equal(t, s.costSum, c.totalCost.Load(), "two-tier accounting must stay equal")
	require.NotContains(t, s.items, h, "coldest entry k must be budget-evicted after the overwrite")
	e := s.items[ha]
	require.Equal(t, "va2", e.value, "overwritten entry value")
	require.Equal(t, int64(6), e.cost, "overwritten entry cost")
	require.Contains(t, s.items, hb, "entry b must survive")
}

// TestBudgetCacheEndToEnd 经公开 API 钉住端到端预算执法。
// MaxCost=10 的段容量取余量分配（三段和 == 预算 == 10），maintain 准入 +
// 预算执法把条目收敛到 10。CostFunc=5/MaxCost=100 形态下预算执法真实触发：
// costSum 被削到 <=100。
func TestBudgetCacheEndToEnd(t *testing.T) {
	c := New[string, string](Options[string, string]{MaxCost: 10, Shards: 1})
	defer c.Close()
	for i := range 25 {
		c.Set(fmt.Sprintf("k%02d", i), "v")
	}
	s := c.shards[0]
	require.LessOrEqual(t, len(s.items), 10, "MaxCost=10 items")
	require.LessOrEqual(t, s.costSum, int64(10), "MaxCost=10 costSum")
	require.Equal(t, s.costSum, c.totalCost.Load(), "MaxCost=10: totalCost must equal costSum")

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
	require.LessOrEqual(t, bs.costSum, int64(100), "MaxCost=100/cost=5")
	require.Equal(t, int64(len(bs.items))*5, bs.costSum, "MaxCost=100/cost=5: costSum == items*5")
	require.Equal(t, bs.costSum, big.totalCost.Load(), "MaxCost=100/cost=5: totalCost must equal costSum")
}
