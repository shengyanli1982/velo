// Peek/ContainsKey quiet 读契约测试。白盒断言（sketch estimate、bpw
// 缓冲计数、SLRU 段归属/端点/节点链接）沿用仓库先例（cache_test.go、
// shard_test.go）；假时钟在 janitor.shutdown 建立 happens-before 后注入
// （禁止真实 sleep 驱动 TTL 断言）。

package cache

import (
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// 无副作用——预热后连续 Peek/ContainsKey 命中 N 次，Stats.Hits/Misses
// 不变、sketch estimate 不变（白盒）、bpw 频率缓冲计数不变（白盒）、
// SLRU 段归属与位置不变（白盒：节点 segment/prev/next + 六段端点）。
// 前置对照组证明检测器有牙齿（普通 Get 确实在三类观测点留下痕迹），
// 防空转假绿。
func TestPeekContainsKeyNoSideEffects(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1, MaxCost: 300})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now
	s := c.shards[0]

	// 装配自检：budget=300 → winCap=3。
	require.Equal(t, int64(300), s.budget, "segment layout precondition")
	require.Equal(t, uint32(3), s.lists.winCap, "segment layout precondition")

	keys := []string{"k0", "k1", "k2", "k3", "k4", "k5"}
	for _, k := range keys {
		c.Set(k, "v-"+k)
	}
	// winCap=3：window 溢出经 maintain 直接准入 probation（main 远未满，
	// 无淘汰）。装配自检：k0 在 probation、k5 在 window。
	require.Equal(t, segProbation, s.lists.slab[s.items[c.hashFn("k0")].idx].segment, "setup: k0 segment")
	require.Equal(t, segWindow, s.lists.slab[s.items[c.hashFn("k5")].idx].segment, "setup: k5 segment")

	// 对照组（防空转假绿）：普通 Get 必须留下三类可观测读副作用——
	// Hits+1、bpw 缓冲 +1、k1 由 probation 晋升 protected。任一不成立
	// 则下方 quiet 断言全部是盲检测。
	h1 := c.hashFn("k1")
	hitsBefore := c.Stats().Hits
	bpwBefore := s.bpw.n
	controlV, controlOK := c.Get("k1")
	require.True(t, controlOK, "control Get(k1) must hit")
	require.Equal(t, "v-k1", controlV, "control Get(k1) value")
	require.Equal(t, hitsBefore+1, c.Stats().Hits, "control: detector must see Get side effects")
	require.Equal(t, bpwBefore+1, s.bpw.n, "control: Get must feed the frequency buffer")
	require.Equal(t, segProtected, s.lists.slab[s.items[h1].idx].segment, "control: promotion must be observable")

	// 预热 sketch 频率（白盒直写，先例 cache_test.go）：estimate>0 使
	// 「estimate 不变」断言非平凡。
	h0 := c.hashFn("k0")
	for range 5 {
		c.sketch.increment(h0)
	}
	require.NotZero(t, c.sketch.estimate(h0), "setup: preheated k0 must have sketch estimate > 0")

	// 全量快照：Stats、逐键 sketch estimate、bpw.n、逐节点
	// segment/prev/next、六段端点。
	type nodeState struct {
		segment uint8
		prev    uint32
		next    uint32
	}
	snapshot := func() (Stats, map[string]uint8, uint8, map[string]nodeState, [6]uint32) {
		est := make(map[string]uint8, len(keys))
		nodes := make(map[string]nodeState, len(keys))
		for _, k := range keys {
			h := c.hashFn(k)
			est[k] = c.sketch.estimate(h)
			n := s.lists.slab[s.items[h].idx]
			nodes[k] = nodeState{segment: n.segment, prev: n.prev, next: n.next}
		}
		ends := [6]uint32{
			s.lists.winHead, s.lists.winTail,
			s.lists.probHead, s.lists.probTail,
			s.lists.protHead, s.lists.protTail,
		}
		return c.Stats(), est, s.bpw.n, nodes, ends
	}

	statsA, estA, bpwA, nodesA, endsA := snapshot()

	// quiet 循环：10 轮 × 全键 Peek+ContainsKey（值必须正确），并混入
	// absent 未命中（quiet 亦不计 Misses）。
	for round := range 10 {
		for _, k := range keys {
			v, ok := c.Peek(k)
			require.True(t, ok, "round %d: Peek(%q) must hit with original value", round, k)
			require.Equal(t, "v-"+k, v, "round %d: Peek(%q) original value", round, k)
			require.True(t, c.ContainsKey(k), "round %d: ContainsKey(%q) must report true", round, k)
		}
		_, absentOK := c.Peek("absent")
		require.False(t, absentOK, "Peek(absent) must miss")
		require.False(t, c.ContainsKey("absent"), "ContainsKey(absent) must return false")
	}

	statsB, estB, bpwB, nodesB, endsB := snapshot()
	require.Equal(t, statsA.Hits, statsB.Hits, "quiet reads moved Hits: %+v -> %+v", statsA, statsB)
	require.Equal(t, statsA.Misses, statsB.Misses, "quiet reads moved Misses: %+v -> %+v", statsA, statsB)
	require.Equal(t, bpwA, bpwB, "quiet must not feed the frequency buffer")
	for _, k := range keys {
		require.Equal(t, estA[k], estB[k], "quiet must not touch sketch estimate(%q)", k)
		require.Equal(t, nodesA[k], nodesB[k], "segment/position must not move for node(%q)", k)
	}
	require.Equal(t, endsA, endsB, "segment ends moved by quiet reads")
}

// 惰性过期——到期条目经 Peek 返回 (零值,false)，Expired 计数 +1、
// totalCost 扣减、OnRemoved(Expired) 投递一次；ContainsKey 同契约。
// 读口径全免（Hits/Misses 恒 0）；已移除后的二次 Peek 是纯未命中，
// 不重复记账。过期回收照常、读副作用豁免。
func TestPeekContainsKeyLazyExpirationReclaims(t *testing.T) {
	rlog := &removalLog[string, string]{}
	c := New[string, string](Options[string, string]{
		Shards:    1,
		OnRemoved: rlog.record,
	})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now
	s := c.shards[0]

	// 装配自检：TTL 条目就位、totalCost 记账正确。
	c.SetWithTTL("gone", "v", time.Minute)
	require.Equal(t, 1, c.Size(), "setup: Size")
	require.Equal(t, int64(1), c.totalCost.Load(), "setup: totalCost")

	fc.Advance(2 * time.Minute)

	v, ok := c.Peek("gone")
	require.False(t, ok, "Peek on expired must miss")
	require.Equal(t, "", v, "Peek on expired must return the zero value")
	st := c.Stats()
	require.Equal(t, int64(1), st.Expired, "reclaim accounted")
	require.Equal(t, int64(1), st.Evictions, "reclaim accounted")
	require.Zero(t, st.Hits, "quiet read must not count Hits/Misses")
	require.Zero(t, st.Misses, "quiet read must not count Hits/Misses")
	require.Zero(t, c.totalCost.Load(), "totalCost after lazy reclaim")
	require.NotContains(t, s.items, c.hashFn("gone"), "expired entry must be removed from items by Peek")
	require.Zero(t, s.costSum, "costSum after lazy reclaim")
	require.True(t, waitFor(func() bool { return rlog.len() == 1 }, 2*time.Second),
		"OnRemoved(Expired) delivered %d times, want exactly 1", rlog.len())
	require.Equal(t, removalEvent[string, string]{key: "gone", value: "v", cause: RemovalCauseExpired},
		rlog.snapshot()[0], "OnRemoved event mismatch")

	// 二次 Peek：条目已移除 → 纯未命中，仍 quiet、不重复记账。
	_, ok = c.Peek("gone")
	require.False(t, ok, "second Peek must miss")
	st2 := c.Stats()
	require.Equal(t, int64(1), st2.Expired, "no double accounting, still quiet")
	require.Zero(t, st2.Misses, "no double accounting, still quiet")

	// ContainsKey 同契约：过期 → false + 回收记账照常。
	c.SetWithTTL("gone2", "v2", time.Minute)
	fc.Advance(2 * time.Minute)
	require.False(t, c.ContainsKey("gone2"), "ContainsKey on expired must return false")
	st3 := c.Stats()
	require.Equal(t, int64(2), st3.Expired, "after ContainsKey on expired")
	require.Zero(t, st3.Hits, "after ContainsKey on expired")
	require.Zero(t, st3.Misses, "after ContainsKey on expired")
	require.True(t, waitFor(func() bool { return rlog.len() == 2 }, 2*time.Second),
		"second OnRemoved(Expired) not delivered: %d events, want 2", rlog.len())
	require.Equal(t, removalEvent[string, string]{key: "gone2", value: "v2", cause: RemovalCauseExpired},
		rlog.snapshot()[1], "second OnRemoved event mismatch")

	// 存活/absent 键：true/false 正确，全程零 hits/misses。
	c.Set("live", "lv")
	require.True(t, c.ContainsKey("live"), "ContainsKey on live entry must return true")
	liveV, liveOK := c.Peek("live")
	require.True(t, liveOK, "Peek on live must hit")
	require.Equal(t, "lv", liveV, "Peek on live value")
	require.False(t, c.ContainsKey("absent"), "ContainsKey on absent key must return false")
	st4 := c.Stats()
	require.Zero(t, st4.Hits, "quiet contract broken")
	require.Zero(t, st4.Misses, "quiet contract broken")
}

// 正确性——同数据集（无 TTL 与未过期 TTL 混合）Peek 返回值与 Get 一致；
// 白盒构造碰撞槽位 → Peek/ContainsKey 均按未命中且槽位原样、quiet 不计
// Misses；对照组：同槽位经 Get 计 Misses+1（证明碰撞检测有牙齿，非空转）。
func TestPeekMatchesGetAndCollisionMisses(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 4})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now

	for i := range 20 {
		k := "k" + strconv.Itoa(i)
		if i%2 == 0 {
			c.Set(k, "v"+strconv.Itoa(i))
		} else {
			c.SetWithTTL(k, "v"+strconv.Itoa(i), time.Hour)
		}
	}
	fc.Advance(30 * time.Minute) // TTL 条目仍未过期
	for i := range 20 {
		k := "k" + strconv.Itoa(i)
		want := "v" + strconv.Itoa(i)
		pv, pok := c.Peek(k)
		gv, gok := c.Get(k)
		require.True(t, pok, "key %q: Peek must hit", k)
		require.True(t, gok, "key %q: Get must hit", k)
		require.Equal(t, want, pv, "key %q: Peek value", k)
		require.Equal(t, pv, gv, "key %q: Peek and Get must agree", k)
	}
	av, aok := c.Peek("absent")
	require.False(t, aok, "Peek(absent) must miss")
	require.Equal(t, "", av, "Peek(absent) must return the zero value")
	agv, agok := c.Get("absent")
	require.False(t, agok, "Get(absent) must miss")
	require.Equal(t, "", agv, "Get(absent) must return the zero value")

	// 白盒碰撞槽位（先例 expire_test.go）：h(target) 槽被 other 占据。
	c2 := New[string, string](Options[string, string]{Shards: 1})
	defer c2.Close()
	require.True(t, c2.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	fc2 := newFakeClock(1_700_000_000_000_000_000)
	c2.now = fc2.Now
	s := c2.shards[0]
	h := c2.hashFn("target")
	s.items[h] = entry[string, string]{key: "other", value: "vv", idx: nilIdx, cost: 2}
	s.costSum = 2
	c2.totalCost.Store(2)

	cv, cok := c2.Peek("target")
	require.False(t, cok, "Peek on collided slot must miss")
	require.Equal(t, "", cv, "Peek on collided slot must return the zero value")
	require.False(t, c2.ContainsKey("target"), "ContainsKey on collided slot must return false")
	e := s.items[h]
	require.Equal(t, "other", e.key, "collided slot must stay intact")
	require.Equal(t, "vv", e.value, "collided slot must stay intact")
	require.Equal(t, int64(2), e.cost, "collided slot must stay intact")
	st := c2.Stats()
	require.Zero(t, st.Hits, "quiet collision miss must not count")
	require.Zero(t, st.Misses, "quiet collision miss must not count")
	// 对照组：同槽位 Get 产生 Misses+1（碰撞检测真实生效）。
	_, cgok := c2.Get("target")
	require.False(t, cgok, "Get on collided slot must miss")
	require.Equal(t, int64(1), c2.Stats().Misses, "control: collision detection must have teeth")
}

// 零分配——AllocsPerRun(Peek 命中)==0（小 V，含未命中路径）；ContainsKey
// 大 V（[4096]byte）命中零堆分配。零拷贝效果以「大 V 下 ContainsKey 零分配
// + 代码形态不读 e.value」双断言承接——代码形态半边见 shard.containsKey
// 实现（只取 lookup 的 ok，value 字段全程不被读取、不进入返回值）。
func TestPeekZeroAllocsAndContainsKeyNoValueCopy(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 4})
	defer c.Close()
	c.Set("k", "v")
	var sinkV string
	var sinkOK bool
	assertNoAllocs(t, func() { sinkV, sinkOK = c.Peek("k") })
	require.True(t, sinkOK, "Peek(k) must hit")
	require.Equal(t, "v", sinkV, "Peek(k) value")
	assertNoAllocs(t, func() { sinkV, sinkOK = c.Peek("absent") })
	require.False(t, sinkOK, "Peek(absent) must miss")
	require.Equal(t, "", sinkV, "Peek(absent) must return the zero value")

	cb := New[string, [4096]byte](Options[string, [4096]byte]{Shards: 4})
	defer cb.Close()
	var big [4096]byte
	big[0] = 7
	cb.Set("big", big)
	var bigOK bool
	assertNoAllocs(t, func() { bigOK = cb.ContainsKey("big") })
	require.True(t, bigOK, "ContainsKey(big) must report true")
	assertNoAllocs(t, func() { bigOK = cb.ContainsKey("absent") })
	require.False(t, bigOK, "ContainsKey(absent) must report false")
}

// 并发——Peek/ContainsKey 与 Get/Set/Delete 并发 -race 干净、无死锁；
// 种子键全程无人改写 ⇒ quiet 读者的值断言确定成立（防空转：断言命中且值
// 正确，而非只断言不 panic）。Close 后 quiet 读仍可用（数据面已关闭约定，
// 先例 cache_test.go）。
func TestPeekContainsKeyConcurrentRaceClean(t *testing.T) {
	c := New[string, int](Options[string, int]{Shards: 4})
	defer c.Close()
	const seeded = 64
	for i := range seeded {
		c.Set(strconv.Itoa(i), i)
	}

	const workers, iterations = 8, 500
	var wg sync.WaitGroup
	start := make(chan struct{})
	for w := range workers {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			<-start // 同步起跑，构造真实并发
			for i := range iterations {
				k := strconv.Itoa((w*iterations + i) % seeded)
				switch (w + i) % 4 {
				case 0: // quiet 读者：种子键无人改写，命中与值必须恒成立
					want, _ := strconv.Atoi(k)
					v, ok := c.Peek(k)
					// goroutine 内禁用 require（FailNow 仅限测试
					// goroutine）：assert 报告 + return 等价 t.Errorf+return。
					if !assert.True(t, ok, "concurrent Peek(%q) must hit", k) {
						return
					}
					if !assert.Equal(t, want, v, "concurrent Peek(%q) value", k) {
						return
					}
				case 1: // quiet 存在性读者
					if !assert.True(t, c.ContainsKey(k), "concurrent ContainsKey(%q) must report true", k) {
						return
					}
				case 2: // 普通读者（副作用路径与 quiet 路径并发交错）
					if _, ok := c.Get(k); !assert.True(t, ok, "concurrent Get(%q) must hit", k) {
						return
					}
				default: // 写者：独立命名空间，不触碰种子键
					wk := "w" + strconv.Itoa(w) + "-" + strconv.Itoa(i)
					c.Set(wk, i)
					if i%3 == 0 {
						c.Delete(wk)
					}
				}
			}
		}(w)
	}
	close(start)
	wg.Wait()

	// 并发后完整性：种子键全部仍可 quiet 命中。
	for i := range seeded {
		v, ok := c.Peek(strconv.Itoa(i))
		require.True(t, ok, "after concurrency: Peek(%d) must hit", i)
		require.Equal(t, i, v, "after concurrency: Peek(%d) value", i)
	}

	// Close 后仍可用（defer 会再次 Close——重复 Close 安全，既有契约）。
	c.Close()
	v42, ok42 := c.Peek("42")
	require.True(t, ok42, "Peek after Close must hit (read path stays functional)")
	require.Equal(t, 42, v42, "Peek after Close value")
	require.True(t, c.ContainsKey("42"), "ContainsKey after Close must still report true")
	require.False(t, c.ContainsKey("never-set"), "ContainsKey(absent) after Close must report false")
}
