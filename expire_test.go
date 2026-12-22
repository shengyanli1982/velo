// GetWithTTL/Expire 契约测试（验收项 1-5 + 副作用契约）。
// 全部使用假时钟白盒注入（janitor.shutdown 建立 happens-before 后
// 注入 c.now = fc.Now，禁止真实 sleep 驱动 TTL 断言）。
//
// 已过期 key 的惰性移除按既有口径断言（Evictions +1、totalCost 扣减）。

package cache

import (
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// 假时钟精确断言（无容差）——SetWithTTL(10s) → 推进 3s →
// GetWithTTL 返回 ttl==7s；Expire(10s) 续期 → 推进 8s 仍命中（若未续期
// 此刻已过期）；再推进 3s → 过期未命中。
func TestGetWithTTLReturnsRemainingTTLAndExpireRenews(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 2})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now

	c.SetWithTTL("k", "v", 10*time.Second)

	fc.Advance(3 * time.Second)
	v, ttl, ok := c.GetWithTTL("k")
	require.True(t, ok, "GetWithTTL must hit 3s into a 10s TTL")
	require.Equal(t, "v", v, "GetWithTTL value")
	require.Equal(t, 7*time.Second, ttl, "remaining TTL must be exactly 7s (fake clock, no tolerance)")

	// 续期：expireAt = now+10s（= 起点+13s）
	require.True(t, c.Expire("k", 10*time.Second), "Expire on live entry must return true")
	fc.Advance(8 * time.Second) // 起点+11s：未续期则已过期
	v, ttl, ok = c.GetWithTTL("k")
	require.True(t, ok, "GetWithTTL after renew+8s must hit (renewal must take effect)")
	require.Equal(t, "v", v, "value after renewal")
	require.Equal(t, 2*time.Second, ttl, "remaining TTL after renew must be exactly 2s")

	fc.Advance(3 * time.Second) // 起点+14s > expireAt（起点+13s）
	v, ttl, ok = c.GetWithTTL("k")
	require.False(t, ok, "GetWithTTL must miss after expiry")
	require.Empty(t, v, "value must be zero after expiry")
	require.Zero(t, ttl, "ttl must be zero after expiry")
}

// ttl<=0 → 永不过期（推进任意时长命中、GetWithTTL 返回 ttl=0）；
// 再 Expire(5s) 恢复过期且 ttlIdx 无重复槽位（stale 槽位复活复用）。
func TestExpireNonPositiveMakesEntryPersistent(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now

	c.SetWithTTL("k", "v", time.Minute)
	s := c.shards[0]
	h := c.hashFn("k")
	idx := s.items[h].idx
	require.Len(t, s.ttlIdx, 1, "SetWithTTL must register exactly 1 ttlIdx slot")

	// Expire(k, 0)：转永不过期（expireAt 归零；ttlQueued 保留、槽位转 stale）
	require.True(t, c.Expire("k", 0), "Expire(k, 0) on live entry must return true")
	require.Zero(t, s.items[h].expireAt, "expireAt must be 0 after Expire(k,0) (persistent)")
	require.True(t, s.lists.slab[idx].ttlQueued,
		"ttlQueued must be retained when TTL is removed (slot ownership)")

	fc.Advance(100 * time.Minute) // 任意时长推进
	v, ok := c.Get("k")
	require.True(t, ok, "persistent entry must still hit after Expire(k,0)+100min")
	require.Equal(t, "v", v, "persistent entry value")
	_, pttl, ptok := c.GetWithTTL("k")
	require.True(t, ptok, "GetWithTTL on persistent entry must hit")
	require.Zero(t, pttl, "GetWithTTL on persistent entry must report ttl=0")

	// Expire(k, 5s)：恢复过期——槽位复活复用，禁止重复 append
	require.True(t, c.Expire("k", 5*time.Second), "Expire(k, 5s) must return true")
	require.Equal(t, fc.Now()+int64(5*time.Second), s.items[h].expireAt,
		"expireAt after Expire(k,5s) must be now+5s")
	require.Len(t, s.ttlIdx, 1, "no duplicate append — slot revival")
	require.Equal(t, idx, s.ttlIdx[0], "ttlIdx slot must stay the original one")

	fc.Advance(6 * time.Second)
	_, stillOK := c.Get("k")
	require.False(t, stillOK, "entry must expire again after Expire(k,5s)+6s")
}

// Expire 无副作用——前后 Hits/Misses/Evictions 不变、OnRemoved 零触发
// （Close drain 后断言，无 sleep）、SLRU 位置不变（段归属与链接、三段长度）、
// 频率统计不变（bpw 缓冲 + sketch estimate）。
func TestExpireHasNoReadOrNotifySideEffects(t *testing.T) {
	var callbacks atomic.Int64
	c := New[string, string](Options[string, string]{
		Shards: 1,
		OnRemoved: func(key, value string, cause RemovalCause) {
			callbacks.Add(1)
		},
	})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now

	for i := range 5 {
		c.Set("k"+strconv.Itoa(i), "v") // window LRU：head = k4
	}
	s := c.shards[0]
	h := c.hashFn("k2")
	idx := s.items[h].idx

	statsBefore := c.Stats()
	nodeBefore := s.lists.slab[idx]
	lensBefore := [3]uint32{s.lists.winLen, s.lists.probLen, s.lists.protLen}
	bpwBefore := s.bpw
	estimateBefore := c.sketch.estimate(h)
	require.False(t, nodeBefore.ttlQueued, "setup: no-TTL entries must not hold ttlIdx slots (ttlQueued)")
	require.Empty(t, s.ttlIdx, "setup: no-TTL entries must not hold ttlIdx slots")

	require.True(t, c.Expire("k2", time.Hour), "Expire on live entry must return true")
	// 无 TTL → 有 TTL；再次 Expire 改期（覆盖两条路径的无副作用性）
	require.True(t, c.Expire("k2", 2*time.Hour), "second Expire must return true")

	statsAfter := c.Stats()
	require.Equal(t, statsBefore.Hits, statsAfter.Hits, "Expire must not change Hits")
	require.Equal(t, statsBefore.Misses, statsAfter.Misses, "Expire must not change Misses")
	require.Equal(t, statsBefore.Evictions, statsAfter.Evictions, "Expire must not change Evictions")
	// SLRU 位置不变 = 段归属 + 链内位置 + 三段长度（ttlQueued 是 ttlIdx
	// 槽位登记状态，非 SLRU 位置；首次 Expire 使其 false→true 属契约行为，
	// 单独断言于下方）
	nodeAfter := s.lists.slab[idx]
	require.Equal(t, nodeBefore.segment, nodeAfter.segment, "SLRU node must not move (segment)")
	require.Equal(t, nodeBefore.prev, nodeAfter.prev, "SLRU node must not move (prev)")
	require.Equal(t, nodeBefore.next, nodeAfter.next, "SLRU node must not move (next)")
	require.Equal(t, nodeBefore.keyHash, nodeAfter.keyHash, "SLRU node must not move (keyHash)")
	lensAfter := [3]uint32{s.lists.winLen, s.lists.probLen, s.lists.protLen}
	require.Equal(t, lensBefore, lensAfter, "segment lengths must not change")
	// ttlIdx 登记恰一次（首次注册 + 二次仅改 expireAt，槽位唯一）
	require.True(t, nodeAfter.ttlQueued, "ttlQueued must be set after Expire registration")
	require.Len(t, s.ttlIdx, 1, "ttlIdx must be registered exactly once")
	require.Equal(t, idx, s.ttlIdx[0], "ttlIdx slot must be the entry's node")
	require.Equal(t, bpwBefore, s.bpw, "Expire must not feed the bpw buffer")
	require.Equal(t, estimateBefore, c.sketch.estimate(h), "Expire must not change the sketch estimate")
	require.Equal(t, fc.Now()+int64(2*time.Hour), s.items[h].expireAt, "last Expire wins")

	// 通知零触发：Close drain 保证屏障前入队通知全部送达后断言
	c.Close()
	require.Zero(t, callbacks.Load(), "OnRemoved must not fire for Expire")
}

// Expire 边界——不存在 key → false；哈希碰撞槽位 → false 且不触碰；
// 已过期 key → false 且完成惰性移除记账（Evictions+1、totalCost 扣减、
// 不计 hits/misses）；Expire(k, MaxInt64) 溢出饱和钳制后仍为远期过期
// （expireAt == MaxInt64，非回绕立即过期）。
func TestExpireBoundaryKeys(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now
	s := c.shards[0]

	// 不存在的 key
	require.False(t, c.Expire("absent", time.Minute), "Expire on absent key must return false")

	// 哈希碰撞：槽位被其他键占据 → false 且槽位原样
	target := "target"
	h := c.hashFn(target)
	s.items[h] = entry[string, string]{key: "other", value: "vv", idx: nilIdx, expireAt: 42, cost: 2}
	s.costSum = 2
	c.totalCost.Store(2)
	require.False(t, c.Expire(target, time.Minute), "Expire on collided slot must return false")
	e := s.items[h]
	require.Equal(t, "other", e.key, "collided slot must stay intact (key)")
	require.Equal(t, int64(42), e.expireAt, "collided slot must stay intact (expireAt)")
	delete(s.items, h)
	s.costSum = 0
	c.totalCost.Store(0)

	// 已过期 key → false + 惰性移除记账（Evictions+1、totalCost 扣减、
	// 不计 hits/misses——Expire 非读操作）
	c.SetWithTTL("gone", "v", time.Minute)
	require.Equal(t, int64(1), c.totalCost.Load(), "totalCost after set must be 1")
	fc.Advance(2 * time.Minute)
	statsBefore := c.Stats()
	require.False(t, c.Expire("gone", time.Minute), "Expire on expired key must return false")
	statsAfter := c.Stats()
	_, exists := s.items[c.hashFn("gone")]
	require.False(t, exists, "expired entry must be lazily removed by Expire")
	require.Zero(t, c.totalCost.Load(), "totalCost after lazy removal must be 0")
	require.Equal(t, statsBefore.Evictions+1, statsAfter.Evictions,
		"lazy removal must be accounted as an eviction")
	// 惰性移除分因归属：Expire 路径的已过期 key 移除计入 Expired cause
	require.Equal(t, statsBefore.Expired+1, statsAfter.Expired,
		"lazy removal on the Expire path must be attributed to the Expired cause")
	require.Equal(t, statsBefore.Hits, statsAfter.Hits, "Expire must not count hits")
	require.Equal(t, statsBefore.Misses, statsAfter.Misses, "Expire must not count misses")

	// 溢出钳制：ttl = MaxInt64 → now+ttl 回绕为负 → 饱和钳制 MaxInt64，
	// 语义保持"远期过期"而非立即过期
	c.Set("big", "v")
	require.True(t, c.Expire("big", time.Duration(math.MaxInt64)),
		"Expire with MaxInt64 ttl must return true")
	require.Equal(t, int64(math.MaxInt64), s.items[c.hashFn("big")].expireAt,
		"expireAt must saturate to math.MaxInt64 (clamp)")
	fc.Advance(100 * 365 * 24 * time.Hour) // 百年推进仍不过期
	v, ok := c.Get("big")
	require.True(t, ok, "far-future expiry must still hit after a century advance (not immediate)")
	require.Equal(t, "v", v, "value after century advance")
}

// 并发——Expire 与 Set/Delete/Get 并发 -race 干净；同键并发 Expire
// （各自唯一 ttl、假时钟冻结 ⇒ expireAt 集合确定）终态可线性化，
// 且 ttlIdx 恰一槽位（并发下无重复 append）。
func TestExpireConcurrentLinearizable(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 4})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now

	// 阶段 1：混合并发（Expire/Set/Delete/Get，含跨 worker 争用同一共享键），
	// 仅要求 -race 干净、无死锁
	const mixed, iterations = 4, 300
	var wg sync.WaitGroup
	start := make(chan struct{})
	for w := range mixed {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			<-start
			for i := range iterations {
				k := "m" + strconv.Itoa(w) + "-" + strconv.Itoa(i)
				c.SetWithTTL(k, "v", time.Minute)
				c.Expire(k, time.Duration(i+1)*time.Minute)
				c.Get(k)
				c.Delete(k)
				c.Expire(k, time.Minute) // absent now: must return false, no panic
				// 同键跨 worker 争用：Set/Get/Expire/Delete 全 mix
				c.SetWithTTL("shared", "v", time.Minute)
				c.Expire("shared", time.Duration(i+1)*time.Second)
				c.Get("shared")
				c.Delete("shared")
			}
		}(w)
	}
	close(start)
	wg.Wait()

	// 阶段 2：同键并发 Expire 可线性化——冻结时钟下 N 个唯一 ttl，
	// 终态 expireAt 必为其中某次调用的产物，且槽位唯一。
	// 以 Clear 建立干净起点：阶段 1 的 churn 留有 stale ttlIdx 槽位
	// （delete/evict 不维护 ttlIdx，由 janitor 惰性压实；节点复用使
	// stale 槽指向同一 idx），Clear 清空 ttlIdx 并释放全部节点
	// （ttlQueued 复位），排除 stale 槽对"恰一槽位"断言的污染。
	c.Clear()
	c.Set("hot", "v")
	h := c.hashFn("hot")
	s := c.shards[h&c.shardMask]
	idx := s.items[h].idx
	require.Empty(t, s.ttlIdx, "setup: ttlIdx must be empty after Clear+no-TTL Set")

	const expirers = 16
	want := make(map[int64]bool, expirers)
	now := fc.Now()
	var wg2 sync.WaitGroup
	start2 := make(chan struct{})
	for i := range expirers {
		ttl := time.Duration(i+1) * time.Hour
		want[now+int64(ttl)] = true
		wg2.Add(1)
		go func(ttl time.Duration) {
			defer wg2.Done()
			<-start2
			assert.True(t, c.Expire("hot", ttl), "Expire on live entry must return true")
		}(ttl)
	}
	close(start2)
	wg2.Wait()

	got := s.items[h].expireAt
	require.True(t, want[got],
		"final expireAt = %d is not linearizable: want one of %v", got, want)
	require.Len(t, s.ttlIdx, 1, "single registration under concurrent Expire")
	require.Equal(t, idx, s.ttlIdx[0], "ttlIdx slot must be the entry's node")
	require.True(t, s.lists.slab[idx].ttlQueued,
		"slab[%d].ttlQueued must hold the registered slot ownership", idx)
}

// GetWithTTL 副作用 == Get——bpw 喂频、touchNode（SLRU 重插）、
// hits/misses 计数、惰性过期照常；命中无 TTL → (v, 0, true)；命中带 TTL
// → ttl ≥ 1ns（同锁内二次读时钟差 ≤0 时钳 1ns）。
func TestGetWithTTLSideEffectsMatchGet(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now
	s := c.shards[0]

	// 命中无 TTL → (v, 0, true)
	c.Set("plain", "v")
	v, ttl, ok := c.GetWithTTL("plain")
	require.True(t, ok, "GetWithTTL(plain) must hit")
	require.Equal(t, "v", v, "GetWithTTL(plain) value")
	require.Zero(t, ttl, "GetWithTTL(plain) must report ttl=0")

	// 副作用 == Get：hits/misses 计数对称
	statsBefore := c.Stats()
	c.GetWithTTL("plain")
	c.Get("plain")
	c.GetWithTTL("absent")
	c.Get("absent")
	statsAfter := c.Stats()
	require.Equal(t, int64(2), statsAfter.Hits-statsBefore.Hits,
		"GetWithTTL/Get pair must count exactly 2 hits")
	require.Equal(t, int64(2), statsAfter.Misses-statsBefore.Misses,
		"GetWithTTL/Get pair must count exactly 2 misses")

	// 副作用 == Get：bpw 喂频（每次命中恰记录一次到本地缓冲）
	bpwBefore := s.bpw
	hPlain := c.hashFn("plain")
	c.GetWithTTL("plain")
	require.Equal(t, bpwBefore.n+1, s.bpw.n, "GetWithTTL must feed bpw like Get (buffer count)")
	require.Equal(t, hPlain, s.bpw.buf[bpwBefore.n], "GetWithTTL must feed bpw like Get (recorded hash)")

	// 副作用 == Get：touchNode SLRU 重插（window head 从 k4 变 k1）
	c.Set("k1", "v")
	c.Set("k2", "v")
	c.Set("k3", "v")
	c.Set("k4", "v") // head = idx(k4)
	idxK1 := s.items[c.hashFn("k1")].idx
	require.NotEqual(t, idxK1, s.lists.winHead, "setup: k1 must not be window head before access")
	c.GetWithTTL("k1")
	require.Equal(t, idxK1, s.lists.winHead, "touchNode must re-insert k1 at window head")

	// 副作用 == Get：惰性过期照常（移除记账 + Misses + Evictions，返回未命中）
	c.SetWithTTL("dying", "v", time.Minute)
	fc.Advance(2 * time.Minute)
	statsBefore = c.Stats()
	v, ttl, ok = c.GetWithTTL("dying")
	require.False(t, ok, "GetWithTTL(dying) must miss after expiry")
	require.Empty(t, v, "GetWithTTL(dying) value must be zero")
	require.Zero(t, ttl, "GetWithTTL(dying) ttl must be zero")
	statsAfter = c.Stats()
	require.Equal(t, int64(1), statsAfter.Misses-statsBefore.Misses, "lazy expiry must count 1 miss")
	require.Equal(t, int64(1), statsAfter.Evictions-statsBefore.Evictions,
		"lazy expiry must count 1 eviction")
	_, exists := s.items[c.hashFn("dying")]
	require.False(t, exists, "lazily expired entry must be removed from items")

	// ttl ≥ 1ns 钳制（白盒 now 序列：过期判定读 99 < expireAt=100 命中，
	// 剩余计算读 200 → remain = -100 → 钳 1ns）
	_, ws := newTestShard[string, string](0, 16)
	hClamp := uint64(777)
	ws.set("clamp", "v", hClamp, 100, 1, fixedNow(0))
	calls := 0
	drifting := func() int64 {
		calls++
		if calls == 1 {
			return 99 // expiry check: 99 < 100 → hit
		}
		return 200 // remaining calc: 100-200 = -100 → clamp to 1ns
	}
	wv, wremain, wok := ws.getWithTTL("clamp", hClamp, drifting)
	require.True(t, wok, "shard.getWithTTL must hit (expiry check reads 99 < 100)")
	require.Equal(t, "v", wv, "shard.getWithTTL value")
	require.Equal(t, int64(1), wremain, "remaining must be clamped to 1ns to keep the >0 contract")
	require.Equal(t, 2, calls, "want exactly 2 clock reads (lazy expiry check + remaining calc)")
}

// 回归守卫：get 命中路径重构为共享查找骨架后，Get 命中（无 TTL 与
// 带 TTL）必须保持零堆分配。
func TestGetHitPathStillZeroAllocsAfterLookupRefactor(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 4})
	defer c.Close()
	c.Set("plain", "v")
	c.SetWithTTL("ttl", "v", time.Hour)

	var sinkV string
	var sinkOK bool
	assertNoAllocs(t, func() { sinkV, sinkOK = c.Get("plain") })
	require.True(t, sinkOK, "Get(plain) must hit")
	require.Equal(t, "v", sinkV, "Get(plain) value")
	assertNoAllocs(t, func() { sinkV, sinkOK = c.Get("ttl") })
	require.True(t, sinkOK, "Get(ttl) must hit")
	require.Equal(t, "v", sinkV, "Get(ttl) value")
}

// GetWithTTL 命中路径（无 TTL / 带 TTL）零堆分配。
func TestGetWithTTLHitPathZeroAllocs(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 4})
	defer c.Close()
	c.Set("plain", "v")
	c.SetWithTTL("ttl", "v", time.Hour)

	var sinkV string
	var sinkTTL time.Duration
	var sinkOK bool
	assertNoAllocs(t, func() { sinkV, sinkTTL, sinkOK = c.GetWithTTL("plain") })
	require.True(t, sinkOK, "GetWithTTL(plain) must hit")
	require.Equal(t, "v", sinkV, "GetWithTTL(plain) value")
	require.Zero(t, sinkTTL, "GetWithTTL(plain) must report ttl=0")
	assertNoAllocs(t, func() { sinkV, sinkTTL, sinkOK = c.GetWithTTL("ttl") })
	require.True(t, sinkOK, "GetWithTTL(ttl) must hit")
	require.Equal(t, "v", sinkV, "GetWithTTL(ttl) value")
	require.Positive(t, sinkTTL, "GetWithTTL(ttl) must report a positive remaining TTL")
}
