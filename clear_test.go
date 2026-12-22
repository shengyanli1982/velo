// Clear 清空契约测试。
// 覆盖：清空后保持可用、节点不泄漏（free-list 完整回收）、通知契约
// （零投递 + Dropped 不变）、ttlIdx 契约（清空 + 抽样零命中 + 重写入
// 无重复槽位）、并发安全与 Close 后可用、Stats 计数器不变。

package cache

import (
	"context"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// freeListLen 沿 freeHead 单链（node.next 复用为链接）统计空闲节点数。
// 链表意外成环时返回 -1（防死循环；调用方的精确断言自然失败）。
func freeListLen(l *evictLists) int {
	n := 0
	for i := l.freeHead; i != nilIdx; i = l.slab[i].next {
		n++
		if n > len(l.slab) {
			return -1 // free-list cycle detected
		}
	}
	return n
}

// sortedItemKeys 返回分片 items 中全部原始键（排序后），供两缓存终态
// 逐键对比（淘汰行为一致性的最强断言）。
func sortedItemKeys(s *shard[string, string]) []string {
	ks := make([]string, 0, len(s.items))
	for _, e := range s.items {
		ks = append(ks, e.key)
	}
	slices.Sort(ks)
	return ks
}

// 混合写入（TTL/无 TTL/覆写）→ Clear → Size/WeightedSize/totalCost 全部归零；
// 随后 Set/Get/GetOrLoad 正常（缓存保持可用）。
func TestClearEmptiesShardsAndKeepsCacheUsable(t *testing.T) {
	var loads atomic.Int64
	c := New[string, string](Options[string, string]{
		Shards: 4,
		Loader: func(ctx context.Context, key string) (string, error) {
			loads.Add(1)
			return "loaded:" + key, nil
		},
	})
	defer c.Close()

	const n = 40
	for i := range n {
		k := "k" + strconv.Itoa(i)
		switch i % 3 {
		case 0:
			c.Set(k, "v") // no TTL
		case 1:
			c.SetWithTTL(k, "v", time.Hour) // with TTL
		case 2:
			c.Set(k, "v")
			c.Set(k, "vv") // overwrite
		}
	}
	require.Equal(t, n, c.Size(), "Size() before Clear must equal the number of written keys")

	c.Clear()

	require.Zero(t, c.Size(), "Size() after Clear must be 0")
	require.Zero(t, c.WeightedSize(), "WeightedSize() after Clear must be 0")
	require.Zero(t, c.totalCost.Load(), "totalCost after Clear must be 0")

	// 清空后缓存保持可用：Set/Get/GetOrLoad 正常
	c.Set("after", "clear")
	v, ok := c.Get("after")
	require.True(t, ok, "Get after Clear must hit")
	require.Equal(t, "clear", v, "Get after Clear must return the fresh value")
	lv, err := c.GetOrLoad(context.Background(), "loadme")
	require.NoError(t, err, "GetOrLoad after Clear must succeed")
	require.Equal(t, "loaded:loadme", lv, "GetOrLoad after Clear must load through")
	require.Equal(t, int64(1), loads.Load(), "loader must be invoked exactly once")
	require.Equal(t, 2, c.Size(), "Size() after post-Clear writes must be 2")
}

// 节点不泄漏——Clear 把全部活节点释放回 free-list（含 ttlQueued 复位、
// ttlIdx 清空）；随后以与新建 Cache 完全相同的操作序列写满至预算稳态，
// slab 不再增长（节点全部复用）、终态 Size/Evictions/键集合与新建 Cache
// 逐一相等（淘汰行为一致）。
func TestClearDoesNotLeakEvictionNodes(t *testing.T) {
	const maxCost = 16
	newCache := func() *Cache[string, string] {
		c := New[string, string](Options[string, string]{Shards: 1, MaxCost: maxCost})
		// 停 janitor：sketch 老化仅由 maintenance 触发，停掉后两缓存的
		// 频率演化完全由操作序列决定（对比确定性的前提）。
		require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
		return c
	}
	fresh := newCache()
	defer fresh.Close()
	cleared := newCache()
	defer cleared.Close()

	sc := cleared.shards[0]
	// 把 cleared 的 slab 驱动到预算稳态（部分条目被逐出）
	for i := range 24 {
		cleared.Set("junk"+strconv.Itoa(i), "x")
	}
	slabAfterJunk := len(sc.lists.slab)
	require.NotZero(t, slabAfterJunk, "junk fill must allocate slab nodes")

	cleared.Clear()

	// free-list 完整回收：每个已分配节点都在空闲链上
	require.Equal(t, slabAfterJunk, freeListLen(sc.lists),
		"every allocated node must be recycled to the free-list after Clear")
	// release 幂等 + ttlQueued 复位
	for idx := range sc.lists.slab {
		require.False(t, sc.lists.slab[idx].ttlQueued,
			"slab[%d].ttlQueued must be reset by release after Clear", idx)
		require.Equal(t, segReleased, sc.lists.slab[idx].segment,
			"slab[%d].segment must be segReleased after Clear", idx)
	}
	require.Empty(t, sc.ttlIdx, "ttlIdx must be empty after Clear")

	// 相同操作序列（含命中喂频）分别跑在两个缓存上
	run := func(c *Cache[string, string]) {
		for i := range 32 {
			c.Set("seq"+strconv.Itoa(i), "v")
			if i%4 == 0 {
				c.Get("seq" + strconv.Itoa(i/2))
			}
		}
	}
	run(fresh)
	slabBeforeSeq := len(sc.lists.slab)
	stBeforeSeq := cleared.Stats() // 垃圾期的计数在 Clear 后保留（契约：Clear 不重置 Stats）
	run(cleared)

	sf := fresh.shards[0]
	// 序列期 slab 零增长：全部节点来自 free-list（无泄漏 ⇒ 无需新分配）
	require.Equal(t, slabBeforeSeq, len(sc.lists.slab),
		"slab must not grow during the sequence phase (nodes must be reused from free-list)")
	require.Equal(t, len(sf.lists.slab), len(sc.lists.slab),
		"slab size must equal the fresh cache")
	require.Equal(t, fresh.Size(), cleared.Size(),
		"Size must match after an identical operation sequence")
	// 序列期计数增量逐一相等（cleared 的绝对值含垃圾期历史，比增量）
	stF, stC := fresh.Stats(), cleared.Stats()
	require.Equal(t, stF.Evictions, stC.Evictions-stBeforeSeq.Evictions,
		"sequence-phase Evictions must match the fresh cache")
	require.Equal(t, stF.Hits, stC.Hits-stBeforeSeq.Hits,
		"sequence-phase Hits must match the fresh cache")
	require.Equal(t, stF.Misses, stC.Misses-stBeforeSeq.Misses,
		"sequence-phase Misses must match the fresh cache")
	ksF, ksC := sortedItemKeys(sf), sortedItemKeys(sc)
	require.Equal(t, ksF, ksC, "final key sets must not diverge after an identical sequence")
}

// 通知契约——装配 OnRemoved 后 Clear 回调触发 0 次、DroppedNotifications
// 不变。断言时机在 Close 之后：Close 的 drainStop 保证屏障前入队的通知
// 全部送达（无需 sleep 的确定性排空）。
func TestClearFiresNoRemovalNotifications(t *testing.T) {
	var callbacks atomic.Int64
	c := New[string, string](Options[string, string]{
		Shards: 2,
		OnRemoved: func(key, value string, cause RemovalCause) {
			callbacks.Add(1)
		},
	})
	defer c.Close() // idempotent; the explicit Close below drains first

	for i := range 32 {
		c.Set("k"+strconv.Itoa(i), "v")
	}
	before := c.Stats()

	c.Clear()
	c.Close() // drain: any (contractually impossible) notification would be delivered by now

	require.Zero(t, callbacks.Load(), "OnRemoved must not fire around Clear")
	after := c.Stats()
	require.Equal(t, before.DroppedNotifications, after.DroppedNotifications,
		"DroppedNotifications must not change across Clear")
}

// ttlIdx 契约——Clear 后逐分片 ttlIdx 清空、janitor 抽样零命中（手动驱动
// sampleExpired，全程假时钟、无真实 sleep）；再写 TTL 条目 → 每分片恰一槽位
// （ttlQueued 已由 release 复位，无重复）→ 假时钟推进 → 抽样过期回收正常。
func TestClearEmptiesTTLIdxAndJanitorResumes(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 2})
	defer c.Close()
	// 停 janitor 并为覆写 c.now 建立 happens-before
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now

	for i := range 8 {
		c.SetWithTTL("t"+strconv.Itoa(i), "v", time.Minute)
		c.Set("p"+strconv.Itoa(i), "v")
	}
	c.Clear()

	for i, s := range c.shards {
		require.Empty(t, s.ttlIdx, "shard %d: ttlIdx must be empty after Clear", i)
		for idx := range s.lists.slab {
			require.False(t, s.lists.slab[idx].ttlQueued,
				"shard %d: slab[%d].ttlQueued must be reset by release after Clear", i, idx)
		}
	}

	// janitor 抽样零命中：清空态 sampleExpired 不改变任何可观测量
	before := c.Stats()
	c.sampleExpired()
	require.Equal(t, before, c.Stats(), "sampleExpired on a cleared cache must not change stats")
	require.Zero(t, c.Size(), "Size() after sweep on cleared cache must be 0")

	// 再写 TTL 条目：每分片 ttlIdx 无重复槽位、总量恰为条目数
	for i := range 8 {
		c.SetWithTTL("t2-"+strconv.Itoa(i), "v", time.Minute)
	}
	total := 0
	for _, s := range c.shards {
		seen := make(map[uint32]bool, len(s.ttlIdx))
		for _, idx := range s.ttlIdx {
			require.False(t, seen[idx],
				"duplicate ttlIdx slot %d after re-population (ttlQueued reset broken)", idx)
			seen[idx] = true
		}
		total += len(s.ttlIdx)
	}
	require.Equal(t, 8, total, "want exactly one ttlIdx slot per TTL entry")

	// 假时钟推进 → 手动抽样 → 过期条目全部回收（记账完整）
	fc.Advance(2 * time.Minute)
	c.sampleExpired()
	require.Zero(t, c.Size(), "Size() after sweep of expired entries must be 0")
	require.Zero(t, c.totalCost.Load(), "totalCost after sweep must be 0")
	require.Equal(t, int64(8), c.Stats().Evictions, "expired entries must be accounted as Evictions")
}

// 并发——Clear 与 Set/Delete/Get 并发无竞态、无死锁；Close 后 Clear 仍可用
// 且数据面照常。
func TestClearConcurrentWithSetDeleteGet(t *testing.T) {
	c := New[string, int](Options[string, int]{Shards: 4})
	defer c.Close()

	const workers, iterations = 4, 500
	var wg sync.WaitGroup
	start := make(chan struct{})
	spawn := func(fn func(i int)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := range iterations {
				fn(i)
			}
		}()
	}
	for w := range workers {
		spawn(func(i int) { c.Set("w"+strconv.Itoa(w)+"-k"+strconv.Itoa(i), i) })
		spawn(func(i int) { c.Delete("w" + strconv.Itoa(w) + "-k" + strconv.Itoa(i/2)) })
		spawn(func(i int) { c.Get("w" + strconv.Itoa(w) + "-k" + strconv.Itoa(i)) })
	}
	spawn(func(int) { c.Clear() })
	close(start)
	wg.Wait()

	// Close 后 Clear 仍可用，且清空语义不变
	c.Close()
	c.Clear()
	require.Zero(t, c.Size(), "Size() after post-Close Clear must be 0")
	c.Set("still", 1)
	v, ok := c.Get("still")
	require.True(t, ok, "data plane must stay usable after Close+Clear")
	require.Equal(t, 1, v, "data plane value after Close+Clear")
}

// Clear 不计入任何 cause 计数——当前 Stats 尚无逐 cause 字段，以既有口径
// 断言全字段不变；逐 cause 完整断言由后续测试承接。
func TestClearKeepsExistingStatsCounters(t *testing.T) {
	c := New[string, string](Options[string, string]{
		Shards:  1,
		MaxCost: 8,
		Loader: func(ctx context.Context, key string) (string, error) {
			return "loaded", nil
		},
	})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")

	// 构造非零计数器：预算逐出 + hits + misses + load 成功
	for i := range 12 {
		c.Set("k"+strconv.Itoa(i), "v")
	}
	c.Get("k11")    // hit (most recently set, within budget)
	c.Get("absent") // miss
	_, err := c.GetOrLoad(context.Background(), "lk")
	require.NoError(t, err, "GetOrLoad must succeed")

	before := c.Stats()
	require.NotZero(t, before.Hits, "setup must produce non-zero Hits")
	require.NotZero(t, before.Misses, "setup must produce non-zero Misses")
	require.NotZero(t, before.Evictions, "setup must produce non-zero Evictions")
	require.NotZero(t, before.LoadSuccesses, "setup must produce non-zero LoadSuccesses")

	c.Clear()

	after := c.Stats()
	require.Equal(t, before, after, "Stats must not change across Clear")
}

// Clear 必须重置 janitor 自适应状态 ttlCompactWatermark——Clear 前的高水位
// 会使新一代 ttlIdx 池的全量压实触发线虚高，重写入后的池持续背着失效触发线。
// 重置为零值 = "无压实记录"，触发线回到绝对阈值。水位与条目同属分片 TTL
// 世代状态：条目清空则其派生的摊销水位必须随世代重置。
func TestClearResetsTTLCompactWatermark(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 2})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	// 预置：模拟各分片经历全量压实后持有高摊销水位。
	for _, s := range c.shards {
		s.lists.ttlCompactWatermark = 12345
	}
	c.SetWithTTL("k", "v", time.Minute)

	c.Clear()

	for i, s := range c.shards {
		require.Zero(t, s.lists.ttlCompactWatermark,
			"shard %d: amortized watermark belongs to the cleared entry generation and must reset to 0", i)
	}
}

// Clear 临界区必须 defer 解锁（与 walkShard 同口径）。s.clear() 内的
// lists.release(e.idx) 是全部移除路径中唯一无下标守卫的 slab 访问点——
// 白盒注入非法 idx 时其在持有分片锁的状态下 panic：修复前非 defer 解锁
// 使锁滞留，该分片全部数据面操作永久挂起；修复后 defer 保证锁随 panic
// 传播路径释放。
//
// 本测试依赖 release 维持无守卫形态——若未来 release 补守卫，本测试的
// panic 源消失，下方 recover 断言会响亮提示需重选注入点，而非静默空洞通过。
func TestClearInLockPanicDoesNotLingerShardLock(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	s := c.shards[0]
	// 白盒注入：越界 idx 条目（slab 为空，任何非零下标均越界）→ s.clear()
	// 对每个持节点条目逐一 release，越界下标即 index out of range panic。
	h := c.hashFn("bad")
	s.items[h] = entry[string, string]{key: "bad", value: "v", idx: uint32(len(s.lists.slab)) + 100, cost: 1}
	s.costSum = 1

	recovered := false
	func() {
		defer func() {
			recovered = recover() != nil
		}()
		c.Clear()
	}()
	require.True(t, recovered,
		"Clear must propagate the in-lock release panic (no recover by design, same contract as walkShard)")

	// 锁可用性断言：修复前 s.mu 滞留 → Set/Get 永久阻塞（3s 超时守护）。
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Set("after", "v")
		_, ok := c.Get("after")
		assert.True(t, ok, "Get(after) must hit once the shard lock is available again")
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		require.FailNow(t, "shard lock lingered after Clear's in-lock panic (Clear critical section must defer-unlock)")
	}
}
