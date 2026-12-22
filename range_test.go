// Range/DeleteFunc 契约测试。白盒断言覆盖 SLRU 段序列/端点、items、
// costSum；假时钟在 janitor shutdown 后注入；并发以 WaitGroup/channel
// 同步起跑、禁固定 sleep。

package cache

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// segHashOrder 按 head→next 遍历指定段的节点序列，返回 keyHash 顺序。
// 调用方须持有分片锁或处于无并发窗口（janitor 已停）。
func segHashOrder[K comparable, V any](s *shard[K, V], seg uint8) []uint64 {
	var order []uint64
	for i := s.lists.head(seg); i != nilIdx; i = s.lists.slab[i].next {
		order = append(order, s.lists.slab[i].keyHash)
	}
	return order
}

// 无过期条目的静态数据集：Range 访问计数 == Size()，每键恰访问一次，
// 值以回调时刻拷贝交付；DeleteFunc(全 true) 后 Size()==0 且
// Deleted == 原条目数。附加验证：Close 后仍可用，删除照常记账但通知不投递。
func TestRangeVisitsAllEntriesEqualsSize(t *testing.T) {
	rlog := &removalLog[string, string]{}
	c := New[string, string](Options[string, string]{Shards: 4, OnRemoved: rlog.record})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now

	const n = 50
	for i := range n {
		c.Set(fmt.Sprintf("k%02d", i), fmt.Sprintf("v%02d", i))
	}
	// 装配自检：数据集就位且 Size 口径成立。
	require.Equal(t, n, c.Size(), "setup: Size")

	visited := make(map[string]string, n)
	c.Range(func(k, v string) bool {
		visited[k] = v
		return true
	})
	require.Len(t, visited, n, "Range visited distinct keys must equal Size()")
	for i := range n {
		k, wantV := fmt.Sprintf("k%02d", i), fmt.Sprintf("v%02d", i)
		v, ok := visited[k]
		require.True(t, ok, "Range must deliver key %q", k)
		require.Equal(t, wantV, v, "Range delivered wrong value for key %q", k)
	}

	// DeleteFunc(全 true)：一次遍历删净，计数入 Deleted，不入 Expired/Evictions。
	fed := 0
	c.DeleteFunc(func(string, string) bool { fed++; return true })
	require.Equal(t, n, fed, "DeleteFunc callback must run once per entry")
	require.Zero(t, c.Size(), "Size after DeleteFunc(all true)")
	st := c.Stats()
	require.Equal(t, int64(n), st.Deleted, "DeleteFunc removals count as Deleted")
	require.Zero(t, st.Expired, "F11: dataset has no expired entries")
	require.Zero(t, st.Evictions, "F11: dataset has no expired entries")
	require.Zero(t, c.WeightedSize(), "totalCost fully deducted")
	require.True(t, waitFor(func() bool { return rlog.len() == n }, 2*time.Second),
		"OnRemoved(Deleted) delivered %d times, want %d", rlog.len(), n)

	// Close 后仍可用：Range/DeleteFunc 照常，删除记账照常，通知不投递。
	c.Close() // defer 会再次 Close（重复 Close 安全，既有契约）
	c.Set("post1", "a")
	c.Set("post2", "b")
	seen := 0
	c.Range(func(string, string) bool { seen++; return true })
	require.Equal(t, 2, seen, "Range after Close: data plane stays functional")
	c.DeleteFunc(func(string, string) bool { return true })
	require.Zero(t, c.Size(), "deletion still accounted after post-Close DeleteFunc")
	require.Equal(t, int64(n+2), c.Stats().Deleted, "Deleted after post-Close DeleteFunc")
	require.False(t, waitFor(func() bool { return rlog.len() > n }, 200*time.Millisecond),
		"notifications delivered after Close (%d > %d), want none (notifyRemoval closed contract)", rlog.len(), n)
}

// 含过期条目数据集：过期条目不进回调、计 Expired 不计 Deleted；
// Range 访问计数 == Size() − 过期条目数；OnRemoved(Expired) 照常投递一次；
// totalCost/items 回收记账照常；全程 quiet（Hits/Misses 恒 0）。
func TestRangeSkipsExpiredEntries(t *testing.T) {
	rlog := &removalLog[string, string]{}
	c := New[string, string](Options[string, string]{Shards: 1, OnRemoved: rlog.record})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now
	s := c.shards[0]

	c.Set("live1", "a")
	c.Set("live2", "b")
	c.SetWithTTL("dying", "c", time.Minute)
	// 装配自检：条目与 totalCost 就位。
	require.Equal(t, 3, c.Size(), "setup: Size")
	require.Equal(t, int64(3), c.totalCost.Load(), "setup: totalCost")

	fc.Advance(2 * time.Minute)
	// janitor 已停、无惰性回收发生前：Size 仍计过期条目；Range 只访问未过期条目。
	require.Equal(t, 3, c.Size(), "unreclaimed expired still counted, 01 §3.3")
	visited := map[string]string{}
	c.Range(func(k, v string) bool { visited[k] = v; return true })
	require.Len(t, visited, 2, "Range visited entries %v, want 2 == Size(3) - expired(1)", visited)
	_, dyingVisited := visited["dying"]
	require.False(t, dyingVisited, "expired entry must not enter the Range callback")
	require.Equal(t, "a", visited["live1"], "Range delivered wrong values: %v", visited)
	require.Equal(t, "b", visited["live2"], "Range delivered wrong values: %v", visited)

	st := c.Stats()
	require.Equal(t, int64(1), st.Expired, "lazy reclaim during Range")
	require.Equal(t, int64(1), st.Evictions, "lazy reclaim during Range")
	require.Zero(t, st.Deleted, "expired counts as Expired not Deleted, 04 §1.3-4")
	require.Zero(t, st.Hits, "Range must be quiet")
	require.Zero(t, st.Misses, "Range must be quiet")
	require.NotContains(t, s.items, c.hashFn("dying"), "expired entry must be reclaimed from items during Range")
	require.Equal(t, int64(2), c.totalCost.Load(), "totalCost after reclaim")
	require.Equal(t, 2, c.Size(), "Size after reclaim")
	require.True(t, waitFor(func() bool { return rlog.len() == 1 }, 2*time.Second),
		"OnRemoved(Expired) delivered %d times, want exactly 1", rlog.len())
	require.Equal(t, removalEvent[string, string]{key: "dying", value: "c", cause: RemovalCauseExpired},
		rlog.snapshot()[0], "OnRemoved event mismatch")
}

// 条件删除：谓词只删匹配项；不匹配项的值和 SLRU 位置不变
// （白盒：三段 keyHash 序列过滤后保序、被删节点 segReleased 终态）；
// 删除记账入 Deleted，OnRemoved(Deleted) 逐键投递。
func TestDeleteFuncRemovesMatchedKeepsUnmatched(t *testing.T) {
	rlog := &removalLog[string, string]{}
	c := New[string, string](Options[string, string]{Shards: 1, MaxCost: 300, OnRemoved: rlog.record})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now
	s := c.shards[0]
	require.Equal(t, uint32(3), s.lists.winCap, "MaxCost=300 layout precondition")

	// 布局：Set 序 m1,s1,m2,s2,s3 → window=[s3,s2,m2]、probation=[s1,m1]；
	// Get(m1) 晋升 protected。匹配项横跨 protected 与 window 两段。
	c.Set("user:1:a", "va") // m1
	c.Set("other:x", "vx")  // s1
	c.Set("user:1:b", "vb") // m2
	c.Set("other:y", "vy")  // s2
	c.Set("other:z", "vz")  // s3
	_, setupOK := c.Get("user:1:a")
	require.True(t, setupOK, "setup: Get(user:1:a) must hit")
	hM1, hM2 := c.hashFn("user:1:a"), c.hashFn("user:1:b")
	hS1, hS2, hS3 := c.hashFn("other:x"), c.hashFn("other:y"), c.hashFn("other:z")
	// 装配自检：段归属符合预期。
	require.Equal(t, segProtected, s.lists.slab[s.items[hM1].idx].segment, "setup: m1 segment must be segProtected")
	require.Equal(t, segWindow, s.lists.slab[s.items[hM2].idx].segment, "setup: m2 segment must be segWindow")
	require.Equal(t, segProbation, s.lists.slab[s.items[hS1].idx].segment, "setup: s1 segment must be segProbation")
	idxM1, idxM2 := s.items[hM1].idx, s.items[hM2].idx
	winBefore := segHashOrder(s, segWindow)
	probBefore := segHashOrder(s, segProbation)

	matched := 0
	c.DeleteFunc(func(k, v string) bool {
		if strings.HasPrefix(k, "user:1:") {
			matched++
			return true
		}
		return false
	})
	require.Equal(t, 2, matched, "DeleteFunc callback must see every live entry")
	require.Equal(t, 3, c.Size(), "Size after DeleteFunc")
	st := c.Stats()
	require.Equal(t, int64(2), st.Deleted, "want Deleted/Expired/Evictions = 2/0/0")
	require.Zero(t, st.Expired, "want Deleted/Expired/Evictions = 2/0/0")
	require.Zero(t, st.Evictions, "want Deleted/Expired/Evictions = 2/0/0")
	require.Equal(t, int64(1), st.Hits, "only the setup Get may count")
	require.Zero(t, st.Misses, "only the setup Get may count")

	// 匹配项：items 移除、节点达 segReleased 终态。
	require.NotContains(t, s.items, hM1, "matched m1 must be removed from items")
	require.NotContains(t, s.items, hM2, "matched m2 must be removed from items")
	require.Equal(t, segReleased, s.lists.slab[idxM1].segment, "m1 node must reach the segReleased terminal state")
	require.Equal(t, segReleased, s.lists.slab[idxM2].segment, "m2 node must reach the segReleased terminal state")

	// 不匹配项：三段序列 == 删除前序列过滤掉匹配项（保序、段归属不变）。
	wantWindow := slices.DeleteFunc(slices.Clone(winBefore), func(h uint64) bool { return h == hM2 })
	require.Equal(t, wantWindow, segHashOrder(s, segWindow), "unmatched entries must keep position")
	require.Equal(t, probBefore, segHashOrder(s, segProbation), "probation order untouched")
	require.Empty(t, segHashOrder(s, segProtected), "protected order must be empty (only m1 was there)")
	// 不匹配项值不变（Peek 校验，quiet 不扰动 SLRU 状态）。
	for k, want := range map[string]string{"other:x": "vx", "other:y": "vy", "other:z": "vz"} {
		v, ok := c.Peek(k)
		require.True(t, ok, "Peek(%q) must hit (unmatched value must be intact)", k)
		require.Equal(t, want, v, "Peek(%q) unmatched value must be intact", k)
	}
	require.Equal(t, int64(3), c.totalCost.Load(), "5 set - 2 deleted")
	require.Equal(t, int64(3), s.costSum, "costSum")
	// 通知：逐键 OnRemoved(Deleted) ×2。
	require.True(t, waitFor(func() bool { return rlog.len() == 2 }, 2*time.Second),
		"OnRemoved(Deleted) delivered %d times, want 2", rlog.len())
	gotKeys := map[string]bool{}
	for _, ev := range rlog.snapshot() {
		require.Equal(t, RemovalCauseDeleted, ev.cause, "event %+v cause, want deleted", ev)
		gotKeys[ev.key] = true
	}
	require.True(t, gotKeys["user:1:a"], "deleted events = %v, want both user:1:a and user:1:b", gotKeys)
	require.True(t, gotKeys["user:1:b"], "deleted events = %v, want both user:1:a and user:1:b", gotKeys)
	// 白盒自检：s2/s3 仍在 window 序列中。
	require.Contains(t, segHashOrder(s, segWindow), hS2, "unmatched s2 must remain in window order")
	require.Contains(t, segHashOrder(s, segWindow), hS3, "unmatched s3 must remain in window order")
}

// 早停：f 第 k 次返回 false → 恰访问 k 条（单分片白盒）；
// 跨分片早停：false 停止整个迭代而非仅当前分片。
func TestRangeEarlyStopVisitsExactlyK(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	const n = 10
	for i := range n {
		c.Set("k"+strconv.Itoa(i), "v")
	}
	require.Equal(t, n, c.Size(), "setup: Size")
	visits := 0
	c.Range(func(string, string) bool {
		visits++
		return visits < 3 // 第 3 次访问返回 false
	})
	require.Equal(t, 3, visits, "single-shard: stop at the k-th false")

	// 跨分片早停：false 终止整个迭代。
	c4 := New[string, string](Options[string, string]{Shards: 4})
	defer c4.Close()
	require.True(t, c4.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	const n4 = 40
	for i := range n4 {
		c4.Set("k"+strconv.Itoa(i), "v")
	}
	// 装配自检：条目确实跨 ≥2 分片。
	shardsWithData := 0
	for _, s := range c4.shards {
		s.mu.Lock()
		empty := len(s.items) == 0
		s.mu.Unlock()
		if !empty {
			shardsWithData++
		}
	}
	require.GreaterOrEqual(t, shardsWithData, 2, "cross-shard stop needs real spread")
	visits4 := 0
	c4.Range(func(string, string) bool {
		visits4++
		return visits4 < 7
	})
	require.Equal(t, 7, visits4, "false must stop the entire iteration, not just one shard")
}

// quiet：Range 全量遍历后 Hits/Misses、逐键 sketch estimate、
// bpw 频率计数、SLRU 三段序列与端点全部不变；DeleteFunc(全 false) 同契约。
// 对照组（普通 Get 必留痕迹）防空转假绿。
func TestRangeIsQuiet(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1, MaxCost: 300})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now
	s := c.shards[0]

	keys := []string{"k0", "k1", "k2", "k3", "k4", "k5"}
	for _, k := range keys {
		c.Set(k, "v-"+k)
	}
	require.Equal(t, len(keys), c.Size(), "setup: Size")

	// 对照组：普通 Get 必须留下可观测痕迹（Hits+1、bpw+1、k1 晋升 protected）。
	hitsBefore := c.Stats().Hits
	bpwBefore := s.bpw.n
	_, controlOK := c.Get("k1")
	require.True(t, controlOK, "control: Get(k1) must hit")
	require.Equal(t, hitsBefore+1, c.Stats().Hits, "control: Hits")
	require.Equal(t, bpwBefore+1, s.bpw.n, "control: bpw.n")
	require.Equal(t, segProtected, s.lists.slab[s.items[c.hashFn("k1")].idx].segment, "control: promotion observable")

	// 预热 sketch：estimate>0 使不变断言非平凡。
	h0 := c.hashFn("k0")
	for range 5 {
		c.sketch.increment(h0)
	}
	require.NotZero(t, c.sketch.estimate(h0), "setup: preheated k0 must have sketch estimate > 0")

	snapshot := func() (Stats, map[string]uint8, uint8, [][]uint64, [6]uint32) {
		est := make(map[string]uint8, len(keys))
		for _, k := range keys {
			est[k] = c.sketch.estimate(c.hashFn(k))
		}
		segs := [][]uint64{
			segHashOrder(s, segWindow),
			segHashOrder(s, segProbation),
			segHashOrder(s, segProtected),
		}
		ends := [6]uint32{
			s.lists.winHead, s.lists.winTail,
			s.lists.probHead, s.lists.probTail,
			s.lists.protHead, s.lists.protTail,
		}
		return c.Stats(), est, s.bpw.n, segs, ends
	}
	statsA, estA, bpwA, segsA, endsA := snapshot()

	// 全量 Range 遍历 + DeleteFunc(全 false)：两者都必须零痕迹。
	visits := 0
	c.Range(func(string, string) bool { visits++; return true })
	require.Equal(t, len(keys), visits, "full traversal self-check")
	c.DeleteFunc(func(string, string) bool { return false })

	statsB, estB, bpwB, segsB, endsB := snapshot()
	require.Equal(t, statsA.Hits, statsB.Hits, "traversal moved Hits: %+v -> %+v", statsA, statsB)
	require.Equal(t, statsA.Misses, statsB.Misses, "traversal moved Misses: %+v -> %+v", statsA, statsB)
	require.Zero(t, statsB.Deleted, "all-false predicate must delete nothing")
	require.Equal(t, bpwA, bpwB, "quiet must not feed frequency")
	for _, k := range keys {
		require.Equal(t, estA[k], estB[k], "sketch estimate(%q) after traversal", k)
	}
	require.Equal(t, segsA[0], segsB[0], "SLRU segment orders moved: %v -> %v", segsA, segsB)
	require.Equal(t, segsA[1], segsB[1], "SLRU segment orders moved: %v -> %v", segsA, segsB)
	require.Equal(t, segsA[2], segsB[2], "SLRU segment orders moved: %v -> %v", segsA, segsB)
	require.Equal(t, endsA, endsB, "segment ends moved")
	require.Equal(t, len(keys), c.Size(), "Size after all-false DeleteFunc")
}

// 并发两段。段 1：全程存在且未删的键必被访问——写者只触 vol:* 命名空间，
// stable:* 键全程存在且无人删除，每次完整 Range 必须见全部 stable 键。
// 段 2 全混合（含 Clear）：race 干净、无死锁。
func TestRangeDeleteFuncConcurrentWithSetDeleteClear(t *testing.T) {
	t.Run("stable keys present throughout must be visited", func(t *testing.T) {
		c := New[string, string](Options[string, string]{Shards: 4})
		defer c.Close()
		const stable = 50
		for i := range stable {
			c.Set("stable:"+strconv.Itoa(i), "s")
		}
		require.Equal(t, stable, c.Size(), "setup: Size")

		stop := make(chan struct{})
		var wg sync.WaitGroup
		finish := sync.OnceFunc(func() { close(stop); wg.Wait() })
		defer finish()
		for w := range 3 {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				for i := 0; ; i++ {
					select {
					case <-stop:
						return
					default:
					}
					k := "vol:" + strconv.Itoa(w) + "-" + strconv.Itoa(i%64)
					switch (w + i) % 3 {
					case 0:
						c.Set(k, "keep")
					case 1:
						c.Set(k, "drop")
						c.Delete(k)
					default:
						// DeleteFunc 谓词只匹配 vol:* 的 "drop" 值，stable 键值恒 "s" 永不匹配。
						c.DeleteFunc(func(_, value string) bool { return value == "drop" })
					}
				}
			}(w)
		}

		// 主 goroutine 连续完整遍历：stable 键全程存在且未删 → 必须全见。
		for r := range 20 {
			seen := 0
			c.Range(func(key, value string) bool {
				if strings.HasPrefix(key, "stable:") && value == "s" {
					seen++
				}
				return true
			})
			require.Equal(t, stable, seen, "Range #%d must visit all stable keys (keys present throughout must be visited)", r)
		}
		finish()
		// 收尾：stable 键仍全在。
		require.GreaterOrEqual(t, c.Size(), stable, "stable keys must survive")
	})

	t.Run("mixed with Clear race clean and deadlock free", func(t *testing.T) {
		c := New[string, string](Options[string, string]{Shards: 4})
		defer c.Close()
		const workers, iterations = 6, 300
		var wg sync.WaitGroup
		start := make(chan struct{})
		for w := range workers {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				<-start // 同步起跑
				for i := range iterations {
					k := "k" + strconv.Itoa((w*iterations+i)%128)
					switch (w + i) % 5 {
					case 0:
						c.Set(k, "v")
					case 1:
						c.Delete(k)
					case 2:
						c.Range(func(string, string) bool { return true })
					case 3:
						c.DeleteFunc(func(_, value string) bool { return value == "v" })
					default:
						if i%50 == 0 {
							c.Clear() // Clear 与遍历交错，只要求 race/死锁安全
						} else {
							c.Set(k+"x", "v")
						}
					}
				}
			}(w)
		}
		close(start)
		wg.Wait() // 全员退出 = 无死锁；-race 抓数据竞争
	})
}

// 零分配：空缓存 Range/DeleteFunc 零堆分配（回调闭包本身的分配归用户）；
// 非空对照同样零分配，且测量循环确曾遍历。
func TestRangeEmptyCacheZeroAllocs(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 4})
	defer c.Close()
	noop := func(string, string) bool { return true }
	assertNoAllocs(t, func() { c.Range(noop) })
	assertNoAllocs(t, func() { c.DeleteFunc(noop) })

	for i := range 8 {
		c.Set("k"+strconv.Itoa(i), "v"+strconv.Itoa(i))
	}
	visits := 0
	counter := func(string, string) bool { visits++; return true }
	assertNoAllocs(t, func() { c.Range(counter) })
	require.GreaterOrEqual(t, visits, 8, "traversal must actually happen")
}
