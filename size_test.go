// Size / WeightedSize 契约测试：条目数跟踪、WeightedSize 与成本记账一致
// （覆写/Delete/淘汰/过期后）、含未回收过期条目的 DBSIZE 口径、零分配、
// 并发 -race 干净。

package cache

import (
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// 无并发：写入 N 条 → Size()==N；Delete k 条 → N-k；
// 删除不存在键不改变 Size；Clear → 0。
func TestSizeTracksSetDeleteClear(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 4})
	defer c.Close()

	const n = 64
	for i := range n {
		c.Set("k"+strconv.Itoa(i), "v")
	}
	require.Equal(t, n, c.Size(), "Size() after %d sets", n)

	const del = 24
	for i := range del {
		c.Delete("k" + strconv.Itoa(i))
	}
	require.Equal(t, n-del, c.Size(), "Size() after %d deletes", del)

	c.Delete("absent")
	require.Equal(t, n-del, c.Size(), "Size() after deleting absent key")

	c.Clear()
	require.Zero(t, c.Size(), "Size() after Clear")
}

// 自定义 CostFunc 下 WeightedSize == Σcost；覆写/Delete/预算淘汰/惰性过期
// 之后与逐项成本求和、totalCost 三方一致——钉住各记账路径无漂移。
func TestWeightedSizeMatchesTotalCost(t *testing.T) {
	c := New[string, string](Options[string, string]{
		Shards:   1,
		MaxCost:  100,
		CostFunc: func(k, v string) int64 { return int64(len(v)) },
	})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now

	check := func(step string) {
		t.Helper()
		var sum int64
		for _, s := range c.shards {
			for _, e := range s.items {
				sum += e.cost
			}
		}
		require.Equal(t, sum, c.WeightedSize(), "%s: WeightedSize() must equal sum of entry costs", step)
		require.Equal(t, sum, c.totalCost.Load(), "%s: totalCost must equal sum of entry costs", step)
	}

	// 初始写入：cost 1..10，Σ=55（< budget 100，无淘汰）
	for i := range 10 {
		c.Set("k"+strconv.Itoa(i), strings.Repeat("v", i+1))
	}
	check("after initial sets")

	// 覆写：delta 记账
	c.Set("k3", strings.Repeat("v", 30))
	check("after overwrite")

	// Delete
	c.Delete("k5")
	check("after delete")

	// 预算淘汰：大值写入触发 enforceBudget
	c.Set("big", strings.Repeat("v", 60))
	check("after budget eviction")
	require.NotZero(t, c.Stats().Evictions, "setup must trigger at least one budget eviction")

	// 过期：假时钟推进后 Get 惰性回收
	c.SetWithTTL("ttl", strings.Repeat("v", 7), time.Minute)
	check("after ttl set")
	fc.Advance(2 * time.Minute)
	_, ok := c.Get("ttl")
	require.False(t, ok, "ttl entry must be lazily expired")
	check("after lazy expiry")
}

// 过期口径：短 TTL 条目到期后、回收前，Size 仍计入（物理条目数，DBSIZE
// 对齐）；Get 触发惰性过期后减 1。全程假时钟 + 停 janitor，无真实 sleep。
func TestSizeCountsUnreclaimedExpiredEntries(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now

	c.Set("live", "v")
	c.SetWithTTL("dying", "v", time.Minute)
	require.Equal(t, 2, c.Size(), "Size() before expiry")

	fc.Advance(2 * time.Minute)
	// 已过期未回收：物理仍在，Size 仍计入
	require.Equal(t, 2, c.Size(), "Size() with unreclaimed expired entry")

	// Get 触发惰性过期 → 减 1
	_, ok := c.Get("dying")
	require.False(t, ok, "expired entry must miss")
	require.Equal(t, 1, c.Size(), "Size() after lazy expiry")
}

// 零分配：Size() 与 WeightedSize() 均不产生堆分配（NFR 观测路径不产生垃圾）。
func TestSizeWeightedSizeZeroAllocs(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 4})
	defer c.Close()
	for i := range 16 {
		c.Set("k"+strconv.Itoa(i), "v")
	}

	var sizeSink int
	assertNoAllocs(t, func() { sizeSink = c.Size() })
	var weightedSink int64
	assertNoAllocs(t, func() { weightedSink = c.WeightedSize() })
	require.Equal(t, 16, sizeSink, "sizeSink")
	require.Equal(t, int64(16), weightedSink, "weightedSink (default cost 1 per entry)")
}

// 并发 -race 干净：写者/删除者/读者（Size/WeightedSize/Get）并发同步起跑；
// 终态收敛精确断言（种子键全删、写者键全存活：无淘汰、无 TTL）。
func TestSizeConcurrentAccessRaceClean(t *testing.T) {
	c := New[string, int](Options[string, int]{Shards: 4})
	defer c.Close()

	const seeded = 100
	for i := range seeded {
		c.Set("seed"+strconv.Itoa(i), i)
	}

	const writers, perWriter, readers = 4, 250, 2
	var wg sync.WaitGroup
	start := make(chan struct{})
	for w := range writers {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			<-start
			for i := range perWriter {
				c.Set("w"+strconv.Itoa(w)+"k"+strconv.Itoa(i), i)
			}
		}(w)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for i := range seeded {
			c.Delete("seed" + strconv.Itoa(i))
		}
	}()
	for range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := range perWriter {
				n := c.Size()
				if !assert.GreaterOrEqual(t, n, 0, "Size() must not be negative") {
					return
				}
				ws := c.WeightedSize()
				if !assert.GreaterOrEqual(t, ws, int64(0), "WeightedSize() must not be negative") {
					return
				}
				c.Get("w0k" + strconv.Itoa(i))
			}
		}()
	}
	close(start)
	wg.Wait()

	require.Equal(t, writers*perWriter, c.Size(), "final Size()")
	require.Equal(t, int64(writers*perWriter), c.WeightedSize(), "final WeightedSize()")
}
