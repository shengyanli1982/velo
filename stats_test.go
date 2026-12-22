// Stats 快照合约测试：字段映射、零分配快照、并发读写、
// notifier==nil 时 DroppedNotifications 恒 0。

package cache

import (
	"math"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// 验证字段映射：hits/misses/evictions 按分片聚合求和，
// 全局字段 loadOK/loadErr/costPanics 直接读取；
// notifier==nil 时 DroppedNotifications 恒为 0。
func TestStatsFieldMappingNilNotifier(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 2})
	t.Cleanup(c.Close)
	require.Nil(t, c.notifier, "notifier must be nil before T10 wiring")
	c.shards[0].hits.Store(1)
	c.shards[0].misses.Store(1)
	c.shards[1].misses.Store(1)
	c.shards[0].evictions.Store(1)
	c.shards[1].evictions.Store(2)
	c.stats.loadOK.Store(4)
	c.stats.loadErr.Store(5)
	c.stats.costPanics.Store(6)

	got := c.Stats()
	want := Stats{
		Hits:                 1,
		Misses:               2,
		Evictions:            3,
		DroppedNotifications: 0, // notifier==nil → 恒 0
		LoadSuccesses:        4,
		LoadErrors:           5,
		CostFuncPanics:       6,
	}
	require.Equal(t, want, got, "Stats() snapshot mismatch")
}

// notifier 装配后，Stats() 必须透传 notifier.Dropped()。
func TestStatsDroppedNotificationsFromNotifier(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 2})
	t.Cleanup(c.Close)

	// 阻塞回调占住 consumer，灌满队列后溢出 7 条计入 dropped。
	release := make(chan struct{})
	started := make(chan struct{})
	var once sync.Once
	n := newRemovalNotifier[string, string](func(string, string, RemovalCause) {
		once.Do(func() { close(started) })
		<-release
	}, logr.Discard())
	c.notifier = n
	t.Cleanup(func() {
		close(release)
		n.drainStop(5 * time.Second)
	})

	n.notify("first", "v", RemovalCauseDeleted)
	<-started
	const overflow = 7
	for range notifyQueueCap + overflow {
		n.notify("k", "v", RemovalCauseEvicted)
	}
	require.Equal(t, int64(overflow), c.Stats().DroppedNotifications, "queue overflow must count into DroppedNotifications")
}

// 零分配快照：testing.AllocsPerRun == 0，
// 聚合遍历分片求和仍零分配。
func TestStatsSnapshotZeroAllocs(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 2})
	t.Cleanup(c.Close)
	c.shards[0].hits.Store(42)

	var sink Stats
	assertNoAllocs(t, func() { sink = c.Stats() })
	require.Equal(t, int64(42), sink.Hits, "sink must carry the aggregated Hits")
}

// 并发读写（race 零告警）：多写者并发递增分片计数器 + 读者并发取快照，
// WaitGroup 同步起跑保证真实并发，终态计数逐项精确。
func TestStatsConcurrentReadWrite(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 2})
	t.Cleanup(c.Close)

	const writers, readers, iterations = 4, 2, 2000
	var wg sync.WaitGroup
	start := make(chan struct{})
	for w := range writers {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			<-start
			s := c.shards[w%len(c.shards)]
			for range iterations {
				s.hits.Add(1)
				s.misses.Add(2)
				s.evictions.Add(3)
				c.stats.loadOK.Add(4)
				c.stats.loadErr.Add(5)
				c.stats.costPanics.Add(6)
			}
		}(w)
	}
	for range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range iterations {
				s := c.Stats() // 与写者并发：race 检测器保证原子性
				// 子 goroutine 内禁用 require（FailNow 仅限测试 goroutine），
				// 改用 assert + return。
				if !assert.GreaterOrEqual(t, s.Hits, int64(0), "negative Hits in snapshot") {
					return
				}
			}
		}()
	}
	close(start)
	wg.Wait()

	got := c.Stats()
	want := Stats{
		Hits:           writers * iterations,
		Misses:         2 * writers * iterations,
		Evictions:      3 * writers * iterations,
		LoadSuccesses:  4 * writers * iterations,
		LoadErrors:     5 * writers * iterations,
		CostFuncPanics: 6 * writers * iterations,
	}
	require.Equal(t, want, got, "aggregated Stats() mismatch")
}

// 并发正确性：多 goroutine 经 Get 路径混合命中/未命中后，
// Stats() 聚合的 Hits+Misses 必须恰好等于总操作数，计数不重不漏。
// 键空间前半预填（命中）、后半不填（未命中），worker 取模遍历全键空间，
// 跨多分片并发计数。
func TestStatsHitsMissesSumConcurrentGet(t *testing.T) {
	const keys = 512
	const workers = 8
	const opsPerWorker = 2000
	c := New[string, string](Options[string, string]{Shards: 16})
	t.Cleanup(c.Close)
	// 预填前半键空间：DefaultTTL=0、MaxCost=0，Get 全程纯计数。
	for i := range keys / 2 {
		c.Set(strconv.Itoa(i), "v")
	}

	var wg sync.WaitGroup
	start := make(chan struct{})
	for w := range workers {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			<-start
			for i := range opsPerWorker {
				c.Get(strconv.Itoa((w*opsPerWorker + i) % keys))
			}
		}(w)
	}
	close(start)
	wg.Wait()

	got := c.Stats()
	require.Equal(t, int64(workers*opsPerWorker), got.Hits+got.Misses,
		"no lost or double counting across shards")
	// 命中/未命中混合防退化：单侧为零会使总数断言失去意义。
	require.NotZero(t, got.Hits, "expected a hit/miss mix")
	require.NotZero(t, got.Misses, "expected a hit/miss mix")
}

// Stats() 的 ttlSum int64 累加溢出回归：saturatingExpireAt 允许
// expireAt=MaxInt64，两个分片各含一条极大 TTL 条目时累加回绕为负，
// AvgTTL 报告负值。修复为 float64 累加（不回绕，零分配不变）。
func TestStatsAvgTTLSumDoesNotOverflowInt64(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 2})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed before white-box clock injection")
	const base = 1_700_000_000_000_000_000
	fc := newFakeClock(base)
	c.now = fc.Now

	// 两分片各注入一条饱和 TTL 条目（ttl=MaxInt64），
	// 两条剩余 TTL 之和超过 MaxInt64 触发 int64 回绕。
	for shardIdx := range 2 {
		var key string
		for i := 0; ; i++ {
			k := "ovf-" + strconv.Itoa(shardIdx) + "-" + strconv.Itoa(i)
			if int(c.hashFn(k)&c.shardMask) == shardIdx {
				key = k
				break
			}
		}
		c.SetWithTTL(key, "v", time.Duration(math.MaxInt64))
	}

	// 假时钟冻结驱动 sampleTTL 收敛：2% 权重 EMA，300 pass 后
	// avgTTLEMA 逼近剩余 TTL。时钟不推进，时间硬钳不触发。
	for range 300 {
		c.sampleExpired()
	}
	for i, s := range c.shards {
		require.Positive(t, s.avgTTLEMA.Load(), "shard %d avgTTLEMA must converge positive (fixture must saturate each shard)", i)
	}

	// 修复前：ttlSum int64 累加 1.5e19 回绕为负 → AvgTTL ≈ -1.7e18 ns。
	// 修复后：float64 累加 → AvgTTL = 均值 ∈ (0, 单分片剩余 TTL 上界]。
	st := c.Stats()
	require.Positive(t, st.AvgTTL, "int64 accumulation must not wrap around on two saturated-TTL shards")
	remainUpper := time.Duration(math.MaxInt64 - base)
	require.LessOrEqual(t, st.AvgTTL, remainUpper,
		"AvgTTL exceeds the per-entry remaining TTL upper bound %v (EMA convex-combination property)", remainUpper)
}
