// T9 · statsCounters/Stats 快照合约测试。计数接线已由 T10 落地，
// 本文件白盒直接驱动 counters 验证：字段映射、零分配快照、并发读写、
// notifier==nil 时 DroppedNotifications 恒 0。

package cache

import (
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
)

// 字段映射（handoff 验收：计数语义单测——直接驱动 counters）+
// notifier==nil → DroppedNotifications==0（T10 装配前的契约行为）。
// C-5 重基线（ERC Wave 2）：hits/misses/evictions 下放 per-shard——白盒
// 注入改走分片字段并跨分片分布（顺带钉住聚合求和），全局侧仅剩
// loadOK/loadErr/costPanics。
func TestStatsFieldMappingNilNotifier(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 2})
	t.Cleanup(c.Close)
	if c.notifier != nil {
		t.Fatal("notifier must be nil before T10 wiring")
	}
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
	if got != want {
		t.Fatalf("Stats() = %+v, want %+v", got, want)
	}
}

// DroppedNotifications 取值路径：notifier 装配后（此处白盒赋值模拟 T10
// 的 New 装配）Stats() 必须透传 notifier.Dropped()。
func TestStatsDroppedNotificationsFromNotifier(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 2})
	t.Cleanup(c.Close)

	// 阻塞回调占住 consumer → 灌满队列 → 溢出 7 条计入 dropped。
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
	if got := c.Stats().DroppedNotifications; got != overflow {
		t.Fatalf("DroppedNotifications = %d, want %d", got, overflow)
	}
}

// 零分配快照（handoff 验收：testing.AllocsPerRun == 0 allocs）。C-5 后
// 聚合遍历 c.shards 求和仍零分配（切片 range 无分配）。
func TestStatsSnapshotZeroAllocs(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 2})
	t.Cleanup(c.Close)
	c.shards[0].hits.Store(42)

	var sink Stats
	assertNoAllocs(t, func() { sink = c.Stats() })
	if sink.Hits != 42 {
		t.Fatalf("sink.Hits = %d, want 42", sink.Hits)
	}
}

// 并发读写（handoff 验收：race 零告警）：多写者原子递增 + 读者并发取
// 快照（WaitGroup 同步起跑，真正并发）；终态计数逐项精确。C-5 重基线：
// hits/misses/evictions 的写者改为并发写各自分片的本地计数器（分片 2 个
// < 写者 4 个 → 同分片多核写者并存，覆盖跨核争用形态），聚合终态与旧
// 全局口径逐项一致。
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
				if s.Hits < 0 {
					t.Error("negative Hits in snapshot")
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
	if got != want {
		t.Fatalf("Stats() = %+v, want %+v", got, want)
	}
}

// C-5 并发正确性（ERC Wave 2 验收项）：多 goroutine 经生产 Get 路径混合
// 命中/未命中后，Stats() 聚合的 Hits+Misses 必须恰好等于总操作数——
// per-shard 下放后计数不重不漏（每次 Get 恰命中一个分片的一个计数器）。
// WaitGroup + start channel 同步起跑构造真实并发（项目并发测试纪律，
// 禁止固定 sleep 断言）；终态读取在 wg.Wait() 的 happens-before 之后。
// 键空间前半预填（命中）、后半不填（未命中），worker 从各自偏移取模
// 遍历全键空间——命中/未命中交错且跨多分片并发计数（16 分片）。
func TestStatsHitsMissesSumConcurrentGet(t *testing.T) {
	const keys = 512
	const workers = 8
	const opsPerWorker = 2000
	c := New[string, string](Options[string, string]{Shards: 16})
	t.Cleanup(c.Close)
	// 预填前半键空间：DefaultTTL=0（无惰性过期）、MaxCost=0（不执法）、
	// 容量远不满——Evictions 与本测试无关，Get 全程纯计数。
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
	if total := got.Hits + got.Misses; total != workers*opsPerWorker {
		t.Fatalf("Hits(%d) + Misses(%d) = %d, want %d (no lost or double counting across shards)",
			got.Hits, got.Misses, total, workers*opsPerWorker)
	}
	// 命中/未命中混合防退化：单侧为零会使总数断言失去意义。
	if got.Hits == 0 || got.Misses == 0 {
		t.Fatalf("expected a hit/miss mix, got hits=%d misses=%d", got.Hits, got.Misses)
	}
}
