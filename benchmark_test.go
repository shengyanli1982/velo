package cache

import (
	"context"
	"encoding/binary"
	"fmt"
	"hash/maphash"
	"math"
	"math/bits"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// benchSink 防止基准测试的查找结果被死代码消除。
var benchSink atomic.Uint64

// benchKey 构造一个贴近真实的约 36 字节字符串键。
func benchKey(i int) string {
	return "user:profile:settings:" + strconv.Itoa(i) + ":region:v2"
}

// BenchmarkGetHit 以 1 万个预填充的字符串键度量 Get 命中路径。
// 预期 0 allocs/op。
func BenchmarkGetHit(b *testing.B) {
	logBenchEnv(b)
	const numKeys = 10_000
	c := New[string, string](Options[string, string]{Shards: 16})
	defer c.Close()
	keys := make([]string, numKeys)
	for i := range keys {
		keys[i] = benchKey(i)
		c.Set(keys[i], "value-"+keys[i])
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := c.Get(keys[i%numKeys]); !ok {
			b.Fatal("expected hit")
		}
	}
}

// BenchmarkGetHitInt 是零分配命中门禁的 K=int 实例化版本。
func BenchmarkGetHitInt(b *testing.B) {
	logBenchEnv(b)
	const numKeys = 10_000
	c := New[int, int](Options[int, int]{Shards: 16})
	defer c.Close()
	for i := 0; i < numKeys; i++ {
		c.Set(i, i*3)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := c.Get(i % numKeys); !ok {
			b.Fatal("expected hit")
		}
	}
}

// ---------------------------------------------------------------------------
// 写路径与观测面验收：
//   - BenchmarkSet：冷启动预填空缓存 + 已填半满两种形态，验证 Set 热路径
//     （maintain 准入 + enforceBudget 预算淘汰）0 allocs；
//   - BenchmarkSetHookNil vs BenchmarkSetHookNonNil：OnRemoved nil vs 非 nil
//     同负载对照，量化通知机制在写路径的全部开销；
//   - BenchmarkStats：Stats() 快照读取成本（预期 0 allocs、ns 级）。
// ---------------------------------------------------------------------------

const (
	// setBenchMaxCost 使 16 分片的每分片预算 = (100000-1)/16+1 = 6250
	// （默认 CostFunc 每条目成本 1）；淘汰容量与预算同源——deriveCapacity
	// 给出每分片淘汰槽位，与模拟器 perCap=totalCap/shards 口径同构。
	// 稳态 churn 下每次 Set 都完整走过 maintain（window 溢出 → 准入分派）
	// 与 enforceBudget（costSum 超预算 → budgetVictim 频率比较淘汰）两条
	// 写路径分支。
	setBenchMaxCost = 100_000
	// setBenchPool 为预构建键池（3× 容量）：池大于容量保证稳态是「新键
	// 插入 + 淘汰」churn；键在回绕重设前早已被逐出，循环体内每次 Set 都是
	// 真实插入（而非同键覆写），归因干净。
	setBenchPool = 300_000
	// setBenchPrefill 是 half-full 形态的预填量 = 预算的一半。
	setBenchPrefill = setBenchMaxCost / 2
	// benchSetValue 是预构建常量写值：循环体零分配，allocs/op 全部归因于
	// Set 路径本身。
	benchSetValue = "value-for-benchmark-set"
)

// buildBenchKeys 预构建 n 个 ~36 字节字符串键，供写路径基准在计时循环外
// 一次性准备，保证循环体零键分配。
func buildBenchKeys(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = benchKey(i)
	}
	return keys
}

// runSetBench 是 BenchmarkSet 的共用驱动。halfFull=false：空缓存冷启动；
// halfFull=true：先预填一半预算再计时，且 churn 只用未预填的键区段（保证
// 每次 Set 都是新键插入）。两种形态同 Options、同稳态，仅起点不同，可横向
// 对照。
func runSetBench(b *testing.B, halfFull bool) {
	logBenchEnv(b)
	c := New[string, string](Options[string, string]{
		MaxCost: setBenchMaxCost,
		Shards:  16,
	})
	defer c.Close()
	keys := buildBenchKeys(setBenchPool)
	pool := keys
	if halfFull {
		for i := range setBenchPrefill {
			c.Set(keys[i], benchSetValue)
		}
		pool = keys[setBenchPrefill:] // churn 只用未预填键：全程新键插入
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Set(pool[i%len(pool)], benchSetValue)
	}
	b.StopTimer()
	// 路径覆盖自检：Evictions 非零即证明 maintain/enforceBudget 的淘汰
	// 分支实际发生，而非只走了插入快路径。
	b.Logf("evictions=%d (steady-state churn: each Set = insert + maintain + enforceBudget)",
		c.Stats().Evictions)
}

// BenchmarkSet 度量 Set 写路径 allocs/op 与 ns/op。预期 0 allocs/op：
// Set 路径的 maintain emit 闭包与 sk.estimate 方法值均不逃逸（栈分配），
// map/slab 稳态复用；冷启动段的增长分配被 b.N 摊薄为 0。
// 若实测非 0，如实归因（禁止反向修改生产代码迁就）。
func BenchmarkSet(b *testing.B) {
	b.Run("empty-cache", func(b *testing.B) { runSetBench(b, false) })
	b.Run("half-full", func(b *testing.B) { runSetBench(b, true) })
}

// runSetHookBench 是 BenchmarkSetHookNil / BenchmarkSetHookNonNil 的共用
// 驱动：除 OnRemoved 外 Options、键池、负载完全一致（稳态超预算 churn，
// 每次 Set 经 enforceBudget 淘汰 ~1 条目 → ~1 次 Evicted 通知），保证对照
// 的唯一变量是通知机制本身。
//
// 非 nil 侧的队列满（dropped）说明：通知队列为有界 1024，生产速率超过
// consumer goroutine 消费速率时队列满 → 非阻塞 select 走 default 丢弃并
// 计数 dropped。这是设计内的 best-effort 语义，不影响 benchmark 有效性：
// 本对照度量的是生产侧（Set 调用点）的入队开销，丢弃只说明 consumer 未
// 跟上，入队路径成本已如实计入 ns/op。
func runSetHookBench(b *testing.B, onRemoved func(string, string, RemovalCause)) {
	logBenchEnv(b)
	c := New[string, string](Options[string, string]{
		MaxCost:   setBenchMaxCost,
		Shards:    16,
		OnRemoved: onRemoved,
	})
	defer c.Close()
	keys := buildBenchKeys(setBenchPool)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Set(keys[i%setBenchPool], benchSetValue)
	}
	b.StopTimer()
	s := c.Stats()
	b.Logf("evictions=%d droppedNotifications=%d (nil-hook: notifier absent, dropped always 0)",
		s.Evictions, s.DroppedNotifications)
}

// BenchmarkSetHookNil 是对照基线：OnRemoved=nil → notifier 不装配（零队列、
// 零 goroutine），每次淘汰仅剩 notifyRemoval 入口一次 nil 判定。
func BenchmarkSetHookNil(b *testing.B) {
	runSetHookBench(b, nil)
}

// BenchmarkSetHookNonNil 是对照实验组：OnRemoved 为空函数体 → notifier 装配
// （有界队列 + consumer goroutine），每次淘汰在分片锁内支付入队开销。
// 与 BenchmarkSetHookNil 的 ns/op 差 = 通知机制在写路径的全部成本。
func BenchmarkSetHookNonNil(b *testing.B) {
	runSetHookBench(b, func(string, string, RemovalCause) {})
}

// BenchmarkStats 度量 Stats() 快照读取成本：逐字段 atomic Load（7×int64）+
// 结构体值拷贝返回，预期 0 allocs、ns 级。计数器经预填与命中/未命中流量置
// 为非零（贴近生产形态）。benchSink 累加防死代码消除。
func BenchmarkStats(b *testing.B) {
	logBenchEnv(b)
	const numKeys = 10_000
	c := New[string, string](Options[string, string]{Shards: 16})
	defer c.Close()
	keys := buildBenchKeys(numKeys)
	for _, k := range keys {
		c.Set(k, benchSetValue)
	}
	for i := 0; i < numKeys; i += 2 {
		c.Get(keys[i]) // 命中流量：Hits 计数非零
	}
	c.Get("benchmark-stats-absent-key") // 未命中流量：Misses 计数非零
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s := c.Stats()
		benchSink.Add(uint64(s.Hits))
	}
}

// 下面两个基准测试用于隔离验证"一次哈希、两处使用"决策：
//
//   - BenchmarkHashReuse 由每次请求的单次 xxhash64 同时导出 shard 下标
//     （低位）与 map/sketch 键哈希（全值）。
//   - BenchmarkMaphashSeparate 建模备选设计：路由需要一次独立的全串哈希
//     （maphash.String，标准库中最快的选项），叠加在 sketch/淘汰结构身份
//     所必需的 xxhash64 keyHash 之上。
//
// 门禁：HashReuse 的中位数必须比 MaphashSeparate 快 >= 3ns/op，且两者
// 都必须报告 0 allocs/op（经由 RunParallel 的 16 个 goroutine，-count=5）。
// maphash 仅用于本基准测试；生产代码不得导入。
//
// 机制说明（实测于 darwin/arm64、Apple M1 Max、go1.26.11、约 36B 键）：
// 下方按规格形态实现的基准运行于延迟链机制——每个 goroutine 都是一条串行
// 依赖链（string load -> hash -> shard slice -> map header -> bucket ->
// compare）。在该机制下，独立 maphash 设计可以提前约 5ns 启动内存追逐，
// 从而掩盖其额外的一次全串哈希，并反转门禁预期。下方的 *Throughput 变体
// 打满内存级并行（每次迭代 4 个独立键），度量的才是总工作量机制：在该
// 机制下，省去的第二次全串哈希体现为每次操作的节省（36B 键实测 +2.75ns，
// 且随键长增长）。两种机制的结果均作为证据上报。

func BenchmarkHashReuse(b *testing.B) {
	const numShards = 16
	const numKeys = 10_000
	keys := make([]string, numKeys)
	tables := make([]map[uint64]uint64, numShards)
	for i := range tables {
		tables[i] = make(map[uint64]uint64, numKeys/numShards)
	}
	for i := range keys {
		keys[i] = benchKey(i)
		h := xxhash.Sum64String(keys[i])
		tables[h&(numShards-1)][h] = uint64(i) // 双用：低位选分片 + 全值作 map 键
	}
	mask := uint64(numShards - 1)

	old := runtime.GOMAXPROCS(16)
	defer runtime.GOMAXPROCS(old)
	logBenchEnv(b) // 置于覆写后，记录运行期实际生效的 GOMAXPROCS=16
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var sink uint64
		i := 0
		for pb.Next() {
			h := xxhash.Sum64String(keys[i]) // 单次全串哈希
			i++
			if i == numKeys {
				i = 0
			}
			if v, ok := tables[h&mask][h]; ok {
				sink += v
			}
		}
		benchSink.Add(sink)
	})
}

func BenchmarkMaphashSeparate(b *testing.B) {
	const numShards = 16
	const numKeys = 10_000
	seed := maphash.MakeSeed()
	keys := make([]string, numKeys)
	tables := make([]map[uint64]uint64, numShards)
	for i := range tables {
		tables[i] = make(map[uint64]uint64, numKeys/numShards)
	}
	for i := range keys {
		keys[i] = benchKey(i)
		h := xxhash.Sum64String(keys[i]) // keyHash 身份（sketch/淘汰结构必需，跨进程稳定）
		hs := maphash.String(seed, keys[i])
		tables[hs&(numShards-1)][h] = uint64(i) // 定位走独立 maphash
	}
	mask := uint64(numShards - 1)

	old := runtime.GOMAXPROCS(16)
	defer runtime.GOMAXPROCS(old)
	logBenchEnv(b) // 置于覆写后，记录运行期实际生效的 GOMAXPROCS=16
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var sink uint64
		i := 0
		for pb.Next() {
			k := keys[i]
			i++
			if i == numKeys {
				i = 0
			}
			h := xxhash.Sum64String(k)    // 第 1 次全串哈希：keyHash
			hs := maphash.String(seed, k) // 第 2 次全串哈希：独立定位
			if v, ok := tables[hs&mask][h]; ok {
				sink += v
			}
		}
		benchSink.Add(sink)
	})
}

// *Throughput 变体是补充性的根因证据：每次迭代处理 4 个相互独立的键，使
// 内存追逐相互重叠，度量结果反映每次操作的总工作量（即饱和缓存服务器所
// 经历的吞吐机制）。报告的 ns/op 覆盖 4 次查找——除以 4 即得单次查找成本。

func BenchmarkHashReuseThroughput(b *testing.B) {
	const numShards = 16
	const numKeys = 10_000
	keys := make([]string, numKeys)
	tables := make([]map[uint64]uint64, numShards)
	for i := range tables {
		tables[i] = make(map[uint64]uint64, numKeys/numShards)
	}
	for i := range keys {
		keys[i] = benchKey(i)
		h := xxhash.Sum64String(keys[i])
		tables[h&(numShards-1)][h] = uint64(i)
	}
	mask := uint64(numShards - 1)

	old := runtime.GOMAXPROCS(16)
	defer runtime.GOMAXPROCS(old)
	logBenchEnv(b) // 置于覆写后，记录运行期实际生效的 GOMAXPROCS=16
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var sink uint64
		i := 0
		for pb.Next() {
			h0 := xxhash.Sum64String(keys[i])
			h1 := xxhash.Sum64String(keys[i+1])
			h2 := xxhash.Sum64String(keys[i+2])
			h3 := xxhash.Sum64String(keys[i+3])
			i += 4
			if i >= numKeys-4 {
				i = 0
			}
			if v, ok := tables[h0&mask][h0]; ok {
				sink += v
			}
			if v, ok := tables[h1&mask][h1]; ok {
				sink += v
			}
			if v, ok := tables[h2&mask][h2]; ok {
				sink += v
			}
			if v, ok := tables[h3&mask][h3]; ok {
				sink += v
			}
		}
		benchSink.Add(sink)
	})
}

func BenchmarkMaphashSeparateThroughput(b *testing.B) {
	const numShards = 16
	const numKeys = 10_000
	seed := maphash.MakeSeed()
	keys := make([]string, numKeys)
	tables := make([]map[uint64]uint64, numShards)
	for i := range tables {
		tables[i] = make(map[uint64]uint64, numKeys/numShards)
	}
	for i := range keys {
		keys[i] = benchKey(i)
		h := xxhash.Sum64String(keys[i])
		hs := maphash.String(seed, keys[i])
		tables[hs&(numShards-1)][h] = uint64(i)
	}
	mask := uint64(numShards - 1)

	old := runtime.GOMAXPROCS(16)
	defer runtime.GOMAXPROCS(old)
	logBenchEnv(b) // 置于覆写后，记录运行期实际生效的 GOMAXPROCS=16
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var sink uint64
		i := 0
		for pb.Next() {
			k0, k1, k2, k3 := keys[i], keys[i+1], keys[i+2], keys[i+3]
			i += 4
			if i >= numKeys-4 {
				i = 0
			}
			h0, h1 := xxhash.Sum64String(k0), xxhash.Sum64String(k1)
			h2, h3 := xxhash.Sum64String(k2), xxhash.Sum64String(k3)
			m0, m1 := maphash.String(seed, k0), maphash.String(seed, k1)
			m2, m3 := maphash.String(seed, k2), maphash.String(seed, k3)
			if v, ok := tables[m0&mask][h0]; ok {
				sink += v
			}
			if v, ok := tables[m1&mask][h1]; ok {
				sink += v
			}
			if v, ok := tables[m2&mask][h2]; ok {
				sink += v
			}
			if v, ok := tables[m3&mask][h3]; ok {
				sink += v
			}
		}
		benchSink.Add(sink)
	})
}

// ---------------------------------------------------------------------------
// H1 门禁：组件级命中率模拟。
// 三方对照：A3（16 虚拟分片 evictLists + 全局 sketch）vs 全局 W-TinyLFU
// （单 lists 容量=总容量 + 同规格 sketch，Caffeine/otter 范式）vs 纯 LRU
// （单 lists + maintain(nil)，即回退预案开关）；另测分片敏感度 S∈{8,64}
// 与 Zipf 0.8/1.2 信息组（选测项，只报数字不断言）。
// 铁律：模拟器只驱动已合并的真实组件（evictLists/sketch/bpWrapper），
// 禁止在 sim 内重写淘汰算法——否则门禁失效。
// ---------------------------------------------------------------------------

const (
	h1Capacity = uint32(100_000)   // 总容量
	h1Pool     = uint64(1_000_000) // key 池
	h1WarmupX  = 20                // warm-up = 20×容量
	h1MeasureX = 50                // 测量窗口 = 50×容量
	h1Seeds    = 5                 // 5 种子取中位数并全量报告
	h1SeedBase = int64(0x5EED)     // 确定性种子基：seed_i = h1SeedBase + i
)

// 门禁阈值。数字 FAIL 时只输出结构化结果，不 panic、不调参救数。
const (
	h1GateMinHit     = 0.78 // Zipf(1.0) A3 命中率 ≥78%
	h1GateGlobalPct  = 0.97 // A3 ≥ 97% × 全局 W-TinyLFU
	h1GateLRUDeltaPP = 2.0  // A3 ≥ 纯 LRU + 2pp
	h1GateShardPP    = 2.0  // 分片敏感度 |S8 − S64| ≤ 2pp
)

// logBenchEnv 输出环境标注（记录 Go 版本/核数/GOGC/GOMEMLIMIT 保证可复现）。
// 读取手法：SetGCPercent(-1)/SetMemoryLimit(-1) 返回当前生效值后原样恢复，
// 瞬时副作用可忽略。
func logBenchEnv(tb testing.TB) {
	tb.Helper()
	gogc := debug.SetGCPercent(-1)
	debug.SetGCPercent(gogc)
	memLimit := debug.SetMemoryLimit(-1)
	debug.SetMemoryLimit(memLimit)
	memLimitStr := strconv.FormatInt(memLimit, 10)
	if memLimit == math.MaxInt64 {
		memLimitStr = "unset"
	}
	tb.Logf("env: go=%s os/arch=%s/%s NumCPU=%d GOMAXPROCS=%d GOGC=%d GOMEMLIMIT=%s",
		runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.NumCPU(),
		runtime.GOMAXPROCS(0), gogc, memLimitStr)
}

// simKeyHash 将 uint64 键 id 做 8 字节小端栈编码后取 xxhash64，复现生产
// 路径「一次哈希双用」：h 全值作 keyHash（sketch/evictNode 身份与成员表
// 键），h 对分片数取模选分片。buf 不逃逸（Sum64 纯函数）。
func simKeyHash(id uint64) uint64 {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], id)
	return xxhash.Sum64(buf[:])
}

// simRef 定位一个成员所在的分片与 slab 下标。
type simRef struct {
	shard uint8
	idx   uint32
}

// simA3 是组件级命中率模拟器：S 个真实 evictLists + 全局共享真实 sketch +
// per-shard 真实 bpWrapper + 模拟器自有的成员表（members 承担生产中 items
// map 的角色，是 sim 唯一自有结构）。非并发安全：每个实例由单一 goroutine
// 独占驱动。
type simA3 struct {
	lists    []*evictLists      // 各分片淘汰链表（真实组件）
	sk       *sketch            // 全局频率 sketch（真实组件）；纯 LRU 组为 nil
	bpw      []bpWrapper        // per-shard 频率缓冲（真实组件）
	emits    []func(uint32)     // 每分片预建 emit 闭包（避免每次 miss 分配）
	est      func(uint64) uint8 // maintain 准入函数：sk.estimate 或 nil（纯 LRU）
	members  map[uint64]simRef  // 成员表：keyHash → 位置
	shardsN  uint64             // 分片数（h 取模基数）
	hits     uint64             // 测量窗口内命中
	misses   uint64             // 测量窗口内未命中
	counting bool               // 测量窗口开关：warm-up 期为 false，不计数
}

// newSimA3 创建模拟器：shards 个虚拟分片，每分片 newEvictLists(总容量/分片数)；
// useSketch=true 装配生产规格全局 sketch 并以 sk.estimate 作 maintain 准入
// 函数；false = 纯 LRU 对照组（est=nil，不装配 sketch、不记录频率）。members
// 预分配容量提示以减少 rehash。
func newSimA3(shards int, totalCap uint32, useSketch bool) *simA3 {
	perCap := totalCap / uint32(shards)
	s := &simA3{
		lists:   make([]*evictLists, shards),
		bpw:     make([]bpWrapper, shards),
		emits:   make([]func(uint32), shards),
		members: make(map[uint64]simRef, totalCap),
		shardsN: uint64(shards),
	}
	for i := range s.lists {
		l := newEvictLists(perCap)
		s.lists[i] = l
		// emit 纪律：先读 keyHash 删成员表，再 release——release 会清零
		// 身份字段（slab 纪律），顺序颠倒将丢失 keyHash 无法反查。
		s.emits[i] = func(victim uint32) {
			delete(s.members, l.slab[victim].keyHash)
			l.release(victim)
		}
	}
	if useSketch {
		s.sk = newSketch(sketchColumns)
		s.est = s.sk.estimate
	}
	return s
}

// request 执行一次缓存请求：id → xxhash64 → h%S 选分片；成员命中 →
// onAccess（真实 SLRU 晋升/降级/重插）+ 经真实 bpWrapper 记录频率；
// 未命中 → alloc + pushFront(segWindow) + 成员表登记 + 经真实 bpWrapper
// 记录频率 → maintain（真实准入/淘汰；emit 回调删成员表并 release 节点）。
// 喂频口径 = 生产 hits+inserts 全量：生产 get 命中路径 record + 生产 set
// 新 key 插入路径 record（对齐 Caffeine/Ristretto/otter 写入/准入时
// increment sketch 的业界口径，解候选频率自举死锁），模拟器两分支同构喂频；
// 口径由 TestSimA3FeedParityWithProduction 白盒钉住。模拟结束时缓冲内
// ≤63 个残留哈希不再冲刷——对数百万请求级的命中率无影响。
func (s *simA3) request(id uint64) {
	h := simKeyHash(id)
	shard := h % s.shardsN
	l := s.lists[shard]
	if ref, ok := s.members[h]; ok {
		l.onAccess(ref.idx) // 真实 SLRU：晋升/降级/段内重插
		if s.sk != nil {
			// 命中喂频（生产 get 分支同构）：真实 bpWrapper 攒满 64 才
			// 批量刷全局 sketch（降原子 CAS 争用）。
			s.bpw[shard].record(h, s.sk)
		}
		if s.counting {
			s.hits++
		}
	} else {
		idx := l.alloc(h)
		l.pushFront(segWindow, idx)
		// 先登记成员表再 maintain：若本 candidate 被准入拒绝（emit 的正是
		// 它自己），emit 闭包按 keyHash 将其从成员表移除，账目自动守恒。
		s.members[h] = simRef{shard: uint8(shard), idx: idx}
		if s.sk != nil {
			// 插入喂频（生产 set 新 key 路径同构）：record 必须先于同轮
			// maintain——候选的频率观察先入缓冲，解自举死锁。
			s.bpw[shard].record(h, s.sk)
		}
		l.maintain(s.est, s.emits[shard])
		if s.counting {
			s.misses++
		}
	}
}

// checkConservation 是模拟器自身正确性自检（必须过，否则门禁数字无效）：
// 成员表大小 == 各 lists 三段 Len 之和，且 ≤ 各 lists 段容量之和。
// 段容量之和 ≈ 名义容量的 101%（winCap+probCap+protCap 含先除后乘取整），
// 且 maintain 的 estimate 模式对 probation 无超容回压（准入分支等量替换），
// 故数学上正确的上界是「段容量之和」而非名义容量——此为 evictLists 不变量。
func (s *simA3) checkConservation() error {
	var sumLen, sumCap uint64
	for _, l := range s.lists {
		sumLen += uint64(l.winLen) + uint64(l.probLen) + uint64(l.protLen)
		sumCap += uint64(l.winCap) + uint64(l.probCap) + uint64(l.protCap)
	}
	if uint64(len(s.members)) != sumLen {
		return fmt.Errorf("members=%d but segment len sum=%d", len(s.members), sumLen)
	}
	if sumLen > sumCap {
		return fmt.Errorf("segment len sum=%d exceeds segment cap sum=%d", sumLen, sumCap)
	}
	return nil
}

// TestSimA3FeedParityWithProduction 钉住模拟器喂频口径 = 生产全量口径
// hits+inserts：生产 get 命中路径 record + 生产 set 新 key 插入路径 record
// （对齐 Caffeine/Ristretto/otter 写入/准入时 increment sketch 的业界口径，
// 解候选频率自举死锁）。模拟器与生产同构：成员命中喂一次、miss 插入喂一次；
// 模拟器中每个未命中都会即时插入新 key，故全量口径 = 命中喂 + 插入喂。
// 白盒断言两条：
//   - 仅 miss 的请求序列后，各分片 bpWrapper 缓冲总数 == 请求数；
//   - 同批 key 命中后，缓冲总数 == 累计请求数。
func TestSimA3FeedParityWithProduction(t *testing.T) {
	const (
		shards = 4
		numIDs = 10 // 远小于每分片 winCap：window 不满，不触发准入/淘汰
	)
	sim := newSimA3(shards, 10_000, true)
	ids := make([]uint64, numIDs)
	for i := range ids {
		ids[i] = uint64(i + 1)
	}
	// buffered 汇总各分片 bpWrapper 的未冲刷缓冲计数（白盒读生产组件字段）。
	buffered := func() uint64 {
		var n uint64
		for i := range sim.bpw {
			n += uint64(sim.bpw[i].n)
		}
		return n
	}

	// 阶段 1：每 key 仅请求一次 → 全部 miss（新 key 插入 window）。
	// 生产同构（set 新 key 插入喂频）：缓冲总数 == 插入数。
	for _, id := range ids {
		sim.request(id)
	}
	got := buffered()
	assert.Equal(t, uint64(numIDs), got, "miss-insert path fed %d records, want %d (exactly one bpw.record per insert, production set parity)", got, numIDs)
	for _, id := range ids {
		h := simKeyHash(id)
		_, ok := sim.members[h]
		require.True(t, ok, "id=%d should be a member after miss-insert", id)
		est := sim.sk.estimate(h)
		assert.Zero(t, est, "sketch.estimate(id=%d)=%d before any flush, want 0 (records still buffered)", id, est)
	}

	// 阶段 2：同批 key 再请求一次 → 全部命中。
	// 生产同构（get 命中喂频）：每次命中恰喂一次 → 缓冲总数 == 累计请求数。
	for _, id := range ids {
		sim.request(id)
	}
	got = buffered()
	assert.Equal(t, uint64(2*numIDs), got, "cumulative fed = %d records, want %d (one record per hit on top of per-insert)", got, 2*numIDs)
}

// evictSlotTotal 返回 shards 个同构真实 evictLists 的三段容量之和，即该组
// 的有效槽位总数。直接读生产组件的 winCap/probCap/protCap 字段而非镜像其
// 算式，故 newEvictLists 的取整口径一旦变更，本函数如实反映。
func evictSlotTotal(shards int, totalCap uint32) uint64 {
	l := newEvictLists(totalCap / uint32(shards))
	return uint64(shards) * (uint64(l.winCap) + uint64(l.probCap) + uint64(l.protCap))
}

// equalCapacityLRU 求「单 lists 对照组」的名义容量，使其有效槽位总数与
// shards 分片组严格相等（等容量对照口径）。
//
// 必要性：newEvictLists 先除后乘取整，分片越细 Σ段容量越小于名义容量。
// 对照组凭空多出的槽位会带来命中率预算的测量伪影，非算法差异。
//
// 解法：由先除后乘口径，单 lists 有效槽位 = (C/100)*101，故 C = 100*(Σ/101)
// 可精确还原。返回值经 evictSlotTotal 复核；不满足严格相等即 require 断言
// 失败——对齐失败必须响亮，不得静默退化为不等容量对照。
func equalCapacityLRU(t *testing.T, shards int, totalCap uint32) uint32 {
	t.Helper()
	want := evictSlotTotal(shards, totalCap)
	got := uint32(want / 101 * 100)
	slots := evictSlotTotal(1, got)
	require.Equalf(t, want, slots, "equal-capacity alignment failed: %d shards x cap %d, single-lists cap %d", shards, totalCap, got)
	return got
}

// h1Combo 描述一个对照组的完整参数。
type h1Combo struct {
	name   string  // 报告行名（console 输出用英文）
	shards int     // 虚拟分片数（1 = 全局对照组）
	zipfS  float64 // Zipf 偏斜参数
	lru    bool    // true = 纯 LRU 对照（estimate=nil 且无 sketch）
	// capOverride 非 0 时覆盖名义容量（等容量对齐用）。只改容量不改负载：
	// warm-up/测量窗口的请求量仍按 h1Capacity 计，全组口径一致。
	capOverride uint32
}

// capacity 解析本组名义容量：capOverride==0 取 h1Capacity。
func (c h1Combo) capacity() uint32 {
	if c.capOverride == 0 {
		return h1Capacity
	}
	return c.capOverride
}

// h1ComboResult 汇总一个对照组 5 种子的结果（全量数字 + 中位数）。
type h1ComboResult struct {
	cfg      h1Combo
	ratios   [h1Seeds]float64 // 各种子命中率（全部报告）
	median   float64          // 5 种子中位数
	members  [h1Seeds]uint64  // 模拟结束成员表大小（观测项）
	consErrs []string         // 守恒断言失败记录（空 = 全过）
	elapsed  time.Duration    // 本组总耗时（观测项）
}

// runH1Combo 串行执行一个对照组的 h1Seeds 个种子。由独立 goroutine 调用：
// 每实例独占 zipfStream/evictLists/sketch/members（zipfStream 非并发安全，
// 每 goroutine 独立建流），零共享写 → 结果与调度顺序无关、完全确定。
func runH1Combo(cfg h1Combo) h1ComboResult {
	res := h1ComboResult{cfg: cfg}
	start := time.Now()
	warmup := uint64(h1WarmupX) * uint64(h1Capacity)
	measure := uint64(h1MeasureX) * uint64(h1Capacity)
	for seedI := range h1Seeds {
		seed := h1SeedBase + int64(seedI)
		sim := newSimA3(cfg.shards, cfg.capacity(), !cfg.lru)
		// zipf CDF 构建发生在请求循环之前——本测试只有命中率断言、无计时
		// 断言，构建成本不污染任何被测数字。
		z := newZipfStream(seed, cfg.zipfS, h1Pool)
		for i := uint64(0); i < warmup; i++ {
			sim.request(z.Next())
		}
		sim.counting = true // 测量窗口开启：warm-up 状态保留，从此计数
		for i := uint64(0); i < measure; i++ {
			sim.request(z.Next())
		}
		if total := sim.hits + sim.misses; total > 0 {
			res.ratios[seedI] = float64(sim.hits) / float64(total)
		} // total==0 时命中率记 0（防御性）
		res.members[seedI] = uint64(len(sim.members))
		if err := sim.checkConservation(); err != nil {
			res.consErrs = append(res.consErrs, fmt.Sprintf("seed=%d: %v", seed, err))
		}
	}
	sorted := append([]float64(nil), res.ratios[:]...)
	sort.Float64s(sorted)
	res.median = sorted[len(sorted)/2]
	res.elapsed = time.Since(start)
	return res
}

// TestH1Gate 是命中率门禁：Zipf(1.0) 必测三方对照 + 分片敏感度 + 门禁四
// 断言；Zipf 0.8/1.2 为选测信息组（只报数字）。对照组之间以 goroutine 并行
// （结果确定性不受调度影响），控制总墙钟时间以适配 -race 全量套件的默认超时。
// FAIL 时输出结构化数字，裁决权在 Orchestrator。
//
// 喂频口径：模拟器与生产同为「hits+inserts 全量喂频」——频率记录发生在
// 成员命中路径与新 key 插入路径，对齐 Caffeine/Ristretto/otter 在写入/准入
// 时 increment sketch 的业界口径。该口径由 TestSimA3FeedParityWithProduction
// 白盒钉住；门禁数字必须出自与生产同口径的喂频。
//
// 等容量口径（A3 vs pure-LRU 门禁）：newEvictLists 先除后乘取整，分片组的
// Σ段容量小于名义容量。若 pure-LRU 沿用名义容量，对照组凭空多出槽位即多出
// 命中率预算，属容量口径不对称造成的测量伪影，非算法回归。故 pure-LRU 组
// 的名义容量经 equalCapacityLRU 覆盖为等槽位值，使两组有效槽位严格相等后
// 再比命中率。global-wtinylfu 组门禁是比值口径、余量充足，不存在同类伪影
// 风险，故不做覆盖。
func TestH1Gate(t *testing.T) {
	logBenchEnv(t)
	// pure-LRU 等容量对齐：有效槽位总数与 A3-shard16 严格相等。
	lruCap := equalCapacityLRU(t, 16, h1Capacity)
	combos := []h1Combo{
		{name: "A3-shard16", shards: 16, zipfS: 1.0},
		{name: "global-wtinylfu", shards: 1, zipfS: 1.0},
		{name: "pure-lru", shards: 1, zipfS: 1.0, lru: true, capOverride: lruCap},
		{name: "A3-shard8", shards: 8, zipfS: 1.0},
		{name: "A3-shard64", shards: 64, zipfS: 1.0},
		{name: "A3-shard16-zipf0.8", shards: 16, zipfS: 0.8},
		{name: "A3-shard16-zipf1.2", shards: 16, zipfS: 1.2},
	}
	results := make([]h1ComboResult, len(combos))
	var wg sync.WaitGroup
	for i, cfg := range combos {
		wg.Add(1)
		go func() { // 各 goroutine 写 results 的互异下标，无数据竞争
			defer wg.Done()
			results[i] = runH1Combo(cfg)
		}()
	}
	wg.Wait()

	t.Logf("H1 gate results (capacity=%d, pool=%d, warmup=%dx = %d reqs, measured=%dx = %d reqs, seeds=%d):",
		h1Capacity, h1Pool, h1WarmupX, h1WarmupX*int(h1Capacity),
		h1MeasureX, h1MeasureX*int(h1Capacity), h1Seeds)
	// 等容量口径说明（console 保持英文）。
	a3Slots := evictSlotTotal(16, h1Capacity)
	lruSlots := evictSlotTotal(16, h1Capacity)
	lruSlots = evictSlotTotal(1, lruCap)
	naiveSlots := evictSlotTotal(1, h1Capacity)
	t.Logf("equal-capacity basis: pure-lru cap=%d -> %d slots == A3-shard16 -> %d slots (unaligned single-lists cap %d would give %d slots, +%.2f%%)",
		lruCap, lruSlots, a3Slots, h1Capacity, naiveSlots,
		(float64(naiveSlots)/float64(a3Slots)-1)*100)
	// mem(s3) = 第 3 种子（中位种子）模拟结束时的成员表大小（观测项）
	t.Logf("%-22s %5s %8s %8s %8s %8s %8s %8s %9s %9s",
		"config", "zipf", "seed1", "seed2", "seed3", "seed4", "seed5", "median", "mem(s3)", "elapsed")
	for _, r := range results {
		t.Logf("%-22s %5.1f %8.4f %8.4f %8.4f %8.4f %8.4f %8.4f %9d %9s",
			r.cfg.name, r.cfg.zipfS,
			r.ratios[0], r.ratios[1], r.ratios[2], r.ratios[3], r.ratios[4],
			r.median, r.members[h1Seeds/2], r.elapsed.Round(time.Millisecond))
	}

	// 守恒断言（模拟器自检）：失败 = 模拟器自身错误，门禁数字不可信。
	for _, r := range results {
		for _, e := range r.consErrs {
			assert.Fail(t, fmt.Sprintf("conservation check failed [%s] %s", r.cfg.name, e))
		}
	}

	med := make(map[string]float64, len(results))
	for _, r := range results {
		med[r.cfg.name] = r.median
	}
	a3, global, lru := med["A3-shard16"], med["global-wtinylfu"], med["pure-lru"]
	s8, s64 := med["A3-shard8"], med["A3-shard64"]

	// 门禁四断言（Zipf 1.0 中位数口径）：FAIL 走 t.Errorf 继续输出全部
	// 数字（不 Fatalf/panic），结构化证据交 Orchestrator 裁决。
	reportGate := func(desc string, ok bool, detail string) {
		status := "PASS"
		if !ok {
			status = "FAIL"
		}
		t.Logf("gate [%s] %s: %s", status, desc, detail)
	}
	ratio := math.NaN()
	if global > 0 {
		ratio = a3 / global
	}
	desc := "A3 >= 78%"
	detail := fmt.Sprintf("A3=%.4f threshold=%.4f", a3, h1GateMinHit)
	reportGate(desc, assert.GreaterOrEqual(t, a3, h1GateMinHit, "H1 gate FAIL: %s: %s", desc, detail), detail)
	// global>0 前置：防止 RED/异常路径 0>=0.97×0 的退化通过
	desc = "A3 >= 97% x global-wtinylfu"
	detail = fmt.Sprintf("A3=%.4f global=%.4f ratio=%.4f threshold=%.2f", a3, global, ratio, h1GateGlobalPct)
	reportGate(desc, assert.True(t, global > 0 && a3 >= h1GateGlobalPct*global, "H1 gate FAIL: %s: %s", desc, detail), detail)
	desc = "A3 >= LRU + 2pp"
	detail = fmt.Sprintf("A3=%.4f lru=%.4f delta=%+.2fpp threshold=+%.0fpp", a3, lru, (a3-lru)*100, h1GateLRUDeltaPP)
	reportGate(desc, assert.GreaterOrEqual(t, a3, lru+h1GateLRUDeltaPP/100, "H1 gate FAIL: %s: %s", desc, detail), detail)
	desc = "|shard8 - shard64| <= 2pp"
	detail = fmt.Sprintf("s8=%.4f s64=%.4f delta=%.2fpp threshold=%.0fpp", s8, s64, math.Abs(s8-s64)*100, h1GateShardPP)
	reportGate(desc, assert.InDelta(t, s8, s64, h1GateShardPP/100, "H1 gate FAIL: %s: %s", desc, detail), detail)
}

// ---------------------------------------------------------------------------
// 预算形态 H1 认证（生产默认形态）。
// TestH1Gate 认证的是容量形态（组件级模拟、无预算钳制）；本测试认证预算
// 形态（MaxCost>0）的生产 New 接线——enforceBudget 接入 budgetVictim 频率
// 比较后，频率准入在生产默认形态真正生效，命中率必须摆脱分段 LRU 级。
// ---------------------------------------------------------------------------

const (
	h1BudgetShards    = 16             // 生产分片数
	h1BudgetMaxCost   = int64(100_000) // Σ预算槽位 = 16×6250 = 100,000（cost=1）
	h1BudgetProtShave = uint32(1_000)  // 对照臂 protCap 削减量：使等容量严格相等
)

// runH1BudgetProduction 执行实验臂单种子：生产 New（Shards=16 + MaxCost=
// 100,000 + cost=1 默认 CostFunc）以 Zipf(1.0)@1M 池驱动，Get 命中计数 /
// miss 即 Set 插入——与 simA3.request 的全量喂频口径同构。janitor 已停：
// 消除 sketch 老化 reset 的墙钟依赖，并与对照臂的无老化口径对称。返回命中
// 率与模拟结束时的成员表大小。
func runH1BudgetProduction(seed int64) (ratio float64, members uint64) {
	c := New[uint64, uint64](Options[uint64, uint64]{Shards: h1BudgetShards, MaxCost: h1BudgetMaxCost})
	_ = c.janitor.shutdown(5 * time.Second)
	z := newZipfStream(seed, 1.0, h1Pool)
	warmup := uint64(h1WarmupX) * uint64(h1Capacity)
	measure := uint64(h1MeasureX) * uint64(h1Capacity)
	var hits uint64
	for i := uint64(0); i < warmup+measure; i++ {
		id := z.Next()
		if _, ok := c.Get(id); ok {
			if i >= warmup {
				hits++
			}
		} else {
			c.Set(id, id)
		}
	}
	for _, s := range c.shards { // janitor 已停、本 goroutine 独占实例 → 白盒直读无并发访问
		members += uint64(len(s.items))
	}
	c.Close()
	return float64(hits) / float64(measure), members
}

// runH1BudgetLRU 执行对照臂单种子：单链纯 LRU（simA3 + maintain(nil)）。
// 等容量纪律：实验臂占用被每分片预算硬钳为 Σ=100,000；单链名义 100,000
// 的结构槽位因先除后乘口径为 101,000（+1% 测量伪影），故削减 protCap
// 1,000 → Σ=100,000 与实验臂严格相等。驱动组件全部真实。
func runH1BudgetLRU(seed int64) (ratio float64, members uint64, consErr string) {
	sim := newSimA3(1, h1Capacity, false)
	sim.lists[0].protCap -= h1BudgetProtShave
	z := newZipfStream(seed, 1.0, h1Pool)
	warmup := uint64(h1WarmupX) * uint64(h1Capacity)
	measure := uint64(h1MeasureX) * uint64(h1Capacity)
	for i := uint64(0); i < warmup; i++ {
		sim.request(z.Next())
	}
	sim.counting = true // 测量窗口开启
	for i := uint64(0); i < measure; i++ {
		sim.request(z.Next())
	}
	if total := sim.hits + sim.misses; total > 0 {
		ratio = float64(sim.hits) / float64(total)
	}
	members = uint64(len(sim.members))
	if err := sim.checkConservation(); err != nil {
		consErr = fmt.Sprintf("seed=%d: %v", seed, err)
	}
	return ratio, members, consErr
}

// TestH1GateBudgetForm 预算形态 H1 认证：生产 New（Shards=16、MaxCost=100,000
// → Σ预算槽位 100,000、cost=1）+ Zipf(1.0) 同池 1M / 5 种子 / warm-up 20× /
// 测量 50× 口径（与 TestH1Gate 完全一致的负载参数），门禁两断言：
// ① 命中率中位数 ≥78%；② ≥ 等有效槽位 pure-LRU 对照 +2pp——频率准入在预算
// 形态真正生效的直接证据。两臂各种子实例由独立 goroutine 独占驱动（零共享
// 写 → 结果确定），FAIL 时输出结构化数字，裁决权在 Orchestrator，不调参救数。
func TestH1GateBudgetForm(t *testing.T) {
	logBenchEnv(t)
	budgetPerShard := (h1BudgetMaxCost-1)/int64(h1BudgetShards) + 1 // 与 New 同款溢出安全公式
	expSlots := uint64(budgetPerShard) * uint64(h1BudgetShards)
	probe := newEvictLists(h1Capacity) // 对照臂结构槽位探针（削 protCap 后）
	lruSlots := uint64(probe.winCap) + uint64(probe.probCap) + uint64(probe.protCap) - uint64(h1BudgetProtShave)
	require.Equal(t, expSlots, lruSlots, "equal-capacity alignment failed: budget-form %d slots (%d shards x budget %d) vs shaved single-list LRU %d slots",
		expSlots, h1BudgetShards, budgetPerShard, lruSlots)

	var prodRatios, lruRatios [h1Seeds]float64
	var prodMembers, lruMembers [h1Seeds]uint64
	var lruConsErrs [h1Seeds]string
	start := time.Now()
	var wg sync.WaitGroup
	for i := range h1Seeds {
		seed := h1SeedBase + int64(i)
		wg.Add(2)
		go func() { // 各 goroutine 写数组互异下标，无数据竞争
			defer wg.Done()
			prodRatios[i], prodMembers[i] = runH1BudgetProduction(seed)
		}()
		go func() {
			defer wg.Done()
			lruRatios[i], lruMembers[i], lruConsErrs[i] = runH1BudgetLRU(seed)
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)

	median := func(v [h1Seeds]float64) float64 {
		sorted := append([]float64(nil), v[:]...)
		sort.Float64s(sorted)
		return sorted[len(sorted)/2]
	}
	prodMed, lruMed := median(prodRatios), median(lruRatios)

	t.Logf("H1 budget-form results (production New Shards=%d MaxCost=%d cost=1; Zipf(1.0) pool=%d, warmup=%dx = %d reqs, measured=%dx = %d reqs, seeds=%d, parallel wall=%s):",
		h1BudgetShards, h1BudgetMaxCost, h1Pool, h1WarmupX, h1WarmupX*int(h1Capacity),
		h1MeasureX, h1MeasureX*int(h1Capacity), h1Seeds, elapsed.Round(time.Millisecond))
	// 等容量口径说明（console 保持英文）：两臂槽位数全量打印，肉眼核对。
	t.Logf("equal-capacity basis: budget-form slots = %d x %d = %d (budget clamp, cost=1); shaved single-list LRU slots = %d + %d + %d = %d (protCap %d -> %d)",
		h1BudgetShards, budgetPerShard, expSlots,
		probe.winCap, probe.probCap, probe.protCap-h1BudgetProtShave, lruSlots,
		probe.protCap, probe.protCap-h1BudgetProtShave)
	t.Logf("%-24s %8s %8s %8s %8s %8s %8s %9s %9s",
		"config", "seed1", "seed2", "seed3", "seed4", "seed5", "median", "mem(s3)", "mem(all)")
	logArm := func(name string, ratios [h1Seeds]float64, med float64, members [h1Seeds]uint64) {
		var sum uint64
		for _, m := range members {
			sum += m
		}
		t.Logf("%-24s %8.4f %8.4f %8.4f %8.4f %8.4f %8.4f %9d %9d",
			name, ratios[0], ratios[1], ratios[2], ratios[3], ratios[4], med, members[h1Seeds/2], sum/uint64(h1Seeds))
	}
	logArm("budget-form-production", prodRatios, prodMed, prodMembers)
	logArm("pure-lru-equalcap", lruRatios, lruMed, lruMembers)

	// 守恒自检（对照臂）：失败 = 模拟器自身错误，门禁数字不可信。
	for _, e := range lruConsErrs {
		if e != "" {
			assert.Fail(t, fmt.Sprintf("conservation check failed [pure-lru-equalcap] %s", e))
		}
	}
	// 预算钳制核对（实验臂）：成员表必须恒等 Σ预算槽位。
	for i, m := range prodMembers {
		assert.Equal(t, expSlots, m, "budget clamp broken: production arm seed=%d members = %d, want %d (= %d shards x budget %d)",
			h1SeedBase+int64(i), m, expSlots, h1BudgetShards, budgetPerShard)
	}

	reportGate := func(desc string, ok bool, detail string) {
		status := "PASS"
		if !ok {
			status = "FAIL"
		}
		t.Logf("gate [%s] %s: %s", status, desc, detail)
	}
	desc := "budget-form >= 78%"
	detail := fmt.Sprintf("budget=%.4f threshold=%.4f", prodMed, h1GateMinHit)
	reportGate(desc, assert.GreaterOrEqual(t, prodMed, h1GateMinHit, "H1 budget-form gate FAIL: %s: %s", desc, detail), detail)
	desc = "budget-form >= LRU + 2pp (frequency admission effective in budget form)"
	detail = fmt.Sprintf("budget=%.4f lru=%.4f delta=%+.2fpp threshold=+%.0fpp", prodMed, lruMed, (prodMed-lruMed)*100, h1GateLRUDeltaPP)
	reportGate(desc, assert.GreaterOrEqual(t, prodMed, lruMed+h1GateLRUDeltaPP/100, "H1 budget-form gate FAIL: %s: %s", desc, detail), detail)
}

// medianUint64 返回副本的中位数（奇偶数均取中间偏上位；空切片返回 0）。
func medianUint64(v []uint64) uint64 {
	if len(v) == 0 {
		return 0
	}
	s := append([]uint64(nil), v...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	return s[len(s)/2]
}

// medianFloat64 返回副本的中位数（调用方保证非空）。
func medianFloat64(v []float64) float64 {
	s := append([]float64(nil), v...)
	sort.Float64s(s)
	return s[len(s)/2]
}

// round3 将毫秒切片圆整到 3 位小数（µs 精度），供日志输出简洁可读。
func round3(v []float64) []float64 {
	out := make([]float64, len(v))
	for i, x := range v {
		out[i] = math.Round(x*1000) / 1000
	}
	return out
}

// ---------------------------------------------------------------------------
// NFR-4 元数据开销：以真实组件装配 1M 节点（slab 走真实 alloc+pushFront 的
// append 增长路径 + 生产规格 sketch + ttlIdx 切片），双口径输出：
//   ① 实测：runtime.ReadMemStats HeapAlloc 前后差（构建后先 GC 清掉瞬态垃圾）；
//   ② 解析复算：结构字节数（slab 按实测 evictNodeSize=24B）。
// 分母为解析基准（entries × value 均值），不实际分配 value。
// ---------------------------------------------------------------------------

// overheadFixture 是 1M 节点的真实组件装配体（slab+sketch+ttlIdx）。
type overheadFixture struct {
	lists  []*evictLists
	sk     *sketch
	ttlIdx [][]uint32
}

// buildOverheadFixture 以真实 API 装配：每分片 newEvictLists 后逐个
// alloc+pushFront（slab 按需 append 增长原样保留）；ttlIdx 按「30% entry
// 有 TTL」假设填充；sketch 为生产规格（CMS 2MB + doorkeeper 128KB）。
func buildOverheadFixture(entries, ttlEntries, shards int) *overheadFixture {
	f := &overheadFixture{
		lists:  make([]*evictLists, shards),
		sk:     newSketch(sketchColumns),
		ttlIdx: make([][]uint32, shards),
	}
	per, ttlPer := entries/shards, ttlEntries/shards
	for i := range f.lists {
		l := newEvictLists(uint32(per))
		for j := range per {
			idx := l.alloc(simKeyHash(uint64(i*per + j)))
			l.pushFront(segWindow, idx)
		}
		f.lists[i] = l
		t := make([]uint32, 0, ttlPer)
		for j := range ttlPer {
			t = append(t, uint32(j))
		}
		f.ttlIdx[i] = t
	}
	return f
}

// analyticBytes 解析复算装配体的结构字节数，按组件分解返回：
// slabCap/slabLen（节点数 × evictNodeSize）、sk（CMS+doorkeeper 词 ×8B）、
// ttlCap/ttlLen（下标数 ×4B）。
func analyticBytes(f *overheadFixture) (slabCap, slabLen, sk, ttlCap, ttlLen uint64) {
	for _, l := range f.lists {
		slabCap += uint64(cap(l.slab)) * evictNodeSize
		slabLen += uint64(len(l.slab)) * evictNodeSize
	}
	sk = (uint64(len(f.sk.cms)) + uint64(len(f.sk.doorkeeper))) * 8
	for _, t := range f.ttlIdx {
		ttlCap += uint64(cap(t)) * 4
		ttlLen += uint64(len(t)) * 4
	}
	return slabCap, slabLen, sk, ttlCap, ttlLen
}

// BenchmarkMetadataOverhead 报告元数据/值内存比值（判定 <15%）。
// 注意：本基准的 ns/op 是装配成本（非门禁指标），门禁数字是日志中的字节口径。
func BenchmarkMetadataOverhead(b *testing.B) {
	logBenchEnv(b)
	const (
		entries    = 1_000_000
		ttlEntries = 300_000 // 30% entry 有 TTL
		shards     = 16
		valueSize  = 100 // value 均值 100B → 总值 100MB
	)
	var (
		measured    []uint64 // 每轮 ReadMemStats 差值样本
		lastFixture *overheadFixture
	)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		// 起点 GC：上一轮装配体此刻仍被 lastFixture 持有（计入 before 基线，
		// 差值中抵消），其余瞬态垃圾清空。
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		f := buildOverheadFixture(entries, ttlEntries, shards)
		runtime.GC() // 收掉构建期瞬态垃圾（slab append 旧数组），余下为保留足迹
		runtime.ReadMemStats(&after)
		measured = append(measured, after.HeapAlloc-before.HeapAlloc)
		lastFixture = f // 赋值即让上一轮装配体变为可回收（下轮起点 GC 清理）
	}
	slabCap, slabLen, skB, ttlCap, ttlLen := analyticBytes(lastFixture)
	runtime.KeepAlive(lastFixture)
	analyticCap := slabCap + skB + ttlCap
	analyticLen := slabLen + skB + ttlLen
	med := medianUint64(measured)
	valueTotal := uint64(entries) * valueSize
	pct := func(n uint64) float64 { return float64(n) / float64(valueTotal) * 100 }
	mb := func(n uint64) float64 { return float64(n) / (1 << 20) }

	verdict := "FAIL"
	if pct(med) < 15 {
		verdict = "PASS"
	}
	// 策略 #1 所需的 break-even value 均值：metadata/(0.15×entries)
	breakEven := float64(med) / 0.15 / float64(entries)

	b.Logf("metadata overhead (entries=%d, shards=%d, ttl=%d [30%%], slab node=%dB actual vs 16B in docs/05):",
		entries, shards, ttlEntries, evictNodeSize)
	b.Logf("  measured (ReadMemStats HeapAlloc delta, post-GC live footprint): median=%.2f MiB, samples=%v MiB -> %.1f%% of value baseline",
		mb(med), measuredMB(measured), pct(med))
	b.Logf("  analytic cap-basis: slab=%.2f MiB + sketch=%.2f MiB + ttlIdx=%.2f MiB = %.2f MiB -> %.1f%%",
		mb(slabCap), mb(skB), mb(ttlCap), mb(analyticCap), pct(analyticCap))
	b.Logf("  analytic len-basis: slab=%.2f MiB + sketch=%.2f MiB + ttlIdx=%.2f MiB = %.2f MiB -> %.1f%%",
		mb(slabLen), mb(skB), mb(ttlLen), mb(analyticLen), pct(analyticLen))
	b.Logf("  value baseline (docs/05 sec.4): %dB x %d = %.0f MiB", valueSize, entries, mb(valueTotal))
	b.Logf("  verdict vs NFR-4 (<15%%): %s at value=%dB; at value=150B overhead=%.1f%%; strategy#1 (larger values) needs value >= %.0f B; strategy#2 = 12B compact slab + compact sketch (~13.7%% per docs/05 sec.4, trigger-based, not implemented)",
		verdict, valueSize, float64(med)/float64(uint64(entries)*150)*100, breakEven)
}

// measuredMB 将实测字节样本转为 MiB 圆整切片（日志可读性）。
func measuredMB(v []uint64) []float64 {
	out := make([]float64, len(v))
	for i, x := range v {
		out[i] = math.Round(float64(x)/(1<<20)*100) / 100
	}
	return out
}

// ---------------------------------------------------------------------------
// NFR-5 扩展项：GC STW pause 增量。
// 1M entry 装载 vs 空载基线，各强制 runtime.GC()×10，读取 runtime/metrics
// GC STW 累计直方图作差取中位数。
// 口径说明：直方图按桶下界加权近似，前后同口径作差，近似误差相互抵消，
// 对 <2ms 阈值判定足够。delta >2ms 仅升级记录，不自动阻断。
// ---------------------------------------------------------------------------

// gcVal64 是 64B 无指针值类型，与 string 键组合成 GC 扫描面贴近生产的
// 1M entry 堆。
type gcVal64 struct{ _ [8]uint64 }

// gcFixture 是 1M entry 装载堆：指针源主要来自 items map 的 string 键与
// entry.key 字段；slab/sketch/ttlIdx 全零指针。
type gcFixture struct {
	items  []map[uint64]entry[string, gcVal64]
	lists  []*evictLists
	sk     *sketch
	ttlIdx [][]uint32
}

// buildGCFixture 按生产形态装配 1M entry：h=xxhash64(string key)，低位选
// 分片；items[h]=entry（含 string 键）；slab 经真实 alloc+pushFront；30%
// entry 追加 ttlIdx。
func buildGCFixture(entries, ttlEntries, shards int) *gcFixture {
	f := &gcFixture{
		items:  make([]map[uint64]entry[string, gcVal64], shards),
		lists:  make([]*evictLists, shards),
		sk:     newSketch(sketchColumns),
		ttlIdx: make([][]uint32, shards),
	}
	mask := uint64(shards - 1)
	for i := range f.items {
		f.items[i] = make(map[uint64]entry[string, gcVal64], entries/shards)
		f.lists[i] = newEvictLists(uint32(entries / shards))
		f.ttlIdx[i] = make([]uint32, 0, ttlEntries/shards)
	}
	for id := range entries {
		key := benchKey(id)
		h := xxhash.Sum64String(key)
		shard := h & mask
		idx := f.lists[shard].alloc(h)
		f.lists[shard].pushFront(segWindow, idx)
		f.items[shard][h] = entry[string, gcVal64]{key: key, idx: idx}
		if id%10 < 3 { // 30% entry 有 TTL
			f.ttlIdx[shard] = append(f.ttlIdx[shard], idx)
		}
	}
	return f
}

// stwPausesTotal 读取 GC STW pause 累计直方图的下界加权和（秒）。
// 使用现行指标 "/sched/pauses/total/gc:seconds"。直方图为 Cumulative，
// 故按前后差值取每循环增量。
// Go 直方图布局：Buckets 是 len(Counts)+1 个桶边界（升序），第 i 桶
// = [Buckets[i], Buckets[i+1])、权重 Counts[i]；下界加权即 Σ Buckets[i]×
// Counts[i]，跳过 ±Inf 边界与零计数桶。
func stwPausesTotal() float64 {
	s := []metrics.Sample{{Name: "/sched/pauses/total/gc:seconds"}}
	metrics.Read(s)
	if s[0].Value.Kind() != metrics.KindFloat64Histogram {
		return math.NaN() // 指标不可用：NaN 会流入判定行，产出「升级人工」而非假数字
	}
	h := s[0].Value.Float64Histogram()
	total := 0.0
	for i, count := range h.Counts {
		lb := h.Buckets[i] // 第 i 桶下界
		if count == 0 || math.IsInf(lb, 0) {
			continue
		}
		total += lb * float64(count)
	}
	return total
}

// measureSTWPauses 强制 cycles 次完整 GC，返回每次循环的 STW pause 增量
// （毫秒，含每循环的 begin/end 两个 STW 阶段）。
func measureSTWPauses(cycles int) []float64 {
	pauses := make([]float64, 0, cycles)
	prev := stwPausesTotal()
	for range cycles {
		runtime.GC()
		cur := stwPausesTotal()
		pauses = append(pauses, (cur-prev)*1e3) // 秒 → 毫秒
		prev = cur
	}
	return pauses
}

// BenchmarkGCPause 报告 1M entry 装载 vs 空载的 GC STW pause 中位数增量
// （阈值 <2ms）。空载基线在每轮装载前测量：首轮基线包含清扫测试进程残留
// 堆的一次性成本，10 循环中位数可吸收该噪声。
func BenchmarkGCPause(b *testing.B) {
	logBenchEnv(b)
	const (
		entries    = 1_000_000
		ttlEntries = 300_000
		shards     = 16
		cycles     = 10
	)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		base := measureSTWPauses(cycles)
		f := buildGCFixture(entries, ttlEntries, shards)
		loaded := measureSTWPauses(cycles)
		runtime.KeepAlive(f)
		baseMed, loadMed := medianFloat64(base), medianFloat64(loaded)
		delta := loadMed - baseMed
		verdict := "PASS (< 2ms NFR-5 threshold)"
		if !(delta < 2.0) { // NaN（指标不可用）同样落入升级分支
			verdict = "ESCALATE (>= 2ms or metric unavailable; non-blocking)"
		}
		b.Logf("GC STW pauses (cycles=%d, entries=%d): baseline median=%.3f ms, loaded median=%.3f ms, delta=%+.3f ms -> %s",
			cycles, entries, baseMed, loadMed, delta, verdict)
		b.Logf("  baseline samples (ms)=%v", round3(base))
		b.Logf("  loaded   samples (ms)=%v", round3(loaded))
	}
}

// ---------------------------------------------------------------------------
// NFR-7 GetOrLoad 未命中回源分配 + NFR-8 K→string 转换开销
// ---------------------------------------------------------------------------

// benchLoaderValue 是基准 Loader 返回的定值：编译期常量字符串，令 Loader
// 自身对 allocs/op 的贡献为 0，使测得的分配全部归因于 GetOrLoad 未命中
// 路径（keyString 转换 + singleflight Do 结构 + 值装箱 + Set 写回）。
const benchLoaderValue = "value-for-benchmark-loader"

// BenchmarkGetOrLoadMiss 度量 string 键的未命中回源路径 allocs/op。
// 每次迭代先 Delete 再 GetOrLoad 以强制未命中——Delete 自身 0 alloc，不污染
// allocs 归因。keyString 对 string 键直通 0 alloc。
func BenchmarkGetOrLoadMiss(b *testing.B) {
	logBenchEnv(b)
	const numKeys = 10_000
	c := New[string, string](Options[string, string]{
		Shards: 16,
		Loader: func(_ context.Context, _ string) (string, error) {
			return benchLoaderValue, nil
		},
	})
	defer c.Close()
	keys := make([]string, numKeys)
	for i := range keys {
		keys[i] = benchKey(i)
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		k := keys[i%numKeys]
		c.Delete(k) // 确保本次为未命中（0 alloc）
		v, err := c.GetOrLoad(ctx, k)
		if err != nil {
			b.Fatal(err)
		}
		benchSink.Add(uint64(len(v)))
	}
}

// BenchmarkGetOrLoadMissInt 是 K=int 实例化：keyString 走 strconv.FormatInt，
// 未命中路径较 string 键多 1 次分配（预期 1 alloc 在 miss 路径可容忍）。
func BenchmarkGetOrLoadMissInt(b *testing.B) {
	logBenchEnv(b)
	const numKeys = 10_000
	c := New[int, int](Options[int, int]{
		Shards: 16,
		Loader: func(_ context.Context, _ int) (int, error) {
			return 42, nil
		},
	})
	defer c.Close()
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		k := i % numKeys
		c.Delete(k) // 确保本次为未命中（0 alloc）
		v, err := c.GetOrLoad(ctx, k)
		if err != nil {
			b.Fatal(err)
		}
		benchSink.Add(uint64(v))
	}
}

// BenchmarkKeyString 度量泛型 K→string 转换 <20ns/op（string 与 int 两条
// 快速路径）。benchSink 累加长度防死代码消除；转换结果为局部变量，除 int
// 路径的 strconv 分配外不引入额外堆分配。
func BenchmarkKeyString(b *testing.B) {
	logBenchEnv(b)
	b.Run("string", func(b *testing.B) {
		const numKeys = 10_000
		keys := make([]string, numKeys)
		for i := range keys {
			keys[i] = benchKey(i)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			benchSink.Add(uint64(len(keyString(keys[i%numKeys]))))
		}
	})
	b.Run("int", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			benchSink.Add(uint64(len(keyString(i))))
		}
	})
}

// ---------------------------------------------------------------------------
// 覆盖矩阵缺口补齐。测量纪律：
//   - 本波在并行负载机器上执行，所有 ns 数字仅为方法学正确的短跑参考值，
//     不构成性能结论；门禁出数须按固定环境、-count≥5 取中位数。
//   - setup 后一律 b.ResetTimer()；StartTimer 仅出现在 StopTimer 之后
//     （批次化计时）；RunParallel 内只做局部累积、循环外单次 atomic Add。
// ---------------------------------------------------------------------------

// BenchmarkGetHitTTL 度量带 TTL 条目的 Get 命中路径。惰性时钟回归门禁：
// 将时钟读取移入 expireAt!=0 分支后，TTL 命中路径仍需支付 c.now() 时钟
// 成本——本基准钉住该路径不发生回归；与无 TTL 的 BenchmarkGetHit 对照，
// 两者差值 ≈ 时钟读取 + 过期判定的全部成本。TTL=1h 远大于任何基准窗口 →
// 测量窗内惰性过期不可达，归因干净。预期 0 allocs/op。
func BenchmarkGetHitTTL(b *testing.B) {
	logBenchEnv(b)
	const numKeys = 10_000
	const ttl = time.Hour // 足够长：基准窗口内条目绝不过期
	c := New[string, string](Options[string, string]{Shards: 16})
	defer c.Close()
	keys := buildBenchKeys(numKeys)
	for _, k := range keys {
		c.SetWithTTL(k, benchSetValue, ttl)
	}
	if n := c.Stats().Evictions; n != 0 {
		b.Fatalf("prefill evicted %d entries, want 0 (no MaxCost, TTL=1h live)", n)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := c.Get(keys[i%numKeys]); !ok {
			b.Fatal("expected hit (TTL=1h must not expire within benchmark window)")
		}
	}
}

// ConcurrentMixed 键空间分区（总池 1M = 生产规模口径）：
//   - [0, 50k)      热区：预填常驻 + 预热晋升 protected，80% Get 段的目标
//     集合（预算的 50%）；
//   - [50k, 900k)   写区：10% Set 段在 850k 池内循环——池 ≫ 预算（100k），
//     稳态 = 每 Set 一次「插入 → maintain 准入 → 预算淘汰」churn；
//   - [900k, 1M)    冷区：10% Get 段恒 miss（从不写入）。
//
// 热区存活性论证：热键经预热 Get 晋升 protected 段且读段持续高频命中保持
// 晋升态、sketch 频率一路抬升；写区键只过境 window；budgetVictim 频率比较
// 下 victim 位恒为 probation 尾的最早准入热键，写区 candidate 频率永不严格
// 胜出 → 淘汰 100% 落在写区、热区不被触及。
const (
	mixedTotalKeys = 1_000_000                                      // 总键池
	mixedHotKeys   = 50_000                                         // 热区（80% Get 命中段目标）
	mixedWriteKeys = 850_000                                        // 写区（10% Set churn 池）
	mixedMissKeys  = mixedTotalKeys - mixedHotKeys - mixedWriteKeys // 冷区（10% Get miss，恒 100k）
)

// BenchmarkConcurrentMixed 以 RunParallel 度量真实 Cache 的并发混合读写
// 聚合吞吐。
//
// 形态：1M 键池 / MaxCost=100k（生产预算形态：每分片 6250）/ Shards=16；
// 操作混合精确 80% Get 命中 + 10% Set + 10% Get miss——以 i%10 确定性轮转
// （无 RNG 开销、无分布漂移、可复现）。GOMAXPROCS 不覆写（生产默认形态）。
//
// 分布选择均匀而非 Zipf 的理由：① 本基准目标是混合操作下的聚合吞吐与锁/
// sketch 争用，均匀轮转使 16 分片覆盖最大化、争用采样均衡；② zipfStream
// 非并发安全，每个 RunParallel goroutine 需独立实例 + O(池) CDF 构建；
// ③ 偏斜负载的命中率验证已由 TestH1Gate 覆盖。
//
// 口径：聚合吞吐——ns/op = 墙钟 / 全部 goroutine 总 op 数（RunParallel 天然
// 语义）。allocs/op 预期 0。门禁出数须按固定环境、≥5 次取中位数。
func BenchmarkConcurrentMixed(b *testing.B) {
	logBenchEnv(b)
	if mixedHotKeys+mixedWriteKeys+mixedMissKeys != mixedTotalKeys {
		b.Fatalf("key-space partition mismatch: %d+%d+%d != %d", mixedHotKeys, mixedWriteKeys, mixedMissKeys, mixedTotalKeys)
	}
	c := New[string, string](Options[string, string]{
		MaxCost: setBenchMaxCost, // 100k：生产预算形态
		Shards:  16,
	})
	defer c.Close()
	keys := buildBenchKeys(mixedTotalKeys)
	// 预填至恰满预算，顺序 =「热区先填 + 预热晋升，写区后填」：
	// budgetVictim 频率比较接管预算执法后，热区先单独预填并经预热 Get 晋升
	// protected + 建立频率优势，再填写区：溢出淘汰全部落在写区，热区受
	// 频率+段位双重保护。满预算起点使长跑自写区新键段起即进入稳态 churn。
	for i := range mixedHotKeys {
		c.Set(keys[i], benchSetValue)
	}
	// 预热 #1（计时外）：热区每键 Get 一次 → 晋升 protected 段，同时喂频。
	// 热键若在此发现被逐 = 预填预算接线回归，响亮失败。
	for i := range mixedHotKeys {
		if _, ok := c.Get(keys[i]); !ok {
			b.Fatalf("hot key %d evicted during hot prefill (hot zone alone is far below budget, must survive)", i)
		}
	}
	for i := range setBenchMaxCost - mixedHotKeys {
		c.Set(keys[mixedHotKeys+i], benchSetValue)
	}
	// 预热 #2 / 热区存活复核（计时外）：写区预填的溢出淘汰必须全部由写区
	// 吸收，热键一个不少。
	for i := range mixedHotKeys {
		if _, ok := c.Get(keys[i]); !ok {
			b.Fatalf("hot key %d evicted during write prefill (frequency-protected hot zone must survive overflow churn)", i)
		}
	}
	var gidAlloc atomic.Int64
	var totalHotHits, totalHotMisses, totalColdMisses, totalColdHits, totalSets atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		// 各 goroutine 以不同相位起步（7919 为质数）：打散同一时刻同一分片
		// 的访问序相关性。
		i := int(gidAlloc.Add(1)) * 7919
		var hotHits, hotMisses, coldMisses, coldHits, sets uint64
		for pb.Next() {
			r := i % 10
			switch {
			case r < 8: // 80%：Get 热区
				if _, ok := c.Get(keys[(i/10)%mixedHotKeys]); ok {
					hotHits++
				} else {
					hotMisses++
				}
			case r == 8: // 10%：Set 写区（新键 churn）
				c.Set(keys[mixedHotKeys+(i/10)%mixedWriteKeys], benchSetValue)
				sets++
			default: // 10%：Get 冷区（恒 miss）
				if _, ok := c.Get(keys[mixedHotKeys+mixedWriteKeys+(i/10)%mixedMissKeys]); ok {
					coldHits++
				} else {
					coldMisses++
				}
			}
			i++
		}
		// 循环内局部累积，退出后单次 atomic Add。
		totalHotHits.Add(hotHits)
		totalHotMisses.Add(hotMisses)
		totalColdMisses.Add(coldMisses)
		totalColdHits.Add(coldHits)
		totalSets.Add(sets)
	})
	b.StopTimer()
	wall := b.Elapsed()
	hotHits, hotMisses := totalHotHits.Load(), totalHotMisses.Load()
	coldMisses, coldHits, sets := totalColdMisses.Load(), totalColdHits.Load(), totalSets.Load()
	s := c.Stats()
	hotRatio := float64(hotHits) / float64(max(hotHits+hotMisses, 1))
	b.Logf("GOMAXPROCS=%d ops=%d sets=%d hotGetHits=%d hotGetMisses=%d hotHitRatio=%.4f coldGetMisses=%d coldGetHits=%d(want 0) evictions=%d",
		runtime.GOMAXPROCS(0), b.N, sets, hotHits, hotMisses, hotRatio, coldMisses, coldHits, s.Evictions)
	b.Logf("aggregate throughput = %.2fM ops/s over %s (ns/op is aggregate-throughput semantics, NOT per-op latency)",
		float64(b.N)/wall.Seconds()/1e6, wall.Round(time.Millisecond))
}

// P99Latency 形态常量：100 万 key、16 goroutine 并发 Get。
const (
	p99Goroutines = 16              // 规格 goroutine 数
	p99NumKeys    = 1_000_000       // 1M key 全命中负载
	p99MinWindow  = 2 * time.Second // 测量窗下限：跨 ≥20 个 janitor tick + 多次 sketch aging
	// p99ElapsedCheckStride 是窗口达标后的时钟检查步长：b.N 较大时把额外
	// 时钟读取摊薄到 <1ns/op。
	p99ElapsedCheckStride = 64
)

// latHist 是 per-goroutine 零分配 log2 直方图：桶 i≥1 覆盖 [2^(i-1), 2^i)
// ns，桶 0 覆盖 [0,1)ns。固定 [64]uint64 数组（预分配于计时窗外），测量
// 循环内仅一次下标自增——零分配、无锁、无共享可变状态。
type latHist [64]uint64

// observe 记录一次耗时样本（ns）。负值（时钟回拨防御）钳入桶 0。
func (h *latHist) observe(dt int64) {
	if dt < 0 {
		dt = 0
	}
	h[bits.Len64(uint64(dt))]++
}

// percentile 返回分位数 q∈(0,1) 的桶内线性插值（ns）：rank=q×total 定位
// 所在桶后按 rank 在桶内占比均匀插值。空直方图返回 0。
func (h *latHist) percentile(q float64) float64 {
	var total uint64
	for _, n := range h {
		total += n
	}
	if total == 0 {
		return 0
	}
	rank := q * float64(total)
	var cum uint64
	for i, n := range h {
		if n == 0 {
			continue
		}
		if float64(cum)+float64(n) >= rank {
			lo, hi := 0.0, 1.0 // 桶 0 = [0,1)ns
			if i > 0 {
				lo, hi = math.Ldexp(1, i-1), math.Ldexp(1, i)
			}
			frac := (rank - float64(cum)) / float64(n)
			return lo + frac*(hi-lo)
		}
		cum += n
	}
	return math.Ldexp(1, 63) // 理论不可达
}

// fracBelow1us 返回 <1024ns 的样本占比：桶 0..10 的上界均 ≤1024ns，故该
// 占比是「延迟 <1μs」的桶精确口径（以 1024 近似 1000，+2.4% 保守偏差）。
func (h *latHist) fracBelow1us() float64 {
	var below, total uint64
	for i, n := range h {
		total += n
		if i <= 10 {
			below += n
		}
	}
	if total == 0 {
		return 0
	}
	return float64(below) / float64(total)
}

// BenchmarkP99Latency 度量 1M 键全命中负载下并发 Get 的延迟分布。
//
// 形态：1M 键全命中、无 MaxCost——规格要求 1M key 工作集并发 Get。预填自检：
// Evictions 必须为 0。16 goroutine 各自以奇数步长 + 相位偏移循环扫描键空间
// （步长 2g+1 与 2^20 互质 → 遍历全空间；不同 goroutine 的分片访问序去相关），
// 每 op 以 time.Now 计时写入私有 log2 直方图（零分配）。
//
// 测量窗纪律：强制 ≥2s——跨 ≥20 个 janitor tick 与多次 sketch aging，P99.9
// 因此真实覆盖后台路径尾延迟。ns/op 经 ReportMetric 以「墙钟/实际 op 数」
// 替换框架默认值；该 ns/op 是聚合吞吐语义，延迟结论只看 P50/P99/P99.9 行。
// 门禁出数须按固定环境、-count≥5 取中位数后判定。
func BenchmarkP99Latency(b *testing.B) {
	logBenchEnv(b)
	c := New[string, string](Options[string, string]{Shards: 16})
	defer c.Close()
	keys := buildBenchKeys(p99NumKeys)
	for _, k := range keys {
		c.Set(k, benchSetValue)
	}
	if n := c.Stats().Evictions; n != 0 {
		b.Fatalf("prefill evicted %d entries, want 0 (1M keys must all stay resident without MaxCost)", n)
	}
	hists := make([]latHist, p99Goroutines) // 计时窗外预分配：测量段零分配
	counts := make([]int64, p99Goroutines)  // 各 goroutine 实际 op 数
	misses := make([]int64, p99Goroutines)  // 各 goroutine miss 计数（预期恒 0）
	opsPerG := max(int64(b.N)/p99Goroutines, 1)

	// 有意不调用 b.ReportAllocs()：窗宽兜底使实际 op 数 ≫ b.N，B/op 与
	// allocs/op 的 b.N 除数口径完全失真——分配门禁归 GetHit/GetHitTTL。
	b.ResetTimer()
	start := time.Now()
	var wg sync.WaitGroup
	for g := range p99Goroutines {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			hist := &hists[g]
			step := 2*g + 1                         // 奇数步长：与 2^20 键空间互质
			idx := g * (p99NumKeys / p99Goroutines) // 相位偏移
			var n, miss int64
			for {
				t0 := time.Now()
				if _, ok := c.Get(keys[idx]); !ok {
					miss++
				}
				hist.observe(time.Since(t0).Nanoseconds())
				n++
				idx += step
				if idx >= p99NumKeys {
					idx -= p99NumKeys
				}
				// 双条件退出：op 数达标且窗口 ≥2s。窗口时钟检查以 64 op 为
				// 步长，摊薄检查成本至 <1ns/op。
				if n >= opsPerG && n%p99ElapsedCheckStride == 0 && time.Since(start) >= p99MinWindow {
					break
				}
			}
			counts[g] = n
			misses[g] = miss
		}(g)
	}
	wg.Wait()
	wall := time.Since(start)
	b.StopTimer()

	var totalOps, totalMisses int64
	var merged latHist
	for g := range p99Goroutines {
		totalOps += counts[g]
		totalMisses += misses[g]
		for i, n := range hists[g] {
			merged[i] += n
		}
	}
	if totalMisses > 0 {
		b.Fatalf("all-hit workload got %d misses out of %d ops (1M keys must stay resident: no MaxCost, no TTL)", totalMisses, totalOps)
	}
	// ns/op = 墙钟 / 实际 op 数（聚合吞吐语义）。
	b.ReportMetric(float64(wall.Nanoseconds())/float64(totalOps), "ns/op")
	p50 := merged.percentile(0.50)
	p99 := merged.percentile(0.99)
	p999 := merged.percentile(0.999)
	b.Logf("P50=%.0fns P99=%.0fns P99.9=%.0fns fracBelow1us=%.4f (log2-bucket interpolated; P99 < 1us <=> fracBelow1us >= 0.99)",
		p50, p99, p999, merged.fracBelow1us())
	b.Logf("ops=%d (b.N=%d, floor-extended) window=%s goroutines=%d (spec const, all spawned) GOMAXPROCS=%d aggregateThroughput=%.2fM ops/s",
		totalOps, b.N, wall.Round(time.Millisecond), p99Goroutines, runtime.GOMAXPROCS(0),
		float64(totalOps)/wall.Seconds()/1e6)
	b.Logf("note: per-op latency includes ~2 clock reads of harness overhead (darwin/arm64 ~40-100ns each); gate numbers require fixed env + >=5 runs median")
}

// BenchmarkGetMiss 隔离 Get 未命中路径。预填 1 万键常驻区，对另一组从不写入
// 的 1 万键计时全 miss。与 BenchmarkGetHit 对照即「命中−未命中」差值 =
// 命中侧多付的 bpWrapper.record + touchNode + hits 计数。预期 0 allocs/op。
func BenchmarkGetMiss(b *testing.B) {
	logBenchEnv(b)
	const numKeys = 10_000
	c := New[string, string](Options[string, string]{Shards: 16})
	defer c.Close()
	keys := buildBenchKeys(2 * numKeys)
	for _, k := range keys[:numKeys] {
		c.Set(k, benchSetValue) // 常驻区：miss 计时发生在「已填充 map」上
	}
	missKeys := keys[numKeys:] // 缺席区：从不写入，恒 miss
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := c.Get(missKeys[i%numKeys]); ok {
			b.Fatal("expected miss (absent keys must never become present)")
		}
	}
}

// BenchmarkSetOverwrite 隔离同键覆写路径：shard.set 的覆写分支复用既有节点
// （unlink + pushFront 重插 window 头，idx 不变）且不喂频。两个子基准的
// 唯一变量 = DefaultTTL：
//   - no-ttl：expireAt=0 → ttlTracked=false，ttlIdx 恒空；
//   - ttl-tracked：DefaultTTL=1h → 覆写命中 ttlTracked=true 分支——复用既有
//     存活槽位、禁止重复 append ttlIdx。
//
// 5k 键工作集使每分片恒低于 winCap：maintain/enforceBudget 全程不触发，
// 归因干净。预期 0 allocs/op。自检：结束后 Σlen(ttlIdx) 必须恒等于键数
// （ttl 组）或 0（no-ttl 组）。
func BenchmarkSetOverwrite(b *testing.B) {
	b.Run("no-ttl", func(b *testing.B) { runSetOverwriteBench(b, 0) })
	b.Run("ttl-tracked", func(b *testing.B) { runSetOverwriteBench(b, time.Hour) })
}

// runSetOverwriteBench 是 BenchmarkSetOverwrite 的共用驱动。TTL=1h 远大于
// 基准窗口：条目恒 live，惰性过期/janitor 清理不可达，覆写分支不受过期路径
// 干扰。
func runSetOverwriteBench(b *testing.B, defaultTTL time.Duration) {
	logBenchEnv(b)
	const numKeys = 5_000
	c := New[string, string](Options[string, string]{
		Shards:     16,
		DefaultTTL: defaultTTL,
	})
	defer c.Close()
	keys := buildBenchKeys(numKeys)
	for _, k := range keys {
		c.Set(k, benchSetValue) // 首写：全部键入 window/probation
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Set(keys[i%numKeys], benchSetValue) // 同键覆写：unlink+pushFront 复用节点
	}
	b.StopTimer()
	ttlSlots := 0
	for _, s := range c.shards {
		ttlSlots += len(s.ttlIdx) // 白盒观测：覆写去重分支的直接证据
	}
	want := 0
	if defaultTTL > 0 {
		want = numKeys
	}
	if ttlSlots != want {
		b.Errorf("ttlIdx total = %d, want %d (unstable => overwrite path appends duplicate slots)", ttlSlots, want)
	}
	s := c.Stats()
	b.Logf("evictions=%d (want 0: overwrite delta=0 keeps costSum flat) ttlIdx=%d defaultTTL=%s", s.Evictions, ttlSlots, defaultTTL)
}

// Delete 基准常量：稳态规模 90k = 预算（setBenchMaxCost=100k）的 90%——
// 为分片哈希不均留裕量，回填段永不越预算；批次 1024 把 StopTimer/StartTimer
// 边界开销摊薄到 <0.2ns/op。
const (
	deleteBenchKeys  = 90_000
	deleteBenchBatch = 1024
)

// BenchmarkDelete 隔离 Delete 路径。稳态口径：先填满 90k，计时窗内只 Delete
// 一批（1024 键），StopTimer 后回写同批键恢复规模再继续——缓存规模恒定 ~90k。
// Delete 路径：hash → 分片锁 → map 查找命中 → delete → costSum 扣减 →
// slab release → notifyRemoval。预期 0 allocs/op。自检：Evictions 必须为 0。
func BenchmarkDelete(b *testing.B) {
	logBenchEnv(b)
	c := New[string, string](Options[string, string]{
		MaxCost: setBenchMaxCost,
		Shards:  16,
	})
	defer c.Close()
	keys := buildBenchKeys(deleteBenchKeys)
	for _, k := range keys {
		c.Set(k, benchSetValue) // 填满稳态：90k 条目 < 预算 100k
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.StopTimer() // 批次化计时
	for base := 0; base < b.N; base += deleteBenchBatch {
		end := min(base+deleteBenchBatch, b.N)
		b.StartTimer()
		for i := base; i < end; i++ {
			c.Delete(keys[i%deleteBenchKeys])
		}
		b.StopTimer()
		// 恢复段（计时外）：回写同批键——free-list LIFO 复用刚释放的 slab
		// 槽位，规模/段分布回到批前状态，下一批 Delete 同构。
		for i := base; i < end; i++ {
			c.Set(keys[i%deleteBenchKeys], benchSetValue)
		}
	}
	s := c.Stats()
	if s.Evictions != 0 {
		b.Errorf("evictions = %d, want 0 (delete+refill preserves size below budget; nonzero breaks steady state)", s.Evictions)
	}
	b.Logf("totalCost=%d (want %d) evictions=%d batches=%d", c.totalCost.Load(), deleteBenchKeys, s.Evictions,
		(b.N+deleteBenchBatch-1)/deleteBenchBatch)
}

// BenchmarkGetOrLoadHit 度量 GetOrLoad 命中直返路径：Get 命中时 GetOrLoad
// 在 keyString 转换与 singleflight.Do 之前直接返回。Loader 带原子计数器：
// 结束后必须为 0——「不经 singleflight」的直接证明。预期 0 allocs/op。
func BenchmarkGetOrLoadHit(b *testing.B) {
	logBenchEnv(b)
	const numKeys = 10_000
	var loaderCalls atomic.Int64
	c := New[string, string](Options[string, string]{
		Shards: 16,
		Loader: func(_ context.Context, _ string) (string, error) {
			loaderCalls.Add(1)
			return benchLoaderValue, nil
		},
	})
	defer c.Close()
	keys := buildBenchKeys(numKeys)
	for _, k := range keys {
		c.Set(k, benchSetValue) // 以 Set 预填：命中返回 benchSetValue，可与 loader 值区分
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		v, err := c.GetOrLoad(ctx, keys[i%numKeys])
		if err != nil {
			b.Fatal(err)
		}
		benchSink.Add(uint64(len(v)))
	}
	b.StopTimer()
	if n := loaderCalls.Load(); n != 0 {
		b.Errorf("loader called %d times on all-hit workload, want 0 (hit path must short-circuit before singleflight)", n)
	}
	b.Logf("loaderCalls=%d (want 0) loadSuccesses=%d (want 0)", loaderCalls.Load(), c.Stats().LoadSuccesses)
}

// BenchmarkGetOrLoadConcurrentSameKey 度量同键并发回源的 singleflight 去重
// 路径。RunParallel 各 goroutine 争抢同一个键：每次迭代先 Delete（制造 miss
// 窗口）再 GetOrLoad——并发调用方落入三种路径：Do owner（loader + Set 写回）、
// dup waiter（wg.Wait 等待共享结果）、直接命中。
// Loader 带最小非零工作（~50-100ns）：纯空 loader 会使 Do 在飞窗口过窄、
// waiter 无从堆积。口径：聚合吞吐，ns/op 为三路径混合均值；去重效果以
// loaderCalls/ops 比值佐证。
func BenchmarkGetOrLoadConcurrentSameKey(b *testing.B) {
	logBenchEnv(b)
	key := benchKey(0) // 全部 goroutine 争抢同一键
	var loaderCalls atomic.Int64
	c := New[string, string](Options[string, string]{
		Shards: 16,
		Loader: func(_ context.Context, k string) (string, error) {
			// 最小工作：~36B 键 ×4 轮字节累加 ≈ 50-100ns，拓宽 Do 在飞窗口。
			acc := 0
			for range 4 {
				for j := 0; j < len(k); j++ {
					acc += int(k[j])
				}
			}
			if acc < 0 { // 恒假：保持 acc 活跃，防死代码折叠
				return "", fmt.Errorf("unreachable: acc=%d", acc)
			}
			loaderCalls.Add(1)
			return benchLoaderValue, nil
		},
	})
	defer c.Close()
	ctx := context.Background()
	var totalOps, totalLen atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var ops, vlen uint64 // 循环内局部累积，循环外单次 atomic Add
		for pb.Next() {
			c.Delete(key) // 打开 miss 窗口：并发 GetOrLoad 汇入 singleflight
			v, err := c.GetOrLoad(ctx, key)
			if err != nil {
				b.Error(err) // 非主 goroutine 不用 Fatal
				return
			}
			vlen += uint64(len(v))
			ops++
		}
		totalOps.Add(ops)
		totalLen.Add(vlen)
	})
	b.StopTimer()
	benchSink.Add(totalLen.Load())
	ops, calls := totalOps.Load(), loaderCalls.Load()
	b.Logf("ops=%d loaderCalls=%d dedupFactor=%.2fx GOMAXPROCS=%d (dedup > 1 => dup-waiter path exercised; loads bounded by delete windows)",
		ops, calls, float64(ops)/float64(max(calls, 1)), runtime.GOMAXPROCS(0))
}

// TTLLazyExpiry 构造常量：假时钟不可用于基准（与 b.N 计时框架冲突），故采用
// 真实短 TTL（10ms）+ 批次写入节奏错位：整批写入 → 真实 sleep 越过 expireAt
// → 整批 Get 计时（惰性过期逐个触发）→ 停表回填下一批。批次 4096 把 sleep
// 开销与 Stop/Start 边界摊薄到 <4µs/op。
const (
	ttlLazyBatch  = 4096
	ttlLazyTTL    = 10 * time.Millisecond
	ttlLazySettle = ttlLazyTTL + 4*time.Millisecond // 写段自身 ~1-2ms，裕量覆盖首键写入时刻差
)

// BenchmarkTTLLazyExpiry 隔离惰性过期路径：shard.get 的 GE 分支——
// now ≥ expireAt → accountRemoval → 按 Misses 计数返回 (零值,false)。
// 已知污染（声明）：① janitor 可能在写+sleep 窗口先扫走过期条目——该部分
// Get 退化为普通 map miss；纯度 purity = lazy/gets 随测量输出，预期 >0.85。
// ② 惰性删除不清理 ttlIdx——长跑下 ttlIdx 呈阈值锯齿，其压实成本偶发混入。
// 预期 0 allocs/op（惰性路径全程锁内指针/原子操作）。
func BenchmarkTTLLazyExpiry(b *testing.B) {
	logBenchEnv(b)
	c := New[string, string](Options[string, string]{Shards: 16})
	defer c.Close()
	keys := buildBenchKeys(ttlLazyBatch)
	var lazyTotal, janitorTotal, prevEvict int64
	b.ReportAllocs()
	b.ResetTimer()
	b.StopTimer() // 批次化计时
	for base := 0; base < b.N; base += ttlLazyBatch {
		end := min(base+ttlLazyBatch, b.N)
		// 写入段（计时外）：整批带真实短 TTL。
		for i := base; i < end; i++ {
			c.SetWithTTL(keys[i%ttlLazyBatch], benchSetValue, ttlLazyTTL)
		}
		time.Sleep(ttlLazySettle) // 节奏错位：真实时间越过 expireAt，整批过期
		pre := c.Stats().Evictions
		janitorTotal += pre - prevEvict // 写+sleep 窗口内无 Get：该段 evictions 全归 janitor 抽样
		prevEvict = pre
		b.StartTimer()
		for i := base; i < end; i++ {
			if _, ok := c.Get(keys[i%ttlLazyBatch]); ok {
				b.Fatal("expected expired miss (TTL=10ms, settle=14ms must expire whole batch)")
			}
		}
		b.StopTimer()
		post := c.Stats().Evictions
		lazyTotal += post - pre // 测量窗内 evictions ≈ 惰性过期路径
		prevEvict = post
	}
	// 尾段白盒观测：无锁读 len(s.ttlIdx) 前必须先停 janitor。
	// shutdown 超时则放弃白盒读（宁可省略观测不制造竞态）。
	ttlSlots := -1
	if c.janitor.shutdown(5 * time.Second) {
		ttlSlots = ttlIdxTotal(c)
	}
	gets := int64(b.N)
	b.Logf("gets=%d lazyExpiries=%d janitorPreSwept=%d purity=%.3f (lazy/gets; expect >0.85) ttlIdxTotal=%d (-1 => janitor shutdown timed out, lock-free probe skipped)",
		gets, lazyTotal, janitorTotal, float64(lazyTotal)/float64(max(gets, 1)), ttlSlots)
}

// BenchmarkLargeValue 度量大 value 的锁内拷贝成本。V 用定长数组（非切片指针）：
// Get 命中路径在分片锁内做两次全量值拷贝，[64]byte 与 [4096]byte 两档对照，
// ns 差值即锁内拷贝成本随 V 尺寸的缩放率。键数两档同为 1 万。预期 0 allocs/op。
func BenchmarkLargeValue(b *testing.B) {
	b.Run("64B", func(b *testing.B) { runLargeValueBench[[64]byte](b) })
	b.Run("4KB", func(b *testing.B) { runLargeValueBench[[4096]byte](b) })
}

// runLargeValueBench 是 LargeValue 的共用驱动：V 限定为两档字节数组的联合。
func runLargeValueBench[V [64]byte | [4096]byte](b *testing.B) {
	logBenchEnv(b)
	const numKeys = 10_000
	c := New[string, V](Options[string, V]{Shards: 16})
	defer c.Close()
	keys := buildBenchKeys(numKeys)
	var v V
	v[0] = 0xAB // 非零标记：sink 累加源，证明返回值被真实读取
	for _, k := range keys {
		c.Set(k, v)
	}
	b.ReportAllocs()
	b.ResetTimer()
	var acc uint64
	for i := 0; i < b.N; i++ {
		got, ok := c.Get(keys[i%numKeys])
		if !ok {
			b.Fatal("expected hit")
		}
		acc += uint64(got[0])
	}
	benchSink.Add(acc)
}

// BenchmarkMemLimitPressure 度量 memPressureEvict 一次完整加速回收 pass 的成本。
//
// 触发口径说明：真实触发条件 heapLive/GOMEMLIMIT ≥ 0.9 依赖 GC 运行态，无法
// 在基准中确定性构造。故经包内 seam memLimitFn/heapLiveFn 注入确定性触发读数
// （95% 水位 ≥ 0.9 触发线）：淘汰执行体 100% 生产代码，仅两枚指标读数为模拟。
// seam 契约：替换窗口内不得存在后台 goroutine——先 janitor.shutdown 再注入。
//
// 形态：MaxCost=100k、预填 90k（预算的 90%——留出哈希不均与回填裕量）→
// 每测量 op = 一次完整 memPressureEvict pass：每分片按预算序回收，单 pass
// 至多移除 memLimitEvictCap=128 条/分片。批间 StopTimer 全量回写 90k 键
// （计时外）：恰好补回被逐条目，回填后 costSum=90k < 预算——构造性零淘汰。
//
// 口径：单 pass 回收延迟；预期 0 allocs/op。自检：passEvictions 必须
// ≈ passes×16×128（±10%）。
func BenchmarkMemLimitPressure(b *testing.B) {
	logBenchEnv(b)
	const prefillKeys = 90_000 // 预算的 90%：回填零淘汰的构造性保证
	c := New[string, string](Options[string, string]{
		MaxCost:       setBenchMaxCost,
		Shards:        16,
		MemLimitAware: true, // 显式 opt-in（默认 false 无任何隐式行为）
	})
	defer c.Close()
	// seam 契约前提：先停 janitor（消除后台 maintenance 调用）。
	if !c.janitor.shutdown(5 * time.Second) {
		b.Skip("janitor did not stop within 5s; cannot safely swap memlimit seams (would race with background maintenance)")
	}
	const (
		fakeLimit = int64(100 << 20) // 100MiB 假 GOMEMLIMIT
		fakeHeap  = int64(95 << 20)  // 95% 水位 ≥ memPressureTrigger(0.9) → 恒触发
	)
	oldLimitFn, oldHeapFn := memLimitFn, heapLiveFn
	memLimitFn = func() int64 { return fakeLimit }
	heapLiveFn = func() int64 { return fakeHeap }
	defer func() { memLimitFn, heapLiveFn = oldLimitFn, oldHeapFn }()

	keys := buildBenchKeys(prefillKeys)
	for _, k := range keys {
		c.Set(k, benchSetValue) // 预填 90k：每分片 costSum ≈ 5625 < 6250，预填期零淘汰
	}
	prefillEvictions := c.Stats().Evictions
	// 期望值镜像生产公式：
	budget := (int64(setBenchMaxCost)-1)/16 + 1
	target := budget - budget/memPressureTargetDen
	// 每分片缺口远超 memLimitEvictCap=128 → 每分片单 pass 恒恰封顶淘汰 128 条。
	expectedPerPass := 16 * min(int64(prefillKeys)/16-target, memLimitEvictCap)
	b.ReportAllocs()
	b.ResetTimer()
	b.StopTimer() // 批次化计时
	for i := 0; i < b.N; i++ {
		if i > 0 {
			// 回填段（计时外）：全量 Set——被逐键补回，其余为覆写（delta=0）；
			// 回填后 costSum=90k < 预算，构造性零淘汰。
			for _, k := range keys {
				c.Set(k, benchSetValue)
			}
		}
		b.StartTimer()
		c.memPressureEvict() // 一次完整压力回收 pass
		b.StopTimer()
	}
	s := c.Stats()
	passEvictions := s.Evictions - prefillEvictions
	expected := int64(b.N) * expectedPerPass
	if passEvictions < expected*9/10 || passEvictions > expected*11/10 {
		b.Errorf("pass evictions = %d, want ~%d (+-10%%): refill churn broke steady state", passEvictions, expected)
	}
	costSum := c.totalCost.Load()
	b.Logf("passes=%d prefillEvictions=%d (want 0) passEvictions=%d avgPerPass=%.0f (want ~%d) costSumAfterLastPass=%d (want ~%d = prefill %d - capped pass %d)",
		b.N, prefillEvictions, passEvictions, float64(passEvictions)/float64(max(b.N, 1)),
		expectedPerPass, costSum, int64(prefillKeys)-expectedPerPass, prefillKeys, expectedPerPass)
	b.Logf("perEvict~%.0fns (measured windows only); trigger injected via memlimit seams (limit=%d heap=%d ratio=0.95 >= trigger %.1f); eviction body = 100%% production code",
		float64(b.Elapsed().Nanoseconds())/float64(max(passEvictions, 1)), fakeLimit, fakeHeap, memPressureTrigger)
}

// sketch 隔离微基准常量：键池 1M（生产规模——1M 池对 2MB CMS 的随机访问
// cache miss 是生产口径）。只使用 newSketch 构造器与 increment/estimate/
// reset 三方法——最小化合并编译冲突面。
const sketchBenchPool = 1_000_000

// buildSketchBenchHashes 预构建确定性 keyHash 池（复用 simKeyHash 口径）。
func buildSketchBenchHashes(n int) []uint64 {
	hs := make([]uint64, n)
	for i := range hs {
		hs[i] = simKeyHash(uint64(i))
	}
	return hs
}

// BenchmarkSketchIncrement 隔离 sketch.increment。setup 先把 1M 键池全量
// 预触一遍（doorkeeper 置位）：计时段主体为「再见」路径（纯 4 行 CAS 计数）。
// increment 不再记账、不触发老化：记账合并入 bpWrapper flush，触发点移交
// janitor tick。本基准直调 increment、无 flush/janitor，计时段不含老化摊销。
// 预期 0 allocs/op（全原子原地读改写）。
func BenchmarkSketchIncrement(b *testing.B) {
	logBenchEnv(b)
	sk := newSketch(sketchColumns) // 生产规格：CMS 2MB + doorkeeper 128KB
	hs := buildSketchBenchHashes(sketchBenchPool)
	for _, h := range hs {
		sk.increment(h) // 预触：doorkeeper 全置位，计时段走「再见」主路径
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sk.increment(hs[i%sketchBenchPool])
	}
}

// BenchmarkSketchEstimate 隔离 sketch.estimate（准入 1v1 的比较成本单点量化）。
// setup 对每键 increment 两次（首见置 doorkeeper + 再见入 CMS 计数）：计时段
// 每 op 走完整的「doorkeeper 命中 → 4 行原子 Load 取 min」路径。
// 预期 0 allocs/op（纯原子读）。
func BenchmarkSketchEstimate(b *testing.B) {
	logBenchEnv(b)
	sk := newSketch(sketchColumns)
	hs := buildSketchBenchHashes(sketchBenchPool)
	for _, h := range hs {
		sk.increment(h) // 首见：置 doorkeeper 位
		sk.increment(h) // 再见：入 CMS 计数（计时段读到非零频率）
	}
	b.ReportAllocs()
	b.ResetTimer()
	var acc uint64
	for i := 0; i < b.N; i++ {
		acc += uint64(sk.estimate(hs[i%sketchBenchPool]))
	}
	benchSink.Add(acc)
}

// BenchmarkSketchReset 隔离 sketch.reset（全表老化的直接量化）。现实现实：
// added 经 bpWrapper flush 合并记账达 sampleSize≈2.62M 后由 janitor tick 的
// maybeAge 触发，锁内仅 ns 级记账、sweep 锁外执行——本基准量化的即锁外
// sweep 本体。每 op = 一次完整全表老化：262,144 个 CMS 词逐个 CAS 减半 +
// 16,384 个 doorkeeper 词原子清零。
// 口径：单次全表老化延迟（~ms 量级）；0 allocs/op；顺序单线程，只测 sweep
// 本体时长。
func BenchmarkSketchReset(b *testing.B) {
	logBenchEnv(b)
	sk := newSketch(sketchColumns)
	hs := buildSketchBenchHashes(65_536)
	for _, h := range hs {
		sk.increment(h)
		sk.increment(h)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sk.reset()
	}
}

// ---------------------------------------------------------------------------
// 覆盖矩阵缺口补齐：容量形态 1v1 准入与 TTL 池全量压实两条生产 seam 在既有
// 基准中均不可达——写路径家族全部 MaxCost=100k（预算形态）：enforceBudget
// 每次 set 后钳制 total<=budget，maintain 容量 1v1 的前置条件结构性不可达；
// TTL 家族的 ttlIdx 规模或恒低于触发线、或压实由 janitor tick 偶发驱动。
// 两基准分别把两 seam 拉到真实稳态，并以计时外自检钉住可达性。
// ---------------------------------------------------------------------------

// SetCapacityChurn 常量：Options{Shards:16} 不设 MaxCost（容量形态）→
// New 装配 budget=0 + 每分片淘汰容量 deriveCapacity(0)/16 = 65536。
// 键池 150 万 = 93750 写入/分片 > 66155 → 预填期即越过段容量和。
const (
	// capChurnPool 键池：池/全局容量 ≈ 1.42×，回绕键在重设前早已被逐出
	// ——计时窗内每次 Set 都是真实插入而非覆写，归因干净。
	capChurnPool = 1_500_000
	// capChurnBatch 计时批次：纯 churn 无恢复段，Stop/Start 边界 ~1µs
	// 摊薄 <0.2ns/op。
	capChurnBatch = 4096
)

// BenchmarkSetCapacityChurn 度量容量形态（MaxCost=0 默认容量）下 maintain 的
// W-TinyLFU 1v1 频率准入稳态成本。
//
// 双 seam 分工：容量形态的频率准入归 maintain 的 1v1 分支；预算形态下频率
// 准入由 budgetVictim 承担。既有 BenchmarkSet 家族全为预算形态 → 容量 1v1
// 分支零覆盖，本基准补齐该 seam。
//
// 触发条件：每分片容量 65536 → 1v1 需每分片条目 ≥ mainCap+winCap+1 = 66156；
// 键池 150 万预填后每分片恰收敛在 ~66156 条，此后每次 Set 必走「插入 →
// window 溢出 → 1v1」。全冷键稳态下 candidate/victim 频率平局 → 平局拒绝
// candidate 并 emit，频率比较真实执行。
//
// 自检：① 预填后 Evictions > 0——1v1 准入形态已建立；② 计时窗淘汰增量 > 0——
// 稳态持续发生。预期 0 allocs/op。
func BenchmarkSetCapacityChurn(b *testing.B) {
	logBenchEnv(b)
	c := New[string, string](Options[string, string]{Shards: 16})
	defer c.Close()
	keys := buildBenchKeys(capChurnPool)
	for i := range capChurnPool { // 预填（计时外）：填满 main+window，建立 1v1 稳态
		c.Set(keys[i], benchSetValue)
	}
	prefillEvict := c.Stats().Evictions
	if prefillEvict == 0 {
		b.Fatalf("prefill evictions = 0, want > 0 (%d writes/shard must overflow segment-cap sum 66155: capacity-form 1v1 admission not established)", capChurnPool/16)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.StopTimer() // 批次化计时
	for base := 0; base < b.N; base += capChurnBatch {
		end := min(base+capChurnBatch, b.N)
		b.StartTimer()
		for i := base; i < end; i++ {
			c.Set(keys[i%capChurnPool], benchSetValue) // 回绕键已被逐出：真实插入 → 1v1
		}
		b.StopTimer()
	}
	churnEvict := c.Stats().Evictions - prefillEvict
	if churnEvict == 0 {
		b.Fatal("churn-window evictions = 0, want > 0 (steady state: every Set must run maintain 1v1 and emit one victim)")
	}
	b.Logf("pool=%d writesPerShard=%d (segment caps: win 655/prob 13100/prot 52400, sum 66155) prefillEvictions=%d churnEvictions=%d (capacity form: budget=0, enforcement short-circuited)",
		capChurnPool, capChurnPool/16, prefillEvict, churnEvict)
}

// TTLCompact 常量（Shards=16 容量形态，无 MaxCost——30 万条 < 全局容量
// 105.8 万 → 容量路径零淘汰，条目生死只由 Delete 驱动，归因干净）。
const (
	// ttlCompactEntryTTL 预填与 churn 条目的 TTL：1h ≫ 基准窗口 → 惰性
	// 过期与抽样过期路径恒不可达，压实纯靠长度水位触发。
	ttlCompactEntryTTL = time.Hour

	// ttlCompactPrefill 预填 TTL 条目数：30 万/16 分片 = 18750/分片，
	// 越过初始触发线 16384 → 首次维护 pass 即全量压实；同时 18750 < 每分片
	// 容量 65536 → 容量路径零淘汰。
	ttlCompactPrefill = 300_000

	// ttlCompactStale 计时外 Delete 条数（预填前一半）：live 降至 9375/分片、
	// len 仍 18750（del 不维护 ttlIdx，stale 槽正是压实的目标负载）。
	ttlCompactStale = ttlCompactPrefill / 2

	// ttlCompactChurnKeys 定向 churn 键池（2 的幂：位掩码回绕零除法）。
	// 键定向路由到分片 0 使槽位增速 ×16 → 每 ~1 万 pair 压实一次。
	ttlCompactChurnKeys = 1 << 14

	// ttlCompactScanBase 定向键扫描起点：保证与预填键零重叠。
	ttlCompactScanBase = 1_000_000

	// ttlCompactWarmupPairs/WarmupRounds 预热驱动（计时外）：累计 ≥3 次
	// 反复压实（自检不受 b.N 校准轮影响）。
	ttlCompactWarmupPairs  = 12_000
	ttlCompactWarmupRounds = 3

	// ttlCompactBatch 计时批次的 churn pair 数。
	ttlCompactBatch = 1024

	// ttlCompactDetectDrop 压实判定的 len 回落阈值：居中分离抽样回收
	// （≤1600）与全量压实（≥9375）两级。
	ttlCompactDetectDrop = 4096
)

// ttlIdxTotal 返回全部分片 ttlIdx 槽位总数（白盒观测）。调用前提 = janitor
// 已停且单 goroutine 驱动——无锁读安全。
func ttlIdxTotal(c *Cache[string, string]) int {
	total := 0
	for _, s := range c.shards {
		total += len(s.ttlIdx)
	}
	return total
}

// ttlWatermarkTotal 返回全部分片 ttlCompactWatermark 之和：压实痕迹的
// 白盒观测——水位 > 0 即压实曾真实执行。
func ttlWatermarkTotal(c *Cache[string, string]) int {
	total := 0
	for _, s := range c.shards {
		total += s.lists.ttlCompactWatermark
	}
	return total
}

// buildShard0ChurnKeys 自键空间偏移 base 起顺序扫描，收集路由到分片 0 的键
// （xxhash64 低位 & 15 == 0）。收集速率 1/16。
func buildShard0ChurnKeys(want, base int) []string {
	keys := make([]string, 0, want)
	for i := base; len(keys) < want; i++ {
		if k := benchKey(i); xxhash.Sum64String(k)&15 == 0 {
			keys = append(keys, k)
		}
	}
	return keys
}

// BenchmarkTTLDigestCompact 度量 TTL 抽样池全量压实（compactTTLIdx）在 churn
// 稳态下反复发生的成本。触发线：len(ttlIdx) > max(16384, 2×上次压实 live 数)
// ——摊销水位语义，两次压实之间至少新增 L 个槽位。
//
// 构造（三段，全计时外）：① 预填 30 万 SetWithTTL(1h)；② Delete 前 15 万；
// ③ 首次维护 pass → 全量压实。
//
// 计时窗（批次化）：每批 = 1024 个 churn pair + 一次 c.sampleExpired() 维护
// pass（生产入口直调，执行体 100% 生产代码）。churn 键定向路由分片 0。
//
// 停 janitor（seam 契约）：后台 tick 与基准驱动的 pass 并发会引入锁争用与
// 数据竞争。
//
// 自检（计时外三道）：① 水位总和 > 0；② 计时外预热累计 ≥3 次反复压实；
// ③ Evictions == 0。预期 0 allocs/op。
func BenchmarkTTLDigestCompact(b *testing.B) {
	logBenchEnv(b)
	c := New[string, string](Options[string, string]{Shards: 16})
	defer c.Close()
	// 先停 janitor 再操作数据面。
	if !c.janitor.shutdown(5 * time.Second) {
		b.Skip("janitor did not stop within 5s; cannot drive deterministic maintenance passes (background ticks would race with lock-free probes)")
	}
	keys := buildBenchKeys(ttlCompactPrefill)
	for i := range ttlCompactPrefill { // ① 预填
		c.SetWithTTL(keys[i], benchSetValue, ttlCompactEntryTTL)
	}
	for i := range ttlCompactStale { // ② Delete 前一半
		c.Delete(keys[i])
	}
	// ③ 首次维护 pass（计时外）：全量压实。
	c.sampleExpired()
	churnKeys := buildShard0ChurnKeys(ttlCompactChurnKeys, ttlCompactScanBase)

	// 预热驱动（计时外）：3 轮反复压实——结构性证据。
	warmupCompacts := 0
	for range ttlCompactWarmupRounds {
		for j := range ttlCompactWarmupPairs {
			k := churnKeys[j&(ttlCompactChurnKeys-1)]
			c.SetWithTTL(k, benchSetValue, ttlCompactEntryTTL)
			c.Delete(k)
		}
		pre := ttlIdxTotal(c)
		c.sampleExpired()
		if pre-ttlIdxTotal(c) > ttlCompactDetectDrop { // 大幅回落 = 全量压实特征
			warmupCompacts++
		}
	}

	if wm := ttlWatermarkTotal(c); wm <= 0 {
		b.Fatal("ttlCompactWatermark total = 0, want > 0 (compactTTLIdx must have run)")
	}
	if warmupCompacts < ttlCompactWarmupRounds {
		b.Fatalf("recurring compactions = %d, want >= %d (watermark-amortized compaction must recur in warmup rounds)", warmupCompacts, ttlCompactWarmupRounds)
	}
	if n := c.Stats().Evictions; n != 0 {
		b.Fatalf("evictions = %d, want 0 (300k live < 1.06M capacity and TTL=1h: no capacity/expiry eviction must occur)", n)
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.StopTimer() // 批次化计时
	windowCompacts := 0
	prevLen := ttlIdxTotal(c)
	for base := 0; base < b.N; base += ttlCompactBatch {
		end := min(base+ttlCompactBatch, b.N)
		b.StartTimer()
		for i := base; i < end; i++ {
			k := churnKeys[i&(ttlCompactChurnKeys-1)]
			c.SetWithTTL(k, benchSetValue, ttlCompactEntryTTL) // append 槽：len 单调涨
			c.Delete(k)                                        // 制造 stale/dup 槽
		}
		c.sampleExpired() // 维护 pass：越线分片全量压实
		b.StopTimer()
		// 压实观测（计时外）：批末相对上批末的大幅回落即压实发生。
		curLen := ttlIdxTotal(c)
		if prevLen-curLen > ttlCompactDetectDrop {
			windowCompacts++
		}
		prevLen = curLen
	}
	b.Logf("prefill=%d deleted=%d warmupCompacts=%d (want >= %d) windowCompacts=%d (observation, small calibration rounds may see 0) ttlIdxTotal=%d watermarks=%d batches=%d (TTL pool: churn + amortized full compaction, threshold=%d/shard)",
		ttlCompactPrefill, ttlCompactStale, warmupCompacts, ttlCompactWarmupRounds, windowCompacts,
		ttlIdxTotal(c), ttlWatermarkTotal(c), (b.N+ttlCompactBatch-1)/ttlCompactBatch, ttlIdxCompactThreshold)
}

// ---------------------------------------------------------------------------
// Close 基准：通知积压场景的 Close 尾延迟——Close 涉及 barrierNotify 屏障
// 等待 + janitor shutdown + drainStop 排空，通知积压 + 消费排空组合下的
// 收口成本。
// ---------------------------------------------------------------------------

// closeBenchEntries 预填/删除条目数 = 2×队列容量：consumer 被首条事件就地
// 阻塞后，剩余删除面对恒满的 1024 容量队列——积压钉死在队列容量。
const closeBenchEntries = 2 * notifyQueueCap

// BenchmarkClose 度量通知积压形态下的 Close 收口尾延迟。
//
// 构造（每迭代，计时外三段）：
//  1. New（Shards=16 无 MaxCost，OnRemoved = 门控回调）：首条事件回调
//     close(started) 后阻塞在 <-gate；
//  2. 预填 2048 条 → Delete keys[0] → <-started → Delete 其余 2047 条：
//     队列恒满，dropped 恰 = 1023（积压钉在容量的构造性证明）；
//  3. 计时窗：close(gate) 释放 consumer → c.Close()。
//
// allocs 实测 6/op = janitor.shutdown 与 drainStop 的 time.NewTimer——冷路径
// 既有形态，无零分配门禁。自检：① dropped 精确断言；② goroutine 泄漏检测。
func BenchmarkClose(b *testing.B) {
	logBenchEnv(b)
	// 泄漏自检基线。
	base := runtime.NumGoroutine()
	b.Cleanup(func() {
		if !waitFor(func() bool { return runtime.NumGoroutine() <= base }, 2*time.Second) {
			b.Errorf("NumGoroutine = %d after benchmark, want <= %d (per-iteration Close must reap the janitor and consumer goroutines)", runtime.NumGoroutine(), base)
		}
	})
	keys := buildBenchKeys(closeBenchEntries)
	b.ReportAllocs()
	b.ResetTimer()
	b.StopTimer() // 批次化计时
	for i := 0; i < b.N; i++ {
		gate := make(chan struct{})
		started := make(chan struct{})
		first := true // 仅 consumer goroutine 读写（回调串行执行），无竞态
		c := New[string, string](Options[string, string]{
			Shards: 16,
			OnRemoved: func(string, string, RemovalCause) {
				if first {
					first = false
					close(started)
					<-gate
				}
				benchSink.Add(1) // 每事件固定工作 + 防死代码消除
			},
		})
		for _, k := range keys {
			c.Set(k, benchSetValue)
		}
		c.Delete(keys[0])
		<-started // consumer 已阻塞在首条回调
		for _, k := range keys[1:] {
			c.Delete(k)
		}
		if got := c.Stats().DroppedNotifications; got != closeBenchEntries-1-notifyQueueCap {
			b.Fatalf("dropped = %d, want %d (backlog must pin the queue at capacity: 1 in-flight + %d queued)", got, closeBenchEntries-1-notifyQueueCap, notifyQueueCap)
		}
		b.StartTimer()
		close(gate) // 释放 consumer
		c.Close()   // 同步收口：barrier + janitor shutdown + drain 排空
		b.StopTimer()
	}
}

// ---------------------------------------------------------------------------
// Range / DeleteFunc 锁内单遍历路径：遍历主体成本（ns/entry）与「零快照
// 零分配」设计主张的量化数据。
// ---------------------------------------------------------------------------

const (
	// rangeBenchKeys 为 Range/DeleteFunc/Clear 基准的预填条目数。
	rangeBenchKeys = 10_000

	// benchDeleteMarker 是 DeleteFunc 的删除标记值：回调以一次字符串比较
	// 判定「删除半数」——确定性划分，回调内零 map 查询零解析。
	benchDeleteMarker = "value-marked-for-deletefunc"
)

// BenchmarkRange 度量 Range 全量遍历主路径：逐分片锁内单遍历，key/value 以
// 锁内拷贝交付回调，零快照分配。回调为轻量累积并恒返回 true——全量遍历。
// 口径：ns/op = 一次全量遍历（1 万条）。自检：① visits 必须 = b.N×条目数；
// ② Hits/Misses 恒 0（quiet 语义）。预期 0 allocs/op。
func BenchmarkRange(b *testing.B) {
	logBenchEnv(b)
	c := New[string, string](Options[string, string]{Shards: 16})
	defer c.Close()
	keys := buildBenchKeys(rangeBenchKeys)
	for _, k := range keys {
		c.Set(k, benchSetValue)
	}
	var visits, acc uint64
	visit := func(k string, v string) bool {
		visits++
		acc += uint64(len(k)) + uint64(v[0]) // 轻量累积：key/value 被真实读取
		return true                          // 恒真：无早停
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Range(visit)
	}
	b.StopTimer()
	benchSink.Add(acc)
	if want := uint64(b.N) * rangeBenchKeys; visits != want {
		b.Errorf("visits = %d, want %d (each Range pass must visit all entries: no early-stop, no expiry, no eviction)", visits, want)
	}
	if s := c.Stats(); s.Hits != 0 || s.Misses != 0 {
		b.Errorf("hits = %d, misses = %d, want 0/0 (Range is quiet: no hits/misses accounting)", s.Hits, s.Misses)
	}
	b.Logf("passes=%d visits=%d perEntry~%.2fns (measured windows only; %d entries/pass, 16 shards)",
		b.N, visits,
		float64(b.Elapsed().Nanoseconds())/float64(max(uint64(b.N)*rangeBenchKeys, 1)), rangeBenchKeys)
}

// BenchmarkDeleteFunc 度量 DeleteFunc 锁内回调删除路径：rangeEntries(deleteMode=true)
// 单遍历——f 返回 true 的条目在同分片锁内就地删除。回调 = 一次字符串比较，
// 每 pass 删除恰半数条目。每 op 一个 Start/Stop 计时窗：上一 op 删除的半数
// 由计时外回填段写回，每 op 从同构满载状态开始。
// 自检：① Deleted 必须 = b.N×半数；② Evictions 恒 0；③ 最终 Size = 保留半数。
// 预期 0 allocs/op。
func BenchmarkDeleteFunc(b *testing.B) {
	logBenchEnv(b)
	c := New[string, string](Options[string, string]{Shards: 16})
	defer c.Close()
	keys := buildBenchKeys(rangeBenchKeys)
	// 预填：奇偶交替写值（偶=保留值，奇=删除标记）。
	delKeys := make([]string, 0, rangeBenchKeys/2)
	for i, k := range keys {
		v := benchSetValue
		if i%2 == 1 {
			v = benchDeleteMarker
			delKeys = append(delKeys, k)
		}
		c.Set(k, v)
	}
	half := len(delKeys)
	delF := func(_ string, v string) bool { return v == benchDeleteMarker }
	b.ReportAllocs()
	b.ResetTimer()
	b.StopTimer() // 批次化计时
	for i := 0; i < b.N; i++ {
		if i > 0 {
			// 回填段（计时外）：写回上一 op 删除的半数。
			for _, k := range delKeys {
				c.Set(k, benchDeleteMarker)
			}
		}
		b.StartTimer()
		c.DeleteFunc(delF)
		b.StopTimer()
	}
	s := c.Stats()
	if want := int64(b.N) * int64(half); s.Deleted != want {
		b.Errorf("deleted = %d, want %d (each DeleteFunc pass must remove exactly the marked half in-lock)", s.Deleted, want)
	}
	if s.Evictions != 0 {
		b.Errorf("evictions = %d, want 0 (no MaxCost/TTL: delete+refill must not trigger capacity or expiry eviction)", s.Evictions)
	}
	if n := c.Size(); n != rangeBenchKeys-half {
		b.Errorf("size = %d, want %d (kept half remains after the final pass: no refill after last op)", n, rangeBenchKeys-half)
	}
	b.Logf("passes=%d deleted=%d perEntry~%.2fns perDeletedEntry~%.2fns (measured windows only; %d entries/pass, half deleted in-lock)",
		b.N, s.Deleted,
		float64(b.Elapsed().Nanoseconds())/float64(max(uint64(b.N)*rangeBenchKeys, 1)),
		float64(b.Elapsed().Nanoseconds())/float64(max(s.Deleted, 1)), rangeBenchKeys)
}

// ---------------------------------------------------------------------------
// Clear 基准：公开 API 中最后一个无专属基准的高优先缺口。
// ---------------------------------------------------------------------------

// BenchmarkClear 度量 Clear 全量清空主路径：逐分片 { 持锁 → shard.clear →
// 解锁 } + 锁外一次性 totalCost.Add(-freed)。锁内本体 = O(条目数/分片)
// items map 遍历 + 逐节点 lists.release + clear(items)（保容量）+ costSum/
// ttlIdx/压实水位归零。单 goroutine 形态；janitor 不停。通知两档子基准
// （本档 = 无 OnRemoved）：Clear 契约不投递 OnRemoved。
// 口径：ns/op = 一次全量清空（1 万条）。自检：① 末次 Size/WeightedSize == 0；
// ② cause 计数全程不变；③ notifier 档回调触发恒 0。预期 0 allocs/op。
func BenchmarkClear(b *testing.B) {
	runClearBench(b, false)
}

// BenchmarkClearNotifier 是 Clear 的通知子系统装配档（OnRemoved 非 nil），
// 其余形态与 BenchmarkClear 完全同构。两档对照钉住：① notifier 装配不引入
// Clear 热路径开销；② Clear 全程零通知触发。
func BenchmarkClearNotifier(b *testing.B) {
	runClearBench(b, true)
}

// runClearBench 是 Clear 两档子基准的共用驱动。
func runClearBench(b *testing.B, notifier bool) {
	logBenchEnv(b)
	var callbacks atomic.Int64
	opts := Options[string, string]{Shards: 16}
	if notifier {
		// 回调仅累积计数：Clear 契约下恒 0——计数即「错误投递」的探测器。
		opts.OnRemoved = func(string, string, RemovalCause) { callbacks.Add(1) }
	}
	c := New[string, string](opts)
	defer c.Close() // idempotent; the explicit Close below drains first
	keys := buildBenchKeys(rangeBenchKeys)
	for _, k := range keys { // 预填（计时外）：满载起点
		c.Set(k, benchSetValue)
	}
	before := c.Stats() // cause 基线快照
	b.ReportAllocs()
	b.ResetTimer()
	b.StopTimer() // 批次化计时
	for i := 0; i < b.N; i++ {
		if i > 0 {
			// 回填段（计时外）：写回上一 op 清空的全量条目。
			for _, k := range keys {
				c.Set(k, benchSetValue)
			}
		}
		b.StartTimer()
		c.Clear()
		b.StopTimer()
	}
	after := c.Stats()
	if n := c.Size(); n != 0 {
		b.Errorf("size = %d after the final Clear, want 0 (each Clear pass must empty every shard)", n)
	}
	if w := c.WeightedSize(); w != 0 {
		b.Errorf("weighted size = %d after the final Clear, want 0 (cost accounting must reset to zero)", w)
	}
	if after.Evictions != before.Evictions || after.Evicted != before.Evicted ||
		after.Expired != before.Expired || after.Deleted != before.Deleted ||
		after.Replaced != before.Replaced ||
		after.DroppedNotifications != before.DroppedNotifications {
		b.Errorf("cause counters changed across %d Clear passes: evictions %d->%d, evicted %d->%d, expired %d->%d, deleted %d->%d, replaced %d->%d, dropped %d->%d (Clear must not touch any cause counter)",
			b.N,
			before.Evictions, after.Evictions, before.Evicted, after.Evicted,
			before.Expired, after.Expired, before.Deleted, after.Deleted,
			before.Replaced, after.Replaced,
			before.DroppedNotifications, after.DroppedNotifications)
	}
	if after.Hits != before.Hits || after.Misses != before.Misses {
		b.Errorf("hits/misses changed across %d Clear passes: %d/%d -> %d/%d (Clear is not a read op)", b.N, before.Hits, before.Misses, after.Hits, after.Misses)
	}
	c.Close() // drain：任何（契约上不可能的）Clear 通知在此排空送达后再断言
	if got := callbacks.Load(); got != 0 {
		b.Errorf("OnRemoved fired %d times across %d Clear passes, want 0 (Clear must not deliver notifications)", got, b.N)
	}
	b.Logf("passes=%d perEntry~%.2fns (measured windows only; %d entries/pass, 16 shards, notifier=%v)",
		b.N,
		float64(b.Elapsed().Nanoseconds())/float64(max(uint64(b.N)*rangeBenchKeys, 1)),
		rangeBenchKeys, notifier)
}
