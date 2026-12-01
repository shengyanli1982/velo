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
)

// benchSink 防止基准测试的查找结果被死代码消除。
var benchSink atomic.Uint64

// benchKey 构造一个贴近真实的约 36 字节字符串键。
func benchKey(i int) string {
	return "user:profile:settings:" + strconv.Itoa(i) + ":region:v2"
}

// BenchmarkGetHit 以 1 万个预填充的字符串键度量 Get 命中路径。
// 门禁（NFR-6 / G1）：-count=5 的中位数必须报告 0 allocs/op。
func BenchmarkGetHit(b *testing.B) {
	logBenchEnv(b) // env 记录一致性补齐（审计 §2.7）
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
	logBenchEnv(b) // env 记录一致性补齐（审计 §2.7）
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
// 写路径与观测面验收（L5 P1-5 补齐；docs/04a §2「集中 benchmark：Get/Set/
// GetOrLoad/BenchmarkGC + A/B 命中率」、docs/10 §3 行 8 + docs/11 M4「nil
// 回调零开销（benchmark 对照）」）：
//   - BenchmarkSet：冷启动预填空缓存 + 已填半满两种形态，验证 Set 热路径
//     （maintain 准入 + enforceBudget 预算淘汰）0 allocs（AGENTS.md 热路径
//     禁止堆分配的 Set 半边直接证据）；
//   - BenchmarkSetHookNil vs BenchmarkSetHookNonNil：OnRemoved nil vs 非 nil
//     （空函数体）同负载对照，量化通知机制在写路径的全部开销；
//   - BenchmarkStats：Stats() 快照读取成本（预期 0 allocs、ns 级）。
// ---------------------------------------------------------------------------

const (
	// setBenchMaxCost 使 16 分片的每分片预算 = (100000-1)/16+1 = 6250
	// （默认 CostFunc 每条目成本 1）；I-2 补裁决（2026-11-30）后淘汰容量
	// 与预算同源——deriveCapacity(6250) 给出每分片 6250 淘汰槽位（win 62 /
	// prob 1240 / prot 4960），与 H1 模拟器 perCap=totalCap/shards 口径
	// 同构（TestNewWiringIsomorphicWithSimulator 钉住）：稳态 churn 下每次
	// Set 都完整走过 maintain（window 溢出 → 准入分派）与 enforceBudget
	// （costSum 超预算 → budgetVictim 频率比较淘汰，裁决 A；全冷键平局
	// 拒绝 window 尾 candidate）两条写路径分支。
	setBenchMaxCost = 100_000
	// setBenchPool 为预构建键池（3× 容量）：池大于容量保证稳态是「新键
	// 插入 + 淘汰」churn；键在回绕重设前早已被逐出，循环体内每次 Set 都是
	// 真实插入（而非同键覆写），归因干净。
	setBenchPool = 300_000
	// setBenchPrefill 是 half-full 形态的预填量 = 预算的一半（50k 条目，
	// 每分片 costSum ≈ 3125 / 6250）。
	setBenchPrefill = setBenchMaxCost / 2
	// benchSetValue 是预构建常量写值：循环体零分配，allocs/op 全部归因于
	// Set 路径本身（map/slab/闭包/方法值），而非假数据构造。
	benchSetValue = "value-for-benchmark-set"
)

// buildBenchKeys 预构建 n 个 ~36 字节字符串键（复用 benchKey 形态），供
// 写路径基准在计时循环外一次性准备，保证循环体零键分配。
func buildBenchKeys(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = benchKey(i)
	}
	return keys
}

// runSetBench 是 BenchmarkSet 的共用驱动。halfFull=false：空缓存冷启动
// （前 ~100k 次 Set 为纯填充段，随后进入稳态 churn）；halfFull=true：先
// 预填一半预算（50k 条目）再计时，且 churn 只用未预填的键区段（保证每次
// Set 都是新键插入）。两种形态同 Options、同稳态（每 Set = 插入 →
// maintain 准入分派 → enforceBudget 预算淘汰），仅起点不同，可横向对照。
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
	// 路径覆盖自检（观测项，英文 console）：Evictions 非零即证明
	// maintain/enforceBudget 的淘汰分支实际发生，而非只走了插入快路径。
	b.Logf("evictions=%d (steady-state churn: each Set = insert + maintain + enforceBudget)",
		c.Stats().Evictions)
}

// BenchmarkSet 度量 Set 写路径 allocs/op 与 ns/op（docs/04a §2 验收面缺失
// 项，L5 P1-5）。预期 0 allocs/op：set 路径的 maintain emit 闭包与
// sk.estimate 方法值均不逃逸（栈分配），map/slab 稳态复用被逐条目的槽位
// 不触发增长分配；冷启动段的 map/slab 增长分配（各 ~十几次）被 b.N
// （百万级）摊薄为 0。若实测非 0，如实归因（禁止反向修改生产代码迁就）。
func BenchmarkSet(b *testing.B) {
	b.Run("empty-cache", func(b *testing.B) { runSetBench(b, false) })
	b.Run("half-full", func(b *testing.B) { runSetBench(b, true) })
}

// runSetHookBench 是 BenchmarkSetHookNil / BenchmarkSetHookNonNil 的共用
// 驱动：除 OnRemoved 外 Options、键池、负载完全一致（稳态超预算 churn，
// 每次 Set 经 enforceBudget 淘汰 ~1 条目 → ~1 次 Evicted 通知），保证对照
// 的唯一变量是通知机制本身。
//
// 非 nil 侧的队列满（dropped）说明：通知队列为有界 1024（docs/08 §3），
// 生产速率超过 consumer goroutine 消费速率时队列满 → 非阻塞 select 走
// default 丢弃并计数 dropped。这是设计内的 best-effort 语义，不影响
// benchmark 有效性：本对照度量的是生产侧（Set 调用点）的入队开销
// （notifyMu 读锁 + closed 读 + select 发送），丢弃只说明 consumer 未
// 跟上，入队路径成本已如实计入 ns/op；dropped 数在结束后输出供核对。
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
// 零 goroutine），每次淘汰仅剩 notifyRemoval 入口一次 nil 判定（docs/08 §1
// 「nil = 零开销」、docs/11 M4「nil 回调零开销（benchmark 对照）」）。
func BenchmarkSetHookNil(b *testing.B) {
	runSetHookBench(b, nil)
}

// BenchmarkSetHookNonNil 是对照实验组：OnRemoved 为空函数体 → notifier
// 装配（有界队列 + consumer goroutine），每次淘汰在分片锁内支付入队开销。
// 与 BenchmarkSetHookNil 的 ns/op 差 = 通知机制在写路径的全部成本，按
// ±20% 噪声带口径判读（差值落在噪声带内即「nil 与非 nil 无实测差异」）。
func BenchmarkSetHookNonNil(b *testing.B) {
	runSetHookBench(b, func(string, string, RemovalCause) {})
}

// BenchmarkStats 度量 Stats() 快照读取成本（L5 P1-5；docs/07 §7 值拷贝
// 快照）：逐字段 atomic Load（7×int64）+ 结构体值拷贝返回，预期 0 allocs、
// ns 级。计数器经预填与命中/未命中流量置为非零（贴近生产形态；读取成本
// 本身与计数值无关）。benchSink 累加防死代码消除，其原子 Add 计入 ns/op
// ——与本文件其余基准同口径。注意：docs/11 M4 的「Stats 热路径开销 ≤2ns」
// 指 Get/Set 为计数递增支付的采集成本（原子 Add），非本基准的快照读取
// 成本；采集成本已由 Get/Set 基准的 ns/op 承载，此处只补快照读取半边。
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

// 下面两个基准测试用于隔离验证“一次哈希、两处使用”决策
// （docs/10 §5 哈希复用行，决策 9）：
//
//   - BenchmarkHashReuse 由每次请求的单次 xxhash64 同时导出 shard 下标
//     （低位）与 map/sketch 键哈希（全值）。
//   - BenchmarkMaphashSeparate 建模备选设计：路由需要一次独立的全串哈希
//     （maphash.String，标准库中最快的选项——即备选方案的最优情形），
//     叠加在 sketch/淘汰结构身份所必需的 xxhash64 keyHash 之上。
//
// 门禁：HashReuse 的中位数必须比 MaphashSeparate 快 >= 3ns/op，且两者
// 都必须报告 0 allocs/op（经由 RunParallel 的 16 个 goroutine，-count=5）。
// maphash 仅用于本基准测试；生产代码不得导入。
//
// 机制说明（REGIME NOTE，实测于 darwin/arm64、Apple M1 Max、go1.26.11、
// 约 36B 键）：下方按规格形态实现的基准运行于延迟链（LATENCY-CHAIN）
// 机制——每个 goroutine 都是一条串行依赖链（string load -> hash ->
// shard slice -> map header -> bucket -> compare）。在该机制下，独立
// maphash 设计可以提前约 5ns 启动内存追逐（路由哈希有 AES 加速且独立于
// xxhash keyHash），从而掩盖其额外的一次全串哈希，并反转门禁预期。
// 下方的 *Throughput 变体打满内存级并行（每次迭代 4 个独立键），度量的
// 才是决策 9 所针对的总工作量机制：在该机制下，省去的第二次全串哈希
// 体现为每次操作的节省（36B 键实测 +2.75ns，且随键长增长）。两种机制的
// 结果均作为证据上报；G1 的数值裁定归 INT-1。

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
	logBenchEnv(b) // env 记录一致性补齐（审计 §2.7）：置于覆写后，记录运行期实际生效的 GOMAXPROCS=16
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
	logBenchEnv(b) // env 记录一致性补齐（审计 §2.7）：置于覆写后，记录运行期实际生效的 GOMAXPROCS=16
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

// *Throughput 变体是补充性的根因证据（并非门禁本身）：每次迭代处理 4 个
// 相互独立的键，使内存追逐相互重叠，度量结果反映每次操作的总工作量（即
// 饱和缓存服务器所经历的吞吐机制）。报告的 ns/op 覆盖 4 次查找——除以 4
// 即得单次查找成本。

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
	logBenchEnv(b) // env 记录一致性补齐（审计 §2.7）：置于覆写后，记录运行期实际生效的 GOMAXPROCS=16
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
	logBenchEnv(b) // env 记录一致性补齐（审计 §2.7）：置于覆写后，记录运行期实际生效的 GOMAXPROCS=16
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
// H1 门禁（CR-5 / docs/10 §4 / handoff Task 6）：组件级命中率模拟。
// 三方对照：A3（16 虚拟分片 evictLists + 全局 sketch）vs 全局 W-TinyLFU
// （单 lists 容量=总容量 + 同规格 sketch，Caffeine/otter 范式）vs 纯 LRU
// （单 lists + maintain(nil)，即 docs/04 §4 回退预案开关）；另测分片敏感度
// S∈{8,64} 与 Zipf 0.8/1.2 信息组（选测项，只报数字不断言）。
// 铁律：模拟器只驱动已合并的真实组件（evictLists/sketch/bpWrapper），
// 禁止在 sim 内重写淘汰算法——否则门禁失效（handoff Task 6 focus_prompt）。
// ---------------------------------------------------------------------------

const (
	h1Capacity = uint32(100_000)   // 总容量（docs/10 §4：容量 10 万）
	h1Pool     = uint64(1_000_000) // key 池（docs/10 §4：100 万）
	h1WarmupX  = 20                // warm-up = 20×容量（规定 ≥20×）
	h1MeasureX = 50                // 测量窗口 = 50×容量（规定 ≥50×）
	h1Seeds    = 5                 // 5 种子取中位数并全量报告（docs/10 §7）
	h1SeedBase = int64(0x5EED)     // 确定性种子基：seed_i = h1SeedBase + i
)

// 门禁阈值（handoff Task 6 验收 / docs/10 §4）。数字 FAIL 时只输出结构化
// 结果，不 panic、不调参救数——裁决权在 Orchestrator/INT-2b。
const (
	h1GateMinHit     = 0.78 // Zipf(1.0) A3 命中率 ≥78%（NFR-3）
	h1GateGlobalPct  = 0.97 // A3 ≥ 97% × 全局 W-TinyLFU（差距 >3pp 触发回退预案）
	h1GateLRUDeltaPP = 2.0  // A3 ≥ 纯 LRU + 2pp
	h1GateShardPP    = 2.0  // 分片敏感度 |S8 − S64| ≤ 2pp
)

// logBenchEnv 输出环境标注（docs/10 §7 强制纪律：记录 Go 版本/核数/GOGC/
// GOMEMLIMIT 保证可复现）。读取手法：SetGCPercent(-1)/SetMemoryLimit(-1)
// 返回当前生效值后原样恢复，瞬时副作用可忽略。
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
// 路径「一次哈希双用」（C0.1#3）：h 全值作 keyHash（sketch/evictNode 身份
// 与成员表键），h 对分片数取模选分片。buf 不逃逸（Sum64 纯函数）。
func simKeyHash(id uint64) uint64 {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], id)
	return xxhash.Sum64(buf[:])
}

// simRef 定位一个成员所在的分片与 slab 下标（CR-5：nodeRef{shard,idx}）。
type simRef struct {
	shard uint8
	idx   uint32
}

// simA3 是组件级命中率模拟器：S 个真实 evictLists（S=1 即全局对照组）+
// 全局共享真实 sketch + per-shard 真实 bpWrapper + 模拟器自有的成员表
// （members 承担生产中 items map 的角色，是 sim 唯一自有结构）。
// 非并发安全：每个实例由单一 goroutine 独占驱动。
type simA3 struct {
	lists    []*evictLists      // 各分片淘汰链表（真实组件，CR-2）
	sk       *sketch            // 全局频率 sketch（真实组件，CR-3）；纯 LRU 组为 nil
	bpw      []bpWrapper        // per-shard 频率缓冲（真实组件，CR-3）
	emits    []func(uint32)     // 每分片预建 emit 闭包（避免每次 miss 分配）
	est      func(uint64) uint8 // maintain 准入函数：sk.estimate 或 nil（纯 LRU）
	members  map[uint64]simRef  // 成员表：keyHash → 位置
	shardsN  uint64             // 分片数（h 取模基数）
	hits     uint64             // 测量窗口内命中
	misses   uint64             // 测量窗口内未命中
	counting bool               // 测量窗口开关：warm-up 期为 false，不计数
}

// newSimA3 创建模拟器：shards 个虚拟分片，每分片 newEvictLists(总容量/分片数)；
// useSketch=true 装配生产规格全局 sketch（newSketch(sketchColumns)）并以
// sk.estimate 作 maintain 准入函数；false = 纯 LRU 对照组（est=nil，不装配
// sketch、不记录频率）。members 预分配容量提示以减少 rehash。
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

// request 执行一次缓存请求（runbook Step 6.2 请求循环，全真实组件驱动）：
// id → xxhash64 → h%S 选分片；成员命中 → onAccess（真实 SLRU 晋升/降级/
// 重插）+ 经真实 bpWrapper 记录频率（每分片独立实例，满 64 批量刷全局
// sketch）；未命中 → alloc + pushFront(segWindow) + 成员表登记 + 经真实
// bpWrapper 记录频率 → maintain（真实准入/淘汰；emit 回调删成员表并
// release 节点）。喂频口径 = 生产 hits+inserts 全量（L5 收敛修复，
// Orchestrator 裁决 2026-11-28）：生产 get 命中路径 record + 生产 set 新
// key 插入路径 record（对齐 Caffeine/Ristretto/otter 写入/准入时 increment
// sketch 的业界口径，解候选频率自举死锁），模拟器两分支同构喂频；口径由
// TestSimA3FeedParityWithProduction 白盒钉住。模拟结束时缓冲内 ≤63 个
// 残留哈希不再冲刷——对数百万请求级的命中率无影响。
func (s *simA3) request(id uint64) {
	h := simKeyHash(id)
	shard := h % s.shardsN
	l := s.lists[shard]
	if ref, ok := s.members[h]; ok {
		l.onAccess(ref.idx) // 真实 SLRU：晋升/降级/段内重插
		if s.sk != nil {
			// 命中喂频（生产 get GH 分支同构）：真实 bpWrapper 攒满 64 才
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
			// 插入喂频（生产 set 新 key 路径同构，L5 收敛修复）：record 必须
			// 先于同轮 maintain——候选的频率观察先入缓冲，解自举死锁。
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
// 说明：段容量之和 ≈ 名义容量的 101%（winCap+probCap+protCap = 1%+20%+
// 80% 分派含先除后乘取整），且 maintain 的 estimate 模式对 probation 无
// 超容回压（准入分支等量替换），故数学上正确的上界是「段容量之和」而非
// 名义容量——此为 evictLists 不变量，非断言放宽。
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
// hits+inserts（L5 收敛修复，Orchestrator 裁决 2026-11-28）：生产 get 命中
// 路径 record（docs/07 §1 GH 分支）+ 生产 set 新 key 插入路径 record（对齐
// Caffeine/Ristretto/otter 写入/准入时 increment sketch 的业界口径，解候选
// 频率自举死锁；docs/07 §2 写路径图缺该记录点属规格遗漏，列入 L6 docs
// 修订清单，不回改 docs）。模拟器与生产同构：成员命中喂一次、miss 插入喂
// 一次；模拟器中每个未命中都会即时插入新 key（不存在"纯 miss 不插入"的
// 场景），故全量口径 = 命中喂 + 插入喂。此前"仅命中喂频"的对齐（L5 P1-3）
// 把生产 set 不喂频的规格遗漏当成了口径基准，导致候选频率自举死锁、
// TestH1Gate gate 3 FAIL（A3=78.11% < LRU=80.36%）。白盒断言两条：
//   - 仅 miss 的请求序列后，各分片 bpWrapper 缓冲总数 == 请求数（每次插入
//     恰喂一次）；
//   - 同批 key 命中后，缓冲总数 == 累计请求数（每次命中亦恰喂一次）。
func TestSimA3FeedParityWithProduction(t *testing.T) {
	const (
		shards = 4
		numIDs = 10 // 远小于每分片 winCap（10000/4/100=25）：window 不满，不触发准入/淘汰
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
	if got := buffered(); got != numIDs {
		t.Errorf("miss-insert path fed %d records, want %d (exactly one bpw.record per insert, production set parity)", got, numIDs)
	}
	for _, id := range ids {
		h := simKeyHash(id)
		if _, ok := sim.members[h]; !ok {
			t.Fatalf("id=%d should be a member after miss-insert", id)
		}
		if est := sim.sk.estimate(h); est != 0 {
			t.Errorf("sketch.estimate(id=%d)=%d before any flush, want 0 (records still buffered)", id, est)
		}
	}

	// 阶段 2：同批 key 再请求一次 → 全部命中。
	// 生产同构（get 命中喂频）：每次命中恰喂一次 → 缓冲总数 == 累计请求数。
	for _, id := range ids {
		sim.request(id)
	}
	if got := buffered(); got != 2*numIDs {
		t.Errorf("cumulative fed = %d records, want %d (one record per hit on top of per-insert)", got, 2*numIDs)
	}
}

// evictSlotTotal 返回 shards 个同构真实 evictLists（每分片 totalCap/shards）
// 的三段容量之和，即该组的有效槽位总数。直接读生产组件的 winCap/probCap/
// protCap 字段而非镜像其算式，故 newEvictLists 的取整口径一旦变更，本函数
// 如实反映（不静默失配）。newEvictLists 不预分配 slab（懒增长），构造可忽略。
func evictSlotTotal(shards int, totalCap uint32) uint64 {
	l := newEvictLists(totalCap / uint32(shards))
	return uint64(shards) * (uint64(l.winCap) + uint64(l.probCap) + uint64(l.protCap))
}

// equalCapacityLRU 求「单 lists 对照组」的名义容量，使其有效槽位总数与
// shards 分片组严格相等（等容量对照口径，见 TestH1Gate 注释）。
//
// 必要性：newEvictLists 先除后乘取整，分片越细 Σ段容量越小于名义容量——
// A3-shard16 每分片 6250 → 62+1240+4960=6262，Σ=100,192；而单 lists 名义
// 100,000 → 1000+20000+80000=101,000。对照组凭空多 808 槽（+0.8%）即多
// 0.8% 的命中率预算，属测量伪影而非算法差异，会把 +2pp 门禁压到 1bp 之差。
//
// 解法：由先除后乘口径，单 lists 有效槽位 = (C/100)*101，故 C = 100*(Σ/101)
// 可精确还原（Σ = shards*(perCap/100)*101 恒为 101 的整数倍，无余数损失）。
// 返回值经 evictSlotTotal 复核；不满足严格相等即 Fatalf——对齐失败必须响亮，
// 不得静默退化为不等容量对照。
func equalCapacityLRU(t *testing.T, shards int, totalCap uint32) uint32 {
	t.Helper()
	want := evictSlotTotal(shards, totalCap)
	got := uint32(want / 101 * 100)
	if slots := evictSlotTotal(1, got); slots != want {
		t.Fatalf("equal-capacity alignment failed: %d shards x cap %d = %d slots, but single-lists cap %d = %d slots",
			shards, totalCap, want, got, slots)
	}
	return got
}

// h1Combo 描述一个对照组的完整参数。
type h1Combo struct {
	name   string  // 报告行名（console 输出用英文）
	shards int     // 虚拟分片数（1 = 全局对照组）
	zipfS  float64 // Zipf 偏斜参数
	lru    bool    // true = 纯 LRU 对照（estimate=nil 且无 sketch）
	// capOverride 非 0 时覆盖名义容量 h1Capacity（等容量对齐用，见
	// equalCapacityLRU）。只改容量不改负载：warm-up/测量窗口的请求量仍按
	// h1Capacity 计，全组口径一致。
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
	ratios   [h1Seeds]float64 // 各种子命中率（测量纪律：全部报告）
	median   float64          // 5 种子中位数
	members  [h1Seeds]uint64  // 模拟结束成员表大小（观测项）
	consErrs []string         // 守恒断言失败记录（空 = 全过）
	elapsed  time.Duration    // 本组总耗时（观测项）
}

// runH1Combo 串行执行一个对照组的 h1Seeds 个种子。由独立 goroutine 调用：
// 每实例独占 zipfStream/evictLists/sketch/members（zipfStream 非并发安全，
// 每 goroutine 独立建流——Orchestrator 通报约束），零共享写 → 结果与调度
// 顺序无关、完全确定（sketch 原子 CAS 在单 goroutine 下永不失败；agingMu
// 仅串行化各实例私有记账，不改变语义）。
func runH1Combo(cfg h1Combo) h1ComboResult {
	res := h1ComboResult{cfg: cfg}
	start := time.Now()
	warmup := uint64(h1WarmupX) * uint64(h1Capacity)
	measure := uint64(h1MeasureX) * uint64(h1Capacity)
	for seedI := range h1Seeds {
		seed := h1SeedBase + int64(seedI)
		sim := newSimA3(cfg.shards, cfg.capacity(), !cfg.lru)
		// zipf CDF 构建（~8MB/实例、~10ms）发生在请求循环之前——本测试
		// 只有命中率断言、无计时断言，构建成本不污染任何被测数字。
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
		} // total==0 时命中率记 0（防御：measure>0 下每个请求必计 hit/miss，正常不触发）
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

// TestH1Gate 是 M2 里程碑 G2 门禁（docs/10 §4）：Zipf(1.0) 必测三方对照 +
// 分片敏感度 + 门禁四断言；Zipf 0.8/1.2 为选测信息组（只报数字）。
// 对照组之间以 goroutine 并行（结果确定性不受调度影响，见 runH1Combo 注释），
// 控制总墙钟时间以适配 -race 全量套件的默认超时。FAIL 时输出结构化数字
// （命中率三元组 + 比值 + 全部 5 种子值），裁决权在 Orchestrator。
//
// 喂频口径（L5 收敛修复，Orchestrator 裁决 2026-11-28）：模拟器与生产同为
// 「hits+inserts 全量喂频」——频率记录发生在成员命中路径（生产 get GH 分支
// / simA3.request 命中分支）与新 key 插入路径（生产 set 新 key 分支 /
// simA3.request miss-insert 分支），对齐 Caffeine/Ristretto/otter 在写入/
// 准入时 increment sketch 的业界口径。docs/07 §1 GM 分支「只 Misses++」与
// §2 写路径图缺插入记录点属规格遗漏（同冷启动分支遗漏模式），列入 L6 docs
// 修订清单，不回改 docs。历史教训：L5 P1-3 曾把模拟器对齐到「仅命中喂频」
// 的规格文本，引发候选频率自举死锁——新候选在 window 短暂停留期内几乎拿
// 不到命中（estimate≈0），main 满后 1v1 平局即拒 → main 化石化，gate 3
// FAIL（A3=78.11% < LRU=80.36%）。该口径由 TestSimA3FeedParityWithProduction
// 白盒钉住；门禁数字必须出自与生产同口径的喂频。
//
// 等容量口径（A3 vs pure-LRU 门禁）：newEvictLists 先除后乘取整，分片组的
// Σ段容量小于名义容量——A3-shard16 为 16×6262=100,192 槽，而单 lists 名义
// 100,000 为 101,000 槽。若 pure-LRU 沿用名义 100,000，对照组凭空多 808 槽
// （+0.8%）即多 0.8% 命中率预算，属容量口径不对称造成的测量伪影（曾把
// +2pp 门禁压到 +1.99pp 的 1bp 之差），非算法回归。故 pure-LRU 组的名义容量
// 经 equalCapacityLRU 覆盖为等槽位值（99,200 → 992×101=100,192），使两组
// 有效槽位严格相等后再比命中率。A3 组容量、+2pp 阈值、Zipf/池/warm-up/种子
// 等负载参数一律不动——只对齐对照组的容量口径。
// global-wtinylfu 组同为单 lists（101,000 槽），但其门禁是 A3 ≥ 97%×global
// 的比值口径、实测 ratio≈0.9996 余量充足，不存在同类伪影风险，故不做覆盖。
func TestH1Gate(t *testing.T) {
	logBenchEnv(t)
	// pure-LRU 等容量对齐：有效槽位总数与 A3-shard16 严格相等（见上方注释）。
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
	// 等容量口径说明（console 保持英文）：明示 pure-LRU 的名义容量已覆盖为与
	// A3-shard16 等槽位的值，并给出未对齐时单 lists 的槽位数（伪影规模）。
	a3Slots := evictSlotTotal(16, h1Capacity)
	lruSlots := evictSlotTotal(1, lruCap)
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
			t.Errorf("conservation check failed [%s] %s", r.cfg.name, e)
		}
	}

	med := make(map[string]float64, len(results))
	for _, r := range results {
		med[r.cfg.name] = r.median
	}
	a3, global, lru := med["A3-shard16"], med["global-wtinylfu"], med["pure-lru"]
	s8, s64 := med["A3-shard8"], med["A3-shard64"]

	// 门禁四断言（Zipf 1.0 中位数口径）：FAIL 走 t.Errorf 继续输出全部
	// 数字（不 Fatalf/panic），结构化证据交 INT-2b 裁决。
	reportGate := func(desc string, ok bool, detail string) {
		status := "PASS"
		if !ok {
			status = "FAIL"
		}
		t.Logf("gate [%s] %s: %s", status, desc, detail)
		if !ok {
			t.Errorf("H1 gate FAIL: %s: %s", desc, detail)
		}
	}
	ratio := math.NaN()
	if global > 0 {
		ratio = a3 / global
	}
	reportGate("A3 >= 78% (NFR-3)", a3 >= h1GateMinHit,
		fmt.Sprintf("A3=%.4f threshold=%.4f", a3, h1GateMinHit))
	// global>0 前置：防止 RED/异常路径 0>=0.97×0 的退化通过
	reportGate("A3 >= 97% x global-wtinylfu", global > 0 && a3 >= h1GateGlobalPct*global,
		fmt.Sprintf("A3=%.4f global=%.4f ratio=%.4f threshold=%.2f", a3, global, ratio, h1GateGlobalPct))
	reportGate("A3 >= LRU + 2pp", a3 >= lru+h1GateLRUDeltaPP/100,
		fmt.Sprintf("A3=%.4f lru=%.4f delta=%+.2fpp threshold=+%.0fpp", a3, lru, (a3-lru)*100, h1GateLRUDeltaPP))
	reportGate("|shard8 - shard64| <= 2pp", math.Abs(s8-s64) <= h1GateShardPP/100,
		fmt.Sprintf("s8=%.4f s64=%.4f delta=%.2fpp threshold=%.0fpp", s8, s64, math.Abs(s8-s64)*100, h1GateShardPP))
}

// ---------------------------------------------------------------------------
// W8a · 裁决 A（2026-11-30）：预算形态 H1 认证（生产默认形态）。
// TestH1Gate 认证的是容量形态（组件级模拟、无预算钳制）；本测试认证预算
// 形态（MaxCost>0）的生产 New 接线——enforceBudget 接入 budgetVictim 频率
// 比较后，频率准入在生产默认形态真正生效，命中率必须摆脱分段 LRU 级。
// 修复前 RED 证据：预算形态下 maintain 1v1 结构性不可达（W7 数学证明 +
// profile 实锤），准入退化为位置序分段 LRU，门禁②（≥LRU+2pp）必然 FAIL。
// ---------------------------------------------------------------------------

const (
	h1BudgetShards    = 16             // 生产分片数（与 BenchmarkConcurrentMixed 同形态）
	h1BudgetMaxCost   = int64(100_000) // Σ预算槽位 = 16×6250 = 100,000（cost=1）
	h1BudgetProtShave = uint32(1_000)  // 对照臂 protCap 削减量：101,000 结构槽 → 100,000（等容量严格相等）
)

// runH1BudgetProduction 执行实验臂单种子：生产 New（Shards=16 + MaxCost=
// 100,000 + cost=1 默认 CostFunc）以 Zipf(1.0)@1M 池驱动，Get 命中计数 /
// miss 即 Set 插入——与 simA3.request 的全量喂频口径同构（命中喂 + 插入喂
// 发生在生产 get/set 内部，无需镜像逻辑）。janitor 已停：消除 sketch 老化
// reset 的墙钟依赖（老化节奏由 tick 时刻决定，引入跨 run 非确定性），并与
// 对照臂 simA3 的无老化口径对称——准入语义与老化正交。返回命中率与模拟
// 结束时的成员表大小（Σ 每分片 len(items)；预算钳制 + cost=1 下必须恒等于
// Σ预算槽位，等容量纪律的程序化核对项）。
func runH1BudgetProduction(seed int64) (ratio float64, members uint64) {
	c := New[uint64, uint64](Options[uint64, uint64]{Shards: h1BudgetShards, MaxCost: h1BudgetMaxCost})
	// 确定性纪律；返回值仅影响老化对称性说明，不影响准入语义，忽略可安全。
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

// runH1BudgetLRU 执行对照臂单种子：单链纯 LRU（simA3 + maintain(nil)，
// docs/04 §4 回退预案开关，语义冻结）。等容量纪律（TestH1Gate 历史教训，
// 必须遵守）：实验臂占用被每分片预算硬钳为 Σ=16×6250=100,000；单链名义
// 100,000 的结构槽位因先除后乘口径为 1000+20000+80000=101,000（+1% 测量
// 伪影，曾把 +2pp 门禁压到 1bp 之差的同类风险），故削减 protCap 1,000 →
// Σ=100,000 与实验臂严格相等；削后三段形状（1%/20%/79%）与实验臂 Σ 段
// 形状（992/19840/79360，占比 0.99%/19.8%/79.2%）近似同构，不引入形状
// 偏置。驱动组件全部真实（evictLists/bpWrapper 缺省、maintain(nil)）。
func runH1BudgetLRU(seed int64) (ratio float64, members uint64, consErr string) {
	sim := newSimA3(1, h1Capacity, false)
	sim.lists[0].protCap -= h1BudgetProtShave
	z := newZipfStream(seed, 1.0, h1Pool)
	warmup := uint64(h1WarmupX) * uint64(h1Capacity)
	measure := uint64(h1MeasureX) * uint64(h1Capacity)
	for i := uint64(0); i < warmup; i++ {
		sim.request(z.Next())
	}
	sim.counting = true // 测量窗口开启：warm-up 状态保留，从此计数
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

// TestH1GateBudgetForm 预算形态 H1 认证（裁决 A 验收）：生产 New（Shards=16、
// MaxCost=100,000 → Σ预算槽位 100,000、cost=1）+ Zipf(1.0) 同池 1M / 5 种子 /
// warm-up 20× / 测量 50× 口径（与 TestH1Gate 完全一致的负载参数），门禁两
// 断言：① 命中率中位数 ≥78%（NFR-3 口径）；② ≥ 等有效槽位 pure-LRU 对照
// +2pp——频率准入在预算形态真正生效的直接证据（修复前预算形态退化为分段
// LRU 级，本门禁必然 FAIL，即本测试的 RED 形态）。两臂各种子实例由独立
// goroutine 独占驱动（zipfStream 非并发安全、每 goroutine 独立建流；零共享
// 写 → 结果确定、与调度无关），运行时长参照 TestH1Gate。FAIL 时输出结构化
// 数字（全部 5 种子值 + 中位数 + 两臂槽位数/成员数），裁决权在 Orchestrator，
// 不调参救数。
func TestH1GateBudgetForm(t *testing.T) {
	logBenchEnv(t)
	budgetPerShard := (h1BudgetMaxCost-1)/int64(h1BudgetShards) + 1 // 与 New 同款「先减后除」溢出安全公式
	expSlots := uint64(budgetPerShard) * uint64(h1BudgetShards)
	probe := newEvictLists(h1Capacity) // 对照臂结构槽位探针（削 protCap 后）
	lruSlots := uint64(probe.winCap) + uint64(probe.probCap) + uint64(probe.protCap) - uint64(h1BudgetProtShave)
	if lruSlots != expSlots {
		t.Fatalf("equal-capacity alignment failed: budget-form %d slots (%d shards x budget %d) vs shaved single-list LRU %d slots",
			expSlots, h1BudgetShards, budgetPerShard, lruSlots)
	}

	var prodRatios, lruRatios [h1Seeds]float64
	var prodMembers, lruMembers [h1Seeds]uint64
	var lruConsErrs [h1Seeds]string
	start := time.Now()
	var wg sync.WaitGroup
	for i := range h1Seeds {
		seed := h1SeedBase + int64(i)
		wg.Add(2)
		go func() { // 各 goroutine 写数组互异下标，无数据竞争（TestH1Gate 同款手法）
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
	// 等容量口径说明（console 保持英文）：两臂槽位数全量打印，肉眼核对纪律。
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
			t.Errorf("conservation check failed [pure-lru-equalcap] %s", e)
		}
	}
	// 预算钳制核对（实验臂）：成员表必须恒等 Σ预算槽位（cost=1 → 条数 ==
	// costSum == budget/shard；不等即钳制被破坏或哈希碰撞异常，门禁数字不可信）。
	for i, m := range prodMembers {
		if m != expSlots {
			t.Errorf("budget clamp broken: production arm seed=%d members = %d, want %d (= %d shards x budget %d)",
				h1SeedBase+int64(i), m, expSlots, h1BudgetShards, budgetPerShard)
		}
	}

	reportGate := func(desc string, ok bool, detail string) {
		status := "PASS"
		if !ok {
			status = "FAIL"
		}
		t.Logf("gate [%s] %s: %s", status, desc, detail)
		if !ok {
			t.Errorf("H1 budget-form gate FAIL: %s: %s", desc, detail)
		}
	}
	reportGate("budget-form >= 78% (NFR-3)", prodMed >= h1GateMinHit,
		fmt.Sprintf("budget=%.4f threshold=%.4f", prodMed, h1GateMinHit))
	reportGate("budget-form >= LRU + 2pp (ruling A: frequency admission effective in budget form)",
		prodMed >= lruMed+h1GateLRUDeltaPP/100,
		fmt.Sprintf("budget=%.4f lru=%.4f delta=%+.2fpp threshold=+%.0fpp", prodMed, lruMed, (prodMed-lruMed)*100, h1GateLRUDeltaPP))
}

// medianUint64 返回副本的中位数（奇偶数均取中间偏上位；空切片返回 0，
// benchmark 框架保证 b.N≥1 故正常路径非空）。
func medianUint64(v []uint64) uint64 {
	if len(v) == 0 {
		return 0
	}
	s := append([]uint64(nil), v...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	return s[len(s)/2]
}

// medianFloat64 返回副本的中位数（调用方保证非空：GC 组 cycles=10 常量）。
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
// NFR-4 元数据开销（docs/10 §5.1 / docs/05 §4 / CR-5）：以真实组件装配
// 1M 节点（slab 走真实 alloc+pushFront 的 append 增长路径 + 生产规格
// sketch + ttlIdx 切片），双口径输出：
//   ① 实测：runtime.ReadMemStats HeapAlloc 前后差（构建后先 GC 清掉 append
//      旧数组等瞬态垃圾，余下即保留足迹）；
//   ② 解析复算：结构字节数（slab 按实测 evictNodeSize=24B 而非 docs/05 的
//      16B——Orchestrator 通报既成事实；分 cap/len 两口径）。
// 分母为 docs/05 §4 解析基准（entries × value 均值），不实际分配 value。
// 判定对照 docs/05 §4 达标策略；数字与判定仅记录——NFR-4 裁决权在 INT-2b。
// ---------------------------------------------------------------------------

// overheadFixture 是 1M 节点的真实组件装配体（slab+sketch+ttlIdx）。
type overheadFixture struct {
	lists  []*evictLists
	sk     *sketch
	ttlIdx [][]uint32
}

// buildOverheadFixture 以真实 API 装配：每分片 newEvictLists 后逐个
// alloc+pushFront（slab 按需 append 增长原样保留——增长松弛是真实开销的
// 一部分）；ttlIdx 按 docs/05 §4「30% entry 有 TTL」假设填充；sketch 为
// 生产规格 newSketch(sketchColumns)（CMS 2MB + doorkeeper 128KB）。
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

// BenchmarkMetadataOverhead 报告 NFR-4 元数据/值内存比值（判定 <15%）。
// 注意：本基准的 ns/op 是装配成本（非门禁指标），门禁数字是日志中的
// 字节口径；-count=5 时每次运行各自输出判定行。
func BenchmarkMetadataOverhead(b *testing.B) {
	logBenchEnv(b)
	const (
		entries    = 1_000_000 // docs/05 §4：百万 key 场景
		ttlEntries = 300_000   // docs/05 §4：30% entry 有 TTL
		shards     = 16
		valueSize  = 100 // docs/05 §4 基准：value 均值 100B → 总值 100MB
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
// NFR-5 扩展项（docs/10 §5.1 / CR-5）：GC STW pause 增量。
// 1M entry 装载（近生产形态：items map 带 string 键指针 + 零指针 slab +
// sketch + ttlIdx）vs 空载基线，各强制 runtime.GC()×10，读取 runtime/
// metrics GC STW 累计直方图（Go 1.26 现行指标 "/sched/pauses/total/gc:
// seconds"，即 dispatch 所引 "/gc/stop-the-world/pauses" 的同语义替代，
// 详见 stwPausesTotal 注释）作差取中位数。
// 口径说明：直方图按桶下界加权近似（Go 未暴露精确 STW 总量），前后同口径
// 作差，近似误差相互抵消，对 <2ms 阈值判定足够。
// delta >2ms 仅升级记录（INT-2b），不自动阻断（handoff Task 6 验收）。
// ---------------------------------------------------------------------------

// gcVal64 是 64B 无指针值类型（docs/10 §5.1：V=64B 值类型），与 string 键
// 组合成 GC 扫描面贴近生产的 1M entry 堆。
type gcVal64 struct{ _ [8]uint64 }

// gcFixture 是 1M entry 装载堆：指针源主要来自 items map 的 string 键与
// entry.key 字段；slab/sketch/ttlIdx 全零指针（NFR-5 设计主张的验证对象）。
type gcFixture struct {
	items  []map[uint64]entry[string, gcVal64]
	lists  []*evictLists
	sk     *sketch
	ttlIdx [][]uint32
}

// buildGCFixture 按生产形态装配 1M entry：h=xxhash64(string key)，低位选
// 分片；items[h]=entry（含 string 键）；slab 经真实 alloc+pushFront；30%
// entry 追加 ttlIdx（docs/05 §4 假设）。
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
		if id%10 < 3 { // 30% entry 有 TTL（docs/05 §4）
			f.ttlIdx[shard] = append(f.ttlIdx[shard], idx)
		}
	}
	return f
}

// stwPausesTotal 读取 GC STW pause 累计直方图的下界加权和（秒）。
// 指标名说明：dispatch 引用的 "/gc/stop-the-world/pauses" 在 Go 1.26 已
// 移除；此处使用语义完全相同的现行指标 "/sched/pauses/total/gc:seconds"
// （官方描述：从决定 STW 到世界恢复的时间；已废弃的 "/gc/pauses:seconds"
// 亦标注与其 identical）。直方图为 Cumulative（桶计数单调递增），故按
// 前后差值取每循环增量。
// Go 1.26 直方图布局：Buckets 是 len(Counts)+1 个桶边界（升序），第 i 桶
// = [Buckets[i], Buckets[i+1])、权重 Counts[i]；下界加权即 Σ Buckets[i]×
// Counts[i]，跳过 ±Inf 边界与零计数桶（防 Inf×0=NaN 污染总和）。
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
// （阈值 <2ms，docs/10 §5.1）。空载基线在每轮装载前测量：首轮基线包含
// 清扫测试进程残留堆的一次性成本，10 循环中位数可吸收该噪声。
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
		if !(delta < 2.0) { // NaN（指标不可用）同样落入升级分支，不产出假判定
			verdict = "ESCALATE (>= 2ms or metric unavailable; INT-2b records, non-blocking)"
		}
		b.Logf("GC STW pauses (cycles=%d, entries=%d): baseline median=%.3f ms, loaded median=%.3f ms, delta=%+.3f ms -> %s",
			cycles, entries, baseMed, loadMed, delta, verdict)
		b.Logf("  baseline samples (ms)=%v", round3(base))
		b.Logf("  loaded   samples (ms)=%v", round3(loaded))
	}
}

// ---------------------------------------------------------------------------
// NFR-7 GetOrLoad 未命中回源分配 + NFR-8 K→string 转换开销（Task 7）
// ---------------------------------------------------------------------------

// benchLoaderValue 是基准 Loader 返回的定值：编译期常量字符串，令 Loader
// 自身对 allocs/op 的贡献为 0，使测得的分配全部归因于 GetOrLoad 未命中
// 路径（keyString 转换 + singleflight Do 结构 + 值装箱 + Set 写回），而非
// 假数据构造。返回 error=nil 走成功写回分支（miss 路径的完整链路）。
const benchLoaderValue = "value-for-benchmark-loader"

// BenchmarkGetOrLoadMiss 度量 string 键的未命中回源路径 allocs/op（NFR-7：
// Do 路径目标 ≤2）。每次迭代先 Delete 再 GetOrLoad 以强制未命中——Delete
// 命中 map 删除 + slab release，自身 0 alloc，不污染 allocs 归因（仅计入
// ns/op，而 NFR-7 门禁只看 allocs/op）。keyString 对 string 键直通 0 alloc。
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

// BenchmarkGetOrLoadMissInt 是 NFR-7 的 K=int 实例化：keyString 走
// strconv.FormatInt，未命中路径较 string 键多 1 次分配（Runbook Step 7.3
// 明示"int key 用 strconv 预期 1 alloc 在 miss 路径可容忍并计入"）。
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

// BenchmarkKeyString 度量 NFR-8：泛型 K→string 转换 <20ns/op（string 与
// int 两条快速路径）。benchSink 累加长度防死代码消除；转换结果为局部变量，
// 除 int 路径的 strconv 分配外不引入额外堆分配。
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
// ERC W5 覆盖矩阵缺口补齐（审查报告 2026-11-30 §1 缺口 #3/5/6/7/9/10/11/
// 12/15/16 + §2.7 env 记录一致性）。本波测量纪律（docs/10 §7）：
//   - 本波在并行负载机器上执行，所有 ns 数字仅为「能跑 + 方法学正确」的
//     短跑参考值，不构成任何性能结论；门禁出数须按 docs/10 §7 固定环境
//     （固定 CPU 频率、关闭其他负载）、-count≥5 取中位数。
//   - setup 后一律 b.ResetTimer()；StartTimer 仅出现在 StopTimer 之后
//     （批次化计时）；RunParallel 内只做局部累积、循环外单次 atomic Add；
//     allocs/op 判读注意整除截断与 tiny(<16B) 显示失真（审计 §2.8/C4）。
// ---------------------------------------------------------------------------

// BenchmarkGetHitTTL 度量带 TTL 条目的 Get 命中路径（缺口 #10 命中侧）。
// W4 惰性时钟回归门禁：W4 将时钟读取移入 expireAt!=0 分支后，TTL 命中路径
// 仍需支付 c.now() 时钟成本——本基准钉住该路径不发生回归；与无 TTL 的
// BenchmarkGetHit 对照，两者差值 ≈ 时钟读取 + 过期判定的全部成本。
// 口径与 GetHit 完全一致：string 键、1 万工作集、Shards=16、无 MaxCost；
// TTL=1h 远大于任何基准窗口 → 测量窗内惰性过期不可达、janitor 抽样恒空转
// （条目恒 live），归因干净。口径：单操作延迟；门禁（NFR-6 同口径）：
// 0 allocs/op。
func BenchmarkGetHitTTL(b *testing.B) {
	logBenchEnv(b)
	const numKeys = 10_000
	const ttl = time.Hour // 足够长：基准窗口内条目绝不过期（排除惰性过期污染）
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

// ConcurrentMixed 键空间分区（总池 1M = NFR-2 生产规模口径）：
//   - [0, 50k)      热区：预填常驻 + 预热晋升 protected，80% Get 段的目标
//     集合（预算的 50%）；
//   - [50k, 900k)   写区：10% Set 段在 850k 池内循环——池 ≫ 预算（100k），
//     稳态 = 每 Set 一次「插入 → maintain 准入 → 预算淘汰」churn（与
//     BenchmarkSet/half-full 同构）；
//   - [900k, 1M)    冷区：10% Get 段恒 miss（从不写入）。
//
// 热区存活性论证（W8a 裁决 A 后口径）：热键经预热 Get 晋升 protected 段
// （每分片 ~3125 < protCap 4960）且读段持续高频命中保持晋升态、sketch
// 频率一路抬升；写区键只过境 window（850k 池循环重访周期 ≫ window 驻留
// 期，永不晋升、est≈0）；budgetVictim 频率比较下 victim 位恒为 probation
// 尾的最早准入热键（预热保证 est≥1，churn 期 probation 冻结不再增长），
// 写区 candidate 频率永不严格胜出 → 平局/落败恒拒绝 candidate，淘汰
// 100% 落在写区、热区不被触及（实测命中率经尾部输出核对）。
const (
	mixedTotalKeys = 1_000_000                                      // 总键池（NFR-2 口径：1M key）
	mixedHotKeys   = 50_000                                         // 热区（80% Get 命中段目标）
	mixedWriteKeys = 850_000                                        // 写区（10% Set churn 池）
	mixedMissKeys  = mixedTotalKeys - mixedHotKeys - mixedWriteKeys // 冷区（10% Get miss，恒 100k）
)

// BenchmarkConcurrentMixed 以 RunParallel 度量真实 Cache 的并发混合读写
// 聚合吞吐（缺口 #11 吞吐侧；NFR-2「≥500 万 ops/s」的测量载体——此前套件
// 全部为顺序循环，审计报告 §4 的争用三件套 ①③ 因此不可执行）。
//
// 形态：1M 键池 / MaxCost=100k（生产预算形态：每分片 6250）/ Shards=16；
// 操作混合精确 80% Get 命中 + 10% Set + 10% Get miss——以 i%10 确定性
// 轮转（无 RNG 开销、无分布漂移、可复现）。GOMAXPROCS 不覆写（生产默认
// 形态），实际值由 logBenchEnv 与尾部输出记录。
//
// 淘汰形态分段（尾部 evictions 输出判读）：短跑（≤10^5 op，写区循环仅
// 覆盖预填过的覆写段，覆写 delta=0 不触发执法）evictions = 写区预填期
// 哈希不均溢出（~0.5%，频率比较拒绝写区 candidate / 偶逐写区冷 victim，
// 热区零伤亡），预热 Get 段零淘汰，随后收敛归零；长跑（≥10^6 op，写区
// 进入未预填新键段）才进入「每新键 Set 一次预算频率比较（budgetVictim）
// 淘汰」的持续稳态 churn——NFR-2 门禁出数须用长跑。注：maintain 的容量
// 1v1 在预算形态结构性不可达（1v1 需 total ≥ mainCap+winCap+1 > budget，
// W7 证明），旧注释「热键迁移触发 main 满 1v1 过渡逐出」系失实表述，已按
// 裁决 A（频率准入经 enforceBudget 发生）修正。
//
// 分布选择均匀而非 Zipf 的理由：① 本基准目标是混合操作下的聚合吞吐与
// 锁/sketch 争用（NFR-2），均匀轮转使 16 分片覆盖最大化、争用采样均衡；
// Zipf 会把负载集中到热分片，系统性低估跨分片争用与 sketch agingMu 竞争；
// ② zipfStream 非并发安全，每个 RunParallel goroutine 需独立实例 + O(池)
// CDF 构建，且每 op 的 Float64+二分采样成本（~10-20ns）会直接污染聚合吞吐
// 归因；③ 偏斜负载的命中率验证已由 TestH1Gate（Zipf 0.8/1.0/1.2）覆盖，
// 此处不重复其职责。
//
// 口径：聚合吞吐而非延迟——ns/op = 墙钟 / 全部 goroutine 总 op 数
// （RunParallel 天然语义），单操作延迟分布归 BenchmarkP99Latency；吞吐
// ops/s = 1e9 / ns·op（NFR-2 阈值 ⇔ ns/op ≤ 200）。allocs/op 预期 0
// （Get 命中/miss 与 Set 稳态路径均零分配，NFR-6 纪律的并发侧证据；
// 小 b.N 短跑下 goroutine 启动栈等一次性分配未被摊薄，allocs 读数偏高
// 属显示失真，判读以 ≥10^5 op 的运行为准）。
// 门禁出数须按 docs/10 §7 固定环境、≥5 次取中位数。
func BenchmarkConcurrentMixed(b *testing.B) {
	logBenchEnv(b)
	if mixedHotKeys+mixedWriteKeys+mixedMissKeys != mixedTotalKeys {
		b.Fatalf("key-space partition mismatch: %d+%d+%d != %d", mixedHotKeys, mixedWriteKeys, mixedMissKeys, mixedTotalKeys)
	}
	c := New[string, string](Options[string, string]{
		MaxCost: setBenchMaxCost, // 100k：生产预算形态（与 BenchmarkSet 同常量）
		Shards:  16,
	})
	defer c.Close()
	keys := buildBenchKeys(mixedTotalKeys)
	// 预填至恰满预算，顺序 =「热区先填 + 预热晋升，写区后填」（W8a 裁决 A
	// 重基线）：budgetVictim 频率比较接管预算执法后，预填期溢出（哈希不均
	// ±0.6%）的牺牲者由 sketch 频率决定，而全冷启动下存在两类热键误杀：
	// ① 平局拒绝 window 尾 candidate——「写区先、热区后」顺序会让热区作为
	// candidate 吸收全部溢出（实测 ~460 热键死亡）；② doorkeeper 碰撞噪声
	// （100k 键 / 1M 位 → ~4.9% 冷键首观察即入 CMS，est 虚高至 1）——
	// 「热区先、写区后」但热区未预热时，est=1 的噪声冷 candidate 会严格
	// 战胜 est=0 的热 victim（实测 ~24 热键死亡）。故热区先单独预填（50k，
	// 每分片 ~3125 ≪ 预算 6250，构造性零淘汰）并经预热 Get 晋升 protected
	// + 建立 est≥1 频率优势，再填写区：溢出淘汰的 candidate/victim 双双落
	// 在写区（est 0/1 平局或热 victim 频率更高），热区受频率+段位双重保护。
	// 旧位置序下该保证来自「写区先填 → probTail 恒为写区」；频率序下必须
	// 来自「热区先预热」。满预算起点使长跑自写区新键段（i/10 ≥ 50k）起即
	// 进入「每新键 Set 一次预算频率比较（budgetVictim）淘汰」的稳态 churn
	// （裁决 A 接线：预算形态的频率准入发生在 enforceBudget——maintain 的
	// 容量 1v1 在预算形态结构性不可达，见 budgetVictim 注释的 W7 证明摘要）。
	for i := range mixedHotKeys {
		c.Set(keys[i], benchSetValue)
	}
	// 预热 #1（计时外）：热区每键 Get 一次 → onAccess 将 window/probation
	// 中的热键晋升 protected 段，同时喂频（第 2 次观察 → est≥1；未及刷入
	// 的 <64 条/分片缓冲由写区预填前 64 次 Set 的 flush 兜底送达，远早于
	// 首个溢出淘汰点）。热键若在此发现被逐 = 预填预算接线回归（热区预填
	// 远低于预算，构造性零淘汰），响亮失败。
	for i := range mixedHotKeys {
		if _, ok := c.Get(keys[i]); !ok {
			b.Fatalf("hot key %d evicted during hot prefill (hot zone alone is far below budget, must survive)", i)
		}
	}
	for i := range setBenchMaxCost - mixedHotKeys {
		c.Set(keys[mixedHotKeys+i], benchSetValue)
	}
	// 预热 #2 / 热区存活复核（计时外，真正的 tripwire）：写区预填的溢出
	// 淘汰必须全部由写区吸收，热键一个不少；同时二次喂频（est 继续抬升）
	// 并预热读段分支预测路径。
	for i := range mixedHotKeys {
		if _, ok := c.Get(keys[i]); !ok {
			b.Fatalf("hot key %d evicted during write prefill (ruling A: frequency-protected hot zone must survive overflow churn)", i)
		}
	}
	var gidAlloc atomic.Int64
	var totalHotHits, totalHotMisses, totalColdMisses, totalColdHits, totalSets atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		// 各 goroutine 以不同相位起步（7919 为质数）：打散「同一时刻同一
		// 分片」的访问序相关性。gid 分配是每 goroutine 一次的 atomic（非
		// 循环内共享 sink，纪律合规）。
		i := int(gidAlloc.Add(1)) * 7919
		var hotHits, hotMisses, coldMisses, coldHits, sets uint64
		for pb.Next() {
			r := i % 10
			switch {
			case r < 8: // 80%：Get 热区（目标命中；churn 下若被淘汰则如实计入 hotMisses，不 Fatal）
				if _, ok := c.Get(keys[(i/10)%mixedHotKeys]); ok {
					hotHits++
				} else {
					hotMisses++
				}
			case r == 8: // 10%：Set 写区（新键 churn：插入 → maintain → 预算淘汰）
				c.Set(keys[mixedHotKeys+(i/10)%mixedWriteKeys], benchSetValue)
				sets++
			default: // 10%：Get 冷区（恒 miss；命中即分区被污染，如实计数供尾部核对）
				if _, ok := c.Get(keys[mixedHotKeys+mixedWriteKeys+(i/10)%mixedMissKeys]); ok {
					coldHits++
				} else {
					coldMisses++
				}
			}
			i++
		}
		// 纪律（审计 §2.4）：循环内局部累积，退出后单次 atomic Add。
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
	b.Logf("aggregate throughput = %.2fM ops/s over %s (ns/op is aggregate-throughput semantics, NOT per-op latency; NFR-2 gate: >= 5M ops/s in fixed env per docs/10 sec.7)",
		float64(b.N)/wall.Seconds()/1e6, wall.Round(time.Millisecond))
}

// P99Latency 形态常量（NFR-1：100 万 key、16 goroutine 并发 Get）。
const (
	p99Goroutines = 16              // 规格 goroutine 数（实际 spawn 数恒等于此值，输出记录）
	p99NumKeys    = 1_000_000       // NFR-1 规格工作集：1M key 全命中负载
	p99MinWindow  = 2 * time.Second // 测量窗下限：跨 ≥20 个 janitor tick（100ms）+ 多次 sketch aging
	// p99ElapsedCheckStride 是窗口达标后的「已运行时长」检查步长：b.N 较大
	// 时 op 数条件先满足、时钟检查每 64 op 才发生一次，把额外时钟读取摊薄
	// 到 <1ns/op；b.N 较小（窗宽兜底模式）时检查逐 op 进行，但其时钟读取
	// 位于 observe 之后，不进入任何被记录的操作延迟。
	p99ElapsedCheckStride = 64
)

// latHist 是 per-goroutine 零分配 log2 直方图：桶 i≥1 覆盖 [2^(i-1), 2^i)
// ns，桶 0 覆盖 [0,1)ns；bucket = bits.Len64(uint64(dt))。固定 [64]uint64
// 数组（预分配于计时窗外），测量循环内仅一次下标自增——零分配、无锁、
// 无共享可变状态。桶界在 1μs 门禁线附近为 {512,1024,2048}ns，对
// 「P99<1μs」判定粒度足够（判定同时输出 fracBelow1us 精确口径）。
type latHist [64]uint64

// observe 记录一次耗时样本（ns）。负值（时钟回拨防御）钳入桶 0。
func (h *latHist) observe(dt int64) {
	if dt < 0 {
		dt = 0
	}
	h[bits.Len64(uint64(dt))]++
}

// percentile 返回分位数 q∈(0,1) 的桶内线性插值（ns，Prometheus
// histogram_quantile 同款口径）：rank=q×total 定位所在桶 [lo,hi) 后按
// rank 在桶内占比均匀插值。插值最大相对误差为半桶宽（桶界处 ~50%），故
// 1μs 门禁判定须同时参考 fracBelow1us（桶界 1024ns 与门禁线 1000ns 的
// +2.4% 偏差已声明）。空直方图返回 0。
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
	return math.Ldexp(1, 63) // 理论不可达（rank ≤ total 必在末桶内命中）
}

// fracBelow1us 返回 <1024ns 的样本占比：桶 0..10 的上界均 ≤1024ns（桶 10
// = [512,1024)），故该占比是「延迟 <1μs」的桶精确口径（以 1024 近似 1000，
// +2.4% 保守偏差）。NFR-1「P99<1μs」⇔ fracBelow1us ≥ 0.99。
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

// BenchmarkP99Latency 度量 NFR-1 规格下并发 Get 的延迟分布（缺口 #11
// 延迟侧；NFR-1「读延迟 P99 <1μs」的测量载体）。
//
// 形态：1M 键全命中负载、无 MaxCost——NFR-1 规格要求 1M key 工作集并发
// Get；若加生产预算（100k）则仅 10% 常驻、九成 miss，与「读延迟」的命中
// 语义矛盾（预算形态的并发混合归 BenchmarkConcurrentMixed）。预填自检：
// Evictions 必须为 0（1M < 段容量和 ~1.058M，main 不满、零淘汰）。
// 16 goroutine（规格常量，输出记录实际值）各自以奇数步长 + 相位偏移循环
// 扫描键空间（步长 2g+1 与 2^20 互质 → 遍历全空间；不同 goroutine 的
// 分片访问序去相关），每 op 以 time.Now 计时写入私有 log2 直方图
// （零分配；goroutine 各写互异下标，无共享可变状态）。
//
// 测量窗纪律：强制 ≥2s——跨 ≥20 个 janitor tick（100ms 抽样的分片锁
// 竞争）与多次 sketch aging（added 经 bpWrapper flush 合并记账达
// sampleSize≈2.62M 后，下个 janitor tick 的 maybeAge 执行一次：agingMu
// 内仅 ns 级记账，~0.6ms 全表 sweep 锁外执行、与数据面 increment CAS
// 争用——P1-1 后数据路径不触发老化），P99.9 因此真实覆盖后台路径尾延迟。
// b.N 较小时（如 -benchtime=10x 快验证）实际执行 op 数远超 b.N，故
// ns/op 经 ReportMetric 以「墙钟/实际 op 数」替换框架默认的 wall/b.N
// （否则失真 10^6 倍）；该 ns/op 是聚合吞吐语义（16 goroutine 合计），
// 延迟结论只看 P50/P99/P99.9 行。-benchmem 下 B/op、allocs/op 同为
// b.N 除数失真口径，不作分配门禁用——Get 路径 0-alloc 门禁归
// BenchmarkGetHit/GetHitTTL（b.N=实际 op 数的口径）。
//
// 已知 harness 开销（声明）：每 op 含 2 次计时时钟读取（t0 + time.Since，
// darwin/arm64 单次 ~40-100ns，报告 §5.1 #1/#4），绝对读数含此测量地板，
// 跨环境对比须同 harness 同口径。门禁出数须按 docs/10 §7 固定环境、
// -count≥5 取中位数后判定 NFR-1。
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
	counts := make([]int64, p99Goroutines)  // 各 goroutine 实际 op 数（互异下标，无竞争）
	misses := make([]int64, p99Goroutines)  // 各 goroutine miss 计数（预期恒 0）
	opsPerG := max(int64(b.N)/p99Goroutines, 1)

	// 有意不调用 b.ReportAllocs()：窗宽兜底使实际 op 数 ≫ b.N，B/op 与
	// allocs/op 的 b.N 除数口径完全失真（goroutine 启动栈等一次性分配
	// 无法摊薄）——分配门禁归 GetHit/GetHitTTL（b.N=实际 op 数口径）。
	b.ResetTimer()
	start := time.Now()
	var wg sync.WaitGroup
	for g := range p99Goroutines {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			hist := &hists[g]
			step := 2*g + 1                         // 奇数步长：与 2^20 键空间互质，循环遍历全空间
			idx := g * (p99NumKeys / p99Goroutines) // 相位偏移：各 goroutine 起点分布在不同键段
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
				// 双条件退出：op 数达标（b.N 语义）且窗口 ≥2s（janitor/
				// aging 覆盖纪律）。窗口时钟检查以 64 op 为步长（overshoot
				// ≤64 op ≈ 数 µs，可忽略），摊薄检查成本至 <1ns/op。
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
	// ns/op = 墙钟 / 实际 op 数（聚合吞吐语义；替换框架 wall/b.N，见函数注释）。
	b.ReportMetric(float64(wall.Nanoseconds())/float64(totalOps), "ns/op")
	p50 := merged.percentile(0.50)
	p99 := merged.percentile(0.99)
	p999 := merged.percentile(0.999)
	b.Logf("P50=%.0fns P99=%.0fns P99.9=%.0fns fracBelow1us=%.4f (log2-bucket interpolated; NFR-1 gate: P99 < 1us <=> fracBelow1us >= 0.99)",
		p50, p99, p999, merged.fracBelow1us())
	b.Logf("ops=%d (b.N=%d, floor-extended) window=%s goroutines=%d (spec const, all spawned) GOMAXPROCS=%d aggregateThroughput=%.2fM ops/s",
		totalOps, b.N, wall.Round(time.Millisecond), p99Goroutines, runtime.GOMAXPROCS(0),
		float64(totalOps)/wall.Seconds()/1e6)
	b.Logf("note: per-op latency includes ~2 clock reads of harness overhead (darwin/arm64 ~40-100ns each); gate numbers require fixed env + >=5 runs median per docs/10 sec.7")
}

// BenchmarkGetMiss 隔离 Get 未命中路径（缺口 #3——此前 miss 成本仅内嵌于
// GetOrLoadMiss 循环，无独立归因）。预填 1 万键常驻区（与 GetHit 同工作集
// 规模），对另一组从不写入的 1 万键计时全 miss。
// 路径：hash → 分片锁 → map 查找不中 → 分片本地 misses 计数器自增
// （C-5 per-shard；miss 计数含在口径内，docs/06 §4）→ 返回零值。与 BenchmarkGetHit 对照即「命中−
// 未命中」差值 = 命中侧多付的 bpWrapper.record + touchNode + hits 计数。
// 口径：单操作延迟；门禁归属：覆盖类（无 NFR 阈值）；预期 0 allocs/op
// （NFR-6 同路径纪律：miss 亦零分配）。
func BenchmarkGetMiss(b *testing.B) {
	logBenchEnv(b)
	const numKeys = 10_000
	c := New[string, string](Options[string, string]{Shards: 16})
	defer c.Close()
	keys := buildBenchKeys(2 * numKeys)
	for _, k := range keys[:numKeys] {
		c.Set(k, benchSetValue) // 常驻区：miss 计时发生在「已填充 map」上（贴近生产 miss 形态）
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

// BenchmarkSetOverwrite 隔离同键覆写路径（缺口 #5）：shard.set 的覆写分支
// 复用既有节点（unlink + pushFront 重插 window 头，idx 不变）且不喂频
// （覆写非准入事件），与 BenchmarkSet 的「新键插入」形态（alloc +
// insertEntry + maintain 准入 + bpw.record）路径完全不同。
// 两个子基准的唯一变量 = DefaultTTL：
//   - no-ttl：expireAt=0 → ttlTracked=false，ttlIdx 恒空；
//   - ttl-tracked：DefaultTTL=1h → 首写与覆写均 expireAt≠0，覆写命中
//     P1-1 ttlTracked=true 分支——复用既有存活槽位、禁止重复 append
//     ttlIdx（令牌续期/会话刷新形态负载不污染 janitor 抽样池）。
//
// 5k 键工作集使每分片（~312）恒低于 winCap（655）：覆写的 unlink+pushFront
// 不改变 winLen，maintain/enforceBudget 全程不触发，归因干净。OnRemoved 未
// 装配（nil notifier，Replaced 通知仅剩 notifyRemoval 一次 nil 判定；装配
// 对照归 SetHookNil/NonNil 家族）。
// 口径：单操作延迟；门禁归属：覆盖类；预期 0 allocs/op。
// 自检：结束后 Σlen(ttlIdx) 必须恒等于键数（ttl 组）或 0（no-ttl 组）——
// 不稳定即覆写路径在重复 append（P1-1 回归信号）。
func BenchmarkSetOverwrite(b *testing.B) {
	b.Run("no-ttl", func(b *testing.B) { runSetOverwriteBench(b, 0) })
	b.Run("ttl-tracked", func(b *testing.B) { runSetOverwriteBench(b, time.Hour) })
}

// runSetOverwriteBench 是 BenchmarkSetOverwrite 的共用驱动（defaultTTL 是
// 唯一变量）。TTL=1h 远大于基准窗口：条目恒 live，惰性过期/janitor 清理
// 不可达，覆写分支不受过期路径干扰。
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
		c.Set(k, benchSetValue) // 首写：全部键入 window/probation（后续计时全为覆写）
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Set(keys[i%numKeys], benchSetValue) // 同键覆写：unlink+pushFront 复用节点
	}
	b.StopTimer()
	ttlSlots := 0
	for _, s := range c.shards {
		ttlSlots += len(s.ttlIdx) // 白盒观测：P1-1 覆写去重分支的直接证据
	}
	want := 0
	if defaultTTL > 0 {
		want = numKeys
	}
	if ttlSlots != want {
		b.Errorf("ttlIdx total = %d, want %d (unstable => overwrite path appends duplicate slots, P1-1 regression)", ttlSlots, want)
	}
	s := c.Stats()
	b.Logf("evictions=%d (want 0: overwrite delta=0 keeps costSum flat) ttlIdx=%d defaultTTL=%s", s.Evictions, ttlSlots, defaultTTL)
}

// Delete 基准常量：稳态规模 90k = 预算（setBenchMaxCost=100k）的 90%——
// 为分片哈希不均留裕量，回填段永不越预算（Evictions 自检恒 0 的前提）；
// 批次 1024 把 StopTimer/StartTimer 边界开销摊薄到 <0.2ns/op。
const (
	deleteBenchKeys  = 90_000
	deleteBenchBatch = 1024
)

// BenchmarkDelete 隔离 Delete 路径（缺口 #6——此前 Delete 的 ns 归因混入
// GetOrLoadMiss 循环，审计 §2.5 已声明该污染）。
// 稳态口径：先填满 90k，计时窗内只 Delete 一批（1024 键），StopTimer 后
// 回写同批键恢复规模再继续——缓存规模恒定 ~90k，排除「越删越空的 map」
// 造成的路径漂移；回填走生产 Set 路径（window 插入 → maintain 无条件准入：
// 每分片 prob+prot ~5563 < 6200 main 不满），位于计时窗外。
// Delete 路径：hash → 分片锁 → map 查找命中 → delete（swissmap 清槽）→
// costSum 扣减 → slab release（unlink + 死亡标记 + free-list 入链）→
// notifyRemoval（未装配时一次 nil 判定）。
// 口径：单操作延迟（仅 Delete；回填不计入）；门禁归属：覆盖类；
// 预期 0 allocs/op。自检：Evictions 必须为 0（删/写交替恒低于预算，出现
// 淘汰即稳态被破坏、数字失真）。拆卸（defer Close）位于最终 StopTimer
// 之后，不污染计时窗（陷阱 #40 纪律）。
func BenchmarkDelete(b *testing.B) {
	logBenchEnv(b)
	c := New[string, string](Options[string, string]{
		MaxCost: setBenchMaxCost,
		Shards:  16,
	})
	defer c.Close()
	keys := buildBenchKeys(deleteBenchKeys)
	for _, k := range keys {
		c.Set(k, benchSetValue) // 填满稳态：90k 条目（costSum=90k < 预算 100k）
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.StopTimer() // 批次化计时：StartTimer 仅出现在 StopTimer 之后（审计 §2.1）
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

// BenchmarkGetOrLoadHit 度量 GetOrLoad 命中直返路径（缺口 #7）：Get 命中时
// GetOrLoad 在 keyString 转换与 singleflight.Do 之前直接返回（loader.go
// 命中短路）。Loader 带原子计数器：结束后必须为 0——「不经 singleflight」
// 的直接证明（强于 ns 推断）；Stats().LoadSuccesses 同步佐证。
// 口径：单操作延迟；benchSink 每 op 原子累加防 DCE（~1.4-2ns floor，
// 审计 §2.6——与 GetOrLoadMiss 家族同口径，二者差值即冷/热路径全差：
// keyString + Do(new(call) 分配) + loader + Set 写回）。预期 0 allocs/op
// （命中路径与 Get 同构，NFR-6 纪律）。门禁归属：覆盖类（NFR-7 归 Do 侧
// 的 GetOrLoadMiss 家族）。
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
// 路径（缺口 #9：dup-waiter——wg.Wait/chans 广播侧此前完全未测；docs/10 §6
// 「高并发回源」的观测载体）。RunParallel 各 goroutine 争抢同一个键：每次
// 迭代先 Delete（制造 miss 窗口）再 GetOrLoad——并发调用方落入三种路径：
// Do owner（loader + Set 写回，~2 allocs）、dup waiter（wg.Wait 等待共享
// 结果，零回源零分配）、直接命中（下次 Delete 前的窗口）。
// Loader 带最小非零工作（键字节累加 ×4 轮，轮数×长度由运行时键派生、不可
// 常量折叠，~50-100ns）：纯空 loader 会使 Do 在飞窗口过窄、waiter 无从
// 堆积（即「空转」陷阱）；该工作成本如实归入 owner 路径。
// 口径：聚合吞吐（RunParallel 墙钟/总 op 数），ns/op 为三路径混合均值；
// 去重效果以 loaderCalls/ops 比值佐证（≪1 = waiter 路径真实发生）；
// allocs/op 为混合口径（≈2×loaderCalls/ops；owner 孤立口径归
// GetOrLoadMiss，命中口径归 GetOrLoadHit）。门禁归属：覆盖类 + H4 观测。
func BenchmarkGetOrLoadConcurrentSameKey(b *testing.B) {
	logBenchEnv(b)
	key := benchKey(0) // 全部 goroutine 争抢同一键（「同 key 并发」字面口径）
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
		var ops, vlen uint64 // 纪律：循环内局部累积，循环外单次 atomic Add
		for pb.Next() {
			c.Delete(key) // 打开 miss 窗口：并发 GetOrLoad 汇入 singleflight
			v, err := c.GetOrLoad(ctx, key)
			if err != nil {
				b.Error(err) // 非主 goroutine 不用 Fatal（Goexit 会吞掉基准收尾）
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

// TTLLazyExpiry 构造常量：假时钟（c.now 注入）不可用于基准——b.N 计时
// 框架依赖真实墙钟，冻结 c.now 会使「now ≥ expireAt」永假、惰性路径不可达，
// 拨快 c.now 又使测量窗与条目寿命脱钩。故采用真实短 TTL（10ms）+ 批次写入
// 节奏错位：整批写入 → 真实 sleep 越过 expireAt → 整批 Get 计时（惰性过期
// 逐个触发）→ 停表回填下一批。批次 4096 把 sleep 开销与 Stop/Start 边界
// 摊薄到 <4µs/op。
const (
	ttlLazyBatch  = 4096
	ttlLazyTTL    = 10 * time.Millisecond
	ttlLazySettle = ttlLazyTTL + 4*time.Millisecond // 写段自身 ~1-2ms，裕量覆盖首键写入时刻差
)

// BenchmarkTTLLazyExpiry 隔离惰性过期路径（缺口 #10 过期侧）：shard.get 的
// GE 分支——now ≥ expireAt → accountRemoval（removeAt + totalCost 扣减 +
// Expired 通知判定 + Evictions 计数）→ 按 Misses 计数返回 (零值,false)。
// 此前所有基准 TTL=0，惰性过期/sampleTTL/compactTTLSlot 均无覆盖（审计 §1
// #10）。构造口径见上方常量注释（真实短 TTL + 写入节奏错位，假时钟在基准
// 中不可用的原因已声明）。
// 已知污染（声明）：① janitor 以 100ms tick 抽样，可能在写+sleep 窗口
// （~15ms/batch，命中率 ~15%）先扫走过期条目——该部分 Get 退化为普通
// map miss 而非惰性路径；纯度 purity = lazy/gets 随测量输出（sleep 窗口
// 的 evictions 增量全部归 janitor：窗口内无 Get），预期 >0.85；测量窗仅
// ~0.5ms/batch，janitor 混入 <1%，lazy 计数略高估。② 每 op 摊入批次化
// Stop/Start 边界 <0.2ns。③ 惰性删除不清理 ttlIdx（CR-4：陈旧槽由 janitor
// 压实）——长跑下 ttlIdx 呈阈值锯齿（P1-A 上界 16384/shard），其压实成本
// 偶发混入 janitor tick 所在分片的 Get，属生产真实形态。
// 口径：单操作延迟（主体为惰性过期，混入少量普通 miss）；门禁归属：
// 覆盖类；预期 0 allocs/op（惰性路径全程锁内指针/原子操作）。
// 拆卸（defer Close）在最终 StopTimer 之后（陷阱 #40）。
func BenchmarkTTLLazyExpiry(b *testing.B) {
	logBenchEnv(b)
	c := New[string, string](Options[string, string]{Shards: 16})
	defer c.Close()
	keys := buildBenchKeys(ttlLazyBatch)
	var lazyTotal, janitorTotal, prevEvict int64
	b.ReportAllocs()
	b.ResetTimer()
	b.StopTimer() // 批次化计时：StartTimer 仅出现在 StopTimer 之后（审计 §2.1）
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
		lazyTotal += post - pre // 测量窗内 evictions ≈ 惰性过期路径（janitor 混入 <1%，见注释）
		prevEvict = post
	}
	ttlSlots := 0
	for _, s := range c.shards {
		ttlSlots += len(s.ttlIdx) // P1-A 有界性观测：阈值压实 + janitor 惰性压实共同约束
	}
	gets := int64(b.N)
	b.Logf("gets=%d lazyExpiries=%d janitorPreSwept=%d purity=%.3f (lazy/gets; expect >0.85) ttlIdxTotal=%d (P1-A bound %d/shard)",
		gets, lazyTotal, janitorTotal, float64(lazyTotal)/float64(max(gets, 1)), ttlSlots, ttlIdxCompactThreshold)
}

// BenchmarkLargeValue 度量大 value 的锁内拷贝成本（缺口 #12——此前全部
// 基准 value ≤48B 字符串）。V 用定长数组（非切片指针）：Get 命中路径在
// 分片锁内做两次全量值拷贝（map 读把 entry 整体拷入局部变量 + return 拷出
// 到调用方栈槽），[64]byte 与 [4096]byte 两档对照，ns 差值即锁内拷贝成本
// 随 V 尺寸的缩放率——docs/06 §6「≥3 指针字段/大值用 Cache[K,*V]」指南的
// 量化证据。键数两档同为 1 万（唯一变量 = V 尺寸；4KB 档 map 足迹 ~42MB，
// setup 位于计时窗外）。
// 口径：单操作延迟；sink 为末字节值局部累积 + 循环外单次 Add（防 DCE，无
// 每 op 原子）；预期 0 allocs/op（数组经栈拷贝返回，无堆分配——注意
// B/op=0 断言级读数需 ≥1000x 分辨率）。门禁归属：覆盖类。
func BenchmarkLargeValue(b *testing.B) {
	b.Run("64B", func(b *testing.B) { runLargeValueBench[[64]byte](b) })
	b.Run("4KB", func(b *testing.B) { runLargeValueBench[[4096]byte](b) })
}

// runLargeValueBench 是 LargeValue 的共用驱动：V 限定为两档字节数组的联合
// （泛型索引要求类型集全部成员支持同元素类型下标操作，[64]byte/[4096]byte
// 均满足）。
func runLargeValueBench[V [64]byte | [4096]byte](b *testing.B) {
	logBenchEnv(b)
	const numKeys = 10_000
	c := New[string, V](Options[string, V]{Shards: 16})
	defer c.Close()
	keys := buildBenchKeys(numKeys)
	var v V
	v[0] = 0xAB // 非零标记：sink 累加源，证明返回值被真实读取（防拷贝消除）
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

// BenchmarkMemLimitPressure 度量 memPressureEvict 一次完整加速回收 pass 的
// 成本（缺口 #15：opt-in MemLimitAware 压力路径，docs/07 §6 / CR-6）。
//
// 触发口径说明（宁可模拟触发、不造假数据）：真实触发条件 heapLive/
// GOMEMLIMIT ≥ 0.9 依赖 GC 运行态，无法在基准中确定性构造——用
// debug.SetMemoryLimit 真实压堆会使 runtime「以 CPU 换内存」，频繁 GC 把
// 测量吞噬（测到的是 GC thrash 而非淘汰路径）且跨机器/负载不可复现。故
// 经包内 seam memLimitFn/heapLiveFn（memlimit.go 契约允许的唯一测试 seam）
// 注入确定性触发读数（95% 水位 ≥ 0.9 触发线）：淘汰执行体 100% 生产代码
// （pickBudgetVictim → accountRemoval → totalCost/Evictions 记账），仅两枚
// 指标读数为模拟——ns 数字是真实回收成本，不是假数据。
// seam 契约（memlimit.go:57-63）：替换窗口内不得存在会调用 memPressureEvict
// 的后台 goroutine——先 janitor.shutdown 建立 happens-before 再注入；
// shutdown 超时则 b.Skip（无法安全替换 seam，宁可跳过不出数）。
//
// 形态：MaxCost=100k（每分片预算 6250）、预填 90k（预算的 90%——留出
// 哈希不均与回填裕量，见下）→ 每测量 op = 一次完整 memPressureEvict
// pass：每分片按预算序（probTail→protTail→winTail）回收。P2-1 轮数
// 封顶重基线（ERC Wave 2）：每分片单 pass 至多移除 memLimitEvictCap=128
// 条（每分片缺口 ~625 = 5625−5000 > 128 → 恒恰封顶），全局每 pass
// 16×128 = 2048 次淘汰（90k→~88k；剩余缺口按封顶语义留给后续 pass，
// 本基准由回填段补回，形成每 pass 稳态缺口）。批间 StopTimer 全量回写
// 90k 键（计时外）：恰好补回被逐的 2048（插入）+ ~88k 覆写（delta=0），
// 回填后 costSum=90k < 预算 100k——回填段构造性零淘汰。反例教训（本
// 基准调试期实证，裁决 A 前位置序口径）：若预填到恰满预算（100k），
// 回填插入会把分片顶到预算线，enforceBudget 即时淘汰——位置序逐
// probTail（最低索引键，恰位于升序回填 walk 前方），形成「插入→逐出→
// 前方键缺失→再插入」的自传播级联（实测每回填 ~3.6 万次伪淘汰）；
// 裁决 A 后 victim 经频率比较挑选，全冷回填同样平局拒绝 window 尾
// candidate（近期插入的低索引键），级联风险依旧——预算裕量设计与
// victim 挑选序无关，稳态必须构造性保证零执法。
//
// 口径：单 pass 回收延迟（P2-1 封顶后 ~2048 条淘汰/op = 每 pass 完整
// 产出，非单条口径；单条折算见尾部 perEvict 输出）；门禁归属：覆盖类；
// 预期 0 allocs/op（淘汰路径全程锁内操作）。自检：passEvictions 必须
// ≈ passes×16×128（±10%）——超出即回填级联复活（预算裕量被破坏），
// 数字不可信。拆卸（defer Close）在 seam 恢复之后、最终 StopTimer 之后
// （陷阱 #40）。
func BenchmarkMemLimitPressure(b *testing.B) {
	logBenchEnv(b)
	const prefillKeys = 90_000 // 预算的 90%：回填零淘汰的构造性保证（见函数注释反例）
	c := New[string, string](Options[string, string]{
		MaxCost:       setBenchMaxCost,
		Shards:        16,
		MemLimitAware: true, // 显式 opt-in（决策 3：默认 false 无任何隐式行为）
	})
	defer c.Close()
	// seam 契约前提：先停 janitor（消除后台 maintenance 调用；doneCh 建立
	// happens-before，包级 seam 变量替换才无数据竞争）。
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
	// 期望值镜像生产公式（New 的 budget 与 memPressureEvict 的 target 同款
	// 先减后除/先除后减口径，P1-2 溢出纪律）：
	budget := (int64(setBenchMaxCost)-1)/16 + 1
	target := budget - budget/memPressureTargetDen
	// P2-1 封顶重基线（ERC Wave 2）：每分片缺口 ~625（5625−5000）远超
	// memLimitEvictCap=128 → 每分片单 pass 恒恰封顶淘汰 128 条（哈希不均
	// ±2% 不改变该事实）。旧口径（单 pass 全量回收 90k−80k ≈ 10k）随
	// 封顶语义退役——延迟有界化优先于单次达标，见 memlimit.go 常量注释。
	expectedPerPass := 16 * min(int64(prefillKeys)/16-target, memLimitEvictCap)
	b.ReportAllocs()
	b.ResetTimer()
	b.StopTimer() // 批次化计时：StartTimer 仅出现在 StopTimer 之后（审计 §2.1）
	for i := 0; i < b.N; i++ {
		if i > 0 {
			// 回填段（计时外）：全量 Set——被逐的 2048 键补回（插入），其余
			// 为覆写（delta=0）；回填后 costSum=90k < 预算，构造性零淘汰。
			for _, k := range keys {
				c.Set(k, benchSetValue)
			}
		}
		b.StartTimer()
		c.memPressureEvict() // 一次完整压力回收 pass（16 分片逐个锁内封顶轮淘汰）
		b.StopTimer()
	}
	s := c.Stats()
	passEvictions := s.Evictions - prefillEvictions
	expected := int64(b.N) * expectedPerPass
	if passEvictions < expected*9/10 || passEvictions > expected*11/10 {
		b.Errorf("pass evictions = %d, want ~%d (+-10%%): refill churn broke steady state (see budget-headroom note in benchmark doc)", passEvictions, expected)
	}
	costSum := c.totalCost.Load()
	b.Logf("passes=%d prefillEvictions=%d (want 0) passEvictions=%d avgPerPass=%.0f (want ~%d) costSumAfterLastPass=%d (want ~%d = prefill %d - capped pass %d; residual gap digested by later passes per cap semantics)",
		b.N, prefillEvictions, passEvictions, float64(passEvictions)/float64(max(b.N, 1)),
		expectedPerPass, costSum, int64(prefillKeys)-expectedPerPass, prefillKeys, expectedPerPass)
	b.Logf("perEvict~%.0fns (measured windows only); trigger injected via memlimit seams (limit=%d heap=%d ratio=0.95 >= trigger %.1f); eviction body = 100%% production code",
		float64(b.Elapsed().Nanoseconds())/float64(max(passEvictions, 1)), fakeLimit, fakeHeap, memPressureTrigger)
}

// sketch 隔离微基准常量：键池 1M（生产规模——报告 C2：1M 池对 2MB CMS 的
// 随机访问 cache miss 是生产口径，300k 小池会系统性低估 increment 成本）。
// 方法学约束（dispatch W5）：只使用 newSketch 构造器与 increment/estimate/
// reset 三方法——并行波 W3 正在改 sketch 内部实现，最小化合并编译冲突面；
// 若签名在合并后失配由合并波微调。
const sketchBenchPool = 1_000_000

// buildSketchBenchHashes 预构建确定性 keyHash 池（复用 simKeyHash 口径：
// 8 字节小端 id 的 xxhash64，与生产「一次哈希双用」的 keyHash 分布同构）。
func buildSketchBenchHashes(n int) []uint64 {
	hs := make([]uint64, n)
	for i := range hs {
		hs[i] = simKeyHash(uint64(i))
	}
	return hs
}

// BenchmarkSketchIncrement 隔离 sketch.increment（缺口 #16；报告 C2「读路径
// ~16.5ns/Get、写路径 ~63ns/Set 喂频成本」的单点量化）。setup 先把 1M 键池
// 全量预触一遍（doorkeeper 置位）：计时段主体为「再见」路径（纯 4 行 CAS
// 计数）——生产中门神命中是主导形态；首见路径（仅置位图位）成本更低，
// 不单独设档。P1-1 后 increment 不再记账、不触发老化：记账合并入
// bpWrapper flush（accountAdded，64 个一批），触发点移交 janitor tick 的
// maybeAge（锁内阈值检查与归零，sweep 锁外执行）。本基准直调 increment、
// 无 flush/janitor，计时段因此不含老化摊销、doorkeeper 全程保持置位；
// 全表 sweep 本体成本由 BenchmarkSketchReset 单独量化。
// 口径：单操作延迟（纯数据面，不含老化摊销）；0 allocs/op（全原子原地读改写）；
// 门禁归属：覆盖类 + C2 决策证据（b1/b2/b3 方案的基线）。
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

// BenchmarkSketchEstimate 隔离 sketch.estimate（缺口 #16；准入 1v1 的比较
// 成本单点量化——裁决 A（W8a，2026-11-30）后 estimate 消费点有二且均在生产
// 写路径真实可达：预算形态（MaxCost>0）经 enforceBudget → budgetVictim 的
// 频率比较，容量形态（MaxCost=0/下限带）经 maintain 的 1v1；修复前预算
// 形态的 maintain 1v1 结构性不可达，本基准的成本归属即失真）。setup 对每键
// increment 两次（首见置 doorkeeper + 再见入 CMS 计数；P1-1 后 increment
// 不记账，added 仅经 bpWrapper flush 的 accountAdded 累计——本基准直调
// increment、无 flush/janitor，added 恒 0，全程不触发老化、doorkeeper
// 保持置位）：计时段每 op 走完整的「doorkeeper 命中 → 4 行原子 Load 取
// min」路径而非纯零短路（未预触的 estimate 只测到位图拒绝，口径失真）。
// 计时段纯 estimate 读、无任何记账来源，路径形态全程稳定。
// 口径：单操作延迟；0 allocs/op（纯原子读）；sink 局部累积 + 循环外单次
// Add（防 DCE）；门禁归属：覆盖类 + 裁决 A 后 estimate 分支的成本证据。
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

// BenchmarkSketchReset 隔离 sketch.reset（缺口 #16「sweep ~1ms 持锁
// 尖峰」的直接量化，引文与报告 C2「每 2.62M increment 一次全表老化，
// 全程持 agingMu——所有在 flush 的分片喂频等待，尾延迟尖峰候选」均为
// P1-1/C-2 前口径。现实现实：added 经 bpWrapper flush 合并记账达
// sampleSize≈2.62M 后由 janitor tick 的 maybeAge 触发，锁内仅 ns 级
// 记账、sweep 锁外执行——本基准量化的即锁外 sweep 本体（reset/
// maybeAge 共用）。
// 每 op = 一次完整全表老化：262,144 个 CMS 词逐个 CAS 减半 + 16,384 个
// doorkeeper 词原子清零。setup 预填 128k 次 increment（64k 键 ×2，不触发
// 老化）：CAS 在非零词上执行与生产老化时点同构（零词 CAS 立即成功，成本
// 相同，预填只为形态真实）。
// 口径：单次全表老化延迟（~ms 量级，非单条口径）；0 allocs/op；本基准为
// 顺序单线程，只测 sweep 本体时长——锁外 sweep 与数据面 increment 的
// CAS 争用须结合 ConcurrentMixed/P99 profile 量化（本基准提供尖峰幅度，
// 争用面归并行套件）。
// 门禁归属：覆盖类 + C2 b1/b2/b3 决策证据（尖峰幅度 × 频率 = 尾延迟贡献）。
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
// ERC W6 覆盖矩阵缺口补齐（2026-12-01）#17/#18：容量形态 1v1 准入与 TTL
// 池全量压实两条生产 seam 在既有基准中均不可达——
//   - 写路径家族全部 MaxCost=100k（预算形态）：enforceBudget 每次 set 后
//     钳制 total<=budget，maintain 容量 1v1 的前置条件（mainLen>=mainCap
//     且 winLen>winCap，即 total >= mainCap+winCap+1 ≈ 1.01C+1 > budget）
//     结构性不可达（W7 证明，evict.go budgetVictim 注释）；
//   - TTL 家族（GetHitTTL/SetOverwrite/TTLLazyExpiry）的 ttlIdx 规模或
//     恒低于触发线、或压实由 janitor 100ms tick 偶发驱动，频度不可控。
// 两基准分别把两 seam 拉到真实稳态，并以计时外自检钉住可达性（防静默
// 退化成死代码——自检失败即 FAIL，不静默跳过）。
// ---------------------------------------------------------------------------

// SetCapacityChurn 常量：Options{Shards:16} 不设 MaxCost（容量形态）→
// New 装配 budget=0（set 尾部预算执法短路，shard.go `if s.budget > 0`）
// + 每分片淘汰容量 deriveCapacity(0)/16 = 1<<20/16 = 65536（newEvictLists
// 派生段容量 win 655 / prob 13100 / prot 52400：65536/100=655 整除后
// ×1/×20/×80，段容量和 66155、main 容量 65500）。键池 150 万 =
// 93750 写入/分片 > 66155 → 预填期即越过段容量和。
const (
	// capChurnPool 键池：池/全局容量 ≈ 1.42×（150 万/105.8 万），回绕键
	// 在重设前早已被逐出——计时窗内每次 Set 都是真实插入而非覆写（与
	// BenchmarkSet 的 3× 池同理，归因干净）。
	capChurnPool = 1_500_000
	// capChurnBatch 计时批次：纯 churn 无恢复段（批次纪律与
	// BenchmarkDelete 对齐），Stop/Start 边界 ~1µs 摊薄 <0.2ns/op。
	capChurnBatch = 4096
)

// BenchmarkSetCapacityChurn 度量容量形态（MaxCost=0 默认容量）下
// maintain 的 W-TinyLFU 1v1 频率准入稳态成本（缺口 #17）。
//
// 双 seam 分工（evict.go maintain/budgetVictim 注释、裁决 A 2026-11-30）：
// 容量形态（MaxCost=0 默认容量/小预算下限带）的频率准入归 maintain 的
// 1v1 分支；预算形态（MaxCost>0）下 enforceBudget 每 set 后钳制
// total<=budget，1v1 前置条件结构性不可达（W7 证明），频率准入由
// budgetVictim（执法循环）承担。既有 BenchmarkSet 家族全为预算形态
// （MaxCost=100k）→ 容量 1v1 分支零覆盖，本基准补齐该 seam。
//
// 触发条件数字推导（Shards=16、MaxCost=0）：每分片容量 65536 →
// 1v1 需每分片条目 ≥ mainCap+winCap+1 = 65500+655+1 = 66156（main 满
// 且 window 溢出）；键池 150 万（93750/分片）预填后每分片恰收敛在
// ~66156 条（1v1 一进一出，净零增长），此后每次 Set 必走「插入 →
// window 溢出 → 1v1（emit 一条）」。全冷键稳态下 candidate/victim
// 频率平局（estimate 1==1）→ 平局拒绝 candidate 并 emit（evict.go
// 平局语义），频率比较真实执行。
//
// 自检（计时外两道）：① 预填后 Evictions > 0——1v1 准入形态已建立的
// 构造性证明（150 万写入 − 105.8 万容量 ≈ 44 万次淘汰）；② 计时窗淘汰
// 增量 > 0——稳态持续发生（b.N=1 校准轮亦成立：稳态每次 Set 必 emit
// 一条）。janitor 不停（无 TTL → sampleTTL 空转，与 BenchmarkSet 同
// 形态）。拆卸（defer Close）位于最终 StopTimer 之后（陷阱 #40 纪律）。
// 口径：单 Set 操作延迟（含容量 1v1 准入全成本）；门禁归属：覆盖类；
// 预期 0 allocs/op（与 BenchmarkSet 同构的稳态零分配路径）。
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
	b.StopTimer() // 批次化计时：StartTimer 仅出现在 StopTimer 之后（审计 §2.1）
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
	// ttlCompactEntryTTL 预填与 churn 条目的 TTL：1h ≫ 基准窗口（≤10s）
	// → 惰性过期与抽样过期路径恒不可达，压实纯靠长度水位触发，不依赖
	// 时间流逝（假时钟不可用于基准的原因见 BenchmarkTTLLazyExpiry 注释）。
	ttlCompactEntryTTL = time.Hour

	// ttlCompactPrefill 预填 TTL 条目数：30 万/16 分片 = 18750/分片，
	// 越过初始触发线 16384（ttlIdxCompactThreshold）→ 首次维护 pass 即
	// 全量压实；同时 18750 < 每分片容量 65536 → 容量路径零淘汰。
	ttlCompactPrefill = 300_000

	// ttlCompactStale 计时外 Delete 条数（预填前一半）：live 降至
	// 9375/分片、len 仍 18750（del 不维护 ttlIdx——CR-4 契约，stale 槽
	// 正是压实的目标负载）。压实后 live 9375 → 摊销水位 18750 =
	// 触发线，稳态压实间隔 ≈ 9375 净新增槽/分片。
	ttlCompactStale = ttlCompactPrefill / 2

	// ttlCompactChurnKeys 定向 churn 键池（2 的幂：位掩码回绕零除法）。
	// churn pair 每次 SetWithTTL append 一个新槽、Delete 不回收（CR-4），
	// len 单调增长；16 分片均摊下越线需 ~16×间隔 pairs（~15 万 pair ≈
	// 100ms+ 窗口，“反复压实”不可达），故键定向路由到分片 0（扫描
	// xxhash64 低位 & 15 == 0）使槽位增速 ×16 → 每 ~1 万 pair 压实一次
	// （其余 15 分片 len 恒 9375 < 18750 永不再压实——压实成本聚焦单
	// 分片，不被 16× 稀释）。
	ttlCompactChurnKeys = 1 << 14

	// ttlCompactScanBase 定向键扫描起点：预填键占 [0, 30 万)，扫描自
	// 100 万起保证零重叠（churn 全程为真实新键插入，非覆写——覆写会
	// 走 ttlTracked 复用路径不增长 len，破坏水位驱动）。
	ttlCompactScanBase = 1_000_000

	// ttlCompactWarmupPairs/WarmupRounds 预热驱动（计时外）：每轮净新增
	// ~1.2 万槽（压实间隔 ~1 万 + 抽样回收损耗裕量）越过水位 → 计时外
	// 累计 ≥3 次反复压实（自检不受 b.N 校准轮影响——首轮 b.N=1 时窗内
	// 压实次数可能为 0，结构性证据必须在计时外钉住）。
	ttlCompactWarmupPairs  = 12_000
	ttlCompactWarmupRounds = 3

	// ttlCompactBatch 计时批次的 churn pair 数：每批 = pairs + 一次
	// c.sampleExpired() 维护 pass（sampleTTL 的生产入口——janitor 已停，
	// 由基准按批确定性驱动，模拟 tick 语义但无 100ms 抖动）。
	ttlCompactBatch = 1024

	// ttlCompactDetectDrop 压实判定的 len 回落阈值：单 pass 抽样回收
	// 上限 16 分片×5 轮×20 槽 = 1600；全量压实回落 ≥ 9375（目标分片
	// 水位 18750 → live 9375）。4096 居中分离两级（~2.6× 高于抽样、
	// ~2.3× 低于压实）。
	ttlCompactDetectDrop = 4096
)

// ttlIdxTotal 返回全部分片 ttlIdx 槽位总数（白盒观测）。仅用于
// BenchmarkTTLDigestCompact：janitor 已停且单 goroutine 驱动——分片
// 字段无并发写者，无锁读安全（无此前提则构成数据竞争，见基准注释）。
func ttlIdxTotal(c *Cache[string, string]) int {
	total := 0
	for _, s := range c.shards {
		total += len(s.ttlIdx)
	}
	return total
}

// ttlWatermarkTotal 返回全部分片 ttlCompactWatermark 之和：压实痕迹的
// 白盒观测——水位仅在 compactTTLIdx 尾部写入，> 0 即压实曾真实执行。
func ttlWatermarkTotal(c *Cache[string, string]) int {
	total := 0
	for _, s := range c.shards {
		total += s.lists.ttlCompactWatermark
	}
	return total
}

// buildShard0ChurnKeys 自键空间偏移 base 起顺序扫描，收集在 16 分片
// 配置下路由到分片 0 的键（xxhash64 低位 & 15 == 0，与生产 pickHashFn
// 的 string 分支同源哈希同款路由）。确定性扫描（无随机源）。收集速率
// 1/16：16384 个定向键约需扫描 26 万个源键（~30ms，计时外一次性）。
func buildShard0ChurnKeys(want, base int) []string {
	keys := make([]string, 0, want)
	for i := base; len(keys) < want; i++ {
		if k := benchKey(i); xxhash.Sum64String(k)&15 == 0 {
			keys = append(keys, k)
		}
	}
	return keys
}

// BenchmarkTTLDigestCompact 度量 TTL 抽样池全量压实（compactTTLIdx）在
// churn 稳态下反复发生的成本（缺口 #18）。触发线（ttl.go sampleTTL
// 入口）：len(ttlIdx) > max(16384, 2×上次压实 live 数)——R2-P1-A 摊销
// 水位语义，两次压实之间至少新增 L 个槽位（压实成本摊销至 O(1)/append，
// 本基准度量的即该摊销维护成本）。
//
// 构造（三段，全计时外）：① 预填 30 万 SetWithTTL(1h) → 每分片 18750
// live > 16384 初始触发线；② Delete 前 15 万 → live 9375/分片、len 仍
// 18750（del 不维护 ttlIdx——stale 槽正是压实负载）；③ 首调
// c.sampleExpired() → 16 分片全部越线 → 全量压实 → len=9375、水位
// 18750/分片。
//
// 计时窗（批次化）：每批 = 1024 个「SetWithTTL+Delete」churn pair +
// 一次 c.sampleExpired() 维护 pass（生产入口直调，与
// BenchmarkMemLimitPressure 直调 memPressureEvict 同款口径：执行体
// 100% 生产代码）。churn 键定向路由分片 0（推导见常量注释）。LIFO
// free-list 复用使 churn 槽大多指向同 idx 的重复 live 槽——正是
// compactTTLIdx 去重分支的目标负载（“复活为 live 重复槽”，见其注释
// 探针 A 实证：仅判活过滤对该形态零压实）。
//
// 停 janitor（seam 契约，与 BenchmarkMemLimitPressure 同款）：后台 tick
// 与基准驱动的 pass 并发会（a）分片锁争用污染计时、（b）无锁白盒观测
// len/水位与后台锁内写构成数据竞争、（c）tick 时机不确定破坏压实节拍
// 的确定性。
//
// 自检（计时外三道，b.Fatal）：① 水位总和 > 0——compactTTLIdx 曾执行
// 的直接痕迹；② 计时外预热累计 ≥3 次反复压实——“反复发生”的结构性
// 证据（不依赖 b.N）；③ Evictions == 0——构造性零容量淘汰（300k <
// 容量 105.8 万、TTL 1h 不过期、churn 只对自身 set→delete）。计时窗内
// 压实次数为观测项（b.N 校准小轮可能为 0，正式轮每 ~10 批一次）。
// 拆卸（defer Close）位于最终 StopTimer 之后（陷阱 #40 纪律）。
// 口径：稳态混合——ns/op 含 churn pair 与摊销后的维护 pass，即「TTL
// 池持续增长 + 周期性全量压实」的摊销维护成本；门禁归属：覆盖类；
// 预期 0 allocs/op（set/del/压实全程锁内原地操作，去重位图跨次复用）。
func BenchmarkTTLDigestCompact(b *testing.B) {
	logBenchEnv(b)
	c := New[string, string](Options[string, string]{Shards: 16})
	defer c.Close()
	// 先停 janitor 再操作数据面（seam 契约理由见函数注释）。
	if !c.janitor.shutdown(5 * time.Second) {
		b.Skip("janitor did not stop within 5s; cannot drive deterministic maintenance passes (background ticks would race with lock-free probes)")
	}
	keys := buildBenchKeys(ttlCompactPrefill)
	for i := range ttlCompactPrefill { // ① 预填：每分片 18750 live > 16384 触发线
		c.SetWithTTL(keys[i], benchSetValue, ttlCompactEntryTTL)
	}
	for i := range ttlCompactStale { // ② Delete 前一半：stale 槽 9375/分片（CR-4：del 不回收 ttlIdx 槽）
		c.Delete(keys[i])
	}
	// ③ 首次维护 pass（计时外）：16 分片全部压实 → len=9375、水位
	// 18750/分片（分片 0 的稳态触发线）。
	c.sampleExpired()
	churnKeys := buildShard0ChurnKeys(ttlCompactChurnKeys, ttlCompactScanBase)

	// 预热驱动（计时外）：3 轮「12000 pairs + 维护 pass」，每轮越过
	// 分片 0 水位 18750 压实一次——反复压实的结构性证据（自检 ②）。
	warmupCompacts := 0
	for range ttlCompactWarmupRounds {
		for j := range ttlCompactWarmupPairs {
			k := churnKeys[j&(ttlCompactChurnKeys-1)]
			c.SetWithTTL(k, benchSetValue, ttlCompactEntryTTL)
			c.Delete(k)
		}
		pre := ttlIdxTotal(c)
		c.sampleExpired()
		if pre-ttlIdxTotal(c) > ttlCompactDetectDrop { // 大幅回落 = 全量压实特征（阈值推导见常量注释）
			warmupCompacts++
		}
	}

	if wm := ttlWatermarkTotal(c); wm <= 0 {
		b.Fatal("ttlCompactWatermark total = 0, want > 0 (compactTTLIdx must have run: prefill 18750/shard > 16384 threshold)")
	}
	if warmupCompacts < ttlCompactWarmupRounds {
		b.Fatalf("recurring compactions = %d, want >= %d (watermark-amortized compaction must recur in warmup rounds)", warmupCompacts, ttlCompactWarmupRounds)
	}
	if n := c.Stats().Evictions; n != 0 {
		b.Fatalf("evictions = %d, want 0 (300k live < 1.06M capacity and TTL=1h: no capacity/expiry eviction must occur)", n)
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.StopTimer() // 批次化计时：StartTimer 仅出现在 StopTimer 之后（审计 §2.1）
	windowCompacts := 0
	prevLen := ttlIdxTotal(c)
	for base := 0; base < b.N; base += ttlCompactBatch {
		end := min(base+ttlCompactBatch, b.N)
		b.StartTimer()
		for i := base; i < end; i++ {
			k := churnKeys[i&(ttlCompactChurnKeys-1)]
			c.SetWithTTL(k, benchSetValue, ttlCompactEntryTTL) // append 槽：len 单调涨
			c.Delete(k)                                        // 制造 stale/dup 槽（CR-4：不回收）
		}
		c.sampleExpired() // 维护 pass（生产入口）：越线分片全量压实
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
// R4 审计 §4 覆盖度唯一缺口（#13）：Close 无专属基准。BenchmarkClose
// 补齐「通知积压场景的 Close 尾延迟」——审计口径：Close 涉及 barrierNotify
// 屏障等待 + janitor shutdown（≤5s）+ drainStop 排空（队列 ≤1024 积压时
// consumer 逐条回调），通知积压 + 消费排空组合下的收口成本此前无量化数据。
// ---------------------------------------------------------------------------

// closeBenchEntries 预填/删除条目数 = 2×队列容量：consumer 被首条事件
// 就地阻塞（started 同步确认）后，剩余删除面对恒满的 1024 容量队列——
// 1 条 in-flight + 1024 条入队，溢出部分确定性丢弃，Close 前积压钉死在
// 队列容量（积压量不随调度随机波动，3 轮可比）。
const closeBenchEntries = 2 * notifyQueueCap

// BenchmarkClose 度量通知积压形态下的 Close 收口尾延迟（R4 §4 缺口 #13）。
//
// 构造（每迭代，计时外三段）：
//  1. New（Shards=16 无 MaxCost——零预算/容量淘汰干扰，OnRemoved = 门控
//     回调）：首条事件的回调 close(started) 后阻塞在 <-gate——started
//     通道同步确认 consumer 已就地阻塞，排空时机完全由计时窗内的 gate
//     释放控制（消除「Close 前 consumer 先排掉多少」的调度随机性）；
//  2. 预填 2048 条（buildBenchKeys 预构建键池，循环体零键分配）→
//     Delete keys[0] → <-started → Delete 其余 2047 条：队列 0→1024 恒满，
//     dropped 恰 = 2047−1024 = 1023（计时外精确断言——积压钉在容量的
//     构造性证明，防基准静默退化成空排空）；
//  3. 计时窗：close(gate) 释放 consumer → c.Close()。drainStop 的 done
//     等待覆盖 consumer 对 1025 次投递（1 in-flight + 1024 queued）的
//     逐条回调排空——Close 返回即排空完成（同步语义），全部回调工作
//     必然落在计时窗内。
//
// 口径：ns/op = 完整收口成本（closed CAS + barrierNotify 屏障 + janitor
// 停止 + 1025 次 channel 收发与回调 + done 同步）。allocs 实测 6/op
// （~500B）= janitor.shutdown 与 drainStop 的两个 time.NewTimer（各 3
// 分配：Timer 对象 + 缓冲 chan + 运行时定时器登记，微基准独立复核）——
// 冷路径既有形态，无零分配门禁（对照 Get/Set 热路径零分配硬指标）。
// 自检：① dropped 精确断言（见构造段）；② 泄漏——每迭代 Close 同步
// 收割 janitor 与 consumer 两 goroutine，b.Cleanup 以 NumGoroutine 轮询
// 回落断言零泄漏（waitFor 纪律，禁固定 sleep）。批次化计时：StartTimer
// 仅出现在 StopTimer 之后（审计 §2.1）。门禁归属：覆盖类。
func BenchmarkClose(b *testing.B) {
	logBenchEnv(b)
	// 泄漏自检基线：含垂死残留的保守捕获（高位基线只会放宽 ≤ 断言）。
	base := runtime.NumGoroutine()
	b.Cleanup(func() {
		if !waitFor(func() bool { return runtime.NumGoroutine() <= base }, 2*time.Second) {
			b.Errorf("NumGoroutine = %d after benchmark, want <= %d (per-iteration Close must reap the janitor and consumer goroutines)", runtime.NumGoroutine(), base)
		}
	})
	keys := buildBenchKeys(closeBenchEntries)
	b.ReportAllocs()
	b.ResetTimer()
	b.StopTimer() // 批次化计时：StartTimer 仅出现在 StopTimer 之后（审计 §2.1）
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
		<-started // consumer 已阻塞在首条回调：积压量此后确定性钉死
		for _, k := range keys[1:] {
			c.Delete(k)
		}
		if got := c.Stats().DroppedNotifications; got != closeBenchEntries-1-notifyQueueCap {
			b.Fatalf("dropped = %d, want %d (backlog must pin the queue at capacity: 1 in-flight + %d queued)", got, closeBenchEntries-1-notifyQueueCap, notifyQueueCap)
		}
		b.StartTimer()
		close(gate) // 释放 consumer：drainStop 将等待其排空 1025 次积压投递
		c.Close()   // 同步收口：barrier + janitor shutdown + drain 排空
		b.StopTimer()
	}
}
