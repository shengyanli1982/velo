package cache

import (
	"context"
	"math/bits"
	"runtime"
	"time"

	"github.com/go-logr/logr"
)

// Options 用于配置 Cache。字段零值表示“默认”或“禁用”。Options 由 New
// 校验并冻结；构造之后不存在任何运行时配置开关（docs/06 §2）。
type Options[K comparable, V any] struct {
	// MaxCost 是以 CostFunc 定义的成本单位计的内存预算上限。
	// 0 表示不限制；负值会使 New panic。
	// 极小容量行为（R2-P1-B · 2026-11-30）：容量 C < 100 的小配置下段容量
	// 按余量分配——C∈[4,99] 时 win=1/prob=1/prot=C-2；C∈[1,3] 时三段和为
	// 3（结构下限）；实际持有条目数收敛于 min(写入数, MaxCost)。
	MaxCost int64

	// DefaultTTL 是 Set 应用的存活时间（TTL）。0 表示永不过期。
	DefaultTTL time.Duration

	// Shards 是锁条带化分区的数量，New 会将其归一化为 2 的幂。
	// 0 表示取 >= runtime.NumCPU() 的最小 2 的幂；负值会使 New panic；
	// 超过包内上限（1<<12）会被钳制到该上限（P1-2：防 New 期巨型分片
	// 数组分配把进程 OOM；上限取“钳后代价无害”量级——钳后 New 固定
	// 分配 ~3.3MB、janitor 每 tick 全量遍历 ~0.4ms；钳制与归一化同样
	// 打 Info 日志）。
	Shards int

	// MemLimitAware 开启后，当进程内存逼近 GOMEMLIMIT 时会主动淘汰。
	// 默认值（false）不含任何隐式行为。
	MemLimitAware bool

	// Loader 在 GetOrLoad 未命中时获取值；同一键的并发加载通过
	// singleflight 去重。nil 表示禁用 GetOrLoad。
	Loader func(ctx context.Context, key K) (V, error)

	// CostFunc 报告为 key 存储 value 的成本；nil 表示每条目成本为 1。
	// 它必须足够快（<= 100ns），且不得阻塞或执行 I/O。返回值必须 >= 0；
	// 负值行为未定义（成本记账可转负、预算执法失效——不做运行时钳制，
	// P2-E 契约补充 · 实现期追认 2026-11-30）。CostFunc panic 会被
	// recover：条目以成本 1 存储，并以 Error 级别记录该事件
	// （docs/08 HK-003）。
	CostFunc func(key K, value V) int64

	// OnRemoved 接收异步、尽力而为的移除通知。
	// nil 表示完全禁用通知队列（零开销）。
	OnRemoved func(key K, value V, cause RemovalCause)

	// OnLoadError 在 Loader 失败时同步调用——调用点位于所有锁之外。
	// nil 表示禁用。
	OnLoadError func(key K, err error)

	// Logger 接收内部诊断信息（配置调整、回调 panic）。
	// 零值等价于 logr.Discard()（零开销）。
	Logger logr.Logger
}

// options 是 Cache 持有的、经校验并冻结的 Options 形态。字段与 Options
// 一一对应（首字母小写），遵循契约 CR-1。
type options[K comparable, V any] struct {
	maxCost       int64
	defaultTTL    time.Duration
	shards        int
	memLimitAware bool
	loader        func(ctx context.Context, key K) (V, error)
	costFunc      func(key K, value V) int64
	onRemoved     func(key K, value V, cause RemovalCause)
	onLoadError   func(key K, err error)
	logger        logr.Logger
}

// shardUpperBound 是 Options.Shards 的钳制上限（P1-2 修复 2026-12-01，
// 评估报告 Wave1；同日用户审查裁决收紧：护栏值选择标准必须是“钳完后
// 代价无害化”，原 Wave1 上限仅完成“不崩”未完成“无害”）：Shards 是
// 唯一无上限护栏的数值配置（对照 MaxCost 的 MaxUint32 钳制，evict.go
// deriveCapacity）——1<<30 这类合法输入（正数、2 的幂，连非 2 幂归一
// 化日志都不触发）会使 New 直接 make 2^30 个分片（8GB+ 指针数组）直至
// 进程 OOM。取值依据：锁争用技术饱和点 ≈1024 分片（256 核机器 4 分片/
// 核），护栏取饱和点 ×4 余量 = 4096；钳后代价为 New 固定分配 ~3.3MB +
// janitor 每 100ms tick 全量遍历 4096 分片 ~0.4ms（周期 0.4%），达到
// 无害量级，且对合理配置区间（16-256）约束感为零。包内私有常量，
// 不暴露为配置旋钮（铁律 #6）；恒为 2 的幂，钳制后无需再归一化。
const shardUpperBound = 1 << 12

// normalizeOptions 校验 o 并填充默认值。非法配置属于编程错误，遵循
// regexp.MustCompile 惯例尽早 panic（docs/09 §1）。
func normalizeOptions[K comparable, V any](o Options[K, V]) options[K, V] {
	if o.MaxCost < 0 {
		panic("velo/cache: Options.MaxCost must be >= 0")
	}
	if o.Shards < 0 {
		panic("velo/cache: Options.Shards must be >= 0")
	}
	n := options[K, V]{
		maxCost:       o.MaxCost,
		defaultTTL:    o.DefaultTTL,
		shards:        o.Shards,
		memLimitAware: o.MemLimitAware,
		loader:        o.Loader,
		costFunc:      o.CostFunc,
		onRemoved:     o.OnRemoved,
		onLoadError:   o.OnLoadError,
		logger:        o.Logger,
	}
	if n.logger.GetSink() == nil {
		n.logger = logr.Discard()
	}
	// P1-2 修复（2026-12-01）：Shards 越过包内上限时钳制。先于归一化执行
	// ——上限本身是 2 的幂，钳后无需再归一化（超大非 2 幂值也只打一条
	// 日志）；沿非 2 幂归一化的同款惯例打 Info 日志（Logger 未设置时为
	// Discard，静默钳制）。
	if n.shards > shardUpperBound {
		from := n.shards
		n.shards = shardUpperBound
		n.logger.Info("velo/cache: options adjusted", "field", "shards", "from", from, "to", n.shards)
	}
	// shard 路由使用 h & (shards-1)，因此 shard 数量必须是 2 的幂
	// （docs/05 §2.1：“分片数组，长度 = 2 的幂”）。
	if !isPowerOfTwo(n.shards) {
		from := n.shards
		if from == 0 {
			n.shards = nextPowerOfTwo(runtime.NumCPU())
		} else {
			n.shards = nextPowerOfTwo(from)
		}
		n.logger.Info("velo/cache: options adjusted", "field", "shards", "from", from, "to", n.shards)
	}
	return n
}

func isPowerOfTwo(n int) bool { return n > 0 && n&(n-1) == 0 }

func nextPowerOfTwo(n int) int {
	if n <= 1 {
		return 1
	}
	return 1 << bits.Len(uint(n-1))
}
