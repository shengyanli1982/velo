package cache

import (
	"math"
	"runtime/metrics"
)

// 内部常量（铁律 #6：不进 Options、不对外暴露）。水位依据 docs/07 §6：
// GOMEMLIMIT 是软上限，逼近时 runtime 以 CPU 换内存，可作主动淘汰锚点。
const (
	// memPressureTrigger 是触发水位：heap live / GOMEMLIMIT ≥ 0.9 时
	// 启动每分片加速回收。
	memPressureTrigger = 0.9

	// memPressureTargetDen 以整数运算表达回收目标水位 0.8：每分片回收至
	// costSum ≤ budget - budget/5（即 ceil(0.8×budget)）。先除后减——
	// budget×4 先乘会在 budget > MaxInt64/4 时溢出（P1-2）；同时避免
	// 浮点舍入在不同平台间产生不一致的停止点。
	memPressureTargetDen = 5

	// memLimitEvictCap 是 memPressureEvict 单分片单次 pass 的移除轮数
	// 封顶（P2-1，ERC Wave 2）。cost=1 条目下回收循环次数 = cost 缺口
	// （可达 0.2×分片预算），无封顶则单分片锁持有时长无上界——opt-in
	// MemLimitAware + 大 MaxCost 场景一个 janitor tick 内即可把分片锁
	// 拖到毫秒级，压塌同分片全部 Get/Set 的 P99。封顶语义 = 延迟有界
	// 化优先于单次达标：本 tick 未达标的水位差由后续 tick 继续消化
	// （maintenance 每 tick 驱动本函数，GOMEMLIMIT 压力持续时跨 tick
	// 渐进收敛至 target）。量级依据：锁内单轮（pickBudgetVictim +
	// accountRemoval 的 map 删除、slab 释放与原子记账）为数百 ns，
	// 128 轮 ≈ 数十 µs 的锁持上界，与 janitor 抽样封顶（janitorMaxRounds
	// 5 轮×20 条 = 100 次锁内操作，ttl.go）同量级；不暴露为配置（铁律 #6）。
	memLimitEvictCap = 128
)

// runtime/metrics 指标名。GOMEMLIMIT 自 Go 1.21 起为 /gc/gomemlimit:bytes
// （早期文档中的 /sched/gomemlimit/bytes 已移除）；heap 存活字节取
// /gc/heap/live:bytes（上一次 GC 标记的存活堆）。指标名有效性由
// TestMemLimitMetricNamesResolve 钉住。
const (
	metricGOMemLimit = "/gc/gomemlimit:bytes"
	metricHeapLive   = "/gc/heap/live:bytes"
)

// readGOMemLimit 经 runtime/metrics 读取进程 GOMEMLIMIT（字节）。
// 未设置时 runtime 报告 math.MaxInt64，原样返回；指标不可用（理论上
// 不可达）同样按未设置处理——fail-safe：永不触发回收。
func readGOMemLimit() int64 {
	samples := [1]metrics.Sample{{Name: metricGOMemLimit}}
	metrics.Read(samples[:])
	if samples[0].Value.Kind() != metrics.KindUint64 {
		return math.MaxInt64
	}
	if v := samples[0].Value.Uint64(); v <= math.MaxInt64 {
		return int64(v)
	}
	return math.MaxInt64
}

// readHeapLive 经 runtime/metrics 读取上一次 GC 后的存活堆字节数。
// 指标不可用时返回 0——fail-safe：视为无压力，不触发回收。
func readHeapLive() int64 {
	samples := [1]metrics.Sample{{Name: metricHeapLive}}
	metrics.Read(samples[:])
	if samples[0].Value.Kind() != metrics.KindUint64 {
		return 0
	}
	return int64(samples[0].Value.Uint64())
}

// 读数注入 seam（契约允许的唯一 seam：包级函数变量，不做接口抽象）。
// 测试替换为假读数；生产恒指向上方真实读数。替换窗口内不得存在会调用
// memPressureEvict 的后台 goroutine（测试先停 janitor 建立 happens-before）。
var (
	memLimitFn = readGOMemLimit
	heapLiveFn = readHeapLive
)

// memPressureEvict 是 GOMEMLIMIT 联动的加速回收（CR-6）。显式 opt-in：
// 仅 opts.memLimitAware 时生效，默认关闭、无任何隐式行为（决策 3）；
// 仅由 janitor tick 经 maintenance() 尾部钩子驱动，禁止挂热路径。
//
// heap/GOMEMLIMIT ≥ 0.9 时，对每个分片：分片锁内循环 pickBudgetVictim
// （probation 尾 → protected 尾 → window 尾，docs/07 §6）→ removeAt，
// 直至 costSum ≤ 0.8×分片预算或无 victim 可挑。分片预算以与 New 装配
// 同款的「先减后除」溢出安全公式局部计算（不依赖 T8 的 shard.budget
// 字段；P1-2 溢出纪律）；maxCost==0 表示不限预算，直接 no-op。每条删除
// 同步扣减全局 totalCost
// （与 shard.set/del 的两层成本一致性纪律相同），并投递 Evicted 通知、
// 计入 Evictions（docs/07 §6：压力回收属 Evicted 语义）。
//
// P2-1 轮数封顶（ERC Wave 2）：单分片单次 pass 最多移除 memLimitEvictCap
// 条（常量注释有量级依据）——分片锁持有时长有界优先于单次回收达标。
// 本 tick 封顶未消化完的水位差由后续 tick 继续消化：maintenance 每 tick
// 驱动本函数，GOMEMLIMIT 压力持续存在时跨 tick 渐进收敛至 target
// （延迟有界化语义，对照 janitor 抽样的轮数封顶纪律）。
func (c *Cache[K, V]) memPressureEvict() {
	if !c.opts.memLimitAware || c.opts.maxCost <= 0 {
		return
	}
	limit := memLimitFn()
	heap := heapLiveFn()
	if float64(heap) < memPressureTrigger*float64(limit) {
		return // 未逼近软上限（含 GOMEMLIMIT 未设置 → MaxInt64 的情形）
	}
	shards := int64(len(c.shards))
	// 溢出纪律（P1-2，与 New 的装配公式同款）：先减后除计算
	// ceil(maxCost/shards)——maxCost+shards-1 在 maxCost 接近 MaxInt64
	// 时加法溢出为负，target 随之 ≤ 0，costSum>target 恒真会静默清空
	// 全缓存（MemLimitAware + 极大 MaxCost 是现实用户写法）。
	budget := (c.opts.maxCost-1)/shards + 1
	// 先除后减计算 ceil(0.8×budget)：budget*4 先乘会溢出（P1-2）。
	target := budget - budget/memPressureTargetDen
	for _, s := range c.shards {
		s.mu.Lock()
		// P2-1 封顶：轮数上界使锁持有时长有界（每轮一次移除），未达标
		// 缺口留给后续 tick（见函数注释）。n 计尝试轮数：break 路径
		// （victim 耗尽/反查失败）不消耗封顶额度语义无关——同样立即退出。
		for n := 0; s.costSum > target && n < memLimitEvictCap; n++ {
			idx := s.lists.pickBudgetVictim()
			if idx == nilIdx {
				break // 三段全空：无 victim 可挑
			}
			// 内存压力回收属 Evicted 语义（docs/07 §6）：记账统一经
			// shard.accountRemoval（P2-1 收敛 2026-11-30）——totalCost 扣减、
			// 通知投递（锁内入队合法，非阻塞）与 Evictions 计数均以实际
			// 移除为条件；victim 反查失败（陈旧下标）中止本分片避免空转。
			if _, ok := s.accountRemoval(idx, RemovalCauseEvicted); !ok {
				break
			}
		}
		s.mu.Unlock()
	}
}
