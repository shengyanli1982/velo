package cache

import (
	"math"
	"math/rand/v2"
	"time"
)

// 包内常量，一律不进 Options、不对外暴露。
// 参数依据为 Redis activeExpireCycle 的抽样策略：hz=10 周期 / 每轮 20 key 抽样 / 25% 续抽阈值。
const (
	// janitorInterval 是后台抽样清理的 tick 周期（Redis hz=10 → 100ms）。
	janitorInterval = 100 * time.Millisecond

	// janitorSample 是每分片每轮从 ttlIdx 抽样的下标数
	// （Redis ACTIVE_EXPIRE_CYCLE_LOOKUPS_PER_LOOP=20）。
	janitorSample = 20

	// janitorExpireRatio 是续抽阈值：单轮过期占比 > 25% 说明过期密集，
	// 同一 pass 内继续抽样（Redis 25% 规则）。
	janitorExpireRatio = 0.25

	// janitorMaxRounds 是单分片单次 pass 的轮数封顶：过期极端密集时
	// 也最多清理 5×20×effort 个下标即让出分片锁（防长尾阻塞）。
	janitorMaxRounds = 5

	// janitorPassTimeClamp 是单次抽样 pass 的时间硬钳（janitorInterval 的 25%，
	// 即 25ms，对应 Redis SLOW_TIME_PERC=25）：sampleExpired 在 pass 开始
	// 记起点，sampleTTL 在每轮边界经 c.now 注入点检查，超限立即结束本 pass
	// （剩余分片本 tick 跳过，下 tick 照常）。这是 effort CPU 放大的兜底护栏
	// （effort≤4 + 轮数封顶 5 + 本钳三重护栏）。
	janitorPassTimeClamp = int64(janitorInterval / 4)

	// janitorEffortStep 与 janitorEffortMaxSteps 是 effort 映射常量：
	// effort = 1 + min(3, floor(staleEMA/0.10))，值域 [1,4]。
	// 档位步长 0.10 沿用 Redis ACCEPTABLE_STALE=10% 可容忍 stale 基线——
	// 密度每超一个 10% 档位加一级；Redis effort 1..10 线性放大的思想保留、
	// 档数收敛到 4（单 pass 锁内成本上界由三重护栏保证）。
	// 均为包内常量，不暴露为配置旋钮。
	janitorEffortStep     = 0.10
	janitorEffortMaxSteps = 3

	// staleEMAWeight / avgTTLEMAWeight 是 per-shard EMA 权重，
	// 分别沿用 Redis stat_expired_stale_perc 5% 和 per-DB avg_ttl 2%。
	staleEMAWeight  = 0.05
	avgTTLEMAWeight = 0.02

	// ttlIdxCompactThreshold 是全量压实的初始触发线兼摊销水位下限：
	// len(ttlIdx) 越过触发线时，sampleTTL 在分片锁内执行一次 O(n) 原地过滤
	// （陈旧槽丢弃 + 同 idx 重复槽去重），为 append-only 的抽样池提供硬上界——
	// 稳态收敛到 O(live TTL 条目数)。
	//
	// 实际触发线 = max(本值, 2×上次压实结果的 live 数)（水位见 evictLists.
	// ttlCompactWatermark），即摊销水位替代绝对阈值：当 live TTL 条目数 L
	// 自身 > 阈值时，避免每 tick 锁内 O(L) 全扫。两次压实之间至少新增 L 个
	// 槽位，压实成本摊销至 O(1)/append；池内存硬上界相应放宽为
	// max(本值×4B, 2L×4B) + 单 tick 增量。
	ttlIdxCompactThreshold = 16384
)

// janitor 以单一后台 goroutine 周期性执行维护任务（Redis activeExpireCycle
// 式抽样清理，禁止全量遍历）。生命周期由 Cache 持有：New 启动、Close 经
// shutdown 停止。
//
// 停止信号采用「缓冲 1 的通道发送」而非 close(stopCh)：发送天然幂等
// （缓冲满即丢弃），多次 shutdown 不会触发 close-of-closed-channel panic，
// 且结构体字段与双通道契约（stopCh/doneCh）严格一致。
type janitor struct {
	stopCh chan struct{} // 缓冲 1：shutdown 的停止信号；重复发送无效化
	doneCh chan struct{} // goroutine 退出时关闭：shutdown 的同步等待凭据
}

// newJanitor 启动 janitor goroutine 并立即返回：每 interval 触发一次
// run()；收到停止信号后退出并关闭 doneCh。循环采用「stopCh 优先」的
// 双层 select：即使 ticker 与停止信号同时就绪，也先检查停止——保证
// shutdown 之后绝不再执行任何一次 run()（drain 判定精确性纪律）。
// interval 必须 > 0（time.NewTicker 的既有约束，生产恒为 janitorInterval）。
func newJanitor(interval time.Duration, run func()) *janitor {
	j := &janitor{
		stopCh: make(chan struct{}, 1),
		doneCh: make(chan struct{}),
	}
	go func() {
		defer close(j.doneCh)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			// 停止信号优先：残留 tick 不得再触发 run。
			select {
			case <-j.stopCh:
				return
			default:
			}
			select {
			case <-j.stopCh:
				return
			case <-ticker.C:
				run()
			}
		}
	}()
	return j
}

// shutdown 请求停止并最多等待 timeout，返回 goroutine 是否已退出。
// 幂等：重复调用安全且（goroutine 已退出后）恒返回 true；timeout <= 0
// 表示不做额外等待。返回 false 仅说明超时未确认退出（run 可能仍在执行
// 长任务），停止信号已送达，goroutine 会在 run 返回后自行退出。
func (j *janitor) shutdown(timeout time.Duration) bool {
	// 已退出：快速路径（后续重复调用也由此返回 true）。
	select {
	case <-j.doneCh:
		return true
	default:
	}
	// 送达停止信号；缓冲已满（他人已发过）则跳过——幂等的关键。
	select {
	case j.stopCh <- struct{}{}:
	default:
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-j.doneCh:
		return true
	case <-timer.C:
		return false
	}
}

// maintenance 是 janitor tick 的统一入口。语义 = sketch 采样老化检查 +
// TTL 抽样清理 + GOMEMLIMIT 联动钩子；时间读取一律经 c.now（生产为
// time.Now().UnixNano，测试白盒注入假时钟）。
//
// sweep panic 防护：本函数全程 defer recover，sweep 内任一 panic 不再击穿
// janitor goroutine（goroutine 死亡即 doneCh 关闭：TTL 压实/续抽/内存联动
// 静默停摆且不可观测），而是放弃本轮 tick 的剩余工作、由下一 tick 照常驱动。
// 每次 panic 恰记 1 条 Error 日志，不做熔断计数——此处执行的是库自身代码
// 而非用户回调，库 bug 应持续可见。
//
// 上述"下一 tick 照常驱动"要求 panic 发生在分片锁内时锁不滞留——
// sampleExpired 与 memPressureEvict 的每分片临界区已改为 defer 解锁闭包，
// recover 覆盖的全部路径（无锁段 + 锁内段）均满足本契约。
func (c *Cache[K, V]) maintenance() {
	// sweep panic 不击穿 goroutine（决策与日志口径见函数注释）。
	defer func() {
		if r := recover(); r != nil {
			c.opts.logger.Error(nil, "velo/cache: janitor sweep panic", "error", r)
		}
	}()
	// sketch 采样老化：reset 移交 janitor，每 tick 至多一次。调用点不持
	// 任何分片锁——sketch.agingMu 是叶子锁，持有期间禁止获取分片锁
	// （数据路径在分片锁内经 bpWrapper flush 记账取该锁，反序获取会死锁）。
	c.sketch.maybeAge()
	c.sampleExpired()
	// GOMEMLIMIT 联动：显式 opt-in，默认 false 时短路零调用。
	if c.opts.memLimitAware {
		c.memPressureEvict()
	}
}

// janitorEffort 将分片 staleEMA 映射为抽样力度：
// effort = 1 + min(3, floor(staleEMA/0.10))，值域 [1,4]。确定性函数、
// 无滞回状态——防抖动靠 EMA 本身的平滑与「每分片每 pass 取值一次」的
// 消费节奏（见 sampleTTL）。staleEMA ∈ [0,1]（进度密度 EMA 的凸组合
// 性质保证），int 截断即 floor。每轮样本数 = janitorSample×effort
// （20/40/60/80）；轮数封顶与续抽阈值不变。
func janitorEffort(staleEMA float64) int {
	return 1 + min(janitorEffortMaxSteps, int(staleEMA/janitorEffortStep))
}

// sampleExpired 对全部分片执行一轮抽样清理（Redis activeExpireCycle 式，
// 严禁全量遍历 items）：逐分片加锁 → 从 ttlIdx 随机抽样 → 解锁。
// 过期条目被移除并经 owner 扣减全局 totalCost；陈旧下标（节点已释放 /
// 条目查无 / idx 不符 / expireAt 已归零）以 O(1) swap-remove 压实。
// 分片间无全局锁：单分片持锁时长受 janitorMaxRounds×effort 封顶约束。
//
// 时间硬钳：pass 开始经 c.now 记起点（该读数同时是本 pass 的过期判定基准），
// 任一分片在轮边界报告超钳（c.now()−起点 > janitorPassTimeClamp = 25ms）
// 即立即结束本 pass——剩余分片本 tick 跳过，下 tick 照常。
// 这是 effort CPU 放大的全 pass 兜底护栏。
func (c *Cache[K, V]) sampleExpired() {
	now := c.now()
	for _, s := range c.shards {
		// 每分片临界区包 defer 解锁闭包——sampleTTL 锁内 panic 时
		// maintenance 的 defer recover 会吞掉 panic，但非 defer 解锁
		// 会使 s.mu 永久滞留：下一 tick 对同一分片 Lock 永久阻塞
		// （janitor 卡死且不可观测）、该分片全部数据面操作挂起。
		clamped := func() bool {
			s.mu.Lock()
			defer s.mu.Unlock()
			return s.sampleTTL(now)
		}()
		if clamped {
			return // 硬钳触发：立即结束本 pass（剩余分片本 tick 跳过）
		}
	}
}

// sampleTTL 对单分片执行至多 janitorMaxRounds 轮抽样：每轮自随机起点
// 检视至多 janitorSample×effort 个 ttlIdx 下标（effort 取本分片上一 pass
// 的 staleEMA，每 pass 开始取值一次、pass 内不变——避免轮间抖动）；
// 进度占比（过期清理 + 陈旧压实）> janitorExpireRatio 则同轮继续
// （回收密集加速清理），否则提前收手；ttlIdx 清空即止。过期槽位删除后
// 就地压实（下标已知，O(1)），避免幽灵槽位消耗后续轮次的抽样预算。
// 入口处另有摊销水位触发的全量压实（见 compactTTLIdx）：sampleTTL 每 tick
// 每分片恰被调用一次，天然满足"每 tick 每分片至多触发一次"。
//
// now 是本 pass 的起点时刻（sampleExpired 统一经 c.now 取一次）：既是
// 过期判定基准，也是时间硬钳的起点。
//   - 时间硬钳：每轮结束经 s.owner.now()（与 c.now 同一注入点）检查耗时
//     > janitorPassTimeClamp(25ms) → 返回 clamped=true，调用方立即结束本 pass；
//     硬钳检查先于续抽收手判定——「每轮结束检查」对每个完成的轮次都成立。
//     假时钟不推进时硬钳不触发，属测试形态而非缺陷。
//   - EMA 更新（分片锁内、零分配）：avgTTLEMA 对每个 live 样本按 2% 权重
//     累积（pass 内以局部 float64 演进、pass 结束一次写回原子字段——免去
//     逐样本 int64 截断偏差；本 pass 无 live 样本不写回）；staleEMA 在
//     pass 结束（轮数封顶 / 进度收手 / 硬钳中止三种出口一致）以全 pass
//     汇总密度 p=(Σexpired+Σstale)/Σsampled 按 5% 权重更新一次；
//     Σsampled==0（空池未抽样）不更新——无观测即无证据。
//     两者与 Stats 的 StaleRatio/AvgTTL 是同一份状态（单一数据源）。
//
// 调用方必须已持有 s.mu。
func (s *shard[K, V]) sampleTTL(now int64) (clamped bool) {
	// 抽样池越过触发线即全量压实，为 append-only 的 ttlIdx 提供硬上界。
	// 触发线取 max(阈值, 2×上次压实结果的 live 数)：live L > 阈值时
	// 压实频率与增长率成比例（不再每 tick 锁内 O(L) 全扫）；首次压实前
	// 水位为零值 → 触发线 = 阈值，L < 阈值场景行为一致。
	if len(s.ttlIdx) > max(ttlIdxCompactThreshold, s.lists.ttlCompactWatermark) {
		s.compactTTLIdx()
	}
	// effort 每分片每 pass 取值一次，pass 内不变。
	effort := janitorEffort(math.Float64frombits(s.staleEMA.Load()))
	totalSampled, totalProgress := 0, 0 // 全 pass 汇总（staleEMA 更新的分子/分母）
	liveSamples := 0                    // 本 pass 的 live 样本数（0 → avgTTLEMA 不写回）
	avg := float64(s.avgTTLEMA.Load())  // pass 内局部演进，结束时一次写回
	for round := 0; round < janitorMaxRounds && len(s.ttlIdx) > 0; round++ {
		sample := janitorSample * effort
		if n := len(s.ttlIdx); n < sample {
			sample = n
		}
		start := rand.IntN(len(s.ttlIdx))
		expired, stale, examined := 0, 0, 0
		for i := range sample {
			if len(s.ttlIdx) == 0 {
				break // 本轮压实/清理已清空，提前结束
			}
			examined++
			pos := (start + i) % len(s.ttlIdx)
			idx := s.ttlIdx[pos]
			e, live := s.ttlEntryAt(idx)
			switch {
			case !live:
				s.clearTTLSlotMark(idx) // 槽位离池，同步清"在池"标记（仅活节点需清）
				s.compactTTLSlot(pos)   // 陈旧下标：swap-remove 压实
				stale++
			case now >= e.expireAt:
				// janitor 抽样过期：记账统一经 accountRemoval——removeAt
				// 成功才扣减全局 totalCost、投递 Expired 通知（锁内入队
				// 合法，非阻塞）并计入 Evictions，与 get 惰性过期路径完全对称。
				s.accountRemoval(idx, RemovalCauseExpired)
				s.compactTTLSlot(pos) // 删除后的槽位即时转陈旧，就地压实
				expired++
			default:
				// live 样本按 2% 权重逐样本更新 avgTTLEMA（剩余 TTL =
				// expireAt−now，未过期分支恒 > 0）。局部 float64 累积，
				// pass 结束写回原子字段。
				avg += avgTTLEMAWeight * (float64(e.expireAt-now) - avg)
				liveSamples++
			}
			// 未过期：跳过，留在 ttlIdx 供后续轮次抽样。
		}
		totalSampled += examined
		totalProgress += expired + stale
		// 时间硬钳（轮边界检查）：先于续抽收手判定——超时即整个 pass
		// 结束（不只本分片收手），CPU 预算优先。
		if s.owner.now()-now > janitorPassTimeClamp {
			clamped = true
			break
		}
		// 续抽进度计入 stale 压实——stale 压实与 expired 清理同样在缩小
		// 抽样池，合并为"进度"；≤25% 才收手（Redis 25% 规则的推广，
		// stale 回收上限 5轮×20×effort/pass，阈值与轮数封顶本身不变）。
		if float64(expired+stale)/float64(sample) <= janitorExpireRatio {
			break // 回收进度不足：本分片本次 pass 结束
		}
	}
	// pass 结束（轮数封顶 / 进度收手 / 硬钳中止三种出口一致）：EMA 更新，
	// 仍在本分片锁内（写侧锁内、读侧原子——Stats 禁止拿分片锁）。
	// 零样本 pass（空池）不更新 staleEMA：无观测即无证据。
	if totalSampled > 0 {
		p := float64(totalProgress) / float64(totalSampled)
		ema := math.Float64frombits(s.staleEMA.Load())
		ema += staleEMAWeight * (p - ema)
		s.staleEMA.Store(math.Float64bits(ema))
	}
	if liveSamples > 0 {
		s.avgTTLEMA.Store(int64(avg))
	}
	return clamped
}

// compactTTLIdx 执行水位触发的全量压实：O(n) 原地过滤 ttlIdx——丢弃
// 陈旧槽位（ttlEntryAt 判活失败），并对同 idx 重复槽位去重（保留首个）。
// 去重是收敛的必要条件：evict.go 的 LIFO free-list 节点复用使陈旧槽位被
// 新 TTL 条目"复活"为 live 重复槽（同 idx 双槽，ttlEntryAt 以 e.idx==idx
// 判活），仅凭判活过滤对复用主导负载零压实。live 槽位（含已过期未清理的
// 条目——过期移除连同记账归抽样轮次）一律保留。去重位图 scratch 为
// per-shard 惰性分配、只增不减、跨次复用（冷路径一次性分配，稳态零分配）；
// 过滤以 kept := ttlIdx[:0] 的写指针原地进行（写位恒 ≤ 读位，安全）。
// 尾部更新摊销水位（见 sampleTTL 触发条件）。
//
// 调用方必须已持有 s.mu。
func (s *shard[K, V]) compactTTLIdx() {
	words := len(s.lists.slab)/64 + 1
	if cap(s.ttlSweep) < words {
		s.ttlSweep = make([]uint64, words) // 惰性分配/扩容；清零由 make 保证
	} else {
		s.ttlSweep = s.ttlSweep[:words]
		clear(s.ttlSweep) // 跨次复用：清掉上一轮的置位
	}
	seen := s.ttlSweep
	kept := s.ttlIdx[:0]
	for _, idx := range s.ttlIdx {
		if _, live := s.ttlEntryAt(idx); !live {
			s.clearTTLSlotMark(idx) // 槽位离池，同步清"在池"标记（仅活节点需清）
			continue                // 陈旧槽位：节点已释放/条目已删/槽位已复用/expireAt 归零
		}
		w, bit := idx/64, uint64(1)<<(idx%64)
		if seen[w]&bit != 0 {
			continue // 同 idx 重复槽位：只保留首个（LIFO 复活产物）
		}
		seen[w] |= bit
		kept = append(kept, idx)
	}
	s.ttlIdx = kept
	// 记录摊销水位 = 2×本次压实后的 live 数——下次触发要求 len 越过
	// max(阈值, 水位)，即两次压实之间至少新增 L 个槽位（压实成本摊销至
	// O(1)/append）；L < 阈值/2 时水位低于下限，触发线由 max 钳回阈值
	// （小池行为与绝对阈值一致）。
	s.lists.ttlCompactWatermark = 2 * len(s.ttlIdx)
}

// ttlEntryAt 返回 ttlIdx 下标对应的存活条目；live=false 判定为陈旧下标：
//   - nilIdx / 越界（历史脏数据防御性判定，与 removeAt 同口径）；
//   - 节点带死亡标记 segment >= segFree（segFree=已脱链/alloc 中性态，
//     segReleased=已被 removeAt/del 释放、身份已清零——释放终态一并排除）；
//   - items 反查无此 keyHash（条目已删）或 entry.idx 不符（槽位已复用）；
//   - 条目 expireAt 已归零（TTL 条目被无 TTL 的 Set 覆写，下标失去意义）。
//
// 调用方必须已持有 s.mu。
func (s *shard[K, V]) ttlEntryAt(idx uint32) (e entry[K, V], live bool) {
	if idx == nilIdx || idx >= uint32(len(s.lists.slab)) {
		return e, false
	}
	n := &s.lists.slab[idx]
	if n.segment >= segFree {
		return e, false // 死亡标记：已脱链（segFree，含 alloc 中性态）或已释放（segReleased）
	}
	e, ok := s.items[n.keyHash]
	if !ok || e.idx != idx || e.expireAt == 0 {
		return e, false
	}
	return e, true
}

// clearTTLSlotMark 在 ttlIdx 槽位被移除（抽样 swap-remove 或全量压实丢弃）
// 时同步清除节点的"在池"标记（标记写入点见 shard.set）。仅当节点仍存活
// 且仍为其主条目时需要清位——判活的其余条件均已通过时，陈旧原因必然是
// expireAt 已归零（无 TTL 覆写）；死亡节点的位已由 release 清除（free-list
// 复用时 alloc 兜底复位）。漏清会使条目此后切回 TTL 时被误判"仍在池"而
// 跳过 append，永久失去 TTL 跟踪（过期条目只剩 Get 惰性删除一条回收路径）。
//
// 调用方必须已持有 s.mu。
func (s *shard[K, V]) clearTTLSlotMark(idx uint32) {
	if idx == nilIdx || idx >= uint32(len(s.lists.slab)) {
		return
	}
	n := &s.lists.slab[idx]
	if n.segment >= segFree {
		return // 死亡节点：位已由 release 清除，槽位离池无状态需要维护
	}
	if e, ok := s.items[n.keyHash]; ok && e.idx == idx {
		n.ttlQueued = false // 活节点的判活失败仅可能因 expireAt==0：失去槽位所有权
	}
}

// compactTTLSlot 以 swap-remove 压实 pos 处的 ttlIdx 槽位：尾元素填补
// 后截断，O(1)（ttlIdx 是抽样池而非有序结构，顺序无意义；避免 O(n)
// 保序删除）。调用方必须已持有 s.mu 且 pos 在界内。
func (s *shard[K, V]) compactTTLSlot(pos int) {
	last := len(s.ttlIdx) - 1
	s.ttlIdx[pos] = s.ttlIdx[last]
	s.ttlIdx = s.ttlIdx[:last]
}
