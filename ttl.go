package cache

import (
	"math/rand/v2"
	"time"
)

// 包内常量（C0.1#6：一律不进 Options、不对外暴露）。参数依据见 docs/07 §4
// （Redis activeExpireCycle：hz=10 周期 / 每轮 20 key 抽样 / 25% 续抽阈值）。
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
	// 也最多清理 5×20=100 个下标即让出分片锁（防长尾阻塞，内部常量）。
	janitorMaxRounds = 5

	// ttlIdxCompactThreshold 是全量压实的初始触发线兼摊销水位下限（P1-A
	// 修复 2026-11-30；内部常量，不暴露为配置旋钮——铁律 #6）：len(ttlIdx)
	// 越过触发线时，sampleTTL 在分片锁内执行一次 O(n) 原地过滤（陈旧槽
	// 丢弃 + 同 idx 重复槽去重），为 append-only 的抽样池提供硬上界——
	// 稳态收敛到 O(live TTL 条目数)（修复前 delete/evict churn 下线性
	// 无界，探针 C 实测 100 pass 涨至 48,000）。
	//
	// R2-P1-A 修复 2026-11-30：摊销水位替代绝对阈值——实际触发线 =
	// max(本值, 2×上次压实结果的 live 数)（水位见 evictLists.
	// ttlCompactWatermark）。修复前触发条件为绝对长度 len > 本值：当
	// live TTL 条目数 L 自身 > 阈值时，压实后 len 仍 > 阈值 → 每 tick
	// （100ms）锁内 O(L) 全扫永续（探针 R2：L=100k→2.4ms、L=300k→13ms，
	// 与 C-2"扫掠出锁"目标自相矛盾）。修复后两次压实之间至少新增 L 个
	// 槽位，压实成本摊销至 O(1)/append；池内存硬上界相应从 16384×4B =
	// 64KB/shard 放宽为 max(64KB, 2L×4B) + 单 tick 增量（2× 摊销上界口径
	// 已同步 docs/05 §2.2、docs/07 §4、docs/09——W10c/W10d 文档波完成）。
	ttlIdxCompactThreshold = 16384
)

// janitor 以单一后台 goroutine 周期性执行维护任务（docs/07 §4：Redis
// activeExpireCycle 式抽样清理，禁止全量遍历）。生命周期由 Cache 持有：
// New 启动、Close 经 shutdown 停止。
//
// 停止信号采用「缓冲 1 的通道发送」而非 close(stopCh)：发送天然幂等
// （缓冲满即丢弃），多次 shutdown 不会触发 close-of-closed-channel panic，
// 且结构体字段与 CR-4 契约（stopCh/doneCh 两通道）严格一致。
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

// maintenance 是 janitor tick 的统一入口（CR-4）。语义 = sketch 采样老化
// 检查（P1-1，见下）+ TTL 抽样清理 + GOMEMLIMIT 联动钩子（CR-6，T7 追
// 加）；时间读取一律经 c.now（铁律 #7：生产为 time.Now().UnixNano，测试
// 白盒注入假时钟）。
//
// P3-6 修复（2026-12-01，审计 R4）：sweep panic 防护——本函数全程 defer
// recover：sweep 内任一 panic（库自身未来 bug）不再击穿 janitor goroutine
// （goroutine 死亡即 doneCh 关闭：TTL 压实/续抽/内存联动静默停摆且不可
// 观测，唯 Get 惰性过期兜底残留），而是放弃本轮 tick 的剩余工作、由下一
// tick 照常驱动（审计建议的「panic 后跳过本轮 tick 而非退出 goroutine」）。
// 每次 panic 恰记 1 条 Error 日志，与 notifier consumer 的熔断（hooks.go，
// 连续 10 次禁用）刻意不取同构：此处执行的是库自身代码而非用户回调——
// 库 bug 应持续可见，不做熔断计数。maintenance 是 100ms 后台低频路径，
// recover + 日志不影响 Get/Set 热路径。
func (c *Cache[K, V]) maintenance() {
	// P3-6：sweep panic 不击穿 goroutine（决策与日志口径见函数注释）。
	defer func() {
		if r := recover(); r != nil {
			c.opts.logger.Error(nil, "velo/cache: janitor sweep panic", "error", r)
		}
	}()
	// sketch 采样老化（P1-1 修复，CR-3 契约修订——实现期裁决 2026-11-30）：
	// reset 移交 janitor，每 tick 至多一次。调用点不持任何分片锁——
	// sketch.agingMu 是叶子锁，持有期间禁止获取分片锁（数据路径在分片锁
	// 内经 bpWrapper flush 记账取该锁，反序获取会死锁）。
	c.sketch.maybeAge()
	c.sampleExpired()
	// GOMEMLIMIT 联动（CR-6）：显式 opt-in，默认 false 时短路零调用。
	if c.opts.memLimitAware {
		c.memPressureEvict()
	}
}

// sampleExpired 对全部分片执行一轮抽样清理（docs/07 §4 流程图；Redis
// activeExpireCycle 式，严禁全量遍历 items）：逐分片加锁 → 从 ttlIdx
// 随机抽样 → 解锁。过期条目被移除并经 owner 扣减全局 totalCost；陈旧
// 下标（节点已释放 / 条目查无 / idx 不符 / expireAt 已归零）以 O(1)
// swap-remove 压实——这是 CR-4 契约"removeAt 不维护 ttlIdx"的配套回收
// 路径。分片间无全局锁：单分片持锁时长受 janitorMaxRounds 封顶约束。
func (c *Cache[K, V]) sampleExpired() {
	now := c.now()
	for _, s := range c.shards {
		s.mu.Lock()
		s.sampleTTL(now)
		s.mu.Unlock()
	}
}

// sampleTTL 对单分片执行至多 janitorMaxRounds 轮抽样：每轮自随机起点
// 检视至多 janitorSample 个 ttlIdx 下标；进度占比（过期清理 + 陈旧压实）
// > janitorExpireRatio 则同轮继续（回收密集加速清理），否则提前收手；
// ttlIdx 清空即止。过期槽位删除后就地压实（下标已知，O(1)），避免幽灵
// 槽位消耗后续轮次的抽样预算。入口处另有摊销水位触发的全量压实（P1-A(b)
// + R2-P1-A，见 compactTTLIdx）：sampleTTL 每 tick 每分片恰被调用一次，
// 天然满足"每 tick 每分片至多触发一次"。调用方必须已持有 s.mu。
func (s *shard[K, V]) sampleTTL(now int64) {
	// P1-A(b) 修复 2026-11-30：抽样池越过触发线即全量压实，为 append-only
	// 的 ttlIdx 提供硬上界（delete/evict churn 下线性增长的根治点）。
	// R2-P1-A 修复 2026-11-30：摊销水位替代绝对阈值——触发线取
	// max(阈值, 2×上次压实结果的 live 数)：live L > 阈值时压实频率与
	// 增长率成比例（不再每 tick 锁内 O(L) 全扫）；首次压实前水位为零值
	// → 触发线 = 阈值，L < 阈值场景行为与修复前逐槽一致。
	if len(s.ttlIdx) > max(ttlIdxCompactThreshold, s.lists.ttlCompactWatermark) {
		s.compactTTLIdx()
	}
	for round := 0; round < janitorMaxRounds && len(s.ttlIdx) > 0; round++ {
		sample := janitorSample
		if n := len(s.ttlIdx); n < sample {
			sample = n
		}
		start := rand.IntN(len(s.ttlIdx))
		expired, stale := 0, 0
		for i := range sample {
			if len(s.ttlIdx) == 0 {
				break // 本轮压实/清理已清空，提前结束
			}
			pos := (start + i) % len(s.ttlIdx)
			idx := s.ttlIdx[pos]
			e, live := s.ttlEntryAt(idx)
			switch {
			case !live:
				s.clearTTLSlotMark(idx) // P1-1：槽位离池，同步清"在池"标记（仅活节点需清）
				s.compactTTLSlot(pos)   // 陈旧下标：swap-remove 压实
				stale++
			case now >= e.expireAt:
				// janitor 抽样过期：记账统一经 accountRemoval（P2-1 收敛
				// 2026-11-30）——removeAt 成功才扣减全局 totalCost、投递
				// Expired 通知（锁内入队合法，非阻塞）并计入 Evictions
				// （docs/06 §4 口径），与 get 惰性过期路径完全对称。
				s.accountRemoval(idx, RemovalCauseExpired)
				s.compactTTLSlot(pos) // 删除后的槽位即时转陈旧，就地压实
				expired++
			}
			// 未过期：跳过，留在 ttlIdx 供后续轮次抽样。
		}
		// P1-A(a) 修复 2026-11-30：续抽进度计入 stale 压实——旧规则只计
		// expired，陈旧主导的池每 pass 只做第 1 轮，压实速率封顶
		// 20/pass/shard（P1-A 无界增长的主机制②）。stale 压实与 expired
		// 清理同样在缩小抽样池，合并为"进度"；≤25% 才收手（Redis 25%
		// 规则的推广，stale 回收上限提至 5轮×20=100/pass）。
		if float64(expired+stale)/float64(sample) <= janitorExpireRatio {
			break // 回收进度不足：本分片本次 pass 结束
		}
	}
}

// compactTTLIdx 执行水位触发的全量压实（P1-A(b) 修复 2026-11-30）：O(n)
// 原地过滤 ttlIdx——丢弃陈旧槽位（ttlEntryAt 判活失败），并对同 idx 重复
// 槽位去重（保留首个）。去重是收敛的必要条件：evict.go 的 LIFO free-list
// 节点复用使陈旧槽位被新 TTL 条目"复活"为 live 重复槽（同 idx 双槽，
// ttlEntryAt 以 e.idx==idx 判活），仅凭判活过滤对复用主导负载零压实
// （探针 A 实证：5050 槽单 pass 压实 0 个）。live 槽位（含已过期未清理
// 的条目——过期移除连同记账归抽样轮次）一律保留。去重位图 scratch 为
// per-shard 惰性分配、只增不减、跨次复用（冷路径一次性分配，稳态零分配）；
// 过滤以 kept := ttlIdx[:0] 的写指针原地进行（写位恒 ≤ 读位，安全）。
// 尾部更新摊销水位（R2-P1-A 修复 2026-11-30，见 sampleTTL 触发条件）。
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
			s.clearTTLSlotMark(idx) // P1-1：槽位离池，同步清"在池"标记（仅活节点需清）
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
	// R2-P1-A 修复 2026-11-30：记录摊销水位 = 2×本次压实后的 live 数——
	// 下次触发要求 len 越过 max(阈值, 水位)，即两次压实之间至少新增 L 个
	// 槽位（压实成本摊销至 O(1)/append）；L < 阈值/2 时水位低于下限，
	// 触发线由 max 钳回阈值（小池行为与修复前一致）。
	s.lists.ttlCompactWatermark = 2 * len(s.ttlIdx)
}

// ttlEntryAt 返回 ttlIdx 下标对应的存活条目；live=false 判定为陈旧下标：
//   - nilIdx / 越界（历史脏数据防御性判定，与 removeAt 同口径）；
//   - 节点带死亡标记 segment >= segFree（segFree=已脱链/alloc 中性态，
//     segReleased=已被 removeAt/del 释放、身份已清零——CARRY-P2-A 修复
//     2026-11-30 新增释放终态，判活以 >= segFree 一并排除）；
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
// 时同步清除节点的"在池"标记（P1-1 R2 修复 2026-12-01，标记写入点见
// shard.set）。仅当节点仍存活且仍为其主条目时需要清位——判活的其余条件
// 均已通过时，陈旧原因必然是 expireAt 已归零（无 TTL 覆写）；死亡节点的
// 位已由 release 清除（free-list 复用时 alloc 兜底复位）。漏清会使条目
// 此后切回 TTL 时被误判"仍在池"而跳过 append，永久失去 TTL 跟踪（过期
// 条目只剩 Get 惰性删除一条回收路径）。调用方必须已持有 s.mu。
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
// 保序删除——CR-4 压实契约）。调用方必须已持有 s.mu 且 pos 在界内。
func (s *shard[K, V]) compactTTLSlot(pos int) {
	last := len(s.ttlIdx) - 1
	s.ttlIdx[pos] = s.ttlIdx[last]
	s.ttlIdx = s.ttlIdx[:last]
}
