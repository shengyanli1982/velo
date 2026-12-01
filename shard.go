package cache

import (
	"sync"
	"sync/atomic"
)

// shard 是 Cache 的一个锁条带化分区。shard 的每个可变字段都由其自有的
// mutex 保护；get/set/del 自行加锁（调用方不得持有锁）。该类型非导出
// （docs/04a：Cache[K,V] 是唯一公开类型；L5 P2-5：收敛 SemVer 承诺面）。
type shard[K comparable, V any] struct {
	mu       sync.Mutex
	items    map[uint64]entry[K, V] // D-1=变体 B: 键 = xxhash64(key) 全值，碰撞经 entry.key 校验
	costSum  int64
	lists    *evictLists  // T3: window/SLRU 淘汰链表（零指针 slab）；newShard 创建，此后恒非 nil
	ttlIdx   []uint32     // T3: TTL 专用下标列表（T5 起由 set 接线追加；陈旧下标由 janitor 惰性压实，CR-4）
	ttlSweep []uint64     // P1-A(b): 全量压实去重位图 scratch（per-shard 惰性分配、只增不减、跨次复用；仅在分片锁内的冷路径访问，稳态零分配）
	bpw      bpWrapper    // T5: per-shard 频率缓冲（攒满 64 次访问批量重放全局 sketch，降 CAS 争用 ~64×）
	sk       *sketch      // T5: 全局频率 sketch（newShard 经 owner.sketch 注入；maintain 准入的 estimate 数据源）
	owner    *Cache[K, V] // T5: 所属 Cache 回指针（淘汰/过期路径同步全局 totalCost）

	budget int64 // T8: 本分片成本预算（New 按 ceil(maxCost/shards) 装配，I-4 裁定）；<=0 = 不执法
	// P2-1 收敛（2026-11-30）：原 onEvict 预存函数值（CR-7/T8 期装配）随记账
	// 统一进 accountRemoval 而移除——owner 回指针（T5 起）已使分片方法可直达
	// 全局记账，函数值间接层不复存在，set 路径零函数值、零新增分配。

	// C-5（ERC Wave 2 2026-12-01）：hits/misses/evictions per-shard 计数器。
	// 生产路径的 Add 全部发生在分片锁内（get 的命中/未命中、accountRemoval
	// 的被逐计数），下放分片后写入落在分片本地 cacheline——修复前 16 个
	// 分片锁持有者对全局 statsCounters 同一 cacheline 跨核 RMW ping-pong
	// （pprof 实证 atomic.Add flat 7.6%，其中 96.7% 来自 get 路径，已超
	// 5% 收益门槛）。分片锁已互斥同分片写者，跨核争用仅剩锁本身。
	// Stats() 聚合求和读取（冷路径，语义见 stats.go）。
	hits, misses, evictions atomic.Int64
}

// newShard 分配一个空 shard；hint 用于预设 items map 的初始容量
// （0 = 采用 Go 默认容量），evictCap 为淘汰节点总容量（由 newEvictLists
// 按 window/probation/protected = 1%/20%/80% 分派段容量）。
// owner 为所属 Cache（CR-1 终态签名，不得为 nil）：既提供淘汰/过期路径
// 同步全局 totalCost 的回指针，也提供共享频率 sketch——调用方必须已初始化
// owner.sketch（New 先创建 sketch、后创建 shards）。
func newShard[K comparable, V any](owner *Cache[K, V], hint int, evictCap uint32) *shard[K, V] {
	return &shard[K, V]{
		items: make(map[uint64]entry[K, V], hint),
		lists: newEvictLists(evictCap),
		owner: owner,
		sk:    owner.sketch,
	}
}

// get 返回在哈希 h 处为 key 存储的值。查找以完整的 64 位哈希为 map 键；
// 槽位被其他键占据（64 位碰撞）时报告未命中（D-1 变体 B）。
//
// T5 接线（docs/07 §1）：命中且 expireAt!=0 && now()>=expireAt 触发惰性
// 过期——removeAt 删除条目并释放节点，经 owner 同步扣减全局 totalCost，
// 返回 (零值,false)；命中未过期则经 bpWrapper 记录频率（攒满 64 批量
// 重放全局 sketch）并 touchNode 维护 SLRU/LRU 位置。
//
// C1 惰性时钟（优化 2026-11-30）：now 以函数值传入（生产调用方传
// Cache.now 字段本身——已有字段直接传值，不逃逸、零堆分配），仅在命中
// 且 expireAt!=0 的分支内调用。时钟读取点因此从"进 shard 前"后移到
// "map 命中且条目带 TTL 时"——ns 级语义差，过期判定无可观测变化；无 TTL
// 条目与未命中路径零时钟读取（修复前每次 Get 无条件求值 c.now()，
// darwin/arm64 上 ~53ns 的 unixNano 读了就扔，性能报告 §C1）。
// 热路径纪律（NFR-6）：命中路径零堆分配、无日志、回调不出锁。
func (s *shard[K, V]) get(key K, h uint64, now func() int64) (V, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.items[h]
	if !ok || e.key != key {
		s.misses.Add(1) // C-5：分片本地计数（原全局 cacheline 跨核争用，见结构注释）
		var zero V
		return zero, false
	}
	if e.expireAt != 0 && now() >= e.expireAt {
		// 惰性过期（P2-1 口径修复 2026-11-30）：记账统一经 accountRemoval，
		// 通知/Evictions 计数以 removeAt 实际成功为条件——修复前 notify+计数
		// 位于 if-removed 块外，白盒构造的不可移除条目（nilIdx 哨兵/已释放
		// 节点，审查报告 §5 观察①）被反复 Get 时每次重复投递 Expired 通知并
		// 重复计数。移除成功时 accountRemoval 完成 totalCost 扣减、Expired
		// 通知（docs/07 §1 GE 分支）与 Evictions 计数（docs/06 §4：与 janitor
		// 过期路径对称，L5 P1-4）。
		s.accountRemoval(e.idx, RemovalCauseExpired)
		// 惰性过期按未命中处理（docs/06 §4：Misses 含惰性过期）——与移除
		// 成败无关，恒计数。
		s.misses.Add(1) // C-5：分片本地计数
		var zero V
		return zero, false
	}
	s.bpw.record(h, s.sk) // 频率记录：本地缓冲，满 64 批量重放（降 CAS 争用 ~64×）
	s.touchNode(e.idx)    // SLRU 晋升/降级与 LRU 重插头部
	s.hits.Add(1)         // C-5：分片本地计数
	return e.value, true
}

// set 以给定的过期时间与成本，在哈希 h 处为 key 存储 value。它返回成本
// 增量（新成本减去被其替换的条目的成本），供调用方同步 Cache.totalCost。
// 替换哈希槽位既涵盖真正的同键覆写，也涵盖 64 位碰撞（不同键；D-1
// 变体 B：Set 覆盖占用者）。
//
// T5 接线（docs/07 §2/§3）：新 key 经 insertEntry 分配节点插入 window 头，
// 并经 bpWrapper 喂频（L5 收敛修复，Orchestrator 裁决 2026-11-28：对齐
// Caffeine/Ristretto/otter 的准入观察口径——sketch increment 发生在写入/
// 准入时；docs/07 §2 写路径图缺该记录点属规格遗漏，列入 L6 修订清单）；
// 覆写复用原节点（unlink + 重插 window 头，idx 不变）且不喂频（覆写非
// 准入事件）；expireAt>0 且旧状态未被 ttlIdx 跟踪时才追加（P1-1：跟踪
// 判定以节点"在池"标记为准——同 key TTL 刷新与 Set/SetWithTTL 交替都
// 复用既有池内槽位，禁止重复 append 无界污染抽样池；陈旧下标仍由
// janitor 抽样惰性压实，CR-4）；随后 maintain 以全局 sketch 频率执行
// W-TinyLFU 准入——emit 在分片锁内被调
// （只做非阻塞操作）：accountRemoval 删除被淘汰条目并经 owner 实时扣减
// 全局 totalCost（无过渡偏差），同时投递 Evicted 通知并递增 evictions 计数。
//
// T8 接线（docs/07 §6，CR-7；W8a 裁决 A 修订 2026-11-30）：准入完成后若
// budget>0，enforceBudget 经 budgetVictim 淘汰至 costSum 达标——estimate
// 模式做 window 尾 candidate vs main 冷端 victim 的频率比较（预算形态的
// W-TinyLFU 准入即发生在此，maintain 的容量 1v1 在预算形态结构性不可达），
// nil 回退位置序（probTail→protTail→winTail）；记账统一经 accountRemoval
// （P2-1 收敛 2026-11-30，原 onEvict 预存函数值退役）；budget<=0 短路不执法。
func (s *shard[K, V]) set(key K, value V, h uint64, expireAt int64, cost int64) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	delta := cost
	var idx uint32
	// L5 收敛修复：仅全新 key（items 无此哈希槽位）在插入时喂频；覆写
	// （含 64 位碰撞顶替与 nilIdx 哨兵补分配）非准入事件，不喂。
	newKey := false
	// P1-1：旧状态是否已被 ttlIdx 跟踪（docs/06 §3 口径："idx 已在 ttlIdx
	// 池中"，而非"当前带 TTL"）。P1-1 R2 修复（2026-12-01）：判定来源改为
	// 节点的"在池"标记（ttlQueued，见下方接线注释）——旧的 expireAt!=0
	// 代理在交替 Set/SetWithTTL 下失真。nilIdx 哨兵条目无节点，视为未跟踪。
	ttlTracked := false
	if old, ok := s.items[h]; ok {
		delta = cost - old.cost
		// 覆写旧值 → Replaced 通知（docs/07 §2；锁内入队合法，非阻塞）。
		// 64 位碰撞被顶替的占用者同样按 Replaced 投递（D-1 变体 B：
		// Set 覆盖占用者，语义上即"旧值被新值替换"）。
		s.owner.notifyRemoval(old.key, old.value, RemovalCauseReplaced)
		if old.idx != nilIdx {
			// 覆写：复用既有节点，重插 window 头（覆写视同新写入的 LRU 语义）。
			idx = old.idx
			s.lists.unlink(idx)
			s.lists.pushFront(segWindow, idx)
			// P1-1 R2 修复（2026-12-01）：以节点"在池"标记（ttlQueued）判定
			// 已被 ttlIdx 跟踪——旧口径 old.expireAt != 0 在交替 Set/
			// SetWithTTL 下失真：无 TTL 覆写归零 expireAt 后旧槽位 stale
			// 但仍在池中，切回 TTL 时被误判"未跟踪"→ 同 idx 重复 append
			// （评估实证 10000 轮 → 10000 槽，janitor 抽样全命中同 idx，
			// 同分片其他 TTL 条目清理停摆）。槽位离池时由 ttl.go 的压实
			// 路径同步清位（clearTTLSlotMark）。nilIdx 哨兵无节点，视为
			// 未跟踪（下方局部变量保持 false）。
			ttlTracked = s.lists.slab[old.idx].ttlQueued
		} else {
			// nilIdx 哨兵（M1 期存量/白盒注入条目，无节点）：补分配新节点。
			idx = s.insertEntry(h)
		}
	} else {
		idx = s.insertEntry(h)
		newKey = true
	}
	s.costSum += delta
	s.items[h] = entry[K, V]{
		key:      key,
		value:    value,
		idx:      idx,
		expireAt: expireAt,
		cost:     cost,
	}
	if expireAt != 0 && !ttlTracked {
		s.ttlIdx = append(s.ttlIdx, idx)
		// P1-1：登记槽位所有权——此后覆写（含 Set 归零 TTL 再切回）凭此
		// 免重复 append；槽位被抽样/压实移除或节点死亡时清除（ttl.go 的
		// clearTTLSlotMark / evict.go 的 release）。expireAt==0 的覆写不
		// 清位：stale 槽位仍在池中，条目切回 TTL 时旧槽位复活（ttlEntryAt
		// 重新判 live），复用即正确语义。
		s.lists.slab[idx].ttlQueued = true
	}
	// 候选频率自举（L5 收敛修复）：新 key 插入喂频必须先于同轮 maintain，
	// 保证候选的频率观察进入缓冲（攒满 64 批量重放全局 sketch）。否则频率
	// 观察仅来自成员命中——新候选在 window 短暂停留期内几乎拿不到命中
	// （estimate≈0），main 满后 1v1 平局即拒 → main 化石化（H1 gate 3 曾
	// 因此 FAIL：A3=78.11% < LRU=80.36%）。bpw.record 全程零分配、不触达
	// 全局结构（热路径纪律 NFR-6）；Get 命中路径的 record 保持不变。
	if newKey {
		s.bpw.record(h, s.sk)
	}
	s.lists.maintain(s.sk.estimate, func(victim uint32) {
		// emit 在分片锁内被调，禁止阻塞（CR-2 契约）：accountRemoval 只做
		// 反查删除、原子扣减与非阻塞通知入队（P2-1 收敛：记账以 removeAt
		// 实际成功为条件）。
		s.accountRemoval(victim, RemovalCauseEvicted)
	})
	// T8 预算执法（docs/07 §6，裁决 A）：cost 记账后若本分片 costSum 超预算，
	// 循环经 budgetVictim 淘汰至达标——estimate seam 与上方 maintain 同源
	// （s.sk.estimate）：频率比较（candidate=window 尾 vs victim=main 冷端，
	// 严格高者存活、平局拒绝 candidate）使预算形态的频率准入真实生效。
	// budget<=0（MaxCost 未设置）时短路。记账经 accountRemoval 内联于分片
	// 方法——set 路径零函数值堆分配（方法值不逃逸，P2-1 收敛纪律保持）。
	// 仅执法本分片（I-4 裁定，禁止跨分片遍历）。
	if s.budget > 0 {
		s.enforceBudget(s.budget, s.sk.estimate)
	}
	return delta
}

// enforceBudget 在持有 s.mu 的前提下循环淘汰，直到本分片 costSum 不再超过
// budget。每轮经 lists.budgetVictim 挑选牺牲者（裁决 A · 2026-11-30：
// estimate 模式做 window 尾 candidate vs main 冷端 victim 的 W-TinyLFU
// 频率比较，estimate 严格高者存活、平局拒绝 candidate；estimate==nil 回退
// 位置序 probTail→protTail→winTail，LRU 回退语义冻结，铁律 #8）。estimate
// seam 与 set 路径喂给 maintain 的同源（s.sk.estimate，nil=LRU 回退）。
// victim 为 nilIdx（三段全空）或 accountRemoval 的 removeAt 反查失败
// （陈旧下标，安全返回 false）即 break——这是防死循环的收敛护栏，即使单条
// cost 超预算也能收敛（先逐旧条目、再逐自身、终至空）。记账（totalCost
// 扣减/Evicted 通知/evictions 计数）统一由 accountRemoval 在分片锁内完成
// （P2-1 收敛；入队非阻塞，CR-2 契约）。estimate 函数值全程不逃逸（与
// maintain 的 estimate/emit 同款栈上闭包形态，set 路径零分配保持，逃逸
// 分析证据见 W8a 报告）。调用方（set）必须已持有 s.mu。
func (s *shard[K, V]) enforceBudget(budget int64, estimate func(uint64) uint8) {
	for s.costSum > budget {
		idx := s.lists.budgetVictim(estimate)
		if idx == nilIdx {
			break
		}
		if _, ok := s.accountRemoval(idx, RemovalCauseEvicted); !ok {
			break
		}
	}
}

// accountRemoval 尝试移除下标 idx 处的条目并完成移除后的统一记账（P2-1/
// 遗留① 收敛 2026-11-30）：removeAt（成功才继续；items 删除、costSum 扣减
// 与节点释放由其完成）→ 全局 totalCost 扣减（经 owner 回指针，两层成本
// 实时一致）→ 移除通知投递（锁内入队合法，非阻塞——既有契约例外，回调仅
// 在 consumer goroutine 执行）→ cause ∈ {Evicted, Expired} 时计入 Evictions
// （docs/06 §4：所有被逐 cause 的总数；Deleted/Replaced 不属被逐，不计数）。
// 五个调用点（get 惰性过期 / set 准入 emit / enforceBudget 预算执法 /
// janitor 抽样过期 / memPressureEvict 内存压力回收）共用本函数，记账一律
// 以实际移除为条件——removeAt 失败（陈旧下标/nilIdx 哨兵/已释放节点）时
// 零记账、零通知（修复旧 get 惰性路径无条件通知的口径漂移，审查报告 §5
// 遗留①）。Delete/覆写（del/set 的 Deleted/Replaced 路径）不经本函数，
// 语义不变。调用方必须已持有 s.mu。
func (s *shard[K, V]) accountRemoval(idx uint32, cause RemovalCause) (entry[K, V], bool) {
	e, ok := s.removeAt(idx)
	if !ok {
		return e, false
	}
	s.owner.totalCost.Add(-e.cost)
	s.owner.notifyRemoval(e.key, e.value, cause)
	if cause == RemovalCauseEvicted || cause == RemovalCauseExpired {
		s.evictions.Add(1) // C-5：分片本地计数（五个调用点共用本函数，口径不变）
	}
	return e, true
}

// del 移除在哈希 h 处属于 key 的条目。它返回被移除条目的成本以及是否
// 确有移除发生，供调用方同步 Cache.totalCost。被其他键占据的槽位（碰撞）
// 保持原样、不受触碰。
//
// T5 接线：除删除 items 与扣减 costSum 外，同步释放 slab 节点（死亡标记
// +身份清零+入 free-list）——否则已删条目的节点永久滞留链表、泄漏容量。
// ttlIdx 不在此维护：陈旧下标由 janitor 抽样时压实（CR-4 契约）。
func (s *shard[K, V]) del(key K, h uint64) (int64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.items[h]
	if !ok || e.key != key {
		return 0, false
	}
	delete(s.items, h)
	s.costSum -= e.cost
	if e.idx != nilIdx {
		s.lists.release(e.idx) // release 幂等；nilIdx 哨兵条目无节点可释放
	}
	s.owner.notifyRemoval(e.key, e.value, RemovalCauseDeleted) // 锁内入队合法（非阻塞）
	return e.cost, true
}
