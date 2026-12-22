package cache

import (
	"sync"
	"sync/atomic"
)

// shard 是 Cache 的一个锁条带化分区。每个可变字段由自有 mutex 保护。
// 锁形态分两家族，新增方法必须归入其一：
//   - 自加锁家族（方法自身加 s.mu，调用方不得持有锁）：
//     get / getWithTTL / peek / containsKey / set / del；
//   - ⚠ 外持锁家族（方法自身不加锁，调用方必须已持有 s.mu）：
//     lookup / reclaimIfExpired / rangeEntries / removeDeleted / expire /
//     clear / accountRemoval / enforceBudget 等（evict.go 的 removeAt /
//     insertEntry / touchNode 同属本家族）。
//
// 该类型非导出（Cache[K,V] 是唯一公开类型）。
type shard[K comparable, V any] struct {
	mu       sync.Mutex
	items    map[uint64]entry[K, V] // 键 = xxhash64(key) 全值，碰撞经 entry.key 校验
	costSum  int64
	lists    *evictLists  // window/SLRU 淘汰链表（零指针 slab）；newShard 创建，此后恒非 nil
	ttlIdx   []uint32     // TTL 专用下标列表（set 接线追加；陈旧下标由 janitor 惰性压实）
	ttlSweep []uint64     // 全量压实去重位图 scratch（per-shard 惰性分配、只增不减、跨次复用；仅在分片锁内冷路径访问，稳态零分配）
	bpw      bpWrapper    // per-shard 频率缓冲（攒满 64 次访问批量重放全局 sketch，降 CAS 争用 ~64×）
	sk       *sketch      // 全局频率 sketch（newShard 经 owner.sketch 注入；maintain 准入的数据源）
	owner    *Cache[K, V] // 所属 Cache 回指针（淘汰/过期路径同步全局 totalCost）

	budget int64 // 本分片成本预算（New 按 ceil(maxCost/shards) 装配）；<=0 = 不执法

	// ── 分片本地计数器（统一说明）──
	// 以下所有 atomic 计数器均为 per-shard 分配，写入发生在分片锁内，
	// 落在分片本地 cacheline，避免多分片锁持有者对全局计数器同一 cacheline
	// 的跨核 RMW 争用。Stats() 聚合求和读取（冷路径，语义见 stats.go）。
	hits, misses, evictions atomic.Int64

	// 四因分解计数器：一因一计数器、独立非负（无派生相减的瞬时负值伪象）；
	// 恒等式 Evictions == Evicted + Expired 在单分片锁内严格成立。
	// 接线三点均在分片锁内：accountRemoval 按 cause 分派（removeAt 失败路径
	// 零计数——以实际移除为条件）、del 成功分支、set 覆写分支（含碰撞顶替，
	// 与 Replaced 通知一一对应且与 notifier 装配解耦）。
	// Clear 不计入任何 cause；DeleteFunc 的移除复用 deleted 计数器。
	evicted, expired, deleted, replaced atomic.Int64

	// per-shard EMA 内部状态——单一数据源：effort 映射（ttl.go）与 Stats
	// 读数（stats.go）消费同一份，禁止两套 EMA。
	// 写侧在分片锁内（sampleTTL 抽样 pass 结束时更新，同锁域、零分配），
	// 读侧原子（Stats 禁止拿分片锁）。
	// staleEMA 存 math.Float6bits(float64)，值域 [0,1]：每抽样 pass 结束以
	// 全 pass 汇总进度密度 p=(Σexpired+Σstale)/Σsampled 按 5% 权重更新；
	// 零样本 pass 不更新。
	// avgTTLEMA 存抽样命中的未过期条目剩余 TTL（ns）：每 live 样本按 2%
	// 权重累积；本 pass 无 live 样本不更新、保留前值。
	// 两者均为包内内部状态，不进 Options/Stats 之外的任何暴露面。
	staleEMA  atomic.Uint64
	avgTTLEMA atomic.Int64
}

// newShard 分配一个空 shard；hint 用于预设 items map 的初始容量
// （0 = 采用 Go 默认容量），evictCap 为淘汰节点总容量（由 newEvictLists
// 按 window/probation/protected = 1%/20%/80% 分派段容量）。
// owner 为所属 Cache（不得为 nil）：既提供淘汰/过期路径同步全局 totalCost
// 的回指针，也提供共享频率 sketch——调用方必须已初始化 owner.sketch
// （New 先创建 sketch、后创建 shards）。
func newShard[K comparable, V any](owner *Cache[K, V], hint int, evictCap uint32) *shard[K, V] {
	return &shard[K, V]{
		items: make(map[uint64]entry[K, V], hint),
		lists: newEvictLists(evictCap),
		owner: owner,
		sk:    owner.sketch,
	}
}

// reclaimIfExpired 是惰性过期的单一判定源+记账件：expireAt!=0
// 且 now()>=expireAt 时经 accountRemoval(RemovalCauseExpired) 完成记账并
// 返回 true；否则零副作用返回 false。lookup（get/getWithTTL/peek/
// containsKey 四路）、expire、del/set、rangeEntries 全部经本件同源，
// 禁止第三份独立过期判定。
//
// 记账统一经 accountRemoval，通知/Evictions 计数以 removeAt 实际成功为
// 条件——不可移除条目被反复读时不重复投递通知、不重复计数。移除成功时
// accountRemoval 完成 totalCost 扣减、Expired 通知与计数。调用方按各自
// 契约把"已过期"当作未命中/跳过处理，与移除成败无关（hits/misses 读
// 口径由调用方决定——quiet 读豁免）。
//
// 只传判定所需的标量字段（expireAt/idx），不拷贝 entry 值（大 V 纪律）；
// now 为惰性时钟：仅 expireAt!=0 时读取，短-circuit 语义与提取前逐位
// 一致。调用方必须已持有 s.mu（⚠ 外持锁家族）。
func (s *shard[K, V]) reclaimIfExpired(expireAt int64, idx uint32, now func() int64) bool {
	if expireAt != 0 && now() >= expireAt {
		s.accountRemoval(idx, RemovalCauseExpired)
		return true
	}
	return false
}

// lookup 是读路径的共享查找骨架：查找/碰撞校验/惰性过期三段同源——
// get/getWithTTL（quiet=false）与 peek/containsKey（quiet=true）四条路径
// 共用本骨架，禁止复制独立查找逻辑造成口径漂移。查找以完整的 64 位哈希
// 为 map 键；槽位被其他键占据（64 位碰撞）时视为未命中。
//
// quiet 契约：quiet=true 时全部读副作用豁免——misses/hits 计数、bpw 喂频、
// touchNode SLRU 维护一律跳过；惰性过期回收不豁免（reclaimIfExpired →
// accountRemoval(Expired) 照常——过期回收是存储职责而非读副作用）。
// quiet=false 行为与重构前逐位一致。
//
// 命中且 expireAt!=0 && now()>=expireAt 触发惰性过期——removeAt 删除条目
// 并释放节点，经 owner 同步扣减全局 totalCost，报告未命中；命中未过期则
// 经 bpWrapper 记录频率（攒满 64 批量重放全局 sketch）并 touchNode 维护
// SLRU/LRU 位置。
//
// 惰性时钟：now 以函数值传入，仅在命中且 expireAt!=0 的分支内调用。
// 无 TTL 条目与未命中路径零时钟读取。
// 热路径纪律：命中路径零堆分配、无日志、回调不出锁。
//
// ⚠ 锁形态：调用方必须已持有 s.mu（get/getWithTTL/peek/containsKey
// 自加锁后调用），本方法自身不加锁。命中时返回完整 entry（含 expireAt，
// 供 TTL 变体计算剩余）；未命中/碰撞/惰性过期返回零值 entry + false。
func (s *shard[K, V]) lookup(key K, h uint64, now func() int64, quiet bool) (entry[K, V], bool) {
	e, ok := s.items[h]
	if !ok || e.key != key {
		if !quiet {
			s.misses.Add(1)
		}
		var zero entry[K, V]
		return zero, false
	}
	if s.reclaimIfExpired(e.expireAt, e.idx, now) {
		// 惰性过期按未命中处理（Misses 含惰性过期）——与移除成败无关，
		// 恒计数；quiet 读豁免 hits/misses，回收记账不豁免（已在
		// reclaimIfExpired 内完成）。
		if !quiet {
			s.misses.Add(1)
		}
		var zero entry[K, V]
		return zero, false
	}
	if !quiet {
		s.bpw.record(h, s.sk) // 频率记录：本地缓冲，满 64 批量重放（降 CAS 争用 ~64×）
		s.touchNode(e.idx)    // SLRU 晋升/降级与 LRU 重插头部
		s.hits.Add(1)
	}
	return e, true
}

// get 返回在哈希 h 处为 key 存储的值——lookup 共享骨架的薄包装
// （三段查找 + 读副作用全部同源，见 lookup 注释；行为与重构前逐位一致）。
func (s *shard[K, V]) get(key K, h uint64, now func() int64) (V, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.lookup(key, h, now, false)
	if !ok {
		var zero V
		return zero, false
	}
	return e.value, true
}

// getWithTTL 是 get 的带 TTL 返回变体：副作用与 get 完全一致（共享
// lookup 骨架——bpw 喂频、touchNode、hits/misses 计数、惰性过期照常），
// 命中时额外返回剩余 TTL（ns）：
//   - expireAt==0（无 TTL）→ 0，表示永不过期（与 SetWithTTL 的 ttl<=0
//     口径对偶）；
//   - 否则 = expireAt - now()，恒 > 0（命中即未过期；同锁内二次读时钟的
//     ns 级差若使剩余 ≤0，钳 1ns 保 ">0" 契约）。
//
// 锁形态与 get 同款（自加锁）；热路径纪律：命中路径零堆分配。
func (s *shard[K, V]) getWithTTL(key K, h uint64, now func() int64) (V, int64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.lookup(key, h, now, false)
	if !ok {
		var zero V
		return zero, 0, false
	}
	if e.expireAt == 0 {
		return e.value, 0, true
	}
	remain := e.expireAt - now()
	if remain <= 0 {
		remain = 1 // 同锁内二次读时钟的 ns 级漂移：钳 1ns
	}
	return e.value, remain, true
}

// peek 是 get 的 quiet 变体：与 get 经 lookup 三段同源（quiet=true），
// 读副作用（bpw 喂频、touchNode SLRU 维护、hits/misses 计数）全免；
// 惰性过期照常（reclaimIfExpired → accountRemoval(Expired)：totalCost
// 扣减、Expired 通知与计数照常）——"quiet 指读副作用豁免；过期回收照常"。
// 锁形态与 get 同款（自加锁）；命中路径零堆分配（与 get 同纪律）。
func (s *shard[K, V]) peek(key K, h uint64, now func() int64) (V, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.lookup(key, h, now, true)
	if !ok {
		var zero V
		return zero, false
	}
	return e.value, true
}

// containsKey 是 quiet 查找的布尔变体：与 peek 同一查找路径（lookup 三段
// 同源，quiet=true），锁内只读存在性——不读 e.value、不把 value 拷贝进
// 返回值（大 V 存在性检查免返回值拷贝成本）。quiet 契约同 peek（读副作用
// 豁免、过期回收照常）；自加锁；零堆分配。
func (s *shard[K, V]) containsKey(key K, h uint64, now func() int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.lookup(key, h, now, true)
	return ok
}

// set 以给定的过期时间与成本，在哈希 h 处为 key 存储 value。它返回成本
// 增量（新成本减去被其替换的条目的成本），供调用方同步 Cache.totalCost。
// 替换哈希槽位既涵盖真正的同键覆写，也涵盖 64 位碰撞（不同键；Set 覆盖
// 占用者）。
//
// 接线要点：
//   - 新 key 经 insertEntry 分配节点插入 window 头，并经 bpWrapper 喂频
//     （对齐准入观察口径——sketch increment 发生在写入/准入时）；
//     覆写复用原节点（unlink + 重插 window 头，idx 不变）且不喂频（覆写
//     非准入事件）；expireAt>0 且旧状态未被 ttlIdx 跟踪时才追加（跟踪判定
//     以节点"在池"标记为准——同 key TTL 刷新与 Set/SetWithTTL 交替都复用
//     既有池内槽位，禁止重复 append 无界污染抽样池；陈旧下标仍由 janitor
//     抽样惰性压实）；随后 maintain 以全局 sketch 频率执行 W-TinyLFU 准入
//     ——emit 在分片锁内被调（只做非阻塞操作）：accountRemoval 删除被淘汰
//     条目并经 owner 实时扣减全局 totalCost（无过渡偏差），同时投递 Evicted
//     通知并递增 evictions 计数。
//   - 覆写分支先经 reclaimIfExpired（惰性过期单一判定源）——命中"已过期
//     未回收"旧条目时不再归类 Replaced：语义下 SET 命中逻辑过期键 = 惰性
//     过期（Expired 记账，reclaim 内完成含 totalCost 扣减与通知投递）+
//     新 key 插入。过期命中因此落入下方 else 的新 key 路径：delta=cost
//     （旧成本已在 reclaim 内扣减，调用方按返回 delta 同步 totalCost 恰
//     一次）、insertEntry 重新分配节点（旧节点已随 removeAt 释放入
//     free-list，alloc LIFO 复用）、喂频按准入事件处理（过期旧值不构成
//     "覆写"）。Replaced 语义收窄为存活旧值的替换（含碰撞顶替）。
//     惰性时钟纪律不变：仅旧条目 expireAt!=0 时读钟，无 TTL 覆写零时钟
//     读取、零新增成本。
//   - 准入完成后若 budget>0，enforceBudget 经 budgetVictim 淘汰至
//     costSum 达标——estimate 模式做 window 尾 candidate vs main 冷端
//     victim 的频率比较（预算形态的 W-TinyLFU 准入即发生在此，maintain
//     的容量 1v1 在预算形态结构性不可达），nil 回退位置序
//     （probTail→protTail→winTail）；记账统一经 accountRemoval；
//     budget<=0 短路不执法。
func (s *shard[K, V]) set(key K, value V, h uint64, expireAt int64, cost int64, now func() int64) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	delta := cost
	var idx uint32
	// 仅准入事件在插入时喂频——全新 key（items 无此哈希槽位）与过期旧
	// 条目被 reclaim 后的重新插入（newKey 判定见下）；存活旧值的覆写
	// （含 64 位碰撞顶替与 nilIdx 哨兵补分配）非准入事件，不喂。
	newKey := false
	// 旧状态是否已被 ttlIdx 跟踪（"idx 已在 ttlIdx 池中"，而非"当前带
	// TTL"）。判定来源为节点的"在池"标记（ttlQueued）——旧的 expireAt!=0
	// 代理在交替 Set/SetWithTTL 下失真。nilIdx 哨兵条目无节点，视为未跟踪。
	ttlTracked := false
	if old, ok := s.items[h]; ok && !s.reclaimIfExpired(old.expireAt, old.idx, now) {
		delta = cost - old.cost
		// 覆写旧值 → Replaced 通知（锁内入队合法，非阻塞）。64 位碰撞
		// 被顶替的占用者同样按 Replaced 投递（Set 覆盖占用者，语义上即
		// "旧值被新值替换"）。本分支仅在旧条目存活（未过期）时到达——
		// 过期旧值已在上行条件内被 reclaimIfExpired 归类 Expired 并
		// 落入 else 新 key 路径。
		s.owner.notifyRemoval(old.key, old.value, RemovalCauseReplaced)
		// Replaced = 旧值被投递次数，与上方通知事件一一对应（含碰撞顶替）；
		// 与 notifier 是否装配解耦（计数与通知解耦）。
		s.replaced.Add(1)
		if old.idx != nilIdx {
			// 覆写：复用既有节点，重插 window 头（覆写视同新写入的 LRU 语义）。
			idx = old.idx
			s.lists.unlink(idx)
			s.lists.pushFront(segWindow, idx)
			// 以节点"在池"标记（ttlQueued）判定已被 ttlIdx 跟踪——旧口径
			// old.expireAt != 0 在交替 Set/SetWithTTL 下失真：无 TTL 覆写
			// 归零 expireAt 后旧槽位 stale 但仍在池中，切回 TTL 时被误判
			// "未跟踪"→ 同 idx 重复 append。槽位离池时由 ttl.go 的压实
			// 路径同步清位（clearTTLSlotMark）。nilIdx 哨兵无节点，视为
			// 未跟踪（下方局部变量保持 false）。
			ttlTracked = s.lists.slab[old.idx].ttlQueued
		} else {
			// nilIdx 哨兵（存量/白盒注入条目，无节点）：补分配新节点。
			idx = s.insertEntry(h)
		}
	} else {
		// 全新 key，或命中已过期未回收旧条目（reclaim 已完成 Expired
		// 记账与 totalCost 扣减）——按新 key 路径插入：delta=cost、
		// insertEntry 重新分配节点、newKey=true 喂频按准入事件。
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
		// 登记槽位所有权——此后覆写（含 Set 归零 TTL 再切回）凭此免重复
		// append；槽位被抽样/压实移除或节点死亡时清除（ttl.go 的
		// clearTTLSlotMark / evict.go 的 release）。expireAt==0 的覆写
		// 不清位：stale 槽位仍在池中，条目切回 TTL 时旧槽位复活
		// （ttlEntryAt 重新判 live），复用即正确语义。
		s.lists.slab[idx].ttlQueued = true
	}
	// 候选频率自举：新 key 插入喂频必须先于同轮 maintain，保证候选的频率
	// 观察进入缓冲（攒满 64 批量重放全局 sketch）。否则频率观察仅来自成员
	// 命中——新候选在 window 短暂停留期内几乎拿不到命中（estimate≈0），
	// main 满后 1v1 平局即拒 → main 化石化。bpw.record 全程零分配、不触
	// 达全局结构（热路径纪律）；Get 命中路径的 record 保持不变。
	if newKey {
		s.bpw.record(h, s.sk)
	}
	s.lists.maintain(s.sk.estimate, func(victim uint32) {
		// emit 在分片锁内被调，禁止阻塞：accountRemoval 只做反查删除、
		// 原子扣减与非阻塞通知入队（记账以 removeAt 实际成功为条件）。
		s.accountRemoval(victim, RemovalCauseEvicted)
	})
	// 预算执法：cost 记账后若本分片 costSum 超预算，循环经 budgetVictim
	// 淘汰至达标——estimate seam 与上方 maintain 同源（s.sk.estimate）：
	// 频率比较（candidate=window 尾 vs victim=main 冷端，严格高者存活、
	// 平局拒绝 candidate）使预算形态的频率准入真实生效。budget<=0
	// （MaxCost 未设置）时短路。记账经 accountRemoval 内联于分片方法——
	// set 路径零函数值堆分配（方法值不逃逸）。仅执法本分片，禁止跨分片遍历。
	if s.budget > 0 {
		s.enforceBudget(s.budget, s.sk.estimate)
	}
	return delta
}

// enforceBudget 在持有 s.mu 的前提下循环淘汰，直到本分片 costSum 不再超过
// budget。每轮经 lists.budgetVictim 挑选牺牲者（estimate 模式做 window 尾
// candidate vs main 冷端 victim 的 W-TinyLFU 频率比较，estimate 严格高者
// 存活、平局拒绝 candidate；estimate==nil 回退位置序
// probTail→protTail→winTail，LRU 回退语义冻结）。estimate seam 与 set
// 路径喂给 maintain 的同源（s.sk.estimate，nil=LRU 回退）。victim 为 nilIdx
// （三段全空）或 accountRemoval 的 removeAt 反查失败（陈旧下标，安全返回
// false）即 break——这是防死循环的收敛护栏，即使单条 cost 超预算也能收敛
// （先逐旧条目、再逐自身、终至空）。记账（totalCost 扣减/Evicted 通知/
// evictions 计数）统一由 accountRemoval 在分片锁内完成（入队非阻塞）。
// estimate 函数值全程不逃逸（与 maintain 的 estimate/emit 同款栈上闭包
// 形态，set 路径零分配保持）。调用方（set）必须已持有 s.mu。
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

// accountRemoval 尝试移除下标 idx 处的条目并完成移除后的统一记账：
// removeAt（成功才继续；items 删除、costSum 扣减与节点释放由其完成）→
// 全局 totalCost 扣减（经 owner 回指针，两层成本实时一致）→ 移除通知
// 投递（锁内入队合法，非阻塞——既有契约例外，回调仅在 consumer goroutine
// 执行）→ cause ∈ {Evicted, Expired} 时计入 Evictions（所有被逐 cause 的
// 总数；Deleted/Replaced 不属被逐，不计数）。
// 五个调用点（get 惰性过期 / set 准入 emit / enforceBudget 预算执法 /
// janitor 抽样过期 / memPressureEvict 内存压力回收）共用本函数，记账一律
// 以实际移除为条件——removeAt 失败（陈旧下标/nilIdx 哨兵/已释放节点）时
// 零记账、零通知。Delete/覆写（del/set 的 Deleted/Replaced 路径）不经本
// 函数，语义不变。调用方必须已持有 s.mu。
func (s *shard[K, V]) accountRemoval(idx uint32, cause RemovalCause) (entry[K, V], bool) {
	e, ok := s.removeAt(idx)
	if !ok {
		return e, false
	}
	s.owner.totalCost.Add(-e.cost)
	s.owner.notifyRemoval(e.key, e.value, cause)
	if cause == RemovalCauseEvicted || cause == RemovalCauseExpired {
		s.evictions.Add(1)
		// 分因计数：既有 evictions 加法点零改动，追加一因一计数器；
		// removeAt 失败已在上方早返回（以实际移除为条件）。
		// 恒等式 Evictions == Evicted + Expired 锁内严格成立。
		if cause == RemovalCauseEvicted {
			s.evicted.Add(1)
		} else {
			s.expired.Add(1)
		}
	}
	return e, true
}

// del 移除在哈希 h 处属于 key 的条目。它返回被移除条目的成本以及是否
// 确有移除发生，供调用方同步 Cache.totalCost。被其他键占据的槽位（碰撞）
// 保持原样、不受触碰。移除记账收敛于 removeDeleted（与 DeleteFunc 的
// rangeEntries 删除路径同源）。
//
// 除删除 items 与扣减 costSum 外，同步释放 slab 节点（死亡标记+身份清零
// +入 free-list）——否则已删条目的节点永久滞留链表、泄漏容量。ttlIdx 不
// 在此维护：陈旧下标由 janitor 抽样时压实。
//
// 增加 now 参数——命中"已过期未回收"条目时先经 reclaimIfExpired（惰性
// 过期单一判定源）：归类 Expired（记账已在 reclaim 内完成，含 totalCost
// 扣减与通知投递），按"不存在"返回 (0,false)——调用方据返回值同步
// totalCost，故 reclaim 分支必须返 0 防二次扣减。惰性时钟纪律不变：仅
// expireAt!=0 时读钟，无 TTL 条目的 Delete 零时钟读取、零新增成本。
func (s *shard[K, V]) del(key K, h uint64, now func() int64) (int64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.items[h]
	if !ok || e.key != key {
		return 0, false
	}
	if s.reclaimIfExpired(e.expireAt, e.idx, now) {
		return 0, false // 已过期：Expired 记账已在 reclaimIfExpired 内完成，按"不存在"返回
	}
	s.removeDeleted(h, e)
	return e.cost, true
}

// removeDeleted 完成显式移除（Deleted cause）的全部锁内记账——del 与
// rangeEntries(deleteMode) 共用的单一记账源（DeleteFunc 的移除复用 del
// 的内部记账形态，禁止复制记账路径）：items 删除 + costSum 扣减 + 淘汰
// 节点释放（nilIdx 哨兵无节点可释放；release 幂等并复位 ttlQueued——stale
// 槽位由 janitor 压实）+ OnRemoved(Deleted) 通知入队 + deleted 计数。
//
// deleted 为显式删除成功移除计数（不存在/碰撞由调用方早返回，零计数）。
// DeleteFunc 的移除复用本计数器（与 Delete 同语义）。全局 totalCost 扣减
// 由调用方完成：del 经返回值交 Cache.Delete 锁外扣减；rangeEntries 锁内
// 经 owner 扣减（分片层记账形态与 accountRemoval 同款——DeleteFunc 是锁内
// 单遍历，无 Cache 层逐条往返）。
//
// ⚠ 锁形态：调用方必须已持有 s.mu（del 自加锁后调用；rangeEntries 由
// Cache 层持锁调用）。
func (s *shard[K, V]) removeDeleted(h uint64, e entry[K, V]) {
	delete(s.items, h)
	s.costSum -= e.cost
	if e.idx != nilIdx {
		s.lists.release(e.idx) // release 幂等；nilIdx 哨兵条目无节点可释放
	}
	s.owner.notifyRemoval(e.key, e.value, RemovalCauseDeleted) // 锁内入队合法（非阻塞）
	s.deleted.Add(1)
}

// rangeEntries 是 Range/DeleteFunc 共享的单遍历骨架（逐分片锁内回调）：
// 分片锁内一次遍历 items，未过期条目以 (key, value 拷贝) 交付 f。Go map
// range 由运行时保 resize 安全；本函数全程在分片锁内执行，本分片无并发
// 修改。
//
//   - deleteMode=false（Range）：f 返回 false → 立即结束遍历并返回 false
//     （早停信号由 Cache 层跨分片传递——停止整个迭代，sync.Map.Range
//     惯例）；返回 true → 继续。
//   - deleteMode=true（DeleteFunc）：f 返回 true → 回调返回后、同分片
//     锁内就地删除（无 TOCTOU），记账与 del 同源（removeDeleted + 锁内
//     totalCost 扣减）；f 返回 false → 仅不删除，无早停语义，恒返回 true。
//   - 过期条目：跳过回调 + 惰性回收照常（reclaimIfExpired →
//     accountRemoval(Expired)：计 Expired 不计 Deleted；与 quiet 的过期
//     跳过同源件，无第三份过期判定）。
//   - quiet 语义：遍历全程不喂频、不动 SLRU、不计 hits/misses。
//
// ⚠ 锁形态：自身不加锁，调用方（Cache.walkShard）必须已持有 s.mu。
// f 在分片锁内执行：禁止重入（调用本 Cache 任何方法即死锁——分片锁非
// 重入）、必须短小（O(1) 量级；长耗时逻辑须把 key/value 拷出后在遍历
// 返回后处理）——文档契约，不做运行时检测。
func (s *shard[K, V]) rangeEntries(f func(key K, value V) bool, deleteMode bool, now func() int64) bool {
	for h, e := range s.items {
		if s.reclaimIfExpired(e.expireAt, e.idx, now) {
			continue // 过期：跳过回调，回收记账已在 reclaimIfExpired 完成
		}
		if deleteMode {
			if f(e.key, e.value) {
				s.removeDeleted(h, e)
				s.owner.totalCost.Add(-e.cost) // 锁内扣减：分片层记账形态与 accountRemoval 同款
			}
			continue
		}
		if !f(e.key, e.value) {
			return false // 早停：f 返回 false，终止整个迭代（Cache 层跨分片传递）
		}
	}
	return true
}

// expire 为在哈希 h 处属于 key 的条目设置 TTL（滑动过期续期——锁内原子
// 读改写，消除 Get+Set 覆写续期的间隙竞态与大 V 值拷贝/Replaced 通知
// 噪声，对齐 Redis PEXPIRE 语义）。expireAt 传 0 表示转为永不过期。
// 返回 key 存在且未过期（即 TTL 已生效）与否。
//
// ⚠ 锁形态：调用方必须已持有 s.mu（Cache.Expire 锁内调用），本方法自身
// 禁止加锁。
//
// 契约：
//   - 不存在/哈希碰撞（槽位被其他键占据）→ false，槽位不受触碰；
//   - 已过期 → 与 Get 同款惰性过期：accountRemoval(Expired) 记账照常
//     （totalCost 扣减 + Expired 通知 + Evictions 计数），但 Expire 非
//     读操作——不计 hits/misses，返回 false；
//   - 命中未过期 → 只改 expireAt：值/cost 不动（totalCost 不变）、不喂
//     频、不动 SLRU 位置、不发任何通知；
//   - ttlIdx 登记复用 set 路径既有接线：判定来源唯一 = 节点的 ttlQueued
//     "在池"标记——未跟踪且 expireAt>0 → append + 置位；已跟踪 → 只改
//     expireAt，禁止重复 append（旧槽位复活复用即正确语义）；expireAt==0
//     → 归零（ttlQueued 保留，池中旧槽位转 stale 由 janitor 惰性压实）。
//     禁止另造 expireAt!=0 代理判定。nilIdx 哨兵条目（白盒注入，无节点）
//     视为未跟踪，按 set 同款接线补分配节点，维持"带 TTL 条目必有节点、
//     可登记入池"不变量。
func (s *shard[K, V]) expire(key K, h uint64, expireAt int64, now func() int64) bool {
	e, ok := s.items[h]
	if !ok || e.key != key {
		return false
	}
	if s.reclaimIfExpired(e.expireAt, e.idx, now) {
		// 已过期：惰性移除记账照常（与 lookup 的过期分支同源件
		// reclaimIfExpired），但不计 hits/misses——Expire 非读操作。
		return false
	}
	if expireAt == 0 {
		// ttl<=0 → 转永不过期：expireAt 归零、ttlQueued 保留（槽位所有权
		// 不丢，与"无 TTL Set 覆写"完全同构）。
		e.expireAt = 0
		s.items[h] = e
		return true
	}
	if e.idx == nilIdx {
		e.idx = s.insertEntry(h) // nilIdx 哨兵：补分配节点（set 同款接线）
	}
	if !s.lists.slab[e.idx].ttlQueued {
		s.ttlIdx = append(s.ttlIdx, e.idx)
		s.lists.slab[e.idx].ttlQueued = true // 登记槽位所有权
	}
	e.expireAt = expireAt
	s.items[h] = e
	return true
}

// clear 清空本分片的全部条目，返回被清掉的成本和（供调用方对全局
// totalCost 做一次性扣减——每分片恰一次 Add，禁止逐键 Add）。
//
// ⚠ 锁形态：调用方必须已持有 s.mu，本方法自身禁止加锁——del 是自加锁
// 形态（s.mu.Lock 在方法内），clear 是外持锁形态，照搬 del 的加锁方式
// 会与外层持锁双重加锁死锁（分片锁非重入）。
//
// 契约（对齐 Redis FLUSHDB 语义）：
//   - 遍历 items，对持有节点（idx != nilIdx）的条目逐一 lists.release：
//     幂等、身份清零、ttlQueued 复位（节点失去 ttlIdx 槽位所有权）、
//     入 free-list——容量完整回收，后续写入全部复用；nilIdx 哨兵条目
//     （白盒注入/存量，无节点）跳过，其成本随 costSum 归零一并清掉。
//   - 内建 clear(s.items) 清空映射并保留容量（Go 1.26）；costSum 归零；
//     ttlIdx 截零长（保留底层数组——陈旧槽位已随 release 失去所有权，
//     janitor 压实路径对空池天然空转）；ttlCompactWatermark 归零
//     （摊销水位是条目世代派生状态，Clear 前的高水位会使新一代 ttlIdx
//     池的压实触发线虚高——归零语义 ="无压实记录"，触发线回到绝对阈值；
//     staleEMA 不归零，其衰减由新 TTL 条目的抽样证据驱动）。
//   - 不投递通知、不触碰任何计数器（hits/misses/evictions）、不触碰
//     sketch/bpw（频率是访问历史而非条目数据）。
func (s *shard[K, V]) clear() int64 {
	freed := s.costSum
	for _, e := range s.items {
		if e.idx != nilIdx {
			s.lists.release(e.idx)
		}
	}
	clear(s.items)
	s.costSum = 0
	s.ttlIdx = s.ttlIdx[:0]
	s.lists.ttlCompactWatermark = 0 // 压实水位随条目世代重置
	return freed
}
