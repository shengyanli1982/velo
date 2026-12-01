package cache

import (
	"math"
	"unsafe"
)

// nilIdx 是 slab 下标的哨兵值，表示“无节点”：空段的头/尾、free-list 终点、
// 未入链节点的 prev/next 均以其标记；entry.idx 在未接线淘汰结构期间亦为
// nilIdx。数值上等同 M1 存储层使用的 ^uint32(0) 字面量。
const nilIdx = ^uint32(0)

// 段枚举与死亡标记（docs/07 §3 A3 混合布局）。segFree=3 是脱链路径
// （unlink/maintain 先摘链后 emit）施加的死亡标记：标识节点不在任何段中、
// 身份（keyHash）保留供 removeAt 反查；segReleased=4 是 release 专属的
// 已释放终态（身份清零、已入 free-list）。两者同为 T5 janitor 抽样识别
// 陈旧下标的依据（CR-4；ttlEntryAt 判活以 segment >= segFree 拒绝）。
const (
	segWindow    uint8 = iota // window LRU（~1% 容量）：新键暂存段
	segProbation              // main 试用段（~20%）：准入后的缓冲段
	segProtected              // main 保护段（~80%）：晋升后的热键段
	segFree                   // 脱链死亡标记：不属于任何段，身份保留（已摘链未释放）
	// segReleased 是已释放死亡标记（CARRY-P2-A 修复 2026-11-30，第 1 轮
	// P2-A 方案）：release 终态，身份已清零。修复前"已释放"复用 segFree
	// 并靠 keyHash==0 与"已摘链未释放"区分——而 keyHash==0 是合法哈希值
	// （xxhash64 可为 0，~2^-64），哨兵重载使零哈希节点摘链后被 removeAt/
	// release 幂等判定误判为已释放（僵尸条目 + 节点泄漏，探针 R4/D2 复现）。
	// segment 为 uint8，新增枚举值由 _pad 吸收——evictNode 24B 编译期尺寸
	// 断言不变。
	segReleased // 已释放死亡标记：身份清零、已入 free-list（release 专属）
)

// evictNodeSize 是 evictNode 的精确字节尺寸，由下方编译期断言与
// evict_test.go 的运行期复测共同保障。
//
// 偏差记录（已上报 Orchestrator 裁决）：docs/05 §2.4 尺寸表声称 16B，其
// 算术漏算了 segment(1B)+_pad(3B)——keyHash(8)+prev(4)+next(4)+segment(1)
// +pad(3)=20B 原始数据，按 uint64 的 8 字节对齐后为 24B（Go 1.26
// amd64/arm64 实测；去除 _pad 或调整字段顺序仍为 24B，32 位平台为 20B）。
// 在 CR-2 字段列表一字不差的前提下 16B 物理不可达；本常量钉住实测值，
// 对 NFR-4 元数据开销的影响由 G2 实测复核（Task 6
// BenchmarkMetadataOverhead）裁决。
const evictNodeSize = 24

// evictNode 是零指针淘汰节点（docs/05 §2.4 推荐方案）：全部链接以 slab
// 下标表达、不含任何指针，GC 无需扫描 slab 内部（NFR-5、docs/05 §3 R2/R3）。
// keyHash 存完整 64 位哈希——既供 sketch 频率查询（T5 接线），也供
// removeAt 反查 items[h]（D-1=变体 B 的 idx→K/V 反查通道）。
type evictNode struct {
	keyHash   uint64 // xxhash64(key) 全值：频率比较与反查删除
	prev      uint32 // 前驱 slab 下标；nilIdx = 段头
	next      uint32 // 后继 slab 下标；nilIdx = 段尾；释放后复用为 free-list 链接
	segment   uint8  // 所在段；segFree = 已脱链（身份保留）；segReleased = 已释放（身份清零）
	ttlQueued bool   // idx 是否在 ttlIdx 池中持有槽位（P1-1，见 set 的接线注释）
	//lint:ignore U1000 显式对齐填充，保证 evictNode 尺寸确定性（占住尾部，避免编译器插入不可见填充）
	_pad [2]byte
}

// 编译期断言：evictNode 必须恰为 evictNodeSize 字节。任何改变节点尺寸的
// 字段修改都会在此处以“负长度数组”编译失败，防止内存布局静默漂移。
// unsafe 在本文件中的唯一用途即此尺寸断言（无内存重解释）；slab 的零指针
// 性质由 evictNode 字段列表全为整数/数组类型保证。
var (
	_ [evictNodeSize - unsafe.Sizeof(evictNode{})]byte
	_ [unsafe.Sizeof(evictNode{}) - evictNodeSize]byte
)

// evictLists 是单分片持有的淘汰链表组：slab 数组 + free-list +
// window/probation/protected 三段侵入式双链（uint32 下标链表，零指针）。
// 非并发安全——由所属 shard 的 mutex 统一保护。
type evictLists struct {
	slab                                                     []evictNode // 节点数组：下标即地址；按需 append 增长，不预分配全量
	freeHead                                                 uint32      // free-list 头（复用 node.next 作单链）；nilIdx = 无空闲节点
	winHead, winTail, probHead, probTail, protHead, protTail uint32
	winLen, probLen, protLen                                 uint32
	winCap, probCap, protCap                                 uint32

	// ttlCompactWatermark 是 ttlIdx 全量压实的摊销水位（R2-P1-A 修复
	// 2026-11-30：摊销水位替代绝对阈值）：存 2×上次压实结果的 live 数，
	// 触发线 = max(ttlIdxCompactThreshold, 本值)；零值 = 尚无压实记录，
	// 触发线即阈值（与修复前行为逐槽一致，无需构造器初始化）。落点偏差
	// 记录（Orchestrator 追认 2026-11-30）：本字段是 per-shard 的 TTL 状态，按
	// 审查报告最小方案应落在 shard 结构体（与 ttlIdx/ttlSweep 相邻）；
	// 因 W10a scope 冻结 shard.go，寄宿于与 shard 1:1 生命周期、恒非 nil、
	// 同受 shard.mu 保护的 evictLists——读写点仅在 ttl.go 的 sampleTTL/
	// compactTTLIdx（分片锁内冷路径），淘汰链表逻辑不触碰本字段。
	ttlCompactWatermark int
}

// newEvictLists 创建总节点容量为 capacity 的空淘汰链表：段容量按
// window 1% / probation 20% / protected 80% 分派（I-2、docs/07 §3）。
// slab 不预分配，由 alloc 按需增长。注意：uint32 零值 0 是合法 slab
// 下标，因此全部头/尾/freeHead 必须显式初始化为 nilIdx。
//
// 段容量下限带（P1-B 修复 + R2-P1-B 余量分配，裁决 2026-11-30）：
// capacity ∈ [1,99] 时 capacity/100 整除归零——旧行为三段全 0 → maintain
// 的"main 未满直接准入"恒假 → 缓存退化为恰 1 条目 + Evicted 通知风暴；
// 第 1 轮下限修复把三段抬到 1/1/1，但 [4,99] 带容量余量仍全丢（MaxCost=50
// 只持 3 条目）。现行语义：win/prob 取下限 1，余量全归 protected——
// [4,99] 带三段和 == capacity；[1,3] 带 protected 亦取下限 1（三段和 3 >
// capacity 的极小容量语义，条目数由预算执法收敛到 min(写入, budget)）。
// capacity >= 100 的整除公式一字不变（H1 门禁/大容量行为零漂移）；
// capacity == 0 保持全 0（白盒构造 newTestLists 的显式段容量依赖此中性
// 起点）。
func newEvictLists(capacity uint32) *evictLists {
	var winCap, probCap, protCap uint32
	if capacity > 0 {
		// 先除后乘：capacity/100*80 可避免 capacity 接近 MaxUint32 时
		// capacity*80 的 uint32 溢出；max 下限只抬升小容量段，不改变
		// capacity>=100 的派生结果。
		winCap = max(1, capacity/100)
		probCap = max(1, capacity/100*20)
		if capacity < 100 {
			// R2-P1-B 修复 2026-11-30（裁决：余量分配）：win/prob 在
			// 下限带恒为 1，余量全归 protected；capacity<=win+prob（即
			// [1,3] 带）时 protected 取下限 1——以 capacity > win+prob
			// 守卫减法，防 uint32 下溢。
			protCap = 1
			if capacity > winCap+probCap {
				protCap = capacity - winCap - probCap
			}
		} else {
			protCap = max(1, capacity/100*80)
		}
	}
	return &evictLists{
		freeHead: nilIdx,
		winHead:  nilIdx,
		winTail:  nilIdx,
		probHead: nilIdx,
		probTail: nilIdx,
		protHead: nilIdx,
		protTail: nilIdx,
		winCap:   winCap,
		probCap:  probCap,
		protCap:  protCap,
	}
}

// defaultEvictCapacity 是 MaxCost 未设置时的默认淘汰节点总容量（I-2：
// docs/05 百万 key 规格）。内部常量，不暴露进 Options（铁律 #6）。
const defaultEvictCapacity = 1 << 20

// deriveCapacity 由容量口径推导淘汰节点总容量（I-2 规则）：口径 >0 时
// 以其为代理（cost≈条数的典型场景）；否则取 defaultEvictCapacity；超出
// uint32 表示范围时钳制为 MaxUint32（截断保护；口径 <0 统一走默认）。
// I-2 补裁决（2026-11-30）后生产 New 传入的是每分片口径：MaxCost>0 →
// 每分片预算 budget；MaxCost=0 → 由 New 以 deriveCapacity(0)/shards 均分
// （函数本体语义不变，改变的是调用方的传参口径）。
func deriveCapacity(maxCost int64) uint32 {
	if maxCost <= 0 {
		return defaultEvictCapacity
	}
	if maxCost > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(maxCost)
}

// alloc 分配一个携带 keyHash 的节点并返回其 slab 下标：优先从 free-list
// 弹出（LIFO 复用已释放槽位），否则 append 增长 slab（下标即身份，重分配
// 不影响既有下标有效性）。返回节点为中性态（segment=segFree、
// prev/next=nilIdx），须经 pushFront 指定段后才正式入链。
func (l *evictLists) alloc(keyHash uint64) uint32 {
	if l.freeHead != nilIdx {
		idx := l.freeHead
		l.freeHead = l.slab[idx].next // 先捕获 free-list 链接再改写节点（slab 纪律）
		n := &l.slab[idx]
		n.keyHash = keyHash
		n.prev = nilIdx
		n.next = nilIdx
		n.segment = segFree
		n.ttlQueued = false // P1-1：free-list 复用复位在池标记（release 已清，防御性兜底）
		return idx
	}
	l.slab = append(l.slab, evictNode{
		keyHash: keyHash,
		prev:    nilIdx,
		next:    nilIdx,
		// 必须显式置中性态：segment 零值为 segWindow(0)，会伪装成“在链”。
		segment: segFree,
	})
	return uint32(len(l.slab) - 1)
}

// release 释放节点 idx：摘链 + 清零身份字段（keyHash=0、segment=
// segReleased）+ 入 free-list。清零身份防陈旧下标误用（注入的 slab 治理
// 纪律）；对已释放节点（segReleased）重复 release 为空操作（幂等），防止
// free-list 二次入链成环。释放态判定只认 segReleased、不再依赖 keyHash==0
// （CARRY-P2-A 修复 2026-11-30：零哈希是合法值，旧判定 `segFree &&
// keyHash==0` 与之重载，零哈希节点摘链后会被误判为已释放而泄漏）。
func (l *evictLists) release(idx uint32) {
	n := &l.slab[idx]
	if n.segment == segReleased {
		return // 已处于释放态（segReleased 终态）
	}
	l.unlink(idx)
	n.keyHash = 0
	n.segment = segReleased // unlink 只到 segFree（身份保留）；release 施加已释放终态
	n.ttlQueued = false     // P1-1：节点死亡即失去 ttlIdx 槽位所有权（stale 槽位由 janitor 压实回收）
	n.prev = nilIdx
	n.next = l.freeHead // free-list 复用 next 字段作单链
	l.freeHead = idx
}

// unlink 将 idx 从所在段链表摘除：修补前驱/后继链接、递减段长度，并统一
// 施加 segFree 死亡标记；keyHash 等身份字段保留——maintain“先摘链后
// emit”的产物仍需凭 keyHash 供 removeAt 反查。对已脱链（segFree）与已
// 释放（segReleased）节点幂等——后者是 R4-P3-2 修复（2026-12-01）：
// 已释放节点的 next 字段已被 free-list 复用为单链，误摘会把 free-list
// 链接当段链修补（切断链 + 终态降级 → 二次 release 自环），故与 release
// 的幂等判定同口径一并拒绝。
func (l *evictLists) unlink(idx uint32) {
	n := &l.slab[idx]
	if n.segment == segFree || n.segment == segReleased {
		return // 已脱链（含 alloc 后未入链的中性态节点与重复调用）或已释放（free-list 单链态，R4-P3-2）
	}
	seg := n.segment
	if n.prev == nilIdx {
		l.setHead(seg, n.next) // n 为段头：后继接任
	} else {
		l.slab[n.prev].next = n.next
	}
	if n.next == nilIdx {
		l.setTail(seg, n.prev) // n 为段尾：前任接任
	} else {
		l.slab[n.next].prev = n.prev
	}
	l.decLen(seg)
	n.prev = nilIdx
	n.next = nilIdx
	n.segment = segFree
}

// pushFront 将 idx 插入段 seg 头部并指定段标记。idx 必须已处于脱链态
// （alloc 后的中性态或 unlink 之后）；对仍在链节点直接 push 会破坏链接
// 与长度记账，调用方（insertEntry/maintain/onAccess）负责先摘链。
func (l *evictLists) pushFront(seg uint8, idx uint32) {
	n := &l.slab[idx]
	oldHead := l.head(seg)
	n.segment = seg
	n.prev = nilIdx
	n.next = oldHead
	if oldHead != nilIdx {
		l.slab[oldHead].prev = idx
	} else {
		l.setTail(seg, idx) // 空段：头尾同为自身
	}
	l.setHead(seg, idx)
	l.incLen(seg)
}

// back 返回段 seg 的尾部下标（LRU 端）；空段或非法段返回 nilIdx。
func (l *evictLists) back(seg uint8) uint32 {
	switch seg {
	case segWindow:
		return l.winTail
	case segProbation:
		return l.probTail
	case segProtected:
		return l.protTail
	default:
		return nilIdx
	}
}

// onAccess 在访问命中后更新节点的 LRU/SLRU 位置（docs/07 §3）：
//   - window：重插 window 头部（维护段内 LRU 序）；
//   - probation：晋升 protected 头部；protected 因此超容时，将其尾部
//     降级到 probation 头部（降级节点近期被访问过，置于 MRU 端避免
//     立刻作为 probTail 被牺牲）；
//   - protected：重插 protected 头部；
//   - segFree/segReleased：死亡节点（陈旧下标），静默忽略（switch 无 case）。
//
// P3-1 修复（2026-12-01）：头部加 nilIdx/越界守卫（与 removeAt/ttlEntryAt
// 同口径）——防御口径对齐，白盒注入的非法下标静默忽略而非 panic。
func (l *evictLists) onAccess(idx uint32) {
	if idx == nilIdx || idx >= uint32(len(l.slab)) {
		return // 非法下标：早返回（防御口径与 removeAt/ttlEntryAt 一致）
	}
	switch l.slab[idx].segment {
	case segWindow:
		l.unlink(idx)
		l.pushFront(segWindow, idx)
	case segProbation:
		l.unlink(idx)
		l.pushFront(segProtected, idx)
		if l.protLen > l.protCap {
			demoted := l.protTail
			l.unlink(demoted)
			l.pushFront(segProbation, demoted)
		}
	case segProtected:
		l.unlink(idx)
		l.pushFront(segProtected, idx)
	}
}

// maintain 在 window 超容时执行 W-TinyLFU 准入/淘汰（docs/07 §3 流程图）。
// 这是 H1 回退预案的唯一 seam（铁律 #8）：estimate==nil 即退化为纯 LRU
// 模式，公开 API 不变；LRU 模式语义已冻结，禁止改动。
//
// 每轮流程：candidate = window 尾；
//   - estimate==nil（LRU 模式）：candidate 无条件入 probation 头，
//     probation 超容则 emit 其尾部；
//   - estimate 模式（G2 修正，Caffeine/W-TinyLFU 标准准入语义）：
//   - main（probation+protected）未满：candidate 直接入 probation 头，
//     不做频率比较、不 emit——填充期无淘汰，否则 main 永远填不满；
//   - main 已满（probLen+protLen >= probCap+protCap）：victim =
//     probation 尾；victim==nilIdx（纯防御分支：段容量下限保证生产装配下
//     main 满时 probation 非空，见下方行内注释）按冷启动直接准入；否则
//     estimate(candidate) > estimate(victim) 时准入 candidate 入 probation
//     头并 emit victim，否则（含平局）拒绝并 emit candidate。
//
// 循环直至 winLen<=winCap。纪律：先摘链后 emit（回调期间三段不变量保持
// 完整）；emit 在分片锁内被调，实现方不得阻塞。
//
// 与 budgetVictim 的 seam 分工（裁决 A · 2026-11-30）：本函数的 1v1 频率
// 准入仅在容量形态（MaxCost=0 默认容量 / 小预算下限带）触发——预算形态
// （MaxCost>0）下 enforceBudget 每次 set 后钳制 total<=budget，1v1 的前置
// 条件（mainLen>=mainCap 且 winLen>winCap，即 total >= mainCap+winCap+1
// ≈ 1.01C+1 > budget）结构性不可达（W7 证明，详见 budgetVictim 注释）；
// 预算形态的频率准入由 budgetVictim（enforceBudget 循环）承担。两 seam
// 共用同一 estimate 参数形态（nil=LRU 回退，铁律 #8），平局拒绝语义一致。
func (l *evictLists) maintain(estimate func(uint64) uint8, emit func(idx uint32)) {
	for l.winLen > l.winCap {
		candidate := l.winTail
		l.unlink(candidate)

		if estimate == nil {
			// LRU 回退模式（docs/04 §4 预案开关）：语义冻结（H1 seam）。
			l.pushFront(segProbation, candidate)
			for l.probLen > l.probCap {
				victim := l.probTail
				l.unlink(victim)
				emit(victim)
			}
			continue
		}

		// main 未满 → 直接准入，不做频率比较（G2 修正：旧实现总是 1v1，
		// 平局拒绝导致填充期候选被持续淘汰、main 永远填不满）。
		if l.probLen+l.protLen < l.probCap+l.protCap {
			l.pushFront(segProbation, candidate)
			continue
		}

		// main 已满 → candidate vs probation 尾 victim 频率 1v1。
		victim := l.back(segProbation)
		if victim == nilIdx {
			// 纯防御分支（P2-B 注释修正）：newEvictLists 的段容量下限保证
			// capacity>0 时 probCap>=1，onAccess 保证 protLen<=protCap，
			// 故 main 满时 probLen>=probCap>=1、probation 必非空——生产
			// 装配下本分支不可达，仅白盒显式置 probCap=0 的构造可触达
			// （旧注释"理论上不可达"在 capacity<100 整除归零带内曾经常达，
			// 系 P1-B 缺陷的表象，已随下限修复消除）；按冷启动直接准入。
			l.pushFront(segProbation, candidate)
			continue
		}
		if estimate(l.slab[candidate].keyHash) > estimate(l.slab[victim].keyHash) {
			l.unlink(victim)
			l.pushFront(segProbation, candidate)
			emit(victim)
		} else {
			emit(candidate) // 已摘链、keyHash 保留，removeAt 可正常反查
		}
	}
}

// pickBudgetVictim 返回预算淘汰的牺牲者下标（docs/07 §6）：按
// probTail → protTail → winTail 顺序，优先淘汰 main 冷端、保护 window
// 新条目；三段全空返回 nilIdx。仅挑选不摘链——实际删除由调用方经
// removeAt 执行。消费方（W8a 裁决 A 后）：memPressureEvict 内存压力回收
// （memlimit.go，位置序即其冻结语义）与 budgetVictim 的回退分支；
// enforceBudget 已改经 budgetVictim 频率比较挑选。
func (l *evictLists) pickBudgetVictim() uint32 {
	if l.probTail != nilIdx {
		return l.probTail
	}
	if l.protTail != nilIdx {
		return l.protTail
	}
	return l.winTail // window 亦空时即 nilIdx
}

// budgetVictim 返回预算执法（enforceBudget）的牺牲者下标。
//
// 裁决 A · 2026-11-30：预算执法接入 W-TinyLFU 频率比较，与 Caffeine 语义
// 对齐，使生产默认形态（MaxCost>0）下频率准入真正生效。
//
// 背景（W7 不可达性证明摘要）：预算形态下 maintain 的容量 1v1 频率准入
// 结构性不可达——1v1 需 mainLen>=mainCap 且 winLen>winCap 同时成立，即
// total >= mainCap+winCap+1 ≈ 1.01C+1 > budget；而 enforceBudget 每次 set
// 后钳制 total<=budget。修复前 sketch.estimate 的全库唯一消费点（maintain
// 1v1）在预算形态成死代码，sketch 喂频沦为纯开销，命中率退化为分段 LRU 级
// （预算形态 H1 认证修复前仅 +1.16pp < +2pp 门禁，TestH1GateBudgetForm
// RED 实证）。
//
// 挑选规则：
//   - estimate==nil（LRU 回退 seam，铁律 #8，语义冻结）或 winLen==0：
//     委托 pickBudgetVictim 位置序（probTail→protTail→winTail；三段全空
//     返回 nilIdx，收敛护栏由调用方处理）；
//   - winLen>0 且 main 非空：candidate=winTail、victim=probTail（probation
//     空则 protTail）；estimate(candidate.keyHash) > estimate(victim.keyHash)
//     严格大于才返回 victim，否则（含平局）返回 candidate——平局拒绝语义
//     与 maintain 容量 1v1（下方 estimate 分支）一致；
//   - main 空：返回 winTail（唯一可挑段，不做频率查询）。
//
// 与 maintain 的 seam 分工：两者共用同一 estimate 参数形态（nil=LRU 回退）。
// maintain 承担容量形态（MaxCost=0 默认容量/小预算下限带）的 window 溢出
// 1v1 准入；budgetVictim 承担预算形态（MaxCost>0）执法循环的 1v1 频率
// 比较——预算钳制使 maintain 的 1v1 前置条件在预算形态永假（上方证明）。
// 仅挑选不摘链——实际删除由调用方经 accountRemoval 执行。频率比较复用
// evictNode.keyHash（一次哈希双用，禁止二次全串哈希）；本函数在分片锁内
// 被调，estimate 为纯原子读（sketch 并发契约），不引入新锁序。
func (l *evictLists) budgetVictim(estimate func(uint64) uint8) uint32 {
	if estimate == nil || l.winLen == 0 {
		return l.pickBudgetVictim() // LRU 回退 / 无 candidate 可比：位置序冻结语义
	}
	victim := l.probTail
	if victim == nilIdx {
		victim = l.protTail // probation 空 → protected 尾接任 victim
	}
	if victim == nilIdx {
		return l.winTail // main 空：window 是唯一有候选的段
	}
	candidate := l.winTail
	if estimate(l.slab[candidate].keyHash) > estimate(l.slab[victim].keyHash) {
		return victim // candidate 频率严格更高 → 淘汰 main 冷端 victim
	}
	return candidate // 平局或频率不足 → 拒绝 candidate（与 maintain 1v1 平局语义一致）
}

// head 返回段 seg 的头下标；非法段返回 nilIdx。
func (l *evictLists) head(seg uint8) uint32 {
	switch seg {
	case segWindow:
		return l.winHead
	case segProbation:
		return l.probHead
	case segProtected:
		return l.protHead
	default:
		return nilIdx
	}
}

// setHead 重写段 seg 的头下标。
func (l *evictLists) setHead(seg uint8, idx uint32) {
	switch seg {
	case segWindow:
		l.winHead = idx
	case segProbation:
		l.probHead = idx
	case segProtected:
		l.protHead = idx
	}
}

// setTail 重写段 seg 的尾下标。
func (l *evictLists) setTail(seg uint8, idx uint32) {
	switch seg {
	case segWindow:
		l.winTail = idx
	case segProbation:
		l.probTail = idx
	case segProtected:
		l.protTail = idx
	}
}

// incLen 将段 seg 的长度加一。
func (l *evictLists) incLen(seg uint8) {
	switch seg {
	case segWindow:
		l.winLen++
	case segProbation:
		l.probLen++
	case segProtected:
		l.protLen++
	}
}

// decLen 将段 seg 的长度减一。
func (l *evictLists) decLen(seg uint8) {
	switch seg {
	case segWindow:
		l.winLen--
	case segProbation:
		l.probLen--
	case segProtected:
		l.protLen--
	}
}

// insertEntry 为哈希 h 分配淘汰节点并插入 window 头部，返回 slab 下标供
// 调用方写入 entry.idx（items 写入由 shard.set 完成）。仅管链表侧：不写
// items、不维护 ttlIdx、不触发 maintain（生产接线归 T5）。调用方必须已
// 持有 s.mu。
func (s *shard[K, V]) insertEntry(h uint64) uint32 {
	idx := s.lists.alloc(h)
	s.lists.pushFront(segWindow, idx)
	return idx
}

// removeAt 按 slab 节点的 keyHash 反查并删除条目（D-1=变体 B：items[h]），
// 扣减 costSum、释放节点，并返回被删条目。以下情况安全返回 (零值,false)
// 而不 panic：nilIdx/越界下标；已释放节点（segReleased 死亡标记，
// CARRY-P2-A 修复 2026-11-30：不再以 keyHash==0 推断释放态——零哈希是
// 合法值）；反查无此 keyHash，或反查条目 entry.idx 与传入下标不符
// （R4-P3-1 修复 2026-12-01：错位下标静默拒绝而非误删，与 ttlEntryAt
// 的交叉校验同口径——生产路径活节点与 items 槽 1:1，纯防御深度）。
// "已摘链未释放"的节点（maintain 先摘链后 emit 的产物，segFree
// + keyHash 保留）正常删除——含 keyHash==0 的零哈希条目（修复前被误判为
// 已释放 → 僵尸条目 + 节点泄漏）。不维护 ttlIdx——陈旧下标由 janitor
// 抽样时惰性压实（CR-4）；全局 totalCost 扣减、移除通知与 Evictions 计数
// 由调用方经 shard.accountRemoval 统一完成（P2-1 收敛 2026-11-30，原
// emit/onEvict 内联记账退役）。调用方必须已持有 s.mu。
func (s *shard[K, V]) removeAt(idx uint32) (entry[K, V], bool) {
	var zero entry[K, V]
	if idx == nilIdx || idx >= uint32(len(s.lists.slab)) {
		return zero, false
	}
	n := &s.lists.slab[idx]
	if n.segment == segReleased {
		return zero, false // 已释放节点：陈旧下标安全返回（兼防误删 items[0]）
	}
	e, ok := s.items[n.keyHash]
	if !ok || e.idx != idx {
		return zero, false // 反查无此哈希或槽位错位（R4-P3-1）：拒绝删除防误删真条目
	}
	delete(s.items, n.keyHash)
	s.costSum -= e.cost
	s.lists.release(idx)
	return e, true
}

// touchNode 记录一次访问命中：lists.onAccess 的包装（SLRU 晋升/降级与
// LRU 重插）。调用方必须已持有 s.mu。
func (s *shard[K, V]) touchNode(idx uint32) {
	s.lists.onAccess(idx)
}
