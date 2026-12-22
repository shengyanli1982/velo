package cache

import (
	"math"
	"math/rand"
	"slices"
	"sort"
	"testing"
	"unsafe"

	"github.com/cespare/xxhash/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// checkEvictInvariants 校验三段侵入式链表的核心不变量：从 head 沿 next
// 遍历计数必须等于 Len 字段；head/tail 字段必须与遍历结果一致；节点 prev
// 必须回指前驱；segment 标记必须与所在段一致。遍历遵循 slab 纪律：先取
// 节点副本（捕获 next）再访问。
func checkEvictInvariants(t *testing.T, l *evictLists) {
	t.Helper()
	segs := []struct {
		name       string
		seg        uint8
		head, tail uint32
		length     uint32
	}{
		{"window", segWindow, l.winHead, l.winTail, l.winLen},
		{"probation", segProbation, l.probHead, l.probTail, l.probLen},
		{"protected", segProtected, l.protHead, l.protTail, l.protLen},
	}
	for _, s := range segs {
		count := uint32(0)
		prev := nilIdx
		for idx := s.head; idx != nilIdx; {
			n := l.slab[idx] // 值拷贝：先捕获 next 再访问（slab 纪律）
			next := n.next
			require.Equal(t, s.seg, n.segment, "segment %s: node %d carries the wrong segment mark", s.name, idx)
			require.Equal(t, prev, n.prev, "segment %s: node %d must link back to its predecessor", s.name, idx)
			count++
			require.LessOrEqual(t, count, uint32(len(l.slab)), "segment %s: list contains a cycle", s.name)
			prev = idx
			idx = next
		}
		require.Equal(t, s.length, count, "segment %s: traversed node count must match the Len field", s.name)
		if s.length == 0 {
			require.Equal(t, nilIdx, s.head, "segment %s: empty list head must be nilIdx", s.name)
			require.Equal(t, nilIdx, s.tail, "segment %s: empty list tail must be nilIdx", s.name)
		} else {
			require.Equal(t, s.tail, prev, "segment %s: traversal must end at the tail field", s.name)
		}
	}
}

// newTestLists 构造一个段容量显式可控的空链表（绕开 newEvictLists 的
// 1%/20%/80% 派生，便于测试小容量边界）。哨兵字段由 newEvictLists 初始化。
func newTestLists(winCap, probCap, protCap uint32) *evictLists {
	l := newEvictLists(0)
	l.winCap, l.probCap, l.protCap = winCap, probCap, protCap
	return l
}

// ① 节点尺寸断言（编译期断言在 evict.go，此处运行期复述）。
// 24B = 8(keyHash)+4(prev)+4(next)+1(segment)+3(pad)，按 uint64 的 8 字节对齐。
func TestEvictNodeSize(t *testing.T) {
	require.Equal(t, uintptr(evictNodeSize), unsafe.Sizeof(evictNode{}), "sizeof(evictNode) must match the compile-time constant")
	require.Equal(t, 24, evictNodeSize, "evictNodeSize is measured 24B (docs/05 claims 16B by omitting segment+pad)")
}

// deriveCapacity 的 I-2 规则与 newEvictLists 的段容量派生、哨兵初始化。
func TestEvictDeriveCapacityAndSegmentCaps(t *testing.T) {
	require.Equal(t, uint32(1<<20), deriveCapacity(0), "capacity 0 falls back to the 1<<20 default")
	require.Equal(t, uint32(1<<20), deriveCapacity(-3), "negative capacity falls back to the 1<<20 default")
	require.Equal(t, uint32(5000), deriveCapacity(5000), "in-range capacity is kept as-is")
	require.Equal(t, uint32(math.MaxUint32), deriveCapacity(math.MaxInt64), "truncation guard caps at MaxUint32")

	l := newEvictLists(10000)
	require.Equal(t, uint32(100), l.winCap, "segment caps: window takes 1% of capacity")
	require.Equal(t, uint32(2000), l.probCap, "segment caps: probation takes 20% of capacity")
	require.Equal(t, uint32(8000), l.protCap, "segment caps: protected takes 80% of capacity")
	// 哨兵初始化：uint32 零值 0 是合法下标，头尾/freeHead 必须显式置 nilIdx。
	require.Equal(t, nilIdx, l.freeHead, "freeHead sentinel")
	require.Equal(t, nilIdx, l.winHead, "winHead sentinel")
	require.Equal(t, nilIdx, l.winTail, "winTail sentinel")
	require.Equal(t, nilIdx, l.probHead, "probHead sentinel")
	require.Equal(t, nilIdx, l.probTail, "probTail sentinel")
	require.Equal(t, nilIdx, l.protHead, "protHead sentinel")
	require.Equal(t, nilIdx, l.protTail, "protTail sentinel")
	require.Zero(t, l.winLen, "winLen starts at 0")
	require.Zero(t, l.probLen, "probLen starts at 0")
	require.Zero(t, l.protLen, "protLen starts at 0")
	require.Len(t, l.slab, 0, "slab must not be pre-allocated")

	// 余量分配：capacity ∈ [1,99] 时 capacity/100 整除归零，win/prob 取下限
	// 1、余量全归 protected；[4,99] 三段和 == capacity；[1,3] protected 取
	// 下限 1（极小容量兜底）；capacity >= 100 整除公式不变（100 → 1/20/80）。
	band := []struct {
		capacity        uint32
		win, prob, prot uint32
	}{
		{1, 1, 1, 1}, {2, 1, 1, 1}, {3, 1, 1, 1},
		{4, 1, 1, 2}, {10, 1, 1, 8}, {50, 1, 1, 48}, {99, 1, 1, 97},
		{100, 1, 20, 80}, {101, 1, 20, 80},
	}
	for _, tc := range band {
		got := newEvictLists(tc.capacity)
		require.Equal(t, tc.win, got.winCap, "capacity=%d: residual goes to protected below 100 (winCap)", tc.capacity)
		require.Equal(t, tc.prob, got.probCap, "capacity=%d: residual goes to protected below 100 (probCap)", tc.capacity)
		require.Equal(t, tc.prot, got.protCap, "capacity=%d: residual goes to protected below 100 (protCap)", tc.capacity)
	}
	// capacity==0 保持全 0：白盒构造显式段容量的中性起点。
	zero := newEvictLists(0)
	require.Zero(t, zero.winCap, "capacity=0 keeps a white-box neutral start (winCap)")
	require.Zero(t, zero.probCap, "capacity=0 keeps a white-box neutral start (probCap)")
	require.Zero(t, zero.protCap, "capacity=0 keeps a white-box neutral start (protCap)")
}

// ② alloc/release/free-list：身份清零、LIFO 复用、中性态。
func TestEvictAllocReleaseFreeList(t *testing.T) {
	l := newEvictLists(1000)
	require.Equal(t, nilIdx, l.freeHead, "initial state: empty free-list")
	require.Len(t, l.slab, 0, "initial state: no slab pre-allocation")

	// append 增长：下标顺序分配。
	a := l.alloc(111)
	b := l.alloc(222)
	require.Equal(t, uint32(0), a, "append growth allocates index 0 first")
	require.Equal(t, uint32(1), b, "append growth allocates index 1 next")
	require.Equal(t, uint64(111), l.slab[a].keyHash, "alloc node carries keyHash")
	require.Equal(t, segFree, l.slab[a].segment, "alloc node stays in the neutral segFree state until pushFront assigns a segment")
	require.Equal(t, nilIdx, l.slab[a].prev, "alloc node must have no links")
	require.Equal(t, nilIdx, l.slab[a].next, "alloc node must have no links")

	// 入链后 release：摘链 + 身份清零 + 入 free-list。
	l.pushFront(segWindow, a)
	l.release(a)
	require.Zero(t, l.slab[a].keyHash, "release must clear the identity field keyHash")
	require.Equal(t, segReleased, l.slab[a].segment, "release must stamp the segReleased death mark")
	require.Equal(t, a, l.freeHead, "freeHead points at the released index")
	require.Zero(t, l.winLen, "release must unlink the node from its segment")
	require.Equal(t, nilIdx, l.winHead, "release must unlink the node from its segment (head)")
	require.Equal(t, nilIdx, l.winTail, "release must unlink the node from its segment (tail)")

	// alloc 优先复用已释放下标。
	c := l.alloc(333)
	require.Equal(t, a, c, "alloc must reuse the released index")
	require.Equal(t, uint64(333), l.slab[c].keyHash, "reused node must carry the new keyHash")
	require.Equal(t, nilIdx, l.freeHead, "free-list must be empty after popping its only node")

	// free-list 为 next 单链 LIFO：释放顺序 x,y → 头为 y，y.next=x。
	x := l.alloc(1)
	y := l.alloc(2)
	l.release(x)
	l.release(y)
	require.Equal(t, y, l.freeHead, "free-list LIFO: head is the last released node")
	require.Equal(t, x, l.slab[y].next, "free-list LIFO: y.next chains to x")
	r1 := l.alloc(7)
	r2 := l.alloc(8)
	require.Equal(t, y, r1, "alloc pop order is LIFO (first pop)")
	require.Equal(t, x, r2, "alloc pop order is LIFO (second pop)")
	checkEvictInvariants(t, l)
}

// ③ slab 增长：超初始容量后旧下标仍有效、链表不断裂。
func TestEvictSlabGrowthKeepsIndicesAndLinks(t *testing.T) {
	l := newEvictLists(4)
	const n = 200
	want := make(map[uint32]uint64, n)
	for i := 0; i < n; i++ {
		idx := l.alloc(uint64(i) + 1)
		l.pushFront(segWindow, idx)
		want[idx] = uint64(i) + 1
	}
	require.Len(t, l.slab, n, "slab grows to hold every allocated node")
	// 增长后所有旧下标的身份不丢失。
	for idx, h := range want {
		require.Equal(t, h, l.slab[idx].keyHash, "after growth slab[%d] keeps its identity", idx)
	}
	// 链表不断裂：从 winHead 遍历命中全部节点。
	count := 0
	seen := make(map[uint32]bool, n)
	for idx := l.winHead; idx != nilIdx; {
		next := l.slab[idx].next
		require.False(t, seen[idx], "window list contains a cycle after slab growth")
		seen[idx] = true
		require.Equal(t, want[idx], l.slab[idx].keyHash, "node %d keyHash mismatch after growth", idx)
		count++
		idx = next
	}
	require.Equal(t, n, count, "traversal visits every node")
	require.Equal(t, uint32(n), l.winLen, "winLen matches the traversal count")
	checkEvictInvariants(t, l)
}

// ④ 链表不变量：任意 alloc/pushFront/unlink/onAccess/release/maintain
// 混合操作序列后，三段 Len 与实际遍历长度一致（固定种子，可复现）。
func TestEvictListInvariantsUnderMixedOps(t *testing.T) {
	l := newTestLists(4, 8, 8)
	rnd := rand.New(rand.NewSource(20261127))
	alive := make(map[uint32]bool) // 当前在链节点集合
	pick := func() (uint32, bool) {
		if len(alive) == 0 {
			return 0, false
		}
		keys := make([]uint32, 0, len(alive))
		for k := range alive {
			keys = append(keys, k)
		}
		sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] }) // 确定性选取
		return keys[rnd.Intn(len(keys))], true
	}
	for op := 0; op < 3000; op++ {
		switch rnd.Intn(8) {
		case 0, 1, 2: // alloc + pushFront 到随机段
			idx := l.alloc(uint64(op) + 1)
			l.pushFront(uint8(rnd.Intn(3)), idx)
			alive[idx] = true
		case 3: // unlink（仅摘链，节点离开跟踪集）
			if idx, ok := pick(); ok {
				l.unlink(idx)
				delete(alive, idx)
			}
		case 4, 5: // onAccess（SLRU 晋升/降级/重插）
			if idx, ok := pick(); ok {
				l.onAccess(idx)
			}
		case 6: // release（摘链+清零+入 free-list）
			if idx, ok := pick(); ok {
				l.release(idx)
				delete(alive, idx)
			}
		case 7: // maintain（LRU 模式；emit 按生产语义 release）
			l.maintain(nil, func(idx uint32) {
				l.release(idx)
				delete(alive, idx)
			})
		}
		checkEvictInvariants(t, l)
		total := l.winLen + l.probLen + l.protLen
		require.Equal(t, uint32(len(alive)), total, "op %d: sum of segment Len must match the tracked alive set", op)
	}
	require.NotEmpty(t, alive, "mixed-ops sequence left zero alive nodes; test lost coverage")
}

// ⑤ SLRU：probation 命中晋升、protected 满尾降级、protected/window 命中重插头。
func TestEvictOnAccessSLRU(t *testing.T) {
	l := newTestLists(2, 3, 2)

	// (a) probation 命中 → 晋升 protected 头。
	p := l.alloc(1)
	l.pushFront(segProbation, p)
	l.onAccess(p)
	require.Equal(t, segProtected, l.slab[p].segment, "(a) probation hit must promote into protected")
	require.Zero(t, l.probLen, "(a) probation drains on promotion")
	require.Equal(t, uint32(1), l.protLen, "(a) protected gains the promoted node")
	require.Equal(t, p, l.protHead, "(a) promoted node lands at the protected head")

	// (b) protected 命中 → 重插 protected 头部。
	q := l.alloc(2)
	l.pushFront(segProtected, q) // protected = [q, p]
	l.onAccess(p)                // → [p, q]
	require.Equal(t, p, l.protHead, "(b) protected hit must re-insert at head")
	require.Equal(t, q, l.protTail, "(b) protected hit must re-insert at head")
	require.Equal(t, uint32(2), l.protLen, "(b) protected hit must re-insert at head")

	// (c) protected 满 → 尾节点降级 probation 头。
	r := l.alloc(3)
	l.pushFront(segProbation, r) // probation = [r]
	l.onAccess(r)                // 晋升 → protected=[r,p,q] 超 protCap=2 → 降级尾 q
	require.Equal(t, uint32(2), l.protLen, "(c) protected stays at its cap after promotion")
	require.Equal(t, r, l.protHead, "(c) promoted node leads protected")
	require.Equal(t, segProbation, l.slab[q].segment, "(c) demoted node must go to probation head")
	require.Equal(t, q, l.probHead, "(c) demoted node must go to probation head")
	require.Equal(t, uint32(1), l.probLen, "(c) demoted node must go to probation head")

	// (d) window 命中 → 重插 window 头部（段内 LRU 序维护）。
	w1 := l.alloc(11)
	w2 := l.alloc(22)
	l.pushFront(segWindow, w1)
	l.pushFront(segWindow, w2) // window = [w2, w1]
	l.onAccess(w1)             // → [w1, w2]
	require.Equal(t, w1, l.winHead, "(d) window hit must re-insert at head")
	require.Equal(t, w2, l.winTail, "(d) window hit must re-insert at head")
	require.Equal(t, uint32(2), l.winLen, "(d) window hit must re-insert at head")

	// (e) segFree 死亡节点：onAccess 静默忽略（陈旧下标容忍，不 panic 不变链）。
	dead := l.alloc(99)
	l.pushFront(segWindow, dead)
	l.release(dead)
	winLenBefore, freeHeadBefore := l.winLen, l.freeHead
	l.onAccess(dead)
	require.Equal(t, winLenBefore, l.winLen, "(e) onAccess on a freed node must be a no-op (winLen)")
	require.Equal(t, freeHeadBefore, l.freeHead, "(e) onAccess on a freed node must be a no-op (freeHead)")
	require.Zero(t, l.slab[dead].keyHash, "(e) onAccess on a freed node must be a no-op (keyHash stays cleared)")

	checkEvictInvariants(t, l)
}

// ⑥ maintain 准入：estimate stub 构造频率差验证两分支；estimate==nil LRU
// 回退模式；probation 空冷启动分支；window 超容循环。
func TestEvictMaintainAdmission(t *testing.T) {
	t.Run("CandidateAdmittedVictimEmitted", func(t *testing.T) {
		// winCap=0：单个 window 节点即构成超容（触发条件为 winLen > winCap）。
		// probCap=1/protCap=0 → victim 在场即 main 满（1/1），1v1 频率比较
		// 仅在 main 满时发生。
		l := newTestLists(0, 1, 0)
		victim := l.alloc(101)
		l.pushFront(segProbation, victim)
		cand := l.alloc(202)
		l.pushFront(segWindow, cand)

		var emitted []uint32
		est := func(h uint64) uint8 {
			if h == 202 {
				return 5
			}
			return 1
		}
		l.maintain(est, func(idx uint32) {
			emitted = append(emitted, idx)
			// 先摘链后 emit：回调收到的节点已 segFree 但 keyHash 保留（供 removeAt 反查）。
			assert.Equal(t, segFree, l.slab[idx].segment, "emit must receive an already-unlinked node (unlink-before-emit)")
			assert.NotZero(t, l.slab[idx].keyHash, "unlinked node must retain keyHash for removeAt reverse lookup")
		})
		require.Equal(t, []uint32{victim}, emitted, "the probation victim is emitted")
		require.Equal(t, cand, l.probHead, "candidate not admitted at the probation head")
		require.Equal(t, segProbation, l.slab[cand].segment, "admitted candidate joins probation")
		require.Zero(t, l.winLen, "window drains into probation")
		require.Equal(t, uint32(1), l.probLen, "probation holds the admitted candidate")
		checkEvictInvariants(t, l)
	})

	t.Run("CandidateRejectedOnTieOrLowerFreq", func(t *testing.T) {
		// 平局拒绝：准入需严格大于（est(cand) > est(victim)）。
		// probCap=1/protCap=0 → victim 在场即 main 满（1/1），
		// 平局比较仅在 main 满时发生。
		l := newTestLists(0, 1, 0)
		victim := l.alloc(101)
		l.pushFront(segProbation, victim)
		cand := l.alloc(202)
		l.pushFront(segWindow, cand)

		var emitted []uint32
		est := func(uint64) uint8 { return 3 } // 频率相同
		l.maintain(est, func(idx uint32) { emitted = append(emitted, idx) })
		require.Equal(t, []uint32{cand}, emitted, "the candidate is emitted on a frequency tie")
		// victim 留在 probation 尾，未受影响。
		require.Equal(t, victim, l.probTail, "victim must stay in probation on candidate rejection (tail)")
		require.Equal(t, uint32(1), l.probLen, "victim must stay in probation on candidate rejection (len)")
		require.Equal(t, segProbation, l.slab[victim].segment, "victim must stay in probation on candidate rejection (segment)")
		// candidate 已摘链但身份保留（emit → removeAt 可正常反查删除）。
		require.Equal(t, segFree, l.slab[cand].segment, "rejected candidate is unlinked but keeps its identity")
		require.Equal(t, uint64(202), l.slab[cand].keyHash, "rejected candidate retains keyHash")
		require.Zero(t, l.winLen, "window drains")
		checkEvictInvariants(t, l)
	})

	t.Run("EmptyProbationColdStartAdmits", func(t *testing.T) {
		// probation 空 → main 必未满 → 直接准入。
		l := newTestLists(0, 4, 4)
		cand := l.alloc(7)
		l.pushFront(segWindow, cand)
		var emitted []uint32
		l.maintain(func(uint64) uint8 { return 0 }, func(idx uint32) { emitted = append(emitted, idx) })
		require.Empty(t, emitted, "cold start must not emit")
		require.Equal(t, cand, l.probHead, "cold start: candidate must enter probation head directly")
		require.Equal(t, uint32(1), l.probLen, "cold start: candidate must enter probation head directly")
		require.Zero(t, l.winLen, "cold start: candidate must enter probation head directly")
		checkEvictInvariants(t, l)
	})

	t.Run("MainNotFullAdmitsWithoutComparison", func(t *testing.T) {
		// main（probation+protected）未满时，candidate 直接准入 probation 头，
		// 不做频率比较（W-TinyLFU 标准语义）。
		l := newTestLists(0, 4, 4)
		v1 := l.alloc(101)
		l.pushFront(segProbation, v1)
		v2 := l.alloc(102)
		l.pushFront(segProbation, v2) // probation=[v2(头), v1(尾)]
		p1 := l.alloc(301)
		l.pushFront(segProtected, p1) // main 合计 3/8，未满（满度看两段之和）
		cand := l.alloc(202)
		l.pushFront(segWindow, cand)

		estCalls := 0
		est := func(h uint64) uint8 {
			estCalls++
			if h == 202 {
				return 1 // candidate 频率低于 victim
			}
			return 9
		}
		var emitted []uint32
		l.maintain(est, func(idx uint32) { emitted = append(emitted, idx) })
		require.Empty(t, emitted, "main not full must admit without emitting")
		require.Zero(t, estCalls, "main not full must not invoke frequency comparison")
		require.Equal(t, cand, l.probHead, "candidate must be admitted at probation head")
		require.Equal(t, uint32(3), l.probLen, "candidate must be admitted at probation head")
		require.Equal(t, v1, l.probTail, "victims must stay untouched (probTail)")
		require.Equal(t, uint32(1), l.protLen, "victims must stay untouched (protLen)")
		require.Zero(t, l.winLen, "victims must stay untouched (winLen)")
		checkEvictInvariants(t, l)
	})

	t.Run("MainFullComparesAndAdmitsHigherFreq", func(t *testing.T) {
		// main 满（probLen+protLen == probCap+protCap）→ 恢复 1v1：
		// candidate 频率更高则准入 probation 头并 emit probation 尾 victim。
		l := newTestLists(0, 2, 2)
		v0 := l.alloc(100)
		l.pushFront(segProbation, v0)
		v1 := l.alloc(101)
		l.pushFront(segProbation, v1) // probation=[v1(头), v0(尾)]
		q0 := l.alloc(200)
		l.pushFront(segProtected, q0)
		q1 := l.alloc(201)
		l.pushFront(segProtected, q1) // main 合计 4/4，已满
		cand := l.alloc(300)
		l.pushFront(segWindow, cand)

		est := func(h uint64) uint8 {
			if h == 300 {
				return 7
			}
			return 2
		}
		var emitted []uint32
		l.maintain(est, func(idx uint32) { emitted = append(emitted, idx) })
		require.Equal(t, []uint32{v0}, emitted, "the probation tail victim is emitted")
		require.Equal(t, cand, l.probHead, "candidate must replace victim at probation head")
		require.Equal(t, v1, l.probTail, "candidate must replace victim at probation head")
		require.Equal(t, uint32(2), l.probLen, "candidate must replace victim at probation head")
		require.Equal(t, uint32(2), l.protLen, "protected must stay untouched")
		require.Zero(t, l.winLen, "protected must stay untouched")
		checkEvictInvariants(t, l)
	})

	t.Run("MainFullEmptyProbationDefensiveAdmit", func(t *testing.T) {
		// 防御分支：main 满但 probation 空（probCap=0、成员全在 protected）
		// → victim==nilIdx，按冷启动直接准入，不 panic、不 emit。
		l := newTestLists(0, 0, 2)
		q0 := l.alloc(200)
		l.pushFront(segProtected, q0)
		q1 := l.alloc(201)
		l.pushFront(segProtected, q1) // main 合计 2/2 已满，probation 空
		cand := l.alloc(300)
		l.pushFront(segWindow, cand)

		var emitted []uint32
		l.maintain(func(uint64) uint8 { return 0 }, func(idx uint32) { emitted = append(emitted, idx) })
		require.Empty(t, emitted, "defensive admit must not emit")
		require.Equal(t, cand, l.probHead, "candidate must be admitted into the empty probation (head)")
		require.Equal(t, uint32(1), l.probLen, "candidate must be admitted into the empty probation (probLen)")
		require.Equal(t, uint32(2), l.protLen, "candidate must be admitted into the empty probation (protLen)")
		require.Zero(t, l.winLen, "candidate must be admitted into the empty probation (winLen)")
		checkEvictInvariants(t, l)
	})

	t.Run("NilEstimateLRUModeIgnoresMainFullness", func(t *testing.T) {
		// LRU 回退（estimate==nil）语义冻结：不受 main 满度影响，
		// 仍以 probation 超容为唯一回压条件。
		l := newTestLists(0, 1, 4)
		old := l.alloc(1)
		l.pushFront(segProbation, old)
		p1 := l.alloc(2)
		l.pushFront(segProtected, p1)
		p2 := l.alloc(3)
		l.pushFront(segProtected, p2) // main 合计 3/5 未满，但 probation 已达 probCap=1
		cand := l.alloc(4)
		l.pushFront(segWindow, cand)

		var emitted []uint32
		l.maintain(nil, func(idx uint32) { emitted = append(emitted, idx) })
		require.Equal(t, []uint32{old}, emitted, "LRU mode emits the probation overflow tail")
		require.Equal(t, cand, l.probHead, "LRU mode state (probHead)")
		require.Equal(t, uint32(1), l.probLen, "LRU mode state (probLen)")
		require.Equal(t, uint32(2), l.protLen, "LRU mode state (protLen)")
		require.Zero(t, l.winLen, "LRU mode state (winLen)")
		checkEvictInvariants(t, l)
	})

	t.Run("NilEstimateLRUMode", func(t *testing.T) {
		// LRU 回退开关：estimate==nil → candidate 无条件准入，
		// probation 超容则 emit 其尾部。
		l := newTestLists(0, 1, 4)
		old := l.alloc(1)
		l.pushFront(segProbation, old) // probation = [old]，已达 probCap=1
		cand := l.alloc(2)
		l.pushFront(segWindow, cand)

		var emitted []uint32
		l.maintain(nil, func(idx uint32) { emitted = append(emitted, idx) })
		require.Equal(t, []uint32{old}, emitted, "LRU mode emits the probation overflow tail")
		require.Equal(t, cand, l.probHead, "cand must be probation head")
		require.Equal(t, uint32(1), l.probLen, "cand must be probation head")
		require.Zero(t, l.winLen, "cand must be probation head")
		require.Equal(t, segFree, l.slab[old].segment, "emitted node must be unlinked with identity retained (segment)")
		require.Equal(t, uint64(1), l.slab[old].keyHash, "emitted node must be unlinked with identity retained (keyHash)")
		checkEvictInvariants(t, l)
	})

	t.Run("NilEstimateLRUModeNoOverflowNoEmit", func(t *testing.T) {
		l := newTestLists(0, 4, 4)
		cand := l.alloc(5)
		l.pushFront(segWindow, cand)
		var emitted []uint32
		l.maintain(nil, func(idx uint32) { emitted = append(emitted, idx) })
		require.Empty(t, emitted, "LRU mode without overflow must not emit")
		require.Equal(t, cand, l.probHead, "LRU mode without overflow must admit the candidate")
		checkEvictInvariants(t, l)
	})

	t.Run("LoopsUntilWindowWithinCap", func(t *testing.T) {
		// window=[w3(头), w2, w1(尾)]，winCap=1 → 循环处理 w1、w2。
		l := newTestLists(1, 1, 4)
		w1 := l.alloc(11)
		l.pushFront(segWindow, w1)
		w2 := l.alloc(22)
		l.pushFront(segWindow, w2)
		w3 := l.alloc(33)
		l.pushFront(segWindow, w3)

		var emitted []uint32
		l.maintain(nil, func(idx uint32) { emitted = append(emitted, idx) })
		// iter1: w1 → probation=[w1]（未超容）；iter2: w2 → probation=[w2,w1] 超容 → emit w1。
		require.Equal(t, []uint32{w1}, emitted, "only the overflowed probation tail is emitted")
		require.Equal(t, uint32(1), l.winLen, "window must keep only w3 (winLen)")
		require.Equal(t, w3, l.winHead, "window must keep only w3 (winHead)")
		require.Equal(t, w2, l.probHead, "probation must hold w2 after overflow emit (head)")
		require.Equal(t, w2, l.probTail, "probation must hold w2 after overflow emit (tail)")
		require.Equal(t, uint32(1), l.probLen, "probation must hold w2 after overflow emit (len)")
		checkEvictInvariants(t, l)
	})
}

// ⑦ pickBudgetVictim：probTail → protTail → winTail；全空 nilIdx；仅挑选不摘链。
func TestEvictPickBudgetVictim(t *testing.T) {
	l := newTestLists(4, 4, 4)
	require.Equal(t, nilIdx, l.pickBudgetVictim(), "empty lists must return nilIdx")
	w := l.alloc(1)
	l.pushFront(segWindow, w)
	require.Equal(t, w, l.pickBudgetVictim(), "window-only: victim is winTail")
	p := l.alloc(2)
	l.pushFront(segProtected, p)
	require.Equal(t, p, l.pickBudgetVictim(), "protected present: victim is protTail")
	q1 := l.alloc(3)
	l.pushFront(segProbation, q1)
	q2 := l.alloc(4)
	l.pushFront(segProbation, q2) // probation = [q2, q1]，尾 = q1
	require.Equal(t, q1, l.pickBudgetVictim(), "probation present: victim is probTail (tail, not head)")
	// 仅挑选不摘链：链表状态必须不变。
	require.Equal(t, uint32(2), l.probLen, "pickBudgetVictim must not mutate the lists (probLen)")
	require.Equal(t, q1, l.probTail, "pickBudgetVictim must not mutate the lists (probTail)")
	require.Equal(t, segProbation, l.slab[q1].segment, "pickBudgetVictim must not mutate the lists (segment)")
	// probation 清空 → 退回 protTail。
	l.unlink(q1)
	l.unlink(q2)
	require.Equal(t, p, l.pickBudgetVictim(), "probation empty: victim falls back to protTail")
	// protected 清空 → 退回 winTail。
	l.unlink(p)
	require.Equal(t, w, l.pickBudgetVictim(), "protected empty: victim falls back to winTail")
	checkEvictInvariants(t, l)
}

// ⑦b budgetVictim：estimate 模式 candidate=winTail vs victim=probTail（probation
// 空则 protTail）——estimate 严格高者存活（严格大于才逐 victim，否则含平局
// 逐 candidate，与 maintain 1v1 平局拒绝语义一致）；main 空 → winTail；
// estimate==nil（LRU 回退）或 winLen==0 → pickBudgetVictim 位置序。仅挑选不摘链。
func TestEvictBudgetVictimFrequencySemantics(t *testing.T) {
	estOf := func(m map[uint64]uint8) func(uint64) uint8 {
		return func(h uint64) uint8 { return m[h] }
	}
	l := newTestLists(4, 4, 4)

	// 三段全空：任何 seam → nilIdx。
	require.Equal(t, nilIdx, l.budgetVictim(estOf(nil)), "empty lists: no victim")

	w1 := l.alloc(11)
	l.pushFront(segWindow, w1) // window 尾 = candidate（keyHash 11）
	w2 := l.alloc(12)
	l.pushFront(segWindow, w2) // window = [w2, w1]
	p1 := l.alloc(21)
	l.pushFront(segProbation, p1) // probation 尾 = victim（keyHash 21）
	p2 := l.alloc(22)
	l.pushFront(segProbation, p2) // probation = [p2, p1]
	q1 := l.alloc(31)
	l.pushFront(segProtected, q1)

	// candidate 频率严格更高 → 逐 victim（probTail）。
	require.Equal(t, p1, l.budgetVictim(estOf(map[uint64]uint8{11: 9, 21: 1})), "hotter candidate evicts the probTail victim")
	// 平局 → 拒绝 candidate（maintain 1v1 平局语义对齐）。
	require.Equal(t, w1, l.budgetVictim(estOf(map[uint64]uint8{11: 5, 21: 5})), "tie rejects the candidate (winTail)")
	// candidate 频率更低 → 拒绝 candidate。
	require.Equal(t, w1, l.budgetVictim(estOf(map[uint64]uint8{11: 1, 21: 9})), "colder candidate is rejected (winTail)")
	// 仅挑选不摘链：链表状态必须不变。
	require.Equal(t, uint32(2), l.winLen, "budgetVictim must not mutate the lists (winLen)")
	require.Equal(t, uint32(2), l.probLen, "budgetVictim must not mutate the lists (probLen)")
	require.Equal(t, uint32(1), l.protLen, "budgetVictim must not mutate the lists (protLen)")
	require.Equal(t, w1, l.winTail, "budgetVictim must not mutate the lists (winTail)")
	require.Equal(t, p1, l.probTail, "budgetVictim must not mutate the lists (probTail)")

	// probation 空 → victim 退 protTail，比较语义不变。
	l.unlink(p1)
	l.unlink(p2)
	require.Equal(t, q1, l.budgetVictim(estOf(map[uint64]uint8{11: 9, 31: 1})), "probation empty, hotter candidate evicts the protTail victim")
	require.Equal(t, w1, l.budgetVictim(estOf(map[uint64]uint8{11: 1, 31: 9})), "probation empty, colder candidate is rejected")

	// main 空 → 无条件逐 winTail（无比较对象，不做频率查询）。
	l.unlink(q1)
	require.Equal(t, w1, l.budgetVictim(estOf(map[uint64]uint8{11: 0})), "main empty: winTail goes unconditionally")

	// winLen==0 → 位置序回退（即使 estimate 非 nil）。
	l.unlink(w1)
	l.unlink(w2)
	p3 := l.alloc(41)
	l.pushFront(segProbation, p3)
	require.Equal(t, p3, l.budgetVictim(estOf(map[uint64]uint8{41: 0})), "empty window: positional probTail")

	// nil estimate 等价于位置序：budgetVictim(nil) ≡ pickBudgetVictim。
	got := l.budgetVictim(nil)
	require.Equal(t, l.pickBudgetVictim(), got, "nil estimate (probation-only) matches the positional order")
	w3 := l.alloc(51)
	l.pushFront(segWindow, w3)
	got = l.budgetVictim(nil)
	require.Equal(t, l.pickBudgetVictim(), got, "nil estimate (window+probation) matches the positional order")
	checkEvictInvariants(t, l)
}

// ⑧ shard 胶水：insertEntry / touchNode / removeAt（正查删除、costSum 扣减、
// 已释放 idx → ok=false 不 panic、nilIdx/越界 → ok=false 不 panic）。
func TestEvictShardGlueInsertTouchRemove(t *testing.T) {
	s := newShard[string, string](&Cache[string, string]{}, 0, 1<<10)
	h1 := xxhash.Sum64String("k1")
	h2 := xxhash.Sum64String("k2")

	// 生产路径：set 自身接线 insertEntry（entry.idx 随之写入），直接从 items 读取下标。
	s.set("k1", "v1", h1, 0, 5, fixedNow(0))
	idx1 := s.items[h1].idx
	require.Equal(t, h1, s.lists.slab[idx1].keyHash, "insertEntry must alloc a node carrying keyHash")
	require.Equal(t, segWindow, s.lists.slab[idx1].segment, "insertEntry must link the node into window")
	require.Equal(t, idx1, s.lists.winHead, "insertEntry must insert at window head")
	require.Equal(t, uint32(1), s.lists.winLen, "insertEntry must insert at window head")

	s.set("k2", "v2", h2, 0, 7, fixedNow(0))
	idx2 := s.items[h2].idx // window = [idx2, idx1]

	// touchNode：命中尾节点 → 重插头。
	s.touchNode(idx1)
	require.Equal(t, idx1, s.lists.winHead, "touchNode must re-insert at head (winHead)")
	require.Equal(t, idx2, s.lists.winTail, "touchNode must re-insert at head (winTail)")

	// removeAt 正查删除：返回 entry、items 删除、costSum 扣减、节点释放。
	costBefore := s.costSum
	got, ok := s.removeAt(idx1)
	require.True(t, ok, "removeAt must succeed on a live node")
	require.Equal(t, "k1", got.key, "removeAt returns the stored key")
	require.Equal(t, "v1", got.value, "removeAt returns the stored value")
	require.Equal(t, int64(5), got.cost, "removeAt returns the stored cost")
	_, exists := s.items[h1]
	require.False(t, exists, "removeAt must delete items[keyHash]")
	require.Equal(t, costBefore-5, s.costSum, "removeAt deducts the entry cost from costSum")
	require.Zero(t, s.lists.slab[idx1].keyHash, "removeAt must release the node (identity cleared)")
	require.Equal(t, segReleased, s.lists.slab[idx1].segment, "removeAt must stamp the segReleased death mark")
	require.Equal(t, idx1, s.lists.freeHead, "released node must enter the free-list")

	// 已释放 idx 再次 removeAt → ok=false，不 panic（幂等安全）。
	_, ok = s.removeAt(idx1)
	require.False(t, ok, "removeAt on a released idx must return false")
	// nilIdx / 越界下标 → ok=false，不 panic。
	_, ok = s.removeAt(nilIdx)
	require.False(t, ok, "removeAt(nilIdx) must return false")
	_, ok = s.removeAt(uint32(len(s.lists.slab)) + 100)
	require.False(t, ok, "removeAt(out-of-range) must return false")
	checkEvictInvariants(t, s.lists)
}

// removeAt 与 ttlEntryAt 均有 nilIdx/越界守卫，onAccess 是唯一无守卫的 slab
// 访问点——防御口径不对称。修复：onAccess 头部加同款守卫，touchNode 传导之。
func TestTouchNodeNilIdxAndOutOfRangeAreSafe(t *testing.T) {
	s := newShard[string, string](&Cache[string, string]{}, 0, 1<<10)

	// nilIdx / 越界下标：静默忽略，不 panic（与 removeAt/ttlEntryAt 同口径）。
	s.touchNode(nilIdx)
	s.touchNode(uint32(len(s.lists.slab)) + 100)

	// 守卫不得影响正常下标：插入并 touch 仍重插 window 头。
	h1 := xxhash.Sum64String("k1")
	s.set("k1", "v1", h1, 0, 5, fixedNow(0))
	idx1 := s.items[h1].idx
	s.touchNode(idx1)
	require.Equal(t, idx1, s.lists.winHead, "guard must not affect valid indices (winHead)")
	require.Equal(t, uint32(1), s.lists.winLen, "guard must not affect valid indices (winLen)")
	checkEvictInvariants(t, s.lists)
}

// ⑧b 零哈希哨兵重载：keyHash==0 是合法哈希值，不得与"已释放"哨兵重载。
// 已摘链未释放的零哈希节点（maintain"先摘链后 emit"产物：segFree 死亡标记 +
// keyHash=0 保留）经 removeAt 必须成功删除并归还 free-list。修复前
// `segFree && keyHash==0` 误判为已释放 → 僵尸条目（items 滞留、costSum
// 未扣、节点泄漏 24B）。
func TestRemoveAtZeroHashUnlinkedNode(t *testing.T) {
	s := newShard[string, string](&Cache[string, string]{}, 0, 1<<10)
	idx := s.insertEntry(0) // alloc(keyHash=0) + pushFront(window)
	s.items[0] = entry[string, string]{key: "zero", value: "v", idx: idx, cost: 3}
	s.costSum = 3

	// maintain emit 形态：摘链但身份保留（segFree + keyHash=0）。
	s.lists.unlink(idx)

	e, ok := s.removeAt(idx)
	require.True(t, ok, "removeAt on an unlinked zero-hash node must succeed (keyHash==0 is a legal hash, not the released sentinel)")
	require.Equal(t, "zero", e.key, "removeAt returns the stored key")
	require.Equal(t, "v", e.value, "removeAt returns the stored value")
	require.Equal(t, int64(3), e.cost, "removeAt returns the stored cost")
	_, exists := s.items[0]
	require.False(t, exists, "items[0] must be deleted (no zombie entry)")
	require.Zero(t, s.costSum, "zero-hash entry fully accounted")
	// 节点必须归还 free-list，且带 segReleased 已释放终态 + 身份清零。
	require.Equal(t, idx, s.lists.freeHead, "no node leak: the released node returns to the free-list")
	require.Equal(t, segReleased, s.lists.slab[idx].segment, "released zero-hash node must carry the segReleased death mark")
	require.Zero(t, s.lists.slab[idx].keyHash, "released zero-hash node must have cleared identity")
	// 释放后幂等：removeAt/release 重复调用安全无副作用。
	_, ok = s.removeAt(idx)
	require.False(t, ok, "removeAt on a released node must return false")
	headBefore := s.lists.freeHead
	s.lists.release(idx)
	require.Equal(t, headBefore, s.lists.freeHead, "release must be idempotent on a released node (no double free-list push)")
	checkEvictInvariants(t, s.lists)
}

// ⑧c removeAt 反查缺 entry.idx == idx 交叉校验（对照 ttlEntryAt）。白盒注入
// 错位下标（slab 活节点与 items 槽位非 1:1 的病态态，同 keyHash 双活节点）：
// 反查命中的条目 idx 与传入下标不符时必须静默拒绝 (零值,false)，而非误删真
// 条目 + 释放错误节点。生产不可达（set 覆写复用保证 1:1），纯防御深度对齐。
func TestRemoveAtEntryIdxMismatchIsRejected(t *testing.T) {
	s := newShard[string, string](&Cache[string, string]{}, 0, 1<<10)
	h := xxhash.Sum64String("k")
	// 病态态：节点 A/B 同 keyHash 双活，items[h].idx 指向 B——removeAt(A)
	// 反查命中 items[h]，但 e.idx(B) 与传入 A 错位。
	idxA := s.insertEntry(h)
	idxB := s.insertEntry(h)
	s.items[h] = entry[string, string]{key: "k", value: "v", idx: idxB, cost: 5}
	s.costSum = 5

	rejected, ok := s.removeAt(idxA)
	require.False(t, ok, "removeAt on an idx-mismatched node must be rejected like ttlEntryAt, got entry %+v", rejected)
	// 拒绝必须零副作用：items[h] 原样保留、costSum 不扣、节点 A 不释放。
	_, exists := s.items[h]
	require.True(t, exists, "items[h] must survive a rejected removeAt (no wrongful delete)")
	require.Equal(t, int64(5), s.costSum, "no costSum deduction on rejection")
	require.Equal(t, segWindow, s.lists.slab[idxA].segment, "node A must not be released")
	// 对照正路径：idx 一致的 removeAt 照常删除（守卫不误伤）。
	e, ok := s.removeAt(idxB)
	require.True(t, ok, "removeAt on the matching idx must succeed")
	require.Equal(t, "k", e.key, "matching removeAt returns the stored key")
	require.Equal(t, int64(5), e.cost, "matching removeAt returns the stored cost")
	_, exists = s.items[h]
	require.False(t, exists, "items[h] must be deleted by the matching removeAt")
	require.Zero(t, s.costSum, "costSum fully deducted by the matching removeAt")
	checkEvictInvariants(t, s.lists)
}

// ③c unlink 不挡 segReleased 哨兵（仅挡 segFree）——防御口径缺口（对照
// release 的幂等判定）。误调于已释放节点会把 free-list 复用的 next 单链当作
// 段链修补：切断 free-list + 终态降级（segReleased → segFree）。
// 生产不可达（release 先挡 segReleased；onAccess/maintain 只碰在链节点），
// 纯防御深度对齐。
func TestUnlinkOnReleasedNodeIsNoOp(t *testing.T) {
	l := newTestLists(4, 4, 4)
	w1 := l.alloc(1)
	l.pushFront(segWindow, w1)
	w2 := l.alloc(2)
	l.pushFront(segWindow, w2)
	l.release(w1) // free-list: w1 → nilIdx（window 空出 w1）
	l.release(w2) // free-list: w2 → w1 → nilIdx（w2.next 复用为 free-list 单链）

	// 误调 unlink(w2)（segReleased 终态节点）：必须幂等 no-op。
	l.unlink(w2)
	require.Equal(t, w2, l.freeHead, "free-list head must not move")
	require.Equal(t, w1, l.slab[w2].next, "free-list link must stay intact")
	require.Equal(t, segReleased, l.slab[w2].segment, "terminal state must not degrade")
	// 重复误用仍安全（守卫路径幂等）。
	l.unlink(w2)
	require.Equal(t, w1, l.slab[w2].next, "repeated unlink on a released node must stay a no-op (next)")
	require.Equal(t, segReleased, l.slab[w2].segment, "repeated unlink on a released node must stay a no-op (segment)")
	// 守卫不误伤正常路径：free-list 弹出复用的节点入链后 unlink 照常摘链。
	w3 := l.alloc(3) // 弹出 w2 复用
	l.pushFront(segWindow, w3)
	l.unlink(w3)
	require.Equal(t, segFree, l.slab[w3].segment, "live node unlink marks segFree")
	require.Zero(t, l.winLen, "live node unlink drains the window")
	checkEvictInvariants(t, l)
}

// ⑧补 maintain→emit→removeAt 生产模式集成：
// emit 收到"已摘链未释放"节点，removeAt 必须能正常反查删除。
func TestEvictShardMaintainEmitRemoveAtIntegration(t *testing.T) {
	s := newShard[string, int](&Cache[string, int]{}, 0, 1<<10)
	s.lists.winCap = 1
	// probCap=1/protCap=0 → main 满阈值 1，第二个 window 溢出候选即触发
	// 1v1 频率比较。
	s.lists.probCap = 1
	s.lists.protCap = 0

	keys := []string{"ka", "kb", "kc"}
	costs := []int64{2, 3, 4}
	hashes := make([]uint64, len(keys))
	for i, k := range keys {
		h := xxhash.Sum64String(k)
		hashes[i] = h
		// 需要精确控制初始状态 → 直接以 insertEntry + items 直写构造，
		// 把 maintain 留给下方手工驱动。
		idx := s.insertEntry(h)
		s.items[h] = entry[string, int]{key: k, value: i, idx: idx, cost: costs[i]}
		s.costSum += costs[i]
	}
	// window = [kc, kb, ka]（kc 头、ka 尾），winCap=1 → 处理 ka、kb：
	// iter1: main 未满（0/1）→ ka 直接准入 probation；
	// iter2: main 满（1/1）→ 1v1：kb 频率 9 > ka 频率 0 → 准入 kb、emit ka。
	freq := map[uint64]uint8{hashes[1]: 9}
	est := func(h uint64) uint8 { return freq[h] }
	var removedKeys []string
	var removedCost int64
	s.lists.maintain(est, func(idx uint32) {
		// 生产 emit 模式。
		e, ok := s.removeAt(idx)
		if !assert.True(t, ok, "removeAt on emitted (unlinked, not yet released) node must succeed") {
			return
		}
		removedKeys = append(removedKeys, e.key)
		removedCost += e.cost
	})
	require.Equal(t, []string{"ka"}, removedKeys, "only the evicted key is removed")
	require.Equal(t, int64(2), removedCost, "the evicted key cost is accounted")
	_, exists := s.items[hashes[0]]
	require.False(t, exists, "ka must be gone from items")
	require.Equal(t, int64(3+4), s.costSum, "costSum keeps kb and kc")
	// kb 准入 probation，kc 留守 window。
	require.Equal(t, segProbation, s.lists.slab[s.items[hashes[1]].idx].segment, "kb admitted into probation")
	require.Equal(t, uint32(1), s.lists.winLen, "kc must remain the only window node (winLen)")
	require.Equal(t, s.items[hashes[2]].idx, s.lists.winHead, "kc must remain the only window node (winHead)")
	checkEvictInvariants(t, s.lists)
}

// ⑨ ttlIdx 陈旧容忍：removeAt 不维护 ttlIdx（惰性压实归 janitor）。
func TestEvictTTLIdxStaleTolerance(t *testing.T) {
	s := newShard[string, string](&Cache[string, string]{}, 0, 1<<10)
	h := xxhash.Sum64String("k")
	// expireAt>0 时 set 自动追加 ttlIdx。
	s.set("k", "v", h, 123, 4, fixedNow(0))
	idx := s.items[h].idx
	before := slices.Clone(s.ttlIdx)

	_, ok := s.removeAt(idx)
	require.True(t, ok, "removeAt must succeed on a live node")
	// 契约：removeAt 后 ttlIdx 原样保留陈旧下标（O(1) 删除会破坏顺序，
	// 由 janitor 抽样时 swap-remove 压实）。
	require.Equal(t, before, s.ttlIdx, "ttlIdx keeps the stale index untouched")
	// 陈旧下标的识别依据：节点已带 segReleased 死亡标记（ttlEntryAt 判活
	// 以 segment >= segFree 拒绝）。
	require.Equal(t, segReleased, s.lists.slab[idx].segment, "released node must carry the segReleased death mark for janitor staleness detection")
	require.Zero(t, s.lists.slab[idx].keyHash, "released node must have cleared identity for janitor staleness detection")
}
