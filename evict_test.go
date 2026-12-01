package cache

import (
	"math"
	"math/rand"
	"slices"
	"sort"
	"testing"
	"unsafe"

	"github.com/cespare/xxhash/v2"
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
			if n.segment != s.seg {
				t.Fatalf("segment %s: node %d has segment=%d, want %d", s.name, idx, n.segment, s.seg)
			}
			if n.prev != prev {
				t.Fatalf("segment %s: node %d has prev=%d, want %d", s.name, idx, n.prev, prev)
			}
			count++
			if count > uint32(len(l.slab)) {
				t.Fatalf("segment %s: list contains a cycle", s.name)
			}
			prev = idx
			idx = next
		}
		if count != s.length {
			t.Fatalf("segment %s: traversed %d nodes, Len field=%d", s.name, count, s.length)
		}
		if s.length == 0 {
			if s.head != nilIdx || s.tail != nilIdx {
				t.Fatalf("segment %s: empty but head=%d tail=%d", s.name, s.head, s.tail)
			}
		} else if prev != s.tail {
			t.Fatalf("segment %s: traversal ended at %d, tail field=%d", s.name, prev, s.tail)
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
// 偏差记录：docs/05 §2.4 声称 16B 系算术错误——漏算 segment(1B)+_pad(3B)：
// 8+4+4+1+3=20B 原始数据，按 uint64 的 8 字节对齐后为 24B（Go 1.26
// amd64/arm64 实测）。契约字段列表一字不差前提下 16B 物理不可达。
func TestEvictNodeSize(t *testing.T) {
	if got := unsafe.Sizeof(evictNode{}); got != evictNodeSize {
		t.Fatalf("sizeof(evictNode)=%d, want %d", got, evictNodeSize)
	}
	if evictNodeSize != 24 {
		t.Fatalf("evictNodeSize=%d, want 24 (measured; docs/05 claims 16B by omitting segment+pad)", evictNodeSize)
	}
}

// deriveCapacity 的 I-2 规则与 newEvictLists 的段容量派生、哨兵初始化。
func TestEvictDeriveCapacityAndSegmentCaps(t *testing.T) {
	if got := deriveCapacity(0); got != 1<<20 {
		t.Fatalf("deriveCapacity(0)=%d, want default 1<<20", got)
	}
	if got := deriveCapacity(-3); got != 1<<20 {
		t.Fatalf("deriveCapacity(-3)=%d, want default 1<<20", got)
	}
	if got := deriveCapacity(5000); got != 5000 {
		t.Fatalf("deriveCapacity(5000)=%d, want 5000", got)
	}
	if got := deriveCapacity(math.MaxInt64); got != math.MaxUint32 {
		t.Fatalf("deriveCapacity(MaxInt64)=%d, want MaxUint32 (truncation guard)", got)
	}

	l := newEvictLists(10000)
	if l.winCap != 100 || l.probCap != 2000 || l.protCap != 8000 {
		t.Fatalf("segment caps = %d/%d/%d, want 100/2000/8000 (window 1%%, probation 20%%, protected 80%%)",
			l.winCap, l.probCap, l.protCap)
	}
	// 哨兵初始化：uint32 零值 0 是合法下标，头尾/freeHead 必须显式置 nilIdx。
	if l.freeHead != nilIdx || l.winHead != nilIdx || l.winTail != nilIdx ||
		l.probHead != nilIdx || l.probTail != nilIdx || l.protHead != nilIdx || l.protTail != nilIdx {
		t.Fatal("all heads/tails/freeHead must initialize to nilIdx")
	}
	if l.winLen != 0 || l.probLen != 0 || l.protLen != 0 {
		t.Fatal("all Len fields must initialize to 0")
	}
	if len(l.slab) != 0 {
		t.Fatalf("slab must not be pre-allocated, got len=%d", len(l.slab))
	}

	// R2-P1-B 余量分配（裁决 2026-11-30）：capacity ∈ [1,99] 下限带内
	// capacity/100 整除归零，win/prob 取下限 1、余量全归 protected——
	// [4,99] 带三段和 == capacity（修复前恒 1/1/1，容量余量全丢：
	// MaxCost=50 只持 3 条目 + Evicted 通知风暴）；[1,3] 带 protected 取
	// 下限 1（三段和 3 > capacity 的极小容量语义，预算执法兜底）；
	// capacity >= 100 整除公式一字不变（100 → 1/20/80 边界零漂移）。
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
		if got.winCap != tc.win || got.probCap != tc.prob || got.protCap != tc.prot {
			t.Fatalf("capacity=%d segment caps = %d/%d/%d, want %d/%d/%d (residual goes to protected below 100)",
				tc.capacity, got.winCap, got.probCap, got.protCap, tc.win, tc.prob, tc.prot)
		}
	}
	// capacity==0 保持全 0：newTestLists 白盒构造显式段容量的中性起点契约。
	zero := newEvictLists(0)
	if zero.winCap != 0 || zero.probCap != 0 || zero.protCap != 0 {
		t.Fatalf("capacity=0 segment caps = %d/%d/%d, want 0/0/0 (white-box neutral start)", zero.winCap, zero.probCap, zero.protCap)
	}
}

// ② alloc/release/free-list：身份清零、LIFO 复用、中性态。
func TestEvictAllocReleaseFreeList(t *testing.T) {
	l := newEvictLists(1000)
	if l.freeHead != nilIdx || len(l.slab) != 0 {
		t.Fatal("initial state: empty free-list, no slab pre-allocation")
	}

	// append 增长：下标顺序分配。
	a := l.alloc(111)
	b := l.alloc(222)
	if a != 0 || b != 1 {
		t.Fatalf("append growth indices = %d/%d, want 0/1", a, b)
	}
	if l.slab[a].keyHash != 111 || l.slab[a].segment != segFree {
		t.Fatal("alloc node: keyHash set, neutral state segFree until pushFront assigns a segment")
	}
	if l.slab[a].prev != nilIdx || l.slab[a].next != nilIdx {
		t.Fatal("alloc node must have no links")
	}

	// 入链后 release：摘链 + 身份清零 + 入 free-list。
	l.pushFront(segWindow, a)
	l.release(a)
	if l.slab[a].keyHash != 0 || l.slab[a].segment != segReleased {
		t.Fatal("release must clear identity fields (keyHash=0, segment=segReleased)")
	}
	if l.freeHead != a {
		t.Fatalf("freeHead=%d, want released index %d", l.freeHead, a)
	}
	if l.winLen != 0 || l.winHead != nilIdx || l.winTail != nilIdx {
		t.Fatal("release must unlink the node from its segment")
	}

	// alloc 优先复用已释放下标。
	c := l.alloc(333)
	if c != a {
		t.Fatalf("alloc reused index %d, want released index %d", c, a)
	}
	if l.slab[c].keyHash != 333 {
		t.Fatal("reused node must carry the new keyHash")
	}
	if l.freeHead != nilIdx {
		t.Fatal("free-list must be empty after popping its only node")
	}

	// free-list 为 next 单链 LIFO：释放顺序 x,y → 头为 y，y.next=x。
	x := l.alloc(1)
	y := l.alloc(2)
	l.release(x)
	l.release(y)
	if l.freeHead != y || l.slab[y].next != x {
		t.Fatalf("free-list LIFO broken: freeHead=%d (want %d), y.next=%d (want %d)", l.freeHead, y, l.slab[y].next, x)
	}
	r1 := l.alloc(7)
	r2 := l.alloc(8)
	if r1 != y || r2 != x {
		t.Fatalf("alloc pop order = %d,%d, want %d,%d (LIFO)", r1, r2, y, x)
	}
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
	if len(l.slab) != n {
		t.Fatalf("slab len=%d, want %d after growth", len(l.slab), n)
	}
	// 增长（append 重分配）后所有旧下标的身份不丢失。
	for idx, h := range want {
		if l.slab[idx].keyHash != h {
			t.Fatalf("after growth slab[%d].keyHash=%d, want %d", idx, l.slab[idx].keyHash, h)
		}
	}
	// 链表不断裂：从 winHead 遍历命中全部节点（先捕获 next）。
	count := 0
	seen := make(map[uint32]bool, n)
	for idx := l.winHead; idx != nilIdx; {
		next := l.slab[idx].next
		if seen[idx] {
			t.Fatal("window list contains a cycle after slab growth")
		}
		seen[idx] = true
		if l.slab[idx].keyHash != want[idx] {
			t.Fatalf("node %d keyHash mismatch after growth", idx)
		}
		count++
		idx = next
	}
	if count != n || l.winLen != n {
		t.Fatalf("traversed=%d winLen=%d, want %d", count, l.winLen, n)
	}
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
		if total := l.winLen + l.probLen + l.protLen; total != uint32(len(alive)) {
			t.Fatalf("op %d: sum of segment Len=%d, tracked alive=%d", op, total, len(alive))
		}
	}
	if len(alive) == 0 {
		t.Fatal("mixed-ops sequence left zero alive nodes; test lost coverage")
	}
}

// ⑤ SLRU：probation 命中晋升、protected 满尾降级、protected/window 命中重插头。
func TestEvictOnAccessSLRU(t *testing.T) {
	l := newTestLists(2, 3, 2)

	// (a) probation 命中 → 晋升 protected 头。
	p := l.alloc(1)
	l.pushFront(segProbation, p)
	l.onAccess(p)
	if l.slab[p].segment != segProtected || l.probLen != 0 || l.protLen != 1 || l.protHead != p {
		t.Fatalf("(a) probation hit must promote: segment=%d probLen=%d protLen=%d protHead=%d",
			l.slab[p].segment, l.probLen, l.protLen, l.protHead)
	}

	// (b) protected 命中 → 重插 protected 头部。
	q := l.alloc(2)
	l.pushFront(segProtected, q) // protected = [q, p]
	l.onAccess(p)                // → [p, q]
	if l.protHead != p || l.protTail != q || l.protLen != 2 {
		t.Fatalf("(b) protected hit must re-insert at head: head=%d tail=%d len=%d", l.protHead, l.protTail, l.protLen)
	}

	// (c) protected 满 → 尾节点降级 probation 头。
	r := l.alloc(3)
	l.pushFront(segProbation, r) // probation = [r]
	l.onAccess(r)                // 晋升 → protected=[r,p,q] 超 protCap=2 → 降级尾 q
	if l.protLen != 2 || l.protHead != r {
		t.Fatalf("(c) after promotion: protLen=%d protHead=%d, want 2/%d", l.protLen, l.protHead, r)
	}
	if l.slab[q].segment != segProbation || l.probHead != q || l.probLen != 1 {
		t.Fatalf("(c) demoted node must go to probation head: segment=%d probHead=%d probLen=%d",
			l.slab[q].segment, l.probHead, l.probLen)
	}

	// (d) window 命中 → 重插 window 头部（段内 LRU 序维护）。
	w1 := l.alloc(11)
	w2 := l.alloc(22)
	l.pushFront(segWindow, w1)
	l.pushFront(segWindow, w2) // window = [w2, w1]
	l.onAccess(w1)             // → [w1, w2]
	if l.winHead != w1 || l.winTail != w2 || l.winLen != 2 {
		t.Fatalf("(d) window hit must re-insert at head: head=%d tail=%d len=%d", l.winHead, l.winTail, l.winLen)
	}

	// (e) segFree 死亡节点：onAccess 静默忽略（陈旧下标容忍，不 panic 不变链）。
	dead := l.alloc(99)
	l.pushFront(segWindow, dead)
	l.release(dead)
	winLenBefore, freeHeadBefore := l.winLen, l.freeHead
	l.onAccess(dead)
	if l.winLen != winLenBefore || l.freeHead != freeHeadBefore || l.slab[dead].keyHash != 0 {
		t.Fatal("(e) onAccess on a freed node must be a no-op")
	}

	checkEvictInvariants(t, l)
}

// ⑥ maintain 准入：estimate stub 构造频率差验证两分支；estimate==nil LRU
// 模式（H1 回退开关）；probation 空冷启动分支；window 超容循环。
func TestEvictMaintainAdmission(t *testing.T) {
	t.Run("CandidateAdmittedVictimEmitted", func(t *testing.T) {
		// winCap=0：单个 window 节点即构成超容（触发条件为 winLen > winCap）。
		// G2 修正：probCap=1/protCap=0 → victim 在场即 main 满（1/1），
		// 1v1 频率比较仅在 main 满时发生（旧语义下 caps=4,4 亦比较，系缺陷）。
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
			if l.slab[idx].segment != segFree {
				t.Error("emit must receive an already-unlinked node (unlink-before-emit)")
			}
			if l.slab[idx].keyHash == 0 {
				t.Error("unlinked node must retain keyHash for removeAt reverse lookup")
			}
		})
		if !slices.Equal(emitted, []uint32{victim}) {
			t.Fatalf("emitted=%v, want [%d] (victim)", emitted, victim)
		}
		if l.probHead != cand || l.slab[cand].segment != segProbation {
			t.Fatalf("candidate not admitted: probHead=%d segment=%d", l.probHead, l.slab[cand].segment)
		}
		if l.winLen != 0 || l.probLen != 1 {
			t.Fatalf("winLen=%d probLen=%d, want 0/1", l.winLen, l.probLen)
		}
		checkEvictInvariants(t, l)
	})

	t.Run("CandidateRejectedOnTieOrLowerFreq", func(t *testing.T) {
		// 平局拒绝：契约为准入需严格大于（est(cand) > est(victim)）。
		// G2 修正：probCap=1/protCap=0 → victim 在场即 main 满（1/1），
		// 平局比较仅在 main 满时发生（main 未满时直接准入，见新增用例）。
		l := newTestLists(0, 1, 0)
		victim := l.alloc(101)
		l.pushFront(segProbation, victim)
		cand := l.alloc(202)
		l.pushFront(segWindow, cand)

		var emitted []uint32
		est := func(uint64) uint8 { return 3 } // 频率相同
		l.maintain(est, func(idx uint32) { emitted = append(emitted, idx) })
		if !slices.Equal(emitted, []uint32{cand}) {
			t.Fatalf("emitted=%v, want [%d] (candidate rejected)", emitted, cand)
		}
		// victim 留在 probation 尾，未受影响。
		if l.probTail != victim || l.probLen != 1 || l.slab[victim].segment != segProbation {
			t.Fatal("victim must stay in probation on candidate rejection")
		}
		// candidate 已摘链但身份保留（emit → removeAt 可正常反查删除）。
		if l.slab[cand].segment != segFree || l.slab[cand].keyHash != 202 {
			t.Fatalf("rejected candidate: segment=%d keyHash=%d, want segFree/202", l.slab[cand].segment, l.slab[cand].keyHash)
		}
		if l.winLen != 0 {
			t.Fatalf("winLen=%d, want 0", l.winLen)
		}
		checkEvictInvariants(t, l)
	})

	t.Run("EmptyProbationColdStartAdmits", func(t *testing.T) {
		// probation 空 → main 必未满 → 直接准入（G2 修正后由 main-未满分支
		// 承载；main 满但 probation 空的防御分支见下方专用用例）。
		l := newTestLists(0, 4, 4)
		cand := l.alloc(7)
		l.pushFront(segWindow, cand)
		var emitted []uint32
		l.maintain(func(uint64) uint8 { return 0 }, func(idx uint32) { emitted = append(emitted, idx) })
		if len(emitted) != 0 {
			t.Fatalf("cold start must not emit, got %v", emitted)
		}
		if l.probHead != cand || l.probLen != 1 || l.winLen != 0 {
			t.Fatal("cold start: candidate must enter probation head directly")
		}
		checkEvictInvariants(t, l)
	})

	t.Run("MainNotFullAdmitsWithoutComparison", func(t *testing.T) {
		// G2 修正核心用例：main（probation+protected）未满时，candidate
		// 直接准入 probation 头，不做任何频率比较——即使 candidate 频率
		// 低于 victim（Caffeine/W-TinyLFU 标准语义；旧实现总是 1v1，
		// 导致 main 永远填不满、命中率坍塌）。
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
		if len(emitted) != 0 {
			t.Fatalf("main not full must admit without emitting, got emitted=%v", emitted)
		}
		if estCalls != 0 {
			t.Fatalf("main not full must not invoke frequency comparison, estCalls=%d", estCalls)
		}
		if l.probHead != cand || l.probLen != 3 {
			t.Fatalf("candidate must be admitted at probation head: probHead=%d probLen=%d", l.probHead, l.probLen)
		}
		if l.probTail != v1 || l.protLen != 1 || l.winLen != 0 {
			t.Fatalf("victims must stay untouched: probTail=%d protLen=%d winLen=%d", l.probTail, l.protLen, l.winLen)
		}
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
		if !slices.Equal(emitted, []uint32{v0}) {
			t.Fatalf("emitted=%v, want [%d] (probation tail victim)", emitted, v0)
		}
		if l.probHead != cand || l.probTail != v1 || l.probLen != 2 {
			t.Fatalf("candidate must replace victim at probation head: head=%d tail=%d len=%d", l.probHead, l.probTail, l.probLen)
		}
		if l.protLen != 2 || l.winLen != 0 {
			t.Fatalf("protected must stay untouched: protLen=%d winLen=%d", l.protLen, l.winLen)
		}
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
		if len(emitted) != 0 {
			t.Fatalf("defensive admit must not emit, got %v", emitted)
		}
		if l.probHead != cand || l.probLen != 1 || l.protLen != 2 || l.winLen != 0 {
			t.Fatal("candidate must be admitted into the empty probation")
		}
		checkEvictInvariants(t, l)
	})

	t.Run("NilEstimateLRUModeIgnoresMainFullness", func(t *testing.T) {
		// LRU 回退 seam（estimate==nil，H1 预案）语义冻结：不受 main 满度
		// 影响，仍以「probation 超容」为唯一回压条件。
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
		if !slices.Equal(emitted, []uint32{old}) {
			t.Fatalf("LRU mode emitted=%v, want [%d] (probation overflow tail)", emitted, old)
		}
		if l.probHead != cand || l.probLen != 1 || l.protLen != 2 || l.winLen != 0 {
			t.Fatalf("LRU mode: probHead=%d probLen=%d protLen=%d winLen=%d", l.probHead, l.probLen, l.protLen, l.winLen)
		}
		checkEvictInvariants(t, l)
	})

	t.Run("NilEstimateLRUMode", func(t *testing.T) {
		// H1 回退预案开关：estimate==nil → candidate 无条件准入，
		// probation 超容则 emit 其尾部。
		l := newTestLists(0, 1, 4)
		old := l.alloc(1)
		l.pushFront(segProbation, old) // probation = [old]，已达 probCap=1
		cand := l.alloc(2)
		l.pushFront(segWindow, cand)

		var emitted []uint32
		l.maintain(nil, func(idx uint32) { emitted = append(emitted, idx) })
		if !slices.Equal(emitted, []uint32{old}) {
			t.Fatalf("LRU mode emitted=%v, want [%d] (probation overflow tail)", emitted, old)
		}
		if l.probHead != cand || l.probLen != 1 || l.winLen != 0 {
			t.Fatalf("LRU mode: cand must be probation head, probLen=%d winLen=%d", l.probLen, l.winLen)
		}
		if l.slab[old].segment != segFree || l.slab[old].keyHash != 1 {
			t.Fatal("emitted node must be unlinked with identity retained")
		}
		checkEvictInvariants(t, l)
	})

	t.Run("NilEstimateLRUModeNoOverflowNoEmit", func(t *testing.T) {
		l := newTestLists(0, 4, 4)
		cand := l.alloc(5)
		l.pushFront(segWindow, cand)
		var emitted []uint32
		l.maintain(nil, func(idx uint32) { emitted = append(emitted, idx) })
		if len(emitted) != 0 || l.probHead != cand {
			t.Fatalf("LRU mode without overflow must not emit: emitted=%v probHead=%d", emitted, l.probHead)
		}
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
		if !slices.Equal(emitted, []uint32{w1}) {
			t.Fatalf("emitted=%v, want [%d]", emitted, w1)
		}
		if l.winLen != 1 || l.winHead != w3 {
			t.Fatalf("window must keep only w3: winLen=%d winHead=%d", l.winLen, l.winHead)
		}
		if l.probHead != w2 || l.probTail != w2 || l.probLen != 1 {
			t.Fatal("probation must hold w2 after overflow emit")
		}
		checkEvictInvariants(t, l)
	})
}

// ⑦ pickBudgetVictim：probTail → protTail → winTail；全空 nilIdx；仅挑选不摘链。
func TestEvictPickBudgetVictim(t *testing.T) {
	l := newTestLists(4, 4, 4)
	if l.pickBudgetVictim() != nilIdx {
		t.Fatal("empty lists must return nilIdx")
	}
	w := l.alloc(1)
	l.pushFront(segWindow, w)
	if got := l.pickBudgetVictim(); got != w {
		t.Fatalf("window-only: got %d, want winTail %d", got, w)
	}
	p := l.alloc(2)
	l.pushFront(segProtected, p)
	if got := l.pickBudgetVictim(); got != p {
		t.Fatalf("protected present: got %d, want protTail %d", got, p)
	}
	q1 := l.alloc(3)
	l.pushFront(segProbation, q1)
	q2 := l.alloc(4)
	l.pushFront(segProbation, q2) // probation = [q2, q1]，尾 = q1
	if got := l.pickBudgetVictim(); got != q1 {
		t.Fatalf("probation present: got %d, want probTail %d (tail, not head)", got, q1)
	}
	// 仅挑选不摘链：链表状态必须不变。
	if l.probLen != 2 || l.probTail != q1 || l.slab[q1].segment != segProbation {
		t.Fatal("pickBudgetVictim must not mutate the lists")
	}
	// probation 清空 → 退回 protTail。
	l.unlink(q1)
	l.unlink(q2)
	if got := l.pickBudgetVictim(); got != p {
		t.Fatalf("probation empty: got %d, want protTail %d", got, p)
	}
	// protected 清空 → 退回 winTail。
	l.unlink(p)
	if got := l.pickBudgetVictim(); got != w {
		t.Fatalf("protected empty: got %d, want winTail %d", got, w)
	}
	checkEvictInvariants(t, l)
}

// ⑦b budgetVictim（W8a 裁决 A · 2026-11-30：预算执法接入 W-TinyLFU 频率
// 比较）：estimate 模式 candidate=winTail vs victim=probTail（probation 空
// 则 protTail）——estimate 严格高者存活（严格大于才逐 victim，否则含平局
// 逐 candidate，与 maintain 容量 1v1 的平局拒绝语义一致）；main 空 →
// winTail；estimate==nil（LRU 回退 seam，铁律 #8 语义冻结）或 winLen==0 →
// pickBudgetVictim 位置序。仅挑选不摘链。
func TestEvictBudgetVictimFrequencySemantics(t *testing.T) {
	estOf := func(m map[uint64]uint8) func(uint64) uint8 {
		return func(h uint64) uint8 { return m[h] }
	}
	l := newTestLists(4, 4, 4)

	// 三段全空：任何 seam → nilIdx（收敛护栏由调用方 enforceBudget 处理）。
	if got := l.budgetVictim(estOf(nil)); got != nilIdx {
		t.Fatalf("empty lists: got %d, want nilIdx", got)
	}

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
	if got := l.budgetVictim(estOf(map[uint64]uint8{11: 9, 21: 1})); got != p1 {
		t.Fatalf("hotter candidate: got %d, want victim probTail %d", got, p1)
	}
	// 平局 → 拒绝 candidate（maintain 1v1 平局语义对齐）。
	if got := l.budgetVictim(estOf(map[uint64]uint8{11: 5, 21: 5})); got != w1 {
		t.Fatalf("tie: got %d, want candidate winTail %d", got, w1)
	}
	// candidate 频率更低 → 拒绝 candidate。
	if got := l.budgetVictim(estOf(map[uint64]uint8{11: 1, 21: 9})); got != w1 {
		t.Fatalf("colder candidate: got %d, want candidate winTail %d", got, w1)
	}
	// 仅挑选不摘链：链表状态必须不变。
	if l.winLen != 2 || l.probLen != 2 || l.protLen != 1 || l.winTail != w1 || l.probTail != p1 {
		t.Fatal("budgetVictim must not mutate the lists")
	}

	// probation 空 → victim 退 protTail，比较语义不变。
	l.unlink(p1)
	l.unlink(p2)
	if got := l.budgetVictim(estOf(map[uint64]uint8{11: 9, 31: 1})); got != q1 {
		t.Fatalf("probation empty, hotter candidate: got %d, want protTail victim %d", got, q1)
	}
	if got := l.budgetVictim(estOf(map[uint64]uint8{11: 1, 31: 9})); got != w1 {
		t.Fatalf("probation empty, colder candidate: got %d, want candidate %d", got, w1)
	}

	// main 空 → 无条件逐 winTail（无比较对象，不做频率查询）。
	l.unlink(q1)
	if got := l.budgetVictim(estOf(map[uint64]uint8{11: 0})); got != w1 {
		t.Fatalf("main empty: got %d, want winTail %d", got, w1)
	}

	// winLen==0 → 位置序回退（即使 estimate 非 nil）：probation 重新放一条，
	// 必须返回 probTail 而非 nilIdx。
	l.unlink(w1)
	l.unlink(w2)
	p3 := l.alloc(41)
	l.pushFront(segProbation, p3)
	if got := l.budgetVictim(estOf(map[uint64]uint8{41: 0})); got != p3 {
		t.Fatalf("empty window: got %d, want positional probTail %d", got, p3)
	}

	// nil seam 平价（回退开关语义冻结）：budgetVictim(nil) ≡ pickBudgetVictim，
	// 覆盖 probation-only 与 window-only 两种构型。
	if got := l.budgetVictim(nil); got != l.pickBudgetVictim() {
		t.Fatalf("nil estimate (probation-only): got %d, want positional %d", got, l.pickBudgetVictim())
	}
	w3 := l.alloc(51)
	l.pushFront(segWindow, w3)
	if got := l.budgetVictim(nil); got != l.pickBudgetVictim() {
		t.Fatalf("nil estimate (window+probation): got %d, want positional %d", got, l.pickBudgetVictim())
	}
	checkEvictInvariants(t, l)
}

// ⑧ shard 胶水：insertEntry / touchNode / removeAt（正查删除、costSum 扣减、
// 已释放 idx → ok=false 不 panic、nilIdx/越界 → ok=false 不 panic）。
func TestEvictShardGlueInsertTouchRemove(t *testing.T) {
	s := newShard[string, string](&Cache[string, string]{}, 0, 1<<10)
	h1 := xxhash.Sum64String("k1")
	h2 := xxhash.Sum64String("k2")

	// 夹具：T5 起 set 自身接线 insertEntry（entry.idx 随之写入），M1 期的
	// 白盒修补退役——直接从 items 读取生产下标（原"模拟接线后状态"成为现实）。
	s.set("k1", "v1", h1, 0, 5)
	idx1 := s.items[h1].idx
	if s.lists.slab[idx1].keyHash != h1 || s.lists.slab[idx1].segment != segWindow {
		t.Fatal("insertEntry must alloc a node carrying keyHash and link it into window")
	}
	if s.lists.winHead != idx1 || s.lists.winLen != 1 {
		t.Fatal("insertEntry must insert at window head")
	}

	s.set("k2", "v2", h2, 0, 7)
	idx2 := s.items[h2].idx // window = [idx2, idx1]

	// touchNode：命中尾节点 → 重插头。
	s.touchNode(idx1)
	if s.lists.winHead != idx1 || s.lists.winTail != idx2 {
		t.Fatalf("touchNode must re-insert at head: winHead=%d winTail=%d", s.lists.winHead, s.lists.winTail)
	}

	// removeAt 正查删除：返回 entry、items 删除、costSum 扣减、节点释放。
	costBefore := s.costSum
	got, ok := s.removeAt(idx1)
	if !ok || got.key != "k1" || got.value != "v1" || got.cost != 5 {
		t.Fatalf("removeAt = (%+v, %v), want key=k1 value=v1 cost=5 true", got, ok)
	}
	if _, exists := s.items[h1]; exists {
		t.Fatal("removeAt must delete items[keyHash]")
	}
	if s.costSum != costBefore-5 {
		t.Fatalf("costSum=%d, want %d", s.costSum, costBefore-5)
	}
	if s.lists.slab[idx1].keyHash != 0 || s.lists.slab[idx1].segment != segReleased {
		t.Fatal("removeAt must release the node (identity cleared, segReleased death mark)")
	}
	if s.lists.freeHead != idx1 {
		t.Fatal("released node must enter the free-list")
	}

	// 已释放 idx 再次 removeAt → ok=false，不 panic（幂等安全）。
	if _, ok := s.removeAt(idx1); ok {
		t.Fatal("removeAt on a released idx must return false")
	}
	// nilIdx / 越界下标 → ok=false，不 panic。
	if _, ok := s.removeAt(nilIdx); ok {
		t.Fatal("removeAt(nilIdx) must return false")
	}
	if _, ok := s.removeAt(uint32(len(s.lists.slab)) + 100); ok {
		t.Fatal("removeAt(out-of-range) must return false")
	}
	checkEvictInvariants(t, s.lists)
}

// P3-1 回归（评估报告 Wave1-P3-1）：removeAt 与 ttlEntryAt 均有 nilIdx/
// 越界守卫，onAccess 是唯一无守卫的 slab 访问点——防御口径不对称，白盒
// 注入 nilIdx 即 index out of range panic（实证 [4294967295]）。修复：
// onAccess 头部加与 removeAt 同款守卫（早返回），touchNode 传导之。
func TestTouchNodeNilIdxAndOutOfRangeAreSafe(t *testing.T) {
	s := newShard[string, string](&Cache[string, string]{}, 0, 1<<10)

	// nilIdx / 越界下标：静默忽略，不 panic（与 removeAt/ttlEntryAt 同口径）。
	s.touchNode(nilIdx)
	s.touchNode(uint32(len(s.lists.slab)) + 100)

	// 守卫不得影响正常下标：插入并 touch 仍重插 window 头。
	h1 := xxhash.Sum64String("k1")
	s.set("k1", "v1", h1, 0, 5)
	idx1 := s.items[h1].idx
	s.touchNode(idx1)
	if s.lists.winHead != idx1 || s.lists.winLen != 1 {
		t.Fatalf("winHead=%d winLen=%d, want head=%d len=1 (guard must not affect valid indices)",
			s.lists.winHead, s.lists.winLen, idx1)
	}
	checkEvictInvariants(t, s.lists)
}

// ⑧b CARRY-P2-A（第 1 轮 P2-A 方案落地，探针 R4/D2 复现）：零哈希哨兵
// 重载——keyHash==0 是合法哈希值，不得与"已释放"哨兵重载。已摘链未释放
// 的零哈希节点（maintain"先摘链后 emit"产物：segFree 死亡标记 + keyHash=0
// 保留）经 removeAt 必须成功删除并归还 free-list。修复前 RED：旧幂等判定
// `segFree && keyHash==0` 误判为已释放 → 返回 false → 僵尸条目（items
// 滞留、costSum 未扣、节点泄漏 24B）。生产触发需 xxhash64(key)==0
// （随机键 ~2^-64，实际不可达），但不变量破绽必须封堵。
func TestRemoveAtZeroHashUnlinkedNode(t *testing.T) {
	s := newShard[string, string](&Cache[string, string]{}, 0, 1<<10)
	idx := s.insertEntry(0) // alloc(keyHash=0) + pushFront(window)
	s.items[0] = entry[string, string]{key: "zero", value: "v", idx: idx, cost: 3}
	s.costSum = 3

	// maintain emit 形态：摘链但身份保留（segFree + keyHash=0）。
	s.lists.unlink(idx)

	e, ok := s.removeAt(idx)
	if !ok {
		t.Fatal("removeAt on an unlinked zero-hash node must succeed (keyHash==0 is a legal hash, not the released sentinel)")
	}
	if e.key != "zero" || e.value != "v" || e.cost != 3 {
		t.Fatalf("removeAt = (%+v), want key=zero value=v cost=3", e)
	}
	if _, exists := s.items[0]; exists {
		t.Fatal("items[0] must be deleted (no zombie entry)")
	}
	if s.costSum != 0 {
		t.Fatalf("costSum = %d, want 0 (zero-hash entry fully accounted)", s.costSum)
	}
	// 节点必须归还 free-list（修复前泄漏：segment 滞留 segFree、不入链），
	// 且带 segReleased 已释放终态 + 身份清零。
	if s.lists.freeHead != idx {
		t.Fatalf("freeHead = %d, want the released node %d (no node leak)", s.lists.freeHead, idx)
	}
	if s.lists.slab[idx].segment != segReleased || s.lists.slab[idx].keyHash != 0 {
		t.Fatal("released zero-hash node must carry the segReleased death mark with cleared identity")
	}
	// 释放后幂等：removeAt/release 重复调用安全无副作用（不二次入链成环）。
	if _, ok := s.removeAt(idx); ok {
		t.Fatal("removeAt on a released node must return false")
	}
	headBefore := s.lists.freeHead
	s.lists.release(idx)
	if s.lists.freeHead != headBefore {
		t.Fatal("release must be idempotent on a released node (no double free-list push)")
	}
	checkEvictInvariants(t, s.lists)
}

// ⑧c R4-P3-1 回归（2026-12-01 审计报告）：removeAt 反查缺 entry.idx ==
// idx 交叉校验——同文件 ttlEntryAt 有此校验，防御口径不一致。白盒注入
// 错位下标（slab 活节点与 items 槽位非 1:1 的病态态，同 keyHash 双活
// 节点）：反查命中的条目 idx 与传入下标不符时，必须静默拒绝 (零值,false)
// 而非误删真条目 + 释放错误节点（真节点泄漏）。生产不可达（set 覆写复用
// 同节点保证 1:1），纯防御深度对齐。
func TestRemoveAtEntryIdxMismatchIsRejected(t *testing.T) {
	s := newShard[string, string](&Cache[string, string]{}, 0, 1<<10)
	h := xxhash.Sum64String("k")
	// 病态态：节点 A/B 同 keyHash 双活，items[h].idx 指向 B——removeAt(A)
	// 反查命中 items[h]，但 e.idx(B) 与传入 A 错位。
	idxA := s.insertEntry(h)
	idxB := s.insertEntry(h)
	s.items[h] = entry[string, string]{key: "k", value: "v", idx: idxB, cost: 5}
	s.costSum = 5

	if e, ok := s.removeAt(idxA); ok {
		t.Fatalf("removeAt on idx-mismatched node = (%+v, true), want (zero, false) (reject like ttlEntryAt)", e)
	}
	// 拒绝必须零副作用：items[h] 原样保留、costSum 不扣、节点 A 不释放。
	if _, exists := s.items[h]; !exists {
		t.Fatal("items[h] must survive a rejected removeAt (no wrongful delete)")
	}
	if s.costSum != 5 {
		t.Fatalf("costSum = %d, want 5 (no deduction on rejection)", s.costSum)
	}
	if seg := s.lists.slab[idxA].segment; seg != segWindow {
		t.Fatalf("node A segment = %d, want segWindow (must not be released)", seg)
	}
	// 对照正路径：idx 一致的 removeAt 照常删除（守卫不误伤）。
	if e, ok := s.removeAt(idxB); !ok || e.key != "k" || e.cost != 5 {
		t.Fatalf("removeAt on the matching idx = (%+v, %v), want key=k cost=5 true", e, ok)
	}
	if _, exists := s.items[h]; exists {
		t.Fatal("items[h] must be deleted by the matching removeAt")
	}
	if s.costSum != 0 {
		t.Fatalf("costSum = %d, want 0", s.costSum)
	}
	checkEvictInvariants(t, s.lists)
}

// ③c R4-P3-2 回归（2026-12-01 审计报告）：unlink 不挡 segReleased 哨兵
// （仅挡 segFree）——防御口径缺口（对照 release 的幂等判定）。误调于已
// 释放节点会把 free-list 复用的 next 单链当作段链修补：切断 free-list
// （next 清 nilIdx，其后空闲节点永久丢失）+ 终态降级（segReleased →
// segFree，幂等判定失效后二次 release 即自环）。生产不可达（release 先
// 挡 segReleased；onAccess/maintain 只碰在链节点），纯防御深度对齐。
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
	if l.freeHead != w2 {
		t.Fatalf("freeHead = %d, want %d (free-list head must not move)", l.freeHead, w2)
	}
	if l.slab[w2].next != w1 {
		t.Fatalf("released node next = %d, want %d (free-list link must stay intact)", l.slab[w2].next, w1)
	}
	if l.slab[w2].segment != segReleased {
		t.Fatalf("released node segment = %d, want segReleased (terminal state must not degrade)", l.slab[w2].segment)
	}
	// 重复误用仍安全（守卫路径幂等）。
	l.unlink(w2)
	if l.slab[w2].next != w1 || l.slab[w2].segment != segReleased {
		t.Fatal("repeated unlink on a released node must stay a no-op")
	}
	// 守卫不误伤正常路径：free-list 弹出复用的节点入链后 unlink 照常摘链。
	w3 := l.alloc(3) // 弹出 w2 复用
	l.pushFront(segWindow, w3)
	l.unlink(w3)
	if l.slab[w3].segment != segFree || l.winLen != 0 {
		t.Fatalf("live node unlink: segment=%d winLen=%d, want segFree and 0", l.slab[w3].segment, l.winLen)
	}
	checkEvictInvariants(t, l)
}

// ⑧补 maintain→emit→removeAt 生产模式集成（T5 接线形态的白盒预演）：
// emit 收到"已摘链未释放"节点，removeAt 必须能正常反查删除。
func TestEvictShardMaintainEmitRemoveAtIntegration(t *testing.T) {
	s := newShard[string, int](&Cache[string, int]{}, 0, 1<<10)
	s.lists.winCap = 1
	// G2 修正：probCap=1/protCap=0 → main 满阈值 1，第二个 window 溢出
	// 候选即触发 1v1 频率比较（旧 caps=4,4 下 main 未满、恒直接准入）。
	s.lists.probCap = 1
	s.lists.protCap = 0

	keys := []string{"ka", "kb", "kc"}
	costs := []int64{2, 3, 4}
	hashes := make([]uint64, len(keys))
	for i, k := range keys {
		h := xxhash.Sum64String(k)
		hashes[i] = h
		// 夹具：T5 起 set 自带 maintain（winCap=1 下会在构造期提前淘汰），
		// 本测试需要精确控制"window 三节点并存"的初始状态 → 直接以
		// insertEntry + items 直写构造，把 maintain 留给下方手工驱动。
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
		// 生产 emit 模式（T5 接线后还会做 totalCost 扣减，此处不越权）。
		e, ok := s.removeAt(idx)
		if !ok {
			t.Error("removeAt on emitted (unlinked, not yet released) node must succeed")
			return
		}
		removedKeys = append(removedKeys, e.key)
		removedCost += e.cost
	})
	if !slices.Equal(removedKeys, []string{"ka"}) || removedCost != 2 {
		t.Fatalf("removed=%v cost=%d, want [ka] cost 2", removedKeys, removedCost)
	}
	if _, exists := s.items[hashes[0]]; exists {
		t.Fatal("ka must be gone from items")
	}
	if s.costSum != 3+4 {
		t.Fatalf("costSum=%d, want 7", s.costSum)
	}
	// kb 准入 probation，kc 留守 window。
	if seg := s.lists.slab[s.items[hashes[1]].idx].segment; seg != segProbation {
		t.Fatalf("kb segment=%d, want segProbation (admitted)", seg)
	}
	if s.lists.winLen != 1 || s.lists.winHead != s.items[hashes[2]].idx {
		t.Fatal("kc must remain the only window node")
	}
	checkEvictInvariants(t, s.lists)
}

// ⑨ ttlIdx 陈旧容忍：removeAt 不维护 ttlIdx（惰性压实归 T5 janitor，CR-4）。
func TestEvictTTLIdxStaleTolerance(t *testing.T) {
	s := newShard[string, string](&Cache[string, string]{}, 0, 1<<10)
	h := xxhash.Sum64String("k")
	// T5 接线：expireAt>0 时 set 自动追加 ttlIdx（原"模拟 T5 接线"的白盒
	// 夹具成为生产现实——直接从 items 读取下标）。
	s.set("k", "v", h, 123, 4)
	idx := s.items[h].idx
	before := slices.Clone(s.ttlIdx)

	if _, ok := s.removeAt(idx); !ok {
		t.Fatal("removeAt must succeed on a live node")
	}
	// 契约：removeAt 后 ttlIdx 原样保留陈旧下标（O(1) 删除会破坏顺序，
	// 由 janitor 抽样时 swap-remove 压实）。
	if !slices.Equal(s.ttlIdx, before) {
		t.Fatalf("ttlIdx=%v, want unchanged %v", s.ttlIdx, before)
	}
	// 陈旧下标的识别依据：节点已带 segReleased 死亡标记（ttlEntryAt 判活
	// 以 segment >= segFree 拒绝，CARRY-P2-A）。
	if s.lists.slab[idx].segment != segReleased || s.lists.slab[idx].keyHash != 0 {
		t.Fatal("released node must carry the segReleased death mark for janitor staleness detection")
	}
}
