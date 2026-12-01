package cache

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
)

// newCapturingLogger 返回一个 logr.Logger，将每条格式化后的记录追加到
// *lines。测试局部辅助函数（testhelper_test.go 归 Task 2 所有，本文件
// 不得定义 fakeClock/zipfStream/assertNoAllocs 符号）。
func newCapturingLogger(lines *[]string) logr.Logger {
	return funcr.New(func(prefix, args string) {
		*lines = append(*lines, args)
	}, funcr.Options{})
}

func TestNewPanicsOnInvalidConfig(t *testing.T) {
	cases := []struct {
		name    string
		want    string // panic 值必须包含的子串
		connect func()
	}{
		{
			name: "negative MaxCost",
			want: "MaxCost",
			connect: func() {
				New[string, string](Options[string, string]{MaxCost: -1})
			},
		},
		{
			name: "negative Shards",
			want: "Shards",
			connect: func() {
				New[string, string](Options[string, string]{Shards: -1})
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				r := recover()
				if r == nil {
					t.Fatalf("New did not panic (%s)", tc.name)
				}
				if msg := fmt.Sprint(r); !strings.Contains(msg, tc.want) {
					t.Fatalf("panic %q does not mention %q", msg, tc.want)
				}
			}()
			tc.connect()
		})
	}
}

func TestNewNormalizesShards(t *testing.T) {
	t.Run("zero defaults to power of two at least NumCPU", func(t *testing.T) {
		var lines []string
		c := New[string, string](Options[string, string]{Logger: newCapturingLogger(&lines)})
		defer c.Close()

		// 独立判定基准（oracle）：>= NumCPU 的最小 2 的幂。
		want := 1
		for want < runtime.NumCPU() {
			want *= 2
		}
		if len(c.shards) != want {
			t.Fatalf("len(shards) = %d, want %d", len(c.shards), want)
		}
		if c.shardMask != uint64(want)-1 {
			t.Fatalf("shardMask = %d, want %d", c.shardMask, uint64(want)-1)
		}
		joined := strings.Join(lines, "\n")
		if !strings.Contains(joined, "options adjusted") {
			t.Fatalf("expected %q Info log, got %q", "options adjusted", joined)
		}
	})

	t.Run("non power of two rounds up", func(t *testing.T) {
		var lines []string
		c := New[string, string](Options[string, string]{Shards: 3, Logger: newCapturingLogger(&lines)})
		defer c.Close()
		if len(c.shards) != 4 {
			t.Fatalf("len(shards) = %d, want 4", len(c.shards))
		}
		if !strings.Contains(strings.Join(lines, "\n"), "options adjusted") {
			t.Fatal("expected options adjusted Info log for non power-of-two Shards")
		}
	})

	t.Run("explicit power of two unchanged", func(t *testing.T) {
		c := New[string, string](Options[string, string]{Shards: 8})
		defer c.Close()
		if len(c.shards) != 8 || c.shardMask != 7 {
			t.Fatalf("len(shards) = %d, mask = %d, want 8/7", len(c.shards), c.shardMask)
		}
	})
}

// P1-2 回归（评估报告 Wave1-P1-2）：Shards 是唯一无上限护栏的数值配置
// （对照 MaxCost 的 MaxUint32 钳制，evict.go deriveCapacity）——1<<30 是
// 合法输入（正数、2 的幂，连非 2 幂归一化日志都不触发），New 内
// make([]*shard, 2^30)=8GB 指针数组 + 每分片 map/链表构造 → 进程 OOM。
// 修复：normalizeOptions 将 Shards 钳制到包内上限 shardUpperBound（不进
// Options——铁律 #6），钳到 2 的幂无需再归一化，沿既有惯例打 Info 日志。
func TestNewClampsShardsUpperBound(t *testing.T) {
	var lines []string
	c := New[string, string](Options[string, string]{Shards: 1 << 30, Logger: newCapturingLogger(&lines)})
	defer c.Close()

	const want = 1 << 12
	if len(c.shards) != want {
		t.Fatalf("len(shards) = %d, want %d (oversized Shards must clamp to the internal upper bound)",
			len(c.shards), want)
	}
	if c.shardMask != uint64(want)-1 {
		t.Fatalf("shardMask = %d, want %d", c.shardMask, uint64(want)-1)
	}
	if !strings.Contains(strings.Join(lines, "\n"), "options adjusted") {
		t.Fatalf("expected %q Info log for the clamp, got %q", "options adjusted", strings.Join(lines, "\n"))
	}
	// 钳制后基础功能必须可用（分片路由与哈希定位不受影响）。
	c.Set("k", "v")
	if v, ok := c.Get("k"); !ok || v != "v" {
		t.Fatalf("Get = (%q, %v), want (v, true)", v, ok)
	}
}

func TestNewDefaultsLoggerToDiscard(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 2})
	defer c.Close()
	if c.opts.logger != logr.Discard() {
		t.Fatal("zero-value Logger must normalize to logr.Discard()")
	}
	// 调用必须 nil 安全（Discard 语义）。
	c.opts.logger.Info("no panic")
	c.opts.logger.Error(nil, "no panic")
}

func TestRemovalCauseString(t *testing.T) {
	// 枚举顺序属于 API 契约（docs/06 §4，SemVer：取值稳定）。
	if RemovalCauseEvicted != 0 || RemovalCauseExpired != 1 ||
		RemovalCauseDeleted != 2 || RemovalCauseReplaced != 3 {
		t.Fatal("RemovalCause iota order changed; this is a breaking API change")
	}
	cases := map[RemovalCause]string{
		RemovalCauseEvicted:  "evicted",
		RemovalCauseExpired:  "expired",
		RemovalCauseDeleted:  "deleted",
		RemovalCauseReplaced: "replaced",
		RemovalCause(99):     "unknown",
	}
	for cause, want := range cases {
		if got := cause.String(); got != want {
			t.Errorf("RemovalCause(%d).String() = %q, want %q", uint8(cause), got, want)
		}
	}
}

func TestGetMissReturnsZeroValue(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 4})
	defer c.Close()
	if v, ok := c.Get("missing"); ok || v != "" {
		t.Fatalf("Get(missing) = (%q, %v), want (\"\", false)", v, ok)
	}

	ci := New[int, int](Options[int, int]{Shards: 4})
	defer ci.Close()
	if v, ok := ci.Get(7); ok || v != 0 {
		t.Fatalf("Get(7) = (%d, %v), want (0, false)", v, ok)
	}
}

func TestSetGetRoundTrip(t *testing.T) {
	t.Run("K=string,V=string", func(t *testing.T) {
		c := New[string, string](Options[string, string]{Shards: 4})
		defer c.Close()
		c.Set("user:1", "alice")
		if v, ok := c.Get("user:1"); !ok || v != "alice" {
			t.Fatalf("Get = (%q, %v), want (alice, true)", v, ok)
		}
	})
	t.Run("K=int,V=int", func(t *testing.T) {
		c := New[int, int](Options[int, int]{Shards: 4})
		defer c.Close()
		c.Set(42, 43)
		if v, ok := c.Get(42); !ok || v != 43 {
			t.Fatalf("Get = (%d, %v), want (43, true)", v, ok)
		}
	})
	t.Run("no TTL by default", func(t *testing.T) {
		c := New[string, string](Options[string, string]{Shards: 2})
		defer c.Close()
		c.Set("k", "v")
		h := c.hashFn("k")
		sh := c.shards[h&c.shardMask]
		e := sh.items[h]
		if e.expireAt != 0 {
			t.Fatalf("expireAt = %d, want 0 (no DefaultTTL)", e.expireAt)
		}
		if e.key != "k" || e.value != "v" || e.cost != 1 {
			t.Fatalf("entry = %+v, want key=k value=v cost=1", e)
		}
		// T5 接线：set 经 insertEntry 写入有效 slab 下标（M1 的 nilIdx 哨兵退役），
		// 节点携带 keyHash 且位于 window 段（docs/07 §2）。
		if e.idx == ^uint32(0) || e.idx >= uint32(len(sh.lists.slab)) {
			t.Fatalf("entry.idx = %d, want a valid slab index after T5 wiring", e.idx)
		}
		if n := sh.lists.slab[e.idx]; n.keyHash != h || n.segment != segWindow {
			t.Fatalf("slab node = keyHash %d segment %d, want keyHash %d segWindow(%d)",
				n.keyHash, n.segment, h, segWindow)
		}
	})
}

func TestSetOverwriteSyncsCostSumAndTotalCost(t *testing.T) {
	c := New[string, string](Options[string, string]{
		Shards:   1,
		CostFunc: func(k, v string) int64 { return int64(len(v)) },
	})
	defer c.Close()

	c.Set("k", "aaaaa") // 成本 5
	if got := c.shards[0].costSum; got != 5 {
		t.Fatalf("costSum = %d, want 5", got)
	}
	if got := c.totalCost.Load(); got != 5 {
		t.Fatalf("totalCost = %d, want 5", got)
	}

	c.Set("k", "aaa") // 覆写，成本 3，增量 -2
	if v, ok := c.Get("k"); !ok || v != "aaa" {
		t.Fatalf("Get after overwrite = (%q, %v), want (aaa, true)", v, ok)
	}
	if got := c.shards[0].costSum; got != 3 {
		t.Fatalf("costSum = %d, want 3 (differential correction)", got)
	}
	if got := c.totalCost.Load(); got != 3 {
		t.Fatalf("totalCost = %d, want 3 (in sync with costSum)", got)
	}

	c.Set("other", "xx") // 成本 2
	if got := c.shards[0].costSum; got != 5 {
		t.Fatalf("costSum = %d, want 5", got)
	}
	if got := c.totalCost.Load(); got != 5 {
		t.Fatalf("totalCost = %d, want 5", got)
	}
}

func TestSetWithTTLWritesExpireAt(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1})
	defer c.Close()
	// T5: 覆写 c.now 前先停 janitor——后台 tick 会读取 c.now，必须先经
	// shutdown 建立 happens-before，否则 -race 将报告无同步读写冲突。
	if !c.janitor.shutdown(time.Second) {
		t.Fatal("janitor shutdown must succeed")
	}
	// 内联闭包假时钟（具名辅助类型归 Task 2 所有）。
	var nowV int64 = 1_700_000_000_000_000_000
	c.now = func() int64 { return atomic.LoadInt64(&nowV) }

	c.SetWithTTL("k", "v", time.Minute)
	h := c.hashFn("k")
	e, ok := c.shards[0].items[h]
	if !ok {
		t.Fatal("entry not stored")
	}
	if want := nowV + int64(time.Minute); e.expireAt != want {
		t.Fatalf("expireAt = %d, want now+ttl = %d", e.expireAt, want)
	}

	// ttl <= 0 表示永不过期（docs/06 §3）。
	c.SetWithTTL("zero", "v", 0)
	if e := c.shards[0].items[c.hashFn("zero")]; e.expireAt != 0 {
		t.Fatalf("ttl=0: expireAt = %d, want 0", e.expireAt)
	}
	c.SetWithTTL("neg", "v", -time.Second)
	if e := c.shards[0].items[c.hashFn("neg")]; e.expireAt != 0 {
		t.Fatalf("ttl<0: expireAt = %d, want 0", e.expireAt)
	}
}

// R4-P3-3 回归（2026-12-01 审计报告）：SetWithTTL 的 expireAt = now + ttl
// 加法无饱和钳制——ttl 足够大时 int64 溢出为负，TTL 语义从"远期过期"
// 反转为"立即过期"（now() >= e.expireAt 恒真）。触发需 ttl > MaxInt64-now
// （>236 年的病态输入，现实 TTL 不可达）；饱和钳制到 MaxInt64 保持
// "远期过期"语义。钳制是纯整数比较/赋值，热路径零分配纪律不变。
func TestSetWithTTLHugeTTLSaturatesExpireAt(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1})
	defer c.Close()
	// 覆写 c.now 前先停 janitor——建立 happens-before，防 -race 误报。
	if !c.janitor.shutdown(time.Second) {
		t.Fatal("janitor shutdown must succeed")
	}
	const nowV int64 = 1_700_000_000_000_000_000
	c.now = func() int64 { return nowV }

	// 溢出用例：now + MaxInt64 必回绕为负 → 钳制到 MaxInt64。
	c.SetWithTTL("huge", "v", time.Duration(math.MaxInt64))
	if e, ok := c.shards[0].items[c.hashFn("huge")]; !ok || e.expireAt != math.MaxInt64 {
		t.Fatalf("huge ttl: expireAt = %d, want saturated math.MaxInt64 (no overflow reversal)", e.expireAt)
	}
	// 边界用例：now + ttl 恰等于 MaxInt64（不溢出）→ 精确值，不经钳制
	// （钳制不得吞掉恰好达到上界的合法值）。
	c.SetWithTTL("exact", "v", time.Duration(math.MaxInt64-nowV))
	if e, ok := c.shards[0].items[c.hashFn("exact")]; !ok || e.expireAt != math.MaxInt64 {
		t.Fatalf("boundary ttl: expireAt = %d, want exact math.MaxInt64 (no clamp needed)", e.expireAt)
	}
	// 语义断言：钳制后条目不得"立即过期"（Get 仍可见）。
	if v, ok := c.Get("huge"); !ok || v != "v" {
		t.Fatalf("Get after saturated Set = (%q, %v), want (v, true) (far-future expiry, not immediate)", v, ok)
	}
}

func TestSetUsesDefaultTTL(t *testing.T) {
	c := New[string, string](Options[string, string]{
		Shards:     1,
		DefaultTTL: 5 * time.Minute,
	})
	defer c.Close()
	// T5: 覆写 c.now 前先停 janitor（建立 happens-before，防 -race 误报）。
	if !c.janitor.shutdown(time.Second) {
		t.Fatal("janitor shutdown must succeed")
	}
	var nowV int64 = 1_700_000_000_000_000_000
	c.now = func() int64 { return atomic.LoadInt64(&nowV) }

	c.Set("k", "v")
	h := c.hashFn("k")
	if want := nowV + int64(5*time.Minute); c.shards[0].items[h].expireAt != want {
		t.Fatalf("expireAt = %d, want DefaultTTL based %d", c.shards[0].items[h].expireAt, want)
	}
}

func TestDeleteRemovesEntryAndSyncsCost(t *testing.T) {
	c := New[string, string](Options[string, string]{
		Shards:   1,
		CostFunc: func(k, v string) int64 { return int64(len(v)) },
	})
	defer c.Close()

	c.Set("k", "abcd") // 成本 4
	c.Delete("k")
	if _, ok := c.Get("k"); ok {
		t.Fatal("Get after Delete must miss")
	}
	if got := c.shards[0].costSum; got != 0 {
		t.Fatalf("costSum = %d, want 0", got)
	}
	if got := c.totalCost.Load(); got != 0 {
		t.Fatalf("totalCost = %d, want 0", got)
	}
}

func TestDeleteMissingKeyIsNoOp(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1})
	defer c.Close()

	c.Set("a", "x") // 成本 1
	c.Delete("missing")
	if got := c.shards[0].costSum; got != 1 {
		t.Fatalf("costSum = %d, want 1 (untouched)", got)
	}
	if got := c.totalCost.Load(); got != 1 {
		t.Fatalf("totalCost = %d, want 1 (untouched)", got)
	}
	if _, ok := c.Get("a"); !ok {
		t.Fatal("existing key must survive a no-op Delete")
	}
}

func TestCloseIsIdempotent(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 2})
	c.Close()
	c.Close()
	c.Close() // 三次调用均不得 panic
	if !c.closed.Load() {
		t.Fatal("closed flag must be true after Close")
	}
}

func TestGetHitZeroAllocs(t *testing.T) {
	t.Run("K=string", func(t *testing.T) {
		c := New[string, string](Options[string, string]{Shards: 4})
		defer c.Close()
		c.Set("hello", "world")
		var v string
		var ok bool
		allocs := testing.AllocsPerRun(1000, func() {
			v, ok = c.Get("hello")
		})
		if !ok || v != "world" {
			t.Fatalf("Get = (%q, %v), want (world, true)", v, ok)
		}
		if allocs != 0 {
			t.Fatalf("Get hit path (K=string) = %v allocs/op, want 0 (NFR-6)", allocs)
		}
	})
	t.Run("K=int", func(t *testing.T) {
		c := New[int, int](Options[int, int]{Shards: 4})
		defer c.Close()
		c.Set(42, 43)
		var v int
		var ok bool
		allocs := testing.AllocsPerRun(1000, func() {
			v, ok = c.Get(42)
		})
		if !ok || v != 43 {
			t.Fatalf("Get = (%d, %v), want (43, true)", v, ok)
		}
		if allocs != 0 {
			t.Fatalf("Get hit path (K=int) = %v allocs/op, want 0 (NFR-6)", allocs)
		}
	})
}

func TestKeyStringFourPaths(t *testing.T) {
	type point struct {
		A int
		B string
	}
	if got := keyString("abc"); got != "abc" {
		t.Errorf("string path: keyString(abc) = %q", got)
	}
	if got := keyString(42); got != "42" {
		t.Errorf("int path: keyString(42) = %q", got)
	}
	if got := keyString(-42); got != "-42" {
		t.Errorf("int path: keyString(-42) = %q", got)
	}
	if got := keyString(int64(-9000000000)); got != "-9000000000" {
		t.Errorf("int64 path: keyString = %q", got)
	}
	if got := keyString(uint64(18446744073709551615)); got != "18446744073709551615" {
		t.Errorf("uint64 path: keyString = %q", got)
	}
	if got := keyString(point{1, "x"}); got != "{1 x}" {
		t.Errorf("struct fallback: keyString = %q, want {1 x}", got)
	}
	if got := keyString(true); got != "true" {
		t.Errorf("bool fallback: keyString = %q, want true", got)
	}
}

func TestHashFnSelectionIsFrozenPerKeyType(t *testing.T) {
	t.Run("K=string uses xxhash.Sum64String", func(t *testing.T) {
		c := New[string, int](Options[string, int]{Shards: 2})
		defer c.Close()
		if got, want := c.hashFn("abc"), xxhash.Sum64String("abc"); got != want {
			t.Fatalf("hashFn = %d, want xxhash.Sum64String = %d", got, want)
		}
	})
	t.Run("K=int uses 8-byte little endian xxhash.Sum64", func(t *testing.T) {
		c := New[int, int](Options[int, int]{Shards: 2})
		defer c.Close()
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], uint64(42))
		if got, want := c.hashFn(42), xxhash.Sum64(b[:]); got != want {
			t.Fatalf("hashFn = %d, want %d", got, want)
		}
		if c.hashFn(42) == c.hashFn(43) {
			t.Fatal("distinct int keys must not share a hash in this test")
		}
	})
	t.Run("K=int64 uses 8-byte little endian xxhash.Sum64", func(t *testing.T) {
		c := New[int64, int](Options[int64, int]{Shards: 2})
		defer c.Close()
		var v int64 = -7 // 变量转换（常量 uint64(int64(-7)) 编译期溢出）
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], uint64(v))
		if got, want := c.hashFn(-7), xxhash.Sum64(b[:]); got != want {
			t.Fatalf("hashFn = %d, want %d", got, want)
		}
	})
	t.Run("K=uint64 uses 8-byte little endian xxhash.Sum64", func(t *testing.T) {
		c := New[uint64, int](Options[uint64, int]{Shards: 2})
		defer c.Close()
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], 99)
		if got, want := c.hashFn(99), xxhash.Sum64(b[:]); got != want {
			t.Fatalf("hashFn = %d, want %d", got, want)
		}
	})
	t.Run("other K falls back to keyString", func(t *testing.T) {
		type point struct{ A int }
		c := New[point, int](Options[point, int]{Shards: 2})
		defer c.Close()
		k := point{1}
		if got, want := c.hashFn(k), xxhash.Sum64String(keyString(k)); got != want {
			t.Fatalf("hashFn = %d, want %d", got, want)
		}
		// 经由兜底哈希器，读写往返仍必须正常工作。
		c.Set(k, 5)
		if v, ok := c.Get(k); !ok || v != 5 {
			t.Fatalf("Get = (%d, %v), want (5, true)", v, ok)
		}
	})
}

func TestHashCollisionGetMissesAndSetOverwrites(t *testing.T) {
	c := New[string, string](Options[string, string]{
		Shards:   1,
		CostFunc: func(k, v string) int64 { return int64(len(v)) },
	})
	defer c.Close()

	// D-1 变体 B：items 以完整的 64 位哈希为 map 键。在 target 的哈希处
	// 注入一个属于其他键的条目，以模拟碰撞。
	target := "target"
	h := c.hashFn(target)
	c.shards[0].items[h] = entry[string, string]{
		key: "other", value: "vvvvvv", idx: ^uint32(0), expireAt: 0, cost: 6,
	}
	c.shards[0].costSum = 6
	c.totalCost.Store(6)

	// Get 校验 e.key == key：碰撞槽位报告未命中。
	if v, ok := c.Get(target); ok || v != "" {
		t.Fatalf("collided Get = (%q, %v), want (\"\", false)", v, ok)
	}

	// Set 覆盖碰撞槽位，并按增量修正成本核算。
	c.Set(target, "abc") // 成本 3，delta = 3 - 6 = -3
	e := c.shards[0].items[h]
	if e.key != target || e.value != "abc" || e.cost != 3 {
		t.Fatalf("entry after colliding Set = %+v", e)
	}
	if got := c.shards[0].costSum; got != 3 {
		t.Fatalf("costSum = %d, want 3", got)
	}
	if got := c.totalCost.Load(); got != 3 {
		t.Fatalf("totalCost = %d, want 3", got)
	}
	if v, ok := c.Get(target); !ok || v != "abc" {
		t.Fatalf("Get after overwrite = (%q, %v), want (abc, true)", v, ok)
	}

	// 对被顶替键执行 Delete 必须是空操作（键校验保护了它）。
	c.Delete("other")
	if _, ok := c.Get(target); !ok {
		t.Fatal("Delete(other) must not remove target's entry")
	}
}

func TestCostOf(t *testing.T) {
	t.Run("nil CostFunc defaults to 1", func(t *testing.T) {
		c := New[string, string](Options[string, string]{Shards: 1})
		defer c.Close()
		if got := c.costOf("k", "v"); got != 1 {
			t.Fatalf("costOf = %d, want 1", got)
		}
	})
	t.Run("CostFunc result passes through", func(t *testing.T) {
		c := New[string, string](Options[string, string]{
			Shards:   1,
			CostFunc: func(k, v string) int64 { return int64(len(k) + len(v)) },
		})
		defer c.Close()
		if got := c.costOf("ab", "cde"); got != 5 {
			t.Fatalf("costOf = %d, want 5", got)
		}
	})
	t.Run("panicking CostFunc falls back to 1 and logs Error", func(t *testing.T) {
		var lines []string
		c := New[string, string](Options[string, string]{
			Shards:   1,
			CostFunc: func(k, v string) int64 { panic("boom") },
			Logger:   newCapturingLogger(&lines),
		})
		defer c.Close()
		if got := c.costOf("k", "v"); got != 1 {
			t.Fatalf("costOf = %d, want fallback 1", got)
		}
		joined := strings.Join(lines, "\n")
		if !strings.Contains(joined, "CostFunc panic, fallback cost=1") {
			t.Fatalf("expected Error log per docs/08, got %q", joined)
		}
		// panic 被 recover 之后，缓存必须保持可用。
		c.Set("k", "v")
		if _, ok := c.Get("k"); !ok {
			t.Fatal("Set/Get must work after CostFunc panic")
		}
	})
}

func TestCacheConcurrentSetGetDeleteKeepsCostInvariant(t *testing.T) {
	c := New[int, int](Options[int, int]{
		Shards:   4,
		CostFunc: func(k, v int) int64 { return int64(v%7) + 1 },
	})
	defer c.Close()

	const goroutines, keysPer = 8, 200
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < keysPer; i++ {
				k := g*keysPer + i
				c.Set(k, k)
				c.Get(k)
				// 争用共享键，以检验并发覆写的成本增量。
				c.Set(i%17, i%17)
				if i%3 == 0 {
					c.Delete(k)
				}
				c.SetWithTTL(k, k+1, time.Second)
			}
		}(g)
	}
	wg.Wait()

	// T5: 读取不变量前先停 janitor——否则后台抽样可能与下方无锁读取
	// 并发写入（costSum/totalCost），在慢机上产生非确定性竞态。
	// Close 幂等，defer 的重复 shutdown 无害。
	if !c.janitor.shutdown(time.Second) {
		t.Fatal("janitor shutdown must succeed")
	}

	var sum int64
	for _, s := range c.shards {
		sum += s.costSum
	}
	if got := c.totalCost.Load(); sum != got {
		t.Fatalf("sum(costSum) = %d != totalCost = %d", sum, got)
	}
}

// T5 惰性过期 e2e：假时钟推进后首次 Get 触发删除——返回 (零值,false)、
// items 已删、slab 节点带死亡标记（segReleased+身份清零，CARRY-P2-A）、
// 分片 costSum 与全局 totalCost 同步扣减（docs/07 §1 GE 分支）。契约：
// removeAt 不维护 ttlIdx——陈旧下标保留，待 janitor 抽样压实（CR-4）。
func TestCacheGetLazyExpiryEndToEnd(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1})
	defer c.Close()
	// 停掉后台 janitor，确保本测试的删除由 Get 惰性路径（而非抽样）触发；
	// 同时为覆写 c.now 建立 happens-before（防 -race 误报）。
	if !c.janitor.shutdown(time.Second) {
		t.Fatal("janitor shutdown must succeed")
	}
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now

	c.SetWithTTL("k", "v", time.Minute)
	s := c.shards[0]
	h := c.hashFn("k")
	idx := s.items[h].idx
	if got := c.totalCost.Load(); got != 1 {
		t.Fatalf("totalCost = %d after set, want 1", got)
	}

	fc.Advance(2 * time.Minute)
	if v, ok := c.Get("k"); ok || v != "" {
		t.Fatalf("Get after expiry = (%q, %v), want (\"\", false)", v, ok)
	}
	if _, exists := s.items[h]; exists {
		t.Fatal("expired entry must be deleted from items by the lazy path")
	}
	if n := s.lists.slab[idx]; n.segment != segReleased || n.keyHash != 0 {
		t.Fatalf("expired node = segment %d keyHash %d, want segReleased death mark with cleared identity",
			n.segment, n.keyHash)
	}
	if s.costSum != 0 {
		t.Fatalf("costSum = %d, want 0", s.costSum)
	}
	if got := c.totalCost.Load(); got != 0 {
		t.Fatalf("totalCost = %d, want 0 (lazy expiry must decrement the global cost)", got)
	}
	if len(s.ttlIdx) != 1 {
		t.Fatalf("ttlIdx len = %d, want 1 (removeAt must NOT maintain ttlIdx — CR-4)", len(s.ttlIdx))
	}
	// 二次 Get：普通未命中，不得重复扣减。
	if _, ok := c.Get("k"); ok {
		t.Fatal("second Get must miss")
	}
	if got := c.totalCost.Load(); got != 0 {
		t.Fatalf("totalCost = %d after second miss, want 0 (no double decrement)", got)
	}
}

// C1 惰性时钟（优化 2026-11-30）：无 TTL 条目的 Get 命中与未命中路径均
// 不得读取时钟——now() 仅在 shard.get 命中且 expireAt!=0 的分支内被调用
// （修复前 Cache.Get 在进 shard 前无条件求值 c.now()，无 TTL 缓存中约
// 53ns/Get 的 unixNano 读了就扔，性能报告 §C1）。时间仍一律经 c.now 注入
// 点：本测试注入计数时钟即钉住该契约。
func TestGetWithoutTTLSkipsClockRead(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1})
	defer c.Close()
	// 停 janitor：排除后台 tick 对计数时钟的干扰，并为覆写 c.now 建立
	// happens-before（防 -race 误报，与既有假时钟测试同一纪律）。
	if !c.janitor.shutdown(time.Second) {
		t.Fatal("janitor shutdown must succeed before white-box clock injection")
	}
	var calls atomic.Int64
	var nowV atomic.Int64
	nowV.Store(1_700_000_000_000_000_000)
	c.now = func() int64 {
		calls.Add(1)
		return nowV.Load()
	}

	c.Set("plain", "v") // DefaultTTL=0 → SetWithTTL 不读时钟（既有行为基线）
	if got := calls.Load(); got != 0 {
		t.Fatalf("clock calls after no-TTL Set = %d, want 0", got)
	}

	const n = 100
	for range n {
		if v, ok := c.Get("plain"); !ok || v != "v" {
			t.Fatalf("Get hit = (%q, %v), want (v, true)", v, ok)
		}
		if _, ok := c.Get("absent"); ok {
			t.Fatal("Get on absent key must miss")
		}
	}
	if got := calls.Load(); got != 0 {
		t.Fatalf("clock calls after %d no-TTL Get hits + %d misses = %d, want 0 (lazy clock)",
			n, n, got)
	}
}

// C1 惰性时钟（优化 2026-11-30）：带 TTL 条目的 Get 恰好读取时钟一次且
// 过期判定正确——未过期返回值、已过期走惰性删除；条目被删后的普通未命中
// 不再读取时钟（miss 路径零时钟调用）。删除语义与
// TestCacheGetLazyExpiryEndToEnd 一致，本测试补充调用次数断言。
func TestGetWithTTLReadsClockExactlyOnce(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1})
	defer c.Close()
	if !c.janitor.shutdown(time.Second) {
		t.Fatal("janitor shutdown must succeed before white-box clock injection")
	}
	var calls atomic.Int64
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = func() int64 {
		calls.Add(1)
		return fc.Now()
	}

	c.SetWithTTL("k", "v", time.Minute) // Set 读时钟一次（expireAt 计算，不变）
	calls.Store(0)

	// 未过期命中：恰 1 次时钟调用，返回存储值。
	if v, ok := c.Get("k"); !ok || v != "v" {
		t.Fatalf("Get before expiry = (%q, %v), want (v, true)", v, ok)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("clock calls for live TTL hit = %d, want exactly 1", got)
	}

	// 已过期命中：恰 1 次时钟调用，惰性删除并报告未命中。
	fc.Advance(2 * time.Minute)
	calls.Store(0)
	if v, ok := c.Get("k"); ok || v != "" {
		t.Fatalf("Get after expiry = (%q, %v), want (\"\", false)", v, ok)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("clock calls for expired TTL hit = %d, want exactly 1", got)
	}
	if _, exists := c.shards[0].items[c.hashFn("k")]; exists {
		t.Fatal("expired entry must be deleted from items by the lazy path")
	}

	// 删除后的普通未命中：0 次时钟调用（miss 路径不读时钟）。
	calls.Store(0)
	if _, ok := c.Get("k"); ok {
		t.Fatal("second Get must miss")
	}
	if got := calls.Load(); got != 0 {
		t.Fatalf("clock calls for post-deletion miss = %d, want 0", got)
	}
}

// T5 接线 e2e：Set 新 key → 节点入 window 头且 entry.idx 有效；带 TTL 覆写
// → 节点复用（idx 不变）+ 重插 window 头 + ttlIdx 追加（docs/07 §2）。
func TestCacheSetWiresWindowInsertAndOverwrite(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1})
	defer c.Close()
	if !c.janitor.shutdown(time.Second) {
		t.Fatal("janitor shutdown must succeed")
	}
	s := c.shards[0]

	c.Set("k", "v1")
	h := c.hashFn("k")
	e := s.items[h]
	if e.idx == nilIdx || e.idx >= uint32(len(s.lists.slab)) {
		t.Fatalf("entry.idx = %d, want a valid slab index after T5 wiring", e.idx)
	}
	if n := s.lists.slab[e.idx]; n.keyHash != h || n.segment != segWindow {
		t.Fatalf("slab node = keyHash %d segment %d, want keyHash %d segWindow(%d)",
			n.keyHash, n.segment, h, segWindow)
	}
	if s.lists.winHead != e.idx {
		t.Fatalf("winHead = %d, want the new entry's idx %d", s.lists.winHead, e.idx)
	}

	idx1 := e.idx
	c.SetWithTTL("k", "v2", time.Hour) // 覆写 + TTL
	e = s.items[h]
	if e.idx != idx1 {
		t.Fatalf("overwrite idx = %d, want reused %d", e.idx, idx1)
	}
	if s.lists.winHead != idx1 {
		t.Fatalf("winHead = %d after overwrite, want re-inserted %d", s.lists.winHead, idx1)
	}
	if len(s.ttlIdx) != 1 || s.ttlIdx[0] != idx1 {
		t.Fatalf("ttlIdx = %v, want [%d] (overwrite with TTL must append)", s.ttlIdx, idx1)
	}
	if v, ok := c.Get("k"); !ok || v != "v2" {
		t.Fatalf("Get after overwrite = (%q, %v), want (v2, true)", v, ok)
	}
}

// T5 接线 e2e：window 超容触发 maintain 准入（estimate = 全局 sketch 频率，
// 非 LRU 回退模式）。G2 修正后语义：main（probation+protected）未满时候选
// 直接准入不比较；main 满后才做 candidate vs victim 频率 1v1——全新 sketch
// 且 set 不记频率（仅 get 记）→ 平局（0:0）按 CR-2 冻结语义拒绝候选：
// 被淘汰 key 从 items 消失、节点释放、全局 totalCost 实时扣减（无过渡偏差，
// docs/07 §3）。MaxCost=100 → winCap=1、probCap=20、protCap=80（main 满=100）。
//
// T8 说明：MaxCost=100 现同时意味着分片预算 budget=100（ceil(100/1)）。本测试
// 聚焦观察 maintain 的 1v1 准入语义，故显式置 s.budget=0 隔离预算执法——否则
// 预算会先逐出 probTail(fill-0) 改变 main 满度，使平局拒绝分支不再命中。预算
// 执法本身由 shard_test.go 的 TestBudget* 专项覆盖，与本测试正交。
func TestCacheWindowOverflowEvictsViaMaintain(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1, MaxCost: 100})
	defer c.Close()
	if !c.janitor.shutdown(time.Second) {
		t.Fatal("janitor shutdown must succeed")
	}
	s := c.shards[0]
	s.budget = 0 // 隔离预算执法，仅观察 maintain 准入（见上方 T8 说明）

	// 填充 99 键：main=98（fill-0..fill-97）、window=[fill-98]。
	for i := range 99 {
		c.Set(fmt.Sprintf("fill-%d", i), "v")
	}
	c.Set("k1", "v1") // 候选 fill-98：main 未满（98<100）→ 直接准入；window=[k1]
	c.Set("k2", "v2") // 候选 k1：main 未满（99<100）→ 直接准入；main=100 满；window=[k2]
	c.Set("k3", "v3") // 候选 k2 vs victim fill-0：main 满 → 1v1 平局 → 拒绝候选 k2

	h1, h2, h3 := c.hashFn("k1"), c.hashFn("k2"), c.hashFn("k3")
	hf0 := c.hashFn("fill-0")
	if _, exists := s.items[h2]; exists {
		t.Fatal("k2 must be emitted (frequency tie rejects the candidate) and deleted from items")
	}
	if v, ok := c.Get("k2"); ok || v != "" {
		t.Fatalf("Get(k2) = (%q, %v), want (\"\", false)", v, ok)
	}
	if _, exists := s.items[h1]; !exists {
		t.Fatal("k1 must survive (main-not-full direct admission into probation)")
	}
	if _, exists := s.items[h3]; !exists {
		t.Fatal("k3 must survive in window")
	}
	if _, exists := s.items[hf0]; !exists {
		t.Fatal("fill-0 (the 1v1 victim) must survive: tie rejects the candidate, not the victim")
	}
	if seg := s.lists.slab[s.items[h1].idx].segment; seg != segProbation {
		t.Fatalf("k1 segment = %d, want segProbation(%d)", seg, segProbation)
	}
	if seg := s.lists.slab[s.items[h3].idx].segment; seg != segWindow {
		t.Fatalf("k3 segment = %d, want segWindow(%d)", seg, segWindow)
	}
	// 99 fill + k1/k2/k3 = 102 键，emit k2（cost 1）→ 101。
	if got := c.totalCost.Load(); got != 101 {
		t.Fatalf("totalCost = %d, want 101 (emit decrements in real time)", got)
	}
	if s.costSum != 101 {
		t.Fatalf("costSum = %d, want 101", s.costSum)
	}
	// main 满度守恒：probLen+protLen == probCap+protCap（G2 修复的核心观测项：
	// 旧语义下 main 永远填不满）。
	if mainLen, mainCap := s.lists.probLen+s.lists.protLen, s.lists.probCap+s.lists.protCap; mainLen != mainCap {
		t.Fatalf("main members = %d, want full %d", mainLen, mainCap)
	}
}

// T5 装配 e2e：New 必须创建全局 sketch、启动 janitor，并把 owner 回指针与
// 共享 sketch 注入每个 shard（CR-4/CR-1 终态装配）。
func TestNewWiresSketchJanitorAndShardOwners(t *testing.T) {
	c := New[string, int](Options[string, int]{Shards: 4})
	defer c.Close()
	if c.sketch == nil {
		t.Fatal("New must create the global frequency sketch")
	}
	if c.janitor == nil {
		t.Fatal("New must start the janitor")
	}
	for i, s := range c.shards {
		if s.owner != c {
			t.Fatalf("shard %d: owner must point back to the cache", i)
		}
		if s.sk != c.sketch {
			t.Fatalf("shard %d: sk must be the shared global sketch", i)
		}
	}
}

// T5 Close e2e：Close 停止 janitor goroutine（NumGoroutine 回落到 New 之前
// 基线）；重复 Close 安全（CAS 门 + shutdown 幂等）。
func TestCloseStopsJanitorAndReleasesGoroutine(t *testing.T) {
	base := runtime.NumGoroutine()
	c := New[string, string](Options[string, string]{Shards: 2})
	c.Close()
	c.Close() // 重复 Close 不得 panic / 不得二次停摆
	if !c.closed.Load() {
		t.Fatal("closed flag must be true after Close")
	}
	// shutdown 返回时 doneCh 已关闭；调度器回收 goroutine 可能滞后微秒级
	// → 轮询回落（注入记忆：janitor 退出用 NumGoroutine 回落断言）。
	if !waitFor(func() bool { return runtime.NumGoroutine() <= base }, 2*time.Second) {
		t.Fatalf("NumGoroutine = %d after Close, want <= baseline %d (janitor must exit)",
			runtime.NumGoroutine(), base)
	}
}

// ---------- T10 · docs/10 §3 合约测试 8 行 e2e（经 Cache 公开 API 端到端） ----------

// removalLog 是并发安全的 OnRemoved 事件记录器：回调在 consumer goroutine
// 执行、断言在测试 goroutine 读取，必须加锁（与 hooks_test.go 的
// hookLogRecorder 同一纪律；newCapturingLogger 非并发安全不可用于异步场景）。
type removalLog[K comparable, V any] struct {
	mu     sync.Mutex
	events []removalEvent[K, V]
}

// record 匹配 Options.OnRemoved 的签名，可直接作为回调传入。
func (r *removalLog[K, V]) record(key K, value V, cause RemovalCause) {
	r.mu.Lock()
	r.events = append(r.events, removalEvent[K, V]{key: key, value: value, cause: cause})
	r.mu.Unlock()
}

// snapshot 返回事件序列的独立拷贝（断言用）。
func (r *removalLog[K, V]) snapshot() []removalEvent[K, V] {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]removalEvent[K, V](nil), r.events...)
}

// len 返回已记录事件数。
func (r *removalLog[K, V]) len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.events)
}

// 合约行 1「OnRemoved 异步不阻塞」（docs/08 §2）：回调 sleep 200ms，
// Delete 必须 <10ms 返回（入队非阻塞，绝不等待回调）；事件仍须异步送达。
func TestHookE2EOnRemovedAsyncNonBlocking(t *testing.T) {
	delivered := make(chan struct{})
	var once sync.Once
	c := New[string, string](Options[string, string]{
		Shards: 1,
		OnRemoved: func(string, string, RemovalCause) {
			time.Sleep(200 * time.Millisecond)
			once.Do(func() { close(delivered) })
		},
	})
	c.Set("k", "v")

	begin := time.Now()
	c.Delete("k")
	elapsed := time.Since(begin)
	if elapsed >= 10*time.Millisecond {
		t.Fatalf("Delete took %v, want < 10ms (notification enqueue must be non-blocking)", elapsed)
	}
	select {
	case <-delivered:
	case <-time.After(3 * time.Second):
		t.Fatal("Deleted event was never delivered to OnRemoved")
	}
	c.Close()
}

// 合约行 2「OnRemoved best-effort」（docs/08 §3）：consumer 被 gate 卡住后
// 灌入 >1024 个覆写事件 → 队列满即丢弃，Stats().DroppedNotifications > 0。
func TestHookE2EDroppedNotificationsWhenQueueFull(t *testing.T) {
	gate := make(chan struct{})
	started := make(chan struct{})
	var once sync.Once
	c := New[string, int](Options[string, int]{
		Shards: 1,
		OnRemoved: func(string, int, RemovalCause) {
			once.Do(func() { close(started) })
			<-gate
		},
	})
	t.Cleanup(func() {
		close(gate)
		c.Close()
	})

	c.Set("k", 0)
	c.Set("k", 1) // 第 1 个 Replaced 事件：consumer 取出后卡在 gate，队列腾空
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("OnRemoved was never invoked for the first event (notifier must be delivering)")
	}

	const overflow = 100
	for i := 2; i <= notifyQueueCap+overflow; i++ {
		c.Set("k", i) // 覆写 → Replaced；队列满后开始丢弃
	}
	if got := c.Stats().DroppedNotifications; got <= 0 {
		t.Fatalf("DroppedNotifications = %d, want > 0 after flooding %d events into a %d-cap queue",
			got, notifyQueueCap+overflow-1, notifyQueueCap)
	}
}

// 合约行 3+4「panic recover + 连续熔断」（docs/08 §4，经 Cache API 端到端）：
// 12 个 panic 触发键的 Deleted 事件——连续 10 次 panic 触发熔断（熔断日志
// 恰 1 次、每次 panic 日志恰 1 条）；第 13 个正常 key 不再回调；进程存活、
// 既有缓存读路径可用、新实例完全正常（熔断只禁用回调，不禁用 Cache）。
func TestHookE2EPanicBreakerViaCacheAPI(t *testing.T) {
	rec := newHookLogRecorder()
	var calls, okCalls atomic.Int64
	c := New[string, string](Options[string, string]{
		Shards: 1,
		Logger: rec.logger(),
		OnRemoved: func(key string, _ string, _ RemovalCause) {
			calls.Add(1)
			if strings.HasPrefix(key, "boom") {
				panic("callback exploded")
			}
			okCalls.Add(1)
		},
	})
	for i := range 12 {
		k := fmt.Sprintf("boom-%d", i)
		c.Set(k, "v")
		c.Delete(k) // → Deleted 事件（回调 panic）
	}
	c.Set("ok-key", "v")
	c.Delete("ok-key") // 第 13 个事件：正常 key，熔断后必须不再回调

	c.Close() // drainStop 确保全部已入队事件被 consumer 处理完毕

	if got := calls.Load(); got != notifyPanicBreaker {
		t.Fatalf("callback calls = %d, want %d (breaker must stop calls after %d consecutive panics)",
			got, notifyPanicBreaker, notifyPanicBreaker)
	}
	if got := okCalls.Load(); got != 0 {
		t.Fatalf("ok-key callback calls = %d, want 0 (post-breaker events must be discarded silently)", got)
	}
	if got := rec.count(removedDisabledMsg); got != 1 {
		t.Fatalf("breaker logs = %d, want exactly 1", got)
	}
	if got := rec.count(removedPanicMsg); got != notifyPanicBreaker {
		t.Fatalf("panic logs = %d, want %d (one per panic)", got, notifyPanicBreaker)
	}
	// 进程存活 + 已关闭缓存读路径可用 + 新实例完全正常。
	if _, ok := c.Get("boom-0"); ok {
		t.Fatal("closed cache Get must still work and report miss for deleted keys")
	}
	c2 := New[string, string](Options[string, string]{Shards: 1})
	defer c2.Close()
	c2.Set("alive", "yes")
	if v, ok := c2.Get("alive"); !ok || v != "yes" {
		t.Fatal("a fresh cache must be fully functional after the breaker tripped in another instance")
	}
}

// 合约行 5「OnRemoved 不持锁」（docs/08 §2）：回调内 c.Get 同分片键
// （Shards=1 恒同分片）不得死锁——回调在 consumer goroutine 执行时，
// 产生事件的 Delete 早已释放分片锁；3s 超时护栏钉住。
func TestHookE2ECallbackGetSameShardNoDeadlock(t *testing.T) {
	var c *Cache[string, string]
	got := make(chan string, 1)
	c = New[string, string](Options[string, string]{
		Shards: 1,
		OnRemoved: func(string, string, RemovalCause) {
			v, _ := c.Get("resident") // 回调内读同一分片：若分片锁未释放即死锁
			got <- v
		},
	})
	t.Cleanup(c.Close)

	c.Set("resident", "rv")
	c.Set("trigger", "tv")
	c.Delete("trigger") // → Deleted 事件，consumer 内回调执行 c.Get

	select {
	case v := <-got:
		if v != "rv" {
			t.Fatalf("callback read = %q, want %q", v, "rv")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("OnRemoved callback deadlocked reading the same shard (shard lock must be released before delivery)")
	}
}

// 合约行 6「OnLoadError 同步锁外」（docs/08 HK-002）：Loader 失败时
// OnLoadError 在调用方收到 err 之前同步触发（调用方 goroutine、不持任何
// 分片锁），err 原样传播不包装；LoadErrors 按收到 error 的调用方计数。
func TestHookE2EOnLoadErrorAndLoadErrorsCount(t *testing.T) {
	errSource := errors.New("velo/cache: source unavailable")
	var gotKeys []string // OnLoadError 同步在调用方 goroutine 执行：顺序访问安全
	c := New[string, string](Options[string, string]{
		Shards: 1,
		Loader: func(ctx context.Context, key string) (string, error) {
			if key == "good" {
				return "loaded-good", nil
			}
			return "", errSource
		},
		OnLoadError: func(key string, err error) {
			gotKeys = append(gotKeys, key)
			if !errors.Is(err, errSource) {
				t.Errorf("OnLoadError err = %v, want the unwrapped source error", err)
			}
		},
	})
	defer c.Close()
	ctx := context.Background()

	if _, err := c.GetOrLoad(ctx, "bad-1"); !errors.Is(err, errSource) {
		t.Fatalf("GetOrLoad(bad-1) err = %v, want %v", err, errSource)
	}
	// 同步契约：GetOrLoad 返回前 OnLoadError 必须已执行完毕。
	if len(gotKeys) != 1 || gotKeys[0] != "bad-1" {
		t.Fatalf("OnLoadError keys = %v right after GetOrLoad returned, want [bad-1] (must be synchronous)", gotKeys)
	}
	if _, err := c.GetOrLoad(ctx, "bad-2"); !errors.Is(err, errSource) {
		t.Fatalf("GetOrLoad(bad-2) err = %v, want %v", err, errSource)
	}
	if v, err := c.GetOrLoad(ctx, "good"); err != nil || v != "loaded-good" {
		t.Fatalf("GetOrLoad(good) = (%q, %v), want (loaded-good, nil)", v, err)
	}

	s := c.Stats()
	if s.LoadErrors != 2 || s.LoadSuccesses != 1 {
		t.Fatalf("LoadErrors = %d (want 2), LoadSuccesses = %d (want 1)", s.LoadErrors, s.LoadSuccesses)
	}
	if len(gotKeys) != 2 || gotKeys[1] != "bad-2" {
		t.Fatalf("OnLoadError keys = %v, want [bad-1 bad-2]", gotKeys)
	}
	if v, ok := c.Get("good"); !ok || v != "loaded-good" {
		t.Fatalf("Get after successful load = (%q, %v), want (loaded-good, true)", v, ok)
	}
}

// 合约行 7「CostFunc fallback」（docs/08 HK-003）：CostFunc panic →
// recover、条目以 cost=1 存储、Error 日志恰 1 条、CostFuncPanics 计数；
// 后续正常写入不再增计。
func TestHookE2ECostFuncPanicFallbackAndCount(t *testing.T) {
	rec := newHookLogRecorder()
	c := New[string, string](Options[string, string]{
		Shards: 1,
		CostFunc: func(k, v string) int64 {
			if k == "pk" {
				panic("cost boom")
			}
			return int64(len(v))
		},
		Logger: rec.logger(),
	})
	defer c.Close()

	c.Set("pk", "vvvvv") // panic → cost 回退 1
	h := c.hashFn("pk")
	if e := c.shards[0].items[h]; e.cost != 1 {
		t.Fatalf("entry cost = %d, want fallback 1", e.cost)
	}
	if got := c.Stats().CostFuncPanics; got != 1 {
		t.Fatalf("CostFuncPanics = %d, want 1", got)
	}
	if got := rec.count("CostFunc panic, fallback cost=1"); got != 1 {
		t.Fatalf("Error logs = %d, want exactly 1", got)
	}

	c.Set("ok", "abc") // 正常路径：成本 3，不再触发 panic 计数
	if got := c.Stats().CostFuncPanics; got != 1 {
		t.Fatalf("CostFuncPanics = %d after a normal Set, want still 1", got)
	}
	if got := c.totalCost.Load(); got != 4 {
		t.Fatalf("totalCost = %d, want 4 (1 fallback + 3 normal)", got)
	}
}

// 合约行 8「nil 回调零开销」（docs/08 §1）：OnRemoved=nil 时 New 不装配
// notifier——goroutine 差恰为 1（仅 janitor）；OnRemoved!=nil 时装配
// notifier 并恰多 1 个 consumer；两侧 Close 后均回落基线（零泄漏）。
func TestNilOnRemovedSpawnsOnlyJanitorGoroutine(t *testing.T) {
	// base 于静默点捕获：== base+N 为绝对计数断言，前一测试 defer Close 后的
	// 垂死残留（同步返回先于计数摘除）会使其永不可达——同款竞态，手法与
	// 依据见 goroutineBaseline（hooks_test.go）。
	base := goroutineBaseline(t)

	c := New[string, string](Options[string, string]{Shards: 2})
	if c.notifier != nil {
		t.Fatal("notifier must NOT be assembled when OnRemoved is nil (zero queue, zero goroutine)")
	}
	if !waitFor(func() bool { return runtime.NumGoroutine() == base+1 }, 2*time.Second) {
		t.Fatalf("NumGoroutine = %d, want base+1 = %d (only the janitor)", runtime.NumGoroutine(), base+1)
	}
	c.Close()
	if !waitFor(func() bool { return runtime.NumGoroutine() <= base }, 2*time.Second) {
		t.Fatalf("NumGoroutine = %d after Close, want <= base %d", runtime.NumGoroutine(), base)
	}

	c2 := New[string, string](Options[string, string]{
		Shards:    2,
		OnRemoved: func(string, string, RemovalCause) {},
	})
	if c2.notifier == nil {
		t.Fatal("New must assemble the notifier when OnRemoved is non-nil")
	}
	if !waitFor(func() bool { return runtime.NumGoroutine() == base+2 }, 2*time.Second) {
		t.Fatalf("NumGoroutine = %d, want base+2 = %d (janitor + consumer)", runtime.NumGoroutine(), base+2)
	}
	c2.Close()
	if !waitFor(func() bool { return runtime.NumGoroutine() <= base }, 2*time.Second) {
		t.Fatalf("NumGoroutine = %d after Close, want <= base %d (consumer must exit, no leak)",
			runtime.NumGoroutine(), base)
	}
}

// 「Stats 混合脚本」（handoff Task 10 验收）：一轮 Get/Set/覆写/惰性过期/
// janitor 过期/回源成败/CostFunc panic/Delete 混合脚本后，Stats() 7 字段
// 逐项等值断言；4 条通知事件经 Close drain 后序列完全一致（FIFO）；
// 两层成本记账守恒。Evictions 为对称口径（L5 P1-4 裁决，docs/06 §4）：
// 所有 cause 的被逐条目总数——惰性过期与 janitor 过期两条路径均计数。
func TestStatsE2EMixedScript(t *testing.T) {
	errSource := errors.New("source down")
	rlog := &removalLog[string, string]{}
	rec := newHookLogRecorder()
	var loadErrCalls atomic.Int64
	c := New[string, string](Options[string, string]{
		Shards:    1,
		Logger:    rec.logger(),
		OnRemoved: rlog.record,
		OnLoadError: func(key string, err error) {
			loadErrCalls.Add(1)
		},
		Loader: func(ctx context.Context, key string) (string, error) {
			if key == "load-ok" {
				return "loaded", nil
			}
			return "", errSource
		},
		CostFunc: func(k, v string) int64 {
			if k == "pk" {
				panic("cost boom")
			}
			return 1
		},
	})
	// 停 janitor（排除后台 tick 干扰 + 为覆写 c.now 建立 happens-before），
	// 过期路径经 c.sampleExpired() 白盒手动驱动（ttl_test.go 同一纪律）。
	if !c.janitor.shutdown(time.Second) {
		t.Fatal("janitor shutdown must succeed")
	}
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now
	ctx := context.Background()

	c.Get("miss-1") // misses=1
	c.Set("a", "v1")
	c.Get("a")       // hits=1
	c.Set("a", "v2") // → Replaced(a, v1)
	c.Get("miss-2")  // misses=2
	c.SetWithTTL("t1", "v", time.Minute)
	fc.Advance(2 * time.Minute)
	c.Get("t1") // 惰性过期：misses=3 + evictions=1 + Expired(t1, v)
	c.SetWithTTL("t2", "v", time.Minute)
	fc.Advance(2 * time.Minute)
	c.sampleExpired()                                      // janitor 过期：evictions=2 + Expired(t2, v)
	if _, err := c.GetOrLoad(ctx, "load-ok"); err != nil { // 内部 Get misses=4；loadOK=1
		t.Fatalf("GetOrLoad(load-ok) err = %v, want nil", err)
	}
	if _, err := c.GetOrLoad(ctx, "load-bad"); !errors.Is(err, errSource) { // 内部 Get misses=5；loadErr=1
		t.Fatalf("GetOrLoad(load-bad) err = %v, want %v", err, errSource)
	}
	c.Set("pk", "v") // CostFunc panic → cost=1 + costPanics=1
	c.Delete("a")    // → Deleted(a, v2)

	c.Close() // drain：全部 4 条通知送达后返回

	want := Stats{
		Hits:                 1,
		Misses:               5,
		Evictions:            2, // 对称口径（L5 P1-4 裁决）：惰性过期(t1)+janitor 过期(t2) 均计入
		DroppedNotifications: 0,
		LoadSuccesses:        1,
		LoadErrors:           1,
		CostFuncPanics:       1,
	}
	if got := c.Stats(); got != want {
		t.Fatalf("Stats() = %+v, want %+v", got, want)
	}
	wantEvents := []removalEvent[string, string]{
		{key: "a", value: "v1", cause: RemovalCauseReplaced},
		{key: "t1", value: "v", cause: RemovalCauseExpired},
		{key: "t2", value: "v", cause: RemovalCauseExpired},
		{key: "a", value: "v2", cause: RemovalCauseDeleted},
	}
	gotEvents := rlog.snapshot()
	if len(gotEvents) != len(wantEvents) {
		t.Fatalf("events = %+v, want %+v", gotEvents, wantEvents)
	}
	for i := range wantEvents {
		if gotEvents[i] != wantEvents[i] {
			t.Fatalf("event[%d] = %+v, want %+v (delivery order must follow removal order)", i, gotEvents[i], wantEvents[i])
		}
	}
	if got := loadErrCalls.Load(); got != 1 {
		t.Fatalf("OnLoadError calls = %d, want 1", got)
	}
	if got := rec.count("CostFunc panic, fallback cost=1"); got != 1 {
		t.Fatalf("CostFunc panic logs = %d, want exactly 1", got)
	}
	// 终态存量：load-ok(1) + pk(1) = 2；两层成本记账一致。
	if got := c.totalCost.Load(); got != 2 {
		t.Fatalf("totalCost = %d, want 2", got)
	}
	if got := shardCostSum(c); got != 2 {
		t.Fatalf("shard costSum = %d, want 2 (conservation with totalCost)", got)
	}
}

// Close 语义（docs/06 §3 Close 行 + docs/08 §3）：预灌 100 个事件且首条
// 回调被 gate 卡住 → Close 必须 drain 至全部送达（自证非空转：gate 50ms
// 后才放行，Close 提前返回会落空耗时下界断言）→ janitor+consumer 双退出
// （NumGoroutine 回基线）→ 重复 Close 安全 → Close 后 Get/Set 数据面
// 可用但通知不再投递（已关闭约定，测试固化实际行为）。
func TestCloseSemanticsDrainDeliversAllQueuedEvents(t *testing.T) {
	base := runtime.NumGoroutine()
	const events = 100
	gate := make(chan struct{})
	started := make(chan struct{})
	var once sync.Once
	var received atomic.Int64
	c := New[int, int](Options[int, int]{
		Shards: 2,
		OnRemoved: func(int, int, RemovalCause) {
			once.Do(func() { close(started) })
			<-gate
			received.Add(1)
		},
	})
	c.Set(1, 0)
	for i := 1; i <= events; i++ {
		c.Set(1, i) // 覆写 → Replaced，共 events 个事件
	}
	// consumer 已持有第 1 条并阻塞在 gate；其余 99 条滞留队列。
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("OnRemoved was never invoked for the first event (notifier must be delivering)")
	}

	go func() {
		time.Sleep(50 * time.Millisecond)
		close(gate)
	}()
	begin := time.Now()
	c.Close()
	elapsed := time.Since(begin)

	if elapsed < 40*time.Millisecond {
		t.Fatalf("Close returned after %v, want >= ~50ms (returning before the gate opens proves it never waited for the drain)", elapsed)
	}
	if got := received.Load(); got != events {
		t.Fatalf("delivered = %d after Close, want %d (drain must deliver every queued event)", got, events)
	}
	if !waitFor(func() bool { return runtime.NumGoroutine() <= base }, 2*time.Second) {
		t.Fatalf("NumGoroutine = %d after Close, want <= base %d (janitor + consumer must exit)",
			runtime.NumGoroutine(), base)
	}
	c.Close() // 重复 Close：不得 panic、不得二次 drain 悬挂
	if v, ok := c.Get(1); !ok || v != events {
		t.Fatalf("Get after Close = (%d, %v), want (%d, true) (read path stays functional)", v, ok, events)
	}
	c.Set(1, 999) // 数据面仍可写，但通知不再投递（notifyRemoval 的 closed 前置判定）
	c.Delete(1)
	if got := received.Load(); got != events {
		t.Fatalf("delivered = %d after post-Close mutations, want still %d (no delivery after Close)", got, events)
	}
	if v, ok := c.Get(1); ok || v != 0 {
		t.Fatalf("Get after post-Close Delete = (%d, %v), want (0, false)", v, ok)
	}
}

// 并发 Close + Set/Delete/惰性过期重锤（-race 门禁）：notifyRemoval 的
// closed 前置判定与 Close 路径 drainStop 的 close(queue) 之间存在真实
// 竞态窗口——向已关闭队列发送会 panic（T9 契约：notify 无内置 recover），
// 必须由 notifyRemoval 的 recover 吸收。若 recover 缺失，本测试将直接
// 崩溃整个测试进程（panic 逃逸到 goroutine 顶层）。
func TestConcurrentCloseWithSetDeleteNoPanic(t *testing.T) {
	for round := range 10 {
		var received atomic.Int64
		c := New[int, int](Options[int, int]{
			Shards:    2,
			OnRemoved: func(int, int, RemovalCause) { received.Add(1) },
		})
		// 前奏：先确认 notifier 已装配且 consumer 在投递，再进入竞态阶段。
		c.Set(0, 0)
		c.Set(0, 1) // → Replaced 事件
		if !waitFor(func() bool { return received.Load() >= 1 }, 2*time.Second) {
			t.Fatalf("round %d: notifier never delivered the warm-up event", round)
		}

		var wg sync.WaitGroup
		for g := range 4 {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				for i := range 300 {
					k := g*10_000 + i
					c.Set(k, i)
					c.Set(k, i+1) // 覆写 → Replaced
					c.SetWithTTL(k+1, i, time.Nanosecond)
					c.Get(k + 1) // 大概率触发惰性过期 → Expired
					c.Delete(k)  // → Deleted
					c.Delete(k + 1)
				}
			}(g)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			c.Close() // 与写路径并发：命中 closed 判定与 close(queue) 之间的窗口
		}()
		wg.Wait()
		c.Close() // 幂等收口：并发 Close 已完成时为空操作，否则补完 drain
	}
}

// GOMEMLIMIT 压力回收的通知/计数接线（docs/07 §6：内存压力逐出属
// Evicted 语义）：maintenance 驱动 memPressureEvict 回收 20 条 →
// 20 条 Evicted 通知送达 + Stats().Evictions == 20。
// 复用 loader_test.go 的 memStub/fillKeys（同包测试符号，只读复用）。
func TestMemLimitPressureEvictNotifiesEvicted(t *testing.T) {
	stub := &memStub{limit: 100, heap: 95} // 0.95 ≥ 0.9 触发
	rlog := &removalLog[string, string]{}
	c := New[string, string](Options[string, string]{
		Shards:        1,
		MaxCost:       100,
		MemLimitAware: true,
		OnRemoved:     rlog.record,
	})
	t.Cleanup(c.Close)
	// 先停 janitor 再替换读数 seam（memStub.install 契约：替换窗口内
	// 不得存在会调用 memPressureEvict 的后台 goroutine）。
	if !c.janitor.shutdown(time.Second) {
		t.Fatal("janitor shutdown must succeed before stubbing memory readings")
	}
	stub.install(t)
	fillKeys(c, 100)

	c.maintenance() // memPressureEvict：回收至 0.8×分片预算 = 80

	if got := c.shards[0].costSum; got != 80 {
		t.Fatalf("costSum = %d, want 80 (0.8 x shard budget 100)", got)
	}
	if !waitFor(func() bool { return rlog.len() == 20 }, 2*time.Second) {
		t.Fatalf("notifications = %d, want 20 Evicted events", rlog.len())
	}
	for i, e := range rlog.snapshot() {
		if e.cause != RemovalCauseEvicted {
			t.Fatalf("event[%d] cause = %v, want evicted", i, e.cause)
		}
	}
	if got := c.Stats().Evictions; got != 20 {
		t.Fatalf("Evictions = %d, want 20 (pressure reclamation counts as eviction)", got)
	}
}

// ===================== 容量接线集群修复（P0-1 + P1-B，I-2 补裁决 2026-11-30） =====================

// TestNewShardCapacityAdmissionOneVOne 钉住 P0-1 修复后的生产接线行为：
// 多分片（Shards=4）+ MaxCost>0 时，每分片淘汰容量 = deriveCapacity(budget)
// （budget = ceil(9/4) = 3 → [1,3] 下限带段容量 1/1/1），main 段可以在
// 生产 New 装配下真正填满 → maintain 的 W-TinyLFU 1v1 频率准入分支可达：
// 高频候选（sketch 预热）战胜 victim 存活进入 probation，低频候选（平局）
// 被拒绝淘汰。旧接线（每分片传全量 deriveCapacity(maxCost)=9 → 1/1/7，
// main 满阈值 8）下 6 键场景填不满 main，1v1 分支不可达——本测试即其
// 回归反证。
//
// R2-P1-B 重基线（2026-11-30）：原 MaxCost=248（budget=62）随余量分配
// 修复落入 [4,99] 带（段容量 1/1/60，main 满阈值 61），6 键场景不再能
// 填满 main；本测试目的为"生产接线下 1v1 可达"，改以 [1,3] 下限带
// （段容量不变 1/1/1）最小重基线。[4,99] 带容量语义由
// TestNewSmallMaxCostCapacitySemantics / TestEvictDeriveCapacityAndSegmentCaps
// 钉住。纪律：不设 s.budget=0 隔离（budget=3 生产装配值在场；每次 set 的
// costSum 峰值 4 在同一 set 内被 maintain 1v1 收敛回 3，enforceBudget
// 循环全程零触发）；时间经假时钟注入。
func TestNewShardCapacityAdmissionOneVOne(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 4, MaxCost: 9})
	defer c.Close()
	if !c.janitor.shutdown(time.Second) {
		t.Fatal("janitor shutdown must succeed")
	}
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now

	// 生产装配断言：budget=3（未被隔离）；每分片段容量 = deriveCapacity(3)
	// 经 [1,3] 下限带 → win/prob/prot = 1/1/1（main 满阈值 2）。
	s := c.shards[0]
	if s.budget != 3 {
		t.Fatalf("shard budget = %d, want 3 (production assembly, no isolation)", s.budget)
	}
	if s.lists.winCap != 1 || s.lists.probCap != 1 || s.lists.protCap != 1 {
		t.Fatalf("shard caps = %d/%d/%d, want 1/1/1 (deriveCapacity(budget=3) with segment floor 1)",
			s.lists.winCap, s.lists.probCap, s.lists.protCap)
	}

	// 收集 6 个哈希落入 shard 0 的键（生产路由 h & shardMask）。
	keys := make([]string, 0, 6)
	for i := 0; len(keys) < 6; i++ {
		k := fmt.Sprintf("k%d", i)
		if c.hashFn(k)&c.shardMask == 0 {
			keys = append(keys, k)
		}
	}
	kA, kB, kC, kD, kE, kF := keys[0], keys[1], keys[2], keys[3], keys[4], keys[5]
	hA, hB, hC, hD, hE, hF := c.hashFn(kA), c.hashFn(kB), c.hashFn(kC), c.hashFn(kD), c.hashFn(kE), c.hashFn(kF)

	// 填充：A、B 相继经 window 溢出直接准入（main 未满），main 满（2/2）。
	c.Set(kA, "v")
	c.Set(kB, "v")
	c.Set(kC, "v") // window=[C]；C 尚未成为候选
	if s.lists.probLen+s.lists.protLen != s.lists.probCap+s.lists.protCap {
		t.Fatalf("main = %d, want full %d after three sets (per-shard capacity must be fillable)",
			s.lists.probLen+s.lists.protLen, s.lists.probCap+s.lists.protCap)
	}

	// 预热 D 的全局 sketch 频率（白盒直写；首见仅置 doorkeeper 位，须多次）。
	// A/B/C 的频率仍在 per-shard bpw 缓冲（<64 未刷）→ sketch 侧恒 0。
	for range 5 {
		c.sketch.increment(hD)
	}
	if c.sketch.estimate(hD) == 0 {
		t.Fatal("precondition: preheated candidate must have estimate > 0")
	}
	if c.sketch.estimate(hA) != 0 {
		t.Fatal("precondition: fill keys must have estimate 0 (records still buffered in bpw)")
	}

	c.Set(kD, "v") // 候选 C vs victim A：0:0 平局 → 拒绝 C
	if _, exists := s.items[hC]; exists {
		t.Fatal("low-freq candidate C must be rejected on tie (1v1 admission branch reached)")
	}
	if got := c.Stats().Evictions; got != 1 {
		t.Fatalf("evictions = %d, want 1 (candidate C rejected)", got)
	}

	c.Set(kE, "v") // 候选 D（高频）vs victim A（0）→ D 准入、A 被逐
	e, exists := s.items[hD]
	if !exists {
		t.Fatal("high-freq candidate D must win the 1v1 admission and survive")
	}
	if seg := s.lists.slab[e.idx].segment; seg != segProbation {
		t.Fatalf("admitted candidate D segment = %d, want segProbation(%d)", seg, segProbation)
	}
	if _, exists := s.items[hA]; exists {
		t.Fatal("victim A must be emitted when the high-freq candidate is admitted")
	}
	if got := c.Stats().Evictions; got != 2 {
		t.Fatalf("evictions = %d, want 2 (C rejected + A emitted)", got)
	}

	c.Set(kF, "v") // 候选 E（0）vs victim B（0）→ 平局拒绝 E
	if _, exists := s.items[hE]; exists {
		t.Fatal("low-freq candidate E must be rejected on tie")
	}
	if e, ok := s.items[hF]; !ok || s.lists.slab[e.idx].segment != segWindow {
		t.Fatal("newest key F must stay in window")
	}
	if _, exists := s.items[hD]; !exists {
		t.Fatal("high-freq D must stay protected in probation")
	}
	if _, exists := s.items[hB]; !exists {
		t.Fatal("victim-side B must survive: tie rejects the candidate, not the victim")
	}
	if got := c.Stats().Evictions; got != 3 {
		t.Fatalf("evictions = %d, want 3 (C, A, E)", got)
	}
	// 预算执法未介入（costSum 峰值 4 在同一 set 内被 maintain 收敛回 3，
	// enforceBudget 零触发）：淘汰全部来自 maintain 1v1。
	if s.costSum != 3 {
		t.Fatalf("costSum = %d, want 3 (budget enforcement must stay inert; maintain 1v1 does all the work)", s.costSum)
	}
	if got := c.totalCost.Load(); got != s.costSum {
		t.Fatalf("totalCost = %d, want == costSum %d", got, s.costSum)
	}
	checkEvictInvariants(t, s.lists)
}

// ===================== W8a · 裁决 A（2026-11-30）：预算形态频率准入 =====================
//
// W7 不可达性证明（数学 + profile 实锤）：预算形态（MaxCost>0）下 maintain 的
// 容量 1v1 频率准入结构性不可达——1v1 需 mainLen>=mainCap 且 winLen>winCap 同时
// 成立（total >= mainCap+winCap+1 ≈ 1.01C+1 > budget），而 enforceBudget 每次
// set 后钳制 total<=budget。裁决 A：enforceBudget 淘汰时做频率比较（candidate=
// window 尾、victim=probation 尾（空则 protected 尾），estimate 严格高者存活，
// 平局拒绝 candidate——与 maintain 1v1 平局语义一致），与 Caffeine 语义对齐，
// 全 cost 分布下准入生效。以下三测试均为生产 New 接线（Shards>=2 + MaxCost>0），
// 修复前 RED：旧位置序（probTail→protTail→winTail）会冤杀高频 victim。

// collectShardKeys 收集 n 个经生产路由（h & shardMask == 0）落入 shard 0 的键
// （与 TestNewShardCapacityAdmissionOneVOne 同款手法）。
func collectShardKeys(c *Cache[string, string], n int) []string {
	keys := make([]string, 0, n)
	for i := 0; len(keys) < n; i++ {
		k := fmt.Sprintf("bk%d", i)
		if c.hashFn(k)&c.shardMask == 0 {
			keys = append(keys, k)
		}
	}
	return keys
}

// preheatEstimate 以白盒 increment 将 keyHash h 的 sketch 频率估计抬升到
// target（首见仅置 doorkeeper 位不进 CMS，故须循环；estimate 单调不减且
// target 远低于饱和值 15，循环必然终止）。手法同
// TestNewShardCapacityAdmissionOneVOne 的 sketch 预热。
func preheatEstimate(c *Cache[string, string], h uint64, target uint8) {
	for c.sketch.estimate(h) < target {
		c.sketch.increment(h)
	}
}

// newBudgetAdmissionCache 构造裁决 A 测试的标准生产形态：Shards=2 +
// MaxCost=2000 → 每分片 budget=1000、evictCap=deriveCapacity(1000) →
// winCap/probCap/protCap = 10/200/800（main 满阈值 1000）。janitor 已停
// （确定性纪律）；假时钟经 c.now 注入（项目纪律：禁止真实时间驱动断言）。
func newBudgetAdmissionCache(t *testing.T, costFunc func(string, string) int64) (*Cache[string, string], *shard[string, string]) {
	t.Helper()
	c := New[string, string](Options[string, string]{Shards: 2, MaxCost: 2000, CostFunc: costFunc})
	t.Cleanup(c.Close)
	if !c.janitor.shutdown(time.Second) {
		t.Fatal("janitor shutdown must succeed")
	}
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now
	s := c.shards[0]
	if s.budget != 1000 {
		t.Fatalf("shard budget = %d, want 1000 (ceil(2000/2), production assembly)", s.budget)
	}
	if s.lists.winCap != 10 || s.lists.probCap != 200 || s.lists.protCap != 800 {
		t.Fatalf("shard caps = %d/%d/%d, want 10/200/800 (deriveCapacity(budget=1000))",
			s.lists.winCap, s.lists.probCap, s.lists.protCap)
	}
	return c, s
}

// TestBudgetAdmissionFrequencyComparison 钉住裁决 A 核心行为（cost=1 生产
// 默认形态，修复前 RED）：填满至预算后，probation 尾的热 victim（sketch 预热）
// 必须在一次冷键插入触发的预算执法中存活；被逐的必须是 window 尾的冷
// candidate。构造的位置序与频率序结论相反：旧位置序（pickBudgetVictim →
// probTail）会冤杀热 victim——本测试即其回归反证。
//
// 场景推演（白盒确定性）：1000 键填充后 window=[fill990..fill999]（尾
// fill990）、probation 尾 = fill0；bpw 记录 1000 条仅前 960 条成批刷入
// sketch（单次观察只置 doorkeeper 位 → estimate 恒 0），fill0 经白盒预热
// estimate=5。Set 冷键 → maintain 将 winTail(fill990) 准入 probation 头
// （main=990<1000 未满，容量 1v1 不触发——W7 不可达性的现场印证）→
// enforceBudget：candidate=winTail=fill991（est 0，其记录仍在 bpw 缓冲）、
// victim=probTail=fill0（est 5）→ 0 > 5 假 → 逐 candidate。
func TestBudgetAdmissionFrequencyComparison(t *testing.T) {
	c, s := newBudgetAdmissionCache(t, nil)
	fill := collectShardKeys(c, 1001)
	for _, k := range fill[:1000] {
		c.Set(k, "v")
	}
	if s.costSum != 1000 {
		t.Fatalf("setup: costSum = %d, want 1000 (filled to budget)", s.costSum)
	}
	if got := c.Stats().Evictions; got != 0 {
		t.Fatalf("setup: evictions = %d, want 0 (fill must not exceed budget)", got)
	}

	hot, candidate, cold := fill[0], fill[991], fill[1000]
	hHot, hCand, hCold := c.hashFn(hot), c.hashFn(candidate), c.hashFn(cold)
	preheatEstimate(c, hHot, 5)
	if c.sketch.estimate(hHot) == 0 || c.sketch.estimate(hCand) != 0 {
		t.Fatalf("precondition: est(hot)=%d want >0, est(candidate)=%d want 0",
			c.sketch.estimate(hHot), c.sketch.estimate(hCand))
	}

	c.Set(cold, "v")

	if _, exists := s.items[hHot]; !exists {
		t.Fatal("hot probation-tail victim must survive: frequency comparison spares it (positional order would have evicted it)")
	}
	if _, exists := s.items[hCand]; exists {
		t.Fatal("cold window-tail candidate must be evicted (estimate 0 <= victim 5)")
	}
	if _, exists := s.items[hCold]; !exists {
		t.Fatal("newly set key must survive (exactly one entry is evicted)")
	}
	if _, exists := s.items[c.hashFn(fill[990])]; !exists {
		t.Fatal("fill[990] must survive (maintain admits it into probation before the budget pass)")
	}
	if s.costSum != 1000 {
		t.Fatalf("costSum = %d, want 1000 (one cost-1 entry evicted)", s.costSum)
	}
	if got := c.totalCost.Load(); got != s.costSum {
		t.Fatalf("totalCost = %d, want == costSum %d", got, s.costSum)
	}
	if got := c.Stats().Evictions; got != 1 {
		t.Fatalf("evictions = %d, want 1 (exactly one budget eviction)", got)
	}
	checkEvictInvariants(t, s.lists)
}

// TestBudgetAdmissionCostGreaterThanOne 钉住裁决 A 的"全 cost 分布下准入
// 生效"验收（修复前 RED）：CostFunc 恒 3、预算 binding（costSum 超预算 2）
// 时，预算执法仍走频率比较——热 victim 存活、冷 candidate（window 尾）被逐，
// 单次淘汰（cost 3）即收敛。旧位置序逐 probTail 热键 → RED。
func TestBudgetAdmissionCostGreaterThanOne(t *testing.T) {
	c, s := newBudgetAdmissionCache(t, func(string, string) int64 { return 3 })
	fill := collectShardKeys(c, 334)
	for _, k := range fill[:333] {
		c.Set(k, "v") // 333 × 3 = 999 ≤ 1000：填充期预算不介入
	}
	if s.costSum != 999 {
		t.Fatalf("setup: costSum = %d, want 999", s.costSum)
	}

	hot, candidate, cold := fill[0], fill[324], fill[333]
	hHot, hCand, hCold := c.hashFn(hot), c.hashFn(candidate), c.hashFn(cold)
	preheatEstimate(c, hHot, 5)
	if c.sketch.estimate(hHot) == 0 || c.sketch.estimate(hCand) != 0 {
		t.Fatalf("precondition: est(hot)=%d want >0, est(candidate)=%d want 0",
			c.sketch.estimate(hHot), c.sketch.estimate(hCand))
	}

	c.Set(cold, "v") // costSum 999+3=1002 > 1000 → 预算执法恰逐一条 cost-3 条目

	if _, exists := s.items[hHot]; !exists {
		t.Fatal("hot probation-tail victim must survive under cost>1 budget binding (ruling A: all cost distributions)")
	}
	if _, exists := s.items[hCand]; exists {
		t.Fatal("cold window-tail candidate must be evicted (cost>1 workload)")
	}
	if _, exists := s.items[hCold]; !exists {
		t.Fatal("newly set key must survive (one eviction of cost 3 converges 1002 -> 999)")
	}
	if s.costSum != 999 {
		t.Fatalf("costSum = %d, want 999 (1002 - one cost-3 eviction)", s.costSum)
	}
	if got := c.Stats().Evictions; got != 1 {
		t.Fatalf("evictions = %d, want 1", got)
	}
	checkEvictInvariants(t, s.lists)
}

// TestBudgetAdmissionTieRejectsCandidate 钉住裁决 A 平局语义（修复前 RED）：
// candidate 与 victim 的 estimate 相等（均预热至 5）→ 平局拒绝 candidate
// （window 尾冷位新键被逐）、victim 存活——与 maintain 容量 1v1 的平局拒绝
// 语义（evict.go 冻结契约）一致。若误用 >=（平局逐 victim）则热 victim 死亡，
// 断言捕获；旧位置序同样逐 probTail victim → RED。
func TestBudgetAdmissionTieRejectsCandidate(t *testing.T) {
	c, s := newBudgetAdmissionCache(t, nil)
	fill := collectShardKeys(c, 1001)
	for _, k := range fill[:1000] {
		c.Set(k, "v")
	}
	if s.costSum != 1000 {
		t.Fatalf("setup: costSum = %d, want 1000", s.costSum)
	}

	victim, candidate, cold := fill[0], fill[991], fill[1000]
	hVictim, hCand, hCold := c.hashFn(victim), c.hashFn(candidate), c.hashFn(cold)
	preheatEstimate(c, hVictim, 5)
	preheatEstimate(c, hCand, 5)
	if e1, e2 := c.sketch.estimate(hVictim), c.sketch.estimate(hCand); e1 != e2 || e1 == 0 {
		t.Fatalf("precondition: est(victim)=%d est(candidate)=%d, want equal and >0 (explicit tie)", e1, e2)
	}

	c.Set(cold, "v")

	if _, exists := s.items[hCand]; exists {
		t.Fatal("tie must reject the candidate (window tail), parity with maintain 1v1 tie semantics")
	}
	if _, exists := s.items[hVictim]; !exists {
		t.Fatal("tie must spare the victim (>= semantics would wrongly evict it)")
	}
	if _, exists := s.items[hCold]; !exists {
		t.Fatal("newly set key must survive (exactly one eviction)")
	}
	if s.costSum != 1000 {
		t.Fatalf("costSum = %d, want 1000", s.costSum)
	}
	if got := c.Stats().Evictions; got != 1 {
		t.Fatalf("evictions = %d, want 1", got)
	}
	checkEvictInvariants(t, s.lists)
}

// TestNewSmallMaxCostCapacitySemantics 钉住 R2-P1-B 修复（裁决 2026-11-30：
// 余量分配）：恢复第 1 轮 P1-B 验收强口径——写入 50 个 cost=1 键后
// len(items) == min(写入数, budget 允许数) == min(50, MaxCost)，且无
// 非预期 Evicted 风暴（evictions == 50 - 存活数）。段容量语义：
//   - MaxCost ∈ [1,3]：容量余量不足，三段取下限 1/1/1（三段和 3 > 容量的
//     极小容量语义：结构上限高于预算，预算执法收敛到 MaxCost 条，如实断言）；
//   - MaxCost ∈ [4,99]：win=1 / prob=1 / prot=MaxCost-2（余量全归
//     protected，三段和 == 容量，容量余量不再丢失）；
//   - MaxCost >= 100：整除公式一字不变（1%/20%/80%）。
//
// 旧行为（缺陷实证，R2 探针 R1）：[1,3] 带曾全 0 退化恰 1 条目（第 1 轮
// 已修）；[4,99] 带恒 1/1/1 → MaxCost=50 只持 3 条目、98.5% 写产生
// Evicted 通知（本轮修复对象）。
func TestNewSmallMaxCostCapacitySemantics(t *testing.T) {
	cases := []struct {
		maxCost   int64
		wantCaps  [3]uint32 // winCap/probCap/protCap
		wantItems int       // 写入 50 个不同键后的存活条数 = min(50, maxCost)
	}{
		{maxCost: 1, wantCaps: [3]uint32{1, 1, 1}, wantItems: 1},
		{maxCost: 2, wantCaps: [3]uint32{1, 1, 1}, wantItems: 2},
		{maxCost: 3, wantCaps: [3]uint32{1, 1, 1}, wantItems: 3},
		{maxCost: 4, wantCaps: [3]uint32{1, 1, 2}, wantItems: 4},
		{maxCost: 50, wantCaps: [3]uint32{1, 1, 48}, wantItems: 50},
		{maxCost: 99, wantCaps: [3]uint32{1, 1, 97}, wantItems: 50},
		{maxCost: 100, wantCaps: [3]uint32{1, 20, 80}, wantItems: 50},
		{maxCost: 101, wantCaps: [3]uint32{1, 20, 80}, wantItems: 50},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("MaxCost=%d", tc.maxCost), func(t *testing.T) {
			c := New[string, string](Options[string, string]{Shards: 1, MaxCost: tc.maxCost})
			defer c.Close()
			if !c.janitor.shutdown(time.Second) {
				t.Fatal("janitor shutdown must succeed")
			}
			fc := newFakeClock(1_700_000_000_000_000_000)
			c.now = fc.Now
			s := c.shards[0]
			if got := [3]uint32{s.lists.winCap, s.lists.probCap, s.lists.protCap}; got != tc.wantCaps {
				t.Fatalf("segment caps = %d/%d/%d, want %d/%d/%d (residual to protected in [4,99]; floor 1/1/1 in [1,3]; formula unchanged >= 100)",
					got[0], got[1], got[2], tc.wantCaps[0], tc.wantCaps[1], tc.wantCaps[2])
			}
			for i := range 50 {
				c.Set(fmt.Sprintf("k%02d", i), "v")
			}
			if len(s.items) != tc.wantItems {
				t.Fatalf("len(items) = %d, want %d (round-1 acceptance: items == min(writes, budget allowance))",
					len(s.items), tc.wantItems)
			}
			if s.costSum != int64(tc.wantItems) || c.totalCost.Load() != s.costSum {
				t.Fatalf("costSum = %d / totalCost = %d, want %d/%d (two-level accounting consistent)",
					s.costSum, c.totalCost.Load(), tc.wantItems, tc.wantItems)
			}
			// 淘汰次数 = 写入数 - 存活数：无超出容量语义的额外风暴。
			if got := c.Stats().Evictions; got != int64(50-tc.wantItems) {
				t.Fatalf("evictions = %d, want %d (50 writes - %d survivors)", got, 50-tc.wantItems, tc.wantItems)
			}
			checkEvictInvariants(t, s.lists)
		})
	}
}

// TestNewWiringIsomorphicWithSimulator 钉住生产装配与 H1 门禁模拟器的容量
// 口径同构（防"验证模型 != 生产模型"复发，P0-1 审查教训）：模拟器按
// perCap = totalCap/shards 构造 newEvictLists（benchmark_test.go newSimA3），
// 生产 New 修复后按 budget = ceil(maxCost/shards) 取 deriveCapacity(budget)；
// 整除形态（100000/16 = 6250）下两者必须给出完全一致的段容量
// （win 62 / prob 1240 / prot 4960），且全分片槽位总和 == evictSlotTotal。
// MaxCost=0 形态：全局 defaultEvictCapacity(1<<20) 均分各分片（I-2 补裁决）。
func TestNewWiringIsomorphicWithSimulator(t *testing.T) {
	const totalCap = 100_000
	const shards = 16
	c := New[string, string](Options[string, string]{MaxCost: totalCap, Shards: shards})
	defer c.Close()

	sim := newEvictLists(totalCap / uint32(shards)) // 模拟器 perCap 口径
	if sim.winCap != 62 || sim.probCap != 1240 || sim.protCap != 4960 {
		t.Fatalf("simulator caps = %d/%d/%d, want 62/1240/4960", sim.winCap, sim.probCap, sim.protCap)
	}
	for i, s := range c.shards {
		if s.lists.winCap != sim.winCap || s.lists.probCap != sim.probCap || s.lists.protCap != sim.protCap {
			t.Fatalf("shard %d caps = %d/%d/%d, want %d/%d/%d (production wiring must be isomorphic with the H1 simulator)",
				i, s.lists.winCap, s.lists.probCap, s.lists.protCap, sim.winCap, sim.probCap, sim.protCap)
		}
	}
	var slots uint64
	for _, s := range c.shards {
		slots += uint64(s.lists.winCap) + uint64(s.lists.probCap) + uint64(s.lists.protCap)
	}
	if want := evictSlotTotal(shards, totalCap); slots != want {
		t.Fatalf("production slot total = %d, want evictSlotTotal(%d, %d) = %d", slots, shards, totalCap, want)
	}

	// MaxCost=0：每分片 = defaultEvictCapacity/shards（全局默认容量均分口径）。
	z := New[string, string](Options[string, string]{Shards: 4})
	defer z.Close()
	def := newEvictLists(defaultEvictCapacity / 4)
	for i, s := range z.shards {
		if s.lists.winCap != def.winCap || s.lists.probCap != def.probCap || s.lists.protCap != def.protCap {
			t.Fatalf("MaxCost=0 shard %d caps = %d/%d/%d, want %d/%d/%d (defaultEvictCapacity evenly split)",
				i, s.lists.winCap, s.lists.probCap, s.lists.protCap, def.winCap, def.probCap, def.protCap)
		}
	}
}

// ---------- W2 · P2-1/遗留① 记账口径收敛（accountRemoval）回归 ----------

// newAccountingCache 构造记账断言专用缓存：单分片 + OnRemoved 事件记录器 +
// 已停后台 janitor（白盒驱动各移除路径，排除 100ms tick 干扰；覆写 c.now
// 前必须先 shutdown 建立 happens-before——与 newFakeClockCache 同一纪律）。
func newAccountingCache(t *testing.T, mutate func(o *Options[string, string])) (*Cache[string, string], *removalLog[string, string]) {
	t.Helper()
	rl := &removalLog[string, string]{}
	o := Options[string, string]{Shards: 1, OnRemoved: rl.record}
	if mutate != nil {
		mutate(&o)
	}
	c := New[string, string](o)
	t.Cleanup(c.Close) // Close 幂等：closeAndAssertAccounting 提前调用后此处重复无害
	if !c.janitor.shutdown(time.Second) {
		t.Fatal("janitor shutdown must succeed before white-box accounting drives")
	}
	return c, rl
}

// closeAndAssertAccounting 先 Close（drainStop 保证已入队通知全部送达、计数
// 确定化——异步通知的确定性观测），再核对记账三要素：全局 totalCost、
// Evictions 计数、通知事件多重集（key/cause → 次数，"恰一次"语义）。
// C-5 后 Evictions 经 Stats() 聚合读取（per-shard 求和，语义等价）。
func closeAndAssertAccounting(t *testing.T, c *Cache[string, string], rl *removalLog[string, string],
	wantTotal, wantEvictions int64, wantEvents map[string]int) {
	t.Helper()
	c.Close()
	if got := c.totalCost.Load(); got != wantTotal {
		t.Fatalf("totalCost = %d, want %d", got, wantTotal)
	}
	if got := c.Stats().Evictions; got != wantEvictions {
		t.Fatalf("evictions = %d, want %d", got, wantEvictions)
	}
	got := make(map[string]int)
	for _, ev := range rl.snapshot() {
		got[ev.key+"/"+ev.cause.String()]++
	}
	if len(got) != len(wantEvents) {
		t.Fatalf("notification multiset = %v, want %v", got, wantEvents)
	}
	for k, want := range wantEvents {
		if got[k] != want {
			t.Fatalf("notifications[%s] = %d, want %d (full multiset: %v)", k, got[k], want, got)
		}
	}
}

// P2-1 口径修复回归：get 惰性过期路径的通知/Evictions 计数必须以 removeAt
// 实际成功为条件。修复前行为（RED 基线，审查报告 §5 遗留①）：notify+evictions
// 位于 if-removed 块外——白盒构造 removeAt 失败（nilIdx 哨兵条目/已释放节点，
// 生产不可达、白盒可达，报告 §5 观察①）后被 Get 反复命中时每次都重复投递
// Expired 通知并重复计数，且条目永不移除。修复后：移除失败零通知、零计数、
// 零扣减；Misses 仍按 docs/06 §4 口径恒计（惰性过期按未命中处理，与移除
// 成败无关）。
func TestLazyExpiryFailedRemovalSkipsNotifyAndCount(t *testing.T) {
	newGhost := func(t *testing.T, idx uint32) (*Cache[string, string], *removalLog[string, string], *shard[string, string], uint64) {
		t.Helper()
		c, rl := newAccountingCache(t, nil)
		s := c.shards[0]
		h := c.hashFn("ghost")
		// expireAt=1（绝对 UnixNano）：任何真实/假时钟读数都已过期。
		s.items[h] = entry[string, string]{key: "ghost", value: "v", idx: idx, expireAt: 1, cost: 7}
		return c, rl, s, h
	}
	// countGhostExpired 统计 ghost 键的 Expired 通知数（consumer 异步送达，
	// 经 waitFor 轮询观测）。
	countGhostExpired := func(rl *removalLog[string, string]) int {
		n := 0
		for _, ev := range rl.snapshot() {
			if ev.key == "ghost" && ev.cause == RemovalCauseExpired {
				n++
			}
		}
		return n
	}

	t.Run("nilIdx sentinel entry", func(t *testing.T) {
		c, rl, s, h := newGhost(t, nilIdx)
		for i := 1; i <= 2; i++ {
			if v, ok := c.Get("ghost"); ok || v != "" {
				t.Fatalf("Get #%d on expired ghost = (%q, %v), want (\"\", false)", i, v, ok)
			}
		}
		if got := c.Stats().Evictions; got != 0 {
			t.Fatalf("evictions = %d, want 0 (failed removal must not count an eviction)", got)
		}
		if got := c.totalCost.Load(); got != 0 {
			t.Fatalf("totalCost = %d, want 0 (failed removal must not decrement)", got)
		}
		if got := c.Stats().Misses; got != 2 {
			t.Fatalf("misses = %d, want 2 (lazy expiry counts as a miss regardless of removal outcome)", got)
		}
		if waitFor(func() bool { return countGhostExpired(rl) > 0 }, 200*time.Millisecond) {
			t.Fatalf("OnRemoved received %d expired-ghost events, want 0 (failed removal must not notify)",
				countGhostExpired(rl))
		}
		// 条目滞留是白盒限定的已知行为（审查报告 §5 观察①）：nilIdx 条目无
		// 移除路径，本测试只钉住"不重复通知/计数"。
		if _, exists := s.items[h]; !exists {
			t.Fatal("ghost entry must remain in items (removeAt on nilIdx safely fails)")
		}
	})

	t.Run("released node", func(t *testing.T) {
		c, rl := newAccountingCache(t, nil)
		s := c.shards[0]
		// 真实写入后 Delete：节点释放（segReleased+身份清零，CARRY-P2-A）
		// 入 free-list；再注入指向已释放节点的条目 → removeAt 判"已释放"
		// 安全返回 false。
		c.Set("tmp", "v")
		released := s.items[c.hashFn("tmp")].idx
		c.Delete("tmp") // Deleted(tmp) 通知恰一次，作为尾部对照基线
		h := c.hashFn("ghost")
		s.items[h] = entry[string, string]{key: "ghost", value: "v", idx: released, expireAt: 1, cost: 7}
		if _, ok := c.Get("ghost"); ok {
			t.Fatal("Get on expired ghost must miss")
		}
		if got := c.Stats().Evictions; got != 0 {
			t.Fatalf("evictions = %d, want 0 (removal of a released node safely fails, no eviction counted)", got)
		}
		if waitFor(func() bool { return countGhostExpired(rl) > 0 }, 200*time.Millisecond) {
			t.Fatalf("OnRemoved received %d expired-ghost events, want 0", countGhostExpired(rl))
		}
		// 对照：Delete(tmp) 的 Deleted 通知恰投递一次（既有语义不受影响）。
		c.Close() // drain 后计数确定化
		deleted := 0
		for _, ev := range rl.snapshot() {
			if ev.key == "tmp" && ev.cause == RemovalCauseDeleted {
				deleted++
			}
		}
		if deleted != 1 {
			t.Fatalf("deleted-tmp notifications = %d, want 1 (baseline Delete semantics unchanged)", deleted)
		}
	})
}

// P2-1 记账一致性（五路径）：get 惰性过期 / set 准入 emit / 预算执法 /
// janitor 抽样过期 / 内存压力回收共用统一记账语义——每次实际移除恰一次
// totalCost 扣减、恰一次通知投递，cause ∈ {Evicted, Expired} 恰一次计入
// Evictions；removeAt 失败零记账（惰性过期失败行为修复前 RED 触发点，
// 其余四路径修复前后行为一致——本测试将其钉住为契约防收敛重构回归）。
func TestRemovalAccountingParityAcrossFivePaths(t *testing.T) {
	t.Run("lazy expiry success", func(t *testing.T) {
		c, rl := newAccountingCache(t, nil)
		fc := newFakeClock(1_700_000_000_000_000_000)
		c.now = fc.Now
		c.SetWithTTL("k", "v", time.Minute)
		fc.Advance(2 * time.Minute)
		if _, ok := c.Get("k"); ok {
			t.Fatal("Get after expiry must miss")
		}
		closeAndAssertAccounting(t, c, rl, 0, 1, map[string]int{"k/expired": 1})
	})

	t.Run("lazy expiry failed removal", func(t *testing.T) {
		c, rl := newAccountingCache(t, nil)
		s := c.shards[0]
		h := c.hashFn("ghost")
		s.items[h] = entry[string, string]{key: "ghost", value: "v", idx: nilIdx, expireAt: 1, cost: 7}
		for range 2 {
			if _, ok := c.Get("ghost"); ok {
				t.Fatal("Get on expired ghost must miss")
			}
		}
		// 修复前（RED）：evictions=2、ghost/expired 通知 ×2；修复后全零。
		closeAndAssertAccounting(t, c, rl, 0, 0, map[string]int{})
	})

	t.Run("maintain admission emit", func(t *testing.T) {
		c, rl := newAccountingCache(t, func(o *Options[string, string]) { o.MaxCost = 100 })
		s := c.shards[0]
		// 白盒隔离预算执法（与 TestCacheWindowOverflowEvictsViaMaintain 同款）：
		// 本行只观察 maintain 的 1v1 平局拒绝 emit。
		s.budget = 0
		for i := range 99 {
			c.Set(fmt.Sprintf("fill-%d", i), "v")
		}
		c.Set("ka", "1")
		c.Set("kb", "2")
		c.Set("kc", "3") // main 满 → candidate kb vs victim fill-0 平局 → emit kb
		if _, exists := s.items[c.hashFn("kb")]; exists {
			t.Fatal("kb must be emitted by maintain (frequency tie rejects the candidate)")
		}
		closeAndAssertAccounting(t, c, rl, 101, 1, map[string]int{"kb/evicted": 1})
	})

	t.Run("budget enforcement", func(t *testing.T) {
		c, rl := newAccountingCache(t, func(o *Options[string, string]) {
			o.MaxCost = 10
			o.CostFunc = func(string, string) int64 { return 6 }
		})
		c.Set("k1", "v")
		// W8a 裁决 A 重基线：costSum 12 > 10 → enforceBudget 走 budgetVictim
		// 频率比较——candidate=k2（window 尾，本次新键）、victim=k1（probation
		// 尾），sketch 全冷（2 条记录滞留 bpw 缓冲）平局 → 拒绝 candidate k2、
		// victim k1 存活（修复前位置序逐 probTail k1，事件为 k1/evicted）。
		// 记账语义不变：恰一次 totalCost 扣减、恰一次通知、恰一次 Evictions。
		c.Set("k2", "v")
		s := c.shards[0]
		if _, exists := s.items[c.hashFn("k2")]; exists {
			t.Fatal("k2 (cold candidate) must be rejected on the budget frequency tie (ruling A)")
		}
		if _, exists := s.items[c.hashFn("k1")]; !exists {
			t.Fatal("k1 (probation-tail victim) must survive the tie: parity with maintain 1v1")
		}
		closeAndAssertAccounting(t, c, rl, 6, 1, map[string]int{"k2/evicted": 1})
	})

	t.Run("janitor sampling", func(t *testing.T) {
		c, rl := newAccountingCache(t, nil)
		fc := newFakeClock(1_700_000_000_000_000_000)
		c.now = fc.Now
		c.SetWithTTL("k", "v", time.Minute)
		fc.Advance(2 * time.Minute)
		c.sampleExpired() // 白盒驱动 janitor 抽样路径
		closeAndAssertAccounting(t, c, rl, 0, 1, map[string]int{"k/expired": 1})
	})

	t.Run("memory pressure", func(t *testing.T) {
		c, rl := newAccountingCache(t, func(o *Options[string, string]) {
			o.MaxCost = 100
			o.MemLimitAware = true
			o.CostFunc = func(string, string) int64 { return 10 }
		})
		// seam 替换纪律：janitor 已停（newAccountingCache 保证），install 经
		// t.Cleanup 恢复包级读数。
		(&memStub{limit: 1000, heap: 950}).install(t) // 950 ≥ 0.9×1000 → 触发
		for i := range 10 {
			c.Set("k"+string(rune('0'+i)), "v") // k0..k9，costSum=100（≤budget 不触发预算执法）
		}
		c.memPressureEvict() // target = 100 - 100/5 = 80 → 逐 probTail 冷端 k0、k1
		closeAndAssertAccounting(t, c, rl, 80, 2, map[string]int{"k0/evicted": 1, "k1/evicted": 1})
	})
}
