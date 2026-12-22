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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newCapturingLogger 返回一个 logr.Logger，将每条格式化后的记录追加到 *lines。
// 测试局部辅助函数（testhelper_test.go 已定义 fakeClock/zipfStream/assertNoAllocs，
// 本文件不再重复定义）。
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
				require.NotNil(t, r, "New did not panic (%s)", tc.name)
				msg := fmt.Sprint(r)
				require.Contains(t, msg, tc.want, "panic %q does not mention %q", msg, tc.want)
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

		// 基准：>= NumCPU 的最小 2 的幂
		want := 1
		for want < runtime.NumCPU() {
			want *= 2
		}
		require.Equal(t, want, len(c.shards), "len(shards) must be the smallest power of two >= NumCPU")
		require.Equal(t, uint64(want)-1, c.shardMask, "shardMask")
		joined := strings.Join(lines, "\n")
		require.Contains(t, joined, "options adjusted", "expected %q Info log", "options adjusted")
	})

	t.Run("non power of two rounds up", func(t *testing.T) {
		var lines []string
		c := New[string, string](Options[string, string]{Shards: 3, Logger: newCapturingLogger(&lines)})
		defer c.Close()
		require.Len(t, c.shards, 4, "len(shards)")
		require.Contains(t, strings.Join(lines, "\n"), "options adjusted",
			"expected options adjusted Info log for non power-of-two Shards")
	})

	t.Run("explicit power of two unchanged", func(t *testing.T) {
		c := New[string, string](Options[string, string]{Shards: 8})
		defer c.Close()
		require.Len(t, c.shards, 8, "len(shards)")
		require.Equal(t, uint64(7), c.shardMask, "mask")
	})
}

// Shards 是唯一无上限护栏的数值配置（MaxCost 有 MaxUint32 钳制）——
// 1<<30 是合法输入（正数、2 的幂，不触发归一化日志），但 New 内
// make([]*shard, 2^30)=8GB 指针数组会导致进程 OOM。
// 修复：normalizeOptions 将 Shards 钳制到包内上限 shardUpperBound（不进入 Options），
// 钳到 2 的幂无需再归一化，沿既有惯例打 Info 日志。
func TestNewClampsShardsUpperBound(t *testing.T) {
	var lines []string
	c := New[string, string](Options[string, string]{Shards: 1 << 30, Logger: newCapturingLogger(&lines)})
	defer c.Close()

	const want = 1 << 12
	require.Len(t, c.shards, want, "oversized Shards must clamp to the internal upper bound")
	require.Equal(t, uint64(want)-1, c.shardMask, "shardMask")
	require.Contains(t, strings.Join(lines, "\n"), "options adjusted",
		"expected %q Info log for the clamp", "options adjusted")
	// 钳制后基础功能必须可用（分片路由与哈希定位不受影响）
	c.Set("k", "v")
	v, ok := c.Get("k")
	require.True(t, ok, "Get after the clamp")
	require.Equal(t, "v", v, "Get after the clamp")
}

func TestNewDefaultsLoggerToDiscard(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 2})
	defer c.Close()
	require.Equal(t, logr.Discard(), c.opts.logger, "zero-value Logger must normalize to logr.Discard()")
	// 调用必须 nil 安全（Discard 语义）
	c.opts.logger.Info("no panic")
	c.opts.logger.Error(nil, "no panic")
}

func TestRemovalCauseString(t *testing.T) {
	// 枚举顺序属于 API 契约（SemVer：取值稳定）
	require.True(t,
		RemovalCauseEvicted == 0 && RemovalCauseExpired == 1 &&
			RemovalCauseDeleted == 2 && RemovalCauseReplaced == 3,
		"RemovalCause iota order changed; this is a breaking API change")
	cases := map[RemovalCause]string{
		RemovalCauseEvicted:  "evicted",
		RemovalCauseExpired:  "expired",
		RemovalCauseDeleted:  "deleted",
		RemovalCauseReplaced: "replaced",
		RemovalCause(99):     "unknown",
	}
	for cause, want := range cases {
		assert.Equal(t, want, cause.String(), "RemovalCause(%d).String()", uint8(cause))
	}
}

func TestGetMissReturnsZeroValue(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 4})
	defer c.Close()
	v, ok := c.Get("missing")
	require.False(t, ok, "Get(missing) must report a miss")
	require.Empty(t, v, `Get(missing) value must be ""`)

	ci := New[int, int](Options[int, int]{Shards: 4})
	defer ci.Close()
	vi, oki := ci.Get(7)
	require.False(t, oki, "Get(7) must report a miss")
	require.Zero(t, vi, "Get(7) value must be 0")
}

func TestSetGetRoundTrip(t *testing.T) {
	t.Run("K=string,V=string", func(t *testing.T) {
		c := New[string, string](Options[string, string]{Shards: 4})
		defer c.Close()
		c.Set("user:1", "alice")
		v, ok := c.Get("user:1")
		require.True(t, ok, "Get after Set")
		require.Equal(t, "alice", v, "Get after Set")
	})
	t.Run("K=int,V=int", func(t *testing.T) {
		c := New[int, int](Options[int, int]{Shards: 4})
		defer c.Close()
		c.Set(42, 43)
		v, ok := c.Get(42)
		require.True(t, ok, "Get after Set")
		require.Equal(t, 43, v, "Get after Set")
	})
	t.Run("no TTL by default", func(t *testing.T) {
		c := New[string, string](Options[string, string]{Shards: 2})
		defer c.Close()
		c.Set("k", "v")
		h := c.hashFn("k")
		sh := c.shards[h&c.shardMask]
		e := sh.items[h]
		require.Zero(t, e.expireAt, "expireAt must be 0 (no DefaultTTL)")
		require.Equal(t, "k", e.key, "entry key")
		require.Equal(t, "v", e.value, "entry value")
		require.Equal(t, int64(1), e.cost, "entry cost")
		// set 写入有效 slab 下标，节点携带 keyHash 且位于 window 段
		require.NotEqual(t, ^uint32(0), e.idx, "entry.idx must be a valid slab index after T5 wiring")
		require.Less(t, e.idx, uint32(len(sh.lists.slab)), "entry.idx must be within the slab")
		n := sh.lists.slab[e.idx]
		require.Equal(t, h, n.keyHash, "slab node keyHash")
		require.Equal(t, segWindow, n.segment, "slab node must sit in the window segment")
	})
}

func TestSetOverwriteSyncsCostSumAndTotalCost(t *testing.T) {
	c := New[string, string](Options[string, string]{
		Shards:   1,
		CostFunc: func(k, v string) int64 { return int64(len(v)) },
	})
	defer c.Close()

	c.Set("k", "aaaaa") // 成本 5
	require.Equal(t, int64(5), c.shards[0].costSum, "costSum")
	require.Equal(t, int64(5), c.totalCost.Load(), "totalCost")

	c.Set("k", "aaa") // 覆写，成本 3，增量 -2
	v, ok := c.Get("k")
	require.True(t, ok, "Get after overwrite")
	require.Equal(t, "aaa", v, "Get after overwrite")
	require.Equal(t, int64(3), c.shards[0].costSum, "costSum (differential correction)")
	require.Equal(t, int64(3), c.totalCost.Load(), "totalCost (in sync with costSum)")

	c.Set("other", "xx") // 成本 2
	require.Equal(t, int64(5), c.shards[0].costSum, "costSum")
	require.Equal(t, int64(5), c.totalCost.Load(), "totalCost")
}

func TestSetWithTTLWritesExpireAt(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1})
	defer c.Close()
	// 覆写 c.now 前先停 janitor——后台 tick 会读取 c.now，必须先经
	// shutdown 建立 happens-before，否则 -race 将报告无同步读写冲突
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	// 内联闭包假时钟（具名辅助类型归 Task 2 所有）
	var nowV int64 = 1_700_000_000_000_000_000
	c.now = func() int64 { return atomic.LoadInt64(&nowV) }

	c.SetWithTTL("k", "v", time.Minute)
	h := c.hashFn("k")
	e, ok := c.shards[0].items[h]
	require.True(t, ok, "entry not stored")
	require.Equal(t, nowV+int64(time.Minute), e.expireAt, "expireAt must be now+ttl")

	// ttl <= 0 表示永不过期
	c.SetWithTTL("zero", "v", 0)
	require.Zero(t, c.shards[0].items[c.hashFn("zero")].expireAt, "ttl=0: expireAt must be 0")
	c.SetWithTTL("neg", "v", -time.Second)
	require.Zero(t, c.shards[0].items[c.hashFn("neg")].expireAt, "ttl<0: expireAt must be 0")
}

// SetWithTTL 的 expireAt = now + ttl 加法无饱和钳制——ttl 足够大时 int64
// 溢出为负，TTL 语义从"远期过期"反转为"立即过期"（now() >= e.expireAt 恒真）。
// 触发需 ttl > MaxInt64-now（>236 年的病态输入，现实 TTL 不可达）；
// 饱和钳制到 MaxInt64 保持"远期过期"语义。钳制是纯整数比较/赋值，
// 热路径零分配纪律不变。
func TestSetWithTTLHugeTTLSaturatesExpireAt(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1})
	defer c.Close()
	// 覆写 c.now 前先停 janitor——建立 happens-before，防 -race 误报
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	const nowV int64 = 1_700_000_000_000_000_000
	c.now = func() int64 { return nowV }

	// 溢出用例：now + MaxInt64 必回绕为负 → 钳制到 MaxInt64
	c.SetWithTTL("huge", "v", time.Duration(math.MaxInt64))
	e, ok := c.shards[0].items[c.hashFn("huge")]
	require.True(t, ok, "huge-ttl entry must be stored")
	require.Equal(t, int64(math.MaxInt64), e.expireAt,
		"huge ttl: expireAt must saturate to math.MaxInt64 (no overflow reversal)")
	// 边界用例：now + ttl 恰等于 MaxInt64（不溢出）→ 精确值，不经钳制
	// （钳制不得吞掉恰好达到上界的合法值）
	c.SetWithTTL("exact", "v", time.Duration(math.MaxInt64-nowV))
	e, ok = c.shards[0].items[c.hashFn("exact")]
	require.True(t, ok, "boundary-ttl entry must be stored")
	require.Equal(t, int64(math.MaxInt64), e.expireAt,
		"boundary ttl: expireAt must be the exact math.MaxInt64 (no clamp needed)")
	// 语义断言：钳制后条目不得"立即过期"（Get 仍可见）
	v, got := c.Get("huge")
	require.True(t, got, "Get after saturated Set (far-future expiry, not immediate)")
	require.Equal(t, "v", v, "Get after saturated Set")
}

func TestSetUsesDefaultTTL(t *testing.T) {
	c := New[string, string](Options[string, string]{
		Shards:     1,
		DefaultTTL: 5 * time.Minute,
	})
	defer c.Close()
	// 覆写 c.now 前先停 janitor（建立 happens-before，防 -race 误报）
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	var nowV int64 = 1_700_000_000_000_000_000
	c.now = func() int64 { return atomic.LoadInt64(&nowV) }

	c.Set("k", "v")
	h := c.hashFn("k")
	require.Equal(t, nowV+int64(5*time.Minute), c.shards[0].items[h].expireAt,
		"expireAt must be DefaultTTL based")
}

func TestDeleteRemovesEntryAndSyncsCost(t *testing.T) {
	c := New[string, string](Options[string, string]{
		Shards:   1,
		CostFunc: func(k, v string) int64 { return int64(len(v)) },
	})
	defer c.Close()

	c.Set("k", "abcd") // 成本 4
	c.Delete("k")
	_, ok := c.Get("k")
	require.False(t, ok, "Get after Delete must miss")
	require.Zero(t, c.shards[0].costSum, "costSum")
	require.Zero(t, c.totalCost.Load(), "totalCost")
}

func TestDeleteMissingKeyIsNoOp(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1})
	defer c.Close()

	c.Set("a", "x") // 成本 1
	c.Delete("missing")
	require.Equal(t, int64(1), c.shards[0].costSum, "costSum (untouched)")
	require.Equal(t, int64(1), c.totalCost.Load(), "totalCost (untouched)")
	_, ok := c.Get("a")
	require.True(t, ok, "existing key must survive a no-op Delete")
}

func TestCloseIsIdempotent(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 2})
	c.Close()
	c.Close()
	c.Close() // 三次调用均不得 panic
	require.True(t, c.closed.Load(), "closed flag must be true after Close")
}

func TestGetHitZeroAllocs(t *testing.T) {
	t.Run("K=string", func(t *testing.T) {
		c := New[string, string](Options[string, string]{Shards: 4})
		defer c.Close()
		c.Set("hello", "world")
		var v string
		var ok bool
		// 零分配闭包内禁止 testify（会堆分配、破坏零分配断言）：闭包只捕获
		// 返回值，断言全部移到 AllocsPerRun 之后
		allocs := testing.AllocsPerRun(1000, func() {
			v, ok = c.Get("hello")
		})
		require.True(t, ok, "Get must hit")
		require.Equal(t, "world", v, "Get value")
		require.Zero(t, allocs, "Get hit path (K=string) must be 0 allocs/op (NFR-6)")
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
		require.True(t, ok, "Get must hit")
		require.Equal(t, 43, v, "Get value")
		require.Zero(t, allocs, "Get hit path (K=int) must be 0 allocs/op (NFR-6)")
	})
}

func TestKeyStringFourPaths(t *testing.T) {
	type point struct {
		A int
		B string
	}
	assert.Equal(t, "abc", keyString("abc"), "string path")
	assert.Equal(t, "42", keyString(42), "int path")
	assert.Equal(t, "-42", keyString(-42), "int path")
	assert.Equal(t, "-9000000000", keyString(int64(-9000000000)), "int64 path")
	assert.Equal(t, "18446744073709551615", keyString(uint64(18446744073709551615)), "uint64 path")
	assert.Equal(t, "{1 x}", keyString(point{1, "x"}), "struct fallback")
	assert.Equal(t, "true", keyString(true), "bool fallback")
}

func TestHashFnSelectionIsFrozenPerKeyType(t *testing.T) {
	t.Run("K=string uses xxhash.Sum64String", func(t *testing.T) {
		c := New[string, int](Options[string, int]{Shards: 2})
		defer c.Close()
		require.Equal(t, xxhash.Sum64String("abc"), c.hashFn("abc"),
			"hashFn must be xxhash.Sum64String")
	})
	t.Run("K=int uses 8-byte little endian xxhash.Sum64", func(t *testing.T) {
		c := New[int, int](Options[int, int]{Shards: 2})
		defer c.Close()
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], uint64(42))
		require.Equal(t, xxhash.Sum64(b[:]), c.hashFn(42), "hashFn")
		require.NotEqual(t, c.hashFn(42), c.hashFn(43),
			"distinct int keys must not share a hash in this test")
	})
	t.Run("K=int64 uses 8-byte little endian xxhash.Sum64", func(t *testing.T) {
		c := New[int64, int](Options[int64, int]{Shards: 2})
		defer c.Close()
		var v int64 = -7 // 变量转换（常量 uint64(int64(-7)) 编译期溢出）
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], uint64(v))
		require.Equal(t, xxhash.Sum64(b[:]), c.hashFn(-7), "hashFn")
	})
	t.Run("K=uint64 uses 8-byte little endian xxhash.Sum64", func(t *testing.T) {
		c := New[uint64, int](Options[uint64, int]{Shards: 2})
		defer c.Close()
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], 99)
		require.Equal(t, xxhash.Sum64(b[:]), c.hashFn(99), "hashFn")
	})
	t.Run("other K falls back to keyString", func(t *testing.T) {
		type point struct{ A int }
		c := New[point, int](Options[point, int]{Shards: 2})
		defer c.Close()
		k := point{1}
		require.Equal(t, xxhash.Sum64String(keyString(k)), c.hashFn(k), "hashFn")
		// 经由兜底哈希器，读写往返仍必须正常工作
		c.Set(k, 5)
		v, ok := c.Get(k)
		require.True(t, ok, "Get after Set")
		require.Equal(t, 5, v, "Get after Set")
	})
}

func TestHashCollisionGetMissesAndSetOverwrites(t *testing.T) {
	c := New[string, string](Options[string, string]{
		Shards:   1,
		CostFunc: func(k, v string) int64 { return int64(len(v)) },
	})
	defer c.Close()

	// items 以完整的 64 位哈希为 map 键。在 target 的哈希处注入一个属于
	// 其他键的条目，以模拟碰撞。
	target := "target"
	h := c.hashFn(target)
	c.shards[0].items[h] = entry[string, string]{
		key: "other", value: "vvvvvv", idx: ^uint32(0), expireAt: 0, cost: 6,
	}
	c.shards[0].costSum = 6
	c.totalCost.Store(6)

	// Get 校验 e.key == key：碰撞槽位报告未命中
	v, ok := c.Get(target)
	require.False(t, ok, "collided Get must report a miss")
	require.Empty(t, v, `collided Get value must be ""`)

	// Set 覆盖碰撞槽位，并按增量修正成本核算
	c.Set(target, "abc") // 成本 3，delta = 3 - 6 = -3
	e := c.shards[0].items[h]
	require.Equal(t, target, e.key, "entry key after colliding Set")
	require.Equal(t, "abc", e.value, "entry value after colliding Set")
	require.Equal(t, int64(3), e.cost, "entry cost after colliding Set")
	require.Equal(t, int64(3), c.shards[0].costSum, "costSum")
	require.Equal(t, int64(3), c.totalCost.Load(), "totalCost")
	v, ok = c.Get(target)
	require.True(t, ok, "Get after overwrite")
	require.Equal(t, "abc", v, "Get after overwrite")

	// 对被顶替键执行 Delete 必须是空操作（键校验保护了它）
	c.Delete("other")
	_, ok = c.Get(target)
	require.True(t, ok, "Delete(other) must not remove target's entry")
}

func TestCostOf(t *testing.T) {
	t.Run("nil CostFunc defaults to 1", func(t *testing.T) {
		c := New[string, string](Options[string, string]{Shards: 1})
		defer c.Close()
		require.Equal(t, int64(1), c.costOf("k", "v"), "costOf")
	})
	t.Run("CostFunc result passes through", func(t *testing.T) {
		c := New[string, string](Options[string, string]{
			Shards:   1,
			CostFunc: func(k, v string) int64 { return int64(len(k) + len(v)) },
		})
		defer c.Close()
		require.Equal(t, int64(5), c.costOf("ab", "cde"), "costOf")
	})
	t.Run("panicking CostFunc falls back to 1 and logs Error", func(t *testing.T) {
		var lines []string
		c := New[string, string](Options[string, string]{
			Shards:   1,
			CostFunc: func(k, v string) int64 { panic("boom") },
			Logger:   newCapturingLogger(&lines),
		})
		defer c.Close()
		require.Equal(t, int64(1), c.costOf("k", "v"), "costOf must fall back to 1")
		joined := strings.Join(lines, "\n")
		require.Contains(t, joined, "CostFunc panic, fallback cost=1", "expected Error log")
		// panic 被 recover 之后，缓存必须保持可用
		c.Set("k", "v")
		_, ok := c.Get("k")
		require.True(t, ok, "Set/Get must work after CostFunc panic")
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
				// 争用共享键，以检验并发覆写的成本增量
				c.Set(i%17, i%17)
				if i%3 == 0 {
					c.Delete(k)
				}
				c.SetWithTTL(k, k+1, time.Second)
			}
		}(g)
	}
	wg.Wait()

	// 读取不变量前先停 janitor——否则后台抽样可能与下方无锁读取
	// 并发写入（costSum/totalCost），在慢机上产生非确定性竞态。
	// Close 幂等，defer 的重复 shutdown 无害。
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")

	var sum int64
	for _, s := range c.shards {
		sum += s.costSum
	}
	require.Equal(t, sum, c.totalCost.Load(), "sum(costSum) must equal totalCost")
}

// 惰性过期端到端：假时钟推进后首次 Get 触发删除——返回 (零值,false)、
// items 已删、slab 节点带死亡标记（segReleased+身份清零）、分片 costSum
// 与全局 totalCost 同步扣减。契约：removeAt 不维护 ttlIdx——陈旧下标
// 保留，待 janitor 抽样压实。
func TestCacheGetLazyExpiryEndToEnd(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1})
	defer c.Close()
	// 停掉后台 janitor，确保本测试的删除由 Get 惰性路径（而非抽样）触发；
	// 同时为覆写 c.now 建立 happens-before（防 -race 误报）
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now

	c.SetWithTTL("k", "v", time.Minute)
	s := c.shards[0]
	h := c.hashFn("k")
	idx := s.items[h].idx
	require.Equal(t, int64(1), c.totalCost.Load(), "totalCost after set")

	fc.Advance(2 * time.Minute)
	v, ok := c.Get("k")
	require.False(t, ok, "Get after expiry must miss")
	require.Empty(t, v, `Get after expiry value must be ""`)
	_, exists := s.items[h]
	require.False(t, exists, "expired entry must be deleted from items by the lazy path")
	n := s.lists.slab[idx]
	require.Equal(t, segReleased, n.segment,
		"expired node must carry the segReleased death mark")
	require.Zero(t, n.keyHash, "expired node identity must be cleared")
	require.Zero(t, s.costSum, "costSum")
	require.Zero(t, c.totalCost.Load(), "lazy expiry must decrement the global cost")
	require.Len(t, s.ttlIdx, 1, "removeAt must NOT maintain ttlIdx — CR-4")
	// 二次 Get：普通未命中，不得重复扣减
	_, ok = c.Get("k")
	require.False(t, ok, "second Get must miss")
	require.Zero(t, c.totalCost.Load(), "no double decrement after the second miss")
}

// 惰性时钟：无 TTL 条目的 Get 命中与未命中路径均不得读取时钟——now()
// 仅在 shard.get 命中且 expireAt!=0 的分支内被调用（修复前 Cache.Get
// 在进 shard 前无条件求值 c.now()，无 TTL 缓存中约 53ns/Get 的
// unixNano 读了就扔）。时间仍一律经 c.now 注入点：本测试注入计数
// 时钟即钉住该契约。
func TestGetWithoutTTLSkipsClockRead(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1})
	defer c.Close()
	// 停 janitor：排除后台 tick 对计数时钟的干扰，并为覆写 c.now 建立
	// happens-before（防 -race 误报，与既有假时钟测试同一纪律）
	require.True(t, c.janitor.shutdown(time.Second),
		"janitor shutdown must succeed before white-box clock injection")
	var calls atomic.Int64
	var nowV atomic.Int64
	nowV.Store(1_700_000_000_000_000_000)
	c.now = func() int64 {
		calls.Add(1)
		return nowV.Load()
	}

	c.Set("plain", "v") // DefaultTTL=0 → SetWithTTL 不读时钟（既有行为基线）
	require.Zero(t, calls.Load(), "clock calls after no-TTL Set must be 0")

	const n = 100
	for range n {
		v, ok := c.Get("plain")
		require.True(t, ok, "Get hit")
		require.Equal(t, "v", v, "Get hit value")
		_, absentOK := c.Get("absent")
		require.False(t, absentOK, "Get on absent key must miss")
	}
	require.Zero(t, calls.Load(),
		"clock calls after %d no-TTL Get hits + %d misses must be 0 (lazy clock)", n, n)
}

// 惰性时钟：带 TTL 条目的 Get 恰好读取时钟一次且过期判定正确——
// 未过期返回值、已过期走惰性删除；条目被删后的普通未命中不再读取
// 时钟（miss 路径零时钟调用）。删除语义与
// TestCacheGetLazyExpiryEndToEnd 一致，本测试补充调用次数断言。
func TestGetWithTTLReadsClockExactlyOnce(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second),
		"janitor shutdown must succeed before white-box clock injection")
	var calls atomic.Int64
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = func() int64 {
		calls.Add(1)
		return fc.Now()
	}

	c.SetWithTTL("k", "v", time.Minute) // Set 读时钟一次（expireAt 计算，不变）
	calls.Store(0)

	// 未过期命中：恰 1 次时钟调用，返回存储值
	v, ok := c.Get("k")
	require.True(t, ok, "Get before expiry")
	require.Equal(t, "v", v, "Get before expiry value")
	require.Equal(t, int64(1), calls.Load(), "clock calls for live TTL hit must be exactly 1")

	// 已过期命中：恰 1 次时钟调用，惰性删除并报告未命中
	fc.Advance(2 * time.Minute)
	calls.Store(0)
	v, ok = c.Get("k")
	require.False(t, ok, "Get after expiry must miss")
	require.Empty(t, v, `Get after expiry value must be ""`)
	require.Equal(t, int64(1), calls.Load(), "clock calls for expired TTL hit must be exactly 1")
	_, exists := c.shards[0].items[c.hashFn("k")]
	require.False(t, exists, "expired entry must be deleted from items by the lazy path")

	// 删除后的普通未命中：0 次时钟调用（miss 路径不读时钟）
	calls.Store(0)
	_, ok = c.Get("k")
	require.False(t, ok, "second Get must miss")
	require.Zero(t, calls.Load(), "clock calls for post-deletion miss must be 0")
}

// 端到端接线：Set 新 key → 节点入 window 头且 entry.idx 有效；带 TTL 覆写
// → 节点复用（idx 不变）+ 重插 window 头 + ttlIdx 追加。
func TestCacheSetWiresWindowInsertAndOverwrite(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	s := c.shards[0]

	c.Set("k", "v1")
	h := c.hashFn("k")
	e := s.items[h]
	require.NotEqual(t, nilIdx, e.idx, "entry.idx must be a valid slab index after T5 wiring")
	require.Less(t, e.idx, uint32(len(s.lists.slab)), "entry.idx must be within the slab")
	n := s.lists.slab[e.idx]
	require.Equal(t, h, n.keyHash, "slab node keyHash")
	require.Equal(t, segWindow, n.segment, "slab node must sit in the window segment")
	require.Equal(t, e.idx, s.lists.winHead, "winHead must be the new entry's idx")

	idx1 := e.idx
	c.SetWithTTL("k", "v2", time.Hour) // 覆写 + TTL
	e = s.items[h]
	require.Equal(t, idx1, e.idx, "overwrite must reuse the node idx")
	require.Equal(t, idx1, s.lists.winHead, "winHead must be re-inserted after overwrite")
	require.Equal(t, []uint32{idx1}, s.ttlIdx, "overwrite with TTL must append to ttlIdx")
	v, ok := c.Get("k")
	require.True(t, ok, "Get after overwrite")
	require.Equal(t, "v2", v, "Get after overwrite value")
}

// window 超容触发 maintain 准入（estimate = 全局 sketch 频率，非 LRU 回退模式）。
// main（probation+protected）未满时候选直接准入不比较；main 满后才做
// candidate vs victim 频率 1v1——全新 sketch 且 set 不记频率（仅 get 记）→
// 平局（0:0）按冻结语义拒绝候选：被淘汰 key 从 items 消失、节点释放、
// 全局 totalCost 实时扣减（无过渡偏差）。MaxCost=100 → winCap=1、
// probCap=20、protCap=80（main 满=100）。
//
// 本测试显式置 s.budget=0 隔离预算执法，聚焦观察 maintain 的 1v1 准入语义——
// 否则预算会先逐出 probTail 改变 main 满度，使平局拒绝分支不再命中。
// 预算执法本身由 shard_test.go 的 TestBudget* 专项覆盖，与本测试正交。
func TestCacheWindowOverflowEvictsViaMaintain(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 1, MaxCost: 100})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	s := c.shards[0]
	s.budget = 0 // 隔离预算执法，仅观察 maintain 准入（见上方说明）

	// 填充 99 键：main=98（fill-0..fill-97）、window=[fill-98]
	for i := range 99 {
		c.Set(fmt.Sprintf("fill-%d", i), "v")
	}
	c.Set("k1", "v1") // 候选 fill-98：main 未满（98<100）→ 直接准入；window=[k1]
	c.Set("k2", "v2") // 候选 k1：main 未满（99<100）→ 直接准入；main=100 满；window=[k2]
	c.Set("k3", "v3") // 候选 k2 vs victim fill-0：main 满 → 1v1 平局 → 拒绝候选 k2

	h1, h2, h3 := c.hashFn("k1"), c.hashFn("k2"), c.hashFn("k3")
	hf0 := c.hashFn("fill-0")
	require.NotContains(t, s.items, h2,
		"k2 must be emitted (frequency tie rejects the candidate) and deleted from items")
	v, ok := c.Get("k2")
	require.False(t, ok, "Get(k2) must miss")
	require.Empty(t, v, `Get(k2) value must be ""`)
	require.Contains(t, s.items, h1, "k1 must survive (main-not-full direct admission into probation)")
	require.Contains(t, s.items, h3, "k3 must survive in window")
	require.Contains(t, s.items, hf0,
		"fill-0 (the 1v1 victim) must survive: tie rejects the candidate, not the victim")
	require.Equal(t, segProbation, s.lists.slab[s.items[h1].idx].segment, "k1 segment")
	require.Equal(t, segWindow, s.lists.slab[s.items[h3].idx].segment, "k3 segment")
	// 99 fill + k1/k2/k3 = 102 键，emit k2（cost 1）→ 101
	require.Equal(t, int64(101), c.totalCost.Load(), "emit decrements in real time")
	require.Equal(t, int64(101), s.costSum, "costSum")
	// main 满度守恒：probLen+protLen == probCap+protCap
	mainLen, mainCap := s.lists.probLen+s.lists.protLen, s.lists.probCap+s.lists.protCap
	require.Equal(t, mainCap, mainLen, "main members must equal the full capacity")
}

// 端到端装配：New 必须创建全局 sketch、启动 janitor，并把 owner 回指针
// 与共享 sketch 注入每个 shard。
func TestNewWiresSketchJanitorAndShardOwners(t *testing.T) {
	c := New[string, int](Options[string, int]{Shards: 4})
	defer c.Close()
	require.NotNil(t, c.sketch, "New must create the global frequency sketch")
	require.NotNil(t, c.janitor, "New must start the janitor")
	for i, s := range c.shards {
		require.Same(t, c, s.owner, "shard %d: owner must point back to the cache", i)
		require.Same(t, c.sketch, s.sk, "shard %d: sk must be the shared global sketch", i)
	}
}

// Close 端到端：Close 停止 janitor goroutine（NumGoroutine 回落到 New 之前
// 基线）；重复 Close 安全（CAS 门 + shutdown 幂等）。
func TestCloseStopsJanitorAndReleasesGoroutine(t *testing.T) {
	base := runtime.NumGoroutine()
	c := New[string, string](Options[string, string]{Shards: 2})
	c.Close()
	c.Close() // 重复 Close 不得 panic / 不得二次停摆
	require.True(t, c.closed.Load(), "closed flag must be true after Close")
	// shutdown 返回时 doneCh 已关闭；调度器回收 goroutine 可能滞后微秒级
	// → 轮询回落（janitor 退出用 NumGoroutine 回落断言）
	require.True(t, waitFor(func() bool { return runtime.NumGoroutine() <= base }, 2*time.Second),
		"NumGoroutine = %d after Close, want <= baseline %d (janitor must exit)",
		runtime.NumGoroutine(), base)
}

// ---------- OnRemoved 合约测试：经 Cache 公开 API 端到端 ----------

// removalLog 是并发安全的 OnRemoved 事件记录器：回调在 consumer goroutine
// 执行、断言在测试 goroutine 读取，必须加锁（newCapturingLogger 非并发
// 安全不可用于异步场景）。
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

// 合约 1：OnRemoved 异步不阻塞。回调 sleep 200ms，Delete 必须 <10ms 返回
// （入队非阻塞，绝不等待回调）；事件仍须异步送达。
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
	require.Less(t, elapsed, 10*time.Millisecond,
		"Delete must return quickly (notification enqueue must be non-blocking)")
	select {
	case <-delivered:
	case <-time.After(3 * time.Second):
		require.Fail(t, "Deleted event was never delivered to OnRemoved")
	}
	c.Close()
}

// 合约 2：OnRemoved best-effort。consumer 被 gate 卡住后灌入 >1024 个覆写
// 事件 → 队列满即丢弃，Stats().DroppedNotifications > 0。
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
		require.Fail(t, "OnRemoved was never invoked for the first event (notifier must be delivering)")
	}

	const overflow = 100
	for i := 2; i <= notifyQueueCap+overflow; i++ {
		c.Set("k", i) // 覆写 → Replaced；队列满后开始丢弃
	}
	require.Positive(t, c.Stats().DroppedNotifications,
		"want > 0 after flooding %d events into a %d-cap queue", notifyQueueCap+overflow-1, notifyQueueCap)
}

// 合约 3+4：panic recover + 连续熔断。12 个 panic 触发键的 Deleted 事件——
// 连续 10 次 panic 触发熔断（熔断日志恰 1 次、每次 panic 日志恰 1 条）；
// 第 13 个正常 key 不再回调；进程存活、既有缓存读路径可用、新实例完全
// 正常（熔断只禁用回调，不禁用 Cache）。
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

	require.Equal(t, int64(notifyPanicBreaker), calls.Load(),
		"breaker must stop calls after %d consecutive panics", notifyPanicBreaker)
	require.Zero(t, okCalls.Load(),
		"ok-key callback calls must be 0 (post-breaker events must be discarded silently)")
	require.Equal(t, 1, rec.count(removedDisabledMsg), "breaker logs must appear exactly once")
	require.Equal(t, notifyPanicBreaker, rec.count(removedPanicMsg), "panic logs (one per panic)")
	// 进程存活 + 已关闭缓存读路径可用 + 新实例完全正常
	_, ok := c.Get("boom-0")
	require.False(t, ok, "closed cache Get must still work and report miss for deleted keys")
	c2 := New[string, string](Options[string, string]{Shards: 1})
	defer c2.Close()
	c2.Set("alive", "yes")
	v2, ok2 := c2.Get("alive")
	require.True(t, ok2, "a fresh cache must be fully functional after the breaker tripped in another instance")
	require.Equal(t, "yes", v2, "a fresh cache must be fully functional")
}

// 合约 5：OnRemoved 不持锁。回调内 c.Get 同分片键（Shards=1 恒同分片）
// 不得死锁——回调在 consumer goroutine 执行时，产生事件的 Delete 早已
// 释放分片锁；3s 超时护栏钉住。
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
		require.Equal(t, "rv", v, "callback read")
	case <-time.After(3 * time.Second):
		require.Fail(t, "OnRemoved callback deadlocked reading the same shard (shard lock must be released before delivery)")
	}
}

// 合约 6：OnLoadError 同步锁外。Loader 失败时 OnLoadError 在调用方收到
// err 之前同步触发（调用方 goroutine、不持任何分片锁），err 原样传播
// 不包装；LoadErrors 按收到 error 的调用方计数。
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
			assert.ErrorIs(t, err, errSource, "OnLoadError must receive the unwrapped source error")
		},
	})
	defer c.Close()
	ctx := context.Background()

	_, err := c.GetOrLoad(ctx, "bad-1")
	require.ErrorIs(t, err, errSource, "GetOrLoad(bad-1)")
	// 同步契约：GetOrLoad 返回前 OnLoadError 必须已执行完毕
	require.Equal(t, []string{"bad-1"}, gotKeys,
		"OnLoadError keys right after GetOrLoad returned (must be synchronous)")
	_, err = c.GetOrLoad(ctx, "bad-2")
	require.ErrorIs(t, err, errSource, "GetOrLoad(bad-2)")
	v, err := c.GetOrLoad(ctx, "good")
	require.NoError(t, err, "GetOrLoad(good)")
	require.Equal(t, "loaded-good", v, "GetOrLoad(good) value")

	s := c.Stats()
	require.Equal(t, int64(2), s.LoadErrors, "LoadErrors")
	require.Equal(t, int64(1), s.LoadSuccesses, "LoadSuccesses")
	require.Equal(t, []string{"bad-1", "bad-2"}, gotKeys, "OnLoadError keys")
	gv, ok := c.Get("good")
	require.True(t, ok, "Get after successful load")
	require.Equal(t, "loaded-good", gv, "Get after successful load")
}

// 合约 7：CostFunc fallback。CostFunc panic → recover、条目以 cost=1 存储、
// Error 日志恰 1 条、CostFuncPanics 计数；后续正常写入不再增计。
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
	require.Equal(t, int64(1), c.shards[0].items[h].cost, "entry cost must fall back to 1")
	require.Equal(t, int64(1), c.Stats().CostFuncPanics, "CostFuncPanics")
	require.Equal(t, 1, rec.count("CostFunc panic, fallback cost=1"), "Error logs must appear exactly once")

	c.Set("ok", "abc") // 正常路径：成本 3，不再触发 panic 计数
	require.Equal(t, int64(1), c.Stats().CostFuncPanics, "CostFuncPanics after a normal Set must still be 1")
	require.Equal(t, int64(4), c.totalCost.Load(), "totalCost (1 fallback + 3 normal)")
}

// 合约 8：nil 回调零开销。OnRemoved=nil 时 New 不装配 notifier——goroutine
// 差恰为 1（仅 janitor）；OnRemoved!=nil 时装配 notifier 并恰多 1 个
// consumer；两侧 Close 后均回落基线（零泄漏）。
func TestNilOnRemovedSpawnsOnlyJanitorGoroutine(t *testing.T) {
	// base 于静默点捕获：== base+N 为绝对计数断言，前一测试 defer Close 后的
	// 垂死残留（同步返回先于计数摘除）会使其永不可达——同款竞态，手法与
	// 依据见 goroutineBaseline（hooks_test.go）
	base := goroutineBaseline(t)

	c := New[string, string](Options[string, string]{Shards: 2})
	require.Nil(t, c.notifier,
		"notifier must NOT be assembled when OnRemoved is nil (zero queue, zero goroutine)")
	require.True(t, waitFor(func() bool { return runtime.NumGoroutine() == base+1 }, 2*time.Second),
		"NumGoroutine = %d, want base+1 = %d (only the janitor)", runtime.NumGoroutine(), base+1)
	c.Close()
	require.True(t, waitFor(func() bool { return runtime.NumGoroutine() <= base }, 2*time.Second),
		"NumGoroutine = %d after Close, want <= base %d", runtime.NumGoroutine(), base)

	c2 := New[string, string](Options[string, string]{
		Shards:    2,
		OnRemoved: func(string, string, RemovalCause) {},
	})
	require.NotNil(t, c2.notifier, "New must assemble the notifier when OnRemoved is non-nil")
	require.True(t, waitFor(func() bool { return runtime.NumGoroutine() == base+2 }, 2*time.Second),
		"NumGoroutine = %d, want base+2 = %d (janitor + consumer)", runtime.NumGoroutine(), base+2)
	c2.Close()
	require.True(t, waitFor(func() bool { return runtime.NumGoroutine() <= base }, 2*time.Second),
		"NumGoroutine = %d after Close, want <= base %d (consumer must exit, no leak)",
		runtime.NumGoroutine(), base)
}

// Stats 混合脚本：一轮 Get/Set/覆写/惰性过期/janitor 过期/回源成败/
// CostFunc panic/Delete 混合脚本后，Stats() 7 字段逐项等值断言；4 条
// 通知事件经 Close drain 后序列完全一致（FIFO）；两层成本记账守恒。
// Evictions 为对称口径：所有 cause 的被逐条目总数——惰性过期与 janitor
// 过期两条路径均计数。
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
	// 过期路径经 c.sampleExpired() 白盒手动驱动（ttl_test.go 同一纪律）
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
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
	c.sampleExpired()                     // janitor 过期：evictions=2 + Expired(t2, v)
	_, err := c.GetOrLoad(ctx, "load-ok") // 内部 Get misses=4；loadOK=1
	require.NoError(t, err, "GetOrLoad(load-ok)")
	_, err = c.GetOrLoad(ctx, "load-bad") // 内部 Get misses=5；loadErr=1
	require.ErrorIs(t, err, errSource, "GetOrLoad(load-bad)")
	c.Set("pk", "v") // CostFunc panic → cost=1 + costPanics=1
	c.Delete("a")    // → Deleted(a, v2)

	c.Close() // drain：全部 4 条通知送达后返回

	want := Stats{
		Hits:      1,
		Misses:    5,
		Evictions: 2, // 对称口径：惰性过期(t1)+janitor 过期(t2) 均计入
		// 分因计数：t1 惰性过期 + t2 janitor 过期 → Expired=2；
		// Delete("a") → Deleted=1；Set("a","v2") 覆写 → Replaced=1；
		// 无预算/容量逐出 → Evicted=0。恒等式 Evictions(2) == Evicted(0) + Expired(2) 成立。
		Evicted:              0,
		Expired:              2,
		Deleted:              1,
		Replaced:             1,
		DroppedNotifications: 0,
		LoadSuccesses:        1,
		LoadErrors:           1,
		CostFuncPanics:       1,
		// janitor 过期步（Shards:1，池=[t1 陈旧槽,t2 过期槽]）p=1 →
		// staleEMA=0+0.05×1=0.05（均值=值）；无 live 样本 → AvgTTL 保持 0
		StaleRatio: 0.05,
	}
	require.Equal(t, want, c.Stats(), "Stats() after the mixed script")
	wantEvents := []removalEvent[string, string]{
		{key: "a", value: "v1", cause: RemovalCauseReplaced},
		{key: "t1", value: "v", cause: RemovalCauseExpired},
		{key: "t2", value: "v", cause: RemovalCauseExpired},
		{key: "a", value: "v2", cause: RemovalCauseDeleted},
	}
	gotEvents := rlog.snapshot()
	require.Equal(t, wantEvents, gotEvents, "delivery order must follow removal order")
	require.Equal(t, int64(1), loadErrCalls.Load(), "OnLoadError calls")
	require.Equal(t, 1, rec.count("CostFunc panic, fallback cost=1"), "CostFunc panic logs exactly once")
	// 终态存量：load-ok(1) + pk(1) = 2；两层成本记账一致
	require.Equal(t, int64(2), c.totalCost.Load(), "totalCost")
	require.Equal(t, int64(2), shardCostSum(c), "shard costSum (conservation with totalCost)")
}

// Close 语义：预灌 100 个事件且首条回调被 gate 卡住 → Close 必须 drain 至
// 全部送达（自证非空转：gate 50ms 后才放行，Close 提前返回会落空耗时下界
// 断言）→ janitor+consumer 双退出（NumGoroutine 回基线）→ 重复 Close 安全
// → Close 后 Get/Set 数据面可用但通知不再投递（已关闭约定，测试固化实际行为）。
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
	// consumer 已持有第 1 条并阻塞在 gate；其余 99 条滞留队列
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		require.Fail(t, "OnRemoved was never invoked for the first event (notifier must be delivering)")
	}

	go func() {
		time.Sleep(50 * time.Millisecond)
		close(gate)
	}()
	begin := time.Now()
	c.Close()
	elapsed := time.Since(begin)

	require.GreaterOrEqual(t, elapsed, 40*time.Millisecond,
		"returning before the gate opens proves Close never waited for the drain")
	require.Equal(t, int64(events), received.Load(), "drain must deliver every queued event")
	require.True(t, waitFor(func() bool { return runtime.NumGoroutine() <= base }, 2*time.Second),
		"NumGoroutine = %d after Close, want <= base %d (janitor + consumer must exit)",
		runtime.NumGoroutine(), base)
	c.Close() // 重复 Close：不得 panic、不得二次 drain 悬挂
	v, ok := c.Get(1)
	require.True(t, ok, "read path stays functional after Close")
	require.Equal(t, events, v, "Get after Close value")
	c.Set(1, 999) // 数据面仍可写，但通知不再投递（notifyRemoval 的 closed 前置判定）
	c.Delete(1)
	require.Equal(t, int64(events), received.Load(), "no delivery after Close")
	v, ok = c.Get(1)
	require.False(t, ok, "Get after post-Close Delete must miss")
	require.Zero(t, v, "Get after post-Close Delete value")
}

// 并发 Close + Set/Delete/惰性过期重锤（-race 门禁）：notifyRemoval 的
// closed 前置判定与 Close 路径 drainStop 的 close(queue) 之间存在真实
// 竞态窗口——向已关闭队列发送会 panic（notify 无内置 recover），必须由
// notifyRemoval 的 recover 吸收。若 recover 缺失，本测试将直接崩溃
// 整个测试进程（panic 逃逸到 goroutine 顶层）。
func TestConcurrentCloseWithSetDeleteNoPanic(t *testing.T) {
	for round := range 10 {
		var received atomic.Int64
		c := New[int, int](Options[int, int]{
			Shards:    2,
			OnRemoved: func(int, int, RemovalCause) { received.Add(1) },
		})
		// 前奏：先确认 notifier 已装配且 consumer 在投递，再进入竞态阶段
		c.Set(0, 0)
		c.Set(0, 1) // → Replaced 事件
		require.True(t, waitFor(func() bool { return received.Load() >= 1 }, 2*time.Second),
			"round %d: notifier never delivered the warm-up event", round)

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

// GOMEMLIMIT 压力回收的通知/计数接线（内存压力逐出属 Evicted 语义）：
// maintenance 驱动 memPressureEvict 回收 20 条 → 20 条 Evicted 通知送达
// + Stats().Evictions == 20。复用 loader_test.go 的 memStub/fillKeys
// （同包测试符号，只读复用）。
func TestMemLimitPressureEvictNotifiesEvicted(t *testing.T) {
	stub := &memStub{limit: 100, heap: 95} // 0.95 >= 0.9 触发
	rlog := &removalLog[string, string]{}
	c := New[string, string](Options[string, string]{
		Shards:        1,
		MaxCost:       100,
		MemLimitAware: true,
		OnRemoved:     rlog.record,
	})
	t.Cleanup(c.Close)
	// 先停 janitor 再替换读数 seam（memStub.install 契约：替换窗口内
	// 不得存在会调用 memPressureEvict 的后台 goroutine）
	require.True(t, c.janitor.shutdown(time.Second),
		"janitor shutdown must succeed before stubbing memory readings")
	stub.install(t)
	fillKeys(c, 100)

	c.maintenance() // memPressureEvict：回收至 0.8×分片预算 = 80

	require.Equal(t, int64(80), c.shards[0].costSum, "costSum (0.8 x shard budget 100)")
	require.True(t, waitFor(func() bool { return rlog.len() == 20 }, 2*time.Second),
		"notifications = %d, want 20 Evicted events", rlog.len())
	for i, e := range rlog.snapshot() {
		require.Equal(t, RemovalCauseEvicted, e.cause, "event[%d] cause must be evicted", i)
	}
	require.Equal(t, int64(20), c.Stats().Evictions, "pressure reclamation counts as eviction")
}

// ===================== 容量接线集群修复 =====================

// TestNewShardCapacityAdmissionOneVOne 钉住多分片（Shards=4）+ MaxCost>0 时
// 的生产接线行为：每分片淘汰容量 = deriveCapacity(budget)
// （budget = ceil(9/4) = 3 → [1,3] 下限带段容量 1/1/1），main 段可以在
// 生产 New 装配下真正填满 → maintain 的 W-TinyLFU 1v1 频率准入分支可达：
// 高频候选（sketch 预热）战胜 victim 存活进入 probation，低频候选（平局）
// 被拒绝淘汰。旧接线（每分片传全量 deriveCapacity(maxCost)=9 → 1/1/7，
// main 满阈值 8）下 6 键场景填不满 main，1v1 分支不可达——本测试即其
// 回归反证。
func TestNewShardCapacityAdmissionOneVOne(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 4, MaxCost: 9})
	defer c.Close()
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now

	// 生产装配断言：budget=3（未被隔离）；每分片段容量 = deriveCapacity(3)
	// 经 [1,3] 下限带 → win/prob/prot = 1/1/1（main 满阈值 2）
	s := c.shards[0]
	require.Equal(t, int64(3), s.budget, "shard budget (production assembly, no isolation)")
	require.Equal(t, [3]uint32{1, 1, 1}, [3]uint32{s.lists.winCap, s.lists.probCap, s.lists.protCap},
		"shard caps (deriveCapacity(budget=3) with segment floor 1)")

	// 收集 6 个哈希落入 shard 0 的键（生产路由 h & shardMask）
	keys := make([]string, 0, 6)
	for i := 0; len(keys) < 6; i++ {
		k := fmt.Sprintf("k%d", i)
		if c.hashFn(k)&c.shardMask == 0 {
			keys = append(keys, k)
		}
	}
	kA, kB, kC, kD, kE, kF := keys[0], keys[1], keys[2], keys[3], keys[4], keys[5]
	hA, hB, hC, hD, hE, hF := c.hashFn(kA), c.hashFn(kB), c.hashFn(kC), c.hashFn(kD), c.hashFn(kE), c.hashFn(kF)

	// 填充：A、B 相继经 window 溢出直接准入（main 未满），main 满（2/2）
	c.Set(kA, "v")
	c.Set(kB, "v")
	c.Set(kC, "v") // window=[C]；C 尚未成为候选
	mainLen := s.lists.probLen + s.lists.protLen
	mainCap := s.lists.probCap + s.lists.protCap
	require.Equal(t, mainCap, mainLen,
		"main must be full after three sets (per-shard capacity must be fillable)")

	// 预热 D 的全局 sketch 频率（白盒直写；首见仅置 doorkeeper 位，须多次）。
	// A/B/C 的频率仍在 per-shard bpw 缓冲（<64 未刷）→ sketch 侧恒 0
	for range 5 {
		c.sketch.increment(hD)
	}
	require.Positive(t, c.sketch.estimate(hD), "precondition: preheated candidate must have estimate > 0")
	require.Zero(t, c.sketch.estimate(hA),
		"precondition: fill keys must have estimate 0 (records still buffered in bpw)")

	c.Set(kD, "v") // 候选 C vs victim A：0:0 平局 → 拒绝 C
	require.NotContains(t, s.items, hC, "low-freq candidate C must be rejected on tie (1v1 admission branch reached)")
	require.Equal(t, int64(1), c.Stats().Evictions, "candidate C rejected")

	c.Set(kE, "v") // 候选 D（高频）vs victim A（0）→ D 准入、A 被逐
	e, exists := s.items[hD]
	require.True(t, exists, "high-freq candidate D must win the 1v1 admission and survive")
	require.Equal(t, segProbation, s.lists.slab[e.idx].segment, "admitted candidate D segment")
	require.NotContains(t, s.items, hA, "victim A must be emitted when the high-freq candidate is admitted")
	require.Equal(t, int64(2), c.Stats().Evictions, "C rejected + A emitted")

	c.Set(kF, "v") // 候选 E（0）vs victim B（0）→ 平局拒绝 E
	require.NotContains(t, s.items, hE, "low-freq candidate E must be rejected on tie")
	eF, okF := s.items[hF]
	require.True(t, okF, "newest key F must stay in window")
	require.Equal(t, segWindow, s.lists.slab[eF.idx].segment, "newest key F must stay in window")
	require.Contains(t, s.items, hD, "high-freq D must stay protected in probation")
	require.Contains(t, s.items, hB, "victim-side B must survive: tie rejects the candidate, not the victim")
	require.Equal(t, int64(3), c.Stats().Evictions, "C, A, E")
	// 预算执法未介入（costSum 峰值 4 在同一 set 内被 maintain 收敛回 3，
	// enforceBudget 零触发）：淘汰全部来自 maintain 1v1
	require.Equal(t, int64(3), s.costSum,
		"budget enforcement must stay inert; maintain 1v1 does all the work")
	require.Equal(t, s.costSum, c.totalCost.Load(), "totalCost must equal costSum")
	checkEvictInvariants(t, s.lists)
}

// ===================== 预算形态频率准入 =====================
//
// 预算形态（MaxCost>0）下 maintain 的容量 1v1 频率准入结构性不可达——
// 1v1 需 mainLen>=mainCap 且 winLen>winCap 同时成立（total >= mainCap+winCap+1
// ≈ 1.01C+1 > budget），而 enforceBudget 每次 set 后钳制 total<=budget。
// 裁决：enforceBudget 淘汰时做频率比较（candidate=window 尾、victim=
// probation 尾（空则 protected 尾），estimate 严格高者存活，平局拒绝
// candidate——与 maintain 1v1 平局语义一致），与 Caffeine 语义对齐，
// 全 cost 分布下准入生效。以下三测试均为生产 New 接线（Shards>=2 +
// MaxCost>0），修复前 RED：旧位置序（probTail→protTail→winTail）会
// 冤杀高频 victim。

// collectShardKeys 收集 n 个经生产路由（h & shardMask == 0）落入 shard 0 的键。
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
// target 远低于饱和值 15，循环必然终止）。
func preheatEstimate(c *Cache[string, string], h uint64, target uint8) {
	for c.sketch.estimate(h) < target {
		c.sketch.increment(h)
	}
}

// newBudgetAdmissionCache 构造测试的标准生产形态：Shards=2 + MaxCost=2000 →
// 每分片 budget=1000、evictCap=deriveCapacity(1000) → win/prob/prot =
// 10/200/800（main 满阈值 1000）。janitor 已停（确定性纪律）；假时钟经
// c.now 注入（项目纪律：禁止真实时间驱动断言）。
func newBudgetAdmissionCache(t *testing.T, costFunc func(string, string) int64) (*Cache[string, string], *shard[string, string]) {
	t.Helper()
	c := New[string, string](Options[string, string]{Shards: 2, MaxCost: 2000, CostFunc: costFunc})
	t.Cleanup(c.Close)
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
	fc := newFakeClock(1_700_000_000_000_000_000)
	c.now = fc.Now
	s := c.shards[0]
	require.Equal(t, int64(1000), s.budget, "shard budget (ceil(2000/2), production assembly)")
	require.Equal(t, [3]uint32{10, 200, 800}, [3]uint32{s.lists.winCap, s.lists.probCap, s.lists.protCap},
		"shard caps (deriveCapacity(budget=1000))")
	return c, s
}

// TestBudgetAdmissionFrequencyComparison 钉住预算形态下频率比较的核心行为
// （cost=1 生产默认形态，修复前 RED）：填满至预算后，probation 尾的热
// victim（sketch 预热）必须在一次冷键插入触发的预算执法中存活；被逐的
// 必须是 window 尾的冷 candidate。构造的位置序与频率序结论相反：旧位置序
// （pickBudgetVictim → probTail）会冤杀热 victim——本测试即其回归反证。
//
// 场景推演（白盒确定性）：1000 键填充后 window=[fill990..fill999]（尾
// fill990）、probation 尾 = fill0；bpw 记录 1000 条仅前 960 条成批刷入
// sketch（单次观察只置 doorkeeper 位 → estimate 恒 0），fill0 经白盒预热
// estimate=5。Set 冷键 → maintain 将 winTail(fill990) 准入 probation 头
// （main=990<1000 未满，容量 1v1 不触发）→ enforceBudget：candidate=
// winTail=fill991（est 0，其记录仍在 bpw 缓冲）、victim=probTail=fill0
// （est 5）→ 0 > 5 假 → 逐 candidate。
func TestBudgetAdmissionFrequencyComparison(t *testing.T) {
	c, s := newBudgetAdmissionCache(t, nil)
	fill := collectShardKeys(c, 1001)
	for _, k := range fill[:1000] {
		c.Set(k, "v")
	}
	require.Equal(t, int64(1000), s.costSum, "setup: costSum (filled to budget)")
	require.Zero(t, c.Stats().Evictions, "setup: fill must not exceed budget")

	hot, candidate, cold := fill[0], fill[991], fill[1000]
	hHot, hCand, hCold := c.hashFn(hot), c.hashFn(candidate), c.hashFn(cold)
	preheatEstimate(c, hHot, 5)
	require.Positive(t, c.sketch.estimate(hHot), "precondition: est(hot) must be > 0")
	require.Zero(t, c.sketch.estimate(hCand), "precondition: est(candidate) must be 0")

	c.Set(cold, "v")

	require.Contains(t, s.items, hHot,
		"hot probation-tail victim must survive: frequency comparison spares it (positional order would have evicted it)")
	require.NotContains(t, s.items, hCand, "cold window-tail candidate must be evicted (estimate 0 <= victim 5)")
	require.Contains(t, s.items, hCold, "newly set key must survive (exactly one entry is evicted)")
	require.Contains(t, s.items, c.hashFn(fill[990]),
		"fill[990] must survive (maintain admits it into probation before the budget pass)")
	require.Equal(t, int64(1000), s.costSum, "costSum (one cost-1 entry evicted)")
	require.Equal(t, s.costSum, c.totalCost.Load(), "totalCost must equal costSum")
	require.Equal(t, int64(1), c.Stats().Evictions, "exactly one budget eviction")
	checkEvictInvariants(t, s.lists)
}

// TestBudgetAdmissionCostGreaterThanOne 钉住"全 cost 分布下准入生效"验收
// （修复前 RED）：CostFunc 恒 3、预算 binding（costSum 超预算 2）时，
// 预算执法仍走频率比较——热 victim 存活、冷 candidate（window 尾）被逐，
// 单次淘汰（cost 3）即收敛。旧位置序逐 probTail 热键 → RED。
func TestBudgetAdmissionCostGreaterThanOne(t *testing.T) {
	c, s := newBudgetAdmissionCache(t, func(string, string) int64 { return 3 })
	fill := collectShardKeys(c, 334)
	for _, k := range fill[:333] {
		c.Set(k, "v") // 333 × 3 = 999 ≤ 1000：填充期预算不介入
	}
	require.Equal(t, int64(999), s.costSum, "setup: costSum")

	hot, candidate, cold := fill[0], fill[324], fill[333]
	hHot, hCand, hCold := c.hashFn(hot), c.hashFn(candidate), c.hashFn(cold)
	preheatEstimate(c, hHot, 5)
	require.Positive(t, c.sketch.estimate(hHot), "precondition: est(hot) must be > 0")
	require.Zero(t, c.sketch.estimate(hCand), "precondition: est(candidate) must be 0")

	c.Set(cold, "v") // costSum 999+3=1002 > 1000 → 预算执法恰逐一条 cost-3 条目

	require.Contains(t, s.items, hHot,
		"hot probation-tail victim must survive under cost>1 budget binding (ruling A: all cost distributions)")
	require.NotContains(t, s.items, hCand, "cold window-tail candidate must be evicted (cost>1 workload)")
	require.Contains(t, s.items, hCold, "newly set key must survive (one eviction of cost 3 converges 1002 -> 999)")
	require.Equal(t, int64(999), s.costSum, "costSum (1002 - one cost-3 eviction)")
	require.Equal(t, int64(1), c.Stats().Evictions, "evictions")
	checkEvictInvariants(t, s.lists)
}

// TestBudgetAdmissionTieRejectsCandidate 钉住预算形态平局语义（修复前 RED）：
// candidate 与 victim 的 estimate 相等（均预热至 5）→ 平局拒绝 candidate
// （window 尾冷位新键被逐）、victim 存活——与 maintain 容量 1v1 的平局拒绝
// 语义一致。若误用 >=（平局逐 victim）则热 victim 死亡，断言捕获；旧位置序
// 同样逐 probTail victim → RED。
func TestBudgetAdmissionTieRejectsCandidate(t *testing.T) {
	c, s := newBudgetAdmissionCache(t, nil)
	fill := collectShardKeys(c, 1001)
	for _, k := range fill[:1000] {
		c.Set(k, "v")
	}
	require.Equal(t, int64(1000), s.costSum, "setup: costSum")

	victim, candidate, cold := fill[0], fill[991], fill[1000]
	hVictim, hCand, hCold := c.hashFn(victim), c.hashFn(candidate), c.hashFn(cold)
	preheatEstimate(c, hVictim, 5)
	preheatEstimate(c, hCand, 5)
	e1, e2 := c.sketch.estimate(hVictim), c.sketch.estimate(hCand)
	require.NotZero(t, e1, "precondition: explicit tie needs estimate > 0")
	require.Equal(t, e1, e2, "precondition: est(victim) and est(candidate) must tie")

	c.Set(cold, "v")

	require.NotContains(t, s.items, hCand,
		"tie must reject the candidate (window tail), parity with maintain 1v1 tie semantics")
	require.Contains(t, s.items, hVictim, "tie must spare the victim (>= semantics would wrongly evict it)")
	require.Contains(t, s.items, hCold, "newly set key must survive (exactly one eviction)")
	require.Equal(t, int64(1000), s.costSum, "costSum")
	require.Equal(t, int64(1), c.Stats().Evictions, "evictions")
	checkEvictInvariants(t, s.lists)
}

// TestNewSmallMaxCostCapacitySemantics 钉住余量分配修复：恢复第 1 轮验收
// 强口径——写入 50 个 cost=1 键后 len(items) == min(写入数, budget 允许数)
// == min(50, MaxCost)，且无非预期 Evicted 风暴（evictions == 50 - 存活数）。
// 段容量语义：
//   - MaxCost ∈ [1,3]：容量余量不足，三段取下限 1/1/1（三段和 3 > 容量的
//     极小容量语义：结构上限高于预算，预算执法收敛到 MaxCost 条，如实断言）；
//   - MaxCost ∈ [4,99]：win=1 / prob=1 / prot=MaxCost-2（余量全归
//     protected，三段和 == 容量，容量余量不再丢失）；
//   - MaxCost >= 100：整除公式一字不变（1%/20%/80%）。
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
			require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed")
			fc := newFakeClock(1_700_000_000_000_000_000)
			c.now = fc.Now
			s := c.shards[0]
			require.Equal(t, tc.wantCaps, [3]uint32{s.lists.winCap, s.lists.probCap, s.lists.protCap},
				"segment caps (residual to protected in [4,99]; floor 1/1/1 in [1,3]; formula unchanged >= 100)")
			for i := range 50 {
				c.Set(fmt.Sprintf("k%02d", i), "v")
			}
			require.Len(t, s.items, tc.wantItems,
				"round-1 acceptance: items == min(writes, budget allowance)")
			require.Equal(t, int64(tc.wantItems), s.costSum, "two-level accounting consistent")
			require.Equal(t, s.costSum, c.totalCost.Load(), "two-level accounting consistent")
			// 淘汰次数 = 写入数 - 存活数：无超出容量语义的额外风暴
			require.Equal(t, int64(50-tc.wantItems), c.Stats().Evictions,
				"50 writes - %d survivors", tc.wantItems)
			checkEvictInvariants(t, s.lists)
		})
	}
}

// TestNewWiringIsomorphicWithSimulator 钉住生产装配与 H1 门禁模拟器的容量
// 口径同构（防"验证模型 != 生产模型"复发）：模拟器按
// perCap = totalCap/shards 构造 newEvictLists，生产 New 修复后按
// budget = ceil(maxCost/shards) 取 deriveCapacity(budget)；整除形态
// （100000/16 = 6250）下两者必须给出完全一致的段容量（win 62 / prob 1240 /
// prot 4960），且全分片槽位总和 == evictSlotTotal。
// MaxCost=0 形态：全局 defaultEvictCapacity(1<<20) 均分各分片。
func TestNewWiringIsomorphicWithSimulator(t *testing.T) {
	const totalCap = 100_000
	const shards = 16
	c := New[string, string](Options[string, string]{MaxCost: totalCap, Shards: shards})
	defer c.Close()

	sim := newEvictLists(totalCap / uint32(shards)) // 模拟器 perCap 口径
	require.Equal(t, [3]uint32{62, 1240, 4960}, [3]uint32{sim.winCap, sim.probCap, sim.protCap},
		"simulator caps")
	for i, s := range c.shards {
		require.Equal(t, [3]uint32{sim.winCap, sim.probCap, sim.protCap},
			[3]uint32{s.lists.winCap, s.lists.probCap, s.lists.protCap},
			"shard %d: production wiring must be isomorphic with the H1 simulator", i)
	}
	var slots uint64
	for _, s := range c.shards {
		slots += uint64(s.lists.winCap) + uint64(s.lists.probCap) + uint64(s.lists.protCap)
	}
	require.Equal(t, evictSlotTotal(shards, totalCap), slots,
		"production slot total must equal evictSlotTotal(%d, %d)", shards, totalCap)

	// MaxCost=0：每分片 = defaultEvictCapacity/shards（全局默认容量均分口径）
	z := New[string, string](Options[string, string]{Shards: 4})
	defer z.Close()
	def := newEvictLists(defaultEvictCapacity / 4)
	for i, s := range z.shards {
		require.Equal(t, [3]uint32{def.winCap, def.probCap, def.protCap},
			[3]uint32{s.lists.winCap, s.lists.probCap, s.lists.protCap},
			"MaxCost=0 shard %d caps (defaultEvictCapacity evenly split)", i)
	}
}

// ---------- 记账口径收敛（accountRemoval）回归 ----------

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
	require.True(t, c.janitor.shutdown(time.Second),
		"janitor shutdown must succeed before white-box accounting drives")
	return c, rl
}

// closeAndAssertAccounting 先 Close（drainStop 保证已入队通知全部送达、
// 计数确定化——异步通知的确定性观测），再核对记账三要素：全局 totalCost、
// Evictions 计数、通知事件多重集（key/cause → 次数，"恰一次"语义）。
// Evictions 经 Stats() 聚合读取（per-shard 求和，语义等价）。
func closeAndAssertAccounting(t *testing.T, c *Cache[string, string], rl *removalLog[string, string],
	wantTotal, wantEvictions int64, wantEvents map[string]int) {
	t.Helper()
	c.Close()
	require.Equal(t, wantTotal, c.totalCost.Load(), "totalCost")
	require.Equal(t, wantEvictions, c.Stats().Evictions, "evictions")
	got := make(map[string]int)
	for _, ev := range rl.snapshot() {
		got[ev.key+"/"+ev.cause.String()]++
	}
	require.Equal(t, wantEvents, got, "notification multiset (key/cause, exactly-once semantics)")
}

// 口径修复回归：get 惰性过期路径的通知/Evictions 计数必须以 removeAt
// 实际成功为条件。修复前行为（RED 基线）：notify+evictions 位于
// if-removed 块外——白盒构造 removeAt 失败（nilIdx 哨兵条目/已释放节点，
// 生产不可达、白盒可达）后被 Get 反复命中时每次都重复投递 Expired 通知
// 并重复计数，且条目永不移除。修复后：移除失败零通知、零计数、零扣减；
// Misses 仍按口径恒计（惰性过期按未命中处理，与移除成败无关）。
func TestLazyExpiryFailedRemovalSkipsNotifyAndCount(t *testing.T) {
	newGhost := func(t *testing.T, idx uint32) (*Cache[string, string], *removalLog[string, string], *shard[string, string], uint64) {
		t.Helper()
		c, rl := newAccountingCache(t, nil)
		s := c.shards[0]
		h := c.hashFn("ghost")
		// expireAt=1（绝对 UnixNano）：任何真实/假时钟读数都已过期
		s.items[h] = entry[string, string]{key: "ghost", value: "v", idx: idx, expireAt: 1, cost: 7}
		return c, rl, s, h
	}
	// countGhostExpired 统计 ghost 键的 Expired 通知数（consumer 异步送达，
	// 经 waitFor 轮询观测）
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
			v, ok := c.Get("ghost")
			require.False(t, ok, "Get #%d on expired ghost must miss", i)
			require.Empty(t, v, "Get #%d on expired ghost value", i)
		}
		require.Zero(t, c.Stats().Evictions, "failed removal must not count an eviction")
		require.Zero(t, c.totalCost.Load(), "failed removal must not decrement")
		require.Equal(t, int64(2), c.Stats().Misses,
			"lazy expiry counts as a miss regardless of removal outcome")
		require.False(t, waitFor(func() bool { return countGhostExpired(rl) > 0 }, 200*time.Millisecond),
			"OnRemoved received %d expired-ghost events, want 0 (failed removal must not notify)",
			countGhostExpired(rl))
		// 条目滞留是白盒限定的已知行为：nilIdx 条目无移除路径，
		// 本测试只钉住"不重复通知/计数"
		require.Contains(t, s.items, h, "ghost entry must remain in items (removeAt on nilIdx safely fails)")
	})

	t.Run("released node", func(t *testing.T) {
		c, rl := newAccountingCache(t, nil)
		s := c.shards[0]
		// 真实写入后 Delete：节点释放（segReleased+身份清零）入 free-list；
		// 再注入指向已释放节点的条目 → removeAt 判"已释放"安全返回 false
		c.Set("tmp", "v")
		released := s.items[c.hashFn("tmp")].idx
		c.Delete("tmp") // Deleted(tmp) 通知恰一次，作为尾部对照基线
		h := c.hashFn("ghost")
		s.items[h] = entry[string, string]{key: "ghost", value: "v", idx: released, expireAt: 1, cost: 7}
		_, ok := c.Get("ghost")
		require.False(t, ok, "Get on expired ghost must miss")
		require.Zero(t, c.Stats().Evictions,
			"removal of a released node safely fails, no eviction counted")
		require.False(t, waitFor(func() bool { return countGhostExpired(rl) > 0 }, 200*time.Millisecond),
			"OnRemoved received %d expired-ghost events, want 0", countGhostExpired(rl))
		// 对照：Delete(tmp) 的 Deleted 通知恰投递一次（既有语义不受影响）
		c.Close() // drain 后计数确定化
		deleted := 0
		for _, ev := range rl.snapshot() {
			if ev.key == "tmp" && ev.cause == RemovalCauseDeleted {
				deleted++
			}
		}
		require.Equal(t, 1, deleted, "baseline Delete semantics unchanged")
	})
}

// 记账一致性（五路径）：get 惰性过期 / set 准入 emit / 预算执法 /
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
		_, ok := c.Get("k")
		require.False(t, ok, "Get after expiry must miss")
		closeAndAssertAccounting(t, c, rl, 0, 1, map[string]int{"k/expired": 1})
	})

	t.Run("lazy expiry failed removal", func(t *testing.T) {
		c, rl := newAccountingCache(t, nil)
		s := c.shards[0]
		h := c.hashFn("ghost")
		s.items[h] = entry[string, string]{key: "ghost", value: "v", idx: nilIdx, expireAt: 1, cost: 7}
		for range 2 {
			_, ok := c.Get("ghost")
			require.False(t, ok, "Get on expired ghost must miss")
		}
		// 修复前（RED）：evictions=2、ghost/expired 通知 ×2；修复后全零
		closeAndAssertAccounting(t, c, rl, 0, 0, map[string]int{})
	})

	t.Run("maintain admission emit", func(t *testing.T) {
		c, rl := newAccountingCache(t, func(o *Options[string, string]) { o.MaxCost = 100 })
		s := c.shards[0]
		// 白盒隔离预算执法：本行只观察 maintain 的 1v1 平局拒绝 emit
		s.budget = 0
		for i := range 99 {
			c.Set(fmt.Sprintf("fill-%d", i), "v")
		}
		c.Set("ka", "1")
		c.Set("kb", "2")
		c.Set("kc", "3") // main 满 → candidate kb vs victim fill-0 平局 → emit kb
		require.NotContains(t, s.items, c.hashFn("kb"),
			"kb must be emitted by maintain (frequency tie rejects the candidate)")
		closeAndAssertAccounting(t, c, rl, 101, 1, map[string]int{"kb/evicted": 1})
	})

	t.Run("budget enforcement", func(t *testing.T) {
		c, rl := newAccountingCache(t, func(o *Options[string, string]) {
			o.MaxCost = 10
			o.CostFunc = func(string, string) int64 { return 6 }
		})
		c.Set("k1", "v")
		// costSum 12 > 10 → enforceBudget 走 budgetVictim 频率比较——
		// candidate=k2（window 尾，本次新键）、victim=k1（probation 尾），
		// sketch 全冷（2 条记录滞留 bpw 缓冲）平局 → 拒绝 candidate k2、
		// victim k1 存活（修复前位置序逐 probTail k1，事件为 k1/evicted）。
		// 记账语义不变：恰一次 totalCost 扣减、恰一次通知、恰一次 Evictions。
		c.Set("k2", "v")
		s := c.shards[0]
		require.NotContains(t, s.items, c.hashFn("k2"),
			"k2 (cold candidate) must be rejected on the budget frequency tie (ruling A)")
		require.Contains(t, s.items, c.hashFn("k1"),
			"k1 (probation-tail victim) must survive the tie: parity with maintain 1v1")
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
		// t.Cleanup 恢复包级读数
		(&memStub{limit: 1000, heap: 950}).install(t) // 950 >= 0.9*1000 → 触发
		for i := range 10 {
			c.Set("k"+string(rune('0'+i)), "v") // k0..k9，costSum=100（<=budget 不触发预算执法）
		}
		c.memPressureEvict() // target = 100 - 100/5 = 80 → 逐 probTail 冷端 k0、k1
		closeAndAssertAccounting(t, c, rl, 80, 2, map[string]int{"k0/evicted": 1, "k1/evicted": 1})
	})
}
