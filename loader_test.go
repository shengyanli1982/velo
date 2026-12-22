package cache

import (
	"context"
	"errors"
	"math"
	"runtime/debug"
	"runtime/metrics"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ---------- 共享测试原语 ----------

// blockingLoader 是可编排的 Loader：首个调用方关闭 started，全部调用
// 阻塞至 release 关闭后以 (value, err) 返回。calls 记录实际执行次数。
// Fn 与 Options.Loader 签名同构，可直接装配。
type blockingLoader[K comparable, V any] struct {
	calls   atomic.Int64
	value   V
	err     error
	panicV  any // 非 nil 时 release 后以该值 panic（DoChan 形态下进程以退出码 2 崩溃）
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func newBlockingLoader[K comparable, V any](value V, err error) *blockingLoader[K, V] {
	return &blockingLoader[K, V]{
		value:   value,
		err:     err,
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
}

// Released 放行全部阻塞中的 Loader 调用；幂等（Once 保护，可安全 defer）。
func (l *blockingLoader[K, V]) Released() { l.once.Do(func() { close(l.release) }) }

// Fn 返回符合 Options.Loader 签名的函数值。
func (l *blockingLoader[K, V]) Fn(_ context.Context, _ K) (V, error) {
	if l.calls.Add(1) == 1 {
		close(l.started)
	}
	<-l.release
	if l.panicV != nil {
		panic(l.panicV)
	}
	return l.value, l.err
}

// memStub 是 memlimit 读数 seam 的注入桩：limit/heap 为假读数，
// limitCalls/heapCalls 记录调用次数。
type memStub struct {
	limit, heap           int64
	limitCalls, heapCalls atomic.Int64
}

// install 替换包级读数 seam 并注册 t.Cleanup 恢复。调用方须先停 janitor：
// 包级变量无同步保护，替换窗口内后台 tick 并发读数会被 -race 判为竞态。
func (m *memStub) install(t *testing.T) {
	t.Helper()
	oldLimit, oldHeap := memLimitFn, heapLiveFn
	memLimitFn = func() int64 { m.limitCalls.Add(1); return m.limit }
	heapLiveFn = func() int64 { m.heapCalls.Add(1); return m.heap }
	t.Cleanup(func() { memLimitFn, heapLiveFn = oldLimit, oldHeap })
}

// newMemLimitTestCache 构造缓存并停 janitor：memPressureEvict 由测试经
// maintenance() 手动驱动，排除后台 tick 干扰。
func newMemLimitTestCache(t *testing.T, shards int, maxCost int64, aware bool) *Cache[string, string] {
	t.Helper()
	c := New[string, string](Options[string, string]{
		Shards:        shards,
		MaxCost:       maxCost,
		MemLimitAware: aware,
	})
	t.Cleanup(c.Close)
	require.True(t, c.janitor.shutdown(time.Second), "janitor shutdown must succeed before stubbing memory readings")
	return c
}

// fillKeys 写入 n 个成本为 1（CostFunc 缺省）的条目。
func fillKeys(c *Cache[string, string], n int) {
	for i := range n {
		c.Set("k"+strconv.Itoa(i), "v")
	}
}

// shardCostSum 汇总全部分片的 costSum（janitor 已停、测试单线程，裸读安全）。
func shardCostSum[K comparable, V any](c *Cache[K, V]) int64 {
	var sum int64
	for _, s := range c.shards {
		sum += s.costSum
	}
	return sum
}

// ---------- GetOrLoad / singleflight 行为 ----------

// 同 key 100 并发：Loader 恰好执行 1 次（atomic 计数），全部调用方拿到
// 同一值、无错误；且值已写回缓存。
func TestLoaderSingleflightDedupsSameKey(t *testing.T) {
	ldr := newBlockingLoader[string, string]("shared-value", nil)
	c := New[string, string](Options[string, string]{
		Shards: 4,
		Loader: ldr.Fn,
	})
	t.Cleanup(func() { ldr.Released(); c.Close() })

	const callers = 100
	var wg sync.WaitGroup
	results := make([]string, callers)
	errs := make([]error, callers)
	for i := range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = c.GetOrLoad(context.Background(), "hot-key")
		}()
	}
	<-ldr.started                      // owner 已进入 Loader
	time.Sleep(200 * time.Millisecond) // 让其余调用方合流
	ldr.Released()
	wg.Wait()

	require.Equal(t, int64(1), ldr.calls.Load(), "Loader calls must be exactly 1 (singleflight dedup)")
	for i := range callers {
		require.NoError(t, errs[i], "caller %d must not get an error", i)
		require.Equal(t, "shared-value", results[i], "caller %d must receive the shared value", i)
	}
	v, ok := c.Get("hot-key")
	require.True(t, ok, "after GetOrLoad: the value must be written back to the cache")
	require.Equal(t, "shared-value", v, "after GetOrLoad: cached value")
}

// 异 key 并发：各自独立执行 Loader（每 key 至少 1 次；恰 1 次仅对合流窗口
// 内的并发成立，Get(miss)→Do 之间被调度让出、恰逢 owner 完成出表的调用方
// 会再次加载，这是 singleflight 的固有语义而非缺陷），全部调用方拿到本 key
// 的正确值。K=int 同时覆盖 keyString 的 strconv 路径。
func TestLoaderDistinctKeysLoadIndependently(t *testing.T) {
	const distinct, perKey = 8, 4
	var mu sync.Mutex
	perKeyCalls := make(map[int]int, distinct)
	c := New[int, int](Options[int, int]{
		Shards: 4,
		Loader: func(_ context.Context, key int) (int, error) {
			mu.Lock()
			perKeyCalls[key]++
			mu.Unlock()
			return key * 10, nil
		},
	})
	t.Cleanup(c.Close)

	var wg sync.WaitGroup
	results := make([]int, distinct*perKey)
	errs := make([]error, distinct*perKey)
	for k := range distinct {
		for j := range perKey {
			slot := k*perKey + j
			wg.Add(1)
			go func() {
				defer wg.Done()
				results[slot], errs[slot] = c.GetOrLoad(context.Background(), k)
			}()
		}
	}
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	for k := range distinct {
		n := perKeyCalls[k]
		require.True(t, n >= 1 && n <= perKey, "Loader calls for key %d = %d, want in [1, %d]", k, n, perKey)
	}
	require.Len(t, perKeyCalls, distinct, "distinct keys loaded (no cross-key dedup)")
	for k := range distinct {
		for j := range perKey {
			slot := k*perKey + j
			require.NoError(t, errs[slot], "key %d caller %d must not get an error", k, j)
			require.Equal(t, k*10, results[slot], "key %d caller %d result", k, j)
		}
	}
}

// 失败路径：Loader 的 error 原样传播（无包装无吞没），返回零值，
// 且失败结果不写入缓存。
func TestLoaderErrorPropagatesVerbatim(t *testing.T) {
	errBoom := errors.New("upstream exploded")
	c := New[string, string](Options[string, string]{
		Shards: 2,
		Loader: func(_ context.Context, _ string) (string, error) {
			return "", errBoom
		},
	})
	t.Cleanup(c.Close)

	v, err := c.GetOrLoad(context.Background(), "fail-key")
	require.ErrorIs(t, err, errBoom, "GetOrLoad error must match the original via errors.Is")
	require.Same(t, errBoom, err, "GetOrLoad error must be the original value verbatim (no wrapping)")
	require.Equal(t, "", v, "GetOrLoad must return the zero value on error")
	got, ok := c.Get("fail-key")
	require.False(t, ok, "failed load must not populate cache, got %q", got)
}

// 失败路径：合流的 N 个调用方各自触发一次 OnLoadError，回调收到原始 key
// 与 err；Loader 仍只执行 1 次。
func TestLoaderOnLoadErrorFiresOncePerCaller(t *testing.T) {
	errBoom := errors.New("upstream exploded")
	ldr := newBlockingLoader[string, string]("", errBoom)
	const callers = 5
	var hookCalls atomic.Int64
	var mu sync.Mutex
	hookKeys := make([]string, 0, callers)
	hookErrs := make([]error, 0, callers)

	c := New[string, string](Options[string, string]{
		Shards: 2,
		Loader: ldr.Fn,
		OnLoadError: func(key string, err error) {
			hookCalls.Add(1)
			mu.Lock()
			hookKeys = append(hookKeys, key)
			hookErrs = append(hookErrs, err)
			mu.Unlock()
		},
	})
	t.Cleanup(func() { ldr.Released(); c.Close() })

	var wg sync.WaitGroup
	errs := make([]error, callers)
	for i := range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, errs[i] = c.GetOrLoad(context.Background(), "fail-key")
		}()
	}
	<-ldr.started
	time.Sleep(200 * time.Millisecond)
	ldr.Released()
	wg.Wait()

	require.Equal(t, int64(1), ldr.calls.Load(), "Loader must run exactly once")
	require.Equal(t, int64(callers), hookCalls.Load(), "OnLoadError calls must fire once per caller")
	mu.Lock()
	defer mu.Unlock()
	for i := range hookKeys {
		require.Equal(t, "fail-key", hookKeys[i], "OnLoadError key[%d]", i)
		require.ErrorIs(t, hookErrs[i], errBoom, "OnLoadError err[%d] must be the original", i)
	}
	for i := range callers {
		require.ErrorIs(t, errs[i], errBoom, "caller %d error must be the original", i)
	}
}

// OnLoadError 必须在全部锁外执行：回调内对同一 Cache 做 Get/Set 均不得
// 死锁（2s 超时护栏捕获）。回调写入的条目事后可见，证明回调确实执行过。
func TestLoaderOnLoadErrorRunsOutsideLocks(t *testing.T) {
	errLoad := errors.New("load failed")
	done := make(chan struct{})
	// 回调闭包引用 c 自身，须先声明后赋值。
	var c *Cache[string, string]
	c = New[string, string](Options[string, string]{
		Shards: 2,
		Loader: func(_ context.Context, _ string) (string, error) {
			return "", errLoad
		},
		OnLoadError: func(key string, _ error) {
			defer close(done)
			// 回调在 spawned goroutine 内执行，按纪律只用 assert。
			_, ok := c.Get(key)
			assert.False(t, ok, "Get(%q) inside OnLoadError = hit, want miss", key)
			c.Set("callback-wrote", "ok") // 锁内执行时此处即死锁
		},
	})
	t.Cleanup(c.Close)

	errCh := make(chan error, 1)
	go func() {
		_, err := c.GetOrLoad(context.Background(), "any-key")
		errCh <- err
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		require.Fail(t, "OnLoadError appears to run while holding locks (deadlock on c.Get/c.Set)")
	}
	err := <-errCh
	require.ErrorIs(t, err, errLoad, "GetOrLoad must return the original load error")
	v, ok := c.Get("callback-wrote")
	require.True(t, ok, "callback-written entry must be visible")
	require.Equal(t, "ok", v, "callback-written entry value")
}

// OnLoadError panic 被 recover，不击穿主流程：GetOrLoad 正常返回原始 err，
// panic 事件以 Error 级别经 logr 记录一次。
func TestLoaderOnLoadErrorPanicRecovered(t *testing.T) {
	var lines []string
	logger := newCapturingLogger(&lines)
	errLoad := errors.New("load failed")
	c := New[int, int](Options[int, int]{
		Shards: 2,
		Loader: func(_ context.Context, _ int) (int, error) {
			return 0, errLoad
		},
		OnLoadError: func(_ int, _ error) { panic("callback exploded") },
		Logger:      logger,
	})
	t.Cleanup(c.Close)

	v, err := c.GetOrLoad(context.Background(), 7)
	require.ErrorIs(t, err, errLoad, "callback panic must not mask the original load error")
	require.Equal(t, 0, v, "GetOrLoad value must be the zero value")
	found := false
	for _, line := range lines {
		if strings.Contains(line, "velo/cache: OnLoadError callback panic") {
			found = true
		}
	}
	require.True(t, found, "logr must record %q once, got lines %v", "velo/cache: OnLoadError callback panic", lines)
}

// Loader panic 不被库内 recover。DoChan 形态下 fn 在 singleflight 内部
// goroutine 执行，panic 不可恢复地重放，整个进程以退出码 2 崩溃——全部
// 调用方（leader 与 waiter）均无法 recover、也收不到结果；OnLoadError
// 不触发（panic 不是返回 error，且崩溃先于一切返回路径）。
func TestLoaderPanicCrashesProcessForAllCallers(t *testing.T) {
	assertLoaderPanicCrashesProcess(t, 4)
}

// Loader 为 nil：GetOrLoad 返回哨兵错误 ErrNoLoader（可恢复情况返回 error
// 而非 panic）。
func TestLoaderNilLoaderReturnsErrNoLoader(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 2})
	t.Cleanup(c.Close)

	_, err := c.GetOrLoad(context.Background(), "k")
	require.ErrorIs(t, err, ErrNoLoader, "GetOrLoad must return ErrNoLoader when Loader is nil")
}

// 命中路径不经 singleflight、不调用 Loader（命中直接返回）。
func TestLoaderHitPathSkipsSingleflight(t *testing.T) {
	var calls atomic.Int64
	c := New[string, string](Options[string, string]{
		Shards: 2,
		Loader: func(_ context.Context, key string) (string, error) {
			calls.Add(1)
			return "loaded", nil
		},
	})
	t.Cleanup(c.Close)
	c.Set("cached", "preset")

	v, err := c.GetOrLoad(context.Background(), "cached")
	require.NoError(t, err, "GetOrLoad must not fail on the hit path")
	require.Equal(t, "preset", v, "hit must not consult Loader")
	require.Equal(t, int64(0), calls.Load(), "Loader calls must be 0 on the hit path")
}

// ctx 取消传播：调用方传入已取消的 ctx 时，GetOrLoad 返回 (零值,
// context.Canceled)、缓存不写入。DoChan 形态下调用方 ctx 直接参与 select：
// ctx.Done() 臂与结果通道臂可能同时就绪，但两臂 error 恒等（皆
// context.Canceled）、值皆零值、缓存皆不写入——断言只钉住这组确定性不变量。
func TestLoaderContextCancellationPropagates(t *testing.T) {
	c := New[string, string](Options[string, string]{
		Shards: 2,
		Loader: func(ctx context.Context, _ string) (string, error) {
			if err := ctx.Err(); err != nil {
				return "", err
			}
			return "should-not-reach", nil
		},
	})
	t.Cleanup(c.Close)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	v, err := c.GetOrLoad(ctx, "k")
	require.ErrorIs(t, err, context.Canceled, "GetOrLoad must return context.Canceled")
	require.Equal(t, "", v, "GetOrLoad must return the zero value on cancellation")
	got, ok := c.Get("k")
	require.False(t, ok, "cancelled load must not populate cache, got %q", got)
}

// ---------- GOMEMLIMIT 联动（memlimit） ----------

// 默认 MemLimitAware=false：maintenance() 对读数 seam 零调用（钩子行短路），
// 条目不淘汰——默认不含任何隐式行为。
func TestMemLimitDefaultOffZeroProbeCalls(t *testing.T) {
	stub := &memStub{limit: 100, heap: 99} // 即便读数远超触发水位也不得被读取
	c := newMemLimitTestCache(t, 2, 0, false)
	stub.install(t)
	fillKeys(c, 20)

	c.maintenance()

	require.Equal(t, int64(0), stub.limitCalls.Load(), "memLimitFn calls must be 0 when MemLimitAware=false")
	require.Equal(t, int64(0), stub.heapCalls.Load(), "heapLiveFn calls must be 0 when MemLimitAware=false")
	require.Equal(t, int64(20), shardCostSum(c), "no implicit eviction")
}

// 触发（heap/limit ≥ 0.9）：单分片 MaxCost=100 灌满 100 条，maintenance
// 驱动 memPressureEvict，回收至 0.8×分片预算 = 80；totalCost 与分片
// costSum 保持一致。
func TestMemLimitPressureEvictsToTarget(t *testing.T) {
	stub := &memStub{limit: 100, heap: 95} // 0.95 ≥ 0.9 触发
	c := newMemLimitTestCache(t, 1, 100, true)
	stub.install(t)
	fillKeys(c, 100)
	require.Equal(t, int64(100), shardCostSum(c), "costSum before maintenance")

	c.maintenance()

	s := c.shards[0]
	require.Equal(t, int64(80), s.costSum, "costSum after maintenance must be 0.8 x shard budget 100")
	require.Len(t, s.items, 80, "items after maintenance")
	require.Equal(t, int64(80), c.totalCost.Load(), "totalCost must stay in sync with shard costSum")
}

// 多分片：预算按 ceil(maxCost/shards) 分配，每分片各自回收至 ≤ 0.8×分片
// 预算；回收后 ΣcostSum < maxCost（回收有 teeth），totalCost 守恒。
//
// MaxCost=400 时每分片 budget=100，set 路径 enforceBudget 会在填充阶段即时
// 淘汰，哈希分布不均时 ΣcostSum < 400，污染本测试前置条件。本测试聚焦
// memPressureEvict（与预算执法正交），故填充前显式置 s.budget=0 隔离预算
// 执法。隔离不影响被测逻辑：memPressureEvict 回收目标按
// ceil(maxCost/shards) 局部计算，不读 shard.budget。预算执法由 shard_test.go
// TestBudget* 专项覆盖。
func TestMemLimitMultiShardEvictsPerShardBudget(t *testing.T) {
	stub := &memStub{limit: 1000, heap: 950} // 0.95 触发
	c := newMemLimitTestCache(t, 4, 400, true)
	stub.install(t)
	for _, s := range c.shards {
		s.budget = 0 // 隔离预算执法，仅观察 memPressureEvict
		// deriveCapacity 预算上限会触发 maintain 准入淘汰，污染本测试前置条件。
		// 沿用同一隔离手法：显式放宽段容量至旧全量口径，隔离 maintain 准入。
		// 本测试焦点仅是 memPressureEvict 的每分片回收目标，准入语义由
		// cache_test.go 专项覆盖。
		s.lists.winCap, s.lists.probCap, s.lists.protCap = 4, 80, 320
	}
	fillKeys(c, 400)
	require.Equal(t, int64(400), shardCostSum(c), "fill must not evict")

	c.maintenance()

	var sum int64
	for i, s := range c.shards {
		require.LessOrEqual(t, s.costSum, int64(80), "shard %d costSum must respect 0.8 x per-shard budget 100", i)
		sum += s.costSum
	}
	require.LessOrEqual(t, sum, int64(320), "total costSum: eviction must have teeth")
	require.Equal(t, sum, c.totalCost.Load(), "conservation with shard sums")
}

// 水位之下（heap/limit < 0.9）：不触发回收，条目原封不动。
func TestMemLimitBelowThresholdKeepsEntries(t *testing.T) {
	stub := &memStub{limit: 100, heap: 85} // 0.85 < 0.9
	c := newMemLimitTestCache(t, 1, 100, true)
	stub.install(t)
	fillKeys(c, 100)

	c.maintenance()

	require.Equal(t, int64(100), c.shards[0].costSum, "below threshold must not evict")
	require.Equal(t, int64(1), stub.limitCalls.Load(), "probe happens, threshold gates eviction")
}

// MaxCost=0（不限预算）：即便 opt-in 且水位触发，memPressureEvict 也
// 直接 no-op——无预算即无回收目标可言。
func TestMemLimitMaxCostZeroNoOp(t *testing.T) {
	stub := &memStub{limit: 100, heap: 99}
	c := newMemLimitTestCache(t, 2, 0, true)
	stub.install(t)
	fillKeys(c, 50)

	c.maintenance()

	require.Equal(t, int64(50), shardCostSum(c), "maxCost=0 must no-op")
	require.Equal(t, int64(50), c.totalCost.Load(), "totalCost")
}

// MaxCost=MaxInt64（"以 MaxInt64 表达不设限"是现实用户写法）时 budget/target
// 计算不得整数溢出。旧公式在 maxCost 接近 MaxInt64 时加法/乘法溢出为负，
// target ≤ 0 使 GOMEMLIMIT 压力下静默清空全缓存。修复复用先减后除公式，
// 0.8 目标改为 budget-budget/5（先除后减）：budget/target 恒为正，
// 小 costSum 分毫不动。
func TestMemLimitMaxInt64CostKeepsEntries(t *testing.T) {
	for _, shards := range []int{1, 2, 16} { // 三种溢出形态
		t.Run(strconv.Itoa(shards)+"-shards", func(t *testing.T) {
			stub := &memStub{limit: 100, heap: 95} // 0.95 ≥ 0.9：压力回收必须触发
			c := newMemLimitTestCache(t, shards, math.MaxInt64, true)
			stub.install(t)
			fillKeys(c, 20)

			c.maintenance()

			require.Equal(t, int64(1), stub.limitCalls.Load(), "pressure path must be reached")
			require.Equal(t, int64(20), shardCostSum(c), "MaxInt64 maxCost must yield a positive budget/target, no silent wipe")
			require.Zero(t, c.Stats().Evictions, "Evictions must be 0")
			require.Equal(t, int64(20), c.totalCost.Load(), "totalCost")
		})
	}
}

// readGOMemLimit 必须真实读到 runtime 的 GOMEMLIMIT（指标名须有效，
// 读错名字会落入 MaxInt64 分支导致断言失败）。未设置时返回 math.MaxInt64。
func TestMemLimitReadGOMemLimitUsesRuntimeMetric(t *testing.T) {
	old := debug.SetMemoryLimit(123_456_789)
	defer debug.SetMemoryLimit(old)

	require.Equal(t, int64(123_456_789), readGOMemLimit(), "metric name must resolve on this Go version")
	debug.SetMemoryLimit(math.MaxInt64) // 语义上的"未设置"
	require.Equal(t, int64(math.MaxInt64), readGOMemLimit(), "unset limit must read as math.MaxInt64")
	require.GreaterOrEqual(t, readHeapLive(), int64(0), "readHeapLive must be non-negative")
}

// 两个 runtime/metrics 指标名在当前 Go 版本必须可解析（KindUint64）：
// 指标名拼错时 Read 返回 KindBad，此测试先行钉住。
func TestMemLimitMetricNamesResolve(t *testing.T) {
	for _, name := range []string{metricGOMemLimit, metricHeapLive} {
		samples := [1]metrics.Sample{{Name: name}}
		metrics.Read(samples[:])
		require.Equal(t, metrics.KindUint64, samples[0].Value.Kind(), "metric %s must exist on this Go version (want KindUint64)", name)
	}
}

// 轮数封顶：memPressureEvict 单分片单次 pass 最多移除 memLimitEvictCap 条——
// 分片锁持有时长有界。旧实现轮数无上界，大 MaxCost 场景单 tick 锁持有
// 无上界（opt-in MemLimitAware 的 P99 塌方根因）。封顶后本 tick 未消化的
// 缺口由后续 tick 渐进收敛。
func TestMemLimitEvictCapBoundedPerPass(t *testing.T) {
	const maxCost = 4000                   // 单分片：budget=4000，target=3200，缺口 800 条 > cap → 封顶必触发
	stub := &memStub{limit: 100, heap: 95} // 0.95 ≥ 0.9 恒触发（跨 tick 压力持续）
	c := newMemLimitTestCache(t, 1, maxCost, true)
	stub.install(t)
	s := c.shards[0]
	// 隔离预算执法与 maintain 准入：填充期零淘汰，缺口完全留给
	// memPressureEvict 的封顶轮消化。
	s.budget = 0
	s.lists.winCap, s.lists.probCap, s.lists.protCap = 40, 800, 3200 // 总槽 4040 > 4000 → 填充零淘汰
	fillKeys(c, maxCost)                                             // costSum = 4000（cost=1）
	// 镜像生产公式（先减后除/先除后减，溢出纪律）：
	var target int64 = maxCost - maxCost/memPressureTargetDen

	c.maintenance() // 第一 tick

	require.LessOrEqual(t, c.Stats().Evictions, int64(memLimitEvictCap), "evictions in the first pass must respect the per-shard removal cap per tick")
	require.Greater(t, s.costSum, target, "costSum after the first pass: cap must leave a residual gap for later ticks")

	// 跨 tick 渐进收敛：压力持续下逐 tick 消化剩余缺口。
	for range 100 {
		if s.costSum <= target {
			break
		}
		c.maintenance()
	}
	require.Equal(t, target, s.costSum, "costSum after repeated ticks must converge exactly to target")
	// 达标后再 tick 零移除。
	before := c.Stats().Evictions
	c.maintenance()
	require.Equal(t, before, c.Stats().Evictions, "no removal once at target")
}
