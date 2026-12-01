package cache

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime/debug"
	"runtime/metrics"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---------- 共享测试原语（Task 7 局部；不触碰 testhelper_test.go） ----------

// blockingLoader 是一个可编排的 Loader：首个调用方关闭 started，全部调用
// 阻塞至 release 关闭后以 (value, err) 返回。calls 记录实际执行次数。
// Fn 与 Options.Loader 签名同构，可直接装配。
type blockingLoader[K comparable, V any] struct {
	calls   atomic.Int64
	value   V
	err     error
	panicV  any // 非 nil 时 release 后以该值 panic（固化 re-panic 行为）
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
// limitCalls/heapCalls 记录调用次数（默认关闭时"零调用"断言的观测点）。
type memStub struct {
	limit, heap           int64
	limitCalls, heapCalls atomic.Int64
}

// install 替换包级读数 seam 并注册恢复（t.Cleanup）。调用方必须先停掉
// 目标 Cache 的 janitor：包级变量无同步保护，替换窗口内后台 tick 的
// 并发读数会被 -race 判为竞态。
func (m *memStub) install(t *testing.T) {
	t.Helper()
	oldLimit, oldHeap := memLimitFn, heapLiveFn
	memLimitFn = func() int64 { m.limitCalls.Add(1); return m.limit }
	heapLiveFn = func() int64 { m.heapCalls.Add(1); return m.heap }
	t.Cleanup(func() { memLimitFn, heapLiveFn = oldLimit, oldHeap })
}

// newMemLimitTestCache 构造缓存并先停 janitor：memPressureEvict 由测试经
// maintenance() 白盒手动驱动，排除后台 100ms tick 干扰（与 ttl_test.go 的
// newFakeClockCache 同一纪律）。
func newMemLimitTestCache(t *testing.T, shards int, maxCost int64, aware bool) *Cache[string, string] {
	t.Helper()
	c := New[string, string](Options[string, string]{
		Shards:        shards,
		MaxCost:       maxCost,
		MemLimitAware: aware,
	})
	t.Cleanup(c.Close)
	if !c.janitor.shutdown(time.Second) {
		t.Fatal("janitor shutdown must succeed before stubbing memory readings")
	}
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
// 同一值、无错误；且值已写回缓存（docs/07 §5、docs/06 §3.1）。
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
	time.Sleep(200 * time.Millisecond) // 让其余 99 个调用方作为 waiter 合流（Do 内部不可观测，与仓库既有 waitFor 轮询同风格）
	ldr.Released()
	wg.Wait()

	if got := ldr.calls.Load(); got != 1 {
		t.Fatalf("Loader calls = %d, want exactly 1 (singleflight dedup)", got)
	}
	for i := range callers {
		if errs[i] != nil {
			t.Fatalf("caller %d got error %v, want nil", i, errs[i])
		}
		if results[i] != "shared-value" {
			t.Fatalf("caller %d got %q, want %q", i, results[i], "shared-value")
		}
	}
	if v, ok := c.Get("hot-key"); !ok || v != "shared-value" {
		t.Fatalf("after GetOrLoad: Get = (%q, %v), want (shared-value, true)", v, ok)
	}
}

// 异 key 并发：各自独立执行 Loader（每 key 至少 1 次——首个到达者加载；
// 恰 1 次仅对合流窗口内的并发成立，Get(miss)→Do 之间被调度让出、恰逢
// owner 完成出表的调用方会再次加载，这是 singleflight 的固有语义而非
// 缺陷），全部调用方拿到本 key 的正确值。K=int 同时覆盖 keyString 的
// strconv 路径。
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
		if n < 1 || n > perKey {
			t.Fatalf("Loader calls for key %d = %d, want in [1, %d]", k, n, perKey)
		}
	}
	if len(perKeyCalls) != distinct {
		t.Fatalf("distinct keys loaded = %d, want %d (no cross-key dedup)", len(perKeyCalls), distinct)
	}
	for k := range distinct {
		for j := range perKey {
			slot := k*perKey + j
			if errs[slot] != nil {
				t.Fatalf("key %d caller %d got error %v, want nil", k, j, errs[slot])
			}
			if results[slot] != k*10 {
				t.Fatalf("key %d caller %d got %d, want %d", k, j, results[slot], k*10)
			}
		}
	}
}

// 失败路径：Loader 的 error 原样传播（== 判定，无包装无吞没，
// docs/09 §2.2），返回零值，且失败结果不写入缓存。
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
	if !errors.Is(err, errBoom) || err != errBoom {
		t.Fatalf("GetOrLoad error = %v, want original %v (verbatim, no wrapping)", err, errBoom)
	}
	if v != "" {
		t.Fatalf("GetOrLoad value = %q, want zero value on error", v)
	}
	if got, ok := c.Get("fail-key"); ok {
		t.Fatalf("failed load must not populate cache, got %q", got)
	}
}

// 失败路径：合流的 N 个调用方各自恰好触发 1 次 OnLoadError（docs/07 §5
// 时序图 C1/C2 均触发），回调收到原始 key 与 err；Loader 仍只执行 1 次。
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

	if got := ldr.calls.Load(); got != 1 {
		t.Fatalf("Loader calls = %d, want 1", got)
	}
	if got := hookCalls.Load(); got != callers {
		t.Fatalf("OnLoadError calls = %d, want %d (once per caller)", got, callers)
	}
	mu.Lock()
	defer mu.Unlock()
	for i := range hookKeys {
		if hookKeys[i] != "fail-key" {
			t.Fatalf("OnLoadError key[%d] = %q, want fail-key", i, hookKeys[i])
		}
		if !errors.Is(hookErrs[i], errBoom) {
			t.Fatalf("OnLoadError err[%d] = %v, want %v", i, hookErrs[i], errBoom)
		}
	}
	for i := range callers {
		if !errors.Is(errs[i], errBoom) {
			t.Fatalf("caller %d error = %v, want %v", i, errs[i], errBoom)
		}
	}
}

// OnLoadError 必须在全部锁外同步执行（docs/08 HK-002）：回调内对同一
// Cache 做 Get/Set 均不得悬挂（若回调在分片锁内被调用，同分片 Get 死锁，
// 2s 超时护栏捕获）。回调写入的条目事后可见，证明回调确实执行过。
func TestLoaderOnLoadErrorRunsOutsideLocks(t *testing.T) {
	errLoad := errors.New("load failed")
	done := make(chan struct{})
	// 回调闭包引用 c 自身，须先声明后赋值（Options 字面量内不可引用
	// 尚未存在的变量）。
	var c *Cache[string, string]
	c = New[string, string](Options[string, string]{
		Shards: 2,
		Loader: func(_ context.Context, _ string) (string, error) {
			return "", errLoad
		},
		OnLoadError: func(key string, _ error) {
			defer close(done)
			if _, ok := c.Get(key); ok {
				t.Errorf("Get(%q) inside OnLoadError = hit, want miss", key)
			}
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
		t.Fatal("OnLoadError appears to run while holding locks (deadlock on c.Get/c.Set)")
	}
	if err := <-errCh; !errors.Is(err, errLoad) {
		t.Fatalf("GetOrLoad error = %v, want %v", err, errLoad)
	}
	if v, ok := c.Get("callback-wrote"); !ok || v != "ok" {
		t.Fatalf("callback-written entry = (%q, %v), want (ok, true)", v, ok)
	}
}

// OnLoadError panic 被 recover，不击穿主流程（docs/08 §4）：GetOrLoad
// 正常返回原始 err，panic 事件以 Error 级别经 logr 记录一次（含约定
// 消息，docs/08 §5）。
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
	if !errors.Is(err, errLoad) {
		t.Fatalf("GetOrLoad error = %v, want %v (callback panic must not mask it)", err, errLoad)
	}
	if v != 0 {
		t.Fatalf("GetOrLoad value = %d, want 0", v)
	}
	found := false
	for _, line := range lines {
		if strings.Contains(line, "velo/cache: OnLoadError callback panic") {
			found = true
		}
	}
	if !found {
		t.Fatalf("logr must record %q once, got lines %v", "velo/cache: OnLoadError callback panic", lines)
	}
}

// Loader panic 不被库内 recover：singleflight 将 panic 包装后 re-panic 给
// 全部调用方（owner 与 waiter，docs/07 §5）；且 panic 不属于"返回 error"，
// 不触发 OnLoadError。测试固化此行为。
func TestLoaderPanicRePanicsToAllCallers(t *testing.T) {
	ldr := newBlockingLoader[string, string]("", nil)
	ldr.panicV = "loader exploded"
	var hookCalls atomic.Int64
	const callers = 4
	c := New[string, string](Options[string, string]{
		Shards:      2,
		Loader:      ldr.Fn,
		OnLoadError: func(_ string, _ error) { hookCalls.Add(1) },
	})
	t.Cleanup(func() { ldr.Released(); c.Close() })

	var wg sync.WaitGroup
	recovered := make([]any, callers)
	for i := range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { recovered[i] = recover() }()
			_, _ = c.GetOrLoad(context.Background(), "panic-key")
		}()
	}
	<-ldr.started
	time.Sleep(200 * time.Millisecond)
	ldr.Released()
	wg.Wait()

	for i := range callers {
		if recovered[i] == nil {
			t.Fatalf("caller %d did not observe re-panic, want Loader panic propagated", i)
		}
		if !strings.Contains(fmt.Sprint(recovered[i]), "loader exploded") {
			t.Fatalf("caller %d recovered %v, want it to mention the original panic value", i, recovered[i])
		}
	}
	if got := hookCalls.Load(); got != 0 {
		t.Fatalf("OnLoadError calls = %d, want 0 (panic is not a returned error)", got)
	}
}

// Loader 为 nil：GetOrLoad 返回哨兵错误 ErrNoLoader（I-3 裁决：可恢复
// 情况返回 error 而非 panic）。
func TestLoaderNilLoaderReturnsErrNoLoader(t *testing.T) {
	c := New[string, string](Options[string, string]{Shards: 2})
	t.Cleanup(c.Close)

	_, err := c.GetOrLoad(context.Background(), "k")
	if !errors.Is(err, ErrNoLoader) {
		t.Fatalf("GetOrLoad error = %v, want ErrNoLoader", err)
	}
}

// 命中路径不经 singleflight、不调用 Loader（docs/06 §3.1：命中直接返回）。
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
	if err != nil {
		t.Fatalf("GetOrLoad error = %v, want nil", err)
	}
	if v != "preset" {
		t.Fatalf("GetOrLoad = %q, want preset (hit must not consult Loader)", v)
	}
	if got := calls.Load(); got != 0 {
		t.Fatalf("Loader calls = %d, want 0 on hit path", got)
	}
}

// ctx 取消传播：调用方传入已取消的 ctx，Loader 内经 ctx.Err() 感知并
// 返回，GetOrLoad 原样传播 context.Canceled。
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
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("GetOrLoad error = %v, want context.Canceled", err)
	}
	if v != "" {
		t.Fatalf("GetOrLoad value = %q, want zero value", v)
	}
}

// ---------- GOMEMLIMIT 联动（memlimit） ----------

// 默认 MemLimitAware=false：maintenance() 对读数 seam 零调用（钩子行
// 短路），条目分毫不动——默认不含任何隐式行为（决策 3）。
func TestMemLimitDefaultOffZeroProbeCalls(t *testing.T) {
	stub := &memStub{limit: 100, heap: 99} // 即便读数远超触发水位也不得被读取
	c := newMemLimitTestCache(t, 2, 0, false)
	stub.install(t)
	fillKeys(c, 20)

	c.maintenance()

	if got := stub.limitCalls.Load(); got != 0 {
		t.Fatalf("memLimitFn calls = %d, want 0 when MemLimitAware=false", got)
	}
	if got := stub.heapCalls.Load(); got != 0 {
		t.Fatalf("heapLiveFn calls = %d, want 0 when MemLimitAware=false", got)
	}
	if got := shardCostSum(c); got != 20 {
		t.Fatalf("costSum = %d, want 20 (no implicit eviction)", got)
	}
}

// 触发（heap/limit ≥ 0.9）：单分片 MaxCost=100 灌满 100 条，maintenance
// 经钩子行驱动 memPressureEvict，回收至恰 0.8×分片预算 = 80；全局
// totalCost 与分片 costSum 保持一致。
func TestMemLimitPressureEvictsToTarget(t *testing.T) {
	stub := &memStub{limit: 100, heap: 95} // 0.95 ≥ 0.9 触发
	c := newMemLimitTestCache(t, 1, 100, true)
	stub.install(t)
	fillKeys(c, 100)
	if got := shardCostSum(c); got != 100 {
		t.Fatalf("costSum before maintenance = %d, want 100", got)
	}

	c.maintenance()

	s := c.shards[0]
	if s.costSum != 80 {
		t.Fatalf("costSum after maintenance = %d, want 80 (0.8 x shard budget 100)", s.costSum)
	}
	if len(s.items) != 80 {
		t.Fatalf("items = %d, want 80", len(s.items))
	}
	if got := c.totalCost.Load(); got != 80 {
		t.Fatalf("totalCost = %d, want 80 (must stay in sync with shard costSum)", got)
	}
}

// 多分片：预算按 ceil(maxCost/shards) 分片执法（I-4 口径的局部计算），
// 每分片各自回收至 ≤ 0.8×分片预算；回收后 ΣcostSum ≤ 4×80=320 < 400
// （必然发生回收——teeth），totalCost 守恒。
//
// T8 说明：MaxCost=400 现同时意味着每分片预算 budget=100（ceil(400/4)），
// set 路径的 enforceBudget 会在填充阶段即时淘汰超预算分片，使 400 键的哈希
// 分布不均时 ΣcostSum < 400，污染本测试的前置条件。本测试聚焦观察
// memPressureEvict（GOMEMLIMIT 压力回收），与预算执法正交，故填充前显式置
// s.budget=0 隔离预算执法（沿用 cache_test.go TestCacheWindowOverflowEvictsViaMaintain
// 的既有手法）。隔离不影响被测逻辑：memPressureEvict 的回收目标在 memlimit.go
// 内按 ceil(maxCost/shards) 局部计算，不读 shard.budget 字段。预算执法本身由
// shard_test.go 的 TestBudget* 专项覆盖。
func TestMemLimitMultiShardEvictsPerShardBudget(t *testing.T) {
	stub := &memStub{limit: 1000, heap: 950} // 0.95 触发
	c := newMemLimitTestCache(t, 4, 400, true)
	stub.install(t)
	for _, s := range c.shards {
		s.budget = 0 // 隔离预算执法，仅观察 memPressureEvict（见上方 T8 说明）
		// I-2 补裁决（2026-11-30）后每分片淘汰容量 = deriveCapacity(budget=100)
		// → 结构上限 101 槽（win 1 + main 100）；k0..k399 的确定性哈希分布为
		// [90 99 98 113]，分片 3 的 113 键会触发 maintain 准入淘汰（Σ=388<400）
		// 污染本测试前置条件。沿用上方同一隔离手法：显式放宽段容量至旧全量
		// 口径（deriveCapacity(400) → 4/80/320），隔离 maintain 准入——本测试
		// 焦点仅是 memPressureEvict 的每分片回收目标，准入语义由 cache_test.go
		// TestNewShardCapacityAdmissionOneVOne / TestNewSmallMaxCostCapacitySemantics 专项钉住。
		s.lists.winCap, s.lists.probCap, s.lists.protCap = 4, 80, 320
	}
	fillKeys(c, 400)
	if got := shardCostSum(c); got != 400 {
		t.Fatalf("costSum before maintenance = %d, want 400 (fill must not evict)", got)
	}

	c.maintenance()

	var sum int64
	for i, s := range c.shards {
		if s.costSum > 80 {
			t.Fatalf("shard %d costSum = %d, want <= 80 (0.8 x per-shard budget 100)", i, s.costSum)
		}
		sum += s.costSum
	}
	if sum > 320 {
		t.Fatalf("total costSum = %d, want <= 320 (eviction must have teeth)", sum)
	}
	if got := c.totalCost.Load(); got != sum {
		t.Fatalf("totalCost = %d, want %d (conservation with shard sums)", got, sum)
	}
}

// 水位之下（heap/limit < 0.9）：不触发回收，条目原封不动。
func TestMemLimitBelowThresholdKeepsEntries(t *testing.T) {
	stub := &memStub{limit: 100, heap: 85} // 0.85 < 0.9
	c := newMemLimitTestCache(t, 1, 100, true)
	stub.install(t)
	fillKeys(c, 100)

	c.maintenance()

	if got := c.shards[0].costSum; got != 100 {
		t.Fatalf("costSum = %d, want 100 (below threshold must not evict)", got)
	}
	if got := stub.limitCalls.Load(); got != 1 {
		t.Fatalf("memLimitFn calls = %d, want 1 (probe happens, threshold gates eviction)", got)
	}
}

// MaxCost=0（不限预算）：即便 opt-in 且水位触发，memPressureEvict 也
// 直接 no-op——无预算即无"0.8×分片预算"回收目标可言。
func TestMemLimitMaxCostZeroNoOp(t *testing.T) {
	stub := &memStub{limit: 100, heap: 99}
	c := newMemLimitTestCache(t, 2, 0, true)
	stub.install(t)
	fillKeys(c, 50)

	c.maintenance()

	if got := shardCostSum(c); got != 50 {
		t.Fatalf("costSum = %d, want 50 (maxCost=0 must no-op)", got)
	}
	if got := c.totalCost.Load(); got != 50 {
		t.Fatalf("totalCost = %d, want 50", got)
	}
}

// P1-2 回归（L5 审查算术复算实锤）：MaxCost=MaxInt64（"以 MaxInt64 表达
// 不设限"是现实用户写法）时 budget/target 计算不得整数溢出。旧公式
// (maxCost+shards-1)/shards 在 maxCost 接近 MaxInt64 时加法溢出为负、
// budget*4/5 乘法溢出——shards=1/2/16 三形态 target 均 ≤ 0，使
// costSum>target 恒真：GOMEMLIMIT 压力下静默清空全缓存并以 Evicted 通知
// 刷屏。修复复用 New 的先减后除公式 (maxCost-1)/shards+1，0.8 目标改为
// budget-budget/5（先除后减）：budget/target 恒为正，小 costSum 分毫不动。
func TestMemLimitMaxInt64CostKeepsEntries(t *testing.T) {
	for _, shards := range []int{1, 2, 16} { // 审查报告实证的三种溢出形态
		t.Run(strconv.Itoa(shards)+"-shards", func(t *testing.T) {
			stub := &memStub{limit: 100, heap: 95} // 0.95 ≥ 0.9：压力回收必须触发
			c := newMemLimitTestCache(t, shards, math.MaxInt64, true)
			stub.install(t)
			fillKeys(c, 20)

			c.maintenance()

			if got := stub.limitCalls.Load(); got != 1 {
				t.Fatalf("memLimitFn calls = %d, want 1 (pressure path must be reached)", got)
			}
			if got := shardCostSum(c); got != 20 {
				t.Fatalf("costSum = %d, want 20 (MaxInt64 maxCost must yield a positive budget/target, no silent wipe)", got)
			}
			if got := c.Stats().Evictions; got != 0 {
				t.Fatalf("Evictions = %d, want 0", got)
			}
			if got := c.totalCost.Load(); got != 20 {
				t.Fatalf("totalCost = %d, want 20", got)
			}
		})
	}
}

// readGOMemLimit 必须真实读到 runtime 的 GOMEMLIMIT（钉住指标名有效性：
// 旧名 /sched/gomemlimit/bytes 在 Go 1.21+ 已移除，读错名字会落入
// MaxInt64 分支导致断言失败）。未设置时返回 math.MaxInt64。
func TestMemLimitReadGOMemLimitUsesRuntimeMetric(t *testing.T) {
	old := debug.SetMemoryLimit(123_456_789)
	defer debug.SetMemoryLimit(old)

	if got := readGOMemLimit(); got != 123_456_789 {
		t.Fatalf("readGOMemLimit() = %d, want 123456789 (metric name must resolve on this Go version)", got)
	}
	debug.SetMemoryLimit(math.MaxInt64) // 语义上的"未设置"
	if got := readGOMemLimit(); got != math.MaxInt64 {
		t.Fatalf("readGOMemLimit() with unset limit = %d, want math.MaxInt64", got)
	}
	if got := readHeapLive(); got < 0 {
		t.Fatalf("readHeapLive() = %d, want >= 0", got)
	}
}

// 两个 runtime/metrics 指标名在当前 Go 版本必须可解析（KindUint64）：
// 指标名拼错时 Read 返回 KindBad，此测试先行钉住。
func TestMemLimitMetricNamesResolve(t *testing.T) {
	for _, name := range []string{metricGOMemLimit, metricHeapLive} {
		samples := [1]metrics.Sample{{Name: name}}
		metrics.Read(samples[:])
		if kind := samples[0].Value.Kind(); kind != metrics.KindUint64 {
			t.Fatalf("metric %s kind = %v, want KindUint64 (name must exist on this Go version)", name, kind)
		}
	}
}

// P2-1 轮数封顶（ERC Wave 2）：memPressureEvict 单分片单次 pass 最多移除
// memLimitEvictCap 条——分片锁持有时长有界。修复前循环仅以 costSum ≤
// target 为终止条件（victim 耗尽/反查失败除外），cost=1 条目下轮数 =
// cost 缺口（可达 0.2×分片预算），大 MaxCost 场景单 tick 锁持有无上界
// （opt-in MemLimitAware 的 P99 塌方根因）。封顶后本 tick 未消化的缺口
// 由后续 tick 渐进收敛（maintenance 每 tick 驱动 memPressureEvict，
// GOMEMLIMIT 压力持续存在时水位差跨 tick 消化至 target）。
func TestMemLimitEvictCapBoundedPerPass(t *testing.T) {
	const maxCost = 4000                   // 单分片：budget=4000，target=3200，缺口 800 条 > cap → 封顶必触发
	stub := &memStub{limit: 100, heap: 95} // 0.95 ≥ 0.9 恒触发（跨 tick 压力持续）
	c := newMemLimitTestCache(t, 1, maxCost, true)
	stub.install(t)
	s := c.shards[0]
	// 隔离预算执法与 maintain 准入（沿用 TestMemLimitMultiShardEvictsPerShardBudget
	// 的既有手法）：填充期零淘汰，缺口完全留给 memPressureEvict 的封顶轮消化。
	s.budget = 0
	s.lists.winCap, s.lists.probCap, s.lists.protCap = 40, 800, 3200 // 总槽 4040 > 4000 → 填充零淘汰
	fillKeys(c, maxCost)                                             // costSum = 4000（cost=1）
	// 镜像生产公式（先减后除/先除后减，P1-2 溢出纪律）：
	var target int64 = maxCost - maxCost/memPressureTargetDen

	c.maintenance() // 第一 tick

	if got := c.Stats().Evictions; got > memLimitEvictCap {
		t.Fatalf("evictions in first pass = %d, want <= %d (per-shard removal cap per tick)", got, memLimitEvictCap)
	}
	if s.costSum <= target {
		t.Fatalf("costSum after first pass = %d, want > %d (cap must leave a residual gap for later ticks)", s.costSum, target)
	}

	// 跨 tick 渐进收敛：压力持续（stub 恒触发）下逐 tick 消化剩余缺口。
	// 缺口 800、每 tick 128 条 → 7 次收敛；上界 100 轮防死循环。
	for range 100 {
		if s.costSum <= target {
			break
		}
		c.maintenance()
	}
	if s.costSum != target {
		t.Fatalf("costSum after repeated ticks = %d, want exactly %d (progressive convergence to target)", s.costSum, target)
	}
	// 达标后（costSum == target 不满足 > target）再 tick 零移除。
	before := c.Stats().Evictions
	c.maintenance()
	if got := c.Stats().Evictions; got != before {
		t.Fatalf("evictions after convergence = %d, want %d (no removal once at target)", got, before)
	}
}
