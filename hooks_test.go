// T9 · removalNotifier 合约测试（standalone 构造，不经 Cache——接线归 T10）。
// 覆盖 docs/08 §3/§4 全部契约项：非阻塞有界投递、panic recover、连续熔断、
// drain 排空、超时不悬挂、幂等、值语义拷贝、goroutine 生命周期、并发守恒。

package cache

import (
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
)

// docs/08 §5 约定的 logr 消息文本（断言按消息子串计数，级别映射见实现注释）。
const (
	removedPanicMsg    = "velo/cache: OnRemoved callback panic"
	removedDisabledMsg = "velo/cache: OnRemoved disabled after repeated panics"
)

// hookLogRecorder 是并发安全的 logr 记录器：notifier 的日志由 consumer
// goroutine 写入、测试 goroutine 读取，必须加锁（cache_test.go 的
// newCapturingLogger 非并发安全，不可复用于异步场景）。
type hookLogRecorder struct {
	mu    sync.Mutex
	lines []string
}

func newHookLogRecorder() *hookLogRecorder { return &hookLogRecorder{} }

// logger 返回挂接到本记录器的 logr.Logger。
func (r *hookLogRecorder) logger() logr.Logger {
	return funcr.New(func(_, args string) {
		r.mu.Lock()
		r.lines = append(r.lines, args)
		r.mu.Unlock()
	}, funcr.Options{})
}

// count 返回包含 substr 的日志行数。
func (r *hookLogRecorder) count(substr string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, line := range r.lines {
		if strings.Contains(line, substr) {
			n++
		}
	}
	return n
}

// 内部常量契约（C0.1#6）：队列容量 1024、熔断阈值 10——编译期固定，
// 不进 Options、不对外暴露（handoff Task 9 验收：1024 容量常量断言）。
func TestRemovalNotifierInternalConstants(t *testing.T) {
	if notifyQueueCap != 1024 {
		t.Fatalf("notifyQueueCap = %d, want 1024 (docs/08 §3 OQ-1=A)", notifyQueueCap)
	}
	if notifyPanicBreaker != 10 {
		t.Fatalf("notifyPanicBreaker = %d, want 10 (docs/08 §4 N=10)", notifyPanicBreaker)
	}
}

// 非阻塞投递（docs/08 §3）：consumer 被阻塞回调占住时，灌 2×容量事件——
// 前 1024 入队、后 1024 立即丢弃并计数；全部 notify 调用总耗时 < 50ms
// （阻塞实现会在此超时，淘汰循环绝不被投递卡住）。
func TestRemovalNotifierNonBlockingDropsWhenFull(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	n := newRemovalNotifier[string, int](func(string, int, RemovalCause) {
		once.Do(func() { close(started) })
		<-release
	}, logr.Discard())
	t.Cleanup(func() {
		close(release)
		n.drainStop(5 * time.Second)
	})

	// 首条事件被 consumer 取出并阻塞在回调内：队列腾空、容量完整可用。
	n.notify("in-flight", 0, RemovalCauseDeleted)
	<-started

	begin := time.Now()
	for i := range 2 * notifyQueueCap {
		n.notify("k", i, RemovalCauseEvicted)
	}
	elapsed := time.Since(begin)

	if got := n.Dropped(); got != notifyQueueCap {
		t.Fatalf("Dropped() = %d, want %d (overflow beyond the full queue)", got, notifyQueueCap)
	}
	if elapsed > 50*time.Millisecond {
		t.Fatalf("%d notify calls took %v, want < 50ms (send must be non-blocking)",
			2*notifyQueueCap, elapsed)
	}
}

// panic recover（docs/08 §4）：回调 panic 被 recover，consumer 不终止，
// 后续事件继续投递；每次 panic 恰记录 1 条 Error；非连续 panic 不熔断。
func TestRemovalNotifierPanicRecoveredAndConsumerSurvives(t *testing.T) {
	rec := newHookLogRecorder()
	var calls atomic.Int64
	n := newRemovalNotifier[string, int](func(key string, _ int, _ RemovalCause) {
		calls.Add(1)
		if key == "boom" {
			panic("callback exploded")
		}
	}, rec.logger())

	n.notify("boom", 1, RemovalCauseEvicted)
	n.notify("after-1", 2, RemovalCauseDeleted)
	n.notify("boom", 3, RemovalCauseExpired)
	n.notify("after-2", 4, RemovalCauseReplaced)

	if !n.drainStop(5 * time.Second) {
		t.Fatal("drainStop(5s) = false; consumer must survive callback panics and drain")
	}
	if got := calls.Load(); got != 4 {
		t.Fatalf("callback calls = %d, want 4 (events after a panic must still be delivered)", got)
	}
	if got := rec.count(removedPanicMsg); got != 2 {
		t.Fatalf("panic Error logs = %d, want exactly 1 per panic (2)", got)
	}
	if got := rec.count(removedDisabledMsg); got != 0 {
		t.Fatalf("breaker logs = %d, want 0 (2 panics are below the threshold)", got)
	}
}

// 熔断（docs/08 §4）：连续 10 次 panic → 停止调用回调 + 熔断日志恰 1 次 +
// 后续事件直接丢弃；丢弃不计入 dropped（dropped 仅"队列满"语义，docs/08 §3）。
func TestRemovalNotifierBreakerTripsAfterConsecutivePanics(t *testing.T) {
	rec := newHookLogRecorder()
	var calls atomic.Int64
	n := newRemovalNotifier[int, string](func(int, string, RemovalCause) {
		calls.Add(1)
		panic("always explode")
	}, rec.logger())

	const extra = 5 // 熔断后再灌 5 条：必须直接丢弃，回调不再被调用
	for i := range notifyPanicBreaker + extra {
		n.notify(i, "v", RemovalCauseEvicted)
	}
	if !n.drainStop(5 * time.Second) {
		t.Fatal("drainStop(5s) = false, want true")
	}
	if got := calls.Load(); got != notifyPanicBreaker {
		t.Fatalf("callback calls = %d, want exactly %d (disabled after breaker trips)",
			got, notifyPanicBreaker)
	}
	if got := rec.count(removedDisabledMsg); got != 1 {
		t.Fatalf("breaker logs = %d, want exactly 1", got)
	}
	if got := rec.count(removedPanicMsg); got != notifyPanicBreaker {
		t.Fatalf("panic Error logs = %d, want %d", got, notifyPanicBreaker)
	}
	if got := n.Dropped(); got != 0 {
		t.Fatalf("Dropped() = %d, want 0 (post-breaker discards must NOT count as dropped)", got)
	}
}

// streak 清零（dispatch 验收：第 9 次 panic 后成功 1 次 → streak 清零，
// 再连续 10 次才熔断）。序列：9 panic → 1 成功 → 9 panic（仍未熔断，
// 累计 panic 已达 18 证明"连续"语义）→ 第 10 连击熔断 → 其后事件丢弃。
func TestRemovalNotifierBreakerStreakResetsOnSuccess(t *testing.T) {
	rec := newHookLogRecorder()
	var calls atomic.Int64
	n := newRemovalNotifier[int, string](func(key int, _ string, _ RemovalCause) {
		calls.Add(1)
		if key != 9 { // 仅 key=9 成功返回
			panic("explode")
		}
	}, rec.logger())

	const total = 2*notifyPanicBreaker + 2 // 22 条：20 次调用 + 2 条熔断后丢弃
	for i := range total {
		n.notify(i, "v", RemovalCauseEvicted)
	}
	if !n.drainStop(5 * time.Second) {
		t.Fatal("drainStop(5s) = false, want true")
	}
	if got, want := calls.Load(), int64(2*notifyPanicBreaker); got != want {
		t.Fatalf("callback calls = %d, want %d (9+success+10: breaker trips on the 2nd consecutive 10th)", got, want)
	}
	if got := rec.count(removedDisabledMsg); got != 1 {
		t.Fatalf("breaker logs = %d, want exactly 1", got)
	}
	if got, want := rec.count(removedPanicMsg), 2*notifyPanicBreaker-1; got != want {
		t.Fatalf("panic Error logs = %d, want %d (every call except key 9)", got, want)
	}
}

// drain 排空（docs/08 §3 Close 语义 + 注入记忆）：预灌 100 事件，consumer
// 被 gate 卡住；drainStop 必须等到全部 100 条送达且 consumer 退出才返回
// true。自证非空转：gate 在 50ms 后放行，drainStop 耗时 < 40ms 即说明
// 根本没有等待排空（假证），必须失败。
func TestRemovalNotifierDrainDeliversAllBeforeExit(t *testing.T) {
	const events = 100
	gate := make(chan struct{})
	started := make(chan struct{})
	var once sync.Once
	var received atomic.Int64
	n := newRemovalNotifier[int, int](func(int, int, RemovalCause) {
		once.Do(func() { close(started) })
		<-gate
		received.Add(1)
	}, logr.Discard())
	for i := range events {
		n.notify(i, i, RemovalCauseEvicted)
	}
	<-started // consumer 已持有第 1 条，其余 99 条滞留队列

	go func() {
		time.Sleep(50 * time.Millisecond)
		close(gate)
	}()
	begin := time.Now()
	if !n.drainStop(5 * time.Second) {
		t.Fatal("drainStop(5s) = false, want true")
	}
	elapsed := time.Since(begin)
	if elapsed < 40*time.Millisecond {
		t.Fatalf("drainStop returned after %v, want >= ~50ms (returning before the gate opens proves it never waited for the drain)", elapsed)
	}
	if got := received.Load(); got != events {
		t.Fatalf("delivered = %d, want %d (drain must deliver every queued event before exit)", got, events)
	}
}

// 超时不悬挂（注入记忆）：回调永久阻塞时 drainStop(100ms) 必须在 ~100ms
// 返回 false（而非悬挂）；释放回调后 consumer 排空退出，再次 drainStop
// （幂等）返回 true——无 goroutine 悬挂残留。
func TestRemovalNotifierDrainStopTimeoutNoHang(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{})
	n := newRemovalNotifier[int, int](func(int, int, RemovalCause) {
		close(started)
		<-release // 模拟违反 docs/08 §2 超时约束的阻塞回调
	}, logr.Discard())
	n.notify(1, 1, RemovalCauseEvicted)
	<-started

	begin := time.Now()
	if n.drainStop(100 * time.Millisecond) {
		t.Fatal("drainStop = true with a blocked callback, want false (timeout)")
	}
	elapsed := time.Since(begin)
	if elapsed < 90*time.Millisecond || elapsed > 2*time.Second {
		t.Fatalf("drainStop took %v, want a bounded ~100ms return (no hang)", elapsed)
	}

	// 释放回调：consumer 排空后自行退出；drainStop 幂等，二次调用返回 true。
	close(release)
	if !n.drainStop(5 * time.Second) {
		t.Fatal("second drainStop = false, want true after the callback is released (idempotent)")
	}
}

// drainStop 幂等（dispatch 验收：连调 2 次；含并发调用不 panic——重复
// close(queue) 必须被幂等机制吸收）。
func TestRemovalNotifierDrainStopIdempotent(t *testing.T) {
	var received atomic.Int64
	n := newRemovalNotifier[int, int](func(int, int, RemovalCause) {
		received.Add(1)
	}, logr.Discard())
	for i := range 10 {
		n.notify(i, i, RemovalCauseDeleted)
	}
	if !n.drainStop(5 * time.Second) {
		t.Fatal("first drainStop = false, want true")
	}
	if !n.drainStop(time.Second) {
		t.Fatal("second drainStop = false, want true (idempotent)")
	}
	if !n.drainStop(0) {
		t.Fatal("drainStop(0) after completion = false, want true (done fast-path)")
	}
	if got := received.Load(); got != 10 {
		t.Fatalf("received = %d, want 10", got)
	}

	// 并发 drainStop：4 个 goroutine 同时调用不得 panic（close 竞争被吸收）。
	n2 := newRemovalNotifier[int, int](func(int, int, RemovalCause) {}, logr.Discard())
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start // 同步起跑：真正并发
			n2.drainStop(time.Second)
		}()
	}
	close(start)
	wg.Wait()
}

// removalEvent 值语义（docs/08 §3：事件持值拷贝、禁止对 value 取指针）：
// 结构体赋值即完整独立拷贝。
func TestRemovalEventValueSemantics(t *testing.T) {
	e := removalEvent[string, int]{key: "k", value: 7, cause: RemovalCauseExpired}
	cp := e
	e.key, e.value, e.cause = "other", 8, RemovalCauseDeleted
	if cp.key != "k" || cp.value != 7 || cp.cause != RemovalCauseExpired {
		t.Fatalf("copy = %+v, want {k 7 expired} (removalEvent must be value-typed)", cp)
	}
}

// 投递拷贝断言（dispatch 验收：投递后修改原变量不影响事件）：notify 入队
// 时即完成值拷贝，其后改写调用方变量对已入队事件不可见。
func TestRemovalNotifierValueCopyAtNotify(t *testing.T) {
	type box struct {
		name string
		num  int
	}
	got := make(chan box, 1)
	n := newRemovalNotifier[string, box](func(_ string, v box, _ RemovalCause) {
		got <- v
	}, logr.Discard())

	v := box{name: "original", num: 1}
	n.notify("k", v, RemovalCauseReplaced)
	v.name = "mutated" // 投递后改写原变量：不得影响已入队事件
	v.num = 99

	select {
	case received := <-got:
		if received.name != "original" || received.num != 1 {
			t.Fatalf("callback got %+v, want the snapshot taken at notify time {original 1}", received)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the event delivery")
	}
	if !n.drainStop(5 * time.Second) {
		t.Fatal("drainStop = false, want true")
	}
}

// goroutineBaseline 返回计数静默后的 goroutine 基线，供 base+N 绝对计数断言
// 使用。竞态根因（注入记忆 goroutine-spawn-stack-count-race）：goroutine 退出
// 时的计数摘除（runtime allgremove）异步滞后于 close(done)/doneCh 等同步凭据——
// 前一测试 drainStop/shutdown 返回 true 后，"垂死残留"可能仍被 NumGoroutine
// 计入；此刻捕获 base 会把残留算进基线，其随后摘除使 base+N 断言永不可达
// （实测偶发 FAIL：consumer did not spawn: NumGoroutine = 3, base = 3——稳态
// 基线本应为 2，多出的 1 即前一测试 drainStop 后的垂死 consumer）。
// 判稳：间隔 10ms 连续两次读数相等（摘除滞后为微秒级，远小于读数间隔）；
// 轮询回落、非固定 sleep 断言（AGENTS.md 并发测试纪律）。
func goroutineBaseline(t *testing.T) int {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	prev := runtime.NumGoroutine()
	for {
		time.Sleep(10 * time.Millisecond)
		cur := runtime.NumGoroutine()
		if cur == prev {
			return cur
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutine count did not stabilize within 2s before baseline capture (NumGoroutine = %d)", cur)
		}
		prev = cur
	}
}

// goroutine 生命周期（handoff 验收：nil 回调零 goroutine——不调
// newRemovalNotifier 时基线不变；构造恰好 +1 consumer；drainStop 归零）。
func TestRemovalNotifierGoroutineLifecycle(t *testing.T) {
	// base 于任何 spawn 之前的静默点捕获：垂死残留的计数摘除会污染绝对基线。
	base := goroutineBaseline(t)

	// T9 不装配：未设置 OnRemoved 构造的 Cache 不持有 notifier，
	// Close 后 goroutine 回落基线（仅 janitor 曾存在）。
	c := New[string, string](Options[string, string]{Shards: 2})
	if c.notifier != nil {
		t.Fatal("notifier must be nil before T10 wiring")
	}
	c.Close()
	if !waitFor(func() bool { return runtime.NumGoroutine() <= base }, 2*time.Second) {
		t.Fatalf("NumGoroutine = %d after Close, want <= base %d", runtime.NumGoroutine(), base)
	}

	// 构造 notifier：恰好启动 1 个 consumer goroutine。
	n := newRemovalNotifier[int, int](func(int, int, RemovalCause) {}, logr.Discard())
	if !waitFor(func() bool { return runtime.NumGoroutine() >= base+1 }, 2*time.Second) {
		t.Fatalf("consumer did not spawn: NumGoroutine = %d, base = %d", runtime.NumGoroutine(), base)
	}
	if !n.drainStop(5 * time.Second) {
		t.Fatal("drainStop = false, want true")
	}
	if !waitFor(func() bool { return runtime.NumGoroutine() <= base }, 2*time.Second) {
		t.Fatalf("NumGoroutine = %d after drainStop, want <= base %d (consumer must exit, no leak)",
			runtime.NumGoroutine(), base)
	}
}

// 并发投递守恒（注入记忆：WaitGroup 同步起跑、真正并发；-race 门禁下
// 验证 select+default 非阻塞投递无事件下落不明）：送达 + 丢弃 == 灌入总数。
func TestRemovalNotifierConcurrentNotifyNoLostEvents(t *testing.T) {
	var received atomic.Int64
	n := newRemovalNotifier[int, int](func(int, int, RemovalCause) {
		received.Add(1)
	}, logr.Discard())

	const goroutines, perGoroutine = 8, 500
	var wg sync.WaitGroup
	start := make(chan struct{})
	for g := range goroutines {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			for i := range perGoroutine {
				n.notify(id*perGoroutine+i, i, RemovalCauseEvicted)
			}
		}(g)
	}
	close(start)
	wg.Wait()

	if !n.drainStop(10 * time.Second) {
		t.Fatal("drainStop(10s) = false, want true")
	}
	if got, want := received.Load()+n.Dropped(), int64(goroutines*perGoroutine); got != want {
		t.Fatalf("received + dropped = %d, want %d (every notify must be either delivered or counted dropped)", got, want)
	}
}
