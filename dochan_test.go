package cache

// dochan_test.go 钉住 GetOrLoad waiter ctx 独立化改造（group.Do → group.DoChan）的契约：
//
//   - 每个调用方（含 leader）对 singleflight 结果通道与自身 ctx 做 select；
//     ctx 先到 → 返回 (零值, ctx.Err())，不计 loadErr、不触发 OnLoadError
//     （取消是本调用方自己的决定，不是回源失败）；
//   - leader ctx 取消后 Loader 继续执行到底（leader 的 ctx 仍驱动 fn），
//     成功结果仍写回缓存（后续 Get 命中）；
//   - waiter 提前离开不泄漏：DoChan 的结果通道由 singleflight 负责发送
//     （缓冲 1），无接收者时结果被丢弃（x/sync 既有契约）；
//   - Loader panic：singleflight 在分离 goroutine 中不可恢复地重放 panic，
//     整个进程崩溃，任何调用方无法 recover、收不到结果；
//   - Loader runtime.Goexit：仅执行 Loader 的 singleflight 内部 goroutine
//     终止（键照常清理，后续调用重新回源）；不发送任何结果，调用方按
//     自身 ctx 继续。
//
// panic/Goexit 传播行为随 x/sync 版本实现而异；本文件断言以 go.mod 锁定
// 的 v0.25.0 实测为准，升级 x/sync 时必须重跑本文件并复核 loader.go 契约注释。

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// ---------- 取消语义 ----------

// leader ctx 取消不殃及 waiter：Loader 阻塞期间取消 leader，
// leader 在 Loader 返回前即经自身 ctx 提前返回 (零值, context.Canceled)；
// 其余 waiter 不受影响、在 Loader 放行后拿到成功值；Loader 恰执行一次，
// 成功结果仍写回缓存（后续 Get 命中）且 loadOK 恰计 1 次——leader 取消
// 不影响 fn 执行到底。
func TestGetOrLoadLeaderCancelDoesNotAffectWaiters(t *testing.T) {
	ldr := newBlockingLoader[string, string]("shared-value", nil)
	var hookCalls atomic.Int64
	c := New[string, string](Options[string, string]{
		Shards:      4,
		Loader:      ldr.Fn,
		OnLoadError: func(_ string, _ error) { hookCalls.Add(1) },
	})
	t.Cleanup(func() { ldr.Released(); c.Close() })

	type outcome struct {
		v   string
		err error
	}
	leaderCtx, cancelLeader := context.WithCancel(context.Background())
	defer cancelLeader()
	leaderCh := make(chan outcome, 1)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		v, err := c.GetOrLoad(leaderCtx, "hot-key")
		leaderCh <- outcome{v, err}
	}()
	<-ldr.started // leader 已触发回源（fn 开始执行）

	const waiters = 3
	waiterChs := make([]chan outcome, waiters)
	for i := range waiters {
		waiterChs[i] = make(chan outcome, 1)
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			v, err := c.GetOrLoad(context.Background(), "hot-key")
			waiterChs[i] <- outcome{v, err}
		}(i)
	}
	time.Sleep(200 * time.Millisecond) // waiter 合流窗口

	cancelLeader()
	// leader 必须在 Loader 仍阻塞时经自身 ctx 提前返回。
	select {
	case got := <-leaderCh:
		require.ErrorIs(t, got.err, context.Canceled, "leader err: own ctx governs return")
		require.Equal(t, "", got.v, "leader value must be the zero value on ctx cancel")
	case <-time.After(2 * time.Second):
		require.Fail(t, "leader must return ctx.Err() while Loader is still blocked (old Do form: leader stuck inside Do until Loader returns)")
	}

	ldr.Released()
	wg.Wait()
	for i := range waiters {
		got := <-waiterChs[i]
		require.NoError(t, got.err, "waiter %d err: leader cancel must not affect waiters", i)
		require.Equal(t, "shared-value", got.v, "waiter %d value", i)
	}
	require.Equal(t, int64(1), ldr.calls.Load(), "Loader calls must be exactly 1 (singleflight dedup)")
	// 写回仍发生：leader 提前离场不影响 fn 执行到底 + Set 写回。
	v, ok := c.Get("hot-key")
	require.True(t, ok, "after leader cancel + load success the value must be written back")
	require.Equal(t, "shared-value", v, "written-back value")
	st := c.Stats()
	require.Equal(t, int64(1), st.LoadSuccesses, "LoadSuccesses must be counted once inside fn")
	require.Equal(t, int64(0), st.LoadErrors, "cancel is not a load failure")
	require.Equal(t, int64(0), hookCalls.Load(), "OnLoadError must not fire on cancel")
}

// waiter ctx 取消隔离：单个 waiter 取消 → 仅该 waiter 在
// Loader 仍阻塞时返回 (零值, context.Canceled)；leader 与留守 waiter 不受
// 影响、拿到成功值；Loader 恰执行一次；loadErr/OnLoadError 零触发（取消
// 路径不计失败）。
func TestGetOrLoadWaiterCancelIsolated(t *testing.T) {
	ldr := newBlockingLoader[string, string]("shared-value", nil)
	var hookCalls atomic.Int64
	c := New[string, string](Options[string, string]{
		Shards:      4,
		Loader:      ldr.Fn,
		OnLoadError: func(_ string, _ error) { hookCalls.Add(1) },
	})
	t.Cleanup(func() { ldr.Released(); c.Close() })

	type outcome struct {
		v   string
		err error
	}
	leaderCh := make(chan outcome, 1)
	cancelCh := make(chan outcome, 1)
	stayCh := make(chan outcome, 1)
	cancelCtx, cancelWaiter := context.WithCancel(context.Background())
	defer cancelWaiter()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() { // leader
		defer wg.Done()
		v, err := c.GetOrLoad(context.Background(), "hot-key")
		leaderCh <- outcome{v, err}
	}()
	<-ldr.started
	wg.Add(1)
	go func() { // 将被取消的 waiter
		defer wg.Done()
		v, err := c.GetOrLoad(cancelCtx, "hot-key")
		cancelCh <- outcome{v, err}
	}()
	wg.Add(1)
	go func() { // 留守 waiter
		defer wg.Done()
		v, err := c.GetOrLoad(context.Background(), "hot-key")
		stayCh <- outcome{v, err}
	}()
	time.Sleep(200 * time.Millisecond) // 合流窗口

	cancelWaiter()
	// 被取消的 waiter 必须在 Loader 仍阻塞时返回自身 ctx.Err()。
	select {
	case got := <-cancelCh:
		require.ErrorIs(t, got.err, context.Canceled, "cancelled waiter err")
		require.Equal(t, "", got.v, "cancelled waiter value must be the zero value")
	case <-time.After(2 * time.Second):
		require.Fail(t, "cancelled waiter must return ctx.Err() while Loader is still blocked (old Do form: waiter stuck inside Do, cancel ineffective)")
	}

	ldr.Released()
	wg.Wait()
	check := func(who string, got outcome) {
		t.Helper()
		require.NoError(t, got.err, "%s err: waiter cancel must not affect others", who)
		require.Equal(t, "shared-value", got.v, "%s value", who)
	}
	check("leader", <-leaderCh)
	check("staying waiter", <-stayCh)
	require.Equal(t, int64(1), ldr.calls.Load(), "Loader calls must be exactly 1")
	st := c.Stats()
	require.Equal(t, int64(1), st.LoadSuccesses, "LoadSuccesses")
	require.Equal(t, int64(0), st.LoadErrors, "cancel path must not count as load failure")
	require.Equal(t, int64(0), hookCalls.Load(), "cancel path must not fire the hook")
	v, ok := c.Get("hot-key")
	require.True(t, ok, "after load success the value must be cached")
	require.Equal(t, "shared-value", v, "cached value")
}

// 合并语义不变 + 计数口径原样：DoChan 形态下每个调用方各收
// 一份 Result，但 loadOK 仍只在 fn 内恰计 1 次、loadErr/OnLoadError 仍按
// "收到 error 的调用方"各计一次——既有口径在形态改造后原样保持。
func TestGetOrLoadLoaderRunsOnceUnderDoChan(t *testing.T) {
	t.Run("success-counted-once", func(t *testing.T) {
		ldr := newBlockingLoader[string, string]("shared-value", nil)
		var hookCalls atomic.Int64
		c := New[string, string](Options[string, string]{
			Shards:      4,
			Loader:      ldr.Fn,
			OnLoadError: func(_ string, _ error) { hookCalls.Add(1) },
		})
		t.Cleanup(func() { ldr.Released(); c.Close() })

		const callers = 8
		var wg sync.WaitGroup
		results := make([]string, callers)
		errs := make([]error, callers)
		wg.Add(1)
		go func() { // 首个调用方触发回源
			defer wg.Done()
			results[0], errs[0] = c.GetOrLoad(context.Background(), "hot-key")
		}()
		<-ldr.started
		for i := 1; i < callers; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				results[i], errs[i] = c.GetOrLoad(context.Background(), "hot-key")
			}(i)
		}
		time.Sleep(200 * time.Millisecond) // 合流窗口
		ldr.Released()
		wg.Wait()

		require.Equal(t, int64(1), ldr.calls.Load(), "Loader calls must be exactly 1 (dedup unchanged under DoChan)")
		for i := range callers {
			require.NoError(t, errs[i], "caller %d err", i)
			require.Equal(t, "shared-value", results[i], "caller %d value", i)
		}
		st := c.Stats()
		require.Equal(t, int64(1), st.LoadSuccesses, "per-load, not per-received-Result")
		require.Equal(t, int64(0), st.LoadErrors, "LoadErrors")
		require.Equal(t, int64(0), hookCalls.Load(), "OnLoadError calls")
		v, ok := c.Get("hot-key")
		require.True(t, ok, "after load the value must be cached")
		require.Equal(t, "shared-value", v, "cached value")
	})

	t.Run("failure-counted-per-caller", func(t *testing.T) {
		errBoom := errors.New("upstream exploded")
		ldr := newBlockingLoader[string, string]("", errBoom)
		var hookCalls atomic.Int64
		c := New[string, string](Options[string, string]{
			Shards:      4,
			Loader:      ldr.Fn,
			OnLoadError: func(_ string, _ error) { hookCalls.Add(1) },
		})
		t.Cleanup(func() { ldr.Released(); c.Close() })

		const callers = 3
		var wg sync.WaitGroup
		errs := make([]error, callers)
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, errs[0] = c.GetOrLoad(context.Background(), "fail-key")
		}()
		<-ldr.started
		for i := 1; i < callers; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				_, errs[i] = c.GetOrLoad(context.Background(), "fail-key")
			}(i)
		}
		time.Sleep(200 * time.Millisecond) // 合流窗口
		ldr.Released()
		wg.Wait()

		require.Equal(t, int64(1), ldr.calls.Load(), "Loader calls must be exactly 1")
		for i := range callers {
			require.Same(t, errBoom, errs[i], "caller %d err must be the original value verbatim (no wrapping)", i)
		}
		st := c.Stats()
		require.Equal(t, int64(callers), st.LoadErrors, "once per caller receiving the error")
		require.Equal(t, int64(callers), hookCalls.Load(), "OnLoadError once per caller")
		require.Equal(t, int64(0), st.LoadSuccesses, "LoadSuccesses")
		_, ok := c.Get("fail-key")
		require.False(t, ok, "failed load must not populate cache")
	})
}

// ---------- panic/Goexit 行为钉住（x/sync v0.25.0 实测） ----------

// veloLoaderPanicChildEnv 标记子进程模式：值为合流调用方数。父进程经
// assertLoaderPanicCrashesProcess 重新执行本测试二进制并设置该变量，
// 子进程内触发 Loader panic（进程级崩溃无法在主测试进程内观测）。
const veloLoaderPanicChildEnv = "VELO_TEST_LOADER_PANIC_CHILD"

// Loader panic 传播钉住：x/sync v0.25.0 DoChan 形态下 fn panic 不向任何
// 调用方 re-panic——singleflight 在分离 goroutine 中不可恢复地重放，
// 整个进程以退出码 2 崩溃；调用方收不到结果（结果通道永不送达）、无法
// recover；即使调用方已按自身 ctx 提前离场，崩溃仍发生。旧 Do 形态
// 「包装后 re-panic 给全部调用方（各自可 recover）」契约已废止。
// OnLoadError 不触发：panic 不是「返回 error」，且崩溃先于一切返回路径。
// 多调用方范围对照见 loader_test.go TestLoaderPanicCrashesProcessForAllCallers。
func TestGetOrLoadLoaderPanicPropagationPinned(t *testing.T) {
	if n := os.Getenv(veloLoaderPanicChildEnv); n != "" {
		callers, err := strconv.Atoi(n)
		if err != nil {
			fmt.Fprintf(os.Stderr, "BAD-ENV %s=%q: %v\n", veloLoaderPanicChildEnv, n, err)
			os.Exit(9)
		}
		loaderPanicChildBody(callers)
		return // 不可达：childBody 必以进程崩溃或显式退出码终结
	}
	assertLoaderPanicCrashesProcess(t, 1)
}

// loaderPanicChildBody 是子进程体：callers 个调用方合流后放行 panic
// 阻塞 Loader。DoChan 形态：进程在 Released 后即刻崩溃，函数不会走完；
// Do 形态（对照）：调用方在自身 goroutine 内 recover 到包装 panic →
// 打印 RECOVERED-IN-CALLER 标记并以退出码 3 结束（父进程据此判定旧
// 行为仍在、钉住失败）。
func loaderPanicChildBody(callers int) {
	ldr := newBlockingLoader[string, string]("", nil)
	ldr.panicV = "loader exploded"
	c := New[string, string](Options[string, string]{Shards: 2, Loader: ldr.Fn})

	recoveredCh := make(chan int, callers)
	for i := range callers {
		go func(i int) {
			defer func() {
				if r := recover(); r != nil {
					recoveredCh <- i
				}
			}()
			_, _ = c.GetOrLoad(context.Background(), "panic-key")
		}(i)
	}
	<-ldr.started
	time.Sleep(200 * time.Millisecond) // 合流窗口
	ldr.Released()
	select {
	case i := <-recoveredCh:
		fmt.Fprintf(os.Stderr, "RECOVERED-IN-CALLER: caller %d recovered the panic (old Do-form behavior)\n", i)
		os.Exit(3)
	case <-time.After(10 * time.Second):
		fmt.Fprintln(os.Stderr, "TIMEOUT-NO-CRASH-NO-RECOVER")
		os.Exit(4)
	}
}

// assertLoaderPanicCrashesProcess 在父进程中执行子进程崩溃钉住断言：
// 退出码 2（Go runtime panic 崩溃）、输出含原始 panic 值（singleflight
// panicError 保留）、且不含任何「调用方 recover / 收到结果 / 超时」标记。
func assertLoaderPanicCrashesProcess(t *testing.T, callers int) {
	t.Helper()
	cmd := exec.Command(os.Args[0],
		"-test.run=^TestGetOrLoadLoaderPanicPropagationPinned$",
		"-test.timeout=120s")
	cmd.Env = append(os.Environ(), veloLoaderPanicChildEnv+"="+strconv.Itoa(callers))
	out, err := cmd.CombinedOutput()
	output := string(out)
	require.Error(t, err, "child process must crash (unrecoverable re-panic in a detached goroutine), but exited 0; output:\n%s", output)
	var ee *exec.ExitError
	require.ErrorAs(t, err, &ee, "child exit error (%T) must be *exec.ExitError from a panic crash", err)
	code := ee.ExitCode()
	require.Equal(t, 2, code, "child exit code must be 2 (Go runtime panic crash; 3 = caller recovered, 4 = no crash no recover); output:\n%s", output)
	for _, marker := range []string{"panic:", "loader exploded"} {
		require.Contains(t, output, marker, "original panic value must be preserved by singleflight panicError; child output:\n%s", output)
	}
	for _, marker := range []string{"RECOVERED-IN-CALLER", "TIMEOUT-NO-CRASH-NO-RECOVER"} {
		require.NotContains(t, output, marker, "under DoChan no caller can recover, and the no-crash timeout path must not be hit; child output:\n%s", output)
	}
}

// Loader runtime.Goexit 契约钉住：fn 内 Goexit（模拟 t.Fatal 误入 loader）时——
// ① 执行 Loader 的 singleflight 内部 goroutine 终止；
// ② 结果通道永不送达（调用方持续阻塞，不会收到任何值）；
// ③ 调用方按自身 ctx 继续：取消后返回 (零值, ctx.Err())；
// ④ Goexit ≠ 返回 error：loadErr/OnLoadError/loadOK 全零；
// ⑤ 键照常清理：同键后续调用触发全新回源（group 未被毒化）。
// 旧 Do 形态「全体调用方 goroutine 一并终止」契约已废止——DoChan 下
// fn 在 singleflight 内部 goroutine 执行，调用方 goroutine 不再被 Goexit 波及。
func TestGetOrLoadGoexitContractPinned(t *testing.T) {
	entered := make(chan struct{})
	var calls, hookCalls atomic.Int64
	c := New[string, string](Options[string, string]{
		Shards: 2,
		Loader: func(_ context.Context, _ string) (string, error) {
			if calls.Add(1) == 1 {
				close(entered)
				runtime.Goexit() // 首次调用：模拟 t.Fatal 误入 loader
			}
			return "fresh-value", nil
		},
		OnLoadError: func(_ string, _ error) { hookCalls.Add(1) },
	})
	t.Cleanup(c.Close)

	base := goroutineBaseline(t) // New 之后捕获（janitor 已计入基线）
	callerCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	type outcome struct {
		v   string
		err error
	}
	resCh := make(chan outcome, 1)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		v, err := c.GetOrLoad(callerCtx, "goexit-key")
		resCh <- outcome{v, err}
	}()
	<-entered // Loader 已进入，即将 Goexit

	// ① 执行 Loader 的内部 goroutine 终止。
	exited := waitFor(func() bool { return runtime.NumGoroutine() <= base+1 }, 5*time.Second)
	require.True(t, exited, "NumGoroutine = %d, want <= %d (the singleflight-internal goroutine running the Loader must exit after Goexit)", runtime.NumGoroutine(), base+1)
	// ② 无任何结果送达。
	select {
	case got := <-resCh:
		require.Failf(t, "caller must not receive any result after Loader Goexit", "got (%q, %v)", got.v, got.err)
	case <-time.After(300 * time.Millisecond):
	}
	// ③ 调用方按自身 ctx 继续：取消后返回 (零值, ctx.Err())。
	cancel()
	wg.Wait()
	select {
	case got := <-resCh:
		require.ErrorIs(t, got.err, context.Canceled, "caller err: own ctx governs return after Loader Goexit")
		require.Equal(t, "", got.v, "caller value must be the zero value")
	default:
		require.Fail(t, "caller must return (zero, ctx.Err()) via its own ctx after Loader Goexit (old Do form: the caller goroutine itself was terminated by Goexit and never returns)")
	}
	// ④ Goexit 不是「返回 error」也不是成功：三个计数全零。
	st := c.Stats()
	require.Equal(t, int64(0), st.LoadErrors, "Goexit is neither a load error nor a success")
	require.Equal(t, int64(0), st.LoadSuccesses, "Goexit is neither a load error nor a success")
	require.Equal(t, int64(0), hookCalls.Load(), "OnLoadError must not fire on Goexit")
	// ⑤ 键已清理：同键第二次调用触发全新回源并成功写回。
	v, err := c.GetOrLoad(context.Background(), "goexit-key")
	require.NoError(t, err, "group must not be poisoned by Goexit")
	require.Equal(t, "fresh-value", v, "second GetOrLoad value")
	require.Equal(t, int64(2), calls.Load(), "Goexit run + fresh run")
	got, ok := c.Get("goexit-key")
	require.True(t, ok, "after fresh load the value must be cached")
	require.Equal(t, "fresh-value", got, "cached value")
	require.Equal(t, int64(1), c.Stats().LoadSuccesses, "fresh run counted")
}

// ---------- 泄漏白盒 ----------

// 提前离场不泄漏：waiter 经 ctx 提前离场（其缓冲结果通道
// 稍后送达、无接收者）与全体调用方离场（fn 仍执行到底并写回）两轮场景
// 后，NumGoroutine 回落基线——singleflight 内部 goroutine 退出、DoChan
// 通道无接收者不产生任何滞留；写回与 loadOK 计数不受离场影响。
func TestGetOrLoadNoGoroutineLeakWhitebox(t *testing.T) {
	t.Run("waiter-leaves-early", func(t *testing.T) {
		ldr := newBlockingLoader[string, string]("v1", nil)
		c := New[string, string](Options[string, string]{Shards: 2, Loader: ldr.Fn})
		t.Cleanup(func() { ldr.Released(); c.Close() })
		base := goroutineBaseline(t)

		leaverCtx, cancelLeaver := context.WithCancel(context.Background())
		defer cancelLeaver()
		type outcome struct {
			v   string
			err error
		}
		leaverCh := make(chan outcome, 1)
		stayerCh := make(chan outcome, 1)
		var wg sync.WaitGroup
		wg.Add(1)
		go func() { // leader（留守）
			defer wg.Done()
			v, err := c.GetOrLoad(context.Background(), "leak-key")
			stayerCh <- outcome{v, err}
		}()
		<-ldr.started
		wg.Add(1)
		go func() { // 提前离场的 waiter
			defer wg.Done()
			v, err := c.GetOrLoad(leaverCtx, "leak-key")
			leaverCh <- outcome{v, err}
		}()
		time.Sleep(200 * time.Millisecond) // 合流窗口
		cancelLeaver()
		select {
		case got := <-leaverCh:
			require.ErrorIs(t, got.err, context.Canceled, "leaver err")
		case <-time.After(2 * time.Second):
			require.Fail(t, "leaving waiter must return ctx.Err() while Loader is still blocked")
		}
		ldr.Released()
		wg.Wait()
		got := <-stayerCh
		require.NoError(t, got.err, "staying leader err")
		require.Equal(t, "v1", got.v, "staying leader value")
		// 离场者的缓冲通道稍后被 singleflight 送达且无接收者——不得滞留任何 goroutine。
		settled := waitFor(func() bool { return runtime.NumGoroutine() <= base }, 5*time.Second)
		require.True(t, settled, "NumGoroutine = %d, want <= base %d (early-leaving waiter must not leak)", runtime.NumGoroutine(), base)
	})

	t.Run("all-callers-leave", func(t *testing.T) {
		ldr := newBlockingLoader[string, string]("v2", nil)
		c := New[string, string](Options[string, string]{Shards: 2, Loader: ldr.Fn})
		t.Cleanup(func() { ldr.Released(); c.Close() })
		base := goroutineBaseline(t)

		ctx, cancelAll := context.WithCancel(context.Background())
		defer cancelAll()
		const callers = 2
		var wg sync.WaitGroup
		errs := make([]error, callers)
		for i := range callers {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				_, errs[i] = c.GetOrLoad(ctx, "abandon-key")
			}(i)
		}
		<-ldr.started
		time.Sleep(200 * time.Millisecond) // 合流窗口
		cancelAll()
		// 全体调用方必须在 Loader 仍阻塞时经自身 ctx 返回。
		allDone := make(chan struct{})
		go func() { wg.Wait(); close(allDone) }()
		select {
		case <-allDone:
		case <-time.After(2 * time.Second):
			require.Fail(t, "all callers must return via own ctx while Loader is still blocked (old Do form: callers stuck inside Do, cancel ineffective)")
		}
		for i := range callers {
			require.ErrorIs(t, errs[i], context.Canceled, "caller %d err", i)
		}
		ldr.Released() // fn 在无接收者状态下执行到底
		written := waitFor(func() bool { _, ok := c.Get("abandon-key"); return ok }, 5*time.Second)
		require.True(t, written, "load result must still be written back to the cache after all callers left")
		settled := waitFor(func() bool { return runtime.NumGoroutine() <= base }, 5*time.Second)
		require.True(t, settled, "NumGoroutine = %d, want <= base %d (abandoned load must not leak the singleflight goroutine)", runtime.NumGoroutine(), base)
		require.Equal(t, int64(1), c.Stats().LoadSuccesses, "counted inside fn regardless of receivers")
	})
}
