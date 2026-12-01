// 共享测试原语（docs/10 §1 可测试性）。使用方：Task 5 通过 c.now = fc.Now
// 接入 fakeClock；Task 6 的 H1 门禁以 Zipf 0.8/0.9/1.0/1.2 采样 zipfStream；
// 零分配 NFR 断言统一经由 assertNoAllocs。

package cache

import (
	"math"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeClock 是确定性、竞态安全的假 UnixNano 时钟源；其 Now 方法匹配
// 可注入的 now func() int64 接缝（无需真实 sleep）。
type fakeClock struct {
	nanos atomic.Int64
}

// newFakeClock 返回一个从给定 UnixNano 值起始的 fakeClock。
func newFakeClock(start int64) *fakeClock {
	fc := &fakeClock{}
	fc.nanos.Store(start)
	return fc
}

// Now 返回当前的假 UnixNano 时间。
func (f *fakeClock) Now() int64 { return f.nanos.Load() }

// Advance 以原子方式将 d 累加到时钟；并发调用方下安全。
func (f *fakeClock) Advance(d time.Duration) { f.nanos.Add(int64(d)) }

// Set 以原子方式将时钟覆写为 UnixNano 值 v。
func (f *fakeClock) Set(v int64) { f.nanos.Store(v) }

// zipfStream 在 [1, population] 上生成可复现的 Zipf 键流，P(k) 正比于
// k^-s。math/rand.NewZipf 拒绝 s <= 1，而 H1 门禁需要 s = 0.8/0.9/1.0/1.2，
// 因此采样经由预计算的逆 CDF（每键 8 字节）。非并发安全：每个 goroutine
// 须使用独立实例。
type zipfStream struct {
	rnd *rand.Rand
	cdf []float64 // cdf[k-1] = P(key <= k)；cdf[len-1] 严格等于 1.0
}

// newZipfStream 返回以 seed 播种的键流；相同种子产生相同序列。
// population 个键需要 O(population) 的内存与构建时间。
func newZipfStream(seed int64, s float64, population uint64) *zipfStream {
	cdf := make([]float64, population)
	total := 0.0
	for k := range cdf {
		total += math.Pow(float64(k+1), -s)
		cdf[k] = total
	}
	for k := range cdf {
		cdf[k] /= total
	}
	return &zipfStream{rnd: rand.New(rand.NewSource(seed)), cdf: cdf}
}

// Next 返回 [1, population] 中的下一个键。Float64 取值位于 [0, 1) 且
// cdf[len-1] == 1.0，因此搜索下标恒有效。
func (z *zipfStream) Next() uint64 {
	return uint64(sort.SearchFloat64s(z.cdf, z.rnd.Float64())) + 1
}

// assertNoAllocs 在 f 平均存在内存分配时使测试失败，借助
// testing.AllocsPerRun（100 轮）强制执行零分配 NFR（docs/10 §5）。
func assertNoAllocs(t *testing.T, f func()) {
	t.Helper()
	if avg := testing.AllocsPerRun(100, f); avg != 0 {
		t.Fatalf("assertNoAllocs: got %v allocs/op, want 0", avg)
	}
}

func TestFakeClock(t *testing.T) {
	fc := newFakeClock(1_000)
	if got := fc.Now(); got != 1_000 {
		t.Fatalf("Now() = %d, want 1000", got)
	}
	fc.Advance(2 * time.Second)
	if got, want := fc.Now(), int64(1_000+2*time.Second); got != want {
		t.Fatalf("after Advance(2s): Now() = %d, want %d", got, want)
	}
	fc.Set(42)
	if got := fc.Now(); got != 42 {
		t.Fatalf("after Set(42): Now() = %d, want 42", got)
	}

	// 并发 Advance 必须无竞态且不丢失任何更新。
	const goroutines, advances = 8, 5_000
	var wg sync.WaitGroup
	for range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range advances {
				fc.Advance(time.Nanosecond)
			}
		}()
	}
	wg.Wait()
	if got, want := fc.Now(), int64(42+goroutines*advances); got != want {
		t.Fatalf("after concurrent Advance: Now() = %d, want %d", got, want)
	}
}

func TestZipfStream(t *testing.T) {
	const population = uint64(10_000)

	// 相同种子必须产生完全相同的序列：可复现性是 T6 H1 命中率门禁
	// 有意义的前提。
	a, b := newZipfStream(42, 1.0, population), newZipfStream(42, 1.0, population)
	for i := range 1_000 {
		if x, y := a.Next(), b.Next(); x != y {
			t.Fatalf("sample %d diverged between same-seed streams: %d != %d", i, x, y)
		}
	}

	// s=1.0 时的偏斜度：最热的 1% 键（population/100）必须占到采样的
	// >=30%；截断调和级数预测约为 53%。
	z := newZipfStream(7, 1.0, population)
	const samples = 200_000
	hot := 0
	for range samples {
		k := z.Next()
		if k < 1 || k > population {
			t.Fatalf("Next() = %d, out of range [1, %d]", k, population)
		}
		if k <= population/100 {
			hot++
		}
	}
	if share := float64(hot) / samples; share < 0.30 {
		t.Fatalf("top-1%% key share = %.4f, want >= 0.30", share)
	}
}

func TestAssertNoAllocs(t *testing.T) {
	// 正向路径：假时钟操作会被注入缓存热路径（c.now = fc.Now），
	// 其自身必须零分配。
	fc := newFakeClock(0)
	assertNoAllocs(t, func() {
		fc.Advance(time.Nanosecond)
		_ = fc.Now()
	})

	// 反向自检：检测器必须能抓到一个已知会分配的函数，否则所有零分配
	// 断言都形同虚设。`_ = new(int)` 会被优化掉（实测 0 allocs/run）；
	// 经由被捕获的指针进行存储则强制产生 1 alloc/run。
	var escaped *int
	if avg := testing.AllocsPerRun(100, func() { escaped = new(int) }); avg == 0 {
		t.Fatal("AllocsPerRun reported 0 allocs for a known allocating func; detector is blind")
	}
	_ = escaped
}
