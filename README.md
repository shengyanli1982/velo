[![Go Report Card](https://goreportcard.com/badge/github.com/shengyanli1982/velo)](https://goreportcard.com/report/github.com/shengyanli1982/velo)
[![Go Reference](https://pkg.go.dev/badge/github.com/shengyanli1982/velo.svg)](https://pkg.go.dev/github.com/shengyanli1982/velo)
[![Ask DeepWiki](https://deepwiki.com/badge.svg)](https://deepwiki.com/shengyanli1982/velo)

# velo

velo is a high-performance, generics-based in-memory cache library for Go, built for read-heavy workloads. `Cache[K comparable, V any]` is centered on W-TinyLFU frequency-aware eviction, with a zero-allocation Get hit path (~64ns, 0 allocs/op for string keys). The data layout is tuned for the Go 1.26 Green Tea GC, and the library depends on only three packages.

The `cache` package lives at the repository root (single package, no sub-directories), so the import path is `github.com/shengyanli1982/velo`.

## Contents

- [Features](#features)
- [Installation](#installation)
- [Quick Start](#quick-start)
- [Core Concepts](#core-concepts)
- [Configuration](#configuration)
- [Advanced Features](#advanced-features)
- [Usage Notes — Choosing V Representation](#usage-notes--choosing-v-representation)
- [Security Notice](#security-notice)
- [Performance](#performance)
- [License](#license)

## Features

- **W-TinyLFU eviction** — window (1%) + SLRU probation/protected (20%/80%) three-segment layout; a global Count-Min Sketch (4 rows × 4 bits + doorkeeper) drives frequency admission, so hot-key recognition does not depend on temporal locality
- **Zero-allocation read path** — Get hits and Stats() snapshots are both 0 allocs/op (string/int/int64/uint64 keys; other key types go through fmt.Sprint reduction, see [doc.go](doc.go))
- **One hash, two uses** — exactly one xxhash64 per request: the low bits select the shard while the full hash locates the entry and is reused by the frequency sketch, eliminating a second full-key hash
- **Sharded concurrency** — `sync.Mutex` lock-striped shards (count normalized to a power of two); no global lock on the data path
- **GC-friendly data layout** — values inlined in `map[uint64]entry[K,V]` plus a zero-pointer slab (intrusive linked lists over uint32 array indices); the eviction lists are completely invisible to the GC
- **Two-path TTL cleanup** — lazy expiration on access plus a background janitor doing Redis activeExpireCycle-style sampled cleanup (20×effort indices per shard per round, effort ∈ [1,4] adapted per pass by stale-density EMA feedback; continue sampling while the expired share is >25%, capped at 5 rounds plus a 25ms per-pass hard clamp) — no full traversal
- **Stampede-resistant loading** — `GetOrLoad` coalesces concurrent loads of the same key via singleflight; the Loader executes exactly once
- **Cost budget** — `MaxCost` + custom `CostFunc`, per-shard budget enforcement (`ceil(MaxCost/Shards)`) + atomic global `totalCost` tracking
- **GOMEMLIMIT integration (optional)** — with `MemLimitAware=true`, heap memory approaching GOMEMLIMIT (≥0.9) triggers accelerated eviction per shard down to 0.8× the shard budget; off by default, no implicit behavior
- **Observability built in** — Stats atomic counters are on by default (zero-allocation snapshots); `OnRemoved` async removal notifications (bounded queue + panic circuit breaking); logging goes through the `logr` facade
- **Minimal dependencies** — only `github.com/cespare/xxhash/v2`, `golang.org/x/sync/singleflight`, and `github.com/go-logr/logr`

## Installation

```bash
go get github.com/shengyanli1982/velo@latest
```

Requires Go 1.26+. Go 1.25 is the compatibility floor: the library compiles and runs on it, but the build-time `GOEXPERIMENT=greenteagc` is required to gain the Green Tea GC data-layout benefits.

## Quick Start

### Basics — Set/Get/Delete and Stats

```go
package main

import (
	"fmt"
	"time"

	cache "github.com/shengyanli1982/velo"
)

func main() {
	c := cache.New[string, string](cache.Options[string, string]{
		Shards:     4,           // shard count (New normalizes to a power of two)
		DefaultTTL: time.Minute, // default TTL applied by Set; 0 = never expires
	})
	defer c.Close() // idempotent: stops the janitor and drains pending notifications

	c.Set("greeting", "hello") // written with DefaultTTL
	if v, ok := c.Get("greeting"); ok {
		fmt.Println("hit:", v)
	}

	c.Delete("greeting") // removes the key; no-op when it does not exist
	if _, ok := c.Get("greeting"); !ok {
		fmt.Println("after delete: miss")
	}

	s := c.Stats() // snapshot of atomic counters: zero heap allocations
	fmt.Printf("hits=%d misses=%d\n", s.Hits, s.Misses)
	// Output:
	// hit: hello
	// after delete: miss
	// hits=1 misses=1
}
```

### Loader and Hooks — GetOrLoad / OnRemoved / OnLoadError

```go
package main

import (
	"context"
	"errors"
	"fmt"

	cache "github.com/shengyanli1982/velo"
)

func main() {
	ctx := context.Background()
	errSourceDown := errors.New("source unavailable")

	// OnRemoved runs on a single library-owned consumer goroutine; Close drains
	// the notification queue, so reading removed after Close returns is safe
	// (happens-before is established).
	var removed []string
	c := cache.New[string, string](cache.Options[string, string]{
		Shards: 2,
		Loader: func(ctx context.Context, key string) (string, error) {
			if key == "bad" {
				return "", errSourceDown
			}
			return "value-of-" + key, nil // concurrent loads of the same key are coalesced via singleflight
		},
		OnRemoved: func(key string, _ string, cause cache.RemovalCause) {
			removed = append(removed, key+":"+cause.String())
		},
		OnLoadError: func(key string, err error) {
			fmt.Println("load error:", err) // synchronous, outside all locks: a central alerting point
		},
	})

	v, err := c.GetOrLoad(ctx, "user:1") // miss -> load -> write back to the cache
	fmt.Println("loaded:", v, err)
	v, _ = c.GetOrLoad(ctx, "user:1") // hit: the Loader is not triggered again
	fmt.Println("cached:", v)

	_, err = c.GetOrLoad(ctx, "bad") // load failure: OnLoadError fires first, then err propagates as-is
	fmt.Println("propagated:", err)

	c.Delete("user:1") // -> produces a Deleted removal notification
	c.Close()          // drains the notification queue: all callbacks have finished when it returns
	fmt.Println("removed:", removed)
	// Output:
	// loaded: value-of-user:1 <nil>
	// cached: value-of-user:1
	// load error: source unavailable
	// propagated: source unavailable
	// removed: [user:1:deleted]
}
```

More runnable examples are in [example_test.go](example_test.go) (`go test -run Example ./...`) and the package documentation in [doc.go](doc.go).

## Core Concepts

```
Cache[K, V]      Generic cache facade: the single entry point for Get/GetWithTTL/Peek/ContainsKey/Set/SetWithTTL/Expire/Delete/DeleteFunc/Range/Clear/GetOrLoad/Size/WeightedSize/Stats/Close
Options[K, V]    Construction config: budget/TTL/shards/hooks/logger; New validates and freezes it (no runtime switches)
shard            Lock-striped shard: sync.Mutex + map[uint64]entry[K,V] + zero-pointer slab
evictLists       W-TinyLFU three-segment lists: window(1%) / probation(20%) / protected(80%)
sketch           Global frequency estimator: Count-Min Sketch, 4 rows × 4 bits + doorkeeper
bpWrapper        Per-shard frequency buffer: batches 64 accesses before replaying them into the global sketch
janitor          Background maintenance goroutine: sampled TTL cleanup + sketch aging + GOMEMLIMIT integration
Loader           The load function behind GetOrLoad; concurrent loads of the same key are coalesced via singleflight
Stats            Observation snapshot (13 fields): Hits/Misses/Evictions/Evicted/Expired/Deleted/Replaced/DroppedNotifications/LoadSuccesses/LoadErrors/CostFuncPanics, plus StaleRatio (mean of per-shard stale-density EMAs, in [0,1]; higher = denser expiration/staleness) and AvgTTL (mean of per-shard remaining-TTL EMAs; 0 when no entry carries a TTL)
RemovalCause     Removal reason enum: Evicted / Expired / Deleted / Replaced
```

**Data flow**: on a `Get(key)` hit, the low bits of xxhash64(key) select the shard → the full hash looks up the entry in `map[uint64]entry` under the shard lock (with a lazy expiration check) → the frequency is recorded through bpWrapper → the value is returned. Eviction is driven by W-TinyLFU admission (candidate vs victim frequency, a 1v1 comparison). Expired entries are removed through two paths: lazy expiration on access and janitor sampling. Removal notifications are enqueued under the shard lock (non-blocking select), and the `OnRemoved` callback body runs only on the library-owned consumer goroutine.

## Configuration

`Options[K, V]` fields default to their zero values (`New` validates and freezes them; there are no runtime configuration switches after construction):

| Option | Type | Description | Default |
| ------ | ---- | ----------- | ------- |
| `MaxCost` | `int64` | Memory budget ceiling in CostFunc units; 0 means unlimited | `0` |
| `DefaultTTL` | `time.Duration` | Default TTL applied by `Set`; 0 means never expires (ttl<=0 in `SetWithTTL` is equivalent) | `0` |
| `Shards` | `int` | Shard count, normalized by New to a power of two; 0 picks the smallest power of two ≥ NumCPU; >4096 is clamped to 4096 | `0` |
| `MemLimitAware` | `bool` | Accelerates eviction down to 0.8× the shard budget when heap memory approaches GOMEMLIMIT (≥0.9) | `false` |
| `Loader` | `func(ctx, K) (V, error)` | Load function used by `GetOrLoad` on a miss; nil disables it (returns ErrNoLoader) | `nil` |
| `CostFunc` | `func(K, V) int64` | Entry cost; nil means 1 per entry; must be ≥0 and fast enough | `nil` |
| `OnRemoved` | `func(K, V, RemovalCause)` | Asynchronous best-effort removal notifications; nil disables them entirely (zero overhead) | `nil` |
| `OnLoadError` | `func(K, error)` | Synchronous callback on Loader failure (runs outside all locks); nil disables it | `nil` |
| `Logger` | `logr.Logger` | Internal diagnostic logging (config adjustments, callback panics); the zero value is equivalent to logr.Discard | zero value |

Invalid configurations make `New` panic: `MaxCost < 0`, `Shards < 0`.

## Advanced Features

### Stampede-Resistant Loading — GetOrLoad Semantics

- **Hit passthrough**: the hit path bypasses singleflight entirely; Loader calls = 0
- **Exactly once**: on a miss, concurrent loads for the same key are coalesced via singleflight; the owner and all waiters share the result (written back to the cache with DefaultTTL)
- **Failure propagation**: each caller that receives an error triggers `OnLoadError` synchronously once (executed outside all locks); the original error propagates as-is — no wrapping, no swallowing
- **Per-caller context (C10)**: every caller — the owner included — is bound only by its own ctx, waiting on a select over the shared-result channel and its own ctx.Done(). When your ctx fires first you get `(zero, ctx.Err())`, which is not counted in `LoadErrors` and does not trigger `OnLoadError` — cancelling is your own decision, not a load failure. An owner that bails early does not drag the call down: the Loader still runs to completion (driven by the owner's ctx) and its successful result is still written back to the cache; the remaining waiters share it as usual
- **Loader panics crash the process**: under the DoChan coalescing form singleflight does not re-panic to callers — the panic is replayed unrecoverably in a detached goroutine, so the whole process crashes with exit code 2. No caller receives a result and none can `recover`, even one that already bailed out via its own ctx; `OnLoadError` is not fired. (The former Do-form contract — "wrapped and re-panicked to all callers, host responsibility" — is abolished)
- **Loader calls `runtime.Goexit`** (e.g. a `t.Fatal` leaking into a Loader in tests): only the singleflight-internal goroutine running the Loader terminates — the key is cleaned up as usual and later calls reload; callers receive no result and keep waiting on their own ctx, returning `(zero, ctx.Err())` once it fires
- **No Loader configured**: returns the sentinel error `ErrNoLoader`:

```go
if _, err := c.GetOrLoad(ctx, key); err == cache.ErrNoLoader {
	// Options.Loader is not set
}
```

### Removal Notifications — OnRemoved and Close Draining

`OnRemoved` is an asynchronous, best-effort notification callback:

- Bounded queue of 1024 + a single consumer goroutine; when the queue is full, notifications are dropped without blocking and counted in `Stats.DroppedNotifications`
- Callback panics are recovered; the callback is disabled after 10 consecutive panics (notifications stop silently afterward, and the event is logged via the `Logger`)
- `Close()` is idempotent: it stops the janitor and drains the notification queue (at most 5 seconds) — **by the time Close returns, every notification enqueued before the call has been delivered**, and data written inside callbacks is safe to read (see the `removed` slice in the second Quick Start example)
- Exception: if an `OnRemoved` callback blocks for longer than 5 seconds, `Close` stops waiting and returns; the consumer goroutine drains and delivers the remaining notifications afterwards
- With `nil` (the default), the queue and the consumer goroutine are never initialized — zero overhead

Callback contract: do not operate on the same `Cache` from inside a callback (Set/Delete etc.); there is no deadlock protection between callbacks and cache operations.

### Memory Pressure Integration — GOMEMLIMIT-Aware Eviction

`MemLimitAware` is an explicit opt-in (false by default, no implicit behavior). When enabled, the janitor checks the heap memory watermark every tick: once heap live / GOMEMLIMIT ≥ 0.9, it repeatedly picks budget victims in each shard until `costSum` ≤ 0.8× the shard budget or no victim remains.

```go
import "runtime/debug"

debug.SetMemoryLimit(512 << 20) // process-level soft limit (set to the container memory limit in production)

c := cache.New[string, []byte](cache.Options[string, []byte]{
	MaxCost:       1 << 26, // 64M cost budget
	MemLimitAware: true,    // accelerate eviction when approaching GOMEMLIMIT
})
```

### Cost Budget — MaxCost and CostFunc

Budget enforcement is per-shard: each shard holds a `ceil(MaxCost/Shards)` share of the budget, while a global `totalCost` tracks the total atomically. `CostFunc` constraints: must be fast enough (on the order of ≤100ns), must not block or perform I/O, and must return ≥0. A `CostFunc` panic is recovered: the entry is stored with cost 1, and the event is counted in `Stats.CostFuncPanics` and logged at Error level.

```go
type User struct {
	ID   int
	Name string
}

// cost = estimated memory footprint of the value
c := cache.New[string, *User](cache.Options[string, *User]{
	MaxCost:  1 << 20, // 1M cost budget
	CostFunc: func(k string, v *User) int64 { return int64(len(v.Name)) + 8 },
})
```

## Usage Notes — Choosing V Representation

Green Tea GC mitigates — but does not eliminate — the pointer-scanning cost:

| V shape | Recommendation | Reason |
| ------- | -------------- | ------ |
| No pointers / ≤2 pointer fields | Use `Cache[K, V]` (inlined values) | Compact within pages — the GC's best scanning path |
| **≥3 pointer fields** | Use `Cache[K, *V]` (one indirection) | Inlined values with many pointers scatter them across the page and cause random jumps; `*V` concentrates the pointers on the target page |
| Very large (>10KB) and shared | Use `Cache[K, *V]` | Avoids copying a large value on every Get |

## Security Notice

Keys are located by xxhash64 — a fast **non-cryptographic** hash function. Collisions are handled safely: a colliding Get reports a miss, and a colliding Set overwrites the occupant (removal cause: `RemovalCauseReplaced`). However, xxhash64 has no adversarial collision resistance: **when an untrusted party can control which keys are used, do not rely on this library for security-sensitive key isolation**. Never use the hash values for security purposes such as signature verification.

## Performance

Both measurements are real data from independent runs, with environments noted inline; numbers vary with hardware and workload (noise band ±20%).

**Regular-path benchmarks** (Apple M1 Max · darwin/arm64 · 10 cores · go1.26.11 · GOGC=100 · GOMEMLIMIT unset · `-benchtime=1s -count=3`, median):

| Benchmark | Description | ns/op | B/op | allocs/op |
| --------- | ----------- | ----: | ----: | --------: |
| `GetHit` | string key hit | ~64 | 0 | 0 |
| `GetHitInt` | int key hit | ~54 | 0 | 0 |
| `GetHitTTL` | hit + TTL check | ~94 | 0 | 0 |
| `GetMiss` | miss | ~36 | 0 | 0 |
| `Set/empty-cache` | new key write (empty cache) | ~219 | ~8 | 0 |
| `Set/half-full` | new key write (half-full cache) | ~217 | ~5 | 0 |
| `SetOverwrite/no-ttl` | overwrite an old value (no TTL) | ~69 | 0 | 0 |
| `SetOverwrite/ttl-tracked` | overwrite an old value (TTL tracked) | ~97 | 0 | 0 |
| `Delete` | delete | ~113 | 0 | 0 |
| `Stats` | snapshot read | ~50 | 0 | 0 |
| `GetOrLoadHit` | GetOrLoad hit path | ~67 | 0 | 0 |

<sub>Note: B/op > 0 with allocs/op = 0 is the effect of low-frequency large allocations (map bucket growth / slab growth) amortized over individual operations — fewer than one allocation per op. The read path and the overwrite path are strictly 0 B/op / 0 allocs/op.</sub>

**v0.1.0 release gate** (Apple M1 Max · darwin/arm64 · go1.26 · `-count=5`, median):

| Metric | Result |
| ------ | ------ |
| Get hit allocations (hard requirement) | constant 0 allocs/op (string ~96ns, int ~81ns, gate environment) |
| GetOrLoad miss allocations | constant 2 allocs/op |
| GC pause delta (vs no-cache baseline) | < 0.06ms |
| W-TinyLFU vs LRU hit rate (A3 trace) | W-TinyLFU 82.38%, +2.03pp over LRU |
| `go test -race ./...` | all green (~330s) |

Key optimizations:

- **One hash, two uses**: the xxhash64 low bits select the shard while the full hash locates the entry and feeds the sketch, eliminating a second full-key hash
- **Dedicated key-type hash paths**: string/int/int64/uint64 take zero-allocation paths; only other key types fall back to fmt.Sprint reduction (cold path only)
- **BP-Wrapper batch replay**: each shard buffers 64 accesses before flushing them into the global sketch, amortizing global CAS contention by ~64×
- **Zero-pointer slab**: every eviction list is linked through uint32 array indices, so the GC never scans inside the slab
- **TTL sampling, not sweeping**: lazy expiration plus Redis-style sampling (20×effort per shard per round, effort ∈ [1,4] driven by stale-density EMA feedback; continue sampling while the expired share is >25%, capped at 5 rounds plus a 25ms per-pass hard clamp) keeps expiration reclamation free of full-traversal spikes
- **Zero-boxing notification queue**: the channel element is a concrete generic type (not an interface), so delivery performs zero heap allocations

Run `go test -bench=. -benchmem ./...` to verify on your hardware.

## License

[MIT](LICENSE) © 2026 Kuma (路口IT大叔)
