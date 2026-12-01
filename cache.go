package cache

import (
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cespare/xxhash/v2"
	"golang.org/x/sync/singleflight"
)

// Cache 是并发安全的泛型内存缓存。每次请求恰好用 xxhash64 对键做一次哈希：
// 低位选择 shard，完整哈希值在 shard 内定位条目（一次哈希、两处使用——
// 无需第二次全键哈希）。Cache 通过 New 构造，首次使用后不得复制。
type Cache[K comparable, V any] struct {
	shards    []*shard[K, V]
	shardMask uint64
	group     singleflight.Group
	totalCost atomic.Int64
	opts      options[K, V]
	now       func() int64   // 生产 = time.Now().UnixNano；测试直接赋值假时钟（白盒）
	hashFn    func(K) uint64 // New 内按 K 类型一次性选定（见 R-2，保 Get 0 allocs）
	closed    atomic.Bool
	sketch    *sketch                // T5: 全局频率 sketch（所有 shard 共享，W-TinyLFU 准入决策数据源，docs/05 §2.5）
	janitor   *janitor               // T5: 周期抽样清理 goroutine（100ms tick，CR-4；Close 停止）
	stats     statsCounters          // 原子计数器组（Stats() 快照数据源；生产路径各锚点实时递增，默认开启）
	notifier  *removalNotifier[K, V] // OnRemoved 异步通知器（New 仅在 OnRemoved!=nil 时装配；Close 经 drainStop 排空；未装配恒 nil = 通知禁用）

	// notifyMu 是通知入队与队列关闭之间的屏障锁（仅 notifier 装配后使用）：
	// notifyRemoval 在读锁内入队；Close 在 drainStop 之前以写锁空临界区
	// 排空全部在途发送并建立 happens-before——消除跨 goroutine 的
	// send/close 数据竞争（Go 内存模型下 recover panic 不足以通过 -race，
	// 详见 notifyRemoval 注释）。Get 命中热路径不经过本锁。
	notifyMu sync.RWMutex
}

// New 构造一个 Cache 并冻结 opts。非法配置（MaxCost < 0、Shards < 0）
// 属于编程错误，会触发 panic；可调整的默认值（Shards、Logger）会被
// 归一化，并以 Info 级别记录日志。
func New[K comparable, V any](opts Options[K, V]) *Cache[K, V] {
	o := normalizeOptions(opts)
	c := &Cache[K, V]{
		shards:    make([]*shard[K, V], o.shards),
		shardMask: uint64(o.shards) - 1,
		opts:      o,
		now:       unixNano,
		hashFn:    pickHashFn[K](),
		// 全局频率 sketch 必须先于 shards 创建：newShard 经 owner.sketch 注入。
		sketch: newSketch(sketchColumns),
	}
	// T8（I-4 裁定）：每分片预算 = ceil(maxCost / 分片数)，分片各自执法 →
	// 全局收敛（totalCost 仍全局 atomic 跟踪）；maxCost<=0 时预算为 0，
	// set 尾部守卫短路不执法。先减后除，避免 maxCost+shards-1 在 maxCost
	// 接近 MaxInt64 时的加法溢出。
	var budget int64
	if o.maxCost > 0 {
		budget = (o.maxCost-1)/int64(o.shards) + 1
	}
	// I-2 补裁决（2026-11-30）：每分片淘汰容量与预算同源（每分片口径）。
	// MaxCost>0 → deriveCapacity(budget)：旧接线把全局容量原样传给每个
	// 分片，main 段永不满 → maintain 的 W-TinyLFU 1v1 频率准入分支生产
	// 配置下不可达、window 有效占比畸变（P0-1）；MaxCost=0 → 全局默认
	// 容量 defaultEvictCapacity(1<<20) 均分各分片，保持"未设 MaxCost 时
	// 全局淘汰容量 = defaultEvictCapacity"的总量语义。
	var evictCap uint32
	if o.maxCost > 0 {
		evictCap = deriveCapacity(budget)
	} else {
		evictCap = deriveCapacity(0) / uint32(o.shards)
	}
	// P2-1 收敛（2026-11-30）：原 onEvict 预存函数值装配已移除——预算淘汰
	// 记账统一经 shard.accountRemoval（owner 回指针直达全局记账），set 路径
	// 零函数值、零新增分配（benchmark 纪律保持）。
	for i := range c.shards {
		c.shards[i] = newShard[K, V](c, 0, evictCap)
		c.shards[i].budget = budget
	}
	// HK-001 装配（docs/06 §3 New 行）：OnRemoved != nil 才构造 notifier
	// 并启动唯一的 consumer goroutine；nil = 通知完全禁用——零队列、零
	// goroutine、热路径仅剩 notifyRemoval 入口的一次 nil 判定（docs/08 §1）。
	// P2-C 修复（2026-11-30）：notifier 装配必须先于 newJanitor——janitor
	// goroutine 的 maintenance 路径经 notifyRemoval 读 c.notifier，装配
	// 前置后 happens-before 由 go 语句直接保证，不再依赖"通知必读分片锁 +
	// 条目必经 Set"的非局部推理链（未来重构不会静默破坏可见性）。
	if o.onRemoved != nil {
		c.notifier = newRemovalNotifier[K, V](o.onRemoved, o.logger)
	}
	// 后台维护：janitor 周期抽样清理过期条目（docs/07 §4；周期为包内
	// 常量，不进 Options——铁律 #6）。必须在 shards 与 notifier 就绪后启动。
	c.janitor = newJanitor(janitorInterval, c.maintenance)
	return c
}

// notifyRemoval 投递一条移除通知（HK-001，docs/08 §3）。允许在分片锁内
// 被调：入队是非阻塞 select+default，绝不阻塞淘汰循环或 Get/Set/Delete
// 调用方；回调仅在 consumer goroutine 执行。notifier 未装配（未设置
// OnRemoved）时立即返回（仅一次 nil 判定，零锁开销）；缓存已关闭时不再
// 投递——通知是 best-effort 语义，Close 只承诺排空屏障前已入队的事件。
//
// send/close 屏障（真实并发竞态的正确性处理，-race 门禁的前提）：
// 跨 goroutine 并发地对同一 channel 发送与 close 构成 Go 内存模型层面的
// 数据竞争——closechan 的 race 写标注与 chansend 的 race 读标注之间不存在
// happens-before 边，recover 只能吸收"向已关闭队列发送"的 panic，无法让
// -race 通过。因此入队必须在 notifyMu 读锁内进行：Close 先 CAS 置位
// closed、再以写锁空临界区排空在途发送（barrierNotify），此后任何取得
// 读锁的调用都会观测到 closed=true 并直接返回——drainStop 的 close(queue)
// 严格 happens-after 全部已完成发送，竞态从根上消除。
func (c *Cache[K, V]) notifyRemoval(key K, value V, cause RemovalCause) {
	if c.notifier == nil {
		return // 通知未启用：零队列、零 goroutine、零锁开销（docs/08 §1）
	}
	c.notifyMu.RLock()
	defer c.notifyMu.RUnlock()
	if c.closed.Load() {
		return // 已关闭：不再投递（屏障后的发送方一律走本分支）
	}
	// 末道防线（Orchestrator 裁决保留）：吸收入队路径的任何残余 panic。
	// 在上述屏障下"向已关闭队列发送"已不可达，此项按裁决要求保留，
	// 确保任何情形下 panic 都不击穿调用方的 Set/Delete 主流程（docs/08 §4）。
	defer func() { recover() }()
	c.notifier.notify(key, value, cause)
}

func unixNano() int64 { return time.Now().UnixNano() }

// pickHashFn 在构造时一次性冻结键哈希器（R-2）：热路径直接调用 c.hashFn，
// 无需 type switch，从而让 Get 路径避免泛型装箱（0 allocs，NFR-6）。
// 数值键基于栈上分配的 8 字节小端编码做哈希；其他任何键类型都走 keyString
// （冷路径开销，docs/06 §5 认可为可接受）。
func pickHashFn[K comparable]() func(K) uint64 {
	switch any(*new(K)).(type) {
	case string:
		return func(k K) uint64 {
			s, _ := any(k).(string)
			return xxhash.Sum64String(s)
		}
	case int:
		return func(k K) uint64 {
			v, _ := any(k).(int)
			var b [8]byte
			binary.LittleEndian.PutUint64(b[:], uint64(v))
			return xxhash.Sum64(b[:])
		}
	case int64:
		return func(k K) uint64 {
			v, _ := any(k).(int64)
			var b [8]byte
			binary.LittleEndian.PutUint64(b[:], uint64(v))
			return xxhash.Sum64(b[:])
		}
	case uint64:
		return func(k K) uint64 {
			v, _ := any(k).(uint64)
			var b [8]byte
			binary.LittleEndian.PutUint64(b[:], v)
			return xxhash.Sum64(b[:])
		}
	default:
		return func(k K) uint64 {
			return xxhash.Sum64String(keyString(k))
		}
	}
}

// Get 返回为 key 存储的值及其是否命中。未命中的键——包括槽位被碰撞键
// 占据的情形——报告 (zero, false)。命中路径恰好执行一次 xxhash64，
// 且零堆分配。时钟为惰性读取（C1 优化 2026-11-30）：传入 c.now 函数
// 字段本身（时间仍一律经 c.now 注入点），仅在命中条目带 TTL 时才被
// 调用——无 TTL 缓存的 Get 全程零时钟读取。
func (c *Cache[K, V]) Get(key K) (value V, ok bool) {
	h := c.hashFn(key)
	s := c.shards[h&c.shardMask]
	return s.get(key, h, c.now)
}

// Set 使用 Options.DefaultTTL 存储 key=value，并覆盖 key 已有的条目。
func (c *Cache[K, V]) Set(key K, value V) {
	c.SetWithTTL(key, value, c.opts.defaultTTL)
}

// SetWithTTL 以逐键 TTL 存储 key=value；ttl <= 0 表示永不过期。
// 条目成本由 CostFunc 计算（默认 1），成本增量会应用到全局 totalCost，
// 使其与各 shard 的成本和保持同步。
func (c *Cache[K, V]) SetWithTTL(key K, value V, ttl time.Duration) {
	var expireAt int64
	if ttl > 0 {
		// R4-P3-3 修复（2026-12-01）：饱和钳制——ttl 足够大时 now+ttl 溢出
		// 为负，TTL 语义从"远期过期"反转为"立即过期"。判定"加正数结果反而
		// 变小"（数学完备：正溢出必回绕为负）后钳到 MaxInt64。纯整数比较/
		// 赋值，热路径零分配纪律不变。触发需 ttl > MaxInt64-now（>236 年的
		// 病态输入），现实 TTL 不可达。
		now := c.now()
		expireAt = now + int64(ttl)
		if expireAt < now {
			expireAt = math.MaxInt64
		}
	}
	cost := c.costOf(key, value)
	h := c.hashFn(key)
	s := c.shards[h&c.shardMask]
	c.totalCost.Add(s.set(key, value, h, expireAt, cost))
}

// Delete 移除 key。key 不存在时为空操作，不算错误。
func (c *Cache[K, V]) Delete(key K) {
	h := c.hashFn(key)
	s := c.shards[h&c.shardMask]
	if cost, ok := s.del(key, h); ok {
		c.totalCost.Add(-cost)
	}
}

// Close 释放缓存资源。它是幂等的：仅首次调用生效（closed 由原子
// compare-and-swap 保护）。首次调用按固定顺序收口（CR-9 + 屏障扩展）：
//  1. closed CAS 置位——此后新进入的 notifyRemoval 不再入队；
//  2. notifyMu 写锁屏障：排空全部在途 notifyRemoval（读锁持有者），
//     与其发送建立 happens-before（-race 干净的前提，见 notifyRemoval）；
//  3. 停止后台 janitor goroutine（最多等待 5 秒），杜绝 drain 期间
//     抽样路径再产生通知；
//  4. drainStop 排空通知队列中剩余事件并等待 consumer 退出（最多
//     5 秒；docs/08 §3 Close-drain 语义）——Close 返回后，屏障前已入队
//     的通知均已送达（OnRemoved 回调持续阻塞超过 5 秒的极端情形除外：
//     超时后 Close 不再等待，剩余通知由 consumer 此后自行排空送达，
//     送达时刻晚于 Close 返回）。
//
// Close 之后 Get/Set/Delete 数据面仍可用（已关闭约定），但移除通知
// 不再投递。
func (c *Cache[K, V]) Close() {
	if !c.closed.CompareAndSwap(false, true) {
		return
	}
	c.barrierNotify()
	c.janitor.shutdown(5 * time.Second)
	if c.notifier != nil {
		c.notifier.drainStop(5 * time.Second)
	}
}

// barrierNotify 等待所有在途 notifyRemoval 完成：空临界区即屏障语义——
// 写锁的取得/释放与每个在读锁内进行的入队建立 happens-before，保证其后
// drainStop 的 close(queue) 与任何发送都不再并发。仅 Close 调用；持有
// 期间不得再获取任何分片锁（notifyMu 是叶子锁，只在分片锁内被读侧获取，
// 反序获取会死锁）。
func (c *Cache[K, V]) barrierNotify() {
	c.notifyMu.Lock()
	defer c.notifyMu.Unlock()
}

// keyString 将泛型键归约为字符串，用于冷路径（GetOrLoad 未命中、非快路径
// 键类型）上的 singleflight 键与 xxhash 输入。Get 命中路径绝不会把键转换
// 为字符串（docs/06 §5）。此 type switch 是运行期热路径上 any 转换的唯一
// 许可点；pickHashFn 内的 any 转换为构造期一次性冻结点（NFR-9，P2-7
// 注释修正 2026-11-30：原"唯一许可点"表述失实）。
func keyString[K comparable](k K) string {
	switch v := any(k).(type) {
	case string:
		return v
	case int:
		return strconv.Itoa(v)
	case int64:
		return strconv.FormatInt(v, 10)
	case uint64:
		return strconv.FormatUint(v, 10)
	default:
		return fmt.Sprint(k)
	}
}

// costOf 返回单个 (key, value) 对的存储成本。CostFunc 为 nil 表示成本为 1。
// CostFunc panic 会被 recover：成本回退为 1，并以 Error 级别记录一次该事件
// （docs/08 HK-003）。
func (c *Cache[K, V]) costOf(key K, value V) (cost int64) {
	fn := c.opts.costFunc
	if fn == nil {
		return 1
	}
	defer func() {
		if r := recover(); r != nil {
			cost = 1
			c.stats.costPanics.Add(1) // Stats.CostFuncPanics（docs/08 HK-003）
			c.opts.logger.Error(nil, "velo/cache: CostFunc panic, fallback cost=1", "key", key, "error", r)
		}
	}()
	return fn(key, value)
}
