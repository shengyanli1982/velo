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
	now       func() int64   // 生产 = time.Now().UnixNano；测试直接赋值假时钟
	hashFn    func(K) uint64 // New 内按 K 类型一次性选定，保 Get 零堆分配
	closed    atomic.Bool
	sketch    *sketch                // 全局频率 sketch（所有 shard 共享，W-TinyLFU 准入决策数据源）
	janitor   *janitor               // 周期抽样清理 goroutine（Close 停止）
	stats     statsCounters          // 原子计数器组（Stats() 快照数据源，默认开启）
	notifier  *removalNotifier[K, V] // OnRemoved 异步通知器（nil = 通知禁用；Close 排空）

	// notifyMu 是通知入队与队列关闭之间的屏障锁（仅 notifier 装配后使用）：
	// notifyRemoval 在读锁内入队；Close 在 drainStop 之前以写锁空临界区
	// 排空全部在途发送并建立 happens-before——消除跨 goroutine 的
	// send/close 数据竞争。Get 命中热路径不经过本锁。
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
	// 每分片预算 = ceil(maxCost / 分片数)，分片各自执法 → 全局收敛
	// （totalCost 仍全局 atomic 跟踪）；maxCost<=0 时预算为 0，
	// set 尾部守卫短路不执法。先减后除，避免加法溢出。
	var budget int64
	if o.maxCost > 0 {
		budget = (o.maxCost-1)/int64(o.shards) + 1
	}
	// 每分片淘汰容量与预算同源：MaxCost>0 时由分片预算派生；
	// MaxCost=0 时全局默认容量均分各分片，保持总量语义。
	var evictCap uint32
	if o.maxCost > 0 {
		evictCap = deriveCapacity(budget)
	} else {
		evictCap = deriveCapacity(0) / uint32(o.shards)
	}
	// 预算淘汰记账统一经 shard.accountRemoval，set 路径零函数值、零新增分配。
	for i := range c.shards {
		c.shards[i] = newShard[K, V](c, 0, evictCap)
		c.shards[i].budget = budget
	}
	// OnRemoved != nil 才构造 notifier 并启动唯一的 consumer goroutine；
	// nil = 通知完全禁用（零队列、零 goroutine）。
	// notifier 装配必须先于 newJanitor——janitor 的 maintenance 路径
	// 经 notifyRemoval 读 c.notifier，装配前置由 go 语句保证可见性。
	if o.onRemoved != nil {
		c.notifier = newRemovalNotifier[K, V](o.onRemoved, o.logger)
	}
	// 后台 janitor 周期抽样清理过期条目（周期为包内常量，不进 Options）。
	// 必须在 shards 与 notifier 就绪后启动。
	c.janitor = newJanitor(janitorInterval, c.maintenance)
	return c
}

// notifyRemoval 投递一条移除通知。允许在分片锁内被调：入队是非阻塞的，
// 绝不阻塞淘汰循环或 Get/Set/Delete 调用方；回调仅在 consumer goroutine
// 执行。notifier 未装配时立即返回（零锁开销）；缓存已关闭时不再投递——
// 通知是 best-effort 语义，Close 只承诺排空屏障前已入队的事件。
//
// send/close 屏障（-race 门禁的前提）：跨 goroutine 对同一 channel 发送
// 与 close 构成数据竞争，recover 无法让 -race 通过。因此入队必须在 notifyMu
// 读锁内进行：Close 先 CAS 置位 closed、再以写锁空临界区排空在途发送，
// 此后读锁持有者观测到 closed=true 直接返回——drainStop 的 close(queue)
// 严格 happens-after 全部已完成发送，竞态从根上消除。
func (c *Cache[K, V]) notifyRemoval(key K, value V, cause RemovalCause) {
	if c.notifier == nil {
		return // 通知未启用：零队列、零 goroutine、零锁开销
	}
	c.notifyMu.RLock()
	defer c.notifyMu.RUnlock()
	if c.closed.Load() {
		return // 已关闭：不再投递（屏障后的发送方一律走本分支）
	}
	// 末道防线：吸收任何残余 panic，确保不击穿调用方的 Set/Delete 主流程。
	defer func() { recover() }()
	c.notifier.notify(key, value, cause)
}

func unixNano() int64 { return time.Now().UnixNano() }

// pickHashFn 在构造时一次性冻结键哈希器：热路径直接调用 c.hashFn，
// 无需 type switch，从而让 Get 路径避免泛型装箱（零堆分配）。
// 数值键基于栈上 8 字节小端编码做哈希；其他键类型走 keyString（冷路径）。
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

// Get 返回为 key 存储的值及其是否命中。未命中（含哈希碰撞）返回
// (zero, false)。命中路径恰好一次 xxhash64 且零堆分配。时钟为惰性读取：
// 仅在命中条目带 TTL 时才调用 c.now——无 TTL 缓存的 Get 全程零时钟读取。
func (c *Cache[K, V]) Get(key K) (value V, ok bool) {
	h := c.hashFn(key)
	s := c.shards[h&c.shardMask]
	return s.get(key, h, c.now)
}

// GetWithTTL 返回为 key 存储的值、剩余存活时间（TTL）及其是否命中。
// 副作用与 Get 完全一致：bpw 喂频、touchNode SLRU 维护、hits/misses
// 计数、惰性过期照常——shard 内部共享同一查找骨架，禁止复制独立查找逻辑。
// 命中路径恰好一次 xxhash64 且零堆分配（与 Get 同纪律）。
//
// 返回值契约（对齐 Redis TTL/PTTL 语义）：
//   - 未命中/已过期/哈希碰撞 → (零值, 0, false)；
//   - 命中且无 TTL → (value, 0, true)：ttl=0 表示永不过期；
//   - 命中且带 TTL → (value, ttl, true)：ttl = expireAt - now 恒 > 0
//     （同锁内二次读时钟的 ns 级差若使剩余 ≤ 0，钳 1ns 保证契约成立）。
func (c *Cache[K, V]) GetWithTTL(key K) (value V, ttl time.Duration, ok bool) {
	h := c.hashFn(key)
	s := c.shards[h&c.shardMask]
	v, remain, hit := s.getWithTTL(key, h, c.now)
	return v, time.Duration(remain), hit
}

// Peek 返回为 key 存储的值及其是否命中——quiet 读：读副作用（bpw 喂频、
// SLRU 晋升、hits/misses 计数）全部豁免；过期回收照常——命中已过期条目
// 仍完成惰性移除记账并返回未命中。监控/对账/导出读因此不污染 W-TinyLFU
// 准入频率与命中率。
//
// 返回值与 Get 一致；碰撞槽位按未命中处理。每次调用恰好一次 xxhash64
// 且命中路径零堆分配；查找逻辑与 Get 同源（quiet 参数分支），禁止独立复制。
// Close 之后仍可用（数据面已关闭约定）。
func (c *Cache[K, V]) Peek(key K) (value V, ok bool) {
	h := c.hashFn(key)
	s := c.shards[h&c.shardMask]
	return s.peek(key, h, c.now)
}

// ContainsKey 报告 key 是否存在（且未过期）——Peek 的布尔变体：锁内只读
// 存在性、不拷贝 value——大 V 存在性检查免无谓值拷贝（语义参照 Redis EXISTS，
// 不更新 LRU/LFU）。
//
// quiet 契约同 Peek：读副作用豁免、惰性过期回收照常、碰撞槽位按未命中、
// 恰好一次 xxhash64、零堆分配；Close 之后仍可用。
func (c *Cache[K, V]) ContainsKey(key K) bool {
	h := c.hashFn(key)
	s := c.shards[h&c.shardMask]
	return s.containsKey(key, h, c.now)
}

// Set 使用 Options.DefaultTTL 存储 key=value，并覆盖 key 已有的条目。
func (c *Cache[K, V]) Set(key K, value V) {
	c.SetWithTTL(key, value, c.opts.defaultTTL)
}

// saturatingExpireAt 把相对 ttl 换算为绝对 UnixNano 过期时刻——SetWithTTL
// 与 Expire 共享的单一判定源：
//   - ttl <= 0 → 0（永不过期）；
//   - ttl > 0 → now + ttl；溢出回绕为负时饱和钳制 MaxInt64（需 ttl > 236 年
//     的病态输入，现实 TTL 不可达）。
//
// now 以函数值传入（不逃逸、零堆分配），仅在 ttl > 0 分支内调用：
// ttl<=0 的常态路径零时钟读取。纯整数比较/赋值，可内联，零分配。
func saturatingExpireAt(now func() int64, ttl time.Duration) int64 {
	if ttl <= 0 {
		return 0
	}
	n := now()
	expireAt := n + int64(ttl)
	if expireAt < n {
		return math.MaxInt64
	}
	return expireAt
}

// SetWithTTL 以逐键 TTL 存储 key=value；ttl <= 0 表示永不过期。
// 条目成本由 CostFunc 计算（默认 1），成本增量会应用到全局 totalCost。
// 过期时刻换算收敛于 saturatingExpireAt 单一判定源（含溢出饱和钳制；
// ttl<=0 零时钟读取）。覆写命中已过期未回收的旧条目时先完成惰性回收
// 再按新 key 插入（Expired 记账/通知照常、不计 Replaced——Replaced 语义
// 限定于存活旧值的替换）。
func (c *Cache[K, V]) SetWithTTL(key K, value V, ttl time.Duration) {
	expireAt := saturatingExpireAt(c.now, ttl)
	cost := c.costOf(key, value)
	h := c.hashFn(key)
	s := c.shards[h&c.shardMask]
	c.totalCost.Add(s.set(key, value, h, expireAt, cost, c.now))
}

// Expire 设置 key 的存活时间（TTL）：滑动过期续期——锁内只改 expireAt，
// 不动值、不动 SLRU 位置、不发 Replaced 通知，对齐 Redis PEXPIRE 语义。
// 返回 key 存在且未过期与否；不存在/哈希碰撞/已过期 → false——已过期条目
// 按 Get 同款惰性完成移除记账，但不计 hits/misses（非读操作）。
//
// ttl 语义与 SetWithTTL 逐条对齐：
//   - ttl > 0：expireAt = now + ttl，溢出饱和钳制 MaxInt64；
//   - ttl <= 0：转为永不过期（ttlIdx 槽位转 stale 由 janitor 惰性压实，
//     切回 TTL 时旧槽位复活复用，禁止重复 append——判定来源唯一 =
//     节点 ttlQueued 标记）。
//
// 副作用契约：不喂频、不动 SLRU、不发任何通知、不计 hits/misses；cost
// 与 totalCost 不变。全程持分片锁，读改写原子；与并发 Set 交错时后写者胜。
// Close 之后仍可用。
func (c *Cache[K, V]) Expire(key K, ttl time.Duration) bool {
	// 过期时刻换算与 SetWithTTL 收敛同一判定源（含溢出饱和钳制、惰性时钟）。
	expireAt := saturatingExpireAt(c.now, ttl)
	h := c.hashFn(key)
	s := c.shards[h&c.shardMask]
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.expire(key, h, expireAt, c.now)
}

// Delete 移除 key。key 不存在时为空操作。命中已过期未回收的条目按 Get 同款
// 完成惰性回收：Expired 记账/通知照常、不计 Deleted——"存在"的删除语义口径
// 为"存在且未过期"。
func (c *Cache[K, V]) Delete(key K) {
	h := c.hashFn(key)
	s := c.shards[h&c.shardMask]
	if cost, ok := s.del(key, h, c.now); ok {
		c.totalCost.Add(-cost)
	}
}

// Range 对缓存中每个未过期条目依次调用 f；f 返回 false 时立即停止整个
// 迭代（跨分片早停，sync.Map.Range 惯例）。
//
// 语义契约：
//   - 弱一致（分片分段；以未早停为前提）：迭代开始前已存在、且在其所属
//     分片被迭代到之前未被删除的条目，必须被访问恰好一次；并发新写入的
//     条目可能见也可能不见；跨分片无全局快照。值以回调时刻的拷贝交付。
//   - 迭代顺序未定义（map 无序 + 分片序是实现细节，禁止依赖）。
//   - 回调禁重入：f 内禁止调用本 Cache 的任何方法（含 Range/DeleteFunc
//     自身）——分片锁非重入，违反即死锁；f 必须短小（O(1) 量级），长
//     耗时逻辑必须把 key/value 拷出后在 Range 返回后处理。此为文档契约，
//     库不做运行时检测。
//   - quiet 语义：迭代不喂频、不动 SLRU、不计 hits/misses；遇到已过期
//     条目 → 跳过回调并照常完成惰性回收记账。
//   - Close 之后仍可用。
//
// 实现：逐分片锁内单遍历（零快照分配、单分片内强一致）。
func (c *Cache[K, V]) Range(f func(key K, value V) bool) {
	for _, s := range c.shards {
		if !c.walkShard(s, f, false) {
			return // 早停：f 返回过 false，终止整个迭代（跨分片传递）
		}
	}
}

// DeleteFunc 对每个未过期条目调用 f，并在分片锁内就地删除 f 返回 true
// 的条目——条件删除一次遍历完成。无早停语义：f 返回 false 仅表示"不删
// 该条"，遍历继续直至最后一个分片。删除发生在回调返回后、同分片锁内
// （无 TOCTOU 间隙），记账与 Delete 完全同源（Deleted 计数 + OnRemoved
// 逐键投递——对比 Clear 不投递）。
//
// 契约同 Range：弱一致/顺序未定义/回调禁重入/quiet 语义/过期条目跳过
// 回调并计 Expired 不计 Deleted/Close 之后仍可用——Close 后删除与记账
// 照常、但通知不投递。
func (c *Cache[K, V]) DeleteFunc(f func(key K, value V) bool) {
	for _, s := range c.shards {
		c.walkShard(s, f, true)
	}
}

// walkShard 是 Range/DeleteFunc 的共享锁包装：单分片加锁 → rangeEntries
// 单遍历 → 解锁，返回早停信号。用户回调在分片锁内执行，defer 保证
// f panic 时不滞留分片锁——panic 照常向上传播，不做 recover。
func (c *Cache[K, V]) walkShard(s *shard[K, V], f func(K, V) bool, deleteMode bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rangeEntries(f, deleteMode, c.now)
}

// Clear 移除缓存中的全部条目并将成本记账归零；返回后缓存保持完全可用。
// 语义对齐 Redis FLUSHDB（同步清空、不逐键发通知）。
//
// 契约：
//   - 不投递 OnRemoved 通知：需要逐键通知请用 DeleteFunc。
//   - 不计入任何 cause 计数：Stats 字段全部不变。
//   - 不清空全局频率 sketch/bpw：频率是访问历史而非条目数据，清空后
//     的重写入沿用既有热度判别。
//   - 不停止 janitor：ttlIdx 清空后抽样自然空转。
//   - 弱一致：逐分片持锁清空，分片间无全局原子快照；与并发 Set/Delete
//     交错时，已清分片上后到的 Set 存活。Clear 返回且无并发写入时，
//     Size()==0 且 WeightedSize()==0。
//   - Close 之后仍可用。
//
// 实现：每分片 { 持锁 → shard.clear → 解锁 } 后对全局 totalCost 做
// 一次性扣减，禁止逐键 Add。
func (c *Cache[K, V]) Clear() {
	for _, s := range c.shards {
		// 临界区用 defer 解锁闭包：s.clear() 内部可能 panic，
		// defer 保证锁随 panic 传播路径释放，panic 照常向上传播。
		freed := func() int64 {
			s.mu.Lock()
			defer s.mu.Unlock()
			return s.clear()
		}()
		c.totalCost.Add(-freed) // 锁外一次性扣减
	}
}

// Size 返回当前缓存中的近似条目数（对齐 Redis DBSIZE 口径）。
//
// 口径声明：
//   - 物理条目数：包含已过期但尚未被惰性/janitor 回收的条目；不含哈希
//     碰撞被顶替者。
//   - best-effort：逐分片持锁读 len(items) 求和，分片间无全局快照，
//     并发写入下读数为近似值。
func (c *Cache[K, V]) Size() int {
	n := 0
	for _, s := range c.shards {
		s.mu.Lock()
		n += len(s.items)
		s.mu.Unlock()
	}
	return n
}

// WeightedSize 返回当前缓存中全部条目的近似总成本（CostFunc 单位），
// 直读全局 totalCost——零锁、零分配。
//
// 口径声明：
//   - best-effort：存在 ns 级瞬时漂移，并发写入下读数为近似水位。
//   - CostFunc 返回负值时读数可为负（既有「负值行为未定义」契约，
//     不做钳制）。
func (c *Cache[K, V]) WeightedSize() int64 {
	return c.totalCost.Load()
}

// Close 释放缓存资源。幂等：仅首次调用生效（closed 由原子 CAS 保护）。
// 首次调用按固定顺序收口：
//  1. closed CAS 置位——此后新进入的 notifyRemoval 不再入队；
//  2. notifyMu 写锁屏障：排空全部在途 notifyRemoval，建立 happens-before；
//  3. 停止后台 janitor goroutine（最多等待 5 秒），杜绝 drain 期间
//     抽样路径再产生通知；
//  4. drainStop 排空通知队列中剩余事件并等待 consumer 退出（最多 5 秒）
//     ——Close 返回后，屏障前已入队的通知均已送达（OnRemoved 回调持续
//     阻塞超过 5 秒的极端情形除外：超时后 Close 不再等待，剩余通知由
//     consumer 此后自行排空送达，送达时刻晚于 Close 返回）。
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
// 期间不得再获取任何分片锁（notifyMu 是叶子锁，反序获取会死锁）。
func (c *Cache[K, V]) barrierNotify() {
	c.notifyMu.Lock()
	defer c.notifyMu.Unlock()
}

// keyString 将泛型键归约为字符串，用于冷路径上的 singleflight 键与
// xxhash 输入。Get 命中路径绝不会把键转换为字符串。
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
// CostFunc panic 会被 recover：成本回退为 1，并以 Error 级别记录一次该事件。
func (c *Cache[K, V]) costOf(key K, value V) (cost int64) {
	fn := c.opts.costFunc
	if fn == nil {
		return 1
	}
	defer func() {
		if r := recover(); r != nil {
			cost = 1
			c.stats.costPanics.Add(1)
			c.opts.logger.Error(nil, "velo/cache: CostFunc panic, fallback cost=1", "key", key, "error", r)
		}
	}()
	return fn(key, value)
}
