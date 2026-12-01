package cache

import (
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
)

// RemovalCause 说明条目离开缓存的原因。它随 Options.OnRemoved 通知
// 一并投递。
type RemovalCause uint8

// 移除原因枚举。枚举顺序是 API 契约的一部分：既有取值保持稳定，新原因
// 只允许追加（次版本号变更，docs/06 §8）。
const (
	// RemovalCauseEvicted 标记被 W-TinyLFU 准入或容量/预算淘汰移除的条目。
	RemovalCauseEvicted RemovalCause = iota
	// RemovalCauseExpired 标记 TTL 已到期的条目（访问时惰性过期或 janitor
	// 采样判定）。
	RemovalCauseExpired
	// RemovalCauseDeleted 标记由显式 Delete 调用移除的条目。
	RemovalCauseDeleted
	// RemovalCauseReplaced 标记被 Set/SetWithTTL 覆盖的旧值。
	RemovalCauseReplaced
)

// String 返回该原因的小写名称（"evicted"、"expired"、"deleted"、
// "replaced"）；枚举之外的取值报告 "unknown"。
func (c RemovalCause) String() string {
	switch c {
	case RemovalCauseEvicted:
		return "evicted"
	case RemovalCauseExpired:
		return "expired"
	case RemovalCauseDeleted:
		return "deleted"
	case RemovalCauseReplaced:
		return "replaced"
	default:
		return "unknown"
	}
}

// 包内常量（C0.1#6：一律不进 Options、不对外暴露）。依据 docs/08 §3
// （OQ-1 选 A：队列容量编译期固定 1024）与 docs/08 §4（熔断阈值 N=10）。
const (
	// notifyQueueCap 是 OnRemoved 通知的有界队列容量（docs/08 §3）。
	notifyQueueCap = 1024

	// notifyPanicBreaker 是 OnRemoved 回调的连续 panic 熔断阈值（docs/08 §4）。
	notifyPanicBreaker = 10
)

// removalEvent 是一次移除通知的载荷。值语义拷贝（docs/08 §3 "value 拷贝"
// 约束）：channel 元素为泛型具体类型（无 interface 装箱、投递零堆分配），
// 禁止对 key/value 取指针；value 的资源释放由调用方负责，库不做深拷贝。
type removalEvent[K comparable, V any] struct {
	key   K
	value V
	cause RemovalCause
}

// removalNotifier 实现 HK-001 OnRemoved 的异步投递模型（docs/08 §3）：
// bounded channel（容量 notifyQueueCap）+ 单 consumer goroutine。
// 投递端非阻塞（select+default），允许在持有分片锁时调用——绝不阻塞
// 淘汰循环与 Get/Set/Delete 调用方；回调仅在 consumer goroutine 执行。
// 语义为 best-effort delivery：队列满时丢弃当前通知并计数 dropped。
type removalNotifier[K comparable, V any] struct {
	queue   chan removalEvent[K, V]
	dropped atomic.Int64 // 仅统计"队列满"丢弃；熔断后丢弃不计入（docs/08 §3 口径）
	cb      func(K, V, RemovalCause)
	logger  logr.Logger
	done    chan struct{} // consumer 退出时关闭：drainStop 的同步等待凭据
}

// newRemovalNotifier 构造 notifier 并立即启动唯一的 consumer goroutine。
// cb 必须非 nil：nil 回调 = 通知禁用，调用方（T10 的 New 装配）应完全不
// 构造本组件——零队列、零 goroutine（docs/08 §1 启用方式契约）。
func newRemovalNotifier[K comparable, V any](cb func(K, V, RemovalCause), logger logr.Logger) *removalNotifier[K, V] {
	n := &removalNotifier[K, V]{
		queue:  make(chan removalEvent[K, V], notifyQueueCap),
		cb:     cb,
		logger: logger,
		done:   make(chan struct{}),
	}
	go n.consume()
	return n
}

// notify 非阻塞投递一条移除事件。允许在分片锁内被调（入队仅做一次
// select，禁止阻塞，docs/08 §2）；队列满时丢弃当前通知并原子递增
// dropped。调用方必须保证 drainStop 发生在全部 notify 之后（T10 的
// Close 顺序契约：closed CAS → janitor.shutdown → notifier.drainStop）——
// 向已关闭队列发送会 panic，属编排错误而非本组件职责。
func (n *removalNotifier[K, V]) notify(key K, value V, cause RemovalCause) {
	e := removalEvent[K, V]{key: key, value: value, cause: cause}
	select {
	case n.queue <- e:
	default:
		n.dropped.Add(1)
	}
}

// consume 是单 consumer 循环：`for e := range n.queue` 在队列 close 后
// 自然排空剩余事件并退出（"drain 完成"的唯一判定），退出时关闭 done。
// 熔断状态（streak/disabled）是本 goroutine 的闭包局部变量——无锁、
// 不落入结构体字段（T9 focus_prompt 纪律：熔断状态只在 consumer 内）。
func (n *removalNotifier[K, V]) consume() {
	defer close(n.done)
	streak, disabled := 0, false
	// call 执行单条事件的回调并 recover 其 panic（docs/08 §4）：
	//   - panic：streak++ 并以 Error 级别记录一次（英文消息 + key/cause/error
	//     字段，docs/08 §5）；streak 达 notifyPanicBreaker 即熔断——停止调用
	//     回调、熔断日志恰记录一次，后续事件直接丢弃（不计入 dropped：
	//     dropped 仅承载"队列满"语义）。
	//   - 成功：streak 清零（仅"连续" panic 才触发熔断）。
	//
	// 级别映射说明：logr 门面无 Warn 方法（决策 5 由 slog 迁移而来），
	// docs/08 §5 的 Warn 行按 go-logr 惯例以 Error(nil, …) 记录——降级事件
	// 必须在任何日志后端下可见，且与逐次 panic 记录以消息文本区分。
	call := func(e removalEvent[K, V]) {
		if disabled {
			return // 熔断后：直接丢弃，不再调用回调
		}
		defer func() {
			if r := recover(); r != nil {
				streak++
				n.logger.Error(nil, "velo/cache: OnRemoved callback panic",
					"key", e.key, "cause", e.cause.String(), "error", r)
				if streak >= notifyPanicBreaker {
					disabled = true
					n.logger.Error(nil, "velo/cache: OnRemoved disabled after repeated panics",
						"panicCount", streak)
				}
			} else {
				streak = 0
			}
		}()
		n.cb(e.key, e.value, e.cause)
	}
	for e := range n.queue {
		call(e)
	}
}

// drainStop 关闭队列并最多等待 timeout，返回 consumer 是否已排空退出：
//   - true：consumer 已退出——range 循环对已关闭队列排空全部剩余事件后
//     自然结束，即"drain 完成"（所有已入队事件的回调均已执行完毕）；
//   - false：超时未确认退出（回调可能仍在阻塞中）。本方法自身不悬挂，
//     按 timeout 有界返回；close 信号已送达，consumer 会在回调返回、
//     排空剩余事件后自行退出（调用方对 >1s 阻塞回调的后果自担，
//     docs/08 §2）。
//
// 幂等：重复调用不会二次 close（对已关闭队列的 close panic 由 recover
// 吸收）；consumer 已退出后恒返回 true（done 快速路径，含 timeout<=0）。
func (n *removalNotifier[K, V]) drainStop(timeout time.Duration) bool {
	func() {
		defer func() { recover() }() // 重复 close：吸收 panic，保证幂等
		close(n.queue)
	}()
	// 快速路径：已退出恒 true（后续重复调用亦由此返回）。
	select {
	case <-n.done:
		return true
	default:
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-n.done:
		return true
	case <-timer.C:
		return false
	}
}

// Dropped 返回因队列满而被丢弃的通知累计数（Stats.DroppedNotifications
// 的数据源；仅"队列满"一种语义，docs/08 §3）。
func (n *removalNotifier[K, V]) Dropped() int64 { return n.dropped.Load() }
