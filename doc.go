// Package cache 提供高性能、并发安全的泛型内存缓存 Cache[K comparable, V any]：
// 分片存储、W-TinyLFU 淘汰、逐条目 TTL、singleflight 防击穿回源、成本预算
// （MaxCost）与异步移除通知（OnRemoved）；另提供 Redis 风格补齐 API 族——
// Clear/GetWithTTL/Expire/Size/WeightedSize/Peek/ContainsKey/Range/DeleteFunc。
// 依赖仅三个：shengyanli1982/xxh2、golang.org/x/sync/singleflight、github.com/go-logr/logr。
//
// 导入路径为 github.com/shengyanli1982/velo：
//
//	c := cache.New[string, *User](cache.Options[string, *User]{
//	    MaxCost:    1 << 30,
//	    DefaultTTL: 5 * time.Minute,
//	})
//	defer c.Close()
//
//	c.Set("u:1", user)
//	if u, ok := c.Get("u:1"); ok {
//	    use(u)
//	}
//
// 可运行示例见 ExampleCache（基础用法）与 ExampleCache_loader（回源与 Hook）。
//
// # 核心语义
//
//   - Get 命中且未过期返回 (value, true)；未命中或已过期返回 (零值, false)，
//     不返回 error。过期条目被访问时惰性删除，另有后台 janitor 以 Redis
//     activeExpireCycle 式抽样清理（非全量遍历）。
//   - Set/SetWithTTL 覆盖存活旧值（触发 OnRemoved(Replaced)）；命中已
//     过期未回收条目时先完成惰性回收（触发 OnRemoved(Expired)，不计
//     Replaced）再按新 key 插入。SetWithTTL 的 ttl <= 0 表示永不过期。
//   - GetOrLoad 未命中时经 singleflight 合并同键并发回源（Loader 恰执行
//     一次），成功写回缓存；失败时同步、锁外触发 OnLoadError 并把原始
//     error 原样传播（不包装、不吞没）。每个调用方（含 leader）只受自身
//     ctx 约束，取消返回 ctx.Err() 且不计 LoadErrors、不触发 OnLoadError；
//     Loader panic 为进程级不可恢复崩溃（调用方无法 recover）。
//   - Stats 默认开启（atomic 计数器替代 onHit/onMiss 回调），Stats() 快照
//     零堆分配。OnRemoved 设置非 nil 才启用异步通知：有界队列（1024）+
//     单 consumer goroutine、best-effort 投递（队列满丢弃并计入
//     Stats.DroppedNotifications）、回调连续 panic 10 次触发熔断。
//   - Close 幂等：停止 janitor 并排空（drain，最多 5 秒）尚未投递的移除
//     通知——Close 返回后，此前已入队的通知均已送达（OnRemoved 回调
//     持续阻塞超过 5 秒的极端情形除外）。
//
// 键由一次 xxhash64 定位：低位选择分片、完整哈希值在分片内定位条目并供
// 频率 sketch 复用（一次哈希、两处使用）。Get 命中路径零堆分配（仅
// string/int/int64/uint64 键；其他键型经 fmt.Sprint 归约、分配常驻）。
//
// # V 含多指针时的性能指南
//
// Green Tea GC「缓解但未消除」指针扫描痛点：
//
//	V 形态                 | 建议                      | 理由
//	---------------------- | ------------------------- | --------------------------------
//	无指针 / ≤2 指针字段    | 用 Cache[K, V]（值内联）   | 页内规整，GC 扫描最佳路径
//	含 ≥3 个指针字段        | 用 Cache[K, *V]（一层解引用）| 值内联时多指针散落页内触发随机跳转
//	极大（>10KB）且需共享   | 用 Cache[K, *V]            | 避免每次 Get 拷贝大值
//
// # 安全性
//
// 键由 xxhash64 定位，这是一个快速的非加密哈希函数。碰撞可被安全处理（碰撞的
// Get 报告未命中，碰撞的 Set 覆盖占用者），但 xxhash64 不具备对抗性抗碰撞
// 能力：当不可信方能够控制键的选取时，不要依赖本包实现安全敏感的键隔离。
package cache
