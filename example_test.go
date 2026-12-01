// 可运行示例（godoc）：package cache_test 采用外部测试包形态，import 写法
// 与真实调用方完全一致。示例输出（// Output: 注释）为英文——console 输出
// 统一英文的项目约定。

package cache_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	cache "github.com/shengyanli1982/velo"
)

// ExampleCache 演示基础用法：Set/Get/Delete 与 Stats 计数器快照。
func ExampleCache() {
	c := cache.New[string, string](cache.Options[string, string]{
		Shards:     4,           // 分片数（New 归一化为 2 的幂）
		DefaultTTL: time.Minute, // Set 应用的默认 TTL；0 = 永不过期
	})
	defer c.Close()

	c.Set("greeting", "hello") // 以 DefaultTTL 写入
	if v, ok := c.Get("greeting"); ok {
		fmt.Println("hit:", v)
	}

	c.Delete("greeting") // 移除；key 不存在时为 no-op
	if _, ok := c.Get("greeting"); !ok {
		fmt.Println("after delete: miss")
	}

	s := c.Stats() // atomic 计数器快照：零堆分配
	fmt.Printf("hits=%d misses=%d\n", s.Hits, s.Misses)

	// Output:
	// hit: hello
	// after delete: miss
	// hits=1 misses=1
}

// ExampleCache_loader 演示 GetOrLoad 的 singleflight 防击穿回源，以及
// OnRemoved（异步移除通知）与 OnLoadError（同步、锁外的回源失败回调）
// 两个 Hook 的配合。
func ExampleCache_loader() {
	ctx := context.Background()
	errSourceDown := errors.New("source unavailable")

	// OnRemoved 在库内单个 consumer goroutine 执行；Close 会排空通知队列，
	// 因此 Close 返回后读取 removed 是安全的（happens-before 已建立）。
	var removed []string
	c := cache.New[string, string](cache.Options[string, string]{
		Shards: 2,
		Loader: func(ctx context.Context, key string) (string, error) {
			if key == "bad" {
				return "", errSourceDown
			}
			return "value-of-" + key, nil // 相同 key 的并发回源被 singleflight 合并
		},
		OnRemoved: func(key string, _ string, cause cache.RemovalCause) {
			removed = append(removed, key+":"+cause.String())
		},
		OnLoadError: func(key string, err error) {
			fmt.Println("load error:", err) // 同步、锁外：集中式告警点
		},
	})

	v, err := c.GetOrLoad(ctx, "user:1") // 未命中 → 回源 → 写回缓存
	fmt.Println("loaded:", v, err)
	v, _ = c.GetOrLoad(ctx, "user:1") // 命中：不再触发 Loader
	fmt.Println("cached:", v)

	_, err = c.GetOrLoad(ctx, "bad") // 回源失败：先 OnLoadError，再把 err 原样传播
	fmt.Println("propagated:", err)

	c.Delete("user:1") // → 产生 Deleted 移除通知
	c.Close()          // 排空通知队列：返回时全部回调已执行完毕
	fmt.Println("removed:", removed)

	// Output:
	// loaded: value-of-user:1 <nil>
	// cached: value-of-user:1
	// load error: source unavailable
	// propagated: source unavailable
	// removed: [user:1:deleted]
}
