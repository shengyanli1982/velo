package cache

// entry 是存储在 shard.items 中的值内联（value-inline）记录。
//
// items 以键的 xxhash64 哈希值为 map 键，因此 entry 需携带原始键用于碰撞校验：
// Get 时键不一致视为未命中，Set 时覆盖占用者。
// 这种设计让淘汰 slab 保持无指针，移除路径仍能还原出完整的 K 与 V。
type entry[K comparable, V any] struct {
	key      K // 原始 key，用于哈希碰撞校验与移除回调
	value    V
	idx      uint32 // slab 下标；无淘汰结构时为 nilIdx
	expireAt int64  // UnixNano；0 = 无 TTL
	cost     int64
}
