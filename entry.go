package cache

// entry 是存储在 shard.items 中的值内联（value-inline）记录。
//
// D-1（变体 B）：items 以键的完整 xxhash64 值为 map 键，因此 entry 携带
// 原始键用于碰撞校验——Get 将键不一致的槽位视为未命中，Set 覆盖占用者。
// 正是把键存在这里，才让淘汰 slab 保持无指针（evictNode 零指针），同时
// 移除路径仍能还原出 K 与 V。
type entry[K comparable, V any] struct {
	key      K // D-1=变体 B：原始 key，用于哈希碰撞校验与移除回调
	value    V
	idx      uint32 // slab 下标；无淘汰结构期(M1)为 nilIdx
	expireAt int64  // UnixNano；0 = 无 TTL
	cost     int64
}
