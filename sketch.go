package cache

import (
	"math"
	"math/bits"
	"sync"
	"sync/atomic"
)

// 包内常量（C0.1#6：一律不进 Options、不对外暴露）。
const (
	// sketchColumns 是生产规格的全局频率 sketch 列数（I-1 裁决：对应
	// docs/05 百万 key 规格，CMS 本体恰占 2MB）。
	sketchColumns = 1 << 20

	// sketchRows 是 CMS 行数（独立哈希个数），docs/05 §2.5：4 行 × 4bit。
	sketchRows = 4

	// counterMax 是 4bit 计数器的饱和值。
	counterMax = 15

	// nibbleHalveMask 用于老化时逐 nibble 减半：(x>>1) 会把每个 nibble 的
	// 高位挪进相邻 nibble 的 bit3，&0x7777… 恰好剔除这些串位。
	nibbleHalveMask = 0x7777777777777777

	// bpEntries 是 bpWrapper 的缓冲深度：每满 64 次访问批量刷新一次全局
	// sketch，将原子 CAS 争用降低约 64×。
	bpEntries = 64
)

// sketch 是全局共享的频率估算结构（W-TinyLFU 准入决策的数据源，
// docs/05 §2.5）：
//
//   - cms：Count-Min Sketch，4 行 × 列数 × 4bit 计数器，每 uint64 打包
//     16 个计数；行主序布局，行 r 占词区间 [r*列数/16, (r+1)*列数/16)。
//   - doorkeeper：bloom 位图（每列 1 bit），拦截一次性 key，避免其污染
//     CMS 频率计数；位图下标取 Kirsch-Mitzenmacher 族第 4 槽位。
//
// 全局共享一份；per-shard bpWrapper 批量重放访问记录（见 bpWrapper）。
//
// 并发契约：increment/estimate/reset 可被多 goroutine 并发调用——数据面
// （cms/doorkeeper 的每个字）全部经 sync/atomic 读改写，记账面（added）
// 由实例级 agingMu 串行化。任何 CAS 失败即放弃本次更新：频率估算是
// 近似性契约，丢失更新可容忍（以此换取热路径无锁）。
type sketch struct {
	cms        []uint64 // 4 行 × 列数 × 4bit 计数，每 uint64 打包 16 个计数
	doorkeeper []uint64 // bloom 位图：过滤一次性 key，避免污染 CMS 频率计数
	mask       uint32   // 列数-1（列数恒为 2 的幂，下标推导依赖此掩码取模）
	// added：已记账的累计重放样本（bpWrapper 每 flush 经 accountAdded 批量
	// 合并记账，仅 agingMu 内访问）；sampleSize：老化阈值 = 10×len(cms)。
	// 两者是契约固定的普通 int 字段（CR-3，不可改为原子类型），读写必须
	// 在 agingMu 内互斥进行。
	added, sampleSize int
	// agingMu 串行化本实例的老化记账段（accountAdded/maybeAge/reset 的
	// added 读写）。P1-1 修复（实现期裁决 2026-11-30）：由包级锁降为实例
	// 字段——消除跨实例锁争用耦合（修复前所有实例、所有分片的记账共享一
	// 把全局锁，profile：读路径 increment 的 35% 是 agingMu Lock/Unlock）。
	// C-2 修复 2026-11-30：扫掠移出 agingMu，锁仅保护记账——修复前
	// maybeAge 的 ~0.6ms 全表扫掠全程持锁，数据路径 accountAdded（持分片
	// 锁）阻塞等锁 → 停顿波传导全部繁忙分片；现在锁内只有 ns 级阈值检查
	// 与 added 加减。扫掠本体（sweep）无需锁保护：CMS/doorkeeper 数据面
	// 全程走原子 CAS/Load（近似性契约）。叶子锁纪律：持有期间禁止获取任
	// 何分片锁——数据路径在分片锁内经 flush 记账（shard.mu → agingMu），
	// janitor 的 maybeAge 不持分片锁（agingMu 单点），锁序无环。
	agingMu sync.Mutex
}

// newSketch 分配一个列规模约为 maxEntries 的频率 sketch：列数向上取整为
// 2 的幂（mask 依赖 2 的幂取模），最小 16 列以保证每行至少一个打包词。
// 生产规格为 newSketch(sketchColumns)：CMS 2MB + doorkeeper 128KB
// ≈ 2.13MB，满足 ≤2.5MB 的内存包络（docs/05 §2.5）。
func newSketch(maxEntries int) *sketch {
	columns := 16
	if maxEntries > columns {
		columns = 1 << bits.Len64(uint64(maxEntries-1))
	}
	words := columns / 16 * sketchRows // 行主序：每行 columns/16 个打包词
	return &sketch{
		cms:        make([]uint64, words),
		doorkeeper: make([]uint64, (columns+63)/64),
		mask:       uint32(columns - 1),
		sampleSize: 10 * words, // = 10×len(cms)（CR-3 契约公式）
	}
}

// increment 记录一次 keyHash 的访问。流程（CR-3 / docs/05 §2.5）：
//
//  1. doorkeeper 未命中（首见）→ 仅置位图位，不进 CMS——一次性 key 不
//     消耗计数带宽，防止长尾污染频率信息；
//  2. doorkeeper 命中（再见）→ Kirsch-Mitzenmacher 派生 4 个列下标：
//     col_r = (h1 + r*h2) & mask（h1=keyHash 低 32 位、h2=高 32 位），
//     对每行对应 nibble 做 +1，饱和于 counterMax。
//
// CR-3 契约修订（实现期裁决 2026-11-30，P1-1）：老化记账不再内联于本
// 函数——记账合并到 bpWrapper flush 路径（accountAdded，锁获取降 64×），
// reset 触发移交 janitor（maybeAge，分片锁外执行）。修复前每次 doorkeeper
// 命中都在触发者的分片锁内取包级 agingMu 记账，added 越阈时 ~1ms 的
// resetLocked 同步占据分片锁 → 全分片+跨实例停顿（冲突 NFR-1 P99）。
//
// 并发安全：数据面全部 atomic CAS 读改写；CAS 失败即放弃本次更新
// （丢失更新可容忍——近似性契约，避免为此引入锁）。
func (s *sketch) increment(keyHash uint64) {
	h1 := keyHash & math.MaxUint32
	h2 := keyHash >> 32

	// doorkeeper 位取 KM 族第 4 槽位（与 CMS 四行不同的线性组合，降低同源碰撞）。
	dkCol := (h1 + sketchRows*h2) & uint64(s.mask)
	dkWord := &s.doorkeeper[dkCol>>6]
	dkBit := uint64(1) << (dkCol & 63)
	if old := atomic.LoadUint64(dkWord); old&dkBit == 0 {
		// 首见：仅置位后返回，不进 CMS。CAS 失败 = 并发置位或 reset 清零
		// 扰动了该词，放弃本次样本（下次观察会重试置位）。
		atomic.CompareAndSwapUint64(dkWord, old, old|dkBit)
		return
	}

	// 再见：4 行各自定位列并 +1。
	wordsPerRow := len(s.cms) / sketchRows
	for r := range sketchRows {
		col := (h1 + uint64(r)*h2) & uint64(s.mask)
		word := &s.cms[r*wordsPerRow+int(col>>4)]
		shift := (col & 15) << 2
		cur := atomic.LoadUint64(word)
		if (cur>>shift)&counterMax == counterMax {
			continue // 已饱和：该行停止累加
		}
		// 整词加 1<<shift 即目标 nibble +1：已排除饱和，不会进位串到相邻 nibble。
		// CAS 失败 = 并发修改了本词，放弃该行更新（丢失更新可容忍）。
		atomic.CompareAndSwapUint64(word, cur, cur+(1<<shift))
	}
}

// accountAdded 将 n 个重放样本一次性合并记账（P1-1 修复，实现期裁决
// 2026-11-30）：bpWrapper 每 flush 调用一次（n=64），aging 锁获取相比
// 逐 increment 记账降低 64×。记账无条件计入整批重放样本（含首见样本，
// 老口径只计 doorkeeper 命中——老化节奏因此略提前，采样老化本就是近似
// 语义，可接受）。本函数不触发 reset：数据路径永不老化，阈值检查与执行
// 移交 janitor 的 maybeAge。锁内仅一次 int 加法，热路径零分配不变。
func (s *sketch) accountAdded(n int) {
	s.agingMu.Lock()
	s.added += n
	s.agingMu.Unlock()
}

// maybeAge 检查并执行至多一次采样老化（CR-3 契约修订，实现期裁决
// 2026-11-30：reset 触发点从 increment 内联改为 janitor）。由 janitor 每
// tick（100ms）调用一次，调用点不得持有任何分片锁（agingMu 是叶子锁，
// 持有期间禁止获取分片锁——数据路径在分片锁内取本锁，反序会死锁）。
//
// C-2 修复 2026-11-30：扫掠移出 agingMu，锁仅保护记账。added ≥ sampleSize
// 时锁内只做 added 归零（ns 级），扫掠本体（CMS nibble 减半 + doorkeeper
// 清零，生产规格 ~0.6ms）在锁外执行。修复前扫掠全程持锁：数据路径
// accountAdded（持分片锁）阻塞等锁 → 停顿波传导全部繁忙分片（P99 结构
// 性风险）。锁外扫掠的正确性依据：数据面本就是无锁并发设计（increment/
// estimate 全 atomic CAS，CAS 失败放弃的近似性契约），扫掠的 CAS/Store
// 与并发 increment 天然可组合，无需互斥。
//
// 防双扫掠不变量：maybeAge 的唯一调用方是每 Cache 单 janitor goroutine
// （maintenance 内串行调用），单调用方是防止并发双 reset 的真正机制；
// agingMu 只保护阈值检查与 added 记账，不承担扫掠互斥。
//
// 节奏语义：added 归零先于扫掠，扫掠期间的新增记账归入下一周期（老化
// 节奏漂移 ≤1 次扫掠时长，采样老化本就是近似语义，可接受）。每 tick 至
// 多一次，不循环追补：连续两次减半会过度清零（减半非幂等）；超出阈值
// 的 excess 样本随 added=0 直接丢弃，老化节奏漂移 ≤100ms——对频率判别
// 无实质影响。
func (s *sketch) maybeAge() {
	s.agingMu.Lock()
	if s.added < s.sampleSize {
		s.agingMu.Unlock()
		return
	}
	s.added = 0 // 归零先于扫掠：扫掠期间的记账归入下一周期
	s.agingMu.Unlock()
	s.sweep()
}

// estimate 返回 keyHash 的频率估计值：doorkeeper 未命中 → 0（一次性 key
// 或已被老化清空）；命中 → 取 4 行计数的最小值（CMS 标准读法：min 抑制
// 碰撞噪声，对进入 CMS 的计数保证只高不低）。并发安全：全程 atomic load，
// 与 increment/reset 的 CAS 写无互斥需求。
func (s *sketch) estimate(keyHash uint64) uint8 {
	h1 := keyHash & math.MaxUint32
	h2 := keyHash >> 32

	dkCol := (h1 + sketchRows*h2) & uint64(s.mask)
	if atomic.LoadUint64(&s.doorkeeper[dkCol>>6])&(uint64(1)<<(dkCol&63)) == 0 {
		return 0
	}

	wordsPerRow := len(s.cms) / sketchRows
	best := uint8(counterMax)
	for r := range sketchRows {
		col := (h1 + uint64(r)*h2) & uint64(s.mask)
		v := atomic.LoadUint64(&s.cms[r*wordsPerRow+int(col>>4)])
		if n := uint8((v >> ((col & 15) << 2)) & counterMax); n < best {
			best = n
		}
	}
	return best
}

// reset 执行采样老化（docs/05 §2.5）：
//
//   - CMS 每个 nibble 向下减半：(x>>1)&0x7777…，冷热 key 的相对频率差
//     保留，整体计数随时间衰减；
//   - doorkeeper 全量清零：所有 key 重建"首见"语义（一次性 key 重新获得
//     免费通道，存量热 key 需一次重观察才恢复 estimate 读数）；
//   - added 归零，重新记账。
//
// C-2 修复 2026-11-30：扫掠移出 agingMu，锁仅保护记账——added 归零在锁
// 内、扫掠在锁外执行（与 maybeAge 复用同一 sweep 本体）。对外可观测语义
// 不变：单线程调用（现有唯一使用形态：测试/基准）返回时减半、清零、记账
// 归零全部完成。
//
// 并发契约：可与 increment/estimate 并发调用。cms 词用 CAS 循环保证每词
// 在本轮恰好减半一次（争用下基于最新值重算重试）；doorkeeper 用 atomic
// Store 清零。
//
// 注：runbook 曾提及 doorkeeper "双 buffer 轮转清零"，但 CR-3 契约结构体
// 只有单一 doorkeeper 字段——切片头交换在无锁并发读下无法 race-free
// （除非为全部读路径引入全局读写锁，得不偿失），故采用就地原子清零，
// 语义等价（reset 后位图全零），符合"简单不炫技"。
func (s *sketch) reset() {
	s.agingMu.Lock()
	s.added = 0
	s.agingMu.Unlock()
	s.sweep()
}

// sweep 是老化扫掠本体（reset/maybeAge 共用；C-2 修复 2026-11-30：自原
// resetLocked 拆出，全程不持 agingMu——数据面本就是无锁并发设计，扫掠的
// atomic CAS/Store 与 increment/estimate 的原子读写天然可组合，CAS 失败
// 放弃属近似性契约）。不触碰 added：记账归零由调用方在 agingMu 内完成。
func (s *sketch) sweep() {
	for i := range s.cms {
		for {
			old := atomic.LoadUint64(&s.cms[i])
			if atomic.CompareAndSwapUint64(&s.cms[i], old, (old>>1)&nibbleHalveMask) {
				break
			}
			// CAS 失败 = 并发 increment 刚改写了本词：基于最新值重试，
			// 保证"每词在本轮减半恰好一次"。
		}
	}
	for i := range s.doorkeeper {
		atomic.StoreUint64(&s.doorkeeper[i], 0)
	}
}

// bpWrapper 是 per-shard 频率缓冲（Batch-Process wrapper，docs/05 §2.5）：
// 先在本地攒满 64 个 keyHash，再一次性重放到全局 sketch，把对全局结构的
// 原子 CAS 争用降低约 64×。非并发安全——每个 shard 独占一个实例，由
// 调用方（分片锁）保证串行访问。值类型、零指针、record 全程零分配。
type bpWrapper struct {
	buf [64]uint64 // 本地聚合的 keyHash ring buffer（64 entry）
	n   uint8      // 当前填充计数；满 64 触发一次全局 sketch 批量刷新
}

// record 缓冲一次访问频率；缓冲满（64）时按序把全部 keyHash 重放到 sk，
// 并对整批做一次合并老化记账（P1-1 修复，实现期裁决 2026-11-30：一次
// flush 只取一次 aging 锁，锁获取降 64×），随后归零计数。前 63 次调用
// 完全不触达 sketch（降争用的来源）；部分缓冲（<64 未满）不记账——
// 记账漂移 ≤63/分片，相对百万级 sampleSize 可忽略。零分配。
func (b *bpWrapper) record(keyHash uint64, sk *sketch) {
	b.buf[b.n] = keyHash
	b.n++
	if b.n == bpEntries {
		for i := range b.buf {
			sk.increment(b.buf[i])
		}
		sk.accountAdded(bpEntries) // 合并记账；不触发 reset（数据路径永不老化）
		b.n = 0
	}
}
