package redis

import (
	"hash/fnv"
	"math"
	"math/bits"

	"github.com/tidwall/redcon"
)

// HyperLogLog：基数估算。
//
// 与 Redis 一致，HLL 存成普通 string——因此它同样受类型校验与内存计量约束，
// 也能被 DEL/EXPIRE/RENAME 等键命令正常处理。
//
// 存储格式是 qlite 私有的（魔数 + 每寄存器一字节的稠密表），**不与真实
// Redis 的 HLL 二进制格式互通**：Redis 用 6 位打包加稀疏编码，兼容它需要
// 实现整套编码，而我们本来就只做 qlite↔qlite 复制，没有互通需求。
// 代价是每个 HLL key 固定 16KB（Redis 稠密表是 12KB），换来实现简单、
// 无位打包开销。
//
// 写路径的关键：PFADD 先算出寄存器该有的值，**只有真的变大才复制整串**。
// HLL 的性质决定了绝大多数 add 不会抬高任何寄存器，这条快路径覆盖了
// 稳态下几乎所有调用，避免了每次 add 都 memcpy 16KB。
const (
	hllPrecision = 14                // 寄存器数量的位数
	hllRegisters = 1 << hllPrecision // 16384
	hllHeaderLen = 8                 // 魔数长度
	hllTotalLen  = hllHeaderLen + hllRegisters
)

var hllMagic = [hllHeaderLen]byte{'Q', 'L', 'I', 'T', 'E', 'H', 'L', 'L'}

// errNotHLL 与 Redis 的文案一致，客户端库据此识别。
const errNotHLL = "WRONGTYPE Key is not a valid HyperLogLog string value."

// newHLL 返回一个空的 HLL 串。
func newHLL() []byte {
	buf := make([]byte, hllTotalLen)
	copy(buf, hllMagic[:])
	return buf
}

// validHLL 报告串是否为合法的 HLL 表示。
func validHLL(s []byte) bool {
	return len(s) == hllTotalLen && string(s[:hllHeaderLen]) == string(hllMagic[:])
}

// hllRegisterFor 计算元素落在哪个寄存器、以及该寄存器应有的值。
//
// 取 64 位哈希：低 14 位定位寄存器，其余高位里第一个 1 的位置（从 1 计）
// 作为寄存器值——这是 HLL 的标准构造。
func hllRegisterFor(element string) (idx int, val byte) {
	h := fnv.New64a()
	h.Write([]byte(element))
	sum := h.Sum64()

	idx = int(sum & (hllRegisters - 1))
	rest := sum >> hllPrecision
	// 剩余 50 位；全 0 时前导零个数按上限计
	if rest == 0 {
		return idx, byte(64 - hllPrecision + 1)
	}
	return idx, byte(bits.TrailingZeros64(rest) + 1)
}

// hllCount 按标准 HLL 估算基数，含小基数与大基数的修正。
func hllCount(registers []byte) uint64 {
	var sum float64
	zeros := 0
	for _, r := range registers {
		sum += 1.0 / math.Pow(2, float64(r))
		if r == 0 {
			zeros++
		}
	}
	const alpha = 0.7213 / (1 + 1.079/hllRegisters)
	estimate := alpha * hllRegisters * hllRegisters / sum

	// 小基数用线性计数修正：寄存器大量为空时 HLL 本身偏差很大
	if estimate <= 2.5*hllRegisters && zeros > 0 {
		return uint64(hllRegisters * math.Log(float64(hllRegisters)/float64(zeros)))
	}
	return uint64(estimate)
}

// loadHLL 读出 key 的 HLL 表示。返回 ok=false 表示类型或格式不合法，
// 此时错误已写回客户端。
func loadHLL(conn redcon.Conn, db *RedisDB, key string) ([]byte, bool, bool) {
	if db.wrongTypeUnsafe(key, TypeString) {
		conn.WriteError(ErrMsgWrongType)
		return nil, false, false
	}
	if db.keyExpiredNowUnsafe(key) {
		return nil, false, true
	}
	cur, exists := db.stringBytes(key)
	if !exists {
		return nil, false, true
	}
	if !validHLL(cur) {
		conn.WriteError(errNotHLL)
		return nil, false, false
	}
	return cur, true, true
}

// cmdPFAdd 处理 PFADD key [element ...]，返回基数估算是否可能发生了变化。
func (s *Server) cmdPFAdd(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 1 {
		conn.WriteError("ERR wrong number of arguments for 'PFADD' command")
		return
	}
	key := args[0]
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(key)

	cur, exists, ok := loadHLL(conn, db, key)
	if !ok {
		return
	}

	// 先只算「哪些寄存器要抬高」，不碰存储。稳态下这一步通常什么都不改，
	// 于是整个命令退化成纯读——这是避免每次 PFADD 复制 16KB 的关键。
	type update struct {
		idx int
		val byte
	}
	var updates []update
	for _, el := range args[1:] {
		idx, val := hllRegisterFor(el)
		var old byte
		if exists {
			old = cur[hllHeaderLen+idx]
		}
		// 同一批里可能对同一寄存器多次抬高，取最大
		for _, u := range updates {
			if u.idx == idx && u.val > old {
				old = u.val
			}
		}
		if val > old {
			updates = append(updates, update{idx, val})
		}
	}

	if exists && len(updates) == 0 {
		conn.WriteInt(0)
		return
	}

	var buf []byte
	if exists {
		// 必须复制：PFADD 要改动已有寄存器，不能在原 buffer 上原地改
		buf = append([]byte(nil), cur...)
	} else {
		buf = newHLL()
		charge := int64(hllTotalLen) + db.newKeyBaseCharge(key)
		if !tenant.hasRoomUnsafe(charge) {
			conn.WriteError(errMsgMemoryLimit)
			return
		}
	}
	for _, u := range updates {
		if buf[hllHeaderLen+u.idx] < u.val {
			buf[hllHeaderLen+u.idx] = u.val
		}
	}
	db.updateStringEntryUnsafe(key, string(buf))
	conn.WriteInt(1)
}

// cmdPFCount 处理 PFCOUNT key [key ...]。多 key 时先合并再估算。
func (s *Server) cmdPFCount(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 1 {
		conn.WriteError("ERR wrong number of arguments for 'PFCOUNT' command")
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	merged := make([]byte, hllRegisters)
	any := false
	for _, key := range args {
		cur, exists, ok := loadHLL(conn, db, key)
		if !ok {
			return
		}
		if !exists {
			continue
		}
		any = true
		for i := 0; i < hllRegisters; i++ {
			if r := cur[hllHeaderLen+i]; r > merged[i] {
				merged[i] = r
			}
		}
	}
	if !any {
		conn.WriteInt(0)
		return
	}
	conn.WriteInt64(int64(hllCount(merged)))
}

// cmdPFMerge 处理 PFMERGE destkey [sourcekey ...]
func (s *Server) cmdPFMerge(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 1 {
		conn.WriteError("ERR wrong number of arguments for 'PFMERGE' command")
		return
	}
	dst := args[0]
	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	buf := newHLL()
	// 目标自身也参与合并（Redis 语义：结果是并集，不丢原有基数）
	for _, key := range args {
		db.expireIfNeededUnsafe(key)
		cur, exists, ok := loadHLL(conn, db, key)
		if !ok {
			return
		}
		if !exists {
			continue
		}
		for i := 0; i < hllRegisters; i++ {
			if r := cur[hllHeaderLen+i]; r > buf[hllHeaderLen+i] {
				buf[hllHeaderLen+i] = r
			}
		}
	}

	oldSize := db.estimateKeyMemoryUnsafe(dst)
	if !tenant.hasRoomUnsafe(int64(hllTotalLen) + db.newKeyBaseCharge(dst) - oldSize) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}
	// PFMERGE 把目标自身也并进来，语义上是原地扩充而非替换，故保留 TTL
	db.updateStringEntryUnsafe(dst, string(buf))
	conn.WriteString("OK")
}
