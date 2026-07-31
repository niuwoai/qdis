package redis

import (
	"math"
	"strconv"
	"strings"

	"github.com/tidwall/redcon"
)

// BITFIELD / BITFIELD_RO：把一个 string 当成任意位宽整数的数组来读写。
//
// 它自带一套小语言：`GET/SET/INCRBY <type> <offset> [value]`，外加一个
// `OVERFLOW WRAP|SAT|FAIL` 开关。几处容易写错的地方：
//
//   - 类型是 `u` 或 `i` 加位宽。无符号最多 63 位（u64 不支持，因为返回值是
//     有符号 64 位整数，装不下），有符号最多 64 位。
//   - 偏移量带 `#` 前缀时以「类型宽度」为单位，不带时以位为单位：
//     `u8 #1` 等价于 `u8 8`。
//   - OVERFLOW 是**位置相关**的：它只影响其后的操作，可以在一条命令里出现
//     多次分段切换。放在末尾则对谁都不起作用。
//   - FAIL 下溢出的那一项返回 nil，其余项照常执行——不是整条命令失败。

const (
	ovfWrap = iota
	ovfSat
	ovfFail
)

// bitfieldType 是一个位域的类型描述。
type bitfieldType struct {
	signed bool
	bits   int
}

// parseBitfieldType 解析 i8 / u16 这类类型名。
func parseBitfieldType(s string) (bitfieldType, bool) {
	if len(s) < 2 {
		return bitfieldType{}, false
	}
	var t bitfieldType
	switch s[0] {
	case 'i', 'I':
		t.signed = true
	case 'u', 'U':
		t.signed = false
	default:
		return bitfieldType{}, false
	}
	n, err := strconv.Atoi(s[1:])
	if err != nil || n <= 0 {
		return bitfieldType{}, false
	}
	// 无符号只到 63 位：返回值是有符号 64 位整数，u64 装不下
	if t.signed && n > 64 {
		return bitfieldType{}, false
	}
	if !t.signed && n > 63 {
		return bitfieldType{}, false
	}
	t.bits = n
	return t, true
}

// parseBitfieldOffset 解析偏移量。带 `#` 前缀时以类型宽度为单位。
func parseBitfieldOffset(s string, t bitfieldType) (int64, bool) {
	scale := int64(1)
	if strings.HasPrefix(s, "#") {
		s = s[1:]
		scale = int64(t.bits)
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	off := n * scale
	// 与 SETBIT 同一个上限：单个 key 不超过 512MB
	if off+int64(t.bits) > maxBitOffset+1 {
		return 0, false
	}
	return off, true
}

// bitfieldOp 是解析后的一个子操作。
type bitfieldOp struct {
	kind     int // 0=GET 1=SET 2=INCRBY
	typ      bitfieldType
	offset   int64
	value    int64
	overflow int
}

const (
	bfGet = iota
	bfSet
	bfIncrBy
)

// readBits 从 buf 中读出 [offset, offset+bits) 的无符号原始值。
// 超出 buf 的位按 0 计——与 Redis 一致，未初始化的位就是 0。
func readBits(buf []byte, offset int64, bits int) uint64 {
	var v uint64
	for i := 0; i < bits; i++ {
		pos := offset + int64(i)
		byteIdx := pos >> 3
		var bit uint64
		if byteIdx < int64(len(buf)) && buf[byteIdx]&(1<<uint(7-pos&7)) != 0 {
			bit = 1
		}
		v = v<<1 | bit
	}
	return v
}

// writeBits 把 value 的低 bits 位写进 buf。buf 必须已足够长。
func writeBits(buf []byte, offset int64, bits int, value uint64) {
	for i := 0; i < bits; i++ {
		pos := offset + int64(i)
		byteIdx := pos >> 3
		mask := byte(1) << uint(7-pos&7)
		if value&(1<<uint(bits-1-i)) != 0 {
			buf[byteIdx] |= mask
		} else {
			buf[byteIdx] &^= mask
		}
	}
}

// decodeSigned 把 bits 位的原始值按补码解释成有符号数。
func decodeSigned(raw uint64, bits int) int64 {
	if bits == 64 {
		return int64(raw)
	}
	signBit := uint64(1) << uint(bits-1)
	if raw&signBit != 0 {
		return int64(raw) - int64(uint64(1)<<uint(bits))
	}
	return int64(raw)
}

// bitfieldLimits 返回该类型的取值范围。
func bitfieldLimits(t bitfieldType) (min, max int64) {
	if t.signed {
		if t.bits == 64 {
			return math.MinInt64, math.MaxInt64
		}
		max = int64(1)<<uint(t.bits-1) - 1
		return -max - 1, max
	}
	return 0, int64(uint64(1)<<uint(t.bits) - 1)
}

// applyOverflow 按溢出策略把值夹回范围内。
// ok=false 表示 FAIL 策略下发生了溢出，该项应返回 nil。
func applyOverflow(v int64, t bitfieldType, policy int) (int64, bool) {
	min, max := bitfieldLimits(t)
	if v >= min && v <= max {
		return v, true
	}
	switch policy {
	case ovfSat:
		if v > max {
			return max, true
		}
		return min, true
	case ovfFail:
		return 0, false
	}
	// WRAP：按位宽截断，正是补码的自然回绕
	if t.bits == 64 {
		return v, true
	}
	span := uint64(1) << uint(t.bits)
	raw := uint64(v) & (span - 1)
	if t.signed {
		return decodeSigned(raw, t.bits), true
	}
	return int64(raw), true
}

// incrWithOverflow 做加法并处理溢出。单独算是因为 int64 加法本身可能先溢出。
func incrWithOverflow(cur, delta int64, t bitfieldType, policy int) (int64, bool) {
	min, max := bitfieldLimits(t)
	// 先判 int64 层面的溢出，再判类型范围——否则 sum 本身就已经回绕了
	if delta > 0 && cur > math.MaxInt64-delta {
		if policy == ovfFail {
			return 0, false
		}
		if policy == ovfSat {
			return max, true
		}
	} else if delta < 0 && cur < math.MinInt64-delta {
		if policy == ovfFail {
			return 0, false
		}
		if policy == ovfSat {
			return min, true
		}
	}
	return applyOverflow(cur+delta, t, policy)
}

// parseBitfieldOps 解析全部子操作。
func parseBitfieldOps(args []string, readOnly bool) ([]bitfieldOp, string) {
	ops := make([]bitfieldOp, 0, 4)
	overflow := ovfWrap

	for i := 0; i < len(args); i++ {
		switch {
		// OVERFLOW 在 BITFIELD_RO 里是允许的：只有 GET 时它本就不起作用，
		// Redis 只拦 SET/INCRBY，不拦这个开关
		case equalsIgnoreCase(args[i], "OVERFLOW"):
			if i+1 >= len(args) {
				return nil, errMsgSyntax
			}
			switch {
			case equalsIgnoreCase(args[i+1], "WRAP"):
				overflow = ovfWrap
			case equalsIgnoreCase(args[i+1], "SAT"):
				overflow = ovfSat
			case equalsIgnoreCase(args[i+1], "FAIL"):
				overflow = ovfFail
			default:
				return nil, "ERR Invalid OVERFLOW type specified"
			}
			i++

		case equalsIgnoreCase(args[i], "GET"):
			if i+2 >= len(args) {
				return nil, errMsgSyntax
			}
			t, ok := parseBitfieldType(args[i+1])
			if !ok {
				return nil, errMsgBitfieldType
			}
			off, ok2 := parseBitfieldOffset(args[i+2], t)
			if !ok2 {
				return nil, errMsgBitfieldOffset
			}
			ops = append(ops, bitfieldOp{kind: bfGet, typ: t, offset: off, overflow: overflow})
			i += 2

		case equalsIgnoreCase(args[i], "SET"), equalsIgnoreCase(args[i], "INCRBY"):
			if readOnly {
				return nil, "ERR BITFIELD_RO only supports the GET subcommand"
			}
			if i+3 >= len(args) {
				return nil, errMsgSyntax
			}
			t, ok := parseBitfieldType(args[i+1])
			if !ok {
				return nil, errMsgBitfieldType
			}
			off, ok2 := parseBitfieldOffset(args[i+2], t)
			if !ok2 {
				return nil, errMsgBitfieldOffset
			}
			v, err := strconv.ParseInt(args[i+3], 10, 64)
			if err != nil {
				return nil, errMsgNotInteger
			}
			kind := bfSet
			if equalsIgnoreCase(args[i], "INCRBY") {
				kind = bfIncrBy
			}
			ops = append(ops, bitfieldOp{kind: kind, typ: t, offset: off, value: v, overflow: overflow})
			i += 3

		default:
			return nil, errMsgSyntax
		}
	}
	return ops, ""
}

const (
	errMsgBitfieldType = "ERR Invalid bitfield type. Use something like i16 u8. " +
		"Note that u64 is not supported but i64 is."
	errMsgBitfieldOffset = "ERR bit offset is not an integer or out of range"
)

// cmdBitField 处理 BITFIELD / BITFIELD_RO。
func (s *Server) cmdBitField(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string, readOnly bool) {
	name := "BITFIELD"
	if readOnly {
		name = "BITFIELD_RO"
	}
	if len(args) < 1 {
		conn.WriteError(errWrongArgs(name))
		return
	}
	ops, errMsg := parseBitfieldOps(args[1:], readOnly)
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	key := args[0]

	// 只读形态不需要写锁，也不该创建 key
	if readOnly || !hasBitfieldWrite(ops) {
		tenant.mu.RLock()
		defer tenant.mu.RUnlock()
		if db.wrongTypeUnsafe(key, TypeString) {
			conn.WriteError(ErrMsgWrongType)
			return
		}
		var cur []byte
		if !db.keyExpiredNowUnsafe(key) {
			cur, _ = db.stringBytes(key)
		}
		conn.WriteArray(len(ops))
		for _, op := range ops {
			writeBitfieldGet(conn, cur, op)
		}
		return
	}

	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(key)
	if db.wrongTypeUnsafe(key, TypeString) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	cur, _ := db.stringBytes(key)

	// 先算出需要的总长度，一次性扩好；边算边扩会让配额判定变得零碎
	needLen := len(cur)
	for _, op := range ops {
		if op.kind == bfGet {
			continue
		}
		if end := int((op.offset + int64(op.typ.bits) + 7) / 8); end > needLen {
			needLen = end
		}
	}
	if needLen > len(cur) {
		delta := int64(needLen-len(cur)) + db.newKeyBaseCharge(key)
		if tenant.StorageMode() == StorageModeDiskKV {
			delta = db.newKeyBaseCharge(key)
		}
		if !tenant.hasRoomUnsafe(delta) {
			conn.WriteError(errMsgMemoryLimit)
			return
		}
	}
	buf := make([]byte, needLen)
	copy(buf, cur)

	results := make([]struct {
		value int64
		null  bool
	}, len(ops))

	for i, op := range ops {
		raw := readBits(buf, op.offset, op.typ.bits)
		old := int64(raw)
		if op.typ.signed {
			old = decodeSigned(raw, op.typ.bits)
		}
		switch op.kind {
		case bfGet:
			results[i].value = old
		case bfSet:
			v, ok := applyOverflow(op.value, op.typ, op.overflow)
			if !ok {
				results[i].null = true
				continue
			}
			// SET 返回**旧值**，写入的是新值
			results[i].value = old
			writeBits(buf, op.offset, op.typ.bits, uint64(v))
		case bfIncrBy:
			v, ok := incrWithOverflow(old, op.value, op.typ, op.overflow)
			if !ok {
				results[i].null = true
				continue
			}
			results[i].value = v
			writeBits(buf, op.offset, op.typ.bits, uint64(v))
		}
	}

	// 位域是原地改值，与 SETBIT 一样保留 TTL
	db.updateStringEntryUnsafe(key, string(buf))

	conn.WriteArray(len(results))
	for _, r := range results {
		if r.null {
			conn.WriteNull()
			continue
		}
		conn.WriteInt64(r.value)
	}
}

func hasBitfieldWrite(ops []bitfieldOp) bool {
	for _, op := range ops {
		if op.kind != bfGet {
			return true
		}
	}
	return false
}

func writeBitfieldGet(conn redcon.Conn, buf []byte, op bitfieldOp) {
	raw := readBits(buf, op.offset, op.typ.bits)
	if op.typ.signed {
		conn.WriteInt64(decodeSigned(raw, op.typ.bits))
		return
	}
	conn.WriteInt64(int64(raw))
}
