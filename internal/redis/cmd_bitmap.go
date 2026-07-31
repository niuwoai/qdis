package redis

import (
	"math/bits"
	"strconv"
	"strings"

	"github.com/tidwall/redcon"
)

// 位图命令。与 Redis 一致，位图就是普通的 string——SETBIT 写出来的值
// GET 能读到，SET 写进去的值 GETBIT 也能读。
//
// 存储上 string 是 Go 的不可变 string，改一个 bit 需要复制整串。
// 因此写命令一律**先判断是否真的需要改**：SETBIT 目标位已是该值时直接返回，
// 不产生任何复制。位图的典型用法（按日打标、去重标记）大量是重复置位，
// 这条快路径能覆盖其中大部分。
// 已知代价：确实改变某一位时是 O(n) 复制；n 是位图字节数。

// maxBitOffset 限制单个位图的大小上限（512MB，与 Redis 相同），
// 防止一次 SETBIT 就把租户内存打满。
const maxBitOffset = 4*1024*1024*1024 - 1

// parseBitOffset 解析并校验位偏移量。
func parseBitOffset(arg string) (int64, bool) {
	n, err := strconv.ParseInt(arg, 10, 64)
	if err != nil || n < 0 || n > maxBitOffset {
		return 0, false
	}
	return n, true
}

// cmdSetBit 处理 SETBIT key offset value，返回该位的旧值。
func (s *Server) cmdSetBit(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 3 {
		conn.WriteError(errWrongArgs("SETBIT"))
		return
	}
	offset, ok := parseBitOffset(args[1])
	if !ok {
		conn.WriteError("ERR bit offset is not an integer or out of range")
		return
	}
	bitVal, err := strconv.Atoi(args[2])
	if err != nil || (bitVal != 0 && bitVal != 1) {
		conn.WriteError("ERR bit is not an integer or out of range")
		return
	}

	key := args[0]
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(key)
	if db.wrongTypeUnsafe(key, TypeString) {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	cur, _ := db.stringBytes(key)
	byteIdx := int(offset >> 3)
	bitMask := byte(1) << uint(7-offset&7)

	old := 0
	if byteIdx < len(cur) && cur[byteIdx]&bitMask != 0 {
		old = 1
	}
	// 快路径：值没变就什么都不做，省掉整串复制
	if old == bitVal && byteIdx < len(cur) {
		conn.WriteInt(old)
		return
	}

	need := byteIdx + 1
	newLen := len(cur)
	if need > newLen {
		newLen = need
	}
	delta := int64(newLen-len(cur)) + db.newKeyBaseCharge(key)
	if tenant.StorageMode() == StorageModeDiskKV {
		delta = db.newKeyBaseCharge(key)
	}
	if !tenant.hasRoomUnsafe(delta) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}

	buf := make([]byte, newLen)
	copy(buf, cur)
	if bitVal == 1 {
		buf[byteIdx] |= bitMask
	} else {
		buf[byteIdx] &^= bitMask
	}
	// SETBIT 是原地改值，保留 TTL——按日位图常带 EXPIRE，抹掉就永生了
	db.updateStringEntryUnsafe(key, string(buf))
	conn.WriteInt(old)
}

// cmdGetBit 处理 GETBIT key offset
func (s *Server) cmdGetBit(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 2 {
		conn.WriteError(errWrongArgs("GETBIT"))
		return
	}
	offset, ok := parseBitOffset(args[1])
	if !ok {
		conn.WriteError("ERR bit offset is not an integer or out of range")
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	if db.wrongTypeUnsafe(args[0], TypeString) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	if db.keyExpiredNowUnsafe(args[0]) {
		conn.WriteInt(0)
		return
	}
	cur, _ := db.stringBytes(args[0])
	byteIdx := int(offset >> 3)
	if byteIdx >= len(cur) {
		conn.WriteInt(0)
		return
	}
	if cur[byteIdx]&(byte(1)<<uint(7-offset&7)) != 0 {
		conn.WriteInt(1)
	} else {
		conn.WriteInt(0)
	}
}

// bitRange 把 start/end 归一化为 [0, size) 内的闭区间下标。
// 负数表示从尾部计数；返回 ok=false 表示区间为空。
func bitRange(start, end int64, size int64) (int64, int64, bool) {
	if start < 0 {
		start += size
	}
	if end < 0 {
		end += size
	}
	if start < 0 {
		start = 0
	}
	if end >= size {
		end = size - 1
	}
	if size == 0 || start > end || start >= size {
		return 0, 0, false
	}
	return start, end, true
}

// cmdBitCount 处理 BITCOUNT key [start end [BYTE|BIT]]
func (s *Server) cmdBitCount(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 1 && len(args) != 3 && len(args) != 4 {
		conn.WriteError(errWrongArgs("BITCOUNT"))
		return
	}
	byBit := false
	if len(args) == 4 {
		switch {
		case equalsIgnoreCase(args[3], "BIT"):
			byBit = true
		case equalsIgnoreCase(args[3], "BYTE"):
		default:
			conn.WriteError(errMsgSyntax)
			return
		}
	}

	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	if db.wrongTypeUnsafe(args[0], TypeString) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	var cur []byte
	if !db.keyExpiredNowUnsafe(args[0]) {
		cur, _ = db.stringBytes(args[0])
	}
	if len(args) == 1 {
		conn.WriteInt(countBits(cur))
		return
	}

	start, err1 := strconv.ParseInt(args[1], 10, 64)
	end, err2 := strconv.ParseInt(args[2], 10, 64)
	if err1 != nil || err2 != nil {
		conn.WriteError(errMsgNotInteger)
		return
	}

	if byBit {
		s, e, ok := bitRange(start, end, int64(len(cur))*8)
		if !ok {
			conn.WriteInt(0)
			return
		}
		count := 0
		for i := s; i <= e; i++ {
			if cur[i>>3]&(byte(1)<<uint(7-i&7)) != 0 {
				count++
			}
		}
		conn.WriteInt(count)
		return
	}

	s2, e2, ok := bitRange(start, end, int64(len(cur)))
	if !ok {
		conn.WriteInt(0)
		return
	}
	conn.WriteInt(countBits(cur[s2 : e2+1]))
}

func countBits(s []byte) int {
	n := 0
	for i := 0; i < len(s); i++ {
		n += bits.OnesCount8(s[i])
	}
	return n
}

// cmdBitPos 处理 BITPOS key bit [start [end [BYTE|BIT]]]
func (s *Server) cmdBitPos(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 2 || len(args) > 5 {
		conn.WriteError(errWrongArgs("BITPOS"))
		return
	}
	target, err := strconv.Atoi(args[1])
	if err != nil || (target != 0 && target != 1) {
		conn.WriteError("ERR bit must be 0 or 1")
		return
	}
	byBit := false
	if len(args) == 5 {
		switch {
		case equalsIgnoreCase(args[4], "BIT"):
			byBit = true
		case equalsIgnoreCase(args[4], "BYTE"):
		default:
			conn.WriteError(errMsgSyntax)
			return
		}
	}

	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	if db.wrongTypeUnsafe(args[0], TypeString) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	var cur []byte
	if !db.keyExpiredNowUnsafe(args[0]) {
		cur, _ = db.stringBytes(args[0])
	}

	// 未指定范围时按整串；末尾是否隐含无限长的 0 取决于是否给了 end，
	// 这是 Redis 的一个微妙约定：找 0 且未给 end 时，串尾之后视作有 0。
	hasEnd := len(args) >= 4
	total := int64(len(cur)) * 8
	if !byBit {
		total = int64(len(cur))
	}
	start, end := int64(0), total-1
	if len(args) >= 3 {
		v, e := strconv.ParseInt(args[2], 10, 64)
		if e != nil {
			conn.WriteError(errMsgNotInteger)
			return
		}
		start = v
	}
	if hasEnd {
		v, e := strconv.ParseInt(args[3], 10, 64)
		if e != nil {
			conn.WriteError(errMsgNotInteger)
			return
		}
		end = v
	}

	sIdx, eIdx, ok := bitRange(start, end, total)
	if !ok {
		conn.WriteInt64(-1)
		return
	}
	firstBit, lastBit := sIdx, eIdx
	if !byBit {
		firstBit, lastBit = sIdx*8, eIdx*8+7
	}
	for i := firstBit; i <= lastBit; i++ {
		bit := 0
		if cur[i>>3]&(byte(1)<<uint(7-i&7)) != 0 {
			bit = 1
		}
		if bit == target {
			conn.WriteInt64(i)
			return
		}
	}
	// 找 0 且调用方没有限定 end 时，串尾之后被视为全 0
	if target == 0 && !hasEnd && len(cur) > 0 {
		conn.WriteInt64(int64(len(cur)) * 8)
		return
	}
	conn.WriteInt64(-1)
}

// cmdBitOp 处理 BITOP AND|OR|XOR|NOT destkey key [key ...]
func (s *Server) cmdBitOp(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 3 {
		conn.WriteError(errWrongArgs("BITOP"))
		return
	}
	op := strings.ToUpper(args[0])
	dst, srcKeys := args[1], args[2:]
	if op == "NOT" && len(srcKeys) != 1 {
		conn.WriteError("ERR BITOP NOT must be called with a single source key.")
		return
	}
	if op != "AND" && op != "OR" && op != "XOR" && op != "NOT" {
		conn.WriteError(errMsgSyntax)
		return
	}

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	srcs := make([][]byte, 0, len(srcKeys))
	maxLen := 0
	for _, k := range srcKeys {
		db.expireIfNeededUnsafe(k)
		if db.wrongTypeUnsafe(k, TypeString) {
			conn.WriteError(ErrMsgWrongType)
			return
		}
		v, _ := db.stringBytes(k)
		srcs = append(srcs, v)
		if len(v) > maxLen {
			maxLen = len(v)
		}
	}
	if db.wrongTypeUnsafe(dst, TypeString) {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	if maxLen == 0 {
		// 全部源为空：结果为空，按 Redis 语义删除目标
		if _, exists := db.entries[dst]; exists {
			db.deleteKeyUnsafe(dst)
		}
		conn.WriteInt(0)
		return
	}

	oldSize := db.estimateKeyMemoryUnsafe(dst)
	delta := int64(maxLen) + db.newKeyBaseCharge(dst) - oldSize
	if tenant.StorageMode() == StorageModeDiskKV {
		delta = db.newKeyBaseCharge(dst) - oldSize
	}
	if !tenant.hasRoomUnsafe(delta) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}

	out := make([]byte, maxLen)
	// 短于 maxLen 的源在尾部补 0 参与运算，与 Redis 一致
	for i := 0; i < maxLen; i++ {
		var acc byte
		for j, src := range srcs {
			var b byte
			if i < len(src) {
				b = src[i]
			}
			switch {
			case j == 0:
				acc = b
			case op == "AND":
				acc &= b
			case op == "OR":
				acc |= b
			case op == "XOR":
				acc ^= b
			}
		}
		if op == "NOT" {
			acc = ^acc
		}
		out[i] = acc
	}

	db.setStringEntryUnsafe(dst, string(out))
	conn.WriteInt(maxLen)
}
