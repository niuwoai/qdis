package redis

import (
	"strconv"

	"github.com/tidwall/redcon"
)

// LCS key1 key2 [LEN] [IDX] [MINMATCHLEN n] [WITHMATCHLEN]
//
// 求两个字符串的最长公共子序列（不是子串——允许中间跳过字符）。
//
// 几处要点：
//   - IDX 报告的是**匹配段**，从字符串末尾往前生成，因此结果天然是
//     倒序的（先报靠后的段）。Redis 就是这个顺序，不要排序。
//   - 区间是闭区间 [start, end]，两端都含。
//   - MINMATCHLEN 只过滤 IDX 列出的段，不影响 len 字段——len 始终是
//     完整 LCS 的长度。
//   - LEN 与 IDX 互斥。
//
// 复杂度是 O(n*m) 时间与空间。Redis 也是这么做的，并且同样有 proto-max-bulk-len
// 兜底；这里用 lcsMaxProduct 限住，超了直接报错而不是把内存吃干。

// lcsMaxProduct 是 len(a)*len(b) 的上限。DP 表按 uint32 存，
// 这个值对应 128MB 左右的临时分配。
const lcsMaxProduct = 32 * 1024 * 1024

// lcsMatch 是一个匹配段，坐标为闭区间。
type lcsMatch struct {
	aStart, aEnd int
	bStart, bEnd int
}

// lcsOptions 是解析后的选项。
type lcsOptions struct {
	wantLen      bool
	wantIdx      bool
	minMatchLen  int
	withMatchLen bool
}

// parseLCSOptions 解析 LCS 的可选参数。
func parseLCSOptions(args []string) (lcsOptions, string) {
	var opts lcsOptions
	for i := 0; i < len(args); i++ {
		switch {
		case equalsIgnoreCase(args[i], "LEN"):
			opts.wantLen = true
		case equalsIgnoreCase(args[i], "IDX"):
			opts.wantIdx = true
		case equalsIgnoreCase(args[i], "WITHMATCHLEN"):
			opts.withMatchLen = true
		case equalsIgnoreCase(args[i], "MINMATCHLEN"):
			if i+1 >= len(args) {
				return opts, errMsgSyntax
			}
			n, err := strconv.Atoi(args[i+1])
			if err != nil {
				return opts, errMsgNotInteger
			}
			if n < 0 {
				n = 0
			}
			opts.minMatchLen = n
			i++
		default:
			return opts, errMsgSyntax
		}
	}
	if opts.wantLen && opts.wantIdx {
		return opts, "ERR If you want both the length and indexes, please just use IDX."
	}
	return opts, ""
}

// lcsTable 构建 DP 表。table[i*(m+1)+j] 是 a[i:] 与 b[j:] 的 LCS 长度。
//
// 反向填表（从末尾往前）是有意的：这样回溯时从 (0,0) 往前走，
// 生成的匹配段顺序正好与 Redis 一致。
func lcsTable(a, b string) []uint32 {
	n, m := len(a), len(b)
	table := make([]uint32, (n+1)*(m+1))
	for i := n - 1; i >= 0; i-- {
		row := i * (m + 1)
		next := row + m + 1
		for j := m - 1; j >= 0; j-- {
			if a[i] == b[j] {
				table[row+j] = table[next+j+1] + 1
				continue
			}
			if table[next+j] >= table[row+j+1] {
				table[row+j] = table[next+j]
			} else {
				table[row+j] = table[row+j+1]
			}
		}
	}
	return table
}

// lcsCompute 回溯出 LCS 字符串与匹配段。
func lcsCompute(a, b string) (string, []lcsMatch) {
	n, m := len(a), len(b)
	if n == 0 || m == 0 {
		return "", nil
	}
	table := lcsTable(a, b)

	seq := make([]byte, 0, table[0])
	var matches []lcsMatch
	// cur 是当前正在累积的匹配段；len 为 0 表示还没开始
	var curAStart, curBStart, curLen int

	flush := func() {
		if curLen == 0 {
			return
		}
		matches = append(matches, lcsMatch{
			aStart: curAStart, aEnd: curAStart + curLen - 1,
			bStart: curBStart, bEnd: curBStart + curLen - 1,
		})
		curLen = 0
	}

	i, j := 0, 0
	for i < n && j < m {
		if a[i] == b[j] {
			seq = append(seq, a[i])
			if curLen == 0 {
				curAStart, curBStart = i, j
			}
			curLen++
			i++
			j++
			continue
		}
		// 字符不等，说明当前连续段到此为止
		flush()
		if table[(i+1)*(m+1)+j] >= table[i*(m+1)+j+1] {
			i++
		} else {
			j++
		}
	}
	flush()

	// Redis 从末尾往前生成匹配段，所以输出是倒序的
	for l, r := 0, len(matches)-1; l < r; l, r = l+1, r-1 {
		matches[l], matches[r] = matches[r], matches[l]
	}
	return string(seq), matches
}

// cmdLCS 处理 LCS。
func (s *Server) cmdLCS(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError(errWrongArgs("LCS"))
		return
	}
	opts, errMsg := parseLCSOptions(args[2:])
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}

	tenant.mu.RLock()
	var a, b string
	for idx, key := range args[:2] {
		if db.keyExpiredNowUnsafe(key) {
			continue
		}
		e, ok := db.entries[key]
		if !ok {
			continue
		}
		if e.valueType() != TypeString {
			tenant.mu.RUnlock()
			// 与 Redis 一致：这里不是 WRONGTYPE，而是一句专属提示
			conn.WriteError("ERR The specified keys must contain string values")
			return
		}
		// DP 是 O(n*m) 的，不能攥着租户锁跑；必须取副本再放锁
		if idx == 0 {
			a, _ = db.stringVal(key)
		} else {
			b, _ = db.stringVal(key)
		}
	}
	tenant.mu.RUnlock()

	if len(a)*len(b) > lcsMaxProduct {
		conn.WriteError("ERR Insufficient memory, failed allocating transient memory for LCS")
		return
	}

	seq, matches := lcsCompute(a, b)

	switch {
	case opts.wantLen:
		conn.WriteInt(len(seq))

	case opts.wantIdx:
		kept := matches[:0]
		for _, mt := range matches {
			if mt.aEnd-mt.aStart+1 >= opts.minMatchLen {
				kept = append(kept, mt)
			}
		}
		writeMapLen(conn, 2)
		conn.WriteBulkString("matches")
		conn.WriteArray(len(kept))
		for _, mt := range kept {
			if opts.withMatchLen {
				conn.WriteArray(3)
			} else {
				conn.WriteArray(2)
			}
			conn.WriteArray(2)
			conn.WriteInt(mt.aStart)
			conn.WriteInt(mt.aEnd)
			conn.WriteArray(2)
			conn.WriteInt(mt.bStart)
			conn.WriteInt(mt.bEnd)
			if opts.withMatchLen {
				conn.WriteInt(mt.aEnd - mt.aStart + 1)
			}
		}
		conn.WriteBulkString("len")
		conn.WriteInt(len(seq))

	default:
		conn.WriteBulkString(seq)
	}
}
