package redis

import (
	"sort"
	"strconv"
	"strings"

	"github.com/tidwall/redcon"
)

// SORT key [BY pattern] [LIMIT offset count] [GET pattern ...] [ASC|DESC] [ALPHA] [STORE dest]
//
// 语义的边角很多，且不少不符合直觉。下面这些期望值全部对着真实 Redis 7.2
// 实测取得，不是照文档推断的：
//
//   - BY 模式不含 `*` 时**完全不排序**（Redis 称 dontsort），按集合的自然
//     次序返回。
//   - BY 查到的 key 不存在时权重按 0 计，不报错；查到了但不是数字才报错。
//   - 权重并列时用元素自身做次序，保证结果确定。
//   - LIMIT 的 offset 为负先夹到 0；count 为负表示「取到末尾」。
//
// 复制上 SORT 原样落 AOF，成立的前提是它对相同数据必然产生相同结果。
// 唯一的漏洞是集合源 + dontsort——我们的 set 是 Go map，迭代顺序每次都不同，
// 主从会分叉。Redis 在带 STORE 时会强制排序来堵这个洞，我们做得更彻底：
// 集合源 + dontsort 一律按字典序排，反正 Redis 文档本就把这种情况的次序
// 定义为「未指定」。

// sortSpec 是一次 SORT 调用解析后的形态。
type sortSpec struct {
	byPattern  string
	hasBy      bool
	dontSort   bool // BY 模式不含 '*'
	limitOff   int
	limitCount int
	hasLimit   bool
	getPats    []string
	desc       bool
	alpha      bool
	storeDst   string
	hasStore   bool
}

// sortStoreDest 返回 SORT 的 STORE 目标；没有 STORE 时返回空串。
// 命令表用它判定这次调用是否为写，因此它必须和 parseSortArgs 的解析一致。
func sortStoreDest(args []string) string {
	for i := 1; i < len(args); i++ {
		if equalsIgnoreCase(args[i], "STORE") && i+1 < len(args) {
			return args[i+1]
		}
		// BY/GET/LIMIT 的参数不能被误当成 STORE 关键字
		switch {
		case equalsIgnoreCase(args[i], "BY"), equalsIgnoreCase(args[i], "GET"):
			i++
		case equalsIgnoreCase(args[i], "LIMIT"):
			i += 2
		}
	}
	return ""
}

// sortIsWrite 供命令表判定：只有带 STORE 的 SORT 才是写命令。
func sortIsWrite(args []string) bool { return sortStoreDest(args) != "" }

// sortKeys 返回 SORT 影响的 key：源，以及 STORE 时的目标。
// BY/GET 引用的外部 key 不计入——它们只被读取，WATCH 语义上不受影响。
func sortKeys(args []string) []string {
	if len(args) == 0 {
		return nil
	}
	if dst := sortStoreDest(args); dst != "" {
		return []string{args[0], dst}
	}
	return args[:1]
}

func parseSortArgs(args []string) (sortSpec, string) {
	spec := sortSpec{limitCount: -1}
	for i := 1; i < len(args); i++ {
		switch {
		case equalsIgnoreCase(args[i], "ASC"):
			spec.desc = false
		case equalsIgnoreCase(args[i], "DESC"):
			spec.desc = true
		case equalsIgnoreCase(args[i], "ALPHA"):
			spec.alpha = true
		case equalsIgnoreCase(args[i], "BY"):
			if i+1 >= len(args) {
				return spec, errMsgSyntax
			}
			i++
			spec.byPattern, spec.hasBy = args[i], true
			spec.dontSort = !strings.Contains(args[i], "*")
		case equalsIgnoreCase(args[i], "GET"):
			if i+1 >= len(args) {
				return spec, errMsgSyntax
			}
			i++
			spec.getPats = append(spec.getPats, args[i])
		case equalsIgnoreCase(args[i], "LIMIT"):
			if i+2 >= len(args) {
				return spec, errMsgSyntax
			}
			off, err1 := strconv.Atoi(args[i+1])
			cnt, err2 := strconv.Atoi(args[i+2])
			if err1 != nil || err2 != nil {
				return spec, errMsgNotInteger
			}
			spec.limitOff, spec.limitCount, spec.hasLimit = off, cnt, true
			i += 2
		case equalsIgnoreCase(args[i], "STORE"):
			if i+1 >= len(args) {
				return spec, errMsgSyntax
			}
			i++
			spec.storeDst, spec.hasStore = args[i], true
		default:
			return spec, errMsgSyntax
		}
	}
	return spec, ""
}

// sortSourceUnsafe 取出待排序的元素。ok=false 时错误已写回客户端。
// 返回的 fromSet 用于判断 dontsort 时是否需要强制排序。
func (db *RedisDB) sortSourceUnsafe(conn redcon.Conn, key string) (items []string, fromSet, ok bool) {
	db.expireIfNeededUnsafe(key)
	e, exists := db.entries[key]
	if !exists || db.keyExpiredNowUnsafe(key) {
		return nil, false, true
	}
	switch e.typ {
	case TypeList:
		l, _ := db.listVal(key)
		return l.ToSlice(), false, true
	case TypeSet:
		m, _ := db.setVal(key)
		out := make([]string, 0, len(m))
		for member := range m {
			out = append(out, member)
		}
		return out, true, true
	case TypeZSet:
		z, _ := db.zsetVal(key)
		out := make([]string, 0, z.Len())
		// 按 rank 顺序取出，与 Redis 的 dontsort 自然次序一致
		z.Each(func(member string, _ float64) bool {
			out = append(out, member)
			return true
		})
		return out, false, true
	default:
		conn.WriteError(ErrMsgWrongType)
		return nil, false, false
	}
}

// lookupPatternUnsafe 按 SORT 的模式规则取值。
// 模式里的第一个 `*` 换成元素；含 `->` 时右侧是 hash 字段名。
// 返回 ok=false 表示查不到（缺 key、缺字段、或类型不符）。
func (db *RedisDB) lookupPatternUnsafe(pattern, element string) (string, bool) {
	star := strings.Index(pattern, "*")
	if star < 0 {
		return "", false
	}
	field := ""
	keyPat := pattern
	if arrow := strings.Index(pattern, "->"); arrow >= 0 && arrow > star {
		keyPat, field = pattern[:arrow], pattern[arrow+2:]
		star = strings.Index(keyPat, "*")
		if star < 0 {
			return "", false
		}
	}
	key := keyPat[:star] + element + keyPat[star+1:]

	db.expireIfNeededUnsafe(key)
	if db.keyExpiredNowUnsafe(key) {
		return "", false
	}
	if field != "" {
		h, exists := db.hashVal(key)
		if !exists {
			return "", false
		}
		v, has := h[field]
		return v, has
	}
	// 非 hash 模式只认 string；对 list/set 等类型 Redis 也是当作查不到
	if e, exists := db.entries[key]; !exists || e.typ != TypeString {
		return "", false
	}
	return db.stringVal(key)
}

// sortEntry 是排序过程中每个元素携带的信息。
type sortEntry struct {
	element string
	score   float64
	byVal   string
	hasBy   bool
}

func (s *Server) cmdSort(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 1 {
		conn.WriteError("ERR wrong number of arguments for 'SORT' command")
		return
	}
	spec, errMsg := parseSortArgs(args)
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	s.runSort(conn, tenant, db, args[0], spec)
}

// cmdSortRO 处理 SORT_RO：与 SORT 相同但禁止 STORE，因而可以在从节点上执行。
func (s *Server) cmdSortRO(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 1 {
		conn.WriteError("ERR wrong number of arguments for 'SORT_RO' command")
		return
	}
	spec, errMsg := parseSortArgs(args)
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	if spec.hasStore {
		conn.WriteError(errMsgSyntax)
		return
	}
	s.runSort(conn, tenant, db, args[0], spec)
}

func (s *Server) runSort(conn redcon.Conn, tenant *TenantStore, db *RedisDB, key string, spec sortSpec) {
	// STORE 要写目标，必须整程持写锁；纯读走读锁
	if spec.hasStore {
		tenant.mu.Lock()
		defer tenant.mu.Unlock()
	} else {
		tenant.mu.RLock()
		defer tenant.mu.RUnlock()
	}

	items, fromSet, ok := db.sortSourceUnsafe(conn, key)
	if !ok {
		return
	}

	sorted, errMsg := db.applySort(items, fromSet, spec)
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	sorted = applySortLimit(sorted, spec)

	if !spec.hasStore {
		db.writeSortResult(conn, sorted, spec)
		return
	}
	s.storeSortResult(conn, tenant, db, sorted, spec)
}

// applySort 完成排序本身。返回的错误信息非空时不应写入任何结果。
func (db *RedisDB) applySort(items []string, fromSet bool, spec sortSpec) ([]string, string) {
	if spec.dontSort {
		// 集合源的自然次序在我们这里是 Go map 的随机序，主从会分叉，
		// 所以强制排成字典序（Redis 文档对这种情况的次序不作保证）
		if fromSet {
			sort.Strings(items)
		}
		return items, ""
	}

	entries := make([]sortEntry, len(items))
	for i, el := range items {
		entries[i] = sortEntry{element: el}
		raw := el
		if spec.hasBy {
			v, has := db.lookupPatternUnsafe(spec.byPattern, el)
			entries[i].byVal, entries[i].hasBy = v, has
			if !has {
				// 查不到权重按 0 计，且不报错——与 Redis 一致
				continue
			}
			raw = v
		}
		if !spec.alpha {
			f, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
			if err != nil {
				return nil, "ERR One or more scores can't be converted into double"
			}
			entries[i].score = f
		}
	}

	sort.SliceStable(entries, func(a, b int) bool {
		x, y := entries[a], entries[b]
		less := false
		switch {
		case !spec.alpha:
			if x.score != y.score {
				less = x.score < y.score
			} else {
				// 分值并列时用元素自身定序，保证结果确定
				less = x.element < y.element
			}
		case spec.hasBy:
			switch {
			case !x.hasBy && !y.hasBy:
				less = x.element < y.element
			case !x.hasBy:
				less = true // 查不到权重的排在前面
			case !y.hasBy:
				less = false
			case x.byVal != y.byVal:
				less = x.byVal < y.byVal
			default:
				less = x.element < y.element
			}
		default:
			less = x.element < y.element
		}
		if spec.desc {
			return !less
		}
		return less
	})

	out := make([]string, len(entries))
	for i, e := range entries {
		out[i] = e.element
	}
	return out, ""
}

// applySortLimit 按 LIMIT 截取。
//
// offset 为负先夹到 0，再算区间；count 为负表示「从 offset 取到末尾」。
func applySortLimit(items []string, spec sortSpec) []string {
	if !spec.hasLimit {
		return items
	}
	n := len(items)
	start := spec.limitOff
	if start < 0 {
		start = 0
	}
	count := spec.limitCount
	if count < 0 {
		count = n - start
	}
	end := start + count - 1
	if end >= n {
		end = n - 1
	}
	if start > end || start >= n {
		return nil
	}
	return items[start : end+1]
}

// expandGets 把一个元素展开成 GET 模式对应的若干个值。
// 没有 GET 时元素本身就是唯一输出。返回值与 has 一一对应，has=false 表示 nil。
func (db *RedisDB) expandGets(element string, spec sortSpec) (vals []string, has []bool) {
	if len(spec.getPats) == 0 {
		return []string{element}, []bool{true}
	}
	vals = make([]string, 0, len(spec.getPats))
	has = make([]bool, 0, len(spec.getPats))
	for _, pat := range spec.getPats {
		if pat == "#" {
			vals, has = append(vals, element), append(has, true)
			continue
		}
		v, ok := db.lookupPatternUnsafe(pat, element)
		vals, has = append(vals, v), append(has, ok)
	}
	return vals, has
}

func (db *RedisDB) writeSortResult(conn redcon.Conn, items []string, spec sortSpec) {
	width := 1
	if len(spec.getPats) > 0 {
		width = len(spec.getPats)
	}
	conn.WriteArray(len(items) * width)
	for _, el := range items {
		vals, has := db.expandGets(el, spec)
		for i, v := range vals {
			if has[i] {
				conn.WriteBulkString(v)
			} else {
				conn.WriteNull()
			}
		}
	}
}

// storeSortResult 把结果写成目标 key 上的 list。
// 与 Redis 一致：结果为空时删除目标并返回 0，而不是留一个空 list。
func (s *Server) storeSortResult(conn redcon.Conn, tenant *TenantStore, db *RedisDB, items []string, spec sortSpec) {
	out := make([]string, 0, len(items))
	for _, el := range items {
		vals, has := db.expandGets(el, spec)
		for i, v := range vals {
			if has[i] {
				out = append(out, v)
			} else {
				// GET 落空在 STORE 时写入空串，与 Redis 一致
				out = append(out, "")
			}
		}
	}

	dst := spec.storeDst
	oldSize := db.estimateKeyMemoryUnsafe(dst)
	newSize := int64(0)
	if len(out) > 0 {
		l := NewList()
		l.PushBack(out...)
		newSize = tenant.EstimateMemory(dst, l)
	}
	if !tenant.hasRoomUnsafe(newSize - oldSize) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}

	if _, exists := db.entries[dst]; exists {
		db.deleteKeyUnsafe(dst)
	}
	if len(out) > 0 {
		l := NewList()
		l.PushBack(out...)
		db.setKeyTypeUnsafe(dst, TypeList).obj = l
		tenant.usedBytes += newSize - keyBaseSize(dst)
	}
	conn.WriteInt(len(out))
}
