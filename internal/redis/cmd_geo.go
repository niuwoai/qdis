package redis

import (
	"math"
	"sort"
	"strconv"
	"strings"

	"github.com/tidwall/redcon"
)

// GEO 命令族。
//
// 与 Redis 一致，GEO 没有独立的数据类型：成员存在普通 zset 里，score 就是
// 52 位 geohash 整数。因此 ZRANGE/ZREM/ZCARD 对 GEO key 照常可用，
// 内存计量、TTL、淘汰、复制也全部沿用 zset 那一套，不需要任何特判。
//
// 搜索不做全表扫描：按半径估算出 geohash 精度，取中心格加 8 个邻域格，
// 每个格子换算成一段 score 区间去 zset 上做范围查询，最后用精确球面距离
// 过滤。复杂度取决于命中格子里的成员数，而不是整个集合的大小。

const (
	errMsgGeoBadUnit     = "ERR unsupported unit provided. please use M, KM, FT, MI"
	errMsgNotFloat       = "ERR value is not a valid float"
	errGeoNegativeRadius = "ERR radius cannot be negative"
)

// GEORADIUS 和 GEORADIUSBYMEMBER 的 STORE 选项均在成员与半径之后。
// 从最早可能的选项位置开始，避免把名为 STORE 的成员当作写入选项。
func geoRadiusDestination(args []string) []string {
	const firstOption = 4
	var dst []string
	for i := firstOption; i+1 < len(args); i++ {
		if equalsIgnoreCase(args[i], "STORE") || equalsIgnoreCase(args[i], "STOREDIST") {
			dst = args[i+1 : i+2]
			i++
		}
	}
	return dst
}

func geoRadiusIsWrite(args []string) bool { return len(geoRadiusDestination(args)) != 0 }

func geoRadiusKeys(args []string) []string {
	if dst := geoRadiusDestination(args); len(dst) != 0 {
		return []string{args[0], dst[0]}
	}
	return firstArgKey(args)
}

// geoPoint 是一次搜索命中的成员。
type geoPoint struct {
	member string
	dist   float64 // 米
	score  uint64
	lon    float64
	lat    float64
}

// parseGeoUnit 解析距离单位。
func parseGeoUnit(s string) (float64, bool) {
	f, ok := geoUnits[strings.ToLower(s)]
	return f, ok
}

// 旧版日志可能包含当时接受的坐标、数值格式和混用的搜索选项。
// 只有内部回放沿用旧解析规则，外部请求在读写目标之前完成校验。
type geoParser struct{ replay bool }

func newGeoParser(conn redcon.Conn) geoParser {
	_, replay := conn.(*replayWriter)
	return geoParser{replay: replay}
}

func (p geoParser) number(raw string) (float64, bool) {
	if p.replay {
		v, err := strconv.ParseFloat(raw, 64)
		return v, err == nil
	}
	return parseZScore(raw)
}

func (p geoParser) coordinates(x, y string) (float64, float64, string) {
	lon, xOK := p.number(x)
	lat, yOK := p.number(y)
	if !xOK || !yOK {
		return 0, 0, errMsgNotFloat
	}
	if !p.replay && (lon < geoLonMin || lon > geoLonMax || lat < geoLatMin || lat > geoLatMax) {
		return 0, 0, "ERR invalid longitude,latitude pair " +
			strconv.FormatFloat(lon, 'f', 6, 64) + "," + strconv.FormatFloat(lat, 'f', 6, 64)
	}
	return lon, lat, ""
}

func (p geoParser) radius(raw, unit string) (float64, float64, string) {
	r, ok := p.number(raw)
	if !ok {
		return 0, 0, "ERR need numeric radius"
	}
	if r < 0 && !p.replay {
		return 0, 0, errGeoNegativeRadius
	}
	f, ok := parseGeoUnit(unit)
	if !ok {
		return 0, 0, errMsgGeoBadUnit
	}
	return r * f, f, ""
}

// formatGeoCoord 按 Redis 的格式输出坐标：17 位小数后去掉尾部多余的 0。
func formatGeoCoord(v float64) string {
	s := strconv.FormatFloat(v, 'f', 17, 64)
	if strings.Contains(s, ".") {
		s = strings.TrimRight(s, "0")
		s = strings.TrimSuffix(s, ".")
	}
	return s
}

// cmdGeoAdd 处理 GEOADD key [NX|XX] [CH] lon lat member [lon lat member ...]
func (s *Server) cmdGeoAdd(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 4 {
		conn.WriteError(errWrongArgs("GEOADD"))
		return
	}
	key := args[0]
	i := 1
	nx, xx, ch := false, false, false
	for ; i < len(args); i++ {
		switch {
		case equalsIgnoreCase(args[i], "NX"):
			nx = true
		case equalsIgnoreCase(args[i], "XX"):
			xx = true
		case equalsIgnoreCase(args[i], "CH"):
			ch = true
		default:
			goto parsed
		}
	}
parsed:
	// GEOADD 对 NX+XX 只回笼统的语法错误（ZADD 才有专门的文案），
	// 与它的参数个数校验合并成同一条分支——照搬 Redis 的行为
	rest := args[i:]
	if len(rest) == 0 || len(rest)%3 != 0 || (nx && xx) {
		conn.WriteError(errMsgSyntax)
		return
	}

	// 先全部解析校验，任何一组坐标非法都不写入——避免半成功
	items := make([]ZMember, 0, len(rest)/3)
	parser := newGeoParser(conn)
	for j := 0; j < len(rest); j += 3 {
		lon, lat, msg := parser.coordinates(rest[j], rest[j+1])
		if msg != "" {
			conn.WriteError(msg)
			return
		}
		items = append(items, ZMember{Member: rest[j+2], Score: float64(geohashEncodeWGS84(lon, lat))})
	}
	s.applyZAdd(conn, tenant, db, key, items, zaddOptions{nx: nx, xx: xx, ch: ch})
}

// geoMemberPos 取出成员的坐标。ok=false 表示成员不存在。
func geoMemberPos(z *SortedSet, member string) (lon, lat float64, ok bool) {
	score, has := z.Score(member)
	if !has {
		return 0, 0, false
	}
	lon, lat = geohashDecodeWGS84(uint64(score))
	return lon, lat, true
}

// cmdGeoPos 处理 GEOPOS key member [member ...]
func (s *Server) cmdGeoPos(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 1 {
		conn.WriteError(errWrongArgs("GEOPOS"))
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	if db.wrongTypeUnsafe(args[0], TypeZSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	var z *SortedSet
	if !db.keyExpiredNowUnsafe(args[0]) {
		z, _ = db.zsetVal(args[0])
	}

	conn.WriteArray(len(args) - 1)
	for _, member := range args[1:] {
		lon, lat, ok := geoMemberPos(z, member)
		if !ok {
			conn.WriteNull()
			continue
		}
		conn.WriteArray(2)
		// RESP3 下坐标是 double 类型，文本形式与 RESP2 相同
		writeDoubleString(conn, formatGeoCoord(lon))
		writeDoubleString(conn, formatGeoCoord(lat))
	}
}

// cmdGeoHash 处理 GEOHASH key member [member ...]
func (s *Server) cmdGeoHash(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 1 {
		conn.WriteError(errWrongArgs("GEOHASH"))
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	if db.wrongTypeUnsafe(args[0], TypeZSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	var z *SortedSet
	if !db.keyExpiredNowUnsafe(args[0]) {
		z, _ = db.zsetVal(args[0])
	}

	conn.WriteArray(len(args) - 1)
	for _, member := range args[1:] {
		lon, lat, ok := geoMemberPos(z, member)
		if !ok {
			conn.WriteNull()
			continue
		}
		conn.WriteBulkString(geohashStandardString(lon, lat))
	}
}

// cmdGeoDist 处理 GEODIST key member1 member2 [unit]
func (s *Server) cmdGeoDist(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 3 || len(args) > 4 {
		conn.WriteError(errWrongArgs("GEODIST"))
		return
	}
	toMeters := 1.0
	if len(args) == 4 {
		f, ok := parseGeoUnit(args[3])
		if !ok {
			conn.WriteError(errMsgGeoBadUnit)
			return
		}
		toMeters = f
	}

	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	if db.wrongTypeUnsafe(args[0], TypeZSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	var z *SortedSet
	if !db.keyExpiredNowUnsafe(args[0]) {
		z, _ = db.zsetVal(args[0])
	}

	lon1, lat1, ok1 := geoMemberPos(z, args[1])
	lon2, lat2, ok2 := geoMemberPos(z, args[2])
	if !ok1 || !ok2 {
		conn.WriteNull()
		return
	}
	d := geohashDistance(lon1, lat1, lon2, lat2) / toMeters
	conn.WriteBulkString(strconv.FormatFloat(d, 'f', 4, 64))
}

// geoSearchSpec 是一次 GEO 搜索解析后的形态。
type geoSearchSpec struct {
	fromMember string
	hasMember  bool
	lon, lat   float64

	byRadius bool
	radius   float64 // 米
	width    float64 // 米（BYBOX）
	height   float64 // 米（BYBOX）

	withCoord bool
	withDist  bool
	withHash  bool

	count    int
	hasCount bool
	any      bool

	sortAsc  bool
	sortDesc bool

	unitToMeters float64

	hasStore      bool
	storeKey      string
	storeDist     bool
	storeSnapshot bool // 旧版对相同参数有其他语义时，日志保存已裁决的结果
}

// searchInSet 在 zset 上执行范围搜索，返回未排序未截断的命中集合。
func searchInSet(z *SortedSet, spec geoSearchSpec) []geoPoint {
	if z == nil || z.Len() == 0 {
		return nil
	}
	// 矩形搜索用半对角线估算格子大小，保证四个角也被覆盖
	radiusForBoxes := spec.radius
	if !spec.byRadius {
		radiusForBoxes = math.Sqrt((spec.width/2)*(spec.width/2) + (spec.height/2)*(spec.height/2))
	}

	var out []geoPoint
	for _, box := range geoSearchBoxes(spec.lon, spec.lat, radiusForBoxes) {
		lo, hi := scoreRangeOfBox(box)
		members := z.RangeByScore(
			scoreBound{value: float64(lo)},
			scoreBound{value: float64(hi), exclusive: true},
			0, -1, false)
		for _, m := range members {
			lon, lat := geohashDecodeWGS84(uint64(m.Score))
			d, in := spec.contains(lon, lat)
			if !in {
				continue
			}
			out = append(out, geoPoint{member: m.Member, dist: d, score: uint64(m.Score), lon: lon, lat: lat})
		}
	}
	return out
}

// contains 判断某点是否落在搜索范围内，同时给出到中心的距离。
func (spec geoSearchSpec) contains(lon, lat float64) (float64, bool) {
	d := geohashDistance(spec.lon, spec.lat, lon, lat)
	if spec.byRadius {
		return d, d <= spec.radius
	}
	// 矩形按「投影到中心所在经线/纬线上的距离」判定，与 Redis 一致
	lonDist := geohashDistance(lon, lat, spec.lon, lat)
	latDist := geohashDistance(lon, lat, lon, spec.lat)
	if lonDist > spec.width/2 || latDist > spec.height/2 {
		return d, false
	}
	return d, true
}

// 坐标 (0, 0) 和空成员名都合法，选项是否存在必须单独记录。
func (p geoParser) parseGeoSearchArgs(args []string, command string) (geoSearchSpec, string) {
	spec := geoSearchSpec{count: -1, unitToMeters: 1}
	var hasCoords, hasShape bool
	for i := 0; i < len(args); i++ {
		switch {
		case equalsIgnoreCase(args[i], "FROMMEMBER"):
			if i+1 >= len(args) || (hasCoords && !p.replay) {
				return spec, errMsgSyntax
			}
			spec.fromMember, spec.hasMember = args[i+1], true
			i++
		case equalsIgnoreCase(args[i], "FROMLONLAT"):
			if i+2 >= len(args) || (spec.hasMember && !p.replay) {
				return spec, errMsgSyntax
			}
			lon, lat, msg := p.coordinates(args[i+1], args[i+2])
			if msg != "" {
				return spec, msg
			}
			spec.lon, spec.lat, hasCoords = lon, lat, true
			i += 2
		case equalsIgnoreCase(args[i], "BYRADIUS"):
			if i+2 >= len(args) || (hasShape && !spec.byRadius && !p.replay) {
				return spec, errMsgSyntax
			}
			r, f, msg := p.radius(args[i+1], args[i+2])
			if msg != "" {
				return spec, msg
			}
			spec.byRadius, spec.radius, spec.unitToMeters, hasShape = true, r, f, true
			i += 2
		case equalsIgnoreCase(args[i], "BYBOX"):
			if i+3 >= len(args) || (spec.byRadius && !p.replay) {
				return spec, errMsgSyntax
			}
			w, ok := p.number(args[i+1])
			if !ok {
				return spec, "ERR need numeric width"
			}
			h, ok := p.number(args[i+2])
			if !ok {
				return spec, "ERR need numeric height"
			}
			if (w < 0 || h < 0) && !p.replay {
				return spec, "ERR height or width cannot be negative"
			}
			f, ok := parseGeoUnit(args[i+3])
			if !ok {
				return spec, errMsgGeoBadUnit
			}
			spec.width, spec.height, spec.unitToMeters, hasShape = w*f, h*f, f, true
			i += 3
		case equalsIgnoreCase(args[i], "WITHCOORD"):
			spec.withCoord = true
		case equalsIgnoreCase(args[i], "WITHDIST"):
			spec.withDist = true
		case equalsIgnoreCase(args[i], "WITHHASH"):
			spec.withHash = true
		case equalsIgnoreCase(args[i], "ASC"):
			spec.sortAsc = true
		case equalsIgnoreCase(args[i], "DESC"):
			spec.sortDesc = true
		case equalsIgnoreCase(args[i], "COUNT"):
			if i+1 >= len(args) {
				return spec, errMsgSyntax
			}
			n, err := strconv.Atoi(args[i+1])
			if err != nil {
				return spec, errMsgNotInteger
			}
			if n <= 0 {
				return spec, "ERR COUNT must be > 0"
			}
			spec.count, spec.hasCount = n, true
			i++
			if i+1 < len(args) && equalsIgnoreCase(args[i+1], "ANY") {
				spec.any = true
				i++
			}
		case command == "GEOSEARCHSTORE" && equalsIgnoreCase(args[i], "STOREDIST"):
			spec.storeDist = true
		default:
			return spec, errMsgSyntax
		}
	}

	if !hasCoords && !spec.hasMember {
		return spec, "ERR exactly one of FROMMEMBER or FROMLONLAT can be specified for " + command
	}
	if !hasShape {
		return spec, "ERR exactly one of BYRADIUS and BYBOX can be specified for " + command
	}
	return spec, ""
}

// finalizeGeoResults 排序并截断结果。
func finalizeGeoResults(points []geoPoint, spec geoSearchSpec) []geoPoint {
	needSort := spec.sortAsc || spec.sortDesc || (spec.hasCount && !spec.any)
	if needSort {
		sort.SliceStable(points, func(a, b int) bool {
			if points[a].dist != points[b].dist {
				if spec.sortDesc {
					return points[a].dist > points[b].dist
				}
				return points[a].dist < points[b].dist
			}
			// 距离相同时按成员定序，避免同一份数据两次查询顺序不同
			return points[a].member < points[b].member
		})
	}
	if spec.hasCount && len(points) > spec.count {
		points = points[:spec.count]
	}
	return points
}

// writeGeoResults 按 WITH* 选项输出结果。
func writeGeoResults(conn redcon.Conn, points []geoPoint, spec geoSearchSpec) {
	withAny := spec.withCoord || spec.withDist || spec.withHash
	conn.WriteArray(len(points))
	for _, p := range points {
		if !withAny {
			conn.WriteBulkString(p.member)
			continue
		}
		n := 1
		if spec.withDist {
			n++
		}
		if spec.withHash {
			n++
		}
		if spec.withCoord {
			n++
		}
		conn.WriteArray(n)
		conn.WriteBulkString(p.member)
		// 顺序固定为 距离 → hash → 坐标，与 Redis 一致
		if spec.withDist {
			conn.WriteBulkString(strconv.FormatFloat(p.dist/spec.unitToMeters, 'f', 4, 64))
		}
		if spec.withHash {
			conn.WriteInt64(int64(p.score))
		}
		if spec.withCoord {
			conn.WriteArray(2)
			writeDoubleString(conn, formatGeoCoord(p.lon))
			writeDoubleString(conn, formatGeoCoord(p.lat))
		}
	}
}

// runGeoSearch 是 GEOSEARCH / GEORADIUS 系列的公共实现。
func (s *Server) runGeoSearch(conn redcon.Conn, tenant *TenantStore, db *RedisDB, key string, spec geoSearchSpec) {
	if spec.hasStore {
		tenant.mu.Lock()
		defer tenant.mu.Unlock()
	} else {
		tenant.mu.RLock()
		defer tenant.mu.RUnlock()
	}

	var z *SortedSet
	if !db.keyExpiredNowUnsafe(key) {
		if db.wrongTypeUnsafe(key, TypeZSet) {
			conn.WriteError(ErrMsgWrongType)
			return
		}
		z, _ = db.zsetVal(key)
	}

	// rc3 在源键缺失时可能已记下负半径的空结果。保留其删除效果，
	// 但不能把负值交给按半径倍增的网格精度计算。
	if spec.byRadius && spec.radius < 0 && z != nil {
		conn.WriteError(errGeoNegativeRadius)
		return
	}
	// 整个源键缺失时返回空结果。只有源键存在但查不到成员才报错。
	if spec.hasMember && z != nil {
		lon, lat, ok := geoMemberPos(z, spec.fromMember)
		if !ok {
			conn.WriteError("ERR could not decode requested zset member")
			return
		}
		spec.lon, spec.lat = lon, lat
	}

	points := finalizeGeoResults(searchInSet(z, spec), spec)

	if !spec.hasStore {
		writeGeoResults(conn, points, spec)
		return
	}
	s.storeGeoResults(conn, tenant, db, db.entries[key], points, spec)
}

// storeGeoResults 把搜索结果写成目标 zset。
// 默认 score 是原 geohash，带 STOREDIST 时改成距离（单位与查询单位一致）。
func (s *Server) storeGeoResults(conn redcon.Conn, tenant *TenantStore, db *RedisDB, source *entry, points []geoPoint, spec geoSearchSpec) {
	dst := spec.storeKey
	if len(points) == 0 {
		db.storeEmptyUnsafe(conn, dst)
		return
	}

	z := NewSortedSet()
	for _, p := range points {
		score := float64(p.score)
		if spec.storeDist {
			score = p.dist / spec.unitToMeters
		}
		z.Add(p.member, score)
	}

	// rc3 把空目标当成只读，且 STOREDIST 后的 STORE 仍存距离。
	// 仅这些有歧义的写入保存整值，常规查询仍使用短命令日志。
	var payload []byte
	if s.aof.Load() != nil && (dst == "" || spec.storeSnapshot) {
		var err error
		payload, err = encodeDump(dumpPayload{Type: TypeZSet.String(), ZSet: z.ToMap()})
		if err != nil {
			conn.WriteError("ERR failed to serialize geo result")
			return
		}
	}
	if !db.replaceValueUnsafe(conn, dst, TypeZSet, z, 0, source) {
		return
	}
	if payload != nil {
		recordEffect(conn, "RESTORE", []string{dst, "0", string(payload), "REPLACE"})
	}
	tenant.blocking.signalReady(db.index, dst, z.Len())
	conn.WriteInt(z.Len())
}

// cmdGeoSearch 处理 GEOSEARCH key <FROMMEMBER m | FROMLONLAT lon lat>
// <BYRADIUS r unit | BYBOX w h unit> [ASC|DESC] [COUNT n [ANY]] [WITHCOORD] [WITHDIST] [WITHHASH]
func (s *Server) cmdGeoSearch(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if !commandTable["GEOSEARCH"].checkArity(len(args)) {
		conn.WriteError(errWrongArgs("GEOSEARCH"))
		return
	}
	spec, errMsg := newGeoParser(conn).parseGeoSearchArgs(args[1:], "GEOSEARCH")
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	s.runGeoSearch(conn, tenant, db, args[0], spec)
}

// cmdGeoSearchStore 处理 GEOSEARCHSTORE dest src ... [STOREDIST]
func (s *Server) cmdGeoSearchStore(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if !commandTable["GEOSEARCHSTORE"].checkArity(len(args)) {
		conn.WriteError(errWrongArgs("GEOSEARCHSTORE"))
		return
	}
	spec, errMsg := newGeoParser(conn).parseGeoSearchArgs(args[2:], "GEOSEARCHSTORE")
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	if spec.withCoord || spec.withDist || spec.withHash {
		conn.WriteError("ERR GEOSEARCHSTORE is not compatible with WITHDIST, WITHHASH and WITHCOORD options")
		return
	}
	if args[0] == "" && newGeoParser(conn).replay {
		return // 旧版记录的空目标查询没有写效果。
	}
	spec.hasStore, spec.storeKey = true, args[0]
	s.runGeoSearch(conn, tenant, db, args[1], spec)
}

// cmdGeoRadius 处理 GEORADIUS key lon lat radius unit [...]
// 以及 GEORADIUSBYMEMBER key member radius unit [...]，byMember 区分两者。
// _RO 变体不接受 STORE/STOREDIST，因而是纯读命令。
func (s *Server) cmdGeoRadius(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string,
	byMember, readOnly bool, name string) {

	minArgs := 5
	if byMember {
		minArgs = 4
	}
	if len(args) < minArgs {
		conn.WriteError(errWrongArgs(name))
		return
	}

	parser := newGeoParser(conn)
	spec := geoSearchSpec{count: -1, byRadius: true}
	if byMember {
		spec.fromMember, spec.hasMember = args[1], true
	} else {
		lon, lat, msg := parser.coordinates(args[1], args[2])
		if msg != "" {
			conn.WriteError(msg)
			return
		}
		spec.lon, spec.lat = lon, lat
	}
	radius, unit, msg := parser.radius(args[minArgs-2], args[minArgs-1])
	if msg != "" {
		conn.WriteError(msg)
		return
	}
	spec.radius, spec.unitToMeters = radius, unit
	rest := args[minArgs:]

	// GEORADIUS 的 STORE/STOREDIST 各自带一个 key 参数，与 GEOSEARCH 不同，
	// 因此这段选项解析不能复用 parseGeoSearchArgs
	for i := 0; i < len(rest); i++ {
		switch {
		case equalsIgnoreCase(rest[i], "WITHCOORD"):
			spec.withCoord = true
		case equalsIgnoreCase(rest[i], "WITHDIST"):
			spec.withDist = true
		case equalsIgnoreCase(rest[i], "WITHHASH"):
			spec.withHash = true
		case equalsIgnoreCase(rest[i], "ASC"):
			spec.sortAsc = true
		case equalsIgnoreCase(rest[i], "DESC"):
			spec.sortDesc = true
		case equalsIgnoreCase(rest[i], "COUNT"):
			if i+1 >= len(rest) {
				conn.WriteError(errMsgSyntax)
				return
			}
			n, err := strconv.Atoi(rest[i+1])
			if err != nil {
				conn.WriteError(errMsgNotInteger)
				return
			}
			if n <= 0 {
				conn.WriteError("ERR COUNT must be > 0")
				return
			}
			spec.count, spec.hasCount = n, true
			i++
			if i+1 < len(rest) && equalsIgnoreCase(rest[i+1], "ANY") {
				spec.any = true
				i++
			}
		case !readOnly && (equalsIgnoreCase(rest[i], "STORE") || equalsIgnoreCase(rest[i], "STOREDIST")):
			if i+1 >= len(rest) {
				conn.WriteError(errMsgSyntax)
				return
			}
			dist := equalsIgnoreCase(rest[i], "STOREDIST")
			if spec.storeDist && !dist {
				spec.storeSnapshot = true
				dist = parser.replay
			}
			spec.hasStore, spec.storeKey, spec.storeDist = true, rest[i+1], dist
			i++
		default:
			conn.WriteError(errMsgSyntax)
			return
		}
	}

	if parser.replay && spec.storeKey == "" {
		return // 旧版也可能把成员名 STORE 误判为写命令并记入日志。
	}
	if spec.hasStore && (spec.withCoord || spec.withDist || spec.withHash) {
		conn.WriteError("ERR STORE option in GEORADIUS is not compatible with WITHDIST, WITHHASH and WITHCOORD options")
		return
	}
	s.runGeoSearch(conn, tenant, db, args[0], spec)
}
