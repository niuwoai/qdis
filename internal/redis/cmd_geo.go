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
	errMsgGeoBadUnit = "ERR unsupported unit provided. please use M, KM, FT, MI"
	errMsgNotFloat   = "ERR value is not a valid float"
)

// geoRadiusStoreDest 返回 GEORADIUS 系列的 STORE/STOREDIST 目标；没有则返回空串。
func geoRadiusStoreDest(args []string) string {
	for i := 1; i < len(args); i++ {
		if (equalsIgnoreCase(args[i], "STORE") || equalsIgnoreCase(args[i], "STOREDIST")) && i+1 < len(args) {
			return args[i+1]
		}
	}
	return ""
}

// geoRadiusIsWrite 供命令表判定：GEORADIUS 只有带 STORE/STOREDIST 时才是写命令。
func geoRadiusIsWrite(args []string) bool { return geoRadiusStoreDest(args) != "" }

// geoRadiusKeys 返回 GEORADIUS 影响的 key：源，以及 STORE 时的目标。
func geoRadiusKeys(args []string) []string {
	if len(args) == 0 {
		return nil
	}
	if dst := geoRadiusStoreDest(args); dst != "" {
		return []string{args[0], dst}
	}
	return args[:1]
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

// validateGeoCoord 校验经纬度是否在可编码范围内。
func validateGeoCoord(lon, lat float64) bool {
	return lon >= geoLonMin && lon <= geoLonMax && lat >= geoLatMin && lat <= geoLatMax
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
		conn.WriteError("ERR wrong number of arguments for 'GEOADD' command")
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
	items := make([]zaddPair, 0, len(rest)/3)
	for j := 0; j < len(rest); j += 3 {
		lon, err1 := strconv.ParseFloat(rest[j], 64)
		lat, err2 := strconv.ParseFloat(rest[j+1], 64)
		if err1 != nil || err2 != nil {
			conn.WriteError(errMsgNotFloat)
			return
		}
		if !validateGeoCoord(lon, lat) {
			// 坐标按 %f（6 位小数）回显，与 Redis 的报错文案逐字一致
			conn.WriteError("ERR invalid longitude,latitude pair " +
				strconv.FormatFloat(lon, 'f', 6, 64) + "," + strconv.FormatFloat(lat, 'f', 6, 64))
			return
		}
		items = append(items, zaddPair{member: rest[j+2], score: float64(geohashEncodeWGS84(lon, lat))})
	}

	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(key)
	if db.wrongTypeUnsafe(key, TypeZSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	s.zaddInto(conn, tenant, db, key, items, nx, xx, ch)
}

// zaddPair 是一对待写入的成员与分值。
type zaddPair struct {
	member string
	score  float64
}

// zaddInto 把若干成员写入 zset，语义与 ZADD 的 NX/XX/CH 一致。
// 调用方必须已持有 tenant 写锁并完成类型校验。
func (s *Server) zaddInto(conn redcon.Conn, tenant *TenantStore, db *RedisDB, key string,
	pairs []zaddPair, nx, xx, ch bool) {

	z, exists := db.zsetVal(key)
	if !exists {
		if xx {
			conn.WriteInt(0)
			return
		}
		z = NewSortedSet()
	}

	oldSize := db.estimateKeyMemoryUnsafe(key)
	added, changed := 0, 0
	for _, p := range pairs {
		old, had := z.Score(p.member)
		if (nx && had) || (xx && !had) {
			continue
		}
		z.Add(p.member, p.score)
		if !had {
			added++
		} else if old != p.score {
			changed++
		}
	}

	if !exists {
		if z.Len() == 0 {
			conn.WriteInt(0)
			return
		}
		db.setKeyTypeUnsafe(key, TypeZSet).obj = z
	}
	newSize := db.estimateKeyMemoryUnsafe(key)
	if !tenant.hasRoomUnsafe(newSize - oldSize) {
		// 超限就整体回滚，不留半写状态
		if !exists {
			db.deleteKeyUnsafe(key)
		}
		conn.WriteError(errMsgMemoryLimit)
		return
	}
	tenant.usedBytes += newSize - oldSize

	if ch {
		conn.WriteInt(added + changed)
		return
	}
	conn.WriteInt(added)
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
		conn.WriteError("ERR wrong number of arguments for 'GEOPOS' command")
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
		conn.WriteError("ERR wrong number of arguments for 'GEOHASH' command")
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
		conn.WriteError("ERR wrong number of arguments for 'GEODIST' command")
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

	storeKey  string
	storeDist bool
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

// parseGeoSearchArgs 解析 GEOSEARCH 系列的选项。
func parseGeoSearchArgs(args []string, allowStore, requireFrom bool) (geoSearchSpec, string) {
	spec := geoSearchSpec{count: -1, unitToMeters: 1}
	hasShape := false

	for i := 0; i < len(args); i++ {
		switch {
		case equalsIgnoreCase(args[i], "FROMMEMBER"):
			if i+1 >= len(args) {
				return spec, errMsgSyntax
			}
			spec.fromMember, spec.hasMember = args[i+1], true
			i++
		case equalsIgnoreCase(args[i], "FROMLONLAT"):
			if i+2 >= len(args) {
				return spec, errMsgSyntax
			}
			lon, err1 := strconv.ParseFloat(args[i+1], 64)
			lat, err2 := strconv.ParseFloat(args[i+2], 64)
			if err1 != nil || err2 != nil {
				return spec, errMsgNotFloat
			}
			spec.lon, spec.lat = lon, lat
			i += 2
		case equalsIgnoreCase(args[i], "BYRADIUS"):
			if i+2 >= len(args) {
				return spec, errMsgSyntax
			}
			r, err := strconv.ParseFloat(args[i+1], 64)
			if err != nil {
				return spec, errMsgNotFloat
			}
			f, ok := parseGeoUnit(args[i+2])
			if !ok {
				return spec, errMsgGeoBadUnit
			}
			spec.byRadius, spec.radius, spec.unitToMeters, hasShape = true, r*f, f, true
			i += 2
		case equalsIgnoreCase(args[i], "BYBOX"):
			if i+3 >= len(args) {
				return spec, errMsgSyntax
			}
			w, err1 := strconv.ParseFloat(args[i+1], 64)
			h, err2 := strconv.ParseFloat(args[i+2], 64)
			if err1 != nil || err2 != nil {
				return spec, errMsgNotFloat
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
		case allowStore && equalsIgnoreCase(args[i], "STOREDIST"):
			spec.storeDist = true
		default:
			return spec, errMsgSyntax
		}
	}

	if !hasShape {
		return spec, errMsgSyntax
	}
	if requireFrom && !spec.hasMember && spec.lon == 0 && spec.lat == 0 {
		// FROMMEMBER / FROMLONLAT 至少给一个；两个都没给时上面的默认值
		// 会让搜索悄悄以 (0,0) 为中心，返回一堆莫名其妙的结果
		return spec, errMsgSyntax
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
	storing := spec.storeKey != ""
	if storing {
		tenant.mu.Lock()
		defer tenant.mu.Unlock()
	} else {
		tenant.mu.RLock()
		defer tenant.mu.RUnlock()
	}

	db.expireIfNeededUnsafe(key)
	if db.wrongTypeUnsafe(key, TypeZSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	var z *SortedSet
	if !db.keyExpiredNowUnsafe(key) {
		z, _ = db.zsetVal(key)
	}

	if spec.hasMember {
		lon, lat, ok := geoMemberPos(z, spec.fromMember)
		if !ok {
			conn.WriteError("ERR could not decode requested zset member")
			return
		}
		spec.lon, spec.lat = lon, lat
	}

	points := finalizeGeoResults(searchInSet(z, spec), spec)

	if !storing {
		writeGeoResults(conn, points, spec)
		return
	}
	s.storeGeoResults(conn, tenant, db, points, spec)
}

// storeGeoResults 把搜索结果写成目标 zset。
// 默认 score 是原 geohash，带 STOREDIST 时改成距离（单位与查询单位一致）。
func (s *Server) storeGeoResults(conn redcon.Conn, tenant *TenantStore, db *RedisDB, points []geoPoint, spec geoSearchSpec) {
	dst := spec.storeKey
	if db.wrongTypeUnsafe(dst, TypeZSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	oldSize := db.estimateKeyMemoryUnsafe(dst)

	if len(points) == 0 {
		// 与 Redis 一致：结果为空则删除目标，而不是留一个空 zset
		if _, exists := db.entries[dst]; exists {
			db.deleteKeyUnsafe(dst)
		}
		conn.WriteInt(0)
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

	if _, exists := db.entries[dst]; exists {
		db.deleteKeyUnsafe(dst)
		oldSize = 0 // deleteKeyUnsafe 已经退过账
	}
	db.setKeyTypeUnsafe(dst, TypeZSet).obj = z
	newSize := db.estimateKeyMemoryUnsafe(dst)
	if !tenant.hasRoomUnsafe(newSize - keyBaseSize(dst) - oldSize) {
		db.deleteKeyUnsafe(dst)
		conn.WriteError(errMsgMemoryLimit)
		return
	}
	tenant.usedBytes += newSize - keyBaseSize(dst)
	conn.WriteInt(len(points))
}

// cmdGeoSearch 处理 GEOSEARCH key <FROMMEMBER m | FROMLONLAT lon lat>
// <BYRADIUS r unit | BYBOX w h unit> [ASC|DESC] [COUNT n [ANY]] [WITHCOORD] [WITHDIST] [WITHHASH]
func (s *Server) cmdGeoSearch(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 4 {
		conn.WriteError("ERR wrong number of arguments for 'GEOSEARCH' command")
		return
	}
	spec, errMsg := parseGeoSearchArgs(args[1:], false, true)
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	s.runGeoSearch(conn, tenant, db, args[0], spec)
}

// cmdGeoSearchStore 处理 GEOSEARCHSTORE dest src ... [STOREDIST]
func (s *Server) cmdGeoSearchStore(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 5 {
		conn.WriteError("ERR wrong number of arguments for 'GEOSEARCHSTORE' command")
		return
	}
	spec, errMsg := parseGeoSearchArgs(args[2:], true, true)
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	if spec.withCoord || spec.withDist || spec.withHash {
		conn.WriteError(errMsgSyntax)
		return
	}
	spec.storeKey = args[0]
	s.runGeoSearch(conn, tenant, db, args[1], spec)
}

// cmdGeoRadius 处理 GEORADIUS key lon lat radius unit [...]
// 以及 GEORADIUSBYMEMBER key member radius unit [...]，byMember 区分两者。
// _RO 变体不接受 STORE/STOREDIST，因而是纯读命令。
func (s *Server) cmdGeoRadius(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string,
	byMember, readOnly bool, name string) {

	minArgs := 4
	if byMember {
		minArgs = 3
	}
	if len(args) < minArgs {
		conn.WriteError("ERR wrong number of arguments for '" + name + "' command")
		return
	}

	spec := geoSearchSpec{count: -1, unitToMeters: 1, byRadius: true}
	var rest []string
	if byMember {
		spec.fromMember, spec.hasMember = args[1], true
		r, err := strconv.ParseFloat(args[2], 64)
		if err != nil {
			conn.WriteError(errMsgNotFloat)
			return
		}
		f, ok := parseGeoUnit(args[3])
		if !ok {
			conn.WriteError(errMsgGeoBadUnit)
			return
		}
		spec.radius, spec.unitToMeters = r*f, f
		rest = args[4:]
	} else {
		lon, err1 := strconv.ParseFloat(args[1], 64)
		lat, err2 := strconv.ParseFloat(args[2], 64)
		r, err3 := strconv.ParseFloat(args[3], 64)
		if err1 != nil || err2 != nil || err3 != nil {
			conn.WriteError(errMsgNotFloat)
			return
		}
		f, ok := parseGeoUnit(args[4])
		if !ok {
			conn.WriteError(errMsgGeoBadUnit)
			return
		}
		spec.lon, spec.lat = lon, lat
		spec.radius, spec.unitToMeters = r*f, f
		rest = args[5:]
	}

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
		case !readOnly && equalsIgnoreCase(rest[i], "STORE"):
			if i+1 >= len(rest) {
				conn.WriteError(errMsgSyntax)
				return
			}
			spec.storeKey = rest[i+1]
			i++
		case !readOnly && equalsIgnoreCase(rest[i], "STOREDIST"):
			if i+1 >= len(rest) {
				conn.WriteError(errMsgSyntax)
				return
			}
			spec.storeKey, spec.storeDist = rest[i+1], true
			i++
		default:
			conn.WriteError(errMsgSyntax)
			return
		}
	}

	if spec.storeKey != "" && (spec.withCoord || spec.withDist || spec.withHash) {
		conn.WriteError("ERR STORE option in GEORADIUS is not compatible with WITHDIST, WITHHASH and WITHCOORD options")
		return
	}
	s.runGeoSearch(conn, tenant, db, args[0], spec)
}
