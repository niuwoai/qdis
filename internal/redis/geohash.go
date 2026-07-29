package redis

import "math"

// GEO 命令底层的 geohash 编码。
//
// 这里的每个常量和位运算都必须与 Redis 逐位一致，不是「差不多就行」的近似：
// GEO 的成员就存在普通 zset 里，score 就是 52 位 geohash 整数。编码只要差
// 一位，ZSCORE 拿到的值、GEOPOS 解出的坐标、以及从别处导入的数据就全对不上。
// 因此下面照搬了 Redis 的 geohash.c / geohash_helper.c 的算法与魔数。
//
// 注意纬度范围是 ±85.05112878 而不是 ±90——这是 Web 墨卡托投影的截断纬度，
// 取它才能让编码后的格子接近正方形。GEOHASH 命令要输出标准 geohash 串时
// 会用 ±90 重新编码一遍，两套范围不能混用。

const (
	geoLatMin = -85.05112878
	geoLatMax = 85.05112878
	geoLonMin = -180.0
	geoLonMax = 180.0

	// geoStep 是编码精度，26 位经度 + 26 位纬度 = 52 位
	geoStep = 26

	// earthRadiusMeters 与 Redis 取同一个值；换成常见的 6371000 会让
	// GEODIST 的结果在千米量级上出现可观测的偏差
	earthRadiusMeters = 6372797.560856

	// mercatorMax 是墨卡托投影下的地球周长的一半，用于按半径估算精度
	mercatorMax = 20037726.37
)

// geoUnits 是 GEO 命令接受的距离单位到米的换算。
var geoUnits = map[string]float64{
	"m":  1.0,
	"km": 1000.0,
	"mi": 1609.34,
	"ft": 0.3048,
}

// interleave64 把两个 32 位整数交错成 64 位：x 占偶数位，y 占奇数位。
func interleave64(x32, y32 uint32) uint64 {
	b := [...]uint64{
		0x5555555555555555, 0x3333333333333333,
		0x0F0F0F0F0F0F0F0F, 0x00FF00FF00FF00FF,
		0x0000FFFF0000FFFF,
	}
	s := [...]uint{1, 2, 4, 8, 16}

	x, y := uint64(x32), uint64(y32)
	x = (x | (x << s[4])) & b[4]
	x = (x | (x << s[3])) & b[3]
	x = (x | (x << s[2])) & b[2]
	x = (x | (x << s[1])) & b[1]
	x = (x | (x << s[0])) & b[0]

	y = (y | (y << s[4])) & b[4]
	y = (y | (y << s[3])) & b[3]
	y = (y | (y << s[2])) & b[2]
	y = (y | (y << s[1])) & b[1]
	y = (y | (y << s[0])) & b[0]

	return x | (y << 1)
}

// deinterleave64 是 interleave64 的逆运算，低 32 位是偶数位、高 32 位是奇数位。
func deinterleave64(interleaved uint64) uint64 {
	b := [...]uint64{
		0x5555555555555555, 0x3333333333333333,
		0x0F0F0F0F0F0F0F0F, 0x00FF00FF00FF00FF,
		0x0000FFFF0000FFFF, 0x00000000FFFFFFFF,
	}
	s := [...]uint{0, 1, 2, 4, 8, 16}

	x, y := interleaved, interleaved>>1
	for i := 0; i < 6; i++ {
		x = (x | (x >> s[i])) & b[i]
		y = (y | (y >> s[i])) & b[i]
	}
	return x | (y << 32)
}

// geoRange 是一维取值区间。
type geoRange struct{ min, max float64 }

// geoHashBits 是某个精度下的 geohash 编码值。
type geoHashBits struct {
	bits uint64
	step uint8
}

// geoArea 是一个 geohash 格子覆盖的经纬度范围。
type geoArea struct {
	lon geoRange
	lat geoRange
}

// geohashEncode 按给定范围与精度编码坐标。纬度在偶数位、经度在奇数位。
func geohashEncode(lonRange, latRange geoRange, longitude, latitude float64, step uint8) geoHashBits {
	latOffset := (latitude - latRange.min) / (latRange.max - latRange.min)
	lonOffset := (longitude - lonRange.min) / (lonRange.max - lonRange.min)
	scale := float64(uint64(1) << step)
	latOffset *= scale
	lonOffset *= scale
	return geoHashBits{bits: interleave64(uint32(latOffset), uint32(lonOffset)), step: step}
}

// geohashDecode 把编码值还原成它覆盖的格子范围。
func geohashDecode(lonRange, latRange geoRange, hash geoHashBits) geoArea {
	sep := deinterleave64(hash.bits)
	iLat := float64(uint32(sep))
	iLon := float64(uint32(sep >> 32))
	scale := float64(uint64(1) << hash.step)
	latScale := latRange.max - latRange.min
	lonScale := lonRange.max - lonRange.min

	return geoArea{
		lat: geoRange{
			min: latRange.min + (iLat/scale)*latScale,
			max: latRange.min + ((iLat+1)/scale)*latScale,
		},
		lon: geoRange{
			min: lonRange.min + (iLon/scale)*lonScale,
			max: lonRange.min + ((iLon+1)/scale)*lonScale,
		},
	}
}

// wgs84Ranges 返回 GEO 存储实际使用的经纬度范围。
func wgs84Ranges() (geoRange, geoRange) {
	return geoRange{geoLonMin, geoLonMax}, geoRange{geoLatMin, geoLatMax}
}

// geohashEncodeWGS84 把坐标编码成存进 zset 的 52 位 score。
func geohashEncodeWGS84(longitude, latitude float64) uint64 {
	lonRange, latRange := wgs84Ranges()
	return geohashEncode(lonRange, latRange, longitude, latitude, geoStep).bits
}

// geohashDecodeWGS84 把 52 位 score 还原成格子中心点坐标。
//
// 还原出来的是格子中心而不是原始输入，因此 GEOADD 再 GEOPOS 拿到的坐标
// 会有微小误差（约 0.6 米）——这是 GEO 的固有精度，Redis 同样如此。
func geohashDecodeWGS84(bits uint64) (longitude, latitude float64) {
	lonRange, latRange := wgs84Ranges()
	area := geohashDecode(lonRange, latRange, geoHashBits{bits: bits, step: geoStep})

	longitude = (area.lon.min + area.lon.max) / 2
	latitude = (area.lat.min + area.lat.max) / 2
	return clampFloat(longitude, geoLonMin, geoLonMax), clampFloat(latitude, geoLatMin, geoLatMax)
}

func clampFloat(v, lo, hi float64) float64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

// degRad 必须先算好再乘，不能写成 d * math.Pi / 180.0。
// 两者数学上等价，浮点上不等价：Redis 用的是预先算好的常量，写成先乘后除
// 会让 GEODIST 在第 14 位有效数字上与 Redis 不同——WITHDIST 四舍五入到
// 4 位看不出来，但 GEOSEARCHSTORE STOREDIST 存的是完整精度，一比就露馅。
const degRad = math.Pi / 180.0

func degToRad(d float64) float64 { return d * degRad }

// geohashLatDistance 是同经度上两点的距离。
func geohashLatDistance(lat1, lat2 float64) float64 {
	return earthRadiusMeters * math.Abs(degToRad(lat2)-degToRad(lat1))
}

// geohashDistance 用 haversine 公式算球面距离，单位米。
//
// 已知偏差：Go 的 math.Sin/Cos/Asin 是纯 Go 实现，与 C 的 libm 在最低位上
// 可能差 1 ULP，传导到结果约 1e-14 的相对误差（190 公里上差约 2e-11 米）。
// GEODIST 和 WITHDIST 输出到小数点后 4 位，看不出区别；只有
// GEOSEARCHSTORE STOREDIST 存的是完整精度分值，与真实 Redis 逐位比对时
// 会在第 16 位有效数字上不同。这不影响主从一致性——两端跑的是同一份 Go 代码。
func geohashDistance(lon1, lat1, lon2, lat2 float64) float64 {
	lon1r, lon2r := degToRad(lon1), degToRad(lon2)
	v := math.Sin((lon2r - lon1r) / 2)
	// 同经度时 haversine 会退化，直接走纬度差公式，精度更好
	if v == 0.0 {
		return geohashLatDistance(lat1, lat2)
	}
	lat1r, lat2r := degToRad(lat1), degToRad(lat2)
	u := math.Sin((lat2r - lat1r) / 2)
	a := u*u + math.Cos(lat1r)*math.Cos(lat2r)*v*v
	return 2.0 * earthRadiusMeters * math.Asin(math.Sqrt(a))
}

// geohashEstimateStepsByRadius 估算覆盖给定半径所需的 geohash 精度。
// 越靠近两极同样的格子跨度越大，因此高纬度要再降一级。
func geohashEstimateStepsByRadius(rangeMeters, lat float64) uint8 {
	if rangeMeters == 0 {
		return 26
	}
	step := 1
	for rangeMeters < mercatorMax {
		rangeMeters *= 2
		step++
	}
	step -= 2 // 留一格余量，保证半径确实被 3x3 邻域覆盖
	if lat > 66 || lat < -66 {
		step--
		if lat > 80 || lat < -80 {
			step--
		}
	}
	if step < 1 {
		step = 1
	}
	if step > 26 {
		step = 26
	}
	return uint8(step)
}

// geohashMoveX 把编码沿经度方向移动一格（d>0 向东，d<0 向西）。
func geohashMoveX(hash *geoHashBits, d int) {
	if d == 0 {
		return
	}
	x := hash.bits & 0xaaaaaaaaaaaaaaaa
	y := hash.bits & 0x5555555555555555
	zz := uint64(0x5555555555555555) >> (64 - hash.step*2)
	if d > 0 {
		x = x + (zz + 1)
	} else {
		x = x | zz
		x = x - (zz + 1)
	}
	x &= 0xaaaaaaaaaaaaaaaa >> (64 - hash.step*2)
	hash.bits = x | y
}

// geohashMoveY 把编码沿纬度方向移动一格（d>0 向北，d<0 向南）。
func geohashMoveY(hash *geoHashBits, d int) {
	if d == 0 {
		return
	}
	x := hash.bits & 0xaaaaaaaaaaaaaaaa
	y := hash.bits & 0x5555555555555555
	zz := uint64(0xaaaaaaaaaaaaaaaa) >> (64 - hash.step*2)
	if d > 0 {
		y = y + (zz + 1)
	} else {
		y = y | zz
		y = y - (zz + 1)
	}
	y &= 0x5555555555555555 >> (64 - hash.step*2)
	hash.bits = x | y
}

// geohashNeighbors 返回 8 个相邻格子。
func geohashNeighbors(hash geoHashBits) [8]geoHashBits {
	var out [8]geoHashBits
	moves := [8][2]int{
		{0, 1},   // 北
		{0, -1},  // 南
		{1, 0},   // 东
		{-1, 0},  // 西
		{1, 1},   // 东北
		{-1, 1},  // 西北
		{1, -1},  // 东南
		{-1, -1}, // 西南
	}
	for i, m := range moves {
		n := hash
		geohashMoveX(&n, m[0])
		geohashMoveY(&n, m[1])
		out[i] = n
	}
	return out
}

// geohashAlign52Bits 把某个精度下的编码左移到 52 位对齐，
// 得到该格子在 zset score 空间里的起点。
func geohashAlign52Bits(hash geoHashBits) uint64 {
	return hash.bits << (52 - hash.step*2)
}

// scoreRangeOfBox 返回一个格子对应的 score 区间 [min, max)。
func scoreRangeOfBox(hash geoHashBits) (min, max uint64) {
	min = geohashAlign52Bits(hash)
	next := hash
	next.bits++
	max = geohashAlign52Bits(next)
	return min, max
}

// geoSearchBoxes 返回覆盖搜索范围所需的全部 geohash 格子（中心 + 8 邻域）。
//
// radiusMeters 对圆形搜索就是半径，对矩形搜索取半对角线——半对角线才能保证
// 矩形的四个角也落在估算出的格子范围内。
//
// 这里保留了 Redis 的「必要时降一级精度」判断：当估算出的邻域边界离中心比
// 半径还近时，3x3 的邻域并不足以覆盖整个搜索范围，必须把格子放大一级。
// 少了这步会漏结果，而且漏得很隐蔽——近距离查询照常返回，只在特定半径下缺人。
// 被省掉的是 Redis 的「剔除无用格子」优化：多查几个格子只是慢一点，
// 结果最终都要用精确距离过一遍，不影响正确性。
func geoSearchBoxes(longitude, latitude, radiusMeters float64) []geoHashBits {
	lonRange, latRange := wgs84Ranges()
	steps := geohashEstimateStepsByRadius(radiusMeters, latitude)

	hash := geohashEncode(lonRange, latRange, longitude, latitude, steps)
	neighbors := geohashNeighbors(hash)

	decreaseStep := false
	north := geohashDecode(lonRange, latRange, neighbors[0])
	south := geohashDecode(lonRange, latRange, neighbors[1])
	east := geohashDecode(lonRange, latRange, neighbors[2])
	west := geohashDecode(lonRange, latRange, neighbors[3])
	if geohashDistance(longitude, latitude, longitude, north.lat.max) < radiusMeters ||
		geohashDistance(longitude, latitude, longitude, south.lat.min) < radiusMeters ||
		geohashDistance(longitude, latitude, east.lon.max, latitude) < radiusMeters ||
		geohashDistance(longitude, latitude, west.lon.min, latitude) < radiusMeters {
		decreaseStep = true
	}
	if steps > 1 && decreaseStep {
		steps--
		hash = geohashEncode(lonRange, latRange, longitude, latitude, steps)
		neighbors = geohashNeighbors(hash)
	}

	// 高纬或低精度时邻域会重合，去重避免同一批成员被算两遍
	boxes := make([]geoHashBits, 0, 9)
	seen := make(map[uint64]struct{}, 9)
	for _, h := range append([]geoHashBits{hash}, neighbors[:]...) {
		if h.bits == 0 && h.step == 0 {
			continue
		}
		if _, dup := seen[h.bits]; dup {
			continue
		}
		seen[h.bits] = struct{}{}
		boxes = append(boxes, h)
	}
	return boxes
}

// geohashStandardString 按标准 geohash（纬度范围 ±90）输出 11 字符串。
//
// 存储用的是 ±85.05 的截断范围，直接拿存的 score 转 base32 会得到一个
// 与外界所有 geohash 工具都对不上的串，所以这里必须先解码再用标准范围重编码。
func geohashStandardString(longitude, latitude float64) string {
	const geoAlpha = "0123456789bcdefghjkmnpqrstuvwxyz"
	hash := geohashEncode(geoRange{-180, 180}, geoRange{-90, 90}, longitude, latitude, 26)

	buf := make([]byte, 11)
	for i := 0; i < 11; i++ {
		var idx uint64
		// 11 个字符需要 55 位，而我们只有 52 位，最后一个字符补 0
		if i == 10 {
			idx = 0
		} else {
			idx = (hash.bits >> (52 - uint((i+1)*5))) & 0x1f
		}
		buf[i] = geoAlpha[idx]
	}
	return string(buf)
}
