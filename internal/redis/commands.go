package redis

import "strconv"

// commandSpec 描述一条命令的元信息。
//
// 集中成表主要是事务的需要：MULTI 期间要在**入队时**就判断命令是否存在、
// 参数个数是否合法（Redis 在这一步报错并让整个事务作废，而不是执行到一半），
// 还要知道一条命令会改动哪些 key 才能让 WATCH 失效。
// 顺带把「是否写命令」的判定也统一到这里，不再另维护一份集合。
type commandSpec struct {
	// minArgs / maxArgs 是命令名之后的参数个数范围，maxArgs 为 -1 表示不限
	minArgs int
	maxArgs int
	// write 表示该命令**可能**修改数据，用于 TPS 计数与 AOF 记录。
	// 它是最宽的静态声明，供 COMMAND INFO 这类拿不到参数的场合使用。
	write bool
	// writeOnlyIf 非 nil 时按实际参数收窄 write 的判定。
	// SORT 等命令不带 STORE 时是纯读，静态标成写会让从节点
	// 直接回 READONLY 拒绝一条本来合法的读命令。
	writeOnlyIf func(args []string) bool
	// keys 用于 LRU 访问统计，默认也用于 WATCH。只写目标的命令可以单独指定 watchKeys。
	keys      func(args []string) []string
	watchKeys func(args []string) []string
}

// isWriteWith 按实际参数判定这次调用是否为写命令。
func (spec commandSpec) isWriteWith(args []string) bool {
	if !spec.write {
		return false
	}
	if spec.writeOnlyIf != nil {
		return spec.writeOnlyIf(args)
	}
	return true
}

// 常见的 key 位置约定。
func firstArgKey(args []string) []string {
	if len(args) == 0 {
		return nil
	}
	return args[:1]
}

// allArgKeys 用于 DEL / EXISTS / MGET 这类把全部参数都当 key 的命令。
func allArgKeys(args []string) []string { return args }

// everyOtherKey 用于 MSET：参数是 key value 交替出现。
func everyOtherKey(args []string) []string {
	keys := make([]string, 0, len(args)/2)
	for i := 0; i < len(args); i += 2 {
		keys = append(keys, args[i])
	}
	return keys
}

// allButLastKey 用于 BLPOP / BRPOP：末位是超时参数，其余都是 key。
func allButLastKey(args []string) []string {
	if len(args) < 2 {
		return nil
	}
	return args[:len(args)-1]
}

// numkeysKeys 用于 ZUNION / SINTERCARD 这类首参是 key 个数的命令。
func numkeysKeys(args []string) []string {
	if len(args) < 2 {
		return nil
	}
	n, err := strconv.Atoi(args[0])
	if err != nil || n <= 0 || n > len(args)-1 {
		return nil
	}
	return args[1 : 1+n]
}

// storeAndNumkeysKeys 用于 ZUNIONSTORE 这类「目标 + key 个数 + 若干 key」的命令。
func storeAndNumkeysKeys(args []string) []string {
	if len(args) < 3 {
		return nil
	}
	src := numkeysKeys(args[1:])
	return append([]string{args[0]}, src...)
}

// secondArgKey 用于 XGROUP / XINFO 这类首参是子命令、次参才是 key 的命令。
func secondArgKey(args []string) []string {
	if len(args) < 2 {
		return nil
	}
	return args[1:2]
}

// evalKeys 用于 EVAL 系列：第二个参数是 key 个数，其后正好是那么多个 key。
func evalKeys(args []string) []string {
	if len(args) < 2 {
		return nil
	}
	n, err := strconv.Atoi(args[1])
	if err != nil || n <= 0 || n > len(args)-2 {
		return nil
	}
	return args[2 : 2+n]
}

// bitopKeys 用于 BITOP：首参是操作符，其余全是 key（含目标）。
func bitopKeys(args []string) []string {
	if len(args) < 2 {
		return nil
	}
	return args[1:]
}

// firstTwoKeys 用于 RPOPLPUSH / LMOVE 这类涉及源与目的两个 key 的命令。
func firstTwoKeys(args []string) []string {
	if len(args) < 2 {
		return firstArgKey(args)
	}
	return args[:2]
}

// commandTable 是全部已实现命令的元信息。
// 新增命令时必须同时在这里登记，否则该命令无法在 MULTI 中入队。
// TestCommandTableMatchesRouter 会校验表与路由的一致性。
var commandTable = map[string]commandSpec{
	// 连接
	"PING":   {minArgs: 0, maxArgs: 1},
	"AUTH":   {minArgs: 1, maxArgs: 2},
	"QUIT":   {minArgs: 0, maxArgs: 0},
	"SELECT": {minArgs: 1, maxArgs: 1},

	// 事务
	"MULTI":   {minArgs: 0, maxArgs: 0},
	"EXEC":    {minArgs: 0, maxArgs: 0},
	"DISCARD": {minArgs: 0, maxArgs: 0},
	"WATCH":   {minArgs: 1, maxArgs: -1, keys: allArgKeys},
	"UNWATCH": {minArgs: 0, maxArgs: 0},

	// 字符串
	"GET":         {minArgs: 1, maxArgs: 1, keys: firstArgKey},
	"SET":         {minArgs: 2, maxArgs: -1, write: true, keys: firstArgKey},
	"SETNX":       {minArgs: 2, maxArgs: 2, write: true, keys: firstArgKey},
	"SETEX":       {minArgs: 3, maxArgs: 3, write: true, keys: firstArgKey},
	"PSETEX":      {minArgs: 3, maxArgs: 3, write: true, keys: firstArgKey},
	"GETSET":      {minArgs: 2, maxArgs: 2, write: true, keys: firstArgKey},
	"APPEND":      {minArgs: 2, maxArgs: 2, write: true, keys: firstArgKey},
	"STRLEN":      {minArgs: 1, maxArgs: 1, keys: firstArgKey},
	"GETRANGE":    {minArgs: 3, maxArgs: 3, keys: firstArgKey},
	"SETRANGE":    {minArgs: 3, maxArgs: 3, write: true, keys: firstArgKey},
	"GETDEL":      {minArgs: 1, maxArgs: 1, write: true, keys: firstArgKey},
	"GETEX":       {minArgs: 1, maxArgs: -1, write: true, keys: firstArgKey},
	"INCRBYFLOAT": {minArgs: 2, maxArgs: 2, write: true, keys: firstArgKey},
	"MSETNX":      {minArgs: 2, maxArgs: -1, write: true, keys: everyOtherKey},
	"DEL":         {minArgs: 1, maxArgs: -1, write: true, keys: allArgKeys},
	"INCR":        {minArgs: 1, maxArgs: 1, write: true, keys: firstArgKey},
	"INCRBY":      {minArgs: 2, maxArgs: 2, write: true, keys: firstArgKey},
	"DECR":        {minArgs: 1, maxArgs: 1, write: true, keys: firstArgKey},
	"DECRBY":      {minArgs: 2, maxArgs: 2, write: true, keys: firstArgKey},
	"MGET":        {minArgs: 1, maxArgs: -1, keys: allArgKeys},
	"MSET":        {minArgs: 2, maxArgs: -1, write: true, keys: everyOtherKey},

	// 键
	"EXISTS":      {minArgs: 1, maxArgs: -1, keys: allArgKeys},
	"EXPIRE":      {minArgs: 2, maxArgs: -1, write: true, keys: firstArgKey},
	"PEXPIRE":     {minArgs: 2, maxArgs: -1, write: true, keys: firstArgKey},
	"EXPIREAT":    {minArgs: 2, maxArgs: -1, write: true, keys: firstArgKey},
	"PEXPIREAT":   {minArgs: 2, maxArgs: -1, write: true, keys: firstArgKey},
	"EXPIRETIME":  {minArgs: 1, maxArgs: 1, keys: firstArgKey},
	"PEXPIRETIME": {minArgs: 1, maxArgs: 1, keys: firstArgKey},
	"PERSIST":     {minArgs: 1, maxArgs: 1, write: true, keys: firstArgKey},
	"RENAME":      {minArgs: 2, maxArgs: 2, write: true, keys: firstTwoKeys},
	"RENAMENX":    {minArgs: 2, maxArgs: 2, write: true, keys: firstTwoKeys},
	"COPY":        {minArgs: 2, maxArgs: -1, write: true}, // 目标可能跨库，由执行路径通知 WATCH
	"UNLINK":      {minArgs: 1, maxArgs: -1, write: true, keys: allArgKeys},
	"TOUCH":       {minArgs: 1, maxArgs: -1, keys: allArgKeys},
	"RANDOMKEY":   {minArgs: 0, maxArgs: 0},
	"FLUSHDB":     {minArgs: 0, maxArgs: 1, write: true},
	"FLUSHALL":    {minArgs: 0, maxArgs: 1, write: true},
	"TTL":         {minArgs: 1, maxArgs: 1, keys: firstArgKey},
	"PTTL":        {minArgs: 1, maxArgs: 1, keys: firstArgKey},
	"KEYS":        {minArgs: 1, maxArgs: 1},
	"SCAN":        {minArgs: 1, maxArgs: -1},
	"TYPE":        {minArgs: 1, maxArgs: 1, keys: firstArgKey},

	// 哈希
	"HGET":         {minArgs: 2, maxArgs: 2, keys: firstArgKey},
	"HSET":         {minArgs: 3, maxArgs: -1, write: true, keys: firstArgKey},
	"HGETALL":      {minArgs: 1, maxArgs: 1, keys: firstArgKey},
	"HDEL":         {minArgs: 2, maxArgs: -1, write: true, keys: firstArgKey},
	"HINCRBY":      {minArgs: 3, maxArgs: 3, write: true, keys: firstArgKey},
	"HMGET":        {minArgs: 2, maxArgs: -1, keys: firstArgKey},
	"HMSET":        {minArgs: 3, maxArgs: -1, write: true, keys: firstArgKey},
	"HLEN":         {minArgs: 1, maxArgs: 1, keys: firstArgKey},
	"HKEYS":        {minArgs: 1, maxArgs: 1, keys: firstArgKey},
	"HVALS":        {minArgs: 1, maxArgs: 1, keys: firstArgKey},
	"HEXISTS":      {minArgs: 2, maxArgs: 2, keys: firstArgKey},
	"HSETNX":       {minArgs: 3, maxArgs: 3, write: true, keys: firstArgKey},
	"HINCRBYFLOAT": {minArgs: 3, maxArgs: 3, write: true, keys: firstArgKey},
	"HRANDFIELD":   {minArgs: 1, maxArgs: 3, keys: firstArgKey},
	"HSCAN":        {minArgs: 2, maxArgs: -1, keys: firstArgKey},

	// 列表
	"LPUSH":     {minArgs: 2, maxArgs: -1, write: true, keys: firstArgKey},
	"RPUSH":     {minArgs: 2, maxArgs: -1, write: true, keys: firstArgKey},
	"LPOP":      {minArgs: 1, maxArgs: 2, write: true, keys: firstArgKey},
	"RPOP":      {minArgs: 1, maxArgs: 2, write: true, keys: firstArgKey},
	"LRANGE":    {minArgs: 3, maxArgs: 3, keys: firstArgKey},
	"LLEN":      {minArgs: 1, maxArgs: 1, keys: firstArgKey},
	"LINDEX":    {minArgs: 2, maxArgs: 2, keys: firstArgKey},
	"LSET":      {minArgs: 3, maxArgs: 3, write: true, keys: firstArgKey},
	"LTRIM":     {minArgs: 3, maxArgs: 3, write: true, keys: firstArgKey},
	"LREM":      {minArgs: 3, maxArgs: 3, write: true, keys: firstArgKey},
	"LINSERT":   {minArgs: 4, maxArgs: 4, write: true, keys: firstArgKey},
	"LPOS":      {minArgs: 2, maxArgs: -1, keys: firstArgKey},
	"RPOPLPUSH": {minArgs: 2, maxArgs: 2, write: true, keys: firstTwoKeys},
	"LMOVE":     {minArgs: 4, maxArgs: 4, write: true, keys: firstTwoKeys},

	// 阻塞命令：最后一个参数是超时秒数
	"BLPOP":      {minArgs: 2, maxArgs: -1, write: true, keys: allButLastKey},
	"BRPOP":      {minArgs: 2, maxArgs: -1, write: true, keys: allButLastKey},
	"BLMOVE":     {minArgs: 5, maxArgs: 5, write: true, keys: firstTwoKeys},
	"BRPOPLPUSH": {minArgs: 3, maxArgs: 3, write: true, keys: firstTwoKeys},

	// 集合
	"SADD":        {minArgs: 2, maxArgs: -1, write: true, keys: firstArgKey},
	"SREM":        {minArgs: 2, maxArgs: -1, write: true, keys: firstArgKey},
	"SMEMBERS":    {minArgs: 1, maxArgs: 1, keys: firstArgKey},
	"SISMEMBER":   {minArgs: 2, maxArgs: 2, keys: firstArgKey},
	"SCARD":       {minArgs: 1, maxArgs: 1, keys: firstArgKey},
	"SINTER":      {minArgs: 1, maxArgs: -1, keys: allArgKeys},
	"SUNION":      {minArgs: 1, maxArgs: -1, keys: allArgKeys},
	"SDIFF":       {minArgs: 1, maxArgs: -1, keys: allArgKeys},
	"SINTERSTORE": {minArgs: 2, maxArgs: -1, write: true, keys: allArgKeys, watchKeys: firstArgKey},
	"SUNIONSTORE": {minArgs: 2, maxArgs: -1, write: true, keys: allArgKeys, watchKeys: firstArgKey},
	"SDIFFSTORE":  {minArgs: 2, maxArgs: -1, write: true, keys: allArgKeys, watchKeys: firstArgKey},
	"SPOP":        {minArgs: 1, maxArgs: 2, write: true, keys: firstArgKey},
	"SRANDMEMBER": {minArgs: 1, maxArgs: 2, keys: firstArgKey},
	"SMOVE":       {minArgs: 3, maxArgs: 3, write: true, keys: firstTwoKeys},
	"SMISMEMBER":  {minArgs: 2, maxArgs: -1, keys: firstArgKey},
	"SSCAN":       {minArgs: 2, maxArgs: -1, keys: firstArgKey},

	// 有序集合
	"ZADD":             {minArgs: 3, maxArgs: -1, write: true, keys: firstArgKey},
	"ZRANGE":           {minArgs: 3, maxArgs: -1, keys: firstArgKey},
	"ZREVRANGE":        {minArgs: 3, maxArgs: -1, keys: firstArgKey},
	"ZRANGEBYSCORE":    {minArgs: 3, maxArgs: -1, keys: firstArgKey},
	"ZREVRANGEBYSCORE": {minArgs: 3, maxArgs: -1, keys: firstArgKey},
	"ZREM":             {minArgs: 2, maxArgs: -1, write: true, keys: firstArgKey},
	"ZCARD":            {minArgs: 1, maxArgs: 1, keys: firstArgKey},
	"ZSCORE":           {minArgs: 2, maxArgs: 2, keys: firstArgKey},
	"ZCOUNT":           {minArgs: 3, maxArgs: 3, keys: firstArgKey},
	"ZRANK":            {minArgs: 2, maxArgs: 3, keys: firstArgKey},
	"ZREVRANK":         {minArgs: 2, maxArgs: 3, keys: firstArgKey},
	"ZINCRBY":          {minArgs: 3, maxArgs: 3, write: true, keys: firstArgKey},
	"ZPOPMIN":          {minArgs: 1, maxArgs: 2, write: true, keys: firstArgKey},
	"ZPOPMAX":          {minArgs: 1, maxArgs: 2, write: true, keys: firstArgKey},
	"ZREMRANGEBYRANK":  {minArgs: 3, maxArgs: 3, write: true, keys: firstArgKey},
	"ZREMRANGEBYSCORE": {minArgs: 3, maxArgs: 3, write: true, keys: firstArgKey},
	"ZMSCORE":          {minArgs: 2, maxArgs: -1, keys: firstArgKey},
	"ZRANDMEMBER":      {minArgs: 1, maxArgs: 3, keys: firstArgKey},
	"ZSCAN":            {minArgs: 2, maxArgs: -1, keys: firstArgKey},

	// Stream
	"XADD":      {minArgs: 4, maxArgs: -1, write: true, keys: firstArgKey},
	"XRANGE":    {minArgs: 3, maxArgs: 5, keys: firstArgKey},
	"XREVRANGE": {minArgs: 3, maxArgs: 5, keys: firstArgKey},
	"XLEN":      {minArgs: 1, maxArgs: 1, keys: firstArgKey},
	"XREAD":     {minArgs: 3, maxArgs: -1},
	"XDEL":      {minArgs: 2, maxArgs: -1, write: true, keys: firstArgKey},
	"XTRIM":     {minArgs: 3, maxArgs: -1, write: true, keys: firstArgKey},
	"XSETID":    {minArgs: 2, maxArgs: -1, write: true, keys: firstArgKey},

	// 消费组。XREADGROUP 会改组游标与 PEL，是写命令而不是读命令——
	// 标错的话从节点会放行它，两端的消费进度立刻分叉。
	"XGROUP":     {minArgs: 1, maxArgs: -1, write: true, keys: secondArgKey},
	"XREADGROUP": {minArgs: 6, maxArgs: -1, write: true},
	"XACK":       {minArgs: 3, maxArgs: -1, write: true, keys: firstArgKey},
	"XPENDING":   {minArgs: 2, maxArgs: -1, keys: firstArgKey},
	"XCLAIM":     {minArgs: 5, maxArgs: -1, write: true, keys: firstArgKey},
	"XAUTOCLAIM": {minArgs: 5, maxArgs: -1, write: true, keys: firstArgKey},
	"XINFO":      {minArgs: 1, maxArgs: -1, keys: secondArgKey},

	// Pub/Sub
	"SUBSCRIBE":    {minArgs: 1, maxArgs: -1},
	"UNSUBSCRIBE":  {minArgs: 0, maxArgs: -1},
	"PSUBSCRIBE":   {minArgs: 1, maxArgs: -1},
	"PUNSUBSCRIBE": {minArgs: 0, maxArgs: -1},
	"PUBLISH":      {minArgs: 2, maxArgs: 2, write: true},
	"PUBSUB":       {minArgs: 1, maxArgs: -1},

	// 位图（值就是 string，因此 key 位置与 string 命令一致）
	"SETBIT":   {minArgs: 3, maxArgs: 3, write: true, keys: firstArgKey},
	"GETBIT":   {minArgs: 2, maxArgs: 2, keys: firstArgKey},
	"BITCOUNT": {minArgs: 1, maxArgs: 4, keys: firstArgKey},
	"BITPOS":   {minArgs: 2, maxArgs: 5, keys: firstArgKey},
	"BITOP":    {minArgs: 3, maxArgs: -1, write: true, keys: bitopKeys},

	// HyperLogLog
	"PFADD":   {minArgs: 1, maxArgs: -1, write: true, keys: firstArgKey},
	"PFCOUNT": {minArgs: 1, maxArgs: -1, keys: allArgKeys},
	"PFMERGE": {minArgs: 1, maxArgs: -1, write: true, keys: allArgKeys},

	// 内省
	"ECHO":    {minArgs: 1, maxArgs: 1},
	"HELLO":   {minArgs: 0, maxArgs: -1},
	"CLIENT":  {minArgs: 1, maxArgs: -1},
	"CONFIG":  {minArgs: 1, maxArgs: -1},
	"COMMAND": {minArgs: 0, maxArgs: -1},
	"ROLE":    {minArgs: 0, maxArgs: 0},

	// 空字符串也是合法的目标键，按执行器解析出的 STORE 标记判定写入。
	"SORT":    {minArgs: 1, maxArgs: -1, write: true, keys: sortKeys, writeOnlyIf: sortIsWrite},
	"SORT_RO": {minArgs: 1, maxArgs: -1, keys: firstArgKey},

	// 地理位置。底层就是 zset，因此 ZREM/ZCARD 等对 GEO key 照常可用
	"GEOADD":            {minArgs: 4, maxArgs: -1, write: true, keys: firstArgKey},
	"GEOPOS":            {minArgs: 1, maxArgs: -1, keys: firstArgKey},
	"GEOHASH":           {minArgs: 1, maxArgs: -1, keys: firstArgKey},
	"GEODIST":           {minArgs: 3, maxArgs: 4, keys: firstArgKey},
	"GEOSEARCH":         {minArgs: 6, maxArgs: -1, keys: firstArgKey},
	"GEOSEARCHSTORE":    {minArgs: 7, maxArgs: -1, write: true, keys: firstTwoKeys, watchKeys: firstArgKey},
	"GEORADIUS":         {minArgs: 5, maxArgs: -1, write: true, writeOnlyIf: geoRadiusIsWrite, keys: geoRadiusKeys, watchKeys: geoRadiusDestination},
	"GEORADIUSBYMEMBER": {minArgs: 4, maxArgs: -1, write: true, writeOnlyIf: geoRadiusIsWrite, keys: geoRadiusKeys, watchKeys: geoRadiusDestination},
	"GEORADIUS_RO":      {minArgs: 5, maxArgs: -1, keys: firstArgKey},

	"GEORADIUSBYMEMBER_RO": {minArgs: 4, maxArgs: -1, keys: firstArgKey},

	// 脚本。EVAL/EVALSHA 一律标为写：脚本里写什么要跑完才知道，
	// 保守地当成写命令，从节点上直接拒掉；只读脚本走 _RO 变体。
	"EVAL":       {minArgs: 2, maxArgs: -1, write: true, keys: evalKeys},
	"EVALSHA":    {minArgs: 2, maxArgs: -1, write: true, keys: evalKeys},
	"EVAL_RO":    {minArgs: 2, maxArgs: -1, keys: evalKeys},
	"EVALSHA_RO": {minArgs: 2, maxArgs: -1, keys: evalKeys},
	"SCRIPT":     {minArgs: 1, maxArgs: -1},

	// 有序集合的字典序范围与集合运算。
	// 非 STORE 版是读命令，STORE 版才是写——标错会让从节点拒掉合法的读命令。
	"ZRANGEBYLEX":    {minArgs: 3, maxArgs: 6, keys: firstArgKey},
	"ZREVRANGEBYLEX": {minArgs: 3, maxArgs: 6, keys: firstArgKey},
	"ZLEXCOUNT":      {minArgs: 3, maxArgs: 3, keys: firstArgKey},
	"ZREMRANGEBYLEX": {minArgs: 3, maxArgs: 3, write: true, keys: firstArgKey},
	"ZUNION":         {minArgs: 2, maxArgs: -1, keys: numkeysKeys},
	"ZINTER":         {minArgs: 2, maxArgs: -1, keys: numkeysKeys},
	"ZDIFF":          {minArgs: 2, maxArgs: -1, keys: numkeysKeys},
	"ZINTERCARD":     {minArgs: 2, maxArgs: -1, keys: numkeysKeys},
	"ZUNIONSTORE":    {minArgs: 3, maxArgs: -1, write: true, keys: storeAndNumkeysKeys, watchKeys: firstArgKey},
	"ZINTERSTORE":    {minArgs: 3, maxArgs: -1, write: true, keys: storeAndNumkeysKeys, watchKeys: firstArgKey},
	"ZDIFFSTORE":     {minArgs: 3, maxArgs: -1, write: true, keys: storeAndNumkeysKeys, watchKeys: firstArgKey},
	"ZRANGESTORE":    {minArgs: 4, maxArgs: -1, write: true, keys: firstArgKey}, // 仅目标键触发 WATCH

	// 位域与最长公共子序列
	"BITFIELD":    {minArgs: 1, maxArgs: -1, write: true, keys: firstArgKey},
	"BITFIELD_RO": {minArgs: 1, maxArgs: -1, keys: firstArgKey},
	"LCS":         {minArgs: 2, maxArgs: -1, keys: firstTwoKeys},

	// 多键弹出与 zset 阻塞弹出。阻塞版由自己管理锁，走 isBlockingCommand 那条路
	"LMPOP":    {minArgs: 3, maxArgs: -1, write: true, keys: numkeysKeys},
	"ZMPOP":    {minArgs: 3, maxArgs: -1, write: true, keys: numkeysKeys},
	"BLMPOP":   {minArgs: 4, maxArgs: -1, write: true},
	"BZMPOP":   {minArgs: 4, maxArgs: -1, write: true},
	"BZPOPMIN": {minArgs: 2, maxArgs: -1, write: true, keys: allButLastKey},
	"BZPOPMAX": {minArgs: 2, maxArgs: -1, write: true, keys: allButLastKey},

	// 补齐的小命令
	"LPUSHX":     {minArgs: 2, maxArgs: -1, write: true, keys: firstArgKey},
	"RPUSHX":     {minArgs: 2, maxArgs: -1, write: true, keys: firstArgKey},
	"HSTRLEN":    {minArgs: 2, maxArgs: 2, keys: firstArgKey},
	"SUBSTR":     {minArgs: 3, maxArgs: 3, keys: firstArgKey},
	"SINTERCARD": {minArgs: 2, maxArgs: -1, keys: numkeysKeys},
	"MOVE":       {minArgs: 2, maxArgs: 2, write: true, keys: firstArgKey},

	// 对象内省与转储
	"OBJECT":  {minArgs: 1, maxArgs: 2, keys: secondArgKey},
	"DUMP":    {minArgs: 1, maxArgs: 1, keys: firstArgKey},
	"RESTORE": {minArgs: 3, maxArgs: -1, write: true, keys: firstArgKey},

	// 服务器
	"INFO":   {minArgs: 0, maxArgs: 1},
	"DBSIZE": {minArgs: 0, maxArgs: 0},
	"TIME":   {minArgs: 0, maxArgs: 0},
}

// commandNames 把命令名映射到表内共享的规范大写常量，供零分配解析使用。
var commandNames = func() map[string]string {
	m := make(map[string]string, len(commandTable))
	for name := range commandTable {
		m[name] = name
	}
	return m
}()

// canonicalCommand 把原始命令名解析成规范大写形式。
//
// 命中已知命令时全程零堆分配：大写化在栈上的定长缓冲里完成，map 查找用
// string(buf) 形式（编译器对该模式不分配），返回的是表内共享的常量字符串
// ——因此它可以被 AOF、事务队列等任何地方长期持有。
// 返回 ok=false 表示不是已知命令，调用方自行走分配路径拿大写名用于报错。
func canonicalCommand(raw []byte) (string, bool) {
	// 官方基准与绝大多数业务流量都由 GET/SET 构成。先按字节匹配这两条，
	// 避免为了三个字节构造栈缓冲并做一次哈希表查询。
	if len(raw) == 3 {
		a, b, c := raw[0], raw[1], raw[2]
		if 'a' <= a && a <= 'z' {
			a -= 'a' - 'A'
		}
		if 'a' <= b && b <= 'z' {
			b -= 'a' - 'A'
		}
		if 'a' <= c && c <= 'z' {
			c -= 'a' - 'A'
		}
		switch {
		case a == 'G' && b == 'E' && c == 'T':
			return "GET", true
		case a == 'S' && b == 'E' && c == 'T':
			return "SET", true
		}
	}

	// 最长的已知命令是 PUNSUBSCRIBE（12 字节），24 足够并留出余量
	if len(raw) == 0 || len(raw) > 24 {
		return "", false
	}
	var buf [24]byte
	for i, b := range raw {
		if 'a' <= b && b <= 'z' {
			b -= 'a' - 'A'
		}
		buf[i] = b
	}
	name, ok := commandNames[string(buf[:len(raw)])]
	return name, ok
}

// lookupCommand 返回命令元信息。
func lookupCommand(name string) (commandSpec, bool) {
	spec, ok := commandTable[name]
	return spec, ok
}

// isWriteCommand 报告命令是否会修改数据（计入 TPS）。
func isWriteCommand(cmd string, args []string) bool {
	spec, ok := commandTable[cmd]
	return ok && spec.isWriteWith(args)
}

// isPersistentWriteCommand 报告命令是否走通用的 AOF 追加路径。
//
// 三类命令被排除：PUBLISH 会改变订阅者可见的状态但没有落盘的必要；
// 阻塞命令必须改写成非阻塞形式再记录（原样记下 BLPOP 会让重放卡死）；
// EVAL 传播的是脚本产生的每一条写，脚本本身不落盘（否则从节点会把
// 脚本再跑一遍，脚本里的 TIME、随机数就会让主从分叉）。
// 这三类都由各自的实现负责追加。
func isPersistentWriteCommand(cmd string, args []string) bool {
	return isWriteCommand(cmd, args) && cmd != "PUBLISH" &&
		!isBlockingCommand(cmd) && !isScriptCommand(cmd)
}

// checkArity 校验参数个数，返回 false 表示个数不合法。
func (spec commandSpec) checkArity(n int) bool {
	if n < spec.minArgs {
		return false
	}
	return spec.maxArgs < 0 || n <= spec.maxArgs
}

func (spec commandSpec) affectedKeys(args []string) []string {
	if spec.watchKeys != nil {
		return spec.watchKeys(args)
	}
	return spec.accessedKeys(args)
}

func (spec commandSpec) accessedKeys(args []string) []string {
	if spec.keys == nil {
		return nil
	}
	return spec.keys(args)
}
