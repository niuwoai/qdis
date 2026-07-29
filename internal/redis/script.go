package redis

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"strings"
	"sync"
	"time"

	"github.com/tidwall/redcon"
	lua "github.com/yuin/gopher-lua"
	"github.com/yuin/gopher-lua/parse"
)

// Lua 脚本支持。
//
// 三个设计决定，每个都关系到正确性而不只是实现风格：
//
// 1. 复制传播的是**副作用**而不是脚本本身。脚本里每条 redis.call 的写单独
//    落 AOF，EVAL 自己一个字都不落。这样脚本用 TIME、随机数、甚至读取
//    外部状态来决定写什么都不会导致主从分叉——从节点永远看不到 EVAL，
//    只看到一串确定的写命令。代价是 AOF 体积可能大于脚本本身，值得。
//
// 2. 脚本整体持事务屏障**写锁**，与 EXEC 同级。Lua 最经典的用途就是原子的
//    check-and-set，如果脚本中途能被其他连接插入写入，这类脚本会静默失效
//    ——测试还照样绿，线上偶发丢更新。
//
// 3. 沙箱按「白名单开库」而不是「开完再删」。这是多租户服务，一个能读文件
//    或起进程的脚本就是越权。os/io/debug/package 一律不开，base 库里
//    dofile/loadfile/load/require 这些能触到文件系统或绕过沙箱的也移除。
//
// 另外脚本有执行超时。没有超时的话，一个 `while true do end` 会一直攥着
// 屏障写锁和 AOF 锁，把整个租户彻底卡死。

// scriptExecTimeout 是单次脚本执行的上限。
//
// 超时不是防御「恶意脚本」的完整方案（脚本已经能被超时打断，但打断点之前
// 产生的写不会回滚），而是保证一个死循环不会永久占住租户的锁。
const scriptExecTimeout = 5 * time.Second

// 脚本里禁用的命令。理由各不相同：
//   - 订阅类会把连接切进订阅模式，而脚本的「连接」是个内存里的捕获器
//   - 事务类与脚本自身的原子性语义冲突
//   - 嵌套 EVAL 会让副作用传播与锁的推理变得不可控
var scriptForbiddenCommands = map[string]struct{}{
	"SUBSCRIBE": {}, "UNSUBSCRIBE": {}, "PSUBSCRIBE": {}, "PUNSUBSCRIBE": {},
	"MULTI": {}, "EXEC": {}, "DISCARD": {}, "WATCH": {}, "UNWATCH": {},
	"EVAL": {}, "EVALSHA": {}, "EVAL_RO": {}, "EVALSHA_RO": {}, "SCRIPT": {},
	"AUTH": {}, "HELLO": {}, "QUIT": {},
}

// isScriptCommand 报告命令是否走脚本这条自行管理锁的通路。
func isScriptCommand(cmd string) bool {
	switch cmd {
	case "EVAL", "EVALSHA", "EVAL_RO", "EVALSHA_RO", "SCRIPT":
		return true
	}
	return false
}

// scriptCache 是租户级的脚本缓存。
//
// 按租户隔离而不是全局共享：一个租户的 SCRIPT FLUSH 不该清掉别人的缓存，
// 而 EVALSHA 命中别的租户加载过的脚本更是横向的信息泄露。
type scriptCache struct {
	mu      sync.RWMutex
	scripts map[string]*cachedScript // sha1(小写十六进制) → 条目
}

// cachedScript 是一条缓存的脚本：源码，外加编译产物。
//
// 缓存编译产物是因为解析加编译占了一次 EVAL 固定开销的大头——实测空脚本
// `return 1` 有 63% 花在 LoadString 上（parse 30% + compile 32%）。
// 此前连 EVALSHA 都要重新编译一遍，SHA 只省了网络传输。
//
// *lua.FunctionProto 编译完就只读，可以安全地被多个 LState 共享；
// 每次执行用 NewFunctionFromProto 绑到当前解释器上即可。
type cachedScript struct {
	body string

	// once 保证并发的首次执行只编译一次。编译失败也要记住——
	// 语法错的脚本反复重试不该每次都重新解析一遍。
	once  sync.Once
	proto *lua.FunctionProto
	err   error
}

// compiled 返回编译产物，必要时先编译。
func (cs *cachedScript) compiled() (*lua.FunctionProto, error) {
	cs.once.Do(func() {
		// chunk 名必须是 "<string>"：LoadString 用的就是它，
		// cleanLuaMessage 按这个前缀把报错改写成 Redis 的 user_script:N 形式。
		// 换个名字，语法错误的文案就跟真 Redis 对不上了。
		chunk, err := parse.Parse(strings.NewReader(cs.body), "<string>")
		if err != nil {
			cs.err = err
			return
		}
		cs.proto, cs.err = lua.Compile(chunk, "<string>")
	})
	return cs.proto, cs.err
}

func newScriptCache() *scriptCache {
	return &scriptCache{scripts: make(map[string]*cachedScript)}
}

func (c *scriptCache) put(body string) string {
	sum := sha1.Sum([]byte(body))
	sha := hex.EncodeToString(sum[:])
	c.mu.Lock()
	if _, ok := c.scripts[sha]; !ok {
		// 同一份源码重复 put 时保留原条目，编译产物才不会被丢掉
		c.scripts[sha] = &cachedScript{body: body}
	}
	c.mu.Unlock()
	return sha
}

func (c *scriptCache) get(sha string) (string, bool) {
	cs, ok := c.entry(sha)
	if !ok {
		return "", false
	}
	return cs.body, true
}

func (c *scriptCache) entry(sha string) (*cachedScript, bool) {
	c.mu.RLock()
	cs, ok := c.scripts[strings.ToLower(sha)]
	c.mu.RUnlock()
	return cs, ok
}

func (c *scriptCache) flush() {
	c.mu.Lock()
	c.scripts = make(map[string]*cachedScript)
	c.mu.Unlock()
}

// luaCallCtx 是一次脚本执行的上下文，redis.call 靠它找到该操作哪个库。
type luaCallCtx struct {
	server   *Server
	tenant   *TenantStore
	db       *RedisDB
	dbIndex  int
	readOnly bool // EVAL_RO：脚本内禁止写命令
}

// luaRuntime 把一个 Lua 解释器和它当前服务的上下文绑在一起。
//
// 解释器是池化复用的（新建一个要几百微秒，每条 EVAL 都建太浪费），
// 而注册进去的 Go 函数需要拿到「本次」的上下文，所以用这层可变的间接。
// 复用的前提是脚本不能留下全局状态——这由 _G 的元表守卫保证。
type luaRuntime struct {
	L   *lua.LState
	ctx *luaCallCtx

	// bigArgs 记录本次入参是否大到值得在归还时清掉，见 runWithRuntime
	bigArgs bool
}

// bigArgsThreshold 是「入参大到不该留在池里」的界。
//
// 取 64 是个折中：绝大多数脚本的 KEYS/ARGV 在个位数，走不到清理这条路；
// 而批量脚本传上千个参数时，那份表不会被池里的解释器一直攥着。
const bigArgsThreshold = 64

// scriptRuntimePool 复用解释器实例。
//
// 这里不用 sync.Pool 的 New 字段：newLuaRuntime 最终会引用到 routeCommand，
// 而 routeCommand 又会调回脚本入口，构成包级变量的初始化环。改成在
// runWithRuntime 里按需创建即可绕开。
var scriptRuntimePool sync.Pool

func newLuaRuntime() *luaRuntime {
	L := lua.NewState(lua.Options{SkipOpenLibs: true})
	rt := &luaRuntime{L: L}

	// 白名单开库：只开这四个。os/io/debug/package/coroutine 一律不开——
	// 这是多租户服务，脚本不该有能力接触文件系统或宿主进程。
	for _, lib := range []struct {
		name string
		fn   lua.LGFunction
	}{
		{lua.BaseLibName, lua.OpenBase},
		{lua.TabLibName, lua.OpenTable},
		{lua.StringLibName, lua.OpenString},
		{lua.MathLibName, lua.OpenMath},
	} {
		L.Push(L.NewFunction(lib.fn))
		L.Push(lua.LString(lib.name))
		L.Call(1, 0)
	}

	// base 库里仍有能读文件或绕过沙箱的口子，逐个摘掉
	for _, name := range []string{
		"dofile", "loadfile", "load", "loadstring", "require", "module",
		"collectgarbage", "getfenv", "setfenv", "newproxy", "print",
	} {
		L.G.Global.RawSetString(name, lua.LNil)
	}

	rt.registerRedisTable()
	registerCJSON(L)
	rt.guardGlobals()
	return rt
}

// guardGlobals 禁止脚本读写未声明的全局变量。
//
// 这既是 Redis 的既有行为（能挡住 `local` 忘写这类典型笔误），也是解释器
// 能被安全复用的前提：脚本留不下任何全局状态，下一次执行就是干净的。
func (rt *luaRuntime) guardGlobals() {
	L := rt.L
	mt := L.NewTable()
	L.SetGlobal("__qlite_guard_placeholder", lua.LNil)
	mt.RawSetString("__newindex", L.NewFunction(func(L *lua.LState) int {
		// 文案与 Redis 7.x 逐字一致。它没带上变量名，不如「创建了全局变量 x」
		// 好用，但脚本作者可能已经在按这句话匹配，兼容优先。
		L.RaiseError("Attempt to modify a readonly table")
		return 0
	}))
	mt.RawSetString("__index", L.NewFunction(func(L *lua.LState) int {
		name := L.CheckAny(2).String()
		L.RaiseError("Script attempted to access nonexistent global variable '%s'", name)
		return 0
	}))
	L.SetMetatable(L.G.Global, mt)
}

// registerRedisTable 装配脚本可见的 redis 表。
func (rt *luaRuntime) registerRedisTable() {
	L := rt.L
	tbl := L.NewTable()

	tbl.RawSetString("call", L.NewFunction(func(L *lua.LState) int { return rt.redisCall(L, true) }))
	tbl.RawSetString("pcall", L.NewFunction(func(L *lua.LState) int { return rt.redisCall(L, false) }))

	tbl.RawSetString("error_reply", L.NewFunction(func(L *lua.LState) int {
		msg := L.CheckString(1)
		// Redis 会给不带前缀的消息补上通用的 ERR
		if !strings.Contains(msg, " ") || !isErrorPrefix(msg) {
			msg = "ERR " + msg
		}
		t := L.NewTable()
		t.RawSetString("err", lua.LString(msg))
		L.Push(t)
		return 1
	}))
	tbl.RawSetString("status_reply", L.NewFunction(func(L *lua.LState) int {
		t := L.NewTable()
		t.RawSetString("ok", lua.LString(L.CheckString(1)))
		L.Push(t)
		return 1
	}))
	tbl.RawSetString("sha1hex", L.NewFunction(func(L *lua.LState) int {
		sum := sha1.Sum([]byte(L.CheckString(1)))
		L.Push(lua.LString(hex.EncodeToString(sum[:])))
		return 1
	}))
	tbl.RawSetString("log", L.NewFunction(func(L *lua.LState) int { return 0 }))
	tbl.RawSetString("breakpoint", L.NewFunction(func(L *lua.LState) int {
		L.Push(lua.LFalse)
		return 1
	}))
	tbl.RawSetString("debug", L.NewFunction(func(L *lua.LState) int { return 0 }))
	// setresp 只接受 2：我们不支持 RESP3
	tbl.RawSetString("setresp", L.NewFunction(func(L *lua.LState) int {
		if L.CheckInt(1) != 2 {
			L.RaiseError("RESP3 is not supported by this server")
		}
		return 0
	}))
	// 复制控制常量：我们恒定按副作用传播，这些只为脚本兼容而存在
	tbl.RawSetString("replicate_commands", L.NewFunction(func(L *lua.LState) int {
		L.Push(lua.LTrue)
		return 1
	}))
	tbl.RawSetString("set_repl", L.NewFunction(func(L *lua.LState) int { return 0 }))
	for name, v := range map[string]int{
		"LOG_DEBUG": 0, "LOG_VERBOSE": 1, "LOG_NOTICE": 2, "LOG_WARNING": 3,
		"REPL_NONE": 0, "REPL_AOF": 1, "REPL_SLAVE": 2, "REPL_REPLICA": 2, "REPL_ALL": 3,
	} {
		tbl.RawSetString(name, lua.LNumber(v))
	}

	L.G.Global.RawSetString("redis", tbl)
	L.G.Global.RawSetString("server", tbl) // Redis 7.x 起的别名
}

// isErrorPrefix 判断消息是否已带形如 "ERR " / "WRONGTYPE " 的错误码前缀。
func isErrorPrefix(msg string) bool {
	space := strings.IndexByte(msg, ' ')
	if space <= 0 {
		return false
	}
	for i := 0; i < space; i++ {
		if msg[i] < 'A' || msg[i] > 'Z' {
			return false
		}
	}
	return true
}

// redisCall 实现 redis.call / redis.pcall。
// raise=true 时命令报错会抛成 Lua 错误，false 时返回 {err=...} 表。
func (rt *luaRuntime) redisCall(L *lua.LState, raise bool) int {
	n := L.GetTop()
	if n == 0 {
		return luaCallError(L, raise, "ERR Please specify at least one argument for this redis lib call")
	}

	argv := make([]string, 0, n)
	for i := 1; i <= n; i++ {
		switch v := L.Get(i).(type) {
		case lua.LString:
			argv = append(argv, string(v))
		case lua.LNumber:
			// 与分值输出走同一套规则：能无损装进 int64 的按整数打，
			// 否则按最短表示。实测两条路径的分界都在 ±LLONG_MAX/2：
			// 1e18 出来是 "1000000000000000000"，5e18 才变成 "5e+18"。
			argv = append(argv, formatScore(float64(v)))
		default:
			return luaCallError(L, raise, "ERR Lua redis lib command arguments must be strings or integers")
		}
	}

	reply, errMsg := rt.execScriptCommand(argv)
	if errMsg != "" {
		return luaCallError(L, raise, errMsg)
	}
	L.Push(respToLua(L, reply))
	return 1
}

// luaCallError 按 call/pcall 的差异回报错误。
func luaCallError(L *lua.LState, raise bool, msg string) int {
	if raise {
		// 抛表而不是字符串，脚本用 pcall 捕获时能拿到 err 字段
		t := L.NewTable()
		t.RawSetString("err", lua.LString(msg))
		L.Error(t, 1)
		return 0
	}
	t := L.NewTable()
	t.RawSetString("err", lua.LString(msg))
	L.Push(t)
	return 1
}

// execScriptCommand 执行脚本内的一条 Redis 命令。
//
// 调用方（EVAL 的入口）已经持有事务屏障写锁与 AOF 顺序锁，因此这里既不加锁
// 也不能加锁——重复获取会立刻自死锁。
func (rt *luaRuntime) execScriptCommand(argv []string) (respValue, string) {
	ctx := rt.ctx
	command := strings.ToUpper(argv[0])
	args := argv[1:]

	if _, forbidden := scriptForbiddenCommands[command]; forbidden {
		return respValue{}, "ERR This Redis command is not allowed from script"
	}
	spec, known := lookupCommand(command)
	if !known {
		return respValue{}, "ERR Unknown Redis command called from script"
	}
	if !spec.checkArity(len(args)) {
		return respValue{}, "ERR Wrong number of args calling Redis command from script"
	}

	isWrite := spec.isWriteWith(args)
	if isWrite && ctx.readOnly {
		return respValue{}, "ERR Write commands are not allowed from read-only scripts."
	}
	if isWrite && ReplicaMode.Load() {
		return respValue{}, "READONLY You can't write against a read only replica."
	}

	cap := &replyCapture{}
	ctx.server.routeCommand(cap, ctx.tenant, ctx.db, command, args)
	if cap.errMsg != "" {
		return respValue{}, cap.errMsg
	}

	if isWrite {
		// 副作用逐条落 AOF：从节点看到的是这些具体的写，而不是 EVAL。
		// 顺序上先落淘汰产生的 DEL，与普通写命令的处理一致。
		ctx.server.appendScriptEffect(ctx.tenant, ctx.dbIndex, command, args, cap)
		ctx.tenant.watch.touch(ctx.dbIndex, spec.affectedKeys(args))
	}
	return cap.value(), ""
}

// appendScriptEffect 把脚本内一条写命令的效果写入 AOF/复制流。
func (s *Server) appendScriptEffect(tenant *TenantStore, dbIndex int, command string, args []string, cap *replyCapture) {
	if s.aof == nil {
		return
	}
	s.appendEvictions(tenant)
	if cap.effCmd == effectNoop {
		return
	}
	aofCmd, aofArgs := normalizeForAOF(command, args)
	if cap.effCmd != "" {
		aofCmd, aofArgs = cap.effCmd, cap.effArgs
	}
	if err := s.aof.AppendRedis(tenant.InstanceID, dbIndex, aofCmd, aofArgs); err != nil {
		logAOFFailure(tenant.InstanceID, aofCmd, err)
	}
}

// runScript 执行脚本体并把结果写回客户端连接。
func (rt *luaRuntime) runScript(conn redcon.Conn, script *cachedScript, sha string, keys, argv []string) {
	L := rt.L

	// 超时保护：死循环脚本不能永久占住租户的锁
	ctx, cancel := context.WithTimeout(context.Background(), scriptExecTimeout)
	defer cancel()
	L.SetContext(ctx)
	defer L.RemoveContext()

	// KEYS/ARGV 用 rawset 写入，绕过禁止创建全局变量的守卫
	L.G.Global.RawSetString("KEYS", stringsToLuaTable(L, keys))
	L.G.Global.RawSetString("ARGV", stringsToLuaTable(L, argv))
	rt.bigArgs = len(keys)+len(argv) >= bigArgsThreshold

	proto, err := script.compiled()
	if err != nil {
		conn.WriteError("ERR Error compiling script (new function): " + cleanLuaMessage(err.Error()))
		return
	}
	L.Push(L.NewFunctionFromProto(proto))
	if err := L.PCall(0, 1, nil); err != nil {
		conn.WriteError(scriptRuntimeError(err, sha))
		return
	}

	result := L.Get(-1)
	L.Pop(1)
	writeLuaValue(conn, L, result)
}

// cleanLuaMessage 把 gopher-lua 的错误信息整理成 Redis 的形状。
//
// 两处要改：gopher-lua 用 `<string>` 指代脚本，Redis 用 `user_script`；
// 以及它会把整个 stack traceback 拼进错误串，对客户端来说纯属噪音
// （错误要通过 RESP 的单行错误回复发出去，塞一大段调用栈进去毫无意义）。
func cleanLuaMessage(msg string) string {
	if i := strings.Index(msg, "\nstack traceback:"); i >= 0 {
		msg = msg[:i]
	}
	// LoadString 的报错形如 "<string> line:1(column:7) near 'is': parse error"
	msg = strings.ReplaceAll(msg, "<string> line:", "user_script:")
	msg = strings.ReplaceAll(msg, "<string>:", "user_script:")
	return strings.TrimSpace(strings.Join(strings.Fields(msg), " "))
}

// scriptLineOf 从 "user_script:12: ..." 里取出行号，取不到时返回 1。
func scriptLineOf(msg string) string {
	const prefix = "user_script:"
	i := strings.Index(msg, prefix)
	if i < 0 {
		return "1"
	}
	rest := msg[i+len(prefix):]
	end := 0
	for end < len(rest) && rest[end] >= '0' && rest[end] <= '9' {
		end++
	}
	if end == 0 {
		return "1"
	}
	return rest[:end]
}

// scriptRuntimeError 把 Lua 抛出的错误整理成客户端能识别的错误串。
//
// redis.call 失败时抛的是 {err=...} 表，其中的错误码要原样透出去——
// 客户端库靠 WRONGTYPE / NOSCRIPT 这类前缀分流，包一层就分不出来了。
// 末尾按 Redis 的格式补上脚本 SHA 与出错行，方便定位是哪个脚本挂了。
func scriptRuntimeError(err error, sha string) string {
	apiErr, ok := err.(*lua.ApiError)
	if !ok {
		return "ERR Error running script: " + err.Error()
	}

	// redis.call 抛出的错误表：原始错误码优先
	if tbl, isTable := apiErr.Object.(*lua.LTable); isTable {
		if e, isStr := tbl.RawGetString("err").(lua.LString); isStr {
			return string(e) + " script: " + sha + ", on @user_script:1."
		}
	}

	msg := cleanLuaMessage(apiErr.Error())
	// 超时走 SetContext 的取消路径，报错文案是 Go 侧的，单独识别
	if strings.Contains(msg, "context deadline exceeded") {
		return "ERR Script exceeded time limit script: " + sha + ", on @user_script:1."
	}
	if !isErrorPrefix(msg) {
		msg = "ERR " + msg
	}
	return msg + " script: " + sha + ", on @user_script:" + scriptLineOf(msg) + "."
}

// stringsToLuaTable 把字符串切片装成 Lua 数组表。
//
// 用 CreateTable 而不是 NewTable：后者无条件按默认容量预分配一个 32 槽的
// 切片**和**一个 32 桶的 map，KEYS/ARGV 各一份，每条 EVAL 都要付两次。
// 实测这一项占了空脚本执行时间的 39%。
//
// 这两个表纯粹是数组，字符串 map 一次都用不上，所以 hcap 给 0；
// 空列表时 acap 也是 0，连数组都不分配。
func stringsToLuaTable(L *lua.LState, items []string) *lua.LTable {
	t := L.CreateTable(len(items), 0)
	for i, v := range items {
		t.RawSetInt(i+1, lua.LString(v))
	}
	return t
}

// runWithRuntime 从池中取一个解释器执行 fn，用完归还。
func runWithRuntime(ctx *luaCallCtx, fn func(rt *luaRuntime)) {
	rt, ok := scriptRuntimePool.Get().(*luaRuntime)
	if !ok {
		rt = newLuaRuntime()
	}
	rt.ctx = ctx
	defer func() {
		rt.ctx = nil
		// 归还前一般不需要清 KEYS/ARGV：每次执行开头都会重新赋值，
		// 下一个脚本看不到上一次的入参。清理的唯一作用是别让池里的解释器
		// 攥着一份大入参不放，所以只在确实攥着大东西时才清。
		//
		// 这两次 RawSetString 不是可以忽略的开销——全局表的 map 写入，
		// 实测占空脚本执行时间的近两成。
		if rt.bigArgs {
			rt.bigArgs = false
			rt.L.G.Global.RawSetString("KEYS", lua.LNil)
			rt.L.G.Global.RawSetString("ARGV", lua.LNil)
		}
		scriptRuntimePool.Put(rt)
	}()
	fn(rt)
}

// luaTableIsArrayLike 判断表是否要按数组回复。
func writeLuaValue(conn redcon.Conn, L *lua.LState, v lua.LValue) {
	switch val := v.(type) {
	case *lua.LNilType:
		conn.WriteNull()
	case lua.LBool:
		// Lua 的 false 映射成 nil、true 映射成 1，这是 Redis 的既定规则
		if bool(val) {
			conn.WriteInt64(1)
		} else {
			conn.WriteNull()
		}
	case lua.LNumber:
		// 数字一律截断成整数，小数部分会丢——这也是 Redis 的行为
		conn.WriteInt64(int64(val))
	case lua.LString:
		conn.WriteBulkString(string(val))
	case *lua.LTable:
		if e, ok := val.RawGetString("err").(lua.LString); ok {
			conn.WriteError(string(e))
			return
		}
		if o, ok := val.RawGetString("ok").(lua.LString); ok {
			conn.WriteString(string(o))
			return
		}
		// 数组：从下标 1 开始，遇到第一个 nil 即截断
		var items []lua.LValue
		for i := 1; ; i++ {
			item := val.RawGetInt(i)
			if item == lua.LNil {
				break
			}
			items = append(items, item)
		}
		conn.WriteArray(len(items))
		for _, item := range items {
			writeLuaValue(conn, L, item)
		}
	default:
		conn.WriteNull()
	}
}

// respToLua 把命令返回值转成 Lua 值。
func respToLua(L *lua.LState, v respValue) lua.LValue {
	switch v.typ {
	case respNil:
		// nil 回复在 Lua 里是 false，不是 nil——脚本常写 `if r then`
		return lua.LFalse
	case respInt:
		return lua.LNumber(v.num)
	case respBulk:
		return lua.LString(v.str)
	case respStatus:
		t := L.NewTable()
		t.RawSetString("ok", lua.LString(v.str))
		return t
	case respError:
		t := L.NewTable()
		t.RawSetString("err", lua.LString(v.str))
		return t
	case respArray:
		t := L.NewTable()
		for i, item := range v.arr {
			t.RawSetInt(i+1, respToLua(L, item))
		}
		return t
	}
	return lua.LFalse
}
