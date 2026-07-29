package redis

import (
	"strconv"
	"strings"
	"sync"
	"testing"
)

// TestScriptProtoSharedAcrossRuntimes 并发跑同一个脚本。
//
// 编译产物（*lua.FunctionProto）是跨解释器共享的，这是缓存能省下编译开销的
// 前提。共享只读数据本身没问题，但一旦哪天有人往 proto 上写东西，就是数据竞争。
// 这个用例配合 -race 盯这一条。
//
// 同时验证结果正确：每个 goroutine 拿到自己的 KEYS/ARGV，不会串台。
func TestScriptProtoSharedAcrossRuntimes(t *testing.T) {
	s, tenant, db := newTestServer(t)

	const body = "return KEYS[1] .. '=' .. ARGV[1]"
	const workers = 16
	const rounds = 30

	var wg sync.WaitGroup
	errs := make(chan string, workers*rounds)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			key := "k" + strconv.Itoa(w)
			val := "v" + strconv.Itoa(w)
			want := key + "=" + val
			for i := 0; i < rounds; i++ {
				c := &replyCapture{}
				s.cmdEval(c, tenant, db, 0, []string{body, "1", key, val}, false)
				if c.errMsg != "" {
					errs <- "报错：" + c.errMsg
					return
				}
				if got := c.value().str; got != want {
					errs <- "期望 " + want + "，实际 " + got
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	if e, ok := <-errs; ok {
		t.Fatal(e)
	}
}

// TestScriptCompileErrorIsSticky 语法错的脚本每次都要报同样的错。
//
// 编译结果（含失败）是 memo 化的。若只缓存成功、失败时留下一个 nil proto，
// 第二次执行就会拿着 nil 去 NewFunctionFromProto——那是 panic，不是错误回复。
func TestScriptCompileErrorIsSticky(t *testing.T) {
	s, tenant, db := newTestServer(t)

	for i := 0; i < 3; i++ {
		c := &replyCapture{}
		s.cmdEval(c, tenant, db, 0, []string{"this is not lua", "0"}, false)
		if !strings.HasPrefix(c.errMsg, "ERR Error compiling script") {
			t.Fatalf("第 %d 次执行应报编译错误，实际 %q", i+1, c.errMsg)
		}
	}
}

// TestScriptCacheKeepsCompiledProto 同一份源码反复 put 不该丢掉编译产物。
//
// put 每次都新建条目的话，缓存等于没有——每次 EVAL 又要重新编译一遍。
// 这个退化不会让任何功能测试变红，只是悄悄慢回去，所以要单独盯。
func TestScriptCacheKeepsCompiledProto(t *testing.T) {
	c := newScriptCache()
	const body = "return 1"

	sha := c.put(body)
	first, ok := c.entry(sha)
	if !ok {
		t.Fatal("put 之后应能取到条目")
	}
	if _, err := first.compiled(); err != nil {
		t.Fatalf("编译失败: %v", err)
	}

	c.put(body)
	second, _ := c.entry(sha)
	if second != first {
		t.Fatal("重复 put 同一份源码时换了条目，编译产物被丢掉了")
	}
	if second.proto == nil {
		t.Fatal("编译产物丢了")
	}

	// FLUSH 之后必须是全新的条目，否则 SCRIPT FLUSH 形同虚设
	c.flush()
	if _, ok := c.entry(sha); ok {
		t.Fatal("flush 之后不该还能取到条目")
	}
}

// TestScriptArgsDoNotLeakBetweenRuns 归还解释器时不再无条件清 KEYS/ARGV，
// 这个用例盯的就是由此可能引入的串台。
//
// 安全的前提是「每次执行开头都重新赋值」。哪天有人把赋值挪到条件分支里，
// 下一个脚本就会看到上一个脚本的入参——在多租户服务里这是数据泄露，
// 不只是结果不对。
func TestScriptArgsDoNotLeakBetweenRuns(t *testing.T) {
	s, tenant, db := newTestServer(t)

	run := func(script string, args ...string) string {
		c := &replyCapture{}
		s.cmdEval(c, tenant, db, 0, append([]string{script}, args...), false)
		if c.errMsg != "" {
			return "ERR:" + c.errMsg
		}
		return c.value().str
	}

	// 先跑一个带大量入参的（超过 bigArgsThreshold，会触发清理）
	big := []string{"return KEYS[1]", "1", "bigkey"}
	for i := 0; i < bigArgsThreshold; i++ {
		big = append(big, "arg")
	}
	if got := run(big[0], big[1:]...); got != "bigkey" {
		t.Fatalf("大入参脚本结果错：%q", got)
	}

	// 再跑一个不带入参的：不该看到上一次的 KEYS/ARGV
	const probe = `
if #KEYS ~= 0 then return 'leaked KEYS len=' .. #KEYS end
if #ARGV ~= 0 then return 'leaked ARGV len=' .. #ARGV end
return 'clean'
`
	if got := run(probe, "0"); got != "clean" {
		t.Fatalf("空入参脚本看到了上一次的数据：%q", got)
	}

	// 小入参同样不能串台（这条走的是「不清理」那条路）
	if got := run("return KEYS[1] .. '/' .. ARGV[1]", "1", "k1", "v1"); got != "k1/v1" {
		t.Fatalf("小入参结果错：%q", got)
	}
	if got := run(probe, "0"); got != "clean" {
		t.Fatalf("不清理路径下发生了串台：%q", got)
	}

	// 反复交替，确保池里的解释器被复用时也干净
	for i := 0; i < 20; i++ {
		if got := run("return #KEYS", "2", "a", "b"); got != "" {
			// 数字回复走 num 字段，这里只要不报错即可
			_ = got
		}
		if got := run(probe, "0"); got != "clean" {
			t.Fatalf("第 %d 轮交替后串台：%q", i, got)
		}
	}
}
