package redis

import (
	"strings"
	"sync"
	"testing"
	"time"
)

// 与真实 Redis 的差分测试（test/compat_test.rb）已经覆盖了脚本的返回值语义，
// 这里只测差分测不到的三类东西：并发下的原子性、超时、以及解释器复用的隔离性。

// 脚本必须整体原子。这是 Lua 存在的首要理由——没有它，
// 「读-判断-写」的脚本会在并发下静默丢更新，而单线程测试永远发现不了。
func TestScriptIsAtomicUnderConcurrency(t *testing.T) {
	s, tenant, db := newTestServer(t)

	// 这个脚本读出计数、算出新值、再写回。三步之间只要能被插入其他连接的
	// 同一个脚本，最终结果就会小于预期次数。
	const script = `
		local v = tonumber(redis.call('GET', KEYS[1]) or '0')
		local n = v + 1
		redis.call('SET', KEYS[1], n)
		return n
	`
	run(s, tenant, db, "SET", "counter", "0")

	const workers, perWorker = 8, 60
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				// 必须走 handleScriptCommand——原子性正是由它取的屏障写锁提供的。
				// 若在测试里自己加锁再调 cmdEval，测的就是测试自己的锁，
				// 生产代码把锁去掉也照样绿。
				s.handleScriptCommand(&replyCapture{}, &connCtx{id: id}, tenant, 0,
					"EVAL", []string{script, "1", "counter"})
			}
		}(w)
	}
	wg.Wait()

	got, _ := run(s, tenant, db, "GET", "counter")
	want := workers * perWorker
	if got != itoa(want) {
		t.Fatalf("并发下计数应为 %d，实际 %s——脚本没有原子执行", want, got)
	}
}

// 死循环脚本必须被超时打断。脚本执行期间攥着事务屏障写锁与 AOF 顺序锁，
// 打不断就等于整个租户永久挂死。
func TestScriptTimeoutInterruptsInfiniteLoop(t *testing.T) {
	s, tenant, db := newTestServer(t)

	done := make(chan string, 1)
	go func() {
		c := &replyCapture{}
		s.cmdEval(c, tenant, db, 0, []string{"while true do end", "0"}, false)
		done <- c.errMsg
	}()

	select {
	case errMsg := <-done:
		if !strings.Contains(errMsg, "time limit") {
			t.Fatalf("死循环应因超时被打断，实际错误：%q", errMsg)
		}
	case <-time.After(scriptExecTimeout + 10*time.Second):
		t.Fatal("死循环脚本没有被超时打断——租户会被永久挂死")
	}
}

// 解释器是池化复用的，一个脚本绝不能把状态留给下一个。
// 全局变量守卫是这条保证的基础，这里正反两面都测。
func TestScriptRuntimeIsolation(t *testing.T) {
	s, tenant, db := newTestServer(t)

	// 创建全局变量应被拒绝
	c := &replyCapture{}
	s.cmdEval(c, tenant, db, 0, []string{"leaked = 'dirty' return 1", "0"}, false)
	if c.errMsg == "" {
		t.Fatal("脚本创建全局变量应报错")
	}

	// 读取未定义的全局变量同样应被拒绝——若上一个脚本真留下了什么，
	// 这里会读到值而不是报错
	c2 := &replyCapture{}
	s.cmdEval(c2, tenant, db, 0, []string{"return leaked", "0"}, false)
	if c2.errMsg == "" {
		t.Fatal("读取未定义的全局变量应报错，说明上一个脚本泄漏了状态")
	}

	// local 变量当然不受影响
	c3 := &replyCapture{}
	s.cmdEval(c3, tenant, db, 0, []string{"local x = 7 return x", "0"}, false)
	if c3.errMsg != "" {
		t.Fatalf("local 变量不该报错：%s", c3.errMsg)
	}
	if v := c3.value(); v.typ != respInt || v.num != 7 {
		t.Fatalf("期望整数 7，实际 %+v", v)
	}
}

// 沙箱：能接触文件系统或宿主进程的库一个都不能留。
// 这是多租户服务，脚本拿到 io.open 就等于拿到了整台机器。
func TestScriptSandboxHidesDangerousGlobals(t *testing.T) {
	s, tenant, db := newTestServer(t)

	for _, name := range []string{
		"os", "io", "debug", "package", "require", "dofile",
		"loadfile", "load", "loadstring", "setfenv", "getfenv",
	} {
		t.Run(name, func(t *testing.T) {
			c := &replyCapture{}
			// 直接引用未定义的全局会被守卫拦下并报错，正是我们要的
			s.cmdEval(c, tenant, db, 0, []string{"return type(" + name + ")", "0"}, false)
			if c.errMsg == "" {
				t.Fatalf("%s 不应暴露给脚本，实际返回 %+v", name, c.value())
			}
		})
	}
}

// 脚本缓存按租户隔离：一个租户的 EVALSHA 不该命中另一个租户加载的脚本。
func TestScriptCacheIsolatedPerTenant(t *testing.T) {
	s, tenantA, dbA := newTestServer(t)
	tenantB := NewTenantStore("other", "pw", 64<<20, 100000, 100000)

	const body = "return 'from-A'"
	sha := scriptSHA(body)

	load := &replyCapture{}
	s.cmdScript(load, tenantA, []string{"LOAD", body})

	// A 能 EVALSHA
	cA := &replyCapture{}
	s.cmdEvalSha(cA, tenantA, dbA, 0, []string{sha, "0"}, false)
	if cA.errMsg != "" {
		t.Fatalf("加载脚本的租户应能 EVALSHA：%s", cA.errMsg)
	}

	// B 不能——否则就是跨租户的信息泄露
	cB := &replyCapture{}
	s.cmdEvalSha(cB, tenantB, tenantB.GetDB(0), 0, []string{sha, "0"}, false)
	if !strings.HasPrefix(cB.errMsg, "NOSCRIPT") {
		t.Fatalf("未加载该脚本的租户应返回 NOSCRIPT，实际 %q", cB.errMsg)
	}

	// A 的 FLUSH 只影响 A
	s.cmdScript(&replyCapture{}, tenantA, []string{"FLUSH"})
	cA2 := &replyCapture{}
	s.cmdEvalSha(cA2, tenantA, dbA, 0, []string{sha, "0"}, false)
	if !strings.HasPrefix(cA2.errMsg, "NOSCRIPT") {
		t.Fatalf("FLUSH 后应返回 NOSCRIPT，实际 %q", cA2.errMsg)
	}
}

// 脚本内的阻塞命令必须立刻返回。真阻塞会连同屏障写锁一起把租户挂死，
// 而且 timeout=0 时是永久的。
func TestBlockingCommandInScriptDoesNotBlock(t *testing.T) {
	s, tenant, db := newTestServer(t)

	done := make(chan *replyCapture, 1)
	go func() {
		c := &replyCapture{}
		s.cmdEval(c, tenant, db, 0, []string{
			"local v = redis.call('BLPOP', KEYS[1], 0) if v == false then return 'nil' end return 'got'",
			"1", "nosuchlist",
		}, false)
		done <- c
	}()

	select {
	case c := <-done:
		if c.errMsg != "" {
			t.Fatalf("脚本不该报错：%s", c.errMsg)
		}
		// 空手而归在 Lua 里必须是 false，否则 `if v == false` 这类判断全失效
		if v := c.value(); v.typ != respBulk || v.str != "nil" {
			t.Fatalf("空列表上的 BLPOP 在 Lua 里应为 false，实际 %+v", v)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("脚本内的 BLPOP 阻塞了——租户会被挂死")
	}
}
