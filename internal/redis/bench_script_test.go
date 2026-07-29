package redis

import "testing"

// 脚本执行基准。
//
// 关注的是**每次调用的固定开销**：编译、解释器取还、KEYS/ARGV 装填。
// 因此脚本本身要短——脚本一长，开销就被脚本内的命令执行摊薄，看不出差别。
//
// 运行：
//
//	go test ./internal/redis -run XXX -bench Script -benchtime 2s

func benchScript(b *testing.B, body string, keys, argv []string) {
	s, tenant, db := benchServer(b)
	conn := &benchDiscardConn{}

	args := append([]string{body, itoa(len(keys))}, keys...)
	args = append(args, argv...)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.routeCommand(conn, tenant, db, "EVAL", args)
	}
}

// 空脚本：几乎全部是固定开销，编译缓存的效果在这里最明显
func BenchmarkScriptEmpty(b *testing.B) {
	benchScript(b, "return 1", nil, nil)
}

// 带 KEYS/ARGV：多了两次表装填
func BenchmarkScriptWithArgs(b *testing.B) {
	benchScript(b, "return KEYS[1] .. ARGV[1]", []string{"k"}, []string{"v"})
}

// 典型的限流器脚本：一次 redis.call，业务里最常见的用法
func BenchmarkScriptRateLimit(b *testing.B) {
	benchScript(b, `
local n = redis.call('INCR', KEYS[1])
if n == 1 then redis.call('EXPIRE', KEYS[1], ARGV[1]) end
return n
`, []string{"rl"}, []string{"60"})
}

// 长一点的脚本：编译成本更高，缓存收益也更大
func BenchmarkScriptLonger(b *testing.B) {
	benchScript(b, `
local sum = 0
for i = 1, 10 do
  sum = sum + i
end
local t = {}
for i = 1, 5 do
  t[i] = tostring(sum + i)
end
return table.concat(t, ',')
`, nil, nil)
}
