package redis

import (
	"strconv"
	"testing"

	"github.com/tidwall/redcon"
)

// 这组基准走完整的 dispatch 路径——命令名解析、连接上下文、限流、事务屏障、
// 路由，与线上真实执行的服务端代码一致。已有的 Concurrent* 基准只测
// routeCommand，会漏掉分发层的开销，而 pprof 显示那正是热点所在。
//
// 用途：
//  1. -cpuprofile 采样定位热点（时间分布比例不受机器负载影响）
//  2. 优化前后的 ns/op 与 allocs/op 对比（需在相近负载下取多轮）

// benchDispatchConn 复用 replayConn（丢弃响应），只补上 dispatch 需要的上下文。
func newDispatchBench(b *testing.B) (*Server, []redcon.Command, []redcon.Command) {
	b.Helper()
	m := NewTenantManager()
	if err := m.CreateTenant("bd", "p", 1<<40, 1<<30, 1<<30); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(m.Close)
	s := NewServer(":0", m)

	// 预生成命令帧，基准循环里不再做任何构造工作
	setCmds := make([]redcon.Command, 512)
	getCmds := make([]redcon.Command, 512)
	for i := range setCmds {
		k := "key:" + strconv.Itoa(i)
		setCmds[i] = makeCommand("SET", k, "value-payload-64-bytes-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")
		getCmds[i] = makeCommand("GET", k)
	}
	return s, setCmds, getCmds
}

func newDispatchConn() *replayConn {
	c := &replayConn{}
	c.ctx = &connCtx{
		instanceID:    "bd",
		authenticated: true,
		remoteAddr:    "127.0.0.1:0",
		id:            int(connSeq.Add(1)),
	}
	return c
}

func BenchmarkDispatchSET(b *testing.B) {
	s, setCmds, _ := newDispatchBench(b)
	conn := newDispatchConn()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.dispatch(conn, setCmds[i&511])
	}
}

// BenchmarkDispatchSETSameKey 对齐 redis-benchmark 未指定 -r 时的 SET：
// 每条连接持续覆盖同一个 key。它能暴露 dispatch 是否在每次覆盖时仍复制 key。
func BenchmarkDispatchSETSameKey(b *testing.B) {
	s, setCmds, _ := newDispatchBench(b)
	conn := newDispatchConn()
	cmd := setCmds[0]
	s.dispatch(conn, cmd)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.dispatch(conn, cmd)
	}
}

func BenchmarkDispatchGET(b *testing.B) {
	s, setCmds, getCmds := newDispatchBench(b)
	conn := newDispatchConn()
	for i := range setCmds {
		s.dispatch(conn, setCmds[i])
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.dispatch(conn, getCmds[i&511])
	}
}

// 并发版：模拟多连接同时打到同一个租户
func BenchmarkDispatchGETParallel(b *testing.B) {
	s, setCmds, getCmds := newDispatchBench(b)
	seed := newDispatchConn()
	for i := range setCmds {
		s.dispatch(seed, setCmds[i])
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		conn := newDispatchConn()
		i := 0
		for pb.Next() {
			s.dispatch(conn, getCmds[i&511])
			i++
		}
	})
}

func BenchmarkDispatchSETParallel(b *testing.B) {
	s, setCmds, _ := newDispatchBench(b)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		conn := newDispatchConn()
		i := 0
		for pb.Next() {
			s.dispatch(conn, setCmds[i&511])
			i++
		}
	})
}
