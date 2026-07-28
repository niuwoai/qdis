package redis

import (
	"fmt"
	"math/rand"
	"strconv"
	"testing"
)

// 本文件盯的是内存计量的**对称性**。
//
// usedBytes 由十几处命令实现各自增减，一旦「新增时算的量」与「删除时退的量」
// 口径不一致，账面就会持续漂移：偏高会让租户提前撞上配额并触发无谓的淘汰，
// 偏低会让配额彻底失效。而且这种漂移是静默的，除了写测试没有别的发现途径。
//
// 判定方式很直接：做完一批操作后把数据全部删掉，usedBytes 必须精确回到 0。
// 代码里那些 `if usedBytes < 0 { usedBytes = 0 }` 的兜底会掩盖偏高的漂移，
// 所以这里同时检查中间过程是否与逐 key 估算之和一致。

// sumEstimatedKeys 按 key 逐个估算并求和，作为账面的独立参照。
func sumEstimatedKeys(tenant *TenantStore) int64 {
	tenant.mu.RLock()
	defer tenant.mu.RUnlock()

	var total int64
	for i := 0; i < NumDBs; i++ {
		db := tenant.dbs[i]
		for key := range db.entries {
			total += db.estimateKeyMemoryUnsafe(key)
		}
	}
	return total
}

// TestMemoryAccountingReturnsToZero 覆盖每种类型「建立 → 删除」后账面归零。
func TestMemoryAccountingReturnsToZero(t *testing.T) {
	cases := []struct {
		name  string
		build func(s *Server, tenant *TenantStore, db *RedisDB)
	}{
		{"string", func(s *Server, tenant *TenantStore, db *RedisDB) {
			c := &benchDiscardConn{}
			for i := 0; i < 200; i++ {
				s.routeCommand(c, tenant, db, "SET", []string{"k" + strconv.Itoa(i), uniqueValue(i)})
			}
		}},
		{"string 覆盖写", func(s *Server, tenant *TenantStore, db *RedisDB) {
			c := &benchDiscardConn{}
			for round := 0; round < 5; round++ {
				for i := 0; i < 50; i++ {
					s.routeCommand(c, tenant, db, "SET",
						[]string{"k" + strconv.Itoa(i), uniqueValue(i*round + round)})
				}
			}
		}},
		{"string 带 TTL", func(s *Server, tenant *TenantStore, db *RedisDB) {
			c := &benchDiscardConn{}
			for i := 0; i < 200; i++ {
				s.routeCommand(c, tenant, db, "SET",
					[]string{"k" + strconv.Itoa(i), uniqueValue(i), "EX", "3600"})
			}
		}},
		{"INCR", func(s *Server, tenant *TenantStore, db *RedisDB) {
			c := &benchDiscardConn{}
			for i := 0; i < 100; i++ {
				for n := 0; n < 5; n++ {
					s.routeCommand(c, tenant, db, "INCRBY", []string{"n" + strconv.Itoa(i), "1000"})
				}
			}
		}},
		{"hash", func(s *Server, tenant *TenantStore, db *RedisDB) {
			c := &benchDiscardConn{}
			for i := 0; i < 20; i++ {
				key := "h" + strconv.Itoa(i)
				for f := 0; f < 10; f++ {
					s.routeCommand(c, tenant, db, "HSET",
						[]string{key, "f" + strconv.Itoa(f), uniqueValue(f)})
				}
			}
		}},
		{"hash 逐字段删", func(s *Server, tenant *TenantStore, db *RedisDB) {
			c := &benchDiscardConn{}
			key := "h"
			for f := 0; f < 100; f++ {
				s.routeCommand(c, tenant, db, "HSET", []string{key, "f" + strconv.Itoa(f), uniqueValue(f)})
			}
			for f := 0; f < 50; f++ {
				s.routeCommand(c, tenant, db, "HDEL", []string{key, "f" + strconv.Itoa(f)})
			}
		}},
		{"list", func(s *Server, tenant *TenantStore, db *RedisDB) {
			c := &benchDiscardConn{}
			for i := 0; i < 10; i++ {
				key := "l" + strconv.Itoa(i)
				for e := 0; e < 20; e++ {
					s.routeCommand(c, tenant, db, "RPUSH", []string{key, uniqueValue(e)})
				}
			}
		}},
		{"list 两端进出", func(s *Server, tenant *TenantStore, db *RedisDB) {
			c := &benchDiscardConn{}
			for e := 0; e < 100; e++ {
				s.routeCommand(c, tenant, db, "RPUSH", []string{"q", uniqueValue(e)})
			}
			for e := 0; e < 40; e++ {
				s.routeCommand(c, tenant, db, "LPOP", []string{"q"})
			}
			for e := 0; e < 20; e++ {
				s.routeCommand(c, tenant, db, "RPOP", []string{"q"})
			}
			for e := 0; e < 30; e++ {
				s.routeCommand(c, tenant, db, "LPUSH", []string{"q", uniqueValue(e + 1000)})
			}
		}},
		{"list LTRIM/LREM", func(s *Server, tenant *TenantStore, db *RedisDB) {
			c := &benchDiscardConn{}
			for e := 0; e < 100; e++ {
				s.routeCommand(c, tenant, db, "RPUSH", []string{"q", "dup"})
			}
			s.routeCommand(c, tenant, db, "LREM", []string{"q", "30", "dup"})
			s.routeCommand(c, tenant, db, "LTRIM", []string{"q", "10", "40"})
		}},
		{"list LSET", func(s *Server, tenant *TenantStore, db *RedisDB) {
			c := &benchDiscardConn{}
			for e := 0; e < 50; e++ {
				s.routeCommand(c, tenant, db, "RPUSH", []string{"q", "short"})
			}
			for e := 0; e < 50; e++ {
				s.routeCommand(c, tenant, db, "LSET", []string{"q", strconv.Itoa(e), uniqueValue(e)})
			}
		}},
		{"list LMOVE", func(s *Server, tenant *TenantStore, db *RedisDB) {
			c := &benchDiscardConn{}
			for e := 0; e < 50; e++ {
				s.routeCommand(c, tenant, db, "RPUSH", []string{"src", uniqueValue(e)})
			}
			for e := 0; e < 30; e++ {
				s.routeCommand(c, tenant, db, "LMOVE", []string{"src", "dst", "LEFT", "RIGHT"})
			}
		}},
		{"set", func(s *Server, tenant *TenantStore, db *RedisDB) {
			c := &benchDiscardConn{}
			for i := 0; i < 20; i++ {
				key := "s" + strconv.Itoa(i)
				for mem := 0; mem < 10; mem++ {
					s.routeCommand(c, tenant, db, "SADD", []string{key, uniqueValue(mem)})
				}
			}
		}},
		{"set 部分删除", func(s *Server, tenant *TenantStore, db *RedisDB) {
			c := &benchDiscardConn{}
			for mem := 0; mem < 100; mem++ {
				s.routeCommand(c, tenant, db, "SADD", []string{"s", uniqueValue(mem)})
			}
			for mem := 0; mem < 60; mem++ {
				s.routeCommand(c, tenant, db, "SREM", []string{"s", uniqueValue(mem)})
			}
		}},
		{"zset", func(s *Server, tenant *TenantStore, db *RedisDB) {
			c := &benchDiscardConn{}
			for i := 0; i < 20; i++ {
				key := "z" + strconv.Itoa(i)
				for mem := 0; mem < 10; mem++ {
					s.routeCommand(c, tenant, db, "ZADD",
						[]string{key, strconv.Itoa(mem), uniqueValue(mem)})
				}
			}
		}},
		{"zset 改分值与删除", func(s *Server, tenant *TenantStore, db *RedisDB) {
			c := &benchDiscardConn{}
			for mem := 0; mem < 100; mem++ {
				s.routeCommand(c, tenant, db, "ZADD", []string{"z", "1", uniqueValue(mem)})
			}
			// 覆盖已有成员的分值不应改变账面
			for mem := 0; mem < 100; mem++ {
				s.routeCommand(c, tenant, db, "ZADD", []string{"z", "999", uniqueValue(mem)})
			}
			for mem := 0; mem < 40; mem++ {
				s.routeCommand(c, tenant, db, "ZREM", []string{"z", uniqueValue(mem)})
			}
			for mem := 40; mem < 60; mem++ {
				s.routeCommand(c, tenant, db, "ZINCRBY", []string{"z", "5", uniqueValue(mem)})
			}
		}},
		{"stream", func(s *Server, tenant *TenantStore, db *RedisDB) {
			c := &benchDiscardConn{}
			for i := 0; i < 10; i++ {
				key := "x" + strconv.Itoa(i)
				for e := 0; e < 20; e++ {
					s.routeCommand(c, tenant, db, "XADD", []string{key, "*", "f", uniqueValue(e)})
				}
			}
		}},
		{"多逻辑库混用", func(s *Server, tenant *TenantStore, db *RedisDB) {
			c := &benchDiscardConn{}
			for idx := 0; idx < 4; idx++ {
				d := tenant.GetDB(idx)
				for i := 0; i < 30; i++ {
					s.routeCommand(c, tenant, d, "SET", []string{"k" + strconv.Itoa(i), uniqueValue(i)})
					s.routeCommand(c, tenant, d, "RPUSH", []string{"l" + strconv.Itoa(i), uniqueValue(i)})
				}
			}
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := NewTenantManager()
			defer m.Close()
			if err := m.CreateTenant("t", "p", 1<<40, 1<<30, 1<<30); err != nil {
				t.Fatal(err)
			}
			tenant, _ := m.GetTenant("t")
			srv := NewServer(":0", m)

			tc.build(srv, tenant, tenant.GetDB(0))

			// 中间态：账面必须与逐 key 估算之和一致，
			// 否则说明增量计算与整体估算用了两套口径
			if got, want := tenant.GetUsedBytes(), sumEstimatedKeys(tenant); got != want {
				t.Errorf("账面 %d 与逐 key 估算之和 %d 不一致，差 %d 字节："+
					"增量计算与整体估算口径不同", got, want, got-want)
			}

			// 全部删除后必须精确归零
			deleteEverything(t, srv, tenant)
			if got := tenant.GetUsedBytes(); got != 0 {
				t.Errorf("全部删除后账面应为 0，实际 %d 字节——新增与删除的计量不对称", got)
			}
		})
	}
}

// deleteEverything 删掉租户所有逻辑库里的全部 key。
func deleteEverything(t *testing.T, srv *Server, tenant *TenantStore) {
	t.Helper()
	c := &benchDiscardConn{}
	for i := 0; i < NumDBs; i++ {
		db := tenant.GetDB(i)
		tenant.mu.RLock()
		keys := make([]string, 0, len(db.entries))
		for key := range db.entries {
			keys = append(keys, key)
		}
		tenant.mu.RUnlock()
		for _, key := range keys {
			srv.routeCommand(c, tenant, db, "DEL", []string{key})
		}
	}
}

// TestMemoryAccountingRandomOpsReturnToZero 用随机操作序列撞计量的不对称。
//
// 固定种子保证可复现；失败时打印种子与步数便于定位。
func TestMemoryAccountingRandomOpsReturnToZero(t *testing.T) {
	m := NewTenantManager()
	defer m.Close()
	if err := m.CreateTenant("t", "p", 1<<40, 1<<30, 1<<30); err != nil {
		t.Fatal(err)
	}
	tenant, _ := m.GetTenant("t")
	srv := NewServer(":0", m)
	db := tenant.GetDB(0)
	c := &benchDiscardConn{}

	rng := rand.New(rand.NewSource(20260728))
	const steps = 4000

	for step := 0; step < steps; step++ {
		key := fmt.Sprintf("k%d", rng.Intn(40))
		val := uniqueValue(rng.Intn(1000))

		switch rng.Intn(14) {
		case 0:
			srv.routeCommand(c, tenant, db, "SET", []string{key, val})
		case 1:
			srv.routeCommand(c, tenant, db, "SET", []string{key, val, "EX", "3600"})
		case 2:
			srv.routeCommand(c, tenant, db, "DEL", []string{key})
		case 3:
			srv.routeCommand(c, tenant, db, "RPUSH", []string{"L" + key, val})
		case 4:
			srv.routeCommand(c, tenant, db, "LPOP", []string{"L" + key})
		case 5:
			srv.routeCommand(c, tenant, db, "RPOP", []string{"L" + key})
		case 6:
			srv.routeCommand(c, tenant, db, "HSET", []string{"H" + key, val[:8], val})
		case 7:
			srv.routeCommand(c, tenant, db, "HDEL", []string{"H" + key, val[:8]})
		case 8:
			srv.routeCommand(c, tenant, db, "SADD", []string{"S" + key, val})
		case 9:
			srv.routeCommand(c, tenant, db, "SREM", []string{"S" + key, val})
		case 10:
			srv.routeCommand(c, tenant, db, "ZADD", []string{"Z" + key, "1", val})
		case 11:
			srv.routeCommand(c, tenant, db, "ZREM", []string{"Z" + key, val})
		case 12:
			srv.routeCommand(c, tenant, db, "INCRBY", []string{"N" + key, "7"})
		case 13:
			srv.routeCommand(c, tenant, db, "XADD", []string{"X" + key, "*", "f", val})
		}

		// 每 200 步核对一次，能把问题定位到较小的区间内
		if step%200 == 0 {
			if got, want := tenant.GetUsedBytes(), sumEstimatedKeys(tenant); got != want {
				t.Fatalf("第 %d 步账面 %d 与估算 %d 不一致，差 %d 字节", step, got, want, got-want)
			}
		}
	}

	deleteEverything(t, srv, tenant)
	if got := tenant.GetUsedBytes(); got != 0 {
		t.Fatalf("%d 步随机操作后全部删除，账面应为 0，实际 %d 字节", steps, got)
	}
}
