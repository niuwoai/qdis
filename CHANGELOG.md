# Changelog

All notable changes to this project will be documented in this file.

## [1.0.0-rc1] - 2025-02-13

### Added
- 多租户 Redis 服务实现
- 基于 redcon 的 RESP 协议支持
- AUTH 认证与租户路由
- REST 控制 API（创建、删除、查询租户、统计、健康检查）
- PATCH /api/v1/tenants/:id 接口：支持更新内存限制、QPS 限制、密码
- 内存限制与 QPS 限制
- RDB 风格持久化（JSON 格式）
- Ruby 测试脚本（test/run_tests.rb）
- 支持的命令：
  - 连接：PING, AUTH, QUIT
  - 字符串：GET, SET, DEL, INCR, INCRBY, DECR, DECRBY, MGET, MSET
  - 键：EXISTS, EXPIRE, TTL, PTTL, KEYS, SCAN, TYPE
  - 哈希：HGET, HSET, HGETALL, HDEL, HINCRBY
  - 列表：LPUSH, RPUSH, LPOP, RPOP, LRANGE, LLEN
  - 集合：SADD, SREM, SMEMBERS, SISMEMBER
  - 有序集合：ZADD, ZRANGE, ZREM, ZCARD
  - 服务器：INFO, DBSIZE
