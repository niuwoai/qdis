#!/usr/bin/env ruby
# frozen_string_literal: true

require_relative 'common'

# 每类数据写入的 key 数量、读写轮数
KEY_COUNT = 30
READ_ROUNDS = 15

# 持久化测试
class PersistenceTest
  def initialize(api)
    @api = api
    @passed = 0
    @failed = 0
  end

  def run
    log_info("=" * 60)
    log_info("持久化功能测试（多数据、多读写、TTL 混合）")
    log_info("=" * 60)

    tenants = [
      { id: 'qlite_u_persist1', password: 'p1', memory: 100_000_000, qps: 5000, tps: 2000 },
      { id: 'qlite_u_persist2', password: 'p2', memory: 50_000_000, qps: 3000, tps: 1000 },
      { id: 'qlite_u_persist3', password: 'p3', memory: 200_000_000, qps: 8000, tps: 4000 }
    ]

    log_info("\n步骤 1: 创建租户并写入大量数据（每类 #{KEY_COUNT} 个 key）")
    tenants.each { |t| create_tenant_and_write_data(t) }

    log_info("\n步骤 2: 多轮读取验证（#{READ_ROUNDS} 轮）")
    tenants.each { |t| multi_round_read(t) }

    log_info("\n步骤 3: 等待服务稳定")
    sleep 2

    log_info("\n步骤 4: 停止服务（触发 dump）")
    # 外部停止

    log_info("\n步骤 5: 重新启动服务")
    # 外部启动

    log_info("\n步骤 6: 验证所有租户已加载")
    tenants.each { |t| verify_tenant_loaded(t) }

    log_info("\n步骤 7: 验证数据完整性（多轮读取）")
    tenants.each { |t| verify_data_integrity(t) }

    log_info("=" * 60)
    log_info("测试完成")
    log_info("通过: #{@passed}, 失败: #{@failed}")
    log_info("=" * 60)

    @failed == 0
  end

  private

  def redis_available?
    @redis_loaded ||= begin
      require 'redis'
      true
    rescue LoadError
      false
    end
  end

  def assert(condition, message)
    if condition
      log_success(message)
      @passed += 1
      true
    else
      log_error(message)
      @failed += 1
      false
    end
  end

  def create_tenant_and_write_data(tenant)
    body = {
      instance_id: tenant[:id],
      password: tenant[:password],
      memory_limit_bytes: tenant[:memory],
      qps_limit: tenant[:qps],
      tps_limit: tenant[:tps] || 500
    }
    r = @api.request('POST', '/api/v1/tenants', body: body)
    assert(r[:code] == 200 || r[:code] == 201, "创建租户 #{tenant[:id]}")

    begin
      require 'redis'
      redis = Redis.new(host: REDIS_ADDR, port: REDIS_PORT, username: tenant[:id], password: tenant[:password])

      # 大量 String
      KEY_COUNT.times do |i|
        redis.set("str_#{i}", "string_value_#{i}_#{tenant[:id]}")
      end
      redis.expire('str_0', 3600)
      redis.expire('str_1', 7200)

      # 大量 Hash
      KEY_COUNT.times do |i|
        redis.hset("hash_#{i}", 'f1', "v1_#{i}")
        redis.hset("hash_#{i}", 'f2', "v2_#{i}")
        redis.hset("hash_#{i}", 'f3', "v3_#{i}")
      end
      redis.expire('hash_0', 3600)

      # 大量 List
      KEY_COUNT.times do |i|
        redis.lpush("list_#{i}", "a#{i}")
        redis.lpush("list_#{i}", "b#{i}")
        redis.rpush("list_#{i}", "c#{i}")
      end
      redis.expire('list_0', 3600)

      # 大量 Set
      KEY_COUNT.times do |i|
        redis.sadd("set_#{i}", "m1_#{i}")
        redis.sadd("set_#{i}", "m2_#{i}")
        redis.sadd("set_#{i}", "m3_#{i}")
      end
      redis.expire('set_0', 3600)

      # 大量 ZSet
      KEY_COUNT.times do |i|
        redis.zadd("zset_#{i}", 1.0, "x#{i}")
        redis.zadd("zset_#{i}", 2.0, "y#{i}")
        redis.zadd("zset_#{i}", 3.0, "z#{i}")
      end
      redis.expire('zset_0', 3600)

      # Stream
      KEY_COUNT.times do |i|
        redis.xadd("stream_#{i}", { 'data' => "stream_val_#{i}_#{tenant[:id]}" })
      end

      # 逻辑数据库：在 db1 写入额外数据（用于验证多 db 持久化）
      redis.select(1)
      redis.set('db1_persist_key', "db1_value_#{tenant[:id]}")
      redis.hset('db1_hash', 'f1', 'v1')
      redis.select(0) # 恢复默认 db

      redis.close
      log_success("租户 #{tenant[:id]} 数据写入完成 (#{KEY_COUNT} keys x 5 类型)")
    rescue LoadError
      log_error("redis gem 未安装")
    rescue => e
      log_error("写入失败: #{e.message}")
    end
  end

  def multi_round_read(tenant)
    return unless redis_available?

    begin
      redis = Redis.new(host: REDIS_ADDR, port: REDIS_PORT, username: tenant[:id], password: tenant[:password])

      READ_ROUNDS.times do |round|
        KEY_COUNT.times do |i|
          redis.get("str_#{i}")
          redis.hget("hash_#{i}", 'f1')
          redis.llen("list_#{i}")
          redis.smembers("set_#{i}")
          redis.zrange("zset_#{i}", 0, -1)
        end
      end

      redis.close
      log_success("租户 #{tenant[:id]} 多轮读取完成 (#{READ_ROUNDS} 轮 x #{KEY_COUNT} keys)")
    rescue => e
      log_error("多轮读取失败: #{e.message}")
    end
  end

  def verify_tenant_loaded(tenant)
    r = @api.request('GET', "/api/v1/tenants/#{tenant[:id]}")
    assert(r[:code] == 200, "租户 #{tenant[:id]} 已加载")
    return unless r[:body]

    assert(r[:body]['instance_id'] == tenant[:id], "租户 ID 正确")
    assert(r[:body]['memory_limit_bytes'] == tenant[:memory], "内存限制正确")
    assert(r[:body]['qps_limit'] == tenant[:qps], "QPS 限制正确")
    assert(r[:body]['tps_limit'] == (tenant[:tps] || 500), "TPS 限制正确")
  end

  def verify_data_integrity(tenant)
    return unless redis_available?

    begin
      redis = Redis.new(host: REDIS_ADDR, port: REDIS_PORT, username: tenant[:id], password: tenant[:password])

      str_ok = (0...KEY_COUNT).all? { |i| redis.get("str_#{i}") == "string_value_#{i}_#{tenant[:id]}" }
      assert(str_ok, "租户 #{tenant[:id]} 全部 #{KEY_COUNT} 个 string 正确")

      hash_ok = (0...KEY_COUNT).all? { |i| redis.hget("hash_#{i}", 'f1') == "v1_#{i}" && redis.hget("hash_#{i}", 'f2') == "v2_#{i}" }
      assert(hash_ok, "租户 #{tenant[:id]} 全部 #{KEY_COUNT} 个 hash 正确")

      list_ok = (0...KEY_COUNT).all? { |i| redis.llen("list_#{i}") == 3 }
      assert(list_ok, "租户 #{tenant[:id]} 全部 #{KEY_COUNT} 个 list 正确")

      set_ok = (0...KEY_COUNT).all? { |i| redis.smembers("set_#{i}").size == 3 }
      assert(set_ok, "租户 #{tenant[:id]} 全部 #{KEY_COUNT} 个 set 正确")

      zset_ok = (0...KEY_COUNT).all? { |i| redis.zcard("zset_#{i}") == 3 }
      assert(zset_ok, "租户 #{tenant[:id]} 全部 #{KEY_COUNT} 个 zset 正确")

      stream_ok = (0...KEY_COUNT).all? { |i| redis.xlen("stream_#{i}") == 1 }
      assert(stream_ok, "租户 #{tenant[:id]} 全部 #{KEY_COUNT} 个 stream 正确")

      ttl = redis.ttl('str_0')
      assert(ttl > 0 && ttl <= 3600, "租户 #{tenant[:id]} TTL 正确 (#{ttl})")

      # 验证 db1 持久化数据
      redis.select(1)
      db1_val = redis.get('db1_persist_key')
      assert(db1_val == "db1_value_#{tenant[:id]}", "租户 #{tenant[:id]} db1 string 持久化正确")
      assert(redis.hget('db1_hash', 'f1') == 'v1', "租户 #{tenant[:id]} db1 hash 持久化正确")
      redis.select(0)

      redis.close
      log_success("租户 #{tenant[:id]} 数据完整性验证通过")
    rescue LoadError
      log_error("redis gem 未安装")
    rescue => e
      log_error("验证失败: #{e.message}")
      @failed += 1
    end
  end
end

# 主程序
def main
  FileUtils.rm_f(DUMP_PATH)
  service = ServiceManager.new(BINARY_PATH)
  api = API.new(API_ADDR, API_PORT, API_TOKEN)

  begin
    unless service.start
      log_error("无法启动服务")
      exit 1
    end

    test = PersistenceTest.new(api)
    success = test.run

    if success
      log_info("\n停止服务以测试重启...")
      service.stop
      sleep 2

      log_info("\n重新启动服务...")
      service2 = ServiceManager.new(BINARY_PATH)
      unless service2.start
        log_error("无法重新启动服务")
        exit 1
      end

      sleep 2

      log_info("\n验证重启后的数据...")
      api2 = API.new(API_ADDR, API_PORT, API_TOKEN)
      test2 = PersistenceTest.new(api2)

      tenants = [
        { id: 'qlite_u_persist1', password: 'p1', memory: 100_000_000, qps: 5000, tps: 2000 },
        { id: 'qlite_u_persist2', password: 'p2', memory: 50_000_000, qps: 3000, tps: 1000 },
        { id: 'qlite_u_persist3', password: 'p3', memory: 200_000_000, qps: 8000, tps: 4000 }
      ]

      tenants.each do |t|
        test2.send(:verify_tenant_loaded, t)
        test2.send(:verify_data_integrity, t)
      end

      # 重启后验证 dump 文件已在停止时创建
      dump_ok = File.exist?(DUMP_PATH)
      if dump_ok
        log_success("dump.rdb 文件存在")
      else
        log_error("dump.rdb 文件不存在")
        test2.instance_variable_set(:@failed, test2.instance_variable_get(:@failed) + 1)
      end

      final_success = test2.instance_variable_get(:@failed) == 0
      service2.stop
      exit(final_success ? 0 : 1)
    else
      exit 1
    end
  ensure
    service.stop
  end
end

main if __FILE__ == $PROGRAM_NAME
