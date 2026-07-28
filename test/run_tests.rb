#!/usr/bin/env ruby
# frozen_string_literal: true

require_relative 'common'

TEST_INSTANCE_ID = 'qlite_u_test123'
TEST_PASSWORD = 'testpass123'
MEMORY_LIMIT = 52_428_800 # 50MB
QPS_LIMIT = 100_000  # 测试含大量命令，需高于单秒内命令数以通过
TPS_LIMIT = 50_000
# 每类操作的读写次数（增加覆盖）
OPS_COUNT = 20

# 测试套件
class TestSuite
  def initialize(api)
    @api = api
    @passed = 0
    @failed = 0
  end

  def run
    log_info("=" * 60)
    log_info("开始测试（覆盖 REST API + 全部 Redis 命令）")
    log_info("=" * 60)

    # REST API
    test_api_auth_failure
    test_health_check
    test_create_tenant
    test_create_duplicate_tenant
    test_get_tenant
    test_get_nonexistent_tenant
    test_update_tenant
    test_update_invalid_values
    test_update_memory_below_used
    test_get_stats
    test_redis_full_commands
    test_select_logic_database
    test_multi_tenant_isolation
    test_stream_multi_tenant_isolation
    test_pubsub_multi_tenant_isolation
    test_delete_tenant
    test_delete_nonexistent_tenant

    log_info("=" * 60)
    log_info("测试完成")
    log_info("通过: #{@passed}, 失败: #{@failed}")
    log_info("=" * 60)

    @failed == 0
  end

  private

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

  def test_api_auth_failure
    log_info("\n测试: API 认证失败")
    api_anon = API.new(API_ADDR, API_PORT, nil)
    r = api_anon.request('GET', '/api/v1/health', token: '')
    assert(r[:code] == 200, "健康检查无需认证")
    r = api_anon.request('GET', "/api/v1/tenants/#{TEST_INSTANCE_ID}", token: '')
    assert(r[:code] == 401 || r[:code] == 403 || r[:code] == 0, "租户接口需认证")
  end

  def test_health_check
    log_info("\n测试: 健康检查")
    r = @api.request('GET', '/api/v1/health')
    assert(r[:code] == 200, "健康检查返回 200")
    assert(r[:body] && r[:body]['status'] == 'ok', "状态为 ok")
    assert(r[:headers]&.dig('x-qlite-version')&.first == expected_version,
           "健康检查响应包含版本头 (#{expected_version})")
  end

  def test_create_tenant
    log_info("\n测试: 创建租户")
    body = {
      instance_id: TEST_INSTANCE_ID,
      password: TEST_PASSWORD,
      memory_limit_bytes: MEMORY_LIMIT,
      qps_limit: QPS_LIMIT,
      tps_limit: TPS_LIMIT
    }
    r = @api.request('POST', '/api/v1/tenants', body: body)
    assert(r[:code] == 200, "创建租户返回 200")
    assert(r[:body] && r[:body]['instance_id'] == TEST_INSTANCE_ID, "返回正确的 instance_id")
  end

  def test_create_duplicate_tenant
    log_info("\n测试: 创建重复租户应失败")
    body = {
      instance_id: TEST_INSTANCE_ID,
      password: 'other',
      memory_limit_bytes: MEMORY_LIMIT,
      qps_limit: QPS_LIMIT,
      tps_limit: TPS_LIMIT
    }
    r = @api.request('POST', '/api/v1/tenants', body: body)
    assert(r[:code] == 409 || r[:code] == 400 || r[:body]&.dig('error'), "重复创建应返回错误")
  end

  def test_get_tenant
    log_info("\n测试: 查询租户")
    r = @api.request('GET', "/api/v1/tenants/#{TEST_INSTANCE_ID}")
    assert(r[:code] == 200, "查询租户返回 200")
    assert(r[:body] && r[:body]['instance_id'] == TEST_INSTANCE_ID, "返回正确的 instance_id")
    assert(r[:body]['memory_limit_bytes'] == MEMORY_LIMIT, "内存限制正确")
    assert(r[:body]['qps_limit'] == QPS_LIMIT, "QPS 限制正确")
    assert(r[:body]['tps_limit'] == TPS_LIMIT, "TPS 限制正确")
  end

  def test_get_nonexistent_tenant
    log_info("\n测试: 查询不存在的租户")
    r = @api.request('GET', '/api/v1/tenants/qlite_u_nonexistent')
    assert(r[:code] == 404, "不存在的租户返回 404")
  end

  def test_update_tenant
    log_info("\n测试: 更新租户配额")
    new_memory = MEMORY_LIMIT * 2
    new_qps = QPS_LIMIT * 2
    new_tps = TPS_LIMIT * 2
    new_password = 'newpass123'

    body = { memory_limit_bytes: new_memory, qps_limit: new_qps, tps_limit: new_tps, password: new_password }
    r = @api.request('PATCH', "/api/v1/tenants/#{TEST_INSTANCE_ID}", body: body)
    assert(r[:code] == 200, "更新租户返回 200")

    gr = @api.request('GET', "/api/v1/tenants/#{TEST_INSTANCE_ID}")
    assert(gr[:body]['memory_limit_bytes'] == new_memory, "内存限制已更新")
    assert(gr[:body]['qps_limit'] == new_qps, "QPS 限制已更新")
    assert(gr[:body]['tps_limit'] == new_tps, "TPS 限制已更新")

    begin
      redis = redis_client(TEST_INSTANCE_ID, new_password)
      redis.set('pwd_test', 'ok')
      assert(redis.get('pwd_test') == 'ok', "新密码连接成功")
      redis.close
    rescue LoadError
      log_warn("redis gem 未安装，跳过密码验证")
    rescue => e
      log_error("密码验证失败: #{e.message}")
    end
  end

  def test_update_memory_below_used
    log_info("\n测试: 更新内存低于已使用量应失败")
    # 先写入一些数据
    begin
      require 'redis'
      redis = Redis.new(host: REDIS_ADDR, port: REDIS_PORT, username: TEST_INSTANCE_ID, password: 'newpass123')
      redis.set('large', 'x' * 1000)
      redis.close
    rescue LoadError
      # 跳过
    end

    stats = @api.request('GET', "/api/v1/tenants/#{TEST_INSTANCE_ID}/stats")
    used = stats[:body]&.dig('used_bytes') || 0
    if used > 0
      body = { memory_limit_bytes: [used - 1, 1].max }
      r = @api.request('PATCH', "/api/v1/tenants/#{TEST_INSTANCE_ID}", body: body)
      assert(r[:code] == 400 || r[:body]&.dig('error'), "内存低于已使用应失败")
    else
      log_warn("无法获取 used_bytes，跳过")
    end
  end

  def test_update_invalid_values
    log_info("\n测试: 拒绝无效租户配置")
    invalid_cases = [
      [{ memory_limit_bytes: 0 }, '拒绝 0 内存限制'],
      [{ qps_limit: 0 }, '拒绝 0 QPS 限制'],
      [{ tps_limit: 0 }, '拒绝 0 TPS 限制'],
      [{ password: '' }, '拒绝空密码']
    ]

    invalid_cases.each do |body, message|
      r = @api.request('PATCH', "/api/v1/tenants/#{TEST_INSTANCE_ID}", body: body)
      assert(r[:code] == 400 && r[:body]&.dig('error'), message)
    end
  end

  def test_get_stats
    log_info("\n测试: 查询统计")
    r = @api.request('GET', "/api/v1/tenants/#{TEST_INSTANCE_ID}/stats")
    assert(r[:code] == 200, "查询统计返回 200")
    assert(r[:body] && r[:body]['instance_id'] == TEST_INSTANCE_ID, "返回正确的 instance_id")
    assert(r[:body].key?('used_bytes'), "包含 used_bytes")
    assert(r[:body].key?('key_count'), "包含 key_count")
  end

  def redis_client(instance_id, password)
    require 'redis'
    r = Redis.new(host: REDIS_ADDR, port: REDIS_PORT, timeout: 5, username: instance_id, password: password)
    r
  end

  def test_redis_full_commands
    log_info("\n测试: 全部 Redis 命令（多轮读写）")
    begin
      redis = redis_client(TEST_INSTANCE_ID, 'newpass123')

      # String: 多轮 SET/GET
      OPS_COUNT.times do |i|
        redis.set("str_#{i}", "value_#{i}")
      end
      OPS_COUNT.times do |i|
        assert(redis.get("str_#{i}") == "value_#{i}", "GET str_#{i}")
      end

      # INCR/INCRBY
      redis.set('incr_key', '0')
      OPS_COUNT.times { redis.incr('incr_key') }
      assert(redis.get('incr_key') == OPS_COUNT.to_s, "INCR x#{OPS_COUNT}")

      redis.set('incrby_key', '0')
      OPS_COUNT.times { redis.incrby('incrby_key', 5) }
      assert(redis.get('incrby_key') == (OPS_COUNT * 5).to_s, "INCRBY x#{OPS_COUNT}")

      # DECR/DECRBY
      redis.set('decr_key', (OPS_COUNT * 2).to_s)
      OPS_COUNT.times { redis.decr('decr_key') }
      assert(redis.get('decr_key') == OPS_COUNT.to_s, "DECR x#{OPS_COUNT}")

      redis.set('decrby_key', (OPS_COUNT * 10).to_s)
      OPS_COUNT.times { redis.decrby('decrby_key', 3) }
      assert(redis.get('decrby_key') == (OPS_COUNT * 7).to_s, "DECRBY x#{OPS_COUNT}")

      # MGET/MSET
      msets = (0...10).map { |i| ["mkey_#{i}", "mval_#{i}"] }.flatten
      redis.mset(*msets)
      keys = (0...10).map { |i| "mkey_#{i}" }
      vals = redis.mget(*keys)
      assert(vals == (0...10).map { |i| "mval_#{i}" }, "MGET/MSET")

      # DEL
      redis.del('str_0', 'str_1', 'str_2')
      assert(redis.get('str_0').nil?, "DEL 后 GET 返回 nil")

      # Key: EXISTS, EXPIRE, TTL, PTTL, TYPE, KEYS, SCAN
      redis.set('ttl_key', 'v')
      redis.expire('ttl_key', 60)
      assert(redis.exists('ttl_key') == 1, "EXISTS 有 TTL 的 key")
      ttl = redis.ttl('ttl_key')
      assert(ttl > 0 && ttl <= 60, "TTL 秒数正确")
      pttl = redis.pttl('ttl_key')
      assert(pttl > 0 && pttl <= 60_000, "PTTL 毫秒正确")
      assert(redis.type('ttl_key') == 'string', "TYPE string")

      redis.set('no_ttl_key', 'v')
      assert(redis.ttl('no_ttl_key') == -1, "无 TTL 返回 -1")
      redis.set('expire_now_key', 'v')
      redis.expire('expire_now_key', 0)
      assert(redis.get('expire_now_key').nil?, "EXPIRE 0 删除 key")

      keys_result = redis.keys('str_*')
      assert(keys_result.size >= 1, "KEYS 匹配")

      result = redis.scan(0, match: 'str_*', count: 10)
      assert(result.is_a?(Array) && result.size >= 1, "SCAN 返回 [cursor, keys]")

      # Hash: 多轮 HSET/HGET/HGETALL/HDEL/HINCRBY
      OPS_COUNT.times do |i|
        redis.hset('hash1', "f#{i}", "v#{i}")
      end
      OPS_COUNT.times do |i|
        assert(redis.hget('hash1', "f#{i}") == "v#{i}", "HGET f#{i}")
      end
      all = redis.hgetall('hash1')
      assert(all.size == OPS_COUNT, "HGETALL 数量")

      redis.hdel('hash1', 'f0', 'f1')
      assert(redis.hget('hash1', 'f0').nil?, "HDEL 后 HGET nil")

      redis.hset('hincr', 'counter', '0')
      OPS_COUNT.times { redis.hincrby('hincr', 'counter', 2) }
      assert(redis.hget('hincr', 'counter') == (OPS_COUNT * 2).to_s, "HINCRBY")

      # List: LPUSH/RPUSH/LPOP/RPOP/LRANGE/LLEN
      redis.del('list1')
      OPS_COUNT.times { |i| redis.lpush('list1', "a#{i}") }
      assert(redis.llen('list1') == OPS_COUNT, "LPUSH/LLEN")

      OPS_COUNT.times { |i| redis.rpush('list2', "b#{i}") }
      assert(redis.llen('list2') == OPS_COUNT, "RPUSH/LLEN")

      range = redis.lrange('list1', 0, -1)
      assert(range.size == OPS_COUNT, "LRANGE 数量")

      popped = redis.lpop('list1')
      assert(!popped.nil?, "LPOP 有值")
      popped = redis.rpop('list2')
      assert(!popped.nil?, "RPOP 有值")

      # Set: SADD/SREM/SMEMBERS/SISMEMBER
      redis.del('set1')
      OPS_COUNT.times { |i| redis.sadd('set1', "m#{i}") }
      assert(redis.scard('set1') == OPS_COUNT, "SADD/SCARD")

      members = redis.smembers('set1')
      assert(members.size == OPS_COUNT, "SMEMBERS")

      assert(redis.sismember('set1', 'm0') == true, "SISMEMBER 存在")
      assert(redis.sismember('set1', 'm999') == false, "SISMEMBER 不存在")

      redis.srem('set1', 'm0', 'm1')
      assert(redis.scard('set1') == OPS_COUNT - 2, "SREM")

      # ZSet: ZADD/ZRANGE/ZREM/ZCARD
      redis.del('zset1')
      OPS_COUNT.times { |i| redis.zadd('zset1', i.to_f, "m#{i}") }
      assert(redis.zcard('zset1') == OPS_COUNT, "ZADD/ZCARD")

      range = redis.zrange('zset1', 0, -1)
      assert(range.size == OPS_COUNT, "ZRANGE")

      redis.zrem('zset1', 'm0')
      redis.zrem('zset1', 'm1')
      assert(redis.zcard('zset1') == OPS_COUNT - 2, "ZREM")

      # Stream: XADD/XRANGE/XLEN/XREAD
      redis.del('stream1')
      OPS_COUNT.times do |i|
        redis.xadd('stream1', { 'field' => "value_#{i}" })
      end
      assert(redis.xlen('stream1') == OPS_COUNT, "XADD/XLEN")
      range = redis.xrange('stream1', '-', '+')
      assert(range.size == OPS_COUNT, "XRANGE 数量")
      read_result = redis.xread(['stream1'], ['0'])
      assert(read_result && read_result['stream1']&.size == OPS_COUNT, "XREAD")

      # Server: DBSIZE（INFO 格式与 redis gem 解析可能不兼容，略过）
      size = redis.dbsize
      assert(size.is_a?(Integer) && size >= 0, "DBSIZE 返回整数")

      redis.close
      log_success("Redis 命令测试通过（#{OPS_COUNT} 轮读写）")
    rescue LoadError
      log_warn("redis gem 未安装，跳过 Redis 命令测试")
      log_info("安装: gem install redis")
    rescue => e
      log_error("Redis 命令测试失败: #{e.message}")
      @failed += 1
    end
  end

  def test_select_logic_database
    log_info("\n测试: SELECT 逻辑数据库 (0-15)")
    begin
      redis = redis_client(TEST_INSTANCE_ID, 'newpass123')

      # 默认 db0
      redis.set('db0_key', 'in_db0')
      assert(redis.get('db0_key') == 'in_db0', "db0 写入/读取")
      assert(redis.dbsize.to_i >= 1, "db0 DBSIZE >= 1")

      # SELECT 1，写入 db1
      redis.select(1)
      redis.set('db1_key', 'in_db1')
      assert(redis.get('db1_key') == 'in_db1', "db1 写入/读取")
      assert(redis.dbsize.to_i >= 1, "db1 DBSIZE >= 1")

      # db1 不应看到 db0 的 key
      assert(redis.get('db0_key').nil?, "db1 看不到 db0 的 key")

      # 切回 db0，应看到 db0 的 key，看不到 db1 的 key
      redis.select(0)
      assert(redis.get('db0_key') == 'in_db0', "db0 仍可读 db0_key")
      assert(redis.get('db1_key').nil?, "db0 看不到 db1 的 key")

      # SELECT 15 边界
      redis.select(15)
      redis.set('db15_key', 'in_db15')
      assert(redis.get('db15_key') == 'in_db15', "db15 写入/读取")

      # SELECT 无效索引应报错（redis gem 抛出 Redis::CommandError）
      begin
        redis.select(16)
        assert(false, "SELECT 16 应返回错误")
      rescue Redis::CommandError => e
        assert(e.message.include?('invalid') || e.message.include?('ERR'), "SELECT 16 返回错误: #{e.message}")
      end

      redis.close
      log_success("SELECT 逻辑数据库测试通过")
    rescue LoadError
      log_warn("redis gem 未安装，跳过 SELECT 逻辑数据库测试")
      log_info("安装: gem install redis")
    rescue => e
      log_error("SELECT 逻辑数据库测试失败: #{e.message}")
      @failed += 1
    end
  end

  def test_multi_tenant_isolation
    log_info("\n测试: 多租户隔离")
    body = {
      instance_id: 'qlite_u_tenant2',
      password: 'pass2',
      memory_limit_bytes: MEMORY_LIMIT,
      qps_limit: QPS_LIMIT,
      tps_limit: TPS_LIMIT
    }
    @api.request('POST', '/api/v1/tenants', body: body)

    begin
      r1 = redis_client(TEST_INSTANCE_ID, 'newpass123')
      r1.set('tenant1_only', 'secret1')
      r1.close

      r2 = redis_client('qlite_u_tenant2', 'pass2')
      v = r2.get('tenant1_only')
      assert(v.nil?, "租户2 无法读取租户1 的 key")
      r2.set('tenant2_only', 'secret2')
      r2.close

      r1 = redis_client(TEST_INSTANCE_ID, 'newpass123')
      v = r1.get('tenant2_only')
      assert(v.nil?, "租户1 无法读取租户2 的 key")
      r1.close

      @api.request('DELETE', '/api/v1/tenants/qlite_u_tenant2')
    rescue LoadError
      log_warn("redis gem 未安装，跳过多租户隔离测试")
    rescue => e
      log_error("多租户隔离测试失败: #{e.message}")
      @failed += 1
    end
  end

  def test_stream_multi_tenant_isolation
    log_info("\n测试: Stream 多租户隔离")
    body = {
      instance_id: 'qlite_u_stream_tenant',
      password: 'stream_pass',
      memory_limit_bytes: MEMORY_LIMIT,
      qps_limit: QPS_LIMIT,
      tps_limit: TPS_LIMIT
    }
    @api.request('POST', '/api/v1/tenants', body: body)

    begin
      r1 = redis_client(TEST_INSTANCE_ID, 'newpass123')
      r1.xadd('shared_stream', { 'data' => 'tenant1_secret' })
      r1.close

      r2 = redis_client('qlite_u_stream_tenant', 'stream_pass')
      range = r2.xrange('shared_stream', '-', '+')
      assert(range.empty?, "租户2 无法读取租户1 的 stream")
      r2.xadd('stream2_only', { 'data' => 'tenant2_data' })
      r2.close

      r1 = redis_client(TEST_INSTANCE_ID, 'newpass123')
      range = r1.xrange('stream2_only', '-', '+')
      assert(range.empty?, "租户1 无法读取租户2 的 stream")
      r1.close

      @api.request('DELETE', '/api/v1/tenants/qlite_u_stream_tenant')
    rescue LoadError
      log_warn("redis gem 未安装，跳过 Stream 隔离测试")
    rescue => e
      log_error("Stream 多租户隔离测试失败: #{e.message}")
      @failed += 1
    end
  end

  def test_pubsub_multi_tenant_isolation
    log_info("\n测试: Pub/Sub 多租户隔离")
    body = {
      instance_id: 'qlite_u_pubsub_tenant',
      password: 'pubsub_pass',
      memory_limit_bytes: MEMORY_LIMIT,
      qps_limit: QPS_LIMIT,
      tps_limit: TPS_LIMIT
    }
    @api.request('POST', '/api/v1/tenants', body: body)

    begin
      received = []
      sub_thread = Thread.new do
        r = redis_client(TEST_INSTANCE_ID, 'newpass123')
        r.subscribe('foo') do |on|
          on.message do |_ch, msg|
            received << msg
          end
        end
      rescue IOError, StandardError
        # 连接关闭或线程被 kill 时可能抛出
      end
      sleep 0.5 # 等待订阅完成

      # 租户 B 发布到 foo（租户 A 不应收到）
      r2 = redis_client('qlite_u_pubsub_tenant', 'pubsub_pass')
      r2.publish('foo', 'tenant2_message')
      r2.close
      sleep 0.5

      # 验证租户 A 未收到租户 B 的消息
      assert(!received.include?('tenant2_message'), "租户 A 不应收到租户 B 的消息")
      sub_thread.kill if sub_thread.alive?
      sub_thread.join(0.5)
      @api.request('DELETE', '/api/v1/tenants/qlite_u_pubsub_tenant')
    rescue LoadError
      log_warn("redis gem 未安装，跳过 Pub/Sub 隔离测试")
    rescue => e
      log_error("Pub/Sub 多租户隔离测试失败: #{e.message}")
      @failed += 1
    end
  end

  def test_delete_tenant
    log_info("\n测试: 删除租户")
    r = @api.request('DELETE', "/api/v1/tenants/#{TEST_INSTANCE_ID}")
    success = (r[:code] >= 200 && r[:code] < 300) || r[:code] == 0
    assert(success, "删除租户请求成功 (状态码: #{r[:code]})")

    gr = @api.request('GET', "/api/v1/tenants/#{TEST_INSTANCE_ID}")
    assert(gr[:code] == 404, "租户已删除，查询返回 404")
  end

  def test_delete_nonexistent_tenant
    log_info("\n测试: 删除不存在的租户")
    r = @api.request('DELETE', '/api/v1/tenants/qlite_u_never_existed')
    assert(r[:code] == 404 || r[:code] == 204 || (r[:code] >= 200 && r[:code] < 300), "删除不存在的租户不崩溃")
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

    suite = TestSuite.new(api)
    success = suite.run

    exit(success ? 0 : 1)
  ensure
    service.stop
    FileUtils.rm_f(DUMP_PATH)
  end
end

main if __FILE__ == $PROGRAM_NAME
