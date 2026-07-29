#!/usr/bin/env ruby
# frozen_string_literal: true

# 功能端到端测试
#
# 覆盖 1.3.0 / 1.4.0 新增的能力，重点是那些「客户端库有固定用法」的部分——
# 单元测试能验证语义，但只有真实客户端才能验证协议层面是否被正确识别，
# 例如 WATCH 冲突必须让客户端拿到可判定的失败信号，而不是一个成功的空结果。
#
# 报告同时输出 JSON 与 Markdown 两种格式。

require_relative 'common'
require 'redis'

INSTANCE_ID = 'qlite_u_feature'
PASSWORD = 'featurepass'
REPORT_DIR = ENV.fetch('REPORT_DIR', File.join(File.dirname(__FILE__), '..', 'reports'))

class FeatureSuite
  attr_reader :results

  def initialize(api)
    @api = api
    @results = []
  end

  def run
    setup_tenant
    check_transactions
    check_watch
    check_list_commands
    check_zset_commands
    check_bitmap
    check_hyperloglog
    check_ttl_semantics
    check_eviction
    check_introspection
  ensure
    @api.request('DELETE', "/api/v1/tenants/#{INSTANCE_ID}")
  end

  def passed_count = @results.count(&:passed)
  def failed_count = @results.count { |r| !r.passed }
  def ok? = failed_count.zero?

  private

  def record(group, name, passed, expected, actual, note = nil)
    @results << Result.new(group: group, name: name, passed: passed,
                           expected: expected.to_s, actual: actual.to_s, note: note)
    passed ? log_success("[#{group}] #{name}") : log_error("[#{group}] #{name}：期望 #{expected}，实际 #{actual}")
  end

  def expect(group, name, expected, actual, note = nil)
    record(group, name, expected == actual, expected.inspect, actual.inspect, note)
  end

  def client
    Redis.new(host: REDIS_ADDR, port: REDIS_PORT, timeout: 5,
              username: INSTANCE_ID, password: PASSWORD)
  end

  def setup_tenant
    @api.request('DELETE', "/api/v1/tenants/#{INSTANCE_ID}")
    resp = @api.request('POST', '/api/v1/tenants', body: {
                          instance_id: INSTANCE_ID, password: PASSWORD,
                          memory_limit_bytes: 268_435_456,
                          qps_limit: 1_000_000, tps_limit: 1_000_000
                        })
    raise "创建测试租户失败: #{resp.inspect}" unless [200, 201].include?(resp[:code])
  end

  # ---- 事务 -----------------------------------------------------------

  def check_transactions
    g = '事务'
    r = client
    r.del('counter', 'intx', 'nested')

    results = r.multi do |tx|
      tx.incr('counter')
      tx.incr('counter')
      tx.set('intx', 'yes')
    end
    expect(g, 'MULTI/EXEC 返回逐条结果', [1, 2, 'OK'], results)
    expect(g, '事务内的写入已生效', '2', r.get('counter'))
    expect(g, '事务内的 SET 已生效', 'yes', r.get('intx'))

    # 入队期间不应产生任何写入：用原始连接手工发命令观察
    raw = client
    raw.call(%w[MULTI])
    expect(g, '命令入队返回 QUEUED', 'QUEUED', raw.call(%w[SET queued_only v]))
    probe = client
    expect(g, 'EXEC 之前不可见', nil, probe.get('queued_only'))
    raw.call(%w[EXEC])
    expect(g, 'EXEC 之后可见', 'v', probe.get('queued_only'))

    # DISCARD 丢弃整批
    raw.call(%w[MULTI])
    raw.call(%w[SET discarded v])
    raw.call(%w[DISCARD])
    expect(g, 'DISCARD 后未写入', nil, probe.get('discarded'))

    # 入队期错误让整个事务作废
    raw.call(%w[MULTI])
    raw.call(%w[SET good 1])
    queue_err = begin
      raw.call(%w[NOSUCHCOMMAND])
      nil
    rescue Redis::CommandError => e
      e.message
    end
    record(g, '未知命令在入队时报错', !queue_err.nil?, '报错', queue_err || '无报错')
    exec_err = begin
      raw.call(%w[EXEC])
      nil
    rescue Redis::CommandError => e
      e.message
    end
    record(g, 'EXEC 以 EXECABORT 失败', exec_err.to_s.include?('EXECABORT'),
           'EXECABORT...', exec_err || '无报错')
    expect(g, '作废的事务不留下任何写入', nil, probe.get('good'))

    # 运行期错误不回滚其余命令
    r.del('mylist', 'before', 'after')
    r.rpush('mylist', 'a')
    mixed = begin
      r.multi do |tx|
        tx.set('before', '1')
        tx.incr('mylist') # WRONGTYPE
        tx.set('after', '1')
      end
    rescue StandardError => e
      e
    end
    record(g, '运行期错误只影响该条命令',
           r.get('before') == '1' && r.get('after') == '1',
           'before/after 均已写入', "before=#{r.get('before')} after=#{r.get('after')}",
           mixed.class.to_s)
  ensure
    r&.close
  end

  # ---- WATCH 乐观锁 -----------------------------------------------------

  def check_watch
    g = 'WATCH'
    r = client
    other = client
    r.set('balance', '100')

    # 无冲突：事务应当成功
    ok = r.watch('balance') do
      current = r.get('balance').to_i
      r.multi { |tx| tx.set('balance', current - 30) }
    end
    record(g, '无冲突时事务提交', !ok.nil?, '非 nil', ok.inspect)
    expect(g, '无冲突时结果正确', '70', r.get('balance'))

    # 有冲突：被监视的 key 在事务提交前被别的连接改掉
    conflict = r.watch('balance') do
      other.set('balance', '999')
      r.multi { |tx| tx.set('balance', '0') }
    end
    expect(g, '冲突时 EXEC 返回 nil', nil, conflict)
    expect(g, '冲突时事务未生效', '999', r.get('balance'))

    # UNWATCH 之后不再作废
    r.watch('balance')
    r.unwatch
    other.set('balance', 'changed-again')
    after_unwatch = r.multi { |tx| tx.set('balance', 'fromtx') }
    record(g, 'UNWATCH 后事务正常提交', !after_unwatch.nil?, '非 nil', after_unwatch.inspect)
    expect(g, 'UNWATCH 后写入生效', 'fromtx', r.get('balance'))
  ensure
    r&.close
    other&.close
  end

  # ---- 列表 -------------------------------------------------------------

  def check_list_commands
    g = '列表'
    r = client
    r.del('L', 'src', 'dst')
    r.rpush('L', %w[a b c d])

    expect(g, 'LINDEX 正向下标', 'a', r.lindex('L', 0))
    expect(g, 'LINDEX 负向下标', 'd', r.lindex('L', -1))
    expect(g, 'LINDEX 越界返回 nil', nil, r.lindex('L', 99))
    r.lset('L', 1, 'B')
    expect(g, 'LSET 覆盖指定位置', %w[a B c d], r.lrange('L', 0, -1))
    expect(g, 'LINSERT BEFORE', 5, r.linsert('L', :before, 'c', 'bb'))
    expect(g, 'LINSERT pivot 不存在', -1, r.linsert('L', :before, 'nope', 'x'))
    expect(g, 'LPOS 定位元素', 3, r.lpos('L', 'c'))
    expect(g, 'LREM 删除指定值', 1, r.lrem('L', 0, 'bb'))
    r.ltrim('L', 0, 1)
    expect(g, 'LTRIM 保留区间', %w[a B], r.lrange('L', 0, -1))
    expect(g, 'LPOP 带 count', %w[a B], r.lpop('L', 2))
    expect(g, '弹空后 key 消失', 'none', r.type('L'))

    r.rpush('src', %w[1 2 3])
    expect(g, 'RPOPLPUSH 搬运元素', '3', r.rpoplpush('src', 'dst'))
    expect(g, 'LMOVE 搬运元素', '1', r.lmove('src', 'dst', 'LEFT', 'RIGHT'))
    expect(g, 'LMOVE 目的列表内容', %w[3 1], r.lrange('dst', 0, -1))

    # 队列场景：大量进出后长度与内容仍然正确
    r.del('Q')
    r.pipelined { |p| 5000.times { |i| p.rpush('Q', "item-#{i}") } }
    r.pipelined { |p| 4990.times { p.lpop('Q') } }
    expect(g, '大量进出后长度正确', 10, r.llen('Q'))
    expect(g, '大量进出后内容正确', 'item-4990', r.lindex('Q', 0))
  ensure
    r&.close
  end

  # ---- 内存淘汰 ---------------------------------------------------------

  def check_eviction
    g = '淘汰策略'
    id = "#{INSTANCE_ID}_evict"
    @api.request('DELETE', "/api/v1/tenants/#{id}")

    # 非法策略名必须被拒绝，而不是静默当成 noeviction
    bad = @api.request('POST', '/api/v1/tenants', body: {
                         instance_id: id, password: PASSWORD,
                         memory_limit_bytes: 200_000, qps_limit: 100_000,
                         tps_limit: 100_000, maxmemory_policy: 'allkeys-lfu'
                       })
    expect(g, '未实现的策略被拒绝', 400, bad[:code])

    resp = @api.request('POST', '/api/v1/tenants', body: {
                          instance_id: id, password: PASSWORD,
                          memory_limit_bytes: 200_000, qps_limit: 1_000_000,
                          tps_limit: 1_000_000, maxmemory_policy: 'allkeys-lru'
                        })
    expect(g, '创建时可指定策略', 'allkeys-lru', resp[:body] && resp[:body]['maxmemory_policy'])

    r = Redis.new(host: REDIS_ADDR, port: REDIS_PORT, timeout: 5, username: id, password: PASSWORD)
    value = 'x' * 200
    errors = []
    2000.times do |i|
      r.set("k#{i}", value)
    rescue Redis::CommandError => e
      errors << e.message
    end
    record(g, '淘汰策略下写入不再因内存报错', errors.empty?, '无报错',
           "#{errors.size} 次报错", errors.first)

    stats = @api.request('GET', "/api/v1/tenants/#{id}/stats")[:body]
    record(g, '统计暴露 evicted_keys', (stats['evicted_keys'] || 0) > 0,
           '> 0', stats['evicted_keys'])
    record(g, '实际占用未超过上限',
           stats['used_bytes'] <= stats['memory_limit_bytes'],
           "<= #{stats['memory_limit_bytes']}", stats['used_bytes'])
    record(g, '仍保留了部分数据', stats['key_count'].positive?, '> 0', stats['key_count'])

    # 改回 noeviction 之后应恢复「写满报错」
    @api.request('PATCH', "/api/v1/tenants/#{id}", body: { maxmemory_policy: 'noeviction' })
    got = @api.request('GET', "/api/v1/tenants/#{id}")[:body]
    expect(g, 'PATCH 可切换策略', 'noeviction', got['maxmemory_policy'])

    noeviction_error = nil
    3000.times do |i|
      r.set("n#{i}", value)
    rescue Redis::CommandError => e
      noeviction_error = e.message
      break
    end
    record(g, '切回 noeviction 后写满报错', !noeviction_error.nil?,
           '报错', noeviction_error || '无报错')

    r.close
    @api.request('DELETE', "/api/v1/tenants/#{id}")
  end

  # ---- 有序集合 ---------------------------------------------------------

  # ---- 内省命令 ------------------------------------------------------
  #
  # ECHO 缺失会直接弄坏 redis-cli --pipe（它用 ECHO 作完成哨兵），
  # 其余几个缺失会让客户端库与压测工具在每次连接时刷一遍错误。
  def check_introspection
    g = '内省命令'
    r = client

    expect(g, 'ECHO 原样回显', 'hello', r.echo('hello'))
    expect(g, 'CLIENT ID 非零', true, r.client(:id).to_i > 0)
    expect(g, 'CLIENT SETNAME/GETNAME', 'w1', (r.client(:setname, 'w1'); r.client(:getname)))
    expect(g, 'COMMAND COUNT 非零', true, r.command(:count).to_i > 0)

    cfg = r.config(:get, 'maxmemory-policy')
    expect(g, 'CONFIG GET 返回真实策略', 'noeviction', cfg['maxmemory-policy'])
    cfg2 = r.config(:get, 'databases')
    expect(g, 'CONFIG GET databases', '16', cfg2['databases'])

    # 配额按租户下发，没有全局可写配置；假装成功会让调用方以为参数生效了
    begin
      r.config(:set, 'maxmemory', '999')
      record(g, 'CONFIG SET 明确报错而非假装成功', false, '报错', '静默成功')
    rescue Redis::CommandError => e
      record(g, 'CONFIG SET 明确报错而非假装成功', true, '报错', e.message)
    end

    # RESP3 已支持：HELLO 3 应协商成功并报告 proto=3。
    # 线上类型是否正确由差分测试逐字节盯（test/compat_test.rb），这里只验协商。
    begin
      hello = r.call('HELLO', '3')
      flat = hello.is_a?(Hash) ? hello.flatten : hello
      idx = flat.index('proto')
      record(g, 'HELLO 3 协商成功且 proto=3', !idx.nil? && flat[idx + 1].to_i == 3,
             'proto=3', flat.inspect)
    rescue Redis::CommandError => e
      record(g, 'HELLO 3 协商成功且 proto=3', false, 'proto=3', e.message)
    end

    # 其余版本号仍回 NOPROTO，客户端据此回落
    r2 = client
    begin
      r2.call('HELLO', '4')
      record(g, 'HELLO 4 返回 NOPROTO', false, 'NOPROTO...', '无报错')
    rescue Redis::CommandError => e
      record(g, 'HELLO 4 返回 NOPROTO', e.message.include?('NOPROTO'), 'NOPROTO...', e.message)
    ensure
      r2.close
    end
  ensure
    r&.close
  end

  def check_bitmap
    g = '位图'
    r = client
    r.del('bm', 'bm2', 'dst', 'notstr')

    expect(g, 'SETBIT 返回旧值 0', 0, r.setbit('bm', 7, 1))
    expect(g, 'SETBIT 重复置位返回旧值 1', 1, r.setbit('bm', 7, 1))
    expect(g, 'GETBIT', 1, r.getbit('bm', 7))
    # 位图就是普通 string，两套命令必须能互相看到对方写的值
    expect(g, '位图可被 GET 读为普通串', "\x01".b, r.get('bm').b)
    r.set('foobar', 'foobar')
    expect(g, 'SET 写的串可被 GETBIT 读', 1, r.getbit('foobar', 1))

    expect(g, 'BITCOUNT 全串', 26, r.bitcount('foobar'))
    expect(g, 'BITCOUNT 字节区间', 4, r.bitcount('foobar', 0, 0))
    expect(g, 'BITCOUNT 负下标', 7, r.bitcount('foobar', -2, -1))
    expect(g, 'BITCOUNT 字节区间 1 1', 6, r.bitcount('foobar', 1, 1))
    expect(g, 'BITCOUNT 右端越界按串尾截断', 4, r.bitcount('foobar', 5, 30))
    expect(g, 'BITCOUNT 起点越界返回 0', 0, r.bitcount('foobar', 6, 30))
    # 同样的 5..30，按 BIT 算是完全不同的区间；这条盯住单位没被忽略
    expect(g, 'BITCOUNT BIT 区间', 17, r.call('BITCOUNT', 'foobar', '5', '30', 'BIT'))

    r.set('bp', "\xff\xf0\x00".b)
    expect(g, 'BITPOS 找 0', 12, r.bitpos('bp', 0))
    expect(g, 'BITPOS 找 1', 0, r.bitpos('bp', 1))
    r.set('bp2', "\x00\x0f\x00".b)
    expect(g, 'BITPOS 找 1 带起始字节', 12, r.bitpos('bp2', 1, 0))

    r.set('a', "\xff\x00".b)
    r.set('b', "\x0f\x0f".b)
    expect(g, 'BITOP AND 返回长度', 2, r.bitop('AND', 'dst', 'a', 'b'))
    expect(g, 'BITOP AND 结果', "\x0f\x00".b, r.get('dst').b)
    r.bitop('OR', 'dst', 'a', 'b')
    expect(g, 'BITOP OR 结果', "\xff\x0f".b, r.get('dst').b)
    r.bitop('XOR', 'dst', 'a', 'b')
    expect(g, 'BITOP XOR 结果', "\xf0\x0f".b, r.get('dst').b)
    r.bitop('NOT', 'dst', 'a')
    expect(g, 'BITOP NOT 结果', "\x00\xff".b, r.get('dst').b)
    # 源全空时目标应被删除，而不是留一个空串
    r.del('e1', 'e2')
    expect(g, 'BITOP 空源返回 0', 0, r.bitop('OR', 'dst', 'e1', 'e2'))
    expect(g, 'BITOP 空源删除目标', false, r.exists?('dst'))

    r.del('notstr')
    r.rpush('notstr', 'x')
    begin
      r.setbit('notstr', 0, 1)
      record(g, '对 list 执行 SETBIT 报 WRONGTYPE', false, 'WRONGTYPE', '未报错')
    rescue Redis::CommandError => e
      record(g, '对 list 执行 SETBIT 报 WRONGTYPE', e.message.include?('WRONGTYPE'), 'WRONGTYPE', e.message)
    end
  ensure
    r&.close
  end

  def check_hyperloglog
    g = 'HyperLogLog'
    r = client
    r.del('hll', 'hll2', 'merged', 'plainstr')

    expect(g, '空 key PFCOUNT 为 0', 0, r.pfcount('hll'))
    expect(g, '首次 PFADD 返回 1', true, r.pfadd('hll', 'a'))
    # 重复添加已有元素不应改变基数——这条也是「不复制整串」快路径的行为边界
    expect(g, '重复 PFADD 返回 0', false, r.pfadd('hll', 'a'))
    expect(g, '3 个元素基数精确', 3, (r.pfadd('hll', %w[b c]); r.pfcount('hll')))

    # 大基数：标准误差约 0.81%，放宽到 3% 留出余量
    r.del('big')
    r.pipelined { |p| 50_000.times { |i| p.pfadd('big', "u#{i}") } }
    est = r.pfcount('big')
    err = ((est - 50_000).abs / 50_000.0 * 100)
    record(g, '5 万基数误差 < 3%', err < 3.0, '< 3%', format('%.2f%% (估算 %d)', err, est))

    r.del('s1', 's2')
    r.pfadd('s1', %w[a b c])
    r.pfadd('s2', %w[c d e])
    expect(g, '多 key PFCOUNT 取并集', 5, r.pfcount('s1', 's2'))
    r.pfmerge('merged', 's1', 's2')
    expect(g, 'PFMERGE 结果基数', 5, r.pfcount('merged'))

    # 普通串不是合法 HLL：必须明确报错，否则会返回一个看似合理的假基数
    r.set('plainstr', 'hello')
    begin
      r.pfcount('plainstr')
      record(g, '对普通串 PFCOUNT 报错', false, 'WRONGTYPE', '未报错')
    rescue Redis::CommandError => e
      record(g, '对普通串 PFCOUNT 报错', e.message.include?('WRONGTYPE'), 'WRONGTYPE', e.message)
    end
  ensure
    r&.close
  end

  def check_ttl_semantics
    g = 'TTL 语义'
    r = client

    # Redis 把 string 写分成两类，TTL 处置相反。搞混的后果是静默的：
    # SETEX 出来的会话 key 被 APPEND 一下就再也不过期了，没有任何报错。
    keep = {
      'APPEND' => -> { r.set('k', 'abc'); r.expire('k', 100); r.append('k', 'xx') },
      'SETRANGE' => -> { r.set('k', 'abc'); r.expire('k', 100); r.setrange('k', 0, 'y') },
      'INCR' => -> { r.set('k', '1'); r.expire('k', 100); r.incr('k') },
      'SETBIT' => -> { r.del('k'); r.setbit('k', 3, 1); r.expire('k', 100); r.setbit('k', 5, 1) },
      'PFADD' => -> { r.del('k'); r.pfadd('k', 'e1'); r.expire('k', 100); r.pfadd('k', 'e2') }
    }
    keep.each do |name, op|
      op.call
      record(g, "#{name} 保留 TTL", r.ttl('k').positive?, '> 0', r.ttl('k'))
    end

    clear = {
      'SET' => -> { r.set('k', 'abc'); r.expire('k', 100); r.set('k', 'v') },
      'GETSET' => -> { r.set('k', 'abc'); r.expire('k', 100); r.getset('k', 'v') },
      'BITOP' => -> { r.set('k', 'abc'); r.expire('k', 100); r.bitop('OR', 'k', 'k', 'k') }
    }
    clear.each do |name, op|
      op.call
      expect(g, "#{name} 清掉 TTL", -1, r.ttl('k'))
    end

    r.set('k', 'abc')
    r.expire('k', 100)
    r.call('SET', 'k', 'v', 'KEEPTTL')
    record(g, 'SET KEEPTTL 保留 TTL', r.ttl('k').positive?, '> 0', r.ttl('k'))
  ensure
    r&.close
  end

  def check_zset_commands
    g = '有序集合'
    r = client
    r.del('z')
    r.zadd('z', [[1, 'a'], [2, 'b'], [3, 'c']])

    expect(g, 'ZSCORE', 2.0, r.zscore('z', 'b'))
    expect(g, 'ZRANK', 1, r.zrank('z', 'b'))
    expect(g, 'ZREVRANK', 1, r.zrevrank('z', 'b'))
    expect(g, 'ZRANGE', %w[a b c], r.zrange('z', 0, -1))
    expect(g, 'ZREVRANGE', %w[c b a], r.zrevrange('z', 0, -1))
    expect(g, 'ZRANGEBYSCORE 闭区间', %w[b c], r.zrangebyscore('z', '2', '+inf'))
    expect(g, 'ZRANGEBYSCORE 开区间', %w[c], r.zrangebyscore('z', '(2', '+inf'))
    expect(g, 'ZRANGEBYSCORE LIMIT', %w[b], r.zrangebyscore('z', '-inf', '+inf', limit: [1, 1]))
    expect(g, 'ZCOUNT', 2, r.zcount('z', '2', '3'))
    expect(g, 'ZINCRBY', 6.0, r.zincrby('z', 5, 'a'))
    expect(g, 'ZINCRBY 后次序变化', %w[b c a], r.zrange('z', 0, -1))

    # 大集合上的范围查询必须是对数级：10 万成员取 top1 不应耗时可感知
    r.del('big')
    r.pipelined { |p| 100_000.times { |i| p.zadd('big', i, "m#{i}") } }
    started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    top = r.zrange('big', 0, 0)
    elapsed_ms = (Process.clock_gettime(Process::CLOCK_MONOTONIC) - started) * 1000
    expect(g, '10 万成员取 top1 结果正确', ['m0'], top)
    record(g, '10 万成员取 top1 耗时可忽略', elapsed_ms < 50,
           '< 50 ms', format('%.2f ms', elapsed_ms))
  ensure
    r&.close
  end
end

if __FILE__ == $PROGRAM_NAME
  service = ServiceManager.new
  started_by_us = false

  unless service_running?
    unless service.start
      log_error('无法启动服务，测试终止')
      exit 1
    end
    started_by_us = true
  end

  suite = FeatureSuite.new(API.new)
  begin
    suite.run
  rescue StandardError => e
    log_error("测试执行异常: #{e.class}: #{e.message}")
    log_error(e.backtrace.first(5).join("\n"))
  ensure
    service.stop if started_by_us
  end

  json_path, md_path = Reporter.new('feature', suite, title: '功能端到端').write_all(REPORT_DIR)
  log_info("JSON 报告: #{json_path}")
  log_info("Markdown 报告: #{md_path}")
  log_info("通过 #{suite.passed_count} / #{suite.results.size}，失败 #{suite.failed_count}")

  exit(suite.ok? ? 0 : 1)
end
