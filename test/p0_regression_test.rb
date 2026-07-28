#!/usr/bin/env ruby
# frozen_string_literal: true

# P0 缺陷回归测试
#
# 覆盖 1.2.0-rc1 修复的五类阻断级缺陷，每条用例都对应一个曾经真实存在、
# 且会静默产生错误结果的行为：
#
#   1. SET 的过期与条件选项被静默丢弃 → 分布式锁失效、缓存永不过期
#   2. 类型混淆不报 WRONGTYPE → INCR 会把 list 覆盖成计数器
#   3. Pub/Sub 消息永远发不出去 → 订阅端静默收不到消息
#   4. SCAN 无视游标与 COUNT → 一次性返回整个 keyspace
#   5. 每 IP 限速过严 → 连接池并发建连被整片拒绝
#
# 报告同时输出 JSON 与 Markdown 两种格式。

require_relative 'common'
require 'redis'
require 'time'

INSTANCE_ID = 'qlite_u_p0test'
PASSWORD = 'p0testpass'
REPORT_DIR = ENV.fetch('REPORT_DIR', File.join(File.dirname(__FILE__), '..', 'reports'))

# 单条用例的结果
Result = Struct.new(:group, :name, :passed, :expected, :actual, :note, keyword_init: true)

class P0RegressionSuite
  attr_reader :results

  def initialize(api)
    @api = api
    @results = []
  end

  def run
    setup_tenant
    check_set_options
    check_wrongtype
    check_pubsub_delivery
    check_scan_cursor
    check_connection_limits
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

  # expect 用值相等判定，是本套件最常用的断言形式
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

  # ---- 1. SET 选项 ----------------------------------------------------

  def check_set_options
    g = 'SET 选项'
    r = client
    r.del('lock', 'ttlkey', 'plain')

    expect(g, 'SET NX 首次加锁成功', true, r.set('lock', 'owner-a', nx: true, ex: 30))
    expect(g, 'SET NX 锁已被持有时失败', false, r.set('lock', 'owner-b', nx: true, ex: 30))
    expect(g, '锁的持有者未被覆盖', 'owner-a', r.get('lock'))
    ttl = r.ttl('lock')
    record(g, 'SET NX EX 写入了 TTL', (29..30).cover?(ttl), '29..30', ttl)

    expect(g, 'SET XX 对不存在的 key 失败', false, r.set('absent', 'v', xx: true))
    r.set('plain', 'v1')
    expect(g, 'SET XX 对已存在的 key 成功', true, r.set('plain', 'v2', xx: true))

    r.set('ttlkey', 'v', ex: 100)
    r.set('ttlkey', 'v2', keepttl: true)
    ttl = r.ttl('ttlkey')
    record(g, 'KEEPTTL 保留过期时间', (99..100).cover?(ttl), '99..100', ttl)
    r.set('ttlkey', 'v3')
    expect(g, '普通 SET 清除 TTL', -1, r.ttl('ttlkey'))

    # 非法选项必须报错而不是被忽略
    record(g, 'EX 0 被拒绝', raises_error?(r) { r.set('k', 'v', ex: 0) }, '报错', '报错')

    expect(g, 'SETNX 首次返回 true', true, r.setnx('snx', 'first'))
    expect(g, 'SETNX 重复返回 false', false, r.setnx('snx', 'second'))
    expect(g, 'SETNX 不覆盖已有值', 'first', r.get('snx'))

    r.setex('sex', 50, 'v')
    ttl = r.ttl('sex')
    record(g, 'SETEX 写入 TTL', (49..50).cover?(ttl), '49..50', ttl)
    expect(g, 'GETSET 返回旧值', 'v', r.getset('sex', 'newv'))
    expect(g, 'GETSET 清除 TTL', -1, r.ttl('sex'))
  ensure
    r&.close
  end

  # ---- 2. 类型校验 ----------------------------------------------------

  def check_wrongtype
    g = 'WRONGTYPE'
    r = client
    r.del('mylist')
    r.rpush('mylist', %w[a b c])

    {
      'GET' => -> { r.get('mylist') },
      'INCR' => -> { r.incr('mylist') },
      'HGET' => -> { r.hget('mylist', 'f') },
      'SADD' => -> { r.sadd('mylist', 'm') },
      'ZADD' => -> { r.zadd('mylist', 1, 'm') },
      'XLEN' => -> { r.xlen('mylist') }
    }.each do |cmd, op|
      msg = capture_error(&op)
      record(g, "#{cmd} 对 list 返回 WRONGTYPE",
             msg.to_s.include?('WRONGTYPE'), 'WRONGTYPE...', msg || '无报错')
    end

    # 最关键的一条：原始数据必须毫发无损
    expect(g, 'list 类型未被改写', 'list', r.type('mylist'))
    expect(g, 'list 元素未丢失', 3, r.llen('mylist'))
  ensure
    r&.close
  end

  # ---- 3. Pub/Sub 投递 -------------------------------------------------

  def check_pubsub_delivery
    g = 'Pub/Sub'
    received = Queue.new

    # 订阅端在 subscribe 之后完全静默，不发任何命令
    sub_thread = Thread.new do
      c = client
      c.subscribe('news') do |on|
        on.message { |_ch, msg| received << msg }
      end
    rescue StandardError
      nil
    end
    sleep 1

    pub = client
    delivered = pub.publish('news', 'hello-world')
    expect(g, 'PUBLISH 报告接收者数量', 1, delivered)

    msg = begin
      Timeout.timeout(5) { received.pop }
    rescue Timeout::Error
      nil
    end
    expect(g, '订阅端在不发命令的情况下收到消息', 'hello-world', msg)

    sub_thread.kill
    pub.close

    # 模式订阅
    preceived = Queue.new
    psub_thread = Thread.new do
      c = client
      c.psubscribe('news.*') do |on|
        on.pmessage { |_pat, ch, msg2| preceived << [ch, msg2] }
      end
    rescue StandardError
      nil
    end
    sleep 1

    pub2 = client
    pub2.publish('news.sports', 'goal')
    got = begin
      Timeout.timeout(5) { preceived.pop }
    rescue Timeout::Error
      nil
    end
    expect(g, 'PSUBSCRIBE 收到 pmessage', %w[news.sports goal], got)

    psub_thread.kill
    pub2.close
  end

  # ---- 4. SCAN 游标 ----------------------------------------------------

  def check_scan_cursor
    g = 'SCAN'
    r = client
    r.pipelined { |p| 3000.times { |i| p.set("sk:#{i}", 'v') } }

    cursor, keys = r.scan(0, count: 10)
    record(g, '单次 SCAN 返回结果有界', keys.size <= 10, '<= 10', keys.size)
    record(g, '首次 SCAN 返回非零游标', cursor != '0', '非 0', cursor)

    # 完整迭代：不重不漏
    seen = []
    cursor = '0'
    calls = 0
    loop do
      cursor, batch = r.scan(cursor, count: 100, match: 'sk:*')
      seen.concat(batch)
      calls += 1
      break if cursor == '0' || calls > 1000
    end
    expect(g, '完整迭代覆盖全部 key', 3000, seen.uniq.size)
    expect(g, '完整迭代无重复', 3000, seen.size)
    record(g, '游标真实推进（多次调用）', calls >= 30, '>= 30 次', calls)

    # sk:0 .. sk:2999：以 1 结尾的有 300 个，单字符后缀的是 sk:0 .. sk:9 共 10 个
    expect(g, 'glob 通配 sk:*1', 300, r.keys('sk:*1').size)
    expect(g, 'glob 单字符 sk:?', 10, r.keys('sk:?').size)
    expect(g, 'glob 字符类 sk:[1-3]', 3, r.keys('sk:[1-3]').size)

    r.rpush('a_list', 'x')
    typed = []
    cursor = '0'
    loop do
      cursor, batch = r.scan(cursor, count: 1000, type: 'list')
      typed.concat(batch)
      break if cursor == '0'
    end
    # 本组用例与前面的 WRONGTYPE 组共用租户，mylist 也是 list，一并计入
    expected_lists = r.keys('*').select { |k| r.type(k) == 'list' }.sort
    expect(g, 'SCAN TYPE 只返回 list 类型', expected_lists, typed.sort)
    record(g, 'SCAN TYPE 命中本组新建的 list', typed.include?('a_list'), '含 a_list', typed.inspect)
  ensure
    r&.close
  end

  # ---- 5. 连接与限速 ---------------------------------------------------

  def check_connection_limits
    g = '连接限速'
    conns = []
    errors = []

    # 修复前：单 IP 超过 20 次/秒的 AUTH 会被整片拒绝
    40.times do
      c = client
      c.ping
      conns << c
    rescue StandardError => e
      errors << e.message
    end

    record(g, '单 IP 40 条并发连接全部建立成功',
           errors.empty? && conns.size == 40, '40 条成功', "#{conns.size} 条成功，#{errors.size} 条失败",
           errors.first)

    # 已认证连接的 PING 不应再受每 IP 未认证限速约束
    ping_errors = []
    c = conns.first
    200.times do
      c.ping
    rescue StandardError => e
      ping_errors << e.message
    end
    record(g, '已认证连接高频 PING 不被限流',
           ping_errors.empty?, '无报错', "#{ping_errors.size} 次报错", ping_errors.first)
  ensure
    conns&.each { |x| x.close rescue nil }
  end

  # ---- 辅助 -----------------------------------------------------------

  def capture_error
    yield
    nil
  rescue Redis::CommandError => e
    e.message
  end

  def raises_error?(_redis)
    yield
    false
  rescue Redis::CommandError
    true
  end
end

# 报告输出
class Reporter
  def initialize(suite)
    @suite = suite
  end

  def write_all(dir)
    FileUtils.mkdir_p(dir)
    json_path = File.join(dir, 'p0_regression.json')
    md_path = File.join(dir, 'p0_regression.md')
    File.write(json_path, JSON.pretty_generate(payload))
    File.write(md_path, markdown)
    [json_path, md_path]
  end

  private

  def payload
    {
      suite: 'p0_regression',
      generated_at: Time.now.utc.iso8601,
      summary: {
        total: @suite.results.size,
        passed: @suite.passed_count,
        failed: @suite.failed_count,
        status: @suite.ok? ? 'pass' : 'fail'
      },
      cases: @suite.results.map do |r|
        { group: r.group, name: r.name, status: r.passed ? 'pass' : 'fail',
          expected: r.expected, actual: r.actual, note: r.note }.compact
      end
    }
  end

  def markdown
    lines = []
    lines << '# P0 缺陷回归测试报告'
    lines << ''
    lines << "生成时间：#{Time.now.utc.iso8601}"
    lines << ''
    status = @suite.ok? ? '✅ 全部通过' : "❌ #{@suite.failed_count} 条失败"
    lines << "结果：**#{status}**（共 #{@suite.results.size} 条，通过 #{@suite.passed_count}）"
    lines << ''

    @suite.results.group_by(&:group).each do |group, rows|
      failed = rows.count { |r| !r.passed }
      lines << "## #{group}（#{rows.size - failed}/#{rows.size}）"
      lines << ''
      lines << '| 用例 | 结果 | 期望 | 实际 |'
      lines << '| --- | --- | --- | --- |'
      rows.each do |r|
        lines << "| #{r.name} | #{r.passed ? '✅' : '❌'} | `#{r.expected}` | `#{r.actual}` |"
      end
      lines << ''
    end
    lines.join("\n")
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

  suite = P0RegressionSuite.new(API.new)
  begin
    suite.run
  rescue StandardError => e
    log_error("测试执行异常: #{e.class}: #{e.message}")
    log_error(e.backtrace.first(5).join("\n"))
  ensure
    service.stop if started_by_us
  end

  json_path, md_path = Reporter.new(suite).write_all(REPORT_DIR)
  log_info("JSON 报告: #{json_path}")
  log_info("Markdown 报告: #{md_path}")
  log_info("通过 #{suite.passed_count} / #{suite.results.size}，失败 #{suite.failed_count}")

  exit(suite.ok? ? 0 : 1)
end
