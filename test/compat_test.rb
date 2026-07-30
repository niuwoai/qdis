#!/usr/bin/env ruby
# frozen_string_literal: true

# 与真实 Redis 的差分测试
#
# 同一批命令分别打给真实 redis-server 和 qlite，逐条比对返回值。
#
# 为什么要有这一套：命令的边角语义靠记忆或读文档推断非常不可靠——SORT 的
# `LIMIT -1 2` 只返回一个元素、BY 模式不含 `*` 就完全不排序、GEODIST 的
# 默认单位、Lua 的 false 映射成 nil……这些都不是能猜对的东西。与其一条条
# 手抄期望值（抄错了测试反而会把错误固化下来），不如让真实 Redis 当裁判。
#
# 没装 redis-server 时整套跳过并明确说明，不会伪装成通过。
#
# 报告同时输出 JSON 与 Markdown 两种格式。

require_relative 'common'
require 'redis'
require 'tmpdir'
require 'digest'
require 'socket'

INSTANCE_ID = 'qlite_u_compat'
PASSWORD = 'compatpass'
REPORT_DIR = ENV.fetch('REPORT_DIR', File.join(File.dirname(__FILE__), '..', 'reports'))
REAL_REDIS_PORT = ENV.fetch('REAL_REDIS_PORT', '26999').to_i
REAL_REDIS_DIR = ENV.fetch('REAL_REDIS_DIR', File.join(Dir.tmpdir, 'qlite-compat-redis'))

# RealRedis 负责起一个干净的 redis-server 当参照物。
class RealRedis
  def self.available?
    !`which redis-server 2>/dev/null`.strip.empty?
  end

  def initialize(port = REAL_REDIS_PORT, dir = REAL_REDIS_DIR)
    @port = port
    @dir = dir
    @started = false
  end

  def start
    FileUtils.mkdir_p(@dir)
    # 独立目录 + 关掉落盘：否则 redis-server 会去加载仓库里 qlite 的 dump.rdb
    # 然后以「Wrong signature」启动失败
    FileUtils.rm_f(File.join(@dir, 'dump.rdb'))
    system('redis-server', '--port', @port.to_s, '--save', '', '--appendonly', 'no',
           '--daemonize', 'yes', '--dir', @dir, out: File::NULL, err: File::NULL)
    Timeout.timeout(15) do
      loop do
        begin
          Redis.new(host: '127.0.0.1', port: @port, timeout: 2).ping
          break
        rescue StandardError
          sleep 0.2
        end
      end
    end
    @started = true
    true
  rescue Timeout::Error
    false
  end

  def stop
    return unless @started

    Redis.new(host: '127.0.0.1', port: @port, timeout: 2).shutdown
  rescue StandardError
    # SHUTDOWN 会直接断连接，报错是预期的
  end

  def client = Redis.new(host: '127.0.0.1', port: @port, timeout: 5)
end

class CompatSuite
  attr_reader :results

  def initialize(api, real)
    @api = api
    @real = real
    @results = []
  end

  def run
    setup_tenant
    @q = Redis.new(host: REDIS_ADDR, port: REDIS_PORT, timeout: 5,
                   username: INSTANCE_ID, password: PASSWORD)
    @r = @real.client
    check_score_format
    check_sort
    check_geo
    check_lua
    check_stream
    check_stream_groups
    check_object
    check_dump_restore
    check_resp3
    check_zset_lex
    check_zset_ops
    check_misc_commands
    check_mpop
    check_bitfield
    check_lcs
    check_error_text
  ensure
    @q&.close
    @r&.close
    @api.request('DELETE', "/api/v1/tenants/#{INSTANCE_ID}")
  end

  def passed_count = @results.count(&:passed)
  def failed_count = @results.count { |r| !r.passed }
  def ok? = failed_count.zero?

  private

  def setup_tenant
    @api.request('DELETE', "/api/v1/tenants/#{INSTANCE_ID}")
    resp = @api.request('POST', '/api/v1/tenants', body: {
                          instance_id: INSTANCE_ID, password: PASSWORD,
                          memory_limit_bytes: 268_435_456,
                          qps_limit: 1_000_000, tps_limit: 1_000_000
                        })
    raise "创建测试租户失败: #{resp.inspect}" unless [200, 201].include?(resp[:code])
  end

  # exec_both 在两边执行同一条命令，返回 [qlite 结果, redis 结果]。
  # 命令报错时把错误信息本身当作结果参与比对——错误文案也是 API 的一部分，
  # 客户端库会按前缀（WRONGTYPE / NOSCRIPT / ERR）分流。
  def exec_both(argv)
    [invoke(@q, argv), invoke(@r, argv)]
  end

  def invoke(client, argv)
    client.call(argv)
  rescue Redis::CommandError => e
    # 客户端库会把连接地址拼进错误信息（"... (redis://127.0.0.1:26999)"），
    # 两边端口不同，不剥掉的话每条报错用例都会假红
    "ERROR: #{e.message.sub(/\s*\(redis:\/\/[^)]*\)\s*\z/, '')}"
  rescue StandardError => e
    "EXCEPTION: #{e.class}: #{e.message}"
  end

  # diff 执行同一条命令并断言两边一致。
  def diff(group, argv, note: nil)
    qv, rv = exec_both(argv)
    passed = qv == rv
    label = argv.join(' ')
    @results << Result.new(group: group, name: label, passed: passed,
                           expected: rv.inspect, actual: qv.inspect, note: note)
    passed ? log_success("[#{group}] #{label}") : log_error("[#{group}] #{label}：Redis=#{rv.inspect} qlite=#{qv.inspect}")
    passed
  end

  # diff_approx 用于结果里含完整精度浮点的场合：逐元素按相对误差比较。
  #
  # 只有一处需要它——GEOSEARCHSTORE STOREDIST 存的是未经四舍五入的距离，
  # 而 Go 的 math.Sin/Cos/Asin 与 C 的 libm 在最低位差 1 ULP，传导后约
  # 1e-14 相对误差。逐位比会永远红，放宽到 1e-12 既能挡住真正的算法错误
  # （公式写错、单位换算错都是量级上的偏差），又不会被 ULP 噪声绊倒。
  def diff_approx(group, argv, tolerance: 1e-12, note: nil)
    qv, rv = exec_both(argv)
    passed = approx_equal?(qv, rv, tolerance)
    label = argv.join(' ')
    @results << Result.new(group: group, name: label, passed: passed,
                           expected: rv.inspect, actual: qv.inspect,
                           note: [note, "相对误差 <= #{tolerance}"].compact.join('；'))
    passed ? log_success("[#{group}] #{label}") : log_error("[#{group}] #{label}：Redis=#{rv.inspect} qlite=#{qv.inspect}")
    passed
  end

  # diff_masked 先用 masker 抹掉结果里与时间有关的位置再比较。
  #
  # XPENDING 的 idle、XINFO CONSUMERS 的 idle/inactive 都是「距今多少毫秒」，
  # 两边执行有先后，值必然不同。抹掉它们只留结构与其余字段，比整条跳过强得多
  # ——消费者名、待确认条数、投递次数这些才是真正要盯的。
  def diff_masked(group, argv, note: nil, &masker)
    qv, rv = exec_both(argv)
    mq = masker.call(qv)
    mr = masker.call(rv)
    passed = mq == mr
    label = argv.join(' ')
    @results << Result.new(group: group, name: label, passed: passed,
                           expected: mr.inspect, actual: mq.inspect,
                           note: [note, '时间相关字段已屏蔽'].compact.join('；'))
    passed ? log_success("[#{group}] #{label}") : log_error("[#{group}] #{label}：Redis=#{mr.inspect} qlite=#{mq.inspect}")
    passed
  end

  # mask_pending_idle 把 XPENDING 明细里的 idle（第 3 列）换成占位符。
  def self.mask_pending_idle
    ->(v) { v.is_a?(Array) ? v.map { |row| row.is_a?(Array) && row.size == 4 ? [row[0], row[1], :idle, row[3]] : row } : v }
  end

  # mask_kv_fields 把「键 值 键 值」形式里指定键的值换成占位符。
  def self.mask_kv_fields(*keys)
    lambda do |v|
      return v unless v.is_a?(Array)

      v.map do |row|
        next row unless row.is_a?(Array)

        out = row.dup
        out.each_with_index { |cell, i| out[i + 1] = :masked if keys.include?(cell) && i + 1 < out.size }
        out
      end
    end
  end

  # record 用于比对不是「同一条命令的两个结果」的场合。
  def record(group, name, passed, expected, actual, note = nil)
    @results << Result.new(group: group, name: name, passed: passed,
                           expected: expected.to_s, actual: actual.to_s, note: note)
    passed ? log_success("[#{group}] #{name}") : log_error("[#{group}] #{name}：期望 #{expected}，实际 #{actual}")
    passed
  end

  def approx_equal?(a, b, tol)
    return a.zip(b).all? { |x, y| approx_equal?(x, y, tol) } if a.is_a?(Array) && b.is_a?(Array) && a.size == b.size
    return true if a == b

    fa = Float(a, exception: false)
    fb = Float(b, exception: false)
    return false if fa.nil? || fb.nil?

    scale = [fa.abs, fb.abs, 1.0].max
    (fa - fb).abs / scale <= tol
  end

  # seed 在两边灌入同样的数据，不参与比对。
  def seed(argv)
    invoke(@q, argv)
    invoke(@r, argv)
  end

  def reset
    invoke(@q, %w[FLUSHDB])
    invoke(@r, %w[FLUSHDB])
  end

  # 分值的字符串形态是每个客户端都要解析的东西，且 Go 的 strconv 没有
  # 一档能直接对上 Redis。这一组把边界钉死：整数 / 定点 / 科学计数的分界，
  # 指数的符号与前导零，以及 double 精度耗尽后的截断点。
  def check_score_format
    g = '分值格式'
    reset
    scores = %w[
      1 -2 100 1234567890 2147483647 3479099956230698
      4611686018427387904 -4611686018427387904 4611686018427387905
      9007199254740993 1e17 1e19 1e100 1e-7 1e-6 -0.000001
      0.1 1.5 3.14159265358979 -0 0 inf -inf 12345678901234567890
    ]
    scores.each do |v|
      invoke(@q, ['ZADD', 'sc', v, 'm'])
      invoke(@r, ['ZADD', 'sc', v, 'm'])
      diff g, %w[ZSCORE sc m], note: "写入 #{v}"
    end
    # 走 ZMSCORE / ZRANDMEMBER / ZSCAN 这几条独立的输出路径，
    # 它们曾经各自绕开了统一的格式化函数
    invoke(@q, %w[ZADD sc2 3479099956230698 geo])
    invoke(@r, %w[ZADD sc2 3479099956230698 geo])
    diff g, %w[ZMSCORE sc2 geo], note: 'ZMSCORE 走独立输出路径'
    diff g, %w[ZRANDMEMBER sc2 1 WITHSCORES], note: 'ZRANDMEMBER 走独立输出路径'
    diff g, %w[ZSCAN sc2 0], note: 'ZSCAN 走独立输出路径'
    diff g, %w[ZINCRBY sc2 1 geo]
  end

  def check_sort
    g = 'SORT'
    reset
    seed %w[RPUSH nums 3 1 2 10]
    seed %w[SADD letters c a b e d]
    seed %w[ZADD z 1 zebra 2 mango 3 apple]
    seed %w[RPUSH words banana apple cherry]
    seed %w[MSET w_a 3 w_b 1 w_c 2 w_d 5 w_e 4]
    seed %w[MSET d_1 one d_2 two d_3 three d_10 ten]

    diff g, %w[SORT nums]
    diff g, %w[SORT nums DESC]
    diff g, %w[SORT nums ALPHA], note: '字典序下 10 排在 2 前面'
    diff g, %w[SORT words], note: '非数字元素应报错'
    diff g, %w[SORT words ALPHA]
    diff g, %w[SORT letters ALPHA]
    diff g, %w[SORT z ALPHA]
    diff g, %w[SORT nosuchkey]

    # LIMIT 的负数处理不对称，两条都盯住
    diff g, %w[SORT nums LIMIT 1 2]
    diff g, %w[SORT nums LIMIT -1 2], note: 'offset 为负先夹到 0'
    diff g, %w[SORT nums LIMIT 1 -1], note: 'count 为负表示取到末尾'
    diff g, %w[SORT nums LIMIT -2 -1], note: '两个都是负数'
    diff g, %w[SORT nums LIMIT 2 0]
    diff g, %w[SORT nums LIMIT 0 100]
    diff g, %w[SORT nums LIMIT 100 1]

    diff g, %w[SORT letters BY w_*]
    diff g, %w[SORT letters BY w_* DESC]
    diff g, %w[SORT letters BY w_* ALPHA]
    invoke(@q, %w[DEL w_b])
    invoke(@r, %w[DEL w_b])
    diff g, %w[SORT letters BY w_*], note: '权重缺失按 0 计且不报错'
    seed %w[MSET w_a 1 w_b 1 w_c 1 w_d 1 w_e 1]
    diff g, %w[SORT letters BY w_*], note: '权重全相等时用元素本身定序'

    # BY 不含 * = 不排序。list 源的自然次序两边必须一致
    diff g, %w[SORT nums BY nosort]
    diff g, %w[SORT z BY nosort], note: 'zset 按 rank 序'

    diff g, %w[SORT nums GET d_*]
    diff g, %w[SORT nums GET # GET d_*]
    diff g, %w[SORT nums GET nokey_*], note: '取不到应为 nil'

    seed %w[HSET h_1 f F1 w 30]
    seed %w[HSET h_2 f F2 w 10]
    seed %w[HSET h_3 f F3 w 20]
    seed %w[HSET h_10 f F10 w 5]
    diff g, ['SORT', 'nums', 'BY', 'h_*->w']
    diff g, ['SORT', 'nums', 'GET', 'h_*->f']
    diff g, ['SORT', 'nums', 'BY', 'h_*->w', 'GET', '#', 'GET', 'h_*->f']

    seed %w[SET str v]
    diff g, %w[SORT str], note: '对 string 源应报 WRONGTYPE'

    # STORE：先比返回值，再比落地的 list 内容
    diff g, %w[SORT nums STORE dst]
    diff g, %w[LRANGE dst 0 -1]
    diff g, %w[SORT nums BY w_* GET d_* STORE dst2]
    diff g, %w[LRANGE dst2 0 -1], note: 'GET 落空在 STORE 下写空串'
    seed %w[SET pre existing]
    diff g, %w[SORT nosuchkey STORE pre], note: '空结果应删除目标'
    diff g, %w[EXISTS pre]
    diff g, %w[SORT letters BY nosort STORE dstset], note: '集合源不排序时仍须确定'
    diff g, %w[LRANGE dstset 0 -1]

    diff g, %w[SORT nums STORE_RO], note: '未知选项应报语法错误'
    diff g, %w[SORT_RO nums]
    diff g, %w[SORT_RO nums STORE dst3], note: 'SORT_RO 不接受 STORE'
  end

  def check_geo
    g = 'GEO'
    reset
    # Redis 文档里的经典样例，坐标和距离都有公开的参考值
    seed ['GEOADD', 'Sicily', '13.361389', '38.115556', 'Palermo']
    seed ['GEOADD', 'Sicily', '15.087269', '37.502669', 'Catania']
    seed ['GEOADD', 'Sicily', '12.758489', '38.788135', 'edge']

    # 底层就是 zset：score 必须逐位一致，否则后面全是连锁错误
    diff g, %w[ZSCORE Sicily Palermo], note: '52 位 geohash 编码必须逐位一致'
    diff g, %w[ZSCORE Sicily Catania]
    diff g, %w[ZRANGE Sicily 0 -1 WITHSCORES]
    diff g, %w[TYPE Sicily], note: 'GEO 没有独立类型，就是 zset'
    diff g, %w[ZCARD Sicily]

    diff g, %w[GEOPOS Sicily Palermo Catania nosuchmember]
    diff g, %w[GEOHASH Sicily Palermo Catania]
    diff g, %w[GEOHASH Sicily nosuchmember]
    diff g, %w[GEODIST Sicily Palermo Catania], note: '默认单位是米'
    diff g, %w[GEODIST Sicily Palermo Catania km]
    diff g, %w[GEODIST Sicily Palermo Catania mi]
    diff g, %w[GEODIST Sicily Palermo Catania ft]
    diff g, %w[GEODIST Sicily Palermo nosuchmember]
    diff g, %w[GEODIST Sicily Palermo Catania parsec], note: '非法单位'
    diff g, %w[GEODIST Sicily Palermo Palermo], note: '同点距离应为 0'

    diff g, %w[GEOADD Sicily NX 13.361389 38.115556 Palermo]
    diff g, %w[GEOADD Sicily XX CH 13.5 38.2 Palermo]
    diff g, %w[GEOADD Sicily XX 1 1 nosuchmember]
    diff g, %w[GEOADD Sicily NX XX 1 1 x], note: 'NX 与 XX 互斥'
    diff g, %w[GEOADD Sicily 200 38 bad], note: '经度越界'
    diff g, %w[GEOADD Sicily 13 90 bad], note: '纬度越界（GEO 上限 85.05）'

    reset
    seed ['GEOADD', 'Sicily', '13.361389', '38.115556', 'Palermo']
    seed ['GEOADD', 'Sicily', '15.087269', '37.502669', 'Catania']
    seed ['GEOADD', 'Sicily', '12.758489', '38.788135', 'edge']

    # 搜索：半径刚好卡在边界上的几档最容易暴露格子覆盖不足
    %w[1 50 100 150 200 500].each do |r|
      diff g, ['GEOSEARCH', 'Sicily', 'FROMLONLAT', '15', '37', 'BYRADIUS', r, 'km', 'ASC']
    end
    diff g, %w[GEOSEARCH Sicily FROMLONLAT 15 37 BYRADIUS 200 km ASC WITHCOORD WITHDIST WITHHASH]
    diff g, %w[GEOSEARCH Sicily FROMLONLAT 15 37 BYRADIUS 200 km DESC]
    diff g, %w[GEOSEARCH Sicily FROMLONLAT 15 37 BYRADIUS 200 km ASC COUNT 1]
    diff g, %w[GEOSEARCH Sicily FROMMEMBER Palermo BYRADIUS 200 km ASC WITHDIST]
    diff g, %w[GEOSEARCH Sicily FROMMEMBER nosuchmember BYRADIUS 200 km]
    diff g, %w[GEOSEARCH Sicily FROMLONLAT 15 37 BYBOX 400 400 km ASC]
    diff g, %w[GEOSEARCH Sicily FROMLONLAT 15 37 BYBOX 400 400 km ASC WITHDIST WITHCOORD]
    diff g, %w[GEOSEARCH Sicily FROMLONLAT 15 37 BYBOX 1 1 km ASC]
    diff g, %w[GEOSEARCH Sicily FROMLONLAT 15 37 BYRADIUS 200 km COUNT 0], note: 'COUNT 必须为正'
    diff g, %w[GEOSEARCH nosuchkey FROMLONLAT 15 37 BYRADIUS 200 km]

    diff g, %w[GEORADIUS Sicily 15 37 200 km ASC]
    diff g, %w[GEORADIUS Sicily 15 37 200 km ASC WITHDIST WITHCOORD]
    diff g, %w[GEORADIUS_RO Sicily 15 37 200 km ASC]
    diff g, %w[GEORADIUSBYMEMBER Sicily Palermo 200 km ASC]
    diff g, %w[GEORADIUSBYMEMBER_RO Sicily Palermo 200 km ASC WITHDIST]
    diff g, %w[GEORADIUS Sicily 15 37 200 km WITHDIST STORE dst], note: 'STORE 与 WITH* 互斥'

    diff g, %w[GEOSEARCHSTORE gdst Sicily FROMLONLAT 15 37 BYRADIUS 200 km ASC]
    diff g, %w[ZRANGE gdst 0 -1 WITHSCORES], note: '默认存 geohash 分值'
    diff g, %w[GEOSEARCHSTORE gdst2 Sicily FROMLONLAT 15 37 BYRADIUS 200 km ASC STOREDIST]
    diff_approx g, %w[ZRANGE gdst2 0 -1 WITHSCORES], note: 'STOREDIST 改存距离'
    diff g, %w[GEOSEARCHSTORE gdst3 nosuchkey FROMLONLAT 15 37 BYRADIUS 1 km]
    diff g, %w[EXISTS gdst3], note: '空结果应删除目标'
    diff g, %w[GEORADIUS Sicily 15 37 200 km STORE gdst4]
    diff g, %w[ZRANGE gdst4 0 -1 WITHSCORES]
    diff g, %w[GEORADIUS Sicily 15 37 200 km STOREDIST gdst5]
    diff_approx g, %w[ZRANGE gdst5 0 -1 WITHSCORES]

    seed %w[SET notzset v]
    diff g, %w[GEOADD notzset 13 38 x], note: '类型错误'
    diff g, %w[GEOPOS notzset x]
    diff g, %w[GEODIST notzset a b]

    # 高纬度与跨经度 180 度是格子邻域最容易算错的地方
    reset
    seed ['GEOADD', 'polar', '0', '84', 'north']
    seed ['GEOADD', 'polar', '10', '84.5', 'north2']
    seed ['GEOADD', 'polar', '179.9', '0', 'east']
    seed ['GEOADD', 'polar', '-179.9', '0', 'west']
    diff g, %w[GEOSEARCH polar FROMLONLAT 0 84 BYRADIUS 500 km ASC]
    diff g, %w[GEOSEARCH polar FROMLONLAT 180 0 BYRADIUS 100 km ASC], note: '跨 ±180 经线'
    diff g, %w[GEOSEARCH polar FROMLONLAT -180 0 BYRADIUS 100 km ASC]
    diff g, %w[GEODIST polar east west km]
  end

  def check_lua
    g = 'Lua'
    reset

    # Lua → RESP 的类型映射。每条都反直觉过一次：数字截断成整数、
    # false 变成 nil、true 变成 1、表遇到第一个 nil 就截断。
    {
      'return 1' => '整数',
      'return 3.9' => '小数截断成整数',
      'return -3.9' => '负数向零截断',
      "return 'hello'" => '字符串',
      'return true' => 'true → 1',
      'return false' => 'false → nil',
      'return nil' => 'nil',
      'return {1,2,3}' => '数组',
      "return {1,'two',3}" => '混合数组',
      'return {1,nil,3}' => '遇到 nil 截断',
      'return {}' => '空表',
      "return {err='My Error'}" => 'err 字段变成错误回复',
      "return {ok='FINE'}" => 'ok 字段变成状态回复',
      'return {1,2,{3,4}}' => '嵌套数组',
      'return redis.error_reply("bad")' => 'error_reply',
      'return redis.status_reply("GOOD")' => 'status_reply',
      'return redis.sha1hex("")' => 'sha1hex',
      'return #KEYS' => 'KEYS 长度',
      'return {KEYS[1],KEYS[2],ARGV[1]}' => 'KEYS/ARGV 传参'
    }.each do |script, note|
      diff g, ['EVAL', script, '2', 'k1', 'k2', 'a1'], note: note
    end

    # RESP → Lua 的类型映射
    reset
    seed %w[SET str hello]
    seed %w[RPUSH lst a b c]
    seed %w[HSET h f v]
    {
      "return redis.call('GET','str')" => 'bulk → string',
      "return redis.call('GET','nosuchkey')" => 'nil → false → nil',
      "if redis.call('GET','nosuchkey') == false then return 'was-false' else return 'not-false' end" =>
        '不存在的 key 在 Lua 里是 false 而非 nil',
      "return redis.call('EXISTS','str')" => 'integer',
      "return redis.call('LRANGE','lst',0,-1)" => 'array → table',
      "return redis.call('SET','x','y')" => 'status → {ok=...}',
      "return redis.call('SET','x','y')['ok']" => '状态回复的 ok 字段',
      "return type(redis.call('INCR','ctr'))" => 'integer 在 Lua 里是 number',
      "return redis.call('HGETALL','h')" => 'HGETALL 扁平数组',
      "local ok = redis.call('TYPE','str') return ok['ok']" => 'TYPE 返回状态回复'
    }.each do |script, note|
      diff g, ['EVAL', script, '0'], note: note
    end

    # 错误处理：call 抛出、pcall 返回错误表
    reset
    seed %w[RPUSH mylist a]
    diff g, ['EVAL', "return redis.call('GET','mylist')", '0'],
         note: 'call 遇错应把 WRONGTYPE 原样透出'
    diff g, ['EVAL', "local ok, e = pcall(function() return redis.call('GET','mylist') end) return 'survived'", '0'],
         note: 'pcall 可捕获 call 抛出的错误'
    diff g, ['EVAL', "local r = redis.pcall('GET','mylist') if r.err then return 'got-err' end return 'no-err'", '0'],
         note: 'redis.pcall 返回 err 表而不抛出'
    diff g, ['EVAL', "return redis.call('NOSUCHCOMMAND')", '0'], note: '未知命令'
    diff g, ['EVAL', "return redis.call('GET')", '0'], note: '参数个数不对'
    # 编译错误只比对前缀：gopher-lua 与 Lua 5.1 是两套语法分析器，
    # "'=' expected near 'is'" 这类具体措辞对不齐，除非把 Lua 的
    # parser 整个移植过来。客户端能识别的部分（错误码与 user_script:行号）一致即可。
    qv, rv = exec_both(['EVAL', 'this is not lua', '0'])
    prefix = 'ERROR: ERR Error compiling script (new function): user_script:1'
    record(g, 'EVAL 语法错误的前缀一致',
           qv.to_s.start_with?(prefix) && rv.to_s.start_with?(prefix),
           rv.inspect, qv.inspect, '具体措辞取决于各自的 Lua 分析器，只比对前缀')
    # 编译产物是缓存复用的，反复执行同一份源码必须每次都得到同样的结果，
    # 而不是第一次对、之后拿到脏的解释器状态。语法错的脚本同样要每次都报错，
    # 不能第一次报错、第二次因为缓存了个空 proto 就静默通过。
    3.times do |i|
      diff g, ['EVAL', 'return 42', '0'], note: "同一脚本第 #{i + 1} 次执行"
    end
    3.times do |i|
      qv, rv = exec_both(['EVAL', 'this is not lua', '0'])
      record(g, "语法错的脚本第 #{i + 1} 次仍报错",
             qv.to_s.start_with?('ERROR: ERR') && rv.to_s.start_with?('ERROR: ERR'),
             rv.inspect, qv.inspect)
    end
    # 脚本里带局部状态：复用解释器不能把上一次的值带过来
    3.times do |i|
      diff g, ['EVAL', 'local n = (n or 0) + 1 return n', '0'],
           note: "局部变量不跨次累积（第 #{i + 1} 次）"
    end

    # SHA 执行走的是同一份缓存条目。两边都要先 LOAD，否则比的是
    # 「qlite 有缓存 vs Redis 没有」，那只能测出 NOSCRIPT。
    diff g, ['SCRIPT', 'LOAD', 'return 7'], note: '两边都加载，SHA 应相同'
    sha = 'd2c7f0d6b7c50a1b0e6de9c1d10dcd1e0c0f9ecc'
    qv, _rv = exec_both(['SCRIPT', 'LOAD', 'return 7'])
    sha = qv.to_s if qv.to_s =~ /\A[0-9a-f]{40}\z/
    diff g, ['EVALSHA', sha, '0'], note: 'SCRIPT LOAD 后 EVALSHA'
    diff g, ['EVALSHA', sha, '0'], note: 'EVALSHA 重复执行（走编译缓存）'
    diff g, ['EVALSHA', sha.upcase, '0'], note: 'SHA 大小写不敏感'

    diff g, ['EVAL', 'return 1', '-1'], note: 'numkeys 为负'
    diff g, ['EVAL', 'return 1', '5', 'k'], note: 'numkeys 超过实际参数个数'
    diff g, ['EVAL', 'x = 1 return x', '0'], note: '禁止创建全局变量'
    diff g, ['EVAL', 'return undefined_global', '0'], note: '禁止读取未定义的全局变量'

    # 沙箱：这些库不该存在
    %w[os io debug package require dofile loadfile].each do |name|
      diff g, ['EVAL', "if #{name} then return 'exposed' end return 'sandboxed'", '0'],
           note: "#{name} 不应暴露给脚本"
    end

    # 脚本里的写：这是复制正确性的关键路径
    reset
    diff g, ['EVAL', "redis.call('SET',KEYS[1],ARGV[1]) return redis.call('GET',KEYS[1])", '1', 'wk', 'wv']
    diff g, %w[GET wk]
    diff g, ['EVAL', "for i=1,10 do redis.call('RPUSH',KEYS[1],i) end return redis.call('LLEN',KEYS[1])", '1', 'wl']
    diff g, %w[LRANGE wl 0 -1]
    diff g, ['EVAL', "redis.call('SET',KEYS[1],'v') redis.call('EXPIRE',KEYS[1],100) return redis.call('TTL',KEYS[1])", '1', 'wt']

    # 脚本内的阻塞命令必须退化成非阻塞，且空手而归时在 Lua 里是 false。
    # 脚本执行期间持着屏障写锁，真阻塞下去就是把整个租户挂死。
    reset
    diff g, ['EVAL', "local v = redis.call('BLPOP', KEYS[1], 0) if v == false then return 'nil' end return 'got'",
             '1', 'emptylist'], note: '空列表上的 BLPOP 应立刻返回 false'
    seed %w[RPUSH haslist x]
    diff g, ['EVAL', "local v = redis.call('BLPOP', KEYS[1], 0) return v", '1', 'haslist'],
         note: '有数据时 BLPOP 正常返回'
    diff g, ['EVAL', "local v = redis.call('BRPOPLPUSH', KEYS[1], KEYS[2], 0) if v == false then return 'nil' end return v",
             '2', 'emptylist', 'dst'], note: 'BRPOPLPUSH 同理'

    # 数字参数转字符串：Lua 侧不走「整数优先」，1e15 会变成 "1e+15"
    diff g, ['EVAL', "redis.call('SET',KEYS[1],5) return redis.call('GET',KEYS[1])", '1', 'n1'],
         note: '小整数'
    diff g, ['EVAL', "redis.call('SET',KEYS[1],1000000000000000) return redis.call('GET',KEYS[1])", '1', 'n2'],
         note: '大整数在 Lua 侧转成科学计数法'
    diff g, ['EVAL', "redis.call('SET',KEYS[1],3.5) return redis.call('GET',KEYS[1])", '1', 'n3'],
         note: '小数'

    # SCRIPT LOAD / EXISTS / EVALSHA
    reset
    sha = invoke(@q, ['SCRIPT', 'LOAD', 'return 42'])
    rsha = invoke(@r, ['SCRIPT', 'LOAD', 'return 42'])
    record(g, 'SCRIPT LOAD 返回同样的 SHA1', sha == rsha, rsha.inspect, sha.inspect)
    diff g, ['EVALSHA', rsha, '0']
    diff g, ['SCRIPT', 'EXISTS', rsha]
    diff g, ['SCRIPT', 'EXISTS', '0000000000000000000000000000000000000000']
    diff g, ['SCRIPT', 'EXISTS', rsha, '0000000000000000000000000000000000000000']
    diff g, ['EVALSHA', '0000000000000000000000000000000000000000', '0'], note: '未加载应返回 NOSCRIPT'
    # EVAL 过的脚本应自动进缓存
    invoke(@q, ['EVAL', 'return 4321', '0'])
    invoke(@r, ['EVAL', 'return 4321', '0'])
    auto_sha = Digest::SHA1.hexdigest('return 4321')
    diff g, ['EVALSHA', auto_sha, '0'], note: 'EVAL 执行过的脚本可直接 EVALSHA'
    diff g, ['SCRIPT', 'FLUSH']
    diff g, ['SCRIPT', 'EXISTS', rsha], note: 'FLUSH 后应全部失效'
    diff g, ['SCRIPT', 'BADSUBCOMMAND']

    # 只读脚本
    reset
    seed %w[SET rk rv]
    diff g, ['EVAL_RO', "return redis.call('GET',KEYS[1])", '1', 'rk']
    diff g, ['EVAL_RO', "return redis.call('SET',KEYS[1],'x')", '1', 'rk'], note: '只读脚本禁止写'
    ro_sha = invoke(@r, ['SCRIPT', 'LOAD', "return redis.call('GET',KEYS[1])"])
    invoke(@q, ['SCRIPT', 'LOAD', "return redis.call('GET',KEYS[1])"])
    diff g, ['EVALSHA_RO', ro_sha, '1', 'rk']

    # 脚本内禁止的命令
    ["return redis.call('SUBSCRIBE','ch')",
     "return redis.call('MULTI')",
     "return redis.call('EVAL','return 1','0')"].each do |script|
      diff g, ['EVAL', script, '0'], note: '脚本内禁用的命令'
    end

    # cjson
    diff g, ['EVAL', "return cjson.encode({1,2,3})", '0']
    diff g, ['EVAL', "return cjson.encode({foo='bar'})", '0']
    diff g, ['EVAL', "return tostring(cjson.decode('[1,2,3]')[2])", '0']
    diff g, ['EVAL', "return cjson.decode('{\"a\":\"b\"}')['a']", '0']
    diff g, ['EVAL', "return cjson.encode(cjson.decode('{\"n\":1.5}'))", '0']

    # 一个真实的限流脚本：这类原子 check-and-set 正是 Lua 存在的理由
    reset
    limiter = <<~LUA
      local current = redis.call('INCR', KEYS[1])
      if current == 1 then
        redis.call('EXPIRE', KEYS[1], ARGV[1])
      end
      if current > tonumber(ARGV[2]) then
        return 0
      end
      return 1
    LUA
    5.times { |i| diff g, ['EVAL', limiter, '1', 'rate', '60', '3'], note: "限流脚本第 #{i + 1} 次" }
    diff g, %w[GET rate]
    diff g, %w[TTL rate]
  end

  def check_stream
    g = 'Stream'
    reset
    # 用显式 ID，两边才有可比性（`*` 取当前时间，必然不同）
    seed %w[XADD st 1-1 alpha 1 bravo 2 charlie 3 delta 4 echo 5]
    seed %w[XADD st 2-1 f v]
    seed %w[XADD st 10-1 x y]

    # 字段顺序：这里曾经用 map 存字段，同一条记录连续读会出现不同顺序
    5.times { |i| diff g, %w[XRANGE st - +], note: "字段与条目顺序第 #{i + 1} 次读取应完全一致" }

    diff g, %w[XLEN st]
    diff g, %w[XRANGE st - + COUNT 2]
    diff g, %w[XREVRANGE st + -], note: 'XREVRANGE 的参数顺序与 XRANGE 相反'
    diff g, %w[XREVRANGE st + - COUNT 1]
    # ID 的数值序与字典序相反：10-1 必须排在 2-1 之后
    diff g, %w[XRANGE st 2 10], note: '10-1 数值上大于 2-1，按字符串比会排错'
    diff g, %w[XRANGE st 2-1 2-1]
    diff g, ['XRANGE', 'st', '(1-1', '+'], note: '开区间起点'
    diff g, ['XRANGE', 'st', '-', '(10-1'], note: '开区间终点'
    diff g, %w[XRANGE st 1 1], note: '省略序号时起点补 0、终点补最大值'
    diff g, %w[XRANGE nosuchkey - +]
    diff g, %w[XRANGE st bad-id +], note: '非法 ID'

    diff g, %w[XADD st 1-1 a b], note: 'ID 不大于当前最大值应报错'
    diff g, %w[XADD st 0-0 a b], note: '0-0 应被拒绝'
    diff g, %w[XADD st 11-* a b], note: 'ms-* 自动补序号'
    diff g, %w[XADD st 11-* c d]
    diff g, %w[XRANGE st 11 11]
    diff g, %w[XADD nosuchstream NOMKSTREAM 1-1 a b], note: 'NOMKSTREAM 不建流'
    diff g, %w[EXISTS nosuchstream]

    diff g, %w[XREAD COUNT 2 STREAMS st 0]
    diff g, %w[XREAD STREAMS st 10-1], note: '读取指定 ID 之后的记录'
    diff g, %w[XREAD STREAMS st 99999], note: '没有更新时返回 nil'
    diff g, %w[XREAD STREAMS st nosuchkey 0 0]

    diff g, %w[XDEL st 2-1]
    diff g, %w[XLEN st]
    diff g, %w[XDEL st 2-1], note: '重复删除返回 0'
    diff g, %w[XRANGE st - +]

    reset
    1.upto(10) { |i| seed ['XADD', 'tr', "#{i}-1", 'v', i.to_s] }
    diff g, %w[XTRIM tr MAXLEN 5]
    diff g, %w[XRANGE tr - +]
    diff g, %w[XTRIM tr MINID 8]
    diff g, %w[XRANGE tr - +]
    diff g, %w[XADD tr MAXLEN 2 20-1 v x]
    diff g, %w[XLEN tr]

    # XSETID 与 XADD 自动 ID 的交互：删掉末条后 ID 不能回退
    reset
    seed %w[XADD si 100-1 a b]
    seed %w[XADD si 200-1 c d]
    diff g, %w[XDEL si 200-1]
    diff g, %w[XADD si 150-1 e f], note: '删掉末条后仍不能用更小的 ID'
    diff g, %w[XSETID si 500-5]
    diff g, %w[XADD si 300-1 g h], note: 'XSETID 之后更小的 ID 也要被拒'
    diff g, %w[XSETID si 1-1], note: 'XSETID 不能小于现存最大条目'
    diff g, %w[XSETID nosuchkey 1-1]

    seed %w[SET notstream v]
    diff g, %w[XADD notstream 1-1 a b], note: '类型错误'
    diff g, %w[XLEN notstream]
    diff g, %w[XRANGE notstream - +]
  end

  def check_stream_groups
    g = '消费组'
    reset
    1.upto(5) { |i| seed ['XADD', 'mq', "#{i}-1", 'job', i.to_s] }

    diff g, %w[XGROUP CREATE mq grp 0]
    diff g, %w[XGROUP CREATE mq grp 0], note: '重复创建应报 BUSYGROUP'
    diff g, %w[XGROUP CREATE nosuchkey grp 0], note: '流不存在且无 MKSTREAM'
    diff g, %w[XGROUP CREATE newstream grp 0 MKSTREAM]
    diff g, %w[EXISTS newstream]
    diff g, %w[XINFO GROUPS mq]

    # `>` 取新消息并挂进 PEL
    diff g, %w[XREADGROUP GROUP grp alice COUNT 2 STREAMS mq >]
    diff g, %w[XPENDING mq grp], note: '汇总形式'
    diff g, %w[XREADGROUP GROUP grp bob COUNT 2 STREAMS mq >]
    diff g, %w[XPENDING mq grp]
    diff_masked(g, %w[XPENDING mq grp - + 10], note: '明细形式', &CompatSuite.mask_pending_idle)
    diff_masked(g, %w[XPENDING mq grp - + 10 alice], note: '按消费者过滤', &CompatSuite.mask_pending_idle)
    diff_masked(g, %w[XINFO CONSUMERS mq grp], &CompatSuite.mask_kv_fields('idle', 'inactive'))

    # 给具体 ID 是重读自己的待确认历史，不动组游标
    diff g, %w[XREADGROUP GROUP grp alice STREAMS mq 0], note: '重读待确认历史'
    diff g, %w[XREADGROUP GROUP grp alice STREAMS mq 99], note: '历史读完后返回空数组而非 nil'

    diff g, %w[XACK mq grp 1-1]
    diff g, %w[XACK mq grp 1-1], note: '重复 ACK 返回 0'
    diff g, %w[XACK mq grp 99-1], note: '不存在的 ID'
    diff g, %w[XPENDING mq grp]
    diff g, %w[XREADGROUP GROUP grp alice STREAMS mq 0], note: 'ACK 之后不该再出现'

    # NOACK 不进 PEL
    diff g, %w[XREADGROUP GROUP grp carol NOACK COUNT 1 STREAMS mq >]
    diff g, %w[XPENDING mq grp - + 10 carol], note: 'NOACK 读的不进 PEL'

    diff g, %w[XGROUP CREATECONSUMER mq grp dave]
    diff g, %w[XGROUP CREATECONSUMER mq grp dave], note: '已存在返回 0'
    diff_masked(g, %w[XINFO CONSUMERS mq grp], &CompatSuite.mask_kv_fields('idle', 'inactive'))
    diff g, %w[XGROUP DELCONSUMER mq grp bob], note: '返回被删消费者名下的待确认条数'
    diff g, %w[XPENDING mq grp]

    # XCLAIM：min-idle-time 为 0 时立刻可认领
    reset
    1.upto(3) { |i| seed ['XADD', 'cq', "#{i}-1", 'v', i.to_s] }
    seed %w[XGROUP CREATE cq grp 0]
    seed %w[XREADGROUP GROUP grp worker1 COUNT 3 STREAMS cq >]
    diff g, %w[XCLAIM cq grp worker2 0 1-1]
    diff_masked(g, %w[XPENDING cq grp - + 10], &CompatSuite.mask_pending_idle)
    diff g, %w[XCLAIM cq grp worker2 0 2-1 JUSTID], note: 'JUSTID 只返回 ID 且不增加投递次数'
    diff_masked(g, %w[XPENDING cq grp - + 10 worker2], &CompatSuite.mask_pending_idle)
    diff g, %w[XCLAIM cq grp worker2 999999 3-1], note: 'idle 不足应认领不到'
    diff g, %w[XCLAIM cq grp worker2 0 99-1], note: '不在 PEL 且不存在的 ID'
    diff g, %w[XCLAIM cq grp worker3 0 1-1 RETRYCOUNT 42]
    diff_masked(g, %w[XPENDING cq grp - + 10 worker3], &CompatSuite.mask_pending_idle)

    diff g, %w[XAUTOCLAIM cq grp worker9 0 0]
    diff_masked(g, %w[XPENDING cq grp - + 10 worker9], &CompatSuite.mask_pending_idle)
    diff g, %w[XAUTOCLAIM cq grp worker9 0 0 COUNT 1]
    diff g, %w[XAUTOCLAIM cq grp worker9 0 0 JUSTID]

    # 被删掉的记录不该永远卡在 PEL 里
    reset
    seed %w[XADD dq 1-1 a b]
    seed %w[XADD dq 2-1 c d]
    seed %w[XGROUP CREATE dq grp 0]
    seed %w[XREADGROUP GROUP grp w COUNT 2 STREAMS dq >]
    seed %w[XDEL dq 1-1]
    diff g, %w[XAUTOCLAIM dq grp w2 0 0], note: '第三个返回值是已删除的 ID'
    diff g, %w[XPENDING dq grp]

    diff g, %w[XGROUP DESTROY dq grp]
    diff g, %w[XGROUP DESTROY dq grp], note: '重复销毁返回 0'
    diff g, %w[XREADGROUP GROUP grp w STREAMS dq >], note: '组已销毁应报 NOGROUP'
    diff g, %w[XPENDING dq grp]
    diff g, %w[XACK dq grp 1-1], note: '组不存在时 XACK 返回 0'

    # XGROUP SETID 重置游标后可以重新消费
    reset
    1.upto(3) { |i| seed ['XADD', 'rq', "#{i}-1", 'v', i.to_s] }
    seed %w[XGROUP CREATE rq grp $]
    diff g, %w[XREADGROUP GROUP grp w STREAMS rq >], note: '$ 建组只收新消息'
    diff g, %w[XGROUP SETID rq grp 0]
    diff g, %w[XREADGROUP GROUP grp w COUNT 10 STREAMS rq >]
    diff g, %w[XINFO GROUPS rq]
  end

  def check_object
    g = 'OBJECT'
    reset
    seed %w[SET s_int 12345]
    seed %w[SET s_neg -9999]
    seed ['SET', 's_zeropad', '007']
    seed %w[SET s_short hello]
    seed ['SET', 's_44', 'x' * 44]
    seed ['SET', 's_45', 'x' * 45]
    diff g, %w[OBJECT ENCODING s_int]
    diff g, %w[OBJECT ENCODING s_neg]
    diff g, %w[OBJECT ENCODING s_zeropad], note: '前导零不按整数编码'
    diff g, %w[OBJECT ENCODING s_short]
    diff g, %w[OBJECT ENCODING s_44], note: 'embstr 与 raw 的分界在 44 字节'
    diff g, %w[OBJECT ENCODING s_45]

    seed %w[RPUSH l_small a b c]
    seed ['RPUSH', 'l_long', 'y' * 100]
    diff g, %w[OBJECT ENCODING l_small]
    diff g, %w[OBJECT ENCODING l_long], note: '单元素超 64 字节即转 quicklist'

    seed %w[SADD set_int 1 2 3]
    seed %w[SADD set_str a b c]
    seed ['SADD', 'set_long', 'z' * 100]
    diff g, %w[OBJECT ENCODING set_int]
    diff g, %w[OBJECT ENCODING set_str]
    diff g, %w[OBJECT ENCODING set_long]
    200.times { |i| seed ['SADD', 'set_big', "m#{i}"] }
    diff g, %w[OBJECT ENCODING set_big], note: '超 128 成员转 hashtable'

    seed %w[HSET h_small f v]
    seed ['HSET', 'h_long', 'f', 'w' * 100]
    diff g, %w[OBJECT ENCODING h_small]
    diff g, %w[OBJECT ENCODING h_long], note: '值超 64 字节即转 hashtable'

    seed %w[ZADD z_small 1 a]
    diff g, %w[OBJECT ENCODING z_small]
    200.times { |i| seed ['ZADD', 'z_big', i.to_s, "m#{i}"] }
    diff g, %w[OBJECT ENCODING z_big], note: '超 128 成员转 skiplist'

    seed %w[XADD st_obj 1-1 f v]
    diff g, %w[OBJECT ENCODING st_obj]

    diff g, %w[OBJECT ENCODING nosuchkey]
    diff g, %w[OBJECT REFCOUNT s_short]
    diff g, %w[OBJECT REFCOUNT nosuchkey]
    diff g, %w[OBJECT FREQ s_short], note: '非 LFU 策略下应报错'
    diff g, %w[OBJECT NOSUCHSUB s_short]
    diff g, %w[OBJECT ENCODING]
    # IDLETIME 是时间量，只断言类型与非负
    qv = invoke(@q, %w[OBJECT IDLETIME s_short])
    rv = invoke(@r, %w[OBJECT IDLETIME s_short])
    record(g, 'OBJECT IDLETIME 返回非负整数',
           qv.is_a?(Integer) && qv >= 0 && rv.is_a?(Integer) && rv >= 0,
           "非负整数（Redis=#{rv}）", qv.inspect, '具体数值取决于经过的时间')
  end

  def check_dump_restore
    g = 'DUMP/RESTORE'
    reset
    # DUMP 的载荷格式是各自私有的，不能跨实现比对；这里验证的是
    # 「同一实现内 DUMP 再 RESTORE 必须完全还原」，两边各自跑同一套流程。
    seed %w[SET d_str hello]
    seed %w[RPUSH d_list a b c]
    seed %w[SADD d_set x y z]
    seed %w[HSET d_hash f1 v1 f2 v2]
    seed %w[ZADD d_zset 1 a 2 b]
    seed %w[XADD d_stream 1-1 alpha 1 bravo 2]
    seed %w[XADD d_stream 2-1 charlie 3]

    # SMEMBERS 与 HGETALL 的返回顺序在 Redis 里是「未指定」的：小集合走
    # listpack 恰好保持插入序，我们用 Go map 则是随机序。这不是 DUMP 的问题，
    # 是两种存储的固有差异（README 有记录），因此这两条按无序集合比较。
    unordered = %w[d_set d_hash]
    {
      'd_str' => %w[GET restored],
      'd_list' => %w[LRANGE restored 0 -1],
      'd_set' => %w[SMEMBERS restored],
      'd_hash' => %w[HGETALL restored],
      'd_zset' => %w[ZRANGE restored 0 -1 WITHSCORES],
      'd_stream' => %w[XRANGE restored - +]
    }.each do |src, verify|
      [@q, @r].each do |client|
        payload = client.call(['DUMP', src])
        client.call(%w[DEL restored])
        client.call(['RESTORE', 'restored', '0', payload])
      end
      if unordered.include?(src)
        qa = invoke(@q, verify)
        ra = invoke(@r, verify)
        record(g, "#{verify.first} restored（无序比较）", qa.sort == ra.sort, ra.sort.inspect, qa.sort.inspect,
               '返回顺序在 Redis 里本就未指定，按集合比较')
      else
        diff g, verify, note: "#{src} 转储后还原"
      end
      diff g, %w[TYPE restored]
      diff g, %w[OBJECT ENCODING restored]
    end

    # 选项与错误分支
    seed %w[SET dr_src original]
    [[@q, nil], [@r, nil]].each do |client, _|
      payload = client.call(%w[DUMP dr_src])
      client.call(%w[DEL dr_dst])
      client.call(['RESTORE', 'dr_dst', '0', payload])
      # 已存在且未给 REPLACE
      begin
        client.call(['RESTORE', 'dr_dst', '0', payload])
      rescue Redis::CommandError
        # 预期报错，下面统一比对
      end
    end
    qv, rv = exec_both(%w[GET dr_dst])
    record(g, 'RESTORE 到已存在的 key 不覆盖', qv == rv && qv == 'original', rv.inspect, qv.inspect)

    [[@q], [@r]].each do |(client)|
      payload = client.call(%w[DUMP dr_src])
      client.call(['RESTORE', 'dr_dst', '0', payload, 'REPLACE'])
      client.call(['RESTORE', 'dr_ttl', '100000', payload, 'REPLACE'])
    end
    diff g, %w[GET dr_dst], note: 'REPLACE 允许覆盖'
    qt = invoke(@q, %w[PTTL dr_ttl])
    rt = invoke(@r, %w[PTTL dr_ttl])
    record(g, 'RESTORE 的 TTL 生效', qt.is_a?(Integer) && qt > 90_000 && rt.is_a?(Integer) && rt > 90_000,
           "> 90000（Redis=#{rt}）", qt.inspect)

    diff g, %w[DUMP nosuchkey]
    diff g, ['RESTORE', 'bad_dst', '0', 'not-a-valid-payload'], note: '载荷损坏应报校验错误'
    diff g, ['RESTORE', 'bad_dst', '-1', 'x'], note: 'TTL 为负'
  end

  # RESP3 必须比对**原始字节**：客户端库会把 map / set / double 都还原成
  # 普通的 Ruby 对象，类型差异在那一层已经看不见了。而类型正是 RESP3 的全部
  # 内容——协商成功却发错类型，比不支持 RESP3 更糟，客户端会直接解析失败。
  def check_resp3
    g = 'RESP3'
    setup = [
      %w[FLUSHDB],
      %w[HSET rh f1 v1], %w[SADD rs a], %w[ZADD rz 1.5 m],
      %w[SET rstr hello], %w[RPUSH rl x],
      ['GEOADD', 'rgeo', '13.361389', '38.115556', 'A'],
      %w[XADD rx 1-1 f v]
    ]
    probes = [
      %w[HGETALL rh], %w[CONFIG GET maxmemory-policy],
      %w[SMEMBERS rs], %w[SUNION rs], %w[SINTER rs], %w[SDIFF rs], %w[SPOP rs 1],
      %w[ZSCORE rz m], %w[ZMSCORE rz m nosuch], %w[ZINCRBY rz 1 m],
      %w[ZRANGE rz 0 -1 WITHSCORES], %w[ZPOPMIN rz],
      %w[GET nokey], %w[MGET rstr nokey], %w[LPOP nolist],
      %w[GEOPOS rgeo A], %w[XINFO STREAM rx],
      %w[HRANDFIELD rh 1 WITHVALUES],
      %w[EXISTS rstr], %w[SISMEMBER rs a], %w[TYPE rstr], %w[INCRBYFLOAT rnum 1.5],
      %w[LRANGE rl 0 -1], %w[TTL rstr]
    ]

    [2, 3].each do |proto|
      qraw = raw_session(REDIS_ADDR, REDIS_PORT, proto, setup, probes,
                         auth: [INSTANCE_ID, PASSWORD])
      rraw = raw_session('127.0.0.1', REAL_REDIS_PORT, proto, setup, probes)
      probes.each do |cmd|
        label = cmd.join(' ')
        q = qraw[label]
        r = rraw[label]
        record(g, "RESP#{proto} #{label}", q == r, r.inspect, q.inspect,
               '按原始字节比对，类型标记不能有差异')
      end
    end
  end

  # 字典序区间的端点语法（[x / (x / - / +）与分值区间完全不同，
  # 且只在成员分值相同时才有意义。这组把边界钉死。
  def check_zset_lex
    g = 'zset 字典序'
    reset
    seed %w[ZADD lex 0 a 0 b 0 c 0 d 0 e 0 f 0 g]

    diff g, %w[ZRANGEBYLEX lex - +]
    diff g, ['ZRANGEBYLEX', 'lex', '[b', '[d'], note: '闭区间'
    diff g, ['ZRANGEBYLEX', 'lex', '(b', '(d'], note: '开区间'
    diff g, ['ZRANGEBYLEX', 'lex', '[b', '(d'], note: '左闭右开'
    diff g, ['ZRANGEBYLEX', 'lex', '-', '[c']
    diff g, ['ZRANGEBYLEX', 'lex', '[c', '+']
    diff g, %w[ZRANGEBYLEX lex + -], note: '上下界反了应返回空'
    diff g, %w[ZRANGEBYLEX lex - + LIMIT 2 3]
    diff g, %w[ZRANGEBYLEX lex - + LIMIT 2 -1], note: 'count 为负取到末尾'
    diff g, %w[ZRANGEBYLEX lex - + LIMIT 100 3]
    diff g, %w[ZRANGEBYLEX lex b d], note: '裸成员名不是合法端点'
    diff g, %w[ZRANGEBYLEX nosuchkey - +]

    diff g, %w[ZREVRANGEBYLEX lex + -], note: '倒序的参数顺序相反'
    diff g, ['ZREVRANGEBYLEX', 'lex', '[d', '[b']
    diff g, %w[ZREVRANGEBYLEX lex + - LIMIT 1 2]

    diff g, %w[ZLEXCOUNT lex - +]
    diff g, ['ZLEXCOUNT', 'lex', '[b', '[d']
    diff g, ['ZLEXCOUNT', 'lex', '(a', '(g']
    diff g, %w[ZLEXCOUNT nosuchkey - +]

    diff g, ['ZREMRANGEBYLEX', 'lex', '[b', '[c']
    diff g, %w[ZRANGEBYLEX lex - +]
    diff g, %w[ZREMRANGEBYLEX lex - +]
    diff g, %w[EXISTS lex], note: '删空后 key 应消失'

    seed %w[SET notzset v]
    diff g, %w[ZRANGEBYLEX notzset - +]
  end

  def check_zset_ops
    g = 'zset 集合运算'
    reset
    seed %w[ZADD z1 1 a 2 b 3 c]
    seed %w[ZADD z2 10 b 20 c 30 d]
    seed %w[SADD s1 b c e]

    %w[ZUNION ZINTER ZDIFF].each do |op|
      diff g, [op, '2', 'z1', 'z2']
      diff g, [op, '2', 'z1', 'z2', 'WITHSCORES']
    end
    diff g, %w[ZUNION 1 z1 WITHSCORES]
    diff g, %w[ZUNION 3 z1 z2 s1 WITHSCORES], note: 'set 与 zset 混用'
    diff g, %w[ZINTER 2 z1 s1 WITHSCORES]
    diff g, %w[ZDIFF 2 z1 s1 WITHSCORES]

    diff g, %w[ZUNION 2 z1 z2 WEIGHTS 2 3 WITHSCORES]
    diff g, %w[ZUNION 2 z1 z2 AGGREGATE MIN WITHSCORES]
    diff g, %w[ZUNION 2 z1 z2 AGGREGATE MAX WITHSCORES]
    diff g, %w[ZINTER 2 z1 z2 WEIGHTS 2 3 AGGREGATE MIN WITHSCORES]
    diff g, %w[ZUNION 2 z1 z2 WEIGHTS 0 0 WITHSCORES], note: '权重为 0'

    # inf 参与运算：0 × inf 与 inf + (-inf) 在 Redis 里都定义为 0，而不是 NaN
    seed %w[ZADD zinf inf a -inf b]
    diff g, %w[ZUNION 2 zinf zinf AGGREGATE SUM WITHSCORES], note: 'inf 相加'
    diff g, %w[ZUNION 1 zinf WEIGHTS 0 WITHSCORES], note: '0 乘以 inf'

    diff g, %w[ZUNION 0 z1], note: 'numkeys 为 0'
    diff g, %w[ZUNION 5 z1], note: 'numkeys 超过实际参数'
    diff g, %w[ZDIFF 2 z1 z2 WEIGHTS 1 1], note: 'ZDIFF 不支持 WEIGHTS'

    %w[ZUNIONSTORE ZINTERSTORE ZDIFFSTORE].each do |op|
      diff g, [op, 'dst', '2', 'z1', 'z2']
      diff g, %w[ZRANGE dst 0 -1 WITHSCORES]
      diff g, %w[TYPE dst]
    end
    diff g, %w[ZUNIONSTORE dst 2 z1 z2 WEIGHTS 5 1 AGGREGATE MAX]
    diff g, %w[ZRANGE dst 0 -1 WITHSCORES]
    seed %w[SET pre x]
    diff g, %w[ZINTERSTORE pre 2 z1 nosuchkey], note: '空结果应删除目标'
    diff g, %w[EXISTS pre]

    diff g, %w[ZINTERCARD 2 z1 z2]
    diff g, %w[ZINTERCARD 2 z1 z2 LIMIT 1]
    diff g, %w[ZINTERCARD 2 z1 z2 LIMIT 0], note: 'LIMIT 0 表示不限'
    diff g, %w[ZINTERCARD 1 nosuchkey]
    diff g, %w[ZINTERCARD 2 z1 z2 LIMIT -1]
    seed %w[SET notzset value]
    diff g, %w[ZINTERCARD 2 nosuchkey notzset],
         note: '空 key 不能掩盖后续 WRONGTYPE'

    # ZRANGESTORE 的三种取值方式
    reset
    seed %w[ZADD src 1 a 2 b 3 c 4 d]
    diff g, %w[ZRANGESTORE d1 src 0 -1]
    diff g, %w[ZRANGE d1 0 -1 WITHSCORES]
    diff g, %w[ZRANGESTORE d2 src 1 2]
    diff g, %w[ZRANGE d2 0 -1 WITHSCORES]
    diff g, %w[ZRANGESTORE d3 src 2 3 BYSCORE]
    diff g, %w[ZRANGE d3 0 -1 WITHSCORES]
    diff g, ['ZRANGESTORE', 'd4', 'src', '(1', '+inf', 'BYSCORE', 'LIMIT', '1', '2']
    diff g, %w[ZRANGE d4 0 -1 WITHSCORES]
    diff g, %w[ZRANGESTORE d5 src 0 -1 REV]
    diff g, %w[ZRANGE d5 0 -1 WITHSCORES]
    seed %w[ZADD lx 0 a 0 b 0 c]
    diff g, ['ZRANGESTORE', 'd6', 'lx', '[a', '[b', 'BYLEX']
    diff g, %w[ZRANGE d6 0 -1 WITHSCORES]
    diff g, %w[ZRANGESTORE d7 src 0 -1 LIMIT 0 1], note: 'LIMIT 需配合 BYSCORE/BYLEX'
    diff g, %w[ZRANGESTORE d8 nosuchkey 0 -1]
    diff g, %w[EXISTS d8]
  end

  def check_misc_commands
    g = '补齐的小命令'
    reset

    diff g, %w[LPUSHX nolist a], note: 'key 不存在时不创建'
    diff g, %w[EXISTS nolist]
    seed %w[RPUSH l seed]
    diff g, %w[LPUSHX l a b c]
    diff g, %w[LRANGE l 0 -1], note: '多值 LPUSHX 会反序出现'
    diff g, %w[RPUSHX l x y]
    diff g, %w[LRANGE l 0 -1]
    seed %w[SET notlist v]
    diff g, %w[LPUSHX notlist a]

    seed ['HSET', 'h', 'f', 'hello', 'f2', '']
    diff g, %w[HSTRLEN h f]
    diff g, %w[HSTRLEN h f2]
    diff g, %w[HSTRLEN h nosuchfield]
    diff g, %w[HSTRLEN nosuchkey f]
    diff g, %w[HSTRLEN notlist f], note: '类型错误'

    seed %w[SET str Hello_World]
    diff g, %w[SUBSTR str 0 4]
    diff g, %w[SUBSTR str -5 -1]
    diff g, %w[SUBSTR str 0 -1]
    diff g, %w[SUBSTR nosuchkey 0 -1]

    seed %w[SADD sa a b c d]
    seed %w[SADD sb b c d e]
    seed %w[SADD sc c d e f]
    diff g, %w[SINTERCARD 2 sa sb]
    diff g, %w[SINTERCARD 3 sa sb sc]
    diff g, %w[SINTERCARD 2 sa sb LIMIT 1]
    diff g, %w[SINTERCARD 2 sa sb LIMIT 0], note: 'LIMIT 0 表示不限'
    diff g, %w[SINTERCARD 1 nosuchkey]
    diff g, %w[SINTERCARD 0 sa]
    diff g, %w[SINTERCARD 2 sa sb LIMIT -1]
    # 只数不建集合、且到 LIMIT 就收手，结果必须与「先求交集再截断」完全一致。
    # 这几条覆盖 LIMIT 小于/等于/大于交集大小三种情形。
    diff g, %w[SINTERCARD 2 sa sb LIMIT 2]
    diff g, %w[SINTERCARD 2 sa sb LIMIT 3]
    diff g, %w[SINTERCARD 2 sa sb LIMIT 100]
    diff g, %w[SINTERCARD 3 sa sb nosuchkey], note: '任一为空则交集为空'
    diff g, %w[SINTERCARD 3 nosuchkey sa sb], note: '空集在最前也一样'
    diff g, %w[SINTERCARD 2 sc sa], note: '换参数顺序结果不变'
    seed %w[SET notaset v]
    diff g, %w[SINTERCARD 2 sa notaset]
    diff g, %w[SINTERCARD 2 notaset sa], note: '类型错误要先于空集判定'
    diff g, %w[SINTERCARD 2 nosuchkey notaset],
         note: '空 key 不能掩盖后续 WRONGTYPE'

    # MOVE 跨库：两侧都用 db0 → db1，再切回来核对
    reset
    seed %w[SET mv value1]
    diff g, %w[MOVE mv 1]
    diff g, %w[EXISTS mv], note: '源库应已不存在'
    diff g, %w[MOVE nosuchkey 1]
    diff g, %w[MOVE mv 0], note: '源库已无此 key'
    [@q, @r].each { |c| c.call(%w[SELECT 1]) }
    diff g, %w[GET mv], note: '目标库应有此 key'
    diff g, %w[MOVE mv 1], note: '同库搬迁应报错'
    [@q, @r].each { |c| c.call(%w[SET blocker taken]) }
    diff g, %w[MOVE mv 0]
    [@q, @r].each { |c| c.call(%w[SELECT 0]) }
    seed %w[SET blocker exists]
    [@q, @r].each { |c| c.call(%w[SELECT 1]) }
    diff g, %w[MOVE blocker 0], note: '目标库已有同名 key 时不覆盖'
    [@q, @r].each { |c| c.call(%w[SELECT 0]) }
    diff g, %w[MOVE mv 99], note: '库号越界'
  end

  def check_mpop
    g = '多键弹出'
    reset
    seed %w[RPUSH l1 a b c]
    seed %w[RPUSH l2 x y z]

    diff g, %w[LMPOP 2 nokey l1 LEFT]
    diff g, %w[LRANGE l1 0 -1]
    diff g, %w[LMPOP 2 l1 l2 LEFT COUNT 2]
    diff g, %w[LRANGE l1 0 -1]
    diff g, %w[LMPOP 2 l1 l2 RIGHT COUNT 10], note: 'count 超过长度取全部'
    diff g, %w[EXISTS l1], note: '弹空后 key 应消失'
    diff g, %w[LMPOP 2 l1 l2 LEFT], note: 'l1 已空，转向 l2'
    diff g, %w[LMPOP 1 nokey LEFT], note: '全空返回 nil'
    diff g, %w[LMPOP 0 l2 LEFT], note: 'numkeys 为 0'
    diff g, %w[LMPOP 2 l2 LEFT], note: 'numkeys 与实际不符'
    diff g, %w[LMPOP 1 l2 MIDDLE], note: '方向词非法'
    diff g, %w[LMPOP 1 l2 LEFT COUNT 0], note: 'count 必须为正'
    seed %w[SET notlist v]
    diff g, %w[LMPOP 1 notlist LEFT]

    reset
    seed %w[ZADD z1 1 a 2 b 3 c]
    seed %w[ZADD z2 10 x 20 y]
    diff g, %w[ZMPOP 2 nokey z1 MIN]
    diff g, %w[ZRANGE z1 0 -1 WITHSCORES]
    diff g, %w[ZMPOP 2 z1 z2 MAX COUNT 2]
    diff g, %w[ZRANGE z1 0 -1 WITHSCORES]
    diff g, %w[ZMPOP 2 z1 z2 MIN COUNT 10]
    diff g, %w[EXISTS z1]
    diff g, %w[ZMPOP 2 z1 z2 MIN]
    diff g, %w[ZMPOP 1 nokey MIN]
    seed %w[SET notzset v]
    diff g, %w[ZMPOP 1 notzset MIN]

    # 阻塞版：有数据时立刻返回，形态必须与非阻塞版一致
    reset
    seed %w[RPUSH bl a b c]
    seed %w[ZADD bz 1 m 2 n]
    diff g, %w[BLMPOP 0 1 bl LEFT COUNT 2]
    diff g, %w[LRANGE bl 0 -1]
    diff g, %w[BZMPOP 0 1 bz MIN]
    diff g, %w[ZRANGE bz 0 -1 WITHSCORES]
    diff g, %w[BZPOPMIN bz 0], note: '扁平三元组，不是嵌套的'
    diff g, %w[EXISTS bz]

    # 没数据时：超时应返回 nil，且真的等到了超时
    reset
    %w[BLMPOP BZMPOP].each do |cmd|
      qs = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      qv = invoke(@q, [cmd, '0.3', '1', 'nosuchkey', cmd == 'BLMPOP' ? 'LEFT' : 'MIN'])
      qe = Process.clock_gettime(Process::CLOCK_MONOTONIC) - qs
      rv = invoke(@r, [cmd, '0.3', '1', 'nosuchkey', cmd == 'BLMPOP' ? 'LEFT' : 'MIN'])
      record(g, "#{cmd} 超时返回 nil 且确实等待了", qv == rv && qe >= 0.25,
             "#{rv.inspect}，等待 >= 0.25s", "#{qv.inspect}，等待 #{qe.round(2)}s")
    end
    qs = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    qv = invoke(@q, %w[BZPOPMIN nosuchkey 0.3])
    qe = Process.clock_gettime(Process::CLOCK_MONOTONIC) - qs
    rv = invoke(@r, %w[BZPOPMIN nosuchkey 0.3])
    record(g, 'BZPOPMIN 超时返回 nil 且确实等待了', qv == rv && qe >= 0.25,
           "#{rv.inspect}，等待 >= 0.25s", "#{qv.inspect}，等待 #{qe.round(2)}s")
  end

  def check_bitfield
    g = 'BITFIELD'
    reset

    diff g, %w[BITFIELD bf SET u8 #0 255]
    diff g, %w[BITFIELD bf GET u8 #0]
    diff g, %w[BITFIELD bf INCRBY u8 #0 10], note: '默认 WRAP 回绕'
    diff g, %w[GET bf], note: '底层就是普通 string'
    diff g, %w[STRLEN bf]

    reset
    diff g, %w[BITFIELD bf SET u8 #0 250 OVERFLOW SAT INCRBY u8 #0 10], note: 'SAT 夹到上界'
    reset
    diff g, %w[BITFIELD bf SET u8 #0 250 OVERFLOW FAIL INCRBY u8 #0 10], note: 'FAIL 该项返回 nil'
    reset
    diff g, %w[BITFIELD bf SET i8 0 -128 INCRBY i8 0 -1], note: '有符号下溢回绕'
    reset
    diff g, %w[BITFIELD bf SET i8 0 -128 OVERFLOW SAT INCRBY i8 0 -1]

    # OVERFLOW 是位置相关的：只影响其后的操作
    reset
    diff g, ['BITFIELD', 'bf', 'SET', 'u8', '#0', '250', 'INCRBY', 'u8', '#0', '10',
             'OVERFLOW', 'SAT', 'SET', 'u8', '#1', '250', 'INCRBY', 'u8', '#1', '10'],
         note: 'OVERFLOW 分段切换'
    reset
    diff g, %w[BITFIELD bf INCRBY u8 #0 10 OVERFLOW SAT], note: 'OVERFLOW 在末尾对谁都不起作用'

    # 偏移单位
    reset
    diff g, ['BITFIELD', 'bf', 'SET', 'u8', '#1', '7']
    diff g, %w[BITFIELD bf GET u8 8]
    diff g, ['BITFIELD', 'bf', 'GET', 'u8', '#1']
    diff g, %w[BITFIELD bf GET u8 4], note: '跨字节边界读'
    diff g, %w[BITFIELD nobf GET u16 100], note: '未初始化的位算 0'
    diff g, %w[EXISTS nobf], note: '纯 GET 不该建 key'

    # 各种位宽与边界值
    reset
    diff g, %w[BITFIELD bf SET u1 0 1 GET u1 0]
    diff g, %w[BITFIELD bf SET i64 0 -9223372036854775808 GET i64 0]
    diff g, %w[BITFIELD bf SET u63 0 9223372036854775807 GET u63 0]
    diff g, %w[BITFIELD bf SET i64 0 9223372036854775807 INCRBY i64 0 1], note: 'i64 加法本身溢出'
    diff g, %w[BITFIELD bf SET i64 0 9223372036854775807 OVERFLOW SAT INCRBY i64 0 1]
    diff g, %w[BITFIELD bf SET i64 0 9223372036854775807 OVERFLOW FAIL INCRBY i64 0 1]
    diff g, %w[BITFIELD bf SET u3 0 9], note: 'SET 的值本身超范围也走 OVERFLOW'
    diff g, %w[BITFIELD bf OVERFLOW FAIL SET u3 0 9]

    # 错误路径
    diff g, %w[BITFIELD bf GET u64 0], note: 'u64 不支持'
    diff g, %w[BITFIELD bf GET i65 0]
    diff g, %w[BITFIELD bf GET x8 0]
    diff g, %w[BITFIELD bf GET u0 0]
    diff g, %w[BITFIELD bf GET u8 -1], note: '负偏移'
    diff g, %w[BITFIELD bf GET u8]
    diff g, %w[BITFIELD bf SET u8 0]
    diff g, %w[BITFIELD bf SET u8 0 notanumber]
    diff g, %w[BITFIELD bf OVERFLOW BOGUS GET u8 0]
    diff g, %w[BITFIELD bf BOGUS u8 0]
    diff g, %w[BITFIELD bf]
    seed %w[RPUSH notstr a]
    diff g, %w[BITFIELD notstr GET u8 0]
    diff g, %w[BITFIELD notstr SET u8 0 1]

    # BITFIELD_RO
    diff g, %w[BITFIELD_RO bf GET u8 0]
    diff g, %w[BITFIELD_RO bf GET u8 0 GET u8 8]
    diff g, %w[BITFIELD_RO bf SET u8 0 1], note: '只读版拒绝 SET'
    diff g, %w[BITFIELD_RO bf INCRBY u8 0 1]
    diff g, %w[BITFIELD_RO bf OVERFLOW SAT GET u8 0], note: '只读版也拒绝 OVERFLOW'

    # TTL 必须保住——位图常带过期
    reset
    seed %w[BITFIELD bf SET u8 0 1]
    seed %w[EXPIRE bf 100]
    seed %w[BITFIELD bf INCRBY u8 0 1]
    qttl = invoke(@q, %w[TTL bf])
    rttl = invoke(@r, %w[TTL bf])
    record(g, 'BITFIELD 原地改值应保留 TTL', qttl.to_i.positive? && (qttl.to_i - rttl.to_i).abs <= 2,
           "TTL≈#{rttl}", "TTL=#{qttl}")
  end

  def check_lcs
    g = 'LCS'
    reset
    seed %w[MSET key1 ohmytext key2 mynewtext]

    diff g, %w[LCS key1 key2]
    diff g, %w[LCS key1 key2 LEN]
    diff g, %w[LCS key1 key2 IDX]
    diff g, %w[LCS key1 key2 IDX MINMATCHLEN 4]
    diff g, %w[LCS key1 key2 IDX MINMATCHLEN 100], note: '全部被过滤，len 仍是完整长度'
    diff g, %w[LCS key1 key2 IDX WITHMATCHLEN]
    diff g, %w[LCS key1 key2 IDX MINMATCHLEN 4 WITHMATCHLEN]
    diff g, %w[LCS key2 key1], note: '交换参数，坐标应对调'

    # 边界
    diff g, %w[LCS nokey1 nokey2]
    diff g, %w[LCS nokey1 nokey2 LEN]
    diff g, %w[LCS nokey1 nokey2 IDX]
    diff g, %w[LCS key1 nokey2]
    diff g, %w[LCS key1 key1], note: '自己与自己'
    seed %w[MSET e1 '' same abcdef same2 abcdef]
    diff g, %w[LCS same same2]
    diff g, %w[LCS same same2 IDX]
    seed %w[MSET d1 abc d2 xyz]
    diff g, %w[LCS d1 d2], note: '毫无公共部分'
    diff g, %w[LCS d1 d2 IDX]
    seed %w[MSET r1 abcabcabc r2 cbacbacba]
    diff g, %w[LCS r1 r2]
    diff g, %w[LCS r1 r2 IDX WITHMATCHLEN]
    seed ['SET', 'bin1', "a\x00b\xffc"]
    seed ['SET', 'bin2', "x\x00b\xffy"]
    diff g, %w[LCS bin1 bin2], note: '二进制安全'
    diff g, %w[LCS bin1 bin2 IDX]

    # 错误路径
    diff g, %w[LCS key1 key2 LEN IDX], note: 'LEN 与 IDX 互斥'
    diff g, %w[LCS key1 key2 BOGUS]
    diff g, %w[LCS key1 key2 MINMATCHLEN]
    diff g, %w[LCS key1 key2 MINMATCHLEN abc]
    diff g, %w[LCS key1]
    seed %w[RPUSH lst a]
    diff g, %w[LCS lst key1]
    diff g, %w[LCS key1 lst]
  end

  # check_error_text 盯错误文案本身。
  #
  # 这类分歧一直没被发现，是因为过去的用例都在探"行为"，很少故意把参数写错。
  # 但真 Redis 的参数个数错误用的是**注册名**（一律小写，子命令用竖线分隔），
  # 而客户端库里按错误串做分支的并不少见，差一个大小写就会漏判。
  def check_error_text
    g = '错误文案'
    reset

    %w[GET SET DEL HGET HSET LPUSH RPUSH LPOP SADD SREM ZADD ZSCORE
       INCR EXPIRE TTL TYPE RENAME GETRANGE SETRANGE APPEND STRLEN
       LRANGE LINSERT SMEMBERS SINTERCARD ZRANGE ZRANGEBYLEX ZINCRBY
       XADD XLEN GEOADD GEODIST BITCOUNT BITPOS BITOP SETBIT GETBIT
       BITFIELD_RO LCS LMPOP ZMPOP BLMPOP BZMPOP BZPOPMIN BZPOPMAX
       PFADD PFCOUNT OBJECT DUMP RESTORE SORT COPY EVAL EVALSHA].each do |cmd|
      diff g, [cmd], note: '参数个数错误应回小写注册名'
    end

    # 子命令形式：Redis 写作 'parent|sub'
    diff g, %w[CLIENT SETNAME]
    diff g, %w[CLIENT SETINFO]
    diff g, %w[CONFIG GET]
    diff g, %w[SCRIPT LOAD]
    diff g, %w[SCRIPT EXISTS]
    diff g, %w[XGROUP CREATE]
    diff g, %w[XGROUP SETID]
    diff g, %w[XGROUP CREATECONSUMER]
    diff g, %w[XGROUP DELCONSUMER]
    diff g, %w[XINFO CONSUMERS]
    diff g, %w[OBJECT ENCODING]
    diff g, %w[OBJECT REFCOUNT]

    # 子命令的参数个数要在碰 key 之前判——否则会把「参数个数错误」报成「key 不存在」
    seed %w[XADD st * f v]
    seed %w[XGROUP CREATE st g 0]
    diff g, %w[XGROUP DESTROY nokey], note: '应报参数个数，不是 key 不存在'
    diff g, %w[XGROUP DESTROY nokey grp extra]
    diff g, %w[XGROUP CREATECONSUMER nokey grp]
    diff g, %w[XGROUP CREATECONSUMER nokey grp c extra]
    diff g, %w[XINFO GROUPS nokey extra]
    diff g, %w[XINFO CONSUMERS st g extra]
    diff g, %w[XINFO GROUPS nokey], note: '参数个数对了才轮到 key 不存在'
    diff g, %w[XINFO CONSUMERS st nogroup]

    # 未知子命令是另一套文案，不要与参数个数错误混淆
    diff g, %w[OBJECT BOGUS k]
    diff g, %w[SCRIPT BOGUS]
    diff g, %w[XGROUP BOGUS k g]
    diff g, %w[XINFO BOGUS k]
    diff g, %w[PUBSUB BOGUS]
    diff g, %w[CONFIG BOGUS]
    diff g, %w[CLIENT BOGUS]
    diff g, %w[COMMAND BOGUS]

    # 子命令名要**原样回显**，不能顺手大写。只测大写输入是发现不了的——
    # 大写进大写出，看着一切正常。
    diff g, %w[OBJECT bogus k]
    diff g, %w[SCRIPT bogus]
    diff g, %w[XGROUP bogus k g]
    diff g, %w[XINFO bogus k]
    diff g, %w[PUBSUB bogus]
    diff g, %w[CONFIG bogus]
    diff g, %w[CLIENT bogus]
    diff g, %w[COMMAND bogus]
    diff g, %w[PUBSUB MiXeD]
    diff g, %w[CLIENT MiXeD]

    # HELP 的存在性（内容各家不同，只比对「是不是数组、第一行的形状」）
    %w[CLIENT CONFIG COMMAND PUBSUB OBJECT SCRIPT XGROUP XINFO].each do |parent|
      qv = invoke(@q, [parent, 'HELP'])
      rv = invoke(@r, [parent, 'HELP'])
      both_array = qv.is_a?(Array) && rv.is_a?(Array)
      head = "#{parent} <subcommand>"
      record(g, "#{parent} HELP 返回数组且首行格式一致",
             both_array && qv.first.to_s.start_with?(head) && rv.first.to_s.start_with?(head),
             "数组，首行以 #{head.inspect} 开头",
             both_array ? "数组，首行 #{qv.first.inspect}" : qv.inspect,
             '具体条目各家不同，只比对结构')
    end
  end

  # raw_session 用裸 socket 跑一遍 RESP，返回每条探测命令的原始响应字节。
  def raw_session(host, port, proto, setup, probes, auth: nil)
    sock = TCPSocket.new(host, port)
    sock.sync = true
    send_cmd = lambda do |argv|
      buf = +"*#{argv.size}\r\n"
      argv.each { |a| buf << "$#{a.bytesize}\r\n#{a}\r\n" }
      sock.write(buf)
      sleep 0.02
      begin
        sock.read_nonblock(65_536)
      rescue IO::WaitReadable
        IO.select([sock], nil, nil, 1.0)
        retry
      rescue EOFError
        ''
      end
    end
    send_cmd.call(['AUTH', *auth]) if auth
    send_cmd.call(['HELLO', '3']) if proto == 3
    setup.each { |c| send_cmd.call(c) }
    probes.to_h { |c| [c.join(' '), send_cmd.call(c)] }
  ensure
    sock&.close
  end
end

if __FILE__ == $PROGRAM_NAME
  unless RealRedis.available?
    log_warn('未找到 redis-server，差分测试整套跳过')
    log_warn('这不是通过——安装 redis 后重跑才能验证兼容性')
    exit 0
  end

  service = ServiceManager.new
  started_by_us = false
  unless service_running?
    unless service.start
      log_error('无法启动 qlite，测试终止')
      exit 1
    end
    started_by_us = true
  end

  real = RealRedis.new
  unless real.start
    log_error('无法启动参照用的 redis-server，测试终止')
    service.stop if started_by_us
    exit 1
  end
  log_info("参照 Redis 版本: #{real.client.info('server')['redis_version']}")

  suite = CompatSuite.new(API.new, real)
  begin
    suite.run
  rescue StandardError => e
    log_error("测试执行异常: #{e.class}: #{e.message}")
    log_error(e.backtrace.first(5).join("\n"))
  ensure
    real.stop
    service.stop if started_by_us
  end

  json_path, md_path = Reporter.new('compat', suite, title: '与真实 Redis 差分').write_all(REPORT_DIR)
  log_info("JSON 报告: #{json_path}")
  log_info("Markdown 报告: #{md_path}")
  log_info("通过 #{suite.passed_count} / #{suite.results.size}，失败 #{suite.failed_count}")

  exit(suite.ok? ? 0 : 1)
end
