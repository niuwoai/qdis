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
