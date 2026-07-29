# frozen_string_literal: true

# AOF 重放测试：写入 → kill -9 → 重启 → 比对状态。
#
# 与 persistence_test.rb 是两回事。那边测的是「优雅停机 → RDB 快照 → 恢复」，
# 这边测的是「进程被打死 → RDB 是旧的 → 靠 AOF 重放补回来」。
#
# 必须用 kill -9：SIGTERM 会先把 RDB 落盘，重启走的是快照而不是重放，
# 等于什么都没验证。
#
# 重点盯「结果不确定」的那批写命令。它们不能原样记进 AOF：
#
#   - LMPOP/ZMPOP 扫多个 key 取第一个非空的。重放时各 key 的状态未必相同，
#     原样重放会挑中另一个 key，甚至多弹几个。
#   - BLPOP 家族原样重放会在没数据时把重放线程挂死。
#   - SPOP/SRANDMEMBER 随机取，两次结果不同。
#
# 这些都要固化成确定形式（LMPOP → LPOP <实际的key> <实际条数>）再记录。

require 'json'
require 'socket'
require 'fileutils'
require 'net/http'
require_relative 'common'

AOF_PORT = ENV.fetch('AOF_PORT', '16389').to_i
AOF_API_PORT = ENV.fetch('AOF_API_PORT', '16390').to_i
AOF_DIR = File.join(File.dirname(__FILE__), '..', 'tmp-aof-test')

class AOFReplayTest
  Case = Struct.new(:name, :write, :probe, keyword_init: true)

  def initialize
    @passed = 0
    @failed = 0
    @pid = nil
  end

  def run
    log_info('=' * 60)
    log_info('AOF 重放测试（kill -9 后按 AOF 恢复）')
    log_info('=' * 60)

    FileUtils.rm_rf(AOF_DIR)
    FileUtils.mkdir_p(AOF_DIR)

    start_server
    create_tenant
    r = connect

    apply_writes(r)
    before = snapshot(r)

    log_info("\n打死进程（kill -9），RDB 停在旧状态，只能靠 AOF 重放")
    Process.kill('KILL', @pid)
    sleep 1
    start_server
    after = snapshot(connect)

    log_info("\n逐项比对：")
    before.each do |key, value|
      assert(value == after[key], "#{key}: #{value.inspect}",
             "重启前 #{value.inspect}，重启后 #{after[key].inspect}")
    end

    assert_no_nondeterministic_entries

    log_info('=' * 60)
    log_info("通过: #{@passed}, 失败: #{@failed}")
    log_info('=' * 60)
    @failed.zero?
  ensure
    Process.kill('KILL', @pid) if @pid
    FileUtils.rm_rf(AOF_DIR)
  end

  private

  def aof_path = File.join(AOF_DIR, 'appendonly.aof')

  def start_server
    env = {
      'REDIS_LISTEN_ADDR' => ":#{AOF_PORT}",
      'CONTROL_LISTEN_ADDR' => "127.0.0.1:#{AOF_API_PORT}",
      'CONTROL_TOKEN' => API_TOKEN,
      'PERSISTENCE_PATH' => File.join(AOF_DIR, 'dump.rdb'),
      # 快照间隔调到很长，确保恢复走的是 AOF 而不是刚好落下的 RDB
      'PERSISTENCE_INTERVAL' => '3600',
      'AOF_ENABLED' => 'true',
      'AOF_PATH' => aof_path,
      'AOF_FSYNC' => 'always'
    }
    log_path = File.join(AOF_DIR, 'server.log')
    @pid = spawn(env, BINARY_PATH, out: log_path, err: [log_path, 'a'])
    Process.detach(@pid)

    50.times do
      begin
        TCPSocket.new('127.0.0.1', AOF_PORT).close
        return true
      rescue StandardError
        sleep 0.2
      end
    end
    raise '服务未能启动'
  end

  def create_tenant
    uri = URI("http://127.0.0.1:#{AOF_API_PORT}/api/v1/tenants")
    req = Net::HTTP::Post.new(uri)
    req['Authorization'] = "Bearer #{API_TOKEN}"
    req['Content-Type'] = 'application/json'
    req.body = JSON.dump(instance_id: 'aof_tn', password: 'pw',
                         memory_limit_bytes: 100 * 1024 * 1024,
                         qps_limit: 100_000, tps_limit: 100_000)
    Net::HTTP.new(uri.host, uri.port).request(req)
  end

  def connect
    require 'redis'
    Redis.new(host: '127.0.0.1', port: AOF_PORT, username: 'aof_tn', password: 'pw')
  end

  # apply_writes 制造一批「原样重放就会错」的场景。
  def apply_writes(r)
    log_info("\n写入")

    # l1 先被弹空——LMPOP 必须跳过它选中 l2。
    # 原样重放会在 l1 上重新判断，一旦顺序变了就选错 key。
    r.rpush('l1', %w[a b])
    r.lpop('l1', 2)
    r.rpush('l2', %w[x y z w])
    r.call(%w[LMPOP 2 l1 l2 LEFT COUNT 2])

    r.zadd('z1', [[1, 'a'], [2, 'b'], [3, 'c']])
    r.call(%w[ZMPOP 1 z1 MAX])

    # COUNT 超过实际长度：记的必须是真弹出的条数，不是请求的条数
    r.rpush('l3', %w[only])
    r.call(%w[LMPOP 1 l3 LEFT COUNT 100])

    # 阻塞版有数据时立刻返回，记录也要改写成非阻塞形式
    r.rpush('bl', %w[p q r])
    r.call(%w[BLMPOP 0 1 bl LEFT COUNT 2])
    r.zadd('bz', [[1, 'm'], [2, 'n']])
    r.call(%w[BZPOPMIN bz 0])
    r.zadd('bz2', [[1, 'm'], [2, 'n']])
    r.call(%w[BZPOPMAX bz2 0])

    # 空操作不该在 AOF 里留下任何东西
    r.call(%w[LMPOP 1 nokey LEFT])
    r.call(%w[ZMPOP 1 nokey MIN])

    # 随机弹出：必须固化成实际弹出的成员
    r.sadd('s1', %w[a b c d e])
    r.spop('s1', 2)

    # BITFIELD 是确定的，原样记录即可；这里盯的是重放后位串完全一致
    r.call(['BITFIELD', 'bf', 'SET', 'u8', '#0', '250', 'OVERFLOW', 'SAT', 'INCRBY', 'u8', '#0', '10'])
    r.call(%w[BITFIELD bf SET i16 16 -300 INCRBY i16 16 -100])
    r.call(%w[BITFIELD_RO bf GET u8 0])
    r.call(%w[BITFIELD bf GET u8 0])

    # 原地改值不该抹掉 TTL，重放后 TTL 仍要在
    r.call(%w[BITFIELD ttlbf SET u8 0 1])
    r.expire('ttlbf', 3600)
    r.call(%w[BITFIELD ttlbf INCRBY u8 0 1])
  end

  def snapshot(r)
    {
      'l2'          => r.lrange('l2', 0, -1),
      'l3 已弹空'    => r.exists?('l3'),
      'z1'          => r.zrange('z1', 0, -1, withscores: true),
      'bl'          => r.lrange('bl', 0, -1),
      'bz'          => r.zrange('bz', 0, -1, withscores: true),
      'bz2'         => r.zrange('bz2', 0, -1, withscores: true),
      's1 剩余个数'  => r.scard('s1'),
      'bf 位串'      => (r.get('bf') || '').unpack1('H*'),
      'ttlbf 位串'   => (r.get('ttlbf') || '').unpack1('H*'),
      'ttlbf 仍有TTL' => r.ttl('ttlbf').positive?,
      '全部 key'     => r.keys('*').sort
    }
  end

  # assert_no_nondeterministic_entries 直接检查 AOF 内容。
  #
  # 只比对重启前后的状态是不够的：假如某条不确定命令碰巧重放出了同样的结果，
  # 状态比对会通过，缺陷留到下次数据分布变化时才爆。这里盯的是「AOF 里根本
  # 不该出现这些命令名」。
  def assert_no_nondeterministic_entries
    log_info("\n检查 AOF 内容：")
    banned = %w[LMPOP ZMPOP BLMPOP BZMPOP BZPOPMIN BZPOPMAX
                BLPOP BRPOP BLMOVE BRPOPLPUSH SPOP BITFIELD_RO]
    commands = File.readlines(aof_path).filter_map do |line|
      entry = JSON.parse(line) rescue nil
      entry && entry['type'] == 'redis' ? entry['command'] : nil
    end

    banned.each do |cmd|
      assert(!commands.include?(cmd), "AOF 里没有 #{cmd}（应已改写成确定形式）",
             "AOF 里出现了 #{cmd}，重放会不收敛")
    end

    # 空操作不该留下记录：上面那 2 条 LMPOP/ZMPOP 什么都没弹出来。
    # 它们若被记下来，重放时反而可能弹掉不该弹的数据。
    assert(!commands.include?('LMPOP') && !commands.include?('ZMPOP'),
           '空的 LMPOP/ZMPOP 没有写进 AOF')

    # BITFIELD 一共发了 5 条，其中 1 条是纯 GET。
    #
    # 纯 GET 的那条**也会**被记录，这是有意的：BITFIELD 静态标为写命令，
    # 从节点因此会像真 Redis 一样拒绝它（BITFIELD_RO 就是为此存在的）。
    # 代价是 AOF 里多一条空转记录——重放它不改变任何状态，只占点空间。
    # 若哪天改成按实际参数判定写/读，从节点就会接受纯 GET 的 BITFIELD，
    # 那是可观测的行为差异，不是纯优化。
    assert(commands.count('BITFIELD') == 5,
           'AOF 里 5 条 BITFIELD（含 1 条纯 GET；BITFIELD_RO 不计）',
           "实际 #{commands.count('BITFIELD')} 条：#{commands.inspect}")
  end

  def assert(condition, message, detail = nil)
    if condition
      @passed += 1
      log_success(message)
    else
      @failed += 1
      log_error("#{message}#{detail ? "：#{detail}" : ''}")
    end
  end
end

if __FILE__ == $PROGRAM_NAME
  unless File.exist?(BINARY_PATH)
    log_error("未找到二进制 #{BINARY_PATH}，先 go build")
    exit 1
  end
  exit(AOFReplayTest.new.run ? 0 : 1)
end
