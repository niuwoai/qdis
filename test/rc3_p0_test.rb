# frozen_string_literal: true

# 独立运行，Ruby 标准库即可。两个参数分别是新编译服务和不存在的报告目录的绝对路径。
# ruby test/rc3_p0_test.rb /absolute/path/to/qlite-redis /absolute/path/to/new-report
# 也可设置 QDIS_BIN 和 QDIS_REPORT_DIR。整个测试不接收已有服务地址或数据目录。
require 'time'
require_relative 'rc3_p0_helper'

module Rc3P0
  class Suite
    include Checks
    MODES = %w[memory disk_kv].freeze
    BYTES = "\x00\xff\x80A".b.freeze
    RAW_KEY = "k\x00\xff\r\n".b.freeze
    # 慢速环境可用 QDIS_TEST_TIME_SCALE 放大过期窗口。到期后仍须再次重启校验。
    TTL_MS = 1_000 * TIME_SCALE
    CROSS_REWRITE_MS = 2_500 * TIME_SCALE
    WATCH_TTL_MS = 500 * TIME_SCALE
    CLAIM_IDLE_MS = 500
    IDLE_WINDOW = 8.5 # 旧版两从轮流重引导约 7.5 秒即可复现
    BURST_COUNT = 24
    UPDATED_POLICY = 'volatile-ttl'
    QUOTA_ERROR = /\A(?:ERR memory limit exceeded|OOM\b)/
    READ_ONLY = /\bREADONLY\b/
    LUA_POP = "return redis.call('BLPOP', KEYS[1], 0)"
    PROMOTE = 'replication/promote'

    def initialize(binary, output)
      @binary = binary
      @output = output
      @results = []
      @versions = []
    end

    def run
      started = Time.now.utc.iso8601
      %i[aof rewrite rdb].each do |path|
        scenario("#{path} 恢复二进制、条件写、计数、TTL 和策略（两种存储）") { recovery(path) }
      end
      scenario('PERSIST 跨越重写边界及历史过期时刻') { cross_rewrite }
      scenario('残缺的 AOF 尾行隔离后可追加、重启和重写') { tail_recovery(:torn) }
      scenario('完整但没有换行的 AOF 末条保留一次') { tail_recovery(:unterminated) }
      scenario('完整的损坏记录必须拒绝启动') { corrupt_record }
      scenario('双世代恢复对照及损坏、缺失、错配基线拒绝启动') { broken_baseline }
      scenario('Lua 和事务中的 BLPOP 只弹出一次') { blocking_pop }
      MODES.each do |mode|
        scenario("#{mode} 同库同名 COPY 拒绝且保留原值与 TTL") { same_key_copy(mode) }
      end
      scenario('跨库事务、PING、DISCARD 及重启后的逻辑库') { transactions }
      scenario('WATCH 区分条件未命中、过期、MOVE 与 FLUSHDB 范围') { watches }
      scenario('WATCH 因配额淘汰失效') { eviction_watch }
      scenario('多流消费组错误原子性及认领归属、投递次数恢复') { streams }
      scenario('RESTORE REPLACE 超额保留原值、TTL 与计费') { restore_quota }
      collection_cases.each do |type, commands|
        scenario("#{type} 超额更新不能淘汰自身或产生计费偏差") { collection_quota(*commands) }
      end
      scenario('磁盘路径不可用时拒绝创建或写入') { unavailable_disk }
      scenario('副本增量复制二进制、条件写、策略及所有业务写入口只读') { read_only_replica }
      scenario('两从加入、空闲、持续写、重写及重连保持一致') { multiple_replicas }
      scenario('无基线副本存活但未就绪，拒绝提升') { empty_replica }
      scenario('提升失败保持只读') { failed_promotion }
      scenario('提升后启用 AOF、接入新从及异常退出恢复') { promotion }
      %i[redis control].each do |port|
        scenario("#{port} 监听端口冲突必须退出") { node.start(conflict: port) }
      end
      report(started)
    end

    private

    def scenario(name)
      started = clock
      errors = []
      @nodes = []
      @password = SecureRandom.hex(32)
      begin
        Dir.mktmpdir('qdis-p0-') do |root|
          @root = root
          begin
            yield
          rescue StandardError => e
            errors << diagnostic(e)
          ensure
            @nodes.reverse_each do |child|
              @versions << child.version if /\A\d+\.\d+\.\d+(?:-rc\d+)?\z/.match?(child.version)
              begin
                child.stop
              rescue StandardError => e
                errors << "清理进程失败（#{diagnostic(e)}）"
              end
            end
          end
        end
      rescue StandardError => e
        errors << diagnostic(e)
      end
      @results << { name: name, passed: errors.empty?, seconds: (clock - started).round(3), errors: errors }
      puts "#{errors.empty? ? '通过' : '失败'}  #{name}  #{errors.join('，')}"
    end

    # 只展示本脚本构造的诊断和代码行号，不打印异常原文、HTTP 正文、命令参数或日志。
    def diagnostic(error)
      location = error.backtrace_locations.find { |entry| entry.path == __FILE__ }
      reason = error.is_a?(Failure) ? error.message : error.class.name
      "#{reason}（测试第 #{location&.lineno} 行）"
    end

    def report(started)
      passed = @results.count { |row| row[:passed] }
      failed = @results.size - passed
      result = { started_at: started, versions: @versions.uniq, time_scale: TIME_SCALE,
                 total: @results.size, passed: passed, failed: failed, cases: @results }
      markdown = ['# QDis P0 回归', '', "#{started} · #{result[:versions].join(', ')} · 测试时间倍率 #{TIME_SCALE}", '',
                  "共 #{@results.size} 项，通过 #{passed} 项，失败 #{failed} 项。", '',
                  '| 用例 | 结果 | 耗时（秒） | 诊断 |', '|---|---|---:|---|']
      @results.each do |row|
        markdown << "| #{row[:name]} | #{row[:passed] ? '通过' : '失败'} | #{row[:seconds]} | #{row[:errors].join('，')} |"
      end
      File.open(File.join(@output, 'rc3_p0.json'), 'wx', 0o600) { |f| f.puts JSON.pretty_generate(result) }
      File.open(File.join(@output, 'rc3_p0.md'), 'wx', 0o600) { |f| f.puts markdown }
      puts markdown[4]
      failed.zero?
    end

    def node(**options)
      child = Node.new(@root, @binary, @password, **options)
      @nodes << child
      child
    end

    def primary(mode: 'memory', policy: DEFAULT_POLICY)
      server = node.start
      server.create(mode: mode, policy: policy)
      server
    end

    def replica(master)
      follower = node.start(master: master)
      follower.catch_up(master)
      follower
    end

    def check_policy(server, id, mode, policy)
      tenant = server.get("tenants/#{id}")
      check(tenant['storage_mode'] == mode, "#{id} 存储模式变化")
      check(tenant['maxmemory_policy'] == policy, "#{id} 淘汰策略变化")
    end

    def write_history(c)
      c.expect('OK', 'SET', 'raw', BYTES)
      c.expect('OK', 'SET', RAW_KEY, BYTES)
      c.expect(1, 'HSET', 'fields', RAW_KEY, BYTES)
      c.expect('OK', 'SET', 'persist', 'saved', 'PX', TTL_MS)
      c.expect(1, 'PERSIST', 'persist')
      c.expect('OK', 'SET', 'nx', 'initial', 'PX', TTL_MS)
      c.expect(nil, 'SET', 'nx', 'never_set', 'NX')
      c.expect('initial', 'GET', 'nx')
      c.expect(nil, 'SET', 'missing', 'never_set', 'XX')
      c.expect('OK', 'SET', 'condition', 'first', 'NX')
      c.expect('OK', 'SET', 'condition', 'second', 'XX')
      c.expect('OK', 'SET', 'counter', 7, 'PX', TTL_MS)
      expires = c.call('PEXPIRETIME', 'counter')
      check(expires.positive?, '计数器缺少初始到期时间')
      c.expect(8, 'INCR', 'counter')
      c.expect(expires, 'PEXPIRETIME', 'counter')
      check(c.call('PTTL', 'counter').positive?, '计数写入后应保留 TTL')
    end

    def verify_history(c)
      c.expect(BYTES, 'GET', 'raw')
      c.expect(BYTES, 'GET', RAW_KEY)
      c.expect(BYTES, 'HGET', 'fields', RAW_KEY)
      c.expect('saved', 'GET', 'persist')
      c.expect(-1, 'PTTL', 'persist')
      c.expect('second', 'GET', 'condition')
      %w[nx missing counter].each { |key| c.expect(nil, 'GET', key) }
    end

    def recovery(path)
      server = node(aof: path != :rdb).start
      MODES.each do |mode|
        server.create(mode, mode: mode)
        server.create("updated-#{mode}", mode: mode)
        server.patch("updated-#{mode}", maxmemory_policy: UPDATED_POLICY)
        server.client(mode) { |c| write_history(c) }
      end
      sleep(TTL_MS / 1000.0 + 0.05)
      verify = lambda do
        MODES.each do |mode|
          check_policy(server, mode, mode, DEFAULT_POLICY)
          check_policy(server, "updated-#{mode}", mode, UPDATED_POLICY)
          server.client(mode) { |c| verify_history(c) }
        end
      end
      verify.call
      server.rewrite if path == :rewrite
      server.restart
      verify.call
    end

    def cross_rewrite
      server = node.start
      MODES.each { |mode| server.create(mode, mode: mode) }
      MODES.each do |mode|
        server.client(mode) { |c| c.expect('OK', 'SET', 'durable', 'saved', 'PX', CROSS_REWRITE_MS) }
      end
      deadline = clock + CROSS_REWRITE_MS / 1000.0
      server.rewrite
      MODES.each { |mode| server.client(mode) { |c| c.expect(1, 'PERSIST', 'durable') } }
      sleep([deadline - clock + 0.05, 0].max)
      # 第一次重启直接读基线和增量，第二次还要求离线折叠重放相同历史。
      2.times do |round|
        server.rewrite if round.positive?
        server.restart
        MODES.each do |mode|
          server.client(mode) do |c|
            c.expect('saved', 'GET', 'durable')
            c.expect(-1, 'PTTL', 'durable')
          end
        end
      end
    end

    def tail_recovery(kind)
      server = primary
      server.client { |c| c.expect(1, 'INCR', 'count') }
      server.stop
      if kind == :torn
        File.open(server.aof, 'ab') { |f| f.write('{"type":') }
      else
        File.open(server.aof, 'r+b') do |f|
          f.seek(-1, IO::SEEK_END)
          check(f.getbyte == 10, '未找到最后一条记录的换行')
          f.truncate(f.size - 1)
        end
      end
      server.start
      server.client do |c|
        c.expect('1', 'GET', 'count')
        c.expect(2, 'INCR', 'count')
      end
      server.restart
      server.client { |c| c.expect('2', 'GET', 'count') }
      server.rewrite
      server.client { |c| c.expect(3, 'INCR', 'count') }
      server.restart
      server.client { |c| c.expect('3', 'GET', 'count') }
    end

    def corrupt_record
      server = primary
      server.stop
      File.open(server.aof, 'ab') { |f| f.puts('{"type":') }
      server.start(refuse: true)
    end

    def broken_baseline
      server = primary
      server.client { |c| c.expect(1, 'INCR', 'count') }
      server.rewrite
      server.client { |c| c.expect(11, 'INCRBY', 'count', 10) }
      server.rewrite
      server.client { |c| c.expect(111, 'INCRBY', 'count', 100) }
      server.restart
      server.client { |c| c.expect('111', 'GET', 'count') }
      server.stop
      # 只操作本用例生成的两代快照。使用真实旧快照和新尾部，不能拼出 101 并就绪。
      check(File.size?("#{server.rdb}.bak"), '缺少旧世代备份')
      File.rename(server.rdb, "#{server.rdb}.good")
      File.open(server.rdb, 'wx') { |f| f.write('corrupt') }
      server.start(refuse: true)
      File.rename(server.rdb, "#{server.rdb}.bad")
      server.start(refuse: true)
      File.rename("#{server.rdb}.bak", server.rdb)
      server.start(refuse: true)
    end

    def blocking_pop
      server = primary
      server.client do |c|
        c.expect(nil, 'EVAL', LUA_POP, 1, 'empty')
        c.expect(1, 'RPUSH', 'single', 'v')
        c.expect(%w[single v], 'EVAL', LUA_POP, 1, 'single')
        c.expect(3, 'RPUSH', 'lua', 'a', 'b', 'c')
        c.expect(%w[lua a], 'EVAL', LUA_POP, 1, 'lua')
        c.expect(3, 'RPUSH', 'tx', 'a', 'b', 'c')
        c.expect('OK', 'MULTI')
        c.expect('QUEUED', 'BLPOP', 'tx', 0)
        c.expect('QUEUED', 'BLPOP', 'empty', 0)
        c.expect([%w[tx a], nil], 'EXEC')
      end
      2.times do |round|
        server.restart if round.positive?
        server.client do |c|
          c.expect(0, 'EXISTS', 'single', 'empty')
          %w[lua tx].each { |key| c.expect(%w[b c], 'LRANGE', key, 0, -1) }
        end
      end
    end

    def same_key_copy(mode)
      server = primary(mode: mode)
      server.client do |c|
        c.expect('OK', 'SET', 'key', 'original', 'EX', 60)
        expires = c.call('PEXPIRETIME', 'key')
        check(expires.positive?, '源键没有过期时间')
        c.reject(/\AERR .*same/i, 'COPY', 'key', 'key', 'REPLACE')
        c.expect('original', 'GET', 'key')
        c.expect(expires, 'PEXPIRETIME', 'key')
      end
    end

    def transactions
      server = primary
      server.client do |c|
        c.expect('OK', 'MULTI')
        c.expect('QUEUED', 'SET', 'a', 'first')
        c.expect('QUEUED', 'SELECT', 1)
        c.expect('QUEUED', 'PING')
        c.expect('QUEUED', 'SET', 'a', 'second')
        c.expect(%w[OK OK PONG OK], 'EXEC')
        c.expect('second', 'GET', 'a')
        c.expect('OK', 'MULTI')
        c.expect('QUEUED', 'SELECT', 0)
        c.expect('QUEUED', 'SET', 'a', 'discarded')
        c.expect('OK', 'DISCARD')
        c.expect('second', 'GET', 'a')
        c.expect('OK', 'SELECT', 0)
        c.expect('first', 'GET', 'a')
      end
      server.restart
      server.client do |c|
        c.expect('first', 'GET', 'a')
        c.expect('OK', 'SELECT', 1)
        c.expect('second', 'GET', 'a')
      end
    end

    def watched(c, key, marker, abort: true)
      c.expect('OK', 'WATCH', key)
      yield
      c.expect('OK', 'MULTI')
      c.expect('QUEUED', 'SET', marker, 'ran')
      c.expect(abort ? nil : ['OK'], 'EXEC')
      c.expect(abort ? nil : 'ran', 'GET', marker)
    end

    def watches
      server = primary
      server.client do |c|
        server.client do |other|
          c.expect('OK', 'SET', 'k', 'v')
          watched(c, 'k', 'noop', abort: false) { other.expect(nil, 'SET', 'k', 'new', 'NX') }
          c.expect('v', 'GET', 'k')
          # GET 只判断时间，不保证物理删除。分别等待后台回收和触发惰性回收。
          before = stats(server).fetch('key_count')
          c.expect('OK', 'SET', 'active', 'v', 'PX', WATCH_TTL_MS)
          watched(c, 'active', 'collected') do
            other.expect('v', 'GET', 'active')
            wait_for('主动回收监视键') { stats(server).fetch('key_count') == before }
          end
          c.expect('OK', 'SET', 'expires', 'v', 'PX', WATCH_TTL_MS)
          watched(c, 'expires', 'expired') do
            other.expect('v', 'GET', 'expires')
            wait_for('监视键过期', interval: 0.01) { other.call('GET', 'expires').nil? }
            other.expect(0, 'PEXPIRE', 'expires', TTL_MS)
          end
          c.expect('OK', 'SELECT', 1)
          watched(c, 'k', 'move') { other.expect(1, 'MOVE', 'k', 1) }
          c.expect('v', 'GET', 'k')
          watched(c, 'k', 'otherdb', abort: false) { other.expect('OK', 'FLUSHDB') }
          other.expect('OK', 'SELECT', 1)
          watched(c, 'k', 'samedb') { other.expect('OK', 'FLUSHDB') }
        end
      end
    end

    def stats(server)
      server.get("tenants/#{DEFAULT_TENANT}/stats")
    end

    def cap_usage(server)
      used = stats(server).fetch('used_bytes')
      check(used.positive?, '已有数据未计费')
      server.patch(memory_limit_bytes: used)
      used
    end

    def eviction_watch
      server = primary
      server.client do |c|
        c.expect('OK', 'SET', 'old', 'v')
        cap_usage(server)
        # 事务里只读，避免额度不足造成的错误回复被误当作 WATCH 生效。
        c.expect('OK', 'WATCH', 'old')
        server.client { |other| other.expect('OK', 'SET', 'new', 'v') }
        c.expect('OK', 'MULTI')
        c.expect('QUEUED', 'GET', 'new')
        c.expect(nil, 'EXEC')
        c.expect(nil, 'GET', 'old')
        c.expect('v', 'GET', 'new')
      end
    end

    def streams
      server = primary
      entry = ['1-0', %w[f v]]
      server.client do |c|
        %w[s other].each { |key| c.expect('1-0', 'XADD', key, '1-0', 'f', 'v') }
        c.expect('OK', 'XGROUP', 'CREATE', 's', 'g', '0')
        read = %w[XREADGROUP GROUP g c1 STREAMS]
        c.reject(/\ANOGROUP\b/, *read, 's', 'other', '>', '>')
        c.expect([0, nil, nil, nil], 'XPENDING', 's', 'g')
        c.expect([['s', [entry]]], *read, 's', '>')
        sleep(CLAIM_IDLE_MS / 1000.0 + 0.05)
        c.expect([entry], 'XCLAIM', 's', 'g', 'c2', CLAIM_IDLE_MS, '1-0')
      end
      # 快速回放不能重新竞争空闲时间，重写后归属和投递次数也不得变化。
      3.times do |phase|
        server.rewrite if phase == 2
        server.restart if phase.positive?
        server.client do |c|
          pending = c.call('XPENDING', 's', 'g', '-', '+', 10)
          check(pending.is_a?(Array) && pending.size == 1 && pending.first.values_at(0, 1, 3) == ['1-0', 'c2', 2],
                '认领后待确认消息的归属或投递次数不符')
        end
      end
    end

    def restore_quota
      server = primary(policy: 'noeviction')
      server.client do |c|
        c.expect('OK', 'SET', 'large', 'v' * 4096)
        dump = c.call('DUMP', 'large')
        check(dump.is_a?(String) && !dump.empty?, '无法构造有效的 RESTORE 载荷')
        c.expect(1, 'DEL', 'large')
        c.expect('OK', 'SET', 'target', 'original', 'EX', 60)
        expires = c.call('PEXPIRETIME', 'target')
        check(expires.positive?, '覆盖目标缺少 TTL')
        used = cap_usage(server)
        c.reject(QUOTA_ERROR, 'RESTORE', 'target', 0, dump, 'REPLACE')
        c.expect('original', 'GET', 'target')
        c.expect(expires, 'PEXPIRETIME', 'target')
        check(stats(server)['used_bytes'] == used, '拒绝恢复后计费变化')
      end
    end

    def collection_cases
      {
        'Set' => [[1, 'SADD', 's', 'a'], %w[SADD s b], [%w[a], 'SMEMBERS', 's']],
        'Hash' => [[1, 'HSET', 'h', 'a', 'v'], %w[HSET h b v], [%w[a v], 'HGETALL', 'h']],
        'ZSet' => [[1, 'ZADD', 'z', 1, 'a'], %w[ZADD z 2 b], [%w[a], 'ZRANGE', 'z', 0, -1]],
        'Stream' => [['1-0', 'XADD', 's', '1-0', 'a', 'v'], %w[XADD s 2-0 b v],
                     [[['1-0', %w[a v]]], 'XRANGE', 's', '-', '+']]
      }
    end

    def collection_quota(initial, update, read)
      server = primary
      server.client do |c|
        c.expect(*initial)
        used = cap_usage(server)
        c.reject(QUOTA_ERROR, *update)
        c.expect(*read)
        c.expect(1, 'DBSIZE')
        check(stats(server).values_at('used_bytes', 'evicted_keys') == [used, 0], '集合更新失败后计费或淘汰次数变化')
      end
    end

    def unavailable_disk
      server = node
      # 普通文件占据目录路径，在高权限环境下也能稳定触发 ENOTDIR。
      File.open(server.disk, 'wx') { |f| f.write('unavailable') }
      server.start
      if server.create(mode: 'disk_kv', status: [200, 500, 503]) == 200
        server.client { |c| c.reject(/\A(?:MISCONF|ERR .*storage)/i, 'SET', 'key', 'value') }
        server.request(:get, 'health', nil, status: 503)
      else
        server.request(:get, "tenants/#{DEFAULT_TENANT}", nil, status: 404)
      end
      server.request(:get, 'live')
    end

    def read_only_replica
      master = primary
      master.client { |c| c.expect(1, 'RPUSH', 'queue', 'keep') }
      follower = replica(master)
      check_policy(follower, DEFAULT_TENANT, 'memory', DEFAULT_POLICY)
      master.patch(maxmemory_policy: UPDATED_POLICY)
      master.client { |c| write_history(c) }
      follower.catch_up(master)
      sleep(TTL_MS / 1000.0 + 0.05)
      # 新从加入时，基线之后的写入已超过原 TTL，追赶增量也须得到相同结果。
      delayed = replica(master)
      delayed.client { |c| verify_history(c) }
      check_policy(delayed, DEFAULT_TENANT, 'memory', UPDATED_POLICY)
      check_policy(follower, DEFAULT_TENANT, 'memory', UPDATED_POLICY)
      follower.client do |c|
        verify_history(c)
        c.reject(READ_ONLY, 'SET', 'normal', 1)
        c.expect('OK', 'MULTI')
        c.reject(READ_ONLY, 'SET', 'tx', 1)
        c.reject(/\AEXECABORT\b/, 'EXEC')
        c.reject(READ_ONLY, 'BLPOP', 'queue', 1)
        c.reject(READ_ONLY, 'EVAL', "return redis.call('SET', KEYS[1], 1)", 1, 'lua')
        c.expect('OK', 'MULTI')
        c.expect('QUEUED', 'GET', 'raw')
        c.expect([BYTES], 'EXEC')
      end
      follower.create('blocked', status: 403)
      follower.request(:patch, "tenants/#{DEFAULT_TENANT}", { maxmemory_policy: DEFAULT_POLICY }, status: 403)
      follower.request(:delete, "tenants/#{DEFAULT_TENANT}", nil, status: 403)
      follower.request(:get, 'tenants/blocked', nil, status: 404)
      check_policy(follower, DEFAULT_TENANT, 'memory', UPDATED_POLICY)
      [master, follower].each do |server|
        server.client do |c|
          c.expect(0, 'EXISTS', 'normal', 'tx', 'lua')
          c.expect(['keep'], 'LRANGE', 'queue', 0, -1)
        end
      end
    end

    def stable_followers(master, followers, epoch, bootstraps)
      check(master.status['epoch'] == epoch, '主库未主动重写却改变了世代')
      followers.zip(bootstraps).each do |follower, count|
        p = follower.progress
        check(p['linked'] && p['synchronized'] && p['epoch'] == epoch && p['bootstraps'] == count,
              '副本意外断开、落后或重复全量引导')
      end
    end

    def multiple_replicas
      master = primary
      master.client { |c| c.expect(1, 'INCR', 'count') }
      first = replica(master)
      epoch = master.status.fetch('epoch')
      old_count = first.progress.fetch('bootstraps')
      second = replica(master)
      followers = [first, second]
      counts = [old_count, second.progress.fetch('bootstraps')]
      deadline = clock + IDLE_WINDOW
      loop do
        stable_followers(master, followers, epoch, counts)
        break if clock >= deadline

        sleep 0.5
      end
      master.client do |c|
        BURST_COUNT.times do |i|
          c.expect(i + 2, 'INCR', 'count')
          sleep 0.025
        end
      end
      followers.each do |follower|
        follower.catch_up(master)
        follower.client { |c| c.expect((BURST_COUNT + 1).to_s, 'GET', 'count') }
      end
      stable_followers(master, followers, epoch, counts)
      master.rewrite
      next_epoch = master.status.fetch('epoch')
      master.client { |c| c.expect(BURST_COUNT + 2, 'INCR', 'count') }
      counts = followers.map { |follower| follower.catch_up(master).fetch('bootstraps') }
      stable_followers(master, followers, next_epoch, counts)
      second.restart(master: master)
      counts[1] = second.catch_up(master).fetch('bootstraps')
      master.client { |c| c.expect(BURST_COUNT + 3, 'INCR', 'count') }
      followers.each do |follower|
        follower.catch_up(master)
        follower.client { |c| c.expect((BURST_COUNT + 3).to_s, 'GET', 'count') }
      end
      stable_followers(master, followers, next_epoch, counts)
    end

    def empty_replica
      TCPServer.open(HOST, 0) do |upstream|
        follower = node.start(master: upstream)
        follower.request(:get, 'health', nil, status: 503)
        check(follower.progress.values_at('linked', 'synchronized', 'bootstraps', 'applied_total') == [false, false, 0, 0],
              '未收到快照却报告已同步')
        follower.request(:post, PROMOTE, nil, status: 409)
        follower.request(:get, 'live')
        follower.request(:get, 'health', nil, status: 503)
        check(!follower.progress['synchronized'], '空副本提升被拒后同步状态错误')
        follower.create('blocked', status: 403)
        follower.stop
      end
    end

    def failed_promotion
      master = primary
      master.client { |c| c.expect('OK', 'SET', 'k', 'before') }
      follower = replica(master)
      master.stop
      Dir.mkdir(follower.aof)
      follower.request(:post, PROMOTE, nil, status: 500)
      check(follower.status.values_at('role', 'aof_enabled') == ['slave', false], '提升失败后错误开放写入')
      follower.client do |c|
        c.reject(READ_ONLY, 'SET', 'k', 'after')
        c.expect('before', 'GET', 'k')
      end
      follower.request(:get, 'health', nil, status: 503)
    end

    def promotion
      master = primary
      promoted = replica(master)
      master.patch(maxmemory_policy: UPDATED_POLICY)
      master.client { |c| c.expect(1, 'INCR', 'count') }
      promoted.catch_up(master)
      master.stop
      wait_for('旧主隔离') { !promoted.progress['linked'] }
      promoted.request(:get, 'health', nil, status: 503)
      promoted.request(:post, PROMOTE)
      check(promoted.status.values_at('role', 'aof_enabled') == ['master', true], '新主未启用 AOF')
      promoted.request(:get, 'health')
      check_policy(promoted, DEFAULT_TENANT, 'memory', UPDATED_POLICY)
      promoted.client { |c| c.expect(2, 'INCR', 'count') }
      downstream = replica(promoted)
      promoted.client { |c| c.expect(3, 'INCR', 'count') }
      downstream.catch_up(promoted)
      downstream.client { |c| c.expect('3', 'GET', 'count') }
      downstream.stop
      promoted.client { |c| c.expect(4, 'INCR', 'count') }
      promoted.stop(crash: true)
      promoted.start
      promoted.client { |c| c.expect('4', 'GET', 'count') }
      check_policy(promoted, DEFAULT_TENANT, 'memory', UPDATED_POLICY)
    end
  end
end

if $PROGRAM_NAME == __FILE__
  binary = ARGV[0] || ENV['QDIS_BIN']
  output = ARGV[1] || ENV['QDIS_REPORT_DIR']
  unless ARGV.length <= 2 && binary&.start_with?('/') && File.file?(binary) && File.executable?(binary) && output&.start_with?('/')
    warn '用法 ruby test/rc3_p0_test.rb <服务可执行文件绝对路径> <新报告目录绝对路径>'
    exit 2
  end
  begin
    Dir.mkdir(output, 0o700)
    Signal.trap('TERM') { raise Interrupt }
    exit(Rc3P0::Suite.new(binary, output).run ? 0 : 1)
  rescue Interrupt
    warn '测试中断，已执行子进程清理。'
    exit 130
  rescue StandardError => e
    warn "脚本执行失败（#{e.class}）。请检查可执行文件及报告目录，输出目录必须尚不存在。"
    exit 2
  end
end
