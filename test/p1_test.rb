# frozen_string_literal: true

# Ruby 标准库。只接受本地可执行文件和不存在的报告目录，第三个参数可选。
# ruby test/p1_test.rb /absolute/qlite-redis /absolute/new-report [/absolute/redis-server]
# 前两个参数也可用 QDIS_BIN 和 QDIS_REPORT_DIR 指定。Redis 7.2+ 只跑通用语义用例。
require 'time'
begin
  require_relative 'rc3_p0_helper'
rescue ArgumentError
  raise unless $PROGRAM_NAME == __FILE__

  warn '请检查 QDIS_TEST_TIME_SCALE，应为 1 至 10 的整数。'
  exit 2
end
require_relative 'p1_commands'
require_relative 'p1_scan'
require_relative 'p1_streams'
require_relative 'p1_resources'

module P1
  MODES = %w[memory disk_kv].freeze
  REFERENCE = 'redis'
  VERSION = /\A\d+\.\d+\.\d+(?:-rc\d+)?\z/

  # Redis 对照复用同一套 RESP2 解码、超时、重启和退出状态检查。
  class ReferenceNode < Rc3P0::Node
    def start
      check(!@pid, '上一次对照进程尚未回收')
      TCPServer.open(Rc3P0::HOST, 0) { |s| @redis_port = s.local_address.ip_port }
      @pid = Process.spawn({ 'HOME' => @root, 'TMPDIR' => @root }, [@binary, @binary],
                           '--bind', Rc3P0::HOST, '--port', @redis_port.to_s, '--daemonize', 'no',
                           '--save', '', '--appendonly', @enabled ? 'yes' : 'no', '--appendfsync', 'always',
                           chdir: @root, unsetenv_others: true, close_others: true, rlimit_core: 0,
                           in: File::NULL, out: File::NULL, err: File::NULL)
      wait_for('对照启动', seconds: Rc3P0::START_TIMEOUT, interval: 0.05) do
        begin
          client do |c|
            info = c.call('INFO', 'server')
            check(info.is_a?(String) && info[/^process_id:(\d+)/, 1] == @pid.to_s, '对照进程身份不符')
            @version = info[/^redis_version:([^\r\n]+)/, 1]
            true
          end
        rescue Errno::ECONNREFUSED, Errno::ECONNRESET, Errno::EPIPE
          false # 监听器就绪后再次核对子进程 ID
        end
      end
    end

    def client
      check(@pid && !reap, '对照进程提前退出')
      Socket.tcp(Rc3P0::HOST, @redis_port, connect_timeout: 2) { |socket| yield Rc3P0::Client.new(socket) }
    end
  end

  class Suite
    include Rc3P0::Checks
    include Commands
    include Scan
    include Streams
    include Resources

    def initialize(binary, reference = nil)
      @binary = binary
      @reference = reference
      @results = []
    end

    def run(output)
      started = Time.now.utc.iso8601
      MODES.each do |mode|
        common_cases(mode)
        scenario(mode, '105 无 AOF 时的淘汰与用量', aof: false) { eviction }
        scenario(mode, '106 PEL 计费、认领、重启与释放') { pending_accounting }
        scenario(mode, '107 HINCRBY 超额拒绝无副作用') { hash_quota }
        scenario(mode, '108 PATCH 原子性及重启') { tenant_patch }
      end
      common_cases(REFERENCE) if @reference
      report(output, started)
    end

    private

    def common_cases(mode)
      scenario(mode, '78 严格整数与溢出') { integers }
      %w[EXPIRE PEXPIRE EXPIREAT PEXPIREAT].each do |command|
        scenario(mode, "78 #{command} 条件与边界") { expiry(command) }
      end
      scenario(mode, '79 ZADD 条件、计数和增量') { zadd }
      scenario(mode, '79 ZRANGE 范围与 ZRANK 分值') { ranges }
      scenario(mode, '79 GEO 目标覆盖、空键与日志恢复') { geo_store }
      scenario(mode, '79 COPY 跨库替换、TTL 与 AOF 重启') { copy }
      %w[SCAN HSCAN SSCAN ZSCAN].each do |command|
        scenario(mode, "80 #{command} 分页、删除与过滤", aof: false) { scan(command) }
      end
      %w[XREAD XREADGROUP].each do |command|
        scenario(mode, "81 #{command} 空读等待与跨连接唤醒") { blocking_read(command) }
      end
      scenario(mode, '81 历史游标、删除占位与重投') { history }
      scenario(mode, '82 DUMP 二进制、集合、HLL、TTL 和校验和') { dump_values }
      scenario(mode, '82 DUMP 流、组、消费者和 PEL') { dump_stream }
      scenario(mode, '83 COMMAND INFO 与键规格') { command_info }
      scenario(mode, '83 COMMAND DOCS 参数说明') { command_docs }
      scenario(mode, '83 COMMAND GETKEYS 固定与动态键') { command_keys }
      scenario(mode, '83 COMMAND LIST 与模式过滤') { command_list }
    end

    def scenario(mode, name, aof: true)
      started = clock
      errors = []
      version = nil
      begin
        Dir.mktmpdir('qdis-p1-') do |root|
          reference = mode == REFERENCE
          @node = if reference
                    ReferenceNode.new(root, @reference, nil, aof: aof)
                  else
                    Rc3P0::Node.new(root, @binary, SecureRandom.hex(32), aof: aof)
                  end
          begin
            @node.start
            check(VERSION.match?(@node.version), '缺少有效的服务版本')
            version = @node.version
            unless reference
              @node.create(mode: mode, policy: 'noeviction')
              check(stats.fetch('storage_mode') == mode, '实际存储模式不符')
            end
            yield
            # 若某个用例已观察到并回收了意外退出的进程，stop 会直接返回。
            # 结束前另开连接确认仍是可用实例，退出状态再由 stop 验证。
            @node.client { |c| c.expect('PONG', 'PING') }
          rescue StandardError => e
            errors << diagnostic(e)
          ensure
            begin
              @node.stop
            rescue StandardError => e
              errors << "进程退出检查失败（#{diagnostic(e)}）"
            end
          end
        end
      rescue StandardError => e
        errors << diagnostic(e)
      end
      @results << { mode: mode, name: name, version: version, passed: errors.empty?,
                    seconds: (clock - started).round(3), errors: errors }
      puts [mode, name, errors.empty? ? '通过' : '失败', *errors].join('  ')
    end

    # 只输出测试自己定义的断言、异常类和相对行号。不输出服务错误正文、请求、路径或日志。
    def diagnostic(error)
      frame = error.backtrace_locations&.find { |loc| File.basename(loc.path).start_with?('p1_') }
      reason = error.is_a?(Rc3P0::Failure) ? error.message : error.class.name
      frame ? "#{reason}（#{File.basename(frame.path)} 第 #{frame.lineno} 行）" : reason
    end

    def report(output, started)
      passed = @results.count { |r| r[:passed] }
      total = @results.length
      modes = @reference ? MODES + [REFERENCE] : MODES
      complete = modes.all? { |mode| @results.any? { |r| r[:mode] == mode } }
      ok = complete && total.positive? && passed == total
      data = { started_at: started, time_scale: Rc3P0::TIME_SCALE, success: ok, total: total,
               passed: passed, failed: total - passed, cases: @results }
      summary = "共 #{total} 项，通过 #{passed} 项，失败 #{total - passed} 项。"
      summary += '必测模式或用例缺失。' unless complete
      lines = ['# QDis P1 验收', '', "#{started} · 时间倍率 #{Rc3P0::TIME_SCALE}", '', summary, '',
               '| 存储或对照 | 版本 | 评估行及用例 | 结果 | 秒 | 诊断 |', '|---|---|---|---|---:|---|']
      @results.each do |r|
        fields = [r[:mode], r[:version], r[:name], r[:passed] ? '通过' : '失败', r[:seconds], r[:errors].join('，')]
        lines << "| #{fields.join(' | ')} |"
      end
      File.open(File.join(output, 'p1.json'), 'wx', 0o600) { |f| f.puts JSON.pretty_generate(data) }
      File.open(File.join(output, 'p1.md'), 'wx', 0o600) { |f| f.puts lines }
      puts summary
      ok
    end
  end
end

if $PROGRAM_NAME == __FILE__
  target = ARGV[0] || ENV['QDIS_BIN']
  output = ARGV[1] || ENV['QDIS_REPORT_DIR']
  reference = ARGV[2]
  binaries = [target, reference].compact
  valid = binaries.all? { |path| path.start_with?('/') && File.file?(path) && File.executable?(path) }
  unless ARGV.size <= 3 && target && valid && output&.start_with?('/')
    warn '用法 ruby test/p1_test.rb <服务绝对路径> <新报告目录绝对路径> [Redis 7.2+ 绝对路径]'
    exit 2
  end
  begin
    Dir.mkdir(output, 0o700)
    Signal.trap('TERM') { raise Interrupt }
    exit(P1::Suite.new(target, reference).run(output) ? 0 : 1)
  rescue Interrupt
    warn '测试中断，已执行子进程清理。'
    exit 130
  rescue StandardError => e
    warn "验收执行失败（#{e.class}），请检查服务和新报告目录。"
    exit 2
  end
end
