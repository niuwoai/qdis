# frozen_string_literal: true

# ruby test/p1_clients.rb --check  # 仅探测本地依赖，不启动节点、不计入通过
# ruby test/p1_clients.rb /absolute/path/to/qlite-redis /absolute/path/to/new-report
# 同 rc3_p0_test.rb，也可用 QDIS_BIN、QDIS_REPORT_DIR、QDIS_TEST_TIME_SCALE。
# 依赖按本机实际版本逐次运行，切换 PATH、QDIS_NODE_PATH、QDIS_JEDIS_CLASSPATH
# 或已准备好 vendor 的工作树后使用新报告目录。脚本不会安装、下载或修改依赖。
#   Go 1.25.1+ 和 vendor 中的 github.com/redis/go-redis/v9，或显式设置
#   GOMODCACHE 和 QDIS_GO_REDIS_VERSION（如 v9.17.2），使用本地已校验的只读模块和依赖
#   python3 -I 可导入的 redis >= 5（可将对应虚拟环境的 bin 放在 PATH 前面）
#   Node 18+ 可解析的 ioredis 5，额外模块目录可用 QDIS_NODE_PATH 指定
#   JDK 11+，QDIS_JEDIS_CLASSPATH 指向本地 Jedis 5 和运行依赖的完整类路径
# 退出码 0 全部通过（--check 时为全部可用），1 测试失败，2 参数或报告错误，3 依赖不全。
require 'time'
require_relative 'rc3_p0_helper'

module P1Clients
  ROOT = File.expand_path('..', __dir__)
  ADAPTERS = File.join(__dir__, 'clients')
  CLIENTS = %w[go-redis redis-py ioredis Jedis].freeze
  PHASES = %w[handshake pipeline transaction reconnect].freeze
  VERSION = /\Av?\d{1,3}\.\d{1,3}\.\d{1,3}(?:[-.]?(?:rc|alpha|beta)\.?\d{1,4})?\z/
  LABEL = { 'passed' => '通过', 'failed' => '失败', 'not_run' => '未执行', 'unavailable' => '不可用' }.freeze
  DB = 7
  KEY = 'p1:counter'
  PROCESS_TIMEOUT = 90 * Rc3P0::TIME_SCALE

  # 仅暴露本次 Node 分配的数据端口。宿主地址、端口和认证变量不参与测试。
  class Node < Rc3P0::Node
    attr_reader :redis_port
  end

  class Matrix
    include Rc3P0::Checks

    def initialize(binary = nil)
      @binary = binary
    end

    def run
      started = Time.now.utc.iso8601
      rows = CLIENTS.map { |name| scenario(name) }
      { started_at: started, mode: @binary ? 'test' : 'probe', cases: rows }
    end

    def self.exit_code(result)
      states = result.fetch(:cases).map { |row| row.fetch(:status) }
      return 1 if states.include?('failed')
      return 3 if states.include?('unavailable')

      0
    end

    def self.report(result, output)
      lines = ['# P1 客户端兼容性', '', result.fetch(:started_at), '',
               '| 客户端 | 库版本 | 服务版本 | 握手 | 流水线 | 事务 | 重连 | 结果 | 诊断 |',
               '|---|---|---|---|---|---|---|---|---|']
      result.fetch(:cases).each do |row|
        cells = [row[:client], row[:version] || '—', row[:server_version] || '—']
        cells.concat(row[:checks].values.map { |state| LABEL.fetch(state) })
        cells.push(LABEL.fetch(row[:status]), row[:reason])
        lines << "| #{cells.join(' | ')} |"
      end
      File.open(File.join(output, 'p1_clients.json'), 'wx:UTF-8', 0o600) { |f| f.puts JSON.pretty_generate(result) }
      File.open(File.join(output, 'p1_clients.md'), 'wx:UTF-8', 0o600) { |f| f.puts lines }
      puts lines
    end

    private

    def command(name)
      case name
      when 'go-redis'
        module_name = 'github.com/redis/go-redis/v9'
        version = ENV['QDIS_GO_REDIS_VERSION']
        if version
          cache = ENV.fetch('GOMODCACHE', '')
          return unless cache.start_with?('/') && version.start_with?('v9.') && VERSION.match?(version)

          source = File.join(cache, "#{module_name}@#{version}")
          return unless %w[go.mod go.sum].all? { |f| File.file?(File.join(source, f)) }

          # 直接使用已有模块的 go.mod 和 go.sum，不改变服务依赖。仅编译显式给出的测试文件。
          cmd = ['go', '-C', source, 'test', '-mod=readonly']
        else
          return unless File.directory?(File.join(ROOT, 'vendor', module_name))

          cmd = %w[go test -mod=vendor]
        end
        cmd + %w[-p 1 -run ^TestP1GoRedis$ -count=1 -v] + [File.join(ADAPTERS, 'testdata/go_redis_test.go')]
      when 'redis-py'
        %w[python3 -I -B] + [File.join(ADAPTERS, 'redis_py.py')]
      when 'ioredis'
        ['node', File.join(ADAPTERS, 'ioredis.cjs')]
      when 'Jedis'
        jars = ENV.fetch('QDIS_JEDIS_CLASSPATH', '').split(File::PATH_SEPARATOR)
        return if jars.empty? || !jars.all? { |path| path.start_with?('/') }
        return unless jars.any? { |path| jedis_jar?(path) }

        ['java', '-Dfile.encoding=UTF-8', '-cp', jars.join(File::PATH_SEPARATOR), File.join(ADAPTERS, 'JedisMatrix.java')]
      end
    end

    def jedis_jar?(path)
      if path.end_with?('/*')
        Dir.glob('jedis*.jar', base: File.dirname(path)).any?
      else
        File.basename(path).match?(/\Ajedis.*\.jar\z/i) && File.file?(path)
      end
    end

    def scenario(name)
      row = { client: name, version: nil, server_version: nil, status: 'unavailable',
              checks: PHASES.to_h { |phase| [phase, 'not_run'] }, reason: '缺少本地客户端依赖' }
      argv = command(name)
      return row unless argv

      Dir.mktmpdir('qdis-p1-client-') do |root|
        env = { 'PATH' => ENV.fetch('PATH'), 'HOME' => root, 'TMPDIR' => root, 'P1_MODE' => 'probe' }
        if name == 'go-redis'
          env.merge!('GOPROXY' => 'off', 'GOMAXPROCS' => '2', 'GOENV' => 'off', 'GOWORK' => 'off',
                     'GOTOOLCHAIN' => 'local', 'GOCACHE' => File.join(root, 'go-cache'))
          env['GOMODCACHE'] = ENV.fetch('GOMODCACHE') if ENV['QDIS_GO_REDIS_VERSION']
        elsif name == 'ioredis'
          env['NODE_PATH'] = ENV['QDIS_NODE_PATH']
        end
        begin
          ok, events = execute(env, argv)
        rescue Errno::ENOENT
          return row.merge(reason: '缺少运行时')
        end
        return row if ok && events == ['unavailable']

        row[:reason] = '客户端依赖探测或版本读取失败'
        version = events.first&.delete_prefix('version ')
        check(ok && events == ["version #{version}"] && VERSION.match?(version), 'probe')
        row.merge!(version: version, status: 'available', reason: nil)
        exercise(root, row, env, argv) if @binary
      end
      row
    rescue Timeout::Error
      row.merge(status: 'failed', reason: '客户端进程超时')
    rescue StandardError
      # 禁止把服务响应、命令参数、子进程日志、异常原文及路径写入报告。
      row.merge(status: 'failed', reason: row[:reason] || '测试环境异常')
    end

    def exercise(root, row, env, argv)
      row[:reason] = '隔离节点启动或预置数据失败'
      password = SecureRandom.hex(32)
      node = Node.new(root, @binary, password, aof: false)
      begin
        node.start
        check(VERSION.match?(node.version), 'version')
        row[:server_version] = node.version
        node.create
        node.client do |client|
          client.expect('OK', 'SELECT', DB)
          client.expect('OK', 'SET', KEY, '40')
        end
        env.merge!('P1_MODE' => 'test', 'P1_PORT' => node.redis_port.to_s, 'P1_USER' => Rc3P0::DEFAULT_TENANT,
                   'P1_PASSWORD' => password, 'P1_DB' => DB.to_s, 'P1_KEY' => KEY, 'P1_TIMEOUT' => Rc3P0::COMMAND_TIMEOUT.to_s)
        row[:reason] = '客户端执行失败'
        ok, events = execute(env, argv)
        validate(row, ok, events)
        row[:reason] = '独立连接回读或逻辑库隔离检查失败'
        node.client do |client|
          client.expect(nil, 'GET', KEY)
          client.expect('OK', 'SELECT', DB)
          client.expect('42', 'GET', KEY)
        end
      ensure
        begin
          node.stop
        rescue StandardError
          row[:reason] = '隔离节点退出异常'
          raise
        end
      end
      row.merge!(status: 'passed', reason: nil)
    end

    def validate(row, ok, events)
      check(events.shift == "version #{row[:version]}", 'version')
      PHASES.each do |phase|
        unless events.shift == phase
          row[:checks][phase] = 'failed'
          row[:reason] = "#{phase} 断言失败或未完成"
          raise Rc3P0::Failure, phase
        end
        row[:checks][phase] = 'passed'
      end
      check(ok && events.empty?, 'exit')
    end

    # 仅解析约定的结果标记。子进程独立进程组，超时或中断时连同 go test 的子进程回收。
    def execute(env, argv, timeout: PROCESS_TIMEOUT)
      events = []
      IO.pipe do |reader, writer|
        pid = Process.spawn(env, *argv, chdir: ROOT, unsetenv_others: true, close_others: true,
                            pgroup: true, rlimit_core: 0, in: File::NULL, out: writer, err: File::NULL)
        writer.close
        Timeout.timeout(timeout) do
          reader.each_line(chomp: true) { |line| events << line.delete_prefix('P1 ') if line.start_with?('P1 ') }
          status = Process.wait2(pid).last
          pid = nil
          [status.success?, events]
        end
      ensure
        if pid
          begin
            Process.kill('KILL', -pid)
          rescue Errno::ESRCH
            # 进程已退出，仍须 wait 回收。
          end
          Process.wait(pid)
        end
      end
    end
  end
end

if $PROGRAM_NAME == __FILE__
  begin
    Signal.trap('TERM') { raise Interrupt }
    if ARGV == ['--check']
      result = P1Clients::Matrix.new.run
      puts JSON.pretty_generate(result)
    else
      binary = ARGV[0] || ENV['QDIS_BIN']
      output = ARGV[1] || ENV['QDIS_REPORT_DIR']
      unless ARGV.size <= 2 && binary&.start_with?('/') && File.file?(binary) && File.executable?(binary) && output&.start_with?('/')
        warn '用法 ruby test/p1_clients.rb --check 或 ruby test/p1_clients.rb <新服务二进制绝对路径> <新报告目录绝对路径>'
        exit 2
      end
      Dir.mkdir(output, 0o700)
      result = P1Clients::Matrix.new(binary).run
      P1Clients::Matrix.report(result, output)
    end
    exit P1Clients::Matrix.exit_code(result)
  rescue Interrupt
    warn '测试中断，已执行子进程清理。'
    exit 130
  rescue StandardError
    warn '客户端测试入口执行失败，请检查参数和新报告目录。'
    exit 2
  end
end
