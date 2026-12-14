# frozen_string_literal: true

# 仅供 rc3_p0_test.rb 使用。故意不引入默认指向固定服务和固定目录的通用测试环境。
require 'json'
require 'net/http'
require 'securerandom'
require 'socket'
require 'timeout'
require 'tmpdir'

module Rc3P0
  HOST = '127.0.0.1'
  # 慢速测试机可同时放大等待预算和合成数据的存活期，不改变业务断言或服务端配置。
  TIME_SCALE = Integer(ENV.fetch('QDIS_TEST_TIME_SCALE', '1'), 10)
  raise ArgumentError, 'QDIS_TEST_TIME_SCALE 必须是 1 至 10 的整数' unless (1..10).cover?(TIME_SCALE)

  START_TIMEOUT = 12 * TIME_SCALE
  STOP_TIMEOUT = 6 * TIME_SCALE
  COMMAND_TIMEOUT = 4 * TIME_SCALE
  SYNC_TIMEOUT = 18 * TIME_SCALE
  POLL_INTERVAL = 0.4 # 控制面按来源 IP 限速，不能高频轮询
  DEFAULT_TENANT = 'p0'
  DEFAULT_POLICY = 'allkeys-lru'
  MAX_RATE = 10_000

  class Failure < StandardError; end

  module Checks
    def check(condition, label)
      raise Failure, label unless condition
    end

    def clock
      Process.clock_gettime(Process::CLOCK_MONOTONIC)
    end

    def wait_for(label, seconds: SYNC_TIMEOUT, interval: POLL_INTERVAL)
      deadline = clock + seconds
      loop do
        result = yield
        return result if result
        raise Failure, "等待超时（#{label}）" if clock >= deadline

        sleep interval
      end
    end
  end

  # 使用 RESP2 原始帧，防止客户端自动重试、隐式切库或转码。错误帧与空值分开处理。
  class Client
    include Checks
    ErrorFrame = Struct.new(:text)
    CRLF = "\r\n".b.freeze

    def initialize(socket)
      @socket = socket.binmode
    end

    def call(*args)
      wire = +"*#{args.size}\r\n".b
      args.each do |arg|
        bytes = arg.to_s.b
        wire << "$#{bytes.bytesize}\r\n" << bytes << CRLF
      end
      Timeout.timeout(COMMAND_TIMEOUT) do
        @socket.write(wire)
        read_reply
      end
    rescue Timeout::Error
      raise Failure, "#{args.first} 响应超时"
    end

    def expect(expected, *args)
      actual = call(*args)
      check(actual == expected, "#{args.first} 返回值不符（收到 #{actual.class}）")
    end

    def reject(pattern, *args)
      actual = call(*args)
      check(actual.is_a?(ErrorFrame) && pattern.match?(actual.text), "#{args.first} 未返回预期错误")
    end

    private

    def read_reply
      line = @socket.gets(CRLF)
      check(line&.end_with?(CRLF), 'RESP 行不完整')
      value = line.byteslice(1, line.bytesize - 3)
      case line[0]
      when '+' then value
      when '-' then ErrorFrame.new(value)
      when ':' then Integer(value, 10)
      when '$', '*'
        size = Integer(value, 10)
        return nil if size == -1

        check(size >= 0, 'RESP 长度非法')
        return Array.new(size) { read_reply } if line[0] == '*'

        bytes = @socket.read(size)
        check(bytes&.bytesize == size && @socket.read(2) == CRLF, 'RESP 数据不完整')
        bytes
      else
        raise Failure, '未知 RESP 帧'
      end
    end
  end

  class Node
    include Checks
    attr_reader :aof, :rdb, :disk, :control_port, :version

    def initialize(root, binary, password, aof: true)
      @root = Dir.mktmpdir('node-', root)
      @aof = File.join(@root, 'appendonly.aof')
      @rdb = File.join(@root, 'dump.rdb')
      @disk = File.join(@root, 'disk-kv')
      @binary = binary
      @password = password
      @token = SecureRandom.hex(32)
      @enabled = aof
    end

    # 两个端口同时保留到即将启动子进程。冲突用例保留其中一个监听器直到进程退出。
    def start(master: nil, conflict: nil, refuse: false)
      check(!@pid, '上一次进程尚未回收')
      TCPServer.open(HOST, 0) do |redis|
        TCPServer.open(HOST, 0) do |control|
          @redis_port = redis.local_address.ip_port
          @control_port = control.local_address.ip_port
          redis.close unless conflict == :redis
          control.close unless conflict == :control
          launch(master)
          if refuse || conflict
            status = wait_for('启动失败后退出', seconds: START_TIMEOUT, interval: 0.05) { reap }
            check(status.exitstatus == 1, '启动失败时必须正常报告错误退出')
            return
          end
        end
      end
      wait_for('进程存活', seconds: START_TIMEOUT, interval: 0.1) do
        check(!reap, '服务启动阶段异常退出')
        begin
          live = request(:get, 'live')
          @version = live['X-QLite-Version']
          true
        rescue Errno::ECONNREFUSED, Errno::ECONNRESET
          false # 监听器尚未开始接收连接，继续检查进程状态
        end
      end
      request(:get, 'health') unless master
      self
    end

    def restart(**options)
      stop
      start(**options)
    end

    def stop(crash: false)
      return unless @pid

      check(!reap, '子进程在测试期间异常退出')
      Process.kill(crash ? 'KILL' : 'TERM', @pid)
      status = wait_for('子进程退出', seconds: STOP_TIMEOUT, interval: 0.05) { reap }
      ok = crash ? status.termsig == Signal.list.fetch('KILL') : status.success?
      check(ok, '子进程退出状态不符')
    ensure
      # 超时或中断也只回收自己启动且尚未 wait 的子进程。
      if @pid && !reap
        Process.kill('KILL', @pid)
        Process.waitpid(@pid)
        @pid = nil
      end
    end

    def request(method, path, payload = nil, status: 200)
      check(@pid && !reap, '控制请求前服务已退出')
      http = Net::HTTP.new(HOST, @control_port, nil) # 禁用代理和对失败请求的隐式重试
      http.max_retries = 0
      http.open_timeout = 2
      http.read_timeout = START_TIMEOUT
      headers = { 'Content-Type' => 'application/json' }
      headers['Authorization'] = "Bearer #{@token}" unless %w[live health].include?(path)
      response = http.send_request(method.to_s.upcase, "/api/v1/#{path}", payload && JSON.generate(payload), headers)
      code = response.code.to_i
      check(Array(status).include?(code), "#{method} #{path} 收到 HTTP #{code}，预期 #{Array(status).join('/')}")
      response
    end

    def get(path)
      JSON.parse(request(:get, path).body)
    end

    def create(id = DEFAULT_TENANT, mode: 'memory', policy: DEFAULT_POLICY, status: 200)
      body = { instance_id: id, password: @password, storage_mode: mode, maxmemory_policy: policy,
               qps_limit: MAX_RATE, tps_limit: MAX_RATE }
      request(:post, 'tenants', body, status: status).code.to_i
    end

    def patch(id = DEFAULT_TENANT, **settings)
      request(:patch, "tenants/#{id}", settings)
    end

    def client(id = DEFAULT_TENANT)
      check(@pid && !reap, '数据请求前服务已退出')
      Socket.tcp(HOST, @redis_port, connect_timeout: 2) do |socket|
        client = Client.new(socket)
        client.expect('OK', 'AUTH', id, @password)
        yield client
      end
    end

    def rewrite
      before = status.fetch('epoch')
      request(:post, 'aof/rewrite')
      check(status.fetch('epoch') != before && File.size?(@rdb), '重写未生成新世代快照')
    end

    def status
      get('replication/status')
    end

    def progress
      info = status
      check(info['role'] == 'slave', '预期仍为副本')
      info.fetch('replication')
    end

    def catch_up(master)
      result = wait_for('副本应用到主库位点') do
        # 首次引导可能在从库存活后才生成基线，不能一直等待重写前的旧世代。
        p = progress
        target = master.status
        p['linked'] && p['synchronized'] && p.fetch('source_id') == target.fetch('source_id') &&
          p['epoch'] == target.fetch('epoch') && p.fetch('offset') == target.fetch('offset') && p
      end
      request(:get, 'health')
      result
    end

    protected

    attr_reader :token

    private

    def launch(master)
      env = {
        'REDIS_LISTEN_ADDR' => "#{HOST}:#{@redis_port}", 'CONTROL_LISTEN_ADDR' => "#{HOST}:#{@control_port}",
        'CONTROL_TOKEN' => @token, 'PERSISTENCE_PATH' => @rdb, 'PERSISTENCE_INTERVAL' => '60',
        'AOF_PATH' => @aof, 'AOF_ENABLED' => @enabled.to_s, 'AOF_FSYNC' => 'always',
        'AOF_AUTO_REWRITE_BYTES' => '0', 'DISK_KV_PATH' => @disk, 'TMPDIR' => @root, 'HOME' => @root
      }
      if master
        # 未同步用例只连接测试持有的本地空监听器，绝不访问外部服务。
        port = master.is_a?(TCPServer) ? master.local_address.ip_port : master.control_port
        env['REPLICA_OF'] = "http://#{HOST}:#{port}"
        env['MASTER_TOKEN'] = master.is_a?(TCPServer) ? SecureRandom.hex(32) : master.token
      end
      # 不继承宿主服务配置，认证值不进参数列表、日志或崩溃转储。
      @pid = Process.spawn(env, [@binary, @binary], chdir: @root, unsetenv_others: true,
                           close_others: true, rlimit_core: 0, in: File::NULL, out: File::NULL, err: File::NULL)
    end

    def reap
      return unless @pid

      pair = Process.waitpid2(@pid, Process::WNOHANG)
      return unless pair

      @pid = nil
      pair.last
    end
  end
end
