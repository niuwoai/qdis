# frozen_string_literal: true

# 对指定的本地构建进行黑盒检查。仅创建并停止本测试的进程；不继承部署变量。
require 'fileutils'
require 'json'
require 'net/http'
require 'securerandom'
require 'socket'
require 'tmpdir'
require 'timeout'

class DiagnosticChecks
  HOST = '127.0.0.1'
  ROOT = File.expand_path('..', __dir__)
  SAMPLE = '/internal/diagnostics/sample'
  ROUTES = ['/admin/', '/admin/login', '/mcp', '/oauth/authorize', '/.well-known/oauth-authorization-server'].freeze

  def initialize(binary)
    @binary = File.realpath(binary)
    @version = JSON.parse(File.read(File.join(ROOT, 'web/package.json')))['version']
    @checks = []
  end

  def run
    instance(:disabled) do
      ROUTES.each { |path| check("默认关闭 #{path}", get(path).code == '404') }
      check('默认关闭节点采样', get(SAMPLE).code == '404')
      check('旧 API 未登录拒绝', get('/api/v1/status').code == '401')
      check('旧 API 授权仍有效', get('/api/v1/status', @control).code == '200')
    end
    instance(:node) do
      check('仅采样模式不开放 Web', get('/admin/').code == '404')
      check('未授权无法采集', %w[401 403].include?(get(SAMPLE).code))
      check('管理身份不能代替节点凭据', %w[401 403].include?(get(SAMPLE, @control).code))
      check('节点不能访问旧控制 API', get('/api/v1/status', @node).code == '401')
      res = get(SAMPLE, @node)
      check('采样响应和 API 版本一致', res.code == '200' && res['X-QLite-Version'] == @version)
      payload = JSON.parse(res.body)
      check('主节点与版本正确', payload['role'] == 'master' && payload['version'] == @version)
      check('未创建快照仍能获取磁盘容量', payload['disk_total_bytes'].to_i.positive?)
      check('响应不含地址、目录、密钥及租户明细', [@control, @node, @dir, HOST, 'master_url', 'instance_id', 'password'].none? { |s| res.body.include?(s) })
    end
    instance(:aof) do
      res = get(SAMPLE, @node)
      data = JSON.parse(res.body)
      check('AOF 已启用且刷盘策略正确', data['aof_enabled'] && data['fsync'] == 'everysec')
      check('AOF 与快照目录分别采样', %w[disk_total_bytes aof_disk_total_bytes].all? { |k| data[k].to_i.positive? })
      check('就绪与完整写入健康缺少证据时保持未知', %w[ready aof_error].all? { |k| data.key?(k) && data[k].nil? })
    end
    instance(:reuse)
    instance(:invalid)
  rescue StandardError => e
    check("隔离实例异常：#{e.class}", false)
  ensure
    report
  end

  private

  def check(name, ok)
    @checks << { name: name, passed: !!ok }
  end

  def get(path, auth = nil)
    http = Net::HTTP.new(HOST, @port, nil)
    http.open_timeout = 1
    http.read_timeout = 3
    req = Net::HTTP::Get.new(path)
    req['Authorization'] = "Bearer #{auth}" if auth
    http.request(req)
  end

  def instance(mode)
    Dir.mktmpdir('diagnostics-') do |dir|
      @dir = dir
      @control, @node = Array.new(2) { SecureRandom.hex(32) }
      @port, data_port = TCPServer.open(HOST, 0) do |control|
        TCPServer.open(HOST, 0) { |data| [control.addr[1], data.addr[1]] }
      end
      env = { 'CONTROL_LISTEN_ADDR' => "#{HOST}:#{@port}", 'REDIS_LISTEN_ADDR' => "#{HOST}:#{data_port}",
              'CONTROL_TOKEN' => @control, 'LOG_LEVEL' => 'error', 'PATH' => '/usr/bin:/bin:/usr/sbin:/sbin' }
      env['QDIS_SAMPLE_KEY'] = @node if %i[node aof].include?(mode)
      if mode == :aof
        env['AOF_ENABLED'] = 'true'
        env['AOF_PATH'] = File.join(dir, 'journal', 'test.aof')
      end
      env['QDIS_SAMPLE_KEY'] = @control if mode == :reuse
      env['QDIS_DIAGNOSTICS'] = '{}' if mode == :invalid
      pid = Process.spawn(env, @binary, chdir: dir, unsetenv_others: true, out: File::NULL, err: File::NULL)
      begin
        if %i[reuse invalid].include?(mode)
          _, result = Timeout.timeout(15) { Process.wait2(pid) }
          pid = nil
          check(mode == :reuse ? '拒绝复用控制凭据' : '拒绝不完整配置', result.exitstatus == 1)
          next
        end
        Timeout.timeout(15) do
          loop do
            if Process.waitpid(pid, Process::WNOHANG)
              pid = nil
              raise 'unexpected process exit'
            end
            begin
              break if get('/api/v1/health').code == '200'
            rescue Errno::ECONNREFUSED, Errno::ECONNRESET
              # 监听尚未建立，重试受上层超时约束。
            end
            sleep 0.05
          end
        end
        yield
      ensure
        stop(pid) if pid
      end
    end
  end

  def stop(pid)
    Process.kill('TERM', pid)
    _, result = Timeout.timeout(15) { Process.wait2(pid) }
    check('测试实例正常退出', result.success?)
  rescue Timeout::Error
    Process.kill('KILL', pid)
    Process.wait(pid)
    check('测试实例退出超时', false)
  end

  def report
    dir = File.join(ROOT, 'reports')
    FileUtils.mkdir_p(dir)
    stem = File.join(dir, "diagnostics-#{@version}-#{SecureRandom.hex(4)}")
    count = @checks.count { |r| r[:passed] }
    summary = "#{count}/#{@checks.size}"
    data = { version: @version, summary: summary, checks: @checks }
    File.write("#{stem}.json", JSON.pretty_generate(data) + "\n", mode: 'wx')
    lines = @checks.map { |r| "- [#{r[:passed] ? 'x' : ' '}] #{r[:name]}" }
    File.write("#{stem}.md", (["# QDis #{@version} 隔离进程 API 验收", '', summary, ''] + lines).join("\n") + "\n", mode: 'wx')
    puts "#{summary}: reports/#{File.basename(stem)}.{json,md}"
    exit 1 unless count == @checks.size && count.positive?
  end
end

DiagnosticChecks.new(ARGV.fetch(0)).run if $PROGRAM_NAME == __FILE__
