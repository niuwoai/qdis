# frozen_string_literal: true

require_relative 'rc3_p0_helper'
require 'time'

# 独立进程联测 HTTP 和 RESP 的同一份状态。每次只操作本次创建的临时实例。
module P1Control
  class Suite
    include Rc3P0::Checks
    TENANT = Rc3P0::DEFAULT_TENANT
    PATH = "tenants/#{TENANT}"
    CASES = { storage: '首份快照前的容量和内存', clients: '跨租户连接和请求计数',
              configure: '并发条件更新、拒绝和重启', rewrite: '重写结果与积压',
              auto_failure: '自动重写失败与恢复后的状态',
              replicate: '追平与断主后的角色、位点和探针' }.freeze

    def initialize(binary, output)
      @binary, @output = binary, output
      @cases = []
    end

    def run
      Dir.mkdir(@output, 0o700)
      Dir.mktmpdir('p1-control-') do |root|
        @root, @secret = root, SecureRandom.hex(24)
        @node = Rc3P0::Node.new(root, @binary, @secret)
        begin
          @node.start
          @node.create(policy: 'noeviction')
          @node.create('other', mode: 'disk_kv')
          CASES.each do |method, label|
            @stage = label
            send(method)
            @cases << { name: label }
          end
        rescue StandardError => e
          @cases << { name: @stage || '节点启动', error: e.is_a?(Rc3P0::Failure) ? e.message : e.class.to_s }
        ensure
          @node.stop
        end
      end
      record
    end

    private

    def storage
      st = @node.get('status')
      check(st.fetch('dump_file_bytes').zero? && !File.exist?(@node.rdb), '首份快照前提不符')
      %w[rdb aof disk_kv].each do |name|
        fs = st.fetch('filesystems').fetch(name)
        check(fs['known'] && fs.fetch('total_bytes').positive? && fs.fetch('free_bytes') <= fs['total_bytes'], '文件系统容量未知或无效')
        check(!fs.fetch('inodes_known') || fs.fetch('free_inodes') <= fs.fetch('total_inodes'), 'inode 统计无效')
      end
      check(st['filesystems']['rdb']['from_ancestor'], '未定位到快照父目录')
      check(st.fetch('go_heap_bytes').positive? && st.fetch('process_mem_bytes') == st.fetch('process_rss_bytes'), '内存指标不一致')
      %w[process_rss process_peak_rss container_memory_usage container_memory_limit].each do |metric|
        check(!st.fetch("#{metric}_known") || st.fetch("#{metric}_bytes") >= 0, '已知内存指标无效')
      end
      check(st.fetch('tenant_estimated_bytes') == st.fetch('tenant_used_bytes') && st.fetch('pebble_block_cache_bytes') >= 0, '配额或缓存指标错误')
    end

    def clients
      @node.client do |c|
        @node.client('other') do |other|
          c.expect('PONG', 'PING')
          c.expect('OK', 'SELECT', 0)
          c.reject(/ERR/, 'SELECT', 16)
          c.expect('OK', 'SET', 'sample', 'value')
          [c, other].each { |client| check(client.call('INFO', 'clients').lines.map(&:strip).include?('connected_clients:1'), 'INFO 连接未按租户隔离') }
          stats = @node.get("#{PATH}/stats")
          scoped = @node.get("status?instance_id=#{TENANT}")
          check(stats['connected_clients'] == 1 && scoped['connected_clients'] == 1, '控制面连接计数错误')
          check(scoped.fetch('requests') == stats.fetch('requests') && !scoped.key?('filesystems'), '租户统计口径不一致')
          check(stats['requests'].fetch_values('received', 'succeeded', 'failed', 'rate_limited') == [5, 4, 1, 0], '租户请求结果错误')
          check(@node.get('status').fetch('requests').fetch_values('received', 'succeeded', 'failed', 'rate_limited') == [8, 7, 1, 0], '全局请求结果错误')
        end
      end
    end

    def configure
      version = @node.get(PATH).fetch('config_version')
      check(!version.empty?, '配置版本为空')
      gate = Queue.new
      writers = [600, 800].map do |qps|
        Thread.new do
          gate.pop
          @node.request(:patch, PATH, { config_version: version, qps_limit: qps, tps_limit: qps / 2 }, status: [200, 409]).code.to_i
        end
      end
      writers.size.times { gate << true }
      check(writers.map(&:value).sort == [200, 409], '并发条件写未排他生效')
      current = @node.get(PATH)
      check(current['config_version'] != version && current['qps_limit'] == 2 * current['tps_limit'], '配置快照混合或版本未变')
      before = @node.status.fetch('offset')
      @node.request(:patch, PATH, { config_version: version, tps_limit: 1 }, status: 409)
      @node.request(:patch, PATH, { memory_limit_bytes: 1, qps_limit: 1 }, status: 400)
      @node.request(:patch, PATH, { unknown: true, qps_limit: 1 }, status: 400)
      check(@node.status.fetch('offset') == before && @node.get(PATH) == current, '失败请求改动配置或日志')
      @node.restart
      loaded = @node.get(PATH)
      fields = %w[qps_limit tps_limit memory_limit_bytes maxmemory_policy]
      check(loaded['config_version'] != current['config_version'] && loaded.fetch_values(*fields) == current.fetch_values(*fields), '重启后配置或版本异常')
    end

    def rewrite
      @node.rewrite
      info = @node.get('aof/config')
      check(Time.iso8601(info.fetch('last_rewrite_at')) >= Time.iso8601(info.fetch('last_rewrite_attempt_at')), '重写时间顺序异常')
      check(info.fetch('last_rewrite_duration_ms') >= 0 && info.fetch('rewrite_failures').zero? && info.fetch('pending_bytes').zero? && !info.fetch('rewrite_running'), '重写状态或积压不正确')
    end

    def auto_failure
      # 只在本次临时节点中占用重写暂存路径，保留正常的快照和日志路径。
      node = Rc3P0::Node.new(@root, @binary, @secret)
      begin
        node.start
        node.create
        staging = "#{node.rdb}.aof-rewrite.new"
        Dir.mkdir(staging, 0o700)
        node.request(:put, 'aof/config', { auto_rewrite_bytes: 1 })
        node.client { |c| c.expect('OK', 'SET', 'ack', 'saved') }
        failure = wait_for('自动重写故障被记录') do
          status = node.get('aof/config')
          status.fetch('rewrite_failures').positive? && !status.fetch('rewrite_running') && status
        end
        node.request(:put, 'aof/config', { auto_rewrite_bytes: 0 })
        Dir.rmdir(staging) # 解除本测试创建的空目录占位，重写前会检查文件类型。
        check(failure['rewrite_failures'] == 1 && !failure.key?('last_rewrite_at'), '自动重写失败误报成功')
        failed_at = Time.iso8601(failure.fetch('last_rewrite_failure_at'))
        check(failed_at >= Time.iso8601(failure.fetch('last_rewrite_attempt_at')), '自动重写失败时间不符')
        node.rewrite
        restored = node.get('aof/config')
        check(restored['rewrite_failures'] == 1 && Time.iso8601(restored.fetch('last_rewrite_at')) >= failed_at &&
              restored['last_rewrite_failure_at'] == failure['last_rewrite_failure_at'], '重试覆盖了故障记录')
        node.restart
        node.client { |c| c.expect('saved', 'GET', 'ack') }
      ensure
        node.stop
      end
    end

    def replicate
      replica = Rc3P0::Node.new(@root, @binary, @secret)
      begin
        replica.start(master: @node)
        replica.catch_up(@node)
        @node.client { |c| c.expect('OK', 'SET', 'after', 'replication') }
        p = replica.catch_up(@node)
        check(p.fetch('known_end') == p.fetch('offset') && p.fetch('known_lag_bytes') == 0, '已追平副本的已知位点错误')
        check(p.fetch('reconnects') >= 0 && !p.fetch('last_applied_at').empty?, '复制应用时间或重连次数缺失')
        replica.client do |c|
          c.expect('replication', 'GET', 'after')
          role = c.call('ROLE')
          check(role.first == 'slave' && role[3, 2] == ['connected', p['offset']], '已追平时 ROLE 与复制状态不同步')
        end
        @node.stop
        offline = wait_for('断主后副本进入重连') do
          status = replica.progress
          !status.fetch('linked') && status.fetch('reconnects') > p['reconnects'] && status
        end
        check(offline.fetch('synchronized') && offline.fetch('offset') == p['offset'], '断连丢失已确认的同步位点')
        replica.request(:get, 'live')
        replica.request(:get, 'health', status: 503)
        replica.client do |c|
          role = c.call('ROLE')
          check(role.first == 'slave' && role[3, 2] == ['connect', offline['offset']], '断主后 ROLE 与控制面不一致')
          c.reject(/\AREADONLY/, 'SET', 'after', 'rejected')
          c.expect('replication', 'GET', 'after')
        end
      ensure
        replica.stop
      end
    end

    def record
      failed = @cases.count { |r| r[:error] }
      data = { version: @node.version, total: @cases.size, failed: failed, cases: @cases }
      File.open(File.join(@output, 'control.json'), 'wx', 0o600) { |f| f.puts JSON.pretty_generate(data) }
      File.open(File.join(@output, 'control.md'), 'wx', 0o600) do |f|
        f.puts "# 控制面联测 #{@node.version}", ''
        @cases.each { |r| f.puts "- #{r[:name]}　#{r[:error] || '通过'}" }
      end
      puts "控制面 #{@cases.size} 项，失败 #{failed} 项"
      failed.zero? && @cases.size == CASES.size
    end
  end
end

if $PROGRAM_NAME == __FILE__
  abort '需要新服务和新报告目录的绝对路径' unless ARGV.size == 2 && ARGV.all? { |s| s.start_with?('/') } && File.file?(ARGV.first) && File.executable?(ARGV.first)
  exit(P1Control::Suite.new(*ARGV).run ? 0 : 1)
end
