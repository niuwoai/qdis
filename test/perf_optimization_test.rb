# frozen_string_literal: true

# QLite Redis 1.15.0-rc6 性能回归脚本。
#
# 默认执行四组同机测试：
# 1. QLite / Redis：P=1、256 B、500 万次 SET + 500 万次 GET；
# 2. QLite / Redis：P=16、256 B、500 万次 SET + 500 万次 GET；
# 3. QLite / Redis：P=16、3 B、100 万随机 keyspace、300 万次 SET + GET，并记录 RSS；
# 4. QLite：精确写入 900,000 + 70,000 个 2 KiB SHA-256 binary value，
#    记录 RDB 自动快照峰值并重载校验。
#
# 这是长时间、大内存测试，不属于日常单测。常用环境变量：
#
#   BINARY_PATH=/path/to/qlite-redis ruby test/perf_optimization_test.rb
#   PERF_SCALE=0.001 ruby test/perf_optimization_test.rb
#   PERF_PHASES=p1,p16,keyspace ruby test/perf_optimization_test.rb
#   KEEP_PERF_ARTIFACTS=1 ruby test/perf_optimization_test.rb
#
# PERF_SCALE 只缩放请求数和 RDB key 数；也可以用 P1_REQUESTS、
# P16_REQUESTS、KEYSPACE_REQUESTS、RDB_KEYS 分别覆盖。报告默认写到
# reports/ 下。

require_relative 'common'

require 'digest'
require 'etc'
require 'open3'
require 'rbconfig'
require 'socket'
require 'tmpdir'

REPORT_BASENAME = ENV.fetch('PERF_REPORT_NAME', 'perf-optimization-1.15.0-rc6')
REPORT_DIR = File.expand_path(ENV.fetch('PERF_REPORT_DIR', File.join(__dir__, '..', 'reports')))

REFERENCE_REDIS_ADDR = ENV.fetch('REFERENCE_REDIS_ADDR', '127.0.0.1')
REFERENCE_REDIS_PORT = ENV.fetch('REFERENCE_REDIS_PORT', '16381').to_i
REDIS_SERVER_BIN = ENV.fetch('REDIS_SERVER_BIN', 'redis-server')
REDIS_BENCHMARK_BIN = ENV.fetch('REDIS_BENCHMARK_BIN', 'redis-benchmark')
REDIS_CLI_BIN = ENV.fetch('REDIS_CLI_BIN', 'redis-cli')

PERF_SCALE = Float(ENV.fetch('PERF_SCALE', '1'))
CLIENTS = ENV.fetch('PERF_CLIENTS', '50').to_i
P1_THREADS = ENV.fetch('P1_THREADS', '2').to_i
P16_THREADS = ENV.fetch('P16_THREADS', P1_THREADS.to_s).to_i
P16_PIPELINE = ENV.fetch('P16_PIPELINE', '16').to_i
KEYSPACE_THREADS = ENV.fetch('KEYSPACE_THREADS', '1').to_i
KEYSPACE_PIPELINE = ENV.fetch('KEYSPACE_PIPELINE', '16').to_i
QLITE_GOGC = ENV.fetch('PERF_GOGC', '100')
QLITE_MEMORY_LIMIT_BYTES = ENV.fetch('PERF_GO_MEMORY_LIMIT_BYTES', (8 * 1024**3).to_s)
RDB_GOGC = ENV.fetch('RDB_GOGC', '50')
RDB_MEMORY_LIMIT_BYTES = ENV.fetch('RDB_GO_MEMORY_LIMIT_BYTES', (3.5 * 1024**3).to_i.to_s)
RDB_PERSISTENCE_INTERVAL_MINUTES = ENV.fetch('RDB_PERSISTENCE_INTERVAL_MINUTES', '1')
TENANT_MEMORY_LIMIT_BYTES = ENV.fetch('PERF_TENANT_MEMORY_LIMIT_BYTES', (8 * 1024**3).to_s).to_i
BENCHMARK_SEED = ENV.fetch('PERF_BENCHMARK_SEED', '20260730')
BENCHMARK_TIMEOUT_SECONDS = ENV.fetch('PERF_BENCHMARK_TIMEOUT_SECONDS', '1800').to_i
RDB_TIMEOUT_SECONDS = ENV.fetch('PERF_RDB_TIMEOUT_SECONDS', '1800').to_i
START_TIMEOUT_SECONDS = ENV.fetch('PERF_START_TIMEOUT_SECONDS', '30').to_i
RELOAD_TIMEOUT_SECONDS = ENV.fetch('PERF_RELOAD_TIMEOUT_SECONDS', '1800').to_i
RSS_SETTLE_SECONDS = ENV.fetch('PERF_RSS_SETTLE_SECONDS', '2').to_f
RSS_SAMPLE_INTERVAL_SECONDS = ENV.fetch('PERF_RSS_SAMPLE_INTERVAL_SECONDS', '0.05').to_f
API_SAMPLE_INTERVAL_SECONDS = ENV.fetch('PERF_API_SAMPLE_INTERVAL_SECONDS', '0.75').to_f
BASELINE_REPORT_PATH = ENV['PERF_BASELINE_REPORT']

INSTANCE_ID = ENV.fetch('PERF_INSTANCE_ID', 'perf_rc6')
INSTANCE_PASSWORD = ENV.fetch('PERF_INSTANCE_PASSWORD', 'local-perf-only')
RATE_LIMIT = ENV.fetch('PERF_RATE_LIMIT', '100000000').to_i

def scaled_count(name, default)
  explicit = ENV[name]
  return Integer(explicit, 10) if explicit

  [(default * PERF_SCALE).round, 1].max
end

P1_REQUESTS = scaled_count('P1_REQUESTS', 5_000_000)
P16_REQUESTS = scaled_count('P16_REQUESTS', 5_000_000)
KEYSPACE_REQUESTS = scaled_count('KEYSPACE_REQUESTS', 3_000_000)
KEYSPACE_SIZE = ENV.fetch('KEYSPACE_SIZE', '1000000').to_i
RDB_KEYS = scaled_count('RDB_KEYS', 970_000)
RDB_HOT_KEYS = [scaled_count('RDB_HOT_KEYS', 70_000), RDB_KEYS].min
RDB_PRIMARY_KEYS = RDB_KEYS - RDB_HOT_KEYS
RDB_VALUE_BYTES = ENV.fetch('RDB_VALUE_BYTES', '2048').to_i
RDB_PIPE_BUFFER_BYTES = ENV.fetch('RDB_PIPE_BUFFER_BYTES', (1024**2).to_s).to_i
RDB_DISK_RESERVE_FACTOR = ENV.fetch(
  'RDB_DISK_RESERVE_FACTOR',
  ENV.fetch('RDB_JSON_DISK_RESERVE_FACTOR', '2.0')
).to_f

PHASES = ENV.fetch('PERF_PHASES', 'p1,p16,keyspace,rdb').split(',').map(&:strip).reject(&:empty?).freeze
KNOWN_PHASES = %w[p1 p16 keyspace rdb].freeze

class PerfError < StandardError; end

# 只管理本脚本通过 Process.spawn 启动的精确 PID。
class OwnedProcess
  attr_reader :pid, :name, :status

  def initialize(name:, command:, env:, log_path:)
    @name = name
    @command = command
    @env = env
    @log_path = log_path
    @pid = nil
    @status = nil
    @log_io = nil
  end

  def start
    raise PerfError, "#{name} 已启动" if @pid

    FileUtils.mkdir_p(File.dirname(@log_path))
    @log_io = File.open(@log_path, 'a')
    @pid = Process.spawn(@env, *@command, out: @log_io, err: @log_io)
    self
  end

  def alive?
    return false unless @pid
    return false if reap_nonblock

    Process.kill(0, @pid)
    true
  rescue Errno::ESRCH, Errno::ECHILD
    false
  end

  def wait(timeout:)
    deadline = monotonic_time + timeout
    loop do
      return @status if reap_nonblock
      raise Timeout::Error, "#{name} 等待退出超时（PID #{@pid}）" if monotonic_time >= deadline

      sleep 0.05
    end
  end

  def stop(signal: 'TERM', timeout: 10)
    return @status unless alive?

    Process.kill(signal, @pid)
    wait(timeout: timeout)
  rescue Timeout::Error
    Process.kill('KILL', @pid) if alive?
    wait(timeout: 10)
  rescue Errno::ESRCH, Errno::ECHILD
    reap_nonblock
    @status
  ensure
    close_log unless alive?
  end

  def force_stop
    stop(signal: 'KILL', timeout: 10)
  end

  private

  def reap_nonblock
    return true if @status
    return false unless @pid

    waited_pid, process_status = Process.waitpid2(@pid, Process::WNOHANG)
    return false unless waited_pid

    @status = process_status
    close_log
    true
  rescue Errno::ECHILD
    close_log
    true
  end

  def close_log
    return unless @log_io

    @log_io.close unless @log_io.closed?
    @log_io = nil
  end

  def monotonic_time
    Process.clock_gettime(Process::CLOCK_MONOTONIC)
  end
end

# 在一个短时间窗口内轮询精确 PID 的 RSS，单位为 KiB。
class RSSSampler
  attr_reader :max_kib, :samples

  def initialize(pid, interval: RSS_SAMPLE_INTERVAL_SECONDS)
    @pid = pid
    @interval = interval
    @max_kib = 0
    @samples = 0
    @stop = false
    @mutex = Mutex.new
    @thread = nil
  end

  def start
    @thread = Thread.new do
      until stopped?
        value = PerfOptimizationRunner.rss_kib(@pid)
        @mutex.synchronize do
          @samples += 1
          @max_kib = value if value && value > @max_kib
        end
        sleep @interval
      end
    end
    self
  end

  def stop
    @mutex.synchronize { @stop = true }
    @thread&.join(5)
    self
  end

  private

  def stopped?
    @mutex.synchronize { @stop }
  end
end

class PerfOptimizationRunner
  attr_reader :report

  class << self
    def rss_kib(pid)
      output, status = Open3.capture2('/bin/ps', '-o', 'rss=', '-p', pid.to_s)
      return nil unless status.success?

      value = output.strip
      value.empty? ? nil : Integer(value, 10)
    rescue Errno::ENOENT, ArgumentError
      nil
    end
  end

  def initialize
    @api = API.new
    @owned_processes = []
    @keep_artifacts = ENV['KEEP_PERF_ARTIFACTS'] == '1'
    explicit_tmp = ENV['PERF_TMP_DIR']
    @tmp_dir = if explicit_tmp
                 FileUtils.mkdir_p(File.expand_path(explicit_tmp))
                 File.expand_path(explicit_tmp)
               else
                 Dir.mktmpdir('qlite-perf-rc6-')
               end
    @owns_tmp_dir = explicit_tmp.nil?
    @failure = nil
    @report = initial_report
    merge_baseline_report!
  end

  def run
    validate_configuration!
    collect_environment!
    run_p1_phase if PHASES.include?('p1')
    run_p16_phase if PHASES.include?('p16')
    run_keyspace_phase if PHASES.include?('keyspace')
    run_rdb_phase if PHASES.include?('rdb')
    @report[:report][:status] = 'completed'
  rescue Interrupt
    @failure = '用户中断'
    @report[:report][:status] = 'interrupted'
    @report[:report][:error] = @failure
  rescue StandardError => e
    @failure = "#{e.class}: #{e.message}"
    @report[:report][:status] = 'failed'
    @report[:report][:error] = @failure
    log_error(@failure)
  ensure
    cleanup
    write_reports
  end

  def success?
    @failure.nil?
  end

  def cleanup
    @owned_processes.reverse_each do |process|
      process.force_stop if process.alive?
    rescue StandardError => e
      (@report[:cleanup][:errors] ||= []) << "#{process.name}: #{e.message}"
    end
    @owned_processes.clear

    removed = false
    if @owns_tmp_dir && !@keep_artifacts && File.directory?(@tmp_dir)
      begin
        FileUtils.remove_entry_secure(@tmp_dir)
        removed = true
      rescue StandardError => e
        (@report[:cleanup][:errors] ||= []) << "临时目录 #{@tmp_dir}: #{e.message}"
      end
    end
    @report[:cleanup][:only_owned_pids_targeted] = true
    @report[:cleanup][:temporary_directory_removed] = removed
    @report[:cleanup][:artifacts_kept] = @keep_artifacts || !@owns_tmp_dir
    @report[:cleanup][:temporary_directory] = @tmp_dir if @report[:cleanup][:artifacts_kept]
  end

  def write_reports
    FileUtils.mkdir_p(REPORT_DIR)
    json_path = File.join(REPORT_DIR, "#{REPORT_BASENAME}.json")
    markdown_path = File.join(REPORT_DIR, "#{REPORT_BASENAME}.md")
    @report[:report][:generated_at] = Time.now.utc.iso8601
    @report[:environment][:load_average_after_run] = load_average
    File.write(json_path, JSON.pretty_generate(@report))
    File.write(markdown_path, markdown)
    log_success("JSON 报告: #{json_path}")
    log_success("Markdown 报告: #{markdown_path}")
  rescue StandardError => e
    log_error("写报告失败: #{e.class}: #{e.message}")
    @failure ||= "写报告失败: #{e.message}"
  end

  private

  def initial_report
    {
      report: {
        name: "QLite Redis #{expected_version} optimization benchmark",
        version: expected_version,
        status: 'running',
        phases: PHASES
      },
      configuration: {
        scale: PERF_SCALE,
        clients: CLIENTS,
        qlite_gogc: QLITE_GOGC.to_i,
        qlite_go_memory_limit_bytes: QLITE_MEMORY_LIMIT_BYTES.to_i,
        p1: {
          requests_per_command: P1_REQUESTS,
          value_bytes: 256,
          pipeline: 1,
          client_threads: P1_THREADS
        },
        p16: {
          requests_per_command: P16_REQUESTS,
          value_bytes: 256,
          pipeline: P16_PIPELINE,
          client_threads: P16_THREADS
        },
        keyspace: {
          requests_per_command: KEYSPACE_REQUESTS,
          keyspace_size: KEYSPACE_SIZE,
          value_bytes: 3,
          pipeline: KEYSPACE_PIPELINE,
          client_threads: KEYSPACE_THREADS
        },
        rdb: {
          keys: RDB_KEYS,
          primary_keys: RDB_PRIMARY_KEYS,
          hot_keys: RDB_HOT_KEYS,
          value_bytes: RDB_VALUE_BYTES,
          raw_value_bytes: RDB_KEYS * RDB_VALUE_BYTES,
          gogc: RDB_GOGC.to_i,
          go_memory_limit_bytes: RDB_MEMORY_LIMIT_BYTES.to_i,
          persistence_interval_minutes: RDB_PERSISTENCE_INTERVAL_MINUTES.to_i
        }
      },
      environment: {},
      phases: {},
      cleanup: {}
    }
  end

  def validate_configuration!
    unknown = PHASES - KNOWN_PHASES
    raise PerfError, "未知 PERF_PHASES: #{unknown.join(', ')}" unless unknown.empty?
    raise PerfError, '至少选择一个 PERF_PHASES' if PHASES.empty?
    raise PerfError, 'PERF_SCALE 必须大于 0' unless PERF_SCALE.positive?
    raise PerfError, 'PERF_CLIENTS 必须大于 0' unless CLIENTS.positive?
    raise PerfError, 'P16_THREADS 必须大于 0' unless P16_THREADS.positive?
    raise PerfError, 'P16_PIPELINE 必须大于 0' unless P16_PIPELINE.positive?
    raise PerfError, 'KEYSPACE_SIZE 必须大于 0' unless KEYSPACE_SIZE.positive?
    raise PerfError, 'RDB_VALUE_BYTES 必须大于 0' unless RDB_VALUE_BYTES.positive?
    raise PerfError, 'RDB_DISK_RESERVE_FACTOR 必须不小于 1' if RDB_DISK_RESERVE_FACTOR < 1
    raise PerfError, 'PERF_API_SAMPLE_INTERVAL_SECONDS 必须大于 0' unless API_SAMPLE_INTERVAL_SECONDS.positive?
    raise PerfError, 'PERF_INSTANCE_PASSWORD 不得为空' if INSTANCE_PASSWORD.empty?

    ensure_executable!(File.expand_path(BINARY_PATH), 'QLite 二进制')
    ensure_executable!(REDIS_BENCHMARK_BIN, 'redis-benchmark')
    ensure_executable!(REDIS_CLI_BIN, 'redis-cli')
    redis_phases = %w[p1 p16 keyspace]
    ensure_executable!(REDIS_SERVER_BIN, 'redis-server') if PHASES.any? { |phase| redis_phases.include?(phase) }

    ensure_port_free!(REDIS_ADDR, REDIS_PORT, 'QLite Redis')
    ensure_port_free!(API_ADDR, API_PORT, 'QLite API')
    if PHASES.any? { |phase| redis_phases.include?(phase) }
      ensure_port_free!(REFERENCE_REDIS_ADDR, REFERENCE_REDIS_PORT, '参考 Redis')
    end
    check_rdb_disk_space! if PHASES.include?('rdb')
  end

  def ensure_executable!(command, label)
    path = executable_path(command)
    raise PerfError, "#{label} 不存在或不可执行: #{command}" unless path
  end

  def executable_path(command)
    return command if command.include?(File::SEPARATOR) && File.file?(command) && File.executable?(command)

    ENV.fetch('PATH', '').split(File::PATH_SEPARATOR).each do |directory|
      candidate = File.join(directory, command)
      return candidate if File.file?(candidate) && File.executable?(candidate)
    end
    nil
  end

  def ensure_port_free!(addr, port, label)
    socket = TCPSocket.new(addr, port)
    socket.close
    raise PerfError, "#{label} 端口已被占用: #{addr}:#{port}；脚本不会停止外部进程"
  rescue Errno::ECONNREFUSED, Errno::EHOSTUNREACH
    true
  end

  def check_rdb_disk_space!
    output, status = Open3.capture2('df', '-Pk', @tmp_dir)
    return unless status.success?

    columns = output.lines.last.to_s.split
    available_bytes = columns[-3].to_i * 1024
    estimated_bytes = RDB_KEYS * (RDB_VALUE_BYTES + 128)
    required_bytes = (estimated_bytes * RDB_DISK_RESERVE_FACTOR).to_i + 512 * 1024**2
    @report[:environment][:disk_available_bytes_before_run] = available_bytes
    @report[:configuration][:rdb][:estimated_required_disk_bytes] = required_bytes
    return if available_bytes >= required_bytes

    raise PerfError,
          "RDB 测试预计至少需要 #{format_bytes(required_bytes)} 可用磁盘，当前仅 #{format_bytes(available_bytes)}"
  rescue Errno::ENOENT
    log_warn('无法执行 df，跳过 RDB 磁盘余量预检')
  end

  def collect_environment!
    @report[:environment].merge!(
      ruby: RUBY_DESCRIPTION,
      host_os: RbConfig::CONFIG['host_os'],
      host_cpu: RbConfig::CONFIG['host_cpu'],
      logical_processors: Etc.nprocessors,
      load_average_before_run: load_average,
      qlite_binary: File.expand_path(BINARY_PATH),
      redis_server_version: command_version(REDIS_SERVER_BIN, '--version'),
      redis_benchmark_version: command_version(REDIS_BENCHMARK_BIN, '--version'),
      rss_unit: 'KiB',
      loopback_tcp: true
    )
  end

  def load_average
    output, status = Open3.capture2('uptime')
    return nil unless status.success?

    raw = output.strip[/load averages?:\s*(.+)\z/i, 1]
    return nil unless raw

    raw.split(/[,\s]+/).filter_map { |value| Float(value, exception: false) }.first(3)
  rescue Errno::ENOENT
    nil
  end

  def merge_baseline_report!
    return unless BASELINE_REPORT_PATH

    path = File.expand_path(BASELINE_REPORT_PATH)
    data = JSON.parse(File.read(path, encoding: 'UTF-8'))
    @report[:phases].merge!(deep_symbolize(data.fetch('phases', {})))
    completed = []
    completed << 'p1' if @report[:phases].key?(:p1_256byte_no_pipeline)
    completed << 'p16' if @report[:phases].key?(:p16_256byte_pipeline)
    completed << 'keyspace' if @report[:phases].key?(:three_byte_million_keyspace)
    completed << 'rdb' if @report[:phases].key?(:rdb_streaming_dump)
    selected = (completed + PHASES).uniq
    @report[:report][:phases] = KNOWN_PHASES.select { |phase| selected.include?(phase) }
    @report[:report][:resumed_from] = path
    @report[:report][:baseline_version] = data.dig('report', 'version')
    @report[:report][:baseline_generated_at] = data.dig('report', 'generated_at')
  rescue Errno::ENOENT, JSON::ParserError, KeyError => e
    raise PerfError, "无法读取续跑基线报告 #{BASELINE_REPORT_PATH}: #{e.message}"
  end

  def deep_symbolize(value)
    case value
    when Hash
      value.to_h { |key, item| [key.to_sym, deep_symbolize(item)] }
    when Array
      value.map { |item| deep_symbolize(item) }
    else
      value
    end
  end

  def command_version(command, argument)
    output, error, status = capture_command([command, argument], timeout: 15)
    status.success? ? output.strip : error.strip
  rescue StandardError => e
    "unavailable: #{e.message}"
  end

  def run_p1_phase
    run_256byte_phase(
      stage: '1/4',
      pipeline: 1,
      requests: P1_REQUESTS,
      threads: P1_THREADS,
      report_key: :p1_256byte_no_pipeline
    )
  end

  def run_p16_phase
    run_256byte_phase(
      stage: '2/4',
      pipeline: P16_PIPELINE,
      requests: P16_REQUESTS,
      threads: P16_THREADS,
      report_key: :p16_256byte_pipeline
    )
  end

  def run_256byte_phase(stage:, pipeline:, requests:, threads:, report_key:)
    log_info("阶段 #{stage}：P=#{pipeline}、256 B、每命令 #{requests} 请求")
    qlite = start_qlite("qlite-p#{pipeline}", File.join(@tmp_dir, "p#{pipeline}.rdb"))
    create_tenant!
    qlite_metrics = run_set_get_benchmark(
      service: 'QLite',
      port: REDIS_PORT,
      auth: qlite_auth,
      requests: requests,
      pipeline: pipeline,
      threads: threads
    )
    qlite.force_stop

    redis = start_redis("redis-p#{pipeline}")
    redis_metrics = run_set_get_benchmark(
      service: 'Redis',
      port: REFERENCE_REDIS_PORT,
      requests: requests,
      pipeline: pipeline,
      threads: threads
    )
    redis.stop

    @report[:phases][report_key] = {
      qlite: qlite_metrics,
      redis: redis_metrics,
      qlite_to_redis_percent: throughput_ratios(qlite_metrics, redis_metrics)
    }
  ensure
    qlite&.force_stop if qlite&.alive?
    redis&.force_stop if redis&.alive?
  end

  def run_set_get_benchmark(service:, port:, requests:, pipeline:, threads:, auth: nil)
    %i[set get].to_h do |command|
      metric = run_benchmark(
        label: "#{service} P#{pipeline} #{command.to_s.upcase}",
        port: port,
        auth: auth,
        requests: requests,
        value_bytes: 256,
        pipeline: pipeline,
        threads: threads,
        test: command.to_s
      )
      [command, metric]
    end
  end

  def run_keyspace_phase
    log_info("阶段 3/4：3 B、#{KEYSPACE_SIZE} keyspace、每命令 #{KEYSPACE_REQUESTS} 请求")
    dump_path = File.join(@tmp_dir, 'keyspace.rdb')
    qlite = start_qlite('qlite-keyspace', dump_path)
    create_tenant!
    sleep RSS_SETTLE_SECONDS
    qlite_rss_before = stable_rss_kib(qlite.pid)
    qlite_set = run_benchmark(
      label: 'QLite random SET',
      port: REDIS_PORT,
      auth: qlite_auth,
      requests: KEYSPACE_REQUESTS,
      value_bytes: 3,
      pipeline: KEYSPACE_PIPELINE,
      threads: KEYSPACE_THREADS,
      keyspace: KEYSPACE_SIZE,
      test: 'set'
    )
    sleep RSS_SETTLE_SECONDS
    qlite_rss_after_set = stable_rss_kib(qlite.pid)
    qlite_get = run_benchmark(
      label: 'QLite random GET',
      port: REDIS_PORT,
      auth: qlite_auth,
      requests: KEYSPACE_REQUESTS,
      value_bytes: 3,
      pipeline: KEYSPACE_PIPELINE,
      threads: KEYSPACE_THREADS,
      keyspace: KEYSPACE_SIZE,
      test: 'get'
    )
    sleep RSS_SETTLE_SECONDS
    qlite_rss_after_get = stable_rss_kib(qlite.pid)
    qlite_keys = redis_integer_command(REDIS_PORT, %w[DBSIZE], auth: qlite_auth)
    qlite_stats = tenant_stats!
    qlite.force_stop

    redis = start_redis('redis-keyspace')
    sleep RSS_SETTLE_SECONDS
    redis_rss_before = stable_rss_kib(redis.pid)
    redis_set = run_benchmark(
      label: 'Redis random SET',
      port: REFERENCE_REDIS_PORT,
      requests: KEYSPACE_REQUESTS,
      value_bytes: 3,
      pipeline: KEYSPACE_PIPELINE,
      threads: KEYSPACE_THREADS,
      keyspace: KEYSPACE_SIZE,
      test: 'set'
    )
    sleep RSS_SETTLE_SECONDS
    redis_rss_after_set = stable_rss_kib(redis.pid)
    redis_get = run_benchmark(
      label: 'Redis random GET',
      port: REFERENCE_REDIS_PORT,
      requests: KEYSPACE_REQUESTS,
      value_bytes: 3,
      pipeline: KEYSPACE_PIPELINE,
      threads: KEYSPACE_THREADS,
      keyspace: KEYSPACE_SIZE,
      test: 'get'
    )
    sleep RSS_SETTLE_SECONDS
    redis_rss_after_get = stable_rss_kib(redis.pid)
    redis_keys = redis_integer_command(REFERENCE_REDIS_PORT, %w[DBSIZE])
    redis_memory = redis_info(REFERENCE_REDIS_PORT, 'memory')
    redis.stop

    qlite_delta = qlite_rss_after_get - qlite_rss_before
    redis_delta = redis_rss_after_get - redis_rss_before
    @report[:phases][:three_byte_million_keyspace] = {
      qlite: {
        set: qlite_set,
        get: qlite_get,
        keys: qlite_keys,
        rss_before_kib: qlite_rss_before,
        rss_after_set_kib: qlite_rss_after_set,
        rss_after_get_kib: qlite_rss_after_get,
        rss_delta_kib: qlite_delta,
        accounted_bytes: qlite_stats.fetch('used_bytes')
      },
      redis: {
        set: redis_set,
        get: redis_get,
        keys: redis_keys,
        rss_before_kib: redis_rss_before,
        rss_after_set_kib: redis_rss_after_set,
        rss_after_get_kib: redis_rss_after_get,
        rss_delta_kib: redis_delta,
        used_memory_bytes: redis_memory.fetch('used_memory').to_i
      },
      qlite_to_redis_percent: throughput_ratios(
        { set: qlite_set, get: qlite_get },
        { set: redis_set, get: redis_get }
      ),
      rss_delta_ratio: redis_delta.positive? ? (qlite_delta.to_f / redis_delta).round(3) : nil
    }
  ensure
    qlite&.force_stop if qlite&.alive?
    redis&.force_stop if redis&.alive?
  end

  def run_rdb_phase
    log_info("阶段 4/4：#{RDB_KEYS} keys × #{RDB_VALUE_BYTES} B RDB 峰值与重载")
    dump_path = File.join(@tmp_dir, 'streaming.rdb')
    qlite = start_qlite(
      'qlite-rdb-dump',
      dump_path,
      gogc: RDB_GOGC,
      memory_limit_bytes: RDB_MEMORY_LIMIT_BYTES,
      persistence_interval: RDB_PERSISTENCE_INTERVAL_MINUTES
    )
    create_tenant!

    load_result = load_exact_rdb_dataset
    sleep RSS_SETTLE_SECONDS
    keys_before_dump = redis_integer_command(REDIS_PORT, %w[DBSIZE], auth: qlite_auth)
    raise PerfError, "RDB 数据集 key 数错误: #{keys_before_dump} != #{RDB_KEYS}" unless keys_before_dump == RDB_KEYS

    stats_before_dump = tenant_stats!
    rss_before_dump = stable_rss_kib(qlite.pid)
    process_before_dump = service_status!
    sampler = RSSSampler.new(qlite.pid).start
    dump_metrics = wait_for_automatic_snapshot(qlite, dump_path)
    sampler.stop
    raise PerfError, "RDB 快照未生成: #{dump_path}" unless File.file?(dump_path)
    qlite.force_stop

    snapshot_bytes = File.size(dump_path)
    snapshot_magic = File.binread(dump_path, 8)
    snapshot_format = snapshot_magic == 'QLITERDB' ? 'QLite RDB v2 binary' : 'legacy JSON'
    dump_peak_kib = [sampler.max_kib, rss_before_dump].max

    ensure_port_free!(REDIS_ADDR, REDIS_PORT, 'QLite Redis 重载')
    ensure_port_free!(API_ADDR, API_PORT, 'QLite API 重载')
    reload = spawn_qlite(
      'qlite-rdb-reload',
      dump_path,
      gogc: RDB_GOGC,
      memory_limit_bytes: RDB_MEMORY_LIMIT_BYTES,
      persistence_interval: '3600'
    )
    reload_sampler = RSSSampler.new(reload.pid).start
    reload_started = monotonic_time
    wait_for_qlite(reload, timeout: RELOAD_TIMEOUT_SECONDS)
    reload_seconds = monotonic_time - reload_started

    reloaded_keys = redis_integer_command(REDIS_PORT, %w[DBSIZE], auth: qlite_auth)
    sample_indexes = [0, RDB_KEYS / 2, RDB_KEYS - 1].uniq
    sample_checks = sample_indexes.to_h do |index|
      value = redis_string_command(REDIS_PORT, ['GET', rdb_key(index)], auth: qlite_auth)
      [rdb_key(index), value.bytesize == RDB_VALUE_BYTES && value == rdb_value(index)]
    end
    reload_stats = tenant_stats!
    reload_rss_ready = stable_rss_kib(reload.pid)
    reload_sampler.stop
    reload.force_stop

    validation_ok = reloaded_keys == RDB_KEYS && sample_checks.values.all?
    raise PerfError, "RDB 重载校验失败: keys=#{reloaded_keys}, samples=#{sample_checks.inspect}" unless validation_ok

    @report[:phases][:rdb_streaming_dump] = {
      dataset: {
        keys: RDB_KEYS,
        primary_keys: RDB_PRIMARY_KEYS,
        hot_keys: RDB_HOT_KEYS,
        value_bytes: RDB_VALUE_BYTES,
        raw_value_bytes: RDB_KEYS * RDB_VALUE_BYTES,
        load_seconds: load_result[:seconds],
        load_keys_per_second: load_result[:keys_per_second],
        accounted_bytes: stats_before_dump.fetch('used_bytes')
      },
      dump: {
        seconds: dump_metrics.fetch(:seconds),
        format: snapshot_format,
        snapshot_bytes: snapshot_bytes,
        rss_before_kib: rss_before_dump,
        peak_rss_kib: dump_peak_kib,
        peak_delta_kib: dump_peak_kib - rss_before_dump,
        rss_samples: sampler.samples,
        go_heap_before_bytes: process_before_dump.fetch('go_heap_bytes'),
        peak_go_heap_bytes: dump_metrics.fetch(:peak_go_heap_bytes),
        api_process_mem_before_bytes: process_before_dump.fetch('process_mem_bytes'),
        peak_api_process_mem_bytes: dump_metrics.fetch(:peak_process_mem_bytes),
        api_metric_samples: dump_metrics.fetch(:samples),
        temporary_file_left_behind: File.exist?("#{dump_path}.tmp")
      },
      reload: {
        seconds_until_ready: reload_seconds.round(3),
        keys: reloaded_keys,
        expected_keys: RDB_KEYS,
        sample_values_valid: sample_checks,
        validation_passed: validation_ok,
        accounted_bytes: reload_stats.fetch('used_bytes'),
        rss_when_ready_kib: reload_rss_ready,
        peak_rss_kib: [reload_sampler.max_kib, reload_rss_ready].max,
        rss_samples: reload_sampler.samples
      }
    }
  ensure
    sampler&.stop
    reload_sampler&.stop
    qlite&.force_stop if qlite&.alive?
    reload&.force_stop if reload&.alive?
  end

  def start_qlite(name, dump_path, gogc: QLITE_GOGC,
                  memory_limit_bytes: QLITE_MEMORY_LIMIT_BYTES,
                  persistence_interval: '3600')
    process = spawn_qlite(
      name,
      dump_path,
      gogc: gogc,
      memory_limit_bytes: memory_limit_bytes,
      persistence_interval: persistence_interval
    )
    wait_for_qlite(process, timeout: START_TIMEOUT_SECONDS)
    process
  end

  def spawn_qlite(name, dump_path, gogc: QLITE_GOGC,
                  memory_limit_bytes: QLITE_MEMORY_LIMIT_BYTES,
                  persistence_interval: '3600')
    ensure_port_free!(REDIS_ADDR, REDIS_PORT, "#{name} Redis")
    ensure_port_free!(API_ADDR, API_PORT, "#{name} API")
    env = {
      'REDIS_LISTEN_ADDR' => "#{REDIS_ADDR}:#{REDIS_PORT}",
      'CONTROL_LISTEN_ADDR' => "#{API_ADDR}:#{API_PORT}",
      'CONTROL_TOKEN' => API_TOKEN,
      'PERSISTENCE_PATH' => dump_path,
      'PERSISTENCE_INTERVAL' => persistence_interval,
      'AOF_ENABLED' => 'false',
      'GOGC' => gogc,
      'GO_MEMORY_LIMIT_BYTES' => memory_limit_bytes,
      'LOG_FORMAT' => 'text'
    }
    spawn_owned(
      name: name,
      command: [File.expand_path(BINARY_PATH)],
      env: env,
      log_path: File.join(@tmp_dir, "#{name}.log")
    )
  end

  def wait_for_qlite(process, timeout:)
    deadline = monotonic_time + timeout
    loop do
      raise PerfError, "#{process.name} 在就绪前退出" unless process.alive?

      response = @api.request('GET', '/api/v1/health')
      return if response[:code] == 200
      raise Timeout::Error, "#{process.name} 启动超时" if monotonic_time >= deadline

      sleep 0.2
    end
  end

  def start_redis(name)
    ensure_port_free!(REFERENCE_REDIS_ADDR, REFERENCE_REDIS_PORT, name)
    command = [
      REDIS_SERVER_BIN,
      '--bind', REFERENCE_REDIS_ADDR,
      '--port', REFERENCE_REDIS_PORT.to_s,
      '--save', '',
      '--appendonly', 'no',
      '--daemonize', 'no',
      '--protected-mode', 'no',
      '--dir', @tmp_dir,
      '--dbfilename', "#{name}.rdb"
    ]
    process = spawn_owned(
      name: name,
      command: command,
      env: {},
      log_path: File.join(@tmp_dir, "#{name}.log")
    )
    wait_for_redis(process)
    process
  end

  def wait_for_redis(process)
    deadline = monotonic_time + START_TIMEOUT_SECONDS
    loop do
      raise PerfError, "#{process.name} 在就绪前退出" unless process.alive?

      output, _error, status = capture_command(
        [REDIS_CLI_BIN, '-h', REFERENCE_REDIS_ADDR, '-p', REFERENCE_REDIS_PORT.to_s, 'PING'],
        timeout: 5
      )
      return if status.success? && output.strip == 'PONG'
      raise Timeout::Error, "#{process.name} 启动超时" if monotonic_time >= deadline

      sleep 0.1
    end
  end

  def spawn_owned(name:, command:, env:, log_path:)
    process = OwnedProcess.new(name: name, command: command, env: env, log_path: log_path).start
    @owned_processes << process
    log_info("已启动 #{name}（PID #{process.pid}）")
    process
  end

  def create_tenant!
    response = @api.request(
      'POST',
      '/api/v1/tenants',
      body: {
        instance_id: INSTANCE_ID,
        password: INSTANCE_PASSWORD,
        memory_limit_bytes: TENANT_MEMORY_LIMIT_BYTES,
        qps_limit: RATE_LIMIT,
        tps_limit: RATE_LIMIT
      }
    )
    return if [200, 201].include?(response[:code])

    raise PerfError, "创建性能租户失败: HTTP #{response[:code]} #{response[:body].inspect}"
  end

  def tenant_stats!
    response = @api.request('GET', "/api/v1/tenants/#{INSTANCE_ID}/stats")
    raise PerfError, "读取租户统计失败: #{response.inspect}" unless response[:code] == 200

    response.fetch(:body)
  end

  def service_status!
    response = @api.request('GET', '/api/v1/status')
    raise PerfError, "读取服务状态失败: #{response.inspect}" unless response[:code] == 200

    response.fetch(:body)
  end

  def wait_for_automatic_snapshot(process, dump_path)
    deadline = monotonic_time + RDB_TIMEOUT_SECONDS
    wait_started = monotonic_time
    dump_started = nil
    peak_go_heap_bytes = 0
    peak_process_mem_bytes = 0
    samples = 0

    loop do
      raise PerfError, "#{process.name} 在 RDB 快照完成前退出" unless process.alive?

      now = monotonic_time
      dump_started ||= now if File.exist?("#{dump_path}.tmp")
      status = service_status!
      peak_go_heap_bytes = [peak_go_heap_bytes, status.fetch('go_heap_bytes').to_i].max
      peak_process_mem_bytes = [peak_process_mem_bytes, status.fetch('process_mem_bytes').to_i].max
      samples += 1

      if File.file?(dump_path) && !File.exist?("#{dump_path}.tmp")
        started = dump_started || wait_started
        return {
          seconds: (now - started).round(3),
          peak_go_heap_bytes: peak_go_heap_bytes,
          peak_process_mem_bytes: peak_process_mem_bytes,
          samples: samples
        }
      end
      raise Timeout::Error, "自动 RDB 快照超过 #{RDB_TIMEOUT_SECONDS}s" if now >= deadline

      sleep API_SAMPLE_INTERVAL_SECONDS
    end
  end

  def qlite_auth
    { username: INSTANCE_ID, password: INSTANCE_PASSWORD }
  end

  def run_benchmark(label:, port:, requests:, value_bytes:, pipeline:, threads:, test:, auth: nil, keyspace: nil)
    log_info("#{label}：n=#{requests}, c=#{CLIENTS}, P=#{pipeline}, d=#{value_bytes}")
    command = [
      REDIS_BENCHMARK_BIN,
      '-h', port == REFERENCE_REDIS_PORT ? REFERENCE_REDIS_ADDR : REDIS_ADDR,
      '-p', port.to_s,
      '-n', requests.to_s,
      '-c', CLIENTS.to_s,
      '-d', value_bytes.to_s,
      '-P', pipeline.to_s,
      '--seed', BENCHMARK_SEED,
      '--precision', '3',
      '-t', test
    ]
    command.concat(['--threads', threads.to_s]) if threads > 1
    command.concat(['-r', keyspace.to_s]) if keyspace
    command.concat(['--user', auth[:username], '-a', auth[:password]]) if auth

    output, error, status = capture_command(command, timeout: BENCHMARK_TIMEOUT_SECONDS)
    raise PerfError, "#{label} 执行失败: #{safe_tail(error)}" unless status.success?

    metrics = parse_benchmark_output(output)
    raise PerfError, "#{label} 无法解析 redis-benchmark 输出: #{safe_tail(output)}" unless metrics

    log_success(format('%s：%.2f req/s', label, metrics[:qps]))
    metrics
  end

  def parse_benchmark_output(raw_output)
    output = raw_output.gsub(/\e\[[0-9;]*[A-Za-z]/, '').tr("\r", "\n")
    qps_matches = output.scan(/throughput summary:\s*([\d.]+)\s+requests per second/i)
    return nil if qps_matches.empty?

    metrics = { qps: qps_matches.last.first.to_f }
    latency = output.match(
      /latency summary.*?avg\s+min\s+p50\s+p95\s+p99\s+max\s*\n+\s*([\d.]+)\s+([\d.]+)\s+([\d.]+)\s+([\d.]+)\s+([\d.]+)\s+([\d.]+)/im
    )
    if latency
      metrics.merge!(
        avg_ms: latency[1].to_f,
        min_ms: latency[2].to_f,
        p50_ms: latency[3].to_f,
        p95_ms: latency[4].to_f,
        p99_ms: latency[5].to_f,
        max_ms: latency[6].to_f
      )
    end
    metrics
  end

  def load_exact_rdb_dataset
    command = redis_cli_base(REDIS_PORT, auth: qlite_auth) + ['--pipe']
    started = monotonic_time
    stdin = stdout = stderr = wait_thread = nil
    stdout_reader = stderr_reader = nil
    begin
      stdin, stdout, stderr, wait_thread = Open3.popen3(*command)
      stdout_reader = Thread.new { stdout.read }
      stderr_reader = Thread.new { stderr.read }
      buffer = String.new(capacity: RDB_PIPE_BUFFER_BYTES, encoding: Encoding::BINARY)
      RDB_KEYS.times do |index|
        key = rdb_key(index)
        value = rdb_value(index)
        buffer << "*3\r\n$3\r\nSET\r\n$#{key.bytesize}\r\n#{key}\r\n"
        buffer << "$#{RDB_VALUE_BYTES}\r\n"
        buffer << value
        buffer << "\r\n"
        next unless buffer.bytesize >= RDB_PIPE_BUFFER_BYTES

        stdin.write(buffer)
        buffer.clear
      end
      stdin.write(buffer) unless buffer.empty?
      stdin.close

      status = wait_with_timeout(wait_thread, timeout: RDB_TIMEOUT_SECONDS, label: 'redis-cli --pipe')
      output = stdout_reader.value
      error = stderr_reader.value
      raise PerfError, "RDB 数据加载失败: #{safe_tail(error)}" unless status.success?
      raise PerfError, "RDB 数据加载出现协议错误: #{safe_tail(output)}" unless output.match?(/errors:\s*0\b/i)

      seconds = monotonic_time - started
      {
        seconds: seconds.round(3),
        keys_per_second: (RDB_KEYS / seconds).round(2),
        redis_cli_summary: safe_tail(output, lines: 4)
      }
    ensure
      stdin&.close unless stdin&.closed?
      terminate_wait_thread(wait_thread) if wait_thread&.alive?
      stdout_reader&.join(2)
      stderr_reader&.join(2)
      stdout&.close unless stdout&.closed?
      stderr&.close unless stderr&.closed?
    end
  end

  def rdb_key(index)
    prefix, local_index = rdb_identity(index)
    format('%s:%012d', prefix, local_index)
  end

  def rdb_value(index)
    prefix, local_index = rdb_identity(index)
    digest = Digest::SHA256.digest("#{prefix}:#{local_index}")
    (digest * ((RDB_VALUE_BYTES.to_f / digest.bytesize).ceil)).byteslice(0, RDB_VALUE_BYTES)
  end

  def rdb_identity(index)
    if index < RDB_PRIMARY_KEYS
      ['data', index]
    else
      ['key', index - RDB_PRIMARY_KEYS]
    end
  end

  def redis_integer_command(port, arguments, auth: nil)
    Integer(redis_string_command(port, arguments, auth: auth).strip, 10)
  rescue ArgumentError
    raise PerfError, "Redis 整数响应解析失败: #{arguments.first}"
  end

  def redis_string_command(port, arguments, auth: nil)
    output, error, status = capture_command(
      redis_cli_base(port, auth: auth) + ['--raw'] + arguments,
      timeout: 30
    )
    raise PerfError, "Redis 命令 #{arguments.first} 失败: #{safe_tail(error)}" unless status.success?

    result = output.b
    return result unless result.getbyte(-1) == 10

    result.byteslice(0, result.bytesize - 1)
  end

  def redis_info(port, section)
    output = redis_string_command(port, ['INFO', section])
    output.each_line.each_with_object({}) do |line, result|
      key, value = line.strip.split(':', 2)
      result[key] = value if key && value
    end
  end

  def redis_cli_base(port, auth: nil)
    address = port == REFERENCE_REDIS_PORT ? REFERENCE_REDIS_ADDR : REDIS_ADDR
    command = [REDIS_CLI_BIN, '-h', address, '-p', port.to_s]
    command.concat(['--user', auth[:username], '-a', auth[:password], '--no-auth-warning']) if auth
    command
  end

  def capture_command(command, timeout:)
    stdin = stdout = stderr = wait_thread = nil
    stdout_reader = stderr_reader = nil
    begin
      stdin, stdout, stderr, wait_thread = Open3.popen3(*command)
      stdin.close
      stdout_reader = Thread.new { stdout.read }
      stderr_reader = Thread.new { stderr.read }
      status = wait_with_timeout(wait_thread, timeout: timeout, label: File.basename(command.first))
      [stdout_reader.value, stderr_reader.value, status]
    ensure
      terminate_wait_thread(wait_thread) if wait_thread&.alive?
      stdout_reader&.join(2)
      stderr_reader&.join(2)
      stdout&.close unless stdout&.closed?
      stderr&.close unless stderr&.closed?
    end
  end

  def wait_with_timeout(wait_thread, timeout:, label:)
    Timeout.timeout(timeout) { wait_thread.value }
  rescue Timeout::Error
    terminate_wait_thread(wait_thread)
    raise Timeout::Error, "#{label} 超过 #{timeout}s"
  end

  def terminate_wait_thread(wait_thread)
    return unless wait_thread

    pid = wait_thread.pid
    Process.kill('TERM', pid)
    Timeout.timeout(5) { wait_thread.value }
  rescue Timeout::Error
    Process.kill('KILL', pid)
    wait_thread.value
  rescue Errno::ESRCH, Errno::ECHILD
    nil
  end

  def stable_rss_kib(pid)
    samples = 5.times.filter_map do
      value = self.class.rss_kib(pid)
      sleep 0.1
      value
    end
    raise PerfError, "无法读取 PID #{pid} 的 RSS" if samples.empty?

    samples.sort[samples.length / 2]
  end

  def throughput_ratios(qlite, redis)
    %i[set get].to_h do |command|
      reference = redis.fetch(command).fetch(:qps)
      ratio = reference.positive? ? qlite.fetch(command).fetch(:qps) / reference * 100 : 0
      [command, ratio.round(1)]
    end
  end

  def safe_tail(text, lines: 12)
    text.to_s.lines.last(lines).join.strip.gsub(INSTANCE_PASSWORD, '[REDACTED]')
  end

  def monotonic_time
    Process.clock_gettime(Process::CLOCK_MONOTONIC)
  end

  def format_bytes(bytes)
    units = %w[B KiB MiB GiB TiB]
    value = bytes.to_f
    unit = units.shift
    while value >= 1024 && !units.empty?
      value /= 1024
      unit = units.shift
    end
    format('%.2f %s', value, unit)
  end

  def markdown
    lines = []
    lines << "# QLite Redis #{@report[:report][:version]} 性能优化报告"
    lines << ''
    lines << "> 生成时间：#{@report[:report][:generated_at]}"
    lines << "> 状态：#{@report[:report][:status]}"
    if @report[:report][:resumed_from]
      lines << "> 合并基线：#{@report[:report][:resumed_from]} " \
               "(#{@report[:report][:baseline_version]}，#{@report[:report][:baseline_generated_at]})"
    end
    lines << ''
    lines << '## 测试环境'
    lines << ''
    lines << '| 项目 | 值 |'
    lines << '| --- | --- |'
    lines << "| 主机 | #{@report[:environment][:host_cpu]} / #{@report[:environment][:logical_processors]} logical CPUs |"
    lines << "| 操作系统 | #{@report[:environment][:host_os]} |"
    lines << "| redis-server | `#{@report[:environment][:redis_server_version]}` |"
    lines << "| redis-benchmark | `#{@report[:environment][:redis_benchmark_version]}` |"
    lines << "| 运行前 load average | #{format_load_average(@report[:environment][:load_average_before_run])} |"
    lines << "| 运行后 load average | #{format_load_average(@report[:environment][:load_average_after_run])} |"
    lines << ''
    lines << '## 测试口径'
    lines << ''
    lines << '| 项目 | 值 |'
    lines << '| --- | ---: |'
    lines << "| QLite GOGC | #{@report[:configuration][:qlite_gogc]} |"
    lines << "| QLite Go 内存软上限 | #{format_bytes(@report[:configuration][:qlite_go_memory_limit_bytes])} |"
    lines << "| RDB 复现 GOGC | #{@report[:configuration][:rdb][:gogc]} |"
    lines << "| RDB 复现 Go 内存软上限 | #{format_bytes(@report[:configuration][:rdb][:go_memory_limit_bytes])} |"
    lines << "| 客户端连接数 | #{CLIENTS} |"
    lines << "| P=1 客户端线程数 | #{@report[:configuration][:p1][:client_threads]} |"
    lines << "| 256 B P=16 客户端线程数 | #{@report[:configuration][:p16][:client_threads]} |"
    lines << "| 请求缩放系数 | #{PERF_SCALE} |"
    lines << ''
    append_p1_markdown(lines)
    append_p16_markdown(lines)
    append_keyspace_markdown(lines)
    append_rdb_markdown(lines)
    if @report[:report][:error]
      lines << '## 失败信息'
      lines << ''
      lines << "```text\n#{@report[:report][:error]}\n```"
      lines << ''
    end
    lines << '## 清理'
    lines << ''
    lines << '- 脚本只向自己启动并持有的精确 PID 发送信号，不使用 `pkill` / `killall`。'
    lines << "- 临时目录已删除：#{@report[:cleanup][:temporary_directory_removed] ? '是' : '否'}。"
    lines << ''
    lines.join("\n")
  end

  def append_p1_markdown(lines)
    phase = @report[:phases][:p1_256byte_no_pipeline]
    return unless phase

    append_256byte_throughput_markdown(lines, phase, '## 1. 256 B、无 Pipeline（P=1）')
  end

  def append_p16_markdown(lines)
    phase = @report[:phases][:p16_256byte_pipeline]
    return unless phase

    pipeline = @report[:configuration][:p16][:pipeline]
    heading = "## 2. 256 B、Pipeline 深度 #{pipeline}（P=#{pipeline}）"
    append_256byte_throughput_markdown(lines, phase, heading)
    lines << "> P=#{pipeline} 是每连接的 Pipeline 深度；本轮为 #{CLIENTS} 连接、" \
             "#{@report[:configuration][:p16][:client_threads]} 个客户端线程。"
    lines << ''
  end

  def append_256byte_throughput_markdown(lines, phase, heading)
    lines << heading
    lines << ''
    lines << '| 命令 | QLite req/s | Redis req/s | QLite / Redis | QLite P99 | Redis P99 |'
    lines << '| --- | ---: | ---: | ---: | ---: | ---: |'
    %i[set get].each do |command|
      qlite = phase[:qlite][command]
      redis = phase[:redis][command]
      lines << format(
        '| %s | %s | %s | %.1f%% | %s | %s |',
        command.to_s.upcase,
        format_number(qlite[:qps]),
        format_number(redis[:qps]),
        phase[:qlite_to_redis_percent][command],
        format_ms(qlite[:p99_ms]),
        format_ms(redis[:p99_ms])
      )
    end
    lines << ''
  end

  def append_keyspace_markdown(lines)
    phase = @report[:phases][:three_byte_million_keyspace]
    return unless phase

    lines << '## 3. 3 B、100 万随机 keyspace'
    lines << ''
    lines << '| 指标 | QLite | Redis | QLite / Redis |'
    lines << '| --- | ---: | ---: | ---: |'
    lines << "| SET req/s | #{format_number(phase[:qlite][:set][:qps])} | #{format_number(phase[:redis][:set][:qps])} | #{phase[:qlite_to_redis_percent][:set]}% |"
    lines << "| GET req/s | #{format_number(phase[:qlite][:get][:qps])} | #{format_number(phase[:redis][:get][:qps])} | #{phase[:qlite_to_redis_percent][:get]}% |"
    lines << "| 实际 key 数 | #{format_number(phase[:qlite][:keys])} | #{format_number(phase[:redis][:keys])} | - |"
    lines << "| RSS 增量 | #{format_bytes(phase[:qlite][:rss_delta_kib] * 1024)} | #{format_bytes(phase[:redis][:rss_delta_kib] * 1024)} | #{phase[:rss_delta_ratio]}x |"
    lines << "| 账面 / used memory | #{format_bytes(phase[:qlite][:accounted_bytes])} | #{format_bytes(phase[:redis][:used_memory_bytes])} | - |"
    lines << ''
  end

  def append_rdb_markdown(lines)
    phase = @report[:phases][:rdb_streaming_dump]
    return unless phase

    dataset = phase[:dataset]
    dump = phase[:dump]
    reload = phase[:reload]
    lines << '## 4. RDB 流式快照峰值与重载'
    lines << ''
    lines << '| 指标 | 结果 |'
    lines << '| --- | ---: |'
    lines << "| 数据集 | #{format_number(dataset[:keys])} keys × #{format_number(dataset[:value_bytes])} B |"
    lines << "| key 分组 | #{format_number(RDB_PRIMARY_KEYS)} `data:*` + #{format_number(RDB_HOT_KEYS)} `key:*` |"
    lines << '| value 内容 | 每 key 独立 SHA-256 原始二进制摘要确定性填充（含非 UTF-8 字节） |'
    lines << "| 原始 value 总量 | #{format_bytes(dataset[:raw_value_bytes])} |"
    lines << "| 加载速度 | #{format_number(dataset[:load_keys_per_second])} keys/s |"
    lines << "| 快照格式 | #{dump[:format]} |"
    lines << "| 快照耗时 | #{dump[:seconds]} s |"
    lines << "| 快照文件 | #{format_bytes(dump[:snapshot_bytes])} |"
    lines << "| dump 前 RSS | #{format_bytes(dump[:rss_before_kib] * 1024)} |"
    lines << "| dump 峰值 RSS | #{format_bytes(dump[:peak_rss_kib] * 1024)} |"
    lines << "| dump 峰值增量 | #{format_bytes(dump[:peak_delta_kib] * 1024)} |"
    lines << "| dump 前 Go heap | #{format_bytes(dump[:go_heap_before_bytes])} |"
    lines << "| dump 峰值 Go heap | #{format_bytes(dump[:peak_go_heap_bytes])} |"
    lines << "| 重载至可用耗时 | #{reload[:seconds_until_ready]} s |"
    lines << "| 重载峰值 RSS | #{format_bytes(reload[:peak_rss_kib] * 1024)} |"
    lines << "| 重载 key / value 校验 | #{reload[:validation_passed] ? '通过' : '失败'} |"
    lines << ''
  end

  def format_number(value)
    integer, fraction = format('%.2f', value.to_f).split('.')
    grouped = integer.reverse.scan(/.{1,3}/).join(',').reverse
    value.to_f == value.to_i ? grouped : "#{grouped}.#{fraction}"
  end

  def format_ms(value)
    value ? format('%.3f ms', value) : '-'
  end

  def format_load_average(value)
    return '不可用' unless value.is_a?(Array) && !value.empty?

    value.map { |item| format('%.2f', item) }.join(' / ')
  end
end

runner = PerfOptimizationRunner.new
runner.run
exit(runner.success? ? 0 : 1)
