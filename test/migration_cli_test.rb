# frozen_string_literal: true

# 只运行自己创建的回环节点。实测默认预检、跨产品导入、冲突拒绝和 QDis 原生复制。
require_relative 'p1_test'
require 'open3'

module MigrationCLI
  class Local < Rc3P0::Node
    attr_reader :redis_port
  end

  class Reference < P1::ReferenceNode
    attr_reader :redis_port
  end

  class Suite
    include Rc3P0::Checks
    RAW = "\x00\xff\x80\r\n".b.freeze
    TENANT = Rc3P0::DEFAULT_TENANT
    EXPECTED_TYPES = %w[hash list set stream string zset].freeze

    def initialize(binary, tool, redis, output)
      @binary, @tool, @redis, @output = binary, tool, redis, output
      @secret = SecureRandom.hex(24)
      @results = []
    end

    def run
      Dir.mkdir(@output, 0o700)
      @started = true
      Dir.mktmpdir('migration-') do |dir|
        @root = dir
        @ref = Reference.new(dir, @redis, nil, aof: false)
        @src = Local.new(dir, @binary, @secret)
        @dst = Local.new(dir, @binary, @secret)
        begin
          @ref.start
          @src.start.create(policy: 'noeviction')
          @dst.start.create(mode: 'disk_kv', policy: 'noeviction')
          redis_import
          native_import
        ensure
          [@dst, @src, @ref].each do |node|
            node.stop
          rescue StandardError => e
            @results << { name: '关闭隔离节点', error: e.class.to_s }
          end
        end
      end
    rescue StandardError => e
      @results << { name: '迁移演练', error: e.is_a?(Rc3P0::Failure) ? e.message : e.class.to_s }
    ensure
      report if @started
    end

    def execute
      check(!File.exist?(@output), '报告目录已存在')
      run
      !@results.empty? && @results.none? { |r| r[:error] }
    end

    private

    def invoke(name, mode, native: false, blocked: false)
      dir = File.join(@output, "case-#{@results.size}")
      env = { 'QDIS_MIGRATE_TARGET_PASSWORD' => @secret, 'HOME' => @root, 'TMPDIR' => @root }
      args = ['-report-dir', dir, '-from', native ? 'qdis' : 'redis7', '-source',
              "127.0.0.1:#{(native ? @src : @ref).redis_port}", '-target', "127.0.0.1:#{@dst.redis_port}",
              '-target-user', TENANT, '-target-db', native ? '2' : '1']
      if native
        env['QDIS_MIGRATE_SOURCE_PASSWORD'] = @secret
        args.concat(['-source-user', TENANT])
      end
      args.concat(['-mode', mode]) unless mode == 'check'
      args << '-ack-limits' if mode == 'apply'
      log, status = Open3.capture2e(env, @tool, *args, unsetenv_others: true, chdir: @root, rlimit_core: 0)
      json = File.binread(File.join(dir, 'report.json'))
      md = File.binread(File.join(dir, 'report.md'))
      check([log, json, md].none? { |data| data.include?(@secret) || data.include?('fixture-') }, '输出包含敏感字段')
      data = JSON.parse(json)
      check(status.exitstatus == (blocked ? 1 : 0), "#{name} 退出状态不符，问题代码 #{data.fetch('issues').keys.join(',')}")
      check(data['scanned'].positive? && data['status'] == (blocked ? 'blocked' : mode == 'check' ? 'ready' : 'verified'), "#{name} 报告状态错误")
      yield data
      @results << { name: name, scanned: data['scanned'], written: data['restore_acknowledged'], verified: data['verified'] }
    end

    def redis_import
      deadline = (Time.now.to_f * 1000).to_i + 1_800_000
      @ref.client do |c|
        c.expect('OK', 'SET', 'fixture-raw', RAW, 'PXAT', deadline)
        c.expect(2, 'RPUSH', 'fixture-list', RAW, 'b')
        c.expect(2, 'SADD', 'fixture-set', RAW, 'c')
        c.expect(1, 'HSET', 'fixture-hash', RAW, RAW)
        c.expect(1, 'ZADD', 'fixture-z', '2.5', RAW)
        c.expect('1-0', 'XADD', 'fixture-stream', '1-0', 'f', RAW, 'f', 'b')
      end
      invoke('Redis 只读预检', 'check') do |r|
        check(r['types'].keys.sort == EXPECTED_TYPES && r['initially_missing'] == 6 && r['keys_with_ttl'] == 1 && r['binary_candidates'].positive?, '预检类型、TTL 或二进制计数错误')
      end
      @dst.client { |c| c.expect('OK', 'SELECT', 1); c.expect(0, 'DBSIZE') }
      invoke('Redis 六种类型导入', 'apply') { |r| check(r['restore_acknowledged'] == 6 && r['verified'] == 6, '写入校验不完整') }
      @dst.restart
      @dst.client do |c|
        c.expect('OK', 'SELECT', 1)
        c.expect(RAW, 'GET', 'fixture-raw')
        c.expect(deadline, 'PEXPIRETIME', 'fixture-raw')
        c.expect([['1-0', ['f', RAW, 'f', 'b']]], 'XRANGE', 'fixture-stream', '-', '+')
      end
      invoke('重启后逐键校验', 'verify') { |r| check(r['verified'] == 6, '重启校验不完整') }
      invoke('重复导入零写入', 'apply') { |r| check(r['already_matching'] == 6 && r['restore_acknowledged'].zero?, '重跑发生额外写入') }
      @ref.client do |c|
        c.expect('OK', 'SET', 'fixture-raw', 'changed')
        c.expect(1, 'PFADD', 'fixture-hll', 'x')
        c.expect('OK', 'XGROUP', 'CREATE', 'fixture-stream', 'g', 0)
        c.call('XREADGROUP', 'GROUP', 'g', 'worker', 'STREAMS', 'fixture-stream', '>')
      end
      invoke('冲突、Redis HLL 和消费组阻断', 'apply', blocked: true) do |r|
        check(r['hll_candidates'] == 1 && r['groups'] == 1 && r['pending'] == 1 && r['issues'].key?('target_value_conflict') && r['restore_acknowledged'].zero?, '阻断项或写入数不符')
      end
      @dst.client { |c| c.expect('OK', 'SELECT', 1); c.expect(RAW, 'GET', 'fixture-raw'); c.expect(6, 'DBSIZE') }
    end

    def native_import
      @src.client do |c|
        c.expect('1-0', 'XADD', 'fixture-native', '1-0', RAW, RAW)
        c.expect('OK', 'XGROUP', 'CREATE', 'fixture-native', 'g', 0)
        c.call('XREADGROUP', 'GROUP', 'g', 'worker', 'STREAMS', 'fixture-native', '>')
        c.expect(1, 'PFADD', 'fixture-hll', 'x')
      end
      invoke('QDis 原生 HLL 和消费组导入', 'apply', native: true) do |r|
        check(r['pending'] == 1 && r['groups'] == 1 && r['verified'] == 2, '原生导入遗漏组状态')
      end
      @dst.restart
      invoke('原生状态重启校验', 'verify', native: true) { |r| check(r['verified'] == 2, '原生重启校验不完整') }
    end

    def report
      summary = { qdis: @dst&.version, redis: @ref&.version, cases: @results, total: @results.size, failed: @results.count { |r| r[:error] } }
      File.open(File.join(@output, 'migration.json'), 'wx', 0o600) { |f| f.puts JSON.pretty_generate(summary) }
      File.open(File.join(@output, 'migration.md'), 'wx', 0o600) do |f|
        f.puts '# 迁移 CLI 隔离验收', '', "QDis #{summary[:qdis]} / Redis #{summary[:redis]}", ''
        @results.each { |r| f.puts "- #{r[:name]}　#{r[:error] || '通过'}" }
      end
      puts "迁移 #{summary[:total]} 项，失败 #{summary[:failed]} 项"
    end
  end
end

if $PROGRAM_NAME == __FILE__
  abort '需要 QDis、迁移工具、Redis 及新报告目录的绝对路径' unless ARGV.size == 4 && ARGV.all? { |s| s.start_with?('/') } && ARGV.take(3).all? { |s| File.file?(s) && File.executable?(s) }
  exit(MigrationCLI::Suite.new(*ARGV).execute ? 0 : 1)
end
