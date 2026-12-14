# frozen_string_literal: true

require 'digest'
require_relative 'rc3_p0_helper'

# 只在本次创建的两个空目录之间复制测试数据，不复用任何现有实例或 Pebble 目录。
module P1Upgrade
  FROM = '1.17.0-rc3'
  TO = '1.18.0-rc1'
  MODES = %w[memory disk_kv].freeze
  NAMES = Array.new(40, &:to_s).freeze
  RAW = "\xff\x00\x81".b.freeze
  STATS = "tenants/#{Rc3P0::DEFAULT_TENANT}/stats"
  TTL_MS = 3_600_000
  SCAN_COUNT = 3
  INDEX_BYTES = 32
  SET_THRESHOLD = 16

  class Suite
    include Rc3P0::Checks

    def initialize(old_binary, new_binary, output)
      @old_binary, @new_binary, @output = old_binary, new_binary, output
    end

    def run
      Dir.mkdir(@output, 0o700)
      cases = MODES.product([true, false]).map do |storage, aof|
        row = { storage: storage, aof: aof }
        begin
          Dir.mktmpdir('qdis-upgrade-') { |dir| verify(dir, storage, aof, row) }
          row[:passed] = true
        rescue StandardError => e
          row[:passed] = false
          row[:error] = e.is_a?(Rc3P0::Failure) ? e.message : e.class.name
        end
        row
      end
      failed = cases.count { |row| !row[:passed] }
      data = { from: FROM, to: TO, total: cases.size, failed: failed, cases: cases }
      File.open(File.join(@output, 'upgrade.json'), 'wx', 0o600) { |f| f.puts JSON.pretty_generate(data) }
      File.open(File.join(@output, 'upgrade.md'), 'wx', 0o600) do |f|
        f.puts "# QDis 升级验证 #{FROM} → #{TO}", '', '| 存储 | AOF | 升级前 B | 升级后 B | 源文件未变 | 结果 |', '|---|---|---:|---:|---|---|'
        cases.each do |r|
          f.puts "| #{r[:storage]} | #{r[:aof]} | #{r[:used_before]} | #{r[:used_after]} | #{r[:source_unchanged]} | #{r[:error] || '通过'} |"
        end
      end
      puts "升级 #{cases.size} 项，失败 #{failed} 项"
      failed.zero?
    end

    private

    def verify(dir, mode, aof, row)
      secret = SecureRandom.hex(32)
      source = Rc3P0::Node.new(dir, @old_binary, secret, aof: aof)
      target = Rc3P0::Node.new(dir, @new_binary, secret, aof: aof)
      expiry = (Time.now.to_f * 1000).to_i + TTL_MS
      begin
        source.start
        check(source.version == FROM, '旧版服务版本不符')
        source.create(mode: mode)
        source.client do |c|
          c.expect('OK', 'SET', 'b', RAW, 'PXAT', expiry)
          c.expect(NAMES.size, 'HSET', 'h', *NAMES.flat_map { |i| [i, i] })
          c.expect(NAMES.size, 'SADD', 's', *NAMES)
          c.expect(NAMES.size, 'ZADD', 'z', *NAMES.flat_map { |i| [i, i] })
        end
        source.rewrite if aof
        source.client do |c|
          c.expect(11, 'HINCRBY', 'h', 10, 1)
          # rc3 的空目标查询只读，但会将原命令写入日志。新版回放不能创建空键。
          result = c.call('GEOSEARCHSTORE', '', 'z', 'FROMMEMBER', '1', 'BYRADIUS', 1, 'km')
          check(result.is_a?(Array) && !result.empty?, '旧版空目标语义不符')
          c.expect(0, 'EXISTS', '')
        end
        row[:used_before] = usage(source, mode)
        source.stop
        files = aof ? %i[rdb aof] : %i[rdb]
        digest = -> { files.map { |f| Digest::SHA256.file(source.public_send(f)).hexdigest } }
        original = digest.call
        files.each do |file|
          File.open(source.public_send(file), 'rb') do |src|
            File.open(target.public_send(file), 'wx', 0o600) { |dst| IO.copy_stream(src, dst) }
          end
        end
        target.start
        check(target.version == TO, '新版服务版本不符')
        row[:used_after] = usage(target, mode)
        expected = INDEX_BYTES * (2 * NAMES.size + [NAMES.size - SET_THRESHOLD, 0].max)
        check(row[:used_after] - row[:used_before] == expected, '扫描索引新增用量不符')
        target.client do |c|
          c.expect(RAW, 'GET', 'b')
          c.expect(expiry, 'PEXPIRETIME', 'b')
          c.expect('11', 'HGET', 'h', 10)
          c.expect(0, 'EXISTS', '')
          %w[HSCAN SSCAN ZSCAN].each { |cmd| verify_scan(c, cmd) }
          c.expect(1, 'COPY', 'b', 'b', 'DB', 1)
          c.expect(1, 'ZADD', 'z', 'GT', 'CH', 44, 1)
        end
        target.restart
        target.client do |c|
          c.expect('44', 'ZSCORE', 'z', 1)
          c.expect('OK', 'SELECT', 1)
          c.expect(RAW, 'GET', 'b')
          c.expect(expiry, 'PEXPIRETIME', 'b')
        end
        target.stop
        row[:source_unchanged] = original == digest.call
        check(row[:source_unchanged], '升级改动了旧版输入文件')
      ensure
        begin
          source.stop
        ensure
          target.stop
        end
      end
    end

    def usage(node, mode)
      stats = node.get(STATS)
      check(stats.fetch('storage_mode') == mode, '存储模式不符')
      stats.fetch('used_bytes')
    end

    def verify_scan(c, cmd)
      cursor, seen, pages = '0', [], 0
      loop do
        cursor, rows = c.call(cmd, cmd[0].downcase, cursor, 'COUNT', SCAN_COUNT)
        seen.concat(rows.each_slice(cmd == 'SSCAN' ? 1 : 2).map(&:first))
        pages += 1
        check(pages <= NAMES.size, '扫描游标未终止')
        break if cursor == '0'
      end
      check(seen.sort == NAMES.sort && pages > 1, '升级后扫描索引不完整')
    end
  end
end

if $PROGRAM_NAME == __FILE__
  abort '需要旧版服务、新版服务及新报告目录的绝对路径' unless ARGV.size == 3 && ARGV.all? { |s| s.start_with?('/') } && ARGV.take(2).all? { |s| File.file?(s) && File.executable?(s) }
  exit(P1Upgrade::Suite.new(*ARGV).run ? 0 : 1)
end
