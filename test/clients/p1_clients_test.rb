# frozen_string_literal: true

# 只检查运行器的退出状态、报告和子进程边界，不把合成结果当作客户端兼容性证据。
require 'minitest/autorun'
require 'rbconfig'
require_relative '../p1_clients'

class P1ClientsTest < Minitest::Test
  Matrix = P1Clients::Matrix
  PHASES = P1Clients::PHASES

  def setup
    @matrix = Matrix.new
    @row = { version: '1.2.3', checks: PHASES.to_h { |phase| [phase, 'not_run'] } }
  end

  def test_missing_dependencies_never_pass_and_reports_agree
    result = @matrix.stub(:command, nil) { @matrix.run }
    assert_equal 3, Matrix.exit_code(result)
    assert_equal P1Clients::CLIENTS, result[:cases].map { |row| row[:client] }
    result[:cases].each do |row|
      assert_equal 'unavailable', row[:status]
      assert_nil row[:version]
      assert_equal ['not_run'], row[:checks].values.uniq
    end
    Dir.mktmpdir('p1-report-test-') do |root|
      markdown, = capture_io { Matrix.report(result, root) }
      markdown.force_encoding(Encoding::UTF_8)
      json = File.read(File.join(root, 'p1_clients.json'), encoding: Encoding::UTF_8)
      assert_equal JSON.parse(JSON.generate(result)), JSON.parse(json)
      assert_equal markdown, File.read(File.join(root, 'p1_clients.md'), encoding: Encoding::UTF_8)
      assert_equal 4, markdown.scan('不可用').size
      assert_equal 16, markdown.scan('未执行').size
    end
  end

  def test_probe_records_only_a_valid_version_and_never_runs_scenarios
    command = [RbConfig.ruby, '--disable-gems', '-e', 'puts "P1 version 1.2.3"']
    row = @matrix.stub(:command, command) { @matrix.send(:scenario, 'redis-py') }
    assert_equal 'available', row[:status]
    assert_equal '1.2.3', row[:version]
    assert_equal ['not_run'], row[:checks].values.uniq
  end

  def test_bad_probe_is_a_redacted_failure_even_when_other_dependencies_are_missing
    command = [RbConfig.ruby, '--disable-gems', '-e', 'warn "private-diagnostic"; puts "P1 version private-value"']
    row = @matrix.stub(:command, command) { @matrix.send(:scenario, 'redis-py') }
    assert_equal 'failed', row[:status]
    assert_nil row[:version]
    refute_includes JSON.generate(row), 'private-'
    assert_equal 1, Matrix.exit_code(cases: [{ status: 'unavailable' }, row])
  end

  def test_partial_output_marks_failed_phase_and_leaves_later_phases_unrun
    assert_raises(Rc3P0::Failure) do
      @matrix.send(:validate, @row, false, ['version 1.2.3', 'handshake', 'pipeline'])
    end
    assert_equal %w[passed passed failed not_run], @row[:checks].values
  end

  def test_all_markers_still_require_successful_exit_and_the_probed_version
    [[false, '1.2.3'], [true, '1.2.4']].each do |ok, version|
      assert_raises(Rc3P0::Failure) { @matrix.send(:validate, @row, ok, ["version #{version}", *PHASES]) }
    end
    @matrix.send(:validate, @row, true, ['version 1.2.3', *PHASES])
    assert_equal ['passed'], @row[:checks].values.uniq
  end

  def test_interrupted_adapter_is_reaped
    command = [RbConfig.ruby, '--disable-gems', '-e', 'IO.pipe { |reader, _writer| reader.read }']
    wait = Process.method(:wait)
    reaped = nil
    Process.stub(:wait, ->(pid) { reaped = wait.call(pid) }) do
      assert_raises(Timeout::Error) { @matrix.send(:execute, {}, command, timeout: 0.25) }
    end
    assert_operator reaped, :>, 0
  end
end
