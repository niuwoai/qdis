# frozen_string_literal: true

module P1
  module Streams
    BLOCK_MS = 150
    HOLD = 0.12 * Rc3P0::TIME_SCALE
    WAIT_LIMIT = 2 * Rc3P0::TIME_SCALE
    READ_GROUP = %w[XREADGROUP GROUP g c].freeze

    def blocking_read(command)
      group = command == 'XREADGROUP'
      prefix = group ? READ_GROUP : ['XREAD']
      cursor = group ? '>' : '$'
      @node.client do |reader|
        %w[a b].each do |key|
          reader.expect('1-0', 'XADD', key, '1-0', 'f', 'old')
          reader.expect('OK', 'XGROUP', 'CREATE', key, 'g', '$') if group
        end
        started = clock
        reader.expect(nil, *prefix, 'BLOCK', BLOCK_MS, 'STREAMS', 'a', cursor)
        elapsed = clock - started
        check(elapsed.between?(BLOCK_MS / 1000.0 - 0.02, WAIT_LIMIT), '空读 BLOCK 提前返回或超时过长')
        @node.client do |writer|
          # 两条连接均就绪后再计时。其他流有新消息也不能提前结束本次等待。
          waiting = Thread.new do
            Thread.current.report_on_exception = false
            reader.call(*prefix, 'BLOCK', 0, 'COUNT', 1, 'STREAMS', 'a', 'b', cursor, cursor)
          end
          begin
            check(!waiting.join(HOLD), 'BLOCK 0 在写入前返回')
            writer.expect('1-0', 'XADD', 'other', '1-0', 'f', 'other')
            check(!waiting.join(HOLD), '无关流误唤醒读取')
            writer.expect('2-0', 'XADD', 'b', '2-0', 'f', 'new')
            check(waiting.join(WAIT_LIMIT), 'XADD 未及时唤醒读取')
            check(waiting.value == [['b', [['2-0', %w[f new]]]]], '唤醒后返回了错误的流或历史数据')
          ensure
            # Client.call 有硬超时，收回线程后才能关闭连接并结束进程。
            waiting.join
          end
          reader.expect('PONG', 'PING')
          verify_pending(reader, 'b', 'g', [['2-0', 'c', 1]]) if group
        end
      end
    end

    def verify_pending(c, key, group, expected)
      rows = c.call('XPENDING', key, group, '-', '+', expected.size + 1)
      check(rows.is_a?(Array) && rows.all? { |row| row.is_a?(Array) && row.size == 4 } &&
            rows.map { |row| row.values_at(0, 1, 3) } == expected, 'PEL 消息 ID、归属或投递次数变化')
    end

    def history
      @node.client do |c|
        entries = %w[1-0 1-1 2-0].map { |id| [id, ['f', id]] }
        entries.each { |id, fields| c.expect(id, 'XADD', 's', id, *fields) }
        c.expect([['s', entries.drop(1)]], 'XREAD', 'STREAMS', 's', '1-0')
        c.expect('OK', 'XGROUP', 'CREATE', 's', 'g', 0)
        c.expect([['s', entries]], *READ_GROUP, 'STREAMS', 's', '>')
        c.expect([['s', [entries[1]]]], *READ_GROUP, 'COUNT', 1, 'STREAMS', 's', '1-0')
        verify_pending(c, 's', 'g', [['1-0', 'c', 1], ['1-1', 'c', 2], ['2-0', 'c', 1]])
        c.expect(1, 'XDEL', 's', '1-1')
        c.expect([['s', [['1-1', nil], entries.last]]], *READ_GROUP, 'STREAMS', 's', '1-0')
        c.expect([['s', []]], *READ_GROUP, 'BLOCK', 0, 'STREAMS', 's', '2-0')
        c.expect([['s', []]], 'XREADGROUP', 'GROUP', 'g', 'other', 'STREAMS', 's', 0)
        c.expect(nil, *READ_GROUP, 'STREAMS', 's', '>')
      end
    end

    def payload(c, key)
      bytes = c.call('DUMP', key)
      check(bytes.is_a?(String) && !bytes.empty?, 'DUMP 缺少有效载荷')
      bytes
    end

    def dump_values
      bytes = Commands::BINARY
      field = Commands::FIELD
      @node.client do |c|
        c.expect(nil, 'DUMP', 'missing')
        c.expect('OK', 'SET', 'str', bytes)
        c.expect(1, 'HSET', 'hash', field, bytes)
        c.expect(2, 'RPUSH', 'list', bytes, field)
        c.expect(1, 'SADD', 'set', bytes)
        c.expect(1, 'ZADD', 'z', '1.5', bytes)
        c.expect(1, 'PFADD', 'hll', 'one', 'two')
        [ ['str', bytes, 'GET'], ['hash', bytes, 'HGET', field], ['list', [bytes, field], 'LRANGE', 0, -1],
          ['set', 1, 'SISMEMBER', bytes], ['z', '1.5', 'ZSCORE', bytes], ['hll', 2, 'PFCOUNT'] ].each do |key, value, cmd, *args|
          c.expect('OK', 'RESTORE', 'dst', Commands::TTL_MS, payload(c, key), 'REPLACE')
          c.expect(value, cmd, 'dst', *args)
          ttl = c.call('PTTL', 'dst')
          check(ttl.is_a?(Integer) && (1..Commands::TTL_MS).cover?(ttl), 'RESTORE 的 TTL 未生效')
        end
        expires = c.call('PEXPIRETIME', 'dst')
        broken = payload(c, 'str')
        broken.setbyte(-1, broken.getbyte(-1) ^ 1)
        c.reject(/\AERR .*checksum/i, 'RESTORE', 'dst', 0, broken, 'REPLACE')
        c.expect(expires, 'PEXPIRETIME', 'dst')
        c.expect(2, 'PFCOUNT', 'dst')
      end
    end

    def dump_stream
      group = Commands::FIELD
      owner = Commands::BINARY
      entry = ['1-0', [group, owner]]
      @node.client do |c|
        c.expect('1-0', 'XADD', 's', '1-0', group, owner)
        c.expect('2-0', 'XADD', 's', '2-0', 'f', 'deleted')
        c.expect('OK', 'XGROUP', 'CREATE', 's', group, 0)
        c.expect([['s', [entry, ['2-0', %w[f deleted]]]]], 'XREADGROUP', 'GROUP', group, 'c', 'STREAMS', 's', '>')
        c.expect([entry], 'XCLAIM', 's', group, owner, 0, '1-0', 'RETRYCOUNT', 7)
        c.expect(1, 'XDEL', 's', '2-0')
        c.expect('OK', 'RESTORE', 'dst', 0, payload(c, 's'))
        c.expect([entry], 'XRANGE', 'dst', '-', '+')
        groups = c.call('XINFO', 'GROUPS', 'dst')
        check(groups.is_a?(Array) && groups.size == 1 &&
              flat_map(groups.first).values_at('name', 'consumers', 'pending', 'last-delivered-id') == [group, 2, 2, '2-0'],
              'DUMP 往返后组、消费者或投递游标丢失')
        expected = [['1-0', owner, 7], ['2-0', 'c', 1]]
        verify_pending(c, 'dst', group, expected)
        c.expect([['dst', [entry]]], 'XREADGROUP', 'GROUP', group, owner, 'STREAMS', 'dst', 0)
        c.expect([['dst', [['2-0', nil]]]], 'XREADGROUP', 'GROUP', group, 'c', 'STREAMS', 'dst', 0)
        c.expect(2, 'XACK', 'dst', group, '1-0', '2-0')
        verify_pending(c, 's', group, expected)
      end
    end
  end
end
