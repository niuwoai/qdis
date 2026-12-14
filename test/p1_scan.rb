# frozen_string_literal: true

module P1
  module Scan
    SIZE = 4096
    BATCH = 128
    COUNT = 10
    # COUNT 是提示。宽松上限只拦截大集合一次倾倒和异常大页，不假定游标为数组下标。
    PAGE_FACTOR = 16
    REMOVE = { 'SCAN' => 'DEL', 'HSCAN' => 'HDEL', 'SSCAN' => 'SREM', 'ZSCAN' => 'ZREM' }.freeze

    def scan(cmd)
      @node.client do |c|
        items = SIZE.times.to_h { |i| ["#{i.even? ? 'even' : 'odd'}:#{i}", i.to_s] }
        items.each_slice(BATCH) do |batch|
          case cmd
          when 'SCAN' then c.expect('OK', 'MSET', *batch.flatten)
          when 'HSCAN' then c.expect(batch.size, 'HSET', 'bucket', *batch.flatten)
          when 'SSCAN' then c.expect(batch.size, 'SADD', 'bucket', *batch.map(&:first))
          when 'ZSCAN' then c.expect(batch.size, 'ZADD', 'bucket', *batch.flat_map(&:reverse))
          end
        end
        key = cmd == 'SCAN' ? [] : ['bucket']
        c.reject(Commands::SYNTAX, cmd, *key, 'invalid')
        c.reject(Commands::SYNTAX, cmd, *key, 0, 'COUNT', 0)
        # 删除已读页中的成员。依赖紧凑下标的实现会把未读成员搬入已读区，产生漏读。
        deleted = scan_pages(c, cmd, key, items, [], remove: true)
        items.delete(deleted)
        options = ['MATCH', 'even:*']
        if cmd == 'SCAN'
          c.expect(1, 'HSET', 'even:hash', 'f', 'v')
          options += %w[TYPE string]
        end
        scan_pages(c, cmd, key, items.select { |name, _| name.start_with?('even:') }, options)
      end
    end

    def scan_pages(c, cmd, key, expected, options, remove: false)
      width = %w[HSCAN ZSCAN].include?(cmd) ? 2 : 1
      cursor = '0'
      visited = {}
      seen = {}
      deleted = nil
      loop do
        check(!visited[cursor] && visited.size <= SIZE, '扫描游标循环或未收敛')
        # 前两页复现 COUNT 10 的删除场景，随后加大提示值，验证续扫不依赖固定页长。
        count = visited.size < 2 ? COUNT : BATCH
        visited[cursor] = true
        response = c.call(cmd, *key, cursor, 'COUNT', count, *options)
        check(response.is_a?(Array) && response.size == 2, '扫描回复不是两元素数组')
        cursor, values = response
        check(cursor.is_a?(String) && /\A\d+\z/.match?(cursor), '扫描游标格式错误')
        check(values.is_a?(Array) && values.length % width == 0, '扫描页数据不完整')
        check(values.length <= count * PAGE_FACTOR * width, '扫描返回异常大页')
        values.each_slice(width) do |name, value|
          check(expected.key?(name) && (width == 1 || expected[name] == value), '扫描返回意外成员、值或分值')
          seen[name] = true # 扫描允许重复
        end
        if remove && !deleted && !values.empty?
          check(cursor != '0', '删除前扫描已结束')
          deleted = values.first
          c.expect(1, REMOVE.fetch(cmd), *key, deleted)
        end
        break if cursor == '0'
      end
      check(seen.size == expected.size, '扫描漏掉全程存在的成员')
      deleted
    end
  end
end
