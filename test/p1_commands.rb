# frozen_string_literal: true

module P1
  module Commands
    MIN_INT = -(2**63)
    MAX_INT = 2**63 - 1
    INTEGER_ERROR = /\AERR .*integer/i
    OVERFLOW = /\AERR .*overflow/i
    SYNTAX = /\AERR\b/
    BINARY = "\x00\xff\x80\r\n".b.freeze
    FIELD = "f\xfe\x00".b.freeze
    TTL_MS = 120_000 * Rc3P0::TIME_SCALE

    def integers
      @node.client do |c|
        ['001', '-0', '+1', ' 1', '1 ', '1.0', '', "1\x00", MAX_INT + 1, MIN_INT - 1].each do |bad|
          c.expect('OK', 'SET', 'n', bad, 'PX', TTL_MS)
          expires = c.call('PEXPIRETIME', 'n')
          check(expires.is_a?(Integer) && expires.positive?, '计数器缺少原始 TTL')
          %w[INCR DECR].each { |cmd| c.reject(INTEGER_ERROR, cmd, 'n') }
          c.expect(bad.to_s, 'GET', 'n')
          c.expect(expires, 'PEXPIRETIME', 'n')
          c.expect(1, 'HSET', 'h', 'f', bad)
          c.reject(INTEGER_ERROR, 'HINCRBY', 'h', 'f', 1)
          c.expect(bad.to_s, 'HGET', 'h', 'f')
          c.expect(1, 'DEL', 'h')
          %w[INCRBY DECRBY].each { |cmd| c.reject(INTEGER_ERROR, cmd, 'absent', bad) }
          c.reject(INTEGER_ERROR, 'HINCRBY', 'h', 'f', bad)
          c.expect(0, 'EXISTS', 'absent', 'h')
        end
        [[MAX_INT, 1], [MIN_INT, -1]].each do |bound, step|
          c.expect(bound, 'INCRBY', 'counter', bound)
          c.expect(bound, 'HINCRBY', 'hash', 'f', bound)
          c.reject(OVERFLOW, 'INCRBY', 'counter', step)
          c.reject(OVERFLOW, 'DECRBY', 'counter', -step)
          c.reject(OVERFLOW, 'HINCRBY', 'hash', 'f', step)
          c.expect(bound.to_s, 'GET', 'counter')
          c.expect(bound.to_s, 'HGET', 'hash', 'f')
          c.expect(2, 'DEL', 'counter', 'hash')
        end
        c.reject(OVERFLOW, 'DECRBY', 'absent', MIN_INT)
        c.expect(0, 'EXISTS', 'absent')
        c.expect(0, 'INCRBY', 'counter', 0)
        c.expect(-1, 'DECR', 'counter')
      end
    end

    # 同一组条件在秒/毫秒、相对/绝对四种命令上执行。拒绝更新时要精确保留截止时刻。
    def expiry(cmd)
      absolute = cmd.end_with?('AT')
      units = cmd.start_with?('P') ? 1000 : 1
      now = absolute ? Time.now.to_i : 0
      short, medium, long = [60, 120, 240].map { |s| (now + s * Rc3P0::TIME_SCALE) * units }
      @node.client do |c|
        c.expect(0, cmd, 'missing', medium, 'NX')
        c.expect('OK', 'SET', 't', 'original')
        %w[XX GT].each { |opt| c.expect(0, cmd, 't', medium, opt) }
        c.expect(-1, 'PEXPIRETIME', 't')
        c.expect(1, cmd, 't', medium, 'lt')
        c.expect(1, 'PERSIST', 't')
        c.expect(1, cmd, 't', medium, 'NX')
        expires = c.call('PEXPIRETIME', 't')
        if absolute
          check(expires == medium * 1000 / units, '绝对过期时间的单位不符')
        else
          left = c.call('PTTL', 't')
          check(left.is_a?(Integer) && (TTL_MS / 2..TTL_MS).cover?(left), '相对过期时间的单位不符')
        end
        c.expect(0, cmd, 't', long, 'NX')
        c.expect(0, cmd, 't', short, 'GT')
        c.expect(0, cmd, 't', long, 'LT')
        if absolute
          %w[GT LT].each { |opt| c.expect(0, cmd, 't', medium, opt) }
        end
        [%w[NX XX], %w[NX GT], %w[LT NX], %w[GT LT], %w[unknown]].each do |opts|
          c.reject(SYNTAX, cmd, 't', short, *opts)
        end
        ['001', '+1', '-0', MAX_INT + 1].each { |bad| c.reject(INTEGER_ERROR, cmd, 't', bad) }
        c.reject(SYNTAX, cmd, 't', MAX_INT) unless cmd == 'PEXPIREAT'
        c.expect(expires, 'PEXPIRETIME', 't')
        c.expect('original', 'GET', 't')
        c.expect(1, cmd, 't', long, 'XX', 'GT')
        check(c.call('PEXPIRETIME', 't') > expires, 'GT 未延长过期时间')
        c.expect(1, cmd, 't', short, 'LT', 'XX')
        check(c.call('PEXPIRETIME', 't') < expires, 'LT 未缩短过期时间')
        c.expect(1, cmd, 't', medium, 'XX')
        c.expect(0, cmd, 't', 0, 'GT')
        c.expect('original', 'GET', 't')
        c.expect(1, cmd, 't', 0, 'LT')
        c.expect(-2, 'PTTL', 't')
        c.expect('OK', 'SET', 't', 'new')
        c.expect(1, cmd, 't', -1, 'NX')
        c.expect(0, 'EXISTS', 't')
      end
    end

    def zadd
      @node.client do |c|
        c.expect(0, 'ZADD', 'z', 'XX', 1, 'absent')
        c.expect(0, 'EXISTS', 'z')
        c.expect(2, 'ZADD', 'z', 'NX', 1, 'a', 2, 'b')
        c.expect(0, 'ZADD', 'z', 'NX', 'CH', 5, 'a')
        c.expect(1, 'ZADD', 'z', 'CH', 'XX', 'GT', 3, 'a', 1, 'b', 4, 'absent')
        c.expect(0, 'ZADD', 'z', 'CH', 3, 'a')
        c.expect(2, 'ZADD', 'z', 'LT', 'CH', 1, 'a', 3, 'b', 4, 'c')
        c.expect(0, 'ZADD', 'z', 'XX', 5, 'c')
        c.expect(nil, 'ZADD', 'z', 'INCR', 'NX', 1, 'a')
        c.expect(nil, 'ZADD', 'z', 'INCR', 'XX', 1, 'absent')
        c.expect(nil, 'ZADD', 'z', 'INCR', 'GT', -1, 'a')
        c.expect('1.5', 'ZADD', 'z', 'INCR', 'GT', 'CH', '0.5', 'a')
        c.expect('1', 'ZADD', 'z', 'INCR', 'LT', '-0.5', 'a')
        [%w[NX XX], %w[NX GT], %w[LT NX], %w[GT LT]].each do |opts|
          c.reject(SYNTAX, 'ZADD', 'z', *opts, 8, 'a')
        end
        c.reject(SYNTAX, 'ZADD', 'z', 'INCR', 8, 'a', 3, 'd')
        c.reject(SYNTAX, 'ZADD', 'z', 'CH', 8, 'a', 'nan', 'bad')
        c.expect(%w[a 1 b 2 c 5], 'ZRANGE', 'z', 0, -1, 'WITHSCORES')
      end
    end

    def geo_store
      @node.client do |c|
        c.expect(1, 'GEOADD', 'geo', 12, 45, 'STORE')
        c.expect(0, 'GEOADD', 'geo', 'NX', 'CH', 10, 43, 'STORE')
        c.expect(1, 'GEOADD', 'geo', 'XX', 'CH', 13, 46, 'STORE')
        score = c.call('ZSCORE', 'geo', 'STORE')
        check(!score.nil?, '地理位置分值缺失')
        c.expect('OK', 'SET', 'dst', 'previous', 'PX', TTL_MS)
        c.expect(1, 'GEOSEARCHSTORE', 'dst', 'geo', 'FROMMEMBER', 'STORE', 'BYRADIUS', 1, 'km')
        c.expect(score, 'ZSCORE', 'dst', 'STORE')
        c.expect(-1, 'PTTL', 'dst')
        c.expect(1, 'GEORADIUSBYMEMBER', 'geo', 'STORE', 1, 'km', 'STORE', '')
        c.expect(score, 'ZSCORE', '', 'STORE')
        c.expect(0, 'GEOSEARCHSTORE', 'dst', 'geo', 'FROMLONLAT', 0, 0, 'BYRADIUS', 1, 'km')
        c.expect(0, 'EXISTS', 'dst')
        c.expect(1, 'GEOADD', 'geo', 0, 0, 'origin')
        c.expect(['origin'], 'GEOSEARCH', 'geo', 'FROMLONLAT', 0, 0, 'BYBOX', 1, 1, 'km')
        c.expect(1, 'GEOSEARCHSTORE', 'center', 'geo', 'FROMLONLAT', 0, 0, 'BYRADIUS', 1, 'km')
        c.expect(1, 'PEXPIRE', 'center', TTL_MS)
        expires = c.call('PEXPIRETIME', 'center')
        [%w[BYRADIUS 1 km COUNT 1], %w[FROMMEMBER STORE FROMLONLAT 0 0 BYRADIUS 1 km],
         %w[FROMLONLAT 181 0 BYRADIUS 1 km], %w[FROMLONLAT 0 0 BYRADIUS -1 km],
         %w[FROMLONLAT 0 0 BYBOX 1 -1 km], %w[FROMMEMBER absent BYRADIUS 1 km]].each do |opts|
          c.reject(SYNTAX, 'GEOSEARCHSTORE', 'center', 'geo', *opts)
          c.expect(['origin'], 'ZRANGE', 'center', 0, -1)
          c.expect(expires, 'PEXPIRETIME', 'center')
        end
        c.expect(1, 'GEOSEARCHSTORE', 'dst', 'geo', 'FROMMEMBER', 'origin', 'BYRADIUS', 1, 'km')
        c.expect(0, 'GEOSEARCHSTORE', 'dst', 'missing', 'FROMMEMBER', 'origin', 'BYRADIUS', 1, 'km')
        c.expect(0, 'EXISTS', 'dst')
      end
      @node.restart
      @node.client do |c|
        c.expect(0, 'EXISTS', 'dst')
        c.expect(['origin'], 'ZRANGE', 'center', 0, -1)
        c.expect(1, 'ZCARD', '')
        c.expect(c.call('ZSCORE', 'geo', 'STORE'), 'ZSCORE', '', 'STORE')
      end
    end

    def ranges
      @node.client do |c|
        c.expect(5, 'ZADD', 'z', 1, 'a', 2, 'b', 2, 'c', 4, 'd', 5, 'e')
        c.expect(%w[b 2 c 2 d 4], 'ZRANGE', 'z', '(1', 4, 'BYSCORE', 'WITHSCORES')
        c.expect(%w[d c], 'ZRANGE', 'z', '+inf', '(1', 'BYSCORE', 'REV', 'LIMIT', 1, 2)
        c.expect(%w[d e], 'ZRANGE', 'z', '-inf', '+inf', 'BYSCORE', 'LIMIT', 3, -1)
        c.expect([], 'ZRANGE', 'z', 1, 5, 'BYSCORE', 'LIMIT', 0, 0)
        c.expect(%w[e d c], 'ZRANGE', 'z', 0, 2, 'REV')
        c.expect([1, '2'], 'ZRANK', 'z', 'b', 'WITHSCORE')
        c.expect([3, '2'], 'ZREVRANK', 'z', 'b', 'WITHSCORE')
        c.expect(nil, 'ZRANK', 'z', 'absent', 'WITHSCORE')
        c.reject(SYNTAX, 'ZRANK', 'z', 'b', 'WITHSCORES')
        c.expect(4, 'ZADD', 'lex', 0, 'a', 0, 'b', 0, 'c', 0, 'd')
        c.expect(%w[b c], 'ZRANGE', 'lex', '[b', '(d', 'BYLEX')
        c.expect(%w[c b], 'ZRANGE', 'lex', '+', '-', 'REV', 'BYLEX', 'LIMIT', 1, 2)
        c.reject(SYNTAX, 'ZRANGE', 'lex', '-', '+', 'BYLEX', 'WITHSCORES')
        c.reject(SYNTAX, 'ZRANGE', 'lex', 0, 1, 'BYSCORE', 'BYLEX')
        c.reject(SYNTAX, 'ZRANGE', 'z', 0, -1, 'LIMIT', 0, 1)
      end
    end

    def copy
      expires = nil
      @node.client do |c|
        c.expect('OK', 'SELECT', 1)
        c.expect('OK', 'SET', 'dst', 'old')
        c.expect('OK', 'SELECT', 0)
        c.expect('OK', 'SET', 'src', BINARY, 'PX', TTL_MS)
        expires = c.call('PEXPIRETIME', 'src')
        check(expires.is_a?(Integer) && expires.positive?, 'COPY 源键缺少 TTL')
        c.expect(0, 'COPY', 'src', 'dst', 'DB', 1)
        c.expect(0, 'COPY', 'missing', 'dst', 'DB', 1, 'REPLACE')
        c.expect('OK', 'SELECT', 1)
        c.expect('old', 'GET', 'dst')
        c.expect('OK', 'SELECT', 0)
        c.reject(SYNTAX, 'COPY', 'src', 'src', 'DB', 0, 'REPLACE')
        c.reject(SYNTAX, 'COPY', 'src', 'dst', 'DB', -1, 'REPLACE')
        c.expect(1, 'COPY', 'src', 'dst', 'DB', 1, 'REPLACE')
        c.expect(1, 'COPY', 'src', 'src', 'REPLACE', 'DB', 1)
        c.expect(BINARY, 'GET', 'src')
        c.expect(expires, 'PEXPIRETIME', 'src')
        c.expect('OK', 'SET', 'src', 'changed')
        c.expect(1, 'HSET', 'hash', 'field', 'before')
        c.expect(1, 'COPY', 'hash', 'hash', 'DB', 1)
        c.expect(0, 'HSET', 'hash', 'field', 'after')
      end
      2.times do |phase|
        @node.restart if phase.positive?
        @node.client do |c|
          c.expect('changed', 'GET', 'src')
          c.expect(nil, 'GET', 'dst')
          c.expect('after', 'HGET', 'hash', 'field')
          c.expect('OK', 'SELECT', 1)
          %w[src dst].each do |key|
            c.expect(BINARY, 'GET', key)
            c.expect(expires, 'PEXPIRETIME', key)
          end
          c.expect('before', 'HGET', 'hash', 'field')
        end
      end
    end

    def flat_map(reply)
      check(reply.is_a?(Array) && reply.length.even?, '预期 RESP2 键值对数组')
      reply.each_slice(2).to_h
    end

    def command_info
      @node.client do |c|
        geo = c.call('COMMAND', 'INFO', 'GEOSEARCH', 'GEOSEARCHSTORE')
        check(geo.map { |row| row[1] } == [-7, -8], '地理查询最少参数数量不符')
        info = c.call('COMMAND', 'INFO', 'MSET', 'GET', 'absent')
        check(info.is_a?(Array) && info.size == 3 && info.last.nil?, 'COMMAND INFO 未保留未知命令位置')
        [['mset', -3, 'write', [1, -1, 2]], ['get', 2, 'readonly', [1, 1, 1]]].each_with_index do |(name, arity, flag, keys), i|
          row = info[i]
          check(row.is_a?(Array) && row.size == 10 && row[0, 2] == [name, arity] && row[3, 3] == keys &&
                row[2].include?(flag) && row[6, 4].all? { |v| v.is_a?(Array) }, 'COMMAND INFO 形状、读写标记或键位置错误')
          spec = flat_map(row[8].first)
          start = flat_map(spec.fetch('begin_search'))
          find = flat_map(spec.fetch('find_keys'))
          check(start['type'] == 'index' && flat_map(start['spec'])['index'] == 1 && find['type'] == 'range' &&
                flat_map(find['spec'])['keystep'] == keys.last, 'COMMAND INFO 键查找规格错误')
        end
      end
    end

    def command_docs
      @node.client do |c|
        docs = flat_map(c.call('COMMAND', 'DOCS', 'GET', 'absent'))
        check(docs.keys == ['get'], 'COMMAND DOCS 应忽略不存在的命令')
        get = flat_map(docs['get'])
        check(get['summary'].is_a?(String) && !get['summary'].empty?, 'GET 缺少命令说明')
        key = flat_map(get.fetch('arguments').first)
        check(key['type'] == 'key' && key['key_spec_index'] == 0, 'GET 缺少键参数规格引用')
      end
    end

    def command_keys
      @node.client do |c|
        [ [%w[a b], %w[MSET a 1 b 2]], [%w[a b], %w[COPY a b DB 1 REPLACE]],
          [%w[a b], %w[EVAL return 2 a b arg]], [%w[a b], %w[XREAD COUNT 1 STREAMS a b $ $]],
          [%w[a b], %w[XREADGROUP GROUP g c STREAMS a b > >]], [%w[z], %w[ZADD z NX 1 a]] ].each do |keys, cmd|
          c.expect(keys, 'COMMAND', 'GETKEYS', *cmd)
        end
        c.reject(SYNTAX, 'COMMAND', 'GETKEYS', 'PING')
        c.reject(SYNTAX, 'COMMAND', 'GETKEYS', 'GET')
        c.reject(SYNTAX, 'COMMAND', 'GETKEYS', 'absent', 'k')
      end
    end

    def command_list
      @node.client do |c|
        names = c.call('COMMAND', 'LIST')
        check(names.is_a?(Array) && names.uniq == names && (%w[get mset zadd xreadgroup] - names).empty?,
              'COMMAND LIST 命令缺失或重复')
        filtered = c.call('COMMAND', 'LIST', 'FILTERBY', 'PATTERN', 'zr*')
        check(filtered.is_a?(Array) && filtered.include?('zrank') && filtered.sort == names.grep(/\Azr/).sort,
              'COMMAND LIST 模式过滤不符')
      end
    end
  end
end
