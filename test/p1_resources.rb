# frozen_string_literal: true

module P1
  module Resources
    TENANT = "tenants/#{Rc3P0::DEFAULT_TENANT}".freeze
    LIMIT = 4096
    WRITES = 10_000
    PENDING = 100
    QUOTA_ERROR = /\A(?:ERR memory limit exceeded|OOM\b)/
    SETTINGS = %w[memory_limit_bytes qps_limit tps_limit maxmemory_policy storage_mode].freeze

    def stats
      @node.get("#{TENANT}/stats")
    end

    def usage
      stats.fetch('used_bytes')
    end

    # 公开接口可验证存活数量和逐键记账。内部队列由 TestQuotaWithoutAOFDoesNotRetainEvictions 检查。
    def eviction
      check(@node.status.fetch('aof_enabled') == false, '未关闭 AOF')
      @node.patch(memory_limit_bytes: LIMIT, maxmemory_policy: 'allkeys-lru')
      @node.client do |c|
        c.expect('OK', 'SET', 'key00000', 'value')
        cost = usage
        check(cost.positive? && cost < LIMIT, '单键计费异常')
        # 使用等长键值批量触发淘汰，末条单独 SET。每批新键的总成本不超过配额。
        (1...(WRITES - 1)).each_slice(LIMIT / cost) do |batch|
          c.expect('OK', 'MSET', *batch.flat_map { |i| [format('key%05d', i), 'value'] })
        end
        c.expect('OK', 'SET', format('key%05d', WRITES - 1), 'value')
        live, evicted, used = stats.values_at('key_count', 'evicted_keys', 'used_bytes')
        check(live.positive? && evicted.positive? && live + evicted == WRITES, '存活与淘汰总数不符')
        check(used <= LIMIT && used == live * cost, '无 AOF 淘汰后内存账目不符')
        c.expect(live, 'DBSIZE')
        c.expect('value', 'GET', format('key%05d', WRITES - 1))
      end
    end

    def pending_accounting
      sentinel = 'v' * 256
      baseline = grouped = charged = nil
      @node.client do |c|
        c.expect('OK', 'SET', 'sentinel', sentinel)
        baseline = usage
        check(baseline.positive?, '保留键未计费')
        entries = (1..PENDING).map { |i| ["#{i}-0", %w[f v]] }
        entries.each { |id, fields| c.expect(id, 'XADD', 's', id, *fields) }
        stream = usage
        c.expect('OK', 'XGROUP', 'CREATE', 's', 'g', 0)
        grouped = usage
        check(grouped > stream, '创建消费组未计费')
        c.expect(1, 'XGROUP', 'CREATECONSUMER', 's', 'g', 'c')
        consumer = usage
        check(consumer > grouped, '创建消费者未计费')
        c.expect([['s', entries]], *Streams::READ_GROUP, 'STREAMS', 's', '>')
        delivered = usage
        check(delivered > consumer, '已有消费者新增 PEL 后未计费')
        c.expect([entries.first], 'XCLAIM', 's', 'g', 'd', 0, '1-0')
        claimed = usage
        check(claimed - delivered == consumer - grouped, '认领时重复计费或漏计消费者')
        c.expect(1, 'XACK', 's', 'g', '2-0', '2-0')
        charged = usage
        ack_refund = claimed - charged
        check(delivered - consumer == ack_refund * PENDING, '重复 ACK 未按实际移除条数退款')
      end
      @node.restart
      check(usage == charged, '重启后 PEL 账目有偏差')
      @node.client do |c|
        pending = [['1-0', 'd', 2]] + (3..PENDING).map { |i| ["#{i}-0", 'c', 1] }
        verify_pending(c, 's', 'g', pending)
        c.expect(1, 'XGROUP', 'DELCONSUMER', 's', 'g', 'd')
        c.expect(PENDING - 2, 'XGROUP', 'DELCONSUMER', 's', 'g', 'c')
        check(usage == grouped, '删除消费者未释放名下 PEL 和消费者开销')
        c.expect(1, 'XGROUP', 'DESTROY', 's', 'g')
        c.expect('OK', 'XGROUP', 'CREATE', 's', 'g', 0)
        c.expect([['s', [['1-0', %w[f v]]]]], *Streams::READ_GROUP, 'COUNT', 1, 'STREAMS', 's', '>')
        c.expect(1, 'DEL', 's')
        c.expect(sentinel, 'GET', 'sentinel')
        check(usage == baseline, '删除携带 PEL 的流后保留键计费变化')
      end
    end

    def hash_quota
      @node.client do |c|
        c.expect(1, 'HSET', 'existing', 'f', 9)
        c.expect(1, 'PEXPIRE', 'existing', Commands::TTL_MS)
        expires = c.call('PEXPIRETIME', 'existing')
        before = stats.values_at('used_bytes', 'key_count', 'evicted_keys')
        @node.patch(memory_limit_bytes: before.first)
        size = File.size(@node.aof)
        %w[absent existing].each { |key| c.reject(QUOTA_ERROR, 'HINCRBY', key, 'f', 1) }
        c.expect('none', 'TYPE', 'absent')
        c.expect(1, 'DBSIZE')
        c.expect('9', 'HGET', 'existing', 'f')
        c.expect(expires, 'PEXPIRETIME', 'existing')
        check(stats.values_at('used_bytes', 'key_count', 'evicted_keys') == before, '拒绝 HINCRBY 后账目变化')
        check(File.size(@node.aof) == size, '拒绝 HINCRBY 后仍写入 AOF')
      end
    end

    def settings
      @node.get(TENANT).fetch_values(*SETTINGS)
    end

    def tenant_patch
      before = settings
      size = File.size(@node.aof)
      [{ qps_limit: 900, tps_limit: 0 },
       { memory_limit_bytes: LIMIT, qps_limit: 900, tps_limit: 300, maxmemory_policy: 'invalid' }].each do |invalid|
        @node.request(:patch, TENANT, invalid, status: 400)
        check(settings == before, '非法 PATCH 部分修改了租户配置')
        check(File.size(@node.aof) == size, '非法 PATCH 仍写入 AOF')
      end
      @node.restart
      check(settings == before, '拒绝 PATCH 后重启配置变化')
      @node.patch(memory_limit_bytes: LIMIT, qps_limit: 900, tps_limit: 300, maxmemory_policy: 'allkeys-lru')
      expected = [LIMIT, 900, 300, 'allkeys-lru', before.last]
      check(settings == expected, '合法 PATCH 未同时应用各项配置')
      @node.restart
      check(settings == expected, '合法 PATCH 重启后配置丢失')
    end
  end
end
