import type { Member, Role } from './api.ts'
import type { locale, Message } from './i18n.ts'

type Format = ReturnType<typeof locale>
type Group = [Message, [Message, string][]]

export function roleLabel(role?: Role): Message {
  return role === 'master' || role === 'replica' ? role : 'unknown'
}

export function gap(node: Member, format: Format) {
  if (node.expected_role === 'master') return format.t('notApplicable')
  if (node.status !== 'ok' || node.sample?.role !== 'replica') return format.t('unknown')
  // 上游、世代与采样时间是否可比由服务端判断，前端不自行计算差值。
  return format.bytes(node.lag_bytes)
}

const issueLabels = new Map<string, Message>([
  ['disk_full', 'diskFull'], ['aof_disk_full', 'aofDiskFull'], ['upstream_mismatch', 'unexpectedUpstream'],
  ['link_unknown', 'linkUnknown'], ['upstream_unknown', 'upstreamUnknown'], ['master_unavailable', 'missingPrimary'],
  ['sample_skew', 'skew'], ['epoch_unknown', 'missingEpoch'], ['epoch_mismatch', 'differentEpoch'],
  ['offset_unknown', 'missingOffset'], ['offset_ahead', 'ahead'],
])

export function warnings(node: Member): Message[] {
  const sample = node.sample
  const labels: Message[] = []
  if (sample && sample.role !== node.expected_role) labels.push('roleMismatch')
  if (sample?.ready === false) labels.push('notReady')
  if (sample?.role === 'replica' && sample.linked === false) labels.push('disconnected')
  if (sample?.aof_error === true) labels.push('aof_error')
  for (const issue of node.issues ?? []) {
    const label = issueLabels.get(issue)
    if (label) labels.push(label)
  }
  return labels
}

export function details(node: Member, format: Format): Group[] {
  const { t, date, number, bool, bytes } = format
  const s = node.sample
  if (!s) return []
  const replica = s.role === 'replica'
  const sync = s.fsync === 'always' || s.fsync === 'everysec' ? t(s.fsync)
    : s.fsync === 'no' ? t('osSync') : t('unknown')
  const diskUnknown = s.disk_total_bytes === 0
  return [
    ['overview', [
      ['sampled', date(s.at)], ['version', s.version || t('unknown')],
      ['role', t(roleLabel(s.role))], ['ready', bool(s.ready)],
    ]],
    ['replication', [
      ['epoch', number(s.epoch)], ['offset', number(s.offset)], ['lag', gap(node, format)],
      ['linked', replica ? bool(s.linked) : t('notApplicable')],
      ['upstream', replica ? s.upstream || t('unknown') : t('notApplicable')],
      ['bootstraps', replica ? number(s.bootstraps) : t('notApplicable')],
    ]],
    ['persistence', [
      ['aof_enabled', bool(s.aof_enabled)], ['fsync', sync],
      ['rewrite_running', bool(s.rewrite_running)], ['aof_error', bool(s.aof_error)],
      ['aof_bytes', bytes(s.aof_bytes)], ['dump_bytes', bytes(s.dump_bytes)],
    ]],
    ['resources', [
      ['heap_bytes', bytes(s.heap_bytes)], ['peak_rss_bytes', bytes(s.peak_rss_bytes)],
      ['disk_free_bytes', diskUnknown ? t('unknown') : bytes(s.disk_free_bytes)],
      ['disk_total_bytes', diskUnknown ? t('unknown') : bytes(s.disk_total_bytes)],
      ['aof_disk_free_bytes', s.aof_enabled ? bytes(s.aof_disk_free_bytes) : t('notApplicable')],
      ['aof_disk_total_bytes', s.aof_enabled ? bytes(s.aof_disk_total_bytes) : t('notApplicable')],
      ['tenant_bytes', bytes(s.tenant_bytes)], ['qps', number(s.qps)],
      ['evicted', number(s.evicted)], ['load1', number(s.load1)],
    ]],
  ]
}
