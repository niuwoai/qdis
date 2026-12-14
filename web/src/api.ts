export interface Cluster {
  id: string
  enabled: boolean
}

export interface Session {
  version: string
  clusters: Cluster[]
  endpoint: string
  csrf: string
  request?: { id: string; client: string; expires_in: number }
}

export interface Grant {
  id: string
  client: string
  owner: string
  expires_at: string
  last_used_at?: string
}

export type Role = 'master' | 'replica'
export interface Sample {
  at: string
  version: string
  role: Role
  ready?: boolean | null
  linked?: boolean | null
  epoch?: number | null
  offset?: number | null
  bootstraps?: number | null
  upstream?: string
  aof_enabled: boolean
  fsync?: string
  rewrite_running?: boolean | null
  aof_error?: boolean | null
  aof_bytes?: number | null
  dump_bytes?: number | null
  heap_bytes?: number | null
  peak_rss_bytes?: number | null
  disk_free_bytes?: number | null
  disk_total_bytes?: number | null
  aof_disk_free_bytes?: number | null
  aof_disk_total_bytes?: number | null
  tenant_bytes?: number | null
  qps?: number | null
  evicted?: number | null
  load1?: number | null
}

export interface Member {
  alias: string
  expected_role: Role
  status: 'ok' | 'unavailable' | 'timeout' | 'stale' | 'invalid'
  sample?: Sample
  lag_bytes?: number
  issues: string[] | null
}

export interface Preview {
  cluster: string
  sampled_at: string
  expected: number
  local_only: boolean
  reachable: number
  nodes: Member[]
}

export type Action =
  | { path: 'access'; body: { cluster: string; enabled: boolean } }
  | { path: 'revoke'; body: { cluster: string; id: string } }
  | { path: 'consent'; body: { request: string; allow: true; cluster: string } | { request: string; allow: false } }
  | { path: 'logout'; body: Record<string, never> }

export class ApiError extends Error {
  readonly status: number

  constructor(operation: string, status: number) {
    super(`${operation} (${status})`)
    this.status = status
  }
}

export function requestSuffix(id: string | null) {
  return id ? `?${new URLSearchParams({ request: id })}` : ''
}

const timeoutMs = 12_000
async function api(path: string, options: RequestInit) {
  const timeout = AbortSignal.timeout(timeoutMs)
  const response = await fetch(`/admin/api/${path}`, {
    credentials: 'same-origin', cache: 'no-store', redirect: 'error', ...options,
    signal: options.signal ? AbortSignal.any([options.signal, timeout]) : timeout,
  })
  if (!response.ok) throw new ApiError(path.split('?')[0] ?? 'admin', response.status)
  return response
}

export async function session(id: string | null, signal: AbortSignal): Promise<Session> {
  const response = await api(`session${requestSuffix(id)}`, { signal })
  const data: Session = await response.json()
  if ((data.request?.id ?? null) !== id || !Array.isArray(data.clusters) || !data.csrf) {
    throw new ApiError('session', 502)
  }
  return data
}

export async function preview(cluster: string, signal: AbortSignal): Promise<Preview> {
  const response = await api(`preview?${new URLSearchParams({ cluster })}`, { signal })
  const data: Preview = await response.json()
  if (data.cluster !== cluster || !Array.isArray(data.nodes)) throw new ApiError('preview', 502)
  return data
}

export async function grants(cluster: string, signal: AbortSignal): Promise<Grant[]> {
  const response = await api(`grants?${new URLSearchParams({ cluster })}`, { signal })
  const data: { grants: Grant[] } = await response.json()
  if (!Array.isArray(data.grants)) throw new ApiError('grants', 502)
  return data.grants
}

// 只接受服务端预登记的 HTTPS 或回环 HTTP 回调，拒绝脚本地址和 URL 凭据。
export function callbackURL(value: unknown) {
  if (typeof value !== 'string') throw new ApiError('consent', 502)
  const url = new URL(value)
  const loopback = /^127\.\d+\.\d+\.\d+$/.test(url.hostname) || url.hostname === '[::1]'
  if (url.username || url.password || (url.protocol !== 'https:' && !(url.protocol === 'http:' && loopback))) {
    throw new ApiError('consent', 502)
  }
  return url.href
}

export async function submit(action: Action, csrf: string): Promise<void> {
  const response = await api(action.path, {
    method: 'POST', headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': csrf },
    body: JSON.stringify(action.body),
  })
  if (action.path === 'consent') {
    const data: { redirect?: unknown } = await response.json()
    window.location.assign(callbackURL(data.redirect))
  }
}
