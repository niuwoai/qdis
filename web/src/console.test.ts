import assert from 'node:assert/strict'
import test from 'node:test'
import { ApiError, callbackURL, preview, requestSuffix, session, submit, type Member } from './api.ts'
import { details, gap, warnings } from './diagnostics.ts'
import { locale } from './i18n.ts'

const zh = locale('zh-CN')
const en = locale('en-US')
const replica: Member = {
  alias: 'r', expected_role: 'replica', status: 'ok', issues: [],
  sample: { role: 'replica', version: '1', at: '2026-01-01T00:00:00Z', aof_enabled: false },
}

test('只保留并正确编码不透明的授权请求参数', () => {
  assert.equal(requestSuffix(null), '')
  const id = 'a+/b?c&d=2'
  assert.deepEqual([...new URLSearchParams(requestSuffix(id))], [['request', id]])
})

test('会话失效、无权限和授权请求过期保留独立状态码', async context => {
  for (const status of [401, 403, 410]) {
    const mock = context.mock.method(globalThis, 'fetch', async (url: string) => {
      assert.equal(url, '/admin/api/session?request=pending')
      return new Response(null, { status })
    })
    await assert.rejects(session('pending', new AbortController().signal),
      (error: unknown) => error instanceof ApiError && error.status === status && !error.message.includes('pending'))
    mock.mock.restore()
  }
})

test('拒绝展示与当前集群不匹配的预览', async context => {
  context.mock.method(globalThis, 'fetch', async () => Response.json({ cluster: 'b', nodes: [] }))
  await assert.rejects(preview('a', new AbortController().signal), ApiError)
})

test('拒绝授权无需集群，使用带防伪字段的同源 JSON POST', async context => {
  const body = { allow: false, request: 'pending' } as const
  context.mock.method(globalThis, 'fetch', async (url: string, options: RequestInit) => {
    assert.equal(url, '/admin/api/consent')
    assert.equal(options.method, 'POST')
    assert.equal(options.credentials, 'same-origin')
    assert.equal(options.redirect, 'error')
    assert.equal(options.body, JSON.stringify(body))
    const headers = new Headers(options.headers)
    assert.equal(headers.get('Content-Type'), 'application/json')
    assert.equal(headers.get('X-CSRF-Token'), 'test-only')
    return new Response(null, { status: 410 })
  })
  await assert.rejects(submit({ path: 'consent', body }, 'test-only'), { status: 410 })
})

test('访问开关、撤销和退出接受无正文的成功响应', async context => {
  const post = context.mock.method(globalThis, 'fetch', async () => new Response(null, { status: 204 }))
  await submit({ path: 'access', body: { cluster: 'a', enabled: false } }, 'test-only')
  await submit({ path: 'revoke', body: { cluster: 'a', id: 'g' } }, 'test-only')
  await submit({ path: 'logout', body: {} }, 'test-only')
  assert.equal(post.mock.callCount(), 3)
})

test('只根据明确的状态字段提示异常，不复述未知错误', () => {
  assert.deepEqual(warnings({ ...replica, issues: ['unrecognized'] }), [])
  assert.deepEqual(warnings({ ...replica, issues: ['epoch_mismatch', 'aof_disk_full'] }), ['differentEpoch', 'aofDiskFull'])
  assert.deepEqual(warnings({ ...replica, expected_role: 'master', sample: {
    ...replica.sample!, ready: false, linked: false, aof_error: true,
  } }), ['roleMismatch', 'notReady', 'disconnected', 'aof_error'])
})

test('授权回调只允许 HTTPS 和本机回环 HTTP', () => {
  for (const url of ['https://example.invalid/cb', 'http://127.0.0.1:8080/cb', 'http://[::1]/cb']) {
    assert.equal(callbackURL(url), url)
  }
  for (const url of ['http://example.invalid/cb', 'http://127.0.0.1.invalid/', 'javascript:void(0)', null]) {
    assert.throws(() => callbackURL(url), ApiError)
  }
})

test('未知位点差不推算，过期副本和主节点不显示差值', () => {
  assert.equal(gap(replica, zh), '未知')
  assert.equal(gap({ ...replica, lag_bytes: 0 }, zh), '0 B')
  assert.equal(gap({ ...replica, lag_bytes: 2048 }, en), '2 KiB')
  assert.equal(gap({ ...replica, status: 'stale', lag_bytes: 0 }, en), 'Unknown')
  assert.equal(gap({ ...replica, expected_role: 'master' }, zh), '不适用')
})

test('四类摘要区分缺失、关闭、真实零值与无效磁盘容量', () => {
  const groups = details({ ...replica, sample: {
    ...replica.sample!, ready: null, epoch: null, heap_bytes: null, aof_error: null,
    disk_free_bytes: 0, disk_total_bytes: 0, qps: 0, load1: 0,
  } }, zh)
  assert.equal(groups.length, 4)
  const values = new Map(groups.flatMap(([, items]) => items))
  assert.equal(values.get('aof_enabled'), '否')
  assert.equal(values.get('aof_error'), '未知')
  assert.equal(values.get('ready'), '未知')
  assert.equal(values.get('heap_bytes'), '未知')
  assert.equal(values.get('epoch'), '未知')
  assert.equal(values.get('aof_disk_total_bytes'), '不适用')
  assert.equal(values.get('disk_free_bytes'), '未知')
  assert.equal(values.get('qps'), '0')
  assert.equal(values.get('load1'), '0')
  assert.equal(zh.date('invalid'), '未知')
  assert.equal(en.number(12345), '12,345')
  assert.notEqual(zh.date(replica.sample?.at), en.date(replica.sample?.at))
})
