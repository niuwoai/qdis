// Runs only against disposable TLS servers created by TestConsoleBrowser.
import { chromium } from 'playwright-core';
import { randomBytes, createHash } from 'node:crypto';
import { mkdir } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';

const [origin, issuer] = process.argv.slice(2);
const origins = [origin, issuer].map(v => {
  const u = new URL(v);
  if (u.protocol !== 'https:' || u.hostname !== '127.0.0.1') throw new Error('loopback TLS only');
  return u.origin;
});
const random = () => randomBytes(32).toString('base64url');
const images = new URL(`../../reports/browser-${randomBytes(4).toString('hex')}/`, import.meta.url);
await mkdir(images, { recursive: true });
let phase = 'launch';
let browser;
let page;
const expect = ok => { if (!ok) throw new Error('expectation failed'); };
const shot = async name => {
  await page.screenshot({ path: fileURLToPath(new URL(`${name}.png`, images)), fullPage: true });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth));
};
try {
  browser = await chromium.launch({ headless: true, ...(process.env.QDIS_CHROME ? { executablePath: process.env.QDIS_CHROME } : { channel: 'chrome' }) });
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 }, ignoreHTTPSErrors: true, locale: 'zh-CN' });
  await context.route('**/*', route => origins.includes(new URL(route.request().url()).origin) ? route.continue() : route.abort());
  page = await context.newPage();
  page.setDefaultTimeout(7500);
  const errors = [];
  page.on('pageerror', () => errors.push('js'));
  page.on('dialog', dialog => dialog.accept());
  phase = 'login page';
  await page.goto(`${origin}/admin/`);
  const login = page.getByRole('link', { name: '通过组织账号登录' });
  await login.waitFor();
  await shot('login');
  phase = 'signed OIDC login';
  await login.click();
  await page.getByText('primary', { exact: true }).first().waitFor();
  await shot('desktop');
  phase = 'empty cluster';
  const cluster = page.getByRole('combobox', { name: '集群' });
  await cluster.selectOption('ops-vacant');
  await page.getByText('暂无节点，请核对集群成员清单。').waitFor();
  expect(await page.getByText('primary', { exact: true }).count() === 0);
  await cluster.selectOption('ops-local');
  await page.getByText('primary', { exact: true }).first().waitFor();
  phase = 'language';
  await page.getByRole('button', { name: /English|^EN$/i }).first().click();
  await page.getByText(/read.only|access|grant/i).first().waitFor();
  await shot('english');
  await page.getByRole('button', { name: /中文|^中$/ }).first().click();
  phase = 'mobile layout';
  await page.setViewportSize({ width: 375, height: 812 });
  await shot('mobile');
  await page.setViewportSize({ width: 1440, height: 900 });
  phase = 'enable cluster';
  const toggle = page.getByRole('switch', { name: 'MCP 访问' });
  await toggle.click();
  await Promise.all([
    page.waitForResponse(r => r.url().endsWith('/admin/api/access') && r.status() === 204),
    page.getByRole('dialog').getByRole('button', { name: '开启访问' }).click(),
  ]);
  await page.getByRole('switch', { checked: true }).waitFor();
  phase = 'authorize client';
  const verifier = random();
  const state = random();
  const params = new URLSearchParams({ client_id: 'desktop', redirect_uri: `${origin}/test/return`, state, response_type: 'code', resource: `${origin}/mcp`, scope: 'diagnostics:read', code_challenge_method: 'S256', code_challenge: createHash('sha256').update(verifier).digest('base64url') });
  await page.goto(`${origin}/oauth/authorize?${params}`);
  await page.getByText('Local desktop', { exact: false }).first().waitFor();
  await shot('consent');
  await page.getByRole('button', { name: /允许|同意|确认授权/ }).last().click();
  await page.waitForURL(u => u.pathname === '/test/return');
  const callback = new URL(page.url());
  expect(callback.searchParams.get('state') === state);
  phase = 'exchange code';
  const exchange = await context.request.post(`${origin}/oauth/token`, { form: { client_id: 'desktop', redirect_uri: `${origin}/test/return`, grant_type: 'authorization_code', code: callback.searchParams.get('code'), code_verifier: verifier, resource: `${origin}/mcp` } });
  expect(exchange.status() === 200);
  const { access_token: bearer } = await exchange.json();
  const headers = { Authorization: `Bearer ${bearer}`, Accept: 'application/json, text/event-stream', 'MCP-Protocol-Version': '2025-06-18' };
  const invoke = name => context.request.post(`${origin}/mcp`, { headers, data: { jsonrpc: '2.0', id: 1, method: 'tools/call', params: { name, arguments: {} } } });
  phase = 'MCP read-only tools';
  for (const name of ['cluster_overview', 'replication_status', 'persistence_status', 'resource_pressure']) {
    const result = await invoke(name);
    const text = await result.text();
    expect(result.status() === 200 && result.headers()['content-type'].startsWith('text/event-stream'));
    expect(result.headers()['cache-control'] === 'no-store, no-transform');
    expect(text.includes('ops-local') && !text.includes('ops-vacant') && !text.includes('127.0.0.1') && !text.includes(bearer));
  }
  phase = 'revoke';
  await page.goto(`${origin}/admin/`);
  const revoke = page.getByRole('button', { name: /撤销/ }).first();
  await revoke.waitFor();
  await revoke.click();
  await Promise.all([
    page.waitForResponse(r => r.url().endsWith('/admin/api/revoke') && r.status() === 204),
    page.getByRole('dialog').getByRole('button', { name: '撤销授权' }).click(),
  ]);
  expect((await invoke('cluster_overview')).status() === 401);
  expect(await page.evaluate(() => !Object.keys(localStorage).some(k => /token|secret/i.test(k))));
  expect(errors.length === 0);
  console.log('OK: login, desktop, language, mobile, consent, 4 tools, revocation.');
} catch {
  // 不输出导航地址、回调参数、浏览器会话或原始诊断信息。
  console.error('Failed step:', phase);
  if (page) await shot('failure').catch(() => console.error('Layout or screenshot failure'));
  process.exitCode = 1;
} finally {
  console.log('Screenshots:', images.pathname.split('/').slice(-2, -1)[0]);
  if (browser) await browser.close();
}
