import { useContext, useEffect, useMemo, useState } from 'react'
import { createRoot } from 'react-dom/client'
import { QueryClient, QueryClientProvider, useMutation, useQuery } from '@tanstack/react-query'
import { AccessSwitch, Consent, Endpoint, GrantList } from './Access'
import { ApiError, grants, preview, requestSuffix, session, submit, type Action, type Grant, type Session } from './api'
import { locale, type Language, type Message } from './i18n'
import { PreviewPanel } from './Preview'
import { Confirmation, errorLabel, Failure, Format } from './ui'
import './style.css'

const params = new URLSearchParams(window.location.search)
const requestId = params.get('request') || null
const loginFailed = params.get('error') === 'login'
const sessionKey = ['session']
const refreshMs = 30_000
const client = new QueryClient({
  defaultOptions: {
    queries: { retry: false, gcTime: 0, networkMode: 'always' },
    mutations: { retry: false, gcTime: 0, networkMode: 'always' },
  },
})

interface Prompt {
  title: Message
  target?: string
  hint: Message
  action: Action
}

function Console({ changeLanguage }: { changeLanguage: () => void }) {
  const { t, date } = useContext(Format)
  const [selection, setSelection] = useState('')
  const [prompt, setPrompt] = useState<Prompt>()
  const account = useQuery({
    queryKey: sessionKey,
    queryFn: async ({ signal }) => {
      const next = await session(requestId, signal)
      const previous = client.getQueryData<Session>(sessionKey)
      // 其他标签页切换身份后，不复用旧会话的预览、授权记录或确认框。
      if (previous && previous.csrf !== next.csrf) {
        window.location.reload()
        throw new ApiError('session', 401)
      }
      return next
    },
    refetchInterval: query => query.state.status === 'success' ? refreshMs : false,
  })
  const data = account.isSuccess ? account.data : undefined
  const cluster = data?.clusters.find(c => c.id === selection) ?? data?.clusters[0]
  const id = cluster?.id ?? ''
  const snapshot = useQuery({
    queryKey: ['preview', id], enabled: !!id,
    queryFn: ({ signal }) => preview(id, signal), refetchOnWindowFocus: true,
    refetchInterval: 10_000,
  })
  const list = useQuery({
    queryKey: ['grants', id], enabled: !!id && !requestId,
    queryFn: ({ signal }) => grants(id, signal),
    refetchInterval: query => {
      // 服务端已按到期时间升序排列，最早一条到期后重新核对。
      const first = query.state.data?.[0]
      const remaining = first ? Date.parse(first.expires_at) - Date.now() : refreshMs
      return remaining > 0 ? Math.min(remaining, refreshMs) : refreshMs
    },
  })
  const operation = useMutation({
    mutationFn: (action: Action) => submit(action, data!.csrf),
    onSuccess: async (_, action) => {
      if (action.path === 'logout') {
        client.clear()
        window.location.replace(`/admin/${requestSuffix(requestId)}`)
      } else if (action.path === 'access' || action.path === 'revoke') {
        await Promise.all([account.refetch(), ...(!requestId ? [list.refetch()] : [])])
      }
    },
    onError: (error, action) => {
      if (error instanceof ApiError && error.status === 403) void account.refetch()
      if (action.path === 'revoke') void list.refetch()
    },
  })
  const action = operation.variables
  const busy = operation.isPending || (operation.isSuccess && (action?.path === 'consent' || action?.path === 'logout'))
  const errors = [account.error, operation.error, snapshot.error, list.error]
  const hasStatus = (status: number) => errors.some(e => e instanceof ApiError && e.status === status)
  const expired = hasStatus(410)
  const signedOut = hasStatus(401)
  const active = data && !expired && !signedOut
  const sessionEnded = !!account.data && signedOut

  function revoke(grant: Grant) {
    setPrompt({
      title: 'revoke', hint: 'revokeHint', target: [grant.client, id, grant.owner, date(grant.expires_at)].join(' / '),
      action: { path: 'revoke', body: { cluster: id, id: grant.id } },
    })
  }

  function toggle() {
    if (!cluster) return
    setPrompt({
      title: cluster.enabled ? 'disable' : 'enable', target: id,
      hint: cluster.enabled ? 'disableHint' : 'enableHint',
      action: { path: 'access', body: { cluster: id, enabled: !cluster.enabled } },
    })
  }

  function decide(allow: boolean) {
    if (!data?.request || (allow && !cluster?.enabled)) return
    const request = data.request.id
    operation.mutate({ path: 'consent', body: allow ? { request, allow, cluster: id } : { request, allow } })
  }

  const feedback = operation.isError
    ? errorLabel(operation.error, action?.path === 'revoke' && hasStatus(404) ? 'grantGone' : 'failed')
    : busy ? 'pending'
    : operation.isSuccess && action?.path === 'access' ? (action.body.enabled ? 'enabledSuccess' : 'disabledSuccess')
    : operation.isSuccess && action?.path === 'revoke' ? 'revoked' : undefined

  return <>
    <header><div className="wrap bar">
      <div className="brand">
        <svg viewBox="0 0 32 32" width="30" height="30" aria-hidden="true" fill="none" stroke="currentColor" strokeWidth="3">
          <rect x="3" y="3" width="23" height="23" rx="7" />
          <path d="M9 11h11m-11 6h6m3 1 11 11" />
        </svg>
        {t('product')}
      </div>
      {active && cluster && <label className="cluster">{t('cluster')}
        <select value={id} disabled={busy} onChange={event => {
          setSelection(event.target.value)
          operation.reset()
        }}>
          {data.clusters.map(c => <option key={c.id} value={c.id}>{c.id}</option>)}
        </select>
      </label>}
      <div className="actions tools">
        <button className="quiet" onClick={changeLanguage}>{t('language')}</button>
        {active && <button disabled={busy} onClick={() => setPrompt({ title: 'logout', hint: 'logoutPrompt', action: { path: 'logout', body: {} } })}>{t('logout')}</button>}
      </div>
    </div></header>
    <main className="wrap">
      <h1>{t('heading')}</h1>
      {loginFailed && <p className="notice" role="alert">{t('loginFailed')}</p>}
      {expired ? <div className="panel gate"><p role="alert">{t('expired')}</p><a href="/admin/">{t('back')}</a></div>
        : signedOut ? <div className="panel gate">
          <p>{t(sessionEnded ? 'sessionEnded' : 'loginHint')}</p>
          <a className="primary" href={`/admin/login${requestSuffix(requestId)}`}>{t('login')}</a>
        </div>
        : account.isError ? <Failure error={account.error} retry={() => void account.refetch()} />
        : !data ? <p role="status">{t('loading')}</p>
        : <>
          {feedback && <div className={operation.isError ? 'notice row' : 'feedback'} role={operation.isError ? 'alert' : 'status'}>
            {t(feedback)}
            {operation.isError && <button onClick={() => window.location.reload()}>{t('refresh')}</button>}
          </div>}
          <div className="workspace">
            {cluster ? <PreviewPanel key={id} query={snapshot} /> : <p className="panel gate" role="status">{t('noClusters')}</p>}
            {(cluster || data.request) && <aside className="panel" key={`access-${id}`}>
              {cluster && <AccessSwitch cluster={cluster} disabled={busy} toggle={toggle} />}
              {data.request ? <Consent request={data.request} cluster={cluster} disabled={busy} decide={decide} /> : <>
                <Endpoint value={data.endpoint} />
                <GrantList query={list} disabled={busy} revoke={revoke} />
              </>}
            </aside>}
          </div>
          {prompt && <Confirmation title={prompt.title} hint={prompt.hint} target={prompt.target}
            dangerous={prompt.title !== 'enable'} cancel={() => setPrompt(undefined)}
            confirm={() => { setPrompt(undefined); operation.mutate(prompt.action) }} />}
        </>}
    </main>
  </>
}

const languagePreference = 'qdis.language'
function initialLanguage(): Language {
  try {
    return sessionStorage.getItem(languagePreference) === 'en-US' ? 'en-US' : 'zh-CN'
  } catch {
    console.warn('console.language.read_failed')
    return 'zh-CN'
  }
}

function App() {
  const [language, setLanguage] = useState<Language>(initialLanguage)
  const format = useMemo(() => locale(language), [language])
  useEffect(() => {
    document.documentElement.lang = language
    document.title = `${format.t('product')} · ${format.t('heading')}`
    try {
      sessionStorage.setItem(languagePreference, language)
    } catch {
      console.warn('console.language.write_failed')
    }
  }, [language, format])
  return <Format.Provider value={format}>
    <Console changeLanguage={() => setLanguage(language === 'zh-CN' ? 'en-US' : 'zh-CN')} />
  </Format.Provider>
}

createRoot(document.getElementById('root')!).render(<QueryClientProvider client={client}><App /></QueryClientProvider>)
