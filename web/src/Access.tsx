import { useContext, useState } from 'react'
import type { UseQueryResult } from '@tanstack/react-query'
import type { Cluster, Grant, Session } from './api'
import { Failure, Format } from './ui'

export function AccessSwitch({ cluster, disabled, toggle }: {
  cluster: Cluster; disabled: boolean; toggle: () => void
}) {
  const { t } = useContext(Format)
  return <section className="access">
    <div className="row">
      <h2>{t('access')}</h2>
      <button className="switch" role="switch" aria-label={t('access')} aria-checked={cluster.enabled}
        disabled={disabled} onClick={toggle}>
        {t(cluster.enabled ? 'enabled' : 'disabled')}<span aria-hidden="true" />
      </button>
    </div>
    {!cluster.enabled && <p className="hint">{t('enableHint')}</p>}
  </section>
}

export function Endpoint({ value }: { value: string }) {
  const { t } = useContext(Format)
  const [feedback, setFeedback] = useState<'copied' | 'copyFailed'>()
  async function copy() {
    try {
      await navigator.clipboard.writeText(value)
      setFeedback('copied')
    } catch {
      setFeedback('copyFailed')
    }
  }
  return <section className="endpoint">
    <label htmlFor="endpoint">{t('endpoint')}</label>
    <div className="copy-field">
      <input id="endpoint" readOnly value={value} onFocus={event => event.currentTarget.select()} />
      <button onClick={copy}>{t('copy')}</button>
    </div>
    <p className="hint" role="status">
      {feedback && <strong className={feedback === 'copied' ? 'success' : 'warning'}>{t(feedback)} </strong>}
      {t('register')}
    </p>
  </section>
}

export function GrantList({ query, disabled, revoke }: {
  query: UseQueryResult<Grant[]>; disabled: boolean; revoke: (grant: Grant) => void
}) {
  const { t, date } = useContext(Format)
  return <section className="grants" aria-busy={query.isFetching}>
    <div className="row">
      <h2>{t('grants')}</h2>
      <button className="quiet" disabled={query.isFetching || disabled} onClick={() => void query.refetch()}>
        {t(query.isFetching ? 'refreshing' : 'refresh')}
      </button>
    </div>
    {query.isError ? <Failure error={query.error} retry={() => void query.refetch()} />
      : !query.data ? <p role="status">{t('loading')}</p>
      : !query.data.length ? <p className="hint">{t('noGrants')}</p>
      : <ul>{query.data.map(grant => <li key={grant.id}>
        <div className="row">
          <strong><bdi>{grant.client}</bdi></strong>
          <button className="revoke" disabled={disabled} onClick={() => revoke(grant)}>{t('revoke')}</button>
        </div>
        <dl>
          <div><dt>{t('owner')}</dt><dd>{grant.owner}</dd></div>
          <div><dt>{t('used')}</dt><dd>{grant.last_used_at ? date(grant.last_used_at) : t('unused')}</dd></div>
          <div><dt>{t('expires')}</dt><dd>{date(grant.expires_at)}</dd></div>
        </dl>
      </li>)}</ul>}
  </section>
}

interface ConsentProps {
  request: NonNullable<Session['request']>
  cluster?: Cluster
  disabled: boolean
  decide: (allow: boolean) => void
}

export function Consent({ request, cluster, disabled, decide }: ConsentProps) {
  const { t, duration } = useContext(Format)
  return <section className="consent" aria-labelledby="consent-title">
    <h2 id="consent-title">{t('consent')}</h2>
    <dl>
      <div><dt>{t('client')}</dt><dd><strong><bdi>{request.client}</bdi></strong></dd></div>
      {cluster && <div><dt>{t('cluster')}</dt><dd>{cluster.id}</dd></div>}
      <div><dt>{t('permission')}</dt><dd>{t('readOnly')}</dd></div>
      <div><dt>{t('duration')}</dt><dd>{duration(request.expires_in)}</dd></div>
    </dl>
    {cluster && <p className="notice">{t('outbound')}</p>}
    {cluster && !cluster.enabled && <p className="hint">{t('mustEnable')}</p>}
    <div className="actions">
      <button disabled={disabled} onClick={() => decide(false)}>{t('decline')}</button>
      {cluster && <button className="primary" disabled={disabled || !cluster.enabled || request.expires_in <= 0}
        onClick={() => decide(true)}>{t('allow')}</button>}
    </div>
  </section>
}
