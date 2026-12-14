import { useContext, useState } from 'react'
import type { UseQueryResult } from '@tanstack/react-query'
import type { Member, Preview } from './api'
import { details, gap, roleLabel, warnings } from './diagnostics'
import { Failure, Format } from './ui'

function NodeDetails({ node }: { node: Member }) {
  const format = useContext(Format)
  const { t } = format
  const groups = details(node, format)
  return <section id="node-details" aria-labelledby="detail-title">
    <div className="row detail-title">
      <h3 id="detail-title"><bdi>{node.alias}</bdi></h3>
      {node.status !== 'ok' && <strong className="warning">{t(node.status)}</strong>}
      {warnings(node).map(key => <span key={key} className="warning">{t(key)}</span>)}
    </div>
    {!groups.length && <p className="empty">{t('noSample')}</p>}
    <div className="groups">
      {groups.map(([section, items]) => <section key={section}>
        <h4>{t(section)}</h4>
        <dl>{items.map(([name, value]) => <div key={name}>
          <dt>{t(name)}</dt><dd className={value === t('unknown') ? 'muted' : ''}>{value}</dd>
        </div>)}</dl>
      </section>)}
    </div>
  </section>
}

function Members({ data }: { data: Preview }) {
  const format = useContext(Format)
  const { t, date, number } = format
  const [selected, setSelected] = useState('')
  const node = data.nodes.find(n => n.alias === selected) ?? data.nodes[0]
  const incomplete = data.reachable < data.expected || data.nodes.some(n => !['ok', 'stale'].includes(n.status))
  const stale = data.nodes.some(n => n.status === 'stale')
  return <>
    <div className="row sample-meta">
      <span>{t('sampled')} <time dateTime={data.sampled_at}>{date(data.sampled_at)}</time></span>
      <span>{data.local_only ? t('single') : t('coverage')} <b>{number(data.reachable)} / {number(data.expected)}</b></span>
    </div>
    {incomplete && <p role="status" className="notice">{t('incomplete')}</p>}
    {stale && <p role="status" className="notice">{t('staleHint')}</p>}
    {!node ? <p className="empty">{t('empty')}</p> : <>
      <div className="table-scroll" role="region" aria-label={t('preview')} tabIndex={0}>
        <table>
          <thead><tr>
            <th scope="col">{t('node')}</th><th scope="col">{t('expected')}</th>
            <th scope="col">{t('status')}</th><th scope="col">{t('lag')}</th>
          </tr></thead>
          <tbody>{data.nodes.map(n => {
            const current = n.alias === node.alias
            return <tr key={n.alias} className={current ? 'selected' : undefined}>
              <th scope="row"><button className="node" aria-pressed={current} aria-controls="node-details" onClick={() => setSelected(n.alias)}>
                <span className={`branch ${n.expected_role}`} aria-hidden="true" />
                <bdi>{n.alias}</bdi>
              </button></th>
              <td>{t(roleLabel(n.expected_role))}</td>
              <td>
                <span className={`status ${n.status}`}>{t(n.status)}</span>
                {!!n.issues?.length && <small className="warning">{t('issue')} ({number(n.issues.length)})</small>}
              </td>
              <td>{gap(n, format)}</td>
            </tr>
          })}</tbody>
        </table>
      </div>
      <p className="hint footnote">{t('gapHint')}</p>
      <NodeDetails node={node} />
    </>}
  </>
}

export function PreviewPanel({ query }: { query: UseQueryResult<Preview> }) {
  const { t } = useContext(Format)
  return <section className="panel preview" aria-busy={query.isFetching} aria-labelledby="preview-title">
    <div className="row inset">
      <h2 id="preview-title">{t('preview')}</h2>
      <button disabled={query.isFetching} onClick={() => void query.refetch()}>
        <svg aria-hidden="true" viewBox="0 0 20 20" width="16" height="16" fill="none" stroke="currentColor" strokeWidth="1.8">
          <path d="M16 8a6.5 6.5 0 1 0 0 5M16 3v5h-5" />
        </svg>
        {t(query.isFetching ? 'refreshing' : 'refresh')}
      </button>
    </div>
    <p className="scope">{t('scope')}</p>
    {query.isError ? <Failure error={query.error} retry={() => void query.refetch()} />
      : query.data ? <Members data={query.data} /> : <p className="empty" role="status">{t('loading')}</p>}
  </section>
}
