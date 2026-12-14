import { createContext, useContext, useEffect, useRef } from 'react'
import { ApiError } from './api'
import { locale, type Message } from './i18n'

export const Format = createContext(locale('zh-CN'))

export function errorLabel(error: unknown, fallback: Message = 'unavailableService'): Message {
  if (error instanceof ApiError) {
    switch (error.status) {
      case 401: return 'sessionEnded'
      case 403: return 'denied'
      case 410: return 'expired'
      case 429: return 'busy'
    }
  }
  return fallback
}

export function Failure({ error, retry }: { error: unknown; retry: () => void }) {
  const { t } = useContext(Format)
  return <div className="row notice" role="alert">
    <span>{t(errorLabel(error))}</span>
    <button onClick={retry}>{t('retry')}</button>
  </div>
}

interface ConfirmationProps {
  title: Message
  target?: string
  hint: Message
  dangerous: boolean
  confirm: () => void
  cancel: () => void
}

export function Confirmation({ title, target, hint, dangerous, confirm, cancel }: ConfirmationProps) {
  const { t } = useContext(Format)
  const ref = useRef<HTMLDialogElement>(null)
  useEffect(() => {
    const dialog = ref.current!
    dialog.showModal()
    return () => dialog.close()
  }, [])
  return <dialog ref={ref} aria-labelledby="confirm-title" aria-describedby="confirm-hint" onCancel={cancel}>
    <h2 id="confirm-title">{t(title)}</h2>
    {target && <strong className="target"><bdi>{target}</bdi></strong>}
    <p id="confirm-hint">{t(hint)}</p>
    <div className="actions">
      <button onClick={cancel}>{t('cancel')}</button>
      <button className={dangerous ? 'danger' : 'primary'} onClick={confirm}>{t(title)}</button>
    </div>
  </dialog>
}
