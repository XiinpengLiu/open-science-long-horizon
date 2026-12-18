import type { JSX } from 'react'
import { useTranslation } from 'react-i18next'

// Shape returned by services/campaign GET /campaigns (read-only view; writes go through the controller API).
export interface CampaignSummary {
  id: string
  project_id: string
  state: string
  revision: number
  next_wake: number | null
}

interface Props {
  campaign: CampaignSummary
  blockedReason?: string
  lastReconcileAt?: number
  reservedGpuSeconds?: number
  nextAction?: string
  onPause: () => void
  onResume: () => void
}

export function CampaignStatusPanel({
  campaign,
  blockedReason,
  lastReconcileAt,
  reservedGpuSeconds,
  nextAction,
  onPause,
  onResume
}: Props): JSX.Element {
  const { t } = useTranslation()
  const none = t('None')
  return (
    <section aria-label={t('Research campaign')}>
      <h2>{t('Research campaign')}</h2>
      <dl>
        <dt>{t('Phase')}</dt>
        <dd>{campaign.state}</dd>
        <dt>{t('Blocked reason')}</dt>
        <dd>{blockedReason ?? none}</dd>
        <dt>{t('Last reconciliation')}</dt>
        <dd>{lastReconcileAt ? new Date(lastReconcileAt * 1000).toLocaleString() : none}</dd>
        <dt>{t('Reserved compute (GPU seconds)')}</dt>
        <dd>{reservedGpuSeconds ?? 0}</dd>
        <dt>{t('Next action')}</dt>
        <dd>{nextAction ?? none}</dd>
      </dl>
      <button type="button" onClick={onPause}>
        {t('Pause campaign')}
      </button>
      <button type="button" onClick={onResume}>
        {t('Resume campaign')}
      </button>
    </section>
  )
}
