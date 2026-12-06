import { displayFeedback } from '../../i18n/feedback';
import { getFormatLocale, useTranslation } from '../../i18n';
import { StatusBadge } from '../../components/layout/StatusBadge';
import { monitorContextMatches, type MonitorContext, type MonitorReceipt, type MonitorTarget } from './monitorModel';

export function MonitorTargetDetails({ target }: { target: MonitorTarget }) {
    const t = useTranslation();
    return <dl className="ops-monitor-target">
        <div><dt>{t('Environment')}</dt><dd tabIndex={0}>{target.context.environmentId}</dd></div>
        <div><dt>{t('Consumer group')}</dt><dd tabIndex={0}>{target.request.consumerGroup}</dd></div>
        <div><dt>{t('Expected rule revision')}</dt><dd>{target.request.expectedRevision}</dd></div>
        <div><dt>{t('Connection revision')}</dt><dd>{target.context.revision}</dd></div>
        {target.kind === 'save' && <><div><dt>{t('Minimum online clients')}</dt><dd>{target.request.minCount}</dd></div><div><dt>{t('Maximum lag')}</dt><dd>{target.request.maxDiffTotal}</dd></div></>}
    </dl>;
}
export function MonitorResult({ receipt, context }: { receipt: MonitorReceipt; context: MonitorContext }) {
    const t = useTranslation();
    const matches = monitorContextMatches(receipt.target.context, context);
    return <section className="ops-monitor-result" aria-label={t('Latest monitor rule result')} role="status">
        <div className="ops-monitor-result-heading"><h2>{receipt.target.kind === 'delete' ? t('Delete rule result') : t('Save rule result')}</h2>
            <StatusBadge tone={receipt.outcome === 'success' ? 'success' : 'warning'}>{receipt.outcome === 'success' ? t('Committed') : receipt.outcome === 'conflict' ? t('Version conflict') : t('Not confirmed')}</StatusBadge>
        </div>
        <p>{displayFeedback(receipt.message)}</p>
        {!matches && <p className="ops-monitor-note">{t('This result belongs to the original connection shown below. It does not update the current environment’s rules.')}</p>}
        <MonitorTargetDetails target={receipt.target} />
        <p className="ops-monitor-note">{t('Completed {value}', { value: new Date(receipt.completedAt).toLocaleString(getFormatLocale()) })}</p>
    </section>;
}
