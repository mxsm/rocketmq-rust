import { useTranslation } from '../../i18n';
import { Copy, Info } from 'lucide-react';
import { message } from '../../i18n/feedback';
import { showToast } from '../../i18n/toast';
import type { AuditEvent } from '../../services/audit.service';
import { Button } from '../../components/ui/LegacyButton';
import { StatusBadge } from '../../components/layout/StatusBadge';
import { auditDetail, auditOutcome, auditTimestamp } from './auditModel';

export function AuditDetails({ event }: { event: AuditEvent }) {
    const t = useTranslation();
    const detail = auditDetail(event.detail);
    const outcome = auditOutcome(event.outcome, detail.resultUnknown);
    const copy = async () => {
        try { await navigator.clipboard.writeText(event.requestId); showToast('success', message('Request ID copied')); }
        catch { showToast('error', message('Request ID could not be copied')); }
    };
    return <section className="ops-audit-details" aria-labelledby="audit-details-heading">
        <h2 id="audit-details-heading">{t('Audit record details')}</h2>
        <p className="ops-audit-note">{t('Recorded metadata for the selected operation.')}</p>
        <div className="ops-audit-detail-columns">
            <dl><div><dt>{t('Time')}</dt><dd>{auditTimestamp(event.createdAtMs)}</dd></div><div><dt>{t('Actor')}</dt><dd tabIndex={0}>{event.actor ?? t('Not recorded')}</dd></div>
                <div><dt>{t('Action')}</dt><dd tabIndex={0}>{event.action}</dd></div><div><dt>{t('Resource type')}</dt><dd tabIndex={0}>{event.resourceType}</dd></div>
                <div><dt>{t('Resource')}</dt><dd tabIndex={0}>{event.resourceName ?? t('Not recorded')}</dd></div><div><dt>{t('Environment')}</dt><dd tabIndex={0}>{event.environmentId ?? t('Not recorded')}</dd></div>
                <div><dt>{t('Request ID')}</dt><dd className="ops-audit-copy"><span tabIndex={0}>{event.requestId || t('Not recorded')}</span><Button variant="ghost" icon={Copy} aria-label={t('Copy request ID')} disabled={!event.requestId} onClick={() => { void copy(); }} /></dd></div>
            </dl>
            <dl><div><dt>{t('Outcome')}</dt><dd><StatusBadge tone={outcome.tone}>{t(outcome.label)}</StatusBadge></dd></div>
                <div><dt>{t('Success count')}</dt><dd>{detail.successCount}</dd></div><div><dt>{t('Failure count')}</dt><dd>{detail.failureCount}</dd></div>
                <div><dt>{t('Error code')}</dt><dd tabIndex={0}>{detail.errorCode}</dd></div>
            </dl>
        </div>
        <p className="ops-audit-notice"><Info aria-hidden="true" size={18} />{outcome.label === 'Unknown' ? t('The outcome could not be confirmed. Inspect the original resource before another operation.') : t('Unknown means the outcome could not be confirmed. Missing counts are not treated as zero.')}</p>
    </section>;
}
