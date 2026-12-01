import { useTranslation } from '../../i18n';
import { useId } from 'react';
import { Button } from '../../components/ui/LegacyButton';
import { Input } from '../../components/ui/LegacyInput';
import { PageState } from '../../components/layout/PageState';
import { auditOutcome, auditOutcomes, type AuditFilters as Filters } from './auditModel';

export function AuditFilters({ filters, pending, error, changed, onChange, apply, reset }: {
    filters: Filters; pending: boolean; error: string; changed: boolean;
    onChange: (filters: Filters) => void; apply: () => void; reset: () => void;
}) {
    const t = useTranslation();
    const outcomeId = useId();
    return <form className="ops-audit-filters" noValidate onSubmit={event => { event.preventDefault(); apply(); }} aria-label={t('Audit filters')}>
        <div className="ops-audit-filter-fields">
            <Input label={t('Actor')} placeholder={t('Exact username')} value={filters.actor} onChange={event => onChange({ ...filters, actor: event.target.value })} />
            <Input label={t('Action')} placeholder={t('Exact action, e.g. topic.delete')} value={filters.action} onChange={event => onChange({ ...filters, action: event.target.value })} />
            <div className="ops-field"><label className="ops-field-label" htmlFor={outcomeId}>{t('Outcome')}</label><select id={outcomeId} value={filters.outcome} onChange={event => onChange({ ...filters, outcome: event.target.value })}>
                <option value="">{t('All outcomes')}</option>{auditOutcomes.map(outcome => <option value={outcome} key={outcome}>{t(auditOutcome(outcome).label)}</option>)}
            </select></div>
            <Input label={t('Environment ID')} placeholder={t('Exact ID, if recorded')} value={filters.environmentId} onChange={event => onChange({ ...filters, environmentId: event.target.value })} />
            <Input label={t('From (local time)')} type="datetime-local" step="1" value={filters.from} onChange={event => onChange({ ...filters, from: event.target.value })} />
            <Input label={t('To (local time)')} type="datetime-local" step="1" value={filters.to} onChange={event => onChange({ ...filters, to: event.target.value })} />
        </div>
        {error && <PageState kind="error" title={t('Check the audit filters')} description={error} />}
        <div className="ops-audit-filter-actions"><Button type="submit">{t('Apply filters')}</Button><Button variant="outline" onClick={reset}>{t('Reset')}</Button>
            <p className="ops-audit-note">{changed ? t('Showing the last applied filters. Apply to run this selection.') : pending ? t('Loading the applied filters…') : t('Exact matching · newest first · up to 50 events per page')}</p>
        </div>
        <p className="ops-audit-note">{t('These filters query the local audit log across recorded environments. The connection toolbar does not restrict the results.')}</p>
    </form>;
}
