import { getFormatLocale, useTranslation, translate } from '../../../i18n';
import { PageState } from '../../../components/layout/PageState';
import type { ReadState } from '../readResource';

export const formatObservation = (value: number | null) => value === null ? translate('Not observed') : new Date(value).toLocaleString(getFormatLocale());

export function RegionNotice({ state, label }: { state: ReadState<unknown>; label: string }) {
    const t = useTranslation();
    if (state.error) return <PageState kind={state.data === null ? 'error' : 'stale'}
        title={`${label} ${state.data === null ? t('unavailable') : t('refresh failed')}`}
        description={<>{state.error}{state.data !== null && <span>{t(' Showing previous data received {receivedAt}.', { receivedAt: formatObservation(state.receivedAt) })}</span>}</>} />;
    if (state.pending) return state.data === null
        ? <PageState kind="loading" title={t('Loading {value}…', { value: label.toLowerCase() })} />
        : <p className="ops-dashboard-read-state" role="status">{t('Refreshing {value}… Previous data received {receivedAt}.', { value: label.toLowerCase(), receivedAt: formatObservation(state.receivedAt) })}</p>;
    return null;
}
