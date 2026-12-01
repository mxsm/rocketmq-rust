import { getFormatLocale, getLocale, useTranslation, translate } from '../../../i18n';
import { PageState } from '../../../components/layout/PageState';
import type { ReadState } from '../readResource';

export const formatObservation = (value: number | null) => value === null ? translate('Not observed') : new Date(value).toLocaleString(getFormatLocale());

export const sentenceLabel = (label: string) => getLocale() === 'en' ? label.toLowerCase() : label;

export function RegionNotice({ state, label, inlineLabel = sentenceLabel(label) }: { state: ReadState<unknown>; label: string; inlineLabel?: string }) {
    const t = useTranslation();
    if (state.error) return <PageState kind={state.data === null ? 'error' : 'stale'}
        title={`${label} ${state.data === null ? t('unavailable') : t('refresh failed')}`}
        description={<>{state.error}{state.data !== null && <span>{t(' Showing previous data received {receivedAt}.', { receivedAt: formatObservation(state.receivedAt) })}</span>}</>} />;
    if (state.pending) return state.data === null
        ? <PageState kind="loading" title={t('Loading {value}…', { value: inlineLabel })} />
        : <p className="ops-dashboard-read-state" role="status">{t('Refreshing {value}… Previous data received {receivedAt}.', { value: inlineLabel, receivedAt: formatObservation(state.receivedAt) })}</p>;
    return null;
}
