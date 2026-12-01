import { getFormatLocale, getLocale, translate } from '../../i18n';
const units = ['bytes', 'KB', 'MB', 'GB', 'TB', 'PB'];
const sizeOptions = { maximumFractionDigits: 2 };
const sizeFormatters = { en: new Intl.NumberFormat(undefined, sizeOptions), 'zh-CN': new Intl.NumberFormat('zh-CN', sizeOptions) };

export function diagnosticBytes(value: number | null | undefined): { display: string; exact: string | undefined } {
    if (value == null) return { display: translate('Not measured'), exact: undefined };
    if (!Number.isSafeInteger(value) || value < 0) return { display: translate('Unknown / unavailable'), exact: undefined };
    const unit = value === 0 ? 0 : Math.min(Math.floor(Math.log10(value) / 3), units.length - 1);
    return { display: `${sizeFormatters[getLocale()].format(value / 1000 ** unit)} ${unit === 0 ? translate('bytes') : units[unit]}`, exact: translate('{value} bytes', { value: value.toLocaleString(getFormatLocale()) }) };
}

export function diagnosticTime(value: number | null | undefined): string {
    if (value == null) return translate('Not observed');
    const date = new Date(value);
    return Number.isFinite(value) && Number.isFinite(date.getTime()) ? date.toLocaleString(getFormatLocale()) : translate('Unknown / unavailable');
}

export function observationAge(checkedAt: number | null | undefined, now: number): 'current' | 'stale' | 'unknown' {
    if (checkedAt == null || !Number.isFinite(checkedAt) || !Number.isFinite(now) || checkedAt > now) return 'unknown';
    return now - checkedAt >= 60_000 ? 'stale' : 'current';
}

export const diagnosticCount = (value: number | null | undefined, unit = '') => value != null && Number.isSafeInteger(value) && value >= 0 ? `${value.toLocaleString(getFormatLocale())}${unit ? ` ${unit}` : ''}` : translate('Unknown / unavailable');
