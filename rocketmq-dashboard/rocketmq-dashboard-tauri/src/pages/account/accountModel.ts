import { getFormatLocale, translate } from '../../i18n';
import type { UserProfile } from '../../features/auth/types/auth.types';
export function accountStatus(profile: UserProfile | null, stale: boolean): { label: string; tone: 'neutral' | 'success' | 'warning' } {
    if (!profile) return { label: translate('Status not available'), tone: 'neutral' };
    if (stale) return { label: translate('Previous observation'), tone: 'neutral' };
    return profile.isActive ? { label: translate('account.active'), tone: 'success' } : { label: translate('Disabled'), tone: 'warning' };
}
export function accountTimestamp(value: string | null): string {
    if (!value) return translate('Not recorded');
    const time = new Date(value);
    return Number.isNaN(time.getTime()) ? translate('Not recorded') : time.toLocaleString(getFormatLocale());
}
