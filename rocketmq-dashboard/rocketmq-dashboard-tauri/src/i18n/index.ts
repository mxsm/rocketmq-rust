import { useSyncExternalStore } from 'react';
import { zhCN, type MessageKey } from './messages';

export type Locale = 'en' | 'zh-CN';
export const localePreferenceKey = 'rocketmq.dashboard.locale';

function readLocale(): Locale {
    try {
        return window.localStorage.getItem(localePreferenceKey) === 'zh-CN' ? 'zh-CN' : 'en';
    } catch {
        return 'en';
    }
}

let locale = readLocale();
const listeners = new Set<() => void>();

export function setLocale(next: Locale) {
    if (next !== 'en' && next !== 'zh-CN') return;
    try {
        window.localStorage.setItem(localePreferenceKey, next);
    } catch {
        // The current window can still change language when preferences cannot be saved.
    }
    applyLocale(next);
}

function applyLocale(next: Locale) {
    if (locale === next) return;
    locale = next;
    listeners.forEach(listener => listener());
}

function onStorage(event: StorageEvent) {
    if (event.key === localePreferenceKey || event.key === null) applyLocale(event.newValue === 'zh-CN' ? 'zh-CN' : 'en');
}

function subscribe(listener: () => void) {
    if (!listeners.size && typeof window !== 'undefined') window.addEventListener('storage', onStorage);
    listeners.add(listener);
    return () => {
        listeners.delete(listener);
        if (!listeners.size && typeof window !== 'undefined') window.removeEventListener('storage', onStorage);
    };
}

export const getLocale = () => locale;
// English retains the desktop's existing system date and number formats.
export const getFormatLocale = () => locale === 'zh-CN' ? locale : undefined;
export const useLocale = () => useSyncExternalStore(subscribe, getLocale, getLocale);

export type MessageValues = Record<string, string | number | boolean | null | undefined>;

// Most messages use their English text as the key. Context keys disambiguate identical English labels.
const contextualEnglish = new Map<string, string>([
    ['account.active', 'Active'], ['session.active', 'Active'],
]);

export function formatMessage(language: Locale, key: string, values?: MessageValues): string {
    const chinese: Readonly<Record<string, string>> = zhCN;
    const template = language === 'zh-CN' && Object.prototype.hasOwnProperty.call(chinese, key) ? chinese[key] : contextualEnglish.get(key) ?? key;
    return values ? template.replace(/\{(\w+)\}/g, (token, name) =>
        Object.prototype.hasOwnProperty.call(values, name) ? String(values[name] ?? '') : token) : template;
}

const translations = {
    en: (key: MessageKey, values?: MessageValues) => formatMessage('en', key, values),
    'zh-CN': (key: MessageKey, values?: MessageValues) => formatMessage('zh-CN', key, values),
};

/** For display helpers and client-side validation outside React. */
export const translate = (key: MessageKey, values?: MessageValues) => translations[locale](key, values);
export const useTranslation = () => translations[useLocale()];
