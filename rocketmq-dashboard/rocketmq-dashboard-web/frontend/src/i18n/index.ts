import { useCallback, useMemo, useState, useSyncExternalStore } from 'react';
import { common } from './messages/common';
import { consumers } from './messages/consumers';
import { governance } from './messages/governance';
import { messages } from './messages/messages';
import { overview } from './messages/overview';
import { settings } from './messages/settings';
import { topics } from './messages/topics';
import { topology } from './messages/topology';

// English source messages are also the catalog keys and the fallback text.
const chinese = { ...common, ...consumers, ...governance, ...messages, ...overview, ...settings, ...topics, ...topology };
export type Message = keyof typeof chinese;
export type Locale = 'en' | 'zh-CN';
export const localePreference = 'rocketmq.dashboard.locale';
const listeners = new Set<() => void>();

export function readLocale(): Locale {
  try {
    return window.localStorage.getItem(localePreference) === 'zh-CN' ? 'zh-CN' : 'en';
  } catch {
    return 'en';
  }
}

let locale = readLocale();
const currentLocale = () => locale;

/** Keep the original browser formatting for the default English interface. */
export const getFormatLocale = () => locale === 'zh-CN' ? locale : undefined;

export function formatMessage(language: Locale, english: string, values?: Record<string, string | number>): string {
  const text = language === 'zh-CN' && Object.prototype.hasOwnProperty.call(chinese, english)
    ? chinese[english as Message] : english;
  return values ? text.replace(/\{(\w+)\}/g, (token, key: string) => Object.prototype.hasOwnProperty.call(values, key) ? String(values[key]) : token) : text;
}

export function t(english: Message, values?: Record<string, string | number>): string {
  return formatMessage(locale, english, values);
}

function applyLocale(next: Locale) {
  locale = next;
  document.documentElement.lang = next;
  document.title = t('RocketMQ Dashboard Web');
  listeners.forEach((notify) => notify());
}

export function selectLocale(next: Locale) {
  try {
    window.localStorage.setItem(localePreference, next);
  } catch {
    // Storage can be disabled in an embedded or private browser. The selection still applies to this tab.
  }
  applyLocale(next);
}

function onStorage(event: StorageEvent) {
  if (event.key === localePreference || event.key === null) applyLocale(readLocale());
}

function subscribe(notify: () => void) {
  if (listeners.size === 0) window.addEventListener('storage', onStorage);
  listeners.add(notify);
  return () => {
    listeners.delete(notify);
    if (listeners.size === 0) window.removeEventListener('storage', onStorage);
  };
}

export function useLocale() {
  return useSyncExternalStore(subscribe, currentLocale, () => 'en' as const);
}

/** Retain message inputs so visible asynchronous feedback follows language changes without repeating the request. */
export function useFeedback<T>(initial: T) {
  const [read, setRead] = useState<() => T>(() => () => initial);
  const set = useCallback((value: T | (() => T)) => {
    setRead(() => typeof value === 'function' ? value as () => T : () => value);
  }, []);
  const language = useLocale();
  const value = useMemo(read, [read, language]);
  return [value, set] as const;
}
