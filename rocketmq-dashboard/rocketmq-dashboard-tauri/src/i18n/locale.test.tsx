import { toast } from 'sonner';
import { renderToStaticMarkup } from 'react-dom/server';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { LanguageSelect } from './LanguageSelect';
import { formatMessage, getLocale, localePreferenceKey, setLocale } from './index';
import { caughtFeedback, displayFeedback, InputError, message } from './feedback';
import { zhCN } from './messages';
import { createReadResource } from '../hooks/readResource';
import { DashboardClientError, dashboardFeedback } from '../services/invoke';
import { showToast } from './toast';
import { copyMessageValue } from '../features/message/components/MessageInspector';
import { buildAclPolicyChange, emptyPolicyEntry } from '../features/acl/policyDraft';
import { initialNavigation, navigationReducer } from '../stores/navigation';
import { accountStatus } from '../pages/account/accountModel';
import { SessionTable } from '../pages/account/SessionTable';
import { sessionTimestamp } from '../pages/account/sessionModel';

afterEach(() => {
    setLocale('en');
    vi.unstubAllGlobals();
});

describe('dashboard language', () => {
    it('restores a supported preference and defaults to English for unknown or inaccessible storage', async () => {
        let stored: string | null = null;
        vi.stubGlobal('window', { localStorage: {
            getItem: () => stored,
            setItem: (key: string, value: string) => { expect(key).toBe(localePreferenceKey); stored = value; },
        } });
        setLocale('zh-CN');
        expect(stored).toBe('zh-CN');
        vi.resetModules();
        expect((await import('./index')).getLocale()).toBe('zh-CN');
        stored = 'unrecognized';
        vi.resetModules();
        expect((await import('./index')).getLocale()).toBe('en');
        vi.stubGlobal('window', { get localStorage() { throw new Error('Unavailable'); } });
        vi.resetModules();
        const language = await import('./index');
        expect(language.getLocale()).toBe('en');
        language.setLocale('zh-CN');
        expect(language.getLocale()).toBe('zh-CN');
    });

    it('formats display dates in Chinese and restores the system format for English', () => {
        const epoch = Date.UTC(2024, 1, 3, 16, 45, 12);
        const date = new Date(epoch);
        expect(sessionTimestamp(epoch)).toBe(date.toLocaleString());
        setLocale('zh-CN');
        expect(sessionTimestamp(epoch)).toBe(date.toLocaleString('zh-CN'));
        setLocale('en');
        expect(sessionTimestamp(epoch)).toBe(date.toLocaleString());
    });

    it('uses an accessible native selector with stable values and native-language names', () => {
        setLocale('zh-CN');
        expect(renderToStaticMarkup(<LanguageSelect />)).toContain('aria-label="语言"');
        expect(renderToStaticMarkup(<LanguageSelect />)).toMatch(/value="en"[^>]*>English<\/option>/);
        expect(renderToStaticMarkup(<LanguageSelect />)).toMatch(/value="zh-CN"[^>]*selected[^>]*>简体中文<\/option>/);
    });

    it('falls back to source text and interpolates data literally, including braces and replacement characters', () => {
        const name = 'Dashboard {$&}';
        expect(formatMessage('zh-CN', 'Untranslated {name}', { name })).toBe('Untranslated Dashboard {$&}');
        expect(formatMessage('zh-CN', 'Copy {key}', { key: name })).toBe('复制 Dashboard {$&}');
        for (const [source, chinese] of Object.entries(zhCN)) {
            const tokens = (value: string) => (value.match(/\{\w+\}/g) ?? []).sort();
            expect(chinese.trim(), source).not.toBe('');
            expect(tokens(chinese), source).toEqual(tokens(source));
        }
    });

    it('changes existing local errors without repeating the read or translating a matching backend message', async () => {
        const fallback = 'Topics could not be read.';
        const failed = vi.fn().mockRejectedValue(new Error('transport detail'));
        const read = createReadResource(failed, fallback);
        await read.read();
        const remote = new DashboardClientError({ code: 'example', message: fallback, retryable: true, category: 'unavailable' });
        const raw = dashboardFeedback(remote, fallback);
        const local = caughtFeedback(new InputError('Enter a Topic.'));
        expect(read.getSnapshot().error).toBe(fallback);
        setLocale('zh-CN');
        expect(read.getSnapshot().error).toBe('无法读取主题。');
        expect(displayFeedback(raw)).toBe(fallback);
        expect(displayFeedback(local)).toBe('请输入主题。');
        expect(displayFeedback(message('{label} is outside its supported integer range.', { label: message('Retry queues') })))
            .toBe('重试队列数超出支持的整数范围。');
        setLocale('en');
        expect(read.getSnapshot().error).toBe(fallback);
        expect(failed).toHaveBeenCalledTimes(1);
    });

    it('keeps a pending clipboard operation and its visible notification in the active language', async () => {
        let complete: () => void;
        const writeText = vi.fn(() => new Promise<void>(resolve => { complete = resolve; }));
        vi.stubGlobal('navigator', { clipboard: { writeText } });
        const pending = copyMessageValue('Raw {Message body}', 'Message body');
        setLocale('zh-CN');
        complete();
        await pending;
        const notice = toast.getHistory().at(-1);
        if (!notice || !('title' in notice) || typeof notice.title === 'function') throw new Error('Expected a copy notification');
        expect(renderToStaticMarkup(<>{notice.title}</>)).toBe('已复制消息正文');
        setLocale('en');
        expect(renderToStaticMarkup(<>{notice.title}</>)).toBe('Message body copied');
        expect(writeText.mock.calls).toEqual([['Raw {Message body}']]);
        setLocale('zh-CN');
        showToast('error', caughtFeedback(new Error('Request ID copied')));
        expect(toast.getHistory().at(-1)).toMatchObject({ title: 'Request ID copied' });
    });

    it('distinguishes an enabled account and a valid session despite their shared English label', () => {
        const profile = { userId: 1, username: 'operator', isActive: true, mustChangePassword: false, createdAt: '', updatedAt: '', lastLoginAt: null };
        const session = { id: 'a81f32c0-1234-4234-a234-123456789012', username: 'operator', createdAtMs: 1,
            expiresAtMs: Date.now() + 3600000, lastSeenAtMs: null, revokedAtMs: null, current: true };
        expect(accountStatus(profile, false).label).toBe('Active');
        expect(renderToStaticMarkup(<SessionTable username={profile.username} items={[session]} />)).toContain('>Active<');
        setLocale('zh-CN');
        expect(accountStatus(profile, false).label).toBe('已启用');
        expect(renderToStaticMarkup(<SessionTable username={profile.username} items={[session]} />)).toContain('>有效<');
        expect(formatMessage('zh-CN', 'Active')).toBe('活跃');
    });

    it('keeps ACL payloads, resource identities and navigation keys stable under Chinese', () => {
        setLocale('zh-CN');
        expect(getLocale()).toBe('zh-CN');
        const scope = { clusterName: 'Dashboard', brokerName: 'Active', brokerAddr: '127.0.0.1:10911' };
        const draft = { policyType: 'Custom' as const, entries: [{ ...emptyPolicyEntry(), resources: ['Topic:Dashboard'] }] };
        const request = buildAclPolicyChange(scope, 'User:Active', draft, null);
        expect(request).toEqual({ scope, subject: 'User:Active', policies: [{ policyType: 'Custom',
            entries: [{ resources: ['Topic:Dashboard'], actions: ['Pub', 'Sub'], sourceIps: [], decision: 'Allow' }] }] });
        const open = navigationReducer(initialNavigation, { type: 'open', tab: 'Account', environmentId: 'Active' });
        expect(navigationReducer(open, { type: 'reset', environmentId: 'Dashboard' }).current.id).toBe(open.current.id);
    });
});
