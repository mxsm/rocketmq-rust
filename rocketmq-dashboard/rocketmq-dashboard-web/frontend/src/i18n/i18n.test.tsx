import { act, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, describe, expect, it, vi } from 'vitest';
import App from '../App';
import { formatMessageTimestamp } from '../pages/messages/message-model';
import { authApi } from '../api/auth_api';
import { ApiClientError } from '../api/client';
import { formatMessage, localePreference, readLocale, selectLocale } from '.';

function renderLogin() {
  return render(<MemoryRouter initialEntries={['/login']} future={{ v7_startTransition: true, v7_relativeSplatPath: true }}><App /></MemoryRouter>);
}

afterEach(() => {
  vi.restoreAllMocks();
  act(() => selectLocale('en'));
});

describe('dashboard languages', () => {
  it('keeps English defaults for new, unsupported and unavailable storage', () => {
    window.localStorage.removeItem(localePreference);
    expect(readLocale()).toBe('en');
    window.localStorage.setItem(localePreference, 'fr');
    expect(readLocale()).toBe('en');
    vi.spyOn(Storage.prototype, 'getItem').mockImplementation(() => { throw new Error('storage disabled'); });
    expect(readLocale()).toBe('en');
  });

  it('falls back to English and preserves interpolation values as opaque text', () => {
    expect(formatMessage('zh-CN', 'New message for {name}', { name: 'Dashboard {other}' })).toBe('New message for Dashboard {other}');
    expect(formatMessage('zh-CN', 'master {before} → {after}', { before: 'a:1', after: 'b:2' })).toBe('主节点 a:1 → b:2');
    expect(formatMessage('en', 'master {before} → {after}', { before: 'a:1', after: 'b:2' })).toBe('master a:1 → b:2');
  });

  it('formats displayed timestamps using the chosen language and the same local time zone', () => {
    const value = Date.UTC(2026, 10, 29, 1, 9, 15);
    expect(formatMessageTimestamp(value)).toBe(new Date(value).toLocaleString());
    act(() => selectLocale('zh-CN'));
    expect(formatMessageTimestamp(value)).toBe(new Date(value).toLocaleString('zh-CN'));
  });

  it('keeps the login draft and translates an existing failure without another request', async () => {
    const session = vi.spyOn(authApi, 'session').mockResolvedValue({ authenticated: false, loginRequired: true });
    const login = vi.spyOn(authApi, 'login').mockRejectedValue(ApiClientError.localized('AUTH_ERROR', 'Authentication failed.'));
    const user = userEvent.setup();
    renderLogin();
    const username = await screen.findByLabelText('Username');
    await user.type(username, 'Dashboard');
    await user.type(screen.getByLabelText('Password'), 'fixture');
    await user.click(screen.getByRole('button', { name: 'Sign in' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('Authentication failed.');
    await user.selectOptions(screen.getByRole('combobox', { name: 'Language' }), 'zh-CN');
    expect(screen.getByLabelText('用户名')).toHaveValue('Dashboard');
    expect(screen.getByRole('alert')).toHaveTextContent('身份验证失败。');
    expect(document.documentElement.lang).toBe('zh-CN');
    expect(readLocale()).toBe('zh-CN');
    expect(session).toHaveBeenCalledTimes(1);
    expect(login).toHaveBeenCalledTimes(1);
    expect(new ApiClientError('CUSTOM', 'Authentication failed.').displayMessage).toBe('Authentication failed.');
  });

  it('applies the language in memory when preference writes are unavailable', async () => {
    vi.spyOn(Storage.prototype, 'setItem').mockImplementation(() => { throw new Error('storage disabled'); });
    vi.spyOn(authApi, 'session').mockRejectedValue(new Error('offline'));
    renderLogin();
    expect(await screen.findByRole('alert')).toHaveTextContent('Unable to load auth session.');
    await userEvent.selectOptions(screen.getByRole('combobox', { name: 'Language' }), 'zh-CN');
    expect(screen.getByRole('alert')).toHaveTextContent('无法加载认证会话。');
    expect(screen.getByRole('button', { name: '重试' })).toBeInTheDocument();
  });
});
