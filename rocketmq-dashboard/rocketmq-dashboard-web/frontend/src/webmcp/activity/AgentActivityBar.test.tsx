import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { useState } from 'react';
import { afterEach, expect, it, vi } from 'vitest';
import { selectLocale } from '../../i18n';
import { WebMcpStatusBadge } from '../../layouts/Header';
import { renderAtRoute } from '../../test/render';
import type { DashboardConfigView } from '../../types/config';
import WebMcpProvider from '../WebMcpProvider';
import { unsupportedStatus, WebMcpStatusContext, type WebMcpStatus } from '../status';
import { FakeModelContext } from '../testing/fake-model-context';
import AgentActivityBar from './AgentActivityBar';
import { clearActivity, recordActivity } from './activity-store';

const readStatus: WebMcpStatus = { ...unsupportedStatus, status: 'read', toolNames: ['get_dashboard_context'] };

const config: DashboardConfigView = {
  environmentId: 'local',
  environmentName: 'Local',
  revision: 1,
  endpoints: [],
  currentNamesrv: null,
  namesrvAddrList: [],
  proxyAddrList: [],
  storageBackend: 'file',
  storageMode: 'singleNode',
  useTLS: false,
  useVIPChannel: false,
  webmcpMode: 'read'
};
const session = { loginRequired: true, authenticated: true, username: 'ops', loginTime: 1 };
const shell = { current: { config, session } };

function NativeActivity() {
  const [status, publishStatus] = useState(unsupportedStatus);
  return (
    <WebMcpStatusContext.Provider value={status}>
      <WebMcpProvider {...shell.current} currentShellState={shell} publishStatus={publishStatus} />
      <WebMcpStatusBadge />
      <AgentActivityBar />
    </WebMcpStatusContext.Provider>
  );
}

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
  Reflect.deleteProperty(document, 'modelContext');
  clearActivity();
  selectLocale('en');
});

it('shows safe call details, limits history to 20 and expires five minutes after the last call', () => {
  vi.useFakeTimers();
  render(<WebMcpStatusContext.Provider value={readStatus}><AgentActivityBar /></WebMcpStatusContext.Provider>);
  expect(screen.queryByRole('region', { name: 'Agent activity' })).not.toBeInTheDocument();
  act(() => recordActivity('test_tool', 'registered'));
  expect(screen.queryByRole('region', { name: 'Agent activity' })).not.toBeInTheDocument();
  act(() => {
    for (let index = 0; index <= 20; index++) {
      recordActivity('test_tool', 'succeeded', 12, { topic: `topic_${index}`, url: 'https://private.test' });
    }
  });
  const toggle = screen.getByRole('button', { name: 'History (20)' });
  expect(toggle).toHaveAttribute('aria-expanded', 'false');
  fireEvent.click(toggle);
  const history = screen.getByRole('list', { name: 'Agent call history' });
  expect(within(history).getAllByRole('listitem')).toHaveLength(20);
  const first = within(history).getAllByRole('listitem')[0];
  expect(first).toHaveTextContent('test_tool');
  expect(first).toHaveTextContent('topic=topic_20');
  expect(first).toHaveTextContent('Succeeded');
  expect(first).toHaveTextContent('12 ms');
  expect(first.querySelector('time')).toHaveAttribute('datetime', new Date().toISOString());
  expect(within(history).queryByText('topic=topic_0')).not.toBeInTheDocument();
  expect(history).not.toHaveTextContent('private.test');
  act(() => vi.advanceTimersByTime(299_999));
  expect(history).toBeVisible();
  act(() => vi.advanceTimersByTime(1));
  expect(screen.queryByRole('region', { name: 'Agent activity' })).not.toBeInTheDocument();
});

it('tracks concurrent executions of the same tool and stops, clears and resumes the native catalog', async () => {
  const native = new FakeModelContext();
  vi.stubGlobal('isSecureContext', true);
  Object.defineProperty(document, 'modelContext', { value: native, configurable: true });
  let finishFirst!: (response: Response) => void;
  const fetch = vi.fn()
    .mockImplementationOnce(() => new Promise<Response>((resolve) => { finishFirst = resolve; }))
    .mockImplementationOnce(() => new Promise<Response>(() => {}));
  vi.stubGlobal('fetch', fetch);
  const user = userEvent.setup();
  const view = renderAtRoute(<NativeActivity />);
  await waitFor(async () => expect(await native.getTools()).toHaveLength(18));
  expect(screen.getByText('WebMCP read-only')).toBeVisible();
  expect(screen.queryByRole('region', { name: 'Agent activity' })).not.toBeInTheDocument();

  let first!: Promise<unknown>;
  let second!: Promise<unknown>;
  act(() => {
    first = native.invoke('get_broker', { brokerName: 'broker-a' });
    second = native.invoke('get_broker', { brokerName: 'broker-b' }).catch((error: unknown) => error);
  });
  const running = screen.getByRole('list', { name: 'Running calls' });
  expect(within(running).getAllByRole('listitem')).toHaveLength(2);
  expect(running).toHaveTextContent('brokerName=broker-a');
  expect(running).toHaveTextContent('brokerName=broker-b');
  const announcements = screen.getAllByText('Agent started get_broker');
  expect(announcements).toHaveLength(2);
  expect(announcements[0].parentElement).toHaveAttribute('aria-live', 'polite');

  await act(async () => {
    finishFirst(Response.json({ success: true, code: 'OK', message: '', data: { entries: {} } }));
    await expect(first).resolves.toMatchObject({ ok: true });
  });
  expect(running).not.toHaveTextContent('brokerName=broker-a');
  expect(running).toHaveTextContent('brokerName=broker-b');
  await user.click(screen.getByRole('button', { name: 'History (1)' }));
  expect(screen.getByRole('list', { name: 'Agent call history' })).toHaveTextContent('brokerName=broker-a');

  await user.click(screen.getByRole('button', { name: 'Stop agent operations' }));
  expect(await native.getTools()).toEqual([]);
  expect(await second).toHaveProperty('name', 'AbortError');
  expect(screen.getByText('WebMCP stopped')).toBeVisible();
  const stopped = screen.getByRole('region', { name: 'Agent activity' });
  expect(within(stopped).getByText('Stopped')).toBeVisible();
  expect(stopped).not.toHaveTextContent('broker-');
  expect(screen.queryByRole('button', { name: /history/i })).not.toBeInTheDocument();
  await user.click(within(stopped).getByRole('button', { name: 'Resume agent operations' }));
  await waitFor(async () => expect(await native.getTools()).toHaveLength(18));
  expect(screen.getByText('WebMCP read-only')).toBeVisible();
  expect(screen.getByText('WebMCP read-only').parentElement).toHaveFocus();
  expect(stopped).not.toBeInTheDocument();

  act(() => recordActivity('test_tool', 'succeeded'));
  await user.click(screen.getByRole('button', { name: 'Stop agent operations' }));
  view.unmount();
  renderAtRoute(<NativeActivity />);
  await waitFor(async () => expect(await native.getTools()).toHaveLength(18));
  expect(screen.queryByText('WebMCP stopped')).not.toBeInTheDocument();
});

it.each([
  ['disabled', false, 'WebMCP off', 0],
  ['read', false, 'WebMCP read-only', 1],
  ['write', false, 'WebMCP write', 1],
  ['disabled', true, 'WebMCP stopped', 0]
] as const)('labels status %s (stopped: %s) and describes its tool count on focus', async (status, stopped, label, count) => {
  const user = userEvent.setup();
  render(
    <WebMcpStatusContext.Provider value={{ ...readStatus, status, stopped, toolNames: count ? readStatus.toolNames : [] }}>
      <WebMcpStatusBadge />
    </WebMcpStatusContext.Provider>
  );
  const badge = screen.getByText(label);
  await user.tab();
  expect(badge.parentElement).toHaveFocus();
  expect(await screen.findByRole('tooltip')).toHaveTextContent(`Available tools: ${count}`);
});

it('hides the badge when unsupported and localizes the badge, tooltip and activity controls live', async () => {
  const user = userEvent.setup();
  const view = render(<WebMcpStatusBadge />);
  expect(screen.queryByText(/webmcp/i)).not.toBeInTheDocument();
  view.rerender(
    <WebMcpStatusContext.Provider value={readStatus}><WebMcpStatusBadge /><AgentActivityBar /></WebMcpStatusContext.Provider>
  );
  act(() => recordActivity('test_tool', 'failed'));
  expect(screen.getByRole('button', { name: 'Stop agent operations' })).toBeVisible();
  act(() => selectLocale('zh-CN'));
  expect(screen.getByRole('region', { name: 'Agent 活动' })).toBeVisible();
  expect(screen.getByRole('button', { name: '停止 Agent 操作' })).toBeVisible();
  expect(screen.getByRole('button', { name: '历史记录（1）' })).toBeVisible();
  await user.tab();
  expect(screen.getByText('WebMCP 只读').parentElement).toHaveFocus();
  expect(await screen.findByRole('tooltip')).toHaveTextContent('可用工具：1 个');
});
