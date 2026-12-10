import { fireEvent, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { vi } from 'vitest';
import { configApi } from '../../api/config_api';
import { consumerApi } from '../../api/consumer_api';
import { selectLocale } from '../../i18n';
import type { ConsumerConfigView, ConsumerProgressView } from '../../types/consumer';
import { render } from '@testing-library/react';
import { ConsumerQueryScopeProvider } from './ConsumerQueryScopeProvider';
import ConsumerDetailContent from './ConsumerDetailContent';

vi.mock('../../api/consumer_api', () => ({
  consumerApi: { summary: vi.fn(), progress: vi.fn(), config: vi.fn(), resetOffset: vi.fn() }
}));
vi.mock('../../api/config_api', () => ({ configApi: { getConfig: vi.fn() } }));

function renderContent(group: string, initialTab?: 'overview' | 'progress' | 'reset') {
  return render(
    <ConsumerQueryScopeProvider>
      <ConsumerDetailContent group={group} initialTab={initialTab} />
    </ConsumerQueryScopeProvider>
  );
}

function configView(groupRetryPolicyJson: string): ConsumerConfigView {
  const config = {
    consumeEnable: true,
    consumeFromMinEnable: true,
    consumeBroadcastEnable: false,
    consumeMessageOrderly: false,
    retryQueueNums: 1,
    retryMaxTimes: 16,
    brokerId: 0,
    whichBrokerWhenConsumeSlowly: 1,
    notifyConsumerIdsChangedEnable: true,
    groupSysFlag: 0,
    consumeTimeoutMinute: 15,
    groupRetryPolicyJson
  };
  return {
    group: 'order-service',
    effective: config,
    inconsistentFields: [],
    targets: [{
      brokerName: 'broker-a',
      brokerAddress: '10.0.0.1:10911',
      config,
      subscriptionTopics: ['orders'],
      attributes: []
    }],
    queryScope: { mode: 'nameServer' }
  };
}

describe('ConsumerDetailContent', () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(configApi.getConfig).mockResolvedValue({
      environmentId: 'environment-default',
      environmentName: 'Default',
      revision: 1,
      endpoints: [{ endpointId: 'nameserver-1', endpointType: 'nameserver', address: '127.0.0.1:9876', role: 'primary', isEnabled: true, isActive: true, sortOrder: 0 }],
      currentNamesrv: '127.0.0.1:9876',
      namesrvAddrList: ['127.0.0.1:9876'],
      useVIPChannel: false,
      useTLS: false,
      webmcpMode: 'off',
      currentProxyAddr: null,
      proxyAddrList: [],
      storageBackend: 'sqlite',
      storageMode: 'singleNode'
    });
    vi.mocked(consumerApi.summary).mockResolvedValue({
      group: 'order-service',
      displayGroupName: 'order-service',
      category: 'NORMAL',
      connectionCount: 3,
      consumeTps: 10,
      diffTotal: 12,
      messageModel: 'MESSAGE_MODEL_CLUSTERING',
      consumeType: 'CONSUME_PASSIVELY',
      version: 530,
      versionDesc: 'V5_3_0',
      brokerNames: ['broker-a'],
      brokerAddresses: ['10.0.0.1:10911'],
      updateTimestamp: 1_700_000_000_000,
      queryScope: { mode: 'nameServer' }
    });
    vi.mocked(consumerApi.progress).mockResolvedValue({
      group: 'order-service',
      topicCount: 1,
      totalDiff: 12,
      topics: [
        {
          topic: 'orders',
          diffTotal: 12,
          lastTimestamp: 1_700_000_000_000,
          queues: [
            { brokerName: 'broker-a', queueId: 0, brokerOffset: 100, consumerOffset: 88, diffTotal: 12, clientInfo: '10.0.0.8@client-a', lastTimestamp: 1_700_000_000_000 }
          ]
        }
      ],
      queryScope: { mode: 'nameServer' }
    });
    vi.mocked(consumerApi.resetOffset).mockResolvedValue({ message: 'reset' });
    vi.mocked(consumerApi.config).mockResolvedValue(configView('{"retryPolicy":{"type":"CUSTOMIZED","next":[1000,5000]}}'));
  });

  it('renders overview metrics and grouped progress', async () => {
    const user = userEvent.setup();
    renderContent('order-service');

    expect(await screen.findByRole('tab', { name: 'Overview' })).toBeInTheDocument();
    expect(screen.getByText('CLUSTERING')).toBeInTheDocument();

    await user.click(screen.getByRole('tab', { name: 'Progress' }));
    expect(await screen.findByText('orders')).toBeInTheDocument();
    expect(screen.getByText('broker-a')).toBeInTheDocument();
    expect(screen.getByText('12')).toBeInTheDocument();
  });

  it('refreshes the active progress view without shifting the tab layout', async () => {
    const user = userEvent.setup();
    renderContent('order-service', 'progress');

    expect(await screen.findByText('Lag 12')).toBeInTheDocument();
    const refreshedProgress: ConsumerProgressView = {
      group: 'order-service',
      topicCount: 1,
      totalDiff: 7,
      topics: [{
        topic: 'orders',
        diffTotal: 7,
        lastTimestamp: 1_700_000_000_000,
        queues: [{
          brokerName: 'broker-a', queueId: 0, brokerOffset: 100, consumerOffset: 93,
          diffTotal: 7, clientInfo: '10.0.0.8@client-a', lastTimestamp: 1_700_000_000_000
        }]
      }],
      queryScope: { mode: 'nameServer' }
    };
    let resolveRefresh!: (value: typeof refreshedProgress) => void;
    vi.mocked(consumerApi.progress).mockImplementationOnce(() => new Promise((resolve) => {
      resolveRefresh = resolve;
    }));

    await user.click(screen.getByRole('button', { name: 'Refresh' }));
    expect(screen.getByRole('button', { name: 'Refreshing' })).toBeDisabled();
    resolveRefresh(refreshedProgress);
    await waitFor(() => expect(consumerApi.progress).toHaveBeenCalledTimes(2));
    expect(await screen.findByText('Lag 7')).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: 'Progress' })).toHaveAttribute('data-state', 'active');
  });

  it('requires a valid timestamp before reset review', async () => {
    const user = userEvent.setup();
    renderContent('order-service');
    await screen.findByRole('tab', { name: 'Overview' });

    await user.click(screen.getByRole('tab', { name: 'Reset offset' }));
    await user.click(screen.getByRole('button', { name: 'Review reset' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('Select a valid reset time.');
    expect(consumerApi.resetOffset).not.toHaveBeenCalled();
  });

  it('resets to an explicit local time and explains that current time skips replay', async () => {
    const user = userEvent.setup();
    const resetTimestamp = new Date(2026, 7, 15, 10, 30, 0, 0).getTime();
    renderContent('order-service', 'reset');

    expect(await screen.findByText(/Selecting the current time moves the group to the queue tail/)).toBeInTheDocument();
    fireEvent.change(screen.getByLabelText('Reset time'), { target: { value: '2026-08-15T10:30' } });
    await user.click(screen.getByRole('button', { name: 'Review reset' }));
    expect(screen.getByRole('alertdialog')).toHaveTextContent(new Date(resetTimestamp).toLocaleString());
    await user.click(screen.getByRole('button', { name: 'Confirm reset' }));

    await waitFor(() => expect(consumerApi.resetOffset).toHaveBeenCalledWith('order-service', {
      topic: 'orders',
      resetTimestamp,
      force: false
    }));
  });

  it('groups broker configuration and keeps the retry policy collapsed until requested', async () => {
    const user = userEvent.setup();
    renderContent('order-service');

    await user.click(await screen.findByRole('tab', { name: 'Configuration' }));

    expect(await screen.findByRole('heading', { name: 'Effective settings' })).toBeInTheDocument();
    expect(screen.getByRole('heading', { name: 'broker-a' })).toBeInTheDocument();
    expect(screen.getByRole('heading', { name: 'Consumption' })).toBeInTheDocument();
    expect(screen.getByText('CUSTOMIZED · 2 retry intervals')).toBeInTheDocument();
    const retryPolicy = screen.getByText('Retry policy').closest('details');
    expect(retryPolicy).not.toHaveAttribute('open');

    await user.click(screen.getByText('Retry policy'));
    expect(retryPolicy).toHaveAttribute('open');
    expect(screen.getByText(/"retryPolicy"/)).toBeInTheDocument();
  });

  it.each([
    ['', '未上报重试策略。'],
    ['No retry policy was reported.', 'No retry policy was reported.']
  ])('distinguishes missing retry policy from raw broker text (%j)', async (policy, expected) => {
    vi.mocked(consumerApi.config).mockResolvedValue(configView(policy));
    selectLocale('zh-CN');
    const user = userEvent.setup();
    renderContent('order-service');
    await user.click(await screen.findByRole('tab', { name: '配置' }));
    await user.click(await screen.findByText('重试策略'));
    expect(screen.getByText(expected, { selector: 'pre' })).toBeVisible();
  });
});
