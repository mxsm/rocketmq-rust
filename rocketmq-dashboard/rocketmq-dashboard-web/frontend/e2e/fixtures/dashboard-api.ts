import type { Page } from '@playwright/test';
import type { ApiResponse } from '../../src/types/api';
import type { AuditEventPage } from '../../src/types/audit';
import type { SessionView } from '../../src/types/auth';
import type { BrokerListView, BrokerRuntimeStats, BrokerConfigView } from '../../src/types/broker';
import type { DashboardConfigView, NameserverAvailabilityView } from '../../src/types/config';
import type {
  ConsumerGroupListView, ConsumerSummaryView, ConsumerProgressView, ConsumerRunningInfoView
} from '../../src/types/consumer';
import type { DashboardHistorySeries, DashboardOverview, DashboardTopicCurrent } from '../../src/types/dashboard';
import type { MessageListView, MessageTraceView, MessageView } from '../../src/types/message';
import type { ProducerInfo } from '../../src/types/producer';
import type { TopicInfo, TopicListView } from '../../src/types/topic';
import type { TopologySnapshot } from '../../src/types/topology';

export const topic = 'checkout-events';
export const group = 'checkout-workers';
export const brokerName = 'broker-east';
export const clusterName = 'east-cluster';
export const producerGroup = 'checkout-publisher';
export const clientId = 'checkout-client';
export const messageId = '7F00000100002A9F0000000000000123';
export const date = '2026-01-15';
export const timestamp = Date.parse(`${date}T12:00:00Z`);
export const consumerPath = `/api/consumers/${group}`;
export const topicPath = `/api/topics/${topic}`;
export const runningInfoPath = `${consumerPath}/clients/${clientId}/running-info`;

const nameServer = '127.0.0.1:9876';
const address = '127.0.0.1:10911';
const version = '5.3.3';
const queryScope = { mode: 'nameServer' } as const;
const consumerSummary = {
  group, displayGroupName: group, category: 'NORMAL', connectionCount: 2, consumeTps: 31,
  diffTotal: 73, messageModel: 'CLUSTERING', consumeType: 'CONSUME_PASSIVELY',
  version: 500, versionDesc: version, brokerNames: [brokerName], brokerAddresses: [address],
  updateTimestamp: timestamp, queryScope
} satisfies ConsumerSummaryView;
const topicInfo = {
  topic, brokerName, brokers: [brokerName], clusters: [clusterName],
  readQueueCount: 4, writeQueueCount: 6, perm: 6, category: 'NORMAL', messageType: 'NORMAL',
  order: false, systemTopic: false
} satisfies TopicInfo;
const normalMessage = {
  topic, messageId, keys: 'checkout-123', tags: 'Paid', bornTimestamp: timestamp,
  storeTimestamp: timestamp, bornHost: address, storeHost: address, queueId: 1, queueOffset: 18,
  storeSize: 220, reconsumeTimes: 0, bodyCRC: 0, sysFlag: 0, flag: 0, preparedTransactionOffset: 0,
  body: 'paid', originalBody: { bytes: 4, prefix: [112, 97, 105, 100] }, properties: {}
} satisfies MessageView;

type Envelope = Required<Pick<ApiResponse<unknown>, 'success' | 'code' | 'message' | 'data'>>;

function ok<T>(data: T) {
  return { success: true, code: 'OK', message: 'Success', data };
}

function error(code: string, message: string): Envelope {
  return { success: false, code, message, data: null };
}

function history(metric: string, value: number, requestedDate: string): DashboardHistorySeries {
  return { metric, date: requestedDate, collected: true, points: [{ timestamp, value }] };
}

function responses(webmcpMode: DashboardConfigView['webmcpMode']) {
  return {
    '/api/auth/session': ok<SessionView>({ loginRequired: true, authenticated: true, username: 'operator', loginTime: timestamp }),
    '/api/config': ok<DashboardConfigView>({
      environmentId: 'test-east', environmentName: 'East Test', revision: 1,
      endpoints: [{
        endpointId: 'ns-east', endpointType: 'nameserver', address: nameServer,
        role: 'primary', isEnabled: true, isActive: true, sortOrder: 0
      }],
      currentNamesrv: nameServer, namesrvAddrList: [nameServer], useVIPChannel: false, useTLS: false,
      currentProxyAddr: null, proxyAddrList: [], storageBackend: 'file', storageMode: 'singleNode', webmcpMode
    }),
    '/api/config/nameservers': ok<NameserverAvailabilityView>({
      endpoints: [{ address: nameServer, status: 'available', checkedAt: timestamp }]
    }),
    '/api/dashboard/overview': ok<DashboardOverview>({
      currentNamesrv: nameServer, brokerCount: 1, topicCount: 2, consumerGroupCount: 1,
      producerCount: 1, messageBacklog: 73, systemStatus: 'HEALTHY'
    }),
    '/api/dashboard/topic-current': ok<DashboardTopicCurrent>({
      totalTopics: 2, topTopics: [{ topic, totalMsg: 128, inTps: 35, outTps: 31 }]
    }),
    '/api/topology': ok<TopologySnapshot>({
      generatedAt: timestamp, sources: [{ source: 'brokers', status: 'ok', durationMs: 8 }],
      nameServers: [{ address: nameServer, current: true, status: 'available', checkedAt: timestamp }],
      clusters: [{
        clusterName, produceTps: 35, consumeTps: 31,
        brokers: [{ brokerName, masterAddress: address, slaveAddresses: [], version, produceTps: 35, consumeTps: 31 }]
      }],
      controllers: [], producers: [], consumers: [],
      totals: { producerGroups: 1, consumerGroups: 1, messageBacklog: 73 }
    }),
    '/api/brokers': ok<BrokerListView>({
      items: [{ clusterName, brokerName, brokerId: 0, address, role: 'MASTER', version, produceTps: 35, consumeTps: 31 }],
      total: 1
    }),
    [`/api/brokers/${brokerName}/runtime`]: ok<BrokerRuntimeStats>({
      brokerName, address, entries: { brokerVersion: version, putTps: '35' }
    }),
    [`/api/brokers/${brokerName}/config`]: ok<BrokerConfigView>({
      brokerName, address, entries: { brokerClusterName: clusterName, brokerRole: 'ASYNC_MASTER' }
    }),
    '/api/topics': ok<TopicListView>({
      items: [topicInfo, { ...topicInfo, topic: 'shipment-events', readQueueCount: 8, writeQueueCount: 8 }],
      total: 2, targets: [{ clusterName, brokerNames: [brokerName] }]
    }),
    [topicPath]: ok(topicInfo),
    '/api/producers': ok<ProducerInfo[]>([{ topic, producerGroup, connectionCount: 3, brokerNames: [brokerName] }]),
    '/api/consumers': ok<ConsumerGroupListView>({
      items: [{ ...consumerSummary, rawGroupName: group }], total: 1, queryScope,
      capabilities: { connections: true, progress: true, configuration: true, runningInfo: true, jstack: true }
    }),
    [consumerPath]: ok<ConsumerSummaryView>(consumerSummary),
    [`${consumerPath}/progress`]: ok<ConsumerProgressView>({
      group, queryScope, topicCount: 1, totalDiff: 73,
      topics: [{
        topic, diffTotal: 73, lastTimestamp: timestamp,
        queues: [{ brokerName, queueId: 1, brokerOffset: 100, consumerOffset: 27, diffTotal: 73, clientInfo: clientId, lastTimestamp: timestamp }]
      }]
    }),
    [runningInfoPath]: ok<ConsumerRunningInfoView>({
      consumerGroup: group, clientId, properties: [{ key: 'PROP_CLIENT_VERSION', value: version }],
      subscriptions: [{ topic, subString: '*', expressionType: 'TAG', tagsSet: [], codeSet: [], subVersion: timestamp }],
      processQueues: [{
        topic, brokerName, queueId: 1, cachedMessageCount: 9, cachedMessageSizeInMib: 1,
        commitOffset: 27, dropped: false, lastConsumeTimestamp: timestamp
      }],
      jstack: null, truncated: false
    }),
    '/api/messages': ok<MessageListView>({ items: [normalMessage], total: 1 }),
    '/api/messages/dlq': ok<MessageListView>({
      items: [{ ...normalMessage, topic: `%DLQ%${group}`, messageId: 'DLQ-123', reconsumeTimes: 16 }], total: 1
    }),
    [`/api/messages/${messageId}/trace`]: ok<MessageTraceView>({
      messageId, traceTopic: 'RMQ_SYS_TRACE_TOPIC',
      nodes: [{ nodeType: 'Pub', name: producerGroup, status: 'SUCCESS', timestamp }]
    }),
    '/api/audit/events': ok<AuditEventPage>({
      events: [{
        eventId: '00000000-0000-0000-0000-000000000001', requestId: 'fixture-request', actor: 'operator',
        actorKind: 'admin', action: 'topic_create', resourceType: 'topic', resourceName: topic,
        outcome: 'succeeded', detail: { channel: 'ui' }, createdAtMs: timestamp
      }],
      nextCursor: null
    })
  } satisfies Record<string, Envelope>;
}

export async function interceptDashboardApi(page: Page, mode: DashboardConfigView['webmcpMode'] = 'read') {
  const fixtures: Record<string, Envelope> = responses(mode);
  const requests: { path: string; agentTool: string | undefined }[] = [];
  const unexpected: string[] = [];
  let expired = false;

  await page.route('**/api/**', async (route) => {
    const request = route.request();
    const { pathname: path, searchParams } = new URL(request.url());
    if (!path.startsWith('/api/')) return route.fallback();
    requests.push({ path, agentTool: request.headers()['x-dashboard-agent-tool'] });

    let status = 200;
    let json = request.method() === 'GET' ? fixtures[path] : undefined;
    if (request.method() === 'GET') {
      if (path === '/api/dashboard/brokers/history' || path === '/api/dashboard/topics/history') {
        const brokerHistory = path.includes('/brokers/');
        json = ok(history(brokerHistory ? 'brokerCount' : 'topicCount', brokerHistory ? 1 : 2, searchParams.get('date') ?? date));
      } else if (path === '/api/auth/session' && expired) {
        json = ok<SessionView>({ loginRequired: true, authenticated: false, authReason: 'expired' });
      } else if (path === '/api/topics' && expired) {
        status = 401;
        json = error('AUTH_ERROR', 'Session expired.');
      } else if (path === '/api/topics/missing-topic') {
        status = 404;
        json = error('NOT_FOUND', 'Topic not found.');
      }
    }
    if (!json) {
      unexpected.push(`${request.method()} ${request.url()}`);
      status = 500;
      json = error('UNEXPECTED_REQUEST', 'No test fixture for this request.');
    }
    await route.fulfill({ status, json });
  });

  return {
    expireSession() { expired = true; },
    takeRequests() { return requests.splice(0); },
    unexpected
  };
}

export type DashboardApiMock = Awaited<ReturnType<typeof interceptDashboardApi>>;
