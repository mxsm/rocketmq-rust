import type { ConsumerGroupListItem, ConsumerQueryMode, ConsumerQueryScope } from '../../types/consumer';
import { isSystemConsumerGroup } from '../../pages/consumers/consumer-model';
import { defineTool } from '../define-tool';
import { cursorPage } from '../output';
import { array, boolean, integer, object, string } from '../schema';
import { safeMetadata } from './messages';

const scopeInput = string({
  maxLength: 10, enum: ['nameServer', 'proxy'], description: 'Query through the NameServer or the configured Proxy.'
});
const groupInput = string({ maxLength: 128, pattern: '^(?!\\.{1,2}$)[A-Za-z0-9_%|+.-]+(?![\\s\\S])', description: 'Exact consumer group name.' });

function queryScope(mode: ConsumerQueryMode = 'nameServer', proxyAddress?: string | null): ConsumerQueryScope | undefined {
  if (mode === 'nameServer') return { mode };
  if (proxyAddress?.trim()) return { mode, proxyAddress: proxyAddress.trim() };
}

const noProxy = {
  error: { code: 'PROXY_NOT_CONFIGURED', message: 'The active environment has no configured Proxy.', retryable: false }
};

const invalidCursor = {
  error: { code: 'INVALID_ARGUMENT', message: 'Invalid consumer group cursor.', retryable: false }
};

function groupMetadata({ group, category, connectionCount, consumeTps, diffTotal, messageModel, consumeType }: {
  group: string;
} & Pick<ConsumerGroupListItem, 'category' | 'connectionCount' | 'consumeTps' | 'diffTotal' | 'messageModel' | 'consumeType'>) {
  return {
    group: safeMetadata(group), category: safeMetadata(category), connectionCount, consumeTps, diffTotal,
    messageModel: safeMetadata(messageModel), consumeType: safeMetadata(consumeType)
  };
}

const listConsumerGroups = defineTool({
  name: 'list_consumer_groups',
  title: 'List consumer groups',
  group: 'consumers',
  description: 'Lists consumer group activity and lag with search, sorting and paging.',
  annotations: { readOnlyHint: true },
  input: object({
    search: string({ maxLength: 128, pattern: '^[A-Za-z0-9_%|+. -]*$', description: 'Case-insensitive group name search.' }),
    sortBy: string({ maxLength: 4, enum: ['lag', 'tps', 'name'], description: 'Sort by lag, TPS or name. Defaults to lag.' }),
    onlyLagging: boolean({ description: 'Include only groups with positive lag.' }),
    includeSystem: boolean({ description: 'Include system consumer groups.' }),
    scope: scopeInput,
    cursor: string({ maxLength: 26, description: 'Cursor from the preceding consumer group page.' }),
    limit: integer({ min: 1, max: 25, description: 'Maximum number of groups to return.' })
  }),
  async run({ search, sortBy = 'lag', onlyLagging, includeSystem, scope, cursor, limit }, { apis, currentProxyAddr }) {
    const query = queryScope(scope, currentProxyAddr);
    if (!query) return noProxy;
    // Check the opaque offset syntax independently of the size of the filtered list.
    if (cursor !== undefined && !/^[A-Za-z0-9+/]{1,24}={0,2}$/.test(cursor)) return invalidCursor;
    const needle = search?.trim().toLowerCase() ?? '';
    const { items } = await apis.consumer.list(query);
    const matches = items.filter((item) =>
      (includeSystem || !isSystemConsumerGroup(item)) && (!onlyLagging || item.diffTotal > 0) &&
      (item.rawGroupName.toLowerCase().includes(needle) || item.displayGroupName.toLowerCase().includes(needle))
    ).sort((left, right) => {
      const byName = left.rawGroupName.localeCompare(right.rawGroupName);
      if (sortBy === 'lag') return right.diffTotal - left.diffTotal || byName;
      if (sortBy === 'tps') return right.consumeTps - left.consumeTps || byName;
      return byName;
    });
    const page = cursorPage(matches, cursor, limit);
    if (!page) return invalidCursor;
    return {
      data: { items: page.items.map((item) => groupMetadata({ ...item, group: item.rawGroupName })), total: matches.length },
      hasMore: page.hasMore,
      nextCursor: page.nextCursor
    };
  }
});

const sections = ['summary', 'connections', 'progress', 'config', 'monitor'] as const;

const getConsumerGroup = defineTool({
  name: 'get_consumer_group',
  title: 'Get consumer group',
  group: 'consumers',
  description: 'Returns selected consumer group sections, including topic lag and its most backlogged queues.',
  annotations: { readOnlyHint: true },
  input: object({
    group: groupInput,
    sections: array(string({ maxLength: 11, enum: sections }), {
      maxItems: 5, description: 'Sections to return. Defaults to summary and progress.'
    }),
    topic: string({ maxLength: 127, pattern: '^[A-Za-z0-9_%|+.-]+$', description: 'Limit progress to this topic.' }),
    scope: scopeInput
  }, ['group']),
  async run({ group, sections = ['summary', 'progress'], topic, scope }, { apis, environment, currentProxyAddr }) {
    const query = queryScope(scope, currentProxyAddr);
    if (!query) return noProxy;
    const [summary, connections, progress, config, monitors] = await Promise.all([
      sections.includes('summary') ? apis.consumer.summary(group, query) : null,
      sections.includes('connections') ? apis.consumer.connections(group, query) : null,
      sections.includes('progress') ? apis.consumer.progress(group, query) : null,
      sections.includes('config') ? apis.consumer.config(group, query) : null,
      sections.includes('monitor') && environment.id ? apis.monitor.listConsumerMonitors(environment.id) : null
    ]);
    const topics = progress?.topics.filter((entry) => !topic || entry.topic === topic)
      .sort((left, right) => right.diffTotal - left.diffTotal || left.topic.localeCompare(right.topic));
    const monitor = monitors?.find(({ consumerGroup }) => consumerGroup === group);
    const effective = config?.effective;
    return {
      data: {
        ...(summary && { summary: groupMetadata(summary) }),
        ...(connections && { connections: connections.connections.map(({ clientId, clientAddr, language, version }) => ({
          clientId: safeMetadata(clientId), clientAddr: safeMetadata(clientAddr), language: safeMetadata(language), version
        })) }),
        ...(topics && { progress: {
          topicCount: topics.length,
          totalDiff: topics.reduce((sum, entry) => sum + entry.diffTotal, 0),
          topics: topics.map(({ topic, diffTotal, lastTimestamp, queues }) => ({
            topic: safeMetadata(topic), diffTotal, lastTimestamp,
            queues: [...queues].sort((left, right) => right.diffTotal - left.diffTotal ||
              left.brokerName.localeCompare(right.brokerName) || left.queueId - right.queueId).slice(0, 10)
              .map(({ brokerName, queueId, brokerOffset, consumerOffset, diffTotal, lastTimestamp }) => ({
                brokerName: safeMetadata(brokerName), queueId, brokerOffset, consumerOffset, diffTotal, lastTimestamp
              }))
          }))
        } }),
        ...(config && { config: {
          effective: effective ? {
            consumeEnable: effective.consumeEnable,
            consumeFromMinEnable: effective.consumeFromMinEnable,
            consumeBroadcastEnable: effective.consumeBroadcastEnable,
            consumeMessageOrderly: effective.consumeMessageOrderly,
            retryQueueNums: effective.retryQueueNums,
            retryMaxTimes: effective.retryMaxTimes,
            brokerId: effective.brokerId,
            whichBrokerWhenConsumeSlowly: effective.whichBrokerWhenConsumeSlowly,
            notifyConsumerIdsChangedEnable: effective.notifyConsumerIdsChangedEnable,
            groupSysFlag: effective.groupSysFlag,
            consumeTimeoutMinute: effective.consumeTimeoutMinute,
            groupRetryPolicyJson: safeMetadata(effective.groupRetryPolicyJson)
          } : null,
          inconsistentFields: config.inconsistentFields.map(safeMetadata)
        } }),
        ...(sections.includes('monitor') && { monitor: monitor
          ? { minCount: monitor.minCount, maxDiffTotal: monitor.maxDiffTotal }
          : null })
      }
    };
  }
});

const clientProperties = new Set([
  'PROP_CONSUME_TYPE', 'PROP_CONSUMEORDERLY', 'PROP_CLIENT_VERSION',
  'PROP_CONSUMER_START_TIMESTAMP', 'PROP_THREADPOOL_CORE_SIZE'
]);

const getConsumerClient = defineTool({
  name: 'get_consumer_client',
  title: 'Get consumer client',
  group: 'consumers',
  description: 'Returns a client subscription summary, cached message totals, busiest queues and selected runtime properties.',
  annotations: { readOnlyHint: true },
  input: object({
    group: groupInput,
    clientId: string({ maxLength: 256, pattern: '^(?!\\.{1,2}$)[A-Za-z0-9_%@+.#:\\[\\]-]+(?![\\s\\S])', description: 'Exact consumer client ID.' }),
    scope: scopeInput
  }, ['group', 'clientId']),
  async run({ group, clientId, scope }, { apis, currentProxyAddr }) {
    const query = queryScope(scope, currentProxyAddr);
    if (!query) return noProxy;
    const { subscriptions, processQueues, properties, truncated } = await apis.consumer.runningInfo(group, clientId, query);
    return {
      data: {
        subscriptions: subscriptions.map(({ topic, subString, expressionType }) => ({
          topic: safeMetadata(topic), subString: safeMetadata(subString), expressionType: safeMetadata(expressionType)
        })),
        processQueues: {
          queueCount: processQueues.length,
          cachedMessageCount: processQueues.reduce((sum, queue) => sum + queue.cachedMessageCount, 0),
          cachedMessageSizeInMib: processQueues.reduce((sum, queue) => sum + queue.cachedMessageSizeInMib, 0),
          topQueues: [...processQueues].sort((left, right) => right.cachedMessageCount - left.cachedMessageCount ||
            left.topic.localeCompare(right.topic) || left.brokerName.localeCompare(right.brokerName) ||
            left.queueId - right.queueId).slice(0, 10).map(({
            topic, brokerName, queueId, cachedMessageCount, cachedMessageSizeInMib, commitOffset, dropped, lastConsumeTimestamp
          }) => ({
            topic: safeMetadata(topic), brokerName: safeMetadata(brokerName), queueId,
            cachedMessageCount, cachedMessageSizeInMib, commitOffset, dropped, lastConsumeTimestamp
          }))
        },
        properties: properties.flatMap(({ key, value }) =>
          clientProperties.has(key) && safeMetadata(value) !== null ? [{ key, value }] : []
        )
      },
      hasMore: truncated
    };
  }
});

export const consumerTools = [listConsumerGroups, getConsumerGroup, getConsumerClient];
