import { getTopicCategory } from '../../pages/topics/topic-model';
import type { TopicInfo } from '../../types/topic';
import { defineTool } from '../define-tool';
import { bounded, cursorPage } from '../output';
import { array, boolean, integer, object, string } from '../schema';
import { publicValue } from './brokers';

const projection = ({ topic, messageType, perm, readQueueCount, writeQueueCount, clusters, order }: TopicInfo) =>
  ({ topic, messageType, perm, readQueueCount, writeQueueCount, clusters, order });

const listTopics = defineTool({
  name: 'list_topics',
  title: 'List topics',
  group: 'topics',
  description: 'Lists topics with queue counts and permissions. Use it to find exact topic names before calling get_topic.',
  annotations: { readOnlyHint: true },
  input: object({
    search: string({ maxLength: 127, pattern: '^[A-Za-z0-9_%| .-]*$', description: 'Case-insensitive substring of the topic name.' }),
    type: string({ maxLength: 6, enum: ['normal', 'retry', 'dlq', 'system'], description: 'Topic category.' }),
    includeSystem: boolean({ description: 'Include system topics. Defaults to false.' }),
    cursor: string({ maxLength: 26, pattern: '^[A-Za-z0-9+/]{1,24}={0,2}$', description: 'Cursor from the preceding result.' }),
    limit: integer({ min: 1, max: 25, description: 'Maximum topics per page. Defaults to 25.' })
  }),
  async run({ search = '', type, includeSystem = false, cursor, limit = 25 }, { apis, environment }) {
    const response = await apis.topic.list();
    const query = search.toLowerCase();
    const items = response.items.filter((topic) => {
      const category = getTopicCategory(topic);
      if (category === 'system' && !includeSystem && type !== 'system') return false;
      return (type === undefined || category === (type === 'normal' ? 'application' : type)) &&
        topic.topic.toLowerCase().includes(query);
    }).sort((left, right) => left.topic < right.topic ? -1 : left.topic > right.topic ? 1 : 0);

    const total = items.length;
    for (let pageSize = limit; pageSize >= 1; pageSize -= 1) {
      const page = cursorPage(items, cursor, pageSize);
      if (page === undefined) {
        return { error: { code: 'INVALID_ARGUMENT', message: 'Topic cursor is invalid for this result set.', retryable: false } };
      }
      const data = { items: page.items.map(projection), total };
      const sized = bounded(data, page, { ok: true, environment });
      // A shorter page maintains a cursor that advances by the number of complete rows returned.
      if (sized.nextCursor === page.nextCursor && JSON.stringify(sized.data) === JSON.stringify(data)) {
        return { data, hasMore: page.hasMore, nextCursor: page.nextCursor };
      }
      if (pageSize === 1) return { data: sized.data, hasMore: true, nextCursor: page.nextCursor };
    }
    return { data: { items: [], total } };
  }
});

const sectionName = string({ maxLength: 9, enum: ['info', 'route', 'stats', 'config', 'consumers'] });
const defaultSections = ['info', 'stats', 'consumers'] as const;

const getTopic = defineTool({
  name: 'get_topic',
  title: 'Topic details',
  group: 'topics',
  description: 'Reads selected topic detail sections, including route, queue offsets, configuration and consumer backlog.',
  annotations: { readOnlyHint: true },
  input: object({
    topic: string({ maxLength: 127, pattern: '^[A-Za-z0-9_%|.-]+$', description: 'Exact topic name.' }),
    sections: array(sectionName, { maxItems: 5, description: 'Sections to read. Defaults to info, stats and consumers.' })
  }, ['topic']),
  argsSummary: ({ topic }) => ({ topic }),
  async run({ topic, sections = defaultSections }, { apis }) {
    if (topic === '.' || topic === '..') {
      return { error: { code: 'INVALID_ARGUMENT', message: 'Topic name cannot be a dot segment.', retryable: false } };
    }
    let hasMore = false;
    const project = {
      async info() {
        const info = await apis.topic.get(topic);
        const { brokerName, brokers, category, systemTopic } = info;
        return { ...projection(info), brokerName, brokers, category, systemTopic };
      },
      async route() {
        const route = await apis.topic.route(topic);
        return {
          topic: route.topic,
          brokers: route.brokers.map(({ brokerName, brokerAddrs }) => ({ brokerName, brokerAddrs })),
          queues: route.queues.map(({ brokerName, readQueueNums, writeQueueNums, perm }) => ({
            brokerName, readQueueNums, writeQueueNums, perm
          }))
        };
      },
      async stats() {
        const { queueCount, totalMessageCount, totalMinOffset, totalMaxOffset, offsets } = await apis.topic.stats(topic);
        const topOffsets = [...offsets].sort((left, right) => right.maxOffset - left.maxOffset).slice(0, 10);
        hasMore = offsets.length > topOffsets.length;
        return {
          queueCount, totalMessageCount, totalMinOffset, totalMaxOffset,
          offsets: topOffsets.map(({ brokerName, queueId, minOffset, maxOffset, lastUpdateTimestamp }) => ({
            brokerName, queueId, minOffset, maxOffset, lastUpdateTimestamp
          }))
        };
      },
      async config() {
        const {
          topicName, brokerName, clusterName, brokerNameList, clusterNameList,
          readQueueNums, writeQueueNums, perm, order, messageType, attributes, inconsistentFields
        } = await apis.topic.config(topic);
        return {
          topicName, brokerName, clusterName, brokerNameList, clusterNameList,
          readQueueNums, writeQueueNums, perm, order, messageType,
          attributes: Object.fromEntries(Object.entries(attributes)
            .filter(([key]) => /^[A-Za-z0-9_.+-]{1,128}$/.test(key))
            .map(([key, value]) => [key, publicValue(key, value)])),
          inconsistentFields
        };
      },
      async consumers() {
        const { items } = await apis.topic.consumers(topic);
        return items.map(({ consumerGroup, totalDiff, consumeTps }) => ({ consumerGroup, totalDiff, consumeTps }));
      }
    };
    const projected = await Promise.all([...new Set(sections)].map(async (section) => [section, await project[section]()]));
    return { data: Object.fromEntries(projected), hasMore };
  }
});

export const topicTools = [listTopics, getTopic];
