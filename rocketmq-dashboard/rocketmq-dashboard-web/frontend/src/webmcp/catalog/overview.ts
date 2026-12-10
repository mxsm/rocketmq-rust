import { sortTopTopics } from '../../pages/dashboard/dashboard-model';
import { defineTool } from '../define-tool';
import { object, string } from '../schema';

const getClusterOverview = defineTool({
  name: 'get_cluster_overview',
  title: 'Cluster overview',
  group: 'cluster',
  description: 'Summarizes cluster health, resource counts, backlog and the ten busiest topics by total messages.',
  annotations: { readOnlyHint: true },
  input: object({}),
  async run(_input, { apis }) {
    const [overview, current] = await Promise.all([apis.dashboard.overview(), apis.dashboard.topicCurrent()]);
    const { brokerCount, topicCount, consumerGroupCount, producerCount, messageBacklog, systemStatus } = overview;
    const topTopics = sortTopTopics(current.topTopics).map(({ topic, inTps, outTps }) => ({ topic, inTps, outTps }));
    return {
      data: { brokerCount, topicCount, consumerGroupCount, producerCount, messageBacklog, systemStatus, topTopics },
      hasMore: current.topTopics.length > topTopics.length
    };
  }
});

const getTopology = defineTool({
  name: 'get_topology',
  title: 'Cluster topology',
  group: 'cluster',
  description: 'Shows broker groups, replication counts, NameServers, Controllers and failed topology sources in the active environment.',
  annotations: { readOnlyHint: true },
  input: object({}),
  async run(_input, { apis }) {
    const snapshot = await apis.topology.snapshot();
    const { producerGroups, consumerGroups, messageBacklog } = snapshot.totals;
    return {
      data: {
        clusters: snapshot.clusters.map(({ clusterName, produceTps, consumeTps, brokers }) => ({
          clusterName, produceTps, consumeTps,
          brokers: brokers.map(({ brokerName, masterAddress, slaveAddresses, inSyncSlaveCount }) => ({
            brokerName, masterAddress, slaveCount: slaveAddresses.length, inSyncSlaveCount
          }))
        })),
        nameServers: snapshot.nameServers.map(({ address, current, status }) => ({ address, current, status })),
        controllers: snapshot.controllers.map(({ address, status, leader }) => ({ address, status, leader })),
        totals: { producerGroups, consumerGroups, messageBacklog },
        sources: snapshot.sources.filter(({ status }) => status !== 'ok')
          .map(({ source, status, durationMs, code }) => ({ source, status, durationMs, code }))
      }
    };
  }
});

function today() {
  const now = new Date();
  return [now.getFullYear(), now.getMonth() + 1, now.getDate()]
    .map((part, index) => String(part).padStart(index === 0 ? 4 : 2, '0')).join('-');
}

const getMetricHistory = defineTool({
  name: 'get_metric_history',
  title: 'Metric history',
  group: 'cluster',
  description: 'Samples a full day of collected broker or topic metrics for trend inspection.',
  annotations: { readOnlyHint: true },
  input: object({
    kind: string({ maxLength: 6, enum: ['broker', 'topic'], description: 'Metric family.' }),
    date: string({ maxLength: 10, pattern: '^\\d{4}-\\d{2}-\\d{2}$', description: 'Calendar date in YYYY-MM-DD format. Defaults to today.' }),
    topic: string({ maxLength: 127, pattern: '^[A-Za-z0-9_%|.-]+$', description: 'Exact topic name for topic history.' })
  }, ['kind']),
  argsSummary: ({ topic }): Record<string, string> => topic ? { topic } : {},
  async run({ kind, date = today(), topic }, { apis }) {
    const parsed = new Date(date + 'T00:00:00Z');
    if (date.startsWith('0000') || !Number.isFinite(parsed.getTime()) || parsed.toISOString().slice(0, 10) !== date) {
      return { error: { code: 'INVALID_ARGUMENT', message: 'Date must be a valid calendar date.', retryable: false } };
    }
    if (kind === 'topic' && !topic) {
      return { error: { code: 'INVALID_ARGUMENT', message: 'Topic history requires a topic name.', retryable: false } };
    }
    const history = kind === 'broker'
      ? await apis.dashboard.brokerHistory({ date })
      : await apis.dashboard.topicHistory({ date, topicName: topic });
    const count = Math.min(history.points.length, 25);
    const points = Array.from({ length: count }, (_, index) => {
      const sourceIndex = count === 1 ? 0 : Math.round(index * (history.points.length - 1) / (count - 1));
      const { timestamp, value } = history.points[sourceIndex];
      return [timestamp, value];
    });
    return {
      data: {
        metric: history.metric, date: history.date, collected: history.collected, points,
        health: history.health && { connectivity: history.health.connectivity }
      },
      hasMore: history.points.length > count
    };
  }
});

export const overviewTools = [getClusterOverview, getTopology, getMetricHistory];
