import { apiClient } from './client';
import type {
  TopicConfigView,
  TopicConsumersView,
  TopicInfo,
  TopicListView,
  TopicMutationRequest,
  TopicOffsetResult,
  TopicOperationResult,
  TopicResetOffsetRequest,
  TopicRouteInfo,
  TopicSendResultView,
  TopicSkipOffsetRequest,
  TopicStatsInfo,
  TopicTestMessageRequest
} from '../types/topic';

const topicPath = (topic: string) => `/api/topics/${encodeURIComponent(topic)}`;

export function createTopicApi(client = apiClient) {
  return {
    list: () => client.get<TopicListView>('/api/topics'),
    get: (topic: string) => client.get<TopicInfo>(topicPath(topic)),
    create: (request: TopicMutationRequest) => client.post<TopicOperationResult>('/api/topics', request),
    update: (topic: string, request: TopicMutationRequest) =>
      client.put<TopicOperationResult>(topicPath(topic), request),
    delete: (topic: string) => client.delete<TopicOperationResult>(topicPath(topic)),
    route: (topic: string) => client.get<TopicRouteInfo>(`${topicPath(topic)}/route`),
    stats: (topic: string) => client.get<TopicStatsInfo>(`${topicPath(topic)}/stats`),
    config: (topic: string, brokerName?: string) => client.get<TopicConfigView>(
      `${topicPath(topic)}/config${brokerName ? `?brokerName=${encodeURIComponent(brokerName)}` : ''}`
    ),
    consumers: (topic: string) => client.get<TopicConsumersView>(`${topicPath(topic)}/consumers`),
    sendTestMessage: (topic: string, request: TopicTestMessageRequest) =>
      client.post<TopicSendResultView>(`${topicPath(topic)}/test-message`, request),
    resetOffset: (topic: string, request: TopicResetOffsetRequest) =>
      client.post<TopicOffsetResult>(`${topicPath(topic)}/consumer-offset/reset`, request),
    skipBacklog: (topic: string, request: TopicSkipOffsetRequest) =>
      client.post<TopicOffsetResult>(`${topicPath(topic)}/consumer-offset/skip`, request),
    deleteFromBroker: (topic: string, broker: string) =>
      client.delete<TopicOperationResult>(`${topicPath(topic)}/brokers/${encodeURIComponent(broker)}`)
  };
}

export const topicApi = createTopicApi();
