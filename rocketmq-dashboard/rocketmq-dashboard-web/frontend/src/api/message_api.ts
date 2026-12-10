import { apiClient } from './client';
import type {
  MessageListView, MessageQueryParams, MessageResendRequest, MessageResendResult, MessageTraceView
} from '../types/message';

function toQueryString(params: Record<string, string | number | undefined | null>) {
  const search = new URLSearchParams();
  Object.entries(params).forEach(([key, value]) => {
    if (value !== undefined && value !== null && String(value).trim() !== '') {
      search.set(key, String(value));
    }
  });
  const query = search.toString();
  return query ? `?${query}` : '';
}

export function createMessageApi(client = apiClient) {
  return {
    list: (params: MessageQueryParams = {}) => client.get<MessageListView>(`/api/messages${toQueryString({ ...params })}`),
    byKey: (topic: string, key: string, window?: { begin: number; end: number }) =>
      client.get<MessageListView>(
        `/api/messages/by-key?topic=${encodeURIComponent(topic)}&key=${encodeURIComponent(key)}${window ? `&begin=${window.begin}&end=${window.end}` : ''}`
      ),
    byId: (topic: string, messageId: string, bodyPreviewBytes?: number) =>
      client.get<MessageListView>(`/api/messages${toQueryString({ topic, messageId, bodyPreviewBytes })}`),
    trace: (messageId: string, topic: string, traceTopic = 'RMQ_SYS_TRACE_TOPIC') =>
      client.get<MessageTraceView>(
        `/api/messages/${encodeURIComponent(messageId)}/trace${toQueryString({ topic, traceTopic })}`
      ),
    resend: (messageId: string, request: MessageResendRequest) =>
      client.post<MessageResendResult>(`/api/messages/${encodeURIComponent(messageId)}/resend`, request)
  };
}

export const messageApi = createMessageApi();
