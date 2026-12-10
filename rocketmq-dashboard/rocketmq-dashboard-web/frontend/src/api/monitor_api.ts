import { apiClient } from './client';
import type {
  ConsumerMonitorMutationResult,
  ConsumerMonitorUpsertRequest,
  ConsumerMonitorView
} from '../types/monitor';

export function createMonitorApi(client = apiClient) {
  return {
    listConsumerMonitors: (environmentId: string) =>
      client.get<ConsumerMonitorView[]>(`/api/monitors/consumers?environmentId=${encodeURIComponent(environmentId)}`),
    saveConsumerMonitor: (payload: ConsumerMonitorUpsertRequest) =>
      client.post<ConsumerMonitorMutationResult>('/api/monitors/consumers', payload),
    deleteConsumerMonitor: (environmentId: string, consumerGroup: string, expectedRevision: number) =>
      client.delete<ConsumerMonitorMutationResult>(
        `/api/monitors/consumers/${encodeURIComponent(consumerGroup)}?environmentId=${encodeURIComponent(environmentId)}&expectedRevision=${expectedRevision}`
      )
  };
}

export const monitorApi = createMonitorApi();
