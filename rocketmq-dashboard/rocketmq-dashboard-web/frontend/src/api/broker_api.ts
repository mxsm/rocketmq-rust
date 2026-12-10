import { apiClient } from './client';
import type { BrokerConfigUpdateRequest, BrokerConfigView, BrokerListView, BrokerRuntimeStats } from '../types/broker';
import type { MutationResult } from '../types/topic';

export function createBrokerApi(client = apiClient) {
  return {
    list: () => client.get<BrokerListView>('/api/brokers'),
    runtime: (brokerName: string) =>
      client.get<BrokerRuntimeStats>(`/api/brokers/${encodeURIComponent(brokerName)}/runtime`),
    config: (brokerName: string) =>
      client.get<BrokerConfigView>(`/api/brokers/${encodeURIComponent(brokerName)}/config`),
    updateConfig: (brokerName: string, request: BrokerConfigUpdateRequest) =>
      client.put<MutationResult>(`/api/brokers/${encodeURIComponent(brokerName)}/config`, request)
  };
}

export const brokerApi = createBrokerApi();
