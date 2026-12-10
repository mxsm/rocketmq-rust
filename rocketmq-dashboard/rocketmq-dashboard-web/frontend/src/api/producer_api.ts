import { apiClient } from './client';
import type { ProducerConnectionView, ProducerInfo } from '../types/producer';

export function createProducerApi(client = apiClient) {
  return {
    list: () => client.get<ProducerInfo[]>('/api/producers'),
    connections: (topic: string, producerGroup: string) =>
      client.get<ProducerConnectionView>(
        `/api/producers/connections?topic=${encodeURIComponent(topic)}&producerGroup=${encodeURIComponent(producerGroup)}`
      )
  };
}

export const producerApi = createProducerApi();
