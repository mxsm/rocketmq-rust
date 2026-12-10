import { apiClient } from './client';
import type { StorageStatusView } from '../types/ops';

export function createOpsApi(client = apiClient) {
  return {
    getStorageStatus: () => client.get<StorageStatusView>('/api/ops/storage/status')
  };
}

export const opsApi = createOpsApi();
