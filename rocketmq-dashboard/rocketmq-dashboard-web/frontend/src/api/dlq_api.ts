import { apiClient } from './client';
import type { DlqBatchResendRequest, DlqExportView, DlqMessageQueryParams, DlqMessageResendResult, MessageListView } from '../types/message';

function toQueryString(params: Partial<DlqMessageQueryParams> = {}) {
  const search = new URLSearchParams();
  Object.entries(params).forEach(([key, value]) => {
    if (value !== undefined && value !== null && String(value).trim() !== '') {
      search.set(key, String(value));
    }
  });
  const query = search.toString();
  return query ? `?${query}` : '';
}

export function createDlqApi(client = apiClient) {
  return {
    list: (params: DlqMessageQueryParams) => client.get<MessageListView>(`/api/messages/dlq${toQueryString(params)}`),
    resend: (payload: DlqBatchResendRequest) => client.post<DlqMessageResendResult[]>('/api/messages/dlq/resend', payload),
    export: (params: DlqMessageQueryParams) => client.get<DlqExportView>(`/api/messages/dlq/export${toQueryString(params)}`)
  };
}

export const dlqApi = createDlqApi();
