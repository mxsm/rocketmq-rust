import { apiClient } from './client';
import type { AuditEventPage, AuditEventQuery, SessionListPage } from '../types/audit';

function queryString(query: object) {
  const parameters = new URLSearchParams();
  for (const [key, value] of Object.entries(query)) {
    if ((typeof value === 'string' || typeof value === 'number') && value !== '') parameters.set(key, String(value));
  }
  const encoded = parameters.toString();
  return encoded ? `?${encoded}` : '';
}

export function createAuditApi(client = apiClient) {
  return {
    listSessions: (query: { username?: string; cursor?: string; limit?: number } = {}) =>
      client.get<SessionListPage>(`/api/auth/sessions${queryString(query)}`),
    revokeAllSessions: (username: string) =>
      client.post<{ revoked: number }>('/api/auth/sessions/revoke-all', { username }),
    listEvents: (query: AuditEventQuery = {}) =>
      client.get<AuditEventPage>(`/api/audit/events${queryString(query)}`)
  };
}

export const auditApi = createAuditApi();
