import { apiClient } from './client';
import type { LoginRequest, SessionView } from '../types/auth';

export function createAuthApi(client = apiClient) {
  return {
    session: () => client.get<SessionView>('/api/auth/session'),
    login: (request: LoginRequest) => client.post<SessionView>('/api/auth/login', request),
    logout: () => client.post<SessionView>('/api/auth/logout')
  };
}

export const authApi = createAuthApi();
