import { apiClient } from './client';
import type {
  AddressRequest,
  BoolSettingRequest,
  ConfigMutationResult,
  DashboardConfigView,
  EndpointRequest,
  NameserverAvailabilityView,
  NameserverListRequest
} from '../types/config';

export function createConfigApi(client = apiClient) {
  return {
    getConfig: () => client.get<DashboardConfigView>('/api/config'),
    getNameserverAvailability: () =>
      client.get<NameserverAvailabilityView>('/api/config/nameservers'),
    replaceNameservers: (request: NameserverListRequest) =>
      client.put<ConfigMutationResult>('/api/config/nameservers', request),
    addNameserver: (request: AddressRequest) =>
      client.post<ConfigMutationResult>('/api/config/nameservers', request),
    switchNameserver: (request: EndpointRequest) =>
      client.put<ConfigMutationResult>('/api/config/nameservers/current', request),
    deleteNameserver: (endpointId: string, expectedRevision: number) =>
      client.delete<ConfigMutationResult>(`/api/config/nameservers/${encodeURIComponent(endpointId)}?expectedRevision=${expectedRevision}`),
    setVipChannel: (request: BoolSettingRequest) =>
      client.put<ConfigMutationResult>('/api/config/vip-channel', request),
    setTls: (request: BoolSettingRequest) => client.put<ConfigMutationResult>('/api/config/tls', request),
    addProxy: (request: AddressRequest) => client.post<ConfigMutationResult>('/api/config/proxies', request),
    switchProxy: (request: EndpointRequest) =>
      client.put<ConfigMutationResult>('/api/config/proxies/current', request),
    deleteProxy: (endpointId: string, expectedRevision: number) =>
      client.delete<ConfigMutationResult>(`/api/config/proxies/${encodeURIComponent(endpointId)}?expectedRevision=${expectedRevision}`)
  };
}

export const configApi = createConfigApi();
