import { apiClient } from './client';
import type { TopologySnapshot } from '../types/topology';

export function createTopologyApi(client = apiClient) {
  return {
    /** Every layer of the map from one backend query. Older backends answer `API_ROUTE_NOT_FOUND`. */
    snapshot: () => client.get<TopologySnapshot>('/api/topology?mode=nameServer&skipSystem=true')
  };
}

export const topologyApi = createTopologyApi();
