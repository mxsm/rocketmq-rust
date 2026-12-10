import { createAclApi } from '../api/acl_api';
import { createAuditApi } from '../api/audit_api';
import { createBrokerApi } from '../api/broker_api';
import { createApiClient } from '../api/client';
import { createConfigApi } from '../api/config_api';
import { createConsumerApi } from '../api/consumer_api';
import { createDashboardApi } from '../api/dashboard_api';
import { createDlqApi } from '../api/dlq_api';
import { createMessageApi } from '../api/message_api';
import { createMonitorApi } from '../api/monitor_api';
import { createOpsApi } from '../api/ops_api';
import { createProducerApi } from '../api/producer_api';
import { createTopicApi } from '../api/topic_api';
import { createTopologyApi } from '../api/topology_api';

export function agentApis(toolName: string, signal?: AbortSignal) {
  // The header attributes the call to the tool. Backend session authorization still applies.
  const client = createApiClient({ headers: { 'X-Dashboard-Agent-Tool': toolName }, signal });
  return {
    acl: createAclApi(client),
    audit: createAuditApi(client),
    broker: createBrokerApi(client),
    config: createConfigApi(client),
    consumer: createConsumerApi(client),
    dashboard: createDashboardApi(client),
    dlq: createDlqApi(client),
    message: createMessageApi(client),
    monitor: createMonitorApi(client),
    ops: createOpsApi(client),
    producer: createProducerApi(client),
    topic: createTopicApi(client),
    topology: createTopologyApi(client)
  };
}
