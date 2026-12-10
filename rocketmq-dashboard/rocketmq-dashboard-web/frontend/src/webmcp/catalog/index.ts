import type { ToolDefinition } from '../define-tool';
import { auditTools } from './audit';
import { brokerTools } from './brokers';
import { consumerTools } from './consumers';
import { dashboardContext } from './context';
import { messageTools } from './messages';
import { navigationTools } from './navigation';
import { overviewTools } from './overview';
import { producerTools } from './producers';
import { topicTools } from './topics';

export const readTools: ToolDefinition[] = [
  dashboardContext, ...overviewTools, ...brokerTools, ...topicTools, ...producerTools,
  ...consumerTools, ...messageTools, ...auditTools, ...navigationTools
];
