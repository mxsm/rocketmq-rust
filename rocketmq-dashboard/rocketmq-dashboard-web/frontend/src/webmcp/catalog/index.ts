import type { ToolDefinition } from '../define-tool';
import { brokerTools } from './brokers';
import { dashboardContext } from './context';
import { navigationTools } from './navigation';
import { overviewTools } from './overview';
import { producerTools } from './producers';
import { topicTools } from './topics';

export const readTools: ToolDefinition[] = [
  dashboardContext, ...overviewTools, ...brokerTools, ...topicTools, ...producerTools, ...navigationTools
];
