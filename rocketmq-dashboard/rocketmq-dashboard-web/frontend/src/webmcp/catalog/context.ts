import { defineTool } from '../define-tool';
import { object } from '../schema';

export const dashboardContext = defineTool({
  name: 'get_dashboard_context',
  title: 'Dashboard context',
  description: 'Returns the signed-in user, active RocketMQ environment, selected dashboard page and available tool groups. Use it to orient a dashboard investigation.',
  annotations: { readOnlyHint: true },
  input: object({}),
  run(_input, { user, environment, webmcpMode, page, toolGroups }) {
    return { data: { user, environment, webmcpMode, page, toolGroups } };
  }
});
