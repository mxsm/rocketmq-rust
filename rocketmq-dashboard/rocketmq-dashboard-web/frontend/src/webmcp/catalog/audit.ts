import { defineTool } from '../define-tool';
import { integer, object, string } from '../schema';
import { invalidTimeWindow, safeMetadata, timeWindow, timeWindowInput } from './messages';

const auditCursor = '^[0-9]{1,19},[0-9a-fA-F]{8}-(?:[0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}$';

const listAuditEvents = defineTool({
  name: 'list_audit_events',
  title: 'List audit events',
  group: 'audit',
  description: 'Lists audit events for a time window, with optional action and outcome filters.',
  annotations: { readOnlyHint: true },
  input: object({
    action: string({ maxLength: 128, pattern: '^[A-Za-z0-9_.-]+$', description: 'Exact audit action.' }),
    outcome: string({ maxLength: 9, enum: ['succeeded', 'rejected', 'failed'], description: 'Audit event outcome.' }),
    ...timeWindowInput,
    cursor: string({ maxLength: 56, pattern: auditCursor, description: 'Cursor from the preceding audit page.' }),
    limit: integer({ min: 1, max: 25, description: 'Maximum number of audit events to return.' })
  }),
  async run({ action, outcome, cursor, limit = 25, ...time }, { apis }) {
    const window = timeWindow(time);
    if (!window) return invalidTimeWindow;
    const { events, nextCursor } = await apis.audit.listEvents({
      action, outcome, startMs: window.begin, endMs: window.end, cursor, limit
    });
    const next = nextCursor && new RegExp(auditCursor, 'u').test(nextCursor) ? nextCursor : null;
    return {
      data: { events: events.slice(0, limit).map(({ createdAtMs, actor, action, resourceType, resourceName, outcome, detail }) => {
        const source = detail && typeof detail === 'object' ? detail as Record<string, unknown> : {};
        return {
          createdAtMs, actor: safeMetadata(actor), action: safeMetadata(action), resourceType: safeMetadata(resourceType),
          resourceName: safeMetadata(resourceName), outcome,
          channel: safeMetadata(typeof source.channel === 'string' ? source.channel : null),
          tool: safeMetadata(typeof source.tool === 'string' ? source.tool : null)
        };
      }) },
      hasMore: next !== null || events.length > limit,
      nextCursor: next
    };
  }
});

export const auditTools = [listAuditEvents];
