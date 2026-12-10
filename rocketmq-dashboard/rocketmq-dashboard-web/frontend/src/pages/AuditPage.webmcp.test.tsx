import { screen, within } from '@testing-library/react';
import { expect, it, vi } from 'vitest';
import { auditApi } from '../api/audit_api';
import { renderAtRoute } from '../test/render';
import type { AuditEvent } from '../types/audit';
import AuditPage from './AuditPage';

vi.mock('../api/audit_api', () => ({ auditApi: { listEvents: vi.fn() } }));

it('shows WebMCP attribution only on agent audit rows and preserves the existing filters', async () => {
  const event: AuditEvent = {
    eventId: 'event-1', requestId: 'request-1', actor: 'operator', actorKind: 'admin',
    action: 'config.tls.set', resourceType: 'environment', outcome: 'succeeded', createdAtMs: Date.now()
  };
  vi.mocked(auditApi.listEvents).mockResolvedValue({
    events: [
      { ...event, resourceName: 'agent-row', detail: { channel: 'webmcp', tool: 'set_tls' } },
      { ...event, eventId: 'event-2', resourceName: 'ui-row', detail: { channel: 'ui', tool: 'ignore_this' } },
      { ...event, eventId: 'event-3', resourceName: 'legacy-row', detail: { operation: 'config.tls.set' } }
    ]
  });
  renderAtRoute(<AuditPage />, '/audit');
  const agent = await screen.findByRole('row', { name: /agent-row/ });
  expect(within(agent).getByText('WebMCP', { exact: true })).toBeVisible();
  expect(within(agent).getByText('set_tls', { exact: true })).toBeVisible();
  for (const marker of [/ui-row/, /legacy-row/]) {
    const row = screen.getByRole('row', { name: marker });
    expect(within(row).queryByText('WebMCP', { exact: true })).not.toBeInTheDocument();
    expect(within(row).queryByText('ignore_this', { exact: true })).not.toBeInTheDocument();
  }
  expect(screen.getByRole('button', { name: 'Filter' })).toBeVisible();
  expect(screen.queryByLabelText(/channel|source/i)).not.toBeInTheDocument();
});
