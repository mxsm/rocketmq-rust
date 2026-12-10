import { getFormatLocale, t, useFeedback } from '../i18n';
import { Filter } from 'lucide-react';
import { useCallback, useEffect, useRef, useState } from 'react';
import { auditApi } from '../api/audit_api';
import { ApiClientError, userErrorMessage } from '../api/client';
import EmptyState from '../components/EmptyState';
import ErrorState from '../components/ErrorState';
import LoadingState from '../components/LoadingState';
import PageHeader from '../components/PageHeader';
import RefreshButton from '../components/RefreshButton';
import StatusBadge from '../components/StatusBadge';
import { Badge } from '../components/ui/Badge';
import { Button } from '../components/ui/Button';
import { Input } from '../components/ui/Input';
import type { AuditEventPage, AuditOutcome } from '../types/audit';

const pageSize = 50;

export default function AuditPage() {
  const [actor, setActor] = useState('');
  const [action, setAction] = useState('');
  const [outcome, setOutcome] = useState<AuditOutcome | ''>('');
  const [environmentId, setEnvironmentId] = useState('');
  const [start, setStart] = useState('');
  const [end, setEnd] = useState('');
  const [page, setPage] = useState<AuditEventPage>({ events: [] });
  const [cursorHistory, setCursorHistory] = useState<string[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useFeedback<string | null>(null);
  const requestRef = useRef(0);
  const mountedRef = useRef(false);

  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
      requestRef.current += 1;
    };
  }, []);

  const load = useCallback(async (cursor?: string, resetHistory = false) => {
    const requestId = ++requestRef.current;
    setLoading(true);
    setError(null);
    try {
      const next = await auditApi.listEvents({
        actor: actor.trim() || undefined,
        action: action.trim() || undefined,
        outcome: outcome || undefined,
        environmentId: environmentId.trim() || undefined,
        startMs: localDateTimeToMillis(start),
        endMs: localDateTimeToMillis(end),
        cursor,
        limit: pageSize
      });
      if (!mountedRef.current || requestId !== requestRef.current) return;
      setPage(next);
      if (resetHistory) setCursorHistory([]);
    } catch (cause) {
      if (mountedRef.current && requestId === requestRef.current) {
        setError(() => errorMessage(cause, t('Unable to load audit events.')));
      }
    } finally {
      if (mountedRef.current && requestId === requestRef.current) setLoading(false);
    }
  }, [action, actor, end, environmentId, outcome, start]);

  useEffect(() => { void load(undefined, true); }, [load]);

  return (
    <>
      <PageHeader title={t('Audit')} description={t('Append-only operational history. Read access is not audited.')} actions={<RefreshButton onRefresh={() => void load(undefined, true)} />} />
      <section className="table-shell audit-admin-shell" data-surface="panel">
        <div className="audit-filter-row">
          <Input value={actor} placeholder={t('Actor')} aria-label={t('Actor')} onChange={(event) => setActor(event.target.value)} />
          <Input value={action} placeholder={t('Action code')} aria-label={t('Action code')} onChange={(event) => setAction(event.target.value)} />
          <Input value={environmentId} placeholder={t('Environment ID')} aria-label={t('Environment ID')} onChange={(event) => setEnvironmentId(event.target.value)} />
          <Input type="datetime-local" value={start} aria-label={t('Start time')} onChange={(event) => setStart(event.target.value)} />
          <Input type="datetime-local" value={end} aria-label={t('End time')} onChange={(event) => setEnd(event.target.value)} />
          <select value={outcome} aria-label={t('Outcome')} onChange={(event) => setOutcome(event.target.value as AuditOutcome | '')}>
            <option value="">{t('All outcomes')}</option><option value="succeeded">{t('Succeeded')}</option><option value="rejected">{t('Rejected')}</option><option value="failed">{t('Failed')}</option>
          </select>
          <Button type="button" variant="secondary" onClick={() => void load(undefined, true)}><Filter size={15} aria-hidden="true" /> {t('Filter')}</Button>
        </div>
        {loading ? <LoadingState label={t('Loading audit events')} /> : null}
        {!loading && error ? <ErrorState message={error} onRetry={() => void load(undefined, true)} retryLabel={t('Retry audit')} /> : null}
        {!loading && !error ? (
          <>
            <div className="table-scroll"><table>
              <thead><tr><th>{t('Time')}</th><th>{t('Actor')}</th><th>{t('Action')}</th><th>{t('Resource')}</th><th>{t('Outcome')}</th><th>{t('Detail')}</th></tr></thead>
              <tbody>{page.events.map((event) => (
                <tr key={event.eventId}>
                  <td>{formatTime(event.createdAtMs)}</td><td>{event.actor}</td><td><code>{event.action}</code></td>
                  <td>{event.resourceName ?? event.resourceType}</td><td><StatusBadge status={event.outcome} tone={event.outcome === 'succeeded' ? 'success' : event.outcome === 'failed' ? 'danger' : 'warning'} /></td>
                  <td><AuditSource detail={event.detail} /><code className="audit-detail">{safeJson(event.detail)}</code></td>
                </tr>
              ))}</tbody>
            </table></div>
            {page.events.length === 0 ? <EmptyState title={t('No audit events match these filters')} /> : null}
            <div className="table-footer"><span>{page.events.length} {t('events')}</span><div className="pagination">
              <Button type="button" variant="secondary" disabled={cursorHistory.length === 0} onClick={() => {
                const previous = cursorHistory.slice(0, -1); setCursorHistory(previous); void load(previous[previous.length - 1]);
              }}>{t('Previous')}</Button>
              <Button type="button" variant="secondary" disabled={!page.nextCursor} onClick={() => {
                if (!page.nextCursor) return; setCursorHistory((history) => [...history, page.nextCursor!]); void load(page.nextCursor);
              }}>{t('Next')}</Button>
            </div></div>
          </>
        ) : null}
      </section>
    </>
  );
}

function AuditSource({ detail }: { detail: unknown }) {
  if (!detail || typeof detail !== 'object' || !('channel' in detail) || detail.channel !== 'webmcp') return null;
  const tool = 'tool' in detail && typeof detail.tool === 'string' ? detail.tool : undefined;
  return (
    <div className="audit-source">
      <Badge tone="info">{t('WebMCP')}</Badge>
      {tool && <code>{tool}</code>}
    </div>
  );
}

function safeJson(value: unknown) {
  if (value === null || value === undefined) return '—';
  try { return JSON.stringify(value); } catch { return '—'; }
}

function formatTime(value: number) {
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? t('Unknown') : date.toLocaleString(getFormatLocale());
}

function localDateTimeToMillis(value: string) {
  if (!value) return undefined;
  const milliseconds = new Date(value).getTime();
  return Number.isFinite(milliseconds) ? milliseconds : undefined;
}

function errorMessage(error: unknown, fallback: string) {
  if (error instanceof ApiClientError && error.code === 'STORAGE_UNAVAILABLE') return t('{message} Retry when storage is available.', { message: error.displayMessage });
  return userErrorMessage(error, fallback);
}
