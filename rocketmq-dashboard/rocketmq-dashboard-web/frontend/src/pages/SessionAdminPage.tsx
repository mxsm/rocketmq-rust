import { getFormatLocale, t, useFeedback } from '../i18n';
import { LogOut, ShieldCheck } from 'lucide-react';
import { useCallback, useEffect, useRef, useState } from 'react';
import { auditApi } from '../api/audit_api';
import { ApiClientError, userErrorMessage } from '../api/client';
import ConfirmDialog from '../components/ConfirmDialog';
import EmptyState from '../components/EmptyState';
import ErrorState from '../components/ErrorState';
import LoadingState from '../components/LoadingState';
import PageHeader from '../components/PageHeader';
import RefreshButton from '../components/RefreshButton';
import StatusBadge from '../components/StatusBadge';
import { Button } from '../components/ui/Button';
import { Input } from '../components/ui/Input';
import type { SessionListPage } from '../types/audit';

const pageSize = 50;

interface RevokeErrorState {
  message: string;
  retryable: boolean;
}

export default function SessionAdminPage() {
  const [username, setUsername] = useState('');
  const [appliedUsername, setAppliedUsername] = useState('');
  const [page, setPage] = useState<SessionListPage>({ items: [] });
  const [cursorHistory, setCursorHistory] = useState<string[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useFeedback<string | null>(null);
  const [revoking, setRevoking] = useState(false);
  const [revokeError, setRevokeError] = useFeedback<RevokeErrorState | null>(null);
  const requestRef = useRef(0);
  const revokeRef = useRef(0);
  const mountedRef = useRef(false);

  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
      requestRef.current += 1;
      revokeRef.current += 1;
    };
  }, []);

  const load = useCallback(async (exactUsername: string, cursor?: string, resetHistory = false) => {
    const requestId = ++requestRef.current;
    setLoading(true);
    setError(null);
    try {
      const next = await auditApi.listSessions({ username: exactUsername || undefined, cursor, limit: pageSize });
      if (!mountedRef.current || requestId !== requestRef.current) return;
      setPage(next);
      if (resetHistory) setCursorHistory([]);
    } catch (cause) {
      if (mountedRef.current && requestId === requestRef.current) {
        setError(() => errorMessage(cause, t('Unable to load active sessions.')));
      }
    } finally {
      if (mountedRef.current && requestId === requestRef.current) setLoading(false);
    }
  }, []);

  useEffect(() => { void load(appliedUsername, undefined, true); }, [appliedUsername, load]);

  const revokeAll = async () => {
    const exactUsername = username.trim();
    if (!exactUsername) return;
    const requestId = ++revokeRef.current;
    const ownerFilter = appliedUsername;
    setRevoking(true);
    setRevokeError(null);
    try {
      await auditApi.revokeAllSessions(exactUsername);
      if (!mountedRef.current || requestId !== revokeRef.current || username.trim() !== exactUsername) return;
      await load(ownerFilter, undefined, true);
    } catch (cause) {
      if (mountedRef.current && requestId === revokeRef.current && username.trim() === exactUsername) {
        setRevokeError(() => ({
          message: errorMessage(cause, t('Unable to revoke sessions.')),
          retryable: true
        }));
      }
    } finally {
      if (mountedRef.current && requestId === revokeRef.current && username.trim() === exactUsername) setRevoking(false);
    }
  };

  const next = () => {
    if (!page.nextCursor) return;
    setCursorHistory((history) => [...history, page.nextCursor!]);
    void load(appliedUsername, page.nextCursor);
  };
  const previous = () => {
    if (cursorHistory.length === 0) return;
    const previousHistory = cursorHistory.slice(0, -1);
    const cursor = previousHistory[previousHistory.length - 1];
    setCursorHistory(previousHistory);
    void load(appliedUsername, cursor);
  };

  return (
    <>
      <PageHeader
        title={t('Sessions')}
        description={t('Review active and revoked dashboard sign-ins. Session credentials are never shown.')}
        actions={<RefreshButton onRefresh={() => void load(appliedUsername, undefined, true)} />}
      />
      <section className="table-shell audit-admin-shell" data-surface="panel">
        <div className="audit-filter-row">
          <Input value={username} placeholder={t('Exact username')} aria-label={t('Exact username')} onChange={(event) => setUsername(event.target.value)} />
          <Button
            type="button"
            variant="secondary"
            onClick={() => {
              const nextUsername = username.trim();
              if (nextUsername === appliedUsername) {
                void load(nextUsername, undefined, true);
              } else {
                setAppliedUsername(nextUsername);
              }
            }}
          >{t('Filter')}</Button>
          <ConfirmDialog
            title={t('Revoke all sessions?')}
            description={username.trim()
              ? t('Revoke every active session for {value}. The current session is included when it belongs to this user.', { value: username.trim() })
              : t('Enter the exact username before revoking sessions.')}
            confirmLabel={revoking ? t('Revoking') : t('Revoke all')}
            onConfirm={() => { void revokeAll(); }}
          >
            <Button type="button" variant="destructive" disabled={!username.trim() || revoking}>
              <LogOut size={15} aria-hidden="true" /> {t('Revoke all')}</Button>
          </ConfirmDialog>
        </div>
        {revokeError ? (
          <ErrorState
            message={revokeError.message}
            onRetry={revokeError.retryable ? () => void revokeAll() : undefined}
            retryLabel={t('Retry revoke')}
          />
        ) : null}
        {loading ? <LoadingState label={t('Loading dashboard sessions')} /> : null}
        {!loading && error ? <ErrorState message={error} onRetry={() => void load(appliedUsername, undefined, true)} retryLabel={t('Retry sessions')} /> : null}
        {!loading && !error ? (
          <>
            <div className="table-scroll">
              <table>
                <thead><tr><th>{t('User')}</th><th>{t('Created')}</th><th>{t('Expires')}</th><th>{t('Last seen')}</th><th>{t('Status')}</th></tr></thead>
                <tbody>
                  {page.items.map((session) => (
                    <tr key={session.sessionId}>
                      <td><div className="audit-actor"><ShieldCheck size={14} aria-hidden="true" /> {session.username}{session.current ? ` ${t('(current)')}` : ''}</div></td>
                      <td>{formatTime(session.createdAtMs)}</td>
                      <td>{formatTime(session.expiresAtMs)}</td>
                      <td>{formatTime(session.lastSeenAtMs)}</td>
                      <td><StatusBadge status={sessionStatus(session)} tone={sessionTone(session)} /></td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            {page.items.length === 0 ? <EmptyState title={t('No sessions match this filter')} /> : null}
            <div className="table-footer">
              <span>{page.items.length} {t('sessions')}</span>
              <div className="pagination">
                <Button type="button" variant="secondary" disabled={cursorHistory.length === 0} onClick={previous}>{t('Previous')}</Button>
                <Button type="button" variant="secondary" disabled={!page.nextCursor} onClick={next}>{t('Next')}</Button>
              </div>
            </div>
          </>
        ) : null}
      </section>
    </>
  );
}

function formatTime(value: number) {
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? t('Unknown') : date.toLocaleString(getFormatLocale());
}

function sessionTone(session: SessionListPage['items'][number]) {
  if (session.revokedAtMs) return 'danger' as const;
  return Date.now() >= session.expiresAtMs ? 'neutral' as const : 'success' as const;
}

function sessionStatus(session: SessionListPage['items'][number]) {
  if (session.revokedAtMs) return t('Revoked {value}', { value: formatTime(session.revokedAtMs) });
  if (Date.now() >= session.expiresAtMs) return t('Expired');
  return t('Active');
}

function errorMessage(error: unknown, fallback: string) {
  if (error instanceof ApiClientError && error.code === 'STORAGE_UNAVAILABLE') return t('{message} Retry when storage is available.', { message: error.displayMessage });
  return userErrorMessage(error, fallback);
}
