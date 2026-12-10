import { Activity, ChevronDown, CircleStop, Play } from 'lucide-react';
import { useEffect, useId, useState, useSyncExternalStore } from 'react';
import { Badge } from '../../components/ui/Badge';
import { Button } from '../../components/ui/Button';
import { getFormatLocale, t, useLocale, type Message } from '../../i18n';
import { useWebMcpStatus } from '../status';
import { getCalls, subscribeToCalls, type ToolActivity, type CallOutcome } from './activity-store';

const recentMs = 5 * 60 * 1000;
const outcomeLabels: Record<CallOutcome, Message> = {
  succeeded: 'Succeeded',
  failed: 'Failed',
  invalid_input: 'Invalid input',
  cancelled: 'Cancelled',
  truncated: 'Truncated'
};

export default function AgentActivityBar() {
  useLocale();
  const { stopped, stop, resume, status } = useWebMcpStatus();
  const { running, completed, announcements } = useSyncExternalStore(subscribeToCalls, getCalls);
  const latest = completed[completed.length - 1];
  const expiresAt = latest ? latest.timestamp + recentMs : 0;
  const [expiredAt, setExpiredAt] = useState(0);
  const [expanded, setExpanded] = useState(false);
  const historyId = useId();
  const headingId = useId();
  const active = status === 'read' || status === 'write';
  const visible = active && (running.length > 0 || (expiresAt > expiredAt && expiresAt > Date.now()));

  useEffect(() => {
    if (!expiresAt) return;
    const timer = window.setTimeout(() => setExpiredAt(expiresAt), Math.max(0, expiresAt - Date.now()));
    return () => window.clearTimeout(timer);
  }, [expiresAt]);

  useEffect(() => {
    if (!visible) setExpanded(false);
  }, [visible]);

  if (!active && !stopped) return null;

  const resumeOperations = () => {
    resume();
    document.getElementById('webmcp-status-badge')?.focus();
  };

  return (
    <>
      <div className="sr-only" aria-live="polite" aria-relevant="additions">
        {active && announcements.map(({ id, tool }) => <div key={id}>{t('Agent started {tool}', { tool })}</div>)}
      </div>
      {(visible || stopped) && (
        <section className="agent-activity" data-surface="chrome" aria-labelledby={headingId}>
          <div className="agent-activity-toolbar">
            <div className="agent-activity-title">
              <Activity size={16} aria-hidden="true" />
              <h2 id={headingId}>{t('Agent activity')}</h2>
              {stopped ? <Badge tone="warning">{t('Stopped')}</Badge> : latest && running.length === 0 && (
                <span className="agent-activity-latest">{t('Last call')} <code>{latest.tool}</code> <Outcome entry={latest} /></span>
              )}
            </div>
            {visible && completed.length > 0 && (
              <Button type="button" variant="ghost" size="sm" aria-expanded={expanded} aria-controls={historyId} onClick={() => setExpanded(!expanded)}>
                {t('History ({count})', { count: completed.length })} <ChevronDown size={14} aria-hidden="true" />
              </Button>
            )}
            <Button type="button" variant="secondary" size="sm" onClick={stopped ? resumeOperations : stop}>
              {stopped ? <Play size={14} aria-hidden="true" /> : <CircleStop size={14} aria-hidden="true" />}
              {stopped ? t('Resume agent operations') : t('Stop agent operations')}
            </Button>
          </div>
          {visible && running.length > 0 && (
            <ul className="agent-activity-list" aria-label={t('Running calls')}>
              {running.map(({ id, tool, argsSummary }) => (
                <li key={id}><Badge tone="info">{t('Running')}</Badge> <code>{tool}</code> <ArgumentSummary summary={argsSummary} /></li>
              ))}
            </ul>
          )}
          {visible && completed.length > 0 && (
            <ol id={historyId} className="agent-activity-list" hidden={!expanded} aria-label={t('Agent call history')}>
              {completed.slice().reverse().map((entry, index) => (
                <li key={`${entry.timestamp}-${index}`}>
                  <code>{entry.tool}</code> <ArgumentSummary summary={entry.argsSummary} /> <Outcome entry={entry} />
                  {entry.elapsedMs !== undefined && <span>{t('{elapsed} ms', { elapsed: Math.round(entry.elapsedMs).toLocaleString(getFormatLocale()) })}</span>}
                  <time dateTime={new Date(entry.timestamp).toISOString()}>{new Date(entry.timestamp).toLocaleString(getFormatLocale())}</time>
                </li>
              ))}
            </ol>
          )}
        </section>
      )}
    </>
  );
}

function ArgumentSummary({ summary }: { summary: ToolActivity['argsSummary'] }) {
  if (!summary) return null;
  return <code className="agent-activity-args">{Object.entries(summary).map(([key, value]) => `${key}=${value}`).join(', ')}</code>;
}

function Outcome({ entry }: { entry: ToolActivity<CallOutcome> }) {
  return <Badge tone={entry.outcome === 'succeeded' ? 'success' : 'neutral'}>{t(outcomeLabels[entry.outcome])}</Badge>;
}
