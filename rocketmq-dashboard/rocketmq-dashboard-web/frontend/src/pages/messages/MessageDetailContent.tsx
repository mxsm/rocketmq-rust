import { t, useFeedback } from '../../i18n';
import { Braces, Clock3, Copy, Database, RotateCcw } from 'lucide-react';
import { useEffect, useRef, useState } from 'react';
import { messageApi } from '../../api/message_api';
import { userErrorMessage } from '../../api/client';
import MetricCard from '../../components/MetricCard';
import { Button } from '../../components/ui/Button';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '../../components/ui/Tabs';
import type { MessageTraceView, MessageView } from '../../types/message';
import MessageBody from './MessageBody';
import { messageRowId, messageTraceId } from './dlq-selection';
import TraceTimeline from './TraceTimeline';
import {
  formatMessageSize,
  formatMessageTimestamp,
  messageKeys,
  messageTags,
  sortedMessageProperties,
  truncateIdentifier
} from './message-model';

interface MessageDetailContentProps {
  message: MessageView;
  traceTopic?: string;
  initialTab?: 'overview' | 'properties' | 'body' | 'trace';
}

export default function MessageDetailContent({
  message,
  traceTopic = 'RMQ_SYS_TRACE_TOPIC',
  initialTab = 'overview'
}: MessageDetailContentProps) {
  const [activeTab, setActiveTab] = useState(initialTab);
  const [copyNotice, setCopyNotice] = useFeedback<{ message: string; tone: 'success' | 'danger' } | null>(null);
  const [trace, setTrace] = useState<MessageTraceView | null>(null);
  const [traceLoading, setTraceLoading] = useState(false);
  const [traceError, setTraceError] = useFeedback<string | null>(null);
  const [traceLoaded, setTraceLoaded] = useState(false);
  const traceRequestRef = useRef(0);

  useEffect(() => {
    setActiveTab(initialTab);
    setCopyNotice(null);
    setTrace(null);
    setTraceError(null);
    setTraceLoaded(false);
    setTraceLoading(false);
    traceRequestRef.current += 1;
  }, [initialTab, messageRowId(message), traceTopic]);

  const loadTrace = async () => {
    if (traceLoaded || traceLoading) return;
    const requestId = ++traceRequestRef.current;
    setTraceLoaded(true);
    setTraceLoading(true);
    setTraceError(null);
    try {
      const nextTrace = await messageApi.trace(messageTraceId(message), message.topic, traceTopic);
      if (traceRequestRef.current === requestId) setTrace(nextTrace);
    } catch (requestError) {
      if (traceRequestRef.current === requestId) {
        setTraceLoaded(false);
        setTraceError(() => userErrorMessage(requestError, t('Unable to load the message trace.')));
      }
    } finally {
      if (traceRequestRef.current === requestId) setTraceLoading(false);
    }
  };

  const changeTab = (value: string) => {
    const nextTab = value as typeof activeTab;
    setActiveTab(nextTab);
    if (nextTab === 'trace') void loadTrace();
  };

  const copyMessageId = async () => {
    try {
      await navigator.clipboard.writeText(message.messageId);
      setCopyNotice(() => ({ message: t('Message ID copied.'), tone: 'success' }));
    } catch {
      setCopyNotice(() => ({ message: t('Unable to copy the message ID.'), tone: 'danger' }));
    }
  };

  return (
    <div className="entity-detail-content message-detail-content">
      {copyNotice ? (
        <div className={`notice notice-${copyNotice.tone}`} role={copyNotice.tone === 'danger' ? 'alert' : 'status'}>
          {copyNotice.message}
        </div>
      ) : null}
      <div className="message-detail-identity" data-surface="inset">
        <div>
          <span>{t('Message ID')}</span>
          <strong className="mono" title={message.messageId}>{truncateIdentifier(message.messageId, 38)}</strong>
        </div>
        <Button type="button" variant="outline" size="sm" onClick={() => void copyMessageId()}>
          <Copy size={14} aria-hidden="true" /> {t('Copy message ID')}</Button>
      </div>

      <Tabs value={activeTab} onValueChange={changeTab}>
        <TabsList aria-label={t('Message detail sections')}>
          <TabsTrigger value="overview">{t('Overview')}</TabsTrigger>
          <TabsTrigger value="properties">{t('Properties')}</TabsTrigger>
          <TabsTrigger value="body">{t('Body')}</TabsTrigger>
          <TabsTrigger value="trace">{t('Trace')}</TabsTrigger>
        </TabsList>

        <TabsContent value="overview">
          <div className="metric-grid entity-detail-metrics">
            <MetricCard label={t('Body size')} value={formatMessageSize(message.storeSize)} detail={t('Stored message bytes')} icon={<Database size={18} />} />
            <MetricCard label={t('Reconsume')} value={message.reconsumeTimes} detail={t('API retry count')} icon={<RotateCcw size={18} />} accent="blue" />
            <MetricCard label={t('Queue')} value={message.queueId} detail={t('Offset {queueOffset}', { queueOffset: message.queueOffset })} icon={<Braces size={18} />} accent="pink" />
            <MetricCard label={t('Stored')} value={formatMessageTimestamp(message.storeTimestamp)} detail={t('Broker store timestamp')} icon={<Clock3 size={18} />} accent="cyan" />
          </div>
          <dl className="entity-description-grid" data-surface="inset">
            <div><dt>{t('Topic')}</dt><dd className="mono">{message.topic}</dd></div>
            <div><dt>{t('Tags')}</dt><dd>{messageTags(message)}</dd></div>
            <div><dt>{t('Keys')}</dt><dd className="mono">{messageKeys(message)}</dd></div>
            <div><dt>{t('Queue / offset')}</dt><dd>{message.queueId} / {message.queueOffset}</dd></div>
            <div><dt>{t('Born host')}</dt><dd className="mono">{message.bornHost || '-'}</dd></div>
            <div><dt>{t('Store host')}</dt><dd className="mono">{message.storeHost || '-'}</dd></div>
            <div><dt>{t('Born time')}</dt><dd>{formatMessageTimestamp(message.bornTimestamp)}</dd></div>
            <div><dt>{t('Store time')}</dt><dd>{formatMessageTimestamp(message.storeTimestamp)}</dd></div>
          </dl>
        </TabsContent>

        <TabsContent value="properties">
          {sortedMessageProperties(message).length > 0 ? (
            <div className="message-properties-table" role="region" aria-label={t('Message properties')}>
              <table>
                <thead><tr><th>{t('Key')}</th><th>{t('Value')}</th></tr></thead>
                <tbody>
                  {sortedMessageProperties(message).map(([key, value]) => (
                    <tr key={key}><td><code>{key}</code></td><td className="mono">{value}</td></tr>
                  ))}
                </tbody>
              </table>
            </div>
          ) : <div className="state-block"><strong>{t('No message properties')}</strong></div>}
        </TabsContent>

        <TabsContent value="body">
          <MessageBody body={message.body} />
        </TabsContent>

        <TabsContent value="trace">
          <TraceTimeline
            nodes={trace?.nodes ?? []}
            loading={traceLoading}
            error={traceError}
            onRetry={() => void loadTrace()}
          />
        </TabsContent>
      </Tabs>
    </div>
  );
}
