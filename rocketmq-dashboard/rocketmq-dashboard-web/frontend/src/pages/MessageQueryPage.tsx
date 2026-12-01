import { t, useFeedback, type Message } from '../i18n';
import { Clock3, DatabaseZap, Hash, Search, Send } from 'lucide-react';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { messageApi } from '../api/message_api';
import { userErrorMessage } from '../api/client';
import { topicApi } from '../api/topic_api';
import AppDataTable, { type AppDataTableColumn } from '../components/AppDataTable';
import EntitySheet from '../components/EntitySheet';
import MetricCard from '../components/MetricCard';
import PageHeader from '../components/PageHeader';
import RefreshButton from '../components/RefreshButton';
import SelectMenu from '../components/SelectMenu';
import StatusBadge from '../components/StatusBadge';
import {
  AlertDialog, AlertDialogAction, AlertDialogCancel, AlertDialogContent, AlertDialogDescription,
  AlertDialogTitle, AlertDialogTrigger
} from '../components/ui/AlertDialog';
import { Button } from '../components/ui/Button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../components/ui/Card';
import { Input } from '../components/ui/Input';
import { Label } from '../components/ui/Label';
import { Tabs, TabsList, TabsTrigger } from '../components/ui/Tabs';
import type { MessageListView, MessageView } from '../types/message';
import MessageDetailContent from './messages/MessageDetailContent';
import { messageResendTarget, messageRowId } from './messages/dlq-selection';
import {
  formatMessageSize, formatMessageTimestamp, messageKeys, messageTags, truncateIdentifier
} from './messages/message-model';

type QueryForm =
  | { mode: 'topic'; topic: string; begin: string; end: string }
  | { mode: 'key'; topic: string; key: string }
  | { mode: 'id'; topic: string; messageId: string };

const pageSize = 10;

export default function MessageQueryPage() {
  const [topics, setTopics] = useState<string[]>([]);
  const [form, setForm] = useState<QueryForm>(() => topicForm(''));
  const [rows, setRows] = useState<MessageView[]>([]);
  const [total, setTotal] = useState(0);
  const [page, setPage] = useState(1);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useFeedback<string | null>(null);
  const [validation, setValidation] = useState<Message | null>(null);
  const [selected, setSelected] = useState<MessageView | null>(null);
  const [consumerGroup, setConsumerGroup] = useState('');
  const [clientId, setClientId] = useState('');
  const [resending, setResending] = useState(false);
  const [resendNotice, setResendNotice] = useFeedback<{ tone: 'success' | 'warning' | 'danger'; message: string } | null>(null);
  const [topicsLoading, setTopicsLoading] = useState(false);
  const [topicsError, setTopicsError] = useFeedback<string | null>(null);
  const requestRef = useRef(0);
  const topicRequestRef = useRef(0);
  const resendRequestRef = useRef(0);
  const resendPendingRef = useRef(false);
  const mountedRef = useRef(true);
  const restoreFocusRef = useRef<HTMLElement | null>(null);
  const searchButtonRef = useRef<HTMLButtonElement>(null);

  const loadTopics = useCallback(async () => {
    const requestId = ++topicRequestRef.current;
    setTopicsLoading(true);
    setTopicsError(null);
    try {
      const data = await topicApi.list();
      if (topicRequestRef.current !== requestId) return;
      const nextTopics = data.items.map((item) => item.topic).sort((left, right) => left.localeCompare(right));
      setTopics(nextTopics);
      setForm((current) => current.topic ? current : { ...current, topic: preferredTopic(nextTopics) });
    } catch (requestError) {
      if (topicRequestRef.current === requestId) {
        setTopics([]);
        setTopicsError(() => t('Topic discovery failed: {value}', { value: userErrorMessage(requestError, t('Unable to load topics.')) }));
      }
    } finally {
      if (topicRequestRef.current === requestId) setTopicsLoading(false);
    }
  }, []);

  const invalidateResend = useCallback(() => {
    resendRequestRef.current += 1;
    setResendNotice(null);
  }, []);

  useEffect(() => {
    mountedRef.current = true;
    void loadTopics();
    return () => {
      mountedRef.current = false;
      requestRef.current += 1;
      topicRequestRef.current += 1;
      resendRequestRef.current += 1;
    };
  }, [loadTopics]);

  useEffect(() => {
    invalidateResend();
    setConsumerGroup('');
    setClientId('');
  }, [invalidateResend, selected?.messageId]);

  const visibleRows = useMemo(() => rows.slice((page - 1) * pageSize, page * pageSize), [page, rows]);
  const selectTopicLabel = t('Select a topic');
  const topicOptions = useMemo(
    () => topics.length === 0
      ? [{ value: '', label: selectTopicLabel }]
      : topics.map((topic) => ({ value: topic, label: topic })),
    [topics, selectTopicLabel]
  );
  const columns: AppDataTableColumn<MessageView>[] = [
    {
      id: 'message-id', header: t('Message ID'), width: '31%',
      cell: (row) => <span className="mono message-id-value" title={row.messageId}>{truncateIdentifier(row.messageId, 34)}</span>
    },
    { id: 'tags', header: t('Tags'), cell: (row) => <StatusBadge status={messageTags(row)} tone={messageTags(row) === '-' ? 'neutral' : 'success'} /> },
    { id: 'keys', header: t('Keys'), cell: (row) => <span className="mono message-muted-value">{messageKeys(row)}</span> },
    { id: 'queue', header: t('Queue / offset'), cell: (row) => <span>{row.queueId} / {row.queueOffset}</span> },
    { id: 'size', header: t('Size'), align: 'right', cell: (row) => formatMessageSize(row.storeSize) },
    { id: 'stored', header: t('Stored'), cell: (row) => formatMessageTimestamp(row.storeTimestamp) }
  ];

  const invalidateResults = () => {
    requestRef.current += 1;
    setLoading(false);
    setRows([]);
    setTotal(0);
    setPage(1);
    setValidation(null);
    setError(null);
    setSelected(null);
  };

  const updateForm = (nextForm: QueryForm) => {
    setForm(nextForm);
    invalidateResults();
  };

  const switchMode = (mode: string) => {
    const topic = form.topic;
    setForm(mode === 'key' ? { mode, topic, key: '' } : mode === 'id' ? { mode, topic, messageId: '' } : topicForm(topic));
    invalidateResults();
  };

  const searchMessages = async () => {
    const issue = validateForm(form);
    if (issue) {
      setValidation(issue);
      return;
    }
    const requestId = ++requestRef.current;
    setLoading(true);
    setValidation(null);
    setError(null);
    try {
      const data = form.mode === 'key'
        ? await messageApi.byKey(form.topic.trim(), form.key.trim())
        : form.mode === 'id'
          ? await messageApi.byId(form.topic.trim(), form.messageId.trim())
          : await messageApi.list({ topic: form.topic.trim(), begin: toTimestamp(form.begin), end: toTimestamp(form.end) });
      if (requestRef.current !== requestId) return;
      applyResult(data);
      if (form.mode === 'id' && data.items[0]) {
        restoreFocusRef.current = searchButtonRef.current;
        setSelected(data.items[0]);
      }
    } catch (requestError) {
      if (requestRef.current === requestId) {
        setRows([]);
        setTotal(0);
        setError(() => userErrorMessage(requestError, t('Unable to query messages.')));
      }
    } finally {
      if (requestRef.current === requestId) setLoading(false);
    }
  };

  const applyResult = (data: MessageListView) => {
    setRows(data.items);
    setTotal(data.total || data.items.length);
    setPage(1);
  };

  const openDetail = (message: MessageView, origin: HTMLElement) => {
    restoreFocusRef.current = origin;
    setSelected(message);
  };

  const resend = async () => {
    if (!selected || !consumerGroup.trim() || resendPendingRef.current) return;
    const target = messageResendTarget(selected);
    if (!target) {
      setResendNotice(() => ({ tone: 'danger', message: resendUnavailableMessage(selected) }));
      return;
    }
    const requestId = ++resendRequestRef.current;
    resendPendingRef.current = true;
    setResending(true);
    setResendNotice(null);
    try {
      const result = await messageApi.resend(target.messageId, {
        topic: target.topic, consumerGroup: consumerGroup.trim(), clientId: clientId.trim() || undefined
      });
      if (resendRequestRef.current !== requestId) return;
      setResendNotice(() => ({
        tone: result.success ? 'success' : 'danger',
        message: result.remark ? `${result.consumeResult}: ${result.remark}` : result.message
      }));
    } catch (requestError) {
      if (resendRequestRef.current === requestId) {
        setResendNotice(() => ({ tone: 'danger', message: userErrorMessage(requestError, t('Unable to resend the message.')) }));
      }
    } finally {
      resendPendingRef.current = false;
      if (mountedRef.current) setResending(false);
    }
  };

  const selectedResendTarget = selected ? messageResendTarget(selected) : null;
  const selectedResendError = selected && !selectedResendTarget ? resendUnavailableMessage(selected) : null;

  return (
    <div className="message-ops-workspace">
      <PageHeader
        title={t('Message search')}
        description={t('Locate a message by one explicit query path, then inspect its broker-backed details in a focused sheet.')}
        actions={<RefreshButton refreshing={loading} onRefresh={() => void searchMessages()} />}
      />

      <Card className="message-query-card">
        <CardHeader>
          <div><CardTitle>{t('Query messages')}</CardTitle><CardDescription>{t('Only fields in the active mode are sent to the API.')}</CardDescription></div>
          <Tabs value={form.mode} onValueChange={switchMode}>
            <TabsList aria-label={t('Message query mode')}>
              <TabsTrigger value="topic">{t('By topic')}</TabsTrigger>
              <TabsTrigger value="key">{t('By message key')}</TabsTrigger>
              <TabsTrigger value="id">{t('By message ID')}</TabsTrigger>
            </TabsList>
          </Tabs>
        </CardHeader>
        <CardContent>
          <div className="message-query-grid">
            <div className="message-query-field">
              <Label>{t('Message topic')}</Label>
              <SelectMenu
                value={form.topic}
                options={topicOptions}
                onChange={(topic) => updateForm({ ...form, topic })}
                ariaLabel={t('Message topic')}
                className="message-query-topic-select"
                searchable
                searchPlaceholder={t('Search topics')}
              />
            </div>
            {form.mode === 'topic' ? (
              <>
                <div className="message-query-field"><Label htmlFor="message-begin">{t('Begin time')}</Label><Input id="message-begin" type="datetime-local" value={form.begin} onChange={(event) => updateForm({ ...form, begin: event.target.value })} /></div>
                <div className="message-query-field"><Label htmlFor="message-end">{t('End time')}</Label><Input id="message-end" type="datetime-local" value={form.end} onChange={(event) => updateForm({ ...form, end: event.target.value })} /></div>
              </>
            ) : form.mode === 'key' ? (
              <div className="message-query-field message-query-field-wide"><Label htmlFor="message-key">{t('Message key')}</Label><Input id="message-key" value={form.key} onChange={(event) => updateForm({ ...form, key: event.target.value })} /></div>
            ) : (
              <div className="message-query-field message-query-field-wide"><Label htmlFor="message-id">{t('Message ID')}</Label><Input id="message-id" value={form.messageId} onChange={(event) => updateForm({ ...form, messageId: event.target.value })} /></div>
            )}
            <Button ref={searchButtonRef} type="button" className="message-query-submit" loading={loading} aria-label={t('Search messages')} onClick={() => void searchMessages()}>
              <Search size={15} aria-hidden="true" /> {t('Search messages')}</Button>
          </div>
          {validation ? <div className="notice notice-warning" role="alert">{t(validation)}</div> : null}
          {topicsError ? (
            <div className="notice notice-danger message-discovery-notice" role="alert">
              <span>{topicsError}</span>
              <Button type="button" variant="outline" size="sm" loading={topicsLoading} aria-label={t('Retry topics')} onClick={() => void loadTopics()}>{t('Retry topics')}</Button>
            </div>
          ) : null}
        </CardContent>
      </Card>

      <div className="metric-grid message-metric-grid">
        <MetricCard label={t('Returned')} value={rows.length} detail={t('{total} reported by API', { total })} icon={<DatabaseZap size={18} />} />
        <MetricCard label={t('Query path')} value={form.mode === 'topic' ? t('Topic range') : form.mode === 'key' ? t('Message key') : t('Message ID')} detail={t('One active API contract')} icon={<Search size={18} />} accent="blue" />
        <MetricCard label={t('Topic')} value={form.topic || '-'} detail={t('Current scope')} icon={<Hash size={18} />} accent="pink" />
        <MetricCard label={t('Window')} value={form.mode === 'topic' ? t('Time bounded') : t('Identifier')} detail={t('Current condition')} icon={<Clock3 size={18} />} accent="cyan" />
      </div>

      <Card className="message-results-card">
        <CardHeader><div><CardTitle>{t('Query results')}</CardTitle><CardDescription>{t('Activate a row to inspect the message body and properties.')}</CardDescription></div></CardHeader>
        <CardContent>
          <AppDataTable
            ariaLabel={t('Message search results')} rows={visibleRows} columns={columns} getRowId={messageRowId}
            page={page} pageSize={pageSize} total={rows.length} onPageChange={setPage} onRowActivate={openDetail}
            loading={loading} error={error} onRetry={() => void searchMessages()} emptyTitle={t('No messages')}
            emptyDetail={t('Run a query to inspect matching messages.')}
          />
        </CardContent>
      </Card>

      <EntitySheet
        open={selected !== null} title={t('Message detail')}
        description={selected ? `${selected.topic} · ${truncateIdentifier(selected.messageId, 42)}` : undefined}
        onOpenChange={(open) => { if (!open) setSelected(null); }} restoreFocusRef={restoreFocusRef}
      >
        {selected ? (
          <>
            <MessageDetailContent message={selected} />
            <section className="message-resend-panel">
              <div><h3>{t('Resend message')}</h3><p>{t('Submit a broker-backed resend request to one consumer group.')}</p></div>
              {selectedResendError ? <div className="notice notice-danger" role="alert">{selectedResendError}</div> : null}
              {resendNotice ? <div className={`notice notice-${resendNotice.tone}`} role="status">{resendNotice.message}</div> : null}
              <div className="message-resend-fields">
                <div><Label htmlFor="resend-consumer-group">{t('Consumer group')}</Label><Input id="resend-consumer-group" value={consumerGroup} disabled={resending} onChange={(event) => setConsumerGroup(event.target.value)} /></div>
                <div><Label htmlFor="resend-client-id">{t('Client ID optional')}</Label><Input id="resend-client-id" value={clientId} disabled={resending} onChange={(event) => setClientId(event.target.value)} /></div>
              </div>
              <AlertDialog>
                <AlertDialogTrigger asChild><Button type="button" variant="destructive" disabled={!selectedResendTarget || !consumerGroup.trim() || resending}><Send size={15} aria-hidden="true" /> {t('Review resend')}</Button></AlertDialogTrigger>
                <AlertDialogContent>
                  <AlertDialogTitle>{t('Resend message?')}</AlertDialogTitle>
                  <AlertDialogDescription>{t('Resend original message {id} to topic {topic} for {group}. This operation is not reversible.', { id: selectedResendTarget?.messageId ?? '', topic: selectedResendTarget?.topic ?? '', group: consumerGroup || t('the selected consumer group') })}</AlertDialogDescription>
                  <div className="ui-alert-dialog-actions"><AlertDialogCancel>{t('Cancel')}</AlertDialogCancel><AlertDialogAction onClick={() => void resend()}>{t('Confirm resend')}</AlertDialogAction></div>
                </AlertDialogContent>
              </AlertDialog>
            </section>
          </>
        ) : null}
      </EntitySheet>
    </div>
  );
}

function topicForm(topic: string): QueryForm {
  return { mode: 'topic', topic, begin: formatDateTimeInput(new Date(Date.now() - 60 * 60 * 1000)), end: formatDateTimeInput(new Date()) };
}

function preferredTopic(topics: string[]) {
  return topics.find((topic) => !topic.startsWith('%') && !topic.startsWith('RMQ_SYS')) ?? topics[0] ?? '';
}

function validateForm(form: QueryForm): Message | null {
  if (!form.topic.trim()) return 'Message topic is required.';
  if (form.mode === 'key' && !form.key.trim()) return 'Message key is required.';
  if (form.mode === 'id' && !form.messageId.trim()) return 'Message ID is required.';
  if (form.mode === 'topic') {
    if (!form.begin || !form.end) return 'Begin time and end time are required.';
    if (toTimestamp(form.end) <= toTimestamp(form.begin)) return 'End time must be after begin time.';
  }
  return null;
}

function toTimestamp(value: string) { return new Date(value).getTime(); }

function resendUnavailableMessage(message: MessageView) {
  return message.topic.startsWith('%DLQ%')
    ? t('Missing RETRY_TOPIC or origin message ID. Resend is disabled for this DLQ message.')
    : t('Missing STORE_MESSAGE_ID. Resend is disabled for this message.');
}

function formatDateTimeInput(date: Date) {
  const offset = date.getTimezoneOffset();
  return new Date(date.getTime() - offset * 60_000).toISOString().slice(0, 16);
}
