import { PropertyList } from '../../../components/layout/PropertyList';
import type { MessageKey } from '../../../i18n/messages';
import { InputError } from '../../../i18n/feedback';
import { getFormatLocale, useTranslation, translate } from '../../../i18n';
import { useCallback, useState, type ReactNode } from 'react';
import { useAppStore } from '../../../stores/app.store';
import { TopicService } from '../../../services/topic.service';
import { useReadResource } from '../../../hooks/useReadResource';
import { PageState } from '../../../components/layout/PageState';
import { PageSection } from '../../../components/layout/PageSection';
import { StatusBadge } from '../../../components/layout/StatusBadge';
import { Button } from '../../../components/ui/LegacyButton';
import type { TopicListItem, TopicRouteView, TopicStatusView, TopicConsumerInfoResponse, TopicConfigView } from '../types/topic.types';
import type { TopicAction } from '../topicActionContext';
import { topicPermission, isProtectedTopic } from '../topicModel';
import { TopicSnapshotCopy } from './TopicSnapshotCopy';

export type TopicDetailTab = 'overview' | 'route' | 'status' | 'consumers' | 'config';
export type TopicDetailData = { kind: 'route'; value: TopicRouteView } | { kind: 'status'; value: TopicStatusView }
    | { kind: 'consumers'; value: TopicConsumerInfoResponse } | { kind: 'config'; value: TopicConfigView };

export function useTopicDetail(topic: string | null, tab: TopicDetailTab, brokerName: string) {
    const load = useCallback(async (): Promise<TopicDetailData> => {
        if (tab === 'config') {
            const value = await TopicService.getTopicConfig({ topic: topic!, brokerName: brokerName || null });
            if (value.topicName !== topic || (brokerName && value.brokerName !== brokerName)) throw new InputError('Unexpected Topic or Broker response');
            return { kind: 'config', value };
        }
        const result: TopicDetailData = tab === 'status' ? { kind: 'status', value: await TopicService.getTopicStats({ topic: topic! }) }
            : tab === 'consumers' ? { kind: 'consumers', value: await TopicService.getTopicConsumers({ topic: topic! }) }
                : { kind: 'route', value: await TopicService.getTopicRoute({ topic: topic! }) };
        if (result.value.topic !== topic) throw new InputError('Unexpected Topic response');
        return result;
    }, [topic, tab, brokerName]);
    return useReadResource(topic ? load : null, 'Topic details could not be read.');
}

export function TopicProperties({ rows }: { rows: readonly (readonly [MessageKey, ReactNode])[] }) {
    const t = useTranslation();
    return <PropertyList className="ops-topic-properties" rows={rows} getLabel={t} />;
}
export function TopicTable({ label, headings, children, kind }: { label: string; headings: string[]; children: ReactNode; kind?: 'routes' | 'offsets' }) {
    return <div className="ops-topic-table-scroll" role="region" data-table={kind} aria-label={label} tabIndex={0}><table><thead><tr>
        {headings.map(heading => <th scope="col" key={heading}>{heading}</th>)}</tr></thead><tbody>{children}</tbody></table></div>;
}
const timestamp = (value: number) => value > 0 && Number.isFinite(value) && !Number.isNaN(new Date(value).getTime()) ? new Date(value).toLocaleString(getFormatLocale()) : translate('Not reported');

export function TopicDetails({ topic, tab, data, onAction, onShowConsumers, allowMutation }: {
    topic: TopicListItem; tab: TopicDetailTab; data: TopicDetailData | null; onAction: (action: TopicAction) => void;
    onShowConsumers: () => void; allowMutation: boolean;
}) {
    const t = useTranslation();
    const { openBroker, openConsumer } = useAppStore();
    const [queueQuery, setQueueQuery] = useState('');
    return <div className="ops-topic-detail-panels">
        {tab === 'overview' && <PageSection title={t('Basic information')}>
            <TopicProperties rows={[
                ['Topic name', topic.topic], ['Type', <StatusBadge tone={isProtectedTopic(topic) ? 'neutral' : 'success'}>{topic.category}</StatusBadge>],
                ...(topic.messageType !== topic.category ? [['Message type', topic.messageType || t('Unknown')] as const] : []),
                ['Cluster', topic.clusters.join(', ') || t('No cluster route')],
                ['Brokers', topic.brokers.join(', ') || t('No Broker route')], ['Read queues', topic.readQueueCount],
                ['Write queues', topic.writeQueueCount], ['Permission', topicPermission(topic.perm)], ['Ordered', topic.order ? t('On') : t('Off')],
            ]} />
        </PageSection>}
        {data?.kind === 'route' && <PageSection title={tab === 'overview' ? t('Broker queue distribution') : t('Routes')}
            action={<Button variant="ghost" onClick={onShowConsumers}>{t('View consumers')}</Button>}>
            <TopicTable kind="routes" label={t('Topic Broker routes')} headings={[t('Broker / Cluster'), t('Addresses'), t('Read queues'), t('Write queues'), t('Permission')]}>
                {data.value.queues.map((queue, index) => {
                    const broker = data.value.brokers.find(item => item.brokerName === queue.brokerName);
                    return <tr key={queue.brokerName + ':' + index}><th scope="row">{queue.brokerName}<small>{broker?.clusterName || t('Not reported')}</small></th>
                        <td>{broker?.addresses.length ? broker.addresses.map(address => <button key={address.brokerId + ':' + address.address} type="button"
                            className="ops-topic-link" onClick={() => openBroker(address.address, 'status')}>{address.brokerId}: {address.address}</button>) : t('Not reported')}</td>
                        <td>{queue.readQueueNums}</td><td>{queue.writeQueueNums}</td><td>{topicPermission(queue.perm)}</td></tr>;
                })}
                {data.value.brokers.filter(broker => !data.value.queues.some(queue => queue.brokerName === broker.brokerName)).map(broker =>
                    <tr key={broker.clusterName + ':' + broker.brokerName}><th scope="row">{broker.brokerName}<small>{broker.clusterName}</small></th>
                        <td>{broker.addresses.map(address => <button key={address.brokerId + ':' + address.address} type="button" className="ops-topic-link"
                            onClick={() => openBroker(address.address, 'status')}>{address.brokerId}: {address.address}</button>)}</td>
                        <td colSpan={3}>{t('No queue data returned')}</td></tr>)}
            </TopicTable>
            {!data.value.queues.length && <PageState kind="empty" title={t('No queue routes returned')} />}
            {tab === 'route' && <><TopicProperties rows={[
                ['Broker addresses', data.value.brokers.reduce((sum, broker) => sum + broker.addresses.length, 0)],
                ['Total read / write queues', data.value.queues.reduce((sum, queue) => sum + queue.readQueueNums, 0) + ' / ' + data.value.queues.reduce((sum, queue) => sum + queue.writeQueueNums, 0)],
            ]} /><TopicSnapshotCopy label={t('Copy route')} value={data.value} />
                <details><summary>{t('Full route snapshot')}</summary><pre className="ops-topic-code" tabIndex={0}>{JSON.stringify(data.value, null, 2)}</pre></details></>}
        </PageSection>}
        {data?.kind === 'status' && <PageSection title={t('Statistics')}>
            <TopicProperties rows={ [['Total message count', data.value.totalMessageCount], ['Queues', data.value.queueCount],
                ['Queues with recorded activity', data.value.offsets.filter(row => row.lastUpdateTimestamp > 0 || row.maxOffset > row.minOffset).length],
                ['Sum of minimum offsets', data.value.offsets.reduce((sum, row) => sum + row.minOffset, 0)],
                ['Sum of maximum offsets', data.value.offsets.reduce((sum, row) => sum + row.maxOffset, 0)]] } />
            <label className="ops-topic-select"><span>{t('Filter Broker or queue')}</span><input value={queueQuery} onChange={event => setQueueQuery(event.target.value)} /></label>
            <TopicTable kind="offsets" label={t('Topic queue offsets')} headings={['Broker', t('Queue'), t('Min / max'), t('Range'), t('Last update'), t('Snapshot')]}>
                {data.value.offsets.filter(row => (row.brokerName + ' ' + row.queueId).toLowerCase().includes(queueQuery.trim().toLowerCase())).map(row =>
                    <tr key={row.brokerName + ':' + row.queueId}><th scope="row">{row.brokerName}</th><td>{row.queueId}</td>
                        <td>{row.minOffset} / {row.maxOffset}</td><td>{Math.max(row.maxOffset - row.minOffset, 0)}</td><td>{timestamp(row.lastUpdateTimestamp)}</td>
                        <td><TopicSnapshotCopy compact label={t('Copy {brokerName} queue {queueId}', { brokerName: row.brokerName, queueId: row.queueId })} value={{ topic: topic.topic, ...row }} /></td></tr>)}
            </TopicTable>
            {!data.value.offsets.some(row => (row.brokerName + ' ' + row.queueId).toLowerCase().includes(queueQuery.trim().toLowerCase())) &&
                <PageState kind="empty" title={queueQuery ? t('No queues match this filter') : t('No queue statistics returned')} />}
        </PageSection>}
        {data?.kind === 'consumers' && <PageSection title={t('Consumers')}>
            <TopicTable label={t('Topic Consumers')} headings={[t('Consumer group'), t('Observed lag'), t('Inflight'), t('Consume TPS'), t('Details')]}>
                {data.value.items.map(item => <tr key={item.consumerGroup}><th scope="row">{item.consumerGroup}</th>
                    <td>{item.totalDiff}</td><td>{item.inflightDiff}</td><td>{Number.isFinite(item.consumeTps) ? item.consumeTps.toFixed(2) : t('Unknown')}</td>
                    <td><Button variant="ghost" onClick={() => openConsumer(item.consumerGroup, 'progress', { mode: 'name_server' })}>{t('Inspect')}</Button></td></tr>)}
            </TopicTable>
            {!data.value.items.length && <PageState kind="empty" title={t('No Consumer groups returned for this Topic')} />}
        </PageSection>}
        {data?.kind === 'config' && <PageSection title={t('Configuration')} action={!isProtectedTopic(topic) && data.value.brokerName
            ? <Button variant="danger" disabled={!allowMutation} onClick={() => onAction({ kind: 'delete_broker', topic, brokerName: data.value.brokerName })}>{t('Delete from this Broker')}</Button> : undefined}>
            <p className="ops-topic-note">{t('Values returned by {brokerName}. A single response is not proof that every Broker has the same configuration.', { brokerName: data.value.brokerName || t('an unspecified Broker') })}</p>
            {data.value.inconsistentFields.length > 0 && <PageState kind="partial" title={t('Configuration differs across Brokers')} description={data.value.inconsistentFields.join(', ')} />}
            <TopicProperties rows={ [['Topic', data.value.topicName], ['Broker', data.value.brokerName], ['Cluster', data.value.clusterName || t('Not reported')],
                ['Read queues', data.value.readQueueNums], ['Write queues', data.value.writeQueueNums], ['Permission', topicPermission(data.value.perm)],
                ['Message type', data.value.messageType || t('Unknown')], ['Ordered', data.value.order ? t('On') : t('Off')]] } />
            <h4>{t('Attributes')}</h4><PropertyList className="ops-topic-properties" rows={Object.entries(data.value.attributes)} />
            {!Object.keys(data.value.attributes).length && <p className="ops-topic-note">{t('No attributes returned.')}</p>}
            <TopicSnapshotCopy label={t('Copy configuration')} value={data.value} />
            <details><summary>{t('Full configuration snapshot')}</summary><pre className="ops-topic-code" tabIndex={0}>{JSON.stringify(data.value, null, 2)}</pre></details>
        </PageSection>}
    </div>;
}
