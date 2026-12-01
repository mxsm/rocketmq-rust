import { useTranslation } from '../../../i18n';
import { useState } from 'react';
import { TopicService } from '../../../services/topic.service';
import { Button } from '../../../components/ui/LegacyButton';
import { DialogFooter } from '../../../components/ui/dialog';
import { TopicMutationReceipt } from './TopicMutationReceipt';
import { TopicActionBody } from './TopicActionFrame';
import type { TopicBatchResult, TopicTargetReceipt } from '../types/topic.types';
import type { TopicAction } from '../topicActionContext';
import type { TopicOperationOwner } from '../hooks/useTopicOperation';

export function TopicDeleteForm({ action, owner, onClose }: {
    action: Extract<TopicAction, { kind: 'delete' | 'delete_broker' }>;
    owner: TopicOperationOwner; onClose: () => void;
}) {
    const t = useTranslation();
    const [cluster, setCluster] = useState('');
    const [confirmation, setConfirmation] = useState(false);
    const [receipts, setReceipts] = useState<TopicBatchResult[]>([]);
    const [locked, setLocked] = useState(false);
    const [reviewingFailed, setReviewingFailed] = useState(false);
    const brokerName = action.kind === 'delete_broker' ? action.brokerName : null;
    const reviewFailed = (target: TopicTargetReceipt) => {
        if (owner.blocked || target.success || target.kind !== 'cluster') return;
        setCluster(target.name); setLocked(false); setReviewingFailed(true); setConfirmation(false);
    };
    const submit = async () => {
        if (owner.blocked || locked) return;
        if (!confirmation) { setConfirmation(true); return; }
        setLocked(true);
        const result = await owner.controller.write(() => brokerName
            ? TopicService.deleteTopicByBroker({ topic: action.topic.topic, brokerName })
            : TopicService.deleteTopic({ topic: action.topic.topic, clusterName: cluster || undefined }),
        'Deletion was not confirmed. Inspect the Topic and its route before manually retrying.');
        setConfirmation(false);
        if (result) setReceipts(previous => [...previous, result]);
    };
    return <form className="ops-topic-action-form" onSubmit={event => {
        event.preventDefault();
        event.currentTarget.closest<HTMLElement>('[role="dialog"]')?.focus();
        void submit();
    }}>
        <TopicActionBody owner={owner} reveal={confirmation ? 'review' : receipts.length}>
            <p>{t('Delete ')}<strong>{action.topic.topic}</strong>{brokerName ? t(' from Broker {brokerName} only. Its NameServer mapping is retained.', { brokerName }) : t(' from the selected cluster scope.')}</p>
            {!brokerName && <label className="ops-topic-select"><span>{t('Cluster scope')}</span><select value={cluster} disabled={owner.blocked || locked || reviewingFailed || confirmation} onChange={event => setCluster(event.target.value)}>
                <option value="">{t('All discovered clusters')}</option>{[...new Set([...action.topic.clusters, ...(cluster ? [cluster] : [])])].map(name => <option key={name}>{name}</option>)}
            </select></label>}
            <p className="ops-topic-note">{t('Known clusters: {value}. The backend revalidates the current route before deletion.', { value: action.topic.clusters.join(', ') || t('No route reported') })}</p>
            {confirmation && <div role="alert"><strong>{t('Confirm deletion')}</strong><p>{t('Topic: {topic}', { topic: action.topic.topic })}</p><p>{t('Target: {brokerName}', { brokerName: brokerName ?? (cluster || t('All discovered clusters')) })}</p>
                <p>{t('This cannot be undone by this dialog. Partial cluster outcomes require state verification.')}</p></div>}
            {receipts.map((result, index) => <TopicMutationReceipt key={index} result={result} onReviewTarget={!brokerName && index === receipts.length - 1 && locked && !owner.blocked ? reviewFailed : undefined} />)}
        </TopicActionBody>
        <DialogFooter><Button variant="outline" disabled={owner.busy} onClick={onClose}>{t('Close')}</Button>
            {confirmation && <Button variant="outline" disabled={owner.blocked} onClick={() => setConfirmation(false)}>{t('Back to scope')}</Button>}
            <Button variant="danger" type="submit" disabled={owner.blocked || locked}>{owner.state.operation === 'write' ? t('Deleting…') : confirmation ? t('Confirm deletion') : t('Review deletion')}</Button>
        </DialogFooter>
    </form>;
}
