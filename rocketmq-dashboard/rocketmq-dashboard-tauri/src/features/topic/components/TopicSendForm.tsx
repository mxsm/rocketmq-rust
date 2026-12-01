import { message } from '../../../i18n/feedback';
import { useTranslation } from '../../../i18n';
import { useEffect, useState } from 'react';
import { TopicService } from '../../../services/topic.service';
import { useAppStore } from '../../../stores/app.store';
import { Button } from '../../../components/ui/LegacyButton';
import { Input } from '../../../components/ui/LegacyInput';
import { DialogFooter } from '../../../components/ui/dialog';
import { TopicActionBody } from './TopicActionFrame';
import { TopicProperties } from './TopicDetails';
import type { TopicListItem, TopicSendMessageResult, SendTopicMessageRequest } from '../types/topic.types';
import type { TopicOperationOwner } from '../hooks/useTopicOperation';

export function TopicSendForm({ topic, owner, onClose }: { topic: TopicListItem; owner: TopicOperationOwner; onClose: () => void }) {
    const t = useTranslation();
    const { setActiveTab } = useAppStore();
    const [messageType, setMessageType] = useState<string | null>(null);
    const [draft, setDraft] = useState<SendTopicMessageRequest>({ topic: topic.topic, key: '', tag: '', messageBody: '', traceEnabled: false });
    const [review, setReview] = useState<SendTopicMessageRequest | null>(null);
    const [receipt, setReceipt] = useState<TopicSendMessageResult | null>(null);
    const [submitted, setSubmitted] = useState(false);
    const loadType = async () => {
        const config = await owner.controller.read(() => TopicService.getTopicConfig({ topic: topic.topic }), 'Topic configuration must be read before sending.');
        if (config?.topicName === topic.topic) setMessageType(config.messageType || 'UNSPECIFIED');
        else if (config) owner.controller.validationError(message('Returned Topic does not match this send target.'));
    };
    useEffect(() => { void loadType(); }, [topic.topic, owner.controller]);
    const submit = async () => {
        if (owner.blocked || submitted || !messageType) return;
        if (!draft.messageBody.trim()) { owner.controller.validationError(message('Enter a message body.')); return; }
        if (!review) { setReview({ ...draft }); return; }
        setSubmitted(true);
        const result = await owner.controller.write(() => TopicService.sendTopicMessage(review), 'Send outcome was not confirmed. Inspect the Topic before manually sending again.');
        if (result) setReceipt(result);
        setReview(null);
    };
    return <form className="ops-topic-action-form" onSubmit={event => {
        event.preventDefault();
        event.currentTarget.closest<HTMLElement>('[role="dialog"]')?.focus();
        void submit();
    }}>
        <TopicActionBody owner={owner} reveal={receipt ?? review}>
            {!messageType && !owner.busy && <Button variant="outline" disabled={owner.contextChanged} onClick={() => void loadType()}>{t('Retry configuration read')}</Button>}
            <p className="ops-topic-note">{messageType === 'TRANSACTION' ? t('Transaction test send commits its local transaction immediately.') : t('Message type: {messageType}. This test send does not retry automatically.', { messageType: (messageType ?? t('Not read')) })}</p>
            {!receipt && <fieldset className="ops-topic-fields" disabled={owner.blocked || submitted || Boolean(review)}>
                <div className="ops-topic-form-grid"><Input label={t('Key')} value={draft.key} onChange={event => setDraft({ ...draft, key: event.target.value })} />
                    <Input label={t('Tag')} value={draft.tag} onChange={event => setDraft({ ...draft, tag: event.target.value })} /></div>
                <label className="ops-topic-select"><span>{t('Message body')}</span><textarea rows={8} value={draft.messageBody} onChange={event => setDraft({ ...draft, messageBody: event.target.value })} spellCheck={false} required /></label>
                <label className="ops-topic-check"><input type="checkbox" checked={draft.traceEnabled} onChange={event => setDraft({ ...draft, traceEnabled: event.target.checked })} />{t('Enable message trace')}</label>
            </fieldset>}
            {review && <p role="status">{t('Confirm sending one message to ')}<strong>{review.topic}</strong>{t('. Trace: ')}{review.traceEnabled ? t('on') : t('off')}{t('. Review the body above before sending.')}</p>}
            {receipt && <section role="status" aria-label={t('Topic send receipt')}><h3>{receipt.success ? t('Message sent') : t('Send needs review')} · {receipt.sendStatus}</h3>
                <TopicProperties rows={[
                    [t('Topic'), receipt.topic], [t('Send status'), receipt.sendStatus], [t('Message ID'), receipt.messageId ?? t('Not returned')],
                    ['Broker', receipt.brokerName ?? t('Not returned')], [t('Queue ID'), receipt.queueId ?? t('Not returned')], [t('Queue offset'), receipt.queueOffset],
                    [t('Transaction ID'), receipt.transactionId ?? t('Not returned')], [t('Region ID'), receipt.regionId ?? t('Not returned')],
                    [t('Local transaction state'), receipt.localTransactionState ?? t('Not returned')],
                ]} />
                <p className="ops-topic-note">{t('Keep this receipt when investigating an uncertain send. Sending again may create a duplicate.')}</p>
                <Button variant="outline" onClick={() => { onClose(); setActiveTab('Message'); }}>{t('Open Messages')}</Button>
            </section>}
        </TopicActionBody>
        <DialogFooter><Button variant="outline" disabled={owner.busy} onClick={onClose}>{t('Close')}</Button>
            {review && <Button variant="outline" disabled={owner.blocked} onClick={() => setReview(null)}>{t('Back to message')}</Button>}
            <Button type="submit" disabled={owner.blocked || submitted || !messageType}>{owner.state.operation === 'write' ? t('Sending…') : review ? t('Confirm send') : t('Review message')}</Button>
        </DialogFooter>
    </form>;
}
