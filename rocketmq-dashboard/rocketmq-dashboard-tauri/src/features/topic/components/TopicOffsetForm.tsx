import { InputError, caughtFeedback } from '../../../i18n/feedback';
import { getFormatLocale, useTranslation } from '../../../i18n';
import { useEffect, useState } from 'react';
import { TopicService } from '../../../services/topic.service';
import { ConsumerService } from '../../../services/consumer.service';
import { Button } from '../../../components/ui/LegacyButton';
import { Input } from '../../../components/ui/LegacyInput';
import { DialogFooter } from '../../../components/ui/dialog';
import { PageState } from '../../../components/layout/PageState';
import { currentLocalMinute, offsetResetRequest } from '../offsetReset';
import type { ResetOffsetRequest, TopicMutationResult } from '../types/topic.types';
import type { TopicOperationOwner } from '../hooks/useTopicOperation';
import { TopicActionBody } from './TopicActionFrame';
import { TopicProperties } from './TopicDetails';

export function TopicOffsetForm({ topic, skip, owner, onClose }: {
    topic: string; skip: boolean; owner: TopicOperationOwner; onClose: () => void;
}) {
    const t = useTranslation();
    const [groups, setGroups] = useState<string[] | null>(null);
    const [group, setGroup] = useState('');
    const [time, setTime] = useState(currentLocalMinute);
    const [force, setForce] = useState(false);
    const [review, setReview] = useState<ResetOffsetRequest | null>(null);
    const [submitted, setSubmitted] = useState(false);
    const [receipt, setReceipt] = useState<TopicMutationResult | null>(null);
    const [progress, setProgress] = useState<unknown>(null);
    const loadGroups = async () => {
        const result = await owner.controller.read(async () => {
            const value = await TopicService.getTopicConsumerGroups({ topic });
            if (value.topic !== topic) throw new InputError('Unexpected Topic response');
            return value.consumerGroups;
        }, 'Consumer groups could not be read.');
        if (result) setGroups(result);
    };
    useEffect(() => { void loadGroups(); }, [topic, owner.controller]);
    const disabled = owner.blocked || submitted || Boolean(review);
    const submit = async () => {
        if (owner.blocked || submitted || !groups?.includes(group)) return;
        if (!review) {
            try {
                setReview(skip ? { topic, consumerGroupList: [group], resetTime: -1, force: true }
                    : offsetResetRequest(topic, group, time, force));
                owner.controller.validationError('');
            } catch (error) { owner.controller.validationError(caughtFeedback(error)); }
            return;
        }
        const request = review;
        setSubmitted(true);
        const result = await owner.controller.write(() => skip ? TopicService.skipMessageAccumulate(request) : TopicService.resetConsumerOffset(request),
            'Offset change was not confirmed. Inspect Consumer progress before another operation.');
        setReview(null);
        if (!result) return;
        setReceipt(result);
        if (!owner.controller.isCurrent()) return;
        const observed = await owner.controller.read(async () => {
            const value = await ConsumerService.queryConsumerTopicDetail({ consumerGroup: group, scope: { mode: 'name_server' } });
            if (value.consumerGroup !== group) throw new InputError('Unexpected Consumer response');
            return { consumerGroup: value.consumerGroup, topics: value.topics.filter(item => item.topic === topic) };
        }, 'The operation receipt is retained, but progress could not be read. Inspect progress before another operation.');
        if (observed) setProgress(observed);
    };
    return <form className="ops-topic-action-form" onSubmit={event => {
        event.preventDefault();
        event.currentTarget.closest<HTMLElement>('[role="dialog"]')?.focus();
        void submit();
    }}>
        <TopicActionBody owner={owner} reveal={review ?? receipt}>
            <p>{t('{skip} Query scope: NameServer.', { skip: skip ? t('Skip accumulated messages by moving the selected group to the latest offset.') : t('Reset offsets for this Topic and the selected Consumer group.') })}</p>
            {groups === null && !owner.busy && <Button variant="outline" disabled={owner.contextChanged} onClick={() => void loadGroups()}>{t('Retry group read')}</Button>}
            {groups?.length === 0 && <PageState kind="empty" title={t('No Consumer groups returned for this Topic')} />}
            <fieldset disabled={disabled} className="ops-topic-fields">
                <label className="ops-topic-select"><span>{t('Consumer group')}</span><select value={group} onChange={event => setGroup(event.target.value)} required>
                    <option value="">{t('Select a group')}</option>{groups?.map(name => <option key={name}>{name}</option>)}
                </select></label>
                {!skip && <><Input label={t('Local date and time ({timeZone})', { timeZone: Intl.DateTimeFormat().resolvedOptions().timeZone })} type="datetime-local"
                    value={time} onChange={event => setTime(event.target.value)} required />
                    <label className="ops-topic-check"><input type="checkbox" checked={force} onChange={event => setForce(event.target.checked)} />{t('Force reset (allows moving offsets backwards)')}</label></>}
            </fieldset>
            {review && <section role="alert"><h3>{t('Confirm {skip}', { skip: skip ? t('skip accumulated messages') : t('offset reset') })}</h3>
                <TopicProperties rows={[[t('Topic'), review.topic], [t('Consumer group'), group], [t('Target offset'), skip ? t('Latest position') : new Date(review.resetTime).toLocaleString(getFormatLocale())],
                    ...(!skip ? [[t('Timestamp (ms)'), review.resetTime] as [string, number]] : []), [t('Force'), String(review.force)]]} />
                <p>{t('Changing offsets can skip messages or cause them to be consumed again.')}</p>
            </section>}
            {receipt && <section role="status" className="ops-topic-receipt"><h3>{receipt.success ? t('Offset change acknowledged') : t('Offset change not confirmed')}</h3>
                <p>{receipt.message}</p>{receipt.affectedQueues != null && <p>{t('Affected queues: {affectedQueues}', { affectedQueues: receipt.affectedQueues })}</p>}
                <p>{t('This result belongs to {topic} / {group}. Another operation requires a fresh review.', { topic, group })}</p></section>}
            {receipt && progress === null && !owner.busy && <PageState kind="partial" title={t('Operation receipt retained; progress unavailable')}
                description={owner.contextChanged ? t('The connection changed. Progress is not queried in another environment.') : t('The progress read did not complete. Inspect Consumer progress before another offset change.')} />}
            {progress !== null && <details open><summary>{t('Progress read after operation')}</summary><pre className="ops-topic-code" tabIndex={0}>{JSON.stringify(progress, null, 2)}</pre></details>}
        </TopicActionBody>
        <DialogFooter><Button variant="outline" disabled={owner.busy} onClick={onClose}>{t('Close')}</Button>
            {review && <Button variant="outline" disabled={owner.blocked} onClick={() => setReview(null)}>{t('Back to editing')}</Button>}
            <Button variant="danger" type="submit" disabled={owner.blocked || submitted || !group || !groups?.includes(group)}>
                {owner.state.operation === 'write' ? t('Applying…') : review ? (skip ? t('Confirm skip') : t('Confirm offset reset')) : t('Review offset change')}
            </Button>
        </DialogFooter>
    </form>;
}
