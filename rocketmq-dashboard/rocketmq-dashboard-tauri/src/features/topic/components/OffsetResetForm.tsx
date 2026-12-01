import { caughtFeedback, message, useFeedback } from '../../../i18n/feedback';
import { getFormatLocale, useTranslation } from '../../../i18n';
import { useEffect, useRef, useState } from 'react';
import { TopicService } from '../../../services/topic.service';
import { dashboardFeedback } from '../../../services/invoke';
import { ConsumerRequestGeneration } from '../../consumer/scope';
import { currentLocalMinute, offsetResetRequest } from '../offsetReset';
import type { ResetOffsetRequest, TopicMutationResult } from '../types/topic.types';

interface Props {
    topic: string;
    group: string;
    disabled?: boolean;
    readProgress: (request: ResetOffsetRequest) => Promise<unknown>;
}

// Parent keys this form by entity/scope. Accepted writes survive unmount, but their callbacks do not.
export function OffsetResetForm({ topic, group, disabled = false, readProgress }: Props) {
    const t = useTranslation();
    const [time, setTime] = useState(currentLocalMinute);
    const [force, setForce] = useState(false);
    const [confirmation, setConfirmation] = useState<ResetOffsetRequest | null>(null);
    const [receipt, setReceipt] = useState<TopicMutationResult | null>(null);
    const [progress, setProgress] = useState<unknown>(null);
    const [error, setError] = useFeedback();
    const [pending, setPending] = useState(false);
    const generation = useRef(new ConsumerRequestGeneration());
    const busy = useRef(false);
    useEffect(() => {
        generation.current.invalidate(); setConfirmation(null); setReceipt(null); setProgress(null); setError(''); setPending(false); busy.current = false;
        return () => generation.current.invalidate();
    }, [topic, group]);

    const review = () => {
        try { setConfirmation(offsetResetRequest(topic, group, time, force)); setError(''); }
        catch (error) { setError(caughtFeedback(error)); }
    };
    const submit = async () => {
        if (!confirmation || disabled || busy.current || confirmation.topic !== topic || confirmation.consumerGroupList[0] !== group) return;
        const request = confirmation;
        const current = generation.current.begin();
        busy.current = true; setPending(true); setError(''); setConfirmation(null);
        try {
            const result = await TopicService.resetConsumerOffset(request);
            if (!current()) return;
            setReceipt(result);
            try {
                const result = await readProgress(request);
                if (current()) setProgress(result);
            } catch {
                if (current()) setError(message('The reset receipt is retained, but progress could not be read. Refresh progress before another operation.'));
            }
        } catch (error) {
            if (current()) setError(dashboardFeedback(error, 'Offset reset was not confirmed. Inspect progress before manually retrying.'));
        } finally { if (current()) { busy.current = false; setPending(false); } }
    };
    return <section className="space-y-4 p-4" aria-label={t('Reset offset')}>
        <p>{t('Topic: ')}<strong>{topic || t('Select a Topic')}</strong>{t(' · Group: ')}<strong>{group || t('Select a group')}</strong></p>
        <label className="block">{t('Local date and time ({timeZone})', { timeZone: Intl.DateTimeFormat().resolvedOptions().timeZone })}<input className="block rounded border p-2 dark:bg-gray-900" type="datetime-local" value={time} disabled={pending || Boolean(receipt)} onChange={event => { setTime(event.target.value); setConfirmation(null); }} />
        </label>
        <label className="block"><input type="checkbox" checked={force} disabled={pending || Boolean(receipt)} onChange={event => { setForce(event.target.checked); setConfirmation(null); }} />{t(' Force reset (allows moving offsets backwards)')}</label>
        {error && <p role="alert" className="text-red-600">{error}</p>}
        {receipt && <div role="status"><strong>{receipt.success ? t('Reset acknowledged') : t('Reset not confirmed')}</strong><p>{receipt.message}</p></div>}
        {progress !== null && <details open><summary>{t('Progress read after reset')}</summary><pre className="max-h-52 overflow-auto">{JSON.stringify(progress, null, 2)}</pre></details>}
        {confirmation && <div className="rounded border border-amber-400 p-3" role="alert">
            <p>{t('Confirm Topic: {topic} · Group: {value}', { topic: confirmation.topic, value: confirmation.consumerGroupList[0] })}</p>
            <p>{t('Time: {value} · Timestamp: {resetTime} ms · Force: {force}', { value: new Date(confirmation.resetTime).toLocaleString(getFormatLocale()), resetTime: confirmation.resetTime, force: t(confirmation.force ? 'true' : 'false') })}</p>
            <button type="button" onClick={() => void submit()} disabled={pending || disabled}>{t('Confirm offset reset')}</button>
            <button type="button" className="ml-4" onClick={() => setConfirmation(null)}>{t('Cancel confirmation')}</button>
        </div>}
        {!confirmation && !receipt && <button type="button" disabled={pending || disabled || !topic || !group} onClick={review}>{pending ? t('Resetting and reading progress…') : t('Review offset reset')}</button>}
    </section>;
}
