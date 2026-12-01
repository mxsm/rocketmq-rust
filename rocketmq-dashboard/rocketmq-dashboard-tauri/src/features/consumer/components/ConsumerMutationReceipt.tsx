import { useTranslation } from '../../../i18n';
import type { ConsumerMutationResult } from '../types/consumer.types';
import { failedConsumerBrokers } from '../mutation';

export const ConsumerMutationReceipt = ({ result, onReviewFailed, disabled }: {
    result: ConsumerMutationResult; onReviewFailed: () => void; disabled: boolean;
}) => {
    const t = useTranslation();
    return <section aria-label={t('Consumer operation results')} className="space-y-3 rounded-xl border p-4">
        <p className="text-sm font-semibold">{result.consumerGroup}: {result.success ? t('Completed') : t('Review incomplete results')}</p>
        <div className="max-h-60 overflow-auto"><table className="w-full text-left text-sm">
            <thead><tr><th>{t('Target')}</th><th>{t('Operation')}</th><th>{t('Result')}</th></tr></thead>
            <tbody>{result.targets.map((target, index) => <tr key={`${target.kind}:${target.target}:${index}`}>
                <td className="p-2 font-mono">{target.target}</td><td>{target.kind}</td>
                <td className="p-2"><strong>{target.success ? t('Completed') : t('Not confirmed')}</strong>
                    <p>{target.message}</p>{target.errorCode && <code>{target.errorCode}</code>}</td>
            </tr>)}</tbody>
        </table></div>
        <p className="text-sm">{t('Completed changes remain applied. Refresh and review current state before submitting another operation.')}</p>
        {failedConsumerBrokers(result).length > 0 && <button type="button" disabled={disabled}
            className="rounded border px-3 py-2 text-sm" onClick={onReviewFailed}>{t('Refresh and review failed Brokers only')}</button>}
    </section>;
};
