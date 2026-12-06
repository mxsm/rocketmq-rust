import { displayFeedback, message } from '../../../i18n/feedback';
import { getFormatLocale, useTranslation } from '../../../i18n';
import { Download } from 'lucide-react';
import { showToast } from '../../../i18n/toast';
import { PageSection } from '../../../components/layout/PageSection';
import { PageState } from '../../../components/layout/PageState';
import { Button } from '../../../components/ui/LegacyButton';
import { dlqReceiptCsv, dlqReceiptRows, type DlqReceipt } from '../receipts';
import { downloadDlqCsv } from '../download';
import { visibleMessageText } from '../../message/messageModel';

export function DlqReceiptPanel({ receipt, review, canReview }: { receipt: DlqReceipt | null; review: () => void; canReview: boolean }) {
    const t = useTranslation();
    const rows = receipt ? dlqReceiptRows(receipt) : [];
    const succeeded = rows.filter(row => row.outcome === 'success').length;
    const failed = rows.filter(row => row.outcome === 'failed').length;
    const unknown = rows.length - succeeded - failed;
    return <PageSection title={t('Resend results')} description={receipt
        ? t('{succeeded} succeeded · {failed} failed · {unknown} unknown. This batch is not atomic; no automatic retry is performed.', { succeeded, failed, unknown })
        : t('Completed results remain available during this session when you change pages or connections.')}
        action={receipt && <div className="ops-message-actions"><Button variant="outline" disabled={!canReview} onClick={review}>{t('Review failed targets')}</Button>
            <Button variant="outline" icon={Download} onClick={() => { downloadDlqCsv({ fileName: 'dlq-resend-results.csv', mimeType: 'text/csv;charset=utf-8', content: dlqReceiptCsv(receipt) }); showToast('success', message('Results download requested')); }}>{t('Export results')}</Button></div>}>
        {!receipt ? <PageState kind="empty" title={t('No resend results yet')} /> : <>
            <p className="ops-message-note">{t('Environment {environmentId} · Revision {revision} · Completed {value} · Elapsed {value4} s', { environmentId: receipt.environmentId ?? t('Not configured'), revision: receipt.revision, value: new Date(receipt.completedAt).toLocaleString(getFormatLocale()), value4: ((receipt.completedAt - receipt.startedAt) / 1000).toFixed(1) })}</p>
            {unknown > 0 && <PageState kind="partial" title={t('Some outcomes are unknown')} description={t('A missing, conflicting or unconfirmed response does not prove that consumption failed. Check the Consumer before another attempt; unknown targets are excluded from failed-target selection.')} />}
            {receipt.error && <p role="alert" className="ops-message-note">{displayFeedback(receipt.error)}</p>}
            <div className="ops-message-scroll" role="region" aria-label={t('Per-message resend results')} tabIndex={0}><table><thead><tr>{[t('DLQ request ID'), t('Result'), t('Consumer / Client'), t('Original message'), t('Message')].map(label => <th scope="col" key={label}>{label}</th>)}</tr></thead>
                <tbody>{rows.map(({ request, result, outcome }) => <tr key={request.consumerGroup + ':' + request.messageId}>
                    <th scope="row"><ReceiptValue value={request.messageId} /></th><td className="ops-dlq-result"><span className="ops-dlq-outcome" data-outcome={outcome}>{outcome === 'success' ? t('Succeeded') : outcome === 'failed' ? t('Failed') : t('Unknown')}</span><small>{result?.consumeResult || t('Not confirmed')}</small></td>
                    <td><ReceiptValue value={request.consumerGroup} /><small><ReceiptValue value={request.clientId || t('Selected by Broker')} /></small></td>
                    <td><ReceiptValue value={result?.topic || t('Not reported')} /><small><ReceiptValue value={result?.msgId || t('Not reported')} /></small></td>
                    <td><ReceiptValue value={result?.message || t('No unambiguous result for this target.')} /><small><ReceiptValue value={result?.remark || ''} /></small></td>
                </tr>)}</tbody></table></div>
            <p className="ops-message-note">{t('Review selects only confirmed failed targets visible in the current group and environment. Selection does not send messages.')}</p>
            {receipt.response && <details className="ops-dlq-reported"><summary>{t('Reported response ({length} items)', { length: receipt.response.items.length })}</summary>
                <p className="ops-message-note">{t('Backend totals: {total} requested · {successCount} success · {failureCount} failure. Per-target confirmation above also checks identity and consume outcome.', { total: receipt.response.total, successCount: receipt.response.successCount, failureCount: receipt.response.failureCount })}</p>
                <pre tabIndex={0}>{visibleMessageText(JSON.stringify(receipt.response.items.map(({ requestMessageId, consumerGroup, topic, msgId, success, consumeResult, message, remark }) =>
                    ({ requestMessageId, consumerGroup, topic, msgId, success, consumeResult, message, remark })), null, 2))}</pre>
            </details>}
        </>}
    </PageSection>;
}

function ReceiptValue({ value }: { value: string }) {
    return <span className="ops-dlq-value" tabIndex={value.length > 120 ? 0 : undefined}>{visibleMessageText(value)}</span>;
}
