import { useLocalizedSnapshot } from '../../../i18n/feedback';
import { useTranslation } from '../../../i18n';
import { useEffect, useMemo, useRef, useState, useSyncExternalStore } from 'react';
import { ConnectionStore } from '../../../services/connection.store';
import { Button } from '../../../components/ui/LegacyButton';
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '../../../components/ui/dialog';
import { Tabs, TabsList, TabsTrigger, TabsContent } from '../../../components/ui/tabs';
import { PageState } from '../../../components/layout/PageState';
import { BrokerEntries } from './BrokerEntries';
import { createBrokerConfigController } from '../brokerConfigController';
import type { BrokerIdentity } from '../brokerIdentity';

export function BrokerConfigEditor({ broker, revision, environmentId, onClose, onReturnFocus }: {
    broker: BrokerIdentity; revision: number; environmentId: string | null;
    onClose: () => void; onReturnFocus: () => void;
}) {
    const t = useTranslation();
    const settings = useSyncExternalStore(ConnectionStore.subscribe, ConnectionStore.getSnapshot, () => null);
    const controller = useMemo(() => createBrokerConfigController({ broker,
        isCurrent: () => {
            const current = ConnectionStore.getSnapshot();
            return current?.revision === revision && current.environmentId === environmentId;
        } }), [broker, revision, environmentId]);
    const state = useLocalizedSnapshot(controller);
    const [mode, setMode] = useState('fields');
    const bodyRef = useRef<HTMLDivElement>(null);
    const { original, text, pending, receipt, operation, error, requiresRead } = state;
    const busy = operation !== 'idle';
    const contextChanged = state.contextChanged || settings?.revision !== revision || settings.environmentId !== environmentId;
    const disabled = busy || contextChanged || requiresRead || !original;
    useEffect(() => {
        controller.start();
        void controller.refresh();
        return controller.stop;
    }, [controller]);
    useEffect(() => controller.observeContext(), [controller, settings?.revision, settings?.environmentId]);
    useEffect(() => {
        if (error || receipt || pending || contextChanged) bodyRef.current?.scrollTo({ top: 0 });
    }, [error, receipt, pending, contextChanged]);
    const draft = useMemo<Record<string, string> | null>(() => {
        try {
            const parsed: unknown = JSON.parse(text);
            return parsed && typeof parsed === 'object' && !Array.isArray(parsed)
                && Object.values(parsed).every(value => typeof value === 'string') ? parsed as Record<string, string> : null;
        } catch { return null; }
    }, [text]);
    const readBackMessage = receipt?.readBack === 'confirmed'
        ? t('Readback matches every submitted value.')
        : receipt?.readBack === 'different' ? t('Readback differs. Review the returned values before another change.')
            : t('Readback was unavailable. An acknowledged write is not retried. Read the current configuration before another change.');
    return <Dialog open onOpenChange={open => { if (!open && !busy) onClose(); }}>
        <DialogContent className="ops-broker-editor" showCloseButton={!busy}
            onCloseAutoFocus={event => { event.preventDefault(); onReturnFocus(); }}
            onEscapeKeyDown={event => { if (busy) event.preventDefault(); }}
            onInteractOutside={event => { if (busy) event.preventDefault(); }}>
            <DialogHeader><DialogTitle>{t('Edit Broker configuration')}</DialogTitle>
                <DialogDescription>{t('Only changed values are submitted to the selected Broker.')}</DialogDescription>
            </DialogHeader>
            <div className="ops-broker-editor-target"><strong>{broker.brokerName} [{broker.brokerId}]</strong>
                <span>{broker.clusterName} · {broker.address}</span><small>{t('Environment {environmentId} · Connection revision {revision}', { environmentId: environmentId ?? t('Not configured'), revision })}</small></div>
            <form className="ops-broker-editor-form" onSubmit={event => {
                event.preventDefault();
                event.currentTarget.closest<HTMLElement>('[role="dialog"]')?.focus();
                if (pending) void controller.submit(); else controller.review();
            }}>
                <div className="ops-broker-editor-body" ref={bodyRef}>
                    {contextChanged && <PageState kind="stale" title={t('Connection context changed')}
                        description={t('This dialog retains the original Broker and operation result. Close it and select a Broker in the current environment before editing again.')} />}
                    {error && <PageState kind="error" title={t('Configuration operation could not complete')} description={error} />}
                    {receipt && <section className="ops-broker-receipt" aria-label={t('Broker configuration receipt')} role="status">
                        <strong>{receipt.written ? t('Broker acknowledged the write.') : t('Write was not confirmed.')}</strong>
                        <p>{readBackMessage}</p><p>{t('Submitted keys: ')}<code>{receipt.changedKeys.join(', ')}</code></p>
                    </section>}
                    {operation === 'reading' && <PageState kind="loading" title={t('Reading current Broker configuration')} />}
                    {pending ? <section aria-label={t('Confirm Broker changes')} className="ops-broker-review">
                        <h3>{t('Review changes for {brokerName}', { brokerName: broker.brokerName })}</h3>
                        <p>{t('Only the following keys will be submitted to {address}.', { address: broker.address })}</p>
                        <div className="ops-cluster-table-scroll" role="region" aria-label={t('Configuration changes')} tabIndex={0}>
                            <table className="ops-broker-diff"><thead><tr><th scope="col">{t('Key')}</th><th scope="col">{t('Before')}</th><th scope="col">{t('After')}</th></tr></thead>
                                <tbody>{Object.entries(pending).map(([key, value]) => <tr key={key}><th scope="row">{key}</th>
                                    <td><code>{original?.[key] ?? t('(not set)')}</code></td><td><code>{value}</code></td></tr>)}</tbody>
                            </table>
                        </div>
                    </section> : original && <Tabs value={mode} onValueChange={setMode}>
                        <TabsList aria-label={t('Configuration editor mode')}><TabsTrigger value="fields">{t('Fields')}</TabsTrigger><TabsTrigger value="json">{t('JSON')}</TabsTrigger></TabsList>
                        <TabsContent value="fields">{draft ? <BrokerEntries entries={draft} disabled={disabled}
                            onChange={(key, value) => controller.setText(JSON.stringify({ ...draft, [key]: value }, null, 2))} />
                            : <PageState kind="error" title={t('Field view needs a JSON object of string values')} description={t('Correct the JSON in the JSON tab before continuing.')} />}</TabsContent>
                        <TabsContent value="json"><label className="ops-broker-json"><span>{t('Configuration JSON · string values')}</span>
                            <textarea aria-label={t('Broker configuration JSON')} value={text} readOnly={disabled} spellCheck={false}
                                onChange={event => controller.setText(event.target.value)} /></label>
                            <p className="ops-cluster-muted">{t('Add properties through JSON. Removing existing keys is not supported.')}</p>
                        </TabsContent>
                    </Tabs>}
                </div>
                <DialogFooter>
                    <Button variant="outline" disabled={busy} onClick={onClose}>{t('Close')}</Button>
                    {!pending && <Button variant="outline" disabled={busy || contextChanged} onClick={() => void controller.refresh()}>
                        {!requiresRead && original && text !== JSON.stringify(original, null, 2) ? t('Reload and discard draft') : t('Read current configuration')}</Button>}
                    {pending ? <><Button variant="outline" disabled={busy || contextChanged} onClick={controller.editAgain}>{t('Back to editing')}</Button>
                        <Button type="submit" disabled={disabled}>{operation === 'writing' ? t('Applying…') : t('Confirm and apply')}</Button></>
                        : <Button type="submit" disabled={disabled}>{t('Review changes')}</Button>}
                </DialogFooter>
            </form>
        </DialogContent>
    </Dialog>;
}
