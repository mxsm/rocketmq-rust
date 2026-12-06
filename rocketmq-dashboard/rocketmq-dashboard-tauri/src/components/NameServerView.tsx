import { message, useFeedback } from '../i18n/feedback';
import { getFormatLocale, useTranslation } from '../i18n';
import { useCallback, useMemo, useRef, useState } from 'react';
import { CheckCircle2, Info, Plus, Trash2 } from 'lucide-react';
import { useNameServer } from '../features/nameserver/hooks/useNameServer';
import { describeNameServerChange } from '../features/nameserver/nameServerController';
import { usePageRefresh } from '../app/layout/pageToolbar';
import { Button } from './ui/LegacyButton';
import { Input } from './ui/LegacyInput';
import { Toggle } from './ui/LegacyToggle';
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from './ui/dialog';
import { PageSection } from './layout/PageSection';
import { PageState } from './layout/PageState';
import { StatusBadge } from './layout/StatusBadge';
import '../features/nameserver/nameserver.css';

function Reachability({ alive, stale }: { alive?: boolean; stale: boolean }) {
    const t = useTranslation();
    if (alive === undefined) return <StatusBadge>{t('Not probed')}</StatusBadge>;
    return <StatusBadge tone={stale ? 'neutral' : alive ? 'success' : 'warning'}>
        {stale ? t('Previous: ') : ''}{alive ? t('Reachable') : t('Probe failed')}
    </StatusBadge>;
}

function AddressDetails({ address }: { address: string }) {
    const t = useTranslation();
    if (address.length <= 60) return null;
    return <details className="ops-nameserver-address-details"><summary>{t('View full address')}</summary><code>{address}</code></details>;
}

export const NameServerView = () => {
    const t = useTranslation();
    const state = useNameServer();
    const { settings, observation, pendingChange, refreshing, needsReview, loadError, changeError, failedChange, receipt, refresh, submit, dismissChangeError } = state;
    const [adding, setAdding] = useState(false);
    const [newAddress, setNewAddress] = useState('');
    const [addressError, setAddressError] = useFeedback();
    const [deleting, setDeleting] = useState<string | null>(null);
    const addTrigger = useRef<HTMLButtonElement>(null);
    const addressInput = useRef<HTMLInputElement>(null);
    const deleteTrigger = useRef<HTMLButtonElement | null>(null);
    const busy = pendingChange !== null;
    const blocked = busy || needsReview || !settings;
    const current = settings?.nameserver.currentNamesrv;
    const addresses = settings?.nameserver.namesrvAddrList ?? [];
    const currentProbe = observation?.servers.find(server => server.address === current);
    const openAdd = useCallback(() => { dismissChangeError(); setAddressError(''); setAdding(true); }, [dismissChangeError]);
    const actions = useMemo(() => <Button ref={addTrigger} icon={Plus} onClick={openAdd} disabled={busy || !settings}>{t('Add NameServer')}</Button>, [busy, settings, openAdd, t]);
    usePageRefresh({ refresh, pending: refreshing || busy, refreshedAt: observation?.receivedAt, actions });

    const reviewNotice = needsReview && <PageState kind="stale" title={t('Review changed connection settings')}
        description={t('Your draft is preserved. Reload the current configuration, review it, then submit the change again.')}
        action={<Button variant="outline" onClick={refresh} disabled={refreshing || busy}>{refreshing ? t('Reloading…') : t('Reload settings')}</Button>} />;
    const actionError = changeError && <PageState kind="error"
        title={failedChange && !adding && deleting === null ? describeNameServerChange(failedChange) : t('Change not completed')} description={changeError} />;

    return <div className="ops-nameserver">
        {reviewNotice}
        {loadError && <PageState kind="error" title={settings ? t('Refresh failed') : t('Could not load NameServer settings')}
            description={loadError} action={!needsReview && <Button variant="outline" onClick={refresh} disabled={refreshing || busy}>{t('Retry refresh')}</Button>} />}
        {!settings && !loadError && <PageState kind="loading" title={t('Loading NameServer settings')} />}
        {receipt && <div className="ops-nameserver-receipt" role="status"><CheckCircle2 aria-hidden="true" />
            <span>{receipt.message} <small>{t('Saved at revision {revision}.', { revision: receipt.revision })}</small></span>
        </div>}
        {!adding && deleting === null && changeError && <div className="ops-nameserver-failed">
            {actionError}
            {failedChange && <div className="ops-nameserver-error-actions">
                <Button variant="outline" disabled={blocked || refreshing} onClick={() => {
                    if (failedChange.kind === 'add') {
                        setNewAddress(failedChange.address);
                        setAdding(true);
                    } else if (failedChange.kind === 'delete') {
                        setDeleting(failedChange.address);
                    } else {
                        void submit(failedChange);
                    }
                }}>{failedChange.kind === 'add' || failedChange.kind === 'delete' ? t('Review change') : t('Retry change')}</Button>
                <Button variant="ghost" disabled={busy} onClick={dismissChangeError}>{t('Dismiss')}</Button>
            </div>}
        </div>}

        <section className="ops-nameserver-current" aria-label={t('Current NameServer selection')}>
            <div><span>{t('Current endpoint{needsReview}', { needsReview: needsReview ? t(' · review required') : '' })}</span>
                <div className="ops-nameserver-current-value"><strong>{current ?? t('Not selected')}</strong>
                    {current && <Reachability alive={currentProbe?.isAlive} stale={Boolean(loadError)} />}
                </div>
                {current && <AddressDetails address={current} />}
            </div>
            <div className="ops-nameserver-revision"><span>{t('Configuration revision')}</span><strong>{settings?.revision ?? '—'}</strong></div>
        </section>

        <PageSection title={t('NameServer endpoints')} description={t('Configure and switch between NameServer endpoints.')}>
            <div className="ops-nameserver-table-scroll" tabIndex={0} role="region" aria-label={t('NameServer endpoint table')}>
                <table className="ops-nameserver-table">
                    <thead><tr><th scope="col">{t('Address')}</th><th scope="col">{t('Role')}</th><th scope="col">{t('Reachability')}</th><th scope="col">{t('Actions')}</th></tr></thead>
                    <tbody>{addresses.map(address => {
                        const isCurrent = address === current;
                        const probe = observation?.servers.find(server => server.address === address);
                        return <tr key={address}>
                            <th scope="row"><span className="ops-nameserver-address">{address}</span><AddressDetails address={address} /></th>
                            <td><StatusBadge tone={isCurrent ? 'accent' : 'neutral'}>{isCurrent ? t('Current') : t('Saved')}</StatusBadge></td>
                            <td><Reachability alive={probe?.isAlive} stale={Boolean(loadError)} /></td>
                            <td>{isCurrent ? <span className="ops-nameserver-no-action" title={t('Select another endpoint before deleting this one.')}>—</span> :
                                <div className="ops-nameserver-row-actions">
                                    <Button variant="outline" disabled={blocked} aria-label={t('Use {address}', { address })} onClick={() => void submit({ kind: 'switch', address })}>{t('Use')}</Button>
                                    <Button variant="ghost" className="ops-nameserver-delete" icon={Trash2} disabled={blocked} aria-label={t('Delete {address}', { address })}
                                        onClick={event => { deleteTrigger.current = event.currentTarget; dismissChangeError(); setDeleting(address); }}>{t('Delete')}</Button>
                                </div>}</td>
                        </tr>;
                    })}</tbody>
                </table>
            </div>
            {settings && addresses.length === 0 && <PageState kind="empty" title={t('No NameServer endpoints')}
                description={t('Add an endpoint to connect this dashboard to a RocketMQ-Rust cluster.')} />}
            <p className="ops-nameserver-probe-note">{observation
                ? <>{loadError ? t('Previous probe results received') : t('Probe results received')} <time dateTime={new Date(observation.receivedAt).toISOString()}>{new Date(observation.receivedAt).toLocaleString(getFormatLocale())}</time>{t('. Refreshes every 5 seconds while idle.')}</>
                : t('No probe results for this configuration yet.')}{t(' Current indicates the selected route; a failed probe can also mean transport or authentication failed.')}</p>
        </PageSection>

        <PageSection title={t('Connection settings')} description={t('Transport options for RocketMQ admin requests.')}>
            <div className="ops-nameserver-settings">
                <div className="ops-nameserver-setting"><div><strong id="nameserver-vip-label">{t('VIP channel')}</strong>
                    <p id="nameserver-vip-help">{t('Use the alternative Broker request port. This does not change the NameServer port.')}</p></div>
                    <Toggle aria-labelledby="nameserver-vip-label" aria-describedby="nameserver-vip-help"
                        checked={settings?.nameserver.useVIPChannel ?? false} disabled={blocked}
                        onChange={enabled => void submit({ kind: 'vip', enabled })} />
                </div>
                <div className="ops-nameserver-setting"><div><strong id="nameserver-tls-label">TLS</strong>
                    <p id="nameserver-tls-help">{t('Use TLS for admin connections. Endpoints must support the configured TLS transport.')}</p></div>
                    <Toggle aria-labelledby="nameserver-tls-label" aria-describedby="nameserver-tls-help"
                        checked={settings?.nameserver.useTLS ?? false} disabled={blocked}
                        onChange={enabled => void submit({ kind: 'tls', enabled })} />
                </div>
                <div className="ops-nameserver-setting"><div><strong>{t('Credentials')}</strong><p>{t('Configured when starting the app. Secret values are never displayed.')}</p></div>
                    <StatusBadge>{settings ? settings.credentialsConfigured ? t('Configured') : t('Not configured') : t('Unknown')}</StatusBadge>
                </div>
            </div>
        </PageSection>
        <div className="ops-nameserver-note"><Info aria-hidden="true" /><span>{t('Changes apply to subsequent requests. Review again if the configuration changes.')}</span></div>
        {busy && <p className="ops-nameserver-pending" role="status">{t('Saving: {pendingChange}…', { pendingChange: describeNameServerChange(pendingChange) })}</p>}

        <Dialog open={adding} onOpenChange={open => { if (!busy) setAdding(open); }}>
            <DialogContent showCloseButton={!busy} onCloseAutoFocus={event => {
                // A revision change can replace the toolbar button while the dialog is open.
                event.preventDefault();
                addTrigger.current?.focus();
            }} onEscapeKeyDown={event => { if (busy) event.preventDefault(); }}
                onInteractOutside={event => { if (busy) event.preventDefault(); }}>
                <DialogHeader><DialogTitle>{t('Add NameServer')}</DialogTitle><DialogDescription>{t('Save a NameServer address or a semicolon-separated address group.')}</DialogDescription></DialogHeader>
                <form className="ops-nameserver-form" onSubmit={event => {
                    event.preventDefault();
                    addressInput.current?.focus();
                    if (!newAddress.trim()) { setAddressError(message('Enter a NameServer address.')); return; }
                    if (blocked) return;
                    void submit({ kind: 'add', address: newAddress.trim() }).then(saved => {
                        if (saved) { setNewAddress(''); setAdding(false); }
                    });
                }}>
                    <Input ref={addressInput} label={t('NameServer address')} placeholder="127.0.0.1:9876" autoComplete="off" value={newAddress}
                        error={addressError} readOnly={busy} onChange={event => { setNewAddress(event.target.value); setAddressError(''); }} />
                    <p className="ops-nameserver-form-revision">{t('Configuration revision {revision}', { revision: settings?.revision ?? '—' })}</p>
                    {reviewNotice}{actionError}
                    {loadError && <p role="alert">{loadError}</p>}
                    <DialogFooter><Button variant="outline" disabled={busy} onClick={() => setAdding(false)}>{t('Cancel')}</Button>
                        <Button type="submit" disabled={blocked}>{busy ? t('Saving…') : t('Add endpoint')}</Button></DialogFooter>
                </form>
            </DialogContent>
        </Dialog>
        <Dialog open={deleting !== null} onOpenChange={open => { if (!open && !busy) setDeleting(null); }}>
            <DialogContent showCloseButton={!busy} onCloseAutoFocus={event => {
                event.preventDefault();
                (deleteTrigger.current?.isConnected ? deleteTrigger.current : addTrigger.current)?.focus();
            }} onEscapeKeyDown={event => { if (busy) event.preventDefault(); }}
                onInteractOutside={event => { if (busy) event.preventDefault(); }}>
                <DialogHeader><DialogTitle>{t('Delete saved endpoint?')}</DialogTitle><DialogDescription>{t('This removes the address from this dashboard. It does not stop the NameServer.')}</DialogDescription></DialogHeader>
                <p className="ops-nameserver-address">{deleting}</p>
                {reviewNotice}{actionError}
                {deleting !== null && deleting === current && <PageState kind="partial" title={t('This endpoint is now selected')}
                    description={t('Select another endpoint before deleting this one.')} />}
                <DialogFooter><Button variant="outline" autoFocus disabled={busy} onClick={() => setDeleting(null)}>{t('Cancel')}</Button>
                    <Button variant="danger" disabled={blocked || deleting === current} onClick={event => {
                        // Keep focus inside the modal while every action is disabled.
                        event.currentTarget.closest<HTMLElement>('[role="dialog"]')?.focus();
                        if (deleting !== null) void submit({ kind: 'delete', address: deleting }).then(saved => { if (saved) setDeleting(null); });
                    }}>{busy ? t('Deleting…') : t('Delete endpoint')}</Button></DialogFooter>
            </DialogContent>
        </Dialog>
    </div>;
};
