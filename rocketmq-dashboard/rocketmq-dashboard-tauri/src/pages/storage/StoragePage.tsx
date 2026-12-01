import { useTranslation } from '../../i18n';
import { useCallback, useEffect, useState, useSyncExternalStore } from 'react';
import { ArrowRight, CircleCheck, CircleHelp, CircleX } from 'lucide-react';
import { StorageService } from '../../services/storage.service';
import { HistoryService } from '../../services/history.service';
import { ConnectionStore } from '../../services/connection.store';
import { getConnectionSettings } from '../../services/connection.service';
import { useReadResource } from '../../hooks/useReadResource';
import { usePageRefresh } from '../../app/layout/pageToolbar';
import { useAppStore } from '../../stores/app.store';
import { Button } from '../../components/ui/LegacyButton';
import { PageState } from '../../components/layout/PageState';
import { DiagnosticSection } from './DiagnosticSection';
import { diagnosticBytes, diagnosticCount, diagnosticTime, observationAge } from './storageModel';
import './storage.css';

function Bytes({ value }: { value: number | null }) {
    const measurement = diagnosticBytes(value);
    return <span title={measurement.exact}>{measurement.display}</span>;
}

export const StoragePage = () => {
    const t = useTranslation();
    const storage = useReadResource(StorageService.status, 'Storage status could not be read.');
    const history = useReadResource(HistoryService.status, 'History collector status could not be read.');
    const settings = useSyncExternalStore(ConnectionStore.subscribe, ConnectionStore.getSnapshot, () => null);
    const connection = useReadResource(settings ? null : getConnectionSettings, 'Connection settings could not be read.');
    const { setActiveTab } = useAppStore();
    const [, updateClock] = useState(0);
    const now = Date.now();
    const [refreshedAt, setRefreshedAt] = useState<number | null>(null);
    const refresh = useCallback(() => { void storage.read(); void history.read(); if (!settings) void connection.read(); }, [storage.read, history.read, connection.read, settings]);
    useEffect(() => {
        const timer = window.setInterval(() => updateClock(value => value + 1), 15_000);
        return () => window.clearInterval(timer);
    }, []);
    useEffect(() => {
        if (!storage.pending && !history.pending && !storage.error && !history.error && storage.receivedAt !== null && history.receivedAt !== null) {
            setRefreshedAt(Math.min(storage.receivedAt, history.receivedAt));
        }
    }, [storage.pending, history.pending, storage.error, history.error, storage.receivedAt, history.receivedAt]);
    usePageRefresh({ refresh, pending: storage.pending || history.pending || connection.pending, refreshedAt });
    const status = storage.data;
    const collector = history.data;
    const age = observationAge(status?.checkedAtMs, now);
    const previous = Boolean(storage.error || age !== 'current');
    const available = status?.available === true;
    const HealthIcon = previous ? CircleHelp : available ? CircleCheck : CircleX;
    const endpoint = settings?.endpoints.find(endpoint => endpoint.endpointId === settings.currentNameserverId && endpoint.kind === 'name_server')?.address ?? settings?.nameserver.currentNamesrv;
    const collectorAge = observationAge(history.receivedAt, now);
    return <div className="ops-storage">
        {storage.pending && <PageState kind="loading" title={status ? t('Refreshing local diagnostics') : t('Reading local diagnostics')} />}
        {storage.error && <PageState kind="error" title={t('Storage diagnostics could not be refreshed')} description={storage.error + (status ? t(' The last successful observation is retained.') : '')}
            action={<Button variant="outline" disabled={storage.pending} onClick={() => { void storage.read(); }}>{t('Retry storage')}</Button>} />}
        {status && <>
            <section className="ops-storage-health" data-tone={previous ? 'warning' : !available ? 'danger' : status.error ? 'warning' : 'success'} aria-label={t('Local database availability')}>
                <HealthIcon aria-hidden="true" /><div><h2>{previous ? available ? t('Local database available at last check') : t('Local database unavailable at last check') : available ? t('Local database available') : t('Local database unavailable')}</h2>
                    <p>{t('{backend} / {mode} · Schema version {schemaVersion}', { backend: status.backend === 'sqlite' ? 'SQLite' : status.backend || t('Unknown backend'), mode: status.mode === 'singleNode' ? t('Single node') : status.mode || t('Unknown mode'), schemaVersion: diagnosticCount(status.schemaVersion) })}</p>
                </div>
            </section>
            {status.error && <PageState kind="error" title={t('Local database check reported an error')} description={status.error} />}
            {age === 'stale' && <PageState kind="stale" title={t('Older storage observation')} description={t('This check is at least one minute old. Refresh before relying on these values.')} />}
            {age === 'unknown' && <PageState kind="partial" title={t('Observation age is unknown')} description={t('The reported check time is unavailable or ahead of the local clock.')} />}
            <DiagnosticSection title={t('Storage')} rows={[
                [t('Allocated database pages'), <Bytes value={status.databaseBytes} />],
                [t('Reusable pages'), <Bytes value={status.reusableBytes} />],
                [t('Filesystem free space'), <Bytes value={status.diskFreeBytes} />],
            ]} note="Page allocation excludes WAL and filesystem overhead. An unmeasured value is not a zero or a disk-usage percentage." />
            <DiagnosticSection title={t('Activity')} rows={[
                [t('Observed since'), diagnosticTime(status.observedSinceMs)], [t('Last check'), diagnosticTime(status.checkedAtMs)],
                [t('Latest committed write'), diagnosticTime(status.lastWriteMs)],
            ]} note="Refreshing diagnostics does not create a write. The committed-write time comes from local storage activity." />
        </>}
        <DiagnosticSection title={t('History collector')} rows={collector ? [
            [t('Interval'), diagnosticCount(collector.intervalSeconds, 's')], [t('Retention'), diagnosticCount(collector.retentionDays, 'days')],
            [t('Last sample'), diagnosticTime(collector.lastSampleMs)], [t('Last write'), diagnosticTime(collector.lastWriteMs)],
        ] : undefined} note={<>
            {collector && !history.error && !collector.lastError && (collector.lastSampleMs === null ? t('No sample observed yet. ') : t('No collector error reported. '))}{t('These are local collector observations. The status does not identify the sampled environment.')}</>}>
            {history.pending && <PageState kind="loading" title={t('Reading collector status')} />}
            {history.error && <PageState kind="error" title={t('Collector status could not be refreshed')} description={history.error + (collector ? t(' Previously observed values remain above.') : '')}
                action={<Button variant="outline" disabled={history.pending} onClick={() => { void history.read(); }}>{t('Retry collector')}</Button>} />}
            {collector?.lastError && <PageState kind="partial" title={t('History collection reported an error')} description={collector.lastError} />}
            {collector && collectorAge === 'stale' && <PageState kind="stale" title={t('Older collector observation')} description={t('Refresh to read the current collector status.')} />}
        </DiagnosticSection>
        <DiagnosticSection title={t('Connection context')} rows={settings ? [
            [t('Environment'), <span className="ops-storage-value" tabIndex={(settings.environmentId?.length ?? 0) > 160 ? 0 : undefined}>{settings.environmentId ?? t('No environment selected')}</span>],
            ['NameServer', <span className="ops-storage-value ops-storage-address" tabIndex={(endpoint?.length ?? 0) > 160 ? 0 : undefined}>{endpoint || t('Not configured')}</span>],
            [t('Configuration revision'), diagnosticCount(settings.revision)],
        ] : undefined} note={<>{t('Database availability and saved connection settings do not establish Broker reachability.')}<div className="ops-storage-actions"><Button variant="ghost" icon={ArrowRight} onClick={() => setActiveTab('NameServer')}>{t('NameServer settings')}</Button><Button variant="ghost" icon={ArrowRight} onClick={() => setActiveTab('Cluster')}>{t('Open cluster')}</Button></div>
        </>}>
            {connection.pending && <PageState kind="loading" title={t('Reading connection context')} />}
            {connection.error && <PageState kind="error" title={t('Connection context unavailable')} description={connection.error} action={<Button variant="outline" onClick={() => { void connection.read(); }}>{t('Retry connection')}</Button>} />}
        </DiagnosticSection>
    </div>;
};
