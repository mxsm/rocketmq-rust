import { InputError } from '../i18n/feedback';
import { getFormatLocale, useTranslation, translate } from '../i18n';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { Pencil, X } from 'lucide-react';
import { useAppStore, useNavigationState } from '../stores/app.store';
import { ConnectionStore } from '../services/connection.store';
import { ClusterService } from '../services/cluster.service';
import { useReadResource } from '../hooks/useReadResource';
import { usePageRefresh } from '../app/layout/pageToolbar';
import { useClusterCatalog } from '../features/cluster/hooks/useClusterCatalog';
import { brokerIdentity, brokerKey, brokerState, brokerRate, brokerTps, type BrokerIdentity } from '../features/cluster/brokerIdentity';
import { BrokerEntries } from '../features/cluster/components/BrokerEntries';
import { useBrokerConfigEditor } from '../features/cluster/brokerConfigEditorContext';
import type { ClusterBrokerCardItem } from '../features/cluster/types/cluster.types';
import { Button } from './ui/LegacyButton';
import { Input } from './ui/LegacyInput';
import { Tabs, TabsList, TabsTrigger, TabsContent } from './ui/tabs';
import { PageSection } from './layout/PageSection';
import { PageState } from './layout/PageState';
import { StatusBadge } from './layout/StatusBadge';
import '../features/cluster/cluster.css';

function BrokerStatus({ broker }: { broker: ClusterBrokerCardItem }) {
    const t = useTranslation();
    const state = brokerState(broker);
    return <StatusBadge tone={state === 'Active' ? 'success' : state === 'Unavailable' ? 'danger' : state === 'Inactive' ? 'warning' : 'neutral'}>{t(state)}</StatusBadge>;
}

const counterText = (broker: ClusterBrokerCardItem, value: number, keys: string[]) =>
    !broker.statusLoadError && keys.every(key => /^-?\d+$/.test(broker.rawStatus[key]?.trim() ?? '')) && Number.isFinite(value) ? value.toLocaleString(getFormatLocale()) : translate('Unknown');

export const ClusterView = () => {
    const t = useTranslation();
    const { navigation, setActiveTab } = useAppStore();
    const target = navigation.target?.kind === 'broker' ? navigation.target : null;
    const catalog = useClusterCatalog();
    const data = catalog.data;
    const [selectedCluster, setSelectedCluster] = useNavigationState('cluster', '');
    const [query, setQuery] = useNavigationState('brokerSearch', '');
    const [selection, setSelection] = useNavigationState<BrokerIdentity | null>('selectedBroker', null);
    const [detailMode, setDetailMode] = useNavigationState<'status' | 'config'>('brokerDetail', target?.detail === 'status' ? 'status' : 'config');
    const alive = useRef(false);
    useEffect(() => { alive.current = true; return () => { alive.current = false; }; }, []);
    const openEditor = useBrokerConfigEditor();
    const items = data?.items ?? [];
    const requested = selection ? items.find(item => brokerKey(item) === brokerKey(selection))
        : target ? items.find(item => item.address === target.address) : undefined;
    const cluster = selectedCluster || selection?.clusterName || requested?.clusterName || (target ? '' : data?.clusters[0]) || '';
    const clusterItems = useMemo(() => items.filter(item => item.clusterName === cluster)
        .sort((a, b) => a.brokerName.localeCompare(b.brokerName) || a.brokerId - b.brokerId), [data?.items, cluster]);
    const filtered = clusterItems.filter(item => (item.brokerName + ' ' + item.address).toLowerCase().includes(query.trim().toLowerCase()));
    const selected = selection || target ? requested : clusterItems[0];
    const selectedVisible = selected && filtered.some(item => brokerKey(item) === brokerKey(selected)) ? selected : null;
    const missing = Boolean((selection || target) && data && !catalog.pending && !catalog.error && !selected);
    useEffect(() => { if (!selection && selected) setSelection(brokerIdentity(selected)); }, [selection, selected]);
    const identity = selectedVisible ? brokerKey(selectedVisible) : '';
    const address = selectedVisible?.address ?? '';
    const loadDetail = useCallback(async () => {
        const result = await (detailMode === 'config' ? ClusterService.getClusterBrokerConfig({ brokerAddr: address })
            : ClusterService.getClusterBrokerStatus({ brokerAddr: address }));
        if (result.brokerAddr !== address) throw new InputError('Unexpected Broker response');
        return result;
    }, [identity, address, detailMode]);
    const details = useReadResource(selectedVisible ? loadDetail : null, detailMode === 'config' ? 'Broker configuration could not be read.' : 'Broker runtime could not be read.');
    const refresh = useCallback(() => { void catalog.refresh(); void details.read(); }, [catalog.refresh, details.read]);
    const observedAt = selectedVisible ? catalog.receivedAt !== null && details.receivedAt !== null
        ? Math.min(catalog.receivedAt, details.receivedAt) : null : catalog.receivedAt;
    const [refreshedAt, setRefreshedAt] = useState<number | null>(null);
    useEffect(() => {
        if (!catalog.pending && !details.pending && !catalog.error && !details.error) setRefreshedAt(observedAt);
    }, [catalog.pending, details.pending, catalog.error, details.error, observedAt]);
    usePageRefresh({ refresh, pending: catalog.pending || details.pending, refreshedAt });
    const editConfiguration = () => {
        if (!selectedVisible || detailMode !== 'config' || !details.data || details.error || details.pending) return;
        const revision = ConnectionStore.getSnapshot()?.revision;
        openEditor(selectedVisible, () => {
            if (alive.current && ConnectionStore.getSnapshot()?.revision === revision) void details.read();
        });
    };

    return <div className="ops-cluster">
        <section className="ops-cluster-filters" aria-label={t('Cluster filters')}>
            <label className="ops-cluster-select"><span>{t('Cluster')}</span><select value={cluster} disabled={!data?.clusters.length}
                onChange={event => {
                    const next = event.target.value; setSelectedCluster(next); setQuery('');
                    const first = items.find(item => item.clusterName === next);
                    setSelection(first ? brokerIdentity(first) : null);
                }}>
                {!cluster && <option value="">{catalog.pending ? t('Loading clusters…') : t('No cluster selected')}</option>}
                {cluster && !data?.clusters.includes(cluster) && <option value={cluster}>{t('{cluster} · unavailable', { cluster })}</option>}
                {(data?.clusters ?? []).map(name => <option key={name} value={name}>{name}</option>)}
            </select></label>
            <Input label={t('Filter Broker')} placeholder={t('Broker name or address')} value={query} onChange={event => setQuery(event.target.value)} />
            {query && <Button variant="ghost" icon={X} aria-label={t('Clear Broker filter')} onClick={() => setQuery('')}>{t('Clear')}</Button>}
        </section>
        {catalog.error && <PageState kind="error" title={data ? t('Cluster refresh failed') : t('Unable to load cluster data')} description={data
            ? t('{error} Showing the last successful catalog read.', { error: catalog.error }) : catalog.error}
            action={<Button variant="outline" disabled={catalog.pending} onClick={() => void catalog.refresh()}>{t('Retry catalog')}</Button>} />}
        {catalog.pending && <PageState kind="loading" title={data ? t('Refreshing cluster data') : t('Loading clusters and Brokers')} />}
        <dl className="ops-cluster-summary" aria-label={t('Selected cluster summary')}>
            <div><dd>{data ? data.clusters.length : '—'}</dd><dt>{t('Clusters')}</dt></div>
            <div><dd>{data ? clusterItems.length : '—'}</dd><dt>{t('Brokers')}</dt></div>
            <div><dd>{data ? clusterItems.filter(item => item.role.toUpperCase() === 'MASTER').length : '—'}</dd><dt>{t('Masters')}</dt></div>
            <div><dd>{data ? clusterItems.filter(item => item.role.toUpperCase() === 'SLAVE').length : '—'}</dd><dt>{t('Slaves')}</dt></div>
        </dl>
        {missing && <PageState kind="partial" title={t('Selected Broker is no longer available')}
            description={<>{t('{brokerName} is not in the current catalog. Select a Broker explicitly before viewing or editing another target.', { brokerName: selection?.brokerName ?? target?.address })}</>}
            action={<Button variant="outline" onClick={() => setActiveTab('Cluster')}>{t('Open cluster list')}</Button>} />}
        <PageSection title={t('Brokers')} description={t('Brokers in the selected cluster and their basic information.')}>
            <div className="ops-cluster-table-scroll" role="region" aria-label={t('Broker inventory')} tabIndex={0}>
                <table className="ops-cluster-broker-table"><thead><tr><th scope="col">{t('Broker name')}</th><th scope="col">{t('Role')}</th><th scope="col">{t('Address')}</th>
                    <th scope="col">{t('Status')}</th><th scope="col">{t('Produce + consume TPS')}</th><th scope="col">{t('Refreshed')}</th></tr></thead>
                    <tbody>{filtered.map(broker => <tr key={brokerKey(broker)} data-selected={selectedVisible && brokerKey(selectedVisible) === brokerKey(broker)}>
                        <th scope="row"><label className="ops-cluster-broker-choice"><input type="radio" name="cluster-broker"
                            checked={Boolean(selectedVisible && brokerKey(selectedVisible) === brokerKey(broker))}
                            onChange={() => setSelection(brokerIdentity(broker))} aria-label={t('Select {brokerName} at {address}', { brokerName: broker.brokerName, address: broker.address })} />
                            <strong>{broker.brokerName}</strong></label></th>
                        <td><StatusBadge tone={broker.role.toUpperCase() === 'MASTER' ? 'accent' : 'neutral'}>{broker.role || t('Unknown')}</StatusBadge></td>
                        <td><code>{broker.address}</code></td><td><BrokerStatus broker={broker} /></td>
                        <td className="ops-cluster-number">{brokerTps(broker)?.toFixed(2) ?? t('Unknown')}</td>
                        <td>{catalog.receivedAt ? new Date(catalog.receivedAt).toLocaleTimeString(getFormatLocale()) : t('Not read')}</td>
                    </tr>)}</tbody>
                </table>
            </div>
            {data && !filtered.length && <PageState kind="empty" title={query ? t('No Brokers match this filter') : t('No Brokers in this cluster')}
                description={query ? t('Clear the filter to return to the saved selection.') : t('Select another cluster or check the NameServer connection.')} />}
            <div className="ops-cluster-table-note"><span>{t('{length} shown{data} · Refreshed times are dashboard reads.', { length: filtered.length, data: data ? t(' / {length} in this cluster', { length: clusterItems.length }) : '' })}</span>
                {data && <span>{t('NameServer: {currentNamesrv} · VIP {useVipChannel} · TLS {useTls}', { currentNamesrv: data.currentNamesrv || t('Not selected'), useVipChannel: data.useVipChannel ? t('on') : t('off'), useTls: data.useTls ? t('on') : t('off') })}</span>}</div>
        </PageSection>
        {selectedVisible ? <PageSection title={t('Broker details')} description={t('Configuration and runtime information for the selected Broker.')}
            action={detailMode === 'config' && <Button icon={Pencil} onClick={editConfiguration}
                disabled={!details.data || Boolean(details.error) || details.pending || catalog.pending || Boolean(catalog.error)}>{t('Edit configuration')}</Button>}>
            <div className="ops-cluster-detail-identity"><h3>{selectedVisible.brokerName}</h3><BrokerStatus broker={selectedVisible} />
                <dl><div><dt>{t('Address')}</dt><dd>{selectedVisible.address}</dd></div><div><dt>{t('Role / ID')}</dt><dd>{selectedVisible.role || t('Unknown')} / {selectedVisible.brokerId}</dd></div>
                    <div><dt>{t('Version')}</dt><dd>{selectedVisible.version || t('Unknown')}</dd></div></dl>
            </div>
            {selectedVisible.statusLoadError && <PageState kind="partial" title={t('Broker runtime was unavailable')} description={selectedVisible.statusLoadError} />}
            <Tabs value={detailMode} onValueChange={value => setDetailMode(value === 'status' ? 'status' : 'config')}>
                <TabsList aria-label={t('Broker detail view')}><TabsTrigger value="status">{t('Runtime')}</TabsTrigger><TabsTrigger value="config">{t('Configuration')}</TabsTrigger></TabsList>
                {(['status', 'config'] as const).map(mode => <TabsContent key={mode} value={mode}>
                    {details.pending && <PageState kind="loading" title={t('Reading Broker {mode}', { mode: (mode === 'config' ? t('configuration') : t('runtime')) })} />}
                    {details.error && <PageState kind="error" title={t('Broker details could not be refreshed')} description={details.error}
                        action={<Button variant="outline" disabled={details.pending} onClick={() => void details.read()}>{t('Retry details')}</Button>} />}
                    {details.data && <><p className="ops-cluster-detail-note">{details.error || details.pending ? t('Last successful detail read: ') : t('Detail read: ')}
                        {details.receivedAt ? new Date(details.receivedAt).toLocaleTimeString(getFormatLocale()) : t('Not read')}{mode === 'config' ? t(' · Only changed configuration values are submitted.') : ''}</p>
                        {mode === 'status' && <><p className="ops-cluster-detail-note">{t('Catalog counters · {receivedAt}', { receivedAt: catalog.receivedAt ? new Date(catalog.receivedAt).toLocaleTimeString(getFormatLocale()) : t('Not read') })}</p><dl className="ops-cluster-counters">
                            {[
                                [t('Produce TPS'), brokerRate(selectedVisible, 'produce')?.toFixed(2) ?? t('Unknown')],
                                [t('Consume TPS'), brokerRate(selectedVisible, 'consume')?.toFixed(2) ?? t('Unknown')],
                                [t('Today produced'), counterText(selectedVisible, selectedVisible.todayProduce, ['msgPutTotalTodayMorning', 'msgPutTotalTodayNow'])],
                                [t('Today consumed'), counterText(selectedVisible, selectedVisible.todayConsume, ['msgGetTotalTodayMorning', 'msgGetTotalTodayNow'])],
                                [t('Yesterday produced'), counterText(selectedVisible, selectedVisible.yesterdayProduce, ['msgPutTotalYesterdayMorning', 'msgPutTotalTodayMorning'])],
                                [t('Yesterday consumed'), counterText(selectedVisible, selectedVisible.yesterdayConsume, ['msgGetTotalYesterdayMorning', 'msgGetTotalTodayMorning'])],
                            ].map(([name, value]) => <div key={name}><dt>{name}</dt><dd>{value}</dd></div>)}
                        </dl></>}
                        <BrokerEntries key={identity + ':' + mode} entries={details.data.entries} /></>}
                </TabsContent>)}
            </Tabs>
        </PageSection> : <PageState kind="empty" title={selected && query ? t('Selected Broker is outside the filter') : t('Select a Broker to inspect details')}
            description={selected && query ? t('Clear the filter to inspect the selected Broker, or explicitly select another row.') : t('Configuration edits always use the selected Broker identity.')} />}
    </div>;
};
