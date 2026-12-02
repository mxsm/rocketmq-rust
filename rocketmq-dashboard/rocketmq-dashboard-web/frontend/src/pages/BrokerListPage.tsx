import { t, useFeedback } from '../i18n';
import { ExternalLink, Gauge, Layers3, RadioTower, ScanSearch, ShieldCheck } from 'lucide-react';
import { useEffect, useMemo, useRef, useState, type MouseEvent } from 'react';
import { Link } from 'react-router-dom';
import { brokerApi } from '../api/broker_api';
import { userErrorMessage } from '../api/client';
import AppDataTable, { type AppDataTableColumn } from '../components/AppDataTable';
import EntitySheet from '../components/EntitySheet';
import ErrorState from '../components/ErrorState';
import LoadingState from '../components/LoadingState';
import MetricCard from '../components/MetricCard';
import PageHeader from '../components/PageHeader';
import QueryToolbar from '../components/QueryToolbar';
import RefreshButton from '../components/RefreshButton';
import StatusBadge from '../components/StatusBadge';
import { Button } from '../components/ui/Button';
import type { BrokerInfo, BrokerListView } from '../types/broker';
import BrokerDetailContent from './brokers/BrokerDetailContent';

const PAGE_SIZE = 10;

export default function BrokerListPage() {
  const [data, setData] = useState<BrokerListView | null>(null);
  const [search, setSearch] = useState('');
  const [cluster, setCluster] = useState('all');
  const [role, setRole] = useState('all');
  const [page, setPage] = useState(1);
  const [selectedBroker, setSelectedBroker] = useState<BrokerInfo | null>(null);
  const detailTriggerRef = useRef<HTMLElement | null>(null);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useFeedback<string | null>(null);
  const requestRef = useRef(0);
  const mountedRef = useRef(false);

  const load = async () => {
    const requestId = ++requestRef.current;
    if (data) setRefreshing(true);
    else setLoading(true);
    setError(null);
    try {
      const nextData = await brokerApi.list();
      if (mountedRef.current && requestId === requestRef.current) setData(nextData);
    } catch (requestError) {
      if (mountedRef.current && requestId === requestRef.current) {
        setError(() => userErrorMessage(requestError, t('Unable to load brokers.')));
      }
    } finally {
      if (mountedRef.current && requestId === requestRef.current) {
        setLoading(false);
        setRefreshing(false);
      }
    }
  };

  useEffect(() => {
    mountedRef.current = true;
    void load();
    return () => {
      mountedRef.current = false;
      requestRef.current += 1;
    };
  }, []);

  const brokers = data?.items ?? [];
  const clusters = useMemo(() => Array.from(new Set(brokers.map((broker) => broker.clusterName))).filter(Boolean).sort(), [brokers]);
  const roles = useMemo(() => Array.from(new Set(brokers.map((broker) => broker.role))).filter(Boolean).sort(), [brokers]);
  const combinedTps = useMemo(
    () => Number(brokers.reduce((total, broker) => total + broker.produceTps + broker.consumeTps, 0).toFixed(2)),
    [brokers]
  );
  const filteredRows = useMemo(() => {
    const normalizedSearch = search.trim().toLowerCase();
    return brokers.filter((broker) => {
      if (cluster !== 'all' && broker.clusterName !== cluster) return false;
      if (role !== 'all' && broker.role !== role) return false;
      if (!normalizedSearch) return true;
      return `${broker.brokerName} ${broker.address} ${broker.clusterName} ${broker.version} ${broker.role}`
        .toLowerCase()
        .includes(normalizedSearch);
    });
  }, [brokers, cluster, role, search]);

  const pageCount = Math.max(1, Math.ceil(filteredRows.length / PAGE_SIZE));
  const currentPage = Math.min(page, pageCount);
  const visibleRows = filteredRows.slice((currentPage - 1) * PAGE_SIZE, currentPage * PAGE_SIZE);

  const updateFilter = (setter: (value: string) => void) => (value: string) => {
    setter(value);
    setPage(1);
  };

  const openDetails = (broker: BrokerInfo, origin?: HTMLElement) => {
    if (origin) detailTriggerRef.current = origin;
    setSelectedBroker(broker);
  };
  const stopRowActivation = (event: MouseEvent) => event.stopPropagation();

  const columns: AppDataTableColumn<BrokerInfo>[] = [
    {
      id: 'broker',
      header: 'Broker',
      width: '210px',
      cell: (broker) => (
        <div className="broker-name-cell">
          <strong>{broker.brokerName}</strong>
          <Link
            to={`/brokers/${encodeURIComponent(broker.brokerName)}`}
            aria-label={t('View {brokerName}', { brokerName: broker.brokerName })}
            onClick={stopRowActivation}
          >{t('Full page')} <ExternalLink size={12} aria-hidden="true" />
          </Link>
        </div>
      )
    },
    { id: 'cluster', header: t('Cluster'), width: '150px', cell: (broker) => broker.clusterName },
    { id: 'role', header: t('Role'), width: '120px', cell: (broker) => <StatusBadge status={broker.role} tone={broker.role.toUpperCase().includes('MASTER') ? 'success' : 'info'} /> },
    { id: 'address', header: t('Address'), width: '190px', cell: (broker) => <code>{broker.address}</code> },
    { id: 'version', header: t('Version'), width: '120px', cell: (broker) => broker.version || '—' },
    { id: 'produce', header: t('Produce TPS'), width: '120px', align: 'right', cell: (broker) => broker.produceTps.toFixed(2) },
    { id: 'consume', header: t('Consume TPS'), width: '120px', align: 'right', cell: (broker) => broker.consumeTps.toFixed(2) },
    {
      id: 'actions',
      header: t('Actions'),
      width: '90px',
      align: 'right',
      cell: (broker) => (
        <Button
          type="button"
          variant="outline"
          size="icon"
          aria-label={t('Inspect {brokerName}', { brokerName: broker.brokerName })}
          onClick={(event) => { event.stopPropagation(); openDetails(broker, event.currentTarget); }}
        >
          <ScanSearch size={15} aria-hidden="true" />
        </Button>
      )
    }
  ];

  if (loading) return <LoadingState label={t('Loading brokers')} />;
  if (error) return <ErrorState message={error} onRetry={() => void load()} />;

  return (
    <div className="cluster-inventory-page">
      <PageHeader
        title={t('Cluster inventory')}
        description={t('Filter broker topology, compare traffic evidence, and inspect runtime or configuration without leaving the list.')}
        actions={<RefreshButton refreshing={refreshing} onRefresh={() => void load()} />}
      />

      <div className="metric-grid cluster-metrics">
        <MetricCard label={t('Clusters')} value={clusters.length} detail={t('Unique cluster names')} icon={<Layers3 size={18} />} />
        <MetricCard label={t('Brokers')} value={brokers.length} detail={t('Visible broker entries')} icon={<RadioTower size={18} />} accent="blue" />
        <MetricCard label={t('Roles')} value={roles.length} detail={t('Distinct reported roles')} icon={<ShieldCheck size={18} />} accent="pink" />
        <MetricCard label={t('Combined TPS')} value={combinedTps} detail={t('Produce plus consume')} icon={<Gauge size={18} />} accent="cyan" />
      </div>

      <section className="cluster-table-card" data-surface="panel">
        <QueryToolbar
          searchValue={search}
          searchPlaceholder={t('Filter brokers')}
          onSearchChange={updateFilter(setSearch)}
          onReset={() => { setSearch(''); setCluster('all'); setRole('all'); setPage(1); }}
        >
          <label className="native-filter-field">
            <span>{t('Cluster')}</span>
            <select aria-label={t('Cluster filter')} value={cluster} onChange={(event) => updateFilter(setCluster)(event.target.value)}>
              <option value="all">{t('All clusters')}</option>
              {clusters.map((clusterName) => <option key={clusterName} value={clusterName}>{clusterName}</option>)}
            </select>
          </label>
          <label className="native-filter-field">
            <span>{t('Role')}</span>
            <select aria-label={t('Role filter')} value={role} onChange={(event) => updateFilter(setRole)(event.target.value)}>
              <option value="all">{t('All roles')}</option>
              {roles.map((roleName) => <option key={roleName} value={roleName}>{roleName}</option>)}
            </select>
          </label>
        </QueryToolbar>
        <AppDataTable
          ariaLabel={t('Broker inventory')}
          rows={visibleRows}
          columns={columns}
          getRowId={(broker) => `${broker.brokerName}-${broker.brokerId}-${broker.address}`}
          page={currentPage}
          pageSize={PAGE_SIZE}
          total={filteredRows.length}
          onPageChange={setPage}
          onRowActivate={openDetails}
          emptyTitle={t('No brokers match')}
          emptyDetail={t('Adjust the search, cluster, or role filters.')}
        />
      </section>

      <EntitySheet
        open={selectedBroker !== null}
        title={selectedBroker?.brokerName ?? t('Broker details')}
        description={selectedBroker ? `${selectedBroker.clusterName} · ${selectedBroker.address}` : undefined}
        restoreFocusRef={detailTriggerRef}
        onOpenChange={(open) => { if (!open) setSelectedBroker(null); }}
      >
        {selectedBroker ? <BrokerDetailContent brokerName={selectedBroker.brokerName} broker={selectedBroker} /> : null}
      </EntitySheet>
    </div>
  );
}
