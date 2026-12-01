import { useTranslation } from '../../../i18n';
import { ArrowRight, CircleCheck, CircleHelp, CircleAlert } from 'lucide-react';
import { Button } from '../../../components/ui/LegacyButton';
import { PageState } from '../../../components/layout/PageState';
import { StatusBadge } from '../../../components/layout/StatusBadge';
import { useAppStore } from '../../../stores/app.store';
import { brokerState, formatMetric, qualityDescription, throughputMetric } from '../brokers';
import type { DashboardData } from '../hooks/useDashboardData';
import type { OverviewMetric } from '../types/dashboard.types';
import { RegionNotice, formatObservation } from './RegionNotice';

const unknown: OverviewMetric = { value: null, quality: 'unknown' };

function Metric({ label, metric, unit, action, onClick, decimals = 0 }: {
    label: string; metric: OverviewMetric; unit: string; action: string; onClick: () => void; decimals?: number;
}) {
    return <article className="ops-dashboard-metric">
        <h2>{label}</h2>
        <strong>{formatMetric(metric.quality === 'unknown' ? null : metric.value, decimals)}</strong>
        <span>{unit}</span>{metric.quality !== 'complete' && <small>{qualityDescription(metric)}</small>}
        <Button variant="ghost" onClick={onClick}>{action}<ArrowRight aria-hidden="true" /></Button>
    </article>;
}

export function GlobalOverview({ overview, brokers }: Pick<DashboardData, 'overview' | 'brokers'>) {
    const t = useTranslation();
    const { setActiveTab, openConsumer } = useAppStore();
    const data = overview.data;
    const catalog = brokers.data;
    const items = catalog?.items ?? [];
    const active = items.filter(broker => brokerState(broker) === 'active').length;
    const failed = items.filter(broker => brokerState(broker) === 'unavailable').length;
    const unreported = items.filter(broker => brokerState(broker) === 'unknown').length;
    const inactive = items.filter(broker => brokerState(broker) === 'inactive').length;
    const unconfigured = data?.status === 'UNCONFIGURED';
    const allActive = items.length > 0 && active === items.length;
    const stale = Boolean(brokers.error && catalog);
    const tone = stale ? 'warning' : unconfigured || !catalog ? 'neutral' : allActive ? 'success' : 'warning';
    const Icon = tone === 'success' ? CircleCheck : tone === 'warning' ? CircleAlert : CircleHelp;
    const headline = unconfigured ? t('Connect a NameServer to get started')
        : !catalog ? t('Broker availability unknown')
        : !items.length ? t('No Brokers discovered')
        : t('{active} of {length} Brokers active', { active, length: items.length });
    const incomplete = data && [data.brokers, data.topics, data.consumerGroups, data.producerGroups, data.totalLag]
        .some(metric => metric.quality === 'unknown' || metric.quality === 'partial');
    const producer = data?.producerGroups ?? unknown;
    return <>
        <section className="ops-dashboard-health" aria-label={t('Cluster availability and data quality')}>
            <div className="ops-dashboard-health-row">
                <div className="ops-dashboard-health-title" data-tone={tone}>
                    <Icon aria-hidden="true" />
                    <div><h2>{headline}{stale && t(' · Previous observation')}</h2>
                        <p>{catalog && !unconfigured
                            ? t('{length} status reads succeeded · {failed} failed · {inactive} inactive · {unreported} activity unknown', { length: items.length - failed, failed, inactive, unreported })
                            : unconfigured ? t('Choose a connection to inspect the cluster and its message traffic.')
                            : brokers.pending ? t('Waiting for Broker status observations…') : t('Review the connection or retry the Broker status query.')}</p>
                        {data && <small>{t('Overview observed {observedAtMs}', { observedAtMs: formatObservation(data.observedAtMs) })}</small>}
                    </div>
                </div>
                <dl className="ops-dashboard-connection">
                    <div><dt>NameServer</dt><dd>{catalog?.currentNamesrv || t('Not observed')}</dd></div>
                    <div><dt>{t('Connection')}</dt><dd>{catalog ? t('VIP {useVipChannel} / TLS {useTls}', { useVipChannel: catalog.useVipChannel ? t('on') : t('off'), useTls: catalog.useTls ? t('on') : t('off') }) : t('Unknown')}</dd></div>
                </dl>
            </div>
            <RegionNotice state={brokers} label={t('Broker status')} />
            <RegionNotice state={overview} label={t('Overview')} />
            {unconfigured && <PageState kind="empty" title={t('No NameServer configured')}
                description={t('Save a NameServer endpoint to start reading cluster data.')}
                action={<Button onClick={() => setActiveTab('NameServer')}>{t('Configure connection')}</Button>} />}
            {data?.status === 'DOWN' && <PageState kind="error" title={t('Overview queries unavailable')}
                description={t('No overview metric could be obtained. Check the connection and Broker status.')}
                action={<Button variant="secondary" onClick={() => setActiveTab('NameServer')}>{t('Review connection')}</Button>} />}
            {incomplete && !unconfigured && data?.status !== 'DOWN' && <div className="ops-dashboard-partial" role="status">
                <CircleAlert aria-hidden="true" /><span><strong>{t('Partial data.')}</strong>{t(' Some metrics are incomplete or unavailable. Producer groups: {value}.', { value: formatMetric(producer.value) })}</span>
                <Button variant="ghost" onClick={() => setActiveTab('Producer')}>{t('Review producers')}<ArrowRight aria-hidden="true" /></Button>
            </div>}
            {data && !incomplete && <div className="ops-dashboard-quality">
                <StatusBadge tone={data.status === 'PARTIAL' ? 'warning' : 'neutral'}>{data.status === 'READY' ? t('Queries returned') : data.status}</StatusBadge>
                {!incomplete && <Button variant="ghost" onClick={() => setActiveTab('Producer')}>{t('Producer groups: {value}', { value: formatMetric(producer.value) })}</Button>}
            </div>}
        </section>
        <section className="ops-dashboard-metrics" aria-label={t('Operational metrics')}>
            <Metric label={t('Topics')} metric={data?.topics ?? unknown} unit={t('Total topics')} action={t('View topics')} onClick={() => setActiveTab('Topic')} />
            <Metric label={t('Consumer groups')} metric={data?.consumerGroups ?? unknown} unit={t('Total groups')} action={t('View consumers')} onClick={() => setActiveTab('Consumer')} />
            <Metric label={t('Current throughput')} metric={throughputMetric(catalog)} unit={t('Messages / sec · Produce + consume')} decimals={2} action={t('View Brokers')} onClick={() => setActiveTab('Cluster')} />
            <Metric label={t('Observed lag')} metric={data?.totalLag ?? unknown} unit={t('Messages behind')} action={t('Inspect backlog')} onClick={() => setActiveTab('Consumer')} />
        </section>
        {!!data?.laggingGroups.length && <div className="ops-dashboard-lagging" aria-label={t('Consumer groups with observed lag')}>
            <strong>{t('Groups to inspect')}</strong>
            {data.laggingGroups.map(group => <Button key={group} variant="secondary"
                onClick={() => openConsumer(group, 'progress', { mode: 'name_server' })}>{group}<ArrowRight aria-hidden="true" /></Button>)}
        </div>}
    </>;
}
