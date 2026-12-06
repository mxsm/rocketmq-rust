import { getFormatLocale, t, useFeedback } from '../i18n';
import {
  Activity,
  CalendarDays,
  CircleAlert,
  Database,
  Info,
  Layers,
  RadioTower,
  Send,
  Server,
  TriangleAlert,
  Users
} from 'lucide-react';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { Link } from 'react-router-dom';
import { dashboardApi } from '../api/dashboard_api';
import { userErrorMessage } from '../api/client';
import EmptyState from '../components/EmptyState';
import ErrorState from '../components/ErrorState';
import HealthSignal from '../components/HealthSignal';
import LoadingState from '../components/LoadingState';
import MetricCard from '../components/MetricCard';
import PageHeader from '../components/PageHeader';
import RankingTable from '../components/RankingTable';
import RefreshButton from '../components/RefreshButton';
import StatusBadge from '../components/StatusBadge';
import TrendAreaChart, { type TrendSeries } from '../components/TrendAreaChart';
import { buttonVariants } from '../components/ui/Button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../components/ui/Card';
import type { DashboardHistorySeries, DashboardOverview, DashboardTopicCurrent } from '../types/dashboard';
import { buildDashboardAdvisories, formatDashboardMetric, sortTopTopics } from './dashboard/dashboard-model';

function today() {
  const now = new Date();
  const month = String(now.getMonth() + 1).padStart(2, '0');
  const day = String(now.getDate()).padStart(2, '0');
  return `${now.getFullYear()}-${month}-${day}`;
}

function historyPoints(series: DashboardHistorySeries | null) {
  return (
    series?.points.map((point) => ({
      time: new Date(point.timestamp).toLocaleTimeString(getFormatLocale(), { hour: '2-digit', minute: '2-digit' }),
      value: point.value
    })) ?? []
  );
}

function rejectionMessage(result: PromiseRejectedResult) {
  return userErrorMessage(result.reason, t('Dashboard data is unavailable.'));
}

export default function DashboardPage() {
  const [overview, setOverview] = useState<DashboardOverview | null>(null);
  const [topicCurrent, setTopicCurrent] = useState<DashboardTopicCurrent | null>(null);
  const [brokerHistory, setBrokerHistory] = useState<DashboardHistorySeries | null>(null);
  const [topicHistory, setTopicHistory] = useState<DashboardHistorySeries | null>(null);
  const [brokerHistoryError, setBrokerHistoryError] = useFeedback<string | null>(null);
  const [topicHistoryError, setTopicHistoryError] = useFeedback<string | null>(null);
  const [historyLoading, setHistoryLoading] = useState(true);
  const [historyDate, setHistoryDate] = useState(today);
  const [selectedTopic, setSelectedTopic] = useState('');
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useFeedback<string | null>(null);
  const hasCoreData = useRef(false);
  const latestRequest = useRef(0);

  const load = useCallback(async () => {
    const requestId = ++latestRequest.current;
    if (hasCoreData.current) setRefreshing(true);
    else setLoading(true);
    setError(null);
    setHistoryLoading(true);
    setBrokerHistory(null);
    setTopicHistory(null);
    setBrokerHistoryError(null);
    setTopicHistoryError(null);

    const [overviewResult, topicCurrentResult, brokerHistoryResult, topicHistoryResult] = await Promise.allSettled([
      dashboardApi.overview(),
      dashboardApi.topicCurrent(),
      dashboardApi.brokerHistory({ date: historyDate }),
      dashboardApi.topicHistory({ date: historyDate, topicName: selectedTopic || undefined })
    ]);

    if (requestId !== latestRequest.current) return;

    if (overviewResult.status === 'rejected') {
      setError(() => rejectionMessage(overviewResult));
      setHistoryLoading(false);
      setLoading(false);
      setRefreshing(false);
      return;
    }

    if (topicCurrentResult.status === 'rejected') {
      setError(() => rejectionMessage(topicCurrentResult));
      setHistoryLoading(false);
      setLoading(false);
      setRefreshing(false);
      return;
    }

    setOverview(overviewResult.value);
    setTopicCurrent(topicCurrentResult.value);
    hasCoreData.current = true;

    if (brokerHistoryResult.status === 'fulfilled') {
      setBrokerHistory(brokerHistoryResult.value);
      setBrokerHistoryError(null);
    } else {
      setBrokerHistory(null);
      setBrokerHistoryError(() => rejectionMessage(brokerHistoryResult));
    }

    if (topicHistoryResult.status === 'fulfilled') {
      setTopicHistory(topicHistoryResult.value);
      setTopicHistoryError(null);
    } else {
      setTopicHistory(null);
      setTopicHistoryError(() => rejectionMessage(topicHistoryResult));
    }

    setHistoryLoading(false);
    setLoading(false);
    setRefreshing(false);
  }, [historyDate, selectedTopic]);

  useEffect(() => {
    void load();
  }, [load]);

  const topTopics = useMemo(() => sortTopTopics(topicCurrent?.topTopics ?? []), [topicCurrent]);
  const advisories = overview ? buildDashboardAdvisories(overview) : [];

  if (loading) return <LoadingState label={t('Loading dashboard')} />;
  if (error) return <ErrorState message={error} onRetry={() => void load()} />;
  if (!overview || !topicCurrent) return <EmptyState title={t('Dashboard unavailable')} />;

  const brokerHistoryData = historyPoints(brokerHistory);
  const topicHistoryData = historyPoints(topicHistory);
  const topicRankingRows = topTopics.map((topic) => ({
    name: topic.topic,
    value: topic.totalMsg,
    detail: t('in {value1} / out {value2} TPS', { value1: formatDashboardMetric(topic.inTps), value2: formatDashboardMetric(topic.outTps) })
  }));

  return (
    <div className="operations-dashboard">
      <PageHeader
        title={t('Operations overview')}
        description={t('Live RocketMQ inventory, demand signals, and collection history in one operational workspace.')}
        actions={
          <>
            <label className="dashboard-date-field">
              <CalendarDays size={15} aria-hidden="true" />
              <span className="sr-only">{t('History date')}</span>
              <input
                aria-label={t('History date')}
                type="date"
                value={historyDate}
                onChange={(event) => {
                  setHistoryLoading(true);
                  setBrokerHistory(null);
                  setTopicHistory(null);
                  setHistoryDate(event.target.value);
                }}
              />
            </label>
            <RefreshButton refreshing={refreshing} onRefresh={() => void load()} />
          </>
        }
      />

      <Card className="dashboard-health-rail" aria-label={t('Cluster health summary')}>
        <HealthSignal
          icon={<Activity size={16} />}
          label={t('System')}
          value={overview.systemStatus}
          tone={overview.systemStatus.toUpperCase() === 'UP' ? 'success' : 'warning'}
        />
        <HealthSignal icon={<RadioTower size={16} />} label={t('Brokers')} value={String(overview.brokerCount)} tone={overview.brokerCount > 0 ? 'success' : 'danger'} />
        <HealthSignal icon={<Layers size={16} />} label={t('Backlog')} value={formatDashboardMetric(overview.messageBacklog)} tone={overview.messageBacklog > 0 ? 'warning' : 'success'} />
        <HealthSignal icon={<Database size={16} />} label={t('Topics')} value={String(overview.topicCount)} />
        <HealthSignal icon={<Server size={16} />} label="NameServer" value={overview.currentNamesrv ?? t('Not configured')} tone={overview.currentNamesrv ? 'success' : 'danger'} />
      </Card>

      <div className="metric-grid dashboard-metrics dashboard-metrics-flat">
        <MetricCard label={t('Brokers')} value={overview.brokerCount} detail={t('Visible broker instances')} icon={<RadioTower size={18} />} />
        <MetricCard label={t('Topics')} value={overview.topicCount} detail={t('Current route inventory')} icon={<Database size={18} />} accent="blue" />
        <MetricCard label={t('Consumers')} value={overview.consumerGroupCount} detail={t('Known consumer groups')} icon={<Users size={18} />} accent="pink" />
        <MetricCard label={t('Backlog')} value={formatDashboardMetric(overview.messageBacklog)} detail={t('Messages awaiting consumption')} icon={<Layers size={18} />} accent="amber" />
        <MetricCard label={t('Producers')} value={overview.producerCount} detail={t('Known producer groups')} icon={<Send size={18} />} accent="cyan" />
      </div>

      <div className="dashboard-main-grid">
        <Card className="dashboard-advisories">
          <CardHeader>
            <div>
              <CardTitle>{t('Action center')}</CardTitle>
              <CardDescription>{t('Evidence-based checks from the current API response.')}</CardDescription>
            </div>
            <StatusBadge status={advisories.length === 0 ? t('No active advisories') : t('{count} active', { count: advisories.length })} tone={advisories.length === 0 ? 'success' : 'warning'} />
          </CardHeader>
          <CardContent>
            {advisories.length === 0 ? (
              <EmptyState title={t('No active advisories')} detail={t('The available dashboard signals do not require action.')} />
            ) : (
              <div className="advisory-list">
                {advisories.map((advisory) => (
                  <article className={`advisory-item advisory-${advisory.tone}`} key={advisory.id}>
                    <span className="advisory-icon" aria-hidden="true">
                      {advisory.tone === 'warning' ? <TriangleAlert size={18} /> : advisory.tone === 'destructive' ? <CircleAlert size={18} /> : <Info size={18} />}
                    </span>
                    <div>
                      <strong>{advisory.title}</strong>
                      <p>{advisory.detail}</p>
                    </div>
                    <Link className={buttonVariants({ variant: 'outline', size: 'sm' })} to={advisory.target}>
                      {advisory.actionLabel}
                    </Link>
                  </article>
                ))}
              </div>
            )}
          </CardContent>
        </Card>

        <Card className="dashboard-ranking-card">
          <CardHeader>
            <div>
              <CardTitle>{t('Top topics')}</CardTitle>
              <CardDescription>{t('Ranked by currently reported total messages.')}</CardDescription>
            </div>
            <StatusBadge status={t('{count} observed', { count: topicCurrent.totalTopics })} />
          </CardHeader>
          <CardContent>
            <RankingTable
              rows={topicRankingRows}
              valueLabel={t('Messages')}
              emptyTitle={t('No topic ranking')}
              emptyDetail={t('Topic metrics are not available for the current cluster.')}
              formatValue={formatDashboardMetric}
            />
          </CardContent>
        </Card>
      </div>

      <div className="dashboard-history-grid">
        <HistoryCard
          title={t('Broker activity')}
          description={t('Collected broker count samples for the selected date.')}
          series={brokerHistory}
          error={brokerHistoryError}
          loading={historyLoading}
          errorTitle={t('Broker history unavailable')}
          data={brokerHistoryData}
          chartSeries={2}
          label={t('Broker count')}
        />

        <Card className="dashboard-history-card">
          <CardHeader>
            <div>
              <CardTitle>{t('Topic activity')}</CardTitle>
              <CardDescription>
                {selectedTopic ? t('Collected total message samples for the selected topic.') : t('Topic count collected across the cluster.')}
              </CardDescription>
            </div>
            <select
              className="dashboard-topic-select"
              aria-label={t('Topic history filter')}
              value={selectedTopic}
              onChange={(event) => {
                setHistoryLoading(true);
                setTopicHistory(null);
                setSelectedTopic(event.target.value);
              }}
            >
              <option value="">{t('All topics')}</option>
              {topTopics.map((topic) => (
                <option key={topic.topic} value={topic.topic}>{topic.topic}</option>
              ))}
            </select>
          </CardHeader>
          <CardContent>
            {historyLoading ? (
              <LoadingState label={t('Loading topic history')} />
            ) : topicHistoryError ? (
              <HistoryUnavailable title={t('Topic history unavailable')} detail={topicHistoryError} />
            ) : topicHistory?.collected ? (
              <TrendAreaChart
                data={topicHistoryData}
                series={1}
                label={selectedTopic ? t('Total messages') : t('Topic count')}
                emptyTitle={t('No topic samples')}
                emptyDetail={t('No collected topic points match these filters.')}
              />
            ) : (
              <EmptyState title={t('Topic history is warming up')} detail={t('The collector has not stored a sample for these filters yet.')} />
            )}
          </CardContent>
        </Card>
      </div>
    </div>
  );
}

interface HistoryCardProps {
  title: string;
  description: string;
  series: DashboardHistorySeries | null;
  error: string | null;
  loading: boolean;
  errorTitle: string;
  data: Array<{ time: string; value: number }>;
  chartSeries: TrendSeries;
  label: string;
}

function HistoryCard({ title, description, series, error, loading, errorTitle, data, chartSeries, label }: HistoryCardProps) {
  return (
    <Card className="dashboard-history-card">
      <CardHeader>
        <div>
          <CardTitle>{title}</CardTitle>
          <CardDescription>{description}</CardDescription>
        </div>
        <StatusBadge
          status={historyStatus(series, loading, error)}
          tone={loading ? undefined : error ? 'danger' : series?.health?.connectivity === 'unavailable' ? 'danger' : series?.collected ? 'success' : 'warning'}
        />
      </CardHeader>
      <CardContent>
        {loading ? (
          <LoadingState label={t('Loading {value}', { value: title.toLowerCase() })} />
        ) : error ? (
          <HistoryUnavailable title={errorTitle} detail={error} />
        ) : series?.collected ? (
          <TrendAreaChart
            data={data}
            series={chartSeries}
            label={label}
            emptyTitle={t('No samples')}
            emptyDetail={t('No collected points match the selected date.')}
          />
        ) : (
          <EmptyState title={t('{title} is warming up', { title })} detail={t('The collector has not stored a sample for this date yet.')} />
        )}
      </CardContent>
    </Card>
  );
}

function historyStatus(series: DashboardHistorySeries | null, loading: boolean, error: string | null) {
  if (loading) return t('Loading');
  if (error) return t('Unavailable');
  if (series?.health) {
    return series.health.connectivity === 'available'
      ? `${series.health.backend} · ${series.health.role}`
      : t('{backend} · unavailable', { backend: series.health.backend });
  }
  return series?.collected ? t('Collected') : t('Warming up');
}

function HistoryUnavailable({ title, detail }: { title: string; detail: string }) {
  return (
    <div className="history-unavailable" role="status" aria-label={title} aria-live="polite">
      <Activity size={22} aria-hidden="true" />
      <strong>{title}</strong>
      <span>{detail}</span>
    </div>
  );
}
