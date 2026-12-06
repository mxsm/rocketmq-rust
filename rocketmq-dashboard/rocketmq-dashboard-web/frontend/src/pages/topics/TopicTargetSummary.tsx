import { t } from '../../i18n';
import { Tooltip, TooltipContent, TooltipProvider, TooltipTrigger } from '../../components/ui/Tooltip';

interface TopicTargetSummaryProps {
  clusters: string[];
  brokers: string[];
}

export default function TopicTargetSummary({ clusters, brokers }: TopicTargetSummaryProps) {
  const visibleClusters = clusters.filter((cluster) => cluster.trim().length > 0);
  const visibleBrokers = brokers.filter((broker) => broker.trim().length > 0);
  const clusterLabel = visibleClusters.join(', ') || t('No clusters');
  const brokerLabel = visibleBrokers.join(', ') || t('No brokers');

  return (
    <TooltipProvider delayDuration={0}>
      <Tooltip>
        <TooltipTrigger asChild>
          <span
            className="entity-name-cell"
            tabIndex={0}
            aria-label={t('Clusters: {clusterLabel}; Brokers: {brokerLabel}', { clusterLabel, brokerLabel })}
          >
            <span>{compactTargetLabel(visibleClusters, t('No clusters'))}</span>
            <small>{compactTargetLabel(visibleBrokers, t('No brokers'))}</small>
          </span>
        </TooltipTrigger>
        <TooltipContent>
          <div><strong>{t('Clusters:')}</strong> {clusterLabel}</div>
          <div><strong>{t('Brokers:')}</strong> {brokerLabel}</div>
        </TooltipContent>
      </Tooltip>
    </TooltipProvider>
  );
}

function compactTargetLabel(targets: string[], emptyLabel: string) {
  if (targets.length === 0) return emptyLabel;
  return targets.length === 1 ? targets[0] : `${targets[0]} +${targets.length - 1}`;
}
