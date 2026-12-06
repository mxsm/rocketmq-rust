import { t, useFeedback, useLocale } from '../i18n';
import { Pencil, Plus, Trash2 } from 'lucide-react';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { configApi } from '../api/config_api';
import { ApiClientError, userErrorMessage } from '../api/client';
import { monitorApi } from '../api/monitor_api';
import DataTable, { type DataTableColumn } from '../components/DataTable';
import ErrorState from '../components/ErrorState';
import LoadingState from '../components/LoadingState';
import MetricCard from '../components/MetricCard';
import PageHeader from '../components/PageHeader';
import RefreshButton from '../components/RefreshButton';
import { AlertDialog, AlertDialogAction, AlertDialogCancel, AlertDialogContent, AlertDialogDescription, AlertDialogTitle } from '../components/ui/AlertDialog';
import { Button } from '../components/ui/Button';
import type { ConsumerMonitorUpsertRequest, ConsumerMonitorView } from '../types/monitor';
import MonitorDialog from './monitor/MonitorDialog';
import { getConsumerMonitorMetrics } from './monitor/monitor-model';

interface MutationError {
  message: string;
  retry: () => void;
  retryLabel: string;
}

export default function MonitorPage() {
  const [rows, setRows] = useState<ConsumerMonitorView[]>([]);
  const [environmentId, setEnvironmentId] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [listError, setListError] = useFeedback<string | null>(null);
  const [mutationError, setMutationError] = useFeedback<MutationError | null>(null);
  const [dialogOpen, setDialogOpen] = useState(false);
  const [selectedRule, setSelectedRule] = useState<ConsumerMonitorView | null>(null);
  const [deleteTarget, setDeleteTarget] = useState<ConsumerMonitorView | null>(null);
  const [deleting, setDeleting] = useState(false);
  const listRequest = useRef(0);
  const mounted = useRef(true);

  useEffect(() => {
    mounted.current = true;
    return () => {
      mounted.current = false;
      listRequest.current += 1;
    };
  }, []);

  const load = useCallback(async () => {
    const request = ++listRequest.current;
    setLoading(true);
    setListError(null);
    try {
      const config = await configApi.getConfig();
      const nextRows = await monitorApi.listConsumerMonitors(config.environmentId);
      if (mounted.current && request === listRequest.current) {
        setEnvironmentId(config.environmentId);
        setRows(nextRows);
      }
    } catch (error) {
      if (mounted.current && request === listRequest.current) {
        setListError(() => userErrorMessage(error, t('Unable to load monitor rules.')));
      }
    } finally {
      if (mounted.current && request === listRequest.current) setLoading(false);
    }
  }, []);

  useEffect(() => { void load(); }, [load]);

  const refreshRule = useCallback(async (ruleEnvironmentId: string, consumerGroup: string) => {
    const request = ++listRequest.current;
    const config = await configApi.getConfig();
    if (config.environmentId !== ruleEnvironmentId) {
      throw ApiClientError.localized('MONITOR_ENVIRONMENT_CHANGED', 'The monitor environment changed. Refresh before retrying.');
    }
    const authoritativeRows = await monitorApi.listConsumerMonitors(ruleEnvironmentId);
    if (mounted.current && request === listRequest.current) {
      setEnvironmentId(config.environmentId);
      setRows(authoritativeRows);
    }
    return authoritativeRows.find((item) => item.consumerGroup === consumerGroup) ?? null;
  }, []);

  const saveRule = async (request: ConsumerMonitorUpsertRequest) => {
    if (!environmentId) throw ApiClientError.localized('MONITOR_ENVIRONMENT_UNAVAILABLE', 'No environment is available for monitor rules.');
    if (request.environmentId !== environmentId) throw ApiClientError.localized('MONITOR_ENVIRONMENT_CHANGED', 'The monitor rule environment changed. Refresh before retrying the save.');
    await monitorApi.saveConsumerMonitor(request);
    void load();
  };

  const deleteRule = async (rule: ConsumerMonitorView) => {
    setDeleting(true);
    setMutationError(null);
    try {
      await monitorApi.deleteConsumerMonitor(rule.environmentId, rule.consumerGroup, rule.revision);
      if (!mounted.current) return;
      setDeleteTarget(null);
      void load();
    } catch (error) {
      if (mounted.current) {
        setDeleteTarget(null);
        let retryRule: ConsumerMonitorView | null = rule;
        let message = () => mutationErrorMessage(error, t('Unable to delete the monitor rule.'));
        if (error instanceof ApiClientError && error.code === 'STORAGE_CONFLICT') {
          retryRule = null;
          try {
            retryRule = await refreshRule(rule.environmentId, rule.consumerGroup);
            message = () => retryRule
              ? t('{message} The current rule revision is loaded; review it and retry delete.', { message: error.displayMessage })
              : t('{message} The rule was already removed. Refresh before taking another action.', { message: error.displayMessage });
          } catch {
            message = () => t('{message} Refresh before retrying.', { message: error.displayMessage });
          }
        }
        setMutationError(() => ({
          message: message(),
          retry: () => {
            setMutationError(null);
            if (retryRule) setDeleteTarget(retryRule);
            else void load();
          },
          retryLabel: retryRule ? t('Review delete') : t('Refresh rules')
        }));
      }
    } finally {
      if (mounted.current) setDeleting(false);
    }
  };

  const metrics = useMemo(() => getConsumerMonitorMetrics(rows), [rows]);
  const locale = useLocale();
  const columns = useMemo<DataTableColumn<ConsumerMonitorView>[]>(() => [
    { id: 'consumerGroup', header: t('Group'), render: (row) => <code>{row.consumerGroup}</code> },
    { id: 'minCount', header: t('Min Count'), render: (row) => row.minCount },
    { id: 'maxDiffTotal', header: t('Max Diff Total'), render: (row) => row.maxDiffTotal },
    {
      id: 'actions', header: t('Actions'),
      render: (row) => (
        <div className="action-row">
          <Button type="button" variant="ghost" size="icon" aria-label={t('Edit rule for {consumerGroup}', { consumerGroup: row.consumerGroup })} onClick={() => {
            setSelectedRule(row);
            setDialogOpen(true);
          }}>
            <Pencil size={15} aria-hidden="true" />
          </Button>
          <Button type="button" variant="ghost" size="icon" aria-label={t('Delete rule for {consumerGroup}', { consumerGroup: row.consumerGroup })} onClick={() => setDeleteTarget(row)}>
            <Trash2 size={15} aria-hidden="true" />
          </Button>
        </div>
      )
    }
  ], [locale]);

  return (
    <>
      <PageHeader
        title={t('Monitor')}
        description={t('Persisted consumer-group threshold rules.')}
        actions={(
          <div className="action-row">
            <Button type="button" onClick={() => {
              setSelectedRule(null);
              setDialogOpen(true);
            }}>
              <Plus size={15} aria-hidden="true" /> {t('Create rule')}</Button>
            <RefreshButton onRefresh={() => void load()} />
          </div>
        )}
      />

      <div className="metric-grid entity-metrics">
        <MetricCard label={t('Rules')} value={metrics.ruleCount} detail={t('Persisted configurations')} />
        <MetricCard label={t('Min Count range')} value={metrics.minCountRange} detail={t('Across persisted rules')} accent="cyan" />
        <MetricCard label={t('Max Diff Total range')} value={metrics.maxDiffTotalRange} detail={t('Across persisted rules')} accent="amber" />
      </div>

      {mutationError ? <ErrorState message={mutationError.message} onRetry={mutationError.retry} retryLabel={mutationError.retryLabel} /> : null}
      {loading ? <LoadingState label={t('Loading monitor rules')} /> : null}
      {!loading && listError ? <ErrorState message={listError} onRetry={() => void load()} retryLabel={t('Retry monitor rules')} /> : null}
      {!loading && !listError ? (
        <DataTable rows={rows} columns={columns} getRowId={(row) => row.consumerGroup} searchPlaceholder={t('Filter monitor rules')} emptyTitle={t('No monitor rules')} />
      ) : null}

      <MonitorDialog
        open={dialogOpen}
        environmentId={environmentId ?? ''}
        rule={selectedRule}
        onOpenChange={setDialogOpen}
        onSubmit={saveRule}
        onConflict={async (consumerGroup) => {
          const authoritative = await refreshRule(environmentId ?? '', consumerGroup);
          if (authoritative) setSelectedRule(authoritative);
          return authoritative;
        }}
      />

      <AlertDialog open={Boolean(deleteTarget)} onOpenChange={(open) => {
        if (!open && !deleting) setDeleteTarget(null);
      }}>
        <AlertDialogContent>
          <AlertDialogTitle>{t('Delete rule?')}</AlertDialogTitle>
          <AlertDialogDescription>{t('Delete the persisted threshold rule for {group}? This does not delete consumer data.', { group: deleteTarget?.consumerGroup ?? t('this group') })}</AlertDialogDescription>
          <div className="ui-alert-dialog-actions">
            <AlertDialogCancel disabled={deleting}>{t('Cancel')}</AlertDialogCancel>
            <AlertDialogAction disabled={deleting} onClick={(event) => {
              event.preventDefault();
              if (deleteTarget) void deleteRule(deleteTarget);
            }}>
              {deleting ? t('Deleting') : t('Delete rule')}
            </AlertDialogAction>
          </div>
        </AlertDialogContent>
      </AlertDialog>
    </>
  );
}

function mutationErrorMessage(error: unknown, fallback: string) {
  if (error instanceof ApiClientError && error.code === 'STORAGE_CONFLICT') {
    return t('{message} The saved state changed elsewhere; refresh before retrying.', { message: error.displayMessage });
  }
  return userErrorMessage(error, fallback);
}
