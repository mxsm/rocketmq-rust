import { t, useLocale } from '../../i18n';
import { Edit3, Trash2 } from 'lucide-react';
import { useMemo } from 'react';
import AppDataTable, { type AppDataTableColumn } from '../../components/AppDataTable';
import ConfirmDialog from '../../components/ConfirmDialog';
import StatusBadge from '../../components/StatusBadge';
import { Button } from '../../components/ui/Button';
import type { AclPolicyRow } from './acl-model';

export interface AclPoliciesTableProps {
  rows: AclPolicyRow[];
  total: number;
  page: number;
  pageSize: number;
  loading: boolean;
  error?: string | null;
  onRetry?: () => void;
  disabled: boolean;
  onPageChange: (page: number) => void;
  onEdit: (policy: AclPolicyRow) => void;
  onDelete: (policy: AclPolicyRow) => void;
}

export default function AclPoliciesTable({ rows, total, page, pageSize, loading, error, onRetry, disabled, onPageChange, onEdit, onDelete }: AclPoliciesTableProps) {
  const locale = useLocale();
  const columns = useMemo<AppDataTableColumn<AclPolicyRow>[]>(() => [
    { id: 'subject', header: t('Username/Subject'), cell: (row) => <div className="acl-primary-cell"><code>{row.subject}</code><span>{row.brokerName || row.brokerAddr}</span></div> },
    { id: 'type', header: t('Policy Type'), cell: (row) => <StatusBadge status={row.policyType} /> },
    { id: 'resource', header: t('Resource Name'), cell: (row) => <code>{row.resource}</code> },
    { id: 'actions', header: t('Operation Type'), cell: (row) => <div className="acl-chip-row">{row.actions.length ? row.actions.map((action) => <span key={action}>{action}</span>) : <span>{t('None')}</span>}</div> },
    { id: 'sources', header: t('Source IP'), cell: (row) => <code>{row.sourceIps.join(', ') || '-'}</code> },
    { id: 'decision', header: t('Decision'), cell: (row) => <StatusBadge status={row.decision} tone={row.decision === 'Deny' ? 'danger' : 'success'} /> },
    { id: 'actions-menu', header: t('Operation'), cell: (row) => {
      const target = t('{subject} on {resource}', { subject: row.subject, resource: row.resource });
      return <div className="acl-operation-row">
        <Button type="button" variant="secondary" className="acl-action-button" aria-label={t('Modify ACL policy {target}', { target })} disabled={disabled} onClick={() => onEdit(row)}><Edit3 size={14} aria-hidden="true" /> {t('Modify')}</Button>
        {row.policyType === 'Custom' ? (
          <ConfirmDialog title={t('Delete ACL permission')} description={t('Delete ACL permission for {subject} on resource {resource}?', { subject: row.subject, resource: row.resource })} confirmLabel={t('Delete')} onConfirm={() => onDelete(row)}>
            <Button type="button" variant="destructive" className="acl-action-button" aria-label={t('Delete ACL policy {target}', { target })} disabled={disabled}><Trash2 size={14} aria-hidden="true" /> {t('Delete')}</Button>
          </ConfirmDialog>
        ) : (
          <Button type="button" variant="destructive" className="acl-action-button" aria-label={t('Delete ACL policy {target} unavailable: only Custom policies can be deleted', { target })} title={t('Only Custom ACL policies can be deleted.')} disabled><Trash2 size={14} aria-hidden="true" /> {t('Delete')}</Button>
        )}
      </div>;
    } }
  ], [locale, disabled, onDelete, onEdit]);

  return <AppDataTable ariaLabel={t('ACL policies')} rows={rows} columns={columns} getRowId={(row) => row.key} page={page} pageSize={pageSize} total={total} onPageChange={onPageChange} loading={loading} error={error} onRetry={onRetry} retryLabel={t('Retry')} emptyTitle={t('No ACL permissions')} />;
}
