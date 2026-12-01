import { t, useLocale } from '../../i18n';
import { Edit3, Trash2 } from 'lucide-react';
import { useMemo } from 'react';
import AppDataTable, { type AppDataTableColumn } from '../../components/AppDataTable';
import ConfirmDialog from '../../components/ConfirmDialog';
import StatusBadge from '../../components/StatusBadge';
import { Button } from '../../components/ui/Button';
import type { AclUserView } from '../../types/acl';

export interface AclUsersTableProps {
  rows: AclUserView[];
  total: number;
  page: number;
  pageSize: number;
  loading: boolean;
  error?: string | null;
  onRetry?: () => void;
  showPasswords: boolean;
  disabled: boolean;
  onPageChange: (page: number) => void;
  onEdit: (user: AclUserView) => void;
  onDelete: (username: string) => void;
}

export default function AclUsersTable({ rows, total, page, pageSize, loading, error, onRetry, showPasswords, disabled, onPageChange, onEdit, onDelete }: AclUsersTableProps) {
  const locale = useLocale();
  const columns = useMemo<AppDataTableColumn<AclUserView>[]>(() => [
    { id: 'username', header: t('Username'), cell: (row) => <div className="acl-primary-cell"><code>{row.username}</code><span>{t('access key')}</span></div> },
    { id: 'password', header: t('Password'), cell: (row) => <code>{row.password ? (showPasswords ? row.password : maskPassword()) : t('Unavailable')}</code> },
    { id: 'type', header: t('User Type'), cell: (row) => <StatusBadge status={userTypeLabel(row.userType)} tone={normalizeUserType(row.userType) === 'Super' ? 'warning' : 'neutral'} /> },
    { id: 'status', header: t('User Status'), cell: (row) => <StatusBadge status={t(normalizeUserStatus(row.userStatus))} tone={normalizeUserStatus(row.userStatus) === 'enable' ? 'success' : 'danger'} /> },
    { id: 'broker', header: 'Broker', cell: (row) => <div className="acl-primary-cell"><span>{row.brokerName || '-'}</span><code>{row.brokerAddr || '-'}</code></div> },
    {
      id: 'actions', header: t('Operation'), cell: (row) => <div className="acl-operation-row">
        <Button type="button" variant="secondary" className="acl-action-button" aria-label={t('Modify ACL user {username}', { username: row.username })} disabled={disabled} onClick={() => onEdit(row)}><Edit3 size={14} aria-hidden="true" /> {t('Modify')}</Button>
        <ConfirmDialog title={t('Delete ACL user')} description={t('Delete ACL user {username} from the selected broker target?', { username: row.username })} confirmLabel={t('Delete')} onConfirm={() => onDelete(row.username)}>
          <Button type="button" variant="destructive" className="acl-action-button" aria-label={t('Delete ACL user {username}', { username: row.username })} disabled={disabled}><Trash2 size={14} aria-hidden="true" /> {t('Delete')}</Button>
        </ConfirmDialog>
      </div>
    }
  ], [locale, disabled, onDelete, onEdit, showPasswords]);

  return <AppDataTable ariaLabel={t('ACL users')} rows={rows} columns={columns} getRowId={(row) => `${row.brokerAddr}:${row.username}`} page={page} pageSize={pageSize} total={total} onPageChange={onPageChange} loading={loading} error={error} onRetry={onRetry} retryLabel={t('Retry')} emptyTitle={t('No ACL users')} />;
}

function userTypeLabel(value?: string) {
  const normalized = normalizeUserType(value);
  return normalized === 'Normal' || normalized === 'Super' ? t(normalized) : normalized;
}

function maskPassword() { return '************'; }
function normalizeUserType(value?: string) {
  const normalized = (value || 'Normal').toLowerCase();
  if (normalized === 'super') return 'Super';
  if (normalized === 'normal') return 'Normal';
  return value || 'Normal';
}
function normalizeUserStatus(value?: string) { const normalized = (value || 'enable').toLowerCase(); return normalized.includes('disabled') || normalized === 'disable' ? 'disable' : 'enable'; }
