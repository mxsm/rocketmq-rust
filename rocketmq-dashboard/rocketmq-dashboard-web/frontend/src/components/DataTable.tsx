import { t } from '../i18n';
import { RefreshCw, Search } from 'lucide-react';
import type { ReactNode } from 'react';
import { useMemo, useState } from 'react';
import EmptyState from './EmptyState';

export interface DataTableColumn<T> {
  id: string;
  header: string;
  render: (row: T) => ReactNode;
  width?: string;
}

interface DataTableProps<T> {
  rows: T[];
  columns: DataTableColumn<T>[];
  getRowId: (row: T) => string;
  searchPlaceholder?: string;
  emptyTitle?: string;
  onRefresh?: () => void;
}

const pageSize = 10;

export default function DataTable<T>({
  rows,
  columns,
  getRowId,
  searchPlaceholder = t('Search'),
  emptyTitle = t('No rows'),
  onRefresh
}: DataTableProps<T>) {
  const [query, setQuery] = useState('');
  const [page, setPage] = useState(1);

  const filteredRows = useMemo(() => {
    const normalized = query.trim().toLowerCase();
    if (!normalized) {
      return rows;
    }
    return rows.filter((row) => JSON.stringify(row).toLowerCase().includes(normalized));
  }, [query, rows]);

  const pageCount = Math.max(1, Math.ceil(filteredRows.length / pageSize));
  const currentPage = Math.min(page, pageCount);
  const visibleRows = filteredRows.slice((currentPage - 1) * pageSize, currentPage * pageSize);

  return (
    <section className="table-shell" data-surface="panel">
      <div className="table-toolbar">
        <label className="search-box">
          <Search size={16} aria-hidden="true" />
          <input
            value={query}
            placeholder={searchPlaceholder}
            onChange={(event) => {
              setQuery(event.target.value);
              setPage(1);
            }}
          />
        </label>
        {onRefresh ? (
          <button type="button" className="icon-button" onClick={onRefresh} title={t('Refresh')}>
            <RefreshCw size={16} aria-hidden="true" />
          </button>
        ) : null}
      </div>
      <div className="table-scroll">
        <table>
          <thead>
            <tr>
              {columns.map((column) => (
                <th key={column.id} style={{ width: column.width }}>
                  {column.header}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {visibleRows.map((row) => (
              <tr key={getRowId(row)}>
                {columns.map((column) => (
                  <td key={column.id}>{column.render(row)}</td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {visibleRows.length === 0 ? <EmptyState title={emptyTitle} /> : null}
      <div className="table-footer">
        <span>
          {t('{rows} rows / page {page} of {pages}', { rows: filteredRows.length, page: currentPage, pages: pageCount })}
        </span>
        <div className="pagination">
          <button type="button" className="button button-secondary" disabled={currentPage <= 1} onClick={() => setPage(currentPage - 1)}>{t('Previous')}</button>
          <button
            type="button"
            className="button button-secondary"
            disabled={currentPage >= pageCount}
            onClick={() => setPage(currentPage + 1)}
          >{t('Next')}</button>
        </div>
      </div>
    </section>
  );
}
