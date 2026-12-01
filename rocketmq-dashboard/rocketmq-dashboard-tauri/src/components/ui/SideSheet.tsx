import { useTranslation } from '../../i18n';
import React, { useEffect, useMemo, useState } from 'react';
import { Sheet, SheetContent, SheetTitle, SheetDescription, SheetClose } from './sheet';
import { PageState } from '../layout/PageState';
import { message } from '../../i18n/feedback';
import { showToast } from '../../i18n/toast';
import { Activity, Check, Copy, ListFilter, Search, Settings2, X } from 'lucide-react';

import { DETAIL_CATEGORIES, categorizeDetailKey } from './detailCategories';

type SheetType = 'Status' | 'Config' | null;

interface SideSheetProps {
  isOpen: boolean;
  onClose: () => void;
  title: string;
  data: Record<string, unknown>;
  type?: SheetType;
  actions?: React.ReactNode;
}

interface DetailEntry {
  key: string;
  value: string;
  category: ReturnType<typeof categorizeDetailKey>;
  valueType: 'boolean' | 'empty' | 'number' | 'text';
}

const getValueType = (value: string): DetailEntry['valueType'] => {
  const normalized = value.trim().toLowerCase();
  if (!normalized) {
    return 'empty';
  }

  if (normalized === 'true' || normalized === 'false') {
    return 'boolean';
  }

  if (!Number.isNaN(Number(normalized))) {
    return 'number';
  }

  return 'text';
};

const inferType = (title: string, explicitType?: SheetType): Exclude<SheetType, null> => {
  if (explicitType) {
    return explicitType;
  }

  return title.toLowerCase().startsWith('status') ? 'Status' : 'Config';
};

const extractBrokerLabel = (title: string) => {
  const match = title.match(/\[(.+?)]\[(.+?)]/);
  return match ? `${match[1]}-${match[2]}` : title;
};

export const SideSheet = ({ isOpen, onClose, title, data, type, actions }: SideSheetProps) => {
    const t = useTranslation();
  const [query, setQuery] = useState('');
  const [activeCategory, setActiveCategory] = useState('All');
  const [copiedKey, setCopiedKey] = useState('');

  useEffect(() => {
    if (isOpen) {
      setQuery('');
      setActiveCategory('All');
      setCopiedKey('');
    }
  }, [isOpen, title]);

  const sheetType = inferType(title, type);

  const entries = useMemo<DetailEntry[]>(
    () =>
      Object.entries(data).map(([key, value]) => {
        const stringValue = value == null ? '' : String(value);
        return {
          key,
          value: stringValue,
          category: categorizeDetailKey(key),
          valueType: getValueType(stringValue),
        };
      }),
    [data]
  );

  const brokerAddr = entries.find((entry) => entry.key.toLowerCase() === 'brokeraddr')?.value;
  const filledCount = entries.filter((entry) => entry.valueType !== 'empty').length;
  const booleanCount = entries.filter((entry) => entry.valueType === 'boolean').length;
  const numericCount = entries.filter((entry) => entry.valueType === 'number').length;

  const categorySummary = useMemo(
    () =>
      DETAIL_CATEGORIES.map((category) => ({
        name: category,
        count: category === 'All' ? entries.length : entries.filter((entry) => entry.category === category).length,
      })).filter((category) => category.name === 'All' || category.count > 0),
    [entries]
  );

  const filteredEntries = useMemo(() => {
    const normalizedQuery = query.trim().toLowerCase();

    return entries.filter((entry) => {
      const matchesCategory = activeCategory === 'All' || entry.category === activeCategory;
      const matchesQuery =
        !normalizedQuery ||
        entry.key.toLowerCase().includes(normalizedQuery) ||
        entry.value.toLowerCase().includes(normalizedQuery);

      return matchesCategory && matchesQuery;
    });
  }, [activeCategory, entries, query]);

  const handleCopy = async (key: string, value: string) => {
    try {
      await navigator.clipboard.writeText(value);
      setCopiedKey(key);

    } catch {
      showToast('error', message('Unable to copy details. Select and copy the value manually.'));
    }
  };

  const handleCopyAll = async () => {
    const content = entries.map((entry) => `${entry.key}=${entry.value}`).join('\n');
    await handleCopy('__all__', content);
  };

  const Icon = sheetType === 'Status' ? Activity : Settings2;

  return (
    <Sheet open={isOpen} onOpenChange={open => { if (!open) onClose(); }}>
      <SheetContent showCloseButton={false} className={`ops-sheet ops-detail-sheet is-${sheetType.toLowerCase()}`}>
            <header className="ops-detail-header">
              <div className="ops-detail-title-wrap">
                <span className="ops-detail-icon">
                  <Icon className="ops-detail-icon-svg" />
                </span>
                <div>
                  <span className="ops-detail-kicker">{t('{sheetType} Inspector', { sheetType: t(sheetType === 'Status' ? 'Status' : 'Config') })}</span>
                  <SheetTitle className="ops-sheet-title">{title}</SheetTitle>
                  <SheetDescription>{t('{brokerAddr}{title} · {length} entries · {filledCount} filled', { brokerAddr: brokerAddr ? `${brokerAddr} · ` : '', title: extractBrokerLabel(title), length: entries.length, filledCount })}</SheetDescription>
                </div>
              </div>
              <SheetClose asChild><button type="button" className="ops-icon-button ops-detail-close" aria-label={t('Close details')}>
                <X className="ops-detail-close-icon" />
              </button></SheetClose>
            </header>

            <section className="ops-detail-toolbar" aria-label={t('Detail filters')}>
              {actions}
              <label className="ops-detail-search">
                <Search className="ops-detail-search-icon" />
                <span className="sr-only">{t('Search detail entries')}</span>
                <input
                  value={query}
                  onChange={(event) => setQuery(event.target.value)}
                  placeholder={t('Search key or value')}
                />
              </label>
              <button type="button" className="ops-detail-tool-button" onClick={() => void handleCopyAll()}>
                {copiedKey === '__all__' ? <Check className="ops-button-icon" /> : <Copy className="ops-button-icon" />}{t('Copy all')}</button>
            </section>

            <section className="ops-detail-summary" aria-label={t('Detail summary')}>
              <div>
                <span>{t('Entries')}</span>
                <strong>{entries.length}</strong>
              </div>
              <div>
                <span>{t('Filled')}</span>
                <strong>{filledCount}</strong>
              </div>
              <div>
                <span>{t('Boolean')}</span>
                <strong>{booleanCount}</strong>
              </div>
              <div>
                <span>{t('Numeric')}</span>
                <strong>{numericCount}</strong>
              </div>
            </section>

            <div className="ops-detail-body">
              <nav className="ops-detail-categories" aria-label={t('Detail categories')}>
                <div className="ops-detail-category-title">
                  <ListFilter className="ops-button-icon" />{t('Categories')}</div>
                {categorySummary.map((category) => (
                  <button
                    type="button"
                    key={category.name}
                    onClick={() => setActiveCategory(category.name)}
                    aria-pressed={activeCategory === category.name}
                    className={activeCategory === category.name ? 'is-active' : undefined}
                  >
                    <span>{t(category.name)}</span>
                    <strong>{category.count}</strong>
                  </button>
                ))}
              </nav>

              <section className="ops-detail-list" aria-label={t('{sheetType} key value entries', { sheetType: t(sheetType === 'Status' ? 'Status' : 'Config') })}>
                <div className="ops-detail-list-head">
                  <span>{t('Key')}</span>
                  <span>{t('Value')}</span>
                  <span>{t('Action')}</span>
                </div>
                <div className="ops-detail-rows">
                  {filteredEntries.length ? (
                    filteredEntries.map((entry) => (
                      <article key={entry.key} className={`ops-detail-row is-${entry.valueType}`}>
                        <div className="ops-detail-key">
                          <strong>{entry.key}</strong>
                          <span>{t(entry.category)}</span>
                        </div>
                        <code className="ops-detail-value">{entry.value || t('Not set')}</code>
                        <button
                          type="button"
                          className="ops-icon-button ops-detail-copy"
                          onClick={() => void handleCopy(entry.key, entry.value)}
                          aria-label={t('Copy {key}', { key: entry.key })}
                        >
                          {copiedKey === entry.key ? <Check className="ops-button-icon" /> : <Copy className="ops-button-icon" />}
                        </button>
                      </article>
                    ))
                  ) : (
                    <PageState kind="empty" title={t('No matching entries')} description={t('Try another key, value, or category filter.')} />
                  )}
                </div>
              </section>
            </div>
      </SheetContent>
    </Sheet>
  );
};
