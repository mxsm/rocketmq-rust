import { useTranslation } from '../../i18n';
import type { MessageKey } from '../../i18n/messages';
import { useId, type ReactNode } from 'react';

export function DiagnosticSection({ title, rows, note, children }: { title: string; rows?: Array<[MessageKey, ReactNode]>; note?: ReactNode; children?: ReactNode }) {
    const id = useId();
    const t = useTranslation();
    return <section className="ops-storage-section" aria-labelledby={id}><h2 id={id}>{title}</h2>
        {rows && <dl>{rows.map(([label, value]) => <div key={label}><dt>{t(label)}</dt><dd>{value}</dd></div>)}</dl>}
        {children}
        {note && <div className="ops-storage-footnote">{note}</div>}
    </section>;
}
