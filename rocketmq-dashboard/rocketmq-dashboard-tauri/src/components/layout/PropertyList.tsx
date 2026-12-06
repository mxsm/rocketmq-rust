import type { ReactNode } from 'react';

export function PropertyList<K extends string>({ rows, getLabel, className, fallback }: {
    rows: readonly (readonly [K, ReactNode])[];
    getLabel?: (key: K) => string;
    className: string;
    fallback?: ReactNode;
}) {
    return <dl className={className}>{rows.map(([key, value]) => <div key={key}><dt>{getLabel ? getLabel(key) : key}</dt>
        <dd tabIndex={typeof value === 'string' && value.length > 200 ? 0 : undefined}>{value ?? fallback}</dd></div>)}</dl>;
}
