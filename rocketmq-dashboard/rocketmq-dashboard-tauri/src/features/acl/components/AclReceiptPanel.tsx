import type { MessageKey } from '../../../i18n/messages';
import { getFormatLocale, useTranslation } from '../../../i18n';
import { PageState } from '../../../components/layout/PageState';
import { StatusBadge } from '../../../components/layout/StatusBadge';
import type { AclReceipt, AclTarget } from '../aclActions';

export function AclTargetDetails({ target }: { target: AclTarget }) {
    const t = useTranslation();
    const rows: [MessageKey, string][] = [
        ['Broker', `${target.scope.clusterName} / ${target.scope.brokerName} · ${target.scope.brokerAddr}`],
        [target.kind.startsWith('user_') ? 'Username' : 'Subject', target.identity],
    ];
    if (target.userType) rows.push(['User type', target.userType]);
    if (target.userStatus) rows.push(['Status', target.userStatus]);
    if (target.policyType) rows.push(['Policy type', target.policyType]);
    if (target.resources) rows.push(['Resources', target.resources.join('\n')]);
    return <><dl className="ops-acl-properties">{rows.map(([label, value]) => <div key={label}><dt>{t(label)}</dt><dd><AclValue value={value} /></dd></div>)}</dl>
        {target.entries?.map((entry, index) => <section className="ops-acl-entry" key={index} aria-label={t('Policy change entry {index}', { index: index + 1 })}><dl className="ops-acl-properties">{([
            ['Resources', entry.resources.join('\n')], ['Actions', entry.actions.join(', ')], ['Source IPs', entry.sourceIps.join(', ') || t('Any source')], ['Decision', entry.decision],
        ] as const).map(([label, value]) => <div key={label}><dt>{t(label)}</dt><dd><AclValue value={value} /></dd></div>)}</dl></section>)}
    </>;
}

export function AclValue({ value }: { value: string }) {
    return <span className="ops-acl-value" tabIndex={value.length > 160 ? 0 : undefined}>{value}</span>;
}

const operationNames = {
    user_create: 'user create', user_update: 'user update', user_password: 'user password', user_delete: 'user delete',
    policy_create: 'policy create', policy_update: 'policy update', policy_delete: 'policy delete',
} as const;

export function AclReceiptPanel({ receipt }: { receipt: AclReceipt }) {
    const t = useTranslation();
    return <section className="ops-acl-receipt" aria-label={t('Latest ACL operation')}>
        {receipt.acknowledged && receipt.readBackAvailable ? <div role="status"><StatusBadge tone="success">{t('ACL change acknowledged')}</StatusBadge><p className="ops-acl-note">{t(receipt.message)}</p></div>
            : <PageState kind="partial" title={receipt.acknowledged ? t('ACL change acknowledged · read-back unavailable') : t('ACL outcome unconfirmed')} description={t(receipt.message)} />}
        <p className="ops-acl-note">{t('{value} · Environment {environmentId} · Revision {revision} · {value4}', { value: t(operationNames[receipt.target.kind]), environmentId: receipt.context.environmentId ?? t('Not configured'), revision: receipt.context.revision, value4: new Date(receipt.finishedAt).toLocaleString(getFormatLocale()) })}</p>
        <AclTargetDetails target={receipt.target} />
    </section>;
}
