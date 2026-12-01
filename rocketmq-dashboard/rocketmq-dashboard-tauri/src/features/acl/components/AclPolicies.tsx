import { useTranslation } from '../../../i18n';
import { useState } from 'react';
import { Pencil, Trash2 } from 'lucide-react';
import { caughtFeedback, message } from '../../../i18n/feedback';
import { showToast } from '../../../i18n/toast';
import { Button } from '../../../components/ui/LegacyButton';
import { PageState } from '../../../components/layout/PageState';
import { StatusBadge } from '../../../components/layout/StatusBadge';
import { useAclActions } from '../aclActionContext';
import { policyDeleteRequest, policyIdentity } from '../policies';
import type { AclContext } from '../aclActions';
import type { AclPolicy, AclScope } from '../types';
import { AclValue } from './AclReceiptPanel';

const identity = (policy: AclPolicy) => JSON.stringify([policy.subject, policy.policyType]);

export function AclPolicies({ scope, context, policies, disabled, showEmpty }: { scope: AclScope; context: AclContext; policies: AclPolicy[]; disabled: boolean; showEmpty: boolean }) {
    const t = useTranslation();
    const [selectedKey, setSelectedKey] = useState('');
    const selected = policies.find(policy => identity(policy) === selectedKey) ?? null;
    const { open } = useAclActions();
    return <div className="ops-acl-split">
        <div className="ops-acl-directory"><div className="ops-acl-scroll" role="region" aria-label={t('Broker ACL policies')} tabIndex={0}>
            <table><thead><tr><th scope="col">{t('Subject')}</th><th scope="col">{t('Policy type')}</th><th scope="col">{t('Resources')}</th></tr></thead><tbody>
                {policies.map((policy, index) => <tr key={`${identity(policy)}:${index}`} data-selected={policy === selected}><th scope="row"><button className="ops-acl-choice" aria-pressed={policy === selected} onClick={() => setSelectedKey(identity(policy))}><span>{policy.subject || t('Unknown subject')}</span></button></th>
                    <td>{policy.policyType || t('Unknown')}</td><td>{policy.entries.length}</td></tr>)}
            </tbody></table>
            {showEmpty && !policies.length && <PageState kind="empty" title={t('No matching policies')} description={t('Change the filter or create a resource policy.')} />}
        </div></div>
        <section className="ops-acl-detail" aria-label={t('Policy details')}><header className="ops-section-header"><h2>{t('Policy details')}</h2>
            {selected && <Button icon={Pencil} disabled={disabled} onClick={() => open({ kind: 'policy_update', policy: selected }, scope, context)}>{t('Edit entries')}</Button>}
        </header>{selected ? <><dl className="ops-acl-properties"><div><dt>{t('Subject')}</dt><dd><AclValue value={selected.subject || t('Unknown')} /></dd></div><div><dt>{t('Policy type')}</dt><dd>{selected.policyType || t('Unknown')}</dd></div></dl>
            <AclPolicyResources scope={scope} context={context} policies={[selected]} disabled={disabled} />
        </> : <PageState kind="empty" title={t('Select a policy')} description={t('Inspect resource permissions and source IP restrictions.')} />}</section>
    </div>;
}

export function AclPolicyResources({ scope, context, policies, disabled }: { scope: AclScope; context: AclContext; policies: AclPolicy[]; disabled: boolean }) {
    const t = useTranslation();
    const { open } = useAclActions();
    return <div className="ops-acl-scroll ops-acl-resource-table" role="region" aria-label={t('Resource policy entries')} tabIndex={0}>
        <table><thead><tr>{[t('Subject / type'), t('Resource'), t('Actions'), t('Source IPs'), t('Decision'), t('Actions')].map((label, index) => <th key={index} scope="col">{label}</th>)}</tr></thead>
            <tbody>{policies.flatMap((policy, policyIndex) => policy.entries.map((entry, index) => <tr key={`${policyIdentity(policy, entry)}:${policyIndex}:${index}`}>
                <td><AclValue value={policy.subject || t('Unknown subject')} /><span className="ops-acl-note">{policy.policyType || t('Unknown type')}</span></td>
                <td><AclValue value={entry.resource || t('Unknown resource')} /></td><td><AclValue value={entry.actions.join(', ') || t('Not reported')} /></td><td><AclValue value={entry.sourceIps.join(', ') || t('Any source')} /></td>
                <td><StatusBadge tone={entry.decision?.toLowerCase() === 'allow' ? 'success' : entry.decision?.toLowerCase() === 'deny' ? 'danger' : 'neutral'}>{entry.decision || t('Unknown')}</StatusBadge></td>
                <td><div className="ops-acl-row-actions"><Button variant="ghost" icon={Pencil} className="ops-button-icon-only" aria-label={t('Edit policy {subject} {policyType}', { subject: policy.subject ?? '', policyType: policy.policyType ?? '' })} disabled={disabled} onClick={() => open({ kind: 'policy_update', policy }, scope, context)} />
                    <Button variant="ghost" icon={Trash2} className="ops-button-icon-only" aria-label={t('Delete resource {resource} from {subject} {policyType}', { resource: entry.resource ?? '', subject: policy.subject ?? '', policyType: policy.policyType ?? '' })} disabled={disabled} onClick={() => {
                        try { open({ kind: 'policy_delete', request: policyDeleteRequest(scope, policy, entry) }, scope, context); }
                        catch (error) { showToast('error', caughtFeedback(error, message('The resource identity is incomplete.'))); }
                    }} /></div></td>
            </tr>))}</tbody>
        </table>
        {!policies.some(policy => policy.entries.length) && <PageState kind="empty" title={t('No resource entries returned')} />}
    </div>;
}
