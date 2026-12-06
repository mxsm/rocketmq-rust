import { caughtFeedback, message, useFeedback } from '../../../i18n/feedback';
import { useTranslation } from '../../../i18n';
import { useState } from 'react';
import { Button } from '../../../components/ui/LegacyButton';
import { Input } from '../../../components/ui/LegacyInput';
import { PageState } from '../../../components/layout/PageState';
import { buildAclUserChange, newAclUserDraft, type AclUserDraft } from '../userDraft';
import type { AclWrite } from '../aclActions';
import type { AclScope, AclUser } from '../types';

export function AclUserForm({ scope, user, passwordOnly, disabled, onReview }: {
    scope: AclScope; user: AclUser | null; passwordOnly: boolean; disabled: boolean; onReview: (write: AclWrite) => void;
}) {
    const t = useTranslation();
    const [draft, setDraft] = useState(() => newAclUserDraft(user));
    const [error, setError] = useFeedback();
    return <form className="ops-acl-form" onSubmit={event => {
        event.preventDefault();
        if (disabled) return;
        try { onReview({ kind: user ? 'user_update' : 'user_create', request: buildAclUserChange(scope, draft, user) }); }
        catch (error) { setError(caughtFeedback(error, message('Check the user fields.'))); }
    }}>
        {error && <PageState kind="error" title={t('Check the user fields')} description={error} />}
        <fieldset disabled={disabled} className="ops-acl-fields">
            <Input label={t('Username')} autoComplete="off" readOnly={Boolean(user)} value={draft.username} onChange={event => setDraft({ ...draft, username: event.target.value })} />
            <Input label={t('New password')} type="password" autoComplete="new-password" value={draft.password} onChange={event => setDraft({ ...draft, password: event.target.value })} />
            <p className="ops-acl-note">{t('Saved passwords are never loaded. {user}', { user: user ? t('This Broker API requires a new password with every user update.') : t('New Broker ACL users are enabled.') })}</p>
            <div className="ops-acl-form-grid">
                <label className="ops-acl-select">{t('User type')}<select disabled={passwordOnly} value={draft.userType} onChange={event => setDraft({ ...draft, userType: event.target.value as AclUserDraft['userType'] })}>
                    <option value="" disabled>{t('Choose a user type')}</option><option value="normal">{t('Normal')}</option><option value="super">{t('Super')}</option>
                </select></label>
                {user && <label className="ops-acl-select">{t('Status')}<select disabled={passwordOnly} value={draft.userStatus} onChange={event => setDraft({ ...draft, userStatus: event.target.value as AclUserDraft['userStatus'] })}>
                    <option value="" disabled>{t('Choose a user status')}</option><option value="enable">{t('Enabled')}</option><option value="disable">{t('Disabled')}</option>
                </select></label>}
            </div>
            {passwordOnly && <p className="ops-acl-note">{t('The selected user type and status are preserved. If either value is unknown, refresh the user or use Edit to choose explicit values.')}</p>}
        </fieldset>
        <footer className="ops-acl-form-actions"><Button type="submit" disabled={disabled}>{t('Review user change')}</Button></footer>
    </form>;
}
