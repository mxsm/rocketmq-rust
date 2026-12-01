import { LanguageSelect } from '../../../i18n/LanguageSelect';
import { useTranslation } from '../../../i18n';
import { useEffect, useRef, useState, type FormEvent } from 'react';
import { message } from '../../../i18n/feedback';
import { showToast } from '../../../i18n/toast';
import { useAuth } from '../hooks/useAuth';
import { useAppStore } from '../../../stores/app.store';
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '../../../components/ui/dialog';
import { Button } from '../../../components/ui/LegacyButton';
import { Input } from '../../../components/ui/LegacyInput';
import { PageState } from '../../../components/layout/PageState';

interface ChangePasswordDialogProps {
    open?: boolean;
    onOpenChange?: (open: boolean) => void;
    onPasswordChanged?: () => void;
}
export function ChangePasswordDialog({ open = false, onOpenChange, onPasswordChanged }: ChangePasswordDialogProps) {
    const t = useTranslation();
    const [oldPassword, setOldPassword] = useState('');
    const [newPassword, setNewPassword] = useState('');
    const [confirmation, setConfirmation] = useState('');
    const [operation, setOperation] = useState<'change' | 'logout' | null>(null);
    const inFlight = useRef(false);
    const { currentUser, isLoggedIn, mustChangePassword } = useAppStore();
    const { changePassword, clearError, error, isLoading, logout } = useAuth();
    const required = isLoggedIn && mustChangePassword;
    const isOpen = required || open;
    const busy = isLoading || operation !== null;
    const clearPasswords = () => { setOldPassword(''); setNewPassword(''); setConfirmation(''); };
    const close = () => {
        if (required || inFlight.current) return;
        clearError(); clearPasswords(); onOpenChange?.(false);
    };
    useEffect(() => { if (!isOpen) { clearError(); clearPasswords(); } }, [isOpen]);
    const mismatch = confirmation && confirmation !== newPassword ? t('New password confirmation does not match.') : '';
    const submit = async (event: FormEvent) => {
        event.preventDefault();
        if (inFlight.current || !oldPassword || newPassword.length < 8 || confirmation !== newPassword) return;
        inFlight.current = true; setOperation('change');
        try {
            const result = await changePassword({ oldPassword, newPassword });
            if (result.success) {
                clearPasswords();
                showToast('success', message('Password updated. Sign in again with your new password.'));
                onPasswordChanged?.(); onOpenChange?.(false);
            }
        } finally { inFlight.current = false; setOperation(null); }
    };
    const signOut = async () => {
        if (inFlight.current) return;
        inFlight.current = true; setOperation('logout');
        try { await logout(); clearPasswords(); }
        finally { inFlight.current = false; setOperation(null); }
    };
    return <Dialog open={isOpen} onOpenChange={next => { if (!next) close(); }}>
        <DialogContent showCloseButton={!required && !busy}
            onEscapeKeyDown={event => { if (required || inFlight.current) event.preventDefault(); }}
            onInteractOutside={event => { if (required || inFlight.current) event.preventDefault(); }}>
            <DialogHeader><DialogTitle>{required ? t('Change initial password') : t('Change password')}</DialogTitle>
                <DialogDescription>{required ? t('{username} must update the initial password before entering the dashboard.', { username: currentUser?.username ?? t('This account') }) : t('Changing your password signs out all sessions, including this one.')}</DialogDescription>
            </DialogHeader>
            {required && <LanguageSelect />}
            <form className="ops-auth-password-form" onSubmit={submit}>
                <Input label={t('Current password')} type="password" autoComplete="current-password" required disabled={busy} value={oldPassword} onChange={event => setOldPassword(event.target.value)} />
                <Input label={t('New password')} type="password" autoComplete="new-password" required minLength={8} placeholder={t('At least 8 characters')} disabled={busy} value={newPassword} onChange={event => setNewPassword(event.target.value)} />
                <Input label={t('Confirm new password')} type="password" autoComplete="new-password" required minLength={8} disabled={busy} value={confirmation} error={mismatch || undefined} onChange={event => setConfirmation(event.target.value)} />
                {error && <PageState kind="error" title={t('Password change failed')} description={error} />}
                <DialogFooter><Button variant="outline" disabled={busy} onClick={required ? () => { void signOut(); } : close}>{operation === 'logout' ? t('Signing out…') : required ? t('Sign out') : t('Cancel')}</Button>
                    <Button type="submit" disabled={busy || Boolean(mismatch)}>{operation === 'change' ? t('Updating password…') : t('Update password')}</Button></DialogFooter>
            </form>
        </DialogContent>
    </Dialog>;
}
