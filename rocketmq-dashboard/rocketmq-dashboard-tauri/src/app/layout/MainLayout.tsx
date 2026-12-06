import { useTranslation } from '../../i18n';
import { useLayoutEffect, useRef, useState, useSyncExternalStore, type ReactNode } from 'react';
import { ArrowLeft } from 'lucide-react';
import { message } from '../../i18n/feedback';
import { showToast } from '../../i18n/toast';
import { Toaster } from '../../components/ui/sonner';
import { useAppStore } from '../../stores/app.store';
import { ConnectionStore } from '../../services/connection.store';
import { SignOutConfirmDialog, useAuth } from '../../features/auth';
import { AppSidebar } from './AppSidebar';
import { EnvironmentToolbar } from './EnvironmentToolbar';
import { PageHeadingActions, PageToolbarProvider } from './pageToolbar';
import { pageDescriptions } from './navigation';

const targetLabels = { topic: 'topic: {name}', consumer: 'consumer: {name}', broker: 'broker: {name}' } as const;

export function MainLayout({ children }: { children: ReactNode }) {
    const t = useTranslation();
    const { activeTab, pageTitle, navigation, canGoBack, goBack } = useAppStore();
    const settings = useSyncExternalStore(ConnectionStore.subscribe, ConnectionStore.getSnapshot, () => null);
    const { logout } = useAuth();
    const [confirmSignOut, setConfirmSignOut] = useState(false);
    const [signingOut, setSigningOut] = useState(false);
    const contentRef = useRef<HTMLElement>(null);
    useLayoutEffect(() => {
        // The shared scroll container survives navigation; each page starts at its heading.
        if (contentRef.current) {
            contentRef.current.scrollTop = 0;
            contentRef.current.scrollLeft = 0;
        }
    }, [activeTab]);
    // Message and trace links prefill editable queries; their current identity lives in the page.
    const target = navigation.target?.kind === 'trace' || navigation.target?.kind === 'message' ? null : navigation.target;
    const targetName = target && (target.kind === 'broker' ? target.address : target.name);
    const handleSignOut = async () => {
        if (signingOut) return;
        setSigningOut(true);
        try {
            await logout();
            showToast('success', message('Signed out'));
        } finally {
            setSigningOut(false);
            setConfirmSignOut(false);
        }
    };
    return <PageToolbarProvider scope={navigation.id + ':' + (settings?.revision ?? 0)}>
        <div className="desktop-shell">
            <Toaster position="bottom-right" />
            <AppSidebar onSignOut={() => setConfirmSignOut(true)} signingOut={signingOut} />
            <section className="desktop-main">
                <EnvironmentToolbar settings={settings} />
                <main ref={contentRef} className="desktop-content" id="main-content" tabIndex={-1}>
                    <div className="desktop-page-heading">
                        {canGoBack && <button type="button" className="desktop-back" onClick={goBack} aria-label={t('Back')}><ArrowLeft /></button>}
                        <div><h1>{pageTitle}</h1><p>{t(pageDescriptions[activeTab])}</p>
                            {targetName && <p className="desktop-target" title={targetName}>{t(targetLabels[target.kind], { name: targetName })}</p>}
                        </div>
                        <PageHeadingActions />
                    </div>
                    {children}
                </main>
            </section>
            <SignOutConfirmDialog open={confirmSignOut} isSubmitting={signingOut}
                title={t('Sign out of RocketMQ-Rust Dashboard?')}
                description={t('This ends the local dashboard session on this workstation.')}
                onCancel={() => { if (!signingOut) setConfirmSignOut(false); }}
                onConfirm={() => void handleSignOut()} />
        </div>
    </PageToolbarProvider>;
}
