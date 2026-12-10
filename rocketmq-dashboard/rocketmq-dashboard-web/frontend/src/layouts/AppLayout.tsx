import { AuditWriteWarning, auditWarningMessage } from '../api/client';
import { t, useFeedback } from '../i18n';
import type { ReactNode } from 'react';
import { lazy, Suspense, useEffect, useRef, useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { Sheet, SheetContent, SheetDescription, SheetTitle } from '../components/ui/Sheet';
import Sidebar from './Sidebar';
import Header from './Header';
import { WebMcpBoundary } from '../webmcp/WebMcpBoundary';
import type { WebMcpShellBindings } from '../webmcp/shell-state';
import { useWebMcpStatus } from '../webmcp/status';

const AgentActivityBar = lazy(() => import('../webmcp/activity/AgentActivityBar'));

function WebMcpActivitySlot() {
  const { status, stopped } = useWebMcpStatus();
  if (!stopped && status !== 'read' && status !== 'write') return null;
  return <Suspense fallback={null}><AgentActivityBar /></Suspense>;
}

interface AppLayoutProps {
  children: ReactNode;
}

export default function AppLayout({ children }: AppLayoutProps) {
  const [mobileNavigationOpen, setMobileNavigationOpen] = useState(false);
  const [auditWarning, setAuditWarning] = useFeedback<string | null>(null);
  const navigationTriggerRef = useRef<HTMLButtonElement>(null);
  const restoreNavigationFocusRef = useRef(false);
  const navigate = useNavigate();

  useEffect(() => {
    document.documentElement.dataset.theme = 'dark';
  }, []);

  useEffect(() => {
    const onSessionExpired = () => navigate('/login', { replace: true });
    window.addEventListener('rocketmq-auth-expired', onSessionExpired);
    return () => window.removeEventListener('rocketmq-auth-expired', onSessionExpired);
  }, [navigate]);

  useEffect(() => {
    const onAuditWarning = (event: Event) => {
      const warning = event as CustomEvent<string>;
      setAuditWarning(() => event instanceof AuditWriteWarning ? t(auditWarningMessage) : warning.detail || t('The change was applied, but its audit event could not be persisted.'));
    };
    window.addEventListener('rocketmq-audit-warning', onAuditWarning);
    return () => window.removeEventListener('rocketmq-audit-warning', onAuditWarning);
  }, []);

  useEffect(() => {
    const handleResize = () => {
      if (window.innerWidth >= 1024) {
        restoreNavigationFocusRef.current = false;
        setMobileNavigationOpen(false);
      }
    };

    window.addEventListener('resize', handleResize);
    return () => window.removeEventListener('resize', handleResize);
  }, []);

  const renderShell = (webMcp?: WebMcpShellBindings) => (
    <div
      className="app-shell"
      onAnimationEnd={(event) => {
        // Later route changes start their page entrance sooner than the first paint does.
        if (event.animationName === 'enter-down') event.currentTarget.dataset.shellReady = 'true';
      }}
    >
      <div className="desktop-sidebar">
        <Sidebar />
      </div>
      <div className="workspace">
        <Header
          webMcp={webMcp}
          menuButtonRef={navigationTriggerRef}
          onMenuOpen={() => {
            restoreNavigationFocusRef.current = true;
            setMobileNavigationOpen(true);
          }}
        />
        {webMcp && <WebMcpActivitySlot />}
        <main className="content">
          {auditWarning ? <div className="audit-warning" role="status">{auditWarning}</div> : null}
          {children}
        </main>
      </div>
      <Sheet open={mobileNavigationOpen} onOpenChange={setMobileNavigationOpen}>
        <SheetContent
          side="left"
          className="mobile-navigation-sheet"
          onCloseAutoFocus={(event) => {
            event.preventDefault();
            if (restoreNavigationFocusRef.current) {
              navigationTriggerRef.current?.focus();
            }
            restoreNavigationFocusRef.current = false;
          }}
        >
          <SheetTitle className="sr-only">{t('Navigation')}</SheetTitle>
          <SheetDescription className="sr-only">{t('RocketMQ dashboard workspaces')}</SheetDescription>
          <Sidebar onNavigate={() => setMobileNavigationOpen(false)} />
        </SheetContent>
      </Sheet>
    </div>
  );
  if (import.meta.env.VITE_WEBMCP === 'off') return renderShell();
  return <WebMcpBoundary>{renderShell}</WebMcpBoundary>;
}
