import LanguageSelect from '../components/LanguageSelect';
import { t, useLocale, type Message } from '../i18n';
import { ChevronDown, LockKeyhole, Menu, RefreshCw, Server, UserCircle } from 'lucide-react';
import type { Ref } from 'react';
import { useCallback, useEffect, useRef, useState } from 'react';
import { useLocation, useNavigate } from 'react-router-dom';
import { authApi } from '../api/auth_api';
import { configApi } from '../api/config_api';
import type { SessionView } from '../types/auth';
import type { WebMcpShellBindings } from '../webmcp/shell-state';
import { useWebMcpStatus } from '../webmcp/status';
import { Badge } from '../components/ui/Badge';
import { Button } from '../components/ui/Button';
import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuLabel, DropdownMenuSeparator, DropdownMenuTrigger } from '../components/ui/DropdownMenu';
import { Tooltip, TooltipContent, TooltipProvider, TooltipTrigger } from '../components/ui/Tooltip';

interface HeaderProps {
  menuButtonRef?: Ref<HTMLButtonElement>;
  onMenuOpen: () => void;
  webMcp?: WebMcpShellBindings;
}

const pageLabels = [
  ['/messages/dlq', 'DLQ Message', 'Messaging'],
  ['/message-trace', 'Message Trace', 'Messaging'],
  ['/dashboard', 'Dashboard', 'Operate'],
  ['/topology', 'Topology', 'Operate'],
  ['/brokers', 'Cluster', 'Messaging'],
  ['/topics', 'Topic', 'Messaging'],
  ['/consumers', 'Consumer', 'Messaging'],
  ['/producers', 'Producer', 'Messaging'],
  ['/messages', 'Message', 'Messaging'],
  ['/acl', 'ACL Management', 'Governance'],
  ['/audit', 'Audit', 'Governance'],
  ['/monitors', 'Monitor', 'Governance'],
  ['/sessions', 'Sessions', 'Governance'],
  ['/config', 'OPS', 'Operate'],
  ['/proxy', 'Proxy', 'Operate']
] as const;

export default function Header({ menuButtonRef, onMenuOpen, webMcp }: HeaderProps) {
  const [namesrv, setNamesrv] = useState<string | null>(null);
  const [configUnavailable, setConfigUnavailable] = useState(false);
  const [tls, setTls] = useState(false);
  const [sessionLabel, setSessionLabel] = useState<Message>('session open');
  const [username, setUsername] = useState<string | null>(null);
  const [loginRequired, setLoginRequired] = useState(false);
  const [authenticated, setAuthenticated] = useState(false);
  const [refreshing, setRefreshing] = useState(false);
  const sessionRef = useRef<SessionView | null>(null);
  const configRequest = useRef(0);
  const initialRequestsStarted = useRef(false);
  const navigate = useNavigate();
  const location = useLocation();
  const page = pageLabels.find(([path]) => location.pathname === path || location.pathname.startsWith(`${path}/`));

  const loadConfig = useCallback(() => {
    const request = ++configRequest.current;
    webMcp?.configChanged(null);
    setRefreshing(true);
    return configApi
      .getConfig()
      .then((config) => {
        if (request !== configRequest.current) return;
        webMcp?.configChanged(config);
        const nameserver = config.endpoints.find((endpoint) => (
          endpoint.endpointType === 'nameserver' && endpoint.isEnabled && endpoint.isActive
        ));
        setNamesrv(nameserver?.address ?? null);
        setConfigUnavailable(false);
        setTls(config.useTLS);
      })
      .catch(() => {
        if (request !== configRequest.current) return;
        setNamesrv(null);
        setConfigUnavailable(true);
      })
      .finally(() => {
        if (request === configRequest.current) setRefreshing(false);
      });
  }, [webMcp]);

  useEffect(() => {
    if (initialRequestsStarted.current) return;
    initialRequestsStarted.current = true;
    const configRequest = loadConfig();
    const sessionRequest = authApi
      .session()
      .then((session) => {
        sessionRef.current = session;
        webMcp?.sessionChanged(session);
        if (!session.loginRequired) {
          setSessionLabel('auth off');
          setLoginRequired(false);
          setAuthenticated(true);
        } else {
          setUsername(session.username ?? null);
          setSessionLabel(session.authenticated ? 'signed in' : 'signed out');
          setLoginRequired(true);
          setAuthenticated(session.authenticated);
        }
      })
      .catch(() => setSessionLabel('auth unknown'));
    webMcp?.initialRequests(Promise.allSettled([sessionRequest, configRequest]));
  }, [loadConfig, webMcp]);

  useEffect(() => {
    window.addEventListener('rocketmq-config-updated', loadConfig);
    return () => window.removeEventListener('rocketmq-config-updated', loadConfig);
  }, [loadConfig]);

  const handleAuthAction = () => {
    if (!loginRequired || !authenticated) {
      navigate('/login');
      return;
    }
    webMcp?.sessionChanged(null);
    authApi.logout().then(() => {
      sessionRef.current = null;
      setAuthenticated(false);
      setSessionLabel('signed out');
      navigate('/login');
    }, () => {
      webMcp?.sessionChanged(sessionRef.current);
    });
  };

  return (
    <header className="topbar" data-surface="chrome">
      <div className="topbar-leading">
        <Button ref={menuButtonRef} variant="ghost" size="icon" className="topbar-menu" aria-label={t('Open navigation')} onClick={onMenuOpen}>
          <Menu size={18} aria-hidden="true" />
        </Button>
        <div className="topbar-title">
          <span>{page ? t(page[2]) : 'RocketMQ'}</span>
          <strong>{page ? t(page[1]) : t('Operations') }</strong>
        </div>
      </div>
      <div className="topbar-status">
        <Badge tone={namesrv === null ? 'warning' : 'success'}>
          <Server size={12} aria-hidden="true" />
          <span className="topbar-status-label">NameServer</span> {namesrv ?? (configUnavailable ? t('unavailable') : t('unconfigured'))}
        </Badge>
        <Badge tone={tls ? 'success' : 'neutral'}>
          <LockKeyhole size={12} aria-hidden="true" />
          {tls ? t('TLS on') : t('TLS off')}
        </Badge>
      </div>
      <div className="topbar-actions">
        <WebMcpStatusBadge />
        <LanguageSelect />
        <Button type="button" variant="ghost" size="icon" loading={refreshing} aria-label={t('Refresh configuration')} onClick={loadConfig}>
          <RefreshCw size={16} aria-hidden="true" />
        </Button>
        {loginRequired && authenticated ? (
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <Button variant="ghost" className="topbar-user">
                <UserCircle size={16} aria-hidden="true" />
                {username ?? t(sessionLabel)}
                <ChevronDown size={14} aria-hidden="true" />
              </Button>
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end">
              <DropdownMenuLabel>{t('Dashboard session')}</DropdownMenuLabel>
              <DropdownMenuSeparator />
              <DropdownMenuItem onSelect={handleAuthAction}>{t('Sign out')}</DropdownMenuItem>
            </DropdownMenuContent>
          </DropdownMenu>
        ) : loginRequired ? (
          <Button type="button" variant="secondary" onClick={handleAuthAction}>{t('Sign in')}</Button>
        ) : (
          <Badge tone="neutral"><UserCircle size={12} aria-hidden="true" />{username ?? t(sessionLabel)}</Badge>
        )}
      </div>
    </header>
  );
}

export function WebMcpStatusBadge() {
  useLocale();
  const { status, stopped, toolNames } = useWebMcpStatus();
  if (status === 'unsupported') return null;

  const label = stopped ? t('WebMCP stopped') : status === 'read' ? t('WebMCP read-only')
    : status === 'write' ? t('WebMCP write') : t('WebMCP off');
  const tone = stopped ? 'warning' : status === 'read' ? 'info' : status === 'write' ? 'success' : 'neutral';

  return (
    <TooltipProvider delayDuration={200}>
      <Tooltip>
        <TooltipTrigger asChild>
          <span id="webmcp-status-badge" tabIndex={0} className="topbar-webmcp"><Badge tone={tone}>{label}</Badge></span>
        </TooltipTrigger>
        <TooltipContent>{t('Available tools: {count}', { count: toolNames.length })}</TooltipContent>
      </Tooltip>
    </TooltipProvider>
  );
}
