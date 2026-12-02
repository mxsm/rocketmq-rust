import { t, type Message } from '../i18n';
import {
  Activity,
  Bell,
  Database,
  Gauge,
  Globe,
  MailSearch,
  Network,
  RadioTower,
  Send,
  Settings,
  ShieldCheck,
  ScrollText,
  Siren,
  Split,
  TimerReset,
  Users
} from 'lucide-react';
import type { LucideIcon } from 'lucide-react';
import { NavLink } from 'react-router-dom';
import { useLocation } from 'react-router-dom';
import { cn } from '../lib/cn';

interface NavItem {
  to: string;
  label: Message;
  icon: LucideIcon;
  match?: (pathname: string, hash: string) => boolean;
}

interface NavGroup {
  label: Message;
  items: NavItem[];
}

const navGroups: NavGroup[] = [
  {
    label: 'Operate',
    items: [
      { to: '/config', label: 'OPS', icon: Settings, match: (pathname, hash) => pathname === '/config' && hash !== '#proxy' },
      { to: '/proxy', label: 'Proxy', icon: Split },
      { to: '/dashboard', label: 'Dashboard', icon: Gauge },
      { to: '/topology', label: 'Topology', icon: Network }
    ]
  },
  {
    label: 'Messaging',
    items: [
      { to: '/brokers', label: 'Cluster', icon: RadioTower },
      { to: '/topics', label: 'Topic', icon: Database },
      { to: '/consumers', label: 'Consumer', icon: Users },
      { to: '/producers', label: 'Producer', icon: Send },
      { to: '/messages', label: 'Message', icon: MailSearch },
      { to: '/messages/dlq', label: 'DLQ Message', icon: Siren },
      { to: '/message-trace', label: 'Message Trace', icon: TimerReset }
    ]
  },
  {
    label: 'Governance',
    items: [
      { to: '/acl', label: 'ACL Management', icon: ShieldCheck },
      { to: '/monitors', label: 'Monitor', icon: Bell },
      { to: '/sessions', label: 'Sessions', icon: ShieldCheck },
      { to: '/audit', label: 'Audit', icon: ScrollText }
    ]
  }
];

interface SidebarProps {
  className?: string;
  onNavigate?: () => void;
}

export default function Sidebar({ className, onNavigate }: SidebarProps) {
  const location = useLocation();

  return (
    <aside className={cn('sidebar', className)} data-surface="chrome">
      <div className="brand">
        <div className="brand-mark">
          <Activity size={18} aria-hidden="true" />
        </div>
        <div>
          <strong>RocketMQ</strong>
          <span>{t('Operations')}</span>
        </div>
      </div>
      <nav aria-label={t('Primary navigation')}>
        {navGroups.map((group) => (
          <div key={group.label} className="nav-group">
            <span className="nav-group-label">{t(group.label)}</span>
            {group.items.map((item) => {
              const Icon = item.icon;
              const isItemActive = item.match
                ? item.match(location.pathname, location.hash)
                : location.pathname === item.to || (item.to !== '/messages' && location.pathname.startsWith(`${item.to}/`));

              return (
                <NavLink
                  key={`${group.label}-${item.label}`}
                  to={item.to}
                  end={item.to === '/messages'}
                  onClick={onNavigate}
                  className={() => (isItemActive ? 'nav-link active' : 'nav-link')}
                >
                  <Icon size={17} aria-hidden="true" />
                  <span>{t(item.label)}</span>
                </NavLink>
              );
            })}
          </div>
        ))}
      </nav>
      <div className="sidebar-footer">
        <Globe size={16} aria-hidden="true" />
        <span>{t('Web Dashboard')}</span>
      </div>
    </aside>
  );
}
