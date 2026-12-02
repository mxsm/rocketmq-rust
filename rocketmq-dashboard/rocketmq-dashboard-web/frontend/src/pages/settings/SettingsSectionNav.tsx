import { t } from '../../i18n';
import { Database, Network, ShieldCheck } from 'lucide-react';
import { Button } from '../../components/ui/Button';
import { cn } from '../../lib/cn';

export type SettingsSection = 'connection' | 'security' | 'storage';

interface SettingsSectionNavProps {
  activeSection: SettingsSection;
  onSelect: (section: SettingsSection) => void;
}

const sections = [
  { id: 'connection' as const, get label() { return t('Connection'); }, get description() { return t('NameServers and selection'); }, icon: Network },
  { id: 'security' as const, get label() { return t('Security'); }, get description() { return t('VIP and TLS transport'); }, icon: ShieldCheck },
  { id: 'storage' as const, get label() { return t('Storage'); }, get description() { return t('Persistence backend'); }, icon: Database }
];

export default function SettingsSectionNav({ activeSection, onSelect }: SettingsSectionNavProps) {
  return (
    <nav className="settings-section-nav" data-surface="panel" aria-label={t('OPS settings sections')}>
      {sections.map((section) => {
        const Icon = section.icon;
        const isActive = activeSection === section.id;
        return (
          <Button
            key={section.id}
            type="button"
            variant="ghost"
            className={cn('settings-section-link', isActive && 'is-active')}
            aria-label={section.label}
            aria-current={isActive ? 'page' : undefined}
            onClick={() => onSelect(section.id)}
          >
            <Icon size={16} aria-hidden="true" />
            <span>
              <strong>{section.label}</strong>
              <small className="sr-only">{section.description}</small>
            </span>
          </Button>
        );
      })}
    </nav>
  );
}
