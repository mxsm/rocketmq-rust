import { getFormatLocale, useTranslation } from '../../i18n';
import { Clock3, Globe, Monitor, RefreshCw } from 'lucide-react';
import { useAppStore } from '../../stores/app.store';
import type { ConnectionSettingsView } from '../../services/connection.store';
import { usePageToolbar } from './pageToolbar';

export function EnvironmentToolbar({ settings }: { settings: ConnectionSettingsView | null }) {
    const t = useTranslation();
    const { setActiveTab } = useAppStore();
    const toolbar = usePageToolbar();
    const endpoint = settings?.endpoints.find(value => value.endpointId === settings.currentNameserverId);
    return <header className="desktop-toolbar" aria-label={t('Environment toolbar')}>
        <span className="desktop-environment" title={settings?.environmentId ?? t('No environment selected')}>
            <Monitor /><span>{settings?.environmentId ? t('Local environment') : t('No environment')}</span>
        </span>
        <button type="button" className="desktop-endpoint" onClick={() => setActiveTab('NameServer')}
            title={endpoint?.address ?? t('Configure a NameServer')}>
            <Globe /><span>NameServer {endpoint?.address ?? t('not configured')}</span>
        </button>
        <div className="desktop-toolbar-status">
            {toolbar?.refreshedAt != null && <span className="desktop-observed" title={t('Last successful page refresh')}>
                <Clock3 /><time dateTime={new Date(toolbar.refreshedAt).toISOString()}>{new Date(toolbar.refreshedAt).toLocaleTimeString(getFormatLocale())}</time>
            </span>}
            {toolbar && <button type="button" className="desktop-refresh" disabled={toolbar.pending} onClick={toolbar.refresh}>
                <RefreshCw className={toolbar.pending ? 'is-refreshing' : undefined} /><span>{toolbar.pending ? t('Refreshing…') : t('Refresh')}</span>
            </button>}
        </div>
    </header>;
}
