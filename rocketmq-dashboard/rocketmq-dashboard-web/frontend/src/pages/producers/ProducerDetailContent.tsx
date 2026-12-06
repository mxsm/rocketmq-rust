import { t, useFeedback } from '../../i18n';
import { Copy, Cpu, MapPin } from 'lucide-react';
import { Button } from '../../components/ui/Button';
import type { ProducerConnectionInfo } from '../../types/producer';

interface ProducerDetailContentProps {
  connection: ProducerConnectionInfo;
  topic: string;
  producerGroup: string;
}

export default function ProducerDetailContent({ connection, topic, producerGroup }: ProducerDetailContentProps) {
  const [copyStatus, setCopyStatus] = useFeedback<string | null>(null);

  const copy = async (field: 'clientId' | 'clientAddr') => {
    try {
      await navigator.clipboard.writeText(connection[field]);
      setCopyStatus(() => t(field === 'clientId' ? 'Client ID copied.' : 'Client address copied.'));
    } catch {
      setCopyStatus(() => t(field === 'clientId' ? 'Unable to copy client id.' : 'Unable to copy client address.'));
    }
  };

  return (
    <div className="entity-detail-content producer-detail-content">
      <dl className="entity-description-grid producer-client-description" data-surface="inset">
        <div className="detail-copy-row">
          <dt>{t('Client ID')}</dt>
          <dd className="mono">{connection.clientId || '-'}</dd>
          <Button type="button" variant="ghost" size="icon" aria-label={t('Copy client ID')} onClick={() => void copy('clientId')}>
            <Copy size={15} aria-hidden="true" />
          </Button>
        </div>
        <div className="detail-copy-row">
          <dt>{t('Client address')}</dt>
          <dd className="mono">{connection.clientAddr || '-'}</dd>
          <Button type="button" variant="ghost" size="icon" aria-label={t('Copy client address')} onClick={() => void copy('clientAddr')}>
            <Copy size={15} aria-hidden="true" />
          </Button>
        </div>
        <div><dt>{t('Language')}</dt><dd><Cpu size={14} aria-hidden="true" /> {connection.language || 'UNKNOWN'}</dd></div>
        <div><dt>{t('Version')}</dt><dd>{connection.version || 'UNKNOWN'}</dd></div>
        <div><dt>{t('Producer group')}</dt><dd className="mono">{producerGroup || '-'}</dd></div>
        <div><dt>{t('Topic')}</dt><dd className="mono"><MapPin size={14} aria-hidden="true" /> {topic || '-'}</dd></div>
      </dl>
      {copyStatus ? <div className="notice notice-neutral" role="status">{copyStatus}</div> : null}
    </div>
  );
}
