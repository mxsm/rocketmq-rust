import { t } from '../../i18n';
import { Copy, Cpu, MapPin } from 'lucide-react';
import { useState } from 'react';
import { Button } from '../../components/ui/Button';
import type { ProducerConnectionInfo } from '../../types/producer';

interface ProducerDetailContentProps {
  connection: ProducerConnectionInfo;
  topic: string;
  producerGroup: string;
}

export default function ProducerDetailContent({ connection, topic, producerGroup }: ProducerDetailContentProps) {
  const [copyStatus, setCopyStatus] = useState<string | null>(null);

  const copy = async (value: string, label: string) => {
    try {
      if (!navigator.clipboard) throw new Error('Clipboard API unavailable');
      await navigator.clipboard.writeText(value);
      setCopyStatus(t('{label} copied.', { label }));
    } catch {
      setCopyStatus(t('Unable to copy {value}.', { value: label.toLowerCase() }));
    }
  };

  return (
    <div className="entity-detail-content producer-detail-content">
      <dl className="entity-description-grid producer-client-description" data-surface="inset">
        <div className="detail-copy-row">
          <dt>{t('Client ID')}</dt>
          <dd className="mono">{connection.clientId || '-'}</dd>
          <Button type="button" variant="ghost" size="icon" aria-label={t('Copy client ID')} onClick={() => void copy(connection.clientId, t('Client ID'))}>
            <Copy size={15} aria-hidden="true" />
          </Button>
        </div>
        <div className="detail-copy-row">
          <dt>{t('Client address')}</dt>
          <dd className="mono">{connection.clientAddr || '-'}</dd>
          <Button type="button" variant="ghost" size="icon" aria-label={t('Copy client address')} onClick={() => void copy(connection.clientAddr, t('Client address'))}>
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
