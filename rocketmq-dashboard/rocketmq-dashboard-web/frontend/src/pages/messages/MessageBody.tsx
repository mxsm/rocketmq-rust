import { t } from '../../i18n';
import { formatMessageBody } from './message-model';

interface MessageBodyProps {
  body: string;
}

export default function MessageBody({ body }: MessageBodyProps) {
  return (
    <pre className="message-body-block" aria-label={t('Message body')}>
      {formatMessageBody(body) || t('The API returned an empty message body.')}
    </pre>
  );
}
