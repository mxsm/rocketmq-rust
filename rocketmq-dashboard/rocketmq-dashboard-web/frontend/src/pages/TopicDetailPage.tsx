import { t } from '../i18n';
import { useParams } from 'react-router-dom';
import EntityDetailPage from '../components/EntityDetailPage';
import TopicDetailContent from './topics/TopicDetailContent';

export default function TopicDetailPage() {
  const { topic = '' } = useParams();

  return (
    <EntityDetailPage
      className="entity-detail-page topic-detail-page"
      title={topic}
      description={t('Inspect topic offsets, route queues, and API-backed configuration.')}
      backTo="/topics"
      backLabel={t('Back to topics')}
    >
      <TopicDetailContent topicName={topic} />
    </EntityDetailPage>
  );
}
