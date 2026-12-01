import { t, useFeedback } from '../i18n';
import { useParams } from 'react-router-dom';
import { useCallback, useEffect, useRef, useState } from 'react';
import { brokerApi } from '../api/broker_api';
import { userErrorMessage } from '../api/client';
import EntityDetailPage from '../components/EntityDetailPage';
import ErrorState from '../components/ErrorState';
import LoadingState from '../components/LoadingState';
import type { BrokerInfo } from '../types/broker';
import BrokerDetailContent from './brokers/BrokerDetailContent';

export default function BrokerDetailPage() {
  const { brokerName = '' } = useParams();
  const [broker, setBroker] = useState<BrokerInfo | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useFeedback<string | null>(null);
  const requestRef = useRef(0);

  const loadBroker = useCallback(async () => {
    const requestId = ++requestRef.current;
    setLoading(true);
    setError(null);
    setBroker(null);
    try {
      const list = await brokerApi.list();
      if (requestId !== requestRef.current) return;
      setBroker(list.items.find((item) => item.brokerName === brokerName) ?? null);
    } catch (requestError) {
      if (requestId !== requestRef.current) return;
      setError(() => userErrorMessage(requestError, t('Unable to load broker details.')));
    } finally {
      if (requestId === requestRef.current) setLoading(false);
    }
  }, [brokerName]);

  useEffect(() => {
    void loadBroker();
    return () => { requestRef.current += 1; };
  }, [loadBroker]);

  return (
    <EntityDetailPage
      className="broker-detail-page"
      title={brokerName}
      description={t('Inspect runtime evidence and safely review broker configuration.')}
      backTo="/brokers"
      backLabel={t('Back to cluster')}
    >
      {loading ? <LoadingState label={t('Loading broker overview')} /> : null}
      {!loading && error ? <ErrorState message={error} onRetry={() => void loadBroker()} /> : null}
      {!loading && !error && !broker ? (
        <ErrorState
          message={t('Broker {brokerName} is not present in the current cluster inventory.', { brokerName })}
          onRetry={() => void loadBroker()}
          retryLabel={t('Refresh broker inventory')}
        />
      ) : null}
      {!loading && !error && broker ? <BrokerDetailContent brokerName={brokerName} broker={broker} /> : null}
    </EntityDetailPage>
  );
}
