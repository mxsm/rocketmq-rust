import { t } from '../../i18n';
import { useEffect, useId, useState } from 'react';
import EmptyState from '../../components/EmptyState';
import ErrorState from '../../components/ErrorState';
import LoadingState from '../../components/LoadingState';
import { Button } from '../../components/ui/Button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle
} from '../../components/ui/Dialog';
import { Label } from '../../components/ui/Label';
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../../components/ui/Select';
import type { TopicConsumerView } from '../../types/topic';

export type TopicConsumerActionKind = 'reset' | 'skip';

interface TopicConsumerActionDialogProps {
  open: boolean;
  kind: TopicConsumerActionKind;
  topicName: string;
  consumers: TopicConsumerView[];
  loading: boolean;
  error: string | null;
  onRetry: () => void;
  onSelect: (consumerGroup: string) => void;
  onOpenChange: (open: boolean) => void;
}

export default function TopicConsumerActionDialog({
  open,
  kind,
  topicName,
  consumers,
  loading,
  error,
  onRetry,
  onSelect,
  onOpenChange
}: TopicConsumerActionDialogProps) {
  const [consumerGroup, setConsumerGroup] = useState('');
  const consumerId = useId();
  const actionLabel = kind === 'reset' ? t('reset consumer offset') : t('skip accumulated messages');

  useEffect(() => {
    setConsumerGroup('');
  }, [kind, open, topicName]);

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>{t('Choose consumer group for {action}', { action: actionLabel })}</DialogTitle>
          <DialogDescription>{t('Select a consumer group currently subscribed to {topic}. No group is selected automatically.', { topic: topicName })}</DialogDescription>
        </DialogHeader>

        <form onSubmit={(event) => { event.preventDefault(); if (consumerGroup) onSelect(consumerGroup); }}>
          {loading ? <LoadingState label={t('Loading topic consumers')} /> : null}
          {!loading && error ? (
            <ErrorState message={error} onRetry={onRetry} retryLabel={t('Retry consumers')} />
          ) : null}
          {!loading && !error && consumers.length === 0 ? (
            <div>
              <EmptyState title={t('No consumers')} detail={t('No consumers subscribe to this topic.')} />
              <Button type="button" variant="outline" onClick={onRetry}>{t('Reload consumers')}</Button>
            </div>
          ) : null}
          {!loading && !error && consumers.length > 0 ? (
            <div className="field">
              <Label htmlFor={consumerId}>{t('Consumer group')}</Label>
              <Select value={consumerGroup} onValueChange={setConsumerGroup}>
                <SelectTrigger id={consumerId} aria-label={t('Consumer group')}>
                  <SelectValue placeholder={t('Choose a consumer group')} />
                </SelectTrigger>
                <SelectContent>
                  {consumers.map((consumer) => (
                    <SelectItem key={consumer.consumerGroup} value={consumer.consumerGroup}>
                      {consumer.consumerGroup}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>
          ) : null}

          <DialogFooter>
            <Button type="button" variant="outline" onClick={() => onOpenChange(false)}>{t('Cancel')}</Button>
            <Button type="submit" disabled={!consumerGroup}>{kind === 'reset' ? t('Continue to reset') : t('Continue to skip')}</Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
