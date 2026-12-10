import { afterEach, expect, it, vi } from 'vitest';
import { activityEvent, clearActivity, getActivity, recordActivity } from './activity-store';

afterEach(clearActivity);

it('publishes bounded, immutable, name-only activity and keeps only the most recent 20 entries', () => {
  const listener = vi.fn();
  window.addEventListener(activityEvent, listener);
  try {
    for (let index = 0; index < 21; index++) {
      recordActivity('test_tool', 'succeeded', index, { topic: `topic_${index}`, bad: 'http://user:password@example.test' });
    }
  } finally {
    window.removeEventListener(activityEvent, listener);
  }
  expect(getActivity()).toHaveLength(20);
  expect(getActivity()[0]).toMatchObject({ elapsedMs: 1, argsSummary: { topic: 'topic_1' } });
  expect(getActivity()[19].argsSummary).toEqual({ topic: 'topic_20' });
  expect(Object.isFrozen(getActivity()[19].argsSummary)).toBe(true);
  expect(listener).toHaveBeenCalledTimes(21);
  expect(listener.mock.calls[20][0].detail).toBe(getActivity()[19]);
});
