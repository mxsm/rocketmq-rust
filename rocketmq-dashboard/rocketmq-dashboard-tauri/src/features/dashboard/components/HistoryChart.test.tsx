import { renderToStaticMarkup } from 'react-dom/server';
import { afterEach, expect, it, vi } from 'vitest';
import { setLocale } from '../../../i18n';
import type { DashboardData } from '../hooks/useDashboardData';
import { HistoryChart } from './HistoryChart';

afterEach(() => setLocale('en'));

it('preserves a case-sensitive Topic in loading, refresh and pagination text', () => {
    const idle = { data: null, error: '', pending: false, receivedAt: null, read: vi.fn() };
    const history = { ...idle, loadOlder: vi.fn() };
    const data: DashboardData = {
        overview: idle, brokers: idle, topicCharts: idle, collector: idle, topics: idle,
        brokerHistory: history, topicHistory: history, messageHistory: { ...history, pending: true },
        date: '2025-08-08', setDate: vi.fn(), historyTopic: 'Orders_US', setHistoryTopic: vi.fn(), pending: true,
    };
    expect(renderToStaticMarkup(<HistoryChart data={data} />)).toContain('Loading message count · Orders_US…');
    data.messageHistory.data = { samples: [], nextBeforeMs: 1 };
    const english = renderToStaticMarkup(<HistoryChart data={data} />);
    expect(english).toContain('Refreshing message count · Orders_US…');
    expect(english).toContain('Load older message count · Orders_US samples');
    setLocale('zh-CN');
    const chinese = renderToStaticMarkup(<HistoryChart data={data} />);
    expect(chinese).toContain('正在刷新消息数量 · Orders_US');
    expect(chinese).toContain('加载更早的消息数量 · Orders_US样本');
});
