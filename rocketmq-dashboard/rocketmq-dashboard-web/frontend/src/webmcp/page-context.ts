import { matchPath, type Location } from 'react-router-dom';
import type { DashboardPageContext, ToolEnvironment } from './define-tool';
import type { DashboardConfigView } from '../types/config';
import { canonicalRoutePatterns } from '../router';

const detailPages = {
  '/topics/:topic': 'topic_detail',
  '/consumers/:group': 'consumer_detail',
  '/brokers/:brokerName': 'broker_detail'
} as const;

export function safeName(value?: string | null) {
  return typeof value === 'string' && /^[A-Za-z0-9_%|.-]{1,128}$/.test(value) ? value : null;
}

function safeEndpoint(value?: string | null) {
  // A host and port can be shared. Schemes, credentials, paths and connection strings cannot.
  return typeof value === 'string' && value.length <= 256 &&
    /^(?:[A-Za-z0-9.-]+|\[[A-Fa-f0-9:]+\]):[0-9]{1,5}$/.test(value) ? value : null;
}

export function safeEnvironment(config: DashboardConfigView): ToolEnvironment {
  return {
    id: safeName(config.environmentId),
    name: typeof config.environmentName === 'string' && /^[A-Za-z0-9_. -]{1,128}$/.test(config.environmentName)
      ? config.environmentName : null,
    namesrv: safeEndpoint(config.currentNamesrv),
    proxy: safeEndpoint(config.currentProxyAddr),
    useTLS: config.useTLS === true
  };
}

export function dashboardPageContext({ pathname, search }: Pick<Location, 'pathname' | 'search'>): DashboardPageContext {
  for (const pattern of canonicalRoutePatterns) {
    const match = matchPath(pattern, pathname);
    if (!match) continue;
    const params = Object.fromEntries(Object.entries(match.params).flatMap(([key, value]) => {
      let decoded: string | undefined;
      try {
        decoded = value === undefined ? undefined : decodeURIComponent(value);
      } catch {
        return [];
      }
      const name = safeName(decoded);
      return name === null ? [] : [[key, name]];
    }));
    const query: Record<string, string> = {};
    if (pattern === '/consumers/:group') {
      const tab = new URLSearchParams(search).get('tab');
      if (tab === 'overview' || tab === 'clients' || tab === 'progress' || tab === 'config' || tab === 'reset') {
        query.tab = tab;
      }
    }
    const name = pattern === '/messages/dlq' ? 'dlq'
      : pattern in detailPages ? detailPages[pattern as keyof typeof detailPages]
        : pattern.slice(1).replace(/-/g, '_');
    return { name, params, query };
  }
  return { name: null, params: {}, query: {} };
}
