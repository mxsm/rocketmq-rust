import { defineTool } from '../define-tool';
import { bounded } from '../output';
import { array, object, string } from '../schema';

const identifier = '^[A-Za-z0-9_%.-]+$';
const entryKey = '^[A-Za-z0-9_.-]+$';
const sensitiveKey = /password|passwd|secret|token|credential|accesskey|privatekey|certificate|keystore|truststore|cookie|session|authorization|databaseurl|tls|ssl/;
// BrokerConfig exports credential-bearing bootstrap identities under these property names.
const bootstrapCredentialKeys = new Set(['initauthenticationuser', 'innerclientauthenticationcredentials']);

export function publicValue(key: string, value: string) {
  const normalized = key.toLowerCase().replace(/[^a-z0-9]/g, '');
  return bootstrapCredentialKeys.has(normalized) || sensitiveKey.test(normalized) ||
    /[a-z][a-z\d+.-]*:\/\/|(?:^|\s)(?:\/\/|www\.)|[\w-]+:[^\s]+@|-----BEGIN |\b(?:password|passwd|secret|token|cookie|authorization|access.?key)\s*[=:]/i.test(value)
    ? '<redacted>' : value;
}

const defaultSections = ['runtime'] as const;

const listBrokers = defineTool({
  name: 'list_brokers',
  title: 'List brokers',
  group: 'brokers',
  description: 'Lists broker instances with their addresses, roles and traffic rates. Use the cluster filter to focus on one cluster.',
  annotations: { readOnlyHint: true },
  input: object({
    cluster: string({ maxLength: 128, pattern: identifier, description: 'Exact cluster name.' })
  }),
  async run({ cluster }, { apis }) {
    const response = await apis.broker.list();
    const items = response.items.filter((broker) => cluster === undefined || broker.clusterName === cluster)
      .map(({ clusterName, brokerName, brokerId, address, role, version, produceTps, consumeTps }) => ({
        clusterName, brokerName, brokerId, address, role, version, produceTps, consumeTps
      }));
    return { data: { items, total: items.length } };
  }
});

const getBroker = defineTool({
  name: 'get_broker',
  title: 'Broker details',
  group: 'brokers',
  description: 'Reads broker runtime statistics or configuration. Use exact keys or a key prefix to focus on relevant entries.',
  annotations: { readOnlyHint: true },
  input: object({
    brokerName: string({ maxLength: 128, pattern: identifier, description: 'Exact broker name.' }),
    sections: array(string({ maxLength: 7, enum: ['runtime', 'config'] }), {
      maxItems: 2, description: 'Sections to read. Defaults to runtime.'
    }),
    keys: array(string({ maxLength: 128, pattern: entryKey }), {
      maxItems: 20, description: 'Exact runtime or configuration keys to include.'
    }),
    keyPrefix: string({ maxLength: 128, pattern: entryKey, description: 'Prefix of runtime or configuration keys to include.' })
  }, ['brokerName']),
  argsSummary: ({ brokerName }) => ({ brokerName }),
  async run({ brokerName, sections = defaultSections, keys, keyPrefix }, { apis, environment }) {
    if (brokerName === '.' || brokerName === '..') {
      return { error: { code: 'INVALID_ARGUMENT', message: 'Broker name cannot be a dot segment.', retryable: false } };
    }
    const requested = await Promise.all([...new Set(sections)].map(async (section) => {
      const response = await apis.broker[section](brokerName);
      const entries = Object.entries(response.entries)
        .filter(([key]) => /^[A-Za-z0-9_.-]{1,128}$/.test(key) &&
          (keys === undefined && keyPrefix === undefined || keys?.includes(key) || keyPrefix !== undefined && key.startsWith(keyPrefix)))
        .sort(([left], [right]) => left < right ? -1 : left > right ? 1 : 0);
      const projected = entries.slice(0, 25).map(([key, value]) => [key, publicValue(key, value)]);
      return { section, entries: projected, hasMore: entries.length > projected.length };
    }));
    const projected = Object.fromEntries(requested.map(({ section, entries }) => [section, { entries }]));
    const { data, hasMore } = bounded(projected, { hasMore: requested.some((section) => section.hasMore) },
      { ok: true, environment });
    // Bounding arrays of entry pairs keeps the section maps usable when values exceed the byte budget.
    const sectionsData = Object.entries(data as typeof projected).map(([section, { entries }]) => [
      section, { entries: Object.fromEntries(entries) }
    ]);
    return {
      data: Object.fromEntries(sectionsData),
      hasMore
    };
  }
});

export const brokerTools = [listBrokers, getBroker];
