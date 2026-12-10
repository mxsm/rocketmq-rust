import { defineTool } from '../define-tool';
import { object, string, type JsonSchema, type Schema } from '../schema';

const paths = {
  dashboard: '/dashboard',
  topology: '/topology',
  topics: '/topics',
  topic_detail: '/topics',
  consumers: '/consumers',
  consumer_detail: '/consumers',
  producers: '/producers',
  brokers: '/brokers',
  broker_detail: '/brokers',
  messages: '/messages',
  dlq: '/messages/dlq',
  message_trace: '/message-trace',
  audit: '/audit',
  monitors: '/monitors',
  config: '/config'
} as const;

type Page = keyof typeof paths;
type FilterSchema = Omit<JsonSchema, 'additionalProperties'> & {
  additionalProperties: JsonSchema;
  maxProperties: number;
  propertyNames: JsonSchema;
};

const filterName = string({ maxLength: 64, pattern: '^[A-Za-z0-9_.-]+$' });
const filterValue = string({ maxLength: 128, pattern: '^[A-Za-z0-9_% .-]*$' });
const filterSchema: FilterSchema = {
  type: 'object',
  maxProperties: 5,
  propertyNames: filterName.jsonSchema,
  additionalProperties: filterValue.jsonSchema,
  description: 'Page query filters. Consumer details support tab.'
};
const filtersInput: Schema<Record<string, string>> = {
  jsonSchema: filterSchema as unknown as JsonSchema,
  accepts(input): input is Record<string, string> {
    if (typeof input !== 'object' || input === null) return false;
    const prototype = Object.getPrototypeOf(input);
    if (prototype !== null && prototype !== Object.prototype) return false;
    const keys = Reflect.ownKeys(input);
    return keys.length <= 5 && keys.every((key) => {
      const property = Object.getOwnPropertyDescriptor(input, key);
      return filterName.accepts(key) && property !== undefined && 'value' in property && filterValue.accepts(property.value);
    });
  }
};

const consumerTabs = new Set(['overview', 'clients', 'progress', 'config', 'reset']);

const openPage = defineTool({
  name: 'open_page',
  title: 'Open dashboard page',
  group: 'navigation',
  description: 'Navigates the current dashboard view to a supported page or resource detail. This changes the visible page.',
  annotations: {},
  input: object({
    page: string({ maxLength: 15, enum: Object.keys(paths) as Page[], description: 'Dashboard destination.' }),
    target: string({ maxLength: 128, pattern: '^[A-Za-z0-9_%|./ -]+$', description: 'Resource name for a detail page.' }),
    filters: filtersInput
  }, ['page']),
  argsSummary: ({ page }) => ({ page }),
  run({ page, target, filters = {} }, { navigate }) {
    let path: `/${string}` = paths[page];
    if (page.endsWith('_detail')) {
      if (!target?.trim() || /(?:^|\/)\.{1,2}(?:\/|$)|^\/|\/\//.test(target)) {
        return { error: { code: 'INVALID_ARGUMENT', message: 'A detail page requires a valid resource name.', retryable: false } };
      }
      path = `${path}/${encodeURIComponent(target)}`;
    }

    const query = new URLSearchParams();
    const ignoredFilters: string[] = [];
    for (const [key, value] of Object.entries(filters)) {
      if (page === 'consumer_detail' && key === 'tab' && consumerTabs.has(value)) query.set(key, value);
      else ignoredFilters.push(key);
    }
    if (query.size !== 0) path = `${path}?${query}`;
    navigate(path);
    return { data: { opened: path, ...(ignoredFilters.length > 0 && { ignoredFilters }) } };
  }
});

export const navigationTools = [openPage];
