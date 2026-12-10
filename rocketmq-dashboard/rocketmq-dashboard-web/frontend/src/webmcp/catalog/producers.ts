import { defineTool } from '../define-tool';
import { object, string } from '../schema';

const listProducers = defineTool({
  name: 'list_producers',
  title: 'List producers',
  group: 'producers',
  description: 'Lists producer groups and connection counts. Supply both topic and producer group to inspect client connections.',
  annotations: { readOnlyHint: true },
  input: object({
    topic: string({ maxLength: 127, pattern: '^[A-Za-z0-9_%|.-]+$', description: 'Exact topic name.' }),
    producerGroup: string({ maxLength: 128, pattern: '^[A-Za-z0-9_%|.-]+$', description: 'Exact producer group name.' })
  }),
  argsSummary: ({ topic, producerGroup }) => ({
    ...(topic && { topic }),
    ...(producerGroup && { producerGroup })
  }),
  async run({ topic, producerGroup }, { apis }) {
    if (topic && producerGroup) {
      const { connections } = await apis.producer.connections(topic, producerGroup);
      return { data: { connections: connections.map(({ clientId, clientAddr, language, version }) => ({
        clientId, clientAddr, language, version
      })) } };
    }
    const producers = await apis.producer.list();
    const items = producers.filter((producer) =>
      (!topic || producer.topic === topic) && (!producerGroup || producer.producerGroup === producerGroup)
    ).map(({ topic, producerGroup, connectionCount }) => ({ topic, producerGroup, connectionCount }));
    return { data: { items } };
  }
});

export const producerTools = [listProducers];
