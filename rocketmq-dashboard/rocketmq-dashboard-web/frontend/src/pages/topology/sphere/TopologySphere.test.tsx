import { act, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter } from 'react-router-dom';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { selectLocale } from '../../../i18n';
import { renderAtRoute } from '../../../test/render';
import { fixtureProducers, fixtureSnapshot, withReplication } from '../topology-fixtures';
import { ALL_CLUSTERS, selectTopologyView } from '../topology-model';
import TopologySphere, { type TopologySphereProps } from './TopologySphere';
import { TopologySphereScene, type SphereSceneHandlers } from './sphere-scene';

// jsdom has no WebGL; the scene is replaced by a recorder of the calls the component makes.
vi.mock('./sphere-scene', () => ({ TopologySphereScene: vi.fn() }));

const scene = {
  setModel: vi.fn(),
  setReducedMotion: vi.fn(),
  setPaused: vi.fn(),
  setHidden: vi.fn(),
  markRefresh: vi.fn(),
  select: vi.fn(),
  reset: vi.fn(),
  dispose: vi.fn()
};
let handlers: SphereSceneHandlers;

function sphereProps(overrides: Partial<TopologySphereProps> = {}): TopologySphereProps {
  return {
    view: selectTopologyView(fixtureSnapshot(), { scope: ALL_CLUSTERS, producerLimit: 6, consumerLimit: 6 }),
    refreshCount: 1,
    reducedMotion: false,
    hidden: false,
    expanded: { producers: false, consumers: false },
    onToggleGroups: vi.fn(),
    onUnavailable: vi.fn(),
    ...overrides
  };
}

function renderSphere(overrides: Partial<TopologySphereProps> = {}) {
  const props = sphereProps(overrides);
  return { props, ...renderAtRoute(<TopologySphere {...props} />, '/topology') };
}

describe('TopologySphere', () => {
  beforeEach(() => {
    for (const method of Object.values(scene)) method.mockReset();
    vi.mocked(TopologySphereScene).mockImplementation(function construct(_elements, sceneHandlers) {
      handlers = sceneHandlers;
      return scene as unknown as TopologySphereScene;
    });
  });

  it('hands the model to the scene and lists what needs attention, most severe first', () => {
    renderSphere();
    const focus = screen.getByRole('complementary', { name: 'Focus' });

    expect(scene.setModel).toHaveBeenCalledWith(expect.objectContaining({ structure: expect.any(String) }));
    expect(scene.markRefresh).toHaveBeenCalledTimes(1);
    expect(screen.getByRole('group', { name: 'Cluster sphere' })).toHaveAccessibleDescription(/no slave registered: broker-c/);
    const attention = within(focus).getByRole('region', { name: 'Needs attention' });
    expect(within(attention).getAllByRole('button').map((row) => row.textContent)).toEqual([
      '10.0.4.12:9876unavailable',
      'order-consumer1,012 TPS · lag 8,420',
      'payment-consumer486 TPS · lag 4,108'
    ]);
    expect(within(focus).getByRole('region', { name: 'Broker groups · 4' })).toHaveTextContent('broker-cSingle master');
  });

  it('selects a node from the panel and shows its readings, page and links', async () => {
    const user = userEvent.setup();
    renderSphere();
    const focus = screen.getByRole('complementary', { name: 'Focus' });

    await user.click(within(within(focus).getByRole('region', { name: /^Consumer groups/ })).getByRole('button', { name: /^order-consumer/ }));
    expect(scene.select).toHaveBeenCalledWith('consumer:order-consumer');
    act(() => handlers.onSelect('consumer:order-consumer'));

    expect(within(focus).getByRole('heading', { name: 'order-consumer' })).toBeInTheDocument();
    expect(within(focus).getByText('Lag').nextElementSibling).toHaveTextContent('8,420');
    expect(within(focus).getByRole('link', { name: 'Open consumer group' })).toHaveAttribute('href', '/consumers/order-consumer');
    const linked = within(focus).getByRole('region', { name: 'Linked nodes' });
    expect(within(linked).getAllByRole('button').map((row) => row.textContent)).toEqual(['broker-aconsume', 'broker-bconsume', '127.0.0.1:9876route']);
    await user.click(within(focus).getByRole('button', { name: 'Clear focus' }));
    expect(scene.select).toHaveBeenLastCalledWith(null);
  });

  it('offers every group when the view holds only the busiest ones', async () => {
    const user = userEvent.setup();
    const producers = [...fixtureProducers, { topic: 'order-events', producerGroup: 'extra-producer', connectionCount: 1 }];
    const view = selectTopologyView(fixtureSnapshot({ producers }), { scope: ALL_CLUSTERS, producerLimit: 6, consumerLimit: 6 });
    const { props } = renderSphere({ view });

    expect(screen.getByRole('region', { name: 'Producer groups · 6 of 7' })).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: /^Show all producer groups/ }));
    expect(props.onToggleGroups).toHaveBeenCalledWith('producers');
  });

  it('lists the Controllers, says why replicas need attention and shows their replication', () => {
    const view = selectTopologyView(withReplication(fixtureSnapshot()), { scope: ALL_CLUSTERS, producerLimit: 6, consumerLimit: 6 });
    renderSphere({ view });
    const focus = screen.getByRole('complementary', { name: 'Focus' });
    const fact = (label: string) => within(focus).getByText(label).nextElementSibling;

    const attention = within(focus).getByRole('region', { name: 'Needs attention' });
    expect(within(attention).getAllByRole('button').map((row) => row.textContent)).toEqual(
      expect.arrayContaining(['broker-d replica 1out of sync set', 'broker-b slave 1not connected'])
    );
    expect(within(focus).getByRole('region', { name: 'Broker groups · 4' })).toHaveTextContent('broker-dController mode · 1 replica');
    expect(within(focus).getByRole('region', { name: 'Controllers · 3' })).toHaveTextContent('10.0.9.1:9878leader');
    expect(within(focus).getByRole('region', { name: 'Reading the spheres' })).toHaveTextContent('Right sphere: the Controllers');

    act(() => handlers.onSelect('controller:10.0.9.1:9878'));
    expect(within(focus).getByRole('heading', { name: '10.0.9.1:9878' })).toBeInTheDocument();
    expect(fact('Role')).toHaveTextContent('Leader');
    expect(fact('Applied index')).toHaveTextContent('42');
    expect(fact('Elects masters of')).toHaveTextContent('broker-d');
    // The dashboard has no page of its own for a Controller.
    expect(within(focus).queryByRole('link')).not.toBeInTheDocument();

    act(() => handlers.onSelect('broker:broker-d'));
    expect(fact('Master chosen by')).toHaveTextContent('Controllers');
    expect(fact('Controller leader')).toHaveTextContent('10.0.9.1:9878');
    expect(fact('Sync state set')).toHaveTextContent('1 of 2 replicas · epoch 5');

    act(() => handlers.onSelect('slave:broker-d:10.0.5.123:10911'));
    expect(within(focus).getByRole('heading', { name: 'broker-d replica 1' })).toBeInTheDocument();
    expect(fact('Address')).toHaveTextContent('10.0.5.123:10911');
    expect(fact('Broker ID')).toHaveTextContent('1');
    expect(fact('Sync state set')).toHaveTextContent('Out');
    expect(fact('Lag')).toHaveTextContent('0 B');
    expect(fact('Transfer')).toHaveTextContent('2.0 KB/s');
  });

  it.each([
    ['available', 'Available', '可用'],
    ['unavailable', 'Unavailable', '不可用'],
    ['unknown', 'Unknown', '未知']
  ] as const)('translates the selected NameServer status %s when the language changes', (status, english, chinese) => {
    const { view } = sphereProps();
    const nameServer = { ...view.nameServers[0], status };
    renderSphere({ view: { ...view, nameServers: [nameServer] } });
    act(() => handlers.onSelect(`nameserver:${nameServer.address}`));

    const focus = within(screen.getByRole('complementary', { name: 'Focus' }));
    expect(focus.getByText('Status').nextElementSibling?.textContent).toBe(english);

    act(() => selectLocale('zh-CN'));

    expect(focus.getByRole('heading', { name: nameServer.address })).toBeInTheDocument();
    expect(focus.getByText('状态').nextElementSibling?.textContent).toBe(chinese);
  });

  it('pauses motion and turns the spheres back on request', async () => {
    const user = userEvent.setup();
    renderSphere();

    await user.click(screen.getByRole('button', { name: 'Pause motion' }));
    expect(scene.setPaused).toHaveBeenLastCalledWith(true);
    expect(screen.getByRole('button', { name: 'Resume motion' })).toHaveAttribute('aria-pressed', 'true');
    await user.click(screen.getByRole('button', { name: 'Reset view' }));
    expect(scene.reset).toHaveBeenCalledTimes(1);
  });

  it('stops drawing while the page is hidden', () => {
    const { rerender, props } = renderSphere();

    rerender(
      <MemoryRouter initialEntries={['/topology']} future={{ v7_startTransition: true, v7_relativeSplatPath: true }}>
        <TopologySphere {...props} hidden />
      </MemoryRouter>
    );
    expect(scene.setHidden).toHaveBeenLastCalledWith(true);
  });

  it('reports a browser that cannot start WebGL after all', () => {
    vi.mocked(TopologySphereScene).mockImplementation(function construct() {
      throw new Error('Error creating WebGL context.');
    });
    const { props } = renderSphere();

    expect(props.onUnavailable).toHaveBeenCalledTimes(1);
  });

  it('disposes the scene when it unmounts', () => {
    const { unmount } = renderSphere();

    unmount();
    expect(scene.dispose).toHaveBeenCalledTimes(1);
  });
});
