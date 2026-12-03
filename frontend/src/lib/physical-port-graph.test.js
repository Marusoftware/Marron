import test from 'node:test';
import assert from 'node:assert/strict';

import { buildPhysicalPortGraph, findPortRoute } from './physical-port-graph.js';

const resources = [
  {
    resource: { id: 'switch-a', name: 'Switch A', kind: 'switch' },
    ports: [
      { id: 'a1', resource_id: 'switch-a', port_number: 'Gi1/0/1', face: 'front' },
      { id: 'a2', resource_id: 'switch-a', port_number: 'Gi1/0/2', face: 'front' }
    ]
  },
  {
    resource: { id: 'panel', name: 'Patch Panel', kind: 'patch_panel' },
    ports: [
      { id: 'p1f', resource_id: 'panel', port_number: '1-F', face: 'front' },
      { id: 'p1r', resource_id: 'panel', port_number: '1-R', face: 'rear' }
    ]
  },
  {
    resource: { id: 'server', name: 'Server', kind: 'server' },
    ports: [{ id: 'nic1', resource_id: 'server', port_number: 'NIC1', face: 'front' }]
  }
];

const edges = [
  { id: 'cable-1', source_port_id: 'a1', target_port_id: 'p1f', type: 'cable', label: 'Fiber 1' },
  { id: 'through-1', source_port_id: 'p1f', target_port_id: 'p1r', type: 'internal', label: 'Panel through' },
  { id: 'cable-2', source_port_id: 'p1r', target_port_id: 'nic1', type: 'cable', label: 'Fiber 2' }
];

test('builds a visible node and edge layout grouped by Resource', () => {
  const graph = buildPhysicalPortGraph(resources, edges);

  assert.equal(graph.nodes.length, 5);
  assert.equal(graph.groups.length, 3);
  assert.equal(graph.edges.length, 3);
  assert.ok(graph.width > 640);
  assert.ok(graph.height >= 220);
  assert.ok(graph.edges.some((edge) => edge.type === 'internal'));
  assert.ok(graph.edges.every((edge) => edge.path.startsWith('M ')));
  assert.ok(graph.nodes.find((node) => node.port.id === 'p1r').x > graph.nodes.find((node) => node.port.id === 'a1').x);
});

test('ignores edges whose endpoints are not represented in the graph', () => {
  const graph = buildPhysicalPortGraph(resources, [
    ...edges,
    { id: 'orphan', source_port_id: 'not-loaded', target_port_id: 'nic1', type: 'cable' }
  ]);

  assert.equal(graph.edges.length, 3);
});

test('traces a multi-hop path through a patch panel in either direction', () => {
  const ports = Object.fromEntries(resources.flatMap((group) => group.ports).map((port) => [port.id, port]));
  const forward = findPortRoute('a1', 'nic1', edges, ports);
  assert.deepEqual(forward.ports, ['a1', 'p1f', 'p1r', 'nic1']);
  assert.deepEqual(forward.edges.map((edge) => edge.id), ['cable-1', 'through-1', 'cable-2']);

  const backward = findPortRoute('nic1', 'a1', edges, ports);
  assert.deepEqual(backward.ports, ['nic1', 'p1r', 'p1f', 'a1']);
});

test('reports identical, missing, and disconnected Port selections safely', () => {
  const ports = { a1: {}, nic1: {} };
  assert.deepEqual(findPortRoute('a1', 'a1', [], ports), { ports: ['a1'], edges: [] });
  assert.equal(findPortRoute('missing', 'a1', [], ports), null);
  assert.deepEqual(findPortRoute('a1', 'nic1', [], ports), { ports: [], edges: [] });
});
