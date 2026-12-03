const NODE_WIDTH = 188;
const NODE_HEIGHT = 48;
const COLUMN_GAP = 260;
const ROW_GAP = 76;

export function findPortRoute(fromId, toId, edges, knownPorts) {
  const hasPort = (id) => knownPorts instanceof Map
    ? knownPorts.has(id)
    : Object.hasOwn(knownPorts || {}, id);

  if (!fromId || !toId || !hasPort(fromId) || !hasPort(toId)) return null;
  if (fromId === toId) return { ports: [fromId], edges: [] };

  const adjacency = new Map();
  for (const edge of edges) {
    adjacency.set(edge.source_port_id, [...(adjacency.get(edge.source_port_id) || []), edge]);
    adjacency.set(edge.target_port_id, [...(adjacency.get(edge.target_port_id) || []), edge]);
  }

  const queue = [fromId];
  const previous = new Map([[fromId, null]]);
  let cursorIndex = 0;
  while (cursorIndex < queue.length) {
    const current = queue[cursorIndex++];
    if (current === toId) break;
    for (const edge of adjacency.get(current) || []) {
      const next = edge.source_port_id === current ? edge.target_port_id : edge.source_port_id;
      if (previous.has(next) || !hasPort(next)) continue;
      previous.set(next, { portId: current, edge });
      queue.push(next);
    }
  }

  if (!previous.has(toId)) return { ports: [], edges: [] };
  const ports = [toId];
  const pathEdges = [];
  let cursor = toId;
  while (cursor !== fromId) {
    const step = previous.get(cursor);
    pathEdges.push(step.edge);
    cursor = step.portId;
    ports.push(cursor);
  }
  return { ports: ports.reverse(), edges: pathEdges.reverse() };
}

function cubicPoint(start, firstControl, secondControl, end, t = 0.5) {
  const inverse = 1 - t;
  const a = inverse ** 3;
  const b = 3 * inverse ** 2 * t;
  const c = 3 * inverse * t ** 2;
  const d = t ** 3;
  return {
    x: a * start.x + b * firstControl.x + c * secondControl.x + d * end.x,
    y: a * start.y + b * firstControl.y + c * secondControl.y + d * end.y
  };
}

export function buildPhysicalPortGraph(groupedPorts, edges) {
  const nodes = [];
  const groups = [];
  const nodeByPortId = new Map();

  groupedPorts.filter((group) => group.ports.length > 0).forEach((group, groupIndex) => {
    const x = 28 + groupIndex * COLUMN_GAP;
    groups.push({
      id: group.resource.id,
      label: group.resource.name,
      kind: group.resource.kind,
      x: x + NODE_WIDTH / 2,
      y: 28,
      count: group.ports.length
    });

    group.ports.forEach((port, portIndex) => {
      const node = {
        port,
        resourceName: group.resource.name,
        x,
        y: 56 + portIndex * ROW_GAP,
        width: NODE_WIDTH,
        height: NODE_HEIGHT,
        centerX: x + NODE_WIDTH / 2,
        centerY: 56 + portIndex * ROW_GAP + NODE_HEIGHT / 2
      };
      nodes.push(node);
      nodeByPortId.set(port.id, node);
    });
  });

  const graphEdges = edges.flatMap((edge, index) => {
    const source = nodeByPortId.get(edge.source_port_id);
    const target = nodeByPortId.get(edge.target_port_id);
    if (!source || !target) return [];

    let start;
    let end;
    let firstControl;
    let secondControl;
    if (Math.abs(source.centerX - target.centerX) < 1) {
      const direction = target.centerY >= source.centerY ? 1 : -1;
      start = { x: source.centerX, y: source.centerY + direction * (NODE_HEIGHT / 2) };
      end = { x: target.centerX, y: target.centerY - direction * (NODE_HEIGHT / 2) };
      firstControl = { x: start.x + 34, y: start.y + (end.y - start.y) / 3 };
      secondControl = { x: end.x + 34, y: end.y - (end.y - start.y) / 3 };
    } else {
      const direction = target.centerX > source.centerX ? 1 : -1;
      start = {
        x: source.centerX + direction * (NODE_WIDTH / 2),
        y: source.centerY
      };
      end = {
        x: target.centerX - direction * (NODE_WIDTH / 2),
        y: target.centerY
      };
      const bend = (end.x - start.x) * 0.42;
      firstControl = { x: start.x + bend, y: start.y };
      secondControl = { x: end.x - bend, y: end.y };
    }

    const midpoint = cubicPoint(start, firstControl, secondControl, end);
    return [{
      ...edge,
      key: edge.id || `${edge.source_port_id}-${edge.target_port_id}-${index}`,
      path: `M ${start.x} ${start.y} C ${firstControl.x} ${firstControl.y}, ${secondControl.x} ${secondControl.y}, ${end.x} ${end.y}`,
      labelX: midpoint.x,
      labelY: midpoint.y - 7
    }];
  });

  const widest = Math.max(1, groups.length);
  const tallest = Math.max(1, ...groups.map((group) => group.count));
  return {
    width: Math.max(640, 56 + widest * COLUMN_GAP),
    height: Math.max(220, 100 + tallest * ROW_GAP),
    nodes,
    groups,
    edges: graphEdges
  };
}
