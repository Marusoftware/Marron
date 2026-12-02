export const mapModes = [
  { id: 'overview', label: 'インフラ全体', icon: '◎' },
  { id: 'physical', label: '物理配線', icon: '⌁' },
  { id: 'physical_ports', label: 'Port配線', icon: '⛓' },
  { id: 'network', label: 'ネットワーク', icon: '⌘' },
  { id: 'rack', label: 'Rack View', icon: '▤' },
  { id: 'resource', label: 'Resource View', icon: '▦' },
  { id: 'vlan', label: 'VLAN / L2Domain', icon: '◈' }
];

export const networkCollections = [
  ['interfaces', '/interfaces'],
  ['ports', '/ports'],
  ['portLinks', '/port-links'],
  ['racks', '/racks'],
  ['interfaceRelations', '/interface-relations'],
  ['vrfs', '/vrfs'],
  ['l2Domains', '/l2-domains'],
  ['vlans', '/vlans'],
  ['interfaceMemberships', '/interface-l2-domain-memberships'],
  ['bridgeMemberships', '/bridge-vlan-memberships'],
  ['cables', '/cables'],
  ['connections', '/connections'],
  ['prefixes', '/ipam/prefixes'],
  ['addresses', '/ipam/addresses'],
  ['assignments', '/ipam/assignments'],
  ['discoveryCandidates', '/discovery/candidates'],
  ['authorizations', '/discovery/authorizations'],
  ['adapters', '/adapters'],
  ['protections', '/operations/protections']
];

export function buildResourceNodes(resources) {
  const columns = Math.max(1, Math.ceil(Math.sqrt(resources.length)));
  return resources.map((resource, index) => ({
    ...resource,
    x: resource.placement?.x ?? 120 + (index % columns) * 235,
    y: resource.placement?.y ?? 100 + Math.floor(index / columns) * 170,
    width: 188,
    height: 88
  }));
}

export function getDensity(zoom) {
  if (zoom < 0.7) return 'low';
  if (zoom < 1.15) return 'medium';
  return 'high';
}

export function resourceTone(kind) {
  const value = String(kind || '').toLowerCase();
  if (value.includes('switch') || value.includes('router')) return 'network';
  if (value.includes('rack')) return 'rack';
  if (value.includes('server') || value.includes('host')) return 'server';
  return 'resource';
}
