<script>
  import { createEventDispatcher } from 'svelte';
  import { resourceTone } from '../lib/map.js';

  export let nodes = [];
  export let entities = [];
  export let groups = [];
  export let relations = [];
  export let selectedResourceId = '';
  export let density = 'medium';
  export let mode = 'overview';
  export let interfaceCountByResource = {};
  export let portCountByResource = {};
  export let protectionByResource = {};
  export let discoveryByResource = {};
  export let driftByResource = {};

  const dispatch = createEventDispatcher();
  let svg;
  let dragging = null;
  let suppressClick = false;

  $: allNodes = [...nodes, ...entities];
  $: nodeById = new Map(allNodes.map((node) => [node.id, node]));
  $: visibleRelations = relations.map((relation) => ({
    ...relation,
    source_id: relation.source_id || relation.source_resource_id,
    target_id: relation.target_id || relation.target_resource_id
  })).filter((relation) => nodeById.has(relation.source_id) && nodeById.has(relation.target_id));
  $: groupRegions = groups.map((group) => {
    const members = group.group_kind === 'resource'
      ? nodes.filter((node) => group.members?.some((member) => member.member_kind === 'resource' && member.member_id === node.id))
      : entities.filter((node) => node.entity_kind === group.group_kind && group.members?.some((member) => member.member_kind === group.group_kind && member.member_id === node.entity_id));
    if (!members.length) return null;
    const left = Math.min(...members.map((node) => node.x)) - 16;
    const top = Math.min(...members.map((node) => node.y)) - 30;
    const right = Math.max(...members.map((node) => node.x + node.width)) + 16;
    const bottom = Math.max(...members.map((node) => node.y + node.height)) + 16;
    return { id: group.id, name: group.name, color: group.color, x: left, y: top, width: right - left, height: bottom - top };
  }).filter(Boolean);
  $: mapHeight = Math.max(700, ...allNodes.map((node) => node.y + node.height + 90));

  function pointFor(event) {
    const bounds = svg.getBoundingClientRect();
    return {
      x: Math.max(24, Math.min(970, ((event.clientX - bounds.left) / bounds.width) * 1000)),
      y: Math.max(24, Math.min(mapHeight - 24, ((event.clientY - bounds.top) / bounds.height) * mapHeight))
    };
  }

  function beginDrag(node, event) {
    if (event.button !== 0) return;
    const point = pointFor(event);
    dragging = { id: node.id, dx: point.x - node.x, dy: point.y - node.y, moved: false };
    event.currentTarget.setPointerCapture?.(event.pointerId);
  }

  function moveDrag(event) {
    if (!dragging) return;
    const point = pointFor(event);
    const x = Math.max(10, Math.min(780, point.x - dragging.dx));
    const nodeHeight = nodeById.get(dragging.id)?.height || 88;
    const y = Math.max(10, Math.min(mapHeight - nodeHeight - 10, point.y - dragging.dy));
    if (Math.abs(x - (nodeById.get(dragging.id)?.x || 0)) > 2 || Math.abs(y - (nodeById.get(dragging.id)?.y || 0)) > 2) {
      dragging.moved = true;
    }
    nodes = nodes.map((item) => item.id === dragging.id ? { ...item, x, y } : item);
    dispatch('move', { id: dragging.id, x, y });
  }

  function endDrag() {
    if (dragging?.moved) {
      const node = nodeById.get(dragging.id);
      if (node) dispatch('layout', { resource_id: node.id, x: node.x, y: node.y, pinned: true });
      suppressClick = true;
    }
    dragging = null;
  }

  function selectNode(node, event) {
    if (suppressClick) {
      suppressClick = false;
      return;
    }
    if (dragging?.moved) return;
    dispatch('select', { node, additive: event.metaKey || event.ctrlKey });
  }

  function handleNodeKeydown(node, event) {
    if (event.key === 'Enter' || event.key === ' ') {
      event.preventDefault();
      dispatch('select', { node, additive: event.metaKey || event.ctrlKey });
    }
  }

  function selectEntity(entity, event) {
    dispatch('entityselect', { entity, additive: event.metaKey || event.ctrlKey });
  }

  function handleEntityKeydown(entity, event) {
    if (event.key === 'Enter' || event.key === ' ') {
      event.preventDefault();
      dispatch('entityselect', { entity, additive: event.metaKey || event.ctrlKey });
    }
  }
</script>

<div class="map-viewport">
  <svg
    bind:this={svg}
    viewBox={`0 0 1000 ${mapHeight}`}
    role="application"
    aria-label="インフラストラクチャマップ"
    on:pointermove={moveDrag}
    on:pointerup={endDrag}
    on:pointercancel={endDrag}
  >
    <defs>
      <pattern id="map-grid" width="28" height="28" patternUnits="userSpaceOnUse">
        <circle cx="1" cy="1" r="1" fill="#dfe5ef" />
      </pattern>
      <filter id="node-shadow" x="-25%" y="-25%" width="150%" height="160%">
        <feDropShadow dx="0" dy="5" stdDeviation="5" flood-color="#1d2b49" flood-opacity="0.10" />
      </filter>
    </defs>
    <rect width="1000" height={mapHeight} fill="url(#map-grid)" />

    <g class="map-group-regions">
      {#each groupRegions as group (group.id)}
        <rect x={group.x} y={group.y} width={group.width} height={group.height} rx="18" style={`fill:${group.color}12;stroke:${group.color}`} />
        <text x={group.x + 10} y={group.y + 17} style={`fill:${group.color}`}>{group.name}</text>
      {/each}
    </g>

    <g class="map-edges">
      {#each visibleRelations as relation (relation.id)}
        {@const source = nodeById.get(relation.source_id)}
        {@const target = nodeById.get(relation.target_id)}
        {@const sourceX = source.x + (source.width || 188) / 2}
        {@const targetX = target.x + (target.width || 188) / 2}
        {@const sourceY = source.y + (source.height || 88) / 2}
        {@const targetY = target.y + (target.height || 88) / 2}
        <path
          d={`M ${sourceX} ${sourceY} C ${(sourceX + targetX) / 2} ${sourceY}, ${(sourceX + targetX) / 2} ${targetY}, ${targetX} ${targetY}`}
          class:physical={relation.plane === 'physical'}
          class:logical={relation.plane !== 'physical'}
        />
        {#if density === 'high' || (mode === 'physical' && density !== 'low')}
          <text x={(sourceX + targetX) / 2} y={(sourceY + targetY) / 2 - 8} class="edge-label">{relation.kind}</text>
        {/if}
      {/each}
    </g>

    {#each nodes as node (node.id)}
      {@const tone = resourceTone(node.kind)}
      {@const selected = selectedResourceId === node.id}
      {@const protection = protectionByResource[node.id]}
      {@const discovered = discoveryByResource[node.id]}
      {@const driftCount = driftByResource[node.id] || 0}
      <g
        transform={`translate(${node.x}, ${node.y})`}
        class="map-node"
        class:selected
        data-node-id={node.id}
        role="button"
        tabindex="0"
        on:pointerdown={(event) => beginDrag(node, event)}
        on:click={(event) => selectNode(node, event)}
        on:keydown={(event) => handleNodeKeydown(node, event)}
      >
        <rect x="0" y="0" width={node.width || 188} height={node.height || 88} rx="13" class={`node-card ${tone}`} filter="url(#node-shadow)" />
        <circle cx="18" cy="18" r="4" class="node-status" class:warning={node.lifecycle !== 'active'} />
        <text x="30" y="22" class="node-kind">{node.kind}</text>
        <text x="14" y="48" class="node-name">{node.name.length > 22 ? `${node.name.slice(0, 21)}…` : node.name}</text>
        {#if density !== 'low'}
          <text x="14" y="68" class="node-meta">
            {#if mode === 'physical'}{portCountByResource[node.id] || 0} Ports{/if}
            {#if mode === 'network'}{interfaceCountByResource[node.id] || 0} Interfaces{/if}
            {#if mode !== 'physical' && mode !== 'network'}{node.lifecycle || '—'}{/if}
          </text>
        {/if}
        {#if protection}
          <rect x="112" y="9" width="66" height="18" rx="9" class="protection-chip" />
          <text x="145" y="21" text-anchor="middle" class="protection-label">{protection.protection_kind === 'maintenance' ? 'MAINT' : 'WORK'}</text>
        {/if}
        {#if discovered || driftCount > 0}
          <text x="14" y={node.height - 7} class="node-signals">{#if discovered}DISC{/if}{#if discovered && driftCount > 0} · {/if}{#if driftCount > 0}DRIFT {driftCount}{/if}</text>
        {/if}
        {#if selected}
          <rect x="-4" y="-4" width={(node.width || 188) + 8} height={(node.height || 88) + 8} rx="16" class="selection-ring" />
        {/if}
      </g>
    {/each}

    {#each entities as entity (entity.id)}
      <g
        transform={`translate(${entity.x}, ${entity.y})`}
        class="map-node map-entity"
        role="button"
        tabindex="0"
        data-entity-id={entity.entity_id}
        on:click={(event) => selectEntity(entity, event)}
        on:keydown={(event) => handleEntityKeydown(entity, event)}
      >
        <rect x="0" y="0" width={entity.width || 184} height={entity.height || 82} rx="13" class="node-card entity-card" filter="url(#node-shadow)" />
        <text x="14" y="20" class="node-kind">{entity.kind}</text>
        <text x="14" y="46" class="node-name">{entity.name?.length > 22 ? `${entity.name.slice(0, 21)}…` : entity.name}</text>
        {#if density !== 'low' && entity.detail}
          <text x="14" y="66" class="node-meta">{String(entity.detail).slice(0, 28)}</text>
        {/if}
      </g>
    {/each}

    {#if nodes.length === 0 && entities.length === 0}
      <g transform="translate(500 340)">
        <circle r="38" fill="#eef1ff" />
        <text text-anchor="middle" y="8" class="empty-mark">◎</text>
        <text text-anchor="middle" y="72" class="empty-title">Resourceがまだありません</text>
        <text text-anchor="middle" y="96" class="empty-hint">DiscoveryまたはResource登録後にここへ表示されます</text>
      </g>
    {/if}
  </svg>
  <div class="map-watermark">MARRON INFRASTRUCTURE</div>
</div>

<style>
  .map-viewport { position: relative; height: 100%; min-height: 440px; overflow: hidden; border-radius: 18px; background: #fbfcfe; touch-action: pan-y; }
  svg { display: block; width: 100%; height: 100%; min-height: 440px; }
  .map-edges path { fill: none; stroke-width: 2.5; }
  .map-group-regions rect { stroke-width: 1.5; stroke-dasharray: 7 5; }
  .map-group-regions text { font-size: 10px; font-weight: 800; letter-spacing: .04em; }
  .map-edges path.logical { stroke: #8c9abd; stroke-dasharray: 7 6; }
  .map-edges path.physical { stroke: #d18a58; stroke-width: 3; }
  .edge-label { fill: #77849a; font-size: 10px; font-weight: 600; }
  .map-node { cursor: grab; outline: none; }
  .map-node:active { cursor: grabbing; }
  .node-card { stroke-width: 1.2; }
  .node-card.resource { fill: #ffffff; stroke: #dce3ef; }
  .node-card.server { fill: #f6f7ff; stroke: #cbd2fb; }
  .node-card.network { fill: #eff9ff; stroke: #b9e0f3; }
  .node-card.rack { fill: #f5f4ff; stroke: #d2cafa; }
  .node-card.entity-card { fill: #f2f7ff; stroke: #c8d7f0; }
  .node-status { fill: #2cab84; }
  .node-status.warning { fill: #e5a14b; }
  .node-kind { fill: #78869b; font-size: 10px; font-weight: 700; text-transform: uppercase; letter-spacing: .07em; }
  .node-name { fill: #1d2940; font-size: 14px; font-weight: 700; }
  .node-meta { fill: #7c889c; font-size: 10px; }
  .node-signals { fill: #6778bd; font-size: 9px; font-weight: 800; letter-spacing: .04em; }
  .selection-ring { fill: none; stroke: #586fe2; stroke-width: 2.5; stroke-dasharray: 4 3; }
  .protection-chip { fill: #fbebd6; stroke: #e9d1ab; }
  .protection-label { fill: #98621e; font-size: 8px; font-weight: 800; }
  .empty-mark { fill: #6778dc; font-size: 34px; }
  .empty-title { fill: #34415a; font-size: 16px; font-weight: 700; }
  .empty-hint { fill: #8591a5; font-size: 11px; }
  .map-watermark { position: absolute; right: 18px; bottom: 14px; color: #c0c8d6; font-size: 9px; letter-spacing: .18em; pointer-events: none; }
</style>
