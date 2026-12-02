<script>
  import { createEventDispatcher } from 'svelte';

  export let resources = [];
  export let ports = [];
  export let connections = [];
  export let portLinks = [];
  export let cables = [];
  export let busy = false;

  const dispatch = createEventDispatcher();
  let expandedResources = {};
  let sourcePortId = '';
  let targetPortId = '';
  let cableId = '';
  let linkSourcePortId = '';
  let linkTargetPortId = '';
  let startPortId = '';
  let endPortId = '';

  $: resourceById = Object.fromEntries(resources.map((resource) => [resource.id, resource]));
  $: portById = Object.fromEntries(ports.map((port) => [port.id, port]));
  $: cableById = Object.fromEntries(cables.map((cable) => [cable.id, cable]));
  $: groupedPorts = resources.map((resource) => ({
    resource,
    ports: ports.filter((port) => port.resource_id === resource.id).sort((a, b) => a.port_number.localeCompare(b.port_number, undefined, { numeric: true }))
  })).filter((group) => group.ports.length);
  $: linkSourceResourceId = portById[linkSourcePortId]?.resource_id || '';
  $: linkTargetOptions = ports.filter((port) => port.resource_id === linkSourceResourceId && port.id !== linkSourcePortId);
  $: topologyEdges = [
    ...connections.filter((connection) => connection.state === 'connected').map((connection) => ({
      id: connection.id,
      source_port_id: connection.source_port_id,
      target_port_id: connection.target_port_id,
      type: 'cable',
      state: connection.state,
      cable: cableById[connection.cable_id],
      label: cableById[connection.cable_id]?.label || cableById[connection.cable_id]?.cable_type || 'Cable connection'
    })),
    ...portLinks.map((link) => ({
      id: link.id,
      source_port_id: link.source_port_id,
      target_port_id: link.target_port_id,
      type: 'internal',
      label: 'Patch panel pass-through'
    }))
  ].filter((edge) => portById[edge.source_port_id] && portById[edge.target_port_id]);
  $: route = findRoute(startPortId, endPortId, topologyEdges, portById);

  function portName(portId) {
    const port = portById[portId];
    if (!port) return 'Unknown Port';
    const owner = resourceById[port.resource_id];
    return `${owner?.name || 'Resource'} · ${port.port_number}`;
  }

  function resourceName(resourceId) {
    return resourceById[resourceId]?.name || 'Unknown Resource';
  }

  function findRoute(fromId, toId, edges, knownPorts) {
    if (!fromId || !toId || !knownPorts[fromId] || !knownPorts[toId]) return null;
    if (fromId === toId) return { ports: [fromId], edges: [] };
    const adjacency = new Map();
    for (const edge of edges) {
      adjacency.set(edge.source_port_id, [...(adjacency.get(edge.source_port_id) || []), edge]);
      adjacency.set(edge.target_port_id, [...(adjacency.get(edge.target_port_id) || []), edge]);
    }
    const queue = [fromId];
    const previous = new Map([[fromId, null]]);
    while (queue.length) {
      const current = queue.shift();
      if (current === toId) break;
      for (const edge of adjacency.get(current) || []) {
        const next = edge.source_port_id === current ? edge.target_port_id : edge.source_port_id;
        if (previous.has(next)) continue;
        previous.set(next, { portId: current, edge });
        queue.push(next);
      }
    }
    if (!previous.has(toId)) return { ports: [], edges: [] };
    const pathPorts = [toId];
    const pathEdges = [];
    let cursor = toId;
    while (cursor !== fromId) {
      const step = previous.get(cursor);
      pathEdges.push(step.edge);
      cursor = step.portId;
      pathPorts.push(cursor);
    }
    return { ports: pathPorts.reverse(), edges: pathEdges.reverse() };
  }

  function submitConnection(event) {
    event.preventDefault();
    if (!sourcePortId || !targetPortId || sourcePortId === targetPortId) return;
    dispatch('connectPorts', {
      source_port_id: sourcePortId,
      target_port_id: targetPortId,
      cable_id: cableId || null,
      state: 'connected'
    });
  }

  function submitPortLink(event) {
    event.preventDefault();
    if (!linkSourcePortId || !linkTargetPortId) return;
    dispatch('createPortLink', {
      source_port_id: linkSourcePortId,
      target_port_id: linkTargetPortId,
      kind: 'patch_panel_through'
    });
  }
</script>

<div class="space-y-5 bg-slate-50 p-4">
  <section class="rounded-xl border border-line bg-white p-4">
    <div class="flex flex-wrap items-start justify-between gap-2">
      <div><p class="eyebrow">Port topology</p><h3 class="mt-1 text-sm font-bold">物理Port一覧</h3><p class="mt-1 text-xs text-muted">Portを独立したノードとして機器ごとに展開できます。</p></div>
      <div class="flex gap-2 text-xs"><span class="rounded-lg bg-indigo-50 px-2.5 py-1.5 font-semibold text-indigo-700">{ports.length} Ports</span><span class="rounded-lg bg-emerald-50 px-2.5 py-1.5 font-semibold text-emerald-700">{connections.filter((item) => item.state === 'connected').length} Connections</span></div>
    </div>
    <div class="mt-4 space-y-2">
      {#each groupedPorts as group (group.resource.id)}
        <div class="overflow-hidden rounded-lg border border-line">
          <button class="flex w-full items-center justify-between gap-3 bg-white px-3 py-2.5 text-left hover:bg-slate-50" on:click={() => expandedResources = { ...expandedResources, [group.resource.id]: !expandedResources[group.resource.id] }}>
            <span class="min-w-0"><b class="block truncate text-xs">{group.resource.name}</b><small class="text-[10px] text-muted">{group.resource.kind} · {group.ports.length} Ports</small></span>
            <span class="text-xs text-brand">{expandedResources[group.resource.id] ? '折りたたむ −' : 'Portを展開 ＋'}</span>
          </button>
          {#if expandedResources[group.resource.id]}
            <div class="grid grid-cols-1 gap-2 border-t border-line bg-slate-50 p-3 sm:grid-cols-2 xl:grid-cols-3">
              {#each group.ports as port (port.id)}
                <div class="port-node-card">
                  <div class="flex items-center justify-between gap-2"><b class="text-xs">{port.port_number}</b><span class="rounded bg-white px-1.5 py-0.5 text-[9px] text-muted">{port.admin_state}</span></div>
                  <p class="mt-1 truncate text-[10px] text-slate-500">{port.description || port.position || port.connector || '名称・位置情報なし'}</p>
                  <p class="mt-1 truncate font-mono text-[9px] text-slate-400">{port.id}</p>
                </div>
              {/each}
            </div>
          {/if}
        </div>
      {/each}
      {#if !groupedPorts.length}<p class="py-6 text-center text-xs text-muted">Portは登録されていません。</p>{/if}
    </div>
  </section>

  <section class="rounded-xl border border-line bg-white p-4">
    <div><p class="eyebrow">Physical edges</p><h3 class="mt-1 text-sm font-bold">Port間の接続</h3><p class="mt-1 text-xs text-muted">外部ケーブル接続と、パッチパネル内の前面・背面リンクを別々に表示します。</p></div>
    <div class="mt-3 space-y-2">
      {#each connections as connection (connection.id)}
        {#if portById[connection.source_port_id] && portById[connection.target_port_id]}
          <div class="port-edge-row">
            <div class="port-edge-node"><b>{portName(connection.source_port_id)}</b><small>{resourceName(portById[connection.source_port_id].resource_id)}</small></div>
            <div class="port-edge-link"><span>{cableById[connection.cable_id]?.label || cableById[connection.cable_id]?.cable_type || 'Cable'} · {connection.state}</span><i></i></div>
            <div class="port-edge-node"><b>{portName(connection.target_port_id)}</b><small>{resourceName(portById[connection.target_port_id].resource_id)}</small></div>
          </div>
        {/if}
      {/each}
      {#each portLinks as link (link.id)}
        {#if portById[link.source_port_id] && portById[link.target_port_id]}
          <div class="port-edge-row">
            <div class="port-edge-node"><b>{portName(link.source_port_id)}</b><small>{resourceName(portById[link.source_port_id].resource_id)}</small></div>
            <div class="port-edge-link internal"><span>内部パススルー</span><i></i><button on:click={() => dispatch('removePortLink', { link_id: link.id })}>削除</button></div>
            <div class="port-edge-node"><b>{portName(link.target_port_id)}</b><small>{resourceName(portById[link.target_port_id].resource_id)}</small></div>
          </div>
        {/if}
      {/each}
      {#if !connections.length && !portLinks.length}<p class="py-5 text-center text-xs text-muted">Port間の接続はありません。</p>{/if}
    </div>
  </section>

  <section class="grid grid-cols-1 gap-4 xl:grid-cols-2">
    <div class="rounded-xl border border-line bg-white p-4">
      <p class="eyebrow">Cable connection</p><h3 class="mt-1 text-sm font-bold">外部Portを接続</h3>
      <form class="mt-3 space-y-2" on:submit={submitConnection}>
        <label class="block"><span class="field-label">始点Port</span><select class="input" bind:value={sourcePortId} required><option value="">選択</option>{#each ports as port}<option value={port.id}>{portName(port.id)}</option>{/each}</select></label>
        <label class="block"><span class="field-label">終点Port</span><select class="input" bind:value={targetPortId} required><option value="">選択</option>{#each ports as port}<option value={port.id}>{portName(port.id)}</option>{/each}</select></label>
        <label class="block"><span class="field-label">Cable（任意）</span><select class="input" bind:value={cableId}><option value="">ケーブル未指定</option>{#each cables as cable}<option value={cable.id}>{cable.label || cable.cable_type}</option>{/each}</select></label>
        <button class="btn-primary w-full" disabled={busy || !sourcePortId || !targetPortId || sourcePortId === targetPortId}>Port間を接続</button>
      </form>
    </div>
    <div class="rounded-xl border border-line bg-white p-4">
      <p class="eyebrow">Patch panel</p><h3 class="mt-1 text-sm font-bold">パネル内のPortを接続</h3><p class="mt-1 text-xs text-muted">同一Resource上の前面Portと背面Portを内部リンクとして登録します。</p>
      <form class="mt-3 space-y-2" on:submit={submitPortLink}>
        <label class="block"><span class="field-label">前面 / 接続元Port</span><select class="input" bind:value={linkSourcePortId} required><option value="">選択</option>{#each ports as port}<option value={port.id}>{portName(port.id)}</option>{/each}</select></label>
        <label class="block"><span class="field-label">背面 / 接続先Port（同一機器）</span><select class="input" bind:value={linkTargetPortId} required><option value="">選択</option>{#each linkTargetOptions as port}<option value={port.id}>{portName(port.id)}</option>{/each}</select></label>
        <button class="btn-primary w-full" disabled={busy || !linkSourcePortId || !linkTargetPortId}>内部リンクを登録</button>
      </form>
    </div>
  </section>

  <section class="rounded-xl border border-line bg-white p-4">
    <p class="eyebrow">Path tracing</p><h3 class="mt-1 text-sm font-bold">Port間の経路を追跡</h3>
    <div class="mt-3 grid grid-cols-1 gap-2 md:grid-cols-2">
      <label><span class="field-label">始点Port</span><select class="input" bind:value={startPortId}><option value="">選択</option>{#each ports as port}<option value={port.id}>{portName(port.id)}</option>{/each}</select></label>
      <label><span class="field-label">終点Port</span><select class="input" bind:value={endPortId}><option value="">選択</option>{#each ports as port}<option value={port.id}>{portName(port.id)}</option>{/each}</select></label>
    </div>
    {#if route}
      {#if route.ports.length}
        <div class="mt-4 space-y-2">
          {#each route.ports as portId, index}
            <div class="flex items-center gap-2 rounded-lg border border-line bg-slate-50 px-3 py-2"><span class="grid h-6 w-6 shrink-0 place-items-center rounded-full bg-indigo-100 text-[10px] font-bold text-indigo-700">{index + 1}</span><div class="min-w-0"><b class="block truncate text-xs">{portName(portId)}</b><small class="text-[10px] text-muted">{resourceName(portById[portId].resource_id)}</small></div></div>
            {#if route.edges[index]}<div class="ml-6 border-l-2 border-dashed border-indigo-200 py-1 pl-4 text-[10px] font-semibold text-slate-500">{route.edges[index].label}</div>{/if}
          {/each}
        </div>
      {:else}
        <p class="mt-3 rounded-lg bg-amber-50 p-3 text-xs text-amber-800">登録済みConnection / PortLinkから経路が見つかりません。</p>
      {/if}
    {/if}
  </section>
</div>

<style>
  .port-node-card { min-width: 0; border: 1px solid #cfd7eb; border-left: 4px solid #6879d7; border-radius: 8px; background: white; padding: 9px; }
  .port-edge-row { display: grid; grid-template-columns: minmax(0, 1fr) minmax(90px, .7fr) minmax(0, 1fr); align-items: center; gap: 8px; border: 1px solid #e7eaf1; border-radius: 9px; padding: 9px; }
  .port-edge-node { min-width: 0; border: 1px solid #d9dfed; border-radius: 7px; background: #f8f9ff; padding: 8px; }
  .port-edge-node b, .port-edge-node small { display: block; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .port-edge-node b { color: #34415d; font-size: 10px; }
  .port-edge-node small { margin-top: 3px; color: #8792a7; font-size: 9px; }
  .port-edge-link { display: grid; justify-items: center; gap: 4px; color: #6676c8; font-size: 9px; text-align: center; }
  .port-edge-link i { width: 100%; border-top: 2px solid #8c9be5; }
  .port-edge-link.internal { color: #a36a29; }
  .port-edge-link.internal i { border-top-style: dashed; border-color: #d6a15e; }
  .port-edge-link button { color: #b45353; font-size: 9px; }
  @media (max-width: 560px) { .port-edge-row { grid-template-columns: minmax(0, 1fr); } .port-edge-link i { width: 60%; } }
</style>
