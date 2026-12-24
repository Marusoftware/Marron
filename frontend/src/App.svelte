<script>
  import { onMount } from 'svelte';
  import MapCanvas from './components/MapCanvas.svelte';
  import PhysicalPortView from './components/PhysicalPortView.svelte';
  import RackView from './components/RackView.svelte';
  import ReconciliationView from './components/ReconciliationView.svelte';
  import StatCard from './components/StatCard.svelte';
  import StatusBadge from './components/StatusBadge.svelte';
  import { api, clearToken, getToken, optionalList, setToken } from './lib/api.js';
  import { buildResourceNodes, getDensity, mapModes, networkCollections } from './lib/map.js';

  let token = getToken();
  let authenticated = false;
  let username = '';
  let password = '';
  let currentUser = null;
  let page = 'map';
  let mode = 'overview';
  let loading = false;
  let error = '';
  let notice = '';

  let maps = [];
  let activeMapId = '';
  let views = [];
  let activeViewId = '';
  let graph = { resources: [], relations: [] };
  let collections = {};
  let collectionStatus = {};
  let zoom = 1;
  let positions = {};
  let selectedResourceIds = [];
  let selectedResource = null;
  let selectedNetworkEntity = null;
  let selectedResourceExtras = { drift: [], observations: [], snapshots: [] };
  let plans = [];
  let activePlan = null;
  let protections = [];
  let mapGroups = [];
  let candidateObservations = {};

  let mapName = 'Infrastructure';
  let planDialog = false;
  let groupDialog = false;
  let groupName = '';
  let groupKind = 'resource';
  let groupColor = '#6477d8';
  let groupMemberIds = [];
  let planTitle = '';
  let planAuthorizationIds = {};
  let planOperation = 'network.configure';
  let adapterId = 'linux-native';
  let desiredStateText = '{\n  "action": "set_mtu",\n  "interface": "eth0",\n  "mtu": 1500\n}';
  let approvalComment = '';
  let protectionReason = '';
  let protectionKind = 'human_work';
  let protectionExpiryHours = '';
  let busyAction = '';

  $: resourceInventory = graph.resources || [];
  $: mapNodes = buildResourceNodes(resourceInventory).map((node, index) => ({
    ...node,
    ...(positions[node.id] || {}),
    ...(mode === 'vlan' || mode === 'network' ? { x: 28, y: 72 + index * 112, width: 176, height: 82 } : {})
  }));
  $: mapEntities = mode === 'vlan' ? [
    ...(collections.vlans || []).map((item, index) => ({
      ...item,
      id: `vlan:${item.id}`,
      entity_id: item.id,
      entity_kind: 'vlan',
      kind: 'VLAN',
      name: `VLAN ${item.vlan_id}`,
      detail: item.name || item.description || item.resource_id,
      x: 355,
      y: 72 + index * 112,
      width: 184,
      height: 82
    })),
    ...(collections.l2Domains || []).map((item, index) => ({
      ...item,
      id: `l2_domain:${item.id}`,
      entity_id: item.id,
      entity_kind: 'l2_domain',
      kind: 'L2Domain',
      detail: item.description || item.domain_kind || item.scope || '',
      x: 680,
      y: 72 + index * 112,
      width: 184,
      height: 82
    }))
  ] : mode === 'network' ? [
    ...(collections.interfaces || []).map((item, index) => ({
      ...item,
      id: `interface:${item.id}`,
      entity_id: item.id,
      entity_kind: 'interface',
      kind: item.interface_type === 'bridge' ? 'Bridge' : 'Interface',
      name: `${item.name} · ${item.interface_type}`,
      detail: `${item.admin_state}/${item.oper_state}${item.mtu ? ` · MTU ${item.mtu}` : ''}`,
      x: 285,
      y: 72 + index * 102,
      width: 190,
      height: 82
    })),
    ...(collections.vrfs || []).map((item, index) => ({
      ...item,
      id: `vrf:${item.id}`,
      entity_id: item.id,
      entity_kind: 'vrf',
      kind: 'VRF',
      detail: [item.route_distinguisher, item.table_id ? `Table ${item.table_id}` : null].filter(Boolean).join(' · '),
      x: 545,
      y: 72 + index * 102,
      width: 180,
      height: 82
    })),
    ...(collections.vlans || []).map((item, index) => ({
      ...item,
      id: `vlan:${item.id}`,
      entity_id: item.id,
      entity_kind: 'vlan',
      kind: 'VLAN',
      name: `VLAN ${item.vlan_id}`,
      detail: item.name || item.description || '',
      x: 785,
      y: 72 + index * 102,
      width: 176,
      height: 82
    })),
    ...(collections.l2Domains || []).map((item, index) => ({
      ...item,
      id: `l2_domain:${item.id}`,
      entity_id: item.id,
      entity_kind: 'l2_domain',
      kind: 'L2Domain',
      detail: item.description || item.kind || '',
      x: 785,
      y: 72 + ((collections.vlans || []).length + index) * 102,
      width: 176,
      height: 82
    }))
  ] : [];
  $: mapCanvasHeight = Math.max(700, ...[...mapNodes, ...mapEntities].map((node) => node.y + node.height + 110));
  $: density = getDensity(zoom);
  $: selectedResourceId = selectedResourceIds.at(-1) || '';
  $: interfaceCountByResource = countBy(collections.interfaces || [], 'resource_id');
  $: portCountByResource = countBy(collections.ports || [], 'resource_id');
  $: protectionByResource = Object.fromEntries((protections || []).map((item) => [item.resource_id, item]));
  $: discoveryByResource = Object.fromEntries((collections.discoveryCandidates || [])
    .filter((item) => item.registered_resource_id)
    .map((item) => [item.registered_resource_id, item]));
  $: driftByResource = selectedResource
    ? { [selectedResource.id]: (selectedResourceExtras.drift || []).filter((item) => !['resolved', 'accepted'].includes(item.status)).length }
    : {};
  $: selectedMode = mapModes.find((item) => item.id === mode) || mapModes[0];
  $: selectedProtection = protections.find((item) => item.resource_id === selectedResourceId);
  $: portsById = Object.fromEntries((collections.ports || []).map((port) => [port.id, port]));
  $: interfacesById = Object.fromEntries((collections.interfaces || []).map((item) => [item.id, item]));
  $: cablesById = Object.fromEntries((collections.cables || []).map((item) => [item.id, item]));
  $: physicalRelations = (collections.connections || []).flatMap((connection) => {
    const sourcePort = portsById[connection.source_port_id];
    const targetPort = portsById[connection.target_port_id];
    if (!sourcePort || !targetPort) return [];
    const cable = cablesById[connection.cable_id];
    return [{
      id: connection.id,
      source_resource_id: sourcePort.resource_id,
      target_resource_id: targetPort.resource_id,
      kind: `${sourcePort.port_number} ↔ ${targetPort.port_number}${cable?.label ? ` · ${cable.label}` : ''}`,
      plane: 'physical',
      state: connection.state,
      cable
    }];
  });
  $: vlanRelations = [
    ...(collections.vlans || []).filter((vlan) => vlan.resource_id).map((vlan) => ({
      id: `resource-vlan:${vlan.id}`,
      source_id: vlan.resource_id,
      target_id: `vlan:${vlan.id}`,
      kind: `VLAN ${vlan.vlan_id}`,
      plane: 'logical'
    })),
    ...(collections.l2DomainVlans || []).map((link) => ({
      id: `vlan-domain:${link.id}`,
      source_id: `vlan:${link.vlan_record_id}`,
      target_id: `l2_domain:${link.l2_domain_id}`,
      kind: `L2Domain · VLAN ${link.vlan_id}`,
      plane: 'logical'
    }))
  ];
  $: interfaceRelations = (collections.interfaceRelations || []).flatMap((relation) => {
    const source = interfacesById[relation.source_interface_id];
    const target = interfacesById[relation.target_interface_id];
    if (!source || !target) return [];
    return [{
      id: relation.id,
      source_id: `interface:${source.id}`,
      target_id: `interface:${target.id}`,
      kind: relation.kind || 'interface',
      plane: 'logical'
    }];
  });
  $: resourceInterfaceRelations = (collections.interfaces || []).map((item) => ({
    id: `resource-interface:${item.id}`,
    source_id: item.resource_id,
    target_id: `interface:${item.id}`,
    kind: item.interface_type,
    plane: 'logical'
  }));
  $: interfaceVrfRelations = (collections.interfaces || []).filter((item) => item.vrf_id).map((item) => ({
    id: `interface-vrf:${item.id}`,
    source_id: `interface:${item.id}`,
    target_id: `vrf:${item.vrf_id}`,
    kind: 'VRF',
    plane: 'logical'
  }));
  $: bridgeVlanRelations = (collections.bridgeMemberships || []).map((item) => ({
    id: `bridge-member:${item.id}`,
    source_id: `interface:${item.bridge_interface_id}`,
    target_id: `interface:${item.port_interface_id}`,
    kind: `VLAN ${item.vlan_id}${item.pvid ? ' · PVID' : item.tagged ? ' · Tagged' : ' · Untagged'}`,
    plane: 'logical'
  }));
  $: interfaceL2DomainRelations = (collections.interfaceMemberships || []).map((item) => ({
    id: `interface-domain:${item.id}`,
    source_id: `interface:${item.interface_id}`,
    target_id: `l2_domain:${item.l2_domain_id}`,
    kind: item.vlan_record_id ? 'VLAN membership' : 'L2 membership',
    plane: 'logical'
  }));
  $: displayRelations = mode === 'physical'
    ? physicalRelations
    : mode === 'vlan'
      ? [...(graph.relations || []), ...vlanRelations]
      : mode === 'network'
      ? [...resourceInterfaceRelations, ...interfaceRelations, ...interfaceVrfRelations, ...bridgeVlanRelations, ...interfaceL2DomainRelations, ...vlanRelations]
      : [...(graph.relations || []), ...physicalRelations, ...interfaceRelations];
  $: currentPlanState = activePlan?.status || activePlan?.plan?.status || '';
  $: groupMemberOptions = groupKind === 'resource'
    ? (graph.resources || []).map((item) => ({ id: item.id, name: item.name, detail: item.kind }))
    : groupKind === 'vlan'
      ? (collections.vlans || []).map((item) => ({ id: item.id, name: item.name || `VLAN ${item.vlan_id}`, detail: item.vlan_id ? `ID ${item.vlan_id}` : '' }))
      : (collections.l2Domains || []).map((item) => ({ id: item.id, name: item.name, detail: item.description || '' }));
  $: planAuthorizationOptions = selectedResourceIds.map((resourceId) => ({
    resourceId,
    authorizations: (collections.authorizations || []).filter((item) => item.resource_id === resourceId && item.adapter_id === adapterId && item.enabled && item.read_allowed)
  }));
  $: canApply = ['previewed', 'approved'].includes(currentPlanState) && !!activePlan?.plan_digest;
  $: canVerify = ['applied', 'partially_applied', 'verification_failed'].includes(currentPlanState) && !!activePlan?.plan_digest;
  $: canRollback = ['applied', 'partially_applied', 'verification_failed', 'failed'].includes(currentPlanState) && !!activePlan?.rollback_supported;

  onMount(() => {
    if (token) restoreSession();
  });

  function countBy(items, key) {
    return items.reduce((counts, item) => {
      const id = item?.[key];
      if (id) counts[id] = (counts[id] || 0) + 1;
      return counts;
    }, {});
  }

  async function runAction(label, action) {
    error = '';
    notice = '';
    busyAction = label;
    try {
      return await action();
    } catch (cause) {
      error = cause.message || String(cause);
      return undefined;
    } finally {
      busyAction = '';
    }
  }

  async function restoreSession() {
    await runAction('session', async () => {
      const result = await api('/auth/me');
      currentUser = result;
      authenticated = true;
      await refreshWorkspace();
    });
  }

  async function login(event) {
    event.preventDefault();
    await runAction('login', async () => {
      const result = await api('/auth/login', {
        method: 'POST',
        body: JSON.stringify({ username, password })
      });
      setToken(result.access_token);
      token = result.access_token;
      password = '';
      const me = await api('/auth/me');
      currentUser = me;
      authenticated = true;
      await refreshWorkspace();
    });
  }

  async function logout() {
    await runAction('logout', async () => {
      try { await api('/auth/logout', { method: 'POST' }); } catch { /* the local token is still cleared */ }
      clearToken();
      token = '';
      authenticated = false;
      currentUser = null;
      maps = [];
      graph = { resources: [], relations: [] };
    });
  }

  async function refreshWorkspace() {
    loading = true;
    try {
      const mapResponse = await api('/maps');
      maps = mapResponse.items || [];
      if (maps.length && !maps.some((item) => item.id === activeMapId)) activeMapId = maps[0].id;
      if (activeMapId) await loadMap();
      await Promise.all([loadCollections(), refreshPlans(), refreshProtections()]);
    } finally {
      loading = false;
    }
  }

  async function loadMap() {
    if (!activeMapId) return;
    const response = await api(`/maps/${activeMapId}/views`);
    views = response.items || [];
    let selectedView = views.find((view) => view.kind === mode) || views[0];
    if (!selectedView) {
      selectedView = await api(`/maps/${activeMapId}/views`, {
        method: 'POST',
        body: JSON.stringify({ name: 'インフラ全体図', kind: 'overview' })
      });
      views = [selectedView];
    }
    activeViewId = selectedView.id;
    await loadGraph();
    await loadMapGroups();
  }

  async function loadGraph() {
    if (!activeMapId || !activeViewId) return;
    const result = await api(`/maps/${activeMapId}/views/${activeViewId}/graph?resource_limit=1000&relation_limit=2000`);
    graph = result;
    positions = {};
    if (selectedResourceId) {
      selectedResource = graph.resources.find((item) => item.id === selectedResourceId) || null;
      if (selectedResource) await loadResourceExtras(selectedResource.id);
    }
  }

  async function changeMode(nextMode) {
    mode = nextMode;
    if (!activeMapId) return;
    await runAction('mode', async () => {
      const existing = views.find((view) => view.kind === nextMode);
      if (existing) {
        activeViewId = existing.id;
      } else {
        const created = await api(`/maps/${activeMapId}/views`, {
          method: 'POST',
          body: JSON.stringify({ name: mapModes.find((item) => item.id === nextMode)?.label || nextMode, kind: nextMode })
        });
        views = [...views, created];
        activeViewId = created.id;
      }
      await loadGraph();
      await loadMapGroups();
    });
  }

  async function createMap(event) {
    event?.preventDefault?.();
    await runAction('create-map', async () => {
      const created = await api('/maps', {
        method: 'POST',
        body: JSON.stringify({ name: mapName.trim() || 'Infrastructure', description: 'Integrated infrastructure map' })
      });
      maps = [created, ...maps];
      activeMapId = created.id;
      const view = await api(`/maps/${created.id}/views`, {
        method: 'POST',
        body: JSON.stringify({ name: 'インフラ全体図', kind: 'overview' })
      });
      views = [view];
      activeViewId = view.id;
      graph = { map_id: created.id, view_id: view.id, resources: [], relations: [] };
      mapGroups = [];
      notice = 'インフラマップを作成しました。';
    });
  }

  async function loadCollections() {
    const results = await Promise.all(networkCollections.map(async ([key, path]) => {
      try {
        const response = await optionalList(path);
        return [key, response, response.length ? 'ready' : 'empty'];
      } catch (cause) {
        return [key, [], cause.status === 403 ? 'restricted' : 'unavailable'];
      }
    }));
    const nextCollections = Object.fromEntries(results.map(([key, items]) => [key, items]));
    const domainLinks = await Promise.all((nextCollections.l2Domains || []).map(async (domain) => {
      try {
        return await optionalList(`/l2-domains/${domain.id}/vlans`);
      } catch {
        return [];
      }
    }));
    nextCollections.l2DomainVlans = domainLinks.flat();
    collections = nextCollections;
    collectionStatus = Object.fromEntries(results.map(([key, , status]) => [key, status]));
    collectionStatus.l2DomainVlans = nextCollections.l2DomainVlans.length ? 'ready' : 'empty';
  }

  async function refreshPlans() {
    try {
      const result = await api('/operations/plans');
      plans = result.items || [];
    } catch (cause) {
      if (cause.status !== 403 && cause.status !== 404) throw cause;
      plans = [];
    }
  }

  async function refreshProtections() {
    try {
      const result = await api('/operations/protections');
      protections = result.items || [];
    } catch (cause) {
      if (cause.status !== 403 && cause.status !== 404) throw cause;
      protections = [];
    }
  }

  async function loadMapGroups() {
    if (!activeViewId) {
      mapGroups = [];
      return;
    }
    try {
      const result = await api(`/map-views/${activeViewId}/groups`);
      mapGroups = result.items || [];
    } catch (cause) {
      if (cause.status === 403 || cause.status === 404) {
        mapGroups = [];
        return;
      }
      throw cause;
    }
  }

  async function createMapGroup(event) {
    event.preventDefault();
    await runAction('create-group', async () => {
      const created = await api(`/map-views/${activeViewId}/groups`, {
        method: 'POST',
        body: JSON.stringify({ name: groupName, group_kind: groupKind, color: groupColor })
      });
      let completed = created;
      for (const memberId of groupMemberIds) {
        completed = await api(`/map-groups/${created.id}/members`, {
          method: 'POST',
          body: JSON.stringify({ member_kind: groupKind, member_id: memberId })
        });
      }
      mapGroups = [...mapGroups, completed];
      groupDialog = false;
      groupName = '';
      groupMemberIds = [];
      notice = 'マップグループを作成しました。';
    });
  }

  async function deleteMapGroup(groupId) {
    if (!window.confirm('このマップグループを削除しますか？')) return;
    await runAction('delete-group', async () => {
      await api(`/map-groups/${groupId}`, { method: 'DELETE' });
      mapGroups = mapGroups.filter((item) => item.id !== groupId);
    });
  }

  async function createRack(event) {
    await runAction('create-rack', async () => {
      const resource = await api('/resources', {
        method: 'POST',
        body: JSON.stringify({ kind: 'rack', name: event.detail.name })
      });
      try {
        await api('/racks', {
          method: 'POST',
          body: JSON.stringify({
            resource_id: resource.id,
            total_units: event.detail.total_units,
            location: event.detail.location
          })
        });
      } catch (cause) {
        try { await api(`/resources/${resource.id}`, { method: 'DELETE' }); } catch { /* retain the Resource if another record now references it */ }
        throw cause;
      }
      await Promise.all([loadGraph(), loadCollections()]);
      notice = `Rack「${resource.name}」を登録しました。`;
    });
  }

  async function updateRack(event) {
    await runAction('update-rack', async () => {
      const { rack_id, ...payload } = event.detail;
      await api(`/racks/${rack_id}`, { method: 'PATCH', body: JSON.stringify(payload) });
      await loadCollections();
      notice = 'Rackの搭載容量を更新しました。';
    });
  }

  async function deleteRack(event) {
    await runAction('delete-rack', async () => {
      await api(`/racks/${event.detail.rack_id}`, { method: 'DELETE' });
      await loadCollections();
      notice = 'Rack配置情報と搭載情報を削除しました。Resourceはインベントリに残っています。';
    });
  }

  async function mountRackResource(event) {
    await runAction('mo…9590 tokens truncated…ilityはPreview時に確認されます。</p>{/if}
              </div>
              <div class="mt-5">
                <p class="text-xs font-bold text-slate-600">Impact</p>
                {#if activePlan.impact?.length}
                  <div class="mt-2 space-y-2">
                    {#each activePlan.impact as item}
                      <div class="rounded-lg bg-slate-50 p-3 text-[11px] leading-5 text-slate-600">{item.description || item.summary || item.message || JSON.stringify(item)}</div>
                    {/each}
                  </div>
                {:else}<p class="mt-2 text-xs text-slate-400">影響範囲はPreview後に表示されます。</p>{/if}
              </div>
              <div class="mt-5">
                <p class="text-xs font-bold text-slate-600">Plan Steps</p>
                <div class="mt-2 space-y-2">
                  {#each activePlan.steps || [] as step}
                    <div class="step-row"><div class="step-number">{step.ordinal}</div><div class="min-w-0 flex-1"><p class="text-xs font-semibold">{step.description}</p><p class="mt-1 text-[10px] text-slate-400">{step.action} · {step.capability}</p>
                      {#if step.resource_id}<p class="mt-1 text-[10px] text-slate-400">Resource: {step.resource_id}</p>{/if}
                      {#if step.before_state}<details class="mt-2"><summary class="cursor-pointer text-[10px] font-semibold text-brand">変更前の状態</summary><pre class="mt-1 overflow-x-auto rounded-lg bg-slate-900 p-2 text-[10px] text-slate-100">{JSON.stringify(step.before_state, null, 2)}</pre></details>{/if}
                    </div><StatusBadge status={step.status} /></div>
                  {:else}<p class="mt-2 text-xs text-slate-400">ステップは未生成です。</p>{/each}
                </div>
              </div>
              <div class="mt-5 flex flex-wrap gap-2 border-t border-line pt-4">
                <button class="btn-secondary" on:click={createPreview} disabled={['applying'].includes(currentPlanState) || busyAction !== ''}>Preview</button>
                <button class="btn-primary" on:click={() => executePlan('apply')} disabled={!canApply || busyAction !== ''}>Apply</button>
                <button class="btn-secondary" on:click={() => executePlan('verify')} disabled={!canVerify || busyAction !== ''}>Verify</button>
                <button class="btn-danger" on:click={() => executePlan('rollback')} disabled={!canRollback || busyAction !== ''}>Rollback</button>
              </div>
              {#if currentPlanState === 'approval_required'}
                <div class="mt-5 rounded-xl border border-amber-200 bg-amber-50 p-3">
                  <p class="text-xs font-bold text-amber-900">別の管理者による承認が必要です</p>
                  <p class="mt-1 text-[11px] text-amber-800">Plan作成者は自分のPlanを承認できません。承認者のアカウントで操作してください。</p>
                  <textarea class="input mt-3 min-h-16" bind:value={approvalComment} placeholder="承認コメント（任意）"></textarea>
                  <div class="mt-2 flex gap-2"><button class="btn-primary" on:click={() => submitApproval('approved')}>承認</button><button class="btn-secondary" on:click={() => submitApproval('rejected')}>却下</button></div>
                </div>
              {/if}
              <div class="mt-5 border-t border-line pt-4">
                <p class="text-xs font-bold text-slate-600">Execution History</p>
                <div class="mt-2 space-y-2">
                  {#each activePlan.runs || [] as run}
                    <div class="rounded-xl border border-line p-3">
                      <div class="run-row"><div class="min-w-0 flex-1"><p class="text-xs font-semibold">{run.phase}</p><p class="text-[10px] text-slate-400">{new Date(run.started_at).toLocaleString('ja-JP')}</p></div><StatusBadge status={run.status} /></div>
                      {#if run.summary}<p class="mt-2 text-[11px] leading-5 text-slate-600">{run.summary}</p>{/if}
                      {#if run.error}<p class="mt-2 text-[11px] leading-5 text-rose-700">{run.error}</p>{/if}
                      {#if run.result?.backup}
                        <div class="mt-2 rounded-lg bg-slate-50 p-2 text-[10px] text-slate-600">
                          <p class="font-semibold">Pre-change backup: {run.result.backup.created ? 'Created' : 'Unavailable'}</p>
                          <p class="mt-1">{run.result.backup.summary}</p>
                          <p>{run.result.backup.backups?.length || 0} Resource backups recorded</p>
                        </div>
                      {/if}
                      {#if run.result?.steps?.length}
                        <div class="mt-2 space-y-1.5">
                          {#each run.result.steps as result}
                            <div class="flex items-start gap-2 text-[10px]"><StatusBadge status={result.status} /><span class="text-slate-500">Step {result.ordinal}</span><span class="min-w-0 flex-1 break-words text-slate-600">{result.error || JSON.stringify(result.result)}</span></div>
                          {/each}
                        </div>
                      {/if}
                    </div>
                  {:else}<p class="text-xs text-slate-400">実行履歴はありません。</p>{/each}
                </div>
              </div>
            {:else}
              <div class="empty-list h-full"><div class="empty-orbit small">↗</div><p class="mt-3 text-sm font-bold">Planを選択</p><p class="mt-1 max-w-xs text-xs leading-5 text-muted">既存のPlanを選ぶか、マップから新しいPlanを作成してください。</p><button class="btn-secondary mt-4" on:click={() => page = 'map'}>マップを開く</button></div>
            {/if}
          </section>
        </div>
      {:else if page === 'protection'}
        <div class="protection-layout mt-5">
          <section class="panel p-5">
            <p class="panel-title">Resourceを保護</p>
            <p class="mt-1 text-xs leading-5 text-muted">人が作業中、またはメンテナンス中のResourceを自動変更から保護します。</p>
            <form class="mt-5 space-y-3" on:submit={submitProtection}>
              <div><label class="field-label" for="protection-resource">Resource</label><select id="protection-resource" class="input" bind:value={selectedResourceId} on:change={() => { selectedResource = graph.resources.find((item) => item.id === selectedResourceId) || null; selectedResourceIds = selectedResourceId ? [selectedResourceId] : []; }}><option value="">Resourceを選択</option>{#each graph.resources || [] as item}<option value={item.id}>{item.name} · {item.kind}</option>{/each}</select></div>
              <div><label class="field-label" for="protection-kind">保護種別</label><select id="protection-kind" class="input" bind:value={protectionKind}><option value="human_work">人作業中</option><option value="maintenance">メンテナンス</option></select></div>
              <div><label class="field-label" for="protection-reason">理由</label><input id="protection-reason" class="input" bind:value={protectionReason} placeholder="例: NIC交換作業" required /></div>
              <div><label class="field-label" for="protection-expiry">自動解除（時間・任意）</label><input id="protection-expiry" class="input" type="number" min="1" max="720" bind:value={protectionExpiryHours} placeholder="空欄なら手動解除" /></div>
              <button class="btn-primary w-full" type="submit" disabled={!selectedResourceId || !protectionReason.trim() || busyAction !== ''}>保護を開始</button>
            </form>
          </section>
          <section class="panel overflow-hidden">
            <div class="border-b border-line px-5 py-4"><p class="panel-title">Active Protections</p><p class="mt-1 text-[11px] text-slate-400">{protections.length} Resources under protection</p></div>
            {#if protections.length}
              <div class="divide-y divide-line">
                {#each protections as item}
                  <div class="protection-row"><div class="min-w-0 flex-1"><div class="flex items-center gap-2"><StatusBadge status={item.protection_kind} /><p class="truncate text-xs font-bold">{graph.resources.find((resource) => resource.id === item.resource_id)?.name || item.resource_id}</p></div><p class="mt-1 truncate text-[11px] text-slate-400">{item.reason}</p><p class="mt-1 text-[10px] text-slate-400">開始: {new Date(item.started_at).toLocaleString('ja-JP')} {item.expires_at ? `· 解除予定: ${new Date(item.expires_at).toLocaleString('ja-JP')}` : '· 手動解除'}</p></div><button class="btn-secondary" on:click={() => releaseProtection(item.id)}>解除</button></div>
                {/each}
              </div>
            {:else}<div class="empty-list"><p class="text-sm font-bold">保護中のResourceはありません</p><p class="mt-1 text-xs text-muted">作業開始時にこの画面から保護を設定できます。</p></div>{/if}
          </section>
        </div>
      {:else if page === 'reconciliations'}
        <ReconciliationView resources={graph.resources || []} initialResourceId={selectedResource?.id || ''} on:resource={selectReconciliationResource} on:plan={openReconciliationPlan} />
      {:else}
        {#if selectedResource}
          <section class="panel mt-5 p-5">
            <div class="flex items-start justify-between gap-3"><div><p class="eyebrow">Selected Resource</p><h2 class="mt-1 text-base font-bold">{selectedResource.name}</h2><p class="mt-1 text-[11px] text-slate-400">{selectedResource.kind} · {selectedResource.id}</p></div><button class="btn-primary" on:click={openPlanDialog}>Plan作成</button></div>
            <div class="mt-4 grid gap-4 md:grid-cols-3">
              <div><p class="text-xs font-bold text-slate-600">Observations ({selectedResourceExtras.observations?.length || 0})</p>{#each selectedResourceExtras.observations || [] as item}<p class="mt-2 text-[10px] text-slate-500">{new Date(item.observed_at).toLocaleString('ja-JP')} · {item.success ? 'Success' : 'Failed'} · {item.protocol}</p>{:else}<p class="mt-2 text-[10px] text-slate-400">観測データはありません。</p>{/each}</div>
              <div><p class="text-xs font-bold text-slate-600">Drift ({selectedResourceExtras.drift?.length || 0})</p>{#each selectedResourceExtras.drift || [] as item}<p class="mt-2 break-words text-[10px] text-slate-600">{item.path} · {item.status}</p>{:else}<p class="mt-2 text-[10px] text-slate-400">Driftはありません。</p>{/each}</div>
              <div><p class="text-xs font-bold text-slate-600">Snapshots ({selectedResourceExtras.snapshots?.length || 0})</p>{#each selectedResourceExtras.snapshots || [] as item}<p class="mt-2 text-[10px] text-slate-500">{new Date(item.created_at).toLocaleString('ja-JP')} · {item.observation_id}</p>{:else}<p class="mt-2 text-[10px] text-slate-400">Snapshotはありません。</p>{/each}</div>
            </div>
          </section>
        {/if}
        <section class="panel mt-5 overflow-hidden">
          <div class="flex items-center justify-between border-b border-line px-5 py-4">
            <div><p class="panel-title">Discovered Resources</p><p class="mt-1 text-[11px] text-slate-400">Discoveryの候補を確認してResourceとして登録できます。</p></div>
            <button class="btn-secondary" on:click={() => runAction('refresh-discovery', loadCollections)}>↻ 更新</button>
          </div>
          {#if (collections.discoveryCandidates || []).length}
            <div class="divide-y divide-line">
              {#each collections.discoveryCandidates as candidate}
                <div class="discovery-row">
                  <div class="min-w-0 flex-1">
                    <div class="flex flex-wrap items-center gap-2"><p class="truncate text-sm font-bold">{candidate.name}</p><StatusBadge status={candidate.registered_resource_id ? 'active' : 'discovered'} /></div>
                    <p class="mt-1 truncate text-[11px] text-slate-400">{candidate.kind} · External ID: {candidate.external_id}</p>
                    <p class="mt-1 text-[10px] text-slate-400">最終検出: {new Date(candidate.last_seen_at).toLocaleString('ja-JP')}</p>
                    {#if candidateObservations[candidate.id]}
                      <p class="mt-2 text-[10px] text-slate-500">{candidateObservations[candidate.id].length} observations</p>
                    {/if}
                    {#if candidate.registered_resource_id}<p class="mt-1 text-[10px] text-emerald-700">Resource ID: {candidate.registered_resource_id}</p>{/if}
                  </div>
                  <div class="flex shrink-0 flex-wrap justify-end gap-2">
                    <button class="btn-secondary" on:click={() => loadCandidateObservations(candidate.id)}>Observations</button>
                    {#if !candidate.registered_resource_id}<button class="btn-primary" on:click={() => registerCandidate(candidate)} disabled={busyAction !== ''}>Resource登録</button>{/if}
                  </div>
                </div>
              {/each}
            </div>
          {:else}
            <div class="empty-list"><div class="empty-orbit small">⌕</div><p class="mt-3 text-sm font-bold">Discovery候補はありません</p><p class="mt-1 text-xs text-muted">Discovery sourceから観測結果が届くと、候補がここに表示されます。</p></div>
          {/if}
        </section>
      {/if}
    </main>
  </div>
{/if}

{#if planDialog}
  <div class="modal-backdrop" role="presentation" on:click={(event) => { if (event.target === event.currentTarget) planDialog = false; }}>
    <section class="modal-card panel" role="dialog" aria-modal="true" aria-labelledby="plan-dialog-title">
      <div class="flex items-start justify-between"><div><p class="eyebrow">Desired State</p><h2 id="plan-dialog-title" class="mt-1 text-lg font-bold">Planを作成</h2><p class="mt-1 text-xs text-muted">対象 {selectedResourceIds.length} Resource</p></div><button class="icon-button" on:click={() => planDialog = false}>×</button></div>
      <form class="mt-5 space-y-3" on:submit={submitPlan}>
        <div><label class="field-label" for="plan-title">Plan名</label><input id="plan-title" class="input" bind:value={planTitle} required /></div>
        <div><label class="field-label" for="plan-operation">Operation</label><input id="plan-operation" class="input" bind:value={planOperation} required /></div>
        <div><label class="field-label" for="plan-adapter">Adapter</label><select id="plan-adapter" class="input" bind:value={adapterId}>{#each collections.adapters || [] as adapter}<option value={adapter.id}>{adapter.id}</option>{/each}{#if !(collections.adapters || []).some((item) => item.id === adapterId)}<option value={adapterId}>{adapterId}（指定）</option>{/if}</select></div>
        <div class="rounded-xl border border-line p-3">
          <p class="text-xs font-bold text-slate-700">Discovery Authorization（Resourceごと）</p>
          <p class="mt-1 text-[10px] leading-4 text-slate-500">Adapterが接続認証を必要とする場合に、対象Resourceへ許可された認可を選択します。設定変更許可のない認可は選択できません。</p>
          <div class="mt-3 space-y-3">
            {#each planAuthorizationOptions as option (option.resourceId)}
              <div>
                <label class="field-label" for={`plan-auth-${option.resourceId}`}>{graph.resources.find((item) => item.id === option.resourceId)?.name || option.resourceId}</label>
                <select id={`plan-auth-${option.resourceId}`} class="input" value={planAuthorizationIds[option.resourceId] || ''} on:change={(event) => setPlanAuthorization(option.resourceId, event.currentTarget.value)}>
                  <option value="">未選択（認証不要Adapter向け）</option>
                  {#each option.authorizations as authorization}
                    <option value={authorization.id} disabled={!authorization.config_change_allowed}>{authorization.id.slice(0, 8)} · {authorization.config_change_allowed ? '設定変更可' : '読取専用'}</option>
                  {/each}
                </select>
                {#if option.authorizations.length === 0}
                  <p class="mt-1 text-[10px] text-amber-700">このResource / Adapterに有効なDiscovery Authorizationがありません。</p>
                {/if}
              </div>
            {/each}
          </div>
        </div>
        <div><label class="field-label" for="plan-desired">Desired State JSON</label><textarea id="plan-desired" class="input min-h-44 font-mono text-xs leading-5" bind:value={desiredStateText} spellcheck="false"></textarea></div>
        <div class="rounded-xl bg-amber-50 p-3 text-[11px] leading-5 text-amber-900">ここではPlanを作成します。機器への設定変更は、Preview・必要な承認・Apply操作を経て実行されます。</div>
        <div class="flex justify-end gap-2 pt-2"><button type="button" class="btn-secondary" on:click={() => planDialog = false}>キャンセル</button><button class="btn-primary" type="submit" disabled={busyAction === 'create-plan'}>Plan作成</button></div>
      </form>
    </section>
  </div>
{/if}

{#if groupDialog}
  <div class="modal-backdrop" role="presentation" on:click={(event) => { if (event.target === event.currentTarget) groupDialog = false; }}>
    <section class="modal-card panel" role="dialog" aria-modal="true" aria-labelledby="group-dialog-title">
      <div class="flex items-start justify-between"><div><p class="eyebrow">Visual Group</p><h2 id="group-dialog-title" class="mt-1 text-lg font-bold">グループを作成</h2></div><button class="icon-button" on:click={() => groupDialog = false}>×</button></div>
      <form class="mt-5 space-y-3" on:submit={createMapGroup}>
        <div><label class="field-label" for="group-name">グループ名</label><input id="group-name" class="input" bind:value={groupName} required /></div>
        <div><label class="field-label" for="group-kind">対象</label><select id="group-kind" class="input" bind:value={groupKind} on:change={() => groupMemberIds = []}><option value="resource">Resource</option><option value="vlan">VLAN</option><option value="l2_domain">L2Domain</option></select></div>
        <div><label class="field-label" for="group-color">カラー</label><input id="group-color" class="input h-11 p-1.5" type="color" bind:value={groupColor} /></div>
        <div><label class="field-label" for="group-members">メンバー（複数選択可）</label><select id="group-members" class="input min-h-36" multiple bind:value={groupMemberIds}>{#each groupMemberOptions as item}<option value={item.id}>{item.name}{item.detail ? ` · ${item.detail}` : ''}</option>{/each}</select><p class="mt-1 text-[10px] text-slate-400">Ctrl / Commandを押しながら複数選択できます。</p></div>
        <div class="flex justify-end gap-2 pt-2"><button type="button" class="btn-secondary" on:click={() => groupDialog = false}>キャンセル</button><button class="btn-primary" type="submit" disabled={!groupName.trim() || busyAction !== ''}>グループ作成</button></div>
      </form>
    </section>
  </div>
{/if}
