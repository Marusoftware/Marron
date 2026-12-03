<script>
  import { onMount, createEventDispatcher } from 'svelte';
  import StatusBadge from './StatusBadge.svelte';
  import { api, optionalList } from '../lib/api.js';

  const dispatch = createEventDispatcher();
  const tabs = [
    { id: 'prefixes', label: 'Prefixes', icon: '▤' },
    { id: 'addresses', label: 'IPアドレス', icon: '◎' },
    { id: 'assignments', label: '割当', icon: '⌘' },
    { id: 'special', label: '特殊グループ', icon: '◇' }
  ];
  const families = [
    { value: 'all', label: 'IPv4 + IPv6' },
    { value: '4', label: 'IPv4' },
    { value: '6', label: 'IPv6' }
  ];
  const groupKinds = [
    { value: 'vrrp', label: 'VRRP' },
    { value: 'anycast', label: 'Anycast' },
    { value: 'multicast', label: 'Multicast' }
  ];

  let activeTab = 'prefixes';
  let family = 'all';
  let loading = false;
  let saving = false;
  let error = '';
  let notice = '';
  let prefixes = [];
  let addresses = [];
  let assignments = [];
  let interfaces = [];
  let l2Domains = [];
  let vrfDomains = [];
  let groups = [];
  let groupMembers = [];
  let selectedPrefixId = '';
  let selectedGroupId = '';
  let groupKind = 'vrrp';
  let addressQuery = '';

  let prefixForm = {
    prefix: '', l2_domain_id: '', vrf_id: '', description: '', management_state: 'managed'
  };
  let addressForm = { address: '', description: '', management_state: 'managed' };
  let assignmentForm = {
    interface_id: '', address: '', l2_domain_id: '', vrf_id: '', prefix_id: '',
    assignment_type: 'primary', management_state: 'managed'
  };
  let groupForm = {
    name: '', address: '', l2_domain_id: '', vrf_id: '', virtual_router_id: '1', description: ''
  };
  let memberForm = { interface_id: '', priority: '100', preempt: true };
  let additionalVrrpAddress = '';

  $: familyParam = family === 'all' ? '' : `&family=${family}`;
  $: visiblePrefixes = prefixes.filter((item) => family === 'all' || String(item.family) === family);
  $: visibleAddresses = addresses.filter((item) => family === 'all' || String(item.family) === family);
  $: visibleAssignments = assignments.filter((item) => family === 'all' || String(item.family) === family);
  $: selectedPrefix = prefixes.find((item) => item.id === selectedPrefixId) || null;
  $: selectedGroup = groups.find((item) => item.id === selectedGroupId) || null;
  $: prefixCount = visiblePrefixes.length;
  $: addressCount = visibleAddresses.length;
  $: assignmentCount = visibleAssignments.length;
  $: groupPath = `/ipam/${groupKind}-groups`;

  onMount(() => {
    loadAll();
  });

  function reportError(cause) {
    error = cause?.message || String(cause);
    dispatch('error', { message: error });
  }

  function reportNotice(message) {
    notice = message;
    dispatch('notice', { message });
  }

  async function loadAll() {
    loading = true;
    error = '';
    try {
      const [prefixRows, addressRows, assignmentRows, interfaceRows, resourceRows, domainRows, vrfRows] = await Promise.all([
        optionalList(`/ipam/prefixes?limit=500${familyParam}`),
        optionalList(`/ipam/addresses?limit=500${familyParam}${addressQuery ? `&q=${encodeURIComponent(addressQuery)}` : ''}`),
        optionalList(`/ipam/assignments?limit=500${familyParam}`),
        optionalList('/interfaces?limit=500'),
        optionalList('/resources?limit=500'),
        optionalList('/l2-domains?limit=500'),
        optionalList('/vrf-domains?limit=500')
      ]);
      prefixes = prefixRows;
      addresses = addressRows;
      assignments = assignmentRows;
      const resourceNames = new Map(resourceRows.map((item) => [item.id, item.name]));
      interfaces = interfaceRows.map((item) => ({
        ...item,
        resource_name: resourceNames.get(item.resource_id) || item.resource_id
      }));
      l2Domains = domainRows;
      vrfDomains = vrfRows;
      if (!selectedPrefixId && prefixes.length) selectedPrefixId = prefixes[0].id;
      await loadGroups();
    } catch (cause) {
      reportError(cause);
    } finally {
      loading = false;
    }
  }

  async function loadGroups() {
    groups = await optionalList(`${groupPath}?limit=500`);
    if (!groups.some((item) => item.id === selectedGroupId)) selectedGroupId = groups[0]?.id || '';
    await loadGroupMembers();
  }

  async function loadGroupMembers() {
    if (!selectedGroupId) {
      groupMembers = [];
      return;
    }
    groupMembers = await optionalList(`${groupPath}/${selectedGroupId}/members`);
  }

  async function runSave(action, successMessage) {
    saving = true;
    error = '';
    try {
      await action();
      reportNotice(successMessage);
      await loadAll();
    } catch (cause) {
      reportError(cause);
    } finally {
      saving = false;
    }
  }

  async function createPrefix(event) {
    event.preventDefault();
    await runSave(async () => {
      const created = await api('/ipam/prefixes', {
        method: 'POST',
        body: JSON.stringify({
          ...prefixForm,
          l2_domain_id: prefixForm.l2_domain_id || null,
          vrf_domain_id: prefixForm.vrf_id || null
        })
      });
      selectedPrefixId = created.id;
      prefixForm = { prefix: '', l2_domain_id: '', vrf_id: '', description: '', management_state: 'managed' };
    }, 'Prefixを登録しました。');
  }

  async function createAddress(event) {
    event.preventDefault();
    await runSave(async () => {
      await api('/ipam/addresses', {
        method: 'POST',
        body: JSON.stringify(addressForm)
      });
      addressForm = { address: '', description: '', management_state: 'managed' };
    }, 'IPアドレスを登録しました。');
  }

  async function createAssignment(event) {
    event.preventDefault();
    await runSave(async () => {
      await api('/ipam/assignments', {
        method: 'POST',
        body: JSON.stringify({
          ...assignmentForm,
          vrf_domain_id: assignmentForm.vrf_id || null,
          prefix_id: assignmentForm.prefix_id || null
        })
      });
      assignmentForm.address = '';
      assignmentForm.prefix_id = '';
    }, 'IPアドレスをInterfaceに割り当てました。');
  }

  async function releaseAssignment(assignment) {
    if (!window.confirm(`${assignment.address} の割当を解除しますか？`)) return;
    await runSave(
      () => api(`/ipam/assignments/${assignment.id}`, { method: 'DELETE' }),
      'IPアドレスの割当を解除しました。'
    );
  }

  async function searchAddresses(event) {
    event?.preventDefault?.();
    loading = true;
    error = '';
    try {
      const query = addressQuery.trim();
      const params = new URLSearchParams({ limit: '500' });
      if (query) params.set('q', query);
      if (family !== 'all') params.set('family', family);
      const response = await api(`/ipam/addresses?${params.toString()}`);
      addresses = response.items || [];
      if (query) activeTab = 'addresses';
    } catch (cause) {
      reportError(cause);
    } finally {
      loading = false;
    }
  }

  async function createGroup(event) {
    event.preventDefault();
    await runSave(async () => {
      const payload = {
        name: groupForm.name,
        address: groupForm.address,
        l2_domain_id: groupForm.l2_domain_id,
        vrf_domain_id: groupForm.vrf_id || null,
        description: groupForm.description || null
      };
      if (groupKind === 'vrrp') payload.virtual_router_id = Number(groupForm.virtual_router_id);
      const created = await api(groupPath, { method: 'POST', body: JSON.stringify(payload) });
      selectedGroupId = created.id;
      groupForm = { name: '', address: '', l2_domain_id: '', vrf_id: '', virtual_router_id: '1', description: '' };
    }, `${groupKinds.find((item) => item.value === groupKind)?.label}グループを作成しました。`);
  }

  async function addGroupMember(event) {
    event.preventDefault();
    if (!selectedGroupId) return;
    await runSave(async () => {
      const payload = { interface_id: memberForm.interface_id };
      if (groupKind === 'vrrp') {
        payload.priority = Number(memberForm.priority);
        payload.preempt = memberForm.preempt;
      }
      await api(`${groupPath}/${selectedGroupId}/members`, {
        method: 'POST', body: JSON.stringify(payload)
      });
    }, 'メンバーInterfaceを追加しました。');
  }

  async function addVrrpAddress(event) {
    event.preventDefault();
    if (!selectedGroupId || !additionalVrrpAddress.trim()) return;
    await runSave(async () => {
      await api(`/ipam/vrrp-groups/${selectedGroupId}/addresses`, {
        method: 'POST',
        body: JSON.stringify({ address: additionalVrrpAddress.trim() })
      });
      additionalVrrpAddress = '';
    }, 'VRRP仮想IPを追加しました。');
  }

  async function removeGroupMember(member) {
    if (!window.confirm(`${member.interface_name} をグループから外しますか？`)) return;
    await runSave(
      () => api(`${groupPath}/${selectedGroupId}/members/${member.interface_id}`, { method: 'DELETE' }),
      'メンバーInterfaceを解除しました。'
    );
  }

  async function deleteGroup() {
    if (!selectedGroup || !window.confirm(`${selectedGroup.name} を削除しますか？`)) return;
    await runSave(
      () => api(`${groupPath}/${selectedGroupId}`, { method: 'DELETE' }),
      'グループを削除しました。'
    );
  }

  function formatCount(value) {
    if (value === undefined || value === null) return '—';
    try { return BigInt(value).toLocaleString('ja-JP'); } catch { return String(value); }
  }
</script>

<section class="space-y-5">
  <div class="grid grid-cols-1 gap-3 sm:grid-cols-3">
    <div class="stat-card"><div class="stat-icon">▤</div><div><p class="stat-label">Prefixes</p><p class="stat-value">{prefixes.length}</p><p class="stat-hint">IPv4 / IPv6 networks</p></div></div>
    <div class="stat-card"><div class="stat-icon">◎</div><div><p class="stat-label">IP Addresses</p><p class="stat-value">{addresses.length}</p><p class="stat-hint">Registered host addresses</p></div></div>
    <div class="stat-card"><div class="stat-icon">⌘</div><div><p class="stat-label">Assignments</p><p class="stat-value">{assignments.length}</p><p class="stat-hint">Interface allocations</p></div></div>
  </div>

  <div class="panel flex flex-wrap items-center justify-between gap-3 p-3">
    <nav class="flex flex-wrap gap-1.5" aria-label="IPAM views">
      {#each tabs as tab}
        <button class={`rounded-xl px-3 py-2 text-xs font-semibold transition ${activeTab === tab.id ? 'bg-indigo-50 text-brand' : 'text-slate-500 hover:bg-slate-50'}`} on:click={() => activeTab = tab.id}>
          <span class="mr-1.5">{tab.icon}</span>{tab.label}
        </button>
      {/each}
    </nav>
    <div class="flex items-center gap-2">
      <label class="sr-only" for="ipam-family-filter">Address family</label>
      <select id="ipam-family-filter" class="input !w-auto !py-2 text-xs" bind:value={family} on:change={loadAll}>
        {#each families as item}<option value={item.value}>{item.label}</option>{/each}
      </select>
      <button class="btn-secondary !px-3 !py-2 text-xs" on:click={loadAll} disabled={loading}>↻ 更新</button>
    </div>
  </div>

  {#if error}<div class="error-banner" role="alert">{error}</div>{/if}
  {#if notice}<div class="notice-banner" role="status">{notice}</div>{/if}
  {#if loading}<div class="panel p-5 text-center text-xs text-muted">IPAMデータを読み込んでいます…</div>{/if}

  {#if activeTab === 'prefixes'}
    <div class="grid gap-5 xl:grid-cols-[minmax(0,1.5fr)_minmax(300px,0.8fr)]">
      <section class="panel overflow-hidden">
        <div class="flex items-center justify-between border-b border-line px-5 py-4">
          <div><h2 class="panel-title">Prefix一覧</h2><p class="mt-1 text-[11px] text-muted">{prefixCount} networks · CIDR</p></div>
          <span class="rounded-full bg-slate-100 px-2.5 py-1 text-[10px] font-semibold text-slate-500">IPv{family === 'all' ? '4 / 6' : family}</span>
        </div>
        {#if visiblePrefixes.length}
          <div class="overflow-x-auto">
            <table class="w-full min-w-[650px] text-left text-xs">
              <thead class="bg-slate-50 text-[10px] uppercase tracking-wider text-slate-400"><tr><th class="px-5 py-3">Prefix</th><th class="px-3 py-3">L2Domain</th><th class="px-3 py-3">VRF</th><th class="px-3 py-3">Allocated</th><th class="px-3 py-3">Available</th></tr></thead>
              <tbody class="divide-y divide-line">
                {#each visiblePrefixes as item}
                  <tr class={`cursor-pointer hover:bg-slate-50 ${selectedPrefixId === item.id ? 'bg-indigo-50/50' : ''}`} on:click={() => selectedPrefixId = item.id}>
                    <td class="px-5 py-3.5"><p class="font-bold text-slate-800">{item.prefix}</p><p class="mt-1 text-[10px] text-slate-400">IPv{item.family} · {item.management_state}</p></td>
                    <td class="px-3 py-3.5 text-slate-600">{l2Domains.find((domain) => domain.id === item.l2_domain_id)?.name || (item.l2_domain_id ? item.l2_domain_id.slice(0, 8) : 'Any L2')}</td>
                    <td class="px-3 py-3.5 text-slate-600">{vrfDomains.find((vrf) => vrf.id === item.vrf_domain_id)?.name || 'Default'}</td>
                    <td class="px-3 py-3.5 font-semibold text-slate-700">{formatCount(item.allocated_addresses)} / {formatCount(item.total_addresses)}</td>
                    <td class="px-3 py-3.5 font-semibold text-emerald-700">{formatCount(item.available_addresses)}</td>
                  </tr>
                {/each}
              </tbody>
            </table>
          </div>
        {:else}<div class="empty-list"><p class="text-sm font-bold">Prefixは登録されていません</p><p class="mt-1 text-xs text-muted">右側から最初のIPv4 / IPv6 Prefixを追加できます。</p></div>{/if}
      </section>

      <div class="space-y-5">
        <section class="panel p-5">
          <h2 class="panel-title">Prefixを登録</h2>
          <form class="mt-4 space-y-3" on:submit={createPrefix}>
            <div><label class="field-label" for="prefix-cidr">CIDR</label><input id="prefix-cidr" class="input" bind:value={prefixForm.prefix} placeholder="192.0.2.0/24 または 2001:db8::/64" required /></div>
            <div><label class="field-label" for="prefix-l2">L2Domain（任意）</label><select id="prefix-l2" class="input" bind:value={prefixForm.l2_domain_id}><option value="">Any L2Domain</option>{#each l2Domains as item}<option value={item.id}>{item.name}</option>{/each}</select></div>
            <div><label class="field-label" for="prefix-vrf">VRF Domain</label><select id="prefix-vrf" class="input" bind:value={prefixForm.vrf_id}><option value="">Default VRF</option>{#each vrfDomains as item}<option value={item.id}>{item.name}</option>{/each}</select></div>
            <div><label class="field-label" for="prefix-description">説明</label><input id="prefix-description" class="input" bind:value={prefixForm.description} placeholder="任意" /></div>
            <div><label class="field-label" for="prefix-state">管理状態</label><select id="prefix-state" class="input" bind:value={prefixForm.management_state}><option value="managed">Managed</option><option value="reserved">Reserved</option><option value="excluded">Excluded</option><option value="discovered">Discovered</option></select></div>
            <button class="btn-primary w-full" type="submit" disabled={saving || !prefixForm.prefix.trim()}>Prefixを追加</button>
          </form>
        </section>
        {#if selectedPrefix}
          <section class="panel p-5">
            <div class="flex items-center justify-between"><p class="panel-title">Prefix詳細</p><StatusBadge status={selectedPrefix.management_state} /></div>
            <p class="mt-3 break-all text-xl font-extrabold text-slate-800">{selectedPrefix.prefix}</p>
            <p class="mt-1 text-xs text-muted">{selectedPrefix.description || '説明なし'}</p>
            <div class="mt-4 grid grid-cols-2 gap-2">
              <div class="mini-metric"><span>Total</span><b>{formatCount(selectedPrefix.total_addresses)}</b></div>
              <div class="mini-metric"><span>Allocated</span><b>{formatCount(selectedPrefix.allocated_addresses)}</b></div>
              <div class="mini-metric"><span>Available</span><b>{formatCount(selectedPrefix.available_addresses)}</b></div>
              <div class="mini-metric"><span>Family</span><b>IPv{selectedPrefix.family}</b></div>
            </div>
          </section>
        {/if}
      </div>
    </div>
  {:else if activeTab === 'addresses'}
    <div class="grid gap-5 xl:grid-cols-[minmax(0,1.5fr)_minmax(300px,0.8fr)]">
      <section class="panel overflow-hidden">
        <div class="flex flex-wrap items-center justify-between gap-3 border-b border-line px-5 py-4">
          <div><h2 class="panel-title">IPアドレス一覧</h2><p class="mt-1 text-[11px] text-muted">{addressCount} registered addresses</p></div>
          <form class="flex gap-2" on:submit={searchAddresses}><input class="input !w-52 !py-2 text-xs" bind:value={addressQuery} placeholder="IPアドレスを検索" aria-label="IP address search" /><button class="btn-secondary !px-3 !py-2 text-xs" type="submit">検索</button></form>
        </div>
        {#if visibleAddresses.length}
          <div class="overflow-x-auto"><table class="w-full min-w-[580px] text-left text-xs"><thead class="bg-slate-50 text-[10px] uppercase tracking-wider text-slate-400"><tr><th class="px-5 py-3">Address</th><th class="px-3 py-3">Type / Scope</th><th class="px-3 py-3">Assignments</th><th class="px-3 py-3">Management</th></tr></thead><tbody class="divide-y divide-line">{#each visibleAddresses as item}<tr><td class="px-5 py-3.5 font-bold text-slate-800">{item.address}</td><td class="px-3 py-3.5"><p class="font-semibold text-slate-600">{item.address_type}</p><p class="mt-1 text-[10px] text-slate-400">{item.scope} · IPv{item.family}</p></td><td class="px-3 py-3.5 text-slate-600">{item.assignment_count}</td><td class="px-3 py-3.5"><StatusBadge status={item.management_state} /></td></tr>{/each}</tbody></table></div>
        {:else}<div class="empty-list"><p class="text-sm font-bold">該当するIPアドレスがありません</p><p class="mt-1 text-xs text-muted">検索条件を変えるか、右側から登録してください。</p></div>{/if}
      </section>
      <section class="panel p-5">
        <h2 class="panel-title">IPアドレスを登録</h2>
        <p class="mt-1 text-xs leading-5 text-muted">通常のユニキャストアドレスを登録します。Multicastは専用グループから登録してください。</p>
        <form class="mt-4 space-y-3" on:submit={createAddress}>
          <div><label class="field-label" for="address-value">IPv4 / IPv6</label><input id="address-value" class="input" bind:value={addressForm.address} placeholder="192.0.2.10 または 2001:db8::10" required /></div>
          <div><label class="field-label" for="address-description">説明</label><input id="address-description" class="input" bind:value={addressForm.description} placeholder="任意" /></div>
          <div><label class="field-label" for="address-state">管理状態</label><select id="address-state" class="input" bind:value={addressForm.management_state}><option value="managed">Managed</option><option value="reserved">Reserved</option><option value="excluded">Excluded</option><option value="discovered">Discovered</option></select></div>
          <button class="btn-primary w-full" type="submit" disabled={saving || !addressForm.address.trim()}>IPアドレスを追加</button>
        </form>
      </section>
    </div>
  {:else if activeTab === 'assignments'}
    <div class="grid gap-5 xl:grid-cols-[minmax(0,1.5fr)_minmax(320px,0.8fr)]">
      <section class="panel overflow-hidden">
        <div class="border-b border-line px-5 py-4"><h2 class="panel-title">Interface割当</h2><p class="mt-1 text-[11px] text-muted">{assignmentCount} active records · explicit L2Domain / VRF scope</p></div>
        {#if visibleAssignments.length}
          <div class="overflow-x-auto"><table class="w-full min-w-[760px] text-left text-xs"><thead class="bg-slate-50 text-[10px] uppercase tracking-wider text-slate-400"><tr><th class="px-5 py-3">Address</th><th class="px-3 py-3">Interface / Resource</th><th class="px-3 py-3">L2Domain</th><th class="px-3 py-3">VRF / Prefix</th><th class="px-3 py-3"></th></tr></thead><tbody class="divide-y divide-line">{#each visibleAssignments as item}<tr><td class="px-5 py-3.5"><p class="font-bold text-slate-800">{item.address}</p><p class="mt-1 text-[10px] text-slate-400">IPv{item.family} · {item.assignment_type}</p></td><td class="px-3 py-3.5"><p class="font-semibold text-slate-700">{item.interface_name}</p><p class="mt-1 text-[10px] text-slate-400">{item.resource_name}</p></td><td class="px-3 py-3.5 text-slate-600">{item.l2_domain_name}</td><td class="px-3 py-3.5"><p class="font-semibold text-slate-700">{item.vrf_name || 'Default'}</p><p class="mt-1 text-[10px] text-slate-400">{item.prefix || 'No Prefix'}</p></td><td class="px-3 py-3.5"><button class="text-[11px] font-semibold text-rose-600 hover:underline" on:click={() => releaseAssignment(item)} disabled={saving}>解除</button></td></tr>{/each}</tbody></table></div>
        {:else}<div class="empty-list"><p class="text-sm font-bold">割当はありません</p><p class="mt-1 text-xs text-muted">InterfaceとL2Domainを選んでIPアドレスを割り当ててください。</p></div>{/if}
      </section>
      <section class="panel p-5">
        <h2 class="panel-title">IPアドレスを割り当て</h2>
        <form class="mt-4 space-y-3" on:submit={createAssignment}>
          <div><label class="field-label" for="assignment-interface">Interface</label><select id="assignment-interface" class="input" bind:value={assignmentForm.interface_id} required><option value="">Interfaceを選択</option>{#each interfaces as item}<option value={item.id}>{item.name} · {item.resource_name || item.resource_id}</option>{/each}</select></div>
          <div><label class="field-label" for="assignment-address">IPアドレス</label><input id="assignment-address" class="input" bind:value={assignmentForm.address} placeholder="192.0.2.10 / 2001:db8::10" required /></div>
          <div><label class="field-label" for="assignment-l2">L2Domain</label><select id="assignment-l2" class="input" bind:value={assignmentForm.l2_domain_id} required><option value="">L2Domainを選択</option>{#each l2Domains as item}<option value={item.id}>{item.name}</option>{/each}</select></div>
          <div><label class="field-label" for="assignment-vrf">VRF Domain</label><select id="assignment-vrf" class="input" bind:value={assignmentForm.vrf_id}><option value="">Default VRF</option>{#each vrfDomains as item}<option value={item.id}>{item.name}</option>{/each}</select></div>
          <div><label class="field-label" for="assignment-prefix">Prefix（任意）</label><select id="assignment-prefix" class="input" bind:value={assignmentForm.prefix_id}><option value="">Prefixを指定しない</option>{#each prefixes as item}<option value={item.id}>{item.prefix}</option>{/each}</select></div>
          <div><label class="field-label" for="assignment-type">割当種別</label><select id="assignment-type" class="input" bind:value={assignmentForm.assignment_type}><option value="primary">Primary</option><option value="secondary">Secondary</option><option value="loopback">Loopback</option><option value="service">Service</option></select></div>
          <p class="rounded-xl bg-slate-50 p-3 text-[11px] leading-5 text-slate-500">L2DomainとVRFは割当時に保存します。VRFがDefaultの場合は、InterfaceのVRFもDefaultである必要があります。</p>
          <button class="btn-primary w-full" type="submit" disabled={saving || !assignmentForm.interface_id || !assignmentForm.address.trim() || !assignmentForm.l2_domain_id}>割り当てる</button>
        </form>
      </section>
    </div>
  {:else}
    <div class="grid gap-5 xl:grid-cols-[minmax(0,1.4fr)_minmax(320px,0.8fr)]">
      <section class="panel overflow-hidden">
        <div class="flex flex-wrap items-center justify-between gap-3 border-b border-line px-5 py-4">
          <div><h2 class="panel-title">特殊アドレスグループ</h2><p class="mt-1 text-[11px] text-muted">通常のIPAssignmentとは別のモデルで管理します。</p></div>
          <select class="input !w-auto !py-2 text-xs" bind:value={groupKind} on:change={() => { selectedGroupId = ''; loadGroups(); }} aria-label="Special address group kind">{#each groupKinds as item}<option value={item.value}>{item.label}</option>{/each}</select>
        </div>
        <div class="grid gap-0 lg:grid-cols-[minmax(220px,0.75fr)_minmax(0,1.25fr)]">
          <div class="border-b border-line lg:border-b-0 lg:border-r">
            {#if groups.length}
              <div class="divide-y divide-line">{#each groups as item}<button class={`w-full px-5 py-4 text-left hover:bg-slate-50 ${selectedGroupId === item.id ? 'bg-indigo-50/60' : ''}`} on:click={() => { selectedGroupId = item.id; loadGroupMembers(); }}><p class="text-xs font-bold text-slate-800">{item.name}</p><p class="mt-1 text-[11px] text-slate-500">{item.addresses?.join(', ') || 'No address'} · {item.l2_domain_name}</p><p class="mt-1 text-[10px] text-slate-400">{item.vrf_name || 'Default VRF'}{item.virtual_router_id ? ` · VRID ${item.virtual_router_id}` : ''}</p></button>{/each}</div>
            {:else}<div class="empty-list px-5"><p class="text-sm font-bold">グループはありません</p></div>{/if}
          </div>
          <div class="p-5">
            {#if selectedGroup}
              <div class="flex flex-wrap items-start justify-between gap-3"><div><p class="eyebrow">{groupKinds.find((item) => item.value === groupKind)?.label} Group</p><h3 class="mt-1 text-lg font-bold">{selectedGroup.name}</h3><p class="mt-1 text-xs text-muted">{selectedGroup.addresses?.join(', ')}</p></div><button class="text-xs font-semibold text-rose-600 hover:underline" on:click={deleteGroup} disabled={saving}>グループ削除</button></div>
              {#if groupKind === 'vrrp'}
                <form class="mt-4 flex gap-2" on:submit={addVrrpAddress}>
                  <input class="input !py-2 text-xs" bind:value={additionalVrrpAddress} placeholder="追加するVRRP仮想IP" aria-label="VRRP additional virtual IP" />
                  <button class="btn-secondary shrink-0 !px-3 !py-2 text-xs" type="submit" disabled={saving || !additionalVrrpAddress.trim()}>IP追加</button>
                </form>
              {/if}
              <div class="mt-4"><p class="text-xs font-bold text-slate-600">Member Interfaces</p>{#if groupMembers.length}<div class="mt-2 divide-y divide-line rounded-xl border border-line">{#each groupMembers as item}<div class="flex items-center justify-between gap-3 px-3 py-3"><div class="min-w-0"><p class="truncate text-xs font-semibold text-slate-700">{item.interface_name} · {item.resource_name}</p>{#if item.priority}<p class="mt-1 text-[10px] text-slate-400">Priority {item.priority} · Preempt {item.preempt ? 'On' : 'Off'}</p>{/if}</div><button class="text-[10px] font-semibold text-rose-600" on:click={() => removeGroupMember(item)} disabled={saving}>解除</button></div>{/each}</div>{:else}<p class="mt-2 text-xs text-muted">メンバーInterfaceは未登録です。</p>{/if}</div>
              <form class="mt-4 space-y-2 rounded-xl bg-slate-50 p-3" on:submit={addGroupMember}><label class="field-label" for="special-member">Interfaceを追加</label><select id="special-member" class="input" bind:value={memberForm.interface_id} required><option value="">Interfaceを選択</option>{#each interfaces as item}<option value={item.id}>{item.name} · {item.resource_name || item.resource_id}</option>{/each}</select>{#if groupKind === 'vrrp'}<div class="grid grid-cols-2 gap-2"><div><label class="field-label" for="member-priority">Priority</label><input id="member-priority" class="input" type="number" min="1" max="254" bind:value={memberForm.priority} /></div><label class="mt-5 flex items-center gap-2 text-xs text-slate-600"><input type="checkbox" bind:checked={memberForm.preempt} />Preempt</label></div>{/if}<button class="btn-secondary w-full" type="submit" disabled={saving || !memberForm.interface_id}>メンバー追加</button></form>
            {:else}<div class="empty-list h-full"><p class="text-sm font-bold">グループを選択</p><p class="mt-1 text-xs text-muted">一覧からグループを選択すると、メンバーInterfaceを管理できます。</p></div>{/if}
          </div>
        </div>
      </section>
      <section class="panel p-5">
        <h2 class="panel-title">{groupKinds.find((item) => item.value === groupKind)?.label}グループを作成</h2>
        <form class="mt-4 space-y-3" on:submit={createGroup}>
          <div><label class="field-label" for="group-name">グループ名</label><input id="group-name" class="input" bind:value={groupForm.name} required /></div>
          <div><label class="field-label" for="group-address">{groupKind === 'multicast' ? 'Multicastアドレス' : 'Virtual IPアドレス'}</label><input id="group-address" class="input" bind:value={groupForm.address} placeholder={groupKind === 'multicast' ? '239.1.1.1 / ff02::1' : '192.0.2.254 / 2001:db8::1'} required /></div>
          {#if groupKind === 'vrrp'}<div><label class="field-label" for="group-vrid">Virtual Router ID</label><input id="group-vrid" class="input" type="number" min="1" max="255" bind:value={groupForm.virtual_router_id} required /></div>{/if}
          <div><label class="field-label" for="group-l2">L2Domain</label><select id="group-l2" class="input" bind:value={groupForm.l2_domain_id} required><option value="">L2Domainを選択</option>{#each l2Domains as item}<option value={item.id}>{item.name}</option>{/each}</select></div>
          <div><label class="field-label" for="group-vrf">VRF Domain</label><select id="group-vrf" class="input" bind:value={groupForm.vrf_id}><option value="">Default VRF</option>{#each vrfDomains as item}<option value={item.id}>{item.name}</option>{/each}</select></div>
          <div><label class="field-label" for="group-description">説明</label><input id="group-description" class="input" bind:value={groupForm.description} /></div>
          <button class="btn-primary w-full" type="submit" disabled={saving || !groupForm.name.trim() || !groupForm.address.trim() || !groupForm.l2_domain_id}>グループを作成</button>
        </form>
      </section>
    </div>
  {/if}
</section>
