<script>
  import { createEventDispatcher } from 'svelte';

  export let racks = [];
  export let resources = [];
  export let busy = false;

  const dispatch = createEventDispatcher();
  let rackName = '';
  let rackUnits = 42;
  let rackLocation = '';
  let selectedRackId = '';
  let mountResourceId = '';
  let mountStart = 1;
  let mountHeight = 1;
  let mountSide = 'front';
  let capacityDraft = {};

  $: if (racks.length && !racks.some((rack) => rack.id === selectedRackId)) {
    selectedRackId = racks[0].id;
  }
  $: selectedRack = racks.find((rack) => rack.id === selectedRackId) || racks[0] || null;
  $: mountedResourceIds = new Set(racks.flatMap((rack) => (rack.mounts || []).map((mount) => mount.mounted_resource_id)));
  $: rackResourceIds = new Set(racks.map((rack) => rack.resource_id));
  $: unmountedResources = resources.filter((resource) =>
    !mountedResourceIds.has(resource.id)
      && !rackResourceIds.has(resource.id)
      && String(resource.kind || '').toLowerCase() !== 'rack'
  );

  function createRack(event) {
    event.preventDefault();
    dispatch('createRack', {
      name: rackName.trim(),
      total_units: Number(rackUnits),
      location: rackLocation.trim() || null
    });
    rackName = '';
    rackLocation = '';
  }

  function mountResource(event) {
    event.preventDefault();
    if (!selectedRack || !mountResourceId) return;
    dispatch('mount', {
      rack_id: selectedRack.id,
      resource_id: mountResourceId,
      start_u: Number(mountStart),
      height_u: Number(mountHeight),
      side: mountSide
    });
  }

  function updateCapacity(rack) {
    const units = Number(capacityDraft[rack.id] ?? rack.total_units);
    dispatch('updateRack', { rack_id: rack.id, total_units: units });
  }

  function removeRack(rack) {
    if (window.confirm(`Rack「${rack.resource_name}」の配置情報を削除しますか？ 搭載情報も解除されます。`)) {
      dispatch('deleteRack', { rack_id: rack.id });
    }
  }
</script>

<div class="rack-view space-y-5">
  <section class="rounded-xl border border-line bg-white p-4">
    <div class="flex flex-wrap items-center justify-between gap-2">
      <div>
        <p class="eyebrow">Rack inventory</p>
        <h3 class="mt-1 text-sm font-bold">ラックを登録</h3>
      </div>
      <span class="text-xs text-muted">Resource共通モデル + Rack配置情報</span>
    </div>
    <form class="mt-3 grid grid-cols-1 gap-2 sm:grid-cols-4" on:submit={createRack}>
      <input class="input" bind:value={rackName} placeholder="ラック名" aria-label="ラック名" required />
      <input class="input" type="number" min="1" max="100" bind:value={rackUnits} aria-label="ラック高さ U" required />
      <input class="input" bind:value={rackLocation} placeholder="設置場所（任意）" aria-label="設置場所" />
      <button class="btn-primary" type="submit" disabled={busy || !rackName.trim()}>Rack作成</button>
    </form>
  </section>

  {#if racks.length}
    <div class="grid grid-cols-1 gap-4 2xl:grid-cols-2">
      {#each racks as rack (rack.id)}
        <section class="overflow-hidden rounded-xl border border-line bg-white">
          <header class="flex flex-wrap items-start justify-between gap-3 border-b border-line px-4 py-3">
            <div class="min-w-0">
              <p class="eyebrow">{rack.total_units}U rack</p>
              <h3 class="mt-1 truncate text-sm font-bold">{rack.resource_name}</h3>
              <p class="mt-0.5 text-[11px] text-muted">{rack.location || '設置場所未設定'} · {rack.mounts?.length || 0} mounted Resources</p>
            </div>
            <div class="flex items-center gap-2">
              <input class="input w-20" type="number" min="1" max="100" bind:value={capacityDraft[rack.id]} placeholder={String(rack.total_units)} aria-label={`${rack.resource_name} のU数`} />
              <button class="btn-secondary" on:click={() => updateCapacity(rack)} disabled={busy}>U数変更</button>
              <button class="icon-button" title="Rack配置情報を削除" on:click={() => removeRack(rack)}>×</button>
            </div>
          </header>

          <div class="grid grid-cols-1 gap-3 p-4 md:grid-cols-2">
            {#each ['front', 'rear'] as face}
              <div class="min-w-0">
                <div class="mb-2 flex items-center justify-between">
                  <h4 class="text-xs font-bold text-slate-700">{face === 'front' ? '前面' : '背面'}</h4>
                  <span class="text-[10px] text-slate-400">U{rack.total_units} → U1</span>
                </div>
                <div class="rack-face" style={`grid-template-rows: repeat(${rack.total_units}, 22px)`}>
                  {#each Array.from({ length: rack.total_units }, (_, index) => rack.total_units - index) as unit}
                    <div class="rack-unit-label" style={`grid-row:${rack.total_units - unit + 1};grid-column:1`}>{unit}</div>
                    <div class="rack-unit-empty" style={`grid-row:${rack.total_units - unit + 1};grid-column:2`}></div>
                  {/each}
                  {#each (rack.mounts || []).filter((mount) => mount.side === face || mount.side === 'both') as mount (mount.id)}
                    <div
                      class="rack-mount-block"
                      style={`grid-column:2;grid-row:${rack.total_units - mount.start_u - mount.height_u + 2} / span ${mount.height_u}`}
                      title={`${mount.resource_name}: U${mount.start_u}–U${mount.start_u + mount.height_u - 1}`}
                    >
                      <div class="min-w-0">
                        <b class="block truncate">{mount.resource_name}</b>
                        <span>{mount.resource_kind} · {mount.height_u}U · U{mount.start_u}</span>
                      </div>
                      <button class="ml-auto shrink-0 rounded px-1 text-white/80 hover:bg-white/20" title="取り外す" on:click={() => dispatch('unmount', { rack_id: rack.id, mount_id: mount.id })}>×</button>
                    </div>
                  {/each}
                </div>
              </div>
            {/each}
          </div>
        </section>
      {/each}
    </div>

    <section class="rounded-xl border border-line bg-white p-4">
      <div class="flex flex-wrap items-center justify-between gap-2">
        <div><p class="eyebrow">Rack placement</p><h3 class="mt-1 text-sm font-bold">機器を搭載</h3></div>
        <span class="text-xs text-muted">U位置はラック下端のU1から数えます。</span>
      </div>
      <form class="mt-3 grid grid-cols-1 gap-2 md:grid-cols-5" on:submit={mountResource}>
        <select class="input" bind:value={selectedRackId} aria-label="Rackを選択">
          {#each racks as rack}<option value={rack.id}>{rack.resource_name}</option>{/each}
        </select>
        <select class="input" bind:value={mountResourceId} aria-label="搭載Resourceを選択" required>
          <option value="">機器を選択</option>
          {#each unmountedResources as resource}<option value={resource.id}>{resource.name} · {resource.kind}</option>{/each}
        </select>
        <input class="input" type="number" min="1" max="100" bind:value={mountStart} aria-label="開始U" required />
        <div class="flex gap-2">
          <input class="input min-w-0" type="number" min="1" max="100" bind:value={mountHeight} aria-label="高さ U" required />
          <select class="input" bind:value={mountSide} aria-label="搭載面">
            <option value="front">前面</option><option value="rear">背面</option><option value="both">両面</option>
          </select>
        </div>
        <button class="btn-primary" type="submit" disabled={busy || !selectedRack || !mountResourceId || !unmountedResources.length}>搭載</button>
      </form>
      {#if !unmountedResources.length}
        <p class="mt-2 text-xs text-muted">搭載可能な未配置Resourceはありません。Resourceを追加するとここに表示されます。</p>
      {/if}
    </section>
  {:else}
    <section class="rounded-xl border border-dashed border-line bg-white p-10 text-center">
      <p class="text-sm font-semibold">Rackはまだ登録されていません</p>
      <p class="mt-1 text-xs text-muted">上のフォームからRack ResourceとU数を登録してください。</p>
    </section>
  {/if}

  <section class="rounded-xl border border-line bg-white p-4">
    <div class="flex items-center justify-between gap-2"><div><p class="eyebrow">Unassigned Resources</p><h3 class="mt-1 text-sm font-bold">ラック未搭載の機器</h3></div><b class="text-sm">{unmountedResources.length}</b></div>
    {#if unmountedResources.length}
      <div class="mt-3 flex flex-wrap gap-2">
        {#each unmountedResources as resource (resource.id)}
          <span class="rounded-lg border border-line bg-slate-50 px-3 py-2 text-xs"><b>{resource.name}</b><span class="ml-2 text-muted">{resource.kind}</span></span>
        {/each}
      </div>
    {:else}
      <p class="mt-2 text-xs text-muted">未搭載Resourceはありません。</p>
    {/if}
  </section>
</div>

<style>
  .rack-face { display: grid; grid-template-columns: 28px minmax(0, 1fr); gap: 1px; position: relative; padding: 5px; border: 1px solid #d9deea; border-radius: 9px; background: #e8ebf2; overflow: hidden; }
  .rack-unit-label { display: flex; align-items: center; justify-content: center; color: #738096; font-size: 9px; font-variant-numeric: tabular-nums; }
  .rack-unit-empty { border: 1px dashed #d6dbe6; border-radius: 2px; background: #fbfcff; }
  .rack-mount-block { z-index: 2; display: flex; min-height: 0; align-items: center; gap: 5px; overflow: hidden; border: 1px solid #5369ca; border-radius: 4px; background: linear-gradient(115deg, #6578d7, #4b5cba); padding: 2px 5px; color: white; font-size: 9px; line-height: 1.2; }
  .rack-mount-block span { display: block; opacity: .8; font-size: 8px; }
</style>
