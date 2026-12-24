<script>
  import { createEventDispatcher, onMount } from 'svelte';
  import StatusBadge from './StatusBadge.svelte';
  import {
    buildIndeterminateResolutionRequest,
    canCancelUnlinkedReconciliation,
    canCreateReconciliationWorkPlanTask,
    canCreateTypedReconciliationPlan,
    indeterminateResolutionChoices,
    isPostApplyObservation,
    reconciliationStateDescriptions as stateDescriptions,
    reconciliationStateLabels as stateLabels
  } from '../lib/reconciliation-view.js';

  export let api;
  export let resources = [];

  const dispatch = createEventDispatcher();
  let items = [];
  let selectedId = '';
  let detail = null;
  let events = null;
  let loading = false;
  let detailLoading = false;
  let eventsLoading = false;
  let error = '';
  let actionError = '';
  let statusFilter = '';
  let resourceFilter = '';
  let offset = 0;
  let total = 0;
  let limit = 25;
  let busy = '';
  let cancelReason = '';
  let approvalComment = '';
  let resolutionRationale = '';
  let showEvents = false;
  let workPlanOptions = [];
  let selectedWorkPlanId = '';
  let selectedWorkPlanDetails = null;
  let workPlansLoaded = false;
  let workPlansLoading = false;
  let workPlanSelectionError = '';

  $: rec = detail?.reconciliation || null;
  $: plan = detail?.plan?.plan || detail?.plan || null;
  $: approvals = detail?.plan?.approvals || [];
  $: activeApproval = approvals.find((item) => item.decision === 'approved' && item.currently_valid);
  $: staleEvidence = !!detail && (
    detail.desired_state?.is_current_revision === false ||
    detail.authorization?.matches_captured_fingerprint === false ||
    (approvals.some((item) => item.decision === 'approved') && !activeApproval) ||
    (['pending', 'processing', 'plan_ready', 'awaiting_approval', 'ready_to_execute'].includes(rec?.status) &&
      !!detail.latest_observation && detail.latest_observation.id !== rec?.source_observation_id)
  );
  $: canCancelDirectly = canCancelUnlinkedReconciliation(rec);
  $: latestObservationIsPostApply = isPostApplyObservation(rec, detail?.verification, detail?.latest_observation);
  $: canCancelWorkPlan = rec?.status === 'ready_to_execute' && rec.work_plan_id && !rec.job_id && detail?.work_plan;
  $: canCreateTypedPlan = canCreateTypedReconciliationPlan(rec);
  $: canCreateWorkPlanTask = canCreateReconciliationWorkPlanTask(rec, plan, selectedWorkPlanDetails);
  $: canPreview = plan && ['draft', 'previewed', 'approval_required', 'approved', 'partially_applied', 'failed', 'verification_failed', 'stale'].includes(plan.status);
  $: canApprove = plan && ['approval_required', 'approved'].includes(plan.status) && !!plan.plan_digest && !!plan.preview_id;
  $: pageEnd = Math.min(offset + limit, total);

  function date(value) {
    return value ? new Date(value).toLocaleString('ja-JP') : '—';
  }

  function shortId(value) {
    return value ? `${value.slice(0, 8)}…${value.slice(-4)}` : '—';
  }

  function stateLabel(status) {
    return stateLabels[status] || status || '不明';
  }

  function explainError(cause) {
    if (cause?.status === 403) return 'この情報を表示する権限がありません。Policy の audit / discovery / operations / WorkPlan 権限を確認してください。';
    if (cause?.status === 404) return '対象の Reconciliation が見つからないか、この Tenant から参照できません。';
    return cause?.message || 'API の読み込みに失敗しました。';
  }

  async function refreshList({ preserveSelection = true } = {}) {
    loading = true;
    error = '';
    const previousId = preserveSelection ? selectedId : '';
    try {
      const params = new URLSearchParams({ limit: String(limit), offset: String(offset) });
      if (statusFilter) params.set('status', statusFilter);
      if (resourceFilter) params.set('resource_id', resourceFilter);
      const result = await api(`/reconciliations?${params.toString()}`);
      items = result.items || [];
      total = result.total || 0;
      if (previousId && items.some((item) => item.id === previousId)) {
        selectedId = previousId;
        await refreshDetail(previousId);
      } else if (items.length) {
        await selectItem(items[0].id);
      } else {
        selectedId = '';
        detail = null;
        events = null;
      }
    } catch (cause) {
      error = explainError(cause);
      items = [];
      total = 0;
    } finally {
      loading = false;
    }
  }

  async function refreshDetail(id = selectedId) {
    if (!id) return;
    detailLoading = true;
    actionError = '';
    try {
      detail = await api(`/reconciliations/${id}`);
      if (showEvents) await refreshEvents(id);
    } catch (cause) {
      actionError = explainError(cause);
      detail = null;
    } finally {
      detailLoading = false;
    }
  }

  async function createTypedPlan() {
    if (!rec || !canCreateTypedPlan) return;
    if (!window.confirm('保存済みの Reconciliation 証拠から、Linux Native Interface MTU 用の型付き Plan を作成しますか。Plan 作成は外部設定を変更しません。')) return;
    await runAction('typed-plan', async () => {
      await api('/reconciliations/' + rec.id + '/plan', { method: 'POST' });
    }, '証拠に基づく型付き MTU Plan を作成しました。Preview を確認してください。');
  }

  async function selectItem(id) {
    selectedId = id;
    selectedWorkPlanId = '';
    selectedWorkPlanDetails = null;
    workPlansLoaded = false;
    workPlanOptions = [];
    showEvents = false;
    events = null;
    await refreshDetail(id);
  }

  async function refreshEvents(id = selectedId) {
    if (!id) return;
    eventsLoading = true;
    try {
      events = await api(`/reconciliations/${id}/events`);
    } catch (cause) {
      events = null;
      actionError = explainError(cause);
    } finally {
      eventsLoading = false;
    }
  }

  async function runAction(name, action, successMessage) {
    busy = name;
    actionError = '';
    try {
      await action();
      await refreshList();
      if (successMessage) actionError = successMessage;
    } catch (cause) {
      await refreshList();
      actionError = explainError(cause);
    } finally {
      busy = '';
    }
  }

  async function createPreview() {
    if (!plan?.id) return;
    await runAction('preview', async () => {
      await api(`/operations/plans/${plan.id}/preview`, { method: 'POST' });
    }, 'Preview を更新しました。古い承認は再利用されません。');
  }

  async function submitApproval(decision) {
    if (!plan?.id || !plan.plan_digest) return;
    const actionText = decision === 'approved' ? 'この Preview を承認' : 'この Plan を却下';
    if (!window.confirm(`${actionText}しますか。サーバー側で Digest、Preview の有効期限、申請者との Principal 分離が再確認されます。`)) return;
    await runAction('approval', async () => {
      await api(`/operations/plans/${plan.id}/approvals`, {
        method: 'POST',
        body: JSON.stringify({ plan_digest: plan.plan_digest, decision, comment: approvalComment || null })
      });
      approvalComment = '';
    }, decision === 'approved' ? 'Plan を承認しました。' : 'Plan を却下しました。');
  }

  async function cancelReconciliation() {
    if (!rec || !cancelReason.trim()) return;
    if (!window.confirm('この Reconciliation を実行開始前にキャンセルしますか。')) return;
    await runAction('cancel', async () => {
      await api(`/reconciliations/${rec.id}/cancel`, {
        method: 'POST',
        body: JSON.stringify({ expected_revision: rec.revision, reason: cancelReason.trim() })
      });
      cancelReason = '';
    }, 'Reconciliation をキャンセルしました。');
  }

  async function cancelWorkPlan() {
    const workPlan = detail?.work_plan;
    if (!workPlan || !rec || !window.confirm('Job 開始前の WorkPlan をキャンセルしますか。')) return;
    await runAction('work-plan-cancel', async () => {
      await api(`/work-plans/${workPlan.id}/cancel`, {
        method: 'POST',
        body: JSON.stringify({ expected_version: workPlan.version, reason: 'Reconciliation を実行開始前にキャンセル' })
      });
    }, 'WorkPlan をキャンセルしました。');
  }

  async function loadWorkPlanOptions() {
    workPlansLoading = true;
    workPlanSelectionError = '';
    selectedWorkPlanDetails = null;
    try {
      const result = await api('/work-plans?limit=100&offset=0');
      workPlanOptions = (result.items || []).filter((item) => ['draft', 'planned', 'suspended'].includes(item.status));
      workPlansLoaded = true;
    } catch (cause) {
      workPlanSelectionError = explainError(cause);
      workPlanOptions = [];
      workPlansLoaded = false;
    } finally {
      workPlansLoading = false;
    }
  }

  async function selectWorkPlan(id) {
    selectedWorkPlanId = id;
    selectedWorkPlanDetails = null;
    workPlanSelectionError = '';
    if (!id) return;
    workPlansLoading = true;
    try {
      const workPlan = await api('/work-plans/' + id + '?limit=100&offset=0');
      selectedWorkPlanDetails = workPlan;
      if (workPlan.targets?.length !== 1 || workPlan.targets[0]?.resource_id !== rec?.resource_id) {
        workPlanSelectionError = '選択した WorkPlan は対象 Resource が1件だけで、この Reconciliation の Resource と一致する必要があります。';
      } else if (!['draft', 'planned', 'suspended'].includes(workPlan.status)) {
        workPlanSelectionError = '選択した WorkPlan は Task を追加できる状態ではありません。';
      }
    } catch (cause) {
      workPlanSelectionError = explainError(cause);
    } finally {
      workPlansLoading = false;
    }
  }

  async function createWorkPlanTask() {
    if (!rec || !canCreateWorkPlanTask || !selectedWorkPlanDetails) return;
    if (!window.confirm('承認済み Preview と完全一致する MTU Task を選択した WorkPlan に追加しますか。まだ Job は作成・実行されません。')) return;
    await runAction('create-task', async () => {
      await api('/reconciliations/' + rec.id + '/work-plan-task', {
        method: 'POST',
        body: JSON.stringify({
          work_plan_id: selectedWorkPlanDetails.id,
          expected_work_plan_version: selectedWorkPlanDetails.version,
          client_request_id: crypto.randomUUID()
        })
      });
      workPlansLoaded = false;
      selectedWorkPlanDetails = null;
      selectedWorkPlanId = '';
    }, '承認済み Reconciliation Task を WorkPlan に追加しました。実行状態は Job で確認できます。');
  }

  async function resolveJob(decision) {
    const taskId = rec?.work_plan_task_id;
    const jobId = rec?.job_id;
    if (!taskId || !jobId || !resolutionRationale.trim()) return;
    const labels = {
      confirm_succeeded: '外部操作が成功したと確認',
      confirm_not_applied: '外部操作が適用されていないと確認',
      confirm_failed: '外部操作が失敗したと確認'
    };
    if (!window.confirm(`${labels[decision]}しますか。実行 Run と Resource 所有権の整合性はサーバー側で検証されます。`)) return;
    await runAction('resolve-job', async () => {
      const request = buildIndeterminateResolutionRequest(decision, resolutionRationale);
      await api(`/work-plan-tasks/${taskId}/jobs/${jobId}/resolve`, {
        method: 'POST',
        body: JSON.stringify(request)
      });
      resolutionRationale = '';
    }, 'Job の結果を解決しました。続けて Reconciliation と読み戻し状態を確認してください。');
  }

  function openPlan() {
    if (plan?.id) dispatch('openPlan', { planId: plan.id });
  }

  onMount(() => refreshList({ preserveSelection: false }));
</script>

<div class="reconciliation-page mt-5">
  <section class="panel overflow-hidden">
    <div class="flex flex-wrap items-center justify-between gap-3 border-b border-line px-5 py-4">
      <div>
        <p class="panel-title">Desired State Reconciliation</p>
        <p class="mt-1 text-[11px] text-slate-400">Drift の受付から Plan、承認、Job、読み戻し、収束までを追跡します。</p>
      </div>
      <div class="flex flex-wrap items-center gap-2">
        <select class="input recon-filter" bind:value={statusFilter} aria-label="状態で絞り込み" on:change={() => { offset = 0; refreshList({ preserveSelection: false }); }}>
          <option value="">すべての状態</option>
          {#each Object.entries(stateLabels) as [value, label]}<option {value}>{label}</option>{/each}
        </select>
        <select class="input recon-filter" bind:value={resourceFilter} aria-label="Resourceで絞り込み" on:change={() => { offset = 0; refreshList({ preserveSelection: false }); }}>
          <option value="">すべてのResource</option>
          {#each resources as resource}<option value={resource.id}>{resource.name}</option>{/each}
        </select>
        <button class="btn-secondary" on:click={() => refreshList()} disabled={loading}>↻ 更新</button>
      </div>
    </div>
    {#if error}<div class="page-alert error-banner mx-4">{error}</div>{/if}
    <div class="reconciliation-layout">
      <div class="reconciliation-list">
        {#if loading && !items.length}
          <div class="empty-list"><p class="text-sm font-semibold">Reconciliation を読み込んでいます…</p></div>
        {:else if items.length}
          {#each items as item}
            <button class="reconciliation-row" class:selected={selectedId === item.id} on:click={() => selectItem(item.id)}>
              <div class="flex min-w-0 items-start justify-between gap-2">
                <div class="min-w-0">
                  <p class="truncate text-xs font-bold">{item.resource_name}</p>
                  <p class="mt-1 truncate text-[10px] text-slate-400">{item.source_path} · rev {item.revision}</p>
                </div>
                <StatusBadge status={item.status} />
              </div>
              <div class="mt-2 flex flex-wrap gap-x-3 gap-y-1 text-[10px] text-slate-500">
                <span>Request {item.device_plan_request_status}</span>
                <span>Desired v{item.desired_state_version}</span>
                <span>Drift {shortId(item.drift_candidate_id)}</span>
                {#if item.plan_status}<span>Plan {item.plan_status}</span>{/if}
                {#if item.work_plan_status}<span>WorkPlan {item.work_plan_status}</span>{/if}
                {#if item.task_status}<span>Task {item.task_status}</span>{/if}
                {#if item.job_status}<span>Job {item.job_status} · {item.job_attempts || 0} attempts</span>{/if}
              </div>
              {#if item.status === 'verification_pending'}
                <p class="mt-2 text-[10px] text-amber-700">Read-back · {item.verification_attempt_count || 0} attempts · next {date(item.verification_next_attempt_at)}</p>
                {#if item.verification_last_error}<p class="mt-1 line-clamp-2 text-[10px] text-rose-700">{item.verification_last_error}</p>{/if}
              {/if}
              <div class="mt-2 flex items-center justify-between text-[10px] text-slate-400">
                <span>{date(item.updated_at)}</span>
                <span>{shortId(item.id)}</span>
              </div>
            </button>
          {/each}
        {:else}
          <div class="empty-list px-6">
            <div class="empty-orbit small">⇄</div>
            <p class="mt-3 text-sm font-bold">Reconciliation はありません</p>
            <p class="mt-1 max-w-xs text-xs leading-5 text-muted">Resource の Drift から「Plan Request」を作成すると、ここで処理の進行を確認できます。</p>
          </div>
        {/if}
        <div class="flex items-center justify-between border-t border-line px-4 py-3 text-[10px] text-slate-400">
          <span>{total ? `${offset + 1}–${pageEnd} / ${total}` : '0 件'}</span>
          <div class="flex gap-1">
            <button class="btn-secondary recon-page-button" disabled={offset <= 0 || loading} on:click={() => { offset = Math.max(0, offset - limit); refreshList({ preserveSelection: false }); }}>前へ</button>
            <button class="btn-secondary recon-page-button" disabled={offset + limit >= total || loading} on:click={() => { offset += limit; refreshList({ preserveSelection: false }); }}>次へ</button>
          </div>
        </div>
      </div>

      <div class="reconciliation-detail">
        {#if detailLoading}
          <div class="empty-list"><p class="text-sm font-semibold">詳細を読み込んでいます…</p></div>
        {:else if rec}
          <div class="flex flex-wrap items-start justify-between gap-3 border-b border-line px-5 py-4">
            <div class="min-w-0">
              <p class="eyebrow">Reconciliation Detail</p>
              <h2 class="mt-1 break-words text-base font-bold">{detail.resource?.name || shortId(rec.resource_id)}</h2>
              <p class="mt-1 break-all text-[10px] text-slate-400">{rec.id} · Revision {rec.revision} · {rec.source_path}</p>
              <button class="btn-secondary recon-page-button mt-2" on:click={() => dispatch('openResource', { resourceId: rec.resource_id })}>Resource / Map で開く ↗</button>
            </div>
            <StatusBadge status={rec.status} />
          </div>

          {#if actionError}<div class="page-alert mx-4 mt-3 notice-banner">{actionError}</div>{/if}
          <div class="space-y-4 p-5">
            <section class:danger-banner={['indeterminate', 'conflict'].includes(rec.status)} class:warning-stack={['verification_pending', 'awaiting_approval', 'ready_to_execute'].includes(rec.status)} class="rounded-xl border border-line bg-slate-50 p-3">
              <p class="text-xs font-bold text-slate-800">{stateLabel(rec.status)}</p>
              <p class="mt-1 text-[11px] leading-5 text-slate-600">{stateDescriptions[rec.status] || '状態の詳細は履歴を確認してください。'}</p>
              {#if rec.transition_metadata?.reason}<p class="mt-2 text-[10px] text-slate-500">理由: {rec.transition_metadata.reason}</p>{/if}
              {#if rec.transition_metadata?.message}<p class="mt-2 text-[10px] text-slate-500">{rec.transition_metadata.message}</p>{/if}
            </section>

            {#if staleEvidence}
              <div class="danger-banner">保存済み証拠の一部が現在の状態と一致しません。現在の Desired State、Authorization、Approval を確認してください。古い承認を使った実行はサーバー側で拒否されます。</div>
            {/if}

            <section>
              <p class="text-xs font-bold text-slate-700">Request / Source Evidence</p>
              <div class="mt-2 grid grid-cols-2 gap-2">
                <div class="mini-metric"><span>Request</span><b>{detail.request?.status || '—'}</b></div>
                <div class="mini-metric"><span>Desired State version</span><b>{rec.desired_state_version}</b></div>
                <div class="mini-metric"><span>Desired value</span><b>{JSON.stringify(rec.desired_value)}</b></div>
                <div class="mini-metric"><span>Observed value</span><b>{JSON.stringify(rec.observed_value)}</b></div>
                <div class="mini-metric"><span>Source Observation</span><b>{shortId(rec.source_observation_id)}</b></div>
                <div class="mini-metric"><span>Source Snapshot</span><b>{shortId(rec.source_snapshot_id)}</b></div>
              </div>
              <div class="mt-2 grid gap-2 md:grid-cols-2">
                <details class="rounded-xl border border-line p-3">
                  <summary class="cursor-pointer text-[11px] font-semibold">Source Observation</summary>
                  <p class="mt-2 text-[10px] text-slate-500">{date(detail.source_observation?.observed_at)} · {detail.source_observation?.success ? '成功' : '失敗'}</p>
                  <pre class="mt-2 max-h-48 overflow-auto rounded-lg bg-slate-900 p-2 text-[10px] text-slate-100">{JSON.stringify(detail.source_observation?.normalized_data || {}, null, 2)}</pre>
                </details>
                <details class="rounded-xl border border-line p-3">
                  <summary class="cursor-pointer text-[11px] font-semibold">Source Snapshot</summary>
                  <p class="mt-2 text-[10px] text-slate-500">{date(detail.source_snapshot?.created_at)}</p>
                  <pre class="mt-2 max-h-48 overflow-auto rounded-lg bg-slate-900 p-2 text-[10px] text-slate-100">{JSON.stringify(detail.source_snapshot?.normalized_data || {}, null, 2)}</pre>
                </details>
              </div>
              {#if detail.desired_state}
                <div class="mt-2 rounded-xl border border-line p-3">
                  <div class="flex flex-wrap justify-between gap-2"><p class="text-[11px] font-semibold">Current Desired State</p><span class="text-[10px]" class:text-emerald-700={detail.desired_state.is_current_revision} class:text-rose-700={!detail.desired_state.is_current_revision}>{detail.desired_state.is_current_revision ? 'Captured revision matches' : 'STALE · revision changed'}</span></div>
                  <p class="mt-1 text-[10px] text-slate-400">v{detail.desired_state.version} · 更新 {date(detail.desired_state.updated_at)}</p>
                  <pre class="mt-2 max-h-40 overflow-auto rounded-lg bg-slate-900 p-2 text-[10px] text-slate-100">{JSON.stringify(detail.desired_state.state, null, 2)}</pre>
                </div>
              {/if}
              {#if detail.authorization}
                <div class="mt-2 rounded-xl border border-line p-3 text-[10px]">
                  <div class="flex justify-between gap-2"><span class="font-semibold">Discovery Authorization</span><span class:text-emerald-700={detail.authorization.matches_captured_fingerprint} class:text-rose-700={!detail.authorization.matches_captured_fingerprint}>{detail.authorization.matches_captured_fingerprint ? 'Captured binding matches' : 'Changed since request'}</span></div>
                  <p class="mt-1 text-slate-500">{detail.authorization.adapter_id} · enabled {String(detail.authorization.enabled)} · read {String(detail.authorization.read_allowed)} · config {String(detail.authorization.config_change_allowed)}</p>
                </div>
              {/if}
            </section>

            <section>
              <div class="flex items-center justify-between gap-2"><p class="text-xs font-bold text-slate-700">Operation Plan / Approval</p>{#if plan?.id}<button class="btn-secondary recon-page-button" on:click={openPlan}>Operations で開く ↗</button>{/if}</div>
              {#if canCreateTypedPlan}
                <div class="mt-2 rounded-xl border border-indigo-200 bg-indigo-50 p-3">
                  <p class="text-[11px] font-semibold text-indigo-900">型付き MTU Plan の作成</p>
                  <p class="mt-1 text-[10px] leading-5 text-indigo-800">保存済み Drift / Observation / Snapshot / Desired State / Authorization から、Linux Native Interface MTU 用の Plan を作成します。任意の Plan payload は受け付けません。</p>
                  <button class="btn-primary mt-2" on:click={createTypedPlan} disabled={busy !== ''}>型付き MTU Plan を作成</button>
                </div>
              {/if}
              {#if plan}
                <div class="mt-2 rounded-xl border border-line p-3">
                  <div class="flex flex-wrap items-center justify-between gap-2"><p class="text-xs font-semibold">{plan.title || plan.operation || 'Operation Plan'}</p><StatusBadge status={plan.status} /></div>
                  <p class="mt-1 break-all text-[10px] text-slate-500">Plan {plan.id} · Digest {plan.plan_digest || rec.plan_digest || '—'}</p>
                  <p class="mt-1 text-[10px] text-slate-500">Preview {shortId(plan.preview_id)} · revision {plan.preview_revision ?? '—'} · expires {date(plan.expires_at)}</p>
                  <p class="mt-1 break-all text-[10px] text-slate-500">Requester {plan.requested_by_principal_id || rec.requested_by_principal_id || '—'}</p>
                  {#if approvals.length}
                    <div class="mt-3 space-y-2">
                      {#each approvals as approval}
                        <div class="rounded-lg bg-slate-50 p-2 text-[10px]">
                          <div class="flex flex-wrap justify-between gap-2"><b>{approval.decision} · {shortId(approval.approver_principal_id)}</b><span class:text-emerald-700={approval.currently_valid} class:text-rose-700={!approval.currently_valid}>{approval.currently_valid ? '有効' : '無効・期限切れ'}</span></div>
                          <p class="mt-1 text-slate-500">{date(approval.created_at)} · Preview rev {approval.preview_revision} · {approval.invalidation_reason || ''}</p>
                        </div>
                      {/each}
                    </div>
                  {:else}<p class="mt-2 text-[10px] text-slate-400">承認記録はありません。</p>{/if}
                  {#if detail.plan?.runs?.length}
                    <div class="mt-3 border-t border-line pt-3">
                      <p class="text-[11px] font-semibold">Operations Runs</p>
                      <div class="mt-2 space-y-1.5">
                        {#each detail.plan.runs as run}
                          <div class="rounded-lg bg-slate-50 p-2 text-[10px]">
                            <div class="flex flex-wrap items-center justify-between gap-2"><b>{run.phase} · {shortId(run.id)}</b><StatusBadge status={run.status} /></div>
                            <p class="mt-1 text-slate-500">{date(run.started_at)} · completed {date(run.completed_at)} · actor {shortId(run.started_by_principal_id)}</p>
                            {#if run.summary}<p class="mt-1 text-slate-600">{run.summary}</p>{/if}
                            {#if run.error}<p class="mt-1 text-rose-700">{run.error}</p>{/if}
                          </div>
                        {/each}
                      </div>
                    </div>
                  {/if}
                  <details class="mt-3 rounded-lg border border-line p-3">
                    <summary class="cursor-pointer text-[11px] font-semibold">Preview 内容・Plan Steps・検証情報</summary>
                    <div class="mt-3 space-y-3">
                      <div>
                        <p class="text-[10px] font-semibold text-slate-600">Adapter Preview</p>
                        <pre class="mt-1 max-h-48 overflow-auto rounded-lg bg-slate-900 p-2 text-[10px] text-slate-100">{JSON.stringify(plan.adapter_preview || {}, null, 2)}</pre>
                      </div>
                      <div>
                        <p class="text-[10px] font-semibold text-slate-600">Plan Steps ({plan.steps?.length || 0})</p>
                        {#each plan.steps || [] as step}
                          <div class="mt-1 rounded-lg bg-slate-50 p-2 text-[10px]">
                            <div class="flex flex-wrap items-center justify-between gap-2"><b>{step.ordinal}. {step.description}</b><StatusBadge status={step.status} /></div>
                            <p class="mt-1 text-slate-500">{step.action} · {step.capability} · rollback {String(step.rollback_supported)}</p>
                            {#if step.before_state}<pre class="mt-1 overflow-auto text-[9px] text-slate-500">Before {JSON.stringify(step.before_state)}</pre>{/if}
                            <pre class="mt-1 max-h-24 overflow-auto text-[9px] text-slate-500">Desired {JSON.stringify(step.desired_state)}</pre>
                          </div>
                        {/each}
                      </div>
                      {#each [['Validation', plan.validation], ['Impact', plan.impact], ['Preconditions', plan.preconditions], ['Capabilities', plan.capabilities], ['Warnings', plan.warnings]] as entry}
                        <div>
                          <p class="text-[10px] font-semibold text-slate-600">{entry[0]}</p>
                          <pre class="mt-1 max-h-32 overflow-auto rounded-lg bg-slate-50 p-2 text-[9px] text-slate-600">{JSON.stringify(entry[1] ?? [], null, 2)}</pre>
                        </div>
                      {/each}
                    </div>
                  </details>
                  {#if canPreview}
                    <button class="btn-secondary mt-3" on:click={createPreview} disabled={busy !== ''}>Preview を更新</button>
                  {/if}
                  {#if canApprove}
                    <div class="mt-3 rounded-lg border border-amber-200 bg-amber-50 p-3">
                      <p class="text-[11px] font-semibold text-amber-900">別 Principal による承認</p>
                      <p class="mt-1 break-all text-[10px] text-amber-800">承認対象 Digest {plan.plan_digest}</p>
                      <textarea class="input mt-2 min-h-16" bind:value={approvalComment} placeholder="承認コメント（任意）"></textarea>
                      <div class="mt-2 flex flex-wrap gap-2"><button class="btn-primary" on:click={() => submitApproval('approved')} disabled={busy !== ''}>承認</button><button class="btn-secondary" on:click={() => submitApproval('rejected')} disabled={busy !== ''}>却下</button></div>
                      <p class="mt-2 text-[10px] text-amber-800">申請者本人の承認、期限切れ Preview、古い Digest はサーバー側で拒否されます。</p>
                    </div>
                  {/if}
                </div>
              {:else}
                <p class="mt-2 rounded-xl bg-slate-50 p-3 text-[11px] text-slate-400">Operation Plan はまだ作成されていません。</p>
              {/if}
              {#if plan?.status === 'approved' && rec?.status === 'plan_ready' && !rec.work_plan_id}
                <div class="mt-3 rounded-xl border border-indigo-200 bg-indigo-50 p-3">
                  <p class="text-[11px] font-semibold text-indigo-900">承認済み Plan を WorkPlan Task に登録</p>
                  <p class="mt-1 text-[10px] leading-5 text-indigo-800">対象 Resource がこの Reconciliation の Resource だけである WorkPlan を選択します。サーバー側でも Task Binding、Digest、Preview、承認を再検証します。</p>
                  {#if !workPlansLoaded}
                    <button class="btn-secondary mt-2" on:click={loadWorkPlanOptions} disabled={workPlansLoading || busy !== ''}>WorkPlan を読み込む</button>
                  {:else}
                    <select class="input mt-2 w-full" bind:value={selectedWorkPlanId} on:change={(event) => selectWorkPlan(event.currentTarget.value)}>
                      <option value="">WorkPlan を選択</option>
                      {#each workPlanOptions as option}<option value={option.id}>{option.title} · {option.status} · v{option.version}</option>{/each}
                    </select>
                  {/if}
                  {#if workPlansLoading}<p class="mt-2 text-[10px] text-slate-500">WorkPlan を確認しています…</p>{/if}
                  {#if workPlanSelectionError}<p class="mt-2 text-[10px] text-rose-700">{workPlanSelectionError}</p>{/if}
                  {#if selectedWorkPlanDetails && !workPlanSelectionError}
                    <p class="mt-2 text-[10px] text-slate-600">対象 Resource と状態を確認しました。Task 追加後も Job の実行開始には WorkPlan の開始・担当者確認が必要です。</p>
                    <button class="btn-primary mt-2" on:click={createWorkPlanTask} disabled={busy !== '' || !canCreateWorkPlanTask}>WorkPlan Task を作成</button>
                  {/if}
                  {#if workPlansLoaded && !workPlanOptions.length}<p class="mt-2 text-[10px] text-slate-500">利用可能な Draft / Planned / Suspended WorkPlan がありません。Work &amp; Maintenance で Resource を対象にした WorkPlan を作成してください。</p>{/if}
                </div>
              {/if}
            </section>

            <section>
              <p class="text-xs font-bold text-slate-700">WorkPlan / Task / Job</p>
              {#if detail.work_plan}
                <div class="mt-2 rounded-xl border border-line p-3">
                  <div class="flex flex-wrap items-center justify-between gap-2"><b class="text-xs">{detail.work_plan.title}</b><StatusBadge status={detail.work_plan.status} /></div>
                  <p class="mt-1 text-[10px] text-slate-500">WorkPlan {shortId(detail.work_plan.id)} · version {detail.work_plan.version} · progress {detail.work_plan.progress?.task_progress ?? detail.work_plan.progress?.manual_progress ?? '—'}%</p>
                  {#if detail.work_plan.tasks?.length}
                    <div class="mt-2 space-y-1.5">{#each detail.work_plan.tasks as task}<div class="flex items-center justify-between gap-2 rounded-lg bg-slate-50 p-2 text-[10px]"><span class="min-w-0 truncate">{task.title}</span><StatusBadge status={task.status} /></div>{/each}</div>
                  {/if}
                  {#if detail.task}<p class="mt-2 text-[10px] text-slate-500">Task {shortId(detail.task.id)} · {detail.task.task_kind} · {detail.task.status}</p>{/if}
                  {#if canCancelWorkPlan}<button class="btn-danger mt-3" on:click={cancelWorkPlan} disabled={busy !== ''}>Job 開始前に WorkPlan をキャンセル</button>{/if}
                </div>
              {:else}<p class="mt-2 rounded-xl bg-slate-50 p-3 text-[11px] text-slate-400">WorkPlan / Task は未作成です。</p>{/if}
              {#if detail.job}
                <div class="mt-2 rounded-xl border border-line p-3">
                  <div class="flex flex-wrap items-center justify-between gap-2"><b class="text-xs">Job {shortId(detail.job.id)}</b><StatusBadge status={detail.job.status} /></div>
                  <p class="mt-1 text-[10px] text-slate-500">{detail.job.kind} · {detail.job.attempts}/{detail.job.max_attempts} attempts · {detail.job.retry_safety || '—'}</p>
                  {#if detail.job.last_error_message}<p class="mt-2 text-[10px] text-rose-700">{detail.job.last_error_code}: {detail.job.last_error_message}</p>{/if}
                  {#if detail.job_attempts?.length}
                    <div class="mt-2 space-y-1.5">{#each detail.job_attempts as attempt}<div class="rounded-lg bg-slate-50 p-2 text-[10px]"><div class="flex justify-between gap-2"><b>Attempt {attempt.attempt_number} · generation {attempt.generation}</b><StatusBadge status={attempt.status} /></div><p class="mt-1 text-slate-500">{date(attempt.started_at)} · external started {String(!!attempt.external_started_at)}</p>{#if attempt.error_message}<p class="mt-1 text-rose-700">{attempt.error_code}: {attempt.error_message}</p>{/if}</div>{/each}</div>
                  {/if}
                </div>
              {/if}
            </section>

            {#if rec.status === 'verification_pending' || detail.latest_observation}
              <section>
                <p class="text-xs font-bold text-slate-700">Post-Apply Observation / Convergence</p>
                <div class="mt-2 rounded-xl border border-line p-3">
                  {#if detail.latest_observation}
                    <div class="flex flex-wrap justify-between gap-2 text-[11px]"><b>{latestObservationIsPostApply ? 'Post-Apply Observation' : detail.latest_observation.id === rec.source_observation_id ? 'Source Observation (latest)' : 'Latest Discovery Observation'} {shortId(detail.latest_observation.id)}</b><StatusBadge status={detail.latest_observation.success ? (latestObservationIsPostApply ? 'verified' : 'success') : 'failed'} /></div>
                    {#if rec.status === 'verification_pending' && !latestObservationIsPostApply}<p class="mt-1 text-[10px] text-amber-700">Verification 開始時刻より新しい Observation / Snapshot がまだありません。</p>{/if}
                    <p class="mt-1 text-[10px] text-slate-500">{date(detail.latest_observation.observed_at)} · received {date(detail.latest_observation.received_at)}</p>
                    <p class="mt-1 text-[10px] text-slate-500">Latest Snapshot {shortId(detail.latest_snapshot?.id)} · {detail.latest_snapshot ? 'persisted' : 'not available'}</p>
                    <pre class="mt-2 max-h-36 overflow-auto rounded-lg bg-slate-900 p-2 text-[10px] text-slate-100">{JSON.stringify(detail.latest_observation.normalized_data || {}, null, 2)}</pre>
                  {:else}
                    <p class="text-[11px] text-slate-500">Apply 後の Observation はまだありません。</p>
                  {/if}
                  {#if detail.verification}
                    <p class="mt-2 text-[10px] text-slate-500">Verification started {date(detail.verification.verification_started_at)} · attempts {detail.verification.attempt_count} · next {date(detail.verification.next_attempt_at)}</p>
                    {#if detail.verification.last_error}<p class="mt-1 text-[10px] text-rose-700">{detail.verification.last_error}</p>{/if}
                  {/if}
                </div>
              </section>
            {/if}

            {#if canCancelDirectly}
              <section class="rounded-xl border border-rose-200 bg-rose-50 p-3">
                <p class="text-xs font-bold text-rose-900">実行開始前のキャンセル</p>
                <input class="input mt-2" bind:value={cancelReason} placeholder="キャンセル理由" maxlength="500" />
                <button class="btn-danger mt-2" on:click={cancelReconciliation} disabled={busy !== '' || !cancelReason.trim()}>Reconciliation をキャンセル</button>
              </section>
            {/if}

            {#if rec.status === 'indeterminate' && rec.work_plan_task_id && rec.job_id}
              <section class="rounded-xl border border-rose-300 bg-rose-50 p-3">
                <p class="text-xs font-bold text-rose-900">Indeterminate Job の人による解決</p>
                <p class="mt-1 text-[10px] leading-5 text-rose-800">外部操作の結果を調査してから選択してください。Resource 所有権、Run、Job Attempt の整合性はサーバー側で検査されます。再実行の許可はこの画面から行えません。</p>
                <textarea class="input mt-3 min-h-20" bind:value={resolutionRationale} placeholder="判断理由と確認した証拠" maxlength="2000"></textarea>
                <div class="mt-2 flex flex-wrap gap-2">
                  {#if indeterminateResolutionChoices.includes('confirm_succeeded')}<button class="btn-primary" on:click={() => resolveJob('confirm_succeeded')} disabled={busy !== '' || !resolutionRationale.trim()}>成功を確認</button>{/if}
                  {#if indeterminateResolutionChoices.includes('confirm_not_applied')}<button class="btn-secondary" on:click={() => resolveJob('confirm_not_applied')} disabled={busy !== '' || !resolutionRationale.trim()}>未適用を確認</button>{/if}
                  {#if indeterminateResolutionChoices.includes('confirm_failed')}<button class="btn-danger" on:click={() => resolveJob('confirm_failed')} disabled={busy !== '' || !resolutionRationale.trim()}>失敗を確認</button>{/if}
                </div>
              </section>
            {/if}

            <section class="border-t border-line pt-3">
              <div class="flex flex-wrap items-center justify-between gap-2">
                <p class="text-xs font-bold text-slate-700">Audit / State History / Outbox</p>
                <button class="btn-secondary recon-page-button" on:click={async () => { showEvents = !showEvents; if (showEvents && !events) await refreshEvents(); }} disabled={eventsLoading}>{showEvents ? '閉じる' : 'イベント履歴を表示'}</button>
              </div>
              {#if showEvents}
                {#if eventsLoading}<p class="mt-3 text-xs text-slate-400">履歴を読み込んでいます…</p>
                {:else if events}
                  <div class="mt-3 space-y-3">
                    <div><p class="text-[11px] font-semibold">State Transitions ({events.transitions?.length || 0})</p>{#each events.transitions || [] as transition}<div class="mt-1 rounded-lg bg-slate-50 p-2 text-[10px]"><b>#{transition.revision} · {transition.from_state || '∅'} → {transition.to_state}</b><p class="mt-1 text-slate-500">{date(transition.created_at)} · actor {shortId(transition.actor_principal_id)}</p>{#if transition.metadata?.reason}<p class="mt-1 text-slate-500">{transition.metadata.reason}</p>{/if}</div>{/each}</div>
                    <div><p class="text-[11px] font-semibold">Audit Events ({events.audit?.length || 0})</p>{#each events.audit || [] as event}<div class="mt-1 rounded-lg bg-slate-50 p-2 text-[10px]"><b>{event.event_type}</b><p class="mt-1 text-slate-500">{date(event.created_at)} · actor {shortId(event.principal_id)}</p><pre class="mt-1 overflow-x-auto text-[9px] text-slate-500">{JSON.stringify(event.metadata, null, 2)}</pre></div>{/each}</div>
                    <div><p class="text-[11px] font-semibold">Outbox / Consumer Receipts ({events.outbox?.length || 0})</p>{#each events.outbox || [] as event}<div class="mt-1 rounded-lg border border-line p-2 text-[10px]"><div class="flex flex-wrap justify-between gap-2"><b>{event.event_type}</b><StatusBadge status={event.delivery_status} /></div><p class="mt-1 break-all text-slate-500">{event.event_key}</p><p class="mt-1 text-slate-500">attempts {event.attempts} · generation {event.generation} · delivered {date(event.delivered_at)}</p>{#if event.last_error_message}<p class="mt-1 text-rose-700">{event.last_error_code}: {event.last_error_message}</p>{/if}<div class="mt-2">{#each event.consumer_receipts || [] as receipt}<p class="text-slate-500">Receipt · {receipt.consumer_name} · {date(receipt.created_at)}</p>{:else}<p class="text-slate-400">Consumer receipt はまだありません。</p>{/each}</div></div>{/each}</div>
                  </div>
                {:else}<p class="mt-3 text-xs text-slate-400">イベント履歴を取得できませんでした。Audit 権限を確認してください。</p>{/if}
              {/if}
            </section>
          </div>
        {:else}
          <div class="empty-list h-full"><div class="empty-orbit small">⇄</div><p class="mt-3 text-sm font-bold">Reconciliation を選択</p><p class="mt-1 max-w-xs text-xs leading-5 text-muted">Request と保存済み証拠から収束までの経過を表示します。</p></div>
        {/if}
      </div>
    </div>
  </section>
</div>
