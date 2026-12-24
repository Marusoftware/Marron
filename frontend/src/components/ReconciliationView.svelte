<script>
  import { createEventDispatcher, onMount } from 'svelte';
  import StatusBadge from './StatusBadge.svelte';
  import { api } from '../lib/api.js';
  import {
    RECONCILIATION_STATUSES,
    approvalIsStale,
    formatDateTime,
    reconciliationStatusExplanation,
    reconciliationStatusLabel,
    reconciliationStatusTone
  } from '../lib/reconciliation.js';

  export let resources = [];
  export let initialResourceId = '';

  const dispatch = createEventDispatcher();
  let resourceFilter = initialResourceId || '';
  let statusFilter = '';
  let items = [];
  let total = 0;
  let limit = 25;
  let offset = 0;
  let hasMore = false;
  let selectedId = '';
  let detail = null;
  let driftItems = [];
  let workPlans = [];
  let selectedWorkPlanId = '';
  let approvalComment = '';
  let resolutionKind = 'confirm_succeeded';
  let resolutionRationale = '';
  let resolutionEvidence = '{\n  "source": "operator_review"\n}';
  let resolutionResult = '{}';
  let resolutionCode = 'operator_confirmed_failure';
  let resolutionMessage = '';
  let busy = '';
  let loading = false;
  let error = '';
  let notice = '';

  $: reconciliation = detail?.reconciliation;
  $: plan = detail?.plan?.details;
  $: workPlan = detail?.work_plan?.details;
  $: task = detail?.work_plan?.task;
  $: job = detail?.job?.details;
  $: latestApproval = plan?.approvals?.filter((approval) =>
    approval.preview_id === plan.preview_id &&
    approval.preview_revision === plan.preview_revision &&
    approval.plan_digest === plan.plan_digest
  ).at(-1) || null;
  $: approvalStale = Boolean(latestApproval) && approvalIsStale(latestApproval);
  $: previewStale = !plan?.preview_id || !plan?.expires_at || Date.parse(plan.expires_at) <= Date.now();
  $: stateExplanation = reconciliationStatusExplanation(reconciliation?.status, reconciliation?.transition_metadata || {});
  $: selectedWorkPlan = workPlans.find((item) => item.id === selectedWorkPlanId) || null;
  $: canCreateTask = reconciliation?.status === 'plan_ready' && plan?.status === 'approved' && latestApproval && !approvalStale;

  onMount(() => {
    reload();
    loadWorkPlans();
  });

  async function reload() {
    loading = true;
    error = '';
    try {
      const params = new URLSearchParams({ limit: String(limit), offset: String(offset) });
      if (resourceFilter) params.set('resource_id', resourceFilter);
      if (statusFilter) params.set('status', statusFilter);
      const response = await api(`/reconciliations?${params.toString()}`);
      items = response.items || [];
      total = response.total || 0;
      hasMore = Boolean(response.has_more);
      if (resourceFilter) {
        const drift = await api(`/resources/${resourceFilter}/drift`);
        driftItems = drift.items || [];
      } else {
        driftItems = [];
      }
      if (selectedId && items.some((item) => item.id === selectedId)) await loadDetail(selectedId);
      else if (!items.some((item) => item.id === selectedId)) {
        selectedId = '';
        detail = null;
      }
    } catch (cause) {
      error = cause.message || 'Reconciliationを読み込めませんでした。';
    } finally {
      loading = false;
    }
  }

  async function loadWorkPlans() {
    try {
      const response = await api('/work-plans?limit=100&offset=0');
      workPlans = (response.items || []).filter((item) => item.status === 'planned');
    } catch (cause) {
      if (cause.status !== 403) error = cause.message || 'WorkPlan一覧を読み込めませんでした。';
    }
  }

  async function loadDetail(id) {
    selectedId = id;
    detail = await api(`/reconciliations/${id}`);
  }

  async function runAction(name, action, successMessage) {
    if (busy) return;
    busy = name;
    error = '';
    notice = '';
    try {
      await action();
      await reload();
      if (selectedId) await loadDetail(selectedId);
      if (successMessage) notice = successMessage;
    } catch (cause) {
      error = cause.message || '操作に失敗しました。最新状態を読み込み直してください。';
    } finally {
      busy = '';
    }
  }

  async function requestPlan(drift) {
    await runAction('drift-plan', async () => {
      await api(`/drift/${drift.id}/decision`, {
        method: 'POST',
        body: JSON.stringify({ action: 'plan', note: 'Reconciliation UIからPlanを要求' })
      });
      offset = 0;
    }, 'DriftからPlan要求を登録しました。Reconciliation Workerの処理後に一覧を更新してください。');
  }

  async function createPlan() {
    if (!reconciliation) return;
    await runAction('create-plan', async () => {
      await api(`/reconciliations/${reconciliation.id}/plan`, { method: 'POST', body: '{}' });
    }, 'Planを作成しました。');
  }

  async function createPreview() {
    if (!plan?.id) return;
    await runAction('preview', async () => {
      await api(`/operations/plans/${plan.id}/preview`, { method: 'POST' });
    }, 'Previewを更新しました。');
  }

  async function submitApproval() {
    if (!plan?.id || !plan.plan_digest) return;
    await runAction('approval', async () => {
      await api(`/operations/plans/${plan.id}/approvals`, {
        method: 'POST',
        body: JSON.stringify({ plan_digest: plan.plan_digest, decision: 'approved', comment: approvalComment || null })
      });
      approvalComment = '';
    }, 'Approvalを登録しました。');
  }

  async function createTask() {
    if (!reconciliation || !selectedWorkPlan) return;
    await runAction('create-task', async () => {
      await api(`/reconciliations/${reconciliation.id}/work-plan-task`, {
        method: 'POST',
        body: JSON.stringify({
          work_plan_id: selectedWorkPlan.id,
          expected_work_plan_version: selectedWorkPlan.version,
          client_request_id: crypto.randomUUID()
        })
      });
    }, 'Reconciliation Taskを作成しました。');
  }

  async function startWorkPlan() {
    if (!workPlan) return;
    if (!window.confirm(`WorkPlan「${workPlan.title}」を開始しますか？`)) return;
    await runAction('start-workplan', async () => {
      await api(`/work-plans/${workPlan.id}/start`, {
        method: 'POST',
        body: JSON.stringify({ expected_version: workPlan.version, reason: 'Reconciliation Task execution' })
      });
      await loadWorkPlans();
    }, 'WorkPlanを開始しました。Taskを明示的にEnqueueできます。');
  }

  async function enqueueJob() {
    if (!task) return;
    if (!window.confirm('承認済みReconciliation TaskをJob Queueへ登録しますか？')) return;
    await runAction('enqueue-job', async () => {
      await api(`/work-plan-tasks/${task.id}/jobs`, {
        method: 'POST',
        body: JSON.stringify({ expected_version: task.version, reason: 'Operator requested Reconciliation execution' })
      });
    }, 'TaskをJob Queueへ登録しました。実行結果と読み戻し状態を確認してください。');
  }

  async function cancelWorkPlan() {
    if (!workPlan || !task || task.status !== 'pending') return;
    if (detail?.work_plan?.task_count !== 1) {
      error = 'このWorkPlanには複数Taskがあるため、この画面から全体キャンセルできません。';
      return;
    }
    if (!window.confirm('実行前のReconciliation Taskをキャンセルします。WorkPlan全体もキャンセルされます。続行しますか？')) return;
    await runAction('cancel-workplan', async () => {
      await api(`/work-plans/${workPlan.id}/cancel`, {
        method: 'POST',
        body: JSON.stringify({ expected_version: workPlan.version, reason: 'Reconciliation cancelled before Job enqueue' })
      });
    }, '実行前にWorkPlanをキャンセルしました。');
  }

  async function resolveJob() {
    if (!task || !job || !resolutionRationale.trim()) return;
    let evidence;
    let result;
    try {
      evidence = JSON.parse(resolutionEvidence);
      result = JSON.parse(resolutionResult);
    } catch {
      error = 'EvidenceとResultは正しいJSONで入力してください。';
      return;
    }
    const decision = resolutionKind === 'confirm_succeeded'
      ? { decision: 'confirm_succeeded', result }
      : resolutionKind === 'confirm_not_applied'
        ? { decision: 'confirm_not_applied' }
        : { decision: 'confirm_failed', code: resolutionCode, message: resolutionMessage || resolutionRationale };
    if (!window.confirm('記録したEvidenceに基づいてIndeterminate JobをResolutionしますか？')) return;
    await runAction('resolve-job', async () => {
      await api(`/work-plan-tasks/${task.id}/jobs/${job.id}/resolve`, {
        method: 'POST',
        body: JSON.stringify({ rationale: resolutionRationale, evidence, decision })
      });
    }, 'Job Resolutionを登録しました。');
  }

  function openResource() {
    if (!detail?.resource?.id) return;
    dispatch('resource', { resource: detail.resource });
  }

  function changeFilter() {
    offset = 0;
    selectedId = '';
    detail = null;
    reload();
  }
</script>

<div class="reconciliation-page mt-5 space-y-4">
  {#if error}<div class="page-alert error-banner" role="alert">{error}</div>{/if}
  {#if notice}<div class="page-alert notice-banner" role="status">{notice}</div>{/if}

  <section class="panel p-4">
    <div class="flex flex-wrap items-end gap-3">
      <div class="min-w-[220px] flex-1">
        <label class="field-label" for="reconciliation-resource">Resource</label>
        <select id="reconciliation-resource" class="input" bind:value={resourceFilter} on:change={changeFilter}>
          <option value="">すべてのResource</option>
          {#each resources as resource}<option value={resource.id}>{resource.name} · {resource.kind}</option>{/each}
        </select>
      </div>
      <div class="min-w-[180px] flex-1">
        <label class="field-label" for="reconciliation-status">状態</label>
        <select id="reconciliation-status" class="input" bind:value={statusFilter} on:change={changeFilter}>
          <option value="">すべての状態</option>
          {#each RECONCILIATION_STATUSES as status}<option value={status}>{reconciliationStatusLabel(status)}</option>{/each}
        </select>
      </div>
      <button class="btn-secondary" on:click={reload} disabled={loading || busy !== ''}>↻ 最新状態を取得</button>
    </div>
    <p class="mt-3 text-[11px] text-slate-400">一覧はResourceごとのPolicyを適用して表示します。取得時刻 {formatDateTime(new Date().toISOString())}</p>
  </section>

  <div class="reconciliation-layout">
    <section class="panel min-w-0 overflow-hidden">
      <div class="flex items-center justify-between border-b border-line px-4 py-3">
        <div><p class="panel-title">Reconciliation一覧</p><p class="mt-1 text-[11px] text-slate-400">{total}件</p></div>
        <span class="text-[10px] text-slate-400">{offset + 1}–{Math.min(offset + items.length, total)} / {total}</span>
      </div>
      {#if loading && !items.length}
        <div class="empty-list"><p class="text-sm font-semibold">読み込み中…</p></div>
      {:else if items.length}
        <div class="divide-y divide-line">
          {#each items as item}
            <button class:reconciliation-row-active={selectedId === item.id} class="reconciliation-row" on:click={() => loadDetail(item.id)}>
              <div class="min-w-0 flex-1">
                <div class="flex flex-wrap items-center gap-2"><span class="truncate text-sm font-bold">{item.resource?.name || item.resource_id}</span><span class="text-[10px] text-slate-400">v{item.desired_state_version}</span></div>
                <p class="mt-1 truncate text-[11px] text-slate-500">{item.source_drift?.path || 'Drift'} · {item.plan?.status || 'Plan未作成'}</p>
                <p class="mt-1 text-[10px] text-slate-400">{formatDateTime(item.updated_at)} · WP {item.work_plan?.status || '—'} · Job {item.job?.status || '—'} · Verify {item.verification?.status || '—'}</p>
              </div>
              <span class={`reconciliation-pill ${reconciliationStatusTone(item.status)}`}>{reconciliationStatusLabel(item.status)}</span>
            </button>
          {/each}
        </div>
        <div class="flex items-center justify-between border-t border-line px-4 py-3">
          <button class="btn-secondary" on:click={() => { offset = Math.max(0, offset - limit); reload(); }} disabled={offset === 0 || loading}>前へ</button>
          <span class="text-[11px] text-slate-400">{Math.floor(offset / limit) + 1} ページ</span>
          <button class="btn-secondary" on:click={() => { offset += limit; reload(); }} disabled={!hasMore || loading}>次へ</button>
        </div>
      {:else}
        <div class="empty-list"><div class="empty-orbit small">↻</div><p class="mt-3 text-sm font-bold">Reconciliationはありません</p><p class="mt-1 max-w-xs text-xs leading-5 text-muted">対象Resourceに未処理のDriftがある場合、下の一覧から明示的にPlanを要求できます。</p></div>
      {/if}
    </section>

    <section class="panel min-w-0 overflow-hidden">
      {#if detail && reconciliation}
        <div class="border-b border-line px-4 py-4">
          <div class="flex flex-wrap items-start justify-between gap-3">
            <div class="min-w-0"><p class="eyebrow">Reconciliation Detail</p><h2 class="mt-1 break-all text-base font-bold">{detail.resource?.name || reconciliation.resource_id}</h2><p class="mt-1 break-all text-[10px] text-slate-400">{reconciliation.id} · Revision {reconciliation.revision}</p></div>
            <button class="btn-secondary" on:click={openResource}>Resourceを開く</button>
          </div>
          <div class="mt-3 flex flex-wrap items-center gap-2">
            <span class={`reconciliation-pill ${reconciliationStatusTone(reconciliation.status)}`}>{reconciliationStatusLabel(reconciliation.status)}</span>
            <span class="text-[10px] text-slate-400">Desired State v{reconciliation.desired_state_version}</span>
            <span class="text-[10px] text-slate-400">更新 {formatDateTime(reconciliation.updated_at)}</span>
          </div>
          <p class="mt-3 rounded-xl bg-slate-50 p-3 text-xs leading-5 text-slate-600">{stateExplanation}</p>
        </div>

        <div class="space-y-5 p-4">
          <section>
            <div class="mb-2 flex items-center justify-between"><h3 class="section-heading">1. Source Drift / Observation</h3><span class="text-[10px] text-slate-400">Request {detail.source?.request?.status || '—'}</span></div>
            <div class="detail-grid">
              <div class="mini-metric"><span>Captured Drift</span><b>{detail.source?.drift?.path || '—'}</b><small>Current row · {detail.source?.drift?.current_path || '—'} · {detail.source?.drift?.status || '—'}</small></div>
              <div class="mini-metric"><span>Source Observation</span><b>{detail.source?.observation?.success ? 'Success' : 'Failed'}</b><small>{formatDateTime(detail.source?.observation?.observed_at)}</small></div>
              <div class="mini-metric"><span>Source Snapshot</span><b>{detail.source?.snapshot?.id ? 'Captured' : 'Missing'}</b><small>{formatDateTime(detail.source?.snapshot?.created_at)}</small></div>
            </div>
            <details class="mt-2"><summary>Source evidenceを表示</summary><pre class="json-evidence">{JSON.stringify(detail.source, null, 2)}</pre></details>
          </section>

          <section>
            <h3 class="section-heading">2. Desired State</h3>
            <div class="mt-2 grid gap-2 sm:grid-cols-2">
              <div class="mini-metric"><span>Version / Digest</span><b>v{reconciliation.desired_state_version}</b><small class="break-all">{reconciliation.desired_state_digest}</small></div>
              <div class="mini-metric"><span>Path</span><b>{reconciliation.source_path}</b><small>Desired {JSON.stringify(reconciliation.desired_value)} · Observed {JSON.stringify(reconciliation.observed_value)}</small></div>
            </div>
            <details class="mt-2"><summary>Desired State snapshotを表示</summary><pre class="json-evidence">{JSON.stringify(detail.desired_state?.state, null, 2)}</pre></details>
          </section>

          <section>
            <div class="flex items-center justify-between gap-2"><h3 class="section-heading">3. Plan / Preview / Approval</h3>{#if plan?.status}<StatusBadge status={plan.status} />{/if}</div>
            {#if !plan}
              {#if detail.plan?.access_allowed === false}<p class="mt-2 text-xs text-amber-700">このPlanの詳細を表示するPolicy権限がありません。</p>
              {:else if reconciliation.status === 'pending'}<button class="btn-primary mt-2" on:click={createPlan} disabled={busy !== ''}>このReconciliationからPlanを生成</button>
              {:else}<p class="mt-2 text-xs text-slate-400">Plan情報はまだありません。</p>{/if}
            {:else}
              <div class="detail-grid mt-2">
                <div class="mini-metric"><span>Plan Requester</span><b class="break-all">{plan.requested_by_principal_id || '—'}</b><small>Approvalは別Principalが必要</small></div>
                <div class="mini-metric"><span>Plan Digest</span><b class="break-all">{plan.plan_digest || reconciliation.plan_digest || '—'}</b></div>
                <div class="mini-metric"><span>Preview</span><b>Revision {plan.preview_revision || '—'}</b><small>期限 {formatDateTime(plan.expires_at)}</small></div>
              </div>
              <div class="mt-2 flex flex-wrap gap-2">
                <button class="btn-secondary" on:click={createPreview} disabled={busy !== '' || ['applying', 'running', 'succeeded'].includes(plan.status)}>Previewを更新</button>
                <button class="btn-secondary" on:click={() => dispatch('plan', { planId: plan.id })}>Operations画面で開く</button>
              </div>
              <details class="mt-2"><summary>Previewの内容を表示</summary><pre class="json-evidence">{JSON.stringify(plan.adapter_preview, null, 2)}</pre></details>
              {#if plan.approvals?.length}
                <div class="mt-3 space-y-2">
                  {#each plan.approvals as approval}
                    <div class="approval-record">
                      <div class="flex flex-wrap items-center justify-between gap-2"><b class="text-xs">{approval.decision === 'approved' ? '承認' : '却下'} · {approval.approver_principal_id}</b><span class:approval-stale={approvalIsStale(approval)} class="text-[10px]">{approvalIsStale(approval) ? '期限切れ・無効' : '有効'}</span></div>
                      <p class="mt-1 text-[10px] text-slate-500">Digest {approval.plan_digest} · Preview rev {approval.preview_revision}</p>
                      <p class="mt-1 text-[10px] text-slate-500">期限 {formatDateTime(approval.expires_at)} · {approval.comment || 'コメントなし'}</p>
                      {#if approval.invalidation_reason}<p class="mt-1 text-[10px] text-rose-700">無効理由 {approval.invalidation_reason}</p>{/if}
                    </div>
                  {/each}
                </div>
              {:else}<p class="mt-2 text-xs text-slate-400">Approval履歴はありません。</p>{/if}
              {#if plan.status === 'approval_required' || reconciliation.status === 'awaiting_approval'}
                <div class="mt-3 rounded-xl border border-amber-200 bg-amber-50 p-3">
                  <p class="text-xs font-bold text-amber-900">人によるApprovalが必要です</p>
                  <p class="mt-1 text-[11px] text-amber-800">RequesterとApproverは別Principalである必要があります。Digest・Preview・期限・PolicyはAPIで再検証されます。</p>
                  <textarea class="input mt-2 min-h-16" bind:value={approvalComment} placeholder="承認コメント（任意）"></textarea>
                  <button class="btn-primary mt-2" on:click={submitApproval} disabled={busy !== '' || !plan.plan_digest || previewStale || approvalStale}>承認</button>
                  {#if previewStale || approvalStale}<p class="mt-2 text-[10px] text-amber-800">PreviewまたはApprovalが古くなっています。Previewを更新して確認してください。</p>{/if}
                </div>
              {/if}
              <details class="mt-2"><summary>Plan / Preview / Approvalの全情報</summary><pre class="json-evidence">{JSON.stringify(plan, null, 2)}</pre></details>
            {/if}
          </section>

          <section>
            <h3 class="section-heading">4. WorkPlan / Task</h3>
            {#if workPlan}
              <div class="mt-2 rounded-xl border border-line p-3">
                <div class="flex flex-wrap items-center justify-between gap-2"><b class="text-sm">{workPlan.title}</b><StatusBadge status={workPlan.status} /></div>
                <p class="mt-1 text-[10px] text-slate-400">{workPlan.id} · Version {workPlan.version} · Task count {detail.work_plan?.task_count ?? '—'}</p>
                {#if task}
                  <div class="mt-3 rounded-lg bg-slate-50 p-3">
                    <div class="flex flex-wrap items-center justify-between gap-2"><b class="text-xs">{task.title}</b><StatusBadge status={task.status} /></div>
                    <p class="mt-1 break-all text-[10px] text-slate-500">{task.id} · {task.task_kind} · version {task.version}</p>
                    <pre class="json-evidence">{JSON.stringify(task.task_payload, null, 2)}</pre>
                    <div class="mt-2 flex flex-wrap gap-2">
                      {#if workPlan.status === 'planned' && ['pending'].includes(task.status)}<button class="btn-secondary" on:click={startWorkPlan} disabled={busy !== ''}>WorkPlanを開始</button>{/if}
                      {#if workPlan.status === 'in_progress' && task.status === 'pending'}<button class="btn-primary" on:click={enqueueJob} disabled={busy !== ''}>TaskをJob Queueへ登録</button>{/if}
                      {#if workPlan.status === 'planned' && task.status === 'pending' && detail.work_plan?.task_count === 1}<button class="btn-danger" on:click={cancelWorkPlan} disabled={busy !== ''}>実行前にキャンセル</button>{/if}
                    </div>
                  </div>
                {:else}<p class="mt-2 text-xs text-slate-500">Reconciliation Taskはまだ作成されていません。</p>{/if}
              </div>
            {:else if detail.work_plan?.access_allowed === false}
              <p class="mt-2 text-xs text-amber-700">WorkPlanの詳細を表示するPolicy権限がありません。</p>
            {:else if canCreateTask}
              {#if workPlans.length}
                <label class="field-label mt-2" for="reconciliation-workplan">対象WorkPlan（計画済み）</label>
                <select id="reconciliation-workplan" class="input" bind:value={selectedWorkPlanId}><option value="">WorkPlanを選択</option>{#each workPlans as item}<option value={item.id}>{item.title} · {item.status} · v{item.version}</option>{/each}</select>
                <button class="btn-primary mt-2" on:click={createTask} disabled={busy !== '' || !selectedWorkPlan}>Reconciliation Taskを作成</button>
                <p class="mt-2 text-[10px] text-slate-400">対象Resource・責任者・WorkPlan VersionはAPI側で再検証されます。</p>
              {:else}<p class="mt-2 text-xs text-slate-500">利用できる計画済みWorkPlanがありません。Work & Maintenance画面で対象Resourceと責任者を設定し、WorkPlanを計画してください。</p>{/if}
            {:else}
              <p class="mt-2 text-xs text-slate-400">Approval後にWorkPlan Taskを作成できます。ApprovalだけではJobは登録されません。</p>
            {/if}
          </section>

          <section>
            <h3 class="section-heading">5. Job / Attempt / Operations Run</h3>
            {#if job}
              <div class="mt-2 rounded-xl border border-line p-3">
                <div class="flex flex-wrap items-center justify-between gap-2"><b class="text-xs">Job {job.id}</b><StatusBadge status={job.status} /></div>
                <p class="mt-1 text-[10px] text-slate-500">{job.kind} · Attempt {job.attempts}/{job.max_attempts} · Retry safety {job.retry_safety || '—'}</p>
                <p class="mt-1 break-words text-[10px] text-slate-500">{job.last_error_message || job.last_error_code || ''}</p>
                {#if detail.job?.attempts?.length}
                  <div class="mt-2 space-y-2">{#each detail.job.attempts as attempt}<div class="approval-record"><div class="flex items-center justify-between"><b class="text-[11px]">Attempt {attempt.attempt_number}</b><StatusBadge status={attempt.status} /></div><p class="mt-1 text-[10px] text-slate-500">Generation {attempt.generation} · External start {formatDateTime(attempt.external_started_at)}</p><p class="mt-1 break-words text-[10px] text-slate-500">{attempt.error_message || attempt.error_code || ''}</p></div>{/each}</div>
                {/if}
                {#if detail.job?.resolutions?.length}
                  <div class="mt-3 space-y-2"><p class="text-xs font-bold">Human Job Resolutions</p>{#each detail.job.resolutions as resolution}<div class="approval-record"><b class="text-xs">{resolution.decision}</b><p class="mt-1 text-[10px] text-slate-500">{resolution.actor_principal_id || 'System'} · {formatDateTime(resolution.created_at)}</p><p class="mt-1 text-[11px] text-slate-600">{resolution.rationale}</p><details class="mt-1"><summary>Resolution Evidence</summary><pre class="json-evidence">{JSON.stringify(resolution.evidence, null, 2)}</pre></details></div>{/each}</div>
                {/if}
                {#if detail.job?.task_executions?.length}
                  <details class="mt-3"><summary>Task / Job execution links ({detail.job.task_executions.length})</summary><pre class="json-evidence">{JSON.stringify(detail.job.task_executions, null, 2)}</pre></details>
                {/if}
              </div>
              {#if job.status === 'indeterminate' && task && detail.job?.access_allowed}
                <div class="mt-3 rounded-xl border border-rose-200 bg-rose-50 p-3">
                  <p class="text-xs font-bold text-rose-900">外部操作の結果が不明です</p>
                  <p class="mt-1 text-[11px] text-rose-800">Applyを再実行せず、実際の状態を確認した証拠を記録してResolutionしてください。重複実行を許可する操作はこの画面にありません。</p>
                  <label class="field-label mt-3" for="resolution-kind">Resolution</label>
                  <select id="resolution-kind" class="input" bind:value={resolutionKind}><option value="confirm_succeeded">外部操作の成功を確認</option><option value="confirm_not_applied">外部操作が未実行と確認</option><option value="confirm_failed">最終失敗を確認</option></select>
                  <label class="field-label mt-2" for="resolution-rationale">判断理由</label>
                  <textarea id="resolution-rationale" class="input min-h-16" bind:value={resolutionRationale}></textarea>
                  <label class="field-label mt-2" for="resolution-evidence">Evidence JSON</label>
                  <textarea id="resolution-evidence" class="input min-h-20 font-mono text-xs" bind:value={resolutionEvidence}></textarea>
                  {#if resolutionKind === 'confirm_succeeded'}<label class="field-label mt-2" for="resolution-result">Result JSON</label><textarea id="resolution-result" class="input min-h-16 font-mono text-xs" bind:value={resolutionResult}></textarea>{/if}
                  {#if resolutionKind === 'confirm_failed'}<label class="field-label mt-2" for="resolution-code">Failure Code</label><input id="resolution-code" class="input" bind:value={resolutionCode} /><label class="field-label mt-2" for="resolution-message">Failure Message</label><input id="resolution-message" class="input" bind:value={resolutionMessage} />{/if}
                  <button class="btn-danger mt-3" on:click={resolveJob} disabled={busy !== '' || !resolutionRationale.trim()}>JobをResolution</button>
                </div>
              {/if}
              {#if plan?.runs?.length}
                <div class="mt-3 space-y-2">{#each plan.runs as run}<div class="approval-record"><div class="flex items-center justify-between"><b class="text-xs">Operations {run.phase}</b><StatusBadge status={run.status} /></div><p class="mt-1 text-[10px] text-slate-500">{run.id} · {formatDateTime(run.started_at)}</p><p class="mt-1 text-[10px] text-slate-500">{run.summary || run.error || ''}</p></div>{/each}</div>
              {/if}
            {:else if detail.job?.access_allowed === false}<p class="mt-2 text-xs text-amber-700">Job情報を表示するPolicy権限がありません。</p>
            {:else}<p class="mt-2 text-xs text-slate-400">Jobはまだ登録されていません。</p>{/if}
          </section>

          <section>
            <h3 class="section-heading">6. Post-Apply Observation / Convergence</h3>
            <div class="mt-2 rounded-xl bg-slate-50 p-3">
              <div class="flex flex-wrap items-center justify-between gap-2"><b class="text-xs">{detail.verification?.status || 'not_started'}</b><span class="text-[10px] text-slate-400">{detail.verification?.lease?.attempt_count ?? 0} read-back attempts</span></div>
              {#if detail.verification?.lease}<p class="mt-1 text-[10px] text-slate-500">開始 {formatDateTime(detail.verification.lease.verification_started_at)} · 次回 {formatDateTime(detail.verification.lease.next_attempt_at)}</p>{/if}
              {#if detail.verification?.lease?.last_error}<p class="mt-2 break-words text-[10px] text-amber-800">{JSON.stringify(detail.verification.lease.last_error)}</p>{/if}
              {#if detail.verification?.post_apply_observation}<p class="mt-2 text-[11px] text-slate-600">Observation {detail.verification.post_apply_observation.id} · {detail.verification.post_apply_observation.success ? 'Success' : 'Failed'} · {formatDateTime(detail.verification.post_apply_observation.observed_at)}</p>{:else}<p class="mt-2 text-[11px] text-slate-500">Post-Apply Observationはまだ記録されていません。</p>{/if}
              {#if detail.verification?.post_apply_snapshot}<p class="mt-1 break-all text-[10px] text-slate-500">Snapshot {detail.verification.post_apply_snapshot.id}</p>{/if}
            </div>
            <details class="mt-2"><summary>Verification evidenceを表示</summary><pre class="json-evidence">{JSON.stringify(detail.verification, null, 2)}</pre></details>
          </section>

          <section>
            <h3 class="section-heading">7. State Transition / Audit / Outbox</h3>
            <div class="mt-2 space-y-2">
              {#each detail.history?.transitions || [] as transition}
                <div class="timeline-row"><div class="timeline-dot"></div><div class="min-w-0 flex-1"><div class="flex flex-wrap items-center gap-2"><b class="text-xs">{transition.from_state || 'created'} → {transition.to_state}</b><span class="text-[10px] text-slate-400">r{transition.revision}</span></div><p class="mt-1 text-[10px] text-slate-500">{formatDateTime(transition.created_at)} · Actor {transition.actor_principal_id}</p><p class="mt-1 break-words text-[10px] text-slate-500">{JSON.stringify(transition.metadata)}</p></div></div>
              {/each}
            </div>
            {#if detail.history?.audit_access_allowed}
              <details class="mt-3"><summary>Audit Events ({detail.history.audit?.length || 0})</summary><pre class="json-evidence">{JSON.stringify(detail.history.audit, null, 2)}</pre></details>
              <div class="mt-3 space-y-2">
                <p class="text-xs font-bold">Outbox delivery</p>
                {#each detail.history.outbox || [] as event}
                  <div class="approval-record"><div class="flex flex-wrap items-center justify-between gap-2"><b class="text-xs">{event.event_type}</b><span class="text-[10px]">{event.delivery_status}</span></div><p class="mt-1 break-all text-[10px] text-slate-500">{event.event_key}</p><p class="mt-1 text-[10px] text-slate-500">Attempts {event.attempts} · Generation {event.generation} · Available {formatDateTime(event.available_at)} · Delivered {formatDateTime(event.delivered_at)}</p><p class="mt-1 text-[10px] text-slate-500">Receipts {event.consumer_receipts?.length || 0}</p>{#if event.last_error_message}<p class="mt-1 text-[10px] text-rose-700">{event.last_error_code}: {event.last_error_message}</p>{/if}</div>
                {:else}<p class="text-[11px] text-slate-400">Outboxイベントはありません。</p>{/each}
              </div>
            {:else}<p class="mt-2 text-xs text-slate-500">Audit / Outboxの詳細を表示する権限がありません。State Transition履歴は表示しています。</p>{/if}
          </section>
        </div>
      {:else}
        <div class="empty-list"><div class="empty-orbit small">↗</div><p class="mt-3 text-sm font-bold">Reconciliationを選択</p><p class="mt-1 max-w-xs text-xs leading-5 text-muted">一覧から1件を選ぶと、DriftからConvergenceまでの証拠と操作履歴を表示します。</p></div>
      {/if}
    </section>
  </div>

  {#if resourceFilter && driftItems.length}
    <section class="panel overflow-hidden">
      <div class="border-b border-line px-4 py-3"><p class="panel-title">未処理のDrift Candidate</p><p class="mt-1 text-[11px] text-slate-400">Driftの内容を確認した上で、明示的にPlanを要求できます。</p></div>
      <div class="divide-y divide-line">
        {#each driftItems.filter((drift) => ['pending', 'plan_requested'].includes(drift.status) && !items.some((item) => item.source_drift?.id === drift.id)) as drift}
          <div class="discovery-row"><div class="min-w-0 flex-1"><b class="text-xs">{drift.path}</b><p class="mt-1 text-[10px] text-slate-500">Desired {JSON.stringify(drift.desired_value)} · Observed {JSON.stringify(drift.observed_value)}</p><p class="mt-1 text-[10px] text-slate-400">{drift.status} · {formatDateTime(drift.last_seen_at)}</p></div><button class="btn-primary" on:click={() => requestPlan(drift)} disabled={busy !== '' || drift.status === 'plan_requested'}>{drift.status === 'plan_requested' ? 'Plan要求済み' : 'Planを要求'}</button></div>
        {/each}
      </div>
    </section>
  {/if}
</div>
