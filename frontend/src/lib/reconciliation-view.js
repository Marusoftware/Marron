export const reconciliationStateLabels = Object.freeze({
  pending: '受付待ち',
  processing: '処理中',
  plan_ready: 'Plan準備完了',
  awaiting_approval: '承認待ち',
  ready_to_execute: '実行準備完了',
  executing: '実行中',
  verification_pending: '読み戻し確認待ち',
  converged: '収束',
  conflict: '競合',
  unsupported: '未対応',
  failed: '失敗',
  indeterminate: '結果未確定',
  superseded: '証拠が更新済み',
  cancelled: 'キャンセル済み'
});

export const reconciliationStateDescriptions = Object.freeze({
  pending: 'Request は受け付けられています。Core Worker の処理を待っています。',
  processing: '保存済みの Observation と Desired State を検証しています。',
  plan_ready: '型付き MTU Plan が作成されています。Preview と承認を確認してください。',
  awaiting_approval: '現在の Preview と Digest に対する別 Principal の承認が必要です。',
  ready_to_execute: 'Task は作成済みです。Job の開始前で、WorkPlan 側からキャンセルできます。',
  executing: 'MTU 操作が実行中です。外部操作の結果が確定するまで Resource の所有権は保持されます。',
  verification_pending: 'MTU Apply と Operations Verify は成功しています。新しい Discovery Observation による読み戻し確認を待っています。Apply は再実行されません。',
  converged: 'Apply 後の新しい Observation と Snapshot が、現在の Desired State に一致しました。',
  conflict: '取得した証拠、Desired State、Authorization、または読み戻し結果に競合があります。理由と履歴を確認してください。',
  unsupported: '現在の実装が安全に扱えない Drift または Interface 証拠です。Plan や Job は作成されません。',
  failed: '処理が失敗しました。Request、Plan、Task、Job の結果と履歴を確認してください。',
  indeterminate: '外部操作が反映されたか判断できません。Resource の実行所有権を保持しています。証拠を確認し、人が Job の結果を解決してください。',
  superseded: 'Plan 作成前に Observation または Desired State が更新されました。新しい Discovery 結果から確認してください。',
  cancelled: '実行開始前にキャンセルされました。'
});

export const indeterminateResolutionChoices = Object.freeze([
  'confirm_succeeded',
  'confirm_not_applied',
  'confirm_failed'
]);

export function buildIndeterminateResolutionRequest(decision, rationale) {
  const note = String(rationale || '').trim();
  if (!indeterminateResolutionChoices.includes(decision) || !note) {
    throw new Error('A supported resolution decision and rationale are required.');
  }
  const request = {
    rationale: note,
    evidence: { source: 'human_operator', note },
    decision
  };
  if (decision === 'confirm_succeeded') {
    request.result = { operator_confirmed: true };
  } else if (decision === 'confirm_failed') {
    request.code = 'operator_confirmed_failure';
    request.message = note;
  }
  return request;
}

export function canCancelUnlinkedReconciliation(reconciliation) {
  return !!reconciliation
    && !reconciliation.work_plan_id
    && !reconciliation.work_plan_task_id
    && !reconciliation.job_id
    && ['pending', 'processing', 'plan_ready', 'awaiting_approval', 'ready_to_execute'].includes(reconciliation.status);
}

export function canCreateTypedReconciliationPlan(reconciliation) {
  return !!reconciliation
    && reconciliation.status === 'pending'
    && !reconciliation.plan_id;
}

export function canCreateReconciliationWorkPlanTask(reconciliation, plan, workPlan) {
  return !!reconciliation
    && reconciliation.status === 'plan_ready'
    && plan?.status === 'approved'
    && !!workPlan
    && ['draft', 'planned', 'suspended'].includes(workPlan.status)
    && workPlan.targets?.length === 1
    && workPlan.targets[0]?.resource_id === reconciliation.resource_id
    && !reconciliation.work_plan_id
    && !reconciliation.work_plan_task_id
    && !reconciliation.job_id;
}

export function isPostApplyObservation(reconciliation, verification, observation) {
  return !!reconciliation
    && !!verification
    && !!observation
    && observation.id !== reconciliation.source_observation_id
    && Date.parse(observation.observed_at) > Date.parse(verification.verification_started_at)
    && Date.parse(observation.received_at) > Date.parse(verification.verification_started_at);
}
