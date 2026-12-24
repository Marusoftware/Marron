export const RECONCILIATION_STATUSES = [
  'pending', 'processing', 'plan_ready', 'awaiting_approval', 'ready_to_execute',
  'executing', 'verification_pending', 'converged', 'conflict', 'unsupported',
  'cancelled', 'failed', 'indeterminate', 'superseded'
];

const STATUS_LABELS = {
  pending: '受付済み',
  processing: '処理中',
  plan_ready: 'Plan準備完了',
  awaiting_approval: '承認待ち',
  ready_to_execute: '実行待ち',
  executing: '実行中',
  verification_pending: '読み戻し待ち',
  converged: '収束',
  conflict: '不一致・競合',
  unsupported: '未対応',
  cancelled: 'キャンセル',
  failed: '失敗',
  indeterminate: '外部結果不明',
  superseded: '古い証拠により失効'
};

export function reconciliationStatusLabel(status) {
  return STATUS_LABELS[status] || status || '不明';
}

export function reconciliationStatusTone(status) {
  if (status === 'converged') return 'success';
  if (status === 'indeterminate') return 'critical';
  if (['conflict', 'failed', 'unsupported', 'superseded'].includes(status)) return 'danger';
  if (['awaiting_approval', 'ready_to_execute', 'verification_pending', 'executing'].includes(status)) return 'warning';
  if (['cancelled'].includes(status)) return 'muted';
  return 'info';
}

export function reconciliationStatusExplanation(status, metadata = {}) {
  if (status === 'ready_to_execute') return 'PlanとApprovalは準備済みです。Applyはまだ開始されていません。';
  if (status === 'verification_pending') return 'ApplyとVerifyの成功が記録されています。新しいObservationによる読み戻しを待っています。';
  if (status === 'indeterminate') return '外部操作の結果を確定できません。Jobの証拠を確認し、人がResolutionを行う必要があります。';
  if (status === 'converged') return '新しいObservationがDesired Stateと一致しました。';
  if (status === 'conflict') {
    const reason = metadata?.verification?.reason || metadata?.reason_code || metadata?.reason;
    if (reason === 'fresh_observation_does_not_match_desired_state') return '読み戻した状態がDesired Stateと一致しません。';
    if (reason === 'desired_state_changed_during_execution') return '実行中にDesired Stateが更新され、現在の処理は継続できません。';
    if (['desired_state_changed', 'desired_state_changed_at_commit'].includes(reason)) return 'Desired Stateのバージョンまたは内容が更新され、現在のPlanは古くなっています。';
    if (['source_observation_mismatch', 'source_interface_pointer_mismatch', 'observation_changed_at_commit', 'current_observation_not_usable', 'current_snapshot_mismatch'].includes(reason)) return 'Source ObservationまたはSnapshotが古いか、現在のDiscovery証拠と一致しません。';
    if (['plan_digest_changed', 'approval_expired', 'authorization_changed', 'authorization_not_usable', 'authorization_changed_at_commit', 'authorization_fingerprint_changed_at_commit', 'authorization_missing_at_commit'].includes(reason)) return 'Plan、Approval、またはDiscovery Authorizationの証拠が古くなっています。';
    return '状態の競合または証拠の不整合があります。履歴と最新の証拠を確認してください。';
  }
  if (status === 'superseded') return 'Desired State、Observation、Authorizationなどの証拠が古くなり、処理は失効しました。';
  if (status === 'failed') return '処理に失敗しました。外部操作が開始されたかどうかを履歴で確認してください。';
  if (status === 'cancelled') return '実行開始前にキャンセルされました。';
  return 'Reconciliationの状態を確認してください。';
}

export function approvalIsStale(approval, now = Date.now()) {
  if (!approval) return true;
  if (approval.decision !== 'approved' || approval.invalidated_at || !approval.currently_valid) return true;
  return !approval.expires_at || Date.parse(approval.expires_at) <= now;
}

export function formatDateTime(value) {
  if (!value) return '—';
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? '—' : date.toLocaleString('ja-JP');
}
