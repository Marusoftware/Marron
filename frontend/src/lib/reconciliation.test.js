import test from 'node:test';
import assert from 'node:assert/strict';
import {
  RECONCILIATION_STATUSES,
  approvalIsStale,
  reconciliationStatusExplanation,
  reconciliationStatusLabel,
  reconciliationStatusTone
} from './reconciliation.js';

test('covers every persisted Reconciliation state', () => {
  assert.deepEqual(RECONCILIATION_STATUSES, [
    'pending', 'processing', 'plan_ready', 'awaiting_approval', 'ready_to_execute',
    'executing', 'verification_pending', 'converged', 'conflict', 'unsupported',
    'cancelled', 'failed', 'indeterminate', 'superseded'
  ]);
  for (const status of RECONCILIATION_STATUSES) {
    assert.ok(reconciliationStatusLabel(status));
  }
});

test('keeps indeterminate, verification pending, and failed distinct', () => {
  assert.equal(reconciliationStatusTone('indeterminate'), 'critical');
  assert.equal(reconciliationStatusTone('verification_pending'), 'warning');
  assert.equal(reconciliationStatusTone('failed'), 'danger');
  assert.match(reconciliationStatusExplanation('indeterminate'), /結果を確定できません/);
  assert.match(reconciliationStatusExplanation('verification_pending'), /読み戻し/);
  assert.match(reconciliationStatusExplanation('ready_to_execute'), /まだ開始されていません/);
});

test('explains a fresh Observation mismatch separately from stale evidence', () => {
  assert.match(reconciliationStatusExplanation('conflict', {
    verification: { reason: 'fresh_observation_does_not_match_desired_state' }
  }), /一致しません/);
  assert.match(reconciliationStatusExplanation('conflict', {
    reason_code: 'desired_state_changed_at_commit'
  }), /Desired Stateのバージョン/);
  assert.match(reconciliationStatusExplanation('conflict', {
    reason_code: 'observation_changed_at_commit'
  }), /ObservationまたはSnapshot/);
  assert.match(reconciliationStatusExplanation('conflict', {
    reason_code: 'authorization_changed_at_commit'
  }), /Authorization/);
  assert.match(reconciliationStatusExplanation('superseded'), /古くなり/);
});

test('rejects expired, invalidated, rejected, and missing approvals', () => {
  const valid = { decision: 'approved', currently_valid: true, expires_at: '2027-01-01T00:00:00Z' };
  assert.equal(approvalIsStale(valid, Date.parse('2026-12-24T00:00:00Z')), false);
  assert.equal(approvalIsStale(valid, Date.parse('2027-01-02T00:00:00Z')), true);
  assert.equal(approvalIsStale({ ...valid, invalidated_at: '2026-12-24T00:00:00Z' }), true);
  assert.equal(approvalIsStale({ ...valid, decision: 'rejected' }), true);
  assert.equal(approvalIsStale(null), true);
});
