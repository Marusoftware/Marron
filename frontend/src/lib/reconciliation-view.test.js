import test from 'node:test';
import assert from 'node:assert/strict';

import {
  buildIndeterminateResolutionRequest,
  canCancelUnlinkedReconciliation,
  canCreateReconciliationWorkPlanTask,
  canCreateTypedReconciliationPlan,
  indeterminateResolutionChoices,
  isPostApplyObservation,
  reconciliationStateDescriptions,
  reconciliationStateLabels
} from './reconciliation-view.js';

test('maps every persisted Reconciliation state to a distinct Japanese label and explanation', () => {
  const expected = [
    'pending',
    'processing',
    'plan_ready',
    'awaiting_approval',
    'ready_to_execute',
    'executing',
    'verification_pending',
    'converged',
    'conflict',
    'unsupported',
    'failed',
    'indeterminate',
    'superseded',
    'cancelled'
  ];
  assert.deepEqual(Object.keys(reconciliationStateLabels).sort(), expected.sort());
  for (const state of expected) {
    assert.ok(reconciliationStateLabels[state]);
    assert.ok(reconciliationStateDescriptions[state]);
  }
  assert.match(reconciliationStateDescriptions.verification_pending, /Apply は再実行されません/);
  assert.match(reconciliationStateDescriptions.indeterminate, /実行所有権を保持/);
});

test('allows direct cancellation only before execution and before Task / Job linkage', () => {
  for (const status of ['pending', 'processing', 'plan_ready', 'awaiting_approval', 'ready_to_execute']) {
    assert.equal(canCancelUnlinkedReconciliation({ status }), true);
  }
  for (const status of ['executing', 'verification_pending', 'converged', 'conflict', 'failed', 'indeterminate', 'cancelled']) {
    assert.equal(canCancelUnlinkedReconciliation({ status }), false);
  }
  assert.equal(canCancelUnlinkedReconciliation({ status: 'ready_to_execute', work_plan_task_id: 'task' }), false);
  assert.equal(canCancelUnlinkedReconciliation({ status: 'ready_to_execute', work_plan_id: 'work-plan' }), false);
  assert.equal(canCancelUnlinkedReconciliation({ status: 'pending', job_id: 'job' }), false);
  assert.equal(canCancelUnlinkedReconciliation(null), false);
});

test('classifies only a fresh post-Apply Observation as read-back evidence', () => {
  const reconciliation = { source_observation_id: 'source' };
  const verification = { verification_started_at: '2026-12-24T10:00:00.000Z' };
  const fresh = {
    id: 'after-apply',
    observed_at: '2026-12-24T10:00:01.000Z',
    received_at: '2026-12-24T10:00:02.000Z'
  };
  assert.equal(isPostApplyObservation(reconciliation, verification, fresh), true);
  assert.equal(isPostApplyObservation(reconciliation, verification, { ...fresh, id: 'source' }), false);
  assert.equal(isPostApplyObservation(reconciliation, verification, { ...fresh, observed_at: '2026-12-24T10:00:00.000Z' }), false);
  assert.equal(isPostApplyObservation(reconciliation, verification, { ...fresh, received_at: '2026-12-24T09:59:59.000Z' }), false);
  assert.equal(isPostApplyObservation(reconciliation, null, fresh), false);
});

test('creates typed Plans only from unplanned pending Reconciliations', () => {
  assert.equal(canCreateTypedReconciliationPlan({ status: 'pending' }), true);
  assert.equal(canCreateTypedReconciliationPlan({ status: 'pending', plan_id: 'plan' }), false);
  assert.equal(canCreateTypedReconciliationPlan({ status: 'processing' }), false);
  assert.equal(canCreateTypedReconciliationPlan(null), false);
});

test('creates a Reconciliation Task only for an approved Plan and an exact single-Resource WorkPlan', () => {
  const reconciliation = { status: 'plan_ready', resource_id: 'resource-1' };
  const approvedPlan = { status: 'approved' };
  const eligibleWorkPlan = {
    status: 'planned',
    targets: [{ resource_id: 'resource-1' }]
  };
  assert.equal(canCreateReconciliationWorkPlanTask(reconciliation, approvedPlan, eligibleWorkPlan), true);
  assert.equal(canCreateReconciliationWorkPlanTask(reconciliation, { status: 'draft' }, eligibleWorkPlan), false);
  assert.equal(canCreateReconciliationWorkPlanTask(reconciliation, approvedPlan, {
    ...eligibleWorkPlan,
    targets: [{ resource_id: 'resource-1' }, { resource_id: 'resource-2' }]
  }), false);
  assert.equal(canCreateReconciliationWorkPlanTask(reconciliation, approvedPlan, {
    ...eligibleWorkPlan,
    targets: [{ resource_id: 'another-resource' }]
  }), false);
  assert.equal(canCreateReconciliationWorkPlanTask({ ...reconciliation, work_plan_task_id: 'task' }, approvedPlan, eligibleWorkPlan), false);
  assert.equal(canCreateReconciliationWorkPlanTask({ ...reconciliation, job_id: 'job' }, approvedPlan, eligibleWorkPlan), false);
});

test('offers only the three supported human Job resolution decisions', () => {
  assert.deepEqual(indeterminateResolutionChoices, [
    'confirm_succeeded',
    'confirm_not_applied',
    'confirm_failed'
  ]);
  assert.equal(indeterminateResolutionChoices.includes('authorize_replay'), false);
});

test('builds the tagged human Job resolution payload expected by the API', () => {
  assert.deepEqual(buildIndeterminateResolutionRequest('confirm_succeeded', 'switch state checked'), {
    rationale: 'switch state checked',
    evidence: { source: 'human_operator', note: 'switch state checked' },
    decision: 'confirm_succeeded',
    result: { operator_confirmed: true }
  });
  assert.deepEqual(buildIndeterminateResolutionRequest('confirm_not_applied', 'device unchanged'), {
    rationale: 'device unchanged',
    evidence: { source: 'human_operator', note: 'device unchanged' },
    decision: 'confirm_not_applied'
  });
  assert.deepEqual(buildIndeterminateResolutionRequest('confirm_failed', 'confirmed failure'), {
    rationale: 'confirmed failure',
    evidence: { source: 'human_operator', note: 'confirmed failure' },
    decision: 'confirm_failed',
    code: 'operator_confirmed_failure',
    message: 'confirmed failure'
  });
  assert.throws(() => buildIndeterminateResolutionRequest('authorize_replay', 'approve'), /supported resolution/);
  assert.throws(() => buildIndeterminateResolutionRequest('confirm_not_applied', '  '), /rationale/);
});
