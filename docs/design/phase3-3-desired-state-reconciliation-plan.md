# Phase 3.3 — Desired State Reconciliation Foundation

**Status:** Phase 3.3-A through Phase 3.3-F are merged. A–D were merged through PRs #16–#21. E and F were implemented together in PR #22. Phase 3.3-G is in progress on `codex/phase3-3-g-reconciliation-ui`. Phase 3.3-H remains outstanding.
**Prepared:** 2026-12-21
**Latest verified `main`:** `a938b5e7c273c6176b281e699dc7e16406d82380` (PR #22 merge, 2026-12-24)
**Relevant merge commits:** PR #14 `37b4ff6`; PR #16 `bbdcdd41dba6d3be739b06a1387cd1394c31d6b4`; PR #17 `3c16aeb6bb6dfba35321461793c4c24518c7f646`; PR #18 `4a6849d8a5606b964c51e5628b87b70ca9b95fe9`; PR #19 `810fe9a00143015474c82fb9975ba67b24f7ea18`; PR #21 `db24d1d299ebb7878fec60871a4c63c0d038a73d`; PR #22 merge `a938b5e7c273c6176b281e699dc7e16406d82380`.
**Push status:** A–F are merged. G implementation and focused verification are complete. The final G Head SHA and Draft PR URL will be recorded after the branch is published.
**Updated:** 2026-12-24
**Scope:** Internal engineering plan for a bounded, human-approved reconciliation workflow. This is not a release commitment and does not change any production mutation gate.

## 1. Repository status and evidence boundary

The initial repository review was performed on 2026-12-21. PRs #16 through #18 merged the Phase 3.3-A/B foundations and recovery coverage. PR #19 merged Phase 3.3-C. PR #21 merged Phase 3.3-D on 2026-12-23. PR #22 merged the Phase 3.3-E WorkPlan / Job integration and the post-Apply Fresh Observation / Convergence follow-up on 2026-12-24. The current G implementation is based on the PR #22 tree, which is tree-identical to the `main` merge commit.

| Item | Observed state |
|---|---|
| `main` | `a938b5e7c273c6176b281e699dc7e16406d82380`, PR #22 merge dated 2026-12-24. |
| G implementation branch | `codex/phase3-3-g-reconciliation-ui`, created from `main` at `a938b5e7c273c6176b281e699dc7e16406d82380`. The implementation tree is based on PR #22, whose head tree matches the merge tree. |
| PR #14 | Merged into `main` by merge commit `37b4ff6`. Phase 3.3-A / B preserve its Handler and Device Agent contracts and do not enable mutation. |
| PR #16 | Merged into `main` by merge commit `bbdcdd41dba6d3be739b06a1387cd1394c31d6b4` before B work began. |
| PR #17 | Phase 3.3-B merged into `main` by merge commit `3c16aeb6bb6dfba35321461793c4c24518c7f646`. |
| Phase 3.3-A | Merged through PR #16, including Reconciliation model/API, migration 0025, atomic Desired State version increments, Drift Accept locking, and PostgreSQL regression tests. |
| Phase 3.3-B | Runtime behavior is merged through PR #17, including migration 0026, atomic request intake, fingerprint deduplication, a fenced Worker, startup/shutdown integration, and source-evidence revalidation. PR #18's PostgreSQL recovery, concurrency, and worker-process coverage is also merged. |
| Phase 3.3-C | Merged through PR #19 at `810fe9a00143015474c82fb9975ba67b24f7ea18`. Migration 0027 and the immutable typed MTU Plan provenance are now part of `main`. |
| Phase 3.3-D | Merged through PR #21 (`db24d1d299ebb7878fec60871a4c63c0d038a73d`). Preview identity / revision, canonical Digest, separate-Principal human Approval, expiry, live `currently_valid` projection, persisted invalidation, and execution-boundary revalidation are implemented. |
| Phase 3.3-E | Merged through PR #22. It binds the approved Plan to one WorkPlan Task and one NonReplayable Job, preserves Resource ownership and fencing, and uses the existing Operations / Device Agent execution path. |
| Phase 3.3-F | Implemented with the E follow-up in PR #22. A separate verification worker uses the captured Discovery Authorization to persist a new Observation / Snapshot, retries read-back only, and records Convergence only after the fresh evidence matches the captured Desired State revision. No E/F implementation is repeated in G. |
| Phase 3.3-G | Implementation complete on `codex/phase3-3-g-reconciliation-ui`. Adds tenant- and Policy-scoped paginated list/detail read models and a Svelte lifecycle view for Drift, source evidence, Desired State, Plan / Preview / Approval, WorkPlan / Task / Job / Attempts / Resolution / Operations Runs, verification, Audit, Outbox delivery, and state transitions. Existing API actions are reused. No new mutation action or event consumer is introduced. |
| Phase 3.3-H | Not started. Full multi-Core end-to-end, recovery, process-interruption, duplicate Outbox delivery, and independent Core verification remain outstanding. |
| `docs/README.md` | Already contains a link to this plan. The link is retained. |

The original Phase 3.3-B implementation branch was based on the verified PR #16 merge. Its runtime implementation is now in `main` through PR #17. Later increments that depend on PR #14 must preserve the merged Handler and Device Agent contracts and revalidate their compatibility with subsequent migrations.

## 2. Recommendation and goal

Proceed with **Phase 3.3 — Desired State Reconciliation Foundation**. Build an auditable lifecycle from an explicitly requested Drift item to a typed Operations Plan, human review, existing WorkPlan / Job execution, a new persisted Discovery Observation, and evidence-backed convergence.

The initial vertical slice is deliberately limited to:

- One Tenant and one Resource per reconciliation.
- One explicitly supported Linux interface MTU change.
- One typed Operations Plan and one WorkPlan automated Task.
- Human Approval required for every Apply.
- A Plan Digest bound to the exact source and execution evidence.
- An approver Principal different from the Plan requester.
- Existing Operations, WorkPlan, Job, Device Agent, and Recovery contracts.
- A new successful Discovery Observation and Snapshot after execution before the reconciliation can become `converged`.

Automatic Approval, unattended Apply, multiple Resources, multiple mutation actions, arbitrary Adapter payloads, shell commands, scripts, and general Playbook execution remain outside the initial implementation.

## 3. Current implementation review

This section records the behavior present on the verified `origin/main` baseline at PR #17 merge. PR #18 subsequently adds PostgreSQL recovery / concurrency tests and test-runner registration without changing the Phase 3.3-B runtime contract.

### 3.1 Discovery, Desired State, and Drift

The existing Discovery model stores immutable `device_observations` and `device_snapshots`. A `drift_candidates` row points to an Observation and Snapshot, but a later discovery can update that row's `observation_id`, `snapshot_id`, values, and `last_seen_at`. A reconciliation request therefore must preserve its own source evidence and must not later treat the mutable Drift row as the original evidence.

`resource_desired_states` has a monotonically increasing `version`. Phase 3.3-A changes the setter to one PostgreSQL upsert whose conflict update increments the stored version in the database. Drift `accept` locks both the Drift candidate and Desired State row in one transaction, then increments the checked version without a stale in-memory write. The request intake and Worker in Phase 3.3-B must use this revision as an immutable dispatch precondition.

Phase 3.3-B now creates the `device_plan_requests` row, sets Drift to `plan_requested`, and appends Audit / Outbox records in one PostgreSQL transaction. A stable source fingerprint deduplicates repeated decisions across Principals. Migration 0026 adds the request fingerprint, lease owner / expiry, monotonic claim generation, durable outcome fields, Reconciliation link, and indexes. Legacy requests without fingerprints are preserved as failed with a resubmission reason rather than being claimed without trustworthy idempotency data. The Core Worker uses `FOR UPDATE SKIP LOCKED`, database-clock leases, and generation fencing. It revalidates Drift identity and values, Desired State version / digest, latest successful Observation and freshness, Snapshot-to-Observation content, and current read / configuration-change Authorization.

The Worker is intentionally limited to creating or attaching a Reconciliation. It does not create an Operations Plan, WorkPlan Task, Job, or Device Agent command. Those remain later increments behind the existing human Approval and mutation release gates.

### 3.2 Discovery Authorization and fresh Observation

A Discovery Authorization has an `enabled` flag, `read_allowed`, `config_change_allowed`, target, Adapter identity, and `updated_at`. There is no separate authorization `expires_at` field. Revocation and change detection therefore use the current enabled / permission values and an exact authorization fingerprint or revision. A target, Adapter, capability, or permission change must invalidate pending reconciliation evidence.

`device_discovery::run_authorization` is the existing authorized collection path. It rechecks that the Authorization is enabled and permits reads, takes its own Discovery lease, and persists a new Observation and Snapshot. It also recalculates Drift in the same successful Observation transaction. Its failed-read path persists a failed Observation. This is the existing path that Phase 3.3 should reuse for durable post-Apply read-back.

The current `resource.state.collect` Job Handler calls the Adapter read path and returns the result as Job evidence. It does not persist that result as a Discovery Observation / Snapshot and does not run the Discovery Drift reconciliation transaction. It cannot by itself satisfy the Phase 3.3 convergence condition.

### 3.3 Operations Plan and Approval

The existing Operations API creates a Tenant-scoped Plan, runs the registered Adapter Preview, persists the Adapter output, preconditions and capabilities, and calculates a SHA-256 Plan Digest. The Digest currently covers the Plan identity and contents, Resource set, Adapter authorization mapping, Preview, capabilities, and preconditions.

Preview currently expires after 30 minutes. Apply checks the digest and expiry. The existing approval API requires a different Principal from the Plan requester and records the exact digest. However, the current `approve_plan` path does not check Preview expiry before recording the approval. Phase 3.3 must close this gap and make approval validity explicitly bounded by the Preview instance and its evidence revision.

The Operations Job execution boundary already rechecks Plan identity and digest, expiry, requester authority, current Approval, Discovery authorization target fingerprints, Protection, and other execution controls. Phase 3.3 must extend those checks with the reconciliation source revision and Desired State version.

### 3.4 WorkPlan, Job, Outbox, and Device Agent

The existing WorkPlan Task / Job integration has immutable Task-to-Job links, Task versions, Job idempotency keys, Job claim generations, NonReplayable Job support, and Indeterminate Resolution. The Outbox has a unique `(tenant_id, event_key)` key and fenced delivery leases. These mechanisms should remain the authorities for their respective concerns.

The merged main baseline contains `resource.interface.mtu.set` in `src/job_handlers/mutations.rs`. The typed Task payload accepts only `operation_plan_id` and `plan_digest`. The Handler validates one Resource, one Linux interface, MTU bounds, current Approval by a different Principal, the exact Plan Digest, and rollback support. It delegates Apply / Verify / Rollback to Operations and the enrolled Device Agent. It is registered only when `MARRON_ENABLE_DEVICE_AGENT_MUTATING_JOBS=1` and uses `NonReplayable` retry safety. The Linux Native Adapter mutation path separately requires `MARRON_ENABLE_DEVICE_AGENT_MUTATIONS=1`.

PR #14 merged this MTU Handler and Device Agent path into `main`. The current Handler does not carry a Desired State version or reconciliation revision. Phase 3.3 must add a trusted binding for that evidence before it can safely serve reconciliation-originated work. Phase 3.3-A does not invoke the Handler or perform any mutation.

## 4. Required invariants and design decisions

### 4.1 Desired State and Observed State remain separate

Desired State is operator-authored intent, versioned per Resource. Observed State is immutable evidence collected through an authorized Discovery run. A reconciliation reads both and records the exact versions used. A successful Apply never writes to Desired State. Only a new Observation may prove that the Resource currently matches the relevant Desired State revision.

Every Desired State update, including a Drift `accept` decision, must increment its revision atomically under the same locking convention used by reconciliation dispatch. A concurrent update must not silently overwrite a newer revision.

### 4.2 Immutable source evidence and freshness

A reconciliation must preserve at least:

- Tenant ID and Resource ID.
- Original `device_plan_request` ID and requesting Principal.
- Drift Candidate ID and its path.
- Source Observation ID and Snapshot ID.
- Desired State ID, version, and canonical content digest.
- Exact desired and observed values used for the decision.
- Discovery Authorization ID, Adapter identity, and authorization fingerprint / revision.
- A reconciliation revision and request fingerprint.

Plan generation must fail closed when the Drift row no longer points to the captured source Observation / Snapshot, the Desired State version has changed, the Authorization has been disabled or changed, or a newer successful Observation has superseded the source evidence. The initial slice should use a bounded Observation freshness policy. A five-minute maximum age is the recommended starting value. If evidence is older, run a new authorized Discovery before Plan generation. The final threshold must be a named policy and covered by tests.

### 4.3 Discovery Authorization revalidation

Revalidate the same Authorization and target at Plan generation, Preview commit, Approval, Job enqueue, immediately before the external Apply boundary, and post-Apply read-back. Mutation requires the Authorization to remain enabled, readable, and explicitly permitted for configuration change. Read-back requires the Authorization to remain enabled and readable. An authorization update, disablement, target change, Adapter change, or permission reduction invalidates any pending Plan / Approval. Do not substitute a different Authorization automatically.

### 4.4 Plan Digest and Approval validity

The reconciliation binding must be part of the canonical Plan evidence covered by the digest. It must include at least the reconciliation ID and revision, Desired State version and digest, source Observation / Snapshot IDs, source Drift identity and values, and Authorization fingerprint. The digest must change when any of these values change, even when the final MTU number happens to be identical.

Each Preview instance must have a distinct revision or identity included in its digest. Approval is valid only for that exact Preview instance, source revision, and digest. Its validity ends no later than the Preview expiry. A Preview refresh, source Observation change, Desired State version change, Authorization change, Plan content change, requester disablement, or Policy / Protection precondition change invalidates the pending approval. `approve_plan` must reject an expired Preview, and Apply must recheck the Approval validity at the existing external-operation boundary.

The initial slice must always require Approval, even if an Adapter Preview would otherwise classify the operation as low risk. The approver must differ from the requester. No old Approval may be reused after a new Desired State revision or Preview instance.

### 4.5 Single active reconciliation per Resource

The database must enforce at most one active reconciliation for a `(tenant_id, resource_id)`, including processing, approval, execution, read-back pending, and Indeterminate states. Concurrent requests from multiple Workers or Cores must converge on the same active reconciliation or be recorded as duplicate / deferred requests. Application-level checks alone are insufficient.

Use the existing Resource execution ownership and Job / Operations fencing for external mutation. Do not create a second independent mutation lock that can disagree with the existing ownership Registry. A reconciliation-level active-case constraint coordinates the workflow. Operations ownership remains the authority that fences actual Resource mutation.

### 4.6 Multiple Workers and multiple Cores

Request claiming must use PostgreSQL transactions with `FOR UPDATE SKIP LOCKED` or an equivalent atomic claim, a database-clock lease, a unique lease owner, and a monotonically increasing fencing generation. Every state-changing write must verify the current generation. A stale Worker must not create a Plan, Task, Job, or Outbox transition after losing its claim.

Expired claims are recoverable only after inspecting the durable stage. A request whose Plan / Task / Job creation committed must resume from that persisted stage. A non-replayable external operation must never be repeated because a Worker lease expired.

### 4.7 Desired State changes during a reconciliation

The Desired State row and reconciliation source revision must be checked under a consistent database lock at the irreversible Apply boundary.

- Before external Apply starts, a Desired State revision change makes the pending Plan and Approval stale. Cancel or supersede the unstarted workflow and require a new Preview and Approval for the current revision.
- Once the external operation has started, do not assume cancellation can undo it. Preserve the original Job / Operations / Agent recovery path through a known completion, compensation, or human Indeterminate Resolution. Do not mark the old reconciliation converged against a newer Desired State revision.
- After a known execution outcome, obtain a new Observation. If the current Desired State has changed, close the old workflow as superseded and require an explicit new Drift decision / request and a new Approval for any further mutation.
- If the external outcome is unknown, retain Indeterminate state and Resource ownership until the existing authenticated human Resolution process completes. A Desired State edit must not release that owner.

### 4.8 Job, WorkPlan, and Operations state consistency

The Reconciliation record owns the high-level workflow and source revision. WorkPlan Task, Job Attempt, Operation Plan, and Operation Run remain the authorities for their own execution state and recovery history. The Reconciliation record stores their IDs and projects their latest durable outcomes. It must not independently retry an operation or rewrite their state.

A known successful MTU Handler result means the existing Operations Apply / Verify sequence completed. It does not mean the Resource has converged to the current Desired State. Convergence requires the separate fresh Observation step.

An unknown Apply / Rollback outcome remains Indeterminate and follows existing human Resolution. A successful known Apply followed by an unavailable read-back is `verification_pending` (or an equivalent explicit state). Retry only the read-back. Never rerun Apply because Observation collection failed. Do not misclassify a read-only failure as an unknown mutation outcome.

### 4.9 Outbox and Audit idempotency

Each durable Reconciliation transition must be committed with its Audit record and Outbox event in the same database transaction. Event keys must be deterministic from the Reconciliation ID, revision, and transition identity. Duplicate delivery must be safe and must not create a second Plan, Task, Job, Approval, or U…116416 tokens truncated…type: String,
    payload: Value,
    available_at: DateTime<Utc>,
    attempts: i32,
    generation: i64,
    lease_owner: Option<Uuid>,
    lease_until: Option<DateTime<Utc>>,
    delivered_at: Option<DateTime<Utc>>,
    last_error_code: Option<String>,
    last_error_message: Option<String>,
    created_at: DateTime<Utc>,
    receipts: Value,
}

#[derive(Debug, Clone, FromQueryResult)]
struct VerificationLeaseRow {
    verification_started_at: DateTime<Utc>,
    attempt_count: i32,
    next_attempt_at: DateTime<Utc>,
    lease_owner: Option<Uuid>,
    lease_until: Option<DateTime<Utc>>,
    lease_generation: i64,
    last_error: Option<Value>,
}

#[derive(Debug, Clone, FromQueryResult)]
struct CountRow {
    count: i64,
}

pub async fn get(
    db: &DatabaseConnection,
    context: &AuthContext,
    reconciliation_id: Uuid,
) -> Result<Value, ReconciliationViewError> {
    let item = reconciliation::get(db, context.tenant_id, reconciliation_id)
        .await
        .map_err(|error| match error {
            reconciliation::ReconciliationError::NotFound => ReconciliationViewError::NotFound,
            reconciliation::ReconciliationError::Database(error) => {
                ReconciliationViewError::Database(error)
            }
            _ => ReconciliationViewError::Invalid("Reconciliation record is invalid"),
        })?;
    ensure_allowed(db, context, "discovery:read", item.resource_id).await?;

    let resource_record = resource::Entity::find_by_id(item.resource_id)
        .filter(resource::Column::TenantId.eq(context.tenant_id))
        .one(db)
        .await?
        .ok_or(ReconciliationViewError::NotFound)?;
    let drift = drift_candidate::Entity::find_by_id(item.drift_candidate_id)
        .filter(drift_candidate::Column::TenantId.eq(context.tenant_id))
        .filter(drift_candidate::Column::ResourceId.eq(item.resource_id))
        .one(db)
        .await?
        .ok_or(ReconciliationViewError::NotFound)?;
    let source_observation = device_observation::Entity::find_by_id(item.source_observation_id)
        .filter(device_observation::Column::TenantId.eq(context.tenant_id))
        .filter(device_observation::Column::ResourceId.eq(item.resource_id))
        .one(db)
        .await?
        .ok_or(ReconciliationViewError::NotFound)?;
    let source_snapshot = device_snapshot::Entity::find_by_id(item.source_snapshot_id)
        .filter(device_snapshot::Column::TenantId.eq(context.tenant_id))
        .filter(device_snapshot::Column::ResourceId.eq(item.resource_id))
        .filter(device_snapshot::Column::ObservationId.eq(item.source_observation_id))
        .one(db)
        .await?
        .ok_or(ReconciliationViewError::NotFound)?;
    let source_request = device_plan_request::Entity::find_by_id(item.device_plan_request_id)
        .filter(device_plan_request::Column::TenantId.eq(context.tenant_id))
        .filter(device_plan_request::Column::ResourceId.eq(item.resource_id))
        .one(db)
        .await?
        .ok_or(ReconciliationViewError::NotFound)?;
    let transitions = reconciliation::history(db, context.tenant_id, reconciliation_id)
        .await
        .map_err(|error| match error {
            reconciliation::ReconciliationError::NotFound => ReconciliationViewError::NotFound,
            reconciliation::ReconciliationError::Database(error) => {
                ReconciliationViewError::Database(error)
            }
            _ => ReconciliationViewError::Invalid("Reconciliation history is invalid"),
        })?;

    let operation_access =
        auth::authorize(db, context, "operations:read", Some(item.resource_id)).await?;
    let plan = if operation_access {
        match item.plan_id {
            Some(plan_id) => Some(operations::get_plan(db, context.tenant_id, plan_id).await?),
            None => None,
        }
    } else {
        None
    };

    let workplan_access =
        auth::authorize(db, context, "workplans:read", Some(item.resource_id)).await?;
    let work_plan = if workplan_access {
        match item.work_plan_id {
            Some(work_plan_id) => {
                Some(workplans::get_work_plan_record(db, context.tenant_id, work_plan_id).await?)
            }
            None => None,
        }
    } else {
        None
    };
    let work_plan_task_count = if let Some(work_plan_id) =
        item.work_plan_id.filter(|_| workplan_access)
    {
        let count: Option<CountRow> = CountRow::find_by_statement(Statement::from_sql_and_values(
            sea_orm::DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM work_plan_tasks WHERE tenant_id=$1 AND work_plan_id=$2",
            [context.tenant_id.into(), work_plan_id.into()],
        )).one(db).await?;
        count.map(|row| row.count).unwrap_or(0)
    } else {
        0
    };
    let task = if workplan_access {
        match item.work_plan_task_id {
            Some(task_id) => Some(workplans::get_task(db, context.tenant_id, task_id).await?),
            None => None,
        }
    } else {
        None
    };

    let job_access = auth::authorize(db, context, "jobs:read", Some(item.resource_id)).await?;
    let job = if job_access {
        match item.job_id {
            Some(job_id) => jobs::get_job(db, context.tenant_id, job_id).await?,
            None => None,
        }
    } else {
        None
    };
    let (job_attempts, job_resolutions, task_jobs) = if job_access {
        match (item.job_id, item.work_plan_task_id) {
            (Some(job_id), Some(task_id)) => (
                jobs::list_job_attempts(db, context.tenant_id, job_id, 100).await?,
                workplan_jobs::list_task_job_resolutions(db, context.tenant_id, task_id, job_id)
                    .await?,
                workplan_jobs::list_task_jobs(db, context.tenant_id, task_id).await?,
            ),
            _ => (Vec::new(), Vec::new(), Vec::new()),
        }
    } else {
        (Vec::new(), Vec::new(), Vec::new())
    };

    let verification_lease = VerificationLeaseRow::find_by_statement(Statement::from_sql_and_values(
        sea_orm::DatabaseBackend::Postgres,
        r#"SELECT verification_started_at, attempt_count, next_attempt_at, lease_owner, lease_until, lease_generation, last_error
             FROM reconciliation_verification_leases
            WHERE tenant_id = $1 AND reconciliation_id = $2"#,
        [context.tenant_id.into(), reconciliation_id.into()],
    )).one(db).await?;
    let latest_verification = transitions.iter().rev().find_map(|transition| {
        let verification = transition.metadata.get("verification")?;
        let observation_id = verification
            .get("observation_id")?
            .as_str()?
            .parse::<Uuid>()
            .ok()?;
        let snapshot_id = verification
            .get("snapshot_id")?
            .as_str()?
            .parse::<Uuid>()
            .ok()?;
        Some((observation_id, snapshot_id))
    });
    let (post_apply_observation, post_apply_snapshot) =
        if let Some((observation_id, snapshot_id)) = latest_verification {
            let observation = device_observation::Entity::find_by_id(observation_id)
                .filter(device_observation::Column::TenantId.eq(context.tenant_id))
                .filter(device_observation::Column::ResourceId.eq(item.resource_id))
                .one(db)
                .await?;
            let snapshot = device_snapshot::Entity::find_by_id(snapshot_id)
                .filter(device_snapshot::Column::TenantId.eq(context.tenant_id))
                .filter(device_snapshot::Column::ResourceId.eq(item.resource_id))
                .filter(device_snapshot::Column::ObservationId.eq(observation_id))
                .one(db)
                .await?;
            (observation, snapshot)
        } else {
            (None, None)
        };

    let audit_access = auth::authorize(db, context, "audit:read", Some(item.resource_id)).await?;
    let audit = if audit_access {
        let rows = crate::entities::audit_event::Entity::find()
            .filter(crate::entities::audit_event::Column::TenantId.eq(context.tenant_id))
            .filter(crate::entities::audit_event::Column::ResourceId.eq(Some(item.resource_id)))
            .filter(
                crate::entities::audit_event::Column::EventType
                    .is_in(["reconciliation.created", "reconciliation.state_changed"]),
            )
            .order_by_asc(crate::entities::audit_event::Column::CreatedAt)
            .all(db)
            .await?;
        let reconciliation_id_text = reconciliation_id.to_string();
        rows.into_iter().filter(|event| event.metadata.get("reconciliation_id").and_then(Value::as_str) == Some(reconciliation_id_text.as_str()))
            .map(|event| json!({"id":event.id,"principal_id":event.principal_id,"resource_id":event.resource_id,"event_type":event.event_type,"metadata":event.metadata,"created_at":event.created_at})).collect::<Vec<_>>()
    } else {
        Vec::new()
    };

    let outbox = if audit_access {
        OutboxHistoryRow::find_by_statement(Statement::from_sql_and_values(
            sea_orm::DatabaseBackend::Postgres,
            r#"SELECT event.id, event.event_key, event.event_type, event.payload, event.available_at, event.attempts, event.generation, event.lease_owner, event.lease_until, event.delivered_at, event.last_error_code, event.last_error_message, event.created_at,
                      COALESCE(
                          json_agg(json_build_object('consumer_name', receipt.consumer_name, 'created_at', receipt.created_at))
                              FILTER (WHERE receipt.id IS NOT NULL),
                          '[]'::json
                      ) AS receipts
                 FROM event_outbox event
                 LEFT JOIN event_consumer_receipts receipt
                   ON receipt.tenant_id = event.tenant_id AND receipt.event_id = event.id
                WHERE event.tenant_id = $1 AND event.aggregate_type = 'reconciliation' AND event.aggregate_id = $2
                GROUP BY event.id
                ORDER BY event.created_at, event.id"#,
            [context.tenant_id.into(), reconciliation_id.into()],
        )).all(db).await?.into_iter().map(|event| json!({
            "id":event.id,"event_key":event.event_key,"event_type":event.event_type,"payload":event.payload,"available_at":event.available_at,
            "attempts":event.attempts,"generation":event.generation,"lease_owner":event.lease_owner,
            "lease_until":event.lease_until,"delivered_at":event.delivered_at,
            "delivery_status":if event.delivered_at.is_some() {"delivered"} else if event.lease_until.is_some_and(|until| until > Utc::now()) {"leased"} else if event.lease_until.is_some() {"lease_expired"} else if event.last_error_code.is_some() {"retry_waiting"} else if event.available_at > Utc::now() {"scheduled"} else {"pending"},
            "last_error_code":event.last_error_code,"last_error_message":event.last_error_message,
            "created_at":event.created_at,"consumer_receipts":event.receipts
        })).collect::<Vec<_>>()
    } else {
        Vec::new()
    };

    let transitions = transitions.into_iter().map(|row| json!({
        "id":row.id,"revision":row.revision,"from_state":row.from_state,"to_state":row.to_state,
        "actor_principal_id":row.actor_principal_id,"metadata":row.metadata,"created_at":row.created_at
    })).collect::<Vec<_>>();

    Ok(json!({
        "reconciliation": {
            "id":item.id,"tenant_id":item.tenant_id,"resource_id":item.resource_id,
            "device_plan_request_id":item.device_plan_request_id,"drift_candidate_id":item.drift_candidate_id,
            "source_observation_id":item.source_observation_id,"source_snapshot_id":item.source_snapshot_id,
            "desired_state_id":item.desired_state_id,"desired_state_version":item.desired_state_version,
            "desired_state_digest":item.desired_state_digest,"desired_state_snapshot":item.desired_state_snapshot,
            "source_path":item.source_path,"desired_value":item.desired_value,"observed_value":item.observed_value,
            "discovery_authorization_id":item.discovery_authorization_id,"discovery_adapter_id":item.discovery_adapter_id,
            "authorization_fingerprint":item.authorization_fingerprint,"requested_by_principal_id":item.requested_by_principal_id,
            "request_fingerprint":item.request_fingerprint,"status":item.status,"revision":item.revision,
            "plan_id":item.plan_id,"plan_digest":item.plan_digest,"work_plan_id":item.work_plan_id,
            "work_plan_task_id":item.work_plan_task_id,"job_id":item.job_id,
            "last_transition_principal_id":item.last_transition_principal_id,"transition_metadata":item.transition_metadata,
            "created_at":item.created_at,"updated_at":item.updated_at
        },
        "resource":{"id":resource_record.id,"name":resource_record.name,"kind":resource_record.kind,"lifecycle":resource_record.lifecycle},
        "source":{"request":request_json(&source_request),"drift":drift_json(&drift, &item),
            "observation":observation_json(&source_observation),"snapshot":snapshot_json(&source_snapshot)},
        "desired_state":{"id":item.desired_state_id,"version":item.desired_state_version,"digest":item.desired_state_digest,
            "state":item.desired_state_snapshot,"path":item.source_path,"desired_value":item.desired_value,"observed_value":item.observed_value},
        "plan":{"access_allowed":operation_access,"details":plan},
        "work_plan":{"access_allowed":workplan_access,"details":work_plan,"task":task,"task_count":work_plan_task_count},
        "job":{"access_allowed":job_access,"details":job,"attempts":job_attempts,"resolutions":job_resolutions,"task_executions":task_jobs},
        "verification":{"lease":verification_lease.as_ref().map(|lease| json!({
            "verification_started_at":lease.verification_started_at,"attempt_count":lease.attempt_count,
            "next_attempt_at":lease.next_attempt_at,"lease_owner":lease.lease_owner,"lease_until":lease.lease_until,
            "lease_generation":lease.lease_generation,"last_error":lease.last_error
        })),"post_apply_observation":post_apply_observation.as_ref().map(observation_json),
            "post_apply_snapshot":post_apply_snapshot.as_ref().map(snapshot_json),
            "status":verification_projection(&item.status, verification_lease.as_ref().and_then(|lease|lease.last_error.as_ref()),
                &item.transition_metadata).0},
        "history":{"transitions":transitions,"audit_access_allowed":audit_access,"audit":audit,"outbox":outbox}
    }))
}

async fn ensure_allowed(
    db: &DatabaseConnection,
    context: &AuthContext,
    action: &str,
    resource_id: Uuid,
) -> Result<(), ReconciliationViewError> {
    if auth::authorize(db, context, action, Some(resource_id)).await? {
        Ok(())
    } else {
        Err(ReconciliationViewError::PermissionDenied)
    }
}

fn request_json(row: &device_plan_request::Model) -> Value {
    json!({"id":row.id,"status":row.status,"request_fingerprint":row.request_fingerprint,
        "requested_by_principal_id":row.requested_by_principal_id,"claim_generation":row.claim_generation,
        "created_at":row.created_at,"updated_at":row.updated_at,"completed_at":row.completed_at,
        "resource_reconciliation_id":row.resource_reconciliation_id,"result_code":row.result_code,"result_message":row.result_message})
}
fn drift_json(
    row: &drift_candidate::Model,
    reconciliation: &resource_reconciliation::Model,
) -> Value {
    json!({"id":row.id,"path":reconciliation.source_path,"desired_value":reconciliation.desired_value,
        "observed_value":reconciliation.observed_value,"status":row.status,
        "current_path":row.path,"current_desired_value":row.desired_value,"current_observed_value":row.observed_value,
        "first_seen_at":row.first_seen_at,"last_seen_at":row.last_seen_at,
        "decision_by_principal_id":row.decision_by_principal_id,"decided_at":row.decided_at,"note":row.note})
}
fn observation_json(row: &device_observation::Model) -> Value {
    json!({"id":row.id,"authorization_id":row.authorization_id,"resource_id":row.resource_id,
        "adapter_id":row.adapter_id,"protocol":row.protocol,"observed_at":row.observed_at,"received_at":row.received_at,
        "success":row.success,"normalized_data":row.normalized_data,"error_code":row.error_code,"error_message":row.error_message})
}
fn snapshot_json(row: &device_snapshot::Model) -> Value {
    json!({"id":row.id,"resource_id":row.resource_id,"observation_id":row.observation_id,
        "normalized_data":row.normalized_data,"created_at":row.created_at})
}

#[cfg(test)]
mod tests {
    use super::{is_valid_status, verification_projection};
    use serde_json::json;

    #[test]
    fn accepts_every_persisted_reconciliation_state() {
        for status in [
            "pending",
            "processing",
            "plan_ready",
            "awaiting_approval",
            "ready_to_execute",
            "executing",
            "verification_pending",
            "converged",
            "conflict",
            "unsupported",
            "cancelled",
            "failed",
            "indeterminate",
            "superseded",
        ] {
            assert!(is_valid_status(status), "state {status} must be filterable");
        }
        assert!(!is_valid_status("unknown"));
    }

    #[test]
    fn distinguishes_apply_pending_readback_indeterminate_and_stale_evidence() {
        assert_eq!(
            verification_projection("ready_to_execute", None, &json!({})).0,
            "not_started"
        );
        assert_eq!(
            verification_projection("verification_pending", None, &json!({})).0,
            "waiting_for_readback"
        );
        assert_eq!(
            verification_projection("indeterminate", None, &json!({})).0,
            "external_outcome_unknown"
        );
        assert_eq!(
            verification_projection(
                "conflict",
                None,
                &json!({"verification":{"reason":"fresh_observation_does_not_match_desired_state"}})
            )
            .0,
            "observed_state_mismatch"
        );
        assert_eq!(
            verification_projection(
                "conflict",
                None,
                &json!({"reason_code":"desired_state_changed_at_commit"})
            )
            .0,
            "stale_desired_state"
        );
        assert_eq!(
            verification_projection(
                "conflict",
                None,
                &json!({"reason_code":"observation_changed_at_commit"})
            )
            .0,
            "stale_observation"
        );
        assert_eq!(
            verification_projection(
                "conflict",
                None,
                &json!({"reason_code":"authorization_changed_at_commit"})
            )
            .0,
            "stale_authorization"
        );
        assert_eq!(
            verification_projection("converged", None, &json!({})).0,
            "converged"
        );
    }
}
