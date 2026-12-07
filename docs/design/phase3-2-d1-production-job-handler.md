# Phase 3.2-D.1 — First Production Job Handler

- Status: Implemented on `codex/phase3-2-d-workplan-job` (existing Draft PR #12)
- Date: 2026-12-06
- Base: Phase 3.2-D implementation on `codex/phase3-2-d-workplan-job`

## Scope

This increment registers the first Core production `JobHandler`: `resource.state.collect`.
It collects read-only state for exactly one Resource targeted by an Automated
WorkPlan Task. The handler uses the existing Operations Adapter Bridge and
returns the observed state as the Job result and Attempt evidence.

No database migration is required. The existing Job, Attempt, Outbox,
Task-to-Job link, Resource lease, and WorkPlan projection schema already store
the execution and result information required by this handler.

## Handler contract

The Task `task_kind` and Job `kind` are both `resource.state.collect`. Its
`task_payload` has this shape:

```json
{
  "adapter_id": "linux-native",
  "authorization_id": "optional Discovery Authorization UUID",
  "target": {
    "interface": "br0"
  }
}
```

`authorization_id` is optional and, when supplied, must identify an enabled,
read-authorized Discovery Authorization in the same Tenant. It must belong to
the WorkPlan's single Resource target and selected Adapter. The Operations
Adapter Bridge revalidates its exact target and resolves credentials through
the existing credential vault. Secrets are never copied into the Task payload.

The handler validates a lowercase Adapter identifier, an object-valued target,
a 16 KiB target size limit, and rejects caller-supplied `tenant_id` / `resource_id`
and sensitive key names. Unknown input fields are rejected. The WorkPlan must
be In Progress, the Task must still be the linked Automated Task in Running
state, and the immutable Task-to-Job execution number and payload must match.
Exactly one WorkPlan Resource target is currently supported.

Before calling the Adapter Bridge, the handler checks cancellation and the
current Job lease, then calls
`JobContext::begin_external_operation_for_resources`. That existing atomic
boundary checks the Task / WorkPlan relationship, the requesting Principal's
Resource-scoped `jobs:execute` Policy, Tenant ownership and target membership,
Effective Protection, Maintenance's dedicated `maintenance:execute` path,
active Operations Resource locks, and the Job Resource lease. The handler
checks cancellation and the Job lease again around the Adapter read.

The returned result is bounded to 64 KiB and stored as an object containing
`operation`, `resource_id`, `adapter_id`, and `observed_state`. Adapter Bridge
credential redaction and Job result sensitive-key validation remain active.
Errors are mapped to bounded generic messages so raw adapter output and secret
material do not enter Job Error, Attempt, or Outbox records.

## Retry and outcome policy

The handler is registered as `JobRetrySafety::Idempotent`: it only reads
Resource state and does not request a configuration or infrastructure change.
Transient Adapter read failures can therefore use the existing bounded Job
retry policy. An unavailable Adapter or unsupported read capability is a
terminal handler error. A result is returned only after a final lease check;
lease loss cannot be turned into a successful completion by a stale Worker.

The existing Job Worker remains responsible for Attempts, heartbeats,
cancellation signaling, retry scheduling, lease recovery, and terminal /
Indeterminate classification. The existing Outbox projection remains
responsible for Task state, WorkPlan history, Audit, and consumer receipts.
This handler adds no second execution or audit lifecycle.

## Runtime registration and fail-closed behavior

Core registers `resource.state.collect` in its production `JobRegistry` and
passes that same registry instance to Task enqueue validation and the Job
Worker. An Automated Task whose `task_kind` has no registered Handler remains
unavailable: enqueue fails closed with the existing “no Job handler is
registered” conflict. No generic or placeholder handler is installed.

Future built-in or Plugin Handlers can be added by registering an explicit
typed `JobHandler` with a declared `JobRetrySafety` in the Core registry.
Registration alone does not grant a Handler permission to bypass the Job
external-operation boundary or Operations / Protection checks.

## Implemented versus deferred

Implemented in this increment:

- Production registration for `resource.state.collect`.
- Strict input and immutable Task / Job binding validation.
- One-Resource read-only state collection through Operations Adapter Bridge.
- Optional Resource-bound Discovery Authorization validation.
- Job lease, cancellation, Policy, Protection, Maintenance, and Resource lock
  enforcement through existing JobContext boundaries.
- Bounded Job result and secret-safe errors, with existing Attempt / Event /
  Evidence and Task projection handling.

Already implemented by Phase 3.2-D and reused here:

- Durable Job / Attempt / Outbox lifecycle, explicit retry safety, lease
  generations, Resource leases, cancellation and Indeterminate resolution.
- WorkPlan Task enqueue / history / retry / projection and duplicate-delivery
  receipts.
- Effective Protection and Maintenance integration at the external-start
  boundary, plus Operations Resource-lock interlocks.

Deferred:

- Resource-mutating Job Handlers and any direct Apply operation from a Job.
- Multiple Resource targets, fan-out and compound Handlers.
- Long-running command protocols, streaming logs, and progress reporting.
- Human approval workflows owned by Jobs or Plugin-defined approval policy.
- Dynamic Plugin Handler discovery, lifecycle, sandboxing, and Tenant enablement.
- Generic read / write Handler SDK or additional abstraction layers.

## Unsupported operation boundary

This increment does not execute arbitrary Adapter commands, Ansible Playbooks,
configuration writes, network changes, or Operations Apply from a Job. Those
changes must continue through the existing Operations Plan, Preview, required
Approval, Apply, Verify, and Rollback workflow. The current Job Resource lease
and Operations Apply Resource lock reject each other's active ownership; a
mutating Job must not bypass either lock. A future shared lock hand-off and
approval integration requires a separately reviewed design and tests.

The handler's read-only contract is intentionally one Resource per Task.
Multi-Resource execution and long-running Jobs remain unsupported until the
lease and evidence model is extended and verified for those cases.

## Verification

The focused integration test
`phase3_workplan_production_state_collect_handler_integration` uses a test
Operations Adapter Bridge and disposable PostgreSQL. It checks successful
state collection, idempotent retry-safety registration, Job result and Attempt
evidence, external-start marker, successful Outbox projection, and a
Resource-scoped Policy denial introduced after enqueue. The denial must fail
before the Adapter Bridge is called and leave the Attempt without an external
start marker.

The Phase 3.2-D integration tests remain the coverage for Worker lease loss,
Resource fencing, duplicate delivery, Task retry / cancellation /
Indeterminate handling, Tenant scoping, and the shared external-start
Protection / Maintenance / Operations-lock boundary.
