//! PostgreSQL integration coverage for the Phase 3.2-B Protection Registry.
//!
//! Run only against a disposable PostgreSQL database:
//! `MARRON_TEST_DATABASE_URL=... cargo test --locked phase3_protection_registry_integration -- --ignored --nocapture`

use sea_orm::{
    ConnectOptions, ConnectionTrait, Database, DatabaseBackend, FromQueryResult, Statement,
    TransactionTrait, Value,
};
use sea_orm_migration::MigratorTrait;
use serde_json::Value as JsonValue;
use uuid::Uuid;

use crate::auth::AuthContext;
use crate::migration::Migrator;

fn statement(sql: &str, values: Vec<Value>) -> Statement {
    Statement::from_sql_and_values(DatabaseBackend::Postgres, sql, values)
}

#[derive(FromQueryResult)]
struct LegacyRequestRow {
    owner_kind: String,
    created_at: chrono::DateTime<chrono::Utc>,
    effective_from: chrono::DateTime<chrono::Utc>,
    status: String,
}

async fn insert_manual_request(
    db: &sea_orm::DatabaseConnection,
    tenant_id: Uuid,
    principal_id: Uuid,
    resource_id: Uuid,
    snapshot: JsonValue,
    status: &str,
) -> (Uuid, Uuid, Uuid) {
    let tx = db
        .begin()
        .await
        .expect("begin Protection Request transaction");
    let request_id = Uuid::new_v4();
    let owner_id = Uuid::new_v4();
    let source_id = Uuid::new_v4();
    tx.execute_raw(statement(
        "INSERT INTO manual_protection_sources (id,tenant_id,created_by_principal_id,reason) VALUES ($1,$2,$3,'integration fixture')",
        vec![source_id.into(), tenant_id.into(), principal_id.into()],
    ))
    .await
    .expect("insert Manual Protection Source");
    tx.execute_raw(statement(
        "INSERT INTO protection_request_owners (id,tenant_id,protection_request_id,owner_kind,manual_protection_source_id) VALUES ($1,$2,$3,'manual',$4)",
        vec![owner_id.into(), tenant_id.into(), request_id.into(), source_id.into()],
    ))
    .await
    .expect("insert manual Protection Owner");
    tx.execute_raw(statement(
        "INSERT INTO protection_requests (id,tenant_id,resource_id,protection_owner_id,protection_kind,policy_key,policy_version,policy_snapshot,reason,created_by_principal_id,status) VALUES ($1,$2,$3,$4,'human_work','protection.default',1,$5,'integration fixture',$6,$7)",
        vec![request_id.into(), tenant_id.into(), resource_id.into(), owner_id.into(), snapshot.into(), principal_id.into(), status.to_owned().into()],
    ))
    .await
    .expect("insert Protection Request");
    tx.commit().await.expect("commit Protection Request pair");
    (request_id, owner_id, source_id)
}

async fn insert_operation_plan_for_resource(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    principal_id: Uuid,
    resource_id: Uuid,
) -> Uuid {
    let plan_id = Uuid::new_v4();
    db.execute_raw(statement(
        "INSERT INTO operation_plans (id,tenant_id,title,operation,adapter_id,requested_by_principal_id,desired_state) VALUES ($1,$2,'Protection lock race','device.update','test-adapter',$3,'{}'::jsonb)",
        vec![plan_id.into(), tenant_id.into(), principal_id.into()],
    ))
    .await
    .expect("insert lock-race Operation Plan");
    db.execute_raw(statement(
        "INSERT INTO operation_plan_resources (tenant_id,plan_id,resource_id) VALUES ($1,$2,$3)",
        vec![tenant_id.into(), plan_id.into(), resource_id.into()],
    ))
    .await
    .expect("attach lock-race Resource");
    plan_id
}

async fn lock_resource(db: &impl ConnectionTrait, tenant_id: Uuid, resource_id: Uuid) {
    db.query_one_raw(statement(
        "SELECT id FROM resources WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
        vec![tenant_id.into(), resource_id.into()],
    ))
    .await
    .expect("lock test Resource")
    .expect("test Resource exists");
}

#[tokio::test]
#[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
async fn phase3_protection_registry_integration() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a disposable PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(4)
        .min_connections(1)
        .connect_timeout(std::time::Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect Protection integration PostgreSQL database");
    Migrator::up(&db, None)
        .await
        .expect("apply Protection Registry migration");

    for table in [
        "manual_protection_sources",
        "protection_policy_templates",
        "protection_requests",
        "protection_request_owners",
        "protection_legacy_mappings",
    ] {
        assert!(
            db.query_one_raw(statement(
                "SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name=$1",
                vec![table.to_owned().into()],
            ))
            .await
            .expect("inspect Protection schema")
            .is_some(),
            "migration must create {table}"
        );
    }

    let reciprocal_constraints = db
        .query_one_raw(statement(
            "SELECT count(*)::bigint AS count FROM pg_constraint WHERE connamespace=current_schema()::regnamespace AND conname IN ('protection_requests_owner_fk','protection_request_owners_request_fk') AND condeferrable AND condeferred",
            vec![],
        ))
        .await
        .expect("inspect deferred reciprocal constraints")
        .expect("reciprocal constraints exist");
    let deferred_count: i64 = reciprocal_constraints
        .try_get("", "count")
        .expect("read reciprocal constraint count");
    assert_eq!(deferred_count, 2, "both reciprocal FKs must be deferred");

    let tenant_id = Uuid::new_v4();
    let principal_id = Uuid::new_v4();
    let resource_id = Uuid::new_v4();
    db.execute_raw(statement(
        "INSERT INTO tenants (id,slug,name) VALUES ($1,$2,'Protection integration')",
        vec![
            tenant_id.into(),
            format!("protection-{}", tenant_id.simple()).into(),
        ],
    ))
    .await
    .expect("insert integration Tenant");
    db.execute_raw(statement(
        "INSERT INTO principals (id,tenant_id,kind) VALUES ($1,$2,'user')",
        vec![principal_id.into(), tenant_id.into()],
    ))
    .await
    .expect("insert integration Principal");
    db.execute_raw(statement(
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','Protection integration target')",
        vec![resource_id.into(), tenant_id.into()],
    ))
    .await
    .expect("insert integration Resource");

    let other_tenant_id = Uuid::new_v4();
    let other_principal_id = Uuid::new_v4();
    db.execute_raw(statement(
        "INSERT INTO tenants (id,slug,name) VALUES ($1,$2,'Other Protection Tenant')",
        vec![
            other_tenant_id.into(),
            format!("protection-other-{}", other_tenant_id.simple()).into(),
        ],
    ))
    .await
    .expect("insert second Tenant");
    db.execute_raw(statement(
        "INSERT INTO principals (id,tenant_id,kind) VALUES ($1,$2,'user')",
        vec![other_principal_id.into(), other_tenant_id.into()],
    ))
    .await
    .expect("insert second Tenant Principal");
    let cross_tenant_source = db
        .execute_raw(statement(
            "INSERT INTO manual_protection_sources (tenant_id,created_by_principal_id,reason) VALUES ($1,$2,'cross tenant fixture')",
            vec![tenant_id.into(), other_principal_id.into()],
        ))
        .await;
    assert!(
        cross_tenant_source.is_err(),
        "Manual Source must reject a cross-Tenant Principal"
    );
    let invalid_owner_kind = db
        .execute_raw(statement(
            "INSERT INTO protection_request_owners (id,tenant_id,protection_request_id,owner_kind) VALUES ($1,$2,$3,'maintenance')",
            vec![Uuid::new_v4().into(), tenant_id.into(), Uuid::new_v4().into()],
        ))
        .await;
    assert!(
        invalid_owner_kind.is_err(),
        "Maintenance owner is reserved until Phase 3.2-C FK exists"
    );

    // An Owner without its reciprocal Request must fail at commit.
    let orphan_tx = db.begin().await.expect("begin orphan Owner transaction");
    let orphan_source_id = Uuid::new_v4();
    let orphan_request_id = Uuid::new_v4();
    db.execute_raw(statement(
        "INSERT INTO manual_protection_sources (id,tenant_id,created_by_principal_id,reason) VALUES ($1,$2,$3,'orphan fixture')",
        vec![orphan_source_id.into(), tenant_id.into(), principal_id.into()],
    ))
    .await
    .expect("insert orphan source");
    orphan_tx
        .execute_raw(statement(
            "INSERT INTO protection_request_owners (id,tenant_id,protection_request_id,owner_kind,manual_protection_source_id) VALUES ($1,$2,$3,'manual',$4)",
            vec![Uuid::new_v4().into(), tenant_id.into(), orphan_request_id.into(), orphan_source_id.into()],
        ))
        .await
        .expect("insert intentionally orphaned Owner row");
    assert!(
        orphan_tx.commit().await.is_err(),
        "deferred parity trigger / FK must reject an orphan Owner at commit"
    );

    // Seed a valid Operation Plan before Protection becomes active. The DB
    // Apply trigger must still stop an older Core from inserting its Run.
    let plan_id = Uuid::new_v4();
    db.execute_raw(statement(
        "INSERT INTO operation_plans (id,tenant_id,title,operation,adapter_id,requested_by_principal_id,desired_state) VALUES ($1,$2,'Pre-existing Plan','device.update','test-adapter',$3,'{}'::jsonb)",
        vec![plan_id.into(), tenant_id.into(), principal_id.into()],
    ))
    .await
    .expect("insert Plan before Protection");
    db.execute_raw(statement(
        "INSERT INTO operation_plan_resources (tenant_id,plan_id,resource_id) VALUES ($1,$2,$3)",
        vec![tenant_id.into(), plan_id.into(), resource_id.into()],
    ))
    .await
    .expect("attach Resource before Protection");

    let default_snapshot: JsonValue = db
        .query_one_raw(statement(
            "SELECT protection_default_policy_snapshot() AS snapshot",
            vec![],
        ))
        .await
        .expect("read default policy snapshot")
        .expect("default policy function returns a snapshot")
        .try_get("", "snapshot")
        .expect("decode default policy snapshot");
    let (deny_request_id, _, _) = insert_manual_request(
        &db,
        tenant_id,
        principal_id,
        resource_id,
        default_snapshot.clone(),
        "active",
    )
    .await;
    let warn_snapshot = db
        .query_one_raw(statement(
            "SELECT jsonb_set(protection_default_policy_snapshot(), ARRAY['operations:plan'], '\"warn\"'::jsonb) AS snapshot",
            vec![],
        ))
        .await
        .expect("build warning policy snapshot")
        .expect("warning snapshot exists")
        .try_get::<JsonValue>("", "snapshot")
        .expect("decode warning policy snapshot");
    let (warn_request_id, _, _) = insert_manual_request(
        &db,
        tenant_id,
        principal_id,
        resource_id,
        warn_snapshot,
        "active",
    )
    .await;

    let effect = crate::protection::evaluate(&db, tenant_id, resource_id, "operations:plan")
        .await
        .expect("evaluate deny-overrides-warning");
    assert_eq!(effect.effect, "deny");
    let verify_effect: String = db
        .query_one_raw(statement(
            "SELECT protection_effective_decision($1,$2,'operations:apply') AS effect",
            vec![tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("evaluate Apply policy")
        .expect("Apply decision exists")
        .try_get("", "effect")
        .expect("decode Apply decision");
    assert_eq!(verify_effect, "deny");
    let unknown_action: String = db
        .query_one_raw(statement(
            "SELECT protection_effective_decision($1,$2,'unregistered:mutation') AS effect",
            vec![tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("evaluate unknown action")
        .expect("unknown action decision exists")
        .try_get("", "effect")
        .expect("decode unknown action decision");
    assert_eq!(unknown_action, "deny");

    // An old Core path cannot bypass an active Request by inserting a Run.
    let old_core_apply = db
        .execute_raw(statement(
            "INSERT INTO operation_runs (id,tenant_id,plan_id,phase,started_by_principal_id) VALUES ($1,$2,$3,'apply',$4)",
            vec![Uuid::new_v4().into(), tenant_id.into(), plan_id.into(), principal_id.into()],
        ))
        .await;
    assert!(
        old_core_apply.is_err(),
        "DB Apply barrier must reject old Core Run insert"
    );

    // Race order A: Protection owns the Resource gate first. An old-Core
    // Operation Run insertion must block until the Request commits, then fail
    // its database Effective Protection guard.
    let protection_first_resource = Uuid::new_v4();
    db.execute_raw(statement(
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','Protection first race')",
        vec![protection_first_resource.into(), tenant_id.into()],
    ))
    .await
    .expect("insert Protection-first race Resource");
    let protection_first_plan =
        insert_operation_plan_for_resource(&db, tenant_id, principal_id, protection_first_resource)
            .await;
    let protection_tx = db
        .begin()
        .await
        .expect("begin Protection-first transaction");
    lock_resource(&protection_tx, tenant_id, protection_first_resource).await;
    let protection_first_source = Uuid::new_v4();
    let protection_first_owner = Uuid::new_v4();
    let protection_first_request = Uuid::new_v4();
    protection_tx
        .execute_raw(statement(
            "INSERT INTO manual_protection_sources (id,tenant_id,created_by_principal_id,reason) VALUES ($1,$2,$3,'Protection wins Resource lock')",
            vec![protection_first_source.into(), tenant_id.into(), principal_id.into()],
        ))
        .await
        .expect("insert Protection-first Manual Source");
    protection_tx
        .execute_raw(statement(
            "INSERT INTO protection_request_owners (id,tenant_id,protection_request_id,owner_kind,manual_protection_source_id) VALUES ($1,$2,$3,'manual',$4)",
            vec![protection_first_owner.into(), tenant_id.into(), protection_first_request.into(), protection_first_source.into()],
        ))
        .await
        .expect("insert Protection-first Owner");
    protection_tx
        .execute_raw(statement(
            "INSERT INTO protection_requests (id,tenant_id,resource_id,protection_owner_id,protection_kind,policy_key,policy_version,policy_snapshot,reason,created_by_principal_id,status) VALUES ($1,$2,$3,$4,'human_work','protection.default',1,$5,'Protection wins Resource lock',$6,'active')",
            vec![protection_first_request.into(), tenant_id.into(), protection_first_resource.into(), protection_first_owner.into(), default_snapshot.clone().into(), principal_id.into()],
        ))
        .await
        .expect("insert Protection-first Request");
    let (apply_started_tx, apply_started_rx) = tokio::sync::oneshot::channel();
    let apply_db = db.clone();
    let apply_run_id = Uuid::new_v4();
    let mut blocked_apply = tokio::spawn(async move {
        let _ = apply_started_tx.send(());
        apply_db
            .execute_raw(statement(
                "INSERT INTO operation_runs (id,tenant_id,plan_id,phase,started_by_principal_id) VALUES ($1,$2,$3,'apply',$4)",
                vec![apply_run_id.into(), tenant_id.into(), protection_first_plan.into(), principal_id.into()],
            ))
            .await
    });
    apply_started_rx
        .await
        .expect("Apply attempt started while Protection holds the Resource gate");
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(150), &mut blocked_apply)
            .await
            .is_err(),
        "Apply must wait for the in-flight Protection transaction"
    );
    protection_tx
        .commit()
        .await
        .expect("commit Protection-first Request");
    let blocked_apply_result =
        tokio::time::timeout(std::time::Duration::from_secs(5), blocked_apply)
            .await
            .expect("Apply unblocks after Protection commit")
            .expect("Apply task completes");
    assert!(
        blocked_apply_result.is_err(),
        "Apply must re-read the committed Request and be denied"
    );

    // Race order B: an Apply Run and its durable Resource lease commit first.
    // A concurrent Manual Protection create waits for the Resource gate,
    // then sees the active Operation lease and returns Conflict.
    let apply_first_resource = Uuid::new_v4();
    db.execute_raw(statement(
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','Apply first race')",
        vec![apply_first_resource.into(), tenant_id.into()],
    ))
    .await
    .expect("insert Apply-first race Resource");
    let apply_first_plan =
        insert_operation_plan_for_resource(&db, tenant_id, principal_id, apply_first_resource)
            .await;
    let apply_first_tx = db.begin().await.expect("begin Apply-first transaction");
    lock_resource(&apply_first_tx, tenant_id, apply_first_resource).await;
    let apply_first_run = Uuid::new_v4();
    apply_first_tx
        .execute_raw(statement(
            "INSERT INTO operation_runs (id,tenant_id,plan_id,phase,started_by_principal_id) VALUES ($1,$2,$3,'apply',$4)",
            vec![apply_first_run.into(), tenant_id.into(), apply_first_plan.into(), principal_id.into()],
        ))
        .await
        .expect("insert allowed Apply Run while holding Resource gate");
    apply_first_tx
        .execute_raw(statement(
            "INSERT INTO operation_resource_locks (tenant_id,resource_id,plan_id,run_id,acquired_at,lease_expires_at) VALUES ($1,$2,$3,$4,clock_timestamp(),clock_timestamp()+interval '15 minutes')",
            vec![tenant_id.into(), apply_first_resource.into(), apply_first_plan.into(), apply_first_run.into()],
        ))
        .await
        .expect("persist Apply Resource lease");
    let (protect_started_tx, protect_started_rx) = tokio::sync::oneshot::channel();
    let protect_db = db.clone();
    let mut blocked_protection = tokio::spawn(async move {
        let _ = protect_started_tx.send(());
        crate::operations::create_protection(
            &protect_db,
            tenant_id,
            principal_id,
            crate::operations::CreateProtection {
                resource_id: apply_first_resource,
                protection_kind: "human_work".into(),
                reason: "waits for Apply Resource lease".into(),
                details: None,
                expires_at: None,
            },
        )
        .await
    });
    protect_started_rx
        .await
        .expect("Protection create started while Apply holds the Resource gate");
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_millis(150),
            &mut blocked_protection
        )
        .await
        .is_err(),
        "Protection create must wait for the in-flight Apply transaction"
    );
    apply_first_tx
        .commit()
        .await
        .expect("commit Apply Run and Resource lease");
    let blocked_protection_result =
        tokio::time::timeout(std::time::Duration::from_secs(5), blocked_protection)
            .await
            .expect("Protection create unblocks after Apply commit")
            .expect("Protection create task completes");
    assert!(
        matches!(
            blocked_protection_result,
            Err(crate::operations::OperationsError::Conflict(_))
        ),
        "Protection create must detect the committed Operation Resource lease"
    );
    let legacy_insert_during_apply = db
        .execute_raw(statement(
            "INSERT INTO resource_protections (id,tenant_id,resource_id,protection_kind,reason,started_by_principal_id) VALUES ($1,$2,$3,'human_work','legacy Core must wait for active Operation',$4)",
            vec![Uuid::new_v4().into(), tenant_id.into(), apply_first_resource.into(), principal_id.into()],
        ))
        .await;
    assert!(
        legacy_insert_during_apply.is_err(),
        "legacy Core Protection INSERT must be rejected while a live Operation lease holds the Resource"
    );

    // Releasing the only Deny contributor leaves the warning contributor.
    db.execute_raw(statement(
        "UPDATE protection_requests SET status='released',released_by_principal_id=$3,released_at=clock_timestamp(),release_reason='test release',version=version+1 WHERE tenant_id=$1 AND id=$2",
        vec![tenant_id.into(), deny_request_id.into(), principal_id.into()],
    ))
    .await
    .expect("release Deny Request");
    let warn_only: String = db
        .query_one_raw(statement(
            "SELECT protection_effective_decision($1,$2,'operations:plan') AS effect",
            vec![tenant_id.into(), resource_id.into()],
        ))
        .await
        .expect("evaluate warning-only policy")
        .expect("warning-only decision exists")
        .try_get("", "effect")
        .expect("decode warning-only decision");
    assert_eq!(warn_only, "warn");

    // One WorkPlan receives one typed Owner / Request per Resource. Owner
    // lifecycle release must not release a sibling, and the generic manual
    // endpoint must reject either WorkPlan-owned Request.
    let second_resource_id = Uuid::new_v4();
    db.execute_raw(statement(
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','Second Protection target')",
        vec![second_resource_id.into(), tenant_id.into()],
    ))
    .await
    .expect("insert second Resource");
    let work_plan_id = Uuid::new_v4();
    db.execute_raw(statement(
        "INSERT INTO work_plans (id,tenant_id,title,created_by_principal_id) VALUES ($1,$2,'Protection integration WorkPlan',$3)",
        vec![work_plan_id.into(), tenant_id.into(), principal_id.into()],
    ))
    .await
    .expect("insert WorkPlan fixture");
    for target_resource_id in [resource_id, second_resource_id] {
        db.execute_raw(statement(
            "INSERT INTO work_plan_resource_targets (tenant_id,work_plan_id,resource_id,created_by_principal_id) VALUES ($1,$2,$3,$4)",
            vec![tenant_id.into(), work_plan_id.into(), target_resource_id.into(), principal_id.into()],
        ))
        .await
        .expect("insert WorkPlan Resource target");
    }
    let context = AuthContext {
        principal_id,
        tenant_id,
        kind: "user".into(),
        is_system_admin: false,
        session_id: Uuid::new_v4(),
    };
    let first_pending = crate::workplans::create_work_plan_protection_request(
        &db,
        &context,
        work_plan_id,
        crate::workplans::CreateWorkPlanProtectionRequest {
            expected_version: 1,
            resource_id,
            protection_kind: "human_work".into(),
            reason: "first WorkPlan target".into(),
            details: None,
            expires_at: None,
        },
    )
    .await;
    let first_pending = first_pending.expect("create first WorkPlan-owned pending Request");
    assert_eq!(first_pending.status, "pending_activation");
    let second_pending = crate::workplans::create_work_plan_protection_request(
        &db,
        &context,
        work_plan_id,
        crate::workplans::CreateWorkPlanProtectionRequest {
            expected_version: 2,
            resource_id: second_resource_id,
            protection_kind: "human_work".into(),
            reason: "second WorkPlan target".into(),
            details: None,
            expires_at: None,
        },
    )
    .await;
    let second_pending = second_pending.expect("create second WorkPlan-owned pending Request");
    assert_eq!(second_pending.status, "pending_activation");
    let first_active = crate::workplans::activate_work_plan_protection_request(
        &db,
        &context,
        work_plan_id,
        first_pending.id,
        crate::workplans::WorkPlanProtectionCommand {
            expected_version: 3,
            expected_request_version: 1,
            reason: None,
        },
    )
    .await
    .expect("explicitly activate first WorkPlan-owned Request");
    assert_eq!(first_active.status, "active");
    let second_active = crate::workplans::activate_work_plan_protection_request(
        &db,
        &context,
        work_plan_id,
        second_pending.id,
        crate::workplans::WorkPlanProtectionCommand {
            expected_version: 4,
            expected_request_version: 1,
            reason: None,
        },
    )
    .await
    .expect("explicitly activate second WorkPlan-owned Request");
    assert_eq!(second_active.status, "active");
    let first_work_plan_request = first_active.id;
    let second_work_plan_request = second_active.id;
    let owner_count = db
        .query_one_raw(statement(
            "SELECT count(*)::bigint AS count FROM protection_request_owners WHERE tenant_id=$1 AND owner_kind='work_plan' AND work_plan_id=$2",
            vec![tenant_id.into(), work_plan_id.into()],
        ))
        .await
        .expect("count WorkPlan Owner rows")
        .expect("Owner count row exists")
        .try_get::<i64>("", "count")
        .expect("decode WorkPlan Owner count");
    assert_eq!(owner_count, 2, "each Resource needs a distinct Owner row");

    let generic_release = crate::operations::release_protection(
        &db,
        tenant_id,
        principal_id,
        second_work_plan_request,
    )
    .await;
    assert!(
        matches!(
            generic_release,
            Err(crate::operations::OperationsError::Conflict(_))
        ),
        "generic Protection DELETE cannot release a WorkPlan owner"
    );

    let first_released = crate::workplans::release_work_plan_protection_request(
        &db,
        &context,
        work_plan_id,
        first_work_plan_request,
        crate::workplans::WorkPlanProtectionCommand {
            expected_version: 5,
            expected_request_version: 2,
            reason: Some("release only the first target".into()),
        },
    )
    .await
    .expect("owner-scoped release of first Resource");
    assert_eq!(first_released.status, "released");
    let sibling_status: String = db
        .query_one_raw(statement(
            "SELECT status FROM protection_requests WHERE tenant_id=$1 AND id=$2",
            vec![tenant_id.into(), second_work_plan_request.into()],
        ))
        .await
        .expect("read sibling Request")
        .expect("sibling Request exists")
        .try_get("", "status")
        .expect("decode sibling Request status");
    assert_eq!(
        sibling_status, "active",
        "releasing one owner leaves its sibling active"
    );
    let second_released = crate::workplans::release_work_plan_protection_request(
        &db,
        &context,
        work_plan_id,
        second_work_plan_request,
        crate::workplans::WorkPlanProtectionCommand {
            expected_version: 6,
            expected_request_version: 2,
            reason: Some("release second target".into()),
        },
    )
    .await
    .expect("owner-scoped release of second Resource");
    assert_eq!(second_released.status, "released");

    let work_plan_expiry_resource = Uuid::new_v4();
    db.execute_raw(statement(
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','WorkPlan expiry target')",
        vec![work_plan_expiry_resource.into(), tenant_id.into()],
    ))
    .await
    .expect("insert WorkPlan expiry Resource");
    db.execute_raw(statement(
        "INSERT INTO work_plan_resource_targets (tenant_id,work_plan_id,resource_id,created_by_principal_id) VALUES ($1,$2,$3,$4)",
        vec![tenant_id.into(), work_plan_id.into(), work_plan_expiry_resource.into(), principal_id.into()],
    ))
    .await
    .expect("add WorkPlan expiry target");
    let expiring_work_plan_request = crate::workplans::create_work_plan_protection_request(
        &db,
        &context,
        work_plan_id,
        crate::workplans::CreateWorkPlanProtectionRequest {
            expected_version: 7,
            resource_id: work_plan_expiry_resource,
            protection_kind: "human_work".into(),
            reason: "WorkPlan expiry event fixture".into(),
            details: None,
            expires_at: Some(chrono::Utc::now() + chrono::Duration::seconds(2)),
        },
    )
    .await
    .expect("create expiring WorkPlan-owned Request");
    let expiring_work_plan_request = crate::workplans::activate_work_plan_protection_request(
        &db,
        &context,
        work_plan_id,
        expiring_work_plan_request.id,
        crate::workplans::WorkPlanProtectionCommand {
            expected_version: 8,
            expected_request_version: 1,
            reason: None,
        },
    )
    .await
    .expect("activate expiring WorkPlan-owned Request");
    tokio::time::sleep(std::time::Duration::from_millis(2200)).await;
    let work_plan_expiry_tx = db.begin().await.expect("begin WorkPlan expiry transaction");
    lock_resource(&work_plan_expiry_tx, tenant_id, work_plan_expiry_resource).await;
    let work_plan_expired_count = crate::protection::expire_due_for_resources(
        &work_plan_expiry_tx,
        tenant_id,
        &[work_plan_expiry_resource],
    )
    .await
    .expect("expire WorkPlan Request");
    work_plan_expiry_tx
        .commit()
        .await
        .expect("commit WorkPlan Request expiry");
    assert_eq!(work_plan_expired_count, 1);
    let work_plan_expiry_status =
        crate::protection::get_request(&db, tenant_id, expiring_work_plan_request.id)
            .await
            .expect("get expired WorkPlan Request")
            .expect("expired WorkPlan Request remains in history");
    assert_eq!(work_plan_expiry_status.status, "expired");
    let work_plan_expiry_event: i64 = db
        .query_one_raw(statement(
            "SELECT count(*)::bigint AS count FROM work_plan_events WHERE tenant_id=$1 AND work_plan_id=$2 AND object_kind='protection_request' AND object_id=$3 AND event_type='protection_request_expired'",
            vec![tenant_id.into(), work_plan_id.into(), expiring_work_plan_request.id.into()],
        ))
        .await
        .expect("query WorkPlan expiry history")
        .expect("WorkPlan expiry event count exists")
        .try_get("", "count")
        .expect("decode WorkPlan expiry event count");
    assert_eq!(
        work_plan_expiry_event, 1,
        "WorkPlan-owned expiry appends one timeline event"
    );

    // An expired Request stops affecting decisions immediately using
    // PostgreSQL time, before the background expiry sweeper updates its state.
    let expiry_resource_id = Uuid::new_v4();
    db.execute_raw(statement(
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','Expiry integration target')",
        vec![expiry_resource_id.into(), tenant_id.into()],
    ))
    .await
    .expect("insert expiry Resource");
    let expiry_request = crate::operations::create_protection(
        &db,
        tenant_id,
        principal_id,
        crate::operations::CreateProtection {
            resource_id: expiry_resource_id,
            protection_kind: "human_work".into(),
            reason: "expiry integration fixture".into(),
            details: None,
            expires_at: Some(chrono::Utc::now() + chrono::Duration::seconds(2)),
        },
    )
    .await
    .expect("create expiring Manual Request");
    let before_expiry =
        crate::protection::evaluate(&db, tenant_id, expiry_resource_id, "operations:apply")
            .await
            .expect("evaluate active expiring Request");
    assert_eq!(before_expiry.effect, "deny");
    tokio::time::sleep(std::time::Duration::from_millis(2200)).await;
    let after_expiry_before_sweep =
        crate::protection::evaluate(&db, tenant_id, expiry_resource_id, "operations:apply")
            .await
            .expect("evaluate already-expired Request before sweep");
    assert_eq!(after_expiry_before_sweep.effect, "allow");
    let expiry_tx = db.begin().await.expect("begin expiry sweep transaction");
    expiry_tx
        .query_one_raw(statement(
            "SELECT id FROM resources WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
            vec![tenant_id.into(), expiry_resource_id.into()],
        ))
        .await
        .expect("lock expiry Resource")
        .expect("expiry Resource exists");
    let expired_count =
        crate::protection::expire_due_for_resources(&expiry_tx, tenant_id, &[expiry_resource_id])
            .await
            .expect("expire due Protection Request");
    expiry_tx.commit().await.expect("commit expiry sweep");
    assert_eq!(expired_count, 1);
    let expiry_status = crate::protection::get_request(&db, tenant_id, expiry_request.id)
        .await
        .expect("load expired Request")
        .expect("expired Request remains in history");
    assert_eq!(expiry_status.status, "expired");

    // The old Core ingress must create a Manual Owner and preserve legacy IDs
    // and timestamps. Multiple independent rows can share one Resource.
    let legacy_id = Uuid::new_v4();
    let legacy_created_at = chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
        .expect("parse fixture timestamp")
        .with_timezone(&chrono::Utc);
    let legacy_started_at = legacy_created_at + chrono::Duration::minutes(5);
    db.execute_raw(statement(
        "INSERT INTO resource_protections (id,tenant_id,resource_id,protection_kind,reason,started_by_principal_id,started_at,created_at) VALUES ($1,$2,$3,'maintenance','legacy fixture',$4,$5,$6)",
        vec![legacy_id.into(), tenant_id.into(), resource_id.into(), principal_id.into(), legacy_started_at.into(), legacy_created_at.into()],
    ))
    .await
    .expect("insert legacy Protection through compatibility ingress");
    let imported_row = db
        .query_one_raw(statement(
            "SELECT o.owner_kind,r.created_at,r.effective_from,r.status FROM protection_requests r JOIN protection_request_owners o ON o.tenant_id=r.tenant_id AND o.id=r.protection_owner_id WHERE r.tenant_id=$1 AND r.id=$2",
            vec![tenant_id.into(), legacy_id.into()],
        ))
        .await
        .expect("read imported Protection")
        .expect("legacy row was imported");
    let imported = LegacyRequestRow::from_query_result(&imported_row, "")
        .expect("decode imported Protection row");
    assert_eq!(
        imported.owner_kind, "manual",
        "legacy kind must not infer ownership"
    );
    assert_eq!(imported.created_at, legacy_created_at);
    assert_eq!(imported.effective_from, legacy_started_at);
    assert_eq!(imported.status, "active");

    // A legacy DELETE/release path is synchronized into the canonical Request.
    db.execute_raw(statement(
        "UPDATE resource_protections SET released_by_principal_id=$3,released_at=clock_timestamp(),release_kind='manual' WHERE tenant_id=$1 AND id=$2",
        vec![tenant_id.into(), legacy_id.into(), principal_id.into()],
    ))
    .await
    .expect("release legacy Protection");
    let legacy_released = db
        .query_one_raw(statement(
            "SELECT status AS effect FROM protection_requests WHERE tenant_id=$1 AND id=$2",
            vec![tenant_id.into(), legacy_id.into()],
        ))
        .await
        .expect("read synchronized legacy release")
        .expect("legacy Request remains in history");
    let legacy_released_status: String = legacy_released
        .try_get("", "effect")
        .expect("read synchronized legacy release status");
    assert_eq!(legacy_released_status, "released");

    // Pending activation is rejected once its policy version is no longer current.
    let (pending_id, _, _) = insert_manual_request(
        &db,
        tenant_id,
        principal_id,
        resource_id,
        default_snapshot.clone(),
        "pending_activation",
    )
    .await;
    db.execute_raw(statement(
        "UPDATE protection_policy_templates SET is_current=false WHERE policy_key='protection.default' AND is_current",
        vec![],
    ))
    .await
    .expect("retire old policy version");
    db.execute_raw(statement(
        "INSERT INTO protection_policy_templates (policy_key,version,policy_snapshot,is_current) SELECT 'protection.default',max(version)+1,$1,true FROM protection_policy_templates WHERE policy_key='protection.default'",
        vec![default_snapshot.into()],
    ))
    .await
    .expect("install new policy version");
    let stale_activation = db
        .execute_raw(statement(
            "UPDATE protection_requests SET status='active',effective_from=clock_timestamp(),version=version+1 WHERE tenant_id=$1 AND id=$2",
            vec![tenant_id.into(), pending_id.into()],
        ))
        .await;
    assert!(
        stale_activation.is_err(),
        "stale Pending Request cannot activate"
    );

    // Ensure every test-owned Request ID is distinct and retained. A warning
    // contributor remains after the first Deny Request was released.
    assert_ne!(warn_request_id, deny_request_id);

    let refused_down = Migrator::down(&db, Some(1)).await;
    assert!(
        refused_down.is_err(),
        "Down must refuse while unrepresentable owner / pending Request data exists"
    );
    assert!(
        db.query_one_raw(statement(
            "SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='protection_requests'",
            vec![],
        ))
        .await
        .expect("inspect schema after refused Down")
        .is_some(),
        "a refused Down must leave the Protection schema intact"
    );
}

#[tokio::test]
#[ignore = "requires a separate disposable PostgreSQL database via MARRON_TEST_DATABASE_URL"]
async fn phase3_protection_empty_down_up_is_reversible() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a separate empty disposable PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(2)
        .min_connections(1)
        .connect_timeout(std::time::Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect clean Down / Up PostgreSQL database");
    Migrator::up(&db, None).await.expect("apply all migrations");
    Migrator::down(&db, Some(1))
        .await
        .expect("empty Protection schema must safely roll back");
    assert!(
        db.query_one_raw(statement(
            "SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='protection_requests'",
            vec![],
        ))
        .await
        .expect("inspect schema after Down")
        .is_none(),
        "Down must remove the empty Protection schema"
    );
    assert!(
        db.query_one_raw(statement(
            "SELECT 1 FROM pg_indexes WHERE schemaname=current_schema() AND indexname='resource_protections_one_active_per_resource_idx'",
            vec![],
        ))
        .await
        .expect("inspect legacy unique index after Down")
        .is_some(),
        "Down must restore the legacy single-owner index"
    );
    Migrator::up(&db, None)
        .await
        .expect("empty Protection schema must be safely reapplied");
    assert!(
        db.query_one_raw(statement(
            "SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='protection_requests'",
            vec![],
        ))
        .await
        .expect("inspect schema after re-Up")
        .is_some(),
        "Up must recreate Protection schema after a clean Down"
    );
}

#[tokio::test]
#[ignore = "requires a separate disposable PostgreSQL database via MARRON_TEST_DATABASE_URL"]
async fn phase3_protection_upgrade_refuses_overlapping_legacy_operation() {
    let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
        .expect("set MARRON_TEST_DATABASE_URL to a separate empty disposable PostgreSQL database");
    let mut options = ConnectOptions::new(database_url);
    options
        .max_connections(2)
        .min_connections(1)
        .connect_timeout(std::time::Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options)
        .await
        .expect("connect legacy upgrade-barrier PostgreSQL database");
    Migrator::up(&db, Some(18))
        .await
        .expect("apply all migrations before Protection 0019");

    let tenant_id = Uuid::new_v4();
    let principal_id = Uuid::new_v4();
    let resource_id = Uuid::new_v4();
    let plan_id = Uuid::new_v4();
    let run_id = Uuid::new_v4();
    let protection_id = Uuid::new_v4();
    db.execute_raw(statement(
        "INSERT INTO tenants (id,slug,name) VALUES ($1,$2,'Legacy Upgrade Barrier')",
        vec![
            tenant_id.into(),
            format!("upgrade-{}", tenant_id.simple()).into(),
        ],
    ))
    .await
    .expect("insert barrier-test Tenant");
    db.execute_raw(statement(
        "INSERT INTO principals (id,tenant_id,kind) VALUES ($1,$2,'user')",
        vec![principal_id.into(), tenant_id.into()],
    ))
    .await
    .expect("insert barrier-test Principal");
    db.execute_raw(statement(
        "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','Legacy upgrade target')",
        vec![resource_id.into(), tenant_id.into()],
    ))
    .await
    .expect("insert barrier-test Resource");
    db.execute_raw(statement(
        "INSERT INTO operation_plans (id,tenant_id,title,operation,adapter_id,requested_by_principal_id,desired_state) VALUES ($1,$2,'Legacy in-flight Plan','device.update','test-adapter',$3,'{}'::jsonb)",
        vec![plan_id.into(), tenant_id.into(), principal_id.into()],
    ))
    .await
    .expect("insert barrier-test Plan");
    db.execute_raw(statement(
        "INSERT INTO operation_plan_resources (tenant_id,plan_id,resource_id) VALUES ($1,$2,$3)",
        vec![tenant_id.into(), plan_id.into(), resource_id.into()],
    ))
    .await
    .expect("attach barrier-test Resource");
    db.execute_raw(statement(
        "INSERT INTO resource_protections (id,tenant_id,resource_id,protection_kind,reason,started_by_principal_id) VALUES ($1,$2,$3,'human_work','legacy active Protection',$4)",
        vec![protection_id.into(), tenant_id.into(), resource_id.into(), principal_id.into()],
    ))
    .await
    .expect("insert legacy active Protection");
    db.execute_raw(statement(
        "INSERT INTO operation_runs (id,tenant_id,plan_id,phase,started_by_principal_id) VALUES ($1,$2,$3,'apply',$4)",
        vec![run_id.into(), tenant_id.into(), plan_id.into(), principal_id.into()],
    ))
    .await
    .expect("insert legacy in-flight Apply Run");
    db.execute_raw(statement(
        "INSERT INTO operation_resource_locks (tenant_id,resource_id,plan_id,run_id,acquired_at,lease_expires_at) VALUES ($1,$2,$3,$4,clock_timestamp(),clock_timestamp()+interval '15 minutes')",
        vec![tenant_id.into(), resource_id.into(), plan_id.into(), run_id.into()],
    ))
    .await
    .expect("insert legacy in-flight Operation lease");

    let upgrade = Migrator::up(&db, None).await;
    assert!(
        upgrade.is_err(),
        "Protection migration must refuse an overlapping legacy Protection / Apply lease"
    );
    assert!(
        db.query_one_raw(statement(
            "SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='protection_requests'",
            vec![],
        ))
        .await
        .expect("inspect schema after refused upgrade")
        .is_none(),
        "a refused upgrade must not leave a partial Protection schema"
    );
    assert!(
        db.query_one_raw(statement(
            "SELECT 1 FROM resource_protections WHERE tenant_id=$1 AND id=$2",
            vec![tenant_id.into(), protection_id.into()],
        ))
        .await
        .expect("inspect legacy Protection after refused upgrade")
        .is_some(),
        "a refused upgrade must retain the legacy Protection row"
    );
}
