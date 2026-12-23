//! PostgreSQL integration coverage for Phase 3.3-C typed MTU Plan mapping.

#[cfg(test)]
mod tests {
    use std::time::Duration;
    use std::{
        collections::BTreeMap,
        process::{Command, Stdio},
    };

    use async_trait::async_trait;
    use chrono::Utc;
    use sea_orm::{
        ConnectOptions, ConnectionTrait, Database, DatabaseBackend, DatabaseConnection,
        EntityTrait, Statement, TransactionTrait,
    };
    use sea_orm_migration::MigratorTrait;
    use serde_json::json;
    use uuid::Uuid;

    use crate::{
        adapters,
        entities::discovery_authorization,
        migration::Migrator,
        operations::{self, adapter::*},
        reconciliation::{self, ReconciliationState},
        reconciliation_plan::{self, ReconciliationPlanError},
    };

    struct Fixture {
        db: DatabaseConnection,
        peer_db: DatabaseConnection,
        scoped_database_url: String,
        tenant_id: Uuid,
        principal_id: Uuid,
        approver_id: Uuid,
        resource_id: Uuid,
        authorization_id: Uuid,
        interface_id: Uuid,
        reconciliation_id: Uuid,
    }

    struct PreviewOnlyBridge;

    #[async_trait]
    impl OperationsAdapterBridge for PreviewOnlyBridge {
        async fn get_capabilities(
            &self,
            _tenant_id: Uuid,
            adapter_id: &str,
            _resource_ids: &[Uuid],
            _authorization_ids: &BTreeMap<Uuid, Uuid>,
            _authorization_targets: &BTreeMap<Uuid, serde_json::Value>,
            _target: &serde_json::Value,
        ) -> Result<CapabilityReport, AdapterError> {
            Ok(CapabilityReport {
                adapter_id: adapter_id.to_owned(),
                capabilities: vec!["config.validate".into()],
            })
        }

        async fn get_state(
            &self,
            _tenant_id: Uuid,
            _adapter_id: &str,
            _resource_id: Uuid,
            _authorization_ids: &BTreeMap<Uuid, Uuid>,
            _authorization_targets: &BTreeMap<Uuid, serde_json::Value>,
            _target: &serde_json::Value,
        ) -> Result<serde_json::Value, AdapterError> {
            Ok(serde_json::json!({"network":{"mtu":9000}}))
        }

        async fn plan(&self, request: AdapterPlanRequest) -> Result<AdapterPlan, AdapterError> {
            let resource_id = *request
                .resource_ids
                .first()
                .ok_or_else(|| AdapterError::Failed("test Preview requires one Resource".into()))?;
            Ok(AdapterPlan {
                required_capabilities: vec!["config.validate".into()],
                steps: vec![AdapterPlanStep {
                    resource_id: Some(resource_id),
                    capability: "config.validate".into(),
                    action: request.operation,
                    description: "Validate the typed Linux MTU change".into(),
                    before_state: Some(serde_json::json!({"mtu":9000})),
                    desired_state: request.desired_state,
                    rollback_supported: false,
                    management_connection_risk: false,
                }],
                impact: vec![serde_json::json!({"resource_id":resource_id,"kind":"interface_mtu"})],
                validation: vec![ValidationResult {
                    severity: "info".into(),
                    code: "typed_mtu_preview".into(),
                    message: "MTU payload validated".into(),
                    passed: true,
                }],
                preconditions: serde_json::json!({"safe_preview_only":true}),
                backup_supported: false,
                rollback_supported: false,
                management_connection_risk: false,
                risk_level: "normal".into(),
            })
        }

        async fn backup_config(
            &self,
            _request: &AdapterExecutionRequest,
        ) -> Result<BackupReport, AdapterError> {
            Err(AdapterError::Unavailable("Preview-only test bridge".into()))
        }

        async fn apply(
            &self,
            _request: &AdapterExecutionRequest,
        ) -> Result<AdapterExecutionReport, AdapterError> {
            Err(AdapterError::Unavailable(
                "Apply is forbidden in this test".into(),
            ))
        }

        async fn verify(
            &self,
            _request: &AdapterExecutionRequest,
        ) -> Result<AdapterVerifyReport, AdapterError> {
            Err(AdapterError::Unavailable(
                "Verify is forbidden in this test".into(),
            ))
        }

        async fn rollback(
            &self,
            _request: &AdapterExecutionRequest,
        ) -> Result<AdapterExecutionReport, AdapterError> {
            Err(AdapterError::Unavailable(
                "Rollback is forbidden in this test".into(),
            ))
        }
    }

    async fn connect(url: &str, max_connections: u32) -> DatabaseConnection {
        let mut options = ConnectOptions::new(url.to_owned());
        options
            .max_connections(max_connections)
            .min_connections(1)
            .connect_timeout(Duration::from_secs(5))
            .sqlx_logging(false);
        Database::connect(options)
            .await
            .expect("connect disposable PostgreSQL")
    }

    async fn fixture(desired_mtu: i64, observed_mtu: i64, alias_mtu: i64) -> Fixture {
        let url = std::env::var("MARRON_TEST_DATABASE_URL")
            .expect("set MARRON_TEST_DATABASE_URL to a disposable PostgreSQL database");
        let schema = format!("reconciliation_plan_{}", Uuid::new_v4().simple());
        let bootstrap = connect(&url, 1).await;
        bootstrap
            .execute_unprepared(&format!("CREATE SCHEMA {schema}"))
            .await
            .expect("create isolated Phase 3.3-C schema");
        let separator = if url.contains('?') { '&' } else { '?' };
        let scoped_url = format!("{url}{separator}options=-c%20search_path%3D{schema}%2Cpublic");
        let db = connect(&scoped_url, 5).await;
        // A separate connection pool models another Core sharing the same
        // PostgreSQL Plan / Approval rows.
        let peer_db = connect(&scoped_url, 5).await;
        Migrator::up(&db, None)
            .await
            .expect("apply all Marron migrations");

        let now = Utc::now();
        let tenant_id = Uuid::new_v4();
        let principal_id = Uuid::new_v4();
        let approver_id = Uuid::new_v4();
        let resource_id = Uuid::new_v4();
        let source_id = Uuid::new_v4();
        let authorization_id = Uuid::new_v4();
        let desired_state_id = Uuid::new_v4();
        let observation_id = Uuid::new_v4();
        let snapshot_id = Uuid::new_v4();
        let drift_id = Uuid::new_v4();
        let request_id = Uuid::new_v4();
        let interface_id = Uuid::new_v4();
        let other_interface_id = Uuid::new_v4();
        let desired_state = json!({"network":{"mtu":desired_mtu}});
        let normalized = json!({
            "interfaces":[
                {"name":"eth0","mtu":observed_mtu},
                {"name":"eth1","mtu":1500}
            ],
            "network":{"mtu":alias_mtu}
        });

        for (sql, values) in [
            (
                "INSERT INTO tenants (id,slug,name) VALUES ($1,$2,'Phase 3.3-C integration')",
                vec![tenant_id.into(), format!("reconciliation-plan-{}", tenant_id.simple()).into()],
            ),
            (
                "INSERT INTO principals (id,tenant_id,kind,is_system_admin) VALUES ($1,$2,'user',true)",
                vec![principal_id.into(), tenant_id.into()],
            ),
            (
                "INSERT INTO local_users (principal_id,username,password_hash) VALUES ($1,$2,'test-only-password-hash')",
                vec![principal_id.into(), format!("requester-{}", principal_id.simple()).into()],
            ),
            (
                "INSERT INTO principals (id,tenant_id,kind,is_system_admin) VALUES ($1,$2,'user',false)",
                vec![approver_id.into(), tenant_id.into()],
            ),
            (
                "INSERT INTO local_users (principal_id,username,password_hash) VALUES ($1,$2,'test-only-password-hash')",
                vec![approver_id.into(), format!("approver-{}", approver_id.simple()).into()],
            ),
            (
                "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','typed-mtu-fixture')",
                vec![resource_id.into(), tenant_id.into()],
            ),
            (
                "INSERT INTO policy_rules (id,tenant_id,principal_id,resource_id,action,effect) VALUES ($1,$2,$3,$4,'operations:approve','allow')",
                vec![Uuid::new_v4().into(), tenant_id.into(), approver_id.into(), resource_id.into()],
            ),
            (
                "INSERT INTO discovery_sources (id,tenant_id,name,driver,created_by_principal_id) VALUES ($1,$2,'typed-mtu-fixture','test',$3)",
                vec![source_id.into(), tenant_id.into(), principal_id.into()],
            ),
            (
                "INSERT INTO discovery_authorizations (id,tenant_id,source_id,resource_id,adapter_id,protocols,capabilities,target,read_allowed,config_change_allowed,enabled,created_by_principal_id) VALUES ($1,$2,$3,$4,'linux-native','[\"ssh\"]'::jsonb,'[\"network.read\",\"network.mtu.write\"]'::jsonb,$5::jsonb,true,true,true,$6)",
                vec![
                    authorization_id.into(), tenant_id.into(), source_id.into(), resource_id.into(),
                    json!({"host":"192.0.2.10","interface":"eth0","tenant_id":tenant_id,"resource_id":resource_id}).to_string().into(),
                    principal_id.into(),
                ],
            ),
            (
                "INSERT INTO resource_desired_states (id,tenant_id,resource_id,state,version,updated_by_principal_id,created_at,updated_at) VALUES ($1,$2,$3,$4::jsonb,1,$5,$6,$6)",
                vec![desired_state_id.into(), tenant_id.into(), resource_id.into(), desired_state.to_string().into(), principal_id.into(), now.into()],
            ),
            (
                "INSERT INTO interfaces (id,tenant_id,resource_id,name,interface_type,mtu) VALUES ($1,$2,$3,'eth0','ethernet',1500)",
                vec![interface_id.into(), tenant_id.into(), resource_id.into()],
            ),
            (
                "INSERT INTO interfaces (id,tenant_id,resource_id,name,interface_type,mtu) VALUES ($1,$2,$3,'eth1','ethernet',1500)",
                vec![other_interface_id.into(), tenant_id.into(), resource_id.into()],
            ),
            (
                "INSERT INTO device_observations (id,tenant_id,authorization_id,resource_id,adapter_id,protocol,observed_at,received_at,success,normalized_data) VALUES ($1,$2,$3,$4,'linux-native','ssh',$5,$5,true,$6::jsonb)",
                vec![observation_id.into(), tenant_id.into(), authorization_id.into(), resource_id.into(), now.into(), normalized.to_string().into()],
            ),
            (
                "INSERT INTO device_snapshots (id,tenant_id,resource_id,observation_id,normalized_data,created_at) VALUES ($1,$2,$3,$4,$5::jsonb,$6)",
                vec![snapshot_id.into(), tenant_id.into(), resource_id.into(), observation_id.into(), normalized.to_string().into(), now.into()],
            ),
            (
                "INSERT INTO drift_candidates (id,tenant_id,resource_id,observation_id,snapshot_id,path,desired_value,observed_value,status) VALUES ($1,$2,$3,$4,$5,'/network/mtu',$6::jsonb,$7::jsonb,'plan_requested')",
                vec![drift_id.into(), tenant_id.into(), resource_id.into(), observation_id.into(), snapshot_id.into(), json!(desired_mtu).to_string().into(), json!(observed_mtu).to_string().into()],
            ),
        ] {
            db.execute_raw(Statement::from_sql_and_values(DatabaseBackend::Postgres, sql, values))
                .await.expect("insert typed MTU Plan fixture record");
        }

        let authorization = discovery_authorization::Entity::find_by_id(authorization_id)
            .one(&db)
            .await
            .expect("read fixture Authorization")
            .expect("Authorization exists");
        let payload = json!({
            "drift_candidate_id":drift_id,
            "resource_id":resource_id,
            "observation_id":observation_id,
            "snapshot_id":snapshot_id,
            "path":"/network/mtu",
            "desired_value":desired_mtu,
            "observed_value":observed_mtu,
            "requested_by_principal_id":principal_id,
            "desired_state_id":desired_state_id,
            "desired_state_version":1,
            "desired_state_digest":reconciliation::digest_json(&desired_state).expect("digest Desired State"),
            "discovery_authorization_id":authorization_id,
            "authorization_fingerprint":reconciliation::authorization_fingerprint(&authorization).expect("fingerprint Authorization")
        });
        let fingerprint = reconciliation::request_fingerprint(tenant_id, &payload)
            .expect("fingerprint immutable Device Plan Request");
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO device_plan_requests (id,tenant_id,resource_id,drift_candidate_id,requested_by_principal_id,request_payload,request_fingerprint,status,created_at,updated_at) VALUES ($1,$2,$3,$4,$5,$6::jsonb,$7,'pending',$8,$8)",
            vec![request_id.into(), tenant_id.into(), resource_id.into(), drift_id.into(), principal_id.into(), payload.to_string().into(), fingerprint.into(), now.into()],
        )).await.expect("insert immutable Device Plan Request fixture");
        let reconciliation =
            reconciliation::create_from_device_plan_request(&db, tenant_id, request_id)
                .await
                .expect("create source Reconciliation");

        Fixture {
            db,
            peer_db,
            scoped_database_url: scoped_url,
            tenant_id,
            principal_id,
            approver_id,
            resource_id,
            authorization_id,
            interface_id,
            reconciliation_id: reconciliation.id,
        }
    }

    async fn create_plan(
        fixture: &Fixture,
    ) -> Result<operations::PlanDetails, ReconciliationPlanError> {
        reconciliation_plan::create_typed_mtu_plan(
            &fixture.db,
            &adapters::default_registry(),
            None,
            fixture.tenant_id,
            fixture.principal_id,
            "user",
            true,
            fixture.reconciliation_id,
        )
        .await
    }

    async fn preview_and_approve(fixture: &Fixture) -> (Uuid, String) {
        let typed_plan = create_plan(fixture)
            .await
            .expect("create the bounded typed MTU Plan");
        let preview = operations::preview_plan(
            &fixture.db,
            &PreviewOnlyBridge,
            fixture.tenant_id,
            fixture.principal_id,
            typed_plan.plan.id,
        )
        .await
        .expect("generate the Adapter Preview");
        let digest = preview.plan.plan_digest.clone().expect("Preview Digest");
        operations::approve_plan(
            &fixture.db,
            fixture.tenant_id,
            fixture.approver_id,
            typed_plan.plan.id,
            operations::ApprovePlan {
                plan_digest: digest.clone(),
                decision: "approved".into(),
                comment: None,
            },
        )
        .await
        .expect("a different active Principal approves the Preview");
        (typed_plan.plan.id, digest)
    }

    async fn assert_approval_invalidated(fixture: &Fixture, plan_id: Uuid, reason: &str) {
        let details = operations::get_plan(&fixture.db, fixture.tenant_id, plan_id)
            .await
            .expect("read Plan after failed Apply authorization");
        let approval = details
            .approvals
            .iter()
            .find(|approval| approval.approver_principal_id == fixture.approver_id)
            .expect("historical approver record remains available");
        assert!(!approval.currently_valid);
        assert!(approval.invalidated_at.is_some());
        assert_eq!(approval.invalidation_reason.as_deref(), Some(reason));
    }

    async fn assert_approval_not_current_without_invalidation(fixture: &Fixture, plan_id: Uuid) {
        let details = operations::get_plan(&fixture.db, fixture.tenant_id, plan_id)
            .await
            .expect("read Approval currentness after an authority or evidence change");
        let approval = details
            .approvals
            .iter()
            .rev()
            .find(|approval| {
                approval.approver_principal_id == fixture.approver_id
                    && approval.invalidated_at.is_none()
            })
            .expect("the current historical Approval row remains visible");
        assert!(!approval.currently_valid);
        assert!(
            approval.invalidated_at.is_none(),
            "read-only currentness evaluation must not mutate Approval history"
        );
        assert!(
            approval.invalidation_reason.is_none(),
            "read-only currentness evaluation must not fabricate an invalidation reason"
        );
    }

    async fn after_count(db: &DatabaseConnection, sql: &str, tenant_id: Uuid) -> i64 {
        db.query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            sql,
            vec![tenant_id.into()],
        ))
        .await
        .expect("count transactionally persisted records")
        .expect("count query returned a row")
        .try_get_by("count")
        .expect("decode record count")
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_plan_preview_digest_approval_and_refresh_invalidation() {
        let fixture = fixture(1500, 9000, 9000).await;
        let typed_plan = create_plan(&fixture)
            .await
            .expect("create the bounded typed MTU Plan");
        let first = operations::preview_plan(
            &fixture.db,
            &PreviewOnlyBridge,
            fixture.tenant_id,
            fixture.principal_id,
            typed_plan.plan.id,
        )
        .await
        .expect("generate a Reconciliation Preview without external device access");
        assert!(first.plan.approval_required);
        assert_eq!(first.plan.preview_revision, 1);
        let first_preview_id = first.plan.preview_id.expect("Preview identity");
        let first_digest = first.plan.plan_digest.clone().expect("Preview digest");
        assert_eq!(first.plan.adapter_preview["risk_level"], "normal");
        assert_eq!(first.plan.desired_state["action"], "set_mtu");
        assert_eq!(first.plan.desired_state["interface"], "eth0");
        assert_eq!(first.plan.desired_state["mtu"], 1500);

        let self_approval = operations::approve_plan(
            &fixture.db,
            fixture.tenant_id,
            fixture.principal_id,
            typed_plan.plan.id,
            operations::ApprovePlan {
                plan_digest: first_digest.clone(),
                decision: "approved".into(),
                comment: Some("self approval must fail".into()),
            },
        )
        .await;
        assert!(matches!(
            self_approval,
            Err(operations::OperationsError::Conflict(_))
        ));

        let approved = operations::approve_plan(
            &fixture.db,
            fixture.tenant_id,
            fixture.approver_id,
            typed_plan.plan.id,
            operations::ApprovePlan {
                plan_digest: first_digest.clone(),
                decision: "approved".into(),
                comment: Some("approve exact Preview".into()),
            },
        )
        .await
        .expect("different active human Principal approves the Preview");
        assert_eq!(approved.approvals.len(), 1);
        assert!(approved.approvals[0].currently_valid);
        assert_eq!(approved.approvals[0].preview_id, first_preview_id);
        assert_eq!(approved.approvals[0].preview_revision, 1);
        assert!(approved.approvals[0].expires_at <= first.plan.expires_at.unwrap());

        let refreshed = operations::preview_plan(
            &fixture.db,
            &PreviewOnlyBridge,
            fixture.tenant_id,
            fixture.principal_id,
            typed_plan.plan.id,
        )
        .await
        .expect("refresh identical Adapter Preview");
        assert_eq!(refreshed.plan.preview_revision, 2);
        assert_ne!(refreshed.plan.preview_id, Some(first_preview_id));
        let refreshed_digest = refreshed.plan.plan_digest.clone().expect("new digest");
        assert_ne!(refreshed_digest, first_digest);
        assert_eq!(
            refreshed.approvals.len(),
            1,
            "historical Approval is retained"
        );
        assert!(!refreshed.approvals[0].currently_valid);
        assert!(refreshed.approvals[0].invalidated_at.is_some());
        assert_eq!(
            refreshed.approvals[0].invalidation_reason.as_deref(),
            Some("preview_refreshed")
        );

        let unappproved_apply = operations::apply_plan(
            &fixture.db,
            &PreviewOnlyBridge,
            fixture.tenant_id,
            fixture.principal_id,
            typed_plan.plan.id,
            operations::ExecutePlan {
                plan_digest: refreshed_digest.clone(),
            },
        )
        .await;
        assert!(matches!(
            unappproved_apply,
            Err(operations::OperationsError::Conflict(_))
        ));

        operations::approve_plan(
            &fixture.db,
            fixture.tenant_id,
            fixture.approver_id,
            typed_plan.plan.id,
            operations::ApprovePlan {
                plan_digest: refreshed_digest.clone(),
                decision: "approved".into(),
                comment: None,
            },
        )
        .await
        .expect("approver may approve the current refreshed Preview");

        let phase_d_apply = operations::apply_plan(
            &fixture.db,
            &PreviewOnlyBridge,
            fixture.tenant_id,
            fixture.principal_id,
            typed_plan.plan.id,
            operations::ExecutePlan {
                plan_digest: refreshed_digest.clone(),
            },
        )
        .await;
        assert!(matches!(
            phase_d_apply,
            Err(operations::OperationsError::Conflict(_))
        ));
        let operation_run_count: i64 = fixture
            .db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM operation_runs WHERE tenant_id=$1 AND plan_id=$2",
                vec![fixture.tenant_id.into(), typed_plan.plan.id.into()],
            ))
            .await
            .expect("count Operation Runs after Phase 3.3-D Apply request")
            .expect("Operation Run count row")
            .try_get_by("count")
            .expect("decode Operation Run count");
        assert_eq!(operation_run_count, 0, "Phase 3.3-D must not start Apply");

        fixture
            .db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE resource_desired_states SET version=version+1,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=(SELECT desired_state_id FROM resource_reconciliations WHERE tenant_id=$1 AND id=$2)",
                vec![fixture.tenant_id.into(), fixture.reconciliation_id.into()],
            ))
            .await
            .expect("increment Desired State version while retaining the same MTU value");
        assert_approval_not_current_without_invalidation(&fixture, typed_plan.plan.id).await;
        let stale_state_apply = operations::apply_plan(
            &fixture.db,
            &PreviewOnlyBridge,
            fixture.tenant_id,
            fixture.principal_id,
            typed_plan.plan.id,
            operations::ExecutePlan {
                plan_digest: refreshed_digest,
            },
        )
        .await;
        assert!(matches!(
            stale_state_apply,
            Err(operations::OperationsError::Conflict(_))
        ));
        let after_state_change =
            operations::get_plan(&fixture.db, fixture.tenant_id, typed_plan.plan.id)
                .await
                .expect("read Plan after Desired State revision change");
        assert!(
            after_state_change
                .approvals
                .iter()
                .all(|approval| !approval.currently_valid)
        );
        assert!(after_state_change.approvals.iter().any(|approval| {
            approval.invalidation_reason.as_deref() == Some("reconciliation_evidence_changed")
        }));

        let invalidation_audit: i64 = fixture
            .db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM audit_events WHERE tenant_id=$1 AND event_type='operations.plan_approvals_invalidated'",
                vec![fixture.tenant_id.into()],
            ))
            .await
            .expect("count Approval invalidation audit")
            .expect("audit count row")
            .try_get_by("count")
            .expect("decode audit count");
        assert!(invalidation_audit >= 2);
        let invalidation_outbox: i64 = fixture
            .db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM event_outbox WHERE tenant_id=$1 AND event_type='operations.plan_approvals_invalidated'",
                vec![fixture.tenant_id.into()],
            ))
            .await
            .expect("count Approval invalidation Outbox events")
            .expect("Outbox count row")
            .try_get_by("count")
            .expect("decode Outbox count");
        assert!(invalidation_outbox >= 2);
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_plan_preview_refresh_racing_approval_cannot_restore_old_approval() {
        let fixture = fixture(1500, 9000, 9000).await;
        let typed_plan = create_plan(&fixture).await.expect("create typed MTU Plan");
        let first = operations::preview_plan(
            &fixture.db,
            &PreviewOnlyBridge,
            fixture.tenant_id,
            fixture.principal_id,
            typed_plan.plan.id,
        )
        .await
        .expect("create initial Preview");
        let first_preview_id = first.plan.preview_id.expect("initial Preview identity");
        let first_digest = first.plan.plan_digest.clone().expect("initial Digest");

        let refresh = operations::preview_plan(
            &fixture.db,
            &PreviewOnlyBridge,
            fixture.tenant_id,
            fixture.principal_id,
            typed_plan.plan.id,
        );
        let approve = operations::approve_plan(
            &fixture.peer_db,
            fixture.tenant_id,
            fixture.approver_id,
            typed_plan.plan.id,
            operations::ApprovePlan {
                plan_digest: first_digest,
                decision: "approved".into(),
                comment: Some("concurrent with Preview refresh".into()),
            },
        );
        let (refreshed, approval) = tokio::join!(refresh, approve);
        let refreshed = refreshed.expect("Preview refresh completes");
        assert_ne!(refreshed.plan.preview_id, Some(first_preview_id));
        assert_eq!(refreshed.plan.preview_revision, 2);
        assert!(
            approval.is_ok() || matches!(approval, Err(operations::OperationsError::Conflict(_))),
            "the Approval either commits before refresh or observes the new Preview and rejects the stale Digest"
        );

        let current = operations::get_plan(&fixture.db, fixture.tenant_id, typed_plan.plan.id)
            .await
            .expect("read Plan after concurrent Preview / Approval");
        assert_eq!(current.plan.preview_id, refreshed.plan.preview_id);
        assert_eq!(current.plan.preview_revision, 2);
        assert!(
            current
                .approvals
                .iter()
                .all(|item| { item.preview_id != first_preview_id || !item.currently_valid }),
            "an Approval for the prior Preview must never be current after refresh"
        );
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_plan_expired_preview_rejects_approval() {
        let fixture = fixture(1500, 9000, 9000).await;
        let typed_plan = create_plan(&fixture)
            .await
            .expect("create the bounded typed MTU Plan");
        let preview = operations::preview_plan(
            &fixture.db,
            &PreviewOnlyBridge,
            fixture.tenant_id,
            fixture.principal_id,
            typed_plan.plan.id,
        )
        .await
        .expect("generate Preview");
        let digest = preview.plan.plan_digest.clone().expect("Preview digest");
        fixture
            .db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE operation_plans SET expires_at=clock_timestamp()-interval '1 second' WHERE tenant_id=$1 AND id=$2",
                vec![fixture.tenant_id.into(), typed_plan.plan.id.into()],
            ))
            .await
            .expect("expire Preview using the disposable DB clock");
        let approval = operations::approve_plan(
            &fixture.db,
            fixture.tenant_id,
            fixture.approver_id,
            typed_plan.plan.id,
            operations::ApprovePlan {
                plan_digest: digest,
                decision: "approved".into(),
                comment: None,
            },
        )
        .await;
        assert!(matches!(
            approval,
            Err(operations::OperationsError::Conflict(_))
        ));
        let approval_count: i64 = fixture
            .db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM operation_approvals WHERE tenant_id=$1 AND plan_id=$2",
                vec![fixture.tenant_id.into(), typed_plan.plan.id.into()],
            ))
            .await
            .expect("count approvals for expired Preview")
            .expect("approval count row")
            .try_get_by("count")
            .expect("decode approval count");
        assert_eq!(approval_count, 0);
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_plan_expired_preview_after_approval_rejects_apply() {
        let fixture = fixture(1500, 9000, 9000).await;
        let (plan_id, _) = preview_and_approve(&fixture).await;
        let expired_digest =
            operations::expire_preview_for_test(&fixture.db, fixture.tenant_id, plan_id)
                .await
                .expect("expire Preview while preserving its canonical Digest");

        let apply = operations::apply_plan(
            &fixture.db,
            &PreviewOnlyBridge,
            fixture.tenant_id,
            fixture.principal_id,
            plan_id,
            operations::ExecutePlan {
                plan_digest: expired_digest,
            },
        )
        .await;
        assert!(apply.is_err(), "expired Preview metadata must block Apply");
        assert_approval_invalidated(&fixture, plan_id, "preview_expired").await;
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_plan_disabled_approver_invalidates_approval_before_apply() {
        let fixture = fixture(1500, 9000, 9000).await;
        let (plan_id, digest) = preview_and_approve(&fixture).await;
        fixture
            .db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE local_users SET disabled_at=clock_timestamp() WHERE principal_id=$1",
                vec![fixture.approver_id.into()],
            ))
            .await
            .expect("disable the approver Principal");
        assert_approval_not_current_without_invalidation(&fixture, plan_id).await;

        let apply = operations::apply_plan(
            &fixture.db,
            &PreviewOnlyBridge,
            fixture.tenant_id,
            fixture.principal_id,
            plan_id,
            operations::ExecutePlan {
                plan_digest: digest,
            },
        )
        .await;
        assert!(apply.is_err(), "a disabled approver must block Apply");
        assert_approval_invalidated(&fixture, plan_id, "principal_or_approval_authority_changed")
            .await;
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_plan_revoked_approver_policy_invalidates_approval() {
        let fixture = fixture(1500, 9000, 9000).await;
        let (plan_id, digest) = preview_and_approve(&fixture).await;
        fixture.db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "DELETE FROM policy_rules WHERE tenant_id=$1 AND principal_id=$2 AND action='operations:approve'",
            vec![fixture.tenant_id.into(), fixture.approver_id.into()],
        )).await.expect("revoke approver Policy");
        assert_approval_not_current_without_invalidation(&fixture, plan_id).await;

        let apply = operations::apply_plan(
            &fixture.db,
            &PreviewOnlyBridge,
            fixture.tenant_id,
            fixture.principal_id,
            plan_id,
            operations::ExecutePlan {
                plan_digest: digest,
            },
        )
        .await;
        assert!(apply.is_err(), "revoked approver Policy must block Apply");
        assert_approval_invalidated(&fixture, plan_id, "principal_or_approval_authority_changed")
            .await;
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_plan_disabled_authorization_invalidates_approval() {
        let fixture = fixture(1500, 9000, 9000).await;
        let (plan_id, digest) = preview_and_approve(&fixture).await;
        fixture.db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE discovery_authorizations SET enabled=false,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
            vec![fixture.tenant_id.into(), fixture.authorization_id.into()],
        )).await.expect("disable Discovery Authorization");
        assert_approval_not_current_without_invalidation(&fixture, plan_id).await;

        let apply = operations::apply_plan(
            &fixture.db,
            &PreviewOnlyBridge,
            fixture.tenant_id,
            fixture.principal_id,
            plan_id,
            operations::ExecutePlan {
                plan_digest: digest,
            },
        )
        .await;
        assert!(
            apply.is_err(),
            "disabled Discovery Authorization must block Apply"
        );
        assert_approval_invalidated(&fixture, plan_id, "authorization_changed").await;
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_plan_authorization_target_change_invalidates_approval() {
        let fixture = fixture(1500, 9000, 9000).await;
        let (plan_id, digest) = preview_and_approve(&fixture).await;
        fixture.db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE discovery_authorizations SET target=jsonb_set(target,'{host}','\"192.0.2.11\"'::jsonb),updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
            vec![fixture.tenant_id.into(), fixture.authorization_id.into()],
        )).await.expect("retarget Discovery Authorization");
        assert_approval_not_current_without_invalidation(&fixture, plan_id).await;

        let apply = operations::apply_plan(
            &fixture.db,
            &PreviewOnlyBridge,
            fixture.tenant_id,
            fixture.principal_id,
            plan_id,
            operations::ExecutePlan {
                plan_digest: digest,
            },
        )
        .await;
        assert!(
            apply.is_err(),
            "retargeted Discovery Authorization must block Apply"
        );
        assert_approval_invalidated(&fixture, plan_id, "authorization_changed").await;
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_plan_protection_change_invalidates_approval() {
        let fixture = fixture(1500, 9000, 9000).await;
        let (plan_id, digest) = preview_and_approve(&fixture).await;
        operations::create_protection(
            &fixture.db,
            fixture.tenant_id,
            fixture.principal_id,
            operations::CreateProtection {
                resource_id: fixture.resource_id,
                protection_kind: "human_work".into(),
                reason: "protect Resource after approval".into(),
                details: None,
                expires_at: None,
            },
        )
        .await
        .expect("create Resource Protection after Approval");
        assert_approval_not_current_without_invalidation(&fixture, plan_id).await;

        let apply = operations::apply_plan(
            &fixture.db,
            &PreviewOnlyBridge,
            fixture.tenant_id,
            fixture.principal_id,
            plan_id,
            operations::ExecutePlan {
                plan_digest: digest,
            },
        )
        .await;
        assert!(apply.is_err(), "Resource Protection must block Apply");
        assert_approval_invalidated(&fixture, plan_id, "resource_protection_changed").await;
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_plan_content_tampering_invalidates_approval() {
        let fixture = fixture(1500, 9000, 9000).await;
        let (plan_id, digest) = preview_and_approve(&fixture).await;
        fixture.db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE operation_plans SET desired_state=jsonb_set(desired_state,'{mtu}','1501'::jsonb) WHERE tenant_id=$1 AND id=$2",
            vec![fixture.tenant_id.into(), plan_id.into()],
        )).await.expect("simulate unexpected Plan content modification");

        let apply = operations::apply_plan(
            &fixture.db,
            &PreviewOnlyBridge,
            fixture.tenant_id,
            fixture.principal_id,
            plan_id,
            operations::ExecutePlan {
                plan_digest: digest,
            },
        )
        .await;
        assert!(apply.is_err(), "modified Plan content must block Apply");
        assert_approval_invalidated(&fixture, plan_id, "plan_content_changed").await;
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_plan_execution_control_tampering_invalidates_approval() {
        let fixture = fixture(1500, 9000, 9000).await;
        let (plan_id, digest) = preview_and_approve(&fixture).await;
        fixture
            .db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE operation_plans SET approval_required=false WHERE tenant_id=$1 AND id=$2",
                vec![fixture.tenant_id.into(), plan_id.into()],
            ))
            .await
            .expect("simulate tampering with the required Approval control");

        let apply = operations::apply_plan(
            &fixture.db,
            &PreviewOnlyBridge,
            fixture.tenant_id,
            fixture.principal_id,
            plan_id,
            operations::ExecutePlan {
                plan_digest: digest,
            },
        )
        .await;
        assert!(
            apply.is_err(),
            "modified Plan execution controls must block Apply"
        );
        assert_approval_invalidated(&fixture, plan_id, "plan_content_changed").await;
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_plan_authorization_permission_change_invalidates_approval() {
        let fixture = fixture(1500, 9000, 9000).await;
        let (plan_id, digest) = preview_and_approve(&fixture).await;
        fixture
            .db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE discovery_authorizations SET config_change_allowed=false,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
                vec![fixture.tenant_id.into(), fixture.authorization_id.into()],
            ))
            .await
            .expect("revoke Discovery Authorization mutation permission");
        assert_approval_not_current_without_invalidation(&fixture, plan_id).await;

        let apply = operations::apply_plan(
            &fixture.db,
            &PreviewOnlyBridge,
            fixture.tenant_id,
            fixture.principal_id,
            plan_id,
            operations::ExecutePlan {
                plan_digest: digest,
            },
        )
        .await;
        assert!(
            apply.is_err(),
            "changed Authorization permission must block Apply"
        );
        assert_approval_invalidated(&fixture, plan_id, "authorization_changed").await;
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_plan_disabled_requester_invalidates_approval() {
        let fixture = fixture(1500, 9000, 9000).await;
        let (plan_id, digest) = preview_and_approve(&fixture).await;
        fixture
            .db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE local_users SET disabled_at=clock_timestamp() WHERE principal_id=$1",
                vec![fixture.principal_id.into()],
            ))
            .await
            .expect("disable Plan requester after Approval");
        assert_approval_not_current_without_invalidation(&fixture, plan_id).await;

        let apply = operations::apply_plan(
            &fixture.db,
            &PreviewOnlyBridge,
            fixture.tenant_id,
            fixture.principal_id,
            plan_id,
            operations::ExecutePlan {
                plan_digest: digest,
            },
        )
        .await;
        assert!(apply.is_err(), "disabled requester must block Apply");
        assert_approval_invalidated(&fixture, plan_id, "principal_or_approval_authority_changed")
            .await;
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_plan_revoked_requester_apply_policy_invalidates_approval() {
        let fixture = fixture(1500, 9000, 9000).await;
        let (plan_id, digest) = preview_and_approve(&fixture).await;
        fixture
            .db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE principals SET is_system_admin=false WHERE tenant_id=$1 AND id=$2",
                vec![fixture.tenant_id.into(), fixture.principal_id.into()],
            ))
            .await
            .expect("revoke the requester's implicit Plan and Apply authority");
        assert_approval_not_current_without_invalidation(&fixture, plan_id).await;

        let apply = operations::apply_plan(
            &fixture.db,
            &PreviewOnlyBridge,
            fixture.tenant_id,
            fixture.principal_id,
            plan_id,
            operations::ExecutePlan {
                plan_digest: digest,
            },
        )
        .await;
        assert!(
            apply.is_err(),
            "revoked requester Apply authority must block Apply"
        );
        assert_approval_invalidated(&fixture, plan_id, "principal_or_approval_authority_changed")
            .await;
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_plan_approval_projection_surfaces_database_errors() {
        let fixture = fixture(1500, 9000, 9000).await;
        let (plan_id, _) = preview_and_approve(&fixture).await;
        let tx = fixture
            .db
            .begin()
            .await
            .expect("begin a connection-scoped failure injection transaction");
        tx.execute_unprepared("CREATE TEMP TABLE discovery_authorizations (id uuid)")
            .await
            .expect("shadow Discovery Authorization with an incomplete temporary table");

        let result = operations::get_plan(&tx, fixture.tenant_id, plan_id).await;
        assert!(
            matches!(result, Err(operations::OperationsError::Database(_))),
            "a transient database/schema error must be surfaced, never projected as invalid Approval"
        );
        tx.rollback()
            .await
            .expect("rollback the connection-scoped failure injection");
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_plan_newer_observation_invalidates_approval() {
        let fixture = fixture(1500, 9000, 9000).await;
        let (plan_id, digest) = preview_and_approve(&fixture).await;
        let observation_id = Uuid::new_v4();
        let snapshot_id = Uuid::new_v4();
        fixture
            .db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "INSERT INTO device_observations (id,tenant_id,authorization_id,resource_id,adapter_id,protocol,observed_at,received_at,success,normalized_data) \
                 SELECT $1,tenant_id,authorization_id,resource_id,adapter_id,protocol,clock_timestamp()+interval '1 second',clock_timestamp()+interval '1 second',true,normalized_data \
                   FROM device_observations WHERE tenant_id=$2 AND resource_id=$3 ORDER BY observed_at DESC,received_at DESC,id DESC LIMIT 1",
                vec![observation_id.into(), fixture.tenant_id.into(), fixture.resource_id.into()],
            ))
            .await
            .expect("insert a newer successful Observation after Approval");
        fixture
            .db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "INSERT INTO device_snapshots (id,tenant_id,resource_id,observation_id,normalized_data) \
                 SELECT $1,tenant_id,resource_id,id,normalized_data FROM device_observations WHERE tenant_id=$2 AND resource_id=$3 AND id=$4",
                vec![snapshot_id.into(), fixture.tenant_id.into(), fixture.resource_id.into(), observation_id.into()],
            ))
            .await
            .expect("persist Snapshot for the newer Observation");
        assert_approval_not_current_without_invalidation(&fixture, plan_id).await;

        let apply = operations::apply_plan(
            &fixture.db,
            &PreviewOnlyBridge,
            fixture.tenant_id,
            fixture.principal_id,
            plan_id,
            operations::ExecutePlan {
                plan_digest: digest,
            },
        )
        .await;
        assert!(
            apply.is_err(),
            "a newer Observation must block stale Preview Apply"
        );
        assert_approval_invalidated(&fixture, plan_id, "reconciliation_evidence_changed").await;
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_plan_preview_refresh_outbox_failure_is_atomic() {
        let fixture = fixture(1500, 9000, 9000).await;
        let (plan_id, _) = preview_and_approve(&fixture).await;
        let before = operations::get_plan(&fixture.db, fixture.tenant_id, plan_id)
            .await
            .expect("read approved Plan before forced refresh failure");
        let preview_id = before.plan.preview_id;
        let preview_revision = before.plan.preview_revision;
        fixture
            .db
            .execute_unprepared(
                "CREATE FUNCTION fail_phase33d_invalidation_outbox() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.event_type = 'operations.plan_approvals_invalidated' THEN RAISE EXCEPTION 'injected Phase 3.3-D invalidation Outbox failure'; END IF; RETURN NEW; END $$; CREATE TRIGGER fail_phase33d_invalidation_outbox BEFORE INSERT ON event_outbox FOR EACH ROW EXECUTE FUNCTION fail_phase33d_invalidation_outbox()",
            )
            .await
            .expect("install transaction-failure trigger on disposable Outbox");

        let refresh = operations::preview_plan(
            &fixture.db,
            &PreviewOnlyBridge,
            fixture.tenant_id,
            fixture.principal_id,
            plan_id,
        )
        .await;
        assert!(
            refresh.is_err(),
            "invalidation Outbox failure must abort Preview refresh"
        );

        let after = operations::get_plan(&fixture.db, fixture.tenant_id, plan_id)
            .await
            .expect("read Plan after failed Preview refresh transaction");
        assert_eq!(after.plan.preview_id, preview_id);
        assert_eq!(after.plan.preview_revision, preview_revision);
        assert_eq!(after.plan.status, "approved");
        assert_eq!(after.approvals.len(), 1);
        assert!(after.approvals[0].currently_valid);
        let audit_count: i64 = after_count(
            &fixture.db,
            "SELECT count(*)::bigint AS count FROM audit_events WHERE tenant_id=$1 AND event_type='operations.plan_approvals_invalidated'",
            fixture.tenant_id,
        )
        .await;
        let outbox_count: i64 = after_count(
            &fixture.db,
            "SELECT count(*)::bigint AS count FROM event_outbox WHERE tenant_id=$1 AND event_type='operations.plan_approvals_invalidated'",
            fixture.tenant_id,
        )
        .await;
        assert_eq!(audit_count, 0, "invalidation Audit must roll back");
        assert_eq!(outbox_count, 0, "invalidation Outbox must roll back");
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_plan_approval_outbox_failure_rolls_back_all_records() {
        let fixture = fixture(1500, 9000, 9000).await;
        let typed_plan = create_plan(&fixture).await.expect("create typed MTU Plan");
        let preview = operations::preview_plan(
            &fixture.db,
            &PreviewOnlyBridge,
            fixture.tenant_id,
            fixture.principal_id,
            typed_plan.plan.id,
        )
        .await
        .expect("generate Preview");
        let digest = preview.plan.plan_digest.expect("Preview Digest");
        fixture.db.execute_unprepared(
            "CREATE FUNCTION fail_phase33d_approval_outbox() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.event_type = 'operations.plan_approval_recorded' THEN RAISE EXCEPTION 'injected Phase 3.3-D Outbox failure'; END IF; RETURN NEW; END $$; CREATE TRIGGER fail_phase33d_approval_outbox BEFORE INSERT ON event_outbox FOR EACH ROW EXECUTE FUNCTION fail_phase33d_approval_outbox()",
        ).await.expect("install transaction-failure trigger on disposable Outbox");

        let approval = operations::approve_plan(
            &fixture.db,
            fixture.tenant_id,
            fixture.approver_id,
            typed_plan.plan.id,
            operations::ApprovePlan {
                plan_digest: digest,
                decision: "approved".into(),
                comment: None,
            },
        )
        .await;
        assert!(
            approval.is_err(),
            "injected Outbox failure must abort Approval"
        );

        let approval_count: i64 = fixture.db.query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM operation_approvals WHERE tenant_id=$1 AND plan_id=$2",
            vec![fixture.tenant_id.into(), typed_plan.plan.id.into()],
        )).await.expect("count rolled-back Approval rows").expect("Approval count row").try_get_by("count").expect("decode Approval count");
        let audit_count: i64 = fixture.db.query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM audit_events WHERE tenant_id=$1 AND event_type='operations.plan_approval_recorded'",
            vec![fixture.tenant_id.into()],
        )).await.expect("count rolled-back Approval Audit rows").expect("Audit count row").try_get_by("count").expect("decode Audit count");
        let outbox_count: i64 = fixture.db.query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM event_outbox WHERE tenant_id=$1 AND event_type='operations.plan_approval_recorded'",
            vec![fixture.tenant_id.into()],
        )).await.expect("count rolled-back Approval Outbox rows").expect("Outbox count row").try_get_by("count").expect("decode Outbox count");
        assert_eq!(approval_count, 0, "Approval must roll back");
        assert_eq!(audit_count, 0, "Audit must roll back");
        assert_eq!(outbox_count, 0, "Outbox must roll back");
        let current = operations::get_plan(&fixture.db, fixture.tenant_id, typed_plan.plan.id)
            .await
            .expect("read Plan after failed Approval transaction");
        assert_eq!(current.plan.status, "approval_required");
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_plan_maps_one_interface_and_persists_immutable_provenance() {
        let fixture = fixture(1500, 9000, 9000).await;
        let (left, right) = tokio::join!(create_plan(&fixture), create_plan(&fixture));
        let details = left.expect("first concurrent call creates typed MTU Plan");
        let repeated = right.expect("second concurrent call returns the same Plan");
        assert_eq!(details.plan.operation, "configure-interface");
        assert_eq!(details.plan.adapter_id, "linux-native");
        assert_eq!(details.resource_ids, vec![fixture.resource_id]);
        assert_eq!(
            details.plan.desired_state,
            json!({"action":"set_mtu","interface":"eth0","mtu":1500})
        );
        assert_eq!(
            details.plan.reconciliation_id,
            Some(fixture.reconciliation_id)
        );
        assert!(
            details.plan.plan_digest.is_none(),
            "Preview is a later phase"
        );
        let binding = details
            .plan
            .reconciliation_binding
            .as_ref()
            .expect("Plan provenance exists");
        assert_eq!(binding["interface_id"], fixture.interface_id.to_string());
        assert_eq!(binding["interface_name"], "eth0");
        assert_eq!(
            binding["source_observation_json_pointer"],
            "/interfaces/0/mtu"
        );
        assert_eq!(
            binding["current_observation_json_pointer"],
            "/interfaces/0/mtu"
        );
        assert_eq!(binding["source_path"], "/network/mtu");

        let current =
            reconciliation::get(&fixture.db, fixture.tenant_id, fixture.reconciliation_id)
                .await
                .expect("read persisted Reconciliation");
        assert_eq!(current.status, ReconciliationState::PlanReady.as_str());
        assert_eq!(current.plan_id, Some(details.plan.id));
        assert!(current.plan_digest.is_none());
        assert_eq!(repeated.plan.id, details.plan.id);

        let plan_count: i64 = fixture.db.query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM operation_plans WHERE tenant_id=$1 AND reconciliation_id=$2",
            vec![fixture.tenant_id.into(), fixture.reconciliation_id.into()],
        )).await.expect("count linked Plans").expect("Plan count row").try_get_by("count").expect("decode Plan count");
        assert_eq!(plan_count, 1);
        let audit_count: i64 = fixture.db.query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT count(*)::bigint AS count FROM audit_events WHERE tenant_id=$1 AND event_type='operations.plan_created' AND metadata->>'reconciliation_id'=$2",
            vec![fixture.tenant_id.into(), fixture.reconciliation_id.to_string().into()],
        )).await.expect("count Plan Audit").expect("Audit count row").try_get_by("count").expect("decode Audit count");
        assert_eq!(audit_count, 1);

        let outbox_count: i64 = fixture
            .db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM event_outbox WHERE tenant_id=$1 AND aggregate_type='reconciliation' AND aggregate_id=$2",
                vec![fixture.tenant_id.into(), fixture.reconciliation_id.into()],
            ))
            .await
            .expect("count Reconciliation Outbox transitions")
            .expect("Outbox count row")
            .try_get_by("count")
            .expect("decode Outbox count");
        assert_eq!(
            outbox_count, 3,
            "insert, processing, and plan_ready each emit one event"
        );

        let provenance_update = fixture
            .db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE operation_plans SET reconciliation_binding='{}'::jsonb WHERE tenant_id=$1 AND id=$2",
                vec![fixture.tenant_id.into(), details.plan.id.into()],
            ))
            .await;
        assert!(
            provenance_update.is_err(),
            "Plan provenance is immutable after it is linked"
        );

        assert!(
            // D/B/A depend on this provenance schema, so attempt their
            // rollback as well before reaching A's protected Down step.
            Migrator::down(&fixture.db, Some(4)).await.is_err(),
            "the migration refuses to discard provenance while a linked Plan exists"
        );
        let retained_columns: i64 = fixture
            .db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='operation_plans' AND column_name IN ('reconciliation_id','reconciliation_binding')",
                vec![],
            ))
            .await
            .expect("verify rejected rollback left migration active")
            .expect("column count row")
            .try_get_by("count")
            .expect("decode retained columns");
        assert_eq!(retained_columns, 2);
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_plan_rejects_changed_desired_state_and_creates_no_plan() {
        let fixture = fixture(1500, 9000, 9000).await;
        fixture.db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE resource_desired_states SET version=version+1,state=jsonb_set(state,'{network,mtu}','1600'::jsonb) WHERE tenant_id=$1 AND resource_id=$2",
            vec![fixture.tenant_id.into(), fixture.resource_id.into()],
        )).await.expect("change Desired State after intake");
        assert!(matches!(
            create_plan(&fixture).await,
            Err(ReconciliationPlanError::Conflict(_))
        ));
        let current =
            reconciliation::get(&fixture.db, fixture.tenant_id, fixture.reconciliation_id)
                .await
                .expect("read rejected Reconciliation");
        assert_eq!(current.status, ReconciliationState::Conflict.as_str());
        assert!(current.plan_id.is_none());
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_plan_rejects_disabled_authorization_without_a_plan() {
        let fixture = fixture(1500, 9000, 9000).await;
        fixture
            .db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE discovery_authorizations SET enabled=false WHERE tenant_id=$1 AND id=$2",
                vec![fixture.tenant_id.into(), fixture.authorization_id.into()],
            ))
            .await
            .expect("disable Authorization");
        assert!(matches!(
            create_plan(&fixture).await,
            Err(ReconciliationPlanError::Conflict(_))
        ));
        let current =
            reconciliation::get(&fixture.db, fixture.tenant_id, fixture.reconciliation_id)
                .await
                .expect("read rejected Reconciliation");
        assert_eq!(current.status, ReconciliationState::Conflict.as_str());
        assert!(current.plan_id.is_none());
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_plan_rejects_pointer_alias_spoof_and_out_of_range_mtu() {
        let spoofed = fixture(1500, 9000, 9000).await;
        let newer_observation_id = Uuid::new_v4();
        let newer_snapshot_id = Uuid::new_v4();
        let newer_data = json!({"interfaces":[{"name":"eth0","mtu":9000}],"network":{"mtu":1500}});
        spoofed.db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO device_observations (id,tenant_id,authorization_id,resource_id,adapter_id,protocol,observed_at,received_at,success,normalized_data) VALUES ($1,$2,$3,$4,'linux-native','ssh',clock_timestamp(),clock_timestamp(),true,$5::jsonb)",
            vec![newer_observation_id.into(), spoofed.tenant_id.into(), spoofed.authorization_id.into(), spoofed.resource_id.into(), newer_data.to_string().into()],
        )).await.expect("insert newer immutable Observation with inconsistent alias");
        spoofed.db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO device_snapshots (id,tenant_id,resource_id,observation_id,normalized_data) VALUES ($1,$2,$3,$4,$5::jsonb)",
            vec![newer_snapshot_id.into(), spoofed.tenant_id.into(), spoofed.resource_id.into(), newer_observation_id.into(), newer_data.to_string().into()],
        )).await.expect("insert Snapshot for newer Observation");
        assert!(matches!(
            create_plan(&spoofed).await,
            Err(ReconciliationPlanError::Conflict(_))
        ));
        let current =
            reconciliation::get(&spoofed.db, spoofed.tenant_id, spoofed.reconciliation_id)
                .await
                .expect("read pointer spoof rejection");
        assert_eq!(current.status, ReconciliationState::Superseded.as_str());
        assert!(current.plan_id.is_none());

        let out_of_range = fixture(70_000, 9000, 9000).await;
        assert!(matches!(
            create_plan(&out_of_range).await,
            Err(ReconciliationPlanError::Unsupported(_))
        ));
        let current = reconciliation::get(
            &out_of_range.db,
            out_of_range.tenant_id,
            out_of_range.reconciliation_id,
        )
        .await
        .expect("read MTU range rejection");
        assert_eq!(current.status, ReconciliationState::Unsupported.as_str());
        assert!(current.plan_id.is_none());
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_plan_tenant_scoping_hides_other_tenant_reconciliations() {
        let fixture = fixture(1500, 9000, 9000).await;
        let result = reconciliation_plan::create_typed_mtu_plan(
            &fixture.db,
            &adapters::default_registry(),
            None,
            Uuid::new_v4(),
            fixture.principal_id,
            "user",
            true,
            fixture.reconciliation_id,
        )
        .await;
        assert!(matches!(result, Err(ReconciliationPlanError::NotFound)));
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_plan_rejects_missing_inventory_interface() {
        let fixture = fixture(1500, 9000, 9000).await;
        fixture
            .db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE interfaces SET name='eno1' WHERE tenant_id=$1 AND id=$2",
                vec![fixture.tenant_id.into(), fixture.interface_id.into()],
            ))
            .await
            .expect("remove Authorization-selected name from Inventory");
        assert!(matches!(
            create_plan(&fixture).await,
            Err(ReconciliationPlanError::Unsupported(_))
        ));
        let current =
            reconciliation::get(&fixture.db, fixture.tenant_id, fixture.reconciliation_id)
                .await
                .expect("read missing-interface rejection");
        assert_eq!(current.status, ReconciliationState::Unsupported.as_str());
        assert!(current.plan_id.is_none());
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_plan_rejects_newer_observation_that_changes_the_mtu() {
        let fixture = fixture(1500, 9000, 9000).await;
        let observation_id = Uuid::new_v4();
        let snapshot_id = Uuid::new_v4();
        let normalized = json!({
            "interfaces":[{"name":"eth0","mtu":8000}],
            "network":{"mtu":8000}
        });
        fixture
            .db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "INSERT INTO device_observations (id,tenant_id,authorization_id,resource_id,adapter_id,protocol,observed_at,received_at,success,normalized_data) VALUES ($1,$2,$3,$4,'linux-native','ssh',clock_timestamp(),clock_timestamp(),true,$5::jsonb)",
                vec![
                    observation_id.into(),
                    fixture.tenant_id.into(),
                    fixture.authorization_id.into(),
                    fixture.resource_id.into(),
                    normalized.to_string().into(),
                ],
            ))
            .await
            .expect("append newer immutable Observation");
        fixture
            .db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "INSERT INTO device_snapshots (id,tenant_id,resource_id,observation_id,normalized_data) VALUES ($1,$2,$3,$4,$5::jsonb)",
                vec![
                    snapshot_id.into(),
                    fixture.tenant_id.into(),
                    fixture.resource_id.into(),
                    observation_id.into(),
                    normalized.to_string().into(),
                ],
            ))
            .await
            .expect("append Snapshot for newer Observation");
        assert!(matches!(
            create_plan(&fixture).await,
            Err(ReconciliationPlanError::Conflict(_))
        ));
        let current =
            reconciliation::get(&fixture.db, fixture.tenant_id, fixture.reconciliation_id)
                .await
                .expect("read newer-observation rejection");
        assert_eq!(current.status, ReconciliationState::Superseded.as_str());
        assert!(current.plan_id.is_none());
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn phase3_3_c_migration_supports_up_down_and_reup() {
        let fixture = fixture(1500, 9000, 9000).await;
        // Roll back D before reaching C, whose columns this test inspects.
        Migrator::down(&fixture.db, Some(2))
            .await
            .expect("rollback Phase 3.3-C migration with no linked Plans");
        let columns_after_down: i64 = fixture
            .db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='operation_plans' AND column_name IN ('reconciliation_id','reconciliation_binding')",
                vec![],
            ))
            .await
            .expect("inspect rolled-back Plan columns")
            .expect("column count row")
            .try_get_by("count")
            .expect("decode rolled-back column count");
        assert_eq!(columns_after_down, 0);
        Migrator::up(&fixture.db, None)
            .await
            .expect("re-apply Phase 3.3-C migration");
        let columns_after_reup: i64 = fixture
            .db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='operation_plans' AND column_name IN ('reconciliation_id','reconciliation_binding')",
                vec![],
            ))
            .await
            .expect("inspect re-applied Plan columns")
            .expect("column count row")
            .try_get_by("count")
            .expect("decode re-applied column count");
        assert_eq!(columns_after_reup, 2);
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn phase3_3_d_migration_supports_up_down_and_reup() {
        let fixture = fixture(1500, 9000, 9000).await;
        // Phase 3.3-D is layered on top of C, so roll both back before
        // checking that the typed-plan columns from C are absent.
        let down = Migrator::down(&fixture.db, Some(2)).await;
        assert!(down.is_ok(), "roll back Phase 3.3-D migration: {down:?}");
        let columns_after_down: i64 = fixture
            .db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM information_schema.columns WHERE table_schema=current_schema() AND ((table_name='operation_plans' AND column_name IN ('preview_id','preview_revision')) OR (table_name='operation_approvals' AND column_name IN ('preview_id','preview_revision','expires_at','invalidated_at','invalidation_reason'))) ",
                vec![],
            ))
            .await
            .expect("inspect Phase 3.3-D down migration")
            .expect("column count row")
            .try_get_by("count")
            .expect("decode column count");
        assert_eq!(columns_after_down, 0);

        Migrator::up(&fixture.db, None)
            .await
            .expect("re-apply Phase 3.3-D migration");
        let columns_after_reup: i64 = fixture
            .db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM information_schema.columns WHERE table_schema=current_schema() AND ((table_name='operation_plans' AND column_name IN ('preview_id','preview_revision')) OR (table_name='operation_approvals' AND column_name IN ('preview_id','preview_revision','expires_at','invalidated_at','invalidation_reason'))) ",
                vec![],
            ))
            .await
            .expect("inspect Phase 3.3-D re-up migration")
            .expect("column count row")
            .try_get_by("count")
            .expect("decode column count");
        assert_eq!(columns_after_reup, 7);
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn phase3_3_d_migration_down_preserves_reconciliation_and_approval_history() {
        let fixture = fixture(1500, 9000, 9000).await;
        let (plan_id, _) = preview_and_approve(&fixture).await;

        let down = Migrator::down(&fixture.db, Some(1)).await;
        assert!(
            down.is_err(),
            "Phase 3.3-D Down must refuse to remove Reconciliation Preview / Approval history"
        );

        let details = operations::get_plan(&fixture.db, fixture.tenant_id, plan_id)
            .await
            .expect("Plan remains readable after guarded Migration Down");
        assert!(details.plan.preview_id.is_some());
        assert!(details.plan.preview_revision > 0);
        assert!(
            details
                .plan
                .reconciliation_binding
                .as_ref()
                .is_some_and(|binding| binding["authorization_revision"].is_string())
        );
        assert_eq!(details.approvals.len(), 1);
        assert!(details.approvals[0].currently_valid);
        assert!(details.approvals[0].invalidated_at.is_none());
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn phase3_3_d_migration_down_refuses_legacy_operations_approval_history() {
        let fixture = fixture(1500, 9000, 9000).await;
        let mut authorization_ids = BTreeMap::new();
        authorization_ids.insert(fixture.resource_id, fixture.authorization_id);
        let plan = operations::create_plan(
            &fixture.db,
            fixture.tenant_id,
            fixture.principal_id,
            operations::CreatePlan {
                title: "Legacy Operations approval fixture".into(),
                operation: "configure-interface".into(),
                adapter_id: "linux-native".into(),
                resource_ids: vec![fixture.resource_id],
                authorization_ids,
                desired_state: json!({"action":"set_mtu","interface":"eth0","mtu":1500}),
            },
        )
        .await
        .expect("create non-Reconciliation Operations Plan");
        let preview = operations::preview_plan(
            &fixture.db,
            &PreviewOnlyBridge,
            fixture.tenant_id,
            fixture.principal_id,
            plan.plan.id,
        )
        .await
        .expect("preview non-Reconciliation Operations Plan");
        let digest = preview.plan.plan_digest.expect("Plan Digest");
        let approved = operations::approve_plan(
            &fixture.db,
            fixture.tenant_id,
            fixture.approver_id,
            plan.plan.id,
            operations::ApprovePlan {
                plan_digest: digest,
                decision: "approved".into(),
                comment: None,
            },
        )
        .await
        .expect("approve non-Reconciliation Operations Plan");

        assert!(
            approved.plan.reconciliation_id.is_none(),
            "fixture exercises the approval-history guard without a Reconciliation-linked Plan"
        );
        let down = Migrator::down(&fixture.db, Some(1)).await;
        assert!(
            down.is_err(),
            "Phase 3.3-D Down must refuse to discard legacy Operations Approval history"
        );
        let current = operations::get_plan(&fixture.db, fixture.tenant_id, plan.plan.id)
            .await
            .expect("legacy Plan remains readable after guarded Migration Down");
        assert!(current.plan.preview_id.is_some());
        assert_eq!(current.approvals.len(), 1);
        assert!(current.approvals[0].currently_valid);
    }

    #[tokio::test]
    #[ignore = "subprocess helper for the Phase 3.3-D invalidation process-interruption test"]
    async fn reconciliation_plan_invalidation_process_child() {
        let database_url = std::env::var("MARRON_PHASE33D_CHILD_DATABASE_URL")
            .expect("parent supplies an isolated disposable PostgreSQL schema URL");
        let tenant_id = Uuid::parse_str(
            &std::env::var("MARRON_PHASE33D_CHILD_TENANT_ID")
                .expect("parent supplies the fixture Tenant ID"),
        )
        .expect("Tenant ID is a UUID");
        let principal_id = Uuid::parse_str(
            &std::env::var("MARRON_PHASE33D_CHILD_PRINCIPAL_ID")
                .expect("parent supplies the requester Principal ID"),
        )
        .expect("requester Principal ID is a UUID");
        let plan_id = Uuid::parse_str(
            &std::env::var("MARRON_PHASE33D_CHILD_PLAN_ID").expect("parent supplies the Plan ID"),
        )
        .expect("Plan ID is a UUID");
        let plan_digest = std::env::var("MARRON_PHASE33D_CHILD_PLAN_DIGEST")
            .expect("parent supplies the current Plan Digest");
        let db = connect(&database_url, 2).await;
        let _ = operations::apply_plan(
            &db,
            &PreviewOnlyBridge,
            tenant_id,
            principal_id,
            plan_id,
            operations::ExecutePlan { plan_digest },
        )
        .await;
        db.close()
            .await
            .expect("close invalidation child database connection");
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL database and starts a child process"]
    async fn reconciliation_plan_invalidation_process_interruption_rolls_back_and_recovers() {
        let fixture = fixture(1500, 9000, 9000).await;
        let (plan_id, digest) = preview_and_approve(&fixture).await;
        fixture
            .db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE local_users SET disabled_at=clock_timestamp() WHERE principal_id=$1",
                vec![fixture.approver_id.into()],
            ))
            .await
            .expect("disable the approver so Apply must atomically invalidate the Approval");

        fixture
            .db
            .execute_unprepared(
                "CREATE FUNCTION pause_phase33d_invalidation_outbox() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.event_type='operations.plan_approvals_invalidated' THEN PERFORM pg_sleep(45); END IF; RETURN NEW; END $$; CREATE TRIGGER pause_phase33d_invalidation_outbox BEFORE INSERT ON event_outbox FOR EACH ROW EXECUTE FUNCTION pause_phase33d_invalidation_outbox()",
            )
            .await
            .expect("install a process-interruption gate on the disposable Outbox");

        let child_database_url = format!(
            "{}&application_name=marron-phase33d-invalidation-child",
            fixture.scoped_database_url
        );
        let executable =
            std::env::current_exe().expect("locate the Rust integration test executable");
        let mut child = Command::new(executable)
            .args([
                "--exact",
                "reconciliation_plan_integration_tests::tests::reconciliation_plan_invalidation_process_child",
                "--ignored",
                "--nocapture",
            ])
            .env("MARRON_PHASE33D_CHILD_DATABASE_URL", child_database_url)
            .env(
                "MARRON_PHASE33D_CHILD_TENANT_ID",
                fixture.tenant_id.to_string(),
            )
            .env(
                "MARRON_PHASE33D_CHILD_PRINCIPAL_ID",
                fixture.principal_id.to_string(),
            )
            .env("MARRON_PHASE33D_CHILD_PLAN_ID", plan_id.to_string())
            .env("MARRON_PHASE33D_CHILD_PLAN_DIGEST", &digest)
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn a separate Core-process test executor");
        let child_pid = child.id();

        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        let backend_pid = loop {
            let backend = fixture
                .db
                .query_one_raw(Statement::from_sql_and_values(
                    DatabaseBackend::Postgres,
                    "SELECT pid FROM pg_stat_activity WHERE application_name='marron-phase33d-invalidation-child' AND wait_event='PgSleep' AND query ILIKE '%INSERT INTO event_outbox%' LIMIT 1",
                    vec![],
                ))
                .await
                .expect("observe the child backend in the invalidation Outbox trigger");
            if let Some(row) = backend {
                break row
                    .try_get_by::<i32, _>("pid")
                    .expect("read child PostgreSQL backend PID");
            }
            if tokio::time::Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("child Core did not reach the invalidation Outbox transaction");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };

        let killed = Command::new("kill")
            .args(["-KILL", &child_pid.to_string()])
            .status()
            .expect("send SIGKILL to the child Core during Approval invalidation");
        assert!(
            killed.success(),
            "the invalidation child must receive SIGKILL"
        );

        // PostgreSQL can remain in pg_sleep after the client process exits.
        // Terminate only the observed child backend to force its transaction
        // rollback and release the Plan lock promptly.
        let terminated: bool = fixture
            .db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT pg_terminate_backend($1) AS terminated",
                vec![backend_pid.into()],
            ))
            .await
            .expect("terminate the child backend after its process death")
            .expect("backend termination result row")
            .try_get_by("terminated")
            .expect("decode backend termination result");
        assert!(
            terminated,
            "the interrupted invalidation backend must be terminated"
        );
        let _child_status = child
            .wait()
            .expect("reap the interrupted child Core process");

        fixture
            .db
            .execute_unprepared(
                "DROP TRIGGER pause_phase33d_invalidation_outbox ON event_outbox; DROP FUNCTION pause_phase33d_invalidation_outbox()",
            )
            .await
            .expect("remove the disposable process-interruption trigger");

        let after_crash = operations::get_plan(&fixture.db, fixture.tenant_id, plan_id)
            .await
            .expect("read Approval history after the interrupted invalidation transaction");
        assert_eq!(after_crash.approvals.len(), 1);
        assert!(after_crash.approvals[0].invalidated_at.is_none());
        assert!(after_crash.approvals[0].invalidation_reason.is_none());
        assert_eq!(
            after_crash.approvals[0].decision, "approved",
            "the killed transaction must not leave a partial Approval invalidation"
        );
        assert_eq!(
            after_count(
                &fixture.db,
                "SELECT count(*)::bigint AS count FROM audit_events WHERE tenant_id=$1 AND event_type='operations.plan_approvals_invalidated'",
                fixture.tenant_id,
            )
            .await,
            0,
            "the interrupted invalidation Audit must roll back"
        );
        assert_eq!(
            after_count(
                &fixture.db,
                "SELECT count(*)::bigint AS count FROM event_outbox WHERE tenant_id=$1 AND event_type='operations.plan_approvals_invalidated'",
                fixture.tenant_id,
            )
            .await,
            0,
            "the interrupted invalidation Outbox must roll back"
        );

        let retry = operations::apply_plan(
            &fixture.db,
            &PreviewOnlyBridge,
            fixture.tenant_id,
            fixture.principal_id,
            plan_id,
            operations::ExecutePlan {
                plan_digest: digest,
            },
        )
        .await;
        assert!(
            retry.is_err(),
            "a disabled approver must still block Apply after recovery"
        );
        assert_approval_invalidated(&fixture, plan_id, "principal_or_approval_authority_changed")
            .await;
        assert_eq!(
            after_count(
                &fixture.db,
                "SELECT count(*)::bigint AS count FROM operation_runs WHERE tenant_id=$1",
                fixture.tenant_id,
            )
            .await,
            0,
            "Phase 3.3-D recovery must never start an Operation Run"
        );
        assert_eq!(
            after_count(
                &fixture.db,
                "SELECT count(*)::bigint AS count FROM audit_events WHERE tenant_id=$1 AND event_type='operations.plan_approvals_invalidated'",
                fixture.tenant_id,
            )
            .await,
            1
        );
        assert_eq!(
            after_count(
                &fixture.db,
                "SELECT count(*)::bigint AS count FROM event_outbox WHERE tenant_id=$1 AND event_type='operations.plan_approvals_invalidated'",
                fixture.tenant_id,
            )
            .await,
            1
        );
    }
}
