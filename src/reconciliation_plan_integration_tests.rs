//! PostgreSQL integration coverage for typed interface Reconciliation Plans.

#[cfg(test)]
mod tests {
    use std::time::Duration;
    use std::{
        collections::BTreeMap,
        fs,
        os::unix::fs::PermissionsExt,
        process::{Command, Stdio},
        sync::{Arc, Mutex},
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
        auth::AuthContext,
        entities::discovery_authorization,
        jobs::{
            CancellationOutcome, JobContext, JobExecutionError, JobHandler, JobHandlerError,
            JobRegistry, JobRetrySafety, JobWorker, WorkerConfig, WorkerTick,
        },
        migration::Migrator,
        operations::{self, adapter::*},
        reconciliation::{self, ReconciliationState},
        reconciliation_execution::{self, CreateReconciliationTask},
        reconciliation_plan::{self, ReconciliationPlanError},
        workplan_jobs,
        workplans::{self, AddResourceTarget, AssignWorkPlan, CreateWorkPlan},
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

    struct DormantMtuJobHandler;

    struct CancelBeforeApplyHandler {
        db: DatabaseConnection,
    }

    struct ApplyVerifyCancelHandler {
        db: DatabaseConnection,
        task_id: Uuid,
        resource_id: Uuid,
        principal_id: Uuid,
        operation_plan_id: Uuid,
    }

    struct RollbackTestBridge {
        db: DatabaseConnection,
        phase_calls: Arc<Mutex<Vec<&'static str>>>,
    }

    #[derive(Clone, Copy)]
    struct SeededSuccessfulOperationRuns {
        runs: reconciliation_execution::SuccessfulOperationRuns,
        lease_owner: Uuid,
    }

    #[async_trait]
    impl JobHandler for DormantMtuJobHandler {
        async fn execute(
            &self,
            _context: JobContext,
            _payload: serde_json::Value,
        ) -> Result<serde_json::Value, JobHandlerError> {
            Ok(json!({"test_handler":"not_executed"}))
        }
    }

    #[async_trait]
    impl JobHandler for CancelBeforeApplyHandler {
        async fn execute(
            &self,
            context: JobContext,
            _payload: serde_json::Value,
        ) -> Result<serde_json::Value, JobHandlerError> {
            let outcome = crate::jobs::request_cancellation(
                &self.db,
                context.lease().tenant_id,
                context.lease().job_id,
            )
            .await
            .map_err(|error| {
                JobHandlerError::Failed(JobExecutionError::new(
                    "test_cancel_request_failed",
                    error.to_string(),
                    false,
                ))
            })?;
            if outcome != CancellationOutcome::Requested {
                return Err(JobHandlerError::Failed(JobExecutionError::new(
                    "test_cancel_request_unexpected",
                    format!("expected Requested, received {outcome:?}"),
                    false,
                )));
            }
            context.cancelled().await;
            if !context.is_cancelled() {
                return Err(JobHandlerError::Failed(JobExecutionError::new(
                    "test_cancel_signal_missing",
                    "Worker did not deliver the pre-Apply cancellation signal",
                    false,
                )));
            }
            Err(JobHandlerError::Cancelled {
                reason: "test cancellation before Resource reservation".into(),
            })
        }
    }

    #[async_trait]
    impl JobHandler for ApplyVerifyCancelHandler {
        async fn execute(
            &self,
            context: JobContext,
            _payload: serde_json::Value,
        ) -> Result<serde_json::Value, JobHandlerError> {
            context
                .begin_external_operation_for_resources(&[self.resource_id])
                .await
                .map_err(|error| {
                    JobHandlerError::Failed(JobExecutionError::new(
                        "test_apply_start_failed",
                        error.to_string(),
                        false,
                    ))
                })?;

            let apply_run_id = Uuid::new_v4();
            let verify_run_id = Uuid::new_v4();
            let lease = context.lease().clone();
            self.db
                .execute_raw(Statement::from_sql_and_values(
                    DatabaseBackend::Postgres,
                    "INSERT INTO operation_runs (id,tenant_id,plan_id,phase,status,started_by_principal_id,summary,result,completed_at,execution_origin,job_id,job_attempt_number,job_generation,external_started_at) VALUES ($1,$2,$3,'apply','succeeded',$4,'Synthetic successful Apply for cancellation-boundary coverage','{}'::jsonb,clock_timestamp(),'job',$5,$6,$7,clock_timestamp())",
                    vec![
                        apply_run_id.into(),
                        lease.tenant_id.into(),
                        self.operation_plan_id.into(),
                        self.principal_id.into(),
                        lease.job_id.into(),
                        lease.attempt_number.into(),
                        lease.generation.into(),
                    ],
                ))
                .await
                .map_err(|error| {
                    JobHandlerError::Failed(JobExecutionError::new(
                        "test_apply_run_persistence_failed",
                        error.to_string(),
                        false,
                    ))
                })?;

            let outcome =
                crate::jobs::request_cancellation(&self.db, lease.tenant_id, lease.job_id)
                    .await
                    .map_err(|error| {
                        JobHandlerError::Failed(JobExecutionError::new(
                            "test_post_apply_cancel_request_failed",
                            error.to_string(),
                            false,
                        ))
                    })?;
            if outcome != CancellationOutcome::Requested {
                return Err(JobHandlerError::Failed(JobExecutionError::new(
                    "test_post_apply_cancel_request_unexpected",
                    format!("expected Requested, received {outcome:?}"),
                    false,
                )));
            }
            context.cancelled().await;
            if !context.is_cancelled() {
                return Err(JobHandlerError::Failed(JobExecutionError::new(
                    "test_post_apply_cancel_signal_missing",
                    "Worker did not deliver the post-Apply cancellation signal",
                    false,
                )));
            }

            self.db
                .execute_raw(Statement::from_sql_and_values(
                    DatabaseBackend::Postgres,
                    "INSERT INTO operation_runs (id,tenant_id,plan_id,phase,status,started_by_principal_id,summary,result,completed_at,execution_origin,job_id,job_attempt_number,job_generation,external_started_at) VALUES ($1,$2,$3,'verify','succeeded',$4,'Synthetic successful Verify after cancellation request','{}'::jsonb,clock_timestamp(),'job',$5,$6,$7,clock_timestamp())",
                    vec![
                        verify_run_id.into(),
                        lease.tenant_id.into(),
                        self.operation_plan_id.into(),
                        self.principal_id.into(),
                        lease.job_id.into(),
                        lease.attempt_number.into(),
                        lease.generation.into(),
                    ],
                ))
                .await
                .map_err(|error| {
                    JobHandlerError::Failed(JobExecutionError::new(
                        "test_verify_run_persistence_failed",
                        error.to_string(),
                        false,
                    ))
                })?;
            self.db
                .execute_raw(Statement::from_sql_and_values(
                    DatabaseBackend::Postgres,
                    "UPDATE operation_plans SET status='verified',updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
                    vec![lease.tenant_id.into(), self.operation_plan_id.into()],
                ))
                .await
                .map_err(|error| {
                    JobHandlerError::Failed(JobExecutionError::new(
                        "test_verify_plan_persistence_failed",
                        error.to_string(),
                        false,
                    ))
                })?;

            reconciliation_execution::mark_verification_pending(
                &self.db,
                lease.tenant_id,
                self.task_id,
                reconciliation_execution::SuccessfulOperationRuns {
                    job_id: lease.job_id,
                    job_attempt_number: lease.attempt_number,
                    job_generation: lease.generation,
                    apply_run_id,
                    verify_run_id,
                },
            )
            .await
            .map_err(|error| {
                JobHandlerError::Failed(JobExecutionError::new(
                    "test_readback_schedule_failed",
                    error.to_string(),
                    false,
                ))
            })?;

            Ok(json!({
                "apply_run_id":apply_run_id,
                "verify_run_id":verify_run_id,
                "readback_required":true,
                "cancel_was_requested_after_apply":true
            }))
        }
    }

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
            let action = request
                .desired_state
                .get("action")
                .and_then(serde_json::Value::as_str);
            let management_connection_risk = action == Some("remove_address");
            let risk_level = match action {
                Some("add_address") => "high",
                Some("remove_address") => "critical",
                _ => "normal",
            };
            Ok(AdapterPlan {
                required_capabilities: vec!["config.validate".into()],
                steps: vec![AdapterPlanStep {
                    resource_id: Some(resource_id),
                    capability: "config.validate".into(),
                    action: request.operation,
                    description: "Validate the typed Linux interface change".into(),
                    before_state: Some(serde_json::json!({"mtu":9000})),
                    desired_state: request.desired_state,
                    rollback_supported: false,
                    management_connection_risk,
                }],
                impact: vec![
                    serde_json::json!({"resource_id":resource_id,"kind":"interface_mutation"}),
                ],
                validation: vec![ValidationResult {
                    severity: "info".into(),
                    code: "typed_mtu_preview".into(),
                    message: "MTU payload validated".into(),
                    passed: true,
                }],
                preconditions: serde_json::json!({"safe_preview_only":true}),
                backup_supported: false,
                rollback_supported: false,
                management_connection_risk,
                risk_level: risk_level.into(),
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

    #[async_trait]
    impl OperationsAdapterBridge for RollbackTestBridge {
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
                capabilities: vec![
                    "config.validate".into(),
                    "config.backup".into(),
                    "config.apply".into(),
                    "config.verify".into(),
                    "config.rollback".into(),
                ],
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
            Ok(json!({"network":{"mtu":9000}}))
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
                    description: "Validate a rollback-capable test MTU operation".into(),
                    before_state: Some(json!({"mtu":9000})),
                    desired_state: request.desired_state,
                    rollback_supported: true,
                    management_connection_risk: false,
                }],
                impact: vec![json!({"resource_id":resource_id,"kind":"interface_mtu"})],
                validation: vec![ValidationResult {
                    severity: "info".into(),
                    code: "rollback_test_preview".into(),
                    message: "Rollback test Preview passed".into(),
                    passed: true,
                }],
                preconditions: json!({"test_bridge":true}),
                backup_supported: true,
                rollback_supported: true,
                management_connection_risk: false,
                risk_level: "normal".into(),
            })
        }

        async fn backup_config(
            &self,
            request: &AdapterExecutionRequest,
        ) -> Result<BackupReport, AdapterError> {
            self.phase_calls
                .lock()
                .expect("phase call recorder")
                .push("backup");
            let mut backups = Vec::with_capacity(request.plan.resource_ids.len());
            for resource_id in &request.plan.resource_ids {
                let backup_id = Uuid::new_v4();
                self.db
                    .execute_raw(Statement::from_sql_and_values(
                        DatabaseBackend::Postgres,
                        "INSERT INTO device_config_backups (id,tenant_id,resource_id,adapter_id,backup_payload,created_by_principal_id) VALUES ($1,$2,$3,$4,$5::jsonb,$6)",
                        vec![
                            backup_id.into(),
                            request.plan.tenant_id.into(),
                            (*resource_id).into(),
                            request.plan.adapter_id.clone().into(),
                            json!({"state":{"interfaces":[{"ifname":"eth0","mtu":9000,"flags":["UP"]}]}}).to_string().into(),
                            request.actor_principal_id.into(),
                        ],
                    ))
                    .await
                    .map_err(|error| AdapterError::Failed(error.to_string()))?;
                backups.push(BackupReference {
                    resource_id: *resource_id,
                    backup_id,
                });
            }
            Ok(BackupReport {
                supported: true,
                created: true,
                backups,
                summary: "Synthetic pre-change backup persisted for the isolated test".into(),
            })
        }

        async fn apply(
            &self,
            _request: &AdapterExecutionRequest,
        ) -> Result<AdapterExecutionReport, AdapterError> {
            self.phase_calls
                .lock()
                .expect("phase call recorder")
                .push("apply");
            Ok(AdapterExecutionReport {
                adapter_run_id: Some("test-apply".into()),
                summary: "Synthetic Apply succeeded".into(),
                steps: vec![AdapterStepResult {
                    ordinal: 1,
                    status: "succeeded".into(),
                    result: json!({"success":true,"synthetic":true}),
                    error: None,
                }],
            })
        }

        async fn verify(
            &self,
            _request: &AdapterExecutionRequest,
        ) -> Result<AdapterVerifyReport, AdapterError> {
            self.phase_calls
                .lock()
                .expect("phase call recorder")
                .push("verify");
            Ok(AdapterVerifyReport {
                verified: false,
                summary: "Synthetic Verify mismatch".into(),
                result: json!({"verified":false,"synthetic":true}),
                steps: vec![AdapterStepResult {
                    ordinal: 1,
                    status: "failed".into(),
                    result: json!({"success":false,"observed_mtu":8000}),
                    error: Some("synthetic verification mismatch".into()),
                }],
            })
        }

        async fn rollback(
            &self,
            request: &AdapterExecutionRequest,
        ) -> Result<AdapterExecutionReport, AdapterError> {
            self.phase_calls
                .lock()
                .expect("phase call recorder")
                .push("rollback");
            if request.backup_payloads.is_none() || request.backup_references.len() != 1 {
                return Err(AdapterError::Failed(
                    "synthetic Rollback did not receive the saved backup".into(),
                ));
            }
            Ok(AdapterExecutionReport {
                adapter_run_id: Some("test-rollback".into()),
                summary: "Synthetic Rollback succeeded".into(),
                steps: vec![AdapterStepResult {
                    ordinal: 1,
                    status: "succeeded".into(),
                    result: json!({"success":true,"restored_mtu":9000,"synthetic":true}),
                    error: None,
                }],
            })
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

    async fn interface_address_fixture(
        desired_address_state: &str,
        observed_address_state: &str,
    ) -> Fixture {
        assert!(matches!(desired_address_state, "static" | "absent"));
        assert!(matches!(observed_address_state, "static" | "absent"));
        assert_ne!(desired_address_state, observed_address_state);

        // Reuse the isolated tenant and two active human principals, then put
        // the address scenario on its own Resource so the original MTU fixture
        // remains independent and untouched.
        let base = fixture(1500, 9000, 9000).await;
        let resource_id = Uuid::new_v4();
        let source_id = Uuid::new_v4();
        let authorization_id = Uuid::new_v4();
        let interface_id = Uuid::new_v4();
        let l2_domain_id = Uuid::new_v4();
        let prefix_id = Uuid::new_v4();
        let ip_address_id = Uuid::new_v4();
        let assignment_id = Uuid::new_v4();
        let desired_state_id = Uuid::new_v4();
        let observation_id = Uuid::new_v4();
        let snapshot_id = Uuid::new_v4();
        let drift_id = Uuid::new_v4();
        let request_id = Uuid::new_v4();
        let cidr = "198.51.100.10/24";
        let desired_state = json!({
            "network":{"addresses":{cidr:desired_address_state}}
        });
        let normalized = json!({
            "interfaces":[{"name":"eth0","mtu":1500}],
            "addresses":[{"ifname":"eth0","addr_info":if observed_address_state == "static" {
                vec![json!({
                    "local":"198.51.100.10",
                    "prefixlen":24,
                    "scope":"global",
                    "protocol":"static",
                    "valid_life_time":"forever",
                    "preferred_life_time":"forever"
                })]
            } else {
                Vec::new()
            }}],
            "network":{"addresses":{cidr:observed_address_state}}
        });
        let now = Utc::now();

        for (sql, values) in [
            (
                "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','interface-address-fixture')",
                vec![resource_id.into(), base.tenant_id.into()],
            ),
            (
                "INSERT INTO policy_rules (id,tenant_id,principal_id,resource_id,action,effect) VALUES ($1,$2,$3,$4,'operations:approve','allow')",
                vec![Uuid::new_v4().into(), base.tenant_id.into(), base.approver_id.into(), resource_id.into()],
            ),
            (
                "INSERT INTO discovery_sources (id,tenant_id,name,driver,created_by_principal_id) VALUES ($1,$2,'interface-address-fixture','test',$3)",
                vec![source_id.into(), base.tenant_id.into(), base.principal_id.into()],
            ),
            (
                "INSERT INTO discovery_authorizations (id,tenant_id,source_id,resource_id,adapter_id,protocols,capabilities,target,read_allowed,config_change_allowed,enabled,created_by_principal_id) VALUES ($1,$2,$3,$4,'linux-native','[\"ssh\"]'::jsonb,'[\"network.read\",\"network.address.write\"]'::jsonb,$5::jsonb,true,true,true,$6)",
                vec![
                    authorization_id.into(), base.tenant_id.into(), source_id.into(), resource_id.into(),
                    json!({"host":"192.0.2.10","interface":"eth0","tenant_id":base.tenant_id,"resource_id":resource_id,"management_address":"192.0.2.10"}).to_string().into(),
                    base.principal_id.into(),
                ],
            ),
            (
                "INSERT INTO interfaces (id,tenant_id,resource_id,name,interface_type,mtu) VALUES ($1,$2,$3,'eth0','ethernet',1500)",
                vec![interface_id.into(), base.tenant_id.into(), resource_id.into()],
            ),
            (
                "INSERT INTO l2_domains (id,tenant_id,name) VALUES ($1,$2,'interface-address-fixture-l2')",
                vec![l2_domain_id.into(), base.tenant_id.into()],
            ),
            (
                "INSERT INTO interface_l2_domain_memberships (tenant_id,interface_id,l2_domain_id) VALUES ($1,$2,$3)",
                vec![base.tenant_id.into(), interface_id.into(), l2_domain_id.into()],
            ),
            (
                "INSERT INTO ip_prefixes (id,tenant_id,prefix,l2_domain_id,vrf_id,management_state) VALUES ($1,$2,'198.51.100.0/24',$3,NULL,'managed')",
                vec![prefix_id.into(), base.tenant_id.into(), l2_domain_id.into()],
            ),
            (
                "INSERT INTO ip_addresses (id,tenant_id,address,address_type,scope,management_state) VALUES ($1,$2,'198.51.100.10','unicast','global','managed')",
                vec![ip_address_id.into(), base.tenant_id.into()],
            ),
            (
                "INSERT INTO ip_assignments (id,tenant_id,interface_id,ip_address_id,l2_domain_id,vrf_id,prefix_id,assignment_type,management_state) VALUES ($1,$2,$3,$4,$5,NULL,$6,'secondary','managed')",
                vec![assignment_id.into(), base.tenant_id.into(), interface_id.into(), ip_address_id.into(), l2_domain_id.into(), prefix_id.into()],
            ),
            (
                "INSERT INTO resource_desired_states (id,tenant_id,resource_id,state,version,updated_by_principal_id,created_at,updated_at) VALUES ($1,$2,$3,$4::jsonb,1,$5,$6,$6)",
                vec![desired_state_id.into(), base.tenant_id.into(), resource_id.into(), desired_state.to_string().into(), base.principal_id.into(), now.into()],
            ),
            (
                "INSERT INTO device_observations (id,tenant_id,authorization_id,resource_id,adapter_id,protocol,observed_at,received_at,success,normalized_data) VALUES ($1,$2,$3,$4,'linux-native','ssh',$5,$5,true,$6::jsonb)",
                vec![observation_id.into(), base.tenant_id.into(), authorization_id.into(), resource_id.into(), now.into(), normalized.to_string().into()],
            ),
            (
                "INSERT INTO device_snapshots (id,tenant_id,resource_id,observation_id,normalized_data,created_at) VALUES ($1,$2,$3,$4,$5::jsonb,$6)",
                vec![snapshot_id.into(), base.tenant_id.into(), resource_id.into(), observation_id.into(), normalized.to_string().into(), now.into()],
            ),
            (
                "INSERT INTO drift_candidates (id,tenant_id,resource_id,observation_id,snapshot_id,path,desired_value,observed_value,status) VALUES ($1,$2,$3,$4,$5,'/network/addresses/198.51.100.10~124',$6::jsonb,$7::jsonb,'plan_requested')",
                vec![drift_id.into(), base.tenant_id.into(), resource_id.into(), observation_id.into(), snapshot_id.into(), json!(desired_address_state).to_string().into(), json!(observed_address_state).to_string().into()],
            ),
        ] {
            base.db
                .execute_raw(Statement::from_sql_and_values(
                    DatabaseBackend::Postgres,
                    sql,
                    values,
                ))
                .await
                .expect("insert IPAM-backed Interface Address Plan fixture record");
        }

        let authorization = discovery_authorization::Entity::find_by_id(authorization_id)
            .one(&base.db)
            .await
            .expect("read address fixture Authorization")
            .expect("address fixture Authorization exists");
        let source_path = "/network/addresses/198.51.100.10~124";
        let payload = json!({
            "drift_candidate_id":drift_id,
            "resource_id":resource_id,
            "observation_id":observation_id,
            "snapshot_id":snapshot_id,
            "path":source_path,
            "desired_value":desired_address_state,
            "observed_value":observed_address_state,
            "requested_by_principal_id":base.principal_id,
            "desired_state_id":desired_state_id,
            "desired_state_version":1,
            "desired_state_digest":reconciliation::digest_json(&desired_state).expect("digest address Desired State"),
            "discovery_authorization_id":authorization_id,
            "authorization_fingerprint":reconciliation::authorization_fingerprint(&authorization).expect("fingerprint address Authorization")
        });
        let fingerprint = reconciliation::request_fingerprint(base.tenant_id, &payload)
            .expect("fingerprint immutable Interface Address Plan Request");
        base.db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "INSERT INTO device_plan_requests (id,tenant_id,resource_id,drift_candidate_id,requested_by_principal_id,request_payload,request_fingerprint,status,created_at,updated_at) VALUES ($1,$2,$3,$4,$5,$6::jsonb,$7,'pending',$8,$8)",
                vec![request_id.into(), base.tenant_id.into(), resource_id.into(), drift_id.into(), base.principal_id.into(), payload.to_string().into(), fingerprint.into(), now.into()],
            ))
            .await
            .expect("insert immutable Interface Address Plan Request");
        let reconciliation =
            reconciliation::create_from_device_plan_request(&base.db, base.tenant_id, request_id)
                .await
                .expect("create Interface Address source Reconciliation");

        Fixture {
            db: base.db,
            peer_db: base.peer_db,
            scoped_database_url: base.scoped_database_url,
            tenant_id: base.tenant_id,
            principal_id: base.principal_id,
            approver_id: base.approver_id,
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

    async fn preview_and_approve_with_bridge(
        fixture: &Fixture,
        bridge: &dyn OperationsAdapterBridge,
    ) -> (Uuid, String) {
        let typed_plan = create_plan(fixture)
            .await
            .expect("create the bounded typed MTU Plan");
        let preview = operations::preview_plan(
            &fixture.db,
            bridge,
            fixture.tenant_id,
            fixture.principal_id,
            typed_plan.plan.id,
        )
        .await
        .expect("generate the rollback-capable Adapter Preview");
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

    async fn create_reconciliation_work_plan(
        fixture: &Fixture,
    ) -> (AuthContext, workplans::WorkPlan) {
        let context = AuthContext {
            principal_id: fixture.principal_id,
            tenant_id: fixture.tenant_id,
            kind: "user".into(),
            is_system_admin: true,
            session_id: Uuid::new_v4(),
        };
        let created = workplans::create_work_plan(
            &fixture.db,
            &context,
            CreateWorkPlan {
                client_request_id: None,
                title: "Approved Reconciliation MTU change".into(),
                description: None,
                work_type: Some("configuration".into()),
                priority: Some("high".into()),
                planned_start_at: None,
                planned_end_at: None,
                progress_mode: None,
            },
        )
        .await
        .expect("create WorkPlan for the approved Reconciliation");
        workplans::assign_work_plan(
            &fixture.db,
            &context,
            created.id,
            AssignWorkPlan {
                expected_version: created.version,
                principal_id: fixture.principal_id,
                assignment_kind: "responsible".into(),
                reason: None,
            },
        )
        .await
        .expect("assign a responsible WorkPlan owner");
        let after_assignment =
            workplans::get_work_plan_record(&fixture.db, fixture.tenant_id, created.id)
                .await
                .expect("read WorkPlan after assignment");
        workplans::add_resource_target(
            &fixture.db,
            &context,
            created.id,
            AddResourceTarget {
                expected_version: after_assignment.version,
                resource_id: fixture.resource_id,
                target_role: Some("target".into()),
            },
        )
        .await
        .expect("bind the one approved Resource as WorkPlan target");
        let after_target =
            workplans::get_work_plan_record(&fixture.db, fixture.tenant_id, created.id)
                .await
                .expect("read WorkPlan after adding its target");
        let planned = workplans::transition_work_plan(
            &fixture.db,
            &context,
            created.id,
            after_target.version,
            "plan",
            None,
        )
        .await
        .expect("plan the single-Resource WorkPlan");
        (context, planned)
    }

    async fn create_approved_reconciliation_task(
        fixture: &Fixture,
    ) -> (AuthContext, workplans::WorkPlan, workplans::WorkPlanTask) {
        let (context, plan) = create_reconciliation_work_plan(fixture).await;
        let task = reconciliation_execution::create_work_plan_task(
            &fixture.db,
            &context,
            fixture.reconciliation_id,
            CreateReconciliationTask {
                work_plan_id: plan.id,
                expected_work_plan_version: plan.version,
                client_request_id: Uuid::new_v4(),
            },
        )
        .await
        .expect("create the explicit approved Reconciliation Task");
        (context, plan, task)
    }

    async fn enqueue_approved_reconciliation_task(
        fixture: &Fixture,
    ) -> (
        AuthContext,
        workplans::WorkPlan,
        workplans::WorkPlanTask,
        Uuid,
    ) {
        let (context, plan, task) = create_approved_reconciliation_task(fixture).await;
        workplans::transition_work_plan(
            &fixture.db,
            &context,
            plan.id,
            plan.version + 1,
            "start",
            Some("Begin the explicitly approved MTU operation".into()),
        )
        .await
        .expect("start the WorkPlan after explicit Task creation");

        let mut registry = JobRegistry::new();
        registry
            .register(
                "resource.interface.mtu.set",
                JobRetrySafety::NonReplayable,
                DormantMtuJobHandler,
            )
            .expect("register a dormant test handler without executing device changes");
        let job = workplan_jobs::enqueue_task_job(
            &fixture.db,
            &context,
            task.id,
            task.version,
            None,
            false,
            &registry,
        )
        .await
        .expect("explicitly enqueue the single Task Job");
        (context, plan, task, job.job_id)
    }

    async fn seed_successful_operation_runs(
        fixture: &Fixture,
        job_id: Uuid,
        include_verify: bool,
        leave_indeterminate: bool,
    ) -> SeededSuccessfulOperationRuns {
        let plan_id: Uuid = fixture
            .db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT operation_plan_id FROM reconciliation_work_plan_task_bindings WHERE tenant_id=$1 AND reconciliation_id=$2",
                vec![fixture.tenant_id.into(), fixture.reconciliation_id.into()],
            ))
            .await
            .expect("read bound Operation Plan")
            .expect("Reconciliation binding exists")
            .try_get_by("operation_plan_id")
            .expect("decode Operation Plan identity");
        let lease_owner = Uuid::new_v4();
        let apply_run_id = Uuid::new_v4();
        let verify_run_id = Uuid::new_v4();
        let tx = fixture
            .db
            .begin()
            .await
            .expect("begin successful Run fixture");
        tx.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE jobs SET status='running',attempts=1,retry_safety='non_replayable',generation=1,lease_owner=$3,lease_until=clock_timestamp()+interval '1 hour',started_at=clock_timestamp(),updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND status='queued'",
            vec![fixture.tenant_id.into(), job_id.into(), lease_owner.into()],
        ))
        .await
        .expect("claim the non-replayable Job for this synthetic completed Attempt");
        tx.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO job_attempts (id,tenant_id,job_id,attempt_number,lease_owner,generation,status,retry_safety,external_started_at,started_at) VALUES ($1,$2,$3,1,$4,1,'running','non_replayable',clock_timestamp(),clock_timestamp())",
            vec![Uuid::new_v4().into(), fixture.tenant_id.into(), job_id.into(), lease_owner.into()],
        ))
        .await
        .expect("persist the Job Attempt and external-operation marker");
        let generation_row = tx
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT resource_execution_next_generation($1,$2) AS generation",
                vec![fixture.tenant_id.into(), fixture.resource_id.into()],
            ))
            .await
            .expect("advance the Resource ownership generation")
            .expect("Resource generation returned");
        let ownership_generation: i64 = generation_row
            .try_get_by("generation")
            .expect("decode Resource ownership generation");
        tx.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO resource_execution_ownerships (tenant_id,resource_id,owner_kind,job_id,job_attempt_number,job_generation,job_lease_owner,ownership_generation,state,work_plan_id,task_id,lease_expires_at) SELECT $1,$2,'job',$3,1,1,$4,$5,'active',link.work_plan_id,link.task_id,clock_timestamp()+interval '1 hour' FROM work_plan_task_jobs link WHERE link.tenant_id=$1 AND link.job_id=$3",
            vec![fixture.tenant_id.into(), fixture.resource_id.into(), job_id.into(), lease_owner.into(), ownership_generation.into()],
        ))
        .await
        .expect("retain the Job's Resource execution ownership");

        for (run_id, phase) in std::iter::once((apply_run_id, "apply"))
            .chain(include_verify.then_some((verify_run_id, "verify")))
        {
            tx.execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "INSERT INTO operation_runs (id,tenant_id,plan_id,phase,status,started_by_principal_id,summary,result,completed_at,execution_origin,job_id,job_attempt_number,job_generation,external_started_at) VALUES ($1,$2,$3,$4,'succeeded',$5,$6,'{}'::jsonb,clock_timestamp(),'job',$7,1,1,clock_timestamp())",
                vec![run_id.into(), fixture.tenant_id.into(), plan_id.into(), phase.into(), fixture.principal_id.into(), format!("Synthetic persisted {phase} success").into(), job_id.into()],
            ))
            .await
            .expect("persist a completed Job-origin Operation Run");
        }
        tx.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE operation_plans SET status='verified',updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
            vec![fixture.tenant_id.into(), plan_id.into()],
        ))
        .await
        .expect("persist the successful Verify Plan state");

        if leave_indeterminate {
            tx.execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE job_attempts SET status='indeterminate',finished_at=clock_timestamp(),error_code='lease_lost',error_message='synthetic Core stop after successful Operation Runs' WHERE tenant_id=$1 AND job_id=$2 AND attempt_number=1 AND generation=1",
                vec![fixture.tenant_id.into(), job_id.into()],
            ))
            .await
            .expect("record the lost Job Attempt lease");
            tx.execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE jobs SET status='indeterminate',lease_owner=NULL,lease_until=NULL,last_error_code='lease_lost',last_error_message='synthetic Core stop after successful Operation Runs',updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND status='running'",
                vec![fixture.tenant_id.into(), job_id.into()],
            ))
            .await
            .expect("preserve the Job as Indeterminate");
            tx.execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE resource_execution_ownerships SET state='indeterminate',lease_expires_at='infinity'::timestamptz,heartbeat_at=clock_timestamp() WHERE tenant_id=$1 AND resource_id=$2 AND job_id=$3 AND job_lease_owner=$4",
                vec![fixture.tenant_id.into(), fixture.resource_id.into(), job_id.into(), lease_owner.into()],
            ))
            .await
            .expect("retain the Resource fence as Indeterminate");
            tx.execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "INSERT INTO event_outbox (id,tenant_id,event_key,event_type,aggregate_type,aggregate_id,payload) VALUES ($1,$2,$3,'job.indeterminate','job',$4,$5::jsonb)",
                vec![Uuid::new_v4().into(), fixture.tenant_id.into(), format!("job:{job_id}:indeterminate:1").into(), job_id.into(), json!({"job_id":job_id,"status":"indeterminate","reason":"synthetic_core_stop_after_external_operation"}).to_string().into()],
            ))
            .await
            .expect("persist the durable Indeterminate projection event");
        }
        tx.commit()
            .await
            .expect("commit synthetic successful Operation Runs");

        SeededSuccessfulOperationRuns {
            runs: reconciliation_execution::SuccessfulOperationRuns {
                job_id,
                job_attempt_number: 1,
                job_generation: 1,
                apply_run_id,
                verify_run_id,
            },
            lease_owner,
        }
    }

    async fn mark_job_indeterminate_after_failed_readback_persistence(
        fixture: &Fixture,
        job_id: Uuid,
        lease_owner: Uuid,
    ) {
        let tx = fixture
            .db
            .begin()
            .await
            .expect("begin simulated Job lease-loss transition");
        tx.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE job_attempts SET status='indeterminate',finished_at=clock_timestamp(),error_code='lease_lost',error_message='read-back persistence could not be committed' WHERE tenant_id=$1 AND job_id=$2 AND attempt_number=1 AND generation=1 AND status='running'",
            vec![fixture.tenant_id.into(), job_id.into()],
        ))
        .await
        .expect("preserve the completed external Attempt as Indeterminate");
        tx.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE jobs SET status='indeterminate',lease_owner=NULL,lease_until=NULL,last_error_code='lease_lost',last_error_message='read-back persistence could not be committed',updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2 AND status='running'",
            vec![fixture.tenant_id.into(), job_id.into()],
        ))
        .await
        .expect("preserve the non-replayable Job as Indeterminate");
        tx.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE resource_execution_ownerships SET state='indeterminate',lease_expires_at='infinity'::timestamptz WHERE tenant_id=$1 AND resource_id=$2 AND job_id=$3 AND job_lease_owner=$4",
            vec![fixture.tenant_id.into(), fixture.resource_id.into(), job_id.into(), lease_owner.into()],
        ))
        .await
        .expect("retain the Resource execution fence");
        tx.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO event_outbox (id,tenant_id,event_key,event_type,aggregate_type,aggregate_id,payload) VALUES ($1,$2,$3,'job.indeterminate','job',$4,$5::jsonb)",
            vec![Uuid::new_v4().into(), fixture.tenant_id.into(), format!("job:{job_id}:indeterminate:1").into(), job_id.into(), json!({"job_id":job_id,"status":"indeterminate","reason":"readback_persistence_failure"}).to_string().into()],
        ))
        .await
        .expect("persist the Indeterminate projection event");
        tx.commit().await.expect("commit simulated lease loss");
    }

    async fn project_latest_job_event(fixture: &Fixture, job_id: Uuid, event_type: &str) {
        let row = fixture
            .db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT id,tenant_id,event_key,event_type,aggregate_type,aggregate_id,payload,attempts,generation FROM event_outbox WHERE tenant_id=$1 AND aggregate_type='job' AND aggregate_id=$2 AND event_type=$3 ORDER BY created_at DESC,id DESC LIMIT 1",
                vec![fixture.tenant_id.into(), job_id.into(), event_type.into()],
            ))
            .await
            .expect("read persisted Job reconciliation event")
            .expect("recovery outbox event exists");
        let event = crate::jobs::OutboxEvent {
            id: row.try_get_by("id").expect("event id"),
            tenant_id: row.try_get_by("tenant_id").expect("event tenant"),
            event_key: row.try_get_by("event_key").expect("event key"),
            event_type: row.try_get_by("event_type").expect("event type"),
            aggregate_type: row.try_get_by("aggregate_type").expect("aggregate type"),
            aggregate_id: row.try_get_by("aggregate_id").expect("aggregate id"),
            payload: row.try_get_by("payload").expect("event payload"),
            attempts: row.try_get_by("attempts").expect("event attempts"),
            generation: row.try_get_by("generation").expect("event generation"),
            lease_owner: Uuid::new_v4(),
            lease_until: Utc::now() + chrono::Duration::minutes(1),
        };
        workplan_jobs::project_job_event(&fixture.db, &event)
            .await
            .expect("project recovered Job outcome to WorkPlan and Reconciliation");
    }

    async fn project_reconciliation_job_event(
        fixture: &Fixture,
        task_id: Uuid,
        job_id: Uuid,
        job_status: &str,
        event_type: &str,
        event_payload: serde_json::Value,
    ) {
        let tx = fixture
            .db
            .begin()
            .await
            .expect("begin Job projection transaction");
        reconciliation_execution::project_job_event_in(
            &tx,
            reconciliation_execution::JobEventProjection {
                tenant_id: fixture.tenant_id,
                task_id,
                job_id,
                requested_by_principal_id: fixture.principal_id,
                job_status,
                event_type,
                event_payload: &event_payload,
            },
        )
        .await
        .expect("project the Job outcome into Reconciliation");
        tx.commit().await.expect("commit Job projection");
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
            // F/E/D/C/B/A depend on this provenance schema, so attempt their
            // rollback before reaching A's protected Down step.
            Migrator::down(&fixture.db, Some(6)).await.is_err(),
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
    async fn reconciliation_plan_maps_ipam_backed_interface_address_and_hands_off_non_replayable_job()
     {
        let add_fixture = interface_address_fixture("static", "absent").await;
        let add_plan = create_plan(&add_fixture)
            .await
            .expect("map the IPAM-backed IPv4 Add Drift to a typed Plan");
        assert_eq!(
            add_plan.plan.desired_state,
            json!({
                "action":"add_address",
                "interface":"eth0",
                "address":"198.51.100.10/24",
                "scope":"global"
            })
        );
        let add_binding = add_plan
            .plan
            .reconciliation_binding
            .as_ref()
            .expect("Add Plan retains immutable Interface provenance");
        assert_eq!(
            add_binding["interface_id"],
            add_fixture.interface_id.to_string()
        );
        assert_eq!(
            add_binding["source_observation_json_pointer"],
            "/network/addresses/198.51.100.10~124"
        );

        let add_preview = operations::preview_plan(
            &add_fixture.db,
            &PreviewOnlyBridge,
            add_fixture.tenant_id,
            add_fixture.principal_id,
            add_plan.plan.id,
        )
        .await
        .expect("Preview the bounded IPv4 Add Plan");
        assert_eq!(add_preview.plan.risk_level, "high");
        assert!(add_preview.plan.approval_required);
        assert!(!add_preview.plan.management_connection_risk);
        let add_digest = add_preview
            .plan
            .plan_digest
            .clone()
            .expect("Add Preview Digest");
        operations::approve_plan(
            &add_fixture.db,
            add_fixture.tenant_id,
            add_fixture.approver_id,
            add_plan.plan.id,
            operations::ApprovePlan {
                plan_digest: add_digest,
                decision: "approved".into(),
                comment: Some("Approve the typed IPAM-backed Add".into()),
            },
        )
        .await
        .expect("a second human Principal approves the exact Add Preview");

        let (context, work_plan, task) = create_approved_reconciliation_task(&add_fixture).await;
        assert_eq!(task.task_kind, "resource.interface.address.mutate");
        workplans::transition_work_plan(
            &add_fixture.db,
            &context,
            work_plan.id,
            work_plan.version + 1,
            "start",
            Some("Start the explicitly approved Interface Address task".into()),
        )
        .await
        .expect("start WorkPlan after Add approval");
        let mut registry = JobRegistry::new();
        registry
            .register(
                "resource.interface.address.mutate",
                JobRetrySafety::NonReplayable,
                DormantMtuJobHandler,
            )
            .expect("register a dormant address Job handler for handoff verification");
        let job = workplan_jobs::enqueue_task_job(
            &add_fixture.db,
            &context,
            task.id,
            task.version,
            None,
            false,
            &registry,
        )
        .await
        .expect("handoff the approved address Task to one NonReplayable Job");
        assert_eq!(job.kind, "resource.interface.address.mutate");
        assert_eq!(job.status, "queued");
        assert_eq!(
            reconciliation::get(
                &add_fixture.db,
                add_fixture.tenant_id,
                add_fixture.reconciliation_id,
            )
            .await
            .expect("read Add Reconciliation after handoff")
            .status,
            ReconciliationState::Executing.as_str()
        );
        assert_eq!(
            after_count(
                &add_fixture.db,
                "SELECT count(*)::bigint AS count FROM operation_runs WHERE tenant_id=$1",
                add_fixture.tenant_id,
            )
            .await,
            0,
            "enqueue must not execute a device mutation"
        );

        let remove_fixture = interface_address_fixture("absent", "static").await;
        let (remove_plan_id, _) = preview_and_approve(&remove_fixture).await;
        let remove_plan =
            operations::get_plan(&remove_fixture.db, remove_fixture.tenant_id, remove_plan_id)
                .await
                .expect("read the approved Remove Plan");
        assert_eq!(
            remove_plan.plan.desired_state,
            json!({
                "action":"remove_address",
                "interface":"eth0",
                "address":"198.51.100.10/24"
            })
        );
        assert_eq!(remove_plan.plan.risk_level, "critical");
        assert!(remove_plan.plan.management_connection_risk);
        assert!(remove_plan.plan.approval_required);
        assert!(remove_plan.approvals.iter().any(|approval| {
            approval.currently_valid && approval.approver_principal_id == remove_fixture.approver_id
        }));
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
        // Roll back F/E/D before reaching C, whose columns this test inspects.
        Migrator::down(&fixture.db, Some(4))
            .await
            .expect("rollback Phase 3.3-F/E/D/C migrations with no linked Plans");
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
        // Phase 3.3-D is layered on top of C, so roll F/E/D/C back before
        // checking that the typed-plan columns from C are absent.
        let down = Migrator::down(&fixture.db, Some(4)).await;
        assert!(
            down.is_ok(),
            "roll back Phase 3.3-F/E/D/C migrations: {down:?}"
        );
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

        let down = Migrator::down(&fixture.db, Some(3)).await;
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
        let down = Migrator::down(&fixture.db, Some(3)).await;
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

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn phase3_3_e_task_creation_is_explicit_and_workplan_cancellation_is_atomic() {
        let fixture = fixture(1500, 9000, 9000).await;
        preview_and_approve(&fixture).await;
        let (context, plan, task) = create_approved_reconciliation_task(&fixture).await;

        assert_eq!(task.task_type, "automated");
        assert_eq!(task.task_kind, "resource.interface.mtu.set");
        let bound = reconciliation::get(&fixture.db, fixture.tenant_id, fixture.reconciliation_id)
            .await
            .expect("read bound Reconciliation");
        assert_eq!(
            task.task_payload,
            json!({"operation_plan_id":bound.plan_id,"plan_digest":bound.plan_digest})
        );
        assert_eq!(
            after_count(
                &fixture.db,
                "SELECT count(*)::bigint AS count FROM jobs WHERE tenant_id=$1",
                fixture.tenant_id,
            )
            .await,
            0,
            "creating the Task must not enqueue a Job"
        );
        assert_eq!(bound.status, ReconciliationState::ReadyToExecute.as_str());
        assert_eq!(bound.work_plan_id, Some(plan.id));
        assert_eq!(bound.work_plan_task_id, Some(task.id));

        let current_plan = workplans::get_work_plan_record(&fixture.db, fixture.tenant_id, plan.id)
            .await
            .expect("read WorkPlan before cancellation");
        let cancelled = workplans::transition_work_plan(
            &fixture.db,
            &context,
            plan.id,
            current_plan.version,
            "cancel",
            Some("Cancel the approved change before Job enqueue".into()),
        )
        .await
        .expect("cancel the WorkPlan and its pending Reconciliation Task atomically");
        assert_eq!(cancelled.status, "cancelled");
        let task_after_cancel = workplans::get_task(&fixture.db, fixture.tenant_id, task.id)
            .await
            .expect("read cancelled Reconciliation Task");
        assert_eq!(task_after_cancel.status, "cancelled");
        let reconciliation_after_cancel =
            reconciliation::get(&fixture.db, fixture.tenant_id, fixture.reconciliation_id)
                .await
                .expect("read cancelled Reconciliation");
        assert_eq!(
            reconciliation_after_cancel.status,
            ReconciliationState::Cancelled.as_str()
        );
        assert_eq!(
            after_count(
                &fixture.db,
                "SELECT count(*)::bigint AS count FROM jobs WHERE tenant_id=$1",
                fixture.tenant_id,
            )
            .await,
            0
        );
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn phase3_3_e_task_creation_is_idempotent_and_one_per_reconciliation() {
        let fixture = fixture(1500, 9000, 9000).await;
        preview_and_approve(&fixture).await;
        let (context, plan) = create_reconciliation_work_plan(&fixture).await;
        let client_request_id = Uuid::new_v4();
        let input = CreateReconciliationTask {
            work_plan_id: plan.id,
            expected_work_plan_version: plan.version,
            client_request_id,
        };

        let first = reconciliation_execution::create_work_plan_task(
            &fixture.db,
            &context,
            fixture.reconciliation_id,
            input,
        )
        .await
        .expect("create the one approved Reconciliation Task");
        let duplicate = reconciliation_execution::create_work_plan_task(
            &fixture.db,
            &context,
            fixture.reconciliation_id,
            input,
        )
        .await
        .expect("repeat the same idempotent Task creation request");
        assert_eq!(duplicate.id, first.id);

        let current_plan = workplans::get_work_plan_record(&fixture.db, fixture.tenant_id, plan.id)
            .await
            .expect("read WorkPlan after Task creation");
        let second_request = reconciliation_execution::create_work_plan_task(
            &fixture.db,
            &context,
            fixture.reconciliation_id,
            CreateReconciliationTask {
                work_plan_id: plan.id,
                expected_work_plan_version: current_plan.version,
                client_request_id: Uuid::new_v4(),
            },
        )
        .await;
        assert!(
            second_request.is_err(),
            "a second client request cannot create another Task for the same Reconciliation"
        );
        assert_eq!(
            after_count(
                &fixture.db,
                "SELECT count(*)::bigint AS count FROM work_plan_tasks WHERE tenant_id=$1 AND task_kind='resource.interface.mtu.set'",
                fixture.tenant_id,
            )
            .await,
            1
        );
        assert_eq!(
            after_count(
                &fixture.db,
                "SELECT count(*)::bigint AS count FROM reconciliation_work_plan_task_bindings WHERE tenant_id=$1",
                fixture.tenant_id,
            )
            .await,
            1
        );
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn phase3_3_e_explicit_enqueue_hands_off_to_one_job_and_moves_reconciliation_to_executing()
     {
        let fixture = fixture(1500, 9000, 9000).await;
        preview_and_approve(&fixture).await;
        let (context, plan, task) = create_approved_reconciliation_task(&fixture).await;
        workplans::transition_work_plan(
            &fixture.db,
            &context,
            plan.id,
            plan.version + 1,
            "start",
            Some("Begin the explicitly approved MTU operation".into()),
        )
        .await
        .expect("start the WorkPlan after explicit Task creation");

        let mut registry = JobRegistry::new();
        registry
            .register(
                "resource.interface.mtu.set",
                JobRetrySafety::NonReplayable,
                DormantMtuJobHandler,
            )
            .expect("register a dormant test handler without executing device changes");
        let job = workplan_jobs::enqueue_task_job(
            &fixture.db,
            &context,
            task.id,
            task.version,
            None,
            false,
            &registry,
        )
        .await
        .expect("explicitly enqueue the single Task Job");
        assert_eq!(job.kind, "resource.interface.mtu.set");
        assert_eq!(job.status, "queued");

        let duplicate = workplan_jobs::enqueue_task_job(
            &fixture.db,
            &context,
            task.id,
            task.version,
            None,
            false,
            &registry,
        )
        .await
        .expect("repeated enqueue returns the existing Job");
        assert_eq!(duplicate.job_id, job.job_id);
        assert_eq!(
            after_count(
                &fixture.db,
                "SELECT count(*)::bigint AS count FROM jobs WHERE tenant_id=$1",
                fixture.tenant_id,
            )
            .await,
            1,
            "repeated enqueue must not create a second Job"
        );
        assert_eq!(
            after_count(
                &fixture.db,
                "SELECT count(*)::bigint AS count FROM operation_runs WHERE tenant_id=$1",
                fixture.tenant_id,
            )
            .await,
            0,
            "enqueue must not execute an Operation"
        );
        let executing =
            reconciliation::get(&fixture.db, fixture.tenant_id, fixture.reconciliation_id)
                .await
                .expect("read Reconciliation after atomic Job handoff");
        assert_eq!(executing.status, ReconciliationState::Executing.as_str());
        assert_eq!(executing.job_id, Some(job.job_id));
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn phase3_3_e_indeterminate_human_resolution_updates_reconciliation_and_schedules_readback()
     {
        let fixture = fixture(1500, 9000, 9000).await;
        preview_and_approve(&fixture).await;
        let (_context, _plan, task, job_id) = enqueue_approved_reconciliation_task(&fixture).await;

        project_reconciliation_job_event(
            &fixture,
            task.id,
            job_id,
            "indeterminate",
            "job.indeterminate",
            json!({}),
        )
        .await;
        let indeterminate =
            reconciliation::get(&fixture.db, fixture.tenant_id, fixture.reconciliation_id)
                .await
                .expect("read Indeterminate Reconciliation");
        assert_eq!(
            indeterminate.status,
            ReconciliationState::Indeterminate.as_str()
        );

        project_reconciliation_job_event(
            &fixture,
            task.id,
            job_id,
            "retry_waiting",
            "job.reconciled",
            json!({"decision":"confirmed_not_applied"}),
        )
        .await;
        let retrying =
            reconciliation::get(&fixture.db, fixture.tenant_id, fixture.reconciliation_id)
                .await
                .expect("read Reconciliation after confirmed-not-applied resolution");
        assert_eq!(retrying.status, ReconciliationState::Executing.as_str());
        assert_eq!(
            after_count(
                &fixture.db,
                "SELECT count(*)::bigint AS count FROM reconciliation_verification_leases WHERE tenant_id=$1",
                fixture.tenant_id,
            )
            .await,
            0,
            "confirmed-not-applied must not schedule convergence read-back"
        );

        project_reconciliation_job_event(
            &fixture,
            task.id,
            job_id,
            "indeterminate",
            "job.indeterminate",
            json!({}),
        )
        .await;
        project_reconciliation_job_event(
            &fixture,
            task.id,
            job_id,
            "succeeded",
            "job.reconciled",
            json!({"decision":"confirmed_succeeded"}),
        )
        .await;
        let verifying =
            reconciliation::get(&fixture.db, fixture.tenant_id, fixture.reconciliation_id)
                .await
                .expect("read Reconciliation after confirmed-success resolution");
        assert_eq!(
            verifying.status,
            ReconciliationState::VerificationPending.as_str()
        );
        assert_eq!(
            after_count(
                &fixture.db,
                "SELECT count(*)::bigint AS count FROM reconciliation_verification_leases WHERE tenant_id=$1",
                fixture.tenant_id,
            )
            .await,
            1,
            "confirmed-success schedules read-only verification"
        );
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn phase3_3_e_workplan_cannot_close_while_post_apply_readback_is_pending() {
        let fixture = fixture(1500, 9000, 9000).await;
        preview_and_approve(&fixture).await;
        let (context, plan, task, _job_id) = enqueue_approved_reconciliation_task(&fixture).await;

        let tx = fixture
            .db
            .begin()
            .await
            .expect("begin read-back fixture transaction");
        let current =
            reconciliation::get(&fixture.db, fixture.tenant_id, fixture.reconciliation_id)
                .await
                .expect("read executing Reconciliation");
        reconciliation::transition_in(
            &tx,
            reconciliation::ReconciliationTransitionCommand {
                tenant_id: fixture.tenant_id,
                reconciliation_id: fixture.reconciliation_id,
                expected_state: ReconciliationState::Executing,
                expected_revision: current.revision,
                next_state: ReconciliationState::VerificationPending,
                actor_principal_id: fixture.principal_id,
                metadata: json!({"stage":"test_post_apply_readback_pending"}),
                links: reconciliation::ReconciliationLinks::default(),
            },
        )
        .await
        .expect("mark the successful Job as awaiting fresh Discovery");
        tx.execute_unprepared(&format!(
            "INSERT INTO reconciliation_verification_leases (tenant_id,reconciliation_id,verification_started_at) VALUES ('{}','{}',clock_timestamp())",
            fixture.tenant_id, fixture.reconciliation_id
        ))
        .await
        .expect("create durable read-back lease");
        tx.execute_unprepared(&format!(
            "UPDATE work_plan_tasks SET status='succeeded',result_summary='Job succeeded, read-back pending',version=version+1,updated_at=clock_timestamp() WHERE tenant_id='{}' AND id='{}' AND status='running'",
            fixture.tenant_id, task.id
        ))
        .await
        .expect("project the successful mutation Job onto its Task");
        tx.commit().await.expect("commit read-back pending fixture");

        let current_plan = workplans::get_work_plan_record(&fixture.db, fixture.tenant_id, plan.id)
            .await
            .expect("read WorkPlan before close attempts");
        assert!(
            workplans::transition_work_plan(
                &fixture.db,
                &context,
                plan.id,
                current_plan.version,
                "cancel",
                Some("Attempt to close before Discovery completes".into()),
            )
            .await
            .is_err()
        );
        assert!(
            workplans::transition_work_plan(
                &fixture.db,
                &context,
                plan.id,
                current_plan.version,
                "fail",
                Some("Attempt to fail before Discovery completes".into()),
            )
            .await
            .is_err()
        );
        assert!(
            workplans::complete_work_plan(
                &fixture.db,
                &context,
                plan.id,
                workplans::CompleteWorkPlan {
                    expected_version: current_plan.version,
                    result_summary: "Attempt to complete before Discovery finishes".into(),
                    completion_notes: None,
                },
                None,
                None,
            )
            .await
            .is_err()
        );

        let unchanged = workplans::get_work_plan_record(&fixture.db, fixture.tenant_id, plan.id)
            .await
            .expect("read WorkPlan after rejected close attempts");
        assert_eq!(unchanged.status, "in_progress");
        let verifying =
            reconciliation::get(&fixture.db, fixture.tenant_id, fixture.reconciliation_id)
                .await
                .expect("read preserved post-Apply Reconciliation");
        assert_eq!(
            verifying.status,
            ReconciliationState::VerificationPending.as_str()
        );
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn phase3_3_e_worker_honors_cancellation_before_apply() {
        let fixture = fixture(1500, 9000, 9000).await;
        preview_and_approve(&fixture).await;
        let (_context, _work_plan, task, job_id) =
            enqueue_approved_reconciliation_task(&fixture).await;

        let mut registry = JobRegistry::new();
        registry
            .register(
                "resource.interface.mtu.set",
                JobRetrySafety::NonReplayable,
                CancelBeforeApplyHandler {
                    db: fixture.db.clone(),
                },
            )
            .expect("register the pre-Apply cancellation test handler");
        let worker = JobWorker::new(
            fixture.db.clone(),
            registry,
            WorkerConfig {
                poll_interval: Duration::from_millis(50),
                lease_duration: Duration::from_secs(4),
                heartbeat_interval: Duration::from_millis(100),
                base_backoff: Duration::from_millis(100),
                max_backoff: Duration::from_secs(1),
            },
        )
        .expect("create a short-lease integration Worker");

        assert_eq!(
            worker.run_once().await.expect("run pre-Apply cancellation"),
            WorkerTick::Processed {
                job_id,
                status: "cancelled"
            }
        );
        assert_eq!(
            crate::jobs::get_job(&fixture.db, fixture.tenant_id, job_id)
                .await
                .expect("read cancelled Job")
                .expect("Job exists")
                .status,
            "cancelled"
        );
        assert_eq!(
            after_count(
                &fixture.db,
                &format!(
                    "SELECT count(*)::bigint AS count FROM operation_runs WHERE tenant_id=$1 AND job_id='{}'",
                    job_id
                ),
                fixture.tenant_id,
            )
            .await,
            0,
            "pre-Apply cancellation must create no Operation Run"
        );

        project_latest_job_event(&fixture, job_id, "job.cancelled").await;
        assert_eq!(
            reconciliation::get(&fixture.db, fixture.tenant_id, fixture.reconciliation_id)
                .await
                .expect("read cancelled Reconciliation")
                .status,
            ReconciliationState::Cancelled.as_str()
        );
        let tasks = workplans::list_tasks(&fixture.db, fixture.tenant_id, task.work_plan_id, 10, 0)
            .await
            .expect("read cancelled WorkPlan Task");
        assert_eq!(
            tasks
                .iter()
                .find(|row| row.id == task.id)
                .expect("Task exists")
                .status,
            "cancelled"
        );
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn phase3_3_e_worker_completes_verify_and_readback_after_apply_cancellation() {
        let fixture = fixture(1500, 9000, 9000).await;
        preview_and_approve(&fixture).await;
        let (_context, work_plan, task, job_id) =
            enqueue_approved_reconciliation_task(&fixture).await;
        let operation_plan_id: Uuid = fixture
            .db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT operation_plan_id FROM reconciliation_work_plan_task_bindings WHERE tenant_id=$1 AND task_id=$2",
                vec![fixture.tenant_id.into(), task.id.into()],
            ))
            .await
            .expect("read the immutable Operation Plan binding")
            .expect("Task binding exists")
            .try_get_by("operation_plan_id")
            .expect("decode Operation Plan ID");

        let mut registry = JobRegistry::new();
        registry
            .register(
                "resource.interface.mtu.set",
                JobRetrySafety::NonReplayable,
                ApplyVerifyCancelHandler {
                    db: fixture.db.clone(),
                    task_id: task.id,
                    resource_id: fixture.resource_id,
                    principal_id: fixture.principal_id,
                    operation_plan_id,
                },
            )
            .expect("register the post-Apply cancellation test handler");
        let worker = JobWorker::new(
            fixture.db.clone(),
            registry,
            WorkerConfig {
                poll_interval: Duration::from_millis(50),
                lease_duration: Duration::from_secs(4),
                heartbeat_interval: Duration::from_millis(100),
                base_backoff: Duration::from_millis(100),
                max_backoff: Duration::from_secs(1),
            },
        )
        .expect("create a short-lease integration Worker");

        assert_eq!(
            worker
                .run_once()
                .await
                .expect("continue Verify after post-Apply cancellation"),
            WorkerTick::Processed {
                job_id,
                status: "succeeded"
            }
        );
        let job = crate::jobs::get_job(&fixture.db, fixture.tenant_id, job_id)
            .await
            .expect("read succeeded post-Apply Job")
            .expect("Job exists");
        assert_eq!(job.status, "succeeded");
        assert!(job.cancel_requested_at.is_some());
        assert_eq!(job.attempts, 1, "successful Verify must not create a retry");
        assert_eq!(
            job.result
                .as_ref()
                .and_then(|value| value.get("readback_required")),
            Some(&json!(true))
        );
        assert_eq!(
            after_count(
                &fixture.db,
                &format!(
                    "SELECT count(*)::bigint AS count FROM operation_runs WHERE tenant_id=$1 AND job_id='{}' AND status='succeeded' AND phase IN ('apply','verify')",
                    job_id
                ),
                fixture.tenant_id,
            )
            .await,
            2,
            "post-Apply cancellation must still complete both Operation phases"
        );
        assert_eq!(
            reconciliation::get(&fixture.db, fixture.tenant_id, fixture.reconciliation_id)
                .await
                .expect("read post-Apply Reconciliation")
                .status,
            ReconciliationState::VerificationPending.as_str()
        );
        assert_eq!(
            after_count(
                &fixture.db,
                &format!(
                    "SELECT count(*)::bigint AS count FROM reconciliation_verification_leases WHERE tenant_id=$1 AND reconciliation_id='{}'",
                    fixture.reconciliation_id
                ),
                fixture.tenant_id,
            )
            .await,
            1,
            "successful Verify must leave a durable read-back lease"
        );

        project_latest_job_event(&fixture, job_id, "job.succeeded").await;
        let projected_plan =
            workplans::get_work_plan_record(&fixture.db, fixture.tenant_id, work_plan.id)
                .await
                .expect("read WorkPlan after successful Job projection");
        assert!(matches!(
            projected_plan.status.as_str(),
            "in_progress" | "verification"
        ));
        let tasks = workplans::list_tasks(&fixture.db, fixture.tenant_id, work_plan.id, 10, 0)
            .await
            .expect("read WorkPlan Tasks after successful Job projection");
        assert_eq!(
            tasks
                .iter()
                .find(|row| row.id == task.id)
                .expect("Task exists")
                .status,
            "succeeded"
        );
        assert_eq!(
            reconciliation::get(&fixture.db, fixture.tenant_id, fixture.reconciliation_id)
                .await
                .expect("read Reconciliation after successful Job projection")
                .status,
            ReconciliationState::VerificationPending.as_str()
        );
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn phase3_3_e_worker_rolls_back_after_verify_failure() {
        let fixture = fixture(1500, 9000, 9000).await;
        let phase_calls = Arc::new(Mutex::new(Vec::new()));
        let bridge = Arc::new(RollbackTestBridge {
            db: fixture.db.clone(),
            phase_calls: phase_calls.clone(),
        });
        let (_operation_plan_id, _digest) =
            preview_and_approve_with_bridge(&fixture, bridge.as_ref()).await;
        let (context, work_plan, task) = create_approved_reconciliation_task(&fixture).await;
        workplans::transition_work_plan(
            &fixture.db,
            &context,
            work_plan.id,
            work_plan.version + 1,
            "start",
            Some("Run the synthetic Apply / Verify / Rollback test".into()),
        )
        .await
        .expect("start the approved WorkPlan");

        // Operations requires a per-Resource enrollment identity to create
        // the durable command fence. This private synthetic config satisfies
        // that identity check only. The fake bridge never opens the socket or
        // dispatches a Device Agent command.
        let agent_config_dir = std::env::temp_dir().join(format!(
            "marron-test-agent-config-{}",
            Uuid::new_v4().simple()
        ));
        fs::create_dir(&agent_config_dir).expect("create synthetic Agent config directory");
        fs::set_permissions(&agent_config_dir, fs::Permissions::from_mode(0o700))
            .expect("restrict synthetic Agent config directory permissions");
        let config_path = agent_config_dir.join(format!("{}.json", fixture.resource_id));
        fs::write(
            &config_path,
            serde_json::to_vec(&json!({
                "tenant_id":fixture.tenant_id,
                "resource_id":fixture.resource_id,
                "device_identity":Uuid::new_v4(),
                "device_epoch":Uuid::new_v4(),
                "socket_path":format!("/tmp/marron-test-{}.sock", Uuid::new_v4()),
                "shared_key_file":format!("/tmp/marron-test-{}.key", Uuid::new_v4())
            }))
            .expect("encode synthetic Agent config"),
        )
        .expect("write synthetic Agent config");
        fs::set_permissions(&config_path, fs::Permissions::from_mode(0o600))
            .expect("restrict synthetic Agent config file permissions");
        let previous_agent_config_dir = std::env::var_os("MARRON_DEVICE_AGENT_CONFIG_DIR");
        unsafe {
            std::env::set_var("MARRON_DEVICE_AGENT_CONFIG_DIR", &agent_config_dir);
        }

        let mut registry = JobRegistry::new();
        registry
            .register(
                "resource.interface.mtu.set",
                JobRetrySafety::NonReplayable,
                crate::job_handlers::mutations::LinuxInterfaceMtuSetHandler::new(
                    fixture.db.clone(),
                    bridge,
                ),
            )
            .expect("register the real MTU mutation handler with a synthetic Operations bridge");
        let job = workplan_jobs::enqueue_task_job(
            &fixture.db,
            &context,
            task.id,
            task.version,
            None,
            false,
            &registry,
        )
        .await
        .expect("enqueue the approved Reconciliation Task");
        let worker = JobWorker::new(
            fixture.db.clone(),
            registry,
            WorkerConfig {
                poll_interval: Duration::from_millis(50),
                lease_duration: Duration::from_secs(8),
                heartbeat_interval: Duration::from_millis(100),
                base_backoff: Duration::from_millis(100),
                max_backoff: Duration::from_secs(1),
            },
        )
        .expect("create a short-lease integration Worker");

        let worker_outcome = worker
            .run_once()
            .await
            .expect("run Apply, failed Verify, and Rollback");
        project_latest_job_event(&fixture, job.job_id, "job.failed").await;
        let phase_calls = phase_calls
            .lock()
            .expect("read synthetic phase calls")
            .clone();
        let job_record = crate::jobs::get_job(&fixture.db, fixture.tenant_id, job.job_id)
            .await
            .expect("read compensated Job")
            .expect("Job exists");
        let runs: Vec<(String, String, Option<String>, serde_json::Value)> = fixture
            .db
            .query_all_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT phase,status,error,result FROM operation_runs WHERE tenant_id=$1 AND job_id=$2 ORDER BY started_at,id",
                vec![fixture.tenant_id.into(), job.job_id.into()],
            ))
            .await
            .expect("read persisted Apply, Verify, and Rollback Runs")
            .into_iter()
            .map(|row| {
                (
                    row.try_get_by("phase").expect("decode Operation phase"),
                    row.try_get_by("status").expect("decode Operation status"),
                    row.try_get_by("error").expect("decode Operation error"),
                    row.try_get_by("result").expect("decode Operation result"),
                )
            })
            .collect();
        let device_commands: Vec<(String, String, Option<String>)> = fixture
            .db
            .query_all_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT phase,status,result_summary FROM operation_device_commands WHERE tenant_id=$1 AND plan_id=$2 ORDER BY created_at,id",
                vec![fixture.tenant_id.into(), _operation_plan_id.into()],
            ))
            .await
            .expect("read fenced synthetic Device Agent command records")
            .into_iter()
            .map(|row| (
                row.try_get_by("phase").expect("decode command phase"),
                row.try_get_by("status").expect("decode command status"),
                row.try_get_by("result_summary").expect("decode command summary"),
            ))
            .collect();
        assert_eq!(
            worker_outcome,
            WorkerTick::Processed {
                job_id: job.job_id,
                status: "failed"
            },
            "expected a known compensated failure. Job={:?}, Runs={runs:?}, Commands={device_commands:?}",
            (
                job_record.status.as_str(),
                job_record.last_error_code.as_deref(),
                job_record.last_error_message.as_deref()
            )
        );
        assert_eq!(
            phase_calls,
            vec!["backup", "apply", "verify", "rollback"],
            "the approved compensation must follow the known Verify mismatch. Job={:?}, Runs={runs:?}",
            (
                job_record.status.as_str(),
                job_record.last_error_code.as_deref(),
                job_record.last_error_message.as_deref()
            )
        );
        assert_eq!(
            runs.iter()
                .map(|(phase, status, _, _)| (phase.as_str(), status.as_str()))
                .collect::<Vec<_>>(),
            vec![
                ("apply", "succeeded"),
                ("verify", "failed"),
                ("rollback", "succeeded"),
            ]
        );
        assert_eq!(job_record.status, "failed");
        assert_eq!(
            job_record.attempts, 1,
            "compensated mutation is not replayed"
        );
        assert_eq!(
            reconciliation::get(&fixture.db, fixture.tenant_id, fixture.reconciliation_id)
                .await
                .expect("read compensated Reconciliation")
                .status,
            ReconciliationState::Failed.as_str()
        );
        let tasks = workplans::list_tasks(&fixture.db, fixture.tenant_id, work_plan.id, 10, 0)
            .await
            .expect("read WorkPlan Task after compensation");
        assert_eq!(
            tasks
                .iter()
                .find(|row| row.id == task.id)
                .expect("Task exists")
                .status,
            "failed"
        );
        if let Some(previous) = previous_agent_config_dir {
            unsafe {
                std::env::set_var("MARRON_DEVICE_AGENT_CONFIG_DIR", previous);
            }
        } else {
            unsafe {
                std::env::remove_var("MARRON_DEVICE_AGENT_CONFIG_DIR");
            }
        }
        fs::remove_dir_all(agent_config_dir).expect("remove synthetic Agent config directory");
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn phase3_3_e_successful_apply_verify_schedules_readback_idempotently() {
        let fixture = fixture(1500, 9000, 9000).await;
        preview_and_approve(&fixture).await;
        let (_context, _plan, task, job_id) = enqueue_approved_reconciliation_task(&fixture).await;
        let seeded = seed_successful_operation_runs(&fixture, job_id, true, false).await;

        reconciliation_execution::mark_verification_pending(
            &fixture.db,
            fixture.tenant_id,
            task.id,
            seeded.runs,
        )
        .await
        .expect("successful Apply and Verify must atomically schedule read-back");
        let before = fixture
            .db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT lease_generation,attempt_count FROM reconciliation_verification_leases WHERE tenant_id=$1 AND reconciliation_id=$2",
                vec![fixture.tenant_id.into(), fixture.reconciliation_id.into()],
            ))
            .await
            .expect("read initial read-back Lease")
            .expect("read-back Lease exists");
        let before_generation: i64 = before
            .try_get_by("lease_generation")
            .expect("Lease generation");
        let before_attempt_count: i32 = before
            .try_get_by("attempt_count")
            .expect("Lease attempt count");

        reconciliation_execution::mark_verification_pending(
            &fixture.db,
            fixture.tenant_id,
            task.id,
            seeded.runs,
        )
        .await
        .expect("repeated scheduling after commit is idempotent");
        let after = fixture
            .db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT lease_generation,attempt_count FROM reconciliation_verification_leases WHERE tenant_id=$1 AND reconciliation_id=$2",
                vec![fixture.tenant_id.into(), fixture.reconciliation_id.into()],
            ))
            .await
            .expect("read idempotent read-back Lease")
            .expect("read-back Lease remains present");
        assert_eq!(
            after
                .try_get_by::<i64, _>("lease_generation")
                .expect("Lease generation"),
            before_generation
        );
        assert_eq!(
            after
                .try_get_by::<i32, _>("attempt_count")
                .expect("Lease attempt count"),
            before_attempt_count
        );
        assert_eq!(
            reconciliation::get(&fixture.db, fixture.tenant_id, fixture.reconciliation_id)
                .await
                .expect("read VerificationPending Reconciliation")
                .status,
            ReconciliationState::VerificationPending.as_str()
        );
        let operation_runs = after_count(
            &fixture.db,
            &format!(
                "SELECT count(*)::bigint AS count FROM operation_runs WHERE tenant_id=$1 AND job_id='{}'",
                job_id
            ),
            fixture.tenant_id,
        )
        .await;
        assert_eq!(
            operation_runs, 2,
            "read-back retries must not replay Apply or Verify"
        );
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn phase3_3_e_readback_database_failure_recovers_verified_runs_after_core_restart() {
        let fixture = fixture(1500, 9000, 9000).await;
        preview_and_approve(&fixture).await;
        let (_context, work_plan, task, job_id) =
            enqueue_approved_reconciliation_task(&fixture).await;
        let seeded = seed_successful_operation_runs(&fixture, job_id, true, false).await;
        fixture
            .db
            .execute_unprepared(
                "CREATE FUNCTION fail_test_readback_lease_insert() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected read-back Lease persistence failure'; END; $$; CREATE TRIGGER fail_test_readback_lease_insert BEFORE INSERT ON reconciliation_verification_leases FOR EACH ROW EXECUTE FUNCTION fail_test_readback_lease_insert()",
            )
            .await
            .expect("install isolated test-only read-back persistence failure");

        let persistence = reconciliation_execution::mark_verification_pending(
            &fixture.db,
            fixture.tenant_id,
            task.id,
            seeded.runs,
        )
        .await;
        assert!(
            persistence.is_err(),
            "injected DB failure must abort the read-back transaction"
        );
        assert_eq!(
            crate::jobs::get_job(&fixture.db, fixture.tenant_id, job_id)
                .await
                .expect("read Job after read-back persistence failure")
                .expect("Job remains present")
                .status,
            "running",
            "failed read-back persistence must not commit an ordinary Job Failed state"
        );
        assert_eq!(
            reconciliation::get(&fixture.db, fixture.tenant_id, fixture.reconciliation_id)
                .await
                .expect("read Reconciliation after transaction rollback")
                .status,
            ReconciliationState::Executing.as_str(),
            "Reconciliation and Lease writes must roll back together"
        );
        assert_eq!(
            after_count(
                &fixture.db,
                "SELECT count(*)::bigint AS count FROM reconciliation_verification_leases WHERE tenant_id=$1",
                fixture.tenant_id,
            )
            .await,
            0
        );
        fixture
            .db
            .execute_unprepared(
                "DROP TRIGGER fail_test_readback_lease_insert ON reconciliation_verification_leases; DROP FUNCTION fail_test_readback_lease_insert()",
            )
            .await
            .expect("remove test-only database failure");
        mark_job_indeterminate_after_failed_readback_persistence(
            &fixture,
            job_id,
            seeded.lease_owner,
        )
        .await;

        let restarted_worker = reconciliation_execution::ReconciliationVerificationWorker::new(
            fixture.db.clone(),
            adapters::default_registry(),
            None,
        );
        assert!(
            restarted_worker
                .run_once()
                .await
                .expect("restart Worker and recover persisted Operation Runs"),
            "Worker startup must recover verified Run evidence without replay"
        );
        let recovered_job = crate::jobs::get_job(&fixture.db, fixture.tenant_id, job_id)
            .await
            .expect("read recovered Job")
            .expect("Job remains present");
        assert_eq!(recovered_job.status, "succeeded");
        assert_eq!(
            recovered_job.attempts, 1,
            "recovery retains the original Job Attempt"
        );
        assert_eq!(
            recovered_job
                .result
                .as_ref()
                .and_then(|value| value.get("readback_required")),
            Some(&json!(true))
        );
        assert_eq!(
            after_count(
                &fixture.db,
                &format!(
                    "SELECT count(*)::bigint AS count FROM operation_runs WHERE tenant_id=$1 AND job_id='{}'",
                    job_id
                ),
                fixture.tenant_id,
            )
            .await,
            2,
            "Core recovery must not create another Apply or Verify Run"
        );
        assert_eq!(
            after_count(
                &fixture.db,
                &format!(
                    "SELECT count(*)::bigint AS count FROM job_resolutions WHERE tenant_id=$1 AND job_id='{}' AND decision='operation_runs_verified' AND actor_principal_id IS NULL",
                    job_id
                ),
                fixture.tenant_id,
            )
            .await,
            1,
            "system recovery is recorded as an immutable actorless resolution"
        );
        assert!(
            !crate::jobs::recover_verified_workplan_job_once(&fixture.db)
                .await
                .expect("repeat Recovery scan"),
            "Recovery is idempotent after the Job reaches Succeeded"
        );

        project_latest_job_event(&fixture, job_id, "job.reconciled").await;
        let projected_plan =
            workplans::get_work_plan_record(&fixture.db, fixture.tenant_id, work_plan.id)
                .await
                .expect("read WorkPlan after recovered Task projection");
        assert_eq!(projected_plan.status, "in_progress");
        let projected_tasks =
            workplans::list_tasks(&fixture.db, fixture.tenant_id, work_plan.id, 10, 0)
                .await
                .expect("read projected WorkPlan Task");
        assert_eq!(
            projected_tasks
                .iter()
                .find(|row| row.id == task.id)
                .expect("Task exists")
                .status,
            "succeeded"
        );
        assert_eq!(
            reconciliation::get(&fixture.db, fixture.tenant_id, fixture.reconciliation_id)
                .await
                .expect("read Reconciliation after recovered Job projection")
                .status,
            ReconciliationState::VerificationPending.as_str()
        );
        let first_lease = fixture
            .db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT lease_generation,attempt_count FROM reconciliation_verification_leases WHERE tenant_id=$1 AND reconciliation_id=$2",
                vec![fixture.tenant_id.into(), fixture.reconciliation_id.into()],
            ))
            .await
            .expect("read recovered Verification Lease")
            .expect("recovery creates the read-back Lease");
        let lease_generation: i64 = first_lease
            .try_get_by("lease_generation")
            .expect("Lease generation");
        let attempt_count: i32 = first_lease
            .try_get_by("attempt_count")
            .expect("Lease attempt count");
        project_latest_job_event(&fixture, job_id, "job.reconciled").await;
        let second_lease = fixture
            .db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT lease_generation,attempt_count FROM reconciliation_verification_leases WHERE tenant_id=$1 AND reconciliation_id=$2",
                vec![fixture.tenant_id.into(), fixture.reconciliation_id.into()],
            ))
            .await
            .expect("read idempotently projected Verification Lease")
            .expect("Verification Lease remains present");
        assert_eq!(
            second_lease
                .try_get_by::<i64, _>("lease_generation")
                .expect("Lease generation"),
            lease_generation
        );
        assert_eq!(
            second_lease
                .try_get_by::<i32, _>("attempt_count")
                .expect("Lease attempt count"),
            attempt_count
        );
        assert_eq!(
            after_count(
                &fixture.db,
                &format!(
                    "SELECT count(*)::bigint AS count FROM operation_runs WHERE tenant_id=$1 AND job_id='{}'",
                    job_id
                ),
                fixture.tenant_id,
            )
            .await,
            2,
            "duplicate projection must not replay external Operations"
        );
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn phase3_3_e_recovery_without_successful_verify_remains_indeterminate() {
        let fixture = fixture(1500, 9000, 9000).await;
        preview_and_approve(&fixture).await;
        let (_context, work_plan, _task, job_id) =
            enqueue_approved_reconciliation_task(&fixture).await;
        seed_successful_operation_runs(&fixture, job_id, false, true).await;

        project_latest_job_event(&fixture, job_id, "job.indeterminate").await;
        assert!(
            !crate::jobs::recover_verified_workplan_job_once(&fixture.db)
                .await
                .expect("inspect incomplete Operation Run evidence"),
            "Apply without successful Verify must not be recovered as success"
        );
        let job = crate::jobs::get_job(&fixture.db, fixture.tenant_id, job_id)
            .await
            .expect("read unrecoverable Job")
            .expect("Job remains present");
        assert_eq!(job.status, "indeterminate");
        assert_eq!(
            job.attempts, 1,
            "unproven recovery must not create a replay Attempt"
        );
        assert_eq!(
            after_count(
                &fixture.db,
                &format!(
                    "SELECT count(*)::bigint AS count FROM resource_execution_ownerships WHERE tenant_id=$1 AND job_id='{}' AND state='indeterminate'",
                    job_id
                ),
                fixture.tenant_id,
            )
            .await,
            1,
            "Resource remains fenced while the external outcome is unresolved"
        );
        assert_eq!(
            workplans::get_work_plan_record(&fixture.db, fixture.tenant_id, work_plan.id)
                .await
                .expect("read indeterminate WorkPlan")
                .status,
            "in_progress"
        );
        assert_eq!(
            workplans::list_tasks(&fixture.db, fixture.tenant_id, work_plan.id, 10, 0)
                .await
                .expect("read indeterminate Task")[0]
                .status,
            "indeterminate"
        );
        assert_eq!(
            reconciliation::get(&fixture.db, fixture.tenant_id, fixture.reconciliation_id)
                .await
                .expect("read indeterminate Reconciliation")
                .status,
            ReconciliationState::Indeterminate.as_str()
        );
        assert_eq!(
            after_count(
                &fixture.db,
                "SELECT count(*)::bigint AS count FROM reconciliation_verification_leases WHERE tenant_id=$1",
                fixture.tenant_id,
            )
            .await,
            0
        );
        assert_eq!(
            after_count(
                &fixture.db,
                &format!(
                    "SELECT count(*)::bigint AS count FROM job_resolutions WHERE tenant_id=$1 AND job_id='{}'",
                    job_id
                ),
                fixture.tenant_id,
            )
            .await,
            0,
            "unproven recovery must not fabricate a Job resolution"
        );
        assert_eq!(
            after_count(
                &fixture.db,
                &format!(
                    "SELECT count(*)::bigint AS count FROM operation_runs WHERE tenant_id=$1 AND job_id='{}'",
                    job_id
                ),
                fixture.tenant_id,
            )
            .await,
            1,
            "no second mutation Run may be created automatically"
        );
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn phase3_3_e_migration_supports_up_down_and_reup() {
        let fixture = fixture(1500, 9000, 9000).await;
        Migrator::down(&fixture.db, Some(1))
            .await
            .expect("roll back Phase 3.3-E post-Apply recovery migration");
        Migrator::down(&fixture.db, Some(1))
            .await
            .expect("roll back the unused Phase 3.3-E binding and Lease tables");
        let removed: i64 = fixture
            .db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM information_schema.tables WHERE table_schema=current_schema() AND table_name IN ('reconciliation_work_plan_task_bindings','reconciliation_verification_leases')",
                vec![],
            ))
            .await
            .expect("inspect Phase 3.3-E Down")
            .expect("read Phase 3.3-E table count")
            .try_get_by("count")
            .expect("decode Phase 3.3-E table count");
        assert_eq!(removed, 0);

        Migrator::up(&fixture.db, None)
            .await
            .expect("re-apply Phase 3.3-E migration");
        let restored: i64 = fixture
            .db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM information_schema.tables WHERE table_schema=current_schema() AND table_name IN ('reconciliation_work_plan_task_bindings','reconciliation_verification_leases')",
                vec![],
            ))
            .await
            .expect("inspect Phase 3.3-E Up")
            .expect("read Phase 3.3-E table count")
            .try_get_by("count")
            .expect("decode Phase 3.3-E table count");
        assert_eq!(restored, 2);

        let nullable_actor: bool = fixture
            .db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT is_nullable='YES' AS nullable FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='job_resolutions' AND column_name='actor_principal_id'",
                vec![],
            ))
            .await
            .expect("inspect recovery resolution actor nullability")
            .expect("read recovery resolution actor nullability")
            .try_get_by("nullable")
            .expect("decode nullable actor flag");
        assert!(
            nullable_actor,
            "the system recovery record must be actorless"
        );
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn phase3_3_e_migration_down_refuses_to_remove_immutable_task_bindings() {
        let fixture = fixture(1500, 9000, 9000).await;
        preview_and_approve(&fixture).await;
        create_approved_reconciliation_task(&fixture).await;

        Migrator::down(&fixture.db, Some(1))
            .await
            .expect("roll back the unused post-Apply recovery migration");
        let down = Migrator::down(&fixture.db, Some(1)).await;
        assert!(
            down.is_err(),
            "Phase 3.3-E Down must retain immutable Task and Reconciliation execution history"
        );
        let binding_count = after_count(
            &fixture.db,
            "SELECT count(*)::bigint AS count FROM reconciliation_work_plan_task_bindings WHERE tenant_id=$1",
            fixture.tenant_id,
        )
        .await;
        assert_eq!(binding_count, 1);
    }
}
