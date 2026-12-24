//! PostgreSQL integration coverage for Phase 3.3-A reconciliation invariants.
//! Run against a disposable database with MARRON_TEST_DATABASE_URL set.

#[cfg(test)]
mod tests {
    use std::{
        fs,
        process::{Command, Stdio},
        time::Duration,
    };

    use axum::{
        Router,
        body::Body,
        http::{Method, Request, StatusCode, header},
        response::Response,
    };
    use chrono::Utc;
    use sea_orm::{
        ActiveModelTrait, ColumnTrait, ConnectOptions, ConnectionTrait, Database, DatabaseBackend,
        DatabaseConnection, EntityTrait, QueryFilter, Statement, TransactionTrait,
    };
    use sea_orm_migration::MigratorTrait;
    use serde_json::{Value, json};
    use tower::ServiceExt;
    use uuid::Uuid;

    use crate::{
        auth::{self, CreatePolicyRule},
        device_discovery::{DriftDecision, decide_drift, set_desired_state},
        entities::{
            device_plan_request, discovery_authorization, local_user, principal,
            reconciliation_state_transition, resource_desired_state, resource_reconciliation,
        },
        httpapi,
        migration::Migrator,
        reconciliation::{
            ReconciliationError, ReconciliationLinks, ReconciliationState as State,
            ReconciliationTransitionCommand, authorization_fingerprint,
            create_from_device_plan_request, digest_json, get, history, request_fingerprint,
            transition,
        },
        reconciliation_worker::{
            ReconciliationWorker, ReconciliationWorkerConfig, ReconciliationWorkerTick,
            claim_next_request, process_claim,
        },
    };

    async fn connect(database_url: &str, max_connections: u32) -> DatabaseConnection {
        let mut options = ConnectOptions::new(database_url.to_owned());
        options
            .max_connections(max_connections)
            .min_connections(1)
            .connect_timeout(Duration::from_secs(5))
            .sqlx_logging(false);
        Database::connect(options)
            .await
            .expect("connect Phase 3.3-A disposable PostgreSQL database")
    }

    async fn connect_in_schema(
        database_url: &str,
        schema: &str,
        max_connections: u32,
    ) -> DatabaseConnection {
        let db = connect(database_url, max_connections).await;
        db.execute_unprepared(&format!("SET search_path TO {schema}, public"))
            .await
            .expect("select isolated Phase 3.3-A integration schema");
        db
    }

    async fn test_database() -> (String, String, DatabaseConnection) {
        let url = std::env::var("MARRON_TEST_DATABASE_URL")
            .expect("set MARRON_TEST_DATABASE_URL to a disposable PostgreSQL database");
        let schema = format!("reconciliation_{}", Uuid::new_v4().simple());
        let bootstrap = connect(&url, 1).await;
        bootstrap
            .execute_unprepared(&format!("CREATE SCHEMA {schema}"))
            .await
            .expect("create isolated Phase 3.3-A integration schema");
        let db = connect_in_schema(&url, &schema, 1).await;
        Migrator::up(&db, None)
            .await
            .expect("apply all Marron migrations");
        (url, schema, db)
    }

    async fn session_for_principal(db: &DatabaseConnection, principal_id: Uuid) -> String {
        let principal_model = principal::Entity::find_by_id(principal_id)
            .one(db)
            .await
            .expect("load API-test Principal")
            .expect("API-test Principal exists");
        local_user::ActiveModel {
            principal_id: sea_orm::Set(principal_id),
            username: sea_orm::Set(format!("api-{}", Uuid::new_v4().simple())),
            password_hash: sea_orm::Set("integration-test-session-only".into()),
            disabled_at: sea_orm::Set(None),
            created_at: sea_orm::Set(Utc::now()),
        }
        .insert(db)
        .await
        .expect("create API-test local user");
        auth::issue_session(db, &principal_model)
            .await
            .expect("issue API-test session")
            .access_token
    }

    async fn api_get(app: &Router, token: &str, uri: &str) -> Response {
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(uri)
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .body(Body::empty())
                    .expect("build API-test GET request"),
            )
            .await
            .expect("execute API-test GET request")
    }

    async fn api_json(response: Response) -> Value {
        let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("read API-test response body");
        serde_json::from_slice(&bytes).expect("decode API-test JSON response")
    }

    async fn grant_resource_policy(
        db: &DatabaseConnection,
        tenant_id: Uuid,
        principal_id: Uuid,
        resource_id: Uuid,
        action: &str,
        effect: &str,
    ) {
        auth::create_policy_rule(
            db,
            tenant_id,
            CreatePolicyRule {
                principal_id,
                resource_id: Some(resource_id),
                action: action.into(),
                effect: effect.into(),
            },
        )
        .await
        .unwrap_or_else(|error| panic!("grant {effect} {action} for {resource_id}: {error}"));
    }

    #[derive(Clone)]
    struct Fixture {
        tenant_id: Uuid,
        principal_id: Uuid,
        resource_id: Uuid,
        authorization_id: Uuid,
        desired_state_id: Uuid,
        observation_id: Uuid,
        snapshot_id: Uuid,
        drift_id: Uuid,
        request_id: Option<Uuid>,
    }

    #[derive(Clone)]
    struct AdditionalRequest {
        request_id: Uuid,
        drift_id: Uuid,
        observation_id: Uuid,
        snapshot_id: Uuid,
        fingerprint: String,
    }

    async fn fixture(db: &DatabaseConnection, with_request: bool, drift_status: &str) -> Fixture {
        fixture_with_observation_age(db, with_request, drift_status, 0).await
    }

    async fn fixture_with_observation_age(
        db: &DatabaseConnection,
        with_request: bool,
        drift_status: &str,
        observation_age_seconds: i64,
    ) -> Fixture {
        fixture_with_identity(
            db,
            with_request,
            drift_status,
            observation_age_seconds,
            None,
        )
        .await
    }

    async fn fixture_in_same_tenant(
        db: &DatabaseConnection,
        identity: &Fixture,
        with_request: bool,
        drift_status: &str,
    ) -> Fixture {
        fixture_with_identity(
            db,
            with_request,
            drift_status,
            0,
            Some((identity.tenant_id, identity.principal_id)),
        )
        .await
    }

    async fn fixture_with_identity(
        db: &DatabaseConnection,
        with_request: bool,
        drift_status: &str,
        observation_age_seconds: i64,
        existing_identity: Option<(Uuid, Uuid)>,
    ) -> Fixture {
        let now = Utc::now();
        let observed_at = now - chrono::Duration::seconds(observation_age_seconds);
        let (tenant_id, principal_id) =
            existing_identity.unwrap_or_else(|| (Uuid::new_v4(), Uuid::new_v4()));
        let resource_id = Uuid::new_v4();
        let source_id = Uuid::new_v4();
        let authorization_id = Uuid::new_v4();
        let desired_state_id = Uuid::new_v4();
        let observation_id = Uuid::new_v4();
        let snapshot_id = Uuid::new_v4();
        let drift_id = Uuid::new_v4();
        let request_id = with_request.then(Uuid::new_v4);
        let desired_state = json!({"network":{"mtu":1500}});
        let observed_value = json!(9000);
        let desired_value = json!(1500);

        let mut values = vec![
            (
                "INSERT INTO tenants (id,slug,name) VALUES ($1,$2,'Phase 3.3-A integration')",
                vec![
                    tenant_id.into(),
                    format!("reconcile-{}", tenant_id.simple()).into(),
                ],
            ),
            (
                "INSERT INTO principals (id,tenant_id,kind) VALUES ($1,$2,'user')",
                vec![principal_id.into(), tenant_id.into()],
            ),
            (
                "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server',$3)",
                vec![
                    resource_id.into(),
                    tenant_id.into(),
                    format!("reconcile-fixture-{}", resource_id.simple()).into(),
                ],
            ),
            (
                "INSERT INTO discovery_sources (id,tenant_id,name,driver,created_by_principal_id) VALUES ($1,$2,$3,'test',$4)",
                vec![
                    source_id.into(),
                    tenant_id.into(),
                    format!("reconcile-fixture-{}", source_id.simple()).into(),
                    principal_id.into(),
                ],
            ),
            (
                "INSERT INTO discovery_authorizations (id,tenant_id,source_id,resource_id,adapter_id,protocols,capabilities,target,read_allowed,config_change_allowed,enabled,created_by_principal_id) VALUES ($1,$2,$3,$4,'linux-native','[\"ssh\"]'::jsonb,'[\"network.read\",\"network.mtu.write\"]'::jsonb,'{\"host\":\"192.0.2.10\"}'::jsonb,true,true,true,$5)",
                vec![
                    authorization_id.into(),
                    tenant_id.into(),
                    source_id.into(),
                    resource_id.into(),
                    principal_id.into(),
                ],
            ),
            (
                "INSERT INTO resource_desired_states (id,tenant_id,resource_id,state,version,updated_by_principal_id,created_at,updated_at) VALUES ($1,$2,$3,$4::jsonb,1,$5,$6,$6)",
                vec![
                    desired_state_id.into(),
                    tenant_id.into(),
                    resource_id.into(),
                    desired_state.to_string().into(),
                    principal_id.into(),
                    now.into(),
                ],
            ),
            (
                "INSERT INTO device_observations (id,tenant_id,authorization_id,resource_id,adapter_id,protocol,observed_at,received_at,success,normalized_data) VALUES ($1,$2,$3,$4,'linux-native','ssh',$5,$6,true,'{\"network\":{\"mtu\":9000}}'::jsonb)",
                vec![
                    observation_id.into(),
                    tenant_id.into(),
                    authorization_id.into(),
                    resource_id.into(),
                    observed_at.into(),
                    now.into(),
                ],
            ),
            (
                "INSERT INTO device_snapshots (id,tenant_id,resource_id,observation_id,normalized_data,created_at) VALUES ($1,$2,$3,$4,'{\"network\":{\"mtu\":9000}}'::jsonb,$5)",
                vec![
                    snapshot_id.into(),
                    tenant_id.into(),
                    resource_id.into(),
                    observation_id.into(),
                    now.into(),
                ],
            ),
            (
                "INSERT INTO drift_candidates (id,tenant_id,resource_id,observation_id,snapshot_id,path,desired_value,observed_value,status) VALUES ($1,$2,$3,$4,$5,'/network/mtu',$6::jsonb,$7::jsonb,$8)",
                vec![
                    drift_id.into(),
                    tenant_id.into(),
                    resource_id.into(),
                    observation_id.into(),
                    snapshot_id.into(),
                    desired_value.to_string().into(),
                    observed_value.to_string().into(),
                    drift_status.to_owned().into(),
                ],
            ),
        ];
        if existing_identity.is_some() {
            values.drain(0..2);
        }
        for (sql, values) in values {
            db.execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                sql,
                values,
            ))
            .await
            .expect("create reconciliation integration fixture");
        }

        if let Some(request_id) = request_id {
            let authorization = discovery_authorization::Entity::find_by_id(authorization_id)
                .one(db)
                .await
                .expect("read fixture authorization")
                .expect("fixture authorization exists");
            let payload = json!({
                "drift_candidate_id": drift_id,
                "resource_id": resource_id,
                "observation_id": observation_id,
                "snapshot_id": snapshot_id,
                "path": "/network/mtu",
                "desired_value": desired_value,
                "observed_value": observed_value,
                "requested_by_principal_id": principal_id,
                "desired_state_id": desired_state_id,
                "desired_state_version": 1,
                "desired_state_digest": digest_json(&desired_state).expect("digest desired state"),
                "discovery_authorization_id": authorization_id,
                "authorization_fingerprint": authorization_fingerprint(&authorization).expect("fingerprint authorization")
            });
            let fingerprint = request_fingerprint(tenant_id, &payload)
                .expect("fingerprint captured Device Plan Request");
            db.execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "INSERT INTO device_plan_requests (id,tenant_id,resource_id,drift_candidate_id,requested_by_principal_id,request_payload,request_fingerprint,status,created_at,updated_at) VALUES ($1,$2,$3,$4,$5,$6::jsonb,$7,'pending',$8,$8)",
                vec![request_id.into(), tenant_id.into(), resource_id.into(), drift_id.into(), principal_id.into(), payload.to_string().into(), fingerprint.into(), now.into()],
            ))
            .await
            .expect("create captured Device Plan Request");
        }

        Fixture {
            tenant_id,
            principal_id,
            resource_id,
            authorization_id,
            desired_state_id,
            observation_id,
            snapshot_id,
            drift_id,
            request_id,
        }
    }

    /// Add another valid Drift request for the same Resource. The caller can
    /// either reuse the current Observation or create a newer immutable
    /// Observation / Snapshot pair. An optional Desired State value advances
    /// its version before the request evidence is captured.
    async fn add_distinct_request(
        db: &DatabaseConnection,
        source: &Fixture,
        new_observation: bool,
        next_desired_mtu: Option<i64>,
    ) -> AdditionalRequest {
        if let Some(mtu) = next_desired_mtu {
            db.execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE resource_desired_states SET version=version+1,state=jsonb_set(state,'{network,mtu}',$3::jsonb),updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
                vec![source.tenant_id.into(), source.desired_state_id.into(), json!(mtu).to_string().into()],
            ))
            .await
            .expect("advance Desired State for a distinct request");
        }

        let desired = resource_desired_state::Entity::find_by_id(source.desired_state_id)
            .one(db)
            .await
            .expect("read current Desired State")
            .expect("Desired State exists");
        let authorization = discovery_authorization::Entity::find_by_id(source.authorization_id)
            .one(db)
            .await
            .expect("read current Discovery Authorization")
            .expect("Discovery Authorization exists");
        let desired_value = desired
            .state
            .pointer("/network/mtu")
            .cloned()
            .expect("Desired State has MTU");
        let observed_value = json!(9000);
        let request_id = Uuid::new_v4();
        let drift_id = Uuid::new_v4();
        let (observation_id, snapshot_id) = if new_observation {
            let observation_id = Uuid::new_v4();
            let snapshot_id = Uuid::new_v4();
            db.execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "INSERT INTO device_observations (id,tenant_id,authorization_id,resource_id,adapter_id,protocol,observed_at,received_at,success,normalized_data) VALUES ($1,$2,$3,$4,'linux-native','ssh',clock_timestamp(),clock_timestamp(),true,'{\"network\":{\"mtu\":9000}}'::jsonb)",
                vec![observation_id.into(), source.tenant_id.into(), source.authorization_id.into(), source.resource_id.into()],
            ))
            .await
            .expect("create newer immutable Observation");
            db.execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "INSERT INTO device_snapshots (id,tenant_id,resource_id,observation_id,normalized_data,created_at) VALUES ($1,$2,$3,$4,'{\"network\":{\"mtu\":9000}}'::jsonb,clock_timestamp())",
                vec![snapshot_id.into(), source.tenant_id.into(), source.resource_id.into(), observation_id.into()],
            ))
            .await
            .expect("create Snapshot for newer Observation");
            (observation_id, snapshot_id)
        } else {
            let snapshot_id = Uuid::new_v4();
            db.execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "INSERT INTO device_snapshots (id,tenant_id,resource_id,observation_id,normalized_data,created_at) VALUES ($1,$2,$3,$4,'{\"network\":{\"mtu\":9000}}'::jsonb,clock_timestamp())",
                vec![snapshot_id.into(), source.tenant_id.into(), source.resource_id.into(), source.observation_id.into()],
            ))
            .await
            .expect("create another immutable Snapshot for the same Observation");
            (source.observation_id, snapshot_id)
        };

        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE drift_candidates SET path='/network/mtu/previous',status='resolved' WHERE tenant_id=$1 AND id=$2",
            vec![source.tenant_id.into(), source.drift_id.into()],
        ))
        .await
        .expect("retire the prior unique Resource / path Drift candidate without changing its FK identity");
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO drift_candidates (id,tenant_id,resource_id,observation_id,snapshot_id,path,desired_value,observed_value,status) VALUES ($1,$2,$3,$4,$5,'/network/mtu',$6::jsonb,$7::jsonb,'plan_requested')",
            vec![drift_id.into(), source.tenant_id.into(), source.resource_id.into(), observation_id.into(), snapshot_id.into(), desired_value.to_string().into(), observed_value.to_string().into()],
        ))
        .await
        .expect("create distinct Drift source for the same Resource / path");

        let authorization_evidence =
            authorization_fingerprint(&authorization).expect("fingerprint Discovery Authorization");
        let desired_digest = digest_json(&desired.state).expect("digest current Desired State");
        let payload = json!({
            "drift_candidate_id": drift_id,
            "resource_id": source.resource_id,
            "observation_id": observation_id,
            "snapshot_id": snapshot_id,
            "path": "/network/mtu",
            "desired_value": desired_value,
            "observed_value": observed_value,
            "requested_by_principal_id": source.principal_id,
            "desired_state_id": source.desired_state_id,
            "desired_state_version": desired.version,
            "desired_state_digest": desired_digest,
            "discovery_authorization_id": source.authorization_id,
            "authorization_fingerprint": authorization_evidence
        });
        let fingerprint = request_fingerprint(source.tenant_id, &payload)
            .expect("fingerprint distinct source evidence");
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO device_plan_requests (id,tenant_id,resource_id,drift_candidate_id,requested_by_principal_id,request_payload,request_fingerprint,status,created_at,updated_at) VALUES ($1,$2,$3,$4,$5,$6::jsonb,$7,'pending',clock_timestamp(),clock_timestamp())",
            vec![request_id.into(), source.tenant_id.into(), source.resource_id.into(), drift_id.into(), source.principal_id.into(), payload.to_string().into(), fingerprint.clone().into()],
        ))
        .await
        .expect("create distinct Device Plan Request");

        AdditionalRequest {
            request_id,
            drift_id,
            observation_id,
            snapshot_id,
            fingerprint,
        }
    }

    async fn fail_reconciliation(
        db: &DatabaseConnection,
        tenant_id: Uuid,
        reconciliation_id: Uuid,
        actor_principal_id: Uuid,
    ) {
        let transitions = [
            (State::Pending, State::Processing),
            (State::Processing, State::PlanReady),
            (State::PlanReady, State::AwaitingApproval),
            (State::AwaitingApproval, State::ReadyToExecute),
            (State::ReadyToExecute, State::Executing),
            (State::Executing, State::VerificationPending),
            (State::VerificationPending, State::Failed),
        ];
        let mut revision = 1;
        for (expected_state, next_state) in transitions {
            let updated = transition(
                db,
                ReconciliationTransitionCommand {
                    tenant_id,
                    reconciliation_id,
                    expected_state,
                    expected_revision: revision,
                    next_state,
                    actor_principal_id,
                    metadata: json!({"integration_test": true}),
                    links: ReconciliationLinks::default(),
                },
            )
            .await
            .expect("advance Reconciliation to a valid terminal state");
            revision = updated.revision;
        }
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_domain_idempotency_tenant_isolation_transitions_and_atomic_events() {
        let (_url, _schema, db) = test_database().await;
        let source = fixture(&db, true, "plan_requested").await;
        let request_id = source.request_id.expect("fixture includes a request");

        let created = create_from_device_plan_request(&db, source.tenant_id, request_id)
            .await
            .expect("create Reconciliation from source request");
        assert_eq!(created.status, "pending");
        assert_eq!(created.revision, 1);
        assert_eq!(created.desired_state_id, source.desired_state_id);
        assert_eq!(created.source_observation_id, source.observation_id);
        assert_eq!(created.source_snapshot_id, source.snapshot_id);
        assert_eq!(created.discovery_adapter_id, "linux-native");
        assert!(created.plan_id.is_none());
        assert!(created.work_plan_id.is_none());
        assert!(created.work_plan_task_id.is_none());
        assert!(created.job_id.is_none());

        let duplicate = create_from_device_plan_request(&db, source.tenant_id, request_id)
            .await
            .expect("same request is idempotent");
        assert_eq!(duplicate.id, created.id);

        let mutate_request_source = db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE device_plan_requests SET request_payload=jsonb_set(request_payload,'{path}','\"/network/mtu/changed\"'::jsonb) WHERE tenant_id=$1 AND id=$2",
                vec![source.tenant_id.into(), request_id.into()],
            ))
            .await;
        assert!(
            mutate_request_source.is_err(),
            "captured Device Plan Request payload must be immutable"
        );

        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE device_plan_requests SET status='claimed',claim_owner=$1,lease_until=clock_timestamp()+interval '30 seconds',claim_generation=claim_generation+1,claimed_at=clock_timestamp() WHERE tenant_id=$2 AND id=$3",
            vec![Uuid::new_v4().into(), source.tenant_id.into(), request_id.into()],
        ))
        .await
        .expect("request status may advance without changing captured evidence");

        let mutate_reconciliation_source = db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE resource_reconciliations SET desired_state_version=desired_state_version+1 WHERE tenant_id=$1 AND id=$2",
                vec![source.tenant_id.into(), created.id.into()],
            ))
            .await;
        assert!(
            mutate_reconciliation_source.is_err(),
            "captured Reconciliation source must be immutable"
        );

        let other_tenant = fixture(&db, false, "pending").await;
        assert!(matches!(
            get(&db, other_tenant.tenant_id, created.id).await,
            Err(ReconciliationError::NotFound)
        ));

        let initial_history = history(&db, source.tenant_id, created.id)
            .await
            .expect("read initial state history");
        assert_eq!(initial_history.len(), 1);
        assert_eq!(initial_history[0].from_state, None);
        assert_eq!(initial_history[0].to_state, "pending");

        let second_request_id = Uuid::new_v4();
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO device_plan_requests (id,tenant_id,resource_id,drift_candidate_id,requested_by_principal_id,request_payload,status) SELECT $1,tenant_id,resource_id,drift_candidate_id,requested_by_principal_id,request_payload,'pending' FROM device_plan_requests WHERE tenant_id=$2 AND id=$3",
            vec![second_request_id.into(), source.tenant_id.into(), request_id.into()],
        ))
        .await
        .expect("create distinct duplicate-source request");
        assert!(matches!(
            create_from_device_plan_request(&db, source.tenant_id, second_request_id).await,
            Err(ReconciliationError::AlreadyActive)
        ));

        // Bypass the application pre-check and prove the partial unique index
        // remains the authority when two workers race on the active slot.
        let duplicate_insert = db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "INSERT INTO resource_reconciliations (id,tenant_id,resource_id,device_plan_request_id,drift_candidate_id,source_observation_id,source_snapshot_id,desired_state_id,desired_state_version,desired_state_digest,desired_state_snapshot,source_path,desired_value,observed_value,discovery_authorization_id,authorization_fingerprint,requested_by_principal_id,source_request_payload,request_fingerprint,status,revision,last_transition_principal_id) SELECT $1,tenant_id,resource_id,$2,drift_candidate_id,source_observation_id,source_snapshot_id,desired_state_id,desired_state_version,desired_state_digest,desired_state_snapshot,source_path,desired_value,observed_value,discovery_authorization_id,authorization_fingerprint,requested_by_principal_id,source_request_payload,request_fingerprint,'pending',1,requested_by_principal_id FROM resource_reconciliations WHERE tenant_id=$3 AND id=$4",
                vec![Uuid::new_v4().into(), second_request_id.into(), source.tenant_id.into(), created.id.into()],
            ))
            .await;
        assert!(
            duplicate_insert.is_err(),
            "database active-slot constraint must reject a second active case"
        );

        let processing = transition(
            &db,
            ReconciliationTransitionCommand {
                tenant_id: source.tenant_id,
                reconciliation_id: created.id,
                expected_state: State::Pending,
                expected_revision: 1,
                next_state: State::Processing,
                actor_principal_id: source.principal_id,
                metadata: json!({"worker": "integration"}),
                links: ReconciliationLinks::default(),
            },
        )
        .await
        .expect("valid Pending -> Processing CAS transition");
        assert_eq!(processing.status, "processing");
        assert_eq!(processing.revision, 2);
        assert!(matches!(
            transition(
                &db,
                ReconciliationTransitionCommand {
                    tenant_id: source.tenant_id,
                    reconciliation_id: created.id,
                    expected_state: State::Processing,
                    expected_revision: 2,
                    next_state: State::Converged,
                    actor_principal_id: source.principal_id,
                    metadata: json!({}),
                    links: ReconciliationLinks::default(),
                },
            )
            .await,
            Err(ReconciliationError::Invalid(_))
        ));
        assert!(matches!(
            transition(
                &db,
                ReconciliationTransitionCommand {
                    tenant_id: source.tenant_id,
                    reconciliation_id: created.id,
                    expected_state: State::Pending,
                    expected_revision: 1,
                    next_state: State::Processing,
                    actor_principal_id: source.principal_id,
                    metadata: json!({}),
                    links: ReconciliationLinks::default(),
                },
            )
            .await,
            Err(ReconciliationError::StaleRevision)
        ));

        let bypass_state_machine = db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE resource_reconciliations SET status='converged',revision=3,last_transition_principal_id=$1,transition_metadata='{}'::jsonb,updated_at=clock_timestamp() WHERE tenant_id=$2 AND id=$3",
                vec![source.principal_id.into(), source.tenant_id.into(), created.id.into()],
            ))
            .await;
        assert!(
            bypass_state_machine.is_err(),
            "database trigger must reject an unverified Converged transition"
        );

        let mutate_history = db
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE reconciliation_state_transitions SET metadata='{}'::jsonb WHERE tenant_id=$1 AND reconciliation_id=$2 AND revision=1",
                vec![source.tenant_id.into(), created.id.into()],
            ))
            .await;
        assert!(
            mutate_history.is_err(),
            "Reconciliation state history must be append-only"
        );

        let before_history = history(&db, source.tenant_id, created.id)
            .await
            .expect("read history after committed transition");
        assert_eq!(before_history.len(), 2);

        // The trigger writes all three append-only records in the caller's
        // transaction. A rollback must remove all of them and the row update.
        let rollback_tx = db
            .begin()
            .await
            .expect("begin simulated interrupted transition");
        rollback_tx
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE resource_reconciliations SET status='plan_ready',revision=3,last_transition_principal_id=$1,transition_metadata='{}'::jsonb,updated_at=clock_timestamp() WHERE tenant_id=$2 AND id=$3 AND status='processing' AND revision=2",
                vec![source.principal_id.into(), source.tenant_id.into(), created.id.into()],
            ))
            .await
            .expect("trigger writes provisional Audit, history and Outbox");
        rollback_tx
            .rollback()
            .await
            .expect("abort interrupted transition transaction");

        let persisted = get(&db, source.tenant_id, created.id)
            .await
            .expect("read row after rollback");
        assert_eq!(persisted.status, "processing");
        assert_eq!(persisted.revision, 2);
        let after_history = history(&db, source.tenant_id, created.id)
            .await
            .expect("read history after rollback");
        assert_eq!(after_history.len(), 2);

        let audit_count: i64 = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM audit_events WHERE tenant_id=$1 AND event_type IN ('reconciliation.created','reconciliation.state_changed') AND resource_id=$2",
                vec![source.tenant_id.into(), source.resource_id.into()],
            ))
            .await
            .expect("query Audit count")
            .expect("Audit count row")
            .try_get_by("count")
            .expect("decode Audit count");
        let outbox_count: i64 = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM event_outbox WHERE tenant_id=$1 AND aggregate_type='reconciliation' AND aggregate_id=$2",
                vec![source.tenant_id.into(), created.id.into()],
            ))
            .await
            .expect("query Outbox count")
            .expect("Outbox count row")
            .try_get_by("count")
            .expect("decode Outbox count");
        assert_eq!(
            audit_count, 2,
            "create and committed transition are audited once each"
        );
        assert_eq!(
            outbox_count, 2,
            "create and committed transition are emitted once each"
        );
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_rejects_stale_desired_state_authorization_and_observation_evidence() {
        let (_url, _schema, db) = test_database().await;

        let changed_desired = fixture(&db, true, "plan_requested").await;
        let request_id = changed_desired
            .request_id
            .expect("fixture includes a request");
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE resource_desired_states SET version=version+1,state=jsonb_set(state,'{network,mtu}','1600'::jsonb),updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
            vec![changed_desired.tenant_id.into(), changed_desired.desired_state_id.into()],
        ))
        .await
        .expect("simulate Desired State revision after request");
        assert!(matches!(
            create_from_device_plan_request(&db, changed_desired.tenant_id, request_id).await,
            Err(ReconciliationError::Conflict(_))
        ));

        let changed_desired_digest = fixture(&db, true, "plan_requested").await;
        let request_id = changed_desired_digest
            .request_id
            .expect("fixture includes a request");
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE resource_desired_states SET state=jsonb_set(state,'{network,mtu}','1600'::jsonb),updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
            vec![changed_desired_digest.tenant_id.into(), changed_desired_digest.desired_state_id.into()],
        ))
        .await
        .expect("change Desired State contents without changing the captured version");
        assert!(matches!(
            create_from_device_plan_request(&db, changed_desired_digest.tenant_id, request_id)
                .await,
            Err(ReconciliationError::Conflict(_))
        ));

        let changed_authorization = fixture(&db, true, "plan_requested").await;
        let request_id = changed_authorization
            .request_id
            .expect("fixture includes a request");
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE discovery_authorizations SET config_change_allowed=false,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
            vec![changed_authorization.tenant_id.into(), changed_authorization.authorization_id.into()],
        ))
        .await
        .expect("simulate Authorization permission reduction after request");
        assert!(matches!(
            create_from_device_plan_request(&db, changed_authorization.tenant_id, request_id).await,
            Err(ReconciliationError::Conflict(_))
        ));

        let disabled_authorization = fixture(&db, true, "plan_requested").await;
        let request_id = disabled_authorization
            .request_id
            .expect("fixture includes a request");
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE discovery_authorizations SET enabled=false,updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
            vec![disabled_authorization.tenant_id.into(), disabled_authorization.authorization_id.into()],
        ))
        .await
        .expect("disable Authorization after request capture");
        assert!(matches!(
            create_from_device_plan_request(&db, disabled_authorization.tenant_id, request_id)
                .await,
            Err(ReconciliationError::Conflict(_))
        ));

        let changed_target = fixture(&db, true, "plan_requested").await;
        let request_id = changed_target
            .request_id
            .expect("fixture includes a request");
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE discovery_authorizations SET target=jsonb_set(target,'{host}','\"192.0.2.99\"'::jsonb),updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
            vec![changed_target.tenant_id.into(), changed_target.authorization_id.into()],
        ))
        .await
        .expect("change Authorization target after request capture");
        assert!(matches!(
            create_from_device_plan_request(&db, changed_target.tenant_id, request_id).await,
            Err(ReconciliationError::Conflict(_))
        ));

        let changed_adapter = fixture(&db, true, "plan_requested").await;
        let request_id = changed_adapter
            .request_id
            .expect("fixture includes a request");
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE discovery_authorizations SET adapter_id='changed-adapter',updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
            vec![changed_adapter.tenant_id.into(), changed_adapter.authorization_id.into()],
        ))
        .await
        .expect("change Authorization Adapter after request capture");
        assert!(matches!(
            create_from_device_plan_request(&db, changed_adapter.tenant_id, request_id).await,
            Err(ReconciliationError::Conflict(_))
        ));

        let stale_observation =
            fixture_with_observation_age(&db, true, "plan_requested", 600).await;
        let request_id = stale_observation
            .request_id
            .expect("fixture includes a request");
        assert!(matches!(
            create_from_device_plan_request(&db, stale_observation.tenant_id, request_id).await,
            Err(ReconciliationError::Conflict(_))
        ));
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn competing_reconciliation_creates_from_independent_connections_keep_one_active_case() {
        let (url, schema, db) = test_database().await;
        let source = fixture(&db, true, "plan_requested").await;
        let first_request_id = source.request_id.expect("fixture includes a request");
        let second_request_id = Uuid::new_v4();
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO device_plan_requests (id,tenant_id,resource_id,drift_candidate_id,requested_by_principal_id,request_payload,status,created_at) SELECT $1,tenant_id,resource_id,drift_candidate_id,requested_by_principal_id,request_payload,status,clock_timestamp() FROM device_plan_requests WHERE tenant_id=$2 AND id=$3",
            vec![second_request_id.into(), source.tenant_id.into(), first_request_id.into()],
        ))
        .await
        .expect("create independent request pointing at the same source Resource");

        let url_a = url.clone();
        let schema_a = schema.clone();
        let tenant_a = source.tenant_id;
        let url_b = url.clone();
        let schema_b = schema.clone();
        let tenant_b = source.tenant_id;
        let task_a = tokio::spawn(async move {
            let connection = connect_in_schema(&url_a, &schema_a, 1).await;
            create_from_device_plan_request(&connection, tenant_a, first_request_id)
                .await
                .map(|model| model.id)
                .map_err(|error| error.to_string())
        });
        let task_b = tokio::spawn(async move {
            let connection = connect_in_schema(&url_b, &schema_b, 1).await;
            create_from_device_plan_request(&connection, tenant_b, second_request_id)
                .await
                .map(|model| model.id)
                .map_err(|error| error.to_string())
        });
        let (result_a, result_b) = tokio::join!(task_a, task_b);
        let outcomes = [
            result_a.expect("join first Reconciliation creator"),
            result_b.expect("join second Reconciliation creator"),
        ];
        assert_eq!(outcomes.iter().filter(|result| result.is_ok()).count(), 1);
        assert_eq!(
            outcomes.iter().filter(|result| result.is_err()).count(),
            1,
            "the competing request must be rejected when the active Resource case wins"
        );

        let rows = resource_reconciliation::Entity::find()
            .filter(resource_reconciliation::Column::TenantId.eq(source.tenant_id))
            .filter(resource_reconciliation::Column::ResourceId.eq(source.resource_id))
            .all(&db)
            .await
            .expect("read concurrent Reconciliation results");
        assert_eq!(
            rows.len(),
            1,
            "only one active Reconciliation may be created"
        );
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn concurrent_desired_state_writes_and_drift_accepts_increment_versions_atomically() {
        let (url, schema, db) = test_database().await;
        let source = fixture(&db, false, "pending").await;
        let mut tasks = Vec::new();
        for index in 0..8 {
            let url = url.clone();
            let schema = schema.clone();
            let tenant_id = source.tenant_id;
            let resource_id = source.resource_id;
            let principal_id = source.principal_id;
            tasks.push(tokio::spawn(async move {
                let connection = connect_in_schema(&url, &schema, 1).await;
                set_desired_state(
                    &connection,
                    tenant_id,
                    resource_id,
                    principal_id,
                    json!({"network":{"mtu":1500 + index as i64}}),
                )
                .await
                .expect("concurrent atomic Desired State update")
            }));
        }
        for task in tasks {
            task.await.expect("join Desired State writer");
        }
        let state = resource_desired_state::Entity::find()
            .filter(resource_desired_state::Column::TenantId.eq(source.tenant_id))
            .filter(resource_desired_state::Column::ResourceId.eq(source.resource_id))
            .one(&db)
            .await
            .expect("read Desired State after concurrent writes")
            .expect("Desired State row exists");
        assert_eq!(
            state.version, 9,
            "eight concurrent updates increment the initial version exactly eight times"
        );

        let mut tasks = Vec::new();
        for _ in 0..8 {
            let url = url.clone();
            let schema = schema.clone();
            let tenant_id = source.tenant_id;
            let principal_id = source.principal_id;
            let drift_id = source.drift_id;
            tasks.push(tokio::spawn(async move {
                let connection = connect_in_schema(&url, &schema, 1).await;
                decide_drift(
                    &connection,
                    tenant_id,
                    principal_id,
                    drift_id,
                    DriftDecision {
                        action: "accept".into(),
                        note: None,
                    },
                )
                .await
                .expect("concurrent Drift accept");
            }));
        }
        for task in tasks {
            task.await.expect("join Drift accept");
        }
        let state = resource_desired_state::Entity::find()
            .filter(resource_desired_state::Column::TenantId.eq(source.tenant_id))
            .filter(resource_desired_state::Column::ResourceId.eq(source.resource_id))
            .one(&db)
            .await
            .expect("read Desired State after Drift accepts")
            .expect("Desired State row exists");
        assert_eq!(
            state.version, 17,
            "eight Drift accepts increment the latest version exactly eight times"
        );
        assert_eq!(state.state.pointer("/network/mtu"), Some(&json!(9000)));
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn device_plan_request_is_atomic_and_deduplicated_by_source_fingerprint() {
        let (_url, _schema, db) = test_database().await;
        let source = fixture(&db, false, "pending").await;

        let first = decide_drift(
            &db,
            source.tenant_id,
            source.principal_id,
            source.drift_id,
            DriftDecision {
                action: "plan".into(),
                note: Some("review this MTU drift".into()),
            },
        )
        .await
        .expect("create atomic plan request");
        let request_id = first["request_id"]
            .as_str()
            .and_then(|value| Uuid::parse_str(value).ok())
            .expect("first response contains request ID");
        assert_eq!(first["deduplicated"], false);

        let second_principal = Uuid::new_v4();
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO principals (id,tenant_id,kind) VALUES ($1,$2,'user')",
            vec![second_principal.into(), source.tenant_id.into()],
        ))
        .await
        .expect("create a second Tenant-scoped requester");
        let second = decide_drift(
            &db,
            source.tenant_id,
            second_principal,
            source.drift_id,
            DriftDecision {
                action: "plan".into(),
                note: Some("duplicate click from another authorized user".into()),
            },
        )
        .await
        .expect("deduplicate identical source request");
        assert_eq!(second["request_id"], request_id.to_string());
        assert_eq!(second["deduplicated"], true);

        let requests: i64 = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM device_plan_requests WHERE tenant_id=$1 AND drift_candidate_id=$2",
                vec![source.tenant_id.into(), source.drift_id.into()],
            ))
            .await
            .expect("count idempotent plan requests")
            .expect("request count row")
            .try_get_by("count")
            .expect("decode request count");
        assert_eq!(requests, 1, "same source evidence must create one request");

        let request = device_plan_request::Entity::find_by_id(request_id)
            .one(&db)
            .await
            .expect("read durable request")
            .expect("request exists");
        assert_eq!(request.status, "pending");
        assert!(request.request_fingerprint.is_some());
        assert_eq!(request.claim_generation, 0);

        let audit_count: i64 = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM audit_events WHERE tenant_id=$1 AND event_type='device_plan_request.created' AND resource_id=$2",
                vec![source.tenant_id.into(), source.resource_id.into()],
            ))
            .await
            .expect("query request Audit count")
            .expect("Audit count row")
            .try_get_by("count")
            .expect("decode Audit count");
        let outbox_count: i64 = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM event_outbox WHERE tenant_id=$1 AND aggregate_type='device_plan_request' AND aggregate_id=$2",
                vec![source.tenant_id.into(), request_id.into()],
            ))
            .await
            .expect("query request Outbox count")
            .expect("Outbox count row")
            .try_get_by("count")
            .expect("decode Outbox count");
        assert_eq!(audit_count, 1, "only the first request is audited");
        assert_eq!(
            outbox_count, 1,
            "only the first request emits an Outbox event"
        );
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_worker_creates_only_a_domain_record_and_completes_request() {
        let (_url, _schema, db) = test_database().await;
        let source = fixture(&db, true, "plan_requested").await;
        let request_id = source.request_id.expect("fixture includes a request");
        let claim = claim_next_request(&db, Duration::from_secs(30))
            .await
            .expect("claim Device Plan Request")
            .expect("pending request is claimable");
        assert_eq!(claim.request_id, request_id);
        assert_eq!(claim.generation, 1);

        assert_eq!(
            process_claim(&db, &claim)
                .await
                .expect("process claimed request"),
            ReconciliationWorkerTick::Processed {
                request_id,
                result: "completed"
            }
        );

        let request = device_plan_request::Entity::find_by_id(request_id)
            .one(&db)
            .await
            .expect("read completed request")
            .expect("request exists");
        assert_eq!(request.status, "completed");
        assert!(request.claim_owner.is_none());
        assert!(request.lease_until.is_none());
        assert_eq!(
            request.result_code.as_deref(),
            Some("reconciliation_created")
        );
        let reconciliation_id = request
            .resource_reconciliation_id
            .expect("completed request links to Reconciliation");
        let reconciliation = get(&db, source.tenant_id, reconciliation_id)
            .await
            .expect("read created Reconciliation");
        assert_eq!(reconciliation.status, "pending");
        assert!(reconciliation.plan_id.is_none());
        assert!(reconciliation.work_plan_id.is_none());
        assert!(reconciliation.work_plan_task_id.is_none());
        assert!(reconciliation.job_id.is_none());

        let counts = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT (SELECT count(*) FROM operation_plans WHERE tenant_id=$1)::bigint AS plans, (SELECT count(*) FROM work_plan_tasks WHERE tenant_id=$1)::bigint AS tasks, (SELECT count(*) FROM jobs WHERE tenant_id=$1)::bigint AS jobs",
                vec![source.tenant_id.into()],
            ))
            .await
            .expect("query side-effect boundaries")
            .expect("side-effect count row");
        assert_eq!(counts.try_get_by::<i64, _>("plans").unwrap(), 0);
        assert_eq!(counts.try_get_by::<i64, _>("tasks").unwrap(), 0);
        assert_eq!(counts.try_get_by::<i64, _>("jobs").unwrap(), 0);
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_worker_persists_stale_source_failure_without_creating_case() {
        let (_url, _schema, db) = test_database().await;
        let source = fixture(&db, true, "plan_requested").await;
        let request_id = source.request_id.expect("fixture includes a request");
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE resource_desired_states SET version=version+1,state=jsonb_set(state,'{network,mtu}','1600'::jsonb),updated_at=clock_timestamp() WHERE tenant_id=$1 AND id=$2",
            vec![source.tenant_id.into(), source.desired_state_id.into()],
        ))
        .await
        .expect("advance Desired State after request capture");

        let claim = claim_next_request(&db, Duration::from_secs(30))
            .await
            .expect("claim stale request")
            .expect("request is claimable");
        assert!(matches!(
            process_claim(&db, &claim)
                .await
                .expect("persist stale source outcome"),
            ReconciliationWorkerTick::Processed {
                result: "failed",
                ..
            }
        ));
        let request = device_plan_request::Entity::find_by_id(request_id)
            .one(&db)
            .await
            .expect("read failed request")
            .expect("request exists");
        assert_eq!(request.status, "failed");
        assert_eq!(
            request.result_code.as_deref(),
            Some("stale_source_evidence")
        );
        assert!(request.result_message.is_some());
        assert!(request.resource_reconciliation_id.is_none());
        let cases = resource_reconciliation::Entity::find()
            .filter(resource_reconciliation::Column::TenantId.eq(source.tenant_id))
            .filter(resource_reconciliation::Column::ResourceId.eq(source.resource_id))
            .all(&db)
            .await
            .expect("read Reconciliation rows after stale failure");
        assert!(cases.is_empty());
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_worker_fencing_rejects_expired_owner_after_reclaim() {
        let (_url, _schema, db) = test_database().await;
        let source = fixture(&db, true, "plan_requested").await;
        let request_id = source.request_id.expect("fixture includes a request");
        let first = claim_next_request(&db, Duration::from_secs(30))
            .await
            .expect("initial request claim query")
            .expect("first Worker claims pending request");

        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE device_plan_requests SET lease_until=clock_timestamp()-interval '1 second' WHERE tenant_id=$1 AND id=$2 AND claim_owner=$3 AND claim_generation=$4",
            vec![source.tenant_id.into(), request_id.into(), first.lease_owner.into(), first.generation.into()],
        ))
        .await
        .expect("expire the first Worker lease");
        let second = claim_next_request(&db, Duration::from_secs(30))
            .await
            .expect("replacement request claim query")
            .expect("second Worker reclaims expired request");
        assert_eq!(second.request_id, request_id);
        assert!(second.generation > first.generation);
        assert_ne!(second.lease_owner, first.lease_owner);

        assert_eq!(
            process_claim(&db, &first)
                .await
                .expect("stale Worker must be fenced"),
            ReconciliationWorkerTick::LeaseLost { request_id }
        );
        assert!(matches!(
            process_claim(&db, &second)
                .await
                .expect("replacement Worker completes the request"),
            ReconciliationWorkerTick::Processed {
                result: "completed",
                ..
            }
        ));
        let request = device_plan_request::Entity::find_by_id(request_id)
            .one(&db)
            .await
            .expect("read final request")
            .expect("request exists");
        assert_eq!(request.status, "completed");
        assert_eq!(request.claim_generation, second.generation);
        let cases = resource_reconciliation::Entity::find()
            .filter(resource_reconciliation::Column::TenantId.eq(source.tenant_id))
            .filter(resource_reconciliation::Column::ResourceId.eq(source.resource_id))
            .all(&db)
            .await
            .expect("read final Reconciliation set");
        assert_eq!(cases.len(), 1, "stale Worker cannot create duplicate case");
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_worker_competing_connections_claim_a_request_once() {
        let (url, schema, db) = test_database().await;
        let source = fixture(&db, true, "plan_requested").await;
        let first_db = connect_in_schema(&url, &schema, 1).await;
        let second_db = connect_in_schema(&url, &schema, 1).await;
        let (first, second) = tokio::join!(
            claim_next_request(&first_db, Duration::from_secs(30)),
            claim_next_request(&second_db, Duration::from_secs(30)),
        );
        let claims = [
            first.expect("first independent claim query"),
            second.expect("second independent claim query"),
        ];
        assert_eq!(claims.iter().filter(|claim| claim.is_some()).count(), 1);
        let claim = claims.into_iter().flatten().next().unwrap();
        assert_eq!(claim.request_id, source.request_id.unwrap());
        process_claim(&first_db, &claim)
            .await
            .expect("process only claimed request once");
        let cases = resource_reconciliation::Entity::find()
            .filter(resource_reconciliation::Column::TenantId.eq(source.tenant_id))
            .filter(resource_reconciliation::Column::ResourceId.eq(source.resource_id))
            .all(&db)
            .await
            .expect("read single Reconciliation case");
        assert_eq!(cases.len(), 1);
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_worker_reprocessing_the_same_request_is_idempotent() {
        let (_url, _schema, db) = test_database().await;
        let source = fixture(&db, true, "plan_requested").await;
        let request_id = source.request_id.expect("fixture includes a request");
        let claim = claim_next_request(&db, Duration::from_secs(30))
            .await
            .expect("claim original request")
            .expect("request is claimable");
        let first = process_claim(&db, &claim)
            .await
            .expect("process original request");
        assert!(matches!(
            first,
            ReconciliationWorkerTick::Processed {
                result: "completed",
                ..
            }
        ));
        let first_reconciliation_id = device_plan_request::Entity::find_by_id(request_id)
            .one(&db)
            .await
            .expect("read original request")
            .expect("request exists")
            .resource_reconciliation_id
            .expect("completed request links to a Reconciliation");

        assert_eq!(
            process_claim(&db, &claim)
                .await
                .expect("replayed claim must be fenced"),
            ReconciliationWorkerTick::LeaseLost { request_id }
        );
        let replayed = create_from_device_plan_request(&db, source.tenant_id, request_id)
            .await
            .expect("replaying the same source Request returns its original Reconciliation");
        assert_eq!(replayed.id, first_reconciliation_id);
        let count: i64 = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM resource_reconciliations WHERE tenant_id=$1 AND resource_id=$2",
                vec![source.tenant_id.into(), source.resource_id.into()],
            ))
            .await
            .expect("count Reconciliation records")
            .expect("Reconciliation count row")
            .try_get_by("count")
            .expect("decode Reconciliation count");
        assert_eq!(count, 1, "reprocessing cannot create a second aggregate");
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_worker_recovers_existing_reconciliation_before_request_ack() {
        let (_url, _schema, db) = test_database().await;
        let source = fixture(&db, true, "plan_requested").await;
        let request_id = source.request_id.expect("fixture includes a request");

        // Simulate a process that committed the aggregate but stopped before
        // acknowledging the Request. The next Worker must attach to this row.
        let already_committed = create_from_device_plan_request(&db, source.tenant_id, request_id)
            .await
            .expect("commit Reconciliation before Request acknowledgement");
        let pending_request = device_plan_request::Entity::find_by_id(request_id)
            .one(&db)
            .await
            .expect("read Request after simulated interrupted Worker")
            .expect("Request exists");
        assert_eq!(pending_request.status, "pending");
        assert!(pending_request.resource_reconciliation_id.is_none());

        let claim = claim_next_request(&db, Duration::from_secs(30))
            .await
            .expect("claim Request after simulated process restart")
            .expect("pending Request is claimable");
        assert_eq!(
            process_claim(&db, &claim)
                .await
                .expect("recover committed Reconciliation and acknowledge Request"),
            ReconciliationWorkerTick::Processed {
                request_id,
                result: "completed",
            }
        );

        let recovered = device_plan_request::Entity::find_by_id(request_id)
            .one(&db)
            .await
            .expect("read recovered Request")
            .expect("Request exists");
        assert_eq!(recovered.status, "completed");
        assert_eq!(
            recovered.result_code.as_deref(),
            Some("reconciliation_recovered")
        );
        assert_eq!(
            recovered.resource_reconciliation_id,
            Some(already_committed.id)
        );
        let cases = resource_reconciliation::Entity::find()
            .filter(resource_reconciliation::Column::TenantId.eq(source.tenant_id))
            .filter(resource_reconciliation::Column::ResourceId.eq(source.resource_id))
            .all(&db)
            .await
            .expect("read Reconciliation records after recovery");
        assert_eq!(
            cases.len(),
            1,
            "recovery must not create a duplicate aggregate"
        );
    }

    #[tokio::test]
    #[ignore = "subprocess helper for reconciliation_worker_separate_core_processes_claim_once"]
    async fn reconciliation_worker_claim_process_child() {
        let Ok(gate_dir) = std::env::var("MARRON_RECONCILIATION_CLAIM_GATE_DIR") else {
            return;
        };
        let gate_dir = std::path::PathBuf::from(gate_dir);
        let worker_id = std::env::var("MARRON_RECONCILIATION_CLAIM_WORKER_ID")
            .expect("parent provides an isolated process Worker ID");
        let database_url = std::env::var("MARRON_TEST_DATABASE_URL")
            .expect("parent provides the disposable PostgreSQL URL");
        let schema = std::env::var("MARRON_TEST_DATABASE_SCHEMA")
            .expect("parent provides the isolated PostgreSQL schema");
        let db = connect_in_schema(&database_url, &schema, 1).await;
        fs::write(
            gate_dir.join(format!("ready-{worker_id}")),
            std::process::id().to_string(),
        )
        .expect("write process readiness marker");

        tokio::time::timeout(Duration::from_secs(20), async {
            while !gate_dir.join("go").exists() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("parent releases both independent Core Workers together");

        let worker = ReconciliationWorker::new(
            db,
            ReconciliationWorkerConfig {
                poll_interval: Duration::from_millis(50),
                lease_duration: Duration::from_secs(30),
            },
        )
        .expect("create independent PostgreSQL-backed Reconciliation Worker");
        let outcome = match worker.run_once().await.expect("claim one shared request") {
            ReconciliationWorkerTick::Idle => "idle".to_owned(),
            ReconciliationWorkerTick::Processed { result, .. } => {
                format!("processed:{result}")
            }
            ReconciliationWorkerTick::LeaseLost { .. } => "lease-lost".to_owned(),
        };
        fs::write(gate_dir.join(format!("result-{worker_id}")), outcome)
            .expect("write process WorkerTick result");
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL and spawns independent Core Worker processes"]
    async fn reconciliation_worker_separate_core_processes_claim_once() {
        let (database_url, schema, db) = test_database().await;
        let source = fixture(&db, true, "plan_requested").await;
        let gate_dir =
            std::env::temp_dir().join(format!("marron-reconciliation-claim-{}", Uuid::new_v4()));
        fs::create_dir_all(&gate_dir).expect("create isolated process coordination directory");
        let executable = std::env::current_exe().expect("locate Rust integration test executable");
        let mut children = Vec::new();
        for worker_id in ["a", "b"] {
            let child = Command::new(&executable)
                .args([
                    "--exact",
                    "reconciliation_integration_tests::tests::reconciliation_worker_claim_process_child",
                    "--ignored",
                    "--nocapture",
                ])
                .env("MARRON_TEST_DATABASE_URL", &database_url)
                .env("MARRON_TEST_DATABASE_SCHEMA", &schema)
                .env("MARRON_RECONCILIATION_CLAIM_GATE_DIR", &gate_dir)
                .env("MARRON_RECONCILIATION_CLAIM_WORKER_ID", worker_id)
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .spawn()
                .expect("spawn an independent Core Worker process");
            children.push(child);
        }

        let readiness_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        while !(gate_dir.join("ready-a").exists() && gate_dir.join("ready-b").exists()) {
            if tokio::time::Instant::now() >= readiness_deadline {
                for child in &mut children {
                    let _ = child.kill();
                    let _ = child.wait();
                }
                panic!("both independent Core Worker processes must connect to PostgreSQL");
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        fs::write(gate_dir.join("go"), "start").expect("release both Workers simultaneously");

        let result_deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        while !(gate_dir.join("result-a").exists() && gate_dir.join("result-b").exists()) {
            if tokio::time::Instant::now() >= result_deadline {
                for child in &mut children {
                    let _ = child.kill();
                    let _ = child.wait();
                }
                panic!("both Core Worker processes must finish their claim attempt");
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        for child in &mut children {
            assert!(child.wait().expect("wait for Worker process").success());
        }
        let outcomes = [
            fs::read_to_string(gate_dir.join("result-a")).expect("read first process result"),
            fs::read_to_string(gate_dir.join("result-b")).expect("read second process result"),
        ];
        assert_eq!(
            outcomes.iter().filter(|outcome| *outcome == "idle").count(),
            1,
            "one independent Core must observe the request as already claimed"
        );
        assert_eq!(
            outcomes
                .iter()
                .filter(|outcome| *outcome == "processed:completed")
                .count(),
            1,
            "exactly one independent Core must complete the shared request"
        );

        let request = device_plan_request::Entity::find_by_id(source.request_id.unwrap())
            .one(&db)
            .await
            .expect("read Request after multi-process claim race")
            .expect("Request exists");
        assert_eq!(request.status, "completed");
        let cases = resource_reconciliation::Entity::find()
            .filter(resource_reconciliation::Column::TenantId.eq(source.tenant_id))
            .filter(resource_reconciliation::Column::ResourceId.eq(source.resource_id))
            .all(&db)
            .await
            .expect("read Reconciliation set after multi-process claim race");
        assert_eq!(
            cases.len(),
            1,
            "two Core processes create one Reconciliation"
        );
        fs::remove_dir_all(&gate_dir).expect("remove process coordination directory");
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_worker_same_fingerprint_requests_share_one_reconciliation() {
        let (_url, _schema, db) = test_database().await;
        let source = fixture(&db, false, "pending").await;
        let first = decide_drift(
            &db,
            source.tenant_id,
            source.principal_id,
            source.drift_id,
            DriftDecision {
                action: "plan".into(),
                note: None,
            },
        )
        .await
        .expect("create first fingerprinted request");
        let first_request_id = Uuid::parse_str(first["request_id"].as_str().unwrap())
            .expect("first response request ID");
        let second_principal = Uuid::new_v4();
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO principals (id,tenant_id,kind) VALUES ($1,$2,'user')",
            vec![second_principal.into(), source.tenant_id.into()],
        ))
        .await
        .expect("create second authorized Principal");
        let second = decide_drift(
            &db,
            source.tenant_id,
            second_principal,
            source.drift_id,
            DriftDecision {
                action: "plan".into(),
                note: Some("same evidence from another Principal".into()),
            },
        )
        .await
        .expect("deduplicate same source fingerprint");
        assert_eq!(second["request_id"], first_request_id.to_string());
        assert_eq!(second["deduplicated"], true);

        let claim = claim_next_request(&db, Duration::from_secs(30))
            .await
            .expect("claim canonical fingerprint request")
            .expect("one canonical request exists");
        assert_eq!(claim.request_id, first_request_id);
        process_claim(&db, &claim)
            .await
            .expect("create Reconciliation for canonical request");
        let first_replay = create_from_device_plan_request(&db, source.tenant_id, first_request_id)
            .await
            .expect("first identical source maps to existing Reconciliation");
        let second_replay =
            create_from_device_plan_request(&db, source.tenant_id, first_request_id)
                .await
                .expect("second identical source maps to existing Reconciliation");
        assert_eq!(first_replay.id, second_replay.id);
        assert_eq!(
            first_replay.request_fingerprint,
            second_replay.request_fingerprint
        );
        assert_eq!(first_replay.request_fingerprint.len(), 64);
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_worker_defers_different_fingerprint_for_same_resource() {
        let (_url, _schema, db) = test_database().await;
        let source = fixture(&db, true, "plan_requested").await;
        let first_claim = claim_next_request(&db, Duration::from_secs(30))
            .await
            .expect("claim first request")
            .expect("first request is claimable");
        process_claim(&db, &first_claim)
            .await
            .expect("create first Reconciliation");
        let original = resource_reconciliation::Entity::find()
            .filter(resource_reconciliation::Column::TenantId.eq(source.tenant_id))
            .filter(resource_reconciliation::Column::ResourceId.eq(source.resource_id))
            .one(&db)
            .await
            .expect("read original Reconciliation")
            .expect("original Reconciliation exists");

        let different = add_distinct_request(&db, &source, false, None).await;
        assert_ne!(different.fingerprint, original.request_fingerprint);
        assert_ne!(different.drift_id, source.drift_id);
        assert_ne!(different.snapshot_id, source.snapshot_id);
        assert_eq!(different.observation_id, source.observation_id);
        let second_claim = claim_next_request(&db, Duration::from_secs(30))
            .await
            .expect("claim different request")
            .expect("different request remains independently claimable");
        assert_eq!(second_claim.request_id, different.request_id);
        assert_eq!(
            process_claim(&db, &second_claim)
                .await
                .expect("record active Reconciliation conflict"),
            ReconciliationWorkerTick::Processed {
                request_id: different.request_id,
                result: "deferred",
            }
        );

        let deferred = device_plan_request::Entity::find_by_id(different.request_id)
            .one(&db)
            .await
            .expect("read deferred request")
            .expect("deferred request exists");
        assert_eq!(deferred.status, "deferred");
        assert_eq!(
            deferred.result_code.as_deref(),
            Some("active_reconciliation_conflict")
        );
        assert!(
            deferred
                .result_message
                .as_deref()
                .unwrap()
                .contains(&original.id.to_string())
        );
        assert!(deferred.resource_reconciliation_id.is_none());
        assert!(deferred.completed_at.is_none());
        assert_eq!(
            deferred.request_fingerprint.as_deref(),
            Some(different.fingerprint.as_str())
        );

        let unchanged = get(&db, source.tenant_id, original.id)
            .await
            .expect("read original Reconciliation after conflict");
        assert_eq!(unchanged.request_fingerprint, original.request_fingerprint);
        assert_eq!(
            unchanged.device_plan_request_id,
            original.device_plan_request_id
        );
        assert_eq!(unchanged.drift_candidate_id, original.drift_candidate_id);
        let case_count: i64 = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT count(*)::bigint AS count FROM resource_reconciliations WHERE tenant_id=$1 AND resource_id=$2",
                vec![source.tenant_id.into(), source.resource_id.into()],
            ))
            .await
            .expect("count unchanged Reconciliation records")
            .expect("Reconciliation count row")
            .try_get_by("count")
            .expect("decode Reconciliation count");
        assert_eq!(case_count, 1);
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_worker_different_desired_state_version_is_not_deduplicated() {
        let (_url, _schema, db) = test_database().await;
        let source = fixture(&db, true, "plan_requested").await;
        let first_claim = claim_next_request(&db, Duration::from_secs(30))
            .await
            .expect("claim first request")
            .expect("first request is claimable");
        process_claim(&db, &first_claim)
            .await
            .expect("create first Reconciliation");
        let original = resource_reconciliation::Entity::find()
            .filter(resource_reconciliation::Column::TenantId.eq(source.tenant_id))
            .filter(resource_reconciliation::Column::ResourceId.eq(source.resource_id))
            .one(&db)
            .await
            .expect("read original Reconciliation")
            .expect("original Reconciliation exists");

        let different = add_distinct_request(&db, &source, true, Some(1600)).await;
        let payload = device_plan_request::Entity::find_by_id(different.request_id)
            .one(&db)
            .await
            .expect("read distinct-version Request")
            .expect("request exists")
            .request_payload;
        assert_eq!(payload["desired_state_version"], 2);
        assert_ne!(different.fingerprint, original.request_fingerprint);
        let claim = claim_next_request(&db, Duration::from_secs(30))
            .await
            .expect("claim distinct-version request")
            .expect("distinct-version request is claimable");
        assert_eq!(claim.request_id, different.request_id);
        process_claim(&db, &claim)
            .await
            .expect("defer different-version request");

        let deferred = device_plan_request::Entity::find_by_id(different.request_id)
            .one(&db)
            .await
            .expect("read deferred request")
            .expect("request exists");
        assert_eq!(deferred.status, "deferred");
        assert_eq!(
            deferred.result_code.as_deref(),
            Some("active_reconciliation_conflict")
        );
        assert!(deferred.resource_reconciliation_id.is_none());
        let unchanged = get(&db, source.tenant_id, original.id)
            .await
            .expect("read original Reconciliation");
        assert_eq!(unchanged.desired_state_version, 1);
        assert_eq!(unchanged.desired_state_snapshot["network"]["mtu"], 1500);
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_worker_different_observation_and_drift_preserve_both_requests() {
        let (_url, _schema, db) = test_database().await;
        let source = fixture(&db, true, "plan_requested").await;
        let first_claim = claim_next_request(&db, Duration::from_secs(30))
            .await
            .expect("claim first request")
            .expect("first request is claimable");
        process_claim(&db, &first_claim)
            .await
            .expect("create first Reconciliation");
        let original = resource_reconciliation::Entity::find()
            .filter(resource_reconciliation::Column::TenantId.eq(source.tenant_id))
            .filter(resource_reconciliation::Column::ResourceId.eq(source.resource_id))
            .one(&db)
            .await
            .expect("read original Reconciliation")
            .expect("original Reconciliation exists");

        let different = add_distinct_request(&db, &source, true, None).await;
        assert_ne!(different.observation_id, original.source_observation_id);
        assert_ne!(different.snapshot_id, original.source_snapshot_id);
        assert_ne!(different.drift_id, original.drift_candidate_id);
        let claim = claim_next_request(&db, Duration::from_secs(30))
            .await
            .expect("claim newer Observation request")
            .expect("new request is claimable");
        assert_eq!(claim.request_id, different.request_id);
        process_claim(&db, &claim)
            .await
            .expect("defer request with different source Observation");

        let deferred = device_plan_request::Entity::find_by_id(different.request_id)
            .one(&db)
            .await
            .expect("read deferred source request")
            .expect("request exists");
        assert_eq!(deferred.status, "deferred");
        assert_eq!(deferred.drift_candidate_id, different.drift_id);
        assert_eq!(
            deferred.request_fingerprint.as_deref(),
            Some(different.fingerprint.as_str())
        );
        assert_eq!(
            deferred.request_payload["observation_id"],
            different.observation_id.to_string()
        );
        assert_eq!(
            deferred.request_payload["snapshot_id"],
            different.snapshot_id.to_string()
        );
        assert!(deferred.resource_reconciliation_id.is_none());

        let unchanged = get(&db, source.tenant_id, original.id)
            .await
            .expect("original Reconciliation remains immutable");
        assert_eq!(unchanged.drift_candidate_id, source.drift_id);
        assert_eq!(unchanged.source_observation_id, source.observation_id);
        assert_eq!(unchanged.source_snapshot_id, source.snapshot_id);
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_worker_parallel_distinct_requests_preserve_source_evidence() {
        let (url, schema, db) = test_database().await;
        let source = fixture(&db, true, "plan_requested").await;
        let different = add_distinct_request(&db, &source, false, None).await;
        let first_db = connect_in_schema(&url, &schema, 1).await;
        let second_db = connect_in_schema(&url, &schema, 1).await;
        let (first_claim, second_claim) = tokio::join!(
            claim_next_request(&first_db, Duration::from_secs(30)),
            claim_next_request(&second_db, Duration::from_secs(30)),
        );
        let claims = [
            first_claim.expect("first Worker claim query"),
            second_claim.expect("second Worker claim query"),
        ];
        assert!(claims.iter().all(Option::is_some));
        let first_claim = claims[0].as_ref().unwrap().clone();
        let second_claim = claims[1].as_ref().unwrap().clone();
        assert_ne!(first_claim.request_id, second_claim.request_id);
        assert_eq!(
            [first_claim.request_id, second_claim.request_id]
                .into_iter()
                .collect::<std::collections::HashSet<_>>()
                .len(),
            2
        );

        let (first_result, second_result) = tokio::join!(
            process_claim(&first_db, &first_claim),
            process_claim(&second_db, &second_claim),
        );
        let outcomes = [
            first_result.expect("first Worker commits an outcome"),
            second_result.expect("second Worker commits an outcome"),
        ];
        assert_eq!(
            outcomes
                .iter()
                .filter(|outcome| matches!(
                    outcome,
                    ReconciliationWorkerTick::Processed {
                        result: "completed",
                        ..
                    }
                ))
                .count(),
            1,
            "only one distinct request may create the active Reconciliation"
        );
        assert_eq!(
            outcomes
                .iter()
                .filter(|outcome| matches!(
                    outcome,
                    ReconciliationWorkerTick::Processed {
                        result: "failed",
                        ..
                    }
                ))
                .count(),
            1,
            "the superseded source request is recorded as stale, not deduplicated"
        );

        let first = device_plan_request::Entity::find_by_id(first_claim.request_id)
            .one(&db)
            .await
            .expect("read first request")
            .expect("first request exists");
        let second = device_plan_request::Entity::find_by_id(second_claim.request_id)
            .one(&db)
            .await
            .expect("read second request")
            .expect("second request exists");
        let requests = [&first, &second];
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.status == "completed")
                .count(),
            1
        );
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.status == "failed")
                .count(),
            1
        );
        let stale_request = requests
            .iter()
            .find(|request| request.status == "failed")
            .expect("the earlier source request is explicitly failed");
        assert_eq!(
            stale_request.result_code.as_deref(),
            Some("stale_source_evidence")
        );
        assert!(stale_request.result_message.is_some());
        assert!(stale_request.resource_reconciliation_id.is_none());
        assert_eq!(
            stale_request.request_payload["snapshot_id"],
            source.snapshot_id.to_string()
        );
        assert!(
            requests
                .iter()
                .all(|request| !request.request_payload.is_null())
        );
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.resource_reconciliation_id.is_some())
                .count(),
            1,
            "only the winning request receives the active Reconciliation link"
        );
        let cases = resource_reconciliation::Entity::find()
            .filter(resource_reconciliation::Column::TenantId.eq(source.tenant_id))
            .filter(resource_reconciliation::Column::ResourceId.eq(source.resource_id))
            .all(&db)
            .await
            .expect("read serialized Reconciliation set");
        assert_eq!(cases.len(), 1);
        assert!(
            cases[0].request_fingerprint
                == first.request_fingerprint.as_deref().unwrap_or_default()
                || cases[0].request_fingerprint
                    == second.request_fingerprint.as_deref().unwrap_or_default()
        );
        assert_ne!(different.request_id, source.request_id.unwrap());
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_worker_lease_reclaim_defers_then_retries_after_active_case_closes() {
        let (_url, _schema, db) = test_database().await;
        let source = fixture(&db, true, "plan_requested").await;
        let first_claim = claim_next_request(&db, Duration::from_secs(30))
            .await
            .expect("claim initial source request")
            .expect("initial request is claimable");
        process_claim(&db, &first_claim)
            .await
            .expect("create first active Reconciliation");
        let original = device_plan_request::Entity::find_by_id(source.request_id.unwrap())
            .one(&db)
            .await
            .expect("read original Request")
            .expect("original Request exists");
        let active_id = original
            .resource_reconciliation_id
            .expect("original Request has active link");
        let different = add_distinct_request(&db, &source, false, None).await;
        let old_owner = claim_next_request(&db, Duration::from_secs(30))
            .await
            .expect("claim competing request")
            .expect("second request is claimable");
        assert_eq!(old_owner.request_id, different.request_id);
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE device_plan_requests SET lease_until=clock_timestamp()-interval '1 second' WHERE tenant_id=$1 AND id=$2 AND claim_owner=$3 AND claim_generation=$4",
            vec![source.tenant_id.into(), different.request_id.into(), old_owner.lease_owner.into(), old_owner.generation.into()],
        ))
        .await
        .expect("expire first claim lease");
        let replacement = claim_next_request(&db, Duration::from_secs(30))
            .await
            .expect("reclaim expired distinct request")
            .expect("expired request can be reclaimed");
        assert_eq!(replacement.request_id, different.request_id);
        assert!(replacement.generation > old_owner.generation);
        assert_ne!(replacement.lease_owner, old_owner.lease_owner);
        assert_eq!(
            process_claim(&db, &old_owner)
                .await
                .expect("stale owner cannot record a result"),
            ReconciliationWorkerTick::LeaseLost {
                request_id: different.request_id
            }
        );
        assert_eq!(
            process_claim(&db, &replacement)
                .await
                .expect("replacement owner records active conflict"),
            ReconciliationWorkerTick::Processed {
                request_id: different.request_id,
                result: "deferred",
            }
        );
        let deferred = device_plan_request::Entity::find_by_id(different.request_id)
            .one(&db)
            .await
            .expect("read deferred Request")
            .expect("request exists");
        assert_eq!(deferred.status, "deferred");
        assert_eq!(deferred.claim_generation, replacement.generation);
        assert!(deferred.resource_reconciliation_id.is_none());
        assert!(deferred.completed_at.is_none());

        fail_reconciliation(&db, source.tenant_id, active_id, source.principal_id).await;
        let retry = claim_next_request(&db, Duration::from_secs(30))
            .await
            .expect("claim deferred request after active Reconciliation terminates")
            .expect("deferred request is eligible once active slot is free");
        assert_eq!(retry.request_id, different.request_id);
        assert!(retry.generation > replacement.generation);
        assert_eq!(
            process_claim(&db, &retry)
                .await
                .expect("retry deferred request against current evidence"),
            ReconciliationWorkerTick::Processed {
                request_id: different.request_id,
                result: "completed",
            }
        );
        let completed = device_plan_request::Entity::find_by_id(different.request_id)
            .one(&db)
            .await
            .expect("read retried request")
            .expect("request exists");
        assert_eq!(completed.status, "completed");
        assert!(completed.resource_reconciliation_id.is_some());
        assert!(completed.completed_at.is_some());
        let cases = resource_reconciliation::Entity::find()
            .filter(resource_reconciliation::Column::TenantId.eq(source.tenant_id))
            .filter(resource_reconciliation::Column::ResourceId.eq(source.resource_id))
            .all(&db)
            .await
            .expect("read terminal and replacement Reconciliations");
        assert_eq!(cases.len(), 2);
        assert!(
            cases
                .iter()
                .any(|case| case.id == active_id && case.status == "failed")
        );
        assert!(
            cases
                .iter()
                .any(|case| case.device_plan_request_id == different.request_id)
        );
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_migration_supports_up_down_and_reup() {
        let url = std::env::var("MARRON_TEST_DATABASE_URL")
            .expect("set MARRON_TEST_DATABASE_URL to a disposable PostgreSQL database");
        let base = connect(&url, 1).await;
        let schema = format!("reconcile_migration_{}", Uuid::new_v4().simple());
        base.execute_unprepared(&format!("CREATE SCHEMA {schema}"))
            .await
            .expect("create isolated migration test schema");

        let db = connect(&url, 1).await;
        db.execute_unprepared(&format!("SET search_path TO {schema}, public"))
            .await
            .expect("select isolated schema");
        Migrator::up(&db, None)
            .await
            .expect("initial migration Up including reconciliation");
        // Remove Phase 3.3-F/E/D/C/B/A (0030 through 0025) so the aggregate
        // introduced by A is absent before re-Up.
        Migrator::down(&db, Some(6))
            .await
            .expect("Phase 3.3-F/E/D/C/B/A migrations Down");
        let absent = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "SELECT NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema=$1 AND table_name='resource_reconciliations') AS absent",
                vec![schema.clone().into()],
            ))
            .await
            .expect("inspect migration Down result")
            .expect("migration metadata row")
            .try_get_by::<bool, _>("absent")
            .expect("decode missing relation check");
        assert!(absent, "Down removes the reconciliation aggregate");
        Migrator::up(&db, None)
            .await
            .expect("migration Re-Up after Down");

        db.close().await.expect("close isolated migration database");
        base.execute_unprepared(&format!("DROP SCHEMA {schema} CASCADE"))
            .await
            .expect("drop isolated migration schema");
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_ui_read_projections_are_tenant_scoped_paginated_and_event_complete() {
        let (_url, _schema, db) = test_database().await;
        let source = fixture(&db, true, "plan_requested").await;
        let request_id = source
            .request_id
            .expect("fixture includes a Device Plan Request");
        let created = create_from_device_plan_request(&db, source.tenant_id, request_id)
            .await
            .expect("create Reconciliation for UI projection");

        let page = crate::reconciliation_read::list(
            &db,
            source.tenant_id,
            crate::reconciliation_read::ReconciliationListQuery {
                limit: 1,
                offset: 0,
                status: Some("pending".into()),
                resource_id: Some(source.resource_id),
            },
        )
        .await
        .expect("list tenant Reconciliations for UI");
        assert_eq!(page.total, 1);
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].id, created.id);
        assert_eq!(page.items[0].resource_id, source.resource_id);
        assert_eq!(page.items[0].status, "pending");

        let next_page = crate::reconciliation_read::list(
            &db,
            source.tenant_id,
            crate::reconciliation_read::ReconciliationListQuery {
                limit: 1,
                offset: 1,
                status: None,
                resource_id: None,
            },
        )
        .await
        .expect("read empty second page");
        assert_eq!(next_page.total, 1);
        assert!(next_page.items.is_empty());

        let other_tenant = fixture(&db, false, "pending").await;
        let other_page = crate::reconciliation_read::list(
            &db,
            other_tenant.tenant_id,
            crate::reconciliation_read::ReconciliationListQuery {
                limit: 100,
                offset: 0,
                status: None,
                resource_id: None,
            },
        )
        .await
        .expect("list the other Tenant's own Reconciliations");
        assert_eq!(other_page.total, 0);
        assert!(other_page.items.is_empty());
        assert!(matches!(
            crate::reconciliation_read::get(&db, other_tenant.tenant_id, created.id).await,
            Err(crate::reconciliation_read::ReconciliationReadError::NotFound)
        ));
        assert!(matches!(
            crate::reconciliation_read::events(&db, other_tenant.tenant_id, created.id).await,
            Err(crate::reconciliation_read::ReconciliationReadError::NotFound)
        ));

        let detail = crate::reconciliation_read::get(&db, source.tenant_id, created.id)
            .await
            .expect("load full Reconciliation detail projection");
        assert_eq!(detail["reconciliation"]["id"], created.id.to_string());
        assert_eq!(detail["reconciliation"]["status"], "pending");
        assert_eq!(detail["resource"]["id"], source.resource_id.to_string());
        assert_eq!(detail["request"]["id"], request_id.to_string());
        assert_eq!(
            detail["source_observation"]["id"],
            source.observation_id.to_string()
        );
        assert_eq!(
            detail["source_snapshot"]["id"],
            source.snapshot_id.to_string()
        );
        assert_eq!(detail["desired_state"]["version"], 1);
        assert_eq!(detail["desired_state"]["is_current_revision"], true);
        assert_eq!(
            detail["authorization"]["matches_captured_fingerprint"],
            true
        );
        assert_eq!(detail["history"].as_array().map(Vec::len), Some(1));

        let events = crate::reconciliation_read::events(&db, source.tenant_id, created.id)
            .await
            .expect("load Audit, transition, Outbox and receipt projection");
        assert_eq!(events["transitions"].as_array().map(Vec::len), Some(1));
        assert_eq!(events["transitions"][0]["to_state"], "pending");
        assert!(
            events["audit"]
                .as_array()
                .is_some_and(|items| !items.is_empty())
        );
        assert_eq!(events["outbox"].as_array().map(Vec::len), Some(1));

        let cancelled = crate::reconciliation_read::cancel_before_execution(
            &db,
            source.tenant_id,
            source.principal_id,
            created.id,
            created.revision,
            "operator requested cancellation".into(),
        )
        .await
        .expect("cancel pending Reconciliation before execution");
        assert_eq!(cancelled.status, "cancelled");
        assert_eq!(cancelled.revision, created.revision + 1);
        assert!(matches!(
            crate::reconciliation_read::cancel_before_execution(
                &db,
                source.tenant_id,
                source.principal_id,
                created.id,
                created.revision,
                "stale cancellation".into(),
            )
            .await,
            Err(crate::reconciliation_read::ReconciliationReadError::Conflict(_))
        ));
        let final_events = crate::reconciliation_read::events(&db, source.tenant_id, created.id)
            .await
            .expect("read cancellation Audit / Outbox projection");
        assert_eq!(
            final_events["transitions"].as_array().map(Vec::len),
            Some(2)
        );
        assert_eq!(final_events["outbox"].as_array().map(Vec::len), Some(2));

        assert!(matches!(
            crate::reconciliation_read::list(
                &db,
                source.tenant_id,
                crate::reconciliation_read::ReconciliationListQuery {
                    limit: 1,
                    offset: 0,
                    status: Some("arbitrary_mutation".into()),
                    resource_id: None,
                },
            )
            .await,
            Err(crate::reconciliation_read::ReconciliationReadError::Invalid(_))
        ));
    }

    #[tokio::test]
    #[ignore = "requires MARRON_TEST_DATABASE_URL pointing to a disposable PostgreSQL database"]
    async fn reconciliation_http_reads_filter_resource_policies_before_pagination_and_redact_related_data()
     {
        let (_url, _schema, db) = test_database().await;
        let source_a = fixture(&db, true, "plan_requested").await;
        let source_b = fixture_in_same_tenant(&db, &source_a, true, "plan_requested").await;
        let request_a = source_a.request_id.expect("Resource A request");
        let request_b = source_b.request_id.expect("Resource B request");
        let reconciliation_a = create_from_device_plan_request(&db, source_a.tenant_id, request_a)
            .await
            .expect("create Resource A Reconciliation");
        let reconciliation_b = create_from_device_plan_request(&db, source_b.tenant_id, request_b)
            .await
            .expect("create Resource B Reconciliation");
        let app = httpapi::router(db.clone());
        let operator_token = session_for_principal(&db, source_a.principal_id).await;

        // A Resource-scoped operations:read grant is sufficient to see the
        // Reconciliation itself. Discovery / WorkPlan / Job projections remain
        // separately gated and are not prerequisites for the list.
        grant_resource_policy(
            &db,
            source_a.tenant_id,
            source_a.principal_id,
            source_a.resource_id,
            "operations:read",
            "allow",
        )
        .await;
        grant_resource_policy(
            &db,
            source_a.tenant_id,
            source_a.principal_id,
            source_b.resource_id,
            "operations:read",
            "allow",
        )
        .await;

        let first_page = api_get(
            &app,
            &operator_token,
            "/api/v1/reconciliations?limit=1&offset=0",
        )
        .await;
        assert_eq!(first_page.status(), StatusCode::OK);
        let first_page = api_json(first_page).await;
        assert_eq!(first_page["total"], 2);
        assert_eq!(first_page["items"].as_array().map(Vec::len), Some(1));

        let second_page = api_json(
            api_get(
                &app,
                &operator_token,
                "/api/v1/reconciliations?limit=1&offset=1",
            )
            .await,
        )
        .await;
        assert_eq!(second_page["total"], 2);
        assert_eq!(second_page["items"].as_array().map(Vec::len), Some(1));
        let visible_resources = [
            first_page["items"][0]["resource_id"]
                .as_str()
                .expect("first Resource id"),
            second_page["items"][0]["resource_id"]
                .as_str()
                .expect("second Resource id"),
        ];
        assert!(visible_resources.contains(&source_a.resource_id.to_string().as_str()));
        assert!(visible_resources.contains(&source_b.resource_id.to_string().as_str()));

        // A deny on Resource B wins over its allow, and it is applied before
        // counting and pagination. Resource A still returns successfully.
        grant_resource_policy(
            &db,
            source_a.tenant_id,
            source_a.principal_id,
            source_b.resource_id,
            "operations:read",
            "deny",
        )
        .await;
        let filtered = api_get(
            &app,
            &operator_token,
            "/api/v1/reconciliations?limit=1&offset=0",
        )
        .await;
        assert_eq!(filtered.status(), StatusCode::OK);
        let filtered = api_json(filtered).await;
        assert_eq!(filtered["total"], 1);
        assert_eq!(filtered["items"].as_array().map(Vec::len), Some(1));
        assert_eq!(
            filtered["items"][0]["resource_id"],
            source_a.resource_id.to_string()
        );
        let filtered_offset = api_json(
            api_get(
                &app,
                &operator_token,
                "/api/v1/reconciliations?limit=1&offset=1",
            )
            .await,
        )
        .await;
        assert_eq!(filtered_offset["total"], 1);
        assert_eq!(filtered_offset["items"].as_array().map(Vec::len), Some(0));

        let denied_detail = api_get(
            &app,
            &operator_token,
            &format!("/api/v1/reconciliations/{}", reconciliation_b.id),
        )
        .await;
        assert_eq!(denied_detail.status(), StatusCode::FORBIDDEN);

        let operations_only_detail = api_get(
            &app,
            &operator_token,
            &format!("/api/v1/reconciliations/{}", reconciliation_a.id),
        )
        .await;
        assert_eq!(operations_only_detail.status(), StatusCode::OK);
        let operations_only_detail = api_json(operations_only_detail).await;
        assert!(operations_only_detail.get("request").is_none());
        assert!(operations_only_detail.get("source_observation").is_none());
        assert!(
            operations_only_detail["reconciliation"]
                .get("source_path")
                .is_none()
        );

        grant_resource_policy(
            &db,
            source_a.tenant_id,
            source_a.principal_id,
            source_a.resource_id,
            "discovery:read",
            "allow",
        )
        .await;
        let discovery_detail = api_json(
            api_get(
                &app,
                &operator_token,
                &format!("/api/v1/reconciliations/{}", reconciliation_a.id),
            )
            .await,
        )
        .await;
        assert_eq!(discovery_detail["request"]["id"], request_a.to_string());
        assert_eq!(
            discovery_detail["source_observation"]["id"],
            source_a.observation_id.to_string()
        );

        // A second Principal has only Resource-scoped audit:read. It can read
        // the event projection without operations:read or discovery:read.
        let audit_reader_id = Uuid::new_v4();
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO principals (id,tenant_id,kind,is_system_admin) VALUES ($1,$2,'user',false)",
            vec![audit_reader_id.into(), source_a.tenant_id.into()],
        ))
        .await
        .expect("create audit-only Principal");
        let audit_token = session_for_principal(&db, audit_reader_id).await;
        grant_resource_policy(
            &db,
            source_a.tenant_id,
            audit_reader_id,
            source_a.resource_id,
            "audit:read",
            "allow",
        )
        .await;
        let audit_events = api_get(
            &app,
            &audit_token,
            &format!("/api/v1/reconciliations/{}/events", reconciliation_a.id),
        )
        .await;
        assert_eq!(audit_events.status(), StatusCode::OK);
        let audit_events = api_json(audit_events).await;
        assert!(audit_events["transitions"].is_array());
        let audit_without_grant = api_get(
            &app,
            &audit_token,
            &format!("/api/v1/reconciliations/{}/events", reconciliation_b.id),
        )
        .await;
        assert_eq!(audit_without_grant.status(), StatusCode::FORBIDDEN);
        let audit_reader_detail = api_get(
            &app,
            &audit_token,
            &format!("/api/v1/reconciliations/{}", reconciliation_a.id),
        )
        .await;
        assert_eq!(audit_reader_detail.status(), StatusCode::FORBIDDEN);

        // A Reconciliation in another Tenant remains indistinguishable from
        // a missing record, even when the caller has Resource policies here.
        let other_tenant = fixture(&db, true, "plan_requested").await;
        let other_request = other_tenant.request_id.expect("other Tenant request");
        let other_reconciliation =
            create_from_device_plan_request(&db, other_tenant.tenant_id, other_request)
                .await
                .expect("create other Tenant Reconciliation");
        let cross_tenant = api_get(
            &app,
            &audit_token,
            &format!("/api/v1/reconciliations/{}/events", other_reconciliation.id),
        )
        .await;
        assert_eq!(cross_tenant.status(), StatusCode::NOT_FOUND);

        // The batch authorizer preserves system-admin access, while a global
        // deny remains higher priority than that bypass.
        db.execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "UPDATE principals SET is_system_admin=true WHERE tenant_id=$1 AND id=$2",
            vec![source_a.tenant_id.into(), audit_reader_id.into()],
        ))
        .await
        .expect("promote fixture Principal to system admin");
        let admin_allowed = auth::authorize_resource_actions(
            &db,
            &auth::AuthContext {
                principal_id: audit_reader_id,
                tenant_id: source_a.tenant_id,
                kind: "user".into(),
                is_system_admin: true,
                session_id: Uuid::new_v4(),
            },
            &["operations:read"],
            &[source_a.resource_id],
        )
        .await
        .expect("evaluate system-admin Resource Policy");
        assert_eq!(
            admin_allowed.get(&("operations:read".into(), source_a.resource_id)),
            Some(&true)
        );
        auth::create_policy_rule(
            &db,
            source_a.tenant_id,
            CreatePolicyRule {
                principal_id: audit_reader_id,
                resource_id: None,
                action: "operations:read".into(),
                effect: "deny".into(),
            },
        )
        .await
        .expect("add global deny for system admin");
        let admin_denied = auth::authorize_resource_actions(
            &db,
            &auth::AuthContext {
                principal_id: audit_reader_id,
                tenant_id: source_a.tenant_id,
                kind: "user".into(),
                is_system_admin: true,
                session_id: Uuid::new_v4(),
            },
            &["operations:read"],
            &[source_a.resource_id],
        )
        .await
        .expect("evaluate global deny for system admin");
        assert_eq!(
            admin_denied.get(&("operations:read".into(), source_a.resource_id)),
            Some(&false)
        );

        db.close()
            .await
            .expect("close Resource-scoped Reconciliation API test database");
    }

    #[test]
    fn reconciliation_detail_redaction_hides_discovery_workplan_and_job_fields() {
        let mut detail = json!({
            "reconciliation": {
                "id": Uuid::new_v4(),
                "source_path": "/network/mtu",
                "desired_value": 1500,
                "work_plan_id": Uuid::new_v4(),
                "work_plan_task_id": Uuid::new_v4(),
                "job_id": Uuid::new_v4(),
                "transition_metadata": {
                    "request_id": Uuid::new_v4(),
                    "work_plan_id": Uuid::new_v4(),
                    "job_id": Uuid::new_v4()
                }
            },
            "request": { "request_payload": { "secret": "discovery" } },
            "source_observation": { "normalized_data": { "secret": "discovery" } },
            "work_plan": { "title": "hidden work" },
            "task": { "status": "hidden task" },
            "job": { "status": "hidden job" },
            "job_attempts": [{ "result": "hidden attempt" }],
            "history": [{ "metadata": { "job_id": Uuid::new_v4() } }]
        });
        crate::reconciliation_read::redact_detail(&mut detail, false, false, false);
        assert!(detail.get("request").is_none());
        assert!(detail.get("source_observation").is_none());
        assert!(detail.get("work_plan").is_none());
        assert!(detail.get("task").is_none());
        assert!(detail.get("job").is_none());
        assert!(detail.get("job_attempts").is_none());
        assert!(detail["reconciliation"].get("source_path").is_none());
        assert!(detail["reconciliation"].get("work_plan_id").is_none());
        assert!(detail["reconciliation"].get("work_plan_task_id").is_none());
        assert!(detail["reconciliation"].get("job_id").is_none());
        assert!(
            detail["reconciliation"]["transition_metadata"]
                .get("request_id")
                .is_none()
        );
        assert!(detail["history"][0]["metadata"].get("job_id").is_none());

        let mut work_plan_detail = json!({
            "reconciliation": { "work_plan_id": Uuid::new_v4() },
            "work_plan": {
                "id": Uuid::new_v4(),
                "title": "visible WorkPlan metadata",
                "tasks": [{ "id": Uuid::new_v4(), "title": "hidden Task" }],
                "history": [
                    { "object_kind": "task", "event_type": "task_updated", "metadata": {} },
                    { "object_kind": "work_plan", "event_type": "status_changed", "metadata": { "job_id": Uuid::new_v4() } },
                    { "object_kind": "work_plan", "event_type": "description_changed", "metadata": {} }
                ]
            }
        });
        crate::reconciliation_read::redact_detail(&mut work_plan_detail, true, true, false);
        assert_eq!(
            work_plan_detail["work_plan"]["title"],
            "visible WorkPlan metadata"
        );
        assert!(work_plan_detail["work_plan"].get("tasks").is_none());
        assert_eq!(
            work_plan_detail["work_plan"]["history"]
                .as_array()
                .map(Vec::len),
            Some(1)
        );
        assert_eq!(
            work_plan_detail["work_plan"]["history"][0]["event_type"],
            "description_changed"
        );
    }

    #[allow(dead_code)]
    async fn _assert_entity_modules_are_linked(db: &DatabaseConnection, fixture: &Fixture) {
        let _ = device_plan_request::Entity::find_by_id(fixture.request_id.unwrap_or_default())
            .one(db)
            .await;
        let _ = resource_reconciliation::Entity::find()
            .filter(resource_reconciliation::Column::TenantId.eq(fixture.tenant_id))
            .all(db)
            .await;
        let _ = reconciliation_state_transition::Entity::find()
            .filter(reconciliation_state_transition::Column::TenantId.eq(fixture.tenant_id))
            .all(db)
            .await;
        let _ = fixture.authorization_id;
        let _ = fixture.desired_state_id;
        let _ = fixture.snapshot_id;
    }

    #[allow(dead_code)]
    fn _json_type_anchor(value: &Value) -> bool {
        value.is_object()
    }
}
