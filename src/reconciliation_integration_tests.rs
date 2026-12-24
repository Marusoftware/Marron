//! PostgreSQL integration coverage for Phase 3.3-A reconciliation invariants.
//! Run against a disposable database with MARRON_TEST_DATABASE_URL set.

#[cfg(test)]
mod tests {
    use std::{
        fs,
        process::{Command, Stdio},
        time::Duration,
    };

    use chrono::Utc;
    use sea_orm::{
        ColumnTrait, ConnectOptions, ConnectionTrait, Database, DatabaseBackend,
        DatabaseConnection, EntityTrait, QueryFilter, Statement, TransactionTrait,
    };
    use sea_orm_migration::MigratorTrait;
    use serde_json::{Value, json};
    use uuid::Uuid;

    use crate::{
        auth::{self, AuthContext, CreatePolicyRule},
        device_discovery::{DriftDecision, decide_drift, set_desired_state},
        entities::{
            device_plan_request, discovery_authorization, reconciliation_state_transition,
            resource_desired_state, resource_reconciliation,
        },
        migration::Migrator,
        reconciliation::{
            ReconciliationError, ReconciliationLinks, ReconciliationState as State,
            ReconciliationTransitionCommand, authorization_fingerprint,
            create_from_device_plan_request, digest_json, get, history, request_fingerprint,
            transition,
        },
        reconciliation_views::{self, ReconciliationListFilter, ReconciliationViewError},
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
        let now = Utc::now();
        let observed_at = now - chrono::Duration::seconds(observation_age_seconds);
        let tenant_id = Uuid::new_v4();
        let principal_id = Uuid::new_v4();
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

        let values = [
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
                "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','reconcile-fixture')",
                vec![resource_id.into(), tenant_id.into()],
            ),
            (
                "INSERT INTO discovery_sources (id,tenant_id,name,driver,created_by_principal_id) VALUES ($1,$2,'reconcile-fixture','test',$3)",
                vec![source_id.into(), tenant_id.into(), principal_id.into()],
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
    async fn reconciliation_views_enforce_tenant_and_resource_policy_and_offset_pagination() {
        let (_url, _schema, db) = test_database().await;
        let source = fixture(&db, true, "plan_requested").await;
        let request_id = source.request_id.expect("fixture includes a request");
        let created = create…15439 tokens truncated…        );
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
