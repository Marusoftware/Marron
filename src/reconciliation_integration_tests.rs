//! PostgreSQL integration coverage for Phase 3.3-A reconciliation invariants.
//! Run against a disposable database with MARRON_TEST_DATABASE_URL set.

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use chrono::Utc;
    use sea_orm::{
        ColumnTrait, ConnectOptions, ConnectionTrait, Database, DatabaseBackend,
        DatabaseConnection, EntityTrait, QueryFilter, Statement, TransactionTrait,
    };
    use sea_orm_migration::MigratorTrait;
    use serde_json::{Value, json};
    use uuid::Uuid;

    use crate::{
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
        reconciliation_worker::{ReconciliationWorkerTick, claim_next_request, process_claim},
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
            outcomes
                .iter()
                .filter(|result| result
                    .as_ref()
                    .is_err_and(|error| error.contains("active Reconciliation")))
                .count(),
            1,
            "the competing request must report the active Resource case"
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
        Migrator::down(&db, Some(2))
            .await
            .expect("Phase 3.3-B and 3.3-A migrations Down");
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
