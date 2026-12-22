//! PostgreSQL integration coverage for Phase 3.3-C typed MTU Plan mapping.

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use chrono::Utc;
    use sea_orm::{
        ConnectOptions, ConnectionTrait, Database, DatabaseBackend, DatabaseConnection,
        EntityTrait, Statement,
    };
    use sea_orm_migration::MigratorTrait;
    use serde_json::json;
    use uuid::Uuid;

    use crate::{
        adapters,
        entities::discovery_authorization,
        migration::Migrator,
        operations,
        reconciliation::{self, ReconciliationState},
        reconciliation_plan::{self, ReconciliationPlanError},
    };

    struct Fixture {
        db: DatabaseConnection,
        tenant_id: Uuid,
        principal_id: Uuid,
        resource_id: Uuid,
        authorization_id: Uuid,
        interface_id: Uuid,
        reconciliation_id: Uuid,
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
        Migrator::up(&db, None)
            .await
            .expect("apply all Marron migrations");

        let now = Utc::now();
        let tenant_id = Uuid::new_v4();
        let principal_id = Uuid::new_v4();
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
                "INSERT INTO resources (id,tenant_id,kind,name) VALUES ($1,$2,'server','typed-mtu-fixture')",
                vec![resource_id.into(), tenant_id.into()],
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
            tenant_id,
            principal_id,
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
            Migrator::down(&fixture.db, Some(1)).await.is_err(),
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
        Migrator::down(&fixture.db, Some(1))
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
}
