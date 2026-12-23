//! Shared Core process startup used by the production and test-only binaries.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use sea_orm::{ConnectOptions, Database};
use sea_orm_migration::MigratorTrait;
use tokio::{net::TcpListener, sync::watch};
use tracing_subscriber::EnvFilter;

use crate::{
    adapters::AdapterRegistry, auth, config, device_discovery, httpapi, job_handlers, jobs,
    maintenance, migration, operations, protection, reconciliation_execution,
    reconciliation_worker, vault, workplan_jobs,
};

#[allow(dead_code)] // The test-only binary uses the explicit registration hook below.
pub async fn run(adapters: AdapterRegistry) -> Result<(), Box<dyn std::error::Error>> {
    run_with_extra_job_handlers(adapters, |_, _, _| {}).await
}

/// Start Core with an explicitly supplied additional Job registration hook.
/// The production entrypoint uses `run`, which registers no additional
/// handlers. The opt-in test harness uses this hook to register a narrowly
/// scoped process-crash test handler without adding it to production Core.
pub async fn run_with_extra_job_handlers<F>(
    adapters: AdapterRegistry,
    register_extra: F,
) -> Result<(), Box<dyn std::error::Error>>
where
    F: FnOnce(
        &mut jobs::JobRegistry,
        &sea_orm::DatabaseConnection,
        Arc<dyn operations::adapter::OperationsAdapterBridge>,
    ),
{
    let config = config::Config::from_env()?;
    let filter = EnvFilter::try_new(&config.log_level).unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(filter)
        .init();

    let mut options = ConnectOptions::new(config.database_url);
    options
        .max_connections(10)
        .min_connections(1)
        .connect_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    let db = Database::connect(options).await?;

    migration::Migrator::up(&db, None).await?;
    protection::start_expiry_sweeper(db.clone());
    maintenance::start_due_worker(db.clone());

    let bootstrap_created =
        auth::bootstrap_admin(&db, config.bootstrap_username, config.bootstrap_password).await?;
    if bootstrap_created {
        tracing::warn!("one-time bootstrap administrator created from environment configuration");
    }

    let credential_vault = match vault::CredentialVault::from_env() {
        Ok(vault) => vault.map(Arc::new),
        Err(message) => {
            tracing::error!(%message, "device credential vault is unavailable; credential-backed discovery is disabled");
            None
        }
    };
    device_discovery::start_polling(db.clone(), adapters.clone(), credential_vault.clone()).await;
    let adapter_bridge = Arc::new(
        operations::adapter_bridge::AdapterRegistryOperationsBridge::new(
            db.clone(),
            adapters.clone(),
            credential_vault.clone(),
        ),
    );

    // The same registry gates Task enqueue and Worker execution. Every
    // supported kind has an explicit typed handler and retry-safety contract;
    // all other Task kinds remain unavailable (fail-closed).
    let mut job_registry = jobs::JobRegistry::new();
    job_handlers::register_production_handlers(
        &mut job_registry,
        db.clone(),
        adapter_bridge.clone(),
    )
    .expect("production Job handler registry is valid");
    register_extra(&mut job_registry, &db, adapter_bridge.clone());
    let job_worker = jobs::JobWorker::new(
        db.clone(),
        job_registry.clone(),
        jobs::WorkerConfig::default(),
    )
    .expect("default Job worker configuration is valid");
    let (worker_shutdown_tx, worker_shutdown_rx) = watch::channel(false);
    let job_worker_handle = tokio::spawn(job_worker.run(worker_shutdown_rx.clone()));
    let operation_recovery_handle = tokio::spawn(operations::run_recovery_worker(
        db.clone(),
        worker_shutdown_rx.clone(),
    ));
    let projection_worker_handle = tokio::spawn(workplan_jobs::run_projection_worker(
        db.clone(),
        worker_shutdown_rx.clone(),
    ));
    let reconciliation_worker = reconciliation_worker::ReconciliationWorker::new(
        db.clone(),
        reconciliation_worker::ReconciliationWorkerConfig::default(),
    )?;
    let reconciliation_worker_handle =
        tokio::spawn(reconciliation_worker.run(worker_shutdown_rx.clone()));
    let reconciliation_verification_worker =
        reconciliation_execution::ReconciliationVerificationWorker::new(
            db.clone(),
            adapters.clone(),
            credential_vault.clone(),
        );
    let reconciliation_verification_worker_handle =
        tokio::spawn(reconciliation_verification_worker.run(worker_shutdown_rx.clone()));

    let listener = TcpListener::bind(config.listen_addr).await?;
    let address: SocketAddr = listener.local_addr()?;
    tracing::info!(%address, "Marron Core listening");

    let shutdown_sender = worker_shutdown_tx.clone();
    let serve_result = axum::serve(
        listener,
        httpapi::router_with_components_and_job_registry(
            db,
            adapters,
            credential_vault,
            adapter_bridge,
            job_registry,
        ),
    )
    .with_graceful_shutdown(async move {
        shutdown_signal().await;
        let _ = shutdown_sender.send(true);
    })
    .await;
    let _ = worker_shutdown_tx.send(true);
    let _ = job_worker_handle.await;
    let _ = operation_recovery_handle.await;
    let _ = projection_worker_handle.await;
    let _ = reconciliation_worker_handle.await;
    let _ = reconciliation_verification_worker_handle.await;
    serve_result?;
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install termination signal handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    tracing::info!("shutdown signal received");
}
