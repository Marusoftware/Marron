pub mod adapters;
mod auth;
mod config;
pub mod device_discovery;
mod discovery;
mod entities;
mod httpapi;
#[cfg(test)]
mod httpapi_integration_tests;
mod ipam;
mod ipam_httpapi;
#[cfg(test)]
mod ipam_integration_tests;
mod jam;
mod job_handlers;
pub mod jobs;
#[cfg(test)]
mod jobs_integration_tests;
mod maintenance;
mod maintenance_httpapi;
#[cfg(test)]
mod maintenance_integration_tests;
mod map_groups;
pub mod maps;
mod migration;
#[cfg(test)]
mod migration_tests;
mod network;
mod operations;
#[cfg(test)]
mod operations_integration_tests;
mod protection;
mod racks;
mod relations;
mod resources;
mod serde_helpers;
pub mod vault;
mod workplan_jobs;
mod workplans;
mod workplans_httpapi;
#[cfg(test)]
mod workplans_integration_tests;

use std::{net::SocketAddr, time::Duration};

use sea_orm::{ConnectOptions, Database};
use sea_orm_migration::MigratorTrait;
use tokio::{net::TcpListener, sync::watch};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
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

    let adapters = adapters::default_registry();
    let credential_vault = match vault::CredentialVault::from_env() {
        Ok(vault) => vault.map(std::sync::Arc::new),
        Err(message) => {
            tracing::error!(%message, "device credential vault is unavailable; credential-backed discovery is disabled");
            None
        }
    };
    device_discovery::start_polling(db.clone(), adapters.clone(), credential_vault.clone()).await;
    let adapter_bridge = std::sync::Arc::new(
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
