pub mod adapters;
mod auth;
mod config;
mod core_runtime;
pub mod device_agent;
pub mod device_discovery;
mod discovery;
mod entities;
mod httpapi;
#[cfg(test)]
mod httpapi_integration_tests;
mod interface_address;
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
#[allow(dead_code)]
mod reconciliation;
mod reconciliation_execution;
#[cfg(test)]
mod reconciliation_integration_tests;
mod reconciliation_plan;
#[cfg(test)]
mod reconciliation_plan_integration_tests;
mod reconciliation_read;
mod reconciliation_worker;
mod relations;
mod resources;
mod serde_helpers;
mod static_route;
pub mod vault;
mod workplan_jobs;
mod workplans;
mod workplans_httpapi;
#[cfg(test)]
mod workplans_integration_tests;
#[cfg(feature = "test-core-harness")]
#[allow(dead_code)]
mod test_support {
    pub mod core_crash_adapter;
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    core_runtime::run(adapters::default_registry()).await
}
