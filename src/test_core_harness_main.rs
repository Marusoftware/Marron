//! Dedicated Core process for isolated process and Device Agent verification.
//!
//! This binary is optional and requires the `test-core-harness` Cargo feature.
//! It registers either the filesystem-gated test Adapter or, under an exact
//! opt-in, the Resource-bound Linux Native Adapter. Production Core has no
//! path that registers the test Adapter or test Job handler.

pub mod adapters;
mod auth;
mod config;
mod core_runtime;
pub mod device_agent;
pub mod device_discovery;
mod discovery;
mod entities;
mod httpapi;
mod interface_address;
mod ipam;
mod ipam_httpapi;
mod jam;
mod job_handlers;
pub mod jobs;
mod maintenance;
mod maintenance_httpapi;
mod map_groups;
pub mod maps;
mod migration;
mod network;
mod operations;
mod protection;
mod racks;
#[allow(dead_code)]
mod reconciliation;
mod reconciliation_execution;
mod reconciliation_plan;
mod reconciliation_worker;
mod relations;
mod resources;
mod serde_helpers;
mod static_route;
pub mod vault;
mod workplan_jobs;
mod workplans;
mod workplans_httpapi;
mod test_support {
    pub mod core_crash_adapter;
    pub mod core_crash_job_handler;
}

use std::env;
use std::sync::Arc;

use crate::test_support::{core_crash_adapter::CoreCrashGateAdapter, core_crash_job_handler};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let registry = adapters::AdapterRegistry::default();
    match env::var("MARRON_TEST_DEVICE_AGENT_ADAPTER") {
        Ok(value) if value == "enabled" => {
            registry.register(Arc::new(adapters::LinuxNativeAdapter::from_env()));
        }
        Ok(_) => {
            return Err(
                "MARRON_TEST_DEVICE_AGENT_ADAPTER must be exactly 'enabled' when present".into(),
            );
        }
        Err(env::VarError::NotPresent) => {
            registry.register(Arc::new(CoreCrashGateAdapter::from_env()?));
        }
        Err(error) => return Err(error.into()),
    }
    let enable_apply_job_handler = match env::var("MARRON_TEST_APPLY_JOB_HANDLER") {
        Ok(value) if value == "enabled" => true,
        Ok(_) => {
            return Err(
                "MARRON_TEST_APPLY_JOB_HANDLER must be exactly 'enabled' when present".into(),
            );
        }
        Err(env::VarError::NotPresent) => false,
        Err(error) => return Err(error.into()),
    };
    core_runtime::run_with_extra_job_handlers(registry, move |job_registry, db, bridge| {
        if enable_apply_job_handler {
            core_crash_job_handler::register(job_registry, db.clone(), bridge)
                .expect("test-only Apply Job handler registry is valid");
        }
    })
    .await
}
