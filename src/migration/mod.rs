pub mod m20261201_000001_create_core;
pub mod m20261201_000002_create_relations;
pub mod m20261201_000003_create_maps;
pub mod m20261201_000004_create_security;
pub mod m20261201_000005_create_discovery_jam;
pub mod m20261201_000006_phase1_user_audit_hardening;
pub mod m20261202_000007_create_network_model;
pub mod m20261202_000008_create_ipam;
pub mod m20261202_000009_device_adapters_discovery;
pub mod m20261202_000010_create_operations;
pub mod m20261202_000011_create_map_groups;
pub mod m20261202_000012_phase2_review_fixes;
pub mod m20261202_000013_phase2_hardening;
pub mod m20261203_000014_phase2_p1;
pub mod m20261203_000015_physical_port_faces;
pub mod m20261204_000016_jobs_worker_outbox;
pub mod m20261204_000017_jobs_retry_safety_indeterminate;
pub mod m20261204_000018_phase3_workplans;
pub mod m20261206_000019_protection_multi_owner;
pub mod m20261206_000020_phase3_maintenance;
pub mod m20261206_000021_workplan_job_integration;
pub mod m20261207_000022_resource_execution_ownership;
pub mod m20261207_000023_job_operations_handoff;
pub mod m20261213_000024_operation_device_commands;
pub mod m20261221_000025_phase3_3_a_reconciliation;
pub mod m20261222_000026_phase3_3_b_request_intake_worker;
pub mod m20261222_000027_phase3_3_c_typed_mtu_plan;
pub mod m20261223_000028_phase3_3_d_preview_approval;
pub mod m20261224_000029_phase3_3_e_workplan_job_mtu_integration;
pub mod m20261224_000030_phase3_3_e_post_apply_recovery;

use sea_orm_migration::prelude::*;

pub struct Migrator;

#[async_trait::async_trait]
impl MigratorTrait for Migrator {
    fn migrations() -> Vec<Box<dyn MigrationTrait>> {
        vec![
            Box::new(m20261201_000001_create_core::Migration),
            Box::new(m20261201_000002_create_relations::Migration),
            Box::new(m20261201_000003_create_maps::Migration),
            Box::new(m20261201_000004_create_security::Migration),
            Box::new(m20261201_000005_create_discovery_jam::Migration),
            Box::new(m20261201_000006_phase1_user_audit_hardening::Migration),
            Box::new(m20261202_000007_create_network_model::Migration),
            Box::new(m20261202_000008_create_ipam::Migration),
            Box::new(m20261202_000009_device_adapters_discovery::Migration),
            Box::new(m20261202_000010_create_operations::Migration),
            Box::new(m20261202_000011_create_map_groups::Migration),
            Box::new(m20261202_000012_phase2_review_fixes::Migration),
            Box::new(m20261202_000013_phase2_hardening::Migration),
            Box::new(m20261203_000014_phase2_p1::Migration),
            Box::new(m20261203_000015_physical_port_faces::Migration),
            Box::new(m20261204_000016_jobs_worker_outbox::Migration),
            Box::new(m20261204_000017_jobs_retry_safety_indeterminate::Migration),
            Box::new(m20261204_000018_phase3_workplans::Migration),
            Box::new(m20261206_000019_protection_multi_owner::Migration),
            Box::new(m20261206_000020_phase3_maintenance::Migration),
            Box::new(m20261206_000021_workplan_job_integration::Migration),
            Box::new(m20261207_000022_resource_execution_ownership::Migration),
            Box::new(m20261207_000023_job_operations_handoff::Migration),
            Box::new(m20261213_000024_operation_device_commands::Migration),
            Box::new(m20261221_000025_phase3_3_a_reconciliation::Migration),
            Box::new(m20261222_000026_phase3_3_b_request_intake_worker::Migration),
            Box::new(m20261222_000027_phase3_3_c_typed_mtu_plan::Migration),
            Box::new(m20261223_000028_phase3_3_d_preview_approval::Migration),
            Box::new(m20261224_000029_phase3_3_e_workplan_job_mtu_integration::Migration),
            Box::new(m20261224_000030_phase3_3_e_post_apply_recovery::Migration),
        ]
    }
}
