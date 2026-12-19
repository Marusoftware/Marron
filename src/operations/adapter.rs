//! Internal Operations bridge to Agent 3's shared DeviceAdapter / AdapterRegistry.
//!
//! This is an Operations orchestration seam, not another public Adapter API.
//! The integrated implementation delegates to Agent 3's concrete AdapterRegistry
//! and DeviceAdapter methods. The fallback fails closed until that bridge exists.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use uuid::Uuid;

use crate::adapters::DeviceCommandFence;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CapabilityReport {
    pub adapter_id: String,
    pub capabilities: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdapterPlanRequest {
    pub tenant_id: Uuid,
    pub adapter_id: String,
    pub operation: String,
    pub resource_ids: Vec<Uuid>,
    /// Per-Resource Discovery Authorization IDs selected for this Plan.
    /// The production bridge resolves protocols and credentials through
    /// Agent 3's tenant- and Resource-scoped authorization helpers.
    pub authorization_ids: BTreeMap<Uuid, Uuid>,
    /// Exact Resource-scoped target captured at Preview. Later phases must
    /// reject an authorization whose persisted target differs from this map.
    pub authorization_targets: BTreeMap<Uuid, Value>,
    pub desired_state: Value,
    pub current_states: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdapterPlanStep {
    pub resource_id: Option<Uuid>,
    pub capability: String,
    pub action: String,
    pub description: String,
    pub before_state: Option<Value>,
    pub desired_state: Value,
    pub rollback_supported: bool,
    pub management_connection_risk: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ValidationResult {
    pub severity: String,
    pub code: String,
    pub message: String,
    pub passed: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdapterPlan {
    pub required_capabilities: Vec<String>,
    pub steps: Vec<AdapterPlanStep>,
    pub impact: Vec<Value>,
    pub validation: Vec<ValidationResult>,
    pub preconditions: Value,
    pub backup_supported: bool,
    pub rollback_supported: bool,
    pub management_connection_risk: bool,
    pub risk_level: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BackupReport {
    pub supported: bool,
    pub created: bool,
    pub backups: Vec<BackupReference>,
    pub summary: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BackupReference {
    pub resource_id: Uuid,
    pub backup_id: Uuid,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdapterStepResult {
    pub ordinal: u32,
    pub status: String,
    pub result: Value,
    pub error: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdapterExecutionRequest {
    pub plan_id: Uuid,
    pub plan_digest: String,
    pub actor_principal_id: Uuid,
    pub plan: AdapterPlanRequest,
    pub preview: AdapterPlan,
    /// References only. The bridge resolves these against Agent 3's backup store.
    pub backup_references: Vec<BackupReference>,
    /// Loaded in memory for rollback and never persisted in operation run JSON.
    pub backup_payloads: Option<Value>,
    /// One immutable Resource fence per target, populated atomically with the
    /// external-start marker for Apply / Rollback.
    #[serde(default)]
    pub device_commands: BTreeMap<Uuid, DeviceCommandFence>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdapterExecutionReport {
    pub adapter_run_id: Option<String>,
    pub summary: String,
    pub steps: Vec<AdapterStepResult>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdapterVerifyReport {
    pub verified: bool,
    pub summary: String,
    pub result: Value,
    pub steps: Vec<AdapterStepResult>,
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub enum AdapterError {
    Unavailable(String),
    Unsupported(String),
    Failed(String),
}

impl std::fmt::Display for AdapterError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unavailable(message) | Self::Unsupported(message) | Self::Failed(message) => {
                formatter.write_str(message)
            }
        }
    }
}

impl std::error::Error for AdapterError {}

/// Internal orchestration interface. Its production implementation uses the
/// shared Agent 3 DeviceAdapter methods, one Resource at a time.
#[async_trait]
pub trait OperationsAdapterBridge: Send + Sync {
    async fn get_capabilities(
        &self,
        tenant_id: Uuid,
        adapter_id: &str,
        resource_ids: &[Uuid],
        authorization_ids: &BTreeMap<Uuid, Uuid>,
        authorization_targets: &BTreeMap<Uuid, Value>,
        target: &Value,
    ) -> Result<CapabilityReport, AdapterError>;

    async fn get_state(
        &self,
        tenant_id: Uuid,
        adapter_id: &str,
        resource_id: Uuid,
        authorization_ids: &BTreeMap<Uuid, Uuid>,
        authorization_targets: &BTreeMap<Uuid, Value>,
        target: &Value,
    ) -> Result<Value, AdapterError>;

    async fn plan(&self, request: AdapterPlanRequest) -> Result<AdapterPlan, AdapterError>;

    async fn backup_config(
        &self,
        request: &AdapterExecutionRequest,
    ) -> Result<BackupReport, AdapterError>;

    async fn apply(
        &self,
        request: &AdapterExecutionRequest,
    ) -> Result<AdapterExecutionReport, AdapterError>;

    async fn verify(
        &self,
        request: &AdapterExecutionRequest,
    ) -> Result<AdapterVerifyReport, AdapterError>;

    async fn rollback(
        &self,
        request: &AdapterExecutionRequest,
    ) -> Result<AdapterExecutionReport, AdapterError>;
}

/// Test-only fail-closed bridge for API unit tests that do not construct the
/// production Adapter Registry. Every operation fails explicitly.
#[derive(Default)]
#[cfg(test)]
pub struct UnavailableOperationsAdapterBridge;

#[cfg(test)]
#[async_trait]
impl OperationsAdapterBridge for UnavailableOperationsAdapterBridge {
    async fn get_capabilities(
        &self,
        _tenant_id: Uuid,
        _adapter_id: &str,
        _resource_ids: &[Uuid],
        _authorization_ids: &BTreeMap<Uuid, Uuid>,
        _authorization_targets: &BTreeMap<Uuid, Value>,
        _target: &Value,
    ) -> Result<CapabilityReport, AdapterError> {
        Err(unavailable())
    }

    async fn get_state(
        &self,
        _tenant_id: Uuid,
        _adapter_id: &str,
        _resource_id: Uuid,
        _authorization_ids: &BTreeMap<Uuid, Uuid>,
        _authorization_targets: &BTreeMap<Uuid, Value>,
        _target: &Value,
    ) -> Result<Value, AdapterError> {
        Err(unavailable())
    }

    async fn plan(&self, _request: AdapterPlanRequest) -> Result<AdapterPlan, AdapterError> {
        Err(unavailable())
    }

    async fn backup_config(
        &self,
        _request: &AdapterExecutionRequest,
    ) -> Result<BackupReport, AdapterError> {
        Err(unavailable())
    }

    async fn apply(
        &self,
        _request: &AdapterExecutionRequest,
    ) -> Result<AdapterExecutionReport, AdapterError> {
        Err(unavailable())
    }

    async fn verify(
        &self,
        _request: &AdapterExecutionRequest,
    ) -> Result<AdapterVerifyReport, AdapterError> {
        Err(unavailable())
    }

    async fn rollback(
        &self,
        _request: &AdapterExecutionRequest,
    ) -> Result<AdapterExecutionReport, AdapterError> {
        Err(unavailable())
    }
}

#[cfg(test)]
fn unavailable() -> AdapterError {
    AdapterError::Unavailable(
        "the shared Adapter Registry is not connected in this Core build".into(),
    )
}
