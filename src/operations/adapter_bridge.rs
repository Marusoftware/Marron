//! Production bridge from the Operations workflow to the shared DeviceAdapter registry.
//!
//! This module owns no device execution logic. It resolves per-Resource discovery
//! grants and credentials, then delegates every operation to the registered adapter.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use async_trait::async_trait;
use sea_orm::{DatabaseConnection, TransactionTrait};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    adapters::{
        AdapterRegistry, AdapterRequest, AdapterResult, ApplyAuthorization, CapabilitySet,
        DeviceAdapter,
    },
    device_discovery,
    operations::adapter::{
        AdapterError, AdapterExecutionReport, AdapterExecutionRequest, AdapterPlan,
        AdapterPlanRequest, AdapterPlanStep, AdapterStepResult, AdapterVerifyReport,
        BackupReference, BackupReport, CapabilityReport, OperationsAdapterBridge, ValidationResult,
    },
    vault::{CredentialVault, SecretValue},
};

const READ_CAPABILITIES: [&str; 5] = [
    "state.read",
    "discovery.interfaces",
    "discovery.addresses",
    "discovery.vlans",
    "discovery.routes",
];

pub struct AdapterRegistryOperationsBridge {
    db: DatabaseConnection,
    registry: AdapterRegistry,
    credential_vault: Option<Arc<CredentialVault>>,
}

struct AuthorizationContext {
    protocols: Vec<String>,
    capabilities: BTreeSet<String>,
    credential: Option<SecretValue>,
}

impl AdapterRegistryOperationsBridge {
    pub fn new(
        db: DatabaseConnection,
        registry: AdapterRegistry,
        credential_vault: Option<Arc<CredentialVault>>,
    ) -> Self {
        Self {
            db,
            registry,
            credential_vault,
        }
    }

    fn adapter(&self, adapter_id: &str) -> Result<Arc<dyn DeviceAdapter>, AdapterError> {
        self.registry.get(adapter_id).ok_or_else(|| {
            AdapterError::Unavailable(format!("Adapter '{adapter_id}' is not registered"))
        })
    }

    async fn authorization_context(
        &self,
        tenant_id: Uuid,
        resource_id: Uuid,
        adapter_id: &str,
        authorization_id: Option<Uuid>,
        for_configuration: bool,
        load_credential: bool,
    ) -> Result<Option<AuthorizationContext>, AdapterError> {
        let Some(authorization_id) = authorization_id else {
            return Ok(None);
        };

        let authorization =
            device_discovery::get_authorization(&self.db, tenant_id, authorization_id)
                .await
                .map_err(|_| {
                    AdapterError::Failed("Discovery authorization was not found".into())
                })?;

        if authorization.resource_id != resource_id
            || authorization.adapter_id != adapter_id
            || !authorization.enabled
            || !authorization.read_allowed
            || (for_configuration && !authorization.config_change_allowed)
        {
            return Err(AdapterError::Failed(
                "Discovery authorization does not grant this Resource and Adapter operation".into(),
            ));
        }

        let protocols = authorization
            .protocols
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect();
        let capabilities = authorization
            .capabilities
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect();
        let credential = if load_credential {
            device_discovery::load_authorized_credential(
                &self.db,
                tenant_id,
                resource_id,
                authorization_id,
                for_configuration,
                self.credential_vault.as_deref(),
            )
            .await
            .map_err(|_| {
                AdapterError::Failed("Discovery credential is unavailable or not authorized".into())
            })?
        } else {
            None
        };

        Ok(Some(AuthorizationContext {
            protocols,
            capabilities,
            credential,
        }))
    }

    #[allow(clippy::too_many_arguments)]
    async fn adapter_request(
        &self,
        tenant_id: Uuid,
        adapter_id: &str,
        resource_id: Uuid,
        target: Value,
        requested_capabilities: CapabilitySet,
        authorization_id: Option<Uuid>,
        for_configuration: bool,
    ) -> Result<AdapterRequest, AdapterError> {
        let scope = self
            .authorization_context(
                tenant_id,
                resource_id,
                adapter_id,
                authorization_id,
                for_configuration,
                true,
            )
            .await?;
        let (protocols, credential) = scope
            .map(|scope| (scope.protocols, scope.credential))
            .unwrap_or_default();
        Ok(AdapterRequest {
            tenant_id,
            resource_id,
            requested_capabilities,
            protocols,
            target,
            credential,
        })
    }

    fn redact_result(request: &AdapterRequest, result: &mut AdapterResult) {
        if let Some(credential) = request.credential.as_ref() {
            credential.redact(&mut result.data);
            credential.redact(&mut result.metadata);
        }
    }

    fn step_result(ordinal: usize, result: Value) -> AdapterStepResult {
        AdapterStepResult {
            ordinal: ordinal as u32,
            status: "succeeded".into(),
            result,
            error: None,
        }
    }

    fn failed_step(ordinal: usize, message: &str) -> AdapterStepResult {
        AdapterStepResult {
            ordinal: ordinal as u32,
            status: "failed".into(),
            result: json!({}),
            error: Some(message.to_owned()),
        }
    }

    fn skipped_step(ordinal: usize, message: &str) -> AdapterStepResult {
        AdapterStepResult {
            ordinal: ordinal as u32,
            status: "skipped".into(),
            result: json!({}),
            error: Some(message.to_owned()),
        }
    }

    fn approval_authorization() -> ApplyAuthorization {
        ApplyAuthorization {
            approved: true,
            change_allowed: true,
        }
    }

    fn adapter_capability_error(adapter_id: &str, capability: &str) -> AdapterError {
        AdapterError::Unsupported(format!(
            "Adapter '{adapter_id}' does not provide required capability '{capability}'"
        ))
    }

    fn supported_read_capabilities(
        scope: Option<&AuthorizationContext>,
        adapter_capabilities: &CapabilitySet,
    ) -> CapabilitySet {
        let requested = READ_CAPABILITIES.into_iter().filter(|capability| {
            adapter_capabilities.contains(capability)
                && scope.is_none_or(|scope| scope.capabilities.contains(*capability))
        });
        CapabilitySet::new(requested)
    }
}

#[async_trait]
impl OperationsAdapterBridge for AdapterRegistryOperationsBridge {
    async fn get_capabilities(
        &self,
        tenant_id: Uuid,
        adapter_id: &str,
        resource_ids: &[Uuid],
        authorization_ids: &BTreeMap<Uuid, Uuid>,
    ) -> Result<CapabilityReport, AdapterError> {
        let adapter = self.adapter(adapter_id)?;
        for resource_id in resource_ids {
            let authorization_id = authorization_ids.get(resource_id).copied();
            self.authorization_context(
                tenant_id,
                *resource_id,
                adapter_id,
                authorization_id,
                false,
                false,
            )
            .await?;
        }
        let capabilities = adapter.get_capabilities().await;
        Ok(CapabilityReport {
            adapter_id: adapter_id.to_owned(),
            capabilities: capabilities.0.into_iter().collect(),
        })
    }

    async fn get_state(
        &self,
        tenant_id: Uuid,
        adapter_id: &str,
        resource_id: Uuid,
        authorization_ids: &BTreeMap<Uuid, Uuid>,
    ) -> Result<Value, AdapterError> {
        let adapter = self.adapter(adapter_id)?;
        let authorization_id = authorization_ids.get(&resource_id).copied();
        let scope = self
            .authorization_context(
                tenant_id,
                resource_id,
                adapter_id,
                authorization_id,
                false,
                true,
            )
            .await?;
        let capabilities = adapter.get_capabilities().await;
        let requested = Self::supported_read_capabilities(scope.as_ref(), &capabilities);
        if requested.0.is_empty() {
            return Err(Self::adapter_capability_error(adapter_id, "state.read"));
        }
        let (protocols, credential) = scope
            .map(|scope| (scope.protocols, scope.credential))
            .unwrap_or_default();
        let request = AdapterRequest {
            tenant_id,
            resource_id,
            requested_capabilities: requested,
            protocols,
            target: json!({"resource_id": resource_id}),
            credential,
        };
        let mut result = adapter
            .get_state(&request)
            .await
            .map_err(|error| AdapterError::Failed(error.message))?;
        Self::redact_result(&request, &mut result);
        Ok(result.data)
    }

    async fn plan(&self, request: AdapterPlanRequest) -> Result<AdapterPlan, AdapterError> {
        let adapter = self.adapter(&request.adapter_id)?;
        let capabilities = adapter.get_capabilities().await;
        if !capabilities.contains("config.validate") {
            return Err(Self::adapter_capability_error(
                &request.adapter_id,
                "config.validate",
            ));
        }

        let backup_supported = capabilities.contains("config.backup");
        let rollback_supported = backup_supported && capabilities.contains("config.rollback");
        let management_connection_risk =
            request.desired_state.get("action").and_then(Value::as_str) == Some("set_link_state")
                && request.desired_state.get("state").and_then(Value::as_str) == Some("down");
        let mut steps = Vec::with_capacity(request.resource_ids.len());
        let mut impact = Vec::with_capacity(request.resource_ids.len());
        let mut validation = Vec::with_capacity(request.resource_ids.len());

        for resource_id in &request.resource_ids {
            let authorization_id = request.authorization_ids.get(resource_id).copied();
            let adapter_request = self
                .adapter_request(
                    request.tenant_id,
                    &request.adapter_id,
                    *resource_id,
                    request.desired_state.clone(),
                    CapabilitySet::new(["config.validate"]),
                    authorization_id,
                    false,
                )
                .await?;
            let mut adapter_result = adapter
                .plan(&adapter_request)
                .await
                .map_err(|error| AdapterError::Failed(error.message))?;
            Self::redact_result(&adapter_request, &mut adapter_result);
            let passed = adapter_result
                .data
                .get("success")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            let message = if passed {
                format!("Adapter validation completed for Resource {resource_id}")
            } else {
                format!("Adapter validation failed for Resource {resource_id}")
            };
            validation.push(ValidationResult {
                severity: if passed { "info" } else { "error" }.into(),
                code: "adapter_validation".into(),
                message,
                passed,
            });
            impact.push(json!({"resource_id": resource_id, "adapter_result": adapter_result.data}));
            steps.push(AdapterPlanStep {
                resource_id: Some(*resource_id),
                capability: "config.validate".into(),
                action: request.operation.clone(),
                description: format!("Validate requested operation on Resource {resource_id}"),
                before_state: request.current_states.get(resource_id.to_string()).cloned(),
                desired_state: request.desired_state.clone(),
                rollback_supported,
                management_connection_risk,
            });
        }

        Ok(AdapterPlan {
            required_capabilities: vec!["config.validate".into()],
            steps,
            impact,
            validation,
            preconditions: json!({"resource_states": request.current_states}),
            backup_supported,
            rollback_supported,
            management_connection_risk,
            // Device plans may affect a live network. Require a second
            // principal to approve each plan before any Apply is attempted.
            risk_level: if management_connection_risk {
                "critical".into()
            } else {
                "high".into()
            },
        })
    }

    async fn backup_config(
        &self,
        request: &AdapterExecutionRequest,
    ) -> Result<BackupReport, AdapterError> {
        let adapter = self.adapter(&request.plan.adapter_id)?;
        let capabilities = adapter.get_capabilities().await;
        if !capabilities.contains("config.backup") {
            return Err(Self::adapter_capability_error(
                &request.plan.adapter_id,
                "config.backup",
            ));
        }

        let mut backup_payloads = Vec::with_capacity(request.plan.resource_ids.len());
        for resource_id in &request.plan.resource_ids {
            let authorization_id = request.plan.authorization_ids.get(resource_id).copied();
            let adapter_request = match self
                .adapter_request(
                    request.plan.tenant_id,
                    &request.plan.adapter_id,
                    *resource_id,
                    request.plan.desired_state.clone(),
                    CapabilitySet::new(["config.backup"]),
                    authorization_id,
                    true,
                )
                .await
            {
                Ok(request) => request,
                Err(error) => {
                    return Ok(BackupReport {
                        supported: true,
                        created: false,
                        backups: Vec::new(),
                        summary: error.to_string(),
                    });
                }
            };
            let mut result = match adapter.backup_config(&adapter_request).await {
                Ok(result) => result,
                Err(error) => {
                    return Ok(BackupReport {
                        supported: true,
                        created: false,
                        backups: Vec::new(),
                        summary: format!(
                            "Backup failed for Resource {resource_id}: {}",
                            error.message
                        ),
                    });
                }
            };
            Self::redact_result(&adapter_request, &mut result);
            backup_payloads.push((*resource_id, result.data));
        }

        // Persist the complete set atomically so a failed multi-Resource Backup
        // cannot leave partially visible records that look like a usable set.
        let transaction = self.db.begin().await.map_err(|_| {
            AdapterError::Failed("Could not start the Backup persistence transaction".into())
        })?;
        let mut backups = Vec::with_capacity(backup_payloads.len());
        for (resource_id, payload) in backup_payloads {
            let backup = match device_discovery::create_config_backup(
                &transaction,
                request.plan.tenant_id,
                request.actor_principal_id,
                resource_id,
                &request.plan.adapter_id,
                payload,
            )
            .await
            {
                Ok(backup) => backup,
                Err(_) => {
                    transaction.rollback().await.map_err(|_| {
                        AdapterError::Failed(
                            "Could not roll back partial Backup persistence".into(),
                        )
                    })?;
                    return Ok(BackupReport {
                        supported: true,
                        created: false,
                        backups: Vec::new(),
                        summary: "Could not persist the complete Backup set".into(),
                    });
                }
            };
            let backup_id = backup
                .get("id")
                .and_then(Value::as_str)
                .and_then(|id| Uuid::parse_str(id).ok())
                .ok_or_else(|| {
                    AdapterError::Failed("stored Backup did not return a valid identifier".into())
                })?;
            backups.push(BackupReference {
                resource_id,
                backup_id,
            });
        }
        transaction
            .commit()
            .await
            .map_err(|_| AdapterError::Failed("Could not commit the complete Backup set".into()))?;

        Ok(BackupReport {
            supported: true,
            created: backups.len() == request.plan.resource_ids.len(),
            summary: format!(
                "Created {} of {} required backups",
                backups.len(),
                request.plan.resource_ids.len()
            ),
            backups,
        })
    }

    async fn apply(
        &self,
        request: &AdapterExecutionRequest,
    ) -> Result<AdapterExecutionReport, AdapterError> {
        let adapter = self.adapter(&request.plan.adapter_id)?;
        if !adapter.get_capabilities().await.contains("config.apply") {
            return Err(Self::adapter_capability_error(
                &request.plan.adapter_id,
                "config.apply",
            ));
        }

        // Resolve every grant and credential before the first device change.
        let mut requests = Vec::with_capacity(request.plan.resource_ids.len());
        for resource_id in &request.plan.resource_ids {
            let authorization_id = request.plan.authorization_ids.get(resource_id).copied();
            let adapter_request = self
                .adapter_request(
                    request.plan.tenant_id,
                    &request.plan.adapter_id,
                    *resource_id,
                    request.plan.desired_state.clone(),
                    CapabilitySet::new(["config.apply"]),
                    authorization_id,
                    true,
                )
                .await?;
            requests.push((*resource_id, adapter_request));
        }

        let mut steps = Vec::with_capacity(requests.len());
        let mut failed = false;
        for (index, (resource_id, adapter_request)) in requests.iter().enumerate() {
            if failed {
                steps.push(Self::skipped_step(
                    index + 1,
                    "Skipped because an earlier Resource failed",
                ));
                continue;
            }
            match adapter
                .apply(adapter_request, Self::approval_authorization())
                .await
            {
                Ok(mut result) => {
                    Self::redact_result(adapter_request, &mut result);
                    let succeeded = result
                        .data
                        .get("success")
                        .and_then(Value::as_bool)
                        .unwrap_or(true);
                    if succeeded {
                        steps.push(Self::step_result(
                            index + 1,
                            json!({"resource_id": resource_id, "data": result.data, "metadata": result.metadata}),
                        ));
                    } else {
                        failed = true;
                        steps.push(Self::failed_step(
                            index + 1,
                            &format!(
                                "Adapter reported an unsuccessful Apply for Resource {resource_id}"
                            ),
                        ));
                    }
                }
                Err(error) => {
                    failed = true;
                    steps.push(Self::failed_step(
                        index + 1,
                        &format!("Apply failed for Resource {resource_id}: {}", error.message),
                    ));
                }
            }
        }
        let succeeded = steps
            .iter()
            .filter(|step| step.status == "succeeded")
            .count();
        Ok(AdapterExecutionReport {
            adapter_run_id: None,
            summary: format!(
                "Apply completed for {succeeded} of {} Resources",
                steps.len()
            ),
            steps,
        })
    }

    async fn verify(
        &self,
        request: &AdapterExecutionRequest,
    ) -> Result<AdapterVerifyReport, AdapterError> {
        let adapter = self.adapter(&request.plan.adapter_id)?;
        let capabilities = adapter.get_capabilities().await;
        if !capabilities.contains("config.verify") {
            return Err(Self::adapter_capability_error(
                &request.plan.adapter_id,
                "config.verify",
            ));
        }
        let mut steps = Vec::with_capacity(request.plan.resource_ids.len());
        for (index, resource_id) in request.plan.resource_ids.iter().enumerate() {
            let authorization_id = request.plan.authorization_ids.get(resource_id).copied();
            let scope = self
                .authorization_context(
                    request.plan.tenant_id,
                    *resource_id,
                    &request.plan.adapter_id,
                    authorization_id,
                    false,
                    true,
                )
                .await?;
            let mut requested = Self::supported_read_capabilities(scope.as_ref(), &capabilities);
            if requested.0.is_empty() {
                if scope.is_some() || !capabilities.contains("config.verify") {
                    return Err(Self::adapter_capability_error(
                        &request.plan.adapter_id,
                        "authorized read capability",
                    ));
                }
                requested = CapabilitySet::new(["config.verify"]);
            }
            let (protocols, credential) = scope
                .map(|scope| (scope.protocols, scope.credential))
                .unwrap_or_default();
            let adapter_request = self
                .adapter_request(
                    request.plan.tenant_id,
                    &request.plan.adapter_id,
                    *resource_id,
                    request.plan.desired_state.clone(),
                    requested,
                    None,
                    false,
                )
                .await?;
            let adapter_request = AdapterRequest {
                protocols,
                credential,
                ..adapter_request
            };
            match adapter.verify(&adapter_request).await {
                Ok(mut result) => {
                    Self::redact_result(&adapter_request, &mut result);
                    let verified = result
                        .data
                        .get("success")
                        .and_then(Value::as_bool)
                        .unwrap_or(true);
                    if verified {
                        steps.push(Self::step_result(
                            index + 1,
                            json!({"resource_id": resource_id, "data": result.data, "metadata": result.metadata}),
                        ));
                    } else {
                        steps.push(Self::failed_step(
                            index + 1,
                            &format!("Adapter verification failed for Resource {resource_id}"),
                        ));
                    }
                }
                Err(error) => steps.push(Self::failed_step(
                    index + 1,
                    &format!(
                        "Verification failed for Resource {resource_id}: {}",
                        error.message
                    ),
                )),
            }
        }
        let verified = steps.len() == request.plan.resource_ids.len()
            && steps.iter().all(|step| step.status == "succeeded");
        let result = Value::Array(steps.iter().map(|step| step.result.clone()).collect());
        Ok(AdapterVerifyReport {
            verified,
            summary: if verified {
                format!("Verified {} Resources", steps.len())
            } else {
                "One or more Resource verifications failed".into()
            },
            result,
            steps,
        })
    }

    async fn rollback(
        &self,
        request: &AdapterExecutionRequest,
    ) -> Result<AdapterExecutionReport, AdapterError> {
        let adapter = self.adapter(&request.plan.adapter_id)?;
        if !adapter.get_capabilities().await.contains("config.rollback") {
            return Err(Self::adapter_capability_error(
                &request.plan.adapter_id,
                "config.rollback",
            ));
        }
        let backups = request
            .backup_payloads
            .as_ref()
            .and_then(Value::as_object)
            .ok_or_else(|| AdapterError::Failed("Rollback backup payloads are missing".into()))?;

        // Resolve every grant and backup before changing the first Resource.
        let mut requests = Vec::with_capacity(request.plan.resource_ids.len());
        for resource_id in &request.plan.resource_ids {
            let backup = backups.get(&resource_id.to_string()).ok_or_else(|| {
                AdapterError::Failed(format!(
                    "Rollback Backup for Resource {resource_id} is missing"
                ))
            })?;
            let authorization_id = request.plan.authorization_ids.get(resource_id).copied();
            let adapter_request = self
                .adapter_request(
                    request.plan.tenant_id,
                    &request.plan.adapter_id,
                    *resource_id,
                    request.plan.desired_state.clone(),
                    CapabilitySet::new(["config.rollback"]),
                    authorization_id,
                    true,
                )
                .await?;
            requests.push((*resource_id, adapter_request, backup.clone()));
        }

        let mut steps = Vec::with_capacity(requests.len());
        let mut failed = false;
        for (index, (resource_id, adapter_request, backup)) in requests.iter().enumerate() {
            if failed {
                steps.push(Self::skipped_step(
                    index + 1,
                    "Skipped because an earlier Resource rollback failed",
                ));
                continue;
            }
            match adapter
                .rollback(adapter_request, backup, Self::approval_authorization())
                .await
            {
                Ok(mut result) => {
                    Self::redact_result(adapter_request, &mut result);
                    let succeeded = result
                        .data
                        .get("success")
                        .and_then(Value::as_bool)
                        .unwrap_or(true);
                    if succeeded {
                        steps.push(Self::step_result(
                            index + 1,
                            json!({"resource_id": resource_id, "data": result.data, "metadata": result.metadata}),
                        ));
                    } else {
                        failed = true;
                        steps.push(Self::failed_step(
                            index + 1,
                            &format!("Adapter reported an unsuccessful Rollback for Resource {resource_id}"),
                        ));
                    }
                }
                Err(error) => {
                    failed = true;
                    steps.push(Self::failed_step(
                        index + 1,
                        &format!(
                            "Rollback failed for Resource {resource_id}: {}",
                            error.message
                        ),
                    ));
                }
            }
        }
        let succeeded = steps
            .iter()
            .filter(|step| step.status == "succeeded")
            .count();
        Ok(AdapterExecutionReport {
            adapter_run_id: None,
            summary: format!(
                "Rollback completed for {succeeded} of {} Resources",
                steps.len()
            ),
            steps,
        })
    }
}
