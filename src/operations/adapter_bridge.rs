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
    target: Value,
    credential: Option<SecretValue>,
}

fn authorization_target_matches(expected: Option<&Value>, current: &Value) -> bool {
    expected == Some(current)
}

impl AdapterRegistryOperationsBridge {
    fn allows_unfenced_test_adapter(adapter_id: &str) -> bool {
        #[cfg(test)]
        {
            let _ = adapter_id;
            true
        }
        #[cfg(all(not(test), feature = "test-core-harness"))]
        {
            adapter_id == "marron-test-crash-gate"
        }
        #[cfg(all(not(test), not(feature = "test-core-harness")))]
        {
            let _ = adapter_id;
            false
        }
    }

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

    fn authorization_identity_matches(
        authorized_resource_id: Uuid,
        authorized_adapter_id: &str,
        resource_id: Uuid,
        adapter_id: &str,
    ) -> bool {
        authorized_resource_id == resource_id && authorized_adapter_id == adapter_id
    }

    #[allow(clippy::too_many_arguments)]
    async fn authorization_context(
        &self,
        tenant_id: Uuid,
        resource_id: Uuid,
        adapter_id: &str,
        authorization_id: Option<Uuid>,
        expected_target: Option<&Value>,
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

        if !Self::authorization_identity_matches(
            authorization.resource_id,
            &authorization.adapter_id,
            resource_id,
            adapter_id,
        ) || !authorization.enabled
            || !authorization.read_allowed
            || (for_configuration && !authorization.config_change_allowed)
        {
            return Err(AdapterError::Failed(
                "Discovery authorization does not grant this Resource and Adapter operation".into(),
            ));
        }
        if !authorization_target_matches(expected_target, &authorization.target) {
            return Err(AdapterError::Failed(
                "Discovery authorization target changed after the Plan Preview".into(),
            ));
        }
        if adapter_id == "ansible-runner" {
            device_discovery::validate_ansible_resource_target_binding(
                &self.db,
                tenant_id,
                resource_id,
                &authorization.target,
            )
            .await
            .map_err(|_| {
                AdapterError::Failed(
                    "Ansible management_address no longer maps uniquely to this Resource in IPAM"
                        .into(),
                )
            })?;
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
            target: authorization.target,
            credential,
        }))
    }

    fn authorized_target(
        tenant_id: Uuid,
        resource_id: Uuid,
        adapter_id: &str,
        operation_target: &Value,
        scope: Option<&AuthorizationContext>,
    ) -> Result<Value, AdapterError> {
        let requested = operation_target
            .as_object()
            .ok_or_else(|| AdapterError::Failed("Adapter target must be a JSON object".into()))?;
        for (field, expected) in [("tenant_id", tenant_id), ("resource_id", resource_id)] {
            if requested
                .get(field)
                .is_some_and(|actual| actual != &json!(expected))
            {
                return Err(AdapterError::Failed(format!(
                    "Adapter target {field} does not match the authenticated Resource"
                )));
            }
            if let Some(scope) = scope
                && scope.target.get(field) != Some(&json!(expected))
            {
                return Err(AdapterError::Failed(format!(
                    "Discovery authorization target must bind the authenticated {field}"
                )));
            }
        }

        let mut target = match scope {
            Some(scope) => scope.target.clone(),
            None => json!({}),
        };
        let Some(target_object) = target.as_object_mut() else {
            return Err(AdapterError::Failed(
                "Discovery authorization target is invalid".into(),
            ));
        };

        if adapter_id == "ansible-runner" {
            let Some(scope) = scope else {
                return Err(AdapterError::Failed(
                    "Ansible operations require an explicit Resource Discovery authorization"
                        .into(),
                ));
            };
            for locator in ["inventory", "limit", "management_address"] {
                let authorized = scope
                    .target
                    .get(locator)
                    .filter(|value| value.as_str().is_some_and(|value| !value.is_empty()))
                    .ok_or_else(|| {
                        AdapterError::Failed(format!(
                            "Ansible Discovery authorization must bind {locator}"
                        ))
                    })?;
                if requested
                    .get(locator)
                    .is_some_and(|value| value != authorized)
                {
                    return Err(AdapterError::Failed(format!(
                        "Ansible {locator} does not match the Resource Discovery authorization"
                    )));
                }
                target_object.insert(locator.to_owned(), authorized.clone());
            }
        }

        for (key, value) in requested {
            if key == "tenant_id" || key == "resource_id" {
                continue;
            }
            if scope
                .and_then(|scope| scope.target.get(key))
                .is_some_and(|authorized| authorized != value)
            {
                return Err(AdapterError::Failed(format!(
                    "Adapter target {key} does not match the Resource Discovery authorization"
                )));
            }
            target_object
                .entry(key.clone())
                .or_insert_with(|| value.clone());
        }
        target_object.insert("tenant_id".into(), json!(tenant_id));
        target_object.insert("resource_id".into(), json!(resource_id));
        Ok(target)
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
        expected_target: Option<&Value>,
        for_configuration: bool,
    ) -> Result<AdapterRequest, AdapterError> {
        let scope = self
            .authorization_context(
                tenant_id,
                resource_id,
                adapter_id,
                authorization_id,
                expected_target,
                for_configuration,
                true,
            )
            .await?;
        let target =
            Self::authorized_target(tenant_id, resource_id, adapter_id, &target, scope.as_ref())?;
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

    fn map_adapter_error(
        request: &AdapterRequest,
        mut error: crate::adapters::AdapterError,
    ) -> AdapterError {
        if let Some(credential) = request.credential.as_ref() {
            credential.redact_string(&mut error.message);
        }
        AdapterError::Failed(error.message)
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
        authorization_targets: &BTreeMap<Uuid, Value>,
        target: &Value,
    ) -> Result<CapabilityReport, AdapterError> {
        let adapter = self.adapter(adapter_id)?;
        let mut common: Option<BTreeSet<String>> = None;
        for resource_id in resource_ids {
            let authorization_id = authorization_ids.get(resource_id).copied();
            let scope = self
                .authorization_context(
                    tenant_id,
                    *resource_id,
                    adapter_id,
                    authorization_id,
                    authorization_targets.get(resource_id),
                    false,
                    true,
                )
                .await?;
            let adapter_target = Self::authorized_target(
                tenant_id,
                *resource_id,
                adapter_id,
                target,
                scope.as_ref(),
            )?;
            let (protocols, credential) = scope
                .map(|scope| (scope.protocols, scope.credential))
                .unwrap_or_default();
            let probe = AdapterRequest {
                tenant_id,
                resource_id: *resource_id,
                requested_capabilities: CapabilitySet::default(),
                protocols,
                target: adapter_target,
                credential,
            };
            let capabilities = adapter.get_capabilities_for(&probe).await;
            match &mut common {
                Some(common) => common.retain(|capability| capabilities.contains(capability)),
                None => common = Some(capabilities.0),
            }
        }
        Ok(CapabilityReport {
            adapter_id: adapter_id.to_owned(),
            capabilities: common.unwrap_or_default().into_iter().collect(),
        })
    }

    async fn get_state(
        &self,
        tenant_id: Uuid,
        adapter_id: &str,
        resource_id: Uuid,
        authorization_ids: &BTreeMap<Uuid, Uuid>,
        authorization_targets: &BTreeMap<Uuid, Value>,
        target: &Value,
    ) -> Result<Value, AdapterError> {
        let adapter = self.adapter(adapter_id)?;
        let authorization_id = authorization_ids.get(&resource_id).copied();
        let scope = self
            .authorization_context(
                tenant_id,
                resource_id,
                adapter_id,
                authorization_id,
                authorization_targets.get(&resource_id),
                false,
                true,
            )
            .await?;
        let (protocols, credential) = scope
            .as_ref()
            .map(|scope| (scope.protocols.clone(), scope.credential.as_ref().cloned()))
            .unwrap_or_default();
        let adapter_target =
            Self::authorized_target(tenant_id, resource_id, adapter_id, target, scope.as_ref())?;
        let probe = AdapterRequest {
            tenant_id,
            resource_id,
            requested_capabilities: CapabilitySet::default(),
            protocols,
            target: adapter_target,
            credential,
        };
        let capabilities = adapter.get_capabilities_for(&probe).await;
        let requested = Self::supported_read_capabilities(scope.as_ref(), &capabilities);
        if requested.0.is_empty() {
            return Err(Self::adapter_capability_error(adapter_id, "state.read"));
        }
        let request = AdapterRequest {
            requested_capabilities: requested,
            credential: scope.and_then(|scope| scope.credential),
            ..probe
        };
        let mut result = adapter
            .get_state(&request)
            .await
            .map_err(|error| Self::map_adapter_error(&request, error))?;
        Self::redact_result(&request, &mut result);
        Ok(result.data)
    }

    async fn plan(&self, request: AdapterPlanRequest) -> Result<AdapterPlan, AdapterError> {
        let adapter = self.adapter(&request.adapter_id)?;
        let mut backup_supported = true;
        let mut rollback_supported = true;
        let action = request.desired_state.get("action").and_then(Value::as_str);
        let management_connection_risk = match action {
            Some("set_link_state") => {
                request.desired_state.get("state").and_then(Value::as_str) == Some("down")
            }
            // VLAN changes and address removal can cut off the Core's
            // management path even when the selected port is not the
            // control interface.
            Some("set_bridge_vlan_filtering" | "set_bridge_vlan_membership" | "remove_address") => {
                true
            }
            // Route changes can replace a path used by the Core or operators.
            // Require critical risk approval for every Static Route change.
            Some("add_static_route" | "remove_static_route") => true,
            _ => false,
        };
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
                    request.authorization_targets.get(resource_id),
                    false,
                )
                .await?;
            let capabilities = adapter.get_capabilities_for(&adapter_request).await;
            if !capabilities.contains("config.validate") {
                return Err(Self::adapter_capability_error(
                    &request.adapter_id,
                    "config.validate",
                ));
            }
            backup_supported &= capabilities.contains("config.backup");
            rollback_supported &= capabilities.contains("config.rollback");
            let mut adapter_result = adapter
                .plan(&adapter_request)
                .await
                .map_err(|error| Self::map_adapter_error(&adapter_request, error))?;
            Self::redact_result(&adapter_request, &mut adapter_result);
            let passed = adapter_result
                .data
                .get("success")
                .and_then(Value::as_bool)
                .unwrap_or(false);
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
                rollback_supported: false,
                management_connection_risk,
            });
        }

        rollback_supported &= backup_supported;
        for step in &mut steps {
            step.rollback_supported = rollback_supported;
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
                    request.plan.authorization_targets.get(resource_id),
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
            if !adapter
                .get_capabilities_for(&adapter_request)
                .await
                .contains("config.backup")
            {
                return Ok(BackupReport {
                    supported: false,
                    created: false,
                    backups: Vec::new(),
                    summary: format!("Adapter does not support Backup for Resource {resource_id}"),
                });
            }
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
                    request.plan.authorization_targets.get(resource_id),
                    true,
                )
                .await?;
            if !adapter
                .get_capabilities_for(&adapter_request)
                .await
                .contains("config.apply")
            {
                return Err(Self::adapter_capability_error(
                    &request.plan.adapter_id,
                    "config.apply for selected Resource",
                ));
            }
            let fencing = request.device_commands.get(resource_id).cloned();
            if fencing.is_none() && !Self::allows_unfenced_test_adapter(&request.plan.adapter_id) {
                return Err(AdapterError::Failed(format!(
                    "Adapter '{}' has no durable Resource fencing record for Resource {resource_id}",
                    request.plan.adapter_id
                )));
            }
            requests.push((*resource_id, adapter_request, fencing));
        }

        let mut steps = Vec::with_capacity(requests.len());
        for (index, (resource_id, adapter_request, fencing)) in requests.iter().enumerate() {
            let applied = match fencing {
                Some(fencing) => {
                    adapter
                        .apply_with_fencing(
                            adapter_request,
                            fencing,
                            Self::approval_authorization(),
                        )
                        .await
                }
                None if Self::allows_unfenced_test_adapter(&request.plan.adapter_id) => {
                    adapter
                        .apply(adapter_request, Self::approval_authorization())
                        .await
                }
                None => Err(crate::adapters::AdapterError::new(
                    "fencing_unsupported",
                    "mutating Adapter has no durable Resource fencing record",
                    false,
                )),
            };
            match applied {
                Ok(mut result) => {
                    Self::redact_result(adapter_request, &mut result);
                    let succeeded = result
                        .data
                        .get("success")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    if succeeded {
                        steps.push(Self::step_result(
                            index + 1,
                            json!({"resource_id": resource_id, "data": result.data, "metadata": result.metadata}),
                        ));
                    } else {
                        steps.push(Self::failed_step(
                            index + 1,
                            &format!(
                                "Adapter reported an unsuccessful Apply for Resource {resource_id}"
                            ),
                        ));
                    }
                }
                Err(error) => {
                    steps.push(Self::failed_step(
                        index + 1,
                        &format!(
                            "{}: Apply failed for Resource {resource_id}: {}",
                            error.code, error.message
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
        let mut steps = Vec::with_capacity(request.plan.resource_ids.len());
        for (index, resource_id) in request.plan.resource_ids.iter().enumerate() {
            let authorization_id = request.plan.authorization_ids.get(resource_id).copied();
            let scope = self
                .authorization_context(
                    request.plan.tenant_id,
                    *resource_id,
                    &request.plan.adapter_id,
                    authorization_id,
                    request.plan.authorization_targets.get(resource_id),
                    false,
                    true,
                )
                .await?;
            let (protocols, credential) = scope
                .as_ref()
                .map(|scope| (scope.protocols.clone(), scope.credential.as_ref().cloned()))
                .unwrap_or_default();
            // Verify must use the exact Desired State that was previewed and
            // approved. A target containing only identity fields cannot be
            // verified by Linux Native or Ansible and would silently discard
            // the operation parameters (interface, action, expected value).
            let target = Self::authorized_target(
                request.plan.tenant_id,
                *resource_id,
                &request.plan.adapter_id,
                &request.plan.desired_state,
                scope.as_ref(),
            )?;
            let probe = AdapterRequest {
                tenant_id: request.plan.tenant_id,
                resource_id: *resource_id,
                requested_capabilities: CapabilitySet::default(),
                protocols,
                target,
                credential,
            };
            let capabilities = adapter.get_capabilities_for(&probe).await;
            if !capabilities.contains("config.verify") {
                steps.push(Self::failed_step(
                    index + 1,
                    &format!("Adapter does not support Verify for Resource {resource_id}"),
                ));
                continue;
            }
            let mut requested = Self::supported_read_capabilities(scope.as_ref(), &capabilities);
            if requested.0.is_empty() {
                if scope.is_some() {
                    return Err(Self::adapter_capability_error(
                        &request.plan.adapter_id,
                        "authorized read capability",
                    ));
                }
                requested = CapabilitySet::new(["config.verify"]);
            }
            let adapter_request = AdapterRequest {
                requested_capabilities: requested,
                ..probe
            };
            match adapter.verify(&adapter_request).await {
                Ok(mut result) => {
                    Self::redact_result(&adapter_request, &mut result);
                    let verified = result
                        .data
                        .get("success")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    if verified {
                        steps.push(Self::step_result(
                            index + 1,
                            json!({"resource_id": resource_id, "data": result.data, "metadata": result.metadata}),
                        ));
                    } else if matches!(
                        request
                            .plan
                            .desired_state
                            .get("action")
                            .and_then(Value::as_str),
                        Some("add_static_route" | "remove_static_route")
                    ) {
                        // Distinguish a successful read which observed a
                        // mismatching route from a failed read. Static Route
                        // compensation is allowed only for this explicit marker.
                        steps.push(AdapterStepResult {
                            ordinal: (index + 1) as u32,
                            status: "failed".into(),
                            result: json!({"verification":"mismatch"}),
                            error: None,
                        });
                    } else {
                        steps.push(Self::failed_step(
                            index + 1,
                            &format!("Adapter verification failed for Resource {resource_id}"),
                        ));
                    }
                }
                Err(mut error) => {
                    if let Some(credential) = adapter_request.credential.as_ref() {
                        credential.redact_string(&mut error.message);
                    }
                    steps.push(Self::failed_step(
                        index + 1,
                        &format!(
                            "Verification failed for Resource {resource_id}: {}",
                            error.message
                        ),
                    ));
                }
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
                    request.plan.authorization_targets.get(resource_id),
                    true,
                )
                .await?;
            if !adapter
                .get_capabilities_for(&adapter_request)
                .await
                .contains("config.rollback")
            {
                return Err(Self::adapter_capability_error(
                    &request.plan.adapter_id,
                    "config.rollback for selected Resource",
                ));
            }
            let fencing = request.device_commands.get(resource_id).cloned();
            if fencing.is_none() && !Self::allows_unfenced_test_adapter(&request.plan.adapter_id) {
                return Err(AdapterError::Failed(format!(
                    "Adapter '{}' has no durable Rollback fencing record for Resource {resource_id}",
                    request.plan.adapter_id
                )));
            }
            requests.push((*resource_id, adapter_request, backup.clone(), fencing));
        }

        let mut steps = Vec::with_capacity(requests.len());
        for (index, (resource_id, adapter_request, backup, fencing)) in requests.iter().enumerate()
        {
            let rolled_back = match fencing {
                Some(fencing) => {
                    adapter
                        .rollback_with_fencing(
                            adapter_request,
                            backup,
                            fencing,
                            Self::approval_authorization(),
                        )
                        .await
                }
                None if Self::allows_unfenced_test_adapter(&request.plan.adapter_id) => {
                    adapter
                        .rollback(adapter_request, backup, Self::approval_authorization())
                        .await
                }
                None => Err(crate::adapters::AdapterError::new(
                    "fencing_unsupported",
                    "mutating Adapter has no durable Resource fencing record for Rollback",
                    false,
                )),
            };
            match rolled_back {
                Ok(mut result) => {
                    Self::redact_result(adapter_request, &mut result);
                    let succeeded = result
                        .data
                        .get("success")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    if succeeded {
                        steps.push(Self::step_result(
                            index + 1,
                            json!({"resource_id": resource_id, "data": result.data, "metadata": result.metadata}),
                        ));
                    } else {
                        steps.push(Self::failed_step(
                            index + 1,
                            &format!("Adapter reported an unsuccessful Rollback for Resource {resource_id}"),
                        ));
                    }
                }
                Err(error) => {
                    steps.push(Self::failed_step(
                        index + 1,
                        &format!(
                            "{}: Rollback failed for Resource {resource_id}: {}",
                            error.code, error.message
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

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeSet,
        sync::{Arc, Mutex},
    };

    use async_trait::async_trait;
    use sea_orm::{DatabaseBackend, MockDatabase};
    use serde_json::{Value, json};
    use uuid::Uuid;

    use crate::adapters::{
        AdapterError as DeviceAdapterError, AdapterRegistry, AdapterRequest, AdapterResult,
        CapabilitySet, DeviceAdapter,
    };
    use crate::operations::adapter::{
        AdapterExecutionRequest, AdapterPlan, AdapterPlanRequest, AdapterVerifyReport,
        OperationsAdapterBridge,
    };

    use super::{AdapterRegistryOperationsBridge, AuthorizationContext};

    #[test]
    fn adapter_calls_require_the_exact_target_captured_by_preview() {
        let previewed = json!({
            "inventory": "hosts/production.ini",
            "limit": "switch-01",
            "management_address": "192.0.2.10"
        });
        assert!(super::authorization_target_matches(
            Some(&previewed),
            &previewed
        ));
        assert!(!super::authorization_target_matches(None, &previewed));
        assert!(!super::authorization_target_matches(
            Some(&previewed),
            &json!({
                "inventory": "hosts/production.ini",
                "limit": "switch-02",
                "management_address": "192.0.2.20"
            })
        ));
    }

    #[test]
    fn discovery_authorization_must_match_resource_and_adapter() {
        let resource_id = Uuid::new_v4();
        assert!(
            AdapterRegistryOperationsBridge::authorization_identity_matches(
                resource_id,
                "ansible-runner",
                resource_id,
                "ansible-runner"
            )
        );
        assert!(
            !AdapterRegistryOperationsBridge::authorization_identity_matches(
                Uuid::new_v4(),
                "ansible-runner",
                resource_id,
                "ansible-runner"
            )
        );
        assert!(
            !AdapterRegistryOperationsBridge::authorization_identity_matches(
                resource_id,
                "linux-native",
                resource_id,
                "ansible-runner"
            )
        );
    }

    #[test]
    fn ansible_target_is_bound_to_authorization_host_and_resource_identity() {
        let tenant_id = Uuid::new_v4();
        let resource_id = Uuid::new_v4();
        let scope = AuthorizationContext {
            protocols: vec!["ansible".into()],
            capabilities: BTreeSet::from(["state.read".into()]),
            target: json!({
                "tenant_id": tenant_id,
                "resource_id": resource_id,
                "inventory": "hosts/production.ini",
                "limit": "switch-01",
                "management_address": "192.0.2.10"
            }),
            credential: None,
        };

        let resolved = AdapterRegistryOperationsBridge::authorized_target(
            tenant_id,
            resource_id,
            "ansible-runner",
            &json!({"playbook":"switch.yml","action":"set_mtu","interface":"eth0","mtu":9000}),
            Some(&scope),
        )
        .unwrap();
        assert_eq!(resolved["inventory"], "hosts/production.ini");
        assert_eq!(resolved["limit"], "switch-01");
        assert_eq!(resolved["resource_id"], json!(resource_id));
        assert_eq!(resolved["tenant_id"], json!(tenant_id));
        assert_eq!(resolved["playbook"], "switch.yml");
        assert_eq!(resolved["management_address"], "192.0.2.10");

        let retargeted = AdapterRegistryOperationsBridge::authorized_target(
            tenant_id,
            resource_id,
            "ansible-runner",
            &json!({"inventory":"hosts/staging.ini","limit":"switch-01"}),
            Some(&scope),
        )
        .unwrap_err();
        assert!(retargeted.to_string().contains("inventory"));

        for phase in ["Apply", "Verify", "Rollback"] {
            let changed_host = AdapterRegistryOperationsBridge::authorized_target(
                tenant_id,
                resource_id,
                "ansible-runner",
                &json!({"limit":"switch-02","action":"set_mtu","mtu":9000}),
                Some(&scope),
            )
            .unwrap_err();
            assert!(
                changed_host.to_string().contains("limit"),
                "{phase} must retain the same authorized Ansible host"
            );
        }

        let changed_adapter_target = AdapterRegistryOperationsBridge::authorized_target(
            tenant_id,
            resource_id,
            "ansible-runner",
            &json!({"management_address":"192.0.2.99"}),
            Some(&scope),
        )
        .unwrap_err();
        assert!(
            changed_adapter_target
                .to_string()
                .contains("management_address")
        );

        let spoofed_resource = AdapterRegistryOperationsBridge::authorized_target(
            tenant_id,
            resource_id,
            "ansible-runner",
            &json!({"resource_id":Uuid::new_v4()}),
            Some(&scope),
        )
        .unwrap_err();
        assert!(spoofed_resource.to_string().contains("resource_id"));

        let mut wrong_scope = AuthorizationContext {
            protocols: vec!["ansible".into()],
            capabilities: BTreeSet::from(["state.read".into()]),
            target: scope.target.clone(),
            credential: None,
        };
        wrong_scope.target["resource_id"] = json!(Uuid::new_v4());
        let mismatched_authorization = AdapterRegistryOperationsBridge::authorized_target(
            tenant_id,
            resource_id,
            "ansible-runner",
            &json!({"action":"set_mtu"}),
            Some(&wrong_scope),
        )
        .unwrap_err();
        assert!(mismatched_authorization.to_string().contains("resource_id"));

        let mut unbound_scope = AuthorizationContext {
            protocols: vec!["ansible".into()],
            capabilities: BTreeSet::from(["state.read".into()]),
            target: scope.target.clone(),
            credential: None,
        };
        unbound_scope
            .target
            .as_object_mut()
            .unwrap()
            .remove("tenant_id");
        let missing_tenant_binding = AdapterRegistryOperationsBridge::authorized_target(
            tenant_id,
            resource_id,
            "ansible-runner",
            &json!({"action":"set_mtu"}),
            Some(&unbound_scope),
        )
        .unwrap_err();
        assert!(missing_tenant_binding.to_string().contains("tenant_id"));

        let missing_grant = AdapterRegistryOperationsBridge::authorized_target(
            tenant_id,
            resource_id,
            "ansible-runner",
            &json!({"inventory":"hosts/production.ini","limit":"switch-01"}),
            None,
        )
        .unwrap_err();
        assert!(missing_grant.to_string().contains("explicit Resource"));
    }

    struct CapturingVerifyAdapter {
        received: Arc<Mutex<Option<Value>>>,
    }

    #[async_trait]
    impl DeviceAdapter for CapturingVerifyAdapter {
        fn id(&self) -> &'static str {
            "capturing-verify"
        }

        async fn get_capabilities(&self) -> CapabilitySet {
            CapabilitySet::new(["config.verify", "state.read", "discovery.interfaces"])
        }

        async fn get_capabilities_for(&self, request: &AdapterRequest) -> CapabilitySet {
            *self.received.lock().expect("capture lock") = Some(request.target.clone());
            self.get_capabilities().await
        }

        async fn verify(
            &self,
            request: &AdapterRequest,
        ) -> Result<AdapterResult, DeviceAdapterError> {
            *self.received.lock().expect("capture lock") = Some(request.target.clone());
            Ok(AdapterResult::new(json!({"success": true})))
        }
    }

    #[tokio::test]
    async fn verify_preserves_approved_target_and_resource_identity() {
        let received = Arc::new(Mutex::new(None));
        let registry = AdapterRegistry::default();
        registry.register(Arc::new(CapturingVerifyAdapter {
            received: received.clone(),
        }));
        let bridge = AdapterRegistryOperationsBridge::new(
            MockDatabase::new(DatabaseBackend::Postgres).into_connection(),
            registry,
            None,
        );
        let tenant_id = Uuid::new_v4();
        let resource_id = Uuid::new_v4();
        let desired_state = json!({
            "action": "set_mtu",
            "interface": "eth0",
            "mtu": 9000
        });
        let request = AdapterExecutionRequest {
            plan_id: Uuid::new_v4(),
            plan_digest: "test-digest".into(),
            actor_principal_id: Uuid::new_v4(),
            plan: AdapterPlanRequest {
                tenant_id,
                adapter_id: "capturing-verify".into(),
                operation: "set_mtu".into(),
                resource_ids: vec![resource_id],
                authorization_ids: Default::default(),
                authorization_targets: Default::default(),
                desired_state: desired_state.clone(),
                current_states: json!({}),
            },
            preview: AdapterPlan {
                required_capabilities: vec!["config.verify".into()],
                steps: Vec::new(),
                impact: Vec::new(),
                validation: Vec::new(),
                preconditions: json!({}),
                backup_supported: false,
                rollback_supported: false,
                management_connection_risk: false,
                risk_level: "high".into(),
            },
            backup_references: Vec::new(),
            backup_payloads: None,
            device_commands: Default::default(),
        };

        let result: AdapterVerifyReport = bridge.verify(&request).await.unwrap();
        assert!(result.verified);
        let target = received.lock().expect("capture lock").clone().unwrap();
        assert_eq!(target["action"], "set_mtu");
        assert_eq!(target["interface"], "eth0");
        assert_eq!(target["mtu"], 9000);
        assert_eq!(target["tenant_id"], tenant_id.to_string());
        assert_eq!(target["resource_id"], resource_id.to_string());
    }
}
