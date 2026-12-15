//! Filesystem-gated Adapter available only in `marron-core-test-harness`.
//!
//! This Adapter never invokes commands, opens device/network interfaces, or
//! performs a real external mutation. Its Apply method writes one marker in a
//! private test directory and waits for a matching release file.

use std::{
    env, fs,
    fs::OpenOptions,
    io::Write,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::PathBuf,
    time::Duration,
};

use async_trait::async_trait;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::adapters::{
    AdapterError, AdapterRequest, AdapterResult, ApplyAuthorization, CapabilitySet, DeviceAdapter,
};
use crate::operations::adapter::{AdapterError as OperationsAdapterError, AdapterExecutionReport};

pub const ADAPTER_ID: &str = "marron-test-crash-gate";
pub const TARGET_BINDING: &str = "phase3-2-d2-direct-apply-v1";
const CONTROL_DIR_ENV: &str = "MARRON_TEST_ADAPTER_CONTROL_DIR";
const ENABLE_FILE: &str = ".marron-test-adapter-enabled";
const ENABLE_CONTENT: &str = "marron-test-only:phase3-2-d2-direct-apply-v1\n";
const RELEASE_CONTENT: &str = "release\n";
const APPLY_GATE_TIMEOUT: Duration = Duration::from_secs(600);
const POST_APPLY_GATE_ENV: &str = "MARRON_TEST_ADAPTER_POST_APPLY_GATE";
const JOB_HANDOFF_GATE_ENV: &str = "MARRON_TEST_JOB_OPERATION_HANDOFF_GATE";

pub struct CoreCrashGateAdapter {
    control_dir: PathBuf,
}

impl CoreCrashGateAdapter {
    pub fn from_env() -> Result<Self, Box<dyn std::error::Error>> {
        let configured = env::var_os(CONTROL_DIR_ENV)
            .ok_or_else(|| format!("{CONTROL_DIR_ENV} is required by the test-only Core binary"))?;
        let configured = PathBuf::from(configured);
        let configured_metadata = fs::symlink_metadata(&configured)?;
        if configured_metadata.file_type().is_symlink() || !configured_metadata.is_dir() {
            return Err(format!("{CONTROL_DIR_ENV} must name a real directory").into());
        }

        let control_dir = fs::canonicalize(configured)?;
        let directory_metadata = fs::metadata(&control_dir)?;
        if directory_metadata.permissions().mode() & 0o077 != 0 {
            return Err(
                "test Adapter control directory must have private permissions (0700)".into(),
            );
        }

        let enable_path = control_dir.join(ENABLE_FILE);
        let enable_metadata = fs::symlink_metadata(&enable_path)?;
        if enable_metadata.file_type().is_symlink()
            || !enable_metadata.is_file()
            || enable_metadata.permissions().mode() & 0o077 != 0
            || fs::read_to_string(enable_path)? != ENABLE_CONTENT
        {
            return Err("test Adapter activation file is missing or invalid".into());
        }

        Ok(Self { control_dir })
    }

    fn target_is_bound(request: &AdapterRequest) -> bool {
        let target_tenant = request
            .target
            .get("tenant_id")
            .and_then(serde_json::Value::as_str)
            .and_then(|value| Uuid::parse_str(value).ok());
        let target_resource = request
            .target
            .get("resource_id")
            .and_then(serde_json::Value::as_str)
            .and_then(|value| Uuid::parse_str(value).ok());
        request
            .target
            .get("marron_test_adapter")
            .and_then(serde_json::Value::as_str)
            == Some(TARGET_BINDING)
            && target_tenant == Some(request.tenant_id)
            && target_resource == Some(request.resource_id)
    }

    fn require_test_target(request: &AdapterRequest) -> Result<(), AdapterError> {
        if Self::target_is_bound(request) {
            Ok(())
        } else {
            Err(AdapterError::new(
                "test_adapter_target_not_bound",
                "the test Adapter only accepts an explicitly bound crash-test Resource",
                false,
            ))
        }
    }

    fn write_apply_marker(&self, request: &AdapterRequest) -> Result<u32, AdapterError> {
        let pid = std::process::id();
        let marker_path = self
            .control_dir
            .join(format!("apply-entered-{pid}-{}.json", request.resource_id));
        let marker = json!({
            "protocol": "marron-core-test-adapter-v1",
            "pid": pid,
            "tenant_id": request.tenant_id,
            "resource_id": request.resource_id,
            "adapter_id": ADAPTER_ID,
            "checkpoint": "inside_apply_before_result",
        });
        let payload = serde_json::to_vec(&marker).map_err(|_| {
            AdapterError::new(
                "test_adapter_marker_failed",
                "could not encode Apply marker",
                false,
            )
        })?;
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(marker_path)
            .map_err(|_| {
                AdapterError::new(
                    "test_adapter_marker_failed",
                    "could not create a unique Apply-entry marker",
                    false,
                )
            })?;
        file.write_all(&payload).map_err(|_| {
            AdapterError::new(
                "test_adapter_marker_failed",
                "could not write Apply marker",
                false,
            )
        })?;
        file.sync_all().map_err(|_| {
            AdapterError::new(
                "test_adapter_marker_failed",
                "could not sync Apply marker",
                false,
            )
        })?;
        Ok(pid)
    }

    async fn wait_for_release(&self, pid: u32) -> Result<(), AdapterError> {
        let release_path = self.control_dir.join(format!("apply-release-{pid}"));
        let deadline = tokio::time::Instant::now() + APPLY_GATE_TIMEOUT;
        loop {
            match fs::read_to_string(&release_path) {
                Ok(content) if content == RELEASE_CONTENT => return Ok(()),
                Ok(_) => {
                    return Err(AdapterError::new(
                        "test_adapter_release_invalid",
                        "Apply release file has invalid content",
                        false,
                    ));
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => {
                    return Err(AdapterError::new(
                        "test_adapter_release_unreadable",
                        "could not read the Apply release file",
                        false,
                    ));
                }
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(AdapterError::new(
                    "test_adapter_release_timeout",
                    "timed out waiting for the test controller to release Apply",
                    false,
                ));
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    fn write_phase_marker(
        &self,
        request: &AdapterRequest,
        phase: &str,
    ) -> Result<u32, AdapterError> {
        let pid = std::process::id();
        let marker_path = self.control_dir.join(format!(
            "{phase}-entered-{pid}-{}.json",
            request.resource_id
        ));
        let marker = json!({
            "protocol": "marron-core-test-adapter-v1",
            "pid": pid,
            "tenant_id": request.tenant_id,
            "resource_id": request.resource_id,
            "adapter_id": ADAPTER_ID,
            "phase": phase,
            "checkpoint": format!("inside_{phase}_before_result"),
        });
        let payload = serde_json::to_vec(&marker).map_err(|_| {
            AdapterError::new(
                "test_adapter_marker_failed",
                "could not encode phase marker",
                false,
            )
        })?;
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(marker_path)
            .map_err(|_| {
                AdapterError::new(
                    "test_adapter_marker_failed",
                    "could not create a unique phase marker",
                    false,
                )
            })?;
        file.write_all(&payload).map_err(|_| {
            AdapterError::new(
                "test_adapter_marker_failed",
                "could not write phase marker",
                false,
            )
        })?;
        file.sync_all().map_err(|_| {
            AdapterError::new(
                "test_adapter_marker_failed",
                "could not sync phase marker",
                false,
            )
        })?;
        Ok(pid)
    }

    async fn wait_for_phase_release(&self, pid: u32, phase: &str) -> Result<(), AdapterError> {
        let release_path = self.control_dir.join(format!("{phase}-release-{pid}"));
        let deadline = tokio::time::Instant::now() + APPLY_GATE_TIMEOUT;
        loop {
            match fs::read_to_string(&release_path) {
                Ok(content) if content == RELEASE_CONTENT => return Ok(()),
                Ok(_) => {
                    return Err(AdapterError::new(
                        "test_adapter_release_invalid",
                        "phase release file has invalid content",
                        false,
                    ));
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => {
                    return Err(AdapterError::new(
                        "test_adapter_release_unreadable",
                        "could not read the phase release file",
                        false,
                    ));
                }
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(AdapterError::new(
                    "test_adapter_release_timeout",
                    "timed out waiting for the test controller to release the phase",
                    false,
                ));
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }
}

/// Test-harness-only checkpoint after the Adapter bridge has returned its
/// complete Apply report, but before Operations persists any step result.
/// The production build does not compile the call site; enabling this gate
/// requires the explicit test-only Cargo feature and an additional opt-in
/// environment variable on the test Core process.
pub async fn wait_after_apply_completion(
    plan_id: Uuid,
    run_id: Uuid,
    resource_ids: &[Uuid],
    report: &AdapterExecutionReport,
) -> Result<(), OperationsAdapterError> {
    match env::var(POST_APPLY_GATE_ENV) {
        Ok(value) if value == "enabled" => {}
        Ok(_) => {
            return Err(OperationsAdapterError::Failed(
                "the post-Apply test gate must be exactly 'enabled' when present".into(),
            ));
        }
        Err(env::VarError::NotPresent) => return Ok(()),
        Err(_) => {
            return Err(OperationsAdapterError::Failed(
                "could not read the post-Apply test gate setting".into(),
            ));
        }
    }

    if report.steps.len() != resource_ids.len()
        || report.steps.iter().any(|step| step.status != "succeeded")
    {
        return Err(OperationsAdapterError::Failed(
            "the post-Apply test gate requires one successful report step per target Resource"
                .into(),
        ));
    }

    let configured = env::var_os(CONTROL_DIR_ENV).ok_or_else(|| {
        OperationsAdapterError::Failed(
            "the test Adapter control directory is required by the post-Apply gate".into(),
        )
    })?;
    let configured = PathBuf::from(configured);
    let configured_metadata = fs::symlink_metadata(&configured).map_err(|_| {
        OperationsAdapterError::Failed(
            "the test Adapter control directory cannot be inspected".into(),
        )
    })?;
    if configured_metadata.file_type().is_symlink() || !configured_metadata.is_dir() {
        return Err(OperationsAdapterError::Failed(
            "the test Adapter control path must name a real directory".into(),
        ));
    }
    let control_dir = fs::canonicalize(configured).map_err(|_| {
        OperationsAdapterError::Failed(
            "the test Adapter control directory cannot be resolved".into(),
        )
    })?;
    let directory_metadata = fs::metadata(&control_dir).map_err(|_| {
        OperationsAdapterError::Failed(
            "the test Adapter control directory cannot be inspected".into(),
        )
    })?;
    if directory_metadata.permissions().mode() & 0o077 != 0 {
        return Err(OperationsAdapterError::Failed(
            "the test Adapter control directory must have private permissions (0700)".into(),
        ));
    }
    let enable_path = control_dir.join(ENABLE_FILE);
    let enable_metadata = fs::symlink_metadata(&enable_path).map_err(|_| {
        OperationsAdapterError::Failed(
            "the test Adapter activation file is missing or invalid".into(),
        )
    })?;
    if enable_metadata.file_type().is_symlink()
        || !enable_metadata.is_file()
        || enable_metadata.permissions().mode() & 0o077 != 0
        || fs::read_to_string(&enable_path).ok().as_deref() != Some(ENABLE_CONTENT)
    {
        return Err(OperationsAdapterError::Failed(
            "the test Adapter activation file is missing or invalid".into(),
        ));
    }

    let pid = std::process::id();
    let marker_path = control_dir.join(format!("apply-completed-{pid}-{run_id}.json"));
    let marker = json!({
        "protocol": "marron-core-test-adapter-v1",
        "pid": pid,
        "adapter_id": ADAPTER_ID,
        "plan_id": plan_id,
        "run_id": run_id,
        "resource_ids": resource_ids,
        "step_count": report.steps.len(),
        "succeeded_step_count": report.steps.iter().filter(|step| step.status == "succeeded").count(),
        "checkpoint": "after_adapter_completion_before_result_persistence",
    });
    let payload = serde_json::to_vec(&marker).map_err(|_| {
        OperationsAdapterError::Failed("could not encode the post-Apply completion marker".into())
    })?;
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(marker_path)
        .map_err(|_| {
            OperationsAdapterError::Failed(
                "could not create a unique post-Apply completion marker".into(),
            )
        })?;
    file.write_all(&payload).map_err(|_| {
        OperationsAdapterError::Failed("could not write the post-Apply completion marker".into())
    })?;
    file.sync_all().map_err(|_| {
        OperationsAdapterError::Failed("could not sync the post-Apply completion marker".into())
    })?;

    let release_path = control_dir.join(format!("apply-completion-release-{pid}"));
    let deadline = tokio::time::Instant::now() + APPLY_GATE_TIMEOUT;
    loop {
        match fs::read_to_string(&release_path) {
            Ok(content) if content == RELEASE_CONTENT => return Ok(()),
            Ok(_) => {
                return Err(OperationsAdapterError::Failed(
                    "the post-Apply release file has invalid content".into(),
                ));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => {
                return Err(OperationsAdapterError::Failed(
                    "could not read the post-Apply release file".into(),
                ));
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(OperationsAdapterError::Failed(
                "timed out waiting for the test controller to release the post-Apply checkpoint"
                    .into(),
            ));
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// Test-harness-only checkpoint after the Job-to-Operation handoff transaction
/// commits, but before the handler can call the Adapter bridge. The production
/// binary has no call site; the gate requires its explicit test-only feature
/// and opt-in environment variable.
#[allow(clippy::too_many_arguments)]
pub async fn wait_after_job_operation_handoff(
    tenant_id: Uuid,
    plan_id: Uuid,
    run_id: Uuid,
    phase: &str,
    job_id: Uuid,
    attempt_number: i16,
    job_generation: i64,
    resource_ids: &[Uuid],
) -> Result<(), OperationsAdapterError> {
    match env::var(JOB_HANDOFF_GATE_ENV) {
        Ok(value) if value == "enabled" => {}
        Ok(_) => {
            return Err(OperationsAdapterError::Failed(
                "the Job handoff test gate must be exactly 'enabled' when present".into(),
            ));
        }
        Err(env::VarError::NotPresent) => return Ok(()),
        Err(_) => {
            return Err(OperationsAdapterError::Failed(
                "could not read the Job handoff test gate setting".into(),
            ));
        }
    }

    let configured = env::var_os(CONTROL_DIR_ENV).ok_or_else(|| {
        OperationsAdapterError::Failed(
            "the test Adapter control directory is required by the Job handoff gate".into(),
        )
    })?;
    let configured = PathBuf::from(configured);
    let configured_metadata = fs::symlink_metadata(&configured).map_err(|_| {
        OperationsAdapterError::Failed(
            "the test Adapter control directory cannot be inspected".into(),
        )
    })?;
    if configured_metadata.file_type().is_symlink() || !configured_metadata.is_dir() {
        return Err(OperationsAdapterError::Failed(
            "the test Adapter control path must name a real directory".into(),
        ));
    }
    let control_dir = fs::canonicalize(configured).map_err(|_| {
        OperationsAdapterError::Failed(
            "the test Adapter control directory cannot be resolved".into(),
        )
    })?;
    let directory_metadata = fs::metadata(&control_dir).map_err(|_| {
        OperationsAdapterError::Failed(
            "the test Adapter control directory cannot be inspected".into(),
        )
    })?;
    if directory_metadata.permissions().mode() & 0o077 != 0 {
        return Err(OperationsAdapterError::Failed(
            "the test Adapter control directory must have private permissions (0700)".into(),
        ));
    }
    let enable_path = control_dir.join(ENABLE_FILE);
    let enable_metadata = fs::symlink_metadata(&enable_path).map_err(|_| {
        OperationsAdapterError::Failed(
            "the test Adapter activation file is missing or invalid".into(),
        )
    })?;
    if enable_metadata.file_type().is_symlink()
        || !enable_metadata.is_file()
        || enable_metadata.permissions().mode() & 0o077 != 0
        || fs::read_to_string(&enable_path).ok().as_deref() != Some(ENABLE_CONTENT)
    {
        return Err(OperationsAdapterError::Failed(
            "the test Adapter activation file is missing or invalid".into(),
        ));
    }

    let pid = std::process::id();
    let marker_path =
        control_dir.join(format!("job-operation-handoff-entered-{pid}-{run_id}.json"));
    let marker = json!({
        "protocol": "marron-core-test-adapter-v1",
        "pid": pid,
        "tenant_id": tenant_id,
        "plan_id": plan_id,
        "run_id": run_id,
        "phase": phase,
        "job_id": job_id,
        "attempt_number": attempt_number,
        "job_generation": job_generation,
        "resource_ids": resource_ids,
        "ownership_transferred": true,
        "external_started": false,
        "checkpoint": "after_job_operation_handoff_before_adapter_dispatch",
    });
    let payload = serde_json::to_vec(&marker).map_err(|_| {
        OperationsAdapterError::Failed("could not encode the Job handoff marker".into())
    })?;
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(marker_path)
        .map_err(|_| {
            OperationsAdapterError::Failed("could not create a unique Job handoff marker".into())
        })?;
    file.write_all(&payload).map_err(|_| {
        OperationsAdapterError::Failed("could not write the Job handoff marker".into())
    })?;
    file.sync_all().map_err(|_| {
        OperationsAdapterError::Failed("could not sync the Job handoff marker".into())
    })?;

    let release_path = control_dir.join(format!("job-operation-handoff-release-{pid}"));
    let deadline = tokio::time::Instant::now() + APPLY_GATE_TIMEOUT;
    loop {
        match fs::read_to_string(&release_path) {
            Ok(content) if content == RELEASE_CONTENT => return Ok(()),
            Ok(_) => {
                return Err(OperationsAdapterError::Failed(
                    "the Job handoff release file has invalid content".into(),
                ));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => {
                return Err(OperationsAdapterError::Failed(
                    "could not read the Job handoff release file".into(),
                ));
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(OperationsAdapterError::Failed(
                "timed out waiting for the test controller to release the Job handoff checkpoint"
                    .into(),
            ));
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[async_trait]
impl DeviceAdapter for CoreCrashGateAdapter {
    fn id(&self) -> &'static str {
        ADAPTER_ID
    }

    async fn get_capabilities(&self) -> CapabilitySet {
        // A process-wide declaration cannot establish the test Resource binding.
        CapabilitySet::default()
    }

    async fn get_capabilities_for(&self, request: &AdapterRequest) -> CapabilitySet {
        if Self::target_is_bound(request) {
            CapabilitySet::new([
                "state.read",
                "config.validate",
                "config.apply",
                "config.backup",
                "config.verify",
                "config.rollback",
            ])
        } else {
            CapabilitySet::default()
        }
    }

    async fn get_state(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError> {
        Self::require_test_target(request)?;
        Ok(AdapterResult::new(json!({
            "success": true,
            "state": "unchanged",
            "test_adapter": true,
        })))
    }

    async fn plan(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError> {
        Self::require_test_target(request)?;
        Ok(AdapterResult::new(json!({
            "success": true,
            "test_adapter": true,
            "description": "filesystem-gated test operation; no device mutation",
        })))
    }

    async fn apply(
        &self,
        request: &AdapterRequest,
        authorization: ApplyAuthorization,
    ) -> Result<AdapterResult, AdapterError> {
        Self::require_test_target(request)?;
        if !authorization.approved || !authorization.change_allowed {
            return Err(AdapterError::new(
                "test_adapter_authorization_missing",
                "the test Adapter requires the Operations bridge authorization",
                false,
            ));
        }

        let pid = self.write_apply_marker(request)?;
        self.wait_for_release(pid).await?;
        Ok(AdapterResult::new(json!({
            "success": true,
            "test_adapter": true,
            "checkpoint": "released_without_external_mutation",
        })))
    }

    async fn backup_config(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError> {
        Self::require_test_target(request)?;
        Ok(AdapterResult::new(json!({
            "success": true,
            "test_adapter": true,
            "saved_state": {
                "resource_id": request.resource_id,
                "state": "synthetic-pre-apply-state",
            },
        })))
    }

    async fn verify(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError> {
        Self::require_test_target(request)?;
        let pid = self.write_phase_marker(request, "verify")?;
        self.wait_for_phase_release(pid, "verify").await?;
        Ok(AdapterResult::new(json!({
            "success": true,
            "test_adapter": true,
            "checkpoint": "verify_released_without_device_io",
        })))
    }

    async fn rollback(
        &self,
        request: &AdapterRequest,
        backup: &Value,
        authorization: ApplyAuthorization,
    ) -> Result<AdapterResult, AdapterError> {
        Self::require_test_target(request)?;
        if !authorization.approved || !authorization.change_allowed {
            return Err(AdapterError::new(
                "test_adapter_authorization_missing",
                "the test Adapter requires the Operations bridge authorization",
                false,
            ));
        }
        if backup.get("saved_state").is_none() {
            return Err(AdapterError::new(
                "test_adapter_backup_missing",
                "Rollback requires the synthetic pre-Apply Backup payload",
                false,
            ));
        }
        let pid = self.write_phase_marker(request, "rollback")?;
        self.wait_for_phase_release(pid, "rollback").await?;
        Ok(AdapterResult::new(json!({
            "success": true,
            "test_adapter": true,
            "checkpoint": "rollback_released_without_device_io",
        })))
    }
}
