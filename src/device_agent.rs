//! Linux Device Agent with a durable, Resource-scoped command fence.
//!
//! The Agent is deliberately a separate process. Its Unix socket is the only
//! production mutation entry point; Core dispatch is wired through the signed
//! envelope defined here and stays disabled by default pending endpoint tests.

use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read},
    os::unix::{
        fs::{FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt},
        net::UnixStream as StdUnixStream,
    },
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};

#[cfg(feature = "device-agent-netns-tests")]
use std::io::Write;

use axum::{
    Json, Router,
    body::Body,
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use chrono::{DateTime, SecondsFormat, Utc};
use ring::{digest, hmac};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{
    FromRow, SqlitePool,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    process::Command,
    sync::Mutex,
    time::timeout,
};
use uuid::Uuid;

const SCHEMA_VERSION: i64 = 1;
const MAX_REQUEST_BYTES: usize = 64 * 1024;
const MAX_RESULT_SUMMARY_BYTES: usize = 512;
const COMMAND_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_ENVELOPE_LIFETIME: chrono::Duration = chrono::Duration::minutes(5);
const CLOCK_SKEW: chrono::Duration = chrono::Duration::seconds(30);

const DEVICE_AGENT_SCHEMA: &str = r#"
CREATE TABLE device_agent_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE resource_fence_state (
    tenant_id TEXT NOT NULL,
    resource_id TEXT NOT NULL,
    device_identity TEXT NOT NULL,
    device_epoch TEXT NOT NULL,
    highest_accepted_generation INTEGER NOT NULL DEFAULT 0,
    active_operation_id TEXT,
    active_intent_digest TEXT,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (tenant_id, resource_id),
    CHECK (highest_accepted_generation >= 0)
);

CREATE TABLE device_operations (
    operation_id TEXT PRIMARY KEY,
    operation_run_id TEXT NOT NULL,
    step_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    resource_id TEXT NOT NULL,
    device_identity TEXT NOT NULL,
    device_epoch TEXT NOT NULL,
    actor_principal_id TEXT NOT NULL,
    ownership_generation INTEGER NOT NULL,
    plan_digest TEXT NOT NULL,
    intent_digest TEXT NOT NULL,
    phase TEXT NOT NULL CHECK (phase IN ('apply', 'rollback')),
    intent_json TEXT NOT NULL,
    compensates_operation_id TEXT,
    retries_operation_id TEXT,
    request_signature TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('accepted', 'running', 'succeeded', 'failed', 'unknown')),
    accepted_at TEXT NOT NULL,
    started_at TEXT,
    completed_at TEXT,
    result_digest TEXT,
    result_summary TEXT,
    UNIQUE (tenant_id, resource_id, ownership_generation),
    CHECK (ownership_generation > 0),
    CHECK (length(plan_digest) = 64),
    CHECK (length(intent_digest) = 64)
);

CREATE INDEX device_operations_resource_status_idx
    ON device_operations (tenant_id, resource_id, status, accepted_at);

CREATE TABLE device_operation_resolutions (
    resolution_id TEXT PRIMARY KEY,
    operation_id TEXT NOT NULL UNIQUE REFERENCES device_operations(operation_id),
    tenant_id TEXT NOT NULL,
    resource_id TEXT NOT NULL,
    device_epoch TEXT NOT NULL,
    actor_principal_id TEXT NOT NULL,
    decision TEXT NOT NULL CHECK (decision IN ('confirmed_succeeded', 'confirmed_not_applied')),
    rationale TEXT NOT NULL CHECK (length(trim(rationale)) BETWEEN 1 AND 1000),
    evidence_digest TEXT NOT NULL CHECK (length(evidence_digest) = 64),
    request_signature TEXT NOT NULL,
    resolved_at TEXT NOT NULL
);
"#;

#[derive(Clone, Debug)]
pub struct DeviceAgentConfig {
    pub tenant_id: Uuid,
    pub resource_id: Uuid,
    pub device_identity: Uuid,
    pub device_epoch: Uuid,
    pub database_path: PathBuf,
    pub socket_path: PathBuf,
    pub shared_key_file: PathBuf,
    pub allowed_interfaces: Vec<String>,
    pub ip_binary: PathBuf,
    pub bridge_binary: PathBuf,
}

/// Core-side lookup for the single Resource enrolled by one local Agent.
/// The JSON file is stored under MARRON_DEVICE_AGENT_CONFIG_DIR/<resource>.json.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)] // The Core binary consumes this client configuration; the Agent binary shares the module.
pub struct DeviceAgentClientConfig {
    pub tenant_id: Uuid,
    pub resource_id: Uuid,
    pub device_identity: Uuid,
    pub device_epoch: Uuid,
    pub socket_path: PathBuf,
    pub shared_key_file: PathBuf,
}

#[allow(dead_code)]
impl DeviceAgentClientConfig {
    pub fn load(tenant_id: Uuid, resource_id: Uuid) -> Result<Self, String> {
        let directory = std::env::var_os("MARRON_DEVICE_AGENT_CONFIG_DIR")
            .map(PathBuf::from)
            .ok_or_else(|| "MARRON_DEVICE_AGENT_CONFIG_DIR is not configured".to_owned())?;
        if !directory.is_absolute() {
            return Err("MARRON_DEVICE_AGENT_CONFIG_DIR must be an absolute path".into());
        }
        let directory_handle = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(&directory)
            .map_err(|error| format!("Device Agent config directory is unavailable: {error}"))?;
        let directory_metadata = directory_handle
            .metadata()
            .map_err(|error| format!("could not inspect Device Agent config directory: {error}"))?;
        if !directory_metadata.file_type().is_dir()
            || directory_metadata.permissions().mode() & 0o077 != 0
        {
            return Err(
                "Device Agent config directory must be a real directory with mode 0700 or stricter"
                    .into(),
            );
        }
        let path = directory.join(format!("{resource_id}.json"));
        let mut file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(&path)
            .map_err(|error| format!("Device Agent Resource config is unavailable: {error}"))?;
        let metadata = file
            .metadata()
            .map_err(|error| format!("could not inspect Device Agent Resource config: {error}"))?;
        if !metadata.file_type().is_file() || metadata.permissions().mode() & 0o077 != 0 {
            return Err(
                "Device Agent Resource config must be a regular file with mode 0600 or stricter"
                    .into(),
            );
        }
        if metadata.len() > 16 * 1024 {
            return Err("Device Agent Resource config exceeds 16 KiB".into());
        }
        let mut bytes = Vec::with_capacity(metadata.len() as usize);
        file.read_to_end(&mut bytes)
            .map_err(|error| format!("could not read Device Agent Resource config: {error}"))?;
        if bytes.len() > 16 * 1024 {
            return Err("Device Agent Resource config exceeds 16 KiB".into());
        }
        let config: Self = serde_json::from_slice(&bytes)
            .map_err(|_| "Device Agent Resource config is invalid JSON".to_owned())?;
        if config.tenant_id != tenant_id
            || config.resource_id != resource_id
            || config.device_identity.is_nil()
            || config.device_epoch.is_nil()
            || !config.socket_path.is_absolute()
            || !config.shared_key_file.is_absolute()
        {
            return Err(
                "Device Agent Resource config identity or absolute paths are invalid".into(),
            );
        }
        Ok(config)
    }
}

impl DeviceAgentConfig {
    pub fn from_env() -> Result<Self, String> {
        let tenant_id = required_uuid("MARRON_DEVICE_AGENT_TENANT_ID")?;
        let resource_id = required_uuid("MARRON_DEVICE_AGENT_RESOURCE_ID")?;
        let device_identity = required_uuid("MARRON_DEVICE_AGENT_DEVICE_IDENTITY")?;
        let device_epoch = required_uuid("MARRON_DEVICE_AGENT_DEVICE_EPOCH")?;
        let database_path = required_path("MARRON_DEVICE_AGENT_DATABASE_PATH")?;
        let socket_path = required_path("MARRON_DEVICE_AGENT_SOCKET_PATH")?;
        let shared_key_file = required_path("MARRON_DEVICE_AGENT_SHARED_KEY_FILE")?;
        let allowed_interfaces = std::env::var("MARRON_DEVICE_AGENT_ALLOWED_INTERFACES")
            .map_err(|_| "MARRON_DEVICE_AGENT_ALLOWED_INTERFACES is required".to_owned())?
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
            .collect::<Vec<_>>();
        if allowed_interfaces.is_empty()
            || allowed_interfaces
                .iter()
                .any(|interface| !valid_interface_name(interface))
        {
            return Err(
                "MARRON_DEVICE_AGENT_ALLOWED_INTERFACES must list one or more valid interface names"
                    .into(),
            );
        }
        let ip_binary = std::env::var_os("MARRON_DEVICE_AGENT_IP_BINARY")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("/usr/sbin/ip"));
        let bridge_binary = std::env::var_os("MARRON_DEVICE_AGENT_BRIDGE_BINARY")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("/usr/sbin/bridge"));
        if !ip_binary.is_absolute() || !bridge_binary.is_absolute() {
            return Err("Device Agent command paths must be absolute".into());
        }

        Ok(Self {
            tenant_id,
            resource_id,
            device_identity,
            device_epoch,
            database_path,
            socket_path,
            shared_key_file,
            allowed_interfaces,
            ip_binary,
            bridge_binary,
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeviceCommandEnvelope {
    pub schema_version: u16,
    pub tenant_id: Uuid,
    pub resource_id: Uuid,
    pub device_identity: Uuid,
    pub device_epoch: Uuid,
    pub operation_run_id: Uuid,
    pub operation_id: Uuid,
    pub phase: String,
    pub step_id: Uuid,
    pub ownership_generation: i64,
    pub plan_digest: String,
    pub intent_digest: String,
    pub actor_principal_id: Uuid,
    pub issued_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    pub compensates_operation_id: Option<Uuid>,
    pub retries_operation_id: Option<Uuid>,
    pub request_signature: String,
}

#[derive(Serialize)]
struct UnsignedCommandEnvelope<'a> {
    schema_version: u16,
    tenant_id: Uuid,
    resource_id: Uuid,
    device_identity: Uuid,
    device_epoch: Uuid,
    operation_run_id: Uuid,
    operation_id: Uuid,
    phase: &'a str,
    step_id: Uuid,
    ownership_generation: i64,
    plan_digest: &'a str,
    intent_digest: &'a str,
    actor_principal_id: Uuid,
    issued_at: DateTime<Utc>,
    expires_at: DateTime<Utc>,
    compensates_operation_id: Option<Uuid>,
    retries_operation_id: Option<Uuid>,
}

impl DeviceCommandEnvelope {
    fn signing_payload(&self) -> Result<Vec<u8>, AgentError> {
        let unsigned = UnsignedCommandEnvelope {
            schema_version: self.schema_version,
            tenant_id: self.tenant_id,
            resource_id: self.resource_id,
            device_identity: self.device_identity,
            device_epoch: self.device_epoch,
            operation_run_id: self.operation_run_id,
            operation_id: self.operation_id,
            phase: &self.phase,
            step_id: self.step_id,
            ownership_generation: self.ownership_generation,
            plan_digest: &self.plan_digest,
            intent_digest: &self.intent_digest,
            actor_principal_id: self.actor_principal_id,
            issued_at: self.issued_at,
            expires_at: self.expires_at,
            compensates_operation_id: self.compensates_operation_id,
            retries_operation_id: self.retries_operation_id,
        };
        serde_json::to_vec(&unsigned)
            .map_err(|_| AgentError::internal("could not encode command envelope"))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeviceCommandRequest {
    pub envelope: DeviceCommandEnvelope,
    pub intent: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeviceStatusRequest {
    pub schema_version: u16,
    pub tenant_id: Uuid,
    pub resource_id: Uuid,
    pub device_identity: Uuid,
    pub device_epoch: Uuid,
    pub operation_id: Uuid,
    pub request_signature: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeviceResolutionRequest {
    pub schema_version: u16,
    pub resolution_id: Uuid,
    pub operation_id: Uuid,
    pub tenant_id: Uuid,
    pub resource_id: Uuid,
    pub device_identity: Uuid,
    pub device_epoch: Uuid,
    pub actor_principal_id: Uuid,
    pub decision: String,
    pub rationale: String,
    pub evidence_digest: String,
    pub issued_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    pub request_signature: String,
}

#[derive(Serialize)]
struct UnsignedStatusRequest {
    schema_version: u16,
    tenant_id: Uuid,
    resource_id: Uuid,
    device_identity: Uuid,
    device_epoch: Uuid,
    operation_id: Uuid,
}

impl DeviceStatusRequest {
    fn signing_payload(&self) -> Result<Vec<u8>, AgentError> {
        serde_json::to_vec(&UnsignedStatusRequest {
            schema_version: self.schema_version,
            tenant_id: self.tenant_id,
            resource_id: self.resource_id,
            device_identity: self.device_identity,
            device_epoch: self.device_epoch,
            operation_id: self.operation_id,
        })
        .map_err(|_| AgentError::internal("could not encode status request"))
    }
}

#[derive(Serialize)]
struct UnsignedResolutionRequest<'a> {
    schema_version: u16,
    resolution_id: Uuid,
    operation_id: Uuid,
    tenant_id: Uuid,
    resource_id: Uuid,
    device_identity: Uuid,
    device_epoch: Uuid,
    actor_principal_id: Uuid,
    decision: &'a str,
    rationale: &'a str,
    evidence_digest: &'a str,
    issued_at: DateTime<Utc>,
    expires_at: DateTime<Utc>,
}

impl DeviceResolutionRequest {
    fn signing_payload(&self) -> Result<Vec<u8>, AgentError> {
        serde_json::to_vec(&UnsignedResolutionRequest {
            schema_version: self.schema_version,
            resolution_id: self.resolution_id,
            operation_id: self.operation_id,
            tenant_id: self.tenant_id,
            resource_id: self.resource_id,
            device_identity: self.device_identity,
            device_epoch: self.device_epoch,
            actor_principal_id: self.actor_principal_id,
            decision: &self.decision,
            rationale: &self.rationale,
            evidence_digest: &self.evidence_digest,
            issued_at: self.issued_at,
            expires_at: self.expires_at,
        })
        .map_err(|_| AgentError::internal("could not encode resolution request"))
    }
}

/// Sign an immutable command envelope for the local Device Agent.
#[allow(dead_code)]
pub fn sign_command_envelope(
    envelope: &mut DeviceCommandEnvelope,
    shared_key: &[u8],
) -> Result<(), String> {
    if shared_key.len() < 32 {
        return Err("Device Agent shared key must contain at least 32 bytes".into());
    }
    let payload = envelope.signing_payload().map_err(|error| error.message)?;
    let key = hmac::Key::new(hmac::HMAC_SHA256, shared_key);
    envelope.request_signature = hex_encode(hmac::sign(&key, &payload).as_ref());
    Ok(())
}

/// Sign a status lookup without exposing an unauthenticated operation query.
#[allow(dead_code)]
pub fn sign_status_request(
    request: &mut DeviceStatusRequest,
    shared_key: &[u8],
) -> Result<(), String> {
    if shared_key.len() < 32 {
        return Err("Device Agent shared key must contain at least 32 bytes".into());
    }
    let payload = request.signing_payload().map_err(|error| error.message)?;
    let key = hmac::Key::new(hmac::HMAC_SHA256, shared_key);
    request.request_signature = hex_encode(hmac::sign(&key, &payload).as_ref());
    Ok(())
}

/// Sign a human reconciliation decision prepared by an already-authorized Core request.
#[allow(dead_code)]
pub fn sign_resolution_request(
    request: &mut DeviceResolutionRequest,
    shared_key: &[u8],
) -> Result<(), String> {
    if shared_key.len() < 32 {
        return Err("Device Agent shared key must contain at least 32 bytes".into());
    }
    let payload = request.signing_payload().map_err(|error| error.message)?;
    let key = hmac::Key::new(hmac::HMAC_SHA256, shared_key);
    request.request_signature = hex_encode(hmac::sign(&key, &payload).as_ref());
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DeviceOperationStatus {
    pub operation_id: Uuid,
    pub operation_run_id: Uuid,
    pub step_id: Uuid,
    pub tenant_id: Uuid,
    pub resource_id: Uuid,
    pub device_epoch: Uuid,
    pub actor_principal_id: Uuid,
    pub ownership_generation: i64,
    pub plan_digest: String,
    pub intent_digest: String,
    pub phase: String,
    pub status: String,
    pub compensates_operation_id: Option<Uuid>,
    pub retries_operation_id: Option<Uuid>,
    pub accepted_at: String,
    pub started_at: Option<String>,
    pub completed_at: Option<String>,
    pub result_digest: Option<String>,
    pub result_summary: Option<String>,
}

/// Check that the configured local endpoint is listening before advertising
/// Resource-scoped mutating capabilities.
#[allow(dead_code)] // Used by the Core binary; this module is also compiled into the Agent binary.
pub async fn device_agent_available(config: &DeviceAgentClientConfig) -> bool {
    std::env::var("MARRON_ENABLE_DEVICE_AGENT_MUTATIONS").as_deref() == Ok("1")
        && load_shared_key(&config.shared_key_file).is_ok()
        && matches!(
            uds_http_request(&config.socket_path, "GET", "/health", &[]).await,
            Ok((200, _))
        )
}

#[allow(dead_code)]
pub async fn lookup_device_operation_status(
    config: &DeviceAgentClientConfig,
    operation_id: Uuid,
) -> Result<Option<DeviceOperationStatus>, String> {
    let key = load_shared_key(&config.shared_key_file)?;
    let mut request = DeviceStatusRequest {
        schema_version: 1,
        tenant_id: config.tenant_id,
        resource_id: config.resource_id,
        device_identity: config.device_identity,
        device_epoch: config.device_epoch,
        operation_id,
        request_signature: String::new(),
    };
    sign_status_request(&mut request, &key)?;
    let bytes = serde_json::to_vec(&request)
        .map_err(|_| "could not encode Device Agent status lookup".to_owned())?;
    let (status, body) =
        uds_http_request(&config.socket_path, "POST", "/v1/status", &bytes).await?;
    if status == 404 {
        return Ok(None);
    }
    if !(200..300).contains(&status) {
        return Err(format!("Device Agent status lookup returned HTTP {status}"));
    }
    serde_json::from_slice(&body)
        .map(Some)
        .map_err(|_| "Device Agent returned an invalid status response".to_owned())
}

#[allow(dead_code)]
pub async fn submit_device_resolution(
    config: &DeviceAgentClientConfig,
    mut request: DeviceResolutionRequest,
) -> Result<DeviceOperationStatus, String> {
    if request.tenant_id != config.tenant_id
        || request.resource_id != config.resource_id
        || request.device_identity != config.device_identity
        || request.device_epoch != config.device_epoch
    {
        return Err("Device Agent resolution does not match the enrolled Resource identity".into());
    }
    let key = load_shared_key(&config.shared_key_file)?;
    sign_resolution_request(&mut request, &key)?;
    uds_post_json::<DeviceOperationStatus, _>(&config.socket_path, "/v1/resolutions", &request)
        .await
}

/// Submit a signed command. A lost or malformed reply is followed by a signed
/// status lookup using the same stable operation ID; it is never replayed with
/// a new identity.
#[allow(dead_code)]
pub async fn submit_device_command(
    config: &DeviceAgentClientConfig,
    mut request: DeviceCommandRequest,
) -> Result<DeviceOperationStatus, String> {
    if request.envelope.tenant_id != config.tenant_id
        || request.envelope.resource_id != config.resource_id
        || request.envelope.device_identity != config.device_identity
        || request.envelope.device_epoch != config.device_epoch
    {
        return Err("Device Agent command does not match the enrolled Resource identity".into());
    }
    let key = load_shared_key(&config.shared_key_file)?;
    sign_command_envelope(&mut request.envelope, &key)?;
    let operation_id = request.envelope.operation_id;
    let expected = request.envelope.clone();
    match uds_post_json::<DeviceOperationStatus, _>(&config.socket_path, "/v1/commands", &request)
        .await
    {
        Ok(status) => {
            validate_device_operation_status(config, &expected, &status)?;
            Ok(status)
        }
        Err(dispatch_error) => match lookup_device_operation_status(config, operation_id).await {
            Ok(Some(status)) => {
                validate_device_operation_status(config, &expected, &status)?;
                Ok(status)
            }
            Ok(None) => Err(format!(
                "device_operation_not_accepted: Device Agent has no record for operation {operation_id}; original response: {dispatch_error}"
            )),
            Err(status_error) => Err(format!(
                "Device Agent reply was lost ({dispatch_error}); status lookup for operation {operation_id} also failed ({status_error}); outcome is indeterminate"
            )),
        },
    }
}

fn validate_device_operation_status(
    config: &DeviceAgentClientConfig,
    expected: &DeviceCommandEnvelope,
    status: &DeviceOperationStatus,
) -> Result<(), String> {
    if status.operation_id != expected.operation_id
        || status.operation_run_id != expected.operation_run_id
        || status.step_id != expected.step_id
        || status.tenant_id != config.tenant_id
        || status.resource_id != config.resource_id
        || status.device_epoch != config.device_epoch
        || status.actor_principal_id != expected.actor_principal_id
        || status.ownership_generation != expected.ownership_generation
        || status.plan_digest != expected.plan_digest
        || status.intent_digest != expected.intent_digest
        || status.phase != expected.phase
        || status.compensates_operation_id != expected.compensates_operation_id
        || status.retries_operation_id != expected.retries_operation_id
    {
        return Err(format!(
            "Device Agent returned status for operation {} with mismatched identity or Fencing data; outcome is indeterminate",
            expected.operation_id
        ));
    }
    if !matches!(
        status.status.as_str(),
        "accepted" | "running" | "succeeded" | "failed" | "unknown"
    ) {
        return Err(format!(
            "Device Agent returned unsupported status '{}' for operation {}; outcome is indeterminate",
            bounded(&status.status),
            expected.operation_id
        ));
    }
    Ok(())
}

async fn uds_post_json<T: serde::de::DeserializeOwned, B: Serialize>(
    socket_path: &Path,
    route: &str,
    body: &B,
) -> Result<T, String> {
    let bytes =
        serde_json::to_vec(body).map_err(|_| "could not encode Device Agent request".to_owned())?;
    let (status, response) = uds_http_request(socket_path, "POST", route, &bytes).await?;
    if !(200..300).contains(&status) {
        let message = String::from_utf8_lossy(&response);
        return Err(format!(
            "Device Agent returned HTTP {status}: {}",
            bounded(&message)
        ));
    }
    serde_json::from_slice(&response)
        .map_err(|_| "Device Agent returned an invalid JSON response".to_owned())
}

async fn uds_http_request(
    socket_path: &Path,
    method: &str,
    route: &str,
    body: &[u8],
) -> Result<(u16, Vec<u8>), String> {
    let result = timeout(Duration::from_secs(5), async {
        let mut stream = UnixStream::connect(socket_path)
            .await
            .map_err(|error| format!("could not connect to Device Agent socket: {error}"))?;
        let header = format!(
            "{method} {route} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        stream
            .write_all(header.as_bytes())
            .await
            .map_err(|error| format!("could not write Device Agent request: {error}"))?;
        if !body.is_empty() {
            stream
                .write_all(body)
                .await
                .map_err(|error| format!("could not write Device Agent request body: {error}"))?;
        }
        let mut response = Vec::with_capacity(4096);
        stream
            .take((MAX_REQUEST_BYTES * 2) as u64)
            .read_to_end(&mut response)
            .await
            .map_err(|error| format!("could not read Device Agent response: {error}"))?;
        if response.len() >= MAX_REQUEST_BYTES * 2 {
            return Err("Device Agent response exceeded the size limit".to_owned());
        }
        let split = response
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
            .ok_or_else(|| "Device Agent returned an incomplete HTTP response".to_owned())?;
        let header = std::str::from_utf8(&response[..split])
            .map_err(|_| "Device Agent HTTP headers are invalid".to_owned())?;
        let status = header
            .lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|value| value.parse::<u16>().ok())
            .ok_or_else(|| "Device Agent HTTP status is invalid".to_owned())?;
        Ok((status, response[split + 4..].to_vec()))
    })
    .await;
    match result {
        Ok(result) => result,
        Err(_) => Err("Device Agent socket request timed out".into()),
    }
}

#[derive(Debug)]
pub struct AgentError {
    status: StatusCode,
    code: &'static str,
    message: String,
}

impl AgentError {
    fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
        }
    }

    fn internal(message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", message)
    }

    fn conflict(code: &'static str, message: impl Into<String>) -> Self {
        Self::new(StatusCode::CONFLICT, code, message)
    }
}

impl std::fmt::Display for AgentError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for AgentError {}

impl IntoResponse for AgentError {
    fn into_response(self) -> Response<Body> {
        (
            self.status,
            Json(json!({"error": {"code": self.code, "message": self.message}})),
        )
            .into_response()
    }
}

type AgentResult<T> = Result<T, AgentError>;

#[derive(FromRow)]
struct FenceStateRow {
    highest_accepted_generation: i64,
    active_operation_id: Option<String>,
}

#[derive(FromRow)]
struct CompensatedOperation {
    tenant_id: String,
    resource_id: String,
    ownership_generation: i64,
    plan_digest: String,
    phase: String,
    status: String,
}

#[derive(FromRow)]
struct ReplayedOperation {
    tenant_id: String,
    resource_id: String,
    device_identity: String,
    device_epoch: String,
    ownership_generation: i64,
    plan_digest: String,
    intent_digest: String,
    phase: String,
    status: String,
    resolution_decision: String,
}

#[derive(FromRow)]
struct StoredOperation {
    operation_id: String,
    operation_run_id: String,
    step_id: String,
    tenant_id: String,
    resource_id: String,
    device_identity: String,
    device_epoch: String,
    actor_principal_id: String,
    ownership_generation: i64,
    plan_digest: String,
    intent_digest: String,
    phase: String,
    intent_json: String,
    compensates_operation_id: Option<String>,
    retries_operation_id: Option<String>,
    request_signature: String,
    status: String,
    accepted_at: String,
    started_at: Option<String>,
    completed_at: Option<String>,
    result_digest: Option<String>,
    result_summary: Option<String>,
}

pub struct DeviceAgent {
    config: DeviceAgentConfig,
    shared_key: Vec<u8>,
    pool: SqlitePool,
    mutation_lock: Mutex<()>,
    _instance_lock: File,
    namespace_device: u64,
    namespace_inode: u64,
    namespace_link: String,
}

impl DeviceAgent {
    /// Create a new durable Agent database. This is an explicit enrollment
    /// action and refuses to overwrite any existing file.
    pub async fn provision(config: DeviceAgentConfig) -> Result<(), String> {
        let _ = load_shared_key(&config.shared_key_file)?;
        ensure_private_parent(&config.database_path)?;
        let mut create_options = OpenOptions::new();
        create_options.write(true).create_new(true).mode(0o600);
        let database_file = create_options
            .open(&config.database_path)
            .map_err(|error| format!("could not create Agent database: {error}"))?;
        drop(database_file);
        fs::set_permissions(&config.database_path, fs::Permissions::from_mode(0o600))
            .map_err(|error| format!("could not protect Agent database: {error}"))?;

        let options = sqlite_options(&config.database_path, true);
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .min_connections(1)
            .connect_with(options)
            .await
            .map_err(|error| format!("could not open new Agent database: {error}"))?;
        let initialized = async {
            sqlx::raw_sql(DEVICE_AGENT_SCHEMA)
                .execute(&pool)
                .await?;
            sqlx::query("PRAGMA user_version = 1")
                .execute(&pool)
                .await?;
            sqlx::query(
                "INSERT INTO device_agent_meta (key,value) VALUES \
                 ('tenant_id',?1),('resource_id',?2),('device_identity',?3),('device_epoch',?4)",
            )
            .bind(config.tenant_id.to_string())
            .bind(config.resource_id.to_string())
            .bind(config.device_identity.to_string())
            .bind(config.device_epoch.to_string())
            .execute(&pool)
            .await?;
            sqlx::query(
                "INSERT INTO resource_fence_state \
                 (tenant_id,resource_id,device_identity,device_epoch,highest_accepted_generation,updated_at) \
                 VALUES (?1,?2,?3,?4,0,?5)",
            )
            .bind(config.tenant_id.to_string())
            .bind(config.resource_id.to_string())
            .bind(config.device_identity.to_string())
            .bind(config.device_epoch.to_string())
            .bind(timestamp())
            .execute(&pool)
            .await?;
            Ok::<(), sqlx::Error>(())
        }
        .await;
        pool.close().await;
        if let Err(error) = initialized {
            return Err(format!("could not initialize Agent database: {error}"));
        }
        Ok(())
    }

    pub async fn open(config: DeviceAgentConfig) -> AgentResult<Arc<Self>> {
        let shared_key = load_shared_key(&config.shared_key_file).map_err(|error| {
            AgentError::new(StatusCode::SERVICE_UNAVAILABLE, "key_unavailable", error)
        })?;
        ensure_private_parent(&config.database_path).map_err(|error| {
            AgentError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "state_store_unavailable",
                error,
            )
        })?;
        ensure_private_file(&config.database_path).map_err(|error| {
            AgentError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "state_store_unavailable",
                error,
            )
        })?;
        let instance_lock = acquire_instance_lock(&config.database_path).map_err(|error| {
            AgentError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "agent_already_running",
                error.to_string(),
            )
        })?;

        let namespace = fs::metadata("/proc/self/ns/net")
            .and_then(|metadata| {
                let link = fs::read_link("/proc/self/ns/net")?;
                Ok((
                    metadata.dev(),
                    metadata.ino(),
                    link.to_string_lossy().into_owned(),
                ))
            })
            .map_err(|error| {
                AgentError::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "namespace_unavailable",
                    error.to_string(),
                )
            })?;

        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .min_connections(1)
            .connect_with(sqlite_options(&config.database_path, false))
            .await
            .map_err(|error| {
                AgentError::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "state_store_unavailable",
                    error.to_string(),
                )
            })?;
        let schema_version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&pool)
            .await
            .map_err(|error| {
                AgentError::internal(format!("could not read Agent schema version: {error}"))
            })?;
        if schema_version != SCHEMA_VERSION {
            return Err(AgentError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "state_store_version_mismatch",
                "Agent state store version is unsupported; explicit recovery or migration is required",
            ));
        }
        for (key, expected) in [
            ("tenant_id", config.tenant_id),
            ("resource_id", config.resource_id),
            ("device_identity", config.device_identity),
            ("device_epoch", config.device_epoch),
        ] {
            let stored: Option<String> =
                sqlx::query_scalar("SELECT value FROM device_agent_meta WHERE key=?1")
                    .bind(key)
                    .fetch_optional(&pool)
                    .await
                    .map_err(|error| {
                        AgentError::internal(format!("could not read Agent enrollment: {error}"))
                    })?;
            if stored.as_deref() != Some(expected.to_string().as_str()) {
                return Err(AgentError::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "enrollment_mismatch",
                    "Agent database enrollment does not match configured tenant, Resource, device identity, and epoch",
                ));
            }
        }

        // A command marked running may have crossed the device boundary before
        // the previous process stopped. Never replay it automatically.
        sqlx::query(
            "UPDATE device_operations SET status='unknown',completed_at=?1, \
             result_summary='Agent restarted during execution; device state requires reconciliation' \
             WHERE status='running'",
        )
        .bind(timestamp())
        .execute(&pool)
        .await
        .map_err(|error| AgentError::internal(format!("could not recover interrupted Agent commands: {error}")))?;

        let agent = Arc::new(Self {
            config,
            shared_key,
            pool,
            mutation_lock: Mutex::new(()),
            _instance_lock: instance_lock,
            namespace_device: namespace.0,
            namespace_inode: namespace.1,
            namespace_link: namespace.2,
        });
        agent.resume_accepted_operations().await?;
        Ok(agent)
    }

    pub async fn serve(self: Arc<Self>) -> Result<(), Box<dyn std::error::Error>> {
        prepare_socket_path(&self.config.socket_path)?;
        let listener = UnixListener::bind(&self.config.socket_path)?;
        fs::set_permissions(&self.config.socket_path, fs::Permissions::from_mode(0o600))?;
        let router = Router::new()
            .route("/health", get(health))
            .route("/v1/commands", post(submit_command))
            .route("/v1/status", post(get_operation_status))
            .route("/v1/resolutions", post(resolve_operation))
            .layer(axum::extract::DefaultBodyLimit::max(MAX_REQUEST_BYTES))
            .with_state(self.clone());
        tracing::info!(
            socket = %self.config.socket_path.display(),
            tenant_id = %self.config.tenant_id,
            resource_id = %self.config.resource_id,
            device_epoch = %self.config.device_epoch,
            "Linux Device Agent listening"
        );
        axum::serve(listener, router)
            .with_graceful_shutdown(shutdown_signal())
            .await?;
        let _ = fs::remove_file(&self.config.socket_path);
        Ok(())
    }

    async fn submit(&self, request: DeviceCommandRequest) -> AgentResult<DeviceOperationStatus> {
        self.verify_command_signature(&request.envelope)?;
        self.validate_envelope(&request.envelope, false)?;
        let intent_bytes = serde_json::to_vec(&request.intent).map_err(|_| {
            AgentError::new(
                StatusCode::BAD_REQUEST,
                "invalid_intent",
                "intent cannot be serialized",
            )
        })?;
        let intent_digest = digest_hex(&intent_bytes);
        if intent_digest != request.envelope.intent_digest {
            return Err(AgentError::new(
                StatusCode::BAD_REQUEST,
                "intent_digest_mismatch",
                "intent content does not match the signed intent digest",
            ));
        }

        let _guard = self.mutation_lock.lock().await;
        let operation_id = request.envelope.operation_id.to_string();
        if let Some(existing) = self.load_operation(&operation_id).await? {
            self.ensure_same_operation(&existing, &request)?;
            if existing.status == "accepted" {
                return self.execute_accepted(existing).await;
            }
            return stored_status(existing);
        }

        // Expiry limits first acceptance. A retry of an already accepted
        // operation above remains queryable after the original window closes.
        self.validate_envelope(&request.envelope, true)?;
        self.validate_intent(&request.intent, &request.envelope.phase)?;
        self.ensure_runtime_ready().await?;
        let state: FenceStateRow = sqlx::query_as(
            "SELECT highest_accepted_generation,active_operation_id FROM resource_fence_state \
             WHERE tenant_id=?1 AND resource_id=?2",
        )
        .bind(self.config.tenant_id.to_string())
        .bind(self.config.resource_id.to_string())
        .fetch_one(&self.pool)
        .await
        .map_err(|error| {
            AgentError::internal(format!("could not read Resource fence state: {error}"))
        })?;

        let compensates_operation_id = request
            .envelope
            .compensates_operation_id
            .map(|value| value.to_string());
        let retries_operation_id = request
            .envelope
            .retries_operation_id
            .map(|value| value.to_string());
        if request.envelope.phase == "rollback" {
            let prior: Option<CompensatedOperation> = sqlx::query_as(
                "SELECT tenant_id,resource_id,ownership_generation,plan_digest,phase,status \
                 FROM device_operations WHERE operation_id=?1",
            )
            .bind(compensates_operation_id.as_deref().unwrap_or_default())
            .fetch_optional(&self.pool)
            .await
            .map_err(|error| {
                AgentError::internal(format!("could not inspect Rollback target: {error}"))
            })?;
            let Some(prior) = prior else {
                return Err(AgentError::conflict(
                    "rollback_target_missing",
                    "Rollback must reference a previously accepted Apply operation",
                ));
            };
            if prior.tenant_id != self.config.tenant_id.to_string()
                || prior.resource_id != self.config.resource_id.to_string()
                || prior.phase != "apply"
                || prior.status != "succeeded"
                || prior.plan_digest != request.envelope.plan_digest
                || prior.ownership_generation >= request.envelope.ownership_generation
            {
                return Err(AgentError::conflict(
                    "rollback_target_mismatch",
                    "Rollback target must be a completed, human-reconciled or normally succeeded Apply for this Resource and Plan at a lower generation",
                ));
            }
        }
        if let Some(retries_operation_id) = retries_operation_id.as_deref() {
            if request.envelope.phase != "apply"
                || request.envelope.compensates_operation_id.is_some()
                || retries_operation_id == operation_id
            {
                return Err(AgentError::new(
                    StatusCode::BAD_REQUEST,
                    "invalid_retry_link",
                    "a replay link is valid only for a new Apply operation",
                ));
            }
            let prior: Option<ReplayedOperation> = sqlx::query_as(
                "SELECT operation.tenant_id,operation.resource_id,operation.device_identity,operation.device_epoch, \
                        operation.ownership_generation, \
                        operation.plan_digest,operation.intent_digest,operation.phase,operation.status, \
                        resolution.decision AS resolution_decision \
                 FROM device_operations operation \
                 JOIN device_operation_resolutions resolution ON resolution.operation_id=operation.operation_id \
                 WHERE operation.operation_id=?1",
            )
            .bind(retries_operation_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(|error| {
                AgentError::internal(format!("could not inspect replay source operation: {error}"))
            })?;
            let Some(prior) = prior else {
                return Err(AgentError::conflict(
                    "replay_source_missing",
                    "replay must link to an operation explicitly resolved as not applied",
                ));
            };
            if prior.tenant_id != self.config.tenant_id.to_string()
                || prior.resource_id != self.config.resource_id.to_string()
                || prior.device_identity != self.config.device_identity.to_string()
                || prior.device_epoch != self.config.device_epoch.to_string()
                || prior.phase != "apply"
                || prior.status != "failed"
                || prior.resolution_decision != "confirmed_not_applied"
                || prior.plan_digest != request.envelope.plan_digest
                || prior.intent_digest != request.envelope.intent_digest
                || prior.ownership_generation >= request.envelope.ownership_generation
            {
                return Err(AgentError::conflict(
                    "replay_source_mismatch",
                    "replay source must be a confirmed-not-applied Apply for this Resource, Plan and intent at a lower generation",
                ));
            }
        }

        if request.envelope.ownership_generation < state.highest_accepted_generation {
            return Err(AgentError::conflict(
                "stale_fence",
                "request generation is lower than the highest durably accepted Resource generation",
            ));
        }
        if request.envelope.ownership_generation == state.highest_accepted_generation {
            return Err(AgentError::conflict(
                "generation_conflict",
                "this generation is already reserved for a different operation identity",
            ));
        }
        if let Some(active_operation_id) = state.active_operation_id.as_deref() {
            return Err(AgentError::conflict(
                "resource_blocked",
                format!("Resource is blocked by unresolved operation {active_operation_id}"),
            ));
        }

        let mut transaction = self.pool.begin().await.map_err(|error| {
            AgentError::internal(format!(
                "could not begin command acceptance transaction: {error}"
            ))
        })?;
        let accepted_at = timestamp();
        sqlx::query(
            "INSERT INTO device_operations \
             (operation_id,operation_run_id,step_id,tenant_id,resource_id,device_identity,device_epoch, \
              actor_principal_id,ownership_generation,plan_digest,intent_digest,phase,intent_json,compensates_operation_id, \
              retries_operation_id,request_signature,status,accepted_at) \
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,'accepted',?17)",
        )
        .bind(&operation_id)
        .bind(request.envelope.operation_run_id.to_string())
        .bind(request.envelope.step_id.to_string())
        .bind(request.envelope.tenant_id.to_string())
        .bind(request.envelope.resource_id.to_string())
        .bind(request.envelope.device_identity.to_string())
        .bind(request.envelope.device_epoch.to_string())
        .bind(request.envelope.actor_principal_id.to_string())
        .bind(request.envelope.ownership_generation)
        .bind(&request.envelope.plan_digest)
        .bind(&request.envelope.intent_digest)
        .bind(&request.envelope.phase)
        .bind(serde_json::to_string(&request.intent).map_err(|_| AgentError::internal("could not persist command intent"))?)
        .bind(request.envelope.compensates_operation_id.map(|value| value.to_string()))
        .bind(request.envelope.retries_operation_id.map(|value| value.to_string()))
        .bind(&request.envelope.request_signature)
        .bind(&accepted_at)
        .execute(&mut *transaction)
        .await
        .map_err(|error| AgentError::internal(format!("could not persist accepted command: {error}")))?;
        let updated = sqlx::query(
            "UPDATE resource_fence_state SET highest_accepted_generation=?3,active_operation_id=?4, \
             active_intent_digest=?5,updated_at=?6 \
             WHERE tenant_id=?1 AND resource_id=?2 AND highest_accepted_generation=?7 AND active_operation_id IS NULL",
        )
        .bind(self.config.tenant_id.to_string())
        .bind(self.config.resource_id.to_string())
        .bind(request.envelope.ownership_generation)
        .bind(&operation_id)
        .bind(&request.envelope.intent_digest)
        .bind(&accepted_at)
        .bind(state.highest_accepted_generation)
        .execute(&mut *transaction)
        .await
        .map_err(|error| AgentError::internal(format!("could not advance Resource fence: {error}")))?;
        if updated.rows_affected() != 1 {
            return Err(AgentError::conflict(
                "fence_state_changed",
                "Resource fence state changed during command acceptance",
            ));
        }
        transaction.commit().await.map_err(|error| {
            AgentError::internal(format!("could not commit accepted command: {error}"))
        })?;

        device_agent_test_checkpoint("after-accept", request.envelope.operation_id).await?;

        let accepted = self
            .load_operation(&operation_id)
            .await?
            .ok_or_else(|| AgentError::internal("accepted command record disappeared"))?;
        self.execute_accepted(accepted).await
    }

    async fn resume_accepted_operations(&self) -> AgentResult<()> {
        let pending: Vec<StoredOperation> = sqlx::query_as(
            "SELECT operation_id,operation_run_id,step_id,tenant_id,resource_id,device_identity,device_epoch, \
             actor_principal_id,ownership_generation,plan_digest,intent_digest,phase,intent_json,compensates_operation_id,retries_operation_id, \
             request_signature,status,accepted_at,started_at,completed_at,result_digest,result_summary \
             FROM device_operations WHERE status='accepted' ORDER BY ownership_generation,accepted_at",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(|error| AgentError::internal(format!("could not recover accepted Agent commands: {error}")))?;
        for operation in pending {
            let operation_id = operation.operation_id.clone();
            if let Err(error) = self.execute_accepted(operation).await {
                tracing::warn!(
                    operation_id = %operation_id,
                    error = %error,
                    "accepted Device Agent command remains fenced pending safe recovery"
                );
            }
        }
        Ok(())
    }

    async fn execute_accepted(
        &self,
        operation: StoredOperation,
    ) -> AgentResult<DeviceOperationStatus> {
        let intent: Value = serde_json::from_str(&operation.intent_json)
            .map_err(|_| AgentError::internal("persisted command intent is invalid"))?;
        if digest_hex(
            &serde_json::to_vec(&intent)
                .map_err(|_| AgentError::internal("could not verify persisted command intent"))?,
        ) != operation.intent_digest
        {
            return Err(AgentError::conflict(
                "persisted_intent_corrupt",
                "stored command intent does not match its immutable digest",
            ));
        }
        if let Err(error) = self.validate_intent(&intent, &operation.phase) {
            self.fail_accepted_before_dispatch(&operation.operation_id, &error.message)
                .await?;
            let failed = self
                .load_operation(&operation.operation_id)
                .await?
                .ok_or_else(|| AgentError::internal("rejected command record disappeared"))?;
            return stored_status(failed);
        }
        let commands = match self.validated_commands(&intent, &operation.phase).await {
            Ok(arguments) => arguments,
            Err(error) => {
                self.fail_accepted_before_dispatch(&operation.operation_id, &error.message)
                    .await?;
                let failed = self
                    .load_operation(&operation.operation_id)
                    .await?
                    .ok_or_else(|| AgentError::internal("rejected command record disappeared"))?;
                return stored_status(failed);
            }
        };

        let fence: FenceStateRow = sqlx::query_as(
            "SELECT highest_accepted_generation,active_operation_id FROM resource_fence_state \
             WHERE tenant_id=?1 AND resource_id=?2",
        )
        .bind(&operation.tenant_id)
        .bind(&operation.resource_id)
        .fetch_one(&self.pool)
        .await
        .map_err(|error| {
            AgentError::internal(format!("could not verify dispatch fence: {error}"))
        })?;
        if fence.highest_accepted_generation != operation.ownership_generation
            || fence.active_operation_id.as_deref() != Some(operation.operation_id.as_str())
        {
            return Err(AgentError::conflict(
                "dispatch_fence_mismatch",
                "accepted command no longer owns the current durable Resource fence",
            ));
        }

        let started_at = timestamp();
        let updated = sqlx::query(
            "UPDATE device_operations SET status='running',started_at=COALESCE(started_at,?2) \
             WHERE operation_id=?1 AND status='accepted'",
        )
        .bind(&operation.operation_id)
        .bind(&started_at)
        .execute(&self.pool)
        .await
        .map_err(|error| {
            AgentError::internal(format!(
                "could not persist command dispatch boundary: {error}"
            ))
        })?;
        if updated.rows_affected() != 1 {
            let current = self
                .load_operation(&operation.operation_id)
                .await?
                .ok_or_else(|| {
                    AgentError::internal("command record disappeared before dispatch")
                })?;
            return stored_status(current);
        }

        // Persisting `running` before the child process starts intentionally
        // creates a conservative restart boundary. If the Agent dies at any
        // point after this transaction, the operation is recovered as unknown.
        if let Err(error) = self.ensure_runtime_ready().await {
            self.complete_without_dispatch(
                &operation.operation_id,
                "failed",
                error.message.clone(),
            )
            .await?;
            return Err(error);
        }
        if commands.is_empty()
            && intent.get("action").and_then(Value::as_str) != Some("set_bridge_port_membership")
        {
            return Err(AgentError::internal(
                "validated device command sequence is empty",
            ));
        }
        let mut output_bytes = Vec::new();
        let mut status = "succeeded";
        let mut summary = "device command sequence completed successfully".to_owned();
        for (index, arguments) in commands.iter().enumerate() {
            let binary = if arguments.first().is_some_and(|value| value == "bridge") {
                &self.config.bridge_binary
            } else {
                &self.config.ip_binary
            };
            let argv = arguments
                .iter()
                .skip(1)
                .map(String::as_str)
                .collect::<Vec<_>>();
            let mut command = Command::new(binary);
            command
                .args(argv)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true);
            let parent_pid = std::process::id() as libc::pid_t;
            // SAFETY: The child-side closure uses only async-signal-safe libc calls.
            // PR_SET_PDEATHSIG makes iproute2 exit if this Agent is killed abruptly;
            // getppid closes the fork-to-prctl race.
            unsafe {
                command.pre_exec(move || {
                    if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0 {
                        return Err(io::Error::last_os_error());
                    }
                    if libc::getppid() != parent_pid {
                        return Err(io::Error::new(
                            io::ErrorKind::BrokenPipe,
                            "Device Agent exited before the command could start",
                        ));
                    }
                    Ok(())
                });
            }
            match timeout(COMMAND_TIMEOUT, command.output()).await {
                Ok(Ok(output)) if output.status.success() => {
                    output_bytes.extend_from_slice(&output.stdout);
                    output_bytes.extend_from_slice(&output.stderr);
                }
                Ok(Ok(output)) => {
                    output_bytes.extend_from_slice(&output.stdout);
                    output_bytes.extend_from_slice(&output.stderr);
                    status = "unknown";
                    summary = format!(
                        "device command {} of {} exited with status {}; the command sequence may be partially applied and requires reconciliation",
                        index + 1,
                        commands.len(),
                        output
                            .status
                            .code()
                            .map_or_else(|| "signal".to_owned(), |code| code.to_string())
                    );
                    break;
                }
                Ok(Err(error)) => {
                    status = if index == 0 { "failed" } else { "unknown" };
                    summary = format!(
                        "device command {} of {} could not be started: {}{}",
                        index + 1,
                        commands.len(),
                        bounded(&error.to_string()),
                        if index == 0 {
                            String::new()
                        } else {
                            ". Earlier commands succeeded, so the configuration may be partially applied and requires reconciliation".into()
                        }
                    );
                    break;
                }
                Err(_) => {
                    status = "unknown";
                    summary = format!(
                        "device command {} of {} timed out; the command sequence may be partially applied and requires reconciliation",
                        index + 1,
                        commands.len()
                    );
                    break;
                }
            }
        }
        if status == "succeeded"
            && intent.get("action").and_then(Value::as_str) == Some("set_bridge_port_membership")
            && let Err(error) = self.verify_bridge_port_membership(&intent).await
        {
            status = "unknown";
            summary = format!(
                "Bridge Port membership or VLAN restoration read-back failed after command execution. The Resource remains fenced for Indeterminate Recovery: {}",
                bounded(&error.message)
            );
        }
        let result_digest =
            (status == "succeeded" || !output_bytes.is_empty()).then(|| digest_hex(&output_bytes));
        self.persist_completion(
            &operation.operation_id,
            status,
            &summary,
            result_digest.as_deref(),
        )
        .await?;
        let current = self
            .load_operation(&operation.operation_id)
            .await?
            .ok_or_else(|| AgentError::internal("completed command record disappeared"))?;
        stored_status(current)
    }

    async fn fail_accepted_before_dispatch(
        &self,
        operation_id: &str,
        summary: &str,
    ) -> AgentResult<()> {
        let completed_at = timestamp();
        let mut transaction = self.pool.begin().await.map_err(|error| {
            AgentError::internal(format!(
                "could not begin pre-dispatch rejection transaction: {error}"
            ))
        })?;
        let updated = sqlx::query(
            "UPDATE device_operations SET status='failed',completed_at=?2,result_summary=?3 \
             WHERE operation_id=?1 AND status='accepted'",
        )
        .bind(operation_id)
        .bind(&completed_at)
        .bind(bounded(summary))
        .execute(&mut *transaction)
        .await
        .map_err(|error| {
            AgentError::internal(format!("could not persist pre-dispatch rejection: {error}"))
        })?;
        if updated.rows_affected() != 1 {
            return Err(AgentError::conflict(
                "operation_state_changed",
                "command was no longer accepted when its pre-dispatch rejection was recorded",
            ));
        }
        let released = sqlx::query(
            "UPDATE resource_fence_state SET active_operation_id=NULL,active_intent_digest=NULL,updated_at=?3 \
             WHERE tenant_id=?1 AND resource_id=?2 AND active_operation_id=?4",
        )
        .bind(self.config.tenant_id.to_string())
        .bind(self.config.resource_id.to_string())
        .bind(&completed_at)
        .bind(operation_id)
        .execute(&mut *transaction)
        .await
        .map_err(|error| AgentError::internal(format!("could not release pre-dispatch Resource fence: {error}")))?;
        if released.rows_affected() != 1 {
            return Err(AgentError::conflict(
                "resource_fence_mismatch",
                "rejected command did not own the active Resource fence",
            ));
        }
        transaction.commit().await.map_err(|error| {
            AgentError::internal(format!("could not commit pre-dispatch rejection: {error}"))
        })?;
        Ok(())
    }

    async fn complete_without_dispatch(
        &self,
        operation_id: &str,
        status: &str,
        summary: String,
    ) -> AgentResult<()> {
        self.persist_completion(operation_id, status, &summary, None)
            .await
    }

    async fn persist_completion(
        &self,
        operation_id: &str,
        status: &str,
        summary: &str,
        result_digest: Option<&str>,
    ) -> AgentResult<()> {
        let completed_at = timestamp();
        let mut transaction = self.pool.begin().await.map_err(|error| {
            AgentError::internal(format!(
                "could not begin command completion transaction: {error}"
            ))
        })?;
        let updated = sqlx::query(
            "UPDATE device_operations SET status=?2,completed_at=?3,result_digest=?4,result_summary=?5 \
             WHERE operation_id=?1 AND status='running'",
        )
        .bind(operation_id)
        .bind(status)
        .bind(&completed_at)
        .bind(result_digest)
        .bind(bounded(summary))
        .execute(&mut *transaction)
        .await
        .map_err(|error| AgentError::internal(format!("could not persist command outcome: {error}")))?;
        if updated.rows_affected() != 1 {
            return Err(AgentError::internal(
                "command outcome was not persisted because its state changed",
            ));
        }
        if status != "unknown" {
            let released = sqlx::query(
                "UPDATE resource_fence_state SET active_operation_id=NULL,active_intent_digest=NULL,updated_at=?3 \
                 WHERE tenant_id=?1 AND resource_id=?2 AND active_operation_id=?4",
            )
            .bind(self.config.tenant_id.to_string())
            .bind(self.config.resource_id.to_string())
            .bind(&completed_at)
            .bind(operation_id)
            .execute(&mut *transaction)
            .await
            .map_err(|error| AgentError::internal(format!("could not release terminal Resource fence: {error}")))?;
            if released.rows_affected() != 1 {
                return Err(AgentError::conflict(
                    "resource_fence_mismatch",
                    "terminal operation did not own the active Resource fence",
                ));
            }
        }
        transaction.commit().await.map_err(|error| {
            AgentError::internal(format!("could not commit command outcome: {error}"))
        })?;
        Ok(())
    }

    async fn get_status(&self, request: DeviceStatusRequest) -> AgentResult<DeviceOperationStatus> {
        self.verify_status_signature(&request)?;
        self.validate_device_binding(
            request.tenant_id,
            request.resource_id,
            request.device_identity,
            request.device_epoch,
        )?;
        let operation = self
            .load_operation(&request.operation_id.to_string())
            .await?
            .ok_or_else(|| {
                AgentError::new(
                    StatusCode::NOT_FOUND,
                    "operation_not_found",
                    "operation ID is not known to this Agent",
                )
            })?;
        if operation.tenant_id != request.tenant_id.to_string()
            || operation.resource_id != request.resource_id.to_string()
            || operation.device_epoch != request.device_epoch.to_string()
        {
            return Err(AgentError::new(
                StatusCode::NOT_FOUND,
                "operation_not_found",
                "operation ID is not known to this Resource enrollment",
            ));
        }
        stored_status(operation)
    }

    async fn resolve(
        &self,
        request: DeviceResolutionRequest,
    ) -> AgentResult<DeviceOperationStatus> {
        self.verify_resolution_signature(&request)?;
        self.validate_resolution_request(&request)?;
        let _guard = self.mutation_lock.lock().await;
        let operation_id = request.operation_id.to_string();
        let operation = self.load_operation(&operation_id).await?.ok_or_else(|| {
            AgentError::new(
                StatusCode::NOT_FOUND,
                "operation_not_found",
                "operation ID is not known to this Agent",
            )
        })?;

        if operation.tenant_id != request.tenant_id.to_string()
            || operation.resource_id != request.resource_id.to_string()
            || operation.device_epoch != request.device_epoch.to_string()
        {
            return Err(AgentError::new(
                StatusCode::NOT_FOUND,
                "operation_not_found",
                "operation ID is not known to this Resource enrollment",
            ));
        }

        let mut resolve_known_not_applied = false;
        if operation.status != "unknown" {
            let existing_signature: Option<String> = sqlx::query_scalar(
                "SELECT request_signature FROM device_operation_resolutions WHERE operation_id=?1",
            )
            .bind(&operation_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(|error| {
                AgentError::internal(format!("could not inspect prior resolution: {error}"))
            })?;
            let existing_semantics: Option<String> = sqlx::query_scalar(
                "SELECT actor_principal_id || char(31) || decision || char(31) || rationale || char(31) || evidence_digest \
                 FROM device_operation_resolutions WHERE operation_id=?1",
            )
            .bind(&operation_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(|error| {
                AgentError::internal(format!("could not inspect prior resolution details: {error}"))
            })?;
            let requested_semantics = format!(
                "{}\u{001f}{}\u{001f}{}\u{001f}{}",
                request.actor_principal_id,
                request.decision,
                request.rationale.trim(),
                request.evidence_digest
            );
            if existing_signature.as_deref() == Some(request.request_signature.as_str())
                || existing_semantics.as_deref() == Some(requested_semantics.as_str())
            {
                return stored_status(operation);
            }
            resolve_known_not_applied = operation.status == "failed"
                && request.decision == "confirmed_not_applied"
                && existing_signature.is_none();
            if !resolve_known_not_applied {
                return Err(AgentError::conflict(
                    "operation_not_unresolved",
                    "only an unresolved operation or a command rejected before dispatch can receive this reconciliation decision",
                ));
            }
        }
        let next_status = match request.decision.as_str() {
            "confirmed_succeeded" => "succeeded",
            "confirmed_not_applied" => "failed",
            _ => unreachable!("resolution decision was validated"),
        };
        let resolved_at = timestamp();
        let mut transaction = self.pool.begin().await.map_err(|error| {
            AgentError::internal(format!("could not begin resolution transaction: {error}"))
        })?;
        sqlx::query(
            "INSERT INTO device_operation_resolutions \
             (resolution_id,operation_id,tenant_id,resource_id,device_epoch,actor_principal_id, \
              decision,rationale,evidence_digest,request_signature,resolved_at) \
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
        )
        .bind(request.resolution_id.to_string())
        .bind(&operation_id)
        .bind(request.tenant_id.to_string())
        .bind(request.resource_id.to_string())
        .bind(request.device_epoch.to_string())
        .bind(request.actor_principal_id.to_string())
        .bind(&request.decision)
        .bind(request.rationale.trim())
        .bind(&request.evidence_digest)
        .bind(&request.request_signature)
        .bind(&resolved_at)
        .execute(&mut *transaction)
        .await
        .map_err(|error| {
            AgentError::internal(format!("could not persist reconciliation record: {error}"))
        })?;
        if !resolve_known_not_applied {
            let operation_update = sqlx::query(
                "UPDATE device_operations SET status=?2,completed_at=?3,result_digest=?4,result_summary=?5 \
                 WHERE operation_id=?1 AND status='unknown'",
            )
            .bind(&operation_id)
            .bind(next_status)
            .bind(&resolved_at)
            .bind(&request.evidence_digest)
            .bind(if next_status == "succeeded" {
                "human reconciliation confirmed the Apply outcome"
            } else {
                "human reconciliation confirmed the command was not applied"
            })
            .execute(&mut *transaction)
            .await
            .map_err(|error| AgentError::internal(format!("could not update reconciled operation: {error}")))?;
            if operation_update.rows_affected() != 1 {
                return Err(AgentError::conflict(
                    "operation_state_changed",
                    "operation state changed while reconciliation was being committed",
                ));
            }
        }
        if !resolve_known_not_applied {
            let fence_update = sqlx::query(
                "UPDATE resource_fence_state SET active_operation_id=NULL,active_intent_digest=NULL,updated_at=?3 \
                 WHERE tenant_id=?1 AND resource_id=?2 AND active_operation_id=?4 \
                   AND highest_accepted_generation=?5",
            )
            .bind(self.config.tenant_id.to_string())
            .bind(self.config.resource_id.to_string())
            .bind(&resolved_at)
            .bind(&operation_id)
            .bind(operation.ownership_generation)
            .execute(&mut *transaction)
            .await
            .map_err(|error| AgentError::internal(format!("could not release reconciled Resource fence: {error}")))?;
            if fence_update.rows_affected() != 1 {
                return Err(AgentError::conflict(
                    "resource_fence_mismatch",
                    "unresolved operation no longer owns the Resource fence",
                ));
            }
        }
        transaction.commit().await.map_err(|error| {
            AgentError::internal(format!(
                "could not commit reconciliation transaction: {error}"
            ))
        })?;
        let resolved = self
            .load_operation(&operation_id)
            .await?
            .ok_or_else(|| AgentError::internal("resolved operation record disappeared"))?;
        stored_status(resolved)
    }

    fn verify_command_signature(&self, envelope: &DeviceCommandEnvelope) -> AgentResult<()> {
        let payload = envelope.signing_payload()?;
        let signature = hex_decode(&envelope.request_signature).ok_or_else(|| {
            AgentError::new(
                StatusCode::UNAUTHORIZED,
                "invalid_signature",
                "request signature is invalid",
            )
        })?;
        let key = hmac::Key::new(hmac::HMAC_SHA256, &self.shared_key);
        hmac::verify(&key, &payload, &signature).map_err(|_| {
            AgentError::new(
                StatusCode::UNAUTHORIZED,
                "invalid_signature",
                "request signature is invalid",
            )
        })
    }

    fn verify_status_signature(&self, request: &DeviceStatusRequest) -> AgentResult<()> {
        let payload = request.signing_payload()?;
        let signature = hex_decode(&request.request_signature).ok_or_else(|| {
            AgentError::new(
                StatusCode::UNAUTHORIZED,
                "invalid_signature",
                "request signature is invalid",
            )
        })?;
        let key = hmac::Key::new(hmac::HMAC_SHA256, &self.shared_key);
        hmac::verify(&key, &payload, &signature).map_err(|_| {
            AgentError::new(
                StatusCode::UNAUTHORIZED,
                "invalid_signature",
                "request signature is invalid",
            )
        })
    }

    fn verify_resolution_signature(&self, request: &DeviceResolutionRequest) -> AgentResult<()> {
        let payload = request.signing_payload()?;
        let signature = hex_decode(&request.request_signature).ok_or_else(|| {
            AgentError::new(
                StatusCode::UNAUTHORIZED,
                "invalid_signature",
                "request signature is invalid",
            )
        })?;
        let key = hmac::Key::new(hmac::HMAC_SHA256, &self.shared_key);
        hmac::verify(&key, &payload, &signature).map_err(|_| {
            AgentError::new(
                StatusCode::UNAUTHORIZED,
                "invalid_signature",
                "request signature is invalid",
            )
        })
    }

    fn validate_resolution_request(&self, request: &DeviceResolutionRequest) -> AgentResult<()> {
        if request.schema_version != 1
            || request.resolution_id.is_nil()
            || request.actor_principal_id.is_nil()
            || !matches!(
                request.decision.as_str(),
                "confirmed_succeeded" | "confirmed_not_applied"
            )
            || request.rationale.trim().is_empty()
            || request.rationale.chars().count() > 1000
            || !valid_digest(&request.evidence_digest)
        {
            return Err(AgentError::new(
                StatusCode::BAD_REQUEST,
                "invalid_resolution",
                "resolution requires a supported decision, actor, rationale, and evidence digest",
            ));
        }
        self.validate_device_binding(
            request.tenant_id,
            request.resource_id,
            request.device_identity,
            request.device_epoch,
        )?;
        let now = Utc::now();
        if request.expires_at <= request.issued_at
            || request.expires_at - request.issued_at > MAX_ENVELOPE_LIFETIME
            || request.issued_at > now + CLOCK_SKEW
            || request.expires_at <= now
        {
            return Err(AgentError::new(
                StatusCode::UNAUTHORIZED,
                "resolution_expired",
                "resolution request is outside its signed acceptance window",
            ));
        }
        Ok(())
    }

    fn validate_envelope(
        &self,
        envelope: &DeviceCommandEnvelope,
        check_time: bool,
    ) -> AgentResult<()> {
        if envelope.schema_version != 1
            || envelope.ownership_generation <= 0
            || !valid_digest(&envelope.plan_digest)
            || !valid_digest(&envelope.intent_digest)
            || envelope.operation_id.is_nil()
            || envelope.operation_run_id.is_nil()
            || envelope.step_id.is_nil()
            || envelope.actor_principal_id.is_nil()
            || !matches!(envelope.phase.as_str(), "apply" | "rollback")
        {
            return Err(AgentError::new(
                StatusCode::BAD_REQUEST,
                "invalid_envelope",
                "command envelope contains an unsupported version or invalid identity / generation / digest",
            ));
        }
        if (envelope.phase == "rollback") != envelope.compensates_operation_id.is_some() {
            return Err(AgentError::new(
                StatusCode::BAD_REQUEST,
                "invalid_envelope",
                "Rollback must identify the Apply operation it compensates",
            ));
        }
        if envelope.retries_operation_id.is_some()
            && (envelope.phase != "apply" || envelope.compensates_operation_id.is_some())
        {
            return Err(AgentError::new(
                StatusCode::BAD_REQUEST,
                "invalid_retry_link",
                "replay link is valid only for an Apply command",
            ));
        }
        self.validate_device_binding(
            envelope.tenant_id,
            envelope.resource_id,
            envelope.device_identity,
            envelope.device_epoch,
        )?;
        if check_time {
            let now = Utc::now();
            if envelope.expires_at <= envelope.issued_at
                || envelope.expires_at - envelope.issued_at > MAX_ENVELOPE_LIFETIME
                || envelope.issued_at > now + CLOCK_SKEW
                || envelope.expires_at <= now
            {
                return Err(AgentError::new(
                    StatusCode::UNAUTHORIZED,
                    "command_expired",
                    "command is outside its signed acceptance window",
                ));
            }
        }
        Ok(())
    }

    fn validate_device_binding(
        &self,
        tenant_id: Uuid,
        resource_id: Uuid,
        device_identity: Uuid,
        device_epoch: Uuid,
    ) -> AgentResult<()> {
        if tenant_id != self.config.tenant_id
            || resource_id != self.config.resource_id
            || device_identity != self.config.device_identity
            || device_epoch != self.config.device_epoch
        {
            return Err(AgentError::new(
                StatusCode::FORBIDDEN,
                "device_binding_mismatch",
                "command does not match this Agent's enrolled tenant, Resource, device identity, and epoch",
            ));
        }
        Ok(())
    }

    fn ensure_same_operation(
        &self,
        existing: &StoredOperation,
        request: &DeviceCommandRequest,
    ) -> AgentResult<()> {
        let envelope = &request.envelope;
        let same = existing.operation_run_id == envelope.operation_run_id.to_string()
            && existing.step_id == envelope.step_id.to_string()
            && existing.tenant_id == envelope.tenant_id.to_string()
            && existing.resource_id == envelope.resource_id.to_string()
            && existing.device_identity == envelope.device_identity.to_string()
            && existing.device_epoch == envelope.device_epoch.to_string()
            && existing.actor_principal_id == envelope.actor_principal_id.to_string()
            && existing.ownership_generation == envelope.ownership_generation
            && existing.plan_digest == envelope.plan_digest
            && existing.intent_digest == envelope.intent_digest
            && existing.phase == envelope.phase
            && existing.compensates_operation_id
                == envelope
                    .compensates_operation_id
                    .map(|value| value.to_string())
            && existing.retries_operation_id
                == envelope.retries_operation_id.map(|value| value.to_string())
            && existing.request_signature == envelope.request_signature
            && existing.intent_json == serde_json::to_string(&request.intent).unwrap_or_default();
        if !same {
            return Err(AgentError::conflict(
                "operation_identity_conflict",
                "an existing operation ID was reused with different immutable command content",
            ));
        }
        Ok(())
    }

    fn validate_intent(&self, intent: &Value, phase: &str) -> AgentResult<()> {
        let object = intent.as_object().ok_or_else(|| {
            AgentError::new(
                StatusCode::BAD_REQUEST,
                "invalid_intent",
                "command intent must be a JSON object",
            )
        })?;
        if object.keys().any(|key| {
            matches!(
                key.as_str(),
                "credential" | "password" | "token" | "secret" | "private_key"
            )
        }) {
            return Err(AgentError::new(
                StatusCode::BAD_REQUEST,
                "secret_in_intent",
                "credentials and secret values cannot be included in a durable command intent",
            ));
        }
        let interface = object
            .get("interface")
            .and_then(Value::as_str)
            .filter(|value| valid_interface_name(value))
            .ok_or_else(|| {
                AgentError::new(
                    StatusCode::BAD_REQUEST,
                    "invalid_interface",
                    "a valid interface is required",
                )
            })?;
        if !self
            .config
            .allowed_interfaces
            .iter()
            .any(|allowed| allowed == interface)
        {
            return Err(AgentError::new(
                StatusCode::FORBIDDEN,
                "interface_out_of_scope",
                "interface is outside this Agent enrollment's configured mutation scope",
            ));
        }
        let action = object
            .get("action")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                AgentError::new(
                    StatusCode::BAD_REQUEST,
                    "invalid_action",
                    "an explicit supported action is required",
                )
            })?;
        let allowed_keys: &[&str] = match action {
            "set_mtu" => &["action", "interface", "mtu"],
            "set_link_state" => &["action", "interface", "state"],
            "add_address" => &["action", "interface", "address", "scope", "label"],
            "remove_address" => &["action", "interface", "address"],
            "add_bridge_vlan" | "remove_bridge_vlan" => &["action", "interface", "vlan_id"],
            "set_bridge_vlan_filtering" => &["action", "interface", "enabled"],
            "set_bridge_port_membership" => &[
                "action",
                "interface",
                "bridge_interface",
                "present",
                "restore_vlans",
            ],
            "set_bridge_vlan_membership" => &[
                "action",
                "interface",
                "bridge_interface",
                "vlan_id",
                "present",
                "tagged",
                "pvid",
                "previous_pvid_vlan_id",
            ],
            _ => {
                return Err(AgentError::new(
                    StatusCode::BAD_REQUEST,
                    "unsupported_action",
                    "Linux Device Agent does not support this mutation action",
                ));
            }
        };
        let required_keys: &[&str] = match action {
            "set_mtu" => &["action", "interface", "mtu"],
            "set_link_state" => &["action", "interface", "state"],
            "add_address" => &["action", "interface", "address", "scope"],
            "remove_address" => &["action", "interface", "address"],
            "add_bridge_vlan" | "remove_bridge_vlan" => &["action", "interface", "vlan_id"],
            "set_bridge_vlan_filtering" => &["action", "interface", "enabled"],
            "set_bridge_port_membership" => &["action", "interface", "bridge_interface", "present"],
            "set_bridge_vlan_membership" => &[
                "action",
                "interface",
                "bridge_interface",
                "vlan_id",
                "present",
                "tagged",
                "pvid",
            ],
            _ => &[],
        };
        if object
            .keys()
            .any(|key| !allowed_keys.contains(&key.as_str()))
            || required_keys.iter().any(|key| !object.contains_key(*key))
        {
            return Err(AgentError::new(
                StatusCode::BAD_REQUEST,
                "invalid_intent_shape",
                "command intent contains missing or unsupported fields for its action",
            ));
        }
        match action {
            "set_mtu" => {
                if !object
                    .get("mtu")
                    .and_then(Value::as_u64)
                    .is_some_and(|value| (576..=65_535).contains(&value))
                {
                    return Err(AgentError::new(
                        StatusCode::BAD_REQUEST,
                        "invalid_mtu",
                        "mtu must be between 576 and 65535",
                    ));
                }
            }
            "set_link_state" => {
                if !object
                    .get("state")
                    .and_then(Value::as_str)
                    .is_some_and(|value| matches!(value, "up" | "down"))
                {
                    return Err(AgentError::new(
                        StatusCode::BAD_REQUEST,
                        "invalid_link_state",
                        "state must be up or down",
                    ));
                }
            }
            "add_address" | "remove_address" => {
                let cidr = validate_ip_cidr(object.get("address"))?;
                let (address, prefix) = cidr.split_once('/').expect("validated CIDR");
                let parsed = address.parse::<std::net::IpAddr>().expect("validated IP");
                let prefix = prefix.parse::<u8>().expect("validated prefix");
                let invalid = match parsed {
                    std::net::IpAddr::V4(ip) => {
                        let raw = u32::from(ip);
                        let endpoints = if prefix <= 30 {
                            let mask = if prefix == 0 {
                                0
                            } else {
                                u32::MAX << (32 - prefix)
                            };
                            let network = raw & mask;
                            raw == network || raw == (network | !mask)
                        } else {
                            false
                        };
                        ip.is_unspecified()
                            || ip.is_loopback()
                            || ip.is_multicast()
                            || ip.is_broadcast()
                            || ip.octets()[0] == 0
                            || ip.octets()[0] >= 240
                            || endpoints
                    }
                    std::net::IpAddr::V6(ip) => {
                        let segments = ip.segments();
                        ip.is_unspecified()
                            || ip.is_loopback()
                            || ip.is_multicast()
                            || (segments[0] & 0xffc0) == 0xfec0
                            || (segments[..5].iter().all(|segment| *segment == 0)
                                && matches!(segments[5], 0 | 0xffff))
                    }
                };
                if invalid {
                    return Err(AgentError::new(
                        StatusCode::BAD_REQUEST,
                        "unsupported_address_scope",
                        "unspecified, loopback, broadcast, and multicast addresses cannot be mutated",
                    ));
                }
                if let Some(scope) = object.get("scope")
                    && (action != "add_address"
                        || !scope.as_str().is_some_and(|value| {
                            matches!(value, "global" | "link" | "host" | "site" | "nowhere")
                        }))
                {
                    return Err(AgentError::new(
                        StatusCode::BAD_REQUEST,
                        "invalid_address_scope",
                        "address scope is invalid for this action",
                    ));
                }
                if action == "add_address" {
                    let scope = object.get("scope").and_then(Value::as_str);
                    let link_local = match parsed {
                        std::net::IpAddr::V4(ip) => ip.is_link_local(),
                        std::net::IpAddr::V6(ip) => (ip.segments()[0] & 0xffc0) == 0xfe80,
                    };
                    if scope != Some(if link_local { "link" } else { "global" }) {
                        return Err(AgentError::new(
                            StatusCode::BAD_REQUEST,
                            "address_scope_mismatch",
                            "Add requires an IPAM-derived scope matching the address family and address scope",
                        ));
                    }
                }
                if let Some(label) = object.get("label")
                    && (action != "add_address"
                        || !label.as_str().is_some_and(|value| {
                            !value.is_empty()
                                && value.len() <= 15
                                && value.bytes().all(|byte| {
                                    byte.is_ascii_alphanumeric() || b"_.:-".contains(&byte)
                                })
                        }))
                {
                    return Err(AgentError::new(
                        StatusCode::BAD_REQUEST,
                        "invalid_address_label",
                        "address label is invalid for this action",
                    ));
                }
            }
            "add_bridge_vlan" | "remove_bridge_vlan" => {
                if !object
                    .get("vlan_id")
                    .and_then(Value::as_u64)
                    .is_some_and(|value| (1..=4094).contains(&value))
                {
                    return Err(AgentError::new(
                        StatusCode::BAD_REQUEST,
                        "invalid_vlan",
                        "vlan_id must be between 1 and 4094",
                    ));
                }
            }
            "set_bridge_vlan_filtering" => {
                if object.get("enabled").and_then(Value::as_bool).is_none() {
                    return Err(AgentError::new(
                        StatusCode::BAD_REQUEST,
                        "invalid_vlan_filtering",
                        "enabled must be a boolean",
                    ));
                }
            }
            "set_bridge_port_membership" => {
                let bridge_interface = object
                    .get("bridge_interface")
                    .and_then(Value::as_str)
                    .filter(|value| valid_interface_name(value) && *value != interface)
                    .ok_or_else(|| {
                        AgentError::new(
                            StatusCode::BAD_REQUEST,
                            "invalid_bridge_interface",
                            "bridge_interface must be a different valid Linux interface name",
                        )
                    })?;
                if !self
                    .config
                    .allowed_interfaces
                    .iter()
                    .any(|allowed| allowed == bridge_interface)
                {
                    return Err(AgentError::new(
                        StatusCode::FORBIDDEN,
                        "bridge_interface_out_of_scope",
                        "bridge_interface is outside this Agent enrollment's configured mutation scope",
                    ));
                }
                if object.get("present").and_then(Value::as_bool).is_none() {
                    return Err(AgentError::new(
                        StatusCode::BAD_REQUEST,
                        "invalid_bridge_port_membership",
                        "present must be a boolean",
                    ));
                }
                if let Some(restore_vlans) = object.get("restore_vlans") {
                    if phase != "rollback" {
                        return Err(AgentError::new(
                            StatusCode::BAD_REQUEST,
                            "restore_vlans_phase_invalid",
                            "restore_vlans is permitted only during Rollback",
                        ));
                    }
                    validate_bridge_port_restore_vlans(restore_vlans)?;
                    if object.get("present").and_then(Value::as_bool) != Some(true)
                        && restore_vlans
                            .as_array()
                            .is_some_and(|entries| !entries.is_empty())
                    {
                        return Err(AgentError::new(
                            StatusCode::BAD_REQUEST,
                            "restore_vlans_without_bridge",
                            "VLAN memberships can be restored only while restoring Bridge membership",
                        ));
                    }
                }
            }
            "set_bridge_vlan_membership" => {
                let bridge_interface = object
                    .get("bridge_interface")
                    .and_then(Value::as_str)
                    .filter(|value| valid_interface_name(value) && *value != interface)
                    .ok_or_else(|| {
                        AgentError::new(
                            StatusCode::BAD_REQUEST,
                            "invalid_bridge_interface",
                            "bridge_interface must be a different valid Linux interface name",
                        )
                    })?;
                if !self
                    .config
                    .allowed_interfaces
                    .iter()
                    .any(|allowed| allowed == bridge_interface)
                {
                    return Err(AgentError::new(
                        StatusCode::FORBIDDEN,
                        "bridge_interface_out_of_scope",
                        "bridge_interface is outside this Agent enrollment's configured mutation scope",
                    ));
                }
                if !object
                    .get("vlan_id")
                    .and_then(Value::as_u64)
                    .is_some_and(|value| (1..=4094).contains(&value))
                {
                    return Err(AgentError::new(
                        StatusCode::BAD_REQUEST,
                        "invalid_vlan",
                        "vlan_id must be between 1 and 4094",
                    ));
                }
                let present = object.get("present").and_then(Value::as_bool);
                let tagged = object.get("tagged").and_then(Value::as_bool);
                let pvid = object.get("pvid").and_then(Value::as_bool);
                if present.is_none() || tagged.is_none() || pvid.is_none() {
                    return Err(AgentError::new(
                        StatusCode::BAD_REQUEST,
                        "invalid_vlan_membership_flags",
                        "present, tagged, and pvid must be booleans",
                    ));
                }
                let (present, tagged, pvid) = (present.unwrap(), tagged.unwrap(), pvid.unwrap());
                if (pvid && tagged) || (!tagged && !present) {
                    return Err(AgentError::new(
                        StatusCode::BAD_REQUEST,
                        "invalid_vlan_membership_flags",
                        "PVID must be untagged, and an absent membership cannot carry VLAN flags",
                    ));
                }
                if let Some(previous_pvid) = object.get("previous_pvid_vlan_id")
                    && (phase != "rollback"
                        || !previous_pvid
                            .as_u64()
                            .is_some_and(|value| (1..=4094).contains(&value)))
                {
                    return Err(AgentError::new(
                        StatusCode::BAD_REQUEST,
                        "invalid_previous_pvid",
                        "previous_pvid_vlan_id is permitted only on Rollback and must be a VLAN ID between 1 and 4094",
                    ));
                }
            }
            _ => unreachable!("supported command actions are validated above"),
        }
        Ok(())
    }

    async fn validated_commands(
        &self,
        intent: &Value,
        phase: &str,
    ) -> AgentResult<Vec<Vec<String>>> {
        self.validate_intent(intent, phase)?;
        let action = intent
            .get("action")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let interface = intent
            .get("interface")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if matches!(action, "add_address" | "remove_address") {
            self.validate_address_mutation_precondition(intent, interface)
                .await?;
        }
        let args = match action {
            "set_mtu" => vec![
                "ip".into(),
                "link".into(),
                "set".into(),
                "dev".into(),
                interface.into(),
                "mtu".into(),
                intent["mtu"].as_u64().unwrap_or_default().to_string(),
            ],
            "set_link_state" => vec![
                "ip".into(),
                "link".into(),
                "set".into(),
                "dev".into(),
                interface.into(),
                intent["state"].as_str().unwrap_or_default().into(),
            ],
            "add_address" | "remove_address" => {
                let verb = if action == "add_address" {
                    "add"
                } else {
                    "del"
                };
                let mut command = vec![
                    "ip".into(),
                    "address".into(),
                    verb.into(),
                    validate_ip_cidr(intent.get("address"))?,
                    "dev".into(),
                    interface.into(),
                ];
                if let Some(scope) = intent.get("scope").and_then(Value::as_str) {
                    command.extend(["scope".into(), scope.into()]);
                }
                if let Some(label) = intent.get("label").and_then(Value::as_str) {
                    command.extend(["label".into(), label.into()]);
                }
                command
            }
            "add_bridge_vlan" | "remove_bridge_vlan" => {
                let vlan_action = if action == "add_bridge_vlan" {
                    "add"
                } else {
                    "del"
                };
                vec![
                    "bridge".into(),
                    "vlan".into(),
                    vlan_action.into(),
                    "dev".into(),
                    interface.into(),
                    "vid".into(),
                    intent["vlan_id"].as_u64().unwrap_or_default().to_string(),
                ]
            }
            "set_bridge_vlan_filtering" => {
                let links = self
                    .read_json(
                        &self.config.ip_binary,
                        &["-j", "-d", "link", "show", "dev", interface],
                    )
                    .await?;
                let is_bridge = links.as_array().is_some_and(|items| {
                    items.iter().any(|item| {
                        item.pointer("/linkinfo/info_kind").and_then(Value::as_str)
                            == Some("bridge")
                    })
                });
                if !is_bridge {
                    return Err(AgentError::new(
                        StatusCode::BAD_REQUEST,
                        "not_a_bridge",
                        "set_bridge_vlan_filtering requires an existing Bridge interface",
                    ));
                }
                vec![
                    "ip".into(),
                    "link".into(),
                    "set".into(),
                    "dev".into(),
                    interface.into(),
                    "type".into(),
                    "bridge".into(),
                    "vlan_filtering".into(),
                    if intent["enabled"].as_bool().unwrap_or(false) {
                        "1".into()
                    } else {
                        "0".into()
                    },
                ]
            }
            "set_bridge_port_membership" => {
                return self.bridge_port_membership_commands(intent, phase).await;
            }
            "set_bridge_vlan_membership" => {
                let bridge_interface = intent["bridge_interface"].as_str().unwrap_or_default();
                let bridge = self
                    .read_json(
                        &self.config.ip_binary,
                        &["-j", "-d", "link", "show", "dev", bridge_interface],
                    )
                    .await?;
                let bridge_is_vlan_filtering = bridge.as_array().is_some_and(|items| {
                    items.iter().any(|item| {
                        item.pointer("/linkinfo/info_kind").and_then(Value::as_str)
                            == Some("bridge")
                            && item.pointer("/linkinfo/info_data/vlan_filtering").and_then(
                                |value| {
                                    value
                                        .as_bool()
                                        .or_else(|| value.as_u64().map(|enabled| enabled != 0))
                                },
                            ) == Some(true)
                    })
                });
                if !bridge_is_vlan_filtering {
                    return Err(AgentError::new(
                        StatusCode::BAD_REQUEST,
                        "not_a_vlan_filtering_bridge",
                        "bridge_interface must be an existing VLAN-filtering Bridge",
                    ));
                }
                let port = self
                    .read_json(
                        &self.config.ip_binary,
                        &["-j", "-d", "link", "show", "dev", interface],
                    )
                    .await?;
                let port_is_member = port.as_array().is_some_and(|items| {
                    items.iter().any(|item| {
                        item.get("master").and_then(Value::as_str) == Some(bridge_interface)
                    })
                });
                if !port_is_member {
                    return Err(AgentError::new(
                        StatusCode::BAD_REQUEST,
                        "bridge_port_mismatch",
                        "interface must currently be a member of bridge_interface",
                    ));
                }
                let present = intent["present"].as_bool().unwrap_or(false);
                let tagged = intent["tagged"].as_bool().unwrap_or(true);
                let pvid = intent["pvid"].as_bool().unwrap_or(false);
                let mut args = vec![
                    "vlan".into(),
                    if present { "add".into() } else { "del".into() },
                    "dev".into(),
                    interface.into(),
                    "vid".into(),
                    intent["vlan_id"].as_u64().unwrap_or_default().to_string(),
                ];
                if present && !tagged {
                    args.push("untagged".into());
                }
                if present && pvid {
                    args.push("pvid".into());
                }
                args.insert(0, "bridge".into());
                args
            }
            _ => {
                return Err(AgentError::new(
                    StatusCode::BAD_REQUEST,
                    "unsupported_action",
                    "unsupported action",
                ));
            }
        };
        let command = if action == "add_bridge_vlan"
            || action == "remove_bridge_vlan"
            || action == "set_bridge_vlan_membership"
        {
            self.config.bridge_binary.as_path()
        } else {
            self.config.ip_binary.as_path()
        };
        if !command.is_file() {
            return Err(AgentError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "command_unavailable",
                "configured iproute2 command is unavailable",
            ));
        }
        let mut commands = vec![args];
        if action == "set_bridge_vlan_membership"
            && phase == "rollback"
            && let Some(previous_pvid_command) = previous_pvid_restore_command(
                interface,
                intent["vlan_id"].as_u64().unwrap_or_default(),
                intent.get("previous_pvid_vlan_id").and_then(Value::as_u64),
            )
        {
            commands.push(previous_pvid_command);
        }
        Ok(commands)
    }

    async fn bridge_port_membership_commands(
        &self,
        intent: &Value,
        phase: &str,
    ) -> AgentResult<Vec<Vec<String>>> {
        let interface = intent["interface"].as_str().unwrap_or_default();
        let bridge_name = intent["bridge_interface"].as_str().unwrap_or_default();
        let present = intent["present"].as_bool().unwrap_or(false);
        let bridge = self
            .read_json(
                &self.config.ip_binary,
                &["-j", "-d", "link", "show", "dev", bridge_name],
            )
            .await?;
        let bridge_rows = bridge
            .as_array()
            .filter(|rows| rows.len() == 1)
            .ok_or_else(|| {
                AgentError::new(
                    StatusCode::CONFLICT,
                    "invalid_bridge_state",
                    "Bridge state is missing or ambiguous",
                )
            })?;
        if bridge_rows[0]
            .pointer("/linkinfo/info_kind")
            .and_then(Value::as_str)
            != Some("bridge")
        {
            return Err(AgentError::new(
                StatusCode::CONFLICT,
                "not_a_bridge",
                "bridge_interface must identify a Linux Bridge",
            ));
        }
        let default_pvid = bridge_rows[0]
            .pointer("/linkinfo/info_data/vlan_default_pvid")
            .and_then(Value::as_u64)
            .filter(|id| (1..=4094).contains(id));
        let port = self
            .read_json(
                &self.config.ip_binary,
                &["-j", "-d", "link", "show", "dev", interface],
            )
            .await?;
        let rows = port
            .as_array()
            .filter(|rows| rows.len() == 1)
            .ok_or_else(|| {
                AgentError::new(
                    StatusCode::CONFLICT,
                    "invalid_port_state",
                    "Port state is missing or ambiguous",
                )
            })?;
        if matches!(
            rows[0]
                .pointer("/linkinfo/info_kind")
                .and_then(Value::as_str),
            Some("bridge" | "bond" | "tunnel")
        ) {
            return Err(AgentError::new(
                StatusCode::CONFLICT,
                "invalid_port_type",
                "Port must not be a Bridge, Bond, or tunnel",
            ));
        }
        let master = rows[0].get("master").and_then(Value::as_str);
        if master.is_some_and(|current| current != bridge_name) {
            return Err(AgentError::new(
                StatusCode::CONFLICT,
                "port_already_mastered",
                "Port belongs to a different Bridge or Bond",
            ));
        }
        if phase == "apply"
            && ((present && master.is_some()) || (!present && master != Some(bridge_name)))
        {
            return Err(AgentError::new(
                StatusCode::CONFLICT,
                "port_master_mismatch",
                "current Port master does not match the approved Join or Leave precondition",
            ));
        }
        if phase != "apply" && phase != "rollback" {
            return Err(AgentError::new(
                StatusCode::BAD_REQUEST,
                "invalid_phase",
                "unsupported Bridge Port phase",
            ));
        }
        self.validate_bridge_port_l3_precondition(interface).await?;
        // Confirm that VLAN read-back is available before issuing a command.
        // Leave must be verified with an empty detached-Port VLAN list, and
        // Rollback must be able to compare the complete restored list.
        let vlan_snapshot = self
            .read_json(
                &self.config.bridge_binary,
                &["-j", "vlan", "show", "dev", interface],
            )
            .await?;
        bridge_port_vlan_entries(&vlan_snapshot, interface)?;
        let mut commands = Vec::new();
        if present {
            if master.is_none() {
                commands.push(vec![
                    "ip".into(),
                    "link".into(),
                    "set".into(),
                    "dev".into(),
                    interface.into(),
                    "master".into(),
                    bridge_name.into(),
                ]);
            }
            if let Some(restore) = intent.get("restore_vlans") {
                let desired = parse_bridge_port_restore_vlans(restore)?;
                let observed = self
                    .read_json(
                        &self.config.bridge_binary,
                        &["-j", "vlan", "show", "dev", interface],
                    )
                    .await?;
                let mut current = bridge_port_vlan_entries(&observed, interface)?;
                if master.is_none()
                    && let Some(id) = default_pvid
                    && !current.iter().any(|v| v.vlan_id == id)
                {
                    current.push(BridgePortVlan {
                        vlan_id: id,
                        tagged: false,
                        pvid: true,
                    });
                }
                for old in &current {
                    if !desired.iter().any(|new| new == old) {
                        commands.push(vec![
                            "bridge".into(),
                            "vlan".into(),
                            "del".into(),
                            "dev".into(),
                            interface.into(),
                            "vid".into(),
                            old.vlan_id.to_string(),
                        ]);
                    }
                }
                for new in &desired {
                    if !current.iter().any(|old| old == new) {
                        let mut cmd = vec![
                            "bridge".into(),
                            "vlan".into(),
                            "add".into(),
                            "dev".into(),
                            interface.into(),
                            "vid".into(),
                            new.vlan_id.to_string(),
                        ];
                        if !new.tagged {
                            cmd.push("untagged".into());
                        }
                        if new.pvid {
                            cmd.push("pvid".into());
                        }
                        commands.push(cmd);
                    }
                }
            }
        } else if master == Some(bridge_name) {
            commands.push(vec![
                "ip".into(),
                "link".into(),
                "set".into(),
                "dev".into(),
                interface.into(),
                "nomaster".into(),
            ]);
        }
        Ok(commands)
    }

    async fn validate_bridge_port_l3_precondition(&self, interface: &str) -> AgentResult<()> {
        let addresses = self
            .read_json(
                &self.config.ip_binary,
                &["-j", "address", "show", "dev", interface],
            )
            .await?;
        if !bridge_port_addresses_are_link_local(&addresses) {
            return Err(AgentError::new(
                StatusCode::CONFLICT,
                "port_has_layer3_addresses",
                "Port has a non-link-local IP address. Move or remove Layer 3 addresses before changing Bridge membership",
            ));
        }
        for args in [
            vec![
                "-4", "-j", "route", "show", "table", "all", "dev", interface,
            ],
            vec![
                "-6", "-j", "route", "show", "table", "all", "dev", interface,
            ],
        ] {
            let routes = self.read_json(&self.config.ip_binary, &args).await?;
            if !bridge_port_routes_are_link_local(&routes) {
                return Err(AgentError::new(
                    StatusCode::CONFLICT,
                    "port_has_layer3_routes",
                    "Port has a non-link-local route. Move the route before changing Bridge membership",
                ));
            }
        }
        Ok(())
    }

    async fn verify_bridge_port_membership(&self, intent: &Value) -> AgentResult<()> {
        let interface = intent["interface"].as_str().unwrap_or_default();
        let bridge = intent["bridge_interface"].as_str().unwrap_or_default();
        let present = intent["present"].as_bool().unwrap_or(false);
        let links = self
            .read_json(
                &self.config.ip_binary,
                &["-j", "-d", "link", "show", "dev", interface],
            )
            .await?;
        let rows = links
            .as_array()
            .filter(|rows| rows.len() == 1)
            .ok_or_else(|| {
                AgentError::new(
                    StatusCode::CONFLICT,
                    "invalid_port_state",
                    "Port state is missing or ambiguous",
                )
            })?;
        let master = rows[0].get("master").and_then(Value::as_str);
        if (present && master != Some(bridge)) || (!present && master.is_some()) {
            return Err(AgentError::new(
                StatusCode::CONFLICT,
                "bridge_port_verify_failed",
                "Device Agent read-back did not confirm requested Bridge Port membership",
            ));
        }
        let observed = self
            .read_json(
                &self.config.bridge_binary,
                &["-j", "vlan", "show", "dev", interface],
            )
            .await?;
        let actual_vlans = bridge_port_vlan_entries(&observed, interface)?;
        if let Some(restore) = intent.get("restore_vlans") {
            let expected = parse_bridge_port_restore_vlans(restore)?;
            if actual_vlans != expected {
                return Err(AgentError::new(
                    StatusCode::CONFLICT,
                    "bridge_port_vlan_restore_verify_failed",
                    "Device Agent read-back did not confirm exact restoration of Bridge Port VLAN memberships",
                ));
            }
        } else if !present && !actual_vlans.is_empty() {
            return Err(AgentError::new(
                StatusCode::CONFLICT,
                "bridge_port_vlan_leave_verify_failed",
                "Device Agent read-back found VLAN memberships remaining on a detached Bridge Port",
            ));
        }
        Ok(())
    }

    async fn validate_address_mutation_precondition(
        &self,
        intent: &Value,
        interface: &str,
    ) -> AgentResult<()> {
        let address = validate_ip_cidr(intent.get("address"))?;
        let (host, prefix) = address.split_once('/').expect("validated CIDR");
        let target_ip = host.parse::<std::net::IpAddr>().expect("validated address");
        let target_prefix = prefix.parse::<u8>().expect("validated prefix");
        let state = self
            .read_json(
                &self.config.ip_binary,
                &["-j", "address", "show", "dev", interface],
            )
            .await?;
        let interface_records = state
            .as_array()
            .into_iter()
            .flatten()
            .filter(|record| record.get("ifname").and_then(Value::as_str) == Some(interface))
            .flat_map(|record| {
                record
                    .get("addr_info")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
            })
            .collect::<Vec<_>>();
        let matching = interface_records
            .iter()
            .copied()
            .filter(|item| {
                let Some(local) = item.get("local").and_then(Value::as_str) else {
                    return false;
                };
                let Some(prefix_length) = item.get("prefixlen").and_then(Value::as_u64) else {
                    return false;
                };
                let Ok(observed_ip) = local.parse::<std::net::IpAddr>() else {
                    return false;
                };
                observed_ip == target_ip
                    && observed_ip.is_ipv4() == target_ip.is_ipv4()
                    && prefix_length == u64::from(target_prefix)
            })
            .collect::<Vec<_>>();
        let action = intent
            .get("action")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if action == "add_address" {
            if !matching.is_empty() {
                return Err(AgentError::new(
                    StatusCode::CONFLICT,
                    "address_already_present",
                    "the exact address is already present on this Interface, so Add was not dispatched",
                ));
            }
            return Ok(());
        }
        if matching.len() != 1 {
            return Err(AgentError::new(
                StatusCode::CONFLICT,
                "address_remove_precondition_failed",
                "Remove requires exactly one matching address on the selected Interface",
            ));
        }
        let item = matching[0];
        if ipv4_primary_removal_would_drop_secondaries(item, &interface_records) {
            return Err(AgentError::new(
                StatusCode::CONFLICT,
                "ipv4_primary_has_secondary_dependents",
                "removing this IPv4 primary would also remove secondary addresses in the same subnet",
            ));
        }
        let local = item
            .get("local")
            .and_then(Value::as_str)
            .and_then(|value| value.parse::<std::net::IpAddr>().ok());
        let expected_scope = match local {
            Some(std::net::IpAddr::V4(address)) if address.is_link_local() => "link",
            Some(std::net::IpAddr::V6(address)) if (address.segments()[0] & 0xffc0) == 0xfe80 => {
                "link"
            }
            Some(_) => "global",
            None => {
                return Err(AgentError::new(
                    StatusCode::CONFLICT,
                    "invalid_address_record",
                    "the observed address record is missing a valid local address",
                ));
            }
        };
        if item.get("scope").and_then(Value::as_str) != Some(expected_scope) {
            return Err(AgentError::new(
                StatusCode::CONFLICT,
                "unsupported_address_scope",
                "nonstandard address scopes cannot be removed by this mutation contract",
            ));
        }
        if item.get("peer").is_some() {
            return Err(AgentError::new(
                StatusCode::CONFLICT,
                "peer_address_protected",
                "point-to-point peer addresses cannot be removed by this mutation contract",
            ));
        }
        if item
            .get("protocol")
            .and_then(Value::as_str)
            .is_some_and(|protocol| !matches!(protocol, "static" | "kernel"))
        {
            return Err(AgentError::new(
                StatusCode::CONFLICT,
                "dynamic_address_protected",
                "DHCP or Router Advertisement addresses are protected from removal",
            ));
        }
        if item.get("dynamic").and_then(Value::as_bool) == Some(true)
            || item
                .get("flags")
                .and_then(Value::as_array)
                .is_some_and(|flags| {
                    flags.iter().filter_map(Value::as_str).any(|flag| {
                        matches!(
                            flag.to_ascii_lowercase().as_str(),
                            "temporary"
                                | "tentative"
                                | "dadfailed"
                                | "deprecated"
                                | "optimistic"
                                | "mngtmpaddr"
                                | "dynamic"
                                | "noprefixroute"
                                | "home"
                        )
                    })
                })
        {
            return Err(AgentError::new(
                StatusCode::CONFLICT,
                "transient_address_protected",
                "temporary, transient, or non-default route addresses cannot be removed",
            ));
        }
        if ["valid_life_time", "preferred_life_time"]
            .iter()
            .any(|field| {
                item.get(*field).is_some_and(|value| {
                    value.as_str().is_some_and(|text| text != "forever")
                        || value
                            .as_u64()
                            .is_some_and(|seconds| seconds != u64::from(u32::MAX))
                })
            })
        {
            return Err(AgentError::new(
                StatusCode::CONFLICT,
                "finite_lifetime_address_protected",
                "finite-lifetime DHCP or Router Advertisement addresses cannot be removed",
            ));
        }
        if let Some(broadcast) = item.get("broadcast").and_then(Value::as_str) {
            let local = item
                .get("local")
                .and_then(Value::as_str)
                .and_then(|value| value.parse::<std::net::Ipv4Addr>().ok());
            let prefix = item
                .get("prefixlen")
                .and_then(Value::as_u64)
                .filter(|value| *value <= 32);
            let expected = local.zip(prefix).and_then(|(local, prefix)| {
                (prefix <= 30).then(|| {
                    let raw = u32::from(local);
                    let mask = if prefix == 0 {
                        0
                    } else {
                        u32::MAX << (32 - prefix)
                    };
                    std::net::Ipv4Addr::from((raw & mask) | !mask)
                })
            });
            if expected.is_none_or(|expected| {
                broadcast.parse::<std::net::Ipv4Addr>().ok() != Some(expected)
            }) {
                return Err(AgentError::new(
                    StatusCode::CONFLICT,
                    "custom_broadcast_protected",
                    "custom IPv4 broadcast values cannot be preserved by the approved inverse command",
                ));
            }
        }
        Ok(())
    }

    async fn read_json(&self, binary: &Path, arguments: &[&str]) -> AgentResult<Value> {
        let output = timeout(
            Duration::from_secs(3),
            Command::new(binary)
                .args(arguments)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .kill_on_drop(true)
                .output(),
        )
        .await
        .map_err(|_| {
            AgentError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "device_query_timeout",
                "device state query timed out",
            )
        })?
        .map_err(|error| {
            AgentError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "device_query_failed",
                error.to_string(),
            )
        })?;
        if !output.status.success() {
            return Err(AgentError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "device_query_failed",
                "device state query was unsuccessful",
            ));
        }
        serde_json::from_slice(&output.stdout).map_err(|_| {
            AgentError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "invalid_device_state",
                "iproute2 returned invalid JSON",
            )
        })
    }

    async fn ensure_runtime_ready(&self) -> AgentResult<()> {
        let metadata = fs::metadata("/proc/self/ns/net").map_err(|error| {
            AgentError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "namespace_unavailable",
                error.to_string(),
            )
        })?;
        let link = fs::read_link("/proc/self/ns/net").map_err(|error| {
            AgentError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "namespace_unavailable",
                error.to_string(),
            )
        })?;
        if metadata.dev() != self.namespace_device
            || metadata.ino() != self.namespace_inode
            || link.to_string_lossy() != self.namespace_link
        {
            return Err(AgentError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "namespace_changed",
                "Agent network namespace changed after enrollment",
            ));
        }
        if !has_network_admin() {
            return Err(AgentError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "capability_unavailable",
                "CAP_NET_ADMIN is required by the Linux Device Agent",
            ));
        }
        match network_manager_state().await {
            NetworkManagerState::Unmanaged => Ok(()),
            NetworkManagerState::Managed => Err(AgentError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "network_manager_conflict",
                "a host network manager is active; refusing to mutate this network scope",
            )),
            NetworkManagerState::Unknown => Err(AgentError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "network_manager_unknown",
                "could not confirm that the host network scope is unmanaged",
            )),
        }
    }

    async fn load_operation(&self, operation_id: &str) -> AgentResult<Option<StoredOperation>> {
        sqlx::query_as::<_, StoredOperation>(
            "SELECT operation_id,operation_run_id,step_id,tenant_id,resource_id,device_identity,device_epoch, \
             actor_principal_id,ownership_generation,plan_digest,intent_digest,phase,intent_json,compensates_operation_id,retries_operation_id, \
             request_signature,status,accepted_at,started_at,completed_at,result_digest,result_summary \
             FROM device_operations WHERE operation_id=?1",
        )
        .bind(operation_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|error| AgentError::internal(format!("could not read Device Agent operation record: {error}")))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct BridgePortVlan {
    vlan_id: u64,
    tagged: bool,
    pvid: bool,
}

fn parse_bridge_port_restore_vlans(value: &Value) -> AgentResult<Vec<BridgePortVlan>> {
    let rows = value.as_array().ok_or_else(|| {
        AgentError::new(
            StatusCode::BAD_REQUEST,
            "invalid_restore_vlans",
            "restore_vlans must be an array",
        )
    })?;
    if rows.len() > 4094 {
        return Err(AgentError::new(
            StatusCode::BAD_REQUEST,
            "invalid_restore_vlans",
            "restore_vlans exceeds the supported VLAN count",
        ));
    }
    let mut result = Vec::with_capacity(rows.len());
    let mut ids = std::collections::BTreeSet::new();
    let mut pvids = 0;
    for row in rows {
        let object = row.as_object().ok_or_else(|| {
            AgentError::new(
                StatusCode::BAD_REQUEST,
                "invalid_restore_vlan",
                "each restore VLAN must be an object",
            )
        })?;
        if object.len() != 3
            || object
                .keys()
                .any(|key| !["vlan_id", "tagged", "pvid"].contains(&key.as_str()))
        {
            return Err(AgentError::new(
                StatusCode::BAD_REQUEST,
                "invalid_restore_vlan",
                "restore VLAN accepts only vlan_id, tagged, and pvid",
            ));
        }
        let vlan_id = row
            .get("vlan_id")
            .and_then(Value::as_u64)
            .filter(|id| (1..=4094).contains(id))
            .ok_or_else(|| {
                AgentError::new(
                    StatusCode::BAD_REQUEST,
                    "invalid_restore_vlan",
                    "vlan_id must be between 1 and 4094",
                )
            })?;
        let tagged = row.get("tagged").and_then(Value::as_bool).ok_or_else(|| {
            AgentError::new(
                StatusCode::BAD_REQUEST,
                "invalid_restore_vlan",
                "tagged must be a boolean",
            )
        })?;
        let pvid = row.get("pvid").and_then(Value::as_bool).ok_or_else(|| {
            AgentError::new(
                StatusCode::BAD_REQUEST,
                "invalid_restore_vlan",
                "pvid must be a boolean",
            )
        })?;
        if !ids.insert(vlan_id) || (pvid && tagged) {
            return Err(AgentError::new(
                StatusCode::BAD_REQUEST,
                "invalid_restore_vlan",
                "VLAN IDs must be unique and PVID must be untagged",
            ));
        }
        pvids += usize::from(pvid);
        result.push(BridgePortVlan {
            vlan_id,
            tagged,
            pvid,
        });
    }
    if pvids > 1 {
        return Err(AgentError::new(
            StatusCode::BAD_REQUEST,
            "invalid_restore_vlans",
            "at most one PVID is permitted per Bridge Port",
        ));
    }
    result.sort_by_key(|entry| entry.vlan_id);
    Ok(result)
}

fn bridge_port_vlan_entries(value: &Value, interface: &str) -> AgentResult<Vec<BridgePortVlan>> {
    let rows = value.as_array().ok_or_else(|| {
        AgentError::new(
            StatusCode::CONFLICT,
            "invalid_bridge_vlan_state",
            "Bridge VLAN read-back must be an array",
        )
    })?;
    let mut matching = rows
        .iter()
        .filter(|row| row.get("ifname").and_then(Value::as_str) == Some(interface));
    let Some(row) = matching.next() else {
        return Ok(Vec::new());
    };
    if matching.next().is_some() {
        return Err(AgentError::new(
            StatusCode::CONFLICT,
            "ambiguous_bridge_vlan_state",
            "Bridge VLAN read-back contains duplicate Port rows",
        ));
    }
    let entries = row.get("vlans").and_then(Value::as_array).ok_or_else(|| {
        AgentError::new(
            StatusCode::CONFLICT,
            "invalid_bridge_vlan_state",
            "Bridge VLAN Port row has no VLAN array",
        )
    })?;
    let mut result = Vec::with_capacity(entries.len());
    let mut ids = std::collections::BTreeSet::new();
    let mut pvids = 0;
    for entry in entries {
        let vlan_id = entry
            .get("vlan")
            .or_else(|| entry.get("vlan_id"))
            .and_then(Value::as_u64)
            .filter(|id| (1..=4094).contains(id))
            .ok_or_else(|| {
                AgentError::new(
                    StatusCode::CONFLICT,
                    "invalid_bridge_vlan_state",
                    "Bridge VLAN read-back has an invalid VLAN ID",
                )
            })?;
        let flags = match entry.get("flags") {
            None | Some(Value::Null) => &[][..],
            Some(Value::Array(flags)) => flags.as_slice(),
            _ => {
                return Err(AgentError::new(
                    StatusCode::CONFLICT,
                    "invalid_bridge_vlan_state",
                    "Bridge VLAN flags are malformed",
                ));
            }
        };
        if flags
            .iter()
            .any(|flag| !matches!(flag.as_str(), Some("PVID" | "Egress Untagged")))
        {
            return Err(AgentError::new(
                StatusCode::CONFLICT,
                "unsupported_bridge_vlan_flags",
                "Bridge VLAN read-back contains flags that cannot be preserved",
            ));
        }
        let pvid = flags.iter().any(|flag| flag.as_str() == Some("PVID"));
        let tagged = !flags
            .iter()
            .any(|flag| flag.as_str() == Some("Egress Untagged"));
        if !ids.insert(vlan_id) || (pvid && tagged) {
            return Err(AgentError::new(
                StatusCode::CONFLICT,
                "invalid_bridge_vlan_state",
                "Bridge VLAN read-back has duplicate IDs or a tagged PVID",
            ));
        }
        pvids += usize::from(pvid);
        result.push(BridgePortVlan {
            vlan_id,
            tagged,
            pvid,
        });
    }
    if pvids > 1 {
        return Err(AgentError::new(
            StatusCode::CONFLICT,
            "invalid_bridge_vlan_state",
            "Bridge VLAN read-back has multiple PVID entries",
        ));
    }
    result.sort_by_key(|entry| entry.vlan_id);
    Ok(result)
}

fn validate_bridge_port_restore_vlans(value: &Value) -> AgentResult<()> {
    parse_bridge_port_restore_vlans(value).map(|_| ())
}

fn bridge_port_addresses_are_link_local(value: &Value) -> bool {
    let Some(records) = value.as_array() else {
        return false;
    };
    records.iter().all(|record| {
        let Some(entries) = record.get("addr_info").and_then(Value::as_array) else {
            return false;
        };
        entries.iter().all(|entry| {
            let local = entry
                .get("local")
                .and_then(Value::as_str)
                .and_then(|value| value.parse::<std::net::IpAddr>().ok());
            let link_local = local.is_some_and(|address| match address {
                std::net::IpAddr::V4(address) => address.is_link_local(),
                std::net::IpAddr::V6(address) => (address.segments()[0] & 0xffc0) == 0xfe80,
            });
            link_local && entry.get("scope").and_then(Value::as_str) == Some("link")
        })
    })
}

fn bridge_port_routes_are_link_local(value: &Value) -> bool {
    let Some(routes) = value.as_array() else {
        return false;
    };
    routes.iter().all(|route| {
        if matches!(
            route.get("type").and_then(Value::as_str),
            Some("local" | "multicast")
        ) {
            return true;
        }
        let destination = route
            .get("dst")
            .and_then(Value::as_str)
            .and_then(|value| value.split('/').next())
            .and_then(|value| value.parse::<std::net::IpAddr>().ok());
        let link_local = destination.is_some_and(|address| match address {
            std::net::IpAddr::V4(address) => address.is_link_local(),
            std::net::IpAddr::V6(address) => (address.segments()[0] & 0xffc0) == 0xfe80,
        });
        link_local
            && route
                .get("scope")
                .and_then(Value::as_str)
                .is_none_or(|scope| scope == "link")
    })
}

fn previous_pvid_restore_command(
    interface: &str,
    target_vlan_id: u64,
    previous_pvid_vlan_id: Option<u64>,
) -> Option<Vec<String>> {
    let previous_pvid_vlan_id = previous_pvid_vlan_id?;
    if previous_pvid_vlan_id == target_vlan_id {
        return None;
    }
    Some(vec![
        "bridge".into(),
        "vlan".into(),
        "add".into(),
        "dev".into(),
        interface.into(),
        "vid".into(),
        previous_pvid_vlan_id.to_string(),
        "untagged".into(),
        "pvid".into(),
    ])
}

async fn submit_command(
    State(agent): State<Arc<DeviceAgent>>,
    Json(request): Json<DeviceCommandRequest>,
) -> AgentResult<Json<DeviceOperationStatus>> {
    let status = agent.submit(request).await?;
    device_agent_test_checkpoint("before-command-response", status.operation_id).await?;
    Ok(Json(status))
}

async fn get_operation_status(
    State(agent): State<Arc<DeviceAgent>>,
    Json(request): Json<DeviceStatusRequest>,
) -> AgentResult<Json<DeviceOperationStatus>> {
    agent.get_status(request).await.map(Json)
}

async fn resolve_operation(
    State(agent): State<Arc<DeviceAgent>>,
    Json(request): Json<DeviceResolutionRequest>,
) -> AgentResult<Json<DeviceOperationStatus>> {
    agent.resolve(request).await.map(Json)
}

async fn health() -> Json<Value> {
    Json(json!({"status": "ready", "component": "marron-linux-device-agent"}))
}

enum NetworkManagerState {
    Managed,
    Unmanaged,
    Unknown,
}

async fn network_manager_state() -> NetworkManagerState {
    // The dedicated namespace campaign has no network manager attached to its
    // throwaway namespace. This exception is compiled only into its opt-in
    // test binary and is refused when the process still shares PID 1's netns.
    #[cfg(feature = "device-agent-netns-tests")]
    if std::env::var("MARRON_DEVICE_AGENT_TEST_ALLOW_ISOLATED_NETNS").as_deref() == Ok("1")
        && fs::read_link("/proc/self/ns/net").ok() != fs::read_link("/proc/1/ns/net").ok()
    {
        return NetworkManagerState::Unmanaged;
    }

    if fs::read_dir("/etc/netplan").ok().is_some_and(|entries| {
        entries.flatten().any(|entry| {
            entry
                .path()
                .extension()
                .is_some_and(|extension| extension == "yaml" || extension == "yml")
        })
    }) {
        return NetworkManagerState::Managed;
    }
    let mut observed_inactive = 0;
    for service in [
        "NetworkManager",
        "systemd-networkd",
        "connman",
        "wicked",
        "networking",
    ] {
        let load_state = timeout(
            Duration::from_secs(3),
            Command::new("systemctl")
                .args(["show", "--property=LoadState", "--value", service])
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .kill_on_drop(true)
                .output(),
        )
        .await;
        let Ok(Ok(load_state)) = load_state else {
            return NetworkManagerState::Unknown;
        };
        if !load_state.status.success() {
            return NetworkManagerState::Unknown;
        }
        let load_state = String::from_utf8_lossy(&load_state.stdout)
            .trim()
            .to_owned();
        if load_state == "not-found" || load_state == "masked" {
            observed_inactive += 1;
            continue;
        }
        if load_state != "loaded" {
            return NetworkManagerState::Unknown;
        }
        let active_state = timeout(
            Duration::from_secs(3),
            Command::new("systemctl")
                .args(["is-active", service])
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .kill_on_drop(true)
                .output(),
        )
        .await;
        let Ok(Ok(output)) = active_state else {
            return NetworkManagerState::Unknown;
        };
        let status = String::from_utf8_lossy(&output.stdout).trim().to_owned();
        if status == "active" {
            return NetworkManagerState::Managed;
        }
        if status == "inactive" || status == "failed" {
            observed_inactive += 1;
        } else {
            return NetworkManagerState::Unknown;
        }
    }
    if observed_inactive == 5 {
        NetworkManagerState::Unmanaged
    } else {
        NetworkManagerState::Unknown
    }
}

async fn device_agent_test_checkpoint(name: &str, operation_id: Uuid) -> AgentResult<()> {
    #[cfg(feature = "device-agent-netns-tests")]
    {
        if std::env::var("MARRON_DEVICE_AGENT_TEST_GATE").as_deref() != Ok(name) {
            return Ok(());
        }
        let Some(directory) =
            std::env::var_os("MARRON_DEVICE_AGENT_TEST_GATE_DIR").map(PathBuf::from)
        else {
            return Err(AgentError::internal(
                "Device Agent test checkpoint has no private gate directory",
            ));
        };
        let marker = directory.join(format!("{name}-{operation_id}.entered"));
        let release = directory.join(format!("{name}-{operation_id}.release"));
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&marker)
            .map_err(|error| {
                AgentError::internal(format!("could not create Agent test checkpoint: {error}"))
            })?;
        file.write_all(operation_id.to_string().as_bytes())
            .and_then(|_| file.sync_all())
            .map_err(|error| {
                AgentError::internal(format!("could not persist Agent test checkpoint: {error}"))
            })?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
        while !release.exists() {
            if tokio::time::Instant::now() >= deadline {
                return Err(AgentError::internal(
                    "Device Agent test checkpoint timed out waiting for release",
                ));
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    #[cfg(not(feature = "device-agent-netns-tests"))]
    let _ = (name, operation_id);
    Ok(())
}

fn has_network_admin() -> bool {
    fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|contents| {
            contents.lines().find_map(|line| {
                line.strip_prefix("CapEff:")
                    .and_then(|value| u64::from_str_radix(value.trim(), 16).ok())
            })
        })
        .is_some_and(|capabilities| capabilities & (1_u64 << 12) != 0)
}

fn validate_ip_cidr(value: Option<&Value>) -> AgentResult<String> {
    let address = value.and_then(Value::as_str).ok_or_else(|| {
        AgentError::new(
            StatusCode::BAD_REQUEST,
            "invalid_address",
            "address must be a CIDR string",
        )
    })?;
    let (ip, prefix) = address.split_once('/').ok_or_else(|| {
        AgentError::new(
            StatusCode::BAD_REQUEST,
            "invalid_address",
            "address must include a CIDR prefix",
        )
    })?;
    let ip = ip.parse::<std::net::IpAddr>().map_err(|_| {
        AgentError::new(
            StatusCode::BAD_REQUEST,
            "invalid_address",
            "address must contain a valid IP address",
        )
    })?;
    let prefix = prefix.parse::<u8>().map_err(|_| {
        AgentError::new(
            StatusCode::BAD_REQUEST,
            "invalid_address",
            "address prefix is invalid",
        )
    })?;
    let maximum = if ip.is_ipv4() { 32 } else { 128 };
    if prefix > maximum {
        return Err(AgentError::new(
            StatusCode::BAD_REQUEST,
            "invalid_address",
            "address prefix is outside its valid range",
        ));
    }
    Ok(format!("{ip}/{prefix}"))
}

/// Linux IPv4 removes secondary addresses in a subnet when its primary is
/// deleted and `promote_secondaries` is disabled. Reject that primary removal
/// when the same Interface currently has dependent secondary addresses.
pub(crate) fn ipv4_primary_removal_would_drop_secondaries(
    target_record: &Value,
    interface_records: &[&Value],
) -> bool {
    let Some(target_address) = target_record
        .get("local")
        .and_then(Value::as_str)
        .and_then(|value| value.parse::<std::net::Ipv4Addr>().ok())
    else {
        return false;
    };
    let Some(target_prefix) = target_record
        .get("prefixlen")
        .and_then(Value::as_u64)
        .filter(|prefix| *prefix <= 32)
    else {
        return false;
    };
    if target_record.get("secondary").and_then(Value::as_bool) == Some(true) {
        return false;
    }

    let mask = if target_prefix == 0 {
        0
    } else {
        u32::MAX << (32 - target_prefix)
    };
    let target_network = u32::from(target_address) & mask;

    interface_records.iter().any(|record| {
        if record.get("secondary").and_then(Value::as_bool) != Some(true) {
            return false;
        }
        let Some(address) = record
            .get("local")
            .and_then(Value::as_str)
            .and_then(|value| value.parse::<std::net::Ipv4Addr>().ok())
        else {
            return false;
        };
        let Some(prefix) = record
            .get("prefixlen")
            .and_then(Value::as_u64)
            .filter(|prefix| *prefix <= 32)
        else {
            return false;
        };
        if prefix != target_prefix || address == target_address {
            return false;
        }
        (u32::from(address) & mask) == target_network
    })
}

fn valid_interface_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 15
        && value != "."
        && value != ".."
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.' | b':'))
}

fn sqlite_options(path: &Path, create_if_missing: bool) -> SqliteConnectOptions {
    SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(create_if_missing)
        .journal_mode(SqliteJournalMode::Wal)
        .synchronous(SqliteSynchronous::Full)
        .foreign_keys(true)
        .busy_timeout(Duration::from_secs(5))
}

fn ensure_private_parent(path: &Path) -> Result<(), String> {
    let parent = path
        .parent()
        .ok_or_else(|| "Agent state path must have a parent directory".to_owned())?;
    if !parent.exists() {
        fs::create_dir_all(parent)
            .map_err(|error| format!("could not create Agent state directory: {error}"))?;
        fs::set_permissions(parent, fs::Permissions::from_mode(0o700))
            .map_err(|error| format!("could not protect Agent state directory: {error}"))?;
    }
    let metadata = fs::metadata(parent)
        .map_err(|error| format!("could not inspect Agent state directory: {error}"))?;
    if !metadata.is_dir() || metadata.permissions().mode() & 0o077 != 0 {
        return Err("Agent state directory must be a directory with mode 0700 or stricter".into());
    }
    Ok(())
}

fn ensure_private_file(path: &Path) -> Result<(), String> {
    let metadata = fs::symlink_metadata(path)
        .map_err(|error| format!("Agent state database is unavailable: {error}"))?;
    if !metadata.file_type().is_file() || metadata.permissions().mode() & 0o077 != 0 {
        return Err(
            "Agent state database must be a regular file with mode 0600 or stricter".into(),
        );
    }
    Ok(())
}

fn load_shared_key(path: &Path) -> Result<Vec<u8>, String> {
    let mut file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)
        .map_err(|error| format!("Device Agent shared key is unavailable: {error}"))?;
    let metadata = file
        .metadata()
        .map_err(|error| format!("could not inspect Device Agent shared key: {error}"))?;
    if !metadata.file_type().is_file() || metadata.permissions().mode() & 0o077 != 0 {
        return Err(
            "Device Agent shared key must be a regular file with mode 0600 or stricter".into(),
        );
    }
    if !(32..=64).contains(&(metadata.len() as usize)) {
        return Err("Device Agent shared key must contain 32 to 64 random bytes".into());
    }
    let mut key = Vec::with_capacity(metadata.len() as usize);
    file.read_to_end(&mut key)
        .map_err(|error| format!("could not read Device Agent shared key: {error}"))?;
    if !(32..=64).contains(&key.len()) {
        return Err("Device Agent shared key must contain 32 to 64 random bytes".into());
    }
    Ok(key)
}

fn acquire_instance_lock(database_path: &Path) -> io::Result<File> {
    let mut lock_path = database_path.as_os_str().to_os_string();
    lock_path.push(".lock");
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(PathBuf::from(lock_path))?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.permissions().mode() & 0o077 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "Agent instance lock must be a regular file with mode 0600 or stricter",
        ));
    }
    // SAFETY: `file` owns a valid descriptor and remains stored on DeviceAgent
    // for the process lifetime. The advisory lock is released by the kernel
    // when this process exits, including an abrupt exit.
    let result = unsafe {
        libc::flock(
            std::os::fd::AsRawFd::as_raw_fd(&file),
            libc::LOCK_EX | libc::LOCK_NB,
        )
    };
    if result != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(file)
}

fn prepare_socket_path(path: &Path) -> io::Result<()> {
    ensure_private_parent(path)
        .map_err(|error| io::Error::new(io::ErrorKind::PermissionDenied, error))?;
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_socket() => {
            if StdUnixStream::connect(path).is_ok() {
                return Err(io::Error::new(
                    io::ErrorKind::AddrInUse,
                    "another Device Agent is already listening on the configured socket",
                ));
            }
            fs::remove_file(path)?;
        }
        Ok(_) => {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "refusing to replace a non-socket Agent path",
            ));
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    Ok(())
}

fn required_uuid(name: &str) -> Result<Uuid, String> {
    std::env::var(name)
        .map_err(|_| format!("{name} is required"))?
        .parse()
        .map_err(|_| format!("{name} must be a UUID"))
}

fn required_path(name: &str) -> Result<PathBuf, String> {
    std::env::var_os(name)
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .ok_or_else(|| format!("{name} must be set to an absolute path"))
}

fn timestamp() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn bounded(value: &str) -> String {
    let mut result = String::new();
    for character in value.chars() {
        if result.len() + character.len_utf8() > MAX_RESULT_SUMMARY_BYTES {
            break;
        }
        result.push(character);
    }
    result
}

fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

fn digest_hex(value: &[u8]) -> String {
    hex_encode(digest::digest(&digest::SHA256, value).as_ref())
}

fn hex_encode(value: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(value.len() * 2);
    for byte in value {
        encoded.push(HEX[(byte >> 4) as usize] as char);
        encoded.push(HEX[(byte & 0x0f) as usize] as char);
    }
    encoded
}

fn hex_decode(value: &str) -> Option<Vec<u8>> {
    if !value.len().is_multiple_of(2) || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    value
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| {
            let high = (pair[0] as char).to_digit(16)? as u8;
            let low = (pair[1] as char).to_digit(16)? as u8;
            Some((high << 4) | low)
        })
        .collect()
}

fn stored_status(operation: StoredOperation) -> AgentResult<DeviceOperationStatus> {
    Ok(DeviceOperationStatus {
        operation_id: Uuid::parse_str(&operation.operation_id)
            .map_err(|_| AgentError::internal("stored operation ID is invalid"))?,
        operation_run_id: Uuid::parse_str(&operation.operation_run_id)
            .map_err(|_| AgentError::internal("stored Run ID is invalid"))?,
        step_id: Uuid::parse_str(&operation.step_id)
            .map_err(|_| AgentError::internal("stored step ID is invalid"))?,
        tenant_id: Uuid::parse_str(&operation.tenant_id)
            .map_err(|_| AgentError::internal("stored tenant ID is invalid"))?,
        resource_id: Uuid::parse_str(&operation.resource_id)
            .map_err(|_| AgentError::internal("stored Resource ID is invalid"))?,
        device_epoch: Uuid::parse_str(&operation.device_epoch)
            .map_err(|_| AgentError::internal("stored device epoch is invalid"))?,
        actor_principal_id: Uuid::parse_str(&operation.actor_principal_id)
            .map_err(|_| AgentError::internal("stored actor Principal ID is invalid"))?,
        ownership_generation: operation.ownership_generation,
        plan_digest: operation.plan_digest,
        intent_digest: operation.intent_digest,
        phase: operation.phase,
        status: operation.status,
        compensates_operation_id: operation
            .compensates_operation_id
            .map(|value| Uuid::parse_str(&value))
            .transpose()
            .map_err(|_| AgentError::internal("stored compensation operation ID is invalid"))?,
        retries_operation_id: operation
            .retries_operation_id
            .map(|value| Uuid::parse_str(&value))
            .transpose()
            .map_err(|_| AgentError::internal("stored replay operation ID is invalid"))?,
        accepted_at: operation.accepted_at,
        started_at: operation.started_at,
        completed_at: operation.completed_at,
        result_digest: operation.result_digest,
        result_summary: operation.result_summary,
    })
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut signal) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            signal.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

#[cfg(test)]
mod bridge_vlan_command_tests {
    use super::previous_pvid_restore_command;

    #[test]
    fn rollback_restores_a_different_previous_pvid_after_target_membership() {
        assert_eq!(
            previous_pvid_restore_command("eth0", 20, Some(1)),
            Some(vec![
                "bridge".to_owned(),
                "vlan".to_owned(),
                "add".to_owned(),
                "dev".to_owned(),
                "eth0".to_owned(),
                "vid".to_owned(),
                "1".to_owned(),
                "untagged".to_owned(),
                "pvid".to_owned(),
            ])
        );
        assert_eq!(previous_pvid_restore_command("eth0", 20, Some(20)), None);
        assert_eq!(previous_pvid_restore_command("eth0", 20, None), None);
    }
}

#[cfg(test)]
mod bridge_port_restore_tests {
    use super::{
        bridge_port_addresses_are_link_local, bridge_port_routes_are_link_local,
        bridge_port_vlan_entries, parse_bridge_port_restore_vlans,
    };
    use serde_json::json;

    #[test]
    fn restore_vlan_schema_is_strict_and_order_independent() {
        let parsed = parse_bridge_port_restore_vlans(&json!([
            {"vlan_id":20,"tagged":true,"pvid":false},
            {"vlan_id":10,"tagged":false,"pvid":true}
        ]))
        .unwrap();
        assert_eq!(parsed[0].vlan_id, 10);
        assert_eq!(parsed[1].vlan_id, 20);
        assert!(
            parse_bridge_port_restore_vlans(&json!([
                {"vlan_id":10,"tagged":true,"pvid":true}
            ]))
            .is_err()
        );
        assert!(
            parse_bridge_port_restore_vlans(&json!([
                {"vlan_id":10,"tagged":false,"pvid":true},
                {"vlan_id":20,"tagged":false,"pvid":true}
            ]))
            .is_err()
        );
        assert!(
            parse_bridge_port_restore_vlans(&json!([
                {"vlan_id":10,"tagged":false,"pvid":false,"unexpected":true}
            ]))
            .is_err()
        );
    }

    #[test]
    fn bridge_vlan_readback_requires_unique_and_preservable_entries() {
        let parsed = bridge_port_vlan_entries(
            &json!([{"ifname":"eth0","vlans":[
                {"vlan":10,"flags":["PVID","Egress Untagged"]},
                {"vlan":20,"flags":[]}
            ]}]),
            "eth0",
        )
        .unwrap();
        assert_eq!(
            parsed,
            parse_bridge_port_restore_vlans(&json!([
                {"vlan_id":10,"tagged":false,"pvid":true},
                {"vlan_id":20,"tagged":true,"pvid":false}
            ]))
            .unwrap()
        );
        assert!(
            bridge_port_vlan_entries(
                &json!([{"ifname":"eth0","vlans":[{"vlan":10,"flags":["MASTER"]}]}]),
                "eth0",
            )
            .is_err()
        );
    }

    #[test]
    fn precondition_helpers_reject_non_link_local_layer3_state() {
        assert!(bridge_port_addresses_are_link_local(&json!([
            {"ifname":"eth0","addr_info":[{"local":"169.254.1.2","scope":"link"}]}
        ])));
        assert!(!bridge_port_addresses_are_link_local(&json!([
            {"ifname":"eth0","addr_info":[{"local":"2001:db8::10","scope":"global"}]}
        ])));
        assert!(bridge_port_routes_are_link_local(&json!([
            {"dst":"fe80::/64","scope":"link"},
            {"dst":"fe80::/64"},
            {"type":"local","dst":"fe80::1","table":"local"},
            {"type":"multicast","dst":"ff00::/8","table":"local"}
        ])));
        assert!(!bridge_port_routes_are_link_local(&json!([
            {"dst":"default","gateway":"2001:db8::1"}
        ])));
    }
}
