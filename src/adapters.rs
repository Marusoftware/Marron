//! Device adapter contract and built-in execution backends.
//!
//! Adapters report their own capabilities. Callers must check the requested
//! capability before invoking an operation and must provide an explicit
//! authorization for every configuration change.

use std::{
    collections::{BTreeSet, HashMap},
    fs::OpenOptions,
    io::Write,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, RwLock},
    time::Duration,
};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{process::Command, time::timeout};
use uuid::Uuid;
use zeroize::Zeroizing;

const COMMAND_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_COMMAND_OUTPUT: usize = 2 * 1024 * 1024;

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(transparent)]
pub struct CapabilitySet(pub BTreeSet<String>);

impl CapabilitySet {
    pub fn new(values: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self(values.into_iter().map(Into::into).collect())
    }

    pub fn contains(&self, capability: &str) -> bool {
        self.0.contains(capability)
    }

    pub fn contains_all<'a>(&self, capabilities: impl IntoIterator<Item = &'a str>) -> bool {
        capabilities.into_iter().all(|item| self.contains(item))
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct AdapterError {
    pub code: String,
    pub message: String,
    pub retryable: bool,
}

impl AdapterError {
    pub fn new(code: &str, message: impl Into<String>, retryable: bool) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            retryable,
        }
    }

    fn unsupported(operation: &str) -> Self {
        Self::new(
            "unsupported_operation",
            format!("adapter does not support {operation}"),
            false,
        )
    }
}

#[derive(Debug)]
pub struct AdapterRequest {
    pub tenant_id: Uuid,
    pub resource_id: Uuid,
    pub requested_capabilities: CapabilitySet,
    pub protocols: Vec<String>,
    pub target: Value,
    pub credential: Option<crate::vault::SecretValue>,
}

#[derive(Clone, Debug, Serialize)]
pub struct AdapterEvent {
    pub occurred_at: chrono::DateTime<chrono::Utc>,
    pub data: Value,
}

pub type AdapterEventStream = tokio::sync::mpsc::Receiver<Result<AdapterEvent, AdapterError>>;

#[derive(Clone, Debug, Serialize)]
pub struct AdapterResult {
    pub data: Value,
    pub metadata: Value,
}

impl AdapterResult {
    pub fn new(data: Value) -> Self {
        Self {
            data,
            metadata: Value::Object(Default::default()),
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ApplyAuthorization {
    pub approved: bool,
    pub change_allowed: bool,
}

#[async_trait]
pub trait DeviceAdapter: Send + Sync {
    fn id(&self) -> &'static str;

    async fn get_capabilities(&self) -> CapabilitySet;

    async fn discover(&self, _request: &AdapterRequest) -> Result<AdapterResult, AdapterError> {
        Err(AdapterError::unsupported("discover"))
    }

    async fn get_state(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError> {
        self.discover(request).await
    }

    async fn plan(&self, _request: &AdapterRequest) -> Result<AdapterResult, AdapterError> {
        Err(AdapterError::unsupported("plan"))
    }

    async fn apply(
        &self,
        _request: &AdapterRequest,
        _authorization: ApplyAuthorization,
    ) -> Result<AdapterResult, AdapterError> {
        Err(AdapterError::unsupported("apply"))
    }

    async fn verify(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError> {
        self.get_state(request).await
    }

    async fn backup_config(
        &self,
        _request: &AdapterRequest,
    ) -> Result<AdapterResult, AdapterError> {
        Err(AdapterError::unsupported("backup_config"))
    }

    async fn rollback(
        &self,
        _request: &AdapterRequest,
        _backup: &Value,
        _authorization: ApplyAuthorization,
    ) -> Result<AdapterResult, AdapterError> {
        Err(AdapterError::unsupported("rollback"))
    }

    async fn subscribe(
        &self,
        _request: &AdapterRequest,
    ) -> Result<AdapterEventStream, AdapterError> {
        Err(AdapterError::unsupported("subscribe"))
    }
}

#[derive(Clone, Default)]
pub struct AdapterRegistry {
    adapters: Arc<RwLock<HashMap<String, Arc<dyn DeviceAdapter>>>>,
}

impl AdapterRegistry {
    pub fn register(&self, adapter: Arc<dyn DeviceAdapter>) {
        self.adapters
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(adapter.id().to_owned(), adapter);
    }

    pub fn get(&self, adapter_id: &str) -> Option<Arc<dyn DeviceAdapter>> {
        self.adapters
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(adapter_id)
            .cloned()
    }

    pub fn list(&self) -> Vec<Arc<dyn DeviceAdapter>> {
        let mut adapters = self
            .adapters
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .cloned()
            .collect::<Vec<_>>();
        adapters.sort_by_key(|adapter| adapter.id());
        adapters
    }
}

pub fn default_registry() -> AdapterRegistry {
    let registry = AdapterRegistry::default();
    registry.register(Arc::new(LinuxNativeAdapter::default()));
    registry.register(Arc::new(AnsibleRunner::from_env()));
    registry
}

pub async fn adapter_capabilities(
    registry: &AdapterRegistry,
    adapter_id: &str,
) -> Result<CapabilitySet, AdapterError> {
    let adapter = registry.get(adapter_id).ok_or_else(|| {
        AdapterError::new("adapter_not_found", "adapter is not registered", false)
    })?;
    Ok(adapter.get_capabilities().await)
}

pub async fn require_capability(
    adapter: &dyn DeviceAdapter,
    capability: &str,
) -> Result<(), AdapterError> {
    if adapter.get_capabilities().await.contains(capability) {
        Ok(())
    } else {
        Err(AdapterError::new(
            "capability_unavailable",
            format!("adapter '{}' does not provide '{capability}'", adapter.id()),
            false,
        ))
    }
}

#[derive(Clone)]
pub struct LinuxNativeAdapter {
    ip_binary: PathBuf,
    bridge_binary: PathBuf,
    #[cfg(test)]
    test_network_admin: bool,
    #[cfg(test)]
    test_unmanaged: bool,
}

impl Default for LinuxNativeAdapter {
    fn default() -> Self {
        Self {
            ip_binary: PathBuf::from("ip"),
            bridge_binary: PathBuf::from("bridge"),
            #[cfg(test)]
            test_network_admin: false,
            #[cfg(test)]
            test_unmanaged: false,
        }
    }
}

impl LinuxNativeAdapter {
    pub fn new(ip_binary: impl Into<PathBuf>, bridge_binary: impl Into<PathBuf>) -> Self {
        Self {
            ip_binary: ip_binary.into(),
            bridge_binary: bridge_binary.into(),
            #[cfg(test)]
            test_network_admin: false,
            #[cfg(test)]
            test_unmanaged: false,
        }
    }

    #[cfg(test)]
    fn enable_isolated_test_changes(&mut self) {
        self.test_network_admin = true;
        self.test_unmanaged = true;
    }

    fn has_network_admin(&self) -> bool {
        #[cfg(test)]
        if self.test_network_admin {
            return true;
        }
        network_admin_capability()
    }

    async fn ip_json(&self, arguments: &[&str]) -> Result<Value, AdapterError> {
        let output = run_command(&self.ip_binary, arguments, COMMAND_TIMEOUT).await?;
        serde_json::from_slice(&output.stdout).map_err(|_| {
            AdapterError::new(
                "invalid_adapter_output",
                "iproute2 returned invalid JSON",
                true,
            )
        })
    }

    async fn collect_state(&self, requested: &CapabilitySet) -> Result<Value, AdapterError> {
        let mut state = serde_json::Map::new();
        if requested.contains("discovery.interfaces") || requested.contains("state.read") {
            state.insert(
                "interfaces".into(),
                self.ip_json(&["-j", "-d", "link", "show"]).await?,
            );
        }
        if requested.contains("discovery.addresses") || requested.contains("state.read") {
            state.insert(
                "addresses".into(),
                self.ip_json(&["-j", "address", "show"]).await?,
            );
        }
        if requested.contains("discovery.routes") || requested.contains("state.read") {
            state.insert(
                "routes".into(),
                self.ip_json(&["-j", "route", "show", "table", "all"])
                    .await?,
            );
        }
        if requested.contains("discovery.vlans") || requested.contains("state.read") {
            let bridge = run_command(
                &self.bridge_binary,
                &["-j", "vlan", "show"],
                COMMAND_TIMEOUT,
            )
            .await;
            match bridge {
                Ok(output) => {
                    let parsed = serde_json::from_slice(&output.stdout).map_err(|_| {
                        AdapterError::new(
                            "invalid_adapter_output",
                            "bridge returned invalid JSON",
                            true,
                        )
                    })?;
                    state.insert("bridge_vlans".into(), parsed);
                }
                Err(error) if error.code == "command_not_found" => {
                    state.insert("bridge_vlans".into(), json!([]));
                }
                Err(error) => return Err(error),
            }
        }
        Ok(Value::Object(state))
    }

    async fn manager_state(&self) -> NetworkManagerState {
        #[cfg(test)]
        if self.test_unmanaged {
            return NetworkManagerState::Unmanaged;
        }
        let mut observed_inactive = 0;
        if std::fs::read_dir("/etc/netplan")
            .ok()
            .is_some_and(|entries| {
                entries.flatten().any(|entry| {
                    entry
                        .path()
                        .extension()
                        .is_some_and(|extension| extension == "yaml" || extension == "yml")
                })
            })
        {
            return NetworkManagerState::Managed;
        }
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

    async fn validated_operation(
        &self,
        request: &AdapterRequest,
    ) -> Result<Vec<String>, AdapterError> {
        let action = request
            .target
            .get("action")
            .and_then(Value::as_str)
            .ok_or_else(|| AdapterError::new("invalid_input", "action is required", false))?;
        let interface = request
            .target
            .get("interface")
            .and_then(Value::as_str)
            .filter(|value| valid_interface_name(value))
            .ok_or_else(|| {
                AdapterError::new("invalid_input", "valid interface is required", false)
            })?;
        match action {
            "set_mtu" => {
                let mtu = request
                    .target
                    .get("mtu")
                    .and_then(Value::as_u64)
                    .filter(|value| (576..=65_535).contains(value))
                    .ok_or_else(|| {
                        AdapterError::new(
                            "invalid_input",
                            "mtu must be between 576 and 65535",
                            false,
                        )
                    })?;
                Ok(vec![
                    "link".into(),
                    "set".into(),
                    "dev".into(),
                    interface.into(),
                    "mtu".into(),
                    mtu.to_string(),
                ])
            }
            "set_link_state" => {
                let state = request
                    .target
                    .get("state")
                    .and_then(Value::as_str)
                    .filter(|value| *value == "up" || *value == "down")
                    .ok_or_else(|| {
                        AdapterError::new("invalid_input", "state must be up or down", false)
                    })?;
                Ok(vec![
                    "link".into(),
                    "set".into(),
                    "dev".into(),
                    interface.into(),
                    state.into(),
                ])
            }
            _ => Err(AdapterError::new(
                "unsupported_configuration",
                "Linux Native currently supports set_mtu and set_link_state",
                false,
            )),
        }
    }

    async fn execute_ip(&self, arguments: &[String]) -> Result<AdapterResult, AdapterError> {
        let args = arguments.iter().map(String::as_str).collect::<Vec<_>>();
        let output = run_command(&self.ip_binary, &args, COMMAND_TIMEOUT).await?;
        Ok(AdapterResult {
            data: json!({"exit_code": output.status_code, "stdout": String::from_utf8_lossy(&output.stdout)}),
            metadata: json!({"adapter": self.id()}),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NetworkManagerState {
    Managed,
    Unmanaged,
    Unknown,
}

#[async_trait]
impl DeviceAdapter for LinuxNativeAdapter {
    fn id(&self) -> &'static str {
        "linux-native"
    }

    async fn get_capabilities(&self) -> CapabilitySet {
        let mut capabilities = BTreeSet::new();
        if self.ip_json(&["-j", "-d", "link", "show"]).await.is_ok() {
            capabilities.insert("discovery.interfaces".into());
            capabilities.insert("state.read".into());
            capabilities.insert("config.backup".into());
            capabilities.insert("config.verify".into());
            capabilities.insert("config.validate".into());
        }
        if self.ip_json(&["-j", "address", "show"]).await.is_ok() {
            capabilities.insert("discovery.addresses".into());
        }
        if self
            .ip_json(&["-j", "route", "show", "table", "all"])
            .await
            .is_ok()
        {
            capabilities.insert("discovery.routes".into());
        }
        if run_command(
            &self.bridge_binary,
            &["-j", "vlan", "show"],
            COMMAND_TIMEOUT,
        )
        .await
        .is_ok()
        {
            capabilities.insert("discovery.vlans".into());
        }
        if self.has_network_admin() && self.manager_state().await == NetworkManagerState::Unmanaged
        {
            capabilities.insert("config.apply".into());
            capabilities.insert("config.rollback".into());
        }
        CapabilitySet(capabilities)
    }

    async fn discover(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError> {
        let state = self.collect_state(&request.requested_capabilities).await?;
        Ok(AdapterResult {
            data: normalize_linux_state(state),
            metadata: json!({"adapter": self.id(), "protocol": "iproute2", "read_only": true}),
        })
    }

    async fn get_state(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError> {
        self.discover(request).await
    }

    async fn plan(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError> {
        let arguments = self.validated_operation(request).await?;
        Ok(AdapterResult {
            data: json!({
                "adapter": self.id(),
                "resource_id": request.resource_id,
                "command_preview": std::iter::once("ip".to_owned()).chain(arguments).collect::<Vec<_>>(),
                "requires_explicit_approval": true,
            }),
            metadata: json!({"read_only": true}),
        })
    }

    async fn apply(
        &self,
        request: &AdapterRequest,
        authorization: ApplyAuthorization,
    ) -> Result<AdapterResult, AdapterError> {
        if !authorization.approved || !authorization.change_allowed {
            return Err(AdapterError::new(
                "permission_denied",
                "configuration changes require a user-approved plan and resource change permission",
                false,
            ));
        }
        if !self.has_network_admin() {
            return Err(AdapterError::new(
                "capability_unavailable",
                "CAP_NET_ADMIN is required to change Linux interface state",
                false,
            ));
        }
        match self.manager_state().await {
            NetworkManagerState::Managed => {
                return Err(AdapterError::new(
                    "network_manager_conflict",
                    "NetworkManager or systemd-networkd manages this host; configuration changes are disabled",
                    false,
                ));
            }
            NetworkManagerState::Unknown => {
                return Err(AdapterError::new(
                    "network_manager_unknown",
                    "could not confirm the host network manager state; refusing configuration changes",
                    false,
                ));
            }
            NetworkManagerState::Unmanaged => {}
        }
        let arguments = self.validated_operation(request).await?;
        let mut result = self.execute_ip(&arguments).await?;
        result.metadata["changed"] = Value::Bool(true);
        Ok(result)
    }

    async fn verify(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError> {
        let state = self.discover(request).await?;
        Ok(AdapterResult {
            data: state.data,
            metadata: json!({"adapter": self.id(), "verified": true}),
        })
    }

    async fn backup_config(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError> {
        let capabilities = CapabilitySet::new([
            "discovery.interfaces",
            "discovery.addresses",
            "discovery.routes",
            "discovery.vlans",
        ]);
        let snapshot = self.collect_state(&capabilities).await?;
        Ok(AdapterResult {
            data: json!({"adapter": self.id(), "resource_id": request.resource_id, "state": snapshot}),
            metadata: json!({"backup_kind": "runtime-iproute2-snapshot", "created_at": chrono::Utc::now()}),
        })
    }

    async fn rollback(
        &self,
        request: &AdapterRequest,
        backup: &Value,
        authorization: ApplyAuthorization,
    ) -> Result<AdapterResult, AdapterError> {
        if !authorization.approved || !authorization.change_allowed {
            return Err(AdapterError::new(
                "permission_denied",
                "rollback requires explicit approval and resource change permission",
                false,
            ));
        }
        if !self.has_network_admin() {
            return Err(AdapterError::new(
                "capability_unavailable",
                "CAP_NET_ADMIN is required to roll back Linux interface state",
                false,
            ));
        }
        if self.manager_state().await != NetworkManagerState::Unmanaged {
            return Err(AdapterError::new(
                "network_manager_conflict",
                "network manager state is not confirmed unmanaged; refusing rollback",
                false,
            ));
        }
        let interface = request
            .target
            .get("interface")
            .and_then(Value::as_str)
            .filter(|value| valid_interface_name(value))
            .ok_or_else(|| {
                AdapterError::new("invalid_input", "valid interface is required", false)
            })?;
        let request_resource_id = request.resource_id.to_string();
        if backup.get("adapter").and_then(Value::as_str) != Some(self.id())
            || backup.get("resource_id").and_then(Value::as_str)
                != Some(request_resource_id.as_str())
        {
            return Err(AdapterError::new(
                "invalid_backup",
                "backup belongs to a different adapter or Resource",
                false,
            ));
        }
        let interfaces = backup
            .pointer("/state/interfaces")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                AdapterError::new(
                    "invalid_backup",
                    "backup does not contain interface state",
                    false,
                )
            })?;
        let prior = interfaces
            .iter()
            .find(|item| item.get("ifname").and_then(Value::as_str) == Some(interface))
            .ok_or_else(|| {
                AdapterError::new("invalid_backup", "interface is absent from backup", false)
            })?;
        let mtu = prior.get("mtu").and_then(Value::as_u64).ok_or_else(|| {
            AdapterError::new(
                "invalid_backup",
                "backup has no MTU for the interface",
                false,
            )
        })?;
        let mut args = vec![
            "link".to_owned(),
            "set".to_owned(),
            "dev".to_owned(),
            interface.to_owned(),
            "mtu".to_owned(),
            mtu.to_string(),
        ];
        let flags = prior
            .get("flags")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let was_up = flags.iter().any(|flag| flag.as_str() == Some("UP"));
        args.push(if was_up { "up".into() } else { "down".into() });
        self.execute_ip(&args).await
    }
}

fn normalize_linux_state(raw: Value) -> Value {
    let links = raw
        .get("interfaces")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut interfaces = Vec::new();
    let mut bridges = Vec::new();
    let mut bonds = Vec::new();
    let mut vlans = Vec::new();
    for link in links {
        let kind = link
            .pointer("/linkinfo/info_kind")
            .and_then(Value::as_str)
            .unwrap_or("physical");
        let normalized = json!({
            "name": link.get("ifname"),
            "ifindex": link.get("ifindex"),
            "mac_address": link.get("address"),
            "mtu": link.get("mtu"),
            "link_state": link.get("operstate"),
            "flags": link.get("flags"),
            "kind": kind,
            "master": link.get("master"),
            "parent": link.get("link"),
            "info": link.pointer("/linkinfo/info_data"),
        });
        if kind == "bridge" {
            bridges.push(normalized.clone());
        }
        if kind == "bond" {
            bonds.push(normalized.clone());
        }
        if kind == "vlan" {
            vlans.push(normalized.clone());
        }
        interfaces.push(normalized);
    }
    json!({
        "interfaces": interfaces,
        "addresses": raw.get("addresses").cloned().unwrap_or_else(|| json!([])),
        "routes": raw.get("routes").cloned().unwrap_or_else(|| json!([])),
        "vlans": vlans,
        "bridges": bridges,
        "bonds": bonds,
        "bridge_vlans": raw.get("bridge_vlans").cloned().unwrap_or_else(|| json!([])),
    })
}

fn valid_interface_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 15
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
}

fn network_admin_capability() -> bool {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|status| {
            status
                .lines()
                .find_map(|line| line.strip_prefix("CapEff:\t").map(str::to_owned))
        })
        .and_then(|value| u64::from_str_radix(value.trim(), 16).ok())
        .is_some_and(|capabilities| capabilities & (1 << 12) != 0)
}

struct CommandOutput {
    stdout: Vec<u8>,
    status_code: i32,
}

async fn run_command(
    binary: &Path,
    arguments: &[&str],
    command_timeout: Duration,
) -> Result<CommandOutput, AdapterError> {
    let mut command = Command::new(binary);
    command.kill_on_drop(true);
    command
        .args(arguments)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let output = timeout(command_timeout, command.output())
        .await
        .map_err(|_| AdapterError::new("timeout", "adapter command timed out", true))?
        .map_err(|error| {
            AdapterError::new(
                if error.kind() == std::io::ErrorKind::NotFound {
                    "command_not_found"
                } else {
                    "command_start_failed"
                },
                "adapter command could not be started",
                false,
            )
        })?;
    if output.stdout.len() > MAX_COMMAND_OUTPUT || output.stderr.len() > MAX_COMMAND_OUTPUT {
        return Err(AdapterError::new(
            "output_too_large",
            "adapter command output exceeded the limit",
            false,
        ));
    }
    if !output.status.success() {
        let message = String::from_utf8_lossy(&output.stderr);
        return Err(AdapterError::new(
            "command_failed",
            if message.trim().is_empty() {
                "adapter command failed".to_owned()
            } else {
                message.chars().take(512).collect::<String>()
            },
            output.status.code().is_none_or(|code| code == 75),
        ));
    }
    Ok(CommandOutput {
        stdout: output.stdout,
        status_code: output.status.code().unwrap_or(0),
    })
}

struct TemporaryCredentialFile(PathBuf);

impl TemporaryCredentialFile {
    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TemporaryCredentialFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[derive(Clone, Debug)]
pub struct AnsibleRunner {
    binary: PathBuf,
    allowed_root: Option<PathBuf>,
}

impl AnsibleRunner {
    pub fn from_env() -> Self {
        Self {
            binary: std::env::var_os("MARRON_ANSIBLE_PLAYBOOK")
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("ansible-playbook")),
            allowed_root: std::env::var_os("MARRON_ANSIBLE_ROOT").map(PathBuf::from),
        }
    }

    pub fn new(binary: impl Into<PathBuf>, allowed_root: impl Into<PathBuf>) -> Self {
        Self {
            binary: binary.into(),
            allowed_root: Some(allowed_root.into()),
        }
    }

    fn validated_file(&self, input: &Value, field: &str) -> Result<PathBuf, AdapterError> {
        let name = input.get(field).and_then(Value::as_str).ok_or_else(|| {
            AdapterError::new("invalid_input", format!("{field} is required"), false)
        })?;
        let root = self.allowed_root.as_ref().ok_or_else(|| {
            AdapterError::new(
                "ansible_not_configured",
                "MARRON_ANSIBLE_ROOT is not configured",
                false,
            )
        })?;
        let root = root.canonicalize().map_err(|_| {
            AdapterError::new(
                "ansible_not_configured",
                "Ansible allowed root is unavailable",
                false,
            )
        })?;
        let candidate = root.join(name).canonicalize().map_err(|_| {
            AdapterError::new(
                "invalid_input",
                format!("{field} does not exist under the configured Ansible root"),
                false,
            )
        })?;
        if !candidate.starts_with(&root) || !candidate.is_file() {
            return Err(AdapterError::new(
                "invalid_input",
                format!("{field} must be a file inside the configured Ansible root"),
                false,
            ));
        }
        Ok(candidate)
    }

    async fn run_playbook(
        &self,
        request: &AdapterRequest,
        check_mode: bool,
    ) -> Result<AdapterResult, AdapterError> {
        let playbook = self.validated_file(&request.target, "playbook")?;
        let inventory = self.validated_file(&request.target, "inventory")?;
        let limit = request
            .target
            .get("limit")
            .and_then(Value::as_str)
            .filter(|value| {
                !value.is_empty()
                    && value.len() <= 255
                    && value
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"_.:,!-".contains(&byte))
            })
            .ok_or_else(|| {
                AdapterError::new(
                    "invalid_input",
                    "limit is required and must contain only host/group selector characters",
                    false,
                )
            })?;
        let mut command = Command::new(&self.binary);
        command
            .kill_on_drop(true)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("LANG", "C.UTF-8")
            .env("ANSIBLE_NOCOLOR", "1")
            .env("ANSIBLE_DISPLAY_SKIPPED_HOSTS", "false");
        if let Some(home) = std::env::var_os("HOME") {
            command.env("HOME", home);
        }
        if let Some(temp_dir) = std::env::var_os("TMPDIR") {
            command.env("TMPDIR", temp_dir);
        }
        command
            .arg("--inventory")
            .arg(inventory)
            .arg("--limit")
            .arg(limit)
            .arg("--timeout")
            .arg("10");
        if check_mode {
            command.arg("--check").arg("--diff");
        }
        let extra_vars_path = if let Some(credential) = &request.credential {
            if !credential.expose().is_object() {
                return Err(AdapterError::new(
                    "invalid_credential",
                    "Ansible credentials must be an object",
                    false,
                ));
            }
            let path = TemporaryCredentialFile(
                std::env::temp_dir().join(format!("marron-ansible-vars-{}.json", Uuid::new_v4())),
            );
            let payload =
                Zeroizing::new(serde_json::to_vec(credential.expose()).map_err(|_| {
                    AdapterError::new(
                        "invalid_credential",
                        "Ansible credentials could not be serialized",
                        false,
                    )
                })?);
            let mut file_options = OpenOptions::new();
            file_options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                file_options.mode(0o600);
            }
            let mut file = file_options.open(path.path()).map_err(|_| {
                AdapterError::new(
                    "credential_file_failed",
                    "could not create the temporary Ansible credential file",
                    false,
                )
            })?;
            let write_result = file.write_all(&payload);
            drop(file);
            if write_result.is_err() {
                return Err(AdapterError::new(
                    "credential_file_failed",
                    "could not write the temporary Ansible credential file",
                    false,
                ));
            }
            command
                .arg("--extra-vars")
                .arg(format!("@{}", path.path().display()));
            Some(path)
        } else {
            None
        };
        command
            .arg(playbook)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let output_result = timeout(Duration::from_secs(300), command.output()).await;
        drop(extra_vars_path);
        let output = output_result
            .map_err(|_| {
                AdapterError::new(
                    "timeout",
                    "Ansible playbook exceeded the 300 second limit",
                    true,
                )
            })?
            .map_err(|_| {
                AdapterError::new(
                    "ansible_unavailable",
                    "ansible-playbook could not be started",
                    false,
                )
            })?;
        if output.stdout.len() + output.stderr.len() > MAX_COMMAND_OUTPUT {
            return Err(AdapterError::new(
                "output_too_large",
                "Ansible output exceeded the limit",
                false,
            ));
        }
        let secrets = Zeroizing::new(
            request
                .credential
                .as_ref()
                .map(|credential| collect_secret_values(credential.expose()))
                .unwrap_or_default(),
        );
        let stdout = redact_output(&String::from_utf8_lossy(&output.stdout), &secrets);
        let stderr = redact_output(&String::from_utf8_lossy(&output.stderr), &secrets);
        let data = json!({
            "exit_code": output.status.code(),
            "success": output.status.success(),
            "stdout": stdout,
            "stderr": stderr,
            "mode": if check_mode { "check" } else { "apply" },
        });
        if !output.status.success() {
            return Err(AdapterError::new(
                "ansible_failed",
                format!(
                    "Ansible exited unsuccessfully: {}",
                    stderr.chars().take(512).collect::<String>()
                ),
                true,
            ));
        }
        Ok(AdapterResult {
            data,
            metadata: json!({"adapter": self.id(), "protocol": "ansible"}),
        })
    }
}

#[async_trait]
impl DeviceAdapter for AnsibleRunner {
    fn id(&self) -> &'static str {
        "ansible-runner"
    }

    async fn get_capabilities(&self) -> CapabilitySet {
        let mut capabilities = BTreeSet::new();
        if self.allowed_root.as_ref().is_some_and(|root| root.is_dir())
            && run_command(&self.binary, &["--version"], Duration::from_secs(5))
                .await
                .is_ok()
        {
            capabilities.insert("config.validate".into());
            capabilities.insert("config.apply".into());
            capabilities.insert("config.verify".into());
        }
        CapabilitySet(capabilities)
    }

    async fn plan(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError> {
        self.run_playbook(request, true).await
    }

    async fn apply(
        &self,
        request: &AdapterRequest,
        authorization: ApplyAuthorization,
    ) -> Result<AdapterResult, AdapterError> {
        if !authorization.approved || !authorization.change_allowed {
            return Err(AdapterError::new(
                "permission_denied",
                "Ansible changes require an approved plan and resource change permission",
                false,
            ));
        }
        self.run_playbook(request, false).await
    }

    async fn verify(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError> {
        let mut result = self.run_playbook(request, true).await?;
        result.metadata["verified"] = Value::Bool(true);
        Ok(result)
    }
}

fn collect_secret_values(value: &Value) -> Vec<String> {
    fn walk(value: &Value, values: &mut Vec<String>) {
        match value {
            Value::String(text) if !text.is_empty() => values.push(text.clone()),
            Value::Array(items) => items.iter().for_each(|item| walk(item, values)),
            Value::Object(items) => items.values().for_each(|item| walk(item, values)),
            _ => {}
        }
    }
    let mut values = Vec::new();
    walk(value, &mut values);
    values.sort_by_key(|value| std::cmp::Reverse(value.len()));
    values
}

fn redact_output(output: &str, secrets: &[String]) -> String {
    let mut sanitized = output.to_owned();
    for secret in secrets {
        if !secret.is_empty() {
            sanitized = sanitized.replace(secret, "[REDACTED]");
        }
    }
    let mut output = String::new();
    for line in sanitized.lines() {
        let lower = line.to_ascii_lowercase();
        if [
            "password",
            "passphrase",
            "token",
            "secret",
            "private_key",
            "authorization",
            "api_key",
            "community",
            "auth_key",
        ]
        .iter()
        .any(|key| lower.contains(key))
        {
            output.push_str("[REDACTED SENSITIVE OUTPUT]\n");
        } else {
            output.push_str(line);
            output.push('\n');
        }
        if output.len() >= MAX_COMMAND_OUTPUT {
            break;
        }
    }
    output.truncate(output.len().min(MAX_COMMAND_OUTPUT));
    output
}

#[cfg(test)]
mod tests {
    use super::{
        AdapterRequest, AnsibleRunner, ApplyAuthorization, CapabilitySet, DeviceAdapter,
        LinuxNativeAdapter, normalize_linux_state, valid_interface_name,
    };
    use serde_json::json;
    use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf};
    use uuid::Uuid;

    fn test_directory(name: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!("marron-{name}-{}", Uuid::new_v4()));
        fs::create_dir_all(&path).unwrap();
        path
    }

    fn executable(path: &std::path::Path, content: &str) {
        fs::write(path, content).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
    }

    fn test_secret(tenant_id: Uuid, value: serde_json::Value) -> crate::vault::SecretValue {
        let vault = crate::vault::CredentialVault::new_for_test([11; 32]);
        let encrypted = vault.encrypt(tenant_id, &value).unwrap();
        vault
            .decrypt(tenant_id, &encrypted.ciphertext, &encrypted.nonce)
            .unwrap()
    }

    #[test]
    fn normalizes_interface_mac_mtu_link_state_bridge_vlan_and_bond() {
        let normalized = normalize_linux_state(json!({
            "interfaces": [
                {"ifname":"br0","ifindex":2,"address":"02:00:00:00:00:01","mtu":1500,"operstate":"UP","flags":["UP"],"linkinfo":{"info_kind":"bridge","info_data":{"vlan_filtering":1}}},
                {"ifname":"bond0","ifindex":3,"address":"02:00:00:00:00:02","mtu":9000,"operstate":"UP","flags":["UP"],"linkinfo":{"info_kind":"bond","info_data":{"mode":"802.3ad"}}},
                {"ifname":"eth0.100","ifindex":4,"address":"02:00:00:00:00:03","mtu":1500,"operstate":"UP","flags":["UP"],"linkinfo":{"info_kind":"vlan","info_data":{"id":100}}}
            ],
            "addresses":[{"ifname":"eth0","addr_info":[{"local":"192.0.2.2","prefixlen":24}]}],
            "routes":[{"dst":"default","gateway":"192.0.2.1"}],
            "bridge_vlans":[{"ifname":"eth0","vlans":[{"vlan":100}]}]
        }));
        assert_eq!(
            normalized["interfaces"][0]["mac_address"],
            "02:00:00:00:00:01"
        );
        assert_eq!(normalized["interfaces"][0]["mtu"], 1500);
        assert_eq!(normalized["interfaces"][0]["link_state"], "UP");
        assert_eq!(normalized["bridges"].as_array().unwrap().len(), 1);
        assert_eq!(normalized["bonds"].as_array().unwrap().len(), 1);
        assert_eq!(normalized["vlans"].as_array().unwrap().len(), 1);
        assert_eq!(
            normalized["addresses"][0]["addr_info"][0]["local"],
            "192.0.2.2"
        );
        assert_eq!(normalized["routes"][0]["gateway"], "192.0.2.1");
    }

    #[test]
    fn linux_interface_name_validation_rejects_arguments_and_paths() {
        assert!(valid_interface_name("enp3s0"));
        assert!(valid_interface_name("br-guest"));
        assert!(!valid_interface_name("../../etc"));
        assert!(!valid_interface_name("eth0; reboot"));
        assert!(!valid_interface_name("this-interface-name-is-too-long"));
    }

    #[tokio::test]
    async fn linux_apply_fails_closed_without_explicit_approval() {
        let adapter = LinuxNativeAdapter::default();
        let request = AdapterRequest {
            tenant_id: Uuid::new_v4(),
            resource_id: Uuid::new_v4(),
            requested_capabilities: CapabilitySet::new(["config.apply"]),
            protocols: Vec::new(),
            target: json!({"action":"set_mtu","interface":"eth0","mtu":1500}),
            credential: None,
        };
        let result = adapter.apply(&request, ApplyAuthorization::default()).await;
        assert_eq!(result.unwrap_err().code, "permission_denied");
    }

    #[tokio::test]
    async fn unavailable_capabilities_and_optional_operations_are_rejected() {
        let root = test_directory("ansible-unavailable");
        let runner = AnsibleRunner::new(root.join("missing-ansible"), &root);
        let capabilities = runner.get_capabilities().await;
        assert!(capabilities.0.is_empty());
        let error = super::require_capability(&runner, "config.apply")
            .await
            .unwrap_err();
        assert_eq!(error.code, "capability_unavailable");
        let request = AdapterRequest {
            tenant_id: Uuid::new_v4(),
            resource_id: Uuid::new_v4(),
            requested_capabilities: CapabilitySet::default(),
            protocols: Vec::new(),
            target: json!({}),
            credential: None,
        };
        assert_eq!(
            runner.subscribe(&request).await.unwrap_err().code,
            "unsupported_operation"
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn linux_adapter_discovers_facts_through_isolated_iproute2_commands() {
        let root = test_directory("linux-adapter");
        let ip = root.join("ip");
        let bridge = root.join("bridge");
        executable(
            &ip,
            r##"#!/bin/sh
case "$*" in
  "-j -d link show") printf '%s' '[{"ifname":"br0","ifindex":2,"address":"02:00:00:00:00:01","mtu":1500,"operstate":"UP","flags":["UP"],"linkinfo":{"info_kind":"bridge"}}]' ;;
  "-j address show") printf '%s' '[{"ifname":"br0","addr_info":[{"local":"192.0.2.1","prefixlen":24}]}]' ;;
  "-j route show table all") printf '%s' '[{"dst":"default","gateway":"192.0.2.254"}]' ;;
  *) exit 2 ;;
esac
"##,
        );
        executable(
            &bridge,
            "#!/bin/sh\nprintf '%s' '[{\"ifname\":\"br0\",\"vlans\":[{\"vlan\":100}]}]'\n",
        );
        let adapter = LinuxNativeAdapter::new(&ip, &bridge);
        let capabilities = adapter.get_capabilities().await;
        assert!(capabilities.contains_all([
            "discovery.interfaces",
            "discovery.addresses",
            "discovery.routes",
            "discovery.vlans",
            "state.read",
        ]));
        let request = AdapterRequest {
            tenant_id: Uuid::new_v4(),
            resource_id: Uuid::new_v4(),
            requested_capabilities: capabilities,
            protocols: vec!["iproute2".into()],
            target: json!({}),
            credential: None,
        };
        let result = adapter.discover(&request).await.unwrap();
        assert_eq!(result.data["interfaces"][0]["name"], "br0");
        assert_eq!(
            result.data["interfaces"][0]["mac_address"],
            "02:00:00:00:00:01"
        );
        assert_eq!(
            result.data["addresses"][0]["addr_info"][0]["local"],
            "192.0.2.1"
        );
        assert_eq!(result.data["routes"][0]["gateway"], "192.0.2.254");
        assert_eq!(result.data["bridge_vlans"][0]["vlans"][0]["vlan"], 100);
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn linux_apply_changes_only_the_isolated_fake_interface() {
        let root = test_directory("linux-apply");
        let ip = root.join("ip");
        let bridge = root.join("bridge");
        let log = root.join("applied-command.txt");
        let script = format!(
            r##"#!/bin/sh
if [ "$1" = "link" ] && [ "$2" = "set" ]; then
  printf '%s' "$*" > '{}'
  exit 0
fi
case "$*" in
  "-j -d link show") printf '%s' '[]' ;;
  "-j address show") printf '%s' '[]' ;;
  "-j route show table all") printf '%s' '[]' ;;
  *) exit 2 ;;
esac
"##,
            log.display()
        );
        executable(&ip, &script);
        executable(&bridge, "#!/bin/sh\nprintf '%s' '[]'\n");
        let mut adapter = LinuxNativeAdapter::new(&ip, &bridge);
        adapter.enable_isolated_test_changes();
        let capabilities = adapter.get_capabilities().await;
        assert!(capabilities.contains("config.apply"));
        let request = AdapterRequest {
            tenant_id: Uuid::new_v4(),
            resource_id: Uuid::new_v4(),
            requested_capabilities: CapabilitySet::new(["config.apply"]),
            protocols: Vec::new(),
            target: json!({"action":"set_mtu","interface":"br0","mtu":9000}),
            credential: None,
        };
        let result = adapter
            .apply(
                &request,
                ApplyAuthorization {
                    approved: true,
                    change_allowed: true,
                },
            )
            .await
            .unwrap();
        assert_eq!(result.metadata["changed"], true);
        assert_eq!(
            fs::read_to_string(&log).unwrap(),
            "link set dev br0 mtu 9000"
        );
        let wrong_backup = json!({
            "adapter":"linux-native",
            "resource_id":Uuid::new_v4(),
            "state":{"interfaces":[{"ifname":"br0","mtu":1500,"flags":["UP"]}]}
        });
        assert_eq!(
            adapter
                .rollback(
                    &request,
                    &wrong_backup,
                    ApplyAuthorization {
                        approved: true,
                        change_allowed: true
                    },
                )
                .await
                .unwrap_err()
                .code,
            "invalid_backup"
        );
        let backup = json!({
            "adapter":"linux-native",
            "resource_id":request.resource_id,
            "state":{"interfaces":[{"ifname":"br0","mtu":1500,"flags":["UP"]}]}
        });
        adapter
            .rollback(
                &request,
                &backup,
                ApplyAuthorization {
                    approved: true,
                    change_allowed: true,
                },
            )
            .await
            .unwrap();
        assert_eq!(
            fs::read_to_string(&log).unwrap(),
            "link set dev br0 mtu 1500 up"
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn ansible_runner_executes_check_mode_and_redacts_secret_output() {
        let root = test_directory("ansible-runner");
        let binary = root.join("ansible-playbook");
        executable(
            &binary,
            "#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then echo 'ansible-playbook [core 2.18]'; exit 0; fi\nprintf '%s\\n' 'password=supersecret'\nprintf '%s\\n' '{\"changed\":false}'\n",
        );
        fs::write(root.join("site.yml"), "- hosts: all\n  tasks: []\n").unwrap();
        fs::write(
            root.join("hosts.ini"),
            "[all]\nlocalhost ansible_connection=local\n",
        )
        .unwrap();
        let runner = AnsibleRunner::new(&binary, &root);
        let temp_dir = std::env::temp_dir();
        let mut temp_files_before = fs::read_dir(&temp_dir)
            .unwrap()
            .filter_map(Result::ok)
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .filter(|name| name.starts_with("marron-ansible-vars-"))
            .collect::<Vec<_>>();
        temp_files_before.sort();
        let capabilities = runner.get_capabilities().await;
        assert!(capabilities.contains_all(["config.validate", "config.apply", "config.verify"]));
        let tenant_id = Uuid::new_v4();
        let request = AdapterRequest {
            tenant_id,
            resource_id: Uuid::new_v4(),
            requested_capabilities: CapabilitySet::new(["config.validate"]),
            protocols: vec!["ansible".into()],
            target: json!({"playbook":"site.yml","inventory":"hosts.ini","limit":"localhost"}),
            credential: Some(test_secret(
                tenant_id,
                json!({"ansible_password":"supersecret", "short_secret":"abc"}),
            )),
        };
        let result = runner.plan(&request).await.unwrap();
        assert_eq!(result.data["mode"], "check");
        assert!(
            !result.data["stdout"]
                .as_str()
                .unwrap()
                .contains("supersecret")
        );
        assert!(result.data["stdout"].as_str().unwrap().contains("REDACTED"));
        assert!(!super::redact_output("field=abc", &["abc".to_owned()]).contains("abc"));
        assert!(
            !result.data["stdout"]
                .as_str()
                .unwrap()
                .contains("field=abc")
        );
        assert_eq!(
            runner
                .apply(&request, ApplyAuthorization::default())
                .await
                .unwrap_err()
                .code,
            "permission_denied"
        );
        let mut temp_files_after = fs::read_dir(&temp_dir)
            .unwrap()
            .filter_map(Result::ok)
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .filter(|name| name.starts_with("marron-ansible-vars-"))
            .collect::<Vec<_>>();
        temp_files_after.sort();
        assert_eq!(temp_files_after, temp_files_before);
        fs::remove_dir_all(root).unwrap();
    }
}
